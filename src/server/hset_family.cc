// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/hset_family.h"

#include <climits>

#include <absl/cleanup/cleanup.h>
#include <absl/container/flat_hash_map.h>
#include <absl/container/flat_hash_set.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

extern "C" {
#include "redis/listpack.h"
#include "redis/redis_aux.h"
#include "redis/util.h"
#include "redis/zmalloc.h"
}

#include "absl/flags/declare.h"
#include "base/flags.h"
#include "base/logging.h"
#include "core/detail/listpack_wrap.h"
#include "core/memory_accounting.h"
#include "core/oah_map.h"
#include "core/overloaded.h"
#include "core/string_map.h"
#include "facade/cmd_arg_parser.h"
#include "server/acl/acl_commands_def.h"
#include "server/command_registry.h"
#include "server/conn_context.h"
#include "server/container_utils.h"
#include "server/db_slice.h"
#include "server/dflycmd.h"
#include "server/engine_shard_set.h"
#include "server/error.h"
#include "server/family_utils.h"
#include "server/search/doc_index.h"
#include "server/tiered_storage.h"
#include "server/tiering/decoders.h"
#include "server/transaction.h"
#include "server/tx_base.h"

ABSL_DECLARE_FLAG(size_t, listpack_max_field_len);
ABSL_DECLARE_FLAG(size_t, listpack_max_bytes);

ABSL_FLAG(bool, use_oah_map, false, "If true, store HASH values in OAHMap instead of StringMap.");

using namespace std;

namespace dfly {

void InitHSetFamilyFlags() {
  g_use_oah_map = absl::GetFlag(FLAGS_use_oah_map);
}

using namespace facade;
using absl::SimpleAtoi;

namespace {

// A float increment comes back as its stored text.
using IncrByParam = std::variant<long double, int64_t, std::string>;
using OptStr = std::optional<std::string>;
enum GetAllMode : uint8_t { FIELDS = 1, VALUES = 2 };

OpStatus MaterializeForHashIndex(const OpArgs& op_args, string_view key,
                                 DbSlice::ItAndUpdater* entry) {
  if (op_args.db_cntx.db_index != 0 || !entry->it->second.IsExternal() ||
      !op_args.shard->search_indices()->HasHashIndexes()) {
    return OpStatus::OK;
  }

  bool fetched =
      op_args.shard->tiered_storage()->MaterializeForIndexing(0, key, &entry->it->second).Get();
  if (!IsValid(entry->it)) {
    entry->post_updater.Cancel();
    return OpStatus::IO_ERROR;
  }

  entry->post_updater.ResyncBaseline();
  return fetched && entry->it->second.ObjType() == OBJ_HASH && !entry->it->second.IsExternal()
             ? OpStatus::OK
             : OpStatus::IO_ERROR;
}

// FIELDS arg-count error for the hash field-TTL commands. HTTL/HPEXPIRETIME/HGETEX additionally
// pass kInvalidNumFields for a non-positive numfields.
constexpr char kNumFieldsMismatch[] =
    "The `numfields` parameter must match the number of arguments";

// TODO: replace all the listpack code with our detail::Listpack wrapper.
bool IsGoodForListpack(const ParsedArgs& args, const uint8_t* lp) {
  DCHECK_GE(args.size(), 2u);

  // For a single field-value pair on an empty or single-entry listpack, approve automatically
  // even with large values. A one-field hash is efficient to look-up or mutate.
  if (args.size() == 2 && args[0].size() < 4096) {
    if (lpLength((uint8_t*)lp) == 0)
      return true;

    // if we override the same field of a singleton hashmap, we allow listpack as well.
    if (lpLength((uint8_t*)lp) == 2) {
      uint8_t* first = lpFirst((uint8_t*)lp);
      unsigned slen = 0;
      long long lval;
      uint8_t* vstr = lpGetValue(first, &slen, &lval);
      if (vstr && args[0].size() == slen && memcmp(vstr, args[0].data(), slen) == 0) {
        return true;
      }
    }
  }

  size_t sum = 0;
  for (auto s : args) {
    if (s.size() > server.max_map_field_len)
      return false;
    sum += s.size();
  }

  return lpBytes(const_cast<uint8_t*>(lp)) + sum < server.max_listpack_map_bytes;
}

using container_utils::GetStringMap;

// Returns an empty StringMap or OAHMap, as selected by --use_oah_map.
void* NewStrMap() {
  return g_use_oah_map ? static_cast<void*>(CompactObj::AllocateMR<OAHMap>())
                       : static_cast<void*>(CompactObj::AllocateMR<StringMap>());
}

// Generic wrapper for multiple underlying map <string, string> types
// holding a variant of:
// 1. Listpack
// 2. StringMap
// 3. OAHMap
struct HMapWrap {
 private:
  template <typename F> decltype(auto) VisitRef(F f) const {
    return std::visit(Overloaded{[&f](auto* s) { return f(*s); }, f}, impl_);
  }

  template <typename F> decltype(auto) VisitMut(F& f) {
    return std::visit(Overloaded{[&f](auto* s) { return f(*s); }, f}, impl_);
  }

 public:
  // Create from non-external prime value
  HMapWrap(const PrimeValue& pv, DbContext db_cntx) {
    DCHECK(!pv.IsExternal() || pv.IsCool());
    if (pv.Encoding() == kEncodingListPack)
      impl_ = detail::ListpackWrap{static_cast<uint8_t*>(pv.RObjPtr())};
    else
      VisitMap(GetStringMap(pv, db_cntx), [this](auto* map) { impl_ = map; });
  }

  explicit HMapWrap(detail::ListpackWrap lw) : impl_{std::move(lw)} {
  }

  size_t Length() const {
    Overloaded ov{
        [](auto* s) { return s->UpperBoundSize(); },
        [](const detail::ListpackWrap& lw) { return lw.size(); },
    };
    return visit(ov, impl_);
  }

  auto Find(std::string_view key) const {
    using RT = optional<pair<string_view, string_view>>;
    return VisitRef([key](auto& h) -> RT {
      if (auto it = h.Find(key); it != h.end()) {
        if constexpr (is_same_v<decltype(h), OAHMap&>)
          return pair{key, Value(it)};  // OAHMap fields may be stored packed
        else
          return *it;
      }
      return std::nullopt;
    });
  }

  // Calls f(field, value) for every live entry. The views are valid only during the call.
  template <typename F> void ForEach(F&& f) const {
    Overloaded ov{
        [&f](auto* map) {
          for (auto it = map->begin(); it != map->end(); ++it) {
            auto key = Key(it);
            f(GetKeyView(key), Value(it));
          }
        },
        [&f](const detail::ListpackWrap& lw) {
          for (const auto [key, value] : lw)
            f(key, value);
        },
    };
    visit(ov, impl_);
  }

  bool Erase(std::string_view key) {
    Overloaded ov{[key](auto& s) { return s.Erase(key); },
                  [key](detail::ListpackWrap& lw) { return lw.Delete(key); }};
    return VisitMut(ov);
  }

  void AddOrUpdate(std::string_view key, std::string_view value) {
    Overloaded ov{[&](auto& sm) { sm.AddOrUpdate(key, value, UINT32_MAX, true); },
                  [&](detail::ListpackWrap& lw) { lw.Insert(key, value, false); }};
    VisitMut(ov);
  }

  void Launder(PrimeValue& pv) {
    Overloaded ov{
        [](auto& s) {},
        [&](detail::ListpackWrap& lw) { pv.SetRObjPtr(lw.GetPointer()); },
    };
    VisitMut(ov);
  }

  void Launder(tiering::ListpackMapDecoder* dec) {
    Overloaded ov{
        [](auto& s) {},
        [&](detail::ListpackWrap& lw) { *dec->GetMutable() = lw; },
    };
    VisitMut(ov);
  }

  template <typename T> optional<T> Get() const {
    if (holds_alternative<T>(impl_))
      return get<T>(impl_);
    return nullopt;
  }

 private:
  variant<StringMap*, OAHMap*, detail::ListpackWrap> impl_;
};

// Delete if length is zero
void DeleteHw(HMapWrap& hw, const OpArgs& op_args, std::string_view key) {
  auto& db_slice = op_args.GetDbSlice();
  if (auto del_it = db_slice.FindMutable(op_args.db_cntx, key, OBJ_HASH); del_it) {
    del_it->post_updater.Run();
    db_slice.DelAtomic(op_args.db_cntx, del_it->it.GetInnerIt());
    if (op_args.shard->journal()) {
      RecordJournal(op_args, "DEL"sv, {key});
    }
  }
}

auto KeyAndArgs(Transaction* t, EngineShard* es) {
  return std::make_pair(t->GetShardArgs(es->shard_id()).Front(), t->GetOpArgs(es));
}

// A wrappable callback returns a OpResult<T> or the future version of it for tiered values.
// Because the top-level value needs to be an OpResult, the variant is wrapped as an OpResult again.
// However, we can take the "result" out of the bare value and keep it only on the top-level.
template <typename T> using CbVariant = std::variant<T, ::util::fb2::Future<OpResult<T>>>;

// Unwrap possibly future result to a regular one
template <typename T> OpResult<T> Unwrap(OpResult<CbVariant<T>> result) {
  if (!result.ok())
    return result.status();

  Overloaded ov{
      [](T res) -> OpResult<T> { return res; },
      [](util::fb2::Future<OpResult<T>> fut) -> OpResult<T> { return fut.Get(); },
  };
  return visit(ov, std::move(result).value());
}

// Execute callback on generic HMapWrap, possibly on offloaded value and waiting for result
template <typename F, typename T = typename std::invoke_result_t<F, HMapWrap>::Type>
OpResult<T> ExecuteRO(Transaction* tx, F&& f) {
  auto shard_cb = [f = std::forward<F>(f)](Transaction* t,
                                           EngineShard* es) -> OpResult<CbVariant<T>> {
    // Fetch value of hash type
    auto [key, op_args] = KeyAndArgs(t, es);
    auto it_res = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, key, OBJ_HASH);
    RETURN_ON_BAD_STATUS(it_res);
    auto& pv = (*it_res)->second;

    // Enqueue read for future values
    if (pv.IsExternal() && !pv.IsCool()) {
      using D = tiering::ListpackMapDecoder;
      util::fb2::Future<OpResult<T>> fut;
      auto read_cb = [fut, f = std::move(f)](io::Result<D*> res) mutable {
        if (!res) {
          fut.Resolve(OpResult<T>{OpStatus::IO_ERROR});
          return;
        }

        HMapWrap hw{res.value()->Get()};
        fut.Resolve(f(hw));
      };

      es->tiered_storage()->Read(std::make_pair(op_args.db_cntx.db_index, key),
                                 pv.GetExternalSlice(), D{}, std::move(read_cb));
      return CbVariant<T>{std::move(fut)};
    }

    HMapWrap hw{pv, op_args.db_cntx};
    auto res = f(hw);

    if (hw.Length() == 0)  // Expirations might have emptied it
      DeleteHw(hw, op_args, key);

    // Move result into variant or keep error status
    RETURN_ON_BAD_STATUS(res);
    return CbVariant<T>{std::move(res).value()};
  };

  return Unwrap(tx->ScheduleSingleHopT(std::move(shard_cb)));
}

// Wrap write handler
template <typename F>
auto ExecuteW(Transaction* tx, F&& f,
              absl::InlinedVector<std::string_view, 4> modified_fields = {}) {
  using T = typename std::invoke_result_t<F, HMapWrap&>::Type;
  auto shard_cb = [f = std::forward<F>(f), fields = std::move(modified_fields)](
                      Transaction* t, EngineShard* es) -> OpResult<CbVariant<T>> {
    // Fetch value of hash type
    auto [key, op_args] = KeyAndArgs(t, es);

    auto it_res = op_args.GetDbSlice().FindMutable(op_args.db_cntx, key, OBJ_HASH);
    RETURN_ON_BAD_STATUS(it_res);
    OpStatus materialized = MaterializeForHashIndex(op_args, key, &*it_res);
    if (materialized != OpStatus::OK)
      return materialized;

    auto& pv = it_res->it->second;

    // Enqueue read for future values
    if (pv.IsExternal() && !pv.IsCool()) {
      using D = tiering::ListpackMapDecoder;
      util::fb2::Future<OpResult<T>> fut;
      auto read_cb = [fut, f = std::move(f)](io::Result<D*> res) mutable {
        if (!res) {
          fut.Resolve(OpResult<T>{OpStatus::IO_ERROR});
          return;
        }

        // This operation might happen outside tx callback, as tiered storage operations are
        // enqueued. So it needs its own scope to attribute memory changes to hash type.
        auto mutate = [&] {
          HMapWrap hw{*res.value()->GetMutable()};
          auto result = f(hw);
          hw.Launder(res.value());
          return result;
        };
        fut.Resolve(HashScope(mutate));
      };

      es->tiered_storage()->Read(std::make_pair(op_args.db_cntx.db_index, key),
                                 pv.GetExternalSlice(), D{}, std::move(read_cb),
                                 tiering::ReadOptions{.read_only = false});
      return CbVariant<T>{std::move(fut)};
    }

    // Remove document before modification, preserving HNSW external vector data.
    op_args.shard->search_indices()->RemoveDoc(key, op_args.db_cntx, pv, fields);

    HMapWrap hw{pv, op_args.db_cntx};
    auto res = f(hw);
    hw.Launder(pv);

    // Run post updater
    it_res->post_updater.Run();

    if (hw.Length() == 0)
      DeleteHw(hw, op_args, key);
    else
      op_args.shard->search_indices()->AddDoc(key, op_args.db_cntx, &pv);

    RETURN_ON_BAD_STATUS(res);
    return CbVariant<T>{std::move(res).value()};
  };

  return Unwrap(tx->ScheduleSingleHopT(std::move(shard_cb)));
}

size_t EstimateListpackMinBytes(const ParsedArgs& members) {
  size_t bytes = 0;
  for (const auto& member : members) {
    bytes += (member.size() + 1);  // string + at least 1 byte for string header.
  }
  return bytes;
}

OpStatus IncrementValue(optional<string_view> prev_val, IncrByParam* param) {
  if (holds_alternative<long double>(*param)) {
    long double incr = get<long double>(*param);
    long double value = 0;

    if (prev_val) {
      if (!ParseLongDouble(*prev_val, &value)) {
        return OpStatus::INVALID_VALUE;
      }
    }
    value += incr;
    if (isnan(value) || isinf(value)) {
      return OpStatus::NAN_OR_INF_DURING_INCR;
    }

    param->emplace<long double>(value);

    return OpStatus::OK;
  }

  // integer increment
  long long old_val = 0;
  if (prev_val) {
    if (!string2ll(prev_val->data(), prev_val->size(), &old_val)) {
      return OpStatus::INVALID_VALUE;
    }
  }

  int64_t incr = get<int64_t>(*param);
  if ((incr < 0 && old_val < 0 && incr < (LLONG_MIN - old_val)) ||
      (incr > 0 && old_val > 0 && incr > (LLONG_MAX - old_val))) {
    return OpStatus::OUT_OF_RANGE;
  }

  int64_t new_val = old_val + incr;
  param->emplace<int64_t>(new_val);

  return OpStatus::OK;
}

// One record keeps the value and its field TTL together, so replicas get both or neither.
void JournalFieldValue(const OpArgs& op_args, string_view key, string_view field, string_view value,
                       const PrimeValue& pv) {
  if (pv.Encoding() == kEncodingStrMap2 && pv.HasMemberExpiration()) {
    if (int32_t expiry = FieldExpireTime(op_args.db_cntx, pv, field); expiry >= 0) {
      // Replicas before VER7 can't parse the PXAT form; the legacy one takes a TTL in seconds.
      if (DflyCmd::GetMinReplicaVersion() < DflyVersion::VER7) {
        const string ttl = absl::StrCat(expiry - MemberTimeSeconds(op_args.db_cntx.time_now_ms));
        const string_view args[] = {key, ttl, field, value};
        RecordJournal(op_args, "HSETEX", args);
        return;
      }

      const string deadline = absl::StrCat((uint64_t(expiry) + kMemberExpiryBase) * 1000);
      const string_view args[] = {key, "PXAT", deadline, "FIELDS", "1", field, value};
      RecordJournal(op_args, "HSETEX", args);
      return;
    }
  }
  const string_view args[] = {key, field, value};
  RecordJournal(op_args, "HSET", args);
}

OpStatus OpIncrBy(const OpArgs& op_args, string_view key, string_view field, IncrByParam* param) {
  auto& db_slice = op_args.GetDbSlice();
  auto op_res = db_slice.AddOrFind(op_args.db_cntx, key, OBJ_HASH);
  RETURN_ON_BAD_STATUS(op_res);

  auto& add_res = *op_res;
  PrimeValue& pv = add_res.it->second;

  if (pv.IsExternal() && !pv.IsCool())
    return OpStatus::CANCELLED;  // Not supported for offloaded values

  if (add_res.is_new) {
    pv.InitRobj(OBJ_HASH, kEncodingListPack, lpNew(0));
  } else {
    std::string_view fields_arr[] = {field};
    op_args.shard->search_indices()->RemoveDoc(key, op_args.db_cntx, pv, fields_arr);

    if (pv.Encoding() == kEncodingListPack) {
      uint8_t* lp = (uint8_t*)pv.RObjPtr();
      size_t lpb = lpBytes(lp);

      if (lpb >= server.max_listpack_map_bytes) {
        void* sm = HSetFamily::ConvertToStrMap(lp);
        pv.InitRobj(OBJ_HASH, kEncodingStrMap2, sm);
      }
    }
  }

  HMapWrap hw{pv, op_args.db_cntx};
  optional<string_view> res;
  if (!add_res.is_new) {
    if (auto it = hw.Find(field); it)
      res = it->second;
  }

  if (OpStatus status = IncrementValue(res, param); status != OpStatus::OK) {
    if (!add_res.is_new)
      op_args.shard->search_indices()->AddDoc(key, op_args.db_cntx, &pv);
    return status;
  }

  const bool is_float = holds_alternative<long double>(*param);
  string float_val;
  if (is_float) {
    float_val = FormatLongDouble(get<long double>(*param));
    hw.AddOrUpdate(field, float_val);
  } else {  // integer increment
    int64_t new_val = get<int64_t>(*param);
    absl::AlphaNum an(new_val);
    hw.AddOrUpdate(field, an.Piece());
  }

  hw.Launder(pv);
  op_args.shard->search_indices()->AddDoc(key, op_args.db_cntx, &pv);

  // A float result is journaled as the value: replicas may compute with another long double.
  if (is_float && op_args.shard->journal()) {
    add_res.post_updater.Run();
    JournalFieldValue(op_args, key, field, float_val, pv);
  }
  if (is_float)
    *param = std::move(float_val);
  return OpStatus::OK;
}

OpResult<StringVec> OpScan(const HMapWrap& hw, uint64_t* cursor, const ScanOpts& scan_op) {
  /* We set the max number of iterations to ten times the specified
   * COUNT, so if the hash table is in a pathological state (very
   * sparsely populated) we avoid to block too much time at the cost
   * of returning no or very few elements. (taken from redis code at db.c line 904 */
  constexpr size_t INTERATION_FACTOR = 10;

  StringVec res;
  // If NOVALUES, we expect 1 element per match (key). Otherwise, 2 elements (key + value).
  size_t count = scan_op.limit * (scan_op.novalues ? 1 : 2);

  if (auto lw = hw.Get<detail::ListpackWrap>(); lw) {
    // TODO: Optimize unnecessary value reads from iterator
    for (const auto [key, value] : *lw) {
      if (scan_op.Matches(key)) {
        res.emplace_back(key);
        if (!scan_op.novalues) {
          res.emplace_back(value);
        }
      }
    }
    *cursor = 0;
  } else if (auto om = hw.Get<OAHMap*>(); om) {
    long max_iterations = count * INTERATION_FACTOR;

    auto scan_cb = [&](string_view field, string_view value) {
      if (scan_op.Matches(field)) {
        res.emplace_back(field);
        if (!scan_op.novalues)
          res.emplace_back(value);
      }
    };

    do {
      *cursor = (*om)->ScanPairs(*cursor, scan_cb);
    } while (*cursor && max_iterations-- && res.size() < count);
  } else {
    StringMap* sm = *hw.Get<StringMap*>();

    long max_iterations =
        (count > LONG_MAX / INTERATION_FACTOR) ? LONG_MAX
                                               : static_cast<long>(count * INTERATION_FACTOR);

    // note about this lambda - don't capture here! it should be convertible to C function!
    auto scanCb = [&](const void* obj) {
      sds val = (sds)obj;
      size_t len = sdslen(val);
      if (scan_op.Matches(string_view(val, len))) {
        res.emplace_back(val, len);
        if (!scan_op.novalues) {
          val = StringMap::GetValue(val);
          res.emplace_back(val, sdslen(val));
        }
      }
    };

    do {
      *cursor = sm->Scan(*cursor, scanCb);
    } while (*cursor && max_iterations-- && res.size() < count);
  }

  return res;
}

OpResult<vector<OptStr>> OpHMGet(const HMapWrap& hw, const ParsedArgs& fields) {
  DCHECK(!fields.empty());

  std::vector<OptStr> result(fields.size());
  if (auto lw = hw.Get<detail::ListpackWrap>(); !lw) {
    for (size_t i = 0; i < fields.size(); ++i) {
      if (auto it = hw.Find(fields[i]); it) {
        result[i].emplace(it->second);
      }
    }
  } else {
    absl::flat_hash_map<string_view, absl::InlinedVector<size_t, 3>> reverse;
    reverse.reserve(fields.size() + 1);
    for (size_t i = 0; i < fields.size(); ++i) {
      reverse[fields[i]].push_back(i);  // map fields to their index.
    }

    for (const auto [key, value] : *lw) {
      if (auto it = reverse.find(key); it != reverse.end()) {
        for (size_t index : it->second) {
          DCHECK_LT(index, result.size());
          result[index].emplace(value);
        }
      }
    }
  }

  return result;
}

// HGETEX accepts absolute deadlines in the past as well, deleting the field during delayed
// replay.
void JournalHGetEx(const OpArgs& op_args, string_view key, uint64_t expire_at_ms, ArgSlice fields) {
  if (fields.empty())
    return;

  string deadline = absl::StrCat(expire_at_ms);
  string num_fields = absl::StrCat(fields.size());
  absl::InlinedVector<string_view, 8> args{key, "PXAT", deadline, "FIELDS", num_fields};
  args.insert(args.end(), fields.begin(), fields.end());
  RecordJournal(op_args, "HGETEX", args);
}

// Keeps field-TTL updates, replay data, and mutable-entry cleanup together. Construct before
// reading fields so lazy expiry does not hide the need to compensate a lagging replica.
class FieldExpiry {
 public:
  FieldExpiry(const OpArgs& op_args, string_view key, const ParsedArgs& fields,
              const DbSlice::ExpireParams& exp_params, DbSlice::ItAndUpdater& entry)
      : op_args_(op_args),
        key_(key),
        fields_(fields),
        exp_params_(exp_params),
        entry_(entry),
        pv_(entry.it->second),
        had_member_expiry_(pv_.Encoding() == kEncodingStrMap2 && pv_.HasMemberExpiration()),
        journal_(op_args.shard->journal()),
        restored_{key} {
  }

  // Apply once, completing the database update before journaling can yield. HGETEX supplies
  // its saved reply values for PERSIST and for deletions caused by lazy expiry during the read.
  vector<long> Apply(ExpireFlags flags, absl::Span<const OptStr> values = {});

 private:
  using Args = absl::InlinedVector<string_view, 4>;

  template <typename Map> vector<long> UpdateTTL(Map* owner, ExpireFlags flags);
  template <typename Map> vector<long> PersistFields(Map* sm, absl::Span<const OptStr> values);
  void Journal(absl::Span<const long> results, absl::Span<const OptStr> values);

  const OpArgs& op_args_;
  string_view key_;
  const ParsedArgs& fields_;
  const DbSlice::ExpireParams& exp_params_;
  DbSlice::ItAndUpdater& entry_;
  PrimeValue& pv_;
  const bool had_member_expiry_;
  const bool journal_;
  Args restored_;
};

vector<long> FieldExpiry::Apply(ExpireFlags flags, absl::Span<const OptStr> values) {
  DCHECK_EQ(OBJ_HASH, pv_.ObjType());

  vector<long> results;
  // Listpacks do not store per-field TTLs, so PERSIST has nothing to remove from them.
  if (exp_params_.persist ? pv_.Encoding() == kEncodingStrMap2 : exp_params_.IsDefined()) {
    // Collect the affected fields for HNSW field data preservation.
    Args field_names(fields_.begin(), fields_.end());
    auto* indices = op_args_.shard->search_indices();
    indices->RemoveDoc(key_, op_args_.db_cntx, pv_, field_names);

    if (pv_.Encoding() == kEncodingListPack) {  // a listpack can not hold the new deadlines
      pv_.InitRobj(OBJ_HASH, kEncodingStrMap2,
                   HSetFamily::ConvertToStrMap(static_cast<uint8_t*>(pv_.RObjPtr())));
    }

    // Fetch the map after the conversion, which may have replaced the value.
    VisitMap(GetStringMap(pv_, op_args_.db_cntx), [&](auto* sm) {
      results = exp_params_.persist ? PersistFields(sm, values) : UpdateTTL(sm, flags);
    });
    indices->AddDoc(key_, op_args_.db_cntx, &pv_);
  }

  // Lazy expiry or a zero TTL may have emptied the hash. DelMutable consumes the updater,
  // ensuring it cannot touch a deleted entry or survive a journal yield.
  if (pv_.Encoding() == kEncodingStrMap2 && pv_.Size() == 0) {
    op_args_.GetDbSlice().DelMutable(op_args_.db_cntx, std::move(entry_));
    if (journal_)
      RecordJournal(op_args_, "DEL", {key_});
    return results;
  }

  entry_.post_updater.Run();
  if (journal_)
    Journal(results, values);
  return results;
}

// Records the applied effects using values captured during the update, without looking them
// up again. Only an extended or cleared deadline can need restoring on a lagging replica.
void FieldExpiry::Journal(absl::Span<const long> results, absl::Span<const OptStr> values) {
  DCHECK(!results.empty() || values.size() == fields_.size());

  Args updated, deleted{key_};
  for (size_t i = 0; i < fields_.size(); ++i) {
    // A read without an expiry option has no result codes; there a missing value means the field
    // was lazily expired while HGETEX read it.
    const long code = results.empty() ? (values[i] ? 0 : -2) : results[i];
    if (code == 1 && !exp_params_.persist)
      updated.push_back(fields_[i]);
    else if (code == 2 || (had_member_expiry_ && code == -2))
      deleted.push_back(fields_[i]);
  }

  // RecordJournal serializes before yielding. Write the borrowed values first; subsequent
  // records only reference command arguments, so they remain valid across yields.
  if (restored_.size() > 1)
    RecordJournal(op_args_, "HSET", restored_);
  if (deleted.size() > 1)
    RecordJournal(op_args_, "HDEL", deleted);
  if (!updated.empty())
    JournalHGetEx(op_args_, key_, exp_params_.DeadlineSec() * 1000, updated);
}

template <typename Map> vector<long> FieldExpiry::UpdateTTL(Map* owner, ExpireFlags flags) {
  uint32_t ttl_sec = exp_params_.TtlSec(op_args_.db_cntx.time_now_ms);
  auto before_update = [&](string_view field, auto& it) {
    // Only extending an existing deadline can lose a live value during delayed replay.
    // These entries already have TTL storage, so SetExpiryTime won't reallocate the value.
    if (journal_ && it.HasExpiry() && ttl_sec > it.ExpiryTime() - owner->time_now()) {
      restored_.insert(restored_.end(), {field, Value(it)});
    }
  };
  return ExpireElements(owner, fields_, ttl_sec, flags, before_update);
}

// Removes field TTLs by re-inserting the values without an expiry.
template <typename Map>
vector<long> FieldExpiry::PersistFields(Map* sm, absl::Span<const OptStr> values) {
  DCHECK_EQ(fields_.size(), values.size());

  vector<long> res;
  res.reserve(fields_.size());
  for (size_t i = 0; i < fields_.size(); ++i) {
    string_view field = fields_[i];
    auto it = sm->Find(field);
    if (it == sm->end()) {
      res.push_back(-2);
      continue;
    }
    if (it.HasExpiry()) {
      // Removing the TTL replaces the SDS entry. Borrow the saved HGETEX reply value instead.
      if (journal_)
        restored_.insert(restored_.end(), {field, *values[i]});
      sm->AddOrUpdate(field, Value(it), UINT32_MAX, false);
    }
    res.push_back(1);
  }
  return res;
}

// Replay the applied values with their stored deadlines, resolving NX/FNX/FXX and KEEPTTL
// on the master. Collect expiries before RecordJournal can yield and invalidate the hash.
void JournalHSetEx(const OpArgs& op_args, ArgSlice args, const PrimeValue& pv) {
  DCHECK_GE(args.size(), 3u);  // key plus at least one field/value pair
  absl::flat_hash_map<uint32_t, vector<string_view>> expiries;
  if (pv.Encoding() == kEncodingStrMap2 && pv.HasMemberExpiration()) {
    for (size_t i = 1; i < args.size(); i += 2) {
      if (int32_t expiry = FieldExpireTime(op_args.db_cntx, pv, args[i]); expiry >= 0)
        expiries[expiry].push_back(args[i]);
    }
  }
  RecordJournal(op_args, "HSET", args);
  for (const auto& [expiry, fields] : expiries)
    JournalHGetEx(op_args, args.front(), (uint64_t{expiry} + kMemberExpiryBase) * 1000, fields);
}

struct OpSetParams {
  enum class Mode : uint8_t {
    kNormal,  // overwrite every field
    kNX,      // set each field only if it does not already exist
    kFNX,     // set all fields only if none of them exist
    kFXX,     // set all fields only if all of them exist
  };

  // Selects how OpSet reports its result: Dragonfly returns the number of created fields, Redis
  // returns 1 when the fields were applied. (Tiering support is gated by ttl, not by format.)
  enum class Format : uint8_t { kDragonfly, kRedis };

  uint32_t ttl = UINT32_MAX;
  bool keepttl = false;
  Mode mode = Mode::kNormal;
  Format format = Format::kDragonfly;
  bool manual_journal = false;

  optional<util::fb2::Future<bool>>* backpressure = nullptr;
};

// OpSet's reported result: Dragonfly returns the number of newly created fields, Redis returns 1
// (the fields were applied — any FNX/FXX condition has already been verified by the caller).
uint32_t SetReply(const OpSetParams& op_sp, uint32_t created) {
  return op_sp.format == OpSetParams::Format::kRedis ? 1u : created;
}

OpResult<CbVariant<uint32_t>> OpSet(const OpArgs& op_args, string_view key,
                                    const ParsedArgs& values,
                                    const OpSetParams& op_sp = OpSetParams{}) {
  DCHECK(!values.empty() && 0 == values.size() % 2);
  VLOG(2) << "OpSet(" << key << ")";

  auto& db_slice = op_args.GetDbSlice();
  auto op_res = db_slice.AddOrFind(op_args.db_cntx, key, OBJ_HASH);
  RETURN_ON_BAD_STATUS(op_res);
  auto& add_res = *op_res;

  OpStatus materialized = MaterializeForHashIndex(op_args, key, &add_res);
  if (materialized != OpStatus::OK)
    return materialized;

  uint8_t* lp = nullptr;
  auto& it = add_res.it;
  PrimeValue& pv = it->second;
  const bool is_external = pv.IsExternal() && !pv.IsCool();
  if (is_external && op_sp.ttl != UINT32_MAX)
    return OpStatus::CANCELLED;  // member TTLs can't be stored in an offloaded hash

  // Only Dragonfly NX skips existing fields; FNX/FXX were already resolved by the caller, so every
  // other mode overwrites.
  const bool skip_existing = op_sp.mode == OpSetParams::Mode::kNX;
  // HSETEX journals its effect by hand so that deadlines replicate as absolute values.
  vector<string_view> journal_args;
  if (op_sp.manual_journal && op_args.shard->journal()) {
    journal_args.push_back(key);
    if (!skip_existing) {  // NX appends only the fields it actually creates, below
      for (auto arg : values)
        journal_args.push_back(arg);
    }
  }
  // Finish accounting before journaling can yield, on either mutation path.
  absl::Cleanup journal_on_exit = [&] {
    if (journal_args.size() > 1) {
      add_res.post_updater.Run();
      JournalHSetEx(op_args, journal_args, pv);
    }
  };

  // If the value is external, enqueue read and modify it there
  if (is_external) {
    using D = tiering::ListpackMapDecoder;
    util::fb2::Future<OpResult<uint32_t>> fut;
    auto read_cb = [fut, values, op_sp, skip_existing](io::Result<D*> res) mutable {
      if (!res) {
        fut.Resolve({OpStatus::IO_ERROR});
        return;
      }

      auto mutate_cb = [&] {
        uint32_t created = 0;
        auto& lw = *res.value()->GetMutable();
        for (size_t i = 0; i < values.size(); i += 2) {
          created += lw.Insert(values[i], values[i + 1], skip_existing);
        }
        return created;
      };
      const auto created = HashScope(mutate_cb);
      fut.Resolve(SetReply(op_sp, created));
    };

    op_args.shard->tiered_storage()->Read(std::make_pair(op_args.db_cntx.db_index, key),
                                          pv.GetExternalSlice(), D{}, std::move(read_cb),
                                          tiering::ReadOptions{.read_only = false});
    return CbVariant<uint32_t>{std::move(fut)};
  }

  if (add_res.is_new) {
    if (op_sp.ttl == UINT32_MAX) {
      lp = lpNew(0);
      pv.InitRobj(OBJ_HASH, kEncodingListPack, lp);
    } else {
      pv.InitRobj(OBJ_HASH, kEncodingStrMap2, NewStrMap());
    }
  } else {
    // Collect field names being modified for HNSW field data preservation.
    absl::InlinedVector<std::string_view, 4> field_names;
    for (size_t i = 0; i < values.size(); i += 2)
      field_names.push_back(values[i]);

    op_args.shard->search_indices()->RemoveDoc(key, op_args.db_cntx, pv, field_names);
  }

  if (pv.Encoding() == kEncodingListPack) {
    lp = (uint8_t*)pv.RObjPtr();

    if (op_sp.ttl != UINT32_MAX || !IsGoodForListpack(values, lp)) {
      void* sm = HSetFamily::ConvertToStrMap(lp);
      pv.InitRobj(OBJ_HASH, kEncodingStrMap2, sm);
      lp = nullptr;
    }
  }

  unsigned created = 0;

  if (lp) {
    size_t malloc_reserved = zmalloc_size(lp);
    size_t min_sz = EstimateListpackMinBytes(values);
    if (min_sz > malloc_reserved) {
      lp = (uint8_t*)zrealloc(lp, min_sz);
    }
    detail::ListpackWrap lw{lp};
    for (size_t i = 0; i < values.size(); i += 2) {
      created += lw.Insert(values[i], values[i + 1], skip_existing);
    }
    pv.SetRObjPtr(lw.GetPointer());
  } else {
    DCHECK_EQ(kEncodingStrMap2, pv.Encoding());  // Dictionary
    VisitMap(GetStringMap(pv, op_args.db_cntx), [&](auto* sm) {
      sm->Reserve(values.size() / 2);
      bool added;

      for (size_t i = 0; i < values.size(); i += 2) {
        string_view field = values[i];
        string_view value = values[i + 1];
        if (skip_existing)
          added = sm->AddOrSkip(field, value, op_sp.ttl);
        else
          added = sm->AddOrUpdate(field, value, op_sp.ttl, op_sp.keepttl);

        created += unsigned(added);
        if (skip_existing && added && !journal_args.empty())
          journal_args.insert(journal_args.end(), {field, value});
      }
    });
  }

  op_args.shard->search_indices()->AddDoc(key, op_args.db_cntx, &pv);

  if (auto* ts = op_args.shard->tiered_storage(); ts) {
    StashPrimeValue(op_args.db_cntx.db_index, key, it->first, &pv, ts, op_sp.backpressure);
  }

  return CbVariant<uint32_t>{SetReply(op_sp, created)};
}

void HGetGeneric(uint8_t getall_mask, CommandContext* cmd_cntx) {
  auto cb = [getall_mask](const HMapWrap& hw) -> OpResult<vector<string>> {
    vector<string> res;
    bool keyval = (getall_mask == (FIELDS | VALUES));
    res.reserve(hw.Length() * (keyval ? 2 : 1));

    hw.ForEach([&](string_view key, string_view value) {
      if (getall_mask & FIELDS)
        res.emplace_back(key);
      if (getall_mask & VALUES)
        res.emplace_back(value);
    });

    return res;
  };

  OpResult<vector<string>> result = ExecuteRO(cmd_cntx->tx(), cb);
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  switch (result.status()) {
    case OpStatus::OK:
    case OpStatus::KEY_NOTFOUND: {
      bool is_map = (getall_mask == (VALUES | FIELDS));
      return rb->SendBulkStrArr(*result, is_map ? CollectionType::MAP : CollectionType::ARRAY);
    }
    default:
      return cmd_cntx->SendError(result.status());
  };
}

OpResult<vector<long>> OpHExpire(const OpArgs& op_args, string_view key, uint32_t ttl_sec,
                                 ExpireFlags flags, const ParsedArgs& values) {
  auto& db_slice = op_args.GetDbSlice();
  auto op_res = db_slice.FindMutable(op_args.db_cntx, key, OBJ_HASH);
  RETURN_ON_BAD_STATUS(op_res);

  PrimeValue* pv = &((*op_res).it->second);
  if (pv->IsExternal() && !pv->IsCool())
    return OpStatus::CANCELLED;  // can't mutate offloaded hashes synchronously

  uint64_t now_ms = op_args.db_cntx.time_now_ms;
  DbSlice::ExpireParams exp_params{TimeUnit::SEC, ttl_sec, now_ms};
  FieldExpiry expiry{op_args, key, values, exp_params, *op_res};
  return expiry.Apply(flags);
}

// Fields set with a deadline that has already passed expire at once, so they are deleted.
OpResult<CbVariant<uint32_t>> OpSetExpired(const OpArgs& op_args, string_view key,
                                           const ParsedArgs& values,
                                           const DbSlice::ExpireParams& exp_params) {
  auto op_res = op_args.GetDbSlice().FindMutable(op_args.db_cntx, key, OBJ_HASH);
  if (op_res.status() == OpStatus::KEY_NOTFOUND)
    return CbVariant<uint32_t>{1u};
  RETURN_ON_BAD_STATUS(op_res);

  PrimeValue& pv = op_res->it->second;
  if (pv.IsExternal() && !pv.IsCool())
    return OpStatus::CANCELLED;  // can't mutate offloaded hashes synchronously

  absl::InlinedVector<string_view, 4> names;
  for (size_t i = 0; i < values.size(); i += 2)
    names.push_back(values[i]);
  const ParsedArgs fields{ArgSlice{names}};
  FieldExpiry{op_args, key, fields, exp_params, *op_res}.Apply(ExpireFlags::EXPIRE_ALWAYS);
  return CbVariant<uint32_t>{1u};
}

// Evaluates the FNX/FXX collective condition of HSETEX.
//   fnx=true  (FNX): holds only if NONE of the fields exist.
//   fnx=false (FXX): holds only if ALL of the fields exist.
// A missing key counts as "no fields exist".
OpResult<bool> CheckHSetExCondition(const OpArgs& op_args, string_view key,
                                    const ParsedArgs& fields, bool fnx) {
  auto& db_slice = op_args.GetDbSlice();
  auto res = db_slice.FindReadOnly(op_args.db_cntx, key, OBJ_HASH);
  if (!res) {
    if (res.status() == OpStatus::KEY_NOTFOUND)
      return fnx;  // none exist: FNX holds, FXX fails
    return res.status();
  }

  const PrimeValue& pv = (*res)->second;
  if (pv.IsExternal() && !pv.IsCool())
    return OpStatus::CANCELLED;  // can't inspect offloaded hashes synchronously

  // Only a TTL-carrying StringMap can hold lazily expired fields needing compensation.
  const bool had_member_expiry = pv.Encoding() == kEncodingStrMap2 && pv.HasMemberExpiration();

  HMapWrap hw{pv, op_args.db_cntx};
  bool holds = true;
  absl::InlinedVector<string_view, 4> missing{key};
  for (size_t i = 0; i < fields.size(); i += 2) {
    const bool found = bool(hw.Find(fields[i]));
    if (had_member_expiry && !found)
      missing.push_back(fields[i]);
    // FNX requires every field to be absent; FXX requires every field to be present.
    if (fnx == found) {
      holds = false;
      break;
    }
  }
  if (hw.Length() == 0) {  // Find() may have lazily expired fields and emptied the hash.
    DeleteHw(hw, op_args, key);
  } else if (missing.size() > 1 && op_args.shard->journal()) {
    // A field probed while lazily expired is still alive on a lagging replica and the
    // replayed condition would decide differently there; delete it explicitly first.
    RecordJournal(op_args, "HDEL"sv, missing);
  }
  return holds;
}

struct HSetExParams {
  OpSetParams op_sp;
  ExpiryOption expiry;
  CmdArgParser::Range fields;  // field/value pairs; valid only when the parser has no error.
  optional<DbSlice::ExpireParams> passed_deadline;
};

// Field deadlines are stored with second resolution and rounded up, so a maximal relative TTL
// journaled as an absolute deadline may exceed the cap by less than a second on replay.
bool IsValidFieldExpiry(const DbSlice::ExpireParams& params, ExpT type, uint64_t now_ms) {
  const bool absolute = type == ExpT::EXAT || type == ExpT::PXAT;
  return params.IsValid(now_ms, kMaxExpireDeadlineMs + (absolute ? 999 : 0));
}

// Parses HSETEX arguments after the key, reporting any error into `parser` (surfaced by the caller
// via RETURN_ON_PARSE_ERROR). `cmd_name` is only used to format error messages.
//
// Dragonfly format: HSETEX key [NX | FNX | FXX] [KEEPTTL] ttl_sec field value [field value ...]
// Redis format:     HSETEX key [FNX | FXX] [EX sec | PX ms | EXAT ts-sec | PXAT ts-ms | KEEPTTL]
//                          FIELDS numfields field value [field value ...]
//
// The syntaxes are told apart by the token following the leading flags: the Redis format has its
// mandatory FIELDS keyword, the Dragonfly format a bare numeric ttl_sec. NX (per-field skip) and
// the collective FNX/FXX condition are mutually exclusive; FNX/FXX behave identically in both
// syntaxes (set all-or-nothing). Only the reported value differs (see OpSetParams::Format).
HSetExParams ParseHSetEx(CmdArgParser* parser, string_view cmd_name, uint64_t now_ms) {
  using Mode = OpSetParams::Mode;
  using Format = OpSetParams::Format;

  static constexpr auto kGrammar = Compile(
      Options(Into(&HSetExParams::op_sp, OneOf("", Map(&OpSetParams::mode, "NX", Mode::kNX, "FNX",
                                                       Mode::kFNX, "FXX", Mode::kFXX))),
              Into(&HSetExParams::op_sp, OneOf("", Exist("KEEPTTL", &OpSetParams::keepttl))),
              Into(&HSetExParams::expiry, ExpiryOneOf())));
  HSetExParams res = kGrammar.Apply(parser);
  OpSetParams& op_sp = res.op_sp;
  ExpiryOption& expiry = res.expiry;

  if (expiry.value) {
    DbSlice::ExpireParams expire_params{expiry.type, *expiry.value, now_ms};
    // Zero and past deadlines are allowed, but negative input must not become "expire now".
    if (*expiry.value < 0 || !IsValidFieldExpiry(expire_params, expiry.type, now_ms)) {
      parser->ReportCustom(InvalidExpireTime(cmd_name));
    } else if (expire_params.IsExpired(now_ms)) {
      res.passed_deadline = expire_params;
    } else {
      op_sp.ttl = expire_params.TtlSec(now_ms);
    }
  }

  // FIELDS marks the Redis format, a bare ttl_sec the Dragonfly format. The parser short-circuits
  // once errored, so the steps below need no per-step checks.
  if (parser->Check("FIELDS")) {
    op_sp.format = Format::kRedis;
    if (op_sp.mode == Mode::kNX || (op_sp.keepttl && expiry.value))
      parser->Report(CmdArgParser::CUSTOM_ERROR);  // NX is Dragonfly-only; one expiry option max
    res.fields = parser->NextRange(2, kNumFieldsMismatch, /*consume_all=*/true);
  } else if (expiry.value) {
    // EX/PX/EXAT/PXAT belong to the Redis form; without FIELDS the command is malformed.
    parser->Report(CmdArgParser::CUSTOM_ERROR);
  } else {
    op_sp.format = Format::kDragonfly;
    int64_t ttl_sec = parser->Next<FInt<int64_t{1}, kMaxExpireDeadlineSec>>();
    op_sp.ttl = DbSlice::ExpireParams{TimeUnit::SEC, ttl_sec, now_ms}.TtlSec(now_ms);

    res.fields = parser->RemainingRange();
    if (res.fields.empty() || res.fields.size() % 2 != 0)
      parser->ReportCustom(WrongNumArgsError(cmd_name));
  }
  return res;
}

void HSetEx(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  uint64_t now_ms = cmd_cntx->tx()->GetDbContext().time_now_ms;
  HSetExParams parsed = ParseHSetEx(&parser, cmd_cntx->cid()->name(), now_ms);
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);
  parsed.op_sp.manual_journal = true;

  // Evaluate the FNX/FXX condition (if any), then let OpSet set the fields and report the
  // format-appropriate value (created count for Dragonfly, 1 for Redis).
  auto cb = [&](Transaction* t, EngineShard* shard) -> OpResult<CbVariant<uint32_t>> {
    using Mode = OpSetParams::Mode;
    auto op_args = t->GetOpArgs(shard);
    const OpSetParams& op_sp = parsed.op_sp;
    if (op_sp.mode == Mode::kFNX || op_sp.mode == Mode::kFXX) {
      OpResult<bool> cond =
          CheckHSetExCondition(op_args, key, parsed.fields, op_sp.mode == Mode::kFNX);
      RETURN_ON_BAD_STATUS(cond);
      if (!*cond)
        return CbVariant<uint32_t>{uint32_t(0)};  // condition not met -> nothing set
    }
    if (parsed.passed_deadline)
      return OpSetExpired(op_args, key, parsed.fields, *parsed.passed_deadline);
    return OpSet(op_args, key, parsed.fields, op_sp);
  };

  OpResult<uint32_t> result = Unwrap(cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb)));
  if (result)
    cmd_cntx->rb()->SendLong(*result);
  else
    cmd_cntx->SendError(result.status());
}

struct HSetReplies {
  void Send(OpResult<uint32_t> result) const {
    switch (result.status()) {
      case OpStatus::OK:
      case OpStatus::KEY_NOTFOUND:
        return cmd_cntx->SendLong(result.value_or(0));
      default:
        return cmd_cntx->SendError(result.status());
    };
  }

  CommandContext* cmd_cntx;
};

void CmdHDel(CmdArgParser parser, CommandContext* cmd_cntx) {
  parser.Next();  // skip key
  // Collect field names for HNSW data preservation.
  ParsedArgs fields_span = parser.RemainingRange(WrongNumArgsError("HDEL"));
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  absl::InlinedVector<std::string_view, 4> field_names;
  for (auto f : fields_span)
    field_names.push_back(f);

  auto cb = [&](HMapWrap& hw) -> OpResult<uint32_t> {
    unsigned deleted = 0;
    for (string_view s : fields_span)
      deleted += hw.Erase(s);
    return deleted;
  };
  HSetReplies{cmd_cntx}.Send(ExecuteW(cmd_cntx->tx(), std::move(cb), std::move(field_names)));
}

void CmdHExpire(CmdArgParser parser, CommandContext* cmd_cntx) {
  using MinMaxTtl = FInt<int64_t{0}, kMaxExpireDeadlineSec>;
  auto [key, ttl_sec] = parser.Next<string_view, MinMaxTtl>();

  ExpireFlags flags = parser
                          .TryMapNext("NX", ExpireFlags::EXPIRE_NX, "XX", ExpireFlags::EXPIRE_XX,
                                      "GT", ExpireFlags::EXPIRE_GT, "LT", ExpireFlags::EXPIRE_LT)
                          .value_or(ExpireFlags::EXPIRE_ALWAYS);

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  if (parser.HasError()) {
    return cmd_cntx->SendError(parser.TakeError().MakeReply());
  }
  if (!parser.Check("FIELDS"sv)) {
    return cmd_cntx->SendError("Mandatory argument FIELDS is missing or not at the right position",
                               kSyntaxErrType);
  }

  CmdArgParser::Range fields = parser.NextRange(1, kNumFieldsMismatch, /*consume_all=*/true);

  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpHExpire(t->GetOpArgs(shard), key, ttl_sec, flags, fields);
  };
  OpResult<vector<long>> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));

  switch (result.status()) {
    case OpStatus::OK:
      return rb->SendLongArr(absl::MakeConstSpan(result.value()));
    case OpStatus::KEY_NOTFOUND:
      return rb->SendLongArr(absl::MakeConstSpan(vector<long>(fields.size(), -2)));
    default:
      return cmd_cntx->SendError(result.status());
  };
}

enum class FieldExpireOutput : uint8_t {
  kTtlSeconds,    // remaining time-to-live in seconds (HTTL)
  kPExpireTimeMs  // absolute expiration as a Unix timestamp in milliseconds (HPEXPIRETIME)
};

template <FieldExpireOutput kOut>
OpResult<vector<int64_t>> OpHExpireTime(Transaction* t, EngineShard* shard, string_view key,
                                        const ParsedArgs& fields) {
  auto& db_slice = t->GetDbSlice(shard->shard_id());
  const DbContext& db_cntx = t->GetDbContext();
  auto it_res = db_slice.FindReadOnly(db_cntx, key, OBJ_HASH);
  RETURN_ON_BAD_STATUS(it_res);

  const PrimeValue& pv = (*it_res)->second;
  if (pv.IsExternal() && !pv.IsCool())
    return OpStatus::CANCELLED;  // can't inspect offloaded hashes synchronously

  vector<int64_t> res;
  res.reserve(fields.size());

  for (auto field : fields) {
    int32_t exp_time = FieldExpireTime(db_cntx, pv, field);
    if (exp_time <= 0) {
      // -3 from FieldExpireTime means field not found -> -2; -1 means no expiry -> stays -1.
      res.push_back(exp_time == -3 ? -2 : exp_time);
    } else if constexpr (kOut == FieldExpireOutput::kTtlSeconds) {
      res.push_back(int64_t(exp_time) - MemberTimeSeconds(db_cntx.time_now_ms));
    } else {
      // FieldExpireTime is relative to kMemberExpiryBase; convert to an absolute Unix ms timestamp.
      res.push_back((static_cast<int64_t>(exp_time) + static_cast<int64_t>(kMemberExpiryBase)) *
                    1000);
    }
  }

  // FieldExpireTime triggers lazy field expiry; drop the key if all fields are now gone.
  DeleteCollectionIfEmpty(db_slice, db_cntx, key, pv);

  return res;
}

// Shared handler for HTTL and HPEXPIRETIME; the per-field value format differs via kOut. A missing
// key replies with -2 for every requested field.
template <FieldExpireOutput kOut>
void HExpireTimeGeneric(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  parser.ExpectTag("FIELDS", "Mandatory argument FIELDS is missing or not at the right position");
  CmdArgParser::Range fields =
      parser.NextRange(1, kNumFieldsMismatch, /*consume_all=*/true, kInvalidNumFields);

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpHExpireTime<kOut>(t, shard, key, fields);
  };
  OpResult<vector<int64_t>> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));

  switch (result.status()) {
    case OpStatus::OK:
      return rb->SendLongArr(absl::MakeConstSpan(result.value()));
    case OpStatus::KEY_NOTFOUND:
      return rb->SendLongArr(absl::MakeConstSpan(vector<int64_t>(fields.size(), -2)));
    default:
      return cmd_cntx->SendError(result.status());
  };
}

void CmdHTtl(CmdArgParser parser, CommandContext* cmd_cntx) {
  HExpireTimeGeneric<FieldExpireOutput::kTtlSeconds>(std::move(parser), cmd_cntx);
}

void CmdHPExpireTime(CmdArgParser parser, CommandContext* cmd_cntx) {
  HExpireTimeGeneric<FieldExpireOutput::kPExpireTimeMs>(std::move(parser), cmd_cntx);
}

OpResult<vector<OptStr>> OpHGetEx(const OpArgs& op_args, string_view key, const ParsedArgs& fields,
                                  const DbSlice::ExpireParams& exp_params) {
  auto& db_slice = op_args.GetDbSlice();
  auto op_res = db_slice.FindMutable(op_args.db_cntx, key, OBJ_HASH);
  RETURN_ON_BAD_STATUS(op_res);
  PrimeValue* pv = &((*op_res).it->second);

  if (pv->IsExternal() && !pv->IsCool())
    return OpStatus::CANCELLED;  // offloaded hashes can't be read/mutated synchronously

  FieldExpiry expiry{op_args, key, fields, exp_params, *op_res};
  // Capture the current field values before mutating TTLs: a past/zero expiry deletes the field,
  // but its value must still be returned (Redis semantics).
  vector<OptStr> values;
  {
    HMapWrap hw{*pv, op_args.db_cntx};
    values = std::move(*OpHMGet(hw, fields));
  }

  expiry.Apply(ExpireFlags::EXPIRE_ALWAYS, values);
  return values;
}

void CmdHGetEx(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();

  uint64_t now_ms = cmd_cntx->tx()->GetDbContext().time_now_ms;
  static constexpr auto kGrammar = Compile(Options(ExpiryOrPersist()));
  auto opts = kGrammar.Apply(&parser);

  DbSlice::ExpireParams exp_params;
  exp_params.persist = opts.persist;
  if (opts.expiry.value) {
    exp_params = DbSlice::ExpireParams{opts.expiry.type, *opts.expiry.value, now_ms};
    // Zero and past deadlines are allowed, but negative input must not become "expire now".
    if (*opts.expiry.value < 0 || !IsValidFieldExpiry(exp_params, opts.expiry.type, now_ms))
      parser.ReportCustom(InvalidExpireTime(cmd_cntx->cid()->name()));
  }

  parser.ExpectTag("FIELDS", "Mandatory argument FIELDS is missing or not at the right position");
  CmdArgParser::Range fields =
      parser.NextRange(1, kNumFieldsMismatch, /*consume_all=*/true, kInvalidNumFields);

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpHGetEx(t->GetOpArgs(shard), key, fields, exp_params);
  };
  OpResult<vector<OptStr>> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));

  switch (result.status()) {
    case OpStatus::OK:
    case OpStatus::KEY_NOTFOUND: {
      RedisReplyBuilder::ArrayScope scope{rb, fields.size()};
      for (size_t i = 0; i < fields.size(); i++) {
        if (result.ok() && (*result)[i].has_value())
          rb->SendBulkString(*(*result)[i]);
        else
          rb->SendNull();
      }
    } break;
    default:
      cmd_cntx->SendError(result.status());
  };
}

void CmdHGet(CmdArgParser parser, CommandContext* cmd_cntx) {
  parser.Next();  // skip key
  auto cb = [field = parser.Next()](const HMapWrap& hw) -> OpResult<string> {
    if (auto it = hw.Find(field); it)
      return string{it->second};
    return OpStatus::KEY_NOTFOUND;
  };

  OpResult<string> result = ExecuteRO(cmd_cntx->tx(), cb);
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  switch (result.status()) {
    case OpStatus::OK:
      return rb->SendBulkString(*result);
    case OpStatus::KEY_NOTFOUND:
      return rb->SendNull();
    default:
      return cmd_cntx->SendError(result.status());
  };
}

void CmdHMGet(CmdArgParser parser, CommandContext* cmd_cntx) {
  parser.Next();  // skip key
  ParsedArgs fields = parser.UnparsedArgs();
  auto cb = [fields](const HMapWrap& hw) { return OpHMGet(hw, fields); };

  OpResult<vector<OptStr>> result = ExecuteRO(cmd_cntx->tx(), cb);
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  switch (result.status()) {
    case OpStatus::OK:
    case OpStatus::KEY_NOTFOUND: {
      RedisReplyBuilder::ArrayScope scope{rb, fields.size()};
      for (size_t i = 0; i < fields.size(); i++) {
        if (result.ok() && (*result)[i].has_value())
          rb->SendBulkString(*(*result)[i]);
        else
          rb->SendNull();
      }
    } break;
    default:
      cmd_cntx->SendError(result.status());
  };
}

void CmdHStrLen(CmdArgParser parser, CommandContext* cmd_cntx) {
  parser.Next();  // skip key
  auto cb = [field = parser.Next()](const HMapWrap& hw) -> OpResult<uint32_t> {
    if (auto it = hw.Find(field); it)
      return it->second.length();
    return OpStatus::KEY_NOTFOUND;
  };
  HSetReplies{cmd_cntx}.Send(ExecuteRO(cmd_cntx->tx(), cb));
}

void CmdHLen(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto cb = [](const HMapWrap& hw) -> OpResult<uint32_t> { return hw.Length(); };
  HSetReplies{cmd_cntx}.Send(ExecuteRO(cmd_cntx->tx(), cb));
}

void CmdHExists(CmdArgParser parser, CommandContext* cmd_cntx) {
  parser.Next();  // skip key
  auto cb = [field = parser.Next()](const HMapWrap& hw) -> OpResult<uint32_t> {
    return hw.Find(field) ? 1 : 0;
  };
  HSetReplies{cmd_cntx}.Send(ExecuteRO(cmd_cntx->tx(), cb));
}

void CmdHIncrBy(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  string_view field = parser.Next();
  int64_t ival = parser.Next<int64_t>();
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  IncrByParam param{ival};

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpIncrBy(t->GetOpArgs(shard), key, field, &param);
  };

  OpStatus status = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));

  if (status == OpStatus::OK) {
    cmd_cntx->SendLong(get<int64_t>(param));
  } else {
    switch (status) {
      case OpStatus::INVALID_VALUE:
        cmd_cntx->SendError("hash value is not an integer");
        break;
      case OpStatus::OUT_OF_RANGE:
        cmd_cntx->SendError(kIncrOverflow);
        break;
      default:
        cmd_cntx->SendError(status);
        break;
    }
  }
}

void CmdHIncrByFloat(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  string_view field = parser.Next();
  string_view incr_arg = parser.Next();
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  long double incr = 0;
  if (!ParseLongDouble(incr_arg, &incr))
    return cmd_cntx->SendError(kInvalidFloatErr);
  if (isinf(incr))
    return cmd_cntx->SendError(kNanOrInfDuringIncr);

  IncrByParam param{incr};

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpIncrBy(t->GetOpArgs(shard), key, field, &param);
  };

  OpStatus status = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));

  if (status == OpStatus::OK) {
    auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
    rb->SendBulkString(get<string>(param));
  } else {
    switch (status) {
      case OpStatus::INVALID_VALUE:
        cmd_cntx->SendError("hash value is not a float");
        break;
      default:
        cmd_cntx->SendError(status);
        break;
    }
  }
}

void CmdHKeys(CmdArgParser parser, CommandContext* cmd_cntx) {
  HGetGeneric(FIELDS, cmd_cntx);
}

void CmdHVals(CmdArgParser parser, CommandContext* cmd_cntx) {
  HGetGeneric(VALUES, cmd_cntx);
}

void CmdHGetAll(CmdArgParser parser, CommandContext* cmd_cntx) {
  HGetGeneric(GetAllMode::FIELDS | GetAllMode::VALUES, cmd_cntx);
}

void CmdHScan(CmdArgParser parser, CommandContext* cmd_cntx) {
  parser.Next();  // skip key
  std::string_view token = parser.Next();
  uint64_t cursor = 0;
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  if (!absl::SimpleAtoi(token, &cursor)) {
    return rb->SendError("invalid cursor");
  }

  // HSCAN key cursor [MATCH pattern] [COUNT count] [NOVALUES]
  if (cmd_cntx->tail_args().size() > 7) {
    DVLOG(1) << "got " << cmd_cntx->tail_args().size() << " this is more than it should be";
    return rb->SendError(kSyntaxErr);
  }

  OpResult<ScanOpts> ops = ScanOpts::TryFrom(cmd_cntx->tail_args().Tail(2), true);
  if (!ops) {
    DVLOG(1) << "HScan invalid args - return " << ops << " to the user";
    return cmd_cntx->SendError(ops.status());
  }

  const ScanOpts& scan_op = ops.value();
  auto cb = [&](const HMapWrap& hw) { return OpScan(hw, &cursor, scan_op); };

  OpResult<StringVec> result = ExecuteRO(cmd_cntx->tx(), cb);
  switch (result.status()) {
    case OpStatus::KEY_NOTFOUND:
      cursor = 0;
      [[fallthrough]];
    case OpStatus::OK: {
      std::string cursor_str = absl::StrCat(cursor);
      RedisReplyBuilder::ArrayScope scope{rb, 2};
      rb->SendBulkString(cursor_str);
      rb->SendBulkStrArr(*result);
      break;
    }
    default:
      cmd_cntx->SendError(result.status());
  }
}

void CmdHSet(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view cmd{cmd_cntx->cid()->name()};
  auto* rb = cmd_cntx->rb();
  // tail_args = key + field/value pairs; a valid command has an odd count.
  if (cmd_cntx->tail_args().size() % 2 != 1) {
    return rb->SendError(facade::WrongNumArgsError(cmd), kSyntaxErrType);
  }

  string_view key = parser.Next();

  optional<util::fb2::Future<bool>> tiered_backpressure;
  OpSetParams params{.backpressure = &tiered_backpressure};

  ParsedArgs values = parser.UnparsedArgs();
  auto cb = [&, values](Transaction* t, EngineShard* shard) {
    return OpSet(t->GetOpArgs(shard), key, values, params);
  };

  auto delayed_result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  OpResult<uint32_t> result = Unwrap(std::move(delayed_result));

  if (tiered_backpressure)
    tiered_backpressure->GetFor(10ms);

  if (result && cmd == "HSET") {
    rb->SendLong(*result);
  } else {
    cmd_cntx->SendError(result.status());
  }
}

void CmdHSetNx(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();

  ParsedArgs values = parser.RemainingRange(WrongNumArgsError("HSETNX"));
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  auto cb = [&, values](Transaction* t, EngineShard* shard) {
    return OpSet(t->GetOpArgs(shard), key, values, OpSetParams{.mode = OpSetParams::Mode::kNX});
  };
  HSetReplies{cmd_cntx}.Send(Unwrap(cmd_cntx->tx()->ScheduleSingleHopT(cb)));
}

void StrVecEmplaceBack(StringVec& str_vec, const listpackEntry& lp) {
  if (lp.sval) {
    str_vec.emplace_back(reinterpret_cast<char*>(lp.sval), lp.slen);
    return;
  }
  str_vec.emplace_back(absl::StrCat(lp.lval));
}

void CmdHRandField(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  string_view key = parser.Next();
  bool has_count = parser.HasNext();
  int32_t count = has_count ? parser.Next<int32_t>("count value is not an integer") : 0;
  bool with_values = parser.Check("WITHVALUES");

  if (!parser.Finalize())
    return rb->SendError(parser.TakeError().MakeReply());

  if (count < -kMaxRandCount) {
    return rb->SendError(absl::StrCat("COUNT magnitude exceeds the maximum of ", kMaxRandCount));
  }

  auto cb = [&](Transaction* t, EngineShard* shard) -> OpResult<StringVec> {
    auto& db_slice = t->GetDbSlice(shard->shard_id());
    DbContext db_context = t->GetDbContext();
    auto it_res = db_slice.FindReadOnly(db_context, key, OBJ_HASH);

    if (!it_res)
      return it_res.status();

    const PrimeValue& pv = it_res.value()->second;
    StringVec str_vec;

    if (pv.Encoding() == kEncodingStrMap2) {
      // Appends the picks to str_vec and returns whether the map is empty.
      auto pick = [&](auto* string_map) {
        constexpr bool kIsOAH = is_same_v<decltype(string_map), OAHMap*>;
        if (!has_count) {
          if constexpr (kIsOAH) {
            if (auto it = string_map->GetRandomMember(); it != string_map->end()) {
              auto field = Key(it);
              str_vec.emplace_back(GetKeyView(field));
            }
          } else {
            auto opt_pair = string_map->RandomPair();
            if (opt_pair.has_value()) {
              auto [key, value] = *opt_pair;
              str_vec.emplace_back(key, sdslen(key));
            }
          }
        } else {
          size_t real_size = string_map->SizeSlow();
          size_t actual_count =
              (count >= 0) ? std::min(size_t(count), real_size) : size_t(-int64_t(count));
          std::vector<conditional_t<kIsOAH, string, sds>> keys, vals;
          if (real_size > 0 && actual_count > 0) {
            if (count >= 0) {
              string_map->RandomPairsUnique(actual_count, keys, vals, with_values);
            } else {
              string_map->RandomPairs(actual_count, keys, vals, with_values);
            }
          }
          for (size_t i = 0; i < keys.size(); ++i) {
            if constexpr (kIsOAH) {
              str_vec.push_back(std::move(keys[i]));
              if (with_values)
                str_vec.push_back(std::move(vals[i]));
            } else {
              str_vec.emplace_back(keys[i], sdslen(keys[i]));
              if (with_values) {
                str_vec.emplace_back(vals[i], sdslen(vals[i]));
              }
            }
          }
        }
        return string_map->Empty();
      };

      // Can happen if we use a TTL on hash members.
      if (VisitMap(GetStringMap(pv, db_context), pick)) {
        DeleteCollectionIfEmpty(db_slice, db_context, key, pv);
        return facade::OpStatus::KEY_NOTFOUND;
      }
    } else if (pv.Encoding() == kEncodingListPack) {
      uint8_t* lp = (uint8_t*)pv.RObjPtr();
      size_t lplen = lpLength(lp);
      CHECK(lplen > 0 && lplen % 2 == 0);
      size_t hlen = lplen / 2;
      if (!has_count) {
        listpackEntry key;
        lpRandomPair(lp, hlen, &key, NULL);
        StrVecEmplaceBack(str_vec, key);
      } else {
        size_t actual_count = (count >= 0) ? std::min(size_t(count), hlen) : abs(count);
        std::unique_ptr<listpackEntry[]> keys = nullptr, vals = nullptr;
        keys = std::make_unique<listpackEntry[]>(actual_count);
        if (with_values)
          vals = std::make_unique<listpackEntry[]>(actual_count);

        // count has been specified.
        if (count >= 0)
          // always returns unique entries.
          lpRandomPairsUnique(lp, actual_count, keys.get(), vals.get());
        else
          // allows non-unique entries.
          lpRandomPairs(lp, actual_count, keys.get(), vals.get());

        for (size_t i = 0; i < actual_count; ++i) {
          StrVecEmplaceBack(str_vec, keys[i]);
          if (with_values) {
            StrVecEmplaceBack(str_vec, vals[i]);
          }
        }
      }
    } else {
      LOG(FATAL) << "Invalid encoding " << pv.Encoding();
    }
    return str_vec;
  };

  OpResult<StringVec> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (result) {
    if (result->size() == 1 && !has_count)
      rb->SendBulkString(result->front());
    else if (with_values) {
      const auto result_size = result->size();
      DCHECK(result_size % 2 == 0)
          << "unexpected size of strings " << result_size << ", expected pairs";
      SinkReplyBuilder::ReplyScope scope{rb};
      const bool is_resp3 = rb->IsResp3();
      rb->StartArray(is_resp3 ? result_size / 2 : result_size);
      for (size_t i = 0; i < result_size; i += 2) {
        if (is_resp3)
          rb->StartArray(2);
        rb->SendBulkString((*result)[i]);
        rb->SendBulkString((*result)[i + 1]);
      }
    } else
      rb->SendBulkStrArr(*result, CollectionType::ARRAY);
  } else if (result.status() == OpStatus::KEY_NOTFOUND) {
    if (!has_count)
      rb->SendNull();
    else
      rb->SendEmptyArray();
  } else {
    cmd_cntx->SendError(result.status());
  }
}

}  // namespace

using CI = CommandId;

#define HFUNC(x) SetHandler(&Cmd##x)

void HSetFamily::Register(CommandRegistry* registry) {
  constexpr auto kExpiryOpts = CO::JOURNALED | CO::FAST | CO::DENYOOM | CO::NO_AUTOJOURNAL;

  registry->StartFamily(acl::HASH);
  *registry << CI{"HDEL", CO::FAST | CO::JOURNALED, -3, 1, 1}.HFUNC(HDel)
            << CI{"HLEN", CO::FAST | CO::READONLY, 2, 1, 1}.HFUNC(HLen)
            << CI{"HEXISTS", CO::FAST | CO::READONLY, 3, 1, 1}.HFUNC(HExists)
            << CI{"HGET", CO::FAST | CO::READONLY, 3, 1, 1}.HFUNC(HGet)
            << CI{"HGETALL", CO::READONLY, 2, 1, 1}.HFUNC(HGetAll)
            << CI{"HMGET", CO::FAST | CO::READONLY, -3, 1, 1}.HFUNC(HMGet)
            << CI{"HMSET", CO::JOURNALED | CO::FAST | CO::DENYOOM, -4, 1, 1}.HFUNC(HSet)
            << CI{"HINCRBY", CO::RW | CO::DENYOOM | CO::FAST, 4, 1, 1}.HFUNC(HIncrBy)
            << CI{"HINCRBYFLOAT", CO::RW | CO::DENYOOM | CO::FAST | CO::NO_AUTOJOURNAL, 4, 1, 1}
                   .HFUNC(HIncrByFloat)
            << CI{"HKEYS", CO::READONLY, 2, 1, 1}.HFUNC(HKeys)
            << CI{"HEXPIRE", kExpiryOpts, -5, 1, 1}.HFUNC(HExpire)
            << CI{"HPEXPIRETIME", CO::READONLY | CO::FAST, -4, 1, 1}.HFUNC(HPExpireTime)
            << CI{"HGETEX", kExpiryOpts | CO::RW, -4, 1, 1}.HFUNC(HGetEx)
            << CI{"HTTL", CO::READONLY | CO::FAST, -4, 1, 1}.HFUNC(HTtl)
            << CI{"HRANDFIELD", CO::READONLY, -2, 1, 1}.HFUNC(HRandField)
            << CI{"HSCAN", CO::READONLY, -3, 1, 1}.HFUNC(HScan)
            << CI{"HSET", CO::JOURNALED | CO::FAST | CO::DENYOOM, -4, 1, 1}.HFUNC(HSet)
            << CI{"HSETEX", kExpiryOpts, -5, 1, 1}.SetHandler(HSetEx)
            << CI{"HSETNX", CO::JOURNALED | CO::DENYOOM | CO::FAST, 4, 1, 1}.HFUNC(HSetNx)
            << CI{"HSTRLEN", CO::READONLY | CO::FAST, 3, 1, 1}.HFUNC(HStrLen)
            << CI{"HVALS", CO::READONLY, 2, 1, 1}.HFUNC(HVals);
}

auto HSetFamily::LoadZiplistBlob(std::string_view blob, PrimeValue* pv) -> LoadBlobResult {
  unsigned char* lp = lpNew(blob.size());
  if (!ZiplistPairsConvertAndValidateIntegrity((const uint8_t*)blob.data(), blob.size(), &lp)) {
    LOG(ERROR) << "Hash ziplist integrity check failed.";
    zfree(lp);
    return LoadBlobResult::kCorrupted;
  }

  if (lpLength(lp) == 0) {
    lpFree(lp);
    return LoadBlobResult::kEmpty;
  }

  if (lpBytes(lp) > server.max_listpack_map_bytes) {
    void* sm = ConvertToStrMap(lp);
    lpFree(lp);
    pv->InitRobj(OBJ_HASH, kEncodingStrMap2, sm);
  } else {
    lp = lpShrinkToFit(lp);
    pv->InitRobj(OBJ_HASH, kEncodingListPack, lp);
  }

  return LoadBlobResult::kSuccess;
}

auto HSetFamily::LoadListpackBlob(std::string_view blob, bool deep, PrimeValue* pv)
    -> LoadBlobResult {
  // Validate deeply on every load path, not only RESTORE: a hash is read pairwise, so an odd or
  // count-mismatched listpack would later NULL-deref a missing value.
  if (!lpValidateIntegrity((uint8_t*)blob.data(), blob.size(), /*deep=*/1, nullptr, nullptr)) {
    LOG(ERROR) << "Hash listpack integrity check failed.";
    return LoadBlobResult::kCorrupted;
  }

  // Deep validation matched count to body, so lpLength is exact; reject an odd (unpaired) count.
  if (lpLength((uint8_t*)blob.data()) % 2 != 0) {
    LOG(ERROR) << "Hash listpack has an odd number of entries.";
    return LoadBlobResult::kCorrupted;
  }

  if (deep) {  // untrusted input only; a duplicate field is corruption
    absl::flat_hash_set<std::string> seen;
    uint8_t* src = (uint8_t*)blob.data();
    for (uint8_t* p = lpFirst(src); p; p = lpNext(src, lpNext(src, p))) {
      unsigned slen = 0;
      long long lval = 0;
      uint8_t* vstr = lpGetValue(p, &slen, &lval);
      std::string field = vstr ? std::string((char*)vstr, slen) : absl::StrCat(lval);
      if (!seen.insert(std::move(field)).second) {
        LOG(ERROR) << "Hash listpack has a duplicate field.";
        return LoadBlobResult::kCorrupted;
      }
    }
  }

  unsigned char* lp = lpNew(blob.size());
  std::memcpy(lp, blob.data(), blob.size());

  if (lpLength(lp) == 0) {
    lpFree(lp);
    return LoadBlobResult::kEmpty;
  }

  if (lpBytes(lp) > server.max_listpack_map_bytes) {
    void* sm = ConvertToStrMap(lp);
    lpFree(lp);
    pv->InitRobj(OBJ_HASH, kEncodingStrMap2, sm);
  } else {
    lp = lpShrinkToFit(lp);
    pv->InitRobj(OBJ_HASH, kEncodingListPack, lp);
  }

  return LoadBlobResult::kSuccess;
}

void* HSetFamily::ConvertToStrMap(uint8_t* lp) {
  void* map = NewStrMap();

  detail::ListpackWrap lw{lp};
  VisitMap(map, [&](auto* sm) {
    sm->Reserve(lw.size());
    for (const auto [key, value] : lw)
      LOG_IF(ERROR, !sm->AddOrUpdate(key, value)) << "Internal error: duplicate key " << key;
  });
  return map;
}

OpResult<vector<long>> HSetFamily::ExpireFields(const OpArgs& op_args, string_view key,
                                                uint32_t ttl_sec, const ParsedArgs& fields) {
  return OpHExpire(op_args, key, ttl_sec, ExpireFlags::EXPIRE_ALWAYS, fields);
}

OpResult<optional<string>> HSetFamily::GetFieldValue(const OpArgs& op_args, string_view key,
                                                     const PrimeValue& pv, string_view field) {
  DCHECK_EQ(pv.ObjType(), OBJ_HASH);
  auto find = [field](const HMapWrap& hw) -> optional<string> {
    if (auto entry = hw.Find(field); entry)
      return string{entry->second};
    return nullopt;
  };

  if (pv.IsExternal() && !pv.IsCool()) {
    using D = tiering::ListpackMapDecoder;
    util::fb2::Future<OpResult<optional<string>>> fut;
    auto read_cb = [fut, find](io::Result<D*> res) mutable {
      if (res)
        fut.Resolve(find(HMapWrap{res.value()->Get()}));
      else
        fut.Resolve(OpResult<optional<string>>{OpStatus::IO_ERROR});
    };
    op_args.shard->tiered_storage()->Read(std::make_pair(op_args.db_cntx.db_index, key),
                                          pv.GetExternalSlice(), D{}, std::move(read_cb));
    return fut.Get();
  }

  if (pv.Encoding() == kEncodingListPack)
    return find(HMapWrap{pv, op_args.db_cntx});

  // Skip expired fields without deleting them: this can run outside a transaction, where the
  // hash must not change.
  auto* sm = static_cast<StringMap*>(pv.RObjPtr());
  const uint32_t prev_time = sm->time_now();
  sm->set_time(0);  // disables lazy expiry
  auto it = sm->Find(field);
  sm->set_time(prev_time);
  optional<string> value;
  if (it != sm->end() && it.ExpiryTime() > MemberTimeSeconds(op_args.db_cntx.time_now_ms))
    value.emplace(it->second, sdslen(it->second));
  return value;
}

}  // namespace dfly
