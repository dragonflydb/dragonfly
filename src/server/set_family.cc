// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/set_family.h"

#include "server/family_utils.h"

extern "C" {
#include "redis/intset.h"
#include "redis/redis_aux.h"
#include "redis/util.h"  // for string2ll
}

#include "base/cycle_clock.h"
#include "base/flags.h"
#include "base/logging.h"
#include "base/stl_util.h"
#include "core/detail/listpack_wrap.h"
#include "core/oah_set.h"
#include "core/string_set.h"
#include "facade/cmd_arg_parser.h"
#include "server/acl/acl_commands_def.h"
#include "server/command_registry.h"
#include "server/conn_context.h"
#include "server/container_utils.h"
#include "server/db_slice.h"
#include "server/dflycmd.h"
#include "server/engine_shard_set.h"
#include "server/error.h"
#include "server/journal/journal.h"
#include "server/transaction.h"

ABSL_FLAG(bool, use_oah_set, true, "If true, store SET values in OAHSet instead of StringSet.");

namespace rng = std::ranges;

namespace dfly {

void InitSetFamilyFlags() {
  g_use_oah_set = absl::GetFlag(FLAGS_use_oah_set);
}

using namespace facade;

using namespace std;

using ResultStringVec = vector<OpResult<StringVec>>;
using ResultSetView = OpResult<absl::flat_hash_set<std::string_view>>;
using SvArray = vector<std::string_view>;
using SetType = pair<void*, unsigned>;

namespace {

// Possible sources of new set entries
using NewEntries = std::variant<ArgSlice, ParsedArgs, absl::flat_hash_set<std::string_view>>;

auto EntriesRange(const NewEntries& entries) {
  return base::it::Wrap(cmn::kToSV, entries);
}

constexpr uint32_t kMaxIntSetEntries = 256;

bool IsDenseEncoding(const CompactObj& co) {
  return co.Encoding() == kEncodingStrMap2;
}

inline void UpdateSetTime(void* robj_ptr, uint64_t now_ms) {
  uint32_t t = MemberTimeSeconds(now_ms);
  VisitSet(robj_ptr, [t](auto* s) { s->set_time(t); });
}

intset* IntsetAddSafe(string_view val, intset* is, bool* success, bool* added) {
  long long llval;
  *added = false;
  if (!string2ll(val.data(), val.size(), &llval)) {
    *success = false;
    return is;
  }

  uint8_t inserted = 0;
  is = intsetAdd(is, llval, &inserted);
  if (inserted) {
    *added = true;
    *success = intsetLen(is) <= kMaxIntSetEntries;
  } else {
    *added = false;
    *success = true;
  }

  return is;
}

struct StringSetWrapper {
  StringSetWrapper(const CompactObj& obj, const DbContext& db_cntx)
      : StringSetWrapper(obj.RObjPtr(), db_cntx.time_now_ms) {
    DCHECK(IsDenseEncoding(obj));
  }

  StringSetWrapper(const SetType& st, const DbContext& db_cntx)
      : StringSetWrapper(st.first, db_cntx.time_now_ms) {
    DCHECK_EQ(st.second, kEncodingStrMap2);
  }

  static void Init(CompactObj* obj) {
    void* set = g_use_oah_set ? static_cast<void*>(CompactObj::AllocateMR<OAHSet>())
                              : static_cast<void*>(CompactObj::AllocateMR<StringSet>());
    obj->InitRobj(OBJ_SET, kEncodingStrMap2, set);
  }

  unsigned Add(const NewEntries& entries, uint32_t ttl_sec, bool keepttl) const {
    unsigned res = 0;
    string_view members[StringSet::kMaxBatchLen];
    size_t entries_len = std::visit([](const auto& e) { return e.size(); }, entries);
    unsigned len = 0;
    VisitSet(obj_, [entries_len](auto* s) {
      if (s->BucketCount() < entries_len)
        s->Reserve(entries_len);
    });
    auto add_many = [&](unsigned n) {
      return VisitSet(
          obj_, [&](auto* s) { return s->AddMany(absl::MakeSpan(members, n), ttl_sec, keepttl); });
    };
    for (string_view member : EntriesRange(entries)) {
      members[len++] = member;
      if (len == StringSet::kMaxBatchLen) {
        res += add_many(len);
        len = 0;
      }
    }
    if (len)
      res += add_many(len);
    return res;
  }

  pair<unsigned, bool> Remove(const ParsedArgs& entries) const {
    return VisitSet(obj_, [&](auto* s) {
      unsigned removed = 0;
      for (string_view member : entries)
        removed += s->Erase(member);
      return std::pair<unsigned, bool>{removed, s->Empty()};
    });
  }

  uint64_t Scan(uint64_t curs, const ScanOpts& scan_op, StringVec* res) const {
    uint32_t count = scan_op.limit;
    long maxiterations = count * 10;

    const auto start_cycles = base::CycleClock::Now();
    // Approximately 100usec
    const uint64_t timeout_cycles = base::CycleClock::Now() + base::CycleClock::Frequency() / 10000;

    auto record = [&](string_view str) {
      if (scan_op.Matches(str))
        res->emplace_back(str);
    };
    do {
      curs = VisitSet(obj_, [&](auto* s) {
        return s->Scan(static_cast<uint32_t>(curs),
                       [&](const auto& key) { record(GetKeyView(key)); });
      });
    } while (curs && maxiterations-- && res->size() < count &&
             (base::CycleClock::Now() - start_cycles) < timeout_cycles);
    return curs;
  }

  template <typename Cb> void ForEach(Cb&& cb) const {
    VisitSet(obj_, [&](auto* s) {
      for (auto it = s->begin(); it != s->end(); ++it) {
        auto key = Key(it);
        cb(GetKeyView(key));
      }
    });
  }

  size_t UpperBoundSize() const {
    return VisitSet(obj_, [](auto* s) { return s->UpperBoundSize(); });
  }
  bool Empty() const {
    return VisitSet(obj_, [](auto* s) { return s->Empty(); });
  }
  bool Contains(string_view member) const {
    return VisitSet(obj_, [member](auto* s) { return s->Contains(member); });
  }

  void* obj() const {
    return obj_;
  }

 private:
  StringSetWrapper(void* robj_ptr, uint64_t now_ms) : obj_(robj_ptr) {
    UpdateSetTime(obj_, now_ms);
  }

  void* const obj_;
};

// returns (removed, isempty)
pair<unsigned, bool> RemoveSet(const DbContext& db_context, const ParsedArgs& vals,
                               CompactObj* set) {
  if (set->Encoding() == kEncodingIntSet) {
    intset* is = (intset*)set->RObjPtr();
    long long llval;

    unsigned removed = 0;
    for (string_view val : vals) {
      if (!string2ll(val.data(), val.size(), &llval)) {
        continue;
      }

      int is_removed = 0;
      is = intsetRemove(is, llval, &is_removed);
      removed += is_removed;
    }
    set->SetRObjPtr(is);

    return {removed, intsetLen(is) == 0};
  } else {
    return StringSetWrapper{*set, db_context}.Remove(vals);
  }
}

void InitSet(const NewEntries& vals, CompactObj* set) {
  bool int_set = true;
  long long intv;

  for (string_view v : EntriesRange(vals)) {
    if (!string2ll(v.data(), v.size(), &intv)) {
      int_set = false;
      break;
    }
  }

  if (int_set) {
    intset* is = intsetNew();
    set->InitRobj(OBJ_SET, kEncodingIntSet, is);
  } else {
    StringSetWrapper::Init(set);
  }
}

uint32_t SetTypeLen(const DbContext& db_context, const SetType& set) {
  if (set.second == kEncodingIntSet) {
    return intsetLen((const intset*)set.first);
  } else {
    return StringSetWrapper(set, db_context).UpperBoundSize();
  }
}

bool IsInSet(const DbContext& db_context, const SetType& st, int64_t val) {
  if (st.second == kEncodingIntSet)
    return intsetFind((intset*)st.first, val);

  char buf[32];
  char* next = absl::numbers_internal::FastIntToBuffer(val, buf);
  string_view str{buf, size_t(next - buf)};

  return StringSetWrapper(st, db_context).Contains(str);
}

bool IsInSet(const DbContext& db_context, const SetType& st, string_view member) {
  if (st.second == kEncodingIntSet) {
    long long llval;
    if (!string2ll(member.data(), member.size(), &llval))
      return false;

    return intsetFind((intset*)st.first, llval);
  } else {
    return StringSetWrapper(st, db_context).Contains(member);
  }
}

// Removes arg from result.
void DiffStrSet(const DbContext& db_context, const SetType& st,
                absl::flat_hash_set<string>* result) {
  StringSetWrapper{st, db_context}.ForEach([&](string_view entry) { result->erase(entry); });
}

void InterStrSet(const DbContext& db_context, const vector<SetType>& vec, StringVec* result) {
  StringSetWrapper{vec.front(), db_context}.ForEach([&](string_view str) {
    size_t j = 1;
    for (j = 1; j < vec.size(); ++j) {
      if (vec[j].first != vec.front().first && !IsInSet(db_context, vec[j], str)) {
        break;
      }
    }

    if (j == vec.size()) {
      result->emplace_back(str);
    }
  });
}

void RandMemberUnique(const StringSetWrapper& strset, size_t count, cmn::BackedArguments* dest) {
  absl::flat_hash_set<string> picks;
  picks.reserve(count);

  VisitSet(strset.obj(), [&](auto* s) {
    size_t tries = 0;
    while (picks.size() < count && tries++ < count * 2) {
      auto it = s->GetRandomMember();
      if (it == s->end())
        break;
      auto key = Key(it);
      const string_view key_view = GetKeyView(key);
      auto [_, inserted] = picks.insert(string{key_view});
      if (inserted)
        dest->PushArg(key_view);
    }
  });
}

void RandMemberRepeat(const StringSetWrapper& strset, size_t count, cmn::BackedArguments* dest) {
  VisitSet(strset.obj(), [&](auto* s) {
    while (dest->size() < count) {
      auto it = s->GetRandomMember();
      if (it == s->end())
        break;
      auto key = Key(it);
      dest->PushArg(GetKeyView(key));
    }
  });
}

void RandMemberStrSet(const DbContext& db_context, const CompactObj& co, PicksGenerator& generator,
                      size_t picks_count, cmn::BackedArguments* dest) {
  CHECK(IsDenseEncoding(co));
  StringSetWrapper strset{co, db_context};

  // If the set is small, extract entries with random sampling.
  if (picks_count * 5 < strset.UpperBoundSize()) {
    if (bool unique = (dynamic_cast<UniquePicksGenerator*>(&generator) != nullptr); unique)
      return RandMemberUnique(strset, picks_count, dest);
    else
      return RandMemberRepeat(strset, picks_count, dest);
  }

  std::unordered_map<RandomPick, std::uint32_t> times_index_is_picked;
  for (std::size_t i = 0; i < picks_count; i++) {
    times_index_is_picked[generator.Generate()]++;
  }

  StringVec result;
  result.reserve(picks_count);

  std::uint32_t ss_entry_index = 0;
  strset.ForEach([&](string_view str) {
    auto it = times_index_is_picked.find(ss_entry_index++);
    if (it != times_index_is_picked.end()) {
      while (it->second--)
        result.emplace_back(str);
    }
  });
  /* Equal elements in the result are always successive. So, it is necessary to shuffle them */
  absl::BitGen gen;
  std::shuffle(result.begin(), result.end(), gen);

  dest->Assign(result.begin(), result.end(), result.size());
}

void RandMemberSet(const DbContext& db_context, const CompactObj& co, PicksGenerator& generator,
                   std::size_t picks_count, cmn::BackedArguments* dest) {
  if (co.Encoding() == kEncodingIntSet) {
    intset* is = static_cast<intset*>(co.RObjPtr());

    for (std::size_t i = 0; i < picks_count; i++) {
      const std::size_t picked_index = generator.Generate();

      int64_t value = 0;
      CHECK_GT(intsetGet(is, picked_index, &value), std::uint8_t(0));

      dest->PushArg(absl::StrCat(value));
    }
    return;
  }
  RandMemberStrSet(db_context, co, generator, picks_count, dest);
}

vector<string> ToVec(absl::flat_hash_set<string>&& set) {
  vector<string> result(set.size());
  size_t i = 0;

  // extract invalidates current iterator. therefore, we increment it first before extracting.
  // hence the weird loop.
  for (auto it = set.begin(); it != set.end();) {
    result[i] = std::move(set.extract(it++).value());
    ++i;
  }

  return result;
}

ResultSetView UnionResultVec(const ResultStringVec& result_vec) {
  absl::flat_hash_set<std::string_view> uniques;

  for (const auto& val : result_vec) {
    if (val || val.status() == OpStatus::SKIPPED) {
      for (const string& s : val.value()) {
        uniques.emplace(s);
      }
      continue;
    }

    if (val.status() != OpStatus::KEY_NOTFOUND) {
      return val.status();
    }
  }

  return uniques;
}

ResultSetView DiffResultVec(const ResultStringVec& result_vec, ShardId src_shard) {
  for (const auto& res : result_vec) {
    if (res.status() == OpStatus::WRONG_TYPE)
      return res.status();
  }

  absl::flat_hash_set<std::string_view> uniques;

  for (const auto& val : result_vec[src_shard].value()) {
    uniques.emplace(val);
  }

  for (unsigned i = 0; i < result_vec.size(); ++i) {
    if (i == src_shard)
      continue;

    if (result_vec[i]) {
      for (const string& s : result_vec[i].value()) {
        uniques.erase(s);
      }
    }
  }
  return uniques;
}

OpResult<SvArray> InterResultVec(const ResultStringVec& result_vec, unsigned required_shard_cnt,
                                 unsigned limit = 0) {
  absl::flat_hash_map<std::string_view, unsigned> uniques;

  for (const auto& res : result_vec) {
    if (!res && !base::_in(res.status(), {OpStatus::SKIPPED, OpStatus::KEY_NOTFOUND}))
      return res.status();
  }

  for (const auto& res : result_vec) {
    if (res.status() == OpStatus::KEY_NOTFOUND)
      return OpStatus::OK;  // empty set.
  }

  std::vector<const StringVec*> sorted_vec;
  for (const auto& res : result_vec) {
    if (res.status() == OpStatus::SKIPPED)
      continue;
    DCHECK(res);  // we handled it above.
    sorted_vec.push_back(&res.value());
  }

  // Sort the per shard-sorted sets
  if (!sorted_vec.empty()) {
    rng::sort(sorted_vec,
              [](const auto* lhs, const auto* rhs) { return lhs->size() < rhs->size(); });

    for (const string& s : *sorted_vec[0]) {
      uniques.emplace(s, 1);
    }
    // Remove the smallest
    sorted_vec.erase(sorted_vec.begin());

    for (const auto& res : sorted_vec) {
      for (const string& s : *res) {
        auto it = uniques.find(s);
        if (it != uniques.end()) {
          ++it->second;
        }
      }
    }
  }

  SvArray result;
  result.reserve(uniques.size());

  for (const auto& k_v : uniques) {
    if (k_v.second == required_shard_cnt) {
      if (limit != 0 && result.size() >= limit)
        return result;
      result.push_back(k_v.first);
    }
  }

  return result;
}

SvArray ToSvArray(const absl::flat_hash_set<std::string_view>& set) {
  SvArray result;
  result.reserve(set.size());
  copy(set.begin(), set.end(), back_inserter(result));
  return result;
}

// if overwrite is true then OpAdd writes vals into the key and discards its previous value.
OpResult<uint32_t> OpAdd(const OpArgs& op_args, std::string_view key, const NewEntries& vals,
                         bool overwrite, bool journal_update) {
  auto& db_slice = op_args.GetDbSlice();
  auto vals_it = EntriesRange(vals);

  VLOG(2) << "OpAdd(" << key << ")";

  // overwrite - meaning we run in the context of 2-hop operation and we want
  // to overwrite the key. However, if the set is empty it means we should delete the
  // key if it exists.
  if (overwrite && (vals_it.begin() == vals_it.end())) {
    // Lookup is untyped: an empty result deletes the destination regardless of its type.
    auto res_it = db_slice.FindMutable(op_args.db_cntx, key);
    if (IsValid(res_it.it)) {
      db_slice.DelMutable(op_args.db_cntx, std::move(res_it));
      if (journal_update && op_args.shard->journal()) {
        RecordJournal(op_args, "DEL"sv, ArgSlice{key});
      }
    }
    return OpStatus::OK;
  }

  // We can use std::nullopt here because we check the type later.
  // If the overwrite is true, we will call InitSet that calles SetMeta
  auto op_res = db_slice.AddOrFind(op_args.db_cntx, key, std::nullopt);
  RETURN_ON_BAD_STATUS(op_res);
  auto& add_res = *op_res;

  PrimeValue& co = add_res.it->second;

  if (!add_res.is_new) {
    // for non-overwrite case it must be set.
    if (!overwrite && co.ObjType() != OBJ_SET)
      return OpStatus::WRONG_TYPE;

    if (overwrite)  // Overwriting the value removes expiration
      db_slice.RemoveExpire(op_args.db_cntx.db_index, add_res.it);
  }

  if (add_res.is_new || overwrite) {
    if (!add_res.is_new && overwrite) {
      // Account for the old value's memory under its original type before destroying it,
      // since InitSet will free the old value and change the type.
      add_res.post_updater.ReduceHeapUsage();
    }

    // does not store the values, merely sets the encoding.
    // TODO: why not store the values as well?
    if (co.IsExternal()) {
      // Build the replacement first: freeing the disk extent is irreversible, while a bad_alloc
      // inside InitSet is reported to the client as OOM and must leave the value readable.
      PrimeValue replacement;
      InitSet(vals, &replacement);
      db_slice.PrepareOverwrite(op_args.db_cntx, key, &co);
      co = std::move(replacement);
    } else {
      db_slice.PrepareOverwrite(op_args.db_cntx, key, &co);
      InitSet(vals, &co);
    }
  }

  // Journal only the members this adds: replaying the add past a kept member's deadline would
  // re-create it without its TTL. Only member TTLs can make the outcomes differ.
  const bool journal = journal_update && op_args.shard->journal();
  const bool only_added = journal && !overwrite && IsDenseEncoding(co) && co.HasMemberExpiration();
  vector<string_view> added;
  if (only_added) {
    // Sets the container clock, so members that just expired count as added.
    StringSetWrapper ss{co, op_args.db_cntx};
    VisitSet(co.RObjPtr(), [&](auto* s) {
      for (string_view val : vals_it) {
        if (!s->Contains(val))
          added.push_back(val);
      }
    });
  }

  uint32_t res = 0;

  if (co.Encoding() == kEncodingIntSet) {
    intset* is = (intset*)co.RObjPtr();
    bool success = true;

    for (auto val : vals_it) {
      bool added = false;
      is = IntsetAddSafe(val, is, &success, &added);
      res += added;

      if (!success) {
        co.SetRObjPtr(is);

        void* ss = SetFamily::ConvertToStrSet(is, intsetLen(is));
        if (!ss) {
          return OpStatus::OUT_OF_MEMORY;
        }

        // frees 'is' on a way.
        co.InitRobj(OBJ_SET, kEncodingStrMap2, ss);
        break;
      }
    }

    if (success)
      co.SetRObjPtr(is);
  }

  if (co.Encoding() != kEncodingIntSet) {
    // Include members added to the intset before conversion.
    res += StringSetWrapper{co, op_args.db_cntx}.Add(vals, UINT32_MAX, false);
  }

  // TODO: consider optimization to record real command if the replica is in stable_sync state
  // and there is no slot migration process going on.
  if (journal) {
    // Finish mutation accounting before journaling, which may suspend.
    add_res.post_updater.Run();
    if (overwrite) {
      RecordJournal(op_args, "DEL"sv, ArgSlice{key});
    }
    vector<string_view> mapped{key};
    if (only_added)
      mapped.insert(mapped.end(), added.begin(), added.end());
    else
      mapped.insert(mapped.end(), vals_it.begin(), vals_it.end());
    if (mapped.size() > 1)
      RecordJournal(op_args, "SADD"sv, mapped);
  }
  return res;
}

OpResult<uint32_t> OpAddEx(const OpArgs& op_args, string_view key, uint32_t ttl_sec,
                           const NewEntries& vals, bool keepttl) {
  auto& db_slice = op_args.GetDbSlice();

  auto op_res = db_slice.AddOrFind(op_args.db_cntx, key, OBJ_SET);
  RETURN_ON_BAD_STATUS(op_res);
  auto& add_res = *op_res;

  CompactObj& co = add_res.it->second;

  if (add_res.is_new) {
    StringSetWrapper::Init(&co);
  } else {
    // Update stats and trigger any handle the old value if needed.
    if (co.Encoding() == kEncodingIntSet) {
      intset* is = (intset*)co.RObjPtr();
      void* ss = SetFamily::ConvertToStrSet(is, intsetLen(is));
      if (!ss) {
        return OpStatus::OUT_OF_MEMORY;
      }
      co.InitRobj(OBJ_SET, kEncodingStrMap2, ss);
    }

    CHECK(IsDenseEncoding(co));
  }

  // Sets the container clock, so the KEEPTTL check below sees members that just expired as absent.
  StringSetWrapper ss{co, op_args.db_cntx};

  // KEEPTTL gives the deadline only to new members; a replica must not re-decide which ones.
  vector<string_view> changed;
  if (op_args.shard->journal()) {
    VisitSet(co.RObjPtr(), [&](auto* s) {
      for (string_view val : EntriesRange(vals)) {
        if (!keepttl || !s->Contains(val))
          changed.push_back(val);
      }
    });
  }

  uint32_t res = ss.Add(vals, ttl_sec, keepttl);

  // Finish mutation accounting before journaling, which may suspend.
  add_res.post_updater.Run();
  if (op_args.shard->journal())
    SetFamily::JournalMemberTtl(op_args, key, ttl_sec, changed);
  return res;
}

OpResult<uint32_t> OpRem(const OpArgs& op_args, string_view key, const ParsedArgs& vals,
                         bool journal_rewrite) {
  auto& db_slice = op_args.GetDbSlice();
  auto find_res = db_slice.FindMutable(op_args.db_cntx, key, OBJ_SET);
  if (!find_res) {
    return find_res.status();
  }

  CompactObj& co = find_res->it->second;
  auto [removed, isempty] = RemoveSet(op_args.db_cntx, vals, &co);

  find_res->post_updater.Run();

  if (isempty) {
    db_slice.DelAtomic(op_args.db_cntx, find_res->it.GetInnerIt());
  }
  if (removed && journal_rewrite && op_args.shard->journal()) {
    vector<string_view> mapped(vals.size() + 1);
    mapped[0] = key;
    std::copy(vals.begin(), vals.end(), mapped.begin() + 1);
    RecordJournal(op_args, "SREM"sv, mapped);
  }

  return removed;
}

// For SMOVE. Comprised of 2 transactional steps: Find and Commit.
// After Find Mover decides on the outcome of the operation, applies it in commit
// and reports the result.
class Mover {
 public:
  Mover(string_view src, string_view dest, string_view member, bool journal_rewrite)
      : src_(src), dest_(dest), member_(member), journal_rewrite_(journal_rewrite) {
  }

  void Find(Transaction* t);
  OpResult<unsigned> Commit(Transaction* t);

 private:
  OpStatus OpFind(Transaction* t, EngineShard* es);
  OpStatus OpMutate(Transaction* t, EngineShard* es);

  string_view src_, dest_, member_;
  OpResult<bool> found_[2];
  bool journal_rewrite_;
};

OpStatus Mover::OpFind(Transaction* t, EngineShard* es) {
  auto& db_slice = t->GetDbSlice(es->shard_id());
  ShardArgs largs = t->GetShardArgs(es->shard_id());

  // In case both src and dest are in the same shard, largs size will be 2.
  DCHECK_LE(largs.Size(), 2u);

  for (auto k : largs) {
    unsigned index = (k == src_) ? 0 : 1;
    auto res = db_slice.FindReadOnly(t->GetDbContext(), k, OBJ_SET);
    if (res && index == 0) {  // successful src find.
      DCHECK(!res->is_done());
      const PrimeValue& pv = res.value()->second;
      SetType st{pv.RObjPtr(), pv.Encoding()};
      found_[0] = IsInSet(t->GetDbContext(), st, member_);
      if (DeleteCollectionIfEmpty(db_slice, t->GetDbContext(), k, pv)) {
        found_[0] = OpStatus::KEY_NOTFOUND;
      }
    } else {
      found_[index] = res.status();
    }
  }

  return OpStatus::OK;
}

OpStatus Mover::OpMutate(Transaction* t, EngineShard* es) {
  ShardArgs largs = t->GetShardArgs(es->shard_id());
  DCHECK_LE(largs.Size(), 2u);

  OpArgs op_args = t->GetOpArgs(es);
  for (auto k : largs) {
    if (k == src_) {
      CHECK_EQ(1u,
               OpRem(op_args, k, ArgSlice{member_}, journal_rewrite_).value());  // must succeed.
    } else {
      DCHECK_EQ(k, dest_);
      OpAdd(op_args, k, ArgSlice(&member_, 1), false, journal_rewrite_);
    }
  }

  return OpStatus::OK;
}

void Mover::Find(Transaction* t) {
  // non-concluding step.
  t->Execute([this](Transaction* t, EngineShard* es) { return this->OpFind(t, es); }, false);
}

OpResult<unsigned> Mover::Commit(Transaction* t) {
  OpResult<unsigned> res;
  bool noop = false;

  if (found_[0].status() == OpStatus::KEY_NOTFOUND) {
    res = 0;
    noop = true;
  } else if (found_[0].status() == OpStatus::WRONG_TYPE ||
             found_[1].status() == OpStatus::WRONG_TYPE) {
    res = OpStatus::WRONG_TYPE;
    noop = true;
  } else if (!found_[0].value_or(false)) {
    res = 0;
    noop = true;
  } else {
    res = 1;
    noop = (src_ == dest_);
  }

  if (noop) {
    t->Conclude();
  } else {
    t->Execute([this](Transaction* t, EngineShard* es) { return this->OpMutate(t, es); }, true);
  }

  return res;
}

// Read-only OpUnion op on sets.
OpResult<StringVec> OpUnion(const OpArgs& op_args, ShardArgs::Iterator start,
                            ShardArgs::Iterator end) {
  DCHECK(start != end);
  absl::flat_hash_set<string> uniques;

  auto& db_slice = op_args.GetDbSlice();
  for (; start != end; ++start) {
    auto find_res = db_slice.FindReadOnly(op_args.db_cntx, *start, OBJ_SET);
    if (find_res) {
      const PrimeValue& pv = find_res.value()->second;
      pv.SetMemberTime(MemberTimeSeconds(op_args.db_cntx.time_now_ms));
      container_utils::IterateSet(pv, [&uniques](container_utils::ContainerEntry ce) {
        uniques.emplace(ce.ToString());
        return true;
      });
      // IterateSet may yield and pv may have moved; re-fetch via the laundering iterator.
      DeleteCollectionIfEmpty(db_slice, op_args.db_cntx, *start, find_res.value()->second);
      continue;
    }

    if (find_res.status() != OpStatus::KEY_NOTFOUND) {
      return find_res.status();
    }
  }

  return ToVec(std::move(uniques));
}

// Read-only OpDiff op on sets.
OpResult<StringVec> OpDiff(const OpArgs& op_args, ShardArgs::Iterator start,
                           ShardArgs::Iterator end) {
  auto& db_slice = op_args.GetDbSlice();
  DCHECK(start != end);
  DVLOG(1) << "OpDiff from " << *start;
  auto find_res = db_slice.FindReadOnly(op_args.db_cntx, *start, OBJ_SET);

  if (!find_res) {
    return find_res.status();
  }

  absl::flat_hash_set<string> uniques;
  const PrimeValue& pv = find_res.value()->second;
  pv.SetMemberTime(MemberTimeSeconds(op_args.db_cntx.time_now_ms));

  container_utils::IterateSet(pv, [&uniques](container_utils::ContainerEntry ce) {
    uniques.emplace(ce.ToString());
    return true;
  });

  // Lazy per-member TTL expiry during iteration may have emptied the set.
  // Delete the stale key and return KEY_NOTFOUND per Redis empty-key semantics.
  // IterateSet may yield and pv may have moved; re-fetch via the laundering iterator.
  if (DeleteCollectionIfEmpty(db_slice, op_args.db_cntx, *start, find_res.value()->second)) {
    return OpStatus::KEY_NOTFOUND;
  }

  for (++start; start != end; ++start) {
    auto diff_res = db_slice.FindReadOnly(op_args.db_cntx, *start, OBJ_SET);
    if (!diff_res) {
      if (diff_res.status() == OpStatus::WRONG_TYPE) {
        return OpStatus::WRONG_TYPE;
      }
      continue;  // KEY_NOTFOUND
    }

    const PrimeValue& diff_pv = diff_res.value()->second;
    SetType st2{diff_pv.RObjPtr(), diff_pv.Encoding()};
    if (st2.second == kEncodingIntSet) {
      int ii = 0;
      intset* is = (intset*)st2.first;
      int64_t intele;
      char buf[32];

      while (intsetGet(is, ii++, &intele)) {
        char* next = absl::numbers_internal::FastIntToBuffer(intele, buf);
        uniques.erase(string_view{buf, size_t(next - buf)});
      }
    } else {
      DiffStrSet(op_args.db_cntx, st2, &uniques);
      DeleteCollectionIfEmpty(db_slice, op_args.db_cntx, *start, diff_pv);
    }
  }

  return ToVec(std::move(uniques));
}

// Read-only OpInter op on sets.
OpResult<StringVec> OpInter(const Transaction* t, EngineShard* es, bool remove_first) {
  auto& db_slice = t->GetDbSlice(es->shard_id());
  ShardArgs args = t->GetShardArgs(es->shard_id());
  auto it = args.begin();
  if (remove_first) {
    ++it;
  }
  DCHECK(it != args.end());

  StringVec result;
  if (args.Size() == 1 + unsigned(remove_first)) {
    auto find_res = db_slice.FindReadOnly(t->GetDbContext(), *it, OBJ_SET);
    if (!find_res)
      return find_res.status();

    const PrimeValue& pv = find_res.value()->second;
    pv.SetMemberTime(MemberTimeSeconds(t->GetDbContext().time_now_ms));

    result.reserve(pv.Size());
    container_utils::IterateSet(find_res.value()->second,
                                [&result](container_utils::ContainerEntry ce) {
                                  result.push_back(ce.ToString());
                                  return true;
                                });
    // IterateSet may yield and pv may have moved; re-fetch via the laundering iterator.
    DeleteCollectionIfEmpty(db_slice, t->GetDbContext(), *it, find_res.value()->second);
    return result;
  }

  vector<SetType> sets(args.Size() - int(remove_first));

  OpStatus status = OpStatus::OK;
  unsigned index = 0;
  for (; it != args.end(); ++it) {
    auto& dest = sets[index++];
    auto find_res = db_slice.FindReadOnly(t->GetDbContext(), *it, OBJ_SET);
    if (!find_res) {
      if (status == OpStatus::OK || status == OpStatus::KEY_NOTFOUND ||
          find_res.status() != OpStatus::KEY_NOTFOUND) {
        status = find_res.status();
      }
      continue;
    }
    const PrimeValue& pv = find_res.value()->second;
    void* ptr = pv.RObjPtr();
    dest = make_pair(ptr, pv.Encoding());
  }

  if (status != OpStatus::OK)
    return status;

  auto comp = [db_contx = t->GetDbContext()](const SetType& left, const SetType& right) {
    return SetTypeLen(db_contx, left) < SetTypeLen(db_contx, right);
  };

  rng::sort(sets, comp);

  int encoding = sets.front().second;
  result.reserve(SetTypeLen(t->GetDbContext(), sets.front()));
  if (encoding == kEncodingIntSet) {
    int ii = 0;
    intset* is = (intset*)sets.front().first;
    int64_t intele;

    while (intsetGet(is, ii++, &intele)) {
      size_t j = 1;
      for (j = 1; j < sets.size(); j++) {
        if (sets[j].first != is && !IsInSet(t->GetDbContext(), sets[j], intele))
          break;
      }

      /* Only take action when all sets contain the member */
      if (j == sets.size()) {
        result.push_back(absl::StrCat(intele));
      }
    }
  } else {
    InterStrSet(t->GetDbContext(), sets, &result);
  }

  // Clean up sets emptied by lazy per-member TTL expiry.
  auto cleanup_it = args.begin();
  if (remove_first)
    ++cleanup_it;
  for (; cleanup_it != args.end(); ++cleanup_it) {
    auto find_res = db_slice.FindReadOnly(t->GetDbContext(), *cleanup_it, OBJ_SET);
    if (find_res)
      DeleteCollectionIfEmpty(db_slice, t->GetDbContext(), *cleanup_it, find_res.value()->second);
  }

  return result;
}

OpStatus OpRandMember(const OpArgs& op_args, std::string_view key, int count,
                      cmn::BackedArguments* dest) {
  auto& db_slice = op_args.GetDbSlice();
  auto find_res = db_slice.FindReadOnly(op_args.db_cntx, key, OBJ_SET);
  if (!find_res)
    return find_res.status();

  const PrimeValue& pv = find_res.value()->second;

  const std::uint32_t size = pv.Size();
  if (size == 0)  // only a RESTOREd payload can yield this; NonUniquePicksGenerator(0) CHECKs
    return OpStatus::OK;
  const bool picks_are_unique = count >= 0;
  // Widen to int64_t before std::abs: for count == INT_MIN, std::abs(count) on an int is UB
  // (the magnitude isn't representable in int). The magnitude fits in int64_t and uint32_t.
  const std::uint32_t picks_count =
      picks_are_unique ? std::min(static_cast<std::uint32_t>(count), size)
                       : static_cast<std::uint32_t>(std::abs(static_cast<std::int64_t>(count)));

  auto generator = [picks_are_unique, picks_count, size]() -> std::unique_ptr<PicksGenerator> {
    if (picks_are_unique) {
      return std::make_unique<UniquePicksGenerator>(picks_count, size);
    } else {
      return std::make_unique<NonUniquePicksGenerator>(size);
    }
  }();

  RandMemberSet(op_args.db_cntx, pv, *generator, picks_count, dest);

  DeleteCollectionIfEmpty(db_slice, op_args.db_cntx, key, pv);
  return OpStatus::OK;
}

// count - how many elements to pop.
OpStatus OpPop(const OpArgs& op_args, string_view key, unsigned count, cmn::BackedArguments* dest) {
  auto& db_cntx = op_args.db_cntx;
  auto& db_slice = op_args.GetDbSlice();
  auto find_res = db_slice.FindMutable(db_cntx, key, OBJ_SET);
  if (!find_res) {
    return find_res.status();
  }

  PrimeValue& co = find_res->it->second;

  const std::uint32_t size = co.Size();
  const std::uint32_t picks_count = std::min(count, size);

  /* CASE 1:
   * The number of requested elements is greater than or equal to
   * the number of elements inside the set: simply return the whole set. */
  if (count >= size) {
    co.SetMemberTime(MemberTimeSeconds(op_args.db_cntx.time_now_ms));

    container_utils::IterateSet(co, [dest](container_utils::ContainerEntry ce) {
      dest->PushArg(ce.ToString());
      return true;
    });

    // Delete the set as it is now empty
    db_slice.DelMutable(op_args.db_cntx, std::move(*find_res));

    // All members may have expired during iteration (lazy expiry), leaving the result empty.
    if (dest->empty()) {
      return OpStatus::KEY_NOTFOUND;
    }

    // Replicate as DEL.
    if (op_args.shard->journal()) {
      RecordJournal(op_args, "DEL"sv, ArgSlice{key});
    }
    return OpStatus::OK;
  }

  /* CASE 2:
   * The number of requested elements is less than the number of elements inside the set.
   * In this case, we need to select random members from the set and then remove them. */
  UniquePicksGenerator generator{picks_count, size};

  // Select random members
  RandMemberSet(db_cntx, co, generator, picks_count, dest);

  // Remove selected members
  auto [removed, is_empty] = RemoveSet(db_cntx, *dest, &co);
  find_res->post_updater.Run();

  // Lazy per-member TTL expiry during RandMemberSet iteration may have emptied
  // the set (Size() includes expired members, but iteration skips them).
  if (is_empty) {
    db_slice.DelMutable(db_cntx, std::move(*find_res));
    if (op_args.shard->journal()) {
      RecordJournal(op_args, "DEL"sv, ArgSlice{key});
    }
    // Return KEY_NOTFOUND when nothing was actually popped so that CmdSPop
    // replies with NULL for the single-arg form instead of dereferencing an
    // empty vector.
    if (dest->empty()) {
      return OpStatus::KEY_NOTFOUND;
    }

    return OpStatus::OK;
  }

  // Lazy expiry may have removed all picked members even though the set is
  // not fully empty yet (Size() counts stale entries). Return KEY_NOTFOUND so
  // CmdSPop replies with NULL instead of dereferencing an empty vector.
  if (dest->empty()) {
    return OpStatus::KEY_NOTFOUND;
  }

  // Replicate as SREM with removed keys, because SPOP is not deterministic.
  if (removed && op_args.shard->journal()) {
    vector<string_view> mapped(dest->size() + 1);
    mapped[0] = key;
    ParsedArgs vals(*dest);
    std::copy(vals.begin(), vals.end(), mapped.begin() + 1);
    RecordJournal(op_args, "SREM"sv, mapped);
  }

  return OpStatus::OK;
}

OpResult<StringVec> OpScan(const OpArgs& op_args, string_view key, uint64_t* cursor,
                           const ScanOpts& scan_op) {
  auto& db_slice = op_args.GetDbSlice();
  auto find_res = db_slice.FindReadOnly(op_args.db_cntx, key, OBJ_SET);

  if (!find_res) {
    *cursor = 0;
    return find_res.status();
  }

  auto it = find_res.value();
  StringVec res;

  if (it->second.Encoding() == kEncodingIntSet) {
    intset* is = (intset*)it->second.RObjPtr();
    int64_t intele;
    uint32_t pos = 0;
    while (intsetGet(is, pos++, &intele)) {
      std::string int_str = absl::StrCat(intele);
      if (scan_op.Matches(int_str)) {
        res.push_back(int_str);
      }
    }
    *cursor = 0;
  } else {
    *cursor = StringSetWrapper{it->second, op_args.db_cntx}.Scan(*cursor, scan_op, &res);
    if (DeleteCollectionIfEmpty(db_slice, op_args.db_cntx, key, it->second))
      *cursor = 0;
  }

  return res;
}

void SendNumeric(OpResult<uint32_t> result, CommandContext* cmd_cntx) {
  switch (result.status()) {
    case OpStatus::OK:
      return cmd_cntx->SendLong(result.value());
    case OpStatus::WRONG_TYPE:
      return cmd_cntx->SendError(kWrongTypeErr);
    default:
      return cmd_cntx->SendLong(0);
  }
}

struct SetReplies {
  explicit SetReplies(CommandContext* cntx)
      : cmd_cntx(cntx), script(cntx->server_conn_cntx()->conn_state.script_info) {
  }

  template <typename T> void Send(vector<T> sv) {
    if (script)  // output is sorted under scripts
      sort(sv.begin(), sv.end());
    static_cast<RedisReplyBuilder*>(cmd_cntx->rb())->SendBulkStrArr(sv, CollectionType::SET);
  }

  void Send(const ResultSetView& rsv) {
    if (!rsv)
      return cmd_cntx->SendError(rsv.status());

    SvArray arr = ToSvArray(rsv.value());
    Send(std::move(arr));
  }

  CommandContext* cmd_cntx;
  bool script;
};

void CmdSAdd(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  ParsedArgs values = parser.RemainingRange(WrongNumArgsError("SADD"));
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  auto cb = [key, values](Transaction* t, EngineShard* shard) {
    return OpAdd(t->GetOpArgs(shard), key, values, false, true);
  };

  OpResult<uint32_t> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (result) {
    return cmd_cntx->SendLong(result.value());
  }

  cmd_cntx->SendError(result.status());
}

void CmdSIsMember(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  string_view val = parser.Next();

  auto cb = [&](Transaction* t, EngineShard* shard) {
    auto& db_slice = t->GetDbSlice(shard->shard_id());
    auto find_res = db_slice.FindReadOnly(t->GetDbContext(), key, OBJ_SET);

    if (find_res) {
      const PrimeValue& pv = find_res.value()->second;
      SetType st{pv.RObjPtr(), pv.Encoding()};
      auto result = IsInSet(t->GetDbContext(), st, val) ? OpStatus::OK : OpStatus::KEY_NOTFOUND;
      DeleteCollectionIfEmpty(db_slice, t->GetDbContext(), key, pv);
      return result;
    }

    return find_res.status();
  };

  OpResult<void> result = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));
  SendNumeric(result ? OpResult<uint32_t>(1) : result.status(), cmd_cntx);
}

void CmdSMIsMember(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  ParsedArgs members = parser.RemainingRange(WrongNumArgsError("SMISMEMBER"));
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  vector<int32_t> memberships(members.size());

  auto cb = [&](Transaction* t, EngineShard* shard) {
    DbContext db_cntx = t->GetDbContext();
    auto& db_slice = t->GetDbSlice(shard->shard_id());
    auto find_res = db_slice.FindReadOnly(db_cntx, key, OBJ_SET);
    if (find_res) {
      const PrimeValue& pv = (*find_res)->second;
      SetType st{pv.RObjPtr(), pv.Encoding()};
      for (size_t i = 0; i < members.size(); ++i)
        memberships[i] = IsInSet(db_cntx, st, members[i]);
      DeleteCollectionIfEmpty(db_slice, db_cntx, key, pv);
      return OpStatus::OK;
    }
    return find_res.status();
  };

  OpResult<void> result = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));

  if (result || result == OpStatus::KEY_NOTFOUND) {
    static_cast<RedisReplyBuilder*>(cmd_cntx->rb())->SendLongArr(absl::MakeConstSpan(memberships));
  } else {
    cmd_cntx->SendError(result.status());
  }
}

void CmdSMove(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view src = parser.Next();
  string_view dest = parser.Next();
  string_view member = parser.Next();

  Mover mover{src, dest, member, true};
  mover.Find(cmd_cntx->tx());

  OpResult<unsigned> result = mover.Commit(cmd_cntx->tx());
  if (!result) {
    return cmd_cntx->SendError(result.status());
  }

  cmd_cntx->SendLong(result.value());
}

void CmdSRem(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  ParsedArgs vals = parser.RemainingRange(WrongNumArgsError("SREM"));
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  auto cb = [key, vals](Transaction* t, EngineShard* shard) {
    return OpRem(t->GetOpArgs(shard), key, vals, false);
  };

  OpResult<uint32_t> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  SendNumeric(result, cmd_cntx);
}

void CmdSCard(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();

  auto cb = [&](Transaction* t, EngineShard* shard) -> OpResult<uint32_t> {
    auto find_res = t->GetDbSlice(shard->shard_id()).FindReadOnly(t->GetDbContext(), key, OBJ_SET);
    if (!find_res) {
      return find_res.status();
    }

    return find_res.value()->second.Size();
  };

  OpResult<uint32_t> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  SendNumeric(result, cmd_cntx);
}

void CmdSPop(CmdArgParser parser, CommandContext* cmd_cntx) {
  const size_t args_size = parser.UnparsedArgs().size();

  string_view key = parser.Next();
  unsigned count = parser.NextOrDefault<unsigned>(1);

  // SPOP only accepts `key` or `key count`; reject a bad count or any trailing args.
  if (!parser.Finalize()) {
    return cmd_cntx->SendError(parser.TakeError().MakeReply());
  }

  cmn::BackedArguments vals;
  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpPop(t->GetOpArgs(shard), key, count, &vals);
  };

  OpStatus status = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  if (status == OpStatus::OK || status == OpStatus::KEY_NOTFOUND) {
    if (args_size == 1) {  // SPOP key
      if (status == OpStatus::KEY_NOTFOUND) {
        rb->SendNull();
      } else {
        DCHECK_EQ(1u, vals.size());
        rb->SendBulkString(vals.Front());
      }
    } else {  // SPOP key cnt
      RedisReplyBuilder::ReplyScope scope(rb);
      rb->StartCollection(vals.size(), CollectionType::SET);
      for (size_t i = 0; i < vals.size(); ++i) {
        rb->SendBulkString(vals[i]);
      }
    }
    return;
  }

  rb->SendError(status);
}

void CmdSDiff(CmdArgParser parser, CommandContext* cmd_cntx) {
  ResultStringVec result_set(shard_set->size(), OpStatus::SKIPPED);
  string_view src_key = parser.Next();
  ShardId src_shard = Shard(src_key, result_set.size());

  auto cb = [&](Transaction* t, EngineShard* shard) {
    ShardArgs largs = t->GetShardArgs(shard->shard_id());
    if (shard->shard_id() == src_shard) {
      CHECK_EQ(src_key, largs.Front());
      result_set[shard->shard_id()] = OpDiff(t->GetOpArgs(shard), largs.begin(), largs.end());
    } else {
      result_set[shard->shard_id()] = OpUnion(t->GetOpArgs(shard), largs.begin(), largs.end());
    }

    return OpStatus::OK;
  };

  cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));
  ResultSetView rsv = DiffResultVec(result_set, src_shard);
  SetReplies{cmd_cntx}.Send(rsv);
}

void CmdSDiffStore(CmdArgParser parser, CommandContext* cmd_cntx) {
  ResultStringVec result_set(shard_set->size(), OpStatus::SKIPPED);
  string_view dest_key = parser.Next();
  ShardId dest_shard = Shard(dest_key, result_set.size());
  string_view src_key = parser.Next();
  ShardId src_shard = Shard(src_key, result_set.size());

  VLOG(1) << "SDiffStore " << src_key << " " << src_shard;

  // read-only op
  auto diff_cb = [&](Transaction* t, EngineShard* shard) {
    ShardArgs largs = t->GetShardArgs(shard->shard_id());
    OpArgs op_args = t->GetOpArgs(shard);
    DCHECK(!largs.Empty());
    ShardArgs::Iterator start = largs.begin();
    ShardArgs::Iterator end = largs.end();
    if (shard->shard_id() == dest_shard) {
      CHECK_EQ(*start, dest_key);
      ++start;
      if (start == end)
        return OpStatus::OK;
    }

    if (shard->shard_id() == src_shard) {
      CHECK_EQ(src_key, *start);
      result_set[shard->shard_id()] = OpDiff(op_args, start, end);  // Diff
    } else {
      result_set[shard->shard_id()] = OpUnion(op_args, start, end);  // Union
    }

    return OpStatus::OK;
  };

  cmd_cntx->tx()->Execute(std::move(diff_cb), false);
  ResultSetView rsv = DiffResultVec(result_set, src_shard);
  if (!rsv) {
    cmd_cntx->tx()->Conclude();
    cmd_cntx->SendError(rsv.status());
    return;
  }

  size_t result_size = rsv.value().size();
  auto store_cb = [&](Transaction* t, EngineShard* shard) {
    if (shard->shard_id() == dest_shard) {
      OpAdd(t->GetOpArgs(shard), dest_key, std::move(rsv.value()), true, true);
    }

    return OpStatus::OK;
  };

  cmd_cntx->tx()->Execute(std::move(store_cb), true);
  cmd_cntx->SendLong(result_size);
}

void CmdSMembers(CmdArgParser, CommandContext* cmd_cntx) {
  auto cb = [](Transaction* t, EngineShard* shard) { return OpInter(t, shard, false); };

  OpResult<StringVec> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));

  if (result || result.status() == OpStatus::KEY_NOTFOUND) {
    SetReplies{cmd_cntx}.Send(std::move(*result));
  } else {
    cmd_cntx->SendError(result.status());
  }
}

void CmdSRandMember(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();

  bool is_count = parser.HasNext();
  int count = parser.NextOrDefault<int>(1);

  if (!parser.Finalize())
    return cmd_cntx->SendError(parser.TakeError().MakeReply());

  cmn::BackedArguments vals;
  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpRandMember(t->GetOpArgs(shard), key, count, &vals);
  };

  OpStatus status = cmd_cntx->tx()->ScheduleSingleHop(cb);

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  if (status == OpStatus::OK || status == OpStatus::KEY_NOTFOUND) {
    if (is_count) {
      RedisReplyBuilder::ReplyScope scope(rb);
      rb->StartArray(vals.size());
      for (size_t i = 0; i < vals.size(); ++i) {
        rb->SendBulkString(vals[i]);
      }
    } else if (!vals.empty()) {
      rb->SendBulkString(vals.Front());
    } else {
      rb->SendNull();
    }
    return;
  }
  cmd_cntx->SendError(status);
}

void CmdSInter(CmdArgParser parser, CommandContext* cmd_cntx) {
  ResultStringVec result_set(shard_set->size(), OpStatus::SKIPPED);

  auto cb = [&](Transaction* t, EngineShard* shard) {
    result_set[shard->shard_id()] = OpInter(t, shard, false);

    return OpStatus::OK;
  };

  cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));
  OpResult<SvArray> result = InterResultVec(result_set, cmd_cntx->tx()->GetUniqueShardCnt());
  if (result) {
    SetReplies{cmd_cntx}.Send(std::move(*result));
  } else {
    cmd_cntx->SendError(result.status());
  }
}

void CmdSInterStore(CmdArgParser parser, CommandContext* cmd_cntx) {
  ResultStringVec result_set(shard_set->size(), OpStatus::SKIPPED);
  string_view dest_key = parser.Next();
  ShardId dest_shard = Shard(dest_key, result_set.size());
  atomic_uint32_t inter_shard_cnt{0};

  auto inter_cb = [&](Transaction* t, EngineShard* shard) {
    ShardArgs largs = t->GetShardArgs(shard->shard_id());
    if (shard->shard_id() == dest_shard) {
      CHECK_EQ(largs.Front(), dest_key);
      if (largs.Size() == 1)
        return OpStatus::OK;
    }
    inter_shard_cnt.fetch_add(1, memory_order_relaxed);
    result_set[shard->shard_id()] = OpInter(t, shard, shard->shard_id() == dest_shard);
    return OpStatus::OK;
  };

  cmd_cntx->tx()->Execute(std::move(inter_cb), false);

  OpResult<SvArray> result = InterResultVec(result_set, inter_shard_cnt.load(memory_order_relaxed));
  if (!result) {
    cmd_cntx->tx()->Conclude();
    cmd_cntx->SendError(result.status());
    return;
  }

  auto store_cb = [&](Transaction* t, EngineShard* shard) {
    if (shard->shard_id() == dest_shard) {
      OpAdd(t->GetOpArgs(shard), dest_key, result.value(), true, true);
    }

    return OpStatus::OK;
  };

  cmd_cntx->tx()->Execute(std::move(store_cb), true);
  cmd_cntx->SendLong(result->size());
}

void CmdSInterCard(CmdArgParser parser, CommandContext* cmd_cntx) {
  unsigned num_keys = parser.Next<unsigned>();

  if (parser.HasError())
    return cmd_cntx->SendError(parser.TakeError().MakeReply());

  if (num_keys == 0)
    return cmd_cntx->SendError(OpStatus::AT_LEAST_ONE_KEY);

  unsigned limit = 0;
  parser.Skip(num_keys);  // keys are handled by the command key spec.
  parser.Check("LIMIT", &limit);

  if (!parser.Finalize()) {
    auto err = parser.TakeError();
    if (err.type == CmdArgParser::INVALID_INT)
      return cmd_cntx->SendError("limit can't be negative");
    return cmd_cntx->SendError(err.MakeReply());
  }

  ResultStringVec result_set(shard_set->size(), OpStatus::SKIPPED);
  auto cb = [&](Transaction* t, EngineShard* shard) {
    result_set[shard->shard_id()] = OpInter(t, shard, false);
    return OpStatus::OK;
  };

  cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));
  OpResult<SvArray> result = InterResultVec(result_set, cmd_cntx->tx()->GetUniqueShardCnt(), limit);

  if (result) {
    return cmd_cntx->SendLong(result->size());
  }
  cmd_cntx->SendError(result.status());
}

void CmdSUnion(CmdArgParser, CommandContext* cmd_cntx) {
  ResultStringVec result_set(shard_set->size());

  auto cb = [&](Transaction* t, EngineShard* shard) {
    ShardArgs largs = t->GetShardArgs(shard->shard_id());
    result_set[shard->shard_id()] = OpUnion(t->GetOpArgs(shard), largs.begin(), largs.end());
    return OpStatus::OK;
  };

  cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));

  ResultSetView unionset = UnionResultVec(result_set);
  SetReplies{cmd_cntx}.Send(unionset);
}

void CmdSUnionStore(CmdArgParser parser, CommandContext* cmd_cntx) {
  ResultStringVec result_set(shard_set->size(), OpStatus::SKIPPED);
  string_view dest_key = parser.Next();
  ShardId dest_shard = Shard(dest_key, result_set.size());

  auto union_cb = [&](Transaction* t, EngineShard* shard) {
    ShardArgs largs = t->GetShardArgs(shard->shard_id());
    ShardArgs::Iterator start = largs.begin(), end = largs.end();
    if (shard->shard_id() == dest_shard) {
      CHECK_EQ(*start, dest_key);
      ++start;
      if (start == end)
        return OpStatus::OK;
    }
    result_set[shard->shard_id()] = OpUnion(t->GetOpArgs(shard), start, end);
    return OpStatus::OK;
  };

  cmd_cntx->tx()->Execute(std::move(union_cb), false);

  ResultSetView unionset = UnionResultVec(result_set);
  if (!unionset) {
    cmd_cntx->tx()->Conclude();
    cmd_cntx->SendError(unionset.status());
    return;
  }

  size_t result_size = unionset.value().size();
  auto store_cb = [&](Transaction* t, EngineShard* shard) {
    if (shard->shard_id() == dest_shard) {
      OpAdd(t->GetOpArgs(shard), dest_key, std::move(unionset.value()), true, true);
    }

    return OpStatus::OK;
  };

  cmd_cntx->tx()->Execute(std::move(store_cb), true);
  cmd_cntx->SendLong(result_size);
}

void CmdSScan(CmdArgParser parser, CommandContext* cmd_cntx) {
  const size_t args_size = cmd_cntx->tail_args().size();
  string_view key = parser.Next();
  uint64_t cursor = parser.Next<uint64_t>();

  if (parser.TakeError()) {
    return cmd_cntx->SendError("invalid cursor");
  }

  // SSCAN key cursor [MATCH pattern] [COUNT count]
  if (args_size > 6) {
    DVLOG(1) << "got " << args_size << " this is more than it should be";
    return cmd_cntx->SendError(kSyntaxErr);
  }

  OpResult<ScanOpts> ops = ScanOpts::TryFrom(cmd_cntx->tail_args().Tail(2));
  if (!ops) {
    DVLOG(1) << "SScan invalid args - return " << ops << " to the user";
    return cmd_cntx->SendError(ops.status());
  }

  const ScanOpts& scan_op = ops.value();

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpScan(t->GetOpArgs(shard), key, &cursor, scan_op);
  };

  OpResult<StringVec> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (result.status() != OpStatus::WRONG_TYPE) {
    // Must be a named variable declared before ArrayScope: the scope may reference it until it
    // ends, and SendBulkString(std::string&&) DCHECKs when called inside a scope.
    std::string cursor_str = absl::StrCat(cursor);
    auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
    RedisReplyBuilder::ArrayScope scope{rb, 2};
    rb->SendBulkString(cursor_str);
    rb->SendBulkStrArr(*result);
  } else {
    cmd_cntx->SendError(result.status());
  }
}

// Syntax: saddex key [KEEPTTL] (ttl_sec | EXAT unix-sec) member [member...]
void CmdSAddEx(CmdArgParser parser, CommandContext* cmd_cntx) {
  const std::string_view key = parser.Next<std::string_view>();
  const bool keepttl = parser.Check("KEEPTTL");
  uint32_t ttl_sec = 0;
  optional<uint64_t> at_sec;

  // EXAT <unix-sec> sets an absolute deadline, as the journal records it.
  if (parser.Check("EXAT"))
    at_sec = parser.Next<uint64_t>();
  else
    ttl_sec = parser.Next<FInt<uint32_t{1}, uint32_t{kMaxExpireDeadlineSec}>>();
  ParsedArgs vals = parser.RemainingRange(WrongNumArgsError("SADDEX"));

  if (auto err = parser.TakeError(); err) {
    return cmd_cntx->SendError(err.MakeReply());
  }

  // As in Valkey, KEEPTTL does not combine with an absolute deadline.
  if (keepttl && at_sec)
    return cmd_cntx->SendError(kSyntaxErr);

  auto cb = [&](Transaction* t, EngineShard* shard) -> OpResult<uint32_t> {
    OpArgs op_args = t->GetOpArgs(shard);
    uint32_t ttl = ttl_sec;
    if (at_sec) {
      const uint64_t now_sec = op_args.db_cntx.time_now_ms / 1000;

      // A passed deadline adds nothing and deletes the members, as HSETEX does.
      if (*at_sec <= now_sec) {
        OpStatus status = OpRem(op_args, key, vals, false).status();
        if (status == OpStatus::WRONG_TYPE)
          return status;

        // Even if nothing live was removed: a replica with a slower clock may still hold them.
        if (op_args.shard->journal()) {
          vector<string_view> args{key};
          args.insert(args.end(), vals.begin(), vals.end());
          RecordJournal(op_args, "SREM"sv, args);
        }
        return 0u;
      }

      ttl = uint32_t(min<uint64_t>(*at_sec - now_sec, kMaxExpireDeadlineSec));
    }
    return OpAddEx(op_args, key, ttl, vals, keepttl);
  };

  OpResult<uint32_t> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (result) {
    return cmd_cntx->SendLong(result.value());
  }

  cmd_cntx->SendError(result.status());
}

}  // namespace

auto SetFamily::LoadIntSetBlob(std::string_view blob, bool /*deep*/, PrimeValue* pv)
    -> LoadBlobResult {
  // Older versions could save an empty intset (header only); skip it instead of failing the load.
  if (blob.size() == sizeof(intset)) {
    const intset* hdr = (const intset*)blob.data();
    const uint32_t enc = hdr->encoding;
    const bool valid_enc =
        enc == sizeof(int16_t) || enc == sizeof(int32_t) || enc == sizeof(int64_t);
    if (valid_enc && intsetLen(hdr) == 0)
      return LoadBlobResult::kEmpty;
  }

  // Validate deeply on every load path, not only RESTORE: file and replication loads are
  // untrusted too, and a duplicate or out-of-order record would otherwise corrupt the set.
  if (!intsetValidateIntegrity((const uint8_t*)blob.data(), blob.size(), /*deep=*/1)) {
    LOG(ERROR) << "Intset integrity check failed.";
    return LoadBlobResult::kCorrupted;
  }

  const intset* is = (const intset*)blob.data();

  unsigned len = intsetLen(is);

  if (len > SetFamily::MaxIntsetEntries()) {
    void* set = SetFamily::ConvertToStrSet(is, len);

    if (!set) {
      LOG(ERROR) << "OOM in ConvertToStrSet " << len;
      return LoadBlobResult::kOutOfMemory;
    }
    pv->InitRobj(OBJ_SET, kEncodingStrMap2, set);
  } else {
    intset* mine = reinterpret_cast<intset*>(CompactObj::memory_resource()->allocate(blob.size()));
    ::memcpy(mine, blob.data(), blob.size());
    pv->InitRobj(OBJ_SET, kEncodingIntSet, mine);
  }

  return LoadBlobResult::kSuccess;
}

// Allocate a fresh dense set and populate it from the listpack. Returns nullptr
// (and deletes the partial set) if a duplicate member is detected.
template <typename Set> static Set* BuildSetFromLP(unsigned char* lp) {
  Set* set = CompactObj::AllocateMR<Set>();
  for (unsigned char* cur = lpFirst(lp); cur != nullptr; cur = lpNext(lp, cur)) {
    unsigned char field_buf[LP_INTBUF_SIZE];
    string_view elem = detail::ListpackWrap::GetView(cur, field_buf);
    if (!set->Add(elem)) {
      LOG(ERROR) << "Duplicate member " << elem;
      CompactObj::DeleteMR<Set>(set);
      return nullptr;
    }
  }
  return set;
}

auto SetFamily::LoadLPSetBlob(std::string_view blob, bool /*deep*/, PrimeValue* pv)
    -> LoadBlobResult {
  // Validate deeply on every load path, not only RESTORE: the set is built by walking the
  // listpack, so a forged entry length would read past the allocation during that walk.
  if (!lpValidateIntegrity((uint8_t*)blob.data(), blob.size(), /*deep=*/1, nullptr, nullptr)) {
    LOG(ERROR) << "ListPack integrity check failed.";
    return LoadBlobResult::kCorrupted;
  }

  unsigned char* lp = (unsigned char*)blob.data();
  if (lpLength(lp) == 0)
    return LoadBlobResult::kEmpty;
  void* set_ptr = g_use_oah_set ? static_cast<void*>(BuildSetFromLP<OAHSet>(lp))
                                : static_cast<void*>(BuildSetFromLP<StringSet>(lp));
  if (!set_ptr)
    return LoadBlobResult::kCorrupted;

  pv->InitRobj(OBJ_SET, kEncodingStrMap2, set_ptr);
  return LoadBlobResult::kSuccess;
}

// Allocate a fresh dense set, reserve capacity, and copy each intset member as
// the decimal string form.
template <typename Set> static Set* BuildSetFromIntSet(const intset* is, size_t expected_len) {
  Set* ss = CompactObj::AllocateMR<Set>();
  if (expected_len) {
    ss->Reserve(expected_len);
  }
  int64_t intele;
  char buf[32];
  int ii = 0;
  while (intsetGet(const_cast<intset*>(is), ii++, &intele)) {
    char* next = absl::numbers_internal::FastIntToBuffer(intele, buf);
    CHECK(ss->Add(string_view{buf, size_t(next - buf)}));
  }
  return ss;
}

void* SetFamily::ConvertToStrSet(const intset* is, size_t expected_len) {
  return g_use_oah_set ? static_cast<void*>(BuildSetFromIntSet<OAHSet>(is, expected_len))
                       : static_cast<void*>(BuildSetFromIntSet<StringSet>(is, expected_len));
}

using CI = CommandId;

#define HFUNC(x) SetHandler(&Cmd##x)

void SetFamily::Register(CommandRegistry* registry) {
  registry->StartFamily(acl::SET);

  // SADDEX journals its effect with an absolute deadline.
  constexpr auto kAddExOpts = CO::JOURNALED | CO::FAST | CO::DENYOOM | CO::NO_AUTOJOURNAL;
  *registry
      << CI{"SADD", CO::JOURNALED | CO::FAST | CO::DENYOOM | CO::NO_AUTOJOURNAL, -3, 1, 1}.HFUNC(
             SAdd)
      << CI{"SDIFF", CO::READONLY, -2, 1, -1}.HFUNC(SDiff)
      << CI{"SDIFFSTORE", CO::JOURNALED | CO::DENYOOM | CO::NO_AUTOJOURNAL | CO::WRITE_KEY_OFFSET_0,
            -3, 1, -1}
             .HFUNC(SDiffStore)
      << CI{"SINTER", CO::READONLY, -2, 1, -1}.HFUNC(SInter)
      << CI{"SINTERSTORE",
            CO::JOURNALED | CO::DENYOOM | CO::NO_AUTOJOURNAL | CO::WRITE_KEY_OFFSET_0, -3, 1, -1}
             .HFUNC(SInterStore)
      << CI{"SINTERCARD", CO::READONLY | CO::VARIADIC_KEYS, -3, 2, 2}.HFUNC(SInterCard)
      << CI{"SMEMBERS", CO::READONLY, 2, 1, 1}.HFUNC(SMembers)
      << CI{"SISMEMBER", CO::FAST | CO::READONLY, 3, 1, 1}.HFUNC(SIsMember)
      << CI{"SMISMEMBER", CO::FAST | CO::READONLY, -3, 1, 1}.HFUNC(SMIsMember)
      << CI{"SMOVE", CO::FAST | CO::RW | CO::NO_AUTOJOURNAL, 4, 1, 2}.HFUNC(SMove)
      << CI{"SREM", CO::JOURNALED | CO::FAST, -3, 1, 1}.HFUNC(SRem)
      << CI{"SCARD", CO::READONLY | CO::FAST, 2, 1, 1}.HFUNC(SCard)
      << CI{"SPOP", CO::RW | CO::FAST | CO::NO_AUTOJOURNAL, -2, 1, 1}.HFUNC(SPop)
      << CI{"SRANDMEMBER", CO::READONLY, -2, 1, 1}.HFUNC(SRandMember)
      << CI{"SUNION", CO::READONLY, -2, 1, -1}.HFUNC(SUnion)
      << CI{"SUNIONSTORE",
            CO::JOURNALED | CO::DENYOOM | CO::NO_AUTOJOURNAL | CO::WRITE_KEY_OFFSET_0, -3, 1, -1}
             .HFUNC(SUnionStore)
      << CI{"SSCAN", CO::READONLY, -3, 1, 1}.HFUNC(SScan)
      << CI{"SADDEX", kAddExOpts, -4, 1, 1}.HFUNC(SAddEx);
}

void SetFamily::JournalMemberTtl(const OpArgs& op_args, string_view key, uint32_t ttl_sec,
                                 absl::Span<const string_view> members) {
  if (members.empty())
    return;

  string ttl;
  vector<string_view> args{key};
  if (DflyCmd::GetMinReplicaVersion() < DflyVersion::VER8) {
    // Replicas before VER8 can't parse the EXAT form.
    ttl = absl::StrCat(ttl_sec);
    args.push_back(ttl);
  } else {
    ttl = absl::StrCat(op_args.db_cntx.time_now_ms / 1000 + ttl_sec);
    args.insert(args.end(), {"EXAT", ttl});
  }
  args.insert(args.end(), members.begin(), members.end());
  RecordJournal(op_args, "SADDEX"sv, args);
}

uint32_t SetFamily::MaxIntsetEntries() {
  return kMaxIntSetEntries;
}

vector<long> SetFamily::SetFieldsExpireTime(const OpArgs& op_args, uint32_t ttl_sec,
                                            CmdArgList values, PrimeValue* pv) {
  DCHECK_EQ(OBJ_SET, pv->ObjType());

  if (pv->Encoding() == kEncodingIntSet) {
    // a valid result can never be a intset, since it doesnt keep ttl
    intset* is = (intset*)pv->RObjPtr();
    void* ss = SetFamily::ConvertToStrSet(is, intsetLen(is));
    if (!ss) {
      std::vector<long> out(values.size(), -2);
      return out;
    }
    pv->InitRobj(OBJ_SET, kEncodingStrMap2, ss);
  }

  pv->SetMemberTime(MemberTimeSeconds(op_args.db_cntx.time_now_ms));
  return VisitSet(pv->RObjPtr(), [&](auto* ss) { return ExpireElements(ss, values, ttl_sec); });
}

}  // namespace dfly
