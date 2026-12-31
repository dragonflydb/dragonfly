// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include <absl/container/inlined_vector.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <variant>

#include "base/flags.h"
#include "base/logging.h"
#include "base/stl_util.h"
#include "core/overloaded.h"
#include "facade/cmd_arg_parser.h"
#include "facade/op_status.h"
#include "facade/reply_builder.h"
#include "facade/reply_capture.h"
#include "redis/redis_aux.h"
#include "server/acl/acl_commands_def.h"
#include "server/blocking_controller.h"
#include "server/cmd_support.h"
#include "server/command_families.h"
#include "server/command_registry.h"
#include "server/conn_context.h"
#include "server/db_slice.h"
#include "server/engine_shard_set.h"
#include "server/error.h"
#include "server/execution_state.h"
#include "server/family_utils.h"
#include "server/journal/journal.h"
#include "server/namespaces.h"
#include "server/search/doc_index.h"
#include "server/table.h"
#include "server/tiered_storage.h"
#include "server/tiering/decoders.h"
#include "server/transaction.h"
#include "util/fibers/future.h"

ABSL_RETIRED_FLAG(bool, mget_dedup_keys, false,
                  "Deprecated: MGET borrows large values via get_zero_copy instead of "
                  "deduplicating keys; the flag is ignored.");

ABSL_FLAG(bool, get_zero_copy, true,
          "Borrow large strings from memory or SSD read buffers for GET and MGET replies.");

namespace dfly {

namespace {

using namespace std;
using namespace facade;
using namespace util;

using CI = CommandId;

constexpr char kOffsetOutOfRange[] = "offset is out of range";

// Either immediately available value or tiering future + result
template <typename T> using TResultOrT = variant<T, TieredStorage::TResult<T>>;

// StringResult has either a borrowed-view of a string or a future result from tiered storage or
// the classical materialized string.
// BorrowedString is used by read-only commands (GET, MGET) that can borrow the
// value directly from the shard's CompactObj instead of materializing an
// owned std::string.
//
// cmn::BorrowedString carries its own pin + release fn; ownership flows
// from CompactObj::TryBorrow through the variant into SendBulkStringBorrowed,
// which parks the borrow until reply is complete and view is not needed anymore.
using DiskReply = variant<string, cmn::BorrowedString>;
using DiskReplyFuture = TieredStorage::TResult<DiskReply>;
using StringResult =
    variant<string, cmn::BorrowedString, TieredStorage::TResult<string>, DiskReplyFuture>;

bool CanBorrow(const PrimeValue& pv) {
  static const bool enabled = absl::GetFlag(FLAGS_get_zero_copy);
  return enabled && pv.Size() >= 8_KB;
}

// Coalescing with a pooled read or a pending mutation can require an owned copy.
void ReadDiskReply(DbIndex dbid, string_view key, const PrimeValue& pv, TieredStorage* ts,
                   function<void(io::Result<DiskReply>)> done) {
#ifdef WITH_TIERING
  DCHECK(pv.GetExternalRep() == CompactObj::ExternalRep::STRING);
  auto cb = [done = std::move(done)](io::Result<tiering::StringDecoder*> res) {
    if (!res)
      return done(nonstd::make_unexpected(res.error()));
    if (auto pin = (*res)->TryBorrow())
      return done(DiskReply{std::move(*pin)});
    done(DiskReply{string((*res)->GetView())});
  };
  ts->Read(tiering::KeyRef{dbid, key}, pv.GetExternalSlice(), tiering::StringDecoder{pv},
           std::move(cb), tiering::ReadOptions{.borrow = true});
#else
  LOG(FATAL) << "Disk read without tiering";
#endif
}

StringResult ReadString(DbIndex dbid, string_view key, const PrimeValue& pv, EngineShard* es) {
  return pv.IsExternal() ? StringResult{ReadTieredString(dbid, key, pv, es->tiered_storage())}
                         : StringResult{pv.ToString()};
}

// Returns a zero-copy borrow of pv's payload if zero-copy reads are enabled and pv is eligible,
// std::nullopt otherwise.
optional<cmn::BorrowedString> TryBorrowString(const PrimeValue& pv) {
  if (!pv.IsExternal() && CanBorrow(pv))
    return pv.TryBorrow();
  return std::nullopt;
}

StringResult BorrowStringOrRead(DbIndex dbid, string_view key, const PrimeValue& pv,
                                EngineShard* es) {
  if (pv.IsExternal() && CanBorrow(pv)) {
    DiskReplyFuture future;
    ReadDiskReply(dbid, key, pv, es->tiered_storage(),
                  [future](io::Result<DiskReply> res) mutable { future.Resolve(std::move(res)); });
    return future;
  }
  if (auto raw = TryBorrowString(pv))
    return StringResult{std::move(*raw)};
  return ReadString(dbid, key, pv, es);
}

// Helper for performing SET operations with various options
class SetCmd {
 public:
  explicit SetCmd(OpArgs op_args, bool explicit_journal)
      : op_args_(op_args), explicit_journal_{explicit_journal} {
  }

  enum SetFlags {
    SET_ALWAYS = 0,
    SET_IF_NOTEXIST = 1 << 0,     /* NX: Set if key not exists. */
    SET_IF_EXISTS = 1 << 1,       /* XX: Set if key exists. */
    SET_KEEP_EXPIRE = 1 << 2,     /* KEEPTTL: Set and keep the ttl */
    SET_GET = 1 << 3,             /* GET: Set if want to get key before set */
    SET_EXPIRE_AFTER_MS = 1 << 4, /* EX,PX,EXAT,PXAT: Expire after ms. */
    SET_STICK = 1 << 5,           /* Set STICK flag */
  };

  struct SetParams {
    uint16_t flags = SET_ALWAYS;
    TieringHint tiering_hint = TieringHint::kDefault;
    uint32_t memcache_flags = 0;
    uint64_t expire_at_ms = 0;                   // Absolute deadline. 0 means no expiration.
    optional<StringResult>* prev_val = nullptr;  // if set, previous value will be stored if found
    BackPressureFuture* backpressure = nullptr;
    bool expire_in_past = false;  // the parsed absolute expiration has already elapsed

    constexpr bool IsConditionalSet() const {
      return flags & SET_IF_NOTEXIST || flags & SET_IF_EXISTS;
    }
  };

  OpStatus Set(const SetParams& params, std::string_view key, std::string_view value);

 private:
  OpStatus SetExisting(const SetParams& params, std::string_view value,
                       DbSlice::ItAndUpdater* it_upd);

  void AddNew(const SetParams& params, DbSlice::ItAndUpdater& it_upd, std::string_view key,
              std::string_view value);

  // Called at the end of AddNew of SetExisting
  void PostEdit(const SetParams& params, std::string_view key, std::string_view value, PrimeKey* pk,
                PrimeValue* pv, DbSlice::AutoUpdater& post_updater);

  void RecordJournal(const SetParams& params, std::string_view key, std::string_view value);

  OpStatus CachePrevIfNeeded(const SetParams& params, DbSlice::Iterator it);

  OpStatus DeleteExpiredKey(std::string_view key, DbSlice::ItAndUpdater* it_upd);

  OpArgs op_args_;
  bool explicit_journal_;  // call RecordJournal (auto journaling disabled)
  bool skip_journal_ = false;
};

size_t SetRangeInternal(std::string* value, size_t start, std::string_view range) {
  value->resize(max(value->size(), start + range.size()));
  memcpy(value->data() + start, range.data(), range.size());
  return value->size();
}

// Converts EX/PX/EXAT/PXAT values to an absolute deadline in milliseconds, suitable for
// SetCmd::SetParams::expire_at_ms. Returns nullopt if the value overflows or if the deadline is
// not in the future. now_ms must be the transaction time, the clock the command runs at.
optional<uint64_t> ParseExpireTime(int64_t int_val, bool is_ms, bool is_absolute, uint64_t now_ms) {
  const ExpT type = is_absolute ? (is_ms ? ExpT::PXAT : ExpT::EXAT) : (is_ms ? ExpT::PX : ExpT::EX);
  DbSlice::ExpireParams expiry{type, int_val, now_ms};

  // The cap keeps negative rel_ms and the overflow marker intact, so one call suffices.
  auto [rel_ms, abs_ms] = expiry.Calculate(now_ms, true);
  if (abs_ms < 0 || rel_ms <= 0) {
    return nullopt;
  }

  return abs_ms;
}

OpResult<TResultOrT<size_t>> OpStrLen(const OpArgs& op_args, string_view key) {
  auto& db_slice = op_args.GetDbSlice();
  auto it_res = db_slice.FindReadOnly(op_args.db_cntx, key, OBJ_STRING);
  if (it_res == OpStatus::KEY_NOTFOUND) {
    return {0u};
  }
  RETURN_ON_BAD_STATUS(it_res);

  // For external entries we have to enqueue reads if modify operations like append are pending.
  // If no modify operations are present, we can return co.Size() immediately.
  if (const auto& co = it_res.value()->second; co.IsExternal()) {
    auto segment = co.GetExternalSlice();
    if (!op_args.shard->tiered_storage()->HasModificationPending(segment)) {
      return {co.Size()};
    }

    auto cb = [](string_view s) { return s.size(); };

    TieredStorage::TResult<size_t> fut = ReadTiered<size_t>(
        op_args.db_cntx.db_index, key, co, std::move(cb), op_args.shard->tiered_storage());
    return {std::move(fut)};
  } else {
    return {co.Size()};
  }
}

OpResult<TResultOrT<size_t>> OpSetRange(const OpArgs& op_args, string_view key, size_t start,
                                        string_view range) {
  VLOG(2) << "SetRange(" << key << ", " << start << ", " << range << ")";
  auto& db_slice = op_args.GetDbSlice();

  if (range.empty()) {
    return OpStrLen(op_args, key);
  }

  auto op_res = db_slice.AddOrFind(op_args.db_cntx, key, OBJ_STRING);
  RETURN_ON_BAD_STATUS(op_res);
  auto& res = *op_res;

  if (res.it->second.IsExternal()) {
    return {ModifyTiered<size_t>(
        op_args.db_cntx.db_index, key, res.it->second,
        [start = start, range = string(range)](std::string* s) {
          return SetRangeInternal(s, start, range);
        },
        op_args.shard->tiered_storage())};
  } else {
    string value;

    if (!res.is_new)
      value = res.it->second.ToString();

    size_t len = SetRangeInternal(&value, start, range);
    res.it->second.SetString(value);
    return {len};
  }
}

OpResult<StringResult> OpGetRange(const OpArgs& op_args, string_view key, int32_t start,
                                  int32_t end) {
  auto read_cb = [start, end](std::string_view slice) mutable -> string {
    int32_t strlen = slice.size();
    if (strlen == 0)
      return "";

    if (start < 0) {
      if (end < start) {
        return "";
      }
      start = strlen + start;
      start = max(start, 0);
    }

    if (end < 0) {
      end = strlen + end;
      end = max(end, 0);
    } else {
      end = min(end, strlen - 1);
    }

    if (start > end) {
      return "";
    }

    return string{slice.substr(start, end - start + 1)};
  };

  auto& db_slice = op_args.GetDbSlice();
  auto it_res = db_slice.FindReadOnly(op_args.db_cntx, key, OBJ_STRING);
  if (it_res == OpStatus::KEY_NOTFOUND) {
    return StringResult(string{});
  }
  RETURN_ON_BAD_STATUS(it_res);

  const PrimeValue& co = it_res.value()->second;
  if (co.IsExternal()) {
    fb2::Future<io::Result<string>> fut = ReadTiered<string>(
        op_args.db_cntx.db_index, key, co,
        [read_cb](std::string_view sv) mutable { return read_cb(sv); },
        op_args.shard->tiered_storage());
    return {std::move(fut)};
  }

  string tmp;
  string_view slice = co.GetSlice(&tmp);
  return {read_cb(slice)};
};

// TODO: Don't copy whole value just to append
size_t ExtendExisting(const DbSlice::Iterator& it, string_view key, string_view val, bool prepend) {
  string tmp;
  string_view slice = it->second.GetSlice(&tmp);

  string new_val = prepend ? absl::StrCat(val, slice) : absl::StrCat(slice, val);
  it->second.SetString(new_val);
  return new_val.size();
}

OpResult<bool> ExtendOrSkip(const OpArgs& op_args, string_view key, string_view val, bool prepend) {
  auto& db_slice = op_args.GetDbSlice();
  auto it_res = db_slice.FindMutable(op_args.db_cntx, key, OBJ_STRING);
  if (!it_res) {
    return false;
  }

  auto& res = *it_res;
  if (res.it->second.IsExternal()) {
    auto slice = ReadStringValue(op_args.db_cntx.db_index, key, res.it->second,
                                 op_args.shard->tiered_storage());
    res.post_updater.ResyncBaseline();  // the read may have uploaded the value
    RETURN_ON_BAD_STATUS(slice);
    string new_val = prepend ? absl::StrCat(val, *slice) : absl::StrCat(*slice, val);
    res.post_updater.ReduceHeapUsage();
    if (res.it->second.IsExternal()) {
      op_args.shard->tiered_storage()->Delete(op_args.db_cntx.db_index, key, &res.it->second);
    }
    res.it->second.SetString(new_val);
    return true;
  }

  ExtendExisting(res.it, key, val, prepend);
  return true;
}

void FinishIncr(const OpArgs& op_args, string_view key, const absl::AlphaNum& new_val,
                DbSlice::ItAndUpdater& it_upd);

OpResult<string> OpIncrFloat(const OpArgs& op_args, string_view key, long double incr) {
  auto& db_slice = op_args.GetDbSlice();

  auto op_res = db_slice.AddOrFind(op_args.db_cntx, key, OBJ_STRING);
  RETURN_ON_BAD_STATUS(op_res);
  auto& add_res = *op_res;

  if (add_res.is_new) {
    string res = FormatLongDouble(incr);
    add_res.it->second.SetString(res);
    FinishIncr(op_args, key, res, add_res);
    return res;
  }

  if (add_res.it->second.Size() == 0)
    return OpStatus::INVALID_FLOAT;

  const bool was_external = add_res.it->second.IsExternal();
  string tmp;
  auto cur = ReadStringSlice(op_args.db_cntx.db_index, key, add_res.it->second,
                             op_args.shard->tiered_storage(), &tmp);
  if (was_external)
    add_res.post_updater.ResyncBaseline();  // the read may have uploaded the value
  RETURN_ON_BAD_STATUS(cur);
  string_view slice = *cur;

  long double base = 0;
  if (!ParseLongDouble(slice, &base)) {
    return OpStatus::INVALID_FLOAT;
  }

  base += incr;

  if (isnan(base) || isinf(base)) {
    return OpStatus::NAN_OR_INF_DURING_INCR;
  }

  string res = FormatLongDouble(base);

  add_res.post_updater.ReduceHeapUsage();
  if (add_res.it->second.IsExternal()) {
    op_args.shard->tiered_storage()->Delete(op_args.db_cntx.db_index, key, &add_res.it->second);
  }
  add_res.it->second.SetString(res);
  FinishIncr(op_args, key, res, add_res);

  return res;
}

// Journals the new value, so replicas do not recompute it.
void FinishIncr(const OpArgs& op_args, string_view key, const absl::AlphaNum& new_val,
                DbSlice::ItAndUpdater& it_upd) {
  if (!op_args.shard->journal())
    return;

  // Finish mutation accounting before journaling, which may suspend.
  it_upd.post_updater.Run();
  const auto& it = it_upd.it;
  string expiry;
  string mc_flags;
  absl::InlinedVector<string_view, 7> args{key, new_val.Piece()};

  const uint64_t expire_time = it->first.GetExpireTime();
  if (expire_time != 0) {
    expiry = absl::StrCat(expire_time);
    args.insert(args.end(), {"PXAT", expiry});
  }

  if (it->second.HasFlag()) {
    mc_flags = absl::StrCat(op_args.GetDbSlice().GetMCFlag(op_args.db_cntx.db_index, it->first));
    args.insert(args.end(), {"_MCFLAGS", mc_flags});
  }

  if (it->first.IsSticky())
    args.push_back("STICK");

  RecordJournal(op_args, "SET", ArgSlice{args});
}

OpResult<int64_t> OpIncrBy(const OpArgs& op_args, string_view key, int64_t incr,
                           bool skip_on_missing) {
  DCHECK(op_args.tx->GetCId()->opt_mask() & CO::NO_AUTOJOURNAL);
  auto& db_slice = op_args.GetDbSlice();

  // we avoid using AddOrFind because of skip_on_missing option for memcache.
  auto res = db_slice.FindMutable(op_args.db_cntx, key, OBJ_STRING);

  if (!res) {
    if (res.status() == OpStatus::WRONG_TYPE)
      return res.status();

    if (skip_on_missing)
      return OpStatus::KEY_NOTFOUND;

    PrimeValue pv;
    pv.SetInt(incr);

    auto op_result = db_slice.AddNew(op_args.db_cntx, key, std::move(pv), 0);
    RETURN_ON_BAD_STATUS(op_result);

    FinishIncr(op_args, key, incr, *op_result);

    return incr;
  }

  // Type is already checked by FindMutable (OBJ_STRING)
  auto opt_prev = res->it->second.TryGetInt();
  if (!opt_prev) {
    return OpStatus::INVALID_VALUE;
  }

  long long prev = *opt_prev;
  if ((incr < 0 && prev < 0 && incr < (LLONG_MIN - prev)) ||
      (incr > 0 && prev > 0 && incr > (LLONG_MAX - prev))) {
    return OpStatus::OUT_OF_RANGE;
  }

  int64_t new_val = prev + incr;
  DCHECK(!res->it->second.IsExternal());
  res->it->second.SetInt(new_val);

  FinishIncr(op_args, key, new_val, *res);

  return new_val;
}

// Returns true if keys were set, false otherwise.
OpStatus OpMSet(const OpArgs& op_args, const ShardArgs& args, const SetCmd::SetParams& params) {
  DCHECK(!args.Empty() && args.Size() % 2 == 0);

  SetCmd sg(op_args, params.flags != 0);  // explicit journaling if params has flags

  OpStatus result = OpStatus::OK;
  size_t stored = 0;
  for (auto it = args.begin(); it != args.end();) {
    string_view key = *(it++);
    string_view value = *(it++);
    if (auto status = sg.Set(params, key, value); status != OpStatus::OK) {
      result = status;
      break;
    }

    stored++;
  }

  // Journal as MSET only for simple case (no expiration flags).
  // When params has flags, SetCmd handles journaling as individual SET commands.
  if (params.flags == 0) {
    if (auto journal = op_args.shard->journal(); journal) {
      if (stored * 2 == args.Size()) {
        RecordJournal(op_args, "MSET", args);
        DCHECK_EQ(result, OpStatus::OK);
      } else if (stored > 0) {
        vector<string_view> store_args(args.begin(), args.end());
        store_args.resize(stored * 2);
        RecordJournal(op_args, "MSET", store_args);
      }
    }
  }
  return result;
}

// Overload for MSET command without params (uses default SetParams).
OpStatus OpMSet(const OpArgs& op_args, const ShardArgs& args) {
  return OpMSet(op_args, args, SetCmd::SetParams{});
}

bool IsValueWithinBounds(const int64_t value, const int64_t bound) {
  if (bound >= 0) {
    return value >= INT64_MIN + bound;
  }

  return value <= INT64_MAX + bound;
}

// emission_interval_ns assumed to be positive // TODO: Change to unsigned??
// limit is assumed to be positive
OpResult<array<int64_t, 5>> OpThrottle(const OpArgs& op_args, const string_view key,
                                       const int64_t limit, const int64_t emission_interval_ns,
                                       const uint64_t quantity) {
  constexpr uint64_t kSecondToMilliSecond = 1000;
  constexpr uint64_t kMilliSecondToNanoSecond = 1000000;
  auto& db_slice = op_args.GetDbSlice();

  // Total size of the bucket
  const int64_t delay_variation_tolerance_ns = emission_interval_ns * limit;  // should be positive

  int64_t remaining = 0;
  int64_t reset_after_ms = -kSecondToMilliSecond;
  int64_t retry_after_ms = -kSecondToMilliSecond;

  // Cost of this request
  const int64_t increment_ns = emission_interval_ns * quantity;  // should be nonnegative

  auto res = db_slice.FindMutable(op_args.db_cntx, key, OBJ_STRING);
  const int64_t now_ns = GetCurrentTimeNs();

  int64_t tat_ns = now_ns;
  if (res) {
    // Type is already checked by FindMutable (OBJ_STRING)
    auto opt_prev = res->it->second.TryGetInt();
    if (!opt_prev) {
      return OpStatus::INVALID_VALUE;
    }
    tat_ns = *opt_prev;
  } else if (res.status() == OpStatus::WRONG_TYPE) {
    return res.status();
  }

  int64_t new_tat_ns = max(tat_ns, now_ns);
  if (new_tat_ns > INT64_MAX - increment_ns) {
    return OpStatus::INVALID_INT;
  }
  new_tat_ns += increment_ns;

  if (new_tat_ns < INT64_MIN + delay_variation_tolerance_ns) {
    return OpStatus::INVALID_INT;
  }

  // The cutoff point before which a request is rejected (throttled) and at or after which a request
  // is accepted.
  const int64_t allow_at_ns = new_tat_ns - delay_variation_tolerance_ns;

  if (!IsValueWithinBounds(now_ns, allow_at_ns)) {
    return OpStatus::INVALID_INT;
  }

  const int64_t diff_ns = now_ns - allow_at_ns;

  const bool limited = diff_ns < 0;
  int64_t ttl_ns;
  if (limited) {
    if (increment_ns <= delay_variation_tolerance_ns) {
      if (diff_ns == INT64_MIN) {
        return OpStatus::INVALID_INT;
      }
      retry_after_ms = (-diff_ns + kMilliSecondToNanoSecond - 1) / kMilliSecondToNanoSecond;
    }

    if (now_ns >= 0 ? tat_ns < INT64_MIN + now_ns : tat_ns > INT64_MAX + now_ns) {
      return OpStatus::INVALID_INT;
    }
    ttl_ns = tat_ns - now_ns;
  } else {
    if (!IsValueWithinBounds(new_tat_ns, now_ns)) {
      return OpStatus::INVALID_INT;
    }
    ttl_ns = new_tat_ns - now_ns;
  }

  if (ttl_ns < delay_variation_tolerance_ns - INT64_MAX) {
    return OpStatus::INVALID_INT;
  }
  const int64_t next_ns = delay_variation_tolerance_ns - ttl_ns;
  if (next_ns > -emission_interval_ns) {
    remaining = next_ns / emission_interval_ns;
  }
  reset_after_ms = (ttl_ns + kMilliSecondToNanoSecond - 1) / kMilliSecondToNanoSecond;

  if (!limited) {
    // Although most computation so far is in nanoseconds, we must store expiry as milliseconds.
    // While this causes loss of precision, the value stored against the throttle key is still in
    // the nanosecond units. When the key is loaded, that value will be read and used as tat_ns. The
    // loss of precision will cause the throttle key to be expired a bit earlier than expected, so
    // to make up, we round up its expiry by at most 1 millisecond. Extending the key life does not
    // break behavior because the tat_ns value will be used to check for throttling.
    const int64_t new_tat_ms =
        (new_tat_ns + kMilliSecondToNanoSecond - 1) / kMilliSecondToNanoSecond;
    if (res) {
      db_slice.AddExpire(op_args.db_cntx.db_index, res->it, new_tat_ms);
      res->it->second.SetInt(new_tat_ns);
    } else {
      PrimeValue pv;
      pv.SetInt(new_tat_ns);

      auto res = db_slice.AddNew(op_args.db_cntx, key, std::move(pv), new_tat_ms);
      if (!res) {
        return res.status();
      }
    }

    // Journal the resulting state so replay does not depend on the clock.
    if (op_args.shard->journal()) {
      // Finish mutation accounting before journaling, which may suspend.
      if (res)
        res->post_updater.Run();
      const string tat_str = absl::StrCat(new_tat_ns);
      const string at_str = absl::StrCat(new_tat_ms);
      RecordJournal(op_args, "SET", {key, tat_str, "PXAT", at_str});
    }
  }

  return array<int64_t, 5>{limited ? 1 : 0, limit, remaining, retry_after_ms, reset_after_ms};
}

struct GetResp {
  string_view value;  // Points into MGetResponse::storage or fallback.
  optional<cmn::BorrowedString> borrowed;
  unique_ptr<string> fallback;
  uint64_t mc_ver = 0;
  uint32_t mc_flag = 0;
  uint32_t ttl_sec = 0;
};

// Per shard MGET state, updated in place by every attempt of the shard callback. The callback is
// retried when an optimistic schedule is cancelled, tiered reads of a discarded attempt may still
// be in flight. They reference this struct, so it must outlive all of them. MGetGeneric waits for
// the reads of all attempts before destroying it.
struct alignas(64) MGetResponse {
  // Starts a new attempt for num_keys keys. Reads issued by previous attempts see the new attempt
  // and write nothing.
  void Reset(size_t num_keys) {
    ++seq_id;
    err = {};
    resp_arr.clear();
    resp_arr.resize(num_keys);
  }

  // Returns a buffer of at least size bytes, reusing the buffer of a previous attempt if it fits.
  char* Reserve(size_t size) {
    if (!storage || size > capacity) {
      storage = make_unique_for_overwrite<char[]>(size);
      capacity = size;
    }
    return storage.get();
  }

  std::unique_ptr<char[]> storage;  // GetResp::value points into it unless borrowed
  size_t capacity = 0;              // size of storage
  uint32_t seq_id = 0;              // bumped at the start of every attempt
  std::error_code err;              // tiered read error of the current attempt
  absl::InlinedVector<std::optional<GetResp>, 2> resp_arr;
};

template <typename Iter> using SearchKey = std::function<OpResult<Iter>(string_view)>;

// A find operation which can mutate, for commands which can write, eg GAT
using SearchMut = SearchKey<DbSlice::Iterator>;

// Const find operation, for read-only commands, eg MGet
using SearchConst = SearchKey<DbSlice::ConstIterator>;

template <typename Iter>
void CollectKeys(BlockingCounter wait_bc, MemcacheCmdFlags cmd_flags, const Transaction* t,
                 EngineShard* shard, SearchKey<Iter> find_op, MGetResponse* response) {
  ShardArgs keys = t->GetShardArgs(shard->shard_id());
  DCHECK(!keys.Empty());

  if constexpr (std::is_same_v<Iter, DbSlice::Iterator>) {
    const CommandId* cid = t->GetCId();
    DCHECK(!cid->IsReadOnly()) << "mutable iterator used with read-only command " << cid->name();
  }

  response->Reset(keys.Size());

  struct Item {
    Iter it;
    optional<cmn::BorrowedString> borrowed;
    bool disk_reply = false;
  };

  absl::InlinedVector<Item, 32> items(keys.Size());

  // First, fetch all iterators, borrow large values and count total size of the rest ahead.
  size_t total_size = 0;
  unsigned index = 0;

  for (string_view key : keys) {
    auto it_res = find_op(key);
    auto& dest = items[index++];
    if (!it_res)
      continue;

    dest.it = *it_res;
    const PrimeValue& pv = dest.it->second;
    dest.borrowed = TryBorrowString(pv);

    dest.disk_reply = pv.IsExternal() && CanBorrow(pv);
    if (!dest.borrowed && !dest.disk_reply)
      total_size += pv.Size();
  }

  VLOG_IF(1, total_size > 10000000) << "OpMGet: allocating " << total_size << " bytes";

  char* next = response->Reserve(total_size);
  bool fetch_mcflag = cmd_flags.return_flags;
  bool fetch_cas = cmd_flags.return_cas;
  const DbSlice& db_slice = t->GetDbSlice(shard->shard_id());

  for (size_t i = 0; i < items.size(); ++i) {
    auto it = items[i].it;
    if (it.is_done())
      continue;

    auto& resp = response->resp_arr[i].emplace();

    // Borrow, copy to buffer or trigger tiered read that will eventually write to buffer.
    const PrimeValue& value = it->second;
    size_t size = value.Size();
    if (items[i].borrowed) {
      resp.borrowed = std::move(items[i].borrowed);
    } else if (items[i].disk_reply) {
      wait_bc->Add(1);
      auto cb = [response, seq = response->seq_id, i, wait_bc](io::Result<DiskReply> v) mutable {
        // A retry can replace the entire response array while the read is pending.
        if (response->seq_id == seq) {
          auto& dest = *response->resp_arr[i];
          if (!v) {
            response->err = v.error();
          } else if (auto* pin = get_if<cmn::BorrowedString>(&*v)) {
            dest.borrowed = std::move(*pin);
          } else {
            dest.fallback = make_unique<string>(std::move(get<string>(*v)));
            dest.value = *dest.fallback;
          }
        }
        wait_bc->Dec();
      };
      ReadDiskReply(t->GetDbIndex(), it.key(), value, shard->tiered_storage(), std::move(cb));
    } else if (value.IsExternal()) {
      wait_bc->Add(1);
      // A read orphaned by a newer attempt writes nothing, `next` may point into a freed or reused
      // buffer. Read callbacks and attempts run on the shard thread, and the callback does not
      // suspend, so a new attempt can't start between the check and the write.
      auto cb = [response, cb_seq_id = response->seq_id, next,
                 wait_bc](const io::Result<string_view>& v) mutable {
        if (cb_seq_id == response->seq_id) {
          if (v.has_value())
            memcpy(next, v->data(), v->size());
          else
            response->err = v.error();
        }
        wait_bc->Dec();
      };
      ReadTiered(t->GetDbIndex(), it.key(), value, std::move(cb), shard->tiered_storage());
    } else {
      value.GetString(absl::MakeSpan(next, size));
    }

    if (!resp.borrowed && !items[i].disk_reply) {
      resp.value = string_view(next, size);
      next += size;
    }

    // Note - correct behavior is to return TTL before it was updated by GAT,
    // but this is complex to implement so we return the updated TTL.
    if (it->first.HasExpire() && cmd_flags.return_ttl) {
      int64_t expire_time_ms = it->first.GetExpireTime();
      int64_t ttl_ms = expire_time_ms - t->GetDbContext().time_now_ms;
      resp.ttl_sec = ttl_ms > 0 ? static_cast<uint32_t>((ttl_ms + 999) / 1000) : 0;
    }
    if (fetch_mcflag) {
      if (value.HasFlag()) {
        resp.mc_flag = db_slice.GetMCFlag(t->GetDbIndex(), it->first);
      }

      if (fetch_cas) {
        resp.mc_ver = it.GetVersion();
      }
    }
  }
}

// Extend key with value, either prepend or append. Return size of stored string
// after modification
OpResult<TResultOrT<size_t>> OpExtend(const OpArgs& op_args, std::string_view key,
                                      std::string_view value, bool prepend) {
  auto* shard = op_args.shard;
  auto it_res = op_args.GetDbSlice().AddOrFind(op_args.db_cntx, key, OBJ_STRING);
  RETURN_ON_BAD_STATUS(it_res);

  if (it_res->is_new) {
    it_res->it->second.SetString(value);
    return {it_res->it->second.Size()};
  }

  if (const PrimeValue& pv = it_res->it->second; pv.IsExternal()) {
    auto modf = [value = string{value}, prepend](std::string* v) {
      *v = prepend ? absl::StrCat(value, *v) : absl::StrCat(*v, value);
      return v->size();
    };
    return {ModifyTiered<size_t>(op_args.db_cntx.db_index, key, pv, std::move(modf),
                                 shard->tiered_storage())};
  } else {
    return {ExtendExisting(it_res->it, key, value, prepend)};
  }
}

// Helper for building replies for strings
struct GetReplies {
  GetReplies(CommandContext* cmd_cntx) : cmd_cntx{cmd_cntx} {
  }

  // Fetch the reply builder lazily only after were allowed to reply (after await)
  RedisReplyBuilder* rb() const {
    return static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  }

  template <typename T> void Send(OpResult<T>&& res) const {
    switch (res.status()) {
      case OpStatus::OK:
        return Send(std::move(res.value()));
      case OpStatus::WRONG_TYPE:
        return rb()->SendError(kWrongTypeErr);
      case OpStatus::IO_ERROR:
        return rb()->SendError(kTieredIoError);
      default:
        rb()->SendNull();
    }
  }

  template <typename T> void Send(optional<T>&& res) const {
    if (res.has_value())
      return Send(std::move(*res));
    return rb()->SendNull();
  }

  template <typename T> void Send(TResultOrT<T>&& res) const {
    if (holds_alternative<T>(res))
      return Send(get<T>(res));

    io::Result<T> iores = get<1>(std::move(res)).Get();
    if (iores.has_value())
      Send(*iores);
    else
      Send(iores.error().message());
  }

  void Send(StringResult&& res) const {
    if (holds_alternative<std::string>(res))
      return Send(get<std::string>(res));
    if (holds_alternative<cmn::BorrowedString>(res)) {
      // Move the BorrowedString into SendBulkStringBorrowed; the reply builder takes ownership
      // of the borrow (and associated pin) and parks the pin until all the writes complete.
      rb()->SendBulkStringBorrowed(std::move(get<cmn::BorrowedString>(res)));
      return;
    }
    if (auto* future = get_if<DiskReplyFuture>(&res)) {
      auto reply = future->Get();
      if (!reply)
        return rb()->SendError(kTieredIoError);
      if (auto* pin = get_if<cmn::BorrowedString>(&*reply))
        return rb()->SendBulkStringBorrowed(std::move(*pin));
      return Send(get<string>(*reply));
    }
    auto fut = get<TieredStorage::TResult<std::string>>(std::move(res));
    io::Result<std::string> iores = fut.Get();
    if (iores.has_value())
      Send(*iores);
    else
      Send(iores.error().message());
  }

  void Send(size_t val) const {
    rb()->SendLong(val);
  }

  // TODO: to remove.
  void Send(string_view str) const {
    LOG(FATAL) << "SHOULD NOT SEND STRINGVIEW DIRECTLY";
    rb()->SendBulkString(str);
  }

  void Send(const std::string& str) const {
    rb()->SendBulkString(str);
  }

  CommandContext* cmd_cntx;
};

cmd::CmdR ExtendGeneric(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto [key, value] = parser.Next<string_view, string_view>();
  bool prepend = cmd_cntx->cid()->name().starts_with('P');

  VLOG(2) << "ExtendGeneric(" << key << ", " << value << ")";

  if (cmd_cntx->mc_command() == nullptr) {
    auto cb = [&](Transaction* t, EngineShard* shard) {
      return OpExtend(t->GetOpArgs(shard), key, value, prepend);
    };

    GetReplies{cmd_cntx}.Send(co_await cmd::SingleHopT(cb));
  } else {
    // Memcached skips if key is missing
    auto cb = [&](Transaction* t, EngineShard* shard) {
      return ExtendOrSkip(t->GetOpArgs(shard), key, value, prepend);
    };

    OpResult<bool> result = co_await cmd::SingleHopT(cb);
    MCRender render(cmd_cntx->mc_command()->cmd_flags);
    if (result) {
      cmd_cntx->rb()->SendSimpleString(render.RenderStored(result.value()));
    } else {
      cmd_cntx->rb()->SendError(result.status());
    }
  }

  co_return std::nullopt;
}

cmd::CmdR IncrByGeneric(CommandContext* cmd_cntx, string_view key, int64_t val) {
  bool skip_on_missing = (cmd_cntx->mc_command() != nullptr);

  auto cb = [&](Transaction* t, EngineShard* shard) {
    OpResult<int64_t> res = OpIncrBy(t->GetOpArgs(shard), key, val, skip_on_missing);
    return res;
  };
  auto result = co_await cmd::SingleHopT(cb);

  auto* rb = cmd_cntx->rb();
  switch (result.status()) {
    case OpStatus::OK:
      rb->SendLong(result.value());
      break;
    case OpStatus::INVALID_VALUE:
      rb->SendError(kInvalidIntErr);
      break;
    case OpStatus::OUT_OF_RANGE:
      rb->SendError(kIncrOverflow);
      break;
    case OpStatus::KEY_NOTFOUND:  // Relevant only for MC
      rb->SendSimpleString(MCRender{cmd_cntx->mc_command()->cmd_flags}.RenderNotFound());
      break;
    default:
      rb->SendError(result.status());
      break;
  }
  co_return std::nullopt;
}

struct GetAndTouchParams {
  const Transaction* t;
  EngineShard* shard;
  const DbSlice::ExpireParams& expire_params;
  const string_view key;
};

OpResult<DbSlice::Iterator> FindKeyAndSetExpiry(const GetAndTouchParams& params) {
  const DbContext& ctx = params.t->GetDbContext();
  DbSlice& db_slice = params.t->GetDbSlice(params.shard->shard_id());
  auto find_res = db_slice.FindMutable(ctx, params.key, OBJ_STRING);
  if (!IsValid(find_res->it)) {
    return OpStatus::KEY_NOTFOUND;
  }

  find_res->post_updater.Run();

  auto update = db_slice.UpdateExpire(ctx, find_res->it, params.expire_params);
  if (!update.ok()) {
    return update.status();
  }

  const int64_t value = update.value();
  const bool expired = value == -1;
  if (params.shard->journal()) {
    const OpArgs& op_args = params.t->GetOpArgs(params.shard);
    if (expired) {
      RecordJournal(op_args, "DEL"sv, ArgSlice{(params.key)});
    } else if (params.expire_params.persist) {
      // GAT 0 removes the expiry; PEXPIREAT with the returned 0 would delete the replica's key.
      RecordJournal(op_args, "PERSIST"sv, ArgSlice{(params.key)});
    } else {
      RecordJournal(op_args, "PEXPIREAT"sv, ArgSlice{(params.key), (absl::StrCat(value))});
    }
  }

  if (expired) {
    db_slice.SendExpiredKeyEvent(ctx, params.key);
    return OpStatus::KEY_NOTFOUND;
  }
  return find_res->it;
}

void OpMGet(BlockingCounter wait_bc, MemcacheCmdFlags cmd_flags, const Transaction* t,
            EngineShard* shard, const DbSlice::ExpireParams* gat_params, MGetResponse* response) {
  if (gat_params) {
    SearchMut find_op = [&](string_view key) {
      return FindKeyAndSetExpiry(GetAndTouchParams{
          .t = t,
          .shard = shard,
          .expire_params = *gat_params,
          .key = key,
      });
    };
    CollectKeys(std::move(wait_bc), cmd_flags, t, shard, std::move(find_op), response);
    return;
  }

  SearchConst find_op = [&](string_view key) {
    const DbSlice& db_slice = t->GetDbSlice(shard->shard_id());
    return db_slice.FindReadOnly(t->GetDbContext(), key, OBJ_STRING);
  };
  CollectKeys(std::move(wait_bc), cmd_flags, t, shard, std::move(find_op), response);
}

OpStatus SetCmd::Set(const SetParams& params, string_view key, string_view value) {
  auto& db_slice = op_args_.GetDbSlice();

  DCHECK(db_slice.IsDbValid(op_args_.db_cntx.db_index));
  VLOG(2) << "Set " << key << "(" << db_slice.shard_id() << ") ";

  // Replicas and replay store a passed deadline instead, and keep the key until the logged DEL.
  const bool expired = params.expire_in_past && db_slice.AllowExpiredDeletions();

  if (params.IsConditionalSet()) {
    auto find_res = db_slice.FindMutable(op_args_.db_cntx, key);
    if (auto status = CachePrevIfNeeded(params, find_res.it); status != OpStatus::OK)
      return status;

    if (params.flags & SET_IF_EXISTS) {
      if (IsValid(find_res.it)) {
        if (expired)
          return DeleteExpiredKey(key, &find_res);
        return SetExisting(params, value, &find_res);
      } else {
        return OpStatus::SKIPPED;
      }
    } else {
      DCHECK(params.flags & SET_IF_NOTEXIST) << params.flags;
      if (IsValid(find_res.it)) {
        return OpStatus::SKIPPED;
      }
      // The new value would already be expired: nothing to create.
      if (expired)
        return OpStatus::OK;
      // else AddNew() is called below
    }
  } else if (expired) {
    // Unconditional set with an elapsed expiration: delete the existing key instead of storing.
    auto find_res = db_slice.FindMutable(op_args_.db_cntx, key);
    if (auto status = CachePrevIfNeeded(params, find_res.it); status != OpStatus::OK)
      return status;
    if (!IsValid(find_res.it))
      return OpStatus::OK;
    return DeleteExpiredKey(key, &find_res);
  }

  // Enable journal omits for this operation
  op_args_.db_cntx.is_omittable_operation = true;

  // We can use std::nullopt here because SET command can change the key type to string
  auto op_res = db_slice.AddOrFind(op_args_.db_cntx, key, std::nullopt);
  RETURN_ON_BAD_STATUS(op_res);
  skip_journal_ = op_res->omitted_journal;

  if (!op_res->is_new) {
    if (auto status = CachePrevIfNeeded(params, op_res->it); status != OpStatus::OK)
      return status;

    return SetExisting(params, value, &(*op_res));
  }

  AddNew(params, *op_res, key, value);
  return OpStatus::OK;
}

OpStatus SetCmd::SetExisting(const SetParams& params, string_view value,
                             DbSlice::ItAndUpdater* it_upd) {
  DCHECK_EQ(params.flags & SET_IF_NOTEXIST, 0);

  PrimeKey& key = it_upd->it->first;
  PrimeValue& prime_value = it_upd->it->second;
  EngineShard* shard = op_args_.shard;

  auto& db_slice = op_args_.GetDbSlice();
  uint64_t at_ms = params.expire_at_ms;

  if (!(params.flags & SET_KEEP_EXPIRE)) {
    if (at_ms) {
      db_slice.AddExpire(op_args_.db_cntx.db_index, it_upd->it, at_ms);
    } else {
      db_slice.RemoveExpire(op_args_.db_cntx.db_index, it_upd->it);
    }
  }

  if (params.flags & SET_STICK) {
    key.SetSticky(true);
  }

  bool has_expire = key.HasExpire();
  const bool was_stream = prime_value.ObjType() == OBJ_STREAM;

  it_upd->post_updater.ReduceHeapUsage();

  // Update flags
  // TODO: avoid calling SetMCFlag if flags are not changed
  prime_value.SetFlag(params.memcache_flags != 0);
  db_slice.SetMCFlag(op_args_.db_cntx.db_index, key, params.memcache_flags);

  db_slice.PrepareOverwrite(op_args_.db_cntx, it_upd->it.key(), &prime_value);

  // overwrite existing entry.
  prime_value.SetString(value);

  if (was_stream) {
    if (auto* bc = op_args_.db_cntx.ns->GetBlockingController(shard->shard_id()); bc) {
      bc->Awaken(op_args_.db_cntx.db_index, it_upd->it.key());
    }
  }

  DCHECK_EQ(has_expire, key.HasExpire());

  PostEdit(params, it_upd->it.key(), value, &key, &prime_value, it_upd->post_updater);
  return OpStatus::OK;
}

void SetCmd::AddNew(const SetParams& params, DbSlice::ItAndUpdater& it_upd, std::string_view key,
                    std::string_view value) {
  auto& db_slice = op_args_.GetDbSlice();
  const auto& it = it_upd.it;
  it->second = PrimeValue{value};

  if (params.expire_at_ms) {
    db_slice.AddExpire(op_args_.db_cntx.db_index, it, params.expire_at_ms);
  }

  if (params.memcache_flags) {
    it->second.SetFlag(true);
    db_slice.SetMCFlag(op_args_.db_cntx.db_index, it->first, params.memcache_flags);
  }

  if (params.flags & SET_STICK) {
    it->first.SetSticky(true);
  }

  PostEdit(params, key, value, &it->first, &it->second, it_upd.post_updater);
}

void SetCmd::PostEdit(const SetParams& params, std::string_view key, std::string_view value,
                      PrimeKey* pk, PrimeValue* pv, DbSlice::AutoUpdater& post_updater) {
  // Finish accounting (adding/subtracting size) before RecordJournal, which might suspend.
  // If it suspends then StashPrimeValue might finish first and add -ve size resulting in
  // miscalculation.
  post_updater.Run();
  EngineShard* shard = op_args_.shard;

  // Currently we always try to offload, but Stash may ignore it, if disk I/O is overloaded.
  // If we are beyond the offloading threshold, StashPrimeValue may populate a backpressure future
  // via the provided out-parameter.
  if (auto* ts = shard->tiered_storage(); ts) {
    pv->SetTieringHint(params.tiering_hint);
    StashPrimeValue(op_args_.db_cntx.db_index, key, *pk, pv, ts, params.backpressure);
  }

  if (explicit_journal_ && op_args_.shard->journal()) {
    // A skipped journal write is not added to the journal ring buffer, so it goes unnoticed for
    // partial sync. To fix that, we clear the ring buffer, so partial sync is no longer possible.
    // TODO: Record journal, but only into ring buffer.
    if (skip_journal_)
      journal::ClearBuffer();
    else
      RecordJournal(params, key, value);
  }
}

void SetCmd::RecordJournal(const SetParams& params, string_view key, string_view value) {
  absl::InlinedVector<string_view, 7> cmds({key, value});

  std::string exp_str;
  if (params.flags & SET_EXPIRE_AFTER_MS) {
    exp_str = absl::StrCat(params.expire_at_ms);
    cmds.insert(cmds.end(), {"PXAT", exp_str});
  } else if (params.flags & SET_KEEP_EXPIRE) {
    cmds.push_back("KEEPTTL");
  }

  if (params.flags & SET_STICK) {
    cmds.push_back("STICK");
  }
  std::string mc_flags;
  if (params.memcache_flags) {
    mc_flags = absl::StrCat(params.memcache_flags);
    cmds.insert(cmds.end(), {"_MCFLAGS", mc_flags});
  }

  // Skip NX/XX because SET operation was executed.
  // Skip GET, because its not important on replica.
  // TH is a local placement hint, not part of the replicated data.

  dfly::RecordJournal(op_args_, "SET", ArgSlice{cmds});
}

OpStatus SetCmd::DeleteExpiredKey(string_view key, DbSlice::ItAndUpdater* it_upd) {
  auto& db_slice = op_args_.GetDbSlice();
  it_upd->post_updater.Run();  // finalize memory accounting before the delete

  DbSlice::ExpireParams past{TimeUnit::MSEC, -1, op_args_.db_cntx.time_now_ms, /*cap=*/true};
  auto res = db_slice.UpdateExpire(op_args_.db_cntx, it_upd->it, past);
  RETURN_ON_BAD_STATUS(res);
  DCHECK_EQ(*res, -1);

  // SET is NO_AUTOJOURNAL: journal the delete explicitly or the replica keeps the key forever.
  if (op_args_.shard->journal()) {
    dfly::RecordJournal(op_args_, "DEL"sv, ArgSlice{key});
  }
  db_slice.SendExpiredKeyEvent(op_args_.db_cntx, key);
  return OpStatus::OK;
}

OpStatus SetCmd::CachePrevIfNeeded(const SetCmd::SetParams& params, DbSlice::Iterator it) {
  if (!params.prev_val || !IsValid(it))
    return OpStatus::OK;
  if (it->second.ObjType() != OBJ_STRING)
    return OpStatus::WRONG_TYPE;

  *params.prev_val =
      ReadString(op_args_.db_cntx.db_index, it.key(), it->second, EngineShard::tlocal());
  return OpStatus::OK;
}

struct SetOpts {
  ExpiryOption expiry;
  uint16_t flags = SetCmd::SET_ALWAYS;
  TieringHint tiering_hint = TieringHint::kDefault;
  uint32_t memcache_flags = 0;
};

std::variant<SetCmd::SetParams, facade::ErrorReply> ParseSetParams(CmdArgParser parser,
                                                                   const CommandContext* cmd_cntx) {
  static constexpr auto kGrammar = Compile(Options(
      Into(&SetOpts::expiry, ExpiryOneOf()),
      Flags(&SetOpts::flags, "GET", SetCmd::SET_GET, "STICK", SetCmd::SET_STICK, "KEEPTTL",
            SetCmd::SET_KEEP_EXPIRE, "XX", SetCmd::SET_IF_EXISTS, "NX", SetCmd::SET_IF_NOTEXIST),
      OneOf("", Choice("TH", &SetOpts::tiering_hint, "COLD", TieringHint::kCold, "COOL",
                       TieringHint::kCool)),
      Field("_MCFLAGS", &SetOpts::memcache_flags)));

  SetOpts opts;
  opts.memcache_flags = cmd_cntx->mc_command() ? cmd_cntx->mc_command()->flags : 0;
  kGrammar.Apply(&parser, &opts);
  if (!parser.Finalize())
    return parser.TakeError().MakeReply();

  SetCmd::SetParams sparams;
  sparams.flags = opts.flags;
  sparams.tiering_hint = opts.tiering_hint;
  sparams.memcache_flags = opts.memcache_flags;

  optional<DbSlice::ExpireParams> expiry;
  // The transaction time, the clock the command runs at.
  const uint64_t now_ms = cmd_cntx->tx()->GetDbContext().time_now_ms;
  if (opts.expiry.value) {
    if (*opts.expiry.value <= 0)
      return facade::ErrorReply{InvalidExpireTime("set")};
    expiry.emplace(opts.expiry.type, *opts.expiry.value, now_ms);
  }

  if (auto* mc = cmd_cntx->mc_command()) {
    using MP = facade::MemcacheParser;
    if (mc->type == MP::ADD)
      sparams.flags |= SetCmd::SET_IF_NOTEXIST;
    else if (mc->type == MP::REPLACE)
      sparams.flags |= SetCmd::SET_IF_EXISTS;

    if (mc->expire_ts > 0)
      expiry.emplace(TimeUnit::SEC, mc->expire_ts);  // absolute unix seconds
  }

  if (expiry) {
    sparams.flags |= SetCmd::SET_EXPIRE_AFTER_MS;
    // The cap keeps negative rel_ms and the overflow marker intact, so one call suffices.
    auto [rel_ms, abs_ms] = expiry->Calculate(now_ms, true);
    if (abs_ms < 0)
      return facade::ErrorReply{InvalidExpireTime("set")};
    sparams.expire_in_past = rel_ms <= 0;
    sparams.expire_at_ms = abs_ms;
  }

  auto has_mask = [&](uint16_t m) { return (sparams.flags & m) == m; };
  if (has_mask(SetCmd::SET_IF_EXISTS | SetCmd::SET_IF_NOTEXIST) ||
      has_mask(SetCmd::SET_KEEP_EXPIRE | SetCmd::SET_EXPIRE_AFTER_MS)) {
    return facade::ErrorReply{kSyntaxErr};
  }

  return sparams;
}

cmd::CmdR CmdSet(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto [key, value] = parser.Next<string_view, string_view>();
  auto params_result = ParseSetParams(parser, cmd_cntx);

  if (holds_alternative<facade::ErrorReply>(params_result))
    co_return get<facade::ErrorReply>(params_result);

  auto& sparams = get<SetCmd::SetParams>(params_result);

  optional<StringResult> prev;
  if (sparams.flags & SetCmd::SET_GET)
    sparams.prev_val = &prev;

  optional<util::fb2::Future<bool>> backpressure;
  sparams.backpressure = &backpressure;

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return SetCmd(t->GetOpArgs(shard), true).Set(sparams, key, value);
  };

  OpStatus result = co_await cmd::SingleHop(cb);
  auto* rb = cmd_cntx->rb();

  switch (result) {
    case OpStatus::WRONG_TYPE:
      rb->SendError(kWrongTypeErr);  // TODO(vlad): use co_return after await?
      co_return std::nullopt;
    case OpStatus::OUT_OF_MEMORY:
      rb->SendError(kOutOfMemory);
      co_return std::nullopt;
    default:
      break;
  };

  // If backpressure was provided, wait with reasonable limit (to avoid client deadlocking).
  if (backpressure) {
    std::move(backpressure)->GetFor(5ms);
  }

  if (sparams.flags & SetCmd::SET_GET) {
    GetReplies{cmd_cntx}.Send(std::move(prev));
    co_return std::nullopt;
  }

  if (cmd_cntx->mc_command() != nullptr) {
    MCRender render(cmd_cntx->mc_command()->cmd_flags);
    rb->SendSimpleString(render.RenderStored(result == OpStatus::OK));
  } else if (result == OpStatus::OK) {
    rb->SendOk();
  } else {
    static_cast<RedisReplyBuilder*>(rb)->SendNull();
  }

  co_return std::nullopt;
}

/// (P)SETEX key seconds (milliseconds) value
cmd::CmdR CmdSetExGeneric(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view cmd_name = cmd_cntx->cid()->name();
  auto [key, exp_int, value] = parser.Next<string_view, int64_t, string_view>();
  if (exp_int < 1)
    parser.ReportCustom(InvalidExpireTime(cmd_name));

  if (auto err = parser.TakeError(); err)
    co_return err.MakeReply();

  const ExpT type = cmd_name.front() == 'P' ? ExpT::PX : ExpT::EX;
  const uint64_t now_ms = cmd_cntx->tx()->GetDbContext().time_now_ms;
  DbSlice::ExpireParams expiry{type, exp_int, now_ms};

  auto [_, abs_ms] = expiry.Calculate(now_ms, false);
  if (abs_ms < 0)
    co_return facade::ErrorReply{InvalidExpireTime("set")};

  SetCmd::SetParams sparams;
  sparams.flags |= SetCmd::SET_EXPIRE_AFTER_MS;
  sparams.expire_at_ms = expiry.Calculate(now_ms, true).second;

  bool explicit_journal = cmd_cntx->cid()->opt_mask() & CO::NO_AUTOJOURNAL;
  auto cb = [&](Transaction* t, EngineShard* shard) {
    return SetCmd(t->GetOpArgs(shard), explicit_journal).Set(sparams, key, value);
  };

  OpStatus status = co_await cmd::SingleHop(cb);
  cmd_cntx->rb()->SendError(status);
  co_return std::nullopt;
}

cmd::CmdR CmdSetNx(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto [key, value] = parser.Next<string_view, string_view>();

  SetCmd::SetParams sparams;
  sparams.flags |= SetCmd::SET_IF_NOTEXIST;
  if (cmd_cntx->mc_command())
    sparams.memcache_flags = cmd_cntx->mc_command()->flags;

  bool explicit_journal = cmd_cntx->cid()->opt_mask() & CO::NO_AUTOJOURNAL;
  auto cb = [&](Transaction* t, EngineShard* shard) {
    return SetCmd(t->GetOpArgs(shard), explicit_journal).Set(sparams, key, value);
  };

  OpStatus status = co_await cmd::SingleHop(cb);
  switch (status) {
    case OpStatus::OK:
      cmd_cntx->rb()->SendLong(1);  // Successfully set the value
      break;
    case OpStatus::OUT_OF_MEMORY:
      cmd_cntx->rb()->SendError(kOutOfMemory);
      break;
    case OpStatus::SKIPPED:
      cmd_cntx->rb()->SendLong(0);  // Existed, zero updates performed
      break;
    default:
      LOG(FATAL) << "Invalid result";
  }
  co_return std::nullopt;
}

cmd::CmdR CmdGet(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto cb = [key = parser.Next()](Transaction* tx, EngineShard* es) -> OpResult<StringResult> {
    auto it_res = tx->GetDbSlice(es->shard_id()).FindReadOnly(tx->GetDbContext(), key, OBJ_STRING);
    if (!it_res.ok())
      return it_res.status();

    return BorrowStringOrRead(tx->GetDbIndex(), key, (*it_res)->second, es);
  };

  GetReplies{cmd_cntx}.Send(co_await cmd::SingleHopT(cb));
  co_return std::nullopt;
}

cmd::CmdR CmdGetDel(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto cb = [key = parser.Next()](Transaction* tx, EngineShard* es) -> OpResult<StringResult> {
    auto& db_slice = tx->GetDbSlice(es->shard_id());
    auto it_res = db_slice.FindMutable(tx->GetDbContext(), key, OBJ_STRING);
    if (!it_res.ok())
      return it_res.status();

    auto value = ReadString(tx->GetDbIndex(), key, it_res->it->second, es);
    db_slice.DelMutable(tx->GetDbContext(), std::move(*it_res));
    return value;
  };

  GetReplies{cmd_cntx}.Send(co_await cmd::SingleHopT(cb));
  co_return std::nullopt;
}

void CmdDigest(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  auto cb = [&key](Transaction* tx, EngineShard* es) -> OpResult<string> {
    auto it_res = tx->GetDbSlice(es->shard_id()).FindReadOnly(tx->GetDbContext(), key, OBJ_STRING);
    if (!it_res.ok()) {
      return it_res.status();
    }

    auto value = ReadStringValue(tx->GetDbIndex(), key, (*it_res)->second, es->tiered_storage());
    RETURN_ON_BAD_STATUS(value);

    // Compute XXH3 hash and return as 16-char hex string
    return XXH3_Digest(*value);
  };

  OpResult<string> result = cmd_cntx->tx()->ScheduleSingleHopT(cb);
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  if (result) {
    rb->SendBulkString(*result);
  } else if (result.status() == OpStatus::KEY_NOTFOUND) {
    rb->SendNull();
  } else {
    cmd_cntx->SendError(result.status());
  }
}

cmd::CmdR CmdGetSet(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto [key, value] = parser.Next<string_view, string_view>();

  optional<StringResult> prev;
  SetCmd::SetParams sparams{.prev_val = &prev};

  bool explicit_journal = cmd_cntx->cid()->opt_mask() & CO::NO_AUTOJOURNAL;
  auto cb = [&](Transaction* t, EngineShard* shard) {
    return SetCmd(t->GetOpArgs(shard), explicit_journal).Set(sparams, key, value);
  };

  OpStatus status = co_await cmd::SingleHop(cb);
  if (status != OpStatus::OK) {
    cmd_cntx->rb()->SendError(status);
  } else {
    GetReplies{cmd_cntx}.Send(std::move(prev));
  }
  co_return std::nullopt;
}

cmd::CmdR CmdGetEx(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();

  static constexpr char kGetExExpiryErr[] = "invalid expire time in 'getex' command";
  using ExpiryValue = Validated<int64_t, ClosedRange<int64_t{1}, INT64_MAX, kGetExExpiryErr>>;
  static constexpr auto kGrammar = Compile(Options(ExpiryOrPersist<ExpiryValue>()));
  auto opts = kGrammar.Apply(&parser);

  if (!parser.Finalize()) {
    co_return parser.TakeError().MakeReply();
  }

  auto cb = [&](Transaction* t, EngineShard* shard) -> OpResult<StringResult> {
    auto op_args = t->GetOpArgs(shard);

    DbSlice::ExpireParams exp_params;
    if (opts.expiry.value) {
      exp_params =
          DbSlice::ExpireParams{opts.expiry.type, *opts.expiry.value, op_args.db_cntx.time_now_ms};
    }
    exp_params.persist = opts.persist;

    auto it_res = op_args.GetDbSlice().FindMutable(op_args.db_cntx, key, OBJ_STRING);
    if (!it_res)
      return it_res.status();

    StringResult value = ReadString(t->GetDbIndex(), key, it_res->it->second, shard);

    int64_t expire_at_ms = 0;
    if (exp_params.IsDefined()) {
      it_res->post_updater.Run();  // Run manually before possible delete due to negative expire
      auto expire_res = op_args.GetDbSlice().UpdateExpire(op_args.db_cntx, it_res->it, exp_params);
      RETURN_ON_BAD_STATUS(expire_res);
      expire_at_ms = *expire_res;
    }

    const bool key_expired = expire_at_ms == -1;

    // Replicate GETEX as DEL (already-past expiration), PEXPIREAT or PERSIST.
    if (shard->journal() && exp_params.IsDefined()) {
      if (exp_params.persist) {
        RecordJournal(op_args, "PERSIST", {key});
      } else if (key_expired) {
        RecordJournal(op_args, "DEL", {key});
      } else {
        auto abs_time_str = absl::StrCat(expire_at_ms);
        RecordJournal(op_args, "PEXPIREAT", {key, abs_time_str});
      }
    }

    if (key_expired) {
      op_args.GetDbSlice().SendExpiredKeyEvent(op_args.db_cntx, key);
    }

    return value;
  };

  auto result = co_await cmd::SingleHopT(cb);
  if (result.status() == OpStatus::OUT_OF_RANGE)
    co_return facade::ErrorReply{kGetExExpiryErr};

  GetReplies{cmd_cntx}.Send(std::move(result));
  co_return std::nullopt;
}

cmd::CmdR CmdIncr(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  int64_t delta = 1;
  if (auto* mc = cmd_cntx->mc_command()) {
    if (mc->delta > static_cast<uint64_t>(INT64_MAX)) {
      cmd_cntx->SendError(kInvalidIntErr);
      return cmd::kAborted;
    }
    delta = static_cast<int64_t>(mc->delta);
  }
  return IncrByGeneric(cmd_cntx, key, delta);
}

cmd::CmdR CmdIncrBy(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto [key, val] = parser.Next<string_view, int64_t>();
  if (auto err = parser.TakeError(); err) {
    cmd_cntx->SendError(err.MakeReply());
    return cmd::kAborted;
  }
  return IncrByGeneric(cmd_cntx, key, val);
}

cmd::CmdR CmdIncrByFloat(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto [key, incr_arg] = parser.Next<string_view, string_view>();
  if (auto err = parser.TakeError(); err)
    co_return err.MakeReply();

  long double incr = 0;
  if (!ParseLongDouble(incr_arg, &incr))
    co_return facade::ErrorReply{kInvalidFloatErr};
  if (isinf(incr))
    co_return facade::ErrorReply{kNanOrInfDuringIncr};

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpIncrFloat(t->GetOpArgs(shard), key, incr);
  };

  OpResult<string> result = co_await cmd::SingleHopT(cb);
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  if (result)
    rb->SendBulkString(*result);
  else
    rb->SendError(result.status());
  co_return std::nullopt;
}

cmd::CmdR CmdDecr(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  int64_t delta = 1;
  if (auto* mc = cmd_cntx->mc_command()) {
    if (mc->delta > static_cast<uint64_t>(INT64_MAX)) {
      cmd_cntx->SendError(kInvalidIntErr);
      return cmd::kAborted;
    }
    delta = static_cast<int64_t>(mc->delta);
  }
  return IncrByGeneric(cmd_cntx, key, -delta);
}

cmd::CmdR CmdDecrBy(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto [key, val] = parser.Next<string_view, Validated<int64_t, NotEq<INT64_MIN, kIncrOverflow>>>();
  if (auto err = parser.TakeError(); err) {
    cmd_cntx->SendError(err.MakeReply());
    return cmd::kAborted;
  }

  return IncrByGeneric(cmd_cntx, key, -val);
}

cmd::CmdR MGetGeneric(CommandContext* cmd_cntx, std::optional<DbSlice::ExpireParams> gat_params) {
  const auto& tail_args = cmd_cntx->tail_args();
  DCHECK_GE(tail_args.size(), 1U);

  MemcacheCmdFlags cmd_flags;
  const bool is_mc = cmd_cntx->mc_command() != nullptr;

  if (is_mc) {
    cmd_flags = cmd_cntx->mc_command()->cmd_flags;
  }

  unique_ptr<MGetResponse[]> mget_resp(new MGetResponse[shard_set->size()]);

  size_t arg_len = tail_args.size();
  // Keep responses in place for async completions. Every retry refreshes the pointers.
  auto mget_results = make_unique<GetResp*[]>(arg_len);

  BlockingCounter tiering_bc{0};  // Count of pending tiered reads of all attempts

  auto gat_ptr = gat_params ? &*gat_params : nullptr;
  auto cb = [&](Transaction* t, EngineShard* shard) {
    ShardId sid = shard->shard_id();
    MGetResponse& resp = mget_resp[sid];
    OpMGet(tiering_bc, cmd_flags, t, shard, gat_ptr, &resp);

    // Reorder shard resuls based on key indices in commands
    ShardArgs shard_args = t->GetShardArgs(sid);
    unsigned src_indx = 0;
    // if the callback is rerun, results of the previous run must be overwritten, they point into
    // its storage.
    for (auto it = shard_args.begin(); it != shard_args.end(); ++it, ++src_indx) {
      DCHECK_LT(it.index(), arg_len);
      auto& item = resp.resp_arr[src_indx];
      mget_results[it.index()] = item ? &*item : nullptr;
    }
    return OpStatus::OK;
  };

  co_await cmd::SingleHop(cb);

  // Wait for the tiered reads of all attempts, orphaned ones included: they reference mget_resp.
  tiering_bc->Wait();
  for (ShardId sid = 0; sid < shard_set->size(); ++sid) {
    if (const auto& err = mget_resp[sid].err; err) {
      cmd_cntx->rb()->SendError(err.message());
      co_return std::nullopt;
    }
  }

  SinkReplyBuilder::ReplyScope scope{cmd_cntx->rb()};
  if (cmd_cntx->mc_command()) {
    auto* mc_builder = static_cast<MCReplyBuilder*>(cmd_cntx->rb());
    facade::MCRender mc_render{cmd_cntx->mc_command()->cmd_flags};
    for (size_t i = 0; i < arg_len; ++i) {
      const auto& entry = mget_results[i];
      if (entry && entry->borrowed) {
        mc_builder->SendValue(cmd_flags, cmd_cntx->at(i), *entry->borrowed, 0, entry->mc_flag,
                              entry->ttl_sec);
      } else if (entry) {
        mc_builder->SendValue(cmd_cntx->mc_command()->cmd_flags, cmd_cntx->at(i), entry->value, 0,
                              entry->mc_flag, entry->ttl_sec);
      } else {
        mc_builder->SendSimpleString(mc_render.RenderMiss());
      }
    }
    mc_builder->SendSimpleString(mc_render.RenderGetEnd());
  } else {
    auto* redis_builder = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
    redis_builder->StartArray(arg_len);
    for (size_t i = 0; i < arg_len; ++i) {
      auto& entry = mget_results[i];
      if (!entry) {
        redis_builder->SendNull();
      } else if (entry->borrowed) {
        redis_builder->SendBulkStringBorrowed(std::move(*entry->borrowed));
      } else {
        redis_builder->SendBulkString(entry->value);
      }
    }
  }
  co_return std::nullopt;
}

cmd::CmdR CmdMGet(CmdArgParser parser, CommandContext* cmd_cntx) {
  return MGetGeneric(cmd_cntx, std::nullopt);
}

// Implements the memcache GAT command. The expected input is
// GAT key [keys...]
// The expiry argument is stored in mc_command()->expire_ts
cmd::CmdR CmdGAT(CmdArgParser parser, CommandContext* cmd_cntx) {
  if (!cmd_cntx->mc_command()) {
    cmd_cntx->SendError("GAT is a memcache-only command");
    return cmd::kAborted;
  }
  int64_t expire_ts = cmd_cntx->mc_command()->expire_ts;
  DbSlice::ExpireParams expire_params{TimeUnit::SEC, expire_ts};
  expire_params.persist = expire_ts == 0;
  return MGetGeneric(cmd_cntx, expire_params);
}

void CmdMSet(CmdArgParser parser, CommandContext* cmd_cntx) {
  if (VLOG_IS_ON(2)) {
    const facade::ParsedArgs& args = cmd_cntx->tail_args();
    string str;
    for (size_t i = 1; i < args.size(); ++i) {
      absl::StrAppend(&str, " ", args[i]);
    }
    LOG(INFO) << "MSET/" << cmd_cntx->tx()->GetUniqueShardCnt() << str;
  }

  AggregateStatus result;
  auto cb = [&](Transaction* t, EngineShard* shard) {
    ShardArgs args = t->GetShardArgs(shard->shard_id());
    if (auto status = OpMSet(t->GetOpArgs(shard), args); status != OpStatus::OK)
      result = status;
    return OpStatus::OK;
  };

  if (auto status = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb)); status != OpStatus::OK)
    result = status;

  if (*result == OpStatus::OK) {
    cmd_cntx->SendOk();
  } else {
    cmd_cntx->SendError(*result);
  }
}

// MSETEX numkeys key value [key value ...] [EX seconds|PX milliseconds|EXAT timestamp|PXAT
// timestamp|KEEPTTL]
void CmdMSetEx(CmdArgParser parser, CommandContext* cmnd_cntx) {
  // Parse numkeys
  auto numkeys = parser.Next<int64_t>();
  if (parser.TakeError() || numkeys <= 0) {
    return cmnd_cntx->SendError(kInvalidIntErr);
  }

  // Skip key-value pairs (numkeys * 2 arguments). Guard against overflow.
  if (numkeys > (int64_t)(SIZE_MAX / 2)) {
    return cmnd_cntx->SendError(kSyntaxErr);
  }
  size_t kv_count = static_cast<size_t>(numkeys) * 2;
  if (!parser.HasAtLeast(kv_count)) {
    return cmnd_cntx->SendError(kSyntaxErr);
  }
  parser.Skip(kv_count);

  SetCmd::SetParams sparams;

  // Parse optional arguments after key-value pairs
  while (parser.HasNext()) {
    if (parser.Check("NX") || parser.Check("XX")) {
      return cmnd_cntx->SendError("unsupported option");
    }

    if (parser.Check("KEEPTTL")) {
      if (sparams.flags & (SetCmd::SET_EXPIRE_AFTER_MS | SetCmd::SET_KEEP_EXPIRE)) {
        return cmnd_cntx->SendError(kSyntaxErr);
      }
      sparams.flags |= SetCmd::SET_KEEP_EXPIRE;
      continue;
    }

    bool is_ms = false;
    bool is_absolute = false;

    if (parser.Check("PX")) {
      is_ms = true;
    } else if (parser.Check("PXAT")) {
      is_ms = true;
      is_absolute = true;
    } else if (parser.Check("EXAT")) {
      is_absolute = true;
    } else if (!parser.Check("EX")) {
      return cmnd_cntx->SendError(kSyntaxErr);
    }

    // We matched one of EX/PX/EXAT/PXAT
    if (sparams.flags & (SetCmd::SET_EXPIRE_AFTER_MS | SetCmd::SET_KEEP_EXPIRE)) {
      return cmnd_cntx->SendError(kSyntaxErr);
    }

    if (!parser.HasNext()) {
      return cmnd_cntx->SendError(kSyntaxErr);
    }

    int64_t int_val = parser.Next<int64_t>();
    if (auto err = parser.TakeError(); err || int_val <= 0) {
      return cmnd_cntx->SendError(InvalidExpireTime("msetex"));
    }

    const uint64_t now_ms = cmnd_cntx->tx()->GetDbContext().time_now_ms;
    auto expire_at_ms = ParseExpireTime(int_val, is_ms, is_absolute, now_ms);
    if (!expire_at_ms) {
      return cmnd_cntx->SendError(InvalidExpireTime("msetex"));
    }

    sparams.flags |= SetCmd::SET_EXPIRE_AFTER_MS;
    sparams.expire_at_ms = *expire_at_ms;
  }

  AggregateStatus result;

  auto cb = [&](Transaction* t, EngineShard* shard) {
    ShardArgs args = t->GetShardArgs(shard->shard_id());
    auto status = OpMSet(t->GetOpArgs(shard), args, sparams);
    if (status != OpStatus::OK) {
      result = status;
    }
    return OpStatus::OK;
  };

  auto tx_status = cmnd_cntx->tx()->ScheduleSingleHop(std::move(cb));
  if (*result == OpStatus::OK && tx_status != OpStatus::OK) {
    result = tx_status;
  }

  if (*result == OpStatus::OK) {
    cmnd_cntx->SendLong(1);
  } else {
    cmnd_cntx->SendError(*result);
  }
}

void CmdMSetNx(CmdArgParser parser, CommandContext* cmd_cntx) {
  atomic_bool exists{false};

  auto cb = [&](Transaction* t, EngineShard* es) {
    auto sid = es->shard_id();
    auto args = t->GetShardArgs(sid);
    auto op_args = t->GetOpArgs(es);
    for (auto arg_it = args.begin(); arg_it != args.end(); ++arg_it) {
      auto it = op_args.GetDbSlice().FindReadOnly(t->GetDbContext(), *arg_it);
      ++arg_it;
      if (IsValid(it)) {
        exists.store(true, memory_order_relaxed);
        break;
      }
    }

    return OpStatus::OK;
  };

  cmd_cntx->tx()->Execute(std::move(cb), false);
  const bool to_skip = exists.load(memory_order_relaxed);

  AggregateStatus result;
  auto epilog_cb = [&](Transaction* t, EngineShard* shard) {
    if (to_skip)
      return OpStatus::OK;

    auto args = t->GetShardArgs(shard->shard_id());
    if (auto status = OpMSet(t->GetOpArgs(shard), args); status != OpStatus::OK)
      result = status;
    return OpStatus::OK;
  };
  cmd_cntx->tx()->Execute(std::move(epilog_cb), true);

  cmd_cntx->SendLong(to_skip || (*result != OpStatus::OK) ? 0 : 1);
}

cmd::CmdR CmdStrLen(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto cb = [key = parser.Next()](Transaction* t, EngineShard* shard) {
    return OpStrLen(t->GetOpArgs(shard), key);
  };
  GetReplies{cmd_cntx}.Send(co_await cmd::SingleHopT(cb));
  co_return std::nullopt;
}

cmd::CmdR CmdGetRange(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto [key, start, end] = parser.Next<string_view, int32_t, int32_t>();

  if (auto err = parser.TakeError(); err)
    co_return err.MakeReply();

  auto cb = [&, &key = key, &start = start, &end = end](Transaction* t, EngineShard* shard) {
    return OpGetRange(t->GetOpArgs(shard), key, start, end);
  };

  GetReplies{cmd_cntx}.Send(co_await cmd::SingleHopT(cb));
  co_return std::nullopt;
}

cmd::CmdR CmdSetRange(CmdArgParser parser, CommandContext* cmd_cntx) {
  using SetRangeOffset = Validated<int32_t, NonNegative<kOffsetOutOfRange>>;
  auto [key, offset, value] = parser.Next<string_view, SetRangeOffset, string_view>();

  if (auto err = parser.TakeError(); err)
    co_return err.MakeReply();

  size_t start = offset;
  if (size_t min_size = start + value.size(); min_size > kMaxStrLen) {
    co_return facade::ErrorReply{"string exceeds maximum allowed size"};
  }

  auto cb = [&, &key = key, &start = start, &value = value](Transaction* t, EngineShard* shard) {
    return OpSetRange(t->GetOpArgs(shard), key, start, value);
  };
  GetReplies{cmd_cntx}.Send(co_await cmd::SingleHopT(cb));
  co_return std::nullopt;
}

/* CL.THROTTLE <key> <max_burst> <count per period> <period> [<quantity>] */
/* Response is array of 5 integers. The meaning of each array item is:
 *  1. Whether the action was limited:
 *   - 0 indicates the action is allowed.
 *   - 1 indicates that the action was limited/blocked.
 *  2. The total limit of the key (max_burst + 1). This is equivalent to the
 * common X-RateLimit-Limit HTTP header.
 *  3. The remaining limit of the key. Equivalent to X-RateLimit-Remaining.
 *  4. The number of seconds until the user should retry, and always -1 if the
 * action was allowed. Equivalent to Retry-After.
 *  5. The number of seconds until the limit will reset to its maximum capacity.
 * Equivalent to X-RateLimit-Reset.
 */
void CmdClThrottle(CmdArgParser parser, CommandContext* cmd_cntx) {
  constexpr uint64_t kSecondToNanoSecond = 1000000000;
  const string_view key = parser.Next();

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  // Allow max burst in number of tokens, count of tokens per period, and the period itself.
  // An optional quantity of tokens to apply now defaults to 1.
  uint64_t max_burst = parser.Next<uint64_t>();
  uint64_t count = parser.Next<uint64_t>();
  uint64_t period = parser.Next<uint64_t>();
  uint64_t quantity = parser.NextOrDefault<uint64_t>(1);
  if (parser.TakeError()) {
    return rb->SendError(kInvalidIntErr);
  }

  if (max_burst > INT64_MAX - 1) {
    return rb->SendError(kInvalidIntErr);
  }
  const int64_t limit = max_burst + 1;

  if (period > UINT64_MAX / kSecondToNanoSecond || count == 0 ||
      period * kSecondToNanoSecond / count > INT64_MAX) {
    return rb->SendError(kInvalidIntErr);
  }

  const int64_t emission_interval_ns = period * kSecondToNanoSecond / count;

  if (emission_interval_ns == 0) {
    return rb->SendError("zero rates are not supported");
  }

  if (emission_interval_ns > INT64_MAX / limit) {
    return cmd_cntx->SendError(kInvalidIntErr);
  }

  if (quantity != 0 && static_cast<uint64_t>(emission_interval_ns) > INT64_MAX / quantity) {
    return cmd_cntx->SendError(kInvalidIntErr);
  }

  auto cb = [&](Transaction* t, EngineShard* shard) -> OpResult<array<int64_t, 5>> {
    return OpThrottle(t->GetOpArgs(shard), key, limit, emission_interval_ns, quantity);
  };

  Transaction* trans = cmd_cntx->tx();
  OpResult<array<int64_t, 5>> result = trans->ScheduleSingleHopT(std::move(cb));

  if (result) {
    RedisReplyBuilder* redis_builder = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
    auto& array = result.value();

    // Round up to whole seconds, preserving the retry sentinel.
    array[3] = array[3] > 0 ? (array[3] + 999) / 1000 : array[3] / 1000;
    array[4] = array[4] > 0 ? (array[4] + 999) / 1000 : array[4] / 1000;

    // Keep the entire reply in one scope to avoid per-element flushes.
    redis_builder->SendLongArr(absl::MakeConstSpan(array));
  } else {
    switch (result.status()) {
      case OpStatus::WRONG_TYPE:
        cmd_cntx->SendError(kWrongTypeErr);
        break;
      case OpStatus::INVALID_INT:
      case OpStatus::INVALID_VALUE:
        cmd_cntx->SendError(kInvalidIntErr);
        break;
      case OpStatus::OUT_OF_MEMORY:
        cmd_cntx->SendError(kOutOfMemory);
        break;
      default:
        cmd_cntx->SendError(result.status());
        break;
    }
  }
}

}  // namespace

#define HFUNC(x) SetHandler(&Cmd##x)

void RegisterStringFamily(CommandRegistry* registry) {
  constexpr uint32_t kMSetMask = CO::JOURNALED | CO::DENYOOM | CO::NO_AUTOJOURNAL;

  registry->StartFamily(acl::STRING);
  *registry
      << CI{"SET", CO::JOURNALED | CO::DENYOOM | CO::NO_AUTOJOURNAL, -3, 1, 1}.SetAsyncHandler(
             CmdSet)
      << CI{"SETEX", CO::JOURNALED | CO::DENYOOM | CO::NO_AUTOJOURNAL, 4, 1, 1}.SetAsyncHandler(
             CmdSetExGeneric)
      << CI{"PSETEX", CO::JOURNALED | CO::DENYOOM | CO::NO_AUTOJOURNAL, 4, 1, 1}.SetAsyncHandler(
             CmdSetExGeneric)
      << CI{"SETNX", CO::JOURNALED | CO::DENYOOM | CO::FAST, 3, 1, 1}.SetAsyncHandler(CmdSetNx)
      << CI{"APPEND", CO::JOURNALED | CO::DENYOOM | CO::FAST, 3, 1, 1}.SetAsyncHandler(
             ExtendGeneric)
      << CI{"PREPEND", CO::JOURNALED | CO::DENYOOM | CO::FAST, 3, 1, 1}.SetAsyncHandler(
             ExtendGeneric)
      << CI{"INCR", CO::RW | CO::FAST | CO::NO_AUTOJOURNAL, 2, 1, 1}.SetAsyncHandler(CmdIncr)
      << CI{"DECR", CO::RW | CO::FAST | CO::NO_AUTOJOURNAL, 2, 1, 1}.SetAsyncHandler(CmdDecr)
      << CI{"INCRBY", CO::RW | CO::FAST | CO::NO_AUTOJOURNAL, 3, 1, 1}.SetAsyncHandler(CmdIncrBy)
      << CI{"INCRBYFLOAT", CO::RW | CO::FAST | CO::NO_AUTOJOURNAL, 3, 1, 1}.SetAsyncHandler(
             CmdIncrByFloat)
      << CI{"DECRBY", CO::RW | CO::FAST | CO::NO_AUTOJOURNAL, 3, 1, 1}.SetAsyncHandler(CmdDecrBy)
      << CI{"GET", CO::READONLY | CO::FAST, 2, 1, 1}.SetAsyncHandler(CmdGet)
      << CI{"GETDEL", CO::RW | CO::FAST, 2, 1, 1}.SetAsyncHandler(CmdGetDel)
      << CI{"DIGEST", CO::READONLY | CO::FAST, 2, 1, 1}.HFUNC(Digest)
      << CI{"GETEX", CO::RW | CO::DENYOOM | CO::FAST | CO::NO_AUTOJOURNAL, -2, 1, 1}
             .SetAsyncHandler(CmdGetEx)
      << CI{"GETSET", CO::RW | CO::DENYOOM | CO::FAST, 3, 1, 1}.SetAsyncHandler(CmdGetSet)
      << CI{"MGET", CO::READONLY | CO::FAST | CO::IDEMPOTENT, -2, 1, -1}.SetAsyncHandler(CmdMGet)
      << CI{"MSET", kMSetMask, -3, 1, -1}.HFUNC(MSet)
      << CI{"MSETNX", kMSetMask, -3, 1, -1}.HFUNC(MSetNx)
      << CI{"MSETEX", CO::JOURNALED | CO::DENYOOM | CO::VARIADIC_KEYS | CO::NO_AUTOJOURNAL, -4, 2,
            -1}
             .HFUNC(MSetEx)
      << CI{"STRLEN", CO::READONLY | CO::FAST, 2, 1, 1}.SetAsyncHandler(CmdStrLen)
      << CI{"GETRANGE", CO::READONLY, 4, 1, 1}.SetAsyncHandler(CmdGetRange)
      << CI{"SUBSTR", CO::READONLY, 4, 1, 1}.SetAsyncHandler(CmdGetRange)  // Alias for GetRange
      << CI{"SETRANGE", CO::JOURNALED | CO::DENYOOM, 4, 1, 1}.SetAsyncHandler(CmdSetRange)
      << CI{"CL.THROTTLE", CO::RW | CO::DENYOOM | CO::FAST | CO::NO_AUTOJOURNAL, -5, 1, 1,
            acl::THROTTLE}
             .HFUNC(ClThrottle)
      << CI{"GAT", CO::RW | CO::DENYOOM | CO::NO_AUTOJOURNAL | CO::HIDDEN, -2, 1, -1}
             .SetAsyncHandler(CmdGAT);
}

}  // namespace dfly
