// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/zset_family.h"

#include <absl/strings/ascii.h>

extern "C" {
#include "redis/listpack.h"
#include "redis/redis_aux.h"
#include "redis/util.h"
#include "redis/zmalloc.h"
}

#include "base/logging.h"
#include "base/stl_util.h"
#include "core/sorted_map.h"
#include "core/string_set.h"
#include "facade/cmd_arg_parser.h"
#include "facade/error.h"
#include "server/acl/acl_commands_def.h"
#include "server/blocking_controller.h"
#include "server/cluster/cluster_defs.h"
#include "server/command_registry.h"
#include "server/conn_context.h"
#include "server/container_utils.h"
#include "server/db_slice.h"
#include "server/engine_shard_set.h"
#include "server/error.h"
#include "server/family_utils.h"
#include "server/namespaces.h"
#include "server/transaction.h"

namespace rng = std::ranges;

namespace dfly {

using namespace std;
using namespace facade;
using absl::SimpleAtoi;
namespace {

using CI = CommandId;

const char kNxXxErr[] = "XX and NX options at the same time are not compatible";
const char kLexRangeErr[] = "min or max not valid string range item";
const char kFloatRangeErr[] = "min or max is not a float";
constexpr char kScoreNaN[] = "resulting score is not a number (NaN)";

using MScoreResponse = std::vector<std::optional<double>>;
using ScoredMember = ZSetFamily::ScoredMember;
using ScoredArray = ZSetFamily::ScoredArray;
using ScoredMemberView = ZSetFamily::ScoredMemberView;
using ScoredMemberSpan = ZSetFamily::ScoredMemberSpan;

// unsigned(timeout * 1000) feeds the blocking layer's millisecond counter, so cap the seconds to
// keep the float->unsigned conversion in range.
constexpr float kMaxBlockingTimeoutSec = std::numeric_limits<unsigned>::max() / 1000;

RuleError WithinTimeoutLimit(float v) {
  return {v > kMaxBlockingTimeoutSec, kTimeoutOutOfRangeErr};  // also rejects +inf
}

using ZPopTimeout = Validated<float, NotNan<kTimeoutNotFloatErr>, NonNegative<kTimeoutNegativeErr>,
                              WithinTimeoutLimit>;

inline zrangespec GetZrangeSpec(bool reverse, const ZSetFamily::ScoreInterval& si) {
  auto interval = si;
  if (reverse)
    swap(interval.first, interval.second);

  zrangespec range;
  range.min = interval.first.val;
  range.max = interval.second.val;
  range.minex = interval.first.is_open;
  range.maxex = interval.second.is_open;

  return range;
}

sds GetLexStr(const ZSetFamily::LexBound& bound) {
  if (bound.type == ZSetFamily::LexBound::MINUS_INF)
    return cminstring;

  if (bound.type == ZSetFamily::LexBound::PLUS_INF)
    return cmaxstring;

  return sdsnewlen(bound.val.data(), bound.val.size());
};

zlexrangespec GetLexRange(bool reverse, const ZSetFamily::LexInterval& li) {
  auto interval = li;
  if (reverse)
    swap(interval.first, interval.second);

  zlexrangespec range;
  range.minex = 0;
  range.maxex = 0;

  range.min = GetLexStr(interval.first);
  range.max = GetLexStr(interval.second);
  range.minex = (interval.first.type == ZSetFamily::LexBound::OPEN);
  range.maxex = (interval.second.type == ZSetFamily::LexBound::OPEN);

  return range;
}

bool IsListPack(const PrimeValue& pv) {
  return pv.Encoding() == OBJ_ENCODING_LISTPACK;
}

/* Delete the element 'ele' from the sorted set, returning 1 if the element
 * existed and was deleted, 0 otherwise (the element was not there).
 * taken from t_zset.c
 */

int ZsetDel(PrimeValue* pv, std::string_view ele) {
  if (IsListPack(*pv)) {
    uint8_t* lp = (uint8_t*)pv->RObjPtr();
    unsigned char* eptr = detail::ZzlFind(lp, ele, nullptr);
    if (eptr) {
      lp = lpDeleteRangeWithEntry(lp, &eptr, 2);
      pv->SetRObjPtr(lp);
      return 1;
    }
  } else if (pv->Encoding() == OBJ_ENCODING_SKIPLIST) {
    detail::SortedMap* zs = (detail::SortedMap*)pv->RObjPtr();
    if (zs->Delete(ele))
      return 1;
  }
  return 0; /* No such element found. */
}

// taken from t_zset.c
std::optional<double> GetZsetScore(const PrimeValue& pv, std::string_view member) {
  if (IsListPack(pv)) {
    double score;
    if (detail::ZzlFind((uint8_t*)pv.RObjPtr(), member, &score) == NULL)
      return std::nullopt;
    return score;
  }

  if (pv.Encoding() == OBJ_ENCODING_SKIPLIST) {
    detail::SortedMap* zs = (detail::SortedMap*)pv.RObjPtr();
    return zs->GetScore(member);
  }

  LOG(FATAL) << "Unknown sorted set encoding";
  return 0;
}

int ZsetAdd(PrimeValue* pv, double score, std::string_view ele, int in_flags, int* out_flags,
            double* newscore) {
  *out_flags = 0; /* We'll return our response flags. */
  double curscore;

  /* NaN as input is an error regardless of all the other parameters. */
  if (isnan(score)) {
    *out_flags = ZADD_OUT_NAN;
    return 0;
  }

  /* Update the sorted set according to its encoding. */
  if (pv->Encoding() == OBJ_ENCODING_LISTPACK) {
    /* Turn options into simple to check vars. */
    bool incr = (in_flags & ZADD_IN_INCR) != 0;
    bool nx = (in_flags & ZADD_IN_NX) != 0;
    bool xx = (in_flags & ZADD_IN_XX) != 0;
    bool gt = (in_flags & ZADD_IN_GT) != 0;
    bool lt = (in_flags & ZADD_IN_LT) != 0;

    uint8_t* lp = (uint8_t*)pv->RObjPtr();
    uint8_t* eptr = detail::ZzlFind(lp, ele, &curscore);
    if (eptr != NULL) {
      /* NX? Return, same element already exists. */
      if (nx) {
        *out_flags |= ZADD_OUT_NOP;
        return 1;
      }

      /* Prepare the score for the increment if needed. */
      if (incr) {
        score += curscore;
        if (isnan(score)) {
          *out_flags |= ZADD_OUT_NAN;
          return 0;
        }
      }

      /* GT/LT? Only update if score is greater/less than current. */
      if ((lt && score >= curscore) || (gt && score <= curscore)) {
        *out_flags |= ZADD_OUT_NOP;
        return 1;
      }

      if (newscore)
        *newscore = score;

      /* Remove and re-insert when score changed. */
      if (score != curscore) {
        lp = lpDeleteRangeWithEntry(lp, &eptr, 2);
        lp = detail::ZzlInsert(lp, ele, score);
        pv->SetRObjPtr(lp);
        *out_flags |= ZADD_OUT_UPDATED;
      }

      return 1;
    } else if (!xx) {
      unsigned zl_len = lpLength(lp) / 2;

      /* check if the element is too large or the list
       * becomes too long *before* executing zzlInsert. */
      if (zl_len >= ZSET_MAX_LISTPACK_ENTRIES || ele.size() > ZSET_MAX_LISTPACK_VALUE) {
        auto* ptr = detail::SortedMap::FromListPack(pv->memory_resource(), lp);
        pv->InitRobj(OBJ_ZSET, OBJ_ENCODING_SKIPLIST, ptr);
      } else {
        lp = detail::ZzlInsert(lp, ele, score);
        pv->SetRObjPtr(lp);
        if (newscore)
          *newscore = score;
        *out_flags |= ZADD_OUT_ADDED;
        return 1;
      }
    } else {
      *out_flags |= ZADD_OUT_NOP;
      return 1;
    }
  }

  CHECK_EQ(pv->Encoding(), OBJ_ENCODING_SKIPLIST);
  detail::SortedMap* ss = (detail::SortedMap*)pv->RObjPtr();
  return ss->AddElem(score, ele, in_flags, out_flags, newscore);
}

// RESP3 nests a [member, score] pair per member, RESP2 sends them flat.
template <typename Pairs, typename Unpack>
void SendScoredPairs(Pairs arr, bool with_scores, Unpack unpack, RedisReplyBuilder* rb) {
  RedisReplyBuilder::ReplyScope scope(rb);
  rb->StartArray((with_scores && !rb->IsResp3()) ? arr.size() * 2 : arr.size());
  for (const auto& elem : arr) {
    const auto [member, score] = unpack(elem);
    if (with_scores && rb->IsResp3())
      rb->StartArray(2);
    rb->SendBulkString(member);
    if (with_scores)
      rb->SendDouble(score);
  }
}

void SendScoredArray(absl::Span<const ScoredMember> arr, bool with_scores, RedisReplyBuilder* rb) {
  SendScoredPairs(
      arr, with_scores,
      [](const ScoredMember& elem) {
        return pair<string_view, double>{elem.first, elem.second};
      },
      rb);
}

// Score first, as the set operations compute them.
void SendScoredArray(ScoredMemberSpan arr, bool with_scores, RedisReplyBuilder* rb) {
  SendScoredPairs(
      arr, with_scores,
      [](const ScoredMemberView& elem) {
        return pair<string_view, double>{elem.second, elem.first};
      },
      rb);
}

void SendLabeledScoredArray(string_view arr_label, absl::Span<const ScoredMember> arr,
                            RedisReplyBuilder* rb) {
  RedisReplyBuilder::ReplyScope scope(rb);

  rb->StartArray(2);

  rb->SendBulkString(arr_label);
  rb->StartArray(arr.size());
  for (const auto& [str, score] : arr) {
    rb->StartArray(2);
    rb->SendBulkString(str);
    rb->SendDouble(score);
  }
}

void OutputScoredArrayResult(const OpResult<ScoredArray>& result, bool has_count,
                             SinkReplyBuilder* builder) {
  if (result.status() == OpStatus::WRONG_TYPE) {
    return builder->SendError(kWrongTypeErr);
  }

  LOG_IF(WARNING, !result && result.status() != OpStatus::KEY_NOTFOUND)
      << "Unexpected status " << result.status();
  auto* rb = static_cast<RedisReplyBuilder*>(builder);
  if (has_count)
    return SendScoredArray(result.value(), true /* with scores */, rb);

  // Without COUNT the popped member and its score are flat in both protocols.
  RedisReplyBuilder::ArrayScope scope{rb, result.value().size() * 2};
  for (const auto& [member, score] : result.value()) {
    rb->SendBulkString(member);
    rb->SendDouble(score);
  }
}

OpResult<DbSlice::ItAndUpdater> PrepareZEntry(const ZSetFamily::ZParams& zparams,
                                              const OpArgs& op_args, string_view key,
                                              size_t member_len) {
  auto& db_slice = op_args.GetDbSlice();
  if (zparams.flags & ZADD_IN_XX) {
    return db_slice.FindMutable(op_args.db_cntx, key, OBJ_ZSET);
  }

  // Here we use nullopt for type because we can override the type if it exists.
  // If override is not set, we will return an error if the type is not OBJ_ZSET.
  auto op_res = db_slice.AddOrFind(op_args.db_cntx, key, std::nullopt);
  RETURN_ON_BAD_STATUS(op_res);
  auto& add_res = *op_res;

  auto& it = add_res.it;
  PrimeValue& pv = it->second;
  if (add_res.is_new || zparams.override) {
    // Allocated before the value is released below: freeing the disk extent is irreversible,
    // while a bad_alloc here is reported to the client as OOM and must leave the value readable.
    unsigned encoding = OBJ_ENCODING_LISTPACK;
    void* robj_ptr = nullptr;
    if (member_len > server.max_map_field_len) {
      encoding = OBJ_ENCODING_SKIPLIST;
      robj_ptr = CompactObj::AllocateMR<detail::SortedMap>();
    } else {
      robj_ptr = lpNew(0);
    }

    if (!add_res.is_new && zparams.override)
      db_slice.PrepareOverwrite(op_args.db_cntx, key, &pv);

    pv.InitRobj(OBJ_ZSET, encoding, robj_ptr);
  } else {
    if (it->second.ObjType() != OBJ_ZSET)
      return OpStatus::WRONG_TYPE;
  }

  if (!add_res.is_new && zparams.override)
    db_slice.RemoveExpire(op_args.db_cntx.db_index, it);

  auto* blocking_controller = op_args.db_cntx.ns->GetBlockingController(op_args.shard->shard_id());
  if (add_res.is_new && blocking_controller) {
    blocking_controller->Awaken(op_args.db_cntx.db_index, key);
  }

  return DbSlice::ItAndUpdater{add_res.it, std::move(add_res.post_updater)};
}

enum class Action : uint8_t { RANGE = 0, REMOVE = 1, POP = 2 };

class IntervalVisitor {
 public:
  IntervalVisitor(Action action, const ZSetFamily::RangeParams& params, PrimeValue* pv)
      : action_(action), params_(params), pv_(pv) {
  }

  void operator()(const ZSetFamily::IndexInterval& ii);

  void operator()(const ZSetFamily::ScoreInterval& si);

  void operator()(const ZSetFamily::LexInterval& li);

  void operator()(ZSetFamily::TopNScored sc);

  ScoredArray PopResult() {
    return std::move(result_);
  }

  unsigned removed() const {
    return removed_;
  }

 private:
  void ExtractListPack(const zrangespec& range);
  void ExtractSkipList(const zrangespec& range);

  void ExtractListPack(const zlexrangespec& range);
  void ExtractSkipList(const zlexrangespec& range);

  void PopListPack(ZSetFamily::TopNScored sc);
  void PopSkipList(ZSetFamily::TopNScored sc);

  void ActionRange(unsigned start, unsigned end);  // rank
  void ActionRange(const zrangespec& range);       // score
  void ActionRange(const zlexrangespec& range);    // lex

  void ActionRem(unsigned start, unsigned end);  // rank
  void ActionRem(const zrangespec& range);       // score
  void ActionRem(const zlexrangespec& range);    // lex

  void ActionPop(ZSetFamily::TopNScored sc);

  void Next(uint8_t* zl, uint8_t** eptr, uint8_t** sptr) const {
    if (params_.reverse) {
      detail::ZzlPrev(zl, eptr, sptr);
    } else {
      detail::ZzlNext(zl, eptr, sptr);
    }
  }

  bool IsUnder(double score, const zrangespec& spec) const {
    return params_.reverse ? detail::ZslValueGteMin(score, &spec)
                           : detail::ZslValueLteMax(score, &spec);
  }

  void AddResult(const uint8_t* vstr, unsigned vlen, long long vlon, double score);

  Action action_;
  ZSetFamily::RangeParams params_;
  PrimeValue* pv_;

  ScoredArray result_;
  unsigned removed_ = 0;
};

void IntervalVisitor::operator()(const ZSetFamily::IndexInterval& ii) {
  unsigned long llen = pv_->Size();
  int64_t start = ii.first;
  int64_t end = ii.second;

  if (start < 0)
    start = llen + start;
  if (end < 0)
    end = llen + end;
  if (start < 0)
    start = 0;

  if (start > end || unsigned(start) >= llen) {
    return;
  }

  if (unsigned(end) >= llen)
    end = llen - 1;

  switch (action_) {
    case Action::RANGE:
      ActionRange(start, end);
      break;
    case Action::REMOVE:
      ActionRem(start, end);
      break;
    default:
      break;
  }
}

void IntervalVisitor::operator()(const ZSetFamily::ScoreInterval& si) {
  zrangespec range = GetZrangeSpec(params_.reverse, si);

  switch (action_) {
    case Action::RANGE:
      ActionRange(range);
      break;
    case Action::REMOVE:
      ActionRem(range);
      break;
    default:
      break;
  }
}

void IntervalVisitor::operator()(const ZSetFamily::LexInterval& li) {
  zlexrangespec range = GetLexRange(params_.reverse, li);

  switch (action_) {
    case Action::RANGE:
      ActionRange(range);
      break;
    case Action::REMOVE:
      ActionRem(range);
      break;
    default:
      break;
  }
  detail::ZslFreeLexRange(&range);
}

void IntervalVisitor::operator()(ZSetFamily::TopNScored sc) {
  switch (action_) {
    case Action::POP:
      ActionPop(sc);
      break;
    default:
      break;
  }
}

void IntervalVisitor::ActionRange(unsigned start, unsigned end) {
  if (params_.limit == 0)
    return;

  // Calculate new start and end given offset and limit.
  start += params_.offset;
  end = min<size_t>(size_t(start) + params_.limit - 1, end);
  if (start > end) {
    return;
  }

  container_utils::IterateSortedSet(
      *pv_,
      [this](container_utils::ContainerEntry ce, double score) {
        result_.emplace_back(ce.ToString(), score);
        return true;
      },
      start, end, params_.reverse, params_.with_scores);
}

void IntervalVisitor::ActionRange(const zrangespec& range) {
  if (IsListPack(*pv_)) {
    ExtractListPack(range);
  } else {
    CHECK_EQ(pv_->Encoding(), OBJ_ENCODING_SKIPLIST);
    ExtractSkipList(range);
  }
}

void IntervalVisitor::ActionRange(const zlexrangespec& range) {
  if (IsListPack(*pv_)) {
    ExtractListPack(range);
  } else {
    CHECK_EQ(pv_->Encoding(), OBJ_ENCODING_SKIPLIST);
    ExtractSkipList(range);
  }
}

void IntervalVisitor::ActionRem(unsigned start, unsigned end) {
  if (IsListPack(*pv_)) {
    uint8_t* zl = (uint8_t*)pv_->RObjPtr();

    removed_ = (end - start) + 1;
    zl = lpDeleteRange(zl, 2 * start, 2 * removed_);
    pv_->SetRObjPtr(zl);
  } else {
    CHECK_EQ(OBJ_ENCODING_SKIPLIST, pv_->Encoding());
    detail::SortedMap* zs = (detail::SortedMap*)pv_->RObjPtr();
    removed_ = zs->DeleteRangeByRank(start, end);
  }
}

void IntervalVisitor::ActionRem(const zrangespec& range) {
  if (IsListPack(*pv_)) {
    uint8_t* zl = (uint8_t*)pv_->RObjPtr();
    unsigned long deleted = 0;
    zl = detail::ZzlDeleteRangeByScore(zl, &range, &deleted);
    pv_->SetRObjPtr(zl);
    removed_ = deleted;
  } else {
    CHECK_EQ(OBJ_ENCODING_SKIPLIST, pv_->Encoding());
    detail::SortedMap* zs = (detail::SortedMap*)pv_->RObjPtr();
    removed_ = zs->DeleteRangeByScore(range);
  }
}

void IntervalVisitor::ActionRem(const zlexrangespec& range) {
  if (IsListPack(*pv_)) {
    uint8_t* zl = (uint8_t*)pv_->RObjPtr();
    unsigned long deleted = 0;
    zl = detail::ZzlDeleteRangeByLex(zl, &range, &deleted);
    pv_->SetRObjPtr(zl);
    removed_ = deleted;
  } else {
    CHECK_EQ(OBJ_ENCODING_SKIPLIST, pv_->Encoding());
    detail::SortedMap* zs = (detail::SortedMap*)pv_->RObjPtr();
    removed_ = zs->DeleteRangeByLex(range);
  }
}

void IntervalVisitor::ActionPop(ZSetFamily::TopNScored sc) {
  if (sc > 0) {
    if (IsListPack(*pv_)) {
      PopListPack(sc);
    } else {
      CHECK_EQ(pv_->Encoding(), OBJ_ENCODING_SKIPLIST);
      PopSkipList(sc);
    }
  }
}

void IntervalVisitor::ExtractListPack(const zrangespec& range) {
  uint8_t* zl = (uint8_t*)pv_->RObjPtr();
  uint8_t *eptr, *sptr;
  uint8_t* vstr;
  unsigned int vlen = 0;
  long long vlong = 0;
  unsigned offset = params_.offset;
  unsigned limit = params_.limit;

  /* If reversed, get the last node in range as starting point. */
  if (params_.reverse) {
    eptr = detail::ZzlLastInRange(zl, &range);
  } else {
    eptr = detail::ZzlFirstInRange(zl, &range);
  }

  /* Get score pointer for the first element. */
  if (eptr)
    sptr = lpNext(zl, eptr);

  /* If there is an offset, just traverse the number of elements without
   * checking the score because that is done in the next loop. */
  while (eptr && offset--) {
    Next(zl, &eptr, &sptr);
  }

  while (eptr && limit--) {
    double score = detail::ZzlGetScore(sptr);

    /* Abort when the node is no longer in range. */
    if (!IsUnder(score, range))
      break;

    /* We know the element exists, so lpGetValue should always
     * succeed */
    vstr = lpGetValue(eptr, &vlen, &vlong);

    AddResult(vstr, vlen, vlong, score);

    /* Move to next node */
    Next(zl, &eptr, &sptr);
  }
}

void IntervalVisitor::ExtractSkipList(const zrangespec& range) {
  detail::SortedMap* zs = (detail::SortedMap*)pv_->RObjPtr();

  unsigned offset = params_.offset;
  unsigned limit = params_.limit;

  result_ = zs->GetRange(range, offset, limit, params_.reverse);
}

void IntervalVisitor::ExtractListPack(const zlexrangespec& range) {
  uint8_t* zl = (uint8_t*)pv_->RObjPtr();
  uint8_t *eptr, *sptr = nullptr;
  uint8_t* vstr = nullptr;
  unsigned int vlen = 0;
  long long vlong = 0;
  unsigned offset = params_.offset;
  unsigned limit = params_.limit;

  /* If reversed, get the last node in range as starting point. */
  if (params_.reverse) {
    eptr = detail::ZzlLastInLexRange(zl, &range);
  } else {
    eptr = detail::ZzlFirstInLexRange(zl, &range);
  }

  /* Get score pointer for the first element. */
  if (eptr)
    sptr = lpNext(zl, eptr);

  /* If there is an offset, just traverse the number of elements without
   * checking the score because that is done in the next loop. */
  while (eptr && offset--) {
    Next(zl, &eptr, &sptr);
  }

  while (eptr && limit--) {
    double score = 0;
    if (params_.with_scores) /* don't bother to extract the score if it's gonna be ignored. */
      score = detail::ZzlGetScore(sptr);

    /* Abort when the node is no longer in range. */
    if (params_.reverse) {
      if (!detail::ZzlLexValueGteMin(eptr, &range))
        break;
    } else {
      if (!detail::ZzlLexValueLteMax(eptr, &range))
        break;
    }

    vstr = lpGetValue(eptr, &vlen, &vlong);
    AddResult(vstr, vlen, vlong, score);

    /* Move to next node */
    Next(zl, &eptr, &sptr);
  }
}

void IntervalVisitor::ExtractSkipList(const zlexrangespec& range) {
  detail::SortedMap* zs = (detail::SortedMap*)pv_->RObjPtr();
  unsigned offset = params_.offset;
  unsigned limit = params_.limit;
  result_ = zs->GetLexRange(range, offset, limit, params_.reverse);
}

void IntervalVisitor::PopListPack(ZSetFamily::TopNScored sc) {
  uint8_t* zl = (uint8_t*)pv_->RObjPtr();
  uint8_t *eptr, *sptr;
  uint8_t* vstr;
  unsigned int vlen = 0;
  long long vlong = 0;

  if (params_.reverse) {
    eptr = lpSeek(zl, -2);
  } else {
    eptr = lpSeek(zl, 0);
  }

  /* Get score pointer for the first element. */
  if (eptr)
    sptr = lpNext(zl, eptr);

  /* First we get the entries */
  unsigned int num = sc;
  while (eptr && num--) {
    double score = detail::ZzlGetScore(sptr);
    vstr = lpGetValue(eptr, &vlen, &vlong);
    AddResult(vstr, vlen, vlong, score);

    /* Move to next node */
    Next(zl, &eptr, &sptr);
  }

  /* Cap at the listpack length: 2 * sc overflows uint32 for sc >= 2^31. */
  unsigned long del_count = std::min<uint64_t>(2 * uint64_t{sc}, lpLength(zl));
  long start = params_.reverse ? -static_cast<long>(del_count) : 0;
  pv_->SetRObjPtr(lpDeleteRange(zl, start, del_count));
}

void IntervalVisitor::PopSkipList(ZSetFamily::TopNScored sc) {
  detail::SortedMap* zs = (detail::SortedMap*)pv_->RObjPtr();

  /* We start from the header, or the tail if reversed. */
  result_ = zs->PopTopScores(sc, params_.reverse);
}

void IntervalVisitor::AddResult(const uint8_t* vstr, unsigned vlen, long long vlong, double score) {
  if (vstr == NULL) {
    result_.emplace_back(absl::StrCat(vlong), score);
  } else {
    result_.emplace_back(string{reinterpret_cast<const char*>(vstr), vlen}, score);
  }
}

// Token parsers for parser.Next(fn); also used directly by ZRangeInternal.
ZSetFamily::Bound ParseScoreBound(string_view src, facade::RuleError& err) {
  ZSetFamily::Bound bound;
  if (!src.empty() && src[0] == '(') {
    bound.is_open = true;
    src.remove_prefix(1);
  }
  if (src.empty() || !ParseDouble(src, &bound.val))
    err = {true, kFloatRangeErr};
  return bound;
}

ZSetFamily::LexBound ParseLexBound(string_view src, facade::RuleError& err) {
  ZSetFamily::LexBound bound;
  if (src == "+") {
    bound.type = ZSetFamily::LexBound::PLUS_INF;
  } else if (src == "-") {
    bound.type = ZSetFamily::LexBound::MINUS_INF;
  } else if (!src.empty() && src[0] == '(') {
    bound.type = ZSetFamily::LexBound::OPEN;
    bound.val = src.substr(1);
  } else if (!src.empty() && src[0] == '[') {
    bound.type = ZSetFamily::LexBound::CLOSED;
    bound.val = src.substr(1);
  } else {
    err = {true, kLexRangeErr};
  }
  return bound;
}

enum class AggType : uint8_t { SUM, MIN, MAX, NOOP };
using ScoredMap = absl::flat_hash_map<std::string, double>;

ScoredMap FromObject(const PrimeValue& co, double weight) {
  ZSetFamily::RangeParams params;
  params.with_scores = true;
  // RANGE is a read-only operation, but requires const_cast
  IntervalVisitor vis(Action::RANGE, params, &const_cast<PrimeValue&>(co));
  vis(ZSetFamily::IndexInterval(0, -1));

  ScoredArray arr = vis.PopResult();
  ScoredMap res;
  res.reserve(arr.size());

  for (auto& elem : arr) {
    elem.second *= weight;
    if (isnan(elem.second))
      elem.second = 0;
    res.emplace(std::move(elem));
  }

  return res;
}

ScoredMap ScoreMapFromSet(const PrimeValue& pv, double weight, const DbContext& db_cntx) {
  // Enable lazy member expiry before iterating dense sets so expired members
  // do not pollute the result (and so the caller can detect an emptied set).
  pv.SetMemberTime(MemberTimeSeconds(db_cntx.time_now_ms));

  ScoredMap result;
  container_utils::IterateSet(pv, [&result, weight](container_utils::ContainerEntry ce) {
    result.emplace(ce.ToString(), weight);
    return true;
  });
  return result;
}

double Aggregate(double v1, double v2, AggType atype) {
  switch (atype) {
    case AggType::SUM:
      v1 += v2;
      return isnan(v1) ? 0 : v1;
    case AggType::MAX:
      return max(v1, v2);
    case AggType::MIN:
      return min(v1, v2);
    case AggType::NOOP:
      return 0;
  }
  return 0;
}

// the result is in the destination.
void UnionScoredMap(ScoredMap* dest, ScoredMap* src, AggType agg_type) {
  ScoredMap* target = dest;
  ScoredMap* iter = src;

  if (iter->size() > target->size())
    swap(target, iter);

  for (const auto& elem : *iter) {
    auto [it, inserted] = target->emplace(elem);
    if (!inserted) {
      it->second = Aggregate(it->second, elem.second, agg_type);
    }
  }

  if (target != dest)
    dest->swap(*src);
}

void InterScoredMap(ScoredMap* dest, ScoredMap* src, AggType agg_type) {
  ScoredMap* target = dest;
  ScoredMap* iter = src;

  if (iter->size() > target->size())
    swap(target, iter);

  auto it = iter->begin();
  while (it != iter->end()) {
    auto inter_it = target->find(it->first);
    if (inter_it == target->end()) {
      auto copy_it = it++;
      iter->erase(copy_it);
    } else {
      it->second = Aggregate(it->second, inter_it->second, agg_type);
      ++it;
    }
  }

  if (iter != dest)
    dest->swap(*src);
}

using KeyIterWeightVec = vector<pair<DbSlice::ConstIterator, double>>;

ScoredMap UnionShardKeysWithScore(const KeyIterWeightVec& key_iter_weight_vec, AggType agg_type,
                                  DbSlice& db_slice, const DbContext& db_cntx) {
  ScoredMap result;
  // Collect keys of sets that got emptied by lazy expiry during iteration.
  // Deleting them inside the loop would invalidate other PrimeTable iterators
  // held in key_iter_weight_vec.
  absl::InlinedVector<std::string, 2> emptied_set_keys;
  for (const auto& [it, weight] : key_iter_weight_vec) {
    if (it.is_done()) {
      continue;
    }

    ScoredMap sm;
    if (it->second.ObjType() == OBJ_ZSET) {
      sm = FromObject(it->second, weight);
    } else {
      DCHECK_EQ(it->second.ObjType(), OBJ_SET);
      sm = ScoreMapFromSet(it->second, weight, db_cntx);
      if (it->second.Size() == 0) {
        emptied_set_keys.emplace_back(it.key());
      }
    }
    if (result.empty()) {
      result.swap(sm);
    } else {
      UnionScoredMap(&result, &sm, agg_type);
    }
  }

  // Safe to delete now — the loop above no longer references iterators.
  for (const auto& key : emptied_set_keys) {
    if (auto res = db_slice.FindReadOnly(db_cntx, key, OBJ_SET); res) {
      DeleteCollectionIfEmpty(db_slice, db_cntx, key, (*res)->second);
    }
  }

  return result;
}

double GetKeyWeight(const vector<double>& weights, unsigned windex) {
  if (weights.empty()) {
    return 1;
  }

  DCHECK_LT(windex, weights.size());
  return weights[windex];
}

OpResult<KeyIterWeightVec> PrepareWeightedSets(const Transaction& trans, bool store,
                                               string_view dest, const vector<double>& weights,
                                               EngineShard* shard) {
  ShardArgs keys = trans.GetShardArgs(shard->shard_id());
  DCHECK(!keys.Empty());

  unsigned cmdargs_keys_offset = 1;  // after {numkeys} for ZUNION/ZINTER
  unsigned removed_keys = 0;

  ShardArgs::Iterator start = keys.begin(), end = keys.end();

  if (store) {
    // first global index is 2 after {destkey, numkeys}.
    ++cmdargs_keys_offset;
    if (*start == dest) {
      ++start;
      ++removed_keys;
    }

    // In case ONLY the destination key is hosted in this shard no work on this shard should be
    // done in this step
    if (start == end) {
      return OpStatus::OK;
    }
  }

  auto& db_slice = trans.GetDbSlice(shard->shard_id());
  KeyIterWeightVec key_weight_vec(keys.Size() - removed_keys);
  unsigned index = 0;
  DCHECK_GE(start.index(), cmdargs_keys_offset);

  for (; start != end; ++start) {
    auto it_res = db_slice.FindReadOnly(trans.GetDbContext(), *start);

    if (!IsValid(it_res)) {
      ++index;
      continue;
    }

    auto obj_type = it_res->second.ObjType();
    if (obj_type != OBJ_ZSET && obj_type != OBJ_SET)
      return OpStatus::WRONG_TYPE;

    key_weight_vec[index] = {it_res, GetKeyWeight(weights, start.index() - cmdargs_keys_offset)};
    ++index;
  }

  return key_weight_vec;
}

OpResult<ScoredMap> OpUnion(EngineShard* shard, Transaction* t, string_view dest, AggType agg_type,
                            const vector<double>& weights, bool store) {
  OpResult<KeyIterWeightVec> key_vec_res = PrepareWeightedSets(*t, store, dest, weights, shard);
  if (!key_vec_res)
    return key_vec_res.status();

  // Only dest is hosted on this shard.
  if (key_vec_res->empty())
    return OpStatus::OK;

  auto& db_slice = t->GetDbSlice(shard->shard_id());
  return UnionShardKeysWithScore(*key_vec_res, agg_type, db_slice, t->GetDbContext());
}

OpResult<ScoredMap> OpInter(EngineShard* shard, Transaction* t, string_view dest, AggType agg_type,
                            const vector<double>& weights, bool store) {
  OpResult<KeyIterWeightVec> key_vec_res = PrepareWeightedSets(*t, store, dest, weights, shard);
  if (!key_vec_res)
    return key_vec_res.status();

  // Only dest is hosted on this shard.
  if (key_vec_res->empty())
    return OpStatus::SKIPPED;

  ScoredMap result;
  // Collect keys of sets that got emptied by lazy expiry during iteration.
  // Deleting them inside the loop would invalidate other PrimeTable iterators
  // held in key_vec_res.
  absl::InlinedVector<std::string, 2> emptied_set_keys;
  for (const auto& [it, weight] : *key_vec_res) {
    if (it.is_done()) {
      return ScoredMap{};
    }

    ScoredMap sm;
    if (it->second.ObjType() == OBJ_ZSET) {
      sm = FromObject(it->second, weight);
    } else {
      DCHECK_EQ(it->second.ObjType(), OBJ_SET);
      sm = ScoreMapFromSet(it->second, weight, t->GetDbContext());
      if (it->second.Size() == 0) {
        emptied_set_keys.emplace_back(it.key());
      }
    }
    if (result.empty())
      result.swap(sm);
    else
      InterScoredMap(&result, &sm, agg_type);

    if (result.empty())
      break;
  }

  // Safe to delete now — the loop above no longer references iterators.
  auto& db_slice = t->GetDbSlice(shard->shard_id());
  for (const auto& key : emptied_set_keys) {
    if (auto res = db_slice.FindReadOnly(t->GetDbContext(), key, OBJ_SET); res) {
      DeleteCollectionIfEmpty(db_slice, t->GetDbContext(), key, (*res)->second);
    }
  }

  return result;
}

size_t EstimateListpackMinBytes(ScoredMemberSpan members) {
  size_t bytes = members.size() * 2;  // at least 2 bytes per score;
  for (const auto& member : members) {
    bytes += (member.second.size() + 1);  // string + at least 1 byte for string header.
  }
  return bytes;
}

struct SetOpArgs {
  AggType agg_type = AggType::SUM;
  unsigned num_keys;
  vector<double> weights;
  bool with_scores = false;
  bool store = false;
};

constexpr auto kSetOpGrammar =
    Compile(Options(facade::Action(
                        "WEIGHTS",
                        +[](CmdArgParser* p, SetOpArgs* o) {
                          o->weights.resize(o->num_keys, 1);
                          for (unsigned i = 0; i < o->num_keys; ++i)
                            o->weights[i] = p->Next<double>();
                        }),
                    Choice("AGGREGATE", &SetOpArgs::agg_type, "SUM", AggType::SUM, "MIN",
                           AggType::MIN, "MAX", AggType::MAX),
                    IfNot(&SetOpArgs::store, Exist("WITHSCORES", &SetOpArgs::with_scores))));

OpResult<ScoredMap> IntersectResults(vector<OpResult<ScoredMap>>& results, AggType agg_type) {
  ScoredMap result;
  for (auto& op_res : results) {
    if (op_res.status() == OpStatus::SKIPPED)
      continue;

    if (!op_res) {
      return op_res.status();
    }

    if (op_res->empty()) {
      return ScoredMap{};
    }

    if (result.empty()) {
      result.swap(op_res.value());
    } else {
      InterScoredMap(&result, &op_res.value(), agg_type);
    }

    if (result.empty())
      break;
  }
  return result;
}

OpResult<SetOpArgs> ParseSetOpArgs(CmdArgParser parser, bool store) {
  SetOpArgs op_args;

  op_args.num_keys = parser.NextRange(1).size();
  if (parser.TakeError()) {
    return OpStatus::SYNTAX_ERR;
  }
  op_args.store = store;

  kSetOpGrammar.Apply(&parser, &op_args);

  if (auto err = parser.TakeError(); err) {
    return err.type == CmdArgParser::INVALID_FLOAT ? OpStatus::INVALID_FLOAT : OpStatus::SYNTAX_ERR;
  }
  if (!parser.Finalize()) {
    (void)parser.TakeError();
    return OpStatus::SYNTAX_ERR;
  }

  return op_args;
}

ScoredArray OpBZPop(Transaction* t, EngineShard* shard, std::string_view key, bool is_max) {
  auto& db_slice = t->GetDbSlice(shard->shard_id());
  auto it_res = db_slice.FindMutable(t->GetDbContext(), key, OBJ_ZSET);
  CHECK(it_res) << t->DebugId() << " " << key;  // must exist and must be ok.
  auto it = it_res->it;

  ZSetFamily::RangeParams range_params;
  range_params.reverse = is_max;
  range_params.with_scores = true;
  ZSetFamily::ZRangeSpec range_spec;
  range_spec.params = range_params;
  range_spec.interval = ZSetFamily::TopNScored(1);

  DVLOG(2) << "popping from " << key << " " << t->DebugId();

  PrimeValue& pv = it->second;
  CHECK_GT(pv.Size(), 0u) << key << " " << pv.Encoding();

  IntervalVisitor iv{Action::POP, range_spec.params, &pv};
  std::visit(iv, range_spec.interval);

  it_res->post_updater.Run();

  auto res = iv.PopResult();

  // We don't store empty keys
  CHECK(!res.empty()) << key << " failed to pop from type " << pv.Encoding() << " now size is "
                      << pv.Size();

  auto zlen = pv.Size();
  if (zlen == 0) {
    DVLOG(1) << "deleting key " << key << " " << t->DebugId();
    db_slice.DelAtomic(t->GetDbContext(), it_res->it.GetInnerIt());
  }

  OpArgs op_args = t->GetOpArgs(shard);
  if (op_args.shard->journal()) {
    string command = is_max ? "ZPOPMAX" : "ZPOPMIN";
    RecordJournal(op_args, command, ArgSlice{key});
  }

  return res;
}

void BZPopMinMax(facade::ParsedArgs args, bool is_max, CommandContext* cmd_cntx) {
  DCHECK_GE(args.size(), 2u);

  CmdArgParser parser(args);
  parser.Skip(args.size() - 1);
  float timeout = parser.Next<ZPopTimeout>(kTimeoutNotFloatErr);
  if (auto err = parser.TakeError(); err) {
    return cmd_cntx->SendError(err.MakeReply());
  }
  VLOG(1) << "BZPop timeout(" << timeout << ")";

  optional<std::string> callback_ran_key;
  OpResult<ScoredArray> popped_array;
  auto cb = [is_max, &popped_array, &callback_ran_key](Transaction* t, EngineShard* shard,
                                                       std::string_view key) {
    callback_ran_key = key;
    popped_array = OpBZPop(t, shard, key, is_max);
  };

  auto* cntx = cmd_cntx->server_conn_cntx();
  OpResult<string> popped_key = container_utils::RunCbOnFirstNonEmptyBlocking(
      cmd_cntx->tx(), OBJ_ZSET, std::move(cb), unsigned(timeout * 1000), cntx);

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  if (popped_key) {
    if (!callback_ran_key) {
      return rb->SendNullArray();
    }

    CHECK_EQ(popped_array->size(), 1u) << popped_key << " ran " << *callback_ran_key;
    rb->StartArray(3);
    rb->SendBulkString(*popped_key);
    rb->SendBulkString(popped_array->front().first);
    return rb->SendDouble(popped_array->front().second);
  }

  DVLOG(1) << "result for " << cmd_cntx->tx()->DebugId() << " is " << popped_key.status();
  switch (popped_key.status()) {
    case OpStatus::WRONG_TYPE:
      return cmd_cntx->SendError(kWrongTypeErr);
    case OpStatus::CANCELLED:
    case OpStatus::TIMED_OUT:
      return rb->SendNullArray();
    case OpStatus::UNBLOCKED:
      return cmd_cntx->SendError(popped_key.status());
    case OpStatus::KEY_MOVED: {
      auto error = cluster::SlotOwnershipError(*cmd_cntx->tx()->GetUniqueSlotId());
      CHECK(!error.status.has_value() || error.status.value() != facade::OpStatus::OK);
      return cmd_cntx->SendError(error);
    }
    default:
      LOG(ERROR) << "Unexpected error " << popped_key.status();
  }
  return rb->SendNullArray();
}

OpResult<vector<ScoredMap>> OpFetch(EngineShard* shard, Transaction* t, bool skip_dest_key) {
  ShardArgs keys = t->GetShardArgs(shard->shard_id());
  DCHECK(!keys.Empty());

  ShardArgs::Iterator start = keys.begin(), end = keys.end();

  if (skip_dest_key) {
    // If destkey is only found on this shard we can return
    if (++start == end)
      return OpStatus::OK;
  }

  vector<ScoredMap> results;
  results.reserve(keys.Size() - (skip_dest_key ? 1 : 0));

  auto& db_slice = t->GetDbSlice(shard->shard_id());
  for (; start != end; ++start) {
    auto it = db_slice.FindReadOnly(t->GetDbContext(), *start, OBJ_ZSET);

    if (!it) {
      // Key has wrong type so return so we can report error back
      if (it.status() == OpStatus::WRONG_TYPE) {
        return OpStatus::WRONG_TYPE;
      }
      // Key is not found so treat it as empty set
      results.push_back({});
      continue;
    }

    ScoredMap sm = FromObject((*it)->second, 1);
    results.push_back(std::move(sm));
  }

  return results;
}

auto OpPopCount(const ZSetFamily::ZRangeSpec& range_spec, const OpArgs& op_args, string_view key)
    -> OpResult<ScoredArray> {
  auto& db_slice = op_args.GetDbSlice();
  auto res_it = db_slice.FindMutable(op_args.db_cntx, key, OBJ_ZSET);
  if (!res_it)
    return res_it.status();

  PrimeValue& pv = res_it->it->second;

  IntervalVisitor iv{Action::POP, range_spec.params, &pv};
  std::visit(iv, range_spec.interval);

  res_it->post_updater.Run();

  auto zlen = pv.Size();
  if (zlen == 0) {
    op_args.GetDbSlice().DelAtomic(op_args.db_cntx, res_it->it.GetInnerIt());
  }

  // Checking if command conatins flag with no autojournal
  // and we are assuming auto journaling is not re-enabled.
  if ((op_args.tx->GetCId()->opt_mask() & CO::NO_AUTOJOURNAL) && op_args.shard->journal()) {
    auto reverse = range_spec.params.reverse;
    // Checking if interval is actually TopNScored or something else before proceeding.
    DCHECK(std::holds_alternative<ZSetFamily::TopNScored>(range_spec.interval));
    auto count = std::get<ZSetFamily::TopNScored>(range_spec.interval);
    string command = (reverse ? "ZPOPMAX" : "ZPOPMIN");
    RecordJournal(op_args, command, ArgSlice{key, absl::StrCat(count)});
  }

  return iv.PopResult();
}

auto OpRange(const ZSetFamily::ZRangeSpec& range_spec, const OpArgs& op_args, string_view key)
    -> OpResult<ScoredArray> {
  auto res_it = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, key, OBJ_ZSET);
  if (!res_it)
    return res_it.status();

  // Action::RANGE is read-only, but requires mutable pointer, thus const_cast
  PrimeValue& pv = const_cast<PrimeValue&>(res_it.value()->second);
  IntervalVisitor iv{Action::RANGE, range_spec.params, &pv};

  std::visit(iv, range_spec.interval);

  return iv.PopResult();
}

OpResult<unsigned> OpRemRange(const OpArgs& op_args, string_view key,
                              const ZSetFamily::ZRangeSpec& range_spec) {
  auto& db_slice = op_args.GetDbSlice();
  auto res_it = db_slice.FindMutable(op_args.db_cntx, key, OBJ_ZSET);
  if (!res_it)
    return res_it.status();

  PrimeValue& pv = res_it->it->second;
  IntervalVisitor iv{Action::REMOVE, range_spec.params, &pv};
  std::visit(iv, range_spec.interval);

  res_it->post_updater.Run();

  auto zlen = pv.Size();
  if (zlen == 0) {
    op_args.GetDbSlice().DelAtomic(op_args.db_cntx, res_it->it.GetInnerIt());
  }

  return iv.removed();
}

struct RankResult {
  unsigned rank;
  double score = 0;
};

OpResult<RankResult> OpRank(const OpArgs& op_args, string_view key, string_view member,
                            bool reverse, bool with_score) {
  auto res_it = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, key, OBJ_ZSET);
  if (!res_it)
    return res_it.status();

  auto& pv = res_it.value()->second;
  if (IsListPack(pv)) {
    unsigned char* zl = (uint8_t*)pv.RObjPtr();
    unsigned char *eptr, *sptr;

    eptr = lpSeek(zl, 0);
    DCHECK(eptr != NULL);
    sptr = lpNext(zl, eptr);
    DCHECK(sptr != NULL);

    unsigned rank = 1;
    if (member.empty())
      member = ""sv;

    while (eptr != NULL) {
      if (lpCompare(eptr, (const uint8_t*)member.data(), member.size()))
        break;
      rank++;
      detail::ZzlNext(zl, &eptr, &sptr);
    }

    if (eptr == NULL)
      return OpStatus::KEY_NOTFOUND;

    RankResult res{};
    res.rank = reverse ? lpLength(zl) / 2 - rank : rank - 1;
    if (with_score) {
      res.score = detail::ZzlGetScore(sptr);
    }
    return res;
  }
  DCHECK_EQ(pv.Encoding(), OBJ_ENCODING_SKIPLIST);
  detail::SortedMap* ss = (detail::SortedMap*)pv.RObjPtr();

  RankResult res{};

  if (with_score) {
    auto rankAndScore = ss->GetRankAndScore(member, reverse);
    if (!rankAndScore) {
      return OpStatus::KEY_NOTFOUND;
    }
    res.rank = rankAndScore->first;
    res.score = rankAndScore->second;
  } else {
    std::optional<unsigned> rank = ss->GetRank(member, reverse);
    if (!rank) {
      return OpStatus::KEY_NOTFOUND;
    }
    res.rank = *rank;
  }

  return res;
}

OpResult<unsigned> OpCount(const OpArgs& op_args, std::string_view key,
                           const ZSetFamily::ScoreInterval& interval) {
  auto res_it = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, key, OBJ_ZSET);
  if (!res_it)
    return res_it.status();

  auto& pv = res_it.value()->second;
  zrangespec range = GetZrangeSpec(false, interval);
  unsigned count = 0;

  if (range.min > range.max) {
    return 0;
  }

  if (IsListPack(pv)) {
    uint8_t* zl = (uint8_t*)pv.RObjPtr();
    uint8_t *eptr, *sptr;
    double score;

    /* Use the first element in range as the starting point */
    eptr = detail::ZzlFirstInRange(zl, &range);

    /* No "first" element */
    if (eptr == NULL) {
      return 0;
    }

    /* First element is in range */
    sptr = lpNext(zl, eptr);
    score = detail::ZzlGetScore(sptr);

    DCHECK(detail::ZslValueLteMax(score, &range));

    /* Iterate over elements in range */
    while (eptr) {
      score = detail::ZzlGetScore(sptr);

      /* Abort when the node is no longer in range. */
      if (!detail::ZslValueLteMax(score, &range)) {
        break;
      } else {
        count++;
        detail::ZzlNext(zl, &eptr, &sptr);
      }
    }
  } else {
    CHECK_EQ(unsigned(OBJ_ENCODING_SKIPLIST), pv.Encoding());
    detail::SortedMap* zs = (detail::SortedMap*)pv.RObjPtr();
    count = zs->Count(range);
  }

  return count;
}

OpResult<unsigned> OpLexCount(const OpArgs& op_args, string_view key,
                              const ZSetFamily::LexInterval& interval) {
  auto res_it = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, key, OBJ_ZSET);
  if (!res_it)
    return res_it.status();

  zlexrangespec range = GetLexRange(false, interval);
  unsigned count = 0;

  auto& pv = res_it.value()->second;
  if (IsListPack(pv)) {
    uint8_t* zl = (uint8_t*)pv.RObjPtr();
    uint8_t *eptr, *sptr;

    /* Use the first element in range as the starting point */
    eptr = detail::ZzlFirstInLexRange(zl, &range);

    if (eptr) {
      /* First element is in range */
      sptr = lpNext(zl, eptr);
      DCHECK(detail::ZzlLexValueLteMax(eptr, &range));

      /* Iterate over elements in range */
      while (eptr) {
        /* Abort when the node is no longer in range. */
        if (!detail::ZzlLexValueLteMax(eptr, &range)) {
          break;
        } else {
          count++;
          detail::ZzlNext(zl, &eptr, &sptr);
        }
      }
    }
  } else {
    DCHECK_EQ(OBJ_ENCODING_SKIPLIST, pv.Encoding());
    detail::SortedMap* zs = (detail::SortedMap*)pv.RObjPtr();
    count = zs->LexCount(range);
  }

  detail::ZslFreeLexRange(&range);
  return count;
}

OpResult<unsigned> OpRem(const OpArgs& op_args, string_view key, facade::ParsedArgs members) {
  auto& db_slice = op_args.GetDbSlice();
  auto res_it = db_slice.FindMutable(op_args.db_cntx, key, OBJ_ZSET);
  if (!res_it)
    return res_it.status();

  auto& pv = res_it->it->second;
  unsigned deleted = 0;
  for (string_view member : members)
    deleted += ZsetDel(&pv, member);

  auto zlen = pv.Size();
  res_it->post_updater.Run();

  if (zlen == 0) {
    op_args.GetDbSlice().DelAtomic(op_args.db_cntx, res_it->it.GetInnerIt());
  }

  return deleted;
}

OpResult<MScoreResponse> OpMScore(const OpArgs& op_args, string_view key,
                                  facade::ParsedArgs members) {
  auto res_it = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, key, OBJ_ZSET);

  if (res_it.status() == OpStatus::KEY_NOTFOUND) {
    // If the key doesn't exist return an array of NIL values
    MScoreResponse result(members.size(), std::nullopt);
    return result;
  }

  if (!res_it)
    return res_it.status();

  MScoreResponse scores(members.size());

  auto& pv = res_it.value()->second;
  size_t i = 0;
  for (string_view member : members)
    scores[i++] = GetZsetScore(pv, member);

  return scores;
}

OpResult<StringVec> OpScan(const OpArgs& op_args, std::string_view key, uint64_t* cursor,
                           const ScanOpts& scan_op) {
  auto find_res = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, key, OBJ_ZSET);

  if (!find_res) {
    *cursor = 0;
    return find_res.status();
  }

  const PrimeValue& pv = (*find_res)->second;
  StringVec res;
  char buf[128];

  if (IsListPack(pv)) {
    ZSetFamily::RangeParams params;
    params.with_scores = true;
    IntervalVisitor iv{Action::RANGE, params, const_cast<PrimeValue*>(&pv)};

    iv(ZSetFamily::IndexInterval{0, kuint32max});
    ScoredArray arr = iv.PopResult();

    for (size_t i = 0; i < arr.size(); ++i) {
      if (!scan_op.Matches(arr[i].first)) {
        continue;
      }
      res.emplace_back(std::move(arr[i].first));
      char* str = RedisReplyBuilder::FormatDouble(arr[i].second, buf, sizeof(buf));
      res.emplace_back(str);
    }
    *cursor = 0;
  } else {
    CHECK_EQ(unsigned(OBJ_ENCODING_SKIPLIST), pv.Encoding());
    uint32_t count = scan_op.limit;
    detail::SortedMap* sm = (detail::SortedMap*)pv.RObjPtr();
    long maxiterations = count * 10;
    uint64_t cur = *cursor;

    auto cb = [&](string_view str, double score) {
      if (scan_op.Matches(str)) {
        res.emplace_back(str);
        char* str = RedisReplyBuilder::FormatDouble(score, buf, sizeof(buf));
        res.emplace_back(str);
      }
    };
    do {
      cur = sm->Scan(cur, cb);
    } while (cur && maxiterations-- && res.size() < count);
    *cursor = cur;
  }

  return res;
}

OpResult<ScoredArray> OpRandMember(int count, const ZSetFamily::RangeParams& params,
                                   const OpArgs& op_args, string_view key) {
  auto it = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, key, OBJ_ZSET);
  if (!it)
    return it.status();

  // Action::RANGE is a read-only operation, but requires const_cast
  PrimeValue& pv = const_cast<PrimeValue&>(it.value()->second);

  const std::size_t size = pv.Size();
  if (size == 0)
    return ScoredArray{};  // RESTORE can create a sorted set without members

  const std::size_t picks_count =
      count >= 0 ? std::min(static_cast<std::size_t>(count), size) : std::abs(count);

  ScoredArray result{picks_count};
  std::unique_ptr<PicksGenerator> generator =
      count >= 0 ? static_cast<std::unique_ptr<PicksGenerator>>(
                       std::make_unique<UniquePicksGenerator>(picks_count, size))
                 : std::make_unique<NonUniquePicksGenerator>(size);

  if (picks_count * static_cast<std::uint64_t>(std::log2(size)) < size) {
    for (std::size_t i = 0; i < picks_count; i++) {
      const std::size_t picked_index = generator->Generate();

      // The previous pick may have yielded and moved the entry; re-fetch via the laundering it.
      IntervalVisitor iv{Action::RANGE, params, &const_cast<PrimeValue&>(it.value()->second)};
      iv(ZSetFamily::IndexInterval{picked_index, picked_index});

      result[i] = iv.PopResult().front();
    }
  } else {
    IntervalVisitor iv{Action::RANGE, params, &pv};
    iv(ZSetFamily::IndexInterval{0, -1});

    ScoredArray all_elements = iv.PopResult();

    for (std::size_t i = 0; i < picks_count; i++) {
      result[i] = all_elements[generator->Generate()];
    }
  }

  return result;
}

// Boolean operation: union or intersection, optionally storing output to destination key
void ZBooleanOperation(CmdArgParser parser, string_view cmd, bool is_union, bool store,
                       CommandContext* cmd_cntx) {
  auto shard_func = is_union ? OpUnion : OpInter;
  auto merge_func = is_union ? UnionScoredMap : InterScoredMap;

  // Only the store variants (ZUNIONSTORE/ZINTERSTORE) take a leading destination key.
  string_view dest_key;
  if (store)
    dest_key = parser.Next();
  OpResult<SetOpArgs> op_args = ParseSetOpArgs(parser, store);
  if (!op_args) {
    switch (op_args.status()) {
      case OpStatus::INVALID_FLOAT:
        return cmd_cntx->SendError("weight value is not a float", kSyntaxErrType);
      default:
        return cmd_cntx->SendError(op_args.status());
    }
  }
  if (op_args->num_keys == 0) {
    return cmd_cntx->SendError(absl::StrCat("at least 1 input key is needed for ", cmd));
  }
  Transaction* tx = cmd_cntx->tx();
  vector<OpResult<ScoredMap>> maps(shard_set->size(), OpStatus::SKIPPED);
  auto cb = [&](Transaction* t, EngineShard* shard) {
    maps[shard->shard_id()] =
        shard_func(shard, t, dest_key, op_args->agg_type, op_args->weights, store);
    return OpStatus::OK;
  };
  tx->Execute(cb, !store /* if we don't store, conclude */);

  // Merge results from all shards
  ScoredMap result;
  for (auto& op_res : maps) {
    if (op_res.status() == OpStatus::SKIPPED)
      continue;
    if (!op_res) {
      if (store) {
        tx->Conclude();
      }
      return cmd_cntx->SendError(op_res.status());
    }

    if (result.empty())
      result = std::move(op_res.value());
    else
      merge_func(&result, &op_res.value(), op_args->agg_type);

    if (result.empty() && !is_union)  // intersection only shrinks
      break;
  }

  // Copy to vector for sorting
  vector<ScoredMemberView> smvec(result.size());
  size_t i = 0;
  for (const auto& [str, score] : result)
    smvec[i++] = {score, str};

  SinkReplyBuilder* builder = cmd_cntx->rb();
  if (store) {
    // TODO: Use variant collection to avoid smvec copy for store operation
    auto store_cb = [&, dest_shard = Shard(dest_key, maps.size())](Transaction* t,
                                                                   EngineShard* shard) {
      if (shard->shard_id() == dest_shard)
        ZSetFamily::OpAdd(t->GetOpArgs(shard),
                          ZSetFamily::ZParams{.override = true, .journal_update = true}, dest_key,
                          smvec);
      return OpStatus::OK;
    };
    tx->Execute(store_cb, true);
    builder->SendLong(smvec.size());
  } else {
    rng::sort(smvec);
    SendScoredArray(smvec, op_args->with_scores, static_cast<RedisReplyBuilder*>(builder));
  }
}

enum class FilterShards : uint8_t { NO = 0, YES = 1 };

OpResult<ScoredArray> ZPopMinMaxInternal(std::string_view key, FilterShards should_filter_shards,
                                         uint32 count, bool reverse, Transaction* tx) {
  ZSetFamily::RangeParams range_params;
  range_params.reverse = reverse;
  range_params.with_scores = true;
  ZSetFamily::ZRangeSpec range_spec;
  range_spec.params = range_params;

  range_spec.interval = count;

  OpResult<ScoredArray> result;

  std::optional<ShardId> key_shard;
  if (should_filter_shards == FilterShards::YES) {
    key_shard = Shard(key, shard_set->size());
  }
  auto cb = [&](Transaction* t, EngineShard* shard) {
    if (!key_shard.has_value() || *key_shard == shard->shard_id()) {
      result = OpPopCount(range_spec, t->GetOpArgs(shard), key);
    }
    return OpStatus::OK;
  };

  tx->Execute(std::move(cb), true);

  return result;
}

void ZPopMinMaxFromArgs(CmdArgParser parser, bool reverse, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  const bool has_count = parser.HasNext();
  uint32 count = parser.NextOrDefault<uint32>(1);
  if (parser.TakeError()) {
    return cmd_cntx->SendError(kUintErr);
  }

  OutputScoredArrayResult(ZPopMinMaxInternal(key, FilterShards::NO, count, reverse, cmd_cntx->tx()),
                          has_count, cmd_cntx->rb());
}

void ZRangeInternal(const facade::ParsedArgs& args, ZSetFamily::RangeParams range_params,
                    CommandContext* cmd_cntx) {
  string_view key = args[0];
  string_view min_s = args[1];
  string_view max_s = args[2];

  ZSetFamily::ZRangeSpec range_spec;
  range_spec.params = range_params;
  using RP = ZSetFamily::RangeParams;

  switch (range_params.interval_type) {
    case RP::IntervalType::SCORE: {
      ZSetFamily::ScoreInterval si;
      RuleError err;
      si.first = ParseScoreBound(min_s, err);
      si.second = ParseScoreBound(max_s, err);
      if (err.failed)
        return cmd_cntx->SendError(kFloatRangeErr);
      range_spec.interval = si;
      break;
    }
    case RP::IntervalType::LEX: {
      ZSetFamily::LexInterval li;
      RuleError err;
      li.first = ParseLexBound(min_s, err);
      li.second = ParseLexBound(max_s, err);
      if (err.failed)
        return cmd_cntx->SendError(kLexRangeErr);
      range_spec.interval = li;
      break;
    }
    case RP::IntervalType::RANK: {
      ZSetFamily::IndexInterval ii;
      if (!SimpleAtoi(min_s, &ii.first) || !SimpleAtoi(max_s, &ii.second)) {
        cmd_cntx->SendError(kInvalidIntErr);
        return;
      }
      range_spec.interval = ii;
      break;
    }
  }

  OpResult<ScoredArray> range_result;
  ShardId src_shard = Shard(key, shard_set->size());
  auto range_cb = [&](Transaction* t, EngineShard* shard) {
    if (shard->shard_id() != src_shard) {
      // Only run ZRANGE on the source shard.
      return OpStatus::OK;
    }
    range_result = OpRange(range_spec, t->GetOpArgs(shard), key);
    return OpStatus::OK;
  };

  auto* tx = cmd_cntx->tx();
  // Don't conclude the transaction if we're storing the result.
  tx->Execute(std::move(range_cb), !range_params.store_key);

  if (range_result.status() == OpStatus::WRONG_TYPE) {
    if (range_params.store_key) {
      tx->Conclude();
    }
    return cmd_cntx->SendError(kWrongTypeErr);
  }
  LOG_IF(WARNING, !range_result && range_result.status() != OpStatus::KEY_NOTFOUND)
      << "Unexpected status " << range_result.status();

  if (!range_params.store_key) {
    auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
    SendScoredArray(range_result.value(), range_params.with_scores, rb);
    return;
  }

  OpResult<ZSetFamily::AddResult> add_result;
  ShardId dest_shard = Shard(*range_params.store_key, shard_set->size());
  auto add_cb = [&](Transaction* t, EngineShard* shard) {
    if (shard->shard_id() != dest_shard) {
      // Only write the result on the target shard.
      return OpStatus::OK;
    }

    std::vector<ScoredMemberView> mvec(range_result->size());
    size_t i = 0;
    for (const auto& [str, score] : *range_result) {
      mvec[i++] = {score, str};
    }

    add_result = ZSetFamily::OpAdd(t->GetOpArgs(shard),
                                   ZSetFamily::ZParams{.override = true, .journal_update = true},
                                   *range_params.store_key, mvec);

    return OpStatus::OK;
  };
  tx->Execute(std::move(add_cb), true);

  if (add_result.status() == OpStatus::OUT_OF_MEMORY) {
    return cmd_cntx->SendError(add_result.status());
  }
  LOG_IF(WARNING, !add_result) << "Unexpected status " << add_result.status();

  return cmd_cntx->SendLong(range_result->size());
}

void ZRangeGeneric(facade::ParsedArgs args, ZSetFamily::RangeParams range_params,
                   CommandContext* cmd_cntx) {
  facade::CmdArgParser parser{args.Tail().Tail().Tail()};
  using RP = ZSetFamily::RangeParams;

  // Legacy handlers (ZRANGEBYSCORE/ZRANGEBYLEX and their REV variants) preset a fixed interval
  // type; a BYSCORE/BYLEX option that flips it to the opposite type must be rejected.
  const RP::IntervalType fixed_type = range_params.interval_type;

  static constexpr auto kGrammar =
      Compile(Options(OneOf("BYSCORE and BYLEX options are not compatible",
                            Map(&RP::interval_type, "BYSCORE", RP::SCORE),
                            Map(&RP::interval_type, "BYLEX", RP::LEX)),
                      Exist("REV", &RP::reverse), Exist("WITHSCORES", &RP::with_scores),
                      facade::Action(
                          "LIMIT", +[](CmdArgParser* p, RP* rp) {
                            auto [offset, limit] = p->Next<int32_t, int32_t>();
                            rp->limit = limit < 0 ? UINT32_MAX : static_cast<uint32_t>(limit);
                            rp->offset = offset < 0 ? UINT32_MAX : static_cast<uint32_t>(offset);
                          })));
  kGrammar.Apply(&parser, &range_params);

  if (fixed_type != RP::RANK && range_params.interval_type != fixed_type)
    parser.ReportCustom("BYSCORE and BYLEX options are not compatible");

  parser.Finalize("unsupported option ");

  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  if (range_params.offset == UINT32_MAX) {
    auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
    return rb->SendEmptyArray();
  }

  ZRangeInternal(args, range_params, cmd_cntx);
}

void ZRankGeneric(CmdArgParser parser, bool reverse, CommandContext* cmd_cntx) {
  // send this error exact as redis does, it checks number of arguments first
  if (parser.UnparsedArgs().size() > 3) {
    return cmd_cntx->SendError(WrongNumArgsError(reverse ? "ZREVRANK" : "ZRANK"));
  }

  string_view key = parser.Next();
  string_view member = parser.Next();
  bool with_score = parser.Check("WITHSCORE");

  if (!parser.Finalize()) {
    return cmd_cntx->SendError(parser.TakeError().MakeReply());
  }

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpRank(t->GetOpArgs(shard), key, member, reverse, with_score);
  };

  OpResult<RankResult> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  if (result) {
    if (with_score) {
      rb->StartArray(2);
      rb->SendLong(result->rank);
      rb->SendDouble(result->score);
    } else {
      rb->SendLong(result->rank);
    }
  } else if (result.status() == OpStatus::KEY_NOTFOUND) {
    // With WITHSCORE the reply is an aggregate, so its null form is a null array.
    with_score ? rb->SendNullArray() : rb->SendNull();
  } else {
    cmd_cntx->SendError(result.status());
  }
}

void ZRemRangeGeneric(string_view key, const ZSetFamily::ZRangeSpec& range_spec,
                      CommandContext* cmd_cntx) {
  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpRemRange(t->GetOpArgs(shard), key, range_spec);
  };

  OpResult<unsigned> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (result.status() == OpStatus::WRONG_TYPE) {
    cmd_cntx->SendError(kWrongTypeErr);
  } else {
    cmd_cntx->SendLong(*result);
  }
}

// Returns the key of the first non empty set found in the list of shard arguments.
// Returns nullopt if none.
std::optional<std::string_view> GetFirstNonEmptyKeyFound(EngineShard* shard, Transaction* t) {
  ShardArgs keys = t->GetShardArgs(shard->shard_id());
  DCHECK(!keys.Empty());

  auto& db_slice = t->GetDbSlice(shard->shard_id());

  for (string_view key : keys) {
    auto it = db_slice.FindReadOnly(t->GetDbContext(), key, OBJ_ZSET);
    if (!it) {
      continue;
    }
    return std::optional<std::string_view>(key);
  }

  return std::nullopt;
}

}  // namespace

void ZSetFamily::ZAddGeneric(string_view key, const ZParams& zparams, ScoredMemberSpan memb_sp,
                             CommandContext* cmd_cntx) {
  auto cb = [&](Transaction* t, EngineShard* shard) {
    return ZSetFamily::OpAdd(t->GetOpArgs(shard), zparams, key, memb_sp);
  };

  OpResult<AddResult> add_result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (base::_in(add_result.status(), {OpStatus::WRONG_TYPE, OpStatus::OUT_OF_MEMORY})) {
    return cmd_cntx->SendError(add_result.status());
  }

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  // KEY_NOTFOUND may happen in case of XX flag.
  if (add_result.status() == OpStatus::KEY_NOTFOUND) {
    if (zparams.flags & ZADD_IN_INCR)
      rb->SendNull();
    else
      rb->SendLong(0);
  } else if (add_result.status() == OpStatus::SKIPPED) {
    rb->SendNull();
  } else if (add_result->is_nan) {
    cmd_cntx->SendError(kScoreNaN);
  } else {
    if (zparams.flags & ZADD_IN_INCR) {
      rb->SendDouble(add_result->new_score);
    } else {
      rb->SendLong(add_result->num_updated);
    }
  }
}

OpResult<MScoreResponse> ZSetFamily::ZGetMembers(const facade::ParsedArgs& args, Transaction* tx,
                                                 SinkReplyBuilder* builder) {
  string_view key = args[0];
  facade::ParsedArgs members = args.Tail();
  auto cb = [key, members](Transaction* t, EngineShard* shard) {
    return OpMScore(t->GetOpArgs(shard), key, members);
  };

  return tx->ScheduleSingleHopT(std::move(cb));
}

auto ZSetFamily::OpRanges(const std::vector<ZSetFamily::ZRangeSpec>& range_specs,
                          const OpArgs& op_args, string_view key) -> OpResult<vector<ScoredArray>> {
  auto res_it = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, key, OBJ_ZSET);
  if (!res_it)
    return res_it.status();

  // Action::RANGE is read-only, but requires mutable pointer, thus const_cast
  PrimeValue& pv = const_cast<PrimeValue&>(res_it.value()->second);
  vector<ScoredArray> result_arrays;
  for (auto& range_spec : range_specs) {
    IntervalVisitor iv{Action::RANGE, range_spec.params, &pv};
    std::visit(iv, range_spec.interval);
    result_arrays.push_back(iv.PopResult());
  }

  return result_arrays;
}

OpResult<ZSetFamily::AddResult> ZSetFamily::OpAdd(const OpArgs& op_args,
                                                  const ZSetFamily::ZParams& zparams,
                                                  string_view key, ScoredMemberSpan members) {
  DCHECK(!members.empty() || zparams.override);
  auto& db_slice = op_args.GetDbSlice();

  if (zparams.override && members.empty()) {
    // Lookup is untyped: an empty result deletes the destination regardless of its type.
    auto res_it = db_slice.FindMutable(op_args.db_cntx, key);
    if (IsValid(res_it.it)) {
      db_slice.DelMutable(op_args.db_cntx, std::move(res_it));
      if (zparams.journal_update && op_args.shard->journal()) {
        RecordJournal(op_args, "DEL"sv, ArgSlice{key});
      }
    }
    return OpStatus::OK;
  }

  // When we have too many members to add, make sure field_len is large enough to use
  // skiplist encoding.
  size_t field_len =
      members.size() > ZSET_MAX_LISTPACK_ENTRIES ? UINT32_MAX : members.front().second.size();
  auto res_it = PrepareZEntry(zparams, op_args, key, field_len);

  if (!res_it)
    return res_it.status();

  unsigned added = 0;
  unsigned updated = 0;

  double new_score = 0;
  int retflags = 0;

  OpStatus op_status = OpStatus::OK;
  AddResult aresult;
  auto& pv = res_it->it->second;
  bool is_list_pack = IsListPack(pv);

  // opportunistically reserve space if multiple entries are about to be added.
  if ((zparams.flags & ZADD_IN_XX) == 0 && members.size() > 2) {
    if (is_list_pack) {
      uint8_t* zl = (uint8_t*)pv.RObjPtr();
      size_t malloc_reserved = zmalloc_size(zl);
      size_t min_sz = EstimateListpackMinBytes(members);
      if (min_sz > malloc_reserved) {
        zl = (uint8_t*)zrealloc(zl, min_sz);
        pv.SetRObjPtr(zl);
      }
    } else {
      detail::SortedMap* sm = (detail::SortedMap*)pv.RObjPtr();
      sm->Reserve(members.size());
    }
  }

  for (size_t j = 0; j < members.size(); j++) {
    const auto& m = members[j];
    int retval = ZsetAdd(&pv, m.first, m.second, zparams.flags, &retflags, &new_score);

    if (zparams.flags & ZADD_IN_INCR) {
      if (retval == 0) {
        CHECK_EQ(1u, members.size());

        aresult.is_nan = true;
        break;
      }

      if (retflags & ZADD_OUT_NOP) {
        op_status = OpStatus::SKIPPED;
      }
    }

    if (retflags & ZADD_OUT_ADDED)
      added++;
    if (retflags & ZADD_OUT_UPDATED)
      updated++;
  }

  if (zparams.flags & ZADD_IN_INCR) {
    aresult.new_score = new_score;
  } else {
    aresult.num_updated = zparams.ch ? added + updated : added;
  }

  if (op_status != OpStatus::OK)
    return op_status;

  // TODO: consider optimization to record real command if the replica is in stable_sync state
  // and there is no slot migration process going on.
  if (zparams.journal_update && op_args.shard->journal()) {
    if (zparams.override) {
      RecordJournal(op_args, "DEL"sv, ArgSlice{key});
    }

    vector<string> scores;
    vector<string_view> mapped;
    scores.reserve(members.size());
    mapped.reserve(members.size() * 2 + 1);
    mapped.push_back(key);
    char buf[128];
    for (const auto& [score, member] : members) {
      // absl::StrCat truncates to ~6 significant digits; scores must round-trip exactly
      // (e.g. geohash-derived scores from GEORADIUS/GEORADIUSBYMEMBER STORE) since this is
      // the only replay path for callers using NO_AUTOJOURNAL.
      scores.emplace_back(RedisReplyBuilder::FormatDouble(score, buf, sizeof(buf)));
      mapped.push_back(scores.back());
      mapped.push_back(member);
    }
    RecordJournal(op_args, "ZADD"sv, mapped);
  }
  return aresult;
}

OpResult<void> ZSetFamily::OpKeyExisted(const OpArgs& op_args, string_view key) {
  auto res_it = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, key, OBJ_ZSET);
  return res_it.status();
}

OpResult<double> ZSetFamily::OpScore(const OpArgs& op_args, string_view key, string_view member) {
  auto res_it = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, key, OBJ_ZSET);
  if (!res_it)
    return res_it.status();

  const PrimeValue& pv = res_it.value()->second;
  auto res = GetZsetScore(pv, member);
  if (!res) {
    return OpStatus::MEMBER_NOTFOUND;
  }
  return *res;
}

namespace {

void CmdBZPopMin(CmdArgParser parser, CommandContext* cmd_cntx) {
  BZPopMinMax(parser.UnparsedArgs(), false, cmd_cntx);
}

void CmdBZPopMax(CmdArgParser parser, CommandContext* cmd_cntx) {
  BZPopMinMax(parser.UnparsedArgs(), true, cmd_cntx);
}

void CmdZAdd(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();

  static constexpr auto kGrammar = Compile(
      Options(Flags(&ZSetFamily::ZParams::flags, "NX", unsigned{ZADD_IN_NX}, "XX",
                    unsigned{ZADD_IN_XX}, "GT", unsigned{ZADD_IN_GT}, "LT", unsigned{ZADD_IN_LT}),
              Exist("CH", &ZSetFamily::ZParams::ch),
              Flags(&ZSetFamily::ZParams::flags, "INCR", unsigned{ZADD_IN_INCR})));
  auto zparams = kGrammar.Apply(&parser);
  auto args = parser.RemainingRange();

  auto* builder = cmd_cntx->rb();
  if (args.empty() || args.size() % 2 != 0) {
    builder->SendError(kSyntaxErr);
    return;
  }

  if ((zparams.flags & ZADD_IN_INCR) && args.size() > 2) {
    builder->SendError("INCR option supports a single increment-element pair");
    return;
  }

  unsigned insert_mask = zparams.flags & (ZADD_IN_NX | ZADD_IN_XX);
  if (insert_mask == (ZADD_IN_NX | ZADD_IN_XX)) {
    builder->SendError(kNxXxErr);
    return;
  }

  constexpr auto kRangeOpt = ZADD_IN_GT | ZADD_IN_LT;
  if (((zparams.flags & ZADD_IN_NX) && (zparams.flags & kRangeOpt)) ||
      ((zparams.flags & kRangeOpt) == kRangeOpt)) {
    builder->SendError("GT, LT, and/or NX options at the same time are not compatible");
    return;
  }

  absl::flat_hash_set<string_view> members_set;
  absl::InlinedVector<ScoredMemberView, 4> members;

  unsigned num_members = args.size() / 2;

  // We sort the fields if the expected encoding could be listpack.
  bool to_sort_fields = false;

  if (num_members > 2) {
    members.reserve(num_members);

    members_set.reserve(num_members);
    to_sort_fields = true;
  }

  for (size_t i = 0; i < args.size(); i += 2) {
    string_view cur_arg = args[i];
    double val = 0;

    // Parse the score. Treats Nan as invalid double.
    if (!ParseDouble(cur_arg, &val)) {
      VLOG(1) << "Bad score:" << cur_arg << "|";
      return builder->SendError(kInvalidFloatErr);
    }

    string_view member = args[i + 1];
    if (to_sort_fields) {
      auto [_, inserted] = members_set.insert(member);
      to_sort_fields &= inserted;
    }
    members.emplace_back(val, member);
  }
  DCHECK(cmd_cntx->tx());

  if (to_sort_fields) {
    if (num_members == 2) {  // fix unique_members for this special case.
      if (members[0].second == members[1].second) {
        to_sort_fields = false;
      }
    }
    if (to_sort_fields) {
      rng::sort(members);
    }
  }

  absl::Span memb_sp{members.data(), members.size()};
  ZSetFamily::ZAddGeneric(key, zparams, memb_sp, cmd_cntx);
}

void CmdZCard(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();

  auto cb = [&](Transaction* t, EngineShard* shard) -> OpResult<uint32_t> {
    auto find_res = t->GetDbSlice(shard->shard_id()).FindReadOnly(t->GetDbContext(), key, OBJ_ZSET);
    if (!find_res) {
      return find_res.status();
    }

    return find_res.value()->second.Size();
  };

  OpResult<uint32_t> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (result.status() == OpStatus::WRONG_TYPE) {
    cmd_cntx->SendError(kWrongTypeErr);
    return;
  }

  cmd_cntx->SendLong(result.value());
}

void CmdZCount(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  ZSetFamily::ScoreInterval si;
  si.first = parser.Next(ParseScoreBound);
  si.second = parser.Next(ParseScoreBound);
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpCount(t->GetOpArgs(shard), key, si);
  };

  OpResult<unsigned> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (result.status() == OpStatus::WRONG_TYPE) {
    cmd_cntx->SendError(kWrongTypeErr);
  } else {
    cmd_cntx->SendLong(*result);
  }
}

/* Calculate difference between key set and all other sets. */
vector<ScoredMemberView> ZDiffOp(ShardId key_sid, vector<OpResult<vector<ScoredMap>>> maps,
                                 ScoredMap* result) {
  auto& key_shard_map = maps[key_sid].value();

  // Key set will be first element of shard ScoredMap vector. Scored map for shard containing key
  // should have least one - key set. If it is empty we don't need anything and return
  // immediately.
  if (key_shard_map[0].empty()) {
    return {};
  }

  // Store key set values in result and remove it from vector for further calculations.
  *result = std::move(key_shard_map[0]);
  key_shard_map.erase(key_shard_map.begin());

  auto filter = [&result](const auto& key) mutable {
    auto it = result->find(key);
    if (it != result->end()) {
      result->erase(it);
    }
  };

  // Total O(L)
  // Iterate over the results of each shard
  for (auto& vsm : maps) {
    // Iterate over each fetched set
    for (auto& sm : vsm.value()) {
      // Iterate over each key in the fetched set and filter
      for (auto& [key, value] : sm) {
        filter(key);
      }
    }
  }

  vector<ScoredMemberView> smvec;
  for (const auto& elem : *result) {
    smvec.emplace_back(elem.second, elem.first);
  }

  // Total O(KlogK)
  rng::sort(smvec);

  return smvec;
}

void CmdZDiff(CmdArgParser parser, CommandContext* cmd_cntx) {
  facade::ParsedArgs args = parser.UnparsedArgs();
  vector<OpResult<vector<ScoredMap>>> maps(shard_set->size(), OpStatus::OK);

  auto cb = [&](Transaction* t, EngineShard* shard) {
    maps[shard->shard_id()] = OpFetch(shard, t, false /* no destination key */);
    return OpStatus::OK;
  };

  cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  // Check shard results for WRONG_TYPE returned
  for (auto& sm_map : maps) {
    if (sm_map.status() == OpStatus::WRONG_TYPE) {
      cmd_cntx->SendError(sm_map.status());
      return;
    }
  }

  const string_view key = args[1];
  const ShardId sid = Shard(key, shard_set->size());

  // We need to have result stored and not be destructed before function ends because
  // we are passing string_view of result members to other functions
  ScoredMap result;
  // Calculate diff between sets.
  vector<ScoredMemberView> smvec = ZDiffOp(sid, std::move(maps), &result);

  // Empty result set so return
  if (smvec.empty()) {
    rb->SendEmptyArray();
    return;
  }

  const bool with_scores = absl::EqualsIgnoreCase(args[args.size() - 1], "WITHSCORES");
  SendScoredArray(smvec, with_scores, rb);
}

void CmdZDiffStore(CmdArgParser parser, CommandContext* cmd_cntx) {
  facade::ParsedArgs args = parser.UnparsedArgs();
  vector<OpResult<vector<ScoredMap>>> maps(shard_set->size(), OpStatus::OK);
  const string_view dest_key = args[0];
  const ShardId dest_shard = Shard(dest_key, shard_set->size());

  auto cb = [&](Transaction* t, EngineShard* shard) {
    // We skip destkey if shard id matches
    const bool skip_dest_key = shard->shard_id() == dest_shard;
    maps[shard->shard_id()] = OpFetch(shard, t, skip_dest_key);
    return OpStatus::OK;
  };

  cmd_cntx->tx()->Execute(std::move(cb), false);

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  // Check shard results for WRONG_TYPE returned
  for (auto& sm_map : maps) {
    if (sm_map.status() == OpStatus::WRONG_TYPE) {
      cmd_cntx->tx()->Conclude();
      return cmd_cntx->SendError(sm_map.status());
    }
  }

  const string_view key = args[2];
  const ShardId sid = Shard(key, shard_set->size());

  // We need to have result stored and not be destructed before function ends because
  // we are passing string_view of result members to other functions
  ScoredMap result;
  // Calculate diff between sets. We stil need to write  destination key even it is empty set
  vector<ScoredMemberView> smvec = ZDiffOp(sid, std::move(maps), &result);

  auto store_cb = [&](Transaction* t, EngineShard* shard) {
    if (shard->shard_id() == dest_shard)
      ZSetFamily::OpAdd(t->GetOpArgs(shard),
                        ZSetFamily::ZParams{.override = true, .journal_update = true}, dest_key,
                        smvec);
    return OpStatus::OK;
  };

  cmd_cntx->tx()->Execute(store_cb, true);
  rb->SendLong(smvec.size());
}

void CmdZIncrBy(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  string_view key = parser.Next();
  ScoredMemberView scored_member;
  scored_member.first = parser.Next<Validated<double, NotNan<kScoreNaN>>>();
  scored_member.second = parser.Next();

  if (auto err = parser.TakeError(); err)
    return rb->SendError(err.MakeReply());

  ZSetFamily::ZParams zparams;
  zparams.flags = ZADD_IN_INCR;

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return ZSetFamily::OpAdd(t->GetOpArgs(shard), zparams, key,
                             ScoredMemberSpan{&scored_member, 1});
  };

  OpResult add_result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (add_result.status() == OpStatus::WRONG_TYPE) {
    return rb->SendError(kWrongTypeErr);
  }

  if (add_result.status() == OpStatus::SKIPPED) {
    return rb->SendNull();
  }

  if (add_result->is_nan) {
    return rb->SendError(kScoreNaN);
  }

  rb->SendDouble(add_result->new_score);
}

void CmdZInter(CmdArgParser parser, CommandContext* cmd_cntx) {
  ZBooleanOperation(std::move(parser), "zinter", false, false, cmd_cntx);
}

void CmdZInterStore(CmdArgParser parser, CommandContext* cmd_cntx) {
  ZBooleanOperation(std::move(parser), "zinterstore", false, true, cmd_cntx);
}

void CmdZInterCard(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto* builder = cmd_cntx->rb();

  parser.NextRange(1, kSyntaxErr);  // numkeys + keys, handled by the command key spec.

  uint64_t limit = 0;
  parser.Check("LIMIT", &limit);

  if (!parser.Finalize()) {
    auto err = parser.TakeError();
    if (err.type == CmdArgParser::INVALID_INT)
      return builder->SendError("limit value is not a positive integer", kSyntaxErrType);
    return builder->SendError(err.MakeReply());
  }

  vector<OpResult<ScoredMap>> maps(shard_set->size(), OpStatus::SKIPPED);

  auto cb = [&](Transaction* t, EngineShard* shard) {
    maps[shard->shard_id()] = OpInter(shard, t, "", AggType::NOOP, {}, false);
    return OpStatus::OK;
  };

  cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));

  OpResult<ScoredMap> result = IntersectResults(maps, AggType::NOOP);
  if (!result)
    return cmd_cntx->SendError(result.status());

  if (0 < limit && limit < result.value().size()) {
    return builder->SendLong(limit);
  }
  builder->SendLong(result.value().size());
}

// Generic function for ZMPop and BZMPop commands
void ZMPopGeneric(CmdArgParser parser, CommandContext* cmd_cntx, bool is_blocking) {
  auto* response_builder = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  float timeout = 0;
  if (is_blocking)
    timeout = parser.Next<ZPopTimeout>(kTimeoutNotFloatErr);

  CmdArgParser::Range keys = parser.NextRange();  // numkeys + keys, handled by the key spec.
  bool is_max = parser.MapNext("MAX", true, "MIN", false);

  int64_t count_arg = 1;
  parser.Check("COUNT", &count_arg);
  if (!parser.HasError() && (count_arg < 1 || count_arg > UINT32_MAX)) {
    cmd_cntx->SendError(kCountNotGreaterThanZeroErr);
    return;
  }

  if (!parser.Finalize()) {
    cmd_cntx->SendError(parser.TakeError().MakeReply());
    return;
  }

  // From the list of input keys, keep the first (in the order of keys in the command) key found
  // in the current shard.
  std::vector<std::optional<std::string_view>> first_found_key_per_shard_vec(shard_set->size(),
                                                                             std::nullopt);

  auto cb = [&](Transaction* t, EngineShard* shard) {
    std::optional<std::string_view> result = GetFirstNonEmptyKeyFound(shard, t);
    if (result.has_value()) {
      first_found_key_per_shard_vec[shard->shard_id()] = result;
    }
    return OpStatus::OK;
  };

  cmd_cntx->tx()->Execute(std::move(cb), false /* possibly another hop */);

  // Keep all the keys found (first only for each shard) in a set for fast lookups.
  absl::flat_hash_set<std::string_view> first_found_keys_for_shard;
  // We can have at most one result from each shard.
  first_found_keys_for_shard.reserve(std::min<size_t>(shard_set->size(), keys.size()));
  for (const auto& key : first_found_key_per_shard_vec) {
    if (!key.has_value()) {
      continue;
    }
    first_found_keys_for_shard.insert(*key);
  }

  // Now that we have the first non empty key from each shard, find the first overall first key
  // and pop elements from it.
  std::optional<std::string_view> key_to_pop = std::nullopt;
  // Find the first key (in command order) that exists and is non-empty on some shard. The
  // string_views point into the command's backing args, which outlive this call.
  for (std::string_view key : keys) {
    if (first_found_keys_for_shard.contains(key)) {
      key_to_pop = key;
      break;
    }
  }

  if (!key_to_pop.has_value() && (!is_blocking || cmd_cntx->tx()->IsMulti())) {
    cmd_cntx->tx()->Conclude();
    response_builder->SendNullArray();
    return;
  }
  // if we don't have any key to pop and it's blocking then we will block it using `WaitOnWatch`
  if (is_blocking && !key_to_pop.has_value()) {
    auto trans = cmd_cntx->tx();
    auto* cntx = cmd_cntx->server_conn_cntx();
    auto* ns = &trans->GetNamespace();

    auto limit_tp = Transaction::time_point::max();
    auto limit_ms = (unsigned)(timeout * 1000);
    if (limit_ms > 0) {
      using namespace std::chrono;
      limit_tp = steady_clock::now() + milliseconds(limit_ms);
    }
    const auto key_checker = [ns](EngineShard* owner, const DbContext& context,
                                  std::string_view key) -> KeyReadyResult {
      auto res = ns->GetDbSlice(owner->shard_id()).FindReadOnly(context, key, OBJ_ZSET);
      if (res.ok())
        return KeyReadyResult::kReady;
      if (res.status() == OpStatus::WRONG_TYPE)
        return KeyReadyResult::kNotReady;
      return KeyReadyResult::kKeyNotFound;
    };

    DCHECK(trans->IsScheduled());  // Checking if the transaction is scheduled before calling
                                   // `WaitOnWatch`
    auto status = trans->WaitOnWatch(limit_tp, Transaction::kShardArgs, key_checker, cntx);

    if (status != OpStatus::OK) {
      status == OpStatus::UNBLOCKED ? response_builder->SendError(status)
                                    : response_builder->SendNullArray();
      return;
    }

    auto cb = [&key_to_pop](Transaction* t, EngineShard* shard) {
      if (auto wake_key = t->GetWakeKey(shard->shard_id()); wake_key) {
        key_to_pop = *wake_key;
      }
      return OpStatus::OK;
    };
    trans->Execute(std::move(cb), false);
  }

  DCHECK(key_to_pop.has_value());

  // Pop elements from relevant set.
  uint32_t pop_count = static_cast<uint32_t>(count_arg);
  OpResult<ScoredArray> pop_result =
      ZPopMinMaxInternal(*key_to_pop, FilterShards::YES, pop_count, is_max, cmd_cntx->tx());

  if (pop_result.status() == OpStatus::WRONG_TYPE) {
    return response_builder->SendError(kWrongTypeErr);
  }

  LOG_IF(WARNING, !pop_result) << "Unexpected status " << pop_result.status();
  SendLabeledScoredArray(*key_to_pop, pop_result.value(), response_builder);
}

void CmdZMPop(CmdArgParser parser, CommandContext* cmd_cntx) {
  ZMPopGeneric(std::move(parser), cmd_cntx, false);
}

void CmdBZMPop(CmdArgParser parser, CommandContext* cmd_cntx) {
  ZMPopGeneric(std::move(parser), cmd_cntx, true);
}

void CmdZPopMax(CmdArgParser parser, CommandContext* cmd_cntx) {
  ZPopMinMaxFromArgs(std::move(parser), true, cmd_cntx);
}

void CmdZPopMin(CmdArgParser parser, CommandContext* cmd_cntx) {
  ZPopMinMaxFromArgs(std::move(parser), false, cmd_cntx);
}

void CmdZLexCount(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  ZSetFamily::LexInterval li;
  li.first = parser.Next(ParseLexBound);
  li.second = parser.Next(ParseLexBound);
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpLexCount(t->GetOpArgs(shard), key, li);
  };

  OpResult<unsigned> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (result.status() == OpStatus::WRONG_TYPE) {
    cmd_cntx->SendError(kWrongTypeErr);
  } else {
    cmd_cntx->SendLong(*result);
  }
}

using RangeParams = ZSetFamily::RangeParams;

void CmdZRange(CmdArgParser parser, CommandContext* cmd_cntx) {
  ZRangeGeneric(parser.UnparsedArgs(), RangeParams{}, cmd_cntx);
}

void CmdZRank(CmdArgParser parser, CommandContext* cmd_cntx) {
  ZRankGeneric(parser, false, cmd_cntx);
}

void CmdZRevRange(CmdArgParser parser, CommandContext* cmd_cntx) {
  ZRangeGeneric(parser.UnparsedArgs(), RangeParams{.reverse = true}, cmd_cntx);
}

void CmdZRangeByScore(CmdArgParser parser, CommandContext* cmd_cntx) {
  ZRangeGeneric(parser.UnparsedArgs(), RangeParams{.interval_type = RangeParams::SCORE}, cmd_cntx);
}

void CmdZRangeStore(CmdArgParser parser, CommandContext* cmd_cntx) {
  facade::ParsedArgs args = parser.UnparsedArgs();
  ZRangeGeneric(args.Tail(), RangeParams{.with_scores = true, .store_key = args.Front()}, cmd_cntx);
}

void CmdZRevRangeByScore(CmdArgParser parser, CommandContext* cmd_cntx) {
  ZRangeGeneric(parser.UnparsedArgs(),
                RangeParams{.reverse = true, .interval_type = RangeParams::SCORE}, cmd_cntx);
}

void CmdZRevRank(CmdArgParser parser, CommandContext* cmd_cntx) {
  ZRankGeneric(parser, true, cmd_cntx);
}

void CmdZRangeByLex(CmdArgParser parser, CommandContext* cmd_cntx) {
  ZRangeGeneric(parser.UnparsedArgs(), RangeParams{.interval_type = RangeParams::LEX}, cmd_cntx);
}

void CmdZRevRangeByLex(CmdArgParser parser, CommandContext* cmd_cntx) {
  ZRangeGeneric(parser.UnparsedArgs(),
                RangeParams{.reverse = true, .interval_type = RangeParams::LEX}, cmd_cntx);
}

void CmdZRemRangeByRank(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  ZSetFamily::IndexInterval ii;
  std::tie(ii.first, ii.second) = parser.Next<int64_t, int64_t>();
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  ZSetFamily::ZRangeSpec range_spec;
  range_spec.interval = ii;
  ZRemRangeGeneric(key, range_spec, cmd_cntx);
}

void CmdZRemRangeByScore(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  ZSetFamily::ScoreInterval si;
  si.first = parser.Next(ParseScoreBound);
  si.second = parser.Next(ParseScoreBound);
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  ZSetFamily::ZRangeSpec range_spec;
  range_spec.interval = si;
  ZRemRangeGeneric(key, range_spec, cmd_cntx);
}

void CmdZRemRangeByLex(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  ZSetFamily::LexInterval li;
  li.first = parser.Next(ParseLexBound);
  li.second = parser.Next(ParseLexBound);
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  ZSetFamily::ZRangeSpec range_spec;
  range_spec.interval = li;
  ZRemRangeGeneric(key, range_spec, cmd_cntx);
}

void CmdZRem(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  facade::ParsedArgs members = parser.UnparsedArgs();
  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpRem(t->GetOpArgs(shard), key, members);
  };

  OpResult<unsigned> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (result.status() == OpStatus::WRONG_TYPE) {
    cmd_cntx->SendError(kWrongTypeErr);
  } else {
    cmd_cntx->SendLong(*result);
  }
}

void CmdZRandMember(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  if (parser.UnparsedArgs().size() > 3)
    return rb->SendError(WrongNumArgsError("ZRANDMEMBER"));

  string_view key = parser.Next();

  bool is_count = parser.HasNext();
  int count = parser.NextOrDefault<int>(1);

  ZSetFamily::RangeParams params;
  params.with_scores = static_cast<bool>(parser.Check("WITHSCORES"));

  if (parser.HasNext())
    return rb->SendError(absl::StrCat("Unsupported option:", string_view(parser.Next())));

  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  if (count < -kMaxRandCount) {
    return rb->SendError(absl::StrCat("COUNT magnitude exceeds the maximum of ", kMaxRandCount));
  }

  const auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpRandMember(count, params, t->GetOpArgs(shard), key);
  };

  OpResult<ScoredArray> result = cmd_cntx->tx()->ScheduleSingleHopT(cb);
  if (result) {
    // Without a count the member is sent alone; a RESTOREd sorted set can be empty.
    if (is_count)
      SendScoredArray(result.value(), params.with_scores, rb);
    else if (result->empty())
      rb->SendNull();
    else
      rb->SendBulkString(result->front().first);
  } else if (result.status() == OpStatus::KEY_NOTFOUND) {
    if (is_count) {
      SendScoredArray(ScoredArray(), params.with_scores, rb);
    } else {
      rb->SendNull();
    }
  } else {
    cmd_cntx->SendError(result.status());
  }
}

void CmdZScore(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  string_view member = parser.Next();

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return ZSetFamily::OpScore(t->GetOpArgs(shard), key, member);
  };

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  OpResult<double> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (result.status() == OpStatus::WRONG_TYPE) {
    rb->SendError(kWrongTypeErr);
  } else if (!result) {
    rb->SendNull();
  } else {
    rb->SendDouble(*result);
  }
}

void CmdZMScore(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  OpResult<MScoreResponse> result =
      ZSetFamily::ZGetMembers(parser.UnparsedArgs(), cmd_cntx->tx(), rb);

  if (result.status() == OpStatus::WRONG_TYPE) {
    return rb->SendError(kWrongTypeErr);
  }
  rb->StartArray(result->size());  // Array return type.
  const MScoreResponse& array = result.value();
  for (const auto& p : array) {
    if (p) {
      rb->SendDouble(*p);
    } else {
      rb->SendNull();
    }
  }
}

void CmdZScan(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  uint64_t cursor = parser.Next<uint64_t>("invalid cursor");

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  OpResult<ScanOpts> ops = ScanOpts::TryFrom(parser.UnparsedArgs());
  if (!ops) {
    DVLOG(1) << "Scan invalid args - return " << ops << " to the user";
    return cmd_cntx->SendError(ops.status());
  }
  const ScanOpts& scan_op = ops.value();

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpScan(t->GetOpArgs(shard), key, &cursor, scan_op);
  };

  OpResult<StringVec> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (result.status() != OpStatus::WRONG_TYPE) {
    rb->StartArray(2);
    rb->SendBulkString(absl::StrCat(cursor));
    rb->StartArray(result->size());  // Within scan the returned page is of type array.
    for (const auto& k : *result) {
      rb->SendBulkString(k);
    }
  } else {
    cmd_cntx->SendError(result.status());
  }
}

void CmdZUnion(CmdArgParser parser, CommandContext* cmd_cntx) {
  ZBooleanOperation(std::move(parser), "zunion", true, false, cmd_cntx);
}

void CmdZUnionStore(CmdArgParser parser, CommandContext* cmd_cntx) {
  ZBooleanOperation(std::move(parser), "zunionstore", true, true, cmd_cntx);
}

}  // namespace

#define HFUNC(x) SetHandler(&Cmd##x)

LoadBlobResult ZSetFamily::LoadZiplistBlob(std::string_view blob, PrimeValue* pv) {
  unsigned char* lp = lpNew(blob.size());
  if (!ZiplistPairsConvertAndValidateIntegrity((const uint8_t*)blob.data(), blob.size(), &lp)) {
    LOG(ERROR) << "Zset ziplist integrity check failed.";
    zfree(lp);
    return LoadBlobResult::kCorrupted;
  }

  if (lpLength(lp) == 0) {
    lpFree(lp);
    return LoadBlobResult::kEmpty;
  }

  unsigned encoding = OBJ_ENCODING_LISTPACK;
  void* inner;
  if (lpBytes(lp) >= server.max_listpack_map_bytes) {
    inner = detail::SortedMap::FromListPack(CompactObj::memory_resource(), lp);
    lpFree(lp);
    encoding = OBJ_ENCODING_SKIPLIST;
  } else {
    lp = lpShrinkToFit(lp);
    inner = lp;
  }

  pv->InitRobj(OBJ_ZSET, encoding, inner);
  return LoadBlobResult::kSuccess;
}

LoadBlobResult ZSetFamily::LoadListpackBlob(std::string_view blob, bool deep, PrimeValue* pv) {
  // Validate deeply on every load path, not only RESTORE: a sorted set is read pairwise (member,
  // score), so an odd or count-mismatched listpack would later NULL-deref a missing score.
  if (!lpValidateIntegrity((uint8_t*)blob.data(), blob.size(), /*deep=*/1, nullptr, nullptr)) {
    LOG(ERROR) << "Zset listpack integrity check failed.";
    return LoadBlobResult::kCorrupted;
  }

  unsigned char* src_lp = (unsigned char*)blob.data();

  // Deep validation matched count to body, so lpLength is exact; reject an odd (unpaired) count.
  if (lpLength(src_lp) % 2 != 0) {
    LOG(ERROR) << "Zset listpack has an odd number of entries.";
    return LoadBlobResult::kCorrupted;
  }

  if (deep) {  // untrusted input only; a duplicate member is corruption
    absl::flat_hash_set<std::string> seen;
    for (uint8_t* p = lpFirst(src_lp); p; p = lpNext(src_lp, lpNext(src_lp, p))) {
      unsigned slen = 0;
      long long lval = 0;
      uint8_t* vstr = lpGetValue(p, &slen, &lval);
      std::string member = vstr ? std::string((char*)vstr, slen) : absl::StrCat(lval);
      if (!seen.insert(std::move(member)).second) {
        LOG(ERROR) << "Zset listpack has a duplicate member.";
        return LoadBlobResult::kCorrupted;
      }
    }
  }

  unsigned long long bytes = lpBytes(src_lp);
  unsigned char* lp = (uint8_t*)zmalloc(bytes);
  std::memcpy(lp, src_lp, bytes);
  pv->InitRobj(OBJ_ZSET, OBJ_ENCODING_LISTPACK, lp);
  return LoadBlobResult::kSuccess;
}

void ZSetFamily::Register(CommandRegistry* registry) {
  constexpr uint32_t kStoreMask =
      CO::JOURNALED | CO::VARIADIC_KEYS | CO::DENYOOM | CO::NO_AUTOJOURNAL;
  registry->StartFamily(acl::SORTEDSET);
  // TODO: to add support for SCRIPT for BZPOPMIN, BZPOPMAX similarly to BLPOP.
  // We break up chain into multiple calls to reduce stack usage in this function.
  *registry << CI{"ZADD", CO::FAST | CO::JOURNALED | CO::DENYOOM, -4, 1, 1}.HFUNC(ZAdd)
            << CI{"BZPOPMIN", CO::RW | CO::NOSCRIPT | CO::BLOCKING | CO::NO_AUTOJOURNAL | CO::FAST,
                  -3, 1, -2}
                   .HFUNC(BZPopMin)
            << CI{"BZPOPMAX", CO::RW | CO::NOSCRIPT | CO::BLOCKING | CO::NO_AUTOJOURNAL | CO::FAST,
                  -3, 1, -2}
                   .HFUNC(BZPopMax)
            << CI{"ZCARD", CO::FAST | CO::READONLY, 2, 1, 1}.HFUNC(ZCard)
            << CI{"ZCOUNT", CO::FAST | CO::READONLY, 4, 1, 1}.HFUNC(ZCount)
            << CI{"ZDIFF", CO::READONLY | CO::VARIADIC_KEYS, -3, 2, 2}.HFUNC(ZDiff);

  *registry << CI{"ZDIFFSTORE", kStoreMask, -4, 3, 3}.HFUNC(ZDiffStore)
            << CI{"ZINCRBY", CO::FAST | CO::RW, 4, 1, 1}.HFUNC(ZIncrBy)
            << CI{"ZINTERSTORE", kStoreMask, -4, 3, 3}.HFUNC(ZInterStore)
            << CI{"ZINTER", CO::READONLY | CO::VARIADIC_KEYS, -3, 2, 2}.HFUNC(ZInter)
            << CI{"ZINTERCARD", CO::READONLY | CO::VARIADIC_KEYS, -3, 2, 2}.HFUNC(ZInterCard)
            << CI{"ZLEXCOUNT", CO::READONLY | CO::FAST, 4, 1, 1}.HFUNC(ZLexCount)
            << CI{"ZMPOP", CO::RW | CO::VARIADIC_KEYS | CO::NO_AUTOJOURNAL, -4, 2, 2}.HFUNC(ZMPop)
            << CI{"BZMPOP", CO::RW | CO::VARIADIC_KEYS | CO::BLOCKING | CO::NO_AUTOJOURNAL, -5, 3,
                  3}
                   .HFUNC(BZMPop);

  *registry << CI{"ZPOPMAX", CO::FAST | CO::RW, -2, 1, 1}.HFUNC(ZPopMax)
            << CI{"ZPOPMIN", CO::FAST | CO::RW, -2, 1, 1}.HFUNC(ZPopMin)
            << CI{"ZREM", CO::FAST | CO::JOURNALED, -3, 1, 1}.HFUNC(ZRem)
            << CI{"ZRANGE", CO::READONLY, -4, 1, 1}.HFUNC(ZRange)
            << CI{"ZRANDMEMBER", CO::READONLY, -2, 1, 1}.HFUNC(ZRandMember)
            << CI{"ZRANK", CO::READONLY | CO::FAST, -3, 1, 1}.HFUNC(ZRank)
            << CI{"ZRANGEBYLEX", CO::READONLY, -4, 1, 1}.HFUNC(ZRangeByLex)
            << CI{"ZRANGEBYSCORE", CO::READONLY, -4, 1, 1}.HFUNC(ZRangeByScore)
            << CI{"ZRANGESTORE",
                  CO::JOURNALED | CO::DENYOOM | CO::NO_AUTOJOURNAL | CO::WRITE_KEY_OFFSET_0, -5, 1,
                  2}
                   .HFUNC(ZRangeStore);

  *registry << CI{"ZSCORE", CO::READONLY | CO::FAST, 3, 1, 1}.HFUNC(ZScore)
            << CI{"ZMSCORE", CO::READONLY | CO::FAST, -3, 1, 1}.HFUNC(ZMScore)
            << CI{"ZREMRANGEBYRANK", CO::JOURNALED, 4, 1, 1}.HFUNC(ZRemRangeByRank)
            << CI{"ZREMRANGEBYSCORE", CO::JOURNALED, 4, 1, 1}.HFUNC(ZRemRangeByScore)
            << CI{"ZREMRANGEBYLEX", CO::JOURNALED, 4, 1, 1}.HFUNC(ZRemRangeByLex)
            << CI{"ZREVRANGE", CO::READONLY, -4, 1, 1}.HFUNC(ZRevRange)
            << CI{"ZREVRANGEBYLEX", CO::READONLY, -4, 1, 1}.HFUNC(ZRevRangeByLex)
            << CI{"ZREVRANGEBYSCORE", CO::READONLY, -4, 1, 1}.HFUNC(ZRevRangeByScore)
            << CI{"ZREVRANK", CO::READONLY | CO::FAST, -3, 1, 1}.HFUNC(ZRevRank)
            << CI{"ZSCAN", CO::READONLY, -3, 1, 1}.HFUNC(ZScan)
            << CI{"ZUNION", CO::READONLY | CO::VARIADIC_KEYS, -3, 2, 2}.HFUNC(ZUnion)
            << CI{"ZUNIONSTORE", kStoreMask, -4, 3, 3}.HFUNC(ZUnionStore);
}

}  // namespace dfly
