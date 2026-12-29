// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream_family.h"

#include <absl/cleanup/cleanup.h>
#include <absl/container/flat_hash_map.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include "core/stream_node.h"

extern "C" {
#include "redis/redis_aux.h"
#include "redis/stream.h"
#include "redis/zmalloc.h"
}

#include "base/logging.h"
#include "facade/cmd_arg_parser.h"
#include "server/acl/acl_commands_def.h"
#include "server/blocking_controller.h"
#include "server/command_registry.h"
#include "server/conn_context.h"
#include "server/db_slice.h"
#include "server/engine_shard_set.h"
#include "server/error.h"
#include "server/execution_state.h"
#include "server/family_utils.h"
#include "server/namespaces.h"
#include "server/transaction.h"

namespace dfly {

using namespace facade;
using namespace std;

StreamMemTracker::StreamMemTracker() {
  start_size_ = zmalloc_used_memory_tl;
}

void StreamMemTracker::UpdateStreamSize(PrimeValue& pv) const {
  const size_t current = zmalloc_used_memory_tl;
  int64_t diff = static_cast<int64_t>(current) - static_cast<int64_t>(start_size_);
  pv.AddStreamSize(diff);
  // Under any flow we must not end up with this special value.
  DCHECK(pv.MallocUsed() != 0);
}

namespace {

// ---------------------------------------------------------------------------
// Stream helper functions (only used within stream_family)
// ---------------------------------------------------------------------------

/* Set 'id' to be its successor stream ID.
 * If 'id' is the maximal possible id, it is wrapped around to 0-0 and C_ERR
 * is returned. */
int StreamIncrID(streamID* id) {
  int ret = C_OK;
  if (id->seq == UINT64_MAX) {
    if (id->ms == UINT64_MAX) {
      id->ms = id->seq = 0;
      ret = C_ERR;
    } else {
      id->ms++;
      id->seq = 0;
    }
  } else {
    id->seq++;
  }
  return ret;
}

/* Set 'id' to be its predecessor stream ID.
 * If 'id' is the minimal possible id, it resets to UINT64_MAX and C_ERR is returned. */
int StreamDecrID(streamID* id) {
  int ret = C_OK;
  if (id->seq == 0) {
    if (id->ms == 0) {
      id->ms = id->seq = UINT64_MAX;
      ret = C_ERR;
    } else {
      id->ms--;
      id->seq = UINT64_MAX;
    }
  } else {
    id->seq--;
  }
  return ret;
}

/* Returns non-zero if the ID is 0-0. */
int StreamIDEqZero(streamID* id) {
  return !(id->ms || id->seq);
}

/* Returns true if an entry after 'id' was deleted with XDEL. A tombstone at or before 'id' does not
 * change how many entries were added after it, so the consumer group lag stays exact. Since
 * max_deleted_entry_id is the largest deleted ID, comparing against it is enough. */
bool StreamHasTombstonesAfter(stream* s, streamID* id) {
  return streamCompareID(&s->max_deleted_entry_id, id) > 0;
}

int64_t StreamTrim(stream* s, streamAddTrimArgs* args);  // defined below

/* Trims a stream by length. Returns the number of deleted items. */
int64_t StreamTrimByLength(stream* s, long long maxlen, int approx) {
  streamAddTrimArgs args = {};
  args.trim_strategy = TRIM_STRATEGY_MAXLEN;
  args.approx_trim = approx;
  args.limit = approx ? 100 * server.stream_node_max_entries : 0;
  args.maxlen = maxlen;
  return StreamTrim(s, &args);
}

/* Trims a stream by minimum ID. Returns the number of deleted items. */
int64_t StreamTrimByID(stream* s, streamID minid, int approx) {
  streamAddTrimArgs args = {};
  args.trim_strategy = TRIM_STRATEGY_MINID;
  args.approx_trim = approx;
  args.limit = approx ? 100 * server.stream_node_max_entries : 0;
  args.minid = minid;
  return StreamTrim(s, &args);
}

/* Return 1 if 'id' exists in 's' (and not marked as deleted). */
int StreamEntryExists(stream* s, streamID* id) {
  streamIterator si;
  streamIteratorStart(&si, s, id, id, 0);
  streamID myid;
  int64_t numfields;
  int found = streamIteratorGetID(&si, &myid, &numfields);
  streamIteratorStop(&si);
  if (!found)
    return 0;
  serverAssert(streamCompareID(id, &myid) == 0);
  return 1;
}

int64_t LpGetInteger(uint8_t* ele) {
  int64_t v = 0;
  int res = lpGetInteger(ele, &v);
  DCHECK(res != 0);
  return v;
}

void StreamIteratorRemoveEntry(streamIterator* si, streamID* current) {
  StreamNodeObj node(si->ri.data);
  uint8_t* lp = static_cast<uint8_t*>(si->lp);
  int64_t aux;

  int64_t flags = LpGetInteger(si->lp_flags);
  flags |= STREAM_ITEM_FLAG_DELETED;
  lp = lpReplaceInteger(lp, &si->lp_flags, flags);

  uint8_t* p = lpFirst(lp);
  aux = LpGetInteger(p);

  if (aux == 1) {
    node.Free();
    checkedRaxRemove(si->stream->rax, si->ri.key, si->ri.key_len, NULL);
  } else {
    lp = lpReplaceInteger(lp, &p, aux - 1);
    p = lpNext(lp, p);
    aux = LpGetInteger(p);
    lp = lpReplaceInteger(lp, &p, aux + 1);
    if (si->lp != lp)
      raxInsert(si->stream->rax, si->ri.key, si->ri.key_len, lp, nullptr);
    CHECK_GT(lpBytes(lp), 0u);
  }

  si->stream->length--;

  streamID start, end;
  if (si->rev) {
    streamDecodeID(si->start_key, &start);
    end = *current;
  } else {
    start = *current;
    streamDecodeID(si->end_key, &end);
  }
  streamIteratorStop(si);
  streamIteratorStart(si, si->stream, &start, &end, si->rev);
}

/* Delete the specified item ID from the stream, returning 1 if deleted. */
int StreamDeleteItem(stream* s, streamID* id) {
  int deleted = 0;
  streamIterator si;
  streamIteratorStart(&si, s, id, id, 0);
  streamID myid;
  int64_t numfields;
  if (streamIteratorGetID(&si, &myid, &numfields)) {
    StreamIteratorRemoveEntry(&si, &myid);
    deleted = 1;
  }
  streamIteratorStop(&si);
  return deleted;
}

/* Get the last valid (non-tombstone) streamID of 's'. */
void StreamLastValidID(stream* s, streamID* maxid) {
  streamIterator si;
  streamIteratorStart(&si, s, NULL, NULL, 1);
  int64_t numfields;
  if (!streamIteratorGetID(&si, maxid, &numfields) && s->length)
    serverPanic("Corrupt stream, length is %llu, but no max id", (unsigned long long)s->length);
  streamIteratorStop(&si);
}

/* Calculate the lag for a consumer group. */
long long StreamCGLag(stream* s, streamCG* cg) {
  int valid = 0;
  long long lag = 0;

  if (!s->length) {
    /* Nothing is left to read, whether entries were never added or were all removed. */
    lag = 0;
    valid = 1;
  } else if (streamCompareID(&cg->last_id, &s->first_id) < 0 &&
             streamCompareID(&s->max_deleted_entry_id, &s->first_id) < 0) {
    /* The group is behind the first entry and there are no tombstones ahead, so exactly the
     * remaining entries are unread. The counters can't tell this, because trimming unread entries
     * changes neither entries_read nor max_deleted_entry_id. */
    lag = s->length;
    valid = 1;
  } else if (cg->entries_read != SCG_INVALID_ENTRIES_READ &&
             !StreamHasTombstonesAfter(s, &cg->last_id)) {
    lag = (long long)s->entries_added - cg->entries_read;
    valid = 1;
  } else {
    long long entries_read = streamEstimateDistanceFromFirstEverEntry(s, &cg->last_id);
    if (entries_read != SCG_INVALID_ENTRIES_READ) {
      lag = (long long)s->entries_added - entries_read;
      valid = 1;
    }
  }

  if (valid) {
    return lag;
  }
  return SCG_INVALID_LAG;
}

/* Lookup the consumer group in the specified stream. */
streamCG* StreamLookupCG(stream* s, sds groupname) {
  if (s->cgroups == NULL)
    return NULL;
  void* cg = NULL;
  raxFind(s->cgroups, (unsigned char*)groupname, sdslen(groupname), &cg);
  return static_cast<streamCG*>(cg);
}

/* Lookup a consumer by name in the group 'cg'. */
streamConsumer* StreamLookupConsumer(streamCG* cg, sds name) {
  if (cg == NULL)
    return NULL;
  void* consumer = NULL;
  raxFind(cg->consumers, (unsigned char*)name, sdslen(name), &consumer);
  return static_cast<streamConsumer*>(consumer);
}

/* Delete the specified consumer from consumer group 'cg'. */
void StreamDelConsumer(streamCG* cg, streamConsumer* consumer) {
  raxIterator ri;
  raxStart(&ri, consumer->pel);
  raxSeek(&ri, "^", NULL, 0);
  while (raxNext(&ri)) {
    streamNACK* nack = static_cast<streamNACK*>(ri.data);
    raxRemove(cg->pel, ri.key, ri.key_len, NULL);
    streamFreeNACK(nack);
  }
  raxStop(&ri);

  raxRemove(cg->consumers, (unsigned char*)consumer->name, sdslen(consumer->name), NULL);
  raxFree(consumer->pel);
  sdsfree(consumer->name);
  zfree(consumer);
}

/* Get the stream ID of the edge (first or last) entry in a listpack node.
 * Returns 1 if found, 0 if the listpack is empty or invalid. */
int LpGetEdgeStreamID(uint8_t* lp, int first, streamID* master_id, streamID* edge_id) {
  if (lp == NULL)
    return 0;

  uint8_t* lp_ele;
  if (first) {
    lp_ele = lpFirst(lp);
    lp_ele = lpNext(lp, lp_ele);  // skip entry count
    lp_ele = lpNext(lp, lp_ele);  // skip deleted count
    int64_t master_fields_count = LpGetInteger(lp_ele);
    lp_ele = lpNext(lp, lp_ele);  // seek first field
    for (int64_t i = 0; i < master_fields_count; i++)
      lp_ele = lpNext(lp, lp_ele);
    lp_ele = lpNext(lp, lp_ele);
    if (lp_ele == NULL)
      return 0;
  } else {
    lp_ele = lpLast(lp);
    int64_t lp_count = LpGetInteger(lp_ele);
    if (lp_count == 0)
      return 0;
    while (lp_count--)
      lp_ele = lpPrev(lp, lp_ele);
  }

  lp_ele = lpNext(lp, lp_ele);  // seek ID (lp_ele points to 'flags')
  streamID id = *master_id;
  id.ms += LpGetInteger(lp_ele);
  lp_ele = lpNext(lp, lp_ele);
  id.seq += LpGetInteger(lp_ele);
  *edge_id = id;
  return 1;
}

/* Trim the stream 's' according to args->trim_strategy, and return the
 * number of elements removed from the stream. The 'approx' option, if non-zero,
 * specifies that the trimming must be performed in a approximated way in
 * order to maximize performances. This means that the stream may contain
 * entries with IDs < 'id' in case of MINID (or more elements than 'maxlen'
 * in case of MAXLEN), and elements are only removed if we can remove
 * a *whole* node of the radix tree. The elements are removed from the head
 * of the stream (older elements).
 *
 * The function may return zero if:
 *
 * 1) The minimal entry ID of the stream is already < 'id' (MINID); or
 * 2) The stream is already shorter or equal to the specified max length (MAXLEN); or
 * 3) The 'approx' option is true and the head node did not have enough elements
 *    to be deleted.
 *
 * args->limit is the maximum number of entries to delete. The purpose is to
 * prevent this function from taking to long.
 * If 'limit' is 0 then we do not limit the number of deleted entries.
 * Much like the 'approx', if 'limit' is smaller than the number of entries
 * that should be trimmed, there is a chance we will still have entries with
 * IDs < 'id' (or number of elements >= maxlen in case of MAXLEN).
 */
int64_t StreamTrim(stream* s, streamAddTrimArgs* args) {
  size_t maxlen = args->maxlen;
  streamID* id = &args->minid;
  int approx = args->approx_trim;
  int64_t limit = args->limit;
  int trim_strategy = args->trim_strategy;

  if (trim_strategy == TRIM_STRATEGY_NONE)
    return 0;

  raxIterator ri;
  raxStart(&ri, s->rax);
  raxSeek(&ri, "^", NULL, 0);

  int64_t deleted = 0;
  while (raxNext(&ri)) {
    if (trim_strategy == TRIM_STRATEGY_MAXLEN && s->length <= maxlen)
      break;

    StreamNodeObj node(ri.data);
    uint8_t* lp = node.GetListpack();
    CHECK_GT(node.UncompressedSize(), 0u);
    uint8_t* p = lpFirst(lp);
    int64_t entries = LpGetInteger(p);

    if (limit && (deleted + entries) > limit)
      break;

    int remove_node;
    streamID master_id = {0, 0};
    if (trim_strategy == TRIM_STRATEGY_MAXLEN) {
      remove_node = s->length - entries >= maxlen;
    } else {
      streamDecodeID(ri.key, &master_id);
      streamID last_id = {0, 0};
      LpGetEdgeStreamID(lp, 0, &master_id, &last_id);
      remove_node = streamCompareID(&last_id, id) < 0;
    }

    if (remove_node) {
      node.Free();
      checkedRaxRemove(s->rax, ri.key, ri.key_len, NULL);
      raxSeek(&ri, ">=", ri.key, ri.key_len);
      s->length -= entries;
      deleted += entries;
      continue;
    }

    if (approx)
      break;

    int64_t deleted_from_lp = 0;
    p = lpNext(lp, p);  // skip deleted field
    p = lpNext(lp, p);  // skip num-of-fields

    int64_t master_fields_count = LpGetInteger(p);
    p = lpNext(lp, p);
    for (int64_t j = 0; j < master_fields_count; j++)
      p = lpNext(lp, p);
    p = lpNext(lp, p);  // skip zero master entry terminator

    while (p) {
      uint8_t* pcopy = p;
      int64_t flags = LpGetInteger(p);
      p = lpNext(lp, p);
      int64_t to_skip;

      int64_t ms_delta = LpGetInteger(p);
      p = lpNext(lp, p);
      int64_t seq_delta = LpGetInteger(p);
      p = lpNext(lp, p);

      streamID currid = {0, 0};
      if (trim_strategy == TRIM_STRATEGY_MINID) {
        currid.ms = master_id.ms + ms_delta;
        currid.seq = master_id.seq + seq_delta;
      }

      int stop;
      if (trim_strategy == TRIM_STRATEGY_MAXLEN) {
        stop = s->length <= maxlen;
      } else {
        stop = streamCompareID(&currid, id) >= 0;
      }
      if (stop)
        break;

      if (flags & STREAM_ITEM_FLAG_SAMEFIELDS) {
        to_skip = master_fields_count;
      } else {
        to_skip = LpGetInteger(p);
        p = lpNext(lp, p);
        to_skip *= 2;
      }

      while (to_skip--)
        p = lpNext(lp, p);
      p = lpNext(lp, p);

      if (!(flags & STREAM_ITEM_FLAG_DELETED)) {
        intptr_t delta = p - lp;
        flags |= STREAM_ITEM_FLAG_DELETED;
        lp = lpReplaceInteger(lp, &pcopy, flags);
        deleted_from_lp++;
        s->length--;
        p = lp + delta;
      }
    }
    deleted += deleted_from_lp;

    p = lpFirst(lp);
    lp = lpReplaceInteger(lp, &p, entries - deleted_from_lp);
    p = lpNext(lp, p);
    int64_t marked_deleted = LpGetInteger(p);
    lp = lpReplaceInteger(lp, &p, marked_deleted + deleted_from_lp);
    raxInsert(s->rax, ri.key, ri.key_len, lp, nullptr);
    CHECK_GT(lpBytes(lp), 0u);
    break;
  }
  raxStop(&ri);

  if (s->length == 0) {
    s->first_id.ms = 0;
    s->first_id.seq = 0;
  } else if (deleted) {
    streamGetEdgeID(s, 1, 1, &s->first_id);
  }

  return deleted;
}

void FreeConsumerVoid(void* sc_) {
  streamConsumer* sc = static_cast<streamConsumer*>(sc_);
  raxFree(sc->pel);
  sdsfree(sc->name);
  zfree(sc);
}

void StreamFreeCG(streamCG* cg) {
  raxFreeWithCallback(cg->pel, zfree);
  raxFreeWithCallback(cg->consumers, FreeConsumerVoid);
  zfree(cg);
}

// ---------------------------------------------------------------------------

struct Record {
  streamID id;
  vector<pair<string, string>> kv_arr;
  uint64_t delivery_time = 0;
};

using RecordVec = vector<Record>;

using nonstd::make_unexpected;

template <typename T> using ParseResult = io::Result<T, ErrorReply>;

nonstd::unexpected_type<ErrorReply> CreateSyntaxError(std::string_view message) {
  return make_unexpected(ErrorReply{message, kSyntaxErrType});
}

struct ParsedStreamId {
  streamID val{};

  // Was an ID different than "ms-*" specified? for XADD only.
  bool has_seq = false;
  // Was an ID different than "*" specified? for XADD only.
  bool id_given = false;

  // Whether to lookup messages after the last ID in the stream. Used for XREAD
  // when using ID '$'.
  bool resolve_last_id = false;
};

struct RangeId {
  ParsedStreamId parsed_id;
  bool exclude = false;
};

struct TrimOpts {
  static constexpr int32_t kNoTrimLimit = -1;

  bool HasLimit() const {
    return limit != kNoTrimLimit;
  }

  bool IsMaxLen() const {
    return std::holds_alternative<uint32_t>(length_or_id);
  }

  uint32_t AsMaxLen() const {
    return std::get<uint32_t>(length_or_id);
  }

  const ParsedStreamId& AsMinId() const {
    return std::get<ParsedStreamId>(length_or_id);
  }

  // First is MaxLen, second is MinId.
  std::variant<uint32_t, ParsedStreamId> length_or_id;
  int32_t limit = kNoTrimLimit;
  bool approx = false;
};

struct AddOpts {
  std::optional<TrimOpts> trim_opts;
  ParsedStreamId parsed_id;
  bool no_mkstream = false;
};

/* Used to journal the XADD command.
   The actual stream ID assigned after adding may differ from the one specified in the command.
   So, for the replica, we need to specify the exact ID that was actually added. */
// Holds the verbatim XADD command args so the normal journal path can replay it with only the
// resolved stream ID substituted in. The fields (value pairs) are the tail after the stream ID.
struct AddArgsJournaler {
  ParsedArgs add_args;
  size_t stream_id_index;

  // Field/value pairs to append: everything after the stream ID.
  ParsedArgs Fields() const {
    return add_args.Tail(stream_id_index + 1);
  }

  // Builds the journal payload, substituting the resolved stream ID at stream_id_index.
  CmdArgVec BuildJournalArgs(std::string_view resolved_id) const {
    CmdArgVec res;
    res.reserve(add_args.size());
    for (size_t i = 0; i < add_args.size(); ++i)
      res.emplace_back(i == stream_id_index ? resolved_id : add_args[i]);
    return res;
  }
};

struct NACKInfo {
  streamID pel_id;
  string consumer_name;
  size_t delivery_time;
  size_t delivery_count;
};

struct ConsumerInfo {
  string name;
  mstime_t seen_time;
  mstime_t active_time;
  size_t pel_count;
  vector<NACKInfo> pending;
  size_t idle;
};

struct GroupInfo {
  string name;
  size_t consumer_size;
  size_t pending_size;
  streamID last_id;
  int64_t entries_read;
  int64_t lag;
  vector<NACKInfo> stream_nack_vec;
  vector<ConsumerInfo> consumer_info_vec;
};

using GroupInfoVec = vector<GroupInfo>;

struct StreamInfo {
  size_t length;
  size_t radix_tree_keys;
  size_t radix_tree_nodes;
  size_t groups;
  streamID recorded_first_entry_id;
  streamID last_generated_id;
  streamID max_deleted_entry_id;
  size_t entries_added;
  Record first_entry;
  Record last_entry;
  vector<Record> entries;
  GroupInfoVec cgroups;
};

enum class StreamAccessKind { kNone, kSequential, kRandom, kFetchAll };

struct RangeOpts {
  ParsedStreamId start;
  ParsedStreamId end;
  bool is_rev = false;
  uint32_t count = kuint32max;

  // readgroup range fields
  streamCG* group = nullptr;
  streamConsumer* consumer = nullptr;
  bool noack = false;

  StreamAccessKind access_kind = StreamAccessKind::kRandom;
};

void RecordStreamAccess(const OpArgs& op_args, StreamAccessKind kind) {
  auto& stats = op_args.shard->stats();
  switch (kind) {
    case StreamAccessKind::kNone:
      // No-op: skip metrics recording for internal calls
      break;
    case StreamAccessKind::kSequential:
      stats.stream_sequential_accesses++;
      break;
    case StreamAccessKind::kRandom:
      stats.stream_random_accesses++;
      break;
    case StreamAccessKind::kFetchAll:
      stats.stream_fetch_all_accesses++;
      break;
  }
}

struct StreamIDsItem {
  ParsedStreamId id;

  // Readgroup fields - id and group-consumer pair is exclusive.
  streamCG* group = nullptr;
  streamConsumer* consumer = nullptr;
  bool serve_history = false;
  bool is_consumer_new = false;
};

struct ReadOpts {
  // Contains a mapping from stream name to the starting stream ID.
  absl::flat_hash_map<string_view, StreamIDsItem> stream_ids;
  // Contains the maximum number of entries to return for each stream.
  uint32_t count = kuint32max;
  // Contains the time to block waiting for entries, or -1 if should not block.
  int64_t timeout = -1;
  size_t streams_arg = 0;

  // readgroup fields
  bool read_group = false;
  string_view group_name;
  string_view consumer_name;
  bool noack = false;
};

const char kTrimOptionConflictErr[] =
    "MAXLEN and MINID options at the same time are not compatible";
const char kInvalidStreamId[] = "Invalid stream ID specified as stream command argument";
const char kXGroupKeyNotFound[] =
    "The XGROUP subcommand requires the key to exist. "
    "Note that for CREATE you may want to use the MKSTREAM option to create "
    "an empty stream automatically.";
const char kSameStreamFound[] = "Same stream specified multiple time";

const uint32_t STREAM_LISTPACK_MAX_SIZE = 1 << 30;
const uint32_t kStreamNodeMaxBytes = 4096;
const uint32_t kStreamNodeMaxEntries = 100;
const uint32_t STREAM_LISTPACK_MAX_PRE_ALLOCATE = 4096;

string StreamIdRepr(const streamID& id) {
  return absl::StrCat(id.ms, "-", id.seq);
};

facade::ErrorReply NoGroupError(string_view key, string_view cgroup) {
  return facade::ErrorReply(
      absl::StrCat("-NOGROUP No such consumer group '", cgroup, "' for key name '", key, "'"),
      kNoGroupErrType);
}

facade::ErrorReply NoGroupOrKey(string_view key, string_view cgroup, string_view suffix = "") {
  return facade::ErrorReply(
      absl::StrCat("-NOGROUP No such key '", key, "'", " or consumer group '", cgroup, "'", suffix),
      kNoGroupErrType);
}

string LeqTopIdError(string_view cmd_name) {
  return absl::StrCat("The ID specified in ", cmd_name,
                      " is equal or smaller than the target stream top item");
}

inline const uint8_t* SafePtr(MutableSlice field) {
  return field.empty() ? reinterpret_cast<const uint8_t*>("")
                       : reinterpret_cast<const uint8_t*>(field.data());
}

// allow_auto_seq accepts XADD's "<ms>-*" form.
bool ParseID(string_view strid, bool strict, uint64_t missing_seq, bool allow_auto_seq,
             ParsedStreamId* dest) {
  if (strid.empty() || strid.size() > 127)
    return false;

  dest->id_given = true;
  dest->has_seq = true;

  /* Handle the "-" and "+" special cases. */
  if (strid == "-" || strid == "+") {
    if (strict)
      return false;

    if (strid == "-") {
      dest->val.ms = 0;
      dest->val.seq = 0;
      return true;
    }

    dest->val.ms = UINT64_MAX;
    dest->val.seq = UINT64_MAX;
    return true;
  }

  /* Parse <ms>-<seq> form. */
  streamID result{.ms = 0, .seq = missing_seq};

  size_t dash_pos = strid.find('-');
  if (!absl::SimpleAtoi(strid.substr(0, dash_pos), &result.ms))
    return false;

  if (dash_pos != string_view::npos) {
    if (dash_pos + 1 == strid.size())
      return false;

    if (allow_auto_seq && dash_pos + 2 == strid.size() && strid[dash_pos + 1] == '*') {
      result.seq = 0;
      dest->has_seq = false;
    } else if (!absl::SimpleAtoi(strid.substr(dash_pos + 1), &result.seq)) {
      return false;
    }
  }

  dest->val = result;

  return true;
}

bool ParseID(string_view strid, bool strict, uint64_t missing_seq, ParsedStreamId* dest) {
  return ParseID(strid, strict, missing_seq, false, dest);
}

enum class RangeBoundary { kStart, kEnd };
bool ParseRangeId(string_view id, RangeBoundary type, RangeId* dest) {
  if (id.empty())
    return false;
  if (id[0] == '(') {
    dest->exclude = true;
    id.remove_prefix(1);
  }
  uint64 missing_seq = type == RangeBoundary::kStart ? 0 : -1;
  return ParseID(id, dest->exclude, missing_seq, &dest->parsed_id);
}

/* This is a wrapper function for lpGet() to directly get an integer value
 * from the listpack (that may store numbers as a string), converting
 * the string if needed.
 * The `valid` argument is an optional output parameter to get an indication
 * if the record was valid, when this parameter is NULL, the function will
 * fail with an assertion. */
static inline int64_t lpGetIntegerIfValid(unsigned char* ele, int* valid) {
  int64_t v;
  unsigned char* e = lpGet(ele, &v, NULL);
  if (e == NULL) {
    if (valid)
      *valid = 1;
    return v;
  }
  /* The following code path should never be used for how listpacks work:
   * they should always be able to store an int64_t value in integer
   * encoded form. However the implementation may change. */
  long long ll;
  int ret = string2ll((char*)e, v, &ll);
  if (valid)
    *valid = ret;
  else
    serverAssert(ret != 0);
  v = ll;
  return v;
}

int64_t lpGetInteger(unsigned char* ele) {
  return lpGetIntegerIfValid(ele, NULL);
}

/* Generate the next stream item ID given the previous one. If the current
 * milliseconds Unix time is greater than the previous one, just use this
 * as time part and start with sequence part of zero. Otherwise we use the
 * previous time (and never go backward) and increment the sequence. */
void StreamNextID(uint64_t now_ms, const streamID* last_id, streamID* new_id) {
  if (now_ms > last_id->ms) {
    new_id->ms = now_ms;
    new_id->seq = 0;
  } else {
    *new_id = *last_id;
    StreamIncrID(new_id);
  }
}

/* Convert the specified stream entry ID as a 128 bit big endian number, so
 * that the IDs can be sorted lexicographically. */
inline void StreamEncodeID(uint8_t* buf, const streamID& id) {
  absl::big_endian::Store64(buf, id.ms);
  absl::big_endian::Store64(buf + 8, id.seq);
}

/* Adds a new item into the stream 's' having the specified number of
 * field-value pairs as specified in 'numfields' and stored into 'argv'.
 * Returns the new entry ID populating the 'added_id' structure.
 *
 * If 'use_id' is not NULL, the ID is not auto-generated by the function,
 * but instead the passed ID is used to add the new entry. In this case
 * adding the entry may fail as specified later in this comment.
 *
 * When 'use_id' is used alongside with a zero 'seq-given', the sequence
 * part of the passed ID is ignored and the function will attempt to use an
 * auto-generated sequence.
 *
 * The function returns 0 if the item was added, this is always true
 * if the ID was generated by the function. However the function may return
 * errors in several cases:
 * 1. If an ID was given via 'use_id', but adding it failed since the
 *    current top ID is greater or equal, it returns EDOM.
 * 2. If a size of a single element or the sum of the elements is too big to
 *    be stored into the stream. it returns ERANGE. */
int StreamAppendItem(stream* s, ParsedArgs fields, uint64_t now_ms, streamID* added_id,
                     streamID* use_id, int seq_given) {
  /* Generate the new entry ID. */
  streamID id;
  if (use_id) {
    if (seq_given) {
      id = *use_id;
    } else {
      /* The automatically generated sequence can be either zero (new
       * timestamps) or the incremented sequence of the last ID. In the
       * latter case, we need to prevent an overflow/advancing forward
       * in time. */
      if (s->last_id.ms == use_id->ms) {
        if (s->last_id.seq == UINT64_MAX) {
          return EDOM;
        }
        id = s->last_id;
        id.seq++;
      } else {
        id = *use_id;
      }
    }
  } else {
    StreamNextID(now_ms, &s->last_id, &id);
  }

  /* Check that the new ID is greater than the last entry ID
   * or return an error. Automatically generated IDs might
   * overflow (and wrap-around) when incrementing the sequence
     part. */
  if (streamCompareID(&id, &s->last_id) <= 0) {
    return EDOM;
  }

  /* Avoid overflow when trying to add an element to the stream (listpack
   * can only host up to 32bit length strings, and also a total listpack size
   * can't be bigger than 32bit length. */
  size_t totelelen = 0;
  for (size_t i = 0; i < fields.size(); i++) {
    totelelen += fields[i].size();
  }

  if (totelelen > STREAM_LISTPACK_MAX_SIZE) {
    return ERANGE;
  }

  /* Add the new entry. */
  raxIterator ri;
  raxStart(&ri, s->rax);
  raxSeek(&ri, "$", NULL, 0);

  size_t lp_bytes = 0;      /* Total bytes in the tail listpack. */
  unsigned char* lp = NULL; /* Tail listpack pointer. */

  /* We have to add the key into the radix tree in lexicographic order,
   * to do so we consider the ID as a single 128 bit number written in
   * big endian, so that the most significant bytes are the first ones. */
  uint8_t rax_key[16]; /* Key in the radix tree containing the listpack.*/
  streamID master_id;  /* ID of the master entry in the listpack. */

  uint8_t* current_node = nullptr;  // Pointer to the current tail node listpack, if any.

  if (!raxEOF(&ri)) {
    /* Get a reference to the tail node listpack. */
    current_node = StreamNodeObj(ri.data).Ptr();
    lp = current_node;
    lp_bytes = lpBytes(current_node);
    CHECK_GT(lp_bytes, 0U);
    DCHECK(ri.key_len == sizeof(rax_key));
    memcpy(rax_key, ri.key, sizeof(rax_key));
  }

  /* Create a new listpack and radix tree node if needed. Note that when
   * a new listpack is created, we populate it with a "master entry". This
   * is just a set of fields that is taken as references in order to compress
   * the stream entries that we'll add inside the listpack.
   *
   * Note that while we use the first added entry fields to create
   * the master entry, the first added entry is NOT represented in the master
   * entry, which is a stand alone object. But of course, the first entry
   * will compress well because it's used as reference.
   *
   * The master entry is composed like in the following example:
   *
   * +-------+---------+------------+---------+--/--+---------+---------+-+
   * | count | deleted | num-fields | field_1 | field_2 | ... | field_N |0|
   * +-------+---------+------------+---------+--/--+---------+---------+-+
   *
   * count and deleted just represent respectively the total number of
   * entries inside the listpack that are valid, and marked as deleted
   * (deleted flag in the entry flags set). So the total number of items
   * actually inside the listpack (both deleted and not) is count+deleted.
   *
   * The real entries will be encoded with an ID that is just the
   * millisecond and sequence difference compared to the key stored at
   * the radix tree node containing the listpack (delta encoding), and
   * if the fields of the entry are the same as the master entry fields, the
   * entry flags will specify this fact and the entry fields and number
   * of fields will be omitted (see later in the code of this function).
   *
   * The "0" entry at the end is the same as the 'lp-count' entry in the
   * regular stream entries (see below), and marks the fact that there are
   * no more entries, when we scan the stream from right to left. */

  /* First of all, check if we can append to the current macro node or
   * if we need to switch to the next one. 'lp' will be set to NULL if
   * the current node is full. */
  if (lp != NULL) {
    int new_node = 0;
    if (lp_bytes + totelelen >= kStreamNodeMaxBytes) {
      new_node = 1;
    } else if (kStreamNodeMaxEntries) {
      unsigned char* lp_ele = lpFirst(lp);
      /* Count both live entries and deleted ones. */
      int64_t count = lpGetInteger(lp_ele) + lpGetInteger(lpNext(lp, lp_ele));
      if (count >= kStreamNodeMaxEntries) {
        new_node = 1;
      }
    }

    if (new_node) {
      /* Shrink extra pre-allocated memory */
      lp = lpShrinkToFit(lp);
      if (ri.key_len != sizeof(rax_key) || memcmp(ri.key, rax_key, sizeof(rax_key)) != 0) {
        LOG(DFATAL) << "StreamAppendItem: Key mismatch";
      }
      if (lp != current_node) {
        raxInsert(s->rax, rax_key, sizeof(rax_key), lp, nullptr);
      }
      current_node = nullptr;
      lp = NULL;
    }
  }

  int flags = 0;
  unsigned numfields = fields.size() / 2;
  if (lp == NULL) {
    master_id = id;
    StreamEncodeID(rax_key, id);
    /* Create the listpack having the master entry ID and fields.
     * Pre-allocate some bytes when creating listpack to avoid realloc on
     * every XADD. Since listpack.c uses malloc_size, it'll grow in steps,
     * and won't realloc on every XADD.
     * When listpack reaches max number of entries, we'll shrink the
     * allocation to fit the data. */
    size_t prealloc = STREAM_LISTPACK_MAX_PRE_ALLOCATE;

    lp = lpNew(prealloc);
    lp = lpAppendInteger(lp, 1); /* One item, the one we are adding. */
    lp = lpAppendInteger(lp, 0); /* Zero deleted so far. */
    lp = lpAppendInteger(lp, numfields);
    for (int64_t i = 0; i < numfields; i++) {
      MutableSlice field = fields[i * 2];

      lp = lpAppend(lp, SafePtr(field), field.size());
    }
    lp = lpAppendInteger(lp, 0); /* Master entry zero terminator. */
    raxInsert(s->rax, rax_key, sizeof(rax_key), lp, nullptr);
    current_node = lp;
    /* The first entry we insert, has obviously the same fields of the
     * master entry. */
    flags |= STREAM_ITEM_FLAG_SAMEFIELDS;
  } else {  // lp != NULL
    if (ri.key_len != sizeof(rax_key) || memcmp(ri.key, rax_key, sizeof(rax_key)) != 0) {
      LOG(DFATAL) << "StreamAppendItem: Key mismatch";
    }

    /* Read the master ID from the radix tree key. */
    streamDecodeID(rax_key, &master_id);
    unsigned char* lp_ele = lpFirst(lp);

    /* Update count and skip the deleted fields. */
    int64_t count = lpGetInteger(lp_ele);
    lp = lpReplaceInteger(lp, &lp_ele, count + 1);
    lp_ele = lpNext(lp, lp_ele); /* seek deleted. */
    lp_ele = lpNext(lp, lp_ele); /* seek master entry num fields. */

    /* Check if the entry we are adding, have the same fields
     * as the master entry. */
    int64_t master_fields_count = lpGetInteger(lp_ele);
    lp_ele = lpNext(lp, lp_ele);
    if (numfields == master_fields_count) {
      int64_t i;
      for (i = 0; i < master_fields_count; i++) {
        MutableSlice field = fields[i * 2];
        int64_t e_len;
        unsigned char buf[LP_INTBUF_SIZE];
        unsigned char* e = lpGet(lp_ele, &e_len, buf);
        /* Stop if there is a mismatch. */
        if (field.size() != (size_t)e_len || memcmp(e, field.data(), e_len) != 0)
          break;
        lp_ele = lpNext(lp, lp_ele);
      }
      /* All fields are the same! We can compress the field names
       * setting a single bit in the flags. */
      if (i == master_fields_count)
        flags |= STREAM_ITEM_FLAG_SAMEFIELDS;
    }
  }

  /* Populate the listpack with the new entry. We use the following
   * encoding:
   *
   * +-----+--------+----------+-------+-------+-/-+-------+-------+--------+
   * |flags|entry-id|num-fields|field-1|value-1|...|field-N|value-N|lp-count|
   * +-----+--------+----------+-------+-------+-/-+-------+-------+--------+
   *
   * However if the SAMEFIELD flag is set, we have just to populate
   * the entry with the values, so it becomes:
   *
   * +-----+--------+-------+-/-+-------+--------+
   * |flags|entry-id|value-1|...|value-N|lp-count|
   * +-----+--------+-------+-/-+-------+--------+
   *
   * The entry-id field is actually two separated fields: the ms
   * and seq difference compared to the master entry.
   *
   * The lp-count field is a number that states the number of listpack pieces
   * that compose the entry, so that it's possible to travel the entry
   * in reverse order: we can just start from the end of the listpack, read
   * the entry, and jump back N times to seek the "flags" field to read
   * the stream full entry. */
  lp = lpAppendInteger(lp, flags);
  lp = lpAppendInteger(lp, id.ms - master_id.ms);
  lp = lpAppendInteger(lp, id.seq - master_id.seq);
  if (!(flags & STREAM_ITEM_FLAG_SAMEFIELDS))
    lp = lpAppendInteger(lp, numfields);
  for (int64_t i = 0; i < numfields; i++) {
    MutableSlice field = fields[i * 2], value = fields[i * 2 + 1];
    if (!(flags & STREAM_ITEM_FLAG_SAMEFIELDS))
      lp = lpAppend(lp, SafePtr(field), field.size());
    lp = lpAppend(lp, SafePtr(value), value.size());
  }
  /* Compute and store the lp-count field. */
  int64_t lp_count = numfields;
  lp_count += 3; /* Add the 3 fixed fields flags + ms-diff + seq-diff. */
  if (!(flags & STREAM_ITEM_FLAG_SAMEFIELDS)) {
    /* If the item is not compressed, it also has the fields other than
     * the values, and an additional num-fields field. */
    lp_count += numfields + 1;
  }
  lp = lpAppendInteger(lp, lp_count);

  /* Insert back into the tree in order to update the listpack pointer. */
  if (lp != current_node) {
    raxInsert(s->rax, rax_key, sizeof(rax_key), lp, nullptr);
  }
  s->length++;
  s->entries_added++;
  s->last_id = id;

  // Must find the last entry as we just inserted it.
  CHECK_EQ(1, raxSeek(&ri, "$", NULL, 0));
  CHECK_GT(lpBytes(lp), 0U);
  raxStop(&ri);

  if (s->length == 1)
    s->first_id = id;
  if (added_id)
    *added_id = id;

  return 0;
}

/* Create a NACK entry setting the delivery count to 1 and the delivery
 * time to the current time or test-hooked time. The NACK consumer will be
 * set to the one specified as argument of the function. */
streamNACK* StreamCreateNACK(streamConsumer* consumer, uint64_t now_ms) {
  streamNACK* nack = reinterpret_cast<streamNACK*>(zmalloc(sizeof(*nack)));
  nack->delivery_time = now_ms;
  nack->delivery_count = 1;
  nack->consumer = consumer;
  return nack;
}

std::string StreamsIdToString(streamID id) {
  return absl::StrCat(id.ms, "-", id.seq);
}

/* Return value represents the number of deleted items. */
int64_t TrimStream(const TrimOpts& opts, stream* s) {
  if (!opts.HasLimit()) {
    if (opts.IsMaxLen()) {
      return StreamTrimByLength(s, opts.AsMaxLen(), opts.approx);
    } else {
      const auto& min_id = opts.AsMinId().val;
      return StreamTrimByID(s, min_id, opts.approx);
    }
  }

  streamAddTrimArgs trim_args = {};
  trim_args.approx_trim = opts.approx;
  trim_args.limit = opts.limit;

  if (opts.IsMaxLen()) {
    trim_args.trim_strategy = TRIM_STRATEGY_MAXLEN;
    trim_args.maxlen = opts.AsMaxLen();
  } else {
    trim_args.trim_strategy = TRIM_STRATEGY_MINID;
    trim_args.minid = opts.AsMinId().val;
  }

  return StreamTrim(s, &trim_args);
}

bool JournalAsMinId(const TrimOpts& opts) {
  return opts.approx || opts.IsMaxLen();
}

OpResult<streamID> OpAdd(const OpArgs& op_args, string_view key, const AddOpts& opts,
                         AddArgsJournaler journaler) {
  ParsedArgs fields = journaler.Fields();
  DCHECK(!fields.empty() && fields.size() % 2 == 0);

  auto& db_slice = op_args.GetDbSlice();

  DbSlice::ItAndUpdater add_res;
  if (opts.no_mkstream) {
    auto res_it = db_slice.FindMutable(op_args.db_cntx, key, OBJ_STREAM);
    RETURN_ON_BAD_STATUS(res_it);
    add_res = std::move(*res_it);
  } else {
    auto op_res = db_slice.AddOrFind(op_args.db_cntx, key, OBJ_STREAM);
    RETURN_ON_BAD_STATUS(op_res);
    add_res = std::move(*op_res);
  }

  auto& it = add_res.it;

  StreamMemTracker mem_tracker;

  if (add_res.is_new) {
    stream* s = streamNew();
    it->second.InitRobj(OBJ_STREAM, OBJ_ENCODING_STREAM, s);
  }

  stream* stream_inst = (stream*)it->second.RObjPtr();

  streamID result_id;
  const auto& parsed_id = opts.parsed_id;
  streamID passed_id = parsed_id.val;
  int res = StreamAppendItem(stream_inst, fields, op_args.db_cntx.time_now_ms, &result_id,
                             parsed_id.id_given ? &passed_id : nullptr, parsed_id.has_seq);

  if (res != 0) {
    if (add_res.is_new) {
      db_slice.DelMutable(op_args.db_cntx, std::move(add_res));
    } else {
      mem_tracker.UpdateStreamSize(it->second);
    }
    if (res == ERANGE)
      return OpStatus::OUT_OF_RANGE;
    if (res == EDOM)
      return OpStatus::STREAM_ID_SMALL;

    return OpStatus::OUT_OF_MEMORY;
  }

  if (opts.trim_opts) {
    int64_t deleted_items_number = TrimStream(opts.trim_opts.value(), stream_inst);
    VLOG(2) << "Trimmed " << deleted_items_number << " items from stream " << key
            << " during the XADD command";
  }

  // Must update before RecordJournal, which can preempt and cause evictions that change
  // zmalloc_used_memory_tl, corrupting the diff computed by UpdateStreamSize.
  mem_tracker.UpdateStreamSize(it->second);

  if (op_args.shard->journal()) {
    std::string result_id_as_string = StreamsIdToString(result_id);
    const bool stream_is_empty = stream_inst->length == 0;

    if (opts.trim_opts && (stream_is_empty || JournalAsMinId(opts.trim_opts.value()))) {
      std::string last_id;

      CmdArgVec journal_args = {key};
      journal_args.reserve(fields.size() + 4);

      if (stream_is_empty) {
        // We need remove the whole stream in replica
        journal_args.emplace_back("MAXLEN"sv);
        journal_args.emplace_back("0"sv);
      } else {
        // We need to set exact MinId in the journal.
        // For this we are using new first_id from the stream
        last_id = StreamsIdToString(stream_inst->first_id);
        journal_args.emplace_back("MINID"sv);
        journal_args.emplace_back(last_id);
      }

      if (opts.no_mkstream) {
        journal_args.emplace_back("NOMKSTREAM"sv);
      }

      journal_args.emplace_back(result_id_as_string);

      for (string_view field : fields) {
        journal_args.emplace_back(field);
      }

      RecordJournal(op_args, "XADD"sv, journal_args);
    } else {
      CmdArgVec journal_args = journaler.BuildJournalArgs(result_id_as_string);
      RecordJournal(op_args, "XADD"sv, journal_args);
    }
  }

  RecordStreamAccess(op_args, StreamAccessKind::kSequential);

  auto blocking_controller = op_args.db_cntx.ns->GetBlockingController(op_args.shard->shard_id());
  if (blocking_controller) {
    blocking_controller->Awaken(op_args.db_cntx.db_index, key);
  }

  return result_id;
}

OpResult<RecordVec> OpRange(const OpArgs& op_args, string_view key, const RangeOpts& opts) {
  // It's write because we add a NACK. Relevant to XReadGroup only
  const bool is_write_command = opts.group;
  DCHECK(!is_write_command || opts.consumer);
  auto& db_slice = op_args.GetDbSlice();
  DbSlice::ItAndUpdater it;
  const CompactObj* cobj;
  if (is_write_command) {
    auto res = db_slice.FindMutable(op_args.db_cntx, key, OBJ_STREAM);
    if (!res)
      return res.status();
    it = std::move(*res);
    cobj = &it.it->second;
  } else {
    auto res = db_slice.FindReadOnly(op_args.db_cntx, key, OBJ_STREAM);
    if (!res)
      return res.status();
    cobj = &(*res)->second;
  }

  RecordVec result;

  if (opts.count == 0)
    return result;

  streamIterator si;
  int64_t numfields;
  streamID id;
  stream* s = (stream*)cobj->RObjPtr();
  streamID sstart = opts.start.val, send = opts.end.val;

  // Classify access pattern: fetch-all if start <= first_id and end is MAX.
  const bool fetch_all = s->length > 0 && streamCompareID(&sstart, &s->first_id) <= 0 &&
                         send.ms == UINT64_MAX && send.seq == UINT64_MAX;
  StreamAccessKind effective_kind = opts.access_kind;
  if (effective_kind != StreamAccessKind::kNone && fetch_all) {
    effective_kind = StreamAccessKind::kFetchAll;
  }
  RecordStreamAccess(op_args, effective_kind);

  // All entries are in range, so the result size is known.
  if (fetch_all)
    result.reserve(std::min<uint64_t>(opts.count, s->length));

  streamIteratorStart(&si, s, &sstart, &send, opts.is_rev);
  while (streamIteratorGetID(&si, &id, &numfields)) {
    Record rec;
    rec.id = id;
    rec.kv_arr.reserve(numfields);
    if (opts.group && streamCompareID(&id, &opts.group->last_id) > 0) {
      if (opts.group->entries_read != SCG_INVALID_ENTRIES_READ &&
          streamCompareID(&opts.group->last_id, &s->first_id) >= 0 &&
          !StreamHasTombstonesAfter(s, &opts.group->last_id)) {
        /* A valid counter and no tombstones in the group's last-delivered-id and the stream's
         * last-generated-id, we can increment the read counter to keep tracking the group's
         * progress. */
        opts.group->entries_read++;
      } else if (s->entries_added) {
        /* The group's counter may be invalid, so we try to obtain it. */
        opts.group->entries_read = streamEstimateDistanceFromFirstEverEntry(s, &id);
      }
      opts.group->last_id = id;
    }

    /* Emit the field-value pairs. */
    while (numfields--) {
      unsigned char *key, *value;
      int64_t key_len, value_len;
      streamIteratorGetField(&si, &key, &value, &key_len, &value_len);
      string skey(reinterpret_cast<char*>(key), key_len);
      string sval(reinterpret_cast<char*>(value), value_len);

      rec.kv_arr.emplace_back(std::move(skey), std::move(sval));
    }

    result.push_back(std::move(rec));

    // Only relevant for XREADGROUP flow. Should not trigger on XREAD which is READ only.
    if (is_write_command && !opts.noack) {
      StreamMemTracker mem_track;
      unsigned char buf[sizeof(streamID)];
      StreamEncodeID(buf, id);
      uint64_t now_ms = op_args.db_cntx.time_now_ms;

      /* Try to add a new NACK. Most of the time this will work and
       * will not require extra lookups. We'll fix the problem later
       * if we find that there is already an entry for this ID. */
      streamNACK* nack = StreamCreateNACK(opts.consumer, now_ms);
      int group_inserted = raxTryInsert(opts.group->pel, buf, sizeof(buf), nack, nullptr);

      int consumer_inserted = raxTryInsert(opts.consumer->pel, buf, sizeof(buf), nack, nullptr);

      /* Now we can check if the entry was already busy, and
       * in that case reassign the entry to the new consumer,
       * or update it if the consumer is the same as before. */
      if (group_inserted == 0) {
        streamFreeNACK(nack);
        int fres = raxFind(opts.group->pel, buf, sizeof(buf), (void**)&nack);
        DCHECK(fres);
        raxRemove(nack->consumer->pel, buf, sizeof(buf), NULL);
        LOG_IF(DFATAL, nack->consumer->pel->numnodes == 0) << "Invalid rax state";

        /* Update the consumer and NACK metadata. */
        nack->consumer = opts.consumer;
        nack->delivery_time = now_ms;
        nack->delivery_count = 1;
        /* Add the entry in the new consumer local PEL. */
        raxInsert(opts.consumer->pel, buf, sizeof(buf), nack, NULL);
      } else if (group_inserted == 1 && consumer_inserted == 0) {
        LOG(DFATAL) << "Internal error";
        return OpStatus::SKIPPED;  // ("NACK half-created. Should not be possible.");
      }
      opts.consumer->active_time = now_ms;
      result.back().delivery_time = now_ms;
      mem_track.UpdateStreamSize(it.it->second);
    }
    if (opts.count == result.size())
      break;
  }

  streamIteratorStop(&si);

  return result;
}

OpResult<RecordVec> OpRangeFromConsumerPEL(const OpArgs& op_args, string_view key,
                                           const RangeOpts& opts) {
  RecordVec result;

  if (opts.count == 0)
    return result;

  RecordStreamAccess(op_args, StreamAccessKind::kRandom);

  unsigned char start_key[sizeof(streamID)];
  unsigned char end_key[sizeof(streamID)];
  auto sstart = opts.start.val;
  auto send = opts.end.val;

  StreamEncodeID(start_key, sstart);
  StreamEncodeID(end_key, send);
  raxIterator ri;

  raxStart(&ri, opts.consumer->pel);
  raxSeek(&ri, ">=", start_key, sizeof(start_key));
  size_t ecount = 0;
  while (raxNext(&ri) && (!opts.count || ecount < opts.count)) {
    if (memcmp(ri.key, end_key, ri.key_len) > 0)
      break;
    streamID id;

    streamDecodeID(ri.key, &id);
    RangeOpts ropts;
    ropts.start.val = id;
    ropts.end.val = id;
    ropts.access_kind =
        StreamAccessKind::kNone;  // Prevent per-entry counting; already recorded above
    auto op_result = OpRange(op_args, key, ropts);
    if (!op_result || !op_result.value().size()) {
      Record rec;
      rec.id = id;
      result.push_back(rec);
    } else {
      streamNACK* nack = static_cast<streamNACK*>(ri.data);
      nack->delivery_time = op_args.db_cntx.time_now_ms;
      nack->delivery_count++;
      result.push_back(std::move(op_result.value()[0]));
    }
    ecount++;
  }
  raxStop(&ri);
  return result;
}

namespace {
// Our C-API doesn't use const, so we have to const cast.
// Only intended for read-only functions.
stream* GetReadOnlyStream(const CompactObj& cobj) {
  return const_cast<stream*>((const stream*)cobj.RObjPtr());
}

// Reassigns a pending NACK entry to a new consumer, updating the PELs of both the old and new
// consumer. If the NACK already belongs to the target consumer, this is a no-op for the PELs.
void ReassignNACKToConsumer(streamNACK* nack, streamConsumer* consumer, uint8_t* key_buf,
                            size_t key_len, uint64_t now_ms) {
  if (nack->consumer != consumer) {
    if (nack->consumer) {
      raxRemove(nack->consumer->pel, key_buf, key_len, nullptr);
      LOG_IF(DFATAL, nack->consumer->pel->numnodes == 0) << "Invalid rax state";
    }
    raxInsert(consumer->pel, key_buf, key_len, nack, nullptr);
    nack->consumer = consumer;
  }
  consumer->active_time = now_ms;
}

}  // namespace
// Returns the range response for each stream on this shard in order of
// GetShardArgs.
vector<RecordVec> OpRead(const OpArgs& op_args, const ShardArgs& shard_args, const ReadOpts& opts) {
  DCHECK(!shard_args.Empty());

  RangeOpts range_opts;
  range_opts.count = opts.count;
  range_opts.end = ParsedStreamId{.val = streamID{
                                      .ms = UINT64_MAX,
                                      .seq = UINT64_MAX,
                                  }};

  vector<RecordVec> response(shard_args.Size());
  unsigned index = 0;
  for (string_view key : shard_args) {
    const auto& sitem = opts.stream_ids.at(key);
    auto& dest = response[index++];

    // We skip, group can be empty after waking up from a blocked read
    if (!sitem.group && opts.read_group) {
      continue;
    }

    // We skip, consumers can be unresolved from FindOrAddGroupConsumers.
    if (sitem.group && !sitem.consumer) {
      continue;
    }

    range_opts.start = sitem.id;
    range_opts.group = sitem.group;
    range_opts.consumer = sitem.consumer;
    range_opts.noack = opts.noack;
    // XREAD/XREADGROUP new deliveries are sequential (fetch-all detected in OpRange).
    range_opts.access_kind = StreamAccessKind::kSequential;

    OpResult<RecordVec> range_res;

    if (sitem.serve_history)
      range_res = OpRangeFromConsumerPEL(op_args, key, range_opts);
    else
      range_res = OpRange(op_args, key, range_opts);
    if (range_res) {
      dest = std::move(range_res.value());
    }
  }

  return response;
}

OpResult<uint32_t> OpLen(const OpArgs& op_args, string_view key) {
  auto& db_slice = op_args.GetDbSlice();
  auto res_it = db_slice.FindReadOnly(op_args.db_cntx, key, OBJ_STREAM);
  RETURN_ON_BAD_STATUS(res_it);
  const CompactObj& cobj = (*res_it)->second;
  stream* s = (stream*)cobj.RObjPtr();
  return s->length;
}

OpResult<vector<GroupInfo>> OpListGroups(const DbContext& db_cntx, string_view key,
                                         EngineShard* shard) {
  auto& db_slice = db_cntx.GetDbSlice(shard->shard_id());
  auto res_it = db_slice.FindReadOnly(db_cntx, key, OBJ_STREAM);
  RETURN_ON_BAD_STATUS(res_it);

  vector<GroupInfo> result;
  const CompactObj& cobj = (*res_it)->second;
  stream* s = (stream*)cobj.RObjPtr();

  if (s->cgroups) {
    result.reserve(raxSize(s->cgroups));

    raxIterator ri;
    raxStart(&ri, s->cgroups);
    raxSeek(&ri, "^", NULL, 0);
    while (raxNext(&ri)) {
      streamCG* cg = (streamCG*)ri.data;
      GroupInfo ginfo;
      ginfo.name.assign(reinterpret_cast<char*>(ri.key), ri.key_len);
      ginfo.consumer_size = raxSize(cg->consumers);
      ginfo.pending_size = raxSize(cg->pel);
      ginfo.last_id = cg->last_id;
      ginfo.entries_read = cg->entries_read;
      ginfo.lag = StreamCGLag(s, cg);
      result.push_back(std::move(ginfo));
    }
    raxStop(&ri);
  }

  return result;
}

vector<Record> GetStreamRecords(stream* s, streamID start, streamID end, bool reverse,
                                size_t count) {
  streamIterator si;
  int64_t numfields;
  streamID id;
  size_t arraylen = 0;
  vector<Record> records;

  streamIteratorStart(&si, s, &start, &end, reverse);
  while (streamIteratorGetID(&si, &id, &numfields)) {
    Record rec;
    rec.id = id;
    rec.kv_arr.reserve(numfields);

    while (numfields--) {
      unsigned char *key, *value;
      int64_t key_len, value_len;
      streamIteratorGetField(&si, &key, &value, &key_len, &value_len);
      string skey(reinterpret_cast<char*>(key), key_len);
      string sval(reinterpret_cast<char*>(value), value_len);

      rec.kv_arr.emplace_back(std::move(skey), std::move(sval));
    }
    records.push_back(std::move(rec));
    arraylen++;
    if (count && count == arraylen)
      break;
  }

  streamIteratorStop(&si);

  return records;
}

void GetGroupPEL(stream* s, streamCG* cg, long long count, GroupInfo* ginfo) {
  vector<NACKInfo> nack_info_vec;
  long long arraylen_cg_pel = 0;
  raxIterator ri_cg_pel;
  raxStart(&ri_cg_pel, cg->pel);
  raxSeek(&ri_cg_pel, "^", NULL, 0);
  while (raxNext(&ri_cg_pel) && (!count || arraylen_cg_pel < count)) {
    streamNACK* nack = static_cast<streamNACK*>(ri_cg_pel.data);
    NACKInfo nack_info;

    streamID id;
    streamDecodeID(ri_cg_pel.key, &id);
    nack_info.pel_id = id;
    nack_info.consumer_name = nack->consumer->name;
    nack_info.delivery_time = nack->delivery_time;
    nack_info.delivery_count = nack->delivery_count;

    nack_info_vec.push_back(nack_info);
    arraylen_cg_pel++;
  }
  raxStop(&ri_cg_pel);
  ginfo->stream_nack_vec = std::move(nack_info_vec);
}

void GetConsumers(stream* s, streamCG* cg, long long count, GroupInfo* ginfo) {
  vector<ConsumerInfo> consumer_info_vec;
  raxIterator ri_consumers;
  raxStart(&ri_consumers, cg->consumers);
  raxSeek(&ri_consumers, "^", NULL, 0);
  while (raxNext(&ri_consumers)) {
    ConsumerInfo consumer_info;
    streamConsumer* consumer = static_cast<streamConsumer*>(ri_consumers.data);

    LOG_IF(DFATAL, consumer->pel->numnodes == 0) << "Invalid rax state";

    consumer_info.name = consumer->name;
    consumer_info.seen_time = consumer->seen_time;
    consumer_info.active_time = consumer->active_time;
    consumer_info.pel_count = raxSize(consumer->pel);

    /* Consumer PEL */
    long long arraylen_cpel = 0;
    raxIterator ri_cpel;
    raxStart(&ri_cpel, consumer->pel);
    raxSeek(&ri_cpel, "^", NULL, 0);
    vector<NACKInfo> consumer_pel_vec;
    while (raxNext(&ri_cpel) && (!count || arraylen_cpel < count)) {
      NACKInfo nack_info;
      streamNACK* nack = static_cast<streamNACK*>(ri_cpel.data);

      streamID id;
      streamDecodeID(ri_cpel.key, &id);
      nack_info.pel_id = id;
      nack_info.delivery_time = nack->delivery_time;
      nack_info.delivery_count = nack->delivery_count;

      consumer_pel_vec.push_back(nack_info);
      arraylen_cpel++;
    }
    consumer_info.pending = consumer_pel_vec;
    consumer_info_vec.push_back(consumer_info);
    raxStop(&ri_cpel);
  }
  raxStop(&ri_consumers);
  ginfo->consumer_info_vec = std::move(consumer_info_vec);
}

OpResult<StreamInfo> OpStreams(const DbContext& db_cntx, string_view key, EngineShard* shard,
                               int full, size_t count) {
  auto& db_slice = db_cntx.GetDbSlice(shard->shard_id());
  auto res_it = db_slice.FindReadOnly(db_cntx, key, OBJ_STREAM);
  RETURN_ON_BAD_STATUS(res_it);

  // Record access only after successful key validation
  if (full) {
    shard->stats().stream_fetch_all_accesses++;
  } else {
    shard->stats().stream_sequential_accesses++;
  }

  vector<StreamInfo> result;
  const CompactObj& cobj = (*res_it)->second;
  stream* s = (stream*)cobj.RObjPtr();

  StreamInfo sinfo;
  sinfo.length = s->length;

  sinfo.radix_tree_keys = raxSize(s->rax);
  sinfo.radix_tree_nodes = s->rax->numnodes;
  sinfo.last_generated_id = s->last_id;
  sinfo.max_deleted_entry_id = s->max_deleted_entry_id;
  sinfo.entries_added = s->entries_added;
  sinfo.recorded_first_entry_id = s->first_id;
  sinfo.groups = s->cgroups ? raxSize(s->cgroups) : 0;
  sinfo.entries = GetStreamRecords(s, s->first_id, s->last_id, false, count);

  if (full) {
    if (s->cgroups) {
      GroupInfoVec group_info_vec;

      raxIterator ri_cgroups;
      raxStart(&ri_cgroups, s->cgroups);
      raxSeek(&ri_cgroups, "^", NULL, 0);
      while (raxNext(&ri_cgroups)) {
        streamCG* cg = (streamCG*)ri_cgroups.data;
        GroupInfo ginfo;
        ginfo.name.assign(reinterpret_cast<char*>(ri_cgroups.key), ri_cgroups.key_len);
        ginfo.last_id = cg->last_id;
        ginfo.consumer_size = raxSize(cg->consumers);
        ginfo.pending_size = raxSize(cg->pel);
        ginfo.entries_read = cg->entries_read;
        ginfo.lag = StreamCGLag(s, cg);
        GetGroupPEL(s, cg, count, &ginfo);
        GetConsumers(s, cg, count, &ginfo);

        group_info_vec.push_back(ginfo);
      }
      raxStop(&ri_cgroups);

      sinfo.cgroups = group_info_vec;
    }
  } else {
    vector<Record> first_entry_vector = GetStreamRecords(s, s->first_id, s->last_id, false, 1);
    if (first_entry_vector.size() != 0) {
      sinfo.first_entry = first_entry_vector.at(0);
    }
    vector<Record> last_entry_vector = GetStreamRecords(s, s->first_id, s->last_id, true, 1);
    if (last_entry_vector.size() != 0) {
      sinfo.last_entry = last_entry_vector.at(0);
    }
  }

  return sinfo;
}

OpResult<vector<ConsumerInfo>> OpConsumers(const DbContext& db_cntx, EngineShard* shard,
                                           string_view stream_name, string_view group_name) {
  auto& db_slice = db_cntx.GetDbSlice(shard->shard_id());
  auto res_it = db_slice.FindReadOnly(db_cntx, stream_name, OBJ_STREAM);
  RETURN_ON_BAD_STATUS(res_it);

  vector<ConsumerInfo> result;
  const CompactObj& cobj = (*res_it)->second;
  stream* s = GetReadOnlyStream(cobj);
  streamCG* cg = StreamLookupCG(s, WrapSds(group_name));
  if (cg == NULL) {
    return OpStatus::INVALID_VALUE;
  }
  result.reserve(raxSize(s->cgroups));

  raxIterator ri;
  raxStart(&ri, cg->consumers);
  raxSeek(&ri, "^", NULL, 0);
  mstime_t now = db_cntx.time_now_ms;
  while (raxNext(&ri)) {
    ConsumerInfo consumer_info;
    streamConsumer* consumer = (streamConsumer*)ri.data;
    mstime_t idle = now - consumer->seen_time;
    if (idle < 0)
      idle = 0;

    consumer_info.name = consumer->name;
    consumer_info.pel_count = raxSize(consumer->pel);
    consumer_info.idle = idle;
    consumer_info.active_time = consumer->active_time;
    result.push_back(std::move(consumer_info));
  }
  raxStop(&ri);
  return result;
}

constexpr uint8_t kCreateOptMkstream = 1 << 0;

struct CreateOpts {
  string_view gname;
  string_view id;
  uint8_t flags = 0;
};

OpStatus OpCreate(const OpArgs& op_args, string_view key, const CreateOpts& opts) {
  auto& db_slice = op_args.GetDbSlice();
  auto res_it = db_slice.FindMutable(op_args.db_cntx, key, OBJ_STREAM);
  int64_t entries_read = SCG_INVALID_ENTRIES_READ;
  StreamMemTracker mem_tracker;
  bool stream_created_by_mkstream = false;
  if (!res_it) {
    // If the key doesn't exists and we have the MKSTREAM flag, we need create the stream.
    // Otherwise, we return an error.
    if (res_it.status() == OpStatus::KEY_NOTFOUND && opts.flags & kCreateOptMkstream) {
      res_it = db_slice.AddNew(op_args.db_cntx, key, PrimeValue{}, 0);
      if (!res_it)
        return res_it.status();

      stream* s = streamNew();
      res_it->it->second.InitRobj(OBJ_STREAM, OBJ_ENCODING_STREAM, s);
      stream_created_by_mkstream = true;
    } else {
      return res_it.status();
    }
  }

  CompactObj& cobj = res_it->it->second;
  stream* s = (stream*)cobj.RObjPtr();

  streamID id;
  ParsedStreamId parsed_id;
  if (opts.id == "$") {
    id = s->last_id;
  } else {
    if (ParseID(opts.id, true, 0, &parsed_id)) {
      id = parsed_id.val;
    } else {
      if (stream_created_by_mkstream) {
        db_slice.DelMutable(op_args.db_cntx, std::move(*res_it));
      }
      return OpStatus::SYNTAX_ERR;
    }
  }

  streamCG* cg = streamCreateCG(s, opts.gname.data(), opts.gname.size(), &id, entries_read);
  mem_tracker.UpdateStreamSize(res_it->it->second);
  return cg ? OpStatus::OK : OpStatus::BUSY_GROUP;
}

struct FindGroupResult {
  stream* s = nullptr;
  streamCG* cg = nullptr;
  DbSlice::ItAndUpdater it;
};

OpResult<FindGroupResult> FindGroup(const OpArgs& op_args, string_view key, string_view gname,
                                    bool skip_group = true) {
  auto& db_slice = op_args.GetDbSlice();
  auto res_it = db_slice.FindMutable(op_args.db_cntx, key, OBJ_STREAM);
  RETURN_ON_BAD_STATUS(res_it);

  CompactObj& cobj = res_it->it->second;
  auto* s = static_cast<stream*>(cobj.RObjPtr());
  auto* cg = StreamLookupCG(s, WrapSds(gname));
  if (skip_group && !cg)
    return OpStatus::SKIPPED;

  return FindGroupResult{s, cg, std::move(*res_it)};
}

// Try to get the consumer. If not found, create a new one.
streamConsumer* FindOrAddConsumer(string_view name, streamCG* cg, uint64_t now_ms,
                                  bool* is_consumer_new) {
  // Try to get the consumer. If not found, create a new one.
  auto cname = WrapSds(name);
  streamConsumer* consumer = StreamLookupConsumer(cg, cname);
  if (consumer) {
    consumer->seen_time = now_ms;
  } else {
    // TODO: notify xgroup-createconsumer event once we support stream events.
    if (is_consumer_new) {
      *is_consumer_new = true;
    }
    consumer = StreamCreateConsumer(cg, name, now_ms, SCC_DEFAULT);
  }

  return consumer;
}

// Creates the group consumer for every requested key on this shard.
void FindOrAddGroupConsumers(const OpArgs& op_args, const ShardArgs& keys, ReadOpts* opts) {
  for (string_view key : keys) {
    StreamIDsItem& sitem = opts->stream_ids.at(key);
    if (!sitem.group || sitem.consumer)
      continue;
    auto res = op_args.GetDbSlice().FindMutable(op_args.db_cntx, key, OBJ_STREAM);
    if (!res)
      continue;
    StreamMemTracker tracker;
    sitem.is_consumer_new = false;
    sitem.consumer = FindOrAddConsumer(opts->consumer_name, sitem.group,
                                       op_args.db_cntx.time_now_ms, &sitem.is_consumer_new);
    tracker.UpdateStreamSize(res->it->second);
  }
}

constexpr uint8_t kClaimForce = 1 << 0;
constexpr uint8_t kClaimJustID = 1 << 1;
constexpr uint8_t kClaimLastID = 1 << 2;

struct ClaimOpts {
  string_view group;
  string_view consumer;
  int64 min_idle_time;
  int64 delivery_time = -1;
  std::optional<uint64_t> retry;
  uint8_t flags = 0;
  int32_t count = 100;      // only for XAUTOCLAIM
  streamID start = {0, 0};  // only for XAUTOCLAIM
  streamID last_id;
};

struct ClaimInfo {
  bool justid = false;
  vector<streamID> ids;
  RecordVec records;
  streamID end_id = {0, 0};      // only for XAUTOCLAIM
  vector<streamID> deleted_ids;  // only for XAUTOCLAIM
};

// What a claim changed in the group's pending entries, journaled as its effect: idle times and
// delivery times depend on the clock, so replay must not decide them again.
struct ClaimEffects {
  struct Claimed {
    streamID id;
    uint64_t delivery_time;
    uint64_t delivery_count;
  };
  vector<Claimed> claimed;

  // Pending entries whose stream entry was deleted.
  vector<streamID> dropped;
  bool consumer_created = false;
  bool last_id_changed = false;
};

string StreamIdStr(streamID id) {
  return absl::StrCat(id.ms, "-", id.seq);
}

// Journals the effects as XCLAIM ... FORCE JUSTID with the exact delivery time and count, XACK for
// dropped entries, and XGROUP for a created consumer or a new last id, as Valkey does.
void JournalClaimEffects(const OpArgs& op_args, string_view key, string_view group,
                         string_view consumer, streamID last_id, const ClaimEffects& effects) {
  if (!op_args.shard->journal())
    return;
  string last_id_str = StreamIdStr(last_id);
  for (const ClaimEffects::Claimed& c : effects.claimed) {
    string id = StreamIdStr(c.id), time = absl::StrCat(c.delivery_time),
           count = absl::StrCat(c.delivery_count);
    string_view args[] = {key,          group, consumer, "0",      id,       "TIME",     time,
                          "RETRYCOUNT", count, "FORCE",  "JUSTID", "LASTID", last_id_str};
    RecordJournal(op_args, "XCLAIM"sv, ArgSlice{args});
  }
  for (streamID dropped : effects.dropped) {
    string id = StreamIdStr(dropped);
    string_view args[] = {key, group, id};
    RecordJournal(op_args, "XACK"sv, ArgSlice{args});
  }
  if (effects.claimed.empty() && effects.consumer_created) {
    string_view args[] = {"CREATECONSUMER", key, group, consumer};
    RecordJournal(op_args, "XGROUP"sv, ArgSlice{args});
  }
  if (effects.claimed.empty() && effects.last_id_changed) {
    string_view args[] = {"SETID", key, group, last_id_str};
    RecordJournal(op_args, "XGROUP"sv, ArgSlice{args});
  }
}

void AppendClaimResultItem(ClaimInfo& result, stream* s, streamID id) {
  int64_t numfields;
  if (result.justid) {
    result.ids.push_back(id);
    return;
  }
  streamIterator it;
  streamID cid;
  streamIteratorStart(&it, s, &id, &id, 0);
  while (streamIteratorGetID(&it, &cid, &numfields)) {
    Record rec;
    rec.id = cid;
    rec.kv_arr.reserve(numfields);

    /* Emit the field-value pairs. */
    while (numfields--) {
      unsigned char *key, *value;
      int64_t key_len, value_len;
      streamIteratorGetField(&it, &key, &value, &key_len, &value_len);
      string skey(reinterpret_cast<char*>(key), key_len);
      string sval(reinterpret_cast<char*>(value), value_len);

      rec.kv_arr.emplace_back(std::move(skey), std::move(sval));
    }
    result.records.push_back(std::move(rec));
  }
  streamIteratorStop(&it);
}

// XCLAIM key group consumer min-idle-time id
OpResult<ClaimInfo> OpClaim(const OpArgs& op_args, string_view key, const ClaimOpts& opts,
                            absl::Span<streamID> ids) {
  auto cgr_res = FindGroup(op_args, key, opts.group);
  RETURN_ON_BAD_STATUS(cgr_res);
  RecordStreamAccess(op_args, StreamAccessKind::kRandom);

  uint64_t now_ms = op_args.db_cntx.time_now_ms;
  ClaimInfo result;
  result.justid = (opts.flags & kClaimJustID);

  ClaimEffects effects;
  streamID last_id = opts.last_id;
  if (opts.flags & kClaimLastID) {
    if (streamCompareID(&last_id, &cgr_res->cg->last_id) > 0) {
      cgr_res->cg->last_id = last_id;

      // The counter describes the old cursor, see OpSetId.
      cgr_res->cg->entries_read = SCG_INVALID_ENTRIES_READ;
      effects.last_id_changed = true;
    }
  }

  StreamMemTracker tracker;

  streamConsumer* consumer =
      FindOrAddConsumer(opts.consumer, cgr_res->cg, now_ms, &effects.consumer_created);

  for (streamID id : ids) {
    std::array<uint8_t, sizeof(streamID)> buf;
    StreamEncodeID(buf.begin(), id);

    streamNACK* nack = nullptr;
    int fres = raxFind(cgr_res->cg->pel, buf.begin(), sizeof(buf), (void**)&nack);
    if (!StreamEntryExists(cgr_res->s, &id)) {
      if (fres) {
        /* Release the NACK */
        raxRemove(cgr_res->cg->pel, buf.begin(), sizeof(buf), nullptr);
        raxRemove(nack->consumer->pel, buf.begin(), sizeof(buf), nullptr);
        LOG_IF(DFATAL, nack->consumer->pel->numnodes == 0) << "Invalid rax state";
        streamFreeNACK(nack);
        effects.dropped.push_back(id);
      }
      continue;
    }

    // We didn't find a nack but the FORCE option is given.
    // Create the NACK forcefully.
    if ((opts.flags & kClaimForce) && fres == 0) {
      /* Create the NACK. */
      nack = StreamCreateNACK(nullptr, now_ms);
      raxInsert(cgr_res->cg->pel, buf.begin(), sizeof(buf), nack, nullptr);
    }

    // We found the nack, continue.
    if (nack) {
      // First check if the entry id exceeds the `min_idle_time`.
      if (nack->consumer && opts.min_idle_time) {
        mstime_t this_idle = now_ms - nack->delivery_time;
        if (this_idle < opts.min_idle_time) {
          continue;
        }
      }

      // Set the delivery time for the entry.
      nack->delivery_time = opts.delivery_time;
      /* Set the delivery attempts counter if given, otherwise
       * autoincrement unless JUSTID option provided */
      if (opts.retry) {
        nack->delivery_count = *opts.retry;
      } else if (!(opts.flags & kClaimJustID)) {
        nack->delivery_count++;
      }
      // Note: nack->consumer is NULL if we created the NACK above because of the FORCE option.
      ReassignNACKToConsumer(nack, consumer, buf.begin(), sizeof(buf), now_ms);

      /* Send the reply for this entry. */
      AppendClaimResultItem(result, cgr_res->s, id);
      effects.claimed.push_back({id, uint64_t(nack->delivery_time), nack->delivery_count});
    }
  }
  streamID group_last_id = cgr_res->cg->last_id;
  tracker.UpdateStreamSize(cgr_res->it.it->second);

  // Last: journaling may yield, and the stream may change meanwhile.
  JournalClaimEffects(op_args, key, opts.group, opts.consumer, group_last_id, effects);
  return result;
}

// XGROUP DESTROY key groupname
OpStatus OpDestroyGroup(const OpArgs& op_args, string_view key, string_view gname) {
  auto cgr_res = FindGroup(op_args, key, gname);
  RETURN_ON_BAD_STATUS(cgr_res);
  StreamMemTracker mem_tracker;

  raxRemove(cgr_res->s->cgroups, (uint8_t*)(gname.data()), gname.size(), NULL);
  StreamFreeCG(cgr_res->cg);

  mem_tracker.UpdateStreamSize(cgr_res->it.it->second);

  // Awake readers blocked on this group
  auto blocking_controller = op_args.db_cntx.ns->GetBlockingController(op_args.shard->shard_id());
  if (blocking_controller) {
    blocking_controller->Awaken(op_args.db_cntx.db_index, key);
  }

  return OpStatus::OK;
}

struct GroupConsumerPair {
  streamCG* group;
  streamConsumer* consumer;
};

struct GroupConsumerPairOpts {
  string_view group;
  string_view consumer;
};

// XGROUP CREATECONSUMER key groupname consumername
OpResult<uint32_t> OpCreateConsumer(const OpArgs& op_args, string_view key, string_view gname,
                                    string_view consumer_name) {
  auto cgroup_res = FindGroup(op_args, key, gname);
  RETURN_ON_BAD_STATUS(cgroup_res);

  StreamMemTracker mem_tracker;

  streamConsumer* consumer = StreamCreateConsumer(
      cgroup_res->cg, consumer_name, op_args.db_cntx.time_now_ms, SCC_NO_NOTIFY | SCC_NO_DIRTIFY);

  mem_tracker.UpdateStreamSize(cgroup_res->it.it->second);
  return consumer ? OpStatus::OK : OpStatus::KEY_EXISTS;
}

// XGROUP DELCONSUMER key groupname consumername
OpResult<uint32_t> OpDelConsumer(const OpArgs& op_args, string_view key, string_view gname,
                                 string_view consumer_name) {
  auto cgroup_res = FindGroup(op_args, key, gname);
  RETURN_ON_BAD_STATUS(cgroup_res);
  StreamMemTracker mem_tracker;

  long long pending = 0;
  streamConsumer* consumer = StreamLookupConsumer(cgroup_res->cg, WrapSds(consumer_name));
  if (consumer) {
    pending = raxSize(consumer->pel);
    StreamDelConsumer(cgroup_res->cg, consumer);
  }

  mem_tracker.UpdateStreamSize(cgroup_res->it.it->second);
  return pending;
}

OpStatus OpSetId(const OpArgs& op_args, string_view key, string_view gname, string_view id,
                 std::optional<int64_t> entries_read) {
  auto cgr_res = FindGroup(op_args, key, gname);
  RETURN_ON_BAD_STATUS(cgr_res);

  streamID sid;
  ParsedStreamId parsed_id;
  if (id == "$") {
    sid = cgr_res->s->last_id;
  } else {
    if (ParseID(id, true, 0, &parsed_id)) {
      sid = parsed_id.val;
    } else {
      return OpStatus::SYNTAX_ERR;
    }
  }
  cgr_res->cg->last_id = sid;

  // Like Redis, forget the old counter when ENTRIESREAD is omitted; it describes the old cursor.
  cgr_res->cg->entries_read = entries_read.value_or(SCG_INVALID_ENTRIES_READ);

  return OpStatus::OK;
}

ErrorReply OpXSetId(const OpArgs& op_args, string_view key, const streamID& sid) {
  auto& db_slice = op_args.GetDbSlice();
  auto res_it = db_slice.FindMutable(op_args.db_cntx, key, OBJ_STREAM);
  if (!res_it)
    return res_it.status();

  StreamMemTracker mem_tracker;

  PrimeValue& pv = res_it->it->second;
  stream* stream_inst = (stream*)pv.RObjPtr();
  streamID max_xdel_id{0, 0};
  streamID id = sid;

  if (streamCompareID(&id, &stream_inst->max_deleted_entry_id) < 0) {
    return ErrorReply{"The ID specified in XSETID is smaller than current max_deleted_entry_id",
                      "stream_smaller_deleted"};
  }

  /* If the stream has at least one item, we want to check that the user
   * is setting a last ID that is equal or greater than the current top
   * item, otherwise the fundamental ID monotonicity assumption is violated. */
  if (stream_inst->length > 0) {
    streamID maxid;
    StreamLastValidID(stream_inst, &maxid);

    if (streamCompareID(&id, &maxid) < 0) {
      return OpStatus::STREAM_ID_SMALL;
    }
  }

  stream_inst->last_id = sid;

  raxIterator ri;
  raxStart(&ri, stream_inst->rax);
  raxSeek(&ri, "$", NULL, 0);

  if (!raxEOF(&ri)) {
    /* Get a reference to the tail node listpack. */
    CHECK_GT(StreamNodeObj(ri.data).UncompressedSize(), 0U);
  }
  raxStop(&ri);

  if (!StreamIDEqZero(&max_xdel_id))
    stream_inst->max_deleted_entry_id = max_xdel_id;

  RecordStreamAccess(op_args, StreamAccessKind::kSequential);

  mem_tracker.UpdateStreamSize(pv);

  return OpStatus::OK;
}

OpResult<uint32_t> OpDel(const OpArgs& op_args, string_view key, absl::Span<streamID> ids) {
  auto& db_slice = op_args.GetDbSlice();
  auto res_it = db_slice.FindMutable(op_args.db_cntx, key, OBJ_STREAM);
  RETURN_ON_BAD_STATUS(res_it);

  PrimeValue& pv = res_it->it->second;
  stream* stream_inst = (stream*)pv.RObjPtr();

  uint32_t deleted = 0;
  bool first_entry = false;

  StreamMemTracker tracker;

  // Capture last_id before deletion loop for heuristic (deletion can change it)
  streamID original_last_id = stream_inst->last_id;

  for (size_t j = 0; j < ids.size(); j++) {
    streamID id = ids[j];
    if (!StreamDeleteItem(stream_inst, &id))
      continue;

    /* We want to know if the first entry in the stream was deleted
     * so we can later set the new one. */
    if (streamCompareID(&id, &stream_inst->first_id) == 0) {
      first_entry = 1;
    }
    /* Update the stream's maximal tombstone if needed. */
    if (streamCompareID(&id, &stream_inst->max_deleted_entry_id) > 0) {
      stream_inst->max_deleted_entry_id = id;
    }
    deleted++;
  }

  /* Update the stream's first ID. */
  if (deleted) {
    if (stream_inst->length == 0) {
      stream_inst->first_id.ms = 0;
      stream_inst->first_id.seq = 0;
    } else if (first_entry) {
      streamGetEdgeID(stream_inst, 1, 1, &stream_inst->first_id);
    }
    // Only update size tracking if we actually deleted something.
    // This avoids issues with memory tracking noise from other operations
    // in the same thread.
    tracker.UpdateStreamSize(pv);
  }

  // Heuristic: if any deleted ID shares ms with original last_id, it's a tail delete (sequential).
  bool is_sequential = false;
  for (size_t j = 0; j < ids.size(); j++) {
    if (ids[j].ms == original_last_id.ms) {
      is_sequential = true;
      break;
    }
  }
  RecordStreamAccess(op_args,
                     is_sequential ? StreamAccessKind::kSequential : StreamAccessKind::kRandom);

  return deleted;
}

// XACK key groupname id [id ...]
OpResult<uint32_t> OpAck(const OpArgs& op_args, string_view key, string_view gname,
                         absl::Span<streamID> ids) {
  auto res = FindGroup(op_args, key, gname, false);
  RETURN_ON_BAD_STATUS(res);

  if (res->cg == nullptr || res->s == nullptr) {
    return 0;
  }

  int acknowledged = 0;
  StreamMemTracker mem_tracker;
  for (auto& id : ids) {
    unsigned char buf[sizeof(streamID)];
    StreamEncodeID(buf, id);

    // From Redis' xackCommand's implemenation
    // Lookup the ID in the group PEL: it will have a reference to the
    // NACK structure that will have a reference to the consumer, so that
    // we are able to remove the entry from both PELs.
    streamNACK* nack = nullptr;
    int fres = raxFind(res->cg->pel, buf, sizeof(buf), (void**)&nack);
    if (fres) {
      raxRemove(res->cg->pel, buf, sizeof(buf), nullptr);
      raxRemove(nack->consumer->pel, buf, sizeof(buf), nullptr);
      streamFreeNACK(nack);
      acknowledged++;
    }
  }
  mem_tracker.UpdateStreamSize(res->it.it->second);
  return acknowledged;
}

OpResult<ClaimInfo> OpAutoClaim(const OpArgs& op_args, string_view key, const ClaimOpts& opts) {
  auto cgr_res = FindGroup(op_args, key, opts.group, false);
  RETURN_ON_BAD_STATUS(cgr_res);
  RecordStreamAccess(op_args, StreamAccessKind::kRandom);

  stream* stream = cgr_res->s;
  streamCG* group = cgr_res->cg;

  if (stream == nullptr || group == nullptr) {
    return OpStatus::KEY_NOTFOUND;
  }

  StreamMemTracker mem_tracker;

  // from Redis spec on XAutoClaim:
  // https://redis.io/commands/xautoclaim/
  // The maximum number of pending entries that the command scans is the product of
  // multiplying <count>'s value by 10 (hard-coded).
  int64_t attempts = opts.count * 10;

  unsigned char start_key[sizeof(streamID)];
  streamID start_id = opts.start;
  StreamEncodeID(start_key, start_id);
  raxIterator ri;
  raxStart(&ri, group->pel);
  raxSeek(&ri, ">=", start_key, sizeof(start_key));

  ClaimInfo result;
  result.justid = (opts.flags & kClaimJustID);

  uint64_t now_ms = op_args.db_cntx.time_now_ms;
  int count = opts.count;

  ClaimEffects effects;
  streamConsumer* consumer =
      FindOrAddConsumer(opts.consumer, group, now_ms, &effects.consumer_created);

  while (attempts-- && count && raxNext(&ri)) {
    streamNACK* nack = (streamNACK*)ri.data;

    streamID id;
    streamDecodeID(ri.key, &id);

    if (!StreamEntryExists(stream, &id)) {
      raxRemove(group->pel, ri.key, ri.key_len, nullptr);
      raxRemove(nack->consumer->pel, ri.key, ri.key_len, nullptr);
      streamFreeNACK(nack);
      result.deleted_ids.push_back(id);
      effects.dropped.push_back(id);
      raxSeek(&ri, ">=", ri.key, ri.key_len);

      count--; /* Count is a limit of the command response size. */
      continue;
    }

    if (opts.min_idle_time) {
      mstime_t this_idle = now_ms - nack->delivery_time;
      if (this_idle < opts.min_idle_time)
        continue;
    }

    nack->delivery_time = now_ms;
    if (!result.justid) {
      nack->delivery_count++;
    }
    ReassignNACKToConsumer(nack, consumer, ri.key, ri.key_len, now_ms);
    AppendClaimResultItem(result, stream, id);
    effects.claimed.push_back({id, uint64_t(nack->delivery_time), nack->delivery_count});
    count--;
  }

  raxNext(&ri);
  streamID end_id;
  if (raxEOF(&ri)) {
    end_id.ms = end_id.seq = 0;
  } else {
    streamDecodeID(ri.key, &end_id);
  }
  raxStop(&ri);
  result.end_id = end_id;

  streamID group_last_id = group->last_id;
  mem_tracker.UpdateStreamSize(cgr_res->it.it->second);

  // Last: journaling may yield, and the stream may change meanwhile.
  JournalClaimEffects(op_args, key, opts.group, opts.consumer, group_last_id, effects);
  return result;
}

struct PendingOpts {
  string_view group_name;
  std::optional<string_view> consumer_name;
  ParsedStreamId start;
  ParsedStreamId end;
  int64_t min_idle_time = 0;
  int64_t count = -1;
};

struct PendingReducedResult {
  uint64_t count = 0;
  streamID start;
  streamID end;
  vector<pair<string_view, uint64_t /* size of consumer pending list*/>> consumer_list;
};

struct PendingExtendedResult {
  streamID start;
  string_view consumer_name;
  uint64_t delivery_count;
  mstime_t elapsed;
};

using PendingExtendedResultList = std::vector<PendingExtendedResult>;
using PendingResult = std::variant<PendingReducedResult, PendingExtendedResultList>;

PendingReducedResult GetPendingReducedResult(streamCG* cg) {
  PendingReducedResult result;
  result.count = raxSize(cg->pel);
  if (!result.count) {
    return result;
  }

  raxIterator ri;

  raxStart(&ri, cg->pel);
  raxSeek(&ri, "^", nullptr, 0);
  raxNext(&ri);
  streamDecodeID(ri.key, &result.start);

  raxSeek(&ri, "$", nullptr, 0);
  raxNext(&ri);
  streamDecodeID(ri.key, &result.end);

  raxStart(&ri, cg->consumers);
  raxSeek(&ri, "^", nullptr, 0);
  while (raxNext(&ri)) {
    streamConsumer* consumer = static_cast<streamConsumer*>(ri.data);
    uint64_t pel_size = raxSize(consumer->pel);
    if (!pel_size)
      continue;

    pair<string_view, uint64_t> item;
    item.first = string_view{consumer->name, sdslen(consumer->name)};
    item.second = pel_size;
    result.consumer_list.push_back(item);
  }
  raxStop(&ri);
  return result;
}

PendingExtendedResultList GetPendingExtendedResult(uint64_t now_ms, streamCG* cg,
                                                   streamConsumer* consumer,
                                                   const PendingOpts& opts) {
  PendingExtendedResultList result;
  rax* pel = consumer ? consumer->pel : cg->pel;
  streamID sstart = opts.start.val, send = opts.end.val;
  unsigned char start_key[sizeof(streamID)];
  unsigned char end_key[sizeof(streamID)];
  raxIterator ri;

  StreamEncodeID(start_key, sstart);
  StreamEncodeID(end_key, send);
  raxStart(&ri, pel);
  raxSeek(&ri, ">=", start_key, sizeof(start_key));

  auto count = opts.count;
  while (count && raxNext(&ri)) {
    if (memcmp(ri.key, end_key, ri.key_len) > 0) {
      break;
    }
    streamNACK* nack = static_cast<streamNACK*>(ri.data);

    if (opts.min_idle_time) {
      mstime_t this_idle = now_ms - nack->delivery_time;
      if (this_idle < opts.min_idle_time) {
        continue;
      }
    }

    count--;

    /* Entry ID. */
    streamID id;
    streamDecodeID(ri.key, &id);

    /* Milliseconds elapsed since last delivery. */
    mstime_t elapsed = now_ms - nack->delivery_time;
    if (elapsed < 0) {
      elapsed = 0;
    }

    PendingExtendedResult item = {.start = id,
                                  .consumer_name = nack->consumer->name,
                                  .delivery_count = nack->delivery_count,
                                  .elapsed = elapsed};
    result.push_back(item);
  }
  raxStop(&ri);
  return result;
}

OpResult<PendingResult> OpPending(const OpArgs& op_args, string_view key, const PendingOpts& opts) {
  auto cgroup_res = FindGroup(op_args, key, opts.group_name);
  RETURN_ON_BAD_STATUS(cgroup_res);

  streamConsumer* consumer = nullptr;
  if (opts.consumer_name) {
    consumer = StreamLookupConsumer(cgroup_res->cg, WrapSds(*opts.consumer_name));
    if (!consumer)
      return PendingResult{PendingExtendedResultList{}};  // an unknown consumer owns nothing
  }

  PendingResult result;

  if (opts.count == -1) {
    result = GetPendingReducedResult(cgroup_res->cg);
  } else {
    result = GetPendingExtendedResult(op_args.db_cntx.time_now_ms, cgroup_res->cg, consumer, opts);
  }
  return result;
}

void CreateGroup(facade::CmdArgParser* parser, CommandContext* cmd_cntx) {
  auto key = parser->Next();

  CreateOpts opts;
  std::tie(opts.gname, opts.id) = parser->Next<string_view, string_view>();
  if (parser->Check("MKSTREAM")) {
    opts.flags |= kCreateOptMkstream;
  }

  RETURN_ON_PARSE_ERROR(*parser, cmd_cntx);

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpCreate(t->GetOpArgs(shard), key, opts);
  };

  OpStatus result = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));
  switch (result) {
    case OpStatus::KEY_NOTFOUND:
      return cmd_cntx->SendError(kXGroupKeyNotFound);
    case OpStatus::SYNTAX_ERR:
      return cmd_cntx->SendError(kInvalidStreamId, kSyntaxErrType);
    default:
      cmd_cntx->SendError(result);
  }
}

void DestroyGroup(facade::CmdArgParser* parser, CommandContext* cmd_cntx) {
  auto [key, gname] = parser->Next<string_view, string_view>();

  RETURN_ON_PARSE_ERROR(*parser, cmd_cntx);

  if (parser->HasNext())
    return cmd_cntx->SendError(UnknownSubCmd("DESTROY", "XGROUP"));

  auto cb = [&, &key = key, &gname = gname](Transaction* t, EngineShard* shard) {
    return OpDestroyGroup(t->GetOpArgs(shard), key, gname);
  };

  OpStatus result = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));
  switch (result) {
    case OpStatus::OK:
      return cmd_cntx->SendLong(1);
    case OpStatus::SKIPPED:
      return cmd_cntx->SendLong(0);
    case OpStatus::KEY_NOTFOUND:
      return cmd_cntx->SendError(kXGroupKeyNotFound);
    default:
      cmd_cntx->SendError(result);
  }
}

void CreateConsumer(facade::CmdArgParser* parser, CommandContext* cmd_cntx) {
  auto [key, gname, consumer] = parser->Next<string_view, string_view, string_view>();

  RETURN_ON_PARSE_ERROR(*parser, cmd_cntx);

  if (parser->HasNext())
    return cmd_cntx->SendError(UnknownSubCmd("CREATECONSUMER", "XGROUP"));

  auto cb = [&, &key = key, &gname = gname, &consumer = consumer](Transaction* t,
                                                                  EngineShard* shard) {
    return OpCreateConsumer(t->GetOpArgs(shard), key, gname, consumer);
  };
  OpResult<uint32_t> result = cmd_cntx->tx()->ScheduleSingleHopT(cb);

  switch (result.status()) {
    case OpStatus::OK:
      return cmd_cntx->SendLong(1);
    case OpStatus::KEY_EXISTS:
      return cmd_cntx->SendLong(0);
    case OpStatus::SKIPPED:
      return cmd_cntx->SendError(NoGroupError(key, gname));
    case OpStatus::KEY_NOTFOUND:
      return cmd_cntx->SendError(kXGroupKeyNotFound);
    default:
      cmd_cntx->SendError(result.status());
  }
}

void DelConsumer(facade::CmdArgParser* parser, CommandContext* cmd_cntx) {
  auto [key, gname, consumer] = parser->Next<string_view, string_view, string_view>();

  RETURN_ON_PARSE_ERROR(*parser, cmd_cntx);

  if (parser->HasNext())
    return cmd_cntx->SendError(UnknownSubCmd("DELCONSUMER", "XGROUP"));

  auto cb = [&, &key = key, &gname = gname, &consumer = consumer](Transaction* t,
                                                                  EngineShard* shard) {
    return OpDelConsumer(t->GetOpArgs(shard), key, gname, consumer);
  };

  OpResult<uint32_t> result = cmd_cntx->tx()->ScheduleSingleHopT(cb);

  switch (result.status()) {
    case OpStatus::OK:
      return cmd_cntx->SendLong(*result);
    case OpStatus::SKIPPED:
      return cmd_cntx->SendError(NoGroupError(key, gname));
    case OpStatus::KEY_NOTFOUND:
      return cmd_cntx->SendError(kXGroupKeyNotFound);
    default:
      cmd_cntx->SendError(result.status());
  }
}

void SetId(facade::CmdArgParser* parser, CommandContext* cmd_cntx) {
  auto [key, gname, id] = parser->Next<string_view, string_view, string_view>();
  std::optional<int64_t> entries_read;

  while (parser->HasNext()) {
    if (parser->Check("ENTRIESREAD") && parser->HasAtLeast(1)) {
      entries_read = parser->Next<int64>();
      if (auto err = parser->TakeError(); err || *entries_read < SCG_INVALID_ENTRIES_READ) {
        return cmd_cntx->SendError(kSyntaxErr);
      }
    } else {
      return cmd_cntx->SendError(kSyntaxErr);
    }
  }

  RETURN_ON_PARSE_ERROR(*parser, cmd_cntx);

  auto cb = [&, &key = key, &gname = gname, &id = id](Transaction* t, EngineShard* shard) {
    return OpSetId(t->GetOpArgs(shard), key, gname, id, entries_read);
  };

  OpStatus result = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));
  switch (result) {
    case OpStatus::SKIPPED:
      return cmd_cntx->SendError(NoGroupError(key, gname));
    case OpStatus::KEY_NOTFOUND:
      return cmd_cntx->SendError(kXGroupKeyNotFound);
    case OpStatus::SYNTAX_ERR:
      return cmd_cntx->SendError(kInvalidStreamId, kSyntaxErrType);
    default:
      cmd_cntx->SendError(result);
  }
}

void XGroupHelp(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view help_arr[] = {"XGROUP <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                            "CREATE <key> <groupname> <id|$> [option]",
                            "    Create a new consumer group. Options are:",
                            "    * MKSTREAM",
                            "      Create the empty stream if it does not exist.",
                            "    * ENTRIESREAD entries_read",
                            "      Set the group's entries_read counter (internal use).",
                            "CREATECONSUMER <key> <groupname> <consumer>",
                            "    Create a new consumer in the specified group.",
                            "DELCONSUMER <key> <groupname> <consumer>",
                            "    Remove the specified consumer.",
                            "DESTROY <key> <groupname>",
                            "    Remove the specified group.",
                            "SETID <key> <groupname> <id|$> [ENTRIESREAD entries_read]",
                            "    Set the current group ID and entries_read counter.",
                            "HELP",
                            "    Print this help."};
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  return rb->SendSimpleStrArr(help_arr);
}

OpResult<int64_t> OpTrim(const OpArgs& op_args, std::string_view key, const TrimOpts& opts,
                         bool journal_as_minid) {
  auto& db_slice = op_args.GetDbSlice();
  auto res_it = db_slice.FindMutable(op_args.db_cntx, key, OBJ_STREAM);
  if (!res_it) {
    if (res_it.status() == OpStatus::KEY_NOTFOUND) {
      return 0;
    }
    return res_it.status();
  }

  PrimeValue& pv = res_it->it->second;
  stream* s = (stream*)pv.RObjPtr();

  StreamMemTracker mem_tracker;

  int64_t deleted_items_number = TrimStream(opts, s);

  RecordStreamAccess(op_args, StreamAccessKind::kSequential);

  mem_tracker.UpdateStreamSize(pv);

  if (op_args.shard->journal() && journal_as_minid) {
    const bool stream_is_empty = s->length == 0;
    if (stream_is_empty) {
      // We need remove the whole stream in replica
      RecordJournal(op_args, "XTRIM"sv, ArgSlice{key, "MAXLEN"sv, "0"sv});
    } else {
      // We need to set exact MinId in the journal.
      // For this we are using new first_id from the stream
      std::string last_id = StreamsIdToString(s->first_id);
      RecordJournal(op_args, "XTRIM"sv, ArgSlice{key, "MINID"sv, last_id});
    }
  }

  return deleted_items_number;
}

ParseResult<TrimOpts> ParseTrimOpts(bool max_len, CmdArgParser* parser) {
  TrimOpts opts;
  opts.approx = parser->Check("~");
  if (!opts.approx) {
    parser->Check("=");
  }

  if (max_len) {
    opts.length_or_id = parser->Next<uint32_t>();
  } else {
    ParsedStreamId parsed_id;
    if (!ParseID(parser->Next(), true, 0, &parsed_id)) {
      return CreateSyntaxError(kInvalidStreamId);
    }

    opts.length_or_id = parsed_id;  // trivial copy
  }

  if (parser->Check("LIMIT")) {
    if (!opts.approx) {
      return CreateSyntaxError(kSyntaxErr);
    }

    opts.limit = parser->Next<uint32_t>();
  }

  return opts;
}

ParseResult<TrimOpts> ParseTrimOpts(CmdArgParser* parser) {
  bool max_len = parser->Check("MAXLEN");
  if (!max_len && !parser->Check("MINID")) {
    return CreateSyntaxError(kSyntaxErr);
  }

  auto res = ParseTrimOpts(max_len, parser);

  if (parser->Check("MAXLEN") || parser->Check("MINID")) {
    return CreateSyntaxError(kTrimOptionConflictErr);
  }

  return res;
}

ParseResult<AddOpts> ParseAddOpts(CmdArgParser* parser) {
  AddOpts opts;
  while (parser->HasNext()) {
    if (parser->Check("NOMKSTREAM")) {
      opts.no_mkstream = true;
      continue;
    }

    bool max_len = parser->Check("MAXLEN");
    if (max_len || parser->Check("MINID")) {
      if (opts.trim_opts) {
        return CreateSyntaxError(kTrimOptionConflictErr);
      }

      auto trim_opts = ParseTrimOpts(max_len, parser);
      if (!trim_opts) {
        return make_unexpected(trim_opts.error());
      }

      opts.trim_opts = trim_opts.value();  // trivial copy
    } else {
      // It is StreamId
      std::string_view id = parser->Next();
      if (id != "*" && !ParseID(id, true, 0, /*allow_auto_seq=*/true, &opts.parsed_id)) {
        return CreateSyntaxError(kInvalidStreamId);
      }
      break;
    }
  }

  return opts;
}

struct StreamReplies {
  explicit StreamReplies(SinkReplyBuilder* rb) : rb{static_cast<RedisReplyBuilder*>(rb)} {
    DCHECK(dynamic_cast<RedisReplyBuilder*>(rb));
  }

  void SendRecord(const Record& record) const {
    rb->StartArray(2);
    rb->SendBulkString(StreamIdRepr(record.id));

    // Every stream entry has fields, so none means a pending entry deleted from the stream.
    if (record.kv_arr.empty())
      return rb->SendNullArray();
    rb->StartArray(record.kv_arr.size() * 2);
    for (const auto& k_v : record.kv_arr) {
      rb->SendBulkString(k_v.first);
      rb->SendBulkString(k_v.second);
    }
  }

  void SendIDs(absl::Span<const streamID> ids) const {
    rb->StartArray(ids.size());
    for (auto id : ids)
      rb->SendBulkString(StreamIdRepr(id));
  }

  void SendRecords(absl::Span<const Record> records) const {
    rb->StartArray(records.size());
    for (const auto& record : records)
      SendRecord(record);
  }

  void SendStreamRecords(string_view key, absl::Span<const Record> records) const {
    rb->SendBulkString(key);
    SendRecords(records);
  }

  void SendClaimInfo(const ClaimInfo& ci) const {
    if (ci.justid) {
      SendIDs(ci.ids);
    } else {
      SendRecords(ci.records);
    }
  }

  RedisReplyBuilder* rb;
};

std::optional<ReadOpts> ParseReadArgsOrReply(ParsedArgs args, bool read_group,
                                             SinkReplyBuilder* builder) {
  size_t streams_count = 0;

  ReadOpts opts;
  opts.read_group = read_group;
  size_t id_indx = 0;

  if (opts.read_group) {
    string arg = absl::AsciiStrToUpper(args[id_indx]);

    if (arg.size() - 1 < 2) {
      builder->SendError(kSyntaxErr);
      return std::nullopt;
    }

    if (arg != "GROUP") {
      const auto m = "Missing 'GROUP' in 'XREADGROUP' command";
      builder->SendError(m, kSyntaxErr);
      return std::nullopt;
    }
    id_indx++;
    opts.group_name = args[id_indx];
    opts.consumer_name = args[++id_indx];
    id_indx++;
  }

  for (; id_indx < args.size(); ++id_indx) {
    string arg = absl::AsciiStrToUpper(args[id_indx]);

    bool remaining_args = args.size() - id_indx - 1 > 0;
    if (arg == "BLOCK" && remaining_args) {
      id_indx++;
      arg = args[id_indx];
      if (!absl::SimpleAtoi(arg, &opts.timeout)) {
        builder->SendError(kInvalidIntErr);
        return std::nullopt;
      }
    } else if (arg == "COUNT" && remaining_args) {
      id_indx++;
      arg = args[id_indx];
      if (!absl::SimpleAtoi(arg, &opts.count)) {
        builder->SendError(kInvalidIntErr);
        return std::nullopt;
      }
    } else if (opts.read_group && arg == "NOACK") {
      opts.noack = true;
    } else if (arg == "STREAMS" && remaining_args) {
      opts.streams_arg = id_indx + 1;

      size_t pair_count = args.size() - opts.streams_arg;
      if ((pair_count % 2) != 0) {
        const char* cmd_name = read_group ? "xreadgroup" : "xread";
        const char* symbol = read_group ? ">" : "$";
        const auto msg = absl::StrCat("Unbalanced '", cmd_name,
                                      "' list of streams: for each stream key an ID or '", symbol,
                                      "' must be specified");
        builder->SendError(msg, kSyntaxErr);
        return std::nullopt;
      }
      streams_count = pair_count / 2;
      break;
    } else {
      builder->SendError(kSyntaxErr);
      return std::nullopt;
    }
  }

  // STREAMS option is required.
  if (opts.streams_arg == 0) {
    builder->SendError(kSyntaxErr);
    return std::nullopt;
  }

  opts.stream_ids.reserve(streams_count);

  // Parse the stream IDs.
  for (size_t i = opts.streams_arg + streams_count; i < args.size(); i++) {
    string_view key = args[i - streams_count];
    string_view idstr = args[i];

    StreamIDsItem sitem;
    ParsedStreamId id;

    if (idstr == "$") {
      // Set ID to 0 so if the ID cannot be resolved (when the stream doesn't
      // exist) it takes the first entry added.
      if (opts.read_group) {
        builder->SendError("The $ can be specified only when calling XREAD.", kSyntaxErr);
        return std::nullopt;
      }
      id.val.ms = 0;
      id.val.seq = 0;
      id.resolve_last_id = true;
      sitem.id = id;
      auto [_, is_inserted] = opts.stream_ids.emplace(key, sitem);
      if (!is_inserted) {
        builder->SendError(kSameStreamFound);
        return std::nullopt;
      }
      continue;
    }

    if (idstr == ">") {
      if (!opts.read_group) {
        builder->SendError(
            "The > ID can be specified only when calling XREADGROUP using the GROUP <group> "
            "<consumer> option.",
            kSyntaxErr);
        return std::nullopt;
      }
      id.val.ms = UINT64_MAX;
      id.val.seq = UINT64_MAX;
      sitem.id = id;
      auto [_, is_inserted] = opts.stream_ids.emplace(key, sitem);
      if (!is_inserted) {
        builder->SendError(kSameStreamFound);
        return std::nullopt;
      }
      continue;
    }

    if (!ParseID(idstr, true, 0, &id)) {
      builder->SendError(kInvalidStreamId, kSyntaxErrType);
      return std::nullopt;
    }

    // We only include messages with IDs greater than start so increment the
    // starting ID.
    StreamIncrID(&id.val);
    sitem.id = id;
    auto [_, is_inserted] = opts.stream_ids.emplace(key, sitem);
    if (!is_inserted) {
      builder->SendError(kSameStreamFound);
      return std::nullopt;
    }
  }
  return opts;
}

void XRangeGeneric(std::string_view key, std::string_view start, std::string_view end,
                   ParsedArgs args, bool is_rev, CommandContext* cmd_cntx) {
  RangeOpts range_opts;
  RangeId rs, re;

  if (!ParseRangeId(start, RangeBoundary::kStart, &rs) ||
      !ParseRangeId(end, RangeBoundary::kEnd, &re)) {
    return cmd_cntx->SendError(kInvalidStreamId, kSyntaxErrType);
  }

  if (rs.exclude && StreamIncrID(&rs.parsed_id.val) != C_OK) {
    return cmd_cntx->SendError("invalid start ID for the interval", kSyntaxErrType);
  }

  if (re.exclude && StreamDecrID(&re.parsed_id.val) != C_OK) {
    return cmd_cntx->SendError("invalid end ID for the interval", kSyntaxErrType);
  }

  if (!args.empty()) {
    if (args.size() != 2) {
      return cmd_cntx->SendError(WrongNumArgsError("XRANGE"), kSyntaxErrType);
    }

    string opt = absl::AsciiStrToUpper(args[0]);
    string_view val = args[1];

    if (opt != "COUNT" || !absl::SimpleAtoi(val, &range_opts.count)) {
      return cmd_cntx->SendError(kSyntaxErr);
    }
  }

  range_opts.start = rs.parsed_id;
  range_opts.end = re.parsed_id;
  range_opts.is_rev = is_rev;

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpRange(t->GetOpArgs(shard), key, range_opts);
  };

  OpResult<RecordVec> result = cmd_cntx->tx()->ScheduleSingleHopT(cb);
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  if (result) {
    SinkReplyBuilder::ReplyAggregator agg(rb);
    StreamReplies{rb}.SendRecords(*result);
    return;
  }

  if (result.status() == OpStatus::KEY_NOTFOUND) {
    return rb->SendEmptyArray();
  }
  return cmd_cntx->SendError(result.status());
}

void JournalConsumerCreationIfNeeded(OpArgs op_args, const ReadOpts& opts, std::string_view key) {
  const bool is_consumer_new = opts.stream_ids.at(key).is_consumer_new;

  if (!op_args.shard->journal() || !is_consumer_new) {
    return;
  }

  CmdArgVec args = {"CREATECONSUMER", key, opts.group_name, opts.consumer_name};
  RecordJournal(op_args, "XGROUP"sv, args);
}

// Valkey 7.2.11:
// --------------
// If the consumer was created but nothing was read the consumer is *not* deleted
// and XINFO should show it. If NOACK is used, consumer creation is replicated
// but ignored when NOACK is omitted.
// Journal rewrites for when reading via `>`:
// * without noack -> xclaim + xgroup setid
// * with noack -> xgroup createconsumer +  xgroup setid
//
// Redis 7.0.15:
// --------------
// Redis deletes the consumer in case the stream is empty and nothing
// was read even if the command blocks. On the later case, after
// unblocking, the consumer is created again and its side effects are
// replicated similar to what described above.
//
// Dragonfly simply propagates consumer creation but does not roll back consumer
// creation.
void JournalXReadGroupIfNeeded(OpArgs op_args, const ReadOpts& opts, const RecordVec& records,
                               std::string_view key) {
  if (!op_args.shard->journal() || !opts.read_group || records.empty()) {
    return;
  }

  const auto& sitem = opts.stream_ids.at(key);
  const bool serve_history = sitem.serve_history;

  if (serve_history) {
    return;
  }

  // If NOACK is *not* set we add entries to PEL. Consumer is created as a side
  // effect of XCLAIM.
  if (!opts.noack) {
    for (auto& record : records) {
      auto id = absl::StrCat(record.id.ms, "-", record.id.seq);
      auto deliv_time = absl::StrCat(record.delivery_time);
      CmdArgVec journal_args = {
          key, opts.group_name, opts.consumer_name, "0",      id, "TIME", deliv_time, "RETRYCOUNT",
          "1", "FORCE",         "JUSTID",           "LASTID", id};

      RecordJournal(op_args, "XCLAIM"sv, journal_args);
    }
  }

  auto id = absl::StrCat(records.back().id.ms, "-", records.back().id.seq);
  auto entries_read = absl::StrCat(sitem.group->entries_read);
  CmdArgVec journal_args = {"SETID", key, opts.group_name, id, "ENTRIESREAD", entries_read};
  RecordJournal(op_args, "XGROUP"sv, journal_args);
}

// Replies to XREAD/XREADGROUP with the records read per stream, indexed by the stream's position
// among the STREAMS arguments. Streams without records are omitted unless include_empty is set.
void SendReadReply(ParsedArgs args, const ReadOpts& opts, absl::Span<const RecordVec> results,
                   bool include_empty, RedisReplyBuilder* rb) {
  size_t num_streams = 0;
  for (const RecordVec& records : results)
    num_streams += include_empty || !records.empty();

  SinkReplyBuilder::ReplyAggregator agg(rb);
  if (rb->IsResp3())
    rb->StartCollection(num_streams, CollectionType::MAP);
  else
    rb->StartArray(num_streams);

  for (size_t i = 0; i < results.size(); ++i) {
    if (!include_empty && results[i].empty())
      continue;
    if (!rb->IsResp3())
      rb->StartArray(2);
    StreamReplies{rb}.SendStreamRecords(args[i + opts.streams_arg], results[i]);
  }
}

// Set is_consumer_new to true if the consumer is created. Only relevant for,
// when XReadBlock is called from XREADGROUP command.
void XReadBlock(ParsedArgs args, ReadOpts* opts, Transaction* tx, SinkReplyBuilder* builder,
                ConnectionContext* cntx) {
  // If BLOCK is not set just return an empty array as there are no resolvable
  // entries.
  auto* rb = static_cast<RedisReplyBuilder*>(builder);
  if (opts->timeout == -1 || tx->IsMulti()) {
    // Close the transaction and release locks.
    tx->Conclude();
    return rb->SendNullArray();
  }

  auto tp = (opts->timeout) ? chrono::steady_clock::now() + chrono::milliseconds(opts->timeout)
                            : Transaction::time_point::max();

  const auto key_checker = [opts](EngineShard* owner, const DbContext& context,
                                  std::string_view key) -> KeyReadyResult {
    auto& db_slice = context.GetDbSlice(owner->shard_id());
    auto res_it = db_slice.FindReadOnly(context, key, OBJ_STREAM);
    if (!res_it.ok()) {
      // A blocked XREADGROUP must revalidate when its key is no longer a stream. The wake path
      // distinguishes a missing stream (NOGROUP) from a non-stream value (WRONGTYPE). A plain
      // XREAD keeps waiting for the stream to be recreated.
      // TODO: Make kKeyNotFound a per-waiter result in BlockingController. It currently
      // short-circuits the whole queue, allowing a blocked XREAD to hide a later XREADGROUP
      // waiter. Return kNotReady until the controller handles heterogeneous queues.
      return opts->read_group ? KeyReadyResult::kReady : KeyReadyResult::kNotReady;
    }

    StreamIDsItem& sitem = opts->stream_ids.at(key);
    const CompactObj& cobj = (*res_it)->second;
    stream* s = GetReadOnlyStream(cobj);

    // Update group pointer and check it's validity
    if (opts->read_group) {
      sitem.group = StreamLookupCG(s, WrapSds(opts->group_name));
      if (!sitem.group)
        return KeyReadyResult::kReady;  // abort
    }

    // An empty stream has nothing to serve: s->last_id only records the last generated id and
    // survives XDEL, XTRIM and metadata-only XSETID.
    if (!s->length)
      return KeyReadyResult::kNotReady;

    streamID last_id;
    StreamLastValidID(s, &last_id);

    // XREADGROUP only blocks on '>', which asks for entries the group has not delivered yet.
    // XREAD blocks on a concrete id and must stay blocked until an entry reaches it.
    if (opts->read_group) {
      return streamCompareID(&last_id, &sitem.group->last_id) > 0 ? KeyReadyResult::kReady
                                                                  : KeyReadyResult::kNotReady;
    }
    return streamCompareID(&last_id, &sitem.id.val) >= 0 ? KeyReadyResult::kReady
                                                         : KeyReadyResult::kNotReady;
  };

  // XREADGROUP consumes the streams it reads, so it is registered with CO::WAKE_ALL_READY_KEYS:
  // when woken, every ready stream it heads on the waking shard is reserved for it.
  DCHECK_EQ(opts->read_group, (tx->GetCId()->opt_mask() & CO::WAKE_ALL_READY_KEYS) != 0);
  if (auto status = tx->WaitOnWatch(tp, Transaction::kShardArgs, key_checker, cntx);
      status != OpStatus::OK)
    return status == OpStatus::UNBLOCKED ? rb->SendError(status) : rb->SendNullArray();

  // Records read on the waking shard, indexed by the stream's position among the STREAMS arguments.
  vector<RecordVec> results(opts->stream_ids.size());
  OpStatus wake_status = OpStatus::OK;

  auto send_nogroup = [rb] {
    return rb->SendError("-NOGROUP the consumer group this client was blocked on no longer exists");
  };

  vector<OpStatus> key_status(opts->stream_ids.size(), OpStatus::OK);

  // Re-resolves the streams owned by a single shard. The cached streamCG* predates the wake: the
  // waking transaction can drop the group or replace the key. Records INVALID_VALUE for a missing
  // stream or group, WRONG_TYPE if the key was replaced by another type, at that key's argument
  // position.
  auto validate_shard_keys = [&](const OpArgs& op_args, const ShardArgs& keys) {
    // Status of first error in shard's keys or OK if none.
    OpStatus first_found_key_error = OpStatus::OK;
    for (auto arg_it = keys.begin(); arg_it != keys.end(); ++arg_it) {
      const string_view skey = *arg_it;
      const size_t pos = arg_it.index() - opts->streams_arg;
      auto res_it = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, skey, OBJ_STREAM);
      if (!res_it.ok()) {
        OpStatus key_err = res_it.status() == OpStatus::WRONG_TYPE ? OpStatus::WRONG_TYPE
                                                                   : OpStatus::INVALID_VALUE;
        key_status[pos] = key_err;
        if (first_found_key_error == OpStatus::OK)
          first_found_key_error = key_err;
        continue;
      }

      StreamIDsItem& stream_item = opts->stream_ids.at(skey);
      stream_item.group =
          StreamLookupCG(GetReadOnlyStream((*res_it)->second), WrapSds(opts->group_name));
      if (!stream_item.group) {
        key_status[pos] = OpStatus::INVALID_VALUE;
        if (first_found_key_error == OpStatus::OK)
          first_found_key_error = OpStatus::INVALID_VALUE;
      }
    }
    return first_found_key_error;
  };

  // While we were blocked any of the watched streams could have been deleted, retyped or lost its
  // consumer group. XREADGROUP mutates the stream (it moves entries into the consumer PEL), so it
  // must not touch the woken key if another stream already invalidated the request. Streams on the
  // woken shard are validated inside the action hop, so only cross shard reads pay for this hop.
  // It cannot be folded into the action hop: waiting for sibling shards from inside a transaction
  // callback stalls the shard and can deadlock two interleaved multi shard readers.
  if (opts->read_group && tx->GetUniqueShardCnt() > 1) {
    auto validate_cb = [&](Transaction* t, EngineShard* shard) {
      validate_shard_keys(t->GetOpArgs(shard), t->GetShardArgs(shard->shard_id()));
      return OpStatus::OK;
    };
    tx->Execute(validate_cb, false);

    for (OpStatus status : key_status) {
      if (status == OpStatus::OK)
        continue;

      tx->Conclude();
      if (status != OpStatus::INVALID_VALUE)
        return rb->SendError(status);
      return send_nogroup();
    }
  }

  // Reads one stream on the waking shard. XREADGROUP also moves the delivered entries into the
  // consumer PEL.
  auto read_woken_stream = [&](const OpArgs& op_args, string_view key) -> OpResult<RecordVec> {
    RangeOpts range_opts;
    // Ensure the woken read honors COUNT like the non-blocking path
    // (OpRead) does: without it, a consumer woken by a transaction that
    // added multiple entries receives all of them in one reply.
    range_opts.count = opts->count;
    range_opts.end = ParsedStreamId{.val = streamID{
                                        .ms = UINT64_MAX,
                                        .seq = UINT64_MAX,
                                    }};
    StreamIDsItem& sitem = opts->stream_ids.at(key);
    range_opts.start = sitem.id;

    // '>' is encoded as UINT64_MAX-UINT64_MAX and is only accepted for XREADGROUP, so the start
    // comes from the group. A plain XREAD has no group and reads from the id it asked for, even
    // when that id happens to carry a UINT64_MAX component.
    if (opts->read_group && sitem.id.val.ms == UINT64_MAX && sitem.id.val.seq == UINT64_MAX) {
      range_opts.start.val = sitem.group->last_id;
      StreamIncrID(&range_opts.start.val);
    }

    range_opts.group = sitem.group;

    // Update consumer, only for XReadGroup path
    std::optional<StreamMemTracker> tracker;
    if (sitem.group) {
      tracker = StreamMemTracker{};
      sitem.is_consumer_new = false;
      range_opts.consumer = FindOrAddConsumer(opts->consumer_name, sitem.group,
                                              op_args.db_cntx.time_now_ms, &sitem.is_consumer_new);
      sitem.consumer = range_opts.consumer;
      if (!sitem.consumer)
        return OpStatus::OUT_OF_MEMORY;

      if (sitem.consumer->pel->numnodes == 0) {
        LOG(DFATAL) << "Internal error when accessing consumer data, seen_time "
                    << sitem.consumer->seen_time;
        return OpStatus::CANCELLED;
      }

      auto it = op_args.GetDbSlice().FindMutable(op_args.db_cntx, key, OBJ_STREAM);
      DCHECK(it);
      if (it) {
        tracker->UpdateStreamSize(it->it->second);
      }
    }

    range_opts.noack = opts->noack;
    range_opts.access_kind = StreamAccessKind::kSequential;

    auto result = OpRange(op_args, key, range_opts);
    // A plain XREAD also reads streams that did not wake it. A missing stream or another type has
    // nothing to serve.
    if (!result && !opts->read_group)
      return RecordVec{};
    if (result) {
      JournalConsumerCreationIfNeeded(op_args, *opts, key);
      JournalXReadGroupIfNeeded(op_args, *opts, *result, key);
    }
    return result;
  };

  auto range_cb = [&](Transaction* t, EngineShard* shard) {
    const ShardId sid = shard->shard_id();
    if (!t->IsWokenOn(sid))
      return OpStatus::OK;

    const OpArgs op_args = t->GetOpArgs(shard);
    const ShardArgs keys = t->GetShardArgs(sid);

    // Validates the woken keys too, so the action hop never trusts a stale group pointer.
    if (opts->read_group) {
      if (OpStatus status = validate_shard_keys(op_args, keys); status != OpStatus::OK) {
        wake_status = status;
        return OpStatus::OK;
      }
    }

    for (auto it = keys.begin(); it != keys.end(); ++it) {
      // XREADGROUP consumes what it reads, so it skips streams reserved for other waiters. XREAD
      // consumes nothing and reads every stream on the waking shard.
      if (opts->read_group && !t->IsWakeKey(sid, *it))
        continue;
      auto result = read_woken_stream(op_args, *it);
      if (!result) {
        wake_status = result.status();
        return result.status() == OpStatus::OUT_OF_MEMORY ? result.status() : OpStatus::OK;
      }
      results[it.index() - opts->streams_arg] = std::move(*result);
    }
    return OpStatus::OK;
  };
  tx->Execute(std::move(range_cb), true);

  if (wake_status == OpStatus::INVALID_VALUE)
    return send_nogroup();
  if (wake_status == OpStatus::WRONG_TYPE || wake_status == OpStatus::OUT_OF_MEMORY)
    return rb->SendError(wake_status);
  if (wake_status != OpStatus::OK)
    return rb->SendNullArray();

  // The readiness check should guarantee records; if there are none, reply as on timeout.
  if (all_of(results.begin(), results.end(), [](const RecordVec& r) { return r.empty(); }))
    return rb->SendNullArray();

  // Unlike the non-blocking path, a woken XREADGROUP also lists only the streams with records.
  SendReadReply(args, *opts, results, false, rb);
}

void XReadGeneric2(ParsedArgs args, bool read_group, CommandContext* cmd_cntx) {
  optional<ReadOpts> opts = ParseReadArgsOrReply(args, read_group, cmd_cntx->rb());
  if (!opts)
    return;

  // Key errors, indexed by their position in the command arguments.
  vector<optional<facade::ErrorReply>> key_errors(opts->stream_ids.size());
  atomic_bool have_entries = false;
  auto* tx = cmd_cntx->tx();
  // With a single shard we can call OpRead in a single hop, falling back to
  // avoid concluding if no entries are available.
  const bool is_single_shard = tx->GetUniqueShardCnt() == 1;
  vector<RecordVec> fastread_prefetched;

  auto cb = [&](auto* tx, auto* es) -> Transaction::RunnableResult {
    auto op_args = tx->GetOpArgs(es);
    bool error = false;
    ShardArgs shard_args = tx->GetShardArgs(es->shard_id());
    for (auto arg_it = shard_args.begin(); arg_it != shard_args.end(); ++arg_it) {
      string_view skey = *arg_it;
      if (auto res = HasEntries2(op_args, skey, &*opts);
          holds_alternative<facade::ErrorReply>(res)) {
        key_errors[arg_it.index() - opts->streams_arg] = get<facade::ErrorReply>(res);
        error = true;
      } else if (holds_alternative<bool>(res) && get<bool>(res)) {
        have_entries.store(true, memory_order_relaxed);
      }
    }

    if (is_single_shard) {
      if (have_entries.load(memory_order_relaxed) && !error) {
        if (read_group)
          FindOrAddGroupConsumers(op_args, tx->GetShardArgs(es->shard_id()), &*opts);
        fastread_prefetched = OpRead(tx->GetOpArgs(es), tx->GetShardArgs(es->shard_id()), *opts);
        if (read_group) {
          size_t index = 0;
          for (auto key : tx->GetShardArgs(es->shard_id())) {
            // We can batch here to improve journal writes
            JournalConsumerCreationIfNeeded(op_args, *opts, key);
            JournalXReadGroupIfNeeded(op_args, *opts, fastread_prefetched[index++], key);
          }
        }
      } else {
        if (!error && read_group) {
          FindOrAddGroupConsumers(op_args, tx->GetShardArgs(es->shard_id()), &*opts);
          for (auto key : tx->GetShardArgs(es->shard_id())) {
            JournalConsumerCreationIfNeeded(op_args, *opts, key);
          }
        }
        // A squashed stub can't block, and AVOID_CONCLUDING would abort the squash.
        if (tx->IsSquashedStub())
          return OpStatus::OK;
        return {OpStatus::OK, Transaction::RunnableResult::AVOID_CONCLUDING};
      }
    }
    return OpStatus::OK;
  };
  tx->Execute(cb, is_single_shard);

  // Iterate over key_errors to find the first error, if exists, and report it.
  optional<facade::ErrorReply> err;
  for (auto& key_err : key_errors) {
    if (key_err) {
      err = std::move(key_err);
      break;
    }
  }

  if (err) {
    tx->Conclude();
    return cmd_cntx->SendError(*err);
  }

  if (!have_entries.load(memory_order_relaxed)) {
    // Cross-shard, create consumers before blocking.
    if (read_group && !is_single_shard) {
      auto register_cb = [&](Transaction* t, EngineShard* shard) {
        auto op_args = t->GetOpArgs(shard);
        FindOrAddGroupConsumers(op_args, t->GetShardArgs(shard->shard_id()), &*opts);
        for (auto key : t->GetShardArgs(shard->shard_id()))
          JournalConsumerCreationIfNeeded(op_args, *opts, key);
        return OpStatus::OK;
      };
      tx->Execute(register_cb, false);
    }
    return XReadBlock(args, &*opts, tx, cmd_cntx->rb(), cmd_cntx->server_conn_cntx());
  }

  vector<vector<RecordVec>> xread_resp;
  if (is_single_shard && have_entries.load(memory_order_relaxed)) {
    xread_resp.emplace_back(std::move(fastread_prefetched));
  } else {
    xread_resp.resize(shard_set->size());
    auto read_cb = [&](Transaction* t, EngineShard* shard) {
      ShardId sid = shard->shard_id();
      auto op_args = tx->GetOpArgs(shard);
      if (read_group) {
        FindOrAddGroupConsumers(op_args, t->GetShardArgs(sid), &*opts);
      }
      xread_resp[sid] = OpRead(op_args, t->GetShardArgs(sid), *opts);
      if (read_group) {
        size_t index = 0;
        for (auto key : tx->GetShardArgs(sid)) {
          JournalConsumerCreationIfNeeded(op_args, *opts, key);
          JournalXReadGroupIfNeeded(op_args, *opts, xread_resp[sid][index++], key);
        }
      }
      return OpStatus::OK;
    };
    tx->Execute(std::move(read_cb), true);
  }

  // Merge final results in correct order
  vector<RecordVec> results(opts->stream_ids.size());
  for (size_t i = 0; i < xread_resp.size(); i++) {
    vector<RecordVec>& sub_results = xread_resp[i];
    ShardId sid = xread_resp.size() < shard_set->size() ? tx->GetUniqueShard() : i;
    if (!tx->IsActive(sid)) {
      DCHECK(sub_results.empty());
      continue;
    }

    ShardArgs shard_args = tx->GetShardArgs(sid);
    DCHECK_EQ(shard_args.Size(), sub_results.size());

    auto shard_args_it = shard_args.begin();
    for (size_t j = 0; j < sub_results.size(); j++, ++shard_args_it) {
      if (sub_results[j].empty())
        continue;

      results[shard_args_it.index() - opts->streams_arg] = std::move(sub_results[j]);
    }
  }

  // Non-blocking XREADGROUP lists every requested stream, XREAD only those with records.
  SendReadReply(args, *opts, results, opts->read_group,
                static_cast<RedisReplyBuilder*>(cmd_cntx->rb()));
}

void HelpSubCmd(facade::CmdArgParser* parser, CommandContext* cmd_cntx) {
  XGroupHelp(CmdArgParser{ParsedArgs{}}, cmd_cntx);
}

bool ParseXpendingOptions(ParsedArgs args, PendingOpts& opts, SinkReplyBuilder* builder) {
  size_t id_indx = 0;
  string arg = absl::AsciiStrToUpper(args[id_indx]);

  if (arg == "IDLE" && args.size() > 4) {
    id_indx++;
    if (!absl::SimpleAtoi(args[id_indx], &opts.min_idle_time)) {
      builder->SendError(kInvalidIntErr, kSyntaxErrType);
      return false;
    }
    // Ignore negative min_idle_time
    opts.min_idle_time = std::max(opts.min_idle_time, static_cast<int64_t>(0));
    args = args.Tail(2);
    id_indx = 0;
  }
  if (args.size() < 3) {
    builder->SendError(WrongNumArgsError("XPENDING"), kSyntaxErrType);
    return false;
  }

  // Parse start and end
  RangeId rs, re;
  string_view start = args[id_indx];
  id_indx++;
  string_view end = args[id_indx];
  if (!ParseRangeId(start, RangeBoundary::kStart, &rs) ||
      !ParseRangeId(end, RangeBoundary::kEnd, &re)) {
    builder->SendError(kInvalidStreamId, kSyntaxErrType);
    return false;
  }

  if (rs.exclude && StreamIncrID(&rs.parsed_id.val) != C_OK) {
    builder->SendError("invalid start ID for the interval", kSyntaxErrType);
    return false;
  }

  if (re.exclude && StreamDecrID(&re.parsed_id.val) != C_OK) {
    builder->SendError("invalid end ID for the interval", kSyntaxErrType);
    return false;
  }
  id_indx++;
  opts.start = rs.parsed_id;
  opts.end = re.parsed_id;

  // Parse count
  if (!absl::SimpleAtoi(args[id_indx], &opts.count)) {
    builder->SendError(kInvalidIntErr, kSyntaxErrType);
    return false;
  }

  // Ignore negative count value
  opts.count = std::max(opts.count, static_cast<int64_t>(0));
  if (args.size() - id_indx - 1) {
    id_indx++;
    opts.consumer_name = args[id_indx];
  }
  return true;
}

}  // namespace

void CmdXAdd(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  // Capture the full tail before consuming any args so indices match the original `args`.
  ParsedArgs args = parser.UnparsedArgs();

  string_view key = parser.Next();

  auto parsed_add_opts = ParseAddOpts(&parser);

  if (auto err = parser.TakeError(); err || !parsed_add_opts) {
    cmd_cntx->SendError(!parsed_add_opts ? parsed_add_opts.error() : err.MakeReply());
    return;
  }

  // Save the index of the stream ID in the arguments list.
  // We need this during journaling
  // It is (parser.UnparsedStart() - 1) because the stream id is the last parsed argument in the
  // ParseAddOpts
  const size_t stream_id_index_in_args = parser.UnparsedStart() - 1;
  AddArgsJournaler journaler{args, stream_id_index_in_args};

  if (ParsedArgs fields = journaler.Fields(); fields.empty() || fields.size() % 2 != 0) {
    return rb->SendError(WrongNumArgsError("XADD"), kSyntaxErrType);
  }

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpAdd(t->GetOpArgs(shard), key, parsed_add_opts.value(), journaler);
  };

  OpResult<streamID> add_result = cmd_cntx->tx()->ScheduleSingleHopT(cb);

  if (add_result) {
    rb->SendBulkString(StreamIdRepr(*add_result));
  } else {
    if (add_result == OpStatus::KEY_NOTFOUND) {
      rb->SendNull();
    } else if (add_result == OpStatus::STREAM_ID_SMALL) {
      cmd_cntx->SendError(LeqTopIdError("XADD"));
    } else {
      cmd_cntx->SendError(add_result.status());
    }
  }
}

// Parses leading stream IDs. The number consumed equals the returned vector's size, so the caller
// advances past them with args.Tail(ids.size()).
absl::InlinedVector<streamID, 8> GetXclaimIds(ParsedArgs args) {
  absl::InlinedVector<streamID, 8> ids;
  for (size_t i = 0; i < args.size(); ++i) {
    ParsedStreamId parsed_id;
    string_view str_id = args[i];
    if (!ParseID(str_id, true, 0, &parsed_id)) {
      if (i > 0) {
        break;
      }
      return ids;
    }
    ids.push_back(parsed_id.val);
  }
  return ids;
}

bool ParseXclaimOptions(ParsedArgs args, ClaimOpts& opts, CommandContext* cmd_cntx) {
  for (size_t i = 0; i < args.size(); ++i) {
    string arg = absl::AsciiStrToUpper(args[i]);
    bool remaining_args = args.size() - i - 1 > 0;

    if (remaining_args) {
      if (arg == "IDLE") {
        arg = args[++i];
        if (!absl::SimpleAtoi(arg, &opts.delivery_time)) {
          cmd_cntx->SendError(kInvalidIntErr);
          return false;
        }
        continue;
      } else if (arg == "TIME") {
        arg = args[++i];
        if (!absl::SimpleAtoi(arg, &opts.delivery_time)) {
          cmd_cntx->SendError(kInvalidIntErr);
          return false;
        }
        continue;
      } else if (arg == "RETRYCOUNT") {
        arg = args[++i];
        // A journaled count can exceed int64. A negative one means no count, and like any repeated
        // option the last one wins.
        int64_t signed_retry;
        uint64_t retry;
        if (absl::SimpleAtoi(arg, &signed_retry)) {
          if (signed_retry >= 0)
            opts.retry = signed_retry;
          else
            opts.retry.reset();
        } else if (absl::SimpleAtoi(arg, &retry)) {
          opts.retry = retry;
        } else {
          cmd_cntx->SendError(kInvalidIntErr);
          return false;
        }
        continue;
      } else if (arg == "LASTID") {
        opts.flags |= kClaimLastID;
        arg = args[++i];
        ParsedStreamId parsed_id;
        if (ParseID(arg, true, 0, &parsed_id)) {
          opts.last_id = parsed_id.val;
        } else {
          cmd_cntx->SendError(kInvalidStreamId, kSyntaxErrType);
          return false;
        }
        continue;
      }
    }
    if (arg == "FORCE") {
      opts.flags |= kClaimForce;
    } else if (arg == "JUSTID") {
      opts.flags |= kClaimJustID;
    } else {
      cmd_cntx->SendError("Unknown argument given for XCLAIM command", kSyntaxErr);
      return false;
    }
  }
  return true;
}

void CmdXClaim(CmdArgParser parser, CommandContext* cmd_cntx) {
  ClaimOpts opts;
  string_view key = parser.Next();
  opts.group = parser.Next();
  opts.consumer = parser.Next();

  if (!absl::SimpleAtoi(parser.Next(), &opts.min_idle_time)) {
    return cmd_cntx->SendError(kSyntaxErr);
  }
  // Ignore negative min-idle-time
  opts.min_idle_time = std::max(opts.min_idle_time, static_cast<int64>(0));

  ParsedArgs args = parser.UnparsedArgs();

  auto ids = GetXclaimIds(args);
  if (ids.empty()) {
    // No ids given.
    return cmd_cntx->SendError(kInvalidStreamId, kSyntaxErrType);
  }

  // parse the options following the IDs
  if (!ParseXclaimOptions(args.Tail(ids.size()), opts, cmd_cntx))
    return;

  uint64_t now = cmd_cntx->tx()->GetDbContext().time_now_ms;
  DCHECK_GT(now, 0u);

  // A journaled TIME is the master's, so a replica or a replay keeps it as is.
  const bool from_journal = cmd_cntx->server_conn_cntx()->journal_emulated;
  if (opts.delivery_time < 0 || (!from_journal && static_cast<uint64_t>(opts.delivery_time) > now))
    opts.delivery_time = now;

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpClaim(t->GetOpArgs(shard), key, opts, absl::Span{ids.data(), ids.size()});
  };
  OpResult<ClaimInfo> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (!result) {
    if (result.status() == OpStatus::SKIPPED) {
      // Return empty result when operation is skipped
      StreamReplies{cmd_cntx->rb()}.SendClaimInfo(ClaimInfo{});
      return;
    }
    cmd_cntx->SendError(result.status());
    return;
  }

  StreamReplies{cmd_cntx->rb()}.SendClaimInfo(result.value());
}

void CmdXDel(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();

  ParsedArgs args = parser.UnparsedArgs();

  absl::InlinedVector<streamID, 8> ids(args.size());

  for (size_t i = 0; i < args.size(); ++i) {
    ParsedStreamId parsed_id;
    string_view str_id = args[i];
    if (!ParseID(str_id, true, 0, &parsed_id)) {
      return cmd_cntx->SendError(kInvalidStreamId, kSyntaxErrType);
    }
    ids[i] = parsed_id.val;
  }

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpDel(t->GetOpArgs(shard), key, absl::Span{ids.data(), ids.size()});
  };

  OpResult<uint32_t> result = cmd_cntx->tx()->ScheduleSingleHopT(cb);
  if (result || result.status() == OpStatus::KEY_NOTFOUND) {
    return cmd_cntx->SendLong(*result);
  }

  cmd_cntx->SendError(result.status());
}

void CmdXGroup(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto sub_cmd_func = parser.MapNext("HELP", &HelpSubCmd, "CREATE", &CreateGroup, "DESTROY",
                                     &DestroyGroup, "CREATECONSUMER", &CreateConsumer,
                                     "DELCONSUMER", &DelConsumer, "SETID", &SetId);

  if (auto err = parser.TakeError(); err)
    return cmd_cntx->SendError(err.MakeReply());

  sub_cmd_func(&parser, cmd_cntx);
}

void CmdXInfo(CmdArgParser parser, CommandContext* cmd_cntx) {
  ParsedArgs args = parser.UnparsedArgs();
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  string sub_cmd = absl::AsciiStrToUpper(args[0]);

  if (sub_cmd == "HELP") {
    string_view help_arr[] = {"CONSUMERS <key> <groupname>",
                              "    Show consumers of <groupname>.",
                              "GROUPS <key>",
                              "    Show the stream consumer groups.",
                              "STREAM <key> [FULL [COUNT <count>]",
                              "    Show information about the stream.",
                              "HELP",
                              "    Prints this help."};
    return rb->SendSimpleStrArr(help_arr);
  }

  if (args.size() >= 2) {
    string_view key = args[1];

    if (sub_cmd == "GROUPS") {
      auto cb = [&](Transaction* t, EngineShard* shard) {
        return OpListGroups(t->GetDbContext(), key, shard);
      };

      OpResult<vector<GroupInfo>> result = cmd_cntx->tx()->ScheduleSingleHopT(cb);
      if (result) {
        rb->StartArray(result->size());
        for (const auto& ginfo : *result) {
          rb->StartCollection(6, CollectionType::MAP);
          rb->SendBulkString("name");
          rb->SendBulkString(ginfo.name);
          rb->SendBulkString("consumers");
          rb->SendLong(ginfo.consumer_size);
          rb->SendBulkString("pending");
          rb->SendLong(ginfo.pending_size);
          rb->SendBulkString("last-delivered-id");
          rb->SendBulkString(StreamIdRepr(ginfo.last_id));
          rb->SendBulkString("entries-read");
          if (ginfo.entries_read != SCG_INVALID_ENTRIES_READ) {
            rb->SendLong(ginfo.entries_read);
          } else {
            rb->SendNull();
          }
          rb->SendBulkString("lag");
          if (ginfo.lag != SCG_INVALID_LAG) {
            rb->SendLong(ginfo.lag);
          } else {
            rb->SendNull();
          }
        }
        return;
      }
      return cmd_cntx->SendError(result.status());
    } else if (sub_cmd == "STREAM") {
      int full = 0;
      size_t count = 10;  // default count for xinfo streams

      if (args.size() == 4 || args.size() > 5) {
        return rb->SendError(
            "unknown subcommand or wrong number of arguments for 'STREAM'. Try XINFO HELP.");
      }

      if (args.size() >= 3) {
        full = 1;
        string full_arg = absl::AsciiStrToUpper(args[2]);
        if (full_arg != "FULL") {
          return rb->SendError(
              "unknown subcommand or wrong number of arguments for 'STREAM'. Try XINFO HELP.");
        }
        if (args.size() > 3) {
          string count_arg = absl::AsciiStrToUpper(args[3]);
          string_view count_value_arg = args[4];
          if (count_arg != "COUNT") {
            return rb->SendError(
                "unknown subcommand or wrong number of arguments for 'STREAM'. Try XINFO HELP.");
          }

          if (!absl::SimpleAtoi(count_value_arg, &count)) {
            return rb->SendError(kInvalidIntErr);
          }
        }
      }

      auto cb = [&](Transaction* t, EngineShard* shard) {
        return OpStreams(t->GetDbContext(), key, shard, full, count);
      };

      OpResult<StreamInfo> sinfo = cmd_cntx->tx()->ScheduleSingleHopT(cb);
      if (sinfo) {
        if (full) {
          rb->StartCollection(9, CollectionType::MAP);
        } else {
          rb->StartCollection(10, CollectionType::MAP);
        }

        rb->SendBulkString("length");
        rb->SendLong(sinfo->length);

        rb->SendBulkString("radix-tree-keys");
        rb->SendLong(sinfo->radix_tree_keys);

        rb->SendBulkString("radix-tree-nodes");
        rb->SendLong(sinfo->radix_tree_nodes);

        rb->SendBulkString("last-generated-id");
        rb->SendBulkString(StreamIdRepr(sinfo->last_generated_id));

        rb->SendBulkString("max-deleted-entry-id");
        rb->SendBulkString(StreamIdRepr(sinfo->max_deleted_entry_id));

        rb->SendBulkString("entries-added");
        rb->SendLong(sinfo->entries_added);

        rb->SendBulkString("recorded-first-entry-id");
        rb->SendBulkString(StreamIdRepr(sinfo->recorded_first_entry_id));

        if (full) {
          rb->SendBulkString("entries");
          StreamReplies{rb}.SendRecords(sinfo->entries);

          rb->SendBulkString("groups");
          rb->StartArray(sinfo->cgroups.size());
          for (const auto& ginfo : sinfo->cgroups) {
            rb->StartCollection(7, CollectionType::MAP);

            rb->SendBulkString("name");
            rb->SendBulkString(ginfo.name);

            rb->SendBulkString("last-delivered-id");
            rb->SendBulkString(StreamIdRepr(ginfo.last_id));

            rb->SendBulkString("entries-read");
            if (ginfo.entries_read != SCG_INVALID_ENTRIES_READ) {
              rb->SendLong(ginfo.entries_read);
            } else {
              rb->SendNull();
            }
            rb->SendBulkString("lag");
            if (ginfo.lag != SCG_INVALID_LAG) {
              rb->SendLong(ginfo.lag);
            } else {
              rb->SendNull();
            }

            rb->SendBulkString("pel-count");
            rb->SendLong(ginfo.pending_size);

            rb->SendBulkString("pending");
            rb->StartArray(ginfo.stream_nack_vec.size());
            for (const auto& pending_info : ginfo.stream_nack_vec) {
              rb->StartArray(4);
              rb->SendBulkString(StreamIdRepr(pending_info.pel_id));
              rb->SendBulkString(pending_info.consumer_name);
              rb->SendLong(pending_info.delivery_time);
              rb->SendLong(pending_info.delivery_count);
            }

            rb->SendBulkString("consumers");
            rb->StartArray(ginfo.consumer_info_vec.size());
            for (const auto& consumer_info : ginfo.consumer_info_vec) {
              rb->StartCollection(5, CollectionType::MAP);

              rb->SendBulkString("name");
              rb->SendBulkString(consumer_info.name);

              rb->SendBulkString("seen-time");
              rb->SendLong(consumer_info.seen_time);

              rb->SendBulkString("active-time");
              rb->SendLong(consumer_info.active_time);

              rb->SendBulkString("pel-count");
              rb->SendLong(consumer_info.pel_count);

              rb->SendBulkString("pending");
              if (consumer_info.pending.size() == 0) {
                rb->SendEmptyArray();
              } else {
                rb->StartArray(consumer_info.pending.size());
              }
              for (const auto& pending : consumer_info.pending) {
                rb->StartArray(3);

                rb->SendBulkString(StreamIdRepr(pending.pel_id));
                rb->SendLong(pending.delivery_time);
                rb->SendLong(pending.delivery_count);
              }
            }
          }
        } else {
          rb->SendBulkString("groups");
          rb->SendLong(sinfo->groups);

          rb->SendBulkString("first-entry");
          if (sinfo->first_entry.kv_arr.size() != 0) {
            StreamReplies{rb}.SendRecord(sinfo->first_entry);
          } else {
            rb->SendNull();
          }

          rb->SendBulkString("last-entry");
          if (sinfo->last_entry.kv_arr.size() != 0) {
            StreamReplies{rb}.SendRecord(sinfo->last_entry);
          } else {
            rb->SendNull();
          }
        }
        return;
      }
      return cmd_cntx->SendError(sinfo.status());
    } else if (sub_cmd == "CONSUMERS") {
      if (args.size() < 3) {
        return cmd_cntx->SendError(kSyntaxErr);
      }
      string_view stream_name = args[1];
      string_view group_name = args[2];
      auto cb = [&](Transaction* t, EngineShard* shard) {
        return OpConsumers(t->GetDbContext(), shard, stream_name, group_name);
      };

      OpResult<vector<ConsumerInfo>> result = cmd_cntx->tx()->ScheduleSingleHopT(cb);
      if (result) {
        rb->StartArray(result->size());
        int64_t now_ms = cmd_cntx->tx()->GetDbContext().time_now_ms;
        for (const auto& consumer_info : *result) {
          int64_t active = consumer_info.active_time;
          int64_t inactive = active != -1 ? now_ms - active : -1;

          rb->StartCollection(4, CollectionType::MAP);
          rb->SendBulkString("name");
          rb->SendBulkString(consumer_info.name);
          rb->SendBulkString("pending");
          rb->SendLong(consumer_info.pel_count);
          rb->SendBulkString("idle");
          rb->SendLong(consumer_info.idle);
          rb->SendBulkString("inactive");
          rb->SendLong(inactive);
        }
        return;
      }
      if (result.status() == OpStatus::INVALID_VALUE) {
        return rb->SendError(NoGroupError(stream_name, group_name));
      }
      return cmd_cntx->SendError(result.status());
    }
  }
  return cmd_cntx->SendError(UnknownSubCmd(sub_cmd, "XINFO"));
}

void CmdXLen(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  auto cb = [&](Transaction* t, EngineShard* shard) { return OpLen(t->GetOpArgs(shard), key); };

  OpResult<uint32_t> result = cmd_cntx->tx()->ScheduleSingleHopT(cb);
  if (result || result.status() == OpStatus::KEY_NOTFOUND) {
    return cmd_cntx->SendLong(*result);
  }

  return cmd_cntx->SendError(result.status());
}

void CmdXPending(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  PendingOpts opts;
  opts.group_name = parser.Next();

  ParsedArgs args = parser.UnparsedArgs();

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  if (!args.empty() && !ParseXpendingOptions(args, opts, rb)) {
    return;
  }

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpPending(t->GetOpArgs(shard), key, opts);
  };
  OpResult<PendingResult> op_result = cmd_cntx->tx()->ScheduleSingleHopT(cb);
  if (!op_result) {
    if (op_result.status() == OpStatus::SKIPPED)
      return cmd_cntx->SendError(NoGroupError(key, opts.group_name));
    return cmd_cntx->SendError(op_result.status());
  }
  const PendingResult& result = op_result.value();

  // Batch the reply: temporary ids are copied into the batching buffer instead of referenced.
  SinkReplyBuilder::ReplyAggregator agg{rb};
  if (std::holds_alternative<PendingReducedResult>(result)) {
    const auto& res = std::get<PendingReducedResult>(result);
    rb->StartArray(4);
    rb->SendLong(res.count);
    if (res.count) {
      rb->SendBulkString(StreamIdRepr(res.start));
      rb->SendBulkString(StreamIdRepr(res.end));
      rb->StartArray(res.consumer_list.size());

      for (auto& [consumer_name, count] : res.consumer_list) {
        rb->StartArray(2);
        rb->SendBulkString(consumer_name);
        rb->SendBulkString(absl::StrCat(count));
      }
    } else {
      rb->SendNull();       // min id
      rb->SendNull();       // max id
      rb->SendNullArray();  // consumer list
    }
  } else {
    const auto& res = std::get<PendingExtendedResultList>(result);
    if (!res.size()) {
      return rb->SendEmptyArray();
    }

    rb->StartArray(res.size());
    for (auto& item : res) {
      rb->StartArray(4);
      rb->SendBulkString(StreamIdRepr(item.start));
      rb->SendBulkString(item.consumer_name);
      rb->SendLong(item.elapsed);
      rb->SendLong(item.delivery_count);
    }
  }
}

void CmdXRange(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  string_view start = parser.Next();
  string_view end = parser.Next();

  XRangeGeneric(key, start, end, parser.UnparsedArgs(), false, cmd_cntx);
}

void CmdXRevRange(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  string_view start = parser.Next();
  string_view end = parser.Next();

  XRangeGeneric(key, end, start, parser.UnparsedArgs(), true, cmd_cntx);
}

variant<bool, facade::ErrorReply> HasEntries2(const OpArgs& op_args, string_view skey,
                                              ReadOpts* opts) {
  auto& db_slice = op_args.GetDbSlice();

  auto error = [&](auto res_it) -> variant<bool, facade::ErrorReply> {
    if (res_it.status() == OpStatus::WRONG_TYPE)
      return facade::ErrorReply{res_it.status()};
    else if (res_it.status() == OpStatus::KEY_NOTFOUND && opts->read_group)
      return facade::ErrorReply{
          NoGroupOrKey(skey, opts->group_name, " in XREADGROUP with GROUP option")};
    return false;
  };

  auto res = db_slice.FindReadOnly(op_args.db_cntx, skey, OBJ_STREAM);
  if (!res)
    return error(res);

  const CompactObj* cobj = &(*res)->second;

  stream* s = GetReadOnlyStream(*cobj);

  // Fetch last id. s->last_id is only the last *generated* id: XDEL, XTRIM and XSETID leave it
  // behind on an empty stream, so it must not be treated as a readable entry.
  const bool stream_has_entries = s->length > 0;
  streamID last_id = s->last_id;
  if (stream_has_entries)
    StreamLastValidID(s, &last_id);

  // Check requested
  auto& requested_sitem = opts->stream_ids.at(skey);

  // Look up the group, but not the consumer: consumer creation is a mutation and must wait until
  // the caller knows every requested stream is valid.
  if (opts->read_group) {
    streamCG* group = StreamLookupCG(s, WrapSds(opts->group_name));
    if (!group)
      return facade::ErrorReply{
          NoGroupOrKey(skey, opts->group_name, " in XREADGROUP with GROUP option")};

    requested_sitem.group = group;
    // Consumer create needs to be done after all streams have been validated.
    requested_sitem.consumer = nullptr;

    // If '>' is not provided, consumer PEL is used. So don't need to block.
    if (requested_sitem.id.val.ms != UINT64_MAX || requested_sitem.id.val.seq != UINT64_MAX) {
      requested_sitem.serve_history = true;
      return true;
    }

    // we know the requested last_id only when we already have it
    if (stream_has_entries && streamCompareID(&last_id, &requested_sitem.group->last_id) > 0) {
      requested_sitem.id.val = requested_sitem.group->last_id;
      StreamIncrID(&requested_sitem.id.val);
    }
  } else {
    // Resolve $ to the last ID in the stream.
    if (requested_sitem.id.resolve_last_id) {
      requested_sitem.id.val = last_id;
      StreamIncrID(&requested_sitem.id.val);  // include id's strictly greater
      requested_sitem.id.resolve_last_id = false;
      return false;
    }
  }

  return stream_has_entries && streamCompareID(&last_id, &requested_sitem.id.val) >= 0;
}

void CmdXRead(CmdArgParser parser, CommandContext* cmd_cntx) {
  XReadGeneric2(parser.UnparsedArgs(), false, cmd_cntx);
}

void CmdXReadGroup(CmdArgParser parser, CommandContext* cmd_cntx) {
  XReadGeneric2(parser.UnparsedArgs(), true, cmd_cntx);
}

void CmdXSetId(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  string_view idstr = parser.Next();

  ParsedStreamId parsed_id;
  if (!ParseID(idstr, true, 0, &parsed_id)) {
    return cmd_cntx->SendError(kInvalidStreamId, kSyntaxErrType);
  }

  facade::ErrorReply reply(OpStatus::OK);
  auto cb = [&](Transaction* t, EngineShard* shard) {
    reply = OpXSetId(t->GetOpArgs(shard), key, parsed_id.val);
    return OpStatus::OK;
  };

  cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));
  if (reply.status == OpStatus::STREAM_ID_SMALL) {
    return cmd_cntx->SendError(LeqTopIdError("XSETID"));
  }
  return cmd_cntx->SendError(reply);
}

void CmdXTrim(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  std::string_view key = parser.Next();

  auto parsed_trim_opts = ParseTrimOpts(&parser);
  if (!parser.Finalize() || !parsed_trim_opts) {
    auto err = parser.TakeError();
    cmd_cntx->SendError(!parsed_trim_opts ? parsed_trim_opts.error() : err.MakeReply());
    return;
  }

  auto& trim_opts = parsed_trim_opts.value();

  // We can auto-journal if we are not trimming approximately or by maxlen
  const bool enable_auto_journaling = !JournalAsMinId(trim_opts);
  if (enable_auto_journaling) {
    cmd_cntx->tx()->ReviveAutoJournal();
  }

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpTrim(t->GetOpArgs(shard), key, trim_opts, !enable_auto_journaling);
  };

  OpResult<int64_t> trim_result = cmd_cntx->tx()->ScheduleSingleHopT(cb);
  if (trim_result) {
    rb->SendLong(*trim_result);
  } else {
    cmd_cntx->SendError(trim_result.status());
  }
}

void CmdXAck(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  string_view group = parser.Next();
  ParsedArgs args = parser.UnparsedArgs();
  absl::InlinedVector<streamID, 8> ids(args.size());

  for (size_t i = 0; i < args.size(); ++i) {
    ParsedStreamId parsed_id;
    string_view str_id = args[i];
    if (!ParseID(str_id, true, 0, &parsed_id)) {
      return cmd_cntx->SendError(kInvalidStreamId, kSyntaxErrType);
    }
    ids[i] = parsed_id.val;
  }

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpAck(t->GetOpArgs(shard), key, group, absl::Span{ids.data(), ids.size()});
  };

  OpResult<uint32_t> result = cmd_cntx->tx()->ScheduleSingleHopT(cb);
  if (result || result.status() == OpStatus::KEY_NOTFOUND) {
    return cmd_cntx->SendLong(*result);
  }

  cmd_cntx->SendError(result.status());
}

void CmdXAutoClaim(CmdArgParser parser, CommandContext* cmd_cntx) {
  ParsedArgs args = parser.UnparsedArgs();
  ClaimOpts opts;
  string_view key = args[0];
  opts.group = args[1];
  opts.consumer = args[2];
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  if (!absl::SimpleAtoi(args[3], &opts.min_idle_time)) {
    return rb->SendError(kSyntaxErr);
  }

  opts.min_idle_time = std::max((int64)0, opts.min_idle_time);

  string_view start = args[4];
  RangeId rs;

  if (!ParseRangeId(start, RangeBoundary::kStart, &rs)) {
    return rb->SendError(kInvalidStreamId, kSyntaxErrType);
  }

  if (rs.exclude && StreamDecrID(&rs.parsed_id.val) != C_OK) {
    return rb->SendError("invalid start ID for the interval", kSyntaxErrType);
  }
  opts.start = rs.parsed_id.val;

  for (size_t i = 5; i < args.size(); ++i) {
    string arg = absl::AsciiStrToUpper(args[i]);

    bool remaining_args = args.size() - i - 1 > 0;

    if (remaining_args) {
      if (arg == "COUNT") {
        arg = args[++i];
        if (!absl::SimpleAtoi(arg, &opts.count)) {
          return rb->SendError(kInvalidIntErr);
        }
        if (opts.count <= 0 || opts.count >= (1L << 18)) {
          return rb->SendError("COUNT must be > 0 and less than 2^18");
        }
        continue;
      }
    }
    if (arg == "JUSTID") {
      opts.flags |= kClaimJustID;
    } else {
      return cmd_cntx->SendError("Unknown argument given for XAUTOCLAIM command", kSyntaxErr);
    }
  }

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpAutoClaim(t->GetOpArgs(shard), key, opts);
  };
  OpResult<ClaimInfo> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));

  if (result.status() == OpStatus::KEY_NOTFOUND) {
    rb->SendError(NoGroupOrKey(key, opts.group));
    return;
  }

  if (!result) {
    cmd_cntx->SendError(result.status());
    return;
  }

  const ClaimInfo& cresult = result.value();

  // Batch the reply: temporary ids are copied into the batching buffer instead of referenced.
  SinkReplyBuilder::ReplyAggregator agg{rb};
  rb->StartArray(3);
  rb->SendBulkString(StreamIdRepr(cresult.end_id));
  StreamReplies{rb}.SendClaimInfo(cresult);
  StreamReplies{rb}.SendIDs(cresult.deleted_ids);
}

#define HFUNC(x) SetHandler(&Cmd##x)

namespace acl {
constexpr uint32_t kXAdd = WRITE | STREAM | FAST;
constexpr uint32_t kXClaim = WRITE | STREAM | FAST;
constexpr uint32_t kXDel = WRITE | STREAM | FAST;
constexpr uint32_t kXGroup = WRITE | STREAM | SLOW;
constexpr uint32_t kXInfo = READ | STREAM | SLOW;
constexpr uint32_t kXLen = READ | STREAM | FAST;
constexpr uint32_t kXPending = READ | STREAM | SLOW;
constexpr uint32_t kXRange = READ | STREAM | SLOW;
constexpr uint32_t kXRevRange = READ | STREAM | SLOW;
constexpr uint32_t kXRead = READ | STREAM | SLOW | BLOCKING;
constexpr uint32_t kXReadGroup = WRITE | STREAM | SLOW | BLOCKING;
constexpr uint32_t kXSetId = WRITE | STREAM | FAST;
constexpr uint32_t kXTrim = WRITE | STREAM | SLOW;
constexpr uint32_t kXGroupHelp = READ | STREAM | SLOW;
constexpr uint32_t kXAck = WRITE | STREAM | FAST;
constexpr uint32_t kXAutoClaim = WRITE | STREAM | FAST;
}  // namespace acl

void StreamFamily::Register(CommandRegistry* registry) {
  using CI = CommandId;
  registry->StartFamily();
  constexpr auto kReadFlags = CO::READONLY | CO::BLOCKING | CO::VARIADIC_KEYS;
  *registry
      << CI{"XADD",    CO::JOURNALED | CO::DENYOOM | CO::FAST | CO::NO_AUTOJOURNAL, -5, 1, 1,
            acl::kXAdd}
             .HFUNC(XAdd)
      << CI{"XCLAIM", CO::JOURNALED | CO::FAST | CO::NO_AUTOJOURNAL, -6, 1, 1, acl::kXClaim}.HFUNC(
             XClaim)
      << CI{"XDEL", CO::JOURNALED | CO::FAST, -3, 1, 1, acl::kXDel}.HFUNC(XDel)
      << CI{"XGROUP", CO::JOURNALED | CO::DENYOOM, -3, 2, 2, acl::kXGroup}.HFUNC(XGroup)
      << CI{"XINFO", CO::READONLY, -2, 2, 2, acl::kXInfo}.HFUNC(XInfo)
      << CI{"XLEN", CO::READONLY | CO::FAST, 2, 1, 1, acl::kXLen}.HFUNC(XLen)
      << CI{"XPENDING", CO::READONLY, -3, 1, 1, acl::kXPending}.HFUNC(XPending)
      << CI{"XRANGE", CO::READONLY, -4, 1, 1, acl::kXRange}.HFUNC(XRange)
      << CI{"XREVRANGE", CO::READONLY, -4, 1, 1, acl::kXRevRange}.HFUNC(XRevRange)
      << CI{"XREAD", kReadFlags, -3, 3, 3, acl::kXRead}.HFUNC(XRead)
      << CI{"XREADGROUP",
            CO::VARIADIC_KEYS | CO::BLOCKING | CO::JOURNALED | CO::NO_AUTOJOURNAL |
                CO::WAKE_ALL_READY_KEYS,
            -6,
            6,
            6,
            acl::kXReadGroup}
             .HFUNC(XReadGroup)
      << CI{"XSETID", CO::JOURNALED | CO::FAST, 3, 1, 1, acl::kXSetId}.HFUNC(XSetId)
      << CI{"XTRIM", CO::JOURNALED | CO::NO_AUTOJOURNAL, -4, 1, 1, acl::kXTrim}.HFUNC(XTrim)
      << CI{"_XGROUP_HELP", CO::NOSCRIPT | CO::HIDDEN, 1, 0, 0, acl::kXGroupHelp}.SetHandler(
             XGroupHelp)
      << CI{"XACK", CO::JOURNALED | CO::FAST, -4, 1, 1, acl::kXAck}.HFUNC(XAck)
      << CI{"XAUTOCLAIM", CO::JOURNALED | CO::FAST | CO::NO_AUTOJOURNAL, -6, 1, 1, acl::kXAutoClaim}
             .HFUNC(XAutoClaim);
}

}  // namespace dfly
