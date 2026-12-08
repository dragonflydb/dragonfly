// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/db_slice.h"

#include <absl/container/inlined_vector.h>

#include <ranges>

#include "core/dense_set.h"
#include "core/memory_accounting.h"
#include "core/oah_map.h"
#include "core/oah_set.h"
#include "core/qlist.h"
#include "strings/human_readable.h"

extern "C" {
#include "redis/hyperloglog.h"
}

#include "base/flags.h"
#include "base/logging.h"
#include "core/top_keys.h"
#include "facade/dragonfly_connection.h"
#include "search/doc_index.h"
#include "server/blocking_controller.h"
#include "server/channel_store.h"
#include "server/cluster/slot_set.h"
#include "server/conn_context.h"
#include "server/engine_shard_set.h"
#include "server/error.h"
#include "server/journal/journal.h"
#include "server/namespaces.h"
#include "server/server_state.h"
#include "server/tiered_storage.h"
#include "util/fibers/fibers.h"

ABSL_DECLARE_FLAG(float, migration_buckets_cpu_budget);

ABSL_FLAG(uint32_t, max_eviction_per_heartbeat, 100,
          "The maximum number of key-value pairs that will be deleted in each eviction "
          "when heartbeat based eviction is triggered under memory pressure.");

ABSL_FLAG(uint32_t, max_segment_to_consider, 4,
          "The maximum number of dashtable segments to scan in each eviction "
          "when heartbeat based eviction is triggered under memory pressure.");

ABSL_FLAG(double, table_growth_margin, 0.15,
          "Prevents table from growing if number of free slots x average object size x this ratio "
          "is larger than memory budget.");

ABSL_FLAG(std::string, notify_keyspace_events, "",
          "notify-keyspace-events. Only Ex is supported for now");

ABSL_FLAG(bool, cluster_flush_decommit_memory, false, "Decommit memory after flushing slots");

ABSL_FLAG(bool, replica_delete_expired, false,
          "If true, replicas proactively delete expired keys on the read path. A lagging replica "
          "can then delete a key whose TTL the master already extended.");

ABSL_FLAG(bool, journal_omit_redundant_writes, true,
          "If true, omit journal writes for keys during full sync that are yet to be reached by "
          "the serialization loop. Reduces full sync overhead");

ABSL_FLAG(int64_t, tracking_table_max_keys, -1,
          "Maximum number of keys in the client tracking tables of all namespaces. When exceeded, "
          "tracked keys are dropped and their clients get invalidation messages. 0 - no limit, "
          "-1 - the estimated memory of the tables is limited to ~10% of maxmemory instead.");

namespace dfly {

using namespace std;
using namespace util;
using absl::GetFlag;
using namespace facade;
using Payload = journal::Entry::Payload;

namespace {

constexpr auto kPrimeSegmentSize = PrimeTable::kSegBytes;

// mi_malloc good size is 32768. i.e. we have malloc waste of 1.5%.
static_assert(kPrimeSegmentSize <= 32304);

class PrimeEvictionPolicy {
 public:
  static constexpr bool can_evict = true;  // we implement eviction functionality.
  static constexpr bool can_gc = true;

  // mem_offset - memory_offset that we should account for in addition to DbSlice::memory_budget.
  // May be negative.
  PrimeEvictionPolicy(const DbContext& cntx, bool can_evict, ssize_t mem_offset, ssize_t soft_limit,
                      DbSlice* db_slice, bool apply_memory_limit)
      : db_slice_(db_slice),
        mem_offset_(mem_offset),
        soft_limit_(soft_limit),
        cntx_(cntx),
        can_evict_(can_evict),
        apply_memory_limit_(apply_memory_limit) {
  }

  // A hook function that is called every time a segment is full and requires splitting.
  void RecordSplit(PrimeTable::Segment_t* segment) {
    DVLOG(2) << "split: " << segment->SlowSize() << "/" << segment->capacity();
  }

  void OnMove(PrimeTable::Cursor source, PrimeTable::Cursor dest) {
  }

  bool CanGrow(const PrimeTable& tbl) const;

  unsigned GarbageCollect(const PrimeTable::HotBuckets& eb, PrimeTable* me);
  unsigned Evict(const PrimeTable::HotBuckets& eb, PrimeTable* me);

  unsigned evicted() const {
    return evicted_;
  }

  unsigned checked() const {
    return checked_;
  }

 private:
  DbSlice* db_slice_;
  ssize_t mem_offset_;
  ssize_t soft_limit_ = 0;
  const DbContext cntx_;

  unsigned evicted_ = 0;
  unsigned checked_ = 0;

  // unlike static constexpr can_evict, this parameter tells whether we can evict
  // items in runtime.
  const bool can_evict_;
  const bool apply_memory_limit_;
};

bool PrimeEvictionPolicy::CanGrow(const PrimeTable& tbl) const {
  ssize_t mem_available = db_slice_->memory_budget() + mem_offset_;
  if (!apply_memory_limit_ || mem_available > soft_limit_)
    return true;

  DCHECK_LE(tbl.size(), tbl.capacity());
  DCHECK_GT(tbl.size(), 0u);

  // We take a conservative stance here -
  // we estimate how much memory we will take with the current capacity
  // even though we may currently use less memory.
  // see https://github.com/dragonflydb/dragonfly/issues/256#issuecomment-1227095503
  size_t table_free_items = ((tbl.capacity() - tbl.size()) + PrimeTable::kSegCapacity);

  size_t obj_memory_usage = db_slice_->GetDBTable(cntx_.db_index)->stats.obj_memory_usage;
  size_t avg_obj_size = obj_memory_usage / tbl.size();

  // Catch significant discrepancies in average object size estimation.
  // Note that this may happen if for example, db0 hosts a lot of small keys,
  // db1 hosts huge keys etc. The goal of this comparison is to detect these cases and
  // confirm that discrepancy is justified. Once we gather empirical evidence,
  // we can remove this check and drop `db_slice_->bytes_per_object()` computation entirely.
  if (avg_obj_size * 20 < db_slice_->bytes_per_object() ||
      avg_obj_size > db_slice_->bytes_per_object() * 20) {
    LOG_EVERY_T(WARNING, 1) << "Avg object size estimation for the table is " << avg_obj_size
                            << " vs "
                            << " overall object size estimation " << db_slice_->bytes_per_object();
  }
  size_t obj_bytes_estimation =
      (avg_obj_size * table_free_items) * GetFlag(FLAGS_table_growth_margin);

  bool can_grow = mem_available > int64_t(PrimeTable::kSegBytes + obj_bytes_estimation);
  if (can_grow) {
    VLOG(1) << "free_items: " << table_free_items << ", obj_bytes: " << avg_obj_size << " vs "
            << db_slice_->bytes_per_object() << " "
            << " mem_available: " << mem_available;
  } else {
    LOG_EVERY_T(INFO, 1) << "Can't grow, free_items " << table_free_items
                         << ", obj_bytes: " << avg_obj_size << " vs "
                         << db_slice_->bytes_per_object() << " "
                         << " mem_available: " << mem_available;
  }

  return can_grow;
}

unsigned PrimeEvictionPolicy::GarbageCollect(const PrimeTable::HotBuckets& eb, PrimeTable* me) {
  unsigned res = 0;

  if (db_slice_->IsJournalAppendBlocked()) {
    return res;
  }

  // Disable flush journal changes to prevent preemtion in GarbageCollect.
  journal::DisableFlushGuard journal_flush_guard;

  // bool should_print = (eb.key_hash % 128) == 0;

  // based on tests - it's more efficient to pass regular buckets to gc.
  // stash buckets are filled last so much smaller change they have expired items.
  unsigned num_buckets =
      std::min<unsigned>(PrimeTable::HotBuckets::kRegularBuckets, eb.num_buckets);
  for (unsigned i = 0; i < num_buckets; ++i) {
    auto bucket_it = eb.at(i);
    for (; !bucket_it.is_done(); ++bucket_it) {
      if (bucket_it->first.HasExpire()) {
        ++checked_;
        // Deleting expired keys here without checking the lock table is safe: transaction
        // callbacks are serialized per shard (see EngineShard::running_tx_), so no suspended
        // transaction can hold a reference to this entry while the insert that triggered this
        // GC runs. The running transaction itself cannot reference it either: expiry is
        // evaluated with the transaction's fixed clock (Transaction::time_now_ms_), so any key
        // it already accessed is not expired from this GC's point of view. Locks held by
        // queued (not yet running) transactions don't matter - they hold no references, and
        // for them the key just expired a moment earlier.
        if (db_slice_->TryExpire(cntx_, bucket_it) == DbSlice::ExpireResult::Deleted)
          ++res;
      }
    }
  }

  return res;
}

unsigned PrimeEvictionPolicy::Evict(const PrimeTable::HotBuckets& eb, PrimeTable* me) {
  if (!can_evict_)
    return 0;

  constexpr size_t kNumStashBuckets = ABSL_ARRAYSIZE(eb.probes.stash_buckets);

  // choose "randomly" a stash bucket to evict an item.
  auto bucket_it = eb.probes.stash_buckets[eb.key_hash % kNumStashBuckets];

  // Both the deletion and ShiftRight below must not touch a bucket that is mid-serialization.
  // Eviction bypasses OnChange, so it must also skip buckets that a snapshot has not serialized
  // yet: the evicted key would be missing from the point-in-time snapshot.
  if (!db_slice_->CanDeleteWithoutBlocking(bucket_it.bucket_address()) ||
      !db_slice_->IsBucketSerialized(bucket_it.GetVersion()))
    return 0;

  // Disable flush journal changes to prevent preemtion in evict.
  journal::DisableFlushGuard journal_flush_guard;

  auto last_slot_it = bucket_it;
  last_slot_it += (PrimeTable::kSlotNum - 1);
  if (!last_slot_it.is_done()) {
    // don't evict sticky items
    if (last_slot_it->first.IsSticky()) {
      return 0;
    }

    DbTable* table = db_slice_->GetDBTable(cntx_.db_index);
    auto& lt = table->trans_locks;
    string scratch;
    string_view key = last_slot_it->first.GetSlice(&scratch);
    // do not evict locked keys
    if (lt.Find(LockTag(key)).has_value())
      return 0;

    // log the evicted keys to journal.
    RecordExpiryBlocking(cntx_.db_index, key);
    db_slice_->DelAtomic(cntx_, last_slot_it);

    ++evicted_;
  }
  me->ShiftRight(bucket_it);

  return 1;
}

class AsyncDeleter {
 public:
  template <typename Set> static void EnqueDeletion(uint32_t next, int obj_type, Set* ds);
  static void Shutdown();

  static bool Empty() {
    return head_ == nullptr;
  }

 private:
  static constexpr uint32_t kClearStepSize = 1024;
  struct ClearNode {
    void* ds;
    uint32_t cursor;
    // Advances the node by one step. Deletes the underlying set and returns true
    // when the set is fully cleared; otherwise updates cursor and returns false.
    bool (*step)(ClearNode*);
    ClearNode* next;
    int obj_type;
  };

  static int32_t IdleCb();
  static __thread ClearNode* head_;
};

__thread AsyncDeleter::ClearNode* AsyncDeleter::head_ = nullptr;

// ClearStep returns the next cursor; the table is empty when it equals the
// underlying entries-vector size. DenseSet exposes that as BucketCount();
// OAHSet and OAHMap expose it as Capacity() (BucketCount() omits displacement slots).
template <typename Set> uint32_t ClearStepEnd(Set* s) {
  if constexpr (std::is_same_v<Set, OAHSet> || std::is_same_v<Set, OAHMap>)
    return s->Capacity();
  else
    return s->BucketCount();
}

template <typename Set> void AsyncDeleter::EnqueDeletion(uint32_t next, int obj_type, Set* ds) {
  auto step = +[](ClearNode* n) {
    auto* s = static_cast<Set*>(n->ds);
    n->cursor = s->ClearStep(n->cursor, kClearStepSize);
    if (n->cursor == ClearStepEnd(s)) {
      CompactObj::DeleteMR<Set>(s);
      return true;
    }
    return false;
  };
  bool launch_task = (head_ == nullptr);
  head_ = new ClearNode{ds, next, step, head_, obj_type};
  ProactorBase* pb = ProactorBase::me();
  DCHECK(pb);
  DVLOG(2) << "Adding async deletion task, thread " << pb->GetPoolIndex() << " " << launch_task;
  if (launch_task) {
    pb->AddOnIdleTask(&IdleCb, "async_deleter");
  }
}

void AsyncDeleter::Shutdown() {
  // we do not bother with deleting objects scheduled for asynchronous deletion
  // during the shutdown. this should work well because we destroy mimalloc heap anyways.
  while (head_) {
    auto* next = head_->next;
    delete head_;
    head_ = next;
  }
}

int32_t AsyncDeleter::IdleCb() {
  if (head_ == nullptr)
    return -1;  // unregister itself.

  if (EngineShard* shard = EngineShard::tlocal(); shard) {
    shard->stats().async_delete_task_invocation_total++;
  }

  auto* current = head_;
  DVLOG(2) << "IdleCb " << current->cursor;
  AtomicMemoryScope scope(current->obj_type);
  if (current->step(current)) {
    head_ = current->next;
    delete current;
  }
  return ProactorBase::kOnIdleMaxLevel;
};

inline void TouchTopKeysIfNeeded(string_view key, DbTable::SampleTopKeys* sample) {
  if (sample) {
    sample->top_keys->Touch(key);
    ++sample->total_samples;
  }
}

inline void TouchHllIfNeeded(string_view key, DbTable::SampleUniqueKeys* sample) {
  if (sample) {
    HllBufferPtr hll_buf;
    hll_buf.size = getDenseHllSize();
    hll_buf.hll = sample->dense_hll;
    pfadd_dense(hll_buf, reinterpret_cast<const uint8_t*>(key.data()), key.size());
    ++sample->total_samples;
  }
}

inline void TouchValuesHistogramIfNeeded(const PrimeValue& pv, base::Histogram* hist) {
  if (hist) {
    hist->Add(pv.Size());
  }
}

inline bool MayDeleteAsynchronously(const PrimeValue& pv) {
  unsigned obj_type = pv.ObjType();
  return (obj_type == OBJ_SET || obj_type == OBJ_HASH) && pv.Encoding() == kEncodingStrMap2;
}

// Implement ChangeConsumerInterface with a single callback for one-shot functions
template <typename F> struct CallbackConsumer : public DbSlice::ChangeConsumerInterface {
  explicit CallbackConsumer(F f) : f_{std::move(f)} {
  }

  void OnChange(DbIndex db_index, const ChangeReq& req) {
    f_(db_index, req);
  }

  F f_;
};

}  // namespace

namespace {

void UpdateSlotStat(string_view key, int64_t delta, DbTable* db, uint64_t SlotStats::*stat,
                    string_view name, std::optional<unsigned> obj_type = std::nullopt,
                    std::optional<SlotId> slot = std::nullopt) {
  if (delta == 0 || !db->slots_stats)
    return;

  DCHECK(!slot || *slot == KeySlot(key));
  const SlotId sid = slot ? *slot : KeySlot(key);
  uint64_t& value = db->slots_stats[sid].*stat;
  if (delta < 0 && value < static_cast<uint64_t>(-delta)) {
    // Legacy glog used in release builds does not support LOG_EVERY_T(DFATAL, ...).
    if (obj_type) {
      LOG_EVERY_T(ERROR, 1) << "Encountered underflow of per-slot " << name << ": " << value
                            << " + " << delta << ", slot: " << sid
                            << ", object type: " << ObjTypeToString(*obj_type) << " (" << *obj_type
                            << ")";
    } else {
      LOG_EVERY_T(ERROR, 1) << "Encountered underflow of per-slot " << name << ": " << value
                            << " + " << delta << ", slot: " << sid;
    }
    DCHECK(false);
    delta = -static_cast<int64_t>(value);
  }
  value += delta;
}

// Returns KeySlot(key) if `db` tracks per-slot stats (cluster mode only), nullopt otherwise.
// Lets an operation compute the slot once for all of its per-slot stat updates.
std::optional<SlotId> StatsSlotOf(string_view key, const DbTable& db) {
  return db.slots_stats ? std::optional<SlotId>(KeySlot(key)) : std::nullopt;
}

}  // namespace

void AccountObjectMemory(string_view key, unsigned type, int64_t delta, DbTable* db,
                         std::optional<SlotId> slot) {
  DCHECK_NE(db, nullptr);
  if (delta == 0)
    return;

  db->stats.AddTypeMemoryUsage(type, delta);
  if (type == OBJ_KEY)
    ChargeMemory(OBJ_KEY, delta);
  UpdateSlotStat(key, delta, db, &SlotStats::memory_bytes, "memory usage", type, slot);
}

void AccountSlotTieredBytes(string_view key, int64_t delta, DbTable* db) {
  DCHECK_NE(db, nullptr);
  UpdateSlotStat(key, delta, db, &SlotStats::tiered_bytes, "tiered usage");
}

#define ADD(x) (x) += o.x

DbStats& DbStats::operator+=(const DbStats& o) {
  constexpr size_t kDbSz = sizeof(DbStats) - sizeof(DbTableStats);
  static_assert(kDbSz == 24);

  DbTableStats::operator+=(o);

  ADD(key_count);
  ADD(prime_capacity);
  ADD(table_mem_usage);

  return *this;
}

SliceEvents& SliceEvents::operator+=(const SliceEvents& o) {
  static_assert(sizeof(SliceEvents) == 144, "You should update this function with new fields");

  ADD(hard_evictions);
  ADD(garbage_collected);
  ADD(stash_unloaded);
  ADD(bumpups);
  ADD(garbage_checked);
  ADD(hits);
  ADD(misses);
  ADD(mutations);
  ADD(insertion_rejections);
  ADD(update);
  ADD(ram_hits);
  ADD(ram_cool_hits);
  ADD(ram_misses);
  ADD(journal_omit);
  ADD(serialize_skip);
  ADD(tracking_keys);
  ADD(tracking_keys_conn_mem);
  ADD(tracking_evicted_keys);
  return *this;
}

#undef ADD

class DbSlice::PrimeBumpPolicy {
 public:
  bool CanBump(const CompactObj& obj) const {
    return !obj.IsSticky();
  }

  void OnMove(PrimeTable::Cursor source, PrimeTable::Cursor dest) {
  }
};

DbSlice::DbSlice(uint32_t index, bool cache_mode, EngineShard* owner, Namespace* ns)
    : shard_id_(index),
      cache_mode_(cache_mode),
      owner_(owner),
      ns_(ns),
      client_tracking_map_(owner->memory_resource()) {
  CHECK(ns_ != nullptr);
  db_arr_.emplace_back();
  CreateDb(0);
  journal_omit_redundant_writes_ = absl::GetFlag(FLAGS_journal_omit_redundant_writes);
}

DbSlice::~DbSlice() {
  // we do not need this code but it's easier to debug in case we encounter
  // memory allocation bugs during delete operations.

  for (auto& db : db_arr_) {
    if (!db)
      continue;
    db.reset();
  }

  ShutdownThreadLocal();
}

void DbSlice::ShutdownThreadLocal() {
  AsyncDeleter::Shutdown();
}

bool DbSlice::TEST_IsAsyncDeletionQueueEmpty() {
  return AsyncDeleter::Empty();
}

void DbSlice::PrepareForSingleShotHeapDestroy() {
  client_tracking_map_.clear();
  tracking_keys_conn_mem_ = 0;
  pending_send_map_.clear();
  doc_del_cb_ = {};

  // These use the default allocator, not the arena, and therefore destructed normally.
  DCHECK(uniq_fps_.empty());
  DCHECK(fetched_items_.empty());
  DCHECK(change_cb_.empty());

  for (auto& db : db_arr_) {
    if (!db)
      continue;
    DCHECK_EQ(db->use_count(), 1u);
    db->PrepareForSingleShotHeapDestroy();
  }
}

auto DbSlice::GetStats() const -> Stats {
  Stats s;
  s.events = events_;
  s.events.tracking_keys = client_tracking_map_.size();
  s.events.tracking_keys_conn_mem = tracking_keys_conn_mem_;
  s.db_stats.resize(db_arr_.size());

  for (size_t i = 0; i < db_arr_.size(); ++i) {
    if (!db_arr_[i])
      continue;
    const auto& db_wrap = *db_arr_[i];
    DbStats& stats = s.db_stats[i];
    stats = db_wrap.stats;
    stats.key_count = db_wrap.prime.size();
    stats.prime_capacity = db_wrap.prime.capacity();
    stats.table_mem_usage = db_wrap.table_memory();
  }
  auto co_stats = CompactObj::GetStatsThreadLocal();
  s.small_string_bytes = co_stats.small_string_bytes;

  return s;
}

SlotStats DbSlice::GetSlotStats(SlotId sid) const {
  SlotStats stats;
  AddSlotStats({&sid, 1}, {&stats, 1});
  return stats;
}

void DbSlice::AddSlotStats(absl::Span<const SlotId> slots, absl::Span<SlotStats> dest) const {
  DCHECK_EQ(slots.size(), dest.size());
  for (const auto& db : db_arr_) {
    // slots_stats is null outside real cluster mode.
    if (db && db->slots_stats) {
      for (size_t i = 0; i < slots.size(); ++i)
        dest[i] += db->slots_stats[slots[i]];
    }
  }
}

namespace {

const QList* TieredListOf(const PrimeValue& pv) {
  if (pv.ObjType() != OBJ_LIST || pv.Encoding() != kEncodingQL2)
    return nullptr;
  return static_cast<const QList*>(pv.RObjPtr());
}

}  // namespace

DbSlice::AutoUpdater::AutoUpdater() {
}

DbSlice::AutoUpdater::AutoUpdater(AutoUpdater&& o) noexcept {
  *this = std::move(o);
}

DbSlice::AutoUpdater& DbSlice::AutoUpdater::operator=(AutoUpdater&& o) noexcept {
  Run();
  fields_ = o.fields_;
  o.Cancel();
  return *this;
}

DbSlice::AutoUpdater::~AutoUpdater() {
  Run();
}

void DbSlice::AutoUpdater::ReduceHeapUsage() {
  // The baseline is up to date even if a blocking tiered read uploaded the value mid-scope:
  // such reads are followed by ResyncBaseline(). Subtracting it keeps this call idempotent.
  DbTable* table = fields_.db_slice->GetDBTable(fields_.db_ind);
  AccountObjectMemory(fields_.key, fields_.orig_obj_type, -int64_t(fields_.orig_value_heap_size),
                      table, StatsSlot(*table));

  // Reset to avoid double accounting, and sync the type after accounting.
  fields_.orig_value_heap_size = 0;
  fields_.orig_obj_type = fields_.it->second.ObjType();
  ResyncTieredList();
}

void DbSlice::AutoUpdater::ResyncBaseline() {
  const PrimeValue& pv = fields_.it->second;
  fields_.orig_value_heap_size = pv.MallocUsed();
  fields_.orig_obj_type = pv.ObjType();
  ResyncTieredList();
}

void DbSlice::AutoUpdater::ResyncTieredList() {
  fields_.orig_tiered_list = TieredListOf(fields_.it->second);
  fields_.orig_tiering_accounted =
      fields_.orig_tiered_list ? fields_.orig_tiered_list->TieringAccountedBytes() : 0;
}

void DbSlice::AutoUpdater::Run() {
  if (fields_.db_slice == nullptr) {
    return;
  }

  // Check that AutoUpdater does not run after a key was removed.
  // If this CHECK() failed for you, it probably means that you deleted a key while having an auto
  // updater in scope. You'll probably want to call Run() (or Cancel() - but be careful).
  DCHECK(IsValid(fields_.db_slice->db_arr_[fields_.db_ind]->prime.Find(fields_.key)));

  CHECK_NE(fields_.db_slice, nullptr);

  const PrimeValue& pv = fields_.it->second;
  CompactObjType current_type = pv.ObjType();
  int64_t current_size = static_cast<int64_t>(pv.MallocUsed());

  // List node tiering callbacks may have run while the operation was blocked on a node load.
  // They already accounted their changes, so exclude them from the size observed here.
  if (const QList* ql = TieredListOf(pv); ql && ql == fields_.orig_tiered_list)
    current_size -= ql->TieringAccountedBytes() - fields_.orig_tiering_accounted;
  DbTable* table = fields_.db_slice->GetDBTable(fields_.db_ind);
  const std::optional<SlotId> slot = StatsSlot(*table);

  if (current_type != fields_.orig_obj_type) {
    // Type changed: remove old size from old type, add new size to new type separately.
    // Applying (current_size - orig_size) to the new type would incorrectly subtract
    // from a counter that never had the original bytes added to it.
    AccountObjectMemory(fields_.key, fields_.orig_obj_type,
                        -static_cast<int64_t>(fields_.orig_value_heap_size), table, slot);
    AccountObjectMemory(fields_.key, current_type, current_size, table, slot);
  } else {
    AccountObjectMemory(fields_.key, current_type,
                        current_size - static_cast<int64_t>(fields_.orig_value_heap_size), table,
                        slot);
  }

  fields_.db_slice->PostUpdate(fields_.db_ind, fields_.key, slot);
  Cancel();  // Reset to not run again
}

void DbSlice::AutoUpdater::Cancel() {
  this->fields_ = {};
}

std::optional<SlotId> DbSlice::AutoUpdater::StatsSlot(const DbTable& table) {
  if (!fields_.slot)
    fields_.slot = StatsSlotOf(fields_.key, table);
  return fields_.slot;
}

DbSlice::AutoUpdater::AutoUpdater(DbIndex db_ind, std::string_view key, const Iterator& it,
                                  DbSlice* db_slice, std::optional<SlotId> slot)
    : fields_{.db_slice = db_slice,
              .db_ind = db_ind,
              .it = it,
              .key = key,
              .orig_value_heap_size = it->second.MallocUsed(),
              .orig_obj_type = it->second.ObjType(),
              .slot = slot} {
  DCHECK(IsValid(it));
  ResyncTieredList();
}

DbSlice::ItAndUpdater DbSlice::FindMutable(const Context& cntx, string_view key) {
  return std::move(FindMutableInternal(cntx, key, std::nullopt).value());
}

OpResult<DbSlice::ItAndUpdater> DbSlice::FindMutable(const Context& cntx, string_view key,
                                                     unsigned req_obj_type) {
  return FindMutableInternal(cntx, key, req_obj_type);
}

OpResult<DbSlice::ItAndUpdater> DbSlice::FindMutableInternal(const Context& cntx, string_view key,
                                                             std::optional<unsigned> req_obj_type) {
  auto res = FindInternal(cntx, key, req_obj_type, LookupMode::kMutable);
  RETURN_ON_BAD_STATUS(res);

  auto it = Iterator(*res, StringOrView::FromView(key));

  auto omit = DetermineOmitPossibility(cntx, ChangeReq{it.GetInnerIt()});
  if (!omit.skip_serialize)
    PreUpdateBlocking(cntx.db_index, it);

  // PreUpdate() might have caused a deletion of `it`
  if (res->IsOccupied()) {
    DCHECK_GE(db_arr_[cntx.db_index]->stats.obj_memory_usage, (*res)->second.MallocUsed());

    return {{.it = it,
             .post_updater = AutoUpdater{cntx.db_index, key, it, this},
             .is_new = false,
             .omitted_journal = omit.omit_journal}};
  }

  return OpStatus::KEY_NOTFOUND;
}

DbSlice::ConstIterator DbSlice::FindReadOnly(const Context& cntx, std::string_view key) const {
  auto res = FindInternal(cntx, key, std::nullopt, LookupMode::kReadOnly);
  return {*res, StringOrView::FromView(key)};
}

OpResult<DbSlice::ConstIterator> DbSlice::FindReadOnly(const Context& cntx, string_view key,
                                                       unsigned req_obj_type) const {
  auto res = FindInternal(cntx, key, req_obj_type, LookupMode::kReadOnly);
  if (res.ok()) {
    return ConstIterator(*res, StringOrView::FromView(key));
  }
  return res.status();
}

auto DbSlice::FindInternal(const Context& cntx, string_view key, optional<unsigned> req_obj_type,
                           LookupMode mode) const -> OpResult<PrimeIterator> {
  if (!IsDbValid(cntx.db_index)) {  // Can it even happen?
    LOG(DFATAL) << "Invalid db index " << cntx.db_index;
    return OpStatus::KEY_NOTFOUND;
  }

  auto& db = *db_arr_[cntx.db_index];
  const uint64_t key_hash = db.prime.DoHash(key);
  PrimeIterator it = db.prime.Find(key, key_hash);

  // Only read-only lookups count misses. TryExpire may suspend on the journal append, and a flush
  // may have replaced the table meanwhile, so do not use `db` here.
  auto record_miss = [&] {
    if (mode == LookupMode::kReadOnly) {
      events_.misses++;
      db_arr_[cntx.db_index]->stats.events.misses++;
    }
  };

  if (!IsValid(it)) {
    record_miss();
    return OpStatus::KEY_NOTFOUND;
  }

  TouchTopKeysIfNeeded(key, db.sample_top_keys);
  TouchHllIfNeeded(key, db.sample_unique_keys);
  TouchValuesHistogramIfNeeded(it->second, db.sample_values_hist);

  if (it->first.HasExpire()) {
    ExpireResult res = TryExpire(cntx, it);

    // A mutable lookup waits for the serialization like any write and retries, so the expiry is
    // journaled before the write. The table may be replaced meanwhile, so do not use `db`.
    while (res == ExpireResult::Deferred && mode == LookupMode::kMutable) {
      // With tagged chunks disabled, a suspended stream mutex holder has a bucket dependency.
      if (IsJournalAppendBlocked())
        WaitForNoBucketBlocked();
      else
        CallChangeCallbacks(cntx.db_index, ChangeReq{it});

      it = db_arr_[cntx.db_index]->prime.Find(key, key_hash);
      if (!IsValid(it))
        return OpStatus::KEY_NOTFOUND;
      res = TryExpire(cntx, it);
    }

    // Hide expired keys that were not deleted from read lookups. Mutable lookups must still see
    // paused ones: the entry is physically present, and reporting it missing would make AddOrFind
    // insert a duplicate. On a replica only replicated writes mutate, so client commands that
    // look up keys mutably (e.g. XPENDING) must not see them either.
    const bool hide_expired =
        mode == LookupMode::kReadOnly || (owner_->IsReplica() && cntx.hide_expired);
    if (res == ExpireResult::Deleted || (res != ExpireResult::Valid && hide_expired)) {
      record_miss();
      return OpStatus::KEY_NOTFOUND;
    }
  }

  DCHECK(IsValid(it));

  // Read-only lookups preempt only after deleting the entry, so `db` is valid for them here.
  if (req_obj_type.has_value() && it->second.ObjType() != req_obj_type.value()) {
    record_miss();
    return OpStatus::WRONG_TYPE;
  }

  // A bump moves an entry one slot left in its regular bucket or out of a stash bucket, so an
  // entry in the first slot of a regular bucket is not recorded. If this callback also bumps the
  // entry in slot 1, the two swap and this one is not bumped back. Both were looked up in the same
  // callback, so neither order is more recent; recording both made the outcome depend on the order
  // fetched_items_ iterates in.
  if (IsCacheMode() && (it.bucket_id() >= PrimeTable::kBucketNum || it.slot_id() > 0)) {
    fetched_items_.insert({key_hash, cntx.db_index});
  }

  switch (mode) {
    case LookupMode::kMutable:
      events_.mutations++;
      break;
    case LookupMode::kReadOnly:
      events_.hits++;
      db.stats.events.hits++;
      if (db.slots_stats) {
        db.slots_stats[KeySlot(key)].total_reads++;
      }
      if (it->second.IsExternal()) {
        if (it->second.IsCool())
          events_.ram_cool_hits++;
        else
          events_.ram_misses++;
      } else {
        events_.ram_hits++;
      }
      break;
  }

  auto& pv = it->second;

  // Cancel any pending stashes of looked up values
  // Rationale: we either look it up for reads - and then it's hot, or alternatively,
  // we follow up with modifications, so the pending stash becomes outdated.
  if (pv.HasStashPending()) {
    owner_->tiered_storage()->CancelStash(std::make_pair(cntx.db_index, key), &pv);
  }

  // Fetch back cool items
  if (pv.IsExternal() && pv.IsCool()) {
    pv = owner_->tiered_storage()->Warmup(cntx.db_index, key, pv.GetCool());
  }

  // Mark this entry as being looked up. We use key (first) deliberately to preserve the hotness
  // attribute of the entry in case of value overrides.
  it->first.SetTouched(true);

  return it;
}

OpResult<DbSlice::ItAndUpdater> DbSlice::AddOrFind(const Context& cntx, string_view key,
                                                   std::optional<unsigned> req_obj_type) {
  DCHECK(IsDbValid(cntx.db_index));

  auto res = FindMutableInternal(cntx, key, req_obj_type);
  if (res.ok() || res.status() == OpStatus::WRONG_TYPE)
    return res;

  // It's a new entry.
  CHECK(res.status() == OpStatus::KEY_NOTFOUND) << res.status();

  // Call change callbacks on the computed set of buckets that can be affected by the insert
  bool skip_serialize = false;
  bool omit_journal = false;
  DbTable& db = *db_arr_[cntx.db_index];

  if (!change_cb_.empty()) {
    for (bool consistent = false; !consistent;) {
      auto bucket_set = db.prime.CVCUponInsert(key);

      // We skip calling callbacks, so the bucket set is consistent and we break
      if (auto omit = DetermineOmitPossibility(cntx, bucket_set); omit.skip_serialize) {
        skip_serialize = true;
        omit_journal = omit.omit_journal;
        break;
      }

      CallChangeCallbacks(cntx.db_index, bucket_set);

      // Repeat the change callbacks if the target set changed
      // The operation is finite as eventually all target buckets will be visited
      consistent = (bucket_set == db.prime.CVCUponInsert(key));
    }
  }

  ssize_t memory_offset = -key.size();
  size_t reclaimed = 0;
  // If we are low on memory due to cold storage, free some memory.
  if (owner_->tiered_storage()) {
    // At least 40KB bytes to cover potential segment split.
    ssize_t red_line = std::max<size_t>(key.size() * 2, 40_KB);
    if (memory_budget_ < red_line) {
      size_t goal = red_line - memory_budget_;
      reclaimed = owner_->tiered_storage()->ReclaimMemory(goal);
      memory_budget_ += reclaimed;
    }

    // CoolMemoryUsage is the memory that we can always reclaim, like in the block above,
    // therefore we include it for PrimeEvictionPolicy considerations.
    memory_offset += owner_->tiered_storage()->CoolMemoryUsage();
  }

  // In case we are loading from rdb file or replicating we want to disable conservative memory
  // checks (inside PrimeEvictionPolicy::CanGrow) and reject insertions only after we pass max
  // memory limit. When loading a snapshot created by the same server configuration (memory and
  // number of shards) we will create a different dash table segment directory tree, because the
  // tree shape is related to the order of entries insertion. Therefore when loading data from
  // snapshot or from replication the conservative memory checks might fail as the new tree might
  // have more segments. Because we dont want to fail loading a snapshot from the same server
  // configuration we disable this checks on loading and replication.
  bool apply_memory_limit =
      !owner_->IsReplica() && !(ServerState::tlocal()->gstate() == GlobalState::LOADING);

  // If we are over limit in non-cache scenario, just be conservative and throw.
  if (apply_memory_limit && !IsCacheMode() && memory_budget_ + memory_offset < 0) {
    LOG_EVERY_T(WARNING, 1) << "AddOrFind: over limit, budget: " << memory_budget_
                            << " reclaimed: " << reclaimed << " offset: " << memory_offset;
    events_.insertion_rejections++;
    return OpStatus::OUT_OF_MEMORY;
  }

  ssize_t soft_budget_limit =
      (0.3 * max_memory_limit.load(memory_order_relaxed)) / shard_set->size();
  PrimeEvictionPolicy evp{cntx,          (IsCacheMode() && !owner_->IsReplica()),
                          memory_offset, soft_budget_limit,
                          this,          apply_memory_limit};

  // Fast-path if change_cb_ is empty so we Find or Add using
  // the insert operation: twice more efficient.
  PrimeIterator it;

  ssize_t table_before = db.prime.mem_usage();

  try {
    it = db.prime.InsertNew(key, PrimeValue{}, evp);
  } catch (bad_alloc& e) {
    LOG_EVERY_T(WARNING, 1) << "AddOrFind: InsertNew failed, budget: " << memory_budget_
                            << " reclaimed: " << reclaimed << " offset: " << memory_offset;
    events_.insertion_rejections++;
    return OpStatus::OUT_OF_MEMORY;
  }

  events_.mutations++;
  ssize_t table_increase = db.prime.mem_usage() - table_before;

  // Table storage is shared infrastructure rather than object memory.
  ChargeMemory(kUntrackedMemory, table_increase);
  memory_budget_ -= table_increase;

  table_memory_ += table_increase;
  entries_count_++;

  const std::optional<SlotId> slot = StatsSlotOf(key, db);
  if (it->first.IsInline()) {
    ++db.stats.inline_keys;
  } else {
    AccountObjectMemory(key, OBJ_KEY, it->first.MallocUsed(), &db, slot);  // Account for key
  }

  DCHECK_EQ(it->second.MallocUsed(), 0UL);  // Make sure accounting is no-op

  if (!skip_serialize)
    it.SetVersion(NextVersion());

  TouchTopKeysIfNeeded(key, db.sample_top_keys);
  TouchHllIfNeeded(key, db.sample_unique_keys);

  events_.garbage_collected = db.prime.garbage_collected();
  events_.stash_unloaded = db.prime.stash_unloaded();
  db.stats.events.evicted_keys += evp.evicted();
  events_.hard_evictions += evp.evicted();
  events_.garbage_checked += evp.checked();
  if (slot) {
    db.slots_stats[*slot].key_count += 1;
  }

  return ItAndUpdater{
      .it = Iterator(it, StringOrView::FromView(key)),
      .post_updater{cntx.db_index, key, Iterator(it, StringOrView::FromView(key)), this, slot},
      .is_new = true,
      .omitted_journal = omit_journal};
}

void DbSlice::ActivateDb(DbIndex db_ind) {
  if (db_arr_.size() <= db_ind)
    db_arr_.resize(db_ind + 1);
  CreateDb(db_ind);
}

void DbSlice::DelAtomic(Context cntx, PrimeIterator it, DbTable* db_table, bool async) {
  CHECK(IsValid(it));
  // 'it' is a raw iterator, so nothing below may suspend.
  FiberAtomicGuard guard;

  DbTable* table = db_table ? db_table : db_arr_[cntx.db_index].get();
  auto obj_type = it->second.ObjType();
  string scratch;
  string_view key = it->first.GetSlice(&scratch);

  if (obj_type == OBJ_STREAM) {
    // A blocked XREADGROUP watches a key that can never become ready again once the stream is
    // gone. Mark it awakened so that the readiness check re-evaluates it and the reader learns
    // that its consumer group disappeared. The awakened keys are dispatched by the transaction
    // that performs this deletion when it concludes.
    if (auto* bc = ns_->GetBlockingController(owner_->shard_id()); bc) {
      bc->Awaken(table->index, key);
    }
  } else if (doc_del_cb_ && (obj_type == OBJ_JSON || obj_type == OBJ_HASH)) {
    doc_del_cb_(key, cntx, it->second);
  }

  PerformDeletionAtomic(it, key, table, async);
}

void DbSlice::DelMutable(Context cntx, ItAndUpdater it_updater) {
  it_updater.post_updater.Run();
  DelAtomic(cntx, it_updater.it.GetInnerIt());
}

void DbSlice::FlushSlotsFb(const cluster::SlotSet& slot_ids, uint64_t next_version,
                           const DbTableArray& tables, ChangeConsumerInterface* consumer) {
  VLOG(1) << "Start FlushSlotsFb";

  // Slot deletion can take time as it traverses all databases, hence it runs in a fiber.
  // We want to flush all the data of a slot that was added till the time the call to FlushSlots
  // was made. Therefore we delete slots entries with version < next_version.
  // next_version and the on_change callback are registered synchronously in FlushSlots
  // so that entries inserted after the flush was initiated (e.g. by concurrent RDB loading)
  // get version >= next_version and survive.
  uint64_t del_count = 0;

  // Explicitly copy table smart pointer to keep reference count up (flushall drops it)
  boost::intrusive_ptr<DbTable> table;
  size_t memory_before = 0, memory_after = 0;

  DbContext db_cntx;
  db_cntx.time_now_ms = GetCurrentTimeMs();

  std::string tmp;
  auto iterate_bucket = [&](PrimeTable::bucket_iterator it) {
    it.AdvanceIfNotOccupied();
    while (!it.is_done()) {
      std::string_view key = it->first.GetSlice(&tmp);
      SlotId sid = KeySlot(key);
      if (slot_ids.Contains(sid) && it.GetVersion() < next_version) {
        // We use copy of table smart pointer and pass it as table because FLUSHALL can drop table.
        DelAtomic(db_cntx, it, table.get());
        ++del_count;
      }
      ++it;
    }
  };

  ServerState& etl = *ServerState::tlocal();
  const float cpu_budget = GetFlag(FLAGS_migration_buckets_cpu_budget);
  base::CycleBucketAggregator& cpu_aggregator = owner_->migration_cpu_aggregator();
  for (DbIndex db_ind = 0; db_ind < tables.size() && etl.gstate() != GlobalState::SHUTTING_DOWN;
       ++db_ind) {
    table = tables[db_ind];

    // FLUSHDB/FLUSHALL replaces the table and subtracts its remaining keys from entries_count_.
    // Skip replaced tables before traversal and after each yield to avoid subtracting keys twice.
    if (!table || table != db_arr_[db_ind])
      continue;

    db_cntx.db_index = db_ind;
    memory_before += table->table_memory() + table->stats.obj_memory_usage;
    PrimeTable* pt = &table->prime;
    PrimeTable::Cursor cursor;

    do {
      {
        base::CpuTimeGuard guard(&cpu_aggregator);
        cursor = pt->TraverseBuckets(cursor, iterate_bucket);
      }

      // DelAtomic above only marks the watchers of a deleted stream as awakened; normally the
      // deleting transaction dispatches them when it concludes. This fiber has no such transaction,
      // so dispatch here - between bucket traversals, where preempting in a readiness check is
      // safe.
      if (auto* bc = ns_->GetBlockingController(owner_->shard_id());
          bc && owner_->GetContTx() == nullptr) {
        bc->NotifyPending();
      }

      while (cursor && etl.gstate() != GlobalState::SHUTTING_DOWN &&
             cpu_aggregator.IsOverloaded(cpu_budget)) {
        ThisFiber::SleepFor(300us);
      }
    } while (cursor && table == db_arr_[db_ind] && etl.gstate() != GlobalState::SHUTTING_DOWN);
    memory_after += table->table_memory() + table->stats.obj_memory_usage;
  }

  VLOG(1) << "FlushSlotsFb del count is: " << del_count;
  if (!UnregisterOnChange(consumer))
    LOG(DFATAL) << "UnregisterOnChange failed";

  if (absl::GetFlag(FLAGS_cluster_flush_decommit_memory)) {
    int64_t start = absl::GetCurrentTimeNanos();
    etl.DecommitMemory(ServerState::kDataHeap);
    int64_t took = absl::GetCurrentTimeNanos() - start;

    LOG(INFO) << "Memory decommit took " << took << "ns, deleted " << del_count << ", memory delta "
              << (static_cast<int64_t>(memory_before) - static_cast<int64_t>(memory_after));
  }
}

void DbSlice::FlushSlots(const cluster::SlotRanges& slot_ranges) {
  cluster::SlotSet slot_set(slot_ranges);
  InvalidateSlotWatches(slot_set);

  // Capture the tables and version synchronously so the callback and fiber use the same snapshot.
  // Entries inserted after this point get version >= next_version and survive the flush.
  uint64_t next_version = NextVersion();
  auto tables = std::make_shared<const DbTableArray>(db_arr_);

  auto shared_slots = std::make_shared<cluster::SlotSet>(std::move(slot_set));

  // Register the on_change callback synchronously so that bucket modifications between
  // FlushSlots returning and the fiber starting are caught (the callback deletes old entries
  // before the bucket version is bumped, preventing the traversal from skipping them).
  auto on_change = [this, shared_slots, next_version, tables](DbIndex db_index,
                                                              const ChangeReq& req) {
    // New or replaced tables are outside this flush. Serializers may still pass buckets from old
    // tables, whose keys FLUSHDB/FLUSHALL already subtracted from entries_count_.
    if (db_index >= tables->size() || (*tables)[db_index] != db_arr_[db_index])
      return;

    FiberAtomicGuard fg;
    base::CpuTimeGuard guard(&owner_->migration_cpu_aggregator());

    auto process_bucket = [&](PrimeTable::bucket_iterator it) {
      std::string tmp;
      it.AdvanceIfNotOccupied();
      while (!it.is_done()) {
        std::string_view key = it->first.GetSlice(&tmp);
        SlotId sid = KeySlot(key);
        if (shared_slots->Contains(sid) && it.GetVersion() < next_version) {
          DbContext cntx;
          cntx.time_now_ms = GetCurrentTimeMs();
          cntx.db_index = db_index;
          DelAtomic(cntx, it);
        }
        ++it;
      }
    };

    for (auto it : req.buckets()) {
      if (!it.is_done() && it.GetVersion() < next_version)
        process_bucket(it);
    }
  };

  auto consumer = std::make_unique<CallbackConsumer<decltype(on_change)>>(std::move(on_change));
  RegisterOnChange(consumer.get());

  fb2::Fiber::Opts opts{.priority = fb2::FiberPriority::BACKGROUND, .name = "flush_slots"};
  fb2::Fiber(opts, [this, shared_slots, next_version, tables, consumer = std::move(consumer)]() {
    FlushSlotsFb(*shared_slots, next_version, *tables, consumer.get());
  }).Detach();
}

util::fb2::Fiber DbSlice::FlushDbIndexes(const std::vector<DbIndex>& indexes) {
  bool clear_tiered = owner_->tiered_storage() != nullptr;

  if (clear_tiered)
    RemoveOffloadedEntriesFromTieredStorage(indexes, db_arr_);

  DbTableArray flush_db_arr(db_arr_.size());

  for (DbIndex index : indexes) {
    if (index == 0) {
      // TODO: Async dealloc?
      // TODO: Drop of global HNSW index doesn't respect per-shard ordering
      owner_->search_indices()->DropAllIndices();
    }

    table_memory_ -= db_arr_[index]->table_memory();
    entries_count_ -= db_arr_[index]->prime.size();

    InvalidateDbWatches(index);
    flush_db_arr[index] = std::move(db_arr_[index]);

    CreateDb(index);
    std::swap(db_arr_[index]->trans_locks, flush_db_arr[index]->trans_locks);

    // Unlike the key_count/memory_bytes gauges, traffic counters are cumulative history.
    db_arr_[index]->stats.events = flush_db_arr[index]->stats.events;
    const auto& old_slots = flush_db_arr[index]->slots_stats;
    auto& new_slots = db_arr_[index]->slots_stats;
    if (old_slots && new_slots) {
      for (SlotId sid = 0; sid <= kMaxSlotNum; ++sid) {
        new_slots[sid].total_reads = old_slots[sid].total_reads;
        new_slots[sid].total_writes = old_slots[sid].total_writes;
      }
    }
  }

  LOG_IF(DFATAL, !fetched_items_.empty())
      << "Some operation might bumped up items outside of a transaction";

  ShardId shard_id = owner_->shard_id();
  auto cb = [flush_db_arr = std::move(flush_db_arr), shard_id]() mutable {
    VLOG(2) << "Drakarys shard " << shard_id << " cb entered (pre-destructors)"
            << " rss="
            << strings::HumanReadableNumBytes(rss_mem_current.load(std::memory_order_relaxed));
    flush_db_arr.clear();
    ServerState::tlocal()->DecommitMemory(ServerState::kDataHeap | ServerState::kBackingHeap |
                                          ServerState::kGlibcmalloc);
    VLOG(2) << "Drakarys shard " << shard_id << " finished decommit"
            << " rss="
            << strings::HumanReadableNumBytes(rss_mem_current.load(std::memory_order_relaxed));
  };

  return {"flush_dbs", std::move(cb)};
}

util::fb2::Fiber DbSlice::FlushDb(DbIndex db_ind) {
  DVLOG(1) << "Flushing db " << db_ind;

  // clear client tracking map and free the copy of a key held by the cursor.
  client_tracking_map_.clear();
  tracking_keys_conn_mem_ = 0;
  std::string{}.swap(tracking_trim_cursor_);

  if (db_ind != kDbAll)  // Flush a single database if a specific index is provided
    return FlushDbIndexes({db_ind});

  std::vector<DbIndex> indexes;
  indexes.reserve(db_arr_.size());
  for (DbIndex i = 0; i < db_arr_.size(); ++i) {
    if (db_arr_[i]) {
      indexes.push_back(i);
    }
  }

  return FlushDbIndexes(indexes);
}

void DbSlice::AddExpire(DbIndex db_ind, const Iterator& main_it, uint64_t at) {
  bool had_expire = main_it->first.HasExpire();
  bool was_inline = main_it->first.IsInline();
  ssize_t old_malloc = static_cast<ssize_t>(main_it->first.MallocUsed());

  main_it->first.SetExpireTime(at);

  auto& db = *db_arr_[db_ind];
  ssize_t new_malloc = static_cast<ssize_t>(main_it->first.MallocUsed());
  if (was_inline && !main_it->first.IsInline()) {
    --db.stats.inline_keys;
    AccountObjectMemory(main_it.key(), OBJ_KEY, new_malloc, &db);
  } else if (new_malloc != old_malloc) {
    AccountObjectMemory(main_it.key(), OBJ_KEY, new_malloc - old_malloc, &db);
  }

  if (!had_expire)
    ++db.stats.expire_count;
}

bool DbSlice::RemoveExpire(DbIndex db_ind, const Iterator& main_it) {
  if (!main_it->first.HasExpire())
    return false;

  DCHECK(!main_it->first.IsInline());  // SDS_TTL_TAG is never inline
  ssize_t old_malloc = static_cast<ssize_t>(main_it->first.MallocUsed());

  main_it->first.ClearExpireTime();

  auto& db = *db_arr_[db_ind];
  ssize_t new_malloc = static_cast<ssize_t>(main_it->first.MallocUsed());
  if (main_it->first.IsInline()) {
    AccountObjectMemory(main_it.key(), OBJ_KEY, -old_malloc, &db);
    ++db.stats.inline_keys;
  } else if (new_malloc != old_malloc) {
    AccountObjectMemory(main_it.key(), OBJ_KEY, new_malloc - old_malloc, &db);
  }

  --db.stats.expire_count;
  return true;
}

bool DbSlice::SetMCFlag(DbIndex db_ind, const PrimeKey& key, uint32_t flag) {
  auto& db = *db_arr_[db_ind];
  string scratch;
  if (flag == 0 && !db.mcflag.Empty()) {
    auto mcit = db.mcflag.Find(key.GetSlice(&scratch));
    if (mcit != db.mcflag.end()) {
      db.mcflag.Erase(mcit);
      return true;
    }
  } else if (flag != 0) {
    auto [it, _] = db.mcflag.Insert(key.GetSlice(&scratch), flag);
    it->second = flag;
    return true;
  }
  return false;
}

uint32_t DbSlice::GetMCFlag(DbIndex db_ind, const PrimeKey& key) const {
  auto& db = *db_arr_[db_ind];
  string scratch;
  auto it = db.mcflag.Find(key.GetSlice(&scratch));
  if (it.is_done()) {
    LOG(DFATAL) << "Internal error, inconsistent state, mcflag should be present but not found "
                << key.ToString();
    return 0;
  }
  return it->second;
}

OpResult<DbSlice::ItAndUpdater> DbSlice::AddNew(const Context& cntx, string_view key,
                                                PrimeValue obj, uint64_t expire_at_ms) {
  auto op_result = AddOrUpdateInternal(cntx, key, std::move(obj), expire_at_ms, false);
  RETURN_ON_BAD_STATUS(op_result);
  auto& res = *op_result;
  CHECK(res.is_new);

  return DbSlice::ItAndUpdater{.it = res.it, .post_updater = std::move(res.post_updater)};
}

DbSlice::ExpireParams::ExpireParams(ExpT type, int64_t value, uint64_t now_ms, bool cap) {
  const TimeUnit unit = (type == ExpT::PX || type == ExpT::PXAT) ? TimeUnit::MSEC : TimeUnit::SEC;
  const bool is_absolute = type == ExpT::EXAT || type == ExpT::PXAT;
  *this = is_absolute ? ExpireParams{unit, value} : ExpireParams{unit, value, now_ms, cap};
}

DbSlice::ExpireParams::ExpireParams(TimeUnit unit, int64_t svalue, uint64_t now_ms, bool cap) {
  if (svalue <= 0) {
    ms_timestamp = 0;  // expire immediately
    return;
  }

  int64_t ms_value = svalue;
  if (unit == TimeUnit::SEC) {
    ms_value = (svalue <= kOverflow / 1000) ? svalue * 1000 : kOverflow;
  }

  if (cap && now_ms > 0 && ms_value > kMaxExpireDeadlineMs) {
    ms_value = kMaxExpireDeadlineMs;
  }

  if ((kOverflow - static_cast<int64_t>(now_ms)) < static_cast<int64_t>(ms_value)) {
    ms_timestamp = kOverflow;
    return;
  }

  ms_timestamp = ms_value + now_ms;
}

bool DbSlice::ExpireParams::IsValid(uint64_t now_ms, int64_t max_ttl_ms) const {
  auto [ttl_ms, expire_at_ms] = Calculate(now_ms, false);
  return expire_at_ms >= 0 && ttl_ms <= max_ttl_ms;
}

bool DbSlice::ExpireParams::IsExpired(uint64_t now_ms) const {
  return !persist && ms_timestamp >= 0 && ms_timestamp < kOverflow &&
         static_cast<uint64_t>(ms_timestamp) <= now_ms;
}

pair<int64_t, int64_t> DbSlice::ExpireParams::Calculate(uint64_t now_ms, bool cap) const {
  if (persist)
    return {0, 0};
  if (ms_timestamp == kOverflow)
    return {0, -1};

  int64_t rel_ms = ms_timestamp - now_ms;
  if (cap) {
    rel_ms = min(rel_ms, kMaxExpireDeadlineMs);
    return {rel_ms, rel_ms + now_ms};
  }

  return {rel_ms, ms_timestamp};
}

uint64_t DbSlice::ExpireParams::DeadlineSec() const {
  DCHECK(!persist);
  DCHECK_GE(ms_timestamp, 0);
  DCHECK_LT(ms_timestamp, kOverflow);
  return ms_timestamp / 1000 + (ms_timestamp % 1000 != 0);
}

uint64_t DbSlice::ExpireParams::TtlSec(uint64_t now_ms) const {
  if (IsExpired(now_ms))
    return 0;
  return DeadlineSec() - now_ms / 1000;
}

void DbSlice::PrepareOverwrite(const Context& cntx, std::string_view key, PrimeValue* pv) {
  if (pv->ObjType() == OBJ_HASH || pv->ObjType() == OBJ_JSON)
    shard_owner()->search_indices()->RemoveDoc(key, cntx, *pv);
  if (pv->IsExternal())
    shard_owner()->tiered_storage()->Delete(cntx.db_index, key, pv);
}

OpResult<int64_t> DbSlice::UpdateExpire(const Context& cntx, Iterator prime_it,
                                        const ExpireParams& params) {
  constexpr uint64_t kPersistValue = 0;
  DCHECK(params.IsDefined());
  DCHECK(IsValid(prime_it));

  if (params.persist) {  // Persist means remove expiry
    RemoveExpire(cntx.db_index, prime_it);
    return kPersistValue;
  }

  auto [rel_msec, abs_msec] = params.Calculate(cntx.time_now_ms, true);
  if (abs_msec < 0) {
    return OpStatus::OUT_OF_RANGE;
  }

  int64_t current_cmp = numeric_limits<int64_t>::max();  // inf if no expiry is set
  const bool has_expire = prime_it->first.HasExpire();
  if (has_expire)
    current_cmp = prime_it->first.GetExpireTime();

  // Every given flag must hold. Exception: NX with GT/LT (deliberate extension) sets the
  // expiry when there is none, otherwise GT/LT alone decides.
  int32_t opts = params.expire_options;
  if ((opts & ExpireFlags::EXPIRE_NX) &&
      (opts & (ExpireFlags::EXPIRE_GT | ExpireFlags::EXPIRE_LT))) {
    opts = has_expire ? opts & ~ExpireFlags::EXPIRE_NX : int32_t{ExpireFlags::EXPIRE_ALWAYS};
  }
  if (((opts & ExpireFlags::EXPIRE_XX) && !has_expire) ||
      ((opts & ExpireFlags::EXPIRE_NX) && has_expire) ||
      ((opts & ExpireFlags::EXPIRE_LT) && !(abs_msec < current_cmp)) ||
      ((opts & ExpireFlags::EXPIRE_GT) && !(abs_msec > current_cmp))) {
    return OpStatus::SKIPPED;
  }

  // Delete an already expired key; the caller emits the event after journaling.
  if (rel_msec <= 0) {
    DelAtomic(cntx, prime_it.GetInnerIt());
    db_arr_[cntx.db_index]->stats.events.expired_keys++;
    return -1;
  }

  AddExpire(cntx.db_index, prime_it, abs_msec);
  return abs_msec;
}

void DbSlice::SendExpiredKeyEvent(const Context& cntx, std::string_view key) const {
  if (!expired_keys_events_recording_)
    return;
  channel_store->Channels().SendMessages(absl::StrCat("__keyevent@", cntx.db_index, "__:expired"),
                                         absl::Span<const std::string_view>{&key, 1});
}

OpResult<DbSlice::ItAndUpdater> DbSlice::AddOrUpdateInternal(const Context& cntx,
                                                             std::string_view key, PrimeValue obj,
                                                             uint64_t expire_at_ms,
                                                             bool force_update) {
  auto op_result = AddOrFind(cntx, key, std::nullopt);
  RETURN_ON_BAD_STATUS(op_result);

  auto& res = *op_result;
  if (!res.is_new && !force_update)  // have not inserted.
    return op_result;

  auto& it = res.it;

  PrepareOverwrite(cntx, key, &it->second);
  it->second = std::move(obj);

  if (expire_at_ms) {
    AddExpire(cntx.db_index, it, expire_at_ms);
  } else {
    RemoveExpire(cntx.db_index, it);
  }

  return op_result;
}

OpResult<DbSlice::ItAndUpdater> DbSlice::AddOrUpdate(const Context& cntx, string_view key,
                                                     PrimeValue obj, uint64_t expire_at_ms) {
  return AddOrUpdateInternal(cntx, key, std::move(obj), expire_at_ms, true);
}

size_t DbSlice::DbSize(DbIndex db_ind) const {
  DCHECK_LT(db_ind, db_array_size());

  if (IsDbValid(db_ind)) {
    return db_arr_[db_ind]->prime.size();
  }
  return 0;
}

bool DbSlice::Acquire(IntentLock::Mode mode, const KeyLockArgs& lock_args) {
  if (lock_args.fps.empty()) {  // Can be empty for NO_KEY_TRANSACTIONAL commands.
    return true;
  }
  DCHECK_LT(lock_args.db_index, db_array_size());

  auto& lt = db_arr_[lock_args.db_index]->trans_locks;
  bool lock_acquired = true;

  if (lock_args.fps.size() == 1) {
    lock_acquired = lt.Acquire(lock_args.fps.front(), mode);
    uniq_fps_ = {lock_args.fps.front()};  // needed only for tests.
  } else {
    uniq_fps_.clear();

    for (LockFp fp : lock_args.fps) {
      if (uniq_fps_.insert(fp).second) {
        lock_acquired &= lt.Acquire(fp, mode);
      }
    }
  }

  DVLOG(2) << "Acquire " << IntentLock::ModeName(mode) << " for " << lock_args.fps[0]
           << " has_acquired: " << lock_acquired;

  return lock_acquired;
}

void DbSlice::Release(IntentLock::Mode mode, const KeyLockArgs& lock_args) {
  if (lock_args.fps.empty()) {  // Can be empty for NO_KEY_TRANSACTIONAL commands.
    return;
  }

  DVLOG(2) << "Release " << IntentLock::ModeName(mode) << " for " << lock_args.fps[0];
  auto& lt = db_arr_[lock_args.db_index]->trans_locks;
  if (lock_args.fps.size() == 1) {
    uint64_t fp = lock_args.fps.front();
    lt.Release(fp, mode);
  } else {
    uniq_fps_.clear();
    for (LockFp fp : lock_args.fps) {
      if (uniq_fps_.insert(fp).second) {
        lt.Release(fp, mode);
      }
    }
  }
  uniq_fps_.clear();
}

bool DbSlice::IsLockFree(IntentLock::Mode mode, const KeyLockArgs& lock_args) const {
  // Can be empty for NO_KEY_TRANSACTIONAL commands, whose DB might not be active.
  if (lock_args.fps.empty())
    return true;

  // Usually nothing is locked, so check it once rather than per key.
  if (db_arr_[lock_args.db_index]->trans_locks.Size() == 0)
    return true;

  for (LockFp fp : lock_args.fps) {
    if (!CheckLock(mode, lock_args.db_index, fp))
      return false;
  }
  return true;
}

bool DbSlice::CheckLock(IntentLock::Mode mode, DbIndex dbid, uint64_t fp) const {
  const auto& lt = db_arr_[dbid]->trans_locks;
  if (lt.Size() == 0) {
    return true;
  }

  auto lock = lt.Find(fp);
  if (lock) {
    return lock->Check(mode);
  }
  return true;
}

void DbSlice::PreUpdateBlocking(DbIndex db_ind, const Iterator& it) {
  CallChangeCallbacks(db_ind, ChangeReq{it.GetInnerIt()});  // blocking point.
  auto inner_it = it.GetInnerIt();                          // must call again to launder.
  inner_it.SetVersion(NextVersion());
}

void DbSlice::PostUpdate(DbIndex db_ind, std::string_view key, std::optional<SlotId> slot) {
  // A blocked reader may watch this key expecting a different type, e.g. XREADGROUP when the
  // stream is overwritten by BITOP/RENAME/SUNIONSTORE. Let the readiness check re-evaluate it.
  if (auto* bc = ns_->GetBlockingController(owner_->shard_id());
      bc && bc->HasBlockedTransactions()) {
    bc->Awaken(db_ind, key);
  }

  auto& db = *db_arr_[db_ind];
  auto& watched_keys = db.watched_keys;
  if (!watched_keys.empty()) {
    // Check if the key is watched.
    if (auto wit = watched_keys.find(key); wit != watched_keys.end()) {
      for (auto* dirty_ptr : wit->second)
        dirty_ptr->store(true, memory_order_relaxed);
      // No connections need to watch it anymore.
      watched_keys.erase(wit);
    }
  }

  ++events_.update;

  if (db.slots_stats) {
    DCHECK(!slot || *slot == KeySlot(key));
    db.slots_stats[slot ? *slot : KeySlot(key)].total_writes += 1;
  }

  if (!client_tracking_map_.empty()) {
    QueueInvalidationTrackingMessageAtomic(key);
  }
}

bool DbSlice::AllowExpiredDeletions() const {
  // Replicas do not expire keys on their own unless replica_delete_expired is set (which allows
  // them to proactively delete expired keys on the read path).
  return expire_allowed_ && !(owner_->IsReplica() && !absl::GetFlag(FLAGS_replica_delete_expired));
}

auto DbSlice::TryExpire(const Context& cntx, PrimeIterator it) const -> ExpireResult {
  if (!it->first.IsExpired(cntx.time_now_ms))
    return ExpireResult::Valid;

  // A replica keeps expired keys until the master's DEL arrives. Client reads must not see them,
  // and a replica only runs writes that the master replicated.
  // TODO: replicas still expire hash fields and set members by their own clock; see
  // test_replica_expires_hash_field_on_own_clock.
  if (!AllowExpiredDeletions())
    return expire_allowed_ && !cntx.hide_expired ? ExpireResult::Valid : ExpireResult::ExpiryPaused;

  // A serializer may still reference the entry, and the journal append may block.
  if (!CanDeleteWithoutBlocking(it.bucket_address()))
    return ExpireResult::Deferred;

  string scratch;
  string_view key = it->first.GetSlice(&scratch);

  // Journal and delete atomically: a suspension in between would let other fibers rewrite the
  // entry, which we would then delete through a stale iterator.
  journal::DisableFlushGuard flush_guard;
  RecordExpiryBlocking(cntx.db_index, key);
  QueueExpiredKeyEvent(cntx.db_index, key);

  // Route through DelAtomic so that expiry runs the same per-type hooks as an explicit DEL.
  auto& db = db_arr_[cntx.db_index];
  const_cast<DbSlice*>(this)->DelAtomic(cntx, it, db.get());

  db->stats.events.expired_keys++;

  return ExpireResult::Deleted;
}

void DbSlice::SendExpiredKeyEvents(DbIndex db_index, const vector<string>& keys) const {
  channel_store->Channels().SendMessages(absl::StrCat("__keyevent@", db_index, "__:expired"), keys);
}

void DbSlice::QueueExpiredKeyEventSlow(DbIndex db_index, string_view key) const {
  if (pending_expired_events_.empty() || pending_expired_events_.back().first != db_index)
    pending_expired_events_.emplace_back(db_index, vector<string>{});
  pending_expired_events_.back().second.emplace_back(key);
}

void DbSlice::SendQueuedExpiredKeyEventsSlow() {
  // SendExpiredKeyEvents may suspend and more events may be queued meanwhile.
  while (!pending_expired_events_.empty()) {
    auto pending = std::move(pending_expired_events_);
    pending_expired_events_.clear();
    for (const auto& [db_index, keys] : pending)
      SendExpiredKeyEvents(db_index, keys);
  }
}

void DbSlice::ExpireAllIfNeeded() {
  // We hold no locks to any of the keys so we should Wait() here such that
  // we don't preempt in TryExpire
  WaitForNoBucketBlocked();

  {
    // Disable flush journal changes to prevent preemtion in traverse.
    journal::DisableFlushGuard journal_flush_guard;

    for (DbIndex db_index = 0; db_index < db_arr_.size(); db_index++) {
      if (!db_arr_[db_index])
        continue;
      auto& db = *db_arr_[db_index];

      auto cb = [&](PrimeTable::iterator prime_it) {
        TryExpire(Context{nullptr, db_index, GetCurrentTimeMs()}, prime_it);
      };

      PrimeTable::Cursor cursor;
      do {
        cursor = db.prime.Traverse(cursor, cb);
      } while (cursor);
    }
  }

  SendQueuedExpiredKeyEvents();
}

void DbSlice::RegisterOnChange(ChangeConsumerInterface* consumer) {
  DCHECK(!owner_->shard_lock()->IsFree());

  consumer->snapshot_version_ = NextVersion();
  change_cb_.emplace_back(consumer);
}

bool DbSlice::UnregisterOnChange(ChangeConsumerInterface* consumer) {
  change_cb_latch_.Wait();
  auto it = std::find(change_cb_.begin(), change_cb_.end(), consumer);
  if (it == change_cb_.end())
    return false;  // not registered (or already unregistered by a racing fiber)
  change_cb_.erase(it);
  consumer->snapshot_version_ = 0;
  return true;
}

bool DbSlice::IsAnyBucketBlocked() const {
  return ranges::any_of(change_cb_, &ChangeConsumerInterface::IsAnyBucketBlocked);
}

void DbSlice::WaitForNoBucketBlocked() const {
  std::lock_guard lk{change_cb_latch_};
  while (IsAnyBucketBlocked())
    ranges::for_each(change_cb_, &ChangeConsumerInterface::WaitForNoBucketBlocked);
}

bool DbSlice::IsJournalAppendBlocked() const {
  return ranges::any_of(change_cb_, &ChangeConsumerInterface::IsJournalAppendBlocked);
}

bool DbSlice::CanDeleteWithoutBlocking(BucketIdentity bucket) const {
  return ranges::none_of(change_cb_, [bucket](const ChangeConsumerInterface* cb) {
    return cb->IsJournalAppendBlocked() || cb->IsBucketBlocked(bucket);
  });
}

bool DbSlice::IsBucketSerialized(uint64_t bucket_version) const {
  return ranges::all_of(change_cb_, [bucket_version](const ChangeConsumerInterface* cb) {
    return !cb->SerializesBaselines() || bucket_version >= cb->snapshot_version_;
  });
}

void DbSlice::WaitForBucketUnblocked(BucketIdentity bucket) const {
  std::lock_guard lk{change_cb_latch_};
  auto blocked = [bucket](const ChangeConsumerInterface* cb) {
    return cb->IsBucketBlocked(bucket);
  };
  while (ranges::any_of(change_cb_, blocked)) {
    for (const auto* cb : change_cb_)
      cb->WaitForBucketUnblocked(bucket);
  }
}

// Ordering invariant (PIT mode):
//   When the traversal fiber visits a bucket in OnChangeBlocking, earlier-registered snapshots
//   (those with snapshot_version_ < this snapshot's version) may not have serialized this bucket
//   yet. FlushChangeToEarlierCallbacks invokes their OnChangeBlocking callbacks so they serialize
//   the bucket before the current snapshot stamps it with its own version. Without this, an earlier
//   snapshot could miss the bucket entirely — its traversal already passed it, and the version
//   stamp from the current snapshot would cause the earlier snapshot's OnChangeBlocking to skip it.
void DbSlice::FlushChangeToEarlierCallbacks(DbIndex db_ind, Iterator it, uint64_t upper_bound) {
  uint64_t bucket_version = it.GetVersion();

  // See CallChangeCallbacks for iteration details
  unique_lock<LocalLatch> lk(change_cb_latch_);
  for (auto* cb : change_cb_ | std::views::take(change_cb_.size())) {
    DCHECK_LE(cb->snapshot_version_, upper_bound);
    if (cb->snapshot_version_ == upper_bound)
      return;

    // We call OnChange even if bucket_version == snapshot_version to ensure that the bucket
    // _finished_ serializing, as we update its version when we start serializing.
    if (bucket_version <= cb->snapshot_version_) {
      // Key might have been deleted because another FlushChangeToEarlierCallbacks finished
      // and allowed a mutation to pass while this one was suspended
      if (auto inner_it = it.GetInnerIt(); !inner_it.is_done())
        cb->OnChange(db_ind, ChangeReq{it.GetInnerIt()});
    }
  }
}

auto DbSlice::DeleteExpiredStep(const Context& cntx, unsigned count) -> DeleteExpiredStats {
  auto& db = *db_arr_[cntx.db_index];
  DeleteExpiredStats result;

  // The traversal below counts entries, so an empty table would spin until the quota ends.
  if (db.prime.size() == 0)
    return result;

  std::string stash;

  // Finish a container sweep that an earlier step left midway.
  const uint32_t member_now = MemberTimeSeconds(cntx.time_now_ms);
  if (auto& pending = db.member_sweep; pending.cursor != 0) {
    auto it = db.prime.Find(pending.key);
    const bool same = IsValid(it) && it->second.MemberExpiryDue(member_now) &&
                      it->second.RObjPtr() == pending.obj;
    pending.cursor = same ? SweepMembers(cntx, it, pending.cursor, count, &result) : 0;
    if (pending.cursor == 0)
      pending = {};
  }

  unsigned checked = 0;
  auto cb = [&](PrimeTable::iterator it) {
    result.traversed++;

    if (!it->first.HasExpire() || it->first.GetExpireTime() > cntx.time_now_ms) {
      checked += it->first.HasExpire();

      // A sweep that spans steps finishes before another starts.
      if (db.member_sweep.cursor == 0 && result.deleted_members < count &&
          it->second.MemberExpiryDue(member_now)) {
        if (uint32_t cursor = SweepMembers(cntx, it, 0, count, &result); cursor != 0)
          db.member_sweep = {string{it->first.GetSlice(&stash)}, it->second.RObjPtr(), cursor};
      }
      return;
    }

    checked++;

    string_view key = it->first.GetSlice(&stash);

    if (!CheckLock(IntentLock::EXCLUSIVE, cntx.db_index, key)) {
      // A client blocked on this key holds the lock itself, so we can never expire it here.
      // Wake it instead: its readiness check lazily expires the key.
      if (auto* bc = ns_->GetBlockingController(owner_->shard_id()); bc)
        bc->Awaken(cntx.db_index, key);
      return;
    }

    // Deferred entries are retried on a later step.
    size_t bytes = it->first.MallocUsed() + it->second.MallocUsed();
    if (TryExpire(cntx, it) == ExpireResult::Deleted) {
      result.deleted_bytes += bytes;
      ++result.deleted;
    }
  };

  constexpr unsigned kStep = 8;

  while (result.traversed < count / 3 &&
         base::CycleClock::ToUsec(ThisFiber::GetRunningTimeCycles()) < 1000) {
    db.expire_cursor = db.prime.TraverseBySegmentOrder(db.expire_cursor, cb, kStep);
    if (!db.expire_cursor)
      return result;
  }

  // Continue traversing if we had a strong deletion rate among checked TTL keys.
  if (result.deleted * 4 > checked) {
    while (db.expire_cursor && result.traversed < count &&
           base::CycleClock::ToUsec(ThisFiber::GetRunningTimeCycles()) < 1000) {
      db.expire_cursor = db.prime.TraverseBySegmentOrder(db.expire_cursor, cb, kStep);
    }
  }

  return result;
}

uint32_t DbSlice::SweepMembers(const Context& cntx, PrimeIterator it, uint32_t cursor,
                               unsigned count, DeleteExpiredStats* stats) {
  constexpr unsigned kSteps = 64;

  string scratch;
  string_view key = it->first.GetSlice(&scratch);

  // Retried on a later pass, which restarts the container.
  if (!AllowExpiredDeletions() || !CheckLock(IntentLock::EXCLUSIVE, cntx.db_index, key) ||
      !CanDeleteWithoutBlocking(it.bucket_address()))
    return 0;

  auto& db = *db_arr_[cntx.db_index];
  PrimeValue& pv = it->second;
  const unsigned type = pv.ObjType();
  const auto slot = StatsSlotOf(key, db);
  vector<string> deleted;

  // Journal and delete atomically, like TryExpire.
  journal::DisableFlushGuard flush_guard;
  {
    // Charges the freed members to the container type; ends before journaling can suspend.
    AtomicMemoryScope scope(type);
    const int64_t used = pv.MallocUsed();
    if (type == OBJ_HASH)
      owner_->search_indices()->RemoveDoc(key, cntx, pv);

    // Continues while the step's time quota and count last; a cut pass resumes on the next step.
    const uint32_t now = MemberTimeSeconds(cntx.time_now_ms);
    do {
      cursor = pv.SweepMembers(now, cursor, kSteps, &deleted);
    } while (cursor != 0 && base::CycleClock::ToUsec(ThisFiber::GetRunningTimeCycles()) < 1000 &&
             stats->deleted_members + deleted.size() < count);

    if (type == OBJ_HASH && pv.Size() != 0)
      owner_->search_indices()->AddDoc(key, cntx, &pv);
    AccountObjectMemory(key, type, int64_t(pv.MallocUsed()) - used, &db, slot);
    stats->deleted_members += deleted.size();
    stats->deleted_bytes += used - int64_t(pv.MallocUsed());
  }

  if (pv.Size() == 0) {
    ++stats->deleted;
    stats->deleted_bytes += it->first.MallocUsed() + pv.MallocUsed();
    RecordExpiryBlocking(cntx.db_index, key);
    DelAtomic(cntx, it, &db);
    return 0;
  }

  if (!deleted.empty()) {
    PostUpdate(cntx.db_index, key, slot);
    vector<string_view> args{key};
    args.insert(args.end(), deleted.begin(), deleted.end());
    RecordMemberDelete(cntx.db_index, type == OBJ_HASH ? "HDEL" : "SREM", args);
  }
  return cursor;
}

int32_t DbSlice::GetNextSegmentForEviction(int32_t segment_id, DbIndex db_ind) const {
  // wraps around if we reached the end
  return db_arr_[db_ind]->prime.NextSeg((size_t)segment_id) %
         db_arr_[db_ind]->prime.GetSegmentCount();
}

pair<uint64_t, size_t> DbSlice::FreeMemWithEvictionStepAtomic(DbIndex db_ind, const Context& cntx,
                                                              size_t starting_segment_id,
                                                              size_t increase_goal_bytes) {
  // Disable flush journal changes to prevent preemtion
  journal::DisableFlushGuard journal_flush_guard;
  FiberAtomicGuard guard;
  DCHECK(!owner_->IsReplica());

  size_t evicted_items = 0, evicted_bytes = 0;

  // Reclaiming changes values in place, so it keeps the shard-wide check.
  // TODO: reclaim per bucket. Needs a check that a serializer can't reference the cool value.
  if (owner_->tiered_storage() && !IsAnyBucketBlocked()) {
    evicted_bytes = owner_->tiered_storage()->ReclaimMemory(increase_goal_bytes);
    if (evicted_bytes >= increase_goal_bytes)
      return {0, evicted_bytes};
  }

  if ((!IsCacheMode()) || !expire_allowed_)
    return {0, 0};

  auto max_eviction_per_hb = GetFlag(FLAGS_max_eviction_per_heartbeat);
  auto max_segment_to_consider = GetFlag(FLAGS_max_segment_to_consider);

  auto time_start = absl::GetCurrentTimeNanos();
  auto& db_table = db_arr_[db_ind];
  constexpr int32_t num_slots = PrimeTable::Segment_t::kSlotNum;

  string tmp;

  bool record_keys = owner_->journal() || expired_keys_events_recording_;
  vector<string> keys_to_journal;

  for (int32_t slot_id = num_slots - 1; slot_id >= 0; --slot_id) {
    for (int32_t bucket_id = PrimeTable::LargestBucketId(); bucket_id >= 0; --bucket_id) {
      // pick a random segment to start with in each eviction,
      // as segment_id does not imply any recency, and random selection should be fair enough
      int32_t segment_id = starting_segment_id;
      for (size_t num_seg_visited = 0; num_seg_visited < max_segment_to_consider;
           ++num_seg_visited, segment_id = GetNextSegmentForEviction(segment_id, db_ind)) {
        const auto& segment = db_table->prime.GetSegment(segment_id);
        if (unsigned(bucket_id) >= segment->num_buckets())
          bucket_id = segment->num_buckets() - 1;
        const auto& bucket = segment->GetBucket(bucket_id);
        if (bucket.IsEmpty() || !bucket.IsBusy(slot_id))
          continue;

        auto evict_it = db_table->prime.GetIterator(segment_id, bucket_id, slot_id);
        // TODO: consider evicting inline entries as well

        bool has_allocated = evict_it->second.HasAllocated() || evict_it->first.HasAllocated();
        if (evict_it->first.IsSticky() || !has_allocated)
          continue;

        // check if the key is locked by looking up transaction table.
        const auto& lt = db_table->trans_locks;
        string_view key = evict_it->first.GetSlice(&tmp);
        if (lt.Find(LockTag(key)).has_value())
          continue;

        // Eviction bypasses OnChange: skip buckets that are mid-serialization, and buckets that a
        // snapshot has not serialized yet, so that the evicted key keeps its baseline.
        if (!CanDeleteWithoutBlocking(evict_it.bucket_address()) ||
            !IsBucketSerialized(evict_it.GetVersion()))
          continue;

        if (record_keys)
          keys_to_journal.emplace_back(key);

        evicted_bytes += evict_it->first.MallocUsed() + evict_it->second.MallocUsed();
        ++evicted_items;

        DelAtomic(cntx, evict_it);

        // returns when whichever condition is met first
        if ((evicted_items == max_eviction_per_hb) || (evicted_bytes >= increase_goal_bytes))
          goto finish;
      }
    }
  }

finish:
  // send the deletion to the replicas.
  for (string_view key : keys_to_journal) {
    RecordExpiryBlocking(db_ind, key);
    QueueExpiredKeyEvent(db_ind, key);
  }

  // This might not always be atomic on exceptional cases -- see comments on the function
  // declaration.
  SendQueuedInvalidationMessagesAsync();
  auto time_finish = absl::GetCurrentTimeNanos();
  db_arr_[db_ind]->stats.events.evicted_keys += evicted_items;
  DVLOG(2) << "Eviction time (us): " << (time_finish - time_start) / 1000;
  return pair<uint64_t, size_t>{evicted_items, evicted_bytes};
}

void DbSlice::CreateDb(DbIndex db_ind) {
  auto& db = db_arr_[db_ind];
  if (!db) {
    db.reset(new DbTable{owner_->memory_resource(), db_ind});
    table_memory_ += db->table_memory();
  }
}

void DbSlice::RegisterWatchedKey(DbIndex db_indx, std::string_view key,
                                 std::atomic_bool* dirty_ptr) {
  // Because we might insert while another fiber is preempted
  db_arr_[db_indx]->watched_keys[key].push_back(dirty_ptr);
}

void DbSlice::UnregisterConnectionWatches(absl::Span<const std::pair<DbIndex, std::string>> keys,
                                          const std::atomic_bool* dirty_ptr) {
  for (const auto& [db_indx, key] : keys) {
    auto& watched_keys = db_arr_[db_indx]->watched_keys;
    if (auto it = watched_keys.find(key); it != watched_keys.end()) {
      std::erase(it->second, dirty_ptr);
      if (it->second.empty())
        watched_keys.erase(it);
    }
  }
}

void DbSlice::InvalidateDbWatches(DbIndex db_indx) {
  for (const auto& [key, conn_list] : db_arr_[db_indx]->watched_keys) {
    for (auto* dirty_ptr : conn_list)
      dirty_ptr->store(true, memory_order_relaxed);
  }
}

void DbSlice::InvalidateSlotWatches(const cluster::SlotSet& slot_ids) {
  for (const auto& table : db_arr_) {
    if (!table)
      continue;

    for (const auto& [key, conn_list] : table->watched_keys) {
      SlotId sid = KeySlot(key);
      if (!slot_ids.Contains(sid)) {
        continue;
      }
      for (auto* dirty_ptr : conn_list)
        dirty_ptr->store(true, memory_order_relaxed);
    }
  }
}

void DbSlice::RemoveOffloadedEntriesFromTieredStorage(absl::Span<const DbIndex> indices,
                                                      const DbTableArray& db_arr) const {
  // Currently being used only for tiered storage.
  TieredStorage* tiered_storage = shard_owner()->tiered_storage();
  string scratch;
  for (DbIndex index : indices) {
    const auto& db_ptr = db_arr[index];
    if (!db_ptr)
      continue;

    // Delete all tiered entries
    PrimeTable::Cursor cursor;
    do {
      cursor = db_ptr->prime.Traverse(cursor, [&](PrimeIterator it) {
        if (it->second.IsExternal()) {
          tiered_storage->Delete(index, it->first.GetSlice(&scratch), &it->second);
        } else if (it->second.HasStashPending()) {
          tiered_storage->CancelStash(std::make_pair(index, it->first.GetSlice(&scratch)),
                                      &it->second);
        } else if (it->second.ObjType() == OBJ_LIST && it->second.Encoding() == kEncodingQL2) {
          // Nodes can be offloaded to tiered storage, but the main object doesn't have external or
          // pending flag set. We need to clear the list explicitly.
          if (auto* ql = static_cast<QList*>(it->second.RObjPtr()); ql) {
            ql->Clear();
          }
        }
      });
    } while (cursor);

    // While tiered_storage may delete some of its entries asynchronously, it updates
    // stats.tiered_entries immediately during the Delete call, therefore tiered_entries
    // should be zero by this point.
    CHECK_EQ(db_ptr->stats.tiered_entries, 0u);
  }
}

void DbSlice::SetDocDeletionCallback(DocDeletionCallback ddcb) {
  doc_del_cb_ = std::move(ddcb);
}

void DbSlice::ResetUpdateEvents() {
  events_.update = 0;
}

void DbSlice::ResetEvents() {
  events_ = {};
  for (auto& db : db_arr_) {
    if (db) {
      db->stats.events = {};
    }
  }
}

void DbSlice::TrackKeys(const facade::ConnectionRef& conn_ref, const ShardArgs& keys) {
  for (std::string_view key : keys) {
    auto [it, inserted] = client_tracking_map_.try_emplace(key);
    if (inserted)
      tracking_keys_conn_mem_ += TrackedKeyConnMem(key, 0);
    if (it->second.insert(conn_ref).second)
      tracking_keys_conn_mem_ += kTrackedConnMem;
  }

  // The request's own keys are kept, so a read may exceed the limit by them: their invalidation
  // would usually reach the client before this reply, which it would then cache untracked.
  TrimTrackingTable(&keys);
}

size_t DbSlice::TrackedKeyConnMem(std::string_view key, size_t conns) {
  // A slot with its control byte, the key and the client set. Ignores the free slots, as the
  // load factor of both tables varies.
  return sizeof(TrackingMap::value_type) + 1 + key.size() + conns * kTrackedConnMem;
}

void DbSlice::TrimTrackingTable(const ShardArgs* keep) {
  int64_t max_keys = GetFlag(FLAGS_tracking_table_max_keys);
  if (max_keys == 0)
    return;

  // erase never shrinks the table, so it would keep its peak capacity. Only the heartbeat shrinks
  // it, so that the work of a read stays bounded. Growth happens at 7/8 load, so shrinking below
  // 1/4 cannot thrash.
  if (!keep && client_tracking_map_.size() * 4 < client_tracking_map_.capacity())
    client_tracking_map_.rehash(0);

  // -1 limits the estimated memory of the tables to ~10% of maxmemory, > 0 the number of keys.
  // The limit is split evenly across the tables, one per shard and namespace, and a table keeps at
  // least one key.
  const bool by_bytes = max_keys < 0;
  size_t tables = shard_set->size() * std::max<size_t>(namespaces ? namespaces->Size() : 1, 1);
  size_t limit = by_bytes ? max_memory_limit.load(memory_order_relaxed) / 10 / tables
                          : std::max<size_t>(max_keys / tables, 1);
  auto usage = [&] { return by_bytes ? tracking_keys_conn_mem_ : client_tracking_map_.size(); };
  if (usage() <= limit)
    return;

  // Drop 1/32 of the limit more than needed, to batch the evictions and their messages. Bounded
  // per call, so that a read does not stall on a huge table: a lowered limit is reached gradually.
  constexpr size_t kMaxExtraEvictions = 128;
  size_t low_mark = limit - limit / 32;
  size_t max_evictions = (keep ? keep->Size() : 0) + kMaxExtraEvictions;
  absl::flat_hash_set<std::string_view> keep_set;
  if (keep)
    keep_set.insert(keep->begin(), keep->end());

  // Resumes where the last call stopped and visits each key at most once. Restarting from the table
  // start would, once its front is emptied, evict only the keys tracked since the last call and
  // keep the older ones forever. Erasing does not invalidate the other iterators.
  auto it = client_tracking_map_.find(tracking_trim_cursor_);
  for (size_t n = client_tracking_map_.size(); n > 0 && usage() > low_mark && max_evictions > 0;
       --n) {
    if (it == client_tracking_map_.end())
      it = client_tracking_map_.begin();
    if (keep_set.contains(it->first)) {
      ++it;
      continue;
    }
    ++events_.tracking_evicted_keys;
    tracking_keys_conn_mem_ -= TrackedKeyConnMem(it->first, it->second.size());
    QueueInvalidation(it->first, std::move(it->second));
    client_tracking_map_.erase(it++);
    --max_evictions;
  }
  tracking_trim_cursor_ = it == client_tracking_map_.end() ? std::string_view{} : it->first;

  // Last, as it might preempt. As with writes, the messages bypass the reply order and the
  // connections queue them without bound, so one may reach a client before the reply of its read
  // of that key, still in flight.
  SendQueuedInvalidationMessagesAsync();
}

void DbSlice::QueueInvalidation(std::string_view key, ConnectionHashSet clients) {
  auto [it, inserted] = pending_send_map_.try_emplace(key, std::move(clients));
  if (!inserted)
    it->second.insert(clients.begin(), clients.end());
}

void DbSlice::QueueInvalidationTrackingMessageAtomic(std::string_view key) {
  FiberAtomicGuard guard;
  auto it = client_tracking_map_.find(key);
  if (it == client_tracking_map_.end()) {
    return;
  }

  ConnectionHashSet moved_set = std::move(it->second);
  tracking_keys_conn_mem_ -= TrackedKeyConnMem(key, moved_set.size());
  client_tracking_map_.erase(it);

  // The writer stops tracking the key as well, it just gets no message. Other fibers may change
  // keys while its command is suspended, so only its own fiber counts.
  if (tracking_noloop_client_ != 0 && util::fb2::detail::FiberActive() == tracking_noloop_fiber_) {
    absl::erase_if(moved_set, [this](const facade::ConnectionRef& ref) {
      return ref.GetClientId() == tracking_noloop_client_;
    });
    if (moved_set.empty())
      return;
  }

  QueueInvalidation(key, std::move(moved_set));
}

void DbSlice::SendQueuedInvalidationMessagesCb(const TrackingMap& track_map,
                                               unsigned calling_thread_id) const {
  for (auto& [key, client_list] : track_map) {
    for (auto& weak_ref : client_list) {
      if (weak_ref.IsExpired() || (weak_ref.LastKnownThreadId() != calling_thread_id)) {
        continue;  // Expired or migrated.
      }
      auto* conn = weak_ref.Get();
      auto* cntx = static_cast<ConnectionContext*>(conn->cntx());
      if (cntx && cntx->conn_state.tracking_info_.IsTrackingOn()) {
        conn->SendInvalidationMessageAsync({key});
      }
    }
  }
}

void DbSlice::SendQueuedInvalidationMessagesSlow() {
  // We run while loop because when we block below, we might have new items added to
  // pending_send_map_.
  while (!pending_send_map_.empty()) {
    // Notify all the clients. this function is not efficient,
    // because it broadcasts to all threads unrelated to the subscribers for the key.
    auto local_map = std::move(pending_send_map_);
    pending_send_map_ = {};
    auto cb = [&](unsigned thread_id, util::ProactorBase*) {
      SendQueuedInvalidationMessagesCb(local_map, thread_id);
    };

    shard_set->pool()->AwaitBrief(std::move(cb));
  }
}

// This function might preempt if the task queue within DispatchBrief is full and we can't
// enqueue the callback. Although a rare case, this code might not be atomic.
void DbSlice::SendQueuedInvalidationMessagesAsync() {
  if (pending_send_map_.empty()) {
    return;
  }
  // DispatchBrief copies the callback for every thread, so they share the map.
  auto lm = std::make_shared<const TrackingMap>(std::move(pending_send_map_));
  pending_send_map_ = {};
  auto cb = [lm = std::move(lm), this](unsigned idx, util::ProactorBase*) {
    SendQueuedInvalidationMessagesCb(*lm, idx);
  };

  shard_set->pool()->DispatchBrief(std::move(cb));
}

void DbSlice::StartSampleTopK(DbIndex db_ind, uint32_t min_freq) {
  auto& db = *db_arr_[db_ind];
  if (db.sample_top_keys) {
    LOG(INFO) << "Sampling already started for db " << db_ind;
    return;
  }

  TopKeys::Options opts;
  opts.min_key_count_to_record = min_freq;
  db.sample_top_keys = new DbTable::SampleTopKeys;
  db.sample_top_keys->top_keys = new TopKeys(opts);
}

auto DbSlice::StopSampleTopK(DbIndex db_ind) -> SamplingResult {
  auto& db = *db_arr_[db_ind];

  if (!db.sample_top_keys) {
    LOG(WARNING) << "Sampling not started for db " << db_ind;
    return {};
  }

  auto fmap = db.sample_top_keys->top_keys->GetTopKeys();
  SamplingResult result;
  result.total_samples = db.sample_top_keys->total_samples;
  delete db.sample_top_keys;
  db.sample_top_keys = nullptr;

  result.top_keys.reserve(fmap.size());
  while (!fmap.empty()) {
    auto node = fmap.extract(fmap.begin());  // Clear the map to avoid memory leak.
    result.top_keys.emplace_back(std::move(node.key()), node.mapped());
  }
  return result;
}

void DbSlice::StartSampleKeys(DbIndex db_ind) {
  auto& db = *db_arr_[db_ind];
  if (db.sample_unique_keys) {
    LOG(INFO) << "Sampling already started for db " << db_ind;
    return;
  }

  HllBufferPtr hll_buf;
  hll_buf.size = getDenseHllSize();
  hll_buf.hll = new uint8_t[hll_buf.size + 1];
  CHECK_EQ(0, createDenseHll(hll_buf));
  db.sample_unique_keys = new DbTable::SampleUniqueKeys;
  db.sample_unique_keys->dense_hll = hll_buf.hll;
}

// Returns number of unique keys sampled.
auto DbSlice::StopSampleKeys(DbIndex db_ind) -> UniqueSampleResult {
  auto& db = *db_arr_[db_ind];
  if (!db.sample_unique_keys) {
    LOG(INFO) << "Keys sampling not started for db " << db_ind;
    return {};
  }
  HllBufferPtr hll_buf;
  hll_buf.hll = db.sample_unique_keys->dense_hll;
  hll_buf.size = getDenseHllSize();
  UniqueSampleResult result;
  result.unique_keys_count = pfcountSingle(hll_buf);
  result.total_samples = db.sample_unique_keys->total_samples;

  delete db.sample_unique_keys;
  db.sample_unique_keys = nullptr;

  return result;
}

void DbSlice::StartSampleValues(DbIndex db_ind) {
  auto& db = *db_arr_[db_ind];
  if (db.sample_values_hist) {
    LOG(INFO) << "Sampling already started for db " << db_ind;
    return;
  }

  db.sample_values_hist = new base::Histogram();
}

unique_ptr<base::Histogram> DbSlice::StopSampleValues(DbIndex db_ind) {
  auto& db = *db_arr_[db_ind];
  if (!db.sample_values_hist) {
    LOG(INFO) << "Values sampling not started for db " << db_ind;
    return {};
  }

  return unique_ptr<base::Histogram>{exchange(db.sample_values_hist, nullptr)};
}

void DbSlice::DefragTableSegments(DbIndex db_ind, PageUsage* page_usage) {
  if (!IsDbValid(db_ind))
    return;

  DbTable* db_table = GetDBTable(db_ind);
  PrimeTable& pt = db_table->prime;

  detail::DashCursor cursor = db_table->segment_defrag_cursor;
  do {
    // only relocate one segment at a time, must not yield, if it yields, then new bucket iterators
    // might be created, and then we might relocate the segment and break their held pointers
    FiberAtomicGuard g;
    const auto [next, segment] = pt.VisitSegment(cursor);
    cursor = next;
    if (segment && page_usage->IsPageForObjectUnderUtilized(segment->second))
      pt.TryRelocateSegment(segment->first);
  } while (cursor && !page_usage->QuotaDepleted());
  db_table->segment_defrag_cursor = cursor;
}

void DbSlice::PerformDeletionAtomic(PrimeIterator del_it, string_view key, DbTable* table,
                                    bool async) {
  FiberAtomicGuard guard;

  const int obj_type = del_it->second.ObjType();
  AtomicMemoryScope scope(obj_type);

  size_t table_before = table->table_memory();

  if (del_it->second.HasFlag()) {
    if (!SetMCFlag(table->index, del_it->first, 0)) {
      LOG(DFATAL) << "Internal error, inconsistent state, mcflag should be present but not found "
                  << del_it->first.ToString();
    }
  }

  DbTableStats& stats = table->stats;

  if (del_it->first.HasExpire())
    --stats.expire_count;

  PrimeValue& pv = del_it->second;

  if (pv.HasStashPending()) {
    shard_owner()->tiered_storage()->CancelStash(std::make_pair(table->index, key), &pv);
  } else if (pv.IsExternal()) {
    shard_owner()->tiered_storage()->Delete(table->index, key, &del_it->second);
  }

  ssize_t value_heap_size = pv.MallocUsed(), key_size_used = del_it->first.MallocUsed();
  const std::optional<SlotId> slot = StatsSlotOf(key, *table);
  if (del_it->first.IsInline()) {
    --stats.inline_keys;
  } else {
    AccountObjectMemory(key, OBJ_KEY, -key_size_used, table, slot);  // Key
  }
  AccountObjectMemory(key, obj_type, -value_heap_size, table, slot);  // Value

  if (async && MayDeleteAsynchronously(pv)) {
    auto schedule = [obj_type](auto* ds) {
      using Ds = std::remove_pointer_t<decltype(ds)>;
      uint32_t next = ds->ClearStep(0, 512);
      if (next < ClearStepEnd(ds))
        AsyncDeleter::EnqueDeletion(next, obj_type, ds);
      else
        CompactObj::DeleteMR<Ds>(ds);
    };
    void* obj_ptr = pv.RObjPtr();
    pv.SetRObjPtr(nullptr);
    if (obj_type == OBJ_SET)
      VisitSet(obj_ptr, schedule);
    else
      VisitMap(obj_ptr, schedule);
  }

  if (slot) {
    table->slots_stats[*slot].key_count -= 1;
  }

  // Before Erase: 'key' may point into the entry, and Erase destroys it.
  if (!client_tracking_map_.empty()) {
    QueueInvalidationTrackingMessageAtomic(key);
  }

  table->prime.Erase(del_it);

  // Note, currently we do not shrink our tables upon deletion.
  // This DCHECK ensures that if we decide to do so, we will have to update table_memory_
  // accordingly.
  DCHECK_EQ(table->table_memory(), table_before);

  --entries_count_;
  memory_budget_ += (value_heap_size + key_size_used);
}

void DbSlice::OnCbFinishBlocking() {
  if (IsCacheMode() && !fetched_items_.empty()) {
    // The loop below may suspend and lookups may refill fetched_items_ meanwhile, so iterate a
    // moved-out local.
    auto fetched_items = std::move(fetched_items_);
    fetched_items_ = {};
    for (const auto& [key_hash, db_index] : fetched_items) {
      auto& db = *db_arr_[db_index];

      // FindFirst matches only short fingerprints, so compare the full hash: BumpUp relies on it
      // to locate the entry's home bucket. It is computed only for entries whose fingerprint
      // matches, usually just the fetched one.
      auto predicate = [&](const PrimeKey& key) { return db.prime.DoHash(key) == key_hash; };

      PrimeIterator it = db.prime.FindFirst(key_hash, predicate);

      if (!IsValid(it)) {
        continue;
      }

      if (!change_cb_.empty()) {
        // CVCUponBump reports no bucket for a regular-bucket entry, but BumpUp still swaps slots
        // within its bucket.
        absl::InlinedVector<BucketIdentity, 4> touched{it.bucket_address()};
        auto bump_cb = [&](PrimeTable::bucket_iterator bit) {
          CallChangeCallbacks(db_index, ChangeReq{bit});
          touched.push_back(bit.bucket_address());
        };
        db.prime.CVCUponBump(it, key_hash, bump_cb);

        // We must not change the order of the touched buckets during serialization
        for (BucketIdentity bucket : touched)
          WaitForBucketUnblocked(bucket);
      }
      PrimeBumpPolicy policy;
      auto bump_it = db.prime.BumpUp(it, key_hash, policy);
      if (bump_it != it) {  // the item was bumped
        ++events_.bumpups;
      }
    }

    // Hand the allocation back unless lookups refilled the set while the loop was suspended.
    // clear() keeps small allocations.
    if (fetched_items_.empty()) {
      fetched_items.clear();
      fetched_items_ = std::move(fetched_items);
    }
  }

  // Sends only if !pending_send_map_.empty()
  SendQueuedInvalidationMessages();
  SendQueuedExpiredKeyEvents();
}

void DbSlice::CallChangeCallbacks(DbIndex id, const ChangeReq& cr) const {
  if (change_cb_.empty())
    return;

  // Lock latch to prevent deletion, take size() entries to ignore new insertions during suspensions
  unique_lock<LocalLatch> lk(change_cb_latch_);
  for (auto* cb : change_cb_ | std::views::take(change_cb_.size()))
    cb->OnChange(id, cr);
}

// We can skip the forced snapshot serialization if:
// 1. it supports mutation hints and uses only a single key
// 2. there is a single eventually-consistent snapshot (i.e. replica full sync)
// 3. the snapshot did not reach the bucket yet
// The journal write is additionally omitted only when the snapshot is the sole journal consumer.
DbSlice::OmitDecision DbSlice::DetermineOmitPossibility(const Context& cntx, const ChangeReq& req) {
  if (!journal_omit_redundant_writes_)
    return {};

  // Stash entries can be moved backwards relative to the cursor by TryMoveFromStash,
  // breaking our reachability assumption. We must serialize now
  if (req.ContainsStashBucket())
    return {};

  OmitDecision res;
  if (cntx.is_omittable_operation && change_cb_.size() == 1) {
    auto gv = [](PrimeTable::bucket_iterator it) { return it.GetVersion(); };
    uint64_t max_version = std::ranges::max(req.buckets(), {}, gv).GetVersion();

    auto* cb = change_cb_.front();
    res.skip_serialize = cb->eventually_consistent_ && max_version < cb->snapshot_version_;
    res.omit_journal = res.skip_serialize && journal::GetCallbackCount() == 1;
    events_.serialize_skip += unsigned(res.skip_serialize);
    events_.journal_omit += unsigned(res.omit_journal);
  }
  return res;
}

}  // namespace dfly
