// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <algorithm>
#include <array>
#include <boost/smart_ptr/intrusive_ptr.hpp>

#include "base/cycle_clock.h"
#include "core/intent_lock.h"
#include "core/mi_memory_resource.h"
#include "core/page_usage/page_usage_stats.h"
#include "core/task_queue.h"
#include "core/tx_queue.h"
#include "redis/redis_aux.h"
#include "server/common_types.h"
#include "util/sliding_counter.h"

typedef char* sds;

namespace dfly {

class EngineShardSet;
class TieredStorage;
class ShardDocIndices;
class AofStreamer;

class EngineShard {
  friend class EngineShardSet;

 public:
  struct Stats {
    uint64_t defrag_attempt_total = 0;
    uint64_t defrag_realloc_total = 0;
    uint64_t defrag_task_invocation_total = 0;
    uint64_t defrag_skipped_mem_under_threshold = 0;
    uint64_t defrag_skipped_within_check_interval = 0;
    uint64_t defrag_skipped_not_enough_fragmentation = 0;
    // In case it spins similarly to defragmentation. See pr #8115
    uint64_t async_delete_task_invocation_total = 0;
    uint64_t poll_execution_total = 0;

    // number of optimistic executions - that were run as part of the scheduling.
    uint64_t tx_optimistic_total = 0;
    uint64_t tx_ooo_total = 0;

    uint64_t total_heartbeat_expired_keys = 0;
    uint64_t total_heartbeat_expired_bytes = 0;
    uint64_t total_heartbeat_expired_calls = 0;

    // cluster stats
    uint64_t total_migrated_keys = 0;

    // Stream access pattern metrics (per-command, not per-entry).
    uint64_t stream_sequential_accesses = 0;  // head/tail: XADD, XREAD recent, XTRIM, etc.
    uint64_t stream_random_accesses = 0;      // arbitrary-ID lookups: XRANGE partial, XDEL, XCLAIM
    uint64_t stream_fetch_all_accesses = 0;   // full stream scan from beginning

    Stats& operator+=(const Stats&);
  };

  // Sets up a new EngineShard in the thread.
  // If update_db_time is true, initializes periodic time update for its db_slice.
  static void InitThreadLocal(util::ProactorBase* pb);

  // Must be called after all InitThreadLocal() have finished
  void InitTieredStorage(util::ProactorBase* pb, size_t max_file_size);

  static void DestroyThreadLocal();

  static EngineShard* tlocal() {
    return shard_;
  }

  bool IsMyThread() const {
    return this == shard_;
  }

  ShardId shard_id() const {
    return shard_id_;
  }

  PMR_NS::memory_resource* memory_resource() {
    return &mi_resource_;
  }

  TaskQueue* GetFiberQueue() {
    return &queue_;
  }

  TaskQueue* GetSecondaryQueue() {
    return &queue2_;
  }

  // Processes TxQueue, blocked transactions or any other execution state related to that
  // shard. Tries executing the passed transaction if possible (does not guarantee though).
  void PollExecution(const char* context, Transaction* trans);

  // Call after running inlined to keep progress on the transaction queue if it was interrupted
  void PollExecutionIfDeferred();

  // Unlink a pending poll on this shard and transfer its owning reference to the caller.
  boost::intrusive_ptr<Transaction> TakeDeferredPoll(Transaction* trans);

  // Returns transaction queue.
  TxQueue* txq() {
    return &txq_;
  }

  const TxQueue* txq() const {
    return &txq_;
  }

  TxId committed_txid() const {
    return committed_txid_;
  }

  // Track the highest txid executed on this shard (0 for shard-local ops).
  void RecordExecution(TxId txid, IntentLock::Mode mode) {
    max_any_ = std::max(max_any_, txid);
    if (mode == IntentLock::EXCLUSIVE) {
      // Local writes have no txid, so bump max_write_ to max_any_. Older transactions must
      // not observe a local write that ran after a newer transaction already executed here.
      max_write_ = txid ? std::max(max_write_, txid) : max_any_;
    }
  }

  // Highest conflicting txid already executed on this shard.
  // A transaction in this mode needs a strictly greater txid to be scheduled.
  TxId ExecutionWatermark(IntentLock::Mode mode) const {
    return mode == IntentLock::SHARED ? max_write_ : max_any_;
  }

  // Signals whether shard-wide lock is active.
  // Transactions that conflict with shard locks must subscribe into pending queue.
  IntentLock* shard_lock() {
    return &shard_lock_;
  }

  // Remove current continuation trans if its equal to tx.
  void RemoveContTx(Transaction* tx);

  const Stats& stats() const {
    return stats_;
  }

  Stats& stats() {
    return stats_;
  }

  // Shared by all outgoing migration serializers and slot cleanup on this shard.
  base::CycleBucketAggregator& migration_cpu_aggregator() {
    return migration_cpu_aggregator_;
  }

  // Calculate memory used by shard by summing multiple sources.
  size_t UsedMemory() const;

  // Calculate memory used by local shard allocators, excluding search index memory.
  size_t UsedMemoryWithoutSearch() const;

  TieredStorage* tiered_storage() {
    return tiered_storage_.get();
  }

  ShardDocIndices* search_indices() const {
    return shard_search_indices_.get();
  }

  AofStreamer* aof_streamer() {
    return aof_streamer_.get();
  }

  void set_aof_streamer(std::unique_ptr<AofStreamer> streamer);

  // Moving average counters.
  enum MovingCnt : uint8_t { TTL_TRAVERSE, TTL_DELETE, COUNTER_TOTAL };

  // Returns moving sum over the last 6 seconds.
  uint32_t GetMovingSum6(MovingCnt type) const {
    return counter_[unsigned(type)].SumTail();
  }

  bool journal() const {
    return journal_;
  }

  void set_journal(bool enable) {
    journal_ = enable;
  }

  void SetReplica(bool replica) {
    is_replica_ = replica;
  }

  bool IsReplica() const {
    return is_replica_;
  }

  const Transaction* GetContTx() const {
    return continuation_trans_;
  }

  Transaction* running_tx() const {
    return running_tx_;
  }

  void set_running_tx(Transaction* tx) {
    running_tx_ = tx;
  }

  void StopPeriodicFiber();

  struct TxQueueItem {
    std::string debug_id_info;
  };

  struct TxQueueInfo {
    // Armed - those that the coordinator has armed with callbacks and wants them to run.
    // Runnable - those that could run (they own the locks) but probably can not run due
    // to head of line blocking in the transaction queue i.e. there is a transaction that
    // either is not armed or not runnable that is blocking the runnable transactions.
    // tx_total is the size of the transaction queue.
    unsigned tx_armed = 0, tx_total = 0, tx_runnable = 0, tx_global = 0;

    // total_locks - total number of the transaction locks in the shard.
    unsigned total_locks = 0;

    // contended_locks - number of locks that are contended by more than one transaction.
    unsigned contended_locks = 0;

    // The score of the lock with maximum contention (see IntentLock::ContetionScore for details).
    unsigned max_contention_score = 0;

    // the lock fingerprint with maximum contention score.
    uint64_t max_contention_lock;

    // We can use a vector to hold debug info for all items in the txqueue
    TxQueueItem head;

    std::string Format() const;
  };

  TxQueueInfo AnalyzeTxQueue() const;

  // Returns true if revelant write operations should throttle to wait for tiering to catch up.
  // The estimate is based on memory usage crossing tiering redline and the write depth being at
  // least 50% of allowed max, providing at least some guarantee of progress.
  bool ShouldThrottleForTiering() const;

  void FinalizeMulti(Transaction* tx);

  // Scan the shard with the cursor and apply defragmentation for database entries.
  // Returns collected page stats if defragmentation was performed.
  std::optional<CollectedPageStats> DoDefrag(PageUsage* page_usage);

  uint64_t GetDefragCursor() const {
    return defrag_state_.cursor;
  }

  struct CompactTableStats {
    // Segments successfully merged.
    size_t merged = 0;
    // Buddy pairs that passed the size gate and were handed to Merge.
    size_t attempted = 0;
    // Attempted merges that moved items into the buddy and then had to roll back
    // after a failed insertion.
    size_t rolled_back = 0;
    // True if we bailed out early due to a snapshot in progress.
    bool exited_on_snapshot = false;

    CompactTableStats& operator+=(const CompactTableStats& o) {
      merged += o.merged;
      attempted += o.attempted;
      rolled_back += o.rolled_back;
      exited_on_snapshot = exited_on_snapshot || o.exited_on_snapshot;
      return *this;
    }
  };

  // Merge underutilized buddy-segment pairs in the dash table.
  CompactTableStats CompactTable(double threshold, DbIndex db_idx);

 private:
  struct DefragTaskState {
    size_t dbid = 0u;
    uint64_t cursor = 0u;
    time_t last_check_time = 0;
    float page_utilization_threshold = 0.8;

    // Duty-cycle backoff: bounds how much of this shard's CPU % defrag can burst.
    // Without this, defrag task will return kOnIdleMaxLevel and will spin CPU without a cap.
    // For more info, check helio's proactor event loop and how background tasks are run.
    uint64_t consecutive_burst_cycles = 0;
    uint64_t cooldown_until_cycles = 0;  // CycleClock ticks; 0 means "not cooling down"

    enum class SkipReason : uint8_t {
      MemoryTooLow,
      MemoryBelowThreshold,
      CheckWithinInterval,
      NotEnoughFragmentation,
      CheckInProgress,
      CoolingDown,
      NotSkipped,
    };

    // check the current threshold and return a reason if we skip the defragmentation
    SkipReason CheckRequired();

    void UpdateScanState(uint64_t cursor_val);

    void ResetScanState();
  };

  struct EvictionTaskState {
    void Reset(bool rss_eviction_enabled_flag) {
      rss_eviction_enabled = rss_eviction_enabled_flag;
      shard_used_memory_at_prev_eviction = global_rss_memory_at_prev_eviction =
          acc_deleted_bytes_during_eviction = deleted_bytes_at_prev_eviction = 0;
    }
    void AdjustDeletedBytes(size_t shard_used_memory);
    void LimitAccumulatedDeletedBytes(size_t shard_rss_over_memory_budget);
    void AdjustAccumulatedDeletedBytes(size_t global_used_rss_memory);
    bool rss_eviction_enabled = true;
    bool track_deleted_bytes = false;
    size_t acc_deleted_bytes_during_eviction = 0;  // Accumulated deleted bytes during eviction
    size_t deleted_bytes_at_prev_eviction = 0;     // Bytes deleted in previous eviction
    size_t shard_used_memory_at_prev_eviction = 0;
    size_t global_rss_memory_at_prev_eviction = 0;
  };

  EngineShard(util::ProactorBase* pb, mi_heap_t* heap);

  void PollExecutionInternal(const char* context, Transaction* trans);
  void DeferPoll(Transaction* trans);

  // blocks the calling fiber.
  void Shutdown();  // called before destructing EngineShard.

  void StartPeriodicHeartbeatFiber(util::ProactorBase* pb);
  void StartPeriodicShardHandlerFiber(util::ProactorBase* pb, std::function<void()> shard_handler);

  void Heartbeat();
  void RetireExpiredAndEvict();

  /* Calculates the number of bytes to evict based on memory and rss memory usage. */
  size_t CalculateEvictionBytes();

  void CacheStats();

  // We are running a task that checks whether we need to
  // do memory de-fragmentation here, this task only run
  // when there are available CPU time.
  // --------------------------------------------------------------------------
  // NOTE: This task is running with exclusive access to the shard.
  // i.e. - Since we are using shared noting access here, and all access
  // are done using fibers, This fiber is run only when no other fiber in the
  // context of the controlling thread will access this shard!
  // --------------------------------------------------------------------------
  uint32_t DefragTask();

  TxQueue txq_;
  TaskQueue queue_, queue2_;

  ShardId shard_id_;
  Stats stats_;
  base::CycleBucketAggregator migration_cpu_aggregator_;

  // Become passive if replica: don't automatially evict expired items.
  bool is_replica_ = false;
  bool journal_ = false;

  // Precise tracking of used memory by persistent shard local values and structures
  MiMemoryResource mi_resource_;

  struct {
    size_t used_mem = 0;
  } last_mem_params_;

  // Logical ts used to order distributed transactions.
  TxId committed_txid_ = 0;

  // Highest txid executed on this shard, including out-of-order and optimistic runs.
  TxId max_any_ = 0;

  // Highest txid of an exclusive execution (or max_any_ when a local write ran).
  TxId max_write_ = 0;

  Transaction* continuation_trans_ = nullptr;
  Transaction* running_tx_ = nullptr;
  bool needs_repoll_ = false;  // set when running_tx_ interrupted a PollExecution call

  // Circular FIFO with one owning reference per deferred hop, even across repeated polls.
  Transaction* deferred_tail_ = nullptr;

  std::string continuation_debug_id_;
  unsigned poll_depth_ = 0;  // PollExecutionInternal calls in progress

  IntentLock shard_lock_;

  uint32_t defrag_task_id_ = UINT32_MAX;
  EvictionTaskState eviction_state_;  // Used on eviction fiber
  util::fb2::Fiber fiber_heartbeat_periodic_;
  util::fb2::Done fiber_heartbeat_periodic_done_;

  util::fb2::Fiber fiber_shard_handler_periodic_;
  util::fb2::Done fiber_shard_handler_periodic_done_;

  DefragTaskState defrag_state_;
  std::unique_ptr<TieredStorage> tiered_storage_;
  // TODO: Move indices to Namespace
  std::unique_ptr<ShardDocIndices> shard_search_indices_;
  std::unique_ptr<AofStreamer> aof_streamer_;
  uint64_t stalled_start_ns_ = 0;
  using Counter = util::SlidingCounter<7>;

  Counter counter_[COUNTER_TOTAL];

  static __thread EngineShard* shard_;
};

}  // namespace dfly
