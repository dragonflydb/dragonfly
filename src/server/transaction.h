// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <absl/base/internal/spinlock.h>
#include <absl/container/flat_hash_map.h>
#include <absl/container/flat_hash_set.h>
#include <absl/container/inlined_vector.h>
#include <absl/functional/function_ref.h>

#include <atomic>
#include <string_view>
#include <variant>
#include <vector>

#include "core/intent_lock.h"
#include "core/tx_queue.h"
#include "facade/op_status.h"
#include "server/cluster_support.h"
#include "server/common.h"
#include "server/journal/types.h"
#include "server/tx_base.h"
#include "util/fibers/synchronization.h"

namespace facade {
class ConnectionContext;
}  // namespace facade

namespace dfly {

class BlockingController;

using facade::OpResult;
using facade::OpStatus;

// Central building block of the transactional framework.
//
// Use it to run callbacks on the shard threads - such dispatches are called hops.
//
// Callbacks are not allowed to keep any possibly dangling pointers to data within the shards - it
// must be copied explicitly. The callbacks running on different threads should also never pass any
// messages or wait for each other, as it would block the execution of other transactions.
//
// The shards to run on are determined by the keys of the underlying command.
// Global transactions run on all shards.
//
// 1. Multi transactions
//
// Multi transactions are handled by a single transaction, which exposes the same interface for
// commands as regular transactions, but internally avoids rescheduling. There are multiple modes in
// which a mutli-transaction can run, those are documented in the MultiMode enum.
//
// The flow of EXEC and EVAL is as follows:
//
// ```
// trans->StartMulti_MultiMode_()
// for ([cmd, args]) {
//   trans->MultiSwitchCmd(cmd)  // 1. Set new command
//   trans->InitByArgs(args)     // 2. Re-initialize with arguments
//   cmd->Invoke(trans)          // 3. Run
// }
// trans->UnlockMulti()
// ```
//
// 2. Multi squashing
//
// An important optimization for multi transactions is executing multiple single shard commands in
// parallel. Because multiple commands are "squashed" into a single hop, its called multi squashing.
// To mock the interface for commands, special "stub" transactions are created for each shard that
// directly execute hop callbacks without any scheduling. Transaction roles are represented by the
// MultiRole enum. See MultiCommandSquasher for the detailed squashing approach.
//
// The flow is as follows:
//
// ```
// for (cmd in single_shard_sequence)
//   sharded[shard].push_back(cmd)
//
// tx->PrepareSquashedMultiHop()
// tx->ScheduleSingleHop({
//   Transaction stub_tx {tx}
//   for (cmd)
//     // use stub_tx as regular multi tx, see 1. above
// })
//
// ```
class Transaction {
  friend class BlockingController;

  Transaction(const Transaction&);
  void operator=(const Transaction&) = delete;

  ~Transaction();  // Transactions are reference counted with intrusive_ptr.

  friend void intrusive_ptr_add_ref(Transaction* trans) noexcept {
    trans->use_count_.fetch_add(1, std::memory_order_relaxed);
  }

  friend void intrusive_ptr_release(Transaction* trans) noexcept {
    if (1 == trans->use_count_.fetch_sub(1, std::memory_order_release)) {
      std::atomic_thread_fence(std::memory_order_acquire);
      delete trans;
    }
  }

 public:
  // Result returned by callbacks. Most should use the implicit conversion from OpStatus.
  struct RunnableResult {
    enum Flag : uint8_t {
      // Can be issued by a **single** shard callback to avoid concluding, i.e. perform one more hop
      // even if not requested ahead. Used for blocking command fallback.
      AVOID_CONCLUDING = 1,
    };

    RunnableResult(OpStatus status = OpStatus::OK, uint16_t flags = 0)  // NOLINT
        : status(status), flags(flags) {
    }

    operator OpStatus() const {  // NOLINT
      return status;
    }

    OpStatus status;
    uint16_t flags;
  };

  static_assert(sizeof(RunnableResult) == 4);

  using time_point = ::std::chrono::steady_clock::time_point;
  // Runnable that is run on shards during hop executions (often named callback).
  // Callacks should return `OpStatus` which is implicitly converitble to `RunnableResult`!
  using RunnableType = absl::FunctionRef<RunnableResult(Transaction* t, EngineShard*)>;

  static constexpr std::nullopt_t kShardArgs{std::nullopt};
  // Provides an override to watch a specific key or kShardArgs to watch all keys in the shard.
  using WaitKeys = std::optional<std::string_view>;

  // Modes in which a multi transaction can run.
  enum MultiMode : uint8_t {
    // Invalid state.
    NOT_DETERMINED = 0,
    // Global transaction.
    GLOBAL = 1,
    // Keys are locked ahead during Schedule.
    LOCK_AHEAD = 2,
    // Each command is executed separately. Equivalent to a pipeline.
    NON_ATOMIC = 3,
  };

  // Atomic squashing uses "stubs" that perform no scheduling or real hops and execute handlers
  // directly inline, mocking the interface of a real transaction for a single shard. Non-atomic
  // squashing does not squash on the transaction level at all: MultiCommandSquasher dispatches
  // each command straight to its target shard's queue and relies on a real, ordinary transaction
  // (SHARD_LOCAL) that schedules/acquires locks normally, just pinned to that one shard for its
  // whole lifetime.
  enum MultiRole : uint8_t {
    DEFAULT = 0,        // Regular multi transaction
    SQUASHER = 1,       // Owner of stub transactions
    SQUASHED_STUB = 2,  // Stub transaction
    SHARD_LOCAL = 3,    // Non-atomic transaction pinned to a single shard for its whole lifetime
  };

  // State on specific shard.
  enum LocalMask : uint8_t {
    ACTIVE = 1,  // Whether its active on this shard (to schedule or execute hops)
    OPTIMISTIC_EXECUTION = 1 << 1,  // Whether the shard executed optimistically (during schedule)
    // Whether it can run out of order. Undefined if KEYLOCK_ACQUIRED isn't set
    OUT_OF_ORDER = 1 << 2,
    // Whether its key locks are acquired, never set for global commands.
    KEYLOCK_ACQUIRED = 1 << 3,

    // Whether it was suspended (by WatchInShard()). This flag is sticky and stays forever once set.
    WAS_SUSPENDED = 1 << 4,
    AWAKED_Q = 1 << 5,  // Whether it was awakened (by NotifySuspended())
  };

  // These hops can run even when the transaction queue cannot advance.
  static constexpr uint16_t kDirectPollMask = AWAKED_Q | WAS_SUSPENDED | OUT_OF_ORDER;

  struct Guard {
    explicit Guard(Transaction* tx);
    ~Guard();

   private:
    Transaction* tx;
  };

  explicit Transaction(const CommandId* cid);

  // Initialize transaction for squashing placed on a specific shard with a given parent tx
  explicit Transaction(const Transaction* parent, ShardId shard_id, std::optional<SlotId> slot_id);

  // Initialize from command (args) on specific db.
  OpStatus InitByArgs(Namespace* ns, DbIndex index, const facade::ParsedArgs& args);

  // Same as above but reuses a key index already computed by the caller (e.g. the squasher),
  // avoiding a redundant DetermineKeys pass. Only valid for regular key-based commands
  // (not GLOBAL_TRANS / NO_KEY_TRANSACTIONAL).
  OpStatus InitByArgs(Namespace* ns, DbIndex index, const facade::ParsedArgs& args,
                      const KeyIndex& key_index);

  // Get command arguments for specific shard. Called from shard thread.
  ShardArgs GetShardArgs(ShardId sid) const;

  // Execute transaction hop. If conclude is true, it is removed from the pending queue.
  void Execute(RunnableType cb, bool conclude);

  // Execute single hop and conclude.
  // Callback should return OK for multi key invocations, otherwise return value is ill-defined.
  OpStatus ScheduleSingleHop(RunnableType cb);

  // Experimental command. Dispatch single hop and return,
  // use Blocker() primitive to wait for it to finish
  void SingleHopAsync(RunnableType cb);

  // Execute single hop with return value and conclude.
  // Can be used only for single key invocations, because it writes a into shared variable.
  template <typename F> auto ScheduleSingleHopT(F&& f) -> decltype(f(this, nullptr));

  // Conclude transaction. Ignored if not scheduled
  void Conclude();

  // Called by engine shard to execute a transaction hop.
  // Returns true if the transaction concludes.
  bool RunInShard(EngineShard* shard, bool allow_q_removal);

  // Registers transaction into watched queue and blocks until a) either notification is received.
  // or b) tp is reached. If tp is time_point::max() then waits indefinitely.
  // Expects that the transaction had been scheduled before, and uses Execute(.., true) to register.
  // Returns false if timeout occurred, true if was notified by one of the keys.
  facade::OpStatus WaitOnWatch(const time_point& tp, WaitKeys keys, KeyReadyChecker krc,
                               facade::ConnectionContext* cntx);

  // Called when this transaction heads the watch queue of a ready key on shard sid. Returns true
  // if the key is reserved for it: either this call woke it, or this shard already did and the
  // command has CO::WAKE_ALL_READY_KEYS. Returns false if it can be dropped from the queue.
  bool NotifySuspended(ShardId sid, uint64_t now_ms);

  // Cancel all blocking watches. Set COORD_CANCELLED.
  // Must be called from coordinator thread.
  void CancelBlocking(const std::function<OpStatus(ArgSlice)>&);

  // Prepare a squashed hop on given shards.
  // Only compatible with multi modes that acquire all locks ahead - global and lock_ahead.
  void PrepareSquashedMultiHop(const CommandId* cid, absl::FunctionRef<bool(ShardId)> enabled);

  // Prepare transaction to do a single ScheduleSingleHop() for squashing
  void PrepareSingleSquash(Namespace* ns, ShardId sid, DbIndex db, const facade::ParsedArgs& args,
                           size_t num_keys, MultiMode mode);

  // Start multi in GLOBAL mode.
  void StartMultiGlobal(Namespace* ns, DbIndex dbid);

  // Start multi in LOCK_AHEAD mode with the first num_keys elements of args as keys.
  void StartMultiLockedAhead(Namespace* ns, DbIndex dbid, const facade::ParsedArgs& args,
                             size_t num_keys, bool skip_scheduling = false);

  // Start multi in NON_ATOMIC mode. Use SHARD_LOCAL for squasher-local transactions that are
  // pinned to a single shard for their whole lifetime (lets shard_data_ use a single cell).
  void StartMultiNonAtomic(MultiRole role);

  // Unlock key locks of a multi transaction.
  // If block is set, wait for unlock to finish.
  void UnlockMulti(bool block = false);

  // Set new command for multi transaction.
  void MultiSwitchCmd(const CommandId* cid);

  // Copy txid, time and unique slot from parent
  void MultiUpdateWithParent(const Transaction* parent);

  // Set squasher role
  void MultiBecomeSquasher();

  // Returns locking arguments needed for DbSlice to Acquire/Release transactional locks.
  // Runs in the shard thread.
  KeyLockArgs GetLockArgs(ShardId sid) const;

  // If the transaction is armed, disarm it and return the local mask (ACTIVE is always set).
  // Otherwise 0 is returned. Sync point (acquire).
  uint16_t DisarmInShard(ShardId sid);

  // Same as DisarmInShard, but the transaction is only disarmed if any of the req_flags is present.
  // If the transaction is armed, returns the local mask and a flag whether it was disarmed.
  std::pair<uint16_t, bool /* disarmed */> DisarmInShardWhen(ShardId sid, uint16_t req_flags);

  // Returns if the transaction spans this shard. Safe only when the transaction is armed.
  bool IsActive(ShardId sid) const;

  // As in DisarmInShard, but leave the hop armed for a later poll.
  uint16_t ArmedMaskInShard(ShardId sid) const {
    const auto& sd = shard_data_[SidToId(sid)];
    return sd.is_armed.load(std::memory_order_acquire) ? sd.local_mask : 0;
  }

  // Only the owning shard may access these links. Append after tail (null for an empty
  // queue). Return false if this hop is already queued, preserving its original position.
  [[nodiscard]] bool LinkDeferredPoll(ShardId sid, Transaction* tail);

  // Remove this hop and return its predecessor, or null if the queue is now empty.
  [[nodiscard]] Transaction* UnlinkDeferredPoll(ShardId sid);

  // The successor of the tail is the first deferred transaction on this shard.
  Transaction* NextDeferredPoll(ShardId sid) const {
    return shard_data_[SidToId(sid)].deferred_poll.next;
  }

  // Whether shard sid woke this blocking transaction.
  bool IsWokenOn(ShardId sid) const;

  // Whether key was reserved for this blocking transaction when this shard woke it.
  // Runs only in the shard thread, since it queries the shard's BlockingController.
  bool IsWakeKey(ShardId sid, std::string_view key) const;

  // If blocking tx was woken up on this shard, the first reserved key in argument order. Runs only
  // in the shard thread, like IsWakeKey.
  std::optional<std::string_view> GetWakeKey(ShardId sid) const;

  // Get OpArgs for specific shard
  OpArgs GetOpArgs(EngineShard* shard) const;

  TxId txid() const {
    return txid_;
  }

  IntentLock::Mode LockMode() const;  // Based on command mask

  std::string_view Name() const;  // Based on command name

  uint32_t GetUniqueShardCnt() const {
    return unique_shard_cnt_;
  }

  // This method is meaningless if GetUniqueShardCnt() != 1.
  ShardId GetUniqueShard() const;

  std::optional<SlotId> GetUniqueSlotId() const;

  bool IsMulti() const {
    return bool(multi_);
  }

  bool IsScheduled() const {
    return coordinator_state_ & COORD_SCHED;
  }

  MultiMode GetMultiMode() const {
    return multi_->mode;
  }

  util::fb2::EmbeddedBlockingCounter* Blocker() {
    return &run_barrier_;
  }

  // Temporary
  OpStatus* LocalResultPtr() {
    return &local_result_;
  }

  // Whether the transaction is multi and runs in an atomic mode.
  // This, instead of just IsMulti(), should be used to check for the possibility of
  // different optimizations, because they can safely be applied to non-atomic multi
  // transactions as well.
  bool IsAtomicMulti() const {
    return multi_ && (multi_->mode == LOCK_AHEAD || multi_->mode == GLOBAL);
  }

  // Note that a transaction can be non-global even if multi_->mode == GLOBAL.
  // It happens when a transaction is squashed and switches to execute different commands.
  bool IsGlobal() const {
    return global_;
  }

  DbContext GetDbContext() const;

  Namespace& GetNamespace() const {
    return *namespace_;
  }

  DbSlice& GetDbSlice(ShardId sid) const;

  DbIndex GetDbIndex() const {
    return db_index_;
  }

  const CommandId* GetCId() const {
    return cid_;
  }

  // Return debug information about a transaction, include shard local info if passed
  std::string DebugId(std::optional<ShardId> sid = std::nullopt) const;

  // Write a journal entry to a shard journal with the given payload.
  void LogJournalOnShard(journal::Entry::Payload&& payload) const;

  // Re-enable auto journal for commands marked as NO_AUTOJOURNAL. Call during setup.
  void ReviveAutoJournal();

  // Clear all state to make transaction re-usable
  void Refurbish();

  // Get keys multi transaction was initialized with, normalized and unique
  const absl::flat_hash_set<std::pair<ShardId, LockFp>>& GetMultiFps() const;

  bool IsSquashedStub() const {
    return multi_ && multi_->role == SQUASHED_STUB;
  }

  uint32_t DEBUG_GetTxqPosInShard(ShardId sid) const {
    return shard_data_[SidToId(sid)].pq_pos;
  }

  bool DEBUG_IsArmedInShard(ShardId sid) const {
    return shard_data_[SidToId(sid)].is_armed.load(std::memory_order_relaxed);
  }

  uint16_t DEBUG_GetLocalMask(ShardId sid) const {
    return shard_data_[SidToId(sid)].local_mask;
  }

  void SetTrackingCallback(std::function<void(Transaction* trans)> f) {
    tracking_cb_ = std::move(f);
  }

  // The client of a CLIENT TRACKING NOLOOP connection, or 0: its own writes do not notify it.
  void SetTrackingNoLoopClient(uint32_t client_id) {
    tracking_noloop_client_ = client_id;
  }

  void MaybeInvokeTrackingCb() {
    if (tracking_cb_) {
      tracking_cb_(this);
    }
  }

 private:
  struct DeferredPoll {
    Transaction* prev = nullptr;
    Transaction* next = nullptr;

    // A single queued hop links to itself. Only unqueued hops have null links.
    bool IsLinked() const {
      return next != nullptr;
    }
  };

  DeferredPoll& GetDeferredPoll(ShardId sid) {
    return shard_data_[SidToId(sid)].deferred_poll;
  }

  struct alignas(64) PerShardData {
    PerShardData() {
    }
    PerShardData(PerShardData&& other) noexcept {
    }

    // State of shard - bitmask with LocalState flags
    uint16_t local_mask = 0;

    // Set when the shard is prepared for another hop. Sync point. Cleared when execution starts.
    std::atomic_bool is_armed = false;

    uint32_t slice_start = 0;  // Subspan in kv_args_ with local arguments.
    uint32_t slice_count = 0;

    // span into kv_fp_
    uint32_t fp_start = 0;
    uint32_t fp_count = 0;

    // Position in the tx queue. OOO or cancelled schedules remove themselves by this index.
    TxQueue::Iterator pq_pos = TxQueue::kEnd;

    // Irrational stats purely for debugging purposes.
    struct Stats {
      unsigned total_runs = 0;  // total number of runs
    } stats;

    DeferredPoll deferred_poll;
  };

  static_assert(sizeof(PerShardData) == 64);  // cacheline

  // State of a multi transaction.
  struct MultiData {
    MultiRole role = MultiRole::DEFAULT;
    MultiMode mode = MultiMode::NOT_DETERMINED;
    std::optional<IntentLock::Mode> lock_mode;

    // Unique normalized fingerprints used for scheduling the multi transaction.
    absl::flat_hash_set<std::pair<ShardId, LockFp>> tag_fps;

    // Set if the multi command is concluding to avoid ambiguity with COORD_CONCLUDING
    bool concluding = false;

    unsigned cmd_seq_num = 0;  // used for debugging purposes.
  };

  enum CoordinatorState : uint8_t {
    COORD_SCHED = 1,
    COORD_CONCLUDING = 1 << 1,  // Whether its the last hop of a transaction
    COORD_CANCELLED = 1 << 2,
  };

  // Auxiliary structure used during initialization
  struct PerShardCache {
    std::vector<IndexSlice> slices;
    unsigned key_step = 1;

    void Clear() {
      slices.clear();
    }
  };

  // "Single claim - single modification" barrier. Multiple threads might try to claim it, only one
  // will succeed and will be allowed to modify the guarded object until it closes the barrier.
  // A closed barrier can't be claimed again or re-used in any way.
  class BatonBarrier {
   public:
    bool IsClaimed() const;  // Return if barrier is claimed, only for peeking
    bool TryClaim();         // Return if the barrier was claimed successfully
    void Close();            // Close barrier after it was claimed

    // Wait for barrier until time_point, or indefinitely if time_point::max() was passed.
    // After Wait returns, the barrier is guaranteed to be closed, including expiration.
    std::cv_status Wait(time_point);

   private:
    std::atomic_bool claimed_{false};
    std::atomic_bool closed_{false};
    util::fb2::EventCount ec_;
  };

  // Init basic fields and reset re-usable.
  void InitBase(Namespace* ns, DbIndex dbid, const facade::ParsedArgs& args);

  // Init as a global transaction.
  void InitGlobal();

  // Init with a set of keys.
  void InitByKeys(const KeyIndex& keys);

  void EnableShard(ShardId sid);
  void EnableAllShards();

  // Build shard index by distributing the arguments by shards based on the key index.
  void BuildShardIndex(const KeyIndex& keys, std::vector<PerShardCache>* out);

  // Init shard data from shard index.
  void InitShardData(absl::Span<const PerShardCache> shard_index, size_t num_args);

  // Store all key index keys in args_. Used only for single shard initialization.
  void StoreKeysInArgs(const KeyIndex& key_index);

  // Multi transactions unlock asynchronously, so they need to keep fingerprints of keys.
  void PrepareMultiFps(const facade::ParsedArgs& args, size_t num_keys);

  void ScheduleInternal();

  // Schedule on shards transaction queue. Returns true if scheduled successfully,
  // false if inconsistent order was detected and the schedule needs to be cancelled.
  // if execute_optimistic is true - means we can try executing during the scheduling,
  // subject to uncontended keys.
  bool ScheduleInShard(EngineShard* shard, bool execute_optimistic);

  // Set ARMED flags, start run barrier and submit poll tasks. Doesn't wait for the run barrier
  void DispatchHop();

  // Finish hop, decrement run barrier
  void FinishHop();

  // Run actual callback on shard, store result if single shard or OOM was catched
  void RunCallback(EngineShard* shard);

  // Adds itself to watched queue in the shard. Must run in that shard thread.
  void WatchInShard(Namespace* ns, ShardArgs keys, EngineShard* shard, KeyReadyChecker krc);

  // Expire blocking transaction, unlock keys and unregister it from the blocking controller
  void ExpireBlocking(WaitKeys keys);

  void ExpireShardCb(ShardArgs keys, EngineShard* shard);

  // Returns true if we need to follow up with PollExecution on this shard.
  bool CancelShardCb(EngineShard* shard);

  // Run callback inline as part of multi stub.
  OpStatus RunSquashedMultiCb(RunnableType cb);

  // Set time_now_ms_
  void InitTxTime();

  void UnlockMultiShardCb(absl::Span<const LockFp> fps, EngineShard* shard);

  // Log command in shard's journal, if this is a write command with auto-journaling enabled.
  // Should be called immediately after the last hop.
  void LogAutoJournalOnShard(EngineShard* shard, RunnableResult shard_result);

  // Whether the callback can be run directly on this fiber without dispatching on the shard queue.
  // It checks internally that there are no possible suspension points.
  //
  // We do not support suspendable shard callbacks. Because all locks are acquired as intent locks,
  // we rely on a single ordering to determine if a transaction is able to run. When an inlined
  // transaction suspends (even as it acquires the locks), there is no way to determine its presence
  // from the shard queue fiber, so it can start executing a command on the same keys in parallel.
  bool CanRunInlined() const;

  uint32_t GetUseCount() const {
    return use_count_.load(std::memory_order_relaxed);
  }

  bool IsActiveMulti() const {
    return multi_ && multi_->role != SQUASHED_STUB;
  }

  // A non-atomic transaction pinned to a single shard for its whole lifetime (squasher-local).
  // The pinning is enforced by MultiCommandSquasher, which only routes single-shard commands to
  // such a tx and creates a separate one per shard, so it never fans out or migrates shards.
  bool IsShardLocalMulti() const {
    return multi_ && multi_->role == SHARD_LOCAL && multi_->mode == NON_ATOMIC;
  }

  // Full per-shard shard_data_ is needed only for multi transactions that may span/migrate across
  // shards, whose leftover callbacks on other shards might still read shard_data_ after we moved on
  // to the next command (shrinking it would be a cross-thread use-after-free). Stubs
  // (SQUASHED_STUB) and shard-local non-atomic squash txs are single-shard for their whole
  // lifetime, have no such leftover callbacks, and use a single cell.
  bool NeedsFullShardData() const {
    return IsActiveMulti() && !IsShardLocalMulti();
  }

  unsigned SidToId(ShardId sid) const {
    return sid < shard_data_.size() ? sid : 0;
  }

  // Iterate over all available shards, run functor accepting (PerShardData&, ShardId)
  template <typename F> void IterateShards(F&& f) {
    if (unique_shard_cnt_ == 1) {
      f(shard_data_[SidToId(unique_shard_id_)], unique_shard_id_);
    } else {
      for (ShardId i = 0; i < shard_data_.size(); ++i) {
        f(shard_data_[i], i);
      }
    }
  }

  // Iterate over ACTIVE shards, run functor accepting (PerShardData&, ShardId)
  template <typename F> void IterateActiveShards(F&& f) {
    IterateShards([&f](auto& sd, auto i) {
      if (sd.local_mask & ACTIVE)
        f(sd, i);
    });
  }

  // Used for waiting for all hop callbacks to run.
  util::fb2::EmbeddedBlockingCounter run_barrier_{0};

  // Stores per-shard data: state flags and keys. Index only with SidToId(shard index)!
  // Theoretically, same size as number of shards, but contains only a single element for
  // single shard non-multi transactions (optimization).
  // TODO: explore dense packing
  absl::InlinedVector<PerShardData, 4> shard_data_;

  // Stores slices of key/values partitioned by shards.
  // Slices reference full_args_.
  // We need values as well since we reorder keys, and we need to know what value corresponds
  // to what key.
  absl::InlinedVector<IndexSlice, 4> args_slices_;

  // Fingerprints of keys, precomputed once during the transaction initialization.
  absl::InlinedVector<LockFp, 4> kv_fp_;

  // Stores the full undivided command. Backed either by a caller-owned span (legacy
  // callers, via implicit ArgSlice conversion) or a caller-owned BackedArguments
  // (migrated callers). The backing storage must outlive the transaction's hops.
  facade::ParsedArgs full_args_;

  // Set if a NO_AUTOJOURNAL command asked to enable auto journal again
  bool re_enabled_auto_journal_ = false;

  std::optional<RunnableType> cb_ptr_;  // Run on shard threads
  const CommandId* cid_ = nullptr;      // Underlying command
  std::unique_ptr<MultiData> multi_;    // Initialized when the transaction is multi/exec.

  TxId txid_{0};
  bool global_{false};
  Namespace* namespace_{nullptr};
  DbIndex db_index_{0};
  uint64_t time_now_ms_{0};

  std::atomic_uint32_t use_count_{0};  // transaction exists only as an intrusive_ptr

  uint32_t unique_shard_cnt_{0};          // Number of unique shards active
  ShardId unique_shard_id_{kInvalidSid};  // Set if unique_shard_cnt_ = 1
  UniqueSlotChecker unique_slot_checker_;

  // Barrier for waking blocking transactions that ensures exclusivity of waking operation.
  BatonBarrier blocking_barrier_{};

  // Time the waking shard's readiness check ran at, set by the NotifySuspended that woke us.
  uint64_t wake_time_ms_{0};

  // Stores status if COORD_CANCELLED was set. Apart from cancelled, it can be moved for cluster
  // changes
  OpStatus block_cancel_result_ = OpStatus::OK;

  // Transaction coordinator state, written and read by coordinator thread.
  uint8_t coordinator_state_ = 0;

  // Result of callbacks. Usually written by single shard only, lock below for multishard oom error
  OpStatus local_result_ = OpStatus::OK;
  absl::base_internal::SpinLock local_result_mu_;

  // Stats purely for debugging purposes
  struct Stats {
    size_t schedule_attempts = 0;
    ShardId coordinator_index = 0;
  } stats_;

  std::function<void(Transaction* trans)> tracking_cb_;
  uint32_t tracking_noloop_client_ = 0;

  struct TLTmpSpace {
    std::vector<PerShardCache>& GetShardIndex(unsigned size);

   private:
    std::vector<PerShardCache> shard_cache;
  };

  static thread_local TLTmpSpace tmp_space;
};

template <typename F> auto Transaction::ScheduleSingleHopT(F&& f) -> decltype(f(this, nullptr)) {
  decltype(f(this, nullptr)) res;

  OpStatus status =
      ScheduleSingleHop([&res, f = std::forward<F>(f)](Transaction* t, EngineShard* shard) {
        res = f(t, shard);
        return res.status();
      });
  // A throwing callback leaves res unassigned; surface the hop status instead of a default value.
  if (status != OpStatus::OK)
    return status;
  return res;
}

OpResult<KeyIndex> DetermineKeys(const CommandId* cid, const facade::ParsedArgs& args);

// New transactions get txids above txid. Called after AOF replay, when no transaction runs, so
// replayed txids never repeat. Replay's own transactions also advance the sequence, so it never
// moves it backwards.
void AdvanceTxIdPast(TxId txid);

}  // namespace dfly
