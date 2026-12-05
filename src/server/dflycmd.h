// Copyright 2023, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <absl/container/btree_map.h>

#include <algorithm>
#include <atomic>
#include <memory>
#include <set>

#include "facade/cmd_arg_parser.h"
#include "server/conn_context.h"
#include "server/execution_state.h"
#include "server/synchronization.h"
#include "util/fibers/synchronization.h"

namespace facade {
class RedisReplyBuilder;
}  // namespace facade

namespace util {
class ListenerInterface;
}  // namespace util

namespace dfly {

class EngineShard;
class EngineShardSet;
class ServerFamily;
class RdbSaver;
class ReplicaStreamer;
struct ReplicaRoleInfo;
struct ReplicationMemoryStats;

// Stores information related to a single flow.
struct FlowInfo {
  FlowInfo();
  ~FlowInfo();

  // Shutdown associated socket if its still open.
  void TryShutdownSocket();

  facade::Connection* conn = nullptr;

  // Owned by the shard that this flow corresponds to; only that shard's proactor
  // ever reads or writes these pointers, so no synchronization is needed.
  std::unique_ptr<RdbSaver> saver;            // Saver for full sync phase.
  std::unique_ptr<ReplicaStreamer> streamer;  // Streamer for stable sync phase
  std::string eof_token;

  std::optional<LSN> start_partial_sync_at;
  // Written by REPLCONF ACK on the owner-shard proactor; all readers also run there.
  uint64_t last_acked_lsn = 0;

  bool journal_held = false;

  std::function<void()> cleanup;  // Optional cleanup for cancellation.
};

// DflyCmd is responsible for managing replication. A master instance can be connected
// to many replica instances, what is more, each of them can open multiple connections.
// This is why its important to understand replica lifecycle management before making
// any crucial changes.
//
// A ReplicaInfo instance is responsible for managing a replica's state and is accessible by its
// sync_id. Each per-thread connection is called a Flow and is represented by the FlowInfo
// instance, accessible by its index.
//
// An important aspect is synchronization and efficient locking. Three patterns are used:
//  1. Global locking.
//    Member  mutex `mu_` is used for synchronizing operations connected with internal data
//    structures.
//  2. Per-replica locking
//    ReplicaInfo contains a separate mutex that is used for replica-only routines. It is held
//    during state transitions (start full sync, start stable state sync), cancellation and member
//    access.
//  3. Lock-free snapshot.
//    A copy of `replica_infos_` is published to a thread-local on every proactor via
//    `UpdateReplicaInfoCacheLocked()` when replicas are added or removed.
//    Readers (INFO REPLICATION, metrics) load this snapshot and access ReplicaInfo state via
//    its atomic getters (GetReplicaState, etc.) without taking any lock.
//
// Upon first connection from the replica, a new ReplicaInfo is created.
// It transitions through the following phases:
//  1. Preparation
//    During this start phase the "flows" are set up - one connection for every master thread. Those
//    connections registered by the FLOW command sent from each newly opened connection.
//  2. Full sync
//    This phase is initiated by the SYNC command. It makes sure all flows are connected and the
//    replica is in a valid state.
//  3. Stable state sync
//    After the replica has received confirmation, that each flow is ready to transition, it sends a
//    STARTSTABLE command. This transitions the replica into streaming journal changes.
//  4. Cancellation
//    This can happed due to an error at any phase or through a normal abort. For properly releasing
//    resources we need to run a multi-step cancellation procedure:
//    1. Transition state
//      We obtain the ReplicaInfo lock, transition into the cancelled state and cancel the context.
//    2. Joining tasks
//      Running tasks will stop on receiving the cancellation flag. Each FlowInfo has also an
//      optional cleanup handler, that is invoked after cancelling. This should allow recovering
//      from any state. The flows task will be awaited and joined if present.
//    3. Unlocking the mutex
//      Now that all tasks have finished and all cleanup handlers have run, we can safely release
//      the per-replica mutex, so that all OnClose handlers will unblock and  internal resources
//      will be released by dragonfly. Then the ReplicaInfo is removed from the global map.
//
//
class DflyCmd {
 public:
  // See class comments for state descriptions.
  enum class SyncState { PREPARATION, FULL_SYNC, STABLE_SYNC, CANCELLED };

  // Why a replica session was torn down, derived from the error it stored. Exported as the
  // `reason` label of replica_disconnects_total.
  enum class DisconnectReason : uint8_t {
    kClosed = 0,  // the replica connection went away: orderly stop, crash or reset
    kError,       // a replication stream error was reported, e.g. a failed socket write
    kTimeout      // the master gave up on writes that did not progress
  };

  // Replica sessions torn down so far, counted by reason. Note that sessions the master
  // itself drops (CancelReplicas on shutdown or REPLICAOF) are not counted at all.
  struct DisconnectStats {
    uint32_t closed = 0;
    uint32_t error = 0;
    uint32_t timeout = 0;
  };

  // Stores information related to a single replica.
  class ABSL_LOCKABLE ReplicaInfo {
   public:
    ReplicaInfo(unsigned flow_count, std::string address, uint32_t listening_port,
                ExecutionState::ErrHandler err_handler)
        : replica_state_{SyncState::PREPARATION},
          exec_st_{std::move(err_handler)},
          address_{std::move(address)},
          listening_port_(listening_port),
          flows_{flow_count} {
    }

    // Immutable after construction; safe to read without locking.
    const std::string& GetAddress() const {
      return address_;
    }
    uint32_t GetListeningPort() const {
      return listening_port_;
    }

    // Returns the replica ID, or an empty view if SetId has not been called.
    // Thread-safe: id is written at most once via SetId, with release/acquire
    // ordering enforced by id_set_.
    std::string_view GetId() const {
      if (id_set_.load(std::memory_order_acquire)) {
        return id_;
      }
      return {};
    }
    // Sets the replica ID. Expected to be called at most once per ReplicaInfo
    // lifetime (from the REPLCONF CLIENT-ID handler on the owner thread).
    void SetId(std::string_view id) {
      DCHECK(!id_set_.load(std::memory_order_relaxed)) << "SetId called more than once";
      id_.assign(id);
      id_set_.store(true, std::memory_order_release);
    }

    // Atomic to allow cross-thread access: SetDflyClientVersion writes under DflyCmd::mu_,
    // while Flow() reads under the per-replica mutex. Relaxed ordering: version is
    // independent of other state.
    DflyVersion GetVersion() const {
      return version_.load(std::memory_order_relaxed);
    }
    void SetVersion(DflyVersion v) {
      version_.store(v, std::memory_order_relaxed);
    }

    // State machine field. Setter must hold GetMutex() exclusively — the value is
    // only written under the lock so transitions remain serialized. Readers do not
    // need any lock; the atomic load lets INFO/metrics observe state lock-free.
    SyncState GetReplicaState() const {
      return replica_state_.load(std::memory_order_relaxed);
    }
    void SetReplicaState(SyncState s) {
      replica_state_.store(s, std::memory_order_relaxed);
    }

    // Per-shard fibers receive &GetExecState() and pass it into StartFullSyncInThread
    // and friends. ExecutionState has its own internal synchronization.
    ExecutionState& GetExecState() {
      return exec_st_;
    }
    const ExecutionState& GetExecState() const {
      return exec_st_;
    }

    // Per-shard flow access; idx is the master shard index. The flows_ vector
    // is sized once at construction so addresses are stable for the ReplicaInfo's
    // lifetime. Default contract: caller must hold GetMutex(). Exception: the
    // saver/streamer/last_acked_lsn fields are touched only by the owner-shard
    // proactor (idx == that proactor's shard_id) and may be accessed lock-free
    // from that proactor — see the FlowInfo field comments.
    FlowInfo& GetFlow(size_t idx) {
      return flows_[idx];
    }
    const FlowInfo& GetFlow(size_t idx) const {
      return flows_[idx];
    }
    size_t GetFlowCount() const {
      return flows_.size();
    }

    // Returns true if every flow has a live connection. Caller must hold a lock.
    bool AllFlowsConnected() const {
      return std::ranges::all_of(flows_, [](const FlowInfo& flow) { return flow.conn != nullptr; });
    }

    // Returns true if every flow negotiated a partial sync. Caller must hold a lock.
    bool AllFlowsPartial() const {
      return std::ranges::all_of(
          flows_, [](const FlowInfo& flow) { return flow.start_partial_sync_at.has_value(); });
    }

    // Returns the per-replica mutex. Callers acquire it via util::fb2::LockGuard
    // (exclusive), dfly::SharedLock (shared), or std::shared_lock(..., std::try_to_lock)
    // (try-shared). Returned by reference rather than a factory-returned scoped lock
    // because clang's -Wthread-safety-analysis cannot track ownership transfer
    // through a factory function's return value.
    util::fb2::SharedMutex& GetMutex() {
      return shared_mu_;
    }

    // Transition into cancelled state, run cleanup.
    void Cancel();

   private:
    // Transitions still serialized under shared_mu_; atomic so readers can load lock-free.
    std::atomic<SyncState> replica_state_;
    ExecutionState exec_st_;

    std::string id_;
    // Publication guard for id_: SetId writes id_ then sets this flag with
    // release; id() acquires this flag and reads id_ on true.
    std::atomic<bool> id_set_{false};
    std::string address_;
    uint32_t listening_port_;

    // We expect to update version_ during handshaking, for now we set it to
    // the oldest version to be safe.
    std::atomic<DflyVersion> version_{DflyVersion::VER1};

    std::vector<FlowInfo> flows_;

    util::fb2::SharedMutex shared_mu_;
  };

 public:
  DflyCmd(ServerFamily* server_family);

  void Run(facade::CmdArgParser parser, CommandContext* cmd_cntx);

  void OnClose(unsigned sync_id);

  // Stop all background processes so we can exit in orderly manner.
  void CancelReplicas() ABSL_LOCKS_EXCLUDED(mu_);

  // Forces all replicas of this node to perform a full sync by breaking the replication connection
  // with a cancellation error (CancelReplicas) and resetting the journal
  void ForceReplicasToFullSync() ABSL_LOCKS_EXCLUDED(mu_);

  // Return true if no replicas are registered or if all replicas reached stable sync
  // Used in debug populate to DCHECK insocsistent flows that violate transaction gurantees
  bool AreAllReplicasInStableSync() const ABSL_LOCKS_EXCLUDED(mu_);

  // Create new sync session. Returns (session_id, number of flows)
  std::pair<uint32_t, unsigned> CreateSyncSession(ConnectionState* state) ABSL_LOCKS_EXCLUDED(mu_);

  // Master side access method to replication info of that connection.
  std::shared_ptr<ReplicaInfo> GetReplicaInfoFromConnection(ConnectionState* state);

  // Master-side command. Provides Replica info.
  std::vector<ReplicaRoleInfo> GetReplicasRoleInfo() const ABSL_LOCKS_EXCLUDED(mu_);

  // Oldest version among connected replicas and slot migration targets, or CURRENT_VER if none.
  // Reads the caches without locking.
  static DflyVersion GetMinReplicaVersion() {
    return std::min(min_replica_version_.load(std::memory_order_relaxed),
                    min_migration_version_.load(std::memory_order_relaxed));
  }

  // A slot migration target replays this node's journal, so its version limits journal formats.
  static void AddMigrationTarget(DflyVersion version);
  static void RemoveMigrationTarget(DflyVersion version);

  // Must be called on the given shard's thread (e.g. from the GetMetrics
  // fan-out). Lock-free: reads thread-local replica infos.
  static ReplicationMemoryStats GetReplicationMemoryStats(EngineShard* shard);

  // Returns the disconnect counters. Lock-free and safe to call from any thread.
  DisconnectStats GetDisconnectStats() const;

  // Returns a snapshot of currently tracked replicas (shared ownership).
  std::vector<std::shared_ptr<ReplicaInfo>> GetReplicaInfoSnapshot() const ABSL_LOCKS_EXCLUDED(mu_);

  // Sets metadata.
  void SetDflyClientVersion(ConnectionState* state, DflyVersion version) ABSL_LOCKS_EXCLUDED(mu_);

  // Tries to break those flows that stuck on socket write for too long time.
  void BreakStalledFlowsInShard() ABSL_NO_THREAD_SAFETY_ANALYSIS;

  using ReplicaInfoMap = absl::btree_map<uint32_t, std::shared_ptr<ReplicaInfo>>;

 private:
  // JOURNAL [START/STOP]
  // Start or stop journaling.
  // void Journal(CmdArgList args, ConnectionContext* cntx);

  // THREAD [to_thread]
  // Return connection thread index or migrate to another thread.
  void Thread(facade::CmdArgParser parser, CommandContext* cmd_cntx);

  // FLOW <masterid> <syncid> <flowid> [<seqid> OR <last_master_id> <lsn-vec>]
  // Register connection as flow for sync session and determine sync type (possibly partial).
  // For <seqid> - this is the last LSN processed when replication broke with the same node
  // For <last_master_id> <lsn-vec> - replicas last replication info, determine if partial sync
  // is possible (node promotion (master-replica swap), cascaded replication omitting a node).
  // Replies with sync type (partial/full) and eof token
  void Flow(facade::CmdArgParser parser, CommandContext* cmd_cntx);

  // SYNC <syncid>
  // Initiate full sync.
  void Sync(facade::CmdArgParser parser, CommandContext* cmd_cntx);

  // STARTSTABLE <syncid>
  // Switch to stable state replication.
  void StartStable(facade::CmdArgParser parser, CommandContext* cmd_cntx);
  // TAKEOVER <syncid>
  // Shut this master down atomically with replica promotion.
  void TakeOver(facade::CmdArgParser parser, CommandContext* cmd_cntx);

  // EXPIRE
  // Check all keys for expiry.
  void Expire(facade::CmdArgParser parser, CommandContext* cmd_cntx);

  // REPLICAOFFSET
  // Return journal records num sent for each flow of replication.
  void ReplicaOffset(facade::CmdArgParser parser, CommandContext* cmd_cntx);

  void Load(facade::CmdArgParser parser, CommandContext* cmd_cntx);

  // Start full sync in thread. Start FullSyncFb. Called for each flow.
  facade::OpStatus StartFullSyncInThread(DflyVersion version, FlowInfo* flow, ExecutionState* cntx,
                                         EngineShard* shard);

  // Stop full sync in thread. Run state switch cleanup.
  facade::OpStatus StopFullSyncInThread(FlowInfo* flow, ExecutionState* cntx, EngineShard* shard);

  // Start stable sync in thread. Called for each flow.
  void StartStableSyncInThread(FlowInfo* flow, ExecutionState* cntx, EngineShard* shard);

  // Get ReplicaInfo by sync_id.
  std::shared_ptr<ReplicaInfo> GetReplicaInfo(uint32_t sync_id) ABSL_LOCKS_EXCLUDED(mu_);

  // Find sync info by id or send error reply.
  std::pair<uint32_t, std::shared_ptr<ReplicaInfo>> GetReplicaInfoOrReply(std::string_view id,
                                                                          CommandContext* cmd_cntx)
      ABSL_LOCKS_EXCLUDED(mu_);

  // Check replica is in expected state and flows are set-up correctly.
  bool CheckReplicaStateOrReply(const ReplicaInfo& ri, SyncState expected,
                                CommandContext* cmd_cntx);

  // Main entrypoint for stopping replication.
  void StopReplication(uint32_t sync_id) ABSL_LOCKS_EXCLUDED(mu_);

  // Counts a replica session that was just removed from replica_infos_.
  void RecordDisconnectLocked(const ReplicaInfo& replica) ABSL_EXCLUSIVE_LOCKS_REQUIRED(mu_);

  // Checks if LSN exists in the partial sync buffer. If not, also LOG that we can't
  // partial sync.
  bool IsLSNInPartialSyncBuffer(LSN lsn) const;

  // Return a map between replication ID to lag. lag is defined as the maximum of difference
  // between the master's LSN and the last acknowledged LSN in over all shards.
  std::map<uint32_t, LSN> ReplicationLags(const ReplicaInfoMap& replicas_local_cache) const;

  // Recomputes the minimum version when replicas or their versions change.
  void UpdateMinReplicaVersionLocked() ABSL_EXCLUSIVE_LOCKS_REQUIRED(mu_);

  // Updates the minimum version and publishes a fresh replica_infos_ snapshot to every proactor.
  // Caller must hold mu_. Readers (INFO/metrics) load this view lock-free.
  void UpdateReplicaInfoCacheLocked() ABSL_EXCLUSIVE_LOCKS_REQUIRED(mu_);

  ServerFamily* sf_;  // Not owned
  uint32_t next_sync_id_ = 1;

  ReplicaInfoMap replica_infos_ ABSL_GUARDED_BY(mu_);

  // Indexed by DisconnectReason. Incremented under mu_, but read lock-free so that a scrape is
  // not blocked when mu_ is held for long, e.g. behind a stalled STARTSTABLE.
  std::atomic<uint32_t> disconnect_counts_[3] = {};

  // Writes are serialized by mu_. Readers only need the version, so relaxed ordering suffices.
  static std::atomic<DflyVersion> min_replica_version_;

  static util::fb2::Mutex migration_targets_mu_;
  static std::multiset<DflyVersion> migration_targets_ ABSL_GUARDED_BY(migration_targets_mu_);
  static std::atomic<DflyVersion> min_migration_version_;

  mutable util::fb2::Mutex mu_;  // Guard global operations. See header top for locking levels.
};

std::string_view SyncStateName(DflyCmd::SyncState sync_state);

}  // namespace dfly
