// Copyright 2023, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//
#pragma once

#include <absl/functional/function_ref.h>

#include "helio/util/fiber_socket_base.h"
#include "server/cluster/cluster_defs.h"
#include "server/execution_state.h"

namespace dfly {
class Service;
}

namespace dfly::cluster {
class ClusterShardMigration;

// The main entity on the target side that manage slots migration process
// Manage connections between the target and source node,
// manage migration process state and data
class IncomingSlotMigration {
 public:
  IncomingSlotMigration(std::string source_id, Service* se, SlotRanges slots, bool paused);
  ~IncomingSlotMigration();

  // Keep this attempt alive while FLOW switches threads or ACK waits for the LSN.
  [[nodiscard]] bool TryAddReader() ABSL_LOCKS_EXCLUDED(state_mu_);
  void RemoveReader() {
    readers_.Dec();
  }

  // process data from FDLYMIGRATE FLOW cmd
  // executes until Stop called or connection closed
  void StartFlow(uint32_t shard, util::FiberSocketBase* source) ABSL_LOCKS_EXCLUDED(state_mu_);

  // Waits until all flows got FIN opcode.
  // returns true if we joined false if timeout is readed
  // After Join we still can get data due to error situation
  [[nodiscard]] bool Join(long attempt) ABSL_LOCKS_EXCLUDED(state_mu_);

  // Removing a job also rejects INITs that already looked it up.
  void Stop() ABSL_LOCKS_EXCLUDED(state_mu_);

  // If true, call FinishPause outside the cluster locks to stop the readers.
  [[nodiscard]] bool SetPaused(bool paused) ABSL_LOCKS_EXCLUDED(state_mu_);
  void FinishPause() ABSL_LOCKS_EXCLUDED(state_mu_);

  // A retry drains readers before flushing the partial copy.
  [[nodiscard]] MigrationState Init(uint32_t shards_num, absl::FunctionRef<void()> flush)
      ABSL_LOCKS_EXCLUDED(state_mu_);

  MigrationState GetState() const ABSL_LOCKS_EXCLUDED(state_mu_) {
    util::fb2::LockGuard lk(state_mu_);
    return state_;
  }

  const SlotRanges& GetSlots() const {
    return slots_;
  }

  const std::string& GetSourceID() const {
    return source_id_;
  }

  size_t ShardNum() const {
    return shard_flows_.size();
  }

  // Switch to  FATAL state and store error message
  void ReportFatalError(dfly::GenericError err) ABSL_LOCKS_EXCLUDED(state_mu_) {
    errors_count_.fetch_add(1, std::memory_order_relaxed);
    util::fb2::LockGuard lk_state(state_mu_);
    state_ = MigrationState::C_FATAL;
    last_error_ = std::move(err);
  }

  void ReportError(dfly::GenericError err) ABSL_LOCKS_EXCLUDED(state_mu_) {
    errors_count_.fetch_add(1, std::memory_order_relaxed);
    util::fb2::LockGuard lk(state_mu_);
    if (state_ != MigrationState::C_FATAL)
      last_error_ = std::move(err);
  }

  std::string GetErrorStr() const ABSL_LOCKS_EXCLUDED(state_mu_) {
    util::fb2::LockGuard lk(state_mu_);
    return last_error_.Format();
  }

  size_t GetErrorsCount() const {
    return errors_count_.load(std::memory_order_relaxed);
  }

  size_t GetKeyCount() const ABSL_LOCKS_EXCLUDED(state_mu_);

  void Pause(bool pause) ABSL_LOCKS_EXCLUDED(state_mu_);

 private:
  void CancelFlows();
  void Drain() ABSL_LOCKS_EXCLUDED(state_mu_);
  MigrationState InitLocked(uint32_t shards_num) ABSL_EXCLUSIVE_LOCKS_REQUIRED(state_mu_);

  std::string source_id_;
  Service& service_;
  std::vector<std::unique_ptr<ClusterShardMigration>> shard_flows_;
  SlotRanges slots_;
  ExecutionState cntx_;

  dfly::GenericError last_error_ ABSL_GUARDED_BY(state_mu_);
  std::atomic<size_t> errors_count_ = 0;

  mutable util::fb2::Mutex state_mu_;
  MigrationState state_ ABSL_GUARDED_BY(state_mu_) = MigrationState::C_CONNECTING;

  // when migration is finished we need to store number of migrated keys
  // because new request can add or remove keys and we get incorrect statistic
  size_t keys_number_ ABSL_GUARDED_BY(state_mu_) = 0;

  util::fb2::BlockingCounter bc_;
  util::fb2::EmbeddedBlockingCounter readers_;

  // A retry cannot reuse shard_flows_ until earlier pauses or retries have drained it.
  util::fb2::EmbeddedBlockingCounter draining_;
  bool removed_ ABSL_GUARDED_BY(state_mu_) = false;
};

}  // namespace dfly::cluster
