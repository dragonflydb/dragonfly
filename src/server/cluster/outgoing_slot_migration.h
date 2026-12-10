// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//
#pragma once

#include <atomic>

#include "server/cluster/cluster_defs.h"
#include "server/execution_state.h"
#include "server/protocol_client.h"
#include "server/transaction.h"

namespace dfly {

class ServerFamily;

}  // namespace dfly
namespace dfly::cluster {
class ClusterFamily;

// Whole outgoing slots migration manager
class OutgoingMigration : private ProtocolClient {
 public:
  OutgoingMigration(MigrationInfo info, ClusterFamily* cf, ServerFamily* sf);
  ~OutgoingMigration();

  // start migration process, sends INIT command to the target node
  void Start();

  // Terminal transition: marks the migration FINISHED (or FATAL for an OOM error) and tears down
  // the current flows. Used by the success path, incoming-OOM handling and external cancellation
  // (config update). Can be called from any thread, but only after Start(). Error-driven teardown
  // with retry is not done here - it is owned by OnAttemptError(), the exec_st_ error handler.
  void Finish(const GenericError& error = {}) ABSL_LOCKS_EXCLUDED(state_mu_);

  // Applies the "paused" flag of the cluster config. Pausing stops an unfinished migration, as
  // FATAL does, keeping the slots on this node. Once FINALIZE was sent the target may have
  // finished, so the migration keeps finalizing until the target confirms either outcome.
  // Unpausing restarts the migration from the beginning.
  void SetPaused(bool paused) ABSL_LOCKS_EXCLUDED(state_mu_);

  // Returns C_PAUSED while the migration is paused.
  MigrationState GetState() const ABSL_LOCKS_EXCLUDED(state_mu_);

  const std::string& GetHostIp() const {
    return server().host;
  };

  uint16_t GetPort() const {
    return server().port;
  };

  const SlotRanges& GetSlots() const {
    return migration_info_.slot_ranges;
  }

  const MigrationInfo GetMigrationInfo() const {
    return migration_info_;
  }

  void ResetError() {
    if (exec_st_.IsError()) {
      // An explicit cancellation stops an attempt of a paused migration, so it isn't an error.
      if (GenericError err = exec_st_.GetError(); !err.IsExplicitCancellation()) {
        SetLastError(std::move(err));
      }

      // Attempt boundary barrier: Reset() joins the in-flight OnAttemptError() handler before
      // returning, so no teardown from the previous attempt is still running when SyncFb builds
      // the next one, and re-arms the handler for the new attempt.
      exec_st_.Reset([this](const GenericError& ge) { OnAttemptError(ge); });
    }
  }

  void SetLastError(dfly::GenericError err) ABSL_LOCKS_EXCLUDED(error_mu_) {
    if (!err)
      return;
    errors_count_.fetch_add(1, std::memory_order_relaxed);
    util::fb2::LockGuard lk(error_mu_);
    last_error_ = std::move(err);
  }

  std::string GetErrorStr() const ABSL_LOCKS_EXCLUDED(error_mu_) {
    util::fb2::LockGuard lk(error_mu_);
    return last_error_.Format();
  }

  size_t GetErrorsCount() const {
    return errors_count_.load(std::memory_order_relaxed);
  }

  size_t GetKeyCount() const ABSL_LOCKS_EXCLUDED(state_mu_);

 private:
  MigrationState GetStateImpl() const;

  // SliceSlotMigration manages state and data transferring for the corresponding shard
  class SliceSlotMigration;

  using UniqueSliceSlotMigration = std::unique_ptr<SliceSlotMigration>;

  void SyncFb();
  // return true if migration is finalized even with C_ERROR state
  bool FinalizeMigration(long attempt);

  // Error handler of exec_st_: tears down the failed attempt's flows and moves the state to
  // C_ERROR so SyncFb retries. Runs as the handler fiber - at most one is in flight, and
  // ResetError() joins it at the attempt boundary, so it can never overlap the construction of
  // the next attempt.
  void OnAttemptError(const GenericError& error) ABSL_LOCKS_EXCLUDED(state_mu_);

  bool ChangeState(MigrationState new_state) ABSL_LOCKS_EXCLUDED(state_mu_);

  // True if the migration is paused and the target can't finish it.
  bool IsPausedLocked() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(state_mu_);

  // If the migration is paused, tears down the stopped attempt and returns true, so SyncFb exits.
  // Only SetPaused(false) restarts it.
  bool StopIfPaused() ABSL_LOCKS_EXCLUDED(state_mu_);

  // Called when the target confirms that it didn't finish the migration. If the migration is
  // paused, stops the attempt and returns true.
  bool OnTargetUnfinished() ABSL_LOCKS_EXCLUDED(state_mu_);

  void OnAllShards(std::function<void(UniqueSliceSlotMigration&)>);

  ExecutionState exec_st_;

  MigrationInfo migration_info_;
  std::vector<std::unique_ptr<SliceSlotMigration>> slot_migrations_;
  ServerFamily* server_family_;
  ClusterFamily* cf_;
  mutable util::fb2::Mutex error_mu_;
  dfly::GenericError last_error_ ABSL_GUARDED_BY(error_mu_);
  std::atomic<size_t> errors_count_ = 0;

  util::fb2::Fiber main_sync_fb_;

  mutable util::fb2::Mutex state_mu_;
  MigrationState state_ ABSL_GUARDED_BY(state_mu_) = MigrationState::C_CONNECTING;
  bool paused_ ABSL_GUARDED_BY(state_mu_);  // initialized from migration_info_

  // Set when FINALIZE is sent and cleared when the target confirms that it didn't finish the
  // migration. While it's set the target may own the slots, so pausing can't keep them here.
  bool finalize_unresolved_ ABSL_GUARDED_BY(state_mu_) = false;

  // Set when SyncFb exits because the migration is paused, so unpausing restarts it.
  bool sync_stopped_ ABSL_GUARDED_BY(state_mu_) = false;

  boost::intrusive_ptr<Transaction> tx_;

  // when migration is finished we need to store number of migrated keys
  // because new request can add or remove keys and we get incorrect statistic
  size_t keys_number_ = 0;
};

}  // namespace dfly::cluster
