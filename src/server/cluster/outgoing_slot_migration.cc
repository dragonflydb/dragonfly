// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/cluster/outgoing_slot_migration.h"

#include <absl/flags/flag.h>

#include <sstream>

#include "absl/cleanup/cleanup.h"
#include "base/logging.h"
#include "cluster_family.h"
#include "cluster_utility.h"
#include "facade/resp_parser.h"
#include "facade/socket_utils.h"
#include "server/db_slice.h"
#include "server/engine_shard_set.h"
#include "server/error.h"
#include "server/journal/journal.h"
#include "server/journal/streamer.h"
#include "server/main_service.h"
#include "server/namespaces.h"
#include "server/server_family.h"
#include "util/fibers/synchronization.h"

ABSL_FLAG(int, slot_migration_connection_timeout_ms, 2000,
          "Connection creating timeout for migration operations");
ABSL_FLAG(int, migration_finalization_timeout_ms, 30000,
          "Timeout for migration finalization operation");

using namespace std;
using namespace facade;
using namespace util;

namespace dfly::cluster {

namespace {

bool IsSimpleReply(const RESPObj& reply, string_view expected) {
  return (reply.GetType() == RESPObj::Type::REPLY_STATUS ||
          reply.GetType() == RESPObj::Type::STRING) &&
         reply.As<string_view>() == expected;
}

bool IsSimpleError(const RESPObj& reply, string_view expected) {
  return reply.GetType() == RESPObj::Type::ERROR && reply.As<string_view>() == expected;
}

string FormatReply(const RESPObj& reply) {
  ostringstream os;
  os << reply;
  return os.str();
}

}  // namespace

class OutgoingMigration::SliceSlotMigration : private ProtocolClient {
 public:
  SliceSlotMigration(DbSlice* slice, ServerContext server_context, SlotSet slots,
                     OutgoingMigration* om)
      : ProtocolClient(server_context), streamer_(slice, std::move(slots), &exec_st_) {
    journal::AcquireUser();
    // Flows only report errors; teardown is owned by the migration-level handler
    // (OutgoingMigration::OnAttemptError), which ResetError() joins at every attempt boundary.
    // A forwarder that fires late (after the boundary) injects an error into the new attempt
    // and costs one spurious retry - it cannot touch flows or migration state.
    exec_st_.SwitchErrorHandler([om](auto ge) { om->exec_st_.ReportError(std::move(ge)); });
  }

  ~SliceSlotMigration() {
    DCHECK(cancel_done_->IsCompleted());
    CloseSocket();
    // it should already be unregistered, this cancel was added to avoid race condition that we
    // possibly have.
    bool unregistered = streamer_.Cancel();
    LOG_IF(DFATAL, unregistered)
        << "Streamer was not unregistered properly. Check code for race conditions.";
    exec_st_.JoinErrorHandler();
  }

  // Send DFLYMIGRATE FLOW
  void PrepareFlow(const std::string& node_id) {
    uint32_t shard_id = EngineShard::tlocal()->shard_id();

    VLOG(1) << "Connecting to source node_id " << node_id << " shard_id " << shard_id;
    auto timeout = absl::GetFlag(FLAGS_slot_migration_connection_timeout_ms) * 1ms;
    if (auto ec = ConnectAndAuth(timeout, &exec_st_); ec) {
      LOG(WARNING) << "Couldn't connect to source node_id " << node_id << " shard_id " << shard_id
                   << ": " << ec.message() << ", socket state: " + SockInfo();
      exec_st_.ReportError(GenericError(ec, "Couldn't connect to source."));
      return;
    }

    ResetReplyParser();

    std::string cmd = absl::StrCat("DFLYMIGRATE FLOW ", node_id, " ", shard_id);
    VLOG(1) << "cmd: " << cmd;

    auto reply = SendCommandAndTakeReply(cmd);
    if (!reply) {
      exec_st_.ReportError(GenericError(reply.error(), cmd));
      return;
    }

    if (!IsSimpleReply(*reply, "OK")) {
      exec_st_.ReportError(absl::StrCat("Incorrect response for FLOW cmd: ", FormatReply(*reply)));
      return;
    }
  }

  // Register db_slice and journal change listeners
  void PrepareSync() {
    streamer_.Start(Sock());
  }

  // Run restore streamer
  void RunSync() {
    streamer_.Run();
  }

  void Cancel() {
    auto done = cancel_done_;
    if (cancel_started_) {
      done->Wait();
      return;
    }

    cancel_started_ = true;
    // Shutdown socket and allow IO loops to return.
    ShutdownSocket();
    streamer_.Cancel();
    journal::ReleaseUser();
    done->Dec();
  }

  void Finalize(long attempt) {
    streamer_.SendFinalize(attempt);
  }

  void AbortFinalize() {
    streamer_.AbortFinalize();
  }

  dfly::GenericError GetError() const {
    return exec_st_.GetError();
  }

  using ProtocolClient::CloseSocket;

 private:
  ExecutionState exec_st_;
  SlotMigrationStreamer streamer_;
  bool cancel_started_ = false;
  BlockingCounter cancel_done_{1};
};

OutgoingMigration::OutgoingMigration(MigrationInfo info, ClusterFamily* cf, ServerFamily* sf)
    : ProtocolClient(info.node_info.ip, info.node_info.port),
      migration_info_(std::move(info)),
      slot_migrations_(shard_set->size()),
      server_family_(sf),
      cf_(cf),
      paused_(migration_info_.paused),
      tx_(new Transaction{sf->service().FindCmd("DFLYCLUSTER")}) {
  tx_->InitByArgs(&namespaces->GetDefaultNamespace(), 0, {});
}

OutgoingMigration::~OutgoingMigration() {
  main_sync_fb_.JoinIfNeeded();

  exec_st_.JoinErrorHandler();
  // Destroy each flow in its dedicated thread, because we could be the last
  // owner of the db tables
  OnAllShards([](auto& migration) {
    if (migration) {
      migration->Cancel();
      migration.reset();
    }
  });

  CloseSocket();
}

bool OutgoingMigration::ChangeState(MigrationState new_state) {
  util::fb2::LockGuard lk(state_mu_);
  if (state_ == MigrationState::C_FINISHED) {
    return false;
  }

  state_ = new_state;
  return true;
}

void OutgoingMigration::OnAllShards(std::function<void(UniqueSliceSlotMigration&)> func) {
  shard_set->RunBlockingInParallel(
      [this, &func](auto* shard) { func(slot_migrations_[shard->shard_id()]); });
}

void OutgoingMigration::Finish(const GenericError& error) {
  // Only terminal transitions happen here: C_FINISHED, or C_FATAL for an OOM reported by the
  // incoming node. Retryable errors never reach Finish() - they are reported on exec_st_ and
  // handled by OnAttemptError().
  const auto next_state =
      error == errc::not_enough_memory ? MigrationState::C_FATAL : MigrationState::C_FINISHED;

  if (error) {
    LOG(WARNING) << "Finish outgoing migration for " << cf_->MyID() << ": "
                 << migration_info_.node_info.id << " with error: " << error.Format();
  } else {
    LOG(INFO) << "Finish outgoing migration for " << cf_->MyID() << ": "
              << migration_info_.node_info.id;
  }

  {
    util::fb2::LockGuard lk(state_mu_);
    if (state_ == MigrationState::C_FINISHED || state_ == MigrationState::C_FATAL) {
      return;  // Already finished, nothing else to do
    }
    state_ = next_state;
  }

  if (next_state == MigrationState::C_FATAL) {
    // Fatal state stops any further processing of migration so we need to update error here
    SetLastError(error);
  }

  // Tear down whatever flows exist. This may run concurrently with SyncFb building an attempt
  // and brush flows that are still setting up - that is intended: the whole migration is
  // terminating, the state write above latches ChangeState() so SyncFb cannot start another
  // attempt, and a flow cancelled during setup fails cleanly (ConnectAndAuth() reports a real
  // error on a cancelled context). Flows created after this cancel die unstarted: SyncFb's next
  // ChangeState() fails before PrepareFlow()/PrepareSync(), so nothing connects or registers,
  // and ~OutgoingMigration reaps the objects.
  OnAllShards([](auto& migration) {
    if (migration) {
      migration->Cancel();
    }
  });

  ShutdownSocket();
}

void OutgoingMigration::SetPaused(bool paused) {
  bool restart = false;
  {
    util::fb2::LockGuard lk(state_mu_);
    if (paused_ == paused) {
      return;
    }
    paused_ = paused;

    // Fail the attempt, so it's never finalized, even if the migration is resumed before SyncFb
    // notices the pause. OnAttemptError() tears it down.
    if (IsPausedLocked()) {
      exec_st_.ReportCancelError();
    }
    restart = !paused && std::exchange(sync_stopped_, false);
  }

  LOG(INFO) << (paused ? "Pausing" : "Resuming") << " outgoing migration for " << cf_->MyID()
            << ": " << migration_info_.node_info.id << " of slots "
            << migration_info_.slot_ranges.ToString();

  // SyncFb exited because of the pause. The new one re-arms exec_st_, so the error of the stopped
  // attempt isn't recorded.
  if (restart) {
    main_sync_fb_.JoinIfNeeded();
    main_sync_fb_ = fb2::Fiber("outgoing_migration", &OutgoingMigration::SyncFb, this);
  }
}

bool OutgoingMigration::IsPausedLocked() const {
  return paused_ && !finalize_unresolved_ && state_ != MigrationState::C_FINISHED &&
         state_ != MigrationState::C_FATAL;
}

bool OutgoingMigration::StopIfPaused() {
  {
    util::fb2::LockGuard lk(state_mu_);
    if (!IsPausedLocked()) {
      return false;
    }
    sync_stopped_ = true;
  }

  LOG(INFO) << "Outgoing migration for " << cf_->MyID() << ": " << migration_info_.node_info.id
            << " is paused";

  // Also cancel the flows created after OnAttemptError() ran, so no flow holds the journal or a
  // connection to the target while the migration is paused.
  OnAllShards([](auto& migration) {
    if (migration) {
      migration->Cancel();
    }
  });
  CloseSocket();
  return true;
}

bool OutgoingMigration::OnTargetUnfinished() {
  util::fb2::LockGuard lk(state_mu_);
  finalize_unresolved_ = false;
  if (!IsPausedLocked()) {
    return false;
  }
  exec_st_.ReportCancelError();
  return true;
}

void OutgoingMigration::OnAttemptError(const GenericError& error) {
  // An explicit cancellation stops a paused migration, it isn't a failure.
  LOG_IF(WARNING, !error.IsExplicitCancellation())
      << "Outgoing migration attempt error for " << cf_->MyID() << ": "
      << migration_info_.node_info.id << ": " << error.Format();

  {
    // Check-and-write in one critical section: never downgrade a terminal state. If Finish()
    // won the race, the migration is over and there is nothing to tear down that Finish()'s own
    // cancel does not already cover.
    util::fb2::LockGuard lk(state_mu_);
    if (state_ == MigrationState::C_FINISHED || state_ == MigrationState::C_FATAL) {
      return;
    }
    state_ = MigrationState::C_ERROR;
  }

  // Cancel this attempt's flows and shut down the control socket so SyncFb's blocking IO
  // returns and the retry loop can run. The slots are guaranteed to hold this attempt's flows:
  // ResetError() joins this handler before the next attempt replaces them.
  OnAllShards([](auto& migration) {
    if (migration) {
      migration->Cancel();
    }
  });

  ShutdownSocket();
}

MigrationState OutgoingMigration::GetState() const {
  util::fb2::LockGuard lk(state_mu_);
  return IsPausedLocked() ? MigrationState::C_PAUSED : state_;
}

void OutgoingMigration::SyncFb() {
  VLOG(1) << "Starting outgoing migration fiber for migration " << migration_info_.ToString();

  const absl::Time start_time = absl::Now();

  // Arm the attempt teardown handler. From here on, any error reported on exec_st_ - whether
  // forwarded by a flow or reported by this fiber's own IO failures - runs OnAttemptError()
  // exactly once per attempt; ResetError() joins it and re-arms at every attempt boundary.
  exec_st_.Reset([this](const GenericError& ge) { OnAttemptError(ge); });

  // we retry starting migration until "cancel" is happened
  while (GetState() != MigrationState::C_FINISHED) {
    if (StopIfPaused() || !ChangeState(MigrationState::C_CONNECTING)) {
      break;
    }

    if (exec_st_.IsError()) {
      ThisFiber::SleepFor(500ms);  // wait some time before next retry

      // The target stops the attempt if it gets the paused config first. If this node got it
      // meanwhile, the migration stops without recording the error.
      if (GetState() == MigrationState::C_PAUSED) {
        continue;
      }
      ResetError();
    }

    VLOG(1) << "Connecting to target node";
    auto timeout = absl::GetFlag(FLAGS_slot_migration_connection_timeout_ms) * 1ms;
    if (auto ec = ConnectAndAuth(timeout, &exec_st_); ec) {
      LOG(WARNING) << "Can't connect to target node " << server().Description()
                   << " for migration: " << ec.message() << ", socket state: " + SockInfo();
      exec_st_.ReportError(GenericError(ec, "Couldn't connect to source."));
      continue;
    }

    VLOG(1) << "Migration initiating";
    ResetReplyParser();
    auto cmd = absl::StrCat("DFLYMIGRATE INIT ", cf_->MyID(), " ", slot_migrations_.size());
    for (const auto& s : migration_info_.slot_ranges) {
      absl::StrAppend(&cmd, " ", s.start, " ", s.end);
    }

    auto reply = SendCommandAndTakeReply(cmd);
    if (!reply) {
      LOG(WARNING) << "Could not send INIT command to " << server().Description()
                   << " for migration: " << reply.error().message()
                   << ", socket state: " + SockInfo();
      exec_st_.ReportError(GenericError(reply.error(), "Could not send INIT command."));
      continue;
    }

    if (!IsSimpleReply(*reply, "OK")) {
      // Break outgoing migration if INIT from incoming node responded with OOM. Usually this will
      // happen on second iteration after first failed with OOM. Sending second INIT is required to
      // cleanup slots on incoming slot migration node.
      if (IsSimpleError(*reply, kIncomingMigrationOOM)) {
        Finish(GenericError{std::make_error_code(errc::not_enough_memory),
                            std::string(kIncomingMigrationOOM)});
        break;
      }
      // A paused migration refuses INIT on the target, so the target didn't finish it.
      if (IsSimpleError(*reply, kMigrationPaused) && OnTargetUnfinished()) {
        continue;
      }
      if (IsSimpleReply(*reply, kUnknownMigration)) {
        const absl::Duration passed = absl::Now() - start_time;
        // we provide 30 seconds to distribute the config to all nodes to avoid extra errors
        // reporting
        if (passed >= absl::Milliseconds(30000)) {
          exec_st_.ReportError(GenericError(string(kUnknownMigration)));
        } else {
          ThisFiber::SleepFor(500ms);  // to prevent too many attempts
        }
      } else {
        exec_st_.ReportError(GenericError(FormatReply(*reply)));
      }
      continue;
    }

    // The target has reset the migration, so it didn't finish it.
    if (OnTargetUnfinished()) {
      continue;
    }

    OnAllShards([this](auto& migration) {
      // A flow may still be registered if its teardown raced this retry loop (e.g. Finish()
      // terminating the migration concurrently). Cancel it here, sequenced before its
      // destruction on the same shard task, so we never destroy a streamer that is still
      // registered.
      if (migration) {
        migration->Cancel();
      }
      DbSlice& db_slice = namespaces->GetDefaultNamespace().GetCurrentDbSlice();
      migration = std::make_unique<SliceSlotMigration>(&db_slice, server(),
                                                       migration_info_.slot_ranges, this);
    });

    if (!ChangeState(MigrationState::C_SYNC)) {
      break;
    }

    OnAllShards([this](auto& migration) { migration->PrepareFlow(cf_->MyID()); });
    if (!exec_st_.IsRunning()) {
      continue;
    }

    // Global transactional cut for migration to register db_slice and journal
    // listeners
    {
      Transaction::Guard tg{tx_.get()};
      OnAllShards([](auto& migration) { migration->PrepareSync(); });
    }

    if (!exec_st_.IsRunning()) {
      continue;
    }

    OnAllShards([](auto& migration) { migration->RunSync(); });

    if (!exec_st_.IsRunning()) {
      continue;
    }

    long attempt = 0;
    // Attempts are spaced 500ms apart, so this is ~15s of failed finalize attempts.
    constexpr long kStalledFinalizeAttempts = 30;
    while (GetState() != MigrationState::C_FINISHED && !FinalizeMigration(++attempt)) {
      // Break loop and don't sleep in case of C_FATAL, or a reported error (e.g. OOM on ACK).
      if (GetState() == MigrationState::C_FATAL || !exec_st_.IsRunning()) {
        break;
      }
      if (attempt >= kStalledFinalizeAttempts) {
        auto err = absl::StrCat("Migration finalization stuck after ", attempt, " attempts for ",
                                cf_->MyID(), " : ", migration_info_.node_info.id);
        LOG_EVERY_T(ERROR, 1) << err;
        if (attempt == kStalledFinalizeAttempts) {
          SetLastError(std::move(err));
        }
      }
      // Process commands that were on pause and try again
      VLOG(1) << "Waiting for migration to finalize...";
      ThisFiber::SleepFor(500ms);
    }
    if (!exec_st_.IsRunning()) {
      continue;
    }
    break;
  }

  VLOG(1) << "Exiting outgoing migration fiber for migration " << migration_info_.ToString();
}

bool OutgoingMigration::FinalizeMigration(long attempt) {
  // if it's not the 1st attempt and flows are work correctly we try to
  // reconnect and ACK one more time
  LOG(INFO) << "Finalize migration for " << cf_->MyID() << " : " << migration_info_.node_info.id
            << " attempt " << attempt;
  if (attempt > 1) {
    if (!exec_st_.IsRunning()) {
      return true;
    }
    auto timeout = absl::GetFlag(FLAGS_slot_migration_connection_timeout_ms) * 1ms;
    if (auto ec = ConnectAndAuth(timeout, &exec_st_); ec) {
      LOG(WARNING) << "Couldn't connect to " << cf_->MyID() << " : " << migration_info_.node_info.id
                   << " attempt " << attempt << ": " << ec.message()
                   << ", socket state: " + SockInfo();
      return false;
    }
    ResetReplyParser();
  }

  // Migration finalization has to be done via client pause because writes need to
  // be blocked on coordinator level to avoid intializing transactions with stale cluster slot info
  // TODO implement blocking on migrated slots only
  bool is_block_active = true;
  auto is_pause_in_progress = [&is_block_active] { return is_block_active; };
  auto pause_fb_opt =
      dfly::Pause(server_family_->GetNonPriviligedListeners(), &namespaces->GetDefaultNamespace(),
                  nullptr, ClientPause::WRITE, is_pause_in_progress);

  if (!pause_fb_opt) {
    auto err = absl::StrCat("Migration finalization time out ", cf_->MyID(), " : ",
                            migration_info_.node_info.id, " attempt ", attempt);

    LOG(WARNING) << err;
    SetLastError(std::move(err));
    return false;
  }

  absl::Cleanup cleanup([&is_block_active, &pause_fb_opt]() {
    if (pause_fb_opt) {
      is_block_active = false;
      pause_fb_opt->JoinIfNeeded();
    }
  });

  {
    // The target may finish the migration once it reads FINALIZE, so from now on a pause takes
    // effect only after the target confirms that it didn't. A stopped attempt, e.g. a paused one,
    // mustn't finalize its cancelled flows.
    util::fb2::LockGuard lk(state_mu_);
    if (IsPausedLocked() || !exec_st_.IsRunning()) {
      return false;
    }
    finalize_unresolved_ = true;
  }

  LOG(INFO) << "FINALIZE flows for " << cf_->MyID() << " : " << migration_info_.node_info.id;
  OnAllShards([attempt](auto& migration) { migration->Finalize(attempt); });

  // Unless the target acknowledged this attempt, resume streaming before writes are unpaused.
  bool acked = false;
  absl::Cleanup abort_finalize([this, &acked] {
    if (!acked)
      OnAllShards([](auto& migration) { migration->AbortFinalize(); });
  });

  auto cmd = absl::StrCat("DFLYMIGRATE ACK ", cf_->MyID(), " ", attempt);
  VLOG(1) << "send " << cmd;

  if (auto err = SendCommand(cmd); err) {
    LOG(WARNING) << "Error during sending DFLYMIGRATE ACK to " << server().Description() << ": "
                 << err.message() << ", socket state: " + SockInfo();
    return false;
  }

  const absl::Time start = absl::Now();
  const int64_t ack_timeout_ms = absl::GetFlag(FLAGS_migration_finalization_timeout_ms);
  while (true) {
    const absl::Time now = absl::Now();
    const int64_t passed_ms = absl::ToInt64Milliseconds(now - start);
    if (passed_ms >= ack_timeout_ms) {
      LOG(WARNING) << "Timeout fot ACK " << cf_->MyID() << " : " << migration_info_.node_info.id
                   << " attempt " << attempt;
      return false;
    }

    auto reply = TakeRespReply(ack_timeout_ms - passed_ms);
    if (!reply) {
      LOG(WARNING) << "Error reading response to ACK command from " << server().Description()
                   << ": " << reply.error() << ", socket state: " + SockInfo();
      return false;
    }

    // OOM might reach the target node from a flow or from the ack here. Both should report
    // an error to the context such that the next iteration of the control loop deletes the slots
    // on the target before it finishes.
    if (IsSimpleError(*reply, kIncomingMigrationOOM)) {
      exec_st_.ReportError(GenericError(std::make_error_code(errc::not_enough_memory),
                                        std::string(kIncomingMigrationOOM)));
      return false;
    }

    // The target refused to finish the paused migration.
    if (IsSimpleError(*reply, kMigrationPaused)) {
      if (!OnTargetUnfinished()) {
        exec_st_.ReportError(GenericError(std::string(kMigrationPaused)));
      }
      return false;
    }

    auto ack_attempt = reply->As<int64_t>();
    if (!ack_attempt) {
      LOG(WARNING) << "Incorrect response type for " << cf_->MyID() << " : "
                   << migration_info_.node_info.id << " attempt " << attempt
                   << " type: " << static_cast<int>(reply->GetType()) << " msg: " << *reply;
      return false;
    }

    if (*ack_attempt == attempt) {
      acked = true;
      break;
    } else {
      LOG(WARNING) << "Incorrect attempt payload " << cf_->MyID() << " : "
                   << migration_info_.node_info.id << ", sent " << attempt << " received "
                   << *ack_attempt;
    }
  }

  if (!exec_st_.GetError()) {
    Finish();
    keys_number_ = cluster::GetKeyCount(migration_info_.slot_ranges);
    cf_->ApplyMigrationSlotRangeToConfig(migration_info_.node_info.id, migration_info_.slot_ranges,
                                         false);
  }
  return true;
}

void OutgoingMigration::Start() {
  VLOG(1) << "Resolving host DNS for outgoing migration";
  if (error_code ec = ResolveHostDns(); ec) {
    LOG(WARNING) << "Could not resolve host DNS for outgoing migration to "
                 << server().Description() << ": " << ec.message();
    exec_st_.ReportError(GenericError(ec, "Could not resolve host dns."));
    return;
  }

  main_sync_fb_ = fb2::Fiber("outgoing_migration", &OutgoingMigration::SyncFb, this);
}

size_t OutgoingMigration::GetKeyCount() const {
  util::fb2::LockGuard lk(state_mu_);
  if (state_ == MigrationState::C_FINISHED) {
    return keys_number_;
  }
  return cluster::GetKeyCount(migration_info_.slot_ranges);
}
}  // namespace dfly::cluster
