// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/journal/aof_streamer.h"

#include <absl/flags/flag.h>

#include "base/cycle_clock.h"
#include "base/logging.h"
#include "facade/facade_types.h"
#include "server/error.h"
#include "server/journal/journal.h"
#include "strings/human_readable.h"

using facade::operator""_MB;

// TODO: figure out a good default value.
ABSL_FLAG(strings::MemoryBytesFlag, aof_max_buffered_bytes, 64_MB,
          "Per shard: unwritten AOF bytes above which the shard blocks until writes complete");

namespace dfly {

using namespace std;

namespace {

// Streamers whose log failed, see AofLogFailed().
atomic_uint32_t failed_streamers{0};

}  // namespace

bool AofLogFailed() {
  return failed_streamers.load(memory_order_relaxed) > 0;
}

AofStreamer::AofStreamer(string dir, uint32_t shard_id, uint32_t shard_count)
    : dir_(std::move(dir)),
      shard_id_(shard_id),
      shard_count_(shard_count),
      max_buffered_bytes_(absl::GetFlag(FLAGS_aof_max_buffered_bytes)) {
}

error_code AofStreamer::Start(uint64_t seq, uint64_t next_lsn, size_t log_size) {
  active_ = make_shared<AofSegmentWriter>(dir_, shard_id_, shard_count_);
  RETURN_ON_ERR(active_->Open(seq));
  active_->StartPeriodicSync();
  seq_ = seq;

  // Replay repaired and fdatasynced the log before it.
  prev_durable_lsn_ = next_lsn - 1;
  prev_log_size_ = log_size;

  // A standalone node has no journal otherwise. Registering also holds a journal user.
  journal::StartInThreadAtLsn(next_lsn);
  consumer_id_ = journal::RegisterConsumer(this);
  PrepareSpare(seq + 1);
  return {};
}

error_code AofStreamer::Shutdown() {
  journal::UnregisterConsumer(consumer_id_);

  // Also shuts down the writer a rotation left, if the fiber did not finish it yet.
  spare_fb_.JoinIfNeeded();
  error_code ec = active_->Shutdown();

  // The unused spare would only add an empty segment to the log.
  if (spare_ready_) {
    error_code discard_ec = standby_->Discard();
    LOG_IF(WARNING, discard_ec) << "Failed to remove the AOF spare: " << discard_ec.message();
  }

  // The shard stops logging anyway.
  if (counted_failed_)
    failed_streamers.fetch_sub(1, memory_order_relaxed);
  counted_failed_ = false;
  return retired_ec_ ? retired_ec_ : ec;
}

bool AofStreamer::WaitSpareReady() {
  // May yield, so Rotate() does not have to.
  spare_fb_.JoinIfNeeded();
  return spare_ready_;
}

optional<uint64_t> AofStreamer::Rotate() {
  // Runs in a checkpoint's cut: no record may land between its GetLsn() and the switch.
  util::FiberAtomicGuard guard;

  // Needs WaitSpareReady() before the cut: launching the next spare_fb_ must not yield or replace
  // a joinable fiber.
  DCHECK(!spare_fb_.IsJoinable());
  if (spare_fb_.IsJoinable() || !spare_ready_)
    return nullopt;

  // Records from here on go to the spare; the old writer finishes in the background. Until then,
  // durability stays at what the old segment reached so far.
  active_->Seal();
  if (!retired_ec_)
    prev_durable_lsn_ = max(prev_durable_lsn_, active_->DurableLsn());
  swap(active_, standby_);
  active_->StartPeriodicSync();
  paused_ = false;
  spare_ready_ = false;
  ++seq_;
  PrepareSpare(seq_ + 1);
  return seq_;
}

void AofStreamer::PrepareSpare(uint64_t seq) {
  // Launched without switching fibers, so Rotate() does not yield.
  spare_fb_ = util::fb2::Fiber("aof_spare", [this, seq] {
    if (standby_) {
      // Drains, fdatasyncs and closes the segment the rotation left.
      if (error_code ec = standby_->Shutdown(); ec) {
        // Durability stays before the old segment's tail, which may be lost.
        if (!retired_ec_)
          retired_ec_ = ec;
        UpdateFailed();
      } else if (!retired_ec_) {
        prev_durable_lsn_ = max(prev_durable_lsn_, standby_->DurableLsn());
      }
      prev_log_size_ += standby_->WrittenSize();
      prev_fsync_ += standby_->fsync_stats();
      standby_.reset();
    }

    auto spare = make_shared<AofSegmentWriter>(dir_, shard_id_, shard_count_);

    // No retries: a failed open means a failing disk, as with write errors (#8464). Without a
    // spare, every later checkpoint fails before its cut, so only a restart recovers.
    // TODO: report it through the checkpoint's error, not only this log line.
    if (error_code ec = spare->Open(seq); ec) {
      LOG(ERROR) << "Failed to prepare AOF segment " << seq << ": " << ec.message();
      return;
    }
    standby_ = std::move(spare);
    spare_ready_ = true;
  });
}

void AofStreamer::OnCheckpoint(uint64_t cut_lsn) {
  // The retirement of the segment the cut left may still run.
  spare_fb_.JoinIfNeeded();
  LOG_IF(INFO, retired_ec_) << "AOF checkpoint at lsn " << cut_lsn << " ends the failed state of "
                            << "shard " << shard_id_;
  retired_ec_.clear();
  UpdateFailed();
  prev_durable_lsn_ = max(prev_durable_lsn_, cut_lsn - 1);

  // GC deletes the segments before the cut's, which is the active one.
  prev_log_size_ = 0;
}

uint64_t AofStreamer::DurableLsn() const {
  // A retirement in progress, or one that failed: nothing past the old segment counts. A failure
  // holds until a committed checkpoint supersedes the segment.
  if (Retiring() || retired_ec_)
    return prev_durable_lsn_;
  return max(prev_durable_lsn_, active_->DurableLsn());
}

void AofStreamer::Pause() {
  active_->Seal();
  paused_ = true;
}

void AofStreamer::ConsumeJournalChange(const journal::JournalChangeItem& item) {
  if (paused_)
    return;
  active_->AddRecord(item.journal_item.data, item.journal_item.lsn);
}

void AofStreamer::ThrottleIfNeeded() {
  // TODO: decide whether backpressure should ever give up instead of stalling the shard.
  // The open block leaves PendingBytes() only once sealed: when it fills up, or by the heartbeat.
  // With a limit below kAofBlockBytes, the heartbeat can wait here on the unsealed block holding
  // its own expiry records, and nothing seals it.
  // TODO: refuse to start with --aof_max_buffered_bytes below kAofBlockBytes (8KB), or seal the
  // open block before waiting.

  // A rotation may retire and release the writer while ThrottleIfNeeded() waits in it; this
  // reference keeps it alive until the wait returns.
  shared_ptr<AofSegmentWriter> writer = active_;
  if (writer->PendingBytes() <= max_buffered_bytes_)
    return;
  uint64_t start_cycles = base::CycleClock::Now();
  writer->WaitPending(max_buffered_bytes_);
  throttle_usec_ += base::CycleClock::ToUsec(base::CycleClock::Now() - start_cycles);
}

void AofStreamer::Seal() {
  active_->Seal();
  UpdateFailed();
}

bool AofStreamer::WriteOk() const {
  return !active_->error() && !retired_ec_ && !(Retiring() && standby_->error());
}

void AofStreamer::UpdateFailed() {
  bool failed = !WriteOk();
  if (failed == counted_failed_)
    return;
  counted_failed_ = failed;
  if (failed) {
    LOG(ERROR) << "AOF shard " << shard_id_ << " cannot log writes until a checkpoint succeeds";
    failed_streamers.fetch_add(1, memory_order_relaxed);
  } else {
    LOG(INFO) << "AOF shard " << shard_id_ << " logs writes again";
    failed_streamers.fetch_sub(1, memory_order_relaxed);
  }
}

AofStats AofStreamer::GetStats() const {
  AofStats st;
  st.log_size = prev_log_size_ + active_->WrittenSize();
  st.buffered_bytes = active_->PendingBytes();
  st.unsynced_bytes = active_->UnsyncedBytes();
  st.fsync = prev_fsync_;
  st.fsync += active_->fsync_stats();

  // The writer a rotation left still drains.
  if (Retiring()) {
    st.log_size += standby_->WrittenSize();
    st.buffered_bytes += standby_->PendingBytes();
    st.unsynced_bytes += standby_->UnsyncedBytes();
    st.fsync += standby_->fsync_stats();
  }
  st.throttle_usec = throttle_usec_;
  st.write_ok = WriteOk();
  return st;
}

}  // namespace dfly
