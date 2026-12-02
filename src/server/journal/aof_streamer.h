// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <optional>
#include <string>
#include <system_error>

#include "server/journal/aof.h"
#include "server/journal/types.h"

#ifdef __linux__
#include <memory>

#include "server/journal/aof_segment_writer.h"
#include "util/fibers/fibers.h"
#endif

namespace dfly {

#ifdef __linux__

// A shard's log failed: a write or fdatasync failed, and no checkpoint has superseded it yet.
// Callable from any proactor thread; lags the failure by up to a heartbeat.
bool AofLogFailed();

// Writes a shard's journal records to its AOF segments. Used only from the shard's thread.
// One writer receives the records; a second one is the spare, an empty next segment prepared in
// the background, so a rotation only switches between the two and never creates a file.
class AofStreamer : public journal::JournalConsumerInterface {
 public:
  AofStreamer(std::string dir, uint32_t shard_id, uint32_t shard_count);

  // Opens segment seq, starts the journal at next_lsn and registers as its consumer. Then prepares
  // segment seq + 1 as the spare. log_size is the size of the segments before seq.
  std::error_code Start(uint64_t seq, uint64_t next_lsn, size_t log_size);

  // Unregisters first, so no record arrives after the segment is closed. Deletes the unused
  // spare. Returns the first error, including one from a writer retired by a rotation.
  std::error_code Shutdown();

  // Waits until the spare is prepared; true if it is ready. Called before a checkpoint's cut, so
  // Rotate() finds the spare and never waits. Retries a spare whose open failed.
  bool WaitSpareReady();

  // Seals the active segment and switches the records to the spare, then retires the old writer
  // and prepares the next spare in the background. Never yields: called in a checkpoint's cut,
  // after WaitSpareReady(). Returns the new segment's seq, or nullopt if no spare is ready.
  std::optional<uint64_t> Rotate();

  // Stops appending until the next Rotate(): a full sync replaces the data, so records stay out of
  // the log until a checkpoint's base covers them. Seals what the active segment holds.
  void Pause();

  // A checkpoint whose cut is at cut_lsn committed: its base holds every record before it, so the
  // segments before the cut, even a failed one, no longer matter. May yield.
  void OnCheckpoint(uint64_t cut_lsn);

  // Last record covered by a successful fdatasync. Advances in log order: into the active segment
  // only once the segment a rotation left had its final fdatasync succeed.
  uint64_t DurableLsn() const;

  // Never yields
  void ConsumeJournalChange(const journal::JournalChangeItem& item) override;

  // Backpressure control. For now we just stall the shard.
  void ThrottleIfNeeded() override;

  // Called by the heartbeat, so small records reach the disk.
  void Seal();

  AofStats GetStats() const;

  // No write or fdatasync failed since the last checkpoint that superseded the failed segment.
  bool WriteOk() const;

 private:
  // Starts spare_fb_: it shuts down the writer standby_ holds, if any (the one a rotation left),
  // then opens a new one on segment seq as the spare.
  void PrepareSpare(uint64_t seq);

  // standby_ holds the writer a rotation left, not a spare, until spare_fb_ shuts it down.
  bool Retiring() const {
    return standby_ && !spare_ready_;
  }

  std::string dir_;
  uint32_t shard_id_;
  uint32_t shard_count_;
  size_t max_buffered_bytes_;
  uint32_t consumer_id_ = 0;

  // Receives the records; its seq.
  std::shared_ptr<AofSegmentWriter> active_;
  uint64_t seq_ = 0;

  // The writer a rotation left until spare_fb_ shut it down, then the next spare.
  std::shared_ptr<AofSegmentWriter> standby_;
  bool spare_ready_ = false;
  util::fb2::Fiber spare_fb_;

  // Durable lsn of the segments before the active one. While a writer a rotation left is being
  // shut down, or after one failed, durability goes no further.
  uint64_t prev_durable_lsn_ = 0;

  // First error of a writer retired by a rotation, returned by Shutdown(). Freezes DurableLsn()
  // until a checkpoint commits.
  // TODO: if the checkpoint that rotated does not commit, the chain has a hole at the old segment's
  // tail, and replay discards everything after it: stop the active writer.
  std::error_code retired_ec_;

  // Set by Pause(), cleared by Rotate(): records are dropped meanwhile.
  bool paused_ = false;

  // Size of the segments before the active one, from the cut on.
  size_t prev_log_size_ = 0;

  // fdatasyncs of the writers already retired, so the counters never go back.
  AofFsyncStats prev_fsync_;

  // Total time the shard was blocked by backpressure.
  uint64_t throttle_usec_ = 0;

  // Counted in AofLogFailed(), see UpdateFailed().
  bool counted_failed_ = false;

  // Brings AofLogFailed() in line with WriteOk(). Called by the heartbeat.
  void UpdateFailed();

  // Adds delta to every thread's ServerState::aof_failed_shards.
  void PublishFailed(int delta);

  friend class AofStreamerOneShardTest;
};

#else

inline bool AofLogFailed() {
  return false;
}

// No-op: the AOF segment writer needs io_uring files, so --aof is rejected at startup.
class AofStreamer : public journal::JournalConsumerInterface {
 public:
  AofStreamer(std::string dir, uint32_t shard_id, uint32_t shard_count) {
  }

  std::error_code Start(uint64_t seq, uint64_t next_lsn, size_t log_size) {
    return std::make_error_code(std::errc::not_supported);
  }

  std::error_code Shutdown() {
    return {};
  }

  void ConsumeJournalChange(const journal::JournalChangeItem& item) override {
  }

  void ThrottleIfNeeded() override {
  }

  void Seal() {
  }

  bool WaitSpareReady() {
    return false;
  }

  std::optional<uint64_t> Rotate() {
    return std::nullopt;
  }

  void Pause() {
  }

  void OnCheckpoint(uint64_t cut_lsn) {
  }

  uint64_t DurableLsn() const {
    return 0;
  }

  AofStats GetStats() const {
    return {};
  }
};

// No-ops: checkpoints need --aof, rejected at startup.
inline std::error_code AofSyncDir(const std::string& dir) {
  return {};
}

inline std::error_code AofSyncFile(const std::string& path) {
  return {};
}

#endif  // __linux__

}  // namespace dfly
