// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <deque>
#include <memory>
#include <optional>
#include <string>
#include <system_error>

#include "server/journal/aof.h"
#include "util/fibers/synchronization.h"
#include "util/fibers/uring_file.h"

namespace dfly {

// fsyncs directory dir, so that names created, renamed or removed in it are durable.
std::error_code AofSyncDir(const std::string& dir);

// fsyncs the file at path, including its modification time, which orders snapshots on load.
std::error_code AofSyncFile(const std::string& path);

// Writes one AOF segment. Not thread safe: all calls, including Open and Shutdown, must run
// on the same proactor thread. Call Shutdown() before destruction if Open() succeeded, and
// only then; it waits for in-flight I/O and cancels the periodic sync.
class AofSegmentWriter {
 public:
  AofSegmentWriter(std::string dir, uint32_t shard_id, uint32_t shard_count);
  ~AofSegmentWriter();

  // Creates segment `seq` with a durable header: tmp -> header -> fdatasync -> link -> fsync dir.
  // Synchronous
  std::error_code Open(uint64_t seq);

  // Starts the periodic fdatasync. Never yields, so a rotation can call it.
  void StartPeriodicSync();

  // non blocking
  void AddRecord(std::string_view record, uint64_t lsn);
  void Seal();

  // Waits for in-flight I/O and fdatasyncs the segment. Returns error() if one is set.
  // Must not be called if Open() failed.
  std::error_code Shutdown();

  // Closes and deletes the segment instead of Shutdown(), for one that never got a record.
  std::error_code Discard();

  // Blocks the calling fiber until PendingBytes() <= limit or an I/O error stopped the writer.
  void WaitPending(size_t limit);

  // Open block payload + sealed blocks still held: unwritten, or written behind an unwritten one.
  size_t PendingBytes() const;

  // End of the contiguous written prefix of the segment.
  size_t WrittenSize() const {
    return written_offset_;
  }

  // Written but not yet covered by a successful fdatasync.
  size_t UnsyncedBytes() const {
    return written_offset_ - durable_offset_;
  }

  const AofFsyncStats& fsync_stats() const {
    return fsync_stats_;
  }

  // Last record fully written (not necessarily durable), 0 if none.
  uint64_t WrittenLsn() const {
    return written_lsn_;
  }

  // Last record covered by a successful fdatasync, 0 if none.
  uint64_t DurableLsn() const {
    return durable_lsn_;
  }

  // First failed write or fdatasync. It stops the writer for good: new records are dropped and
  // syncs stop. Recovery is Shutdown() and a new writer on a new segment, at a checkpoint.
  std::error_code error() const {
    return ec_;
  }

  static std::string SegmentName(uint32_t shard_id, uint64_t seq);

  // Parses a SegmentName(). Only exact names, so "-007" or "-+7" fail.
  static bool ParseSegmentName(std::string_view name, uint32_t* shard_id, uint64_t* seq);

 private:
  struct PendingBlock {
    // Header + payload, kept until the block is written.
    std::string bytes;
    // File offset of the block.
    size_t offset;
    // Last record ending in this block, 0 if none.
    uint64_t last_lsn;
    // Bytes written so far; a short write resumes from here.
    size_t written = 0;
    // Fully written; popped once every block before it is done too.
    bool done = false;
  };

  void OnSealed(AofSealedBlock block);
  void Submit(PendingBlock* pb);
  void OnWriteDone(PendingBlock* pb, int res);

  // Runs every kAofSyncMs: starts an fdatasync of completed writes, unless one is running or
  // nothing new was written.
  void MaybeStartFSync();
  void OnSyncDone(size_t sync_offset, uint64_t sync_lsn, uint64_t start_cycles, int res);

  // Counts a completed fdatasync that started at start_cycles (base::CycleClock).
  void RecordSync(uint64_t start_cycles);

  std::string dir_;
  uint32_t shard_id_;
  uint32_t shard_count_;
  uint64_t seq_ = 0;
  std::unique_ptr<util::fb2::LinuxFile> file_;
  // Created by Open, once the segment_uid that seeds block CRCs is known.
  std::optional<AofBlockBuilder> builder_;
  // File offset where the next sealed block goes.
  size_t next_offset_ = kAofSegmentHeaderSize;

  // Offset order; deque keeps references stable for completions.
  std::deque<PendingBlock> pending_;
  // Writes submitted and not yet completed; must be 0 before destruction.
  uint64_t in_flight_ = 0;

  // End of the contiguous written prefix of the file. The header is durable after Open.
  // When written_offset_ == next_offset_ all blocks are written
  size_t written_offset_ = kAofSegmentHeaderSize;
  uint64_t written_lsn_ = 0;

  // End of the prefix covered by the last successful fdatasync.
  size_t durable_offset_ = kAofSegmentHeaderSize;
  uint64_t durable_lsn_ = 0;

  bool sync_in_flight_ = false;

  // The last record the running fdatasync covers.
  uint64_t sync_target_lsn_ = 0;
  AofFsyncStats fsync_stats_;
  uint32_t tick_id_ = 0;
  // See error(); never cleared.
  std::error_code ec_;
  // Notified on write and sync completions; WaitPending and Shutdown wait on it.
  util::fb2::CondVarAny cv_;
};

}  // namespace dfly
