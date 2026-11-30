// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/journal/aof_segment_writer.h"

#include <absl/cleanup/cleanup.h>
#include <absl/random/random.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <fcntl.h>
// For IORING_FSYNC_DATASYNC.
#include <linux/io_uring.h>
#include <unistd.h>

#include "base/cycle_clock.h"
#include "base/logging.h"
#include "server/error.h"
#include "util/fibers/proactor_base.h"

namespace dfly {

using namespace std;
using util::fb2::OpenLinux;

namespace {

constexpr uint32_t kAofSyncMs = 1000;

error_code IoError(int res) {
  return res < 0 ? error_code{-res, system_category()} : make_error_code(errc::io_error);
}

error_code LastErrno() {
  return {errno, system_category()};
}

}  // namespace

error_code AofSyncDir(const string& dir) {
  auto res = OpenLinux(dir, O_RDONLY | O_DIRECTORY, 0);
  if (!res)
    return res.error();
  RETURN_ON_ERR((*res)->FSync(0));
  return (*res)->Close();
}

error_code AofSyncFile(const string& path) {
  auto res = OpenLinux(path, O_RDONLY, 0);
  if (!res)
    return res.error();
  RETURN_ON_ERR((*res)->FSync(IORING_FSYNC_DATASYNC));
  return (*res)->Close();
}

AofSegmentWriter::AofSegmentWriter(string dir, uint32_t shard_id, uint32_t shard_count)
    : dir_(std::move(dir)), shard_id_(shard_id), shard_count_(shard_count) {
}

AofSegmentWriter::~AofSegmentWriter() {
  DCHECK_EQ(in_flight_, 0u);
  DCHECK(!sync_in_flight_);
  DCHECK_EQ(tick_id_, 0u) << "Shutdown() was not called";
}

string AofSegmentWriter::SegmentName(uint32_t shard_id, uint64_t seq) {
  return absl::StrCat("appendonly-", shard_id, "-", seq, ".aof");
}

bool AofSegmentWriter::ParseSegmentName(string_view name, uint32_t* shard_id, uint64_t* seq) {
  string_view rest = name;
  if (!absl::ConsumePrefix(&rest, "appendonly-") || !absl::ConsumeSuffix(&rest, ".aof"))
    return false;
  vector<string_view> parts = absl::StrSplit(rest, absl::MaxSplits('-', 1));
  return parts.size() == 2 && absl::SimpleAtoi(parts[0], shard_id) &&
         absl::SimpleAtoi(parts[1], seq) && SegmentName(*shard_id, *seq) == name;
}

error_code AofSegmentWriter::Open(uint64_t seq, bool abandons_cut_record) {
  DCHECK(!file_);
  seq_ = seq;
  string path = absl::StrCat(dir_, "/", SegmentName(shard_id_, seq));
  // tmp because we switch after the header becomes durable
  string tmp_path = absl::StrCat(path, ".tmp");

  uint64_t uid = absl::Uniform<uint64_t>(absl::BitGen{});

  // On failure, leave neither the tmp file nor a segment we created, so Open can be retried.
  bool linked = false;
  absl::Cleanup cleanup = [&] {
    file_.reset();
    unlink(tmp_path.c_str());
    if (linked)
      unlink(path.c_str());
  };

  // A stale tmp may be a second name of an existing segment: drop the name, never truncate it.
  unlink(tmp_path.c_str());
  auto res = OpenLinux(tmp_path, O_CREAT | O_EXCL | O_WRONLY, 0644 /* rw-r--r-- */);
  if (!res)
    return res.error();
  file_ = std::move(*res);

  string hdr = EncodeAofSegmentHeader({shard_id_, shard_count_, seq, uid, abandons_cut_record});
  RETURN_ON_ERR(file_->Write(io::Buffer(hdr), 0, 0));
  RETURN_ON_ERR(file_->FSync(IORING_FSYNC_DATASYNC));
  // Header is durable now

  // link() fails with EEXIST instead of replacing an existing segment.
  if (link(tmp_path.c_str(), path.c_str()) != 0)
    return LastErrno();
  linked = true;
  // Fails only if the disk dies; the segment is valid, so a stray tmp is just clutter.
  if (unlink(tmp_path.c_str()) != 0)
    LOG(WARNING) << "Failed to remove " << tmp_path << ": " << LastErrno().message();
  // Only the final name remains.
  RETURN_ON_ERR(AofSyncDir(dir_));
  std::move(cleanup).Cancel();

  builder_.emplace(uid, [this](AofSealedBlock block) { OnSealed(std::move(block)); });
  return {};
}

void AofSegmentWriter::StartPeriodicSync() {
  DCHECK(file_);
  DCHECK_EQ(tick_id_, 0u);
  tick_id_ = util::fb2::ProactorBase::me()->AddPeriodic(kAofSyncMs, [this] { MaybeStartFSync(); });
}

void AofSegmentWriter::AddRecord(string_view record, uint64_t lsn) {
  if (ec_)
    return;
  builder_->Append(record, lsn);
}

void AofSegmentWriter::Seal() {
  if (ec_)
    return;
  builder_->Seal();
}

error_code AofSegmentWriter::Shutdown() {
  DCHECK(file_);
  if (tick_id_) {
    util::fb2::ProactorBase::me()->CancelPeriodic(tick_id_);
    tick_id_ = 0;
  }

  Seal();
  util::fb2::NoOpLock lk;
  cv_.wait(lk, [this] { return in_flight_ == 0 && !sync_in_flight_; });

  if (!ec_) {
    uint64_t start_cycles = base::CycleClock::Now();
    error_code ec = file_->FSync(IORING_FSYNC_DATASYNC);
    RecordSync(start_cycles);
    if (ec) {
      ec_ = ec;
    } else {
      durable_offset_ = written_offset_;
      durable_lsn_ = written_lsn_;
    }
  }
  error_code close_ec = file_->Close();
  // On NFS-like filesystems close can be the only place a deferred write error shows up.
  LOG_IF(ERROR, close_ec) << "AOF close failed: " << close_ec.message();
  return ec_ ? ec_ : close_ec;
}

error_code AofSegmentWriter::Discard() {
  DCHECK(file_);
  DCHECK(pending_.empty() && builder_->PayloadSize() == 0);
  DCHECK_EQ(tick_id_, 0u);
  RETURN_ON_ERR(file_->Close());
  string path = absl::StrCat(dir_, "/", SegmentName(shard_id_, seq_));
  if (unlink(path.c_str()) != 0)
    return LastErrno();
  return AofSyncDir(dir_);
}

void AofSegmentWriter::WaitPending(size_t limit) {
  util::fb2::NoOpLock lk;
  cv_.wait(lk, [&] { return PendingBytes() <= limit || ec_; });
}

size_t AofSegmentWriter::PendingBytes() const {
  // pending_ spans [written_offset_, next_offset_) of the file.
  return next_offset_ - written_offset_ + builder_->PayloadSize();
}

void AofSegmentWriter::OnSealed(AofSealedBlock block) {
  size_t len = block.bytes.size();
  uint64_t last_lsn = block.n_records ? block.first_lsn + block.n_records - 1 : 0;
  pending_.push_back({std::move(block.bytes), next_offset_, last_lsn});
  next_offset_ += len;
  ++in_flight_;
  Submit(&pending_.back());
}

void AofSegmentWriter::Submit(PendingBlock* pb) {
  io::Bytes src = io::Buffer(pb->bytes).subspan(pb->written);
  file_->WriteAsync(src, pb->offset + pb->written, [this, pb](int res) { OnWriteDone(pb, res); });
}

void AofSegmentWriter::OnWriteDone(PendingBlock* pb, int res) {
  if (res <= 0) {
    // The block stays unwritten, so WrittenLsn stops before it. Blocks in flight after it still
    // land, so the segment can hold valid blocks after a gap: readers must stop at the first
    // invalid block and never resync past it.
    error_code ec = IoError(res);
    LOG_EVERY_T(ERROR, 1) << "AOF write failed at offset " << pb->offset << ": " << ec.message();
    if (!ec_)
      ec_ = ec;
    --in_flight_;
    cv_.notify_all();
    return;
  }

  pb->written += res;
  // Short writes are retried
  // TODO This should be a helio utility. Short writes should be resubmitted and driven fully
  // by WriteAsync. It's easy to implement IMO and we get rid of written field.
  if (pb->written < pb->bytes.size())
    return Submit(pb);

  pb->done = true;
  --in_flight_;
  while (!pending_.empty() && pending_.front().done) {
    PendingBlock& front = pending_.front();
    written_offset_ = front.offset + front.bytes.size();
    // can be zero for a block that is fully partial. E.g. blk 1(part1) - blk 2(part2) - blk
    // 3(part3, other) blk 2 is fully partial, it's a record whose front/tail belongs to adjacent
    // blocks.
    if (front.last_lsn)
      written_lsn_ = front.last_lsn;
    pending_.pop_front();
  }
  cv_.notify_all();
}

void AofSegmentWriter::MaybeStartFSync() {
  // Delayed only if records written since the running sync started wait behind it.
  if (sync_in_flight_) {
    if (written_lsn_ > sync_target_lsn_)
      ++fsync_stats_.delayed;
    return;
  }

  // fdatasync covers only writes completed before it is issued, hence the captured target.
  if (ec_ || written_lsn_ == durable_lsn_)
    return;
  size_t sync_offset = written_offset_;
  uint64_t sync_lsn = written_lsn_;
  sync_in_flight_ = true;
  sync_target_lsn_ = sync_lsn;
  uint64_t start_cycles = base::CycleClock::Now();
  file_->FSyncAsync(IORING_FSYNC_DATASYNC, [this, sync_offset, sync_lsn, start_cycles](int res) {
    OnSyncDone(sync_offset, sync_lsn, start_cycles, res);
  });
}

void AofSegmentWriter::RecordSync(uint64_t start_cycles) {
  ++fsync_stats_.count;
  fsync_stats_.usec += base::CycleClock::ToUsec(base::CycleClock::Now() - start_cycles);
}

void AofSegmentWriter::OnSyncDone(size_t sync_offset, uint64_t sync_lsn, uint64_t start_cycles,
                                  int res) {
  sync_in_flight_ = false;
  RecordSync(start_cycles);
  if (res < 0) {
    // Never retried: the kernel may have dropped the dirty pages ("fsyncgate"), so a later
    // success would prove nothing.
    // TODO: decide how to trigger an immediate checkpoint (#8410) to recover.
    if (!ec_)
      ec_ = IoError(res);
    LOG(ERROR) << "AOF fdatasync failed: " << IoError(res).message();
  } else {
    durable_offset_ = sync_offset;
    durable_lsn_ = sync_lsn;
  }
  cv_.notify_all();
}

}  // namespace dfly
