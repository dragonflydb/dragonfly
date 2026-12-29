// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/tiering/disk_storage.h"

#include <ostream>
#include <system_error>

#include "base/cycle_clock.h"
#include "base/flags.h"
#include "base/logging.h"
#include "io/io_buf.h"
#include "server/error.h"
#include "server/tiering/common.h"
#include "server/tiering/external_alloc.h"
#include "strings/human_readable.h"
#include "util/fibers/uring_file.h"
#include "util/fibers/uring_proactor.h"

using namespace ::dfly::tiering::literals;

ABSL_FLAG(bool, backing_file_direct, true, "If true uses O_DIRECT to open backing files");

ABSL_FLAG(uint64_t, registered_buffer_size, 512_KB,
          "Size of registered buffer for IoUring fixed read/writes");

ABSL_FLAG(strings::MemoryBytesFlag, tiering_disk_storage_initial_size, 256_MB,
          "Initial disk storage size.");

namespace dfly::tiering {

std::ostream& operator<<(std::ostream& os, const DiskSegment& ds) {
  return os << "[" << ds.offset << ", " << ds.length << "]";
}

using namespace std;
using namespace ::util::fb2;

namespace {

constexpr unsigned kHeapSliceId = UINT_MAX;
constexpr uint64_t kGrowRetryUsec = 100'000;  // 100 ms

size_t AlignUp(size_t value, size_t alignment) {
  return (value + alignment - 1) & ~(alignment - 1);
}

RegisteredSlice AllocateTmpBuf(size_t size) {
  size = (size + kPageSize - 1) / kPageSize * kPageSize;
  VLOG(2) << "Fallback to temporary allocation: " << size;

  uint8_t* buf = new (align_val_t(kPageSize)) uint8_t[size];
  return RegisteredSlice{{buf, size}, kHeapSliceId};
}

void DestroyTmpBuf(RegisteredSlice buf) {
  DCHECK_EQ(buf.buf_idx, kHeapSliceId);
  ::operator delete[](buf.bytes.data(), align_val_t(kPageSize));
}

void ReturnBuf(RegisteredSlice buf) {
  DCHECK_EQ(ProactorBase::me()->GetKind(), ProactorBase::IOURING);
  auto* up = static_cast<UringProactor*>(ProactorBase::me());

  if (buf.buf_idx != kHeapSliceId)
    up->ReturnRegisteredSlice(buf);
  else
    DestroyTmpBuf(buf);
}

template <typename... Ts> error_code DoFiberCall(void (SubmitEntry::*c)(Ts...), Ts... args) {
  auto* proactor = static_cast<UringProactor*>(ProactorBase::me());
  FiberCall fc(proactor);
  (fc.operator->()->*c)(std::forward<Ts>(args)...);
  FiberCall::IoResult io_res = fc.Get();
  return io_res < 0 ? error_code{-io_res, system_category()} : error_code{};
}

}  // anonymous namespace

DiskStorage::DiskStorage(size_t max_size) : max_size_(max_size) {
}

DiskStorage::~DiskStorage() {
}

error_code DiskStorage::Open(string_view path) {
  DCHECK_EQ(ProactorBase::me()->GetKind(), ProactorBase::IOURING);
  CHECK(!backing_file_);

  int kFlags = O_CREAT | O_RDWR | O_TRUNC | O_CLOEXEC;
  if (absl::GetFlag(FLAGS_backing_file_direct))
    kFlags |= O_DIRECT;

  backing_file_path_ = path;
  auto res = OpenLinux(path, kFlags, 0666);
  if (!res)
    return res.error();
  backing_file_ = std::move(res.value());

  int fd = backing_file_->fd();

  off_t disk_initial_size = absl::GetFlag(FLAGS_tiering_disk_storage_initial_size);

  if (!disk_initial_size || (disk_initial_size % ExternalAllocator::kExtAlignment) != 0) {
    disk_initial_size = !disk_initial_size
                            ? ExternalAllocator::kExtAlignment
                            : AlignUp(disk_initial_size, ExternalAllocator::kExtAlignment);
    LOG(WARNING) << "Flag tiering_disk_storage_initial_size is not aligned to "
                 << strings::HumanReadableNumBytes(ExternalAllocator::kExtAlignment)
                 << " bytes; rounded up to " << strings::HumanReadableNumBytes(disk_initial_size);
  }

  auto ec =
      DoFiberCall(&SubmitEntry::PrepFallocate, fd, 0, 0L, static_cast<off_t>(disk_initial_size));
  VLOG_IF(1, ec) << "Fallocate not supported";

  RETURN_ON_ERR(DoFiberCall(&SubmitEntry::PrepFadvise, fd, 0L, 0L, POSIX_FADV_RANDOM));

  alloc_.AddStorage(0, disk_initial_size);

  // TODO(vlad): Even though this is called only once for regular use,
  // the testing code runs this initializer every time, never unregistering previous buffers
  auto* up = static_cast<UringProactor*>(ProactorBase::me());
  auto registered_buffer_size = absl::GetFlag(FLAGS_registered_buffer_size);
  if (registered_buffer_size > 0) {
    if (int io_res = up->RegisterBuffers(registered_buffer_size); io_res < 0)
      return error_code{-io_res, system_category()};
  }
  return {};
}

void DiskStorage::Close() {
  using namespace chrono_literals;

  // TODO: to fix this polling.
  while (pending_ops_ > 0 || grow_.pending)
    util::ThisFiber::SleepFor(10ms);

  auto ec = backing_file_->Close();
  LOG_IF(ERROR, ec) << "Failed to close backing file: " << ec;
  backing_file_.reset();

  int errc = unlink(backing_file_path_.c_str());
  LOG_IF(ERROR, errc != 0) << "Failed to unlink backing file: "
                           << std::error_code{errc, std::system_category()};
}

void DiskStorage::Read(DiskSegment segment, ReadCb cb) {
  DCHECK_GT(segment.length, 0u);
  DCHECK_EQ(segment.offset % kPageSize, 0u);

  RegisteredSlice buf = PrepareBuf(segment.length);
  SubmitRead(segment, buf, [buf, cb = std::move(cb)](io::Result<string_view> res) {
    cb(res);
    ReturnBuf(buf);
  });
}

void DiskStorage::ReadInto(DiskSegment segment, io::MutableBytes dest, ReadCb cb) {
  DCHECK_EQ(segment.length, dest.size());
  DCHECK_EQ(segment.offset % kPageSize, 0u);
  DCHECK_EQ(reinterpret_cast<uintptr_t>(dest.data()) % kPageSize, 0u);
  SubmitRead(segment, {dest, kHeapSliceId}, std::move(cb));
}

void DiskStorage::SubmitRead(DiskSegment segment, RegisteredSlice buf, ReadCb cb) {
  const size_t len = segment.length;
  auto io_cb = [this, cb = std::move(cb), buf, len](int io_res) {
    if (io_res < 0) {
      cb(nonstd::make_unexpected(error_code{-io_res, system_category()}));
    } else if (size_t(io_res) < len) {
      cb(nonstd::make_unexpected(make_error_code(errc::io_error)));
    } else {
      cb(string_view{reinterpret_cast<char*>(buf.bytes.data()), len});
    }
    pending_ops_--;
    pending_read_bytes_ -= len;
  };

  pending_ops_++;
  pending_read_bytes_ += len;
  if (buf.buf_idx != kHeapSliceId)
    backing_file_->ReadFixedAsync(buf.bytes, segment.offset, buf.buf_idx, std::move(io_cb));
  else
    backing_file_->ReadAsync(buf.bytes, segment.offset, std::move(io_cb));
}

void DiskStorage::MarkAsFree(DiskSegment segment) {
  DCHECK_GT(segment.length, 0u);
  DCHECK_EQ(segment.offset % kPageSize, 0u);

  alloc_.Free(segment.offset, segment.length);
  grow_.limit_retry_cycles = 0;
}

bool DiskStorage::CanOffload() const {
  // A miss in one size class doesn't rule out free blocks in another.
  const size_t limit = grow_.at_limit ? alloc_.capacity() : static_cast<size_t>(max_size_);
  return alloc_.allocated_bytes() + ExternalAllocator::kMinBlockSize <= limit;
}

io::Result<std::pair<size_t, RegisteredSlice>> DiskStorage::PrepareStash(size_t length) {
  using namespace nonstd;

  int64_t offset = alloc_.Malloc(length);
  if (offset >= 0)
    return std::make_pair(offset, PrepareBuf(length));

  // Suppress only repeated grows. Foreground writes must be able to retry without a scan.
  if (grow_.at_limit && base::CycleClock::Now() < grow_.limit_retry_cycles)
    return make_unexpected(make_error_code(errc::file_too_large));

  auto ec = RequestGrow(-offset);
  if (ec == errc::file_too_large && grow_.at_limit)
    grow_.limit_retry_cycles = base::CycleClock::Now() + base::CycleClock::FromUsec(kGrowRetryUsec);

  return make_unexpected(ec ? ec : make_error_code(errc::operation_would_block));
}

void DiskStorage::Stash(DiskSegment segment, RegisteredSlice buf, StashCb cb) {
  auto io_cb = [this, cb = std::move(cb), buf, segment](int io_res) {
    if (io_res < 0) {
      MarkAsFree(segment);
      cb(error_code{-io_res, std::system_category()});
    } else {
      cb({});
    }
    ReturnBuf(buf);
    pending_ops_--;
    pending_stash_bytes_ -= segment.length;
  };

  pending_ops_++;
  pending_stash_bytes_ += segment.length;
  size_t offset = segment.offset;
  if (buf.buf_idx != kHeapSliceId)
    backing_file_->WriteFixedAsync(buf.bytes, offset, buf.buf_idx, std::move(io_cb));
  else
    backing_file_->WriteAsync(buf.bytes, offset, std::move(io_cb));

  // Grow in advance if needed and possible
  size_t capacity = alloc_.capacity();
  size_t available = capacity - alloc_.allocated_bytes();
  if ((available < ExternalAllocator::kExtAlignment) && (available < capacity * 0.15) &&
      !grow_.pending && !grow_.at_limit) {
    auto ec = RequestGrow(ExternalAllocator::kExtAlignment);
    LOG_IF(ERROR, ec && ec != errc::file_too_large) << "Could not call grow :" << ec.message();
  }
}

DiskStorage::Stats DiskStorage::GetStats() const {
  ExternalAllocator::Stats alloc_stats = alloc_.GetStats();
  return Stats{.allocated_bytes = alloc_.allocated_bytes(),
               .capacity_bytes = alloc_.capacity(),
               .heap_buf_alloc_count = heap_buf_alloc_cnt_,
               .registered_buf_alloc_count = reg_buf_alloc_cnt_,
               .max_file_size = static_cast<size_t>(max_size_),
               .pending_ops = pending_ops_,
               .pending_stash_bytes = pending_stash_bytes_,
               .pending_read_bytes = pending_read_bytes_,
               .segment_bytes = alloc_stats.segment_bytes,
               .large_allocated_bytes = alloc_stats.large_allocated_bytes,
               .free_extent_bytes = alloc_stats.free_extent_bytes,
               .grow_limit_hits = grow_limit_hits_,
               .grow_failures = grow_failures_};
}

error_code DiskStorage::RequestGrow(off_t min_size) {
  // Request the file to grow by (default ExternalAllocator::kExtAlignment = 256_MB):
  // - take 5% of capacity
  // - round up to 256 MB boundary
  // - ensure result is at least min_size
  auto ComputeGrowSize = [](size_t capacity, size_t min_size) -> size_t {
    const size_t kGrowPercent = 5;
    const size_t kAlign = ExternalAllocator::kExtAlignment;
    size_t grow = AlignUp((capacity * kGrowPercent) / 100, kAlign);
    return std::max(grow, min_size);
  };

  size_t grow_size = ComputeGrowSize(alloc_.capacity(), static_cast<size_t>(min_size));

  VLOG(1) << "Requesting grow by " << grow_size << " current capacity: " << alloc_.capacity();

  DCHECK_EQ(grow_size % ExternalAllocator::kExtAlignment, 0u);
  if (alloc_.capacity() + grow_size >= static_cast<size_t>(max_size_)) {
    ++grow_limit_hits_;
    if (min_size == ExternalAllocator::kExtAlignment)
      grow_.at_limit = true;
    return make_error_code(errc::file_too_large);
  }

  // Don't try again immediately, most likely it won't succeed ever.
  const uint64_t kCooldownCycles = base::CycleClock::FromUsec(kGrowRetryUsec);
  if (grow_.last_err && (base::CycleClock::Now() - grow_.timestamp_cycles) < kCooldownCycles)
    return make_error_code(errc::operation_canceled);

  if (std::exchange(grow_.pending, true)) {
    LOG_EVERY_T(WARNING, 1) << "Blocked on concurrent grow";
    return make_error_code(errc::operation_in_progress);
  }

  off_t end = alloc_.capacity();
  backing_file_->FallocateAsync(0, end, grow_size, [end, grow_size, this](int res) {
    auto ec = (res < 0) ? std::error_code{-res, std::system_category()} : std::error_code{};
    grow_.pending = false;
    grow_.last_err = ec;
    grow_.timestamp_cycles = base::CycleClock::Now();
    if (ec) {
      LOG_EVERY_T(WARNING, 120) << "Failed to grow " << ec.message();
      ++grow_failures_;
    } else {
      alloc_.AddStorage(end, grow_size);
      grow_.limit_retry_cycles = 0;
    }
  });

  return {};
}

RegisteredSlice DiskStorage::PrepareBuf(size_t size) {
  DCHECK_EQ(ProactorBase::me()->GetKind(), ProactorBase::IOURING);
  auto* up = static_cast<UringProactor*>(ProactorBase::me());

  if (auto borrowed = up->RequestRegisteredSlice(size); borrowed) {
    ++reg_buf_alloc_cnt_;
    return *borrowed;
  }
  ++heap_buf_alloc_cnt_;
  return AllocateTmpBuf(size);
}

}  // namespace dfly::tiering
