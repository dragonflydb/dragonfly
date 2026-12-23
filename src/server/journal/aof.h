// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <absl/crc/crc32c.h>

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>

namespace dfly {

enum class AofError {
  kTornTail = 1,
  kNoSegments,

  // A file matches the shard's segment pattern, but its name does not parse.
  kBadSegmentName,
  kSegmentNonContiguous,

  // A segment is shorter than its header.
  kShortSegment,

  // A header's CRC, shard id or seq does not match its file.
  kBadSegmentHeader,
  kShardCountChanged,
  kBadManifest,
  kManifestVersion,
  kRecordAbandoned,
};

std::error_code make_error_code(AofError e);

// On-disk AOF format: a segment is a fixed header followed by blocks of journal records.
constexpr std::string_view kAofMagic = "DFAOF1";
// 30 bytes of fields + 30 reserved (zero, for future fields) + 4 CRC.
constexpr size_t kAofSegmentHeaderSize = 64;
constexpr size_t kAofBlockHeaderSize = 25;
// Payload cap
constexpr size_t kAofBlockBytes = 8192;

struct AofSegmentHeader {
  uint32_t shard_id = 0;
  uint32_t shard_count = 0;
  uint64_t seq = 0;
  uint64_t segment_uid = 0;
};

std::string EncodeAofSegmentHeader(const AofSegmentHeader& hdr);

// Returns nullopt on short input, bad magic or bad CRC.
std::optional<AofSegmentHeader> DecodeAofSegmentHeader(std::string_view src);

enum AofBlockFlags : uint8_t {
  kStartsMidRecord = 1,
  kEndsMidRecord = 2,
};

struct AofBlockHeader {
  // kAofBlockHeaderSize + payload bytes
  uint64_t total_block_bytes = 0;
  uint32_t crc = 0;
  uint64_t first_lsn = 0;
  uint32_t n_records = 0;
  uint8_t flags = 0;
};

// Decodes the block at the start of src and verifies its CRC. nullopt if corrupt.
std::optional<AofBlockHeader> DecodeAofBlock(std::string_view src, uint64_t segment_uid);

struct AofSealedBlock {
  // Header + payload, ready to write as-is.
  std::string bytes;
  uint64_t first_lsn;
  uint32_t n_records;
  uint8_t flags;
};

// Packs journal records into blocks of at most kAofBlockBytes payload. Never yields.
class AofBlockBuilder {
 public:
  // Gets sealed blocks in order, the writer queues them. Must not preempt: it runs inside
  // Append and Seal, which callers use from atomic sections (enforced by a FiberAtomicGuard).
  using SealCb = std::function<void(AofSealedBlock)>;

  AofBlockBuilder(uint64_t segment_uid, SealCb seal_cb);

  // Copies the record, splitting it across blocks if needed. Calls seal_cb_ zero or more times,
  // once per block the record fills. Non-preemptive: never yields.
  void Append(std::string_view record, uint64_t lsn);

  // Seals the open block if non-empty.
  void Seal();

  // Payload bytes in the open block.
  size_t PayloadSize() const {
    return buf_.size() - kAofBlockHeaderSize;
  }

 private:
  void SealOpen();
  void ResetOpen();

  uint64_t segment_uid_;
  absl::crc32c_t crc_;
  // header placeholder + payload of the open block
  std::string buf_;
  uint64_t first_lsn_ = 0;
  uint32_t n_records_ = 0;
  uint8_t flags_ = 0;
  SealCb seal_cb_;
};

// Cumulative fdatasync stats of an AOF writer.
struct AofFsyncStats {
  // Completed fdatasyncs, failed ones included.
  uint64_t count = 0;

  // Their total duration.
  uint64_t usec = 0;

  // Periodic syncs that came due while the previous one still ran: the disk falls behind.
  uint64_t delayed = 0;

  AofFsyncStats& operator+=(const AofFsyncStats& other) {
    count += other.count;
    usec += other.usec;
    delayed += other.delayed;
    return *this;
  }
};

// AOF stats for INFO persistence and /metrics: one shard's, or the sum over shards.
struct AofStats {
  size_t log_size = 0;
  size_t buffered_bytes = 0;
  size_t unsynced_bytes = 0;
  uint64_t throttle_usec = 0;
  AofFsyncStats fsync;

  // False once a write or fdatasync failed, until a checkpoint supersedes the failed segment.
  bool write_ok = true;

  // Segments whose write or fdatasync failed, since startup.
  uint32_t write_failures = 0;

  AofStats& operator+=(const AofStats& other) {
    log_size += other.log_size;
    buffered_bytes += other.buffered_bytes;
    unsynced_bytes += other.unsynced_bytes;
    throttle_usec += other.throttle_usec;
    fsync += other.fsync;
    write_ok &= other.write_ok;
    write_failures += other.write_failures;
    return *this;
  }
};

}  // namespace dfly

namespace std {
template <> struct is_error_code_enum<dfly::AofError> : true_type {};
}  // namespace std
