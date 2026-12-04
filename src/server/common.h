// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "base/logging.h"
#include "common/backed_args.h"
#include "facade/facade_types.h"
#include "server/common_types.h"

namespace facade {
class RedisReplyBuilder;
}

namespace dfly {

using CompactObjType = unsigned;
class GlobMatcher;

constexpr int64_t kMaxExpireDeadlineSec = (1u << 28) - 1;  // 8.5 years
constexpr int64_t kMaxExpireDeadlineMs = kMaxExpireDeadlineSec * 1000;

// Largest size a single string value may occupy. Enforced by SETRANGE and the
// bit commands that grow a string (SETBIT, BITFIELD SET/INCRBY).
constexpr uint32_t kMaxStrLen = 1 << 28;

using facade::ArgS;
using facade::CmdArgList;
using facade::CmdArgVec;
using facade::MutableSlice;
using facade::OpResult;

using StringVec = std::vector<std::string>;

class CommandId;
struct ConnectionState;
class Namespaces;

struct LockTagOptions {
  bool enabled = false;
  char open_locktag = '{';
  char close_locktag = '}';
  unsigned skip_n_end_delimiters = 0;
  std::string prefix;

  // Returns the tag according to the rules defined by this options object.
  std::string_view Tag(std::string_view key) const;

  // Called for every key that is sharded or locked. The options never change at runtime.
  static const LockTagOptions& instance() {
    return instance_;
  }

  // Sets instance() from the flags. Called once at startup, and by tests that change the flags.
  static void InitFromFlags();

 private:
  static LockTagOptions instance_;
};

std::ostream& operator<<(std::ostream& os, const GlobalState& state);

const char* GlobalStateName(GlobalState gs);

bool ParseHumanReadableBytes(std::string_view str, int64_t* num_bytes);
bool ParseDouble(std::string_view src, double* value);

// Parses an INCRBYFLOAT operand: no spaces or trailing characters, no nan, no overflow.
bool ParseLongDouble(std::string_view src, long double* value);

// Formats an INCRBYFLOAT result: up to 17 decimals where long double is wider than double.
std::string FormatLongDouble(long double value);

const char* RdbTypeName(unsigned type);

// Globally used atomics for memory readings
inline std::atomic_uint64_t used_mem_current{0};
inline std::atomic_uint64_t rss_mem_current{0};
// Current value of --maxmemory flag
inline std::atomic_uint64_t max_memory_limit{0};

inline Namespaces* namespaces = nullptr;

// version 5.11 maps to 511 etc.
// set upon server start.
inline unsigned kernel_version = 0;

struct ScanOpts {
  ~ScanOpts();  // because of forward declaration
  ScanOpts() = default;
  ScanOpts(ScanOpts&& other) = default;

  bool Matches(std::string_view val_name) const;
  static OpResult<ScanOpts> TryFrom(const facade::ParsedArgs& args, bool allow_novalues = false);

  std::unique_ptr<GlobMatcher> matcher;
  size_t limit = 10;
  std::optional<CompactObjType> type_filter;
  unsigned bucket_id = UINT_MAX;
  enum class Mask {
    Volatile,   // volatile, keys that have ttl
    Permanent,  // permanent, keys that do not have ttl
    Accessed,   // accessed, the key has been accessed since the last load/flush event, or the last
                // time a flag was reset.
    Untouched,  // untouched, the key has not been accessed/touched.
  };
  std::optional<Mask> mask;
  size_t min_malloc_size = 0;
  bool novalues = false;
  bool allow_novalues = false;
  bool for_mutation = false;
};

// Own unordered scan results across shard hops and reply writes, packing small entries together.
// Traversal, decoding, and matching are left to the caller.
class ScanResult {
 public:
  explicit ScanResult(size_t count = 0);

  // Append writable storage for an entry; the caller must fill all len bytes.
  // Returned pointers and views are invalidated by subsequent mutations or moving the result.
  char* AppendBuffer(size_t len);

  // Undo the most recent AppendBuffer using its returned pointer, e.g. when MATCH rejects a key.
  // No other mutation or move may intervene, and each append can be undone only once.
  void UndoAppend(const char* buffer);

  // Access an entry without copying. The view is invalidated by mutation or moving the result.
  // Packed entries precede overflow entries; insertion order is not preserved.
  std::string_view operator[](size_t index) const;

  bool empty() const {
    return size() == 0;
  }

  size_t size() const {
    return entries_.size() + overflow_.size();
  }

  void Send(facade::RedisReplyBuilder* builder) const;

 private:
  static constexpr size_t kEstimatedEntrySize = 64;

  // Reuse packed argument storage for result entries to avoid per-entry string allocations.
  cmn::BackedArguments entries_;
  StringVec overflow_;
  size_t packed_bytes_ = 0;
};

// I use relative time from Feb 1, 2023 in seconds.
constexpr uint64_t kMemberExpiryBase = 1675209600;

inline uint32_t MemberTimeSeconds(uint64_t now_ms) {
  return (now_ms / 1000) - kMemberExpiryBase;
}

// Converts a Unix deadline to member time, rounding up and clamping to the uint32_t range.
// Accepts non-negative milliseconds or -1 for no expiry, which is preserved.
inline int64_t MemberExpirySeconds(int64_t expiry_ms) {
  DCHECK_GE(expiry_ms, -1);
  if (expiry_ms == -1)
    return -1;

  uint64_t rounded_ms = static_cast<uint64_t>(expiry_ms) + 999;
  return MemberTimeSeconds(
      std::clamp(rounded_ms, kMemberExpiryBase * 1000, (kMemberExpiryBase + UINT32_MAX) * 1000));
}

// The Unix deadline in ms of a member TTL set at now_ms, as the journal records it.
inline uint64_t MemberDeadlineMs(uint32_t ttl_sec, uint64_t now_ms) {
  return (uint64_t(MemberTimeSeconds(now_ms)) + ttl_sec + kMemberExpiryBase) * 1000;
}

// The member TTL that reaches a Unix deadline in ms, rounded up; 0 if the deadline has passed.
inline uint32_t MemberTtlUntil(uint64_t deadline_ms, uint64_t now_ms) {
  int64_t deadline_sec = int64_t(deadline_ms / 1000 + (deadline_ms % 1000 != 0));
  int64_t ttl = deadline_sec - int64_t(kMemberExpiryBase) - MemberTimeSeconds(now_ms);
  return uint32_t(std::clamp<int64_t>(ttl, 0, kMaxExpireDeadlineSec));
}

// Ensures availability of an interpreter for EVAL-like commands and it's automatic release.
// If it's part of MULTI, the preborrowed interpreter is returned, otherwise a new is acquired.
struct BorrowedInterpreter {
  BorrowedInterpreter(Transaction* tx, ConnectionState* state);

  ~BorrowedInterpreter();

  // Give up ownership of the interpreter, it must be returned manually.
  Interpreter* Release() && {
    assert(owned_);
    owned_ = false;
    return interpreter_;
  }

  operator Interpreter*() {  // NOLINT
    return interpreter_;
  }

 private:
  Interpreter* interpreter_ = nullptr;
  bool owned_ = false;
};

}  // namespace dfly
