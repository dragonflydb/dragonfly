// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <iosfwd>
#include <memory>
#include <optional>
#include <variant>

namespace dfly::tiering {

inline namespace literals {

constexpr inline unsigned long long operator""_MB(unsigned long long x) {
  return x << 20U;
}

constexpr inline unsigned long long operator""_KB(unsigned long long x) {
  return x << 10U;
}

}  // namespace literals

constexpr size_t kPageSize = 4_KB;

// Location on the offloaded blob, measured in bytes
struct DiskSegment {
  DiskSegment() = default;
  DiskSegment(size_t offset, size_t length) : offset{offset}, length{length} {
  }
  DiskSegment(std::pair<size_t, size_t> p) : offset{p.first}, length(p.second) {
  }

  bool operator==(const DiskSegment& other) const {
    return offset == other.offset && length == other.length;
  }

  DiskSegment ContainingPages() const {
    return {offset / kPageSize * kPageSize, (length + kPageSize - 1) / kPageSize * kPageSize};
  }

  size_t offset = 0, length = 0;

  friend std::ostream& operator<<(std::ostream& os, const DiskSegment& ds);
};

using KeyRef = std::pair<uint16_t /* DbIndex */, std::string_view>;
using ListNodeId = std::tuple<uint16_t /* DbIndex */, void* /* QList */, void* /* QList::Node */>;

// Separate keyspaces are provided:
// 1. PrimeValues with KeyRef
// 2. Small bins with numeric identifiers
// 3. List nodes with ListNodeId
// Ids can be used to track auxiliary values that don't map to real keys (like a page index).
// Specifically, we track page indexes when serializing small-bin pages with multiple items.
using PendingId = std::variant<uintptr_t, KeyRef, ListNodeId>;

// Separate kesypaces that are used to fetch tiered values.
using ReadId = std::variant<KeyRef, ListNodeId>;

struct ReadOptions {
  bool borrow = false;        // Request a shareable buffer when starting a string read.
  bool read_only = true;      // the value won't be modified through the decoder
  bool repack = false;        // Background bin maintenance, independent of read promotion policy.
  bool force_upload = false;  // restore the value to memory and drop its disk copy once read

  void Merge(const ReadOptions& other) {
    read_only &= other.read_only;
    repack |= other.repack;
    force_upload |= other.force_upload;
  }
};

};  // namespace dfly::tiering
