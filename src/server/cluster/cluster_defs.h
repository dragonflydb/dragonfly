// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "facade/cmd_arg_parser.h"
#include "facade/facade_types.h"
#include "server/cluster_support.h"

namespace dfly::cluster {

// A SlotId validated to be within [0, kMaxSlotNum], usable directly with CmdArgParser::Next().
using ParsedSlotId = facade::FInt<SlotId{0}, SlotId{kMaxSlotNum}>;

struct SlotRange {
  static constexpr SlotId kMaxSlotId = 0x3FFF;
  SlotId start = 0;
  SlotId end = 0;

  std::strong_ordering operator<=>(const SlotRange&) const noexcept = default;

  bool IsValid() const noexcept {
    return start <= end && start <= kMaxSlotId && end <= kMaxSlotId;
  }

  bool Contains(SlotId id) const noexcept {
    return id >= start && id <= end;
  }

  bool Overlaps(SlotRange other) const noexcept {
    return start <= other.end && other.start <= end;
  }

  std::string ToString() const;
};

class SlotRanges {
 public:
  SlotRanges() = default;
  explicit SlotRanges(std::vector<SlotRange> ranges);

  bool Contains(SlotId id) const noexcept {
    for (const auto& sr : ranges_) {
      if (sr.Contains(id))
        return true;
    }
    return false;
  }

  // True iff `r` lies entirely within a single range of *this. Expects r.IsValid().
  bool Contains(SlotRange r) const noexcept {
    for (const auto& sr : ranges_) {
      if (sr.start <= r.start && r.end <= sr.end)
        return true;
    }
    return false;
  }

  size_t Size() const noexcept {
    return ranges_.size();
  }

  bool Empty() const noexcept {
    return ranges_.empty();
  }

  void Merge(const SlotRanges& sr);

  bool operator==(const SlotRanges& r) const noexcept {
    return ranges_ == r.ranges_;
  }

  std::string ToString() const;

  auto begin() const noexcept {
    return ranges_.cbegin();
  }

  auto end() const noexcept {
    return ranges_.cend();
  }

 private:
  std::vector<SlotRange> ranges_;
};

struct ClusterNodeInfo {
  std::string id;
  std::string ip;
  uint16_t port = 0;

  bool operator==(const ClusterNodeInfo& r) const noexcept {
    return port == r.port && ip == r.ip && id == r.id;
  }

  bool operator<(const ClusterNodeInfo& r) const noexcept {
    return id < r.id;
  }
};

enum class NodeHealth : std::uint8_t { FAIL, LOADING, ONLINE, HIDDEN };
std::string_view ToString(NodeHealth nh);

struct ClusterExtendedNodeInfo : ClusterNodeInfo {
  NodeHealth health = NodeHealth::ONLINE;
  bool operator==(const ClusterExtendedNodeInfo& r) const noexcept {
    return health == r.health && ClusterNodeInfo::operator==(r);
  }
};

struct MigrationInfo {
  SlotRanges slot_ranges;
  ClusterNodeInfo node_info;

  // Set by the cluster manager to freeze the migration: an unfinished migration stops and keeps
  // the slots on the source, a finished one keeps them on the target. Not part of the migration
  // identity - see IsSameMigration().
  bool paused = false;

  bool operator==(const MigrationInfo& r) const noexcept {
    return IsSameMigration(r) && paused == r.paused;
  }

  // True if both describe the same migration, possibly with different pause flags.
  bool IsSameMigration(const MigrationInfo& r) const noexcept {
    return node_info == r.node_info && slot_ranges == r.slot_ranges;
  }

  bool operator<(const MigrationInfo& r) const noexcept {
    return node_info < r.node_info;
  }

  std::string ToString() const;
};

struct ClusterShardInfo {
  SlotRanges slot_ranges;
  ClusterExtendedNodeInfo master;
  std::vector<ClusterExtendedNodeInfo> replicas;
  std::vector<MigrationInfo> migrations;

  bool operator==(const ClusterShardInfo& r) const;

  bool operator<(const ClusterShardInfo& r) const noexcept {
    return master < r.master;
  }
};

class ClusterShardInfos {
 public:
  ClusterShardInfos() = default;
  ClusterShardInfos(std::vector<ClusterShardInfo> infos);
  ClusterShardInfos(ClusterShardInfo info) : infos_({info}) {
  }

  auto begin() const noexcept {
    return infos_.cbegin();
  }

  auto end() const noexcept {
    return infos_.cend();
  }

  auto begin() noexcept {
    return infos_.begin();
  }

  auto end() noexcept {
    return infos_.end();
  }

  auto size() const noexcept {
    return infos_.size();
  }

  bool empty() const noexcept {
    return infos_.empty();
  }

  bool operator==(const ClusterShardInfos& r) const noexcept {
    return infos_ == r.infos_;
  }

  bool operator!=(const ClusterShardInfos& r) const noexcept {
    return infos_ != r.infos_;
  }

  auto Unwrap() const {
    return infos_;
  }

 private:
  std::vector<ClusterShardInfo> infos_;
};

// MigrationState constants are ordered in state changing order, except C_PAUSED that GetState()
// reports instead of the state while an unfinished migration is paused.
enum class MigrationState : uint8_t {
  C_CONNECTING,
  C_SYNC,
  C_ERROR,
  C_FINISHED,
  C_FATAL,
  C_PAUSED
};

// Errors during slot migration
static constexpr std::string_view kUnknownMigration = "UNKNOWN_MIGRATION";
static constexpr std::string_view kIncomingMigrationOOM = "INCOMING_MIGRATION_OOM";
// Target replies with it when the migration is paused in its config and wasn't finished.
static constexpr std::string_view kMigrationPaused = "MIGRATION_PAUSED";

// return error message if slot doesn't belong to this node
facade::ErrorReply SlotOwnershipError(SlotId slot_id);

}  // namespace dfly::cluster
