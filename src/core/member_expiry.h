// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <utility>

namespace dfly {

// The key holding a container with member TTLs, stamped on each lookup so lazy expiry inside the
// container can be journaled under it.
struct MemberOwner {
  void Set(std::string_view k, uint32_t d, bool hash, bool pause) {
    if (key != k)
      key = k;
    db = d;
    is_hash = hash;
    paused = pause;
  }

  std::string key;
  uint32_t db = 0;
  bool is_hash = false;
  bool paused = false;  // journaling would block, so expired members stay
};

// Called with each member that lazy expiry is about to delete; `last` when it empties the
// container. Returns false to keep the member. Thread local, so a server thread can journal the
// expiry where it happens. Must not yield.
using MemberExpiryHook = bool (*)(const MemberOwner& owner, std::string_view member, bool last);
inline thread_local MemberExpiryHook tl_member_expiry_hook = nullptr;

// A member the running command removes or overwrites unconditionally. Its own record does the
// same on replicas, so the hook skips it.
inline thread_local const std::string_view* tl_member_expiry_skip = nullptr;

class SkipMemberExpiry {
 public:
  explicit SkipMemberExpiry(const std::string_view& member)
      : prev_(std::exchange(tl_member_expiry_skip, &member)) {
  }

  ~SkipMemberExpiry() {
    tl_member_expiry_skip = prev_;
  }

  SkipMemberExpiry(const SkipMemberExpiry&) = delete;
  SkipMemberExpiry& operator=(const SkipMemberExpiry&) = delete;

 private:
  const std::string_view* prev_;
};

}  // namespace dfly
