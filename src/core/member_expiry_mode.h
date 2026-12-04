// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <cstdint>

namespace dfly {

// Whether hash and set containers on this thread delete expired members lazily. A replica keeps
// them until the master's HDEL/SREM arrives, as the master decides expiry by its own clock.
enum class MemberExpiryMode : uint8_t {
  kDelete,
  kKeep,  // keep and show them: the master's replicated writes saw them alive
  kHide,  // keep them, but reads skip them: client reads on a replica
};

extern thread_local MemberExpiryMode tl_member_expiry_mode;

inline bool MemberExpiryDeletes() {
  return tl_member_expiry_mode == MemberExpiryMode::kDelete;
}

inline bool MemberExpiryHides() {
  return tl_member_expiry_mode == MemberExpiryMode::kHide;
}

// Hides kept expired members for its lifetime; does nothing unless the thread keeps them.
class MemberHideScope {
 public:
  explicit MemberHideScope(bool hide) : prev_(tl_member_expiry_mode) {
    if (hide && prev_ == MemberExpiryMode::kKeep)
      tl_member_expiry_mode = MemberExpiryMode::kHide;
  }

  ~MemberHideScope() {
    tl_member_expiry_mode = prev_;
  }

  MemberHideScope(const MemberHideScope&) = delete;
  MemberHideScope& operator=(const MemberHideScope&) = delete;

 private:
  MemberExpiryMode prev_;
};

// The TTL left until `expire_at` for KEEPTTL. A kept member may already be past it, and then it
// keeps the shortest TTL instead of wrapping around.
inline uint32_t RemainingTtl(uint32_t expire_at, uint32_t now) {
  return expire_at > now ? expire_at - now : 1;
}

}  // namespace dfly
