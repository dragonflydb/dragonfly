// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <string_view>

namespace dfly {

// Called with each member that lazy expiry is about to delete, and the container holding it. Thread
// local, so a server thread can journal the expiry where it happens. Must not yield.
using MemberExpiryHook = void (*)(const void* container, std::string_view member);
inline thread_local MemberExpiryHook tl_member_expiry_hook = nullptr;

}  // namespace dfly
