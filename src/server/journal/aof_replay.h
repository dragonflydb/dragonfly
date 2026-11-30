// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <atomic>
#include <cstdint>
#include <string_view>
#include <system_error>
#include <vector>

#include "server/journal/aof_manifest.h"

namespace dfly {

class Service;

// Where a shard's log resumes after replay.
struct AofResume {
  uint64_t seq = 0;
  uint64_t next_lsn = 1;
  // Size of the kept segments.
  size_t log_size = 0;
};

#ifdef __linux__

// Replays every shard's AOF chain from its cut in the manifest, in parallel, global commands
// meeting at the barrier, and fills resume with where each shard's log continues. Runs while the
// server is LOADING, after the manifest's base was loaded. Setting cancel stops it before the next
// record; it then returns operation_canceled. Sets needs_checkpoint if a global command ran after a
// shard's log ended: the logs disagree on it, so a base must cover the data before they resume.
std::error_code ReplayAof(std::string_view dir, const AofManifest& manifest, Service* service,
                          const std::atomic_bool* cancel, std::vector<AofResume>* resume,
                          bool* needs_checkpoint);

#else

// The chain reader needs io_uring files, so --aof is rejected before replay.
inline std::error_code ReplayAof(std::string_view dir, const AofManifest& manifest,
                                 Service* service, const std::atomic_bool* cancel,
                                 std::vector<AofResume>* resume, bool* needs_checkpoint) {
  return std::make_error_code(std::errc::not_supported);
}

#endif  // __linux__

}  // namespace dfly
