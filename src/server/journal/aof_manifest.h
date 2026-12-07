// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "io/io.h"

namespace dfly {

inline constexpr uint32_t kAofManifestVersion = 1;
inline constexpr std::string_view kAofManifestName = "appendonly.manifest";

// Basename of the base an automatic checkpoint writes: appendonly-base-<ckpt>-summary.dfs and one
// appendonly-base-<ckpt>-NNNN.dfs per shard. The AOF owns these files and deletes them once unused.
std::string AofOwnedBaseName(uint64_t checkpoint_id);

// Names the base and where each shard's log starts after it.
struct AofManifest {
  enum class State : uint8_t {
    // First start in progress: on startup, delete the other AOF files and bootstrap again.
    kBootstrapping,
    kActive,
    // A replica's full sync replaces the data the base and log hold: on startup, load nothing and
    // keep the files until a checkpoint commits a new base.
    kRebasing,
  };

  struct Cut {
    // First segment to read.
    uint64_t seq = 0;
    // First record not in the base.
    uint64_t lsn = 0;

    bool operator==(const Cut&) const = default;
  };

  State state = State::kBootstrapping;
  uint64_t checkpoint_id = 0;
  // AOF-owned bases are deleted once superseded; user dumps never are.
  bool base_owned = false;
  // TODO: only DFS for now. Relative to --dir; empty without a base.
  std::string base_path;
  // Indexed by shard id; its size is the shard count.
  std::vector<Cut> cuts;

  bool operator==(const AofManifest&) const = default;
};

std::string EncodeAofManifest(const AofManifest& manifest);
io::Result<AofManifest> DecodeAofManifest(std::string_view text);

// Replaces the manifest atomically: tmp file -> fdatasync -> rename -> fsync dir.
std::error_code WriteAofManifest(std::string_view dir, const AofManifest& manifest);

// ENOENT if there is none.
io::Result<AofManifest> ReadAofManifest(std::string_view dir);

// Paths of the AOF files in dir: the manifest, the segments, owned bases and their leftovers.
io::Result<std::vector<std::string>> ListAofFiles(std::string_view dir);

// Deletes every AOF file but the manifest, to redo an interrupted bootstrap.
std::error_code RemoveAofFilesExceptManifest(std::string_view dir);

// Deletes the files of AofOwnedBaseName(checkpoint_id), left by a checkpoint whose manifest commit
// failed. Touches nothing else, so it is safe while saves or spare segments are being written.
std::error_code RemoveAofOwnedBase(std::string_view dir, uint64_t checkpoint_id);

struct AofGcOptions {
  // Only at startup: while the server runs, a tmp file may be a spare segment being prepared.
  bool remove_tmp = false;

  // Discarded segments are kept until the next checkpoint commits.
  bool remove_discarded = false;
};

// Deletes the segments below each shard's cut or of shard ids without a cut, and owned bases the
// manifest does not name. No chain replays a shard id without a cut. Such segments are left when
// fewer shards load the AOF (the old shards' segments, once the checkpoint commits), or when more
// shards load it and crash before the checkpoint commits (the new shards' empty segments).
std::error_code CollectAofGarbage(std::string_view dir, const AofManifest& manifest,
                                  AofGcOptions opts);

// Renames to *.discarded each segment whose header has another shard count than the manifest:
// the empty leftover of a shard count change that crashed before its checkpoint committed.
std::error_code DiscardMismatchedShardCountSegments(std::string_view dir,
                                                    const AofManifest& manifest);

}  // namespace dfly
