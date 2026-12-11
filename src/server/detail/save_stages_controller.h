
// Copyright 2023, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <filesystem>

#include "io/file.h"
#include "server/journal/aof_manifest.h"
#include "server/rdb_save.h"
#include "util/fibers/fiberqueue_threadpool.h"

namespace dfly {

class Transaction;
class Service;

namespace detail {

class SnapshotStorage;

struct SaveInfo {
  time_t save_time = 0;  // epoch time in seconds.
  uint32_t duration_sec = 0;
  std::string file_name;
  std::vector<std::pair<std::string_view, size_t>> freq_map;  // RDB_TYPE_xxx -> count mapping.
  GenericError error;
};

struct SaveStagesInputs {
  bool use_dfs_format_;
  std::string_view cloud_uri_;
  std::string_view basename_;
  Transaction* trans_;
  Service* service_;
  std::shared_ptr<SnapshotStorage> snapshot_storage_;
  // true if the command that triggered this flow is bgsave. false otherwise.
  bool is_bg_save_;
  // A local DFS save under --aof: it becomes the AOF checkpoint.
  bool aof_checkpoint_ = false;

  // An automatic checkpoint: its base is owned by the AOF, which deletes it once unused.
  bool aof_owned_base_ = false;
};

class RdbSnapshot {
 public:
  RdbSnapshot(SnapshotStorage* snapshot_storage, ExecutionState* cntx)
      : snapshot_storage_{snapshot_storage}, cntx_{cntx} {
  }

  // Open + WriteHeader.
  GenericError Start(SaveMode save_mode, const string& path, const RdbSaver::GlobalData& glob_data,
                     const std::string& snapshot_id);

  // Opens the file. May block on network I/O for cloud storage.
  GenericError Open(SaveMode save_mode, const string& path, const std::string& snapshot_id);

  // Writes the header to an opened file. Closes the file on failure.
  GenericError WriteHeader(const RdbSaver::GlobalData& glob_data);
  void StartInShard(EngineShard* shard);

  error_code SaveBody();
  error_code WaitSnapshotInShard(EngineShard* shard);
  void FillFreqMap();
  error_code Close();
  size_t GetSaveBuffersSize();

  RdbSaver::SnapshotStats GetCurrentSnapshotProgress() const;

  const RdbTypeFreqMap& freq_map() const {
    return freq_map_;
  }

  bool HasStarted() const {
    return started_shards_.load(std::memory_order_relaxed) > 0 ||
           (saver_ && saver_->Mode() == SaveMode::SUMMARY);
  }

 private:
  SnapshotStorage* snapshot_storage_ = nullptr;

  std::atomic_uint32_t started_shards_ = 0;

  unique_ptr<io::WriteFile> io_sink_;
  unique_ptr<RdbSaver> saver_;
  RdbTypeFreqMap freq_map_;

  ExecutionState* cntx_;
};

struct SaveStagesController : public SaveStagesInputs {
  explicit SaveStagesController(SaveStagesInputs&& input);
  // Objects of this class are used concurrently. Call this function
  // in a mutually exlusive context to avoid data races.
  // Also call this function before any call to `WaitAllSnapshots`
  // Returns empty optional on success and SaveInfo on failure
  std::optional<SaveInfo> Init();
  void Start();

  // Stops serialization even if initialization is still in progress. Thread safe.
  void Cancel();

  ~SaveStagesController();

  // Safe to call and no locks required
  void WaitAllSnapshots();

  // Call this function after you `WaitAllSnapshots`to finalize the chore.
  // Performs cleanup of the object internally.
  SaveInfo Finalize();
  size_t GetSaveBuffersSize();
  uint32_t GetCurrentSaveDuration();
  RdbSaver::SnapshotStats GetCurrentSnapshotProgress() const;

  bool IsBgSave() const {
    return is_bg_save_;
  }

  // The checkpoint's cut on each shard.
  const std::vector<AofManifest::Cut>& aof_cuts() const {
    return aof_cuts_;
  }

 private:
  // In the new version (.dfs) we store a file for every shard and one more summary file.
  // Summary file is always last in snapshots array.
  void SaveDfs();

  // Write the header and start serializing an opened dfs shard file.
  void StartDfsShard(EngineShard* shard, const RdbSaver::GlobalData& glob_data);
  void SaveSnashot(EngineShard* shard);
  void WaitSnapshotInShard(EngineShard* shard);

  // Save a single rdb file
  void SaveRdb();

  SaveInfo GetSaveInfo();

  // Remove .tmp extension or delete files in case of error
  GenericError FinalizeFileMovement();

  // Syncs the local snapshot files, so they are durable before the renames publish them.
  std::error_code SyncSnapshotFiles();

  // The AOF checkpoint steps; no-ops for other saves.
  // Waits for every shard's AOF spare and checks that the save cannot rename over the base.
  GenericError PrepareAofCheckpoint();

  // Rotates the shard's AOF at the snapshot's start; never yields.
  void TakeAofCut(EngineShard* shard);

  // Build full path: get dir, try creating dirs, get filename with placeholder
  GenericError BuildFullPath();

  void SaveBody(unsigned index);

  void CloseCb(unsigned index);

  void RunStage(void (SaveStagesController::*cb)(unsigned));

  time_t start_time_;
  std::filesystem::path full_path_;

  ExecutionState cntx_;
  std::vector<std::pair<std::unique_ptr<RdbSnapshot>, std::filesystem::path>> snapshots_;

  absl::flat_hash_map<string_view, size_t> rdb_name_map_;
  util::fb2::Mutex rdb_name_map_mu_;

  std::vector<AofManifest::Cut> aof_cuts_;
};

GenericError ValidateFilename(const std::filesystem::path& filename, bool new_version);

}  // namespace detail
}  // namespace dfly
