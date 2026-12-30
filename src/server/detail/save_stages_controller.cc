
// Copyright 2023, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/detail/save_stages_controller.h"

#include <absl/strings/match.h>

#include <numeric>

#include "base/flags.h"
#include "base/logging.h"
#include "core/detail/gen_utils.h"
#include "server/detail/snapshot_storage.h"
#include "server/engine_shard.h"
#include "server/journal/aof_streamer.h"
#include "server/journal/journal.h"
#include "server/main_service.h"
#include "server/namespaces.h"
#include "server/script_mgr.h"
#include "server/transaction.h"
#include "strings/human_readable.h"

using namespace std;

ABSL_DECLARE_FLAG(string, dir);
ABSL_DECLARE_FLAG(string, dbfilename);

namespace dfly {
namespace detail {

using namespace util;
using absl::GetFlag;
using absl::StrCat;

namespace fs = std::filesystem;

namespace {

// Create a directory and all its parents if they don't exist.
error_code CreateDirs(fs::path dir_path) {
  error_code ec;
  fs::file_status dir_status = fs::status(dir_path, ec);
  if (ec == errc::no_such_file_or_directory) {
    fs::create_directories(dir_path, ec);
    if (!ec)
      dir_status = fs::status(dir_path, ec);
  }
  return ec;
}

// modifies 'filename' to be "filename-postfix.extension"
void SetExtension(absl::AlphaNum postfix, string_view extension, fs::path* filename) {
  filename->replace_extension();  // clear if exists
  *filename += StrCat("-", postfix, extension);
}

void ExtendDfsFilenameWithShard(int shard, string_view extension, fs::path* filename) {
  // dragonfly snapshot.
  SetExtension(absl::Dec(shard, absl::kZeroPad4), extension, filename);
}

// Closing a cloud file publishes it, so abort the upload if the save failed or Close() fails.
error_code CloseCloudFile(io::WriteFile* file, ExecutionState* cntx) {
  error_code ec = cntx->IsRunning() ? file->Close() : make_error_code(errc::operation_canceled);
  if (ec) {
    // Abort can yield, so stop other snapshots before starting cleanup.
    cntx->ReportError(ec);
    error_code abort_ec = file->Abort();
    LOG_IF(WARNING, abort_ec) << "Failed to abort snapshot upload: " << abort_ec.message();
  }
  return ec;
}

// Returns `ec`, the result of syncing `path`, or no error if the filesystem doesn't support the
// sync (EINVAL, EBADF, ENOTSUP) and this is a plain save: like Redis, it goes on without the sync.
// An AOF checkpoint fails instead, since its manifest must name a durable base.
error_code TolerateUnsupportedSync(error_code ec, const string& path, bool aof_checkpoint) {
  bool unsupported =
      ec == errc::invalid_argument || ec == errc::bad_file_descriptor || ec == errc::not_supported;
  if (!unsupported || aof_checkpoint)
    return ec;
  LOG_EVERY_T(WARNING, 60) << "Can't sync " << path
                           << ", so the snapshot may not survive a power loss: " << ec.message();
  return {};
}

}  // namespace

GenericError ValidateFilename(const fs::path& filename, bool new_version) {
  if (filename.empty()) {
    return {};
  }

  string filename_str = filename.string();
  if (filename_str.front() == '"') {
    return {
        "filename should not start with '\"', could it be that you put quotes in the flagfile?"};
  }

  bool is_cloud_path = IsCloudPath(filename_str);

  if (!filename.parent_path().empty() && !is_cloud_path) {
    return {absl::StrCat("filename may not contain directory separators (Got \"", filename.c_str(),
                         "\"). dbfilename should specify the filename without the directory")};
  }

  if (!filename.has_extension()) {
    return {};
  }

  if (new_version) {
    if (absl::EqualsIgnoreCase(filename.extension().c_str(), ".rdb")) {
      return {absl::StrCat(
          "DF snapshot format is used but '.rdb' extension was given. Use --nodf_snapshot_format "
          "or remove the filename extension.")};
    } else {
      return {absl::StrCat("DF snapshot format requires no filename extension. Got \"",
                           filename.extension().c_str(), "\"")};
    }
  }
  if (!new_version && !absl::EqualsIgnoreCase(filename.extension().c_str(), ".rdb")) {
    return {absl::StrCat("Bad filename extension \"", filename.extension().c_str(),
                         "\" for SAVE with type RDB")};
  }
  return {};
}

GenericError RdbSnapshot::Start(SaveMode save_mode, const std::string& path,
                                const RdbSaver::GlobalData& glob_data,
                                const std::string& snapshot_id) {
  if (auto err = Open(save_mode, path, snapshot_id); err)
    return err;
  return WriteHeader(glob_data);
}

GenericError RdbSnapshot::Open(SaveMode save_mode, const std::string& path,
                               const std::string& snapshot_id) {
  VLOG(1) << "Saving RDB " << path;

  CHECK_NOTNULL(snapshot_storage_);
  auto res = snapshot_storage_->OpenWriteFile(path);
  if (!res) {
    return res.error();
  }
  io_sink_.reset(*res);

  // Local files are opened with O_DIRECT.
  bool align_writes = !snapshot_storage_->IsCloud();
  saver_.reset(
      new RdbSaver(io_sink_.get(), save_mode, align_writes, snapshot_id, DflyVersion::CURRENT_VER));
  return {};
}

GenericError RdbSnapshot::WriteHeader(const RdbSaver::GlobalData& glob_data) {
  auto ec = saver_->SaveHeader(glob_data);
  if (ec) {
    cntx_->ReportError(ec);
    Close();  // Aborts the cloud upload because the save has failed.
  }
  return ec;
}

error_code RdbSnapshot::SaveBody() {
  return saver_->SaveBody(*cntx_);
}

error_code RdbSnapshot::WaitSnapshotInShard(EngineShard* shard) {
  return saver_->WaitSnapshotInShard(shard);
}

size_t RdbSnapshot::GetSaveBuffersSize() {
  CHECK(saver_);
  return saver_->GetTotalBuffersSize();
}

void RdbSnapshot::FillFreqMap() {
  saver_->FillFreqMap(&freq_map_);
}

RdbSaver::SnapshotStats RdbSnapshot::GetCurrentSnapshotProgress() const {
  CHECK(saver_);
  return saver_->GetCurrentSnapshotProgress();
}

error_code RdbSnapshot::Close() {
  error_code ec;
  io::WriteFile* file = io_sink_.get();

  // S3 implementation is stack hungry. We use a fiber to close the file to
  // avoid wasting stack space.
  auto fb = ProactorBase::me()->LaunchFiber(
      fb2::Launch::post, boost::context::fixedsize_stack{40 * 1024}, "write_file_close",
      [&] { ec = snapshot_storage_->IsCloud() ? CloseCloudFile(file, cntx_) : file->Close(); });
  fb.Join();
  return ec;
}

void RdbSnapshot::StartInShard(EngineShard* shard) {
  saver_->StartSnapshotInShard(false, cntx_, shard);
  started_shards_.fetch_add(1, memory_order_relaxed);
}

SaveStagesController::SaveStagesController(SaveStagesInputs&& inputs)
    : SaveStagesInputs{std::move(inputs)} {
  start_time_ = time(NULL);
}

SaveStagesController::~SaveStagesController() {
  if (!snapshots_.empty() && snapshots_[0].first) {
    LOG(INFO) << "Forcefully closing save controller";
    WaitAllSnapshots();
    Finalize();
  }
}

std::optional<SaveInfo> SaveStagesController::Init() {
  if (auto err = BuildFullPath(); err) {
    cntx_.ReportError(err);
    return GetSaveInfo();
  }

  if (auto err = PrepareAofCheckpoint(); err) {
    cntx_.ReportError(err);
    return GetSaveInfo();
  }

  snapshots_.resize(use_dfs_format_ ? shard_set->size() + 1 : 1);
  for (auto& [snapshot, _] : snapshots_)
    snapshot = make_unique<RdbSnapshot>(snapshot_storage_.get(), &cntx_);

  return {};
}

void SaveStagesController::Start() {
  if (use_dfs_format_)
    SaveDfs();
  else
    SaveRdb();
}

void SaveStagesController::Cancel() {
  cntx_.ReportError(make_error_code(errc::operation_canceled),
                    "Snapshot saving cancelled because server is loading");
}

void SaveStagesController::WaitAllSnapshots() {
  if (use_dfs_format_) {
    shard_set->RunBlockingInParallel([&](EngineShard* shard) { WaitSnapshotInShard(shard); });
    SaveBody(shard_set->size());
  } else {
    SaveBody(0);
  }
}

SaveInfo SaveStagesController::Finalize() {
  RunStage(&SaveStagesController::CloseCb);

  if (auto err = FinalizeFileMovement(); err) {
    cntx_.ReportError(err);
  }

  return GetSaveInfo();
}

size_t SaveStagesController::GetSaveBuffersSize() {
  std::atomic<size_t> total_bytes{0};

  auto add_snapshot_bytes = [this, &total_bytes](ShardId sid) {
    if (auto& snapshot = snapshots_[sid].first; snapshot && snapshot->HasStarted()) {
      total_bytes.fetch_add(snapshot->GetSaveBuffersSize(), memory_order_relaxed);
    }
  };

  if (!snapshots_.empty()) {
    if (use_dfs_format_) {
      shard_set->RunBriefInParallel([&](EngineShard* es) { add_snapshot_bytes(es->shard_id()); });

    } else {
      // When rdb format save is running, there is only one rdb saver instance, it is running on the
      // connection thread that runs the save command.
      add_snapshot_bytes(0);
    }
  }

  return total_bytes.load(memory_order_relaxed);
}

RdbSaver::SnapshotStats SaveStagesController::GetCurrentSnapshotProgress() const {
  if (snapshots_.empty()) {
    return {0, 0};
  }

  std::vector<RdbSaver::SnapshotStats> results(snapshots_.size());
  auto fetch = [this, &results](ShardId sid) {
    if (auto& snapshot = snapshots_[sid].first; snapshot && snapshot->HasStarted()) {
      results[sid] = snapshot->GetCurrentSnapshotProgress();
    }
  };

  if (use_dfs_format_) {
    shard_set->RunBriefInParallel([&](EngineShard* es) { fetch(es->shard_id()); });
    RdbSaver::SnapshotStats init{0, 0};
    return std::accumulate(
        results.begin(), results.end(), init, [](auto init, auto pr) -> RdbSaver::SnapshotStats {
          return {init.current_keys + pr.current_keys, init.total_keys + pr.total_keys};
        });
  }
  fetch(0);
  return results[0];
}

// In the new version (.dfs) we store a file for every shard and one more summary file.
// Summary file is always last in snapshots array.
void SaveStagesController::SaveDfs() {
  // Extend all filenames with -{sid} or -summary and append .dfs.tmp
  const string_view ext = snapshot_storage_->IsCloud() ? ".dfs" : ".dfs.tmp";
  ShardId sid = 0;
  for (auto& [_, filename] : snapshots_) {
    filename = full_path_;
    if (sid < shard_set->size())
      ExtendDfsFilenameWithShard(sid++, ext, &filename);
    else
      SetExtension("summary", ext, &filename);
  }

  absl::InsecureBitGen gen;
  std::string snapshot_id = GetRandomHex(gen, 32);

  // Open shard files before the hop: opening a cloud file is a network round trip and the hop
  // blocks every shard's queue. A cloud file must be opened on the thread that writes to it.
  shard_set->RunBlockingInParallel([&](EngineShard* shard) {
    auto& [snapshot, filename] = snapshots_[shard->shard_id()];
    if (auto err = snapshot->Open(SaveMode::SINGLE_SHARD, filename, snapshot_id); err) {
      cntx_.ReportError(err);
      snapshot.reset();
    }
  });

  // Save shard files. The summary's global data (search aliases, synonyms) is collected in the same
  // hop, so a global command like FT.ALIASADD lands either before every shard's cut or after it.
  optional<RdbSaver::GlobalData> summary_data;
  auto cb = [&](Transaction* t, EngineShard* shard) {
    if (shard->shard_id() == 0)
      summary_data.emplace(RdbSaver::GetGlobalData(service_, true));
    StartDfsShard(shard, RdbSaver::GetGlobalData(service_, false));
    return OpStatus::OK;
  };
  trans_->ScheduleSingleHop(std::move(cb));

  // Save summary file.
  auto& [summary, summary_filename] = snapshots_[shard_set->size()];
  if (auto err = summary->Start(SaveMode::SUMMARY, summary_filename, *summary_data, snapshot_id);
      err) {
    cntx_.ReportError(err);
    summary.reset();
  }
}

void SaveStagesController::StartDfsShard(EngineShard* shard,
                                         const RdbSaver::GlobalData& glob_data) {
  auto& snapshot = snapshots_[shard->shard_id()].first;
  if (!snapshot)  // Failed to open.
    return;

  if (auto err = snapshot->WriteHeader(glob_data); err) {
    snapshot.reset();
    return;
  }

  // No yield from the AOF cut to the snapshot's change listener, so every record below the cut lsn
  // is in the snapshot and every later one in the new segment.
  util::FiberAtomicGuard guard;
  TakeAofCut(shard);
  snapshot->StartInShard(shard);
}

GenericError SaveStagesController::PrepareAofCheckpoint() {
  if (!aof_checkpoint_)
    return {};
  DCHECK(use_dfs_format_);

  // Outside the save's transaction, where waiting is allowed, so the cut finds the spares.
  atomic_bool ready = true;
  shard_set->RunBlockingInParallel([&](EngineShard* shard) {
    if (!shard->aof_streamer()->WaitSpareReady())
      ready = false;
  });
  if (!ready)
    return GenericError("cannot checkpoint: an AOF segment could not be prepared");

  // {timestamp} has whole seconds, so a save in the same second would rename over the base.
  fs::path summary = full_path_;
  SetExtension("summary", ".dfs", &summary);
  if (fs::exists(summary))
    return GenericError(make_error_code(errc::file_exists),
                        StrCat(summary.string(), " already exists"));
  aof_cuts_.resize(shard_set->size());
  return {};
}

void SaveStagesController::TakeAofCut(EngineShard* shard) {
  if (!aof_checkpoint_)
    return;
  uint64_t lsn = journal::GetLsn();

  // PrepareAofCheckpoint() waited for the spare.
  if (optional<uint64_t> seq = shard->aof_streamer()->Rotate(); seq)
    aof_cuts_[shard->shard_id()] = {*seq, lsn};
  else
    cntx_.ReportError(GenericError("cannot checkpoint: no AOF spare segment"));
}

error_code SaveStagesController::SyncSnapshotFiles() {
  for (const auto& [_, filename] : snapshots_) {
    const string path = filename.string();
    error_code ec =
        TolerateUnsupportedSync(snapshot_storage_->SyncFile(path), path, aof_checkpoint_);
    if (ec) {
      cntx_.ReportError(GenericError(ec, StrCat("Failed to sync ", path)));
      return ec;
    }
  }
  return {};
}

// Save a single rdb file
void SaveStagesController::SaveRdb() {
  auto& [snapshot, filename] = snapshots_.front();

  filename = full_path_;
  if (!filename.has_extension())
    filename += ".rdb";
  if (!snapshot_storage_->IsCloud())
    filename += ".tmp";

  // RDB is a summary file (contains all global data)
  if (auto err =
          snapshot->Start(SaveMode::RDB, filename, RdbSaver::GetGlobalData(service_, true), "");
      err) {
    cntx_.ReportError(err);
    snapshot.reset();
    return;
  }

  auto cb = [snapshot = snapshot.get()](Transaction* t, EngineShard* shard) {
    snapshot->StartInShard(shard);
    return OpStatus::OK;
  };
  trans_->ScheduleSingleHop(std::move(cb));
}

uint32_t SaveStagesController::GetCurrentSaveDuration() {
  return time(nullptr) - start_time_;
}

SaveInfo SaveStagesController::GetSaveInfo() {
  SaveInfo info;
  info.save_time = start_time_;
  info.duration_sec = GetCurrentSaveDuration();

  if (auto err = cntx_.GetError(); err) {
    info.error = err;
    return info;
  }

  fs::path resulting_path = full_path_;
  if (use_dfs_format_)
    SetExtension("summary", ".dfs", &resulting_path);
  else if (!resulting_path.has_extension())
    resulting_path += ".rdb";  // full_path_ never carries .tmp; mirror SaveRdb's on-disk name

  LOG(INFO) << "Saving " << resulting_path << " finished after "
            << strings::HumanReadableElapsedTime(info.duration_sec);

  info.freq_map.clear();
  for (const auto& k_v : rdb_name_map_) {
    info.freq_map.emplace_back(k_v);
  }

  info.file_name = resulting_path.generic_string();

  return info;
}

// Remove .tmp extension or delete files in case of error
GenericError SaveStagesController::FinalizeFileMovement() {
  if (snapshot_storage_->IsCloud())
    return {};
  DVLOG(1) << "FinalizeFileMovement start";

  bool has_error = bool(cntx_.GetError());

  // The last file is the one LoadPath() finds. Must precede the sync, which persists the time too.
  if (!has_error) {
    const string path = snapshots_.back().second.string();
    error_code mark_ec = snapshot_storage_->MarkNewest(path, GetFlag(FLAGS_dbfilename));
    LOG_IF(WARNING, mark_ec) << "Can't order " << path
                             << " after the existing snapshots: " << mark_ec.message();
  }

  // The files must be durable before the renames publish them. A failed sync fails the save,
  // unless TolerateUnsupportedSync() lets a plain save go on without it.
  if (!has_error && SyncSnapshotFiles())
    has_error = true;

  std::error_code ec;
  for (const auto& [_, filename] : snapshots_) {
    if (has_error) {
      filesystem::remove(filename, ec);
    } else {
      filesystem::rename(filename, fs::path{filename}.replace_extension(""), ec);
    }
    if (ec)
      break;
  }
  GenericError result(ec);

  // The renames must be durable before the save replies, and before an AOF manifest names the
  // base. A failure is handled as above, but the renamed files stay in place.
  if (!has_error && !ec) {
    const string dir =
        full_path_.has_parent_path() ? full_path_.parent_path().string() : string{"."};
    error_code dir_ec =
        TolerateUnsupportedSync(snapshot_storage_->SyncDir(dir), dir, aof_checkpoint_);
    if (dir_ec)
      result = GenericError(dir_ec, StrCat("Failed to sync directory ", dir));
  }
  DVLOG(1) << "FinalizeFileMovement end";
  return result;
}

// Build full path: get dir, try creating dirs, get filename with placeholder
GenericError SaveStagesController::BuildFullPath() {
  fs::path dir_path = cloud_uri_.empty() ? GetFlag(FLAGS_dir) : cloud_uri_;
  if (!dir_path.empty() && cloud_uri_.empty() && !IsCloudPath(GetFlag(FLAGS_dir))) {
    if (auto ec = CreateDirs(dir_path); ec)
      return {ec, "Failed to create directories"};
  }

  fs::path filename = basename_.empty() ? GetFlag(FLAGS_dbfilename) : basename_;
  if (filename.empty())
    return {"filename is not specified"};

  if (auto err = ValidateFilename(filename, use_dfs_format_); err)
    return err;

  SubstituteFilenamePlaceholders(
      &filename, {.ts = "%Y-%m-%dT%H:%M:%S", .year = "%Y", .month = "%m", .day = "%d"});

  tm time_tm;
  localtime_r(&start_time_, &time_tm);
  string src_format = filename.string();
  string dest_buf(src_format.size() + 128, '\0');
  size_t len = strftime(dest_buf.data(), dest_buf.size(), src_format.c_str(), &time_tm);
  if (len == 0)
    return {"invalid dbfilename format"};
  dest_buf.resize(len);

  full_path_ = dir_path / dest_buf;

  return {};
}

void SaveStagesController::SaveBody(unsigned index) {
  CHECK(!use_dfs_format_ || index == shard_set->size());  // used in rdb and df summary file
  if (auto& snapshot = snapshots_[index].first; snapshot && snapshot->HasStarted()) {
    if (auto ec = snapshot->SaveBody(); ec)
      cntx_.ReportError(ec);
  }
}

void SaveStagesController::WaitSnapshotInShard(EngineShard* shard) {
  if (auto& snapshot = snapshots_[shard->shard_id()].first; snapshot && snapshot->HasStarted()) {
    if (auto ec = snapshot->WaitSnapshotInShard(shard); ec)
      cntx_.ReportError(ec);
  }
}

void SaveStagesController::CloseCb(unsigned index) {
  if (auto& snapshot = snapshots_[index].first; snapshot && snapshot->HasStarted()) {
    snapshot->FillFreqMap();
    if (auto ec = snapshot->Close(); ec)
      cntx_.ReportError(ec);

    unique_lock lk{rdb_name_map_mu_};
    for (const auto& k_v : snapshot->freq_map())
      rdb_name_map_[RdbTypeName(k_v.first)] += k_v.second;
    lk.unlock();
    snapshot.reset();
  }

  if (auto* es = EngineShard::tlocal(); use_dfs_format_ && es)
    namespaces->GetDefaultNamespace().GetDbSlice(es->shard_id()).ResetUpdateEvents();
}

void SaveStagesController::RunStage(void (SaveStagesController::*cb)(unsigned)) {
  if (use_dfs_format_) {
    shard_set->RunBlockingInParallel([&](EngineShard* es) { (this->*cb)(es->shard_id()); });
    (this->*cb)(shard_set->size());
  } else {
    (this->*cb)(0);
  }
}

}  // namespace detail
}  // namespace dfly
