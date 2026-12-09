// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/journal/aof_manifest.h"

#include <absl/cleanup/cleanup.h>
#include <absl/crc/crc32c.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <fcntl.h>
#include <linux/io_uring.h>
#include <stdio.h>
#include <unistd.h>

#include <algorithm>

#include "base/logging.h"
#include "io/file_util.h"
#include "server/error.h"
#include "server/journal/aof.h"
#include "server/journal/aof_segment_writer.h"
#include "util/fibers/uring_file.h"

namespace dfly {

using namespace std;
using nonstd::make_unexpected;

// Example:
//   dfaof-manifest 1
//   state active
//   checkpoint 3
//   base dfs owned dump-base-3.dfs     (or "base dfs user <path>", or "base none")
//   shard_count 2
//   cut 0 5 1234                       (shard id, cut_seq, cut_lsn)
//   cut 1 7 1300
//   crc32c 1a2b3c4d                    (over every byte before this line)
//
// The path is last on its line, so it may contain spaces.

namespace {

constexpr string_view kMagic = "dfaof-manifest";

string_view FormatState(AofManifest::State state) {
  switch (state) {
    case AofManifest::State::kBootstrapping:
      return "bootstrapping";
    case AofManifest::State::kActive:
      return "active";
    case AofManifest::State::kRebasing:
      return "rebasing";
  }
  return "";
}

// The value of a "<key> <value>" line, or nullopt if the line has another key.
optional<string_view> ParseValue(string_view line, string_view key) {
  if (!absl::ConsumePrefix(&line, key) || !absl::ConsumePrefix(&line, " "))
    return nullopt;
  return line;
}

template <typename T> bool ParseNumValue(string_view line, string_view key, T* out) {
  optional<string_view> val = ParseValue(line, key);
  return val && absl::SimpleAtoi(*val, out);
}

bool ParseState(string_view val, AofManifest::State* state) {
  if (val == "active")
    *state = AofManifest::State::kActive;
  else if (val == "bootstrapping")
    *state = AofManifest::State::kBootstrapping;
  else if (val == "rebasing")
    *state = AofManifest::State::kRebasing;
  else
    return false;
  return true;
}

bool ParseBase(string_view val, AofManifest* m) {
  if (val == "none")
    return true;
  vector<string_view> parts = absl::StrSplit(val, absl::MaxSplits(' ', 2));
  if (parts.size() != 3 || parts[2].empty())
    return false;
  // TODO: only DFS bases for now; the format token leaves room for RDB.
  if (parts[0] != "dfs")
    return false;
  if (parts[1] != "owned" && parts[1] != "user")
    return false;
  m->base_owned = parts[1] == "owned";
  m->base_path = parts[2];
  return true;
}

bool ParseCut(string_view val, uint32_t shard_id, AofManifest::Cut* cut) {
  vector<string_view> parts = absl::StrSplit(val, ' ');
  uint32_t sid = 0;
  return parts.size() == 3 && absl::SimpleAtoi(parts[0], &sid) && sid == shard_id &&
         absl::SimpleAtoi(parts[1], &cut->seq) && absl::SimpleAtoi(parts[2], &cut->lsn);
}

error_code ReportBadManifest(string_view what) {
  error_code ec = make_error_code(AofError::kBadManifest);
  LOG(ERROR) << ec.message() << ": " << what;
  return ec;
}

error_code LastErrno() {
  return {errno, system_category()};
}

string_view GetBaseName(string_view path) {
  return path.substr(path.rfind('/') + 1);
}

constexpr string_view kOwnedBasePrefix = "appendonly-base-";

// An owned base's summary or shard file: appendonly-base-<ckpt>-summary.dfs or -NNNN.dfs.
bool IsOwnedBaseFileName(string_view name) {
  if (!absl::ConsumePrefix(&name, kOwnedBasePrefix))
    return false;
  size_t dash = name.find('-');
  uint64_t ckpt;
  if (dash == string_view::npos || !absl::SimpleAtoi(name.substr(0, dash), &ckpt))
    return false;
  name.remove_prefix(dash + 1);
  if (name == "summary.dfs")
    return true;
  uint32_t sid;
  return name.size() == 8 && absl::ConsumeSuffix(&name, ".dfs") && absl::SimpleAtoi(name, &sid);
}

// Only our names: other tools' files may share the appendonly prefix in --dir.
bool IsAofFileName(string_view name) {
  if (!absl::ConsumeSuffix(&name, ".tmp"))
    absl::ConsumeSuffix(&name, ".discarded");
  uint32_t sid;
  uint64_t seq;
  return name == kAofManifestName || AofSegmentWriter::ParseSegmentName(name, &sid, &seq) ||
         IsOwnedBaseFileName(name);
}

// A file of the base the manifest names, owned or not: GC never deletes it.
bool IsCurrentBaseFile(string_view name, const AofManifest& manifest) {
  if (manifest.base_path.empty())
    return false;
  string_view prefix = manifest.base_path;
  absl::ConsumeSuffix(&prefix, "summary.dfs");
  return name.starts_with(prefix);
}

// Deletes the files and makes the deletions durable.
error_code RemoveFiles(string_view dir, const vector<string>& paths) {
  for (const string& path : paths) {
    LOG(INFO) << "Removing AOF file " << path;
    RETURN_ON_ERR(util::fb2::Unlink(path.c_str()));
  }
  return paths.empty() ? error_code{} : AofSyncDir(string(dir));
}

}  // namespace

string AofOwnedBaseName(uint64_t checkpoint_id) {
  return absl::StrCat(kOwnedBasePrefix, checkpoint_id);
}

string EncodeAofManifest(const AofManifest& m) {
  DCHECK_EQ(m.base_path.find('\n'), string::npos);
  string out = absl::StrCat(kMagic, " ", kAofManifestVersion, "\n");
  absl::StrAppend(&out, "state ", FormatState(m.state), "\n");
  absl::StrAppend(&out, "checkpoint ", m.checkpoint_id, "\n");
  if (m.base_path.empty()) {
    absl::StrAppend(&out, "base none\n");
  } else {
    absl::StrAppend(&out, "base dfs ", m.base_owned ? "owned" : "user", " ", m.base_path, "\n");
  }
  absl::StrAppend(&out, "shard_count ", m.cuts.size(), "\n");
  for (size_t i = 0; i < m.cuts.size(); ++i)
    absl::StrAppend(&out, "cut ", i, " ", m.cuts[i].seq, " ", m.cuts[i].lsn, "\n");
  uint32_t crc = static_cast<uint32_t>(absl::ComputeCrc32c(out));
  absl::StrAppend(&out, "crc32c ", absl::Hex(crc, absl::kZeroPad8), "\n");
  return out;
}

io::Result<AofManifest> DecodeAofManifest(string_view text) {
  // Every line ends with a newline, so the last element is empty.
  vector<string_view> lines = absl::StrSplit(text, '\n');
  if (lines.size() < 2 || !lines.back().empty())
    return make_unexpected(ReportBadManifest("truncated"));
  lines.pop_back();

  // The crc line is last and covers every byte before it.
  string_view crc_line = lines.back();
  lines.pop_back();
  optional<string_view> crc_hex = ParseValue(crc_line, "crc32c");
  uint32_t crc;
  if (!crc_hex || !absl::SimpleHexAtoi(*crc_hex, &crc))
    return make_unexpected(ReportBadManifest("bad crc32c line"));
  string_view body = text.substr(0, text.size() - crc_line.size() - 1);
  if (crc != static_cast<uint32_t>(absl::ComputeCrc32c(body)))
    return make_unexpected(ReportBadManifest("crc32c mismatch"));

  // Fixed order: the header lines, then one cut line per shard.
  constexpr size_t kHeaderLines = 5;
  if (lines.size() < kHeaderLines)
    return make_unexpected(ReportBadManifest("truncated"));
  uint32_t version;
  if (!ParseNumValue(lines[0], kMagic, &version))
    return make_unexpected(ReportBadManifest("not a manifest"));
  if (version != kAofManifestVersion)
    return make_unexpected(make_error_code(AofError::kManifestVersion));

  AofManifest m;
  optional<string_view> state = ParseValue(lines[1], "state");
  if (!state || !ParseState(*state, &m.state))
    return make_unexpected(ReportBadManifest("bad state"));
  if (!ParseNumValue(lines[2], "checkpoint", &m.checkpoint_id))
    return make_unexpected(ReportBadManifest("bad checkpoint"));
  optional<string_view> base = ParseValue(lines[3], "base");
  if (!base || !ParseBase(*base, &m))
    return make_unexpected(ReportBadManifest("bad base"));
  uint32_t shard_count;
  if (!ParseNumValue(lines[4], "shard_count", &shard_count) || shard_count == 0 ||
      lines.size() != kHeaderLines + shard_count)
    return make_unexpected(ReportBadManifest("bad shard_count"));
  m.cuts.resize(shard_count);
  for (uint32_t i = 0; i < shard_count; ++i) {
    optional<string_view> cut = ParseValue(lines[kHeaderLines + i], "cut");
    if (!cut || !ParseCut(*cut, i, &m.cuts[i]))
      return make_unexpected(ReportBadManifest(absl::StrCat("bad cut of shard ", i)));
  }
  return m;
}

error_code WriteAofManifest(string_view dir, const AofManifest& manifest) {
  string path = absl::StrCat(dir, "/", kAofManifestName);
  string tmp_path = absl::StrCat(path, ".tmp");
  string text = EncodeAofManifest(manifest);

  auto file = util::fb2::OpenLinux(tmp_path, O_CREAT | O_WRONLY | O_TRUNC, 0644 /* rw-r--r-- */);
  if (!file)
    return file.error();

  // On failure, drop the tmp file: the old manifest stays in place until the rename.
  absl::Cleanup remove_tmp = [&] { std::ignore = util::fb2::Unlink(tmp_path.c_str()); };
  RETURN_ON_ERR((*file)->Write(io::Buffer(text), 0, 0));
  RETURN_ON_ERR((*file)->FSync(IORING_FSYNC_DATASYNC));
  RETURN_ON_ERR((*file)->Close());
  if (rename(tmp_path.c_str(), path.c_str()) != 0)
    return LastErrno();
  std::move(remove_tmp).Cancel();
  return AofSyncDir(string(dir));
}

io::Result<vector<string>> ListAofFiles(string_view dir) {
  auto files = io::StatFiles(absl::StrCat(dir, "/appendonly*"));
  if (!files)
    return make_unexpected(files.error());
  vector<string> paths;
  for (const auto& file : *files) {
    if (IsAofFileName(GetBaseName(file.name)))
      paths.push_back(file.name);
  }
  return paths;
}

error_code RemoveAofFilesExceptManifest(string_view dir) {
  io::Result<vector<string>> files = ListAofFiles(dir);
  if (!files)
    return files.error();
  erase_if(*files, [](const string& path) { return GetBaseName(path) == kAofManifestName; });
  return RemoveFiles(dir, *files);
}

error_code RemoveAofOwnedBase(string_view dir, uint64_t checkpoint_id) {
  io::Result<vector<string>> files = ListAofFiles(dir);
  if (!files)
    return files.error();
  string prefix = absl::StrCat(AofOwnedBaseName(checkpoint_id), "-");
  erase_if(*files, [&prefix](const string& path) {
    string_view name = GetBaseName(path);
    return !name.starts_with(prefix) || !IsOwnedBaseFileName(name);
  });
  return RemoveFiles(dir, *files);
}

error_code CollectAofGarbage(string_view dir, const AofManifest& manifest, AofGcOptions opts) {
  io::Result<vector<string>> files = ListAofFiles(dir);
  if (!files)
    return files.error();
  vector<string> garbage;
  for (const string& path : *files) {
    string_view name = GetBaseName(path);
    uint32_t sid;
    uint64_t seq;
    if ((opts.remove_tmp && name.ends_with(".tmp")) ||
        (opts.remove_discarded && name.ends_with(".discarded")) ||
        (AofSegmentWriter::ParseSegmentName(name, &sid, &seq) &&
         (sid >= manifest.cuts.size() || seq < manifest.cuts[sid].seq)) ||
        (IsOwnedBaseFileName(name) && !IsCurrentBaseFile(name, manifest))) {
      garbage.push_back(path);
    }
  }
  return RemoveFiles(dir, garbage);
}

error_code DiscardMismatchedShardCountSegments(string_view dir, const AofManifest& manifest) {
  io::Result<vector<string>> files = ListAofFiles(dir);
  if (!files)
    return files.error();

  // Highest seq first, as Repair() does, so an interrupted pass leaves each chain contiguous.
  vector<pair<uint64_t, string>> mismatched;
  for (const string& path : *files) {
    uint32_t sid;
    uint64_t seq;
    if (!AofSegmentWriter::ParseSegmentName(GetBaseName(path), &sid, &seq) ||
        sid >= manifest.cuts.size() || seq < manifest.cuts[sid].seq) {
      continue;
    }
    auto file = util::fb2::OpenLinux(path, O_RDONLY, 0);
    if (!file)
      return file.error();
    string hdr_bytes(kAofSegmentHeaderSize, '\0');
    iovec v{hdr_bytes.data(), hdr_bytes.size()};
    RETURN_ON_ERR((*file)->Read(&v, 1, 0, 0));

    // An invalid header is the chain reader's to report.
    auto hdr = DecodeAofSegmentHeader(hdr_bytes);
    if (hdr && hdr->shard_count != manifest.cuts.size())
      mismatched.emplace_back(seq, path);
  }
  sort(mismatched.rbegin(), mismatched.rend());
  for (const auto& [seq, path] : mismatched) {
    LOG(WARNING) << "Discarding AOF segment " << path
                 << " of a shard count change whose checkpoint did not commit";
    if (rename(path.c_str(), absl::StrCat(path, ".discarded").c_str()) != 0)
      return LastErrno();
    RETURN_ON_ERR(AofSyncDir(string(dir)));
  }
  return {};
}

io::Result<AofManifest> ReadAofManifest(string_view dir) {
  io::Result<string> text = io::ReadFileToString(absl::StrCat(dir, "/", kAofManifestName));
  if (!text)
    return make_unexpected(text.error());
  return DecodeAofManifest(*text);
}

}  // namespace dfly
