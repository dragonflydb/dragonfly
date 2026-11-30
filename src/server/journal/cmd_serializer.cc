// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/journal/cmd_serializer.h"

#include "core/oah_set.h"
#include "core/string_map.h"
#include "core/string_set.h"
#include "server/container_utils.h"
#include "server/db_slice.h"
#include "server/engine_shard.h"
#include "server/engine_shard_set.h"
#include "server/journal/serializer.h"
#include "server/rdb_save.h"
#include "server/tiered_storage.h"

namespace dfly {

namespace {
using namespace std;

class CommandAggregator {
 public:
  using WriteCmdCallback = std::function<void(absl::Span<const string_view>)>;

  CommandAggregator(string_view key, WriteCmdCallback cb, size_t max_agg_bytes)
      : key_(key), cb_(std::move(cb)), max_aggragation_bytes_(max_agg_bytes) {
  }

  ~CommandAggregator() {
    CommitPending();
  }

  enum class CommitMode : uint8_t { kAuto, kNoCommit };

  void AddArg(string arg, CommitMode commit_mode = CommitMode::kAuto) {
    agg_bytes_ += arg.size();
    members_.push_back(std::move(arg));

    if (commit_mode != CommitMode::kNoCommit && agg_bytes_ >= max_aggragation_bytes_) {
      CommitPending();
    }
  }

 private:
  void CommitPending() {
    if (members_.empty()) {
      return;
    }

    args_.clear();
    args_.reserve(members_.size() + 1);
    args_.push_back(key_);
    for (string_view member : members_) {
      args_.push_back(member);
    }
    cb_(args_);
    members_.clear();
    agg_bytes_ = 0;
  }

  string_view key_;
  WriteCmdCallback cb_;
  vector<string> members_;
  absl::InlinedVector<string_view, 5> args_;
  size_t agg_bytes_ = 0;
  size_t max_aggragation_bytes_;
};

// HSETEX and SADDEX reject deadlines beyond kMaxExpireDeadlineSec, but an RDB load can set them.
uint32_t CapMemberDeadline(string_view key, uint32_t deadline, uint32_t now) {
  const uint32_t max_deadline = now + kMaxExpireDeadlineSec;
  if (deadline <= max_deadline)
    return deadline;
  LOG_EVERY_T(ERROR, 1) << "Member deadline of key " << key << " is too far, migrating it as "
                        << max_deadline + kMemberExpiryBase;
  return max_deadline;
}

}  // namespace

CmdSerializer::CmdSerializer(FlushSerialized cb, size_t max_serialization_buffer_size)
    : cb_(std::move(cb)), max_serialization_buffer_size_(max_serialization_buffer_size) {
  serializer_ = std::make_unique<RdbSerializer>(GetDefaultCompressionMode());
}

size_t CmdSerializer::SerializeEntry(DbIndex db_index, string_view key, const PrimeKey& pk,
                                     const PrimeValue& pv, uint64_t expire_ms) {
  DCHECK(!pv.IsExternal());  // Delayed entries are handled separately

  // We send RESTORE commands objects we don't support breaking.
  bool use_restore_serialization = true;
  size_t commands = 1;
  switch (pv.ObjType()) {
    case OBJ_SET:
      commands = SerializeSet(db_index, key, pv);
      use_restore_serialization = false;
      break;
    case OBJ_ZSET:
      commands = SerializeZSet(db_index, key, pv);
      use_restore_serialization = false;
      break;
    case OBJ_HASH:
      commands = SerializeHash(db_index, key, pv);
      use_restore_serialization = false;
      break;
    case OBJ_LIST:
      commands = SerializeList(db_index, key, pv);
      use_restore_serialization = false;
      break;
    case OBJ_STRING:
      commands = SerializeString(db_index, key, pv, expire_ms);
      use_restore_serialization = false;
      // reset expire_ms to skip it in SerializeExpireIfNeeded
      expire_ms = 0;
      break;
    case OBJ_STREAM:
    case OBJ_JSON:
    case OBJ_SBF:
    default:
      // These types are unsupported wrt splitting huge values to multiple commands, so we send
      // them as a RESTORE command.
      break;
  }

  if (use_restore_serialization) {
    // RESTORE sets STICK and EXPIRE as part of the command.
    SerializeRestore(db_index, key, pk, pv, expire_ms);
  } else {
    SerializeStickIfNeeded(db_index, key, pk);
    SerializeExpireIfNeeded(db_index, key, expire_ms);
  }
  return commands;
}

void CmdSerializer::SerializeCommand(DbIndex db_index, string_view cmd,
                                     absl::Span<const string_view> args) {
  journal::Entry entry(0,                     // txid
                       journal::Op::COMMAND,  // single command
                       db_index,              // db index
                       0,                     // slot-id, but it is ignored at this level
                       journal::Entry::Payload(cmd, ArgSlice(args)));

  // Serialize into a string
  io::StringSink cmd_sink;
  JournalWriter writer{&cmd_sink};
  writer.Write(entry);

  cb_(std::move(cmd_sink).str());
}

void CmdSerializer::SerializeStickIfNeeded(DbIndex db_index, string_view key, const PrimeKey& pk) {
  if (!pk.IsSticky()) {
    return;
  }

  SerializeCommand(db_index, "STICK", {key});
}

void CmdSerializer::SerializeExpireIfNeeded(DbIndex db_index, string_view key, uint64_t expire_ms) {
  if (expire_ms == 0) {
    return;
  }

  SerializeCommand(db_index, "PEXPIREAT", {key, absl::StrCat(expire_ms)});
}

size_t CmdSerializer::SerializeSet(DbIndex db_index, string_view key, const PrimeValue& pv) {
  // Disable lazy expiry during serialization (same as rdb_save.cc).
  // We are called under bucket lock so DeleteIfEmpty is not possible.
  const uint32_t prev_time = pv.MemberTime();
  pv.SetMemberTime(0);

  size_t commands = 0;
  if (pv.Encoding() == kEncodingStrMap2 && pv.HasMemberExpiration()) {
    commands = SerializeSetWithExpiry(db_index, key, pv);
  } else {
    CommandAggregator aggregator(
        key,
        [&](absl::Span<const string_view> args) {
          SerializeCommand(db_index, "SADD", args);
          ++commands;
        },
        max_serialization_buffer_size_);

    container_utils::IterateSet(
        pv,
        [&](container_utils::ContainerEntry ce) {
          aggregator.AddArg(ce.ToString());
          return true;
        },
        /*allow_yield=*/false);
  }

  // Restore previous time so subsequent operations can trigger lazy expiry.
  pv.SetMemberTime(prev_time);

  return commands;
}

size_t CmdSerializer::SerializeSetWithExpiry(DbIndex db_index, string_view key,
                                             const PrimeValue& pv) {
  const uint32_t now = MemberTimeSeconds(GetCurrentTimeMs());
  size_t commands = 0;

  // SADDEX takes a relative TTL. Consecutive members with the same deadline share a command.
  string ttl;
  auto saddex = [&](absl::Span<const string_view> args) {
    absl::InlinedVector<string_view, 8> cmd_args{args[0], ttl};
    cmd_args.insert(cmd_args.end(), args.begin() + 1, args.end());
    SerializeCommand(db_index, "SADDEX", cmd_args);
    ++commands;
  };

  {
    CommandAggregator plain(
        key,
        [&](absl::Span<const string_view> args) {
          SerializeCommand(db_index, "SADD", args);
          ++commands;
        },
        max_serialization_buffer_size_);
    optional<CommandAggregator> timed;
    uint32_t deadline = 0;

    VisitSet(pv.RObjPtr(), [&](auto* set) {
      for (auto it = set->begin(); it != set->end(); ++it) {
        auto member = Key(it);
        string str{GetKeyView(member)};
        if (!it.HasExpiry()) {
          plain.AddArg(std::move(str));
          continue;
        }

        // Expired on the source: the target must not see it.
        if (it.ExpiryTime() <= now)
          continue;
        if (!timed || it.ExpiryTime() != deadline) {
          timed.reset();
          deadline = it.ExpiryTime();
          ttl = absl::StrCat(CapMemberDeadline(key, deadline, now) - now);
          timed.emplace(key, saddex, max_serialization_buffer_size_);
        }
        timed->AddArg(std::move(str));
      }
    });
  }

  return commands;
}

size_t CmdSerializer::SerializeZSet(DbIndex db_index, string_view key, const PrimeValue& pv) {
  size_t commands = 0;
  {
    CommandAggregator aggregator(
        key,
        [&](absl::Span<const string_view> args) {
          SerializeCommand(db_index, "ZADD", args);
          ++commands;
        },
        max_serialization_buffer_size_);

    container_utils::IterateSortedSet(
        pv,
        [&](container_utils::ContainerEntry ce, double score) {
          aggregator.AddArg(absl::StrCat(score), CommandAggregator::CommitMode::kNoCommit);
          aggregator.AddArg(ce.ToString());
          return true;
        },
        /*start=*/0, /*end=*/SIZE_MAX, /*reverse=*/false, /*use_score=*/true,
        /*allow_yield=*/false);
  }
  return commands;
}

size_t CmdSerializer::SerializeHash(DbIndex db_index, string_view key, const PrimeValue& pv) {
  // Disable lazy expiry during serialization (same as rdb_save.cc).
  const uint32_t prev_time = pv.MemberTime();
  pv.SetMemberTime(0);

  size_t commands = 0;
  if (pv.Encoding() == kEncodingStrMap2 && pv.HasMemberExpiration()) {
    commands = SerializeHashWithExpiry(db_index, key, pv);
  } else {
    CommandAggregator aggregator(
        key,
        [&](absl::Span<const string_view> args) {
          SerializeCommand(db_index, "HSET", args);
          ++commands;
        },
        max_serialization_buffer_size_);

    container_utils::IterateMap(
        pv,
        [&](container_utils::ContainerEntry k, container_utils::ContainerEntry v) {
          aggregator.AddArg(k.ToString(), CommandAggregator::CommitMode::kNoCommit);
          aggregator.AddArg(v.ToString());
          return true;
        },
        /*allow_yield=*/false);
  }

  // Restore previous time so subsequent operations can trigger lazy expiry.
  pv.SetMemberTime(prev_time);

  return commands;
}

size_t CmdSerializer::SerializeHashWithExpiry(DbIndex db_index, string_view key,
                                              const PrimeValue& pv) {
  const uint32_t now = MemberTimeSeconds(GetCurrentTimeMs());
  size_t commands = 0;

  // HSETEX takes an absolute deadline. Consecutive fields with the same deadline share a command.
  string exat;
  auto hsetex = [&](absl::Span<const string_view> args) {
    string num_fields = absl::StrCat((args.size() - 1) / 2);
    absl::InlinedVector<string_view, 16> cmd_args{args[0], "EXAT", exat, "FIELDS", num_fields};
    cmd_args.insert(cmd_args.end(), args.begin() + 1, args.end());
    SerializeCommand(db_index, "HSETEX", cmd_args);
    ++commands;
  };

  // Fields with a TTL go first: HSETEX creates the hash as a StringMap, which tiering never
  // offloads. An HSET-created listpack could be offloaded, and HSETEX rejects offloaded hashes.
  StringMap* string_map = static_cast<StringMap*>(pv.RObjPtr());
  {
    optional<CommandAggregator> timed;
    uint32_t deadline = 0;
    for (auto it = string_map->begin(); it != string_map->end(); ++it) {
      // Plain fields go in the second pass. Expired ones are dropped: the target must not see them.
      if (!it.HasExpiry() || it.ExpiryTime() <= now)
        continue;
      if (!timed || it.ExpiryTime() != deadline) {
        timed.reset();
        deadline = it.ExpiryTime();
        exat = absl::StrCat(uint64_t{CapMemberDeadline(key, deadline, now)} + kMemberExpiryBase);
        timed.emplace(key, hsetex, max_serialization_buffer_size_);
      }
      const auto& [k, v] = *it;
      timed->AddArg(string{k, sdslen(k)}, CommandAggregator::CommitMode::kNoCommit);
      timed->AddArg(string{v, sdslen(v)});
    }
  }

  {
    CommandAggregator plain(
        key,
        [&](absl::Span<const string_view> args) {
          SerializeCommand(db_index, "HSET", args);
          ++commands;
        },
        max_serialization_buffer_size_);
    for (auto it = string_map->begin(); it != string_map->end(); ++it) {
      if (it.HasExpiry())
        continue;
      const auto& [k, v] = *it;
      plain.AddArg(string{k, sdslen(k)}, CommandAggregator::CommitMode::kNoCommit);
      plain.AddArg(string{v, sdslen(v)});
    }
  }

  return commands;
}

size_t CmdSerializer::SerializeList(DbIndex db_index, string_view key, const PrimeValue& pv) {
  size_t commands = 0;
  {
    CommandAggregator aggregator(
        key,
        [&](absl::Span<const string_view> args) {
          SerializeCommand(db_index, "RPUSH", args);
          ++commands;
        },
        max_serialization_buffer_size_);

    container_utils::IterateList(
        pv,
        [&](container_utils::ContainerEntry ce) {
          aggregator.AddArg(ce.ToString());
          return true;
        },
        /*start=*/0, /*end=*/SIZE_MAX, /*allow_yield=*/false);
  }
  return commands;
}

size_t CmdSerializer::SerializeString(DbIndex db_index, string_view key, const PrimeValue& pv,
                                      uint64_t expire_ms) {
  string str;
  pv.GetString(&str);

  if (expire_ms) {
    std::string expire_ms_str = to_string(expire_ms);
    std::string_view args[] = {key, string_view(str), "PXAT", string_view(expire_ms_str)};
    SerializeCommand(db_index, "SET", args);
  } else {
    std::string_view args[] = {key, string_view(str)};
    SerializeCommand(db_index, "SET", args);
  }

  return 1;
}

void CmdSerializer::SerializeRestore(DbIndex db_index, string_view key, const PrimeKey& pk,
                                     const PrimeValue& pv, uint64_t expire_ms) {
  absl::InlinedVector<string_view, 5> args;
  args.push_back(key);

  string expire_str = absl::StrCat(expire_ms);
  args.push_back(expire_str);

  // TODO we already ignore CRC in the load rdb code during migration, we need to provide ignore_crc
  // = true when we are sure that all shards ignore crc during migration process
  std::string value_dump = RdbSerializer::DumpValue(serializer_.get(), pv, false);
  args.push_back(value_dump);

  args.push_back("ABSTTL");  // Means expire string is since epoch

  if (pk.IsSticky()) {
    args.push_back("STICK");
  }

  SerializeCommand(db_index, "RESTORE", args);
}

}  // namespace dfly
