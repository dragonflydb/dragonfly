// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/journal/cmd_serializer.h"

#include "core/oah_set.h"
#include "core/string_map.h"
#include "server/common.h"
#include "server/container_utils.h"
#include "server/engine_shard_set.h"
#include "server/journal/serializer.h"
#include "server/rdb_save.h"

namespace dfly {

namespace {
using namespace std;

// Emits `key member...` argument lists of up to max_agg_bytes; the remainder on destruction.
class CommandAggregator {
 public:
  using WriteCmdCallback = std::function<void(absl::Span<const string_view>)>;

  CommandAggregator(string_view key, WriteCmdCallback cb, size_t max_agg_bytes)
      : key_(key), cb_(std::move(cb)), max_agg_bytes_(max_agg_bytes) {
  }

  ~CommandAggregator() {
    Commit();
  }

  void Add(string arg) {
    Push(std::move(arg));
    CommitIfFull();
  }

  // Keeps a field and its value (or a score and its member) in the same command.
  void AddPair(string first, string second) {
    Push(std::move(first));
    Push(std::move(second));
    CommitIfFull();
  }

 private:
  void Push(string arg) {
    agg_bytes_ += arg.size();
    members_.push_back(std::move(arg));
  }

  void CommitIfFull() {
    if (agg_bytes_ >= max_agg_bytes_)
      Commit();
  }

  void Commit() {
    if (members_.empty())
      return;

    absl::InlinedVector<string_view, 16> args{key_};
    args.insert(args.end(), members_.begin(), members_.end());
    cb_(args);
    members_.clear();
    agg_bytes_ = 0;
  }

  string_view key_;
  WriteCmdCallback cb_;
  vector<string> members_;
  size_t agg_bytes_ = 0;
  size_t max_agg_bytes_;
};

// Disables lazy member expiry while serializing (same as rdb_save.cc), under the bucket lock.
class MemberTimeGuard {
 public:
  explicit MemberTimeGuard(const PrimeValue& pv) : pv_(pv), prev_time_(pv.MemberTime()) {
    pv.SetMemberTime(0);
  }

  ~MemberTimeGuard() {
    pv_.SetMemberTime(prev_time_);
  }

 private:
  const PrimeValue& pv_;
  uint32_t prev_time_;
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
    : cb_(std::move(cb)),
      max_serialization_buffer_size_(max_serialization_buffer_size),
      serializer_(make_unique<RdbSerializer>(GetDefaultCompressionMode())) {
}

CmdSerializer::~CmdSerializer() = default;

void CmdSerializer::SerializeEntry(DbIndex db_index, const PrimeKey& pk, const PrimeValue& pv,
                                   uint64_t expire_ms) {
  DCHECK(!pv.IsExternal());  // Delayed entries are handled separately

  // Local scratch: the write callback can yield and another fiber may serialize meanwhile.
  string key_buf;
  string_view key = pk.GetSlice(&key_buf);
  switch (pv.ObjType()) {
    case OBJ_SET:
      SerializeSet(db_index, key, pv);
      break;
    case OBJ_ZSET:
      SerializeZSet(db_index, key, pv);
      break;
    case OBJ_HASH:
      SerializeHash(db_index, key, pv);
      break;
    case OBJ_LIST:
      SerializeList(db_index, key, pv);
      break;

    // SET carries the expiry.
    case OBJ_STRING:
      SerializeString(db_index, key, pv, expire_ms);
      expire_ms = 0;
      break;

    // Types we don't split are sent as RESTORE, which carries the expiry and STICK.
    default:
      SerializeRestore(db_index, key, pk, pv, expire_ms);
      return;
  }

  SerializeStickIfNeeded(db_index, key, pk);
  SerializeExpireIfNeeded(db_index, key, expire_ms);
}

CmdSerializer::ArgsCallback CmdSerializer::Emitter(DbIndex db_index, string_view cmd) {
  return [this, db_index, cmd](absl::Span<const string_view> args) {
    SerializeCommand(db_index, cmd, args);
  };
}

void CmdSerializer::SerializeCommand(DbIndex db_index, string_view cmd,
                                     absl::Span<const string_view> args) {
  journal::Entry entry(0,                     // txid
                       journal::Op::COMMAND,  // single command
                       db_index,              // db index
                       0,                     // slot-id, but it is ignored at this level
                       journal::Entry::Payload(cmd, ArgSlice(args)));

  io::StringSink cmd_sink;
  JournalWriter writer{&cmd_sink};
  writer.Write(entry);

  cb_(std::move(cmd_sink).str());
}

void CmdSerializer::SerializeStickIfNeeded(DbIndex db_index, string_view key, const PrimeKey& pk) {
  if (pk.IsSticky())
    SerializeCommand(db_index, "STICK", {key});
}

void CmdSerializer::SerializeExpireIfNeeded(DbIndex db_index, string_view key, uint64_t expire_ms) {
  if (expire_ms != 0)
    SerializeCommand(db_index, "PEXPIREAT", {key, absl::StrCat(expire_ms)});
}

void CmdSerializer::SerializeSet(DbIndex db_index, string_view key, const PrimeValue& pv) {
  MemberTimeGuard guard(pv);
  if (pv.Encoding() == kEncodingStrMap2 && pv.HasMemberExpiration())
    return SerializeSetWithExpiry(db_index, key, pv);

  CommandAggregator aggregator(key, Emitter(db_index, "SADD"), max_serialization_buffer_size_);
  container_utils::IterateSet(
      pv,
      [&](container_utils::ContainerEntry ce) {
        aggregator.Add(ce.ToString());
        return true;
      },
      /*allow_yield=*/false);
}

void CmdSerializer::SerializeSetWithExpiry(DbIndex db_index, string_view key,
                                           const PrimeValue& pv) {
  const uint32_t now = MemberTimeSeconds(GetCurrentTimeMs());

  // SADDEX takes a relative TTL. Consecutive members with the same deadline share a command.
  string ttl;
  auto saddex = [&](absl::Span<const string_view> args) {
    absl::InlinedVector<string_view, 8> cmd_args{args[0], ttl};
    cmd_args.insert(cmd_args.end(), args.begin() + 1, args.end());
    SerializeCommand(db_index, "SADDEX", cmd_args);
  };

  CommandAggregator plain(key, Emitter(db_index, "SADD"), max_serialization_buffer_size_);
  optional<CommandAggregator> timed;
  uint32_t deadline = 0;

  VisitSet(pv.RObjPtr(), [&](auto* set) {
    for (auto it = set->begin(); it != set->end(); ++it) {
      auto member = Key(it);
      string str{GetKeyView(member)};
      if (!it.HasExpiry()) {
        plain.Add(std::move(str));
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
      timed->Add(std::move(str));
    }
  });
}

void CmdSerializer::SerializeZSet(DbIndex db_index, string_view key, const PrimeValue& pv) {
  CommandAggregator aggregator(key, Emitter(db_index, "ZADD"), max_serialization_buffer_size_);
  container_utils::IterateSortedSet(
      pv,
      [&](container_utils::ContainerEntry ce, double score) {
        aggregator.AddPair(absl::StrCat(score), ce.ToString());
        return true;
      },
      /*start=*/0, /*end=*/SIZE_MAX, /*reverse=*/false, /*use_score=*/true, /*allow_yield=*/false);
}

void CmdSerializer::SerializeHash(DbIndex db_index, string_view key, const PrimeValue& pv) {
  MemberTimeGuard guard(pv);
  if (pv.Encoding() == kEncodingStrMap2 && pv.HasMemberExpiration())
    return SerializeHashWithExpiry(db_index, key, pv);

  CommandAggregator aggregator(key, Emitter(db_index, "HSET"), max_serialization_buffer_size_);
  container_utils::IterateMap(
      pv,
      [&](container_utils::ContainerEntry k, container_utils::ContainerEntry v) {
        aggregator.AddPair(k.ToString(), v.ToString());
        return true;
      },
      /*allow_yield=*/false);
}

void CmdSerializer::SerializeHashWithExpiry(DbIndex db_index, string_view key,
                                            const PrimeValue& pv) {
  const uint32_t now = MemberTimeSeconds(GetCurrentTimeMs());

  // HSETEX takes an absolute deadline. Consecutive fields with the same deadline share a command.
  string exat;
  auto hsetex = [&](absl::Span<const string_view> args) {
    string num_fields = absl::StrCat((args.size() - 1) / 2);
    absl::InlinedVector<string_view, 16> cmd_args{args[0], "EXAT", exat, "FIELDS", num_fields};
    cmd_args.insert(cmd_args.end(), args.begin() + 1, args.end());
    SerializeCommand(db_index, "HSETEX", cmd_args);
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
      timed->AddPair(string{k, sdslen(k)}, string{v, sdslen(v)});
    }
  }

  CommandAggregator plain(key, Emitter(db_index, "HSET"), max_serialization_buffer_size_);
  for (auto it = string_map->begin(); it != string_map->end(); ++it) {
    if (it.HasExpiry())
      continue;
    const auto& [k, v] = *it;
    plain.AddPair(string{k, sdslen(k)}, string{v, sdslen(v)});
  }
}

void CmdSerializer::SerializeList(DbIndex db_index, string_view key, const PrimeValue& pv) {
  CommandAggregator aggregator(key, Emitter(db_index, "RPUSH"), max_serialization_buffer_size_);
  container_utils::IterateList(
      pv,
      [&](container_utils::ContainerEntry ce) {
        aggregator.Add(ce.ToString());
        return true;
      },
      /*start=*/0, /*end=*/SIZE_MAX, /*allow_yield=*/false);
}

void CmdSerializer::SerializeString(DbIndex db_index, string_view key, const PrimeValue& pv,
                                    uint64_t expire_ms) {
  string str;
  pv.GetString(&str);
  const string pxat = absl::StrCat(expire_ms);
  const string_view args[] = {key, str, "PXAT", pxat};
  SerializeCommand(db_index, "SET", absl::MakeConstSpan(args, expire_ms ? 4 : 2));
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
