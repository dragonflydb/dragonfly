// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/generic_family.h"

#include <absl/container/inlined_vector.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <optional>

extern "C" {
#include "redis/crc64.h"
}

#include "base/cycle_clock.h"
#include "base/flags.h"
#include "base/logging.h"
#include "core/glob_matcher.h"
#include "core/memory_accounting.h"
#include "core/qlist.h"
#include "facade/reply_builder.h"
#include "redis/rdb.h"
#include "server/acl/acl_commands_def.h"
#include "server/blocking_controller.h"
#include "server/cmd_support.h"
#include "server/command_registry.h"
#include "server/common.h"
#include "server/conn_context.h"
#include "server/container_utils.h"
#include "server/db_slice.h"
#include "server/dflycmd.h"
#include "server/engine_shard_set.h"
#include "server/error.h"
#include "server/family_utils.h"
#include "server/hset_family.h"
#include "server/journal/journal.h"
#include "server/namespaces.h"
#include "server/rdb_extensions.h"
#include "server/rdb_load.h"
#include "server/rdb_save.h"
#include "server/search/doc_index.h"
#include "server/set_family.h"
#include "server/tiered_storage.h"
#include "server/transaction.h"
#include "util/fibers/fibers.h"
#include "util/fibers/future.h"

namespace rng = std::ranges;

ABSL_FLAG(uint32_t, dbnum, 16, "Number of databases");
ABSL_FLAG(uint32_t, keys_output_limit, 8192, "Maximum number of keys output by keys command");
ABSL_FLAG(bool, unlink_experimental_async, true, "If true, runs unlink command asynchronously.");

namespace dfly {
using namespace std;
using namespace facade;

namespace {

constexpr size_t DUMP_FOOTER_SIZE = sizeof(uint64_t) + sizeof(uint16_t);  // version number and crc

std::optional<RdbVersion> GetRdbVersion(std::string_view msg, bool ignore_crc = false) {
  if (msg.size() <= DUMP_FOOTER_SIZE) {
    LOG(WARNING) << "got restore payload that is too short - " << msg.size();
    return std::nullopt;
  }

  // The footer looks like this: version (2 bytes) | crc64 (8 bytes)
  const std::uint8_t* footer =
      reinterpret_cast<const std::uint8_t*>(msg.data()) + (msg.size() - DUMP_FOOTER_SIZE);
  const RdbVersion version = (*(footer + 1) << 8 | (*footer));

  if (version > RDB_VERSION) {
    LOG(WARNING) << "got restore payload with illegal version - supporting version up to "
                 << RDB_VERSION << " got version " << version;
    return std::nullopt;
  }

  uint64_t expected_cs = absl::little_endian::Load64(footer + 2);  // skip the version

  if (!ignore_crc) {
    // Compute expected crc64 based on the actual data upto the expected crc64 field.
    uint64_t actual_cs =
        crc64(0, reinterpret_cast<const uint8_t*>(msg.data()), msg.size() - sizeof(uint64_t));

    if (actual_cs != expected_cs) {
      LOG(WARNING) << "CRC check failed for restore command, expecting: " << expected_cs << " got "
                   << actual_cs;
      return std::nullopt;
    }
  }

  return version;
}

class InMemSource : public ::io::Source {
 public:
  explicit InMemSource(std::string_view buf) : buf_(buf) {
  }

  ::io::Result<size_t> ReadSome(const iovec* v, uint32_t len) final;

 protected:
  std::string_view buf_;
  off_t offs_ = 0;
};

::io::Result<size_t> InMemSource::ReadSome(const iovec* v, uint32_t len) {
  ssize_t read_total = 0;
  while (size_t(offs_) < buf_.size() && len > 0) {
    size_t read_sz = min<size_t>(buf_.size() - offs_, v->iov_len);
    memcpy(v->iov_base, buf_.data() + offs_, read_sz);
    read_total += read_sz;
    offs_ += read_sz;

    ++v;
    --len;
  }

  return read_total;
}

struct RestoreArgs {
  static constexpr int64_t NO_EXPIRATION = 0;

  string_view key;
  NonNegativeInt<int64_t> expiration;
  string_view serialized_value;
  bool abs_time = false;
  bool replace = false;  // if true, over-ride existing key
  bool sticky = false;
  NonNegativeInt<int64_t> idle_time;
  NonNegativeInt<uint8_t> freq;

  RestoreArgs() = default;

  RestoreArgs(int64_t expiration, bool abs_time, bool replace)
      : abs_time(abs_time), replace(replace) {
    this->expiration.value = expiration;
  }

  bool Replace() const {
    return replace;
  }

  bool Sticky() const {
    return sticky;
  }

  void SetSticky(bool value) {
    sticky = value;
  }

  uint64_t ExpirationTime() const {
    DCHECK_GE(expiration.value, 0);
    return expiration.value;
  }

  bool Expired() const {
    return expiration.value < 0;
  }

  bool HasExpiration() const {
    return expiration.value != NO_EXPIRATION;
  }

  // Makes the expiration absolute. A passed one becomes -1 (Expired) unless keep_passed is set.
  [[nodiscard]] bool UpdateExpiration(int64_t now_msec, bool keep_passed);
};

int RestoredObjectType(int rdb_type) {
  switch (rdb_type) {
    case RDB_TYPE_STRING:
      return OBJ_STRING;
    case RDB_TYPE_LIST_QUICKLIST:
    case RDB_TYPE_LIST_QUICKLIST_2:
      return OBJ_LIST;
    case RDB_TYPE_SET:
    case RDB_TYPE_SET_INTSET:
    case RDB_TYPE_SET_LISTPACK:
    case RDB_TYPE_SET_WITH_EXPIRY:
      return OBJ_SET;
    case RDB_TYPE_HASH:
    case RDB_TYPE_HASH_ZIPLIST:
    case RDB_TYPE_HASH_LISTPACK:
    case RDB_TYPE_HASH_METADATA:
    case RDB_TYPE_HASH_LISTPACK_EX:
    case RDB_TYPE_HASH_WITH_EXPIRY_DEPRECATED:
    case RDB_TYPE_VALKEY_AND_DF_HASH_WITH_EXPIRY_MS:
      return OBJ_HASH;
    case RDB_TYPE_ZSET:
    case RDB_TYPE_ZSET_2:
    case RDB_TYPE_ZSET_ZIPLIST:
    case RDB_TYPE_ZSET_LISTPACK:
      return OBJ_ZSET;
    case RDB_TYPE_STREAM_LISTPACKS:
    case RDB_TYPE_STREAM_LISTPACKS_2:
    case RDB_TYPE_STREAM_LISTPACKS_3:
      return OBJ_STREAM;
    case RDB_TYPE_JSON:
      return OBJ_JSON;
    case RDB_TYPE_SBF:
    case RDB_TYPE_SBF2:
      return OBJ_SBF;
    case RDB_TYPE_CMS:
      return OBJ_CMS;
    case RDB_TYPE_TOPK:
      return OBJ_TOPK;
    case RDB_TYPE_CUCKOO:
      return OBJ_CUCKOOFILTER;
    default:
      LOG(DFATAL) << "No memory accounting type for restored RDB type " << rdb_type;
      return -1;
  }
}

class RdbRestoreValue : protected RdbLoaderBase {
 public:
  explicit RdbRestoreValue(RdbVersion rdb_version) {
    rdb_version_ = rdb_version;
  }

  OpResult<DbSlice::ItAndUpdater> Add(string_view key, string_view payload, const DbContext& cntx,
                                      const RestoreArgs& args, DbSlice* db_slice);

 private:
  std::optional<OpaqueObj> Parse(io::Source* source);
  int rdb_type_ = -1;
};

std::optional<RdbLoaderBase::OpaqueObj> RdbRestoreValue::Parse(io::Source* source) {
  src_ = source;
  if (pending_read_.remaining == 0) {
    io::Result<uint8_t> type_id = FetchType();

    // Only the version identifies a DUMP producer: Dragonfly writes RDB_SER_VERSION, while Redis
    // payloads may carry other versions (RedisShake wraps RDB values with version 6).
    if (type_id && (rdbIsObjectTypeDF(*type_id) ||
                    (rdb_version_ != RDB_SER_VERSION && rdbIsObjectTypeRedis(*type_id)))) {
      rdb_type_ = *type_id;
    }
  }

  if (rdb_type_ == -1) {
    LOG(ERROR) << "failed to load type id from the input stream or type id is invalid";
    return std::nullopt;
  }

  OpaqueObj obj;
  error_code ec = ReadObj(rdb_type_, &obj);  // load the type from the input stream
  if (ec) {
    LOG(ERROR) << "failed to load data for type id " << rdb_type_;
    return std::nullopt;
  }

  return std::optional(std::move(obj));
}

OpResult<DbSlice::ItAndUpdater> RdbRestoreValue::Add(string_view key, string_view data,
                                                     const DbContext& cntx, const RestoreArgs& args,
                                                     DbSlice* db_slice) {
  InMemSource data_src(data);
  // Bound declared lengths to the payload so a crafted element length can't force a huge resize.
  source_limit_ = data.size();

  optional<TxMemoryScope> memory_scope;
  PrimeValue pv;
  bool first_parse = true;
  do {
    auto opaque_res = Parse(&data_src);
    if (!opaque_res) {
      return OpStatus::INVALID_VALUE;
    }

    if (!memory_scope && MemoryAccountingEnabled()) {
      if (int obj_type = RestoredObjectType(opaque_res->rdb_type); obj_type >= 0)
        memory_scope.emplace(obj_type);
    }

    LoadConfig config;
    config.deep_integrity = true;  // RESTORE payloads are client-supplied and untrusted
    config.now_ms = cntx.time_now_ms;
    if (first_parse) {
      first_parse = false;
    } else {
      config.append = true;
    }
    if (pending_read_.remaining > 0) {
      config.chunked = true;
    }
    config.reserve = pending_read_.reserve;

    if (auto ec = FromOpaque(*opaque_res, config, &pv); ec) {
      // Handle value_expired gracefully - all fields expired during deserialize
      if (ec.value() == rdb::errc::value_expired) {
        // A partially read hash may still contain live fields in a later batch.
        if (pending_read_.remaining > 0) {
          first_parse = true;
          continue;
        }
        return OpStatus::SKIPPED;
      }
      // we failed - report and exit
      LOG(WARNING) << "error while trying to read data: " << ec;
      return OpStatus::INVALID_VALUE;
    }
  } while (pending_read_.remaining > 0);

  auto res = db_slice->AddOrUpdate(cntx, key, std::move(pv), args.ExpirationTime());

  // do not need tracking anymore. pv moved into AddOrUpdate and was destroyed or moved to db.
  // either way accounting is complete for it.
  memory_scope.reset();
  if (res) {
    res->it->first.SetSticky(args.Sticky());
    AddKeyToIndexesIfNeeded(key, cntx, res->it->second, db_slice->shard_owner());
  }
  return res;
}

[[nodiscard]] bool RestoreArgs::UpdateExpiration(int64_t now_msec, bool keep_passed) {
  if (HasExpiration()) {
    int64_t ttl = abs_time ? expiration.value - now_msec : expiration.value;
    if (ttl > kMaxExpireDeadlineMs)
      ttl = kMaxExpireDeadlineMs;

    expiration.value = ttl < 0 && !keep_passed ? -1 : ttl + now_msec;
  }
  return true;
}

OpStatus MaterializeHashForDb0Search(DbIndex source_db, string_view key,
                                     DbSlice::ItAndUpdater* entry, EngineShard* shard) {
  if (!IsValid(entry->it)) {
    entry->post_updater.Cancel();
    return OpStatus::IO_ERROR;
  }

  if (entry->it->second.ObjType() != OBJ_HASH || !entry->it->second.IsExternal() ||
      !shard->search_indices()->HasHashIndexes()) {
    return OpStatus::OK;
  }

  auto future = shard->tiered_storage()->MaterializeForIndexing(source_db, key, &entry->it->second);
  const bool fetched = future.Get();

  // Cluster slot flushing can remove an entry while this fiber waits even though regular
  // transactions retain their key locks. Never let the updater outlive a removed key.
  if (!IsValid(entry->it)) {
    entry->post_updater.Cancel();
    return OpStatus::IO_ERROR;
  }

  // A successful tiered upload accounted resident bytes behind this updater's back. Resync on
  // every surviving entry so an error or concurrent replacement cannot double-account it.
  entry->post_updater.ResyncBaseline();
  if (!fetched || entry->it->second.ObjType() != OBJ_HASH || entry->it->second.IsExternal())
    return OpStatus::IO_ERROR;

  return OpStatus::OK;
}

OpResult<string> DumpToString(string_view key, const PrimeValue& pv, const OpArgs& op_args) {
  string str_res;

  if (pv.IsExternal() && !pv.IsCool()) {
    // TODO: consider moving blocking point to coordinator to avoid stalling shard queue
    auto res =
        ReadTieredValue(op_args.db_cntx.db_index, key, pv, op_args.shard->tiered_storage()).Get();
    if (!res.has_value())
      return OpStatus::IO_ERROR;

    str_res = RdbSerializer::DumpValue(*res, DflyCmd::GetMinReplicaVersion());
  } else {
    str_res = RdbSerializer::DumpValue(pv, DflyCmd::GetMinReplicaVersion());
  }

  return {std::move(str_res)};
}

void JournalRestore(const OpArgs& op_args, string_view key, const PrimeValue& pv,
                    string_view payload, const RestoreArgs& restore_args) {
  if (!op_args.shard->journal())
    return;

  // Convert imported Redis encodings and stored DUMPs for the current receivers.
  string storage;
  auto version = DflyCmd::GetMinReplicaVersion();
  uint8_t type = static_cast<uint8_t>(payload.front());
  if (type == RDB_TYPE_HASH_METADATA || type == RDB_TYPE_HASH_LISTPACK_EX ||
      (type == RDB_TYPE_VALKEY_AND_DF_HASH_WITH_EXPIRY_MS && version < DflyVersion::VER7)) {
    storage = RdbSerializer::DumpValue(pv, version);
    payload = storage;
  }

  auto expire_str = absl::StrCat(restore_args.ExpirationTime());
  absl::InlinedVector<string_view, 6> args({key, expire_str, payload, "REPLACE"sv, "ABSTTL"sv});
  if (restore_args.Sticky())
    args.push_back("STICK"sv);
  RecordJournal(op_args, "RESTORE"sv, args);
}

OpStatus OpPersist(const OpArgs& op_args, string_view key);

class Renamer {
 public:
  Renamer(Transaction* t, std::string_view src_key, std::string_view dest_key, unsigned shard_count,
          bool do_copy = false)
      : transaction_(t),
        src_key_(src_key),
        dest_key_(dest_key),
        src_sid_(Shard(src_key, shard_count)),
        dest_sid_(Shard(dest_key, shard_count)),
        do_copy_(do_copy) {
  }

  ErrorReply Rename(bool destination_should_not_exist);

 private:
  void FetchData(bool materialize_destination);
  OpStatus FinalizeRename();

  bool KeyExists(Transaction* t, EngineShard* shard, std::string_view key) const;
  OpStatus PrepareDest(Transaction* t, EngineShard* shard);
  void SerializeSrc(Transaction* t, EngineShard* shard);

  OpStatus DelSrc(Transaction* t, EngineShard* shard);
  OpStatus DeserializeDest(Transaction* t, EngineShard* shard);

  struct SerializedValue {
    std::string value;
    std::optional<RdbVersion> version;
    int64_t expire_ts;
    bool sticky;
  };

  Transaction* const transaction_;

  const std::string_view src_key_;
  const std::string_view dest_key_;
  const ShardId src_sid_;
  const ShardId dest_sid_;

  bool src_found_ = false;
  bool dest_found_ = false;
  bool do_copy_ = false;
  OpStatus dest_status_ = OpStatus::OK;

  OpResult<SerializedValue> serialized_value_;
};

ErrorReply Renamer::Rename(bool destination_should_not_exist) {
  FetchData(!destination_should_not_exist);

  if (!src_found_) {
    transaction_->Conclude();
    return OpStatus::KEY_NOTFOUND;
  }

  if (serialized_value_.status() != OpStatus::OK) {
    transaction_->Conclude();
    return serialized_value_.status();
  }

  if (!serialized_value_->version) {
    transaction_->Conclude();
    return ErrorReply{kInvalidDumpValueErr};
  }

  if (dest_status_ != OpStatus::OK) {
    transaction_->Conclude();
    return dest_status_;
  }

  if (dest_found_ && destination_should_not_exist) {
    transaction_->Conclude();
    return OpStatus::KEY_EXISTS;
  }

  return FinalizeRename();
}

void Renamer::FetchData(bool materialize_destination) {
  auto cb = [this, materialize_destination](Transaction* t, EngineShard* shard) {
    auto args = t->GetShardArgs(shard->shard_id());
    DCHECK(1 == args.Size() || do_copy_);

    const ShardId shard_id = shard->shard_id();

    if (shard_id == src_sid_) {
      SerializeSrc(t, shard);
    }

    if (shard_id == dest_sid_) {
      if (materialize_destination)
        dest_status_ = PrepareDest(t, shard);
      else
        dest_found_ = KeyExists(t, shard, dest_key_);
    }

    return OpStatus::OK;
  };

  transaction_->Execute(std::move(cb), false);
}

OpStatus Renamer::FinalizeRename() {
  OpStatus del_status = OpStatus::OK;
  OpStatus deserialize_status = OpStatus::OK;
  auto cb = [&](Transaction* t, EngineShard* shard) {
    const ShardId shard_id = shard->shard_id();

    if (!do_copy_ && shard_id == src_sid_) {
      del_status = DelSrc(t, shard);
    } else if (shard_id == dest_sid_) {
      deserialize_status = DeserializeDest(t, shard);
    }
    return OpStatus::OK;
  };

  transaction_->Execute(std::move(cb), true);

  LOG_IF(DFATAL,
         (deserialize_status != OpStatus::OK && deserialize_status != OpStatus::OUT_OF_MEMORY) ||
             del_status != OpStatus::OK)
      << "Error during rename command, deserialize_status: " << deserialize_status
      << " del_status: " << del_status;
  return deserialize_status != OpStatus::OK ? deserialize_status : del_status;
}

bool Renamer::KeyExists(Transaction* t, EngineShard* shard, std::string_view key) const {
  auto& db_slice = t->GetDbSlice(shard->shard_id());
  auto it = db_slice.FindReadOnly(t->GetDbContext(), key);
  return IsValid(it);
}

OpStatus Renamer::PrepareDest(Transaction* t, EngineShard* shard) {
  auto& db_slice = t->GetDbSlice(shard->shard_id());
  auto it = db_slice.FindReadOnly(t->GetDbContext(), dest_key_);
  dest_found_ = IsValid(it);

  const bool materialize = dest_found_ && t->GetDbIndex() == 0 &&
                           it->second.ObjType() == OBJ_HASH && it->second.IsExternal() &&
                           shard->search_indices()->HasHashIndexes();
  if (!materialize)
    return OpStatus::OK;

  auto res = db_slice.FindMutable(t->GetDbContext(), dest_key_);
  return MaterializeHashForDb0Search(0, dest_key_, &res, shard);
}

void Renamer::SerializeSrc(Transaction* t, EngineShard* shard) {
  auto& db_slice = t->GetDbSlice(shard->shard_id());
  auto it = db_slice.FindReadOnly(t->GetDbContext(), src_key_);

  src_found_ = IsValid(it);
  if (!src_found_) {
    return;
  }

  auto serialize = [&](const auto& entry) {
    OpResult<string> dump = DumpToString(src_key_, entry->second, t->GetOpArgs(shard));
    if (dump.ok()) {
      optional rdb_version = GetRdbVersion(*dump);
      int64_t exp_time = entry->first.GetExpireTime();
      serialized_value_ =
          SerializedValue{std::move(*dump), rdb_version, exp_time, entry->first.IsSticky()};
    } else {
      serialized_value_ = dump.status();
    }
  };

  const bool materialize = t->GetDbIndex() == 0 && it->second.ObjType() == OBJ_HASH &&
                           it->second.IsExternal() && shard->search_indices()->HasHashIndexes();
  if (materialize) {
    auto res = db_slice.FindMutable(t->GetDbContext(), src_key_);
    OpStatus status = MaterializeHashForDb0Search(0, src_key_, &res, shard);
    if (status != OpStatus::OK) {
      serialized_value_ = status;
      return;
    }
    serialize(res.it);
  } else {
    serialize(it);
  }
}

OpStatus Renamer::DelSrc(Transaction* t, EngineShard* shard) {
  auto& db_slice = t->GetDbSlice(shard->shard_id());
  auto res = db_slice.FindMutable(t->GetDbContext(), src_key_);
  auto& it = res.it;

  CHECK(IsValid(it));

  DVLOG(1) << "Rename: removing the key '" << src_key_;

  db_slice.DelMutable(t->GetDbContext(), std::move(res));
  if (shard->journal()) {
    RecordJournal(t->GetOpArgs(shard), "DEL"sv, ArgSlice{src_key_});
  }

  return OpStatus::OK;
}

OpStatus Renamer::DeserializeDest(Transaction* t, EngineShard* shard) {
  DCHECK(serialized_value_);  // Verified in FetchData

  OpArgs op_args = t->GetOpArgs(shard);
  RestoreArgs restore_args{serialized_value_->expire_ts, true, true};
  auto& db_slice = t->GetDbSlice(shard->shard_id());

  // Replicas and replay keep a passed deadline until the logged DEL.
  if (!restore_args.UpdateExpiration(op_args.db_cntx.time_now_ms,
                                     !db_slice.AllowExpiredDeletions())) {
    return OpStatus::OUT_OF_RANGE;
  }

  auto dest_res = db_slice.FindMutable(op_args.db_cntx, dest_key_);

  if (dest_found_) {
    DVLOG(1) << "Rename: deleting the destiny key '" << dest_key_;
    db_slice.DelMutable(op_args.db_cntx, std::move(dest_res));
  }

  if (restore_args.Expired()) {
    VLOG(1) << "Rename: the new key '" << dest_key_ << "' already expired, will not save the value";

    if (dest_found_ && shard->journal()) {  // We need to delete old dest_key_ from replica
      RecordJournal(op_args, "DEL"sv, ArgSlice{dest_key_});
    }

    return OpStatus::OK;
  }

  restore_args.SetSticky(serialized_value_->sticky);

  RdbRestoreValue loader(serialized_value_->version.value());
  auto add_res =
      loader.Add(dest_key_, serialized_value_->value, op_args.db_cntx, restore_args, &db_slice);

  if (!add_res) {
    // SKIPPED means all fields expired during deserialize - treat as success
    if (add_res.status() == OpStatus::SKIPPED) {
      if (dest_found_ && shard->journal()) {
        RecordJournal(op_args, "DEL"sv, ArgSlice{dest_key_});
      }
      return OpStatus::OK;
    }
    return add_res.status();
  }

  LOG_IF(DFATAL, !add_res->is_new)
      << "Unexpected override for key " << dest_key_ << " " << dest_found_;
  auto bc = op_args.db_cntx.ns->GetBlockingController(op_args.shard->shard_id());
  if (bc) {
    bc->Awaken(t->GetDbIndex(), dest_key_);
  }

  JournalRestore(op_args, dest_key_, add_res->it->second, serialized_value_->value, restore_args);

  return OpStatus::OK;
}

OpStatus OpPersist(const OpArgs& op_args, string_view key) {
  auto& db_slice = op_args.GetDbSlice();
  auto res = db_slice.FindMutable(op_args.db_cntx, key);

  if (!IsValid(res.it)) {
    return OpStatus::KEY_NOTFOUND;
  } else {
    bool cleared = db_slice.RemoveExpire(op_args.db_cntx.db_index, res.it);
    return cleared ? OpStatus::OK : OpStatus::SKIPPED;
  }
}

OpResult<std::string> OpDump(const OpArgs& op_args, string_view key) {
  auto& db_slice = op_args.GetDbSlice();
  auto it = db_slice.FindReadOnly(op_args.db_cntx, key);

  if (IsValid(it))
    return DumpToString(key, it->second, op_args);
  else
    return OpStatus::KEY_NOTFOUND;
}

OpStatus OpRestore(const OpArgs& op_args, std::string_view key, std::string_view payload,
                   RestoreArgs restore_args, RdbVersion rdb_version) {
  auto& db_slice = op_args.GetDbSlice();

  // Replicas and replay keep a passed deadline until the logged DEL.
  if (!restore_args.UpdateExpiration(op_args.db_cntx.time_now_ms,
                                     !db_slice.AllowExpiredDeletions())) {
    return OpStatus::OUT_OF_RANGE;
  }

  bool found_prev = false;

  // The redis impl (see cluster.c function restoreCommand), remove the old key if
  // the replace option is set, so lets do the same here
  {
    auto res = db_slice.FindMutable(op_args.db_cntx, key);
    if (IsValid(res.it)) {
      found_prev = true;
      if (restore_args.Replace()) {
        VLOG(1) << "restore command is running with replace, found old key '" << key
                << "' and removing it";
        db_slice.DelMutable(op_args.db_cntx, std::move(res));
      } else {
        // we are not allowed to replace it.
        return OpStatus::KEY_EXISTS;
      }
    }
  }

  if (restore_args.Expired()) {
    VLOG(1) << "the new key '" << key << "' already expired, will not save the value";
    if (found_prev && op_args.shard->journal())
      RecordJournal(op_args, "DEL"sv, ArgSlice{key});
    return OpStatus::OK;
  }

  RdbRestoreValue loader(rdb_version);
  auto add_res = loader.Add(key, payload, op_args.db_cntx, restore_args, &db_slice);
  if (add_res.status() == OpStatus::SKIPPED) {
    // All fields expired, but replacing an existing key still needs to be journaled.
    if (found_prev && op_args.shard->journal())
      RecordJournal(op_args, "DEL"sv, ArgSlice{key});
    return OpStatus::OK;
  }

  LOG_IF(DFATAL, add_res && !add_res->is_new)
      << "Unexpected override for key " << key << ", found previous " << found_prev
      << " override: " << restore_args.Replace()
      << ", type: " << ObjTypeToString(add_res->it->second.ObjType());

  if (add_res)
    JournalRestore(op_args, key, add_res->it->second, payload, restore_args);

  return add_res.status();
}

// Appends 'key' to 'res' unless it is filtered out by MATCH. Materializes the key exactly once.
bool MatchAndAppendKey(const CompactKey& key, const ScanOpts& opts, ScanResult* res) {
  size_t len = key.Size();
  char* buffer = res->AppendBuffer(len);
  key.GetString(absl::MakeSpan(buffer, len));
  if (opts.matcher && !opts.matcher->Matches(string_view{buffer, len})) {
    res->UndoAppend(buffer);
    return false;
  }
  return true;
}

bool ScanCb(const OpArgs& op_args, PrimeIterator prime_it, const ScanOpts& opts, ScanResult* res) {
  auto& db_slice = op_args.GetDbSlice();

  // Passing the raw iterator is safe: OpScan prevents preemption for the whole traversal.
  // clang-format off
  switch (db_slice.TryExpire(op_args.db_cntx, prime_it)) {
    case DbSlice::ExpireResult::Valid:
      break;
    // Hide expired keys when expiry is paused, except for mutation commands.
    [[unlikely]] case DbSlice::ExpireResult::ExpiryPaused:
      if (!opts.for_mutation)
        return false;
      break;
    [[unlikely]] case DbSlice::ExpireResult::Deleted:
    [[unlikely]] case DbSlice::ExpireResult::Deferred:
      return false;
  }
  // clang-format on

  bool matches = !opts.type_filter || prime_it->second.ObjType() == opts.type_filter;
  if (opts.mask.has_value()) {
    if (opts.mask == ScanOpts::Mask::Volatile) {
      matches &= prime_it->first.HasExpire();
    } else if (opts.mask == ScanOpts::Mask::Permanent) {
      matches &= !prime_it->first.HasExpire();
    } else if (opts.mask == ScanOpts::Mask::Accessed) {
      matches &= prime_it->first.WasTouched();
    } else if (opts.mask == ScanOpts::Mask::Untouched) {
      matches &= !prime_it->first.WasTouched();
    }
  }
  if (!matches)
    return false;

  if (opts.min_malloc_size > 0 && prime_it->second.MallocUsed() < opts.min_malloc_size) {
    return false;
  }

  if (opts.bucket_id != UINT_MAX && opts.bucket_id != prime_it.bucket_id()) {
    return false;
  }

  return MatchAndAppendKey(prime_it->first, opts, res);
}

void OpScan(const OpArgs& op_args, const ScanOpts& scan_opts, uint64_t* cursor, ScanResult* vec) {
  auto& db_slice = op_args.GetDbSlice();
  DCHECK(db_slice.IsDbValid(op_args.db_cntx.db_index));

  unsigned cnt = 0;

  VLOG(1) << "PrimeTable " << db_slice.shard_id() << "/" << op_args.db_cntx.db_index << " has "
          << db_slice.DbSize(op_args.db_cntx.db_index);

  PrimeTable::Cursor cur{*cursor};
  auto* prime_table = db_slice.GetTables(op_args.db_cntx.db_index);

  const auto start_cycles = base::CycleClock::Now();

  // Don't allow it to monopolize cpu time.
  // Approximately 30 microseconds.
  const uint64_t timeout_cycles = base::CycleClock::Frequency() >> 15;

  {
    // Disable flush journal changes to prevent preemption in traverse.
    journal::DisableFlushGuard journal_flush_guard;
    do {
      cur = prime_table->Traverse(
          cur, [&](PrimeIterator it) { cnt += ScanCb(op_args, it, scan_opts, vec); });
    } while (cur && cnt < scan_opts.limit &&
             (base::CycleClock::Now() - start_cycles) < timeout_cycles);
  }

  // Outside the atomic section: sending may suspend.
  db_slice.SendQueuedExpiredKeyEvents();

  VLOG(1) << "OpScan " << db_slice.shard_id() << " cursor: " << cur.token();
  *cursor = cur.token();
}

uint64_t ScanGeneric(uint64_t cursor, const ScanOpts& scan_opts, ScanResult* keys,
                     ConnectionContext* cntx) {
  ShardId sid = cursor % 1024;

  EngineShardSet* ess = shard_set;
  unsigned shard_count = ess->size();
  constexpr uint64_t kMaxScanTimeMs = 50;

  // Dash table returns a cursor with its right byte empty. We will use it
  // for encoding shard index. For now scan has a limitation of 255 shards.
  CHECK_LT(shard_count, 1024u);

  if (sid >= shard_count) {  // protection
    return 0;
  }

  cursor >>= 10;
  DbContext db_cntx{cntx->ns, cntx->conn_state.db_index, GetCurrentTimeMs(), false, true};

  do {
    auto cb = [&] {
      OpArgs op_args{EngineShard::tlocal(), nullptr, db_cntx};
      OpScan(op_args, scan_opts, &cursor, keys);
    };

    // Avoid deadlocking, if called from shard queue script
    if (EngineShard::tlocal() && EngineShard::tlocal()->shard_id() == sid) {
      cb();
      util::ThisFiber::Yield();
    } else {
      ess->Await(sid, cb);
    }

    if (cursor == 0) {
      ++sid;
      if (unsigned(sid) == shard_count)
        break;
    }

    // Break after kMaxScanTimeMs.
    uint64_t time_now_ms = GetCurrentTimeMs();
    if (time_now_ms > db_cntx.time_now_ms + kMaxScanTimeMs) {
      break;
    }
  } while (keys->size() < scan_opts.limit);

  if (sid < shard_count) {
    cursor = (cursor << 10) | sid;
  } else {
    DCHECK_EQ(0u, cursor);
  }

  return cursor;
}

void OpScanAndDelete(const OpArgs& op_args, const ScanOpts& scan_opts, uint64_t* cursor,
                     uint32_t* deleted) {
  ScanResult keys{scan_opts.limit};
  OpScan(op_args, scan_opts, cursor, &keys);

  auto& db_slice = op_args.GetDbSlice();
  uint32_t count = 0;
  for (size_t i = 0; i < keys.size(); ++i) {
    string_view key = keys[i];
    auto it = db_slice.FindMutable(op_args.db_cntx, key).it;  // post_updater runs immediately
    if (!IsValid(it))
      continue;
    db_slice.DelAtomic(op_args.db_cntx, it.GetInnerIt());
    RecordDelete(op_args.db_cntx.db_index, key);
    ++count;
  }
  *deleted += count;
}

uint64_t RmGeneric(uint64_t cursor, const ScanOpts& scan_opts, uint32_t* deleted, Transaction* tx) {
  ShardId sid = cursor % 1024;

  unsigned shard_count = shard_set->size();
  constexpr uint64_t kMaxRmTimeMs = 100;

  CHECK_LT(shard_count, 1024u);

  *deleted = 0;

  if (sid >= shard_count) {
    tx->Conclude();
    return 0;
  }

  cursor >>= 10;
  const uint64_t deadline_ms = GetCurrentTimeMs() + kMaxRmTimeMs;

  // RM runs as a no-key transaction spanning all shards, so each scan+delete hop executes as the
  // shard's running_tx: no other transaction can walk or mutate the value while the callback runs,
  // which is what makes deleting the key safe without a key lock. Between hops the shard is free.
  while (sid < shard_count) {
    uint64_t shard_cursor = cursor;
    tx->Execute(
        [sid, &scan_opts, &shard_cursor, deleted](Transaction* t, EngineShard* shard) {
          if (shard->shard_id() == sid)
            OpScanAndDelete(t->GetOpArgs(shard), scan_opts, &shard_cursor, deleted);
          return OpStatus::OK;
        },
        /*conclude=*/false);
    cursor = shard_cursor;

    if (cursor == 0)  // this shard is exhausted, move to the next one
      ++sid;

    if (*deleted >= scan_opts.limit || GetCurrentTimeMs() >= deadline_ms)
      break;
  }

  tx->Conclude();

  if (sid < shard_count) {
    cursor = (cursor << 10) | sid;
  } else {
    DCHECK_EQ(0u, cursor);
    cursor = 0;
  }

  return cursor;
}

OpStatus OpExpire(OpArgs op_args, string_view key, const DbSlice::ExpireParams& params) {
  auto& db_slice = op_args.GetDbSlice();
  op_args.db_cntx.is_omittable_operation = true;  // See DbSlice::DetermineOmitPossibility

  auto find_res = db_slice.FindMutable(op_args.db_cntx, key);
  if (!IsValid(find_res.it)) {
    return OpStatus::KEY_NOTFOUND;
  }

  find_res.post_updater.Run();
  auto res = db_slice.UpdateExpire(op_args.db_cntx, find_res.it, params);

  // If the value was deleted, replicate as DEL.
  // Else, replicate as PEXPIREAT with exact time.
  if (op_args.shard->journal() && res.ok()) {
    if (find_res.omitted_journal) {
      journal::ClearBuffer();
    } else if (res.value() == -1) {
      RecordJournal(op_args, "DEL"sv, ArgSlice{key});
    } else {
      auto time = absl::StrCat(res.value());
      // Note: Don't forget to change this when adding arguments to expire commands.
      RecordJournal(op_args, "PEXPIREAT"sv, ArgSlice{key, time});
    }
  }

  if (res.ok() && res.value() == -1) {
    db_slice.SendExpiredKeyEvent(op_args.db_cntx, key);
  }

  return res.status();
}

#ifdef WITH_COLLECTION_CMDS
OpResult<vector<long>> OpFieldExpire(const OpArgs& op_args, string_view key, uint32_t ttl_sec,
                                     CmdArgList values) {
  auto& db_slice = op_args.GetDbSlice();
  auto [it, auto_updater, is_new, _] = db_slice.FindMutable(op_args.db_cntx, key);

  if (!IsValid(it)) {
    std::vector<long> res(values.size(), -2);
    return res;
  }
  if (it->second.ObjType() != OBJ_SET && it->second.ObjType() != OBJ_HASH)
    return OpStatus::WRONG_TYPE;

  PrimeValue* pv = &it->second;
  if (pv->ObjType() == OBJ_HASH) {
    auto_updater.Run();
    return HSetFamily::ExpireFields(op_args, key, ttl_sec, values);
  }
  if (pv->IsExternal() && !pv->IsCool())
    return OpStatus::CANCELLED;  // can't mutate offloaded values synchronously

  // Only a TTL-carrying StringSet can hold lazily expired members needing compensation.
  const bool had_member_expiry = pv->Encoding() == kEncodingStrMap2 && pv->HasMemberExpiration();
  auto result = SetFamily::SetFieldsExpireTime(op_args, ttl_sec, values, pv);
  // Finalize memory accounting before potential deletion.
  auto_updater.Run();
  bool key_deleted = DeleteCollectionIfEmpty(db_slice, op_args.db_cntx, key, *pv);

  // Delete lazily expired members on lagging replicas so replay cannot revive them.
  // The cleanup above may journal DEL and yield; use only locals from here on.
  if (!key_deleted && op_args.shard->journal()) {
    if (had_member_expiry) {
      absl::InlinedVector<std::string_view, 4> missing{key};
      for (size_t i = 0; i < values.size(); ++i) {
        if (result[i] == -2)
          missing.push_back(values[i]);
      }
      if (missing.size() > 1)
        RecordJournal(op_args, "SREM"sv, missing);
    }
    // FIELDEXPIRE is NO_AUTOJOURNAL because the hash branch above journals its own effect.
    string ttl = absl::StrCat(ttl_sec);
    absl::InlinedVector<std::string_view, 6> args{key, ttl};
    args.insert(args.end(), values.begin(), values.end());
    RecordJournal(op_args, "FIELDEXPIRE"sv, args);
  }
  return result;
}

// returns -2 if the key was not found, -3 if the field was not found,
// -1 if ttl on the field was not found.
OpResult<long> OpFieldTtl(Transaction* t, EngineShard* shard, string_view key, string_view field) {
  auto& db_slice = t->GetDbSlice(shard->shard_id());
  const DbContext& db_cntx = t->GetDbContext();
  auto it = db_slice.FindReadOnly(db_cntx, key);
  if (!IsValid(it))
    return -2;

  if (it->second.ObjType() != OBJ_SET && it->second.ObjType() != OBJ_HASH)
    return OpStatus::WRONG_TYPE;

  if (it->second.IsExternal() && !it->second.IsCool())
    return OpStatus::CANCELLED;  // can't inspect offloaded values synchronously

  int32_t res = FieldExpireTime(db_cntx, it->second, field);
  DeleteCollectionIfEmpty(db_slice, db_cntx, key, it->second);
  return res <= 0 ? res : int32_t(res - MemberTimeSeconds(db_cntx.time_now_ms));
}
#else
OpResult<vector<long>> OpFieldExpire(const OpArgs& op_args, string_view key, uint32_t ttl_sec,
                                     CmdArgList values) {
  return OpStatus::SKIPPED;
}
OpResult<long> OpFieldTtl(Transaction* t, EngineShard* shard, string_view key, string_view field) {
  return OpStatus::SKIPPED;
}

#endif

OpResult<uint32_t> OpStick(const OpArgs& op_args, const ShardArgs& keys) {
  DVLOG(1) << "Stick: " << keys.Front();

  auto& db_slice = op_args.GetDbSlice();

  uint32_t res = 0;
  for (string_view key : keys) {
    auto find_res = db_slice.FindMutable(op_args.db_cntx, key);
    if (IsValid(find_res.it) && !find_res.it->first.IsSticky()) {
      find_res.it->first.SetSticky(true);
      ++res;
    }
  }

  return res;
}

OpResult<uint64_t> OpExpireTime(Transaction* t, EngineShard* shard, string_view key) {
  auto& db_slice = t->GetDbSlice(shard->shard_id());
  auto it = db_slice.FindReadOnly(t->GetDbContext(), key);
  if (!IsValid(it))
    return OpStatus::KEY_NOTFOUND;

  if (!it->first.HasExpire())
    return OpStatus::SKIPPED;

  int64_t expire_ms = it->first.GetExpireTime();
  // Expiry may be disabled (CLIENT PAUSE, replica): a key past its deadline is logically gone.
  if (expire_ms <= int64_t(t->GetDbContext().time_now_ms))
    return OpStatus::KEY_NOTFOUND;
  return expire_ms;
}

// OpMove touches multiple databases (op_args.db_idx, target_db), so it assumes it runs
// as a global transaction.
// TODO: Allow running OpMove without a global transaction.
OpStatus OpMove(const OpArgs& op_args, string_view key, DbIndex target_db) {
  auto& db_slice = op_args.GetDbSlice();

  // Fetch value at key in current db.
  auto from_res = db_slice.FindMutable(op_args.db_cntx, key);
  if (!IsValid(from_res.it))
    return OpStatus::KEY_NOTFOUND;

  // We must prepare tiered values for transfer to break any back references from disk to this key
  if (auto* ts = op_args.shard->tiered_storage(); ts && from_res.it->second.IsExternal()) {
    if (!ts->PrepareKeyForTransfer(op_args.db_cntx.db_index, key, &from_res.it->second))
      return OpStatus::IO_ERROR;
    from_res.post_updater.ResyncBaseline();  // the read may have uploaded the value
  }

  // Ensure target database exists.
  db_slice.ActivateDb(target_db);

  // Fetch value at key in target db.
  DbContext target_cntx = op_args.db_cntx;
  target_cntx.db_index = target_db;
  auto to_res = db_slice.FindReadOnly(target_cntx, key);
  if (IsValid(to_res))
    return OpStatus::KEY_EXISTS;

  // Existing DB 0 values may still be external during the initial sweep, and values entering
  // DB 0 from another database were never covered by its resident gate.
  if (op_args.db_cntx.db_index == 0 || target_db == 0) {
    OpStatus status =
        MaterializeHashForDb0Search(op_args.db_cntx.db_index, key, &from_res, op_args.shard);
    if (status != OpStatus::OK)
      return status;
  }

  bool sticky = from_res.it->first.IsSticky();
  uint64_t exp_ts = from_res.it->first.GetExpireTime();

  // Reserve the destination before changing the source. Insertion and expiry may allocate.
  DbSlice::ItAndUpdater add_res;
  try {
    auto op_result = db_slice.AddNew(target_cntx, key, PrimeValue{}, 0);
    if (!op_result) {
      from_res.post_updater.Cancel();
      return op_result.status();
    }
    add_res = std::move(*op_result);
    if (exp_ts)
      db_slice.AddExpire(target_db, add_res.it, exp_ts);
    RemoveKeyFromIndexesIfNeeded(key, op_args.db_cntx, from_res.it->second, op_args.shard);
  } catch (const std::bad_alloc&) {
    from_res.post_updater.Cancel();
    add_res.post_updater.Cancel();
    db_slice.RollbackEmptyInsert(target_cntx, key);
    throw;
  }
  add_res.it->first.SetSticky(sticky);

  from_res.post_updater.ReduceHeapUsage();
  add_res.it->second = std::move(from_res.it->second);
  db_slice.DelMutable(op_args.db_cntx, std::move(from_res));
  AddKeyToIndexesIfNeeded(key, target_cntx, add_res.it->second, op_args.shard);

  // When tiering is enabled, update tiered-storage metadata for partial moved values.
  if (EngineShard::tlocal()->tiered_storage()) {
    if (add_res.it->second.ObjType() == OBJ_LIST && add_res.it->second.Encoding() == kEncodingQL2) {
      auto* ql = static_cast<QList*>(add_res.it->second.RObjPtr());
      ql->SetDbIndex(target_db);
    }
  }

  auto bc = op_args.db_cntx.ns->GetBlockingController(op_args.shard->shard_id());
  if (add_res.it->second.ObjType() == OBJ_LIST && bc) {
    bc->Awaken(target_db, key);
  }

  return OpStatus::OK;
}

OpResult<void> OpRen(const OpArgs& op_args, string_view from_key, string_view to_key,
                     bool destination_should_not_exist) {
  auto* es = op_args.shard;
  auto& db_slice = op_args.GetDbSlice();
  auto from_res = db_slice.FindMutable(op_args.db_cntx, from_key);
  if (!IsValid(from_res.it))
    return OpStatus::KEY_NOTFOUND;

  if (from_key == to_key)
    return destination_should_not_exist ? OpStatus::KEY_EXISTS : OpStatus::OK;

  if (destination_should_not_exist && IsValid(db_slice.FindReadOnly(op_args.db_cntx, to_key)))
    return OpStatus::KEY_EXISTS;

  if (op_args.db_cntx.db_index == 0) {
    OpStatus status = MaterializeHashForDb0Search(0, from_key, &from_res, op_args.shard);
    if (status != OpStatus::OK)
      return status;
  }

  // We must prepare tiered values for transfer to break any back references from disk to this key
  if (auto* ts = es->tiered_storage(); ts && from_res.it->second.IsExternal()) {
    if (!ts->PrepareKeyForTransfer(op_args.db_cntx.db_index, from_key, &from_res.it->second))
      return OpStatus::IO_ERROR;
    from_res.post_updater.ResyncBaseline();  // the read may have uploaded the value
  }

  bool is_prior_list = false;
  auto to_res = db_slice.FindMutable(op_args.db_cntx, to_key);
  if (IsValid(to_res.it)) {
    if (op_args.db_cntx.db_index == 0) {
      OpStatus status = MaterializeHashForDb0Search(0, to_key, &to_res, op_args.shard);
      // Destination materialization can suspend. Cluster slot flushing may remove the source
      // despite the transaction lock, so do not retain its updater or dereference it afterward.
      if (!IsValid(from_res.it)) {
        from_res.post_updater.Cancel();
        return OpStatus::IO_ERROR;
      }
      if (status != OpStatus::OK)
        return status;
    }

    is_prior_list = (to_res.it->second.ObjType() == OBJ_LIST);
  }

  // Delete the "from" document from the search index before deleting from the database
  RemoveKeyFromIndexesIfNeeded(from_key, op_args.db_cntx, from_res.it->second, op_args.shard);

  bool sticky = from_res.it->first.IsSticky();
  uint64_t exp_ts = from_res.it->first.GetExpireTime();
  from_res.post_updater.ReduceHeapUsage();

  // we keep the value we want to move.
  PrimeValue from_obj = std::move(from_res.it->second);

  // When tiering is enabled, update tiered-storage metadata to the new key. Must run before
  // any post_updater.Run() so the size delta from the (possibly longer) new key's storage is
  // captured by that updater's memory accounting, instead of being silently dropped.
  auto retier_key = [&](const DbSlice::Iterator& it) {
    if (EngineShard::tlocal()->tiered_storage() && it->second.ObjType() == OBJ_LIST &&
        it->second.Encoding() == kEncodingQL2) {
      auto* ql = static_cast<QList*>(it->second.RObjPtr());
      ql->SetKey(to_key);
    }
  };

  if (IsValid(to_res.it)) {
    to_res.post_updater.ReduceHeapUsage();
    db_slice.PrepareOverwrite(op_args.db_cntx, to_key, &to_res.it->second);
    to_res.it->second = std::move(from_obj);

    if (exp_ts) {
      db_slice.AddExpire(op_args.db_cntx.db_index, to_res.it, exp_ts);
    } else {
      db_slice.RemoveExpire(op_args.db_cntx.db_index, to_res.it);
    }

    to_res.it->first.SetSticky(sticky);
    retier_key(to_res.it);
    to_res.post_updater.Run();

    db_slice.DelMutable(op_args.db_cntx, std::move(from_res));
  } else {
    // Here we first delete from_it because AddNew below could invalidate from_it.
    // On the other hand, AddNew does not rely on the iterators - this is why we keep
    // the value in `from_obj`.
    db_slice.DelMutable(op_args.db_cntx, std::move(from_res));
    auto op_result = db_slice.AddNew(op_args.db_cntx, to_key, std::move(from_obj), exp_ts);
    RETURN_ON_BAD_STATUS(op_result);
    to_res = std::move(*op_result);
    to_res.it->first.SetSticky(sticky);
    retier_key(to_res.it);
  }

  AddKeyToIndexesIfNeeded(to_key, op_args.db_cntx, to_res.it->second, op_args.shard);

  auto bc = op_args.db_cntx.ns->GetBlockingController(es->shard_id());
  if (!is_prior_list && to_res.it->second.ObjType() == OBJ_LIST && bc) {
    bc->Awaken(op_args.db_cntx.db_index, to_key);
  }
  return OpStatus::OK;
}

OpResult<uint64_t> OpTtl(Transaction* t, EngineShard* shard, string_view key) {
  auto opExpireTimeResult = OpExpireTime(t, shard, key);

  if (opExpireTimeResult) {
    auto now = t->GetDbContext().time_now_ms;
    DCHECK_GT(now, 0u);

    int64_t ttl_ms = opExpireTimeResult.value() - now;
    DCHECK_GT(ttl_ms, 0);  // Otherwise FindReadOnly would return null.
    return ttl_ms;
  } else {
    return opExpireTimeResult;
  }
}

ErrorReply RenameGeneric(string_view src_key, string_view dest_key,
                         bool destination_should_not_exist, Transaction* tx) {
  if (tx->GetUniqueShardCnt() == 1) {
    tx->ReviveAutoJournal();  // Safe to use RENAME with single shard
    auto cb = [&](Transaction* t, EngineShard* shard) {
      return OpRen(t->GetOpArgs(shard), src_key, dest_key, destination_should_not_exist);
    };
    OpResult<void> result = tx->ScheduleSingleHopT(std::move(cb));

    return result.status();
  }

  Renamer renamer{tx, src_key, dest_key, shard_set->size()};
  return renamer.Rename(destination_should_not_exist);
}

void ExpireTimeGeneric(string_view key, TimeUnit unit, CommandContext* cmd_cntx) {
  auto cb = [&](Transaction* t, EngineShard* shard) { return OpExpireTime(t, shard, key); };
  OpResult<uint64_t> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));

  if (result) {
    long ttl = (unit == TimeUnit::SEC) ? (result.value() + 500) / 1000 : result.value();
    cmd_cntx->SendLong(ttl);
    return;
  }

  switch (result.status()) {
    case OpStatus::KEY_NOTFOUND:
      cmd_cntx->SendLong(-2);
      break;
    default:
      LOG_IF(ERROR, result.status() != OpStatus::SKIPPED)
          << "Unexpected status " << result.status();
      cmd_cntx->SendLong(-1);
      break;
  }
}

void TtlGeneric(string_view key, TimeUnit unit, CommandContext* cmd_cntx) {
  auto cb = [&](Transaction* t, EngineShard* shard) { return OpTtl(t, shard, key); };
  OpResult<uint64_t> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));

  if (result) {
    long ttl = (unit == TimeUnit::SEC) ? (result.value() + 500) / 1000 : result.value();
    cmd_cntx->SendLong(ttl);
    return;
  }

  switch (result.status()) {
    case OpStatus::KEY_NOTFOUND:
      cmd_cntx->SendLong(-2);
      break;
    default:
      LOG_IF(ERROR, result.status() != OpStatus::SKIPPED)
          << "Unexpected status " << result.status();
      cmd_cntx->SendLong(-1);
      break;
  }
}

struct ExpireArgs {
  string_view key;
  int64_t value = 0;
  int32_t flags = EXPIRE_ALWAYS;
};

ExpireArgs ParseExpireArgs(CmdArgParser* parser) {
  static constexpr auto kGrammar =
      Compile(Args(&ExpireArgs::key, &ExpireArgs::value),
              Options(Flags(&ExpireArgs::flags, "NX", int32_t{EXPIRE_NX}, "XX", int32_t{EXPIRE_XX},
                            "GT", int32_t{EXPIRE_GT}, "LT", int32_t{EXPIRE_LT})));
  auto args = kGrammar.Apply(parser);
  parser->Finalize("Unsupported option: ");

  // NX with GT/LT is allowed as a deliberate extension, see docs/differences.md.
  if ((args.flags & EXPIRE_NX) && (args.flags & EXPIRE_XX))
    parser->ReportCustom("NX and XX, GT or LT options at the same time are not compatible");
  if ((args.flags & EXPIRE_GT) && (args.flags & EXPIRE_LT))
    parser->ReportCustom("GT and LT options at the same time are not compatible");
  return args;
}

// Deletion with possible journal omits - autojournaling must be disabled
OpResult<uint32_t> OpDelV2(const OpArgs& op_args, const ShardArgs& keys, bool async) {
  bool journal_enabled = op_args.shard->journal();
  auto& db_slice = op_args.GetDbSlice();

  uint32_t deleted_cnt = 0;
  absl::InlinedVector<std::string_view, 5> journal_args;

  for (string_view key : keys) {
    auto it = db_slice.FindMutable(op_args.db_cntx, key);
    it.post_updater.Run();  // Run before Del

    if (!IsValid(it.it))
      continue;

    db_slice.DelAtomic(op_args.db_cntx, it.it.GetInnerIt(), nullptr, async);
    ++deleted_cnt;

    // If journal write was not omitted, append to journal
    if (journal_enabled && !it.omitted_journal)
      journal_args.push_back(key);
  }

  if (journal_enabled) {
    if (!journal_args.empty())
      RecordJournal(op_args, "DEL", journal_args);
    else if (deleted_cnt > 0)  // operations that are not in lsn log
      journal::ClearBuffer();
  }

  return deleted_cnt;
}

}  // namespace

static cmd::CmdR CmdDel(CmdArgParser parser, CommandContext* cmd_cntx) {
  bool async_unlink =
      cmd_cntx->cid()->name() == "UNLINK" && absl::GetFlag(FLAGS_unlink_experimental_async);

  std::atomic_uint32_t result = 0;
  auto cb = [&](Transaction* tx, EngineShard* es) {
    auto args = tx->GetShardArgs(es->shard_id());
    auto op_args = tx->GetOpArgs(es);

    op_args.db_cntx.is_omittable_operation = true;
    auto res = OpDelV2(op_args, args, async_unlink);

    result.fetch_add(res.value_or(0), memory_order_relaxed);
    return OpStatus::OK;
  };

  co_await cmd::SingleHop(cb);
  uint32_t del_cnt = result.load(memory_order_relaxed);

  auto* rb = cmd_cntx->rb();
  if (cmd_cntx->mc_command()) {
    MCRender mc_render{cmd_cntx->mc_command()->cmd_flags};
    rb->SendSimpleString(del_cnt ? mc_render.RenderDeleted() : mc_render.RenderNotFound());
  } else {
    rb->SendLong(del_cnt);
  }
  co_return std::nullopt;
}

void GenericFamily::Delex(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  if (auto err = parser.TakeError(); err) {
    return cmd_cntx->SendError(err.MakeReply());
  }

  // Parse optional condition
  enum class Condition : uint8_t { NONE, IFEQ, IFNE, IFDEQ, IFDNE };
  Condition cond = Condition::NONE;
  string_view compare_value;

  if (!parser.HasNext()) {
    // DELEX key - no condition, behaves like DEL
    cond = Condition::NONE;
  } else {
    string_view opt = parser.Next();
    if (!parser.HasNext()) {
      // DELEX key <something> - invalid, needs both condition and value
      // TODO: include error type in error reply
      return cmd_cntx->SendError(WrongNumArgsError("DELEX"), kSyntaxErrType);
    }
    compare_value = parser.Next();
    if (parser.HasNext()) {
      return cmd_cntx->SendError(WrongNumArgsError("DELEX"), kSyntaxErrType);
    }

    if (absl::EqualsIgnoreCase(opt, "IFEQ")) {
      cond = Condition::IFEQ;
    } else if (absl::EqualsIgnoreCase(opt, "IFNE")) {
      cond = Condition::IFNE;
    } else if (absl::EqualsIgnoreCase(opt, "IFDEQ")) {
      cond = Condition::IFDEQ;
    } else if (absl::EqualsIgnoreCase(opt, "IFDNE")) {
      cond = Condition::IFDNE;
    } else {
      return cmd_cntx->SendError(UnknownSubCmd(opt, "DELEX"), kSyntaxErrType);
    }
  }

  if (auto err = parser.TakeError(); err) {
    // DELEX key <something> - invalid, needs both condition and value
    // TODO: include error type in error reply
    return cmd_cntx->SendError(WrongNumArgsError("DELEX"), kSyntaxErrType);
  }

  // If no condition, delegate to standard DEL
  if (cond == Condition::NONE) {
    CmdDel(CmdArgParser{cmd_cntx->tail_args()}, cmd_cntx);
    return;
  }

  auto compare_str = [&](string_view val) {
    bool is_digest = (cond == Condition::IFDEQ || cond == Condition::IFDNE);

    if (is_digest) {
      string dig = XXH3_Digest(val);
      return (dig == compare_value) == (cond == Condition::IFDEQ);
    }
    return (val == compare_value) == (cond == Condition::IFEQ);
  };

  // Execute conditional delete
  auto cb = [key, compare_str](Transaction* tx, EngineShard* es) -> OpResult<uint32_t> {
    auto& db_slice = tx->GetDbSlice(es->shard_id());

    // Compare on a read-only lookup, like GET: a key that is not deleted must not count as
    // modified, which would abort transactions that WATCH it.
    auto it_res = db_slice.FindReadOnly(tx->GetDbContext(), key, OBJ_STRING);
    if (!it_res.ok()) {
      if (it_res.status() == OpStatus::KEY_NOTFOUND)
        return 0;
      return it_res.status();
    }

    const PrimeValue& pv = (*it_res)->second;
    bool should_delete = false;
    if (pv.IsExternal()) {
      util::fb2::Future<io::Result<bool>> fut = ReadTiered<bool>(
          tx->GetDbIndex(), key, pv, [&](string_view val) { return compare_str(val); },
          es->tiered_storage());

      auto result = fut.Get();
      if (!result)
        return OpStatus::IO_ERROR;
      should_delete = *result;
    } else {
      should_delete = compare_str(pv.ToString());
    }

    if (!should_delete)
      return 0;

    // The key is locked by this transaction, but a tiered read may have suspended the fiber,
    // so look it up again rather than reuse the read-only iterator.
    auto mut_res = db_slice.FindMutable(tx->GetDbContext(), key, OBJ_STRING);
    if (!mut_res.ok())
      return 0;
    db_slice.DelMutable(tx->GetDbContext(), std::move(*mut_res));

    // Replicate the deletion because the condition may differ on a replica.
    if (es->journal())
      RecordJournal(tx->GetOpArgs(es), "DEL"sv, ArgSlice{key});
    return 1;
  };

  OpResult<uint32_t> result = cmd_cntx->tx()->ScheduleSingleHopT(cb);

  if (result) {
    cmd_cntx->SendLong(*result);
  } else {
    cmd_cntx->SendError(result.status());
  }
}

void GenericFamily::Ping(CmdArgParser parser, CommandContext* cmd_cntx) {
  const bool has_msg = parser.HasNext();
  string_view msg = parser.NextOrDefault();
  if (parser.HasNext()) {
    return cmd_cntx->SendError(WrongNumArgsError("ping"), kSyntaxErrType);
  }

  // If a client in the subscribe state and in resp2 mode, it returns an array for some reason.
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  if (cmd_cntx->server_conn_cntx()->conn_state.subscribe_info && !rb->IsResp3()) {
    string_view resp[2] = {"pong", msg};
    return rb->SendBulkStrArr(resp);
  }

  if (!has_msg) {
    return cmd_cntx->SendSimpleString("PONG");
  }

  DVLOG(2) << "Ping " << msg;

  rb->SendBulkString(msg);
}

void GenericFamily::Exists(CmdArgParser parser, CommandContext* cmd_cntx) {
  VLOG(1) << "Exists " << parser.Peek();

  atomic_uint32_t result{0};

  auto cb = [&result](Transaction* t, EngineShard* shard) {
    ShardArgs args = t->GetShardArgs(shard->shard_id());
    auto res = OpExists(t->GetOpArgs(shard), args);
    result.fetch_add(res.value_or(0), memory_order_relaxed);

    return OpStatus::OK;
  };

  OpStatus status = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));
  CHECK_EQ(OpStatus::OK, status);

  return cmd_cntx->SendLong(result.load(memory_order_acquire));
}

void GenericFamily::Persist(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();

  auto cb = [&](Transaction* t, EngineShard* shard) { return OpPersist(t->GetOpArgs(shard), key); };

  OpStatus status = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));
  cmd_cntx->SendLong(status == OpStatus::OK);
}

void GenericFamily::Expire(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto args = parser.Next(ParseExpireArgs);
  if (auto err = parser.TakeError(); err) {
    return cmd_cntx->SendError(err.MakeReply());
  }

  auto cb = [&](Transaction* t, EngineShard* shard) {
    auto op_args = t->GetOpArgs(shard);
    DbSlice::ExpireParams params{TimeUnit::SEC, args.value, op_args.db_cntx.time_now_ms,
                                 /*cap=*/true};
    params.expire_options = args.flags;
    return OpExpire(op_args, args.key, params);
  };

  OpStatus status = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));
  cmd_cntx->SendLong(status == OpStatus::OK);
}

void GenericFamily::ExpireAt(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto args = parser.Next(ParseExpireArgs);
  if (auto err = parser.TakeError(); err) {
    return cmd_cntx->SendError(err.MakeReply());
  }

  // ExpireParams normalizes 0/negative inputs internally.
  DbSlice::ExpireParams params{TimeUnit::SEC, args.value};
  params.expire_options = args.flags;

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpExpire(t->GetOpArgs(shard), args.key, params);
  };
  OpStatus status = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));

  if (status == OpStatus::OUT_OF_RANGE) {
    return cmd_cntx->SendError(kExpiryOutOfRange);
  }

  cmd_cntx->SendLong(status == OpStatus::OK);
}

void GenericFamily::Keys(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view pattern = parser.Next();
  uint64_t cursor = 0;

  ScanOpts scan_opts;
  if (pattern != "*") {
    scan_opts.matcher.reset(new GlobMatcher{pattern, true});
  }

  scan_opts.limit = 512;
  auto output_limit = absl::GetFlag(FLAGS_keys_output_limit);
  ScanResult keys{scan_opts.limit};

  do {
    cursor = ScanGeneric(cursor, scan_opts, &keys, cmd_cntx->server_conn_cntx());
  } while (cursor != 0 && keys.size() < output_limit);

  keys.Send(static_cast<RedisReplyBuilder*>(cmd_cntx->rb()));
}

void GenericFamily::PexpireAt(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto args = parser.Next(ParseExpireArgs);
  if (auto err = parser.TakeError(); err) {
    return cmd_cntx->SendError(err.MakeReply());
  }

  // ExpireParams normalizes 0/negative inputs internally.
  DbSlice::ExpireParams params{TimeUnit::MSEC, args.value};
  params.expire_options = args.flags;

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpExpire(t->GetOpArgs(shard), args.key, params);
  };
  OpStatus status = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));

  if (status == OpStatus::OUT_OF_RANGE) {
    return cmd_cntx->SendError(kExpiryOutOfRange);
  } else {
    cmd_cntx->SendLong(status == OpStatus::OK);
  }
}

void GenericFamily::Pexpire(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto args = parser.Next(ParseExpireArgs);
  if (auto err = parser.TakeError(); err) {
    return cmd_cntx->SendError(err.MakeReply());
  }

  auto cb = [&](Transaction* t, EngineShard* shard) {
    auto op_args = t->GetOpArgs(shard);
    DbSlice::ExpireParams params{TimeUnit::MSEC, args.value, op_args.db_cntx.time_now_ms,
                                 /*cap=*/true};
    params.expire_options = args.flags;
    return OpExpire(op_args, args.key, params);
  };
  OpStatus status = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));

  if (status == OpStatus::OUT_OF_RANGE) {
    return cmd_cntx->SendError(kExpiryOutOfRange);
  }
  cmd_cntx->SendLong(status == OpStatus::OK);
}

void GenericFamily::Stick(CmdArgParser parser, CommandContext* cmd_cntx) {
  Transaction* transaction = cmd_cntx->tx();
  VLOG(1) << "Stick " << parser.Peek();

  atomic_uint32_t result{0};

  auto cb = [&result](const Transaction* t, EngineShard* shard) {
    ShardArgs args = t->GetShardArgs(shard->shard_id());
    auto res = OpStick(t->GetOpArgs(shard), args);
    result.fetch_add(res.value_or(0), memory_order_relaxed);

    return OpStatus::OK;
  };

  OpStatus status = transaction->ScheduleSingleHop(std::move(cb));
  CHECK_EQ(OpStatus::OK, status);

  DVLOG(2) << "Stick ts " << transaction->txid();

  uint32_t match_cnt = result.load(memory_order_relaxed);
  cmd_cntx->SendLong(match_cnt);
}

namespace {

struct SortEntryBase {
  string key;
  const string* bound_value = nullptr;
  vector<std::optional<string>> get_values;  // Stores fetched GET pattern values

  void BindValue(const std::string* value) {
    bound_value = value;
  }

  std::string_view ResultKey() const {
    if (bound_value) {
      return *bound_value;
    }
    return key;
  }
};

// Used to conditionally store double score
struct SortEntryScore : public SortEntryBase {
  double score;
};

// SortEntry stores all data required for sorting
template <bool ALPHA>
struct SortEntry
    // Store score only if we need it
    : public std::conditional_t<ALPHA, SortEntryBase, SortEntryScore> {
  bool Parse(string&& item) {
    if constexpr (!ALPHA) {
      if (!absl::SimpleAtod(item, &this->score)) {
        if (!item.empty()) {
          return false;
        }
        this->score = 0;
      }
      if (std::isnan(this->score)) {
        return false;
      }
    }
    this->key = std::move(item);
    return true;
  }

  bool Parse(int64_t item) {
    if constexpr (!ALPHA) {
      this->score = item;
    }
    this->key = absl::StrCat(item);
    return true;
  }

  static bool less(const SortEntry& l, const SortEntry& r) {
    if constexpr (!ALPHA) {
      if (l.score < r.score) {
        return true;
      } else if (r.score < l.score) {
        return false;
      }
      // to prevent unstrict order we compare values lexicographically
    }
    return l.key < r.key;
  }

  static bool greater(const SortEntry& l, const SortEntry& r) {
    return less(r, l);
  }
};

// std::variant of all possible vectors of SortEntries
using SortEntryList = std::variant<
    // Used when sorting by double values
    std::vector<SortEntry<false>>,
    // Used when sorting by string values
    std::vector<SortEntry<true>>>;

// Create SortEntryList based on runtime arguments
SortEntryList MakeSortEntryList(bool alpha) {
  if (alpha)
    return SortEntryList{std::vector<SortEntry<true>>{}};
  else
    return SortEntryList{std::vector<SortEntry<false>>{}};
}

// Iterate over container with generic function that accepts strings and ints
template <typename F> bool Iterate(const PrimeValue& pv, F&& func) {
  switch (pv.ObjType()) {
    case OBJ_LIST:
      return container_utils::IterateList(pv, func);
    case OBJ_SET:
      return container_utils::IterateSet(pv, func);
    case OBJ_ZSET:
      return container_utils::IterateSortedSet(
          pv, [&](container_utils::ContainerEntry ce, double) { return func(ce); });
    default:
      return false;
  }
}

// Create a SortEntryList from given key
OpResult<CompactObjType> OpFetchSortEntries(const OpArgs& op_args, std::string_view key,
                                            SortEntryList* dest) {
  using namespace container_utils;

  auto it = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, key);
  if (!IsValid(it)) {
    return OpStatus::KEY_NOTFOUND;
  }
  if (!IsContainer(it->second)) {
    return OpStatus::WRONG_TYPE;
  }

  bool success = std::visit(
      [&pv = it->second](auto& entries) {
        entries.reserve(pv.Size());
        return Iterate(pv, [&entries](const ContainerEntry& entry) {
          if (entry.IsString())
            return entries.emplace_back().Parse(entry.ToString());
          else
            return entries.emplace_back().Parse(entry.as_long());
        });
      },
      *dest);
  if (!success)
    return OpStatus::INVALID_NUMERIC_RESULT;

  auto obj_type = it->second.ObjType();

  // IterateSet may trigger lazy member expiry on sets with member-level TTL.
  // If all members expired, delete the now-empty key.
  if (obj_type == OBJ_SET && it->second.Size() == 0) {
    DeleteCollectionIfEmpty(op_args.GetDbSlice(), op_args.db_cntx, key, it->second);
  }

  return obj_type;
}

// Fetch container elements as strings (for BY pattern support)
OpResult<pair<vector<string>, CompactObjType>> OpFetchContainerElements(const OpArgs& op_args,
                                                                        std::string_view key) {
  using namespace container_utils;

  auto it = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, key);
  if (!IsValid(it)) {
    return OpStatus::KEY_NOTFOUND;
  }
  if (!IsContainer(it->second)) {
    return OpStatus::WRONG_TYPE;
  }

  vector<string> elements;
  elements.reserve(it->second.Size());

  auto obj_type = it->second.ObjType();

  // Enable lazy per-member expiry before iterating dense sets.  Without this,
  // IterateSet would skip expiry entirely and empty-set cleanup below would
  // depend on a prior command having set time_now_.
  it->second.SetMemberTime(MemberTimeSeconds(op_args.db_cntx.time_now_ms));

  Iterate(it->second, [&elements](const ContainerEntry& entry) {
    elements.emplace_back(entry.ToString());
    return true;
  });

  // IterateSet may trigger lazy member expiry.  Clean up empty set.
  if (obj_type == OBJ_SET && it->second.Size() == 0) {
    DeleteCollectionIfEmpty(op_args.GetDbSlice(), op_args.db_cntx, key, it->second);
  }

  return std::make_pair(std::move(elements), obj_type);
}

// Fetches a BY or GET pattern value: the string at `key`, or `field` of the hash at `key`.
// nullopt for a missing key or field, or a key of another type.
OpResult<std::optional<string>> OpFetchStringValue(const OpArgs& op_args, std::string_view key,
                                                   std::optional<std::string_view> field) {
  auto it = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, key);
  CompactObjType expected_type = field ? OBJ_HASH : OBJ_STRING;
  if (!IsValid(it) || it->second.ObjType() != expected_type) {
    return std::optional<string>{};
  }

  if (field)
    return HSetFamily::GetFieldValue(op_args, key, it->second, *field);

  auto value =
      ReadStringValue(op_args.db_cntx.db_index, key, it->second, op_args.shard->tiered_storage());
  RETURN_ON_BAD_STATUS(value);
  return std::optional<string>{std::move(*value)};
}

// A GET of a missing or non-string key replies null.
void SendGetValue(const std::optional<string>& value, RedisReplyBuilder* rb) {
  if (value)
    rb->SendBulkString(*value);
  else
    rb->SendNull();
}

// Runs `cb` on every shard in parallel fibers (it may block) and returns the first non-OK status.
template <typename F> OpStatus RunOnShards(F&& cb) {
  vector<OpStatus> statuses(shard_set->size(), OpStatus::OK);
  shard_set->RunBlockingInParallel(
      [&](EngineShard* shard) { statuses[shard->shard_id()] = cb(shard); });
  auto it = rng::find_if(statuses, [](OpStatus s) { return s != OpStatus::OK; });
  return it == statuses.end() ? OpStatus::OK : *it;
}

// A failed GET lookup aborts the command; the STORE hop may still be open.
void ConcludeWithError(CommandContext* cmd_cntx, OpStatus status) {
  cmd_cntx->tx()->Conclude();
  cmd_cntx->SendError(status);
}

template <typename IteratorBegin, typename IteratorEnd>
OpResult<uint32_t> OpStore(const OpArgs& op_args, std::string_view key, IteratorBegin&& start_it,
                           IteratorEnd&& end_it, bool has_get_patterns) {
  uint32_t len = 0;

  QList* ql_v2 = CompactObj::AllocateMR<QList>();
  QList::Where where = QList::TAIL;
  std::vector rpush_args{key};

  auto add_item = [&](const auto& value) {
    ql_v2->Push(value, where);
    if (op_args.shard->journal())
      rpush_args.push_back(value);
  };

  for (auto it = start_it; it != end_it; ++it) {
    if (has_get_patterns) {
      // Store all GET pattern values for this entry, a missing one as an empty string
      for (const auto& value : it->get_values)
        add_item(value ? string_view{*value} : string_view{});
    } else {
      // No GET patterns - store the element itself
      add_item(it->ResultKey());
    }
  }
  len = ql_v2->Size();

  if (len == 0) {
    CompactObj::DeleteMR<QList>(ql_v2);
    auto it_res = op_args.GetDbSlice().FindMutable(op_args.db_cntx, key);
    if (IsValid(it_res.it)) {
      op_args.GetDbSlice().DelMutable(op_args.db_cntx, std::move(it_res));
      if (op_args.shard->journal())
        RecordJournal(op_args, "DEL", {key});
    }
    return 0;
  }

  PrimeValue pv;
  pv.InitRobj(OBJ_LIST, kEncodingQL2, ql_v2);

  // This would overwrite existing value if any with new list.
  auto op_res = op_args.GetDbSlice().AddOrUpdate(op_args.db_cntx, key, std::move(pv), 0);
  RETURN_ON_BAD_STATUS(op_res);

  if (op_args.shard->journal()) {
    RecordJournal(op_args, "DEL", {key});
    RecordJournal(op_args, "RPUSH", rpush_args);
    if (op_res->it->first.IsSticky())
      RecordJournal(op_args, "STICK", {key});
  }

  return len;
}

struct SortBounds {
  uint32_t offset = 0;
  uint32_t count = 0;
};

struct SortParams {
  bool alpha = false;
  bool reversed = false;
  bool is_read_only = false;
  bool to_sort = true;

  optional<string_view> store_key;
  optional<SortBounds> bounds;

  // These options are parsed but currently not fully supported or used by the visitor.
  optional<string_view> by_pattern;
  vector<string_view> get_patterns;
};

void ParseSortGet(CmdArgParser* parser, SortParams* params) {
  params->get_patterns.push_back(parser->Next<string_view>());
}

constexpr string_view kSortByCrossSlotErr =
    "BY option of SORT denied in Cluster mode when keys formed by the pattern may be in different "
    "slots.";
constexpr string_view kSortGetCrossSlotErr =
    "GET option of SORT denied in Cluster mode when keys formed by the pattern may be in different "
    "slots.";

// A BY or GET pattern forms a key by replacing its first '*' with an element. A non-empty
// "->field" after the '*' selects a hash field of that key instead of a string value.
struct SortPattern {
  string_view prefix, suffix;
  optional<string_view> field;

  // nullopt for a pattern without '*', which forms no key.
  static optional<SortPattern> Parse(string_view pattern) {
    size_t star = pattern.find('*');
    if (star == string_view::npos)
      return nullopt;

    string_view suffix = pattern.substr(star + 1);
    optional<string_view> field;
    if (size_t arrow = suffix.find("->"); arrow != string_view::npos && arrow + 2 < suffix.size()) {
      field = suffix.substr(arrow + 2);
      suffix = suffix.substr(0, arrow);
    }
    return SortPattern{pattern.substr(0, star), suffix, field};
  }

  string Key(string_view elem) const {
    return absl::StrCat(prefix, elem, suffix);
  }
};

// Returns the slot of the keys formed by a BY or GET pattern, nullopt if they may be in different
// slots, i.e. no complete hashtag precedes the first wildcard. As in glob patterns, '?', '[' and
// '\' count as wildcards besides '*'. A pattern without wildcards is hashed as a whole.
optional<SlotId> PatternSlot(string_view pattern) {
  string_view head = pattern.substr(0, pattern.find_first_of("*?[\\"));

  // A complete hashtag before the wildcard is also the hashtag of every key formed by the pattern.
  if (head.size() < pattern.size() && LockTagOptions::instance().Tag(head).size() == head.size())
    return nullopt;
  return KeySlot(head);
}

template <typename C> auto GetSortRange(const C& entries, const optional<SortBounds>& bounds) {
  auto start_it = entries.begin();
  auto end_it = entries.end();
  if (bounds) {
    start_it += std::min<size_t>(bounds->offset, entries.size());
    end_it =
        entries.begin() + std::min<size_t>(size_t{bounds->offset} + bounds->count, entries.size());
  }

  return std::make_pair(start_it, end_it);
};

// Generic GET pattern fetcher that abstracts element access and result storage.
// Handles pattern expansion, shard distribution, and parallel fetching.
// Special pattern "#" returns the element value itself, a pattern without '*' returns null.
// Uses "read uncommitted" isolation - fetches values across shards without transaction guarantees.
//
// Template parameters:
//   ElementContainer: Container type holding elements (e.g., vector<string>, vector<SortEntry>)
//   ElementAccessor: Callable that returns string_view for element at index: (size_t) ->
//   string_view ResultSetter: Callable that stores fetched value: (size_t elem_idx, size_t
//   pattern_idx, string value) -> void
template <typename ElementContainer, typename ElementAccessor, typename ResultSetter>
OpStatus FetchGetPatternValues(const SortParams& params, const DbContext& db_cntx,
                               const ElementContainer& elements, ElementAccessor get_element_key,
                               ResultSetter set_result) {
  if (params.get_patterns.empty())
    return OpStatus::OK;

  vector<optional<SortPattern>> parsed;
  for (string_view pattern : params.get_patterns)
    parsed.push_back(SortPattern::Parse(pattern));

  // Build a list of all external keys to fetch, organized by shard
  // Structure: keys_by_shard[shard_id] = [(elem_idx, pattern_idx, ext_key), ...]
  vector<vector<tuple<size_t, size_t, string>>> keys_by_shard(shard_set->size());

  // Build external keys for each element and pattern
  for (size_t elem_idx = 0; elem_idx < elements.size(); ++elem_idx) {
    for (size_t pattern_idx = 0; pattern_idx < params.get_patterns.size(); ++pattern_idx) {
      std::string_view pattern = params.get_patterns[pattern_idx];

      if (pattern == "#") {
        // Special pattern - return the element itself, no external fetch needed
        set_result(elem_idx, pattern_idx, string(get_element_key(elem_idx)));
        continue;
      }

      // Build external key by replacing '*' with the actual element value
      if (!parsed[pattern_idx]) {
        // A pattern without '*' forms no key to get
        set_result(elem_idx, pattern_idx, nullopt);
        continue;
      }
      string ext_key = parsed[pattern_idx]->Key(get_element_key(elem_idx));

      ShardId sid = Shard(ext_key, shard_set->size());
      keys_by_shard[sid].emplace_back(elem_idx, pattern_idx, std::move(ext_key));
    }
  }

  // Fetch all external keys in parallel across shards
  return RunOnShards([&](EngineShard* shard) {
    ShardId sid = shard->shard_id();
    for (const auto& [elem_idx, pattern_idx, ext_key] : keys_by_shard[sid]) {
      auto value =
          OpFetchStringValue({shard, nullptr, db_cntx}, ext_key, parsed[pattern_idx]->field);
      if (!value)
        return value.status();
      set_result(elem_idx, pattern_idx, std::move(*value));
    }
    return OpStatus::OK;
  });
}

// Fetches external keys referenced by GET patterns and fills the get_values in sort entries.
// For each entry, fetches values for all GET patterns. Special pattern "#" returns the element
// itself. Uses "read uncommitted" isolation - fetches values across shards without transaction
// guarantees.
template <bool ALPHA>
OpStatus PopulateGetPatternValues(const SortParams& params, const DbContext& db_cntx,
                                  std::vector<SortEntry<ALPHA>>* entries) {
  DCHECK(!params.get_patterns.empty());

  // Pre-allocate get_values for each entry
  for (auto& entry : *entries) {
    entry.get_values.resize(params.get_patterns.size());
  }

  // Use generic fetcher with lambdas to access ResultKey() and store in entry.get_values
  return FetchGetPatternValues(
      params, db_cntx, *entries,
      [&](size_t idx) -> std::string_view { return (*entries)[idx].ResultKey(); },
      [&](size_t entry_idx, size_t pattern_idx, std::optional<string> value) {
        (*entries)[entry_idx].get_values[pattern_idx] = std::move(value);
      });
}

// Visitor to handle the actual sorting and reply generation
struct SortVisitor {
  const SortParams& params;
  CompactObjType result_type;
  CommandContext* cmd_cntx;
  vector<string> raw_elements;

  template <typename T> void operator()(T& entries) {
    using value_t = std::decay_t<decltype(entries)>::value_type;
    auto cmp = params.reversed ? &value_t::greater : &value_t::less;

    DCHECK(params.to_sort);

    DVLOG(2) << "Sorting " << entries.size() << " elements";

    // Sort logic
    if (params.bounds) {
      auto sort_it =
          entries.begin() +
          std::min<size_t>(size_t{params.bounds->offset} + params.bounds->count, entries.size());
      std::partial_sort(entries.begin(), sort_it, entries.end(), cmp);
    } else {
      rng::sort(entries, cmp);
    }

    // Fetch GET pattern values if needed
    if (!params.get_patterns.empty()) {
      OpStatus status = PopulateGetPatternValues(params, cmd_cntx->tx()->GetDbContext(), &entries);
      if (status != OpStatus::OK)
        return ConcludeWithError(cmd_cntx, status);
    }

    if (!params.store_key) {
      bool is_set = (result_type == OBJ_SET || result_type == OBJ_ZSET);
      bool has_get_patterns = !params.get_patterns.empty();
      DVLOG(2) << "Replying with sorted entries, count: " << entries.size();
      auto [start_it, end_it] = GetSortRange(entries, params.bounds);

      size_t num_entries = std::distance(start_it, end_it);
      size_t collection_size = has_get_patterns && !entries.empty()
                                   ? num_entries * entries.front().get_values.size()
                                   : num_entries;

      auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
      rb->StartCollection(collection_size, is_set ? CollectionType::SET : CollectionType::ARRAY);

      for (auto it = start_it; it != end_it; ++it) {
        if (has_get_patterns && !it->get_values.empty()) {
          // Send all GET pattern values for this entry
          for (const auto& value : it->get_values) {
            SendGetValue(value, rb);
          }
        } else {
          // No GET patterns - send the element itself
          rb->SendBulkString(it->ResultKey());
        }
      }
    } else {
      std::string_view store_key_sv = params.store_key.value();
      ShardId dest_sid = Shard(store_key_sv, shard_set->size());
      OpResult<uint32_t> store_len;
      bool has_get_patterns = !params.get_patterns.empty();

      auto store_callback = [&](Transaction* t, EngineShard* shard) {
        ShardId shard_id = shard->shard_id();
        if (shard_id == dest_sid) {
          auto [start_it, end_it] = GetSortRange(entries, params.bounds);
          store_len =
              OpStore(t->GetOpArgs(shard), store_key_sv, start_it, end_it, has_get_patterns);
        }
        return OpStatus::OK;
      };
      cmd_cntx->tx()->Execute(std::move(store_callback), true);

      if (store_len) {
        cmd_cntx->SendLong(store_len.value());
      } else {
        cmd_cntx->SendError(store_len.status());
      }
    }
  }
};

// Fetches external keys referenced by a BY pattern and fills the sort entries. We deliberately
// perform "read uncommitted" lookups across arbitrary shards, so this helper does not preserve the
// enclosing transaction's isolation guarantees.
OpStatus PopulateSortEntriesFromByPattern(const SortParams& params,
                                          const vector<string>& raw_elements,
                                          const DbContext& db_cntx, SortEntryList* sorted_entries) {
  DCHECK(params.by_pattern);

  vector<vector<pair<size_t, string>>> keys_by_shard(shard_set->size());
  optional<SortPattern> pattern = SortPattern::Parse(*params.by_pattern);
  DCHECK(pattern);
  for (size_t i = 0; i < raw_elements.size(); ++i) {
    string ext_key = pattern->Key(raw_elements[i]);
    ShardId sid = Shard(ext_key, shard_set->size());
    keys_by_shard[sid].emplace_back(i, std::move(ext_key));
  }

  std::visit([&](auto& entries) { entries.resize(raw_elements.size()); }, *sorted_entries);
  return RunOnShards([&](EngineShard* shard) {
    ShardId sid = shard->shard_id();
    return std::visit(
        [&](auto& dest) -> OpStatus {
          for (const auto& [idx, ext_key] : keys_by_shard[sid]) {
            auto external_value =
                OpFetchStringValue({shard, nullptr, db_cntx}, ext_key, pattern->field);
            if (!external_value)
              return external_value.status();
            auto& entry = dest[idx];
            if (!entry.Parse(std::move(*external_value).value_or(string{})))
              return OpStatus::INVALID_NUMERIC_RESULT;
            entry.BindValue(&raw_elements[idx]);
          }
          return OpStatus::OK;
        },
        *sorted_entries);
  });
}

// STORE with nothing to store still overwrites, i.e. deletes, the destination and replies 0.
void SortStoreNothing(string_view store_key, CommandContext* cmd_cntx) {
  ShardId dest_sid = Shard(store_key, shard_set->size());
  OpResult<uint32_t> store_len;
  cmd_cntx->tx()->Execute(
      [&](Transaction* t, EngineShard* shard) {
        if (shard->shard_id() == dest_sid) {
          vector<SortEntryBase> none;
          store_len = OpStore(t->GetOpArgs(shard), store_key, none.begin(), none.end(), false);
        }
        return OpStatus::OK;
      },
      true);
  if (store_len)
    cmd_cntx->SendLong(store_len.value());
  else
    cmd_cntx->SendError(store_len.status());
}

void SortGeneric(CmdArgParser parser, CommandContext* cmd_cntx, bool is_read_only) {
  std::string_view key = parser.Next();
  SortParams params;
  params.is_read_only = is_read_only;

  static constexpr auto kGrammar = Compile(Options(
      Exist("ALPHA", &SortParams::alpha), Map(&SortParams::reversed, "DESC", true, "ASC", false),
      Into(&SortParams::bounds, Field("LIMIT", &SortBounds::offset, &SortBounds::count)),
      IfNot(&SortParams::is_read_only, Field("STORE", &SortParams::store_key)),
      Field("BY", &SortParams::by_pattern), Action("GET", ParseSortGet)));
  kGrammar.Apply(&parser, &params);

  if (!parser.Finalize()) {
    return cmd_cntx->SendError(parser.TakeError().MakeReply());
  }

  // Validate BY pattern has exactly one '*'
  if (params.by_pattern) {
    size_t star_count = rng::count(*params.by_pattern, '*');
    if (star_count == 0) {
      // "nosort" pattern - no '*' means skip sorting, preserve insertion order
      params.to_sort = false;
      params.by_pattern.reset();
    } else if (star_count != 1) {
      return cmd_cntx->SendError(kSyntaxErr);
    }
  }

  // Validate GET patterns: each pattern must be "#" or have at most 1 asterisk
  for (const auto& pattern : params.get_patterns) {
    if (pattern == "#") {
      continue;  // Special pattern, always valid
    }
    size_t star_count = rng::count(pattern, '*');
    if (star_count > 1) {
      return cmd_cntx->SendError(kSyntaxErr);
    }
  }

  // The cluster slot check covers only the command's keys, so deny patterns that may form keys in
  // other slots than the sorted key.
  if (IsClusterEnabled()) {
    SlotId slot = KeySlot(key);
    if (params.by_pattern && PatternSlot(*params.by_pattern) != slot)
      return cmd_cntx->SendError(kSortByCrossSlotErr);

    for (string_view pattern : params.get_patterns) {
      if (pattern != "#" && PatternSlot(pattern) != slot)
        return cmd_cntx->SendError(kSortGetCrossSlotErr);
    }
  }

  // Asserting that if is_read_only as true, then store_key should not exist.
  DVLOG(1) << "is_read_only parameter: " << is_read_only
           << " and store_key parameter: " << bool(params.store_key);
  DCHECK(((is_read_only && !bool(params.store_key)) || !is_read_only));

  const DbContext db_cntx = cmd_cntx->tx()->GetDbContext();

  CompactObjType source_type = OBJ_STRING;  // undefined in this context

  // "BY nosort" or we need to sort by external keys - fetch unsorted first.
  bool fetch_unsorted = !params.to_sort || params.by_pattern;
  bool single_hop = !bool(params.store_key);
  vector<string> raw_elements;
  ShardId source_sid = Shard(key, shard_set->size());

  // The high level steps are:
  // 1. Fetch container elements (strings only, no parsing) if no sorting needed.
  // 2. If sorting needed, prepare SortEntryList and fetch external keys if BY pattern is used.
  // 3. Perform sorting and generate reply or store result if STORE option is used.
  // 4. If no sorting needed, reply with fetched raw elements (with LIMIT if any).
  if (fetch_unsorted) {
    // Step 1: Fetch container elements (strings only, no parsing)
    OpResult<pair<vector<string>, CompactObjType>> elem_result;

    auto fetch_cb = [&](Transaction* t, EngineShard* shard) {
      if (shard->shard_id() == source_sid) {
        elem_result = OpFetchContainerElements(t->GetOpArgs(shard), key);
      }
      return OpStatus::OK;
    };

    cmd_cntx->tx()->Execute(std::move(fetch_cb), single_hop);

    // elem_result->first is empty both for missing/empty containers and for errors;
    // use elem_result's OpStatus to distinguish actual error cases (e.g. WRONG_TYPE).
    if (elem_result->first.empty()) {
      if (elem_result != OpStatus::WRONG_TYPE && params.store_key)
        return SortStoreNothing(params.store_key.value(), cmd_cntx);
      cmd_cntx->tx()->Conclude();
      if (elem_result == OpStatus::WRONG_TYPE)
        return cmd_cntx->SendError(elem_result.status());
      else
        return static_cast<RedisReplyBuilder*>(cmd_cntx->rb())->SendEmptyArray();
    }

    raw_elements.swap(elem_result->first);
    source_type = elem_result->second;
  }

  if (params.to_sort) {
    // Step 2 and 3: Prepare SortEntryList, fetch external keys if needed, perform sorting

    auto sorted_entries =
        MakeSortEntryList(params.alpha);  // Numeric or alpha depending on params.alpha
    OpStatus sort_status = OpStatus::OK;

    // Handle BY pattern with external key lookups
    if (params.by_pattern) {
      DCHECK(source_type == OBJ_SET || source_type == OBJ_ZSET || source_type == OBJ_LIST);
      sort_status =
          PopulateSortEntriesFromByPattern(params, raw_elements, db_cntx, &sorted_entries);
    } else {  // No BY pattern, sort directly on fetched elements
      OpResult<CompactObjType> fetch_result;
      auto fetch_cb = [&](Transaction* t, EngineShard* shard) {
        // in case of SORT option, we fetch only on the source shard
        if (shard->shard_id() == source_sid) {
          fetch_result = OpFetchSortEntries(t->GetOpArgs(shard), key, &sorted_entries);
        }
        return OpStatus::OK;
      };

      cmd_cntx->tx()->Execute(std::move(fetch_cb), single_hop);
      sort_status = fetch_result.status();
      source_type = *fetch_result;
    }

    if (sort_status != OpStatus::OK) {
      DVLOG(2) << "Sorting failed with status " << sort_status;
      if (sort_status == OpStatus::KEY_NOTFOUND && params.store_key)
        return SortStoreNothing(params.store_key.value(), cmd_cntx);
      cmd_cntx->tx()->Conclude();
      if (sort_status == OpStatus::WRONG_TYPE || sort_status == OpStatus::IO_ERROR)
        return cmd_cntx->SendError(sort_status);
      if (sort_status == OpStatus::INVALID_NUMERIC_RESULT)
        return cmd_cntx->SendError("One or more scores can't be converted into double");
      return static_cast<RedisReplyBuilder*>(cmd_cntx->rb())->SendEmptyArray();
    }

    SortVisitor visitor{params, source_type, cmd_cntx, std::move(raw_elements)};
    std::visit(visitor, sorted_entries);
    return;
  }

  // No sorting required — either reply with raw elements or store them.
  DVLOG(1) << "Replying with unsorted " << raw_elements.size() << " elements from key " << key;
  DCHECK(!raw_elements.empty());

  // Fetch GET pattern values if needed (for unsorted path)
  vector<vector<std::optional<string>>> get_values_per_element;
  if (!params.get_patterns.empty()) {
    // Pre-allocate storage for GET pattern values
    get_values_per_element.resize(raw_elements.size(),
                                  vector<std::optional<string>>(params.get_patterns.size()));

    // Use generic fetcher with lambdas to access raw_elements and store in get_values_per_element
    OpStatus status = FetchGetPatternValues(
        params, db_cntx, raw_elements,
        [&](size_t idx) -> std::string_view { return raw_elements[idx]; },
        [&](size_t elem_idx, size_t pattern_idx, std::optional<string> value) {
          get_values_per_element[elem_idx][pattern_idx] = std::move(value);
        });
    if (status != OpStatus::OK)
      return ConcludeWithError(cmd_cntx, status);
  }

  if (params.store_key) {
    // STORE path: build SortEntryBase vector from raw elements (with GET pattern
    // values when present) and reuse OpStore — same as the sorted STORE path.
    auto [start_it, end_it] = GetSortRange(raw_elements, params.bounds);
    size_t start_idx = start_it - raw_elements.begin();
    size_t count = end_it - start_it;

    vector<SortEntryBase> entries;
    entries.reserve(count);
    for (size_t i = 0; i < count; ++i) {
      SortEntryBase entry;
      entry.key = std::move(raw_elements[start_idx + i]);
      if (!get_values_per_element.empty()) {
        entry.get_values = std::move(get_values_per_element[start_idx + i]);
      }
      entries.push_back(std::move(entry));
    }

    string_view store_key_sv = params.store_key.value();
    ShardId dest_sid = Shard(store_key_sv, shard_set->size());
    OpResult<uint32_t> store_len;
    bool has_get_patterns = !params.get_patterns.empty();

    auto store_cb = [&](Transaction* t, EngineShard* shard) {
      if (shard->shard_id() == dest_sid) {
        store_len = OpStore(t->GetOpArgs(shard), store_key_sv, entries.begin(), entries.end(),
                            has_get_patterns);
      }
      return OpStatus::OK;
    };
    cmd_cntx->tx()->Execute(std::move(store_cb), true);

    if (store_len) {
      cmd_cntx->SendLong(store_len.value());
    } else {
      cmd_cntx->SendError(store_len.status());
    }
    return;
  }

  const auto& get_values = get_values_per_element;
  auto [start_it, end_it] = GetSortRange(raw_elements, params.bounds);
  bool is_set = (source_type == OBJ_SET || source_type == OBJ_ZSET);
  size_t num_entries = std::distance(start_it, end_it);
  size_t collection_size =
      !get_values.empty() ? num_entries * get_values.front().size() : num_entries;

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  rb->StartCollection(collection_size, is_set ? CollectionType::SET : CollectionType::ARRAY);

  size_t elem_idx = start_it - raw_elements.begin();
  for (auto it = start_it; it != end_it; ++it, ++elem_idx) {
    if (!get_values.empty() && !get_values[elem_idx].empty()) {
      for (const auto& value : get_values[elem_idx]) {
        SendGetValue(value, rb);
      }
    } else {
      rb->SendBulkString(*it);
    }
  }
}

}  // namespace

void GenericFamily::Sort(CmdArgParser parser, CommandContext* cmd_cntx) {
  SortGeneric(std::move(parser), cmd_cntx, false);
}

void GenericFamily::Sort_RO(CmdArgParser parser, CommandContext* cmd_cntx) {
  SortGeneric(std::move(parser), cmd_cntx, true);
}

void GenericFamily::Restore(CmdArgParser parser, CommandContext* cmd_cntx) {
  static constexpr auto kGrammar = Compile(
      Args(&RestoreArgs::key, &RestoreArgs::expiration, &RestoreArgs::serialized_value),
      Options(Exist("REPLACE", &RestoreArgs::replace), Exist("ABSTTL", &RestoreArgs::abs_time),
              Exist("STICK", &RestoreArgs::sticky), Field("IDLETIME", &RestoreArgs::idle_time),
              Field("FREQ", &RestoreArgs::freq)));
  auto restore_args = kGrammar.Apply(&parser);
  parser.Finalize();
  auto parse_error = parser.TakeError();
  if (parse_error.type == CmdArgParser::OUT_OF_BOUNDS) {
    return cmd_cntx->SendError(parse_error.MakeReply());
  }

  auto rdb_version =
      GetRdbVersion(restore_args.serialized_value, cmd_cntx->server_conn_cntx()->journal_emulated);
  if (!rdb_version) {
    return cmd_cntx->SendError(kInvalidDumpValueErr);
  }

  if (parse_error) {
    OpStatus status = parse_error.type == CmdArgParser::INVALID_INT ? OpStatus::INVALID_INT
                                                                    : OpStatus::SYNTAX_ERR;
    return cmd_cntx->SendError(status);
  }

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpRestore(t->GetOpArgs(shard), restore_args.key, restore_args.serialized_value,
                     restore_args, rdb_version.value());
  };

  OpStatus result = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));

  switch (result) {
    case OpStatus::OK:
      return cmd_cntx->SendOk();
    case OpStatus::KEY_EXISTS:
      return cmd_cntx->SendError("-BUSYKEY Target key name already exists.");
    case OpStatus::INVALID_VALUE:
      return cmd_cntx->SendError("Bad data format");
    default:
      return cmd_cntx->SendError(result);
  }
}

void GenericFamily::FieldExpire(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  uint32_t ttl_sec = parser.Next<FInt<uint32_t{1}, uint32_t{kMaxExpireDeadlineSec}>>();
  if (auto err = parser.TakeError(); err) {
    return cmd_cntx->SendError(err.MakeReply());
  }
  CmdArgVec fields;
  auto field_args = parser.RemainingRange();
  fields.assign(field_args.begin(), field_args.end());

  auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpFieldExpire(t->GetOpArgs(shard), key, ttl_sec, fields);
  };

  OpResult<vector<long>> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));

  if (result) {
    static_cast<RedisReplyBuilder*>(cmd_cntx->rb())->SendLongArr(absl::MakeConstSpan(*result));
  } else {
    cmd_cntx->SendError(result.status());
  }
}

// Returns -2 if key not found, WRONG_TYPE if key is not a set or hash
// -1 if the field does not have associated TTL on it, and -3 if field is not found.
void GenericFamily::FieldTtl(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto [key, field] = parser.Next<string_view, string_view>();
  if (!parser.Finalize()) {
    return cmd_cntx->SendError(parser.TakeError().MakeReply());
  }

  auto cb = [&](Transaction* t, EngineShard* shard) { return OpFieldTtl(t, shard, key, field); };

  OpResult<long> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));

  if (result) {
    cmd_cntx->SendLong(*result);
    return;
  }

  cmd_cntx->SendError(result.status());
}

void GenericFamily::Move(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto [key, target_db] = parser.Next<string_view, int32_t>();
  if (!parser.Finalize()) {
    return cmd_cntx->SendError(parser.TakeError().MakeReply());
  }

  if (target_db < 0 || uint32_t(target_db) >= absl::GetFlag(FLAGS_dbnum)) {
    return cmd_cntx->SendError(kDbIndOutOfRangeErr);
  }

  if (target_db == cmd_cntx->tx()->GetDbIndex()) {
    return cmd_cntx->SendError("source and destination objects are the same");
  }

  OpStatus res = OpStatus::SKIPPED;
  ShardId target_shard = Shard(key, shard_set->size());
  // Holds the serialized target_db for the journal record (ArgSlice cannot own storage).
  string target_db_str = absl::StrCat(target_db);
  auto cb = [&](Transaction* t, EngineShard* shard) {
    // MOVE runs as a global transaction and is therefore scheduled on every shard.
    if (target_shard == shard->shard_id()) {
      auto op_args = t->GetOpArgs(shard);
      res = OpMove(op_args, key, target_db);
      // MOVE runs as global command but we want to write the
      // command to only one journal.
      // A failed move must not replay before the destination's baseline is serialized.
      if (res == OpStatus::OK && op_args.shard->journal()) {
        // Global transactions track no slot, but migrations filter journal entries by slot.
        journal::RecordEntry(t->txid(), journal::Op::COMMAND, op_args.db_cntx.db_index,
                             KeySlot(key),
                             journal::Entry::Payload("MOVE"sv, ArgSlice{key, target_db_str}));
      }
    }
    return OpStatus::OK;
  };

  OpStatus status = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));
  if (status != OpStatus::OK)
    return cmd_cntx->SendError(status);

  // Exactly one shard will call OpMove.
  DCHECK(res != OpStatus::SKIPPED);
  if (res != OpStatus::OK && res != OpStatus::KEY_NOTFOUND && res != OpStatus::KEY_EXISTS)
    return cmd_cntx->SendError(res);
  cmd_cntx->SendLong(res == OpStatus::OK);
}

void GenericFamily::Rename(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto [src_key, dest_key] = parser.Next<string_view, string_view>();
  if (!parser.Finalize()) {
    return cmd_cntx->SendError(parser.TakeError().MakeReply());
  }
  auto reply = RenameGeneric(src_key, dest_key, false, cmd_cntx->tx());
  cmd_cntx->SendError(reply);
}

void GenericFamily::RenameNx(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto [src_key, dest_key] = parser.Next<string_view, string_view>();
  if (!parser.Finalize()) {
    return cmd_cntx->SendError(parser.TakeError().MakeReply());
  }
  auto reply = RenameGeneric(src_key, dest_key, true, cmd_cntx->tx());
  if (!reply.status) {
    return cmd_cntx->SendError(reply.ToSv(), reply.kind);
  }

  OpStatus st = reply.status.value();
  if (st == OpStatus::OK) {
    cmd_cntx->SendLong(1);
  } else if (st == OpStatus::KEY_EXISTS) {
    cmd_cntx->SendLong(0);
  } else {
    cmd_cntx->SendError(st);
  }
}

void GenericFamily::Copy(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto [k1, k2] = parser.Next<std::string_view, std::string_view>();
  bool replace = parser.Check("REPLACE");
  if (!parser.Finalize()) {
    return cmd_cntx->SendError(parser.TakeError().MakeReply());
  }

  if (k1 == k2) {
    return cmd_cntx->SendError("source and destination objects are the same");
  }

  Renamer renamer(cmd_cntx->tx(), k1, k2, shard_set->size(), true);
  auto reply = renamer.Rename(!replace);

  if (!reply.status) {
    return cmd_cntx->SendError(reply);
  }

  OpStatus st = reply.status.value();
  if (st == OpStatus::OK) {
    cmd_cntx->SendLong(1);
  } else if (st == OpStatus::KEY_EXISTS) {
    cmd_cntx->SendLong(0);
  } else if (st == OpStatus::KEY_NOTFOUND) {
    cmd_cntx->SendLong(0);
  } else {
    cmd_cntx->SendError(reply);
  }
}

void GenericFamily::ExpireTime(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  if (!parser.Finalize()) {
    return cmd_cntx->SendError(parser.TakeError().MakeReply());
  }
  ExpireTimeGeneric(key, TimeUnit::SEC, cmd_cntx);
}

void GenericFamily::PExpireTime(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  if (!parser.Finalize()) {
    return cmd_cntx->SendError(parser.TakeError().MakeReply());
  }
  ExpireTimeGeneric(key, TimeUnit::MSEC, cmd_cntx);
}

void GenericFamily::Ttl(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  if (!parser.Finalize()) {
    return cmd_cntx->SendError(parser.TakeError().MakeReply());
  }
  TtlGeneric(key, TimeUnit::SEC, cmd_cntx);
}

void GenericFamily::Pttl(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  if (!parser.Finalize()) {
    return cmd_cntx->SendError(parser.TakeError().MakeReply());
  }
  TtlGeneric(key, TimeUnit::MSEC, cmd_cntx);
}

void GenericFamily::Select(CmdArgParser parser, CommandContext* cmd_cntx) {
  int64_t index = parser.Next<int64_t>();
  if (parser.TakeError()) {
    return cmd_cntx->SendError(kInvalidDbIndErr);
  }
  if (index < 0 || index >= absl::GetFlag(FLAGS_dbnum)) {
    return cmd_cntx->SendError(kDbIndOutOfRangeErr);
  }
  auto* cntx = cmd_cntx->server_conn_cntx();
  if (cntx->conn_state.db_index == index) {
    // accept a noop.
    return cmd_cntx->SendOk();
  }

  // Only global/non-atomic multi transactions can change dbs safely,
  // locked-ahead transactions acquired keys ahead for a specific dbindex
  if (auto* tx = cmd_cntx->tx(); tx && tx->IsMulti()) {
    if (tx->GetMultiMode() == Transaction::LOCK_AHEAD)
      return cmd_cntx->SendError("SELECT is not allowed in regular EXEC/EVAL");
  }

  cntx->conn_state.db_index = index;
  auto cb = [ns = cntx->ns, index](EngineShard* shard) {
    auto& db_slice = ns->GetDbSlice(shard->shard_id());
    db_slice.ActivateDb(index);
    return OpStatus::OK;
  };
  shard_set->RunBriefInParallel(std::move(cb));

  return cmd_cntx->SendOk();
}

void GenericFamily::Dump(CmdArgParser parser, CommandContext* cmd_cntx) {
  std::string_view key = parser.Next();
  DVLOG(1) << "Dumping before ::ScheduleSingleHopT " << key;
  auto cb = [&](Transaction* t, EngineShard* shard) { return OpDump(t->GetOpArgs(shard), key); };
  OpResult<string> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));

  if (result) {
    DVLOG(1) << "Dump " << cmd_cntx->tx()->DebugId() << ": " << key << ", dump size "
             << result.value().size();
    static_cast<RedisReplyBuilder*>(cmd_cntx->rb())->SendBulkString(*result);
  } else {
    static_cast<RedisReplyBuilder*>(cmd_cntx->rb())->SendNull();
  }
}

void GenericFamily::Type(CmdArgParser parser, CommandContext* cmd_cntx) {
  std::string_view key = parser.Next();

  auto cb = [&](Transaction* t, EngineShard* shard) -> OpResult<CompactObjType> {
    auto& db_slice = t->GetDbSlice(shard->shard_id());
    auto it = db_slice.FindReadOnly(t->GetDbContext(), key);
    if (!it.is_done()) {
      return it->second.ObjType();
    } else {
      return OpStatus::KEY_NOTFOUND;
    }
  };
  OpResult<CompactObjType> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (!result) {
    cmd_cntx->SendSimpleString("none");
  } else {
    cmd_cntx->SendSimpleString(ObjTypeToString(result.value()));
  }
}

void GenericFamily::Time(CmdArgParser parser, CommandContext* cmd_cntx) {
  (void)parser;

  uint64_t now_usec;
  if (cmd_cntx->tx()) {
    now_usec = cmd_cntx->tx()->GetDbContext().time_now_ms * 1000;
  } else {
    now_usec = absl::GetCurrentTimeNanos() / 1000;
  }
  DCHECK_GT(now_usec, 0u);

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  rb->StartArray(2);
  rb->SendBulkString(absl::StrCat(now_usec / 1000000));
  rb->SendBulkString(absl::StrCat(now_usec % 1000000));
}

void GenericFamily::Echo(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  static_cast<RedisReplyBuilder*>(cmd_cntx->rb())->SendBulkString(key);
}

// SCAN cursor [MATCH <glob>] [TYPE <type>] [COUNT <count>] [BUCKET <bucket_id>]
// [ATTR <mask>] [MLCGE <len>]
void GenericFamily::Scan(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view token = parser.Next();
  uint64_t cursor = 0;
  if (!absl::SimpleAtoi(token, &cursor)) {
    if (absl::EqualsIgnoreCase(token, "HELP")) {
      string_view help_arr[] = {
          "SCAN cursor [MATCH <glob>] [TYPE <type>] [COUNT <count>] [ATTR <mask>] [MINMSZ "
          "<len>]",
          "    MATCH <glob> - pattern to match keys against",
          "    TYPE <type> - type of values to match",
          "    COUNT <count> - number of keys to return",
          "    ATTR <v|p|a|u> - filter by attributes: v - volatile (ttl), ",
          "    p - persistent (no ttl), a - accessed since creation, u - untouched",
          "    MINMSZ <len> - keeps keys with values, whose allocated size is greater or equal "
          "to",
          "        the specified length",
      };

      return static_cast<RedisReplyBuilder*>(cmd_cntx->rb())->SendSimpleStrArr(help_arr);
    }
    return cmd_cntx->SendError("invalid cursor");
  }

  OpResult<ScanOpts> ops = ScanOpts::TryFrom(cmd_cntx->tail_args().Tail());
  if (!ops) {
    DVLOG(1) << "Scan invalid args - return " << ops << " to the user";
    return cmd_cntx->SendError(ops.status());
  }

  const ScanOpts& scan_op = ops.value();

  ScanResult keys{scan_op.limit};
  cursor = ScanGeneric(cursor, scan_op, &keys, cmd_cntx->server_conn_cntx());

  // Must be a named variable declared before ArrayScope: the scope may reference it until it
  // ends, and SendBulkString(std::string&&) DCHECKs when called inside a scope.
  std::string cursor_str = absl::StrCat(cursor);
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  RedisReplyBuilder::ArrayScope scope{rb, 2};
  rb->SendBulkString(cursor_str);
  keys.Send(rb);
}

void GenericFamily::Rm(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view token = parser.Next();
  uint64_t cursor = 0;
  if (!absl::SimpleAtoi(token, &cursor)) {
    if (absl::EqualsIgnoreCase(token, "HELP")) {
      string_view help_arr[] = {
          "RM cursor [MATCH <glob>] [TYPE <type>] [COUNT <count>]",
          "    MATCH <glob> - pattern to match keys against",
          "    TYPE <type> - type of values to match (string, list, set, zset, hash, stream)",
          "    COUNT <count> - number of keys to delete per call",
      };
      return static_cast<RedisReplyBuilder*>(cmd_cntx->rb())->SendSimpleStrArr(help_arr);
    }
    return cmd_cntx->SendError("invalid cursor", kSyntaxErrType);
  }

  OpResult<ScanOpts> ops = ScanOpts::TryFrom(cmd_cntx->tail_args().Tail());
  if (!ops) {
    return cmd_cntx->SendError(ops.status());
  }

  ops->for_mutation = true;
  uint32_t deleted = 0;
  cursor = RmGeneric(cursor, ops.value(), &deleted, cmd_cntx->tx());

  // Must be a named variable declared before ArrayScope: the scope may reference it until it
  // ends, and SendBulkString(std::string&&) DCHECKs when called inside a scope.
  std::string cursor_str = absl::StrCat(cursor);
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  RedisReplyBuilder::ArrayScope scope{rb, 2};
  rb->SendBulkString(cursor_str);
  rb->SendLong(deleted);
}

OpResult<uint32_t> GenericFamily::OpExists(const OpArgs& op_args, const ShardArgs& keys) {
  DVLOG(1) << "Exists: " << keys.Front();
  auto& db_slice = op_args.GetDbSlice();
  uint32_t res = 0;

  for (string_view key : keys) {
    auto find_res = db_slice.FindReadOnly(op_args.db_cntx, key);
    res += IsValid(find_res);
  }
  return res;
}

void GenericFamily::RandomKey(CmdArgParser parser, CommandContext* cmd_cntx) {
  (void)parser;

  const static size_t kMaxAttempts = 3;

  absl::BitGen bitgen;
  atomic_size_t candidates_counter{0};
  auto* cntx = cmd_cntx->server_conn_cntx();
  DbContext db_cntx{cntx->ns, cntx->conn_state.db_index, GetCurrentTimeMs(), false, true};
  ScanOpts scan_opts;
  scan_opts.limit = 3;  // number of entries per shard
  std::vector<ScanResult> candidates_collection(shard_set->size());

  // OpScan can preempt (sending the queued expired events and journal throttling may suspend),
  // so we must run on a regular fiber rather than the dispatcher (RunBriefInParallel).
  shard_set->RunBlockingInParallel([&](EngineShard* shard) {
    auto* prime_table = cntx->ns->GetDbSlice(shard->shard_id()).GetTables(db_cntx.db_index);
    if (prime_table->size() == 0) {
      return;
    }

    ScanResult* candidates = &candidates_collection[shard->shard_id()];

    // Per-shard RNG; absl::BitGen is not thread-safe.
    absl::BitGen local_gen;
    for (size_t i = 0; i <= kMaxAttempts; ++i) {
      if (!candidates->empty()) {
        break;
      }
      uint64_t cursor = 0;  // scans from the start of the shard after reaching kMaxAttemps
      if (i < kMaxAttempts) {
        cursor = prime_table->GetRandomCursor(&local_gen).token();
      }
      OpScan({shard, 0u, db_cntx}, scan_opts, &cursor, candidates);
    }

    candidates_counter.fetch_add(candidates->size(), memory_order_relaxed);
  });

  auto candidates_count = candidates_counter.load(memory_order_relaxed);

  size_t random_idx = absl::Uniform<size_t>(bitgen, 0, candidates_count);
  for (auto& candidate : candidates_collection) {
    if (random_idx >= candidate.size()) {
      random_idx -= candidate.size();
    } else {
      return static_cast<RedisReplyBuilder*>(cmd_cntx->rb())->SendBulkString(candidate[random_idx]);
    }
  }
  static_cast<RedisReplyBuilder*>(cmd_cntx->rb())->SendNull();
}

using CI = CommandId;

#define HFUNC(x) SetHandler(&GenericFamily::x)

namespace acl {

constexpr uint32_t kDel = KEYSPACE | WRITE | SLOW;
constexpr uint32_t kDelEx = KEYSPACE | STRING | WRITE | FAST;
constexpr uint32_t kPing = FAST | CONNECTION;
constexpr uint32_t kEcho = FAST | CONNECTION;
constexpr uint32_t kExists = KEYSPACE | READ | FAST;
constexpr uint32_t kTouch = KEYSPACE | READ | FAST;
constexpr uint32_t kExpire = KEYSPACE | WRITE | FAST;
constexpr uint32_t kExpireAt = KEYSPACE | WRITE | FAST;
constexpr uint32_t kPersist = KEYSPACE | WRITE | FAST;
constexpr uint32_t kKeys = KEYSPACE | READ | SLOW | DANGEROUS;
constexpr uint32_t kPExpireAt = KEYSPACE | WRITE | FAST;
constexpr uint32_t kPExpire = KEYSPACE | WRITE | FAST;
constexpr uint32_t kRename = KEYSPACE | WRITE | SLOW;
constexpr uint32_t kCopy = KEYSPACE | WRITE | SLOW;
constexpr uint32_t kRenamNX = KEYSPACE | WRITE | FAST;
constexpr uint32_t kSelect = FAST | CONNECTION;
constexpr uint32_t kScan = KEYSPACE | READ | SLOW;
constexpr uint32_t kRm = KEYSPACE | WRITE | SLOW | DANGEROUS;
constexpr uint32_t kTTL = KEYSPACE | READ | FAST;
constexpr uint32_t kPTTL = KEYSPACE | READ | FAST;
constexpr uint32_t kFieldTtl = KEYSPACE | READ | FAST;
constexpr uint32_t kTime = FAST;
constexpr uint32_t kType = KEYSPACE | READ | FAST;
constexpr uint32_t kDump = KEYSPACE | READ | SLOW;
constexpr uint32_t kUnlink = KEYSPACE | WRITE | FAST;
constexpr uint32_t kStick = KEYSPACE | WRITE | FAST;
constexpr uint32_t kSort = WRITE | SET | SORTEDSET | LIST | SLOW | DANGEROUS;
constexpr uint32_t kSortRO = READ | SET | SORTEDSET | LIST | SLOW | DANGEROUS;
constexpr uint32_t kMove = KEYSPACE | WRITE | FAST;
constexpr uint32_t kRestore = KEYSPACE | WRITE | SLOW | DANGEROUS;
constexpr uint32_t kExpireTime = KEYSPACE | READ | FAST;
constexpr uint32_t kPExpireTime = KEYSPACE | READ | FAST;
constexpr uint32_t kFieldExpire = WRITE | HASH | SET | FAST;
constexpr uint32_t kRandomKey = KEYSPACE | READ | SLOW;
}  // namespace acl

void GenericFamily::Register(CommandRegistry* registry) {
  constexpr auto kSelectOpts = CO::LOADING | CO::FAST;
  registry->StartFamily();
  *registry
      << CI{"DEL", CO::JOURNALED | CO::NO_AUTOJOURNAL, -2, 1, -1, acl::kDel}.SetAsyncHandler(CmdDel)
      << CI{"DELEX", CO::JOURNALED | CO::FAST | CO::NO_AUTOJOURNAL, -2, 1, 1, acl::kDelEx}.HFUNC(
             Delex)
      /* Redis compatibility:
       * We don't allow PING during loading since in Redis PING is used as
       * failure detection, and a loading server is considered to be
       * not available. */
      << CI{"PING", CO::FAST, -1, 0, 0, acl::kPing}.HFUNC(Ping)
      << CI{"ECHO", CO::LOADING | CO::FAST, 2, 0, 0, acl::kEcho}.HFUNC(Echo)
      << CI{"EXISTS", CO::READONLY | CO::FAST, -2, 1, -1, acl::kExists}.HFUNC(Exists)
      << CI{"TOUCH", CO::READONLY | CO::FAST, -2, 1, -1, acl::kTouch}.HFUNC(Exists)
      << CI{"EXPIRE", CO::JOURNALED | CO::FAST | CO::NO_AUTOJOURNAL, -3, 1, 1, acl::kExpire}.HFUNC(
             Expire)
      << CI{"EXPIREAT", CO::JOURNALED | CO::FAST | CO::NO_AUTOJOURNAL, -3, 1, 1, acl::kExpireAt}
             .HFUNC(ExpireAt)
      << CI{"PERSIST", CO::JOURNALED | CO::FAST, 2, 1, 1, acl::kPersist}.HFUNC(Persist)
      << CI{"KEYS", CO::READONLY, 2, 0, 0, acl::kKeys}.HFUNC(Keys)
      << CI{"PEXPIREAT", CO::JOURNALED | CO::FAST | CO::NO_AUTOJOURNAL, -3, 1, 1, acl::kPExpireAt}
             .HFUNC(PexpireAt)
      << CI{"PEXPIRE", CO::JOURNALED | CO::FAST | CO::NO_AUTOJOURNAL, -3, 1, 1, acl::kPExpire}
             .HFUNC(Pexpire)
      << CI{"FIELDEXPIRE",    CO::JOURNALED | CO::FAST | CO::DENYOOM | CO::NO_AUTOJOURNAL, -4, 1, 1,
            acl::kFieldExpire}
             .HFUNC(FieldExpire)
      << CI{"RENAME", CO::RW | CO::NO_AUTOJOURNAL, 3, 1, 2, acl::kRename}.HFUNC(Rename)
      << CI{"COPY",    CO::JOURNALED | CO::NO_AUTOJOURNAL | CO::WRITE_KEY_OFFSET_1, -3, 1, 2,
            acl::kCopy}
             .HFUNC(Copy)
      << CI{"RENAMENX", CO::RW | CO::NO_AUTOJOURNAL | CO::FAST, 3, 1, 2, acl::kRenamNX}.HFUNC(
             RenameNx)
      << CI{"SELECT", kSelectOpts, 2, 0, 0, acl::kSelect}.HFUNC(Select)
      << CI{"SCAN", CO::READONLY, -2, 0, 0, acl::kScan}.HFUNC(Scan)
      << CI{"RM",
            CO::NO_KEY_TRANSACTIONAL | CO::NO_KEY_TX_SPAN_ALL | CO::JOURNALED | CO::NO_AUTOJOURNAL,
            -2,
            0,
            0,
            acl::kRm}
             .HFUNC(Rm)
      << CI{"TTL", CO::READONLY | CO::FAST, 2, 1, 1, acl::kTTL}.HFUNC(Ttl)
      << CI{"PTTL", CO::READONLY | CO::FAST, 2, 1, 1, acl::kPTTL}.HFUNC(Pttl)
      << CI{"FIELDTTL", CO::READONLY | CO::FAST, 3, 1, 1, acl::kFieldTtl}.HFUNC(FieldTtl)
      << CI{"TIME", CO::LOADING | CO::FAST, 1, 0, 0, acl::kTime}.HFUNC(Time)
      << CI{"TYPE", CO::READONLY | CO::FAST, 2, 1, 1, acl::kType}.HFUNC(Type)
      << CI{"DUMP", CO::READONLY, 2, 1, 1, acl::kDump}.HFUNC(Dump)
      << CI{"UNLINK", CO::JOURNALED | CO::NO_AUTOJOURNAL | CO::FAST, -2, 1, -1, acl::kUnlink}
             .SetAsyncHandler(CmdDel)
      << CI{"STICK", CO::JOURNALED | CO::FAST, -2, 1, -1, acl::kStick}.HFUNC(Stick)
      << CI{"SORT", CO::JOURNALED | CO::STORE_LAST_KEY | CO::NO_AUTOJOURNAL, -2, 1, 1, acl::kSort}
             .HFUNC(Sort)
      << CI{"SORT_RO", CO::READONLY, -2, 1, 1, acl::kSortRO}.HFUNC(Sort_RO)
      << CI{"MOVE", CO::RW | CO::GLOBAL_TRANS | CO::NO_AUTOJOURNAL | CO::FAST, 3, 1, 1, acl::kMove}
             .HFUNC(Move)
      << CI{"RESTORE", CO::JOURNALED | CO::NO_AUTOJOURNAL, -4, 1, 1, acl::kRestore}.HFUNC(Restore)
      << CI{"RANDOMKEY", CO::READONLY, 1, 0, 0, acl::kRandomKey}.HFUNC(RandomKey)
      << CI{"EXPIRETIME", CO::READONLY | CO::FAST, 2, 1, 1, acl::kExpireTime}.HFUNC(ExpireTime)
      << CI{"PEXPIRETIME", CO::READONLY | CO::FAST, 2, 1, 1, acl::kPExpireTime}.HFUNC(PExpireTime);
}

}  // namespace dfly
