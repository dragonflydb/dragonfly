// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <absl/types/span.h>

#include <functional>
#include <memory>
#include <string>
#include <string_view>

#include "server/table.h"
#include "server/tx_base.h"

namespace dfly {

class RdbSerializer;

// CmdSerializer serializes DB entries (key+value) into command(s) in RESP format string.
// Small entries are serialized as RESTORE commands, while bigger ones (see
// serialization_max_chunk_size) are split into multiple commands (like rpush, hset, etc).
// Expiration and stickiness are also serialized into commands.
class CmdSerializer {
 public:
  // Called once per serialized command.
  using FlushSerialized = std::function<void(std::string)>;

  explicit CmdSerializer(FlushSerialized cb, size_t max_serialization_buffer_size);
  ~CmdSerializer();

  void SerializeEntry(DbIndex db_index, const PrimeKey& pk, const PrimeValue& pv,
                      uint64_t expire_ms);

 private:
  using ArgsCallback = std::function<void(absl::Span<const std::string_view>)>;

  // Returns a callback that serializes `cmd` with the given arguments.
  ArgsCallback Emitter(DbIndex db_index, std::string_view cmd);

  void SerializeCommand(DbIndex db_index, std::string_view cmd,
                        absl::Span<const std::string_view> args);
  void SerializeStickIfNeeded(DbIndex db_index, std::string_view key, const PrimeKey& pk);
  void SerializeExpireIfNeeded(DbIndex db_index, std::string_view key, uint64_t expire_ms);

  void SerializeSet(DbIndex db_index, std::string_view key, const PrimeValue& pv);
  void SerializeSetWithExpiry(DbIndex db_index, std::string_view key, const PrimeValue& pv);
  void SerializeZSet(DbIndex db_index, std::string_view key, const PrimeValue& pv);
  void SerializeHash(DbIndex db_index, std::string_view key, const PrimeValue& pv);
  void SerializeHashWithExpiry(DbIndex db_index, std::string_view key, const PrimeValue& pv);
  void SerializeList(DbIndex db_index, std::string_view key, const PrimeValue& pv);
  void SerializeString(DbIndex db_index, std::string_view key, const PrimeValue& pv,
                       uint64_t expire_ms);
  void SerializeRestore(DbIndex db_index, std::string_view key, const PrimeKey& pk,
                        const PrimeValue& pv, uint64_t expire_ms);

  FlushSerialized cb_;
  size_t max_serialization_buffer_size_;
  std::unique_ptr<RdbSerializer> serializer_;
};

}  // namespace dfly
