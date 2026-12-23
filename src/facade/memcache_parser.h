// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "common/backed_args.h"
#include "facade/facade_types.h"

namespace facade {

// Memcache parser does not parse value blobs, only the commands.
// The expectation is that the caller will parse the command and
// then will follow up with reading the blob data directly from source.
class MemcacheParser {
 public:
  explicit MemcacheParser(uint32_t max_value_len = UINT32_MAX, uint32_t max_args = UINT32_MAX)
      : max_value_len_(max_value_len), max_args_(max_args) {
  }

  enum CmdType : uint8_t {
    INVALID = 0,
    SET = 1,
    ADD = 2,
    REPLACE = 3,
    APPEND = 4,
    PREPEND = 5,
    CAS = 6,

    // Retrieval
    GET = 10,
    GETS = 11,
    GAT = 12,
    GATS = 13,
    STATS = 14,

    QUIT = 20,
    VERSION = 21,

    // The rest of write commands.
    DELETE = 31,
    INCR = 32,
    DECR = 33,
    FLUSHALL = 34,

    // META_COMMANDS
    META_NOOP = 50,
    META_SET = 51,
    META_DEL = 52,
    META_ARITHM = 53,
    META_GET = 54,
    META_DEBUG = 55,
  };

  // According to https://github.com/memcached/memcached/wiki/Commands#standard-protocol
  struct Command {
    Command() = default;
    Command(const Command&) = delete;
    Command(Command&&) noexcept = default;

    CmdType type = INVALID;

    std::string_view key() const {
      return backed_args->empty() ? std::string_view{} : backed_args->Front();
    }

    // For STORE commands, value is at index 1.
    // For both key and value we provide convenience accessors that return empty string_view
    // if not present.
    std::string_view value() const {
      return backed_args->size() < 2 ? std::string_view{} : backed_args->at(1);
    }

    size_t size() const {
      return backed_args->size();
    }

    union {
      uint64_t cas_unique = 0;  // for CAS COMMAND
      uint64_t delta;           // for DECR/INCR commands.
    };

    int64_t expire_ts = 0;  // unix time (expire_ts > month) in seconds

    // Original, pre-ToAbsolute exptime token as sent by the client. Kept so that
    // tools/replay can reproduce the exact wire command: relative exptimes stay
    // relative on replay (re-resolved against the replayer's "now"), absolute
    // exptimes stay absolute. `expire_ts` above is always the absolutised form.
    uint32_t raw_expire_ts = 0;

    // flags for STORE commands
    uint32_t flags = 0;

    MemcacheCmdFlags cmd_flags;

    // Does not own this object, only references it.
    cmn::BackedArguments* backed_args = nullptr;
  };

  static_assert(sizeof(Command) == 48);

  enum Result : uint8_t {
    OK,
    INPUT_PENDING,
    UNKNOWN_CMD,
    BAD_INT,
    PARSE_ERROR,  // request parse error, but can continue parsing within the same connection.
    BAD_DELTA,
    LINE_TOO_LONG,  // the command line is over the limit, the connection can not continue.
  };

  static bool IsStoreCmd(CmdType type) {
    return type >= SET && type <= CAS;
  }

  // Returns the wire-protocol token for `type` (e.g. "set", "mg"), or an empty
  // string_view for INVALID / unrecognized values. Used by the traffic logger
  // so that the memcache command name does not need to be duplicated in callers.
  static std::string_view CmdName(CmdType type);

  size_t UsedMemory() const {
    return tmp_buf_.capacity();
  }

  void Reset() {
    val_len_to_read_ = 0;
    tmp_buf_.clear();
  }

  Result Parse(std::string_view str, uint32_t* consumed, Command* res);

  void set_last_unix_time(int64_t t) {
    last_unix_time_ = t;
  }

 private:
  Result ConsumeValue(std::string_view str, uint32_t* consumed, Command* dest);
  Result ParseInternal(ArgSlice tokens_view, Command* cmd);

  uint32_t val_len_to_read_ = 0;
  uint32_t max_value_len_ = UINT32_MAX;
  uint32_t max_args_ = UINT32_MAX;
  std::string tmp_buf_;
  int64_t last_unix_time_ = 0;
};

}  // namespace facade
