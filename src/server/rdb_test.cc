// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//
#include <gmock/gmock.h>

extern "C" {
#include "redis/crc64.h"
#include "redis/listpack.h"
#include "redis/redis_aux.h"
#include "redis/stream.h"
#include "redis/zmalloc.h"
}

#include <absl/cleanup/cleanup.h>
#include <absl/flags/reflection.h>
#include <lz4frame.h>
#include <mimalloc.h>
#include <sys/resource.h>
#include <zstd.h>

#include <filesystem>
#include <fstream>

#include "base/cycle_clock.h"
#include "base/flags.h"
#include "base/gtest.h"
#include "base/hash.h"
#include "base/logging.h"
#include "core/bloom.h"
#include "core/cuckoo.h"
#include "facade/facade_test.h"  // needed to find operator== for RespExpr.
#include "io/file.h"
#include "io/file_util.h"
#include "server/detail/save_stages_controller.h"
#include "server/detail/snapshot_storage.h"
#include "server/engine_shard_set.h"
#include "server/error.h"
#include "server/journal/serializer.h"
#include "server/journal/types.h"
#include "server/rdb_extensions.h"
#include "server/rdb_load.h"
#include "server/rdb_load_context.h"
#include "server/rdb_save.h"
#ifdef WITH_SEARCH
#include "server/search/doc_index.h"
#endif
#include "server/serializer_commons.h"
#include "server/server_state.h"
#include "server/snapshot.h"
#include "server/test_utils.h"
#include "strings/human_readable.h"

namespace rng = std::ranges;

using namespace testing;
using namespace std;
using namespace util;
using namespace facade;
using absl::SetFlag;
using absl::StrCat;

ABSL_DECLARE_FLAG(int32, list_compress_depth);
ABSL_DECLARE_FLAG(int32, list_max_listpack_size);
ABSL_DECLARE_FLAG(dfly::CompressionMode, compression_mode);
ABSL_DECLARE_FLAG(bool, rdb_ignore_expiry);
ABSL_DECLARE_FLAG(uint32_t, num_shards);
ABSL_DECLARE_FLAG(bool, rdb_sbf_chunked);
ABSL_DECLARE_FLAG(bool, serialize_hnsw_index);
ABSL_DECLARE_FLAG(bool, deserialize_hnsw_index);
ABSL_DECLARE_FLAG(std::string, dbfilename);
ABSL_DECLARE_FLAG(bool, df_snapshot_format);
ABSL_DECLARE_FLAG(uint32_t, max_rdb_save_serialize_buffer_capacity);
ABSL_DECLARE_FLAG(uint32_t, dbnum);
ABSL_DECLARE_FLAG(bool, aof);
ABSL_DECLARE_FLAG(std::string, dir);
ABSL_DECLARE_FLAG(bool, force_epoll);

namespace {

uint64_t EncodeModuleId(std::string_view name, int ver) {
  CHECK_LE(name.size(), 9u) << "Module names are encoded in at most 9 chars";
  constexpr std::string_view kCharset =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
  uint64_t bits = 0;
  for (char c : name) {
    size_t idx = kCharset.find(c);
    bits = (bits << 6) | idx;
  }
  return (bits << 10) | static_cast<uint64_t>(ver);
}

}  // namespace

namespace dfly {

static const auto kMatchNil = ArgType(RespExpr::NIL);

class RdbTest : public BaseFamilyTest {
 protected:
  void SetUp();

  io::FileSource GetSource(string name);

  std::error_code LoadRdb(const string& filename, string_view header = {}) {
    if (!header.empty()) {
      auto data = io::ReadFileToString(base::ProgramRunfile("testdata/" + filename));
      CHECK(data) << filename;
      data->replace(0, header.size(), header);
      // Disable the checksum after changing the header.
      data->replace(data->size() - 8, 8, 8, '\0');
      return LoadRdbBytes(reinterpret_cast<const uint8_t*>(data->data()), data->size());
    }

    return pp_->at(0)->Await([&] {
      io::FileSource fs = GetSource(filename);

      RdbLoadContext load_context;
      RdbLoader loader(service_.get(), &load_context);
      return loader.Load(&fs);
    });
  }

  bool IsIndexingDone(string_view idx_name) {
    auto resp = Run({"FT.INFO", idx_name});
    auto arr = resp.GetVec();
    auto it = rng::find_if(arr, [](const auto& e) { return e == "indexing"; });
    return it != arr.end() && (++it)->GetInt() == 0;
  }

  // Load a raw RDB image through the default (file/replica) loader path (no deep_integrity).
  std::error_code LoadRdbBytes(const uint8_t* data, size_t size) {
    return pp_->at(0)->Await([&] {
      io::BytesSource src(string_view(reinterpret_cast<const char*>(data), size));
      RdbLoadContext load_context;
      RdbLoader loader(service_.get(), &load_context);
      return loader.Load(&src);
    });
  }

  std::error_code LoadRdbBounded(const std::string& rdb) {
    return pp_->at(0)->Await([&] {
      io::BytesSource src{io::Buffer(rdb)};
      RdbLoadContext load_context;
      RdbLoader loader(service_.get(), &load_context);
      loader.set_source_limit(rdb.size());
      return loader.Load(&src);
    });
  }
};

void RdbTest::SetUp() {
  // Setting max_memory_limit must be before calling  InitWithDbFilename
  max_memory_limit = 40000000;
  absl::SetFlag(&FLAGS_serialize_hnsw_index, true);
  absl::SetFlag(&FLAGS_deserialize_hnsw_index, true);
  InitWithDbFilename();
  CHECK_EQ(zmalloc_used_memory_tl, 0);
}

inline const uint8_t* to_byte(const void* s) {
  return reinterpret_cast<const uint8_t*>(s);
}

io::FileSource RdbTest::GetSource(string name) {
  string rdb_file = base::ProgramRunfile("testdata/" + name);
  auto open_res = io::OpenRead(rdb_file, io::ReadonlyFile::Options{});
  CHECK(open_res) << rdb_file;

  return io::FileSource(*open_res);
}

static string FloatToBytes(float f) {
  return string(reinterpret_cast<const char*>(&f), sizeof(float));
}

TEST_F(RdbTest, SnapshotIdTest) {
  absl::SetFlag(&FLAGS_num_shards, num_threads_);
  ResetService();

  EXPECT_EQ(Run({"mset", "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11"}), "OK");

  Run({"save", "df", "test_dump"});

  absl::SetFlag(&FLAGS_num_shards, num_threads_ - 1);
  ResetService();

  EXPECT_EQ(Run({"mset", "test1", "val1", "test2", "val2"}), "OK");

  Run({"save", "df", "test_dump"});

  ResetService();

  EXPECT_EQ(Run({"dfly", "load", "test_dump-summary.dfs"}), "OK");

  auto resp = Run({"keys", "*"});
  EXPECT_THAT(resp.GetVec(), UnorderedElementsAre("test1", "test2"));
}

TEST_F(RdbTest, Crc) {
  std::string_view s{"TEST"};

  uint64_t c = crc64(0, to_byte(s.data()), s.size());
  ASSERT_NE(c, 0);

  uint64_t c2 = crc64(c, to_byte(s.data()), s.size());
  EXPECT_NE(c, c2);

  uint64_t c3 = crc64(c, to_byte(&c), sizeof(c));
  EXPECT_EQ(c3, 0);

  s = "COOLTEST";
  c = crc64(0, to_byte(s.data()), 8);
  c2 = crc64(0, to_byte(s.data()), 4);
  c3 = crc64(c2, to_byte(s.data() + 4), 4);
  EXPECT_EQ(c, c3);

  c2 = crc64(0, to_byte(s.data() + 4), 4);
  c3 = crc64(c2, to_byte(s.data()), 4);
  EXPECT_NE(c, c3);
}

TEST_F(RdbTest, LoadEmpty) {
  auto ec = LoadRdb("empty.rdb");
  ASSERT_FALSE(ec) << ec;
}

TEST_F(RdbTest, UnsupportedVersion) {
  for (string_view header : {"REDIS0004", "VALKEY079"}) {
    SCOPED_TRACE(header);
    auto ec = LoadRdbBytes(to_byte(header.data()), header.size());
    EXPECT_EQ(ec, RdbError(rdb::errc::bad_version));
    EXPECT_EQ(ec.message(), "Unsupported RDB version");
  }
}

TEST_F(RdbTest, LoadHashWithExpiry) {
  for (string_view header : {"", "VALKEY081", "VALKEY999"}) {
    SCOPED_TRACE(header);
    EXPECT_EQ(Run({"FLUSHALL"}), "OK");
    auto ec = LoadRdb("valkey9_hash_expiry.rdb", header);
    ASSERT_FALSE(ec) << ec.message();

    EXPECT_THAT(Run({"HGETALL", "hash"}).GetVec(),
                UnorderedElementsAre("expiring", "one", "persistent", "two", "overflow", "three"));
    EXPECT_THAT(Run({"HPEXPIRETIME", "hash", "FIELDS", "2", "expiring", "persistent"}),
                RespElementsAre(2524608000000, -1));
  }

  // Redis 7.4.2 saved hashes with metadata and listpack_ex encodings and their DUMP payloads. The
  // listpack_ex DUMP is LZF-compressed and also has 1500 fields expired at the time set below,
  // which fill its first load batch.
  TEST_current_time_ms = 2524607900000;
  auto ec = LoadRdb("redis7_hash_expiry.rdb");
  ASSERT_FALSE(ec) << ec.message();

  // Returns the DUMP with another footer version and a matching CRC64.
  auto with_version = [](string dump, uint16_t version) {
    absl::little_endian::Store16(dump.data() + dump.size() - 10, version);
    absl::little_endian::Store64(dump.data() + dump.size() - 8,
                                 crc64(0, to_byte(dump.data()), dump.size() - 8));
    return dump;
  };
  for (string_view key : {"metadata", "listpack_ex"}) {
    SCOPED_TRACE(key);
    string restored = StrCat(key, ":restored");
    string dump = Run({"GET", StrCat("dump:", key)}).GetString();
    EXPECT_EQ(Run({"RESTORE", restored, "0", dump}), "OK");

    // Dragonfly DUMPs use RDB_SER_VERSION and can't carry Redis-only types, while RedisShake
    // wraps Redis RDB values with version 6.
    EXPECT_THAT(Run({"RESTORE", "invalid", "0", with_version(dump, RDB_SER_VERSION)}),
                ErrArg("Bad data format"));
    EXPECT_EQ(Run({"RESTORE", restored, "0", with_version(dump, 6), "REPLACE"}), "OK");
    for (string_view hash : {key, string_view{restored}}) {
      EXPECT_THAT(Run({"HGETALL", hash}).GetVec(),
                  UnorderedElementsAre("expiring", "one", "persistent", "two"));
      EXPECT_THAT(Run({"HPEXPIRETIME", hash, "FIELDS", "2", "expiring", "persistent"}),
                  RespElementsAre(2524608000000, -1));
    }
  }
}

TEST_F(RdbTest, LoadSmall6) {
  // The rdb file contians keys that already expired, we want to continue loading them in this test.
  absl::FlagSaver fs;
  SetTestFlag("rdb_ignore_expiry", "true");

  auto ec = LoadRdb("redis6_small.rdb");

  ASSERT_FALSE(ec) << ec.message();

  auto resp = Run({"scan", "0"});

  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(StrArray(resp.GetVec()[1]),
              UnorderedElementsAre("list1", "hset_zl", "list2", "zset_sl", "intset", "set1",
                                   "zset_zl", "hset_ht", "intkey", "strkey"));
  EXPECT_THAT(Run({"get", "intkey"}), "1234567");
  EXPECT_THAT(Run({"get", "strkey"}), "abcdefghjjjjjjjjjj");

  resp = Run({"smembers", "intset"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp.GetVec(),
              UnorderedElementsAre("111", "222", "1234", "3333", "4444", "67899", "76554"));

  // TODO: when we implement PEXPIRETIME we will be able to do it directly.
  int ttl = CheckedInt({"ttl", "set1"});    // should expire at 1747008000.
  EXPECT_GT(ttl + time(NULL), 1747007000);  // left 1000 seconds margin in case the clock is off.

  Run({"select", "1"});
  ASSERT_EQ(10, CheckedInt({"dbsize"}));
  ASSERT_EQ(128, CheckedInt({"strlen", "longggggggggggggggkeyyyyyyyyyyyyy:9"}));
  resp = Run({"script", "exists", "4ca238f611c9d0ae4e9a75a5dbac22aedc379801",
              "282297a0228f48cd3fc6a55de6316f31422f5d17"});
  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec(), ElementsAre(IntArg(1), IntArg(1)));
}

TEST_F(RdbTest, Stream) {
  auto ec = LoadRdb("redis6_stream.rdb");

  ASSERT_FALSE(ec) << ec.message();

  auto resp = Run({"type", "key:10"});
  EXPECT_EQ(resp, "stream");

  resp = Run({"xinfo", "groups", "key:0"});
  EXPECT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec()[0],
              RespElementsAre("name", "g1", "consumers", 0, "pending", 0, "last-delivered-id",
                              "1655444851524-3", "entries-read", 128, "lag", 0));
  EXPECT_THAT(resp.GetVec()[1],
              RespElementsAre("name", "g2", "consumers", 1, "pending", 0, "last-delivered-id",
                              "1655444851523-1", "entries-read", kMatchNil, "lag", kMatchNil));

  resp = Run({"xinfo", "groups", "key:1"});  // test dereferences array of size 1
  EXPECT_THAT(resp,
              RespElementsAre(RespElementsAre("name", "g2", "consumers", IntArg(0), "pending",
                                              IntArg(0), "last-delivered-id", "1655444851523-1",
                                              "entries-read", kMatchNil, "lag", kMatchNil)));

  resp = Run({"xinfo", "groups", "key:2"});
  EXPECT_THAT(resp, ArrLen(0));

  Run({"save"});
}

TEST_F(RdbTest, ComressionModeSaveDragonflyAndReload) {
  Run({"debug", "populate", "50000"});
  ASSERT_EQ(50000, CheckedInt({"dbsize"}));
  // Check keys inserted are lower than 50,000.
  auto resp = Run({"keys", "key:[5-9][0-9][0-9][0-9][0-9]*"});
  EXPECT_EQ(resp.GetVec().size(), 0);

  for (auto mode : {CompressionMode::NONE, CompressionMode::SINGLE_ENTRY,
                    CompressionMode::MULTI_ENTRY_ZSTD, CompressionMode::MULTI_ENTRY_LZ4}) {
    SetFlag(&FLAGS_compression_mode, mode);
    RespExpr resp = Run({"save", "df"});
    ASSERT_EQ(resp, "OK");

    if (mode == CompressionMode::MULTI_ENTRY_ZSTD || mode == CompressionMode::MULTI_ENTRY_LZ4) {
      EXPECT_GE(GetMetrics().coordinator_stats.compressed_blobs, 1);
    }

    auto save_info = service_->server_family().GetLastSaveInfo();
    resp = Run({"dfly", "load", save_info.file_name});
    ASSERT_EQ(resp, "OK");
    ASSERT_EQ(50000, CheckedInt({"dbsize"}));
  }
}

// A collection saved in several tagged chunks has its header in one compressed blob and its
// elements in the following ones, so its element count can exceed the bytes left in the file.
TEST_F(RdbTest, ReloadSplitCollectionCompressed) {
  absl::FlagSaver fs;

  struct Round {
    CompressionMode mode;
    string_view chunk_size, add_cmd, len_cmd;
    unsigned count;
  };

  const Round kRounds[] = {
      // The file fits into the loader's read-ahead buffer, so once the header is read only the
      // rest of its blob is left to count.
      {CompressionMode::MULTI_ENTRY_LZ4, "512", "sadd", "scard", 1000},
      {CompressionMode::MULTI_ENTRY_LZ4, "512", "hset", "hlen", 1000},

      // Sorted members with equal scores take less than a byte each in the file.
      {CompressionMode::MULTI_ENTRY_ZSTD, "8192", "zadd", "zcard", 100000},
  };

  for (const Round& round : kRounds) {
    SCOPED_TRACE(round.add_cmd);
    SetFlag(&FLAGS_compression_mode, round.mode);
    ASSERT_EQ(Run({"config", "set", "serialization_max_chunk_size", round.chunk_size}), "OK");

    for (unsigned i = 0; i < round.count;) {
      vector<string> args{string(round.add_cmd), "key"};
      for (unsigned j = 0; j < 1000; ++j, ++i) {
        if (round.add_cmd == "zadd")
          args.push_back("0");
        args.push_back(absl::StrFormat("m%06u", i));
        if (round.add_cmd == "hset")
          args.push_back("v");
      }
      ASSERT_THAT(Run(absl::Span<string>{args}), IntArg(1000));
    }

    ASSERT_EQ(Run({"debug", "reload"}), "OK");
    EXPECT_EQ(round.count, CheckedInt({round.len_cmd, "key"}));
    ASSERT_EQ(Run({"flushall"}), "OK");
  }
}

TEST_F(RdbTest, RdbLoaderOnReadCompressedDataShouldNotEnterEnsureReadFlow) {
  SetFlag(&FLAGS_compression_mode, CompressionMode::MULTI_ENTRY_ZSTD);
  for (int i = 0; i < 1000; ++i) {
    Run({"set", StrCat(i), "1"});
  }
  RespExpr resp = Run({"save", "df"});
  ASSERT_EQ(resp, "OK");

  auto save_info = service_->server_family().GetLastSaveInfo();
  resp = Run({"dfly", "load", save_info.file_name});
  ASSERT_EQ(resp, "OK");
}

TEST_F(RdbTest, SaveLoadSticky) {
  Run({"set", "a", "1"});
  Run({"set", "b", "2"});
  Run({"set", "c", "3"});
  Run({"stick", "a", "b"});
  RespExpr resp = Run({"save", "df"});
  ASSERT_EQ(resp, "OK");

  resp = Run({"debug", "reload"});
  ASSERT_EQ(resp, "OK");
  EXPECT_THAT(Run({"get", "a"}), "1");
  EXPECT_THAT(Run({"get", "b"}), "2");
  EXPECT_THAT(Run({"get", "c"}), "3");
  EXPECT_THAT(Run({"stick", "a", "b"}), IntArg(0));
  EXPECT_THAT(Run({"stick", "c"}), IntArg(1));
}

TEST_F(RdbTest, ReloadSetSmallStringBug) {
  auto str = absl::StrCat(std::string(32, 'X'));
  Run({"set", "small_key", str});
  auto resp = Run({"debug", "reload"});
  ASSERT_EQ(resp, "OK");
}

TEST_F(RdbTest, Reload) {
  absl::FlagSaver fs;

  SetFlag(&FLAGS_list_compress_depth, 1);
  SetFlag(&FLAGS_list_max_listpack_size, 1);  // limit listpack to a single element.

  Run({"set", "string_key", "val"});
  Run({"set", "large_key", string(511, 'L')});
  Run({"set", "huge_key", string((1 << 17) - 10, 'H')});

  Run({"sadd", "set_key1", "val1", "val2"});
  Run({"sadd", "intset_key", "1", "2", "3"});
  Run({"hset", "small_hset", "field1", "val1", "field2", "val2"});
  Run({"hset", "large_hset", "field1", string(510, 'V'), string(120, 'F'), "val2"});

  Run({"rpush", "list_key1", "val", "val2"});
  Run({"rpush", "list_key2", "head", string(511, 'a'), string(500, 'b'), "tail"});

  Run({"zadd", "zs1", "1.1", "a", "-1.1", "b"});
  Run({"zadd", "zs2", "1.1", string(510, 'a'), "-1.1", string(502, 'b')});

  Run({"hset", "large_keyname", string(240, 'X'), "-5"});
  Run({"hset", "large_keyname", string(240, 'Y'), "-500"});
  Run({"hset", "large_keyname", string(240, 'Z'), "-50000"});

  auto resp = Run({"debug", "reload"});
  ASSERT_EQ(resp, "OK");

  EXPECT_EQ(2, CheckedInt({"scard", "set_key1"}));
  EXPECT_EQ(3, CheckedInt({"scard", "intset_key"}));
  EXPECT_EQ(2, CheckedInt({"hlen", "small_hset"}));
  EXPECT_EQ(2, CheckedInt({"hlen", "large_hset"}));
  EXPECT_EQ(4, CheckedInt({"LLEN", "list_key2"}));
  EXPECT_EQ(2, CheckedInt({"ZCARD", "zs1"}));
  EXPECT_EQ(2, CheckedInt({"ZCARD", "zs2"}));

  EXPECT_EQ(-5, CheckedInt({"hget", "large_keyname", string(240, 'X')}));
  EXPECT_EQ(-500, CheckedInt({"hget", "large_keyname", string(240, 'Y')}));
  EXPECT_EQ(-50000, CheckedInt({"hget", "large_keyname", string(240, 'Z')}));
}

TEST_F(RdbTest, ReloadTtl) {
  Run({"set", "key", "val"});
  Run({"expire", "key", "1000"});
  Run({"debug", "reload"});
  EXPECT_LT(990, CheckedInt({"ttl", "key"}));
}

TEST_F(RdbTest, ReloadExpired) {
  Run({"set", "key", "val"});
  Run({"expire", "key", "2"});
  RespExpr resp = Run({"save", "df"});
  ASSERT_EQ(resp, "OK");
  auto save_info = service_->server_family().GetLastSaveInfo();
  AdvanceTime(2000);
  resp = Run({"dfly", "load", save_info.file_name});
  ASSERT_EQ(resp, "OK");
  resp = Run({"get", "key"});
  ASSERT_THAT(resp, ArgType(RespExpr::NIL));
}

TEST_F(RdbTest, HashmapExpiry) {
  // Add non-expiring elements
  Run({"hset", "key", "key1", "val1", "key2", "val2"});
  Run({"debug", "reload"});
  EXPECT_THAT(Run({"hgetall", "key"}),
              RespArray(UnorderedElementsAre("key1", "val1", "key2", "val2")));

  // Add expiring elements
  Run({"hsetex", "key", "5", "key3", "val3", "key4", "val4"});
  Run({"debug", "reload"});  // Reload before expiration
  EXPECT_THAT(Run({"hgetall", "key"}),
              RespArray(UnorderedElementsAre("key1", "val1", "key2", "val2", "key3", "val3", "key4",
                                             "val4")));
  AdvanceTime(10'000);
  EXPECT_THAT(Run({"hgetall", "key"}),
              RespArray(UnorderedElementsAre("key1", "val1", "key2", "val2")));

  Run({"hsetex", "key", "5", "key5", "val5", "key6", "val6"});
  EXPECT_THAT(Run({"hgetall", "key"}),
              RespArray(UnorderedElementsAre("key1", "val1", "key2", "val2", "key5", "val5", "key6",
                                             "val6")));
  AdvanceTime(10'000);
  Run({"debug", "reload"});  // Reload after expiration
  EXPECT_THAT(Run({"hgetall", "key"}),
              RespArray(UnorderedElementsAre("key1", "val1", "key2", "val2")));
}

TEST_F(RdbTest, SaveLoadExpiredValuesHmap) {
  // Add expiring elements
  Run({"hsetex", "hkey", "1", "key3", "val3", "key4", "val4"});

  RespExpr resp = Run({"TYPE", "hkey"});
  ASSERT_EQ(resp, "hash");

  AdvanceTime(10'000);
  resp = Run({"save", "RDB"});
  ASSERT_EQ(resp, "OK");

  resp = Run({"TYPE", "hkey"});
  ASSERT_EQ(resp, "hash");

  Run({"debug", "reload"});

  resp = Run({"TYPE", "hkey"});
  ASSERT_EQ(resp, "none");
}

TEST_F(RdbTest, SaveLoadExpiredValuesHugeHmap) {
  constexpr auto keys_num = 10000;
  for (int i = 0; i < keys_num; ++i) {
    Run({"hsetex", "hkey", "1", absl::StrCat("key", i), "val"});
  }

  ASSERT_EQ(keys_num, CheckedInt({"hlen", "hkey"}));

  AdvanceTime(10'000);

  Run({"debug", "reload"});

  ASSERT_EQ(Run({"TYPE", "hkey"}), "none");

  // with one value that isn't expired
  for (int i = 0; i < keys_num; ++i) {
    Run({"hsetex", "hkey", "1", absl::StrCat("key", i), "val"});
  }

  Run({"hset", "hkey", base::RandStr(20), "val"});

  ASSERT_EQ(keys_num + 1, CheckedInt({"hlen", "hkey"}));

  AdvanceTime(10'000);

  Run({"debug", "reload"});

  ASSERT_EQ(1, CheckedInt({"hlen", "hkey"}));
}

TEST_F(RdbTest, SaveLoadExpiredValuesSSet) {
  // Add expiring elements
  Run({"saddex", "skey", "1", "key3", "key4"});

  RespExpr resp = Run({"TYPE", "skey"});
  ASSERT_EQ(resp, "set");

  AdvanceTime(10'000);
  resp = Run({"save", "RDB"});
  ASSERT_EQ(resp, "OK");

  resp = Run({"TYPE", "skey"});
  ASSERT_EQ(resp, "set");

  Run({"debug", "reload"});

  resp = Run({"TYPE", "skey"});
  ASSERT_EQ(resp, "none");
}

TEST_F(RdbTest, SaveLoadExpiredValuesHugeSet) {
  constexpr auto keys_num = 10000;
  for (int i = 0; i < keys_num; ++i) {
    Run({"saddex", "skey", "1", absl::StrCat("key", i)});
  }

  ASSERT_EQ(keys_num, CheckedInt({"scard", "skey"}));

  AdvanceTime(10'000);

  Run({"debug", "reload"});

  ASSERT_EQ(Run({"TYPE", "skey"}), "none");

  // with one value that isn't expired
  for (int i = 0; i < keys_num; ++i) {
    Run({"saddex", "skey", "1", absl::StrCat("key", i)});
  }
  Run({"sadd", "skey", base::RandStr(20)});

  ASSERT_EQ(keys_num + 1, CheckedInt({"scard", "skey"}));

  AdvanceTime(10'000);

  Run({"debug", "reload"});

  ASSERT_EQ(1, CheckedInt({"scard", "skey"}));
}

TEST_F(RdbTest, SetExpiry) {
  // Add non-expiring elements
  Run({"sadd", "key", "key1", "key2"});
  Run({"debug", "reload"});
  EXPECT_THAT(Run({"smembers", "key"}), RespArray(UnorderedElementsAre("key1", "key2")));

  // Add expiring elements
  Run({"saddex", "key", "5", "key3", "key4"});
  Run({"debug", "reload"});  // Reload before expiration
  EXPECT_THAT(Run({"smembers", "key"}),
              RespArray(UnorderedElementsAre("key1", "key2", "key3", "key4")));
  AdvanceTime(10'000);
  EXPECT_THAT(Run({"smembers", "key"}), RespArray(UnorderedElementsAre("key1", "key2")));

  Run({"saddex", "key", "5", "key5", "key6"});
  EXPECT_THAT(Run({"smembers", "key"}),
              RespArray(UnorderedElementsAre("key1", "key2", "key5", "key6")));
  AdvanceTime(10'000);
  Run({"debug", "reload"});  // Reload after expiration
  EXPECT_THAT(Run({"smembers", "key"}), RespArray(UnorderedElementsAre("key1", "key2")));
}

// Tests that integer elements in sets with expiry are not corrupted during RDB load.
// This test covers the bug where ToSV() internal buffer was being reused,
// causing string corruption when loading integer elements.
TEST_F(RdbTest, SetExpiryInteger) {
  // Add integer elements with expiry - integers trigger ToSV() buffer reuse
  Run({"saddex", "s1", "10", "1", "2", "3", "12345", "67890"});

  // Verify elements are added correctly
  EXPECT_EQ(5, CheckedInt({"scard", "s1"}));
  EXPECT_THAT(Run({"smembers", "s1"}),
              RespArray(UnorderedElementsAre("1", "2", "3", "12345", "67890")));

  // Reload from RDB - this would trigger the corruption bug
  Run({"debug", "reload"});

  // Verify integers were loaded correctly without corruption
  EXPECT_EQ(5, CheckedInt({"scard", "s1"}));
  EXPECT_THAT(Run({"smembers", "s1"}),
              RespArray(UnorderedElementsAre("1", "2", "3", "12345", "67890")));

  // Verify all elements are actually in the set (no duplicates from corruption)
  EXPECT_THAT(Run({"sismember", "s1", "1"}), IntArg(1));
  EXPECT_THAT(Run({"sismember", "s1", "2"}), IntArg(1));
  EXPECT_THAT(Run({"sismember", "s1", "3"}), IntArg(1));
  EXPECT_THAT(Run({"sismember", "s1", "12345"}), IntArg(1));
  EXPECT_THAT(Run({"sismember", "s1", "67890"}), IntArg(1));
}

TEST_F(RdbTest, SaveFlush) {
  Run({"debug", "populate", "500000"});

  auto save_fb = pp_->at(1)->LaunchFiber([&] {
    RespExpr resp = Run({"save"});
    ASSERT_EQ(resp, "OK");
  });

  do {
    usleep(10);
  } while (!service_->server_family().TEST_IsSaving());

  Run({"flushdb"});
  save_fb.Join();
  auto save_info = service_->server_family().GetLastSaveInfo();
  ASSERT_EQ(1, save_info.freq_map.size());
  auto& k_v = save_info.freq_map.front();
  EXPECT_EQ("string", k_v.first);
  EXPECT_EQ(500000, k_v.second);
}

class SnapshotLoadingTest : public RdbTest, public WithParamInterface<pair<bool, bool>> {};

TEST_P(SnapshotLoadingTest, CancelSave) {
  const auto [use_dfs_format, bg_save] = GetParam();
  const string_view format = use_dfs_format ? "DF" : "RDB";
  absl::FlagSaver flags;
  SetTestFlag("background_snapshotting", "true");

  // Cancellation must preserve the previous successful snapshot and its metadata.
  ASSERT_EQ(Run({"SET", "original", "value"}), "OK");
  ASSERT_EQ(Run({"SAVE", format}), "OK");
  const auto previous_save = service_->server_family().GetLastSaveInfo();
  Run({"DEBUG", "POPULATE", "50000", "key", "256"});

  const string basename = StrCat(absl::GetFlag(FLAGS_dbfilename), "_cancelled");
  RespExpr save_response;
  auto save_fb = pp_->at(1)->LaunchFiber([&] {
    save_response = Run({bg_save ? "BGSAVE" : "SAVE", format, basename});
  });

  EXPECT_TRUE(WaitUntilCondition([&] { return service_->server_family().TEST_IsSaving(); },
                                 chrono::seconds(10)));
  EXPECT_EQ(service_->SwitchState(GlobalState::ACTIVE, GlobalState::LOADING), GlobalState::ACTIVE);
  EXPECT_THAT(Run({"SAVE", format}), ErrArg("LOADING Dragonfly is loading the dataset in memory"));
  // Returning to ACTIVE must not revive a save that was cancelled by the transition.
  EXPECT_EQ(service_->SwitchState(GlobalState::LOADING, GlobalState::ACTIVE), GlobalState::LOADING);
  save_fb.Join();

  EXPECT_TRUE(WaitUntilCondition(
      [&] { return bool(service_->server_family().GetLastSaveInfo().last_error); },
      chrono::seconds(10)));
  const auto save_info = service_->server_family().GetLastSaveInfo();
  EXPECT_EQ(static_cast<error_code>(save_info.last_error),
            make_error_code(errc::operation_canceled));
  EXPECT_EQ(save_info.save_time, previous_save.save_time);
  EXPECT_EQ(save_info.file_name, previous_save.file_name);
  EXPECT_EQ(save_info.freq_map, previous_save.freq_map);
  EXPECT_FALSE(service_->server_family().TEST_IsSaving());
  if (bg_save) {
    EXPECT_EQ(save_response, "OK");
    EXPECT_FALSE(save_info.bgsave_in_progress);
    EXPECT_FALSE(save_info.last_bgsave_status);
  } else {
    EXPECT_THAT(save_response, ArgType(RespExpr::ERROR));
    EXPECT_THAT(save_response.GetString(), HasSubstr("Snapshot saving cancelled"));
  }

  auto files = io::StatFiles(StrCat(basename, "*"));
  ASSERT_TRUE(files);
  EXPECT_TRUE(files->empty());
  EXPECT_TRUE(filesystem::exists(previous_save.file_name));
  // A subsequent save must be able to use the cancelled save's name.
  EXPECT_EQ(Run({"SAVE", format, basename}), "OK");
}

INSTANTIATE_TEST_SUITE_P(SaveModes, SnapshotLoadingTest,
                         Values(pair{false, false}, pair{false, true}, pair{true, false},
                                pair{true, true}));

namespace {

// Cloud storage that counts the uploads it opened, published with Close() and aborted.
class TestCloudStorage : public detail::FileSnapshotStorage {
 public:
  enum Failure { kNone, kCancel, kOpenSummary, kWrite, kClose };

  explicit TestCloudStorage(Failure failure) : FileSnapshotStorage(nullptr), failure_(failure) {
  }

  io::Result<io::WriteFile*, GenericError> OpenWriteFile(const string& path) override {
    if (failure_ == kOpenSummary && path.find("summary") != string::npos)
      return nonstd::make_unexpected(GenericError(make_error_code(errc::io_error)));
    ++opened;
    return new File(this);
  }

  bool IsCloud() const override {
    return true;
  }

  atomic_uint opened = 0, published = 0, aborted = 0;

 private:
  class File : public io::WriteFile {
   public:
    explicit File(TestCloudStorage* storage) : WriteFile(""), storage_(storage) {
    }

    io::Result<size_t> WriteSome(const iovec* v, uint32_t len) override {
      if (storage_->failure_ == kWrite)
        return nonstd::make_unexpected(make_error_code(errc::io_error));
      size_t written = 0;
      for (uint32_t i = 0; i < len; ++i)
        written += v[i].iov_len;
      return written;
    }

    error_code Close() override {
      if (storage_->failure_ == kClose)
        return make_error_code(errc::io_error);
      ++storage_->published;
      return {};
    }

    error_code Abort() override {
      ++storage_->aborted;
      return {};
    }

   private:
    TestCloudStorage* storage_;
  };

  Failure failure_;
};

}  // namespace

// A failed or cancelled cloud save must abort all its uploads instead of publishing them.
TEST_F(RdbTest, FailedCloudSaveAbortsUploads) {
  for (auto failure :
       {TestCloudStorage::kNone, TestCloudStorage::kCancel, TestCloudStorage::kOpenSummary,
        TestCloudStorage::kWrite, TestCloudStorage::kClose}) {
    SCOPED_TRACE(failure);
    auto storage = make_shared<TestCloudStorage>(failure);
    GenericError error;
    pp_->at(0)->Await([&] {
      boost::intrusive_ptr<Transaction> trans(new Transaction{service_->FindCmd("SAVE")});
      trans->InitByArgs(&namespaces->GetDefaultNamespace(), 0, {});
      detail::SaveStagesController controller(
          {true, {}, {}, trans.get(), service_.get(), storage, false});
      ASSERT_FALSE(controller.Init());
      controller.Start();
      if (failure == TestCloudStorage::kCancel)
        controller.Cancel();
      controller.WaitAllSnapshots();
      error = controller.Finalize().error;
    });

    if (failure == TestCloudStorage::kNone) {
      EXPECT_FALSE(error);
      EXPECT_EQ(storage->published, shard_set->size() + 1);
      EXPECT_EQ(storage->aborted, 0u);
    } else {
      EXPECT_TRUE(error);
      EXPECT_EQ(storage->published, 0u);
      EXPECT_EQ(storage->aborted, storage->opened);
    }
  }
}

namespace {

// Local storage that counts its syncs. A sync fails with `file_ec` or `dir_ec` when it is set.
class SyncCountingStorage : public detail::FileSnapshotStorage {
 public:
  SyncCountingStorage(fb2::FiberQueueThreadPool* fq_threadpool, error_code file_ec,
                      error_code dir_ec)
      : FileSnapshotStorage(fq_threadpool), file_ec_(file_ec), dir_ec_(dir_ec) {
  }

  error_code SyncFile(const string& path) override {
    ++synced_files;
    return file_ec_ ? file_ec_ : FileSnapshotStorage::SyncFile(path);
  }

  error_code SyncDir(const string& dir) override {
    ++synced_dirs;
    return dir_ec_ ? dir_ec_ : FileSnapshotStorage::SyncDir(dir);
  }

  atomic_uint synced_files = 0, synced_dirs = 0;

 private:
  error_code file_ec_, dir_ec_;
};

// Runs a DFS save through `storage` on `proactor` and returns its error.
GenericError RunDfsSave(ProactorBase* proactor, Service* service,
                        shared_ptr<detail::SnapshotStorage> storage, string_view basename,
                        bool aof_checkpoint) {
  GenericError error;
  proactor->Await([&] {
    boost::intrusive_ptr<Transaction> trans(new Transaction{service->FindCmd("SAVE")});
    trans->InitByArgs(&namespaces->GetDefaultNamespace(), 0, {});
    detail::SaveStagesController controller(
        {true, {}, basename, trans.get(), service, storage, false, aof_checkpoint});
    ASSERT_FALSE(controller.Init());
    controller.Start();
    controller.WaitAllSnapshots();
    error = controller.Finalize().error;
  });
  return error;
}

}  // namespace

// A local save syncs each file before the renames and the directory after them, so SAVE replies
// only once the snapshot survives a power loss. A failed file sync fails the save and publishes
// nothing. A failed directory sync fails the save after the renames, so the files stay. A sync the
// filesystem doesn't support only logs a warning.
TEST_F(RdbTest, LocalSaveSyncsFiles) {
  Run({"debug", "populate", "1000"});
  const error_code kIoError = make_error_code(errc::io_error);
  const error_code kNotSupported = make_error_code(errc::not_supported);
  const pair<error_code, error_code> sync_errors[] = {
      {{}, {}}, {kIoError, {}}, {{}, kIoError}, {kNotSupported, kNotSupported}};

  // Covers both FileSnapshotStorage paths: io_uring, and the thread pool used under epoll.
  fb2::FiberQueueThreadPool fq_threadpool(2);
  vector<fb2::FiberQueueThreadPool*> pools = {&fq_threadpool};
  if (pp_->at(0)->GetKind() == ProactorBase::IOURING)
    pools.push_back(nullptr);

  unsigned save_id = 0;
  for (fb2::FiberQueueThreadPool* pool : pools) {
    for (const auto& [file_ec, dir_ec] : sync_errors) {
      SCOPED_TRACE(StrCat("thread pool: ", pool != nullptr, ", file sync: ", file_ec.message(),
                          ", dir sync: ", dir_ec.message()));
      auto storage = make_shared<SyncCountingStorage>(pool, file_ec, dir_ec);
      const string basename = StrCat(absl::GetFlag(FLAGS_dbfilename), "_sync", save_id++);
      GenericError error = RunDfsSave(pp_->at(0), service_.get(), storage, basename, false);

      auto files = io::StatFiles(StrCat(basename, "*"));
      ASSERT_TRUE(files);
      if (file_ec == kIoError) {
        EXPECT_TRUE(error);
        EXPECT_EQ(storage->synced_files, 1u);
        EXPECT_EQ(storage->synced_dirs, 0u);
        EXPECT_TRUE(files->empty());
        continue;
      }

      if (dir_ec == kIoError)
        EXPECT_THAT(error.Format(), HasSubstr("Failed to sync directory"));
      else
        EXPECT_FALSE(error) << error.Format();
      EXPECT_EQ(storage->synced_files, shard_set->size() + 1);
      EXPECT_EQ(storage->synced_dirs, 1u);
      EXPECT_EQ(files->size(), shard_set->size() + 1);
      for (const auto& file : *files)
        EXPECT_TRUE(absl::EndsWith(file.name, ".dfs")) << file.name;
    }
  }
}

#ifdef __linux__
// Runs with --aof, so a save can be an AOF checkpoint. Not an RdbTest: --aof needs {timestamp} in
// --dbfilename, which RdbTest sets without one.
class RdbAofTest : public BaseFamilyTest {
 protected:
  void SetUp() override {
    if (absl::GetFlag(FLAGS_force_epoll))
      GTEST_SKIP() << "--aof needs io_uring";
    dir_ = base::GetTestTempPath("rdb_aof");
    filesystem::remove_all(dir_);
    filesystem::create_directories(dir_);
    SetFlag(&FLAGS_aof, true);
    SetFlag(&FLAGS_dir, dir_);
    BaseFamilyTest::SetUp();

    // The AOF is restored in the background; the server stays LOADING until the streamers run.
    ASSERT_TRUE(WaitUntilCondition(
        [&] {
          return pp_->at(0)->Await(
              [] { return ServerState::tlocal()->gstate() == GlobalState::ACTIVE; });
        },
        chrono::seconds(10)));
  }

  void TearDown() override {
    // A skipped SetUp never started the service.
    if (shard_set)
      BaseFamilyTest::TearDown();
  }

  absl::FlagSaver saver_;
  string dir_;
};

// Unlike a plain save, an AOF checkpoint fails on a sync the filesystem doesn't support, since its
// manifest must name a durable base.
TEST_F(RdbAofTest, CheckpointFailsOnUnsupportedSync) {
  Run({"set", "a", "1"});
  const error_code kNotSupported = make_error_code(errc::not_supported);

  auto storage = make_shared<SyncCountingStorage>(nullptr, kNotSupported, error_code{});
  GenericError error = RunDfsSave(pp_->at(0), service_.get(), storage, "file_sync", true);
  EXPECT_THAT(error.Format(), AllOf(HasSubstr("Failed to sync"), Not(HasSubstr("directory"))));
  EXPECT_EQ(storage->synced_files, 1u);
  EXPECT_EQ(storage->synced_dirs, 0u);

  storage = make_shared<SyncCountingStorage>(nullptr, error_code{}, kNotSupported);
  error = RunDfsSave(pp_->at(0), service_.get(), storage, "dir_sync", true);
  EXPECT_THAT(error.Format(), HasSubstr("Failed to sync directory"));
  EXPECT_EQ(storage->synced_dirs, 1u);
}
#endif

TEST_F(RdbTest, SaveManyDbs) {
  Run({"debug", "populate", "50000"});
  pp_->at(1)->Await([&] {
    Run({"select", "1"});
    Run({"debug", "populate", "10000"});
  });

  auto metrics = GetMetrics();
  ASSERT_EQ(2, metrics.db_stats.size());
  EXPECT_EQ(50000, metrics.db_stats[0].key_count);
  EXPECT_EQ(10000, metrics.db_stats[1].key_count);

  auto save_fb = pp_->at(0)->LaunchFiber([&] {
    RespExpr resp = Run({"save"});
    ASSERT_EQ(resp, "OK");
  });

  do {
    usleep(10);
  } while (!service_->server_family().TEST_IsSaving());

  pp_->at(1)->Await([&] {
    Run({"select", "1"});
    for (unsigned i = 0; i < 1000; ++i) {
      Run({"set", StrCat("abc", i), "bar"});
    }
  });

  save_fb.Join();

  auto save_info = service_->server_family().GetLastSaveInfo();
  ASSERT_EQ(1, save_info.freq_map.size());
  auto& k_v = save_info.freq_map.front();

  EXPECT_EQ("string", k_v.first);
  EXPECT_EQ(60000, k_v.second);
  auto resp = Run({"debug", "reload", "NOSAVE"});
  EXPECT_EQ(resp, "OK");

  metrics = GetMetrics();
  ASSERT_EQ(2, metrics.db_stats.size());
  EXPECT_EQ(50000, metrics.db_stats[0].key_count);
  EXPECT_EQ(10000, metrics.db_stats[1].key_count);
  if (metrics.db_stats[1].key_count != 10000) {
    Run({"select", "1"});
    resp = Run({"scan", "0", "match", "ab*"});
    StringVec vec = StrArray(resp.GetVec()[1]);
    for (const auto& s : vec) {
      LOG(ERROR) << "Bad key: " << s;
    }
  }
}

TEST_F(RdbTest, HMapBugs) {
  // Force kEncodingStrMap2 encoding.
  server.max_map_field_len = 0;
  Run({"hset", "hmap1", "key1", "val", "key2", "val2"});
  Run({"hset", "hmap2", "key1", string(690557, 'a')});

  server.max_map_field_len = 32;
  Run({"debug", "reload"});
  EXPECT_EQ(2, CheckedInt({"hlen", "hmap1"}));
}

TEST_F(RdbTest, Issue1305) {
  /***************
   * The code below crashes because of the weird listpack API that assumes that lpInsert
   * pointers are null then it should do deletion :(. See lpInsert comments for more info.

     uint8_t* lp = lpNew(128);
     lpAppend(lp, NULL, 0);
     lpFree(lp);

  */

  // Force kEncodingStrMap2 encoding.
  server.max_map_field_len = 0;
  Run({"hset", "hmap", "key1", "val", "key2", ""});

  server.max_map_field_len = 32;
  Run({"debug", "reload"});
  EXPECT_EQ(2, CheckedInt({"hlen", "hmap"}));
}

TEST_F(RdbTest, JsonTest) {
  string_view data[] = {
      R"({"a":1})"sv,                          //
      R"([1,2,3,4,5,6])"sv,                    //
      R"({"a":1.0,"b":[1,2],"c":"value"})"sv,  //
      R"({"a":{"a":{"a":{"a":1}}}})"sv,        //
      "5"sv                                    //
  };

  for (auto test : data) {
    Run({"json.set", "doc", "$", test});
    auto dump = Run({"dump", "doc"});
    Run({"del", "doc"});
    Run({"restore", "doc", "0", facade::ToSV(dump.GetBuf())});
    auto res = Run({"json.get", "doc"});
    ASSERT_EQ(res, test);

    // JSON.GET reads plain strings too, so check that the value is still JSON.
    EXPECT_EQ(Run({"type", "doc"}), "ReJSON-RL");
  }
}

// hll.rdb has 2 keys: "key-dense" and "key-sparse", both are HLL with a single added value "1".
class HllRdbTest : public RdbTest, public testing::WithParamInterface<string> {};

TEST_P(HllRdbTest, Hll) {
  LOG(INFO) << " max memory: " << max_memory_limit
            << " used_mem_current: " << used_mem_current.load();
  auto ec = LoadRdb("hll.rdb");

  ASSERT_FALSE(ec) << ec.message();

  EXPECT_EQ(CheckedInt({"pfcount", GetParam()}), 1);

  EXPECT_EQ(CheckedInt({"pfcount", GetParam(), "non-existing"}), 1);

  EXPECT_EQ(CheckedInt({"pfadd", "key2", "2"}), 1);
  EXPECT_EQ(CheckedInt({"pfcount", GetParam(), "key2"}), 2);

  EXPECT_EQ(CheckedInt({"pfadd", GetParam(), "2"}), 1);
  EXPECT_EQ(CheckedInt({"pfcount", GetParam()}), 2);

  EXPECT_EQ(Run({"pfmerge", "key3", GetParam(), "key2"}), "OK");
  EXPECT_EQ(CheckedInt({"pfcount", "key3"}), 2);
}

INSTANTIATE_TEST_SUITE_P(HllRdbTest, HllRdbTest, Values("key-sparse", "key-dense"));

TEST_F(RdbTest, LoadSmall7) {
  // Covers quicklist2 lists and listpack hashes, sets, and sorted sets.
  for (string_view header : {"", "REDIS0015", "REDIS9999"}) {
    SCOPED_TRACE(header);
    EXPECT_EQ(Run({"FLUSHALL"}), "OK");
    auto ec = LoadRdb("redis7_small.rdb", header);

    ASSERT_FALSE(ec) << ec.message();

    auto resp = Run({"scan", "0"});

    ASSERT_THAT(resp, ArrLen(2));

    EXPECT_THAT(StrArray(resp.GetVec()[1]),
                UnorderedElementsAre("my-set", "my-hset", "my-list", "zset"));

    resp = Run({"smembers", "my-set"});
    ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
    EXPECT_THAT(resp.GetVec(), UnorderedElementsAre("redis", "acme"));

    resp = Run({"hgetall", "my-hset"});
    ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
    EXPECT_THAT(resp.GetVec(), UnorderedElementsAre("acme", "44", "field", "22"));

    resp = Run({"lrange", "my-list", "0", "-1"});
    ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
    EXPECT_THAT(resp.GetVec(), ElementsAre("list2", "list1"));

    resp = Run({"zrange", "zset", "0", "-1"});
    ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
    EXPECT_THAT(resp.GetVec(), ElementsAre("einstein", "schrodinger"));
  }
}

TEST_F(RdbTest, RedisJson) {
  // RDB file generated via:
  // ./redis-server --save "" --appendonly no --loadmodule ../lib/rejson.so
  // and then:
  // JSON.SET json-str $ '"hello"'
  // JSON.SET json-arr $ "[1, true, \"hello\", 3.14]"
  // JSON.SET json-obj $
  // '{"company":"DragonflyDB","product":"Dragonfly","website":"https://dragondlydb.io","years-active":[2021,2022,2023,2024,"and
  // more!"]}'
  auto ec = LoadRdb("redis_json.rdb");

  ASSERT_FALSE(ec) << ec.message();

  EXPECT_EQ(Run({"JSON.GET", "json-str"}), "\"hello\"");
  EXPECT_EQ(Run({"JSON.GET", "json-arr"}), "[1,true,\"hello\",3.14]");
  EXPECT_EQ(Run({"JSON.GET", "json-obj"}),
            "{\"company\":\"DragonflyDB\",\"product\":\"Dragonfly\",\"website\":\"https://"
            "dragondlydb.io\",\"years-active\":[2021,2022,2023,2024,\"and more!\"]}");
}

TEST_F(RdbTest, SBF) {
  EXPECT_THAT(Run({"BF.ADD", "k", "1"}), IntArg(1));
  Run({"debug", "reload"});
  EXPECT_EQ(Run({"type", "k"}), "MBbloom--");
  EXPECT_THAT(Run({"BF.EXISTS", "k", "1"}), IntArg(1));
}

// A filter small enough to compress must still be compressed in legacy mode, even though its
// bitmap is flushed as an unbuffered tail.
TEST_F(RdbTest, SBFSmallFilterCompressedFlush) {
  Run({"BF.RESERVE", "small_key", "0.01", "10000"});
  EXPECT_THAT(Run({"BF.ADD", "small_key", "item"}), IntArg(1));

  const auto sid = Shard("small_key", shard_set->size());
  pp_->at(sid)->Await([&] {
    const DbContext ctx{&namespaces->GetDefaultNamespace(), 0, GetCurrentTimeMs()};
    auto it = ctx.GetDbSlice(sid).FindReadOnly(ctx, "small_key", OBJ_SBF);
    ASSERT_TRUE(it.ok());

    std::vector<std::string> blobs;
    RdbSerializer serializer(CompressionMode::MULTI_ENTRY_LZ4, [&](std::string blob) {
      blobs.push_back(std::move(blob));
      return std::error_code{};
    });
    serializer.SetTagEntries(false);
    ASSERT_TRUE(serializer.SaveEntry(it.value()->first, it.value()->second, 0, 0, 0).has_value());
    ASSERT_EQ(blobs.size(), 1u);
    EXPECT_EQ(uint8_t(blobs[0][0]), RDB_OPCODE_COMPRESSED_LZ4_BLOB_START);
  });
}

TEST_F(RdbTest, SBFLargeFilterChunking) {
  max_memory_limit = 200000000;

  // Using this set of parameters for the BF.RESERVE command resulted in a
  // filter size large enough to require chunking (> 64 MB).
  const double error_rate = 0.001;
  const size_t capacity = 50'000'000;
  const size_t num_items = 100;

  size_t collisions = 0;

  Run({"BF.RESERVE", "large_key", std::to_string(error_rate), std::to_string(capacity)});
  for (size_t i = 0; i < num_items; i++) {
    auto res = Run({"BF.ADD", "large_key", absl::StrCat("item", i)});
    if (*res.GetInt() == 0)
      collisions++;
  }
  EXPECT_LT(static_cast<double>(collisions) / num_items, error_rate);

  // A flushed bitmap should never grow the serializer's scratch buffer, even when the
  // retention cap would allow it to keep a whole chunk.
  const auto sid = Shard("large_key", shard_set->size());
  pp_->at(sid)->Await([&] {
    absl::FlagSaver fs;
    SetFlag(&FLAGS_max_rdb_save_serialize_buffer_capacity, 128u << 20);
    const DbContext ctx{&namespaces->GetDefaultNamespace(), 0, GetCurrentTimeMs()};
    auto it = ctx.GetDbSlice(sid).FindReadOnly(ctx, "large_key", OBJ_SBF);
    ASSERT_TRUE(it.ok());
    for (auto mode : {CompressionMode::NONE, CompressionMode::MULTI_ENTRY_LZ4}) {
      for (bool tagged : {false, true}) {
        size_t chunks = 0;
        RdbSerializer serializer(mode, [&](std::string blob) {
          EXPECT_GE(blob.size(), 64u << 20);
          ++chunks;
          return std::error_code{};
        });
        serializer.SetTagEntries(tagged);
        const auto initial_capacity = serializer.GetBufferCapacity();
        ASSERT_TRUE(
            serializer.SaveEntry(it.value()->first, it.value()->second, 0, 0, 0).has_value());
        EXPECT_GE(chunks, 2u);
        EXPECT_EQ(serializer.GetBufferCapacity(), initial_capacity);
      }
    }
  });

  Run({"debug", "reload"});
  EXPECT_EQ(Run({"type", "large_key"}), "MBbloom--");

  for (size_t i = 0; i < num_items; i++) {
    EXPECT_THAT(Run({"BF.EXISTS", "large_key", absl::StrCat("item", i)}), IntArg(1));
  }
}

TEST_F(RdbTest, RestoreSearchIndexNameStartingWithColon) {
  // Create an index with a name that starts with ':' and add a sample document
  EXPECT_EQ(Run({"FT.CREATE", ":Order:index", "ON", "HASH", "PREFIX", "1", ":Order:", "SCHEMA",
                 "customer_name", "AS", "customer_name", "TEXT", "status", "AS", "status", "TAG"}),
            "OK");

  EXPECT_THAT(Run({"HSET", ":Order:1", "customer_name", "John", "status", "new"}), IntArg(2));

  // Save and reload to ensure the index definition is persisted and restored
  EXPECT_EQ(Run({"save", "df"}), "OK");
  EXPECT_EQ(Run({"debug", "reload"}), "OK");

  // Verify a basic search works on the restored index
  auto search = Run({"FT.SEARCH", ":Order:index", "John"});
  ASSERT_THAT(search, ArgType(RespExpr::ARRAY));
  const auto& v = search.GetVec();
  ASSERT_FALSE(v.empty());
  EXPECT_THAT(v.front(), IntArg(1));
}

#ifdef WITH_SEARCH
TEST_F(RdbTest, SearchAliasesRoundTrip) {
  ASSERT_EQ(Run({"FT.CREATE", "idx-a", "ON", "HASH", "SCHEMA", "field", "TEXT"}), "OK");
  ASSERT_EQ(Run({"FT.CREATE", "idx-b", "ON", "HASH", "SCHEMA", "field", "TEXT"}), "OK");

  const string utf8_alias = ":alias-café";
  ASSERT_EQ(Run({"FT.ALIASADD", "first", "idx-a"}), "OK");
  ASSERT_EQ(Run({"FT.ALIASADD", "second", "idx-a"}), "OK");
  ASSERT_EQ(Run({"FT.ALIASUPDATE", "first", "idx-b"}), "OK");
  ASSERT_EQ(Run({"FT.ALIASADD", utf8_alias, "idx-b"}), "OK");
  ASSERT_EQ(Run({"FT.ALIASADD", "deleted", "idx-a"}), "OK");
  ASSERT_EQ(Run({"FT.ALIASDEL", "deleted"}), "OK");
  ASSERT_EQ(Run({"save", "df"}), "OK");

  // Change every kind of alias state before reloading the snapshot.
  ASSERT_EQ(Run({"FT.ALIASUPDATE", "first", "idx-a"}), "OK");
  ASSERT_EQ(Run({"FT.ALIASDEL", "second"}), "OK");
  ASSERT_EQ(Run({"FT.ALIASADD", "new", "idx-b"}), "OK");

  auto expect_aliases = [&](vector<pair<string, string>> expected) {
    ranges::sort(expected);
    pp_->at(0)->Await([&] {
      shard_set->RunBriefInParallel([&](EngineShard* es) {
        auto actual = es->search_indices()->GetAliases();
        ranges::sort(actual);
        EXPECT_EQ(actual, expected) << "shard " << es->shard_id();
      });
    });
  };
  const vector<pair<string, string>> expected_aliases = {
      {"first", "idx-b"}, {"second", "idx-a"}, {utf8_alias, "idx-b"}};

  ASSERT_EQ(Run({"debug", "reload", "nosave"}), "OK");
  expect_aliases(expected_aliases);
  ASSERT_EQ(Run({"debug", "reload", "nosave"}), "OK");
  expect_aliases(expected_aliases);
}

TEST_F(RdbTest, SearchAliasAndAlterConsistency) {
  absl::FlagSaver flags;
  SetFlag(&FLAGS_num_shards, 1);
  ResetService();

  ASSERT_EQ(Run({"DEBUG", "POPULATE", "15000", "doc", "32", "TYPE", "HASH", "ELEMENTS", "1"}),
            "OK");

  // DEBUG POPULATE uses a field and value of 16 'x' characters for these hashes.
  ASSERT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", string(16, 'x'), "TEXT"}), "OK");
  ASSERT_EQ(Run({"FT.ALIASADD", "idx-alias", "idx"}), "OK");

  const auto aliases = pp_->at(0)->Await(
      [&] { return RdbSaver::GetGlobalData(service_.get(), true).search_aliases; });
  ASSERT_EQ(aliases.size(), 1);

  atomic done{false};
  bool consistent = true;
  size_t samples = 0;
  auto collector = pp_->at(1)->LaunchFiber([&] {
    while (!done.load(memory_order_relaxed)) {
      auto data = RdbSaver::GetGlobalData(service_.get(), true);
      if (data.search_indices.size() != 1 || data.search_aliases != aliases)
        consistent = false;
      ++samples;
    }
  });

  // Repeatedly restart the build to give metadata collection chances to observe cancellation.
  for (unsigned i = 0; i < 20; ++i)
    EXPECT_EQ(Run({"FT.ALTER", "idx", "SCHEMA", "ADD", StrCat("field", i), "TEXT"}), "OK");
  done.store(true, memory_order_relaxed);
  collector.Join();

  EXPECT_GT(samples, 0);
  EXPECT_TRUE(consistent);
}

// Users choose names, prefixes, stop words, separators and synonym terms, spaces and tabs included.
TEST_F(RdbTest, SearchDefinitionsWithSpacesSurviveReload) {
  ASSERT_EQ(Run({"FT.CREATE", "my idx", "ON",        "JSON", "PREFIX",    "2",
                 "my pfx:",   "j:",     "STOPWORDS", "1",    "a b",       "LANGUAGE_FIELD",
                 "my lang",   "SCHEMA", "$.t",       "AS",   "t",         "TEXT",
                 "$.d.city",  "AS",     "my city",   "TAG",  "SEPARATOR", " ",
                 "$.d.zip",   "AS",     "zip",       "TAG"}),
            "OK");
  ASSERT_EQ(Run({"FT.CREATE", "h idx", "ON", "HASH", "PREFIX", "1", "h:", "SCHEMA", "first name",
                 "TEXT", "a\tb", "TAG"}),
            "OK");
  ASSERT_EQ(Run({"FT.ALIASADD", "my alias", "my idx"}), "OK");
  ASSERT_EQ(Run({"FT.SYNUPDATE", "h idx", "group one", "new york"}), "OK");
  Run({"JSON.SET", "j:1", "$", R"({"t":"hello","d":{"city":"New York"}})"});
  Run({"HSET", "h:1", "first name", "jane", "a\tb", "x"});

  auto state = [&] {
    vector<string> out;
    auto names = Run({"FT._LIST"});
    for (const auto& name : names.GetVec())
      out.push_back(string{name.GetString()});
    ranges::sort(out);
    for (string_view idx : {"my idx", "h idx"}) {
      EXPECT_TRUE(WaitUntilCondition([&] { return IsIndexingDone(idx); },
                                     std::chrono::milliseconds(10000)));
      out.push_back(testing::PrintToString(Run({"FT.INFO", idx})));
    }
    out.push_back(testing::PrintToString(Run({"FT.SYNDUMP", "h idx"})));
    out.push_back(testing::PrintToString(Run({"FT.SEARCH", "my alias", "@t:hello", "NOCONTENT"})));
    return out;
  };
  const auto before = state();
  ASSERT_EQ(Run({"save", "df"}), "OK");

  // Older versions skip these keys instead of misreading the arguments.
  auto summary = io::ReadFileToString(service_->server_family().GetLastSaveInfo().file_name);
  ASSERT_TRUE(summary);
  for (string_view key : {"search-index-resp", "search-alias-resp", "search-synonyms-resp"})
    EXPECT_TRUE(absl::StrContains(*summary, key)) << key;
  ASSERT_EQ(Run({"debug", "reload"}), "OK");
  EXPECT_EQ(state(), before);
}

// A wide schema is written inline under the old key, as before, and loads back.
TEST_F(RdbTest, WideSearchIndexSurvivesReload) {
  vector<string> cmd = {"FT.CREATE", "wide", "ON", "HASH", "SCHEMA"};
  for (int i = 0; i < 800; ++i) {
    cmd.push_back(StrCat("a_rather_long_customer_field_name_", i));
    cmd.push_back("TEXT");
  }
  ASSERT_EQ(Run(absl::MakeSpan(cmd)), "OK");
  ASSERT_EQ(Run({"save", "df"}), "OK");
  auto summary = io::ReadFileToString(service_->server_family().GetLastSaveInfo().file_name);
  ASSERT_TRUE(summary);
  EXPECT_TRUE(absl::StrContains(*summary, "wide ON HASH "));
  EXPECT_FALSE(absl::StrContains(*summary, "-resp"));
  ASSERT_EQ(Run({"debug", "reload"}), "OK");
  EXPECT_THAT(Run({"FT._LIST"}), RespArray(ElementsAre("wide")));
  auto info = Run({"FT.INFO", "wide"}).GetVec();
  auto it = rng::find_if(info, [](const auto& e) { return e == "attributes"; });
  ASSERT_NE(it, info.end());
  EXPECT_EQ((++it)->GetVec().size(), 800u);
}

// A count below the arguments that follow must fail the field instead of restoring a part of it.
TEST_F(RdbTest, UnderstatedSearchArgumentCountIsRejected) {
  string def = "*6\r\n";
  for (string_view arg : {"my idx", "ON", "HASH", "SCHEMA", "a", "TAG", "b", "TAG"})
    absl::StrAppend(&def, "$", arg.size(), "\r\n", arg, "\r\n");
  pp_->at(0)->Await([&] {
    LoadSearchCommandFromAux(service_.get(), std::move(def), "FT.CREATE", "index definition");
  });
  EXPECT_THAT(Run({"FT._LIST"}).GetVec(), IsEmpty());
}

#ifdef __linux__
// A corrupt argument count must fail the field instead of reserving memory for the count.
TEST_F(RdbTest, CorruptSearchArgumentCountIsRejected) {
  // Limit the address space so that hosts which overcommit memory fail a huge reservation too.
  size_t vm_pages = 0;
  ifstream{"/proc/self/statm"} >> vm_pages;
  ASSERT_GT(vm_pages, 0u);
  rlimit prev;
  ASSERT_EQ(getrlimit(RLIMIT_AS, &prev), 0);
  rlimit limit = prev;
  limit.rlim_cur = min<rlim_t>(prev.rlim_cur, vm_pages * getpagesize() + (2ULL << 30));
  ASSERT_EQ(setrlimit(RLIMIT_AS, &limit), 0);

  pp_->at(0)->Await([&] {
    EXPECT_NO_THROW(LoadSearchCommandFromAux(service_.get(), "*4294967295\r\n", "FT.CREATE",
                                             "index definition"));
  });
  ASSERT_EQ(setrlimit(RLIMIT_AS, &prev), 0);
  EXPECT_THAT(Run({"FT._LIST"}).GetVec(), IsEmpty());
}
#endif
#endif

// Parametrized test for RestoreVectorSearchIndexHnsw with varying document counts
class HnswRestoreTest : public RdbTest, public testing::WithParamInterface<int> {};

TEST_P(HnswRestoreTest, RestoreVectorSearchIndexHnsw) {
  int num_docs = GetParam();

  EXPECT_EQ(
      Run({"FT.CREATE", "only_vec_idx", "ON", "HASH", "PREFIX", "1", "doc:", "SCHEMA", "embedding",
           "VECTOR", "HNSW", "6", "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2"}),
      "OK");

  EXPECT_EQ(Run({"FT.CREATE", "vec_idx", "ON",   "HASH",      "PREFIX",          "1",    "doc:",
                 "SCHEMA",    "name",    "TEXT", "embedding", "VECTOR",          "HNSW", "6",
                 "TYPE",      "FLOAT32", "DIM",  "2",         "DISTANCE_METRIC", "L2"}),
            "OK");

  // Insert documents with incrementing vectors
  for (int i = 1; i <= num_docs; ++i) {
    float x = static_cast<float>(i * 2 - 1);
    float y = static_cast<float>(i * 2);
    Run({"HSET", StrCat("doc:", i), "name", StrCat("doc", i), "embedding",
         StrCat(FloatToBytes(x), FloatToBytes(y))});
  }

  LOG(INFO) << "Created " << num_docs << " documents with vector embeddings";

  EXPECT_EQ(Run({"save", "df"}), "OK");
  auto save_info = service_->server_family().GetLastSaveInfo();

  // Reload from the saved file - this should restore the HNSW index, not rebuild it
  // Look for "Restored HNSW index" in logs to verify restoration vs rebuild
  LOG(INFO) << "Reloading from " << save_info.file_name << " - expecting HNSW index restoration";
  EXPECT_EQ(Run({"dfly", "load", save_info.file_name}), "OK");

  // Wait for async index building to complete on both indices
  ASSERT_TRUE(WaitUntilCondition([&] { return IsIndexingDone("vec_idx"); },
                                 std::chrono::milliseconds(10000)));
  ASSERT_TRUE(WaitUntilCondition([&] { return IsIndexingDone("only_vec_idx"); },
                                 std::chrono::milliseconds(10000)));

  // Verify text search still works on the restored index
  auto search = Run({"FT.SEARCH", "vec_idx", "doc1"});
  ASSERT_THAT(search, ArgType(RespExpr::ARRAY));
  const auto& v = search.GetVec();
  ASSERT_FALSE(v.empty());
  EXPECT_THAT(v.front(), IntArg(1));

  // Verify KNN vector search works on the restored index
  // Query vector close to (1.0, 2.0) should find doc:1 as nearest
  string query_vec = StrCat(FloatToBytes(1.1f), FloatToBytes(2.1f));
  auto knn_search = Run({"FT.SEARCH", "vec_idx", "*=>[KNN 2 @embedding $vec]", "PARAMS", "2", "vec",
                         query_vec, "RETURN", "1", "name"});
  ASSERT_THAT(knn_search, ArgType(RespExpr::ARRAY));
  EXPECT_GE(knn_search.GetVec().front().GetInt(), 1);

  // The same check for another index with only vector field
  knn_search = Run({"FT.SEARCH", "only_vec_idx", "*=>[KNN 2 @embedding $vec]", "PARAMS", "2", "vec",
                    query_vec, "RETURN", "1", "name"});
  ASSERT_THAT(knn_search, ArgType(RespExpr::ARRAY));
  EXPECT_GE(knn_search.GetVec().front().GetInt(), 1);

  // Verify total document count matches
  EXPECT_EQ(CheckedInt({"dbsize"}), num_docs);

  LOG(INFO) << "Successfully verified HNSW index restoration with " << num_docs << " documents";
}

INSTANTIATE_TEST_SUITE_P(HnswRestoreTest, HnswRestoreTest, Values(5, 50, 500, 1000),
                         [](const testing::TestParamInfo<int>& info) {
                           return StrCat("Docs", info.param);
                         });

// A load that fails after the index definitions were replayed must not leave unbuilt indexes
// behind: they crash every search and report themselves as fully indexed.
TEST_F(RdbTest, FailedLoadDropsUnbuiltIndex) {
  const string vec = StrCat(FloatToBytes(1.0f), FloatToBytes(2.0f));
  auto create = [&] {
    return Run({"FT.CREATE", "idx", "ON",   "HASH",    "PREFIX", "1", "doc:",
                "SCHEMA",    "t",   "TEXT", "g",       "TAG",    "v", "VECTOR",
                "HNSW",      "6",   "TYPE", "FLOAT32", "DIM",    "2", "DISTANCE_METRIC",
                "L2"});
  };
  ASSERT_EQ(create(), "OK");
#ifdef WITH_SEARCH
  ASSERT_EQ(Run({"FT.ALIASADD", "idx-alias", "idx"}), "OK");
#endif
  for (int i = 0; i < 10; ++i)
    Run({"HSET", StrCat("doc:", i), "t", "hello", "g", "a", "v", vec});
  ASSERT_EQ(Run({"save", "df"}), "OK");

  // An empty shard file fails the load after the summary has replayed the index definitions.
  string shard_file = service_->server_family().GetLastSaveInfo().file_name;
  shard_file.replace(shard_file.rfind("summary"), 7, "0000");
  filesystem::resize_file(shard_file, 0);

  ASSERT_THAT(Run({"debug", "reload", "nosave"}), ArgType(RespExpr::ERROR));
  EXPECT_GT(CheckedInt({"dbsize"}), 0);

  const auto no_index = ErrArg("idx: no such index");
  EXPECT_THAT(Run({"ft._list"}).GetVec(), IsEmpty());
  EXPECT_THAT(Run({"FT.TAGVALS", "idx", "g"}), no_index);
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "hello"}), no_index);
  EXPECT_THAT(Run({"FT.AGGREGATE", "idx", "*"}), no_index);
  EXPECT_THAT(
      Run({"FT.HYBRID", "idx", "SEARCH", "hello", "VSIM", "@v", "$vec", "PARAMS", "2", "vec", vec}),
      no_index);
  EXPECT_THAT(Run({"FT.INFO", "idx"}), no_index);
#ifdef WITH_SEARCH
  pp_->at(0)->Await([] {
    shard_set->RunBriefInParallel(
        [](EngineShard* es) { EXPECT_THAT(es->search_indices()->GetAliases(), IsEmpty()); });
  });
#endif

  // The name is free again and the keys that survived the load get indexed.
  ASSERT_EQ(create(), "OK");
#ifdef WITH_SEARCH
  ASSERT_EQ(Run({"FT.ALIASADD", "idx-alias", "idx"}), "OK");
#endif
  ASSERT_TRUE(
      WaitUntilCondition([&] { return IsIndexingDone("idx"); }, std::chrono::milliseconds(10000)));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "hello", "LIMIT", "0", "0"}),
              RespArray(ElementsAre(IntArg(CheckedInt({"dbsize"})))));
}

// Between its definition during a load and the rebuild after the load an index has no data
// structures yet. Queries must fail cleanly and FT.INFO must not call it indexed.
TEST_F(RdbTest, UnbuiltIndexAnswersWithoutCrash) {
  const string vec = StrCat(FloatToBytes(1.0f), FloatToBytes(2.0f));
  pp_->at(0)->Await([&] {
    service_->SwitchState(GlobalState::ACTIVE, GlobalState::LOADING);
    LoadSearchCommandFromAux(service_.get(),
                             "idx ON HASH PREFIX 1 doc: SCHEMA t TEXT g TAG v VECTOR HNSW 6 TYPE "
                             "FLOAT32 DIM 2 DISTANCE_METRIC L2",
                             "FT.CREATE", "index definition");
    service_->SwitchState(GlobalState::LOADING, GlobalState::ACTIVE);
  });

  const auto not_built = ErrArg("not built");
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "hello"}), not_built);
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "*=>[KNN 2 @v $vec]", "PARAMS", "2", "vec", vec}),
              not_built);
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@v:[VECTOR_RANGE 1 $vec]", "PARAMS", "2", "vec", vec}),
              not_built);
  EXPECT_THAT(Run({"FT.AGGREGATE", "idx", "*"}), not_built);
  EXPECT_THAT(Run({"FT.AGGREGATE", "idx", "*=>[KNN 2 @v $vec]", "PARAMS", "2", "vec", vec}),
              not_built);
  EXPECT_THAT(Run({"FT.AGGREGATE", "idx", "@v:[VECTOR_RANGE 1 $vec]", "PARAMS", "2", "vec", vec}),
              not_built);
  EXPECT_THAT(
      Run({"FT.HYBRID", "idx", "SEARCH", "hello", "VSIM", "@v", "$vec", "PARAMS", "2", "vec", vec}),
      not_built);
  EXPECT_THAT(Run({"FT.AGGREGATE", "idx", "*", "LOAD", "1", "idx.t", "LOAD_FROM", "idx", "AS", "j",
                   "1", "j.g=idx.g"}),
              not_built);
  EXPECT_THAT(Run({"FT.PROFILE", "idx", "SEARCH", "QUERY", "*=>[KNN 2 @v $vec]", "PARAMS", "2",
                   "vec", vec}),
              not_built);
  EXPECT_THAT(Run({"FT.PROFILE", "idx", "SEARCH", "QUERY", "@v:[VECTOR_RANGE 1 $vec]", "PARAMS",
                   "2", "vec", vec}),
              not_built);
  EXPECT_THAT(Run({"FT.PROFILE", "idx", "HYBRID", "QUERY", "SEARCH", "hello", "VSIM", "@v", "$vec",
                   "PARAMS", "2", "vec", vec}),
              not_built);
  EXPECT_THAT(Run({"FT.TAGVALS", "idx", "g"}), not_built);
  auto info = Run({"FT.INFO", "idx"}).GetVec();
  auto it = rng::find_if(info, [](const auto& e) { return e == "percent_indexed"; });
  ASSERT_NE(it, info.end());
  EXPECT_EQ(*++it, "0");

  // A failed replica sync keeps the definitions for its next, successful run.
  pp_->at(0)->Await([&] {
    service_->RequestLoadingState();
    RdbLoadContext{}.PerformPostLoad(service_.get(), true);
    service_->RemoveLoadingState();
  });
  EXPECT_THAT(Run({"ft._list"}), RespArray(ElementsAre("idx")));
  EXPECT_EQ(Run({"FT.DROPINDEX", "idx"}), "OK");
}

TEST_F(RdbTest, DflyLoadAppend) {
  // Create an RDB with (k1,1) value in it saved as `filename`
  EXPECT_EQ(Run({"set", "k1", "1"}), "OK");
  EXPECT_EQ(Run({"save", "df"}), "OK");
  string filename = service_->server_family().GetLastSaveInfo().file_name;

  // Without APPEND option - db should be flushed
  EXPECT_EQ(Run({"set", "k1", "TO-BE-FLUSHED"}), "OK");
  EXPECT_EQ(Run({"set", "k2", "TO-BE-FLUSHED"}), "OK");
  EXPECT_EQ(Run({"dfly", "load", filename}), "OK");
  EXPECT_THAT(Run({"dbsize"}), IntArg(1));
  EXPECT_EQ(Run({"get", "k1"}), "1");

  // With APPEND option - db shouldn't be flushed, but k1 should be overridden
  EXPECT_EQ(Run({"set", "k1", "TO-BE-OVERRIDDEN"}), "OK");
  EXPECT_EQ(Run({"set", "k2", "2"}), "OK");
  EXPECT_EQ(Run({"dfly", "load", filename, "append"}), "OK");
  EXPECT_THAT(Run({"dbsize"}), IntArg(2));
  EXPECT_EQ(Run({"get", "k1"}), "1");
  EXPECT_EQ(Run({"get", "k2"}), "2");
}

// Tests loading a huge set, where the set is loaded in multiple partial reads.
TEST_F(RdbTest, LoadHugeSet) {
  // Add 2 sets with 100k elements each (note must have more than kMaxBlobLen
  // elements to test partial reads).
  Run({"debug", "populate", "2", "test", "100", "rand", "type", "set", "elements", "100000"});
  ASSERT_EQ(100000, CheckedInt({"scard", "test:0"}));
  ASSERT_EQ(100000, CheckedInt({"scard", "test:1"}));

  RespExpr resp = Run({"save", "df"});
  ASSERT_EQ(resp, "OK");

  auto save_info = service_->server_family().GetLastSaveInfo();
  resp = Run({"dfly", "load", save_info.file_name});
  ASSERT_EQ(resp, "OK");

  ASSERT_EQ(100000, CheckedInt({"scard", "test:0"}));
  ASSERT_EQ(100000, CheckedInt({"scard", "test:1"}));
  auto metrics = GetMetrics();
  EXPECT_GT(metrics.db_stats[0].obj_memory_usage, 24'000'000u);
}

// Tests loading a huge hmap, where the map is loaded in multiple partial
// reads.
TEST_F(RdbTest, LoadHugeHMap) {
  // Add 2 sets with 100k elements each (note must have more than kMaxBlobLen
  // elements to test partial reads).
  Run({"debug", "populate", "2", "test", "100", "rand", "type", "hash", "elements", "100000"});
  ASSERT_EQ(100000, CheckedInt({"hlen", "test:0"}));
  ASSERT_EQ(100000, CheckedInt({"hlen", "test:1"}));

  RespExpr resp = Run({"save", "df"});
  ASSERT_EQ(resp, "OK");

  auto save_info = service_->server_family().GetLastSaveInfo();
  resp = Run({"dfly", "load", save_info.file_name});
  ASSERT_EQ(resp, "OK");

  ASSERT_EQ(100000, CheckedInt({"hlen", "test:0"}));
  ASSERT_EQ(100000, CheckedInt({"hlen", "test:1"}));
  auto metrics = GetMetrics();
  EXPECT_GT(metrics.db_stats[0].obj_memory_usage, 29'000'000u);
}

// Tests loading a huge zset, where the zset is loaded in multiple partial
// reads.
TEST_F(RdbTest, LoadHugeZSet) {
  // Add 2 sets with 100k elements each (note must have more than kMaxBlobLen
  // elements to test partial reads).
  Run({"debug", "populate", "2", "test", "100", "rand", "type", "zset", "elements", "100000"});
  ASSERT_EQ(100000, CheckedInt({"zcard", "test:0"}));
  ASSERT_EQ(100000, CheckedInt({"zcard", "test:1"}));

  RespExpr resp = Run({"save", "df"});
  ASSERT_EQ(resp, "OK");

  auto save_info = service_->server_family().GetLastSaveInfo();
  resp = Run({"dfly", "load", save_info.file_name});
  ASSERT_EQ(resp, "OK");

  ASSERT_EQ(100000, CheckedInt({"zcard", "test:0"}));
  ASSERT_EQ(100000, CheckedInt({"zcard", "test:1"}));
  auto metrics = GetMetrics();
  EXPECT_GT(metrics.db_stats[0].obj_memory_usage, 26'000'000u);
}

// Tests loading a huge list, where the list is loaded in multiple partial
// reads.
TEST_F(RdbTest, LoadHugeList) {
  // Add 2 lists with 100k elements each (note must have more than 512*8Kb
  // elements to test partial reads).
  Run({"debug", "populate", "2", "test", "100", "rand", "type", "list", "elements", "100000"});
  ASSERT_EQ(100000, CheckedInt({"llen", "test:0"}));
  ASSERT_EQ(100000, CheckedInt({"llen", "test:1"}));

  RespExpr resp = Run({"save", "df"});
  ASSERT_EQ(resp, "OK");

  auto save_info = service_->server_family().GetLastSaveInfo();
  resp = Run({"dfly", "load", save_info.file_name});
  ASSERT_EQ(resp, "OK");

  ASSERT_EQ(100000, CheckedInt({"llen", "test:0"}));
  ASSERT_EQ(100000, CheckedInt({"llen", "test:1"}));
  auto metrics = GetMetrics();
  EXPECT_GT(metrics.db_stats[0].obj_memory_usage, 20'000'000u);
}

TEST_F(RdbTest, ReloadKeepsConsumerGroupEntriesRead) {
  Run({"xadd", "x", "1-0", "f", "v"});
  Run({"xadd", "x", "2-0", "f", "v"});
  Run({"xadd", "x", "3-0", "f", "v"});
  Run({"xgroup", "create", "x", "g", "0"});
  Run({"xreadgroup", "group", "g", "c", "count", "2", "streams", "x", ">"});
  auto expected =
      ElementsAre("name", "g", "consumers", IntArg(1), "pending", IntArg(2), "last-delivered-id",
                  "2-0", "entries-read", IntArg(2), "lag", IntArg(1));
  EXPECT_THAT(Run({"xinfo", "groups", "x"}).GetVec()[0].GetVec(), expected);

  ASSERT_EQ(Run({"debug", "reload"}), "OK");
  // A mid-stream group's entries-read cannot be estimated; it must survive the reload verbatim.
  EXPECT_THAT(Run({"xinfo", "groups", "x"}).GetVec()[0].GetVec(), expected);
}

// An RDB image with a zero-member set 'e' followed by string 'f'. The empty key must be skipped
// without aborting the load.
TEST_F(RdbTest, LoadSkipsEmptyKey) {
  uint8_t rdb[] = {0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfe,
                   0x00, 0x02, 0x01, 0x65, 0x00, 0x00, 0x01, 0x66, 0x01, 0x76,
                   0xff, 0xc9, 0xbd, 0xe3, 0xb2, 0xec, 0x3b, 0x7a, 0xb5};
  auto ec = pp_->at(0)->Await([&] {
    io::BytesSource src(string_view(reinterpret_cast<const char*>(rdb), sizeof(rdb)));
    RdbLoadContext load_context;
    RdbLoader loader(service_.get(), &load_context);
    return loader.Load(&src);
  });
  ASSERT_FALSE(ec) << ec.message();
  EXPECT_EQ(Run({"get", "f"}), "v");
  EXPECT_THAT(Run({"exists", "e"}), IntArg(0));
}

// Header-only intset 'i' (int16 encoding, 0 members), as saved by older versions, followed by
// string 'f'. The empty intset must be skipped without aborting the load.
TEST_F(RdbTest, LoadSkipsEmptyIntset) {
  uint8_t rdb[] = {0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfe, 0x00, 0x0b, 0x01,
                   0x69, 0x08, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x66,
                   0x01, 0x76, 0xff, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
  auto ec = LoadRdbBytes(rdb, sizeof(rdb));
  ASSERT_FALSE(ec) << ec.message();
  EXPECT_EQ(Run("get f"), "v");
  EXPECT_THAT(Run("exists i"), IntArg(0));
}

// Odd hash listpack (f1, v1, f2) on the file-load path must fail the load, else HGETALL
// NULL-derefs the unpaired value.
TEST_F(RdbTest, LoadRejectsOddHashListpack) {
  uint8_t rdb[] = {0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfe, 0x00, 0x10,
                   0x03, 0x70, 0x77, 0x6e, 0x13, 0x13, 0x00, 0x00, 0x00, 0x03, 0x00, 0x82,
                   0x66, 0x31, 0x03, 0x82, 0x76, 0x31, 0x03, 0x82, 0x66, 0x32, 0x03, 0xff,
                   0xff, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
  EXPECT_TRUE(LoadRdbBytes(rdb, sizeof(rdb)));
  EXPECT_THAT(Run({"exists", "pwn"}), IntArg(0));
  Run({"hgetall", "pwn"});  // must not crash
}

// Odd zset listpack (m1, 1, m2): a member without a score NULL-derefs on ZRANK.
TEST_F(RdbTest, LoadRejectsOddZsetListpack) {
  uint8_t rdb[] = {0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfe, 0x00,
                   0x11, 0x03, 0x70, 0x77, 0x6e, 0x12, 0x12, 0x00, 0x00, 0x00, 0x03,
                   0x00, 0x82, 0x6d, 0x31, 0x03, 0x81, 0x31, 0x02, 0x82, 0x6d, 0x32,
                   0x03, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
  EXPECT_TRUE(LoadRdbBytes(rdb, sizeof(rdb)));
  EXPECT_THAT(Run({"exists", "pwn"}), IntArg(0));
  Run({"zrank", "pwn", "zzz"});  // must not crash
}

// Header count (2) disagreeing with the body (3 entries) passes shallow validation; the deep
// check must reject it.
TEST_F(RdbTest, LoadRejectsMismatchedHashListpack) {
  uint8_t rdb[] = {0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfe, 0x00, 0x10,
                   0x03, 0x70, 0x77, 0x6e, 0x13, 0x13, 0x00, 0x00, 0x00, 0x02, 0x00, 0x82,
                   0x66, 0x31, 0x03, 0x82, 0x76, 0x31, 0x03, 0x82, 0x66, 0x32, 0x03, 0xff,
                   0xff, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
  EXPECT_TRUE(LoadRdbBytes(rdb, sizeof(rdb)));
  EXPECT_THAT(Run({"exists", "pwn"}), IntArg(0));
  Run({"hgetall", "pwn"});  // must not crash
}

// The unknown-count sentinel (numele == 0xffff) is odd, but a valid even body must still load.
TEST_F(RdbTest, LoadAcceptsSentinelHashListpack) {
  uint8_t rdb[] = {0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfe, 0x00,
                   0x10, 0x03, 0x70, 0x77, 0x6e, 0x0f, 0x0f, 0x00, 0x00, 0x00, 0xff,
                   0xff, 0x82, 0x66, 0x31, 0x03, 0x82, 0x76, 0x31, 0x03, 0xff, 0xff,
                   0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
  EXPECT_FALSE(LoadRdbBytes(rdb, sizeof(rdb)));
  EXPECT_THAT(Run({"hgetall", "pwn"}).GetVec(), UnorderedElementsAre("f1", "v1"));
}

// The sentinel is not a bypass: an odd body (3 entries) under numele == 0xffff is still rejected.
TEST_F(RdbTest, LoadRejectsSentinelOddHashListpack) {
  uint8_t rdb[] = {0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfe, 0x00, 0x10,
                   0x03, 0x70, 0x77, 0x6e, 0x13, 0x13, 0x00, 0x00, 0x00, 0xff, 0xff, 0x82,
                   0x66, 0x31, 0x03, 0x82, 0x76, 0x31, 0x03, 0x82, 0x66, 0x32, 0x03, 0xff,
                   0xff, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
  EXPECT_TRUE(LoadRdbBytes(rdb, sizeof(rdb)));
  EXPECT_THAT(Run({"exists", "pwn"}), IntArg(0));
  Run({"hgetall", "pwn"});  // must not crash
}

// The zset load path has its own validator; header count (2) disagreeing with the body (3
// entries: m1, 1, m2) must be rejected by the deep check.
TEST_F(RdbTest, LoadRejectsMismatchedZsetListpack) {
  uint8_t rdb[] = {0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfe, 0x00,
                   0x11, 0x03, 0x70, 0x77, 0x6e, 0x12, 0x12, 0x00, 0x00, 0x00, 0x02,
                   0x00, 0x82, 0x6d, 0x31, 0x03, 0x81, 0x31, 0x02, 0x82, 0x6d, 0x32,
                   0x03, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
  EXPECT_TRUE(LoadRdbBytes(rdb, sizeof(rdb)));
  EXPECT_THAT(Run({"exists", "pwn"}), IntArg(0));
  Run({"zrank", "pwn", "zzz"});  // must not crash
}

// A valid even-paired zset {m1:1} under the 0xffff sentinel must load intact.
TEST_F(RdbTest, LoadAcceptsSentinelZsetListpack) {
  uint8_t rdb[] = {0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfe,
                   0x00, 0x11, 0x03, 0x70, 0x77, 0x6e, 0x0e, 0x0e, 0x00, 0x00,
                   0x00, 0xff, 0xff, 0x82, 0x6d, 0x31, 0x03, 0x81, 0x31, 0x02,
                   0xff, 0xff, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
  EXPECT_FALSE(LoadRdbBytes(rdb, sizeof(rdb)));
  EXPECT_EQ(Run({"zscore", "pwn", "m1"}), "1");
}

// The sentinel is not a zset bypass: an odd body (m1, 1, m2) under numele == 0xffff is rejected.
TEST_F(RdbTest, LoadRejectsSentinelOddZsetListpack) {
  uint8_t rdb[] = {0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfe, 0x00,
                   0x11, 0x03, 0x70, 0x77, 0x6e, 0x12, 0x12, 0x00, 0x00, 0x00, 0xff,
                   0xff, 0x82, 0x6d, 0x31, 0x03, 0x81, 0x31, 0x02, 0x82, 0x6d, 0x32,
                   0x03, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
  EXPECT_TRUE(LoadRdbBytes(rdb, sizeof(rdb)));
  EXPECT_THAT(Run({"exists", "pwn"}), IntArg(0));
  Run({"zrank", "pwn", "zzz"});  // must not crash
}

// With RDB-format snapshots the recorded last-save path must keep its .rdb extension, otherwise
// DEBUG RELOAD flushes the dataset and then fails to load it back.
TEST_F(RdbTest, DebugReloadRdbFormat) {
  absl::FlagSaver fs;
  ShutdownService();  // clears dbfilename; set it afterwards, as InitWithDbFilename does
  absl::SetFlag(&FLAGS_df_snapshot_format, false);
  absl::SetFlag(&FLAGS_dbfilename, absl::StrCat("rdbtestdump_", getpid(), ".rdb"));
  ResetService();

  Run({"set", "k1", "v1"});
  EXPECT_EQ(Run({"debug", "reload"}), "OK");
  EXPECT_THAT(service_->server_family().GetLastSaveInfo().file_name, EndsWith(".rdb"));
  EXPECT_EQ(Run({"get", "k1"}), "v1");
}

TEST_F(RdbTest, DebugReloadNoSnapshotKeepsData) {
  // Nothing was ever saved; RELOAD NOSAVE must fail without flushing the dataset.
  Run({"set", "k1", "v1"});
  EXPECT_THAT(Run({"debug", "reload", "nosave"}), ErrArg("no snapshot"));
  EXPECT_EQ(Run({"get", "k1"}), "v1");
}

TEST_F(RdbTest, DebugReloadMissingSnapshotKeepsData) {
  Run({"set", "k1", "v1"});
  EXPECT_EQ(Run({"debug", "reload"}), "OK");
  CleanupSnapshots();  // the snapshot disappears out from under the server
  EXPECT_THAT(Run({"debug", "reload", "nosave"}), ErrArg("not found"));
  EXPECT_EQ(Run({"get", "k1"}), "v1");
}

TEST_F(RdbTest, DebugReloadOnReplicaKeepsData) {
  Run({"set", "k1", "v1"});
  EXPECT_EQ(Run({"debug", "reload"}), "OK");
  pp_->AwaitFiberOnAll([](auto*) { ServerState::tlocal()->is_master = false; });
  EXPECT_THAT(Run({"debug", "reload", "nosave"}), ErrArg("replica"));
  EXPECT_EQ(Run({"get", "k1"}), "v1");
  pp_->AwaitFiberOnAll([](auto*) { ServerState::tlocal()->is_master = true; });
}

TEST_F(RdbTest, DebugReloadSnapshotDirectoryKeepsData) {
  // Single-file .rdb: a directory shadowing the path passes fs::canonical, so it must be
  // rejected as a non-regular file before the flush.
  absl::FlagSaver fs;
  ShutdownService();  // clears dbfilename; set it afterwards, as InitWithDbFilename does
  absl::SetFlag(&FLAGS_df_snapshot_format, false);
  absl::SetFlag(&FLAGS_dbfilename, absl::StrCat("rdbtestdump_", getpid(), ".rdb"));
  ResetService();

  Run({"set", "k1", "v1"});
  EXPECT_EQ(Run({"debug", "reload"}), "OK");
  std::string path = service_->server_family().GetLastSaveInfo().file_name;
  ASSERT_THAT(path, EndsWith(".rdb"));
  CleanupSnapshots();
  std::filesystem::create_directory(path);  // a directory now shadows the snapshot path
  EXPECT_THAT(Run({"debug", "reload", "nosave"}), ErrArg("directory"));
  EXPECT_EQ(Run({"get", "k1"}), "v1");
  std::filesystem::remove(path);
}

// Tests loading a huge stream, where the stream is loaded in multiple partial
// reads.
TEST_F(RdbTest, LoadHugeStream) {
  TEST_current_time_ms = 1000;

  // Add a huge stream (test:0) with 2000 entries, and 4 1k elements per entry
  // (note must be more than 512*4kb elements to test partial reads).
  // We add 2000 entries to the stream to ensure that the stream, because populate stream
  // adds only a single entry at a time, with multiple elements in it.

  Run({"debug", "populate", "1", "test", "2000", "rand", "type", "stream", "elements", "8000"});

  ASSERT_EQ(2000, CheckedInt({"xlen", "test:0"}));
  Run({"XGROUP", "CREATE", "test:0", "grp1", "0"});
  Run({"XGROUP", "CREATE", "test:0", "grp2", "0"});
  Run({"XREADGROUP", "GROUP", "grp1", "Alice", "COUNT", "1", "STREAMS", "test:0", ">"});
  Run({"XREADGROUP", "GROUP", "grp2", "Alice", "COUNT", "1", "STREAMS", "test:0", ">"});

  auto resp = Run({"xinfo", "stream", "test:0"});

  EXPECT_THAT(
      resp, RespElementsAre("length", 2000, "radix-tree-keys", 2000, "radix-tree-nodes", 2010,
                            "last-generated-id", "1000-1999", "max-deleted-entry-id", "0-0",
                            "entries-added", 2000, "recorded-first-entry-id", "1000-0", "groups", 2,
                            "first-entry", ArrLen(2), "last-entry", ArrLen(2)));

  resp = Run({"save", "df"});
  ASSERT_EQ(resp, "OK");

  auto save_info = service_->server_family().GetLastSaveInfo();
  resp = Run({"dfly", "load", save_info.file_name});
  ASSERT_EQ(resp, "OK");

  ASSERT_EQ(2000, CheckedInt({"xlen", "test:0"}));
  resp = Run({"xinfo", "stream", "test:0"});
  EXPECT_THAT(
      resp, RespElementsAre("length", 2000, "radix-tree-keys", 2000, "radix-tree-nodes", 2010,
                            "last-generated-id", "1000-1999", "max-deleted-entry-id", "0-0",
                            "entries-added", 2000, "recorded-first-entry-id", "1000-0", "groups", 2,
                            "first-entry", ArrLen(2), "last-entry", ArrLen(2)));
  resp = Run({"xinfo", "groups", "test:0"});
  EXPECT_THAT(resp, RespElementsAre(RespElementsAre("name", "grp1", "consumers", 1, "pending", 1,
                                                    "last-delivered-id", "1000-0", "entries-read",
                                                    1, "lag", 1999),
                                    _));

  const auto sid = Shard("test:0", shard_set->size());
  pp_->at(sid)->Await([&] {
    const DbContext ctx{&namespaces->GetDefaultNamespace(), 0, GetCurrentTimeMs()};
    auto it = ctx.GetDbSlice(sid).FindReadOnly(ctx, "test:0", OBJ_STREAM);
    ASSERT_TRUE(it.ok());

    const PrimeValue& pv = it.value()->second;
    // compare slow and fast usage (recorded vs walked size)
    const size_t measured = pv.MallocUsed(true);
    EXPECT_NEAR(pv.MallocUsed(), measured, measured * 0.05);
  });
}

TEST_F(RdbTest, LoadStream2) {
  auto ec = LoadRdb("RDB_TYPE_STREAM_LISTPACKS_2.rdb");
  ASSERT_FALSE(ec) << ec.message();
  auto res = Run({"XINFO", "STREAM", "mystream"});
  ASSERT_THAT(res.GetVec(),
              ElementsAre("length", 2, "radix-tree-keys", 1, "radix-tree-nodes", 2,
                          "last-generated-id", "1732613360686-0", "max-deleted-entry-id", "0-0",
                          "entries-added", 2, "recorded-first-entry-id", "1732613352350-0",
                          "groups", 1, "first-entry", RespElementsAre("1732613352350-0", _),
                          "last-entry", RespElementsAre("1732613360686-0", _)));
}

TEST_F(RdbTest, LoadStream3) {
  auto ec = LoadRdb("RDB_TYPE_STREAM_LISTPACKS_3.rdb");
  ASSERT_FALSE(ec) << ec.message();
  auto res = Run({"XINFO", "STREAM", "mystream"});
  ASSERT_THAT(
      res.GetVec(),
      ElementsAre("length", 2, "radix-tree-keys", 1, "radix-tree-nodes", 2, "last-generated-id",
                  "1732614679549-0", "max-deleted-entry-id", "0-0", "entries-added", 2,
                  "recorded-first-entry-id", "1732614676541-0", "groups", 1, "first-entry",
                  ArgType(RespExpr::ARRAY), "last-entry", ArgType(RespExpr::ARRAY)));
}

TEST_F(RdbTest, SnapshotTooBig) {
  // Run({"debug", "populate", "10000", "foo", "1000"});
  //  usleep(5000);  // let the stats to sync
  max_memory_limit = 100000;
  used_mem_current = 1000000;
  auto resp = Run({"debug", "reload"});
  ASSERT_THAT(resp, ErrArg("Out of memory"));
}

TEST_F(RdbTest, HugeKeyIssue4497) {
  absl::FlagSaver fs;
  SetTestFlag("cache_mode", "true");
  ResetService();

  EXPECT_EQ(Run({"flushall"}), "OK");
  EXPECT_EQ(Run({"debug", "populate", "1", "k", "1000", "rand", "type", "set", "elements", "5000"}),
            "OK");
  EXPECT_EQ(Run({"save", "rdb", "hugekey.rdb"}), "OK");
  EXPECT_EQ(Run({"dfly", "load", "hugekey.rdb"}), "OK");
  EXPECT_EQ(Run({"flushall"}), "OK");
}

TEST_F(RdbTest, HugeKeyIssue4554) {
  absl::FlagSaver fs;
  SetTestFlag("cache_mode", "true");
  // We need to stress one flow/shard such that the others finish early. Lock on hashtags allows
  // that.
  SetTestFlag("lock_on_hashtags", "true");
  ResetService();

  EXPECT_EQ(
      Run({"debug", "populate", "20", "{tmp}", "20", "rand", "type", "set", "elements", "10000"}),
      "OK");
  EXPECT_EQ(Run({"save", "df", "hugekey"}), "OK");
  EXPECT_EQ(Run({"dfly", "load", "hugekey-summary.dfs"}), "OK");
  EXPECT_EQ(Run({"flushall"}), "OK");
}

// ignore_expiry.rdb contains 2 keys which are expired keys
// this test case verifies wheather rdb_ignore_expiry flag is working as expected.
TEST_F(RdbTest, RDBIgnoreExpiryFlag) {
  absl::FlagSaver fs;

  SetTestFlag("rdb_ignore_expiry", "true");
  auto ec = LoadRdb("ignore_expiry.rdb");

  ASSERT_FALSE(ec) << ec.message();

  auto resp = Run({"scan", "0"});

  ASSERT_THAT(resp, ArrLen(2));

  EXPECT_THAT(StrArray(resp.GetVec()[1]), UnorderedElementsAre("test", "test2"));

  EXPECT_THAT(Run({"get", "test"}), "expkey");
  EXPECT_THAT(Run({"get", "test2"}), "expkey");

  int ttl = CheckedInt({"ttl", "test"});  // should ignore expiry for key
  EXPECT_EQ(ttl, -1);

  int ttl2 = CheckedInt({"ttl", "test2"});  // should ignore expiry for key
  EXPECT_EQ(ttl2, -1);
}

TEST_F(RdbTest, CmsSerialization) {
  Run("cms.initbydim cms 1000 5");
  Run("cms.incrby cms foo 5 bar 3 baz 9");

  auto resp = Run("cms.query cms foo bar baz");
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(5), IntArg(3), IntArg(9))));

  Run("save df cms");
  Run("flushall");
  EXPECT_EQ(Run("dfly load cms-summary.dfs"), "OK");

  resp = Run("cms.query cms foo bar baz");
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(5), IntArg(3), IntArg(9))));
}

// Tests basic TOPK save/load: verifies that top-k heap items are correctly serialized
// and restored, maintaining their frequency-based ordering.
// Uses TOPK.INCRBY with large increments to ensure deterministic counts despite
// the stochastic HeavyKeeper decay (decay^count ≈ 0 for large counts).
TEST_F(RdbTest, TopkSerializationBasic) {
  Run({"TOPK.RESERVE", "topk_small", "3", "50", "7", "0.9"});
  Run({"TOPK.INCRBY", "topk_small", "foo", "300", "bar", "200", "baz", "400"});

  auto resp = Run({"TOPK.LIST", "topk_small"});
  EXPECT_THAT(resp, RespArray(ElementsAre("baz", "foo", "bar")));

  Run({"debug", "reload"});

  resp = Run({"TOPK.LIST", "topk_small"});
  EXPECT_THAT(resp, RespArray(ElementsAre("baz", "foo", "bar")));
}

// Tests that the Count-Min Sketch counter array is correctly serialized:
// verifies that existing counters suppress colliding items correctly after load.
TEST_F(RdbTest, TopkSerializationCounterArrayIntegrity) {
  Run({"TOPK.RESERVE", "topk_counters", "5", "100", "5", "0.9"});
  Run({"TOPK.INCRBY", "topk_counters", "alpha", "300", "beta", "200"});

  Run({"debug", "reload"});

  // Verify counts are preserved via TOPK.COUNT, which reads the counter array directly.
  // If counters weren't restored, these would return 0 (or wrong values).
  // TOPK.COUNT returns an array with one element per queried item.
  auto counts = Run({"TOPK.COUNT", "topk_counters", "alpha", "beta"});
  ASSERT_THAT(counts, ArrLen(2));
  int64_t alpha_count = counts.GetVec()[0].GetInt().value_or(0);
  int64_t beta_count = counts.GetVec()[1].GetInt().value_or(0);
  EXPECT_GE(alpha_count, 1);
  EXPECT_GE(beta_count, 1);
  EXPECT_GT(alpha_count, beta_count);

  // Also verify items are still in the heap (heap restoration).
  EXPECT_THAT(Run({"TOPK.QUERY", "topk_counters", "alpha", "beta"}),
              RespArray(ElementsAre(IntArg(1), IntArg(1))));

  auto resp = Run({"TOPK.LIST", "topk_counters"});
  EXPECT_THAT(resp, RespArray(ElementsAre("alpha", "beta")));
}

// Tests that K parameter (max heap size) is preserved after serialization:
// verifies list size stays at K=3 and eviction works correctly after load.
TEST_F(RdbTest, TopkSerializationParametersPreserved) {
  Run({"TOPK.RESERVE", "topk_params", "3", "64", "4", "0.95"});
  Run({"TOPK.INCRBY", "topk_params", "a", "100", "b", "200", "c", "300"});

  Run({"debug", "reload"});

  auto before = Run({"TOPK.LIST", "topk_params"});
  ASSERT_THAT(before, ArrLen(3));  // K=3 must be enforced

  // Add a new item heavily. It should evict the lowest item, maintaining K=3.
  Run({"TOPK.INCRBY", "topk_params", "z", "1000"});

  auto after = Run({"TOPK.LIST", "topk_params"});
  ASSERT_THAT(after, ArrLen(3));
  EXPECT_EQ(after.GetVec().front(), "z");  // 'z' should be the new king
}

// Tests serialization of heap-allocated strings (bypass SSO) to verify correct
// memory handling for string pointers in the min-heap.
TEST_F(RdbTest, TopkSerializationExtensive) {
  Run({"TOPK.RESERVE", "topk_large", "10", "128", "5", "0.9"});

  // Bypass SSO (Small String Optimization) to test memory pointers
  std::string long_str1(50, 'A');
  std::string long_str2(60, 'B');
  std::string long_str3(70, 'C');

  // Use INCRBY with large values to ensure deterministic counts
  Run({"TOPK.INCRBY", "topk_large", long_str1, "500"});
  Run({"TOPK.INCRBY", "topk_large", long_str2, "300"});
  Run({"TOPK.INCRBY", "topk_large", long_str3, "700"});

  Run({"debug", "reload"});

  auto resp = Run({"TOPK.LIST", "topk_large"});
  EXPECT_THAT(resp, RespArray(ElementsAre(long_str3, long_str1, long_str2)));
}

// Tests that empty TOPK (zero items in heap) can be saved and loaded correctly:
// validates TagAllowsEmptyValue() and ensures structure remains functional after load.
TEST_F(RdbTest, TopkSerializationEmptyEdgeCase) {
  Run({"TOPK.RESERVE", "topk_empty", "5", "50", "3", "0.9"});

  Run({"debug", "reload"});

  auto resp = Run({"TOPK.LIST", "topk_empty"});
  EXPECT_THAT(resp, ArrLen(0));

  // After loading an empty TOPK, adding items must work correctly.
  Run({"TOPK.INCRBY", "topk_empty", "new_item", "100"});
  resp = Run({"TOPK.LIST", "topk_empty"});
  EXPECT_THAT(resp, RespElementsAre("new_item"));
}

// Tests that the decay parameter (double) is correctly serialized using SaveBinaryDouble/
// FetchBinaryDouble: critical test for the strict aliasing fix (no reinterpret_cast).
TEST_F(RdbTest, TopkSerializationDecayParameter) {
  // Create TOPK with extreme decay values to ensure the double serialization works
  Run({"TOPK.RESERVE", "topk_decay_low", "5", "50", "3", "0.1"});     // Very aggressive decay
  Run({"TOPK.RESERVE", "topk_decay_high", "5", "50", "3", "0.999"});  // Minimal decay

  // Use INCRBY with large values to ensure deterministic counts
  Run({"TOPK.INCRBY", "topk_decay_low", "item1", "500", "item2", "300"});
  Run({"TOPK.INCRBY", "topk_decay_high", "item3", "500", "item4", "300"});

  Run({"debug", "reload"});

  // Verify both TOPKs loaded successfully and maintain their items
  auto resp1 = Run({"TOPK.LIST", "topk_decay_low"});
  EXPECT_THAT(resp1, RespArray(ElementsAre("item1", "item2")));

  auto resp2 = Run({"TOPK.LIST", "topk_decay_high"});
  EXPECT_THAT(resp2, RespArray(ElementsAre("item3", "item4")));
}

void AssertTaggedData(std::string_view blob, std::string_view expected, uint32_t expected_id = 1) {
  using namespace absl::little_endian;

  ASSERT_EQ(blob.size(), MemBufController::kHeaderSize + expected.size());
  EXPECT_EQ(static_cast<uint8_t>(blob[0]), RDB_OPCODE_TAGGED_CHUNK);

  auto id = Load32(reinterpret_cast<const uint8_t*>(blob.data()) + 1);
  auto len = Load32(reinterpret_cast<const uint8_t*>(blob.data()) + 5);

  EXPECT_EQ(id, expected_id);
  EXPECT_EQ(len, expected.size());
  EXPECT_EQ(blob.substr(MemBufController::kHeaderSize), expected);
}

class MemBufControllerTest : public Test {
 protected:
  MemBufController controller_;

  bool HasSplitEntries() const {
    return !controller_.split_entries_.empty();
  }

  std::string Flush() {
    const auto blob = controller_.BuildBlob();
    EXPECT_EQ(controller_.FlushableSize(), 0);
    return blob;
  }

  void Write(std::string_view s) {
    controller_.Buffer()->WriteAndCommit(s.data(), s.size());
  }

  void AssertDefaultState() {
    EXPECT_EQ(controller_.active_id_, 0u);
    EXPECT_EQ(controller_.Buffer(), &controller_.buffer_);
  }

  void MarkMidFlush() {
    controller_.MarkEntrySplit();
    EXPECT_TRUE(controller_.split_entries_.contains(controller_.active_id_));
  }

  MemBufController::EntryId SplitAndSuspend(std::string_view payload, uint32_t expected_id) {
    controller_.StartEntry();
    EXPECT_EQ(controller_.active_id_, expected_id);
    Write(payload);
    MarkMidFlush();
    AssertTaggedData(Flush(), payload, expected_id);

    const auto saved_id = controller_.SaveStateBeforeConsume();
    EXPECT_EQ(saved_id, expected_id);
    AssertDefaultState();
    EXPECT_EQ(controller_.FlushableSize(), 0);
    return saved_id;
  }

  void Restore(MemBufController::EntryId id) {
    controller_.RestoreStateAfterConsume(id);
    EXPECT_EQ(controller_.active_id_, id);
  }

  void WriteEntry(std::string_view data, bool save_successful = true) {
    controller_.StartEntry();
    Write(data);
    controller_.FinishEntry(save_successful);
  }
};

TEST_F(MemBufControllerTest, TaggedData) {
  controller_.SetTagEntries(true);

  constexpr std::string_view data = "a_a_a_";
  const auto saved_id = SplitAndSuspend(data, 1);
  EXPECT_TRUE(HasSplitEntries());

  // Interleaved bytes stay outside the tag. The unbuffered tail belongs inside it.
  Write("prefix");
  Restore(saved_id);
  Write("header");
  const auto chunk = controller_.BuildBlob("payload");
  ASSERT_EQ(chunk.substr(0, 6), "prefix");
  AssertTaggedData(chunk.substr(6), "headerpayload");
  ASSERT_EQ(controller_.FlushableSize(), 0);

  const auto resumed_id = controller_.SaveStateBeforeConsume();
  Write("a");
  Restore(resumed_id);
  ASSERT_EQ(controller_.FlushableSize(), 1);

  Write("b");
  ASSERT_EQ(controller_.FlushableSize(), 2);
  controller_.FinishEntry(true);
  EXPECT_FALSE(HasSplitEntries());

  const std::string blob = Flush();

  ASSERT_EQ(blob.size(), MemBufController::kHeaderSize + 2);
  ASSERT_EQ(blob[0], 'a');
  AssertTaggedData(blob.substr(1), "b");
}

TEST_F(MemBufControllerTest, NestedInterleaving) {
  controller_.SetTagEntries(true);

  const auto saved_id_a = SplitAndSuspend("aaa", 1);
  const auto saved_id_b = SplitAndSuspend("bbb", 2);

  controller_.StartEntry();
  Write("ccc");
  controller_.FinishEntry(true);
  AssertDefaultState();

  EXPECT_EQ(controller_.FlushableSize(), 3);

  EXPECT_EQ(Flush(), "ccc");

  Restore(saved_id_b);
  Write("x");
  controller_.FinishEntry(true);

  AssertTaggedData(Flush(), "x", 2);

  Restore(saved_id_a);
  Write("y");
  controller_.FinishEntry(true);
  EXPECT_FALSE(HasSplitEntries());

  AssertTaggedData(Flush(), "y");
}

TEST_F(MemBufControllerTest, BuildBlobEdgeCases) {
  controller_.SetTagEntries(true);

  Write("p");
  controller_.StartEntry();
  Write("x");
  MarkMidFlush();

  const std::string blob = Flush();
  ASSERT_FALSE(blob.empty());
  EXPECT_EQ(blob[0], 'p');
  AssertTaggedData(blob.substr(1), "x");

  controller_.FinishEntry(true);
  AssertDefaultState();
}

TEST_F(MemBufControllerTest, UnsplitEntry) {
  controller_.SetTagEntries(true);

  controller_.StartEntry();
  Write("hello");
  controller_.FinishEntry(true);
  AssertDefaultState();

  EXPECT_EQ(controller_.FlushableSize(), 5);
  EXPECT_EQ(Flush(), "hello");
}

TEST_F(MemBufControllerTest, TaggingDisabled) {
  controller_.StartEntry();
  Write("abc");
  MarkMidFlush();

  EXPECT_EQ(Flush(), "abc");

  const auto saved_id = controller_.SaveStateBeforeConsume();
  Restore(saved_id);

  Write("def");
  controller_.FinishEntry(true);

  EXPECT_EQ(Flush(), "def");
}

TEST_F(MemBufControllerTest, RollbackPartialEntry) {
  for (const auto state : {true, false}) {
    controller_.SetTagEntries(state);

    WriteEntry("hello", true);
    WriteEntry("world", false);

    EXPECT_EQ(Flush(), "hello");

    // empty buffer case
    WriteEntry("a", false);

    EXPECT_EQ(controller_.FlushableSize(), 0);
    EXPECT_EQ(Flush(), "");

    // next write works as expected ie no state corruption
    WriteEntry("abc", true);
    EXPECT_EQ(Flush(), "abc");
  }
}

TEST_F(MemBufControllerTest, RollbackPartialEntrySplit) {
  controller_.SetTagEntries(true);
  auto entry = SplitAndSuspend("abc", 1);
  EXPECT_TRUE(HasSplitEntries());
  Restore(entry);
  Write("bbb");

  controller_.FinishEntry(false);
  EXPECT_FALSE(HasSplitEntries());
  EXPECT_EQ(controller_.FlushableSize(), 0);
  EXPECT_EQ(Flush(), "");
}

TEST_F(MemBufControllerTest, RollbackOnSuspendedEntry) {
  controller_.SetTagEntries(true);

  const auto id_a = SplitAndSuspend("aaa", 1);

  // a failed entry written
  WriteEntry("bbb", false);

  // controller still has aaa in map
  EXPECT_TRUE(HasSplitEntries());

  Restore(id_a);
  Write("a_tail");
  controller_.FinishEntry(true);

  AssertTaggedData(Flush(), "a_tail", 1);
  EXPECT_FALSE(HasSplitEntries());
}

namespace {

// Wraps string in rdb version, eof, checksum, etc so it can be fed to a loader
std::string WrapInRdb(std::string_view body) {
  std::string out = absl::StrFormat("REDIS%04d", RDB_SER_VERSION);
  out.append(body);
  out.push_back(static_cast<char>(RDB_OPCODE_EOF));
  constexpr uint8_t checksum[8] = {};
  out.append(reinterpret_cast<const char*>(checksum), sizeof(checksum));
  return out;
}

std::error_code LoadRdbData(Service* service, const std::string& rdb,
                            std::optional<uint64_t> journal_offset = std::nullopt) {
  io::BytesSource src{io::Buffer(rdb)};
  RdbLoadContext load_context;
  RdbLoader loader(service, &load_context);
  auto ec = loader.Load(&src);
  EXPECT_EQ(loader.journal_offset(), journal_offset);
  return ec;
}

void AppendLen(std::string* out, uint64_t len) {
  uint8_t buf[9];
  const auto sz = WritePackedUInt(len, {buf, sizeof(buf)});
  out->append(reinterpret_cast<const char*>(buf), sz);
}

void AppendString(std::string* out, std::string_view s) {
  AppendLen(out, s.size());
  out->append(s);
}

void AddKV(std::string* out, std::string_view key, std::string_view val) {
  AppendString(out, key);
  AppendString(out, val);
}

void AppendDbHeader(std::string* body) {
  body->push_back(static_cast<char>(RDB_OPCODE_SELECTDB));
  AppendLen(body, 0);
  body->push_back(static_cast<char>(RDB_OPCODE_RESIZEDB));
  AppendLen(body, 0);
  AppendLen(body, 0);
}

void AppendBinaryDouble(std::string* out, double val) {
  uint64_t bits;
  memcpy(&bits, &val, sizeof(bits));

  uint8_t buf[8];
  absl::little_endian::Store64(buf, bits);
  out->append(reinterpret_cast<const char*>(buf), sizeof(buf));
}

TEST_F(RdbTest, LoadRejectsHugeDeclaredLength) {
  string body;
  AppendDbHeader(&body);
  body.push_back(static_cast<char>(RDB_TYPE_STRING));
  AppendLen(&body, 1ULL << 60);

  const string rdb_file = absl::StrCat("rdb_sourcelimit_", getpid(), ".rdb");
  io::WriteStringToFileOrDie(WrapInRdb(body), rdb_file);
  auto cleanup = absl::MakeCleanup([&] { unlink(rdb_file.c_str()); });

  auto scope = service_->EnterExclusiveLoading();
  ASSERT_TRUE(scope);
  auto err = static_cast<std::error_code>(
      service_->server_family().Load(rdb_file, ServerFamily::LoadExistingKeys::kFail).Get());

  EXPECT_EQ(err, RdbError(rdb::errc::rdb_file_corrupted));
}

// Builds a listpack whose single 32-bit-string entry declares far more bytes than are present.
// The header total-size field and the EOF terminator stay consistent, so shallow validation
// accepts it; only a deep walk detects that the entry runs past the allocation.
std::string ForgedListpack() {
  constexpr uint32_t kForgedLen = 0x40000000;  // declared length, one byte actually present
  std::string entry;
  entry.push_back(static_cast<char>(0xF0));  // 32-bit string marker
  uint8_t len[4];
  absl::little_endian::Store32(len, kForgedLen);
  entry.append(reinterpret_cast<const char*>(len), sizeof(len));
  entry.push_back('A');

  std::string lp;
  uint8_t hdr[6];
  absl::little_endian::Store32(hdr, 6 + entry.size() + 1);  // total bytes: header + entry + EOF
  absl::little_endian::Store16(hdr + 4, 1);                 // numele
  lp.append(reinterpret_cast<const char*>(hdr), sizeof(hdr));
  lp.append(entry);
  lp.push_back(static_cast<char>(0xFF));  // LP_EOF
  return lp;
}

// A set listpack (RDB type 20) with a forged entry length must fail the file/replication load
// instead of reading past the allocation while the set is built.
TEST_F(RdbTest, LoadRejectsForgedSetListpack) {
  string body;
  AppendDbHeader(&body);
  body.push_back(static_cast<char>(RDB_TYPE_SET_LISTPACK));
  AppendString(&body, "s");
  AppendString(&body, ForgedListpack());

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
  EXPECT_THAT(Run({"exists", "s"}), IntArg(0));
  Run({"smembers", "s"});  // must not crash
}

// A quicklist-2 (RDB type 18) packed node with a forged entry length: same deep check as the set
// path, since the list node is also built by walking the listpack.
TEST_F(RdbTest, LoadRejectsForgedListQuicklist) {
  string body;
  AppendDbHeader(&body);
  body.push_back(static_cast<char>(RDB_TYPE_LIST_QUICKLIST_2));
  AppendString(&body, "l");
  AppendLen(&body, 1);  // one node
  AppendLen(&body, 2);  // QUICKLIST_NODE_CONTAINER_PACKED
  AppendString(&body, ForgedListpack());

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
  EXPECT_THAT(Run({"exists", "l"}), IntArg(0));
  Run({"lrange", "l", "0", "-1"});  // must not crash
}

// An intset (RDB type 11) with a duplicate record passes shallow validation but violates the
// sorted/unique invariant; the deep check must reject it on the file/replication path too.
TEST_F(RdbTest, LoadRejectsForgedIntset) {
  std::string is;
  uint8_t hdr[8];
  absl::little_endian::Store32(hdr, 2);      // encoding = INTSET_ENC_INT16
  absl::little_endian::Store32(hdr + 4, 2);  // length = 2
  is.append(reinterpret_cast<const char*>(hdr), sizeof(hdr));
  uint8_t rec[2];
  absl::little_endian::Store16(rec, 5);
  is.append(reinterpret_cast<const char*>(rec), sizeof(rec));  // 5
  is.append(reinterpret_cast<const char*>(rec), sizeof(rec));  // 5 again (duplicate)

  string body;
  AppendDbHeader(&body);
  body.push_back(static_cast<char>(RDB_TYPE_SET_INTSET));
  AppendString(&body, "i");
  AppendString(&body, is);

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
  EXPECT_THAT(Run({"exists", "i"}), IntArg(0));
  Run({"smembers", "i"});  // must not crash
}

TEST_F(RdbTest, LoadRejectsTruncatedFile) {
  string body;
  body.push_back(static_cast<char>(RDB_OPCODE_SELECTDB));
  AppendLen(&body, 0);
  string rdb = WrapInRdb(body);
  rdb.resize(rdb.size() - 9);

  EXPECT_EQ(LoadRdbBounded(rdb), RdbError(rdb::errc::rdb_file_corrupted));
}

TEST_F(RdbTest, LoadRejectsHugeLzfKey) {
  string body;
  AppendDbHeader(&body);
  body.push_back(static_cast<char>(RDB_TYPE_STRING));
  body.push_back(static_cast<char>((RDB_ENCVAL << 6) | RDB_ENC_LZF));
  AppendLen(&body, 1);
  AppendLen(&body, 1ULL << 60);
  body.push_back('\x00');

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

TEST_F(RdbTest, LoadRejectsHugeLzfCompressedLength) {
  string body;
  AppendDbHeader(&body);
  body.push_back(static_cast<char>(RDB_TYPE_STRING));
  body.push_back(static_cast<char>((RDB_ENCVAL << 6) | RDB_ENC_LZF));
  AppendLen(&body, 500);
  AppendLen(&body, 1000);

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

void AppendEmptyStreamValue(std::string* body) {
  AppendLen(body, 0);
  AppendLen(body, 0);
  AppendLen(body, 0);
  AppendLen(body, 0);
  AppendLen(body, 0);
  AppendLen(body, 0);
  AppendLen(body, 0);
  AppendLen(body, 0);
  AppendLen(body, 0);
}

TEST_F(RdbTest, LoadRejectsHugeStreamCgroupsCount) {
  string body;
  AppendDbHeader(&body);
  body.push_back(static_cast<char>(RDB_TYPE_STREAM_LISTPACKS_3));
  AppendString(&body, "k");
  AppendEmptyStreamValue(&body);
  AppendLen(&body, 1ULL << 60);

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

TEST_F(RdbTest, LoadRejectsHugeStreamPelCount) {
  string body;
  AppendDbHeader(&body);
  body.push_back(static_cast<char>(RDB_TYPE_STREAM_LISTPACKS_3));
  AppendString(&body, "k");
  AppendEmptyStreamValue(&body);
  AppendLen(&body, 1);
  AppendString(&body, "");
  AppendLen(&body, 0);
  AppendLen(&body, 0);
  AppendLen(&body, 0);
  AppendLen(&body, 1ULL << 60);

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

void AppendInt64(std::string* out, int64_t val) {
  uint8_t buf[8];
  absl::little_endian::Store64(buf, static_cast<uint64_t>(val));
  out->append(reinterpret_cast<const char*>(buf), sizeof(buf));
}

TEST_F(RdbTest, LoadAcceptsLegacyStream) {
  string body;
  AppendDbHeader(&body);
  body.push_back(static_cast<char>(RDB_TYPE_STREAM_LISTPACKS));
  AppendString(&body, "k");
  AppendLen(&body, 0);
  AppendLen(&body, 0);
  AppendLen(&body, 0);
  AppendLen(&body, 0);
  AppendLen(&body, 1);
  AppendString(&body, "g");
  AppendLen(&body, 0);
  AppendLen(&body, 0);
  AppendLen(&body, 0);
  AppendLen(&body, 2);
  AppendString(&body, "a");
  AppendInt64(&body, 0);
  AppendLen(&body, 0);
  AppendString(&body, "b");
  AppendInt64(&body, 0);
  AppendLen(&body, 0);

  auto ec = LoadRdbBounded(WrapInRdb(body));
  EXPECT_FALSE(ec) << ec.message();
  EXPECT_EQ(Run({"type", "k"}), "stream");
  EXPECT_THAT(Run({"xinfo", "groups", "k"}), ArrLen(1));
}

TEST_F(RdbTest, LoadRejectsHugeCmsCounters) {
  string body;
  AppendDbHeader(&body);
  body.push_back(static_cast<char>(RDB_TYPE_CMS));
  AppendString(&body, "k");
  AppendLen(&body, 1ULL << 30);
  AppendLen(&body, 1);
  AppendLen(&body, 0);

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

TEST_F(RdbTest, LoadRejectsHugeTopkHeap) {
  string body;
  AppendDbHeader(&body);
  body.push_back(static_cast<char>(RDB_TYPE_TOPK));
  AppendString(&body, "k");
  AppendLen(&body, 0);
  AppendLen(&body, UINT32_MAX);
  AppendLen(&body, 1);
  AppendLen(&body, 1);
  AppendBinaryDouble(&body, 0.5);
  AppendLen(&body, UINT32_MAX);

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

TEST_F(RdbTest, LoadRejectsHugeCuckooFilterCount) {
  string body;
  AppendDbHeader(&body);
  body.push_back(static_cast<char>(RDB_TYPE_CUCKOO));
  AppendString(&body, "k");
  AppendLen(&body, 4);
  AppendLen(&body, 1);
  AppendLen(&body, 1);
  AppendLen(&body, 1);
  AppendLen(&body, 0);
  AppendLen(&body, 0);
  AppendLen(&body, 1ULL << 60);

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

TEST_F(RdbTest, LoadRejectsHugeSbfFilterSize) {
  string body;
  AppendDbHeader(&body);
  body.push_back(static_cast<char>(RDB_TYPE_SBF2));
  AppendString(&body, "k");
  AppendLen(&body, 0);
  AppendBinaryDouble(&body, 1.0);
  AppendBinaryDouble(&body, 0.5);
  AppendLen(&body, 0);
  AppendLen(&body, 0);
  AppendLen(&body, 0);
  AppendLen(&body, 1);
  AppendLen(&body, 0);
  AppendLen(&body, 1ULL << 60);

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

TEST_F(RdbTest, LoadRejectsHugeZstdContentSize) {
  string frame;
  const uint8_t magic[] = {0x28, 0xB5, 0x2F, 0xFD};
  frame.append(reinterpret_cast<const char*>(magic), sizeof(magic));
  frame.push_back(static_cast<char>(0xE0));
  uint8_t size_buf[8];
  absl::little_endian::Store64(size_buf, 1ULL << 40);
  frame.append(reinterpret_cast<const char*>(size_buf), sizeof(size_buf));

  string body;
  AppendDbHeader(&body);
  body.push_back(static_cast<char>(RDB_OPCODE_COMPRESSED_ZSTD_BLOB_START));
  AppendString(&body, frame);

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

TEST_F(RdbTest, LoadAcceptsBoundedZstdBlob) {
  string value(50000, 'v');
  string inner;
  inner.push_back(static_cast<char>(RDB_TYPE_STRING));
  AppendString(&inner, "k");
  AppendString(&inner, value);

  string frame(ZSTD_compressBound(inner.size()), '\0');
  size_t frame_size = ZSTD_compress(frame.data(), frame.size(), inner.data(), inner.size(), 1);
  ASSERT_GT(static_cast<ptrdiff_t>(frame_size), 0);
  frame.resize(frame_size);

  string body;
  body.push_back(static_cast<char>(RDB_OPCODE_COMPRESSED_ZSTD_BLOB_START));
  AppendString(&body, frame);

  auto ec = LoadRdbBounded(WrapInRdb(body));
  EXPECT_FALSE(ec) << ec.message();
  EXPECT_EQ(Run({"get", "k"}), value);
}

TEST_F(RdbTest, LoadAcceptsExactPowerOfTwoBlob) {
  string value(65536, 'v');
  auto build = [&](const string& val) {
    string in;
    in.push_back(static_cast<char>(RDB_TYPE_STRING));
    AppendString(&in, "k");
    AppendString(&in, val);
    return in;
  };
  string inner = build(value);
  value.resize(value.size() - (inner.size() - 65536));
  inner = build(value);
  ASSERT_EQ(inner.size(), 65536u);

  string frame(ZSTD_compressBound(inner.size()), '\0');
  size_t frame_size = ZSTD_compress(frame.data(), frame.size(), inner.data(), inner.size(), 1);
  ASSERT_GT(static_cast<ptrdiff_t>(frame_size), 0);
  frame.resize(frame_size);

  string body;
  body.push_back(static_cast<char>(RDB_OPCODE_COMPRESSED_ZSTD_BLOB_START));
  AppendString(&body, frame);

  auto ec = LoadRdbBounded(WrapInRdb(body));
  EXPECT_FALSE(ec) << ec.message();
  EXPECT_EQ(CheckedInt({"strlen", "k"}), 65528);
}

TEST_F(RdbTest, LoadRejectsTruncatedBlobContent) {
  string inner;
  inner.push_back(static_cast<char>(RDB_TYPE_STRING));
  AppendString(&inner, "k");
  AppendLen(&inner, 1000);
  inner.append(5, 'x');

  string frame(ZSTD_compressBound(inner.size()), '\0');
  size_t frame_size = ZSTD_compress(frame.data(), frame.size(), inner.data(), inner.size(), 1);
  ASSERT_GT(static_cast<ptrdiff_t>(frame_size), 0);
  frame.resize(frame_size);

  string body;
  body.push_back(static_cast<char>(RDB_OPCODE_COMPRESSED_ZSTD_BLOB_START));
  AppendString(&body, frame);
  body.append(4096, 'F');

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
  EXPECT_THAT(Run({"get", "k"}), kMatchNil);
}

TEST_F(RdbTest, LoadRejectsBlobEndingMidInteger) {
  string inner;
  inner.push_back(static_cast<char>(RDB_TYPE_STRING));
  AppendString(&inner, "k");
  AppendLen(&inner, 1000);
  inner.append(1000, 'x');
  inner.push_back(static_cast<char>(RDB_TYPE_STRING));
  inner.append(3, '\x80');

  string frame(ZSTD_compressBound(inner.size()), '\0');
  size_t frame_size = ZSTD_compress(frame.data(), frame.size(), inner.data(), inner.size(), 1);
  ASSERT_GT(static_cast<ptrdiff_t>(frame_size), 0);
  frame.resize(frame_size);

  string body;
  body.push_back(static_cast<char>(RDB_OPCODE_COMPRESSED_ZSTD_BLOB_START));
  AppendString(&body, frame);
  body.append(4096, 'F');

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

TEST_F(RdbTest, LoadRejectsHugeLz4ContentSize) {
  string frame;
  const uint8_t magic[] = {0x04, 0x22, 0x4D, 0x18};
  frame.append(reinterpret_cast<const char*>(magic), sizeof(magic));
  frame.push_back(static_cast<char>(0x68));
  frame.push_back(static_cast<char>(0x40));
  uint8_t size_buf[8];
  absl::little_endian::Store64(size_buf, 1ULL << 40);
  frame.append(reinterpret_cast<const char*>(size_buf), sizeof(size_buf));
  uint8_t hc = (base::XXHash32(std::string_view{frame}.substr(4)) >> 8) & 0xFF;
  frame.push_back(static_cast<char>(hc));

  string body;
  AppendDbHeader(&body);
  body.push_back(static_cast<char>(RDB_OPCODE_COMPRESSED_LZ4_BLOB_START));
  AppendString(&body, frame);

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

TEST_F(RdbTest, LoadRejectsNestedCompressedBlob) {
  string inner(1, static_cast<char>(RDB_OPCODE_COMPRESSED_ZSTD_BLOB_START));
  string frame(ZSTD_compressBound(inner.size()), '\0');
  size_t frame_size = ZSTD_compress(frame.data(), frame.size(), inner.data(), inner.size(), 1);
  ASSERT_GT(static_cast<ptrdiff_t>(frame_size), 0);
  frame.resize(frame_size);

  string body;
  body.push_back(static_cast<char>(RDB_OPCODE_COMPRESSED_ZSTD_BLOB_START));
  AppendString(&body, frame);

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

TEST_F(RdbTest, LoadRejectsStrayCompressedBlobEnd) {
  string body;
  AppendDbHeader(&body);
  body.push_back(static_cast<char>(RDB_OPCODE_COMPRESSED_BLOB_END));

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

TEST_F(RdbTest, LoadRejectsEofInsideCompressedBlob) {
  string inner(1, static_cast<char>(RDB_OPCODE_EOF));
  string frame(ZSTD_compressBound(inner.size()), '\0');
  size_t frame_size = ZSTD_compress(frame.data(), frame.size(), inner.data(), inner.size(), 1);
  ASSERT_GT(static_cast<ptrdiff_t>(frame_size), 0);
  frame.resize(frame_size);

  string body;
  body.push_back(static_cast<char>(RDB_OPCODE_COMPRESSED_ZSTD_BLOB_START));
  AppendString(&body, frame);

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

string MakeLz4Frame(string_view content) {
  LZ4F_preferences_t prefs{};
  prefs.frameInfo.contentSize = content.size();
  string frame(LZ4F_compressFrameBound(content.size(), &prefs), '\0');
  size_t frame_size =
      LZ4F_compressFrame(frame.data(), frame.size(), content.data(), content.size(), &prefs);
  CHECK_GT(static_cast<ptrdiff_t>(frame_size), 0);
  frame.resize(frame_size);
  return frame;
}

TEST_F(RdbTest, LoadAcceptsBoundedLz4Blob) {
  string value(2000, 'v');
  string inner;
  inner.push_back(static_cast<char>(RDB_TYPE_STRING));
  AppendString(&inner, "k");
  AppendString(&inner, value);
  string frame = MakeLz4Frame(inner);

  string body;
  body.push_back(static_cast<char>(RDB_OPCODE_COMPRESSED_LZ4_BLOB_START));
  AppendString(&body, frame);

  auto ec = LoadRdbBounded(WrapInRdb(body));
  EXPECT_FALSE(ec) << ec.message();
  EXPECT_EQ(Run({"get", "k"}), value);
}

TEST_F(RdbTest, LoadAcceptsLz4ExactPowerOfTwoBlob) {
  string value(131072, 'v');
  auto build = [&](const string& val) {
    string in;
    in.push_back(static_cast<char>(RDB_TYPE_STRING));
    AppendString(&in, "k");
    AppendString(&in, val);
    return in;
  };
  string inner = build(value);
  value.resize(value.size() - (inner.size() - 131072));
  inner = build(value);
  ASSERT_EQ(inner.size(), 131072u);
  string frame = MakeLz4Frame(inner);

  string body;
  body.push_back(static_cast<char>(RDB_OPCODE_COMPRESSED_LZ4_BLOB_START));
  AppendString(&body, frame);

  auto ec = LoadRdbBounded(WrapInRdb(body));
  EXPECT_FALSE(ec) << ec.message();
  EXPECT_EQ(CheckedInt({"strlen", "k"}), value.size());
}

TEST_F(RdbTest, LoadRejectsLyingLz4ContentSize) {
  string inner(2000, '\0');
  string frame = MakeLz4Frame(inner);
  ASSERT_EQ(frame[4] & 0x08, 0x08);

  uint8_t size_buf[8];
  absl::little_endian::Store64(size_buf, 1000);
  frame.replace(6, 8, reinterpret_cast<const char*>(size_buf), 8);
  frame[14] =
      static_cast<char>((base::XXHash32(std::string_view{frame}.substr(4, 10)) >> 8) & 0xFF);

  string body;
  body.push_back(static_cast<char>(RDB_OPCODE_COMPRESSED_LZ4_BLOB_START));
  AppendString(&body, frame);

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

TEST_F(RdbTest, LoadRejectsTruncatedZstdFrame) {
  string value(50000, 'v');
  string inner;
  inner.push_back(static_cast<char>(RDB_TYPE_STRING));
  AppendString(&inner, "k");
  AppendString(&inner, value);
  string frame(ZSTD_compressBound(inner.size()), '\0');
  size_t frame_size = ZSTD_compress(frame.data(), frame.size(), inner.data(), inner.size(), 1);
  ASSERT_GT(static_cast<ptrdiff_t>(frame_size), 0);
  frame.resize(frame_size - 4);

  string body;
  body.push_back(static_cast<char>(RDB_OPCODE_COMPRESSED_ZSTD_BLOB_START));
  AppendString(&body, frame);

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

TEST_F(RdbTest, LoadRejectsTruncatedLz4Frame) {
  string value(20000, 'v');
  string inner;
  inner.push_back(static_cast<char>(RDB_TYPE_STRING));
  AppendString(&inner, "k");
  AppendString(&inner, value);
  string frame = MakeLz4Frame(inner);
  frame.resize(frame.size() - 4);

  string body;
  body.push_back(static_cast<char>(RDB_OPCODE_COMPRESSED_LZ4_BLOB_START));
  AppendString(&body, frame);

  EXPECT_EQ(LoadRdbBounded(WrapInRdb(body)), RdbError(rdb::errc::rdb_file_corrupted));
}

std::string MakeTaggedChunk(uint32_t id, std::string_view payload) {
  std::string out;
  out.push_back(static_cast<char>(RDB_OPCODE_TAGGED_CHUNK));

  uint8_t header[8];
  absl::little_endian::Store32(header, id);
  absl::little_endian::Store32(header + 4, payload.size());
  out.append(reinterpret_cast<const char*>(header), sizeof(header));

  out.append(payload);
  return out;
}

// Drives interleaving SaveEntry calls from the serializer's consume callback to exercise
// tagged-chunk framing when a serialization is preempted mid-entry.
struct InterleaveHarness {
  struct Pending {
    std::string key;
    const PrimeValue* value;
  };

  std::vector<Pending> queued;
  size_t next = 0;
  std::string body;
  RdbSerializer* serializer = nullptr;
  std::optional<uint64_t> last_journal_offset;

  void AddKey(std::string_view key, DbContext& ctx) {
    auto& db = ctx.GetDbSlice(0);
    auto it = db.FindReadOnly(ctx, key, OBJ_HASH);
    ASSERT_TRUE(it.ok());
    queued.push_back(Pending{std::string{key}, &it.value()->second});
  }

  // Each invocation appends the supplied blob to the body, then injects a SaveEntry for the next
  // queued key (sandwiched between a journal offset and a journal entry) to force interleaved
  // tagged chunks. Passed to serializer as consume_fun_, so the blob is the flushed data
  // accumulated in serializer.
  std::error_code operator()(std::string blob) {
    body += blob;
    if (next >= queued.size())
      return {};

    uint64_t offset = last_journal_offset.value_or(0) + 100;
    last_journal_offset = offset;
    EXPECT_FALSE(serializer->SendJournalOffset(offset));

    const auto& entry = queued[next++];
    // SaveEntry calls get preempted (not by fiber but call stack) every time consume_fun_ is
    // called. So the call stack looks like: SaveEntry(A) -> consume_fun_ -> SaveEntry(B) ->
    // consume_fun_ -> ... The last entry in queue (next == queued size) does not add anything, it
    // simply returns until the entry is completed. From that point on all entries simply flush
    // repeatedly until completed, moving down the stack.
    EXPECT_TRUE(serializer->SaveEntry(PrimeKey{entry.key}, *entry.value, 0, 0, 0).has_value());

    io::StringSink sink;
    JournalWriter writer(&sink);
    writer.Write(journal::Entry{journal::Op::PING, 0, std::nullopt});
    EXPECT_FALSE(serializer->WriteJournalEntry(std::move(sink).str()));
    return {};
  }
};

}  // namespace

TEST_F(RdbTest, UnsupportedTypeOrOpcode) {
  // Redis pre-GA hash metadata (22) and newer types overlap with Dragonfly's custom types.
  // Reject them before attempting to read their payload, even after loading a supported key.
  for (string_view header : {"REDIS0012", "REDIS0015", "VALKEY081"}) {
    SCOPED_TRACE(header);
    for (int type : {22, 23, 24, 25, 27, 30, 200, 220, 243}) {
      if (header == "VALKEY081" && type == RDB_TYPE_VALKEY_AND_DF_HASH_WITH_EXPIRY_MS)
        continue;
      if (header != "VALKEY081" &&
          (type == RDB_TYPE_HASH_METADATA || type == RDB_TYPE_HASH_LISTPACK_EX))
        continue;
      SCOPED_TRACE(type);
      EXPECT_EQ(Run({"FLUSHALL"}), "OK");
      string body(1, RDB_TYPE_STRING);
      AddKV(&body, "supported", "value");
      body.push_back(type);
      auto data = WrapInRdb(body);
      data.replace(0, 9, header);

      auto ec = LoadRdbBytes(to_byte(data.data()), data.size());
      EXPECT_EQ(ec, RdbError(rdb::errc::invalid_rdb_type));
      EXPECT_EQ(ec.message(), "Unsupported RDB object type or opcode");
      EXPECT_EQ(Run({"GET", "supported"}), "value");
    }
  }
}

TEST_F(RdbTest, DragonflyExtensions) {
  for (string_view header : {"REDIS0009", "REDIS0015"}) {
    SCOPED_TRACE(header);
    EXPECT_EQ(Run({"FLUSHALL"}), "OK");
    string body;
    // Legacy Dragonfly snapshots have no df-ver marker; newer versions require it.
    if (header != "REDIS0009") {
      body.push_back(RDB_OPCODE_AUX);
      AddKV(&body, "df-ver", "test");
    }
    body.push_back(RDB_OPCODE_AUX);
    AddKV(&body, "redis-ver", "6.2.11");
    body.push_back(RDB_OPCODE_DF_MASK);
    uint8_t flags[4];
    absl::little_endian::Store32(flags, DF_MASK_FLAG_STICKY);
    body.append(reinterpret_cast<const char*>(flags), sizeof(flags));
    body.push_back(RDB_TYPE_JSON);
    AddKV(&body, "json", R"({"value":42})");

    // Dragonfly may reuse the IDs of Redis-only types for other encodings.
    body.push_back(RDB_TYPE_HASH_METADATA);
    auto data = WrapInRdb(body);
    data.replace(0, 9, header);

    auto ec = LoadRdbBytes(to_byte(data.data()), data.size());
    EXPECT_EQ(ec, RdbError(rdb::errc::invalid_rdb_type));
    EXPECT_EQ(Run({"JSON.GET", "json"}), R"({"value":42})");
    EXPECT_THAT(Run({"STICK", "json"}), IntArg(0));
  }
}

#ifdef WITH_SEARCH
TEST_F(RdbTest, SearchAliasAuxValidation) {
  ASSERT_EQ(Run({"FT.CREATE", "idx-a", "ON", "HASH", "SCHEMA", "field", "TEXT"}), "OK");
  ASSERT_EQ(Run({"FT.CREATE", "idx-b", "ON", "HASH", "SCHEMA", "field", "TEXT"}), "OK");
  ASSERT_EQ(Run({"FT.ALIASADD", "taken", "idx-a"}), "OK");

  const vector<string> malformed = {
      "taken idx-b",        // conflicting alias
      "alias",              // missing target
      "new missing",        // missing index
      "",                   // empty
      "alias idx-a extra",  // too many args
      "idx-a idx-b",        // index name used as alias
  };
  for (const auto& def : malformed) {
    SCOPED_TRACE("definition size: " + std::to_string(def.size()));
    string body;
    body.push_back(RDB_OPCODE_AUX);
    AddKV(&body, "df-ver", "test");
    body.push_back(RDB_OPCODE_AUX);
    AddKV(&body, "search-alias", def);
    const auto data = WrapInRdb(body);
    // Bad aliases are skipped without failing the load or touching existing aliases.
    EXPECT_FALSE(LoadRdbBytes(to_byte(data.data()), data.size()));
    pp_->at(0)->Await([] {
      shard_set->RunBriefInParallel([](EngineShard* es) {
        EXPECT_THAT(es->search_indices()->GetAliases(), ElementsAre(Pair("taken", "idx-a")));
      });
    });
  }
}

TEST_F(RdbTest, AliasJournalMutationsAbortFullSync) {
  auto aliases_on_all_shards = [&] {
    vector<vector<pair<string, string>>> aliases(shard_set->size());
    pp_->at(0)->Await([&] {
      shard_set->RunBriefInParallel([&](EngineShard* es) {
        aliases[es->shard_id()] = es->search_indices()->GetAliases();
        sort(aliases[es->shard_id()].begin(), aliases[es->shard_id()].end());
      });
    });
    return aliases;
  };

  auto make_journal_command = [](std::string_view command, std::string_view alias,
                                 std::string_view target) {
    io::StringSink sink;
    JournalWriter writer(&sink);
    const std::string_view args[] = {alias, target};
    writer.Write(journal::Entry{
        1, journal::Op::COMMAND, 0, std::nullopt,
        journal::Entry::Payload(command, ArgSlice{args, command == "FT.ALIASDEL" ? 1u : 2u})});
    RdbSerializer serializer(CompressionMode::NONE);
    CHECK(!serializer.WriteJournalEntry(std::move(sink).str()));
    return serializer.Flush(RdbSerializer::FlushState::kFlushEndEntry);
  };

  auto expect_rejected_without_mutation = [&](std::string_view command, std::string_view alias,
                                              std::string_view target, bool initially_exists) {
    SCOPED_TRACE(command);
    ASSERT_EQ(Run({"FLUSHALL"}), "OK");
    ASSERT_EQ(Run({"FT.CREATE", "idx-a", "ON", "HASH", "SCHEMA", "field", "TEXT"}), "OK");
    ASSERT_EQ(Run({"FT.CREATE", "idx-b", "ON", "HASH", "SCHEMA", "field", "TEXT"}), "OK");
    if (initially_exists) {
      ASSERT_EQ(Run({"FT.ALIASADD", string(alias), "idx-a"}), "OK");
    }
    auto before = aliases_on_all_shards();

    const auto rdb = WrapInRdb(make_journal_command(command, alias, target));
    EXPECT_EQ(LoadRdbBytes(to_byte(rdb.data()), rdb.size()),
              RdbError(rdb::errc::unsupported_operation));
    auto after = aliases_on_all_shards();
    EXPECT_EQ(after, before);
  };

  expect_rejected_without_mutation("FT.ALIASADD", "new", "idx-a", false);
  expect_rejected_without_mutation("FT.ALIASUPDATE", "live", "idx-b", true);
  expect_rejected_without_mutation("FT.ALIASDEL", "live", "", true);
}

// A full sync replays a journaled FT.SYNUPDATE before the index from the header is built.
TEST_F(RdbTest, FullSyncKeepsSynUpdateOnUnbuiltIndex) {
  ASSERT_THAT(Run({"HSET", "doc:1", "t", "automobile"}), IntArg(1));

  string body;
  body.push_back(RDB_OPCODE_AUX);
  AddKV(&body, "search-index", "idx ON HASH PREFIX 1 doc: SCHEMA t TEXT");

  io::StringSink sink;
  JournalWriter writer(&sink);
  const string_view args[] = {"idx", "g1", "car", "automobile"};
  writer.Write(journal::Entry{1, journal::Op::COMMAND, 0, std::nullopt,
                              journal::Entry::Payload("FT.SYNUPDATE", ArgSlice{args})});
  RdbSerializer serializer(CompressionMode::NONE);
  ASSERT_FALSE(serializer.WriteJournalEntry(std::move(sink).str()));
  body += serializer.Flush(RdbSerializer::FlushState::kFlushEndEntry);

  const auto rdb = WrapInRdb(body);
  pp_->at(0)->Await([&] { service_->RequestLoadingState(); });
  EXPECT_FALSE(LoadRdbBytes(to_byte(rdb.data()), rdb.size()));
  pp_->at(0)->Await([&] {
    RdbLoadContext{}.PerformPostLoad(service_.get());
    service_->RemoveLoadingState();
  });

  EXPECT_THAT(Run({"FT.SYNDUMP", "idx"}),
              RespArray(UnorderedElementsAre("car", RespElementsAre("g1"), "automobile",
                                             RespElementsAre("g1"))));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "car", "NOCONTENT"}), RespElementsAre(IntArg(1), "doc:1"));
}
#endif

TEST_F(RdbTest, HashExpiryEncoding) {
  absl::FlagSaver fs;
  SetTestFlag("num_shards", "1");
  ResetService();

  for (auto version : {DflyVersion::VER6, DflyVersion::VER7}) {
    SCOPED_TRACE(static_cast<int>(version));
    TEST_current_time_ms = 1675209700000;  // 100 seconds after the member expiry epoch.
    EXPECT_EQ(Run({"FLUSHALL"}), "OK");
    EXPECT_THAT(Run({"HSETEX", "key", "100", "expiring", "one"}), IntArg(1));
    EXPECT_THAT(Run({"HSET", "key", "persistent", "two"}), IntArg(1));

    std::string dump;
    pp_->at(0)->Await([&] {
      DbContext ctx{&namespaces->GetDefaultNamespace(), 0, GetCurrentTimeMs()};
      auto it = ctx.GetDbSlice(0).FindReadOnly(ctx, "key", OBJ_HASH);
      ASSERT_TRUE(it.ok());
      dump = RdbSerializer::DumpValue(it.value()->second, version);
    });
    ASSERT_FALSE(dump.empty());
    EXPECT_EQ(dump.front(), version == DflyVersion::VER6
                                ? RDB_TYPE_HASH_WITH_EXPIRY_DEPRECATED
                                : RDB_TYPE_VALKEY_AND_DF_HASH_WITH_EXPIRY_MS);

    EXPECT_EQ(Run({"RESTORE", "dumped", "0", dump}), "OK");
    EXPECT_THAT(Run({"HGETALL", "dumped"}).GetVec(),
                UnorderedElementsAre("expiring", "one", "persistent", "two"));
    EXPECT_THAT(Run({"HPEXPIRETIME", "dumped", "FIELDS", "2", "expiring", "persistent"}),
                RespElementsAre(1675209800000LL, -1));
    AdvanceTime(100000);
    EXPECT_THAT(Run({"HGETALL", "dumped"}).GetVec(), ElementsAre("persistent", "two"));
  }
}

// The following are tests that directly feed byte data to loader to exercise chunk loading.
// Some of these will become redundant once the saver starts sending chunked data, so instead of
// hand-crafting data we will be able to load from the db directly.

TEST_F(RdbTest, InterleavedLoad) {
  // must have >1 shards for non inlined path check. find a key that lands in shard 1 by hashing, to
  // test non inlined obj. creation
  ASSERT_GT(shard_set->size(), 1u);
  std::string key;
  for (unsigned i = 0; i < 1000; ++i) {
    key = StrCat("x", i);
    if (Shard(key, shard_set->size()) == 1)
      break;
  }
  ASSERT_EQ(Shard(key, shard_set->size()), 1u);

  auto start_hash = [&](uint32_t id, std::string_view field, std::string_view value) {
    std::string chunk;
    chunk.push_back(RDB_TYPE_HASH);
    AppendString(&chunk, key);
    AppendLen(&chunk, 2);
    AddKV(&chunk, field, value);
    return MakeTaggedChunk(id, chunk);
  };
  auto finish_hash = [](uint32_t id, std::string_view field, std::string_view value) {
    std::string chunk;
    AddKV(&chunk, field, value);
    return MakeTaggedChunk(id, chunk);
  };

  // string
  std::string b;
  b.push_back(RDB_TYPE_STRING);
  AppendString(&b, "b");
  AppendString(&b, "plain");

  // Both streams target the same key in DB 0. Stream 1 finishes last and replaces stream 2.
  std::string body = start_hash(1, "f1", "v1");
  body += start_hash(2, "f3", "v3");
  body += b;
  body.push_back(static_cast<char>(RDB_OPCODE_SELECTDB));
  AppendLen(&body, 1);
  body += finish_hash(2, "f4", "v4");
  body += finish_hash(1, "f2", "v2");

  auto ec = pp_->at(0)->Await([&] { return LoadRdbData(service_.get(), WrapInRdb(body)); });
  ASSERT_FALSE(ec) << ec.message();

  EXPECT_EQ(Run({"SELECT", "0"}), "OK");
  EXPECT_THAT(Run({"HLEN", key}), IntArg(2));
  EXPECT_EQ(Run({"HGET", key, "f1"}), "v1");
  EXPECT_EQ(Run({"HGET", key, "f2"}), "v2");
  EXPECT_EQ(Run({"GET", "b"}), "plain");

  EXPECT_EQ(Run({"SELECT", "1"}), "OK");
  EXPECT_THAT(Run({"EXISTS", key}), IntArg(0));
  EXPECT_EQ(Run({"SELECT", "0"}), "OK");
}

TEST_F(RdbTest, EofWithPendingChunkState) {
  // will be skipped
  std::string a1;
  a1.push_back(RDB_TYPE_HASH);
  AppendString(&a1, "partial_hash");
  AppendLen(&a1, 2);
  AddKV(&a1, "f1", "v1");

  // will survive
  std::string b;
  b.push_back(RDB_TYPE_STRING);
  AppendString(&b, "complete_key");
  AppendString(&b, "hello");

  std::string body;
  body += MakeTaggedChunk(1, a1);
  body += b;

  const auto ec = pp_->at(0)->Await([&] { return LoadRdbData(service_.get(), WrapInRdb(body)); });
  ASSERT_FALSE(ec) << ec.message();

  EXPECT_THAT(Run({"EXISTS", "partial_hash"}), IntArg(0));
  EXPECT_EQ(Run({"GET", "complete_key"}), "hello");
}

TEST_F(RdbTest, SplitSBF) {
  // this test creates two filter SBF, then splits one of the filters. Since in sbf loading there
  // are two layers of possible splits, intra-filter and inter-filter, this test exercises both
  // splits. A plain string is also added between the split filter.

  // Creates filter in db to copy the fields from
  constexpr char kShard0Key[] = "bf_src";
  CHECK_EQ(0u, Shard(kShard0Key, shard_set->size()));

  auto resp = Run({"BF.RESERVE", kShard0Key, "0.01", "10"});
  EXPECT_EQ(resp, "OK");
  for (size_t i = 0; i < 50; ++i) {
    resp = Run({"BF.ADD", kShard0Key, StrCat("item", i)});
    EXPECT_THAT(resp, AnyOf(0, 1));
  }

  std::string first;
  std::string blob1;

  // split the blob of the second filter into three chunks. this exercises the loader path where we
  // first try to load the incomplete filter, and return early before that finishes
  constexpr size_t kFirstSplit = 17;
  constexpr size_t kSecondSplit = 13;

  pp_->at(0)->Await([&] {
    const DbContext ctx{&namespaces->GetDefaultNamespace(), 0, GetCurrentTimeMs()};
    const auto& db = ctx.GetDbSlice(0);
    auto it = db.FindReadOnly(ctx, kShard0Key, OBJ_SBF);
    ASSERT_TRUE(it.ok());

    const SBF* sbf = it.value()->second.GetSBF();
    ASSERT_GE(sbf->num_filters(), 2);

    const std::string blob0{sbf->data(0)};

    blob1 = std::string{sbf->data(1)};
    ASSERT_GT(blob1.size(), kFirstSplit + kSecondSplit);

    first.push_back(RDB_TYPE_SBF2);
    // brand new key whose shape is copied off bf_src
    AppendString(&first, "bf_loaded");
    AppendLen(&first, 0);
    AppendBinaryDouble(&first, sbf->grow_factor());
    AppendBinaryDouble(&first, sbf->fp_probability());
    AppendLen(&first, sbf->prev_size());
    AppendLen(&first, sbf->current_size());
    AppendLen(&first, sbf->max_capacity());
    AppendLen(&first, sbf->num_filters());

    AppendLen(&first, sbf->hashfunc_cnt(0));
    // total size of blob0
    AppendLen(&first, blob0.size());
    // this chunk size (all of blob0 is fit in one chunk)
    AppendLen(&first, blob0.size());
    first.append(blob0);

    AppendLen(&first, sbf->hashfunc_cnt(1));
    // total size of blob1
    AppendLen(&first, blob1.size());
    // only 17 bytes from blob1 in this chunk
    AppendLen(&first, kFirstSplit);
    first.append(blob1.data(), kFirstSplit);
  });

  // add this plain string between chunks of blob1 filter
  std::string plain;
  plain.push_back(RDB_TYPE_STRING);
  AppendString(&plain, "plain_key");
  AppendString(&plain, "plain_val");

  // p2 of blob1
  std::string second;
  AppendLen(&second, kSecondSplit);
  second.append(blob1.data() + kFirstSplit, kSecondSplit);

  // p3 of blob1
  std::string third;
  constexpr auto kPrefixConsumed = kFirstSplit + kSecondSplit;
  AppendLen(&third, blob1.size() - kPrefixConsumed);
  third.append(blob1.data() + kPrefixConsumed, blob1.size() - kPrefixConsumed);

  std::string body;
  body += MakeTaggedChunk(1, first);
  body += plain;
  body += MakeTaggedChunk(1, second);
  body += MakeTaggedChunk(1, third);

  EXPECT_EQ(Run({"FLUSHALL"}), "OK");

  auto ec = pp_->at(0)->Await([&] { return LoadRdbData(service_.get(), WrapInRdb(body)); });
  ASSERT_FALSE(ec) << ec.message();

  EXPECT_EQ(Run({"TYPE", "bf_loaded"}), "MBbloom--");
  EXPECT_EQ(Run({"GET", "plain_key"}), "plain_val");

  for (size_t i = 0; i < 50; ++i) {
    EXPECT_THAT(Run({"BF.EXISTS", "bf_loaded", StrCat("item", i)}), IntArg(1));
  }
}

TEST_F(RdbTest, SplitCuckoo) {
  constexpr char kShard0Key[] = "cf_src";
  CHECK_EQ(0u, Shard(kShard0Key, shard_set->size()));

  auto resp = Run(StrCat("cf.reserve ", kShard0Key, " 4 expansion 2"));
  EXPECT_EQ(resp, "OK");
  for (size_t i = 0; i < 100; ++i) {
    resp = Run(StrCat("cf.add ", kShard0Key, " item", i));
    EXPECT_THAT(resp, IntArg(1));
  }

  std::string first;
  std::string last_blob;

  // split the blob of the last filter into three chunks.
  constexpr size_t kFirstSplit = 17;
  constexpr size_t kSecondSplit = 13;

  pp_->at(0)->Await([&] {
    const DbContext ctx{&namespaces->GetDefaultNamespace(), 0, GetCurrentTimeMs()};
    const auto& db = ctx.GetDbSlice(0);
    auto it = db.FindReadOnly(ctx, kShard0Key, OBJ_CUCKOOFILTER);
    ASSERT_TRUE(it.ok());

    const CuckooFilter* cf = it.value()->second.GetCuckooFilter();
    ASSERT_GE(cf->NumFilters(), 2u);
    const size_t num_filters = cf->NumFilters();

    last_blob = std::string{cf->FilterBytes(num_filters - 1)};
    ASSERT_GT(last_blob.size(), kFirstSplit + kSecondSplit);

    first.push_back(RDB_TYPE_CUCKOO);
    // brand new key whose shape is copied off cf_src
    AppendString(&first, "cf_loaded");
    AppendLen(&first, cf->SlotsPerBucket());
    AppendLen(&first, cf->MaxIterations());
    AppendLen(&first, cf->Expansion());
    AppendLen(&first, cf->NumBuckets());
    AppendLen(&first, cf->NumItems());
    AppendLen(&first, cf->NumDeletes());
    AppendLen(&first, num_filters);

    // every filter but the last is written whole, in a single chunk
    for (size_t i = 0; i + 1 < num_filters; ++i) {
      const std::string blob{cf->FilterBytes(i)};
      AppendLen(&first, blob.size());
      AppendLen(&first, blob.size());
      first.append(blob);
    }

    // total size of the last filter's blob
    AppendLen(&first, last_blob.size());
    // only kFirstSplit bytes of it in this chunk
    AppendLen(&first, kFirstSplit);
    first.append(last_blob.data(), kFirstSplit);
  });

  // add this plain string between chunks of the split filter
  std::string plain;
  plain.push_back(RDB_TYPE_STRING);
  AppendString(&plain, "plain_key");
  AppendString(&plain, "plain_val");

  // p2 of last_blob
  std::string second;
  AppendLen(&second, kSecondSplit);
  second.append(last_blob.data() + kFirstSplit, kSecondSplit);

  // p3 of last_blob
  std::string third;
  constexpr auto kPrefixConsumed = kFirstSplit + kSecondSplit;
  AppendLen(&third, last_blob.size() - kPrefixConsumed);
  third.append(last_blob.data() + kPrefixConsumed, last_blob.size() - kPrefixConsumed);

  std::string body;
  body += MakeTaggedChunk(1, first);
  body += plain;
  body += MakeTaggedChunk(1, second);
  body += MakeTaggedChunk(1, third);

  EXPECT_EQ(Run("flushall"), "OK");

  auto ec = pp_->at(0)->Await([&] { return LoadRdbData(service_.get(), WrapInRdb(body)); });
  ASSERT_FALSE(ec) << ec.message();

  EXPECT_EQ(Run("type cf_loaded"), "MBbloomCF");
  EXPECT_EQ(Run("get plain_key"), "plain_val");

  for (size_t i = 0; i < 100; ++i) {
    EXPECT_THAT(Run(StrCat("cf.exists cf_loaded item", i)), IntArg(1));
  }
}

// Twin attributes, also one added by FT.ALTER or on an HNSW field, and their declaration order
// come back from a snapshot.
TEST_F(RdbTest, TwinAttributesSurviveReload) {
  EXPECT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA", "email", "AS",
                 "e_text", "TEXT", "city", "TEXT"}),
            "OK");
  EXPECT_EQ(Run({"FT.ALTER", "idx", "SCHEMA", "ADD", "email", "AS", "e_tag", "TAG"}), "OK");
  Run({"HSET", "d:1", "email", "jane", "city", "Boston"});
  EXPECT_EQ(Run("FT.CREATE vx ON HASH PREFIX 1 v: SCHEMA "
                "v AS h1 VECTOR HNSW 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2 "
                "v AS h2 VECTOR HNSW 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC COSINE"),
            "OK");
  Run({"HSET", "v:1", "v", StrCat(FloatToBytes(1.0f), FloatToBytes(0.0f))});
  Run({"HSET", "v:2", "v", StrCat(FloatToBytes(0.0f), FloatToBytes(1.0f))});
  EXPECT_EQ(Run({"save", "df"}), "OK");
  EXPECT_EQ(Run({"debug", "reload"}), "OK");
  ASSERT_TRUE(
      WaitUntilCondition([&] { return IsIndexingDone("idx"); }, std::chrono::milliseconds(10000)));
  ASSERT_TRUE(
      WaitUntilCondition([&] { return IsIndexingDone("vx"); }, std::chrono::milliseconds(10000)));

  auto info = Run({"FT.INFO", "idx"}).GetVec();
  auto it = rng::find_if(info, [](const auto& e) { return e == "attributes"; });
  ASSERT_NE(it, info.end());
  vector<string> aliases;
  for (const auto& attr : (++it)->GetVec())
    aliases.push_back(string{attr.GetVec()[3].GetString()});
  EXPECT_THAT(aliases, ElementsAre("e_text", "city", "e_tag"));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@e_text:jane", "NOCONTENT"}),
              RespArray(ElementsAre(IntArg(1), "d:1")));
  EXPECT_THAT(Run({"FT.SEARCH", "idx", "@e_tag:{jane}", "NOCONTENT"}),
              RespArray(ElementsAre(IntArg(1), "d:1")));
  for (auto [field, q, nearest] :
       {std::tuple{"h1", FloatToBytes(0.9f) + FloatToBytes(0.0f), "v:1"},
        std::tuple{"h2", FloatToBytes(0.0f) + FloatToBytes(0.9f), "v:2"}})
    EXPECT_THAT(Run({"FT.SEARCH", "vx", StrCat("*=>[KNN 1 @", field, " $q]"), "PARAMS", "2", "q", q,
                     "NOCONTENT"}),
                RespArray(ElementsAre(IntArg(1), nearest)))
        << field;
}

TEST_F(RdbTest, TaggedInterleavedRoundTrip) {
  absl::FlagSaver fs;
  SetTestFlag("cache_mode", "false");
  SetTestFlag("num_shards", "1");
  SetTestFlag("serialization_tagged_chunks", "true");
  ResetService();
  TEST_current_time_ms = (TEST_current_time_ms / 1000) * 1000;

  // create hset named key, then fill it with count fields each with 128 char long string
  auto fill_hash = [&](std::string_view key, int count, char ch) {
    for (int i = 0; i < count; ++i) {
      auto res = Run({"HSET", key, StrCat("field:", i), std::string(128, ch)});
      EXPECT_THAT(res, IntArg(1));
    }
  };

  // Some hashes have many more fields to make them flush mid-entry during serialization
  auto num_fields_in_hash_set = [](std::string s) {
    if ((s[0] - 'A') % 3 == 2)
      return 4;
    return 200;
  };

  // note: going to Z causes stack size issues because of the recursive nature of the harness
  constexpr auto from = 'A';
  constexpr auto to = 'F';
  for (auto ch = from; ch <= to; ++ch) {
    std::string s{ch};
    fill_hash(s, num_fields_in_hash_set(s), ch);
  }
  // Mix Valkey hash expiry chunks with ordinary hashes and journal entries.
  EXPECT_THAT(Run({"HEXPIRE", "A", "1000", "FIELDS", "1", "field:0"}), RespElementsAre(1));

  std::string body;
  std::optional<uint64_t> last_journal_offset;

  pp_->at(0)->Await([&] {
    DbContext ctx{&namespaces->GetDefaultNamespace(), 0, GetCurrentTimeMs()};

    InterleaveHarness harness;
    // Queue up B..F to be injected when A yields mid-SaveEntry through PushToConsumerIfNeeded.
    for (auto ch = 'B'; ch <= to; ++ch) {
      std::string s{ch};
      harness.AddKey(s, ctx);
    }

    RdbSerializer serializer(
        CompressionMode::NONE,
        [&](std::string blob) -> std::error_code {
          harness(std::move(blob));
          return {};
        },
        256);

    harness.serializer = &serializer;
    serializer.SetTagEntries(true);

    auto& db = ctx.GetDbSlice(0);
    auto it = db.FindReadOnly(ctx, "A", OBJ_HASH);
    ASSERT_TRUE(it.ok());

    ASSERT_TRUE(serializer.SaveEntry(PrimeKey{"A"}, it.value()->second, 0, 0, 0).has_value());

    if (auto tail = serializer.Flush(RdbSerializer::FlushState::kFlushEndEntry); !tail.empty())
      harness.body += tail;

    body = std::move(harness.body);
    last_journal_offset = harness.last_journal_offset;
  });

  EXPECT_EQ(Run({"FLUSHALL"}), "OK");

  auto ec = pp_->at(0)->Await(
      [&] { return LoadRdbData(service_.get(), WrapInRdb(body), last_journal_offset); });
  ASSERT_FALSE(ec) << ec.message();

  auto verify_hash = [&](std::string_view key, int count, char ch) {
    EXPECT_EQ(CheckedInt({"HLEN", std::string{key}}), count);
    for (int i = 0; i < count; ++i) {
      EXPECT_EQ(Run({"HGET", std::string{key}, StrCat("field:", i)}), std::string(128, ch));
    }
  };

  for (auto ch = from; ch <= to; ++ch) {
    std::string s{ch};
    verify_hash(s, num_fields_in_hash_set(s), ch);
  }
  EXPECT_THAT(Run({"HTTL", "A", "FIELDS", "2", "field:0", "field:1"}), RespElementsAre(1000, -1));
}

std::string MakeJournalDel(std::string_view key, DbIndex db_index = 0) {
  io::StringSink sink;
  JournalWriter writer(&sink);
  writer.Write(journal::Entry{1, journal::Op::COMMAND, db_index, std::nullopt,
                              journal::Entry::Payload("DEL", ArgSlice{key})});

  RdbSerializer serializer(CompressionMode::NONE);
  CHECK(!serializer.WriteJournalEntry(std::move(sink).str()));
  return serializer.Flush(RdbSerializer::FlushState::kFlushEndEntry);
}

TEST_F(RdbTest, JournalRejectsInvalidDatabase) {
  ASSERT_EQ(Run({"SET", "invalid-db-key", "value"}), "OK");
  const auto data = WrapInRdb(MakeJournalDel("invalid-db-key", absl::GetFlag(FLAGS_dbnum)));
  EXPECT_EQ(LoadRdbBytes(to_byte(data.data()), data.size()),
            RdbError(rdb::errc::rdb_file_corrupted));
  EXPECT_EQ(Run({"GET", "invalid-db-key"}), "value");
}

TEST_F(RdbTest, JournalDelWaitsForShardLoads) {
  ASSERT_GT(shard_set->size(), 1u);

  std::string key;
  for (unsigned i = 0; i < 1000; ++i) {
    key = StrCat("journal-del-barrier-", i);
    if (Shard(key, shard_set->size()) != 0)
      break;
  }
  ASSERT_NE(Shard(key, shard_set->size()), 0u);
  const ShardId sid = Shard(key, shard_set->size());

  // Priming key on same shard as key so that it can schedule before the RDB load callback.
  std::string priming_key;
  for (unsigned i = 0; i < 1000; ++i) {
    priming_key = StrCat("journal-del-prime-", i);
    if (Shard(priming_key, shard_set->size()) == sid)
      break;
  }
  ASSERT_EQ(Shard(priming_key, shard_set->size()), sid);

  EXPECT_EQ(Run({"FLUSHALL"}), "OK");

  std::atomic_bool release_shard_queue{false};

  // block sid task queue for 50ms. releaser will unlock this after 50ms
  shard_set->Add(sid, [&] {
    while (!release_shard_queue.load(std::memory_order_relaxed)) {
      ThisFiber::SleepFor(chrono::milliseconds(1));
    }
  });

  const auto ec = pp_->at(0)->Await([&] {
    Fiber releaser([&] {
      ThisFiber::SleepFor(chrono::milliseconds(50));
      release_shard_queue.store(true, std::memory_order_relaxed);
    });

    // Run priming key so that transaction scheduling is already in the shard set task queue by the
    // time delete runs.
    Fiber scheduler_primer([&] { EXPECT_EQ(Run({"SET", priming_key, "1"}), "OK"); });
    ThisFiber::SleepFor(chrono::milliseconds(10));

    std::string entry;
    entry.push_back(RDB_TYPE_STRING);
    AppendString(&entry, key);
    AppendString(&entry, "baseline");

    // create artificial rdb
    // one entry key -> baseline
    // one delete journal entry for same key
    std::string body;

    // this entry will be added to task set after the blocked entry from
    // src/server/rdb_load.cc:2824
    body += entry;
    // this entry will be executed directly in the already running batch without going to task queue
    // task queue will look like this for sid
    // 1. 50ms blocker
    // 2. schedule batch in shard (which will run SET priming_key and then DEL key in same batch)
    // 3. then finally loader callback which creates the key
    body += MakeJournalDel(key);

    const std::string rdb = WrapInRdb(body);
    io::BytesSource src{io::Buffer(rdb)};
    RdbLoadContext load_context;
    RdbLoader loader(service_.get(), &load_context);

    const auto ec_ = loader.Load(&src);
    EXPECT_EQ(loader.journal_offset(), std::nullopt);
    scheduler_primer.Join();
    releaser.Join();
    shard_set->Await(sid, [] {});
    return ec_;
  });

  ASSERT_FALSE(ec) << ec.message();

  EXPECT_THAT(Run({"GET", key}), ArgType(RespExpr::NIL));
}

// Test that an unsupported module type is skipped, and that the keys before and after it are
// loaded correctly.
TEST_F(RdbTest, ModuleUnsupportedTypeSkipped) {
  std::string body;

  body.push_back(RDB_TYPE_STRING);
  AddKV(&body, "key_before", "val_before");

  body.push_back(RDB_TYPE_MODULE_2);
  AppendString(&body, "key_with_unsupported_module");
  AppendLen(&body, EncodeModuleId("invalid", 1));
  AppendLen(&body, RDB_MODULE_OPCODE_STRING);
  AppendString(&body, "value");
  AppendLen(&body, RDB_MODULE_OPCODE_EOF);

  body.push_back(RDB_TYPE_STRING);
  AddKV(&body, "key_after", "val_after");

  auto ec = pp_->at(0)->Await([&] { return LoadRdbData(service_.get(), WrapInRdb(body)); });
  ASSERT_FALSE(ec) << ec.message();

  EXPECT_EQ(Run({"GET", "key_before"}), "val_before");
  EXPECT_THAT(Run({"EXISTS", "key_with_unsupported_module"}), IntArg(0));
  EXPECT_EQ(Run({"GET", "key_after"}), "val_after");
}

// Every global-PEL entry of a loaded consumer group must be owned by exactly one
// consumer. A crafted stream that violates this must be rejected: two consumers
// sharing one entry leave a NACK double-freed on consumer deletion, and an
// unclaimed entry leaves nack->consumer == nullptr for XACK/XCLAIM to dereference.
TEST_F(RdbTest, RestoreStreamConsumerGroupCorruption) {
  auto u64le = [](std::string* out, uint64_t v) {
    uint8_t b[8];
    absl::little_endian::Store64(b, v);
    out->append(reinterpret_cast<const char*>(b), sizeof(b));
  };

  struct Consumer {
    std::string name;
    std::vector<std::string> pel;
  };

  // Builds a DUMP payload for a stream with an empty body and a single consumer
  // group whose global PEL and consumers are as specified.
  auto build = [&](const std::vector<std::string>& global_pel,
                   const std::vector<Consumer>& consumers) {
    std::string p;
    p.push_back(RDB_TYPE_STREAM_LISTPACKS);
    AppendLen(&p, 0);  // listpack node count: empty stream body
    AppendLen(&p, 0);  // stream_len
    AppendLen(&p, 0);  // last_id.ms
    AppendLen(&p, 0);  // last_id.seq

    AppendLen(&p, 1);       // one consumer group
    AppendString(&p, "g");  // group name
    AppendLen(&p, 0);       // group last_id.ms
    AppendLen(&p, 0);       // group last_id.seq

    AppendLen(&p, global_pel.size());
    for (const auto& id : global_pel) {
      p.append(id);
      u64le(&p, 0);      // delivery_time
      AppendLen(&p, 0);  // delivery_count
    }

    AppendLen(&p, consumers.size());
    for (const auto& c : consumers) {
      AppendString(&p, c.name);
      u64le(&p, 0);  // seen_time
      AppendLen(&p, c.pel.size());
      for (const auto& id : c.pel)
        p.append(id);
    }

    // DUMP footer: 2-byte version, then CRC64 over everything preceding it.
    uint8_t ver[2];
    absl::little_endian::Store16(ver, RDB_SER_VERSION);
    p.append(reinterpret_cast<const char*>(ver), sizeof(ver));
    uint64_t cs = crc64(0, reinterpret_cast<const uint8_t*>(p.data()), p.size());
    u64le(&p, cs);
    return p;
  };

  const std::string x(16, 'A');
  const std::string y(16, 'B');

  // Two consumers claim the same global-PEL entry: accepted by a vulnerable
  // loader, then a double-free when both consumers are deleted.
  EXPECT_THAT(Run({"RESTORE", "shared", "0", build({x}, {{"c1", {x}}, {"c2", {x}}})}),
              ErrArg("Bad data format"));
  EXPECT_THAT(Run({"EXISTS", "shared"}), IntArg(0));

  // A global-PEL entry that no consumer claims: accepted by a vulnerable loader,
  // leaving nack->consumer == nullptr.
  EXPECT_THAT(Run({"RESTORE", "unclaimed", "0", build({x}, {{"c1", {}}})}),
              ErrArg("Bad data format"));
  EXPECT_THAT(Run({"EXISTS", "unclaimed"}), IntArg(0));

  // One consumer lists the same id twice (duplicate consumer-PEL insert).
  EXPECT_THAT(Run({"RESTORE", "dup", "0", build({x}, {{"c1", {x, x}}})}),
              ErrArg("Bad data format"));
  EXPECT_THAT(Run({"EXISTS", "dup"}), IntArg(0));

  // Positive controls: well-formed groups must still load.
  EXPECT_EQ(Run({"RESTORE", "ok1", "0", build({x}, {{"c1", {x}}})}), "OK");
  EXPECT_THAT(Run({"EXISTS", "ok1"}), IntArg(1));
  EXPECT_EQ(Run({"RESTORE", "ok2", "0", build({x, y}, {{"c1", {x}}, {"c2", {y}}})}), "OK");
  EXPECT_THAT(Run({"EXISTS", "ok2"}), IntArg(1));
}

// A master entry declaring more fields than the listpack holds makes stream iteration walk
// lpNext past the end and crash; RESTORE must reject the inconsistent stream.
TEST_F(RdbTest, RestoreStreamListpackMasterFieldsOverflow) {
  auto u64le = [](std::string* out, uint64_t v) {
    uint8_t b[8];
    absl::little_endian::Store64(b, v);
    out->append(reinterpret_cast<const char*>(b), sizeof(b));
  };

  // A one-node stream DUMP whose master entry declares the given counts. An optional record with
  // no fields can be added to test consistency between deleted_count and the record flags.
  auto build = [&](int64_t count, int64_t deleted, int64_t num_master_fields,
                   std::optional<int64_t> record_flags = std::nullopt) {
    uint8_t* lp = lpNew(0);
    lp = lpAppendInteger(lp, count);              // valid entry count
    lp = lpAppendInteger(lp, deleted);            // deleted count
    lp = lpAppendInteger(lp, num_master_fields);  // master fields (untrusted)
    lp = lpAppendInteger(lp, 0);                  // terminator
    if (record_flags) {
      CHECK_EQ(num_master_fields, 0);
      lp = lpAppendInteger(lp, *record_flags);
      lp = lpAppendInteger(lp, 0);  // entry ID milliseconds delta
      lp = lpAppendInteger(lp, 0);  // entry ID sequence delta
      lp = lpAppendInteger(lp, 3);  // flags + two ID deltas
    }
    std::string lp_blob(reinterpret_cast<const char*>(lp), lpBytes(lp));
    lpFree(lp);

    std::string p;
    p.push_back(RDB_TYPE_STREAM_LISTPACKS);
    AppendLen(&p, 1);                           // one listpack node
    AppendString(&p, std::string(16, '\x01'));  // 16-byte master ID (sizeof(streamID))
    AppendString(&p, lp_blob);                  // the crafted master-entry listpack
    AppendLen(&p, 0);                           // stream_len
    AppendLen(&p, 0);                           // last_id.ms
    AppendLen(&p, 0);                           // last_id.seq
    AppendLen(&p, 0);                           // consumer-group count

    uint8_t ver[2];
    absl::little_endian::Store16(ver, RDB_SER_VERSION);
    p.append(reinterpret_cast<const char*>(ver), sizeof(ver));
    u64le(&p, crc64(0, reinterpret_cast<const uint8_t*>(p.data()), p.size()));
    return p;
  };

  // Control: truthful counts must still load.
  EXPECT_EQ(Run({"RESTORE", "safe", "0", build(0, 0, 0)}), "OK");
  EXPECT_THAT(Run({"EXISTS", "safe"}), IntArg(1));

  // Inflated master-fields count: crashes a vulnerable loader in streamGetEdgeID, rejected here.
  EXPECT_THAT(Run({"RESTORE", "overflow", "0", build(0, 0, 1000)}), ErrArg("Bad data format"));
  EXPECT_THAT(Run({"EXISTS", "overflow"}), IntArg(0));

  // valid + deleted counts whose signed sum overflows; must not wrap negative and skip the walk.
  EXPECT_THAT(Run({"RESTORE", "sumovf", "0", build(INT64_MAX, 1, 0)}), ErrArg("Bad data format"));
  EXPECT_THAT(Run({"EXISTS", "sumovf"}), IntArg(0));

  // The number of records carrying the DELETED flag must match deleted_count in the master entry.
  EXPECT_THAT(Run({"RESTORE", "deleted-mismatch", "0",
                   build(1, 0, 0, STREAM_ITEM_FLAG_SAMEFIELDS | STREAM_ITEM_FLAG_DELETED)}),
              ErrArg("Bad data format"));
  EXPECT_THAT(Run({"EXISTS", "deleted-mismatch"}), IntArg(0));

  // Real streams must still round-trip, exercising both SAMEFIELDS and full records.
  Run({"XADD", "s", "1-1", "a", "1", "b", "2"});  // master fields {a, b}
  Run({"XADD", "s", "2-1", "a", "3", "b", "4"});  // same fields -> SAMEFIELDS
  Run({"XADD", "s", "3-1", "c", "5"});            // different fields -> full record
  auto dump = Run({"DUMP", "s"});
  Run({"DEL", "s"});
  EXPECT_EQ(Run({"RESTORE", "s", "0", dump.GetString()}), "OK");
  EXPECT_THAT(Run({"XLEN", "s"}), IntArg(3));
}

// An early EOF with trailing bytes passes the non-deep lpValidateIntegrity but must be
// rejected by the walk; otherwise reverse iteration (lpLast/lpPrev) reads the trailing bytes
// out of bounds. Exercised via the non-deep full-RDB load path.
TEST_F(RdbTest, LoadStreamListpackEarlyEof) {
  uint8_t* lp = lpNew(0);
  lp = lpAppendInteger(lp, 0);  // count
  lp = lpAppendInteger(lp, 0);  // deleted
  lp = lpAppendInteger(lp, 0);  // num master fields
  lp = lpAppendInteger(lp, 0);  // terminator
  std::string blob(reinterpret_cast<const char*>(lp), lpBytes(lp));
  lpFree(lp);

  // The trailing LP_EOF becomes an early EOF once junk and a new final EOF follow it; patch
  // the header total-bytes to the enlarged size so lpValidateIntegrity still accepts it.
  blob.append(4, '\x7f');
  blob.push_back('\xff');
  absl::little_endian::Store32(reinterpret_cast<uint8_t*>(blob.data()), blob.size());

  std::string body;
  body.push_back(RDB_TYPE_STREAM_LISTPACKS);
  AppendString(&body, "earlyeof");               // key
  AppendLen(&body, 1);                           // one listpack node
  AppendString(&body, std::string(16, '\x01'));  // 16-byte master ID
  AppendString(&body, blob);                     // the early-EOF listpack
  AppendLen(&body, 0);                           // stream_len
  AppendLen(&body, 0);                           // last_id.ms
  AppendLen(&body, 0);                           // last_id.seq
  AppendLen(&body, 0);                           // consumer-group count

  // Skipping the corrupt key is non-fatal; the point is that it is never stored.
  std::ignore = pp_->at(0)->Await([&] { return LoadRdbData(service_.get(), WrapInRdb(body)); });
  EXPECT_THAT(Run({"EXISTS", "earlyeof"}), IntArg(0));
}

// Integration test for snapshot egress throttling (--snapshot_egress_limit_bytes).
// Bandwidth limiting is inherently time-based, so this test runs a snapshot large enough
// that the throttled run takes a few seconds. It asserts two robust properties:
//   1. The effective egress rate does not exceed the configured limit (the core guarantee).
//   2. The limit - not inherent serialization cost - is what slows the save down.
TEST_F(RdbTest, SnapshotEgressThrottle) {
  absl::FlagSaver fs;
  // Disable compression so the on-disk size equals the tracked egress and serialization
  // stays cheap, ensuring the throttle (not CPU) dominates the timing.
  SetFlag(&FLAGS_compression_mode, CompressionMode::NONE);

  // ~20MB spread across shards.
  Run({"debug", "populate", "20000", "key", "1000"});

  auto save_and_measure = [&]() -> std::pair<double, size_t> {
    int64_t start = absl::GetCurrentTimeNanos();
    RespExpr resp = Run({"save", "rdb"});
    CHECK_EQ(resp, "OK");
    double secs = double(absl::GetCurrentTimeNanos() - start) / 1e9;
    auto files = io::StatFiles(absl::StrCat(absl::GetFlag(FLAGS_dbfilename), "*"));
    CHECK(files) << files.error().message();
    size_t total = 0;
    for (const auto& f : *files)
      total += f.size;
    return {secs, total};
  };

  // Baseline save with no limit to measure the machine's serialization capacity.
  Run({"config", "set", "snapshot_egress_limit_bytes", "0"});
  auto [t_base, bytes] = save_and_measure();
  ASSERT_GT(bytes, 1u << 20) << "populated dataset too small to test throttling";

  // The limit is per-shard-thread, so throttle each shard to a small fraction of the machine's
  // measured per-shard capacity. That way the limit - not CPU - is the bottleneck on any machine
  // (including slow ASAN/CI). Aim for a run of at least a couple of seconds so several sliding
  // windows elapse. Pacing makes each shard's average rate converge to the limit, so the
  // aggregate rate converges to limit * num_shards and the expected duration is ~target_sec.
  uint64_t shards = shard_set->size();
  double target_sec = std::max(2.0, t_base * 8);
  uint64_t limit = uint64_t(bytes / shards / target_sec);
  Run({"config", "set", "snapshot_egress_limit_bytes", absl::StrCat(limit)});
  auto [t_lim, bytes2] = save_and_measure();

  double rate = double(bytes2) / t_lim;
  double per_shard_rate = rate / shards;
  LOG(INFO) << "egress throttle: bytes=" << bytes2 << " shards=" << shards << " limit=" << limit
            << "B/s t_base=" << t_base << "s t_lim=" << t_lim << "s rate=" << uint64_t(rate)
            << "B/s per_shard_rate=" << uint64_t(per_shard_rate) << "B/s";

  // Core guarantee: each shard's achieved egress rate stays at/below the limit. The only slack is
  // the one-window initial burst plus per-bucket overshoot, comfortably within 1.6x.
  EXPECT_LE(per_shard_rate, limit * 1.6) << "egress exceeded the configured per-shard limit";

  // Sanity: the slowdown is caused by the limit, not by inherent save cost.
  EXPECT_GT(t_lim, t_base * 3);
}

TEST_F(RdbTest, BufferedMutationYieldsAfterCpuSlice) {
  absl::FlagSaver fs;
  ASSERT_EQ(Run({"config", "set", "serialization_max_chunk_size", "1024"}), "OK");
  ASSERT_EQ(Run({"config", "set", "snapshot_output_buffer_limit", "1mb"}), "OK");
  ASSERT_EQ(Run({"set", "key", string(4096, 'a')}), "OK");

  auto sid = Shard("key", shard_set->size());
  pp_->at(sid)->Await([&] {
    struct Sink : SliceSnapshot::SnapshotDataConsumerInterface {
      void ConsumeData(string, ExecutionState*) override {
        consumed = true;
      }
      void Finalize() override {
      }
      bool consumed = false;
    } sink;

    ExecutionState cntx;
    DbContext ctx{&namespaces->GetDefaultNamespace(), 0, GetCurrentTimeMs()};
    auto& db = ctx.GetDbSlice(sid);
    SliceSnapshot snapshot(CompressionMode::NONE, &db, &sink, &cntx, DflyVersion::CURRENT_VER);
    auto* lock = EngineShard::tlocal()->shard_lock();
    lock->Acquire(IntentLock::EXCLUSIVE);
    snapshot.Start(false, SliceSnapshot::SnapshotFlush::kAllow);
    lock->Release(IntentLock::EXCLUSIVE);

    // Exhaust this fiber's slice without letting traversal reach the bucket. The chunk fits in
    // the buffer, so only a cooperative yield lets the writer run before FindMutable returns.
    while (ThisFiber::GetRunningTimeCycles() < base::CycleClock::FromUsec(1500)) {
    }
    std::ignore = db.FindMutable(ctx, "key");
    EXPECT_EQ(snapshot.GetStats().buckets_on_change, 1u);
    EXPECT_TRUE(sink.consumed);
    snapshot.WaitSnapshotting();
  });
}

// With an output buffer, writes to buckets the traversal has not reached yet queue their
// inline-serialized chunks instead of waiting for the sink. Save in DF format with values above
// serialization_max_chunk_size, so those buckets are handed over in several chunks, with the
// buffer off, on, and off again (the flag is read when a snapshot starts). The file must load back
// whole, with the values as of the save's start.
TEST_F(RdbTest, SnapshotOutputBuffer) {
  absl::FlagSaver fs;
  constexpr unsigned kKeys = 5000;
  ASSERT_EQ(Run({"config", "set", "serialization_max_chunk_size", "1024"}), "OK");
  const string updated(4000, 'u');

  for (string_view limit : {"0", "1mb", "0"}) {
    Run({"debug", "populate", StrCat(kKeys), "key", "4000"});
    ASSERT_EQ(Run({"config", "set", "snapshot_output_buffer_limit", limit}), "OK");
    vector<string> original;
    for (unsigned i = 0; i < kKeys; i += 7) {
      original.push_back(Run({"get", StrCat("key:", i)}).GetString());
    }

    std::atomic_bool save_done = false;
    auto save_fb = pp_->at(0)->LaunchFiber([&] {
      EXPECT_EQ(Run({"save", "df"}), "OK");
      save_done = true;
    });

    // A save that fails outright, e.g. when the file system does not support direct I/O, never
    // reports itself as saving, so stop waiting once it is done instead of spinning forever.
    const bool started =
        WaitUntilCondition([&] { return service_->server_family().TEST_IsSaving() || save_done; },
                           chrono::seconds(10));
    if (!started || save_done) {
      save_fb.Join();  // destroying a joinable fiber aborts the whole test binary
      FAIL() << "the save did not run while the writes did";
    }

    pp_->at(1)->Await([&] {
      for (unsigned i = 0; i < kKeys; i += 7) {
        Run({"set", StrCat("key:", i), updated});
      }
    });
    save_fb.Join();

    auto save_info = service_->server_family().GetLastSaveInfo();
    ASSERT_EQ(Run({"flushall"}), "OK");
    ASSERT_EQ(Run({"dfly", "load", save_info.file_name}), "OK");
    EXPECT_THAT(Run({"dbsize"}), IntArg(kKeys));
    for (unsigned i = 0; i < kKeys; i += 7) {
      ASSERT_EQ(Run({"get", StrCat("key:", i)}).GetString(), original[i / 7]) << i;
    }
    ASSERT_EQ(Run({"flushall"}), "OK");
  }
}

TEST_F(RdbTest, EofWithRemoteShardChunksPending) {
  // This test creates a key whose RDB chunk is dispatched to a remote shard (not the shard
  // driving the load), and simulates the source stream ending (EOF) before all of that chunk's
  // promised elements arrive. This exercises the case where a remote-shard chunk is left
  // incomplete/pending when EOF is hit, verifying the loader neither errors out nor leaves a
  // partially-built key behind.
  ASSERT_GT(shard_set->size(), 1);  // need >1 shard so we can pick a key on a non-zero shard

  std::string key;
  ShardId sid = 0;

  for (auto i = 0; i < 1000; ++i) {
    key = absl::StrCat("uc-", i);
    sid = Shard(key, shard_set->size());
    if (sid > 0)
      break;
  }
  ASSERT_GT(sid, 0);

  std::string chunk;
  chunk.push_back(RDB_TYPE_HASH);
  AppendString(&chunk, key);
  AppendLen(&chunk, 2);  // promise 2 fields, only 1 will follow
  AddKV(&chunk, "field", "v1");

  const std::string body = MakeTaggedChunk(1, chunk);

  const auto ec = pp_->at(0)->Await([&] { return LoadRdbData(service_.get(), WrapInRdb(body)); });
  ASSERT_FALSE(ec) << ec.message();  // EOF with pending remote chunk must not surface as an error

  // Key was never fully loaded before EOF, so it must not exist.
  EXPECT_EQ(Run({"EXISTS", key}), 0);
}

TEST(RdbSerializerTest, BufferShrinksIfOverCap) {
  absl::FlagSaver fs;
  constexpr uint32_t kMaxCap = 8 * 1024;
  SetFlag(&FLAGS_max_rdb_save_serialize_buffer_capacity, kMaxCap);

  RdbSerializer serializer{CompressionMode::NONE};

  const string big(kMaxCap + 1, 'x');
  ASSERT_FALSE(serializer.WriteRaw(io::Buffer(big)));
  ASSERT_GT(serializer.GetBufferCapacity(), kMaxCap);

  EXPECT_EQ(serializer.Flush(RdbSerializer::FlushState::kFlushEndEntry), big);
  EXPECT_EQ(serializer.SerializedLen(), 0);
  EXPECT_EQ(serializer.GetBufferCapacity(), kMaxCap);

  constexpr string_view tail = "tail entry";
  ASSERT_FALSE(serializer.WriteRaw(io::Buffer(tail)));
  ASSERT_EQ(serializer.GetBufferCapacity(), kMaxCap);
  EXPECT_EQ(serializer.Flush(RdbSerializer::FlushState::kFlushEndEntry), tail);
}

// Deleting an expired key whose value the snapshot is streaming must not free it under the
// serializer: the deletion waits for the bucket, then expires the key.
TEST_F(RdbTest, DelExpiredHashDuringSave) {
  Run({"debug", "populate", "1", "k", "64", "RAND", "TYPE", "hash", "ELEMENTS", "100000"});
  Run({"pexpire", "k:0", "1000"});

  auto save_fb = pp_->at(1)->LaunchFiber([&] { EXPECT_EQ(Run({"save"}), "OK"); });

  // Wait until the snapshot is suspended in the middle of serializing the hash.
  ShardId sid = Shard("k:0", shard_set->size());
  while (!shard_set->Await(sid, [] {
    return namespaces->GetDefaultNamespace()
        .GetDbSlice(EngineShard::tlocal()->shard_id())
        .IsAnyBucketBlocked();
  })) {
    usleep(10);
  }

  AdvanceTime(2000);
  EXPECT_THAT(Run({"del", "k:0"}), IntArg(0));
  save_fb.Join();
}

}  // namespace dfly
