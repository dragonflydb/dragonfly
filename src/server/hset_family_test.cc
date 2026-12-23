// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/hset_family.h"

#include <absl/cleanup/cleanup.h>
#include <absl/flags/reflection.h>

#include <tuple>

extern "C" {
#include "redis/listpack.h"
#include "redis/sds.h"
}

#include "base/flags.h"
#include "base/gtest.h"
#include "base/logging.h"
#include "core/detail/gen_utils.h"
#include "core/oah_map.h"
#include "facade/facade_test.h"
#include "server/dflycmd.h"
#include "server/family_utils.h"
#include "server/journal/journal.h"
#include "server/journal/serializer.h"
#include "server/test_utils.h"

ABSL_DECLARE_FLAG(bool, use_oah_map);

using namespace testing;
using namespace std;
using namespace util;
using namespace facade;

namespace dfly {

class HSetFamilyTest : public BaseFamilyTest {
 protected:
};

class HestFamilyTestProtocolVersioned : public HSetFamilyTest,
                                        public ::testing::WithParamInterface<string> {
 protected:
};

INSTANTIATE_TEST_SUITE_P(HestFamilyTestProtocolVersioned, HestFamilyTestProtocolVersioned,
                         ::testing::Values("2", "3"));

// Runs against both dense HASH implementations, selected by --use_oah_map.
class HSetFamilyMapImplTest : public HSetFamilyTest, public WithParamInterface<bool> {
 protected:
  void SetUp() override {
    // InitHSetFamilyFlags caches this flag during base fixture setup.
    absl::SetFlag(&FLAGS_use_oah_map, GetParam());
    HSetFamilyTest::SetUp();
  }

 private:
  absl::FlagSaver flag_saver_;
};

INSTANTIATE_TEST_SUITE_P(MapImplementations, HSetFamilyMapImplTest, Bool(),
                         [](const TestParamInfo<bool>& info) {
                           return info.param ? "OAHMap" : "StringMap";
                         });

TEST_F(HSetFamilyTest, Basic) {
  auto resp = Run({"hset", "x", "a"});
  EXPECT_THAT(resp, ErrArg("wrong number"));

  EXPECT_THAT(Run({"HSET", "hs", "key1", "val1", "key2"}), ErrArg("wrong number"));

  EXPECT_EQ(1, CheckedInt({"hset", "x", "a", "b"}));
  EXPECT_EQ(1, CheckedInt({"hlen", "x"}));

  EXPECT_EQ(1, CheckedInt({"hexists", "x", "a"}));
  EXPECT_EQ(0, CheckedInt({"hexists", "x", "b"}));
  EXPECT_EQ(0, CheckedInt({"hexists", "y", "a"}));

  EXPECT_EQ(0, CheckedInt({"hset", "x", "a", "b"}));
  EXPECT_EQ(0, CheckedInt({"hset", "x", "a", "c"}));
  EXPECT_EQ(0, CheckedInt({"hset", "x", "a", ""}));

  EXPECT_EQ(2, CheckedInt({"hset", "y", "a", "c", "d", "e"}));
  EXPECT_EQ(2, CheckedInt({"hdel", "y", "a", "d"}));

  EXPECT_THAT(Run({"hdel", "nokey", "a"}), IntArg(0));
}

TEST_F(HSetFamilyTest, HSet) {
  // Simulate HSET on mirror map
  {
    absl::flat_hash_map<string, string> mirror;  // mirror

    // Generate HSET commands and check how many new entries were added
    absl::InsecureBitGen gen{};
    while (mirror.size() < 600) {
      vector<string> cmd = {"HSET", "hash"};
      size_t new_values = 0;
      for (int i = 0; i < 20; i++) {
        string key = GetRandomHex(gen, 3);
        string value = GetRandomHex(gen, 20, 10);
        new_values += mirror.contains(key) ? 0 : 1;
        mirror[key] = value;

        cmd.emplace_back(key);
        cmd.emplace_back(value);
      }

      EXPECT_THAT(Run(cmd), IntArg(new_values));
    }

    // Verify consistency
    EXPECT_THAT(Run({"HLEN", "hash"}), IntArg(mirror.size()));
    for (const auto& [key, value] : mirror)
      EXPECT_EQ(Run({"HGET", "hash", key}), mirror[key]);
  }

  // HSet with same key twice
  Run({"HSET", "hash", "key1", "value1", "key1", "value2"});
  EXPECT_EQ(Run({"HGET", "hash", "key1"}), "value2");

  // Wrong value cases
  EXPECT_THAT(Run({"HSET", "key"}), ErrArg("wrong number of arguments"));
  EXPECT_THAT(Run({"HSET", "key", "key"}), ErrArg("wrong number of arguments"));
  EXPECT_THAT(Run({"HSET", "key", "key", "value", "key2"}), ErrArg("wrong number of arguments"));
}

TEST_F(HSetFamilyTest, HSetNX) {
  // Should create new field
  EXPECT_THAT(Run({"HSETNX", "hash", "key1", "value1"}), IntArg(1));
  EXPECT_EQ(Run({"HGET", "hash", "key1"}), "value1");

  // Should not overwrite
  EXPECT_THAT(Run({"HSETNX", "hash", "key1", "value2"}), IntArg(0));
  EXPECT_EQ(Run({"HGET", "hash", "key1"}), "value1");

  // Wrong value cases
  EXPECT_THAT(Run({"HSETNX", "key"}), ErrArg("wrong number of arguments"));
  EXPECT_THAT(Run({"HSET", "key", "key"}), ErrArg("wrong number of arguments"));
}

// Listpack handles integers separately, so create a mix of different types
TEST_F(HSetFamilyTest, MixedTypes) {
  absl::flat_hash_set<string> str_keys, int_keys;
  for (int i = 0; i < 100; i++) {
    auto key1 = absl::StrCat("s", i);
    auto key2 = absl::StrCat("i", i);
    Run({"HSET", "hash", key1, "VALUE", key2, "123456"});
    str_keys.emplace(key1);
    int_keys.emplace(key2);
  }

  for (string_view key : str_keys)
    EXPECT_EQ(Run({{"HGET", "hash", key}}), "VALUE");

  for (string_view key : int_keys) {
    EXPECT_EQ(Run({{"HGET", "hash", key}}), "123456");
    EXPECT_EQ(CheckedInt({"hincrby", "hash", key, "1"}), 123456 + 1);
  }
}

TEST_P(HestFamilyTestProtocolVersioned, Get) {
  auto resp = Run({"hello", GetParam()});
  EXPECT_THAT(resp.GetVec()[6], "proto");
  EXPECT_THAT(resp.GetVec()[7], IntArg(atoi(GetParam().c_str())));

  resp = Run({"hset", "x", "a", "1", "b", "2", "c", "3"});
  EXPECT_THAT(resp, IntArg(3));

  resp = Run({"hmget", "unkwn", "a", "c"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp.GetVec(), ElementsAre(ArgType(RespExpr::NIL), ArgType(RespExpr::NIL)));

  resp = Run({"hkeys", "x"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp.GetVec(), UnorderedElementsAre("a", "b", "c"));

  resp = Run({"hvals", "x"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp.GetVec(), UnorderedElementsAre("1", "2", "3"));

  resp = Run({"hmget", "x", "a", "c", "d"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp.GetVec(), ElementsAre("1", "3", ArgType(RespExpr::NIL)));

  resp = Run({"hmget", "x", "a", "c", "d", "d", "c", "a"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp.GetVec(),
              ElementsAre("1", "3", ArgType(RespExpr::NIL), ArgType(RespExpr::NIL), "3", "1"));

  resp = Run({"hgetall", "x"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp.GetVec(), ElementsAre("a", "1", "b", "2", "c", "3"));
}

TEST_F(HSetFamilyTest, HIncrBy) {
  int total = 10;
  // Check new field is created
  EXPECT_EQ(CheckedInt({"hincrby", "key", "field", "10"}), 10);
  EXPECT_EQ(Run({"hget", "key", "field"}), "10");
  // Simulate multiple additions
  for (int i = -100; i < 100; i += 7) {
    total += i;
    EXPECT_EQ(CheckedInt({"hincrby", "key", "field", to_string(i)}), total);
  }

  // Overflow
  Run({"hset", "key", "field2", to_string(numeric_limits<int64_t>::max() - 1)});
  EXPECT_THAT(Run({"hincrby", "key", "field2", "2"}), ErrArg("would overflow"));

  // Error case
  Run({"hset", "key", "a", " 1"});
  auto resp = Run({"hincrby", "key", "a", "10"});
  EXPECT_THAT(resp, ErrArg("hash value is not an integer"));
}

TEST_F(HSetFamilyTest, HIncrRespected) {
  Run({"hset", "key", "a", "1"});
  EXPECT_EQ(11, CheckedInt({"hincrby", "key", "a", "10"}));
  EXPECT_EQ(11, CheckedInt({"hget", "key", "a"}));
}

TEST_F(HSetFamilyTest, HIncrCmdsPreserveTtl) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;
  Run({"hsetex", "key", "5", "a", "1"});
  EXPECT_EQ(5, CheckedInt({"fieldttl", "key", "a"}));
  EXPECT_EQ(2, CheckedInt({"hincrby", "key", "a", "1"}));
  EXPECT_EQ(5, CheckedInt({"fieldttl", "key", "a"}));

  // If the field has already expired by the time hincrby runs, the TTL is default
  AdvanceTime(5 * 1000);
  EXPECT_EQ(1, CheckedInt({"hincrby", "key", "a", "1"}));
  EXPECT_EQ(-1, CheckedInt({"fieldttl", "key", "a"}));

  Run({"hsetex", "key", "5", "fl", "1.1"});
  EXPECT_EQ(5, CheckedInt({"fieldttl", "key", "fl"}));
  EXPECT_EQ("2.2", Run({"hincrbyfloat", "key", "fl", "1.1"}));
}

TEST_F(HSetFamilyTest, HScan) {
  auto resp = Run("hscan non-existing-key 100 count 5");
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  ASSERT_THAT(resp.GetVec(), ElementsAre(ArgType(RespExpr::STRING), ArgType(RespExpr::ARRAY)));
  EXPECT_EQ(ToSV(resp.GetVec()[0].GetBuf()), "0");
  EXPECT_EQ(StrArray(resp.GetVec()[1]).size(), 0);

  for (int i = 0; i < 10; i++) {
    Run({"HSET", "myhash", absl::StrCat("Field-", i), absl::StrCat("Value-", i)});
  }

  // Note that even though this limit by 4, it would return more because
  // all fields are on listpack
  resp = Run({"hscan", "myhash", "0", "count", "4"});
  EXPECT_THAT(resp, ArrLen(2));
  auto vec = StrArray(resp.GetVec()[1]);
  EXPECT_EQ(vec.size(), 20);
  EXPECT_THAT(vec, Each(AnyOf(StartsWith("Field"), StartsWith("Value"))));

  // Now run with filter on the results - we are expecting to not getting
  // any result at this point
  resp = Run({"hscan", "myhash", "0", "match", "*x*"});  // nothing should match this
  EXPECT_THAT(resp, ArrLen(2));
  vec = StrArray(resp.GetVec()[1]);
  EXPECT_EQ(vec.size(), 0);

  // now we will do a positive match - anything that has 1 on it
  resp = Run({"hscan", "myhash", "0", "match", "*1*"});
  EXPECT_THAT(resp, ArrLen(2));
  vec = StrArray(resp.GetVec()[1]);
  EXPECT_EQ(vec.size(), 2);  // key/value = 2

  // Test with large hash to see that count limit the number of entries
  for (int i = 0; i < 200; i++) {
    Run({"HSET", "largehash", absl::StrCat("KeyNum-", i), absl::StrCat("KeyValue-", i)});
  }
  resp = Run({"hscan", "largehash", "0", "count", "20"});
  EXPECT_THAT(resp, ArrLen(2));
  vec = StrArray(resp.GetVec()[1]);

  // See https://redis.io/commands/scan/ --> "The COUNT option", for why this cannot be exact
  EXPECT_GE(vec.size(), 40);  // This should be larger than (20 * 2) and less than about 50
  EXPECT_LT(vec.size(), 60);

  // Test NOVALUES option on 'myhash' (which has 10 items)
  resp = Run({"hscan", "myhash", "0", "NOVALUES"});
  EXPECT_THAT(resp, ArrLen(2));
  vec = StrArray(resp.GetVec()[1]);
  EXPECT_EQ(vec.size(), 10);
  EXPECT_THAT(vec, Each(StartsWith("Field")));  // Should contain "Field-X", but never "Value-X"
}

// Verifies that the NOVALUES flag functions correctly when combined with other arguments
// like MATCH and COUNT, ensuring values are suppressed even during filtered or limited scans.
TEST_F(HSetFamilyTest, HScan_NoValuesCombinations) {
  Run({"HSET", "h_combos", "user:1", "v1", "user:2", "v2", "admin:1", "v3"});

  // case 1: MATCH + NOVALUES
  // We want only keys starting with "user*", and NO values.
  auto resp = Run({"HSCAN", "h_combos", "0", "MATCH", "user:*", "NOVALUES"});
  ASSERT_THAT(resp, ArrLen(2));
  auto vec = StrArray(resp.GetVec()[1]);

  // Should find: "user:1", "user:2" (2 items)
  // Should NOT find: "admin:1" (filtered out)
  // Should NOT find: "v1", "v2" (values suppressed)
  EXPECT_EQ(vec.size(), 2);
  EXPECT_THAT(vec, UnorderedElementsAre("user:1", "user:2"));

  // case 2: COUNT + NOVALUES
  // Populate a larger hash to force scanning behavior, verify no values and only key present
  for (int i = 0; i < 50; ++i) {
    Run({"HSET", "h_large", absl::StrCat("k", i), "v"});
  }
  resp = Run({"HSCAN", "h_large", "0", "COUNT", "10", "NOVALUES"});
  vec = StrArray(resp.GetVec()[1]);
  EXPECT_GT(vec.size(), 0);
  EXPECT_THAT(vec, Not(Contains("v")));
  EXPECT_THAT(vec, Each(StartsWith("k")));
}

TEST_F(HSetFamilyTest, HScanLpMatchBug) {
  Run({"HSET", "key", "1", "2"});
  auto resp = Run({"hscan", "key", "0", "match", "1"});
  EXPECT_THAT(resp, ArrLen(2));
}

TEST_F(HSetFamilyTest, HScanRejectsZeroCount) {
  Run({"hset", "myhash", "a", "1", "b", "2"});
  EXPECT_THAT(Run({"hscan", "myhash", "0", "count", "0"}), ErrArg("syntax error"));
  EXPECT_THAT(Run({"hscan", "myhash", "0", "count", "10"}), ArrLen(2));
}

TEST_F(HSetFamilyTest, HincrbyFloat) {
  Run({"hincrbyfloat", "k", "a", "1.5"});
  EXPECT_EQ(Run({"hget", "k", "a"}), "1.5");

  Run({"hincrbyfloat", "k", "a", "1.5"});
  EXPECT_EQ(Run({"hget", "k", "a"}), "3");

  for (size_t i = 0; i < 500; ++i) {
    Run({"hincrbyfloat", "k", absl::StrCat("v", i), "1.5"});
  }

  for (size_t i = 0; i < 500; ++i) {
    EXPECT_EQ(Run({"hget", "k", absl::StrCat("v", i)}), "1.5");
  }

  // Where long double is wider than double, decimal steps stay exact.
  if (numeric_limits<long double>::digits > numeric_limits<double>::digits) {
    for (int i = 0; i < 3; ++i)
      Run({"hincrbyfloat", "k", "dec", "0.1"});
    EXPECT_EQ(Run({"hget", "k", "dec"}), "0.3");
  }

  // The reply is the stored text in scripts and in RESP3 too.
  EXPECT_EQ(Run({"eval", "return type(redis.call('HINCRBYFLOAT', KEYS[1], 'f', '1'))", "1", "lua"}),
            "string");
  Run({"hello", "3"});
  EXPECT_EQ(Run({"hincrbyfloat", "k", "a", "1.5"}), "4.5");
}

// The value is replicated with its field TTL in one record, not as the increment.
// Not on macOS: arm64 long double is no wider than double, so 2.2 + 1.1 is not "3.3" there.
#ifndef __APPLE__
TEST_F(HSetFamilyTest, HIncrByFloatJournalsValue) {
  Run({"hsetex", "key", "5", "fl", "1.1"});
  Run({"hset", "key", "plain", "1"});
  const auto deadline = Run({"hpexpiretime", "key", "FIELDS", "1", "fl"}).GetVec()[0].GetInt();
  const ShardId sid = Shard("key", shard_set->size());
  JournalRecorder recorder;
  const uint32_t id = StartJournalWithConsumer(&recorder, sid);
  EXPECT_EQ(Run({"hincrbyfloat", "key", "fl", "1.1"}), "2.2");
  EXPECT_EQ(Run({"hincrbyfloat", "key", "plain", "1"}), "2");

  // A replica before VER7 can't parse that HSETEX, so it gets the legacy form instead.
  DflyCmd* dfly_cmd = service_->server_family().GetDflyCmd();
  ConnectionState replica;
  pp_->at(0)->Await([&] {
    replica.replication_info.repl_session_id = dfly_cmd->CreateSyncSession(&replica).first;
    dfly_cmd->SetDflyClientVersion(&replica, DflyVersion::VER6);
  });
  EXPECT_EQ(Run({"hincrbyfloat", "key", "fl", "1.1"}), "3.3");
  pp_->at(0)->Await([&] { dfly_cmd->OnClose(replica.replication_info.repl_session_id); });

  auto entries = pp_->at(sid)->Await([&] {
    journal::UnregisterConsumer(id);
    return recorder.entries;
  });
  ASSERT_THAT(entries, ElementsAre(Pair("HSETEX", AllOf(HasSubstr(absl::StrCat(*deadline)),
                                                        HasSubstr("FIELDS"), HasSubstr("2.2"))),
                                   Pair("HSET", HasSubstr("plain")), Pair("HSETEX", _)));
  io::BytesSource source{entries.back().second};
  JournalReader reader{&source, 0};
  journal::ParsedEntry entry;
  ASSERT_FALSE(reader.ReadEntry(&entry));

  // The seconds left of the stored deadline, which old replicas add to their current second.
  const auto ttl_sec = *deadline / 1000 - TEST_current_time_ms / 1000;
  EXPECT_THAT(entry.ToString(), HasSubstr(absl::StrCat("cmd='HSETEX key ", ttl_sec, " fl 3.3'")));
}
#endif

TEST_F(HSetFamilyTest, HincrbyFloatCornerCases) {
  Run({"hset", "k", "mhv", "-1.8E+308", "phv", "1.8E+308", "nd", "-+-inf", "+inf", "+inf", "nan",
       "nan", "-inf", "-inf"});

  // Values past the double range work where long double holds them.
  if (numeric_limits<long double>::max_exponent10 > 308) {
    EXPECT_THAT(Run({"hincrbyfloat", "k", "mhv", "-1"}), ArgType(RespExpr::STRING));
    EXPECT_THAT(Run({"hincrbyfloat", "k", "phv", "1"}), ArgType(RespExpr::STRING));
  } else {
    EXPECT_THAT(Run({"hincrbyfloat", "k", "mhv", "-1"}), ErrArg("ERR hash value is not a float"));
    EXPECT_THAT(Run({"hincrbyfloat", "k", "phv", "1"}), ErrArg("ERR hash value is not a float"));
  }
  EXPECT_THAT(Run({"hincrbyfloat", "k", "nd", "1"}), ErrArg("ERR hash value is not a float"));
  EXPECT_THAT(Run({"hincrbyfloat", "k", "+inf", "1"}),
              ErrArg("increment would produce NaN or Infinity"));
  EXPECT_THAT(Run({"hincrbyfloat", "k", "nan", "1"}), ErrArg("ERR hash value is not a float"));
  EXPECT_THAT(Run({"hincrbyfloat", "k", "-inf", "1"}),
              ErrArg("increment would produce NaN or Infinity"));
}

TEST_F(HSetFamilyTest, HRandFloat) {
  Run({"HSET", "k", "1", "2"});

  EXPECT_EQ(Run({"hrandfield", "k"}), "1");

  for (size_t i = 0; i < 500; ++i) {
    Run({"hincrbyfloat", "k", absl::StrCat("v", i), "1.1"});
  }

  Run({"hrandfield", "k"});
}

TEST_F(HSetFamilyTest, HRandField) {
  // exercise Redis' listpack encoding
  Run({"HSET", "k", "a", "0", "b", "1", "c", "2"});

  EXPECT_THAT(Run({"hrandfield", "k"}), AnyOf("a", "b", "c"));

  EXPECT_THAT(Run({"hrandfield", "k", "2"}).GetVec(), IsSubsetOf({"a", "b", "c"}));

  EXPECT_THAT(Run({"hrandfield", "k", "3"}).GetVec(), UnorderedElementsAre("a", "b", "c"));

  EXPECT_THAT(Run({"hrandfield", "k", "4"}).GetVec(), UnorderedElementsAre("a", "b", "c"));

  auto resp = Run({"hrandfield", "k", "4", "withvalues"});
  EXPECT_THAT(resp, ArrLen(6));
  auto vec = resp.GetVec();

  std::vector<RespExpr> k, v;
  for (unsigned int i = 0; i < vec.size(); ++i) {
    if (i % 2 == 1)
      v.push_back(vec[i]);
    else
      k.push_back(vec[i]);
  }

  EXPECT_THAT(v, UnorderedElementsAre("0", "1", "2"));
  EXPECT_THAT(k, UnorderedElementsAre("a", "b", "c"));

  resp = Run({"hrandfield", "k", "-4", "withvalues"});
  EXPECT_THAT(resp, ArrLen(8));
  vec = resp.GetVec();
  k.clear();
  v.clear();
  for (unsigned int i = 0; i < vec.size(); ++i) {
    if (i % 2 == 0) {
      if (vec[i] == "a")
        EXPECT_EQ(vec[i + 1], "0");
      else if (vec[i] == "b")
        EXPECT_EQ(vec[i + 1], "1");
      else if (vec[i] == "c")
        EXPECT_EQ(vec[i + 1], "2");
      else
        ADD_FAILURE();
    }
  }

  // exercise Dragonfly's string map encoding
  int num_entries = 500;
  for (int i = 0; i < num_entries; i++) {
    Run({"HSET", "largehash", std::to_string(i), std::to_string(i * 10)});
  }

  resp = Run({"hrandfield", "largehash"});
  EXPECT_LE(stoi(resp.GetString()), num_entries - 1);
  EXPECT_GE(stoi(resp.GetString()), 0);

  resp = Run({"hrandfield", "largehash", std::to_string(num_entries / 2)});
  vec = resp.GetVec();
  std::vector<std::string> string_vec;
  for (auto v : vec) {
    string_vec.push_back(v.GetString());
  }

  sort(string_vec.begin(), string_vec.end());
  auto it = std::unique(string_vec.begin(), string_vec.end());
  bool is_unique = (it == string_vec.end());
  EXPECT_TRUE(is_unique);

  for (const auto& str : string_vec) {
    EXPECT_LE(stoi(str), num_entries - 1);
    EXPECT_GE(stoi(str), 0);
  }

  resp = Run({"hrandfield", "largehash", std::to_string(num_entries * -1 - 1)});
  EXPECT_THAT(resp, ArrLen(num_entries + 1));
  vec = resp.GetVec();

  string_vec.clear();
  for (auto v : vec) {
    string_vec.push_back(v.GetString());
    int i = stoi(v.GetString());
    EXPECT_LE(i, num_entries - 1);
    EXPECT_GE(i, 0);
  }

  sort(string_vec.begin(), string_vec.end());
  it = std::unique(string_vec.begin(), string_vec.end());
  is_unique = (it == string_vec.end());
  EXPECT_FALSE(is_unique);

  resp = Run({"hrandfield", "largehash", std::to_string(num_entries * -1 - 1), "withvalues"});
  EXPECT_THAT(resp, ArrLen((num_entries + 1) * 2));
  vec = resp.GetVec();

  string_vec.clear();
  for (unsigned int i = 0; i < vec.size(); ++i) {
    if (i % 2 == 0) {
      int k = stoi(vec[i].GetString());
      EXPECT_LE(k, num_entries - 1);
      EXPECT_GE(k, 0);
      int v = stoi(vec[i + 1].GetString());
      EXPECT_EQ(v, k * 10);
      string_vec.push_back(vec[i].GetString());
    }
  }

  sort(string_vec.begin(), string_vec.end());
  it = std::unique(string_vec.begin(), string_vec.end());
  is_unique = (it == string_vec.end());
  EXPECT_FALSE(is_unique);
}

TEST_F(HSetFamilyTest, HSetEx) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;  // to reset to test time.

  auto resp = Run({"HSETEX", "k", "1", "f", "v"});
  EXPECT_THAT(resp, IntArg(1));

  AdvanceTime(500);
  EXPECT_THAT(Run({"HGET", "k", "f"}), "v");

  AdvanceTime(500);
  EXPECT_THAT(Run({"HGET", "k", "f"}), ArgType(RespExpr::NIL));

  const std::string_view long_time = "100"sv;

  resp = Run({"HSETEX", "k", long_time, "field1", "value"});
  EXPECT_THAT(resp, IntArg(1));

  resp = Run({"HSETEX", "k", long_time, "field1", "new_value"});
  EXPECT_THAT(resp, IntArg(0));

  resp = Run({"HGET", "k", "field1"});
  EXPECT_THAT(resp, "new_value");  // HSETEX without NX option; value was replaced by new_value

  resp = Run({"HSETEX", "k", long_time, "field2", "value"});
  EXPECT_THAT(resp, IntArg(1));

  resp = Run({"HSETEX", "k", "NX", long_time, "field2", "new_value"});
  EXPECT_THAT(resp, IntArg(0));

  resp = Run({"HGET", "k", "field2"});
  EXPECT_THAT(resp, "value");  // HSETEX with NX option; value was NOT replaced by new_value

  const std::string_view short_time = "1"sv;

  resp = Run({"HSETEX", "k", long_time, "field3", "value"});
  EXPECT_THAT(resp, IntArg(1));

  resp = Run({"HSETEX", "k", short_time, "field3", "value"});
  EXPECT_THAT(resp, IntArg(0));

  AdvanceTime(1000);
  resp = Run({"HGET", "k", "field3"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL));
  // HSETEX without NX option; old expiration time was replaced by a new one

  resp = Run({"HSETEX", "k", long_time, "field4", "value"});
  EXPECT_THAT(resp, IntArg(1));

  resp = Run({"HSETEX", "k", "NX", short_time, "field4", "value"});
  EXPECT_THAT(resp, IntArg(0));

  AdvanceTime(1000);
  resp = Run({"HGET", "k", "field4"});
  EXPECT_THAT(resp,
              "value");  // HSETEX with NX option; old expiration time was NOT replaced by a new one

  // KEEPTTL related asserts
  EXPECT_THAT(Run({"HSETEX", "k", long_time, "kttlfield", "value"}), IntArg(1));
  EXPECT_EQ(Run({"HGET", "k", "kttlfield"}), "value");
  EXPECT_EQ(CheckedInt({"FIELDTTL", "k", "kttlfield"}), 100);

  // KEEPTTL resets value of kttlfield, but preserves its TTL. afield is added with TTL=1
  EXPECT_THAT(Run({"HSETEX", "k", "KEEPTTL", "1", "kttlfield", "resetvalue", "afield", "aval"}),
              IntArg(1));
  EXPECT_EQ(CheckedInt({"FIELDTTL", "k", "kttlfield"}), 100);
  EXPECT_EQ(Run({"FIELDTTL", "k", "afield"}).GetInt(), 1);
  EXPECT_EQ(Run({"HGET", "k", "afield"}), "aval");

  // Expiring afield leaves kttlfield's longer TTL intact.
  AdvanceTime(1000);
  EXPECT_THAT(Run({"HGET", "k", "afield"}), ArgType(RespExpr::NIL));

  // kttlfield is still present although with updated value
  EXPECT_EQ(Run({"HGET", "k", "kttlfield"}), "resetvalue");
  EXPECT_EQ(Run({"FIELDTTL", "k", "kttlfield"}).GetInt(), 99);

  // If NX is supplied, with or without KEEPTTL neither expiry nor value is updated
  EXPECT_THAT(Run({"HSETEX", "k", "NX", "KEEPTTL", "1", "kttlfield", "value"}), IntArg(0));

  // No updates
  EXPECT_EQ(Run({"HGET", "k", "kttlfield"}), "resetvalue");
  EXPECT_EQ(Run({"FIELDTTL", "k", "kttlfield"}).GetInt(), 99);

  EXPECT_THAT(Run({"HSETEX", "k", "NX", "1", "kttlfield", "value"}), IntArg(0));
  // No updates
  EXPECT_EQ(Run({"HGET", "k", "kttlfield"}), "resetvalue");
  EXPECT_EQ(Run({"FIELDTTL", "k", "kttlfield"}).GetInt(), 99);

  // Invalid TTL handling
  EXPECT_THAT(Run({"HSETEX", "k", "NX", "zero", "kttlfield", "value"}),
              ErrArg("ERR value is not an integer or out of range"));

  // Exercise the code path where a field is added without TTL, but then we set a new expiration AND
  // provide KEEPTTL. Since there was no old expiry, the new TTL should be applied.
  EXPECT_EQ(Run({"HSET", "k", "nottl", "val"}), 1);
  EXPECT_EQ(Run({"HSETEX", "k", "KEEPTTL", long_time, "nottl", "newval"}), 0);
  EXPECT_EQ(Run({"FIELDTTL", "k", "nottl"}).GetInt(), 100);

  // A repeated flag is rejected as a syntax error.
  EXPECT_THAT(Run({"HSETEX", "k", "NX", "KEEPTTL", "NX", "1", "v", "v2"}), ErrArg("syntax error"));
  EXPECT_THAT(Run({"HSETEX", "k", "KEEPTTL", "KEEPTTL", "1", "v", "v2"}), ErrArg("syntax error"));

  // No field-value pairs — should return error, not SIGABRT
  EXPECT_THAT(Run({"HSETEX", "k", "100"}),
              ErrArg("ERR wrong number of arguments for 'hsetex' command"));
  EXPECT_THAT(Run({"HSETEX", "k", "NX", "100"}),
              ErrArg("ERR wrong number of arguments for 'hsetex' command"));
  EXPECT_THAT(Run({"HSETEX", "k", "NX", "KEEPTTL", "100"}),
              ErrArg("ERR wrong number of arguments for 'hsetex' command"));
}

// FNX/FXX are also accepted by the Dragonfly syntax. They apply the same collective set-all-or-
// nothing condition as the Redis format, but keep the Dragonfly reply (number of created fields).
TEST_F(HSetFamilyTest, HSetExDragonflyCondition) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  // FNX on a fresh key: none of the fields exist -> all are set, created count returned.
  EXPECT_THAT(Run({"HSETEX", "dk", "FNX", "100", "a", "1", "b", "2"}), IntArg(2));
  EXPECT_EQ(Run({"HGET", "dk", "a"}), "1");
  EXPECT_EQ(Run({"FIELDTTL", "dk", "a"}).GetInt(), 100);

  // FNX fails because a/b already exist -> nothing set, value and TTL unchanged.
  EXPECT_THAT(Run({"HSETEX", "dk", "FNX", "50", "a", "x"}), IntArg(0));
  EXPECT_EQ(Run({"HGET", "dk", "a"}), "1");
  EXPECT_EQ(Run({"FIELDTTL", "dk", "a"}).GetInt(), 100);
  // Mixed existing/new with FNX: one field already exists -> nothing set at all.
  EXPECT_THAT(Run({"HSETEX", "dk", "FNX", "50", "a", "x", "newf", "y"}), IntArg(0));
  EXPECT_THAT(Run({"HEXISTS", "dk", "newf"}), IntArg(0));

  // FXX applies because all fields exist; it overwrites value and TTL but creates nothing -> 0.
  EXPECT_THAT(Run({"HSETEX", "dk", "FXX", "50", "a", "x"}), IntArg(0));
  EXPECT_EQ(Run({"HGET", "dk", "a"}), "x");
  EXPECT_EQ(Run({"FIELDTTL", "dk", "a"}).GetInt(), 50);
  // FXX fails because a field is missing -> nothing set.
  EXPECT_THAT(Run({"HSETEX", "dk", "FXX", "50", "missing", "y"}), IntArg(0));
  EXPECT_THAT(Run({"HEXISTS", "dk", "missing"}), IntArg(0));
  // FXX on a non-existing key fails and leaves no key behind.
  EXPECT_THAT(Run({"HSETEX", "dk2", "FXX", "50", "a", "1"}), IntArg(0));
  EXPECT_THAT(Run({"EXISTS", "dk2"}), IntArg(0));

  // KEEPTTL composes with the condition.
  EXPECT_THAT(Run({"HSETEX", "dk", "FXX", "KEEPTTL", "10", "a", "z"}), IntArg(0));
  EXPECT_EQ(Run({"HGET", "dk", "a"}), "z");
  EXPECT_EQ(Run({"FIELDTTL", "dk", "a"}).GetInt(), 50);  // TTL retained

  // NX (per-field skip) and the collective FNX/FXX condition are mutually exclusive.
  EXPECT_THAT(Run({"HSETEX", "dk", "NX", "FNX", "100", "a", "1"}), ErrArg("syntax error"));
  EXPECT_THAT(Run({"HSETEX", "dk", "FNX", "FXX", "100", "a", "1"}), ErrArg("syntax error"));
  // A repeated condition flag is rejected.
  EXPECT_THAT(Run({"HSETEX", "dk", "FNX", "FNX", "100", "a", "1"}), ErrArg("syntax error"));
}

TEST_F(HSetFamilyTest, HSetExRedisFormat) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;  // reset to a known test time

  // Basic Redis format without expiry: fields are set without TTL, returns 1.
  EXPECT_THAT(Run({"HSETEX", "k", "FIELDS", "2", "f1", "v1", "f2", "v2"}), IntArg(1));
  EXPECT_EQ(Run({"HGET", "k", "f1"}), "v1");
  EXPECT_EQ(Run({"HGET", "k", "f2"}), "v2");
  EXPECT_EQ(Run({"FIELDTTL", "k", "f1"}).GetInt(), -1);  // no TTL

  // EX seconds.
  EXPECT_THAT(Run({"HSETEX", "k", "EX", "100", "FIELDS", "1", "exf", "v"}), IntArg(1));
  EXPECT_EQ(Run({"FIELDTTL", "k", "exf"}).GetInt(), 100);

  // PX milliseconds.
  EXPECT_THAT(Run({"HSETEX", "k", "PX", "100000", "FIELDS", "1", "pxf", "v"}), IntArg(1));
  EXPECT_EQ(Run({"FIELDTTL", "k", "pxf"}).GetInt(), 100);

  // EXAT unix-time-seconds.
  const uint64_t now_sec = kMemberExpiryBase;
  EXPECT_THAT(
      Run({"HSETEX", "k", "EXAT", absl::StrCat(now_sec + 100), "FIELDS", "1", "exatf", "v"}),
      IntArg(1));
  EXPECT_EQ(Run({"FIELDTTL", "k", "exatf"}).GetInt(), 100);

  // PXAT unix-time-milliseconds.
  EXPECT_THAT(Run({"HSETEX", "k", "PXAT", absl::StrCat((now_sec + 100) * 1000), "FIELDS", "1",
                   "pxatf", "v"}),
              IntArg(1));
  EXPECT_EQ(Run({"FIELDTTL", "k", "pxatf"}).GetInt(), 100);

  // Setting a field again without an expiry option removes its existing TTL.
  EXPECT_THAT(Run({"HSETEX", "k", "FIELDS", "1", "exf", "v2"}), IntArg(1));
  EXPECT_EQ(Run({"FIELDTTL", "k", "exf"}).GetInt(), -1);

  // KEEPTTL preserves individual deadlines; new fields stay persistent.
  EXPECT_THAT(Run({"HSETEX", "k", "EX", "50", "FIELDS", "1", "kf", "v1"}), IntArg(1));
  EXPECT_EQ(Run({"FIELDTTL", "k", "kf"}).GetInt(), 50);
  EXPECT_THAT(
      Run({"HSETEX", "k", "KEEPTTL", "FIELDS", "3", "kf", "v2", "pxatf", "v2", "persistent", "v3"}),
      IntArg(1));
  EXPECT_THAT(Run({"HMGET", "k", "kf", "pxatf", "persistent"}), RespElementsAre("v2", "v2", "v3"));
  EXPECT_THAT(Run({"HPEXPIRETIME", "k", "FIELDS", "3", "kf", "pxatf", "persistent"}),
              RespElementsAre(IntArg((kMemberExpiryBase + 50) * 1000),
                              IntArg((kMemberExpiryBase + 100) * 1000), IntArg(-1)));

  // FNX: only set when none of the fields exist.
  EXPECT_THAT(Run({"HSETEX", "k", "FNX", "FIELDS", "1", "fnxf", "v1"}), IntArg(1));
  EXPECT_THAT(Run({"HSETEX", "k", "FNX", "FIELDS", "1", "fnxf", "v2"}), IntArg(0));
  EXPECT_EQ(Run({"HGET", "k", "fnxf"}), "v1");  // unchanged
  // Mixed existing/new field with FNX: nothing is set because one already exists.
  EXPECT_THAT(Run({"HSETEX", "k", "FNX", "FIELDS", "2", "fnxf", "x", "newf", "y"}), IntArg(0));
  EXPECT_THAT(Run({"HEXISTS", "k", "newf"}), IntArg(0));

  // FXX: only set when all the fields exist.
  EXPECT_THAT(Run({"HSETEX", "k", "FXX", "FIELDS", "1", "fnxf", "v3"}), IntArg(1));
  EXPECT_EQ(Run({"HGET", "k", "fnxf"}), "v3");  // updated
  EXPECT_THAT(Run({"HSETEX", "k", "FXX", "FIELDS", "1", "missing", "v"}), IntArg(0));
  EXPECT_THAT(Run({"HEXISTS", "k", "missing"}), IntArg(0));
  // Mixed with FXX: nothing set because one field is missing.
  EXPECT_THAT(Run({"HSETEX", "k", "FXX", "FIELDS", "2", "fnxf", "a", "missing2", "b"}), IntArg(0));
  EXPECT_EQ(Run({"HGET", "k", "fnxf"}), "v3");  // unchanged

  // FNX on a non-existing key succeeds; FXX on a non-existing key fails.
  EXPECT_THAT(Run({"HSETEX", "nk", "FNX", "FIELDS", "1", "a", "b"}), IntArg(1));
  EXPECT_THAT(Run({"HSETEX", "nk2", "FXX", "FIELDS", "1", "a", "b"}), IntArg(0));
  EXPECT_THAT(Run({"EXISTS", "nk2"}), IntArg(0));  // no empty key left behind

  // Error: FNX and FXX are mutually exclusive.
  EXPECT_THAT(Run({"HSETEX", "k", "FNX", "FXX", "FIELDS", "1", "f", "v"}), ErrArg("syntax error"));

  // Error: a condition flag may not be repeated.
  EXPECT_THAT(Run({"HSETEX", "k", "FNX", "FNX", "FIELDS", "1", "f", "v"}), ErrArg("syntax error"));
  EXPECT_THAT(Run({"HSETEX", "k", "FXX", "FXX", "FIELDS", "1", "f", "v"}), ErrArg("syntax error"));

  // Error: only one expiry option allowed.
  EXPECT_THAT(Run({"HSETEX", "k", "EX", "10", "KEEPTTL", "FIELDS", "1", "f", "v"}),
              ErrArg("syntax error"));
  EXPECT_THAT(Run({"HSETEX", "k", "EX", "10", "PX", "10", "FIELDS", "1", "f", "v"}),
              ErrArg("syntax error"));

  // Error: out-of-range / overflow-inducing expiries are rejected (not UB) for every unit.
  EXPECT_THAT(Run({"HSETEX", "k", "PX", "9223372036854775807", "FIELDS", "1", "f", "v"}),
              ErrArg("invalid expire time"));
  EXPECT_THAT(Run({"HSETEX", "k", "EXAT", "9223372036854775", "FIELDS", "1", "f", "v"}),
              ErrArg("invalid expire time"));
  EXPECT_THAT(
      Run({"HSETEX", "k", "PX", absl::StrCat(kMaxExpireDeadlineMs + 1), "FIELDS", "1", "f", "v"}),
      ErrArg("invalid expire time"));
  // A zero expiry deletes the field for every unit; a negative one is rejected.
  for (string_view type : {"EX", "PX", "EXAT", "PXAT"}) {
    Run({"HSET", "k", "f", "v"});
    EXPECT_THAT(Run({"HSETEX", "k", type, "0", "FIELDS", "1", "f", "v2"}), IntArg(1));
    EXPECT_THAT(Run({"HEXISTS", "k", "f"}), IntArg(0));
    EXPECT_THAT(Run({"HSETEX", "k", type, "-1", "FIELDS", "1", "f", "v"}),
                ErrArg("invalid expire time"));
  }
  // A non-integer expiry value still reports the integer error (matching Redis).
  EXPECT_THAT(Run({"HSETEX", "k", "EX", "abc", "FIELDS", "1", "f", "v"}),
              ErrArg("value is not an integer or out of range"));
  // A past deadline, as a lagging replica replays it, deletes the fields and creates no key.
  Run({"HSET", "k", "f", "v"});
  EXPECT_THAT(
      Run({"HSETEX", "k", "PXAT", absl::StrCat(TEST_current_time_ms), "FIELDS", "1", "f", "v2"}),
      IntArg(1));
  EXPECT_THAT(Run({"HEXISTS", "k", "f"}), IntArg(0));
  EXPECT_THAT(Run({"HSETEX", "nokey", "EXAT", "1", "FIELDS", "1", "f", "v"}), IntArg(1));
  EXPECT_THAT(Run({"EXISTS", "nokey"}), IntArg(0));

  // Error: numfields must match the number of field/value pairs.
  EXPECT_THAT(Run({"HSETEX", "k", "FIELDS", "2", "f", "v"}), ErrArg("must match"));
  EXPECT_THAT(Run({"HSETEX", "k", "FIELDS", "0", "f", "v"}), ErrArg("must match"));

  // Format is detected by the FIELDS keyword: a Redis-only flag without FIELDS falls through to
  // the Dragonfly path, where the non-numeric ttl_sec ("f") is rejected.
  EXPECT_THAT(Run({"HSETEX", "k", "FNX", "f", "v"}),
              ErrArg("value is not an integer or out of range"));

  // EX/PX/EXAT/PXAT are Redis-form only: without FIELDS they are a syntax error rather than being
  // silently ignored in favor of a positional ttl_sec.
  EXPECT_THAT(Run({"HSETEX", "k", "EX", "10", "100", "f", "v"}), ErrArg("syntax error"));
  EXPECT_THAT(Run({"HSETEX", "k", "PX", "10", "100", "f", "v"}), ErrArg("syntax error"));

  // A field expiring during the FNX/FXX check must not leave an empty hash behind.
  EXPECT_THAT(Run({"HSETEX", "exp", "1", "only", "v"}), IntArg(1));  // dfly: field with 1s TTL
  AdvanceTime(2000);                                                 // the field expires
  // FXX needs `only` to exist; it's expired, so the condition fails and the now-empty hash is gone.
  EXPECT_THAT(Run({"HSETEX", "exp", "FXX", "FIELDS", "1", "only", "v2"}), IntArg(0));
  EXPECT_THAT(Run({"EXISTS", "exp"}), IntArg(0));
}

// Fields deleted by a passed deadline are deleted on replicas too.
TEST_F(HSetFamilyTest, HSetExPastDeadlineJournalsDelete) {
  Run({"hset", "key", "a", "1", "b", "2"});
  const ShardId sid = Shard("key", shard_set->size());
  JournalRecorder recorder;
  const uint32_t id = StartJournalWithConsumer(&recorder, sid);
  EXPECT_THAT(Run({"hsetex", "key", "PXAT", "1", "FIELDS", "1", "a", "x"}), IntArg(1));
  EXPECT_THAT(Run({"hsetex", "key", "EX", "0", "FIELDS", "1", "b", "y"}), IntArg(1));
  auto entries = pp_->at(sid)->Await([&] {
    journal::UnregisterConsumer(id);
    return recorder.entries;
  });
  EXPECT_THAT(entries, ElementsAre(Pair("HDEL", HasSubstr("a")), Pair("DEL", HasSubstr("key"))));
  EXPECT_THAT(Run({"EXISTS", "key"}), IntArg(0));
}

TEST_F(HSetFamilyTest, TriggerConvertToStrMap) {
  const int kElements = 200;
  // Enough for IsGoodForListpack to become false
  for (size_t i = 0; i < kElements; i++) {
    auto k = absl::StrCat(100500700u + i);
    Run({"HSET", "hk", k, "100500700"});
  }
  EXPECT_THAT(Run({"HLEN", "hk"}), IntArg(kElements));
}

// A single-field hash must remain listpack even when the value exceeds max_map_field_len
// (default 64 bytes). With multiple fields the large value still triggers dense_set. (#7249)
TEST_F(HSetFamilyTest, SingleFieldLargeValueRemainsListpack) {
  const string large_value(2000, 'x');

  EXPECT_EQ(1, CheckedInt({"HSET", "hmap", "field", large_value}));
  auto resp = Run({"DEBUG", "OBJECT", "hmap"});
  EXPECT_THAT(resp.GetString(), HasSubstr("encoding:listpack"));
  EXPECT_EQ(Run({"HGET", "hmap", "field"}), large_value);

  EXPECT_EQ(0, CheckedInt({"HSET", "hmap", "field", string(2000, 'y')}));
  resp = Run({"DEBUG", "OBJECT", "hmap"});
  EXPECT_THAT(resp.GetString(), HasSubstr("encoding:listpack"));

  // Two fields: falls through to the regular size check, which rejects the large value.
  EXPECT_EQ(2, CheckedInt({"HSET", "hmap", "field1", large_value, "field2", "val"}));
  resp = Run({"DEBUG", "OBJECT", "hmap"});
  EXPECT_THAT(resp.GetString(), HasSubstr("encoding:dense_set"));
  EXPECT_EQ(Run({"HGET", "hmap", "field1"}), large_value);
  EXPECT_EQ(Run({"HGET", "hmap", "field2"}), "val");
}

TEST_F(HSetFamilyTest, ShrinkLargeListpackValue) {
  const string large_value(5 * 1024 * 1024, 'x');

  EXPECT_EQ(1, CheckedInt({"HSET", "hmap", "field", large_value}));
  EXPECT_THAT(Run({"DEBUG", "OBJECT", "hmap"}).GetString(), HasSubstr("encoding:listpack"));
  EXPECT_EQ(0, CheckedInt({"HSET", "hmap", "field", "small"}));
  EXPECT_EQ(Run({"HGET", "hmap", "field"}), "small");
  EXPECT_THAT(Run({"DEBUG", "OBJECT", "hmap"}).GetString(), HasSubstr("encoding:listpack"));
}

TEST_F(HSetFamilyTest, Issue1140) {
  Run({"HSET", "CaseKey", "Foo", "Bar"});

  EXPECT_EQ("Bar", Run({"HGET", "CaseKey", "Foo"}));
}

TEST_F(HSetFamilyTest, Issue2102) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;
  // Set key with element that will expire after 1s
  EXPECT_EQ(CheckedInt({"HSETEX", "key", "10", "k1", "v1"}), 1);
  AdvanceTime(10'000);
  EXPECT_THAT(Run({"HGETALL", "key"}), RespArray(ElementsAre()));
}

TEST_F(HSetFamilyTest, HExpire) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;
  EXPECT_EQ(CheckedInt({"HSET", "key", "k0", "v0", "k1", "v1", "k2", "v2"}), 3);
  EXPECT_THAT(Run({"HEXPIRE", "key", "10", "FIELDS", "3", "k0", "k1", "k2"}),
              RespArray(ElementsAre(IntArg(1), IntArg(1), IntArg(1))));
  AdvanceTime(10'000);
  EXPECT_THAT(Run({"HGETALL", "key"}), RespArray(ElementsAre()));

  EXPECT_EQ(CheckedInt({"HSETEX", "key2", "60", "k0", "v0", "k1", "v2"}), 2);
  EXPECT_THAT(Run({"HEXPIRE", "key2", "10", "FIELDS", "2", "k0", "k1"}),
              RespArray(ElementsAre(IntArg(1), IntArg(1))));
  AdvanceTime(10'000);
  EXPECT_THAT(Run({"HGETALL", "key2"}), RespArray(ElementsAre()));

  EXPECT_EQ(CheckedInt({"HSET", "key3", "k0", "v0", "k1", "v1", "k2", "v2", "k3", "v3", "k4", "v4",
                        "k5", "v5"}),
            6);
  EXPECT_THAT(Run({"HEXPIRE", "key3", "10", "XX", "FIELDS", "1", "k0"}),
              RespElementsAre(IntArg(0)));
  EXPECT_THAT(Run({"HEXPIRE", "key3", "10", "NX", "FIELDS", "1", "k0"}),
              RespElementsAre(IntArg(1)));
  EXPECT_THAT(Run({"HEXPIRE", "key3", "10", "NX", "FIELDS", "1", "k0"}),
              RespElementsAre(IntArg(0)));
  EXPECT_THAT(Run({"HEXPIRE", "key3", "10", "XX", "FIELDS", "1", "k0"}),
              RespElementsAre(IntArg(1)));
  EXPECT_THAT(Run({"HEXPIRE", "key3", "10", "NX", "FIELDS", "3", "k1", "k2", "k3"}),
              RespArray(ElementsAre(IntArg(1), IntArg(1), IntArg(1))));
  EXPECT_THAT(Run({"HEXPIRE", "key3", "8", "GT", "FIELDS", "1", "k2"}), RespElementsAre(IntArg(0)));
  EXPECT_THAT(Run({"HEXPIRE", "key3", "12", "GT", "FIELDS", "1", "k2"}),
              RespElementsAre(IntArg(1)));
  EXPECT_THAT(Run({"HEXPIRE", "key3", "8", "LT", "FIELDS", "1", "k3"}), RespElementsAre(IntArg(1)));
  EXPECT_THAT(Run({"HEXPIRE", "key3", "12", "LT", "FIELDS", "1", "k3"}),
              RespElementsAre(IntArg(0)));
  EXPECT_THAT(Run({"HEXPIRE", "key3", "10", "GT", "FIELDS", "1", "k4"}),
              RespElementsAre(IntArg(0)));
  EXPECT_THAT(Run({"HEXPIRE", "key3", "10", "LT", "FIELDS", "1", "k5"}),
              RespElementsAre(IntArg(1)));
  AdvanceTime(8'000);
  EXPECT_THAT(
      Run({"HGETALL", "key3"}),
      RespArray(UnorderedElementsAre("k0", "v0", "k1", "v1", "k2", "v2", "k4", "v4", "k5", "v5")));
  AdvanceTime(2'000);
  EXPECT_THAT(Run({"HGETALL", "key3"}), RespArray(UnorderedElementsAre("k2", "v2", "k4", "v4")));
  AdvanceTime(2'000);
  EXPECT_THAT(Run({"HGETALL", "key3"}), RespArray(ElementsAre("k4", "v4")));

  EXPECT_THAT(Run({"HEXPIRE", "key3", "10", "FIELDS", "1", "k4"}), RespElementsAre(IntArg(1)));
  EXPECT_THAT(Run({"HEXPIRE", "key3", "0", "XX", "FIELDS", "1", "k4"}), RespElementsAre(IntArg(2)));
  EXPECT_THAT(Run({"HGETALL", "key3"}), RespArray(ElementsAre()));

  EXPECT_EQ(
      CheckedInt({"HSET", "key4", "k0", "v0", "k1", "v1", "k2", "v2", "k3", "v3", "k4", "v4"}), 5);
  EXPECT_THAT(Run({"HEXPIRE", "key4", "0", "NX", "FIELDS", "2", "k0", "k1"}),
              RespElementsAre(IntArg(2), IntArg(2)));
  EXPECT_THAT(Run({"HEXPIRE", "key4", "0", "LT", "FIELDS", "2", "k2", "k3"}),
              RespElementsAre(IntArg(2), IntArg(2)));

  EXPECT_THAT(Run({"HEXPIRE", "key4", "0", "XX", "FIELDS", "1", "k4"}), RespElementsAre(IntArg(0)));
  EXPECT_THAT(Run({"HEXPIRE", "key4", "10", "NX", "FIELDS", "1", "k4"}),
              RespElementsAre(IntArg(1)));
  EXPECT_THAT(Run({"HEXPIRE", "key4", "0", "NX", "FIELDS", "1", "k4"}), RespElementsAre(IntArg(0)));
  EXPECT_THAT(Run({"HEXPIRE", "key4", "0", "GT", "FIELDS", "1", "k4"}), RespElementsAre(IntArg(0)));
  EXPECT_THAT(Run({"HEXPIRE", "key4", "0", "FIELDS", "1", "k4"}), RespElementsAre(IntArg(2)));
  EXPECT_THAT(Run({"HGETALL", "key4"}), RespArray(ElementsAre()));
}

TEST_F(HSetFamilyTest, HExpireNumFieldsErrors) {
  EXPECT_EQ(CheckedInt({"HSET", "key", "k0", "v0", "k1", "v1"}), 2);

  // Missing FIELDS keyword.
  EXPECT_THAT(Run({"HEXPIRE", "key", "10", "1", "k0"}), ErrArg("Mandatory argument FIELDS"));

  // A wrong number of provided fields (too few, too many, or zero) reports the must-match message.
  EXPECT_THAT(Run({"HEXPIRE", "key", "10", "FIELDS", "2", "k0"}), ErrArg("numfields"));
  EXPECT_THAT(Run({"HEXPIRE", "key", "10", "FIELDS", "1", "k0", "k1"}), ErrArg("numfields"));
  EXPECT_THAT(Run({"HEXPIRE", "key", "10", "FIELDS", "0", "k0"}), ErrArg("numfields"));
  EXPECT_THAT(Run({"HEXPIRE", "key", "10", "FIELDS", "0"}), ErrArg("numfields"));
}

TEST_F(HSetFamilyTest, HExpireNoExpireEarly) {
  const int64_t base_ms = kMemberExpiryBase * 1000;
  const vector<vector<string>> commands = {
      {"HEXPIRE", "hash", "1", "FIELDS", "1", "field"},
      {"FIELDEXPIRE", "hash", "1", "field"},
      {"HSETEX", "hash", "1", "field", "value"},
      {"HSETEX", "hash", "PX", "200", "FIELDS", "1", "field", "value"},
      {"HSETEX", "hash", "PXAT", absl::StrCat(base_ms + 1200), "FIELDS", "1", "field", "value"},
      {"HGETEX", "hash", "PX", "200", "FIELDS", "1", "field"},
      {"HGETEX", "hash", "PXAT", absl::StrCat(base_ms + 1200), "FIELDS", "1", "field"},
  };
  for (const auto& command : commands) {
    SCOPED_TRACE(PrintToString(command));
    Run({"DEL", "hash"});
    TEST_current_time_ms = base_ms + 850;
    Run({"HSET", "hash", "field", "value"});
    ASSERT_NE(Run(command).type, RespExpr::ERROR);

    // Every requested deadline lies after the next second boundary and rounds to base_ms + 2000.
    EXPECT_THAT(Run({"HPEXPIRETIME", "hash", "FIELDS", "1", "field"}),
                RespElementsAre(IntArg(base_ms + 2000)));
    AdvanceTime(150);
    EXPECT_EQ(Run({"HGET", "hash", "field"}), "value");
    TEST_current_time_ms = base_ms + 2000;
    EXPECT_THAT(Run({"HGET", "hash", "field"}), ArgType(RespExpr::NIL));
  }
}

TEST_F(HSetFamilyTest, HExpireNoSuchField) {
  EXPECT_EQ(CheckedInt({"HSET", "key", "k0", "v0"}), 1);
  EXPECT_THAT(Run({"HEXPIRE", "key", "10", "FIELDS", "2", "k0", "k1"}),
              RespArray(ElementsAre(IntArg(1), IntArg(-2))));
}

TEST_F(HSetFamilyTest, HExpireNoSuchKey) {
  EXPECT_THAT(Run({"HEXPIRE", "key", "10", "FIELDS", "2", "k0", "k1"}),
              RespArray(ElementsAre(IntArg(-2), IntArg(-2))));
}

TEST_F(HSetFamilyTest, HExpireNoAddNew) {
  Run({"HEXPIRE", "key", "10", "FIELDS", "1", "k0"});
  EXPECT_THAT(Run({"HGETALL", "key"}), RespArray(ElementsAre()));
}

TEST_F(HSetFamilyTest, HExpireWithNullChar) {
  string val_with_null("test\0test", 9);
  Run({"HSET", "hash", "field", val_with_null});
  string expected_val("test\0test", 9);
  EXPECT_EQ(ToSV(Run({"HGET", "hash", "field"}).GetBuf()), expected_val);
  Run({"HEXPIRE", "hash", "15", "FIELDS", "1", "field"});
  EXPECT_EQ(ToSV(Run({"HGET", "hash", "field"}).GetBuf()), expected_val);
}

TEST_F(HSetFamilyTest, HTtl) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;
  // Non-existent key returns -2 for all fields
  EXPECT_THAT(Run({"HTTL", "nokey", "FIELDS", "2", "f1", "f2"}),
              RespArray(ElementsAre(IntArg(-2), IntArg(-2))));

  // Fields without TTL return -1, non-existent fields return -2
  EXPECT_EQ(CheckedInt({"HSET", "key", "k0", "v0", "k1", "v1"}), 2);
  EXPECT_THAT(Run({"HTTL", "key", "FIELDS", "3", "k0", "k1", "nosuch"}),
              RespArray(ElementsAre(IntArg(-1), IntArg(-1), IntArg(-2))));

  // Set expiry and verify TTL
  EXPECT_THAT(Run({"HEXPIRE", "key", "10", "FIELDS", "1", "k0"}), RespElementsAre(IntArg(1)));
  EXPECT_THAT(Run({"HTTL", "key", "FIELDS", "2", "k0", "k1"}),
              RespArray(ElementsAre(IntArg(10), IntArg(-1))));

  // Advance time and verify TTL decreases
  AdvanceTime(3000);
  EXPECT_THAT(Run({"HTTL", "key", "FIELDS", "1", "k0"}), RespElementsAre(IntArg(7)));

  // Wrong type
  Run({"SET", "strkey", "val"});
  EXPECT_THAT(Run({"HTTL", "strkey", "FIELDS", "1", "f"}), ErrArg("WRONGTYPE"));

  // Syntax errors
  EXPECT_THAT(Run({"HTTL", "key", "1", "k0"}), ErrArg("Mandatory argument FIELDS"));
  EXPECT_THAT(Run({"HTTL", "key", "FIELDS", "2", "k0"}), ErrArg("numfields"));
}

TEST_F(HSetFamilyTest, HPExpireTime) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;  // member time_now == 0

  // Non-existent key returns -2 for all fields.
  EXPECT_THAT(Run({"HPEXPIRETIME", "nokey", "FIELDS", "2", "f1", "f2"}),
              RespArray(ElementsAre(IntArg(-2), IntArg(-2))));

  // Fields without TTL return -1, non-existent fields return -2.
  EXPECT_EQ(CheckedInt({"HSET", "key", "k0", "v0", "k1", "v1"}), 2);
  EXPECT_THAT(Run({"HPEXPIRETIME", "key", "FIELDS", "3", "k0", "k1", "nosuch"}),
              RespArray(ElementsAre(IntArg(-1), IntArg(-1), IntArg(-2))));

  // Set an expiry and verify the absolute Unix-ms timestamp.
  EXPECT_THAT(Run({"HEXPIRE", "key", "100", "FIELDS", "1", "k0"}), RespElementsAre(IntArg(1)));
  const int64_t expected_ms = (static_cast<int64_t>(kMemberExpiryBase) + 100) * 1000;
  EXPECT_THAT(Run({"HPEXPIRETIME", "key", "FIELDS", "2", "k0", "k1"}),
              RespArray(ElementsAre(IntArg(expected_ms), IntArg(-1))));

  // The absolute timestamp does not change as time passes.
  AdvanceTime(3000);
  EXPECT_THAT(Run({"HPEXPIRETIME", "key", "FIELDS", "1", "k0"}),
              RespElementsAre(IntArg(expected_ms)));

  // Wrong type.
  Run({"SET", "strkey", "val"});
  EXPECT_THAT(Run({"HPEXPIRETIME", "strkey", "FIELDS", "1", "f"}), ErrArg("WRONGTYPE"));

  // Syntax errors.
  EXPECT_THAT(Run({"HPEXPIRETIME", "key", "notfields", "1", "k0"}),
              ErrArg("Mandatory argument FIELDS"));
  EXPECT_THAT(Run({"HPEXPIRETIME", "key", "FIELDS", "2", "k0"}), ErrArg("numfields"));
  // A non-positive or non-integer numfields all report the same Redis message.
  EXPECT_THAT(Run({"HPEXPIRETIME", "key", "FIELDS", "0", "k0"}),
              ErrArg("Number of fields must be a positive integer"));
  EXPECT_THAT(Run({"HPEXPIRETIME", "key", "FIELDS", "-1", "k0"}),
              ErrArg("Number of fields must be a positive integer"));
  EXPECT_THAT(Run({"HPEXPIRETIME", "key", "FIELDS", "abc", "k0"}),
              ErrArg("Number of fields must be a positive integer"));

  EXPECT_THAT(Run({"HPEXPIRETIME", "key", "FIELDS", "1"}),
              ErrArg("The `numfields` parameter must match the number of arguments"));
}

TEST_F(HSetFamilyTest, HGetEx) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;  // member time_now == 0

  // Missing key -> array of nils.
  EXPECT_THAT(Run({"HGETEX", "nokey", "FIELDS", "2", "f1", "f2"}),
              RespArray(ElementsAre(ArgType(RespExpr::NIL), ArgType(RespExpr::NIL))));

  EXPECT_EQ(CheckedInt({"HSET", "key", "f1", "v1", "f2", "v2", "f3", "v3"}), 3);

  // No option: returns values and leaves the TTLs untouched.
  EXPECT_THAT(Run({"HGETEX", "key", "FIELDS", "3", "f1", "f2", "nosuch"}),
              RespArray(ElementsAre("v1", "v2", ArgType(RespExpr::NIL))));
  EXPECT_THAT(Run({"HTTL", "key", "FIELDS", "2", "f1", "f2"}),
              RespArray(ElementsAre(IntArg(-1), IntArg(-1))));

  // EX sets a relative TTL and still returns the value.
  EXPECT_THAT(Run({"HGETEX", "key", "EX", "100", "FIELDS", "1", "f1"}), RespElementsAre("v1"));
  EXPECT_EQ(Run({"FIELDTTL", "key", "f1"}).GetInt(), 100);

  // PX (milliseconds) rounds up to whole seconds.
  EXPECT_THAT(Run({"HGETEX", "key", "PX", "100000", "FIELDS", "1", "f2"}), RespElementsAre("v2"));
  EXPECT_EQ(Run({"FIELDTTL", "key", "f2"}).GetInt(), 100);

  // EXAT / PXAT (absolute) set a TTL relative to now.
  EXPECT_THAT(
      Run({"HGETEX", "key", "EXAT", absl::StrCat(kMemberExpiryBase + 200), "FIELDS", "1", "f1"}),
      RespElementsAre("v1"));
  EXPECT_EQ(Run({"FIELDTTL", "key", "f1"}).GetInt(), 200);
  EXPECT_THAT(Run({"HGETEX", "key", "PXAT", absl::StrCat((kMemberExpiryBase + 300) * 1000),
                   "FIELDS", "1", "f2"}),
              RespElementsAre("v2"));
  EXPECT_EQ(Run({"FIELDTTL", "key", "f2"}).GetInt(), 300);

  // PERSIST removes the TTL and returns the value.
  EXPECT_THAT(Run({"HGETEX", "key", "PERSIST", "FIELDS", "1", "f1"}), RespElementsAre("v1"));
  EXPECT_EQ(Run({"FIELDTTL", "key", "f1"}).GetInt(), -1);
  // PERSIST on a field without a TTL is a no-op.
  EXPECT_THAT(Run({"HGETEX", "key", "PERSIST", "FIELDS", "1", "f3"}), RespElementsAre("v3"));
  EXPECT_EQ(Run({"FIELDTTL", "key", "f3"}).GetInt(), -1);

  // A past PXAT (or EX/PX 0) returns the current value, then deletes the field.
  EXPECT_THAT(Run({"HGETEX", "key", "PXAT", "1", "FIELDS", "1", "f2"}), RespElementsAre("v2"));
  EXPECT_THAT(Run({"HEXISTS", "key", "f2"}), IntArg(0));
  EXPECT_THAT(Run({"HGETEX", "key", "EX", "0", "FIELDS", "1", "f3"}), RespElementsAre("v3"));
  EXPECT_THAT(Run({"HEXISTS", "key", "f3"}), IntArg(0));

  // A deadline exactly at now also expires the field; deleting the last field removes the key.
  EXPECT_THAT(
      Run({"HGETEX", "key", "PXAT", absl::StrCat(TEST_current_time_ms), "FIELDS", "1", "f1"}),
      RespElementsAre("v1"));
  EXPECT_THAT(Run({"EXISTS", "key"}), IntArg(0));

  // PERSIST on a listpack-encoded hash (no TTLs) just returns values.
  EXPECT_EQ(CheckedInt({"HSET", "lp", "a", "1", "b", "2"}), 2);
  EXPECT_THAT(Run({"HGETEX", "lp", "PERSIST", "FIELDS", "2", "a", "missing"}),
              RespArray(ElementsAre("1", ArgType(RespExpr::NIL))));
}

TEST_F(HSetFamilyTest, HGetExErrors) {
  EXPECT_EQ(CheckedInt({"HSET", "key", "f1", "v1"}), 1);

  // At most one expiry option is allowed. A second option is rejected by the OneOf parser as a
  // syntax error (Redis instead reports a misplaced-FIELDS error here — an accepted divergence).
  EXPECT_THAT(Run({"HGETEX", "key", "EX", "10", "PX", "10000", "FIELDS", "1", "f1"}),
              ErrArg("syntax error"));
  EXPECT_THAT(Run({"HGETEX", "key", "PERSIST", "EX", "10", "FIELDS", "1", "f1"}),
              ErrArg("syntax error"));
  EXPECT_THAT(Run({"HGETEX", "key", "EX", "10", "EX", "20", "FIELDS", "1", "f1"}),
              ErrArg("syntax error"));
  // An unknown token where an option/FIELDS is expected still yields the FIELDS error (like Redis).
  EXPECT_THAT(Run({"HGETEX", "key", "KEEPTTL", "FIELDS", "1", "f1"}),
              ErrArg("Mandatory argument FIELDS"));

  // Negative input is invalid even though zero and past deadlines are allowed.
  for (string_view type : {"EX", "PX", "EXAT", "PXAT"}) {
    EXPECT_THAT(Run({"HGETEX", "key", type, "-1", "FIELDS", "1", "f1"}),
                ErrArg("invalid expire time"));
    EXPECT_EQ(Run({"HGET", "key", "f1"}), "v1");
  }
  EXPECT_THAT(Run({"HGETEX", "key", "EX", "abc", "FIELDS", "1", "f1"}), ErrArg("not an integer"));

  // Out-of-range / overflow-inducing expiries are rejected (not UB) for every unit.
  EXPECT_THAT(Run({"HGETEX", "key", "PX", "9223372036854775807", "FIELDS", "1", "f1"}),
              ErrArg("invalid expire time"));
  EXPECT_THAT(Run({"HGETEX", "key", "PXAT", "9223372036854775807", "FIELDS", "1", "f1"}),
              ErrArg("invalid expire time"));
  EXPECT_THAT(Run({"HGETEX", "key", "EX", "9223372036854775807", "FIELDS", "1", "f1"}),
              ErrArg("invalid expire time"));
  EXPECT_THAT(Run({"HGETEX", "key", "EXAT", "9223372036854775807", "FIELDS", "1", "f1"}),
              ErrArg("invalid expire time"));
  // A far-future absolute timestamp beyond the hash-field TTL cap (kMaxExpireDeadlineSec, shared by
  // HEXPIRE/HSETEX) is rejected even though it does not overflow.
  EXPECT_THAT(Run({"HGETEX", "key", "EXAT", "9999999999", "FIELDS", "1", "f1"}),
              ErrArg("invalid expire time"));
  // Rounding absolute deadlines must not extend the relative TTL cap.
  EXPECT_THAT(
      Run({"HGETEX", "key", "PX", absl::StrCat(kMaxExpireDeadlineMs + 1), "FIELDS", "1", "f1"}),
      ErrArg("invalid expire time"));

  // Missing FIELDS keyword / numfields mismatch / numfields must be positive.
  EXPECT_THAT(Run({"HGETEX", "key", "notfields", "1", "f1"}), ErrArg("Mandatory argument FIELDS"));
  EXPECT_THAT(Run({"HGETEX", "key", "FIELDS", "2", "f1"}), ErrArg("numfields"));
  // A non-positive or non-integer numfields all report the same Redis message.
  EXPECT_THAT(Run({"HGETEX", "key", "FIELDS", "0", "f1"}),
              ErrArg("Number of fields must be a positive integer"));
  EXPECT_THAT(Run({"HGETEX", "key", "FIELDS", "-1", "f1"}),
              ErrArg("Number of fields must be a positive integer"));
  EXPECT_THAT(Run({"HGETEX", "key", "FIELDS", "abc", "f1"}),
              ErrArg("Number of fields must be a positive integer"));
  // An option placed after FIELDS is treated as a field name -> numfields mismatch.
  EXPECT_THAT(Run({"HGETEX", "key", "FIELDS", "1", "f1", "EX", "10"}), ErrArg("numfields"));

  EXPECT_THAT(Run({"HGETEX", "key", "FIELDS", "1"}),
              ErrArg("The `numfields` parameter must match the number of arguments"));

  // Wrong type.
  Run({"SET", "strkey", "val"});
  EXPECT_THAT(Run({"HGETEX", "strkey", "FIELDS", "1", "f"}), ErrArg("WRONGTYPE"));
}

TEST_F(HSetFamilyTest, HRandFieldNegativeCountBound) {
  // Regression: a negative COUNT (with-duplicates) must not size an allocation by its unbounded
  // magnitude. Magnitudes above kMaxRandCount are rejected at parse time, before any allocation;
  // valid magnitudes and positive counts are unaffected.
  Run({"HSET", "k", "a", "0"});

  // Over the bound -> rejected (no allocation, no OOM).
  EXPECT_THAT(Run({"hrandfield", "k", "-200000000"}),
              ErrArg("COUNT magnitude exceeds the maximum"));
  EXPECT_THAT(Run({"hrandfield", "k", "-" + std::to_string(dfly::kMaxRandCount + 1)}),
              ErrArg("COUNT magnitude exceeds the maximum"));
  // INT32_MIN previously hit abs() signed-overflow UB; now rejected, never a crash.
  EXPECT_THAT(Run({"hrandfield", "k", "-2147483648"}),
              ErrArg("COUNT magnitude exceeds the maximum"));
  // At the bound -> allowed (duplicates).
  EXPECT_THAT(Run({"hrandfield", "k", "-" + std::to_string(dfly::kMaxRandCount)}).GetVec(),
              SizeIs(dfly::kMaxRandCount));
  // A small negative COUNT still returns duplicates.
  EXPECT_THAT(Run({"hrandfield", "k", "-4"}).GetVec(), ElementsAre("a", "a", "a", "a"));
  // Positive COUNT stays clamped to the hash size and is never rejected.
  EXPECT_THAT(Run({"hrandfield", "k", "1000000"}).GetVec(), ElementsAre("a"));
}

TEST_F(HSetFamilyTest, RandomFieldAllExpired) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;
  for (int i = 0; i < 10; ++i) {
    EXPECT_EQ(CheckedInt({"HSETEX", "key", "10", absl::StrCat("k", i), "v"}), 1);
  }
  AdvanceTime(10'000);
  EXPECT_THAT(Run({"HRANDFIELD", "key"}), ArgType(RespExpr::NIL));
}

TEST_F(HSetFamilyTest, RandomField1NotExpired) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;
  for (int i = 0; i < 10; ++i) {
    EXPECT_EQ(CheckedInt({"HSETEX", "key", "10", absl::StrCat("k", i), "v"}), 1);
  }
  EXPECT_EQ(CheckedInt({"HSET", "key", "keep", "v"}), 1);

  AdvanceTime(10'000);
  EXPECT_THAT(Run({"HRANDFIELD", "key"}), "keep");
}

// Regression test for SIGSEGV in CmdHRandField when expired fields
// cause UpperBoundSize() > SizeSlow(). CmdHRandField uses UpperBoundSize()
// for actual_count but RandomPairsUnique uses SizeSlow(), returning fewer
// elements than the loop expects -> out-of-bounds access.
TEST_F(HSetFamilyTest, HRandFieldCountWithExpiredFields) {
  // Add fields with short TTL so they expire.
  for (int i = 0; i < 10; ++i) {
    EXPECT_EQ(CheckedInt({"HSETEX", "key", "1", absl::StrCat("k", i), "v"}), 1);
  }
  // Add one permanent field.
  EXPECT_EQ(CheckedInt({"HSET", "key", "keep", "v"}), 1);

  AdvanceTime(2000);

  // Request count=42 (positive) with expired fields.
  // UpperBoundSize()=11 but SizeSlow()=1. Must not crash.
  Run({"HRANDFIELD", "key", "42"});

  // With WITHVALUES.
  Run({"HRANDFIELD", "key", "42", "WITHVALUES"});
}

TEST_F(HSetFamilyTest, EmptyHashBug) {
  EXPECT_THAT(Run({"HSET", "foo", "a_field", "a_value"}), IntArg(1));
  EXPECT_THAT(Run({"HSETEX", "foo", "1", "b_field", "b_value"}), IntArg(1));
  EXPECT_THAT(Run({"HDEL", "foo", "a_field"}), IntArg(1));

  AdvanceTime(4000);

  EXPECT_THAT(Run({"HGETALL", "foo"}), RespArray(ElementsAre()));
  EXPECT_THAT(Run({"EXISTS", "foo"}), IntArg(0));
}

TEST_F(HSetFamilyTest, ScanAfterExpireSet) {
  EXPECT_THAT(Run({"HSET", "aset", "afield", "avalue"}), IntArg(1));
  EXPECT_THAT(Run({"HEXPIRE", "aset", "1", "FIELDS", "1", "afield"}), RespElementsAre(IntArg(1)));

  const auto resp = Run({"HSCAN", "aset", "0", "count", "100"});
  EXPECT_THAT(resp, ArrLen(2));

  const auto vec = StrArray(resp.GetVec()[1]);
  EXPECT_EQ(vec.size(), 2);

  EXPECT_THAT(vec, Contains("afield").Times(1));
  EXPECT_THAT(vec, Contains("avalue").Times(1));
}

TEST_F(HSetFamilyTest, KeyRemovedWhenEmpty) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;
  auto test_cmd = [&](const std::function<void()>& f, const std::string_view tag) {
    EXPECT_THAT(Run({"HSET", "a", "afield", "avalue"}), IntArg(1));
    EXPECT_THAT(Run({"HEXPIRE", "a", "1", "FIELDS", "1", "afield"}), RespElementsAre(IntArg(1)));
    AdvanceTime(1000);

    EXPECT_THAT(Run({"EXISTS", "a"}), IntArg(1));
    f();
    EXPECT_THAT(Run({"EXISTS", "a"}), IntArg(0)) << "failed when testing " << tag;
  };

  test_cmd([&] { EXPECT_THAT(Run({"HGET", "a", "afield"}), ArgType(RespExpr::NIL)); }, "HGET");
  test_cmd([&] { EXPECT_THAT(Run({"HGETALL", "a"}), RespArray(ElementsAre())); }, "HGETALL");
  test_cmd([&] { EXPECT_THAT(Run({"HDEL", "a", "afield"}), IntArg(0)); }, "HDEL");
  test_cmd([&] { EXPECT_THAT(Run({"HSCAN", "a", "0"}).GetVec()[0], "0"); }, "HSCAN");
  test_cmd(
      [&] {
        EXPECT_THAT(Run({"HMGET", "a", "afield"}), RespElementsAre(ArgType(RespExpr::NIL)));
      },
      "HMGET");
  test_cmd([&] { EXPECT_THAT(Run({"HEXISTS", "a", "afield"}), IntArg(0)); }, "HEXISTS");
  test_cmd([&] { EXPECT_THAT(Run({"HSTRLEN", "a", "afield"}), IntArg(0)); }, "HSTRLEN");
}

TEST_F(HSetFamilyTest, HRandFieldRespFormat) {
  absl::flat_hash_map<std::string, std::string> expected{
      {"a", "1"},
      {"b", "2"},
      {"c", "3"},
  };
  Run({"HELLO", "3"});
  EXPECT_THAT(Run({"HSET", "key", "a", "1", "b", "2", "c", "3"}), IntArg(3));
  auto resp = Run({"HRANDFIELD", "key", "3", "WITHVALUES"});
  EXPECT_THAT(resp, ArrLen(3));
  for (const auto& v : resp.GetVec()) {
    EXPECT_THAT(v, ArrLen(2));
    const auto& kv = v.GetVec();
    EXPECT_THAT(kv[0], AnyOf("a", "b", "c"));
    EXPECT_THAT(kv[1], expected[kv[0].GetView()]);
  }

  Run({"HELLO", "2"});
  resp = Run({"HRANDFIELD", "key", "3", "WITHVALUES"});
  EXPECT_THAT(resp, ArrLen(6));
  const auto& vec = resp.GetVec();
  for (size_t i = 0; i < vec.size(); i += 2) {
    EXPECT_THAT(vec[i], AnyOf("a", "b", "c"));
    EXPECT_THAT(vec[i + 1], expected[vec[i].GetView()]);
  }
}

// Regression: OpHTtl calls FieldExpireTime (which triggers lazy field expiry via
// StringMap::Find) but did not call DeleteIfEmpty afterward.  When all fields
// have expired, the hash stays in the DB with Size()==0.
TEST_F(HSetFamilyTest, HTtlDeletesEmptyHash) {
  Run({"HSETEX", "key", "1", "f1", "v1"});
  EXPECT_EQ(1, CheckedInt({"EXISTS", "key"}));

  AdvanceTime(2000);

  // HTTL triggers lazy expiry of f1; without the fix the hash remains as a zombie key.
  Run({"HTTL", "key", "FIELDS", "1", "f1"});

  // The key must have been removed.
  EXPECT_EQ(0, CheckedInt({"EXISTS", "key"}));
}

// Make sure no "Zombie Key": HEXPIRE with TTL 0 must delete the key
// if the hash becomes empty. If the key remains (zombie), saving the RDB or running
// commands like EXISTS against it may lead to crashes or other incorrect behavior.
TEST_F(HSetFamilyTest, HExpireZeroTTL_DeletesKey) {
  constexpr auto kRdbFile = "zombie_test.rdb";
  auto cleanup = absl::MakeCleanup([kRdbFile] { std::ignore = remove(kRdbFile); });
  Run({"HSET", "zombie", "f", "v"});
  auto resp = Run({"HEXPIRE", "zombie", "0", "FIELDS", "1", "f"});
  EXPECT_THAT(resp, RespElementsAre(IntArg(2)));
  EXPECT_EQ(0, CheckedInt({"EXISTS", "zombie"}));
  EXPECT_EQ(Run({"SAVE", "RDB", kRdbFile}), "OK");
}

// HINCRBYFLOAT with NaN on a non-existing key must not create a zombie empty hash.
// Before the fix, the key was left in the DB with an empty listpack, causing HRANDFIELD
// to crash with CHECK(lplen > 0 && lplen % 2 == 0).
TEST_F(HSetFamilyTest, HIncrByFloatNaNDoesNotCreateKey) {
  EXPECT_THAT(Run({"HINCRBYFLOAT", "key", "field", "nan"}), ErrArg("not a valid float"));
  EXPECT_THAT(Run({"HINCRBYFLOAT", "key", "field", "inf"}),
              ErrArg("increment would produce NaN or Infinity"));
  EXPECT_EQ(0, CheckedInt({"EXISTS", "key"}));
  EXPECT_THAT(Run({"HRANDFIELD", "key"}), ArgType(RespExpr::NIL));
}

// SHRINK uses FindReadOnly but mutates the DenseSet (bucket array + links).
// When ShrinkBucket consolidates live items into fewer buckets, the number of
// internal links can increase, raising MallocUsed() above the tracked
// obj_memory_usage.  The next FindMutable then hits
//   DCHECK_GE(obj_memory_usage, MallocUsed())
// because obj_memory_usage was never updated by SHRINK.
TEST_P(HSetFamilyMapImplTest, ShrinkMemoryAccountingHash) {
  ASSERT_EQ(g_use_oah_map, GetParam());
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  // Phase 1: Grow the table to a large bucket count by adding many fields. OAH's 200% overload
  // factor needs more inserts to grow beyond the target it will choose for the 10 surviving fields.
  const int initial_fields = g_use_oah_map ? 200 : 60;
  const int fields_to_remove = initial_fields - 10;
  for (int i = 0; i < initial_fields; i++) {
    Run({"HSETEX", "h1", i < fields_to_remove ? "1" : "1000", absl::StrCat("temp", i),
         absl::StrCat("v", i)});
  }

  // Phase 2: Reap most fields through lookups, retaining capacity for explicit SHRINK. HDEL would
  // auto-shrink an OAHMap.
  AdvanceTime(2000);
  for (int i = 0; i < fields_to_remove; i++) {
    Run({"HEXISTS", "h1", absl::StrCat("temp", i)});
  }

  // Phase 3: Add fields with short TTL that will expire.
  for (int i = 0; i < 10; i++) {
    Run({"HSETEX", "h1", "1", absl::StrCat("exp", i), absl::StrCat("v", i)});
  }
  // 20 total (10 long + 10 short).

  // Phase 4: Expire the short-TTL fields.
  AdvanceTime(2000);

  // Compaction must reduce the much larger bucket array.
  int64_t shrink_result = CheckedInt({"SHRINK", "h1"});
  EXPECT_GT(shrink_result, 0) << "SHRINK must actually shrink the hash";

  // The write triggers FindMutable → DCHECK.  Must not crash.
  Run({"HDEL", "h1", absl::StrCat("temp", fields_to_remove)});
  Run({"HGETALL", "h1"});  // Expire OAH fields through regular access.
  EXPECT_EQ(9, CheckedInt({"HLEN", "h1"}));
}

// Covers the dense-map paths: listpack conversion, lookups, updates, scans and random picks.
TEST_P(HSetFamilyMapImplTest, DenseMapCommands) {
  ASSERT_EQ(g_use_oah_map, GetParam());
  const string large(256, 'v');
  EXPECT_EQ(2, CheckedInt({"HSET", "h", "a", "1", "c", "2.5"}));
  EXPECT_THAT(Run({"DEBUG", "OBJECT", "h"}).GetString(), HasSubstr("encoding:listpack"));
  EXPECT_EQ(1, CheckedInt({"HSET", "h", "b", large}));
  EXPECT_THAT(Run({"DEBUG", "OBJECT", "h"}).GetString(), HasSubstr("encoding:dense_set"));

  EXPECT_EQ(Run({"HGET", "h", "b"}), large);
  EXPECT_THAT(Run({"HMGET", "h", "a", "nosuch", "c"}),
              RespElementsAre("1", ArgType(RespExpr::NIL), "2.5"));
  EXPECT_EQ(0, CheckedInt({"HSETNX", "h", "a", "x"}));
  EXPECT_EQ(5, CheckedInt({"HINCRBY", "h", "a", "4"}));
  EXPECT_EQ(Run({"HINCRBYFLOAT", "h", "c", "1"}), "3.5");
  EXPECT_EQ(256, CheckedInt({"HSTRLEN", "h", "b"}));
  EXPECT_EQ(1, CheckedInt({"HDEL", "h", "b"}));
  EXPECT_EQ(0, CheckedInt({"HEXISTS", "h", "b"}));
  EXPECT_THAT(StrArray(Run({"HGETALL", "h"})), UnorderedElementsAre("a", "5", "c", "3.5"));

  constexpr size_t kFields = 300;
  for (size_t i = 0; i < kFields; ++i) {
    Run({"HSET", "h", absl::StrCat("f", i), absl::StrCat("v", i)});
  }
  EXPECT_EQ(kFields + 2, CheckedInt({"HLEN", "h"}));

  absl::flat_hash_map<string, string> scanned;
  string cursor = "0";
  do {
    auto resp = Run({"HSCAN", "h", cursor, "COUNT", "50"});
    ASSERT_THAT(resp, ArrLen(2));
    cursor = resp.GetVec()[0].GetString();
    auto kv = StrArray(resp.GetVec()[1]);
    ASSERT_EQ(kv.size() % 2, 0u);
    for (size_t i = 0; i < kv.size(); i += 2)
      scanned[kv[i]] = kv[i + 1];
  } while (cursor != "0");
  EXPECT_EQ(scanned.size(), kFields + 2);
  EXPECT_EQ(scanned["a"], "5");
  EXPECT_EQ(scanned["f123"], "v123");

  auto picks = StrArray(Run({"HRANDFIELD", "h", "20", "WITHVALUES"}));
  ASSERT_EQ(picks.size(), 40u);
  absl::flat_hash_set<string> unique_fields;
  for (size_t i = 0; i < picks.size(); i += 2) {
    EXPECT_THAT(scanned, Contains(Pair(picks[i], picks[i + 1])));
    unique_fields.insert(picks[i]);
  }
  EXPECT_EQ(unique_fields.size(), 20u);
  EXPECT_THAT(Run({"HRANDFIELD", "h", "-500"}), ArrLen(500));
}

// Covers field TTL updates, snapshot round trips and removal of a hash whose fields all expired.
TEST_P(HSetFamilyMapImplTest, DenseMapFieldExpiry) {
  ASSERT_EQ(g_use_oah_map, GetParam());

  // Needed for DEBUG RELOAD.
  InitWithDbFilename();
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  EXPECT_EQ(2, CheckedInt({"HSETEX", "h", "100", "f1", "v1", "f2", "v2"}));
  EXPECT_THAT(Run({"DEBUG", "OBJECT", "h"}).GetString(), HasSubstr("encoding:dense_set"));
  EXPECT_EQ(1, CheckedInt({"HSET", "h", "keep", "v"}));
  EXPECT_THAT(Run({"HEXPIRE", "h", "10", "FIELDS", "1", "keep"}), RespElementsAre(IntArg(1)));
  EXPECT_THAT(Run({"HGETEX", "h", "PERSIST", "FIELDS", "1", "keep"}), RespElementsAre("v"));
  EXPECT_THAT(Run({"HTTL", "h", "FIELDS", "3", "f1", "f2", "keep"}),
              RespElementsAre(IntArg(100), IntArg(100), IntArg(-1)));

  EXPECT_EQ(Run({"DEBUG", "RELOAD"}), "OK");
  EXPECT_THAT(Run({"DEBUG", "OBJECT", "h"}).GetString(), HasSubstr("encoding:dense_set"));
  EXPECT_THAT(Run({"HTTL", "h", "FIELDS", "3", "f1", "f2", "keep"}),
              RespElementsAre(IntArg(100), IntArg(100), IntArg(-1)));

  AdvanceTime(101'000);
  EXPECT_THAT(Run({"HGETALL", "h"}), RespElementsAre("keep", "v"));
  EXPECT_EQ(1, CheckedInt({"HLEN", "h"}));

  EXPECT_THAT(Run({"HEXPIRE", "h", "1", "FIELDS", "1", "keep"}), RespElementsAre(IntArg(1)));
  AdvanceTime(2000);
  EXPECT_THAT(Run({"HRANDFIELD", "h"}), ArgType(RespExpr::NIL));
  EXPECT_EQ(0, CheckedInt({"EXISTS", "h"}));
}

}  // namespace dfly
