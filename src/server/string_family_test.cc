// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//
#include <absl/cleanup/cleanup.h>
#include <absl/flags/reflection.h>

#include <random>
#include <utility>

#include "base/flags.h"
#include "base/gtest.h"
#include "base/logging.h"
#include "core/memory_accounting.h"
#include "facade/facade_test.h"
#include "facade/reply_builder.h"
#include "facade/string_socket.h"
#include "server/conn_context.h"
#include "server/engine_shard_set.h"
#include "server/error.h"
#include "server/journal/journal.h"
#include "server/test_utils.h"
#include "server/transaction.h"

ABSL_DECLARE_FLAG(bool, enable_scope_based_mem_track);

using namespace testing;
using namespace std;
using namespace util;
using absl::StrCat;

constexpr char kShard0Key[] = "b";
constexpr char kShard1Key[] = "x";
constexpr char kShard1AltKey[] = "y";
constexpr char kShard1AltKey2[] = "a";

namespace dfly {

class StringFamilyTest : public BaseFamilyTest {
 protected:
  void SetUp() override {
    absl::SetFlag(&FLAGS_enable_scope_based_mem_track, true);
    BaseFamilyTest::SetUp();
  }

 private:
  absl::FlagSaver flag_saver_;
};

vector<int64_t> ToIntArr(const RespExpr& e) {
  vector<int64_t> res;
  CHECK_EQ(e.type, RespExpr::ARRAY);
  const RespVec* vec = get<RespVec*>(e.u);
  for (auto a : *vec) {
    int64_t val;
    std::string_view s = ToSV(a.GetBuf());
    CHECK(absl::SimpleAtoi(s, &val)) << s;
    res.push_back(val);
  }

  return res;
}

TEST_F(StringFamilyTest, SetGet) {
  EXPECT_EQ(Run({"set", "key", "val"}), "OK");
  EXPECT_EQ(Run({"get", "key"}), "val");
  EXPECT_EQ(Run({"set", "key1", "1"}), "OK");
  EXPECT_EQ(Run({"get", "key1"}), "1");
  EXPECT_EQ(Run({"set", "key", "2"}), "OK");
  EXPECT_EQ(Run({"get", "key"}), "2");
  EXPECT_THAT(Run({"get", "key3"}), ArgType(RespExpr::NIL));

  auto metrics = GetMetrics();
  EXPECT_EQ(7, metrics.coordinator_stats.tx_normal_cnt);
  EXPECT_EQ(3, metrics.events.hits);
  EXPECT_EQ(1, metrics.events.misses);
  EXPECT_EQ(3, metrics.events.mutations);
}

TEST_F(StringFamilyTest, Incr) {
  ASSERT_EQ(Run({"set", "key", "0"}), "OK");
  ASSERT_THAT(Run({"incr", "key"}), IntArg(1));

  ASSERT_EQ(Run({"set", "key1", "123456789"}), "OK");
  ASSERT_THAT(Run({"incrby", "key1", "0"}), IntArg(123456789));

  ASSERT_EQ(Run({"set", "key1", "-123456789"}), "OK");
  ASSERT_THAT(Run({"incrby", "key1", "0"}), IntArg(-123456789));

  ASSERT_EQ(Run({"set", "key1", "   -123  "}), "OK");
  ASSERT_THAT(Run({"incrby", "key1", "1"}), ErrArg("ERR value is not an integer"));

  ASSERT_THAT(Run({"incrby", "ne", "0"}), IntArg(0));
  ASSERT_THAT(Run({"decrby", "a", "-9223372036854775808"}), ErrArg("overflow"));
  auto metrics = GetMetrics();
  EXPECT_EQ(9, metrics.events.mutations);
  EXPECT_EQ(0, metrics.events.misses);
  EXPECT_EQ(0, metrics.events.hits);
}

TEST_F(StringFamilyTest, Append) {
  Run({"setex", "key", "100", "val"});
  EXPECT_THAT(Run({"ttl", "key"}), IntArg(100));

  EXPECT_THAT(Run({"append", "key", "bar"}), IntArg(6));
  EXPECT_THAT(Run({"ttl", "key"}), IntArg(100));
}

TEST_F(StringFamilyTest, Expire) {
  ASSERT_EQ(Run({"set", "key", "val", "PX", "20"}), "OK");

  AdvanceTime(10);
  EXPECT_EQ(Run({"get", "key"}), "val");

  AdvanceTime(10);

  EXPECT_THAT(Run({"get", "key"}), ArgType(RespExpr::NIL));

  ASSERT_THAT(Run({"set", "i", "1", "PX", "10"}), "OK");
  ASSERT_THAT(Run({"incr", "i"}), IntArg(2));

  AdvanceTime(10);
  ASSERT_THAT(Run({"incr", "i"}), IntArg(1));
}

TEST_F(StringFamilyTest, Keepttl) {
  ASSERT_EQ(Run({"set", "key", "val", "EX", "100"}), "OK");
  ASSERT_EQ(Run({"set", "key", "val"}), "OK");
  auto resp = Run({"ttl", "key"});
  auto actual = get<int64_t>(resp.u);
  ASSERT_EQ(actual, -1);

  resp = Run({"set", "key", "val", "EX", "200"});
  ASSERT_EQ(Run({"set", "key", "val", "KEEPTTL"}), "OK");

  resp = Run({"ttl", "key"});
  actual = get<int64_t>(resp.u);

  EXPECT_TRUE(actual > 0 && actual <= 200);
}

TEST_F(StringFamilyTest, SetOptionsSyntaxError) {
  auto TEST_current_time_s = TEST_current_time_ms / 1000;

  EXPECT_THAT(Run({"set", "key", "val", "EX", "1030", "PX", "1030"}), ErrArg("ERR syntax error"));
  EXPECT_THAT(
      Run({"set", "key", "val", "EX", "1030", "EXAT", absl::StrCat(TEST_current_time_s + 1030)}),
      ErrArg("ERR syntax error"));
  EXPECT_THAT(
      Run({"set", "key", "val", "EX", "1030", "PXAT", absl::StrCat(TEST_current_time_ms + 1030)}),
      ErrArg("ERR syntax error"));

  EXPECT_THAT(Run({"set", "key", "val", "PX", "1030", "EX", "1030"}), ErrArg("ERR syntax error"));
  EXPECT_THAT(
      Run({"set", "key", "val", "PX", "1030", "EXAT", absl::StrCat(TEST_current_time_s + 1030)}),
      ErrArg("ERR syntax error"));
  EXPECT_THAT(
      Run({"set", "key", "val", "PX", "1030", "PXAT", absl::StrCat(TEST_current_time_ms + 1030)}),
      ErrArg("ERR syntax error"));
  EXPECT_THAT(
      Run({"set", "key", "val", "EXAT", absl::StrCat(TEST_current_time_s + 1030), "EX", "1030"}),
      ErrArg("ERR syntax error"));
  EXPECT_THAT(
      Run({"set", "key", "val", "EXAT", absl::StrCat(TEST_current_time_s + 1030), "PX", "1030"}),
      ErrArg("ERR syntax error"));
  EXPECT_THAT(Run({"set", "key", "val", "EXAT", absl::StrCat(TEST_current_time_s + 1030), "PXAT",
                   absl::StrCat(TEST_current_time_ms + 1030)}),
              ErrArg("ERR syntax error"));

  EXPECT_THAT(
      Run({"set", "key", "val", "PXAT", absl::StrCat(TEST_current_time_ms + 1030), "EX", "1030"}),
      ErrArg("ERR syntax error"));
  EXPECT_THAT(
      Run({"set", "key", "val", "PXAT", absl::StrCat(TEST_current_time_ms + 1030), "PX", "1030"}),
      ErrArg("ERR syntax error"));
  EXPECT_THAT(Run({"set", "key", "val", "PXAT", absl::StrCat(TEST_current_time_ms + 1030), "EXAT",
                   absl::StrCat(TEST_current_time_s + 1030)}),
              ErrArg("ERR syntax error"));

  EXPECT_THAT(Run({"set", "key", "val", "EX", "1030", "KEEPTTL"}), ErrArg("ERR syntax error"));
  EXPECT_THAT(Run({"set", "key", "val", "PX", "1030", "KEEPTTL"}), ErrArg("ERR syntax error"));
  EXPECT_THAT(
      Run({"set", "key", "val", "EXAT", absl::StrCat(TEST_current_time_s + 1030), "KEEPTTL"}),
      ErrArg("ERR syntax error"));
  EXPECT_THAT(
      Run({"set", "key", "val", "PXAT", absl::StrCat(TEST_current_time_ms + 1030), "KEEPTTL"}),
      ErrArg("ERR syntax error"));

  EXPECT_THAT(Run({"set", "key", "val", "KEEPTTL", "PX", "1030"}), ErrArg("ERR syntax error"));
  EXPECT_THAT(
      Run({"set", "key", "val", "KEEPTTL", "PXAT", absl::StrCat(TEST_current_time_ms + 1030)}),
      ErrArg("ERR syntax error"));
  EXPECT_THAT(Run({"set", "key", "val", "KEEPTTL", "EX", "1030"}), ErrArg("ERR syntax error"));
  EXPECT_THAT(
      Run({"set", "key", "val", "KEEPTTL", "EXAT", absl::StrCat(TEST_current_time_s + 1030)}),
      ErrArg("ERR syntax error"));

  EXPECT_THAT(Run({"set", "key", "val", "NX", "XX"}), ErrArg("ERR syntax error"));
  EXPECT_THAT(Run({"set", "key", "val", "XX", "NX"}), ErrArg("ERR syntax error"));
  EXPECT_THAT(Run({"set", "key", "val", "TH"}), ErrArg("ERR syntax error"));
  EXPECT_THAT(Run({"set", "key", "val", "TH", "HOT"}), ErrArg("ERR syntax error"));
  EXPECT_THAT(Run({"set", "key", "val", "TH", "COOL", "TH", "COLD"}), ErrArg("ERR syntax error"));

  EXPECT_THAT(Run({"set", "key", "val", "PX", "9223372036854775800"}),
              ErrArg("invalid expire time"));
  EXPECT_THAT(Run({"SET", "foo", "bar", "EX", "18446744073709561"}), ErrArg("invalid expire time"));
}

TEST_F(StringFamilyTest, Set) {
  auto resp = Run({"set", "foo", "bar", "XX"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL));

  resp = Run({"set", "foo", "bar", "NX"});
  ASSERT_THAT(resp, "OK");
  resp = Run({"set", "foo", "bar", "NX"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL));

  resp = Run({"set", "foo", "bar", "xx"});
  ASSERT_THAT(resp, "OK");

  resp = Run({"set", "foo", "bar", "ex", "abc"});
  ASSERT_THAT(resp, ErrArg(kInvalidIntErr));

  resp = Run({"set", "foo", "bar", "ex", "-1"});
  ASSERT_THAT(resp, ErrArg("invalid expire time"));

  resp = Run({"set", "foo", "bar", "ex", "1"});
  ASSERT_THAT(resp, "OK");

  ASSERT_THAT(Run({"sadd", "s1", "1"}), IntArg(1));
  ASSERT_THAT(Run({"set", "s1", "2"}), "OK");
}

TEST_F(StringFamilyTest, SetHugeKey) {
  const string key(36000000, 'b');
  auto resp = Run({"set", key, "1"});
  ASSERT_THAT(resp, "OK");
  Run({"del", key});
}

TEST_F(StringFamilyTest, MSetLong) {
  vector<string> command({"mset"});
  for (unsigned i = 0; i < 12000; ++i) {
    command.push_back(StrCat("key", i));
    command.push_back(StrCat("val", i));
  }
  auto resp = Run(absl::MakeSpan(command));
  EXPECT_EQ(resp, "OK");
}

TEST_F(StringFamilyTest, MGetSet) {
  Run({"mset", "z", "0"});         // single key
  auto resp = Run({"mget", "z"});  // single key
  EXPECT_THAT(resp, RespElementsAre("0"));

  Run({"mset", kShard1Key, "0", kShard0Key, "0"});

  ASSERT_EQ(2, GetDebugInfo("IO0").shards_count);

  auto mget_fb = pp_->at(0)->LaunchFiber([&] {
    for (size_t i = 0; i < 1000; ++i) {
      RespExpr resp = Run({"mget", kShard0Key, kShard1Key});
      ASSERT_THAT(resp, ArrLen(2));
      auto ivec = ToIntArr(resp);

      ASSERT_GE(ivec[1], ivec[0]);
    }
  });

  auto set_fb = pp_->at(1)->LaunchFiber([&] {
    for (size_t i = 1; i < 2000; ++i) {
      Run({"set", kShard1Key, StrCat(i)});
      Run({"set", kShard0Key, StrCat(i)});
    }
  });

  mget_fb.Join();
  set_fb.Join();
}

TEST_F(StringFamilyTest, MGetCachingModeBug2276) {
  absl::FlagSaver fs;
  SetTestFlag("cache_mode", "true");
  ResetService();
  Run({"debug", "populate", "18000", "key", "32", "RAND"});

  // Scan starts traversing the database, because we populated the database with lots of items we
  // assume that scan will return items from the same bucket that reside next to each other.
  auto resp = Run({"scan", "0"});
  ASSERT_THAT(resp, ArrLen(2));
  StringVec vec = StrArray(resp.GetVec()[1]);
  ASSERT_GE(vec.size(), 10);

  resp = Run({"info", "stats"});
  EXPECT_EQ(InfoReply(resp.GetString()).GetInt("bump_ups"), 0);

  auto mget_resp = StrArray(Run(
      {"mget", vec[0], vec[1], vec[2], vec[3], vec[4], vec[5], vec[6], vec[7], vec[8], vec[9]}));

  resp = Run({"info", "stats"});
  size_t bumps1 = InfoReply(resp.GetString()).GetInt("bump_ups");

  EXPECT_GE(bumps1, 0);
  EXPECT_LE(bumps1, 10);

  for (int i = 0; i < 10; ++i) {
    auto get_resp = Run({"get", vec[i]});
    EXPECT_EQ(get_resp, mget_resp[i]);
  }

  resp = Run({"info", "stats"});
  size_t bumps2 = InfoReply(resp.GetString()).GetInt("bump_ups");
  EXPECT_GT(bumps2, bumps1);
}

TEST_F(StringFamilyTest, MGetCachingModeBug2465) {
  absl::FlagSaver fs;
  SetTestFlag("cache_mode", "true");
  ResetService();
  ASSERT_EQ(Run({"debug", "populate", "18000", "key", "32", "RAND"}), "OK");

  // Find a regular bucket with three occupied slots so the key in slot 2 can bump twice.
  auto [first, third] = shard_set->Await(0, [] {
    auto* table = namespaces->GetDefaultNamespace().GetDbSlice(0).GetTables(0);
    pair<string, string> keys;
    auto find_adjacent = [&](PrimeTable::bucket_iterator it) {
      if (it.bucket_id() >= PrimeTable::kBucketNum || it.slot_id() != 0)
        return;

      auto next = it;
      ++next;
      if (next.is_done() || next.slot_id() != 1)
        return;

      ++next;
      if (!next.is_done() && next.slot_id() == 2)
        keys = {it->first.ToString(), next->first.ToString()};
    };

    PrimeTable::Cursor cursor;
    do {
      cursor = table->TraverseBuckets(cursor, find_adjacent);
    } while (cursor && keys.second.empty());
    return keys;
  });
  ASSERT_FALSE(third.empty()) << "No regular bucket with keys in slots 0 through 2";

  auto bump_ups = [&] { return InfoReply(Run({"info", "stats"}).GetString()).GetInt("bump_ups"); };
  auto expect_slot = [&](string_view key, unsigned slot) {
    EXPECT_THAT(Run({"debug", "object", key}).GetString(), HasSubstr(StrCat(" slot:", slot, " ")));
  };

  EXPECT_EQ(bump_ups(), 0);

  // Multiple references to the same key in one MGET trigger a single bump.
  auto values = StrArray(Run({"mget", third, third, third}));
  expect_slot(third, 1);
  EXPECT_EQ(bump_ups(), 1);

  auto resp = Run({"get", third});
  ASSERT_THAT(resp, ArgType(RespExpr::STRING));
  string value = resp.GetString();
  EXPECT_THAT(values, ElementsAre(value, value, value));
  expect_slot(third, 0);
  EXPECT_EQ(bump_ups(), 2);

  EXPECT_THAT(Run({"del", third}), IntArg(1));
  EXPECT_EQ(bump_ups(), 2);

  EXPECT_THAT(Run({"get", first}), ArgType(RespExpr::STRING));
  expect_slot(first, 1);
  EXPECT_EQ(bump_ups(), 2);
}

TEST_F(StringFamilyTest, MSetGet) {
  Run({"mset", kShard1Key, "0", kShard1AltKey, "0", kShard1AltKey2, "0", kShard0Key, "0"});
  ASSERT_EQ(2, GetDebugInfo().shards_count);

  Run({"mset", kShard1Key, "0", kShard1AltKey, "0"});
  ASSERT_EQ(1, GetDebugInfo().shards_count);

  Run({"mset", kShard1Key, "1", kShard0Key, "5", kShard1Key, "0"});
  ASSERT_EQ(2, GetDebugInfo().shards_count);

  int64_t val = CheckedInt({"get", kShard1Key});
  EXPECT_EQ(0, val);

  val = CheckedInt({"get", kShard0Key});
  EXPECT_EQ(5, val);

  auto mset_fb = pp_->at(0)->LaunchFiber([&] {
    for (size_t i = 0; i < 1000; ++i) {
      RespExpr resp = Run({"mset", kShard1Key, StrCat(i), kShard0Key, StrCat(i)});
      ASSERT_EQ(resp, "OK") << i;
    }
  });

  // A problematic order when mset is not atomic: set x, get x, get b (old), set b
  auto get_fb = pp_->at(2)->LaunchFiber([&] {
    for (size_t i = 0; i < 1000; ++i) {
      int64_t x = CheckedInt({"get", kShard1Key});
      int64_t z = CheckedInt({"get", kShard0Key});

      ASSERT_LE(x, z) << "Inconsistency at " << i;
    }
  });

  mset_fb.Join();
  get_fb.Join();
}

TEST_F(StringFamilyTest, MSetDel) {
  auto mset_fb = pp_->at(0)->LaunchFiber([&] {
    for (size_t i = 0; i < 1000; ++i) {
      Run({"mset", "x", "0", "z", "0"});
    }
  });

  auto del_fb = pp_->at(2)->LaunchFiber([&] {
    for (size_t i = 0; i < 1000; ++i) {
      CheckedInt({"del", "x", "z"});
    }
  });

  mset_fb.Join();
  del_fb.Join();
}

TEST_F(StringFamilyTest, IntKey) {
  Run({"mset", "1", "1", "-1000", "-1000"});
  auto resp = Run({"get", "1"});
  ASSERT_THAT(resp, "1");
}

TEST_F(StringFamilyTest, SingleShard) {
  Run({"mset", kShard1Key, "1", kShard1AltKey, "1"});
  ASSERT_EQ(1, GetDebugInfo("IO0").shards_count);

  Run({"mget", kShard1Key, kShard1AltKey, kShard0Key});
  ASSERT_EQ(2, GetDebugInfo("IO0").shards_count);

  auto resp = Run({"mget", kShard1Key, kShard1AltKey});
  ASSERT_EQ(1, GetDebugInfo("IO0").shards_count);
  ASSERT_THAT(ToIntArr(resp), ElementsAre(1, 1));

  auto mset_fb = pp_->at(0)->LaunchFiber([&] {
    for (size_t i = 0; i < 100; ++i) {
      Run({"mset", kShard1Key, "0", kShard1AltKey, "0"});
    }
  });

  // Specially multiple shards to avoid fast-path.
  auto mget_fb = pp_->at(1)->LaunchFiber([&] {
    for (size_t i = 0; i < 100; ++i) {
      Run({"mget", kShard1Key, kShard0Key, kShard1AltKey});
    }
  });
  mset_fb.Join();
  mget_fb.Join();
}

TEST_F(StringFamilyTest, MSetIncr) {
  /*  serializable orders
   init: x=z=0

   mset x=z=1
   mset, incr x, incr z = 2, 2
   incr x, mset, incr z = 1, 2
   incr x, incr z, mset = 1, 1
*/

  /* unserializable scenario when mset is not atomic with respect to incr x
      set x, incr x, incr z, set z = 2, 1
    */

  Run({"mset", "a", "0", "b", "0", "c", "0"});
  ASSERT_EQ(2, GetDebugInfo("IO0").shards_count);

  auto mset_fb = pp_->at(0)->LaunchFiber([&] {
    for (size_t i = 1; i < 1000; ++i) {
      string base = StrCat(i * 900);
      auto resp = Run({"mset", "b", base, "a", base, "c", base});
      ASSERT_EQ(resp, "OK");
    }
  });

  auto get_fb = pp_->at(1)->LaunchFiber([&] {
    for (unsigned j = 0; j < 900; ++j) {
      int64_t a = CheckedInt({"incr", "a"});
      int64_t b = CheckedInt({"incr", "b"});
      ASSERT_LE(a, b);

      int64_t c = CheckedInt({"incr", "c"});
      if (a > c) {
        LOG(ERROR) << "Consistency error ";
      }
      ASSERT_LE(a, c);
    }
  });
  mset_fb.Join();
  get_fb.Join();
}

TEST_F(StringFamilyTest, SetEx) {
  ASSERT_EQ(Run({"setex", "key", "1", "val"}), "OK");
  ASSERT_EQ(Run({"setex", "key", "10", "val"}), "OK");
  ASSERT_THAT(Run({"ttl", "key"}), IntArg(10));
  ASSERT_THAT(Run({"setex", "key", "0", "val"}), ErrArg("invalid expire time"));
  ASSERT_EQ(Run({"setex", "key", StrCat(5 * 365 * 24 * 3600), "val"}), "OK");
  ASSERT_THAT(Run({"setex", "key", StrCat(1 << 30), "val"}), "OK");
  ASSERT_THAT(Run({"ttl", "key"}), IntArg(kMaxExpireDeadlineSec));
  ASSERT_THAT(Run({"SETEX", "foo", "18446744073709561", "bar"}), ErrArg("invalid expire time"));
  ASSERT_EQ(Run({"PSETEX", "key", StrCat(kMaxExpireDeadlineMs + 1), "val"}), "OK");
  EXPECT_THAT(Run({"PTTL", "key"}), IntArg(kMaxExpireDeadlineMs));
}

TEST_F(StringFamilyTest, Range) {
  Run({"set", "key1", "Hello World"});
  EXPECT_EQ(Run({"getrange", "key1", "5", "3"}), "");

  Run({"SETRANGE", "key1", "6", "Earth"});
  EXPECT_EQ(Run({"get", "key1"}), "Hello Earth");

  Run({"SETRANGE", "key2", "2", "Earth"});
  EXPECT_EQ(Run({"get", "key2"}), string_view("\000\000Earth", 7));

  Run({"SETRANGE", "key3", "0", ""});
  EXPECT_EQ(0, CheckedInt({"exists", "key3"}));

  Run({"SETRANGE", "key3", "0", "abc"});
  EXPECT_EQ(1, CheckedInt({"exists", "key3"}));

  Run({"SET", "key3", "123"});
  EXPECT_EQ(Run({"getrange", "key3", "2", "3"}), "3");
  EXPECT_EQ(Run({"getrange", "key3", "3", "3"}), "");
  EXPECT_EQ(Run({"getrange", "key3", "4", "5"}), "");

  Run({"SET", "num", "1234"});
  EXPECT_EQ(Run({"getrange", "num", "3", "5000"}), "4");
  EXPECT_EQ(Run({"getrange", "num", "-5000", "10000"}), "1234");

  Run({"SET", "key4", "1"});
  EXPECT_EQ(Run({"getrange", "key4", "-1", "-2"}), "");
  EXPECT_EQ(Run({"getrange", "key4", "0", "-2"}), "1");

  EXPECT_EQ(CheckedInt({"SETRANGE", "key5", "1", ""}), 0);
  EXPECT_EQ(Run({"GET", "key5"}).type, facade::RespExpr::NIL);

  EXPECT_EQ(CheckedInt({"SETRANGE", "num", "6", ""}), 4);
  EXPECT_EQ(Run({"GET", "num"}), "1234");

  // we support only 256MB string so this test is failed now
  // EXPECT_THAT(CheckedInt({"SETRANGE", "", "268435456", "0"}), 268435457);
}

TEST_F(StringFamilyTest, IncrByFloat) {
  Run({"SET", "nonum", "  11"});
  auto resp = Run({"INCRBYFLOAT", "nonum", "1.0"});
  EXPECT_THAT(resp, ErrArg("not a valid float"));

  Run({"SET", "inf", "+inf"});
  resp = Run({"INCRBYFLOAT", "inf", "1.0"});
  EXPECT_THAT(resp, ErrArg("increment would produce NaN or Infinity"));

  Run({"SET", "nonum", "11 "});
  resp = Run({"INCRBYFLOAT", "nonum", "1.0"});
  EXPECT_THAT(resp, ErrArg("not a valid float"));
  EXPECT_THAT(Run({"INCRBYFLOAT", "spaced", " 1"}), ErrArg("not a valid float"));

  Run({"SET", "num", "2.566"});
  resp = Run({"INCRBYFLOAT", "num", "1.0"});
  EXPECT_EQ(resp, "3.566");

  // Where long double is wider than double, decimal steps stay exact and the text is fixed point.
  if (numeric_limits<long double>::digits > numeric_limits<double>::digits) {
    for (int i = 0; i < 3; ++i)
      resp = Run({"INCRBYFLOAT", "dec", "0.1"});
    EXPECT_EQ(resp, "0.3");
    EXPECT_EQ(Run({"GET", "dec"}), "0.3");
    EXPECT_EQ(Run({"INCRBYFLOAT", "big", "1e21"}), "1000000000000000000000");
    EXPECT_EQ(Run({"INCRBYFLOAT", "small", "1e-7"}), "0.0000001");
  }
  // Large values print every digit, as printf does.
  if (numeric_limits<long double>::max_exponent10 > 4000) {
    for (const char* v : {"1e40", "0x1p240", "1e400", "-1e4000", "1.18973149535723176502e+4932"}) {
      char expected[5000];
      snprintf(expected, sizeof(expected), "%.0Lf", strtold(v, nullptr));
      EXPECT_EQ(Run({"INCRBYFLOAT", absl::StrCat("huge", v), v}), expected) << v;
    }

    // Subnormal values print as zero.
    EXPECT_EQ(Run({"INCRBYFLOAT", "tiny", "1e-4950"}), "0");
  }
  EXPECT_EQ(Run({"INCRBYFLOAT", "hex", "0x10"}), "16");
  EXPECT_EQ(Run({"EVAL", "return type(redis.call('INCRBYFLOAT', KEYS[1], '1'))", "1", "lua"}),
            "string");

  // An infinite increment creates nothing.
  EXPECT_THAT(Run({"INCRBYFLOAT", "newinf", "inf"}),
              ErrArg("increment would produce NaN or Infinity"));
  EXPECT_EQ(0, CheckedInt({"EXISTS", "newinf"}));
  EXPECT_THAT(Run({"INCRBYFLOAT", "newinf", "nan"}), ErrArg("not a valid float"));

  // The reply is the stored text in RESP3 too.
  Run({"HELLO", "3"});
  EXPECT_EQ(Run({"INCRBYFLOAT", "num", "1"}), "4.566");
}

// The value is replicated, not the increment: replicas may compute with another long double.
TEST_F(StringFamilyTest, IncrByFloatJournalsValue) {
  Run({"SET", "jf", "1", "EX", "100"});
  const ShardId sid = Shard("jf", shard_set->size());
  JournalRecorder recorder;
  const uint32_t id = StartJournalWithConsumer(&recorder, sid);
  EXPECT_EQ(Run({"INCRBYFLOAT", "jf", "0.25"}), "1.25");
  auto entries = pp_->at(sid)->Await([&] {
    journal::UnregisterConsumer(id);
    return recorder.entries;
  });
  EXPECT_THAT(entries, ElementsAre(Pair("SET", AllOf(HasSubstr("1.25"), HasSubstr("PXAT")))));
}

TEST_F(StringFamilyTest, RestoreHighTTL) {
  Run({"SET", "X", "1"});
  auto buffer = Run({"DUMP", "X"}).GetBuf();
  Run({"DEL", "X"});
  EXPECT_EQ(Run({"RESTORE", "X", "5430186761345", ToSV(buffer)}), "OK");
}

TEST_F(StringFamilyTest, SetNx) {
  // Make sure that we "screen out" invalid parameters for this command
  // this is important as it uses similar path as the "normal" set
  auto resp = Run({"setnx", "foo", "bar", "XX"});
  EXPECT_THAT(resp, ErrArg("wrong number of arguments"));

  resp = Run({"setnx", "foo", "bar", "NX"});
  ASSERT_THAT(resp, ErrArg("wrong number of arguments"));

  resp = Run({"setnx", "foo", "bar", "xx"});
  ASSERT_THAT(resp, ErrArg("wrong number of arguments"));

  resp = Run({"setnx", "foo", "bar", "ex", "abc"});
  ASSERT_THAT(resp, ErrArg("wrong number of arguments"));

  resp = Run({"setnx", "foo", "bar", "ex", "-1"});
  ASSERT_THAT(resp, ErrArg("wrong number of arguments"));

  resp = Run({"setnx", "foo", "bar", "ex", "1"});
  ASSERT_THAT(resp, ErrArg("wrong number of arguments"));

  // now let see how it goes for the valid parameters
  EXPECT_EQ(1, CheckedInt({"setnx", "foo", "bar"}));
  EXPECT_EQ(Run({"get", "foo"}), "bar");
  // second call to the same key should return 0 as we have it
  EXPECT_EQ(0, CheckedInt({"setnx", "foo", "hello"}));
  EXPECT_EQ(Run({"get", "foo"}), "bar");  // the value was not changed
}

TEST_F(StringFamilyTest, SetPxAtExAt) {
  // Expiration time as set at unix time
  auto TEST_current_time_s = TEST_current_time_ms / 1000;

  auto resp = Run({"set", "foo", "bar", "EXAT", "-1"});
  ASSERT_THAT(resp, ErrArg("invalid expire time"));
  resp = Run({"set", "foo", "bar", "EXAT", absl::StrCat(TEST_current_time_s - 1)});
  ASSERT_THAT(resp, "OK");  // it would return OK but will not set the value - expiration time is 0
                            // (checked with Redis)
  EXPECT_EQ(Run({"get", "foo"}).type, facade::RespExpr::NIL);

  resp = Run({"set", "foo", "bar", "PXAT", "-1"});
  ASSERT_THAT(resp, ErrArg("invalid expire time"));

  resp = Run({"set", "foo", "bar", "PXAT", absl::StrCat(TEST_current_time_ms - 23)});
  ASSERT_THAT(resp, "OK");  // it would return OK but will not set the value (checked with Redis)
  EXPECT_EQ(Run({"get", "foo"}).type, facade::RespExpr::NIL);

  resp = Run({"set", "foo", "bar", "EXAT", absl::StrCat(TEST_current_time_s + 1)});
  ASSERT_THAT(resp, "OK");  // valid expiration time
  EXPECT_EQ(Run({"get", "foo"}), "bar");

  resp = Run({"set", "foo2", "abc", "PXAT", absl::StrCat(TEST_current_time_ms + 300)});
  ASSERT_THAT(resp, "OK");
  EXPECT_EQ(Run({"get", "foo2"}), "abc");
}

TEST_F(StringFamilyTest, SetStick) {
  Run({"set", "foo", "bar", "STICK"});
  EXPECT_THAT(Run({"STICK", "foo"}), IntArg(0));
}

TEST_F(StringFamilyTest, GetDel) {
  auto resp = Run({"set", "foo", "bar"});
  EXPECT_THAT(resp, "OK");

  resp = Run({"getdel", "foo"});
  // foo's value
  ASSERT_THAT(resp, ArgType(RespExpr::STRING));

  resp = Run({"get", "foo"});
  ASSERT_THAT(resp, ArgType(RespExpr::NIL));
}

TEST_F(StringFamilyTest, GetEx) {
  auto resp = Run({"set", "foo", "bar"});
  EXPECT_THAT(resp, "OK");

  resp = Run({"getex", "foo", "EX"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  resp = Run({"getex", "foo", "EX", "1", "px", "1"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  resp = Run({"getex", "foo", "bar", "EX"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  resp = Run({"getex", "foo", "PERSIST", "1"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  // PERSIST and EX/PX/EXAT/PXAT are mutually exclusive in either order.
  resp = Run({"getex", "foo", "PERSIST", "EX", "1"});
  EXPECT_THAT(resp, ErrArg("syntax error"));
  resp = Run({"getex", "foo", "EX", "1", "PERSIST"});
  EXPECT_THAT(resp, ErrArg("syntax error"));
  resp = Run({"getex", "foo", "PXAT", absl::StrCat(TEST_current_time_ms + 1000), "PERSIST"});
  EXPECT_THAT(resp, ErrArg("syntax error"));
  resp = Run({"getex", "foo", "PERSIST", "PERSIST"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  resp = Run({"getex", "foo", "PXAT"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  resp = Run({"getex", "foo", "EX", "0"});
  EXPECT_THAT(resp, ErrArg("invalid expire time"));

  resp = Run({"getex", "foo", "PXAT", "-1"});
  EXPECT_THAT(resp, ErrArg("invalid expire time"));

  EXPECT_EQ(Run({"getex", "foo"}), "bar");

  resp = Run({"getex", "foo", "PERSIST"});
  EXPECT_EQ(resp, "bar");
  EXPECT_THAT(Run({"TTL", "foo"}), IntArg(-1));

  resp = Run({"getex", "foo", "pxat", absl::StrCat(TEST_current_time_ms - 1)});
  EXPECT_EQ(resp, "bar");

  EXPECT_THAT(Run({"getex", "foo"}), ArgType(RespExpr::NIL));

  Run({"set", "foo", "bar"});

  resp = Run({"getex", "foo", "PXAT", absl::StrCat(TEST_current_time_ms + 10)});
  EXPECT_EQ(resp, "bar");

  AdvanceTime(9);
  EXPECT_EQ(Run({"getex", "foo"}), "bar");

  AdvanceTime(1);
  EXPECT_THAT(Run({"getex", "foo"}), ArgType(RespExpr::NIL));

  Run({"set", "foo", "bar"});

  resp = Run({"getex", "foo", "exat", absl::StrCat(TEST_current_time_ms / 1000 - 1)});
  EXPECT_EQ(resp, "bar");
  EXPECT_THAT(Run({"getex", "foo"}), ArgType(RespExpr::NIL));

  Run({"set", "foo", "bar"});

  uint64_t next_two_seconds = TEST_current_time_ms + 2000;
  uint64_t next_two_seconds_round_down = static_cast<uint64_t>(next_two_seconds / 1000);
  uint64_t diff = next_two_seconds_round_down * 1000 - TEST_current_time_ms;

  resp = Run({"getex", "foo", "EXAT", absl::StrCat(next_two_seconds_round_down)});
  EXPECT_EQ(resp, "bar");

  AdvanceTime(diff - 1);
  EXPECT_EQ(Run({"getex", "foo"}), "bar");

  AdvanceTime(1);
  EXPECT_THAT(Run({"getex", "foo"}), ArgType(RespExpr::NIL));

  Run({"set", "foo", "bar"});

  resp = Run({"getex", "foo", "PX", "10"});

  AdvanceTime(9);
  EXPECT_EQ(Run({"getex", "foo"}), "bar");

  AdvanceTime(1);
  EXPECT_THAT(Run({"getex", "foo"}), ArgType(RespExpr::NIL));

  Run({"set", "foo", "bar"});

  resp = Run({"getex", "foo", "ex", "1"});

  AdvanceTime(999);
  EXPECT_EQ(Run({"getex", "foo"}), "bar");

  AdvanceTime(1);
  EXPECT_THAT(Run({"getex", "foo"}), ArgType(RespExpr::NIL));

  // Overflowing deadlines are rejected for an existing key; a missing key still returns nil.
  for (string_view option : {"EX", "PX", "EXAT", "PXAT"}) {
    SCOPED_TRACE(option);
    Run({"set", "foo", "bar", "px", "1000"});
    EXPECT_THAT(Run({"getex", "foo", option, StrCat(INT64_MAX)}),
                ErrArg("invalid expire time in 'getex' command"));
    EXPECT_THAT(Run({"pttl", "foo"}), IntArg(1000));
    EXPECT_THAT(Run({"getex", "missing", option, StrCat(INT64_MAX)}), ArgType(RespExpr::NIL));
  }

  // Memcached GAT shares the clamp, so an absolute exptime beyond it is a hit rather than a miss.
  // Another proactor gives GetMC a memcached connection instead of this thread's reused RESP one.
  EXPECT_THAT(pp_->at(1)->Await([&] {
    return GetMC(facade::MemcacheParser::GAT,
                 {StrCat(TEST_current_time_ms / 1000 + kMaxExpireDeadlineSec + 1), "foo"});
  }),
              ElementsAre("VALUE foo 0 3", "bar", "END"));
  EXPECT_THAT(Run({"pttl", "foo"}), IntArg(kMaxExpireDeadlineMs));
}

TEST_F(StringFamilyTest, ClThrottle) {
  const int64_t limit = 5;
  const char* const key = "foo";
  const char* const max_burst = "4";  // limit - 1
  const char* const count = "1";
  const char* const period = "10";

  // You can never make a request larger than the maximum.
  auto resp = Run({"cl.throttle", key, max_burst, count, period, "6"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(),
              ElementsAre(IntArg(1), IntArg(limit), IntArg(5), IntArg(-1), IntArg(0)));

  // Rate limit normal requests appropriately.
  resp = Run({"cl.throttle", key, max_burst, count, period});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(),
              ElementsAre(IntArg(0), IntArg(limit), IntArg(4), IntArg(-1), IntArg(10)));

  resp = Run({"cl.throttle", key, max_burst, count, period});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(),
              ElementsAre(IntArg(0), IntArg(limit), IntArg(3), IntArg(-1), IntArg(20)));

  resp = Run({"cl.throttle", key, max_burst, count, period});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(),
              ElementsAre(IntArg(0), IntArg(limit), IntArg(2), IntArg(-1), IntArg(30)));

  resp = Run({"cl.throttle", key, max_burst, count, period});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(),
              ElementsAre(IntArg(0), IntArg(limit), IntArg(1), IntArg(-1), IntArg(40)));

  resp = Run({"cl.throttle", key, max_burst, count, period});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(),
              ElementsAre(IntArg(0), IntArg(limit), IntArg(0), IntArg(-1), IntArg(50)));

  resp = Run({"cl.throttle", key, max_burst, count, period});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(),
              ElementsAre(IntArg(1), IntArg(limit), IntArg(0), IntArg(10), IntArg(50)));

  AdvanceTime(30000);
  resp = Run({"cl.throttle", key, max_burst, count, period, "1"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(),
              ElementsAre(IntArg(0), IntArg(limit), IntArg(2), IntArg(-1), IntArg(30)));

  AdvanceTime(1000);
  resp = Run({"cl.throttle", key, max_burst, count, period, "1"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(),
              ElementsAre(IntArg(0), IntArg(limit), IntArg(1), IntArg(-1), IntArg(39)));

  AdvanceTime(9000);
  resp = Run({"cl.throttle", key, max_burst, count, period, "1"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(),
              ElementsAre(IntArg(0), IntArg(limit), IntArg(1), IntArg(-1), IntArg(40)));

  AdvanceTime(40000);
  resp = Run({"cl.throttle", key, max_burst, count, period, "1"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(),
              ElementsAre(IntArg(0), IntArg(limit), IntArg(4), IntArg(-1), IntArg(10)));

  AdvanceTime(15000);
  resp = Run({"cl.throttle", key, max_burst, count, period, "1"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(),
              ElementsAre(IntArg(0), IntArg(limit), IntArg(4), IntArg(-1), IntArg(10)));

  // Zero-volume request just peeks at the state.
  resp = Run({"cl.throttle", key, max_burst, count, period, "0"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(),
              ElementsAre(IntArg(0), IntArg(limit), IntArg(4), IntArg(-1), IntArg(10)));

  // High-volume request uses up more of the limit.
  resp = Run({"cl.throttle", key, max_burst, count, period, "2"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(),
              ElementsAre(IntArg(0), IntArg(limit), IntArg(2), IntArg(-1), IntArg(30)));

  // Large requests cannot exceed limits
  resp = Run({"cl.throttle", key, max_burst, count, period, "5"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(),
              ElementsAre(IntArg(1), IntArg(limit), IntArg(2), IntArg(30), IntArg(30)));

  // Zero rates aren't supported
  resp = Run({"cl.throttle", "bar", "10", "1", "0"});
  ASSERT_EQ(RespExpr::ERROR, resp.type);
  EXPECT_THAT(resp, ErrArg("zero rates are not supported"));

  // count == 0
  resp = Run({"cl.throttle", "bar", "10", "0", "1"});
  ASSERT_EQ(RespExpr::ERROR, resp.type);
  EXPECT_THAT(resp, ErrArg(kInvalidIntErr));

  // emission interval = 2000 nanoseconds, cost = 2 units
  resp = Run({"cl.throttle", "bar", max_burst, "500000", "1", "2"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(),
              ElementsAre(IntArg(0), IntArg(limit), IntArg(limit - 2), IntArg(-1), IntArg(1)));
}

TEST_F(StringFamilyTest, ClThrottleWholeSecondRounding) {
  // Exact two-second interval.
  auto resp = Run({"cl.throttle", "exact2", "0", "1", "2"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(), ElementsAre(IntArg(0), IntArg(1), IntArg(0), IntArg(-1), IntArg(2)));

  // Rejected requests use the same rounding for retry_after.
  resp = Run({"cl.throttle", "exact2", "0", "1", "2"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(), ElementsAre(IntArg(1), IntArg(1), IntArg(0), IntArg(2), IntArg(2)));

  // Exact one-second interval.
  resp = Run({"cl.throttle", "exact1", "0", "1", "1"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(), ElementsAre(IntArg(0), IntArg(1), IntArg(0), IntArg(-1), IntArg(1)));

  // Fractional intervals round up.
  resp = Run({"cl.throttle", "frac15", "0", "2", "3"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(), ElementsAre(IntArg(0), IntArg(1), IntArg(0), IntArg(-1), IntArg(2)));

  resp = Run({"cl.throttle", "frac25", "0", "2", "5"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(), ElementsAre(IntArg(0), IntArg(1), IntArg(0), IntArg(-1), IntArg(3)));

  // Zero quantity preserves the retry sentinel.
  resp = Run({"cl.throttle", "peek", "5", "1", "2", "0"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(), ElementsAre(IntArg(0), IntArg(6), IntArg(6), IntArg(-1), IntArg(0)));

  // Unsatisfiable quantities preserve the retry sentinel.
  resp = Run({"cl.throttle", "toobig", "2", "1", "2", "99"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  ASSERT_THAT(resp.GetVec(), ElementsAre(IntArg(1), IntArg(3), IntArg(3), IntArg(-1), IntArg(0)));
}

TEST_F(StringFamilyTest, SetMGetWithNilResp3) {
  Run({"hello", "3"});

  EXPECT_EQ(Run({"set", "key", "val"}), "OK");
  EXPECT_EQ(Run({"get", "key"}), "val");
  RespExpr resp = Run({"mget", "key", "nonexist"});
  ASSERT_EQ(RespExpr::ARRAY, resp.type);
  EXPECT_THAT(resp.GetVec(), ElementsAre("val", ArgType(RespExpr::NIL)));
}

TEST_F(StringFamilyTest, OverrideOther) {
  Run({"lpush", "a", "fooo"});
  Run({"set", "a", string(100, 'b')});
  Metrics metrics = GetMetrics();

  size_t list_usage = metrics.db_stats[0].memory_usage_by_type[OBJ_LIST];
  size_t string_usage = metrics.db_stats[0].memory_usage_by_type[OBJ_STRING];
  EXPECT_EQ(list_usage, 0);
  EXPECT_GT(string_usage, 0);
  EXPECT_LT(string_usage, 100);
}

TEST_F(StringFamilyTest, SetWithGetParam) {
  EXPECT_THAT(Run({"set", "key1", "val1", "get"}), ArgType(RespExpr::NIL));
  EXPECT_EQ(Run({"set", "key1", "val2", "get"}), "val1");
  EXPECT_EQ(Run({"set", "key1", "val3", "th", "Cool", "xx", "get"}), "val2");
  EXPECT_EQ(Run({"get", "key1"}), "val3");

  EXPECT_THAT(Run({"set", "key2", "val2", "nx", "get"}), ArgType(RespExpr::NIL));
  EXPECT_THAT(Run({"set", "key2", "not used", "nx", "get"}), "val2");
  EXPECT_EQ(Run({"get", "key2"}), "val2");

  EXPECT_THAT(Run({"set", "key3", "not used", "xx", "get"}), ArgType(RespExpr::NIL));
  EXPECT_THAT(Run({"set", "key2", "val3", "xx", "get"}), "val2");
  EXPECT_EQ(Run({"get", "key2"}), "val3");

  EXPECT_THAT(Run({"sadd", "key4", "1"}), IntArg(1));
  EXPECT_THAT(Run({"set", "key4", "2", "get"}), ErrArg("wrong kind of value"));
  EXPECT_THAT(Run({"set", "key4", "2", "xx", "get"}), ErrArg("wrong kind of value"));
}

TEST_F(StringFamilyTest, SetWithHashtagsNoCluster) {
  SetTestFlag("cluster_mode", "");
  SetTestFlag("lock_on_hashtags", "false");
  ResetService();

  auto fb = ExpectUsedKeys({"{key}1"});
  EXPECT_EQ(Run({"set", "{key}1", "val1"}), "OK");
  fb.Join();
  EXPECT_FALSE(IsLocked(0, "{key}1"));

  fb = ExpectUsedKeys({"{key}2"});
  EXPECT_EQ(Run({"set", "{key}2", "val2"}), "OK");
  fb.Join();

  fb = ExpectUsedKeys({"{key}1", "{key}2"});
  EXPECT_THAT(Run({"mget", "{key}1", "{key}2"}), RespArray(ElementsAre("val1", "val2")));
  fb.Join();
  EXPECT_NE(1, GetDebugInfo().shards_count);
}

TEST_F(StringFamilyTest, SetWithHashtagsWithEmulatedCluster) {
  SetTestFlag("cluster_mode", "emulated");
  SetTestFlag("lock_on_hashtags", "false");
  ResetService();

  auto fb = ExpectUsedKeys({"{key}1"});
  EXPECT_EQ(Run({"set", "{key}1", "val1"}), "OK");
  fb.Join();

  fb = ExpectUsedKeys({"{key}2"});
  EXPECT_EQ(Run({"set", "{key}2", "val2"}), "OK");
  fb.Join();

  fb = ExpectUsedKeys({"{key}1", "{key}2"});
  EXPECT_THAT(Run({"mget", "{key}1", "{key}2"}), RespArray(ElementsAre("val1", "val2")));
  fb.Join();
  EXPECT_EQ(1, GetDebugInfo().shards_count);
}

TEST_F(StringFamilyTest, SetWithHashtagsWithHashtagLock) {
  SetTestFlag("cluster_mode", "emulated");
  SetTestFlag("lock_on_hashtags", "true");
  ResetService();

  auto fb = ExpectUsedKeys({"key"});
  EXPECT_EQ(Run({"set", "{key}1", "val1"}), "OK");
  fb.Join();

  fb = ExpectUsedKeys({"key"});
  EXPECT_EQ(Run({"set", "{key}2", "val2"}), "OK");
  fb.Join();

  fb = ExpectUsedKeys({"key"});
  EXPECT_THAT(Run({"mget", "{key}1", "{key}2"}), RespArray(ElementsAre("val1", "val2")));
  fb.Join();
  EXPECT_EQ(1, GetDebugInfo().shards_count);
}

TEST_F(StringFamilyTest, MultiSetWithHashtagsDontLockHashtags) {
  SetTestFlag("cluster_mode", "");
  SetTestFlag("lock_on_hashtags", "false");
  ResetService();

  auto fb = ExpectUsedKeys({"{key}1", "{key}2", "{key}3"});

  EXPECT_EQ(Run({"multi"}), "OK");
  EXPECT_EQ(Run({"set", "{key}1", "val1"}), "QUEUED");
  EXPECT_EQ(Run({"set", "{key}2", "val2"}), "QUEUED");
  EXPECT_EQ(Run({"eval", "return redis.call('set', KEYS[1], 'val3')", "1", "{key}3"}), "QUEUED");
  EXPECT_THAT(Run({"exec"}), RespArray(ElementsAre("OK", "OK", "OK")));
  fb.Join();
}

TEST_F(StringFamilyTest, MultiSetWithHashtagsLockHashtags) {
  SetTestFlag("cluster_mode", "emulated");
  SetTestFlag("lock_on_hashtags", "true");
  ResetService();

  auto fb = ExpectUsedKeys({"key"});

  EXPECT_EQ(Run({"multi"}), "OK");
  EXPECT_EQ(Run({"set", "{key}1", "val1"}), "QUEUED");
  EXPECT_EQ(Run({"set", "{key}2", "val2"}), "QUEUED");
  EXPECT_EQ(Run({"eval", "return redis.call('set', KEYS[1], 'val3')", "1", "{key}3"}), "QUEUED");
  EXPECT_THAT(Run({"exec"}), RespArray(ElementsAre("OK", "OK", "OK")));
  fb.Join();
}

TEST_F(StringFamilyTest, EmptyKeys) {
  EXPECT_EQ(0, CheckedInt({"strlen", "foo"}));
  EXPECT_EQ(Run({"SUBSTR", "foo", "0", "-1"}), "");
}

TEST_F(StringFamilyTest, Digest) {
  // Basic digest computation returns 16-char hex string
  Run({"set", "key", "value"});
  auto resp = Run({"digest", "key"});
  ASSERT_EQ(resp.type, RespExpr::STRING);
  string digest = resp.GetString();
  EXPECT_EQ("87d57e269b9df0f0", digest);

  // Digest of non-existent key returns nil
  EXPECT_THAT(Run({"digest", "nonexistent"}), ArgType(RespExpr::NIL));

  // Digest consistency - same value always produces same digest
  Run({"set", "key1", "testvalue"});
  Run({"set", "key2", "testvalue"});
  auto digest1 = Run({"digest", "key1"});
  auto digest2 = Run({"digest", "key2"});
  EXPECT_EQ(ToSV(digest1.GetBuf()), ToSV(digest2.GetBuf()));

  // Different values produce different digests
  Run({"set", "key3", "different"});
  auto digest3 = Run({"digest", "key3"});
  EXPECT_NE(ToSV(digest1.GetBuf()), ToSV(digest3.GetBuf()));

  // Works with integer-encoded strings
  Run({"set", "intkey", "123"});
  auto int_digest = Run({"digest", "intkey"});
  ASSERT_EQ(int_digest.type, RespExpr::STRING);
  EXPECT_EQ(16, ToSV(int_digest.GetBuf()).size());

  // Works with empty strings
  Run({"set", "empty", ""});
  auto empty_digest = Run({"digest", "empty"});
  ASSERT_EQ(empty_digest.type, RespExpr::STRING);
  EXPECT_EQ(16, ToSV(empty_digest.GetBuf()).size());

  // Digest of non-string type returns WRONGTYPE error
  Run({"lpush", "list", "item"});
  EXPECT_THAT(Run({"digest", "list"}), ErrArg("WRONGTYPE"));
}

// GAT is a memcache-only command. Sending it via Redis RESP protocol should return an error
// instead of crashing (DCHECK on mc_command()).
TEST_F(StringFamilyTest, GatViaRedisProtocol) {
  Run({"set", "key", "val"});
  auto resp = Run({"GAT", "key"});
  EXPECT_THAT(resp, ErrArg("memcache-only"));
}

TEST_F(StringFamilyTest, MSetNxOddArgs) {
  auto resp = Run({"msetnx", "key", "value", "key2"});
  EXPECT_THAT(resp, ErrArg("wrong number of arguments"));

  resp = Run({"mset", "key", "value", "key2"});
  EXPECT_THAT(resp, ErrArg("wrong number of arguments"));
}

// Exercises the zero-copy GET fast path (CompactObj::TryBorrow() →
// BorrowStringOrRead). The value must be a NONE_ENC large string: random
// binary avoids inline storage and ASCII encoding in EncodeString. All sizes
// must clear TryBorrowString's borrow threshold (currently 8 KiB) so
// TryBorrow actually fires; we test a spread above it.
TEST_F(StringFamilyTest, GetLargeRawBorrowed) {
  int64_t initial_sent =
      InfoReply(Run({"info", "stats"}).GetString()).GetInt("borrowed_strings_sent_total");
  std::mt19937 rng{0xDF1FDF1F};
  std::uniform_int_distribution<int> dist(0, 255);

  for (size_t sz : {size_t{16384}, size_t{32768}, size_t{65536}}) {
    std::string value(sz, '\0');
    for (char& c : value)
      c = static_cast<char>(dist(rng));

    EXPECT_THAT(Run({"set", "k", value}), "OK");
    auto resp = Run({"get", "k"});
    EXPECT_EQ(resp, value) << "size " << sz;
  }

  EXPECT_EQ(InfoReply(Run({"info", "stats"}).GetString()).GetInt("borrowed_strings_sent_total"),
            initial_sent + 3);
}

TEST_F(StringFamilyTest, BatchRetainsBorrowedValuesAcrossOverwrite) {
  pp_->at(0)->Await([] {
    facade::StringSocket sink;
    sink.set_max_write(1024);
    facade::RedisReplyBuilder builder(&sink);
    CompactValue value;
    string data(16384, '\x80');
    value.SetString(data);
    {
      facade::SinkReplyBuilder::ReplyAggregator batch(&builder);
      builder.SendBulkStringBorrowed(*value.TryBorrow());
      builder.SendBulkStringBorrowed(*value.TryBorrow());
      value.SetString("new");
      CompactObj::DrainPendingReads();
      EXPECT_TRUE(sink.str().empty());

      // A caller-owned view in the same batch must be consumed before it expires.
      string transient(100, 'z');
      builder.SendBulkString(transient);
      EXPECT_FALSE(sink.str().empty());
    }
    string frame = StrCat("$16384\r\n", data, "\r\n");
    EXPECT_EQ(sink.str(), StrCat(frame, frame, "$100\r\n", string(100, 'z'), "\r\n"));
    CompactObj::DrainPendingReads();
  });
}

// Same as GetLargeRawBorrowed, but executes the GETs through MULTI/EXEC so the
// reply round-trips through MultiCommandSquasher's CapturingReplyBuilder.
// Without the SendBulkStringBorrowed override the captured payload would
// materialize a std::string copy and silently defeat the zero-copy path on
// pipelined / EXEC workloads. The borrow path must still fire
// (borrowed_strings_sent_total advances) and the bytes must round-trip
// correctly through capture and replay.
TEST_F(StringFamilyTest, GetLargeRawBorrowedSquashed) {
  int64_t initial_sent =
      InfoReply(Run({"info", "stats"}).GetString()).GetInt("borrowed_strings_sent_total");
  std::mt19937 rng{0xDF1FDF1F};
  std::uniform_int_distribution<int> dist(0, 255);

  std::vector<std::string> values;
  for (size_t sz : {size_t{16384}, size_t{32768}, size_t{65536}}) {
    std::string value(sz, '\0');
    for (char& c : value)
      c = static_cast<char>(dist(rng));
    values.push_back(std::move(value));
  }

  // Seed three keys with raw-encoded large strings.
  EXPECT_THAT(Run({"set", "k0", values[0]}), "OK");
  EXPECT_THAT(Run({"set", "k1", values[1]}), "OK");
  EXPECT_THAT(Run({"set", "k2", values[2]}), "OK");

  const std::string ascii_value(16384, 'a');
  EXPECT_THAT(Run({"set", "k3", ascii_value}), "OK");

  const int k0_bit = values[0][0] & 1;

  // GET them inside MULTI/EXEC — this dispatches through MultiCommandSquasher,
  // so each GET reply is first captured then replayed to the real sink.
  EXPECT_EQ(Run({"multi"}), "OK");
  EXPECT_EQ(Run({"get", "k0"}), "QUEUED");
  EXPECT_EQ(Run({"setbit", "k0", "7", StrCat(1 - k0_bit)}), "QUEUED");
  EXPECT_EQ(Run({"get", "k1"}), "QUEUED");
  EXPECT_EQ(Run({"get", "k2"}), "QUEUED");
  EXPECT_EQ(Run({"get", "k3"}), "QUEUED");
  EXPECT_EQ(Run({"setbit", "k3", "7", "0"}), "QUEUED");
  auto resp = Run({"exec"});
  EXPECT_THAT(resp, RespArray(ElementsAre(values[0], IntArg(k0_bit), values[1], values[2],
                                          ascii_value, IntArg(1))));

  EXPECT_EQ(InfoReply(Run({"info", "stats"}).GetString()).GetInt("borrowed_strings_sent_total"),
            initial_sent + 4);

  std::string k0_after = values[0];
  k0_after[0] ^= 1;
  std::string k3_after = ascii_value;
  k3_after[0] = '`';
  EXPECT_EQ(Run({"get", "k0"}), k0_after);
  EXPECT_EQ(Run({"get", "k3"}), k3_after);
}

// Exercises the PendingRead pin/orphan/drain cycle through CompactObj's
// TryBorrow + SetString (CoW mutation) + DrainPendingReads. Two readers pin
// the same buffer; a writer mutates the value, orphaning the old buffer;
// then both readers unpin and drain reclaims the orphaned buffer.
TEST_F(StringFamilyTest, PendingReadPinOrphanDrain) {
  pp_->at(0)->Await([&] {
    CompactValue cobj;
    std::string val(300, '\x80');
    cobj.SetString(val);

    // Two readers borrow the same value → shared pin, refcnt = 2.
    const auto old_bytes = static_cast<ssize_t>(cobj.MallocUsed());
    auto b1 = cobj.TryBorrow();
    auto b2 = cobj.TryBorrow();
    ASSERT_TRUE(b1.has_value() && b2.has_value());
    EXPECT_EQ(CompactObj::TEST_PinRefcnt(*b1), 2u);
    EXPECT_FALSE(CompactObj::TEST_PinOrphaned(*b1));

    // Writer mutates: old buffer is orphaned to the pin.
    std::string new_val(300, '\x81');
    cobj.SetString(new_val);
    EXPECT_TRUE(CompactObj::TEST_PinOrphaned(*b1));

    // The first drain must leave the remaining reader's buffer intact.
    const auto before_drain = GetTypeAttributedMemory()[OBJ_STRING];
    b1.reset();
    EXPECT_EQ(CompactObj::TEST_PinRefcnt(*b2), 1u);
    CompactObj::DrainPendingReads();
    EXPECT_EQ(GetTypeAttributedMemory()[OBJ_STRING], before_drain);

    // Second unpin — refcnt 1 → 0.
    b2.reset();

    // Drain reclaims the orphaned buffer and deletes the pin entry.
    CompactObj::DrainPendingReads();
    EXPECT_EQ(GetTypeAttributedMemory()[OBJ_STRING], before_drain - old_bytes);
  });
}

// Exercises the chunked ASCII decode path for zero-copy GET. Values must be
// all-ASCII and large enough to clear TryBorrowString's borrow threshold
// (currently 8 KiB) so TryBorrow + chunked decode actually fires. Tests both
// ASCII1_ENC (decoded size not at the 8-byte binpacked boundary) and
// ASCII2_ENC (at the boundary). Also crosses the SinkReplyBuilder scratch
// flush threshold (kMaxBufferSize = 8192) to validate intermediate Flushes
// during chunked streaming.
TEST_F(StringFamilyTest, GetLargeAsciiBorrowedChunked) {
  // A varied ASCII pattern catches per-byte decode errors that a uniform
  // 'a' filler would miss.
  auto build = [](size_t sz) {
    std::string v(sz, 0);
    for (size_t i = 0; i < sz; ++i)
      v[i] = static_cast<char>(0x20 + (i % 0x5F));  // printable ASCII range
    return v;
  };

  struct Case {
    size_t size;
    const char* label;
  };
  Case cases[] = {
      {16384, "16KiB ASCII2 (above borrow threshold, alignment boundary)"},
      {16391, "ASCII1 (above threshold, non-aligned tail)"},
      {32768, "32KiB ASCII2 (multiple scratch flushes)"},
      {65535, "ASCII1 (large, with unaligned tail)"},
  };
  for (const Case& c : cases) {
    std::string value = build(c.size);
    EXPECT_THAT(Run({"set", "k", value}), "OK") << c.label;
    auto resp = Run({"get", "k"});
    EXPECT_EQ(resp, value) << c.label << " size=" << c.size;
  }
}

// Same as above but inside MULTI/EXEC to exercise the
// CapturingReplyBuilder::SendBulkStringBorrowed override + visitor replay
// path. Without the override, captured ASCII-encoded GETs would silently
// fall back to the materializing SendBulkString.
TEST_F(StringFamilyTest, GetLargeAsciiBorrowedChunkedSquashed) {
  auto build = [](size_t sz) {
    std::string v(sz, 0);
    for (size_t i = 0; i < sz; ++i)
      v[i] = static_cast<char>(0x20 + (i % 0x5F));
    return v;
  };

  std::string v0 = build(16384);
  std::string v1 = build(32768);

  EXPECT_THAT(Run({"set", "k0", v0}), "OK");
  EXPECT_THAT(Run({"set", "k1", v1}), "OK");

  EXPECT_EQ(Run({"multi"}), "OK");
  EXPECT_EQ(Run({"get", "k0"}), "QUEUED");
  EXPECT_EQ(Run({"get", "k1"}), "QUEUED");
  auto resp = Run({"exec"});
  EXPECT_THAT(resp, RespArray(ElementsAre(v0, v1)));
}

// Zero-copy MGET: large values (raw and ASCII-packed) are borrowed, small ones are copied.
// Covers missing and duplicate keys, direct replies and MULTI/EXEC capture + replay.
TEST_F(StringFamilyTest, MGetLargeBorrowed) {
  auto borrowed_sent = [this] {
    auto metrics = GetMetrics();
    return metrics.facade_stats.reply_stats.borrowed_string_sent_cnt;
  };

  std::mt19937 rng{0xDF1FDF1F};
  std::uniform_int_distribution<int> dist(0, 255);
  std::string raw(32768, '\0');
  for (char& c : raw)
    c = static_cast<char>(dist(rng));

  std::string ascii(16391, '\0');  // ASCII1 encoded, unaligned tail
  for (size_t i = 0; i < ascii.size(); ++i)
    ascii[i] = static_cast<char>(0x20 + (i % 0x5F));

  EXPECT_EQ(Run({"set", "raw", raw}), "OK");
  EXPECT_EQ(Run({"set", "ascii", ascii}), "OK");
  EXPECT_EQ(Run({"set", "small", "foo"}), "OK");

  uint64_t initial_sent = borrowed_sent();
  auto resp = Run({"mget", "raw", "small", "missing", "ascii", "raw"});
  EXPECT_THAT(resp, RespArray(ElementsAre(raw, "foo", ArgType(RespExpr::NIL), ascii, raw)));
  EXPECT_EQ(borrowed_sent(), initial_sent + 3);

  initial_sent = borrowed_sent();
  EXPECT_EQ(Run({"multi"}), "OK");
  EXPECT_EQ(Run({"mget", "ascii", "small", "raw"}), "QUEUED");
  resp = Run({"exec"});
  EXPECT_THAT(resp.GetVec()[0], RespArray(ElementsAre(ascii, "foo", raw)));
  EXPECT_EQ(borrowed_sent(), initial_sent + 2);
}

// Both raw and packed values reach the Memcached builder as borrows.
TEST_F(StringFamilyTest, MGetLargeBorrowedMC) {
  using MP = facade::MemcacheParser;

  // The test harness splits MC replies by CRLF and strips whitespace, so avoid both.
  // High-bit bytes also prevent ASCII packing.
  std::string raw(32768, '\0');
  for (size_t i = 0; i < raw.size(); ++i)
    raw[i] = static_cast<char>(0x80 + (i % 0x7F));
  std::string ascii(16391, '\0');
  for (size_t i = 0; i < ascii.size(); ++i)
    ascii[i] = static_cast<char>(0x21 + (i % 0x5E));  // '!'..'~'

  uint64_t initial_sent = GetMetrics().facade_stats.reply_stats.borrowed_string_sent_cnt;

  EXPECT_THAT(RunMC(MP::SET, "raw", MCArgs{raw, 0}), ElementsAre("STORED"));
  EXPECT_THAT(RunMC(MP::SET, "ascii", MCArgs{ascii, 0}), ElementsAre("STORED"));

  auto resp = GetMC(MP::GET, {"raw", "missing", "ascii"});
  EXPECT_THAT(resp, ElementsAre(StrCat("VALUE raw 0 ", raw.size()), raw,
                                StrCat("VALUE ascii 0 ", ascii.size()), ascii, "END"));

  EXPECT_EQ(GetMetrics().facade_stats.reply_stats.borrowed_string_sent_cnt, initial_sent + 2);
}

// Drain on a non-orphaned entry (no mutation during the read window) just
// removes the entry from the map without freeing the buffer; the CompactObj
// retains ownership of the storage for its normal lifecycle.
TEST_F(StringFamilyTest, PendingReadDrainNonOrphaned) {
  pp_->at(0)->Await([&] {
    CompactValue cobj;
    std::string val(300, '\x80');
    cobj.SetString(val);

    auto borrow = cobj.TryBorrow();
    ASSERT_TRUE(borrow.has_value());
    EXPECT_EQ(CompactObj::TEST_PinRefcnt(*borrow), 1u);
    EXPECT_FALSE(CompactObj::TEST_PinOrphaned(*borrow));

    // Unpin without any mutation — refcnt 1 → 0, no orphan.
    borrow.reset();

    // Drain removes the map entry; the buffer stays with the CompactObj.
    CompactObj::DrainPendingReads();
    cobj.Reset();
  });
}

// GETEX and memcached GAT with an already-past expiration delete the key and must emit the
// expired keyspace event.
TEST_F(StringFamilyTest, PastExpiryEmitsExpiredEvent) {
  using MP = facade::MemcacheParser;
  const string prev_notify =
      Run({"CONFIG", "GET", "notify_keyspace_events"}).GetVec()[1].GetString();
  Run({"CONFIG", "SET", "notify_keyspace_events", "EX"});
  absl::Cleanup restore_notify = [&] {
    Run({"CONFIG", "SET", "notify_keyspace_events", prev_notify});
  };

  single_response_ = false;
  auto sub_resp = pp_->at(1)->Await([&] { return Run({"subscribe", "__keyevent@0__:expired"}); });
  ASSERT_THAT(sub_resp, ArrLen(3));

  Run({"SET", "foo", "bar"});
  EXPECT_EQ(Run({"GETEX", "foo", "PXAT", "1"}), "bar");
  EXPECT_THAT(Run({"EXISTS", "foo"}), IntArg(0));
  pp_->AwaitFiberOnAll([](util::ProactorBase*) {});  // flush pending publishes
  ASSERT_EQ(1u, SubscriberMessagesLen("IO1"));
  EXPECT_EQ("foo", GetPublishedMessage("IO1", 0).message);

  // Replies keep their raw RESP form in subscriber mode.
  EXPECT_THAT(RunMC(MP::SET, "key", MCArgs{"val"}), ElementsAre("+STORED"));
  EXPECT_THAT(GetMC(MP::GAT, {absl::StrCat(TEST_current_time_ms / 1000 - 100), "key"}),
              ElementsAre("END"));
  pp_->AwaitFiberOnAll([](util::ProactorBase*) {});
  ASSERT_EQ(2u, SubscriberMessagesLen("IO1"));
  EXPECT_EQ("key", GetPublishedMessage("IO1", 1).message);

  Run({"SET", "foo2", "bar"});
  EXPECT_EQ(Run({"SET", "foo2", "x", "PXAT", "1"}), "OK");
  pp_->AwaitFiberOnAll([](util::ProactorBase*) {});
  ASSERT_EQ(3u, SubscriberMessagesLen("IO1"));
  EXPECT_EQ("foo2", GetPublishedMessage("IO1", 2).message);

  MCArgs past_args{"new"};
  past_args.ttl = std::chrono::seconds{TEST_current_time_ms / 1000 - 100};
  EXPECT_THAT(RunMC(MP::SET, "k2", MCArgs{"val"}), ElementsAre("+STORED"));
  EXPECT_THAT(RunMC(MP::SET, "k2", past_args), ElementsAre("+STORED"));
  pp_->AwaitFiberOnAll([](util::ProactorBase*) {});
  ASSERT_EQ(4u, SubscriberMessagesLen("IO1"));
  EXPECT_EQ("k2", GetPublishedMessage("IO1", 3).message);

  EXPECT_THAT(RunMC(MP::SET, "k3", MCArgs{"val"}), ElementsAre("+STORED"));
  EXPECT_THAT(RunMC(MP::REPLACE, "k3", past_args), ElementsAre("+STORED"));
  pp_->AwaitFiberOnAll([](util::ProactorBase*) {});
  ASSERT_EQ(5u, SubscriberMessagesLen("IO1"));
  EXPECT_EQ("k3", GetPublishedMessage("IO1", 4).message);
}

TEST_F(StringFamilyTest, SetPastExpiryHonorsConditions) {
  // NX on an existing key: the condition fails first - key kept, nil reply.
  Run({"SET", "foo", "bar"});
  EXPECT_THAT(Run({"SET", "foo", "x", "NX", "PXAT", "1"}), ArgType(RespExpr::NIL));
  EXPECT_EQ(Run({"GET", "foo"}), "bar");

  // NX on a missing key: nothing to store (the value would already be expired), OK reply.
  EXPECT_EQ(Run({"SET", "nokey", "x", "NX", "PXAT", "1"}), "OK");
  EXPECT_THAT(Run({"EXISTS", "nokey"}), IntArg(0));

  // XX on a missing key: nil, nothing created.
  EXPECT_THAT(Run({"SET", "nokey2", "x", "XX", "PXAT", "1"}), ArgType(RespExpr::NIL));
  EXPECT_THAT(Run({"EXISTS", "nokey2"}), IntArg(0));

  // GET returns the old value while the key is deleted.
  EXPECT_EQ(Run({"SET", "foo", "x", "GET", "PXAT", "1"}), "bar");
  EXPECT_THAT(Run({"EXISTS", "foo"}), IntArg(0));

  // NX+GET on an existing key: the aborted set still replies with the old value, key kept.
  Run({"SET", "foo3", "bar"});
  EXPECT_EQ(Run({"SET", "foo3", "x", "GET", "NX", "PXAT", "1"}), "bar");
  EXPECT_EQ(Run({"GET", "foo3"}), "bar");

  // Options after the past expiry are still parsed: trailing garbage is a syntax error.
  Run({"SET", "foo2", "bar"});
  EXPECT_THAT(Run({"SET", "foo2", "x", "PXAT", "1", "BOGUS"}), ErrArg("syntax error"));
  EXPECT_EQ(Run({"GET", "foo2"}), "bar");

  // Unconditional set on a missing key: OK, nothing stored.
  EXPECT_EQ(Run({"SET", "nokey3", "x", "PXAT", "1"}), "OK");
  EXPECT_THAT(Run({"EXISTS", "nokey3"}), IntArg(0));
}

// An expiration equal to the current time is already elapsed: delete, not persist.
TEST_F(StringFamilyTest, SetExpiryAtNowDeletes) {
  Run({"SET", "foo", "bar"});
  EXPECT_EQ(Run({"SET", "foo", "x", "PXAT", absl::StrCat(TEST_current_time_ms)}), "OK");
  EXPECT_THAT(Run({"EXISTS", "foo"}), IntArg(0));
}

// Memcached SET/ADD/REPLACE with a past absolute exptime: store conditions are honored first,
// then delete-instead-of-store applies. RunMC bypasses the text parser, so ttl is absolute
// unix seconds.
TEST_F(StringFamilyTest, McSetPastExpiry) {
  using MP = facade::MemcacheParser;
  MCArgs past_args{"new"};
  past_args.ttl = std::chrono::seconds{TEST_current_time_ms / 1000 - 100};

  EXPECT_THAT(RunMC(MP::SET, "key", MCArgs{"val"}), ElementsAre("STORED"));
  EXPECT_THAT(RunMC(MP::SET, "key", past_args), ElementsAre("STORED"));
  EXPECT_THAT(RunMC(MP::GET, "key"), ElementsAre("END"));

  EXPECT_THAT(RunMC(MP::SET, "key", MCArgs{"val"}), ElementsAre("STORED"));
  EXPECT_THAT(RunMC(MP::ADD, "key", past_args), ElementsAre("NOT_STORED"));
  EXPECT_THAT(RunMC(MP::GET, "key"), ElementsAre("VALUE key 0 3", "val", "END"));

  EXPECT_THAT(RunMC(MP::ADD, "miss", past_args), ElementsAre("STORED"));
  EXPECT_THAT(RunMC(MP::GET, "miss"), ElementsAre("END"));

  EXPECT_THAT(RunMC(MP::REPLACE, "key", past_args), ElementsAre("STORED"));
  EXPECT_THAT(RunMC(MP::GET, "key"), ElementsAre("END"));
  EXPECT_THAT(RunMC(MP::REPLACE, "miss2", past_args), ElementsAre("NOT_STORED"));
}

TEST_F(StringFamilyTest, MSetEx) {
  // Basic usage - sets two keys with expiration
  EXPECT_EQ(1, CheckedInt({"msetex", "2", "key1", "val1", "key2", "val2", "EX", "100"}));
  EXPECT_EQ(Run({"get", "key1"}), "val1");
  EXPECT_EQ(Run({"get", "key2"}), "val2");
  EXPECT_THAT(Run({"ttl", "key1"}), IntArg(100));
  EXPECT_THAT(Run({"ttl", "key2"}), IntArg(100));

  // Basic usage without expiration
  EXPECT_EQ(1, CheckedInt({"msetex", "1", "key3", "val3"}));
  EXPECT_EQ(Run({"get", "key3"}), "val3");
  EXPECT_THAT(Run({"ttl", "key3"}), IntArg(-1));

  // PX option (milliseconds)
  EXPECT_EQ(1, CheckedInt({"msetex", "1", "key4", "val4", "PX", "5000"}));
  EXPECT_EQ(Run({"get", "key4"}), "val4");
  auto ttl = Run({"pttl", "key4"});
  EXPECT_GT(get<int64_t>(ttl.u), 4000);

  // EXAT option (absolute timestamp in seconds)
  int64_t future_ts = TEST_current_time_ms / 1000 + 100;
  EXPECT_EQ(1, CheckedInt({"msetex", "1", "exat_key", "val", "EXAT", to_string(future_ts)}));
  EXPECT_EQ(Run({"get", "exat_key"}), "val");
  auto exat_ttl = Run({"ttl", "exat_key"});
  EXPECT_GT(get<int64_t>(exat_ttl.u), 90);
  EXPECT_LE(get<int64_t>(exat_ttl.u), 100);

  // PXAT option (absolute timestamp in milliseconds)
  int64_t future_ts_ms = TEST_current_time_ms + 100000;
  EXPECT_EQ(1, CheckedInt({"msetex", "1", "pxat_key", "val", "PXAT", to_string(future_ts_ms)}));
  EXPECT_EQ(Run({"get", "pxat_key"}), "val");
  auto pxat_ttl = Run({"pttl", "pxat_key"});
  EXPECT_GT(get<int64_t>(pxat_ttl.u), 90000);
  EXPECT_LE(get<int64_t>(pxat_ttl.u), 100000);

  // KEEPTTL option
  Run({"set", "ttl_key", "original", "EX", "200"});
  EXPECT_EQ(1, CheckedInt({"msetex", "1", "ttl_key", "new_value", "KEEPTTL"}));
  EXPECT_EQ(Run({"get", "ttl_key"}), "new_value");
  auto ttl_val = Run({"ttl", "ttl_key"});
  EXPECT_GT(get<int64_t>(ttl_val.u), 0);
  EXPECT_LE(get<int64_t>(ttl_val.u), 200);

  // Error cases
  EXPECT_THAT(Run({"msetex", "abc", "k", "v"}), ErrArg("not an integer"));  // invalid numkeys
  EXPECT_THAT(Run({"msetex", "0", "k", "v"}), ErrArg("not an integer"));    // numkeys <= 0
  EXPECT_THAT(Run({"msetex", "2", "k", "v"}), ErrArg("syntax"));  // not enough key-value pairs
  EXPECT_THAT(Run({"msetex", "1", "k", "v", "EX", "10", "PX", "1000"}),
              ErrArg("syntax"));  // multiple expiration options
  EXPECT_THAT(Run({"msetex", "1", "k", "v", "EX", "0"}),
              ErrArg("invalid expire time"));  // zero expiration
  EXPECT_THAT(Run({"msetex", "1", "k", "v", "EX", "-1"}),
              ErrArg("invalid expire time"));  // negative expiration

  // EXAT/PXAT with timestamp in the past should fail
  EXPECT_THAT(Run({"msetex", "1", "k", "v", "EXAT", "1"}),
              ErrArg("invalid expire time"));  // timestamp in the past
  EXPECT_THAT(Run({"msetex", "1", "k", "v", "PXAT", "1000"}),
              ErrArg("invalid expire time"));  // timestamp in the past (ms)

  // NX/XX options are not supported
  EXPECT_THAT(Run({"msetex", "1", "k", "v", "NX"}), ErrArg("unsupported option"));
  EXPECT_THAT(Run({"msetex", "1", "k", "v", "XX"}), ErrArg("unsupported option"));

  // Non-integer expire value (regression: triggered DCHECK in CmdArgParser destructor)
  EXPECT_THAT(Run({"msetex", "1", "k", "v", "EX", "notanumber"}), ErrArg("invalid expire time"));

  // Missing expire value is a syntax error.
  EXPECT_THAT(Run({"msetex", "1", "k", "v", "EX"}), ErrArg("syntax"));
  EXPECT_THAT(Run({"msetex", "1", "k", "v", "PXAT"}), ErrArg("syntax"));

  // Repeated KEEPTTL is a syntax error, as in HSETEX.
  EXPECT_THAT(Run({"msetex", "1", "k", "v", "KEEPTTL", "KEEPTTL"}), ErrArg("syntax"));
}

}  // namespace dfly
