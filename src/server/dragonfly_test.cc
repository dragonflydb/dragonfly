// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

extern "C" {
#include "redis/sds.h"
#include "redis/zmalloc.h"
}

#include <absl/cleanup/cleanup.h>
#include <absl/container/flat_hash_set.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_join.h>
#include <absl/strings/strip.h>
#include <absl/synchronization/mutex.h>
#include <absl/time/clock.h>
#include <gmock/gmock.h>
#include <reflex/matcher.h>

#include "base/flags.h"
#include "base/gtest.h"
#include "base/logging.h"
#include "facade/dragonfly_listener.h"
#include "facade/error.h"
#include "facade/facade_test.h"
#include "redis/redis_aux.h"
#include "server/blocking_controller.h"
#include "server/command_registry.h"
#include "server/journal/executor.h"
#include "server/journal/journal.h"
#include "server/main_service.h"
#include "server/server_state.h"
#include "server/test_utils.h"
#include "util/accept_server.h"

ABSL_DECLARE_FLAG(float, mem_defrag_threshold);
ABSL_DECLARE_FLAG(float, mem_defrag_waste_threshold);
ABSL_DECLARE_FLAG(uint32_t, mem_defrag_check_sec_interval);
ABSL_DECLARE_FLAG(bool, lua_resp2_legacy_float);
ABSL_DECLARE_FLAG(uint32_t, lua_max_stall_ms);
ABSL_DECLARE_FLAG(double, eviction_memory_budget_threshold);
ABSL_DECLARE_FLAG(std::vector<std::string>, command_alias);
ABSL_DECLARE_FLAG(bool, latency_tracking);
ABSL_DECLARE_FLAG(bool, enable_heartbeat_eviction);
ABSL_DECLARE_FLAG(double, table_growth_margin);

namespace dfly {

using namespace std;
using namespace util;
using absl::SetFlag;
using absl::StrCat;
using fb2::Fiber;
using ::io::Result;
using testing::AnyOf;
using testing::Contains;
using testing::ElementsAre;
using testing::HasSubstr;
using testing::Key;
using testing::Not;
using testing::Pair;
using testing::UnorderedElementsAre;

namespace {

constexpr unsigned kPoolThreadCount = 4;

const char kKey1[] = "x";
const char kKey2[] = "b";

const char kKeySid0[] = "x";
const char kKeySid1[] = "c";
const char kKeySid2[] = "b";

}  // namespace

// This test is responsible for server and main service
// (connection, transaction etc) families.
class DflyEngineTest : public BaseFamilyTest {
 protected:
  DflyEngineTest() {
    num_threads_ = kPoolThreadCount;
  }
};

class DflyEngineTestWithRegistry : public BaseFamilyTest {
 protected:
  DflyEngineTestWithRegistry() {
    num_threads_ = kPoolThreadCount;
    ResetService();
  }
};

class SingleThreadDflyEngineTest : public BaseFamilyTest {
 protected:
  SingleThreadDflyEngineTest() {
    num_threads_ = 1;
  }
};

class DefragDflyEngineTest : public SingleThreadDflyEngineTest {};

// TODO: implement equivalent inline parsing in RespSrvParser.
TEST_F(DflyEngineTest, Sds) {
  int argc;
  sds* argv = sdssplitargs("\r\n", &argc);
  EXPECT_EQ(0, argc);
  sdsfreesplitres(argv, argc);

  argv = sdssplitargs("\026 \020 \200 \277 \r\n", &argc);
  EXPECT_EQ(4, argc);
  EXPECT_STREQ("\026", argv[0]);
  sdsfreesplitres(argv, argc);

  argv = sdssplitargs(R"(abc "oops\n" )"
                      "\r\n",
                      &argc);
  EXPECT_EQ(2, argc);
  EXPECT_STREQ("oops\n", argv[1]);
  sdsfreesplitres(argv, argc);

  argv = sdssplitargs(R"( "abc\xf0" )"
                      "\t'oops\n'  \r\n",
                      &argc);
  ASSERT_EQ(2, argc);
  EXPECT_STREQ("abc\xf0", argv[0]);
  EXPECT_STREQ("oops\n", argv[1]);
  sdsfreesplitres(argv, argc);
}

TEST_F(SingleThreadDflyEngineTest, GlobalSingleThread) {
  Run({"set", "a", "1"});
  Run({"move", "a", "1"});
}

TEST_F(DflyEngineTest, LuaErrors) {
  auto resp = Run({"eval", "return redis.error_reply('some error')", "0"});
  EXPECT_THAT(resp, ErrArg("some error"));

  resp = Run({"eval", "return redis.pcall('foo', 'bar')", "0"});
  EXPECT_THAT(resp, ErrArg("ERR unknown command"));

  resp = Run({"eval", "return redis.pcall('incrby', 'foo', 'bar')", "1"});
  EXPECT_THAT(resp, ErrArg("ERR Number of keys can't be greater than number of args"));

  // Precompiled bytecode is rejected.
  const string kBytecode = "\x1bLua return 1";
  EXPECT_THAT(Run({"eval", kBytecode, "0"}), ErrArg("attempt to load a binary chunk"));
  EXPECT_THAT(Run({"script", "load", kBytecode}), ErrArg("attempt to load a binary chunk"));

  // Error stats keys must not grow with errors chosen by scripts.
  for (string_view msg : {"script-err-1", "script-err-2", "-script-err-3"}) {
    EXPECT_THAT(Run({"eval", "return {err = ARGV[1]}", "0", msg}),
                ErrArg(absl::StripPrefix(msg, "-")));
  }
  const string errorstats = Run({"INFO", "ERRORSTATS"}).GetString();
  EXPECT_THAT(errorstats, Not(HasSubstr("script-err")));
  EXPECT_THAT(errorstats, Not(HasSubstr("some error")));
  EXPECT_THAT(errorstats, HasSubstr("script_error:"));
}

TEST_F(DflyEngineTest, EvalStallTimeout) {
  absl::FlagSaver saver;
  SetFlag(&FLAGS_lua_max_stall_ms, 100);

  auto resp = Run({"eval", "while true do end", "0"});
  EXPECT_THAT(resp, ErrArg("Script killed: blocked its thread for too long"));
}

TEST_F(DflyEngineTest, EvalStallTimeoutCaught) {
  absl::FlagSaver saver;
  SetFlag(&FLAGS_lua_max_stall_ms, 100);

  auto resp = Run({"eval", "return pcall(function() while true do end end)", "0"});
  EXPECT_THAT(resp, ErrArg("Script killed: blocked its thread for too long"));
}

TEST_F(DflyEngineTest, EvalResp) {
  auto resp = Run({"eval", "return 43", "0"});
  EXPECT_THAT(resp, IntArg(43));

  resp = Run({"eval", "return {5, 'foo', 17.5}", "0"});
  ASSERT_THAT(resp, ArrLen(3));
  EXPECT_THAT(resp.GetVec(), ElementsAre(IntArg(5), "foo", "17.5"));

  resp = Run({"eval", "return {map={a=1,b=2}}", "0"});
  ASSERT_THAT(resp, ArrLen(4));
  EXPECT_THAT(resp.GetVec(), AnyOf(ElementsAre("a", IntArg(1), "b", IntArg(2)),
                                   ElementsAre("b", IntArg(2), "a", IntArg(1))));

  // The cycle is replaced by an error where it gets nested deeper than 128 tables.
  resp = Run({"eval", "local k = {}; k[1] = k; return {map = {[k] = 1}}", "0"});
  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec()[1], IntArg(1));
  for (int depth = 2; depth <= 128; ++depth) {
    ASSERT_THAT(resp.GetVec()[0], ArrLen(1));
    resp = resp.GetVec()[0];
  }
  EXPECT_THAT(resp.GetVec()[0], ErrArg("reached lua stack limit"));

  // EVAL must accept cycles in fields that are not serialized.
  resp = Run({"eval", "local t = {1}; t.self = t; return t", "0"});
  EXPECT_THAT(resp, RespElementsAre(IntArg(1)));
}

TEST_F(DflyEngineTest, EvalGetLargeBorrowedStrings) {
  std::string raw(32 * 1024, '\x81');
  std::string ascii(32 * 1024, 'a');

  EXPECT_THAT(Run({"set", "ascii", ascii}), "OK");
  EXPECT_THAT(Run({"set", "raw", raw}), "OK");
  optional<int64_t> ascii_usage = Run({"memory", "usage", "ascii"}).GetInt();
  optional<int64_t> raw_usage = Run({"memory", "usage", "raw"}).GetInt();
  ASSERT_TRUE(ascii_usage);
  ASSERT_TRUE(raw_usage);
  EXPECT_GT(*raw_usage, *ascii_usage);

  EXPECT_THAT(Run({"eval", "return {redis.call('get', KEYS[1]), redis.call('get', KEYS[2])}", "2",
                   "ascii", "raw"}),
              RespElementsAre(ascii, raw));
}

TEST_F(DflyEngineTest, EvalPublish) {
  auto resp = pp_->at(1)->Await([&] { return Run({"subscribe", "foo"}); });
  EXPECT_THAT(resp, ArrLen(3));

  resp = Run({"eval", "return redis.call('publish', 'foo', 'bar')", "0"});
  EXPECT_THAT(resp, IntArg(1));
}

TEST_F(DflyEngineTest, EvalBug59) {
  auto resp = Run({"eval", R"(
local epoch
if redis.call('exists', KEYS[2]) ~= 0 then
  epoch = redis.call("hget", KEYS[2], "e")
end
if epoch == false or epoch == nil then
  epoch = ARGV[6]
  redis.call("hset", KEYS[2], "e", epoch)
end
local offset = redis.call("hincrby", KEYS[2], "s", 1)
if ARGV[5] ~= '0' then
	redis.call("expire", KEYS[2], ARGV[5])
end
redis.call("xadd", KEYS[1], "MAXLEN", ARGV[2], offset, "d", ARGV[1])
redis.call("expire", KEYS[1], ARGV[3])
if ARGV[4] ~= '' then
	local payload = "__" .. "p1:" .. offset .. ":" .. epoch .. "__" .. ARGV[1]
	redis.call("publish", ARGV[4], payload)
end

return {offset, epoch}
    )",
                   "2", "x", "y", "1", "2", "3", "4", "5", "6"});
  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec(), ElementsAre(IntArg(1), "6"));
}

// Scenario: 1. a lua call A schedules itself on shards 0, 1, 2.
//           2. another lua call B schedules itself on shards 1,2 but on shard 1 (or 2) it
//              schedules itself before A.
//              the order of scheduling: shard 0: A, shard 1: B, A. shard 2: B, A.
//           3. A is executes its first command first, which coincendently runs only on shard 0,
//              hence A finishes before B and then it tries to cleanup.
//           4. There was an incorrect cleanup of multi-transactions that breaks for shard 1 (or 2)
//              because it assume the A is at front of the queue.
TEST_F(DflyEngineTest, EvalBug713) {
  const char* script = "return redis.call('get', KEYS[1])";

  // A
  auto fb0 = pp_->at(1)->LaunchFiber([&] {
    ThisFiber::Yield();
    for (unsigned i = 0; i < 50; ++i) {
      Run({"eval", script, "3", kKeySid0, kKeySid1, kKeySid2});
    }
  });

  // B
  for (unsigned j = 0; j < 50; ++j) {
    Run({"eval", script, "2", kKeySid1, kKeySid2});
  }
  fb0.Join();
}

// Tests deadlock that happenned due to a fact that trans->Schedule was called
// before interpreter->Lock().
//
// The problematic scenario:
// 1. transaction 1 schedules itself and blocks on an interpreter lock
// 2. transaction 2 schedules itself, but meanwhile an interpreter unlocks itself and
//    transaction 2 grabs the lock but can not progress due to transaction 1 already
//    scheduled before.
TEST_F(DflyEngineTest, EvalBug713b) {
  const char* script = "return redis.call('get', KEYS[1])";

  const uint32_t kNumFibers = 20;
  Fiber fibers[kNumFibers];

  for (unsigned j = 0; j < kNumFibers; ++j) {
    fibers[j] = pp_->at(1)->LaunchFiber([j, script, this] {
      for (unsigned i = 0; i < 50; ++i) {
        Run(StrCat("fb", j), {"eval", script, "3", kKeySid0, kKeySid1, kKeySid2});
      }
    });
  }

  for (unsigned j = 0; j < kNumFibers; ++j) {
    fibers[j].Join();
  }
}

TEST_F(DflyEngineTest, EvalSha) {
  auto resp = Run({"script", "load", "return 5"});
  EXPECT_THAT(resp, ArgType(RespExpr::STRING));

  string sha{ToSV(resp.GetBuf())};

  resp = Run({"evalsha", sha, "0"});
  EXPECT_THAT(resp, IntArg(5));

  absl::AsciiStrToUpper(&sha);
  resp = Run({"evalsha", sha, "0"});
  EXPECT_THAT(resp, IntArg(5));

  resp = Run({"evalsha", "foobar", "0"});
  EXPECT_THAT(resp, ErrArg("No matching"));

  resp = Run({"evalsha", "", "0"});
  EXPECT_THAT(resp, ErrArg("No matching"));

  resp = Run({"script", "load", "\n return 5"});

  // Important to keep spaces in order to be compatible with Redis.
  // See https://github.com/dragonflydb/dragonfly/issues/146
  EXPECT_THAT(resp, "c6459b95a0e81df97af6fdd49b1a9e0287a57363");
}

TEST_F(DflyEngineTest, EvalUnlock) {
  const string script = R"(
if redis.call("GET", KEYS[1]) ~= ARGV[1] then
  return 0
end
redis.call("DEL", KEYS[1])
return 1
)";
  const string sha = "b65bebd12bc1a39c8be8c6403d3b774c2e8d5fdb";
  EXPECT_THAT(Run({"evalsha", sha, "1", "lock", "token"}), ErrArg("NOSCRIPT"));
  EXPECT_EQ(Run({"set", "lock", "token"}), "OK");
  EXPECT_THAT(Run({"eval", script, "1", "lock", "other"}), IntArg(0));
  EXPECT_THAT(Run({"evalsha_ro", sha, "1", "lock", "token"}), ErrArg("read-only"));
  EXPECT_THAT(Run({"evalsha", sha, "1", "lock"}), IntArg(0));
  EXPECT_THAT(Run({"evalsha", sha, "1", "lock", "token"}), IntArg(1));
  EXPECT_THAT(Run({"evalsha", sha, "1", "lock", "token"}), IntArg(0));

  auto metrics = GetMetrics();
  auto stats = service_->mutable_registry()->NamedCallStats(metrics.cmd_call_stats);
  EXPECT_THAT(stats, Contains(Pair("delex", Key(3))));

  EXPECT_THAT(Run({"lpush", "lock", "token"}), IntArg(1));
  EXPECT_THAT(Run({"evalsha", sha, "1", "lock", "token"}), ErrArg("WRONGTYPE"));
  Run({"script", "flush"});
  EXPECT_THAT(Run({"evalsha", sha, "1", "lock", "token"}), ErrArg("NOSCRIPT"));
}

TEST_F(DflyEngineTest, EvalShaNegativeZeroNumKeys) {
  EXPECT_THAT(Run({"evalsha", "k1", "-0"}), ErrArg(facade::kInvalidIntErr));
  EXPECT_THAT(Run({"eval", "return 1", "-0"}), ErrArg(facade::kInvalidIntErr));
}

TEST_F(DflyEngineTest, EvalSelectDoesNotLeak) {
  Run({"select", "2"});
  Run({"set", "k2", "v"});
  Run({"select", "1"});
  Run({"set", "canary", "hi"});
  Run({"set", "k1b", "v"});
  // SELECT applies to the rest of the script (db 2 holds one key) ...
  EXPECT_THAT(Run({"eval", "redis.call('select', 2) return redis.call('dbsize')", "0"}), IntArg(1));
  // ... but must not move the connection off db 1.
  EXPECT_EQ(Run({"get", "canary"}), "hi");
}

TEST_F(DflyEngineTest, ScriptFlush) {
  auto resp = Run({"script", "load", "return 5"});
  EXPECT_THAT(resp, ArgType(RespExpr::STRING));
  string sha{ToSV(resp.GetBuf())};
  resp = Run({"evalsha", sha, "0"});
  EXPECT_THAT(5, resp.GetInt());
  resp = Run({"script", "exists", sha});
  EXPECT_THAT(resp, RespElementsAre(IntArg(1)));

  resp = Run({"script", "flush"});
  resp = Run({"script", "exists", sha});
  EXPECT_THAT(resp, RespElementsAre(IntArg(0)));
  EXPECT_THAT(Run({"evalsha", sha, "0"}), ErrArg("NOSCRIPT No matching script. Please use EVAL."));

  resp = Run({"script", "load", "return 5"});
  EXPECT_THAT(resp, ArgType(RespExpr::STRING));
  sha = string{ToSV(resp.GetBuf())};
  resp = Run({"evalsha", sha, "0"});
  EXPECT_THAT(5, resp.GetInt());
  resp = Run({"script", "exists", sha});
  EXPECT_THAT(resp, RespElementsAre(IntArg(1)));
}

// SCRIPT FLAGS on a sha that was never loaded used to publish script params without a body, so
// EVALSHA passed its NOSCRIPT guard and aborted inside LoadScript. See #8103.
TEST_F(DflyEngineTest, ScriptFlagsUnknownSha) {
  const char kSha[] = "0000000000000000000000000000000000000000";

  EXPECT_EQ(Run({"script", "flags", kSha, "no-writes"}), "OK");
  EXPECT_THAT(Run({"evalsha", kSha, "0"}), ErrArg("NOSCRIPT No matching script. Please use EVAL."));
  EXPECT_EQ(Run({"ping"}), "PONG");

  // A body-less entry must not leak into SCRIPT LIST, which is also what gets written to snapshots.
  auto resp = Run({"script", "load", "return 7"});
  ASSERT_THAT(resp, ArgType(RespExpr::STRING));
  string sha{ToSV(resp.GetBuf())};
  EXPECT_THAT(Run({"script", "list"}), RespElementsAre(RespElementsAre(sha, "return 7")));
}

TEST_F(DflyEngineTestWithRegistry, Hello) {
  auto resp = Run({"hello"});
  ASSERT_THAT(resp, ArrLen(14));
  resp = Run({"hello", "2"});
  ASSERT_THAT(resp, ArrLen(14));

  EXPECT_THAT(
      resp.GetVec(),
      ElementsAre("server", "redis", "version", "7.4.0", "dragonfly_version",
                  ArgType(RespExpr::STRING), "proto", IntArg(2), "id", ArgType(RespExpr::INT64),
                  "mode", testing::AnyOf("standalone", "cluster"), "role", "master"));

  resp = Run({"hello", "3"});
  ASSERT_THAT(resp, ArrLen(14));
  EXPECT_THAT(
      resp.GetVec(),
      ElementsAre("server", "redis", "version", "7.4.0", "dragonfly_version",
                  ArgType(RespExpr::STRING), "proto", IntArg(3), "id", ArgType(RespExpr::INT64),
                  "mode", testing::AnyOf("standalone", "cluster"), "role", "master"));

  // A bare HELLO keeps the current protocol.
  EXPECT_THAT(Run({"hello"}).GetVec()[7], IntArg(3));

  EXPECT_THAT(Run({"hello", "2", "AUTH", "uname", "pwd"}),
              ErrArg("WRONGPASS invalid username-password pair or user is disabled."));

  EXPECT_THAT(Run({"hello", "2", "AUTH", "default", "pwd"}),
              ErrArg("WRONGPASS invalid username-password pair or user is disabled."));

  resp = Run({"hello", "3", "AUTH", "default", ""});
  ASSERT_THAT(resp, ErrArg("WRONGPASS invalid username-password pair or user is disabled."));

  TestInitAclFam();

  resp = Run({"hello", "3", "AUTH", "default", "tmp"});
  ASSERT_THAT(resp, ArrLen(14));

  resp = Run({"hello", "3", "AUTH", "default", "tmp", "SETNAME", "myname"});
  ASSERT_THAT(resp, ArrLen(14));
}

using MP = MemcacheParser;

TEST_F(DflyEngineTest, Memcache) {
  EXPECT_THAT(RunMC(MP::SET, "persisted-key", MCArgs{"bar"}), ElementsAre("STORED"));
  // expiry of 0 removes the key expiry
  EXPECT_THAT(GetMC(MP::GAT, {"0", "persisted-key"}),
              ElementsAre("VALUE persisted-key 0 3", "bar", "END"));
}

TEST_F(DflyEngineTest, MemcacheIncr) {
  auto resp = RunMC(MP::INCR, "key", MCArgs{1});
  EXPECT_THAT(resp, ElementsAre("NOT_FOUND"));
  resp = RunMC(MP::SET, "key", MCArgs{"1"});
  EXPECT_THAT(resp, ElementsAre("STORED"));
  resp = RunMC(MP::INCR, "key", MCArgs{5});
  EXPECT_THAT(resp, ElementsAre("6"));
}

TEST_F(DflyEngineTest, MemcacheFlags) {
  using MP = MemcacheParser;

  auto resp = Run("resp", {"SET", "key", "bar", "_MCFLAGS", "42"});
  ASSERT_EQ(resp, "OK");
  MCResponse resp2 = RunMC(MP::GET, "key");
  EXPECT_THAT(resp2, ElementsAre("VALUE key 42 3", "bar", "END"));

  ASSERT_EQ(Run("resp", {"flushdb"}), "OK");
  pp_->AwaitFiberOnAll([](auto*) {
    if (auto* shard = EngineShard::tlocal(); shard) {
      EXPECT_EQ(namespaces->GetDefaultNamespace()
                    .GetDbSlice(shard->shard_id())
                    .GetDBTable(0)
                    ->mcflag.size(),
                0u);
    }
  });
}

TEST_F(DflyEngineTest, LimitMemory) {
  mi_option_enable(mi_option_limit_os_alloc);
  string blob(128, 'a');
  for (size_t i = 0; i < 10000; ++i) {
    auto resp = Run({"set", absl::StrCat(blob, i), blob});
    ASSERT_EQ(resp, "OK");
  }
}

TEST_F(DflyEngineTest, FlushAll) {
  auto fb0 = pp_->at(0)->LaunchFiber([&] { Run({"flushall"}); });

  auto fb1 = pp_->at(1)->LaunchFiber([&] {
    Run({"select", "2"});

    for (size_t i = 1; i < 100; ++i) {
      RespExpr resp = Run({"set", "foo", "bar"});
      ASSERT_EQ(resp, "OK");
      ThisFiber::Yield();
    }
  });

  fb0.Join();
  fb1.Join();
}

TEST_F(DflyEngineTest, OOM) {
  max_memory_limit = 300000;
  size_t i = 0;
  RespExpr resp;
  for (; i < 10000; i += 3) {
    resp = Run({"mset", StrCat("key", i), "bar", StrCat("key", i + 1), "bar", StrCat("key", i + 2),
                "bar"});
    if (resp != "OK")
      break;
    ASSERT_EQ(resp, "OK");
  }
  EXPECT_THAT(resp, ErrArg("Out of mem"));

  string_view commands[5] = {"set", "rpush", "sadd", "zadd", "hset"};
  for (unsigned j = 0; j < ABSL_ARRAYSIZE(commands); ++j) {
    string_view cmd = commands[j];
    vector<string_view> run_args({cmd, ""});
    if (cmd == "zadd") {
      run_args.push_back("1.1");
    } else if (cmd == "hset") {
      run_args.push_back("foo");
    }
    run_args.push_back("bar");

    for (unsigned i = 0; i < 5000; ++i) {
      auto str = StrCat("key", cmd, i);
      run_args[1] = str;
      resp = Run(run_args);

      if (resp.type == RespExpr::ERROR)
        break;

      ASSERT_THAT(resp, testing::AnyOf(IntArg(1), "OK")) << cmd;
    }
    EXPECT_THAT(resp, ErrArg("Out of mem"));
  }
}

TEST_F(DflyEngineTest, DenyOnOOMReadsLiveCounters) {
  auto [denied, allowed, denials] = pp_->at(0)->Await([] {
    ServerState* ss = ServerState::tlocal();
    uint64_t before = ss->stats.oom_error_cmd_cnt;
    max_memory_limit = 1ULL << 29;
    used_mem_current = 1ULL << 30;
    bool denied = ss->ShouldDenyOnOOM();
    used_mem_current = 1ULL << 28;
    bool allowed = !ss->ShouldDenyOnOOM();
    used_mem_current = 0;
    return tuple{denied, allowed, ss->stats.oom_error_cmd_cnt - before};
  });
  EXPECT_TRUE(denied);
  EXPECT_TRUE(allowed);
  EXPECT_EQ(denials, 1u);
}

/// Reproduces the case where items with expiry data were evicted,
/// and then written with the same key.
TEST_F(DflyEngineTest, Bug207) {
  max_memory_limit = 300000 * 4;

  // The threshold is set to 0.3 to trigger eviction earlier and prevent OOM.
  absl::FlagSaver fs;
  absl::SetFlag(&FLAGS_eviction_memory_budget_threshold, 0.3);

  shard_set->TEST_EnableCacheMode();

  /* The value should be large enough to avoid being inlined. Heartbeat evicts only objects for
   * which HasAllocated() returns true. */
  std::string value(1000, '.');

  ssize_t i = 0;
  RespExpr resp;
  for (; i < 1000; ++i) {
    resp = Run({"setex", StrCat("key", i), "30", value});
    ASSERT_EQ(resp, "OK");
  }

  // Eviction runs in the shard heartbeat, which may come only after the loop.
  WaitUntilCondition([this] { return GetMetrics().db_stats[0].events.evicted_keys > 0; }, 1s);
  auto metrics = GetMetrics();
  size_t evicted = metrics.db_stats[0].events.evicted_keys;
  EXPECT_GT(evicted, 0) << FormatMetrics(metrics);

  for (; i > 0; --i) {
    resp = Run({"setex", StrCat("key", i), "30", "bar"});
    ASSERT_EQ(resp, "OK");
  }

  // Eviction counters are cumulative and must survive a flush.
  Run({"FLUSHALL"});
  EXPECT_GE(GetMetrics().db_stats[0].events.evicted_keys, evicted);
}

TEST_F(DflyEngineTest, StickyEviction) {
  max_memory_limit = 600000;  // 0.6mb
  shard_set->TEST_EnableCacheMode();

  string tmp_val(100, '.');

  ssize_t failed = -1;

  for (ssize_t i = 0; i < 4500; ++i) {
    string key = StrCat("volatile", i);
    ASSERT_EQ("OK", Run({"set", key, tmp_val}));
    usleep(1);
  }

  bool done = false;
  for (ssize_t i = 0; !done && i < 5000; ++i) {
    string key = StrCat("key", i);
    while (true) {
      if (Run({"set", key, tmp_val}) != "OK") {
        failed = i;
        done = true;
        break;
      }

      // Eviction could have happened right after set, before stick. If so, try again
      if (Run({"stick", key}).GetInt() == 1) {
        break;
      }
    }
  }

  ASSERT_GE(failed, 0);
  // Make sure none of the sticky values was evicted
  for (ssize_t i = 0; i < failed; ++i) {
    ASSERT_THAT(Run({"exists", StrCat("key", i)}), IntArg(1));
  }
}

TEST_F(DflyEngineTest, ZeroAllocationEviction) {
  max_memory_limit = 500000;  // 0.5mb
  shard_set->TEST_EnableCacheMode();

  // Create entries with zero-allocation values (small integers)
  // but with long keys to consume memory
  string long_key_prefix(50, 'k');  // 50 character prefix

  vector<string> keys;
  int successful_sets = 0;
  for (int i = 0; i < 1000; ++i) {
    string key = StrCat(long_key_prefix, i);
    auto result = Run({"set", key, to_string(i)});  // small integer value
    if (result == "OK") {
      keys.emplace_back(key);
      successful_sets++;
    } else {
      break;  // Stop when we hit memory limit
    }
  }

  ASSERT_GT(successful_sets, 10) << "Should be able to set at least some keys";

  // Fill up more memory to trigger eviction
  string large_value(500, 'v');
  for (int i = 0; i < 500; ++i) {
    string key = StrCat("trigger", i);
    Run({"set", key, large_value});  // This will trigger eviction
  }

  // Verify that some zero-allocation entries were evicted
  int evicted_count = 0;
  for (const string& key : keys) {
    if (Run({"exists", key}).GetInt() == 0) {
      evicted_count++;
    }
  }

  // Should have evicted some entries with zero-allocation values
  // but not external (disk storage) entries
  EXPECT_GT(evicted_count, 0) << "Zero-allocation entries should be evicted under memory pressure";
}

// In a full table each new key evicts the tail of the stash bucket chosen by its hash. A command
// must not evict its own keys: the eviction journals a DEL before the MSET itself, so the replica
// would keep the key.
TEST_F(SingleThreadDflyEngineTest, MSetDoesNotEvictItsOwnKeys) {
  absl::FlagSaver fs;
  SetFlag(&FLAGS_enable_heartbeat_eviction, false);
  SetFlag(&FLAGS_table_growth_margin, 1e9);  // the table can not grow
  shard_set->TEST_EnableCacheMode();
  max_memory_limit = 1ULL << 30;
  used_mem_current.fetch_add(900ULL << 20);
  PrimeTable* pt = pp_->at(0)->Await([] {
    auto& db_slice = namespaces->GetDefaultNamespace().GetDbSlice(0);
    db_slice.UpdateMemoryParams(100LL << 20, db_slice.bytes_per_object());
    return db_slice.GetTables(0);
  });

  for (unsigned i = 0;; ++i) {
    auto [size, capacity, segments] = pp_->at(0)->Await([&] {
      return tuple{pt->size(), pt->capacity(), pt->GetSegmentCount()};
    });
    ASSERT_EQ(segments, 2u) << "the table grew";
    if (size == capacity)
      break;
    Run({"set", StrCat("filler:", i), string(32, 'v')});
  }

  // kSlotNum + 1 keys of the same segment and stash bucket: the last one evicts the first one.
  auto stash = [&](string_view key) {
    uint64_t hash = pt->DoHash(key);
    return pair{hash >> 63, hash % PrimeTable::Segment_t::kStashBucketNum};
  };
  vector<string> args = {"MSET"};
  for (unsigned i = 0; args.size() < 2 * PrimeTable::kSlotNum + 3; ++i) {
    if (string key = StrCat("k", i); stash(key) == stash("k0"))
      args.insert(args.end(), {key, "v"});
  }

  size_t evicted = GetMetrics().db_stats[0].events.evicted_keys;
  size_t hard_evicted = GetMetrics().events.hard_evictions;
  Run(args);
  EXPECT_GE(GetMetrics().db_stats[0].events.evicted_keys - evicted, PrimeTable::kSlotNum);

  // Heartbeat eviction is off: every eviction here happened on insert.
  EXPECT_EQ(GetMetrics().events.hard_evictions - hard_evicted,
            GetMetrics().db_stats[0].events.evicted_keys - evicted);
  EXPECT_EQ(1, CheckedInt({"exists", "k0"}));
}

TEST_F(DflyEngineTest, PSubscribe) {
  single_response_ = false;
  auto resp = pp_->at(1)->Await([&] { return Run({"psubscribe", "a*", "b*"}); });
  EXPECT_THAT(resp, ArrLen(3));
  resp = pp_->at(0)->Await([&] { return Run({"publish", "ab", "foo"}); });
  EXPECT_THAT(resp, IntArg(1));

  pp_->AwaitFiberOnAll([](ProactorBase* pb) {});

  ASSERT_EQ(1, SubscriberMessagesLen("IO1"));

  const auto& msg = GetPublishedMessage("IO1", 0);
  EXPECT_EQ("foo", msg.message);
  EXPECT_EQ("ab", msg.channel);
  EXPECT_EQ("a*", msg.pattern);
}

TEST_F(DflyEngineTest, PSubscribeMatchOnlyStar) {
  single_response_ = false;
  auto resp = pp_->at(1)->Await([&] { return Run({"psubscribe", "*"}); });
  EXPECT_THAT(resp, ArrLen(3));
  resp = pp_->at(0)->Await([&] { return Run({"PUBLISH", "1234567890123456", "abc"}); });
  EXPECT_THAT(resp, IntArg(1));

  pp_->AwaitFiberOnAll([](ProactorBase* pb) {});

  ASSERT_EQ(1, SubscriberMessagesLen("IO1"));

  const auto& msg = GetPublishedMessage("IO1", 0);
  EXPECT_EQ("abc", msg.message);
  EXPECT_EQ("1234567890123456", msg.channel);
  EXPECT_EQ("*", msg.pattern);
}

TEST_F(DflyEngineTest, Unsubscribe) {
  auto resp = Run({"unsubscribe", "a"});
  EXPECT_THAT(resp.GetVec(), ElementsAre("unsubscribe", "a", IntArg(0)));

  resp = Run({"unsubscribe"});
  EXPECT_THAT(resp.GetVec(), ElementsAre("unsubscribe", ArgType(RespExpr::NIL), IntArg(0)));

  single_response_ = false;

  Run({"subscribe", "a", "b"});

  resp = Run({"unsubscribe", "a"});
  EXPECT_THAT(resp.GetVec(), ElementsAre("unsubscribe", "a", IntArg(1)));

  resp = Run({"unsubscribe"});
  EXPECT_THAT(resp.GetVec(), ElementsAre("unsubscribe", "b", IntArg(0)));
}

TEST_F(DflyEngineTest, PUnsubscribe) {
  auto resp = Run({"punsubscribe", "a*"});
  EXPECT_THAT(resp.GetVec(), ElementsAre("punsubscribe", "a*", IntArg(0)));

  resp = Run({"punsubscribe"});
  EXPECT_THAT(resp.GetVec(), ElementsAre("punsubscribe", ArgType(RespExpr::NIL), IntArg(0)));

  single_response_ = false;
  Run({"psubscribe", "a*", "b*"});

  resp = Run({"punsubscribe", "a*"});
  EXPECT_THAT(resp.GetVec(), ElementsAre("punsubscribe", "a*", IntArg(1)));

  resp = Run({"punsubscribe"});
  EXPECT_THAT(resp.GetVec(), ElementsAre("punsubscribe", "b*", IntArg(0)));
}

TEST_F(DflyEngineTest, ShardChannels) {
  single_response_ = false;

  // Shard channels are a namespace of their own, which patterns do not match.
  pp_->at(1)->Await([&] { return Run({"subscribe", "c"}); });
  auto resp = pp_->at(1)->Await([&] { return Run({"psubscribe", "p*"}); });
  EXPECT_THAT(resp, RespElementsAre("psubscribe", "p*", IntArg(2)));
  resp = pp_->at(1)->Await([&] { return Run({"ssubscribe", "p1"}); });
  EXPECT_THAT(resp, RespElementsAre("ssubscribe", "p1", IntArg(1)));

  EXPECT_THAT(Run({"spublish", "p1", "shard"}), IntArg(1));
  EXPECT_THAT(Run({"publish", "p1", "regular"}), IntArg(1));
  EXPECT_THAT(Run({"spublish", "c", "none"}), IntArg(0));
  EXPECT_THAT(Run({"pubsub", "numsub", "c", "p1"}),
              RespElementsAre("c", IntArg(1), "p1", IntArg(0)));
  EXPECT_THAT(Run({"pubsub", "shardnumsub", "c", "p1"}),
              RespElementsAre("c", IntArg(0), "p1", IntArg(1)));
  EXPECT_THAT(Run({"pubsub", "channels"}), RespElementsAre("c"));
  EXPECT_THAT(Run({"pubsub", "shardchannels"}), RespElementsAre("p1"));

  pp_->AwaitFiberOnAll([](ProactorBase* pb) {});
  ASSERT_EQ(2, SubscriberMessagesLen("IO1"));
  EXPECT_TRUE(GetPublishedMessage("IO1", 0).is_sharded);
  EXPECT_EQ("shard", GetPublishedMessage("IO1", 0).message);
  EXPECT_EQ("p*", GetPublishedMessage("IO1", 1).pattern);
  EXPECT_EQ("regular", GetPublishedMessage("IO1", 1).message);

  // Unsubscribing from all channels of one kind keeps the other kinds.
  resp = pp_->at(1)->Await([&] { return Run({"sunsubscribe"}); });
  EXPECT_THAT(resp, RespElementsAre("sunsubscribe", "p1", IntArg(0)));
  EXPECT_THAT(Run({"publish", "c", "kept"}), IntArg(1));
  resp = pp_->at(1)->Await([&] { return Run({"sunsubscribe"}); });
  EXPECT_THAT(resp, RespElementsAre("sunsubscribe", ArgType(RespExpr::NIL), IntArg(0)));

  pp_->at(1)->Await([&] { return Run({"ssubscribe", "s"}); });
  resp = pp_->at(1)->Await([&] { return Run({"unsubscribe"}); });
  EXPECT_THAT(resp, RespElementsAre("unsubscribe", "c", IntArg(1)));
  resp = pp_->at(1)->Await([&] { return Run({"unsubscribe"}); });
  EXPECT_THAT(resp, RespElementsAre("unsubscribe", ArgType(RespExpr::NIL), IntArg(1)));
  EXPECT_THAT(Run({"pubsub", "shardnumsub", "s"}), RespElementsAre("s", IntArg(1)));

  // RESET drops shard channels too.
  pp_->at(1)->Await([&] { return Run({"subscribe", "c"}); });
  pp_->at(1)->Await([&] { return Run({"reset"}); });
  EXPECT_THAT(Run({"pubsub", "shardnumsub", "s"}), RespElementsAre("s", IntArg(0)));
  EXPECT_THAT(Run({"pubsub", "numsub", "c"}), RespElementsAre("c", IntArg(0)));
  EXPECT_THAT(Run({"pubsub", "numpat"}), IntArg(0));

  // So does closing the connection.
  pp_->at(1)->Await([&] {
    Run({"subscribe", "c"});
    Run({"psubscribe", "p*"});
    Run({"ssubscribe", "s"});
    service_->OnConnectionClose(GetConnection(GetId())->cntx());
  });
  EXPECT_THAT(Run({"pubsub", "shardnumsub", "s"}), RespElementsAre("s", IntArg(0)));
  EXPECT_THAT(Run({"pubsub", "numsub", "c"}), RespElementsAre("c", IntArg(0)));
  EXPECT_THAT(Run({"pubsub", "numpat"}), IntArg(0));
}

TEST_F(DflyEngineTest, MonitorSubscriptionsAccounting) {
  EXPECT_EQ(Run({"monitor"}), "OK");
  EXPECT_EQ(1u, NumSubscriptions("IO0"));

  // Deactivating the monitor (here via QUIT) must fully undo its contribution to `subscriptions`,
  // so the connection is treated as non-subscribed again (eligible for thread migration and
  // synchronous dispatch).
  EXPECT_EQ(Run({"quit"}), "OK");
  EXPECT_EQ(0u, NumSubscriptions("IO0"));
}

// MONITOR stamps every line with "<seconds>.<microseconds>", exactly six fraction digits.
TEST_F(DflyEngineTest, MonitorTimestamp) {
  EXPECT_EQ(Run({"monitor"}), "OK");

  constexpr int kCommands = 20;
  vector<pair<int64_t, int64_t>> windows;  // unix microseconds before and after each command
  for (int i = 0; i < kCommands; ++i) {
    int64_t before = absl::ToUnixMicros(absl::Now());
    Run("cl", {"SET", "k", absl::StrCat(i)});
    windows.emplace_back(before, absl::ToUnixMicros(absl::Now()));
  }

  auto messages = pp_->at(0)->Await([&] { return GetConnection("IO0")->monitor_messages; });
  ASSERT_EQ(messages.size(), size_t(kCommands));
  for (int i = 0; i < kCommands; ++i) {
    const string& msg = messages[i];
    EXPECT_THAT(msg, HasSubstr(absl::StrCat("\"SET\" \"k\" \"", i, "\"")));

    string_view timestamp = string_view(msg).substr(0, msg.find(' '));
    size_t dot = timestamp.find('.');
    ASSERT_NE(dot, string_view::npos) << msg;
    EXPECT_EQ(timestamp.size() - dot - 1, 6u) << msg;

    int64_t sec = 0, usec = 0;
    ASSERT_TRUE(absl::SimpleAtoi(timestamp.substr(0, dot), &sec)) << msg;
    ASSERT_TRUE(absl::SimpleAtoi(timestamp.substr(dot + 1), &usec)) << msg;
    int64_t stamp = sec * 1'000'000 + usec;
    EXPECT_LE(windows[i].first, stamp) << msg;
    EXPECT_LE(stamp, windows[i].second) << msg;
  }
}

#ifdef USE_ABSL_LOG
// Collects failed-command lines from their VLOG(2) twin; the WARNING copy is rate-limited.
class FailedCmdSink : public absl::LogSink {
 public:
  FailedCmdSink() : vlog_level_(absl::SetVLogLevel("main_service", 2)) {
    absl::AddLogSink(this);
  }

  ~FailedCmdSink() override {
    absl::RemoveLogSink(this);
    absl::SetVLogLevel("main_service", vlog_level_);
  }

  void Send(const absl::LogEntry& entry) override {
    if (absl::StrContains(entry.text_message(), "failed with reason")) {
      absl::MutexLock lk(mu_);
      lines_.emplace_back(entry.text_message());
    }
  }

  vector<string> Lines() {
    absl::MutexLock lk(mu_);
    return lines_;
  }

 private:
  int vlog_level_;
  absl::Mutex mu_;
  vector<string> lines_;
};

TEST_F(DflyEngineTest, HelloAuthHidden) {
  absl::FlagSaver fs;
  Run({"config", "set", "slowlog_log_slower_than", "0"});
  EXPECT_EQ(Run({"monitor"}), "OK");

  FailedCmdSink sink;
  Run("cl", {"hello", "3", "auth", "u", "secret"});
  Run("cl", {"hello", "3", "auht", "u", "secret"});
  Run("cl", {"hello"});
  auto resp = Run("cl", {"hello", "4", "AUTH", "u", "secret"});
  Run("cl", {"auth", "u", "secret"});
  Run("cl", {"acl", "setuser", "v", ">secret", "nosuchrule"});

  EXPECT_EQ(resp.GetString(), "ERR unknown command 'HELLO' with args beginning with: `4`");
  EXPECT_THAT(sink.Lines(), Contains(HasSubstr(" HELLO 3 failed with reason: syntax error")));
  EXPECT_THAT(sink.Lines(), testing::Each(testing::Not(HasSubstr("secret"))));

  auto monitor = pp_->at(0)->Await([&] { return GetConnection("IO0")->monitor_messages; });
  EXPECT_THAT(monitor, Contains(testing::EndsWith(R"("HELLO" "3")")));
  EXPECT_THAT(monitor, testing::Each(testing::Not(HasSubstr("secret"))));

  vector<vector<string>> slowlog;
  resp = Run("cl", {"slowlog", "get", "100"});
  for (const auto& entry : resp.GetVec())
    slowlog.push_back(StrArray(entry.GetVec()[3]));
  EXPECT_THAT(slowlog, Contains(ElementsAre("HELLO", "3", "... (3 more arguments)")));
  EXPECT_THAT(slowlog, Contains(ElementsAre("AUTH", "... (2 more arguments)")));
  EXPECT_THAT(slowlog, testing::Each(testing::Not(Contains(HasSubstr("secret")))));
}

// The reason may quote client input, which must not be able to forge a log record.
TEST_F(DflyEngineTest, FailedCommandLogIsSingleLine) {
  FailedCmdSink sink;
  Run({"config", "foo\r\nforged"});

  EXPECT_THAT(sink.Lines(), Contains(HasSubstr("'FOO  FORGED'")));
  EXPECT_THAT(sink.Lines(), testing::Each(testing::Not(testing::ContainsRegex("[\r\n]"))));
}

TEST_F(DflyEngineTest, ConfigSetValueHidden) {
  absl::FlagSaver fs;
  Run({"config", "set", "slowlog_log_slower_than", "0"});

  FailedCmdSink sink;
  Run({"config", "set", "masterauth", "secret"});
  Run({"config", "set", "requirepas", "secret"});
  Run({"config", "setrequirepass", "secret"});
  Run({"config", "set", "requirepasssecret"});
  Run({"config", "get", "maxmemory"});
  Run({"config", "get"});

  EXPECT_THAT(sink.Lines(),
              Contains(HasSubstr(" CONFIG set requirepas failed with reason: Unknown option")));
  EXPECT_THAT(sink.Lines(), testing::Each(testing::Not(HasSubstr("secret"))));

  vector<vector<string>> slowlog;
  auto resp = Run({"slowlog", "get", "100"});
  for (const auto& entry : resp.GetVec())
    slowlog.push_back(StrArray(entry.GetVec()[3]));
  EXPECT_THAT(slowlog,
              Contains(ElementsAre("CONFIG", "set", "masterauth", "... (1 more arguments)")));
  EXPECT_THAT(slowlog, Contains(ElementsAre("CONFIG", "get", "maxmemory")));
  EXPECT_THAT(slowlog, Contains(ElementsAre("CONFIG", "setrequirepass", "... (1 more arguments)")));
  EXPECT_THAT(slowlog, testing::Each(testing::Not(Contains(HasSubstr("secret")))));
}
#endif

TEST_F(DflyEngineTest, Bug468) {
  RespExpr resp = Run({"multi"});
  ASSERT_EQ(resp, "OK");
  resp = Run({"SET", "foo", "bar", "EX", "moo"});
  ASSERT_EQ(resp, "QUEUED");

  resp = Run({"exec"});
  ASSERT_THAT(resp, RespElementsAre(ErrArg("not an integer")));

  ASSERT_FALSE(IsLocked(0, "foo"));

  resp = Run({"eval", "return redis.call('set', 'foo', 'bar', 'EX', 'moo')", "1", "foo"});
  ASSERT_THAT(resp, ErrArg("not an integer"));

  ASSERT_FALSE(IsLocked(0, "foo"));
}

struct CountingConsumer : public DbSlice::ChangeConsumerInterface {
  explicit CountingConsumer(unsigned* cb_hits) : cb_hits_(cb_hits) {
  }

  void OnChange(DbIndex db_index, const ChangeReq&) {
    (*cb_hits_)++;
  }

  unsigned* cb_hits_;
};

TEST_F(DflyEngineTest, Bug496) {
  shard_set->RunBlockingInParallel([](EngineShard* shard) {
    auto& db = namespaces->GetDefaultNamespace().GetDbSlice(shard->shard_id());

    unsigned cb_hits = 0;
    CountingConsumer consumer{&cb_hits};

    // RegisterOnChange requires the shard lock to be held (see #7153).
    shard->shard_lock()->Acquire(IntentLock::EXCLUSIVE);
    db.RegisterOnChange(&consumer);
    shard->shard_lock()->Release(IntentLock::EXCLUSIVE);

    {
      auto res = *db.AddOrFind({}, "key-1", std::nullopt);
      EXPECT_TRUE(res.is_new);
      EXPECT_EQ(cb_hits, 1);
    }

    {
      auto res = *db.AddOrFind({}, "key-1", std::nullopt);
      EXPECT_FALSE(res.is_new);
      EXPECT_EQ(cb_hits, 2);
    }

    {
      auto res = *db.AddOrFind({}, "key-2", std::nullopt);
      EXPECT_TRUE(res.is_new);
      EXPECT_EQ(cb_hits, 3);
    }

    EXPECT_TRUE(db.UnregisterOnChange(&consumer));
  });
}

TEST_F(DflyEngineTest, ReduceHeapUsageIdempotent) {
  shard_set->RunBlockingInParallel([](EngineShard* shard) {
    auto& db = namespaces->GetDefaultNamespace().GetDbSlice(shard->shard_id());

    {
      auto res = *db.AddOrFind({}, "key", std::nullopt);
      res.it->second.SetString(string(1000, 'x'));
    }

    size_t before = db.GetStats().db_stats[0].obj_memory_usage;
    EXPECT_GT(before, 0u);

    auto res = db.FindMutable({}, "key");
    res.post_updater.ReduceHeapUsage();
    // A second call before the value is replaced must not subtract the same bytes again.
    res.post_updater.ReduceHeapUsage();
    res.post_updater.Run();

    EXPECT_EQ(db.GetStats().db_stats[0].obj_memory_usage, before);
  });
}

TEST_F(DflyEngineTest, Issue607) {
  // https://github.com/dragonflydb/dragonfly/issues/607

  Run({"SET", "key", "value1"});
  EXPECT_EQ(Run({"GET", "key"}), "value1");

  Run({"SET", "key", "value2"});
  EXPECT_EQ(Run({"GET", "key"}), "value2");

  Run({"EXPIRE", "key", "1000"});

  Run({"SET", "key", "value3"});
  EXPECT_EQ(Run({"GET", "key"}), "value3");
}

TEST_F(DflyEngineTest, Issue679) {
  // https://github.com/dragonflydb/dragonfly/issues/679

  Run({"HMSET", "a", "key", "val"});
  Run({"EXPIRE", "a", "1000"});
  Run({"HMSET", "a", "key", "vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv"});
  Run({"EXPIRE", "a", "1001"});
}

TEST_F(DflyEngineTest, Issue742) {
  // https://github.com/dragonflydb/dragonfly/issues/607
  // The stack was not cleaned in case of an error and it blew up.
  for (int i = 0; i < 3'000; i++) {
    Run({"EVAL", "redis.get(KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5])", "5", "k1", "k2", "k3",
         "k4", "k5"});
  }
}

TEST_F(DefragDflyEngineTest, TestDefragOption) {
  GTEST_SKIP() << "Defragmentation check takes too long. Disabling this test";

  // mem_defrag_threshold is based on RSS statistic, but we don't count it in the test
  absl::SetFlag(&FLAGS_mem_defrag_threshold, 0.0);
  absl::SetFlag(&FLAGS_mem_defrag_check_sec_interval, 0);
  absl::SetFlag(&FLAGS_mem_defrag_waste_threshold, 0.1);

  //  Fill data into dragonfly and then check if we have
  //  any location in memory to defrag. See issue #448 for details about this.
  constexpr size_t kMaxMemoryForTest = 1'100'000;
  constexpr int kNumberOfKeys = 1'000;  // this fill the memory
  constexpr int kKeySize = 637;
  constexpr int kMaxDefragTriesForTests = 30;
  constexpr int kFactor = 4;

  max_memory_limit = kMaxMemoryForTest;  // control memory size so no need for too many keys
  std::vector<std::string> keys2delete;
  keys2delete.push_back("del");

  // create keys that we would like to remove, try to make it none adjusting locations
  for (int i = 0; i < kNumberOfKeys; i += kFactor) {
    keys2delete.push_back("key-name:" + std::to_string(i));
  }

  std::vector<std::string_view> keys(keys2delete.begin(), keys2delete.end());

  Run({"SELECT", "2"});

  RespExpr resp = Run(
      {"DEBUG", "POPULATE", std::to_string(kNumberOfKeys), "key-name", std::to_string(kKeySize)});
  ASSERT_EQ(resp, "OK");
  auto r = CheckedInt({"DBSIZE"});

  ASSERT_EQ(r, kNumberOfKeys);

  shard_set->pool()->AwaitFiberOnAll([&](unsigned index, ProactorBase* base) {
    EngineShard* shard = EngineShard::tlocal();
    ASSERT_FALSE(shard == nullptr);  // we only have one and its should not be empty!
    ThisFiber::SleepFor(100ms);

    // make sure that the task that collect memory usage from all shard ran
    // for at least once, and that no defrag was done yet.
    auto stats = shard->stats();
    for (int i = 0; i < 3; i++) {
      ThisFiber::SleepFor(100ms);
      EXPECT_EQ(stats.defrag_realloc_total, 0);
    }
  });

  ArgSlice delete_cmd(keys);
  r = CheckedInt(delete_cmd);
  LOG(INFO) << "finish deleting memory entries " << r;
  // the first element in this is the command del so size is one less
  ASSERT_EQ(r, keys2delete.size() - 1);
  // At this point we need to see whether we did running the task and whether the task did something
  shard_set->pool()->AwaitFiberOnAll([&](unsigned index, ProactorBase* base) {
    EngineShard* shard = EngineShard::tlocal();
    ASSERT_TRUE(shard != nullptr);  // we only have one and its should not be empty!
    // a "busy wait" to ensure that memory defragmentations was successful:
    // the task ran and did it work
    auto stats = shard->stats();
    for (int i = 0; i < kMaxDefragTriesForTests && stats.defrag_realloc_total == 0; i++) {
      stats = shard->stats();
      ThisFiber::SleepFor(220ms);
    }
    // make sure that we successfully found places to defrag in memory
    EXPECT_GT(stats.defrag_realloc_total, 0);
    EXPECT_GE(stats.defrag_attempt_total, stats.defrag_realloc_total);
  });
}

TEST_F(DefragDflyEngineTest, DefragEventuallyFinishes) {
  Run("DEBUG POPULATE 5000 key 256");
  Run("FT.CREATE index ON HASH PREFIX 1 doc: SCHEMA t TAG WITHSUFFIXTRIE");
  for (int i = 0; i < 1000; ++i) {
    Run(absl::StrFormat("HSET doc:%d t category%d", i, i));
  }

  shard_set->pool()->AwaitFiberOnAll([&](unsigned, ProactorBase*) {
    auto* shard = EngineShard::tlocal();
    if (!shard)
      return;

    // Try to run defrag at least this many times and stop early if cursor reaches the end (winds
    // back to 0)
    constexpr auto max_attempts = 500;

    std::vector<uint64_t> cursor_states;
    cursor_states.reserve(max_attempts);

    cursor_states.push_back(shard->GetDefragCursor());
    EXPECT_EQ(cursor_states.back(), 0);

    for (int i = 0; i < max_attempts; ++i) {
      PageUsage page_usage{CollectPageStats::NO, 0, CycleQuota{CycleQuota::kDefaultDefragQuota}};
      page_usage.SetForceReallocate(true);

      shard->DoDefrag(&page_usage);
      cursor_states.push_back(shard->GetDefragCursor());
      if (cursor_states.back() == 0)
        return;
    }

    // Defrag ran at least once
    EXPECT_GT(cursor_states.size(), 1);
    EXPECT_EQ(cursor_states.back(), 0)
        << "did not conclude defragmenting in " << cursor_states.size() << " runs";

    EXPECT_GT(shard->stats().defrag_realloc_total, 0);
    EXPECT_GE(shard->stats().defrag_attempt_total, shard->stats().defrag_realloc_total);
  });
}

TEST_F(DefragDflyEngineTest, SegmentsRelocated) {
  // runs defrag on all segments, checks whether the state is consistent afterwards
  constexpr size_t kKeys = 5000;
  Run({"DEBUG", "POPULATE", std::to_string(kKeys), "key", "32"});

  shard_set->pool()->AwaitFiberOnAll([&](unsigned, ProactorBase*) {
    auto* shard = EngineShard::tlocal();
    auto& slice = namespaces->GetDefaultNamespace().GetDbSlice(shard->shard_id());
    auto* db = slice.GetDBTable(0);
    auto& table = db->prime;

    auto collect_addresses = [&] {
      absl::flat_hash_map<size_t, uintptr_t> seg_ptrs;
      PrimeTable::Cursor cursor;
      do {
        auto [next, segment] = table.VisitSegment(cursor);
        cursor = next;
        if (!segment) {
          ADD_FAILURE() << "Valid cursor did not resolve to a segment";
          return seg_ptrs;
        }
        seg_ptrs.emplace(segment->first, reinterpret_cast<uintptr_t>(segment->second));
      } while (cursor);
      return seg_ptrs;
    };

    const auto before = collect_addresses();
    const size_t size_before = table.size();
    ASSERT_GT(before.size(), 1u);

    PageUsage page_usage{CollectPageStats::NO, 0, CycleQuota::Unlimited()};
    page_usage.SetForceReallocate(true);

    slice.DefragTableSegments(0, &page_usage);

    const auto after = collect_addresses();

    EXPECT_EQ(after.size(), before.size());
    EXPECT_EQ(table.size(), size_before);

    for (const auto& [sid, old_address] : before) {
      ASSERT_TRUE(after.contains(sid));
      EXPECT_NE(after.at(sid), old_address);
    }
  });

  EXPECT_EQ(CheckedInt({"DBSIZE"}), kKeys);
  // check some random keys
  for (size_t i = 0; i < kKeys; i += 341)
    EXPECT_EQ(CheckedInt({"STRLEN", absl::StrFormat("key:%d", i)}), 32);
}

TEST_F(DflyEngineTest, Issue752) {
  // https://github.com/dragonflydb/dragonfly/issues/752
  // local_result_ member was not reset between commands
  Run({"multi"});
  auto resp = Run({"llen", kKey1});
  ASSERT_EQ(resp, "QUEUED");
  resp = Run({"del", kKey1, kKey2});
  ASSERT_EQ(resp, "QUEUED");
  resp = Run({"exec"});
  ASSERT_THAT(resp, ArrLen(2));
  ASSERT_THAT(resp.GetVec(), ElementsAre(IntArg(0), IntArg(0)));
}

TEST_F(DflyEngineTest, Latency) {
  Run({"latency", "latest"});
}

TEST_F(DflyEngineTest, EvalBug2664) {
  absl::FlagSaver fs;
  SetFlag(&FLAGS_lua_resp2_legacy_float, true);

  auto resp = Run({"eval", "return 42.9", "0"});
  EXPECT_THAT(resp, IntArg(42));
  resp = Run({"eval", "return -3.8", "0"});
  EXPECT_THAT(resp, IntArg(-3));

  resp = Run({"hello", "3"});
  ASSERT_THAT(resp, ArrLen(14));

  resp = Run({"eval", "return 42.9", "0"});
  EXPECT_THAT(resp, IntArg(42));
}

TEST_F(DflyEngineTest, MemoryUsage) {
  for (unsigned i = 0; i < 1000; ++i) {
    Run({"rpush", "l1", StrCat("val", i)});
  }

  for (unsigned i = 0; i < 1000; ++i) {
    Run({"rpush", "l2", StrCat(string(200, 'a'), i)});
  }
  auto resp = Run({"memory", "usage", "l1"});
  EXPECT_GT(*resp.GetInt(), 8000);

  resp = Run({"memory", "usage", "l2"});
  EXPECT_GT(*resp.GetInt(), 100000);
}

// MEMORY USAGE without a key caused a DCHECK crash in CmdArgParser destructor
// because the parser error was never consumed.
TEST_F(DflyEngineTest, MemoryUsageNoKey) {
  auto resp = Run({"memory", "usage"});
  EXPECT_THAT(resp, ErrArg("syntax error"));
}

TEST_F(DflyEngineTest, DebugObject) {
  Run({"set", "key", "value"});
  Run({"lpush", "l1", "a", "b"});
  Run({"sadd", "s1", "1", "2", "3"});
  Run({"sadd", "s2", "a", "b", "c"});
  Run({"zadd", "z1", "1", "a", "2", "b", "3", "c"});
  Run({"hset", "h1", "a", "1", "b", "2", "c", "3"});
  auto resp = Run({"debug", "object", "key"});
  EXPECT_THAT(resp.GetString(), HasSubstr("encoding:raw"));
  resp = Run({"debug", "object", "l1"});
  EXPECT_THAT(resp.GetString(), HasSubstr("encoding:listpack"));
  resp = Run({"debug", "object", "s1"});
  EXPECT_THAT(resp.GetString(), HasSubstr("encoding:intset"));
  resp = Run({"debug", "object", "s2"});
  EXPECT_THAT(resp.GetString(), HasSubstr("encoding:dense_set"));
  resp = Run({"debug", "object", "z1"});
  EXPECT_THAT(resp.GetString(), HasSubstr("encoding:listpack"));

  // Test promotion to quicklist
  Run({"lpush", "l1", string(3000, 'x')});
  resp = Run({"debug", "object", "l1"});
  EXPECT_THAT(resp.GetString(), HasSubstr("encoding:quicklist"));
}

TEST_F(DflyEngineTest, StreamMemInfo) {
  for (int i = 1; i < 2; ++i) {
    Run({"XADD", "test", std::to_string(i), "var", "val" + std::to_string(i)});
  }

  int64_t stream_mem_first = GetMetrics().db_stats[0].memory_usage_by_type[OBJ_STREAM];
  EXPECT_GT(stream_mem_first, 0);

  auto dump = Run({"dump", "test"});
  Run({"del", "test"});
  Run({"restore", "test", "0", facade::ToSV(dump.GetBuf())});

  int64_t stream_mem_second = GetMetrics().db_stats[0].memory_usage_by_type[OBJ_STREAM];

  // stream_mem_first != stream_mem_second due to a preallocation in XADD command (see
  // STREAM_LISTPACK_MAX_PRE_ALLOCATE)
  EXPECT_GT(stream_mem_second, 0);
}

TEST_F(DflyEngineTest, ReplicaofRejectOnLoad) {
  service_->SwitchState(GlobalState::ACTIVE, GlobalState::LOADING);

  RespExpr res = Run({"REPLICAOF", "localhost", "3779"});

  ASSERT_THAT(res, ErrArg("LOADING Dragonfly is loading the dataset in memory"));
}

// Runs a command the way replication and slot migration replay it, without a client connection.
static facade::DispatchResult Replay(ProactorPool* pp, Service* service,
                                     initializer_list<string_view> args) {
  return pp->at(0)->Await([&] {
    JournalExecutor executor{service};
    journal::ParsedEntry::CmdData cmd{args.begin(), args.end(), args.size()};
    return executor.Execute(0, cmd);
  });
}

// Replayed commands have no connection to check for privileges, so TAKEN_OVER rejects their writes.
TEST_F(DflyEngineTest, ReplayWhenTakenOver) {
  service_->SwitchState(GlobalState::ACTIVE, GlobalState::TAKEN_OVER);
  auto set_res = Replay(pp_.get(), service_.get(), {"set", "foo", "bar"});
  auto ping_res = Replay(pp_.get(), service_.get(), {"ping"});
  service_->SwitchState(GlobalState::TAKEN_OVER, GlobalState::ACTIVE);

  EXPECT_EQ(set_res, facade::DispatchResult::ERROR);
  EXPECT_EQ(ping_res, facade::DispatchResult::OK);
  EXPECT_THAT(Run({"exists", "foo"}), IntArg(0));
}

// A replayed command that throws fails without closing a connection, since it has none.
TEST_F(DflyEngineTest, ReplayHandlerThrows) {
  auto handler = [](facade::CmdArgParser, CommandContext* cmd_cntx) {
    cmd_cntx->SendOk();  // debug builds check that every command replies
    throw std::runtime_error("handler failure");
  };
  std::move(*service_->mutable_registry()->Find("SET")).SetHandler(handler);

  EXPECT_EQ(Replay(pp_.get(), service_.get(), {"set", "foo", "bar"}),
            facade::DispatchResult::ERROR);
}

// TODO: to test transactions with a single shard since then all transactions become local.
// To consider having a parameter in dragonfly engine controlling number of shards
// unconditionally from number of cpus. TO TEST BLPOP under multi for single/multi argument case.

TEST_F(DflyEngineTest, CommandMetricLabels) {
  EXPECT_EQ(Run({"SET", "foo", "bar"}), "OK");
  EXPECT_EQ(Run({"GET", "foo"}), "bar");
  const Metrics metrics = GetMetrics();

  // The test connection counts as other
  EXPECT_EQ(metrics.facade_stats.conn_stats.command_cnt_other, 2);
  EXPECT_EQ(metrics.facade_stats.conn_stats.command_cnt_main, 0);
  EXPECT_EQ(metrics.facade_stats.conn_stats.num_conns_main, 0);
  EXPECT_EQ(metrics.facade_stats.conn_stats.num_conns_other, 0);
  EXPECT_EQ(metrics.io_threads, pp_->size());
  EXPECT_EQ(metrics.max_connected_clients_per_thread, 0);
}

TEST_F(DflyEngineTest, MemoryKeys) {
  Run({"debug", "populate", "10000", "abcd_efgh_ijkl_mnop", "10"});
  auto metrics = GetMetrics();
  EXPECT_GT(metrics.db_stats[0].memory_usage_by_type[OBJ_KEY], 100000);
}

// Verify that inline_keys, expire_count, and OBJ_KEY memory stay consistent
// when expire is added/removed on inline keys (regression for memory underflow bug).
TEST_F(DflyEngineTest, ExpireInlineKeyAccounting) {
  // Keys short enough to be stored inline (kInlineLen = 16).
  constexpr int kCount = 10;
  for (int i = 0; i < kCount; i++)
    Run({"set", absl::StrCat("k", i), "v"});

  auto stats = GetMetrics().db_stats[0];
  EXPECT_EQ(stats.inline_keys, kCount);
  EXPECT_EQ(stats.expire_count, 0u);
  EXPECT_EQ(stats.memory_usage_by_type[OBJ_KEY], 0);

  // Setting expire transitions inline -> SDS_TTL_TAG (heap-allocated).
  for (int i = 0; i < kCount; i++)
    Run({"expire", absl::StrCat("k", i), "3600"});

  stats = GetMetrics().db_stats[0];
  EXPECT_EQ(stats.inline_keys, 0u);
  EXPECT_EQ(stats.expire_count, kCount);
  EXPECT_GT(stats.memory_usage_by_type[OBJ_KEY], 0);

  // PERSIST transitions SDS_TTL_TAG -> inline again.
  for (int i = 0; i < kCount; i++)
    Run({"persist", absl::StrCat("k", i)});

  stats = GetMetrics().db_stats[0];
  EXPECT_EQ(stats.inline_keys, kCount);
  EXPECT_EQ(stats.expire_count, 0u);
  EXPECT_EQ(stats.memory_usage_by_type[OBJ_KEY], 0);

  // Re-expire then delete: prior bug caused memory accounting underflow on deletion.
  for (int i = 0; i < kCount; i++)
    Run({"expire", absl::StrCat("k", i), "3600"});
  for (int i = 0; i < kCount; i++)
    Run({"del", absl::StrCat("k", i)});

  stats = GetMetrics().db_stats[0];
  EXPECT_EQ(stats.inline_keys, 0u);
  EXPECT_EQ(stats.expire_count, 0u);
  EXPECT_EQ(stats.memory_usage_by_type[OBJ_KEY], 0);
}

namespace {

// Records the journaled commands. The first DEL parks in ThrottleIfNeeded, i.e. after the record
// has been appended but before control returns to the code that appended it.
class ParkFirstDel : public journal::JournalConsumerInterface {
 public:
  void ConsumeJournalChange(const journal::JournalChangeItem& item) override {
    cmds_.emplace_back(item.cmd);
    if (armed_ && item.cmd == "DEL") {
      armed_ = false;
      park_pending_ = true;
    }
  }

  void ThrottleIfNeeded() override {
    if (std::exchange(park_pending_, false)) {
      parked.Notify();
      release.Wait();  // A blocking wait that pauses the execution until the release is notified
    }
  }

  // Call on the proactor that the consumer is registered on.
  vector<string> cmds() const {
    return cmds_;
  }

  // parked and release are used to coordinate the blocking and resuming of the first DEL command.
  fb2::Done parked, release;

 private:
  bool armed_ = true;
  bool park_pending_ = false;
  vector<string> cmds_;
};

}  // namespace

// NotifyPending's readiness checks may expire the watched keys. Expiry used to suspend in the
// journal throttle in the middle of the iteration over the watch tables, and fibers that ran
// meanwhile could erase the queues and the table being iterated (#8553). Here the blocked readers
// finish while the first expiry is parked: had the iteration been suspended, they would time out
// and free their watch queues under it. Now the checks run with journal flushing disabled: both
// expiries are journaled and both readers are woken before the first throttle, and the keyspace
// events are sent after the iteration.
TEST_F(DflyEngineTest, NotifyPendingExpiresWithoutSuspending) {
  string key2;
  for (unsigned i = 0; key2.empty(); ++i) {
    string candidate = StrCat("s", i);
    if (candidate != kKeySid0 && Shard(candidate, shard_set->size()) == 0)
      key2 = candidate;
  }

  const string prev_notify =
      Run({"CONFIG", "GET", "notify_keyspace_events"}).GetVec()[1].GetString();
  Run({"CONFIG", "SET", "notify_keyspace_events", "Ex"});
  absl::Cleanup restore_notify = [&] {
    Run({"CONFIG", "SET", "notify_keyspace_events", prev_notify});
  };
  single_response_ = false;
  ASSERT_THAT(pp_->at(3)->Await([&] {
    return Run({"subscribe", "__keyevent@0__:expired"});
  }),
              ArrLen(3));
  single_response_ = true;

  for (string_view key : {string_view{kKeySid0}, string_view{key2}}) {
    Run({"xadd", key, "*", "f", "v"});
    Run({"xgroup", "create", key, "g", "$"});
    Run({"pexpire", key, "10"});
  }

  // Block a consumer group reader on each stream, with a timeout so that it can give up while the
  // expiry below is parked. The keys are locked by the blocked transactions, so the heartbeat will
  // not expire them.
  constexpr string_view kBlockMs = "5000";
  RespExpr resp1, resp2;
  auto reader1 = pp_->at(1)->LaunchFiber([&] {
    resp1 = Run("reader1",
                {"xreadgroup", "group", "g", "c", "block", kBlockMs, "streams", kKeySid0, ">"});
  });
  auto reader2 = pp_->at(2)->LaunchFiber([&] {
    resp2 =
        Run("reader2", {"xreadgroup", "group", "g", "c", "block", kBlockMs, "streams", key2, ">"});
  });
  // On an early failure, wait for the readers to time out instead of leaving them running.
  absl::Cleanup join_readers = [&] {
    reader1.JoinIfNeeded();
    reader2.JoinIfNeeded();
  };
  ASSERT_TRUE(
      WaitUntilCondition([&] { return IsConnBlocked("reader1") && IsConnBlocked("reader2"); }, 1s));

  ParkFirstDel consumer;
  const uint32_t consumer_id = StartJournalWithConsumer(&consumer, 0);
  absl::Cleanup unregister = [&] {
    pp_->at(0)->AwaitBrief([&] { journal::UnregisterConsumer(consumer_id); });
  };

  // Expire both streams and run the readiness checks, as the heartbeat does. The clock advances
  // on the shard thread right before, so the heartbeat cannot interleave.
  auto notify = pp_->at(0)->LaunchFiber([&] {
    AdvanceTime(20);
    auto* bc = namespaces->GetDefaultNamespace().GetBlockingController(0);
    bc->Awaken(0, kKeySid0);
    bc->Awaken(0, key2);
    bc->NotifyPending();
  });
  if (!consumer.parked.WaitFor(5s)) {
    consumer.release.Notify();
    notify.Join();
    FAIL() << "the expiry never reached the journal";
  }

  // The first throttle came after both checks had expired their keys.
  EXPECT_THAT(pp_->at(0)->Await([&] { return consumer.cmds(); }), ElementsAre("DEL", "DEL"));

  // The readers finish while the expiry is still parked.
  reader1.Join();
  reader2.Join();

  consumer.release.Notify();
  notify.Join();

  // A blocked XREADGROUP wakes on a deleted stream and reports the missing group.
  EXPECT_THAT(resp1, ErrArg("NOGROUP"));
  EXPECT_THAT(resp2, ErrArg("NOGROUP"));

  pp_->AwaitFiberOnAll([](util::ProactorBase*) {});  // flush pending publishes
  ASSERT_EQ(2u, SubscriberMessagesLen("IO3"));
  vector<string> expired = {string(GetPublishedMessage("IO3", 0).message),
                            string(GetPublishedMessage("IO3", 1).message)};
  EXPECT_THAT(expired, UnorderedElementsAre(kKeySid0, key2));
}

namespace {

// Stands in for a snapshot that serializes one bucket, e.g. a big value between its chunks.
// IsAnyBucketBlocked() reports it for the whole slice; writes to the bucket wait like OnChange.
struct BlockedBucket : public DbSlice::ChangeConsumerInterface {
  void OnChange(DbIndex, const DbSlice::ChangeReq& req) override {
    for (auto it : req.buckets())
      WaitForBucketUnblocked(it.bucket_address());
  }

  bool IsAnyBucketBlocked() const override {
    return blocked;
  }

  void WaitForNoBucketBlocked() const override {
    released.Wait();
  }

  bool IsBucketBlocked(BucketIdentity b) const override {
    return blocked && b == bucket;
  }

  void WaitForBucketUnblocked(BucketIdentity b) const override {
    if (IsBucketBlocked(b)) {
      waiting.Notify();
      released.Wait();
    }
  }

  bool blocked = true;
  BucketIdentity bucket = 0;  // 0 stands for a bucket no key lives in
  mutable fb2::Done waiting, released;
};

BucketIdentity BucketOnShard0(string_view key) {
  return shard_set->Await(0, [key] {
    auto* pt = namespaces->GetDefaultNamespace().GetDbSlice(0).GetTables(0);
    return pt->Find(key).bucket_address();
  });
}

void RegisterOnShard0(BlockedBucket* consumer) {
  shard_set->pool()->at(0)->Await([consumer] {
    EngineShard* shard = EngineShard::tlocal();

    // RegisterOnChange requires the shard lock to be held (see #7153).
    shard->shard_lock()->Acquire(IntentLock::EXCLUSIVE);
    namespaces->GetDefaultNamespace().GetDbSlice(0).RegisterOnChange(consumer);
    shard->shard_lock()->Release(IntentLock::EXCLUSIVE);
  });
}

// Release before unregistering: UnregisterOnChange waits for the fibers waiting on the consumer.
void ReleaseOnShard0(BlockedBucket* consumer) {
  shard_set->pool()->at(0)->Await([consumer] {
    consumer->blocked = false;
    consumer->released.Notify();
  });
}

void UnregisterOnShard0(BlockedBucket* consumer) {
  shard_set->pool()->at(0)->Await(
      [consumer] { namespaces->GetDefaultNamespace().GetDbSlice(0).UnregisterOnChange(consumer); });
}

size_t DbSizeOnShard0() {
  return shard_set->Await(0,
                          [] { return namespaces->GetDefaultNamespace().GetDbSlice(0).DbSize(0); });
}

}  // namespace

// A bump must skip its slot if another bump moved a different key there.
TEST_F(DflyEngineTest, CacheBumpSkipsReusedSlotAfterWait) {
  pp_->at(0)->Await([&] {
    auto& ns = namespaces->GetDefaultNamespace();
    auto& db = ns.GetDbSlice(0);
    db.TEST_EnableCacheMode();
    DbContext cntx{.ns = &ns, .db_index = 0, .time_now_ms = GetCurrentTimeMs()};
    auto* table = db.GetTables(0);

    // Stop at the first regular bucket with three keys in slots 0, 1 and 2.
    string second, third;
    const size_t capacity = table->capacity();
    for (size_t i = 0; third.empty(); ++i) {
      ASSERT_LT(i, capacity);
      string key = StrCat("key:", i);
      PrimeValue value;
      value.SetString(key);
      auto res = db.AddNew(cntx, key, std::move(value), 0);
      ASSERT_TRUE(res.ok());
      const auto& it = res->it.GetInnerIt();
      if (it.bucket_id() < PrimeTable::kBucketNum && it.slot_id() == 2) {
        auto prev = table->GetIterator(it.segment_id(), it.bucket_id(), 1);
        ASSERT_TRUE(prev.IsOccupied());
        second = prev->first.ToString();
        third = key;
      }
    }

    BlockedBucket snapshot;
    snapshot.bucket = table->Find(second).bucket_address();
    RegisterOnShard0(&snapshot);
    absl::Cleanup unregister = [&] { UnregisterOnShard0(&snapshot); };

    auto bump = [&](string_view key) {
      // put the key in fetched items
      ASSERT_TRUE(db.FindReadOnly(cntx, key, OBJ_STRING).ok());
      db.OnCbFinishBlocking();
    };
    const auto bumps_before = db.GetStats().events.bumpups;

    // will be blocked waiting for snapshot bucket
    Fiber pending([&] { bump(second); });
    absl::Cleanup resume = [&] {
      ReleaseOnShard0(&snapshot);
      pending.Join();
    };
    ASSERT_TRUE(snapshot.waiting.WaitFor(5s));

    // bump third entry into second's slot while above bump of second is still blocked.
    snapshot.blocked = false;
    bump(third);
    ASSERT_EQ(table->Find(third).slot_id(), 1u);

    // unblock `bump(second)`, now it must not bump, as the key in that slot has changed.
    std::move(resume).Invoke();

    EXPECT_EQ(table->Find(third).slot_id(), 1u);
    EXPECT_EQ(table->Find(second).slot_id(), 2u);
    // only the latter bump succeeded. the former was skipped due to key mismatch.
    EXPECT_EQ(db.GetStats().events.bumpups, bumps_before + 1);
  });
}

// A bucket blocked by a snapshot does not stop active expiry of keys in other buckets.
TEST_F(DflyEngineTest, HeartbeatExpiresWhileOtherBucketBlocked) {
  Run({"set", kKeySid0, "v", "PX", "10"});
  BlockedBucket snapshot;
  RegisterOnShard0(&snapshot);
  absl::Cleanup cleanup = [&] {
    ReleaseOnShard0(&snapshot);
    UnregisterOnShard0(&snapshot);
  };
  AdvanceTime(20);

  EXPECT_TRUE(WaitUntilCondition([] { return DbSizeOnShard0() == 0; }, 1s));
}

// Active expiry skips a key whose bucket is blocked and expires it once the bucket is released.
TEST_F(DflyEngineTest, HeartbeatDefersExpiryInBlockedBucket) {
  Run({"set", kKeySid0, "v", "PX", "10"});
  BlockedBucket snapshot;
  snapshot.bucket = BucketOnShard0(kKeySid0);
  RegisterOnShard0(&snapshot);
  absl::Cleanup unregister = [&] { UnregisterOnShard0(&snapshot); };
  AdvanceTime(20);

  ThisFiber::SleepFor(100ms);  // ~10 heartbeats at the default hz=100
  EXPECT_EQ(DbSizeOnShard0(), 1u);

  ReleaseOnShard0(&snapshot);
  EXPECT_TRUE(WaitUntilCondition([] { return DbSizeOnShard0() == 0; }, 1s));
}

// Expiry appends DEL to the journal and deletes the key, and the journal append can suspend
// (journal throttling). For a lookup outside a transaction callback, another command could expire
// and rewrite the key during such a wait, and the resumed expiry would delete the new value while
// the journal ends with the SET. TryExpire journals and deletes atomically and throttles only
// after the deletion, so the key is already gone when the consumer parks, and the rewrite survives.
TEST_F(DflyEngineTest, ExpireKeepsKeyRewrittenDuringJournalWait) {
  Run({"set", kKeySid0, "BAR", "PX", "10"});

  ParkFirstDel consumer;
  const uint32_t consumer_id = StartJournalWithConsumer(&consumer, 0);
  absl::Cleanup unregister = [&] {
    pp_->at(0)->AwaitBrief([&] { journal::UnregisterConsumer(consumer_id); });
  };

  // An expiring lookup outside any transaction. The clock advances on the shard thread right
  // before it, so the heartbeat cannot expire the key first.
  auto lookup = pp_->at(0)->LaunchFiber([&] {
    AdvanceTime(20);
    auto& ns = namespaces->GetDefaultNamespace();
    DbContext cntx{&ns, 0, GetCurrentTimeMs()};
    EXPECT_FALSE(ns.GetDbSlice(0).FindReadOnly(cntx, kKeySid0, OBJ_STRING).ok());
  });
  if (!consumer.parked.WaitFor(5s)) {
    consumer.release.Notify();  // In case the lookup parks right after the timeout.
    lookup.Join();
    FAIL() << "the expiry never reached the journal";
  }

  // The expiry is parked in the throttle, after the deletion. The key is rewritten meanwhile.
  EXPECT_THAT(Run({"get", kKeySid0}), ArgType(RespExpr::NIL));
  EXPECT_EQ(Run({"set", kKeySid0, "1"}), "OK");

  consumer.release.Notify();
  lookup.Join();

  vector<string> cmds = pp_->at(0)->Await([&] { return consumer.cmds(); });
  EXPECT_THAT(cmds, ElementsAre("DEL", "SET"));
  EXPECT_EQ(Run({"get", kKeySid0}), "1");
}

// An expired key whose bucket is mid-serialization is hidden from reads without journaling or
// deleting it. A write waits for the bucket and journals the expiry before itself.
TEST_F(DflyEngineTest, ExpiryDefersInBlockedBucket) {
  Run({"set", kKeySid0, "BAR", "PX", "10"});

  ParkFirstDel journal_consumer;
  journal_consumer.release.Notify();  // Do not park.
  const uint32_t consumer_id = StartJournalWithConsumer(&journal_consumer, 0);

  BlockedBucket snapshot;
  snapshot.bucket = BucketOnShard0(kKeySid0);
  RegisterOnShard0(&snapshot);
  absl::Cleanup cleanup = [&] {
    ReleaseOnShard0(&snapshot);
    UnregisterOnShard0(&snapshot);
    pp_->at(0)->Await([&] { journal::UnregisterConsumer(consumer_id); });
  };
  AdvanceTime(20);

  auto journaled = [&] { return pp_->at(0)->Await([&] { return journal_consumer.cmds(); }); };

  EXPECT_THAT(Run({"get", kKeySid0}), ArgType(RespExpr::NIL));
  EXPECT_THAT(journaled(), ElementsAre());
  EXPECT_EQ(DbSizeOnShard0(), 1u);

  auto writer = pp_->at(1)->LaunchFiber([&] { EXPECT_EQ(Run({"set", kKeySid0, "1"}), "OK"); });
  if (!snapshot.waiting.WaitFor(5s)) {
    ReleaseOnShard0(&snapshot);
    writer.Join();
    FAIL() << "the write never waited for the blocked bucket";
  }
  EXPECT_THAT(journaled(), ElementsAre());

  ReleaseOnShard0(&snapshot);
  writer.Join();

  EXPECT_THAT(journaled(), ElementsAre("DEL", "SET"));
  EXPECT_EQ(Run({"get", kKeySid0}), "1");
}

// SCAN does not wait for blocked buckets: it hides an expired key in one without deleting it.
TEST_F(DflyEngineTest, ScanDoesNotWaitForBlockedBucket) {
  Run({"set", kKeySid0, "v", "PX", "10"});
  BlockedBucket snapshot;
  snapshot.bucket = BucketOnShard0(kKeySid0);
  RegisterOnShard0(&snapshot);
  absl::Cleanup cleanup = [&] {
    ReleaseOnShard0(&snapshot);
    UnregisterOnShard0(&snapshot);
  };
  AdvanceTime(20);

  util::fb2::Done scanned;
  auto scan = pp_->at(1)->LaunchFiber([&] {
    auto resp = Run({"scan", "0", "count", "100"});
    ASSERT_THAT(resp, ArrLen(2));
    EXPECT_THAT(resp.GetVec()[1], ArrLen(0));
    scanned.Notify();
  });
  bool done = scanned.WaitFor(5s);
  if (!done)
    ReleaseOnShard0(&snapshot);
  scan.Join();
  EXPECT_TRUE(done) << "SCAN waited for the blocked bucket";
  EXPECT_EQ(DbSizeOnShard0(), 1u);
}

// A reader woken by a stream expired in a blocked bucket must not see it at its pre-block time.
TEST_F(DflyEngineTest, XReadGroupWakesOnExpiryInBlockedBucket) {
  Run({"xgroup", "create", kKeySid0, "g", "$", "mkstream"});
  Run({"pexpire", kKeySid0, "10"});

  RespExpr resp;
  auto reader = pp_->at(1)->LaunchFiber([&] {
    resp =
        Run("reader", {"xreadgroup", "group", "g", "c", "block", "5000", "streams", kKeySid0, ">"});
  });
  absl::Cleanup join_reader = [&] { reader.JoinIfNeeded(); };
  ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("reader"); }, 1s));

  BlockedBucket snapshot;
  snapshot.bucket = BucketOnShard0(kKeySid0);
  RegisterOnShard0(&snapshot);
  absl::Cleanup cleanup = [&] {
    ReleaseOnShard0(&snapshot);
    UnregisterOnShard0(&snapshot);
  };

  // The readiness check hides the expired stream without deleting it, and wakes the reader.
  pp_->at(0)->Await([&] {
    AdvanceTime(20);
    auto* bc = namespaces->GetDefaultNamespace().GetBlockingController(0);
    bc->Awaken(0, kKeySid0);
    bc->NotifyPending();
  });
  reader.Join();

  EXPECT_THAT(resp, ErrArg("NOGROUP"));
  EXPECT_EQ(DbSizeOnShard0(), 1u);
}

// AddListener picks the accept-loop proactor via the pool's shared round-robin, so listener
// construction (see MakeListener in dfly_main.cc) must not call GetNextProactor() in between —
// that would stack several accept loops on one proactor.
TEST_F(DflyEngineTest, ListenerAcceptLoopDistribution) {
  util::AcceptServer acceptor{pp_.get(), /*break_on_int=*/false};
  const size_t kListeners = 3;
  ASSERT_LE(kListeners, pp_->size());

  std::vector<facade::Listener*> listeners;
  for (size_t i = 0; i < kListeners; ++i) {
    facade::Listener* listener = nullptr;
    // Construct on a fixed proactor, mirroring MakeListener.
    pp_->at(0)->Await(
        [&] { listener = new facade::Listener(facade::Protocol::REDIS, service_.get()); });
    ASSERT_FALSE(acceptor.AddListener("localhost", 0, listener));  // Takes ownership.
    listeners.push_back(listener);
  }

  absl::flat_hash_set<util::ProactorBase*> accept_proactors;
  for (facade::Listener* listener : listeners)
    accept_proactors.insert(listener->socket()->proactor());
  EXPECT_EQ(kListeners, accept_proactors.size());
}

TEST_F(DflyEngineTest, TypeForFamilyMatchesRegisteredCommands) {
  constexpr int kNoTrackedType = -1;
  const auto* registry = service_->mutable_registry();

  auto expect_type = [registry](string_view cmd, int type) {
    const auto* cid = registry->Find(cmd);
    ASSERT_NE(cid, nullptr);
    ASSERT_TRUE(cid->HasFamily());
    EXPECT_EQ(TypeForFamily(cid->GetFamily()), type);
  };

  expect_type("QUIT", kNoTrackedType);
  expect_type("INFO", kNoTrackedType);
  expect_type("DEL", kNoTrackedType);
  expect_type("LPUSH", OBJ_LIST);
  expect_type("SET", OBJ_STRING);

#ifdef WITH_COLLECTION_CMDS
  expect_type("SADD", OBJ_SET);
  expect_type("HSET", OBJ_HASH);
  expect_type("ZADD", OBJ_ZSET);
  expect_type("XADD", OBJ_STREAM);
#endif

#ifdef WITH_EXTENSION_CMDS
  expect_type("GEOADD", OBJ_ZSET);
  expect_type("SETBIT", OBJ_STRING);
  expect_type("PFADD", OBJ_STRING);
  expect_type("BF.ADD", OBJ_SBF);
  expect_type("CMS.INITBYDIM", OBJ_CMS);
  expect_type("TOPK.RESERVE", OBJ_TOPK);
  expect_type("CF.RESERVE", OBJ_CUCKOOFILTER);
  expect_type("JSON.SET", OBJ_JSON);
#endif

#ifdef WITH_SEARCH
  expect_type("FT.CREATE", kNoTrackedType);
#endif

  expect_type("CLUSTER", kNoTrackedType);
  expect_type("ACL", kNoTrackedType);
}

class DflyCommandAliasTest : public DflyEngineTest {
 protected:
  DflyCommandAliasTest() {
    SetFlag(&FLAGS_command_alias,
            {"___set=set", "___ping=ping", "___hello=hello", "evalauth=auth", "___msetex=msetex"});
    SetFlag(&FLAGS_latency_tracking, true);
  }

  absl::FlagSaver saver_;
};

// An alias of MSETEX must accept trailing options, like MSETEX itself.
TEST_F(DflyCommandAliasTest, MSetExAlias) {
  EXPECT_THAT(Run({"___msetex", "1", "k", "v", "EX", "10"}), IntArg(1));
  EXPECT_EQ(Run({"GET", "k"}), "v");
  EXPECT_THAT(Run({"TTL", "k"}), IntArg(10));
}

TEST_F(DflyCommandAliasTest, Aliasing) {
  EXPECT_EQ(Run({"SET", "foo", "bar"}), "OK");
  EXPECT_EQ(Run({"___SET", "a", "b"}), "OK");
  EXPECT_EQ(Run({"GET", "foo"}), "bar");
  EXPECT_EQ(Run({"GET", "a"}), "b");
  EXPECT_EQ(Run({"___ping"}), "PONG");

  Metrics metrics = GetMetrics();
  auto stats = service_->mutable_registry()->NamedCallStats(metrics.cmd_call_stats);

  EXPECT_THAT(stats, Contains(Pair("___set", Key(1))));
  EXPECT_THAT(stats, Contains(Pair("set", Key(1))));
  EXPECT_THAT(stats, Contains(Pair("___ping", Key(1))));
  EXPECT_THAT(stats, Contains(Pair("get", Key(2))));

  // test stats within multi-exec
  EXPECT_EQ(Run({"multi"}), "OK");
  EXPECT_EQ(Run({"___set", "a", "x"}), "QUEUED");
  EXPECT_THAT(Run({"exec"}), RespElementsAre("OK"));

  metrics = GetMetrics();
  stats = service_->mutable_registry()->NamedCallStats(metrics.cmd_call_stats);
  EXPECT_THAT(stats, Contains(Pair("___set", Key(2))));
  EXPECT_THAT(stats, Contains(Pair("set", Key(1))));
  EXPECT_THAT(stats, Contains(Pair("multi", Key(1))));
  EXPECT_THAT(stats, Contains(Pair("exec", Key(1))));
}

TEST_F(DflyCommandAliasTest, AliasesShareHistogramPtr) {
  EXPECT_EQ(Run({"SET", "foo", "bar"}), "OK");
  EXPECT_EQ(Run({"___SET", "a", "b"}), "OK");
  EXPECT_EQ(Run({"___ping"}), "PONG");

  const auto command_histograms = GetMetrics().cmd_latency_map;
  for (const auto& key : {"set", "___set", "___ping", "ping"}) {
    EXPECT_TRUE(command_histograms.contains(key));
  }

  EXPECT_EQ(command_histograms.at("set"), command_histograms.at("___set"));
  EXPECT_EQ(command_histograms.at("ping"), command_histograms.at("___ping"));
}

#ifdef USE_ABSL_LOG
TEST_F(DflyCommandAliasTest, AliasHidesSecretArgs) {
  EXPECT_EQ(Run({"monitor"}), "OK");
  FailedCmdSink sink;
  Run("cl", {"___hello", "3", "auth", "u", "secret"});
  Run("cl", {"evalauth", "u", "secret"});

  auto monitor = pp_->at(0)->Await([&] { return GetConnection("IO0")->monitor_messages; });
  EXPECT_THAT(monitor,
              ElementsAre(testing::EndsWith(R"("3")"), testing::EndsWith(R"("EVALAUTH")")));
  EXPECT_THAT(sink.Lines(), Contains(HasSubstr(" EVALAUTH failed with reason")));
  EXPECT_THAT(sink.Lines(), testing::Each(testing::Not(HasSubstr("secret"))));
}
#endif

static void BM_FindExtended(benchmark::State& state) {
  CommandRegistry registry;

  registry.StartFamily();
  registry << CommandId{"SET", CO::JOURNALED | CO::DENYOOM, -3, 1, 1}
           << CommandId{"GET", CO::READONLY | CO::FAST, 2, 1, 1}
           << CommandId{"DEL", CO::JOURNALED, -2, 1, -1}
           << CommandId{"MGET", CO::READONLY | CO::FAST, -2, 1, -1}
           << CommandId{"MSET", CO::JOURNALED | CO::DENYOOM, -3, 1, -1}
           << CommandId{"PING", CO::FAST, -1, 0, 0}
           << CommandId{"EXPIRE", CO::JOURNALED | CO::FAST, 3, 1, 1}
           << CommandId{"TTL", CO::READONLY | CO::FAST, 2, 1, 1}
           << CommandId{"LPUSH", CO::JOURNALED | CO::DENYOOM, -3, 1, 1}
           << CommandId{"SADD", CO::JOURNALED | CO::DENYOOM, -3, 1, 1}
           << CommandId{"ZADD", CO::JOURNALED | CO::DENYOOM, -4, 1, 1}
           << CommandId{"HSET", CO::JOURNALED | CO::DENYOOM, -4, 1, 1}
           << CommandId{"SUBSCRIBE", CO::LOADING, -2, 0, 0}
           << CommandId{"PUBLISH", CO::LOADING, 3, 0, 0}
           << CommandId{"EVAL", CO::NOSCRIPT, -3, 0, 0}
           << CommandId{"XADD", CO::JOURNALED | CO::DENYOOM, -5, 1, 1};

  registry.Init(1);

  const string_view kCommands[] = {"set", "get", "del", "ping", "hset", "zadd", "mget", "eval"};
  constexpr size_t kNumCommands = sizeof(kCommands) / sizeof(kCommands[0]);

  size_t i = 0;
  while (state.KeepRunning()) {
    string_view cmd = kCommands[i++ % kNumCommands];
    facade::ParsedArgs args(CmdArgList{&cmd, 1});
    auto [cid, tail] = registry.FindExtended(args);
    benchmark::DoNotOptimize(cid);
  }
}
BENCHMARK(BM_FindExtended);

}  // namespace dfly
