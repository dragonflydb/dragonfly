// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include <absl/flags/reflection.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <gmock/gmock.h>

#include "base/flags.h"
#include "base/gtest.h"
#include "base/logging.h"
#include "core/interpreter.h"
#include "facade/facade_test.h"
#include "facade/reply_builder.h"
#include "facade/resp_expr.h"
#include "server/conn_context.h"
#include "server/main_service.h"
#include "server/test_utils.h"
#include "server/transaction.h"

ABSL_DECLARE_FLAG(uint32_t, num_shards);
ABSL_DECLARE_FLAG(uint32_t, interpreter_per_thread);
ABSL_DECLARE_FLAG(bool, multi_exec_squash);
ABSL_DECLARE_FLAG(bool, lua_auto_async);
ABSL_DECLARE_FLAG(bool, lua_allow_undeclared_auto_correct);
ABSL_DECLARE_FLAG(std::string, default_lua_flags);
ABSL_DECLARE_FLAG(std::vector<std::string>, lua_force_atomicity_shas);

namespace dfly {

using namespace std;
using namespace util;
using absl::StrCat;
using ::io::Result;
using testing::_;
using testing::ElementsAre;
using testing::HasSubstr;

namespace {

constexpr unsigned kPoolThreadCount = 4;

const char kKey1[] = "x";
const char kKey2[] = "b";
const char kKey3[] = "c";
const char kKey4[] = "y";

const char kKeySid0[] = "x";
const char kKeySid1[] = "c";
const char kKeySid2[] = "b";

}  // namespace

// This test is responsible for server and main service
// (connection, transaction etc) families.
class MultiTest : public BaseFamilyTest {
 protected:
  MultiTest() : BaseFamilyTest() {
    num_threads_ = kPoolThreadCount;
  }

  void SetUp() override {
    BaseFamilyTest::SetUp();

    // RESET checks the default user's password, so the registry needs the nopass default user.
    TestInitAclFam();
  }
};

class ScriptJournalTest : public MultiTest, public testing::WithParamInterface<string_view> {
 protected:
  ScriptJournalTest() {
    absl::SetFlag(&FLAGS_interpreter_per_thread, 1);
  }

  absl::FlagSaver saver_;
};

class SingleShardMultiTest : public BaseFamilyTest {
 protected:
  SingleShardMultiTest() : BaseFamilyTest() {
    num_threads_ = 5;
    absl::SetFlag(&FLAGS_num_shards, 1);
  }

  absl::FlagSaver saver_;
};

struct MultiTxTest : public MultiTest {};

// Check constants are valid.
TEST_F(MultiTest, VerifyConstants) {
  Run({"mget", kKeySid0, kKeySid1, kKeySid2});
  ASSERT_EQ(3, GetDebugInfo().shards_count);
}

TEST_F(MultiTest, MultiAndFlush) {
  RespExpr resp = Run({"multi"});
  ASSERT_EQ(resp, "OK");

  resp = Run({"get", kKey1});
  ASSERT_EQ(resp, "QUEUED");

  EXPECT_THAT(Run({"FLUSHALL"}), ErrArg("not allowed inside a transaction"));
}

TEST_F(MultiTest, MultiWithError) {
  EXPECT_THAT(Run({"exec"}), ErrArg("EXEC without MULTI"));
  EXPECT_THAT(Run({"multi"}), "OK");
  EXPECT_THAT(Run({"set", "x", "y"}), "QUEUED");
  EXPECT_THAT(Run({"set", "x"}), ErrArg("wrong number of arguments for 'set' command"));
  EXPECT_THAT(Run({"exec"}), ErrArg("EXECABORT Transaction discarded because of previous errors"));

  EXPECT_THAT(Run({"multi"}), "OK");
  EXPECT_THAT(Run({"set", "z", "y"}), "QUEUED");
  EXPECT_THAT(Run({"exec"}), RespElementsAre("OK"));

  EXPECT_THAT(Run({"get", "x"}), ArgType(RespExpr::NIL));
  EXPECT_THAT(Run({"get", "z"}), "y");
}

TEST_F(MultiTest, MultiWithUnknownCommand) {
  EXPECT_THAT(Run({"multi"}), "OK");
  EXPECT_THAT(Run({"nosuchcmd"}), ErrArg("unknown command"));
  EXPECT_THAT(Run({"set", "x", "y"}), "QUEUED");
  EXPECT_THAT(Run({"exec"}), ErrArg("EXECABORT Transaction discarded because of previous errors"));
  EXPECT_THAT(Run({"get", "x"}), ArgType(RespExpr::NIL));
}

// Commands after a queue-time error are still queued, never executed outside the transaction.
TEST_F(MultiTest, MultiQueueErrorStillQueues) {
  EXPECT_THAT(Run({"multi"}), "OK");
  EXPECT_THAT(Run({"set", "x", "y"}), "QUEUED");
  EXPECT_THAT(Run({"set", "x"}), ErrArg("wrong number of arguments"));
  EXPECT_THAT(Run({"set", "w", "v"}), "QUEUED");
  EXPECT_THAT(Run({"exec"}), ErrArg("EXECABORT Transaction discarded because of previous errors"));
  EXPECT_THAT(Run({"get", "x"}), ArgType(RespExpr::NIL));
  EXPECT_THAT(Run({"get", "w"}), ArgType(RespExpr::NIL));
}

TEST_F(MultiTest, MultiQueueErrorDiscard) {
  EXPECT_THAT(Run({"multi"}), "OK");
  EXPECT_THAT(Run({"nosuchcmd"}), ErrArg("unknown command"));
  EXPECT_THAT(Run({"multi"}), ErrArg("MULTI calls can not be nested"));
  EXPECT_THAT(Run({"discard"}), "OK");
  EXPECT_THAT(Run({"exec"}), ErrArg("EXEC without MULTI"));
  EXPECT_THAT(Run({"set", "after", "1"}), "OK");
}

TEST_F(MultiTest, RejectedExecDiscards) {
  EXPECT_THAT(Run({"multi"}), "OK");
  EXPECT_THAT(Run({"set", "x", "1"}), "QUEUED");
  EXPECT_THAT(Run({"exec", "blahblah"}), ErrArg("EXECABORT"));
  EXPECT_THAT(Run({"exec"}), ErrArg("EXEC without MULTI"));
  EXPECT_THAT(Run({"multi"}), "OK");
  EXPECT_THAT(Run({"set", "x", "2"}), "QUEUED");
  EXPECT_THAT(Run({"exec"}), RespArray(ElementsAre("OK")));
  EXPECT_EQ(Run({"get", "x"}), "2");
}

TEST_F(MultiTest, Multi) {
  RespExpr resp = Run({"multi"});
  ASSERT_EQ(resp, "OK");

  resp = Run({"get", kKey1});
  ASSERT_EQ(resp, "QUEUED");

  resp = Run({"get", kKey4});
  ASSERT_EQ(resp, "QUEUED");

  resp = Run({"exec"});
  ASSERT_THAT(resp, ArrLen(2));
  ASSERT_THAT(resp.GetVec(), ElementsAre(ArgType(RespExpr::NIL), ArgType(RespExpr::NIL)));

  atomic_bool tx_empty = true;
  shard_set->RunBriefInParallel([&](EngineShard* shard) {
    if (!shard->txq()->Empty())
      tx_empty.store(false);
  });
  EXPECT_TRUE(tx_empty);

  resp = Run({"get", kKey4});
  ASSERT_THAT(resp, ArgType(RespExpr::NIL));

  ASSERT_FALSE(IsLocked(0, kKey1));
  ASSERT_FALSE(IsLocked(0, kKey4));
  ASSERT_FALSE(service_->IsShardSetLocked());
}

TEST_F(MultiTxTest, MultiUnlock) {
  auto* exec_cid = service_->FindCmd("EXEC");
  boost::intrusive_ptr<Transaction> tx(new Transaction{exec_cid});

  auto* ns = &namespaces->GetDefaultNamespace();
  string_view keys[4] = {kKey1, kKey2, kKey3, kKey4};

  pp_->at(0)->Await([&] { tx->StartMultiLockedAhead(ns, 0, CmdArgList{keys}, std::size(keys)); });

  for (auto key : keys)
    EXPECT_TRUE(IsLocked(0, key));

  pp_->at(0)->Await([&] { tx->UnlockMulti(true); });

  for (auto key : keys)
    EXPECT_FALSE(IsLocked(0, key));
}

// Test that CancelScheduledTx successfully cancels a multi-shard transaction
// that has been scheduled and armed but not yet executed on any shard.
TEST_F(MultiTxTest, CancelScheduledTx) {
  // Set initial values on keys spanning multiple shards.
  Run({"mset", kKeySid0, "v0", kKeySid1, "v1", kKeySid2, "v2"});

  // Suspend all shards with a global transaction. This prevents any other transaction
  // from executing, ensuring the MSET stays armed but unexecuted.
  TransactionSuspension suspension;
  pp_->at(0)->Await([&] { suspension.Start(); });

  // Launch MSET on a fiber. It will schedule and arm but block in run_barrier_.Wait()
  // because the global suspension transaction holds all shards.
  auto mset_fb = pp_->at(0)->LaunchFiber([&] {
    Run("mset_client", {"MSET", kKeySid0, "new0", kKeySid1, "new1", kKeySid2, "new2"});
  });

  // Wait for the MSET transaction to be scheduled.
  Transaction* mset_tx = nullptr;
  ExpectConditionWithinTimeout([&] {
    bool ready = false;
    pp_->at(0)->Await([&] {
      mset_tx = GetTransaction("mset_client");
      ready = mset_tx != nullptr && mset_tx->IsScheduled();
    });
    return ready;
  });

  // Cancel the MSET transaction from proactor 0.
  bool cancelled = false;
  pp_->at(0)->Await([&] { cancelled = mset_tx->CancelScheduledTx(); });
  EXPECT_TRUE(cancelled);

  // Release the suspension so everything can proceed.
  pp_->at(0)->Await([&] { suspension.Terminate(); });

  mset_fb.Join();

  // Verify the MSET's values did NOT take effect.
  EXPECT_EQ(Run({"get", kKeySid0}), "v0");
  EXPECT_EQ(Run({"get", kKeySid1}), "v1");
  EXPECT_EQ(Run({"get", kKeySid2}), "v2");

  // Verify no locks are held.
  EXPECT_FALSE(IsLocked(0, kKeySid0));
  EXPECT_FALSE(IsLocked(0, kKeySid1));
  EXPECT_FALSE(IsLocked(0, kKeySid2));

  // Verify tx queues are empty.
  atomic_bool tx_empty{true};
  shard_set->RunBriefInParallel([&](EngineShard* shard) {
    if (!shard->txq()->Empty())
      tx_empty.store(false);
  });
  EXPECT_TRUE(tx_empty);
}

TEST_F(MultiTest, MultiGlobalCommands) {
  ASSERT_THAT(Run({"set", "key", "val"}), "OK");

  ASSERT_THAT(Run({"multi"}), "OK");
  ASSERT_THAT(Run({"move", "key", "2"}), "QUEUED");
  ASSERT_THAT(Run({"save"}), "QUEUED");

  RespExpr resp = Run({"exec"});
  ASSERT_THAT(resp, ArrLen(2));

  ASSERT_THAT(Run({"get", "key"}), ArgType(RespExpr::NIL));

  ASSERT_THAT(Run({"select", "2"}), "OK");
  ASSERT_THAT(Run({"get", "key"}), "val");

  ASSERT_FALSE(IsLocked(0, "key"));
  ASSERT_FALSE(IsLocked(2, "key"));
}

TEST_F(MultiTest, HitMissStats) {
  RespExpr resp = Run({"set", "Key1", "VAL"});
  ASSERT_EQ(resp, "OK");

  resp = Run({"get", "Key1"});
  ASSERT_EQ(resp, "VAL");

  resp = Run({"get", "Key2"});
  ASSERT_THAT(resp, ArgType(RespExpr::NIL));

  auto metrics = GetMetrics();
  EXPECT_THAT(metrics.events.hits, 1);
  EXPECT_THAT(metrics.events.misses, 1);
}

TEST_F(MultiTest, PerDbHitMissStats) {
  Run({"SELECT", "0"});
  ASSERT_EQ(Run({"SET", "key1", "val1"}), "OK");
  ASSERT_EQ(Run({"GET", "key1"}), "val1");
  ASSERT_THAT(Run({"GET", "nonexistent1"}), ArgType(RespExpr::NIL));

  Run({"SELECT", "1"});
  ASSERT_EQ(Run({"SET", "key2", "val2"}), "OK");
  ASSERT_EQ(Run({"GET", "key2"}), "val2");
  ASSERT_THAT(Run({"GET", "nonexistent2"}), ArgType(RespExpr::NIL));

  auto metrics = GetMetrics();

  EXPECT_GE(metrics.db_stats.size(), 2u);
  EXPECT_EQ(metrics.db_stats[0].events.hits, 1u);
  EXPECT_EQ(metrics.db_stats[0].events.misses, 1u);
  EXPECT_EQ(metrics.db_stats[1].events.hits, 1u);
  EXPECT_EQ(metrics.db_stats[1].events.misses, 1u);

  EXPECT_EQ(metrics.events.hits, 2u);
  EXPECT_EQ(metrics.events.misses, 2u);
}

TEST_F(MultiTest, PerDbHitMissStatsReset) {
  Run({"SELECT", "0"});
  Run({"SET", "key1", "val1"});
  Run({"GET", "key1"});
  Run({"GET", "key2"});

  auto before = GetMetrics();
  ASSERT_GT(before.db_stats[0].events.hits, 0u);
  ASSERT_GT(before.db_stats[0].events.misses, 0u);

  EXPECT_EQ("OK", Run({"CONFIG", "RESETSTAT"}));

  auto after = GetMetrics();
  EXPECT_EQ(after.db_stats[0].events.hits, 0u);
  EXPECT_EQ(after.db_stats[0].events.misses, 0u);
}

TEST_F(MultiTest, PerDbHitMissInfoOutput) {
  Run({"SELECT", "0"});
  Run({"SET", "testkey", "testval"});
  Run({"GET", "testkey"});
  Run({"GET", "missing"});

  auto info_resp = Run({"INFO", "keyspace"});
  ASSERT_TRUE(info_resp.type == RespExpr::STRING);
  string info_str = info_resp.GetString();
  EXPECT_THAT(info_str, HasSubstr("hits=1"));
  EXPECT_THAT(info_str, HasSubstr("misses=1"));
  EXPECT_THAT(info_str, HasSubstr("hit_ratio=50.00"));
}

TEST_F(MultiTest, MultiEmpty) {
  RespExpr resp = Run({"multi"});
  ASSERT_EQ(resp, "OK");
  resp = Run({"exec"});
  EXPECT_THAT(resp, ArrLen(0));
  EXPECT_FALSE(service_->IsShardSetLocked());

  Run({"multi"});
  ASSERT_EQ(Run({"ping", "foo"}), "QUEUED");
  resp = Run({"exec"});
  EXPECT_THAT(resp, RespElementsAre("foo"));

  Run({"multi"});
  Run({"set", "a", ""});
  resp = Run({"exec"});
  EXPECT_THAT(resp, RespElementsAre("OK"));

  resp = Run({"get", "a"});
  EXPECT_EQ(resp, "");
}

TEST_F(MultiTest, MultiSeq) {
  RespExpr resp = Run({"multi"});
  ASSERT_EQ(resp, "OK");

  resp = Run({"set", kKey1, absl::StrCat(1)});
  ASSERT_EQ(resp, "QUEUED");
  resp = Run({"get", kKey1});
  ASSERT_EQ(resp, "QUEUED");
  resp = Run({"mget", kKey1, kKey4});
  ASSERT_EQ(resp, "QUEUED");
  resp = Run({"exec"});

  ASSERT_FALSE(IsLocked(0, kKey1));
  ASSERT_FALSE(IsLocked(0, kKey4));
  ASSERT_FALSE(service_->IsShardSetLocked());

  ASSERT_THAT(resp, ArrLen(3));
  const auto& arr = resp.GetVec();
  EXPECT_THAT(arr, ElementsAre("OK", "1", ArrLen(2)));

  ASSERT_THAT(arr[2].GetVec(), ElementsAre("1", ArgType(RespExpr::NIL)));
}

// SELECT applies to the commands after it, whether they are squashed or not.
TEST_F(MultiTest, MultiSelect) {
  absl::FlagSaver fs;
  for (bool squash : {false, true}) {
    SCOPED_TRACE(squash);
    absl::SetFlag(&FLAGS_multi_exec_squash, squash);
    Run({"flushall"});

    Run({"multi"});
    Run({"set", "key", "zero"});
    Run({"select", "1"});
    Run({"get", "key"});
    Run({"set", "key", "one"});
    Run({"select", "1000000"});
    Run({"get", "key"});
    Run({"select", "2"});
    Run({"set", "key", "two"});
    EXPECT_THAT(Run({"exec"}),
                RespElementsAre("OK", "OK", ArgType(RespExpr::NIL), "OK",
                                ErrArg("DB index is out of range"), "one", "OK", "OK"));

    // The connection keeps the last database selected successfully.
    EXPECT_EQ(Run({"get", "key"}), "two");
    Run({"select", "0"});
    EXPECT_EQ(Run({"get", "key"}), "zero");

    // Concurrent transactions stay atomic across databases.
    auto worker = [this](string id) {
      for (unsigned i = 0; i < 50; ++i) {
        Run(id, {"multi"});
        Run(id, {"incr", kKeySid0});
        Run(id, {"select", "1"});
        Run(id, {"incr", kKeySid1});
        Run(id, {"select", "0"});
        auto resp = Run(id, {"exec"});
        ASSERT_THAT(
            resp, RespElementsAre(ArgType(RespExpr::INT64), "OK", ArgType(RespExpr::INT64), "OK"));
        EXPECT_EQ(resp.GetVec()[0].GetInt(), resp.GetVec()[2].GetInt());
      }
    };

    vector<Fiber> workers;
    for (unsigned i = 0; i < kPoolThreadCount; ++i)
      workers.push_back(pp_->at(i)->LaunchFiber([worker, i] { worker(StrCat("worker", i)); }));
    for (auto& fb : workers)
      fb.Join();
  }
  EXPECT_FALSE(service_->IsShardSetLocked());
}

TEST_F(MultiTest, MultiConsistent) {
  Run({"mset", kKey1, "base", kKey4, "base"});

  auto mset_fb = pp_->at(0)->LaunchFiber([&] {
    for (size_t i = 1; i < 10; ++i) {
      string base = StrCat(i * 900);
      RespExpr resp = Run({"mset", kKey1, base, kKey4, base});
      ASSERT_EQ(resp, "OK");
    }
  });

  auto fb = pp_->at(1)->LaunchFiber([&] {
    RespExpr resp = Run({"multi"});
    ASSERT_EQ(resp, "OK");
    ThisFiber::SleepFor(1ms);

    resp = Run({"get", kKey1});
    ASSERT_EQ(resp, "QUEUED");

    resp = Run({"get", kKey4});
    ASSERT_EQ(resp, "QUEUED");

    resp = Run({"mget", kKey4, kKey1});
    ASSERT_EQ(resp, "QUEUED");

    resp = Run({"exec"});
    ASSERT_THAT(resp, ArrLen(3));
    const RespVec& resp_arr = resp.GetVec();
    ASSERT_THAT(resp_arr, ElementsAre(ArgType(RespExpr::STRING), ArgType(RespExpr::STRING),
                                      ArgType(RespExpr::ARRAY)));
    ASSERT_EQ(resp_arr[0].GetBuf(), resp_arr[1].GetBuf());
    const RespVec& sub_arr = resp_arr[2].GetVec();
    EXPECT_THAT(sub_arr, ElementsAre(ArgType(RespExpr::STRING), ArgType(RespExpr::STRING)));
    EXPECT_EQ(sub_arr[0].GetBuf(), sub_arr[1].GetBuf());
    EXPECT_EQ(sub_arr[0].GetBuf(), resp_arr[0].GetBuf());
  });

  mset_fb.Join();
  fb.Join();

  ASSERT_FALSE(IsLocked(0, kKey1));
  ASSERT_FALSE(IsLocked(0, kKey4));
  ASSERT_FALSE(service_->IsShardSetLocked());
}

TEST_F(MultiTest, MultiConsistent2) {
  const int kKeyCount = 50;
  const int kRuns = 50;
  const int kJobs = 20;

  vector<string> all_keys(kKeyCount);
  for (size_t i = 0; i < kKeyCount; i++)
    all_keys[i] = absl::StrCat("key", i);

  auto cb = [&](string id) {
    for (size_t r = 0; r < kRuns; r++) {
      size_t num_keys = (rand() % 5) + 1;
      set<string_view> keys;
      for (size_t i = 0; i < num_keys; i++)
        keys.insert(all_keys[rand() % kKeyCount]);

      Run(id, {"MULTI"});
      for (auto key : keys)
        Run(id, {"INCR", key});
      for (auto key : keys)
        Run(id, {"DECR", key});
      auto resp = Run(id, {"EXEC"});

      ASSERT_EQ(resp.GetVec().size(), keys.size() * 2);
      for (size_t i = 0; i < keys.size(); i++) {
        EXPECT_EQ(resp.GetVec()[i].GetInt(), optional<int64_t>(1));
        EXPECT_EQ(resp.GetVec()[i + keys.size()].GetInt(), optional<int64_t>(0));
      }
    }
  };

  vector<Fiber> fbs(kJobs);
  for (size_t i = 0; i < kJobs; i++) {
    fbs[i] = pp_->at(i % pp_->size())->LaunchFiber([i, cb]() { cb(absl::StrCat("worker", i)); });
  }

  for (auto& fb : fbs)
    fb.Join();
}

TEST_F(MultiTest, MultiConsistent3) {
  GTEST_SKIP() << "Known consistency bug";

  absl::SetFlag(&FLAGS_multi_exec_squash, false);
  vector<Fiber> fbs;

  auto run_multi = [this](string_view client) {
    Run(client, {"multi"});
    Run(client, {"incr", kKeySid0});
    Run(client, {"incr", kKeySid1});
    Run(client, {"incr", kKeySid2});
    Run(client, {"exec"});
  };

  auto run_mget = [this](string_view client) {
    auto resp = Run(client, {"mget", kKeySid0, kKeySid1, kKeySid2});
    const auto& elems = resp.GetVec();
    EXPECT_EQ(elems[0].GetString(), elems[1].GetString());
    EXPECT_EQ(elems[1].GetString(), elems[2].GetString());
  };

  for (size_t i = 0; i < 10; i++) {
    auto fb = pp_->at(i % pp_->size())->LaunchFiber([i, run_mget, run_multi] {
      auto client = absl::StrCat("c", i);
      for (size_t j = 0; j < 1000; j++) {
        if (j % 2)
          run_mget(client);
        else
          run_multi(client);
        size_t sleep = 30 + j / 10 + 5 * i;
        ThisFiber::SleepFor(chrono::microseconds(sleep));
      }
    });
    fbs.emplace_back(std::move(fb));
  }

  for (auto& fb : fbs)
    fb.JoinIfNeeded();

  auto metrics = GetMetrics();
  EXPECT_GT(metrics.shard_stats.tx_optimistic_total, 100);
}

TEST_F(MultiTest, MultiRename) {
  RespExpr resp = Run({"mget", kKey1, kKey4});
  ASSERT_EQ(1, GetDebugInfo().shards_count);

  resp = Run({"multi"});
  ASSERT_EQ(resp, "OK");
  Run({"set", kKey1, "1"});

  resp = Run({"rename", kKey1, kKey4});
  ASSERT_EQ(resp, "QUEUED");
  resp = Run({"exec"});

  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec(), ElementsAre("OK", "OK"));

  // Now rename with keys spawning multiple shards.
  Run({"mget", kKey4, kKey2});
  ASSERT_EQ(2, GetDebugInfo().shards_count);

  Run({"multi"});
  resp = Run({"rename", kKey4, kKey2});
  ASSERT_EQ(resp, "QUEUED");
  resp = Run({"exec"});
  EXPECT_THAT(resp, RespElementsAre("OK"));

  EXPECT_FALSE(IsLocked(0, kKey1));
  EXPECT_FALSE(IsLocked(0, kKey2));
  EXPECT_FALSE(IsLocked(0, kKey4));
  EXPECT_FALSE(service_->IsShardSetLocked());
}

// Run multi without transactional commands
TEST_F(MultiTest, MultiWithoutTx) {
  Run({"multi"});
  Run({"ping"});
  auto resp = Run({"exec"});
  EXPECT_THAT(resp, RespElementsAre("PONG"));

  // EVAL without keys and default script flags should be non-transactional
  Run({"multi"});
  Run({"eval", "return 'OK1'", "0"});
  Run({"ping"});
  Run({"eval", "return 'OK2'", "0", "not-a-key"});
  Run({"ping"});
  Run({"eval", "return 'OK3'", "0", "not-a-key", "as-well"});
  Run({"ping"});
  resp = Run({"exec"});
  EXPECT_EQ(resp.GetVec()[2], "OK2");
  EXPECT_EQ(resp.GetVec()[4], "OK3");
}

TEST_F(MultiTest, MultiCommandsWithBonusKeys) {
  constexpr char kShard0Key1[] = "za";
  constexpr char kShard0Key2[] = "zb";
  constexpr char kShard0Key3[] = "ze";

  absl::FlagSaver fs;
  absl::SetFlag(&FLAGS_multi_exec_squash, true);

  EXPECT_EQ(Shard(kShard0Key1, shard_set->size()), Shard(kShard0Key2, shard_set->size()));
  EXPECT_EQ(Shard(kShard0Key2, shard_set->size()), Shard(kShard0Key3, shard_set->size()));

  // Check bonus keys are correctly processed with squashing
  Run({"multi"});
  Run({"zadd", kShard0Key1, "1", "a", "2", "b"});
  Run({"zadd", kShard0Key2, "2", "b", "3", "c"});
  Run({"zinterstore", kShard0Key3, "2", kShard0Key1, kShard0Key2});
  auto resp = Run({"exec"});
  EXPECT_THAT(resp.GetVec()[2], IntArg(1));
  EXPECT_THAT(Run({"zcard", kShard0Key3}), IntArg(1));

  // Check squashing correctly pre-validates commands
  Run({"multi"});
  Run({"zinterstore", kShard0Key3, "2", kShard0Key1, kShard0Key2, "z one extra"});
  resp = Run({"exec"});
  EXPECT_THAT(resp, RespElementsAre(ErrArg("syntax error")));

  // A script forces the non-squashed path, where a key extraction error must not stop the replies
  Run({"multi"});
  Run({"eval", "return 1", "0"});
  Run({"zinterstore", kShard0Key3, "5", kShard0Key1});
  Run({"ping"});
  EXPECT_THAT(Run({"exec"}), RespElementsAre(IntArg(1), ErrArg("syntax error"), "PONG"));
}

TEST_F(MultiTest, MultiHop) {
  Run({"set", kKey1, "1"});

  auto p1_fb = pp_->at(1)->LaunchFiber([&] {
    for (int i = 0; i < 100; ++i) {
      auto resp = Run({"rename", kKey1, kKey2});
      ASSERT_EQ(resp, "OK");
      EXPECT_EQ(2, GetDebugInfo("IO1").shards_count);

      resp = Run({"rename", kKey2, kKey1});
      ASSERT_EQ(resp, "OK");
    }
  });

  // mset should be executed either as ooo or via tx-queue because previous transactions
  // have been unblocked and executed as well. In other words, this mset should never block
  // on serializability constraints.
  auto p2_fb = pp_->at(2)->LaunchFiber([&] {
    for (int i = 0; i < 100; ++i) {
      Run({"mset", kKey3, "1", kKey4, "2"});
    }
  });

  p1_fb.Join();
  p2_fb.Join();
}

TEST_F(MultiTest, FlushDb) {
  Run({"mset", kKey1, "1", kKey4, "2"});
  auto resp = Run({"flushdb"});
  ASSERT_EQ(resp, "OK");

  auto fb0 = pp_->at(0)->LaunchFiber([&] {
    for (unsigned i = 0; i < 100; ++i) {
      Run({"flushdb"});
    }
  });

  pp_->at(1)->Await([&] {
    for (unsigned i = 0; i < 100; ++i) {
      Run({"mset", kKey1, "1", kKey4, "2"});
      int64_t ival = CheckedInt({"exists", kKey1, kKey4});
      ASSERT_TRUE(ival == 0 || ival == 2) << i << " " << ival;
    }
  });

  fb0.Join();

  ASSERT_FALSE(IsLocked(0, kKey1));
  ASSERT_FALSE(IsLocked(0, kKey4));
  ASSERT_FALSE(service_->IsShardSetLocked());
}

// Triggers a false possitive and therefore we turn it off
// There seem not to be a good solution to handle these false positives
// since sanitizers work well with u_context which is *very* slow
TEST_F(MultiTest, Eval) {
  if (auto config = absl::GetFlag(FLAGS_default_lua_flags); config != "") {
    GTEST_SKIP() << "Skipped Eval test because default_lua_flags is set";
    return;
  }
  absl::FlagSaver saver;
  absl::SetFlag(&FLAGS_lua_allow_undeclared_auto_correct, true);

  RespExpr resp;

  resp = Run({"incrby", "foo", "42"});
  EXPECT_THAT(resp, IntArg(42));

  // first time running the script will return error and will change the script flag to allow
  // undeclared
  resp = Run({"eval", "return redis.call('get', 'foo')", "0"});
  EXPECT_THAT(resp, ErrArg("undeclared"));

  // running the same script the second time will succeed
  resp = Run({"eval", "return redis.call('get', 'foo')", "0"});
  EXPECT_THAT(resp, "42");

  Run({"script", "flush"});  // Reset global flag due to lua_allow_undeclared_auto_correct effect

  resp = Run({"eval", "return redis.call('get', 'foo')", "1", "bar"});
  EXPECT_THAT(resp, ErrArg("undeclared"));
  ASSERT_FALSE(IsLocked(0, "foo"));

  Run({"script", "flush"});  // Reset global flag from autocorrect

  resp = Run({"eval", "return redis.call('get', 'foo')", "1", "foo"});
  EXPECT_THAT(resp, "42");
  ASSERT_FALSE(IsLocked(0, "foo"));

  resp = Run({"eval", "return redis.call('get', KEYS[1])", "1", "foo"});
  EXPECT_THAT(resp, "42");
  ASSERT_FALSE(IsLocked(0, "foo"));
  ASSERT_FALSE(service_->IsShardSetLocked());

  resp = Run({"eval", "return 77", "2", "foo", "zoo"});
  EXPECT_THAT(resp, IntArg(77));

  // a,b important here to spawn multiple shards.
  resp = Run({"eval", "return redis.call('exists', KEYS[2])", "2", "a", "b"});
  // EXPECT_EQ(2, GetDebugInfo().shards_count);
  EXPECT_THAT(resp, IntArg(0));

  resp = Run({"eval", "return redis.call('hmset', KEYS[1], 'f1', '2222')", "1", "hmap"});
  EXPECT_EQ(resp, "OK");

  resp = Run({"hvals", "hmap"});
  EXPECT_THAT(resp, RespElementsAre("2222"));

  Run({"sadd", "s1", "a", "b"});
  Run({"sadd", "s2", "a", "c"});
  resp = Run({"eval", "return redis.call('SUNION', KEYS[1], KEYS[2])", "2", "s1", "s2"});
  ASSERT_THAT(resp, ArrLen(3));
  const auto& arr = resp.GetVec();
  EXPECT_THAT(arr, ElementsAre("a", "b", "c"));

  Run({"zadd", "z1", "123", "a", "12345678912345", "b", "12.5", "c"});
  const char* kGetScore = "return redis.call('ZSCORE', KEYS[1], ARGV[1]) .. '-works'";

  resp = Run({"eval", kGetScore, "1", "z1", "a"});
  EXPECT_EQ(resp, "123-works");
  resp = Run({"eval", kGetScore, "1", "z1", "b"});
  EXPECT_EQ(resp, "12345678912345-works");
  resp = Run({"eval", kGetScore, "1", "z1", "c"});
  EXPECT_EQ(resp, "12.5-works");

  // Multiple calls in a Lua script
  EXPECT_EQ(Run({"eval",
                 R"(redis.call('set', 'foo', '42')
                    return redis.call('get', 'foo'))",
                 "1", "foo"}),
            "42");

  auto condition = [&]() { return IsLocked(0, "foo"); };
  auto fb = ExpectConditionWithSuspension(condition);
  EXPECT_EQ(Run({"eval",
                 R"(redis.call('set', 'foo', '42')
                    return redis.call('get', 'foo'))",
                 "1", "foo"}),
            "42");
  fb.Join();

  // Call multi-shard command scan from single shard mode
  resp = Run({"eval", "return redis.call('scan', '0'); ", "1", "key"});
  EXPECT_EQ(resp.GetVec()[0], "0");
  EXPECT_EQ(resp.GetVec()[1].type, RespExpr::Type::ARRAY);
}

TEST_F(MultiTest, Watch) {
  auto kExecFail = ArgType(RespExpr::NIL_ARRAY);
  auto kExecSuccess = ArgType(RespExpr::ARRAY);

  // Check watch doesn't run in multi.
  Run({"multi"});
  ASSERT_THAT(Run({"watch", "a"}), ErrArg("not allowed inside a transaction"));
  Run({"discard"});

  // Check watch on existing key.
  Run({"set", "a", "1"});
  EXPECT_EQ(Run({"watch", "a"}), "OK");
  Run({"set", "a", "2"});
  Run({"multi"});
  ASSERT_THAT(Run({"exec"}), kExecFail);

  // Check watch with nonempty exec body
  EXPECT_EQ(Run({"watch", "a"}), "OK");
  Run({"multi"});
  Run({"get", "a"});
  Run({"get", "b"});
  Run({"get", "c"});
  ASSERT_THAT(Run({"exec"}), kExecSuccess);

  // Check watch data cleared after EXEC.
  Run({"set", "a", "1"});
  Run({"multi"});
  ASSERT_THAT(Run({"exec"}), kExecSuccess);

  // Check watch on non-existent key.
  Run({"del", "b"});
  EXPECT_EQ(Run({"watch", "b"}), "OK");  // didn't exist yet
  Run({"set", "b", "1"});
  Run({"multi"});
  ASSERT_THAT(Run({"exec"}), kExecFail);

  // Check EXEC doesn't miss watched key expiration.
  Run({"watch", "a"});
  Run({"expire", "a", "1"});
  AdvanceTime(1000);
  Run({"multi"});
  Run({"get", "a"});
  ASSERT_THAT(Run({"exec"}), kExecFail);

  // A TTL set before WATCH that lapses untouched aborts EXEC via the expiry check.
  Run({"set", "a", "1", "ex", "1"});
  Run({"watch", "a"});
  AdvanceTime(1100);
  Run({"multi"});
  Run({"get", "a"});
  ASSERT_THAT(Run({"exec"}), kExecFail);

  // Check unwatch.
  Run({"watch", "a"});
  Run({"unwatch"});
  Run({"set", "a", "3"});
  Run({"multi"});
  ASSERT_THAT(Run({"exec"}), kExecSuccess);

  // Check double expire
  Run({"watch", "a", "b"});
  Run({"set", "a", "2"});
  Run({"set", "b", "2"});
  Run({"multi"});
  ASSERT_THAT(Run({"exec"}), kExecFail);

  // Check EXPIRE + new key.
  Run({"set", "a", "1"});
  Run({"del", "c"});
  Run({"watch", "c"});  // didn't exist yet
  Run({"watch", "a"});
  Run({"set", "c", "1"});
  Run({"expire", "a", "1"});  // a existed

  AdvanceTime(1000);

  Run({"multi"});
  ASSERT_THAT(Run({"exec"}), kExecFail);

  // Check FLUSHDB touches watched keys
  Run({"select", "1"});
  Run({"set", "a", "1"});
  Run({"watch", "a"});
  Run({"flushdb"});
  Run({"multi"});
  ASSERT_THAT(Run({"exec"}), kExecFail);

  // Check multi db watches are not supported.
  Run({"select", "1"});
  Run({"set", "a", "1"});
  Run({"watch", "a"});
  Run({"select", "0"});
  Run({"multi"});
  ASSERT_THAT(Run({"exec"}), ArgType(RespExpr::ERROR));

  // Check watch keys are isolated between databases.
  Run({"set", "a", "1"});
  Run({"watch", "a"});
  Run({"select", "1"});
  Run({"set", "a", "2"});  // changing a on db 1
  Run({"select", "0"});
  Run({"multi"});
  ASSERT_THAT(Run({"exec"}), kExecSuccess);

  // Check watch keys are validated in the database selected before EXEC.
  Run({"del", "a"});
  Run({"watch", "a"});
  Run({"multi"});
  Run({"select", "1"});
  Run({"get", "a"});
  ASSERT_THAT(Run({"exec"}), RespElementsAre("OK", "2"));
}

TEST_F(MultiTest, MultiOOO) {
  GTEST_SKIP() << "Command squashing breaks stats";

  auto fb0 = pp_->at(0)->LaunchFiber([&] {
    for (unsigned i = 0; i < 100; i++) {
      Run({"multi"});
      Run({"rpush", "a", "bar"});
      Run({"exec"});
    }
  });

  pp_->at(1)->Await([&] {
    for (unsigned i = 0; i < 100; ++i) {
      Run({"multi"});
      Run({"rpush", "b", "bar"});
      Run({"exec"});
    }
  });

  fb0.Join();
  auto metrics = GetMetrics();

  // OOO works in LOCK_AHEAD mode.
  EXPECT_EQ(200, metrics.shard_stats.tx_ooo_total);
}

// Lua scripts lock their keys ahead and thus can run out of order.
TEST_F(MultiTest, EvalOOO) {
  if (auto config = absl::GetFlag(FLAGS_default_lua_flags); config != "") {
    GTEST_SKIP() << "Skipped EvalOOO test because default_lua_flags is set";
    return;
  }

  // Assign to prevent asyc optimization.
  const char* kScript = "local r = redis.call('MGET', unpack(KEYS)); return 'OK'";

  // Check single call.
  {
    auto resp = Run({"eval", kScript, "3", kKey1, kKey2, kKey3});
    ASSERT_EQ(resp, "OK");
  }

  const int kTimes = 10;
  // Check scripts running on different shards don't block each other.
  {
    auto run = [this, kScript](auto key) {
      for (int i = 0; i < kTimes; i++)
        Run({"eval", kScript, "1", key});
    };

    auto f1 = pp_->at(0)->LaunchFiber([&]() { run(kKeySid0); });
    auto f2 = pp_->at(1)->LaunchFiber([&]() { run(kKeySid1); });

    f1.Join();
    f2.Join();
  }

  auto metrics = GetMetrics();
  auto sum = metrics.coordinator_stats.eval_io_coordination_cnt +
             metrics.coordinator_stats.eval_shardlocal_coordination_cnt;
  EXPECT_EQ(1 + 2 * kTimes, sum);
}

TEST_F(MultiTest, EvalLockingTest) {
  // create all four keys that are read/written
  Run({"MSET", "A", "0", "B", "0", "C", "0", "D", "0"});

  string_view SCRIPT = R"(
-- when the testing function asserted a condition, it communicates
-- with the script by adding keys and increasing dbsize
local function wait_for_latch(phase)
  local db_size = 0
  repeat
    redis.call('INFO') -- to preempt
    db_size = redis.call('DBSIZE')
  until db_size == 4 + phase
end

-- so far KEYS=[A,B] are locked, set A, B
redis.call("MSET", "A", "1", "B", "1")
wait_for_latch(1)

-- now unlock all keys and read A, B, set C, D
dragonfly.unlock()
local values = redis.call("MGET", "A", "B")
assert(values[1] == "1")
assert(values[2] == "1")
redis.call("MSET", "C", "2", "D", "2")
wait_for_latch(2)

-- now lock two keys: C, D
dragonfly.lock('C', 'D')
values = redis.call('MGET', 'C', 'D')
assert(values[1] == "2")
assert(values[2] == "2")

wait_for_latch(3)
  )";

  auto incr_latch = [this, latch = 0]() mutable {
    string key = "key-" + to_string(latch);
    Run({"SET", key, "0"});
    latch++;
  };

  auto script_fb = pp_->at(0)->LaunchFiber([this, SCRIPT] {
    Run("script", {"EVAL", SCRIPT, "2", "A", "B"});
  });

  // Check basic script keys are locked
  ExpectConditionWithinTimeout([this] { return IsLocked(0, "A") && IsLocked(0, "B"); });
  incr_latch();

  // Now check those no keys at all are locked
  ExpectConditionWithinTimeout([this] {
    return !IsLocked(0, "A") && !IsLocked(0, "B") && !IsLocked(0, "C") && !IsLocked(0, "D");
  });
  incr_latch();

  // Check script locked C/D instead
  ExpectConditionWithinTimeout([this] {
    return !IsLocked(0, "A") && !IsLocked(0, "B") && IsLocked(0, "C") && IsLocked(0, "D");
  });
  incr_latch();

  // Check all keys were unlocked after script finished
  script_fb.JoinIfNeeded();
  EXPECT_TRUE(!IsLocked(0, "A") && !IsLocked(0, "B") && !IsLocked(0, "C") && !IsLocked(0, "D"));
}

// Run MULTI/EXEC commands in parallel, where each command is:
//        MULTI - SET k1 v - SET k2 v - SET k3 v - EXEC
// but the order of the commands inside appears in any permutation.
TEST_F(MultiTest, MultiContendedPermutatedKeys) {
  constexpr int kRounds = 5;

  auto run = [this](vector<string> keys, bool reversed) {
    int i = 0;
    do {
      Run({"multi"});
      auto apply = [this](auto key) { Run({"set", key, "v"}); };

      if (reversed)
        for_each(keys.rbegin(), keys.rend(), apply);
      else
        for_each(keys.begin(), keys.end(), apply);

      Run({"exec"});
    } while (next_permutation(keys.begin(), keys.end()) || i++ < kRounds);
  };

  vector<string> keys = {kKeySid0, kKeySid1, kKey3};

  auto f1 = pp_->at(1)->LaunchFiber([run, keys]() { run(keys, false); });
  auto f2 = pp_->at(2)->LaunchFiber([run, keys]() { run(keys, true); });

  f1.Join();
  f2.Join();
}

TEST_F(MultiTest, MultiCauseUnblocking) {
  const int kRounds = 10;
  vector<string> keys = {kKeySid0, kKeySid1, kKeySid2};

  auto push = [this, keys]() mutable {
    int i = 0;
    do {
      Run({"multi"});
      for (auto k : keys)
        Run({"lpush", k, "v"});
      Run({"exec"});
    } while (next_permutation(keys.begin(), keys.end()) || i++ < kRounds);
  };

  auto pop = [this, keys]() mutable {
    int i = 0;
    do {
      for (int j = keys.size() - 1; j >= 0; j--)
        ASSERT_THAT(Run({"blpop", keys[j], "0"}), ArrLen(2));
    } while (next_permutation(keys.begin(), keys.end()) || i++ < kRounds);
  };

  auto f1 = pp_->at(1)->LaunchFiber([push]() mutable { push(); });
  auto f2 = pp_->at(2)->LaunchFiber([pop]() mutable { pop(); });

  f1.Join();
  f2.Join();
}

TEST_F(MultiTest, ExecGlobalFallback) {
  Run({"multi"});
  Run({"set", "a", "1"});  // won't run ooo, because it became part of global
  Run({"move", "a", "1"});
  Run({"exec"});
  EXPECT_EQ(1, GetMetrics().coordinator_stats.tx_global_cnt);

  // Key locks are per database, so SELECT requires global mode too.
  Run({"multi"});
  Run({"select", "1"});
  Run({"get", "a"});
  EXPECT_THAT(Run({"exec"}), RespElementsAre("OK", "1"));
  EXPECT_EQ(2, GetMetrics().coordinator_stats.tx_global_cnt);

  // Without transactional commands nothing is scheduled.
  Run({"multi"});
  Run({"select", "0"});
  EXPECT_THAT(Run({"exec"}), RespElementsAre("OK"));
  EXPECT_THAT(Run({"get", "a"}), ArgType(RespExpr::NIL));

  // Admin commands make the transaction non-atomic, even after SELECT.
  Run({"multi"});
  Run({"select", "1"});
  Run({"get", "a"});
  Run({"config", "get", "maxmemory"});
  EXPECT_THAT(Run({"exec"}), RespElementsAre("OK", "1", ArrLen(2)));
  EXPECT_EQ(2, GetMetrics().coordinator_stats.tx_global_cnt);
}

TEST_P(ScriptJournalTest, ReleasesResourcesBeforeJournaling) {
  pp_->at(0)->Await([&] {
    string sha = Run({"script", "load", "return 1"}).GetString();

    // Release the shard locks on success or timeout so a regression still permits cleanup.
    bool evaluated = false;
    auto suspension = ExpectConditionWithSuspension([&] { return evaluated; });
    Fiber command_fb([&] {
      if (GetParam() == "LOAD") {
        // Keep LOAD uncached so it must borrow an interpreter and compile.
        EXPECT_THAT(Run("pending", {"script", "load", "return 3"}), ArgType(RespExpr::STRING));
      } else {
        EXPECT_EQ(Run("pending", {"script", "flags", sha, "legacy-float"}), "OK");
      }
    });
    ExpectConditionWithinTimeout([&] {
      auto* tx = GetTransaction("pending");
      return tx != nullptr && tx->IsScheduled();
    });

    // A new script needs an interpreter and the registry, but this EVAL needs no shard locks.
    EXPECT_THAT(Run({"eval", "--!df flags=disable-atomicity\nreturn 2", "0"}), IntArg(2));
    evaluated = true;
    command_fb.Join();
    suspension.Join();
  });
}

INSTANTIATE_TEST_SUITE_P(ScriptCommands, ScriptJournalTest, testing::Values("LOAD"sv, "FLAGS"sv),
                         [](const auto& info) { return string{info.param}; });

TEST_F(MultiTest, ScriptFlagsCommand) {
  if (auto flags = absl::GetFlag(FLAGS_default_lua_flags); flags != "") {
    GTEST_SKIP() << "Skipped ScriptFlagsCommand test because default_lua_flags is set";
    return;
  }

  const char* kUndeclared1 = "return redis.call('GET', 'random-key-1');";
  const char* kUndeclared2 = "return redis.call('GET', 'random-key-2');";

  Run({"set", "random-key-1", "works"});
  Run({"set", "random-key-2", "works"});

  // Check SCRIPT FLAGS is applied correctly to loaded scripts.
  {
    auto sha_resp = Run({"script", "load", kUndeclared1});
    auto sha = facade::ToSV(sha_resp.GetBuf());

    EXPECT_THAT(Run({"evalsha", sha, "0"}), ErrArg("undeclared"));

    // An invalid flag rejects the whole command, including the valid flags before it.
    EXPECT_THAT(Run({"script", "flags", sha, "allow-undeclared-keys", "bogus"}),
                ErrArg("Invalid flag: bogus"));
    EXPECT_THAT(Run({"evalsha", sha, "0"}), ErrArg("undeclared"));

    EXPECT_EQ(Run({"script", "flags", sha, "allow-undeclared-keys"}), "OK");

    EXPECT_THAT(Run({"evalsha", sha, "0"}), "works");
  }

  // Check SCRIPT FLAGS can be applied by sha before loading.
  {
    auto sha_buf = Interpreter::FuncSha1(kUndeclared2);
    string_view sha{sha_buf.data(), sha_buf.size()};

    EXPECT_THAT(Run({"script", "flags", sha, "allow-undeclared-keys"}), "OK");

    EXPECT_THAT(Run({"eval", kUndeclared2, "0"}), "works");
  }
}

TEST_F(MultiTest, ScriptFlagsInvalidSha) {
  EXPECT_THAT(Run({"script", "flags", "short", "allow-undeclared-keys"}), ErrArg(""));
}

TEST_F(MultiTest, ScriptFlagsEmbedded) {
  const char* s1 = R"(
  --!df flags=allow-undeclared-keys
  return redis.call('GET', 'random-key');
)";

  // A rejected SCRIPT FLAGS must not register the script, which would hide the embedded flags.
  auto sha_buf = Interpreter::FuncSha1(s1);
  string_view sha{sha_buf.data(), sha_buf.size()};
  EXPECT_THAT(Run({"script", "flags", sha, "legacy-float", "bogus"}),
              ErrArg("Invalid flag: bogus"));

  // Check eval finds script flags.
  Run({"set", "random-key", "works"});
  EXPECT_EQ(Run({"eval", s1, "0"}), "works");

  const char* s2 = R"(
  --!df flags=this-is-an-error
  redis.call('SET', 'random-key', 'failed')
  )";

  EXPECT_THAT(Run({"eval", s2, "0"}), ErrArg("Invalid flag: this-is-an-error"));
}

TEST_F(MultiTest, UndeclaredKeyFlag) {
  absl::FlagSaver fs;  // lua_undeclared_keys_shas changed via CONFIG cmd below

  const char* script = "return redis.call('GET', 'random-key');";
  Run({"set", "random-key", "works"});

  // Get SHA for script in a persistent way
  string sha = Run({"script", "load", script}).GetString();

  // Make sure we can't run the script before setting the flag
  EXPECT_THAT(Run({"evalsha", sha, "0"}), ErrArg("undeclared"));
  EXPECT_THAT(Run({"eval", script, "0"}), ErrArg("undeclared"));

  // Clear all Lua scripts so we can configure the cache
  EXPECT_THAT(Run({"script", "flush"}), "OK");
  EXPECT_THAT(Run({"script", "exists", sha}), RespElementsAre(IntArg(0)));

  EXPECT_THAT(
      Run({"config", "set", "lua_undeclared_keys_shas", absl::StrCat(sha, ",NON-EXISTING-HASH")}),
      "OK");

  // Check eval finds script flags.
  EXPECT_EQ(Run({"eval", script, "0"}), "works");
  EXPECT_EQ(Run({"evalsha", sha, "0"}), "works");
}

TEST_F(MultiTest, LegacyFloatFlag) {
  const char* script_with_flag = R"(
  --!df flags=legacy-float
  return 42.9
)";
  EXPECT_THAT(Run({"eval", script_with_flag, "0"}), IntArg(42));

  const char* script_negative = R"(
  --!df flags=legacy-float
  return -3.8
)";
  EXPECT_THAT(Run({"eval", script_negative, "0"}), IntArg(-3));

  EXPECT_THAT(Run({"eval", "return 42.9", "0"}), DoubleArg(42.9));

  const char* script = "return 42.9";
  auto sha_buf = Interpreter::FuncSha1(script);
  string_view sha{sha_buf.data(), sha_buf.size()};

  EXPECT_EQ(Run({"script", "flags", string(sha), "legacy-float"}), "OK");

  EXPECT_THAT(Run({"eval", script, "0"}), IntArg(42));
}

TEST_F(MultiTest, LegacyFloatShaFlag) {
  absl::FlagSaver fs;

  const char* script = "return 42.9";
  string sha = Run({"script", "load", script}).GetString();

  EXPECT_THAT(Run({"evalsha", sha, "0"}), DoubleArg(42.9));

  Run({"script", "flush"});
  EXPECT_THAT(Run({"config", "set", "lua_float_as_int_shas", sha}), "OK");

  EXPECT_THAT(Run({"eval", script, "0"}), IntArg(42));
}

TEST_F(MultiTest, CjsonDecodeIntegerBehavior) {
  // cjson.decode always returns integers for whole numbers (Redis/Lua 5.1 compatible)
  const char* script_cjson = R"(
    local obj = cjson.decode('{"value": 42}')
    return tostring(obj.value)
  )";
  EXPECT_EQ(Run({"eval", script_cjson, "0"}), "42");

  // Floats with fractional parts remain as floats
  const char* script_cjson_float = R"(
    local obj = cjson.decode('{"value": 42.5}')
    return tostring(obj.value)
  )";
  EXPECT_EQ(Run({"eval", script_cjson_float, "0"}), "42.5");
}

TEST_F(MultiTest, ScriptBadCommand) {
  const char* s1 = "redis.call('FLUSHALL')";
  const char* s2 = "redis.call('FLUSHALL'); redis.set(KEYS[1], ARGS[1]);";
  const char* s3 = "redis.acall('FLUSHALL'); redis.set(KEYS[1], ARGS[1]);";
  const char* s4 = R"(
    --!df flags=disable-atomicity
    redis.call('FLUSHALL');
    return "OK";
  )";

  auto resp = Run({"eval", s1, "0"});  // tx won't be scheduled at all
  EXPECT_THAT(resp, ErrArg("This Redis command is not allowed from script"));

  resp = Run({"eval", s2, "1", "works", "false"});  // will be scheduled as lock ahead
  EXPECT_THAT(resp, ErrArg("This Redis command is not allowed from script"));

  resp = Run({"eval", s3, "1", "works", "false"});  // also async call will happen
  EXPECT_THAT(resp, ErrArg("This Redis command is not allowed from script"));

  resp = Run({"eval", s4, "0"});
  EXPECT_EQ(resp, "OK");
}

TEST_F(MultiTest, GeneralACall) {
  constexpr string_view SCRIPT = R"(
redis.acall('PING')
for i = 1, 10 do
  redis.acall('RPUSH', KEYS[1], 'v' .. i)
end
return "OK";
  )";

  EXPECT_EQ(Run({"EVAL", SCRIPT, "1", "l"}), "OK");

  EXPECT_THAT(Run({"lrange", "l", "0", "-1"}).GetVec(),
              ElementsAre("v1", "v2", "v3", "v4", "v5", "v6", "v7", "v8", "v9", "v10"));
}

// Test undeclared key errors with async calls
TEST_F(MultiTest, ACallUndeclaredKeys) {
  constexpr string_view SCRIPT = R"(
for i = 1, #KEYS do
  redis.acall('DEL', KEYS[i])
end
for i = 1, #ARGV do
  redis.acall('DEL', ARGV[i])
end
  )";

  std::vector<std::string> args = {"EVAL", string(SCRIPT), "0"};
  for (size_t i = 0; i < 10; i++)
    args.emplace_back(absl::StrCat("k", i));

  for (size_t i = 0; i < 10; i++) {
    args[2] = absl::StrCat(i);
    auto res = Run(args);
    EXPECT_THAT(res, ErrArg("undeclared key"));
    EXPECT_THAT(res, ErrArg(args[i + 3]));
  }

  args[2] = "10";
  EXPECT_THAT(Run(args), ArgType(RespExpr::NIL));
}

TEST_F(MultiTest, MultiSquash) {
  string_view script = R"(
redis.call('APPEND', KEYS[1], ARGV[1]);
redis.call('GET', KEYS[1]);
redis.call('APPEND', KEYS[1], ARGV[2])
return 'OK';
)";

  auto resp = Run({"EVAL", script, "1", "A", "works", "reliably"});
  EXPECT_EQ(resp, "OK");

  resp = Run({"EVAL", script, "1", "A", "once", "again"});
  EXPECT_EQ(resp, "OK");

  auto metrics = GetMetrics();
  EXPECT_EQ(metrics.coordinator_stats.eval_shardlocal_coordination_cnt, 2u);
  // EXPECT_EQ(metrics.shard_stats.tx_ooo_total, 2u);

  auto a_expect = absl::StrCat("works", "reliably", "once", "again");
  EXPECT_EQ(Run({"GET", "A"}), a_expect);
}

// Check that single shard script running with allow-undeclared-keys (i.e. global)
// running on a single shard setup can be squashed with "shardlocal" execution
TEST_F(SingleShardMultiTest, MultiSquashGlobalSingleShard) {
  string_view script = R"(
--!df flags=allow-undeclared-keys
redis.call('SET', 'first', 'works');
redis.call('SET', 'second', 'too');
redis.call('SET', 'third', 'as well');
return 'OK';
)";

  auto resp = Run({"EVAL", script, "0"});
  EXPECT_EQ(resp, "OK");

  // Check call was shardlocal and out of order
  auto metrics = GetMetrics();
  EXPECT_EQ(metrics.coordinator_stats.eval_shardlocal_coordination_cnt, 1u);

  EXPECT_EQ(Run({"GET", "first"}), "works");
  EXPECT_EQ(Run({"GET", "second"}), "too");
  EXPECT_EQ(Run({"GET", "third"}), "as well");
}

TEST_F(MultiTest, MultiEvalModeConflict) {
  const char* s1 = R"(
  --!df flags=allow-undeclared-keys
  return redis.call('GET', 'random-key');
)";

  EXPECT_EQ(Run({"multi"}), "OK");
  // Check eval finds script flags.
  EXPECT_EQ(Run({"set", "random-key", "works"}), "QUEUED");
  EXPECT_EQ(Run({"eval", s1, "0"}), "QUEUED");
  EXPECT_THAT(Run({"exec"}),
              RespArray(ElementsAre(
                  "OK", ErrArg("Multi mode conflict when running eval in multi transaction"))));
}

// Run multi-exec transactions that move values from a source list
// to destination list through two contended channels.
TEST_F(MultiTest, ContendedList) {
  constexpr int listSize = 50;
  constexpr int stepSize = 5;

  auto run = [this](string_view src, string_view dest) {
    for (int i = 0; i < listSize / stepSize; i++) {
      Run({"multi"});
      Run({"sort", src});
      for (int j = 0; j < stepSize; j++)
        Run({"lmove", src, j % 2 ? "chan-1" : "chan-2", "RIGHT", "RIGHT"});
      for (int j = 0; j < stepSize; j++)
        Run({"lmove", j % 2 ? "chan-1" : "chan-2", dest, "LEFT", "RIGHT"});
      Run({"exec"});
    }
  };

  for (int i = 0; i < listSize; i++) {
    Run({"lpush", "l1", "a"});
    Run({"lpush", "l2", "b"});
  }

  auto f1 = pp_->at(1)->LaunchFiber([run]() mutable { run("l1", "l1-out"); });
  auto f2 = pp_->at(2)->LaunchFiber([run]() mutable { run("l2", "l2-out"); });

  f1.Join();
  f2.Join();

  for (int i = 0; i < listSize; i++) {
    EXPECT_EQ(Run({"lpop", "l1-out"}), "a");
    EXPECT_EQ(Run({"lpop", "l2-out"}), "b");
  }

  EXPECT_THAT(Run({"llen", "chan-1"}), IntArg(0));
  EXPECT_THAT(Run({"llen", "chan-2"}), IntArg(0));
}

// Test that squashing makes single-key ops atomic withing a non-atomic tx
// because it runs them within one hop.
TEST_F(MultiTest, TestSquashing) {
  absl::FlagSaver fs;
  absl::SetFlag(&FLAGS_multi_exec_squash, true);

  const char* keys[] = {kKeySid0, kKeySid1, kKeySid2};

  atomic_bool done{false};
  auto f1 = pp_->at(1)->LaunchFiber([this, keys, &done]() {
    while (!done.load()) {
      for (auto key : keys)
        ASSERT_THAT(Run({"llen", key}), IntArg(0));
    }
  });

  for (unsigned times = 0; times < 10; times++) {
    Run({"multi"});
    for (auto key : keys)
      Run({"lpush", key, "works"});
    for (auto key : keys)
      Run({"lpop", key});
    Run({"exec"});
  }

  done.store(true);
  f1.Join();

  // Test some more unusual commands
  Run({"multi"});
  Run({"mget", "x1", "x2", "x3"});
  Run({"mget", "x4"});
  Run({"mget", "x5", "x6", "x7", "x8"});
  Run({"ft.search", "i1", "*"});
  Run({"exec"});
}

// Non-atomic squashing (a disable-atomicity script) uses SHARD_LOCAL local transactions.
// A multi-key command whose keys are colocated on one shard is squashed
// into such a local_tx, exercising the shard-local multi-key path in Transaction::InitByKeys (and
// its DCHECK that all keys map to the pinned shard). MULTI/EXEC would use *atomic* squashing and
// would not reach this path.
TEST_F(MultiTest, SquashShardLocalMultiKey) {
  absl::FlagSaver fs;
  SetTestFlag("cluster_mode", "emulated");
  SetTestFlag("experimental_cluster_shard_by_slot", "true");
  ResetService();

  // disable-atomicity => NON_ATOMIC multi => squasher creates SHARD_LOCAL local txs.
  // redis.acall queues the calls for non-atomic squashing. All keys share the {t} hashtag, so the
  // multi-key MSET lands on a single shard and is squashable into one local_tx.
  const char* kScript = R"(--!df flags=disable-atomicity,allow-undeclared-keys
redis.acall('mset', '{t}a', '1', '{t}b', '2', '{t}c', '3')
redis.acall('set', '{t}d', '4')
)";
  auto resp = Run({"eval", kScript, "0"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL));

  // Guard that the calls really went through non-atomic squashing. Without a flush the shard-local
  // multi-key branch in Transaction::InitByKeys is never reached and the test would pass vacuously.
  EXPECT_GT(GetMetrics().coordinator_stats.eval_squashed_flushes, 0u);

  EXPECT_EQ(Run({"get", "{t}a"}), "1");
  EXPECT_EQ(Run({"get", "{t}c"}), "3");
  EXPECT_EQ(Run({"get", "{t}d"}), "4");
}

// Regression: squashing_current_reply_size must return to zero after a squash that spans
// multiple flushes. A single MultiCommandSquasher instance flushes once per batch that
// reaches max_squash_cmd_num; reply_size_delta was not reset between flushes, so
// total_reply_size double-counted earlier batches and the counter underflowed.
TEST_F(MultiTest, SquashReplySizeAccounting) {
  absl::FlagSaver fs;
  absl::SetFlag(&FLAGS_multi_exec_squash, true);

  // Must exceed max_squashed_cmd_num (default 100) so the squash spans multiple flushes.
  const int kNumCmds = 300;
  Run({"multi"});
  for (int i = 0; i < kNumCmds; ++i)
    Run({"set", kKey1, "v"});
  Run({"exec"});

  EXPECT_EQ(GetMetrics().facade_stats.reply_stats.squashing_current_reply_size, 0u);
}

TEST_F(MultiTest, MultiLeavesTxQueue) {
  // Tests the scenario, where the OOO multi-tx is scheduled into tx queue and there is another
  // tx (mget) after it that runs and tests for atomicity.
  constexpr char kShard0Key1[] = "x5";
  constexpr char kShard0Key2[] = "x8";
  constexpr char kShard0Key3[] = "x9";
  constexpr char kShard0Key4[] = "x13";
  constexpr char kShard0Key5[] = "x16";
  constexpr char kShard0Key6[] = "x17";

  absl::FlagSaver fs;
  absl::SetFlag(&FLAGS_multi_exec_squash, false);

  for (unsigned i = 0; i < 20; ++i) {
    string key = StrCat("x", i);
    LOG(INFO) << key << ": shard " << Shard(key, shard_set->size());
  }

  Run({"mget", kShard0Key1, kShard0Key2, kShard0Key3, kShard0Key4, kShard0Key5, kShard0Key6});
  ASSERT_EQ(1, GetDebugInfo().shards_count);

  auto fb1 = pp_->at(1)->LaunchFiber(Launch::post, [&] {
    // Runs multi on shard0 1000 times.
    for (unsigned j = 0; j < 1000; ++j) {
      Run({"multi"});
      Run({"incrby", kShard0Key4, "1"});
      Run({"incrby", kShard0Key5, "1"});
      Run({"incrby", kShard0Key6, "1"});
      Run({"exec"});
    }
  });

  auto fb2 = pp_->at(2)->LaunchFiber(Launch::dispatch, [&] {
    // Runs multi on shard0 1000 times.
    for (unsigned j = 0; j < 1000; ++j) {
      Run({"multi"});
      Run({"incrby", kShard0Key1, "1"});
      Run({"incrby", kShard0Key2, "1"});
      Run({"incrby", kShard0Key3, "1"});
      Run({"exec"});
    }
  });

  auto check_triple = [](const RespExpr::Vec& arr, unsigned start) {
    if (arr[start].type != arr[start + 1].type || arr[start + 1].type != arr[start + 2].type) {
      return false;
    }

    if (arr[start].type == RespExpr::STRING) {
      string s0 = arr[start].GetString();
      string s1 = arr[start + 1].GetString();
      string s2 = arr[start + 2].GetString();
      if (s0 != s1 || s1 != s2) {
        return false;
      }
    }
    return true;
  };

  bool success = pp_->at(0)->Await([&]() -> bool {
    for (unsigned j = 0; j < 1000; ++j) {
      auto resp = Run(
          {"mget", kShard0Key1, kShard0Key2, kShard0Key3, kShard0Key4, kShard0Key5, kShard0Key6});
      const RespExpr::Vec& arr = resp.GetVec();
      CHECK_EQ(6u, arr.size());

      if (!check_triple(arr, 0)) {
        LOG(ERROR) << "inconsistent " << arr[0] << " " << arr[1] << " " << arr[2];
        return false;
      }
      if (!check_triple(arr, 3)) {
        LOG(ERROR) << "inconsistent " << arr[3] << " " << arr[4] << " " << arr[5];
        return false;
      }
    }
    return true;
  });

  fb1.Join();
  fb2.Join();
  ASSERT_TRUE(success);
}

TEST_F(MultiTest, TestLockedKeys) {
  auto condition = [&]() { return IsLocked(0, "key1") && IsLocked(0, "key2"); };
  auto fb = ExpectConditionWithSuspension(condition);

  EXPECT_EQ(Run({"multi"}), "OK");
  EXPECT_EQ(Run({"set", "key1", "val1"}), "QUEUED");
  EXPECT_EQ(Run({"set", "key2", "val2"}), "QUEUED");
  EXPECT_EQ(Run({"mset", "key1", "val3", "key1", "val4"}), "QUEUED");
  EXPECT_THAT(Run({"exec"}), RespArray(ElementsAre("OK", "OK", "OK")));
  fb.Join();
  EXPECT_FALSE(IsLocked(0, "key1"));
  EXPECT_FALSE(IsLocked(0, "key2"));
}

TEST_F(MultiTest, EvalExpiration) {
  // Make sure expiration is correctly set even from Lua scripts
  if (auto config = absl::GetFlag(FLAGS_default_lua_flags); config != "") {
    GTEST_SKIP() << "Skipped Eval test because default_lua_flags is set";
    return;
  }

  Run({"eval", "redis.call('set', 'x', 0, 'ex', 5, 'nx')", "1", "x"});
  EXPECT_LE(CheckedInt({"pttl", "x"}), 5000);
}

TEST_F(MultiTest, MemoryInScript) {
  EXPECT_EQ(Run({"set", "x", "y"}), "OK");

  auto resp = Run({"eval", "return redis.call('MEMORY', 'USAGE', KEYS[1])", "1", "x"});
  EXPECT_THAT(resp, IntArg(0));
}

TEST_F(MultiTest, NoKeyTransactional) {
  Run({"multi"});
  Run({"ft._list"});
  Run({"exec"});
}

TEST_F(MultiTest, NoKeyTransactionalMany) {
  vector<vector<string>> cmds;
  cmds.push_back({"rename", "x", "z"});
  cmds.push_back({"ft._list"});
  RunMany(cmds);
}

class MultiEvalTest : public BaseFamilyTest {
 protected:
  MultiEvalTest() : BaseFamilyTest() {
    num_threads_ = kPoolThreadCount;
    absl::SetFlag(&FLAGS_default_lua_flags, "allow-undeclared-keys");
  }

  absl::FlagSaver fs_;
};

TEST_F(MultiEvalTest, MultiAllEval) {
  RespExpr brpop_resp;

  // Run the fiber at creation.
  auto fb0 = pp_->at(1)->LaunchFiber(Launch::dispatch, [&] {
    brpop_resp = Run({"brpop", "x", "1"});
  });
  Run({"multi"});
  Run({"eval", "return redis.call('lpush', 'x', 'y')", "0"});
  Run({"eval", "return redis.call('lpop', 'x')", "0"});
  RespExpr exec_resp = Run({"exec"});
  fb0.Join();

  EXPECT_THAT(exec_resp.GetVec(), ElementsAre(IntArg(1), "y"));

  EXPECT_THAT(brpop_resp, ArgType(RespExpr::NIL_ARRAY));
}

TEST_F(MultiEvalTest, MultiSomeEval) {
  RespExpr brpop_resp;

  // Run the fiber at creation.
  auto fb0 = pp_->at(1)->LaunchFiber(Launch::dispatch, [&] {
    brpop_resp = Run({"brpop", "x", "1"});
  });
  Run({"multi"});
  Run({"eval", "return redis.call('lpush', 'x', 'y')", "0"});
  Run({"lpop", "x"});
  RespExpr exec_resp = Run({"exec"});
  fb0.Join();

  EXPECT_THAT(exec_resp.GetVec(), ElementsAre(IntArg(1), "y"));

  EXPECT_THAT(brpop_resp, ArgType(RespExpr::NIL_ARRAY));
}

TEST_F(MultiEvalTest, ScriptSquashingUknownCmd) {
  absl::FlagSaver fs;
  absl::SetFlag(&FLAGS_lua_auto_async, true);

  // The script below contains two commands for which execution can't even be prepared
  // (FIRST/SECOND WRONG). The first is issued with pcall, so its error should be completely
  // ignored, the second one should cause an abort and no further commands should be executed
  string_view s = R"(
    redis.pcall('INCR', 'A')
    redis.pcall('FIRST WRONG')
    redis.pcall('INCR', 'A')
    redis.call('SECOND WRONG')
    redis.pcall('INCR', 'A')
  )";

  EXPECT_THAT(Run({"EVAL", s, "1", "A"}), ErrArg("unknown command `SECOND WRONG`"));
  EXPECT_EQ(Run({"get", "A"}), "2");
}

TEST_F(MultiEvalTest, MultiAndEval) {
  // We had a bug in borrowing interpreters which caused a crash in this scenario
  Run({"multi"});
  Run({"eval", "return redis.call('set', 'x', 'y1')", "1", "x"});
  Run({"exec"});

  Run({"eval", "return redis.call('set', 'x', 'y1')", "1", "x"});

  Run({"multi"});
  Run({"eval", "return 'OK';", "0"});
  auto resp = Run({"exec"});
  EXPECT_THAT(resp, RespElementsAre("OK"));

  // We had a bug running script load inside multi
  Run({"multi"});
  Run({"script", "load", "return '5'"});
  Run({"exec"});

  Run({"multi"});
  Run({"script", "load", "return '5'"});
  Run({"get", "x"});
  Run({"exec"});

  Run({"multi"});
  Run({"script", "load", "return '5'"});
  Run({"mset", "x1", "y1", "x2", "y2"});
  Run({"exec"});

  Run({"multi"});
  Run({"script", "load", "return '5'"});
  Run({"eval", "return redis.call('set', 'x', 'y')", "1", "x"});
  Run({"get", "x"});
  Run({"exec"});

  Run({"get", "x"});
}

TEST_F(MultiTest, MultiTypes) {
  // we had a bug with namespaces for type command in multi/exec
  EXPECT_THAT(Run({"multi"}), "OK");
  EXPECT_THAT(Run({"type", "sdfx3"}), "QUEUED");
  EXPECT_THAT(Run({"type", "asdasd2"}), "QUEUED");
  EXPECT_THAT(Run({"type", "wer124"}), "QUEUED");
  EXPECT_THAT(Run({"type", "asafdasd"}), "QUEUED");
  EXPECT_THAT(Run({"type", "dsfgser"}), "QUEUED");
  EXPECT_THAT(Run({"type", "erg2"}), "QUEUED");
  EXPECT_THAT(Run({"exec"}),
              RespArray(ElementsAre("none", "none", "none", "none", "none", "none")));
}

TEST_F(MultiTest, EvalRo) {
  RespExpr resp;

  resp = Run({"set", "foo", "bar"});
  EXPECT_THAT(resp, "OK");

  resp = Run({"eval_ro", "return redis.call('get', KEYS[1])", "1", "foo"});
  EXPECT_THAT(resp, "bar");

  resp = Run({"eval_ro", "return redis.call('set', KEYS[1], 'car')", "1", "foo"});
  EXPECT_THAT(resp, ErrArg("Write commands are not allowed from read-only scripts"));
}

TEST_F(MultiTest, EvalRoUndeclaredKeys) {
  EXPECT_THAT(Run({"set", "foo", "bar"}), "OK");

  // Undeclared keys make the script global, and read-only takes the shard lock in shared mode.
  EXPECT_THAT(
      Run({"eval_ro", "--!df flags=allow-undeclared-keys\nreturn redis.call('get', 'foo')", "0"}),
      "bar");

  shard_set->RunBlockingInParallel(
      [](EngineShard* shard) { EXPECT_TRUE(shard->shard_lock()->IsFree()); });
}

TEST_F(MultiTest, EvalShaRo) {
  RespExpr resp;

  const char* read_script = "return redis.call('get', KEYS[1]);";
  const char* write_script = "return redis.call('set', KEYS[1], 'car');";

  auto sha_resp = Run({"script", "load", read_script});
  auto read_sha = facade::ToSV(sha_resp.GetBuf());
  sha_resp = Run({"script", "load", write_script});
  auto write_sha = facade::ToSV(sha_resp.GetBuf());

  resp = Run({"set", "foo", "bar"});
  EXPECT_THAT(resp, "OK");

  resp = Run({"evalsha_ro", read_sha, "1", "foo"});
  EXPECT_THAT(resp, "bar");

  resp = Run({"evalsha_ro", write_sha, "1", "foo"});
  EXPECT_THAT(resp, ErrArg("Write commands are not allowed from read-only scripts"));
}

TEST_F(MultiTest, EvalSelect) {
  string_view script = R"(--!df flags=X
redis.call('SET', 'A', ARGV[1])
redis.call('SELECT', '1')
redis.call('SET', 'A', ARGV[2])
return 'OK';
)";
  auto script_global = absl::StrReplaceAll(script, {{"X", "allow-undeclared-keys"}});
  auto resp = Run({"EVAL", script_global, "0", "G1", "G2"});
  EXPECT_EQ(resp, "OK");

  Run({"SELECT", "0"});
  EXPECT_EQ(Run({"GET", "A"}), "G1");
  Run({"SELECT", "1"});
  EXPECT_EQ(Run({"GET", "A"}), "G2");
  Run({"SELECT", "0"});

  auto script_nonatomic = absl::StrReplaceAll(script, {{"X", "disable-atomicity"}});
  resp = Run({"EVAL", script_nonatomic, "0", "G3", "G4"});
  EXPECT_EQ(resp, "OK");

  Run({"SELECT", "0"});
  EXPECT_EQ(Run({"GET", "A"}), "G3");
  Run({"SELECT", "1"});
  EXPECT_EQ(Run({"GET", "A"}), "G4");
  Run({"SELECT", "0"});

  // Don't allow in regular transactions
  string_view script_fail = R"(
redis.call('SET', KEYS[1], ARGV[1])
redis.call('SELECT', '1')
redis.call('SET', KEYS[1], ARGV[1])
)";
  resp = Run({"EVAL", script_fail, "1", "A", "wont-work"});
  EXPECT_THAT(resp, ErrArg("SELECT is not allowed in regular"));
}

TEST_F(MultiTest, StoredCmdBytesMetric) {
  ASSERT_EQ(GetMetrics().coordinator_stats.stored_cmd_bytes, 0);

  RespExpr resp = Run({"multi"});
  ASSERT_EQ(resp, "OK");

  for (auto i = 0; i < 100; ++i) {
    ASSERT_EQ(Run({"get", kKey1}), "QUEUED");
  }

  ASSERT_GT(GetMetrics().coordinator_stats.stored_cmd_bytes, 0);

  resp = Run({"exec"});
  ASSERT_THAT(resp, ArrLen(100));
  ASSERT_THAT(resp.GetVec(), Contains(ArgType(RespExpr::NIL)).Times(100));
  ASSERT_EQ(GetMetrics().coordinator_stats.stored_cmd_bytes, 0);
}

// Verify that lazy expiration works inside EVAL running in global mode.
// Previously, the shard_lock()->Check(EXCLUSIVE) guard in ExpireIfNeeded
// prevented lazy expiry while a global transaction held the shard lock,
// causing expired keys to be returned as if they were still alive.
TEST_F(MultiTest, EvalGlobalLazyExpire) {
  // Set key with TTL, advance time past expiry, then read via global EVAL.
  // The global shard lock blocks heartbeat during EVAL, so active expiry
  // cannot delete the key — only lazy expiry inside GET can.
  Run({"set", "key", "val", "px", "10"});
  AdvanceTime(100);

  constexpr char kScript[] = R"(
--!df flags=allow-undeclared-keys
return redis.call('GET', KEYS[1])
)";

  auto resp = Run({"eval", kScript, "1", "key"});
  ASSERT_THAT(resp, ArgType(RespExpr::NIL));
}

// Tests for the RESET command (connection-layer reset, mirrors Redis RESET).
// RESET clears MULTI state, WATCH keys, DB index, and auth, keeping the connection alive.
TEST_F(MultiTest, ResetReturnsResetString) {
  EXPECT_THAT(Run({"reset"}), "RESET");
}

TEST_F(MultiTest, ResetClearsMULTIBlock) {
  EXPECT_THAT(Run({"multi"}), "OK");
  EXPECT_THAT(Run({"get", "x"}), "QUEUED");

  // RESET should abort the MULTI block and leave us in normal state.
  EXPECT_THAT(Run({"reset"}), "RESET");

  // After RESET a plain GET works (not QUEUED, not an error).
  EXPECT_THAT(Run({"get", "x"}), ArgType(RespExpr::NIL));
  // EXEC without MULTI confirms the block was cleared.
  EXPECT_THAT(Run({"exec"}), ErrArg("EXEC without MULTI"));
}

TEST_F(MultiTest, ResetClearsWatchState) {
  Run({"set", "a", "1"});
  EXPECT_THAT(Run({"watch", "a"}), "OK");

  // Modify watched key from another connection so EXEC would normally fail.
  Run("other", {"set", "a", "2"});

  // RESET should clear WATCH; after RESET, a new MULTI/EXEC should succeed.
  EXPECT_THAT(Run({"reset"}), "RESET");
  EXPECT_THAT(Run({"multi"}), "OK");
  EXPECT_THAT(Run({"get", "a"}), "QUEUED");
  EXPECT_THAT(Run({"exec"}), RespElementsAre("2"));
}

TEST_F(MultiTest, ResetClearsName) {
  // A connection has no name until it sets one.
  EXPECT_THAT(Run({"client", "getname"}), ArgType(RespExpr::NIL));
  EXPECT_THAT(Run({"client", "setname", "n"}), "OK");

  EXPECT_THAT(Run({"reset"}), "RESET");
  EXPECT_THAT(Run({"client", "getname"}), ArgType(RespExpr::NIL));
}

TEST_F(MultiTest, ResetSelectsDB0) {
  // Move to DB 1, set a key there.
  EXPECT_THAT(Run({"select", "1"}), "OK");
  EXPECT_THAT(Run({"set", "resetkey", "val"}), "OK");

  // RESET should switch back to DB 0.
  EXPECT_THAT(Run({"reset"}), "RESET");

  // The key in DB 1 should not be visible in DB 0.
  EXPECT_THAT(Run({"get", "resetkey"}), ArgType(RespExpr::NIL));

  // Select 1 to confirm the key is still there.
  EXPECT_THAT(Run({"select", "1"}), "OK");
  EXPECT_THAT(Run({"get", "resetkey"}), "val");
}

TEST_F(MultiTest, EvalMPopEmptyIsFalse) {
  // Empty-result ZMPOP/LMPOP inside a script replies with a null array, which must
  // produce Lua false, never a table.
  auto resp = Run(
      {"eval", "local r = redis.call('zmpop', '1', KEYS[1], 'MIN') return type(r)", "1", "nozset"});
  EXPECT_EQ(resp, "boolean");

  resp = Run({"eval", "local r = redis.call('lmpop', '1', KEYS[1], 'LEFT') return type(r)", "1",
              "nolist"});
  EXPECT_EQ(resp, "boolean");
}

// A bad_alloc thrown by a shard callback inside a squashed MULTI must surface as an error reply.
TEST_F(MultiTest, SquashedCallbackBadAlloc) {
  absl::FlagSaver fs;
  absl::SetFlag(&FLAGS_multi_exec_squash, true);

  static atomic_bool threw_in_stub;
  threw_in_stub = false;

  auto handler = [](CmdArgParser, CommandContext* cmd_cntx) {
    auto cb = [](Transaction* t, EngineShard*) -> OpResult<long> {
      threw_in_stub = t->IsSquashedStub();
      throw std::bad_alloc{};
    };
    OpResult<long> res = cmd_cntx->tx()->ScheduleSingleHopT(cb);
    auto* rb = cmd_cntx->rb();
    if (res)
      rb->SendLong(*res);
    else
      rb->SendError(res.status());
  };
  std::move(*service_->mutable_registry()->Find("LPUSH")).SetHandler(handler);

  Run({"multi"});
  Run({"lpush", kKey1, "a"});
  Run({"set", kKey2, "b"});
  RespExpr resp = Run({"exec"});

  // Otherwise the throw happened on the unsquashed path and the test is vacuous.
  EXPECT_TRUE(threw_in_stub.load());

  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec()[0], ErrArg("Out of memory"));
  EXPECT_EQ(resp.GetVec()[1], "OK");

  // The connection must stay in sync after the failed sub-command.
  EXPECT_EQ(Run({"ping"}), "PONG");
  EXPECT_EQ(Run({"get", kKey2}), "b");
}

// On the non-squashed path a handler throwing before its reply must not leave EXEC's array short.
TEST_F(MultiTest, ExecHandlerThrows) {
  absl::FlagSaver fs;
  absl::SetFlag(&FLAGS_multi_exec_squash, false);

  auto handler = [](CmdArgParser, CommandContext*) { throw std::runtime_error{"boom"}; };
  std::move(*service_->mutable_registry()->Find("LPUSH")).SetHandler(handler);

  Run({"multi"});
  Run({"lpush", kKey1, "a"});
  Run({"set", kKey2, "b"});
  EXPECT_THAT(Run({"exec"}), RespElementsAre(ErrArg("Internal Error"), "OK"));
}

// A shard queue waiting on itself never recovers, so abort instead of hanging in TearDown.
template <typename F> RespExpr RunOrAbort(ProactorBase* pb, F&& cmd) {
  fb2::Done done;
  RespExpr resp;
  auto fb = pb->LaunchFiber([&] {
    resp = cmd();
    done.Notify();
  });
  CHECK(done.WaitFor(10s)) << "Command deadlocked";
  fb.Join();
  return resp;
}

// Keyed XINFO and JSON.DEBUG must not wait on the shard queue that runs the script hop.
TEST_F(MultiTest, EvalKeyedInfoCommands) {
  if (!absl::GetFlag(FLAGS_default_lua_flags).empty())
    GTEST_SKIP() << "Expects undeclared keys to be rejected";

  const ShardId sid1 = Shard(kKeySid1, shard_set->size());
  ASSERT_NE(sid1, 0u);  // Run() uses thread 0, so the hop on sid1 is not inlined.
  ASSERT_NE(Shard(kKeySid2, shard_set->size()), sid1);

  // Runs the script on thread `tid`.
  auto eval = [&](unsigned tid, string_view script, string_view arg) {
    return RunOrAbort(pp_->at(tid), [&] { return Run({"eval", script, "1", kKeySid1, arg}); });
  };

  Run({"xgroup", "create", kKeySid1, "g", "$", "mkstream"});
  EXPECT_THAT(eval(0,
                   "redis.call('xinfo', 'stream', ARGV[1]) "
                   "redis.call('xinfo', 'consumers', ARGV[1], 'g') "
                   "return #redis.call('xinfo', 'groups', ARGV[1])",
                   kKeySid1),
              IntArg(1));

  // A client blocked on the shard keeps the hop off the connection thread as well.
  RespExpr read;
  auto reader = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
    read = Run({"xreadgroup", "group", "g", "c", "block", "10000", "streams", kKeySid1, ">"});
  });
  ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO0"); }, 1s));
  EXPECT_THAT(eval(sid1,
                   "redis.call('xadd', KEYS[1], '*', 'f', 'v') "
                   "return #redis.call('xinfo', 'groups', KEYS[1])",
                   kKeySid1),
              IntArg(1));
  reader.Join();
  EXPECT_THAT(read, ArrLen(1));

  Run({"del", kKeySid1});
  Run({"json.set", kKeySid1, "$", R"({"a":1})"});
  EXPECT_THAT(eval(0,
                   "redis.call('json.debug', 'memory', ARGV[1]) "
                   "return redis.call('json.debug', 'fields', ARGV[1])",
                   kKeySid1),
              IntArg(1));

  // The key-less HELP forms need no declared key.
  EXPECT_THAT(
      eval(0, "return #redis.call('xinfo', 'help') + #redis.call('json.debug', 'help')", ""),
      IntArg(11));

  // A key on another shard is undeclared instead of being read through that shard's queue.
  EXPECT_THAT(eval(0, "return redis.call('xinfo', 'groups', ARGV[1])", kKeySid2),
              ErrArg("undeclared key"));

  // Every EVAL above ran as a single-shard hop.
  EXPECT_EQ(GetMetrics().coordinator_stats.eval_shardlocal_coordination_cnt, 5u);
}

// With undeclared keys on a single shard the whole script runs in one hop on the shard queue.
TEST_F(SingleShardMultiTest, EvalKeyedInfoCommandsGlobal) {
  Run({"xgroup", "create", "s", "g", "$", "mkstream"});
  Run({"json.set", "j", "$", R"({"a":1})"});

  string_view script = R"(
--!df flags=allow-undeclared-keys
return #redis.call('xinfo', 'groups', ARGV[1]) + redis.call('json.debug', 'fields', ARGV[2])
)";
  auto resp = RunOrAbort(pp_->at(0), [&] { return Run({"eval", script, "0", "s", "j"}); });
  EXPECT_THAT(resp, IntArg(2));
  EXPECT_EQ(GetMetrics().coordinator_stats.eval_shardlocal_coordination_cnt, 1u);
}

}  // namespace dfly
