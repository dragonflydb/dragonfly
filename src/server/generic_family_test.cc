// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/generic_family.h"

#include <absl/cleanup/cleanup.h>
#include <absl/flags/reflection.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_join.h>

#include <array>
#include <cstring>
#include <limits>
#include <numeric>

extern "C" {
#include "redis/crc64.h"
#include "redis/rdb.h"
}

#include "base/flags.h"
#include "base/gtest.h"
#include "base/logging.h"
#include "core/memory_accounting.h"
#include "core/oah_map.h"
#include "core/oah_set.h"
#include "facade/facade_test.h"
#include "facade/reply_builder.h"
#include "facade/string_socket.h"
#include "io/io.h"
#include "server/channel_store.h"
#include "server/common.h"
#include "server/conn_context.h"
#include "server/container_utils.h"
#include "server/engine_shard_set.h"
#include "server/journal/journal.h"
#include "server/journal/serializer.h"
#include "server/test_utils.h"
#include "server/transaction.h"

ABSL_DECLARE_FLAG(bool, multi_exec_squash);
ABSL_DECLARE_FLAG(bool, enable_scope_based_mem_track);
ABSL_DECLARE_FLAG(bool, use_oah_set);
ABSL_DECLARE_FLAG(bool, use_oah_map);
ABSL_DECLARE_FLAG(uint32_t, container_iteration_yield_interval_usec);
ABSL_DECLARE_FLAG(std::string, notify_keyspace_events);

using namespace testing;
using namespace std;
using namespace util;
using absl::StrCat;

constexpr char kShard0Key[] = "b";  // shard 0
constexpr char kShard1Key[] = "x";  // shard 1

// Alternate keys for tests that need additional keys.
constexpr char kShard0AltKey[] = "d";   // shard 0
constexpr char kShard1AltKey[] = "y";   // shard 1
constexpr char kShard1AltKey2[] = "z";  // shard 1

namespace dfly {

class GenericFamilyTest : public BaseFamilyTest {
 protected:
  void SetUp() override {
    absl::SetFlag(&FLAGS_enable_scope_based_mem_track, true);
    BaseFamilyTest::SetUp();
  }

 private:
  absl::FlagSaver flag_saver_;
};

TEST_F(GenericFamilyTest, TtlOfExpiredKeyDuringPause) {
  // CLIENT PAUSE disables expiry; a key past its deadline is logically gone, not a negative TTL.
  Run({"set", "k", "v", "px", "10"});
  Run({"client", "pause", "5000", "write"});
  AdvanceTime(300);
  EXPECT_THAT(Run({"pttl", "k"}), IntArg(-2));
  EXPECT_THAT(Run({"ttl", "k"}), IntArg(-2));
  EXPECT_THAT(Run({"expiretime", "k"}), IntArg(-2));
  EXPECT_THAT(Run({"pexpiretime", "k"}), IntArg(-2));
  Run({"client", "unpause"});
}

TEST_F(GenericFamilyTest, ExpireFlagsAreAnded) {
  // Every given flag must hold; one passing flag must not override another that fails.
  Run({"set", "foo", "bar", "ex", "50"});
  EXPECT_THAT(Run({"expire", "foo", "100", "XX", "LT"}), IntArg(0));
  EXPECT_THAT(Run({"ttl", "foo"}), IntArg(50));

  Run({"set", "foo", "bar", "ex", "200"});
  EXPECT_THAT(Run({"expire", "foo", "100", "XX", "GT"}), IntArg(0));
  EXPECT_THAT(Run({"ttl", "foo"}), IntArg(200));

  Run({"set", "foo", "bar"});
  EXPECT_THAT(Run({"expire", "foo", "200", "LT", "XX"}), IntArg(0));
  EXPECT_THAT(Run({"ttl", "foo"}), IntArg(-1));

  Run({"set", "foo", "bar", "ex", "50"});
  EXPECT_THAT(Run({"expire", "foo", "100", "XX", "GT"}), IntArg(1));
  EXPECT_THAT(Run({"ttl", "foo"}), IntArg(100));

  EXPECT_THAT(Run({"expire", "foo", "10", "NX", "XX"}),
              ErrArg("NX and XX, GT or LT options at the same time are not compatible"));
}

TEST_F(GenericFamilyTest, ExpireNxWithComparison) {
  // Deliberate extension: NX with GT/LT sets the expiry when there is none, else GT/LT decides.
  Run({"set", "foo", "bar"});
  EXPECT_THAT(Run({"expire", "foo", "5", "NX", "GT"}), IntArg(1));
  EXPECT_THAT(Run({"ttl", "foo"}), IntArg(5));
  EXPECT_THAT(Run({"expire", "foo", "3", "NX", "GT"}), IntArg(0));
  EXPECT_THAT(Run({"ttl", "foo"}), IntArg(5));
  EXPECT_THAT(Run({"expire", "foo", "7", "NX", "GT"}), IntArg(1));
  EXPECT_THAT(Run({"ttl", "foo"}), IntArg(7));

  Run({"persist", "foo"});
  EXPECT_THAT(Run({"expire", "foo", "10", "NX", "LT"}), IntArg(1));
  EXPECT_THAT(Run({"ttl", "foo"}), IntArg(10));
  EXPECT_THAT(Run({"expire", "foo", "20", "NX", "LT"}), IntArg(0));
  EXPECT_THAT(Run({"ttl", "foo"}), IntArg(10));
  EXPECT_THAT(Run({"expire", "foo", "4", "NX", "LT"}), IntArg(1));
  EXPECT_THAT(Run({"ttl", "foo"}), IntArg(4));
}

TEST_F(GenericFamilyTest, Expire) {
  Run({"set", "key", "val"});

  // sideqik expiry limit
  auto resp = Run({"expire", "key", absl::StrCat(5 * 365 * 24 * 3600)});
  EXPECT_THAT(resp, IntArg(1));

  resp = Run({"expire", "key", "1"});
  EXPECT_THAT(resp, IntArg(1));
  AdvanceTime(1000);
  resp = Run({"get", "key"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL));

  Run({"set", "key", "val"});
  resp = Run({"pexpireat", "key", absl::StrCat(TEST_current_time_ms + 2000)});
  EXPECT_THAT(resp, IntArg(1));

  // override
  resp = Run({"pexpireat", "key", absl::StrCat(TEST_current_time_ms + 3000)});
  EXPECT_THAT(resp, IntArg(1));

  AdvanceTime(2999);
  resp = Run({"get", "key"});
  EXPECT_THAT(resp, "val");

  AdvanceTime(1);
  resp = Run({"get", "key"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL));

  // pexpire test
  Run({"set", "key", "val"});
  resp = Run({"pexpire", "key", absl::StrCat(2000)});
  EXPECT_THAT(resp, IntArg(1));

  // expire time override
  resp = Run({"pexpire", "key", absl::StrCat(3000)});
  EXPECT_THAT(resp, IntArg(1));

  AdvanceTime(2999);
  resp = Run({"get", "key"});
  EXPECT_THAT(resp, "val");

  AdvanceTime(1);
  resp = Run({"get", "key"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL));
}

// An expired key is missing even when a lookup asks for another type.
TEST_F(GenericFamilyTest, ExpiredKeyOfOtherType) {
  Run({"hset", "key", "f", "v"});
  Run({"pexpire", "key", "1"});
  AdvanceTime(1);
  EXPECT_THAT(Run({"get", "key"}), ArgType(RespExpr::NIL));
  EXPECT_EQ(1u, GetMetrics().db_stats[0].events.expired_keys);

  Run({"set", "key", "val", "px", "1"});
  AdvanceTime(1);
  EXPECT_THAT(Run({"lpush", "key", "x"}), IntArg(1));
  EXPECT_EQ(2u, GetMetrics().db_stats[0].events.expired_keys);
  EXPECT_EQ(Run({"type", "key"}), "list");
}

TEST_F(GenericFamilyTest, ExpireCornerCases) {
  // EXPIRE / PEXPIRE with non-positive TTL deletes the key immediately and reports success.
  Run({"set", "key", "val"});
  EXPECT_THAT(Run({"expire", "key", "-1"}), IntArg(1));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(0));

  Run({"set", "key", "val"});
  EXPECT_THAT(Run({"expire", "key", "0"}), IntArg(1));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(0));

  Run({"set", "key", "val"});
  EXPECT_THAT(Run({"expire", "key", "-100"}), IntArg(1));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(0));

  Run({"set", "key", "val"});
  EXPECT_THAT(Run({"pexpire", "key", "-1"}), IntArg(1));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(0));

  Run({"set", "key", "val"});
  EXPECT_THAT(Run({"pexpire", "key", "0"}), IntArg(1));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(0));

  // EXPIREAT / PEXPIREAT with a past absolute timestamp (including 0 and negatives) deletes
  // the key.
  Run({"set", "key", "val"});
  EXPECT_THAT(Run({"expireat", "key", "0"}), IntArg(1));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(0));

  Run({"set", "key", "val"});
  EXPECT_THAT(Run({"expireat", "key", "-100"}), IntArg(1));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(0));

  Run({"set", "key", "val"});
  EXPECT_THAT(Run({"pexpireat", "key", "0"}), IntArg(1));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(0));

  Run({"set", "key", "val"});
  EXPECT_THAT(Run({"pexpireat", "key", "-1"}), IntArg(1));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(0));

  // Absolute timestamps that overflow the internal representation remain invalid.
  Run({"set", "key", "val"});
  EXPECT_THAT(Run({"expireat", "key", absl::StrCat(INT64_MAX)}), ErrArg("expiry is out of range"));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(1));

  EXPECT_THAT(Run({"pexpireat", "key", absl::StrCat(INT64_MAX)}), ErrArg("expiry is out of range"));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(1));

  // Huge relative TTLs are silently capped to kMaxExpireDeadlineSec (~8.5 years).
  EXPECT_THAT(Run({"expire", "key", "99999999999"}), IntArg(1));
  EXPECT_EQ(CheckedInt({"ttl", "key"}), kMaxExpireDeadlineSec);

  EXPECT_THAT(Run({"pexpire", "key", absl::StrCat(int64_t{kMaxExpireDeadlineMs} * 10)}), IntArg(1));
  EXPECT_EQ(CheckedInt({"pttl", "key"}), kMaxExpireDeadlineMs);

  // Expire commands on a missing key return 0 regardless of the TTL value.
  EXPECT_THAT(Run({"del", "missing"}), IntArg(0));
  EXPECT_THAT(Run({"expire", "missing", "5"}), IntArg(0));
  EXPECT_THAT(Run({"expire", "missing", "-1"}), IntArg(0));
  EXPECT_THAT(Run({"expireat", "missing", "0"}), IntArg(0));
  EXPECT_THAT(Run({"pexpireat", "missing", "0"}), IntArg(0));
}

TEST_F(GenericFamilyTest, ExpireCap) {
  TEST_current_time_ms = 1'800'000'000'123;
  struct Case {
    vector<string_view> args;  // the command up to its expiry argument
    int64_t unit_ms;
    bool absolute;
  };
  const Case cases[] = {
      {{"expire", "key"}, 1000, false},       {{"pexpire", "key"}, 1, false},
      {{"expireat", "key"}, 1000, true},      {{"pexpireat", "key"}, 1, true},
      {{"getex", "key", "EX"}, 1000, false},  {{"getex", "key", "PX"}, 1, false},
      {{"getex", "key", "EXAT"}, 1000, true}, {{"getex", "key", "PXAT"}, 1, true}};
  const int64_t deadline = TEST_current_time_ms + kMaxExpireDeadlineMs;
  pp_->at(Shard("key", shard_set->size()))->Await([&] {
    journal::AcquireUser();
    absl::Cleanup release_journal = [] { journal::ReleaseUser(); };
    for (const auto& [args, unit_ms, absolute] : cases) {
      // One unit beyond the cap is clamped to it.
      const string value = StrCat(kMaxExpireDeadlineMs / unit_ms + 1 +
                                  (absolute ? TEST_current_time_ms / unit_ms : 0));
      vector<string_view> cmd(args);
      cmd.push_back(value);
      SCOPED_TRACE(absl::StrJoin(cmd, " "));

      ASSERT_EQ(Run({"set", "key", "val", "px", "1000"}), "OK");
      const auto lsn = journal::GetLsn();
      const RespExpr resp = Run(cmd);
      if (args[0] == "getex") {
        EXPECT_EQ(resp, "val");
      } else {
        EXPECT_THAT(resp, IntArg(1));
      }

      // Replicas receive the applied deadline; decode the borrowed bytes before yielding.
      ASSERT_EQ(journal::GetLsn(), lsn + 1);
      io::BytesSource source{journal::GetEntry(lsn)};
      JournalReader reader{&source, 0};
      journal::ParsedEntry entry;
      ASSERT_FALSE(reader.ReadEntry(&entry));
      ASSERT_EQ(entry.cmd.size(), 3);
      EXPECT_EQ(entry.cmd[0], "PEXPIREAT");
      EXPECT_EQ(entry.cmd[2], StrCat(deadline));
      EXPECT_THAT(Run({"pexpiretime", "key"}), IntArg(deadline));

      // GT compares the clamped deadline, which equals the one already set.
      if (args[0] != "getex") {
        cmd.push_back("GT");
        EXPECT_THAT(Run(cmd), IntArg(0));
      }
    }
  });
}

TEST_F(GenericFamilyTest, ExpireOptions) {
  // NX and XX are mutually exclusive
  Run({"set", "key", "val"});
  auto resp = Run({"expire", "key", "3600", "NX", "XX"});
  ASSERT_THAT(resp, ErrArg("NX and XX, GT or LT options at the same time are not compatible"));

  // GT and LT are mutually exclusive
  resp = Run({"expire", "key", "3600", "GT", "LT"});
  ASSERT_THAT(resp, ErrArg("GT and LT options at the same time are not compatible"));

  // Duplicate flags are tolerated (idempotent), like Redis.
  resp = Run({"expire", "key", "3600", "NX", "NX"});
  ASSERT_THAT(resp, IntArg(1));
  Run({"persist", "key"});

  // Unknown option -> error naming the offending token.
  resp = Run({"expire", "key", "3600", "FOO"});
  ASSERT_THAT(resp, ErrArg("Unsupported option: FOO"));

  // NX option should be added since there is no expiry
  resp = Run({"expire", "key", "3600", "NX"});
  EXPECT_THAT(resp, IntArg(1));
  resp = Run({"ttl", "key"});
  EXPECT_THAT(resp.GetInt(), 3600);

  // running again with NX option, should not change expiry
  resp = Run({"expire", "key", "42", "NX"});
  EXPECT_THAT(resp, IntArg(0));

  // given a key with no expiry
  Run({"set", "key2", "val"});
  resp = Run({"expire", "key2", "404", "XX"});
  // XX does not apply expiry since key has no existing expiry
  EXPECT_THAT(resp, IntArg(0));
  resp = Run({"ttl", "key2"});
  EXPECT_THAT(resp.GetInt(), -1);

  // GT does not apply since key has no "inf" expiry
  resp = Run({"expire", "key2", "404", "GT"});
  EXPECT_THAT(resp, IntArg(0));
  resp = Run({"ttl", "key2"});
  EXPECT_THAT(resp.GetInt(), -1);

  // LT applies
  resp = Run({"expire", "key2", "404", "LT"});
  EXPECT_THAT(resp, IntArg(1));
  resp = Run({"ttl", "key2"});
  EXPECT_THAT(resp.GetInt(), 404);

  Run({"persist", "key"});

  // set expiry to 101
  resp = Run({"expire", "key", "101"});
  EXPECT_THAT(resp, IntArg(1));

  // GT should not apply expiry since new is not greater than the current one
  resp = Run({"expire", "key", "100", "GT"});
  EXPECT_THAT(resp, IntArg(0));
  resp = Run({"ttl", "key"});
  EXPECT_THAT(resp.GetInt(), 101);

  // GT should apply expiry since new is greater than the current one
  resp = Run({"expire", "key", "102", "GT"});
  EXPECT_THAT(resp, IntArg(1));
  resp = Run({"ttl", "key"});
  EXPECT_THAT(resp.GetInt(), 102);

  // GT should not apply since expiry is smaller than current
  resp = Run({"expire", "key", "101", "GT"});
  EXPECT_THAT(resp, IntArg(0));
  resp = Run({"ttl", "key"});
  EXPECT_THAT(resp.GetInt(), 102);

  // LT should apply new expiry is smaller than current
  resp = Run({"expire", "key", "101", "LT"});
  EXPECT_THAT(resp, IntArg(1));
  resp = Run({"ttl", "key"});
  EXPECT_THAT(resp.GetInt(), 101);

  resp = Run({"expire", "key", "102", "LT"});
  EXPECT_THAT(resp, IntArg(0));
  resp = Run({"ttl", "key"});
  EXPECT_THAT(resp.GetInt(), 101);
}

TEST_F(GenericFamilyTest, ExpireAtOptions) {
  auto test_time_ms = TEST_current_time_ms;
  auto time_s = (test_time_ms + 500) / 1000;
  auto test_time_s = time_s;

  Run({"set", "key", "val"});
  // NX and XX are mutually exclusive
  auto resp = Run({"expireat", "key", "3600", "NX", "XX"});
  ASSERT_THAT(resp, ErrArg("NX and XX, GT or LT options at the same time are not compatible"));

  // GT and LT are mutually exclusive
  resp = Run({"expireat", "key", "3600", "GT", "LT"});
  ASSERT_THAT(resp, ErrArg("GT and LT options at the same time are not compatible"));

  // NX option should be added since there is no expiry
  test_time_s = time_s + 5;
  resp = Run({"expireat", "key", absl::StrCat(test_time_s), "NX"});
  EXPECT_THAT(resp, IntArg(1));
  EXPECT_EQ(test_time_s, CheckedInt({"EXPIRETIME", "key"}));

  // running again with NX option, should not change expiry
  test_time_s = time_s + 9;
  resp = Run({"expireat", "key", absl::StrCat(test_time_s), "NX"});
  EXPECT_THAT(resp, IntArg(0));

  // NX option with expired time is not accepted and so it doesn't delete the value
  resp = Run({"expireat", "key", absl::StrCat(TEST_current_time_ms / 1000 - 10), "NX"});
  EXPECT_THAT(resp, IntArg(0));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(1));

  // given a key with no expiry
  Run({"set", "key2", "val"});
  test_time_s = time_s + 9;
  resp = Run({"expireat", "key2", absl::StrCat(test_time_s), "XX"});
  // XX does not apply expiry since key has no existing expiry
  EXPECT_THAT(resp, IntArg(0));
  resp = Run({"ttl", "key2"});
  EXPECT_THAT(resp.GetInt(), -1);

  // set expiry to 101
  test_time_s = time_s + 101;
  resp = Run({"expireat", "key", absl::StrCat(test_time_s)});
  EXPECT_THAT(resp, IntArg(1));

  // GT should not apply expiry since new is not greater than the current one
  auto less_test_time_s = time_s + 99;
  resp = Run({"expireat", "key", absl::StrCat(less_test_time_s), "GT"});
  EXPECT_THAT(resp, IntArg(0));
  EXPECT_EQ(test_time_s, CheckedInt({"EXPIRETIME", "key"}));

  // GT should apply expiry since new is greater than the current one
  test_time_s = time_s + 105;
  resp = Run({"expireat", "key", absl::StrCat(test_time_s), "GT"});
  EXPECT_THAT(resp, IntArg(1));
  EXPECT_EQ(test_time_s, CheckedInt({"EXPIRETIME", "key"}));

  // LT should apply new expiry is smaller than current
  test_time_s = time_s + 101;
  resp = Run({"expireat", "key", absl::StrCat(test_time_s), "LT"});
  EXPECT_THAT(resp, IntArg(1));
  EXPECT_EQ(test_time_s, CheckedInt({"EXPIRETIME", "key"}));

  // LT should not apply expiry since new is not lesser than the current one
  auto gt_test_time_s = time_s + 102;
  resp = Run({"expireat", "key", absl::StrCat(gt_test_time_s), "LT"});
  EXPECT_THAT(resp, IntArg(0));
  EXPECT_EQ(test_time_s, CheckedInt({"EXPIRETIME", "key"}));
}

TEST_F(GenericFamilyTest, PExpireOptions) {
  // NX and XX are mutually exclusive
  Run({"set", "key", "val"});
  auto resp = Run({"pexpire", "key", "3600", "NX", "XX"});
  ASSERT_THAT(resp, ErrArg("NX and XX, GT or LT options at the same time are not compatible"));

  // GT and LT are mutually exclusive
  resp = Run({"pexpire", "key", "3600", "GT", "LT"});
  ASSERT_THAT(resp, ErrArg("GT and LT options at the same time are not compatible"));

  // NX option should be added since there is no expiry
  resp = Run({"pexpire", "key", "3600000", "NX"});
  EXPECT_THAT(resp, IntArg(1));
  resp = Run({"pttl", "key"});
  EXPECT_THAT(resp.GetInt(), 3600000);

  // running again with NX option, should not change expiry
  resp = Run({"pexpire", "key", "42", "NX"});
  EXPECT_THAT(resp, IntArg(0));

  // given a key with no expiry
  Run({"set", "key2", "val"});
  resp = Run({"pexpire", "key2", "404", "XX"});
  // XX does not apply expiry since key has no existing expiry
  EXPECT_THAT(resp, IntArg(0));
  resp = Run({"pttl", "key2"});
  EXPECT_THAT(resp.GetInt(), -1);

  // set expiry to 101
  resp = Run({"pexpire", "key", "101000"});
  EXPECT_THAT(resp, IntArg(1));

  // GT should not apply expiry since new is not greater than the current one
  resp = Run({"pexpire", "key", "100000", "GT"});
  EXPECT_THAT(resp, IntArg(0));
  resp = Run({"pttl", "key"});
  EXPECT_THAT(resp.GetInt(), 101000);

  // GT should apply expiry since new is greater than the current one
  resp = Run({"pexpire", "key", "102000", "GT"});
  EXPECT_THAT(resp, IntArg(1));
  resp = Run({"pttl", "key"});
  EXPECT_THAT(resp.GetInt(), 102000);

  // GT should not apply since expiry is smaller than current
  resp = Run({"pexpire", "key", "101000", "GT"});
  EXPECT_THAT(resp, IntArg(0));
  resp = Run({"pttl", "key"});
  EXPECT_THAT(resp.GetInt(), 102000);

  // LT should apply new expiry is smaller than current
  resp = Run({"pexpire", "key", "101000", "LT"});
  EXPECT_THAT(resp, IntArg(1));
  resp = Run({"pttl", "key"});
  EXPECT_THAT(resp.GetInt(), 101000);

  // LT should not apply since expiry is greater than current
  resp = Run({"pexpire", "key", "102000", "LT"});
  EXPECT_THAT(resp, IntArg(0));
  resp = Run({"pttl", "key"});
  EXPECT_THAT(resp.GetInt(), 101000);
}

TEST_F(GenericFamilyTest, PExpireAtOptions) {
  auto test_time_ms = TEST_current_time_ms;
  Run({"set", "key", "val"});
  // NX and XX are mutually exclusive
  auto resp = Run({"pexpireat", "key", "3600", "NX", "XX"});
  ASSERT_THAT(resp, ErrArg("NX and XX, GT or LT options at the same time are not compatible"));

  // GT and LT are mutually exclusive
  resp = Run({"pexpireat", "key", "3600", "GT", "LT"});
  ASSERT_THAT(resp, ErrArg("GT and LT options at the same time are not compatible"));

  // NX option should be added since there is no expiry
  test_time_ms = TEST_current_time_ms + 3600;
  resp = Run({"pexpireat", "key", absl::StrCat(test_time_ms), "NX"});
  EXPECT_THAT(resp, IntArg(1));
  EXPECT_EQ(test_time_ms, CheckedInt({"PEXPIRETIME", "key"}));

  // running again with NX option, should not change expiry
  test_time_ms = TEST_current_time_ms + 42000;
  resp = Run({"pexpireat", "key", absl::StrCat(test_time_ms), "NX"});
  EXPECT_THAT(resp, IntArg(0));

  // given a key with no expiry
  Run({"set", "key2", "val"});
  test_time_ms = TEST_current_time_ms + 404;
  resp = Run({"pexpireat", "key2", absl::StrCat(test_time_ms), "XX"});
  // XX does not apply expiry since key has no existing expiry
  EXPECT_THAT(resp, IntArg(0));
  resp = Run({"ttl", "key2"});
  EXPECT_THAT(resp.GetInt(), -1);

  // set expiry to 101
  test_time_ms = TEST_current_time_ms + 101;
  resp = Run({"pexpireat", "key", absl::StrCat(test_time_ms)});
  EXPECT_THAT(resp, IntArg(1));

  // GT should not apply expiry since new is not greater than the current one
  auto less_test_time_ms = TEST_current_time_ms + 100;
  resp = Run({"pexpireat", "key", absl::StrCat(less_test_time_ms), "GT"});
  EXPECT_THAT(resp, IntArg(0));
  EXPECT_EQ(test_time_ms, CheckedInt({"PEXPIRETIME", "key"}));

  // GT should apply expiry since new is greater than the current one
  test_time_ms = TEST_current_time_ms + 105;
  resp = Run({"pexpireat", "key", absl::StrCat(test_time_ms), "GT"});
  EXPECT_THAT(resp, IntArg(1));
  EXPECT_EQ(test_time_ms, CheckedInt({"PEXPIRETIME", "key"}));

  // LT should apply new expiry is smaller than current
  test_time_ms = TEST_current_time_ms + 101;
  resp = Run({"pexpireat", "key", absl::StrCat(test_time_ms), "LT"});
  EXPECT_THAT(resp, IntArg(1));
  EXPECT_EQ(test_time_ms, CheckedInt({"PEXPIRETIME", "key"}));

  // LT should not apply expiry since new is not lesser than the current one
  auto gt_test_time_ms = TEST_current_time_ms + 102;
  resp = Run({"pexpireat", "key", absl::StrCat(gt_test_time_ms), "LT"});
  EXPECT_THAT(resp, IntArg(0));
  EXPECT_EQ(test_time_ms, CheckedInt({"PEXPIRETIME", "key"}));
}

TEST_F(GenericFamilyTest, Del) {
  for (size_t i = 0; i < 1000; ++i) {
    Run({"set", StrCat("foo", i), "1"});
    Run({"set", StrCat("bar", i), "1"});
  }

  ASSERT_EQ(2000, CheckedInt({"dbsize"}));

  auto exist_fb = pp_->at(0)->LaunchFiber([&] {
    for (size_t i = 0; i < 1000; ++i) {
      int64_t resp = CheckedInt({"exists", StrCat("foo", i), StrCat("bar", i)});
      ASSERT_TRUE(2 == resp || resp == 0) << resp << " " << i;
    }
  });

  auto del_fb = pp_->at(2)->LaunchFiber([&] {
    for (size_t i = 0; i < 1000; ++i) {
      auto resp = CheckedInt({"del", StrCat("foo", i), StrCat("bar", i)});
      ASSERT_EQ(2, resp);
    }
  });

  exist_fb.Join();
  del_fb.Join();

  Run({"setex", "k1", "10", "bar"});
  Run({"del", "k1"});
}

TEST_F(GenericFamilyTest, TTL) {
  EXPECT_EQ(-2, CheckedInt({"ttl", "foo"}));
  EXPECT_EQ(-2, CheckedInt({"pttl", "foo"}));
  Run({"set", "foo", "bar"});
  EXPECT_EQ(-1, CheckedInt({"ttl", "foo"}));
  EXPECT_EQ(-1, CheckedInt({"pttl", "foo"}));
}

TEST_F(GenericFamilyTest, Exists) {
  Run({"mset", "x", "0", "y", "1"});
  auto resp = Run({"exists", "x", "y", "x"});
  EXPECT_THAT(resp, IntArg(3));
}

TEST_F(GenericFamilyTest, Touch) {
  RespExpr resp;

  Run({"mset", "x", "0", "y", "1"});
  resp = Run({"touch", "x", "y", "x"});
  EXPECT_THAT(resp, IntArg(3));

  resp = Run({"touch", "z", "x", "w"});
  EXPECT_THAT(resp, IntArg(1));
}

TEST_F(GenericFamilyTest, ShardPlacementOfTestKeys) {
  ASSERT_EQ(shard_set->size(), 2u);
  EXPECT_EQ(Shard(kShard0Key, shard_set->size()), 0u);
  EXPECT_EQ(Shard(kShard0AltKey, shard_set->size()), 0u);
  EXPECT_EQ(Shard(kShard1Key, shard_set->size()), 1u);
  EXPECT_EQ(Shard(kShard1AltKey, shard_set->size()), 1u);
  EXPECT_EQ(Shard(kShard1AltKey2, shard_set->size()), 1u);
}

TEST_F(GenericFamilyTest, Rename) {
  RespExpr resp;
  string dest_val(32, 'z');
  string src_val(32, 'x');

  resp = Run({"mset", kShard1Key, src_val, kShard0Key, dest_val});
  ASSERT_EQ(resp, "OK");
  ASSERT_EQ(2, last_cmd_dbg_info_.shards_count);

  resp = Run({"rename", kShard0AltKey, kShard0Key});
  ASSERT_THAT(resp, ErrArg("no such key"));

  resp = Run({"rename", kShard1Key, kShard0Key});
  ASSERT_EQ(resp, "OK");

  int64_t val = CheckedInt({"get", kShard1Key});
  ASSERT_EQ(kint64min, val);

  ASSERT_EQ(src_val, Run({"get", kShard0Key}));

  EXPECT_EQ(CheckedInt({"exists", kShard1Key, kShard0Key}), 1);

  const char* keys[2] = {kShard0Key, kShard1Key};

  auto ren_fb = pp_->at(0)->LaunchFiber([&] {
    for (size_t i = 0; i < 200; ++i) {
      int j = i % 2;
      auto resp = Run({"rename", keys[j], keys[1 - j]});
      ASSERT_EQ(resp, "OK");
    }
  });

  auto exist_fb = pp_->at(2)->LaunchFiber([&] {
    for (size_t i = 0; i < 300; ++i) {
      ASSERT_EQ(1, CheckedInt({"exists", kShard1Key, kShard0Key}));
    }
  });

  exist_fb.Join();
  ren_fb.Join();
}

TEST_F(GenericFamilyTest, RenameList) {
  const char* kSourceKey = kShard1AltKey;  // b (shard 1)

  for (string_view dest :
       {string_view{kShard0AltKey}, string_view{kShard1Key}, string_view{kShard1AltKey2}}) {
    EXPECT_EQ(1, CheckedInt({"lpush", kSourceKey, "elem"}));

    Metrics metrics = GetMetrics();

    size_t list_usage = metrics.db_stats[0].memory_usage_by_type[OBJ_LIST];
    size_t string_usage = metrics.db_stats[0].memory_usage_by_type[OBJ_STRING];
    ASSERT_GT(list_usage, 0);
    ASSERT_EQ(string_usage, 0);

    auto resp = Run({"rename", kSourceKey, dest});
    ASSERT_EQ(resp, "OK");

    if (dest == string_view{kShard0AltKey}) {
      ASSERT_EQ(2, last_cmd_dbg_info_.shards_count);
    } else {
      ASSERT_EQ(1, last_cmd_dbg_info_.shards_count);
    }

    metrics = GetMetrics();
    size_t list_usage_after = metrics.db_stats[0].memory_usage_by_type[OBJ_LIST];
    string_usage = metrics.db_stats[0].memory_usage_by_type[OBJ_STRING];
    ASSERT_EQ(list_usage_after, list_usage);
    ASSERT_EQ(string_usage, 0);

    EXPECT_EQ(0, CheckedInt({"del", kSourceKey}));
    EXPECT_EQ(1, CheckedInt({"del", dest}));
  }
}

TEST_F(GenericFamilyTest, RenameBinary) {
  const char kKey1[] = "\x01\x02\x03\x04";
  const char kKey2[] = "\x05\x06\x07\x08";

  Run({"set", kKey1, "bar"});
  Run({"rename", kKey1, kKey2});
  EXPECT_THAT(Run({"get", kKey1}), ArgType(RespExpr::NIL));
  EXPECT_EQ(Run({"get", kKey2}), "bar");
}

TEST_F(GenericFamilyTest, RenameNx) {
  // Set two keys
  string b_val(32, 'b');
  string x_val(32, 'x');
  Run({"mset", "x", x_val, "b", b_val});

  ASSERT_THAT(Run({"renamenx", "z", "b"}), ErrArg("no such key"));
  ASSERT_THAT(Run({"renamenx", "x", "b"}), IntArg(0));  // b already exists
  ASSERT_THAT(Run({"renamenx", "x", "y"}), IntArg(1));
  ASSERT_EQ(Run({"get", "y"}), x_val);
  ASSERT_THAT(Run({"renamenx", "y", "y"}), IntArg(0));
}

TEST_F(GenericFamilyTest, RenameSameName) {
  const char kKey[] = "key";

  ASSERT_THAT(Run({"rename", kKey, kKey}), ErrArg("no such key"));

  ASSERT_EQ(Run({"set", kKey, "value"}), "OK");
  EXPECT_EQ(Run({"rename", kKey, kKey}), "OK");
}

TEST_F(GenericFamilyTest, RenameSameShard) {
  num_threads_ = 1;
  ResetService();

  ASSERT_EQ(Run({"set", "x", "value"}), "OK");
  ASSERT_EQ(Run({"set", "y", "value"}), "OK");
  EXPECT_EQ(Run({"rename", "x", "y"}), "OK");
}

TEST_F(GenericFamilyTest, RenameCmsNanCrash) {
  num_threads_ = 2;
  ResetService();

  // With 2 shards (XXH64 seed 120577240643): myset -> shard 0, dst -> shard 1.
  // NaN must be rejected: !(NaN > 0 && NaN < 1) is true for both checks.
  // Before the fix, NaN bypassed <= 0 / >= 1 guards (NaN comparisons are always
  // false), creating a CMS with width=0 and depth=0.  The subsequent cross-shard
  // RENAME triggered Renamer::FinalizeRename -> DeserializeDest -> ReadCMS,
  // which rejected width==0 -> INVALID_VALUE -> DFATAL (SIGABRT in debug builds).
  EXPECT_THAT(Run({"cms.initbyprob", "myset", "NaN", "NaN"}), ErrArg("between 0 and 1"));
  EXPECT_THAT(Run({"exists", "myset"}), IntArg(0));
  EXPECT_THAT(Run({"rename", "myset", "dst"}), ErrArg("no such key"));
}

TEST_F(GenericFamilyTest, Stick) {
  // check stick returns zero on non-existent keys
  ASSERT_THAT(Run({"stick", "a", "b"}), IntArg(0));

  for (auto key : {"a", "b", "c", "d"}) {
    Run({"set", key, "."});
  }

  // check stick is applied only once
  ASSERT_THAT(Run({"stick", "a", "b"}), IntArg(2));
  ASSERT_THAT(Run({"stick", "a", "b"}), IntArg(0));
  ASSERT_THAT(Run({"stick", "a", "c"}), IntArg(1));
  ASSERT_THAT(Run({"stick", "b", "d"}), IntArg(1));
  ASSERT_THAT(Run({"stick", "c", "d"}), IntArg(0));

  // check stickyness persists during writes
  Run({"set", "a", "new"});
  ASSERT_THAT(Run({"stick", "a"}), IntArg(0));

  Run({"append", "a", "-value"});
  ASSERT_THAT(Run({"stick", "a"}), IntArg(0));

  // check rename persists stickyness
  Run({"rename", "a", "k"});
  ASSERT_THAT(Run({"stick", "k"}), IntArg(0));

  // check rename persists stickyness on multiple shards
  Run({"del", kShard0Key});

  string dest_val(32, 'z');
  string src_val(32, 'x');

  Run({"mset", kShard0Key, dest_val, kShard1Key, src_val});
  ASSERT_EQ(2, last_cmd_dbg_info_.shards_count);

  Run({"stick", kShard1Key});
  Run({"rename", kShard1Key, kShard0Key});
  ASSERT_THAT(Run({"stick", kShard0Key}), IntArg(0));
}

TEST_F(GenericFamilyTest, Move) {
  // Check MOVE returns 0 on non-existent keys
  ASSERT_THAT(Run({"move", "a", "1"}), IntArg(0));

  // Check MOVE catches non-existent database indices
  ASSERT_THAT(Run({"move", "a", "-1"}), ArgType(RespExpr::ERROR));
  ASSERT_THAT(Run({"move", "a", "100500"}), ArgType(RespExpr::ERROR));

  // Check MOVE moves value & expiry & stickyness
  Run({"set", "a", "test"});
  Run({"expire", "a", "1000"});
  Run({"stick", "a"});
  ASSERT_THAT(Run({"move", "a", "1"}), IntArg(1));
  Run({"select", "1"});
  ASSERT_THAT(Run({"get", "a"}), "test");
  ASSERT_THAT(Run({"ttl", "a"}), testing::Not(IntArg(-1)));
  ASSERT_THAT(Run({"stick", "a"}), IntArg(0));

  // Check MOVE doesn't move if key exists
  Run({"select", "1"});
  Run({"set", "a", "test"});
  Run({"select", "0"});
  Run({"set", "a", "another test"});
  ASSERT_THAT(Run({"move", "a", "1"}), IntArg(0));  // exists from test case above
  Run({"select", "1"});
  ASSERT_THAT(Run({"get", "a"}), "test");

  // Check MOVE awakes blocking operations
  auto fb_blpop = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
    Run({"select", "1"});
    auto resp = Run({"blpop", "l", "0"});
    ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
    EXPECT_THAT(resp.GetVec(), ElementsAre("l", "TestItem"));
  });

  WaitUntilLocked(1, "l");

  pp_->at(1)->Await([&] {
    Run({"select", "0"});
    Run({"lpush", "l", "TestItem"});
    Run({"move", "l", "1"});
  });

  fb_blpop.Join();
}

TEST_F(GenericFamilyTest, MoveDestinationInsertionFailure) {
  struct RejectInsert : DbSlice::ChangeConsumerInterface {
    DbSlice* slice = nullptr;
    DbIndex target = 1;
    bool throws = false;
    unsigned calls = 0;

    void OnChange(DbIndex db, const ChangeReq&) override {
      if (db != target)
        return;
      ++calls;
      if (throws)
        throw std::bad_alloc{};
      slice->UpdateMemoryParams(-1, 0);
    }
  } reject;
  struct CountMoves : journal::JournalConsumerInterface {
    unsigned count = 0;
    void ConsumeJournalChange(const journal::JournalChangeItem& item) override {
      count += item.cmd == "MOVE";
    }
    void ThrottleIfNeeded() override {
    }
  } moves;

  ShardId sid = Shard("k", shard_set->size());
  uint32_t consumer_id = StartJournalWithConsumer(&moves, sid);
  auto cleanup = absl::MakeCleanup(
      [&] { shard_set->Await(sid, [&] { journal::UnregisterConsumer(consumer_id); }); });

  for (string_view type : {"string", "hash", "list"}) {
    for (DbIndex source : {0, 1}) {
      for (bool throws : {false, true}) {
        SCOPED_TRACE(StrCat(type, " source=", source, " throws=", throws));
        Run({"SELECT", "0"});
        Run({"FLUSHALL", "SYNC"});
#ifdef WITH_SEARCH
        if (type == "hash") {
          Run({"FT.DROPINDEX", "idx"});
          ASSERT_EQ(Run({"FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "field", "TEXT"}), "OK");
        }
#endif
        string source_str = StrCat(source), target_str = StrCat(1 - source);
        Run({"SELECT", source_str});
        if (type == "string")
          ASSERT_EQ(Run({"SET", "k", "v"}), "OK");
        else if (type == "hash")
          ASSERT_EQ(Run({"HSET", "k", "field", "value"}), 1);
        else
          ASSERT_EQ(Run({"RPUSH", "k", "v"}), 1);
        ASSERT_EQ(Run({"PEXPIRE", "k", "100000"}), 1);
        ASSERT_EQ(Run({"STICK", "k"}), 1);
        string value = Run({"DUMP", "k"}).GetString();
        int64_t deadline = Run({"PEXPIRETIME", "k"}).GetInt().value();
        reject.target = 1 - source;
        reject.throws = throws;
        reject.calls = 0;
        shard_set->Await(sid, [&] {
          reject.slice = &namespaces->GetDefaultNamespace().GetDbSlice(sid);
          EngineShard::tlocal()->shard_lock()->Acquire(IntentLock::EXCLUSIVE);
          reject.slice->RegisterOnChange(&reject);
          EngineShard::tlocal()->shard_lock()->Release(IntentLock::EXCLUSIVE);
          moves.count = 0;
        });
        auto reply = Run({"MOVE", "k", target_str});
        shard_set->Await(sid, [&] {
          EXPECT_TRUE(reject.slice->UnregisterOnChange(&reject));
          reject.slice->UpdateMemoryParams(INT64_MAX / 2, 0);
        });
        ASSERT_EQ(reject.calls, 1u);
        unsigned journal_count = moves.count;
        bool error_reply = testing::Matches(ErrArg("Out of memory"))(reply);
        bool state_preserved =
            Run({"DUMP", "k"}) == value && Run({"PEXPIRETIME", "k"}).GetInt().value() == deadline;
        bool sticky = shard_set->Await(sid, [&] {
          auto it = reject.slice->GetDBTable(source)->prime.Find("k");
          return IsValid(it) && it->first.IsSticky();
        });
        Run({"SELECT", target_str});
        state_preserved &= Run({"EXISTS", "k"}).GetInt().value() == 0 && sticky;
#ifdef WITH_SEARCH
        if (type == "hash") {
          Run({"SELECT", "0"});
          state_preserved &= Run({"FT.SEARCH", "idx", "value"}).GetVec()[0].GetInt().value() ==
                             (source == 0 ? 1 : 0);
        }
#endif
        ASSERT_TRUE(state_preserved && error_reply && journal_count == 0);
      }
    }
  }
}

TEST_F(GenericFamilyTest, MoveUpdatesMemoryAccounting) {
  EXPECT_EQ(1, CheckedInt({"lpush", "list", "elem"}));

  Metrics metrics = GetMetrics();
  size_t list_usage = metrics.db_stats[0].memory_usage_by_type[OBJ_LIST];
  ASSERT_GT(list_usage, 0);

  EXPECT_THAT(Run({"move", "list", "1"}), IntArg(1));

  metrics = GetMetrics();
  EXPECT_EQ(metrics.db_stats[0].memory_usage_by_type[OBJ_LIST], 0u);
  EXPECT_EQ(metrics.db_stats[1].memory_usage_by_type[OBJ_LIST], list_usage);
}

using testing::AnyOf;
using testing::Each;
using testing::StartsWith;

TEST_F(GenericFamilyTest, Scan) {
  for (unsigned i = 0; i < 10; ++i)
    Run({"set", absl::StrCat("key", i), "bar"});

  for (unsigned i = 0; i < 10; ++i)
    Run({"set", absl::StrCat("str", i), "bar"});

  for (unsigned i = 0; i < 10; ++i)
    Run({"sadd", absl::StrCat("set", i), "bar"});

  for (unsigned i = 0; i < 10; ++i)
    Run({"zadd", absl::StrCat("zset", i), "0", "bar"});

  auto resp = Run({"scan", "0", "count", "20", "type", "string"});
  EXPECT_THAT(resp, ArrLen(2));
  auto vec = StrArray(resp.GetVec()[1]);
  EXPECT_GT(vec.size(), 10);
  EXPECT_THAT(vec, Each(AnyOf(StartsWith("str"), StartsWith("key"))));

  resp = Run({"scan", "0", "count", "20", "match", "zset*"});
  vec = StrArray(resp.GetVec()[1]);
  EXPECT_EQ(10, vec.size());
  EXPECT_THAT(vec, Each(StartsWith("zset")));

  EXPECT_THAT(Run({"scan", "0", "count"}), ErrArg("syntax error"));
  EXPECT_THAT(Run({"scan", "0", "count", "not-a-number"}), ErrArg("value is not an integer"));
  EXPECT_THAT(Run({"scan", "0", "type", "not-a-type"}), ErrArg("syntax error"));
  EXPECT_THAT(Run({"scan", "0", "NOVALUES"}), ErrArg("syntax error"));

  // COUNT is a size_t hint: values above UINT32_MAX must still parse.
  resp = Run({"scan", "0", "count", "5000000000"});
  EXPECT_THAT(resp, ArrLen(2));

  Run({"flushdb"});

  Run({"set", "", "foo"});
  Run({"set", "bar", "1"});
  resp = Run({"keys", "*"});
  EXPECT_THAT(resp, RespArray(ElementsAre("bar", "")));
  resp = Run({"keys", ""});
  EXPECT_THAT(resp, RespElementsAre(""));
}

TEST_F(GenericFamilyTest, ScanWithAttr) {
  Run({"set", "hello", "world"});
  Run({"set", "foo", "bar"});

  Run({"expire", "hello", "1000"});

  auto resp = Run({"scan", "0", "attr", "v"});
  auto vec = StrArray(resp.GetVec()[1]);
  ASSERT_EQ(1, vec.size());
  EXPECT_EQ(vec[0], "hello");

  resp = Run({"scan", "0", "attr", "p"});
  vec = StrArray(resp.GetVec()[1]);
  ASSERT_EQ(1, vec.size());
  EXPECT_EQ(vec[0], "foo");

  // before run get "foo", scan with a attr should return "hello", because set "hello" expire before
  resp = Run({"scan", "0", "attr", "a"});
  vec = StrArray(resp.GetVec()[1]);
  ASSERT_EQ(1, vec.size());
  EXPECT_EQ(vec[0], "hello");

  // before run get "foo", scan with a attr should return "foo"
  resp = Run({"scan", "0", "attr", "u"});
  vec = StrArray(resp.GetVec()[1]);
  ASSERT_EQ(1, vec.size());
  EXPECT_EQ(vec[0], "foo");

  ASSERT_THAT(Run({"get", "foo"}), "bar");

  // after run get "foo", scan with a attr should return "foo" and "hello"
  resp = Run({"scan", "0", "attr", "a"});
  vec = StrArray(resp.GetVec()[1]);
  ASSERT_EQ(2, vec.size());

  // after run get "foo", scan with a attr should return empty set
  resp = Run({"scan", "0", "attr", "u"});
  vec = StrArray(resp.GetVec()[1]);
  ASSERT_EQ(0, vec.size());
}

TEST_F(GenericFamilyTest, ScanExpiredButPaused) {
  absl::Cleanup unpause = [this] { Run({"client", "unpause"}); };
  Run({"set", "hello", "world"});

  Run({"expire", "hello", "1"});
  Run({"CLIENT", "PAUSE", "5000", "WRITE"});
  {
    const auto resp = Run({"scan", "0", "attr", "v"});
    const auto vec = StrArray(resp.GetVec()[1]);
    EXPECT_THAT(vec, ElementsAre("hello"));
    EXPECT_THAT(Run({"keys", "*"}), RespElementsAre("hello"));
  }

  AdvanceTime(2000);
  {
    const auto resp = Run({"scan", "0", "attr", "v"});
    ASSERT_TRUE(StrArray(resp.GetVec()[1]).empty());
    EXPECT_THAT(Run({"keys", "*"}), RespElementsAre());
  }
}

TEST(ScanResultTest, AppendBufferAndOwnership) {
  ScanResult result{numeric_limits<size_t>::max()};
  string member = "member";
  memcpy(result.AppendBuffer(member.size()), member.data(), member.size());
  member = "changed";
  EXPECT_EQ(result[0], "member");

  const string binary("x\0\xff", 3);
  memcpy(result.AppendBuffer(binary.size()), binary.data(), binary.size());
  EXPECT_EQ(result[1], binary);
  char* empty = result.AppendBuffer(0);
  EXPECT_EQ(result.size(), 3u);
  EXPECT_TRUE(result[2].empty());

  result.UndoAppend(empty);
  EXPECT_EQ(result.size(), 2u);
  EXPECT_EQ(result[0], "member");
  EXPECT_EQ(result[1], binary);
}

TEST(ScanResultTest, GrowthMoveAndPop) {
  ScanResult result{1};
  const array<string, 8> entries = {
      "first", "", string("x\0y", 3), string(511, 'a'), string(512, 'b'), string(1 << 20, 'c'),
      "tail",  ""};
  for (const auto& entry : entries) {
    // Undo each entry once before retaining it, including small entries after overflow.
    char* buffer = result.AppendBuffer(entry.size());
    memcpy(buffer, entry.data(), entry.size());
    result.UndoAppend(buffer);
    memcpy(result.AppendBuffer(entry.size()), entry.data(), entry.size());
  }

  auto moved = std::move(result);
  ASSERT_EQ(moved.size(), entries.size());
  // Small entries stay packed after large ones; indexing follows packed then overflow storage.
  const array<size_t, 8> order = {0, 1, 2, 3, 6, 7, 4, 5};
  for (size_t i = 0; i < order.size(); ++i)
    EXPECT_EQ(moved[i], entries[order[i]]);
}

TEST_F(GenericFamilyTest, ScanResultBuffer) {
  // Exercise SCAN and KEYS buffer growth, empty/integer/binary keys, and oversized replies.
  StringVec keys = {"", "42", string("binary\0\xff", 8), "keep:" + string(1 << 20, 'x')};
  for (unsigned i = 0; i < 128; ++i) {
    keys.push_back(
        StrCat(i % 2 ? "keep:" : "drop:", i, ":", string(8192 + i, i % 3 ? 'a' : '\xff')));
  }
  for (const auto& key : keys)
    ASSERT_EQ(Run({"set", key, "value"}), "OK");

  ASSERT_THAT(Run({"expire", keys.back(), "1000"}), IntArg(1));
  ASSERT_EQ(Run({"set", string(64, 'a'), "value", "px", "1"}), "OK");
  AdvanceTime(1);

  for (string_view pattern : {"*", "keep:*", "missing:*"}) {
    SCOPED_TRACE(pattern);
    StringVec expected;
    for (const auto& key : keys) {
      if (pattern == "*" || (pattern == "keep:*" && key.starts_with("keep:")))
        expected.push_back(key);
    }

    auto keys_resp = Run({"keys", pattern});
    ASSERT_THAT(keys_resp, ArrLen(expected.size()));
    EXPECT_THAT(StrArray(keys_resp), UnorderedElementsAreArray(expected));

    string cursor = "0";
    StringVec actual;
    do {
      // A huge COUNT must not cause an equally huge eager allocation.
      auto resp = Run({"scan", cursor, "count", "5000000000", "match", pattern});
      ASSERT_THAT(resp, ArrLen(2));
      cursor = resp.GetVec()[0].GetString();
      auto batch = StrArray(resp.GetVec()[1]);
      actual.insert(actual.end(), make_move_iterator(batch.begin()),
                    make_move_iterator(batch.end()));
    } while (cursor != "0");
    EXPECT_THAT(actual, UnorderedElementsAreArray(expected));
  }
  EXPECT_THAT(Run({"dbsize"}), IntArg(keys.size()));
}

TEST_F(GenericFamilyTest, ScanMallocSize) {
  Run({"set", "k1", string(1000, 'a')});
  Run({"set", "k2", string(500, 'b')});
  Run({"set", "k3", string(15, 'c')});

  auto resp = Run({"scan", "0", "MINMSZ", "15"});
  EXPECT_THAT(resp.GetVec()[1], RespArray(UnorderedElementsAre("k1", "k2")));
  resp = Run({"scan", "0", "MINMSZ", "500"});
  EXPECT_THAT(resp.GetVec()[1], RespArray(UnorderedElementsAre("k1")));
}

TEST_F(GenericFamilyTest, Sort) {
  // Test list sort with params
  Run({"del", "list-1"});
  Run({"lpush", "list-1", "3.5", "1.2", "10.1", "2.20", "200"});
  // numeric
  ASSERT_THAT(Run({"sort", "list-1"}).GetVec(), ElementsAre("1.2", "2.20", "3.5", "10.1", "200"));
  // string
  ASSERT_THAT(Run({"sort", "list-1", "ALPHA"}).GetVec(),
              ElementsAre("1.2", "10.1", "2.20", "200", "3.5"));
  // desc numeric
  ASSERT_THAT(Run({"sort", "list-1", "DESC"}).GetVec(),
              ElementsAre("200", "10.1", "3.5", "2.20", "1.2"));
  // desc strig
  ASSERT_THAT(Run({"sort", "list-1", "DESC", "ALPHA"}).GetVec(),
              ElementsAre("3.5", "200", "2.20", "10.1", "1.2"));
  // ASC/DESC are not mutually exclusive — last one wins (matches Redis behavior).
  ASSERT_THAT(Run({"sort", "list-1", "DESC", "ASC"}).GetVec(),
              ElementsAre("1.2", "2.20", "3.5", "10.1", "200"));
  ASSERT_THAT(Run({"sort", "list-1", "ASC", "DESC"}).GetVec(),
              ElementsAre("200", "10.1", "3.5", "2.20", "1.2"));
  // limits
  ASSERT_THAT(Run({"sort", "list-1", "LIMIT", "0", "5"}).GetVec(),
              ElementsAre("1.2", "2.20", "3.5", "10.1", "200"));
  ASSERT_THAT(Run({"sort", "list-1", "LIMIT", "0", "10"}).GetVec(),
              ElementsAre("1.2", "2.20", "3.5", "10.1", "200"));
  ASSERT_THAT(Run({"sort", "list-1", "LIMIT", "2", "2"}).GetVec(), ElementsAre("3.5", "10.1"));
  ASSERT_THAT(Run({"sort", "list-1", "LIMIT", "1", "1"}), RespElementsAre("2.20"));
  ASSERT_THAT(Run({"sort", "list-1", "LIMIT", "4", "2"}), RespElementsAre("200"));
  ASSERT_THAT(Run({"sort", "list-1", "LIMIT", "5", "2"}), ArrLen(0));
  // limits desc
  ASSERT_THAT(Run({"sort", "list-1", "DESC", "LIMIT", "0", "5"}).GetVec(),
              ElementsAre("200", "10.1", "3.5", "2.20", "1.2"));
  ASSERT_THAT(Run({"sort", "list-1", "DESC", "LIMIT", "2", "2"}).GetVec(),
              ElementsAre("3.5", "2.20"));
  ASSERT_THAT(Run({"sort", "list-1", "DESC", "LIMIT", "1", "1"}), RespElementsAre("10.1"));
  ASSERT_THAT(Run({"sort", "list-1", "DESC", "LIMIT", "5", "2"}), ArrLen(0));

  // Test set sort
  Run({"del", "set-1"});
  Run({"sadd", "set-1", "5.3", "4.4", "60", "99.9", "100", "9"});
  ASSERT_THAT(Run({"sort", "set-1"}).GetVec(), ElementsAre("4.4", "5.3", "9", "60", "99.9", "100"));
  ASSERT_THAT(Run({"sort", "set-1", "ALPHA"}).GetVec(),
              ElementsAre("100", "4.4", "5.3", "60", "9", "99.9"));
  ASSERT_THAT(Run({"sort", "set-1", "DESC"}).GetVec(),
              ElementsAre("100", "99.9", "60", "9", "5.3", "4.4"));
  ASSERT_THAT(Run({"sort", "set-1", "DESC", "ALPHA"}).GetVec(),
              ElementsAre("99.9", "9", "60", "5.3", "4.4", "100"));

  // Test intset sort
  Run({"del", "intset-1"});
  Run({"sadd", "intset-1", "5", "4", "3", "2", "1"});
  ASSERT_THAT(Run({"sort", "intset-1"}).GetVec(), ElementsAre("1", "2", "3", "4", "5"));

  // Test sorted set sort
  Run({"del", "zset-1"});
  Run({"zadd", "zset-1", "0", "3.3", "0", "30.1", "0", "8.2"});
  ASSERT_THAT(Run({"sort", "zset-1"}).GetVec(), ElementsAre("3.3", "8.2", "30.1"));
  ASSERT_THAT(Run({"sort", "zset-1", "ALPHA"}).GetVec(), ElementsAre("3.3", "30.1", "8.2"));
  ASSERT_THAT(Run({"sort", "zset-1", "DESC"}).GetVec(), ElementsAre("30.1", "8.2", "3.3"));
  ASSERT_THAT(Run({"sort", "zset-1", "DESC", "ALPHA"}).GetVec(), ElementsAre("8.2", "30.1", "3.3"));

  // Test sort with non existent key
  Run({"del", "list-2"});
  ASSERT_THAT(Run({"sort", "list-2"}), ArrLen(0));

  // Test not convertible to double
  Run({"lpush", "list-2", "NOTADOUBLE"});
  ASSERT_THAT(Run({"sort", "list-2"}), ErrArg("One or more scores can't be converted into double"));

  Run({"set", "foo", "bar"});
  ASSERT_THAT(Run({"sort", "foo"}), ErrArg("WRONGTYPE "));

  Run({"rpush", "list-3", ""});
  ASSERT_THAT(Run({"sort", "list-3"}), RespElementsAre(""));

  Run({"rpush", "list-3", "2", "0", "", "-0.14", "0.12", "-0", "-123123", "7654"});
  ASSERT_THAT(Run({"sort", "list-3"}).GetVec(),
              ElementsAre("-123123", "-0.14", "", "", "-0", "0", "0.12", "2", "7654"));

  Run({"rpush", "NANvalue", "nan"});
  ASSERT_THAT(Run({"sort", "NANvalue"}),
              ErrArg("One or more scores can't be converted into double"));
}

TEST_F(GenericFamilyTest, SortBug3636) {
  Run({"RPUSH", "foo", "1.100000023841858", "1.100000023841858", "1.100000023841858", "-15710",
       "1.100000023841858", "1.100000023841858", "1.100000023841858", "-15710", "-15710",
       "1.100000023841858", "-15710", "-15710", "-15710", "-15710", "1.100000023841858", "-15710",
       "-15710"});
  auto resp = Run({"SORT", "foo", "desc", "alpha"});
  ASSERT_THAT(resp, ArrLen(17));
}

TEST_F(GenericFamilyTest, SortStore) {
  // Test list sort with params
  Run({"del", "list-1"});
  Run({"del", "list-2"});
  Run({"lpush", "list-1", "3.5", "1.2", "10.1", "2.20", "200"});
  // numeric
  auto resp = Run({"sort", "list-1", "store", "list-2"});
  EXPECT_EQ(5, resp.GetInt());
  ASSERT_THAT(Run({"lrange", "list-2", "0", "-1"}).GetVec(),
              ElementsAre("1.2", "2.20", "3.5", "10.1", "200"));

  // string
  resp = Run({"sort", "list-1", "ALPHA", "store", "list-2"});
  EXPECT_EQ(5, resp.GetInt());
  ASSERT_THAT(Run({"lrange", "list-2", "0", "-1"}).GetVec(),
              ElementsAre("1.2", "10.1", "2.20", "200", "3.5"));

  // desc numeric
  resp = Run({"sort", "list-1", "DESC", "store", "list-2"});
  EXPECT_EQ(5, resp.GetInt());
  ASSERT_THAT(Run({"lrange", "list-2", "0", "-1"}).GetVec(),
              ElementsAre("200", "10.1", "3.5", "2.20", "1.2"));

  // desc string
  resp = Run({"sort", "list-1", "ALPHA", "DESC", "store", "list-2"});
  EXPECT_EQ(5, resp.GetInt());
  ASSERT_THAT(Run({"lrange", "list-2", "0", "-1"}).GetVec(),
              ElementsAre("3.5", "200", "2.20", "10.1", "1.2"));

  // limits
  resp = Run({"sort", "list-1", "LIMIT", "0", "5", "store", "list-2"});
  EXPECT_EQ(5, resp.GetInt());
  ASSERT_THAT(Run({"lrange", "list-2", "0", "-1"}).GetVec(),
              ElementsAre("1.2", "2.20", "3.5", "10.1", "200"));
  resp = Run({"sort", "list-1", "LIMIT", "0", "10", "store", "list-2"});
  EXPECT_EQ(5, resp.GetInt());
  ASSERT_THAT(Run({"lrange", "list-2", "0", "-1"}).GetVec(),
              ElementsAre("1.2", "2.20", "3.5", "10.1", "200"));
  resp = Run({"sort", "list-1", "LIMIT", "2", "2", "store", "list-2"});
  EXPECT_EQ(2, resp.GetInt());
  ASSERT_THAT(Run({"lrange", "list-2", "0", "-1"}).GetVec(), ElementsAre("3.5", "10.1"));
  resp = Run({"sort", "list-1", "LIMIT", "1", "1", "store", "list-2"});
  EXPECT_EQ(1, resp.GetInt());
  ASSERT_THAT(Run({"lrange", "list-2", "0", "-1"}), RespElementsAre("2.20"));
  resp = Run({"sort", "list-1", "LIMIT", "4", "2", "store", "list-2"});
  EXPECT_EQ(1, resp.GetInt());
  ASSERT_THAT(Run({"lrange", "list-2", "0", "-1"}), RespElementsAre("200"));
  resp = Run({"sort", "list-1", "LIMIT", "5", "2", "store", "list-2"});
  EXPECT_EQ(0, resp.GetInt());
  ASSERT_THAT(Run({"lrange", "list-2", "0", "-1"}), ArrLen(0));

  // Test set sort
  Run({"del", "set-1"});
  Run({"del", "list-3"});
  Run({"sadd", "set-1", "5.3", "4.4", "60", "99.9", "100", "9"});
  resp = Run({"sort", "set-1", "store", "list-3"});
  EXPECT_EQ(6, resp.GetInt());
  ASSERT_THAT(Run({"lrange", "list-3", "0", "-1"}).GetVec(),
              ElementsAre("4.4", "5.3", "9", "60", "99.9", "100"));

  // Test sorted set sort
  Run({"del", "zset-1"});
  Run({"del", "list-4"});
  Run({"zadd", "zset-1", "0", "3.3", "0", "30.1", "0", "8.2"});
  resp = Run({"sort", "zset-1", "store", "list-4"});
  EXPECT_EQ(3, resp.GetInt());
  ASSERT_THAT(Run({"lrange", "list-4", "0", "-1"}).GetVec(), ElementsAre("3.3", "8.2", "30.1"));

  // Same key overwrite.
  Run({"del", "list-1"});
  Run({"del", "list-2"});
  Run({"lpush", "list-1", "3.5", "1.2", "10.1", "2.20", "200"});
  resp = Run({"sort", "list-1", "store", "list-1"});
  EXPECT_EQ(5, resp.GetInt());
  ASSERT_THAT(Run({"lrange", "list-1", "0", "-1"}).GetVec(),
              ElementsAre("1.2", "2.20", "3.5", "10.1", "200"));

  // Check that the keys should not expire after some time.
  Run({"del", "list-1"});
  Run({"del", "list-2"});
  Run({"lpush", "list-1", "3.5", "1.2", "10.1", "2.20", "200"});
  Run({"sort", "list-1", "store", "list-2"});
  AdvanceTime(5000);
  ASSERT_THAT(Run({"lrange", "list-2", "0", "-1"}).GetVec(),
              ElementsAre("1.2", "2.20", "3.5", "10.1", "200"));
}

// Regression test for SORT ... STORE with empty result must delete destination key,
// not leave an empty list which crashes SAVE (DFATAL in rdb_save.cc).
TEST_F(GenericFamilyTest, SortStoreEmptyResult) {
  Run({"lpush", "list-src", "3", "1", "2"});

  // LIMIT offset beyond list length -> empty result
  auto resp = Run({"sort", "list-src", "LIMIT", "10", "5", "store", "dest"});
  EXPECT_EQ(0, resp.GetInt());
  EXPECT_EQ(0, Run({"exists", "dest"}).GetInt()) << "empty SORT STORE must not leave a key";

  // LIMIT count=0 -> empty result
  Run({"set", "dest", "old"});  // pre-existing key should be deleted
  resp = Run({"sort", "list-src", "LIMIT", "0", "0", "store", "dest"});
  EXPECT_EQ(0, resp.GetInt());
  EXPECT_EQ(0, Run({"exists", "dest"}).GetInt()) << "empty SORT STORE must delete existing key";
}

TEST_F(GenericFamilyTest, SortStoreNotLastOption) {
  // STORE may appear anywhere among the options; the destination must still be a transaction
  // key, otherwise a cross-shard destination is silently never written.
  Run({"rpush", "src", "b", "a", "c"});
  for (string_view dst : {"d1", "d2", "d3", "d4", "d5", "d6", "d7", "d8"}) {  // spans all shards
    Run({"set", dst, "old"});
    EXPECT_THAT(Run({"sort", "src", "store", dst, "alpha"}), IntArg(3)) << dst;
    EXPECT_THAT(Run({"lrange", dst, "0", "-1"}), RespArray(ElementsAre("a", "b", "c"))) << dst;
    EXPECT_THAT(Run({"sort", "src", "alpha", "limit", "0", "2", "store", dst, "desc"}), IntArg(2))
        << dst;
    EXPECT_THAT(Run({"lrange", dst, "0", "-1"}), RespArray(ElementsAre("c", "b"))) << dst;
  }
}

TEST_F(GenericFamilyTest, SortStoreMissingSource) {
  // A missing source still overwrites (i.e. deletes) the destination and replies with 0.
  Run({"rpush", "dst", "1", "2", "3"});
  EXPECT_THAT(Run({"sort", "nosuch", "store", "dst"}), IntArg(0));
  EXPECT_THAT(Run({"exists", "dst"}), IntArg(0));

  Run({"rpush", "dst", "1"});
  EXPECT_THAT(Run({"sort", "nosuch", "by", "nosort", "store", "dst"}), IntArg(0));
  EXPECT_THAT(Run({"exists", "dst"}), IntArg(0));

  Run({"set", "dst", "s"});
  EXPECT_THAT(Run({"sort", "nosuch", "alpha", "store", "dst"}), IntArg(0));
  EXPECT_THAT(Run({"exists", "dst"}), IntArg(0));

  Run({"set", "str", "x"});
  Run({"rpush", "dst", "1"});
  EXPECT_THAT(Run({"sort", "str", "store", "dst"}), ErrArg("WRONGTYPE"));
  EXPECT_THAT(Run({"exists", "dst"}), IntArg(1));
}

TEST_F(GenericFamilyTest, SortStoreResetsExpiry) {
  // SORT set STORE dest, where dest has an expiry — dest expiry must be cleared.
  Run({"del", "src", "dest"});
  Run({"sadd", "src", "3", "1", "2"});
  Run({"sadd", "dest", "old"});
  Run({"expire", "dest", "100"});
  EXPECT_GT(Run({"ttl", "dest"}).GetInt(), 0);

  auto resp = Run({"sort", "src", "store", "dest"});
  EXPECT_EQ(3, resp.GetInt());
  // Destination must have no expiry after SORT STORE overwrites it.
  EXPECT_EQ(-1, Run({"ttl", "dest"}).GetInt());
  ASSERT_THAT(Run({"lrange", "dest", "0", "-1"}).GetVec(), ElementsAre("1", "2", "3"));

  // SORT src STORE src (same key), src has an expiry — must not crash and must clear expiry.
  Run({"del", "myset"});
  Run({"sadd", "myset", "c", "a", "b"});
  Run({"expire", "myset", "100"});
  EXPECT_GT(Run({"ttl", "myset"}).GetInt(), 0);

  resp = Run({"sort", "myset", "ALPHA", "store", "myset"});
  EXPECT_EQ(3, resp.GetInt());
  EXPECT_EQ(-1, Run({"ttl", "myset"}).GetInt());
  ASSERT_THAT(Run({"lrange", "myset", "0", "-1"}).GetVec(), ElementsAre("a", "b", "c"));
}

TEST_F(GenericFamilyTest, Sort_RO) {
  // Test list sort with params
  Run({"del", "list-1"});
  Run({"lpush", "list-1", "3.5", "1.2", "10.1", "2.20", "200"});
  // numeric
  ASSERT_THAT(Run({"sort_ro", "list-1"}).GetVec(),
              ElementsAre("1.2", "2.20", "3.5", "10.1", "200"));
  // string
  ASSERT_THAT(Run({"sort_ro", "list-1", "ALPHA"}).GetVec(),
              ElementsAre("1.2", "10.1", "2.20", "200", "3.5"));
  // desc numeric
  ASSERT_THAT(Run({"sort_ro", "list-1", "DESC"}).GetVec(),
              ElementsAre("200", "10.1", "3.5", "2.20", "1.2"));
  // desc strig
  ASSERT_THAT(Run({"sort_ro", "list-1", "DESC", "ALPHA"}).GetVec(),
              ElementsAre("3.5", "200", "2.20", "10.1", "1.2"));
  // limits
  ASSERT_THAT(Run({"sort_ro", "list-1", "LIMIT", "0", "5"}).GetVec(),
              ElementsAre("1.2", "2.20", "3.5", "10.1", "200"));
  ASSERT_THAT(Run({"sort_ro", "list-1", "LIMIT", "0", "10"}).GetVec(),
              ElementsAre("1.2", "2.20", "3.5", "10.1", "200"));
  ASSERT_THAT(Run({"sort_ro", "list-1", "LIMIT", "2", "2"}).GetVec(), ElementsAre("3.5", "10.1"));
  ASSERT_THAT(Run({"sort_ro", "list-1", "LIMIT", "1", "1"}), RespElementsAre("2.20"));
  ASSERT_THAT(Run({"sort_ro", "list-1", "LIMIT", "4", "2"}), RespElementsAre("200"));
  ASSERT_THAT(Run({"sort_ro", "list-1", "LIMIT", "5", "2"}), ArrLen(0));
  // limits desc
  ASSERT_THAT(Run({"sort_ro", "list-1", "DESC", "LIMIT", "0", "5"}).GetVec(),
              ElementsAre("200", "10.1", "3.5", "2.20", "1.2"));
  ASSERT_THAT(Run({"sort_ro", "list-1", "DESC", "LIMIT", "2", "2"}).GetVec(),
              ElementsAre("3.5", "2.20"));
  ASSERT_THAT(Run({"sort_ro", "list-1", "DESC", "LIMIT", "1", "1"}), RespElementsAre("10.1"));
  ASSERT_THAT(Run({"sort_ro", "list-1", "DESC", "LIMIT", "5", "2"}), ArrLen(0));

  // Test set sort
  Run({"del", "set-1"});
  Run({"sadd", "set-1", "5.3", "4.4", "60", "99.9", "100", "9"});
  ASSERT_THAT(Run({"sort_ro", "set-1"}).GetVec(),
              ElementsAre("4.4", "5.3", "9", "60", "99.9", "100"));
  ASSERT_THAT(Run({"sort_ro", "set-1", "ALPHA"}).GetVec(),
              ElementsAre("100", "4.4", "5.3", "60", "9", "99.9"));
  ASSERT_THAT(Run({"sort_ro", "set-1", "DESC"}).GetVec(),
              ElementsAre("100", "99.9", "60", "9", "5.3", "4.4"));
  ASSERT_THAT(Run({"sort_ro", "set-1", "DESC", "ALPHA"}).GetVec(),
              ElementsAre("99.9", "9", "60", "5.3", "4.4", "100"));

  // Test intset sort
  Run({"del", "intset-1"});
  Run({"sadd", "intset-1", "5", "4", "3", "2", "1"});
  ASSERT_THAT(Run({"sort_ro", "intset-1"}).GetVec(), ElementsAre("1", "2", "3", "4", "5"));

  // Test sorted set sort
  Run({"del", "zset-1"});
  Run({"zadd", "zset-1", "0", "3.3", "0", "30.1", "0", "8.2"});
  ASSERT_THAT(Run({"sort_ro", "zset-1"}).GetVec(), ElementsAre("3.3", "8.2", "30.1"));
  ASSERT_THAT(Run({"sort_ro", "zset-1", "ALPHA"}).GetVec(), ElementsAre("3.3", "30.1", "8.2"));
  ASSERT_THAT(Run({"sort_ro", "zset-1", "DESC"}).GetVec(), ElementsAre("30.1", "8.2", "3.3"));
  ASSERT_THAT(Run({"sort_ro", "zset-1", "DESC", "ALPHA"}).GetVec(),
              ElementsAre("8.2", "30.1", "3.3"));

  // Test sort with non existent key
  Run({"del", "list-2"});
  ASSERT_THAT(Run({"sort_ro", "list-2"}), ArrLen(0));

  // Test not convertible to double
  Run({"lpush", "list-2", "NOTADOUBLE"});
  ASSERT_THAT(Run({"sort_ro", "list-2"}),
              ErrArg("One or more scores can't be converted into double"));

  Run({"set", "foo", "bar"});
  ASSERT_THAT(Run({"sort_ro", "foo"}), ErrArg("WRONGTYPE "));

  Run({"rpush", "list-3", ""});
  ASSERT_THAT(Run({"sort_ro", "list-3"}), RespElementsAre(""));

  Run({"rpush", "list-3", "2", "0", "", "-0.14", "0.12", "-0", "-123123", "7654"});
  ASSERT_THAT(Run({"sort_ro", "list-3"}).GetVec(),
              ElementsAre("-123123", "-0.14", "", "", "-0", "0", "0.12", "2", "7654"));

  Run({"rpush", "NANvalue", "nan"});
  ASSERT_THAT(Run({"sort_ro", "NANvalue"}),
              ErrArg("One or more scores can't be converted into double"));

  // Test store option should not work
  ASSERT_THAT(Run({"sort_ro", "list-1", "store", "list-2"}), ErrArg("syntax error"));
}

TEST_F(GenericFamilyTest, SortROBug3636) {
  Run({"RPUSH", "foo", "1.100000023841858", "1.100000023841858", "1.100000023841858", "-15710",
       "1.100000023841858", "1.100000023841858", "1.100000023841858", "-15710", "-15710",
       "1.100000023841858", "-15710", "-15710", "-15710", "-15710", "1.100000023841858", "-15710",
       "-15710"});
  auto resp = Run({"SORT_RO", "foo", "desc", "alpha"});
  ASSERT_THAT(resp, ArrLen(17));
}

void ExpectTimeReply(const RespExpr& resp) {
  ASSERT_THAT(resp, RespArray(ElementsAre(ArgType(RespExpr::STRING), ArgType(RespExpr::STRING))));
  int64_t sec = 0, usec = -1;
  EXPECT_TRUE(absl::SimpleAtoi(resp.GetVec()[0].GetView(), &sec));
  EXPECT_TRUE(absl::SimpleAtoi(resp.GetVec()[1].GetView(), &usec));
  EXPECT_GT(sec, 0);
  EXPECT_GE(usec, 0);
  EXPECT_LT(usec, 1000000);
}

TEST_F(GenericFamilyTest, TimeNoKeys) {
  ExpectTimeReply(Run({"time"}));

  // Lua must see the elements as strings, not numbers.
  auto resp = Run({"eval", "local t = redis.call('TIME'); return {type(t[1]), type(t[2])}", "0"});
  EXPECT_THAT(resp, RespArray(ElementsAre("string", "string")));

  // Check that time is the same inside a transaction.
  Run({"multi"});
  Run({"time"});
  usleep(2000);
  Run({"time"});
  resp = Run({"exec"});

  ASSERT_THAT(resp, RespArray(ElementsAre(ArrLen(2), ArrLen(2))));
  ExpectTimeReply(resp.GetVec()[0]);
  ExpectTimeReply(resp.GetVec()[1]);
  for (int i = 0; i < 2; ++i) {
    EXPECT_EQ(resp.GetVec()[0].GetVec()[i].GetString(), resp.GetVec()[1].GetVec()[i].GetString());
  }
}

TEST_F(GenericFamilyTest, TimeWithKeys) {
  ExpectTimeReply(Run({"time"}));

  // Check that time is the same inside a transaction.
  Run({"multi"});
  Run({"time"});
  usleep(2000);
  Run({"time"});
  Run({"get", "x"});
  auto resp = Run({"exec"});

  ASSERT_THAT(resp, RespArray(ElementsAre(ArrLen(2), ArrLen(2), _)));
  ExpectTimeReply(resp.GetVec()[0]);
  ExpectTimeReply(resp.GetVec()[1]);
  for (int i = 0; i < 2; ++i) {
    EXPECT_EQ(resp.GetVec()[0].GetVec()[i].GetString(), resp.GetVec()[1].GetVec()[i].GetString());
  }
}

TEST_F(GenericFamilyTest, Persist) {
  auto resp = Run({"set", "mykey", "somevalue"});
  EXPECT_EQ(resp, "OK");
  // Key without expiration time - return 0
  EXPECT_EQ(0, CheckedInt({"persist", "mykey"}));
  EXPECT_EQ(-1, CheckedInt({"TTL", "mykey"}));
  // set expiration time and try again
  resp = Run({"EXPIRE", "mykey", "10"});
  EXPECT_EQ(10, CheckedInt({"TTL", "mykey"}));
  EXPECT_EQ(1, CheckedInt({"persist", "mykey"}));
  EXPECT_EQ(-1, CheckedInt({"TTL", "mykey"}));
  // persist on key that does not exist should also return 0
  EXPECT_EQ(0, CheckedInt({"persist", "keythatdoesnotexist"}));
}

TEST_F(GenericFamilyTest, Dump) {
  ASSERT_EQ(RDB_SER_VERSION, 9);
  uint8_t EXPECTED_STRING_DUMP[13] = {0x00, 0xc0, 0x13, 0x09, 0x00, 0x23, 0x13,
                                      0x6f, 0x4d, 0x68, 0xf6, 0x35, 0x6e};
  uint8_t EXPECTED_HASH_DUMP[] = {0x10, 0xc,  0xc,  0x0,  0x0, 0x0,  0x2,  0x0,
                                  0x13, 0x1,  0xc4, 0xd2, 0x2, 0xff, 0x9,  0x0,
                                  0x68, 0x4d, 0x73, 0xa4, 0xf, 0x23, 0x4f, 0xc7};

  uint8_t EXPECTED_LIST_DUMP[] = {0x12, 0x01, 0x02, '\t', '\t', 0x00, 0x00, 0x00,
                                  0x01, 0x00, 0x14, 0x01, 0xff, '\t', 0x00, 0xfb,
                                  0xbd, 0x36, 0xf8, 0xb4, 't',  '%',  ';'};

  // Check string dump
  auto resp = Run({"set", "z", "19"});
  EXPECT_EQ(resp, "OK");
  resp = Run({"dump", "z"});
  auto dump = resp.GetBuf();
  ASSERT_EQ(ToSV(dump), ToSV(EXPECTED_STRING_DUMP));

  // Check list dump
  EXPECT_EQ(1, CheckedInt({"rpush", "l", "20"}));
  resp = Run({"dump", "l"});
  dump = resp.GetBuf();
  ASSERT_EQ(ToSV(dump), ToSV(EXPECTED_LIST_DUMP)) << absl::CHexEscape(resp.GetString());

  // Check for hash dump
  EXPECT_EQ(1, CheckedInt({"hset", "z2", "19", "1234"}));
  resp = Run({"dump", "z2"});
  dump = resp.GetBuf();
  ASSERT_EQ(ToSV(dump), ToSV(EXPECTED_HASH_DUMP));

  // Check that when running with none existing key we're getting nil
  resp = Run({"dump", "foo"});
  EXPECT_EQ(resp.type, RespExpr::NIL);
}

TEST_F(GenericFamilyTest, Restore) {
  using std::chrono::duration_cast;
  using std::chrono::milliseconds;
  using std::chrono::seconds;
  using std::chrono::system_clock;

  // redis 6 with RDB_VERSION 9
  uint8_t STRING_DUMP_REDIS[] = {0x00, 0xc1, 0xd2, 0x04, 0x09, 0x00, 0xd0,
                                 0x75, 0x59, 0x6d, 0x10, 0x04, 0x3f, 0x5c};
  auto resp = Run({"set", "exiting-key", "1234"});
  EXPECT_EQ(resp, "OK");

  // try to restore into existing key - this should fail. We should get BUSYKEY error
  ASSERT_THAT(Run({"restore", "exiting-key", "0", ToSV(STRING_DUMP_REDIS)}),
              ErrArg("BUSYKEY Target key name already exists."));

  // Try restore while setting expiration into the past
  // note that value for expiration is just some valid unix time stamp from the pass
  resp = Run(
      {"restore", "exiting-key", "1665476212900", ToSV(STRING_DUMP_REDIS), "ABSTTL", "REPLACE"});
  ASSERT_EQ(resp, "OK");
  resp = Run({"get", "exiting-key"});
  EXPECT_EQ(resp.type, RespExpr::NIL);  // it was deleted as a result of restore action

  // Test for string that we can successfully load the dumped data and read it back
  resp = Run({"restore", "new-key", "0", ToSV(STRING_DUMP_REDIS)});
  EXPECT_EQ(resp, "OK");
  resp = Run({"get", "new-key"});
  EXPECT_EQ("1234", resp);
  resp = Run({"dump", "new-key"});
  auto dump = resp.GetBuf();
  ASSERT_EQ(ToSV(dump), ToSV(STRING_DUMP_REDIS));

  // test for list
  EXPECT_EQ(1, CheckedInt({"rpush", "orig-list", "20"}));
  resp = Run({"dump", "orig-list"});
  dump = resp.GetBuf();
  resp = Run({"restore", "new-list", "10", ToSV(dump)});
  EXPECT_EQ(resp, "OK");
  resp = Run({"lpop", "new-list"});
  EXPECT_EQ("20", resp);

  // run with hash type
  EXPECT_EQ(1, CheckedInt({"hset", "orig-hash", "123", "45678"}));
  resp = Run({"dump", "orig-hash"});
  dump = resp.GetBuf();
  resp = Run({"restore", "new-hash", "1", ToSV(dump)});
  EXPECT_EQ(resp, "OK");
  EXPECT_EQ(1, CheckedInt({"hexists", "new-hash", "123"}));

  // test with replace and no TTL
  resp = Run({"set", "string-key", "hello world"});
  EXPECT_EQ(resp, "OK");
  resp = Run({"dump", "string-key"});
  dump = resp.GetBuf();
  // this will change the value from "hello world" to "1234"
  resp = Run({"restore", "string-key", "7000", ToSV(STRING_DUMP_REDIS), "REPLACE"});
  resp = Run({"get", "string-key"});
  EXPECT_EQ("1234", resp);
  // check TTL validity
  EXPECT_EQ(CheckedInt({"pttl", "string-key"}), 7000);

  // Make check about ttl with abs time, restoring back to "hello world"
  resp = Run({"restore", "string-key", absl::StrCat(TEST_current_time_ms + 2000), ToSV(dump),
              "ABSTTL", "REPLACE"});
  resp = Run({"get", "string-key"});
  EXPECT_EQ("hello world", resp);
  EXPECT_EQ(CheckedInt({"pttl", "string-key"}), 2000);

  // RESTORE caps both relative TTLs and absolute deadlines.
  ASSERT_EQ(Run({"restore", "string-key", StrCat(kMaxExpireDeadlineMs + 1), ToSV(dump), "REPLACE"}),
            "OK");
  EXPECT_THAT(Run({"pttl", "string-key"}), IntArg(kMaxExpireDeadlineMs));
  ASSERT_EQ(Run({"restore", "string-key", StrCat(TEST_current_time_ms + kMaxExpireDeadlineMs + 1),
                 ToSV(dump), "ABSTTL", "REPLACE"}),
            "OK");
  EXPECT_THAT(Run({"pttl", "string-key"}), IntArg(kMaxExpireDeadlineMs));

  // Last but not least - just make sure that we are good without TTL as well
  resp = Run({"restore", "string-key", "0", ToSV(STRING_DUMP_REDIS), "REPLACE"});
  resp = Run({"get", "string-key"});
  EXPECT_EQ("1234", resp);
  EXPECT_EQ(CheckedInt({"ttl", "string-key"}), -1);

  // The following set was created in Redis 7 with rdb version 11 and it's listpack encoded.
  // We should be able to read it and convert it to our own format DenseSet or HT
  // sadd myset "acme"
  // dump myset
  uint8_t SET_LISTPACK_DUMP[] = {0x14, 0x0D, 0x0D, 0x00, 0x00, 0x00, 0x01, 0x00, 0x84,
                                 0x61, 0x63, 0x6D, 0x65, 0x05, 0xff, 0x0b, 0x00, 0xc1,
                                 0x37, 0x5c, 0xe5, 0xe2, 0xc0, 0xdd, 0x27};
  resp = Run({"restore", "listpack-set", "0", ToSV(SET_LISTPACK_DUMP)});
  resp = Run({"sismember", "listpack-set", "acme"});
  EXPECT_EQ(true, resp.GetInt().has_value());
  EXPECT_EQ(1, resp.GetInt());

  // The following zset was created in Redis 7 with rdb version 11 and it's listpack encoded.
  // zadd my-zset 1 "elon"
  // dump my-zset
  uint8_t ZSET_LISTPACK_DUMP[] = {0x11, 0x0f, 0x0f, 0x00, 0x00, 0x00, 0x02, 0x00, 0x84,
                                  0x65, 0x6c, 0x6f, 0x6e, 0x05, 0x01, 0x01, 0xff, 0x0b,
                                  0x00, 0xc8, 0x01, 0x2c, 0xad, 0xd9, 0xa3, 0x99, 0x5e};

  resp = Run({"restore", "my-zset", "0", ToSV(ZSET_LISTPACK_DUMP)});
  EXPECT_EQ(resp.GetString(), "OK");
  resp = Run({"zrange", "my-zset", "0", "-1"});
  EXPECT_THAT(resp, RespElementsAre("elon"));

  // corrupt the dump file but keep the crc correct.
  ZSET_LISTPACK_DUMP[0] = 0x12;
  uint8_t crc64[8] = {0x4e, 0xa3, 0x4c, 0x89, 0xc4, 0x8b, 0xd9, 0xe4};
  memcpy(ZSET_LISTPACK_DUMP + 19, crc64, 8);
  resp = Run({"restore", "invalid", "0", ToSV(ZSET_LISTPACK_DUMP)});
  EXPECT_THAT(resp, ErrArg("ERR Bad data format"));
}

// Redis 7.2+ encodes small sets as listpacks under rdb type 20, the id Dragonfly used for JSON
// before rdb version 10. Migration tools rebuild RESTORE payloads with their own footer version
// (RedisShake hard codes 6), so type 20 must be read as a set listpack regardless of the version.
TEST_F(GenericFamilyTest, RestoreSetListpackOldRdbVersion) {
  // sadd set:strs alpha beta gamma, dumped by Redis 7.4 and re-footered by RedisShake with
  // rdb version 6. Taken verbatim from a failing migration.
  uint8_t SET_LISTPACK_DUMP_V6[] = {0x14, 0x1b, 0x1b, 0x00, 0x00, 0x00, 0x03, 0x00, 0x85, 0x61,
                                    0x6c, 0x70, 0x68, 0x61, 0x06, 0x84, 0x62, 0x65, 0x74, 0x61,
                                    0x05, 0x85, 0x67, 0x61, 0x6d, 0x6d, 0x61, 0x06, 0xff, 0x06,
                                    0x00, 0xc7, 0xe8, 0x19, 0x08, 0x6c, 0x7e, 0x1a, 0x33};
  EXPECT_THAT(Run({"restore", "set:strs", "0", ToSV(SET_LISTPACK_DUMP_V6)}), "OK");
  EXPECT_THAT(Run({"type", "set:strs"}), "set");
  EXPECT_THAT(Run({"smembers", "set:strs"}),
              RespArray(UnorderedElementsAre("alpha", "beta", "gamma")));
}

// A crafted RESTORE payload with a valid listpack header but an interior 32-bit string entry
// of declared length 0x7fffffff must be rejected. The trailing read triggers the deferred
// crash for types that store the listpack as-is.

TEST_F(GenericFamilyTest, RestoreOobSetListpack) {
  uint8_t payload[] = {0x14, 0x0c, 0x0c, 0x00, 0x00, 0x00, 0x01, 0x00, 0xf0, 0xff, 0xff, 0xff,
                       0x7f, 0xff, 0x0b, 0x00, 0xdf, 0x34, 0x52, 0xe8, 0xed, 0x1f, 0xfe, 0x61};
  EXPECT_THAT(Run({"restore", "pwn", "0", ToSV(payload)}), ErrArg("ERR Bad data format"));
  Run({"smembers", "pwn"});
}

TEST_F(GenericFamilyTest, RestoreOobHashListpack) {
  uint8_t payload[] = {0x10, 0x0c, 0x0c, 0x00, 0x00, 0x00, 0x02, 0x00, 0xf0, 0xff, 0xff, 0xff,
                       0x7f, 0xff, 0x0b, 0x00, 0xed, 0x55, 0x88, 0x24, 0xae, 0xbc, 0xbd, 0xa0};
  EXPECT_THAT(Run({"restore", "pwn", "0", ToSV(payload)}), ErrArg("ERR Bad data format"));
  Run({"hgetall", "pwn"});
}

// A zero-member collection is never serialized, so RESTORE must reject it rather than create a
// present-but-empty key. One payload per encoding, each with a valid version+CRC footer.
TEST_F(GenericFamilyTest, RestoreRejectsEmptyCollections) {
  uint8_t set_len0[] = {0x02, 0x00, 0x0b, 0x00, 0x53, 0x11, 0x84, 0x73, 0x66, 0x16, 0xd0, 0x61};
  uint8_t hash_len0[] = {0x04, 0x00, 0x0b, 0x00, 0xfa, 0xee, 0x2b, 0xb3, 0xda, 0x0d, 0x7c, 0x36};
  uint8_t intset0[] = {0x0b, 0x08, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                       0x0b, 0x00, 0x33, 0x9c, 0x86, 0x6e, 0x68, 0x44, 0x64, 0xb0};
  uint8_t set_lp0[] = {0x14, 0x07, 0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff, 0x0b,
                       0x00, 0x2b, 0x78, 0x47, 0x5d, 0x0d, 0x6c, 0x14, 0x34};
  uint8_t hash_lp0[] = {0x10, 0x07, 0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff, 0x0b,
                        0x00, 0xb3, 0xcd, 0x2b, 0xfb, 0x89, 0x06, 0xb3, 0xb1};
  for (auto payload :
       {ToSV(set_len0), ToSV(hash_len0), ToSV(intset0), ToSV(set_lp0), ToSV(hash_lp0)}) {
    Run({"del", "e"});
    EXPECT_THAT(Run({"restore", "e", "0", payload}), ErrArg("ERR Bad data format"));
    EXPECT_THAT(Run({"exists", "e"}), IntArg(0));
  }
}

// A collection element declaring a 64-bit length must be rejected, not resized (remote OOM).
TEST_F(GenericFamilyTest, RestoreRejectsHugeElementLength) {
  uint8_t set_huge[] = {0x02, 0x01, 0x81, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
                        0x0b, 0x00, 0x10, 0xd6, 0x89, 0xeb, 0x19, 0x8f, 0x53, 0xc7};
  uint8_t hash_huge[] = {0x04, 0x01, 0x81, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
                         0x0b, 0x00, 0x03, 0x21, 0x50, 0xfd, 0xd3, 0x79, 0x3d, 0xcc};
  uint8_t zset_huge[] = {0x05, 0x01, 0x81, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
                         0x0b, 0x00, 0xce, 0x41, 0xc0, 0x57, 0xd9, 0xc3, 0xfc, 0x5a};
  for (auto payload : {ToSV(set_huge), ToSV(hash_huge), ToSV(zset_huge)}) {
    Run({"del", "e"});
    EXPECT_THAT(Run({"restore", "e", "0", payload}), ErrArg("ERR Bad data format"));
    EXPECT_THAT(Run({"exists", "e"}), IntArg(0));
  }
  EXPECT_EQ(Run({"ping"}), "PONG");  // server survived
}

// An LZF-encoded element declaring a 64-bit compressed length must be rejected before its buffer
// is resized.
TEST_F(GenericFamilyTest, RestoreRejectsHugeCompressedLength) {
  uint8_t set_lzf[] = {0x02, 0x01, 0xc3, 0x81, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
                       0x0a, 0x0b, 0x00, 0x18, 0x36, 0x24, 0x06, 0xd8, 0x88, 0x36, 0xdb};
  EXPECT_THAT(Run({"restore", "e", "0", ToSV(set_lzf)}), ErrArg("ERR Bad data format"));
  EXPECT_THAT(Run({"exists", "e"}), IntArg(0));
  EXPECT_EQ(Run({"ping"}), "PONG");  // server survived
}

// A SET declaring a 64-bit member count but supplying a full first chunk of real members reaches
// set->Reserve with the claimed count and crashes; the count must be rejected up front.
TEST_F(GenericFamilyTest, RestoreRejectsHugeMemberCount) {
  string payload;
  payload.push_back(0x02);      // RDB_TYPE_SET
  payload.push_back('\x81');    // RDB_64BITLEN
  for (int i = 7; i >= 0; --i)  // count 0x7fffffffffffffff, big-endian
    payload.push_back(static_cast<char>((0x7fffffffffffffffULL >> (i * 8)) & 0xff));
  payload.append(4092, '\x00');  // a full chunk of empty-string members
  payload.push_back(0x0b);       // rdb version, little-endian
  payload.push_back(0x00);
  uint64_t crc = crc64(0, reinterpret_cast<const uint8_t*>(payload.data()), payload.size());
  for (int i = 0; i < 8; ++i)
    payload.push_back(static_cast<char>((crc >> (i * 8)) & 0xff));

  EXPECT_THAT(Run({"restore", "e", "0", payload}), ErrArg("ERR Bad data format"));
  EXPECT_THAT(Run({"exists", "e"}), IntArg(0));
  EXPECT_EQ(Run({"ping"}), "PONG");  // server survived
}

// A hash with a duplicate field is never serialized; RESTORE must reject it for both encodings.
TEST_F(GenericFamilyTest, RestoreRejectsDuplicateHashField) {
  uint8_t hash_dup[] = {0x04, 0x02, 0x01, 0x61, 0x01, 0x62, 0x01, 0x61, 0x01, 0x64,
                        0x0b, 0x00, 0x7f, 0xb1, 0x47, 0x03, 0xa1, 0x72, 0x86, 0x3e};
  uint8_t hash_lp_dup[] = {0x10, 0x13, 0x13, 0x00, 0x00, 0x00, 0x04, 0x00, 0x81, 0x61, 0x02,
                           0x81, 0x62, 0x02, 0x81, 0x61, 0x02, 0x81, 0x64, 0x02, 0xff, 0x0b,
                           0x00, 0xbd, 0x46, 0xcd, 0x72, 0xc3, 0xf1, 0xd6, 0x32};
  for (auto payload : {ToSV(hash_dup), ToSV(hash_lp_dup)}) {
    Run({"del", "e"});
    const auto before = GetMetrics().type_attributed_memory_bytes;
    EXPECT_THAT(Run({"restore", "e", "0", payload}), ErrArg("ERR Bad data format"));
    EXPECT_EQ(GetMetrics().type_attributed_memory_bytes, before);
    EXPECT_THAT(Run({"exists", "e"}), IntArg(0));
  }

  // The same shapes without a duplicate still load.
  uint8_t hash_ok[] = {0x04, 0x02, 0x01, 0x61, 0x01, 0x62, 0x01, 0x63, 0x01, 0x64,
                       0x0b, 0x00, 0x43, 0x0b, 0x0a, 0x34, 0xb6, 0xb9, 0x8f, 0x54};
  uint8_t hash_lp_ok[] = {0x10, 0x13, 0x13, 0x00, 0x00, 0x00, 0x04, 0x00, 0x81, 0x61, 0x02,
                          0x81, 0x62, 0x02, 0x81, 0x63, 0x02, 0x81, 0x64, 0x02, 0xff, 0x0b,
                          0x00, 0x35, 0xce, 0x13, 0xe0, 0xe8, 0xf1, 0xec, 0x42};
  for (auto payload : {ToSV(hash_ok), ToSV(hash_lp_ok)}) {
    Run({"del", "e"});
    EXPECT_EQ(Run({"restore", "e", "0", payload}), "OK");
    EXPECT_THAT(Run({"hlen", "e"}), IntArg(2));
  }
}

// A zset with a duplicate member is never serialized; RESTORE must reject it.
TEST_F(GenericFamilyTest, RestoreRejectsDuplicateZsetMember) {
  uint8_t zset_lp_dup[] = {0x11, 0x13, 0x13, 0x00, 0x00, 0x00, 0x04, 0x00, 0x81, 0x61, 0x02,
                           0x81, 0x31, 0x02, 0x81, 0x61, 0x02, 0x81, 0x32, 0x02, 0xff, 0x0b,
                           0x00, 0xfe, 0xb5, 0x95, 0x69, 0x22, 0x9b, 0x70, 0x56};
  EXPECT_THAT(Run({"restore", "z", "0", ToSV(zset_lp_dup)}), ErrArg("ERR Bad data format"));
  EXPECT_THAT(Run({"exists", "z"}), IntArg(0));

  // The same shape with distinct members still loads.
  uint8_t zset_lp_ok[] = {0x11, 0x13, 0x13, 0x00, 0x00, 0x00, 0x04, 0x00, 0x81, 0x61, 0x02,
                          0x81, 0x31, 0x02, 0x81, 0x62, 0x02, 0x81, 0x32, 0x02, 0xff, 0x0b,
                          0x00, 0x32, 0x79, 0x24, 0x32, 0x1c, 0x9b, 0x57, 0x1e};
  EXPECT_EQ(Run({"restore", "z", "0", ToSV(zset_lp_ok)}), "OK");
  EXPECT_THAT(Run({"zcard", "z"}), IntArg(2));
}

TEST_F(GenericFamilyTest, RestoreOobZsetListpack) {
  uint8_t payload[] = {0x11, 0x0c, 0x0c, 0x00, 0x00, 0x00, 0x02, 0x00, 0xf0, 0xff, 0xff, 0xff,
                       0x7f, 0xff, 0x0b, 0x00, 0xc1, 0xf6, 0xd5, 0x74, 0xd3, 0x02, 0x6a, 0x79};
  EXPECT_THAT(Run({"restore", "pwn", "0", ToSV(payload)}), ErrArg("ERR Bad data format"));
  Run({"zrange", "pwn", "0", "-1"});
}

// An odd-entry HASH/ZSET listpack must be rejected: a later pairwise walk NULL-derefs the tail.
TEST_F(GenericFamilyTest, RestoreRejectsOddHashListpack) {
  uint8_t payload[] = {0x10, 0x13, 0x13, 0x00, 0x00, 0x00, 0x03, 0x00, 0x82, 0x66, 0x31,
                       0x03, 0x82, 0x76, 0x31, 0x03, 0x82, 0x66, 0x32, 0x03, 0xff, 0x0c,
                       0x00, 0x6d, 0x3d, 0x7d, 0xb5, 0xd6, 0x7a, 0xa3, 0x1f};
  EXPECT_THAT(Run({"restore", "pwn", "0", ToSV(payload)}), ErrArg("ERR Bad data format"));
  EXPECT_THAT(Run({"exists", "pwn"}), IntArg(0));
  Run({"hgetall", "pwn"});
}

TEST_F(GenericFamilyTest, RestoreRejectsOddZsetListpack) {
  uint8_t payload[] = {0x11, 0x12, 0x12, 0x00, 0x00, 0x00, 0x03, 0x00, 0x82, 0x6d,
                       0x31, 0x03, 0x81, 0x31, 0x02, 0x82, 0x6d, 0x32, 0x03, 0xff,
                       0x0c, 0x00, 0x6e, 0x40, 0x41, 0x0c, 0x8b, 0x6d, 0xe0, 0xe8};
  EXPECT_THAT(Run({"restore", "pwn", "0", ToSV(payload)}), ErrArg("ERR Bad data format"));
  EXPECT_THAT(Run({"exists", "pwn"}), IntArg(0));
  Run({"zrank", "pwn", "zzz"});
}

TEST_F(GenericFamilyTest, RestoreOobListQuicklist) {
  uint8_t payload[] = {0x12, 0x01, 0x02, 0x0c, 0x0c, 0x00, 0x00, 0x00, 0x01,
                       0x00, 0xf0, 0xff, 0xff, 0xff, 0x7f, 0xff, 0x0b, 0x00,
                       0xc2, 0x3d, 0x24, 0x8b, 0xeb, 0x8c, 0x05, 0x25};
  EXPECT_THAT(Run({"restore", "pwn", "0", ToSV(payload)}), ErrArg("ERR Bad data format"));
  Run({"lrange", "pwn", "0", "-1"});
}

TEST_F(GenericFamilyTest, RestoreOobStreamListpack) {
  uint8_t payload[] = {0x0f, 0x01, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                       0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x1d, 0x1d, 0x00, 0x00, 0x00, 0x09, 0x00,
                       0x01, 0x01, 0x00, 0x01, 0x00, 0x01, 0x00, 0x01, 0x00, 0x01, 0x00, 0x01, 0x00,
                       0x01, 0x01, 0x01, 0xf0, 0xff, 0xff, 0xff, 0x7f, 0x05, 0xff, 0x01, 0x00, 0x00,
                       0x00, 0x0b, 0x00, 0x22, 0x31, 0x24, 0xa4, 0x6a, 0x6d, 0x9d, 0x7f};
  EXPECT_THAT(Run({"restore", "pwn", "0", ToSV(payload)}), ErrArg("ERR Bad data format"));
  Run({"xrange", "pwn", "-", "+"});
}

TEST_F(GenericFamilyTest, Info) {
  InitWithDbFilename();  // Needed for `save`

  EXPECT_EQ(Run({"set", "k", "1"}), "OK");
  auto resp = Run({"info", "persistence"});
  EXPECT_EQ(1, InfoReply(resp.GetString()).GetInt("rdb_changes_since_last_success_save"));

  EXPECT_EQ(Run({"set", "k", "1"}), "OK");
  resp = Run({"info", "persistence"});
  EXPECT_EQ(2, InfoReply(resp.GetString()).GetInt("rdb_changes_since_last_success_save"));

  EXPECT_EQ(Run({"set", "k2", "2"}), "OK");
  resp = Run({"info", "persistence"});
  EXPECT_EQ(3, InfoReply(resp.GetString()).GetInt("rdb_changes_since_last_success_save"));

  EXPECT_EQ(Run({"save"}), "OK");
  resp = Run({"info", "persistence"});
  EXPECT_EQ(0, InfoReply(resp.GetString()).GetInt("rdb_changes_since_last_success_save"));

  EXPECT_EQ(Run({"set", "k2", "2"}), "OK");
  resp = Run({"info", "persistence"});
  EXPECT_EQ(1, InfoReply(resp.GetString()).GetInt("rdb_changes_since_last_success_save"));

  EXPECT_EQ(Run({"bgsave"}), "OK");
  bool cond = WaitUntilCondition(
      [&]() {
        resp = Run({"info", "persistence"});
        return InfoReply(resp.GetString()).GetInt("rdb_changes_since_last_success_save") == 0;
      },
      500ms);
  EXPECT_TRUE(cond);
  cond = WaitUntilCondition(
      [&]() {
        resp = Run({"info", "persistence"});
        return InfoReply(resp.GetString()).GetInt("rdb_bgsave_in_progress") == 0;
      },
      500ms);
  EXPECT_TRUE(cond) << resp.GetString();

  EXPECT_EQ(Run({"set", "k3", "3"}), "OK");
  resp = Run({"info", "persistence"});
  EXPECT_EQ(1, InfoReply(resp.GetString()).GetInt("rdb_changes_since_last_success_save"));

  EXPECT_THAT(Run({"del", "k3"}), IntArg(1));
  resp = Run({"info", "persistence"});
  EXPECT_EQ(2, InfoReply(resp.GetString()).GetInt("rdb_changes_since_last_success_save"));
}

TEST_F(GenericFamilyTest, BgSaveSchedule) {
  InitWithDbFilename();

  auto bgsave_and_wait = [&](const std::vector<std::string_view>& cmd) {
    EXPECT_EQ(Run({"set", "k", "1"}), "OK");
    EXPECT_EQ(Run(cmd), "OK");
    EXPECT_TRUE(WaitUntilCondition(
        [&] {
          return InfoReply(Run({"info", "persistence"}).GetString())
                     .GetInt("rdb_changes_since_last_success_save") == 0;
        },
        500ms));
  };

  bgsave_and_wait({"bgsave", "SCHEDULE"});
  bgsave_and_wait({"bgsave", "schedule"});
  bgsave_and_wait({"bgsave", "SCHEDULE", "DF"});

  // SAVE must still reject the subcommand.
  EXPECT_THAT(Run({"save", "SCHEDULE"}), ErrArg("Unknown subcommand"));
}

TEST_F(GenericFamilyTest, FieldTtl) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;  // to reset to test time.
  EXPECT_THAT(Run({"saddex", "key", "1", "val1"}), IntArg(1));
  EXPECT_THAT(Run({"saddex", "key", "2", "val2"}), IntArg(1));
  EXPECT_THAT(Run({"sadd", "key", "val3"}), IntArg(1));

  EXPECT_EQ(-2, CheckedInt({"fieldttl", "nokey", "val1"}));  // key not found
  EXPECT_EQ(-3, CheckedInt({"fieldttl", "key", "bar"}));     // field not found
  EXPECT_EQ(1, CheckedInt({"fieldttl", "key", "val1"}));
  EXPECT_EQ(2, CheckedInt({"fieldttl", "key", "val2"}));
  EXPECT_EQ(-1, CheckedInt({"fieldttl", "key", "val3"}));

  AdvanceTime(1100);
  EXPECT_EQ(-3, CheckedInt({"fieldttl", "key", "val1"}));
  EXPECT_EQ(1, CheckedInt({"fieldttl", "key", "val2"}));

  Run({"set", "str", "val"});
  EXPECT_THAT(Run({"fieldttl", "str", "bar"}), ErrArg("wrong"));

  EXPECT_EQ(2, CheckedInt({"HSETEX", "k2", "1", "f1", "v1", "f2", "v2"}));
  EXPECT_EQ(1, CheckedInt({"HSET", "k2", "f3", "v3"}));

  // The clock is 1.1s past a whole second, so the 2.1s deadline rounds up to 3s and FIELDTTL,
  // which subtracts the current whole second, reports 2 (1.9s of actual lifetime left).
  EXPECT_EQ(2, CheckedInt({"fieldttl", "k2", "f1"}));
  EXPECT_EQ(-1, CheckedInt({"fieldttl", "k2", "f3"}));
  EXPECT_EQ(-3, CheckedInt({"fieldttl", "k2", "f4"}));
}

TEST_F(GenericFamilyTest, RandomKey) {
  auto resp = Run({"randomkey"});
  EXPECT_EQ(resp.type, RespExpr::NIL);

  resp = Run({"set", "k1", "1"});
  EXPECT_EQ(Run({"randomkey"}), "k1");
}

TEST_F(GenericFamilyTest, JsonType) {
  auto resp = Run({"json.set", "json", "$", R"({"example":"value"})"});
  EXPECT_EQ(resp, "OK");

  resp = Run({"type", "json"});
  EXPECT_EQ(resp, "ReJSON-RL") << "For the Redis GUI the register of the JSON type is important. "
                                  "See https://github.com/dragonflydb/dragonfly/issues/3386";

  // Test json type lowercase works for the SCAN commmand
  resp = Run({"scan", "0", "type", "rejson-rl"});
  EXPECT_THAT(resp, ArrLen(2));
  auto vec = StrArray(resp.GetVec()[1]);
  ASSERT_THAT(vec, ElementsAre("json"));
}

TEST_F(GenericFamilyTest, FieldExpireSet) {
  Run({"SADD", "key", "a", "b", "c"});
  AdvanceTime(2'000);
  EXPECT_THAT(Run({"FIELDEXPIRE", "key", "10", "a", "b", "c"}),
              RespArray(ElementsAre(IntArg(1), IntArg(1), IntArg(1))));
  EXPECT_EQ(10, CheckedInt({"fieldttl", "key", "a"}));
  AdvanceTime(10'000);
  EXPECT_THAT(Run({"SMEMBERS", "key"}), RespArray(ElementsAre()));
}

TEST_F(GenericFamilyTest, FieldExpireHset) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;
  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(CheckedInt({"HSET", "key", absl::StrCat("k", i), "v"}), 1);
  }
  AdvanceTime(2'000);
  EXPECT_THAT(Run({"FIELDEXPIRE", "key", "10", "k0", "k1", "k2"}),
              RespArray(ElementsAre(IntArg(1), IntArg(1), IntArg(1))));
  EXPECT_EQ(10, CheckedInt({"fieldttl", "key", "k0"}));
  AdvanceTime(10'000);
  EXPECT_THAT(Run({"HGETALL", "key"}), RespArray(ElementsAre()));
}

TEST_F(GenericFamilyTest, FieldExpireNoSuchField) {
  EXPECT_EQ(CheckedInt({"SADD", "key", "a"}), 1);
  EXPECT_EQ(CheckedInt({"HSET", "key2", "k0", "v0"}), 1);
  EXPECT_THAT(Run({"FIELDEXPIRE", "key", "10", "a", "b"}),
              RespArray(ElementsAre(IntArg(1), IntArg(-2))));
  EXPECT_THAT(Run({"FIELDEXPIRE", "key2", "10", "k0", "b"}),
              RespArray(ElementsAre(IntArg(1), IntArg(-2))));
}

TEST_F(GenericFamilyTest, FieldExpireInvalidKey) {
  EXPECT_THAT(Run({"FIELDEXPIRE", "key", "10", "a", "b"}),
              RespArray(ElementsAre(IntArg(-2), IntArg(-2))));

  EXPECT_EQ(Run({"SET", "key", "value"}), "OK");
  EXPECT_THAT(Run({"FIELDEXPIRE", "key", "10", "a", "b"}), ErrArg("WRONGTYPE"));
  EXPECT_EQ(Run({"GET", "key"}), "value");
}

TEST_F(GenericFamilyTest, IterateMapSetStaleTimeZombie) {
  for (int i = 0; i < 64; ++i) {
    Run({"HSETEX", "hkey", "1", absl::StrCat("f", i), "v"});
    Run({"SADDEX", "skey", "1", absl::StrCat("m", i)});
  }

  AdvanceTime(2000);

  Run({"HGET", "hkey", "f0"});
  Run({"SISMEMBER", "skey", "m0"});

  Run({"DEBUG", "OBJHIST"});

  EXPECT_EQ(0, CheckedInt({"EXISTS", "hkey"}));
  EXPECT_EQ(0, CheckedInt({"EXISTS", "skey"}));
}

TEST_F(GenericFamilyTest, DebugUniqStrsDeletesEmptyContainers) {
  for (int i = 0; i < 64; ++i) {
    Run({"HSETEX", "hkey", "1", absl::StrCat("f", i), "v"});
    Run({"SADDEX", "skey", "1", absl::StrCat("m", i)});
  }

  AdvanceTime(2000);

  Run({"HGET", "hkey", "f0"});
  Run({"SISMEMBER", "skey", "m0"});
  Run({"DEBUG", "UNIQ-STRS"});

  EXPECT_EQ(0, CheckedInt({"EXISTS", "hkey"}));
  EXPECT_EQ(0, CheckedInt({"EXISTS", "skey"}));
}

// Regression: TraverseAllEntries walks every DB but the callback used the
// connection-selected DB for deletion.  A zombie in DB 1 could cause a
// same-named non-empty key in DB 0 to be deleted incorrectly.
TEST_F(GenericFamilyTest, DebugObjHistMultiDbCorrectDb) {
  // Live hash in DB 0 under the same key name as the zombie in DB 1.
  Run({"SELECT", "0"});
  Run({"HSET", "shared", "alive", "value"});

  Run({"SELECT", "1"});
  for (int i = 0; i < 64; ++i) {
    Run({"HSETEX", "shared", "1", absl::StrCat("f", i), "v"});
  }

  AdvanceTime(2000);

  Run({"HGET", "shared", "f0"});  // enable lazy expiry on DB 1's hash
  Run({"DEBUG", "OBJHIST"});

  // Zombie in DB 1 must be deleted.
  EXPECT_EQ(0, CheckedInt({"EXISTS", "shared"}));

  // Live hash in DB 0 must survive.
  Run({"SELECT", "0"});
  EXPECT_EQ(1, CheckedInt({"EXISTS", "shared"}));
  EXPECT_EQ("value", Run({"HGET", "shared", "alive"}));
}

TEST_F(GenericFamilyTest, DebugObjHistDataSize) {
  Run({"JSON.SET", "json", "$", R"({"ab":"cde","f":[1,"gh"]})"});
  Run({"XADD", "stream", "*", "f1", "v1", "f2", "value2"});
  Run({"XADD", "stream", "*", "f1", "v1"});
  Run({"BF.ADD", "bloom", "item"});

  string hist = Run({"DEBUG", "OBJHIST"}).GetString();
  auto section = [&](string_view type) {
    size_t start = hist.find(absl::StrCat("OBJECT:", type, "\n"));
    EXPECT_NE(start, string::npos) << type;
    if (start == string::npos)
      return string{};
    size_t end = hist.find("OBJECT:", start + 1);
    return hist.substr(start, end == string::npos ? string::npos : end - start);
  };
  constexpr string_view kDataSize = "Values - Data size (in-memory and tiered):\n";
  constexpr string_view kMemoryUsed = "Values - Total Memory used:\n";

  string json_hist = section("ReJSON-RL");
  EXPECT_THAT(json_hist, HasSubstr(absl::StrCat(kMemoryUsed, "Count: 1 ")));
  EXPECT_THAT(json_hist, Not(HasSubstr(absl::StrCat(kMemoryUsed, "Count: 1 Average: 0.0000"))));
  EXPECT_THAT(json_hist, Not(HasSubstr(kDataSize)));
  EXPECT_THAT(json_hist, Not(HasSubstr("Cardinality histogram")));
  EXPECT_THAT(json_hist, Not(HasSubstr("Items length histogram")));

  string stream_hist = section("stream");
  EXPECT_THAT(stream_hist, HasSubstr(absl::StrCat(kMemoryUsed, "Count: 1 ")));
  EXPECT_THAT(stream_hist, HasSubstr(absl::StrCat(kDataSize, "Count: 1 Average: 16.0")));
  EXPECT_THAT(stream_hist, HasSubstr("Cardinality histogram (number of elements in sets):\n"
                                     "Count: 1 Average: 2.0"));
  EXPECT_THAT(stream_hist, HasSubstr("Items length histogram:\nCount: 3 "));

  string bloom_hist = section("MBbloom--");
  EXPECT_THAT(bloom_hist, HasSubstr(absl::StrCat(kDataSize, "Count: 1 ")));
  EXPECT_THAT(bloom_hist, Not(HasSubstr(absl::StrCat(kDataSize, "Count: 1 Average: 0.0000"))));
}

TEST_F(GenericFamilyTest, DebugObjHistStreamTombstonesAndNodes) {
  for (unsigned i = 1; i <= 256; ++i) {
    EXPECT_EQ(Run({"XADD", "stream", StrCat(i, "-0"), "123", "456"}), StrCat(i, "-0"));
  }
  EXPECT_EQ(Run({"XADD", "stream", "257-0", "field", "value"}), "257-0");
  EXPECT_THAT(Run({"XDEL", "stream", "2-0"}), IntArg(1));

  string hist = Run({"DEBUG", "OBJHIST"}).GetString();
  EXPECT_THAT(hist, HasSubstr("Values - Data size (in-memory and tiered):\n"
                              "Count: 1 Average: 1540.0"));
  EXPECT_THAT(hist, HasSubstr("Cardinality histogram (number of elements in sets):\n"
                              "Count: 1 Average: 256.0"));
  EXPECT_THAT(hist, HasSubstr("Items length histogram:\nCount: 256 "));
}

TEST_F(GenericFamilyTest, ZInterStoreDeletesEmptySet) {
  for (int i = 0; i < 20; ++i) {
    Run({"SADDEX", "skey", "1", absl::StrCat("m", i)});
  }
  // ZINTERSTORE needs at least one non-empty input to reach ScoreMapFromSet.
  Run({"ZADD", "zkey", "1", "m0"});
  EXPECT_EQ(1, CheckedInt({"EXISTS", "skey"}));

  AdvanceTime(2000);

  // ZINTERSTORE iterates skey via IterateSet (inside ScoreMapFromSet),
  // triggering lazy expiry.  The empty set must be cleaned up.
  Run({"ZINTERSTORE", "zdest", "2", "skey", "zkey"});

  EXPECT_EQ(0, CheckedInt({"EXISTS", "skey"}));
}

TEST_F(GenericFamilyTest, ZUnionStoreDeletesEmptySet) {
  for (int i = 0; i < 20; ++i) {
    Run({"SADDEX", "skey", "1", absl::StrCat("m", i)});
  }
  EXPECT_EQ(1, CheckedInt({"EXISTS", "skey"}));

  AdvanceTime(2000);

  // ZUNIONSTORE iterates skey via IterateSet (inside ScoreMapFromSet),
  // triggering lazy expiry.  The empty set must be cleaned up.
  Run({"ZUNIONSTORE", "zdest", "1", "skey"});

  EXPECT_EQ(0, CheckedInt({"EXISTS", "skey"}));
}

// Iterator invalidation: deleting one input set must not break iteration over
// the remaining ones in UnionShardKeysWithScore.
TEST_F(GenericFamilyTest, ZUnionStoreMultipleEmptySets) {
  for (int i = 0; i < 20; ++i) {
    Run({"SADDEX", "s1", "1", absl::StrCat("a", i)});
    Run({"SADDEX", "s2", "1", absl::StrCat("b", i)});
    Run({"SADDEX", "s3", "1", absl::StrCat("c", i)});
  }

  AdvanceTime(2000);

  Run({"ZUNIONSTORE", "zdest", "3", "s1", "s2", "s3"});

  EXPECT_EQ(0, CheckedInt({"EXISTS", "s1"}));
  EXPECT_EQ(0, CheckedInt({"EXISTS", "s2"}));
  EXPECT_EQ(0, CheckedInt({"EXISTS", "s3"}));
}

TEST_F(GenericFamilyTest, SortByPatternDeletesEmptySet) {
  for (int i = 0; i < 20; ++i) {
    Run({"SADDEX", "skey", "1", absl::StrCat("m", i)});
  }
  EXPECT_EQ(1, CheckedInt({"EXISTS", "skey"}));

  AdvanceTime(2000);

  // SORT BY nosort iterates the set, triggering lazy member expiry.
  // The empty set must be cleaned up on its own — no prior command touching
  // the set is needed.
  Run({"SORT", "skey", "BY", "nosort"});

  EXPECT_EQ(0, CheckedInt({"EXISTS", "skey"}));
}

// Regression: OpFieldExpire for hashes calls SetFieldsExpireTime which triggers
// lazy field expiry via StringMap::Find(), but does not call DeleteIfEmpty
// afterward.  When all fields have expired, the hash remains in the DB with
// Size()==0.  A subsequent SAVE hits the DFATAL in SaveEntry.
TEST_F(GenericFamilyTest, FieldExpireHashDeletesEmptyHash) {
  // Create a hash with a short field-level TTL.
  Run({"HSETEX", "key", "1", "f1", "v1"});
  EXPECT_EQ(1, CheckedInt({"EXISTS", "key"}));

  AdvanceTime(2000);

  // FIELDEXPIRE on the already-expired field triggers lazy expiry via Find()
  // inside UpdateTTL.  Without the fix the hash remains as a zombie key.
  Run({"FIELDEXPIRE", "key", "5", "f1"});

  // The key must have been removed.
  EXPECT_EQ(0, CheckedInt({"EXISTS", "key"}));
}

// SHRINK calls set_time() then DenseSet::Shrink() which expires entries during
// bucket compaction.  If all entries expire, the key must be deleted.
TEST_F(GenericFamilyTest, ShrinkDeletesEmptyContainer) {
  for (int i = 0; i < 128; ++i) {
    Run({"HSETEX", "hkey", "1", absl::StrCat("f", i), "v"});
  }
  for (int i = 4; i < 128; ++i) {
    Run({"HDEL", "hkey", absl::StrCat("f", i)});
  }

  for (int i = 0; i < 128; ++i) {
    Run({"SADDEX", "skey", "1", absl::StrCat("m", i)});
  }
  for (int i = 4; i < 128; ++i) {
    Run({"SREM", "skey", absl::StrCat("m", i)});
  }

  AdvanceTime(2000);

  Run({"SHRINK", "hkey"});
  Run({"SHRINK", "skey"});

  // OAH containers already auto-shrank on HDEL/SREM, so SHRINK is a no-op; OAH's Shrink() also
  // never expires members, so the key survives either way.
  EXPECT_EQ(g_use_oah_map ? 1 : 0, CheckedInt({"EXISTS", "hkey"}));
  EXPECT_EQ(g_use_oah_set ? 1 : 0, CheckedInt({"EXISTS", "skey"}));
}

TEST_F(GenericFamilyTest, ExpireTime) {
  EXPECT_EQ(-2, CheckedInt({"EXPIRETIME", "foo"}));
  EXPECT_EQ(-2, CheckedInt({"PEXPIRETIME", "foo"}));
  Run({"set", "foo", "bar"});
  EXPECT_EQ(-1, CheckedInt({"EXPIRETIME", "foo"}));
  EXPECT_EQ(-1, CheckedInt({"PEXPIRETIME", "foo"}));

  // set expiry
  uint64_t expire_time_in_ms = TEST_current_time_ms + 5000;
  uint64_t expire_time_in_seconds = (expire_time_in_ms + 500) / 1000;
  Run({"pexpireat", "foo", absl::StrCat(expire_time_in_ms)});
  EXPECT_EQ(expire_time_in_seconds, CheckedInt({"EXPIRETIME", "foo"}));
  EXPECT_EQ(expire_time_in_ms, CheckedInt({"PEXPIRETIME", "foo"}));
}

TEST_F(GenericFamilyTest, SortDeletesEmptySet) {
  for (int i = 0; i < 20; ++i) {
    Run({"SADDEX", "skey", "1", absl::StrCat("m", i)});
  }

  AdvanceTime(2000);

  Run({"SISMEMBER", "skey", "m0"});
  // SISMEMBER must not delete the key by itself — SORT is the one that should clean up.
  EXPECT_EQ(1, CheckedInt({"EXISTS", "skey"}));

  Run({"SORT", "skey"});

  EXPECT_EQ(0, CheckedInt({"EXISTS", "skey"}));
}

TEST_F(GenericFamilyTest, RestoreOOM) {
  max_memory_limit = 20000000;
  Run({"set", "src", string(5000, 'x')});
  auto resp = Run({"dump", "src"});

  string dump = resp.GetString();

  // Let Dragonfly propagate max_memory_limit to shards. It does not have to be precise,
  // the loop should have enough time for the internal processes to progress.
  usleep(10000);
  unsigned i = 0;
  for (; i < 10000; ++i) {
    resp = Run({"restore", absl::StrCat("dst", i), "0", dump});
    if (resp != "OK")
      break;
  }
  ASSERT_LT(i, 10000);
  EXPECT_THAT(resp, ErrArg("Out of memory"));
}

TEST_F(GenericFamilyTest, Bug4466) {
  auto resp = Run({"SCAN", "9223372036854775808"});  // an invalid cursor should not crash us.
  EXPECT_THAT(resp, RespElementsAre("0", RespElementsAre()));
}

TEST_F(GenericFamilyTest, Unlink) {
  for (unsigned i = 0; i < 1000; ++i) {
    unsigned start = i * 10;
    vector<string> cmd = {"SADD", "s1"};
    for (unsigned j = 0; j < 10; ++j) {
      cmd.push_back(absl::StrCat("f", start + j));
    }
    auto resp = Run(absl::MakeSpan(cmd));
    ASSERT_THAT(resp, IntArg(10));
    cmd[1] = "s2";
    resp = Run(absl::MakeSpan(cmd));
    ASSERT_THAT(resp, IntArg(10));
  }
  auto resp = Run({"unlink", "s1", "s2"});
  EXPECT_THAT(resp, IntArg(2));
}

TEST_F(GenericFamilyTest, Copy) {
  RespExpr resp;
  string dest_val(32, 'z');
  string src_val(32, 'x');

  resp = Run({"mset", kShard1Key, src_val, kShard0Key, dest_val});
  ASSERT_EQ(resp, "OK");
  ASSERT_EQ(2, last_cmd_dbg_info_.shards_count);

  resp = Run({"COPY", kShard0AltKey, kShard0Key});
  ASSERT_THAT(resp, IntArg(0));

  resp = Run({"COPY", kShard0Key, "c"});
  ASSERT_THAT(resp, IntArg(1));
  ASSERT_EQ(dest_val, Run({"get", "c"}));

  resp = Run({"COPY", kShard1Key, kShard0Key, "REPLACE"});
  ASSERT_THAT(resp, IntArg(1));

  ASSERT_EQ(src_val, Run({"get", kShard1Key}));
  ASSERT_EQ(src_val, Run({"get", kShard0Key}));
  EXPECT_EQ(CheckedInt({"exists", kShard1Key, kShard0Key}), 2);

  const char* keys[2] = {kShard0Key, kShard1Key};

  auto ren_fb = pp_->at(0)->LaunchFiber([&] {
    for (size_t i = 0; i < 200; ++i) {
      int j = i % 2;
      auto resp = Run({"COPY", keys[j], keys[1 - j], "REPLACE"});
      ASSERT_THAT(resp, IntArg(1));
    }
  });

  auto exist_fb = pp_->at(2)->LaunchFiber([&] {
    for (size_t i = 0; i < 300; ++i) {
      ASSERT_EQ(2, CheckedInt({"exists", kShard1Key, kShard0Key}));
    }
  });

  exist_fb.Join();
  ren_fb.Join();
}

TEST_F(GenericFamilyTest, CopyNonString) {
  EXPECT_EQ(1, CheckedInt({"lpush", kShard1Key, "elem"}));

  auto resp = Run({"COPY", kShard1Key, kShard0Key});
  ASSERT_THAT(resp, IntArg(1));
  ASSERT_EQ(2, last_cmd_dbg_info_.shards_count);

  EXPECT_EQ(1, CheckedInt({"del", kShard1Key}));
  EXPECT_EQ(1, CheckedInt({"del", kShard0Key}));
}

TEST_F(GenericFamilyTest, CopyBinary) {
  const char kKey1[] = "\x01\x02\x03\x04";
  const char kKey2[] = "\x05\x06\x07\x08";

  Run({"set", kKey1, "bar"});
  Run({"COPY", kKey1, kKey2});
  EXPECT_EQ(Run({"get", kKey1}), "bar");
  EXPECT_EQ(Run({"get", kKey2}), "bar");
}

TEST_F(GenericFamilyTest, CopyTTL) {
  Run({"setex", "k1", "10", "bar"});

  ASSERT_THAT(Run({"COPY", "k1", "k2"}), IntArg(1));
  EXPECT_THAT(Run({"ttl", "k2"}), 10);
}

TEST_F(GenericFamilyTest, CopySameName) {
  ASSERT_THAT(Run({"COPY", "k1", "k1"}), ErrArg("source and destination objects are the same"));

  ASSERT_EQ(Run({"set", "k1", "v"}), "OK");
  ASSERT_THAT(Run({"COPY", "k1", "k1"}), ErrArg("source and destination objects are the same"));
}

TEST_F(GenericFamilyTest, CopyToDB) {
  // we don't support DB arg for now
  ASSERT_THAT(Run({"COPY", "k1", "k1", "DB", "SOME_DB"}), ErrArg("syntax error"));
}

TEST_F(GenericFamilyTest, CopyKeyExists) {
  Run({"set", "source", "value1"});
  Run({"set", "destination", "value2"});

  ASSERT_THAT(Run({"COPY", "source", "destination"}), IntArg(0));

  EXPECT_EQ(Run({"get", "destination"}), "value2");
  EXPECT_EQ(Run({"get", "source"}), "value1");

  ASSERT_THAT(Run({"COPY", "source", "destination", "REPLACE"}), IntArg(1));
  EXPECT_EQ(Run({"get", "destination"}), "value1");
}

TEST_F(GenericFamilyTest, HashFieldExpiryDuringDeserialize) {
  Run({"HSETEX", "src", "1", "field1", "value1"});

  // Advance time past field TTL - now field is expired
  AdvanceTime(2000);

  Run({"RENAME", "src", "dst"});
}

TEST_F(GenericFamilyTest, SortNegativeLimit) {
  Run({"lpush", "list-neg", "1", "2", "3", "4", "5"});

  // Negative offset
  auto resp = Run({"sort", "list-neg", "LIMIT", "-1", "2"});
  ASSERT_THAT(resp, ErrArg("value is not an integer"));

  // Negative limit
  resp = Run({"sort", "list-neg", "LIMIT", "0", "-1"});
  ASSERT_THAT(resp, ErrArg("value is not an integer"));

  // Both negative
  resp = Run({"sort", "list-neg", "LIMIT", "-1", "-1"});
  ASSERT_THAT(resp, ErrArg("value is not an integer"));
}

TEST_F(GenericFamilyTest, SortLimitOverflow) {
  Run({"rpush", "l", "1", "2", "3", "4", "5"});

  EXPECT_THAT(Run({"sort", "l", "LIMIT", "4294967295", "2"}), ArrLen(0));
  EXPECT_THAT(Run({"sort", "l", "LIMIT", "2", "4294967295"}).GetVec(), ElementsAre("3", "4", "5"));

  EXPECT_THAT(Run({"sort", "l", "LIMIT", "4294967295", "2", "STORE", "dst"}), IntArg(0));
  EXPECT_THAT(Run({"exists", "dst"}), IntArg(0));

  EXPECT_EQ(Run({"ping"}), "PONG");
}

TEST_F(GenericFamilyTest, SortBy) {
  Run({"del", "list-1"});
  Run({"lpush", "list-1", "1", "2", "3"});
  Run({"set", "w_1", "30"});
  Run({"set", "w_2", "20"});
  Run({"set", "w_3", "10"});

  // standard sort
  auto resp = Run({"sort", "list-1", "BY", "w_*"});
  ASSERT_THAT(resp, RespElementsAre("3", "2", "1"));

  // desc
  ASSERT_THAT(Run({"sort", "list-1", "BY", "w_*", "DESC"}), RespElementsAre("1", "2", "3"));

  // alpha
  Run({"set", "s_1", "c"});
  Run({"set", "s_2", "b"});
  Run({"set", "s_3", "a"});
  ASSERT_THAT(Run({"sort", "list-1", "BY", "s_*", "ALPHA"}), RespElementsAre("3", "2", "1"));

  // nosort, lpush reverses order, so 3, 2, 1 is insertion order (or close to it)
  ASSERT_THAT(Run({"sort", "list-1", "BY", "nosort"}), RespElementsAre("3", "2", "1"));

  // missing keys -> 0
  Run({"del", "w_1"});
  ASSERT_THAT(Run({"sort", "list-1", "BY", "w_*"}), RespElementsAre("1", "3", "2"));  // 0, 10, 20

  // BY pattern with LIMIT - test pagination works correctly
  Run({"set", "w_1", "30"});  // restore w_1
  // Sorted order: 3 (w_3=10), 2 (w_2=20), 1 (w_1=30). LIMIT 1 2 skips first, returns next 2
  ASSERT_THAT(Run({"sort", "list-1", "BY", "w_*", "LIMIT", "1", "2"}), RespElementsAre("2", "1"));

  // hash field, a missing one sorts as 0
  Run({"hset", "h_1", "w", "1"});
  Run({"hset", "h_3", "w", "2"});
  ASSERT_THAT(Run({"sort", "list-1", "BY", "h_*->w"}), RespElementsAre("2", "1", "3"));

  // multiple asterisks should result in syntax error
  ASSERT_THAT(Run({"sort", "list-1", "BY", "w_*_*"}), ErrArg("syntax error"));
}

TEST_F(GenericFamilyTest, SortGet) {
  // Setup test data
  Run({"del", "mylist"});
  Run({"lpush", "mylist", "1", "2", "3"});
  Run({"set", "obj_1", "first"});
  Run({"set", "obj_2", "second"});
  Run({"set", "obj_3", "third"});
  Run({"set", "weight_1", "30"});
  Run({"set", "weight_2", "20"});
  Run({"set", "weight_3", "10"});

  // Test 1: Basic GET with single pattern (sorted numerically: 1,2,3)
  auto resp = Run({"sort", "mylist", "GET", "obj_*"});
  ASSERT_THAT(resp, RespElementsAre("first", "second", "third"));

  // Test 2: GET with special # pattern (returns element itself, sorted: 1,2,3)
  resp = Run({"sort", "mylist", "GET", "#"});
  ASSERT_THAT(resp, RespElementsAre("1", "2", "3"));

  // Test 3: Multiple GET patterns
  resp = Run({"sort", "mylist", "GET", "#", "GET", "obj_*"});
  ASSERT_THAT(resp, RespElementsAre("1", "first", "2", "second", "3", "third"));

  // Test 4: GET with BY pattern (sorted by weight: 3(10), 2(20), 1(30))
  resp = Run({"sort", "mylist", "BY", "weight_*", "GET", "obj_*"});
  ASSERT_THAT(resp, RespElementsAre("third", "second", "first"));

  // Test 5: Multiple GET patterns with BY
  resp = Run({"sort", "mylist", "BY", "weight_*", "GET", "#", "GET", "obj_*"});
  ASSERT_THAT(resp, RespElementsAre("3", "third", "2", "second", "1", "first"));

  // Test 6: GET of a missing or non-string key returns null, STORE keeps an empty string
  Run({"del", "obj_2"});
  resp = Run({"sort", "mylist", "GET", "obj_*"});
  ASSERT_THAT(resp, RespElementsAre("first", ArgType(RespExpr::NIL), "third"));
  resp = Run({"sort", "mylist", "BY", "nosort", "GET", "obj_*"});
  ASSERT_THAT(resp, RespElementsAre("third", ArgType(RespExpr::NIL), "first"));
  ASSERT_THAT(Run({"sort", "mylist", "GET", "obj_*", "STORE", "result"}), IntArg(3));
  ASSERT_THAT(Run({"lrange", "result", "0", "-1"}), RespElementsAre("first", "", "third"));
  Run({"hset", "obj_2", "f", "v"});

  // "->field" after the '*' reads a hash field, null for a missing field or a non-hash key.
  const auto kNil = ArgType(RespExpr::NIL);
  resp = Run({"sort", "mylist", "GET", "obj_*", "GET", "obj_*->f", "GET", "obj_*->x"});
  ASSERT_THAT(resp, RespElementsAre("first", kNil, kNil, kNil, "v", kNil, "third", kNil, kNil));
  Run({"set", "obj_2->", "arrow"});  // an empty field is a part of the key name
  ASSERT_THAT(Run({"sort", "mylist", "GET", "obj_*->"}), RespElementsAre(kNil, "arrow", kNil));
  Run({"hsetex", "ttl_1", "100", "f", "alive"});
  Run({"hsetex", "ttl_2", "1", "f", "v"});  // an expired field is null
  AdvanceTime(2000);
  ASSERT_THAT(Run({"sort", "mylist", "GET", "ttl_*->f"}), RespElementsAre("alive", kNil, kNil));

  // Restore obj_2 for further tests
  Run({"set", "obj_2", "second"});

  // Test 7: GET with DESC (sorted DESC: 3,2,1)
  resp = Run({"sort", "mylist", "DESC", "GET", "obj_*"});
  ASSERT_THAT(resp, RespElementsAre("third", "second", "first"));

  // Test 8: GET with ALPHA
  Run({"del", "strlist"});
  Run({"lpush", "strlist", "c", "b", "a"});
  Run({"set", "obj_a", "alpha"});
  Run({"set", "obj_b", "beta"});
  Run({"set", "obj_c", "gamma"});
  resp = Run({"sort", "strlist", "ALPHA", "GET", "obj_*"});
  ASSERT_THAT(resp, RespElementsAre("alpha", "beta", "gamma"));

  // Test 9: GET with LIMIT
  resp = Run({"sort", "mylist", "GET", "#", "GET", "obj_*", "LIMIT", "1", "2"});
  ASSERT_THAT(resp, RespElementsAre("2", "second", "3", "third"));

  // Test 10: GET with STORE
  resp = Run({"sort", "mylist", "GET", "#", "GET", "obj_*", "STORE", "result"});
  ASSERT_THAT(resp, IntArg(6));  // 3 elements * 2 GET patterns = 6 stored values
  resp = Run({"lrange", "result", "0", "-1"});
  ASSERT_THAT(resp, RespElementsAre("1", "first", "2", "second", "3", "third"));

  // Test 11: GET with BY nosort
  resp = Run({"sort", "mylist", "BY", "nosort", "GET", "obj_*"});
  ASSERT_THAT(resp, RespElementsAre("third", "second", "first"));  // insertion order

  // Test 12: GET pattern validation (multiple asterisks should error)
  ASSERT_THAT(Run({"sort", "mylist", "GET", "obj_*_*"}), ErrArg("syntax error"));

  // Test 13: GET with empty list
  Run({"del", "emptylist"});
  Run({"lpush", "emptylist", "placeholder"});
  Run({"lpop", "emptylist"});
  resp = Run({"sort", "emptylist", "GET", "obj_*"});
  ASSERT_THAT(resp, ArrLen(0));

  // Test 14: GET with literal pattern (no asterisk) forms no key and returns null
  Run({"set", "fixed_key", "fixed_value"});
  resp = Run({"sort", "mylist", "GET", "fixed_key"});
  ASSERT_THAT(resp, RespElementsAre(kNil, kNil, kNil));

  // Test 15: SORT_RO with GET
  resp = Run({"sort_ro", "mylist", "GET", "#", "GET", "obj_*"});
  ASSERT_THAT(resp, RespElementsAre("1", "first", "2", "second", "3", "third"));
}

TEST_F(GenericFamilyTest, DelexJournal) {
  pp_->at(Shard("lock", shard_set->size()))->Await([&] {
    journal::AcquireUser();
    absl::Cleanup release_journal = [] { journal::ReleaseUser(); };
    const vector<string_view> commands[] = {{"delex", "lock", "IFEQ", "token"}, {"delex", "lock"}};
    for (const auto& cmd : commands) {
      SCOPED_TRACE(absl::StrJoin(cmd, " "));
      ASSERT_EQ(Run({"set", "lock", "token"}), "OK");
      const auto lsn = journal::GetLsn();
      EXPECT_THAT(Run({"delex", "lock", "IFEQ", "wrong"}), IntArg(0));
      ASSERT_EQ(journal::GetLsn(), lsn);

      EXPECT_THAT(Run(cmd), IntArg(1));
      ASSERT_EQ(journal::GetLsn(), lsn + 1);
      io::BytesSource source{journal::GetEntry(lsn)};
      JournalReader reader{&source, 0};
      journal::ParsedEntry entry;
      ASSERT_FALSE(reader.ReadEntry(&entry));
      ASSERT_EQ(entry.cmd.size(), 2);
      EXPECT_EQ(entry.cmd[0], "DEL");
      EXPECT_EQ(entry.cmd[1], "lock");
    }
  });
}

TEST_F(GenericFamilyTest, Delex) {
  // DELEX without condition behaves like DEL
  Run({"set", "key1", "value1"});
  EXPECT_EQ(1, CheckedInt({"delex", "key1"}));
  EXPECT_THAT(Run({"get", "key1"}), ArgType(RespExpr::NIL));

  // DELEX on non-existent key returns 0
  EXPECT_EQ(0, CheckedInt({"delex", "nonexistent"}));

  // DELEX IFEQ deletes when values match
  Run({"set", "key2", "value2"});
  EXPECT_EQ(1, CheckedInt({"delex", "key2", "IFEQ", "value2"}));
  EXPECT_THAT(Run({"get", "key2"}), ArgType(RespExpr::NIL));

  // DELEX IFEQ does not delete when values differ, nor abort a transaction that WATCHes the key
  Run({"set", "key3", "value3"});
  Run({"watch", "key3"});
  EXPECT_EQ(0, CheckedInt({"delex", "key3", "IFEQ", "wrongvalue"}));
  Run({"multi"});
  Run({"get", "key3"});
  EXPECT_THAT(Run({"exec"}), RespArray(ElementsAre("value3")));

  // DELEX IFNE deletes when values differ
  Run({"set", "key4", "value4"});
  EXPECT_EQ(1, CheckedInt({"delex", "key4", "IFNE", "differentvalue"}));
  EXPECT_THAT(Run({"get", "key4"}), ArgType(RespExpr::NIL));

  // DELEX IFNE does not delete when values match
  Run({"set", "key5", "value5"});
  EXPECT_EQ(0, CheckedInt({"delex", "key5", "IFNE", "value5"}));
  EXPECT_EQ(Run({"get", "key5"}), "value5");

  // DELEX IFDEQ tests - get digest first and use it
  Run({"set", "key6", "value6"});
  auto digest = Run({"digest", "key6"});
  string_view digest_str = ToSV(digest.GetBuf());
  EXPECT_EQ(1, CheckedInt({"delex", "key6", "IFDEQ", string(digest_str)}));
  EXPECT_THAT(Run({"get", "key6"}), ArgType(RespExpr::NIL));

  // DELEX IFDEQ does not delete when digests differ
  Run({"set", "key7", "value7"});
  EXPECT_EQ(0, CheckedInt({"delex", "key7", "IFDEQ", "0000000000000000"}));
  EXPECT_EQ(Run({"get", "key7"}), "value7");

  // DELEX IFDNE deletes when digests differ
  Run({"set", "key8", "value8"});
  EXPECT_EQ(1, CheckedInt({"delex", "key8", "IFDNE", "0000000000000000"}));
  EXPECT_THAT(Run({"get", "key8"}), ArgType(RespExpr::NIL));

  // DELEX IFDNE does not delete when digests match
  Run({"set", "key9", "value9"});
  auto digest9 = Run({"digest", "key9"});
  string_view digest9_str = ToSV(digest9.GetBuf());
  EXPECT_EQ(0, CheckedInt({"delex", "key9", "IFDNE", string(digest9_str)}));
  EXPECT_EQ(Run({"get", "key9"}), "value9");

  Run({"lpush", "list1", "item"});
  EXPECT_THAT(Run({"delex", "list1", "IFEQ", "item"}), ErrArg("WRONGTYPE"));

  // DELEX with invalid option returns syntax error
  Run({"set", "key10", "value10"});
  EXPECT_THAT(Run({"delex", "key10", "INVALID", "value"}), ErrArg("Unknown subcommand"));

  // DELEX with too many arguments returns error
  EXPECT_THAT(Run({"delex", "key", "IFEQ", "val", "extra"}), ErrArg("wrong number of arguments"));

  EXPECT_THAT(Run({"delex", "key11", "randomarg"}), ErrArg("wrong number of arguments"));
  EXPECT_THAT(Run({"delex", "key12", "IFEQ"}), ErrArg("wrong number of arguments"));
  EXPECT_THAT(Run({"delex", "key13", "xyz"}), ErrArg("wrong number of arguments"));
}

TEST_F(GenericFamilyTest, Rm) {
  // Basic: RM 0 on empty db returns [0, 0]
  auto resp = Run({"rm", "0"});
  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec()[0], "0");
  EXPECT_THAT(resp.GetVec()[1], IntArg(0));

  // With MATCH arg — still parses OK
  resp = Run({"rm", "0", "match", "foo*"});
  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec()[1], IntArg(0));

  // With TYPE arg — still parses OK
  resp = Run({"rm", "0", "type", "string"});
  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec()[1], IntArg(0));

  // With COUNT arg — still parses OK
  resp = Run({"rm", "0", "match", "foo*", "count", "100"});
  ASSERT_THAT(resp, ArrLen(2));

  // Invalid cursor → error
  resp = Run({"rm", "notanumber"});
  EXPECT_THAT(resp, ErrArg("invalid cursor"));

  // Invalid options → syntax error
  resp = Run({"rm", "0", "badopt"});
  EXPECT_THAT(resp, ErrArg("syntax"));
}

TEST_F(GenericFamilyTest, RmDeletesMatchingKeys) {
  for (int i = 0; i < 10; ++i)
    Run({"set", absl::StrCat("foo", i), "val"});
  for (int i = 0; i < 5; ++i)
    Run({"set", absl::StrCat("bar", i), "val"});

  // Delete all foo* keys by iterating until cursor returns 0
  uint32_t total_deleted = 0;
  uint64_t cursor = 0;
  do {
    auto resp = Run({"rm", absl::StrCat(cursor), "match", "foo*", "count", "100"});
    ASSERT_THAT(resp, ArrLen(2));
    ASSERT_TRUE(absl::SimpleAtoi(resp.GetVec()[0].GetString(), &cursor));
    total_deleted += resp.GetVec()[1].GetInt().value();
  } while (cursor != 0);

  EXPECT_EQ(total_deleted, 10u);

  // foo* keys are gone, bar* keys remain
  EXPECT_EQ(Run({"exists", "foo0"}), 0);
  EXPECT_EQ(Run({"exists", "bar0"}), 1);
  EXPECT_EQ(Run({"dbsize"}), 5);
}

// RM is a no-key transaction, so it must run correctly as one command inside MULTI/EXEC: it
// concludes its own hops without ending the surrounding EXEC, and commands after it still run.
TEST_F(GenericFamilyTest, RmInsideMulti) {
  Run({"set", "x", "1"});
  Run({"sadd", "y", "a", "b"});

  Run({"multi"});
  Run({"set", "x", "2"});
  Run({"rm", "0", "match", "y", "count", "10"});
  Run({"get", "x"});
  auto exec = Run({"exec"});

  ASSERT_THAT(exec, ArrLen(3));
  EXPECT_EQ(exec.GetVec()[0], "OK");
  EXPECT_THAT(exec.GetVec()[1], ArrLen(2));              // RM reply: [cursor, deleted]
  EXPECT_THAT(exec.GetVec()[1].GetVec()[1], IntArg(1));  // y deleted
  EXPECT_EQ(exec.GetVec()[2], "2");                      // GET x ran after RM

  EXPECT_EQ(Run({"exists", "y"}), 0);
  EXPECT_EQ(Run({"get", "x"}), "2");
}

TEST_F(GenericFamilyTest, RmDuringClientPauseDeletes) {
  absl::Cleanup unpause = [this] { Run({"client", "unpause"}); };

  Run({"set", "hello", "world", "px", "1000"});
  Run({"client", "pause", "60000", "write"});

  AdvanceTime(2000);

  EXPECT_THAT(Run({"keys", "*"}), RespElementsAre());
  ASSERT_THAT(Run({"dbsize"}), IntArg(1));

  const auto resp = RunPrivileged({"rm", "0", "match", "hello"});
  EXPECT_EQ(resp.GetVec()[1].GetInt().value(), 1);
  EXPECT_THAT(Run({"dbsize"}), IntArg(0));
}

// Verifies that long-running container iteration is yielding.
// This test uses a sorted set iteration path, but the same yielding
// behavior is expected for other containers (SET, HASH, LIST) with non
// listpack encodings.
TEST_F(GenericFamilyTest, ContainerIterationYields) {
  // Build a large sorted set that will be encoded as SKIPLIST.
  constexpr int N = 500'000;
  for (int start = 0; start < N; start += 1'000) {
    std::vector<std::string> args = {"zadd", "zs"};
    for (int i = start; i < start + 1000; i++) {
      args.push_back(StrCat(i));
      args.push_back(StrCat("m:", i));
    }
    Run(absl::Span<const std::string>(args));
  }

  // Run IterateSortedSet directly on the shard and verify that the
  // long-running iteration path triggers fiber preemption.
  uint64_t delta = 0;
  ShardId sid = Shard("zs", shard_set->size());
  shard_set->Await(sid, [&delta] {
    auto& db = namespaces->GetDefaultNamespace().GetDbSlice(EngineShard::tlocal()->shard_id());
    auto* table = db.GetDBTable(0);
    auto it = table->prime.Find(string_view{"zs"});
    ASSERT_EQ(it->second.Encoding(), OBJ_ENCODING_SKIPLIST);
    uint64_t before = ThisFiber::GetPreemptCount();
    container_utils::IterateSortedSet(it->second,
                                      [](container_utils::ContainerEntry, double) { return true; });
    delta = ThisFiber::GetPreemptCount() - before;
  });

  // Iteration should yield at least once during long-running execution.
  EXPECT_GT(delta, 0);
}

// Verifies that a yielding container iteration is protected by its read transaction.
// While a read transaction iterates over a large list and yields, a concurrent
// fiber performs RPUSH operations. The key must not be modified while the read
// transaction is running.
TEST_F(GenericFamilyTest, ConcurrentWritesDuringContainerYield) {
  absl::FlagSaver fs;
  absl::SetFlag(&FLAGS_container_iteration_yield_interval_usec, 1);

  constexpr int kListSize = 75'000;
  constexpr int kIterations = 50;
  constexpr int kPushIterations = 100'000;
  constexpr int kWriterFibersPerShard = 8;
  const char* key = "list1";
  constexpr int kBatch = 1'000;

  vector<string> batch_args = {"RPUSH", key};
  batch_args.insert(batch_args.end(), kBatch, "A");
  for (int start = 0; start < kListSize; start += kBatch) {
    Run(absl::Span<const string>(batch_args));
  }

  atomic_bool done{false};

  // Run the iterator through a read-only transaction so the size check happens
  // while the key's shared lock is held, including across iteration yields. Calling
  // LRANGE directly would not let the test atomically observe whether the key changed
  // during the command, so this uses the same transaction shape and checks the QList
  // size inside the transaction callback.
  auto verify_yielding_iteration_is_protected = [&] {
    static CommandId cid{"CONTAINER_ITERATION", CO::READONLY, 1, 1, 1};
    boost::intrusive_ptr<Transaction> tx(new Transaction{&cid});

    CmdArgVec args{key};
    OpStatus init_status = tx->InitByArgs(&namespaces->GetDefaultNamespace(), 0, CmdArgList{args});
    CHECK_EQ(init_status, OpStatus::OK);

    auto cb = [&](Transaction* tx, EngineShard* shard) -> OpResult<void> {
      auto op_args = tx->GetOpArgs(shard);
      auto res = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, key, OBJ_LIST);
      CHECK(res);
      const auto& it = res.value();
      EXPECT_EQ(it->second.Encoding(), kEncodingQL2);
      // Compare size before/after iteration to verify that the key was not modified.
      size_t size_before = it->second.Size();
      uint64_t preempt_before = ThisFiber::GetPreemptCount();
      container_utils::IterateList(it->second,
                                   [](container_utils::ContainerEntry) { return true; });
      uint64_t preempt_delta = ThisFiber::GetPreemptCount() - preempt_before;
      EXPECT_EQ(size_before, it->second.Size());
      EXPECT_GT(preempt_delta, 0);
      return OpStatus::OK;
    };

    OpResult<void> result = tx->ScheduleSingleHopT(std::move(cb));
    EXPECT_EQ(result.status(), OpStatus::OK);
  };

  auto reader = pp_->at(0)->LaunchFiber([&] {
    for (int i = 0; i < kIterations; i++) {
      verify_yielding_iteration_is_protected();
    }
    done.store(true);
  });

  vector<Fiber> writer_fibers;
  writer_fibers.reserve(2 * kWriterFibersPerShard);

  auto launch_writers = [&](unsigned proactor_index, string_view value) {
    for (int fiber_index = 0; fiber_index < kWriterFibersPerShard; fiber_index++) {
      writer_fibers.push_back(
          pp_->at(proactor_index)->LaunchFiber([&, proactor_index, fiber_index, value] {
            string id = StrCat("shard_", proactor_index, "_", fiber_index);
            for (int i = 0; i < kPushIterations && !done.load(); i++) {
              Run(id, {"RPUSH", key, value});
            }
          }));
    }
  };

  // Writers in same shard.
  launch_writers(0, "B");

  // Writers from different shard.
  launch_writers(1, "C");

  reader.Join();
  for (Fiber& writer : writer_fibers) {
    writer.Join();
  }
}

// RM runs as a no-key transaction, so a scan+delete hop executes as the shard's running_tx: it
// cannot run while another transaction is parked mid-container-walk on that shard. It waits its
// turn instead of freeing the value under the walk. This is the regression test for the fuzzer
// use-after-free (SORT_RO walking a list while RM deletes it).
TEST_F(GenericFamilyTest, RmWaitsForContainerYield) {
  // Put the list on shard 0 so RM's first hop targets exactly the shard holding the parked walk.
  const unsigned shard_count = shard_set->size();
  string key;
  for (int i = 0; key.empty(); ++i) {
    string candidate = absl::StrCat("list", i);
    if (Shard(candidate, shard_count) == 0)
      key = candidate;
  }

  constexpr int kListSize = 20'000;
  constexpr int kBatch = 1'000;
  vector<string> batch_args = {"rpush", key};
  batch_args.insert(batch_args.end(), kBatch, "v");
  for (int pushed = 0; pushed < kListSize; pushed += kBatch) {
    Run(absl::Span<const string>(batch_args));
  }

  atomic_bool walk_started{false};
  atomic_bool release_walk{false};
  auto reader = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
    static CommandId cid{"RM_ITERATION", CO::READONLY, 1, 1, 1};
    boost::intrusive_ptr<Transaction> tx(new Transaction{&cid});
    CmdArgVec args{key};
    ASSERT_EQ(tx->InitByArgs(&namespaces->GetDefaultNamespace(), 0, CmdArgList{args}),
              OpStatus::OK);

    auto cb = [&](Transaction* tx, EngineShard* shard) -> OpResult<void> {
      auto op_args = tx->GetOpArgs(shard);
      auto res = op_args.GetDbSlice().FindReadOnly(op_args.db_cntx, key, OBJ_LIST);
      CHECK(res);

      size_t visited = 0;
      container_utils::IterateList(res.value()->second, [&](container_utils::ContainerEntry) {
        walk_started.store(true);
        while (!release_walk.load())  // hold the walk parked while RM tries to run
          ThisFiber::SleepFor(std::chrono::milliseconds(1));
        ++visited;
        return true;
      });
      EXPECT_EQ(visited, kListSize);  // the value stayed live for the whole walk
      return OpStatus::OK;
    };
    EXPECT_EQ(tx->ScheduleSingleHopT(std::move(cb)).status(), OpStatus::OK);
  });

  RespExpr rm_resp;
  auto remover = pp_->at(1)->LaunchFiber([&] {
    for (int spin = 0; spin < 100'000 && !walk_started.load(); ++spin)
      ThisFiber::Yield();
    // Blocks behind the parked walk on shard 0 until it is released, then deletes.
    rm_resp = Run("remover", {"rm", "0", "match", key, "count", "10"});
  });

  // Release the walk only once RM has actually queued its transaction behind the running walk on
  // shard 0. The parked read ran optimistically and is not itself in the queue, so a non-empty
  // queue means RM is waiting. A fixed sleep could let the walk finish before RM even schedules
  // and never exercise the overlap.
  bool rm_queued = false;
  for (int spin = 0; spin < 5'000 && !rm_queued; ++spin) {
    shard_set->Await(0, [&] { rm_queued = !EngineShard::tlocal()->txq()->Empty(); });
    if (!rm_queued)
      ThisFiber::SleepFor(std::chrono::milliseconds(1));
  }
  release_walk.store(true);

  reader.Join();
  remover.Join();

  EXPECT_TRUE(rm_queued) << "RM did not queue behind the parked walk; overlap not exercised";

  // RM waited the walk out rather than crashing or deferring, and deleted the key. Drain to the
  // final cursor instead of assuming one pass: RM's time budget may split the pass across calls.
  ASSERT_THAT(rm_resp, ArrLen(2));
  uint32_t total = rm_resp.GetVec()[1].GetInt().value_or(0);
  string cursor = rm_resp.GetVec()[0].GetString();
  for (int call = 0; cursor != "0" && call < 100; ++call) {
    RespExpr resp = Run({"rm", cursor, "match", key, "count", "10"});
    ASSERT_THAT(resp, ArrLen(2)) << call;
    total += resp.GetVec()[1].GetInt().value_or(0);
    cursor = resp.GetVec()[0].GetString();
  }
  EXPECT_EQ(cursor, "0");
  EXPECT_EQ(total, 1u);
  EXPECT_THAT(Run({"exists", key}), IntArg(0));
}

// Regression test for SORT BY nosort STORE inside MULTI/EXEC does a
// non-concluding Execute() hop to fetch elements, then falls through to the
// unsorted reply path without a concluding hop or Conclude().
// This leaves the parent transaction as continuation_trans_ on the shard.
// When the EXEC transaction is later destroyed, continuation_trans_ becomes
// a dangling pointer, crashing in DisarmInShard() on the next EXEC.
TEST_F(GenericFamilyTest, SortByNosortStoreInMulti) {
  absl::FlagSaver fs;
  absl::SetFlag(&FLAGS_multi_exec_squash, true);

  Run({"lpush", "mylist", "c", "b", "a"});

  // SORT BY nosort STORE goes through ExecuteStandalone (multi-key, possibly
  // cross-shard) and calls Execute(fetch_cb, conclude=false) on the parent
  // EXEC transaction but never concludes it.
  for (int i = 0; i < 10; ++i) {
    Run({"multi"});
    Run({"set", "x", StrCat(i)});
    Run({"sort", "mylist", "BY", "nosort", "STORE", "dest"});
    auto resp = Run({"exec"});
    ASSERT_THAT(resp, ArrLen(2));
  }

  // Verify the store actually happened and the server is healthy.
  EXPECT_THAT(Run({"lrange", "dest", "0", "-1"}), ArrLen(3));
  EXPECT_EQ(Run({"get", "x"}), "9");
}

// Regression test for https://github.com/dragonflydb/dragonfly/issues/7052
// Heartbeat-driven key expiry must not call SendMessages inside a fiber-atomic section.
TEST_F(GenericFamilyTest, KeyspaceNotificationNoAtomicSectionOnExpiry) {
  const string prev_notify =
      Run({"CONFIG", "GET", "notify_keyspace_events"}).GetVec()[1].GetString();
  Run({"CONFIG", "SET", "notify_keyspace_events", "EX"});
  absl::Cleanup restore_notify = [&] {
    Run({"CONFIG", "SET", "notify_keyspace_events", prev_notify});
  };

  single_response_ = false;
  auto sub_resp = pp_->at(1)->Await([&] { return Run({"subscribe", "__keyevent@0__:expired"}); });
  ASSERT_THAT(sub_resp, ArrLen(3));

  Run({"set", "mykey", "myval"});
  Run({"expire", "mykey", "1"});
  AdvanceTime(1100);

  // Drive expiry the same way the heartbeat does: DeleteExpiredStep queues events,
  // which are sent outside the atomic section (see issue #7052).
  shard_set->RunBlockingInParallel([](EngineShard* shard) {
    DbSlice& db_slice = namespaces->GetDefaultNamespace().GetDbSlice(shard->shard_id());
    DbContext db_cntx;
    db_cntx.db_index = 0;
    db_cntx.time_now_ms = TEST_current_time_ms;
    db_slice.DeleteExpiredStep(db_cntx, 100);
    db_slice.SendQueuedExpiredKeyEvents();
  });

  // Flush all async dispatch callbacks so the subscriber's thread receives the message.
  pp_->AwaitFiberOnAll([](util::ProactorBase*) {});

  ASSERT_EQ(1u, SubscriberMessagesLen("IO1"));
  const auto& msg = GetPublishedMessage("IO1", 0);
  EXPECT_EQ("__keyevent@0__:expired", msg.channel);
  EXPECT_EQ("mykey", msg.message);
}

// SCAN expires keys while traversing inside an atomic section. The expired event must be sent
// after the traversal, not from inside it.
TEST_F(GenericFamilyTest, KeyspaceNotificationOnScanExpiry) {
  const string prev_notify =
      Run({"CONFIG", "GET", "notify_keyspace_events"}).GetVec()[1].GetString();
  Run({"CONFIG", "SET", "notify_keyspace_events", "EX"});
  absl::Cleanup restore_notify = [&] {
    Run({"CONFIG", "SET", "notify_keyspace_events", prev_notify});
  };

  single_response_ = false;
  auto sub_resp = pp_->at(1)->Await([&] { return Run({"subscribe", "__keyevent@0__:expired"}); });
  ASSERT_THAT(sub_resp, ArrLen(3));

  Run({"set", "mykey", "myval", "PX", "10"});
  AdvanceTime(20);

  auto resp = Run({"scan", "0"});
  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec()[1], ArrLen(0));

  pp_->AwaitFiberOnAll([](util::ProactorBase*) {});

  ASSERT_EQ(1u, SubscriberMessagesLen("IO1"));
  EXPECT_EQ("mykey", GetPublishedMessage("IO1", 0).message);
}

// Inserting into a full bucket garbage-collects expired keys inside an atomic section. Their
// expired events must be sent after the insert, not from inside it.
TEST_F(GenericFamilyTest, KeyspaceNotificationOnGarbageCollect) {
  const string prev_notify =
      Run({"CONFIG", "GET", "notify_keyspace_events"}).GetVec()[1].GetString();
  Run({"CONFIG", "SET", "notify_keyspace_events", "EX"});
  absl::Cleanup restore_notify = [&] {
    Run({"CONFIG", "SET", "notify_keyspace_events", prev_notify});
  };

  single_response_ = false;
  auto sub_resp = pp_->at(1)->Await([&] { return Run({"subscribe", "__keyevent@0__:expired"}); });
  ASSERT_THAT(sub_resp, ArrLen(3));

  constexpr unsigned kNumKeys = 20000;
  Run({"debug", "populate", absl::StrCat(kNumKeys), "old", "8", "EXPIRE", "1", "2"});
  AdvanceTime(3000);
  Run({"debug", "populate", absl::StrCat(kNumKeys), "new", "8"});

  EXPECT_GT(GetMetrics().events.garbage_collected, 0u);

  // The heartbeat expires some of the old keys too. Expire the rest with a full SCAN, so every
  // old key must have produced exactly one event, whichever path expired it.
  string cursor = "0";
  do {
    auto resp = Run({"scan", cursor, "count", "1000"});
    ASSERT_THAT(resp, ArrLen(2));
    cursor = resp.GetVec()[0].GetString();
  } while (cursor != "0");

  pp_->AwaitFiberOnAll([](util::ProactorBase*) {});
  EXPECT_EQ(SubscriberMessagesLen("IO1"), kNumKeys);
}

// A rejected CONFIG SET must not leave the invalid value observable: CONFIG GET has to keep
// returning the previous value (a poisoned raw flag would also crash later flag consumers).
TEST_F(GenericFamilyTest, ConfigSetRejectedValueRollsBack) {
  auto initial = Run({"CONFIG", "GET", "notify_keyspace_events"});
  ASSERT_THAT(initial, ArrLen(2));
  const string prev = initial.GetVec()[1].GetString();

  EXPECT_THAT(Run({"CONFIG", "SET", "notify_keyspace_events", "nonsense"}),
              ErrArg("CONFIG SET failed"));
  auto resp = Run({"CONFIG", "GET", "notify_keyspace_events"});
  EXPECT_THAT(resp.GetVec(), ElementsAre("notify_keyspace_events", prev));
}

// CONFIG SET notify_keyspace_events must apply to every namespace, not only the default one,
// and namespaces created afterwards must inherit the current setting.
TEST_F(GenericFamilyTest, ConfigNotifyAppliesToAllNamespaces) {
  Namespace* ns = pp_->at(0)->Await([] { return &namespaces->GetOrInsert("ns1"); });

  const string prev_notify =
      Run({"CONFIG", "GET", "notify_keyspace_events"}).GetVec()[1].GetString();
  Run({"CONFIG", "SET", "notify_keyspace_events", "EX"});
  // Scoped so a fatal assertion below cannot leak the setting into other tests.
  absl::Cleanup restore_notify = [&] {
    Run({"CONFIG", "SET", "notify_keyspace_events", prev_notify});
  };

  for (unsigned i = 0; i < shard_set->size(); ++i) {
    EXPECT_TRUE(ns->GetDbSlice(i).IsExpiredEventsRecording()) << i;
  }

  Namespace* late_ns = pp_->at(0)->Await([] { return &namespaces->GetOrInsert("ns2"); });
  for (unsigned i = 0; i < shard_set->size(); ++i) {
    EXPECT_TRUE(late_ns->GetDbSlice(i).IsExpiredEventsRecording()) << i;
  }

  Run({"CONFIG", "SET", "notify_keyspace_events", ""});
  for (unsigned i = 0; i < shard_set->size(); ++i) {
    EXPECT_FALSE(ns->GetDbSlice(i).IsExpiredEventsRecording()) << i;
    EXPECT_FALSE(late_ns->GetDbSlice(i).IsExpiredEventsRecording()) << i;
  }
}

// EXPIRE with an already-past time deleted the key silently, so a subscriber waiting for the
// expired event blocked forever.
TEST_F(GenericFamilyTest, ExpirePastEmitsExpiredEvent) {
  const string prev_notify =
      Run({"CONFIG", "GET", "notify_keyspace_events"}).GetVec()[1].GetString();
  Run({"CONFIG", "SET", "notify_keyspace_events", "EX"});
  absl::Cleanup restore_notify = [&] {
    Run({"CONFIG", "SET", "notify_keyspace_events", prev_notify});
  };

  Run({"SET", "foo", "1"});

  single_response_ = false;
  auto sub_resp = pp_->at(1)->Await([&] { return Run({"subscribe", "__keyevent@0__:expired"}); });
  ASSERT_THAT(sub_resp, ArrLen(3));

  EXPECT_THAT(Run({"EXPIRE", "foo", "-1"}), IntArg(1));
  EXPECT_THAT(Run({"GET", "foo"}), ArgType(RespExpr::NIL));

  pp_->AwaitFiberOnAll([](util::ProactorBase*) {});  // flush pending publishes
  ASSERT_EQ(1u, SubscriberMessagesLen("IO1"));
  const auto& msg = GetPublishedMessage("IO1", 0);
  EXPECT_EQ("__keyevent@0__:expired", msg.channel);
  EXPECT_EQ("foo", msg.message);
  EXPECT_GE(GetMetrics().db_stats[0].events.expired_keys, 1u);
}

// Expiry counters are cumulative and must survive a flush.
TEST_F(GenericFamilyTest, ExpiredKeysSurviveFlush) {
  Run({"SET", "foo", "bar"});
  EXPECT_THAT(Run({"EXPIRE", "foo", "-1"}), IntArg(1));
  Run({"FLUSHALL"});
  EXPECT_EQ(1u, GetMetrics().db_stats[0].events.expired_keys);
  EXPECT_THAT(Run({"INFO", "STATS"}).GetString(), HasSubstr("expired_keys:1\r\n"));
}

namespace {

TypeAttributedMemory Snapshot() {
  TypeAttributedMemory total{};
  for (ShardId sid = 0; sid < shard_set->size(); ++sid) {
    auto local = shard_set->Await(sid, [] { return GetTypeAttributedMemory(); });
    ranges::transform(total, local, total.begin(), plus{});
  }
  return total;
}

}  // namespace

TEST_F(GenericFamilyTest, DeleteTrackMemByType) {
  const string value(4096, 'x');
  Run({"SET", "s", value});
  Run({"HSET", "h", "field", value});
  Run({"LPUSH", "l", value});

  const auto before = Snapshot();
  ASSERT_THAT(Run({"DEL", "s", "h", "l"}), IntArg(3));
  const auto after = Snapshot();

  for (size_t type = 0; type < before.size(); ++type)
    if (type == OBJ_STRING || type == OBJ_HASH || type == OBJ_LIST)
      EXPECT_LT(after[type] - before[type], 0);
    else
      EXPECT_EQ(after[type], before[type]);

  // deleting missing items doesnt change the memory
  ASSERT_THAT(Run({"DEL", "s", "h", "l"}), IntArg(0));
  EXPECT_EQ(Snapshot(), after);
}

TEST_F(GenericFamilyTest, AsyncDelTrackMemByType) {
  // Compares that memory deltas produced by async unlink are the same as those from sync deletes
  constexpr auto key = "big-collection";
  std::string value(1024, 'x');

  auto populate = [&] {
    for (size_t i = 0; i < 1000; ++i) {
      Run({"SADD", key, StrCat(value, i)});
    }
  };

  populate();
  auto before_del = Snapshot();
  ASSERT_THAT(Run({"DEL", key}), IntArg(1));

  auto diff = [](TypeAttributedMemory deltas, const TypeAttributedMemory& before) {
    ranges::transform(deltas, before, deltas.begin(), minus{});
    return deltas;
  };

  const auto del_diff = diff(Snapshot(), before_del);
  EXPECT_LT(del_diff[OBJ_SET], 0);

  populate();
  const auto before_unlink = Snapshot();

  auto invokes = [] {
    uint64_t total = 0;
    for (ShardId sid = 0; sid < shard_set->size(); ++sid) {
      total += shard_set->Await(
          sid, [] { return EngineShard::tlocal()->stats().async_delete_task_invocation_total; });
    }
    return total;
  };
  const auto invocations_before = invokes();
  ASSERT_THAT(Run({"UNLINK", key}), IntArg(1));

  // wait for all the async deletes to finish before checking memory
  ASSERT_TRUE(WaitUntilCondition(
      [&] {
        return ranges::all_of(views::iota(ShardId{0}, shard_set->size()), [&](auto sid) {
          return shard_set->Await(sid, [] { return DbSlice::TEST_IsAsyncDeletionQueueEmpty(); });
        });
      },
      std::chrono::seconds{5}));

  EXPECT_GT(invokes(), invocations_before);
  EXPECT_EQ(diff(Snapshot(), before_unlink), del_diff);
}

namespace {
struct MetricCmp {
  TypeAttributedMemory new_metric{};
  TypeAttributedMemory old_metric{};
  int64_t obj_used = 0, table_used = 0, search_used = 0;

  MetricCmp() = default;

  explicit MetricCmp(const Metrics& m) : new_metric(m.type_attributed_memory_bytes) {
    // Compare object categories with the legacy object-only metric.
    new_metric[kUntrackedMemory] = 0;
    for (const auto& db : m.db_stats) {
      ranges::transform(old_metric, db.memory_usage_by_type, old_metric.begin(), plus{});
      obj_used += db.obj_memory_usage;
      table_used += db.table_mem_usage;
    }
    search_used = m.search_stats.used_memory;
  }

  MetricCmp operator-(const MetricCmp& o) const {
    MetricCmp res = *this;
    ranges::transform(res.new_metric, o.new_metric, res.new_metric.begin(), minus{});
    ranges::transform(res.old_metric, o.old_metric, res.old_metric.begin(), minus{});
    res.obj_used -= o.obj_used;
    res.table_used -= o.table_used;
    res.search_used -= o.search_used;
    return res;
  }

  int64_t NewTotal() const {
    return reduce(new_metric.begin(), new_metric.end());
  }

  int64_t OldTotal() const {
    return reduce(old_metric.begin(), old_metric.end());
  }

  bool NewUnchanged() const {
    return new_metric == TypeAttributedMemory{};
  }

  bool Positive(size_t t) const {
    return new_metric[t] > 0;
  }

  bool Negative(size_t t) const {
    return new_metric[t] < 0;
  }

  bool Match(size_t t) const {
    return new_metric[t] == old_metric[t];
  }

  bool MatchObj() const {
    return Match(OBJ_KEY) && NewTotal() == obj_used && obj_used == OldTotal();
  }

  bool IsClean() const {
    return table_used == 0 && search_used == 0;
  }
};

ostream& operator<<(ostream& os, const MetricCmp& m) {
  auto print = [&](string_view name, const TypeAttributedMemory& arr) {
    os << name << ": {";
    for (size_t t = 0; t < arr.size(); ++t)
      if (arr[t] != 0)
        os << ObjTypeToString(t) << "=" << arr[t] << " ";
    os << "} ";
  };
  print("new", m.new_metric);
  print("old", m.old_metric);
  return os << "obj_used=" << m.obj_used << " table_used=" << m.table_used
            << " search_used=" << m.search_used;
}

// known gap
#define METRIC_CMP_TODO(d, cond)                                              \
  do {                                                                        \
    if (cond) {                                                               \
      LOG(WARNING) << "parity TODO scenario passes, promote it to PARITY_OK"; \
    } else {                                                                  \
      LOG(WARNING) << "parity gap: " #cond "\n" << (d);                       \
      GTEST_SKIP() << "parity gap";                                           \
    }                                                                         \
  } while (0)

class MemParityTest : public GenericFamilyTest {
 protected:
  MetricCmp Delta(const function<void()>& action) const {
    const MetricCmp before{GetMetrics()};
    action();
    return MetricCmp{GetMetrics()} - before;
  }

  static string OnOtherShard(string_view other, string key) {
    int count = 0;
    while (++count < 5000 && Shard(key, shard_set->size()) == Shard(other, shard_set->size()))
      key += 'x';
    if (count >= 5000)
      return "";
    return key;
  }

  const string key_ = string(1024, 'a');
  const string key2_ = string(2048, 'c');
  const string key3_ = string(1536, 'd');
  const string val_ = string(1024, 'b');
};
}  // namespace

TEST_F(MemParityTest, SetStringSimple) {
  const string value(65536, 'x'), prefix(256, 'k');
  const auto d = Delta([&] {
    for (int i = 0; i < 32; ++i)
      Run({"SET", StrCat(prefix, "-", i), value});
  });
  EXPECT_TRUE(d.Match(OBJ_STRING)) << d;
  EXPECT_EQ(d.obj_used, d.old_metric[OBJ_STRING] + d.old_metric[OBJ_KEY]) << d;
  EXPECT_TRUE(d.IsClean()) << d;
}

TEST_F(MemParityTest, DeleteString) {
  Run({"SET", key_, val_});
  auto d = Delta([&] { Run({"DEL", key_}); });
  EXPECT_TRUE(d.Match(OBJ_STRING)) << d;
  EXPECT_TRUE(d.MatchObj()) << d;
  EXPECT_TRUE(d.Negative(OBJ_STRING)) << d;
  EXPECT_TRUE(d.IsClean()) << d;
}

TEST_F(MemParityTest, DeleteMixedTypes) {
  Run({"SET", key_, val_});
  Run({"HSET", key_ + "h", "f", val_});
  Run({"LPUSH", key_ + "l", val_});
  auto d = Delta([&] { Run({"DEL", key_, key_ + "h", key_ + "l"}); });
  EXPECT_TRUE(d.Negative(OBJ_HASH)) << d;
  EXPECT_TRUE(d.Negative(OBJ_LIST)) << d;
  EXPECT_TRUE(d.Negative(OBJ_STRING)) << d;
  EXPECT_TRUE(d.MatchObj()) << d;
  EXPECT_TRUE(d.IsClean()) << d;
}

// Only types which are always freed synchronously, see AsyncUnlinkLargeHash for the deferred path
TEST_F(MemParityTest, UnlinkMixedTypes) {
  Run({"SET", key_, val_});
  Run({"LPUSH", key_ + "l", val_});
  auto d = Delta([&] { Run({"UNLINK", key_, key_ + "l"}); });
  EXPECT_TRUE(d.Negative(OBJ_LIST)) << d;
  EXPECT_TRUE(d.Negative(OBJ_STRING)) << d;
  EXPECT_TRUE(d.MatchObj()) << d;
  EXPECT_TRUE(d.IsClean()) << d;
}

// Same key/value moved across dbs have no delta
TEST_F(MemParityTest, MoveHashBetweenDbs) {
  Run({"SELECT", "1"});
  Run({"HSET", key_, "field", val_});
  auto d = Delta([&] { EXPECT_THAT(Run({"MOVE", key_, "0"}), IntArg(1)); });
  EXPECT_TRUE(d.NewUnchanged()) << d;
  EXPECT_EQ(d.OldTotal(), 0) << d;
  EXPECT_EQ(d.obj_used, 0) << d;
  EXPECT_TRUE(d.IsClean()) << d;
}

TEST_F(MemParityTest, ReadOnly) {
  Run({"SET", key_, val_});
  Run({"HSET", key2_, "f", val_});
  Run({"LPUSH", key3_, val_});
  auto d = Delta([&] {
    Run({"GET", key_});
    Run({"HGET", key2_, "f"});
    Run({"LLEN", key3_});
  });
  EXPECT_TRUE(d.NewUnchanged()) << d;
  EXPECT_EQ(d.obj_used, 0) << d;
  EXPECT_TRUE(d.IsClean()) << d;
}

// Expiry delete should look like DEL for the expired value type
TEST_F(MemParityTest, ExpireString) {
  Run({"SET", key_, val_, "PX", "500"});
  auto d = Delta([&] {
    AdvanceTime(600);
    EXPECT_THAT(Run({"GET", key_}), ArgType(RespExpr::NIL));
  });
  EXPECT_TRUE(d.Match(OBJ_STRING)) << d;
  EXPECT_TRUE(d.MatchObj()) << d;
  EXPECT_TRUE(d.Negative(OBJ_STRING)) << d;
  EXPECT_TRUE(d.IsClean()) << d;
}

TEST_F(MemParityTest, SetOverwritesHash) {
  for (const string& value : {val_, string("inline"), string("42")}) {
    SCOPED_TRACE(StrCat("replacement length=", value.size()));
    ASSERT_THAT(Run({"HSET", key_, "field", val_}), IntArg(1));
    auto d = Delta([&] { EXPECT_EQ(Run({"SET", key_, value}), "OK"); });
    EXPECT_TRUE(d.Match(OBJ_HASH) && d.Match(OBJ_STRING) && d.MatchObj() && d.IsClean()) << d;
    EXPECT_TRUE(d.Negative(OBJ_HASH)) << d;
    EXPECT_EQ(Run({"GET", key_}), value);
    ASSERT_THAT(Run({"DEL", key_}), IntArg(1));
  }
}

// Whole table reset bypasses per-key delete scopes
// new: {} old: {string=-896 list=-1280 hash=-1280 key=-2944 } obj_used=-6400
TEST_F(MemParityTest, FlushDbMixedTypes) {
  Run({"SET", key_, val_});
  Run({"HSET", key_ + "h", "f", val_});
  Run({"LPUSH", key_ + "l", val_});
  auto d = Delta([&] { Run({"FLUSHDB", "SYNC"}); });
  METRIC_CMP_TODO(d, d.Negative(OBJ_HASH) && d.Negative(OBJ_LIST) && d.Negative(OBJ_STRING) &&
                         d.MatchObj() && d.IsClean());
}

TEST_F(MemParityTest, RenameStringAcrossShards) {
  const string dest = OnOtherShard(key_, key2_);
  EXPECT_FALSE(dest.empty()) << "could not find key on another shard after 5k tries";
  Run({"SET", key_, val_});
  auto d = Delta([&] { EXPECT_EQ(Run({"RENAME", key_, dest}), "OK"); });
  EXPECT_TRUE(d.Match(OBJ_STRING) && d.MatchObj() && d.IsClean()) << d;
}

TEST_F(MemParityTest, RenameHashOverString) {
  Run({"HSET", key_, "field", val_});
  Run({"SET", key3_, val_});
  auto d = Delta([&] { EXPECT_EQ(Run({"RENAME", key_, key3_}), "OK"); });
  EXPECT_TRUE(d.Match(OBJ_STRING) && d.Match(OBJ_HASH) && d.MatchObj() && d.IsClean()) << d;
}

namespace {
struct JsonMemorySnapshot {
  int64_t total_used_bytes;
  int64_t json_type_bytes;
  size_t pool_bytes;
  size_t pool_entries;

  bool operator==(const JsonMemorySnapshot&) const = default;
};

JsonMemorySnapshot SnapshotJsonMemory() {
  return shard_set->Await(0, [] {
    const auto* shard = EngineShard::tlocal();
    const auto pool = GetInternedStringStats();
    return JsonMemorySnapshot{
        .total_used_bytes = static_cast<int64_t>(shard->UsedMemoryWithoutSearch()),
        .json_type_bytes = GetTypeAttributedMemory()[OBJ_JSON],
        .pool_bytes = pool.pool_bytes,
        .pool_entries = pool.pool_entries,
    };
  });
}
}  // namespace

TEST_F(MemParityTest, JsonSetInternedStrings) {
  const string first = kShard0Key, second = kShard0AltKey;

  const string member = StrCat("shared-member-", string(1024, 'x'));
  const string doc = StrCat("{\"", member, "\":1}");

  ASSERT_EQ(Run({"SET", first, ""}), "OK");
  ASSERT_EQ(Run({"SET", second, ""}), "OK");
  ASSERT_THAT(Run({"DEL", first, second}), IntArg(2));

  auto check_delta = [](const JsonMemorySnapshot& before, const JsonMemorySnapshot& after) {
    EXPECT_EQ(after.json_type_bytes - before.json_type_bytes,
              after.total_used_bytes - before.total_used_bytes);
  };

  // Two values are computed here, document bytes = D and blob bytes = B.
  // D is the size of the JSON object itself.
  // B is the size of the interned `shared-member-...` json key which will be shared.
  // The deltas below calculate D and B in sequence
  for (bool delete_creator_first : {true, false}) {
    SCOPED_TRACE(StrCat("delete creator first=", delete_creator_first));
    const auto baseline = SnapshotJsonMemory();
    ASSERT_EQ(Run({"JSON.SET", first, "$", doc}), "OK");
    const auto one = SnapshotJsonMemory();
    check_delta(baseline, one);
    EXPECT_EQ(one.pool_entries, baseline.pool_entries + 1);
    ASSERT_GT(one.pool_bytes, baseline.pool_bytes);

    // B = the size of the JSON blob stored in the interned string pool
    const int64_t blob_bytes = one.pool_bytes - baseline.pool_bytes;

    ASSERT_EQ(Run({"JSON.SET", second, "$", doc}), "OK");
    const auto two = SnapshotJsonMemory();
    check_delta(one, two);

    // Since B is shared, pool bytes or pool entries must not grow
    EXPECT_EQ(two.pool_entries, one.pool_entries);
    EXPECT_EQ(two.pool_bytes, one.pool_bytes);

    // D = the size of the JSON object. Now all the growth is due to it since B does not grow.
    const int64_t document_bytes = two.total_used_bytes - one.total_used_bytes;
    EXPECT_GT(document_bytes, 0);

    // Now we know both D and B, so check if the first creation matched exactly D+B
    EXPECT_EQ(one.total_used_bytes - baseline.total_used_bytes, document_bytes + blob_bytes);

    const string& deleted = delete_creator_first ? first : second;
    const string& remaining = delete_creator_first ? second : first;
    ASSERT_THAT(Run({"DEL", deleted}), IntArg(1));

    // The snapshot is back to step 1 after the intermediate was deleted
    EXPECT_EQ(SnapshotJsonMemory(), one);

    EXPECT_EQ(Run({"JSON.GET", remaining}), doc);

    ASSERT_THAT(Run({"DEL", remaining}), IntArg(1));
    EXPECT_EQ(SnapshotJsonMemory(), baseline);
  }
}

TEST_F(MemParityTest, ZUnionStoreOverwritesHash) {
  Run({"HSET", key_, "f", val_});
  Run({"ZADD", key2_, "1", "a", "2", "b"});
  Run({"ZADD", key3_, "3", "c", "4", "d"});
  auto d = Delta([&] { EXPECT_THAT(Run({"ZUNIONSTORE", key_, "2", key2_, key3_}), IntArg(4)); });
  EXPECT_TRUE(d.Match(OBJ_ZSET) && d.Match(OBJ_HASH) && d.MatchObj() && d.IsClean()) << d;
  EXPECT_TRUE(d.Negative(OBJ_HASH) && d.Positive(OBJ_ZSET)) << d;
}

namespace {
class SetMemParityTest : public MemParityTest, public WithParamInterface<bool> {
 protected:
  void SetUp() override {
    // InitSetFamilyFlags caches this flag during base fixture setup.
    absl::SetFlag(&FLAGS_use_oah_set, GetParam());
    MemParityTest::SetUp();
  }

 private:
  absl::FlagSaver flag_saver_;
};
}  // namespace

TEST_P(SetMemParityTest, SetUnionStoreOverwritesHashAccounting) {
  ASSERT_EQ(g_use_oah_set, GetParam());
  auto store_union = [&] { EXPECT_THAT(Run({"SUNIONSTORE", key_, key2_, key3_}), IntArg(4)); };
  bool full_parity = true;
  MetricCmp parity_gap;
  for (const string& member : {string("3"), string("a")}) {
    SCOPED_TRACE(StrCat("replacement member=", member));
    ASSERT_THAT(Run({"SADD", key2_, "1", "2"}), IntArg(2));
    ASSERT_THAT(Run({"SADD", key3_, member, "4"}), IntArg(2));
    auto created = Delta(store_union);
    ASSERT_THAT(Run({"DEL", key_}), IntArg(1));
    ASSERT_THAT(Run({"HSET", key_, "f", val_}), IntArg(1));
    auto d = Delta(store_union);
    EXPECT_TRUE(d.Match(OBJ_HASH) && d.Match(OBJ_KEY) && d.IsClean()) << d;
    EXPECT_EQ(d.new_metric[OBJ_SET], created.new_metric[OBJ_SET]) << d;
    EXPECT_EQ(d.NewTotal(), created.new_metric[OBJ_SET] + d.old_metric[OBJ_HASH]) << d;
    EXPECT_TRUE(d.Negative(OBJ_HASH) && d.Positive(OBJ_SET)) << d;
    if (!(d.Match(OBJ_SET) && d.Match(OBJ_HASH) && d.MatchObj() && d.IsClean())) {
      full_parity = false;
      parity_gap = d;
    }
    ASSERT_THAT(Run({"DEL", key_, key2_, key3_}), IntArg(3));
  }

  // A known parity gap must not bypass or obscure replacement-accounting failures.
  if (HasFailure())
    return;
  METRIC_CMP_TODO(parity_gap, full_parity);
}

INSTANTIATE_TEST_SUITE_P(SetImplementations, SetMemParityTest, Bool(),
                         [](const TestParamInfo<bool>& info) {
                           return info.param ? "OAHSet" : "StringSet";
                         });

namespace {
class HashMemParityTest : public MemParityTest, public WithParamInterface<bool> {
 protected:
  void SetUp() override {
    // InitHSetFamilyFlags caches this flag during base fixture setup.
    absl::SetFlag(&FLAGS_use_oah_map, GetParam());
    MemParityTest::SetUp();
  }

  // Must be the last check of a test, OAHMap parity gaps skip it.
  void ExpectHashParity(const MetricCmp& d) {
    const bool full_parity = d.Match(OBJ_HASH) && d.MatchObj();
    if (!GetParam()) {
      EXPECT_TRUE(full_parity) << d;
      return;
    }

    // OAHTable accounts its buckets and extension vectors by requested instead of usable size.
    // A known parity gap must not bypass or obscure other accounting failures.
    if (!HasFailure())
      METRIC_CMP_TODO(d, full_parity);
  }

 private:
  absl::FlagSaver flag_saver_;
};
}  // namespace

TEST_P(HashMemParityTest, HashEncodingChange) {
  ASSERT_EQ(g_use_oah_map, GetParam());
  Run({"HSET", key_, "f", "v"});
  auto d = Delta([&] { Run({"HSET", key_, "f1", val_}); });
  EXPECT_TRUE(d.Positive(OBJ_HASH) && d.Match(OBJ_KEY) && d.IsClean()) << d;
  ExpectHashParity(d);
}

TEST_P(HashMemParityTest, CopyReplace) {
  ASSERT_EQ(g_use_oah_map, GetParam());
  Run({"HSET", key_, "f", val_});
  Run({"SET", key2_, val_});
  auto d = Delta([&] { Run({"COPY", key_, key2_, "REPLACE"}); });
  EXPECT_TRUE(d.Match(OBJ_STRING) && d.Match(OBJ_KEY) && d.IsClean()) << d;
  EXPECT_TRUE(d.Positive(OBJ_HASH) && d.Negative(OBJ_STRING)) << d;
  ExpectHashParity(d);
}

TEST_P(HashMemParityTest, RestoreHash) {
  ASSERT_EQ(g_use_oah_map, GetParam());
  Run({"HSET", key_, "f", string(1024, 'x')});
  const string payload = Run({"DUMP", key_}).GetString();
  auto d = Delta([&] { EXPECT_EQ(Run({"RESTORE", key3_, "0", payload}), "OK"); });
  EXPECT_TRUE(d.Positive(OBJ_HASH) && d.Match(OBJ_KEY) && d.IsClean()) << d;
  ExpectHashParity(d);
}

// Frees are run after the command, can only compare once the async deletion queue is drained
TEST_P(HashMemParityTest, AsyncUnlinkLargeHash) {
  ASSERT_EQ(g_use_oah_map, GetParam());
  auto created = Delta([&] {
    for (int i = 0; i < 1024; ++i)
      Run({"HSET", key_, StrCat("f", i), string(128, 'x')});
  });
  auto d = Delta([&] {
    Run({"UNLINK", key_});
    EXPECT_TRUE(WaitUntilCondition(
        [&] {
          return ranges::all_of(views::iota(ShardId{0}, shard_set->size()), [&](auto sid) {
            return shard_set->Await(sid, [] { return DbSlice::TEST_IsAsyncDeletionQueueEmpty(); });
          });
        },
        std::chrono::seconds{5}));
  });

  // Each metric must release exactly what the hash acquired.
  EXPECT_EQ(d.new_metric[OBJ_HASH], -created.new_metric[OBJ_HASH]) << d;
  EXPECT_EQ(d.old_metric[OBJ_HASH], -created.old_metric[OBJ_HASH]) << d;
  EXPECT_TRUE(d.Negative(OBJ_HASH) && d.Match(OBJ_KEY) && d.IsClean()) << d;
  ExpectHashParity(d);
}

INSTANTIATE_TEST_SUITE_P(MapImplementations, HashMemParityTest, Bool(),
                         [](const TestParamInfo<bool>& info) {
                           return info.param ? "OAHMap" : "StringMap";
                         });

// Table growth not added to the new metric. Slow (~20 seconds) so disabled by default, but passes
TEST_F(MemParityTest, DISABLED_TableGrowth) {
  const string suffix(64, 'k');
  const auto d = Delta([&] {
    for (int i = 0; i < 500'000; ++i)
      Run({"SET", StrCat("table-gr-", i, "-", suffix), "v"});
  });
  EXPECT_GT(d.table_used, 0) << d;
  EXPECT_LT(d.new_metric[OBJ_STRING], d.table_used) << d;
}

// Each iteration traverses the whole database, including command dispatch and RESP serialization
// to a reusable in-memory sink. Run with --bench --gtest_filter='-*'
// --benchmark_filter=BM_ScanCommand --benchmark_min_time=1s.
class ScanBenchmark : public BaseFamilyTest {
 public:
  ScanBenchmark() {
    SetUpTestSuite();
    SetUp();
    // Profiling runs may intentionally take longer than the unit-test watchdog's timeout.
    watchdog_done_.Notify();
  }

  ~ScanBenchmark() {
    TearDown();
  }

  void RunBenchmark(benchmark::State& state) {
    const uint64_t key_count = state.range(0);
    const string count = absl::StrCat(state.range(1));
    const bool expiring = state.range(2);

    vector<string> populate_args = {"debug",         "populate", absl::StrCat(key_count),
                                    string(48, 'k'), "16",       "rand"};
    if (expiring) {
      populate_args.insert(populate_args.end(), {"expire", "86400", "86401"});
    }
    auto populate_resp = Run(absl::Span<const string>{populate_args});
    DCHECK_EQ(populate_resp.GetView(), "OK");
    DCHECK_EQ(Run({"dbsize"}).GetInt().value(), int64_t(key_count));

    // A real connection runs many commands in one fiber. Run() would create a fiber per command
    // and retain all parsed replies until teardown, so use the normal dispatcher directly here.
    pp_->at(0)->Await([&] {
      TestConnection conn{service_.get(), Protocol::REDIS};
      auto* cntx = static_cast<ConnectionContext*>(conn.cntx());
      cntx->ns = &namespaces->GetDefaultNamespace();
      facade::StringSocket sink;
      RedisReplyBuilder builder{&sink};
      CommandContext cmd_cntx{&builder, cntx};
      // Both patterns return every generated key; only "k*" exercises glob matching.
      array<string_view, 6> args = {"SCAN", "0",     "COUNT",
                                    count,  "MATCH", state.range(3) ? "k*" : "*"};

      auto read_line = [](string_view* reply) {
        size_t end = reply->find("\r\n");
        DCHECK_NE(end, string_view::npos);
        string_view line = reply->substr(0, end);
        reply->remove_prefix(end + 2);
        return line;
      };

      uint64_t scan_calls = 0;
      for (auto _ : state) {
        args[1] = "0";
        [[maybe_unused]] uint64_t walk_keys = 0;
        do {
          cmd_cntx.ResetForReuse();
          // Copy the previous cursor before clearing the buffer it points into.
          cmd_cntx.Assign(args.begin(), args.end(), args.size());
          sink.Clear();
          service_->DispatchCommand(ParsedArgs{cmd_cntx}, &cmd_cntx, AsyncPreference::ONLY_SYNC,
                                    nullptr);

          // Only the cursor is needed to continue the traversal.
          string_view reply = sink.str();
          DCHECK(reply.starts_with("*2\r\n$"));
          reply.remove_prefix(5);
          read_line(&reply);  // Skip the cursor's bulk-string length.
          args[1] = read_line(&reply);
#ifndef NDEBUG
          string_view array_header = read_line(&reply);
          DCHECK(array_header.starts_with('*'));
          uint64_t returned_keys = 0;
          DCHECK(absl::SimpleAtoi(array_header.substr(1), &returned_keys));
          walk_keys += returned_keys;
#endif
          ++scan_calls;
        } while (args[1] != "0");
        DCHECK_EQ(walk_keys, key_count);
      }

      state.SetItemsProcessed(state.iterations() * key_count);
      state.counters["scan_calls"] = benchmark::Counter(scan_calls, benchmark::Counter::kIsRate);
    });
  }

  void TestBody() override {
  }
};

static void BM_ScanCommand(benchmark::State& state) {
  ScanBenchmark server;
  server.RunBenchmark(state);
}
BENCHMARK(BM_ScanCommand)
    ->ArgNames({"keys", "count", "expiring", "match"})
    ->ArgsProduct({{1'000'000}, {10, 100, 1000}, {0, 1}, {0}})
    ->Args({1'000'000, 1000, 1, 1})
    ->MeasureProcessCPUTime()
    ->UseRealTime()
    ->Unit(benchmark::kMillisecond);

}  // namespace dfly
