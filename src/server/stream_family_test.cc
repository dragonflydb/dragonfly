// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/stream_family.h"

extern "C" {
#include "redis/stream.h"
}

#include "base/flags.h"
#include "base/gtest.h"
#include "base/logging.h"
#include "facade/facade_test.h"
#include "server/blocking_controller.h"
#include "server/engine_shard_set.h"
#include "server/namespaces.h"
#include "server/sharding.h"
#include "server/test_utils.h"

using namespace testing;
using namespace std;
using namespace util;

namespace dfly {

const auto kMatchNil = ArgType(RespExpr::NIL);

class StreamFamilyTest : public BaseFamilyTest {
 protected:
  // Returns another key, named prefix<N>, that lives on the same shard as key.
  static string KeyOnShardOf(string_view key, string_view prefix) {
    for (unsigned i = 0;; ++i) {
      string candidate = absl::StrCat(prefix, i);
      if (candidate != key && Shard(candidate, shard_set->size()) == Shard(key, shard_set->size()))
        return candidate;
    }
  }
};

TEST_F(StreamFamilyTest, Add) {
  auto resp = Run({"xadd", "key", "*", "field", "value"});
  ASSERT_THAT(resp, ArgType(RespExpr::STRING));
  string id = string(ToSV(resp.GetBuf()));
  EXPECT_THAT(id, EndsWith("-0"));

  resp = Run({"xrange", "null", "-", "+"});
  EXPECT_THAT(resp, ArrLen(0));

  resp = Run({"xrange", "key", "-", "+"});
  EXPECT_THAT(resp, ArrLen(1));
  auto sub_arr = resp.GetVec()[0].GetVec();
  EXPECT_THAT(sub_arr, ElementsAre(id, ArrLen(2)));

  resp = Run({"xlen", "key"});
  EXPECT_THAT(resp, IntArg(1));

  resp = Run({"xadd", "key", "badid", "f1", "val1"});
  EXPECT_THAT(resp, ErrArg("Invalid stream ID"));

  resp = Run({"xadd", "key", "nomkstream", "*", "field2", "value2"});
  ASSERT_THAT(resp, ArgType(RespExpr::STRING));

  resp = Run({"xadd", "noexist", "nomkstream", "*", "field", "value"});
  EXPECT_THAT(resp, kMatchNil);
}

TEST_F(StreamFamilyTest, AddExtended) {
  auto resp0 = Run({"xadd", "key", "5", "f1", "v1", "f2", "v2"});
  EXPECT_EQ(resp0, "5-0");
  resp0 = Run({"xrange", "key", "5-0", "5-0"});
  EXPECT_THAT(resp0, ArrLen(1));
  auto sub_arr = resp0.GetVec()[0].GetVec();
  EXPECT_THAT(sub_arr, ElementsAre("5-0", ArrLen(4)));
  sub_arr = sub_arr[1].GetVec();
  EXPECT_THAT(sub_arr, ElementsAre("f1", "v1", "f2", "v2"));

  auto resp1 = Run({"xadd", "key", "maxlen", "1", "*", "field1", "val1"});
  string id1 = string(ToSV(resp1.GetBuf()));

  auto resp2 = Run({"xadd", "key", "maxlen", "1", "*", "field2", "val2"});
  string id2 = string(ToSV(resp2.GetBuf()));

  EXPECT_THAT(Run({"xlen", "key"}), IntArg(1));
  EXPECT_THAT(Run({"xrange", "key", id1, id1}), ArrLen(0));

  auto resp3 = Run({"xadd", "key", id2, "f1", "val1"});
  EXPECT_THAT(resp3, ErrArg("equal or smaller than"));

  Run({"xadd", "key2", "5-0", "field", "val"});
  Run({"xadd", "key2", "6-0", "field1", "val1"});
  Run({"xadd", "key2", "7-0", "field2", "val2"});
  auto resp = Run({"xadd", "key2", "minid", "6", "*", "field3", "val3"});
  EXPECT_THAT(Run({"xlen", "key2"}), IntArg(3));
  EXPECT_THAT(Run({"xrange", "key2", "5-0", "5-0"}), ArrLen(0));

  for (int i = 0; i < 700; i++) {
    Run({"xadd", "key3", "*", "field", "val"});
  }
  resp = Run({"xadd", "key3", "maxlen", "~", "500", "*", "field", "val"});
  EXPECT_THAT(Run({"xlen", "key3"}), IntArg(501));
  for (int i = 0; i < 700; i++) {
    Run({"xadd", "key4", "*", "field", "val"});
  }
  resp = Run({"xadd", "key4", "maxlen", "~", "500", "limit", "100", "*", "field", "val"});
  EXPECT_THAT(Run({"xlen", "key4"}), IntArg(601));
}

TEST_F(StreamFamilyTest, XrangeRangeAutocomplete) {
  Run({"xadd", "mystream", "1609459200000-0", "0", "0"});
  Run({"xadd", "mystream", "1609459200001-0", "1", "1"});
  Run({"xadd", "mystream", "1609459200001-1", "2", "2"});
  Run({"xadd", "mystream", "1609459200002-0", "3", "3"});
  auto resp = Run({"xrange", "mystream", "1609459200000", "1609459200001"});
  EXPECT_THAT(resp, RespElementsAre(RespElementsAre("1609459200000-0", RespElementsAre("0", "0")),
                                    RespElementsAre("1609459200001-0", RespElementsAre("1", "1")),
                                    RespElementsAre("1609459200001-1", RespElementsAre("2", "2"))));
  resp = Run({"xrange", "mystream", "1609459200000", "(1609459200001"});
  EXPECT_THAT(resp, RespElementsAre(RespElementsAre("1609459200000-0", RespElementsAre("0", "0")),
                                    RespElementsAre("1609459200001-0", RespElementsAre("1", "1")),
                                    RespElementsAre("1609459200001-1", RespElementsAre("2", "2"))));
}

TEST_F(StreamFamilyTest, Range) {
  Run({"xadd", "key", "1-*", "f1", "v1"});
  Run({"xadd", "key", "1-*", "f2", "v2"});
  auto resp = Run({"xrange", "key", "-", "+"});
  EXPECT_THAT(resp, ArrLen(2));
  auto sub_arr = resp.GetVec();
  EXPECT_THAT(sub_arr, ElementsAre(ArrLen(2), ArrLen(2)));
  auto sub0 = sub_arr[0].GetVec();
  auto sub1 = sub_arr[1].GetVec();
  EXPECT_THAT(sub0, ElementsAre("1-0", ArrLen(2)));
  EXPECT_THAT(sub1, ElementsAre("1-1", ArrLen(2)));

  resp = Run({"xrevrange", "key", "+", "-"});
  sub_arr = resp.GetVec();
  sub0 = sub_arr[0].GetVec();
  sub1 = sub_arr[1].GetVec();
  EXPECT_THAT(sub0, ElementsAre("1-1", ArrLen(2)));
  EXPECT_THAT(sub1, ElementsAre("1-0", ArrLen(2)));

  // The end precedes the first entry.
  EXPECT_THAT(Run({"xrevrange", "key", "0-5", "-"}), ArrLen(0));
  EXPECT_THAT(Run({"xrevrange", "key", "0-0", "-"}), ArrLen(0));

  // The end equals the first entry.
  resp = Run({"xrevrange", "key", "1-0", "-"});
  EXPECT_THAT(resp, RespElementsAre(RespElementsAre("1-0", RespElementsAre("f1", "v1"))));

  // The replies above do not show how much of the stream was scanned. Check that a reverse iterator
  // whose end precedes the first entry starts at EOF rather than at the tail.
  const ShardId sid = Shard("key", shard_set->size());
  shard_set->Await(sid, [sid] {
    auto& db_slice = namespaces->GetDefaultNamespace().GetDbSlice(sid);
    auto it = db_slice.GetDBTable(0)->prime.Find("key"sv);
    ASSERT_TRUE(IsValid(it));
    stream* s = static_cast<stream*>(it->second.RObjPtr());

    auto starts_at_eof = [s](streamID end) {
      streamID start{.ms = 0, .seq = 0};
      streamIterator si;
      streamIteratorStart(&si, s, &start, &end, /*rev=*/1);
      bool eof = raxEOF(&si.ri);
      streamIteratorStop(&si);
      return eof;
    };

    EXPECT_TRUE(starts_at_eof({.ms = 0, .seq = 5}));
    EXPECT_TRUE(starts_at_eof({.ms = 0, .seq = 0}));
    EXPECT_FALSE(starts_at_eof({.ms = 1, .seq = 0}));
  });
}

TEST_F(StreamFamilyTest, GroupCreate) {
  auto resp = Run({"xadd", "key", "1-*", "f1", "v1"});
  EXPECT_EQ(resp, "1-0");
  resp = Run({"xgroup", "create", "key", "grname", "1"});
  EXPECT_EQ(resp, "OK");
  resp = Run({"xgroup", "create", "test", "test", "0"});
  EXPECT_THAT(resp, ErrArg("requires the key to exist"));
  resp = Run({"xgroup", "create", "test", "test", "0", "MKSTREAM"});
  EXPECT_THAT(resp, "OK");
  resp = Run({"xgroup", "create", "test", "test", "0", "MKSTREAM"});
  EXPECT_THAT(resp, ErrArg("BUSYGROUP"));
}

TEST_F(StreamFamilyTest, GroupCreateOnWrongType) {
  Run({"set", "key", "value"});

  auto resp = Run({"xgroup", "create", "key", "grname", "$"});
  EXPECT_THAT(resp, ErrArg("WRONGTYPE"));

  resp = Run({"xgroup", "create", "key", "grname", "$", "MKSTREAM"});
  EXPECT_THAT(resp, ErrArg("WRONGTYPE"));

  // The existing string value must remain untouched.
  resp = Run({"get", "key"});
  EXPECT_EQ(resp, "value");
}

TEST_F(StreamFamilyTest, XRead) {
  Run({"xadd", "foo", "1-*", "k1", "v1"});
  Run({"xadd", "foo", "1-*", "k2", "v2"});
  Run({"xadd", "foo", "1-*", "k3", "v3"});
  Run({"xadd", "bar", "1-*", "k4", "v4"});
  EXPECT_EQ(GetMetrics().shard_stats.tx_optimistic_total, 4u);

  // Receive all records from a single stream, in a single hop
  auto resp = Run({"xread", "streams", "foo", "0"});
  EXPECT_THAT(resp.GetVec()[0].GetVec(), ElementsAre("foo", ArrLen(3)));
  EXPECT_EQ(GetMetrics().shard_stats.tx_optimistic_total, 5u);

  // Receive all records from both streams.
  resp = Run({"xread", "streams", "foo", "bar", "0", "0"});

  // 2 results
  ASSERT_THAT(resp, RespArray(ElementsAre(ArrLen(2), ArrLen(2))));
  ASSERT_THAT(resp.GetVec()[0], RespArray(ElementsAre("foo", ArrLen(3))));
  ASSERT_THAT(resp.GetVec()[1], RespArray(ElementsAre("bar", ArrLen(1))));

  // Order of the requested streams is maintained.
  resp = Run({"xread", "streams", "bar", "foo", "0", "0"});
  ASSERT_THAT(resp, RespArray(ElementsAre(ArrLen(2), ArrLen(2))));
  ASSERT_THAT(resp.GetVec()[0], RespArray(ElementsAre("bar", ArrLen(1))));
  ASSERT_THAT(resp.GetVec()[1], RespArray(ElementsAre("foo", ArrLen(3))));

  // Limit count.
  resp = Run({"xread", "count", "1", "streams", "foo", "bar", "0", "0"});
  ASSERT_THAT(resp, RespArray(ElementsAre(ArrLen(2), ArrLen(2))));
  ASSERT_THAT(resp.GetVec()[0], RespArray(ElementsAre("foo", ArrLen(1))));
  ASSERT_THAT(resp.GetVec()[1], RespArray(ElementsAre("bar", ArrLen(1))));

  // Read from ID.
  resp = Run({"xread", "count", "10", "streams", "foo", "bar", "1-1", "2-0"});
  EXPECT_THAT(resp.GetVec()[0].GetVec(), ElementsAre("foo", ArrLen(1)));
  EXPECT_THAT(resp.GetVec()[0].GetVec()[1].GetVec()[0].GetVec(), ElementsAre("1-2", ArrLen(2)));

  // Stream not found.
  resp = Run({"xread", "streams", "foo", "notfound", "0", "0"});
  EXPECT_THAT(resp.GetVec()[0].GetVec(), ElementsAre("foo", ArrLen(3)));

  // Not found.
  resp = Run({"xread", "streams", "notfound", "0"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL_ARRAY));

  // XREAD returns a map response on RESP3
  Run({"HELLO", "3"});
  resp = Run({"xread", "streams", "foo", "bar", "0", "0"});
  ASSERT_THAT(resp, RespArray(ElementsAre("foo", ArrLen(3), "bar", ArrLen(1))));

  const auto foo_resp = resp.GetVec()[1];
  ASSERT_THAT(foo_resp, RespArray(ElementsAre(ArrLen(2), ArrLen(2), ArrLen(2))));

  const auto first_kv_entry = foo_resp.GetVec()[0];
  const auto expected = RespArray(ElementsAre("k1", "v1"));
  ASSERT_THAT(first_kv_entry, RespArray(ElementsAre("1-0", expected)));
}

TEST_F(StreamFamilyTest, XReadGroup) {
  Run({"xadd", "foo", "1-*", "k1", "v1"});
  Run({"xadd", "foo", "1-*", "k2", "v2"});
  Run({"xadd", "foo", "1-*", "k3", "v3"});
  Run({"xadd", "bar", "1-*", "k4", "v4"});

  Run({"xadd", "mystream", "1-*", "k1", "v1"});
  Run({"xadd", "mystream", "1-*", "k2", "v2"});
  Run({"xadd", "mystream", "1-*", "k3", "v3"});

  Run({"xgroup", "create", "foo", "group", "0"});
  Run({"xgroup", "create", "bar", "group", "0"});

  // consumer PEL is empty, so resp should have empty list
  auto resp = Run({"xreadgroup", "group", "group", "alice", "streams", "foo", "0"});
  EXPECT_THAT(resp, RespElementsAre(RespArray(ElementsAre("foo", ArrLen(0)))));

  // should return unread entries with key "foo"
  resp = Run({"xreadgroup", "group", "group", "alice", "streams", "foo", ">"});
  // only "foo" key entries are read
  EXPECT_THAT(resp, RespElementsAre(RespArray(ElementsAre("foo", ArrLen(3)))));

  Run({"xadd", "foo", "1-*", "k5", "v5"});
  resp = Run({"xreadgroup", "group", "group", "alice", "streams", "bar", "foo", ">", ">"});
  EXPECT_THAT(resp, RespArray(ElementsAre(ArrLen(2), ArrLen(2))));

  EXPECT_THAT(resp.GetVec()[0].GetVec()[1].GetVec()[0], RespArray(ElementsAre("1-0", ArrLen(2))));
  EXPECT_THAT(resp.GetVec()[1].GetVec()[1].GetVec()[0], RespArray(ElementsAre("1-3", ArrLen(2))));

  // now we can specify id for "foo" and it fetches from alice's consumer PEL
  resp = Run({"xreadgroup", "group", "group", "alice", "streams", "foo", "0"});
  EXPECT_THAT(resp.GetVec()[0].GetVec()[1], ArrLen(4));

  // A pending entry deleted from the stream comes back with null fields.
  Run({"xgroup", "create", "mystream", "group2", "0"});
  Run({"xreadgroup", "group", "group2", "carol", "count", "2", "streams", "mystream", ">"});
  Run({"xdel", "mystream", "1-0"});
  resp = Run({"xreadgroup", "group", "group2", "carol", "streams", "mystream", "0"});
  EXPECT_THAT(resp.GetVec()[0].GetVec()[1],
              RespElementsAre(RespElementsAre("1-0", ArgType(RespExpr::NIL_ARRAY)),
                              RespElementsAre("1-1", RespElementsAre("k2", "v2"))));

  // now ">" gives nil
  resp = Run({"xreadgroup", "group", "group", "alice", "streams", "foo", ">"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL_ARRAY));

  // count limits the fetched entries
  resp = Run(
      {"xreadgroup", "group", "group", "alice", "count", "2", "streams", "foo", "bar", "0", "0"});
  EXPECT_THAT(resp, RespArray(ElementsAre(ArrLen(2), ArrLen(2))));
  EXPECT_THAT(resp.GetVec()[0].GetVec(), ElementsAre("foo", ArrLen(2)));
  EXPECT_THAT(resp.GetVec()[1].GetVec(), ElementsAre("bar", ArrLen(1)));

  // bob will not get entries of alice
  resp = Run({"xreadgroup", "group", "group", "bob", "streams", "foo", "0"});
  EXPECT_THAT(resp, RespElementsAre(RespArray(ElementsAre("foo", ArrLen(0)))));

  resp = Run({"xinfo", "groups", "foo"});
  {
    auto group_info = resp.GetVec()[0].GetVec();
    // 2 consumers created
    EXPECT_THAT(group_info[3], IntArg(2));
    // check last_delivery_id
    EXPECT_THAT(group_info[7], "1-3");
  }

  // Noack
  Run({"xadd", "foo", "1-*", "k6", "v6"});
  resp = Run({"xreadgroup", "group", "group", "bob", "noack", "streams", "foo", ">"});
  // check basic results
  EXPECT_THAT(resp, ArrLen(1));
  EXPECT_THAT(resp.GetVec()[0].GetVec(), ElementsAre("foo", ArrLen(1)));
  // Entry is not inserted in Bob's consumer PEL.
  resp = Run({"xreadgroup", "group", "group", "bob", "streams", "foo", "0"});
  EXPECT_THAT(resp, RespElementsAre(RespArray(ElementsAre("foo", ArrLen(0)))));

  // No Group
  resp = Run({"xreadgroup", "group", "nogroup", "alice", "streams", "foo", "0"});
  EXPECT_THAT(
      resp,
      ErrArg("No such key 'foo' or consumer group 'nogroup' in XREADGROUP with GROUP option"));

  // '>' gives the null array result if group doesn't exist
  resp = Run({"xreadgroup", "group", "group", "alice", "streams", "mystream", ">"});
  EXPECT_THAT(
      resp,
      ErrArg("No such key 'mystream' or consumer group 'group' in XREADGROUP with GROUP option"));

  Run({"xadd", "foo", "1-*", "k7", "v7"});
  resp = Run({"xreadgroup", "group", "group", "alice", "streams", "mystream", "foo", ">", ">"});
  // returns no group error as "group" was not created for mystream.
  EXPECT_THAT(
      resp,
      ErrArg("No such key 'mystream' or consumer group 'group' in XREADGROUP with GROUP option"));

  // returns no group error when key doesn't exists
  // this is how Redis' behave
  resp = Run({"xreadgroup", "group", "group", "consumer", "count", "10", "block", "5000", "streams",
              "nostream", ">"});
  EXPECT_THAT(
      resp,
      ErrArg("No such key 'nostream' or consumer group 'group' in XREADGROUP with GROUP option"));

  // block on empty stream via xgroup create.
  Run({"xgroup", "create", "emptystream", "group", "0", "mkstream"});
  auto before = absl::Now();
  resp = Run({"xreadgroup", "group", "group", "consumer", "count", "10", "block", "1000", "streams",
              "emptystream", ">"});
  EXPECT_GE(absl::Now() - before, absl::Seconds(1));
  EXPECT_THAT(resp, ArgType(RespExpr::NIL_ARRAY));
}

TEST_F(StreamFamilyTest, XReadInsideScriptNoEntries) {
  // Nothing to serve inside a script must reply nil, not abort on AVOID_CONCLUDING.
  Run({"xadd", "s", "1-0", "k", "v"});
  Run({"xgroup", "create", "s", "g", "$"});

  auto resp =
      Run({"eval", "return redis.call('xreadgroup','group','g','c','STREAMS','s','>')", "1", "s"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL));
  EXPECT_EQ(Run({"ping"}), "PONG");

  resp = Run({"eval", "return redis.call('xread','STREAMS','s','$')", "1", "s"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL));
  EXPECT_EQ(Run({"ping"}), "PONG");
}

// A multi-stream XREADGROUP where one stream is valid and another has no matching key/group
// must return NOGROUP without mutating any state on the valid stream: no PEL insertion, no new
// consumer, and no advance of last-delivered-id. Both single shard and cross shard are tested.
TEST_F(StreamFamilyTest, XReadGroupMultiStreamErrorDoesNotMutateState) {
  ASSERT_GT(shard_set->size(), 1u);

  struct Case {
    string_view name;
    bool same_shard;
  };

  const vector<Case> cases = {
      {"same-shard", true},
      {"cross-shard", false},
  };

  for (const Case& tc : cases) {
    SCOPED_TRACE(tc.name);

    const string good = absl::StrCat(tc.name, "-good");
    string missing;
    for (unsigned i = 0; missing.empty(); ++i) {
      string candidate = absl::StrCat(tc.name, "-missing-", i);
      const bool collocated = Shard(candidate, shard_set->size()) == Shard(good, shard_set->size());
      if (collocated == tc.same_shard)
        missing = std::move(candidate);
    }

    Run({"XGROUP", "CREATE", good, "g", "0", "MKSTREAM"});
    Run({"XADD", good, "1-0", "f", "v"});

    // "missing" has no key at all, so this must fail with NOGROUP for it.
    auto resp = Run({"XREADGROUP", "GROUP", "g", "c", "STREAMS", good, missing, ">", ">"});
    EXPECT_THAT(resp, ErrArg(absl::StrCat("No such key '", missing,
                                          "' or consumer group 'g' in XREADGROUP with GROUP "
                                          "option")));

    // Entry 1-0 must not have leaked into the group/consumer PEL.
    auto pending = Run({"XPENDING", good, "g"});
    EXPECT_THAT(pending.GetVec()[0], IntArg(0))
        << "entry 1-0 leaked into the PEL despite the NOGROUP error";

    // Consumer "c" must not have been created, and last-delivered-id must not have advanced.
    auto group_info = Run({"XINFO", "GROUPS", good});
    ASSERT_THAT(group_info, ArrLen(1));
    EXPECT_THAT(
        group_info.GetVec()[0].GetVec(),
        ElementsAre("name", "g", "consumers", IntArg(0), "pending", IntArg(0), "last-delivered-id",
                    "0-0", "entries-read", kMatchNil, "lag", IntArg(1)));
  }
}

TEST_F(StreamFamilyTest, XReadGroupConsumerNamedStreams) {
  Run({"XADD", "COUNT", "1-0", "field", "value"});
  Run({"XGROUP", "CREATE", "COUNT", "grp1", "0"});
  Run({"XADD", "2", "1-0", "field", "value"});
  Run({"XGROUP", "CREATE", "2", "grp1", "0"});
  Run({"XADD", "xp1", "1-0", "field", "value"});
  Run({"XGROUP", "CREATE", "xp1", "grp1", "0"});

  auto resp = Run({"XREADGROUP", "GROUP", "grp1", "STREAMS", "COUNT", "2", "STREAMS", "xp1", ">"});
  EXPECT_THAT(resp, RespElementsAre(RespArray(ElementsAre("xp1", ArrLen(1)))));
}

TEST_F(StreamFamilyTest, XReadBlock) {
  Run({"xadd", "foo", "1-*", "k1", "v1"});
  Run({"xadd", "foo", "1-*", "k2", "v2"});
  Run({"xadd", "foo", "1-*", "k3", "v3"});
  Run({"xadd", "bar", "1-*", "k4", "v4"});

  // Receive all records from both streams.
  auto resp = Run({"xread", "block", "100", "streams", "foo", "bar", "0", "0"});
  EXPECT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec()[0].GetVec(), ElementsAre("foo", ArrLen(3)));
  EXPECT_THAT(resp.GetVec()[1].GetVec(), ElementsAre("bar", ArrLen(1)));

  // Timeout.
  resp = Run({"xread", "block", "1", "streams", "foo", "$"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL_ARRAY));

  // Timeout again, on two steams
  resp = Run({"xread", "block", "1", "streams", "foo", "bar", "$", "$"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL_ARRAY));

  // Run XREAD BLOCK from 2 fibers.
  RespExpr resp0, resp1;
  auto fb0 = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
    resp0 = Run({"xread", "block", "0", "streams", "foo", "$"});
  });
  auto fb1 = pp_->at(1)->LaunchFiber(Launch::dispatch, [&] {
    resp1 = Run({"xread", "block", "0", "streams", "foo", "bar", "$", "$"});
  });
  ThisFiber::SleepFor(50us);

  resp = pp_->at(1)->Await([&] { return Run("xadd", {"xadd", "foo", "1-*", "k5", "v5"}); });

  fb0.Join();
  fb1.Join();

  // Both xread calls should have been unblocked.
  EXPECT_THAT(resp0.GetVec()[0].GetVec(), ElementsAre("foo", ArrLen(1)));
  EXPECT_THAT(resp1.GetVec()[0].GetVec(), ElementsAre("foo", ArrLen(1)));

  // With the RESP3 protocol, a blocked XREAD woken by a new entry should get a valid response.
  Run({"HELLO", "3"});
  RespExpr resp3_reply;
  auto fb2 = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
    resp3_reply = Run({"xread", "block", "0", "streams", "foo", "$"});
  });
  ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO0"); }, 500ms));

  resp = pp_->at(1)->Await([&] { return Run("xadd", {"xadd", "foo", "1-*", "k6", "v6"}); });

  fb2.Join();

  ASSERT_THAT(resp3_reply, RespArray(ElementsAre("foo", ArrLen(1))));
  const auto foo_resp = resp3_reply.GetVec()[1];
  const auto first_entry = foo_resp.GetVec()[0];
  const auto expected = RespArray(ElementsAre("k6", "v6"));
  ASSERT_THAT(first_entry, RespArray(ElementsAre(_, expected)));
}

TEST_F(StreamFamilyTest, XReadBlockIgnoresNonDataWake) {
  Run({"XADD", "foo", "1-0", "field", "value"});

  RespExpr resp;
  auto reader = pp_->at(1)->LaunchFiber(Launch::dispatch, [&] {
    resp = Run({"XREAD", "BLOCK", "0", "STREAMS", "foo", "$"});
  });
  ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO1"); }, 500ms));

  EXPECT_THAT(Run({"PEXPIRE", "foo", "60000"}), IntArg(1));
  EXPECT_TRUE(IsConnBlocked("IO1"));

  // PEXPIRE is a non-data update, so it may not notify blocked readers at all. Drive the wake
  // explicitly to make sure the readiness predicate itself is what keeps XREAD blocked.
  const ShardId sid = Shard("foo", shard_set->size());
  shard_set->Await(sid, [] {
    auto* bc =
        namespaces->GetDefaultNamespace().GetBlockingController(EngineShard::tlocal()->shard_id());
    ASSERT_NE(bc, nullptr);
    bc->Awaken(0, "foo");
    bc->NotifyPending();
  });

  if (WaitUntilCondition([&] { return !IsConnBlocked("IO1"); }, 500ms)) {
    ADD_FAILURE() << "non-data wake unblocked XREAD";
    reader.Join();
    return;
  }

  Run({"XADD", "foo", "2-0", "field", "next"});
  reader.Join();
  EXPECT_THAT(resp.GetVec()[0].GetVec(), ElementsAre("foo", ArrLen(1)));
  EXPECT_EQ(resp.GetVec()[0].GetVec()[1].GetVec()[0].GetVec()[0], "2-0");
}

TEST_F(StreamFamilyTest, XReadBlockIgnoresGeneratedIdChanges) {
  Run({"XGROUP", "CREATE", "plain", "unused", "0", "MKSTREAM"});
  Run({"XSETID", "plain", "100-0"});

  RespExpr plain_resp;
  auto plain_reader = pp_->at(1)->LaunchFiber(Launch::dispatch, [&] {
    plain_resp = Run({"XREAD", "BLOCK", "0", "STREAMS", "plain", "100-0"});
  });
  if (!WaitUntilCondition([&] { return IsConnBlocked("IO1"); }, 500ms)) {
    ADD_FAILURE() << "XREAD completed without a stream entry";
    plain_reader.Join();
    return;
  }

  Run({"XSETID", "plain", "200-0"});
  EXPECT_TRUE(IsConnBlocked("IO1"));
  Run({"XADD", "plain", "201-0", "field", "value"});
  plain_reader.Join();
  EXPECT_EQ(plain_resp.GetVec()[0].GetVec()[1].GetVec()[0].GetVec()[0], "201-0");

  Run({"XGROUP", "CREATE", "grouped", "group", "0", "MKSTREAM"});
  Run({"XSETID", "grouped", "100-0"});

  RespExpr group_resp;
  auto group_reader = pp_->at(1)->LaunchFiber(Launch::dispatch, [&] {
    group_resp =
        Run({"XREADGROUP", "GROUP", "group", "consumer", "BLOCK", "0", "STREAMS", "grouped", ">"});
  });
  if (!WaitUntilCondition([&] { return IsConnBlocked("IO1"); }, 500ms)) {
    ADD_FAILURE() << "XREADGROUP completed without a stream entry";
    group_reader.Join();
    return;
  }

  Run({"XSETID", "grouped", "200-0"});
  EXPECT_TRUE(IsConnBlocked("IO1"));
  Run({"XADD", "grouped", "201-0", "field", "value"});
  group_reader.Join();
  EXPECT_EQ(group_resp.GetVec()[0].GetVec()[1].GetVec()[0].GetVec()[0], "201-0");
}

TEST_F(StreamFamilyTest, XReadGroupBlockwithoutBlock) {
  Run({"xadd", "foo", "1-*", "k1", "v1"});
  Run({"xadd", "foo", "1-*", "k2", "v2"});
  Run({"xadd", "foo", "1-*", "k3", "v3"});
  Run({"xadd", "bar", "1-*", "k4", "v4"});

  Run({"xgroup", "create", "foo", "group", "0"});
  Run({"xgroup", "create", "bar", "group", "0"});

  // Receive all records from both streams.
  auto resp = Run(
      {"xreadgroup", "group", "group", "alice", "block", "100", "streams", "foo", "bar", ">", ">"});
  EXPECT_THAT(resp, RespArray(ElementsAre(ArrLen(2), ArrLen(2))));
  EXPECT_THAT(resp.GetVec()[0].GetVec(), ElementsAre("foo", ArrLen(3)));
  EXPECT_THAT(resp.GetVec()[1].GetVec(), ElementsAre("bar", ArrLen(1)));
}

TEST_F(StreamFamilyTest, XReadGroupBlock) {
  Run({"xgroup", "create", "foo", "group", "0", "MKSTREAM"});
  Run({"xgroup", "create", "bar", "group", "0", "MKSTREAM"});

  // Timeout
  auto resp = Run(
      {"xreadgroup", "group", "group", "alice", "block", "1", "streams", "foo", "bar", ">", ">"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL_ARRAY));

  // Run XREADGROUP BLOCK from 2 fibers.
  RespExpr resp0, resp1;
  auto fb0 = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
    resp0 = Run(
        {"xreadgroup", "group", "group", "alice", "block", "0", "streams", "foo", "bar", ">", ">"});
  });
  auto fb1 = pp_->at(1)->LaunchFiber(Launch::dispatch, [&] {
    resp1 = Run(
        {"xreadgroup", "group", "group", "alice", "block", "0", "streams", "foo", "bar", ">", ">"});
  });
  ThisFiber::SleepFor(50us);

  pp_->at(1)->Await([&] { return Run("xadd", {"xadd", "foo", "1-*", "k5", "v5"}); });
  // Only one xreadgroup call should have been unblocked.

  ThisFiber::SleepFor(50us);
  pp_->at(1)->Await([&] { return Run("xadd", {"xadd", "bar", "1-*", "k5", "v5"}); });
  // The second one should be unblocked
  ThisFiber::SleepFor(50us);

  fb0.Join();
  fb1.Join();

  if (resp0.GetVec()[0].GetVec()[0].GetString() == "foo") {
    EXPECT_THAT(resp0.GetVec()[0].GetVec(), ElementsAre("foo", ArrLen(1)));
    EXPECT_THAT(resp1.GetVec()[0].GetVec(), ElementsAre("bar", ArrLen(1)));
  } else {
    EXPECT_THAT(resp1.GetVec()[0].GetVec(), ElementsAre("foo", ArrLen(1)));
    EXPECT_THAT(resp0.GetVec()[0].GetVec(), ElementsAre("bar", ArrLen(1)));
  }

  // Call XGROUP DESTROY while blocking
  Run({"xgroup", "create", "to-delete", "to-delete", "0", "MKSTREAM"});
  fb0 = pp_->at(1)->LaunchFiber(Launch::dispatch, [&] {
    resp0 = Run({"xreadgroup", "group", "to-delete", "consumer", "block", "0", "streams",
                 "to-delete", ">"});
  });

  Run({"xgroup", "destroy", "to-delete", "to-delete"});
  fb0.Join();
  EXPECT_THAT(resp0, ErrArg("consumer group this client was blocked on no longer exists"));
}

TEST_F(StreamFamilyTest, XReadGroupBlockDelconsumer) {
  Run({"XGROUP", "CREATE", "foo", "group", "0", "MKSTREAM"});

  RespExpr resp0;
  auto fb0 = pp_->at(1)->LaunchFiber(Launch::dispatch, [&] {
    resp0 = Run({"XREADGROUP", "GROUP", "group", "alice", "BLOCK", "0", "streams", "foo", ">"});
  });
  ThisFiber::SleepFor(50us);

  // Del consumer while it's blocked
  RespExpr resp_del_consumer = Run({"XGROUP", "DELCONSUMER", "foo", "group", "alice"});

  pp_->at(1)->Await([&] { return Run("xadd", {"XADD", "foo", "1-0", "k1", "v1"}); });
  fb0.Join();

  EXPECT_THAT(resp0.GetVec()[0].GetVec(), ElementsAre("foo", ArrLen(1)));
  EXPECT_THAT(resp_del_consumer, IntArg(0));
}

TEST_F(StreamFamilyTest, XReadBlockOnEmptiedStream) {
  // XDEL leaves the last generated id behind, but the stream has nothing left to serve, so both
  // reads must block instead of returning an empty reply.
  Run({"xadd", "foo", "1-0", "k", "v"});
  Run({"xdel", "foo", "1-0"});

  EXPECT_THAT(Run({"xread", "block", "1", "streams", "foo", "0"}), ArgType(RespExpr::NIL_ARRAY));

  Run({"xgroup", "create", "foo", "group", "0"});
  EXPECT_THAT(Run({"xreadgroup", "group", "group", "alice", "block", "1", "streams", "foo", ">"}),
              ArgType(RespExpr::NIL_ARRAY));

  // A new entry is still served once it arrives.
  Run({"xadd", "foo", "2-0", "k", "v"});
  auto resp = Run({"xreadgroup", "group", "group", "alice", "block", "1", "streams", "foo", ">"});
  EXPECT_THAT(resp.GetVec()[0].GetVec(), ElementsAre("foo", ArrLen(1)));
}

// A blocked XREAD asks for entries starting at a concrete id. An XADD below that id awakens the
// watch queue, but the reader must stay blocked instead of being served an empty record list.
TEST_F(StreamFamilyTest, XReadBlockIgnoresEntriesBelowRequestedId) {
  Run({"xadd", "foo", "1-0", "k", "v"});

  RespExpr resp;
  auto reader = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
    resp = Run({"xread", "block", "0", "streams", "foo", "5-0"});
  });
  ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO0"); }, 500ms));

  // The wake is processed on the shard thread, so give it a window to land before concluding
  // that the reader stayed blocked.
  pp_->at(1)->Await([&] { return Run({"xadd", "foo", "2-0", "k", "v"}); });
  EXPECT_FALSE(WaitUntilCondition([&] { return !IsConnBlocked("IO0"); }, 100ms))
      << "the reader woke on an entry below the requested id";

  pp_->at(1)->Await([&] { return Run({"xadd", "foo", "6-0", "k", "v"}); });
  reader.Join();
  const auto& stream_resp = resp.GetVec()[0].GetVec();
  EXPECT_THAT(stream_resp, ElementsAre("foo", ArrLen(1)));
  EXPECT_THAT(stream_resp[1].GetVec()[0].GetVec(), ElementsAre("6-0", ArrLen(2)));
}

// The entry that awakens a blocked XREADGROUP can be gone by the time the readiness check runs.
// s->last_id survives it, so the check must not report the emptied stream as ready.
TEST_F(StreamFamilyTest, XReadGroupBlockIgnoresWakeFromRemovedEntry) {
  Run({"xgroup", "create", "foo", "group", "$", "MKSTREAM"});

  RespExpr resp;
  auto reader = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
    resp = Run({"xreadgroup", "group", "group", "alice", "block", "0", "streams", "foo", ">"});
  });
  ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO0"); }, 500ms));

  pp_->at(1)->Await([&] {
    Run({"multi"});
    Run({"xadd", "foo", "1-0", "k", "v"});
    Run({"xdel", "foo", "1-0"});
    return Run({"exec"});
  });
  EXPECT_FALSE(WaitUntilCondition([&] { return !IsConnBlocked("IO0"); }, 100ms))
      << "the reader woke on an entry that the same transaction removed";

  pp_->at(1)->Await([&] { return Run({"xadd", "foo", "2-0", "k", "v"}); });
  reader.Join();
  const auto& stream_resp = resp.GetVec()[0].GetVec();
  EXPECT_THAT(stream_resp, ElementsAre("foo", ArrLen(1)));
  EXPECT_THAT(stream_resp[1].GetVec()[0].GetVec(), ElementsAre("2-0", ArrLen(2)));
}

// The '>' sentinel is UINT64_MAX-UINT64_MAX, but a plain XREAD may legitimately request an id
// with a UINT64_MAX component. Such a read has no consumer group to resolve the start from.
TEST_F(StreamFamilyTest, XReadBlockOnMaxMsId) {
  Run({"xadd", "foo", "1-0", "k", "v"});

  RespExpr resp;
  auto reader = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
    resp = Run({"xread", "block", "0", "streams", "foo", "18446744073709551615-0"});
  });
  ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO0"); }, 500ms));

  pp_->at(1)->Await([&] { return Run({"xadd", "foo", "18446744073709551615-2", "k", "v"}); });
  reader.Join();
  const auto& stream_resp = resp.GetVec()[0].GetVec();
  EXPECT_THAT(stream_resp, ElementsAre("foo", ArrLen(1)));
  EXPECT_THAT(stream_resp[1].GetVec()[0].GetVec(),
              ElementsAre("18446744073709551615-2", ArrLen(2)));
}

// A woken XREAD replies only with the streams that have records. The other requested streams are
// omitted, whether they share the waking shard or not, are missing or hold only older entries.
TEST_F(StreamFamilyTest, XReadBlockOmitsStreamsWithoutRecords) {
  ASSERT_GT(shard_set->size(), 1u);

  const string key_a = "omit-a";
  auto find_key = [&](string_view prefix, bool same_shard) {
    for (unsigned i = 0;; ++i) {
      string candidate = absl::StrCat(prefix, "-", i);
      if ((Shard(candidate, shard_set->size()) == Shard(key_a, shard_set->size())) == same_shard)
        return candidate;
    }
  };
  const string key_b = find_key("omit-b", true);
  const string key_c = find_key("omit-c", false);

  // key_a only holds an entry below the requested id, key_b and key_c do not exist yet.
  Run({"XADD", key_a, "1-0", "f", "v"});

  auto block_and_wake = [&](const string& wake_key) {
    RespExpr resp;
    auto reader = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
      resp = Run({"XREAD", "BLOCK", "0", "STREAMS", key_a, key_b, key_c, "$", "$", "$"});
    });
    EXPECT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO0"); }, 500ms));

    pp_->at(1)->Await([&] { return Run({"XADD", wake_key, "*", "f", "v"}); });
    reader.Join();
    return resp;
  };

  // key_b wakes the reader on the shard it shares with key_a, key_c lives on another shard.
  auto resp = block_and_wake(key_b);
  ASSERT_THAT(resp, ArrLen(1));
  EXPECT_THAT(resp.GetVec()[0], RespElementsAre(key_b, ArrLen(1)));

  // key_c wakes the reader on its own shard, key_b now only holds the entry from the last round.
  resp = block_and_wake(key_c);
  ASSERT_THAT(resp, ArrLen(1));
  EXPECT_THAT(resp.GetVec()[0], RespElementsAre(key_c, ArrLen(1)));

  // RESP3 replies with a map that holds only the stream with records.
  Run({"HELLO", "3"});
  resp = block_and_wake(key_a);
  EXPECT_THAT(resp, RespElementsAre(key_a, ArrLen(1)));
}

// Wake paths differ: DEL/UNLINK/FLUSH and expiry remove the key, while BITOP/RENAME/SUNIONSTORE
// overwrite it in place.
TEST_F(StreamFamilyTest, XReadGroupBlockWakeOnInvalidatedStream) {
  const string kNoGroup = "consumer group this client was blocked on no longer exists";

  struct Case {
    string_view name;
    vector<vector<string>> setup;
    vector<string> invalidate;
    string_view error;
  };

  const vector<Case> cases = {
      {"del", {}, {"DEL", "wake-del"}, kNoGroup},
      {"unlink", {}, {"UNLINK", "wake-unlink"}, kNoGroup},
      {"flushdb", {}, {"FLUSHDB"}, kNoGroup},
      {"flushall", {}, {"FLUSHALL"}, kNoGroup},
      {"expireat", {}, {"EXPIREAT", "wake-expireat", "1"}, kNoGroup},
      {"set", {}, {"SET", "wake-set", "value"}, "WRONGTYPE"},
      {"bitop",
       {{"SET", "bitop-src1", "a"}, {"SET", "bitop-src2", "b"}},
       {"BITOP", "OR", "wake-bitop", "bitop-src1", "bitop-src2"},
       "WRONGTYPE"},
      {"rename",
       {{"SET", "rename-src", "v"}},
       {"RENAME", "rename-src", "wake-rename"},
       "WRONGTYPE"},
      {"sunionstore",
       {{"SADD", "union-src", "member"}},
       {"SUNIONSTORE", "wake-sunionstore", "union-src"},
       "WRONGTYPE"},
  };

  for (const Case& tc : cases) {
    SCOPED_TRACE(tc.name);
    const string key = absl::StrCat("wake-", tc.name);

    Run({"XGROUP", "CREATE", key, "group", "0", "MKSTREAM"});
    for (const vector<string>& cmd : tc.setup)
      Run(absl::Span<const string>(cmd));

    RespExpr resp;
    auto reader = pp_->at(1)->LaunchFiber(Launch::dispatch, [&] {
      resp = Run({"XREADGROUP", "GROUP", "group", "alice", "BLOCK", "0", "STREAMS", key, ">"});
    });
    ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO1"); }, 500ms));

    Run(absl::Span<const string>(tc.invalidate));

    // Bound the wait here and not with a BLOCK timeout: a host stall longer than the timeout
    // expires the reader before the command above runs, which looks like a lost wake.
    bool woken = WaitUntilCondition([&] { return !IsConnBlocked("IO1"); }, 2000ms);
    if (!woken) {
      // Release the reader so that the test fails cleanly instead of hanging on Join().
      Run({"DEL", key});
      Run({"XADD", key, "1-0", "k", "v"});
    }
    reader.Join();
    ASSERT_TRUE(woken) << "XREADGROUP stayed blocked although its stream was invalidated";
    EXPECT_THAT(resp, ErrArg(tc.error));
  }
}

// Deleting the stream must not wake a plain XREAD: it is waiting for entries that a recreated
// stream can still deliver.
TEST_F(StreamFamilyTest, XReadBlockStaysBlockedOnDeletedStream) {
  Run({"xadd", "foo", "1-0", "k", "v"});

  RespExpr resp;
  auto reader = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
    resp = Run({"xread", "block", "0", "streams", "foo", "1-1"});
  });
  ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO0"); }, 500ms));

  pp_->at(1)->Await([&] { return Run({"del", "foo"}); });
  EXPECT_FALSE(WaitUntilCondition([&] { return !IsConnBlocked("IO0"); }, 100ms))
      << "XREAD woke up although the stream can still be recreated";

  pp_->at(1)->Await([&] { return Run({"xadd", "foo", "2-0", "k", "v"}); });
  reader.Join();
  const auto& stream_resp = resp.GetVec()[0].GetVec();
  EXPECT_THAT(stream_resp, ElementsAre("foo", ArrLen(1)));
  EXPECT_THAT(stream_resp[1].GetVec()[0].GetVec(), ElementsAre("2-0", ArrLen(2)));
}

// A blocked XREADGROUP must be woken when its stream expires, not only when it is deleted.
TEST_F(StreamFamilyTest, XReadGroupBlockWakeOnExpiredStream) {
  Run({"xgroup", "create", "foo", "group", "$", "MKSTREAM"});
  Run({"pexpire", "foo", "10"});

  RespExpr resp;
  auto reader = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
    resp = Run({"xreadgroup", "group", "group", "alice", "block", "0", "streams", "foo", ">"});
  });
  ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO0"); }, 500ms));

  // Touching the key lazily expires it, dropping the stream and its consumer group.
  AdvanceTime(100);
  pp_->at(1)->Await([&] { return Run({"exists", "foo"}); });

  bool woken = WaitUntilCondition([&] { return !IsConnBlocked("IO0"); }, 2000ms);
  if (!woken) {
    // Release the reader so that the test fails cleanly instead of hanging on Join().
    pp_->at(1)->Await([&] { return Run({"xadd", "foo", "1-0", "k", "v"}); });
  }
  reader.Join();
  ASSERT_TRUE(woken) << "XREADGROUP stayed blocked although its stream expired";
  EXPECT_THAT(resp, ErrArg("consumer group this client was blocked on no longer exists"));
}

// Active expiry cannot reclaim a key that a blocked client locks, so the heartbeat must still
// wake the reader.
TEST_F(StreamFamilyTest, XReadGroupBlockWakeOnActivelyExpiredStream) {
  Run({"xgroup", "create", "foo", "group", "$", "MKSTREAM"});
  Run({"pexpire", "foo", "10"});

  RespExpr resp;
  auto reader = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
    resp = Run({"xreadgroup", "group", "group", "alice", "block", "0", "streams", "foo", ">"});
  });
  ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO0"); }, 500ms));

  // No client touches the key afterwards: only the heartbeat can unblock the reader.
  AdvanceTime(100);
  bool woken = WaitUntilCondition([&] { return !IsConnBlocked("IO0"); }, 3000ms);
  if (!woken) {
    // Release the reader so that the test fails cleanly instead of hanging on Join().
    pp_->at(1)->Await([&] { return Run({"del", "foo"}); });
  }
  reader.Join();
  ASSERT_TRUE(woken) << "XREADGROUP stayed blocked although its stream expired";
  EXPECT_THAT(resp, ErrArg("consumer group this client was blocked on no longer exists"));
}

TEST_F(StreamFamilyTest, XReadAheadDoesNotSuppressXReadGroupWake) {
  Run({"XGROUP", "CREATE", "foo", "group", "0", "MKSTREAM"});

  RespExpr xreadgroup_resp;
  auto fb0 = pp_->at(1)->LaunchFiber(Launch::dispatch, [&] {
    Run({"XREAD", "BLOCK", "0", "STREAMS", "foo", "$"});
  });
  ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO1"); }, 500ms));

  auto fb1 = pp_->at(2)->LaunchFiber(Launch::dispatch, [&] {
    xreadgroup_resp =
        Run({"XREADGROUP", "GROUP", "group", "bob", "BLOCK", "200", "streams", "foo", ">"});
  });
  ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO2"); }, 500ms));

  Run({"DEL", "foo"});
  fb1.Join();
  EXPECT_THAT(xreadgroup_resp,
              ErrArg("consumer group this client was blocked on no longer exists"));

  Run({"XADD", "foo", "1-0", "k", "v"});
  fb0.Join();
}

// A woken XREADGROUP must validate every watched stream, not just the one that woke it: delivering
// an entry would also add it to the consumer PEL. Both shard layouts matter - the woken shard is
// validated in the action hop, remote ones need the extra validation hop.
TEST_F(StreamFamilyTest, XReadGroupBlockMultiStreamRevalidatesStreams) {
  ASSERT_GT(shard_set->size(), 1u);

  struct Case {
    string_view name;
    bool same_shard;
    vector<string> invalidate;  // applied to key_b, "%s" placeholder replaced by its name
    string_view error;
  };

  const vector<Case> cases = {
      {"remote-group",
       false,
       {"XGROUP", "DESTROY", "%s", "group"},
       "consumer group this client was blocked on no longer exists"},
      {"remote-retype", false, {"SET", "%s", "value"}, "WRONGTYPE"},
      {"same-shard-group",
       true,
       {"XGROUP", "DESTROY", "%s", "group"},
       "consumer group this client was blocked on no longer exists"},
  };

  for (const Case& tc : cases) {
    SCOPED_TRACE(tc.name);

    const string key_a = absl::StrCat(tc.name, "-a");
    string key_b;
    for (unsigned i = 0; key_b.empty(); ++i) {
      string candidate = absl::StrCat(tc.name, "-b-", i);
      const bool collocated =
          Shard(candidate, shard_set->size()) == Shard(key_a, shard_set->size());
      if (collocated == tc.same_shard)
        key_b = std::move(candidate);
    }

    Run({"XGROUP", "CREATE", key_a, "group", "0", "MKSTREAM"});
    Run({"XGROUP", "CREATE", key_b, "group", "0", "MKSTREAM"});

    // Keep the target behind another waiter on key_b, so invalidating key_b wakes only the guard
    // and the target must wake on key_a and revalidate key_b itself.
    RespExpr guard_resp;
    auto guard = pp_->at(1)->LaunchFiber(Launch::dispatch, [&] {
      guard_resp =
          Run({"XREADGROUP", "GROUP", "group", "guard", "BLOCK", "200", "STREAMS", key_b, ">"});
    });
    ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO1"); }, 500ms));

    RespExpr target_resp;
    auto target = pp_->at(2)->LaunchFiber(Launch::dispatch, [&] {
      target_resp = Run({"XREADGROUP", "GROUP", "group", "target", "BLOCK", "200", "STREAMS", key_a,
                         key_b, ">", ">"});
    });
    ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO2"); }, 500ms));

    vector<string> invalidate = tc.invalidate;
    for (string& arg : invalidate) {
      if (arg == "%s")
        arg = key_b;
    }

    Run({"MULTI"});
    Run({"XADD", key_a, "1-0", "f", "v"});
    Run(absl::Span<const string>(invalidate));
    Run({"EXEC"});

    guard.Join();
    target.Join();
    EXPECT_THAT(guard_resp, ErrArg(tc.error));
    EXPECT_THAT(target_resp, ErrArg(tc.error));
    auto pending = Run({"XPENDING", key_a, "group"});
    EXPECT_THAT(pending.GetVec()[0], IntArg(0));
  }
}

// For multi-shard XREADGROUP, the reported error must come from the first invalid key in
// STREAMS argument order, regardless of shard assignment or validation order.
TEST_F(StreamFamilyTest, XReadGroupErrorFollowsArgumentOrder) {
  ASSERT_GT(shard_set->size(), 1u);

  // Find a key that maps to a specific shard.
  auto find_key_on_shard = [&](string_view prefix, ShardId target_shard) {
    for (unsigned i = 0;; ++i) {
      string candidate = absl::StrCat(prefix, "-", i);
      if (Shard(candidate, shard_set->size()) == target_shard)
        return candidate;
    }
  };

  const string key_on_shard1 = find_key_on_shard("nb-shard1", 1);  // 1st: missing key
  const string key_on_shard0 = find_key_on_shard("nb-shard0", 0);  // 2nd: wrong type

  Run({"SET", key_on_shard0, "value"});

  // The first key is missing and the second has the wrong type. The error must come from
  // the first key, even though it is on the higher shard ID.
  auto resp =
      Run({"XREADGROUP", "GROUP", "group", "c", "STREAMS", key_on_shard1, key_on_shard0, ">", ">"});
  EXPECT_THAT(resp, ErrArg("No such key"));

  const string blocked_key_on_shard1 = find_key_on_shard("blk-shard1", 1);
  const string blocked_key_on_shard0 = find_key_on_shard("blk-shard0", 0);
  Run({"XGROUP", "CREATE", blocked_key_on_shard1, "group", "0", "MKSTREAM"});
  Run({"XGROUP", "CREATE", blocked_key_on_shard0, "group", "0", "MKSTREAM"});

  // The first key becomes WRONGTYPE and the second loses its group (NOGROUP). The first
  // key's error must be reported, regardless of shard validation order.
  RespExpr blocked_resp;
  auto reader = pp_->at(1)->LaunchFiber(Launch::dispatch, [&] {
    blocked_resp = Run({"XREADGROUP", "GROUP", "group", "c", "BLOCK", "0", "STREAMS",
                        blocked_key_on_shard1, blocked_key_on_shard0, ">", ">"});
  });
  ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO1"); }, 500ms));

  Run({"MULTI"});
  Run({"XGROUP", "DESTROY", blocked_key_on_shard0, "group"});
  Run({"SET", blocked_key_on_shard1, "value"});
  Run({"EXEC"});

  reader.Join();
  EXPECT_THAT(blocked_resp, ErrArg("WRONGTYPE"));
}

TEST_F(StreamFamilyTest, XReadGroupBlockLazyExpireDuringWakeDoesNotCrash) {
  Run({"XGROUP", "CREATE", "s", "g", "0", "MKSTREAM"});

  RespExpr resp0;
  auto fb0 = pp_->at(1)->LaunchFiber(Launch::dispatch, [&] {
    resp0 = Run({"XREADGROUP", "GROUP", "g", "c", "BLOCK", "200", "STREAMS", "s", ">"});
  });
  ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO1"); }, 500ms));

  Run({"PEXPIRE", "s", "1"});
  AdvanceTime(2);

  // Trigger readiness directly after the TTL has elapsed. FindReadOnly lazily deletes the stream
  // while NotifyPending is scanning it, which queues a duplicate wake for the now-active queue.
  const ShardId sid = Shard("s", shard_set->size());
  shard_set->Await(sid, [] {
    auto* bc =
        namespaces->GetDefaultNamespace().GetBlockingController(EngineShard::tlocal()->shard_id());
    ASSERT_NE(bc, nullptr);
    bc->Awaken(0, "s");
    bc->NotifyPending();
  });

  fb0.Join();
  EXPECT_THAT(resp0, ErrArg("consumer group this client was blocked on no longer exists"));
}

TEST_F(StreamFamilyTest, XReadGroupBlockHonorsCount) {
  Run({"xgroup", "create", "foo", "group", "0", "MKSTREAM"});

  // Block a consumer with COUNT 1.
  RespExpr resp0;
  auto fb0 = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
    resp0 = Run({"xreadgroup", "group", "group", "alice", "count", "1", "block", "0", "streams",
                 "foo", ">"});
  });
  // Wait until the reader is parked in the blocking path (WaitOnWatch flips
  // the connection's `blocked` flag) so the transaction below exercises the
  // wake-up read, not the immediate one. fb0 runs on proactor 0 -> "IO0".
  ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO0"); }, 500ms));

  // Wake it with a transaction adding multiple entries at once. The woken
  // read must honor COUNT like the non-blocking path does, instead of
  // delivering the transaction's whole burst to one consumer.
  auto fb1 = pp_->at(1)->LaunchFiber([&] {
    Run({"multi"});
    Run({"xadd", "foo", "1-1", "k1", "v1"});
    Run({"xadd", "foo", "1-2", "k2", "v2"});
    Run({"xadd", "foo", "1-3", "k3", "v3"});
    auto resp = Run({"exec"});
    ASSERT_THAT(resp, ArrLen(3));
  });

  fb0.Join();
  fb1.Join();

  EXPECT_THAT(resp0.GetVec()[0].GetVec(), ElementsAre("foo", ArrLen(1)));

  // The entries beyond COUNT stay undelivered, available to other consumers.
  auto resp = Run({"xreadgroup", "group", "group", "bob", "count", "10", "streams", "foo", ">"});
  EXPECT_THAT(resp.GetVec()[0].GetVec(), ElementsAre("foo", ArrLen(2)));
}

// Repro for #8071: a blocked multi-stream read woken by a transaction that makes several of its
// streams ready must return all of them.
TEST_F(StreamFamilyTest, XReadBlockMultiStreamWakeSameShard) {
  const string s1 = "s1", s2 = KeyOnShardOf(s1, "s");

  for (bool group : {false, true}) {
    Run({"del", s1, s2});
    Run({"xgroup", "create", s1, "g", "0", "MKSTREAM"});
    Run({"xgroup", "create", s2, "g", "0", "MKSTREAM"});

    RespExpr resp;
    auto reader = pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
      if (group)
        resp = Run({"xreadgroup", "group", "g", "c", "block", "0", "streams", s1, s2, ">", ">"});
      else
        resp = Run({"xread", "block", "0", "streams", s1, s2, "$", "$"});
    });
    ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("IO0"); }, 500ms));

    pp_->at(1)->Await([&] {
      Run({"multi"});
      Run({"xadd", s1, "1-0", "f", "one"});
      Run({"xadd", s2, "1-0", "f", "two"});
      return Run({"exec"});
    });
    reader.Join();

    ASSERT_THAT(resp, ArrLen(2)) << "group=" << group;
    EXPECT_THAT(resp.GetVec()[0].GetVec(), ElementsAre(s1, ArrLen(1))) << "group=" << group;
    EXPECT_THAT(resp.GetVec()[1].GetVec(), ElementsAre(s2, ArrLen(1))) << "group=" << group;
    if (group) {
      EXPECT_THAT(Run({"xpending", s1, "g"}), RespElementsAre(IntArg(1), _, _, _));
      EXPECT_THAT(Run({"xpending", s2, "g"}), RespElementsAre(IntArg(1), _, _, _));
    }
  }
}

// Two consumers of one group: A waits on s1+s2, B on s2 only. Reservation must never wake B to an
// empty read, whichever of them heads the s2 queue.
TEST_F(StreamFamilyTest, XReadGroupBlockMultiStreamWakeNoSteal) {
  const string s1 = "s1", s2 = KeyOnShardOf(s1, "s");

  for (bool b_first : {false, true}) {
    Run({"del", s1, s2});
    Run({"xgroup", "create", s1, "g", "0", "MKSTREAM"});
    Run({"xgroup", "create", s2, "g", "0", "MKSTREAM"});

    RespExpr resp_a, resp_b;
    auto block_a = [&] {
      return pp_->at(0)->LaunchFiber(Launch::dispatch, [&] {
        resp_a =
            Run("a", {"xreadgroup", "group", "g", "a", "block", "0", "streams", s1, s2, ">", ">"});
      });
    };
    auto block_b = [&] {
      return pp_->at(2)->LaunchFiber(Launch::dispatch, [&] {
        resp_b = Run("b", {"xreadgroup", "group", "g", "b", "block", "0", "streams", s2, ">"});
      });
    };
    util::fb2::Fiber fa, fb;
    if (b_first) {
      fb = block_b();
      ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("b"); }, 500ms));
      fa = block_a();
      ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("a"); }, 500ms));
    } else {
      fa = block_a();
      ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("a"); }, 500ms));
      fb = block_b();
      ASSERT_TRUE(WaitUntilCondition([&] { return IsConnBlocked("b"); }, 500ms));
    }

    pp_->at(1)->Await([&] {
      Run({"multi"});
      Run({"xadd", s1, "1-0", "f", "one"});
      Run({"xadd", s2, "1-0", "f", "two"});
      return Run({"exec"});
    });
    fa.Join();

    if (b_first) {
      // B heads s2, so s2 is reserved for B and A only gets s1.
      fb.Join();
      ASSERT_THAT(resp_a, ArrLen(1)) << resp_a;
      EXPECT_THAT(resp_a.GetVec()[0].GetVec(), ElementsAre(s1, ArrLen(1))) << resp_a;
      EXPECT_THAT(resp_b.GetVec()[0].GetVec(), ElementsAre(s2, ArrLen(1))) << resp_b;
    } else {
      // A heads both queues and takes both streams; B stays blocked until s2 grows again.
      ASSERT_THAT(resp_a, ArrLen(2)) << resp_a;
      EXPECT_THAT(resp_a.GetVec()[1].GetVec(), ElementsAre(s2, ArrLen(1)));
      ThisFiber::SleepFor(20ms);
      EXPECT_TRUE(IsConnBlocked("b"));
      Run({"xadd", s2, "2-0", "f", "three"});
      fb.Join();
      // B gets the new entry, not the one A already consumed.
      EXPECT_THAT(resp_b.GetVec()[0].GetVec(),
                  ElementsAre(s2, RespElementsAre(RespElementsAre("2-0", _))))
          << resp_b;
    }
  }
}

TEST_F(StreamFamilyTest, XReadInvalidArgs) {
  // Invalid COUNT value.
  auto resp = Run({"xread", "count", "invalid", "streams", "s1", "s2", "0", "0"});
  EXPECT_THAT(resp, ErrArg("not an integer or out of range"));

  // Missing COUNT value.
  resp = Run({"xread", "count"});
  EXPECT_THAT(resp, ErrArg("wrong number of arguments for 'xread' command"));

  // Invalid BLOCK value.
  resp = Run({"xread", "block", "invalid", "streams", "s1", "s2", "0", "0"});
  EXPECT_THAT(resp, ErrArg("not an integer or out of range"));

  // Missing BLOCK value.
  resp = Run({"xread", "block", "streams", "s1", "s2", "0", "0"});
  EXPECT_THAT(resp, ErrArg("not an integer or out of range"));

  // Missing STREAMS.
  resp = Run({"xread", "count", "5"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  // Unbalanced list of streams.
  resp = Run({"xread", "count", "invalid", "streams", "s1", "s2", "0", "0"});
  EXPECT_THAT(resp, ErrArg("value is not an integer"));

  // Wrong type.
  Run({"set", "foo", "v"});
  resp = Run({"xread", "streams", "foo", "0"});
  EXPECT_THAT(resp, ErrArg("key holding the wrong kind of value"));
}

TEST_F(StreamFamilyTest, XReadGroupInvalidArgs) {
  Run({"xgroup", "create", "group", "foo", "0", "mkstream"});
  // Invalid COUNT value.
  auto resp =
      Run({"xreadgroup", "group", "group", "alice", "count", "invalid", "streams", "foo", "0"});
  EXPECT_THAT(resp, ErrArg("not an integer or out of range"));

  // Invalid "stream" instead of GROUP.
  resp = Run({"xreadgroup", "stream", "group", "alice", "count", "1", "streams", "foo", "0"});
  EXPECT_THAT(resp, ErrArg("Missing 'GROUP' in 'XREADGROUP' command"));

  // Missing streams.
  resp = Run({"xreadgroup", "group", "group", "alice", "streams"});
  EXPECT_THAT(resp, ErrArg("wrong number of arguments for 'xreadgroup' command"));

  // Missing consumer.
  resp = Run({"xreadgroup", "group", "group", "streams", "foo", "0"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  // Missing block value.
  resp = Run({"xreadgroup", "group", "group", "alice", "block", "streams", "foo", "0"});
  EXPECT_THAT(resp, ErrArg("not an integer or out of range"));

  // Invalid block value.
  resp = Run({"xreadgroup", "group", "group", "alice", "block", "invalid", "streams", "foo", "0"});
  EXPECT_THAT(resp, ErrArg("not an integer or out of range"));

  // Unbalanced list of streams.
  resp = Run({"xreadgroup", "group", "group", "alice", "streams", "s1", "s2", "s3", "0", "0"});
  EXPECT_THAT(resp, ErrArg("Unbalanced 'xreadgroup' list of streams: for each stream key an ID or "
                           "'>' must be specified"));

  resp = Run({"XREAD", "COUNT", "1", "STREAMS", "mystream"});
  ASSERT_THAT(resp, ErrArg("Unbalanced 'xread' list of streams: for each stream key an ID or '$' "
                           "must be specified"));
}

TEST_F(StreamFamilyTest, XReadGroupEmpty) {
  Run({"XADD", "stream", "*", "foo", "bar"});
  Run({"XGROUP", "CREATE", "stream", "group", "0"});
  auto resp = Run({"XREADGROUP", "GROUP", "group", "consumer1", "STREAMS", "stream", "0"});
  EXPECT_THAT(resp, RespElementsAre(RespArray(ElementsAre("stream", ArrLen(0)))));
}

TEST_F(StreamFamilyTest, Issue854) {
  auto resp = Run({"xgroup", "help"});
  EXPECT_THAT(resp, ArgType(RespExpr::ARRAY));

  resp = Run({"eval", "redis.call('xgroup', 'help')", "0"});
  EXPECT_THAT(resp, ErrArg("is not allowed"));
}

TEST_F(StreamFamilyTest, XGroupHelpBatchCacheCollision) {
  // Regression: within a squashed pipeline batch, XGROUP HELP resolves to the hidden _XGROUP_HELP
  // command. It must not poison the per-verb command cache, otherwise a following XGROUP CREATE
  // would run the help handler instead of creating the group.
  RunMany({{"xgroup", "help"}, {"xgroup", "create", "foo", "group", "$", "MKSTREAM"}});

  auto resp = Run({"xinfo", "stream", "foo"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto vec = resp.GetVec();
  // The "groups" field must report a single created consumer group.
  EXPECT_THAT(vec[14], "groups");
  EXPECT_THAT(vec[15], IntArg(1));
}

TEST_F(StreamFamilyTest, XGroupConsumer) {
  Run({"xgroup", "create", "foo", "group", "$", "MKSTREAM"});
  auto resp = Run({"xgroup", "createconsumer", "foo", "group", "bob"});
  EXPECT_THAT(resp, IntArg(1));
  Run({"xgroup", "createconsumer", "foo", "group", "alice"});
  resp = Run({"xinfo", "groups", "foo"});
  EXPECT_THAT(resp.GetVec()[0].GetVec()[3], IntArg(2));
  Run({"xgroup", "delconsumer", "foo", "group", "alice"});
  resp = Run({"xinfo", "groups", "foo"});
  EXPECT_THAT(resp.GetVec()[0].GetVec()[3], IntArg(1));

  resp = Run({"xgroup", "createconsumer", "foo", "group", "alice"});
  EXPECT_THAT(resp, IntArg(1));

  // ensure createconsumer doesn't create consumer that already exists
  resp = Run({"xgroup", "createconsumer", "foo", "group", "alice"});
  EXPECT_THAT(resp, IntArg(0));

  // nogrouperror
  resp = Run({"xgroup", "createconsumer", "foo", "not-exists", "alice"});
  EXPECT_THAT(resp, ErrArg("NOGROUP"));
}

TEST_F(StreamFamilyTest, XGroupCreateConsumerEmptyName) {
  Run({"xgroup", "create", "foo", "group", "$", "MKSTREAM"});
  EXPECT_THAT(Run({"xgroup", "createconsumer", "foo", "group", ""}), IntArg(1));
  auto resp = Run({"dump", "foo"});
  EXPECT_EQ(Run({"restore", "bar", "0", ToSV(resp.GetBuf())}), "OK");
  EXPECT_THAT(Run({"xgroup", "createconsumer", "bar", "group", ""}), IntArg(0));
}

TEST_F(StreamFamilyTest, XClaimEmptyNames) {
  Run({"xadd", "foo", "1-0", "k", "v"});
  Run({"xgroup", "create", "foo", "", "0"});
  Run({"xreadgroup", "group", "", "alice", "streams", "foo", ">"});
  EXPECT_THAT(Run({"xclaim", "foo", "", "", "0", "1-0", "justid"}), RespElementsAre("1-0"));
  EXPECT_THAT(
      Run({"xautoclaim", "foo", "", "", "0", "0-0", "justid"}),
      RespArray(ElementsAre("0-0", RespArray(ElementsAre("1-0")), RespArray(ElementsAre()))));
}

TEST_F(StreamFamilyTest, Xclaim) {
  Run({"xadd", "foo", "1-0", "k1", "v1"});
  Run({"xadd", "foo", "1-1", "k2", "v2"});
  Run({"xadd", "foo", "1-2", "k3", "v3"});
  Run({"xadd", "foo", "1-3", "k4", "v4"});

  // create a group for foo stream
  Run({"xgroup", "create", "foo", "group", "0"});
  // alice consume all the stream entries
  Run({"xreadgroup", "group", "group", "alice", "streams", "foo", ">"});

  // bob claims alice's two pending stream entries
  auto resp = Run({"xclaim", "foo", "group", "bob", "0", "1-2", "1-3"});
  EXPECT_THAT(resp, RespArray(ElementsAre(
                        RespArray(ElementsAre("1-2", RespArray(ElementsAre("k3", "v3")))),
                        RespArray(ElementsAre("1-3", RespArray(ElementsAre("k4", "v4")))))));

  // bob really have these claimed entries
  resp = Run({"xreadgroup", "group", "group", "bob", "streams", "foo", "0"});
  EXPECT_THAT(
      resp, RespElementsAre(RespArray(ElementsAre(
                "foo", RespArray(ElementsAre(
                           RespArray(ElementsAre("1-2", RespArray(ElementsAre("k3", "v3")))),
                           RespArray(ElementsAre("1-3", RespArray(ElementsAre("k4", "v4"))))))))));

  // alice no longer have those entries
  resp = Run({"xreadgroup", "group", "group", "alice", "streams", "foo", "0"});
  EXPECT_THAT(
      resp, RespElementsAre(RespArray(ElementsAre(
                "foo", RespArray(ElementsAre(
                           RespArray(ElementsAre("1-0", RespArray(ElementsAre("k1", "v1")))),
                           RespArray(ElementsAre("1-1", RespArray(ElementsAre("k2", "v2"))))))))));

  // xclaim ensures that entries before the min-idle-time are not claimed by bob
  resp = Run({"xclaim", "foo", "group", "bob", "3600000", "1-0"});
  EXPECT_THAT(resp, ArrLen(0));
  resp = Run({"xreadgroup", "group", "group", "alice", "streams", "foo", "0"});
  EXPECT_THAT(
      resp, RespElementsAre(RespArray(ElementsAre(
                "foo", RespArray(ElementsAre(
                           RespArray(ElementsAre("1-0", RespArray(ElementsAre("k1", "v1")))),
                           RespArray(ElementsAre("1-1", RespArray(ElementsAre("k2", "v2"))))))))));

  Run({"xadd", "foo", "1-4", "k5", "v5"});
  Run({"xreadgroup", "group", "group", "alice", "streams", "foo", ">"});
  // xclaim returns only claimed ids when justid is set
  resp = Run({"xclaim", "foo", "group", "bob", "0", "1-0", "1-4", "justid"});
  EXPECT_THAT(resp.GetVec(), ElementsAre("1-0", "1-4"));

  Run({"xadd", "foo", "1-5", "k6", "v6"});
  // bob should claim the id forcefully even if it is not yet present in group pel
  resp = Run({"xclaim", "foo", "group", "bob", "0", "1-5", "force", "justid"});
  EXPECT_THAT(resp, RespElementsAre("1-5"));
  resp = Run({"xreadgroup", "group", "group", "bob", "streams", "foo", "0"});
  EXPECT_THAT(resp.GetVec()[0].GetVec()[1].GetVec()[4].GetVec(),
              ElementsAre("1-5", RespArray(ElementsAre("k6", "v6"))));

  TEST_current_time_ms += 2000;
  resp = Run({"xclaim", "foo", "group", "alice", "0", "1-4", "TIME",
              absl::StrCat(TEST_current_time_ms - 500), "justid"});
  EXPECT_THAT(resp, RespElementsAre("1-4"));

  // min idle time is exceeded for this entry
  resp = Run({"xclaim", "foo", "group", "bob", "600", "1-4"});
  ASSERT_THAT(resp, ArrLen(0));

  resp = Run({"xclaim", "foo", "group", "bob", "400", "1-4", "justid"});
  EXPECT_THAT(resp, RespElementsAre("1-4"));

  //  test RETRYCOUNT
  Run({"xadd", "foo", "1-6", "k7", "v7"});
  resp = Run({"xclaim", "foo", "group", "bob", "0", "1-6", "force", "justid", "retrycount", "5"});
  EXPECT_THAT(resp, RespElementsAre("1-6"));
  resp = Run({"xpending", "foo", "group", "1-6", "1-6", "1"});
  EXPECT_THAT(resp.GetVec()[0].GetVec(),
              ElementsAre("1-6", "bob", ArgType(RespExpr::INT64), IntArg(5)));

  // test LASTID
  Run({"xreadgroup", "group", "group", "bob", "count", "2", "streams", "foo", ">"});
  Run({"xclaim", "foo", "group", "alice", "0", "1-6", "LASTID", "1-4"});
  resp = Run({"xinfo", "groups", "foo"});
  EXPECT_EQ(resp.GetVec()[0].GetVec()[7], "1-6");

  Run({"xclaim", "foo", "group", "bob", "0", "1-6", "LASTID", "1-9"});
  resp = Run({"xinfo", "groups", "foo"});
  EXPECT_EQ(resp.GetVec()[0].GetVec()[7], "1-9");

  // LASTID moves the cursor to a deleted entry. Nothing is unread, so the lag must not come from
  // the read counter of the old cursor.
  Run("XADD bar 1-0 k v");
  Run("XADD bar 2-0 k v");
  Run("XADD bar 3-0 k v");
  Run("XGROUP CREATE bar group 0");
  Run("XREADGROUP GROUP group alice COUNT 1 STREAMS bar >");
  Run("XDEL bar 3-0");
  Run("XCLAIM bar group bob 0 1-0 LASTID 3-0 JUSTID");
  resp = Run("XINFO GROUPS bar");
  EXPECT_THAT(resp.GetVec()[0].GetVec(),
              ElementsAre("name", "group", "consumers", IntArg(2), "pending", IntArg(1),
                          "last-delivered-id", "3-0", "entries-read", kMatchNil, "lag", IntArg(0)));
}

TEST_F(StreamFamilyTest, XTrim) {
  Run({"xadd", "foo", "1-*", "k", "v"});
  Run({"xadd", "foo", "1-*", "k", "v"});
  Run({"xadd", "foo", "1-*", "k", "v"});
  Run({"xadd", "foo", "1-*", "k", "v"});

  // Trim to maxlen 2, 2 entries should have been deleted with 2 entries remaining.
  auto resp = Run({"xtrim", "foo", "maxlen", "2"});
  EXPECT_THAT(resp, IntArg(2));
  resp = Run({"xlen", "foo"});
  EXPECT_THAT(resp, IntArg(2));

  Run({"xadd", "foo", "1-*", "k", "v"});
  Run({"xadd", "foo", "1-*", "k", "v"});

  // Trim messages whose ID is before 1-4, 2 entries should have been deleted with
  // 2 entries remaining.
  resp = Run({"xtrim", "foo", "minid", "1-4"});
  EXPECT_THAT(resp, IntArg(2));
  resp = Run({"xlen", "foo"});
  EXPECT_THAT(resp, IntArg(2));

  // Trim no changes needed.
  resp = Run({"xtrim", "foo", "maxlen", "5"});
  EXPECT_THAT(resp, IntArg(0));
  resp = Run({"xlen", "foo"});
  EXPECT_THAT(resp, IntArg(2));

  Run({"xadd", "foo", "1-*", "k", "v"});
  Run({"xadd", "foo", "1-*", "k", "v"});

  // Trim exact.
  resp = Run({"xtrim", "foo", "maxlen", "=", "2"});
  EXPECT_THAT(resp, IntArg(2));
  resp = Run({"xlen", "foo"});
  EXPECT_THAT(resp, IntArg(2));

  Run({"xadd", "foo", "1-*", "k", "v"});
  Run({"xadd", "foo", "1-*", "k", "v"});

  // Trim approx.
  resp = Run({"xtrim", "foo", "maxlen", "~", "2"});
  EXPECT_THAT(resp, IntArg(0));
  resp = Run({"xlen", "foo"});
  EXPECT_THAT(resp, IntArg(4));

  // Trim stream not found should return no entries.
  resp = Run({"xtrim", "notfound", "maxlen", "5"});
  EXPECT_THAT(resp, IntArg(0));
}

TEST_F(StreamFamilyTest, XTrimInvalidArgs) {
  // Missing threshold.
  auto resp = Run({"xtrim", "foo"});
  EXPECT_THAT(resp, ErrArg("wrong number of arguments"));
  resp = Run({"xtrim", "foo", "maxlen"});
  EXPECT_THAT(resp, ErrArg("wrong number of arguments"));
  resp = Run({"xtrim", "foo", "minid"});
  EXPECT_THAT(resp, ErrArg("wrong number of arguments"));

  // Invalid threshold.
  resp = Run({"xtrim", "foo", "maxlen", "nan"});
  EXPECT_THAT(resp, ErrArg("not an integer or out of range"));
  resp = Run({"xtrim", "foo", "maxlen", "-1"});
  EXPECT_THAT(resp, ErrArg("not an integer or out of range"));
  resp = Run({"xtrim", "foo", "minid", "nan"});
  EXPECT_THAT(resp, ErrArg("Invalid stream ID"));

  // Limit with non-approx.
  resp = Run({"xtrim", "foo", "maxlen", "2", "limit", "5"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  // Include both maxlen and minid.
  resp = Run({"xtrim", "foo", "maxlen", "2", "minid", "1-1"});
  EXPECT_THAT(resp, ErrArg("MAXLEN and MINID options at the same time are not compatible"));
  resp = Run({"xtrim", "foo", "minid", "1-1", "maxlen", "2"});
  EXPECT_THAT(resp, ErrArg("MAXLEN and MINID options at the same time are not compatible"));

  // Invalid limit.
  resp = Run({"xtrim", "foo", "maxlen", "~", "2", "limit", "nan"});
  EXPECT_THAT(resp, ErrArg("value is not an integer or out of range"));
}

TEST_F(StreamFamilyTest, SpecialTokensAsExplicitId) {
  Run({"xadd", "s", "1-0", "a", "1"});
  Run({"xadd", "s", "2-0", "b", "2"});
  Run({"xgroup", "create", "s", "g", "0"});
  EXPECT_THAT(Run({"xtrim", "s", "minid", "*"}), ErrArg("Invalid stream ID"));
  EXPECT_THAT(Run({"xtrim", "s", "minid", "+"}), ErrArg("Invalid stream ID"));
  EXPECT_THAT(Run({"xadd", "s", "minid", "+", "3-0", "c", "3"}), ErrArg("Invalid stream ID"));
  EXPECT_THAT(Run({"xsetid", "s", "*"}), ErrArg("Invalid stream ID"));
  EXPECT_THAT(Run({"xdel", "s", "1-*"}), ErrArg("Invalid stream ID"));
  EXPECT_THAT(Run({"xgroup", "create", "s", "g2", "*"}), ErrArg("Invalid stream ID"));
  EXPECT_THAT(Run({"xgroup", "setid", "s", "g", "*"}), ErrArg("Invalid stream ID"));
  EXPECT_THAT(Run({"xautoclaim", "s", "g", "c", "0", "*"}), ErrArg("Invalid stream ID"));
  EXPECT_THAT(Run({"xlen", "s"}), IntArg(2));
}

TEST_F(StreamFamilyTest, XTrimWrongSyntax) {
  auto resp = Run({"xtrim", "-992", "k1 \"v1\" k2 \"v2 with spaces\" \"k3 with spaces\" \"v3\"",
                   "list1 element1"});
  EXPECT_THAT(resp, ErrArg("syntax error"));
}

TEST_F(StreamFamilyTest, XPending) {
  Run({"xadd", "foo", "1-0", "k1", "v1"});
  Run({"xadd", "foo", "1-1", "k2", "v2"});
  Run({"xadd", "foo", "1-2", "k3", "v3"});

  // create a group for foo stream
  Run({"xgroup", "create", "foo", "group", "0"});
  // alice consume all the stream entries
  Run({"xreadgroup", "group", "group", "alice", "streams", "foo", ">"});
  // bob doesn't have pending entries
  Run({"xgroup", "createconsumer", "foo", "group", "bob"});

  // XPending should print 4 entries
  auto resp = Run({"xpending", "foo", "group"});
  EXPECT_THAT(resp,
              RespArray(ElementsAre(IntArg(3), "1-0", "1-2",
                                    RespArray(ElementsAre(RespArray(ElementsAre("alice", "3")))))));

  resp = Run({"xpending", "foo", "group", "-", "+", "10"});
  EXPECT_THAT(resp,
              RespArray(ElementsAre(
                  RespArray(ElementsAre("1-0", "alice", ArgType(RespExpr::INT64), IntArg(1))),
                  RespArray(ElementsAre("1-1", "alice", ArgType(RespExpr::INT64), IntArg(1))),
                  RespArray(ElementsAre("1-2", "alice", ArgType(RespExpr::INT64), IntArg(1))))));

  // An unknown consumer owns nothing: empty, not the whole group PEL.
  EXPECT_THAT(Run({"xpending", "foo", "group", "-", "+", "10", "nobody"}), ArrLen(0));
  EXPECT_THAT(Run({"xpending", "foo", "group", "-", "+", "10", ""}), ArrLen(0));

  // only return a single entry
  resp = Run({"xpending", "foo", "group", "-", "+", "1"});
  EXPECT_THAT(resp.GetVec()[0].GetVec(),
              ElementsAre("1-0", "alice", ArgType(RespExpr::INT64), IntArg(1)));

  // Bob read a new entry
  Run({"xadd", "foo", "1-3", "k4", "v4"});
  Run({"xreadgroup", "group", "group", "bob", "streams", "foo", ">"});
  // Bob now has` an entry in his pending list
  resp = Run({"xpending", "foo", "group", "-", "+", "10", "bob"});
  EXPECT_THAT(resp.GetVec()[0].GetVec(),
              ElementsAre("1-3", "bob", ArgType(RespExpr::INT64), IntArg(1)));

  Run({"xadd", "foo", "1-4", "k5", "v5"});
  TEST_current_time_ms = 100;
  Run({"xreadgroup", "group", "group", "bob", "streams", "foo", ">"});
  TEST_current_time_ms += 3000;

  // min-idle-time is exceeding the delivery time of last inserted entry
  resp = Run({"xpending", "foo", "group", "IDLE", "4000", "-", "+", "10"});
  EXPECT_THAT(resp, ArrLen(0));
}

TEST_F(StreamFamilyTest, XPendingMissingGroup) {
  auto resp = Run({"xpending", "?"});
  EXPECT_THAT(resp, ErrArg("wrong number of arguments"));
}

TEST_F(StreamFamilyTest, XReadGroupEmptyConsumer) {
  Run({"xadd", "s", "*", "x", "y"});
  Run({"xgroup", "create", "s", "g", "0"});
  auto resp = Run({"xreadgroup", "group", "g", "", "streams", "s", ">"});
  EXPECT_THAT(resp, RespElementsAre(RespArray(ElementsAre("s", ArrLen(1)))));
}

TEST_F(StreamFamilyTest, XPendingInvalidArgs) {
  Run({"xadd", "foo", "1-0", "k1", "v1"});
  Run({"xadd", "foo", "1-1", "k2", "v2"});

  auto resp = Run({"xpending", "unknown", "group"});
  EXPECT_THAT(resp, ErrArg("no such key"));

  // group doesn't exist
  resp = Run({"xpending", "foo", "group"});
  EXPECT_THAT(resp, ErrArg("NOGROUP"));

  Run({"xgroup", "create", "foo", "group", "0"});
  // start end count not provided
  resp = Run({"xpending", "foo", "group", "IDLE", "0"});
  EXPECT_THAT(resp, ErrArg("wrong number of arguments"));

  // count not provided
  resp = Run({"xpending", "foo", "group", "-", "+"});
  EXPECT_THAT(resp, ErrArg("wrong number of arguments"));
}

TEST_F(StreamFamilyTest, XPendingEmpty) {
  Run({"XADD", "stream", "*", "foo", "bar"});
  Run({"XADD", "stream", "*", "foo", "bar"});
  Run({"XGROUP", "CREATE", "stream", "group", "0"});
  auto resp = Run({"XPENDING", "stream", "group"});
  // Empty PEL: null min/max ids and a null array for the consumers list.
  EXPECT_THAT(
      resp, RespArray(ElementsAre(IntArg(0), kMatchNil, kMatchNil, ArgType(RespExpr::NIL_ARRAY))));
}

TEST_F(StreamFamilyTest, XAck) {
  Run({"xadd", "foo", "1-0", "k0", "v0"});
  Run({"xadd", "foo", "1-1", "k1", "v1"});
  Run({"xadd", "foo", "1-2", "k2", "v2"});
  Run({"xadd", "foo", "1-3", "k3", "v3"});
  Run({"xgroup", "create", "foo", "cgroup", "0"});
  Run({"xreadgroup", "group", "cgroup", "consumer", "count", "4", "streams", "foo", ">"});

  // PEL of cgroup now has 4 messages.
  // Acknowledge a message that exists.
  auto resp = Run({"xack", "foo", "cgroup", "1-0"});
  EXPECT_THAT(resp, IntArg(1));

  // acknowledge a message from non-existing stream.
  resp = Run({"xack", "nosuchstream", "cgroup", "1-0"});
  EXPECT_THAT(resp, IntArg(0));

  // acknowledge a message for a non-existing consumer group.
  resp = Run({"xack", "foo", "nosuchcgroup", "1-0"});
  EXPECT_THAT(resp, IntArg(0));

  // Verifies message id 1-0 gets removed from PEL.
  resp = Run({"xreadgroup", "group", "cgroup", "consumer", "streams", "foo", "0"});
  EXPECT_THAT(
      resp, RespElementsAre(RespArray(ElementsAre(
                "foo", RespArray(ElementsAre(
                           RespArray(ElementsAre("1-1", RespArray(ElementsAre("k1", "v1")))),
                           RespArray(ElementsAre("1-2", RespArray(ElementsAre("k2", "v2")))),
                           RespArray(ElementsAre("1-3", RespArray(ElementsAre("k3", "v3"))))))))));

  // acknowledge a message that doesn't exist
  resp = Run({"xack", "foo", "cgroup", "1-9"});
  EXPECT_THAT(resp, IntArg(0));

  // Verifies no message gets removed from PEL.
  resp = Run({"xreadgroup", "group", "cgroup", "consumer", "streams", "foo", "0"});
  EXPECT_THAT(
      resp, RespElementsAre(RespArray(ElementsAre(
                "foo", RespArray(ElementsAre(
                           RespArray(ElementsAre("1-1", RespArray(ElementsAre("k1", "v1")))),
                           RespArray(ElementsAre("1-2", RespArray(ElementsAre("k2", "v2")))),
                           RespArray(ElementsAre("1-3", RespArray(ElementsAre("k3", "v3"))))))))));

  // acknowledge another message that exists and one non-existing message.
  resp = Run({"xack", "foo", "cgroup", "1-3", "1-9"});
  EXPECT_THAT(resp, IntArg(1));

  // Verifies only "1-3" gets removed from PEL.
  resp = Run({"xreadgroup", "group", "cgroup", "consumer", "streams", "foo", "0"});
  EXPECT_THAT(
      resp, RespElementsAre(RespArray(ElementsAre(
                "foo", RespArray(ElementsAre(
                           RespArray(ElementsAre("1-1", RespArray(ElementsAre("k1", "v1")))),
                           RespArray(ElementsAre("1-2", RespArray(ElementsAre("k2", "v2"))))))))));

  // acknowledge all the existing messages left.
  resp = Run({"xack", "foo", "cgroup", "1-1", "1-2"});
  EXPECT_THAT(resp, IntArg(2));

  // Verifies that PEL is empty.
  resp = Run({"xreadgroup", "group", "cgroup", "consumer", "streams", "foo", "0"});
  EXPECT_THAT(resp, RespElementsAre(RespArray(ElementsAre("foo", ArrLen(0)))));
}

TEST_F(StreamFamilyTest, XInfoGroups) {
  Run({"del", "mystream"});
  Run({"xgroup", "create", "mystream", "mygroup", "$", "MKSTREAM"});

  // non-existent-stream
  auto resp = Run({"xinfo", "groups", "non-existent-stream"});
  EXPECT_THAT(resp, ErrArg("no such key"));

  // group with no consumers
  resp = Run({"xinfo", "groups", "mystream"});
  ASSERT_THAT(resp, ArrLen(1));
  EXPECT_THAT(resp.GetVec()[0].GetVec(),
              ElementsAre("name", "mygroup", "consumers", IntArg(0), "pending", IntArg(0),
                          "last-delivered-id", "0-0", "entries-read", kMatchNil, "lag", IntArg(0)));

  // group with multiple consumers
  Run({"xgroup", "createconsumer", "mystream", "mygroup", "consumer1"});
  Run({"xgroup", "createconsumer", "mystream", "mygroup", "consumer2"});
  resp = Run({"xinfo", "groups", "mystream"});
  ASSERT_THAT(resp, ArrLen(1));
  EXPECT_THAT(resp.GetVec()[0].GetVec()[3], IntArg(2));

  // group with lag
  Run({"xadd", "mystream", "1-0", "test-field-1", "test-value-1"});
  Run({"xadd", "mystream", "2-0", "test-field-2", "test-value-2"});
  resp = Run({"xinfo", "groups", "mystream"});
  EXPECT_THAT(resp.GetVec()[0].GetVec()[11], IntArg(2));
  EXPECT_THAT(resp.GetVec()[0].GetVec()[7], "0-0");

  // group with no lag, before ack
  Run({"xreadgroup", "group", "mygroup", "consumer1", "STREAMS", "mystream", ">"});
  resp = Run({"xinfo", "groups", "mystream"});
  EXPECT_THAT(resp.GetVec()[0].GetVec(),
              ElementsAre("name", "mygroup", "consumers", IntArg(2), "pending", IntArg(2),
                          "last-delivered-id", "2-0", "entries-read", IntArg(2), "lag", IntArg(0)));

  // after ack
  Run({"xack", "mystream", "mygroup", "1-0"});
  Run({"xack", "mystream", "mygroup", "2-0"});
  resp = Run({"xinfo", "groups", "mystream"});
  EXPECT_THAT(resp.GetVec()[0].GetVec(),
              ElementsAre("name", "mygroup", "consumers", IntArg(2), "pending", IntArg(0),
                          "last-delivered-id", "2-0", "entries-read", IntArg(2), "lag", IntArg(0)));

  // Deleting the delivery cursor preserves lag across subsequent appends and partial reads.
  Run("XDEL mystream 2-0");
  EXPECT_THAT(Run("XINFO GROUPS mystream").GetVec()[0].GetVec()[11], IntArg(0));
  Run("XADD mystream 3-0 job next");
  EXPECT_THAT(Run("XINFO GROUPS mystream").GetVec()[0].GetVec()[11], IntArg(1));
  Run("XADD mystream 4-0 job later");
  Run("XREADGROUP GROUP mygroup consumer1 COUNT 1 STREAMS mystream >");
  resp = Run("XINFO GROUPS mystream");
  EXPECT_THAT(resp.GetVec()[0].GetVec(),
              ElementsAre("name", "mygroup", "consumers", IntArg(2), "pending", IntArg(1),
                          "last-delivered-id", "3-0", "entries-read", IntArg(3), "lag", IntArg(1)));

  // Trim one unread entry after deleting the cursor again. Only 5-0 remains.
  Run("XDEL mystream 3-0");
  Run("XADD mystream 5-0 job last");
  Run("XTRIM mystream MINID 5-0");
  EXPECT_THAT(Run("XINFO GROUPS mystream").GetVec()[0].GetVec()[11], IntArg(1));
  Run("XREADGROUP GROUP mygroup consumer1 COUNT 1 STREAMS mystream >");
  EXPECT_THAT(Run("XINFO GROUPS mystream").GetVec()[0].GetVec()[11], IntArg(0));
}

TEST_F(StreamFamilyTest, XInfoConsumers) {
  Run({"del", "mystream"});
  Run({"xgroup", "create", "mystream", "mygroup", "$", "MKSTREAM"});

  // no consumer
  auto resp = Run({"xinfo", "consumers", "mystream", "mygroup"});
  EXPECT_THAT(resp, ArrLen(0));

  // invalid key
  resp = Run({"xinfo", "consumers", "non-existent-stream", "mygroup"});
  EXPECT_THAT(resp, ErrArg("no such key"));

  // invalid group
  resp = Run({"xinfo", "consumers", "mystream", "non-existent-group"});
  EXPECT_THAT(resp, ErrArg("NOGROUP"));

  Run({"xgroup", "createconsumer", "mystream", "mygroup", "first-consumer"});
  Run({"xgroup", "createconsumer", "mystream", "mygroup", "second-consumer"});
  resp = Run({"xinfo", "consumers", "mystream", "mygroup"});
  EXPECT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec()[0], ArrLen(8));
  EXPECT_THAT(resp.GetVec()[1], ArrLen(8));
  EXPECT_THAT(resp.GetVec()[0].GetVec()[1], "first-consumer");
  EXPECT_THAT(resp.GetVec()[1].GetVec()[1], "second-consumer");

  Run({"xadd", "mystream", "1-0", "test-field-1", "test-value-1"});
  Run({"xreadgroup", "group", "mygroup", "consumer1", "STREAMS", "mystream", ">"});
  resp = Run({"xinfo", "consumers", "mystream", "mygroup"});
  // pending for first-consumer
  EXPECT_THAT(resp.GetVec()[0].GetVec()[3], IntArg(1));
  // pending for second-consumer
  EXPECT_THAT(resp.GetVec()[1].GetVec()[3], IntArg(0));
}

TEST_F(StreamFamilyTest, XAutoClaim) {
  Run({"xadd", "foo", "1-0", "k1", "v1"});
  Run({"xadd", "foo", "1-1", "k2", "v2"});
  Run({"xadd", "foo", "1-2", "k3", "v3"});
  Run({"xadd", "foo", "1-3", "k4", "v4"});

  // create a group for foo stream
  Run({"xgroup", "create", "foo", "group", "0"});
  // alice consume all the stream entries
  Run({"xreadgroup", "group", "group", "alice", "streams", "foo", ">"});

  // bob claims alice's two pending stream entries
  // testing the mandatory command options.
  auto resp = Run({"xautoclaim", "foo", "group", "bob", "0", "1-2"});
  EXPECT_THAT(
      resp,
      RespArray(ElementsAre(
          "0-0",
          RespArray(ElementsAre(RespArray(ElementsAre("1-2", RespArray(ElementsAre("k3", "v3")))),
                                RespArray(ElementsAre("1-3", RespArray(ElementsAre("k4", "v4")))))),
          RespArray(ElementsAre()))));

  // bob really has these claimed entries
  resp = Run({"xreadgroup", "group", "group", "bob", "streams", "foo", "0"});
  EXPECT_THAT(
      resp, RespElementsAre(RespArray(ElementsAre(
                "foo", RespArray(ElementsAre(
                           RespArray(ElementsAre("1-2", RespArray(ElementsAre("k3", "v3")))),
                           RespArray(ElementsAre("1-3", RespArray(ElementsAre("k4", "v4"))))))))));

  // alice no longer have those entries
  resp = Run({"xreadgroup", "group", "group", "alice", "streams", "foo", "0"});
  EXPECT_THAT(
      resp, RespElementsAre(RespArray(ElementsAre(
                "foo", RespArray(ElementsAre(
                           RespArray(ElementsAre("1-0", RespArray(ElementsAre("k1", "v1")))),
                           RespArray(ElementsAre("1-1", RespArray(ElementsAre("k2", "v2"))))))))));

  // xautoclaim ensures that entries before the min-idle-time are not claimed by bob
  resp = Run({"xautoclaim", "foo", "group", "bob", "3600000", "0-0"});
  EXPECT_THAT(resp,
              RespArray(ElementsAre("0-0", RespArray(ElementsAre()), RespArray(ElementsAre()))));

  Run({"xadd", "foo", "1-4", "k5", "v5"});
  Run({"xreadgroup", "group", "group", "alice", "streams", "foo", ">"});
  // xautoclaim returns only claimed ids when justid is set
  resp = Run({"xautoclaim", "foo", "group", "bob", "0", "0-0", "justid"});
  EXPECT_THAT(
      resp, RespArray(ElementsAre("0-0", RespArray(ElementsAre("1-0", "1-1", "1-2", "1-3", "1-4")),
                                  RespArray(ElementsAre()))));

  Run({"xadd", "foo", "1-5", "k6", "v6"});
  Run({"xadd", "foo", "1-6", "k7", "v7"});
  Run({"xreadgroup", "group", "group", "alice", "streams", "foo", ">"});
  // test count and end_id
  resp = Run({"xautoclaim", "foo", "group", "bob", "0", "1-5", "count", "1", "justid"});
  EXPECT_THAT(
      resp, RespArray(ElementsAre("1-6", RespArray(ElementsAre("1-5")), RespArray(ElementsAre()))));

  resp = Run({"xautoclaim", "foo", "group", "bob", "0", "1-6", "count", "1", "justid"});
  EXPECT_THAT(
      resp, RespArray(ElementsAre("0-0", RespArray(ElementsAre("1-6")), RespArray(ElementsAre()))));

  resp = Run({"xautoclaim", "foo", "group", "bob", "0", "1-10", "count", "1", "justid"});
  EXPECT_THAT(resp,
              RespArray(ElementsAre("0-0", RespArray(ElementsAre()), RespArray(ElementsAre()))));

  // if a message being claimed is deleted, it should be listed separately.
  Run({"xdel", "foo", "1-2", "1-4"});
  resp = Run({"xautoclaim", "foo", "group", "alice", "0", "0-0", "justid"});
  EXPECT_THAT(
      resp, RespArray(ElementsAre("0-0", RespArray(ElementsAre("1-0", "1-1", "1-3", "1-5", "1-6")),
                                  RespArray(ElementsAre("1-2", "1-4")))));
}

TEST_F(StreamFamilyTest, XInfoStream) {
  Run({"del", "mystream"});
  Run({"xgroup", "create", "mystream", "mygroup", "$", "MKSTREAM"});
  Run({"xgroup", "createconsumer", "mystream", "mygroup", "first-consumer"});

  // invalid key
  auto resp = Run({"xinfo", "stream", "non-existent-stream"});
  EXPECT_THAT(resp, ErrArg("no such key"));

  // invalid args
  resp = Run({"xinfo", "stream", "mystream", "extra-arg"});
  EXPECT_THAT(
      resp,
      ErrArg("unknown subcommand or wrong number of arguments for 'STREAM'. Try XINFO HELP."));
  resp = Run({"xinfo", "stream", "mystream", "full", "count"});
  EXPECT_THAT(
      resp,
      ErrArg("unknown subcommand or wrong number of arguments for 'STREAM'. Try XINFO HELP."));
  resp = Run({"xinfo", "stream", "mystream", "full", "count", "a"});
  EXPECT_THAT(resp, ErrArg("value is not an integer or out of range"));

  // no message in stream
  resp = Run({"xinfo", "stream", "mystream"});
  EXPECT_THAT(resp, ArrLen(20));
  EXPECT_THAT(
      resp.GetVec(),
      ElementsAre("length", IntArg(0), "radix-tree-keys", IntArg(0), "radix-tree-nodes", IntArg(1),
                  "last-generated-id", "0-0", "max-deleted-entry-id", "0-0", "entries-added",
                  IntArg(0), "recorded-first-entry-id", "0-0", "groups", IntArg(1), "first-entry",
                  ArgType(RespExpr::NIL), "last-entry", ArgType(RespExpr::NIL)));

  Run({"xadd", "mystream", "1-1", "message", "one"});
  Run({"xadd", "mystream", "2-1", "message", "two"});
  Run({"xadd", "mystream", "3-1", "message", "three"});
  Run({"xadd", "mystream", "4-1", "message", "four"});
  Run({"xadd", "mystream", "5-1", "message", "five"});
  Run({"xadd", "mystream", "6-1", "message", "six"});
  Run({"xadd", "mystream", "7-1", "message", "seven"});
  Run({"xadd", "mystream", "8-1", "message", "eight"});
  Run({"xadd", "mystream", "9-1", "message", "nine"});
  Run({"xadd", "mystream", "10-1", "message", "ten"});
  Run({"xadd", "mystream", "11-1", "message", "eleven"});
  resp = Run({"xinfo", "stream", "mystream"});
  EXPECT_THAT(resp.GetVec(),
              ElementsAre("length", IntArg(11), "radix-tree-keys", IntArg(1), "radix-tree-nodes",
                          IntArg(2), "last-generated-id", "11-1", "max-deleted-entry-id", "0-0",
                          "entries-added", IntArg(11), "recorded-first-entry-id", "1-1", "groups",
                          IntArg(1), "first-entry", ArrLen(2), "last-entry", ArrLen(2)));
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0], "1-1");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[1].GetVec(), ElementsAre("message", "one"));
  EXPECT_THAT(resp.GetVec()[19].GetVec()[0], "11-1");
  EXPECT_THAT(resp.GetVec()[19].GetVec()[1].GetVec(), ElementsAre("message", "eleven"));

  // full - default
  resp = Run({"xinfo", "stream", "mystream", "full"});
  EXPECT_THAT(resp, ArrLen(18));
  EXPECT_THAT(resp.GetVec()[15], ArrLen(10));
  EXPECT_THAT(resp.GetVec()[17], ArrLen(1));
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0], ArrLen(14));
  EXPECT_THAT(resp.GetVec(),
              ElementsAre("length", IntArg(11), "radix-tree-keys", IntArg(1), "radix-tree-nodes",
                          IntArg(2), "last-generated-id", "11-1", "max-deleted-entry-id", "0-0",
                          "entries-added", IntArg(11), "recorded-first-entry-id", "1-1", "entries",
                          ArrLen(10), "groups", ArrLen(1)));
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "mygroup", "last-delivered-id", "0-0", "entries-read", kMatchNil,
                          "lag", IntArg(11), "pel-count", IntArg(0), "pending", ArrLen(0),
                          "consumers", ArrLen(1)));
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec()[13].GetVec()[0].GetVec(),
              ElementsAre("name", "first-consumer", "seen-time", ArgType(RespExpr::INT64),
                          "active-time", IntArg(-1), "pel-count", IntArg(0), "pending", ArrLen(0)));

  // full with count less than number of messages in stream
  resp = Run({"xinfo", "stream", "mystream", "full", "count", "5"});
  EXPECT_THAT(resp.GetVec()[15], ArrLen(5));

  // full with count exceeding number of messages in stream
  resp = Run({"xinfo", "stream", "mystream", "full", "count", "12"});
  EXPECT_THAT(resp.GetVec()[15], ArrLen(11));

  // full - all messages
  resp = Run({"xinfo", "stream", "mystream", "full", "count", "0"});
  EXPECT_THAT(resp.GetVec()[15], ArrLen(11));

  // read message
  Run({"xreadgroup", "group", "mygroup", "first-consumer", "STREAMS", "mystream", ">"});
  resp = Run({"xinfo", "stream", "mystream", "full", "count", "0"});
  EXPECT_THAT(resp.GetVec()[15], ArrLen(11));
  // group
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec()[5], IntArg(11));   // entries-read
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec()[7], IntArg(0));    // lag
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec()[9], IntArg(11));   // pel-count
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec()[11], ArrLen(11));  // pending list
  // consumer
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec()[13].GetVec()[0].GetVec()[7],
              IntArg(11));  // pel-count
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec()[13].GetVec()[0].GetVec()[9],
              ArrLen(11));  // pending list

  // delete message
  Run({"xdel", "mystream", "1-1"});
  resp = Run({"xinfo", "stream", "mystream"});
  EXPECT_THAT(resp.GetVec(),
              ElementsAre("length", IntArg(10), "radix-tree-keys", IntArg(1), "radix-tree-nodes",
                          IntArg(2), "last-generated-id", "11-1", "max-deleted-entry-id", "1-1",
                          "entries-added", IntArg(11), "recorded-first-entry-id", "2-1", "groups",
                          IntArg(1), "first-entry", ArrLen(2), "last-entry", ArrLen(2)));
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0], "2-1");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[1].GetVec(), ElementsAre("message", "two"));
  EXPECT_THAT(resp.GetVec()[19].GetVec()[0], "11-1");
  EXPECT_THAT(resp.GetVec()[19].GetVec()[1].GetVec(), ElementsAre("message", "eleven"));

  resp = Run({"xinfo", "stream", "mystream", "full", "count", "0"});
  EXPECT_THAT(resp.GetVec()[15], ArrLen(10));
  EXPECT_THAT(resp.GetVec(),
              ElementsAre("length", IntArg(10), "radix-tree-keys", IntArg(1), "radix-tree-nodes",
                          IntArg(2), "last-generated-id", "11-1", "max-deleted-entry-id", "1-1",
                          "entries-added", IntArg(11), "recorded-first-entry-id", "2-1", "entries",
                          ArrLen(10), "groups", ArrLen(1)));
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "mygroup", "last-delivered-id", "11-1", "entries-read",
                          IntArg(11), "lag", IntArg(0), "pel-count", IntArg(11), "pending",
                          ArrLen(11), "consumers", ArrLen(1)));
  EXPECT_THAT(
      resp.GetVec()[17].GetVec()[0].GetVec()[13].GetVec()[0].GetVec(),
      ElementsAre("name", "first-consumer", "seen-time", ArgType(RespExpr::INT64), "active-time",
                  ArgType(RespExpr::INT64), "pel-count", IntArg(11), "pending", ArrLen(11)));
}

TEST_F(StreamFamilyTest, AutoClaimPelItemsFromAnotherConsumer) {
  auto resp = Run({"xadd", "mystream", "*", "a", "1"});
  string id1 = resp.GetString();
  resp = Run({"xadd", "mystream", "*", "b", "2"});
  string id2 = resp.GetString();
  resp = Run({"xadd", "mystream", "*", "c", "3"});
  string id3 = resp.GetString();
  resp = Run({"xadd", "mystream", "*", "d", "4"});
  string id4 = resp.GetString();

  Run({"XGROUP", "CREATE", "mystream", "mygroup", "0"});

  // Consumer 1 reads item 1 from the stream without acknowledgements.
  // Consumer 2 then claims pending item 1 from the PEL of consumer 1
  resp = Run(
      {"XREADGROUP", "GROUP", "mygroup", "consumer1", "COUNT", "1", "STREAMS", "mystream", ">"});

  auto match_a1 = RespElementsAre("a", "1");
  ASSERT_THAT(resp, RespElementsAre(RespElementsAre(
                        "mystream", RespElementsAre(RespElementsAre(id1, match_a1)))));

  AdvanceTime(200);  // Advance time to greater time than the idle time in the autoclaim (10)
  resp = Run({"XAUTOCLAIM", "mystream", "mygroup", "consumer2", "10", "-", "COUNT", "1"});

  EXPECT_THAT(resp, RespElementsAre("0-0", ArrLen(1), ArrLen(0)));
  EXPECT_THAT(resp.GetVec()[1], RespElementsAre(RespElementsAre(id1, match_a1)));

  Run({"XREADGROUP", "GROUP", "mygroup", "consumer1", "COUNT", "3", "STREAMS", "mystream", ">"});
  AdvanceTime(200);

  // Delete item 2 from the stream.Now consumer 1 has PEL that contains
  // only item 3. Try to use consumer 2 to claim the deleted item 2
  // from the PEL of consumer 1, this should return nil
  resp = Run({"XDEL", "mystream", id2});
  ASSERT_THAT(resp, IntArg(1));

  // id1 and id3 are self - claimed here but not id2('count' was set to 3)
  // we make sure id2 is indeed skipped(the cursor points to id4)
  resp = Run({"XAUTOCLAIM", "mystream", "mygroup", "consumer2", "10", "-", "COUNT", "3"});
  auto match_id1_a1 = RespElementsAre(id1, match_a1);
  auto match_id3_c3 = RespElementsAre(id3, RespElementsAre("c", "3"));
  ASSERT_THAT(resp, RespElementsAre(id4, RespElementsAre(match_id1_a1, match_id3_c3),
                                    RespElementsAre(id2)));
  // Delete item 3 from the stream.Now consumer 1 has PEL that is empty.
  // Try to use consumer 2 to claim the deleted item 3 from the PEL
  // of consumer 1, this should return nil
  AdvanceTime(200);

  ASSERT_THAT(Run({"XDEL", "mystream", id4}), IntArg(1));

  // id1 and id3 are self - claimed here but not id2 and id4('count' is default 100)
  // we also test the JUSTID modifier here.note that, when using JUSTID,
  // deleted entries are returned in reply(consistent with XCLAIM).
  resp = Run({"XAUTOCLAIM", "mystream", "mygroup", "consumer2", "10", "-", "JUSTID"});
  ASSERT_THAT(resp, RespElementsAre("0-0", RespElementsAre(id1, id3), RespElementsAre(id4)));
}

TEST_F(StreamFamilyTest, AutoClaimDelCount) {
  Run({"xadd", "x", "1-0", "f", "v"});
  Run({"xadd", "x", "2-0", "f", "v"});
  Run({"xadd", "x", "3-0", "f", "v"});
  Run({"XGROUP", "CREATE", "x", "grp", "0"});
  auto resp = Run({"XREADGROUP", "GROUP", "grp", "Alice", "STREAMS", "x", ">"});

  auto m1 = RespElementsAre("1-0", _);
  auto m2 = RespElementsAre("2-0", _);
  auto m3 = RespElementsAre("3-0", _);
  EXPECT_THAT(resp, RespElementsAre(RespElementsAre("x", RespElementsAre(m1, m2, m3))));

  EXPECT_THAT(Run({"XDEL", "x", "1-0"}), IntArg(1));
  EXPECT_THAT(Run({"XDEL", "x", "2-0"}), IntArg(1));

  resp = Run({"XAUTOCLAIM", "x", "grp", "Bob", "0", "0-0", "COUNT", "1"});
  EXPECT_THAT(resp, RespElementsAre("2-0", ArrLen(0), RespElementsAre("1-0")));

  resp = Run({"XAUTOCLAIM", "x", "grp", "Bob", "0", "2-0", "COUNT", "1"});
  EXPECT_THAT(resp, RespElementsAre("3-0", ArrLen(0), RespElementsAre("2-0")));

  resp = Run({"XAUTOCLAIM", "x", "grp", "Bob", "0", "3-0", "COUNT", "1"});
  EXPECT_THAT(resp, RespElementsAre(
                        "0-0", RespElementsAre(RespElementsAre("3-0", RespElementsAre("f", "v"))),
                        ArrLen(0)));
  resp = Run({"xpending", "x", "grp", "-", "+", "10", "Alice"});
  EXPECT_THAT(resp, ArrLen(0));

  resp = Run({"XAUTOCLAIM", "x", "grp", "Bob", "0", "3-0", "COUNT", "704505322"});
  EXPECT_THAT(resp, ErrArg("COUNT"));
}

TEST_F(StreamFamilyTest, XAddMaxSeq) {
  Run({"XADD", "x", "1-18446744073709551615", "f1", "v1"});
  auto resp = Run({"XADD", "x", "1-*", "f2", "v2"});
  EXPECT_THAT(resp, ErrArg("The ID specified in XADD is equal or smaller"));
}

TEST_F(StreamFamilyTest, XRangeIdRoundTrip) {
  // Regression: a stream id whose text form exceeds 32 bytes (kMaxInlineSize) was garbled when
  // read back — it was enqueued into the reply by reference past a temporary's lifetime (UAF).
  // Covers both id-reply paths: <= 32 bytes (inlined) and > 32 bytes (copied into the batch).
  const char kShortId[] = "5-5";                                // <= 32: inlined
  const char kLongId[] = "2577343934890-18446744073709551615";  // 34 bytes > 32: copied
  Run({"XADD", "x", kShortId, "f", "v"});
  Run({"XADD", "x", kLongId, "f", "v"});
  auto resp = Run({"XRANGE", "x", "-", "+"});
  EXPECT_THAT(resp, RespElementsAre(RespElementsAre(kShortId, RespElementsAre("f", "v")),
                                    RespElementsAre(kLongId, RespElementsAre("f", "v"))));
}

TEST_F(StreamFamilyTest, XsetIdSmallerMaxDeleted) {
  Run({"XADD", "x", "1-1", "a", "1"});
  Run({"XADD", "x", "1-2", "b", "2"});
  Run({"XADD", "x", "1-3", "c", "3"});
  Run({"XDEL", "x", "1-2"});
  Run({"XDEL", "x", "1-3"});
  auto resp = Run({"XINFO", "stream", "x"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  auto vec = resp.GetVec();
  string max_del_id;
  for (unsigned i = 0; i < vec.size(); i += 2) {
    if (vec[i] == "max-deleted-entry-id") {
      max_del_id = vec[i + 1].GetString();
      break;
    }
  }
  EXPECT_EQ(max_del_id, "1-3");

  resp = Run({"XSETID", "x", "1-2"});
  ASSERT_THAT(resp, ErrArg("smaller"));
}

TEST_F(StreamFamilyTest, SeenActiveTime) {
  TEST_current_time_ms = 1000;

  Run({"XGROUP", "CREATE", "mystream", "mygroup", "$", "MKSTREAM"});
  Run({"XREADGROUP", "GROUP", "mygroup", "Alice", "COUNT", "1", "STREAMS", "mystream", ">"});
  AdvanceTime(100);
  auto resp = Run({"xinfo", "consumers", "mystream", "mygroup"});
  EXPECT_THAT(resp, RespElementsAre(RespElementsAre("name", "Alice", "pending", IntArg(0), "idle",
                                                    IntArg(100), "inactive", IntArg(-1))));

  Run({"XADD", "mystream", "*", "f", "v"});
  Run({"XREADGROUP", "GROUP", "mygroup", "Alice", "COUNT", "1", "STREAMS", "mystream", ">"});
  AdvanceTime(50);

  resp = Run({"xinfo", "consumers", "mystream", "mygroup"});
  EXPECT_THAT(resp, RespElementsAre(RespElementsAre("name", "Alice", "pending", IntArg(1), "idle",
                                                    IntArg(50), "inactive", IntArg(50))));
  AdvanceTime(100);
  resp = Run({"XREADGROUP", "GROUP", "mygroup", "Alice", "COUNT", "1", "STREAMS", "mystream", ">"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL_ARRAY));

  resp = Run({"xinfo", "consumers", "mystream", "mygroup"});

  // Idle is 0 because XREADGROUP just run, but inactive continues clocking because nothing was
  // read.
  EXPECT_THAT(resp, RespElementsAre(RespElementsAre("name", "Alice", "pending", IntArg(1), "idle",
                                                    IntArg(0), "inactive", IntArg(150))));

  // Serialize/deserialize.
  resp = Run({"XINFO", "STREAM", "mystream", "FULL"});
  auto groups = resp.GetVec()[17];
  auto consumers = groups.GetVec()[0].GetVec()[13].GetVec()[0];
  EXPECT_THAT(consumers, RespElementsAre("name", "Alice", "seen-time", IntArg(1250), "active-time",
                                         IntArg(1100), "pel-count", IntArg(1), "pending", _));

  resp = Run({"DUMP", "mystream"});
  Run({"del", "mystream"});
  resp = Run({"RESTORE", "mystream", "0", resp.GetString()});
  EXPECT_EQ(resp, "OK");
  resp = Run({"XINFO", "STREAM", "mystream", "FULL"});
  groups = resp.GetVec()[17];
  consumers = groups.GetVec()[0].GetVec()[13].GetVec()[0];
  EXPECT_THAT(consumers, RespElementsAre("name", "Alice", "seen-time", IntArg(1250), "active-time",
                                         IntArg(1100), "pel-count", IntArg(1), "pending", _));
}

TEST_F(StreamFamilyTest, XClaimWithNonExistentGroup) {
  Run({"xadd", "mystream", "1-0", "field1", "value1"});
  Run({"xadd", "mystream", "1-1", "field2", "value2"});

  auto resp = Run({"xclaim", "mystream", "nonexistent-group", "consumer1", "0", "1-0"});

  EXPECT_THAT(resp, ArrLen(0));

  resp = Run({"xclaim", "mystream", "nonexistent-group", "consumer1", "0", "1-0", "1-1"});
  EXPECT_THAT(resp, ArrLen(0));

  resp = Run({"xclaim", "mystream", "nonexistent-group", "consumer1", "0", "1-0", "justid"});
  EXPECT_THAT(resp, ArrLen(0));
}

TEST_F(StreamFamilyTest, XDelNonExistentId) {
  string key = R"(k1 "v1" k2 "v2 with spaces" "k3 with spaces" "v3")";
  Run({"XADD", key, "0", "set1", "member1"});

  // Try to delete a non-existent ID - should not crash (issue #5202)
  auto resp = Run({"XDEL", key, "46-867"});
  EXPECT_THAT(resp, IntArg(0));  // Nothing deleted
}

// Test consumer group lag when tombstone created after last_id
TEST_F(StreamFamilyTest, ConsumerGroupLagWithTombstoneAfterLastId) {
  Run("DEL x");
  Run("XADD x 1-0 data a");
  Run("XADD x 2-0 data b");
  Run("XADD x 3-0 data c");
  Run("XADD x 4-0 data d");
  Run("XADD x 5-0 data e");
  Run("XADD x 6-0 data f");
  Run("XDEL x 3-0");
  Run("XGROUP CREATE x g1 0");

  // Read all messages (5 actual entries since 3-0 was deleted, but entries_added is 6)
  Run("XREADGROUP GROUP g1 c11 COUNT 10 STREAMS x >");
  auto resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "6-0", "entries-read", IntArg(6),
                          "lag", IntArg(0), "pel-count", _, "pending", _, "consumers", _));

  // Add more messages
  Run("XADD x 7-0 data g");
  Run("XADD x 8-0 data h");
  Run("XADD x 9-0 data i");
  Run("XADD x 10-0 data j");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "6-0", "entries-read", IntArg(6),
                          "lag", IntArg(4), "pel-count", _, "pending", _, "consumers", _));

  // Read 3 more messages (COUNT 3 will read 7-0, 8-0, 9-0)
  Run("XREADGROUP GROUP g1 c11 COUNT 3 STREAMS x >");
  Run("XDEL x 9-0");

  // Deleting the last delivered entry leaves every later entry in place, so the lag stays exact:
  // 10-0 is the one entry not delivered yet (#8830)
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "9-0", "entries-read", IntArg(9),
                          "lag", IntArg(1), "pel-count", _, "pending", _, "consumers", _));

  // Read one more message to catch up
  Run("XREADGROUP GROUP g1 c12 COUNT 1 STREAMS x >");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "10-0", "entries-read", IntArg(10),
                          "lag", IntArg(0), "pel-count", _, "pending", _, "consumers", _));

  // A tombstone after the consumer group last_id means the lag can't be calculated
  Run("XADD x 11-0 data k");
  Run("XADD x 12-0 data l");
  Run("XDEL x 12-0");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "10-0", "entries-read", IntArg(10),
                          "lag", kMatchNil, "pel-count", _, "pending", _, "consumers", _));
}

// Test consumer group lag with XTRIM
TEST_F(StreamFamilyTest, ConsumerGroupLagWithXTrim) {
  Run("DEL x");
  Run("XADD x 1-0 data a");
  Run("XADD x 2-0 data b");
  Run("XADD x 3-0 data c");
  Run("XADD x 4-0 data d");
  Run("XADD x 5-0 data e");
  Run("XDEL x 3-0");
  Run("XGROUP CREATE x g1 0");
  Run("XGROUP CREATE x g2 0");

  auto resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "0-0", "entries-read", kMatchNil,
                          "lag", kMatchNil, "pel-count", _, "pending", _, "consumers", _));

  // Read messages one by one
  Run("XREADGROUP GROUP g1 c11 COUNT 1 STREAMS x >");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "1-0", "entries-read", kMatchNil,
                          "lag", kMatchNil, "pel-count", _, "pending", _, "consumers", _));

  Run("XREADGROUP GROUP g1 c11 COUNT 1 STREAMS x >");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "2-0", "entries-read", kMatchNil,
                          "lag", kMatchNil, "pel-count", _, "pending", _, "consumers", _));

  Run("XREADGROUP GROUP g1 c11 COUNT 1 STREAMS x >");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "4-0", "entries-read", kMatchNil,
                          "lag", kMatchNil, "pel-count", _, "pending", _, "consumers", _));

  Run("XREADGROUP GROUP g1 c11 COUNT 1 STREAMS x >");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "5-0", "entries-read", IntArg(5),
                          "lag", IntArg(0), "pel-count", _, "pending", _, "consumers", _));

  // Add more messages
  Run("XADD x 6-0 data f");
  Run("XADD x 7-0 data g");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "5-0", "entries-read", IntArg(5),
                          "lag", IntArg(2), "pel-count", _, "pending", _, "consumers", _));

  // XTRIM
  Run("XTRIM x MINID = 7-0");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "5-0", "entries-read", IntArg(5),
                          "lag", IntArg(1), "pel-count", _, "pending", _, "consumers", _));
  EXPECT_THAT(resp.GetVec()[17].GetVec()[1].GetVec(),
              ElementsAre("name", "g2", "last-delivered-id", "0-0", "entries-read", kMatchNil,
                          "lag", IntArg(1), "pel-count", _, "pending", _, "consumers", _));

  // Read all remaining with g1
  Run("XREADGROUP GROUP g1 c11 STREAMS x >");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "7-0", "entries-read", IntArg(7),
                          "lag", IntArg(0), "pel-count", _, "pending", _, "consumers", _));

  // Removing every entry, including an unread one, leaves nothing to read
  Run("XADD x 8-0 data h");
  Run("XDEL x 7-0 8-0");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "7-0", "entries-read", IntArg(7),
                          "lag", IntArg(0), "pel-count", _, "pending", _, "consumers", _));
}

// Test consumer group lag with XADD trimming
TEST_F(StreamFamilyTest, ConsumerGroupLagWithXAddTrimming) {
  Run("DEL x");
  Run("XADD x 1-0 data a");
  Run("XADD x 2-0 data b");
  Run("XADD x 3-0 data c");
  Run("XADD x 4-0 data d");
  Run("XADD x 5-0 data e");
  Run("XDEL x 3-0");
  Run("XGROUP CREATE x g1 0");
  Run("XGROUP CREATE x g2 0");

  auto resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "0-0", "entries-read", kMatchNil,
                          "lag", kMatchNil, "pel-count", _, "pending", _, "consumers", _));

  // Read messages one by one
  Run("XREADGROUP GROUP g1 c11 COUNT 1 STREAMS x >");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "1-0", "entries-read", kMatchNil,
                          "lag", kMatchNil, "pel-count", _, "pending", _, "consumers", _));

  Run("XREADGROUP GROUP g1 c11 COUNT 1 STREAMS x >");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "2-0", "entries-read", kMatchNil,
                          "lag", kMatchNil, "pel-count", _, "pending", _, "consumers", _));

  Run("XREADGROUP GROUP g1 c11 COUNT 1 STREAMS x >");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "4-0", "entries-read", kMatchNil,
                          "lag", kMatchNil, "pel-count", _, "pending", _, "consumers", _));

  Run("XREADGROUP GROUP g1 c11 COUNT 1 STREAMS x >");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "5-0", "entries-read", IntArg(5),
                          "lag", IntArg(0), "pel-count", _, "pending", _, "consumers", _));

  // Add more messages
  Run("XADD x 6-0 data f");
  Run("XADD x 7-0 data g");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "5-0", "entries-read", IntArg(5),
                          "lag", IntArg(2), "pel-count", _, "pending", _, "consumers", _));

  // XADD with MINID trimming
  Run("XADD x MINID = 7-0 8-0 data h");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "5-0", "entries-read", IntArg(5),
                          "lag", IntArg(2), "pel-count", _, "pending", _, "consumers", _));
  EXPECT_THAT(resp.GetVec()[17].GetVec()[1].GetVec(),
              ElementsAre("name", "g2", "last-delivered-id", "0-0", "entries-read", kMatchNil,
                          "lag", IntArg(2), "pel-count", _, "pending", _, "consumers", _));

  // Read all remaining with g1
  Run("XREADGROUP GROUP g1 c11 STREAMS x >");
  resp = Run("XINFO STREAM x FULL");
  EXPECT_THAT(resp.GetVec()[17].GetVec()[0].GetVec(),
              ElementsAre("name", "g1", "last-delivered-id", "8-0", "entries-read", IntArg(8),
                          "lag", IntArg(0), "pel-count", _, "pending", _, "consumers", _));
}

TEST_F(StreamFamilyTest, XTrimCrashWithMallocUsedZero) {
  auto resp = Run("xadd mystream 0-0 field1 value1");
  EXPECT_THAT(
      resp, ErrArg("The ID specified in XADD is equal or smaller than the target stream top item"));

  // Without the fix we would have crashed here with check failed MallocUsed() != 0
  Run("XTRIM mystream MAXLEN 0");
}

TEST_F(StreamFamilyTest, XReadGroupMultipleStreams) {
  Run("XGROUP CREATE mystream1 mygroup $ MKSTREAM");
  Run("XGROUP CREATE mystream mygroup $ MKSTREAM");

  Run("XADD mystream 2000-0 field1 value1");
  Run("XADD mystream 2000-1 field1 value1");
  Run("XADD mystream 2000-2 field1 value1");

  Run("XADD mystream1 2000-0 field1 value1");
  Run("XADD mystream1 2000-1 field1 value1");
  Run("XADD mystream1 2000-2 field1 value1");

  auto resp = Run("XREADGROUP GROUP mygroup myconsumer STREAMS mystream mystream1 > 2000-0");

  EXPECT_THAT(resp, RespArray(ElementsAre(ArrLen(2), ArrLen(2))));

  const auto& vec = resp.GetVec();

  auto first_stream = vec[0];
  EXPECT_THAT(first_stream, RespArray(ElementsAre("mystream", ArrLen(3))));
  auto entries = first_stream.GetVec()[1].GetVec();
  EXPECT_THAT(entries[0], RespArray(ElementsAre("2000-0", RespElementsAre("field1", "value1"))));
  EXPECT_THAT(entries[1], RespArray(ElementsAre("2000-1", RespElementsAre("field1", "value1"))));
  EXPECT_THAT(entries[2], RespArray(ElementsAre("2000-2", RespElementsAre("field1", "value1"))));

  auto second_stream = vec[1];
  EXPECT_THAT(second_stream, RespArray(ElementsAre("mystream1", ArrLen(0))));
}

TEST_F(StreamFamilyTest, XGroupSetIdEntriesRead) {
  Run("XGROUP CREATE mystream mygroup $ MKSTREAM");
  Run("XADD mystream 2000-0 key val");
  Run("XGROUP SETID mystream mygroup 2000-0 ENTRIESREAD 100");

  auto resp = Run("XINFO GROUPS mystream");
  EXPECT_THAT(
      resp.GetVec()[0].GetVec(),
      ElementsAre("name", "mygroup", "consumers", IntArg(0), "pending", IntArg(0),
                  "last-delivered-id", "2000-0", "entries-read", IntArg(100), "lag", IntArg(-99)));

  Run("XGROUP SETID mystream mygroup 2000-0 ENTRIESREAD -1");
  resp = Run("XINFO GROUPS mystream");
  EXPECT_THAT(
      resp.GetVec()[0].GetVec(),
      ElementsAre("name", "mygroup", "consumers", IntArg(0), "pending", IntArg(0),
                  "last-delivered-id", "2000-0", "entries-read", kMatchNil, "lag", IntArg(0)));

  // Without ENTRIESREAD the old counter is dropped, as in Redis, so catching up reports no lag
  Run("XGROUP SETID mystream mygroup 0 ENTRIESREAD 0");
  Run("XGROUP SETID mystream mygroup $");
  Run("XADD mystream 3000-0 key val");
  Run("XREADGROUP GROUP mygroup c1 COUNT 1 STREAMS mystream >");
  resp = Run("XINFO GROUPS mystream");
  EXPECT_THAT(
      resp.GetVec()[0].GetVec(),
      ElementsAre("name", "mygroup", "consumers", IntArg(1), "pending", IntArg(1),
                  "last-delivered-id", "3000-0", "entries-read", IntArg(2), "lag", IntArg(0)));
}

TEST_F(StreamFamilyTest, XGroupSetIdRejectsBadEntriesRead) {
  Run("XGROUP CREATE mystream mygroup $ MKSTREAM");
  Run("XADD mystream 2000-0 key val");

  EXPECT_THAT(Run({"XGROUP", "SETID", "mystream", "mygroup", "0", "ENTRIESREAD", "abc"}),
              ErrArg("syntax error"));
  EXPECT_THAT(Run({"XGROUP", "SETID", "mystream", "mygroup", "0", "ENTRIESREAD", "[1,2,3]"}),
              ErrArg("syntax error"));
  EXPECT_THAT(Run({"XGROUP", "SETID", "mystream", "mygroup", "0", "ENTRIESREAD", "-5"}),
              ErrArg("syntax error"));
  EXPECT_THAT(Run({"XGROUP", "SETID", "mystream", "mygroup", "0", "ENTRIESREAD"}),
              ErrArg("syntax error"));

  EXPECT_EQ(Run({"XGROUP", "SETID", "mystream", "mygroup", "2000-0", "ENTRIESREAD", "3"}), "OK");
  auto resp = Run("XINFO GROUPS mystream");
  EXPECT_THAT(
      resp.GetVec()[0].GetVec(),
      ElementsAre("name", "mygroup", "consumers", IntArg(0), "pending", IntArg(0),
                  "last-delivered-id", "2000-0", "entries-read", IntArg(3), "lag", IntArg(-2)));
}

TEST_F(StreamFamilyTest, XInfoConsumersArityCrash) {
  Run("XGROUP CREATE mystream mygroup $ MKSTREAM");
  auto resp = Run("XINFO CONSUMERS mystream");
  EXPECT_THAT(resp, ErrArg("syntax error"));
}

TEST_F(StreamFamilyTest, GroupCreateInvalidIdMemoryTracking) {
  auto resp = Run({"xgroup", "create", "mystream", "mygroup", "notanumber", "MKSTREAM"});
  EXPECT_THAT(resp, ErrArg("Invalid stream ID"));

  // Verify the stream was not created (no orphan stream after the error)
  resp = Run({"exists", "mystream"});
  EXPECT_THAT(resp, IntArg(0));
}

TEST_F(StreamFamilyTest, XAddOnOrphanedStreamMemoryTracking) {
  auto resp = Run({"xgroup", "create", "mystream", "mygroup", "invalid_id", "MKSTREAM"});
  EXPECT_THAT(resp, ErrArg("Invalid stream ID"));

  resp = Run({"xadd", "mystream", "0-0", "field", "value"});
  EXPECT_THAT(resp, ErrArg("equal or smaller"));

  resp = Run({"exists", "mystream"});
  EXPECT_THAT(resp, IntArg(0));
}

TEST_F(StreamFamilyTest, XAutoClaimEmptyConsumer) {
  Run({"xadd", "stream4", "*", "field", "val1"});
  Run({"xgroup", "create", "stream4", "group2", "0"});
  auto resp = Run({"xautoclaim", "stream4", "group2", "", "0", "0-0"});
  EXPECT_THAT(resp, AnyOf(ErrArg(""), ArgType(RespExpr::ARRAY)));
}

}  // namespace dfly
