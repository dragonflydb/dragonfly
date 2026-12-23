// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/set_family.h"

#include "base/flags.h"
#include "base/gtest.h"
#include "base/logging.h"
#include "core/oah_set.h"
#include "facade/facade_test.h"
#include "server/family_utils.h"
#include "server/test_utils.h"

extern "C" {
#include "redis/intset.h"
#include "redis/zmalloc.h"
}

ABSL_DECLARE_FLAG(std::string, shard_round_robin_prefix);

using namespace testing;
using namespace std;
using namespace util;
using namespace boost;

namespace dfly {

class SetFamilyTest : public BaseFamilyTest {
 protected:
};

MATCHER_P(ConsistsOfMatcher, elements, "") {
  auto vec = arg.GetVec();
  for (const auto& x : vec) {
    if (elements.find(x.GetString()) == elements.end()) {
      return false;
    }
  }
  return true;
}

auto ConsistsOf(std::initializer_list<std::string> elements) {
  return ConsistsOfMatcher(std::unordered_set<std::string>{elements});
}

TEST_F(SetFamilyTest, SAdd) {
  auto resp = Run({"sadd", "x", "1", "2", "3"});
  EXPECT_THAT(resp, IntArg(3));
  resp = Run({"sadd", "x", "2", "3"});
  EXPECT_THAT(resp, IntArg(0));
  Run({"set", "a", "foo"});
  resp = Run({"sadd", "a", "b"});
  EXPECT_THAT(resp, ErrArg("WRONGTYPE "));
  resp = Run({"type", "x"});
  EXPECT_EQ(resp, "set");
}

TEST_F(SetFamilyTest, IntConv) {
  auto resp = Run({"sadd", "x", "134"});
  EXPECT_THAT(resp, IntArg(1));
  resp = Run({"sadd", "x", "abc"});
  EXPECT_THAT(resp, IntArg(1));
  resp = Run({"sadd", "x", "134"});
  EXPECT_THAT(resp, IntArg(0));
}

TEST_F(SetFamilyTest, SAddIntSetConversion) {
  for (std::string_view members : {"2 x", "x 2", "1 2 2 x 2 x 1"}) {
    SCOPED_TRACE(members);
    ASSERT_THAT(Run({"sadd", "key", "1"}), IntArg(1));
    EXPECT_THAT(Run(absl::StrCat("sadd key ", members)), IntArg(2));
    EXPECT_THAT(Run({"scard", "key"}), IntArg(3));
    EXPECT_THAT(Run({"smembers", "key"}).GetVec(), UnorderedElementsAre("1", "2", "x"));
    EXPECT_THAT(Run(absl::StrCat("sadd key ", members)), IntArg(0));
    ASSERT_THAT(Run({"del", "key"}), IntArg(1));
  }
}

TEST_F(SetFamilyTest, SAddIntSetSizeLimit) {
  const uint32_t count = SetFamily::MaxIntsetEntries() + 2;
  vector<string> args = {"sadd", "key"};
  for (uint32_t i = 0; i < count; ++i) {
    args.push_back(absl::StrCat(i));
  }

  EXPECT_THAT(Run(args), IntArg(count));
  EXPECT_THAT(Run({"scard", "key"}), IntArg(count));
  EXPECT_THAT(Run(args), IntArg(0));
}

TEST_F(SetFamilyTest, SUnionStore) {
  auto resp = Run({"sadd", "b", "1", "2", "3"});
  Run({"sadd", "c", "10", "11"});
  Run({"set", "a", "foo"});
  resp = Run({"sunionstore", "a", "b", "c"});

  EXPECT_THAT(resp, IntArg(5));
  resp = Run({"type", "a"});
  ASSERT_EQ(resp, "set");

  resp = Run({"smembers", "a"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp.GetVec(), UnorderedElementsAre("11", "10", "1", "2", "3"));
}

// Check that SUNIONSTORE overwrites a value including resetting its expiration
TEST_F(SetFamilyTest, SUnionStoreExpiration) {
  Run({"sadd", "s1", "a", "b"});
  Run({"sadd", "s2", "c", "d"});

  Run({"set", "target", "some-value"});
  EXPECT_THAT(Run({"expire", "target", "1010"}), IntArg(1));
  EXPECT_THAT(Run({"ttl", "target"}), IntArg(1010));

  EXPECT_THAT(Run({"sunionstore", "target", "s1", "s2"}), IntArg(4));
  EXPECT_THAT(Run({"scard", "target"}), IntArg(4));
  EXPECT_THAT(Run({"ttl", "target"}), IntArg(-1));
}

TEST_F(SetFamilyTest, SDiff) {
  auto resp = Run({"sadd", "b", "1", "2", "3"});
  Run({"sadd", "c", "10", "11"});
  Run({"set", "a", "foo"});

  resp = Run({"sdiff", "b", "c"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp.GetVec(), UnorderedElementsAre("1", "2", "3"));

  resp = Run({"sdiffstore", "a", "b", "c"});
  EXPECT_THAT(resp, IntArg(3));

  Run({"set", "str", "foo"});
  EXPECT_THAT(Run({"sdiff", "b", "str"}), ErrArg("WRONGTYPE "));

  Run({"sadd", "bar", "x", "a", "b", "c"});
  Run({"sadd", "foo", "c"});
  Run({"sadd", "car", "a", "d"});
  EXPECT_EQ(2, CheckedInt({"SDIFFSTORE", "tar", "bar", "foo", "car"}));
}

TEST_F(SetFamilyTest, SInter) {
  auto resp = Run({"sadd", "a", "1", "2", "3", "4"});
  Run({"sadd", "b", "3", "5", "6", "2"});
  resp = Run({"sinterstore", "d", "a", "b"});
  EXPECT_THAT(resp, IntArg(2));
  resp = Run({"smembers", "d"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp.GetVec(), UnorderedElementsAre("3", "2"));

  constexpr char kSameShardKey[] = "y";

  Run({"set", kSameShardKey, ""});
  resp = Run({"sinter", "x", kSameShardKey});
  ASSERT_EQ(1, GetDebugInfo("IO0").shards_count);
  EXPECT_THAT(resp, ErrArg("WRONGTYPE Operation against a key"));
  resp = Run({"sinterstore", "none1", "none2"});
  EXPECT_THAT(resp, IntArg(0));

  EXPECT_THAT(Run({"sinter"}), ErrArg("wrong number of arguments"));
}

TEST_F(SetFamilyTest, SInterCard) {
  Run({"sadd", "s1", "2", "b", "1", "a"});
  Run({"sadd", "s2", "3", "c", "2", "b"});
  Run({"sadd", "s3", "2", "b", "3", "c"});

  EXPECT_EQ(2, CheckedInt({"sintercard", "2", "s1", "s2"}));
  EXPECT_EQ(0, CheckedInt({"sintercard", "2", "s1", "s4"}));
  EXPECT_EQ(2, CheckedInt({"sintercard", "2", "s2", "s3", "LIMIT", "2"}));
  EXPECT_EQ(4, CheckedInt({"sintercard", "1", "s1"}));

  auto resp = Run({"sintercard", "a", "s1", "s2"});
  // redis does not throw this message, but SimpleAtoi does
  EXPECT_THAT(resp, ErrArg("value is not an integer or out of range"));
  resp = Run({"sintercard", "2", "s1", "s2", "LIMIT"});
  EXPECT_THAT(resp, ErrArg("syntax error"));
  resp = Run({"sintercard", "2", "s1", "s2", "LIMIT", "a"});
  EXPECT_THAT(resp, ErrArg("limit can't be negative"));
  resp = Run({"sintercard", "2", "s1", "s2", "LIMIT", "-1"});
  EXPECT_THAT(resp, ErrArg("limit can't be negative"));
  resp = Run({"sintercard", "2", "s1"});
  EXPECT_THAT(resp, ErrArg("syntax error"));
  resp = Run({"sintercard", "0", "LIMIT", "0"});
  EXPECT_THAT(resp, ErrArg("at least 1 input key is needed"));
  resp = Run({"sintercard", "-1", "s1"});
  EXPECT_THAT(resp, ErrArg("value is not an integer or out of range"));
}

TEST_F(SetFamilyTest, SMove) {
  auto resp = Run({"sadd", "a", "1", "2", "3", "4"});
  Run({"sadd", "b", "3", "5", "6", "2"});
  resp = Run({"smove", "a", "b", "1"});
  EXPECT_THAT(resp, IntArg(1));

  Run({"sadd", "x", "a", "b", "c"});
  Run({"sadd", "y", "c"});
  EXPECT_THAT(Run({"smove", "x", "y", "c"}), IntArg(1));

  Run({"set", "string", "value"});
  EXPECT_THAT(Run({"smove", "missing", "string", "member"}), IntArg(0));
  EXPECT_THAT(Run({"smove", "x", "string", "absent-member"}), ErrArg("WRONGTYPE"));
  EXPECT_THAT(Run({"pexpire", "x", "1"}), IntArg(1));
  AdvanceTime(2);
  EXPECT_THAT(Run({"smove", "x", "string", "a"}), IntArg(0));
  EXPECT_THAT(Run({"get", "string"}), "value");
}

TEST_F(SetFamilyTest, SPop) {
  auto resp = Run({"sadd", "x", "1", "2", "3"});
  resp = Run({"spop", "x", "3"});
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  EXPECT_THAT(resp.GetVec(), UnorderedElementsAre("1", "2", "3"));
  resp = Run({"type", "x"});
  EXPECT_EQ(resp, "none");

  Run({"sadd", "x", "1", "2", "3"});
  resp = Run({"spop", "x", "2"});

  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec(), IsSubsetOf({"1", "2", "3"}));

  resp = Run({"scard", "x"});
  EXPECT_THAT(resp, IntArg(1));

  Run({"sadd", "y", "a", "b", "c"});
  resp = Run({"spop", "y", "1"});
  EXPECT_THAT(resp, RespElementsAre(testing::AnyOf("a", "b", "c")));

  resp = Run({"smembers", "y"});
  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec(), IsSubsetOf({"a", "b", "c"}));

  // Test POP on large set with small pop count
  vector<string> xlarge{"sadd", "xlarge"};
  for (size_t i = 0; i < 100; i++)
    xlarge.push_back(to_string(i));
  Run(absl::MakeSpan(xlarge));

  resp = Run({"spop", "xlarge", "2"});
  {
    auto elems = resp.GetVec();
    EXPECT_NE(elems[0].GetString(), elems[1].GetString());
  }

  resp = Run({"scard", "xlarge"});
  EXPECT_THAT(resp, IntArg(98));

  // SPOP accepts only `key` or `key count`; trailing args must be rejected, not silently ignored.
  EXPECT_THAT(Run({"spop", "xlarge", "2", "3"}), ErrArg("syntax error"));
}

TEST_F(SetFamilyTest, SRandMemberRestoredEmptySet) {
  // A zero-member set payload is rejected at RESTORE; SRANDMEMBER on the absent key stays sane.
  uint8_t payload[] = {0x02, 0x00, 0x0b, 0x00, 0x53, 0x11, 0x84, 0x73, 0x66, 0x16, 0xd0, 0x61};
  std::string_view dump(reinterpret_cast<const char*>(payload), sizeof(payload));
  EXPECT_THAT(Run({"restore", "es", "0", dump}), ErrArg("Bad data format"));
  EXPECT_THAT(Run({"exists", "es"}), IntArg(0));
  EXPECT_THAT(Run({"srandmember", "es", "-1"}), ArrLen(0));
  EXPECT_THAT(Run({"srandmember", "es", "2"}), ArrLen(0));
  EXPECT_THAT(Run({"srandmember", "es"}), ArgType(RespExpr::NIL));
}

TEST_F(SetFamilyTest, SRandMemberNegativeCountBound) {
  // Regression: an unbounded negative COUNT must not drive the result allocation.
  Run({"SADD", "s", "a"});

  EXPECT_THAT(Run({"srandmember", "s", "-200000000"}),
              ErrArg("COUNT magnitude exceeds the maximum"));
  EXPECT_THAT(Run({"srandmember", "s", "-" + std::to_string(dfly::kMaxRandCount + 1)}),
              ErrArg("COUNT magnitude exceeds the maximum"));
  EXPECT_THAT(Run({"srandmember", "s", "-2147483648"}),
              ErrArg("COUNT magnitude exceeds the maximum"));
  EXPECT_THAT(Run({"srandmember", "s", "-" + std::to_string(dfly::kMaxRandCount)}).GetVec(),
              SizeIs(dfly::kMaxRandCount));
  EXPECT_THAT(Run({"srandmember", "s", "-4"}).GetVec(), ElementsAre("a", "a", "a", "a"));
  // Positive COUNT stays clamped to the set size.
  EXPECT_THAT(Run({"srandmember", "s", "1000000"}).GetVec(), ElementsAre("a"));
}

TEST_F(SetFamilyTest, SRandMember) {
  // Test IntSet
  Run({"sadd", "x", "1", "2", "3"});

  // Test if count > 0 (IntSet)
  auto resp = Run({"SRandMember", "x"});
  ASSERT_THAT(resp, ArgType(RespExpr::STRING));
  EXPECT_THAT(resp, AnyOf("1", "2", "3"));

  resp = Run({"SRandMember", "x", "1"});
  EXPECT_THAT(resp, RespElementsAre(AnyOf("1", "2", "3")));

  resp = Run({"SRandMember", "x", "2"});
  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec(), IsSubsetOf({"1", "2", "3"}));

  resp = Run({"SRandMember", "x", "3"});
  ASSERT_THAT(resp, ArrLen(3));
  EXPECT_THAT(resp.GetVec(), UnorderedElementsAre("1", "2", "3"));

  // Test if count is larger than the size of the IntSet
  resp = Run({"SRandMember", "x", "25"});
  ASSERT_THAT(resp, ArrLen(3));
  EXPECT_THAT(resp.GetVec(), UnorderedElementsAre("1", "2", "3"));

  // Test if count < 0 (IntSet)
  resp = Run({"SRandMember", "x", "-1"});
  EXPECT_THAT(resp, RespElementsAre(AnyOf("1", "2", "3")));

  resp = Run({"SRandMember", "x", "-2"});
  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp, ConsistsOf({"1", "2", "3"}));

  resp = Run({"SRandMember", "x", "-3"});
  ASSERT_THAT(resp, ArrLen(3));
  EXPECT_THAT(resp, ConsistsOf({"1", "2", "3"}));

  // Test if count < 0, but the absolute value is larger than the size of the IntSet
  resp = Run({"SRandMember", "x", "-25"});
  ASSERT_THAT(resp, ArrLen(25));
  EXPECT_THAT(resp, ConsistsOf({"1", "2", "3"}));

  // Test StrSet
  Run({"sadd", "y", "a", "b", "c"});

  // Test if count > 0 (StrSet)
  resp = Run({"SRandMember", "y"});
  ASSERT_THAT(resp, ArgType(RespExpr::STRING));
  EXPECT_THAT(resp, AnyOf("a", "b", "c"));

  resp = Run({"SRandMember", "y", "1"});
  EXPECT_THAT(resp, RespElementsAre(AnyOf("a", "b", "c")));

  resp = Run({"SRandMember", "y", "2"});
  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec(), IsSubsetOf({"a", "b", "c"}));

  resp = Run({"SRandMember", "y", "3"});
  ASSERT_THAT(resp, ArrLen(3));
  EXPECT_THAT(resp.GetVec(), UnorderedElementsAre("a", "b", "c"));

  // Test if count is larger than the size of the StrSet
  resp = Run({"SRandMember", "y", "25"});
  ASSERT_THAT(resp, ArrLen(3));
  EXPECT_THAT(resp.GetVec(), UnorderedElementsAre("a", "b", "c"));

  // Test if count < 0 (StrSet)
  resp = Run({"SRandMember", "y", "-1"});
  EXPECT_THAT(resp, RespElementsAre(AnyOf("a", "b", "c")));

  resp = Run({"SRandMember", "y", "-2"});
  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp, ConsistsOf({"a", "b", "c"}));

  resp = Run({"SRandMember", "y", "-3"});
  ASSERT_THAT(resp, ArrLen(3));
  EXPECT_THAT(resp, ConsistsOf({"a", "b", "c"}));

  // Test if count < 0, but the absolute value is larger than the size of the StrSet
  resp = Run({"SRandMember", "y", "-25"});
  ASSERT_THAT(resp, ArrLen(25));
  EXPECT_THAT(resp, ConsistsOf({"a", "b", "c"}));

  // Test if count is 0
  ASSERT_THAT(Run({"SRandMember", "x", "0"}), ArrLen(0));

  // Test if set is empty
  EXPECT_THAT(Run({"SAdd", "empty::set", "1"}), IntArg(1));
  EXPECT_THAT(Run({"SRem", "empty::set", "1"}), IntArg(1));
  ASSERT_THAT(Run({"SRandMember", "empty::set", "0"}), ArrLen(0));
  ASSERT_THAT(Run({"SRandMember", "empty::set", "3"}), ArrLen(0));
  ASSERT_THAT(Run({"SRandMember", "empty::set", "-4"}), ArrLen(0));

  // Test if key does not exist
  ASSERT_THAT(Run({"SRandMember", "unknown::set"}), ArgType(RespExpr::NIL));
  ASSERT_THAT(Run({"SRandMember", "unknown::set", "0"}), ArrLen(0));

  // Test wrong arguments: Redis returns a syntax error for extra args (t_set.c srandmemberCommand).
  resp = Run({"SRandMember", "x", "5", "3"});
  EXPECT_THAT(resp, ErrArg("syntax error"));
}

TEST_F(SetFamilyTest, SRandMemberResp3) {
  Run({"HELLO", "3"});
  Run({"SADD", "set", "member"});
  EXPECT_THAT(Run({"SRANDMEMBER", "set"}), "member");
  EXPECT_THAT(Run({"SRANDMEMBER", "set", "1"}),
              AllOf(facade::IsResp3ArrayKind(), RespElementsAre("member")));
  EXPECT_THAT(Run({"SRANDMEMBER", "set", "-3"}),
              AllOf(facade::IsResp3ArrayKind(), RespElementsAre("member", "member", "member")));
  EXPECT_THAT(Run({"SRANDMEMBER", "set", "0"}), AllOf(facade::IsResp3ArrayKind(), ArrLen(0)));
  EXPECT_THAT(Run({"SRANDMEMBER", "missing", "-3"}), AllOf(facade::IsResp3ArrayKind(), ArrLen(0)));
  EXPECT_THAT(Run({"SPOP", "set", "1"}),
              AllOf(facade::IsResp3SetKind(), RespElementsAre("member")));
}

TEST_F(SetFamilyTest, SMIsMember) {
  Run({"sadd", "foo", "a"});
  Run({"sadd", "foo", "b"});

  auto resp = Run({"smismember", "foo"});
  EXPECT_THAT(resp, ErrArg("wrong number of arguments"));

  resp = Run({"smismember", "foo1", "a", "b"});
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(0), IntArg(0))));

  resp = Run({"smismember", "foo", "a", "c"});
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(1), IntArg(0))));

  resp = Run({"smismember", "foo", "a", "b"});
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(1), IntArg(1))));

  resp = Run({"smismember", "foo", "d", "e"});
  EXPECT_THAT(resp, RespArray(ElementsAre(IntArg(0), IntArg(0))));

  resp = Run({"smismember", "foo", "b"});
  EXPECT_THAT(resp, RespElementsAre(IntArg(1)));

  resp = Run({"smismember", "foo", "x"});
  EXPECT_THAT(resp, RespElementsAre(IntArg(0)));
}

TEST_F(SetFamilyTest, Empty) {
  auto resp = Run({"smembers", "x"});
  ASSERT_THAT(resp, ArrLen(0));
}

TEST_F(SetFamilyTest, SScan) {
  auto resp = Run("sscan non-existing-key 100 count 5");
  ASSERT_THAT(resp, ArgType(RespExpr::ARRAY));
  ASSERT_THAT(resp.GetVec(), ElementsAre(ArgType(RespExpr::STRING), ArgType(RespExpr::ARRAY)));
  EXPECT_EQ(ToSV(resp.GetVec()[0].GetBuf()), "0");
  EXPECT_EQ(StrArray(resp.GetVec()[1]).size(), 0);

  // Test for int set
  for (int i = 0; i < 15; i++) {
    Run({"sadd", "myintset", absl::StrCat(i)});
  }

  // Note that even though this limit by 4, it would return more because
  // all fields are on intlist
  resp = Run({"sscan", "myintset", "0", "count", "4"});
  auto vec = StrArray(resp.GetVec()[1]);
  EXPECT_THAT(vec.size(), 15);

  resp = Run({"sscan", "myintset", "0", "match", "1*"});
  vec = StrArray(resp.GetVec()[1]);
  EXPECT_THAT(vec, UnorderedElementsAre("1", "10", "11", "12", "13", "14"));

  // test string set
  for (int i = 0; i < 15; i++) {
    Run({"sadd", "mystrset", absl::StrCat("str-", i)});
  }

  resp = Run({"sscan", "mystrset", "0", "count", "5"});
  vec = StrArray(resp.GetVec()[1]);
  EXPECT_THAT(vec.size(), 5);

  resp = Run({"sscan", "mystrset", "0", "match", "str-1*"});
  vec = StrArray(resp.GetVec()[1]);
  EXPECT_THAT(vec, UnorderedElementsAre("str-1", "str-10", "str-11", "str-12", "str-13", "str-14"));

  resp = Run({"sscan", "mystrset", "0", "match", "str-1*", "count", "3"});
  vec = StrArray(resp.GetVec()[1]);
  EXPECT_THAT(vec, IsSubsetOf({"str-1", "str-10", "str-11", "str-12", "str-13", "str-14"}));
  // COUNT is a hint. OAHSet scans an entire bucket at a time, so a response can contain more
  // than the requested number of matching members.
  EXPECT_GE(vec.size(), 3);

  // nothing should match this
  resp = Run({"sscan", "mystrset", "0", "match", "1*"});
  vec = StrArray(resp.GetVec()[1]);
  EXPECT_THAT(vec.size(), 0);

  // An invalid (non-numeric) cursor must be rejected without crashing. Previously the
  // CmdArgParser parse error went unchecked, tripping a DCHECK in its destructor.
  EXPECT_THAT(Run({"sscan", "mystrset", "abc"}), ErrArg("invalid cursor"));
  EXPECT_THAT(Run({"sscan", "mystrset", R"({"a":1})", "LIST"}), ErrArg("invalid cursor"));

  // The server must still be responsive after the rejected cursors.
  resp = Run({"sscan", "mystrset", "0", "match", "str-1*"});
  vec = StrArray(resp.GetVec()[1]);
  EXPECT_THAT(vec, UnorderedElementsAre("str-1", "str-10", "str-11", "str-12", "str-13", "str-14"));
}

TEST_F(SetFamilyTest, SScanRejectsZeroCount) {
  for (int i = 0; i < 5; i++) {
    Run({"sadd", "myset", absl::StrCat(i)});
  }
  EXPECT_THAT(Run({"sscan", "myset", "0", "count", "0"}), ErrArg("syntax error"));
  EXPECT_THAT(Run({"sscan", "myset", "0", "count", "10"}), ArrLen(2));
}

TEST_F(SetFamilyTest, HugeSScan) {
  for (int i = 0; i < 60000; i += 5) {
    Run({"sadd", "myintset", absl::StrCat(i), absl::StrCat(i + 1), absl::StrCat(i + 2),
         absl::StrCat(i + 3), absl::StrCat(i + 4)});
  }

  auto resp = Run({"sscan", "myintset", "0", "count", "50000"});
  auto vec = StrArray(resp.GetVec()[1]);
  EXPECT_GE(vec.size(), 50000);
}

TEST_F(SetFamilyTest, IntSetMemcpy) {
  // This logic is used in CompactObject::DefragIntSet
  intset* original = intsetNew();
  uint8_t success = 0;
  for (int i = 0; i < 250; ++i) {
    original = intsetAdd(original, i, &success);
    ASSERT_THAT(success, 1);
  }
  const size_t blob_len = intsetBlobLen(original);
  intset* replacement = (intset*)zmalloc(blob_len);
  memcpy(replacement, original, blob_len);

  ASSERT_THAT(original->encoding, replacement->encoding);
  ASSERT_THAT(original->length, replacement->length);

  for (int i = 0; i < 250; ++i) {
    int64_t value;
    ASSERT_THAT(intsetGet(replacement, i, &value), 1);
    ASSERT_THAT(value, i);
  }

  zfree(original);
  zfree(replacement);
}

TEST_F(SetFamilyTest, SAddEx) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;
  EXPECT_THAT(Run({"saddex", "key", "2", "val"}), IntArg(1));
  AdvanceTime(1500);
  EXPECT_THAT(Run({"saddex", "key", "2", "val"}), IntArg(0));
  AdvanceTime(1000);
  EXPECT_EQ(1, CheckedInt({"sismember", "key", "val"}));

  auto resp = Run({"saddex", "k", "one", "v"});
  EXPECT_THAT(resp, ErrArg("value is not an integer or out of range"));

  // KEEPTTL support. add field orig with TTL=10
  EXPECT_THAT(Run({"saddex", "key", "10", "orig"}), IntArg(1));

  // add fields new and orig with TTL=1 and KEEPTTL=true. orig ttl should be preserved
  EXPECT_THAT(Run({"saddex", "key", "KEEPTTL", "1", "orig", "new"}), IntArg(1));
  EXPECT_LE(CheckedInt({"fieldttl", "key", "new"}), 1);

  // The expiry for orig should be unchanged, at least greater than 5 at this point given some time
  // has passed since we set it to 10
  EXPECT_GT(CheckedInt({"fieldttl", "key", "orig"}), 5);

  // without KEEPTTL the TTL should be overwritten
  EXPECT_THAT(Run({"saddex", "key", "2", "orig", "new"}), IntArg(0));
  EXPECT_LE(CheckedInt({"fieldttl", "key", "orig"}), 2);

  // At least one arg is expected
  EXPECT_THAT(Run({"saddex", "key", "KEEPTTL", "2"}), ErrArg("wrong number of arguments"));
}

TEST_F(SetFamilyTest, SAddExTtlBoundary) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  // The member-TTL ceiling is the shared kMaxExpireDeadlineSec (same as HEXPIRE/HSETEX/HGETEX).
  EXPECT_THAT(Run({"saddex", "key", absl::StrCat(kMaxExpireDeadlineSec), "at_cap"}), IntArg(1));
  EXPECT_THAT(Run({"saddex", "key", absl::StrCat(kMaxExpireDeadlineSec + 1), "above_cap"}),
              ErrArg("value is not an integer or out of range"));
}

TEST_F(SetFamilyTest, CheckSetLinkExpiryTransfer) {
  for (int i = 0; i < 10; i++) {
    EXPECT_THAT(Run(absl::StrCat("SADDEX key 5 ", i)), IntArg(1));
  }
  for (int i = 0; i < 9; i++) {
    Run(absl::StrCat("SREM key ", i));
  }
  EXPECT_THAT(Run("SCARD key"), IntArg(1));
  AdvanceTime(6000);
  Run("SMEMBERS key");
  EXPECT_THAT(Run("SCARD key"), IntArg(0));
}

// Regression: SPOP on a set where all members have expired via lazy expiry
// must return nil, not crash with DCHECK on empty result.
TEST_F(SetFamilyTest, SPopAllExpired) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  // Add a member without TTL, then update it with TTL via SADDEX.
  Run({"sadd", "key", "member"});
  EXPECT_EQ(0, CheckedInt({"saddex", "key", "1", "member"}));

  // Advance time so the member expires.
  AdvanceTime(2000);

  // SPOP should return nil (key effectively empty), not crash.
  auto resp = Run({"spop", "key"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL));
}

TEST_F(SetFamilyTest, SetInter_5590) {
  absl::FlagSaver fs;
  SetTestFlag("num_shards", "2");
  num_threads_ = 3;
  SetTestFlag("shard_round_robin_prefix", "prefix-");
  ResetService();

  Run("DEBUG POPULATE 1 prefix- 5 RAND ELEMENTS 5000 TYPE SET");
  Run("SADD prefix-:0 common");
  // shard 0 has 1 key
  EXPECT_THAT(GetShardKeyCount(), Contains(Pair(0, 1)));

  Run("SADD prefix-foo bar hello common");
  // shard 1 has 1 key
  EXPECT_THAT(GetShardKeyCount(), Contains(Pair(0, 1)));
  EXPECT_THAT(GetShardKeyCount(), Contains(Pair(1, 1)));

  int64_t start = absl::GetCurrentTimeNanos();
  Run("SINTER prefix-foo prefix-:0");
  int64_t end = absl::GetCurrentTimeNanos();
  // Less than 100 ms. Before the fix it took 3seconds.
  EXPECT_LE(end - start, 100000000);
}

// Regression test: SUNIONSTORE/SDIFFSTORE/SINTERSTORE overwriting a key of a different type
// must properly decrement the old type's memory counter before switching to OBJ_SET.
// Without the ReduceHeapUsage() call in OpAdd, the old type's counter is never decremented,
// leading to "Encountered underflow memory usage" errors.
TEST_F(SetFamilyTest, StoreOverwritesNonSetKeyAccounting) {
  // Create a list key that will be overwritten
  Run({"rpush", "dest", "a", "b", "c"});
  // Create a source set
  Run({"sadd", "src", "x", "y", "z"});

  Metrics before = GetMetrics();
  ASSERT_FALSE(before.db_stats.empty());
  const size_t list_before = before.db_stats[0].memory_usage_by_type[OBJ_LIST];
  ASSERT_GT(list_before, 0u);

  // SUNIONSTORE overwrites "dest" (a list) with a set
  auto resp = Run({"sunionstore", "dest", "src"});
  EXPECT_THAT(resp, IntArg(3));
  EXPECT_EQ(Run({"type", "dest"}), "set");

  Metrics after = GetMetrics();
  const size_t list_after = after.db_stats[0].memory_usage_by_type[OBJ_LIST];
  const size_t set_after = after.db_stats[0].memory_usage_by_type[OBJ_SET];
  EXPECT_EQ(list_after, 0u) << "Old list memory must be fully decremented";
  EXPECT_GT(set_after, 0u) << "New set memory must be tracked";

  // Also test SDIFFSTORE
  Run({"rpush", "dest2", "a", "b"});
  Run({"sdiffstore", "dest2", "src"});
  EXPECT_EQ(Run({"type", "dest2"}), "set");
  Metrics after2 = GetMetrics();
  EXPECT_EQ(after2.db_stats[0].memory_usage_by_type[OBJ_LIST], 0u);

  // And SINTERSTORE
  Run({"rpush", "dest3", "a", "b"});
  Run({"sadd", "src2", "x", "y"});
  Run({"sinterstore", "dest3", "src", "src2"});
  EXPECT_EQ(Run({"type", "dest3"}), "set");
  Metrics after3 = GetMetrics();
  EXPECT_EQ(after3.db_stats[0].memory_usage_by_type[OBJ_LIST], 0u);
}

// Regression test for #6973: SDIFF/SDIFFSTORE crash when all set members
// have expired via per-member TTL, leaving the key present but the set empty.
TEST_F(SetFamilyTest, SDiffAllMembersExpired) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  // Add members with a short TTL.
  Run({"saddex", "src", "1", "a", "b", "c"});
  Run({"sadd", "other", "x"});

  // Advance time so all members in "src" expire.
  AdvanceTime(2000);

  // SDIFF should return empty (like KEY_NOTFOUND), not crash.
  auto resp = Run({"sdiff", "src", "other"});
  EXPECT_THAT(resp, ArrLen(0));

  // The key must be deleted after lazy expiry emptied the set.
  EXPECT_THAT(Run({"exists", "src"}), IntArg(0));

  // SDIFFSTORE should store nothing and return 0.
  Run({"saddex", "src", "1", "a", "b", "c"});
  AdvanceTime(2000);
  resp = Run({"sdiffstore", "dest", "src", "other"});
  EXPECT_THAT(resp, IntArg(0));
  EXPECT_THAT(Run({"exists", "src"}), IntArg(0));
}

// Verify key deletion after lazy member expiry for SUNION and SINTER.
TEST_F(SetFamilyTest, SetOpsDeleteEmptyAfterExpiry) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  Run({"saddex", "s1", "1", "a", "b"});
  AdvanceTime(2000);

  // SUNION triggers iteration which expires all members — key should be deleted.
  auto resp = Run({"sunion", "s1"});
  EXPECT_THAT(resp, ArrLen(0));
  EXPECT_THAT(Run({"exists", "s1"}), IntArg(0));

  Run({"saddex", "s2", "1", "a", "b"});
  AdvanceTime(2000);

  // SINTER single-key path — same behavior.
  resp = Run({"sinter", "s2"});
  EXPECT_THAT(resp, ArrLen(0));
  EXPECT_THAT(Run({"exists", "s2"}), IntArg(0));
}

TEST_F(SetFamilyTest, SPopWithExpiredMembers) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  // Add members with a short TTL. After expiry Size() still reports them.
  Run({"saddex", "key", "1", "a", "b", "c"});

  // Let all members expire.
  AdvanceTime(2000);

  // SPOP 2: Size()=3 (stale), picks_count=min(2,3)=2 < 3 → CASE 2.
  // Iteration lazy-expires all 3 → set becomes empty → CHECK(!is_empty) crash.
  auto resp = Run({"spop", "key", "2"});
  // All members are expired, so nothing is actually popped.
  ASSERT_THAT(resp, ArrLen(0));

  // The key should be deleted after lazy expiry emptied the set.
  EXPECT_THAT(Run({"exists", "key"}), IntArg(0));

  // Single-arg form: SPOP key (no count). Must return NULL, not crash on
  // empty vector dereference.
  Run({"saddex", "key2", "1", "x", "y"});
  AdvanceTime(2000);

  resp = Run({"spop", "key2"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL));
  EXPECT_THAT(Run({"exists", "key2"}), IntArg(0));
}

TEST_F(SetFamilyTest, SPopSingleArgExpiredCase2) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  for (int attempt = 0; attempt < 50; ++attempt) {
    string key = absl::StrCat("key", attempt);

    Run({"sadd", key, "live"});
    Run({"saddex", key, "1", "a", "b", "c"});

    // Let TTL members expire.
    AdvanceTime(2000);

    auto resp = Run({"spop", key});
    // Must be either "live" or nil — never a DCHECK crash.
    if (resp.type == RespExpr::NIL) {
      // The live member must still be in the set.
      EXPECT_THAT(Run({"sismember", key, "live"}), IntArg(1));
      continue;
    }
    EXPECT_THAT(resp, "live");
  }
}

// Regression test: SRANDMEMBER crashes (SIGSEGV) when all set members have
// expired via per-member TTL.  OpRandMember reads co.Size() before lazy expiry,
// then RandMemberStrSetPicky dereferences GetRandomMember() on an empty set.
// To hit the RandMemberStrSetPicky path we need picks_count*5 < UpperBoundSize(),
// so with count=1 we need at least 6 members.
TEST_F(SetFamilyTest, SRandMemberWithExpiredMembers) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  // 6+ members so UpperBoundSize() > 5, triggering the RandMemberStrSetPicky path.
  Run({"saddex", "key", "1", "a", "b", "c", "d", "e", "f"});
  AdvanceTime(2000);

  // Without count — should return NIL, not crash.
  auto resp = Run({"srandmember", "key"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(0));

  // With positive count — unique picks path.
  Run({"saddex", "key2", "1", "a", "b", "c", "d", "e", "f"});
  AdvanceTime(2000);

  resp = Run({"srandmember", "key2", "1"});
  EXPECT_THAT(resp, ArrLen(0));
  EXPECT_THAT(Run({"exists", "key2"}), IntArg(0));

  // With negative count — non-unique picks, picky path (count*5 < UpperBoundSize).
  Run({"saddex", "key3", "1", "a", "b", "c", "d", "e", "f"});
  AdvanceTime(2000);

  resp = Run({"srandmember", "key3", "-1"});
  EXPECT_THAT(resp, ArrLen(0));
  EXPECT_THAT(Run({"exists", "key3"}), IntArg(0));

  // Large negative count — exercises the iteration path (picks_count*5 >= UpperBoundSize).
  Run({"saddex", "key4", "1", "a", "b", "c", "d", "e", "f"});
  AdvanceTime(2000);

  resp = Run({"srandmember", "key4", "-25"});
  EXPECT_THAT(resp, ArrLen(0));
  EXPECT_THAT(Run({"exists", "key4"}), IntArg(0));
}

TEST_F(SetFamilyTest, SIsMemberDeletesEmptySet) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  // Single member so the SISMEMBER lookup touches its bucket and empties the set.
  Run({"saddex", "key", "1", "a"});
  AdvanceTime(2000);

  auto resp = Run({"sismember", "key", "a"});
  EXPECT_THAT(resp, IntArg(0));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(0));
}

TEST_F(SetFamilyTest, SMIsMemberDeletesEmptySet) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  Run({"saddex", "key", "1", "a", "b"});
  AdvanceTime(2000);

  auto resp = Run({"smismember", "key", "a", "b"});
  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(0));
}

TEST_F(SetFamilyTest, SScanDeletesEmptySet) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  Run({"saddex", "key", "1", "a", "b"});
  AdvanceTime(2000);

  auto resp = Run({"sscan", "key", "0"});
  // Cursor should be 0 and result set empty.
  ASSERT_THAT(resp, ArrLen(2));
  EXPECT_THAT(resp.GetVec()[0], "0");
  EXPECT_THAT(resp.GetVec()[1], ArrLen(0));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(0));
}

TEST_F(SetFamilyTest, SInterMultiKeyDeletesEmptySet) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  Run({"saddex", "key1", "1", "a", "b"});
  Run({"sadd", "key2", "a", "b"});
  AdvanceTime(2000);

  auto resp = Run({"sinter", "key1", "key2"});
  EXPECT_THAT(resp, ArrLen(0));
  EXPECT_THAT(Run({"exists", "key1"}), IntArg(0));
  // key2 has no TTL, should still exist.
  EXPECT_THAT(Run({"exists", "key2"}), IntArg(1));
}

TEST_F(SetFamilyTest, SMoveDeletesEmptySourceSet) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  // Single member so the SMOVE lookup touches its bucket and empties the set.
  Run({"saddex", "src", "1", "a"});
  Run({"set", "dst", "x"});
  AdvanceTime(2000);

  auto resp = Run({"smove", "src", "dst", "a"});
  EXPECT_THAT(resp, IntArg(0));
  EXPECT_THAT(Run({"exists", "src"}), IntArg(0));
}

TEST_F(SetFamilyTest, FieldExpireDeletesEmptySet) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  // Single member so FIELDEXPIRE touches its bucket and triggers lazy expiry.
  Run({"saddex", "key", "1", "a"});
  AdvanceTime(2000);

  // FIELDEXPIRE on an already-expired member should clean up the empty set.
  auto resp = Run({"fieldexpire", "key", "100", "a"});
  // -2 means the field was not found (expired).
  EXPECT_THAT(resp, RespElementsAre(IntArg(-2)));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(0));
}

TEST_F(SetFamilyTest, FieldTtlDeletesEmptySet) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  // Single member so FIELDTTL touches its bucket and triggers lazy expiry.
  Run({"saddex", "key", "1", "a"});
  AdvanceTime(2000);

  // FIELDTTL on an already-expired member should clean up the empty set.
  auto resp = Run({"fieldttl", "key", "a"});
  // -3 means the field was not found (expired); -2 would mean key not found.
  EXPECT_THAT(resp, IntArg(-3));
  EXPECT_THAT(Run({"exists", "key"}), IntArg(0));
}

// Regression test for github.com/dragonflydb/dragonfly/issues/7171
// Same bug as ShrinkMemoryAccountingHash but for sets with SADDEX/SREM.
TEST_F(SetFamilyTest, ShrinkMemoryAccountingSet) {
  TEST_current_time_ms = kMemberExpiryBase * 1000;

  // OAH's 200% overload factor needs more inserts to grow beyond the target it
  // will choose for the 10 surviving members.
  const int initial_members = g_use_oah_set ? 200 : 60;
  const int members_to_remove = initial_members - 10;
  for (int i = 0; i < initial_members; i++) {
    Run({"SADDEX", "s1", i < members_to_remove ? "1" : "1000", absl::StrCat("temp", i)});
  }

  // Phase 2: Reap most members through lookups, retaining capacity for explicit SHRINK.
  AdvanceTime(2000);
  for (int i = 0; i < members_to_remove; i++) {
    Run({"SISMEMBER", "s1", absl::StrCat("temp", i)});
  }

  // Phase 3: Add 10 members with short TTL.
  for (int i = 0; i < 10; i++) {
    Run({"SADDEX", "s1", "1", absl::StrCat("exp", i)});
  }
  // 20 total (10 long + 10 short).

  // Phase 4: Expire the short-TTL members.
  AdvanceTime(2000);

  // Compaction must reduce the much larger bucket array.
  int64_t shrink_result = CheckedInt({"SHRINK", "s1"});
  EXPECT_GT(shrink_result, 0) << "SHRINK must actually shrink the set";

  // Must not crash in FindMutable → DCHECK.
  Run({"SREM", "s1", absl::StrCat("temp", members_to_remove)});
  Run({"SMEMBERS", "s1"});  // Expire OAH members through regular access.
  EXPECT_THAT(Run({"SCARD", "s1"}), IntArg(9));
}

// An empty result deletes the destination regardless of its previous type.
TEST_F(SetFamilyTest, EmptyStoreDeletesForeignTypeDest) {
  for (std::string_view cmd : {"SINTERSTORE"sv, "SUNIONSTORE"sv, "SDIFFSTORE"sv}) {
    Run({"SET", "dest", "hello"});
    EXPECT_THAT(Run({cmd, "dest", "nx1", "nx2"}), IntArg(0)) << cmd;
    EXPECT_THAT(Run({"EXISTS", "dest"}), IntArg(0)) << cmd;
  }
}

}  // namespace dfly
