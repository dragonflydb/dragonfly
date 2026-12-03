// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "facade/memcache_parser.h"

#include <gmock/gmock.h>

#include "absl/strings/str_cat.h"
#include "base/gtest.h"
#include "base/logging.h"
#include "facade/facade_test.h"

using namespace testing;
using namespace std;

namespace facade {

class MCParserTest : public testing::Test {
 protected:
  MCParserTest() {
    cmd_.backed_args = &backed_args_;
  }
  MemcacheParser::Result Parse(string_view input) {
    parser_.Reset();
    return parser_.Parse(input, &consumed_, &cmd_);
  }

  vector<string_view> ToArgs() const {
    vector<string_view> out;
    std::ranges::copy(cmd_.backed_args->view(), std::back_inserter(out));
    return out;
  }

  MemcacheParser parser_;
  cmn::BackedArguments backed_args_;
  MemcacheParser::Command cmd_;
  uint32_t consumed_;
};

TEST_F(MCParserTest, Basic) {
  MemcacheParser::Result st = Parse("set a 1 20 3\r\n");
  EXPECT_EQ(MemcacheParser::INPUT_PENDING, st);
  EXPECT_EQ("a", cmd_.key());
  EXPECT_EQ(1, cmd_.flags);
  EXPECT_EQ(20, cmd_.expire_ts);
  EXPECT_EQ(MemcacheParser::SET, cmd_.type);

  st = Parse("quit\r\n");
  EXPECT_EQ(MemcacheParser::OK, st);
  EXPECT_EQ(MemcacheParser::QUIT, cmd_.type);
}

TEST_F(MCParserTest, Incr) {
  MemcacheParser::Result st = Parse("incr a\r\n");
  EXPECT_EQ(MemcacheParser::PARSE_ERROR, st);

  st = Parse("incr a 1\r\n");
  EXPECT_EQ(MemcacheParser::OK, st);
  EXPECT_EQ(MemcacheParser::INCR, cmd_.type);
  EXPECT_EQ("a", cmd_.key());
  EXPECT_EQ(1, cmd_.delta);
  EXPECT_FALSE(cmd_.cmd_flags.no_reply);

  st = Parse("incr a -1\r\n");
  EXPECT_EQ(MemcacheParser::BAD_DELTA, st);

  st = Parse("decr b 10 noreply\r\n");
  EXPECT_EQ(MemcacheParser::OK, st);
  EXPECT_EQ(MemcacheParser::DECR, cmd_.type);
  EXPECT_EQ(10, cmd_.delta);
}

TEST_F(MCParserTest, Stats) {
  MemcacheParser::Result st = Parse("stats foo\r\n");
  EXPECT_EQ(MemcacheParser::OK, st);
  EXPECT_EQ(consumed_, 11);
  EXPECT_EQ(cmd_.type, MemcacheParser::STATS);
  EXPECT_EQ("foo", cmd_.key());

  st = Parse("stats  \r\n");
  EXPECT_EQ(MemcacheParser::OK, st);
  EXPECT_EQ(consumed_, 9);
  EXPECT_EQ(cmd_.type, MemcacheParser::STATS);
  EXPECT_EQ(0, cmd_.size());

  st = Parse("stats  fpp bar\r\n");
  EXPECT_EQ(MemcacheParser::PARSE_ERROR, st);
}

TEST_F(MCParserTest, NoreplyBasic) {
  MemcacheParser::Result st = Parse("set mykey 1 2 3 noreply\r\n");

  EXPECT_EQ(MemcacheParser::INPUT_PENDING, st);
  EXPECT_EQ("mykey", cmd_.key());
  EXPECT_EQ(1, cmd_.flags);
  EXPECT_EQ(2, cmd_.expire_ts);
  EXPECT_EQ(MemcacheParser::SET, cmd_.type);
  EXPECT_TRUE(cmd_.cmd_flags.no_reply);

  st = Parse("set mykey2 4 5 6\r\n");

  EXPECT_EQ(MemcacheParser::INPUT_PENDING, st);
  EXPECT_EQ("mykey2", cmd_.key());
  EXPECT_EQ(4, cmd_.flags);
  EXPECT_EQ(5, cmd_.expire_ts);
  EXPECT_EQ(MemcacheParser::SET, cmd_.type);
  EXPECT_FALSE(cmd_.cmd_flags.no_reply);
}

TEST_F(MCParserTest, Meta) {
  MemcacheParser::Result st = Parse("ms key1 ");
  EXPECT_EQ(MemcacheParser::INPUT_PENDING, st);
  EXPECT_EQ(8, consumed_);
  st = parser_.Parse("6 T1 F2\r\naaaaaa\r\n", &consumed_, &cmd_);
  EXPECT_EQ(MemcacheParser::OK, st);
  EXPECT_EQ(17, consumed_);
  EXPECT_EQ(MemcacheParser::SET, cmd_.type);
  EXPECT_EQ("key1", cmd_.key());
  EXPECT_EQ(2, cmd_.flags);
  EXPECT_EQ(1, cmd_.expire_ts);
  st = Parse("ms 16nXnNeV150= 5 b ME\r\nbbbbb");
  EXPECT_EQ(MemcacheParser::INPUT_PENDING, st);
  EXPECT_EQ(29, consumed_);
  EXPECT_EQ(MemcacheParser::ADD, cmd_.type);
  EXPECT_EQ("שלום", cmd_.key());
  EXPECT_EQ(5, cmd_.value().size());

  st = Parse("mg 16nXnNeV150= b\r\n");
  EXPECT_EQ(MemcacheParser::OK, st);
  EXPECT_EQ(19, consumed_);
  EXPECT_EQ(MemcacheParser::GET, cmd_.type);
  EXPECT_EQ("שלום", cmd_.key());

  st = Parse("ma val b\r\n");
  EXPECT_EQ(MemcacheParser::OK, st);
  EXPECT_EQ(10, consumed_);
  EXPECT_EQ(MemcacheParser::INCR, cmd_.type);

  st = Parse("ma val M- D10\r\n");
  EXPECT_EQ(MemcacheParser::OK, st);
  EXPECT_EQ(15, consumed_);
  EXPECT_EQ(MemcacheParser::DECR, cmd_.type);
  EXPECT_EQ(10, cmd_.delta);

  st = Parse("mg key f v t l h\r\n");
  EXPECT_EQ(MemcacheParser::OK, st);
  EXPECT_EQ(18, consumed_);
  EXPECT_EQ(MemcacheParser::GET, cmd_.type);
  EXPECT_EQ("key", cmd_.key());
  EXPECT_TRUE(cmd_.cmd_flags.return_flags);
  EXPECT_TRUE(cmd_.cmd_flags.return_value);
  EXPECT_TRUE(cmd_.cmd_flags.return_ttl);
  EXPECT_TRUE(cmd_.cmd_flags.return_access_time);
  EXPECT_TRUE(cmd_.cmd_flags.return_hit);
}

TEST_F(MCParserTest, Gat) {
  auto res = Parse("gat 1000 foo bar baz\r\n");
  EXPECT_EQ(MemcacheParser::OK, res);
  EXPECT_EQ(consumed_, 22);
  EXPECT_EQ(cmd_.type, MemcacheParser::GAT);
  EXPECT_THAT(ToArgs(), ElementsAre("foo", "bar", "baz"));
  EXPECT_EQ(cmd_.expire_ts, 1000);

  res = Parse("gat foo bar\r\n");
  EXPECT_EQ(MemcacheParser::BAD_INT, res);

  res = Parse("gats 1000 foo bar baz\r\n");
  EXPECT_EQ(MemcacheParser::OK, res);
  EXPECT_EQ(consumed_, 23);
  EXPECT_EQ(cmd_.type, MemcacheParser::GATS);
  EXPECT_THAT(ToArgs(), ElementsAre("foo", "bar", "baz"));
  EXPECT_EQ(cmd_.expire_ts, 1000);

  parser_.set_last_unix_time(2000);
  res = Parse("gats 1000 foo bar baz\r\n");
  EXPECT_EQ(MemcacheParser::OK, res);
  EXPECT_EQ(cmd_.expire_ts, 3000);

  res = Parse("gats 100\r\n");
  EXPECT_EQ(MemcacheParser::PARSE_ERROR, res);

  res = Parse("gat 100\r\n");
  EXPECT_EQ(MemcacheParser::PARSE_ERROR, res);
}

TEST_F(MCParserTest, ValueState) {
  auto st = Parse("ms key1 6\r\nabc");
  EXPECT_EQ(MemcacheParser::INPUT_PENDING, st);
  EXPECT_EQ(consumed_, 14);
  st = parser_.Parse("de", &consumed_, &cmd_);
  EXPECT_EQ(MemcacheParser::INPUT_PENDING, st);
  EXPECT_EQ(consumed_, 2);

  st = parser_.Parse("f\r", &consumed_, &cmd_);
  EXPECT_EQ(MemcacheParser::INPUT_PENDING, st);
  EXPECT_EQ(consumed_, 2);
  EXPECT_EQ(cmd_.value(), "abcdef");

  st = parser_.Parse("\n", &consumed_, &cmd_);
  EXPECT_EQ(MemcacheParser::OK, st);
  EXPECT_EQ(consumed_, 1);
}

TEST_F(MCParserTest, MaxValueLen) {
  MemcacheParser capped_parser(10);
  cmn::BackedArguments ba;
  MemcacheParser::Command cmd;
  cmd.backed_args = &ba;
  uint32_t consumed;

  // Value within limit — accepted.
  auto st = capped_parser.Parse("set k 0 0 10\r\n", &consumed, &cmd);
  EXPECT_EQ(MemcacheParser::INPUT_PENDING, st);

  // Value exceeds limit — rejected.
  capped_parser.Reset();
  st = capped_parser.Parse("set k 0 0 11\r\n", &consumed, &cmd);
  EXPECT_EQ(MemcacheParser::PARSE_ERROR, st);

  // Meta set within limit.
  capped_parser.Reset();
  st = capped_parser.Parse("ms key 10\r\n", &consumed, &cmd);
  EXPECT_EQ(MemcacheParser::INPUT_PENDING, st);

  // Meta set exceeds limit.
  capped_parser.Reset();
  st = capped_parser.Parse("ms key 11\r\n", &consumed, &cmd);
  EXPECT_EQ(MemcacheParser::PARSE_ERROR, st);
}

TEST_F(MCParserTest, ParseError) {
  EXPECT_EQ(MemcacheParser::PARSE_ERROR, Parse("ms key1 3\r\nabcd"));
  EXPECT_EQ(MemcacheParser::INPUT_PENDING, Parse("ms key1 3\r\nabc"));
  EXPECT_EQ(MemcacheParser::PARSE_ERROR, parser_.Parse("\ra", &consumed_, &cmd_));
  EXPECT_EQ(MemcacheParser::INPUT_PENDING, Parse("ms key1 3\r\nabc\r"));
  EXPECT_EQ(MemcacheParser::PARSE_ERROR, parser_.Parse("\r", &consumed_, &cmd_));
}

// Test for the bug where \r\n command line terminator split across TCP packets
// would cause parse errors.
TEST_F(MCParserTest, SplitCRLFInCommandLine) {
  // Simulate TCP fragmentation where command line ends with \r but \n comes in next packet
  auto st = Parse("set k10 0 0 3 noreply\r");
  EXPECT_EQ(MemcacheParser::INPUT_PENDING, st);
  EXPECT_EQ(consumed_, 22);

  // Now the \n arrives followed by the value and another command
  st = parser_.Parse("\nd10\r\nget k11\r\n", &consumed_, &cmd_);
  EXPECT_EQ(MemcacheParser::OK, st);
  EXPECT_EQ(consumed_, 6);  // \n + d10\r\n
  EXPECT_EQ(cmd_.type, MemcacheParser::SET);
  EXPECT_EQ(cmd_.key(), "k10");
  EXPECT_EQ(cmd_.value(), "d10");
  EXPECT_TRUE(cmd_.cmd_flags.no_reply);
}

// Test edge case: empty command line when \r\n split
TEST_F(MCParserTest, SplitCRLFEmptyCommand) {
  // Just \r with nothing before it
  auto st = Parse("\r");
  EXPECT_EQ(MemcacheParser::INPUT_PENDING, st);

  // Now \n arrives - should be parse error since command line is empty
  st = parser_.Parse("\nget key\r\n", &consumed_, &cmd_);
  EXPECT_EQ(MemcacheParser::PARSE_ERROR, st);
}

class MCParserNoreplyTest : public MCParserTest {
 protected:
  void RunTest(string_view str, bool noreply,
               MemcacheParser::Result expected_res = MemcacheParser::OK) {
    MemcacheParser::Result st = Parse(str);

    EXPECT_EQ(expected_res, st);
    EXPECT_EQ(cmd_.cmd_flags.no_reply, noreply);
  }
};

TEST_F(MCParserNoreplyTest, StoreCommands) {
  RunTest("set mykey 0 0 3 noreply\r\n", true, MemcacheParser::INPUT_PENDING);
  RunTest("set mykey 0 0 3\r\n", false, MemcacheParser::INPUT_PENDING);
  RunTest("add mykey 0 0 3\r\n", false, MemcacheParser::INPUT_PENDING);
  RunTest("replace mykey 0 0 3\r\n", false, MemcacheParser::INPUT_PENDING);
  RunTest("append mykey 0 0 3\r\n", false, MemcacheParser::INPUT_PENDING);
  RunTest("prepend mykey 0 0 3\r\n", false, MemcacheParser::INPUT_PENDING);
}

TEST_F(MCParserNoreplyTest, Other) {
  RunTest("quit\r\n", false);
  RunTest("delete mykey\r\n", false);
  RunTest("incr mykey 1\r\n", false);
  RunTest("decr mykey 1\r\n", false);
  RunTest("flush_all\r\n", false);
}

TEST_F(MCParserNoreplyTest, LargeGetRequest) {
  std::string large_request = "get";
  for (size_t i = 0; i < 100; ++i) {
    absl::StrAppend(&large_request, " mykey", i, " ");
  }
  absl::StrAppend(&large_request, "\r\n");

  RunTest(large_request, false);

  EXPECT_EQ(cmd_.type, MemcacheParser::CmdType::GET);
  auto keys = ToArgs();
  EXPECT_TRUE(std::all_of(keys.begin(), keys.end(), [i = 0u](const auto& elem) mutable {
    return elem == absl::StrCat("mykey", i++);
  }));
}

// Keys longer than 250 bytes must be rejected on the get/gets/gat/gats path, matching the
// store and meta paths. Otherwise the oversized echoed key overflows the reply buffer.
TEST_F(MCParserTest, OversizedKeyRejected) {
  std::string long_key(251, 'k');

  EXPECT_EQ(MemcacheParser::PARSE_ERROR, Parse(absl::StrCat("get ", long_key, "\r\n")));
  EXPECT_EQ(MemcacheParser::PARSE_ERROR, Parse(absl::StrCat("gets ", long_key, "\r\n")));
  EXPECT_EQ(MemcacheParser::PARSE_ERROR, Parse(absl::StrCat("gat 10 ", long_key, "\r\n")));
  EXPECT_EQ(MemcacheParser::PARSE_ERROR, Parse(absl::StrCat("delete ", long_key, "\r\n")));

  // A second oversized key in a multi-key get is rejected too.
  EXPECT_EQ(MemcacheParser::PARSE_ERROR, Parse(absl::StrCat("get ok ", long_key, "\r\n")));

  // A 250-byte key is still accepted.
  std::string max_key(250, 'k');
  EXPECT_EQ(MemcacheParser::OK, Parse(absl::StrCat("get ", max_key, "\r\n")));
  EXPECT_EQ(max_key, cmd_.key());
}

TEST_F(MCParserTest, PendingValueNoEagerAlloc) {
  string value(1 << 20, 'x');
  value.front() = 'F';
  for (string_view header : {"set k 0 0 1048576\r\n", "ms k 1048576\r\n"}) {
    MemcacheParser parser;
    cmn::BackedArguments args;
    MemcacheParser::Command cmd;
    cmd.backed_args = &args;
    uint32_t consumed = 0;

    ASSERT_EQ(MemcacheParser::INPUT_PENDING, parser.Parse(header, &consumed, &cmd));
    EXPECT_LT(args.HeapMemory(), 64u * 1024) << header;

    const char* half_arrived = nullptr;
    for (size_t i = 0; i < value.size(); i += 100'000) {
      ASSERT_EQ(MemcacheParser::INPUT_PENDING,
                parser.Parse(string_view{value}.substr(i, 100'000), &consumed, &cmd));
      if (!half_arrived && 2 * (i + 100'000) >= value.size())
        half_arrived = args.data(0);
    }
    ASSERT_EQ(MemcacheParser::OK, parser.Parse("\r\n", &consumed, &cmd));
    EXPECT_EQ(value, cmd.value()) << header;
    EXPECT_TRUE(args.data(0) == half_arrived) << header;
    EXPECT_EQ(value.size() + 3, args.HeapMemory()) << header;  // "k\0" + value + '\0'
  }
}

// A line holds at most max_args tokens and is never longer than such a line can be.
TEST_F(MCParserTest, LineLimits) {
  MemcacheParser parser(UINT32_MAX, /*max_args=*/4);

  EXPECT_EQ(MemcacheParser::INPUT_PENDING, parser.Parse("get a b", &consumed_, &cmd_));
  EXPECT_EQ(MemcacheParser::OK, parser.Parse(" c\r\n", &consumed_, &cmd_));
  EXPECT_THAT(ToArgs(), ElementsAre("a", "b", "c"));
  EXPECT_EQ(MemcacheParser::LINE_TOO_LONG, parser.Parse("get a b c d\r\n", &consumed_, &cmd_));

  // Data pipelined after a line does not count.
  EXPECT_EQ(MemcacheParser::OK, parser.Parse("get a\r\n" + string(2000, 'x'), &consumed_, &cmd_));

  // A line without '\n' may grow up to 4 * (250 + 1) bytes.
  EXPECT_EQ(MemcacheParser::INPUT_PENDING,
            parser.Parse("get " + string(1000, 'a'), &consumed_, &cmd_));
  EXPECT_EQ(MemcacheParser::LINE_TOO_LONG, parser.Parse("a", &consumed_, &cmd_));
}

}  // namespace facade
