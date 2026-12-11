// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/server_family.h"

#include <absl/cleanup/cleanup.h>
#include <absl/flags/flag.h>
#include <absl/strings/match.h>
#include <gtest/gtest-spi.h>

#include <chrono>
#include <cstdlib>

#include "absl/strings/str_cat.h"
#include "base/flags.h"
#include "base/gtest.h"
#include "base/logging.h"
#include "common/heap_size.h"
#include "core/json/json_object.h"
#include "facade/facade_test.h"
#include "facade/socket_utils.h"
#include "server/namespaces.h"
#include "server/test_utils.h"
#include "util/accept_server.h"
#include "util/http/http_handler.h"

using namespace testing;
using namespace std;
using namespace util;
using namespace boost;

ABSL_DECLARE_FLAG(string, cluster_mode);
ABSL_DECLARE_FLAG(string, requirepass);
ABSL_DECLARE_FLAG(bool, tls);
ABSL_DECLARE_FLAG(string, tls_ca_cert_file);
ABSL_DECLARE_FLAG(string, tls_ca_cert_dir);
ABSL_DECLARE_FLAG(bool, auth_validate);
ABSL_DECLARE_FLAG(string, auth_validate_url);

namespace dfly {

TEST(InfoReplyTest, FieldsAndSubfields) {
  const InfoReply info(
      string{"# Stats\r\n\r\nprefixed_count:99\r\ncount:12\r\n"
             "negative:-2\r\nzero:0\r\nempty:\r\naddress:host:6379\r\n"
             "cmdstat_getex:calls=99\r\n"
             "cmdstat_get:failed_calls=8,calls=17,usec=2\r\n"
             "module:name=search\r\nmodule:name=json\r\nlast:42"});
  EXPECT_EQ(info.GetInt("count"), 12);
  EXPECT_EQ(info.GetInt("negative"), -2);
  EXPECT_EQ(info.GetInt("zero"), 0);
  EXPECT_EQ(info.GetInt("last"), 42);
  EXPECT_EQ(info.Find("empty"), "");
  EXPECT_EQ(info.Find("address"), "host:6379");
  EXPECT_FALSE(info.Find("missing"));
  EXPECT_FALSE(info.Find("ount"));
  EXPECT_EQ(info.GetInt("cmdstat_get", "calls"), 17);
}

TEST(InfoReplyTest, ReportsInvalidInput) {
  EXPECT_NONFATAL_FAILURE(InfoReply("broken\r\n"), "Malformed INFO field");
  EXPECT_NONFATAL_FAILURE(InfoReply(":12\r\n"), "Malformed INFO field");
  const InfoReply repeated("count:1\r\ncount:2\r\n");
  EXPECT_NONFATAL_FAILURE(repeated.GetInt("count"), "Ambiguous INFO field");

  const InfoReply info(
      "count:12oops\r\nempty:\r\noverflow:9223372036854775808\r\n"
      "cmdstat_get:failed_calls=8\r\ncmdstat_set:calls=17\r\n"
      "duplicate:calls=1,calls=2\r\n");
  EXPECT_NONFATAL_FAILURE(info.GetInt("missing"), "Missing INFO field");
  EXPECT_NONFATAL_FAILURE(info.GetInt("count"), "Invalid INFO integer");
  EXPECT_NONFATAL_FAILURE(info.GetInt("empty"), "Invalid INFO integer");
  EXPECT_NONFATAL_FAILURE(info.GetInt("overflow"), "Invalid INFO integer");
  EXPECT_NONFATAL_FAILURE(info.GetInt("cmdstat_get", "calls"), "Missing INFO subfield");
  EXPECT_NONFATAL_FAILURE(info.GetInt("duplicate", "calls"), "Duplicate INFO subfield");
}

namespace {
class ServerFamilyTest : public BaseFamilyTest {};
}  // namespace

#ifdef __linux__
TEST_F(ServerFamilyTest, ReadTcpInfo) {
  // Create a TCP socket
  int sockfd = socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GT(sockfd, 0) << "Failed to create socket";

  // We'll create a socket in LISTEN state
  struct sockaddr_in server_addr;
  memset(&server_addr, 0, sizeof(server_addr));
  server_addr.sin_family = AF_INET;
  server_addr.sin_addr.s_addr = INADDR_ANY;
  server_addr.sin_port = 0;  // Let the system choose a free port

  // Bind to the port
  ASSERT_EQ(::bind(sockfd, (struct sockaddr*)&server_addr, sizeof(server_addr)), 0)
      << "Failed to bind socket: " << strerror(errno);

  // Start listening
  ASSERT_EQ(listen(sockfd, 1), 0) << "Failed to listen on socket: " << strerror(errno);

  // Get socket info
  std::string socket_info = GetSocketInfo(sockfd);
  std::cout << "Socket info for valid socket: " << socket_info << std::endl;
  EXPECT_FALSE(socket_info.empty()) << "Socket info should not be empty";

  // The socket info should contain some recognizable patterns
  // For a listening socket, it should contain information about the local address
  EXPECT_NE(socket_info.find("State: LISTEN"), std::string::npos)
      << "Socket info doesn't contain expected local address pattern";

  // Close the socket
  close(sockfd);

  // Test invalid socket
  socket_info = GetSocketInfo(-1);
  EXPECT_EQ(socket_info, "invalid socket");
}

TEST_F(ServerFamilyTest, GetTcpSocketInfoIPv6) {
  // Create an IPv6 TCP socket
  int sockfd = socket(AF_INET6, SOCK_STREAM, 0);
  ASSERT_GT(sockfd, 0) << "Failed to create IPv6 socket";

  // We'll create a socket in LISTEN state
  struct sockaddr_in6 server_addr;
  memset(&server_addr, 0, sizeof(server_addr));
  server_addr.sin6_family = AF_INET6;
  server_addr.sin6_addr = in6addr_any;
  server_addr.sin6_port = 0;  // Let the system choose a free port

  // Bind to the port
  ASSERT_EQ(::bind(sockfd, (struct sockaddr*)&server_addr, sizeof(server_addr)), 0)
      << "Failed to bind IPv6 socket: " << strerror(errno);

  // Start listening
  ASSERT_EQ(listen(sockfd, 1), 0) << "Failed to listen on IPv6 socket: " << strerror(errno);

  // Get socket info
  std::string socket_info = GetSocketInfo(sockfd);
  std::cout << "Socket info for valid IPv6 socket: " << socket_info << std::endl;
  EXPECT_FALSE(socket_info.empty()) << "IPv6 socket info should not be empty";

  // The socket info should contain some recognizable patterns
  // For a listening IPv6 socket, it should contain information about the local address
  EXPECT_NE(socket_info.find("State: LISTEN"), std::string::npos)
      << "IPv6 socket info doesn't contain expected LISTEN state";

  // If IPv6 support works correctly, the socket info should indicate an IPv6 address format
  EXPECT_NE(socket_info.find("Local: ["), std::string::npos)
      << "IPv6 socket info doesn't use IPv6 address format";

  // Close the socket
  close(sockfd);
}
#endif

TEST_F(ServerFamilyTest, SlowLogTruncation) {
  auto resp = Run({"config", "set", "slowlog_max_len", "3"});
  EXPECT_THAT(resp.GetString(), "OK");
  resp = Run({"config", "set", "slowlog_log_slower_than", "0"});
  EXPECT_THAT(resp.GetString(), "OK");

  // Test args count truncation: 32 args (no truncation) vs 33 args (truncated)
  std::vector<std::string> cmd_args = {"LPUSH", "mykey"};
  for (int i = 1; i <= 30; ++i) {
    cmd_args.push_back(std::to_string(i));
  }
  resp = Run(absl::Span<std::string>(cmd_args));
  EXPECT_THAT(resp.GetInt(), 30);
  resp = Run({"slowlog", "get"});
  auto slowlog = resp.GetVec();
  EXPECT_THAT(slowlog[0].GetVec()[3].GetVec(), ElementsAreArray(cmd_args));

  cmd_args.push_back("31");
  resp = Run(absl::Span<std::string>(cmd_args));
  EXPECT_THAT(resp.GetInt(), 61);
  resp = Run({"slowlog", "get"});
  slowlog = resp.GetVec();
  auto commands = slowlog[0].GetVec()[3].GetVec();
  EXPECT_THAT(commands.size(), 32);
  EXPECT_THAT(commands[31].GetString(), "... (2 more arguments)");

  // Test args length truncation: 128 bytes (no truncation) vs 129 bytes (truncated)
  std::string at_limit = std::string(128, 'A');
  resp = Run({"lpush", "key1", at_limit});
  resp = Run({"slowlog", "get"});
  slowlog = resp.GetVec();
  EXPECT_THAT(slowlog[0].GetVec()[3].GetVec()[2].GetString(), at_limit);

  std::string over_limit = std::string(129, 'A');
  resp = Run({"lpush", "key2", over_limit});
  resp = Run({"slowlog", "get"});
  slowlog = resp.GetVec();
  auto truncated = slowlog[0].GetVec()[3].GetVec()[2].GetString();
  EXPECT_THAT(truncated, std::string(110, 'A') + "... (1 more bytes)");
}

TEST_F(ServerFamilyTest, SlowLogMaxLengthZero) {
  auto resp = Run({"config", "set", "slowlog_max_len", "0"});
  EXPECT_THAT(resp.GetString(), "OK");
  resp = Run({"config", "set", "slowlog_log_slower_than", "0"});
  EXPECT_THAT(resp.GetString(), "OK");
  Run({"slowlog", "reset"});

  // issue an arbitrary command
  resp = Run({"set", "foo", "bar"});
  EXPECT_THAT(resp.GetString(), "OK");
  resp = Run({"slowlog", "get"});

  // slowlog should be empty since max_len is 0
  EXPECT_THAT(resp.GetVec().size(), 0);
}

TEST_F(ServerFamilyTest, SlowLogGetLen) {
  auto resp = Run({"config", "set", "slowlog_max_len", "20"});
  EXPECT_THAT(resp.GetString(), "OK");
  resp = Run({"config", "set", "slowlog_log_slower_than", "0"});
  EXPECT_THAT(resp.GetString(), "OK");
  Run({"slowlog", "reset"});

  for (int i = 1; i <= 15; ++i) {
    resp = Run({"lpush", "mykey", std::to_string(i)});
    EXPECT_THAT(resp.GetInt(), i);
  }
  Run({"config", "set", "slowlog_log_slower_than", "-1"});
  const auto slowlog_length = Run({"slowlog", "len"}).GetInt();
  EXPECT_GT(slowlog_length, 10);

  // Test GET without a count - returns 10 entries by default
  resp = Run({"slowlog", "get"});
  EXPECT_THAT(resp.GetVec().size(), 10);

  // Test GET with a positive count - returns the requested number of entries
  resp = Run({"slowlog", "get", "3"});
  EXPECT_THAT(resp.GetVec().size(), 3);

  // Test GET 0 - returns empty
  resp = Run({"slowlog", "get", "0"});
  EXPECT_THAT(resp.GetVec().size(), 0);

  // Test GET -1 - returns all entries
  resp = Run({"slowlog", "get", "-1"});
  EXPECT_THAT(resp.GetVec().size(), slowlog_length);

  // Test GET < -1 - returns error
  resp = Run({"slowlog", "get", "-2"});
  EXPECT_THAT(resp.GetString(), "ERR count should be greater than or equal to -1");
}

TEST_F(ServerFamilyTest, SlowLogLen) {
  auto resp = Run({"config", "set", "slowlog_max_len", "3"});
  EXPECT_THAT(resp.GetString(), "OK");
  resp = Run({"config", "set", "slowlog_log_slower_than", "0"});
  EXPECT_THAT(resp.GetString(), "OK");
  Run({"slowlog", "reset"});

  for (int i = 1; i < 4; ++i) {
    resp = Run({"lpush", "mykey", std::to_string(i)});
    EXPECT_THAT(resp.GetInt(), i);
  }

  resp = Run({"slowlog", "len"});
  EXPECT_THAT(resp.GetInt(), 3);
}

TEST_F(ServerFamilyTest, SlowLogMinusOneDisabled) {
  auto resp = Run({"config", "set", "slowlog_max_len", "3"});
  EXPECT_THAT(resp.GetString(), "OK");
  resp = Run({"config", "set", "slowlog_log_slower_than", "-1"});
  EXPECT_THAT(resp.GetString(), "OK");
  Run({"slowlog", "reset"});

  // issue some commands
  for (int i = 1; i < 4; ++i) {
    resp = Run({"lpush", "mykey", std::to_string(i)});
    EXPECT_THAT(resp.GetInt(), i);
  }

  // slowlog is still empty
  resp = Run({"slowlog", "get"});
  EXPECT_THAT(resp.GetVec().size(), 0);
  resp = Run({"slowlog", "len"});
  EXPECT_THAT(resp.GetInt(), 0);
}

// Test how slowlog captures additional information about heavy commands
TEST_F(ServerFamilyTest, SlowLogExecEval) {
  constexpr char kShard0Key[] = "b";
  constexpr char kShard1Key[] = "x";
  constexpr char kShard1AltKey[] = "y";

  Run({"config", "set", "slowlog_max_len", "20"});
  Run({"config", "set", "slowlog_log_slower_than", "0"});

  // Run EXEC
  {
    Run({"multi"});
    Run({"set", kShard1Key, "ok"});
    Run({"set", kShard0Key, "ok"});
    Run({"get", kShard1AltKey});
    Run({"exec"});
  }

  // Run EVAL
  {
    const std::string_view script = R"(
for i, key in ipairs(KEYS) do
  redis.call('GET', key)
end
for i, key in ipairs(KEYS) do
  redis.call('SET', key, 'some-data')
end
return 'OK';
    )";
    auto resp = Run({"EVAL", script, "3", kShard1Key, kShard0Key, kShard1AltKey, kShard0Key});
    EXPECT_EQ(resp, "OK");
  }

  size_t found = 0;
  auto resp = Run({"slowlog", "get"});
  for (const auto& entry : resp.GetVec()) {
    const auto& args = entry.GetVec()[3].GetVec();
    if (args[0] == "EXEC") {
      EXPECT_THAT(args, ElementsAreArray({"EXEC", "num_cmds: 3", "is_write: 1"}));
      found++;
    } else if (args[0] == "EVAL") {
      const auto sha = "41e84cf7973712deda6c1737a69bd1365eeb060f";
      EXPECT_THAT(args, ElementsAreArray({"EVAL", sha, "num_cmds: 6", "slow_cmds: 6", "tx_mode: 2",
                                          "tx_shards: 2", "is_write: 1", "lock_tags: 3", "3",
                                          kShard1Key, kShard0Key, kShard1AltKey, kShard0Key}));
      found++;
    }
  }

  EXPECT_EQ(found, 2);
}

TEST_F(ServerFamilyTest, ClientPause) {
  auto start = absl::Now();
  Run({"CLIENT", "PAUSE", "50"});

  Run({"get", "key"});
  EXPECT_GT((absl::Now() - start), absl::Milliseconds(50));

  start = absl::Now();

  Run({"CLIENT", "PAUSE", "50", "WRITE"});

  auto get_start = absl::Now();
  Run({"get", "key"});
  EXPECT_LT((absl::Now() - get_start), absl::Milliseconds(50));
  Run({"set", "key", "value2"});
  EXPECT_GT((absl::Now() - start), absl::Milliseconds(50));

  // EVAL is not journaled, but EXEC of a queued writable script must still be held.
  Run("writer", {"multi"});
  Run("writer", {"eval", "return redis.call('set', KEYS[1], 'v')", "1", "key"});
  start = absl::Now();
  Run({"CLIENT", "PAUSE", "50", "WRITE"});
  Run("writer", {"exec"});
  EXPECT_GT((absl::Now() - start), absl::Milliseconds(50));
}

TEST_F(ServerFamilyTest, AwakenedBlockedCommandUnderPauseQueueStallBug8326) {
  RespExpr blpop_resp;
  auto fb_blpop = pp_->at(1)->LaunchFiber(Launch::dispatch,
                                          [&] { blpop_resp = Run("id1", {"blpop", "l", "0"}); });

  WaitUntilCondition([&] { return IsConnBlocked("id1"); });

  // Install CLIENT PAUSE WRITE.
  Run({"CLIENT", "PAUSE", "10000", "WRITE"});

  // A write via privileged connection wakes the blocked BLPOP,
  // which parks in WaitOnWatch behind the pause on thread 1.
  EXPECT_THAT(RunPrivileged({"rpush", "l", "a"}), IntArg(1));

  // Verify that an admin/privileged read does not hang on the shard queue behind the parked BLPOP.
  EXPECT_THAT(RunPrivileged({"llen", "l"}), IntArg(1));

  // Also verify that a read from a normal connection (allowed under CLIENT PAUSE WRITE) does not
  // hang.
  EXPECT_THAT(Run("id2", {"llen", "l"}), IntArg(1));

  // Lift the pause.
  EXPECT_THAT(RunPrivileged({"CLIENT", "UNPAUSE"}), "OK");

  fb_blpop.Join();
  EXPECT_THAT(blpop_resp.GetVec(), ElementsAre("l", "a"));
  EXPECT_THAT(RunPrivileged({"llen", "l"}), IntArg(0));
}

TEST_F(ServerFamilyTest, ClientListAccepted) {
  const std::vector<std::vector<std::string>> ok = {
      {"CLIENT", "LIST"},
      {"CLIENT", "LIST", "TYPE", "normal"},
      {"CLIENT", "LIST", "TYPE", "master"},
      {"CLIENT", "LIST", "TYPE", "replica"},
      {"CLIENT", "LIST", "TYPE", "slave"},
      {"CLIENT", "LIST", "TYPE", "pubsub"},
      {"CLIENT", "LIST", "ID", "1"},
      {"CLIENT", "LIST", "ID", "1", "2", "3"},
  };
  for (const auto& args : ok) {
    EXPECT_THAT(Run(args).GetString(), "") << absl::StrJoin(args, " ");
  }
}

TEST_F(ServerFamilyTest, ClientListRejected) {
  const std::vector<std::pair<std::vector<std::string>, std::string>> bad = {
      {{"CLIENT", "LIST", "TYPE", "bogus"}, "Unknown client type 'bogus'"},
      {{"CLIENT", "LIST", "TYPE"}, "syntax error"},
      {{"CLIENT", "LIST", "ID"}, "syntax error"},
      {{"CLIENT", "LIST", "ID", "abc"}, "Invalid client ID"},
      {{"CLIENT", "LIST", "TYPE", "normal", "ID", "1"}, "syntax error"},
      {{"CLIENT", "LIST", "TYPE", "normal", "ID", "abc"}, "syntax error"},
      {{"CLIENT", "LIST", "FOO"}, "syntax error"},
  };
  for (const auto& [args, msg] : bad) {
    EXPECT_THAT(Run(args), ErrArg(msg)) << absl::StrJoin(args, " ");
  }
}

TEST_F(ServerFamilyTest, ClientKillRejected) {
  const std::vector<std::pair<std::vector<std::string>, std::string>> bad = {
      {{"CLIENT", "KILL"}, "wrong number of arguments for 'client|kill' command"},
      {{"CLIENT", "KILL", "1.2.3.4:5"}, "No such client"},
      {{"CLIENT", "KILL", "TYPE"}, "No such client"},
      {{"CLIENT", "KILL", "FOO", "bar"}, "syntax error"},
      {{"CLIENT", "KILL", "TYPE", "normal", "USER"}, "syntax error"},
      {{"CLIENT", "KILL", "SKIPME", "maybe"}, "syntax error"},
      {{"CLIENT", "KILL", "ID", "0"}, "client-id should be greater than 0"},
      {{"CLIENT", "KILL", "ID", "-1"}, "client-id should be greater than 0"},
      {{"CLIENT", "KILL", "ID", "+5"}, "client-id should be greater than 0"},
      {{"CLIENT", "KILL", "TYPE", "bogus", "TYPE", "normal"}, "Unknown client type 'bogus'"},
      {{"CLIENT", "KILL", "USER", "nosuchuser", "MAXAGE", "0"}, "No such user 'nosuchuser'"},
      {{"CLIENT", "KILL", "MAXAGE", "-1"}, "maxage should be greater than 0"},
      {{"CLIENT", "KILL", "MAXAGE", "abc"}, "maxage is not an integer or out of range"},
  };
  for (const auto& [args, msg] : bad) {
    EXPECT_THAT(Run(args), ErrArg(msg)) << absl::StrJoin(args, " ");
  }

  // Error stats keys must not grow with user input.
  const string errorstats = Run({"INFO", "ERRORSTATS"}).GetString();
  EXPECT_THAT(errorstats, Not(HasSubstr("nosuchuser")));
  EXPECT_THAT(errorstats, Not(HasSubstr("bogus")));
}

// The fixture has no listeners, so only the caller itself can match.
TEST_F(ServerFamilyTest, ClientKillSelf) {
  TestInitAclFam();
  const string id = absl::StrCat(*Run({"CLIENT", "ID"}).GetInt());
  auto kill = [&](std::vector<std::string> args) {
    args.insert(args.begin(), {"CLIENT", "KILL"});
    return Run(args);
  };

  EXPECT_THAT(kill({"ID", id}), IntArg(0));
  EXPECT_THAT(kill({"SKIPME", "yes"}), IntArg(0));
  EXPECT_THAT(kill({"ID", absl::StrCat(stoll(id) + (int64_t{1} << 32)), "SKIPME", "no"}),
              IntArg(0));
  const std::vector<std::vector<std::string>> mismatches = {
      {"MAXAGE", "100000"},
      {"TYPE", "normal", "USER", "default", "ADDR", "", "LADDR", "1.2.3.4:5"},
  };
  for (const auto& mismatch : mismatches) {
    std::vector<std::string> args = {"ID", id, "SKIPME", "no"};
    args.insert(args.end(), mismatch.begin(), mismatch.end());
    EXPECT_THAT(kill(args), IntArg(0)) << absl::StrJoin(args, " ");
  }
  EXPECT_THAT(kill({"TYPE", "normal", "USER", "default", "ADDR", "", "SKIPME", "no", "ID", id}),
              IntArg(1));
  EXPECT_THAT(kill({"ID", "999999", "ID", id, "SKIPME", "no"}), IntArg(1));
}

TEST_F(ServerFamilyTest, ClientKillMasterLink) {
  TestInitAclFam();
  EXPECT_THAT(Run({"CLIENT", "KILL", "TYPE", "master"}), IntArg(0));

  // Unlike REPLICAOF, Replicate keeps the link to an unreachable master; .onion is never resolved.
  pp_->at(0)->Await(
      [&] { service_->server_family().replication_family().Replicate("x.onion", "1"); });
  const string row = Run({"CLIENT", "LIST", "TYPE", "master"}).GetString();
  ASSERT_THAT(row, StartsWith("id="));
  const string id = row.substr(3, row.find(' ') - 3);
  EXPECT_EQ(Run({"CLIENT", "LIST", "ID", "999999"}).GetString(), "");
  auto kill = [&](std::vector<std::string> args) {
    args.insert(args.begin(), {"CLIENT", "KILL"});
    return Run(args);
  };

  EXPECT_THAT(kill({"TYPE", "master"}), ErrArg("Cannot kill master link; use REPLICAOF NO ONE"));
  EXPECT_THAT(kill({"ID", id}), ErrArg("Cannot kill master link; use REPLICAOF NO ONE"));
  EXPECT_THAT(kill({"TYPE", "master", "ADDR", "x.onion:1"}), ErrArg("Cannot kill master link"));
  EXPECT_THAT(kill({"ADDR", "x.onion:1"}), IntArg(0));
  EXPECT_THAT(kill({"TYPE", "master", "USER", "default"}), IntArg(0));
  EXPECT_THAT(kill({"TYPE", "master", "ID", "999999"}), IntArg(0));
  EXPECT_THAT(kill({"TYPE", "master", "ADDR", "1.2.3.4:5"}), IntArg(0));
  EXPECT_THAT(kill({"TYPE", "master", "MAXAGE", "9223372036854775807"}), IntArg(0));
  EXPECT_THAT(kill({"ID", id, "LADDR", "1.2.3.4:5"}), IntArg(0));
  EXPECT_THAT(kill({"ID", id, "TYPE", "normal"}), IntArg(0));
  EXPECT_THAT(kill({"ID", absl::StrCat(stoll(id) + (int64_t{1} << 32))}), IntArg(0));
}

TEST_F(ServerFamilyTest, ClientInfoSingleDbField) {
  const string info = Run({"CLIENT", "INFO"}).GetString();
  // Regression: "db=" used to be emitted twice (FormatClientInfo + a redundant append).
  size_t count = 0;
  for (size_t pos = info.find(" db="); pos != string::npos; pos = info.find(" db=", pos + 1))
    ++count;
  EXPECT_EQ(count, 1u) << info;
  // CLIENT INFO returns a single line with no trailing newline (unlike CLIENT LIST).
  EXPECT_FALSE(absl::EndsWith(info, "\r\n")) << info;

  // A connection without flags shows N.
  EXPECT_THAT(info, HasSubstr(" flags=N "));

  // RESP3 sends a verbatim string, and t marks a tracking connection.
  Run({"HELLO", "3"});
  Run({"CLIENT", "TRACKING", "ON"});
  auto resp = Run({"CLIENT", "INFO"});
  EXPECT_THAT(resp, ArgType(RespExpr::VERB));
  EXPECT_THAT(resp.GetString(), HasSubstr(" flags=t "));
}

TEST_F(ServerFamilyTest, ClientTrackingOnAndOff) {
  // case 1. can't use the feature for resp2
  auto resp = Run({"CLIENT", "TRACKING", "ON"});
  EXPECT_THAT(resp.GetString(),
              "ERR Client tracking is currently not supported for RESP2. Please use RESP3.");

  // case 2. allows when resp3 is used
  Run({"HELLO", "3"});
  resp = Run({"CLIENT", "TRACKING", "ON"});
  EXPECT_THAT(resp.GetString(), "OK");

  resp = Run({"CLIENT", "CACHING", "YES"});
  EXPECT_THAT(
      resp, ErrArg("ERR CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode"));

  resp = Run({"CLIENT", "CACHING", "NO"});
  EXPECT_THAT(
      resp, ErrArg("ERR CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode"));

  // case 3. turn off client tracking
  resp = Run({"CLIENT", "TRACKING", "OFF"});
  EXPECT_THAT(resp.GetString(), "OK");

  resp = Run({"CLIENT", "CACHING", "YES"});
  EXPECT_THAT(
      resp,
      ErrArg("CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or "
             "OPTOUT mode enabled"));
}

TEST_F(ServerFamilyTest, ToggleTrackingOnAndOff) {
  Run("HELLO 3");
  // seq = 0
  auto resp = Run("CLIENT TRACKING ON OPTIN");
  // seq = 1
  EXPECT_THAT(resp.GetString(), "OK");

  resp = Run("CLIENT CACHING YES");
  // seq = 2, caching = 1
  EXPECT_THAT(resp.GetString(), "OK");

  resp = Run("CLIENT TRACKING OFF");
  resp = Run("CLIENT TRACKING ON OPTIN");
  // seq = 3, caching = 1
  EXPECT_THAT(resp.GetString(), "OK");
  // seq(3) != (caching(1) + 1)
  resp = Run("GET foo");
  resp = Run("SET foo tmp");
  EXPECT_THAT(resp.GetString(), "OK");

  EXPECT_EQ(InvalidationMessagesLen("IO0"), 0);
}

TEST_F(ServerFamilyTest, ClientTrackingInfo) {
  auto tracking_info = [](auto&&... flags) {
    return RespElementsAre("flags", RespElementsAre(flags...), "redirect", _, "prefixes",
                           ArrLen(0));
  };

  // Allowed in RESP2 as well.
  auto resp = Run("CLIENT TRACKINGINFO");
  EXPECT_THAT(resp, tracking_info("off"));
  EXPECT_THAT(resp.GetVec()[3], IntArg(-1));

  EXPECT_THAT(Run("CLIENT TRACKINGINFO foo"), ErrArg("syntax error"));

  Run("HELLO 3");
  Run("CLIENT TRACKING ON");
  resp = Run("CLIENT TRACKINGINFO");
  EXPECT_THAT(resp, tracking_info("on"));
  EXPECT_THAT(resp.GetVec()[3], IntArg(0));

  Run("CLIENT TRACKING ON OPTIN NOLOOP");
  EXPECT_THAT(Run("CLIENT TRACKINGINFO"), tracking_info("on", "optin", "noloop"));

  Run("CLIENT TRACKING ON OPTIN");
  EXPECT_THAT(Run("CLIENT TRACKINGINFO"), tracking_info("on", "optin"));

  // CACHING YES applies only to the next command.
  Run("CLIENT CACHING YES");
  EXPECT_THAT(Run("CLIENT TRACKINGINFO"), tracking_info("on", "optin", "caching-yes"));
  EXPECT_THAT(Run("CLIENT TRACKINGINFO"), tracking_info("on", "optin"));

  Run("CLIENT TRACKING ON OPTOUT");
  EXPECT_THAT(Run("CLIENT TRACKINGINFO"), tracking_info("on", "optout"));
  Run("CLIENT CACHING NO");
  EXPECT_THAT(Run("CLIENT TRACKINGINFO"), tracking_info("on", "optout", "caching-no"));
  EXPECT_THAT(Run("CLIENT TRACKINGINFO"), tracking_info("on", "optout"));

  Run("CLIENT TRACKING OFF");
  resp = Run("CLIENT TRACKINGINFO");
  EXPECT_THAT(resp, tracking_info("off"));
  EXPECT_THAT(resp.GetVec()[3], IntArg(-1));
}

TEST_F(ServerFamilyTest, ClientTrackingReadKey) {
  // case 1. only read the keys doesn't trigger any notification.
  Run({"HELLO", "3"});
  Run({"CLIENT", "TRACKING", "ON"});

  Run({"SET", "FOO", "10"});
  Run({"GET", "FOO"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 0);

  Run({"GET", "BAR"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 0);
}

// Expiry deletes the entry through a key view that points into the entry itself. The tracking
// invalidation must not read that key after the entry has been erased.
TEST_F(ServerFamilyTest, ClientTrackingExpiredKey) {
  Run({"HELLO", "3"});
  Run({"CLIENT", "TRACKING", "ON"});

  // Counted on IO0's thread, after an invalidation the heartbeat may have dispatched there.
  auto received = [&] { return pp_->at(0)->Await([&] { return InvalidationMessagesLen("IO0"); }); };

  Run({"SET", "FOO", "10", "PX", "10"});
  Run({"GET", "FOO"});
  AdvanceTime(20);

  EXPECT_THAT(Run({"GET", "FOO"}), ArgType(RespExpr::NIL));
  ASSERT_EQ(received(), 1u);
  EXPECT_EQ(GetInvalidationMessage("IO0", 0).key, "FOO");

  // Active expiry sends the invalidation too, with no later command on the key.
  Run({"SET", "BAR", "10", "PX", "10"});
  Run({"GET", "BAR"});
  AdvanceTime(20);

  // Up to ~100 heartbeats at the default hz=100.
  for (unsigned i = 0; i < 100 && received() < 2; ++i)
    ThisFiber::SleepFor(chrono::milliseconds(10));
  ASSERT_EQ(received(), 2u);
  EXPECT_EQ(GetInvalidationMessage("IO0", 1).key, "BAR");
}

// Reads of missing keys must not grow the tracking table past its limit.
TEST_F(ServerFamilyTest, ClientTrackingTableMaxKeys) {
  // By default, the estimated memory of the table is limited to ~10% of maxmemory.
  const size_t kShardBudget = 1000;
  max_memory_limit = kShardBudget * shard_set->size() * 10;
  const size_t kTableBudget = kShardBudget * shard_set->size();
  auto stats = [&](std::string_view ns = "") {
    return service_->server_family()
        .GetMetrics(&namespaces->GetOrInsert(ns), MetricsCollectOpts{})
        .events;
  };

  Run({"HELLO", "3"});
  Run({"CLIENT", "TRACKING", "ON"});
  const unsigned kKeys = 200;
  for (unsigned i = 0; i < kKeys; ++i)
    Run({"GET", absl::StrCat("miss:", i)});

  const size_t evicted = stats().tracking_evicted_keys;
  EXPECT_GT(evicted, 0u);
  EXPECT_LE(stats().tracking_keys_conn_mem, kTableBudget);
  EXPECT_EQ(stats().tracking_keys + evicted, kKeys);

  // The evicted keys are invalidated, as the client can no longer learn about their changes.
  auto received = [&] { return pp_->at(0)->Await([&] { return InvalidationMessagesLen("IO0"); }); };
  ExpectConditionWithinTimeout([&] { return received() == evicted; });

  // Every key ages out, the first ones too.
  absl::flat_hash_set<std::string> invalidated;
  for (size_t i = 0; i < evicted; ++i)
    invalidated.insert(GetInvalidationMessage("IO0", i).key);
  for (unsigned i = 0; i < 20; ++i)
    EXPECT_TRUE(invalidated.contains(absl::StrCat("miss:", i))) << i;

  // Multi-key reads stay within the limit.
  for (unsigned i = 0; i < kKeys; i += 3) {
    Run({"MGET", absl::StrCat("batch:", i), absl::StrCat("batch:", i + 1),
         absl::StrCat("batch:", i + 2)});
    ASSERT_LE(stats().tracking_keys_conn_mem, kTableBudget) << i;
  }

  // A lowered limit is reached by the heartbeat, with no further tracked reads.
  absl::FlagSaver fs;
  EXPECT_THAT(Run({"CONFIG", "SET", "tracking_table_max_keys", "-2"}), ErrArg("ERR"));
  Run({"CONFIG", "SET", "tracking_table_max_keys", "0"});
  for (unsigned i = 0; i < 50; ++i)
    Run({"GET", absl::StrCat("fixed:", i)});

  // Clients of a tracked key take memory too.
  const size_t mem = stats().tracking_keys_conn_mem;
  Run("hot", {"HELLO", "3"});
  Run("hot", {"CLIENT", "TRACKING", "ON"});
  Run("hot", {"GET", "fixed:0"});
  EXPECT_GE(stats().tracking_keys_conn_mem, mem + sizeof(facade::ConnectionRef));

  // Including the tables of other namespaces.
  namespace_ = "ns1";
  Run("tenant", {"HELLO", "3"});
  Run("tenant", {"CLIENT", "TRACKING", "ON"});
  for (unsigned i = 0; i < 50; ++i)
    Run("tenant", {"GET", absl::StrCat("tenant:", i)});
  namespace_ = "";
  EXPECT_EQ(stats("ns1").tracking_keys, 50u);

  // The namespaces share the limit.
  const size_t kLimit = 2 * shard_set->size();
  Run({"CONFIG", "SET", "tracking_table_max_keys", absl::StrCat(kLimit)});
  ExpectConditionWithinTimeout(
      [&] { return stats().tracking_keys + stats("ns1").tracking_keys <= kLimit; });

  // A read does not drop its own key, though the table is full.
  Run({"GET", "own"});
  Run({"GET", "own"});
  ThisFiber::SleepFor(chrono::milliseconds(50));
  for (size_t i = 0; i < received(); ++i)
    EXPECT_NE(GetInvalidationMessage("IO0", i).key, "own");
}

TEST_F(ServerFamilyTest, ClientTrackingOptin) {
  Run({"HELLO", "3"});
  Run({"CLIENT", "TRACKING", "ON", "OPTIN"});

  Run({"GET", "FOO"});
  Run({"SET", "FOO", "10"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 0);
  Run({"GET", "FOO"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 0);

  Run({"CLIENT", "CACHING", "YES"});
  // Start tracking once
  Run({"GET", "FOO"});
  Run({"SET", "FOO", "20"});
  Run({"GET", "FOO"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 1);

  Run({"GET", "BAR"});
  Run({"SET", "BAR", "20"});
  Run({"GET", "BAR"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 1);

  // Start tracking once
  Run({"CLIENT", "CACHING", "YES"});
  Run({"GET", "BAR"});
  Run({"SET", "BAR", "20"});
  Run({"GET", "BAR"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 2);
}

TEST_F(ServerFamilyTest, ClientTrackingMulti) {
  Run({"HELLO", "3"});
  Run({"CLIENT", "TRACKING", "ON"});
  Run({"MULTI"});
  Run({"GET", "FOO"});
  Run({"SET", "TMP", "10"});
  Run({"GET", "FOOBAR"});
  Run({"EXEC"});

  Run({"SET", "FOO", "10"});
  Run({"SET", "FOOBAR", "10"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 2);
}

TEST_F(ServerFamilyTest, ClientTrackingCompatibilityMulti) {
  // Compatibility Test, all CLIENT commands should be allowed in MULTI
  Run({"HELLO", "3"});
  Run({"MULTI"});
  auto resp = Run({"CLIENT", "TRACKING", "ON"});
  EXPECT_THAT(resp.GetString(), "QUEUED");
  // Used by sentinel in MULTI/EXEC blocks
  resp = Run({"CLIENT", "KILL", "127.0.0.1:6380"});
  EXPECT_THAT(resp.GetString(), "QUEUED");
  resp = Run({"CLIENT", "SETNAME", "YO"});
  EXPECT_THAT(resp.GetString(), "QUEUED");
  resp = Run({"CLIENT", "GETNAME"});
  EXPECT_THAT(resp.GetString(), "QUEUED");
  Run({"EXEC"});

  Run({"GET", "FOO"});
  Run({"SET", "FOO", "10"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 1);

  Run({"MULTI"});
  resp = Run({"CLIENT", "PAUSE", "0", "WRITE"});
  EXPECT_THAT(resp.GetString(), "QUEUED");
  Run({"EXEC"});
}

TEST_F(ServerFamilyTest, ClientTrackingMultiOptin) {
  Run({"HELLO", "3"});
  // Check stickiness
  Run({"CLIENT", "TRACKING", "ON", "OPTIN"});
  Run({"CLIENT", "CACHING", "YES"});
  Run({"MULTI"});
  Run({"GET", "FOO"});
  Run({"SET", "TMP", "10"});
  Run({"GET", "FOOBAR"});
  Run({"DISCARD"});

  Run({"SET", "FOO", "10"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 0);

  Run({"CLIENT", "CACHING", "YES"});
  Run({"MULTI"});
  Run({"GET", "FOO"});
  Run({"SET", "TMP", "10"});
  Run({"GET", "FOOBAR"});
  Run({"EXEC"});

  Run({"SET", "FOO", "10"});
  Run({"SET", "FOOBAR", "10"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 2);

  // CACHING enclosed in MULTI
  Run({"MULTI"});
  Run({"GET", "TMP"});
  Run({"GET", "TMP_TMP"});
  Run({"SET", "TMP", "10"});
  Run({"CLIENT", "CACHING", "YES"});
  Run({"GET", "FOO"});
  Run({"GET", "FOOBAR"});
  Run({"EXEC"});

  EXPECT_EQ(InvalidationMessagesLen("IO0"), 2);
  Run({"SET", "TMP", "10"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 2);
  Run({"SET", "FOO", "10"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 3);
  Run({"SET", "FOOBAR", "10"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 4);

  // CACHING enclosed in MULTI, ON/OFF
  Run({"MULTI"});
  Run({"GET", "TMP"});
  Run({"SET", "TMP", "10"});
  Run({"CLIENT", "CACHING", "YES"});
  Run({"GET", "FOO"});
  Run({"GET", "BAR"});
  Run({"EXEC"});

  EXPECT_EQ(InvalidationMessagesLen("IO0"), 4);
  Run({"SET", "FOO", "10"});
  Run({"GET", "FOO"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 5);
  Run({"SET", "BAR", "10"});
  Run({"GET", "BAR"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 6);
}

TEST_F(ServerFamilyTest, ClientTrackingOptout) {
  Run({"HELLO", "3"});
  // Check stickiness
  Run({"CLIENT", "TRACKING", "ON", "OPTOUT"});
  Run({"GET", "FOO"});
  Run({"SET", "FOO", "BAR"});
  Run({"GET", "BAR"});
  Run({"SET", "BAR", "FOO"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 2);

  // Switch off tracking for a single command
  Run({"CLIENT", "CACHING", "NO"});
  Run({"GET", "FOO"});
  Run({"SET", "FOO", "BAR"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 2);
}

TEST_F(ServerFamilyTest, ClientTrackingMultiOptout) {
  Run({"HELLO", "3"});
  // Check stickiness
  Run({"CLIENT", "TRACKING", "ON", "OPTOUT"});

  Run({"MULTI"});
  Run({"GET", "FOO"});
  Run({"SET", "TMP", "10"});
  Run({"GET", "FOOBAR"});
  Run({"EXEC"});

  Run({"SET", "FOO", "10"});
  Run({"SET", "FOOBAR", "10"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 2);

  // CACHING enclosed in MULTI
  Run({"MULTI"});
  Run({"CLIENT", "CACHING", "NO"});
  Run({"GET", "TMP"});
  Run({"GET", "TMP_TMP"});
  Run({"SET", "TMP", "10"});
  Run({"SET", "TMP_TMP", "10"});
  Run({"EXEC"});

  EXPECT_EQ(InvalidationMessagesLen("IO0"), 2);
}

TEST_F(ServerFamilyTest, ClientTrackingUpdateKey) {
  Run({"HELLO", "3"});
  Run({"CLIENT", "TRACKING", "ON"});

  Run({"GET", "FOO"});
  Run({"SET", "FOO", "10"});
  const auto& msg = GetInvalidationMessage("IO0", 0);
  EXPECT_EQ(msg.key, "FOO");

  // make sure invalidation message only gets sent once.
  Run({"GET", "FOO"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 1);

  // update string from another connection
  // need to do another read to re-initialize the tracking of the key.
  Run({"GET", "FOO"});
  pp_->at(1)->Await([&] { return Run({"SET", "FOO", "30"}); });
  pp_->AwaitFiberOnAll([](ProactorBase* pb) {});
  const auto& msg2 = GetInvalidationMessage("IO0", 1);
  EXPECT_EQ(msg2.key, "FOO");

  // case 4. test multi command
  Run({"MGET", "X1", "X2", "X3", "X4", "Y1", "Y2", "Y3", "Y4", "Z1", "Z2", "Z3", "Z4"});
  pp_->at(1)->Await([&] { return Run({"MSET", "X1", "1", "Y3", "2", "Z2", "3", "Z4", "5"}); });
  pp_->AwaitFiberOnAll([](ProactorBase* pb) {});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 6);
  std::vector<std::string_view> keys_invalidated;
  for (unsigned int i = 2; i < 6; ++i)
    keys_invalidated.push_back(GetInvalidationMessage("IO0", i).key);
  ASSERT_THAT(keys_invalidated, UnorderedElementsAre("X1", "Y3", "Z2", "Z4"));

  Run({"FLUSHDB"});
}

TEST_F(ServerFamilyTest, ClientTrackingNoLoop) {
  Run({"HELLO", "3"});
  Run({"CLIENT", "TRACKING", "ON", "NOLOOP"});

  // The connection's own writes, also from a script, send it nothing and stop tracking the key.
  Run({"GET", "FOO"});
  Run({"SET", "FOO", "1"});
  Run({"GET", "FOO"});
  Run({"EVAL", "return redis.call('set', KEYS[1], '2')", "1", "FOO"});
  pp_->at(1)->Await([&] { return Run({"SET", "FOO", "3"}); });
  pp_->AwaitFiberOnAll([](ProactorBase* pb) {});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 0);

  // A write from another connection to a key read again does.
  Run({"GET", "FOO"});
  pp_->at(1)->Await([&] { return Run({"SET", "FOO", "4"}); });
  pp_->AwaitFiberOnAll([](ProactorBase* pb) {});
  ASSERT_EQ(InvalidationMessagesLen("IO0"), 1);
  EXPECT_EQ(GetInvalidationMessage("IO0", 0).key, "FOO");
}

TEST_F(ServerFamilyTest, ClientTrackingDeleteKey) {
  Run({"HELLO", "3"});
  Run({"CLIENT", "TRACKING", "ON"});
  Run({"SET", "FOO", "10"});
  Run({"GET", "FOO"});
  pp_->at(1)->Await([&] { return Run({"DEL", "FOO"}); });
  pp_->AwaitFiberOnAll([](ProactorBase* pb) {});
  EXPECT_EQ(GetInvalidationMessage("IO0", 0).key, "FOO");
}

TEST_F(ServerFamilyTest, ClientTrackingRenameKey) {
  Run({"HELLO", "3"});
  Run({"CLIENT", "TRACKING", "ON"});
  Run({"SET", "FOO", "10"});
  Run({"GET", "FOO"});
  pp_->at(1)->Await([&] { return Run({"RENAME", "FOO", "BAR"}); });
  pp_->AwaitFiberOnAll([](ProactorBase* pb) {});
  EXPECT_EQ(GetInvalidationMessage("IO0", 0).key, "FOO");
}

TEST_F(ServerFamilyTest, ClientTrackingExpireKey) {
  Run({"HELLO", "3"});
  Run({"CLIENT", "TRACKING", "ON"});
  Run({"SET", "C", "10"});
  Run({"GET", "C"});
  Run({"EXPIRE", "C", "1"});
  AdvanceTime(1000);
  auto resp = Run({"GET", "C"});
  EXPECT_THAT(resp, ArgType(RespExpr::NIL));
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 1);
  EXPECT_EQ(GetInvalidationMessage("IO0", 0).key, "C");
}

TEST_F(ServerFamilyTest, ClientTrackingSelectDB) {
  Run({"HELLO", "3"});
  Run({"CLIENT", "TRACKING", "ON"});
  Run({"SET", "C", "10"});
  Run({"GET", "C"});
  pp_->at(1)->Await([&] { return Run({"SELECT", "2"}); });
  pp_->at(1)->Await([&] { return Run({"SET", "C", "1000"}); });
  pp_->AwaitFiberOnAll([](ProactorBase* pb) {});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 1);
  EXPECT_EQ(GetInvalidationMessage("IO0", 0).key, "C");
}

TEST_F(ServerFamilyTest, ClientTrackingNonTransactionalBug) {
  Run({"HELLO", "3"});
  Run({"CLIENT", "TRACKING", "ON"});

  Run({"CLUSTER", "SLOTS"});
}

TEST_F(ServerFamilyTest, ClientTrackingLuaBug) {
  Run({"HELLO", "3"});
  // Check stickiness
  Run({"CLIENT", "TRACKING", "ON"});
  using namespace std::string_literals;
  std::string eval = R"(redis.call('get', 'foo'); redis.call('set', 'foo', 'bar'); )";
  Run({"EVAL", absl::StrCat(eval, "return 1"), "1", "foo"});
  Run({"PING"});

  EXPECT_EQ(InvalidationMessagesLen("IO0"), 1);
  absl::StrAppend(&eval, R"(redis.call('get', 'oof'); redis.call('set', 'oof', 'bar'); return 1)");
  Run({"EVAL", eval, "2", "foo", "oof"});
  Run({"PING"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 3);

  // EVAL_RO tracks the keys its commands read, not the script itself.
  EXPECT_EQ(Run({"EVAL_RO", "return redis.call('get', KEYS[1])", "1", "foo"}), "bar");
  Run({"SET", "foo", "baz"});
  EXPECT_EQ(InvalidationMessagesLen("IO0"), 4);
}

TEST_F(ServerFamilyTest, ConfigNormalization) {
  // TODO: Ideally we'd also test that INFO REPLICATION returns the value set in the config, but
  // there is no way currently to setup a mock replica in unit tests.

  absl::FlagSaver fs;  // Restores the flag to default value after test finishes

  // Default value
  EXPECT_THAT(Run({"config", "get", "replica-priority"}),
              RespArray(ElementsAre("replica_priority", "100")));
  EXPECT_THAT(Run({"config", "get", "replica_priority"}),
              RespArray(ElementsAre("replica_priority", "100")));

  // Set with dash
  EXPECT_THAT(Run({"config", "set", "replica-priority", "7"}), "OK");

  EXPECT_THAT(Run({"config", "get", "replica-priority"}),
              RespArray(ElementsAre("replica_priority", "7")));
  EXPECT_THAT(Run({"config", "get", "replica_priority"}),
              RespArray(ElementsAre("replica_priority", "7")));

  // Set with underscore
  EXPECT_THAT(Run({"config", "set", "replica_priority", "13"}), "OK");

  EXPECT_THAT(Run({"config", "get", "replica-priority"}),
              RespArray(ElementsAre("replica_priority", "13")));
  EXPECT_THAT(Run({"config", "get", "replica_priority"}),
              RespArray(ElementsAre("replica_priority", "13")));
}

// Verify CONFIG GET returns numeric bytes for memory configs (Redis/Valkey compatibility).
TEST_F(ServerFamilyTest, ConfigGetMemoryBytes) {
  absl::FlagSaver fs;

  // Set maxmemory using human-readable format
  EXPECT_THAT(Run({"config", "set", "maxmemory", "1GB"}), "OK");

  // CONFIG GET should return numeric bytes, not human-readable format
  EXPECT_THAT(Run({"config", "get", "maxmemory"}),
              RespArray(ElementsAre("maxmemory", "1073741824")));

  // Test another value
  EXPECT_THAT(Run({"config", "set", "maxmemory", "512MB"}), "OK");
  EXPECT_THAT(Run({"config", "get", "maxmemory"}),
              RespArray(ElementsAre("maxmemory", "536870912")));
}

TEST_F(ServerFamilyTest, CommandDocsOk) {
  EXPECT_THAT(Run({"command", "docs"}), ErrArg("COMMAND DOCS Not Implemented"));
}

TEST_F(ServerFamilyTest, CommandInfoUnknown) {
  // The reply is an array with one entry per requested command name, null for unknown names.
  auto resp = Run({"command", "info", "nosuchcmd"});
  ASSERT_THAT(resp, RespArray(ElementsAre(ArgType(RespExpr::NIL))));

  resp = Run({"command", "info", "nosuchcmd", "get"});
  ASSERT_THAT(resp, RespArray(ElementsAre(ArgType(RespExpr::NIL), ArgType(RespExpr::ARRAY))));
}

TEST_F(ServerFamilyTest, PubSubCommandErr) {
  EXPECT_THAT(Run({"PUBSUB", "INVALIDSUBCOMMAND"}),
              ErrArg("Unknown subcommand or wrong number of arguments for 'INVALIDSUBCOMMAND'. Try "
                     "PUBSUB HELP."));
}

TEST_F(ServerFamilyTest, InfoMultipleSections) {
  // Check that when querying multiple valid sections, both are returned non empty.
  Run({"set", "foo", "bar"});  // set some data
  auto resp = Run({"info", "replication", "persistence"});
  auto info = resp.GetString();
  EXPECT_NE(info.find("# Replication"), std::string::npos);
  EXPECT_NE(info.find("# Persistence"), std::string::npos);
}

TEST_F(ServerFamilyTest, InfoMultipleSectionsInvalid) {
  // Check that when querying a valid and an invalid section, only the valid section is returned.
  Run({"set", "foo", "bar"});  // set some data
  auto resp = Run({"info", "replication", "invalidsection"});
  auto info = resp.GetString();
  EXPECT_NE(info.find("# Replication"), std::string::npos);
  EXPECT_EQ(info.find("# invalidsection"), std::string::npos);
}

// DEBUG POPULATE with val_size=0 caused SIGFPE (division by zero) in DoPopulateBatch.
TEST_F(ServerFamilyTest, DebugPopulateZeroValSize) {
  // val_size=0 with the default element count (1) must not crash the server.
  auto resp = Run({"DEBUG", "POPULATE", "1", "key", "0"});
  EXPECT_THAT(resp, ErrArg("val_size must be positive"));
}

TEST_F(ServerFamilyTest, SubscriptionMemoryAccounting) {
  ConnectionState::SubscribeInfo info;
  auto check_memory = [&] {
    EXPECT_EQ(info.UsedMemory(), cmn::SlowHeapSize(info.Channels()) +
                                     cmn::SlowHeapSize(info.Patterns()) +
                                     cmn::SlowHeapSize(info.ShardChannels()));
  };
  check_memory();

  const string long_name(96, 'x');
  vector<string> names{"short", long_name};
  for (unsigned i = 0; i < 64; ++i)
    names.push_back(absl::StrCat(i % 2 ? long_name : "s", i));

  const SubscriptionKind kinds[] = {SubscriptionKind::kChannel, SubscriptionKind::kPattern,
                                    SubscriptionKind::kShardChannel};
  for (SubscriptionKind kind : kinds) {
    for (size_t i = 0; i < 2; ++i) {
      EXPECT_TRUE(info.Add(names[i], kind));
      check_memory();
      EXPECT_FALSE(info.Add(names[i], kind));
      check_memory();
    }
    EXPECT_FALSE(info.Remove("missing", kind));
    EXPECT_FALSE(info.Remove(string(128, 'z'), kind));
    check_memory();

    const auto& subscriptions = info.Subscriptions(kind);
    const size_t initial_capacity = subscriptions.capacity();
    for (size_t i = 2; i < names.size(); ++i) {
      EXPECT_TRUE(info.Add(names[i], kind));
      check_memory();
    }
    EXPECT_GT(subscriptions.capacity(), initial_capacity);
  }
  EXPECT_EQ(info.SubscriptionCount(SubscriptionKind::kChannel), 2 * names.size());
  EXPECT_EQ(info.SubscriptionCount(SubscriptionKind::kShardChannel), names.size());

  for (SubscriptionKind kind : kinds) {
    for (const auto& name : names) {
      EXPECT_TRUE(info.Remove(name, kind));
      check_memory();
      EXPECT_FALSE(info.Remove(name, kind));
      check_memory();
    }
  }
  EXPECT_TRUE(info.IsEmpty());
}

TEST_F(ServerFamilyTest, UnsubscribeMemoryAccounting) {
  ConnectionContext cntx{nullptr, {}};
  const size_t baseline = cntx.UsedMemory();
  cntx.conn_state.subscribe_info = make_unique<ConnectionState::SubscribeInfo>();
  cntx.subscriptions = 1;
  auto& info = *cntx.conn_state.subscribe_info;
  const string long_name(96, 'x');
  ASSERT_TRUE(info.Add("short", SubscriptionKind::kShardChannel));
  ASSERT_TRUE(info.Add(long_name, SubscriptionKind::kShardChannel));
  EXPECT_EQ(cntx.UsedMemory(), baseline + sizeof(info) + cmn::SlowHeapSize(info.ShardChannels()) +
                                   cmn::SlowHeapSize(info.Patterns()));

  cntx.Unsubscribe(long_name);
  ASSERT_NE(cntx.conn_state.subscribe_info, nullptr);
  EXPECT_EQ(cntx.UsedMemory(), baseline + sizeof(info) + cmn::SlowHeapSize(info.ShardChannels()) +
                                   cmn::SlowHeapSize(info.Patterns()));
  EXPECT_EQ(cntx.subscriptions, 1);

  cntx.Unsubscribe("short");
  EXPECT_EQ(cntx.conn_state.subscribe_info, nullptr);
  EXPECT_EQ(cntx.subscriptions, 0);
  EXPECT_EQ(cntx.UsedMemory(), baseline);
}

TEST_F(ServerFamilyTest, ExecMemoryAccounting) {
  pp_->at(0)->Await([&] {
    EXPECT_THAT(Run({"PING"}), "PONG");
    auto* conn = GetConnection(GetId());
    ASSERT_NE(conn, nullptr);
    auto& info = static_cast<ConnectionContext*>(conn->cntx())->conn_state.exec_info;
    auto check_memory = [&] {
      EXPECT_EQ(info.UsedMemory(),
                cmn::SlowHeapSize(info.body) + cmn::SlowHeapSize(info.watched_keys));
    };
    check_memory();

    const string short_key = "{m}:s";
    const string long_key = absl::StrCat("{m}:", string(96, 'k'));
    EXPECT_THAT(Run({"WATCH", short_key, long_key, long_key}), "OK");
    EXPECT_EQ(info.watched_keys.size(), 3);
    check_memory();
    const size_t initial_capacity = info.watched_keys.capacity();
    vector<string> watch_args{"WATCH"};
    for (unsigned i = 0; i < 32; ++i)
      watch_args.push_back(absl::StrCat(i % 2 ? long_key : short_key, i));
    EXPECT_THAT(Run(absl::Span<const string>{watch_args}), "OK");
    EXPECT_GT(info.watched_keys.capacity(), initial_capacity);
    check_memory();

    const size_t retained_capacity = info.watched_keys.capacity();
    EXPECT_THAT(Run({"UNWATCH"}), "OK");
    EXPECT_TRUE(info.watched_keys.empty());
    EXPECT_EQ(info.watched_keys.capacity(), retained_capacity);
    check_memory();

    const string value(128, 'v');
    for (std::string_view finish : {"DISCARD", "EXEC", "RESET"}) {
      SCOPED_TRACE(finish);
      EXPECT_THAT(Run({"WATCH", short_key, long_key}), "OK");
      check_memory();
      EXPECT_THAT(Run({"MULTI"}), "OK");
      EXPECT_THAT(Run({"SET", short_key, value}), "QUEUED");
      check_memory();
      EXPECT_THAT(Run({"GET", short_key}), "QUEUED");
      EXPECT_EQ(info.body.size(), 2);
      check_memory();

      auto resp = Run({finish});
      if (finish == "EXEC")
        EXPECT_THAT(resp, RespElementsAre("OK", value));
      else
        EXPECT_THAT(resp, finish == "RESET" ? "RESET" : "OK");
      EXPECT_TRUE(info.body.empty());
      EXPECT_TRUE(info.watched_keys.empty());
      EXPECT_EQ(info.watched_keys.capacity(), retained_capacity);
      check_memory();
    }
  });
}

TEST_F(ServerFamilyTest, AclSnapshotMemoryAccounting) {
  acl::UserCredentials credentials;
  credentials.acl_commands = {acl::ALL_COMMANDS, acl::NONE_COMMANDS};
  credentials.acl_commands.reserve(32);
  credentials.keys.key_globs = {{"k*", acl::KeyOp::READ},
                                {string(96, 'k'), acl::KeyOp::READ_WRITE}};
  credentials.keys.key_globs.reserve(64);
  credentials.keys.key_globs.back().first.reserve(512);
  credentials.pub_sub.globs = {{"c*", true}, {string(96, 'c'), false}};
  credentials.pub_sub.globs.reserve(32);
  credentials.pub_sub.globs.back().first.reserve(512);
  credentials.db = 7;
  ConnectionContext cntx{nullptr, std::move(credentials)};
  cntx.authed_username = string(96, 'u');
  auto check_context = [&] {
    EXPECT_EQ(cntx.UsedMemory(),
              cntx.facade::ConnectionContext::UsedMemory() + cmn::HeapSize(cntx.conn_state) +
                  cmn::HeapSize(cntx.authed_username) + cmn::SlowHeapSize(cntx.acl_commands) +
                  cmn::SlowHeapSize(cntx.keys.key_globs) + cmn::SlowHeapSize(cntx.pub_sub.globs));
  };
  check_context();

  ConnectionState::ScriptInfo snapshot{cntx};
  snapshot.lock_tags.reserve(16);
  auto check_snapshot = [&] {
    EXPECT_EQ(snapshot.UsedMemory(), snapshot.lock_tags.capacity() * sizeof(LockTag) +
                                         snapshot.async_cmds_heap_mem +
                                         cmn::SlowHeapSize(snapshot.acl_commands) +
                                         cmn::SlowHeapSize(snapshot.acl_keys.key_globs) +
                                         cmn::SlowHeapSize(snapshot.acl_pub_sub.globs));
  };
  EXPECT_EQ(snapshot.acl_commands, cntx.acl_commands);
  EXPECT_EQ(snapshot.acl_keys.key_globs, cntx.keys.key_globs);
  EXPECT_EQ(snapshot.acl_pub_sub.globs, cntx.pub_sub.globs);
  EXPECT_EQ(snapshot.acl_db_idx, 7);
  EXPECT_LT(snapshot.acl_commands.capacity(), cntx.acl_commands.capacity());
  EXPECT_LT(snapshot.acl_keys.key_globs.capacity(), cntx.keys.key_globs.capacity());
  EXPECT_LT(snapshot.acl_pub_sub.globs.capacity(), cntx.pub_sub.globs.capacity());
  check_snapshot();
  const size_t snapshot_memory = snapshot.UsedMemory();

  acl::UserCredentials small;
  small.acl_commands = {acl::NONE_COMMANDS};
  small.keys.key_globs = {{"s*", acl::KeyOp::READ}};
  small.pub_sub.globs = {{"p*", true}};
  cntx.SetAclCredentials(std::move(small));
  check_context();
  check_snapshot();
  EXPECT_EQ(snapshot.UsedMemory(), snapshot_memory);

  cntx.SetAclCredentials({});
  EXPECT_TRUE(cntx.keys.key_globs.empty());
  EXPECT_TRUE(cntx.pub_sub.globs.empty());
  check_context();
  check_snapshot();
  EXPECT_EQ(snapshot.UsedMemory(), snapshot_memory);
}

TEST_F(ServerFamilyTest, ConnMemUseConstTime) {
  if (!absl::GetFlag(FLAGS_cluster_mode).empty()) {
    GTEST_SKIP() << "SUBSCRIBE requires non-cluster mode";
  }

  pp_->at(0)->Await([&] {
    constexpr unsigned kSmallSubscriptions = 100;
    constexpr unsigned kLargeSubscriptions = 30'000;
    constexpr unsigned kIterations = 256;

    single_response_ = false;
    absl::Cleanup cleanup = [&] {
      Run({"UNSUBSCRIBE"});
      single_response_ = true;
    };
    auto subscribe = [&](unsigned first, unsigned end) {
      vector<string> args{"SUBSCRIBE"};
      args.reserve(1 + end - first);
      const string prefix(64, 'x');
      for (unsigned i = first; i < end; ++i) {
        args.push_back(absl::StrCat(prefix, ":", i));
      }
      EXPECT_THAT(Run(absl::Span<const string>{args}),
                  RespElementsAre("subscribe", args[1], first + 1));
    };

    auto thread_cpu_time = [] {
      timespec ts{};
      CHECK_EQ(clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts), 0);
      return chrono::seconds(ts.tv_sec) + chrono::nanoseconds(ts.tv_nsec);
    };

    subscribe(0, kSmallSubscriptions);
    auto* conn = GetConnection(GetId());
    ASSERT_NE(conn, nullptr);

    auto measure = [&] {
      const auto start = thread_cpu_time();
      for (unsigned i = 0; i < kIterations; ++i) {
        benchmark::DoNotOptimize(conn->GetMemoryUsage());
      }
      return thread_cpu_time() - start;
    };

    const size_t small_bytes = conn->GetMemoryUsage();
    ASSERT_GT(small_bytes, 0u);
    const auto small_time = measure();

    subscribe(kSmallSubscriptions, kLargeSubscriptions);
    const size_t large_bytes = conn->GetMemoryUsage();
    EXPECT_GT(large_bytes, small_bytes);
    const auto large_time = measure();

    const auto budget = 10 * small_time + chrono::milliseconds(1);
    EXPECT_LE(large_time.count(), budget.count());
  });
}

TEST_F(ServerFamilyTest, MemoryArenaSummary) {
  auto resp = Run({"MEMORY", "ARENA", "SUMMARY"});
  const auto response = resp.GetString();

  EXPECT_THAT(response, HasSubstr("BlockSize"));

  for (const auto shard_id : std::views::iota(0UL, shard_set->size())) {
    EXPECT_THAT(response, HasSubstr("Arena statistics for thread " + std::to_string(shard_id)));
  }

  EXPECT_THAT(response, HasSubstr("Arena statistics for machine"));

  resp = Run({"MEMORY", "ARENA", "SUMMARY", "0"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  resp = Run({"MEMORY", "ARENA", "SUMMARY", "X"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  resp = Run({"MEMORY", "ARENA", "SUMMARY", "BACKING"});
  EXPECT_THAT(resp.GetString(), HasSubstr("BlockSize"));

  resp = Run({"MEMORY", "ARENA", "SUMMARY", "BACKING", "0"});
  EXPECT_THAT(resp, ErrArg("syntax error"));

  resp = Run({"MEMORY", "ARENA"});
  EXPECT_THAT(resp.GetString(), HasSubstr("Count"));
}

TEST_F(ServerFamilyTest, MemoryParserErrorHandling) {
  constexpr auto no_float = "not a valid float";
  EXPECT_THAT(Run({"MEMORY", "DEFRAGMENT", "not-a-float"}), ErrArg(no_float));
  EXPECT_THAT(Run({"MEMORY", "DEFRAGMENT-SEGMENTS", "nofloat"}), ErrArg(no_float));

  constexpr auto threshold_err = "Threshold must be between 0 and 1";
  EXPECT_THAT(Run({"MEMORY", "DEFRAGMENT", "2"}), ErrArg(threshold_err));
  EXPECT_THAT(Run({"MEMORY", "DEFRAGMENT-SEGMENTS", "2"}), ErrArg(threshold_err));
}

TEST_F(ServerFamilyTest, MemoryDefragSegments) {
  auto resp = Run({"MEMORY", "DEFRAGMENT-SEGMENTS", "0.9"});
  EXPECT_THAT(resp.GetString(), HasSubstr("Page usage threshold: 90"));
  ;

  resp = Run({"MEMORY", "DEFRAGMENT-SEGMENTS", "0.9", "xyz"});
  EXPECT_THAT(resp, ErrArg("syntax error"));
}

TEST_F(ServerFamilyTest, InfoReplicationMemoryNoReplicas) {
  auto resp = Run({"INFO", "MEMORY"});
  auto info = resp.GetString();
  EXPECT_THAT(info, HasSubstr("replication_streaming_buffer_bytes:0"));
  EXPECT_THAT(info, HasSubstr("replication_full_sync_buffer_bytes:0"));
}

TEST_F(ServerFamilyTest, InfoReplicationMemoryOnlyInMemorySection) {
  EXPECT_THAT(Run({"INFO", "REPLICATION"}).GetString(),
              Not(HasSubstr("replication_streaming_buffer_bytes")));
  EXPECT_THAT(Run({"INFO", "MEMORY"}).GetString(), HasSubstr("replication_streaming_buffer_bytes"));
  EXPECT_THAT(Run({"INFO"}).GetString(), HasSubstr("replication_streaming_buffer_bytes"));
  EXPECT_THAT(Run({"INFO", "ALL"}).GetString(), HasSubstr("replication_streaming_buffer_bytes"));
}

// COMMANDSTATS is a hidden section (rendered only for an explicit name or ALL), while
// LATENCYSTATS is rendered for the default no-arg INFO as well. This pins the gating
// behavior that lets GetMetrics skip command-stat aggregation for common INFO calls while
// still collecting latency data whenever the LATENCYSTATS section is emitted.
TEST_F(ServerFamilyTest, InfoCommandAndLatencyStatsGating) {
  // Generate command activity across the connections / proactors.
  for (int i = 0; i < 5; ++i) {
    Run({"set", absl::StrCat("k", i), "v"});
    Run({"get", absl::StrCat("k", i)});
  }
  Run({"ping"});

  // Default INFO: COMMANDSTATS is hidden, but LATENCYSTATS is emitted.
  const string def = Run({"INFO"}).GetString();
  EXPECT_THAT(def, Not(HasSubstr("# Commandstats")));
  EXPECT_THAT(def, Not(HasSubstr("cmdstat_")));
  EXPECT_THAT(def, HasSubstr("# Latencystats"));

  // INFO STATS renders neither hidden COMMANDSTATS nor LATENCYSTATS.
  const string stats = Run({"INFO", "STATS"}).GetString();
  EXPECT_THAT(stats, Not(HasSubstr("cmdstat_")));
  EXPECT_THAT(stats, Not(HasSubstr("# Latencystats")));
  EXPECT_THAT(stats, Not(HasSubstr("latency_percentiles_usec_")));

  // Explicit sections and ALL render them.
  EXPECT_THAT(Run({"INFO", "COMMANDSTATS"}).GetString(), HasSubstr("# Commandstats"));
  EXPECT_THAT(Run({"INFO", "LATENCYSTATS"}).GetString(), HasSubstr("# Latencystats"));
  const string all = Run({"INFO", "ALL"}).GetString();
  EXPECT_THAT(all, HasSubstr("# Commandstats"));
  EXPECT_THAT(all, HasSubstr("# Latencystats"));
}

// Command stats are aggregated across all proactor threads. Exercising commands on the IO
// threads and then summing per-thread counters on the caller must yield the correct totals
// (regression guard for moving aggregation out of the fan-out callback).
TEST_F(ServerFamilyTest, InfoCommandStatsAggregation) {
  Run({"config", "resetstat"});

  const int kGets = 17;
  for (int i = 0; i < kGets; ++i) {
    Run({"get", "nonexistent"});
  }

  const string cmdstats = Run({"INFO", "COMMANDSTATS"}).GetString();
  EXPECT_EQ(InfoReply(cmdstats).GetInt("cmdstat_get", "calls"), kGets);

  // A command never invoked must not appear at all (zero-call commands are skipped).
  EXPECT_THAT(cmdstats, Not(HasSubstr("cmdstat_getex:")));

  // The aggregated value is also visible in INFO ALL.
  const string all = Run({"INFO", "ALL"}).GetString();
  EXPECT_GE(InfoReply(all).GetInt("cmdstat_get", "calls"), kGets);
}

TEST_F(ServerFamilyTest, InfoClusterMigrationErrors) {
  EXPECT_THAT(Run({"INFO", "CLUSTER"}).GetString(), HasSubstr("migration_errors_total:0"));
}

TEST_F(ServerFamilyTest, ExternalAuth) {
  absl::FlagSaver flag_saver;
  EXPECT_THAT(Run({"ACL", "SETUSER", "alice", "on", ">local", "+@all", "~*"}), "OK");
  EXPECT_THAT(Run({"ACL", "SETUSER", "directory-user", "on", ">local"}), "OK");
  AcceptServer server{pp_.get(), false};
  auto* listener = new HttpListener<>;
  const string password = "pass\"\\word";
  const string token = "eyJ.mock.token";
  listener->RegisterCb("/validate", [&](const http::QueryArgs&, HttpListenerBase::RequestType&& req,
                                        HttpContext* ctx) {
    EXPECT_EQ(req.method(), beast::http::verb::post);
    auto body = JsonFromString(req.body());
    ASSERT_TRUE(body);
    EXPECT_EQ(body->size(), 2);
    const string credential = body->at("password").as_string();
    EXPECT_EQ(body->at("username").as_string(), credential == token ? "default" : "directory-user");
    auto response = http::MakeStringResponse(beast::http::status::ok);
    response.body() = credential == password || credential == token
                          ? R"({"valid":true,"username":"alice"})"
                          : R"({"valid":false})";
    ctx->Invoke(std::move(response));
  });
  const auto port = server.AddListener(0, listener);
  server.Run();
  absl::Cleanup stop_server = [&] { server.Stop(true); };
  const string url = absl::StrCat("http://localhost:", port, "/validate");
  absl::SetFlag(&FLAGS_auth_validate, true);
  absl::SetFlag(&FLAGS_auth_validate_url, url);

  pp_->at(0)->Await([&] {
    AddFindConn(Protocol::REDIS, "ldap");
    auto* connection = GetConnection("ldap");
    ASSERT_FALSE(connection->socket()->Create());
    absl::Cleanup close_socket = [&] { EXPECT_FALSE(connection->socket()->Close()); };
    unique_ptr<facade::ConnectionContext> context{service_->CreateContext(connection)};
    EXPECT_TRUE(context->req_auth);
    connection->cntx()->req_auth = context->req_auth;
  });
  EXPECT_THAT(Run("ldap", {"PING"}), ErrArg("NOAUTH Authentication required."));
  EXPECT_THAT(Run("ldap", {"AUTH", "directory-user", "local"}),
              ErrArg("WRONGPASS invalid username-password pair or user is disabled."));
  EXPECT_THAT(Run("ldap", {"AUTH", "directory-user", password}), "OK");
  EXPECT_THAT(Run("ldap", {"ACL", "WHOAMI"}), "alice");
  EXPECT_THAT(Run("token", {"AUTH", token}), "OK");
  EXPECT_THAT(Run("token", {"ACL", "WHOAMI"}), "alice");
  absl::SetFlag(&FLAGS_auth_validate_url, "");
  EXPECT_THAT(Run("ldap", {"AUTH", "directory-user", "local"}),
              ErrArg("WRONGPASS invalid username-password pair or user is disabled."));
  absl::SetFlag(&FLAGS_auth_validate_url, url);
  EXPECT_THAT(Run({"ACL", "SETUSER", "alice", "off"}), "OK");
  EXPECT_THAT(Run("disabled", {"AUTH", "directory-user", password}),
              ErrArg("WRONGPASS invalid username-password pair or user is disabled."));
}

TEST_F(ServerFamilyTest, TlsAcceptsConfiguredExternalValidation) {
  absl::FlagSaver flag_saver;
  const char* password_env = getenv("DFLY_PASSWORD");
  const bool had_password_env = password_env != nullptr;
  const std::string saved_password_env = had_password_env ? password_env : "";
  absl::Cleanup restore_password = [had_password_env, saved_password_env] {
    if (had_password_env)
      setenv("DFLY_PASSWORD", saved_password_env.c_str(), 1);
    else
      unsetenv("DFLY_PASSWORD");
  };

  absl::SetFlag(&FLAGS_tls, true);
  absl::SetFlag(&FLAGS_requirepass, "");
  absl::SetFlag(&FLAGS_tls_ca_cert_file, "");
  absl::SetFlag(&FLAGS_tls_ca_cert_dir, "");
  unsetenv("DFLY_PASSWORD");
  absl::SetFlag(&FLAGS_auth_validate, false);
  EXPECT_FALSE(ValidateServerTlsFlags());

  absl::SetFlag(&FLAGS_auth_validate, true);
  absl::SetFlag(&FLAGS_auth_validate_url, "http://localhost:8080/validate");
  EXPECT_TRUE(ValidateServerTlsFlags());
}

}  // namespace dfly
