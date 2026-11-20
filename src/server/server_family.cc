// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/server_family.h"

#include <absl/cleanup/cleanup.h>
#include <absl/random/random.h>  // for master_replid generation.
#include <absl/strings/match.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/strip.h>
#include <croncpp.h>  // cron::cronexpr
#include <fcntl.h>    // for mkstemp
#include <hdr/hdr_histogram.h>
#include <sys/resource.h>
#include <sys/stat.h>  // for fchmod
#include <sys/utsname.h>
#include <unistd.h>  // for getpid(), write(), close(), unlink(), fsync()

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <optional>
#include <unordered_map>
#include <unordered_set>

#include "absl/strings/ascii.h"
#include "core/detail/gen_utils.h"
#include "facade/error.h"
#include "facade/facade_types.h"
#include "server/common.h"
#include "server/slowlog.h"

extern "C" {
#include "redis/redis_aux.h"
#include "redis/util.h"
}

#include "base/cycle_clock.h"
#include "base/flags.h"
#include "base/histogram.h"
#include "base/logging.h"
#include "core/compact_object.h"
#include "core/dense_set.h"
#include "core/oah_map.h"
#include "core/oah_set.h"
#include "facade/cmd_arg_parser.h"
#include "facade/dragonfly_connection.h"
#include "facade/dragonfly_listener.h"
#include "facade/reply_builder.h"
#include "facade/string_socket.h"
#include "facade/tls_helpers.h"
#include "io/file_util.h"
#include "io/proc_reader.h"
#include "search/doc_index.h"
#include "server/acl/acl_commands_def.h"
#include "server/acl/jwt_validator.h"
#include "server/acl/user_registry.h"
#include "server/blocking_controller.h"
#include "server/command_registry.h"
#include "server/conn_context.h"
#include "server/debugcmd.h"
#include "server/detail/save_stages_controller.h"
#include "server/detail/snapshot_storage.h"
#include "server/dflycmd.h"
#include "server/engine_shard_set.h"
#include "server/error.h"
#include "server/generic_family.h"
#include "server/journal/aof_manifest.h"
#include "server/journal/aof_replay.h"
#include "server/journal/aof_streamer.h"
#include "server/journal/executor.h"
#include "server/journal/journal.h"
#include "server/main_service.h"
#include "server/memory_cmd.h"
#include "server/multi_command_squasher.h"
#include "server/namespaces.h"
#include "server/rdb_load.h"
#include "server/rdb_save.h"
#include "server/replica.h"
#include "server/script_mgr.h"
#ifdef WITH_SEARCH
#include "server/search/global_hnsw_index.h"
#endif
#include "server/search/search_family.h"
#include "server/server_state.h"
#include "server/snapshot.h"
#include "server/tiered_storage.h"
#include "server/transaction.h"
#include "server/version.h"
#include "strings/human_readable.h"
#include "util/accept_server.h"

namespace rng = std::ranges;

using namespace std;

struct ReplicaOfFlag {
  string host;
  string port;

  bool has_value() const {
    return !host.empty() && !port.empty();
  }
};

static bool AbslParseFlag(std::string_view in, ReplicaOfFlag* flag, std::string* err);
static std::string AbslUnparseFlag(const ReplicaOfFlag& flag);

struct CronExprFlag {
  static constexpr std::string_view kCronPrefix = "0 "sv;
  std::optional<cron::cronexpr> cron_expr;
};

static bool AbslParseFlag(std::string_view in, CronExprFlag* flag, std::string* err);
static std::string AbslUnparseFlag(const CronExprFlag& flag);

using facade::operator""_MB;

ABSL_FLAG(string, dir, "", "working directory");
ABSL_FLAG(bool, aof, false, "If true, each shard logs its writes to an append-only file in --dir");
ABSL_FLAG(strings::MemoryBytesFlag, aof_rewrite_min_size, 64_MB,
          "With --aof, the log size below which no automatic checkpoint runs");
ABSL_FLAG(uint32_t, aof_rewrite_percentage, 100,
          "With --aof, an automatic checkpoint runs once the log reaches this percentage of the "
          "base size, and at least --aof_rewrite_min_size. 0 disables automatic checkpoints");
ABSL_FLAG(string, dbfilename, "dump-{timestamp}",
          "the filename to save/load the DB, instead of/with {timestamp} can be used {Y}, {m}, and "
          "{d} macros");
ABSL_FLAG(string, requirepass, "",
          "password for AUTH authentication. "
          "If empty can also be set with DFLY_PASSWORD environment variable.");
ABSL_FLAG(uint32_t, maxclients, 64000, "Maximum number of concurrent clients allowed.");

ABSL_FLAG(string, save_schedule, "", "the flag is deprecated, please use snapshot_cron instead");
ABSL_FLAG(CronExprFlag, snapshot_cron, {},
          "cron expression for the time to save a snapshot, crontab style");
ABSL_FLAG(bool, df_snapshot_format, true,
          "if true, save in dragonfly-specific snapshotting format");
ABSL_FLAG(int, epoll_file_threads, 0,
          "thread size for file workers when running in epoll mode, default is hardware concurrent "
          "threads");
ABSL_FLAG(ReplicaOfFlag, replicaof, ReplicaOfFlag{},
          "Specifies a host and port which point to a target master "
          "to replicate. "
          "Format should be <IPv4>:<PORT> or host:<PORT> or [<IPv6>]:<PORT>");
ABSL_FLAG(int32_t, slowlog_log_slower_than, 10000,
          "Add commands slower than this threshold to slow log. The value is expressed in "
          "microseconds and if it's negative - disables the slowlog.");
ABSL_FLAG(uint32_t, slowlog_max_len, 20, "Slow log maximum length.");

ABSL_FLAG(uint32_t, pause_wait_timeout, 1,
          "Timeout in seconds, to set up the pause for all connections for CLIENT PAUSE command "
          "and cluster slot migration finalization procedure.");

ABSL_RETIRED_FLAG(bool, s3_sign_payload, true,
                  "Deprecated: S3 snapshot uploads always use an unsigned payload.");

ABSL_FLAG(bool, info_replication_valkey_compatible, true,
          "when true - output valkey compatible values for info-replication");

ABSL_FLAG(bool, managed_service_info, false,
          "Hides some implementation details from users when true (i.e. in managed service env)");

ABSL_FLAG(string, availability_zone, "",
          "server availability zone, used by clients to read from local-zone replicas");

ABSL_FLAG(bool, keep_legacy_memory_metrics, false, "legacy metrics format");

ABSL_DECLARE_FLAG(int32_t, port);
ABSL_DECLARE_FLAG(std::string, notify_keyspace_events);
ABSL_DECLARE_FLAG(bool, cache_mode);
ABSL_DECLARE_FLAG(int32_t, hz);
ABSL_DECLARE_FLAG(bool, experimental_cascaded_partial_sync);
ABSL_DECLARE_FLAG(bool, tls);
ABSL_DECLARE_FLAG(string, tls_ca_cert_file);
ABSL_DECLARE_FLAG(string, tls_ca_cert_dir);
ABSL_DECLARE_FLAG(int, replica_priority);
ABSL_DECLARE_FLAG(double, rss_oom_deny_ratio);
ABSL_DECLARE_FLAG(std::string, tiered_prefix);
#ifdef WITH_TIERING
ABSL_DECLARE_FLAG(bool, tiered_experimental_list_support);
#endif

bool AbslParseFlag(std::string_view in, ReplicaOfFlag* flag, std::string* err) {
#define RETURN_ON_ERROR(cond, m)                                           \
  do {                                                                     \
    if ((cond)) {                                                          \
      *err = m;                                                            \
      LOG(WARNING) << "Error in parsing arguments for --replicaof: " << m; \
      return false;                                                        \
    }                                                                      \
  } while (0)

  if (in.empty()) {  // on empty flag "parse" nothing. If we return false then DF exists.
    *flag = ReplicaOfFlag{};
    return true;
  }

  auto pos = in.find_last_of(':');
  RETURN_ON_ERROR(pos == string::npos, "missing ':'.");

  string_view ip = in.substr(0, pos);
  flag->port = in.substr(pos + 1);

  RETURN_ON_ERROR(ip.empty() || flag->port.empty(), "IP/host or port are empty.");

  // For IPv6: ip1.front == '[' AND ip1.back == ']'
  // For IPv4: ip1.front != '[' AND ip1.back != ']'
  // Together, this ip1.front == '[' iff ip1.back == ']', which can be implemented as XNOR (NOT XOR)
  RETURN_ON_ERROR(((ip.front() == '[') ^ (ip.back() == ']')), "unclosed brackets.");

  if (ip.front() == '[') {
    // shortest possible IPv6 is '::1' (loopback)
    RETURN_ON_ERROR(ip.length() <= 2, "IPv6 host name is too short");

    flag->host = ip.substr(1, ip.length() - 2);
  } else {
    flag->host = ip;
  }

  VLOG(1) << "--replicaof: Received " << flag->host << " :  " << flag->port;
  return true;
#undef RETURN_ON_ERROR
}

std::string AbslUnparseFlag(const ReplicaOfFlag& flag) {
  return (flag.has_value()) ? absl::StrCat(flag.host, ":", flag.port) : "";
}

bool AbslParseFlag(std::string_view in, CronExprFlag* flag, std::string* err) {
  if (in.empty()) {
    flag->cron_expr = std::nullopt;
    return true;
  }
  if (absl::StartsWith(in, "\"")) {
    *err = absl::StrCat("Could it be that you put quotes in the flagfile?");

    return false;
  }

  std::string raw_cron_expr = absl::StrCat(CronExprFlag::kCronPrefix, in);
  try {
    VLOG(1) << "creating cron from: '" << raw_cron_expr << "'";
    flag->cron_expr = cron::make_cron(raw_cron_expr);
    return true;
  } catch (const cron::bad_cronexpr& ex) {
    *err = ex.what();
  }
  return false;
}

std::string AbslUnparseFlag(const CronExprFlag& flag) {
  if (flag.cron_expr) {
    auto str_expr = to_cronstr(*flag.cron_expr);
    DCHECK(absl::StartsWith(str_expr, CronExprFlag::kCronPrefix));
    return str_expr.substr(CronExprFlag::kCronPrefix.size());
  }
  return "";
}

namespace dfly {

using absl::GetFlag;
using absl::StrCat;
using namespace facade;
using namespace util;
using detail::SaveStagesController;

using http::StringResponse;
using strings::HumanReadableNumBytes;

using EngineFuncParser = void (ServerFamily::*)(CmdArgParser, CommandContext*);

inline CommandId::Handler HandlerFunc(ServerFamily* se, EngineFuncParser f) {
  return [=](CmdArgParser parser, CommandContext* cntx) { return (se->*f)(parser, cntx); };
}

namespace {

// TODO these should be configurable as command line flag and at runtime via config set
constexpr std::array<double, 3> kLatencyPercentiles = {50.0, 99.0, 99.9};

bool is_histogram_empty(const hdr_histogram* h) {
  return hdr_min(h) == std::numeric_limits<int64_t>::max();
}

const auto kRedisVersion = "7.4.0";

// Captured memory peaks
struct {
  std::atomic<size_t> used = 0;
  std::atomic<size_t> rss = 0;
} glob_memory_peaks;

size_t FetchRssMemory(const io::StatusData& sdata) {
  return sdata.vm_rss + sdata.hugetlb_pages;
}

using CI = CommandId;

struct CmdArgListFormatter {
  void operator()(std::string* out, std::string_view arg) const {
    out->append(absl::StrCat("`", arg, "`"));
  }
};

string UnknownCmd(string cmd, facade::ParsedArgs args, size_t num_args) {
  auto end = std::next(args.begin(), num_args);
  return absl::StrCat("unknown command '", cmd, "' with args beginning with: ",
                      absl::StrJoin(args.begin(), end, ", ", CmdArgListFormatter()));
}

// Cloud paths need their own storage, other paths use the server's default storage.
io::Result<std::shared_ptr<detail::SnapshotStorage>, GenericError> SelectSnapshotStorage(
    std::string_view path, std::shared_ptr<detail::SnapshotStorage> default_storage) {
  if (detail::IsCloudPath(path))
    return detail::CreateCloudSnapshotStorage(path);
  return default_storage;
}

template <typename T> void UpdateMax(T* maxv, T current) {
  *maxv = std::max(*maxv, current);
}

std::optional<cron::cronexpr> InferSnapshotCronExpr() {
  string save_time = GetFlag(FLAGS_save_schedule);
  auto cron_expr = GetFlag(FLAGS_snapshot_cron);

  if (!save_time.empty()) {
    LOG(ERROR) << "save_schedule flag is deprecated, please use snapshot_cron instead";
    exit(1);
  }

  if (cron_expr.cron_expr) {
    return std::move(cron_expr.cron_expr);
  }

  return std::nullopt;
}

void ClientSetName(facade::ParsedArgs args, CommandContext* cmd_cntx) {
  if (args.size() == 1) {
    cmd_cntx->conn()->SetName(string{args[0]});
    return cmd_cntx->rb()->SendOk();
  }
  return cmd_cntx->SendError(facade::kSyntaxErr);
}

void ClientGetName(facade::ParsedArgs args, CommandContext* cmd_cntx) {
  if (!args.empty()) {
    return cmd_cntx->SendError(facade::kSyntaxErr);
  }
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  if (auto name = cmd_cntx->conn()->GetName(); !name.empty()) {
    return rb->SendBulkString(name);
  } else {
    return rb->SendNull();
  }
}

void ClientInfo(facade::ParsedArgs args, CommandContext* cmd_cntx) {
  if (!args.empty()) {
    return cmd_cntx->SendError(facade::kSyntaxErr);
  }
  auto* conn = cmd_cntx->conn();
  string info = conn->GetClientInfo();
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  return rb->SendVerbatimString(info);
}

enum class ClientListType { kNormal, kMaster, kReplica, kPubsub, kInternal };

struct ClientListFilter {
  optional<ClientListType> type;
  absl::flat_hash_set<uint32_t> ids;
};

template <class T> consteval auto ClientTypeRule(optional<ClientListType> T::*field) {
  return Choice("TYPE", field, FormattableError("Unknown client type '$0'"), "NORMAL",
                ClientListType::kNormal, "MASTER", ClientListType::kMaster, "REPLICA",
                ClientListType::kReplica, "SLAVE", ClientListType::kReplica, "PUBSUB",
                ClientListType::kPubsub);
}

// ID takes one or more client ids, up to the last argument.
void ReadClientIds(CmdArgParser* parser, ClientListFilter* filter) {
  if (!parser->HasNext())
    parser->Report(CmdArgParser::INVALID_CASES);
  while (parser->HasNext())
    filter->ids.insert(parser->Next<uint32_t>("Invalid client ID"));
}

optional<ClientListFilter> ParseClientListFilter(CmdArgParser parser, CommandContext* cmd_cntx) {
  static constexpr auto kGrammar = Compile(Options(
      OneOf(kSyntaxErr, ClientTypeRule(&ClientListFilter::type), Action("ID", &ReadClientIds))));
  ClientListFilter filter = kGrammar.Apply(&parser);
  if (!parser.Finalize()) {
    auto err = parser.TakeError();

    // A valid TYPE ends the filters, so an error after it is a syntax error.
    cmd_cntx->SendError(filter.type ? ErrorReply{kSyntaxErr} : err.MakeReply());
    return nullopt;
  }
  return filter;
}

ClientListType ClassifyConnection(facade::Connection* conn) {
  auto* base_cntx = conn->cntx();
  if (base_cntx == nullptr)
    return ClientListType::kNormal;

  // Replica takes priority over PUBSUB; kMaster is added separately by
  // ReplicaManager::GetMasterLinkClientInfo (not produced here).
  if (base_cntx->replica_conn)
    return ClientListType::kReplica;

  // Slot migration flows match no TYPE.
  if (base_cntx->slot_migration_conn)
    return ClientListType::kInternal;

  auto* dfly_cntx = static_cast<const ConnectionContext*>(base_cntx);
  const auto& sub_info = dfly_cntx->conn_state.subscribe_info;
  if (sub_info && !sub_info->IsEmpty())
    return ClientListType::kPubsub;

  return ClientListType::kNormal;
}

void ClientList(facade::ParsedArgs args, absl::Span<facade::Listener*> listeners,
                ServerFamily* server_family, CommandContext* cmd_cntx) {
  auto filter = ParseClientListFilter(CmdArgParser{args}, cmd_cntx);
  if (!filter)
    return;

  vector<string> client_info;
  absl::base_internal::SpinLock mu;

  // No listener-attached connection classifies as kMaster; skip the walk.
  if (filter->type != ClientListType::kMaster) {
    // we can not preempt the connection traversal, so we need to use a spinlock.
    // alternatively we could lock when mutating the connection list, but it seems not important.
    auto cb = [&](unsigned thread_index, util::Connection* conn) {
      facade::Connection* dcon = static_cast<facade::Connection*>(conn);

      if (!filter->ids.empty() && !filter->ids.contains(dcon->GetClientId()))
        return;

      if (filter->type.has_value() && ClassifyConnection(dcon) != *filter->type)
        return;

      string info = dcon->GetClientInfo(thread_index);
      absl::base_internal::SpinLockHolder l(mu);
      client_info.push_back(std::move(info));
    };

    for (auto* listener : listeners) {
      listener->TraverseConnections(cb);
    }
  }

  bool want_master = !filter->type.has_value() || *filter->type == ClientListType::kMaster;
  if (want_master) {
    for (auto& entry : server_family->replica_manager().GetMasterLinkClientInfo()) {
      if (filter->ids.empty() || filter->ids.contains(entry.id))
        client_info.push_back(facade::FormatClientInfo(entry));
    }
  }

  string result = absl::StrJoin(client_info, "\n");
  if (!result.empty())
    result.append("\n");
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  return rb->SendVerbatimString(result);
}

void ClientTracking(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  if (!rb->IsResp3())
    return cmd_cntx->SendError(
        "Client tracking is currently not supported for RESP2. Please use RESP3.");

  if (!parser.HasAtLeast(1) || parser.HasAtLeast(4))
    return cmd_cntx->SendError(kSyntaxErr);

  bool is_on = false;
  using Tracking = ConnectionState::ClientTracking;
  Tracking::Options option = Tracking::NONE;
  if (parser.Check("ON")) {
    is_on = true;
  } else if (!parser.Check("OFF")) {
    return cmd_cntx->SendError(kSyntaxErr);
  }

  bool noloop = false;

  if (parser.HasNext()) {
    if (parser.Check("OPTIN")) {
      option = Tracking::OPTIN;
    } else if (parser.Check("OPTOUT")) {
      option = Tracking::OPTOUT;
    } else if (parser.Check("NOLOOP")) {
      noloop = true;
    } else {
      return cmd_cntx->SendError(kSyntaxErr);
    }
  }

  if (parser.HasNext()) {
    if (!noloop && parser.Check("NOLOOP")) {
      noloop = true;
    } else {
      return cmd_cntx->SendError(kSyntaxErr);
    }
  }

  auto* conn_cntx = cmd_cntx->server_conn_cntx();
  if (is_on) {
    ++conn_cntx->subscriptions;
  }

  conn_cntx->conn_state.tracking_info_.SetClientTracking(is_on);
  conn_cntx->conn_state.tracking_info_.SetOption(option);
  conn_cntx->conn_state.tracking_info_.SetNoLoop(noloop);
  return cmd_cntx->rb()->SendOk();
}

void ClientTrackingInfo(facade::ParsedArgs args, CommandContext* cmd_cntx) {
  if (!args.empty())
    return cmd_cntx->SendError(kSyntaxErr);

  using Tracking = ConnectionState::ClientTracking;
  const auto& tracking = cmd_cntx->server_conn_cntx()->conn_state.tracking_info_;
  const bool is_on = tracking.IsTrackingOn();

  vector<string_view> flags;
  if (!is_on) {
    flags.push_back("off");
  } else {
    flags.push_back("on");
    if (tracking.HasOption(Tracking::OPTIN))
      flags.push_back("optin");
    else if (tracking.HasOption(Tracking::OPTOUT))
      flags.push_back("optout");
    if (tracking.IsNoLoop())
      flags.push_back("noloop");
    if (tracking.IsCachingPending())
      flags.push_back(tracking.HasOption(Tracking::OPTIN) ? "caching-yes" : "caching-no");
  }

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  rb->StartCollection(3, CollectionType::MAP);
  rb->SendBulkString("flags");
  rb->SendBulkStrArr(flags, CollectionType::SET);
  rb->SendBulkString("redirect");
  // REDIRECT is not supported, so 0 means tracking is on without redirection.
  rb->SendLong(is_on ? 0 : -1);
  rb->SendBulkString("prefixes");
  rb->SendEmptyArray();
}

void ClientCaching(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  if (!rb->IsResp3())
    return cmd_cntx->SendError(
        "Client caching is currently not supported for RESP2. Please use RESP3.");

  if (!parser.HasAtLeast(1) || parser.HasAtLeast(2)) {
    return cmd_cntx->SendError(kSyntaxErr);
  }

  auto* cntx = cmd_cntx->server_conn_cntx();
  if (!cntx->conn_state.tracking_info_.IsTrackingOn()) {
    return cmd_cntx->SendError(
        "CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or "
        "OPTOUT mode enabled");
  }

  using Tracking = ConnectionState::ClientTracking;

  if (parser.Check("YES")) {
    if (!cntx->conn_state.tracking_info_.HasOption(Tracking::OPTIN)) {
      return cmd_cntx->SendError(
          "CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode");
    }
  } else if (parser.Check("NO")) {
    if (!cntx->conn_state.tracking_info_.HasOption(Tracking::OPTOUT)) {
      return cmd_cntx->SendError(
          "CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode");
    }
    cntx->conn_state.tracking_info_.ResetCachingSequenceNumber();
  } else {
    return cmd_cntx->SendError(kSyntaxErr);
  }

  bool is_multi = cmd_cntx->tx() && cmd_cntx->tx()->IsMulti();
  cntx->conn_state.tracking_info_.SetCachingSequenceNumber(is_multi);
  cmd_cntx->rb()->SendOk();
}

void ClientSetInfo(facade::ParsedArgs args, CommandContext* cmd_cntx) {
  if (args.size() != 2) {
    return cmd_cntx->SendError(kSyntaxErr);
  }

  auto* conn = cmd_cntx->conn();
  if (conn == nullptr) {
    return cmd_cntx->SendError("No connection");
  }

  string type = absl::AsciiStrToUpper(args[0]);
  string_view val = args[1];

  if (type == "LIB-NAME") {
    conn->SetLibName(string(val));
  } else if (type == "LIB-VER") {
    conn->SetLibVersion(string(val));
  } else {
    return cmd_cntx->SendError(kSyntaxErr);
  }

  cmd_cntx->rb()->SendOk();
}

void ClientId(facade::ParsedArgs args, CommandContext* cmd_cntx) {
  if (args.size() != 0) {
    return cmd_cntx->SendError(kSyntaxErr);
  }

  return cmd_cntx->rb()->SendLong(cmd_cntx->conn()->GetClientId());
}

struct ClientKillOpts {
  optional<int64_t> id, max_age;
  optional<ClientListType> type;
  optional<string_view> user, addr, laddr;
  bool skipme = true;
  bool legacy = false;  // CLIENT KILL <addr>

  bool Matches(int64_t client_id, ClientListType client_type, optional<string_view> client_user,
               time_t age, string_view client_addr, string_view client_laddr) const {
    auto opt_eq = []<typename T>(const optional<T>& opt, const T& v) { return !opt || *opt == v; };
    return opt_eq(id, client_id) && opt_eq(type, client_type) && (!user || client_user == user) &&
           opt_eq(addr, client_addr) && opt_eq(laddr, client_laddr) &&
           (!max_age || age >= *max_age);
  }
};

// string2ll rejects '+', spaces and leading zeros, which the parser's integers accept.
int64_t ParseClientId(string_view val, RuleError& err) {
  long long num = 0;
  if (!string2ll(val.data(), val.size(), &num) || num <= 0)
    err = {true, "client-id should be greater than 0"};
  return num;
}

int64_t ParseMaxAge(string_view val, RuleError& err) {
  long long num = 0;
  if (!string2ll(val.data(), val.size(), &num))
    err = {true, "maxage is not an integer or out of range"};
  else if (num <= 0)
    err = {true, "maxage should be greater than 0"};
  return num;
}

void ReadKillUser(CmdArgParser* parser, ClientKillOpts* filter) {
  filter->user = parser->Next();
  if (!ServerState::tlocal()->user_registry->GetRegistryWithLock().registry.contains(*filter->user))
    parser->ReportCustom(StrCat("No such user '", *filter->user, "'"));
}

nonstd::expected<ClientKillOpts, ErrorReply> ParseClientKillOpts(facade::ParsedArgs args) {
  static constexpr auto kGrammar =
      Compile(Options(Field("ID", &ClientKillOpts::id, &ParseClientId),
                      ClientTypeRule(&ClientKillOpts::type), Action("USER", &ReadKillUser),
                      Field("ADDR", &ClientKillOpts::addr), Field("LADDR", &ClientKillOpts::laddr),
                      Choice("SKIPME", &ClientKillOpts::skipme, "YES", true, "NO", false),
                      Field("MAXAGE", &ClientKillOpts::max_age, &ParseMaxAge)));

  CmdArgParser parser{args};
  ClientKillOpts filter;
  if (args.size() == 1) {
    filter.addr = parser.Next();
    filter.skipme = false;
    filter.legacy = true;
  } else {
    kGrammar.Apply(&parser, &filter);
  }
  if (!parser.Finalize())
    return nonstd::make_unexpected(parser.TakeError().MakeReply());
  return filter;
}

void ClientKill(facade::ParsedArgs args, absl::Span<facade::Listener*> listeners,
                ServerFamily* server_family, CommandContext* cmd_cntx) {
  if (args.empty())
    return cmd_cntx->SendError(WrongNumArgsError("client|kill"), kSyntaxErrType);

  auto filter = ParseClientKillOpts(args);
  if (!filter)
    return cmd_cntx->SendError(filter.error());

  // The master link is not killable; refuse a TYPE master or ID request that matches it.
  if (filter->type == ClientListType::kMaster || filter->id) {
    for (const facade::ClientInfo& link :
         server_family->replica_manager().GetMasterLinkClientInfo()) {
      if (filter->Matches(link.id, ClientListType::kMaster, nullopt, link.age, link.addr,
                          link.laddr))
        return cmd_cntx->SendError("Cannot kill master link; use REPLICAOF NO ONE");
    }
  }
  if (filter->type == ClientListType::kMaster)
    return cmd_cntx->rb()->SendLong(0);

  const bool is_admin_request = cmd_cntx->conn()->IsPrivileged();
  facade::Connection* self = cmd_cntx->conn();

  // Filters that name specific connections report the admin ones they can not kill.
  const bool targeted =
      filter->id || filter->addr || filter->laddr || filter->type == ClientListType::kReplica;
  const time_t now = time(nullptr);

  auto evaluator = [&](facade::Connection* conn) {
    auto* cntx = static_cast<ConnectionContext*>(conn->cntx());

    // Each address costs a syscall; read it only for an ADDR or LADDR filter.
    return filter->Matches(conn->GetClientId(), ClassifyConnection(conn),
                           cntx ? optional<string_view>{cntx->authed_username} : nullopt,
                           now - conn->creation_time(),
                           filter->addr ? conn->RemoteEndpointStr() : string{},
                           filter->laddr ? conn->LocalBindStr() : string{});
  };

  // HTTP API connections have no close-after-reply path.
  const bool kill_self = !filter->skipme && !self->IsHttp() && evaluator(self);
  atomic<uint32_t> killed_connections = 0;
  atomic<uint32_t> kill_errors = 0;

  // Kill only after every thread has collected: closing a replica's main connection closes its
  // flows on the other threads.
  util::fb2::Barrier collected(shard_set->pool()->size());
  auto cb = [&](unsigned idx, ProactorBase* p) mutable {
    // Step 1 aggregate the per thread connections from all listeners
    std::vector<std::pair<facade::Connection::WeakRef, bool>> connections;
    auto traverse_cb = [&](unsigned idx, util::Connection* conn) {
      facade::Connection* dconn = static_cast<facade::Connection*>(conn);

      // The caller is closed after the reply; shut down connections were already killed.
      if (dconn != self && dconn->socket()->IsOpen() && evaluator(dconn)) {
        if (is_admin_request || !dconn->IsPrivileged()) {
          if (!dconn->IsMigrating())
            connections.emplace_back(dconn->Borrow(),
                                     ClassifyConnection(dconn) == ClientListType::kReplica);
        } else if (targeted) {
          kill_errors.fetch_add(1);
        }
      }
    };
    for (auto* listener : listeners) {
      listener->TraverseConnectionsOnThread(traverse_cb, UINT32_MAX, nullptr);
    }
    collected.Wait();

    // Step 2 kill the clients
    for (auto& [tcon, replica] : connections) {
      facade::Connection* conn = tcon.Get();

      // Expired: closed or migrating. Replica connections do not migrate, so theirs closed.
      if (conn == nullptr) {
        if (replica)
          killed_connections.fetch_add(1);
      } else if (!conn->IsMigrating() &&
                 conn->socket()->proactor()->GetPoolIndex() == p->GetPoolIndex()) {
        conn->ShutdownSelfBlocking();
        killed_connections.fetch_add(1);
      }
    }
  };

  shard_set->pool()->AwaitFiberOnAll(cb);

  if (kill_self) {
    self->RequestCloseAfterReply();
    killed_connections.fetch_add(1);
  }

  if (kill_errors.load() == 0) {
    if (!filter->legacy)
      return cmd_cntx->rb()->SendLong(killed_connections.load());
    if (killed_connections.load() > 0)
      return cmd_cntx->rb()->SendOk();
    return cmd_cntx->SendError(kNoSuchClient);
  } else {
    return cmd_cntx->SendError(absl::StrCat("Killed ", killed_connections.load(),
                                            " client(s), but unable to kill ", kill_errors.load(),
                                            " admin client(s)."));
  }
}

void ClientMigrate(facade::ParsedArgs args, absl::Span<facade::Listener*> listeners,
                   CommandContext* cmd_cntx) {
  if (args.size() != 2) {
    return cmd_cntx->SendError(kSyntaxErr);
  }

  uint32_t id;
  if (!absl::SimpleAtoi(args[0], &id)) {
    return cmd_cntx->SendError("Invalid client id");
  }

  uint32_t tid = 0;
  if (!absl::SimpleAtoi(args[1], &tid) || tid >= shard_set->pool()->size()) {
    return cmd_cntx->SendError("Invalid thread id");
  }

  std::atomic<unsigned> migrated{0};
  auto search_and_migrate_cb = [&](unsigned current_tid, ProactorBase* p) {
    if (current_tid == tid) {
      return;  // we should not migrate to the same thread
    }

    auto traverse_cb = [&](unsigned, util::Connection* conn) {
      facade::Connection* dconn = static_cast<facade::Connection*>(conn);
      if (dconn->GetClientId() == id) {
        migrated.fetch_add(1, std::memory_order_relaxed);
        dconn->RequestAsyncMigration(shard_set->pool()->at(tid), true /* force */);
      }
    };

    for (auto* listener : listeners) {
      if (listener->IsPrivilegedInterface())
        continue;  // skip privileged interfaces

      listener->TraverseConnectionsOnThread(traverse_cb, UINT32_MAX, nullptr);
    }
  };

  shard_set->pool()->AwaitFiberOnAll(search_and_migrate_cb);

  return cmd_cntx->rb()->SendLong(migrated);
}

std::string_view GetOSString() {
  // Call uname() only once since it can be expensive. Cache the final result in a static string.
  static string os_string = []() {
    utsname os_name;
    uname(&os_name);
    return StrCat(os_name.sysname, " ", os_name.release, " ", os_name.machine);
  }();

  return os_string;
}

string_view GetRedisMode() {
  return IsClusterEnabledOrEmulated() ? "cluster"sv : "standalone"sv;
}

struct ReplicaOfArgs {
  string host;
  uint16_t port;
  std::optional<cluster::SlotRange> slot_range;
  static nonstd::expected<ReplicaOfArgs, ErrorReply> FromCmdArgs(facade::ParsedArgs args);
  bool IsReplicaOfNoOne() const {
    return port == 0;
  }
  friend std::ostream& operator<<(std::ostream& os, const ReplicaOfArgs& args) {
    if (args.IsReplicaOfNoOne()) {
      return os << "NO ONE";
    }
    os << args.host << ":" << args.port;
    if (args.slot_range.has_value()) {
      os << " SLOTS [" << args.slot_range.value().start << "-" << args.slot_range.value().end
         << "]";
    }
    return os;
  }
};

nonstd::expected<ReplicaOfArgs, ErrorReply> ReplicaOfArgs::FromCmdArgs(facade::ParsedArgs args) {
  ReplicaOfArgs replicaof_args;
  CmdArgParser parser(args);

  if (parser.Check("NO")) {
    parser.ExpectTag("ONE");
    replicaof_args.port = 0;
  } else {
    replicaof_args.host = parser.Next<string>();
    replicaof_args.port = parser.Next<Positive<uint16_t>>("port is out of range");
    if (auto err = parser.TakeError(); err) {
      return nonstd::make_unexpected(ErrorReply("port is out of range"));
    }
    if (parser.HasNext()) {
      auto [slot_start, slot_end] = parser.Next<SlotId, SlotId>();
      replicaof_args.slot_range = cluster::SlotRange{slot_start, slot_end};
      if (auto err = parser.TakeError(); err || !replicaof_args.slot_range->IsValid()) {
        return nonstd::make_unexpected(ErrorReply("Invalid slot range"));
      }
    }
  }

  if (auto err = parser.TakeError(); err) {
    return nonstd::make_unexpected(err.MakeReply());
  }
  return replicaof_args;
}

// Rewrite the configuration file with runtime modified settings
GenericError RewriteConfigFile() {
  absl::CommandLineFlag* flagfile_flag = absl::FindCommandLineFlag("flagfile");
  if (!flagfile_flag || flagfile_flag->CurrentValue().empty()) {
    return GenericError("The server is running without a config file");
  }

  std::string config_file_path = flagfile_flag->CurrentValue();

  // Read original config file
  std::ifstream file(config_file_path);
  if (!file.is_open()) {
    return GenericError("Cannot read config file");
  }

  std::string original_content;
  std::string line;
  std::unordered_set<std::string> existing_flags;
  std::vector<std::string> updated_lines;
  bool in_generated_section = false;
  bool had_generated_section = false;

  // Get only runtime modified flag values (not startup config)
  std::unordered_map<std::string, std::string> current_flags;
  auto all_flags = absl::GetAllFlags();
  for (const auto& [flag_name, flag_ptr] : all_flags) {
    // Only include flags that were modified at runtime via CONFIG SET
    // We exclude 'flagfile' and other startup-only configs
    if (flag_ptr->CurrentValue() != flag_ptr->DefaultValue() && flag_name != "flagfile") {
      // Additional check: only include if the config is known to ConfigRegistry
      // This ensures we only write configs that can be modified at runtime
      auto config_names = config_registry.List(flag_name);
      if (!config_names.empty()) {
        current_flags[std::string(flag_name)] = flag_ptr->CurrentValue();
      }
    }
  }

  // Process original file line by line
  while (std::getline(file, line)) {
    std::string trimmed = line;
    trimmed.erase(0, trimmed.find_first_not_of(" \t"));

    // Skip generated section from previous rewrites
    if (trimmed == "# Generated by CONFIG REWRITE") {
      in_generated_section = true;
      had_generated_section = true;
      break;
    }

    if (!in_generated_section) {
      // Check if this line is a flag definition
      if (!trimmed.empty() && trimmed[0] == '-' && trimmed[1] == '-') {
        size_t eq_pos = trimmed.find('=');
        if (eq_pos != std::string::npos) {
          std::string flag_name = trimmed.substr(2, eq_pos - 2);
          if (current_flags.count(flag_name)) {
            // Update existing flag with current value
            updated_lines.push_back(absl::StrCat("--", flag_name, "=", current_flags[flag_name]));
            existing_flags.insert(flag_name);
          } else {
            // Keep original line if flag is not in current active flags
            updated_lines.push_back(line);
          }
        } else {
          // Keep original line as-is
          updated_lines.push_back(line);
        }
      } else {
        // Keep comments and other lines as-is
        updated_lines.push_back(line);
      }
    }
  }
  file.close();

  // Collect new flags that weren't in original config
  std::vector<std::string> new_flags;
  for (const auto& [flag_name, flag_value] : current_flags) {
    if (existing_flags.find(flag_name) == existing_flags.end()) {
      new_flags.push_back(absl::StrCat("--", flag_name, "=", flag_value));
    }
  }

  // Build final content
  std::string final_content;
  for (const auto& line : updated_lines) {
    final_content += line + "\n";
  }

  // Add new flags section if there are any
  if (!new_flags.empty()) {
    if (!final_content.empty() && final_content.back() != '\n') {
      final_content += "\n";
    }
    // Only add extra spacing if this is the first time adding generated section
    if (!had_generated_section) {
      final_content += "\n# Generated by CONFIG REWRITE\n";
    } else {
      final_content += "# Generated by CONFIG REWRITE\n";
    }
    for (const auto& new_flag : new_flags) {
      final_content += new_flag + "\n";
    }
  }

  // Atomic write using mkstemp + rename
  std::string tmp_template = config_file_path + ".tmpXXXXXX";
  int fd = mkstemp(tmp_template.data());
  if (fd == -1) {
    return GenericError("Failed to create temporary file");
  }

  size_t off = 0;
  while (off < final_content.size()) {
    ssize_t n = write(fd, final_content.c_str() + off, final_content.size() - off);
    if (n <= 0) {
      close(fd);
      unlink(tmp_template.data());
      return GenericError("Failed to write config file");
    }
    off += n;
  }

  fsync(fd);
  fchmod(fd, 0644);
  close(fd);

  if (rename(tmp_template.data(), config_file_path.c_str()) == -1) {
    unlink(tmp_template.data());
    return GenericError("Failed to rewrite config file");
  }

  return {};
}

// Returns {acked, running} for the supplied replica snapshot, reading ACKs on their owning shards.
pair<uint32_t, uint32_t> CountAckedReplicas(
    const vector<shared_ptr<DflyCmd::ReplicaInfo>>& replicas, const vector<LSN>& target_lsns,
    atomic<bool>* role_changed) ABSL_NO_THREAD_SAFETY_ANALYSIS {
  size_t n = replicas.size();
  vector<vector<bool>> shard_acked(target_lsns.size(), vector<bool>(n, true));

  shard_set->RunBriefInParallel([&](EngineShard* shard) ABSL_NO_THREAD_SAFETY_ANALYSIS {
    if (!ServerState::IsMaster()) {
      role_changed->store(true, std::memory_order_relaxed);
      return;
    }
    uint32_t sid = shard->shard_id();
    if (!shard->journal() || target_lsns[sid] == 0)
      return;

    for (size_t i = 0; i < n; i++) {
      shard_acked[sid][i] = replicas[i]->GetFlow(sid).last_acked_lsn >= target_lsns[sid];
    }
  });

  uint32_t acked = 0, running = 0;
  for (size_t i = 0; i < n; i++) {
    if (!replicas[i]->GetExecState().IsRunning())
      continue;
    ++running;
    if (rng::all_of(shard_acked, [i](const auto& shard) { return shard[i]; }))
      ++acked;
  }
  return {acked, running};
}

void SendSaveHelp(RedisReplyBuilder* rb, bool is_bgsave) {
  static constexpr string_view kSaveHelp[] = {
      "DF",
      "    Save in dragonfly-specific snapshotting format (default).",
      "RDB",
      "    Save in standard redis rdb format.",
      "CLOUD_URI",
      "    Specifies a cloud storage URI (s3://, gs://, azure://) to save the snapshot.",
      "BASENAME",
      "    The base filename for the snapshot files. <dbfilename> if omitted",
  };

  string format_line = is_bgsave ? "BGSAVE [SCHEDULE]" : "SAVE";
  format_line.append(" [DF|RDB [CLOUD_URI [BASENAME]]]. Sub-options are:");
  vector<string_view> help_arr{format_line};

  if (is_bgsave) {
    help_arr.emplace_back("SCHEDULE");
    help_arr.emplace_back("    Optional. Parsed for client compatibility (no-op).");
  }
  help_arr.insert(help_arr.end(), begin(kSaveHelp), end(kSaveHelp));
  rb->SendSimpleStrArr(help_arr);
}

// For fatal startup errors: exit() would run destructors while server fibers still run.
[[noreturn]] void ErrorAndExit(string_view reason) {
  LOG(ERROR) << reason;
  base::FlushLogs();
  std::_Exit(EXIT_FAILURE);
}

// Loads a snapshot, blocking until it finishes.
using AofLoadFn = std::function<GenericError(const string& path)>;

// Why a local save cannot become the AOF checkpoint, or an empty string.
string AofSaveError(bool dfs_format, string_view basename) {
  // TODO: RDB bases.
  if (!dfs_format)
    return "--aof supports only DFS snapshots.";
  // TODO(#8410): a save to the same name renames over the current base. A crash before the
  // manifest commit leaves the old manifest pairing the new dump with the old cuts, so replay
  // would apply the log twice. Lift this once bases carry their own cuts in aux fields.
  if (!basename.empty() && !absl::StrContains(basename, "{timestamp}"))
    return "--aof needs {timestamp} in the snapshot file name, so saves never overwrite the base";

  // The manifest names the base on one line; strftime expands %n into a newline.
  if (basename.find('\n') != string_view::npos || absl::StrContains(basename, "%n"))
    return "--aof needs a snapshot file name without newlines";

  // The AOF's own files (manifest, segments, owned bases) start with appendonly.
  if (filesystem::path(basename).filename().string().starts_with("appendonly"))
    return "--aof reserves the appendonly prefix for its own files";
  return {};
}

// How often the checkpoint fiber checks the log against the threshold.
constexpr auto kAofCheckpointCheckInterval = 1s;

// The log size at which an automatic checkpoint runs, as in Valkey; never reached if disabled.
size_t AofRewriteThreshold(size_t base_size) {
  uint32_t percentage = GetFlag(FLAGS_aof_rewrite_percentage);
  if (percentage == 0)
    return SIZE_MAX;
  size_t min_size = GetFlag(FLAGS_aof_rewrite_min_size).value;
  return max(min_size, base_size * percentage / 100);
}

// Why --aof cannot run with this configuration, or an empty string.
string AofStartupError(string_view dir) {
  if (detail::IsCloudPath(dir))
    return "--aof needs a local --dir";
  if (shard_set->pool()->at(0)->GetKind() != ProactorBase::IOURING)
    return "--aof needs io_uring";
  if (GetFlag(FLAGS_hz) <= 0)
    return "--aof needs --hz > 0, the heartbeat seals AOF blocks";
  if (GetFlag(FLAGS_experimental_cascaded_partial_sync))
    return "--aof does not support --experimental_cascaded_partial_sync, it resets journal LSNs";

  // TODO: a restarting replica full syncs anyway, so it could skip the restore instead.
  if (GetFlag(FLAGS_replicaof).has_value())
    return "--aof does not support --replicaof, send REPLICAOF once the server is up";

  // A cluster node replicates slot ranges, which a full flush on rebase would not preserve.
  if (IsClusterEnabled())
    return "--aof does not support --cluster_mode=yes";
  return AofSaveError(GetFlag(FLAGS_df_snapshot_format), GetFlag(FLAGS_dbfilename));
}

#ifdef __linux__
// Bytes of the DFS file set whose summary is base_path: <prefix>summary.dfs and every
// <prefix>NNNN.dfs, listed like FileSnapshotStorage::ListShardFiles(), since an adopted dump may
// come from a server with more shards. Exact names, so other dumps sharing the prefix don't count.
size_t AofBaseSize(string_view dir, string_view base_path) {
  string_view prefix = base_path;
  absl::ConsumeSuffix(&prefix, "summary.dfs");
  size_t size = 0;
  error_code ec;
  uintmax_t summary_size = filesystem::file_size(filesystem::path(dir) / base_path, ec);
  if (!ec)
    size += summary_size;

  io::Result<io::StatShortVec> files = io::StatFiles(absl::StrCat(dir, "/", prefix, "????.dfs"));
  if (!files)
    return size;
  for (const io::StatShort& file : *files) {
    string_view name = string_view(file.name).substr(file.name.rfind('/') + 1);
    if (absl::ConsumePrefix(&name, prefix) && absl::ConsumeSuffix(&name, ".dfs") &&
        rng::all_of(name, absl::ascii_isdigit)) {
      size += file.size;
    }
  }
  return size;
}

// Makes a finished save the AOF base: commits the manifest, then deletes the segments below the
// cut. The save itself succeeded, so a failure here is only logged. Returns the new base's size if
// the checkpoint committed.
optional<size_t> CommitAofCheckpoint(const string& base_file, bool owned,
                                     const vector<AofManifest::Cut>& cuts) {
  string dir = GetFlag(FLAGS_dir).empty() ? "." : GetFlag(FLAGS_dir);
  io::Result<AofManifest> manifest = ReadAofManifest(dir);
  if (!manifest) {
    LOG(ERROR) << "AOF checkpoint not committed: " << manifest.error().message();
    return nullopt;
  }
  manifest->state = AofManifest::State::kActive;
  manifest->checkpoint_id++;
  manifest->base_owned = owned;
  manifest->base_path = filesystem::path(base_file).filename().string();
  manifest->cuts = cuts;
  if (error_code ec = WriteAofManifest(dir, *manifest); ec) {
    LOG(ERROR) << "AOF checkpoint not committed: " << ec.message();
    return nullopt;
  }
  LOG(INFO) << "AOF checkpoint " << manifest->checkpoint_id << " committed, base "
            << manifest->base_path;

  shard_set->RunBlockingInParallel([&](EngineShard* shard) {
    if (AofStreamer* streamer = shard->aof_streamer(); streamer)
      streamer->OnCheckpoint(cuts[shard->shard_id()].lsn);
  });
  // Also deletes the previous base if the AOF owned it.
  AofGcOptions gc{.remove_discarded = true, .remove_other_shards = true};
  if (error_code ec = CollectAofGarbage(dir, *manifest, gc); ec)
    LOG(WARNING) << "Failed to remove AOF segments below the cut: " << ec.message();
  return AofBaseSize(dir, manifest->base_path);
}
#endif

// Starts every shard's AofStreamer where its log resumes. False if any failed.
bool StartStreamers(string_view dir, const vector<AofResume>& resume) {
  atomic_bool failed = false;
  shard_set->RunBlockingInParallel([&](EngineShard* shard) {
    ShardId sid = shard->shard_id();
    auto streamer = make_unique<AofStreamer>(string(dir), sid, shard_set->size());
    const AofResume& r = resume[sid];
    if (error_code ec = streamer->Start(r.seq, r.next_lsn, r.log_size); ec) {
      LOG(ERROR) << "Failed to start AOF on shard " << sid << ": " << ec.message();
      failed = true;
      return;
    }
    shard->set_aof_streamer(std::move(streamer));
  });
  return !failed;
}

// Turns expiry and eviction on or off on every shard.
void AllowExpiryOnAllShards(bool allowed) {
  shard_set->RunBriefInParallel([allowed](EngineShard* shard) {
    namespaces->GetDefaultNamespace().GetDbSlice(shard->shard_id()).SetExpireAllowed(allowed);
  });
}

#ifdef __linux__
// Loads the base named by the manifest, or exits. False if a shutdown stopped it.
bool LoadAofBase(string_view dir, const string& base_path, const AofLoadFn& load) {
  string path = absl::StrCat(dir, "/", base_path);

  // The user may have deleted or moved a dump that is the base.
  if (access(path.c_str(), F_OK) != 0)
    ErrorAndExit(absl::StrCat("the AOF base ", path, " is missing"));
  if (GenericError ec = load(path); ec) {
    // A shutdown rejects the load's commands: it stops the restore, it is no failure.
    if (ServerState::tlocal()->gstate() == GlobalState::SHUTTING_DOWN)
      return false;
    ErrorAndExit(absl::StrCat("failed to load the AOF base ", path, ": ", ec.Format()));
  }
  return true;
}

// The --dbfilename dump a first start adopts as its base, empty if none. Exits if it cannot tell.
string FindDumpToAdopt(string_view dir, detail::SnapshotStorage* storage) {
  auto dump = storage->LoadPath(dir, GetFlag(FLAGS_dbfilename));
  if (!dump && error_code(dump.error()) != errc::no_such_file_or_directory)
    ErrorAndExit(absl::StrCat("failed to find the dump to adopt: ", dump.error().Format()));
  if (!dump || dump->empty())
    return {};

  // TODO: adopt RDB dumps too.
  if (!absl::EndsWith(*dump, "summary.dfs"))
    ErrorAndExit(absl::StrCat("--aof adopts only DFS dumps for now, found ", *dump));
  return *dump;
}

// First start: adopts the --dbfilename dump, if any, as the base instead of taking a snapshot.
// Returns the base, empty if none, or nullopt if a shutdown stopped it: the manifest stays
// bootstrapping, so the next start redoes it.
optional<string> BootstrapAof(string_view dir, const string& adopt_path, const AofLoadFn& load) {
  AofManifest manifest;

  // Nothing is logged before the load finishes, so every shard's cut is the journal's first lsn.
  manifest.cuts.assign(shard_set->size(), {0, 1});
  if (error_code ec = WriteAofManifest(dir, manifest); ec)
    ErrorAndExit(absl::StrCat("failed to write the AOF manifest: ", ec.message()));

  if (!adopt_path.empty()) {
    // TODO: record the dump's identity, in case it is replaced before the next start.
    manifest.base_path = filesystem::path(adopt_path).filename().string();
    if (!LoadAofBase(dir, manifest.base_path, load))
      return nullopt;
  }

  // A shutdown that came after the load: no streamers; the next start redoes the bootstrap.
  if (ServerState::tlocal()->gstate() == GlobalState::SHUTTING_DOWN)
    return nullopt;
  if (!StartStreamers(dir, vector<AofResume>(shard_set->size())))
    ErrorAndExit("failed to open AOF segments");

  // Committed once the cut segments exist, so an active manifest always has them.
  manifest.state = AofManifest::State::kActive;
  if (error_code ec = WriteAofManifest(dir, manifest); ec)
    ErrorAndExit(absl::StrCat("failed to write the AOF manifest: ", ec.message()));
  return manifest.base_path;
}

// Starts the streamers paused, in new segments past the existing ones, so every file stays until a
// new base commits.
void StartPausedStreamers(string_view dir, const AofManifest& manifest) {
  io::Result<vector<string>> files = ListAofFiles(dir);
  if (!files)
    ErrorAndExit(absl::StrCat("failed to list AOF files: ", files.error().message()));
  vector<AofResume> resume(shard_set->size());
  for (ShardId sid = 0; sid < resume.size() && sid < manifest.cuts.size(); ++sid)
    resume[sid].seq = manifest.cuts[sid].seq;
  for (const string& path : *files) {
    string_view name = string_view(path).substr(path.rfind('/') + 1);
    if (!absl::ConsumeSuffix(&name, ".tmp"))
      absl::ConsumeSuffix(&name, ".discarded");
    uint32_t sid;
    uint64_t seq;
    if (AofSegmentWriter::ParseSegmentName(name, &sid, &seq) && sid < resume.size())
      resume[sid].seq = max(resume[sid].seq, seq + 1);
  }
  if (!StartStreamers(dir, resume))
    ErrorAndExit("failed to open AOF segments");
  shard_set->RunBriefInParallel([](EngineShard* shard) { shard->aof_streamer()->Pause(); });
}

void ResumeRebasing(string_view dir, const AofManifest& manifest) {
  LOG(WARNING) << "AOF manifest is rebasing: a full sync was interrupted. Starting empty; the old "
                  "AOF files stay until a new base commits";
  StartPausedStreamers(dir, manifest);
}

// A REPLICAOF cancelled the restore: its full sync replaces the data. The manifest is marked
// rebasing, every file stays until a new base commits, and appending is paused.
void CancelAofRestore(string_view dir, const AofManifest& manifest) {
  LOG(INFO) << "AOF restore cancelled by REPLICAOF: a full sync replaces the data";
  AofManifest rebasing = manifest;
  rebasing.state = AofManifest::State::kRebasing;
  if (error_code ec = WriteAofManifest(dir, rebasing); ec)
    ErrorAndExit(absl::StrCat("failed to mark the AOF manifest rebasing: ", ec.message()));
  StartPausedStreamers(dir, manifest);
  AllowExpiryOnAllShards(true);
}

enum class AofResumeResult : uint8_t {
  kResumed,

  // A shutdown stopped it: nothing was appended, so the next start replays again.
  kStopped,

  // A REPLICAOF cancelled it, see CancelAofRestore().
  kCancelled,

  // The log was written by another shard count: the old chains cannot continue, so appending is
  // paused and a checkpoint must replace them before serving.
  kNeedsCheckpoint,
};

// Loads the manifest's base, replays the log on top and resumes it. The caller holds LOADING.
AofResumeResult ResumeAof(string_view dir, const AofManifest& manifest, Service* service,
                          const AofRestoreState* restore, const AofLoadFn& load) {
  // A crash during a shard count change can leave empty segments whose header has another shard
  // count than the manifest. Set them aside, or replay refuses them.
  if (error_code ec = DiscardMismatchedShardCountSegments(dir, manifest); ec)
    ErrorAndExit(absl::StrCat("failed to discard AOF segments: ", ec.message()));
  AofGcOptions gc{.remove_tmp = true, .remove_other_shards = true};
  if (error_code ec = CollectAofGarbage(dir, manifest, gc); ec)
    ErrorAndExit(absl::StrCat("failed to remove stale AOF files: ", ec.message()));

  // No expiry or eviction from the base load until the streamers run: a key may pass its deadline
  // before a later record, such as PERSIST, changes it, and commands allowed while LOADING (SCAN)
  // would expire it. Resumed once the streamers run, so every expiry is logged.
  AllowExpiryOnAllShards(false);

  // TODO(#8410): RdbLoader still drops keys whose TTL passed (ShouldDiscardKey), so a key the log
  // later PERSISTs is lost. The base must load as it was, as Valkey does for AOF preambles.
  if (!manifest.base_path.empty() && !LoadAofBase(dir, manifest.base_path, load))
    return AofResumeResult::kStopped;

  // A shutdown that came after the base loaded: nothing to replay or append.
  if (ServerState::tlocal()->gstate() == GlobalState::SHUTTING_DOWN)
    return AofResumeResult::kStopped;
  vector<AofResume> resume;
  if (error_code ec = ReplayAof(dir, manifest, service, &restore->cancel, &resume); ec) {
    if (ServerState::tlocal()->gstate() == GlobalState::SHUTTING_DOWN)
      return AofResumeResult::kStopped;
    if (ec != errc::operation_canceled)
      ErrorAndExit(absl::StrCat("AOF replay failed: ", ec.message()));
    CancelAofRestore(dir, manifest);
    return AofResumeResult::kCancelled;
  }

  // A replay that ended without noticing a shutdown, e.g. an empty log.
  if (ServerState::tlocal()->gstate() == GlobalState::SHUTTING_DOWN)
    return AofResumeResult::kStopped;
  if (resume.empty()) {
    LOG(INFO) << "AOF replayed " << manifest.cuts.size() << " chains into " << shard_set->size()
              << " shards; a checkpoint replaces them before serving";
    StartPausedStreamers(dir, manifest);
    return AofResumeResult::kNeedsCheckpoint;
  }
  if (!StartStreamers(dir, resume))
    ErrorAndExit("failed to open AOF segments");

  AllowExpiryOnAllShards(true);
  return AofResumeResult::kResumed;
}
#endif

// The AOF base the server started from.
struct AofBase {
  // Summary file name, empty without a base.
  string file;

  // Bytes on disk of the base: the summary plus every shard file.
  size_t size = 0;

  // The manifest was rebasing: nothing was loaded and appending is paused.
  bool rebasing = false;

  // A shutdown stopped the restore: nothing was appended and no streamer runs.
  bool cancelled = false;

  // The log was written by another shard count: appending is paused and expiry is off, and a
  // checkpoint must replace the old chains before serving.
  bool needs_checkpoint = false;
};

// How startup restores the AOF, decided before the server listens.
struct AofStartPlan {
  enum class Kind : uint8_t { kBootstrap, kResume, kRebasing };
  Kind kind = Kind::kBootstrap;

  // kResume and kRebasing.
  AofManifest manifest;

  // kBootstrap: the --dbfilename dump to adopt, empty if none.
  string adopt_path;
};

// Checks the configuration and the AOF files, so a misconfiguration or a missing file fails before
// the server listens. Exits if startup cannot proceed.
AofStartPlan PrepareAof(const string& dir, detail::SnapshotStorage* storage) {
  if (string reason = AofStartupError(dir); !reason.empty())
    ErrorAndExit(reason);

#ifdef __linux__
  AofStartPlan plan;
  shard_set->pool()->GetNextProactor()->Await([&] {
    io::Result<AofManifest> manifest = ReadAofManifest(dir);
    if (!manifest && manifest.error() != errc::no_such_file_or_directory)
      ErrorAndExit(absl::StrCat("failed to read the AOF manifest: ", manifest.error().message()));

    // We crashed during the first start: its files are incomplete, so start over.
    if (manifest && manifest->state == AofManifest::State::kBootstrapping) {
      LOG(WARNING) << "Redoing an interrupted AOF bootstrap";
      if (error_code ec = RemoveAofFilesExceptManifest(dir); ec)
        ErrorAndExit(absl::StrCat("failed to remove AOF files: ", ec.message()));
      plan.adopt_path = FindDumpToAdopt(dir, storage);
      return;
    }
    if (manifest) {
      plan.kind = manifest->state == AofManifest::State::kRebasing ? AofStartPlan::Kind::kRebasing
                                                                   : AofStartPlan::Kind::kResume;

      // The user may have deleted or moved a dump that is the base.
      string base = absl::StrCat(dir, "/", manifest->base_path);
      if (plan.kind == AofStartPlan::Kind::kResume && !manifest->base_path.empty() &&
          access(base.c_str(), F_OK) != 0) {
        ErrorAndExit(absl::StrCat("the AOF base ", base, " is missing"));
      }
      plan.manifest = std::move(*manifest);
      return;
    }

    io::Result<vector<string>> files = ListAofFiles(dir);
    if (!files)
      ErrorAndExit(absl::StrCat("failed to list AOF files: ", files.error().message()));

    // A tmp file only shows that a write never completed, e.g. a crash during the first manifest
    // write, not that an AOF existed. The bootstrap overwrites it.
    erase_if(*files, [](const string& path) { return path.ends_with(".tmp"); });

    // A lost manifest: loading --dbfilename could silently replace a newer AOF.
    if (!files->empty())
      ErrorAndExit(absl::StrCat("AOF files in ", dir, " but no manifest, e.g. ", files->front()));
    plan.adopt_path = FindDumpToAdopt(dir, storage);
  });
  return plan;
#else
  ErrorAndExit("--aof is supported only on Linux");
#endif
}

// Restores the data the plan describes, then starts logging. Runs in a fiber while the server is
// LOADING, held by the caller. Exits if it cannot.
AofBase RunAof(const string& dir, const AofStartPlan& plan, Service* service,
               const AofRestoreState* restore, const AofLoadFn& load) {
#ifdef __linux__
  string base_path;
  AofBase base;
  switch (plan.kind) {
    case AofStartPlan::Kind::kBootstrap:
      if (optional<string> path = BootstrapAof(dir, plan.adopt_path, load); path)
        base_path = std::move(*path);
      else
        base.cancelled = true;
      break;
    case AofStartPlan::Kind::kRebasing:
      ResumeRebasing(dir, plan.manifest);
      base.rebasing = true;
      break;
    case AofStartPlan::Kind::kResume:
      switch (ResumeAof(dir, plan.manifest, service, restore, load)) {
        case AofResumeResult::kResumed:
          base_path = plan.manifest.base_path;
          break;
        case AofResumeResult::kStopped:
          base.cancelled = true;
          break;
        case AofResumeResult::kCancelled:
          base.rebasing = true;
          break;
        case AofResumeResult::kNeedsCheckpoint:
          base_path = plan.manifest.base_path;
          base.needs_checkpoint = true;
          break;
      }
      break;
  }
  if (base.cancelled) {
    LOG(INFO) << "AOF restore stopped by shutdown";
    return base;
  }
  base.file = base_path;
  base.size = base_path.empty() ? 0 : AofBaseSize(dir, base_path);
  return base;
#else
  return {};
#endif
}

// Seals, writes and syncs every shard's AOF.
void StopAof() {
  shard_set->RunBlockingInParallel([](EngineShard* shard) {
    if (AofStreamer* streamer = shard->aof_streamer(); streamer) {
      error_code ec = streamer->Shutdown();
      LOG_IF(ERROR, ec) << "AOF shutdown failed on shard " << shard->shard_id() << ": "
                        << ec.message();
      shard->set_aof_streamer(nullptr);
    }
  });
}

// Appends the AOF fields of INFO persistence.
void AppendAofInfo(const SaveInfoData& save_info, const Metrics& m, string* info) {
  auto append = [info](const absl::AlphaNum& key, const absl::AlphaNum& val) {
    absl::StrAppend(info, key, ":", val, "\r\n");
  };

  // Like Valkey: aof_enabled always, the rest only with --aof.
  bool aof_enabled = GetFlag(FLAGS_aof);
  append("aof_enabled", aof_enabled);
  if (!aof_enabled)
    return;

  // Collected by GetMetrics() in its pass over the shards, sorted by shard id.
  vector<AofStats> per_shard;
  for (const auto& [sid, st] : m.aof_stats)
    per_shard.push_back(st);

  // The log size is summed; the write status is ok only if every shard's is.
  bool write_ok = true;
  uint64_t log_size = 0;
  for (const AofStats& st : per_shard) {
    write_ok &= st.write_ok;
    log_size += st.log_size;
  }

  // Listed in shard order, so a shard that falls behind can be found.
  auto per_shard_list = [&](auto get) {
    return absl::StrJoin(per_shard, ",",
                         [get](string* out, const AofStats& st) { absl::StrAppend(out, get(st)); });
  };

  // rebasing: no committed base covers the data in memory yet (a replica's full sync).
  append("aof_state", save_info.aof_rebase == AofRebase::kNone ? "active" : "rebasing");
  append("aof_rewrite_in_progress", static_cast<int>(save_info.aof_checkpoint_in_progress));
  append("aof_last_bgrewrite_status", save_info.aof_last_checkpoint_ok ? "ok" : "err");
  append("aof_last_write_status", write_ok ? "ok" : "err");
  append("aof_current_size", log_size);
  append("aof_base_size", save_info.aof_base_size);
  append("aof_base_file", save_info.aof_base_file);
  append("aof_rewrite_trigger_size", AofRewriteThreshold(save_info.aof_base_size));
  append("aof_checkpoint_failures", save_info.aof_checkpoint_failures);
  append("aof_buffered_bytes",
         per_shard_list([](const AofStats& st) { return st.buffered_bytes; }));
  append("aof_unsynced_bytes",
         per_shard_list([](const AofStats& st) { return st.unsynced_bytes; }));
  append("aof_throttle_usec", per_shard_list([](const AofStats& st) { return st.throttle_usec; }));

  // Cumulative, so a scraper sees every sync: rate(usec) / rate(count) is the mean latency.
  append("aof_fsync_count", per_shard_list([](const AofStats& st) { return st.fsync.count; }));
  append("aof_fsync_usec_total", per_shard_list([](const AofStats& st) { return st.fsync.usec; }));
  append("aof_delayed_fsync", per_shard_list([](const AofStats& st) { return st.fsync.delayed; }));
}

}  // namespace

bool ValidateNotifyKeyspaceEventsFlag() {
  const string value = absl::GetFlag(FLAGS_notify_keyspace_events);
  if (!value.empty() && !absl::EqualsIgnoreCase(value, "EX")) {
    LOG(ERROR) << "Invalid notify_keyspace_events value, only Ex is currently supported";
    return false;
  }
  return true;
}

bool ValidateServerTlsFlags() {
  if (!absl::GetFlag(FLAGS_tls)) {
    return true;
  }

  bool has_auth = false;

  if (!dfly::GetPassword().empty()) {
    has_auth = true;
  }

  if (acl::AuthValidator::IsEnabled()) {
    has_auth = true;
  }

  if (!(absl::GetFlag(FLAGS_tls_ca_cert_file).empty() &&
        absl::GetFlag(FLAGS_tls_ca_cert_dir).empty())) {
    has_auth = true;
  }

  if (!has_auth) {
    LOG(ERROR) << "TLS configured but no authentication method is used!";
    return false;
  }

  return true;
}

namespace {

// Saving a list reads its offloaded nodes from disk in the middle of the entry, which suspends.
// Concurrent writes may serialize other keys into the same buffer meanwhile. The DF format keeps
// them out of the entry with tagged chunks or the stream mutex; the RDB format has neither.
// Disabling the flag at runtime leaves already offloaded nodes on disk, which this does not catch.
bool TieredListNodesEnabled() {
#ifdef WITH_TIERING
  return !GetFlag(FLAGS_tiered_prefix).empty() && GetFlag(FLAGS_tiered_experimental_list_support);
#else
  return false;
#endif
}

constexpr string_view kRdbWithTieredListsErr =
    "RDB format is not supported with --tiered_experimental_list_support, use the DF format";

}  // namespace

bool ValidateSnapshotFilenameFlags() {
  auto ec = detail::ValidateFilename(GetFlag(FLAGS_dbfilename), GetFlag(FLAGS_df_snapshot_format));
  if (ec) {
    LOG(ERROR) << ec.Format();
    return false;
  }
  if (!GetFlag(FLAGS_df_snapshot_format) && TieredListNodesEnabled()) {
    LOG(ERROR) << kRdbWithTieredListsErr;
    return false;
  }
  return true;
}

void SlowLogGet(facade::ParsedArgs args, std::string_view sub_cmd, util::ProactorPool* pp,
                CommandContext* cmd_cntx) {
  size_t requested_slow_log_length = 10;
  size_t argc = args.size();
  if (argc >= 3) {
    return cmd_cntx->SendError(facade::UnknownSubCmd(sub_cmd, "SLOWLOG"), facade::kSyntaxErrType);
  } else if (argc == 2) {
    string_view length = args[1];
    int64_t num;
    if ((!absl::SimpleAtoi(length, &num)) || (num < -1)) {
      return cmd_cntx->SendError("count should be greater than or equal to -1",
                                 facade::kSyntaxErrType);
    }
    requested_slow_log_length = num == -1 ? UINT32_MAX : static_cast<size_t>(num);
  }

  // gather all the individual slowlogs from all the fibers and sort them by their timestamp
  std::vector<boost::circular_buffer<SlowLogEntry>> entries(pp->size());
  pp->AwaitFiberOnAll([&](auto index, auto* context) {
    auto shard_entries = ServerState::tlocal()->GetSlowLog().Entries();
    entries[index] = shard_entries;
  });

  std::vector<std::pair<SlowLogEntry, unsigned>> merged_slow_log;
  for (size_t i = 0; i < entries.size(); ++i) {
    for (const auto& log_item : entries[i]) {
      merged_slow_log.emplace_back(log_item, i);
    }
  }

  rng::sort(merged_slow_log, [](const auto& e1, const auto& e2) {
    return e1.first.unix_ts_usec > e2.first.unix_ts_usec;
  });

  requested_slow_log_length = std::min(merged_slow_log.size(), requested_slow_log_length);

  auto* rb = static_cast<facade::RedisReplyBuilder*>(cmd_cntx->rb());
  rb->StartArray(requested_slow_log_length);
  for (size_t i = 0; i < requested_slow_log_length; ++i) {
    const auto& entry = merged_slow_log[i].first;
    const auto& args = entry.cmd_args;

    rb->StartArray(6);

    rb->SendLong(entry.entry_id * pp->size() + merged_slow_log[i].second);
    rb->SendLong(entry.unix_ts_usec / 1000000);
    rb->SendLong(entry.exec_time_usec);

    // if we truncated the args, there is one pseudo-element containing the number of truncated
    // args that we must add, so the result length is increased by 1
    size_t len = args.size() + int(args.size() < entry.original_length);

    rb->StartArray(len);

    for (const auto& arg : args) {
      if (arg.second > 0) {
        auto suffix = absl::StrCat("... (", arg.second, " more bytes)");
        auto cmd_arg = arg.first.substr(0, kMaximumSlowlogArgLength - suffix.length());
        rb->SendBulkString(absl::StrCat(cmd_arg, suffix));
      } else {
        rb->SendBulkString(arg.first);
      }
    }
    // if we truncated arguments - add a special string to indicate that.
    if (args.size() < entry.original_length) {
      rb->SendBulkString(
          absl::StrCat("... (", entry.original_length - args.size(), " more arguments)"));
    }

    rb->SendBulkString(entry.client_ip);
    rb->SendBulkString(entry.client_name);
  }
}

std::optional<fb2::Fiber> Pause(std::vector<facade::Listener*> listeners, Namespace* ns,
                                facade::Connection* conn, ClientPause pause_state,
                                std::function<bool()> is_pause_in_progress,
                                std::function<void()> maybe_cleanup) {
  // Track connections and set pause state to be able to wait until all running transactions read
  // the new pause state. Exlude already paused commands from the busy count. Exlude tracking
  // blocked connections because: a) If the connection is blocked it is puased. b) We read pause
  // state after waking from blocking so if the trasaction was waken by another running
  //    command that did not pause on the new state yet we will pause after waking up.
  DispatchTracker tracker{listeners, conn, true /* ignore paused commands */,
                          true /*ignore blocking*/};
  shard_set->pool()->AwaitFiberOnAll([&tracker, pause_state](unsigned, util::ProactorBase*) {
    // Commands don't suspend before checking the pause state, so
    // it's impossible to deadlock on waiting for a command that will be paused.
    tracker.TrackOnThread();
    ServerState::tlocal()->SetPauseState(pause_state, true);
  });

  // Wait for all busy commands to finish running before replying to guarantee
  // that no more (write) operations will occur.
  const absl::Duration kDispatchTimeout = absl::Seconds(absl::GetFlag(FLAGS_pause_wait_timeout));
  if (!tracker.Wait(kDispatchTimeout)) {
    LOG(WARNING) << "Couldn't wait for commands to finish dispatching in " << kDispatchTimeout;
    shard_set->pool()->AwaitBrief([pause_state](unsigned, util::ProactorBase*) {
      ServerState::tlocal()->SetPauseState(pause_state, false);
    });
    return std::nullopt;
  }

  // We should not expire/evict keys while clients are paused.
  shard_set->RunBriefInParallel(
      [ns](EngineShard* shard) { ns->GetDbSlice(shard->shard_id()).SetExpireAllowed(false); });

  return fb2::Fiber("client_pause",
                    [is_pause_in_progress, pause_state, ns, maybe_cleanup]() mutable {
                      // On server shutdown we sleep 10ms to make sure all running task finish,
                      // therefore 10ms steps ensure this fiber will not left hanging .
                      constexpr auto step = 10ms;
                      while (is_pause_in_progress()) {
                        ThisFiber::SleepFor(step);
                      }

                      ServerState& etl = *ServerState::tlocal();
                      if (etl.gstate() != GlobalState::SHUTTING_DOWN) {
                        shard_set->pool()->AwaitFiberOnAll([pause_state](util::ProactorBase* pb) {
                          ServerState::tlocal()->SetPauseState(pause_state, false);
                        });
                        shard_set->RunBriefInParallel([ns](EngineShard* shard) {
                          ns->GetDbSlice(shard->shard_id()).SetExpireAllowed(true);
                        });
                      }
                      if (maybe_cleanup) {
                        maybe_cleanup();
                      }
                    });
}

ServerFamily::ServerFamily(Service* service) : service_(*service) {
  start_time_ = time(NULL);
  thread_safe_save_info_.Update([this](SaveInfoData* data) { data->save_time = start_time_; });
  script_mgr_.reset(new ScriptMgr());

  {
    absl::InsecureBitGen eng;
    string master_replid = GetRandomHex(eng, CONFIG_RUN_ID_SIZE);
    DCHECK_EQ(CONFIG_RUN_ID_SIZE, master_replid.size());
    replica_manager_ = make_unique<ReplicaManager>(service, std::move(master_replid),
                                                   [this] { UnblockAllClients(); });
  }

  // Note: startup flag validation (TLS + snapshot filename) runs in main() before the proactor
  // pool starts. Calling exit() here - after pool->Run() - would tear down the live fiber
  // runtime and can abort (SIGABRT). Keep these checks out of this ctor.

  dfly_cmd_ = make_unique<DflyCmd>(this);
  legacy_format_metrics_ = GetFlag(FLAGS_keep_legacy_memory_metrics);
}

ServerFamily::~ServerFamily() {
}

void SetMaxClients(std::vector<facade::Listener*>& listeners, uint32_t maxclients) {
  for (auto* listener : listeners) {
    if (!listener->IsPrivilegedInterface()) {
      listener->socket()->proactor()->Await(
          [listener, maxclients]() { listener->SetMaxClients(maxclients); });
    }
  }
}

void SetSlowLogMaxLen(util::ProactorPool& pool, uint32_t val) {
  pool.AwaitFiberOnAll(
      [&val](auto index, auto* context) { ServerState::tlocal()->GetSlowLog().ChangeLength(val); });
}

void SetSlowLogThreshold(util::ProactorPool& pool, int32_t val) {
  pool.AwaitFiberOnAll([val](auto index, auto* context) {
    ServerState::tlocal()->log_slower_than_usec = val < 0 ? UINT32_MAX : uint32_t(val);
  });
}

void ServerFamily::Init(util::AcceptServer* acceptor, std::vector<facade::Listener*> listeners) {
  CHECK(acceptor_ == nullptr);
  acceptor_ = acceptor;
  listeners_ = std::move(listeners);

  auto os_string = GetOSString();
  LOG_FIRST_N(INFO, 1) << "Host OS: " << os_string << " with " << shard_set->pool()->size()
                       << " threads";
  SetMaxClients(listeners_, absl::GetFlag(FLAGS_maxclients));
  config_registry.RegisterSetter<uint32_t>(
      "maxclients", [this](uint32_t val) { SetMaxClients(listeners_, val); });

  SetSlowLogThreshold(service_.proactor_pool(), absl::GetFlag(FLAGS_slowlog_log_slower_than));
  config_registry.RegisterMutable("slowlog_log_slower_than",
                                  [this](const absl::CommandLineFlag& flag) {
                                    auto res = flag.TryGet<int32_t>();
                                    if (res.has_value())
                                      SetSlowLogThreshold(service_.proactor_pool(), res.value());
                                    return res.has_value();
                                  });
  SetSlowLogMaxLen(service_.proactor_pool(), absl::GetFlag(FLAGS_slowlog_max_len));
  config_registry.RegisterSetter<uint32_t>(
      "slowlog_max_len", [this](uint32_t val) { SetSlowLogMaxLen(service_.proactor_pool(), val); });

  // We only reconfigure TLS when the 'tls' config key changes. Therefore to
  // update TLS certs, first update tls_cert_file, then set 'tls true'.
  config_registry.RegisterMutable("tls", [this](const absl::CommandLineFlag& flag) {
    if (!ValidateServerTlsFlags()) {
      return false;
    }
#ifdef DFLY_USE_SSL
    // Build the new context before touching any listener: a bad cert/key must fail here, not
    // midway through the listeners (a failed callback only rolls back the flag value, so a
    // partial switch would leave listeners split between old and new TLS state).
    SSL_CTX* ctx = nullptr;
    if (absl::GetFlag(FLAGS_tls)) {
      ctx = facade::CreateSslCntx(facade::TlsContextRole::SERVER);
      if (!ctx) {
        return false;
      }
    }
    for (facade::Listener* l : listeners_) {
      // Must reconfigure in the listener proactor to avoid a race.
      l->socket()->proactor()->Await([l, ctx] { l->ApplyTlsCtx(ctx); });
    }
    if (ctx) {
      SSL_CTX_free(ctx);
    }
#endif
    return true;
  });
  config_registry.RegisterMutable("tls_cert_file");
  config_registry.RegisterMutable("tls_key_file");
  config_registry.RegisterMutable("tls_ca_cert_file");
  config_registry.RegisterMutable("tls_ca_cert_dir");
  config_registry.RegisterMutable("replica_priority");
  config_registry.RegisterMutable("lua_undeclared_keys_shas");
  config_registry.RegisterMutable("lua_float_as_int_shas");

  pb_task_ = shard_set->pool()->GetNextProactor();
  if (pb_task_->GetKind() == ProactorBase::EPOLL) {
    fq_threadpool_.reset(new fb2::FiberQueueThreadPool(absl::GetFlag(FLAGS_epoll_file_threads)));
  }

  string flag_dir = GetFlag(FLAGS_dir);

  if (detail::IsCloudPath(flag_dir)) {
    auto res = detail::CreateCloudSnapshotStorage(flag_dir);
    if (!res) {
      LOG(ERROR) << res.error().Format();
      exit(1);
    }
    snapshot_storage_ = std::move(*res);
  } else {
    snapshot_storage_ = std::make_shared<detail::FileSnapshotStorage>(fq_threadpool_.get());
  }

  if (GetFlag(FLAGS_aof)) {
    string dir = flag_dir.empty() ? "." : flag_dir;
    AofStartPlan plan = PrepareAof(dir, snapshot_storage_.get());

    // Clients get -LOADING until the base is loaded, the log replayed and the streamers run. Held
    // for the whole restore, so no client write lands between the base load and the replay.
    CHECK(service_.RequestLoadingState());
    aof_restore_.done.Start(1);
    load_fiber_ = service_.proactor_pool().GetNextProactor()->LaunchFiber(
        "aof_load", [this, dir, plan = std::move(plan)] {
          AofBase base = RunAof(dir, plan, &service_, &aof_restore_, [this](const string& path) {
            return Load(path, LoadExistingKeys::kFail).Get();
          });
          if (base.cancelled) {
            service_.RemoveLoadingState();
            aof_restore_.done.Dec();
            return;
          }
          thread_safe_save_info_.Update([&base](SaveInfoData* data) {
            data->aof_base_file = base.file;
            data->aof_base_size = base.size;
            data->aof_rebase = base.rebasing ? AofRebase::kSyncing : AofRebase::kNone;
          });

          // Still LOADING, so no client write lands before the new base covers the replayed data.
          // A failure exits: the old manifest and chains stay, so the next start retries.
          if (base.needs_checkpoint) {
            if (GenericError ec = DoAofCheckpoint(/*ignore_state=*/true);
                ec && ServerState::tlocal()->gstate() != GlobalState::SHUTTING_DOWN) {
              ErrorAndExit(
                  absl::StrCat("AOF checkpoint after a shard count change failed: ", ec.Format()));
            }
            AllowExpiryOnAllShards(true);
          }
          aof_checkpoint_fb_ = service_.proactor_pool().GetNextProactor()->LaunchFiber(
              "aof_checkpoint", [this] { AofCheckpointScheduling(); });
          service_.RemoveLoadingState();
          aof_restore_.done.Dec();
        });
  } else if (ReplicaOfFlag flag = GetFlag(FLAGS_replicaof); flag.has_value()) {
    // check for '--replicaof' before loading anything
    service_.proactor_pool().GetNextProactor()->Await(
        [this, &flag]() { this->Replicate(flag.host, flag.port); });
  } else {
    LoadFromSnapshot();
  }

  const auto create_snapshot_schedule_fb = [this] {
    snapshot_schedule_fb_ =
        service_.proactor_pool().GetNextProactor()->LaunchFiber([this] { SnapshotScheduling(); });
  };
  config_registry.RegisterMutable(
      "snapshot_cron", [this, create_snapshot_schedule_fb](const absl::CommandLineFlag& flag) {
        JoinSnapshotSchedule();
        create_snapshot_schedule_fb();
        return true;
      });
  create_snapshot_schedule_fb();
}

void ServerFamily::LoadFromSnapshot() {
  {
    util::fb2::LockGuard lk{loading_stats_mu_};
    loading_stats_.restore_count++;
  }

  const auto load_path_result =
      snapshot_storage_->LoadPath(GetFlag(FLAGS_dir), GetFlag(FLAGS_dbfilename));

  if (load_path_result) {
    const std::string& load_path = *load_path_result;
    if (!load_path.empty()) {
      auto scope = service_.EnterExclusiveLoading();
      if (!scope)
        ErrorAndExit("Failed to load snapshot: the server is not active");
      auto future = Load(load_path, LoadExistingKeys::kFail);
      load_fiber_ = service_.proactor_pool().GetNextProactor()->LaunchFiber(
          [future, scope = std::move(*scope)]() mutable {
            // Wait for load to finish in a dedicated fiber; the scope ends with it.
            if (future.Get())
              ErrorAndExit("Failed to load snapshot");
          });
    }
  } else {
    if (std::error_code(load_path_result.error()) == std::errc::no_such_file_or_directory) {
      LOG(WARNING) << "Load snapshot: No snapshot found";
    } else {
      loading_stats_mu_.lock();
      loading_stats_.failed_restore_count++;
      loading_stats_mu_.unlock();
      ErrorAndExit(
          absl::StrCat("Failed to load snapshot with error: ", load_path_result.error().Format()));
    }
  }
}

void ServerFamily::JoinSnapshotSchedule() {
  schedule_done_.Notify();
  snapshot_schedule_fb_.JoinIfNeeded();
  schedule_done_.Reset();
}

void ServerFamily::Shutdown() {
  VLOG(1) << "ServerFamily::Shutdown";

  load_fiber_.JoinIfNeeded();

  JoinSnapshotSchedule();

  // Before StopAof(): an automatic checkpoint needs the streamers.
  aof_checkpoint_stop_.store(true, memory_order_release);
  aof_checkpoint_wake_.Notify();
  aof_checkpoint_fb_.JoinIfNeeded();

  bg_save_fb_.JoinIfNeeded();

  // With --aof, the log already holds the data, and a save could overwrite the base.
  if (save_on_shutdown_ && !absl::GetFlag(FLAGS_dbfilename).empty() && !GetFlag(FLAGS_aof)) {
    shard_set->pool()->GetNextProactor()->Await([this]() ABSL_LOCKS_EXCLUDED(loading_stats_mu_) {
      GenericError ec = DoSave();

      util::fb2::LockGuard lk{loading_stats_mu_};
      loading_stats_.backup_count++;

      if (ec) {
        loading_stats_.failed_backup_count++;
        LOG(WARNING) << "Failed to perform snapshot " << ec.Format();
      }
    });
  }

  client_pause_ec_.await([this] { return active_pauses_.load() == 0; });

  // Clients no longer write, and the journal is still open.
  StopAof();

  pb_task_->Await([this] {
    auto ec = journal::Close();
    LOG_IF(ERROR, ec) << "Error closing journal " << ec;

    replica_manager_->Shutdown();

    dfly_cmd_->CancelReplicas();
    DebugCmd::Shutdown();
#ifdef WITH_SEARCH
    SearchFamily::Shutdown();
#endif
  });
}

bool ServerFamily::HasPrivilegedInterface() {
  return any_of(listeners_.begin(), listeners_.end(),
                [](auto* l) { return l->IsPrivilegedInterface(); });
}

void ServerFamily::UpdateMemoryGlobalStats() {
  // Called from all shards, but one updates global stats below
  if (EngineShard::tlocal()->shard_id() > 0)
    return;

  // Update used memory peak
  uint64_t mem_current = used_mem_current.load(std::memory_order_relaxed);
  if (mem_current > glob_memory_peaks.used.load(memory_order_relaxed))
    glob_memory_peaks.used.store(mem_current, memory_order_relaxed);

  io::StatusData status_data;
  bool success = ReadProcStats(&status_data);  // updates glob_memory_peaks.rss
  if (!success)
    return;

  size_t total_rss = FetchRssMemory(status_data);

  // Decide on stopping or accepting new connections based on oom deny ratio
  double rss_oom_deny_ratio = ServerState::tlocal()->rss_oom_deny_ratio;
  if (rss_oom_deny_ratio > 0) {
    size_t memory_limit = max_memory_limit.load(memory_order_relaxed) * rss_oom_deny_ratio;
    if (total_rss > memory_limit && accepting_connections_ && HasPrivilegedInterface()) {
      LOG_EVERY_T(WARNING, 10)
          << "Accepting connections stopped, used memory over limit: total_rss " << total_rss
          << " > memory_limit " << memory_limit;
      ChangeConnectionAccept(false);
    } else if (total_rss < memory_limit && !accepting_connections_) {
      LOG_EVERY_T(INFO, 10) << "Accepting connections again, used memory below limit";
      ChangeConnectionAccept(true);
    }
  }
}

struct AggregateLoadResult {
  AggregateError first_error;
  std::atomic<size_t> keys_read;
};

void ServerFamily::FlushAll(Namespace* ns) {
  const CommandId* cid = service_.FindCmd("FLUSHALL");
  boost::intrusive_ptr<Transaction> flush_trans(new Transaction{cid});
  flush_trans->InitByArgs(ns, 0, {});
  VLOG(1) << "Performing flush";
  Drakarys(flush_trans.get(), DbSlice::kDbAll, false);
}

GenericError ServerFamily::CheckSnapshotLoadable(const std::string& path) {
  if (!ServerState::IsMaster())
    return {std::make_error_code(std::errc::operation_not_permitted), "replica cannot load data"};
  if (path.empty())
    return {std::make_error_code(std::errc::invalid_argument), "no snapshot found to load"};
  auto storage = SelectSnapshotStorage(path, snapshot_storage_);
  if (!storage)
    return storage.error();
  if (auto res = (*storage)->ExpandSnapshot(path); !res)
    return res.error();
  return {};
}

// Load starts as many fibers as there are files to load each one separately.
// It starts one more fiber that waits for all load fibers to finish and returns the first
// error (if any occurred) with a future.
fb2::Future<GenericError> ServerFamily::Load(const std::string& path,
                                             LoadExistingKeys existing_keys) {
  DCHECK(!path.empty());
  DCHECK_GT(shard_count(), 0u);

  // TODO: to move it to helio.
  auto immediate = [](auto val) {
    fb2::Future<GenericError> future;
    future.Resolve(std::move(val));
    return future;
  };

  // Select the right storage based on the path: cloud paths need their own storage,
  // mirroring what DoSaveCheckAndStart does for saves.
  auto storage_res = SelectSnapshotStorage(path, snapshot_storage_);
  if (!storage_res) {
    LOG(ERROR) << "Failed to load snapshot: " << storage_res.error().Format();
    return immediate(storage_res.error());
  }
  std::shared_ptr<detail::SnapshotStorage> storage = std::move(*storage_res);

  auto expand_result = storage->ExpandSnapshot(path);
  if (!expand_result) {
    LOG(ERROR) << "Failed to load snapshot: " << expand_result.error().Format();

    return immediate(expand_result.error());
  }

  auto& pool = service_.proactor_pool();

  const vector<string>& paths = *expand_result;

  LOG(INFO) << "Loading " << path;

  vector<fb2::Fiber> load_fibers;
  load_fibers.reserve(paths.size());

  LoadOptions load_opts;
  auto load_context = std::make_unique<RdbLoadContext>();
  if (absl::EndsWith(path, "summary.dfs")) {
    // we read summary first to get snapshot_id and load data correctly
    error_code load_ec = pool.GetNextProactor()->Await([&] {
      return LoadRdb(path, existing_keys, &load_opts, load_context.get(), storage.get());
    });
    if (load_ec) {
      load_context->PerformPostLoad(&service_, true);
      return immediate(load_ec);
    }
  }

  auto aggregated_result = std::make_shared<AggregateLoadResult>();

  for (const auto& file : paths) {
    // we have already read summary so we skip it now
    if (absl::EndsWith(file, "summary.dfs"))
      continue;

    // For single file, choose thread that does not handle shards if possible.
    // This will balance out the CPU during the load.
    ProactorBase* proactor;
    if (paths.size() == 1 && shard_count() < pool.size()) {
      proactor = pool.at(shard_count());
    } else {
      proactor = pool.GetNextProactor();
    }

    auto load_func = [file, existing_keys, load_opts, aggregated_result,
                      load_context = load_context.get(), storage, this]() mutable {
      error_code load_ec = LoadRdb(file, existing_keys, &load_opts, load_context, storage.get());
      if (load_ec) {
        aggregated_result->first_error = load_ec;
      } else {
        aggregated_result->keys_read.fetch_add(load_opts.num_loaded_keys, memory_order_relaxed);
      }
    };
    load_fibers.push_back(proactor->LaunchFiber(std::move(load_func)));
  }

  fb2::Future<GenericError> future;

  // Run fiber that empties the channel and sets ec_promise.
  auto load_join_func = [this, aggregated_result, load_fibers = std::move(load_fibers),
                         load_context = std::move(load_context), storage, future]() mutable {
    for (auto& fiber : load_fibers) {
      fiber.Join();
    }

    if (aggregated_result->first_error) {
      load_context->PerformPostLoad(&service_, true);

      // A load stopped by shutdown is no failure.
      std::error_code ec = *aggregated_result->first_error;
      LOG_IF(ERROR, ec != errc::operation_canceled) << "Rdb load failed: " << ec.message();
    } else {
      load_context->PerformPostLoad(&service_);
      LOG(INFO) << "Load finished, num keys read: " << aggregated_result->keys_read;

      // Loaded data bypasses the journal, so force replicas into full sync.
      ForceReplicasToFullSync();
    }

    future.Resolve(*(aggregated_result->first_error));
  };
  pool.GetNextProactor()->Dispatch(std::move(load_join_func));
  return future;
}

void ServerFamily::SnapshotScheduling() {
  const std::optional<cron::cronexpr> cron_expr = InferSnapshotCronExpr();
  if (!cron_expr) {
    return;
  }

  ServerState* ss = ServerState::tlocal();
  do {
    if (schedule_done_.WaitFor(100ms)) {
      return;
    }
  } while (ss->gstate() == GlobalState::LOADING);

  while (true) {
    const std::chrono::time_point now = std::chrono::system_clock::now();
    const std::chrono::time_point next = cron::cron_next(cron_expr.value(), now);

    if (schedule_done_.WaitFor(next - now)) {
      break;
    };

    GenericError ec = DoSave();

    util::fb2::LockGuard lk{loading_stats_mu_};
    loading_stats_.backup_count++;

    if (ec) {
      loading_stats_.failed_backup_count++;
      LOG(WARNING) << "Failed to perform snapshot " << ec.Format();
    }
  }
}

void ServerFamily::AofCheckpointScheduling() {
  // A failed checkpoint is simply retried by the next wake.
  // TODO(#8410): back off after failures (1s doubling up to a few minutes, reset on success), so a
  // persistent failure does not run full snapshots back to back and starve the AOF's own writes.
  while (true) {
    // Reset before reading the state, so a request made after it wakes the next wait.
    aof_checkpoint_wake_.WaitFor(kAofCheckpointCheckInterval);
    aof_checkpoint_wake_.Reset();
    if (aof_checkpoint_stop_.load(memory_order_acquire))
      return;

    // A running save becomes the checkpoint anyway.
    SaveInfoData save_info = GetLastSaveInfo();
    if (save_info.save_in_progress)
      continue;

    // After a full sync, at stable sync or promotion: the first base covers the loaded data.
    if (save_info.aof_rebase == AofRebase::kCheckpoint) {
      LOG(INFO) << "Taking the AOF checkpoint after the full sync";
      if (GenericError ec = DoAofCheckpoint(); ec) {
        LOG(WARNING) << "AOF checkpoint after the full sync failed: " << ec.Format();
        continue;
      }

      // A full sync that started meanwhile needs its own checkpoint.
      thread_safe_save_info_.Update([epoch = save_info.aof_rebase_epoch](SaveInfoData* data) {
        if (data->aof_rebase_epoch == epoch)
          data->aof_rebase = AofRebase::kNone;
      });
      continue;
    }

    // Appending is paused until the rebase, so the log does not grow meanwhile.
    if (save_info.aof_rebase == AofRebase::kSyncing)
      continue;

    atomic_size_t total_log_size = 0;
    shard_set->RunBriefInParallel([&](EngineShard* shard) {
      if (AofStreamer* streamer = shard->aof_streamer(); streamer)
        total_log_size.fetch_add(streamer->GetStats().log_size);
    });
    size_t log_size = total_log_size.load();
    size_t trigger_size = AofRewriteThreshold(save_info.aof_base_size);
    if (log_size < trigger_size)
      continue;

    LOG(INFO) << "AOF log reached " << log_size << " bytes, trigger " << trigger_size
              << ": taking a checkpoint";
    if (GenericError ec = DoAofCheckpoint(); ec)
      LOG(WARNING) << "AOF checkpoint failed: " << ec.Format();
  }
}

GenericError ServerFamily::PauseAofAndEnterRebasing() {
#ifdef __linux__
  if (!GetFlag(FLAGS_aof))
    return {};

  // The full sync replaces the data an AOF restore is still loading: stop it, then rebase as usual.
  if (!aof_restore_.done.IsCompleted()) {
    aof_restore_.cancel = true;
    aof_restore_.done.Wait();
  }

  thread_safe_save_info_.Update([](SaveInfoData* data) {
    data->aof_rebase_epoch++;
    data->aof_rebase = AofRebase::kSyncing;
  });
  shard_set->RunBriefInParallel([](EngineShard* shard) {
    if (AofStreamer* streamer = shard->aof_streamer(); streamer)
      streamer->Pause();
  });

  // A crash before the new base commits must not load the data this sync replaces. The files stay
  // until that commit.
  string dir = GetFlag(FLAGS_dir).empty() ? "." : GetFlag(FLAGS_dir);
  io::Result<AofManifest> manifest = ReadAofManifest(dir);
  if (!manifest)
    return GenericError(manifest.error(), "Failed to read the AOF manifest");
  if (manifest->state != AofManifest::State::kRebasing) {
    manifest->state = AofManifest::State::kRebasing;
    if (error_code ec = WriteAofManifest(dir, *manifest); ec)
      return GenericError(ec, "Failed to mark the AOF manifest rebasing");
  }
#endif
  return {};
}

void ServerFamily::StartAofRebaseCheckpoint() {
  bool requested = false;
  thread_safe_save_info_.Update([&requested](SaveInfoData* data) {
    if (data->aof_rebase == AofRebase::kSyncing) {
      data->aof_rebase = AofRebase::kCheckpoint;
      requested = true;
    }
  });
  if (requested)
    aof_checkpoint_wake_.Notify();
}

GenericError ServerFamily::DoAofCheckpoint(bool ignore_state) {
#ifdef __linux__
  // A failure before the save starts is a failed checkpoint too; the save records its own.
  auto fail = [this](GenericError ec) {
    thread_safe_save_info_.Update([](SaveInfoData* data) {
      data->aof_last_checkpoint_ok = false;
      data->aof_checkpoint_failures++;
    });
    return ec;
  };

  string dir = GetFlag(FLAGS_dir).empty() ? "." : GetFlag(FLAGS_dir);
  io::Result<AofManifest> manifest = ReadAofManifest(dir);
  if (!manifest)
    return fail(GenericError(manifest.error(), "Failed to read the AOF manifest"));

  // The name of the checkpoint it commits as; only one save runs at a time.
  uint64_t checkpoint_id = manifest->checkpoint_id + 1;
  string basename = AofOwnedBaseName(checkpoint_id);

  // An earlier attempt whose manifest commit failed may have left a base under this name. Only its
  // files go: a concurrent save, a spare being prepared or a manifest being committed write other
  // AOF files right now.
  if (error_code ec = RemoveAofOwnedBase(dir, checkpoint_id); ec)
    return fail(GenericError(ec, "Failed to remove a stale AOF base"));

  const CommandId* cid = service().FindCmd("SAVE");
  CHECK_NOTNULL(cid);
  boost::intrusive_ptr<Transaction> trans(new Transaction{cid});
  trans->InitByArgs(&namespaces->GetDefaultNamespace(), 0, {});
  DoSaveCheckAndStartOpts opts{.ignore_state = ignore_state, .aof_owned_base = true};
  if (GenericError ec = DoSaveCheckAndStart(SaveCmdOptions{true, {}, basename}, trans.get(), opts);
      ec) {
    return ec;
  }
  return WaitUntilSaveFinished(trans.get(), ignore_state);
#else
  return GenericError(make_error_code(errc::not_supported), "--aof is supported only on Linux");
#endif
}

std::error_code ServerFamily::LoadRdb(const std::string& rdb_file, LoadExistingKeys existing_keys,
                                      LoadOptions* load_opts, RdbLoadContext* load_context,
                                      detail::SnapshotStorage* storage) {
  DCHECK(load_opts);
  VLOG(1) << "Loading data from " << rdb_file;
  CHECK(fb2::ProactorBase::IsProactorThread()) << "must be called from proactor thread";

  const std::string& filt_snapshot_id = load_opts->snapshot_id;

  ProactorBase* proactor = fb2::ProactorBase::me();
  error_code result;
  auto fb = proactor->LaunchFiber([&] {
    io::ReadonlyFileOrError res = storage->OpenReadFile(rdb_file);
    if (!res) {
      result = res.error();
      return;
    }

    io::FileSource fs(*res);

    RdbLoader loader{&service_, load_context, filt_snapshot_id};
    loader.SetShardCount(load_opts->shard_count);
    loader.set_source_size_provider([file = res.value()] { return file->Size(); });
    if (existing_keys == LoadExistingKeys::kOverride) {
      loader.SetOverrideExistingKeys(true);
    }

    auto ec = loader.Load(&fs);
    if (ec) {
      // We ignore incorrect_snapshot_id, it means we try to load file from incorrect snapshot.
      if (ec.value() != rdb::errc::incorrect_snapshot_id)
        result = ec;
    } else {
      VLOG(1) << "Done loading RDB from " << rdb_file << ", keys loaded: " << loader.keys_loaded();
      VLOG(1) << "Loading finished after " << strings::HumanReadableElapsedTime(loader.load_time());
      load_opts->num_loaded_keys = loader.keys_loaded();
      load_opts->snapshot_id = loader.GetSnapshotId();
      load_opts->shard_count = loader.shard_count();
    }
  });

  fb.Join();
  return result;
}

void ServerFamily::ConfigureMetrics(util::HttpListenerBase* http_base) {
  // The naming of the metrics should be compatible with redis_exporter, see
  // https://github.com/oliver006/redis_exporter/blob/master/exporter/exporter.go#L111

  auto cb = [this](const util::http::QueryArgs& args, util::HttpContext* send) {
    StringResponse resp = util::http::MakeStringResponse(boost::beast::http::status::ok);
    util::http::SetMime(util::http::kTextMime, &resp);
    uint64_t uptime = time(NULL) - start_time_;
    auto metrics = GetMetrics(&namespaces->GetDefaultNamespace(), MetricsCollectOpts{});
    metrics.Print(uptime, service_.mutable_registry(), dfly_cmd_.get(), &resp,
                  legacy_format_metrics_);
    return send->Invoke(std::move(resp));
  };

  http_base->RegisterCb("/metrics", cb);
}

vector<facade::Listener*> ServerFamily::GetNonPriviligedListeners() const {
  std::vector<facade::Listener*> listeners;
  listeners.reserve(listeners.size());
  for (facade::Listener* listener : listeners_) {
    if (!listener->IsPrivilegedInterface()) {
      listeners.push_back(listener);
    }
  }
  return listeners;
}

bool ServerFamily::AreAllReplicasInStableSync() const {
  auto roles = dfly_cmd_->GetReplicasRoleInfo();
  if (roles.empty()) {
    return true;
  }
  auto match = SyncStateName(DflyCmd::SyncState::STABLE_SYNC);
  return rng::all_of(roles, [&match](auto& elem) { return elem.state == match; });
}

void ServerFamily::OnClose(ConnectionContext* cntx) {
  dfly_cmd_->OnClose(cntx->conn_state.replication_info.repl_session_id);
}

void ServerFamily::StatsMC(std::string_view section, CommandContext* cmd_ctx) {
  if (!section.empty()) {
    return cmd_ctx->SendError("");
  }
  string info;

#define ADD_LINE(name, val) absl::StrAppend(&info, "STAT " #name " ", val, "\r\n")

  time_t now = time(NULL);
  struct rusage ru;
  getrusage(RUSAGE_SELF, &ru);

  auto dbl_time = [](const timeval& tv) -> double {
    return tv.tv_sec + double(tv.tv_usec) / 1000000.0;
  };

  double utime = dbl_time(ru.ru_utime);
  double systime = dbl_time(ru.ru_stime);
  auto kind = ProactorBase::me()->GetKind();
  const char* multiplex_api = (kind == ProactorBase::IOURING) ? "iouring" : "epoll";

  Metrics m = GetMetrics(&namespaces->GetDefaultNamespace(), MetricsCollectOpts{});
  uint64_t uptime = time(NULL) - start_time_;

  const uint32_t total_conns =
      m.facade_stats.conn_stats.num_conns_main + m.facade_stats.conn_stats.num_conns_other;
  ADD_LINE(pid, getpid());
  ADD_LINE(uptime, uptime);
  ADD_LINE(time, now);
  ADD_LINE(version, kGitTag);
  ADD_LINE(libevent, multiplex_api);
  ADD_LINE(pointer_size, sizeof(void*));
  ADD_LINE(rusage_user, utime);
  ADD_LINE(rusage_system, systime);
  ADD_LINE(max_connections, -1);
  ADD_LINE(curr_connections, total_conns);
  ADD_LINE(total_connections, -1);
  ADD_LINE(rejected_connections, -1);
  ADD_LINE(bytes_read, m.facade_stats.conn_stats.io_read_bytes);
  ADD_LINE(bytes_written, m.facade_stats.reply_stats.io_write_bytes);
  ADD_LINE(limit_maxbytes, -1);

  absl::StrAppend(&info, "END\r\n");

  MCReplyBuilder* mc_builder = static_cast<MCReplyBuilder*>(cmd_ctx->rb());
  mc_builder->SendRaw(info);

#undef ADD_LINE
}

GenericError ServerFamily::DoSave(bool ignore_state) {
  const CommandId* cid = service().FindCmd("SAVE");
  CHECK_NOTNULL(cid);
  boost::intrusive_ptr<Transaction> trans(new Transaction{cid});
  trans->InitByArgs(&namespaces->GetDefaultNamespace(), 0, {});
  return DoSave(SaveCmdOptions{absl::GetFlag(FLAGS_df_snapshot_format), {}, {}}, trans.get(),
                ignore_state);
}

void ServerFamily::CancelSave() {
  // Holding save_mu_ keeps cancellation from interleaving with Finalize() closing the files.
  util::fb2::LockGuard lk(save_mu_);
  if (save_controller_)
    save_controller_->Cancel();
}

GenericError ServerFamily::DoSaveCheckAndStart(const SaveCmdOptions& save_cmd_opts,
                                               Transaction* trans, DoSaveCheckAndStartOpts opts) {
  auto [ignore_state, bg_save, aof_owned_base] = opts;

  if (!save_cmd_opts.new_version && TieredListNodesEnabled())
    return GenericError{make_error_code(errc::operation_not_supported),
                        string{kRdbWithTieredListsErr}};

  // Cloud saves stay plain saves. An owned base has a fresh name of its own.
  bool aof_checkpoint = GetFlag(FLAGS_aof) && save_cmd_opts.cloud_uri.empty();
  if (aof_checkpoint && !aof_owned_base) {
    string dbfilename = GetFlag(FLAGS_dbfilename);
    string_view basename = save_cmd_opts.basename.empty() ? dbfilename : save_cmd_opts.basename;
    if (string err = AofSaveError(save_cmd_opts.new_version, basename); !err.empty())
      return GenericError{make_error_code(errc::operation_not_supported), err};
  }

  std::shared_ptr<SaveStagesController> controller;
  {
    util::fb2::LockGuard lk(save_mu_);
    // Check under save_mu_, so a concurrent switch to LOADING either rejects this save here or
    // cancels it in CancelSave().
    auto state = ServerState::tlocal()->gstate();

    // In some cases we want to create a snapshot even if server is not active, f.e in takeover
    if (!ignore_state && (state != GlobalState::ACTIVE && state != GlobalState::SHUTTING_DOWN)) {
      return GenericError{make_error_code(errc::operation_in_progress),
                          StrCat(GlobalStateName(state), " - can not save database")};
    }
    if (save_controller_) {
      return GenericError{make_error_code(errc::operation_in_progress),
                          "SAVING - can not save database"};
    }

    auto snapshot_storage = SelectSnapshotStorage(save_cmd_opts.cloud_uri, snapshot_storage_);
    if (!snapshot_storage) {
      LOG(ERROR) << snapshot_storage.error().Format();
      return snapshot_storage.error();
    }

    controller = make_shared<SaveStagesController>(detail::SaveStagesInputs{
        save_cmd_opts.new_version, save_cmd_opts.cloud_uri, save_cmd_opts.basename, trans,
        &service_, std::move(*snapshot_storage), opts.bg_save, aof_checkpoint, aof_owned_base});
    save_controller_ = controller;
  }

  // Initialize resources outside of mutex (this may take time for S3 operations)
  auto res = controller->Init();
  if (res) {
    DCHECK_EQ(res->error, true);
    thread_safe_save_info_.Update([&](SaveInfoData* data) {
      data->last_error = res->error;
      data->last_error_time = res->save_time;
      data->failed_duration_sec = res->duration_sec;
      if (bg_save) {
        data->last_bgsave_status = false;
      }
      if (aof_checkpoint) {
        data->aof_last_checkpoint_ok = false;
        data->aof_checkpoint_failures++;
      }
    });

    // Reset the controller under lock if initialization failed.
    util::fb2::LockGuard lk(save_mu_);
    if (save_controller_ == controller) {
      save_controller_.reset();
    }
    return res->error;
  }

  // Success - update state
  controller->Start();
  thread_safe_save_info_.Update([bg_save, aof_checkpoint](SaveInfoData* data) {
    data->bgsave_in_progress = bg_save;
    data->save_in_progress = true;
    data->aof_checkpoint_in_progress = aof_checkpoint;
  });

  return {};
}

GenericError ServerFamily::WaitUntilSaveFinished(Transaction* trans, bool ignore_state) {
  std::shared_ptr<SaveStagesController> controller;
  {
    util::fb2::LockGuard lk(save_mu_);
    controller = save_controller_;
  }

  if (!controller) {
    return GenericError{make_error_code(errc::operation_not_supported), "Save not in progress"};
  }

  controller->WaitAllSnapshots();
  detail::SaveInfo save_info;

  VLOG(1) << "Before WaitUntilSaveFinished::Finalize";
  bool is_bg_save;
  bool aof_checkpoint = false;
  optional<size_t> aof_base_size;
  util::fb2::LockGuard lk(save_mu_);
  // It's possible that another save was initiated and the controller has changed.
  // We only finalize and reset if it's still the same one we were waiting for.
  if (save_controller_ == controller) {
    save_info = save_controller_->Finalize();
    is_bg_save = save_controller_->IsBgSave();
    aof_checkpoint = save_controller_->aof_checkpoint_;
#ifdef __linux__
    // Under save_mu_, so checkpoints commit in order.
    if (aof_checkpoint && !save_info.error)
      aof_base_size = CommitAofCheckpoint(save_info.file_name, save_controller_->aof_owned_base_,
                                          save_controller_->aof_cuts());
#endif
    save_controller_.reset();
  } else {
    // Another save has started. The old one is already finalized by the new one.
    // We just need to get the info.
    return GenericError("Save operation was superseded by another save");
  }

  // Still under save_mu_, so the next save cannot start before its predecessor's state is stored.
  thread_safe_save_info_.Update([&](SaveInfoData* data) {
    data->save_in_progress = false;
    data->aof_checkpoint_in_progress = false;
    if (aof_checkpoint) {
      data->aof_last_checkpoint_ok = aof_base_size.has_value();
      data->aof_checkpoint_failures = aof_base_size ? 0 : data->aof_checkpoint_failures + 1;
    }
    if (aof_base_size) {
      data->aof_base_file = filesystem::path(save_info.file_name).filename().string();
      data->aof_base_size = *aof_base_size;
    }
    if (is_bg_save) {
      data->bgsave_in_progress = false;
      data->last_bgsave_status = !save_info.error;
    }

    if (save_info.error) {
      data->last_error = save_info.error;
      data->last_error_time = save_info.save_time;
      data->failed_duration_sec = save_info.duration_sec;
    } else {
      data->save_time = save_info.save_time;
      data->success_duration_sec = save_info.duration_sec;
      data->file_name = save_info.file_name;
      data->freq_map = save_info.freq_map;
    }
  });

  // The dump is written, but the manifest still names the old base.
  if (aof_checkpoint && !save_info.error && !aof_base_size)
    return GenericError("Failed to commit the AOF checkpoint");
  return save_info.error;
}

GenericError ServerFamily::DoSave(const SaveCmdOptions& save_cmd_opts, Transaction* trans,
                                  bool ignore_state) {
  DoSaveCheckAndStartOpts opts{.ignore_state = ignore_state};
  if (auto ec = DoSaveCheckAndStart(save_cmd_opts, trans, opts); ec) {
    return ec;
  }

  return WaitUntilSaveFinished(trans, ignore_state);
}

bool ServerFamily::TEST_IsSaving() const {
  std::atomic_bool is_saving{false};
  shard_set->pool()->AwaitFiberOnAll([&](auto*) {
    if (SliceSnapshot::IsSnaphotInProgress())
      is_saving.store(true, std::memory_order_relaxed);
  });
  return is_saving.load(std::memory_order_relaxed);
}

void ServerFamily::Drakarys(Transaction* transaction, DbIndex db_ind, bool wait) {
  VLOG(2) << "Drakarys start db=" << db_ind << " wait=" << wait
          << " rss=" << HumanReadableNumBytes(rss_mem_current.load(std::memory_order_relaxed));

  vector<fb2::Fiber> fibers(shard_set->size());
  transaction->Execute(
      [db_ind, &fibers](Transaction* t, EngineShard* shard) {
        if (auto* bc = t->GetNamespace().GetBlockingController(shard->shard_id()); bc) {
          bc->AwakenWatched(db_ind);
        }
        fibers[shard->shard_id()] = t->GetDbSlice(shard->shard_id()).FlushDb(db_ind);
        return OpStatus::OK;
      },
      true);

  auto action = wait ? &fb2::Fiber::JoinIfNeeded : &fb2::Fiber::Detach;
  for (auto& f : fibers)
    (f.*action)();

  VLOG(2) << (wait ? "Drakarys main done (shards joined)"
                   : "Drakarys main dispatched (shards detached)")
          << " rss=" << HumanReadableNumBytes(rss_mem_current.load(std::memory_order_relaxed));
}

SaveInfoData ServerFamily::GetLastSaveInfo() const {
  return thread_safe_save_info_.Get();
}

void ServerFamily::DbSize(facade::CmdArgParser parser, CommandContext* cmd_cntx) {
  atomic_ulong num_keys{0};

  auto* cntx = cmd_cntx->server_conn_cntx();
  shard_set->RunBriefInParallel(
      [&](EngineShard* shard) {
        auto db_size = cntx->ns->GetDbSlice(shard->shard_id()).DbSize(cntx->conn_state.db_index);
        num_keys.fetch_add(db_size, memory_order_relaxed);
      },
      [](ShardId) { return true; });

  return cmd_cntx->rb()->SendLong(num_keys.load(memory_order_relaxed));
}

void ServerFamily::CancelBlockingOnThread(std::function<OpStatus(ArgSlice)> status_cb) {
  auto cb = [status_cb](unsigned thread_index, util::Connection* conn) {
    if (auto fcntx = static_cast<facade::Connection*>(conn)->cntx(); fcntx) {
      auto* cntx = static_cast<ConnectionContext*>(fcntx);
      if (cntx->transaction) {
        cntx->transaction->CancelBlocking(status_cb);
      }
    }
  };

  for (auto* listener : listeners_) {
    listener->TraverseConnectionsOnThread(cb, UINT32_MAX, nullptr);
  }
}

void ServerFamily::UnblockAllClients() {
  shard_set->pool()->AwaitFiberOnAll([this](util::ProactorBase*) {
    CancelBlockingOnThread([](ArgSlice) { return OpStatus::UNBLOCKED; });
  });
}

string GetPassword() {
  string flag = GetFlag(FLAGS_requirepass);
  if (!flag.empty()) {
    return flag;
  }

  const char* env_var = getenv("DFLY_PASSWORD");
  if (env_var) {
    return env_var;
  }

  return "";
}

void ServerFamily::SendInvalidationMessages() const {
  // send invalidation message (caused by flushdb) to all the clients which
  // turned on client tracking
  auto cb = [](unsigned thread_index, util::Connection* conn) {
    facade::ConnectionContext* fc = static_cast<facade::Connection*>(conn)->cntx();
    if (fc) {
      ConnectionContext* cntx = static_cast<ConnectionContext*>(fc);
      if (cntx->conn_state.tracking_info_.IsTrackingOn()) {
        facade::Connection::InvalidationMessage x;
        x.invalidate_due_to_flush = true;
        cntx->conn()->SendInvalidationMessageAsync(x);
      }
    }
  };
  for (auto* listener : listeners_) {
    listener->TraverseConnections(cb);
  }
}

void ServerFamily::FlushDb(facade::CmdArgParser parser, CommandContext* cmd_cntx) {
  if (parser.HasAtLeast(2))
    return cmd_cntx->SendError(kSyntaxErr);

  bool sync = parser.Check("SYNC");
  string_view cmd_name = cmd_cntx->tx()->GetCId()->name();
  DbIndex index = cmd_name == "FLUSHALL" ? DbSlice::kDbAll : cmd_cntx->tx()->GetDbIndex();
  Drakarys(cmd_cntx->tx(), index, sync);
  SendInvalidationMessages();
  cmd_cntx->rb()->SendOk();
}

bool ServerFamily::DoAuth(ConnectionContext* cntx, std::string_view username,
                          std::string_view password) {
  const auto* registry = ServerState::tlocal()->user_registry;
  CHECK(registry);

  bool is_authorized = false;
  std::string external_username;
  auto auth_expires_at = std::chrono::steady_clock::time_point::max();
  if (acl::AuthValidator::IsEnabled()) {
    auto claims = acl::AuthValidator{}.Validate(username, password);
    if (claims) {
      external_username = std::move(claims->username);
      username = external_username;
      is_authorized = registry->IsUserActive(username);
      auth_expires_at = claims->expires_at;
    }
  } else {
    is_authorized = registry->AuthUser(username, password);
  }

  if (is_authorized) {
    cntx->authed_username = username;
    auto cred = registry->GetCredentials(username);
    const size_t db_index = cred.db;
    cntx->ns = &namespaces->GetOrInsert(cred.ns);
    cntx->SetAclCredentials(std::move(cred));
    cntx->authenticated = true;
    cntx->auth_expires_at = auth_expires_at;
    if (db_index == std::numeric_limits<size_t>::max()) {
      cntx->conn_state.db_index = 0;
    } else {
      auto cb = [ns = cntx->ns, index = db_index](EngineShard* shard) {
        auto& db_slice = ns->GetDbSlice(shard->shard_id());
        db_slice.ActivateDb(index);
        return OpStatus::OK;
      };
      shard_set->RunBriefInParallel(std::move(cb));
      cntx->conn_state.db_index = db_index;
    }
  }
  return is_authorized;
}

void ServerFamily::Auth(facade::CmdArgParser parser, CommandContext* cmd_cntx) {
  if (parser.HasAtLeast(3)) {
    return cmd_cntx->SendError(kSyntaxErr);
  }

  std::string_view arg0 = parser.Next<string_view>();
  std::optional<std::string_view> arg1;
  if (parser.HasNext())
    arg1 = parser.Next<string_view>();

  ConnectionContext* cntx = cmd_cntx->server_conn_cntx();
  // non admin port auth
  if (!cntx->conn()->IsPrivileged()) {
    const bool one_arg = !arg1.has_value();
    std::string_view username = one_arg ? "default" : arg0;
    std::string_view password = one_arg ? arg0 : *arg1;
    if (DoAuth(cntx, username, password)) {
      return cmd_cntx->rb()->SendOk();
    }
    auto& log = ServerState::tlocal()->acl_log;
    using Reason = acl::AclLog::Reason;
    log.Add(*cntx, "AUTH", Reason::AUTH, std::string(username));
    return cmd_cntx->SendError(facade::kAuthRejected, facade::kNoAuthErrType);
  }

  if (!cntx->req_auth) {
    return cmd_cntx->SendError(
        "AUTH <password> called without any password configured for "
        "admin port. Are you sure your configuration is correct?");
  }

  string_view pass = arg0;
  if (pass == GetPassword()) {
    cntx->authenticated = true;
    cmd_cntx->rb()->SendOk();
  } else {
    return cmd_cntx->SendError(facade::kAuthRejected, facade::kNoAuthErrType);
  }
}

void ServerFamily::ClientUnPauseCmd(facade::ParsedArgs args, CommandContext* cmd_cntx) {
  if (!args.empty()) {
    return cmd_cntx->SendError(facade::kSyntaxErr);
  }
  is_c_pause_in_progress_.store(false, std::memory_order_relaxed);
  cmd_cntx->rb()->SendOk();
}

void ServerFamily::ChangeConnectionAccept(bool accept) {
  DCHECK_NE(accept, accepting_connections_);
  auto h = accept ? &ListenerInterface::resume_accepting : &ListenerInterface::pause_accepting;
  for (auto* listener : GetNonPriviligedListeners())
    listener->socket()->proactor()->Await([listener, h]() { (listener->*h)(); });
  accepting_connections_ = accept;
}

void ClientHelp(SinkReplyBuilder* builder) {
  string_view help_arr[] = {
      "CLIENT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
      "CACHING (YES|NO)",
      "    Enable/disable tracking of the keys for next command in OPTIN/OPTOUT modes.",
      "GETNAME",
      "    Return the name of the current connection.",
      "ID",
      "    Return the ID of the current connection.",
      "KILL <ip:port>",
      "    Kill connection made from <ip:port>.",
      "KILL <option> <value> [<option> <value> [...]]",
      "    Kill connections. Options are:",
      "    * ADDR (<ip:port>|<unixsocket>:0)",
      "      Kill connections made from the specified address",
      "    * LADDR (<ip:port>|<unixsocket>:0)",
      "      Kill connections made to specified local address",
      "    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
      "      Kill connections by type.",
      "    * USER <username>",
      "      Kill connections authenticated by <username>.",
      "    * SKIPME (YES|NO)",
      "      Skip killing current connection (default: yes).",
      "    * ID <client-id>",
      "      Kill connections by client id.",
      "    * MAXAGE <maxage>",
      "      Kill connections older than the specified age.",
      "INFO",
      "    Return information about the current client connection.",
      "LIST",
      "    Return information about client connections.",
      "UNPAUSE",
      "    Stop the current client pause, resuming traffic.",
      "PAUSE <timeout> [WRITE|ALL]",
      "    Suspend all, or just write, clients for <timeout> milliseconds.",
      "SETNAME <name>",
      "    Assign the name <name> to the current connection.",
      "SETINFO <option> <value>",
      "Set client meta attr. Options are:",
      "    * LIB-NAME: the client lib name.",
      "    * LIB-VER: the client lib version.",
      "TRACKING (ON|OFF) [OPTIN] [OPTOUT] [NOLOOP]",
      "    Control server assisted client side caching.",
      "TRACKINGINFO",
      "    Report tracking status for the current connection.",
      "MIGRATE <client-id> <tid>",
      "    Migrates connection specified by client-id to the specified thread id.",
      "HELP",
      "    Print this help."};
  auto* rb = static_cast<RedisReplyBuilder*>(builder);
  return rb->SendSimpleStrArr(help_arr);
}

void ServerFamily::Client(CmdArgParser parser, CommandContext* cmd_cntx) {
  string sub_cmd = absl::AsciiStrToUpper(parser.Next<string_view>());
  facade::ParsedArgs sub_args = parser.UnparsedArgs();
  auto* builder = cmd_cntx->rb();

  if (sub_cmd == "SETNAME") {
    return ClientSetName(sub_args, cmd_cntx);
  } else if (sub_cmd == "GETNAME") {
    return ClientGetName(sub_args, cmd_cntx);
  } else if (sub_cmd == "INFO") {
    return ClientInfo(sub_args, cmd_cntx);
  } else if (sub_cmd == "LIST") {
    return ClientList(sub_args, absl::MakeSpan(listeners_), this, cmd_cntx);
  } else if (sub_cmd == "PAUSE") {
    return ClientPauseCmd(CmdArgParser{sub_args}, cmd_cntx);
  } else if (sub_cmd == "UNPAUSE") {
    return ClientUnPauseCmd(sub_args, cmd_cntx);
  } else if (sub_cmd == "TRACKING") {
    return ClientTracking(CmdArgParser{sub_args}, cmd_cntx);
  } else if (sub_cmd == "TRACKINGINFO") {
    return ClientTrackingInfo(sub_args, cmd_cntx);
  } else if (sub_cmd == "KILL") {
    return ClientKill(sub_args, absl::MakeSpan(listeners_), this, cmd_cntx);
  } else if (sub_cmd == "CACHING") {
    return ClientCaching(CmdArgParser{sub_args}, cmd_cntx);
  } else if (sub_cmd == "SETINFO") {
    return ClientSetInfo(sub_args, cmd_cntx);
  } else if (sub_cmd == "ID") {
    return ClientId(sub_args, cmd_cntx);
  } else if (sub_cmd == "MIGRATE") {
    return ClientMigrate(sub_args, absl::MakeSpan(listeners_), cmd_cntx);
  } else if (sub_cmd == "HELP") {
    return ClientHelp(builder);
  }

  return cmd_cntx->SendError(UnknownSubCmd(sub_cmd, "CLIENT"), kSyntaxErrType);
}

void ServerFamily::Config(facade::CmdArgParser parser, CommandContext* cmd_cntx) {
  facade::ParsedArgs args = parser.UnparsedArgs();
  string sub_cmd = absl::AsciiStrToUpper(parser.Next<string_view>());

  auto* builder = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  if (sub_cmd == "HELP") {
    string_view help_arr[] = {
        "CONFIG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "GET <pattern>",
        "    Return parameters matching the glob-like <pattern> and their values.",
        "SET <directive> <value>",
        "    Set the configuration <directive> to <value>.",
        "RESETSTAT",
        "    Reset statistics reported by the INFO command.",
        "REWRITE",
        "    Rewrite the configuration file with the current configuration.",
        "HELP",
        "    Prints this help.",
    };

    return builder->SendSimpleStrArr(help_arr);
  }

  if (sub_cmd == "SET") {
    if (args.size() != 3) {
      return cmd_cntx->SendError(WrongNumArgsError("config|set"), kConfigErrType);
    }

    string param = absl::AsciiStrToLower(args[1]);

    ConfigRegistry::SetResult result = config_registry.Set(param, args[2]);

    const char kErrPrefix[] = "CONFIG SET failed (possibly related to argument '";
    switch (result) {
      case ConfigRegistry::SetResult::OK:
        return builder->SendOk();
      case ConfigRegistry::SetResult::UNKNOWN:
        return cmd_cntx->SendError(
            absl::StrCat("Unknown option or number of arguments for CONFIG SET - '", param, "'"),
            kConfigErrType);

      case ConfigRegistry::SetResult::READONLY:
        return cmd_cntx->SendError(
            absl::StrCat(kErrPrefix, param, "') - can't set immutable config"), kConfigErrType);
      case ConfigRegistry::SetResult::INVALID:
        return cmd_cntx->SendError(absl::StrCat(kErrPrefix, param, "') - argument can not be set"),
                                   kConfigErrType);
    }
    ABSL_UNREACHABLE();
  }

  if (sub_cmd == "GET" && args.size() == 2) {
    vector<string> res;
    string_view param = args[1];

    // Support 'databases' for backward compatibility.
    if (param == "databases") {
      res.emplace_back(param);
      res.push_back(absl::StrCat(absl::GetFlag(FLAGS_dbnum)));
    } else {
      vector<string> names = config_registry.List(param);

      for (const auto& name : names) {
        auto value = config_registry.Get(name);
        DCHECK(value.has_value());
        if (value.has_value()) {
          // Convert internal name (search_query_string_bytes) back to user-facing format
          // (search.query-string-bytes)
          string display_name = DenormalizeConfigName(name);
          res.push_back(display_name);
          res.push_back(*value);
        }
      }
    }
    auto* rb = static_cast<RedisReplyBuilder*>(builder);
    return rb->SendBulkStrArr(res, CollectionType::MAP);
  }

  if (sub_cmd == "REWRITE") {
    if (auto ec = RewriteConfigFile(); ec) {
      return cmd_cntx->SendError(ec.Format(), kConfigErrType);
    }
    return builder->SendOk();
  }

  if (sub_cmd == "RESETSTAT") {
    ResetStat(cmd_cntx->server_conn_cntx()->ns);
    return builder->SendOk();
  } else {
    return cmd_cntx->SendError(UnknownSubCmd(sub_cmd, "CONFIG"), kSyntaxErrType);
  }
}

void ServerFamily::Debug(CmdArgParser parser, CommandContext* cmd_cntx) {
  DebugCmd dbg_cmd{this, &service_.cluster_family(), cmd_cntx->server_conn_cntx()};

  return dbg_cmd.Run(parser, cmd_cntx);
}

void ServerFamily::Memory(facade::CmdArgParser parser, CommandContext* cmd_cntx) {
  MemoryCmd mem_cmd{this, cmd_cntx};

  return mem_cmd.Run(parser);
}

void ServerFamily::Shrink(facade::CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next<string_view>();
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  auto cb = [key](Transaction* t, EngineShard* shard) -> OpResult<int64_t> {
    auto& db_slice = t->GetDbSlice(shard->shard_id());

    // SET with --use_oah_set uses OAHSet and HASH with --use_oah_map uses OAHMap; otherwise
    // StringSet and StringMap both inherit DenseSet, so the original code path covers them.
    auto shrink = [&]<typename Set>() -> OpResult<int64_t> {
      // First, do a read-only check: validate type/encoding and decide whether
      // shrink is needed.  This avoids bumping the key version, firing WATCH
      // invalidations, or running PostUpdate for no-op / WRONGTYPE paths.
      {
        auto it = db_slice.FindReadOnly(t->GetDbContext(), key);
        if (!IsValid(it)) {
          return OpStatus::KEY_NOTFOUND;
        }

        const PrimeValue& pv = it->second;
        unsigned encoding = pv.Encoding();
        unsigned obj_type = pv.ObjType();

        if (encoding != kEncodingStrMap2 || (obj_type != OBJ_SET && obj_type != OBJ_HASH)) {
          return OpStatus::WRONG_TYPE;
        }

        Set* ds = static_cast<Set*>(pv.RObjPtr());
        ds->set_time(MemberTimeSeconds(t->GetDbContext().time_now_ms));
        size_t current_size = ds->UpperBoundSize();
        size_t bucket_count = ds->BucketCount();

        if (current_size == 0 || bucket_count == 0) {
          return 0;
        }

        size_t optimal_size = std::max(size_t(8), absl::bit_ceil(current_size));
        if (optimal_size >= bucket_count) {
          return 0;
        }
      }

      // Shrink is needed — use FindMutable so the AutoUpdater tracks the
      // MallocUsed() delta (bucket array resize, link changes, expired-entry
      // deletions) and keeps obj_memory_usage in sync.
      auto it_res = db_slice.FindMutable(t->GetDbContext(), key);
      if (!IsValid(it_res.it)) {
        return OpStatus::KEY_NOTFOUND;  // raced away between the two lookups
      }

      PrimeValue& pv = it_res.it->second;
      Set* ds = static_cast<Set*>(pv.RObjPtr());
      ds->set_time(MemberTimeSeconds(t->GetDbContext().time_now_ms));

      // Bucket-array bytes only. We can't use SetMallocUsed() because it also
      // counts collision-link / vector-bucket bytes which can grow when the
      // table shrinks, and the SHRINK reply is meant to report the bucket-vector
      // delta. DenseSet buckets are DensePtr (pointer-sized); OAHSet buckets are
      // OAHEntry-sized and the entries vector includes displacement slots.
      auto bucket_bytes = [](Set* s) -> size_t {
        if constexpr (std::is_same_v<Set, OAHSet> || std::is_same_v<Set, OAHMap>)
          return size_t{s->Capacity()} * sizeof(uint64_t);
        else
          return s->BucketCount() * sizeof(void*);
      };
      size_t bytes_before = bucket_bytes(ds);
      size_t optimal_size = std::max(size_t(8), absl::bit_ceil(ds->UpperBoundSize()));
      ds->Shrink(optimal_size);
      size_t bytes_after = bucket_bytes(ds);

      // Shrink expires entries during bucket compaction.  If all entries expired,
      // delete the now-empty key to prevent zombie keys that crash SAVE.
      if (ds->Empty()) {
        db_slice.DelMutable(t->GetDbContext(), std::move(it_res));
        // The replayed SHRINK re-applies relative member TTLs against the replica clock
        // and cannot reproduce this deletion; journal it explicitly.
        if (shard->journal()) {
          RecordJournal(t->GetOpArgs(shard), "DEL"sv, {key});
        }
      }

      return bytes_before - bytes_after;
    };

    unsigned obj_type;
    {
      auto it = db_slice.FindReadOnly(t->GetDbContext(), key);
      if (!IsValid(it))
        return OpStatus::KEY_NOTFOUND;
      obj_type = it->second.ObjType();
    }
    if (obj_type == OBJ_SET && g_use_oah_set)
      return shrink.template operator()<OAHSet>();
    if (obj_type == OBJ_HASH && g_use_oah_map)
      return shrink.template operator()<OAHMap>();
    return shrink.template operator()<DenseSet>();
  };

  OpResult<int64_t> result = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));

  if (result.status() == OpStatus::KEY_NOTFOUND) {
    return rb->SendNull();
  }
  if (result.status() == OpStatus::WRONG_TYPE) {
    return cmd_cntx->SendError("WRONGTYPE Key is not a set or hash with DenseSet encoding");
  }
  if (!result) {
    return cmd_cntx->SendError(result.status());
  }

  rb->SendLong(*result);
}

void ServerFamily::BgSaveFb(boost::intrusive_ptr<Transaction> trans) {
  GenericError ec = WaitUntilSaveFinished(trans.get());
  if (ec) {
    LOG(INFO) << "Error in BgSaveFb: " << ec.Format();
  }
}

std::optional<SaveCmdOptions> ServerFamily::GetSaveCmdOpts(facade::ParsedArgs args,
                                                           CommandContext* cmd_cntx) {
  if (args.size() > 3) {
    cmd_cntx->SendError(kSyntaxErr);
    return {};
  }

  SaveCmdOptions save_cmd_opts;
  save_cmd_opts.new_version = absl::GetFlag(FLAGS_df_snapshot_format);

  if (args.size() >= 1) {
    string sub_cmd = absl::AsciiStrToUpper(args[0]);
    if (sub_cmd == "DF") {
      save_cmd_opts.new_version = true;
    } else if (sub_cmd == "RDB") {
      save_cmd_opts.new_version = false;
    } else {
      cmd_cntx->SendError(UnknownSubCmd(sub_cmd, "SAVE"), kSyntaxErrType);
      return {};
    }
  }

  if (args.size() >= 2) {
    if (detail::IsCloudPath(args[1])) {
      save_cmd_opts.cloud_uri = args[1];
    } else {
      // no cloud_uri get basename and return
      save_cmd_opts.basename = args[1];
      return save_cmd_opts;
    }
    // cloud_uri is set so get basename if provided
    if (args.size() == 3) {
      save_cmd_opts.basename = args[2];
    }
  }

  return save_cmd_opts;
}

// BGSAVE [SCHEDULE] [DF|RDB] [CLOUD_URI [BASENAME] | BASENAME]
void ServerFamily::BgSave(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  facade::ParsedArgs args = parser.UnparsedArgs();
  // SCHEDULE is parsed for client compatibility but is a no-op: concurrent
  // saves are still rejected by DoSaveCheckAndStart; we do not queue.
  if (!args.empty() && absl::EqualsIgnoreCase(args[0], "SCHEDULE")) {
    args = args.Tail();
  }

  if (!args.empty() && absl::EqualsIgnoreCase(args[0], "HELP")) {
    return SendSaveHelp(rb, true);
  }

  auto maybe_res = GetSaveCmdOpts(args, cmd_cntx);
  if (!maybe_res) {
    return;
  }

  DoSaveCheckAndStartOpts opts{.bg_save = true};
  if (auto ec = DoSaveCheckAndStart(*maybe_res, cmd_cntx->tx(), opts); ec) {
    return cmd_cntx->SendError(ec.Format());
  }
  bg_save_fb_.JoinIfNeeded();
  bg_save_fb_ = fb2::Fiber("bg_save_fiber", &ServerFamily::BgSaveFb, this,
                           boost::intrusive_ptr<Transaction>(cmd_cntx->tx()));
  cmd_cntx->rb()->SendOk();
}

// SAVE [DF|RDB] [CLOUD_URI [BASENAME] | BASENAME]
// Allows saving the snapshot of the dataset on disk, potentially overriding the format
// and the snapshot name.
void ServerFamily::Save(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  facade::ParsedArgs args = parser.UnparsedArgs();
  if (!args.empty() && absl::EqualsIgnoreCase(args[0], "HELP")) {
    return SendSaveHelp(rb, false);
  }

  auto maybe_res = GetSaveCmdOpts(args, cmd_cntx);
  if (!maybe_res) {
    return;
  }

  GenericError ec = DoSave(*maybe_res, cmd_cntx->tx());
  if (ec) {
    return cmd_cntx->SendError(ec.Format());
  } else {
    rb->SendOk();
  }
}

void ServerFamily::ResetStat(Namespace* ns) {
  shard_set->pool()->AwaitBrief(
      [registry = service_.mutable_registry(), ns](unsigned index, auto*) {
        registry->ResetCallStats(index);
        EngineShard* shard = EngineShard::tlocal();
        if (shard) {
          auto& db_slice = ns->GetDbSlice(shard->shard_id());
          db_slice.ResetEvents();
        }
        facade::ResetStats();
        ServerState::tlocal()->exec_freq_count.clear();

        auto reset_cb = [](uint64_t) -> uint64_t { return 0u; };
        ServerState::tlocal()->stats.tx_width_freq_arr.apply(reset_cb);
        ServerState::tlocal()->stats.squash_width_freq_arr.apply(reset_cb);
      });
}

Metrics ServerFamily::GetMetrics(Namespace* ns, const MetricsCollectOpts& opts) const {
  Metrics result;

  uint64_t start = absl::GetCurrentTimeNanos();

  // Each proactor accumulates into its own slot (indexed by proactor id), so the
  // fan-out callback runs fully in parallel with no shared-state locking. The
  // per-thread partials are folded into `result` on this thread afterwards.
  std::vector<Metrics> partials(service_.proactor_pool().size());

  auto cb = [&partials, ns, registry = service_.mutable_registry(), &opts,
             dfly_cmd = dfly_cmd_.get()](unsigned index, ProactorBase* pb) {
    partials[index].InitFromThread(ns, registry, index, opts, dfly_cmd);
  };

  // AwaitBrief (not AwaitFiberOnAll): the callback only reads thread-local/atomic state into
  // its own partials slot and never yields, so it can run directly in each IO loop, avoiding
  // a per-proactor fiber spawn on every INFO call.
  service_.proactor_pool().AwaitBrief(std::move(cb));

  // Fold per-thread partials into the aggregate result on this thread.
  for (const Metrics& partial : partials)
    result.Merge(partial);
  rng::sort(result.aof_stats, {}, &pair<ShardId, AofStats>::first);

  // The per-thread deltas are read at slightly different moments, so the sum can transiently
  // dip below zero; a large negative value however means an accounting leak.
  constexpr int64_t kTlsAccountingDipThreshold = -1024 * 1024;
  if (result.tls_bytes < kTlsAccountingDipThreshold) {
    LOG_EVERY_T(WARNING, 60) << "tls_bytes accounting went negative: " << result.tls_bytes;
  }
  result.tls_bytes = std::max<int64_t>(0, result.tls_bytes);

#ifdef WITH_SEARCH
  // HNSW indices live in a single global registry shared across shards, so their
  // footprint must be added once — not per-shard. Track it in both the search_used
  // breakdown (memory_by_class_bytes{class="search_used"}) and the overall heap
  // gauge (memory_used_bytes). See issue #7110.
  size_t hnsw_memory = GlobalHnswIndexRegistry::Instance().GetTotalMemoryUsage();
  result.search_stats.used_memory += hnsw_memory;
  result.heap_used_bytes += hnsw_memory;
#endif

  uint64_t after_cb = absl::GetCurrentTimeNanos();

  // Normalize moving average stats
  result.qps /= 6;
  result.traverse_ttl_per_sec /= 6;
  result.delete_ttl_per_sec /= 6;

  if (!ServerState::IsMaster()) {
    result.replica_side_info = replica_manager_->GetSummary();
  }

  {
    util::fb2::LockGuard lk{loading_stats_mu_};
    result.loading_stats = loading_stats_;
  }

  result.save_in_progress = thread_safe_save_info_.Get().save_in_progress;

  result.migration_errors_total = service_.cluster_family().MigrationsErrorsCount();
  result.acl_stats = service_.user_registry().GetAclStats();

  // Update peak stats. We rely on the fact that GetMetrics is called frequently enough to
  // update peak_stats_ from it.
  {
    util::fb2::LockGuard lk{peak_stats_mu_};
    // Note: PeakStats::conn_dispatch_queue_bytes is a legacy name. It now tracks the combined
    // server-wide total of dispatch_queue_bytes and pipeline_queue_bytes for ALL connections.
    UpdateMax(&peak_stats_.conn_dispatch_queue_bytes,
              result.facade_stats.conn_stats.dispatch_queue_bytes +
                  result.facade_stats.conn_stats.pipeline_queue_bytes);
    UpdateMax(&peak_stats_.conn_read_buf_capacity,
              result.facade_stats.conn_stats.read_buf_capacity);
    result.peak_stats = peak_stats_;
  }

  result.peak_stats = peak_stats_;
  if (opts.cmd_latency)
    result.cmd_latency_map = service_.mutable_registry()->LatencyMap();
  result.used_mem_peak = glob_memory_peaks.used.load(memory_order_relaxed);
  result.used_mem_rss_peak = glob_memory_peaks.rss.load(memory_order_relaxed);

  uint64_t delta_ms = (absl::GetCurrentTimeNanos() - start) / 1'000'000;
  if (delta_ms > 30) {
    uint64_t cb_dur = (after_cb - start) / 1'000'000;
    LOG(INFO) << "GetMetrics took " << delta_ms << " ms, out of which callback took " << cb_dur
              << " ms";
  }
  return result;
}

string ServerFamily::FormatInfoMetrics(
    const Metrics& m, std::string_view section, bool priveleged,
    const std::shared_ptr<const facade::TlsCertInfo>& cert_info) const {
  string info;
  DbStats total;

  for (const auto& db_stats : m.db_stats)
    total += db_stats;

  auto section_enabled = [&](string_view name, bool hidden) {
    return (!hidden && section.empty()) || section == "ALL" || section == name;
  };

  auto should_enter = [&](string_view name, bool hidden = false) {
    if (section_enabled(name, hidden)) {
      auto normalized_name = string{name.substr(0, 1)} + absl::AsciiStrToLower(name.substr(1));
      absl::StrAppend(&info, info.empty() ? "" : "\r\n", "# ", normalized_name, "\r\n");
      return true;
    }
    return false;
  };

  auto append = [&info](const absl::AlphaNum& a1, const absl::AlphaNum& a2) {
    absl::StrAppend(&info, a1, ":", a2, "\r\n");
  };

  // Fetch the save controller (it takes save_mu_) only when a section that consults it will
  // render: MEMORY (also default) or the hidden PERSISTENCE. Shared so INFO ALL locks once.
  std::shared_ptr<detail::SaveStagesController> save_controller;
  if (section_enabled("MEMORY", false) || section_enabled("PERSISTENCE", true))
    save_controller = GetSaveController();

  bool show_managed_info = priveleged || !absl::GetFlag(FLAGS_managed_service_info);

  // For some reason on some distributions (like Fedora and OpenSuse) each call to append
  // increase the stack usage of this function. So we use the lambda trick to avoid this.
  // Also, it's more readable.
  auto add_server_info = [&] {
    ProactorBase* proactor = ProactorBase::me();

    // proactor might be null in tests.
    auto kind = proactor ? ProactorBase::me()->GetKind() : ProactorBase::EPOLL;
    const char* multiplex_api = (kind == ProactorBase::IOURING) ? "iouring" : "epoll";

    append("redis_version", kRedisVersion);
    append("dragonfly_version", GetVersion());
    append("redis_mode", GetRedisMode());
    append("arch_bits", 64);
    // Add process_id for Redis compatibility (same order as Redis INFO output).
    append("process_id", getpid());

    if (show_managed_info) {
      append("os", GetOSString());
      append("thread_count", service_.proactor_pool().size());
    }
    append("multiplexing_api", multiplex_api);
    append("tcp_port", GetFlag(FLAGS_port));

#ifdef DFLY_USE_SSL
    if (cert_info) {
      append("tls_cert_subject", cert_info->subject);
      append("tls_cert_issuer", cert_info->issuer);
      append("tls_cert_not_before", cert_info->not_before);
      append("tls_cert_not_after", cert_info->not_after);
    }
#endif

    // Add availability_zone if it's not empty
    const auto& az = GetFlag(FLAGS_availability_zone);
    if (!az.empty()) {
      append("availability_zone", az);
    }

    uint64_t uptime = time(NULL) - start_time_;
    append("uptime_in_seconds", uptime);
    append("uptime_in_days", uptime / (3600 * 24));

    append("hz", GetFlag(FLAGS_hz));
    append("executable", base::kProgramName);
    absl::CommandLineFlag* flagfile_flag = absl::FindCommandLineFlag("flagfile");
    append("config_file", flagfile_flag->CurrentValue());
  };

  auto add_clients_info = [&] {
    append("connected_clients",
           m.facade_stats.conn_stats.num_conns_main + m.facade_stats.conn_stats.num_conns_other);
    append("max_clients", GetFlag(FLAGS_maxclients));
    append("client_read_buffer_bytes", m.facade_stats.conn_stats.read_buf_capacity);
    append("blocked_clients", m.facade_stats.conn_stats.num_blocked_clients);
    append("pipeline_queue_length", m.facade_stats.conn_stats.pipeline_queue_entries);
    append("send_delay_ms", GetDelayMs(m.oldest_pending_send_ts));
    append("timeout_disconnects", m.coordinator_stats.conn_timeout_events);
  };

  auto add_mem_info = [&] {
    append("used_memory", m.heap_used_bytes);
    append("used_memory_human", HumanReadableNumBytes(m.heap_used_bytes));
    append("used_memory_peak", m.used_mem_peak);
    append("used_memory_peak_human", HumanReadableNumBytes(m.used_mem_peak));

    // Virtual memory size, upper bound estimation on the RSS memory used by the fiber stacks.
    append("fibers_stack_vms", m.worker_fiber_stack_size);
    append("fibers_count", m.worker_fiber_count);

    io::StatusData sdata;
    bool success = ReadProcStats(&sdata);
    size_t rss = FetchRssMemory(sdata);
    if (success) {
      append("used_memory_rss", rss);
      append("used_memory_rss_human", HumanReadableNumBytes(rss));
      append("used_memory_peak_rss", m.used_mem_rss_peak);
    }

    size_t limit = max_memory_limit.load(memory_order_relaxed);
    append("maxmemory", limit);
    append("maxmemory_human", HumanReadableNumBytes(limit));

    append("used_memory_lua", m.lua_stats.used_bytes);

    // Blob - all these cases where the key/objects are represented by a single blob allocated on
    // heap. For example, strings or intsets. members of lists, sets, zsets etc
    // are not accounted for to avoid complex computations. In some cases, when number of members
    // is known we approximate their allocations by taking 16 bytes per member.
    append("object_used_memory", total.obj_memory_usage);

    for (unsigned type = 0; type < total.memory_usage_by_type.size(); type++) {
      size_t mem = total.memory_usage_by_type[type];
      if (mem > 0) {
        append(absl::StrCat("type_used_memory_", ObjTypeToString(type)), mem);
      }
    }
    append("table_used_memory", total.table_mem_usage);
    append("prime_capacity", total.prime_capacity);
    append("num_entries", total.key_count);
    append("inline_keys", total.inline_keys);
    append("small_string_bytes", m.small_string_bytes);
    append("pipeline_cache_bytes", m.facade_stats.conn_stats.pipeline_cmd_cache_bytes);
    append("dispatch_queue_bytes", m.facade_stats.conn_stats.dispatch_queue_bytes);
    append("pipeline_queue_bytes", m.facade_stats.conn_stats.pipeline_queue_bytes);
    append("dispatch_queue_subscriber_bytes",
           m.facade_stats.conn_stats.dispatch_queue_subscriber_bytes);
    append("dispatch_queue_peak_bytes", m.peak_stats.conn_dispatch_queue_bytes);
    append("client_read_buffer_peak_bytes", m.peak_stats.conn_read_buf_capacity);
    append("tls_bytes", m.tls_bytes);
    append("snapshot_serialization_bytes", m.serialization_bytes);
    append("commands_squashing_replies_bytes",
           m.facade_stats.reply_stats.squashing_current_reply_size.load(memory_order_relaxed));
    append("psync_buffer_size", m.lsn_buffer_size);
    append("psync_buffer_bytes", m.lsn_buffer_bytes);

    if (GetFlag(FLAGS_cache_mode)) {
      append("cache_mode", "cache");
      // PHP Symphony needs this field to work.
      append("maxmemory_policy", "eviction");
    } else {
      append("cache_mode", "store");
      // Compatible with redis based frameworks.
      append("maxmemory_policy", "noeviction");
    }

    // master
    if (!m.replica_side_info) {
      append("replication_streaming_buffer_bytes", m.replication_stats.streamer_buf_capacity_bytes);
      append("replication_full_sync_buffer_bytes", m.replication_stats.full_sync_buf_bytes);
    }

    if (save_controller) {
      append("save_buffer_bytes", save_controller->GetSaveBuffersSize());
    }
  };

  auto add_stats_info = [&] {
    auto& conn_stats = m.facade_stats.conn_stats;
    auto& reply_stats = m.facade_stats.reply_stats;

    append("total_connections_received", conn_stats.conn_received_cnt);
    append("total_handshakes_started", conn_stats.handshakes_started);
    append("total_handshakes_completed", conn_stats.handshakes_completed);
    append("total_commands_processed", conn_stats.command_cnt_main + conn_stats.command_cnt_other);
    append("instantaneous_ops_per_sec", m.qps);
    append("total_pipelined_commands", conn_stats.pipelined_cmd_cnt);
    append("pipeline_throttle_total", conn_stats.pipeline_throttle_count);
    append("batch_read_commands_total", m.coordinator_stats.batch_read_commands_total);
    append("batch_write_commands_total", m.coordinator_stats.batch_write_commands_total);
    append("batch_read_commands_bytes", m.coordinator_stats.batch_read_commands_bytes);
    append("batch_write_commands_bytes", m.coordinator_stats.batch_write_commands_bytes);
    append("rw_throttle_batches_total", m.coordinator_stats.rw_throttle_batches_total);
    append("pipelined_latency_usec", conn_stats.pipelined_cmd_latency);
    append("total_net_input_bytes", conn_stats.io_read_bytes);
    append("connection_migrations", conn_stats.num_migrations);
    append("connection_recv_provided_calls", conn_stats.num_recv_provided_calls);
    append("total_net_output_bytes", reply_stats.io_write_bytes);
    append("rdb_save_usec", m.coordinator_stats.rdb_save_usec);
    append("rdb_save_count", m.coordinator_stats.rdb_save_count);
    append("big_value_preemptions", m.coordinator_stats.big_value_preemptions);
    append("compressed_blobs", m.coordinator_stats.compressed_blobs);
    append("instantaneous_input_kbps", -1);
    append("instantaneous_output_kbps", -1);
    append("rejected_connections", -1);
    append("expired_keys", total.events.expired_keys);
    append("evicted_keys", total.events.evicted_keys);
    append("total_heartbeat_expired_keys", m.shard_stats.total_heartbeat_expired_keys);
    append("total_heartbeat_expired_bytes", m.shard_stats.total_heartbeat_expired_bytes);
    append("total_heartbeat_expired_calls", m.shard_stats.total_heartbeat_expired_calls);
    append("hard_evictions", m.events.hard_evictions);
    append("garbage_checked", m.events.garbage_checked);
    append("garbage_collected", m.events.garbage_collected);
    append("bump_ups", m.events.bumpups);
    append("stash_unloaded", m.events.stash_unloaded);
    append("oom_rejections", m.events.insertion_rejections + m.coordinator_stats.oom_error_cmd_cnt);
    append("traverse_ttl_sec", m.traverse_ttl_per_sec);
    append("delete_ttl_sec", m.delete_ttl_per_sec);
    append("keyspace_hits", m.events.hits);
    append("keyspace_misses", m.events.misses);
    append("keyspace_mutations", m.events.mutations);
    append("total_reads_processed", conn_stats.io_read_cnt);
    append("total_writes_processed", reply_stats.io_write_calls);
    append("defrag_attempt_total", m.shard_stats.defrag_attempt_total);
    append("defrag_realloc_total", m.shard_stats.defrag_realloc_total);
    append("defrag_task_invocation_total", m.shard_stats.defrag_task_invocation_total);
    append("async_delete_task_invocation_total", m.shard_stats.async_delete_task_invocation_total);
    append("borrowed_strings_sent_total", reply_stats.borrowed_string_sent_cnt);

    // Number of connections that are currently blocked on grabbing interpreter.
    append("blocked_on_interpreter", m.coordinator_stats.blocked_on_interpreter);
    append("lua_interpreter_cnt", m.lua_stats.interpreter_cnt);

    // Total number of events of when a connection was blocked on grabbing interpreter.
    append("lua_blocked_total", m.lua_stats.blocked_cnt);

    append("lua_interpreter_return", m.lua_stats.interpreter_return);
    append("lua_force_gc_calls", m.lua_stats.force_gc_calls);
    append("lua_gc_freed_memory_total", m.lua_stats.gc_freed_memory);
    append("lua_gc_duration_total_sec", m.lua_stats.gc_duration_ns * 1e-9);

    append("total_journal_omits", m.events.journal_omit);
    append("total_serialize_skips", m.events.serialize_skip);
  };

  auto add_tiered_info = [&] {
    append("tiered_entries", total.tiered_entries);
    append("tiered_entries_bytes", total.tiered_used_bytes);
    append("tiered_entries_bytes_human", HumanReadableNumBytes(total.tiered_used_bytes));

    append("tiered_total_stashes", m.tiered_stats.total_stashes);
    append("tiered_total_fetches", m.tiered_stats.total_fetches);
    append("tiered_total_cancels", m.tiered_stats.total_cancels);
    append("tiered_total_deletes", m.tiered_stats.total_deletes);
    append("tiered_total_uploads", m.tiered_stats.total_uploads);
    append("tiered_total_defrags", m.tiered_stats.total_defrags);
    append("tiered_total_repacks", m.tiered_stats.total_repacks);

    append("tiered_total_stash_overflows", m.tiered_stats.total_stash_overflows);
    append("tiered_heap_buf_allocations", m.tiered_stats.total_heap_buf_allocs);
    append("tiered_registered_buf_allocations", m.tiered_stats.total_registered_buf_allocs);

    append("tiered_allocated_bytes", m.tiered_stats.allocated_bytes);
    append("tiered_capacity_bytes", m.tiered_stats.capacity_bytes);

    append("tiered_alloc_segment_bytes", m.tiered_stats.alloc_segment_bytes);
    append("tiered_alloc_large_bytes", m.tiered_stats.alloc_large_bytes);
    append("tiered_alloc_free_extent_bytes", m.tiered_stats.alloc_free_extent_bytes);

    append("tiered_pending_read_cnt", m.tiered_stats.pending_read_cnt);
    append("tiered_pending_read_bytes", m.tiered_stats.pending_read_bytes);
    append("tiered_pending_stash_cnt", m.tiered_stats.pending_stash_cnt);
    append("tiered_pending_stash_bytes", m.tiered_stats.pending_stash_bytes);

    // Mean device pressure across shards: in-flight IO bytes relative to the aggregate
    // tiered_max_pending_bytes cap. Read + write usage is exported separately (reads are the
    // priority traffic; writes yield to total pressure) plus their sum. >= 100 means the device is
    // at/over its cap.
    const uint64_t total_cap = m.tiered_stats.max_pending_bytes;
    const uint64_t read_pct = total_cap ? (m.tiered_stats.pending_read_bytes * 100) / total_cap : 0;
    const uint64_t write_pct =
        total_cap ? (m.tiered_stats.pending_stash_bytes * 100) / total_cap : 0;
    append("tiered_device_read_usage_percent", read_pct);
    append("tiered_device_write_usage_percent", write_pct);
    append("tiered_device_total_usage_percent", read_pct + write_pct);

    append("tiered_small_bins_cnt", m.tiered_stats.small_bins_cnt);
    append("tiered_small_bins_entries_cnt", m.tiered_stats.small_bins_entries_cnt);
    append("tiered_small_bins_entries_bytes", m.tiered_stats.small_bins_entries_bytes);
    append("tiered_small_bins_filling_bytes", m.tiered_stats.small_bins_filling_bytes);
    append("tiered_small_bins_estimated_bucket_fragmentation",
           m.tiered_stats.estimated_bin_bucket_fragmentation);

    append("tiered_cold_storage_bytes", m.tiered_stats.cold_storage_bytes);
    append("tiered_offloading_usec", m.tiered_stats.total_offloading_usec);
    append("tiered_defrag_usec", m.tiered_stats.total_defrag_usec);
    append("tiered_offloading_stashes", m.tiered_stats.total_offloading_stashes);
    append("tiered_repack_usec", m.tiered_stats.total_repack_usec);
    append("tiered_ram_hits", m.events.ram_hits);
    append("tiered_ram_cool_hits", m.events.ram_cool_hits);
    append("tiered_ram_misses", m.events.ram_misses);

    append("tiered_clients_throttled", m.tiered_stats.clients_throttled);
    append("tiered_total_clients_throttled", m.tiered_stats.total_clients_throttled);
  };

  auto add_persistence_info = [&] {
    size_t current_snap_keys = 0;
    size_t total_snap_keys = 0;
    double perc = 0;
    bool is_saving = false;
    uint32_t curent_durration_sec = 0;
    if (save_controller) {
      is_saving = true;
      curent_durration_sec = save_controller->GetCurrentSaveDuration();
      auto res = save_controller->GetCurrentSnapshotProgress();
      if (res.total_keys != 0) {
        current_snap_keys = res.current_keys;
        total_snap_keys = res.total_keys;
        perc = (static_cast<double>(current_snap_keys) / total_snap_keys) * 100;
      }
    }

    append("current_snapshot_perc", perc);
    append("current_save_keys_processed", current_snap_keys);
    append("current_save_keys_total", total_snap_keys);

    auto save_info = GetLastSaveInfo();
    // when last success save
    append("last_success_save", save_info.save_time);
    append("last_saved_file", save_info.file_name);
    append("last_success_save_duration_sec", save_info.success_duration_sec);

    ServerState* ss = ServerState::tlocal();

    // ss can be null in tests.
    unsigned is_loading = ss && (ss->gstate() == GlobalState::LOADING);
    append("loading", is_loading);
    append("saving", is_saving);
    append("current_save_duration_sec", curent_durration_sec);

    for (const auto& k_v : save_info.freq_map) {
      append(StrCat("rdb_", k_v.first), k_v.second);
    }
    append("rdb_changes_since_last_success_save", m.events.update);

    append("rdb_bgsave_in_progress", static_cast<int>(save_info.bgsave_in_progress));
    std::string val = save_info.last_bgsave_status ? "ok" : "err";
    append("rdb_last_bgsave_status", val);

    // when last failed save
    append("last_failed_save", save_info.last_error_time);
    append("last_error", save_info.last_error.Format());
    append("last_failed_save_duration_sec", save_info.failed_duration_sec);

    AppendAofInfo(save_info, m, &info);
  };

  auto add_tx_info = [&] {
    append("tx_shard_polls", m.shard_stats.poll_execution_total);
    append("tx_shard_optimistic_total", m.shard_stats.tx_optimistic_total);
    append("tx_shard_ooo_total", m.shard_stats.tx_ooo_total);
    append("tx_global_total", m.coordinator_stats.tx_global_cnt);
    append("tx_normal_total", m.coordinator_stats.tx_normal_cnt);
    append("tx_inline_runs_total", m.coordinator_stats.tx_inline_runs);
    append("tx_schedule_cancel_total", m.coordinator_stats.tx_schedule_cancel_cnt);
    append("tx_with_freq", absl::StrJoin(m.coordinator_stats.tx_width_freq_arr, ","));
    append("squash_with_freq", absl::StrJoin(m.coordinator_stats.squash_width_freq_arr, ","));
    append("tx_queue_len", m.tx_queue_len);

    append("eval_io_coordination_total", m.coordinator_stats.eval_io_coordination_cnt);
    append("eval_shardlocal_coordination_total",
           m.coordinator_stats.eval_shardlocal_coordination_cnt);
    append("eval_squashed_flushes", m.coordinator_stats.eval_squashed_flushes);
  };

  auto add_repl_info = [&] {
    if (!m.replica_side_info) {
      vector<ReplicaRoleInfo> replicas_info = dfly_cmd_->GetReplicasRoleInfo();
      append("role", "master");
      append("connected_slaves", replicas_info.size());

      if (show_managed_info) {
        for (size_t i = 0; i < replicas_info.size(); i++) {
          auto& r = replicas_info[i];
          // e.g. slave0:ip=172.19.0.3,port=6379,state=full_sync
          append(StrCat("slave", i), StrCat("ip=", r.address, ",port=", r.listening_port,
                                            ",state=", r.state, ",lag=", r.lsn_lag));
        }
      }
      append("master_replid", replica_manager_->master_replid());
    } else {
      append("role", GetFlag(FLAGS_info_replication_valkey_compatible) ? "slave" : "replica");

      auto replication_info_cb = [&](const Replica::Summary& rinfo) {
        append("master_host", rinfo.host);
        append("master_port", rinfo.port);

        const char* link = rinfo.master_link_established ? "up" : "down";
        append("master_link_status", link);
        append("master_last_io_seconds_ago", rinfo.master_last_io_sec);
        append("master_sync_in_progress", rinfo.full_sync_in_progress);
        append("master_replid", rinfo.master_id);
        if (rinfo.full_sync_done || (rinfo.passed_full_sync && !rinfo.master_link_established))
          append("slave_repl_offset", rinfo.repl_offset_sum);
        append("slave_priority", GetFlag(FLAGS_replica_priority));
        append("slave_read_only", 1);
        append("psync_attempts", rinfo.psync_attempts);
        append("psync_successes", rinfo.psync_successes);
      };

      const auto& info = *m.replica_side_info;

      replication_info_cb(info.summary);
      // Special case, when multiple masters replicate to a single replica.
      for (const auto& summary : info.cl_repl_summary) {
        replication_info_cb(summary);
      }
    }
  };

  auto add_cmdstats = [&] {
    auto append_sorted = [&append](string_view prefix, auto display) {
      sort(display.begin(), display.end());
      for (const auto& k_v : display) {
        append(StrCat(prefix, k_v.first), k_v.second);
      }
    };

    vector<pair<string_view, string>> commands;
    auto named = service_.mutable_registry()->NamedCallStats(m.cmd_call_stats);
    for (const auto& [name, stats] : named) {
      const auto calls = stats.first, sum = stats.second;
      commands.push_back(
          {name, absl::StrJoin({absl::StrCat("calls=", calls), absl::StrCat("usec=", sum),
                                absl::StrCat("usec_per_call=", static_cast<double>(sum) / calls)},
                               ",")});
    }

    auto unknown_cmd = service_.UknownCmdMap();

    append_sorted("cmdstat_", std::move(commands));
    append_sorted("unknown_",
                  vector<pair<string_view, uint64_t>>(unknown_cmd.cbegin(), unknown_cmd.cend()));
  };

  if (should_enter("SERVER")) {
    add_server_info();
  }

  if (should_enter("CLIENTS")) {
    add_clients_info();
  }

  if (should_enter("MEMORY")) {
    add_mem_info();
  }

  if (should_enter("STATS")) {
    add_stats_info();
  }

  if (should_enter("TIERED", true)) {
    add_tiered_info();
  }

  if (should_enter("PERSISTENCE", true)) {
    add_persistence_info();
  }

  if (should_enter("TRANSACTION", true)) {
    add_tx_info();
  }

  if (should_enter("REPLICATION")) {
    add_repl_info();
  }

  if (should_enter("COMMANDSTATS", true)) {
    add_cmdstats();
  }

  if (should_enter("MODULES")) {
    append("module",
           "name=ReJSON,ver=20000,api=1,filters=0,usedby=[search],using=[],options=[handle-io-"
           "errors]");
    append("module",
           "name=search,ver=20000,api=1,filters=0,usedby=[],using=[ReJSON],options=[handle-io-"
           "errors]");
  }

#ifdef WITH_SEARCH
  if (should_enter("SEARCH", true)) {
    append("search_memory", m.search_stats.used_memory);
    append("search_num_indices", m.search_stats.num_indices);
    append("search_num_entries", m.search_stats.num_entries);
  }
#endif

  if (should_enter("ERRORSTATS", true)) {
    for (const auto& k_v : m.facade_stats.reply_stats.err_count) {
      append(k_v.first, k_v.second);
    }
  }

  if (should_enter("KEYSPACE")) {
    for (size_t i = 0; i < m.db_stats.size(); ++i) {
      const auto& stats = m.db_stats[i];
      bool show = (i == 0) || (stats.key_count > 0);
      if (show) {
        size_t total = stats.events.hits + stats.events.misses;
        double hit_ratio =
            (total > 0) ? static_cast<double>(stats.events.hits) / (total)*100.0 : 0.0;
        string val = StrCat("keys=", stats.key_count, ",expires=", stats.expire_count,
                            ",hits=", stats.events.hits, ",misses=", stats.events.misses,
                            ",hit_ratio=", absl::StrFormat("%.2f", hit_ratio),
                            ",avg_ttl=-1");  // TODO
        append(StrCat("db", i), val);
      }
    }
  }

#ifndef __APPLE__
  if (should_enter("CPU")) {
    struct rusage ru, cu, tu;
    getrusage(RUSAGE_SELF, &ru);
    getrusage(RUSAGE_CHILDREN, &cu);
    getrusage(RUSAGE_THREAD, &tu);
    append("used_cpu_sys", StrCat(ru.ru_stime.tv_sec, ".", ru.ru_stime.tv_usec));
    append("used_cpu_user", StrCat(ru.ru_utime.tv_sec, ".", ru.ru_utime.tv_usec));
    append("used_cpu_sys_children", StrCat(cu.ru_stime.tv_sec, ".", cu.ru_stime.tv_usec));
    append("used_cpu_user_children", StrCat(cu.ru_utime.tv_sec, ".", cu.ru_utime.tv_usec));
    append("used_cpu_sys_main_thread", StrCat(tu.ru_stime.tv_sec, ".", tu.ru_stime.tv_usec));
    append("used_cpu_user_main_thread", StrCat(tu.ru_utime.tv_sec, ".", tu.ru_utime.tv_usec));
  }
#endif

  if (should_enter("CLUSTER")) {
    append("cluster_enabled", IsClusterEnabledOrEmulated());
    append("migration_errors_total", m.migration_errors_total);
    append("total_migrated_keys", m.shard_stats.total_migrated_keys);
  }

  if (should_enter("LATENCYSTATS")) {
    for (const auto& [cmd_name, hist] : m.cmd_latency_map) {
      if (!hist) {
        continue;
      }

      if (is_histogram_empty(hist)) {
        continue;
      }

      absl::InlinedVector<std::string, 4> stats;
      for (const auto percentile : kLatencyPercentiles) {
        const auto value = hdr_value_at_percentile(hist, percentile);
        // If the percentile is an integer, print it as an integer, otherwise print it as a double
        if (std::trunc(percentile) == percentile) {
          stats.emplace_back(absl::StrFormat("p%d=%d", static_cast<int64_t>(percentile), value));
        } else {
          stats.emplace_back(absl::StrFormat("p%g=%d", percentile, value));
        }
      }

      append(absl::StrFormat("latency_percentiles_usec_%s", cmd_name), absl::StrJoin(stats, ","));
    }
  }

  if (should_enter("ACL", true)) {
    const auto& acl = m.acl_stats;
    append("acl_num_users", acl.num_users);
    append("acl_num_passwords", acl.num_passwords);
    append("acl_num_cat_changes", acl.num_cat_changes);
    append("acl_num_cmd_changes", acl.num_cmd_changes);
    append("acl_num_key_globs", acl.num_key_globs);
    append("acl_key_globs_bytes", acl.key_globs_bytes);
    append("acl_num_pubsub_globs", acl.num_pubsub_globs);
    append("acl_pubsub_globs_bytes", acl.pubsub_globs_bytes);
    append("acl_total_bytes", acl.TotalBytes());
  }

  return info;
}

void ServerFamily::Info(facade::CmdArgParser parser, CommandContext* cmd_cntx) {
  std::vector<std::string> sections;
  bool need_metrics{false};  // Save time - do not fetch metrics if we don't need them.
  // Start with nothing; each requested section enables what it needs (default INFO below).
  MetricsCollectOpts opts{.replication_memory = false, .cmd_stats = false, .cmd_latency = false};
  Metrics metrics;

  CmdArgParser::Range section_range = parser.RemainingRange();
  sections.reserve(section_range.size());
  for (string_view section_arg : section_range) {
    sections.emplace_back(absl::AsciiStrToUpper(section_arg));
    const auto& section = sections.back();
    need_metrics |= (section != "SERVER") && (section != "REPLICATION");

    const bool is_all = section == "ALL";
    opts.replication_memory |= is_all || (section == "MEMORY");
    opts.cmd_stats |= is_all || (section == "COMMANDSTATS");
    opts.cmd_latency |= is_all || (section == "LATENCYSTATS");
  }

  if (need_metrics || sections.empty()) {
    if (sections.empty()) {
      // Default INFO renders MEMORY and LATENCYSTATS (but not the hidden COMMANDSTATS).
      opts.replication_memory = true;
      opts.cmd_latency = true;
    }
    metrics = GetMetrics(cmd_cntx->server_conn_cntx()->ns, opts);
  } else if (!ServerState::IsMaster()) {
    metrics.replica_side_info = replica_manager_->GetSummary();
  }

  std::string info;
  bool is_priveleged = cmd_cntx->conn()->IsPrivileged();
  // For multiple requested sections, invalid section names are ignored (not included in the
  // output). The command does not abort or return an error if some sections are invalid. This
  // matches Valkey behavior.
  if (sections.empty()) {  // No sections: default to all sections.
    info = FormatInfoMetrics(metrics, "", is_priveleged, cmd_cntx->conn()->GetTlsCertInfo());
  } else if (sections.size() == 1) {  // Single section
    info =
        FormatInfoMetrics(metrics, sections[0], is_priveleged, cmd_cntx->conn()->GetTlsCertInfo());
  } else {  // Multiple sections: concatenate results for each requested section.
    for (const auto& section : sections) {
      const std::string section_str =
          FormatInfoMetrics(metrics, section, is_priveleged, cmd_cntx->conn()->GetTlsCertInfo());
      if (!section_str.empty()) {
        if (!info.empty()) {
          absl::StrAppend(&info, "\r\n", section_str);
        } else {
          info = section_str;
        }
      }
    }
  }

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  rb->SendVerbatimString(info);
}

void ServerFamily::Hello(CmdArgParser parser, CommandContext* cmd_cntx) {
  facade::ParsedArgs args = parser.UnparsedArgs();
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  // Without arguments HELLO keeps the current protocol.
  bool is_resp3 = rb->IsResp3();
  bool has_auth = false;
  bool has_setname = false;
  string_view username;
  string_view password;
  string_view clientname;

  if (!args.empty()) {
    string_view proto_version = args[0];
    is_resp3 = proto_version == "3";
    bool valid_proto_version = proto_version == "2" || is_resp3;
    if (!valid_proto_version) {
      cmd_cntx->SendError(UnknownCmd("HELLO", args, cmd_cntx->cid()->NonSecretArgCount(args)));
      return;
    }

    for (uint32_t i = 1; i < args.size(); i++) {
      auto sub_cmd = args[i];
      auto moreargs = args.size() - 1 - i;
      if (absl::EqualsIgnoreCase(sub_cmd, "AUTH") && moreargs >= 2) {
        has_auth = true;
        username = args[i + 1];
        password = args[i + 2];
        i += 2;
      } else if (absl::EqualsIgnoreCase(sub_cmd, "SETNAME") && moreargs > 0) {
        has_setname = true;
        clientname = args[i + 1];
        i += 1;
      } else {
        cmd_cntx->SendError(kSyntaxErr);
        return;
      }
    }
  }

  ConnectionContext* cntx = cmd_cntx->server_conn_cntx();
  if (has_auth && !DoAuth(cntx, username, password)) {
    return cmd_cntx->SendError(facade::kAuthRejected, facade::kNoAuthErrType);
  }

  if (cntx->req_auth && !cntx->authenticated) {
    cmd_cntx->SendError(
        "-NOAUTH HELLO must be called with the client already "
        "authenticated, otherwise the HELLO <proto> AUTH <user> <pass> "
        "option can be used to authenticate the client and "
        "select the RESP protocol version at the same time",
        facade::kNoAuthErrType);
    return;
  }

  if (has_setname) {
    cntx->conn()->SetName(string{clientname});
  }

  int proto_version = 2;
  if (is_resp3) {
    proto_version = 3;
    rb->SetRespVersion(RespVersion::kResp3);
  } else {
    // Issuing hello 2 again is valid and should switch back to RESP2
    rb->SetRespVersion(RespVersion::kResp2);
  }

  // Define number of fields in the response - add availability_zone if flag is not empty
  const auto& az = GetFlag(FLAGS_availability_zone);
  const int fields_count = az.empty() ? 7 : 8;

  SinkReplyBuilder::ReplyAggregator agg(rb);
  rb->StartCollection(fields_count, CollectionType::MAP);
  rb->SendBulkString("server");
  rb->SendBulkString("redis");
  rb->SendBulkString("version");
  rb->SendBulkString(kRedisVersion);
  rb->SendBulkString("dragonfly_version");
  rb->SendBulkString(GetVersion());
  rb->SendBulkString("proto");
  rb->SendLong(proto_version);
  rb->SendBulkString("id");
  rb->SendLong(cntx->conn()->GetClientId());
  rb->SendBulkString("mode");
  rb->SendBulkString(GetRedisMode());
  rb->SendBulkString("role");
  rb->SendBulkString(ServerState::IsMaster() ? "master" : "slave");

  // Add availability_zone to the response if flag is explicitly set and not empty
  if (!az.empty()) {
    rb->SendBulkString("availability_zone");
    rb->SendBulkString(az);
  }
}

void ServerFamily::AddReplicaOf(CmdArgParser parser, CommandContext* cmd_cntx) {
  if (!replica_manager_->IsReplica()) {
    return cmd_cntx->SendError(
        "Calling ADDREPLICAOFF allowed only after server is already a replica");
  }

  // Each source's full sync would rebase the AOF at the same time.
  if (GetFlag(FLAGS_aof))
    return cmd_cntx->SendError("ADDREPLICAOF is not supported with --aof");

  auto replicaof_args = ReplicaOfArgs::FromCmdArgs(parser.UnparsedArgs());
  if (!replicaof_args.has_value()) {
    return cmd_cntx->SendError(replicaof_args.error());
  }
  if (replicaof_args->IsReplicaOfNoOne()) {
    return cmd_cntx->SendError("ADDREPLICAOF does not support no one");
  }
  LOG(INFO) << "Add Replica " << *replicaof_args;

  GenericError ec = replica_manager_->AddClusterReplica(replicaof_args->host, replicaof_args->port,
                                                        replicaof_args->slot_range);
  if (ec) {
    return cmd_cntx->SendError(ec.Format());
  }
  cmd_cntx->rb()->SendOk();
}

void ServerFamily::ReplicaOf(CmdArgParser parser, CommandContext* cmd_cntx) {
  ReplicaOfInternal(parser.UnparsedArgs(), cmd_cntx, ReplicaManager::kReturnOnError);
}

void ServerFamily::Replicate(string_view host, string_view port) {
  StringVec replicaof_params{string(host), string(port)};

  CmdArgVec args_vec;
  for (auto& s : replicaof_params) {
    args_vec.emplace_back(MutableSlice{s.data(), s.size()});
  }
  CmdArgList args_list = absl::MakeSpan(args_vec);
  facade::StringSocket sock;
  sock.set_null(true);
  facade::RedisReplyBuilder rb(&sock);
  CommandContext cmd_cntx{&rb, nullptr};
  ReplicaOfInternal(args_list, &cmd_cntx, ReplicaManager::kContinueReplication);
}

void ServerFamily::ForceReplicasToFullSync() {
  dfly_cmd_->CancelReplicas();
  shard_set->RunBriefInParallel([](EngineShard* shard) {
    if (shard->journal())
      journal::ClearBuffer();
  });
}

void ServerFamily::ReplicaOfInternal(facade::ParsedArgs args, CommandContext* cmd_cntx,
                                     ReplicaManager::ActionOnConnectionFail on_error) {
  auto replicaof_args = ReplicaOfArgs::FromCmdArgs(args);
  if (!replicaof_args.has_value()) {
    return cmd_cntx->SendError(replicaof_args.error());
  }

  LOG(INFO) << "Initiate replication with: " << *replicaof_args;
  // This is a "weak" check. For example, if the node is already a replica,
  // it could be the case that one of the flows disconnects. The MainReplicationFiber
  // will then loop and if it can't partial sync it will enter LOADING state because of
  // full sync. Note that the fiber is not aware of the replica manager mutex so even
  // if that mutex is locked below before any state check we can't really enforce
  // that the old replication fiber won't try to full sync and update the state to LOADING.
  // What is more here is that we always call `replica->Stop()`. So even if we end up in the
  // scenario described, the semantics are well defined. First, cancel the old replica and
  // move on with the new one. Cancelation will be slower and ReplicaOf() will
  // induce higher latency -- but that's ok because it's an highly improbable flow with
  // well defined semantics.
  ServerState* ss = ServerState::tlocal();

  // During an AOF restore, whatever the role (an accepted REPLICAOF already made the node a
  // replica), only REPLICAOF <host> may start: its full sync cancels the restore. NO ONE would end
  // LOADING mid-restore, and a slot range would flush the other slots.
  if (!aof_restore_.done.IsCompleted()) {
    if (replicaof_args->IsReplicaOfNoOne() || replicaof_args->slot_range)
      return cmd_cntx->SendError(kLoadingErr);
  } else if (ServerState::IsMaster() && ss->gstate() == GlobalState::LOADING) {
    return cmd_cntx->SendError(kLoadingErr);
  }

  // replicaof no one
  if (replicaof_args->IsReplicaOfNoOne()) {
    replica_manager_->PromoteToMaster();
    return cmd_cntx->rb()->SendOk();
  }

  GenericError ec = replica_manager_->StartReplication(replicaof_args->host, replicaof_args->port,
                                                       replicaof_args->slot_range, on_error);
  if (ec) {
    return cmd_cntx->SendError(ec.Format());
  }

  cmd_cntx->rb()->SendOk();
}

// REPLTAKEOVER <seconds> [SAVE]
// SAVE is used only by tests.
void ServerFamily::ReplTakeOver(facade::CmdArgParser parser, CommandContext* cmd_cntx) {
  VLOG(1) << "ReplTakeOver start";

  int timeout_sec = parser.Next<int>();
  bool save_flag = static_cast<bool>(parser.Check("SAVE"));

  auto* builder = cmd_cntx->rb();
  if (parser.HasNext())
    return cmd_cntx->SendError(absl::StrCat("Unsupported option:", string_view(parser.Next())));

  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  // We allow zero timeouts for tests.
  if (timeout_sec < 0) {
    return cmd_cntx->SendError("timeout is negative");
  }

  GenericError ec = replica_manager_->TakeOver(timeout_sec, save_flag);
  if (ec) {
    return cmd_cntx->SendError(ec.Format());
  }
  return builder->SendOk();
}

void ServerFamily::ReplConf(CmdArgParser parser, CommandContext* cmd_cntx) {
  facade::ParsedArgs args = parser.UnparsedArgs();
  auto* builder = cmd_cntx->rb();

  // Replicating a replica (cascaded replication) is only supported behind the experimental flag.
  if (!absl::GetFlag(FLAGS_experimental_cascaded_partial_sync)) {
    if (replica_manager_->IsReplica()) {
      return cmd_cntx->SendError("Replicating a replica is unsupported");
    }
  }

  auto err_cb = [&]() mutable {
    LOG(ERROR) << "Error in receiving command, num args: " << args.size();
    cmd_cntx->SendError(kSyntaxErr);
  };

  if (args.size() % 2 == 1)
    return err_cb();

  ConnectionContext* cntx = cmd_cntx->server_conn_cntx();
  for (unsigned i = 0; i < args.size(); i += 2) {
    DCHECK_LT(i + 1, args.size());

    string cmd = absl::AsciiStrToUpper(args[i]);
    std::string_view arg = args[i + 1];
    if (cmd == "CAPA") {
      if (arg == "dragonfly" && args.size() == 2 && i == 0) {
        auto [sid, flow_count] = dfly_cmd_->CreateSyncSession(&cntx->conn_state);
        cntx->conn()->SetName(absl::StrCat("repl_ctrl_", sid));

        string sync_id = absl::StrCat("SYNC", sid);
        cntx->conn_state.replication_info.repl_session_id = sid;

        cntx->replica_conn = true;

        // The response for 'capa dragonfly' is <master_repl_id> <syncid> <num_shards> <version>
        // <lineage_id> <announced_ip> <announced_port>. It may only grow at the end, and the ip
        // is a bulk string because it is operator-supplied.
        std::string lineage_id = replica_manager_->GetLineageId();
        auto announced = cluster::ClusterFamily::AnnouncedNodeInfo(cntx->conn());

        auto* rb = static_cast<RedisReplyBuilder*>(builder);
        rb->StartArray(7);
        rb->SendSimpleString(replica_manager_->master_replid());
        rb->SendSimpleString(sync_id);
        rb->SendLong(flow_count);
        rb->SendLong(unsigned(DflyVersion::CURRENT_VER));
        rb->SendSimpleString(lineage_id);
        rb->SendBulkString(announced.ip);
        rb->SendLong(announced.port);
        return;
      }
    } else if (cmd == "LISTENING-PORT") {
      uint32_t replica_listening_port;
      if (!absl::SimpleAtoi(arg, &replica_listening_port)) {
        return cmd_cntx->SendError(kInvalidIntErr);
      }
      cntx->conn_state.replication_info.repl_listening_port = replica_listening_port;
      // We set a default value of ip_address here, because LISTENING-PORT is a mandatory field
      // but IP-ADDRESS is optional
      if (cntx->conn_state.replication_info.repl_ip_address.empty()) {
        cntx->conn_state.replication_info.repl_ip_address = cntx->conn()->RemoteEndpointAddress();
      }
    } else if (cmd == "IP-ADDRESS") {
      cntx->conn_state.replication_info.repl_ip_address = arg;
    } else if (cmd == "CLIENT-ID" && args.size() == 2) {
      auto info = dfly_cmd_->GetReplicaInfoFromConnection(&cntx->conn_state);
      DCHECK(info != nullptr);
      if (info) {
        info->SetId(arg);
      }
    } else if (cmd == "CLIENT-VERSION" && args.size() == 2) {
      unsigned version;
      if (!absl::SimpleAtoi(arg, &version)) {
        return cmd_cntx->SendError(kInvalidIntErr);
      }
      dfly_cmd_->SetDflyClientVersion(&cntx->conn_state, DflyVersion(version));
    } else if (cmd == "ACK" && args.size() == 2) {
      // Don't send error/Ok back through the socket, because we don't want to interleave with
      // the journal writes that we write into the same socket.

      if (!cntx->master_repl_flow) {
        LOG(ERROR) << "No replication flow assigned";
        return;
      }

      uint64_t ack;
      if (!absl::SimpleAtoi(arg, &ack)) {
        LOG(ERROR) << "Bad int in REPLCONF ACK command! arg=" << arg;
        return;
      }
      VLOG(2) << "Received client ACK=" << ack;
      cntx->master_repl_flow->last_acked_lsn = ack;
      return;
    } else {
      VLOG(1) << "Error " << cmd << " " << arg << " " << args.size();
      return err_cb();
    }
  }

  return builder->SendOk();
}

// WAIT <num_replicas> <timeout_ms>
void ServerFamily::Wait(facade::CmdArgParser parser, CommandContext* cmd_cntx) {
  const auto start = chrono::steady_clock::now();
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  if (!ServerState::IsMaster()) {
    return cmd_cntx->SendError("WAIT cannot be used with replica instances.");
  }

  using NonNegInt = facade::FInt<int64_t{0}, std::numeric_limits<int64_t>::max()>;
  auto [num_replicas_arg, timeout_arg] = parser.Next<NonNegInt, NonNegInt>();
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  const int64_t num_replicas = num_replicas_arg;
  const int64_t timeout_ms = timeout_arg;

  // WAIT does not use Transaction's cancellation machinery; bound even an infinite timeout.
  constexpr auto kMaxWaitDuration = chrono::minutes(10);
  const auto timeout = timeout_ms == 0 ? kMaxWaitDuration : chrono::milliseconds(timeout_ms);

  // Clamp before converting milliseconds to the clock's finer-grained duration.
  const auto max_timeout =
      chrono::duration_cast<chrono::milliseconds>(chrono::steady_clock::time_point::max() - start);
  const auto deadline = start + min(timeout, max_timeout);

  auto replicas = dfly_cmd_->GetReplicaInfoSnapshot();
  if (replicas.empty())
    return rb->SendLong(0);

  uint32_t shard_count = shard_set->size();
  std::vector<LSN> target_lsns(shard_count, 0);
  std::atomic<bool> role_changed{false};

  auto* tx = cmd_cntx->tx();
  bool can_block = !tx || !tx->IsMulti();

  // Global shard LSNs cover at least this connection's writes without per-write bookkeeping.
  // Role changes update threads independently, so check the role on each shard before access.
  shard_set->RunBriefInParallel([&](EngineShard* shard) {
    if (!ServerState::IsMaster()) {
      role_changed.store(true, std::memory_order_relaxed);
      return;
    }
    if (!shard->journal())
      return;

    LSN last_sent_lsn = journal::GetLsn();
    // Record the currently issued LSN for this shard.
    target_lsns[shard->shard_id()] = last_sent_lsn;

    // Check if all replicas are already caught up to the last sent LSN for this shard.
    ShardId sid = shard->shard_id();
    bool acked = rng::all_of(replicas, [sid, last_sent_lsn](const auto& replica) {
      return replica->GetFlow(sid).last_acked_lsn >= last_sent_lsn;
    });

    // MULTI never blocks, so there is no point in expediting ACKs.
    if (!acked && can_block) {
      // PING accelerates ACKs. Try to expedite the acknowledgment from replicas.
      // If the queue is full, then we rely on periodic replica ACKs to eventually catch up.
      shard->GetSecondaryQueue()->TryAdd([] {
        if (ServerState::IsMaster() && EngineShard::tlocal()->journal())
          journal::RecordEntry(0, journal::Op::PING, 0, nullopt, {});
      });
    }
  });

  while (true) {
    auto [count, running] = CountAckedReplicas(replicas, target_lsns, &role_changed);

    // A role change invalidates the captured journal epoch, even if this thread is still master.
    if (role_changed.load(std::memory_order_relaxed)) {
      return cmd_cntx->SendError("WAIT cannot be used with replica instances.");
    }

    // MULTI never blocks. Once all running replicas in our fixed snapshot ACK, no more can join.
    auto now = chrono::steady_clock::now();
    if (!can_block || count >= num_replicas || count == running || now >= deadline)
      return rb->SendLong(count);

    // Do not hold up takeover/shutdown, including demotion through a partial sync.
    if (!ServerState::IsMaster() || ServerState::tlocal()->gstate() != GlobalState::ACTIVE)
      return rb->SendLong(count);

    ThisFiber::SleepUntil(min(deadline, now + 100ms));
  }
}

void ServerFamily::Role(facade::CmdArgParser /*parser*/, CommandContext* cmd_cntx) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  // is_master alone is insufficient here: the summary is taken under the replica manager lock.
  auto replica_info = replica_manager_->GetSummary();
  if (!replica_info) {
    rb->StartArray(2);
    rb->SendBulkString("master");
    auto vec = dfly_cmd_->GetReplicasRoleInfo();
    rb->StartArray(vec.size());
    for (auto& data : vec) {
      rb->StartArray(3);
      rb->SendBulkString(data.address);
      rb->SendBulkString(absl::StrCat(data.listening_port));
      rb->SendBulkString(data.state);
    }

  } else {
    rb->StartArray(4 + replica_info->cl_repl_summary.size() * 3);
    rb->SendBulkString(GetFlag(FLAGS_info_replication_valkey_compatible) ? "slave" : "replica");

    auto send_replica_info = [rb](const Replica::Summary& rinfo) {
      rb->SendBulkString(rinfo.host);
      rb->SendBulkString(absl::StrCat(rinfo.port));
      if (rinfo.full_sync_done) {
        rb->SendBulkString(GetFlag(FLAGS_info_replication_valkey_compatible) ? "online"
                                                                             : "stable_sync");
      } else if (rinfo.full_sync_in_progress) {
        rb->SendBulkString("full_sync");
      } else if (rinfo.master_link_established) {
        rb->SendBulkString("preparation");
      } else {
        rb->SendBulkString("connecting");
      }
    };
    send_replica_info(replica_info->summary);
    for (const auto& summary : replica_info->cl_repl_summary) {
      send_replica_info(summary);
    }
  }
}

void ServerFamily::Script(facade::CmdArgParser parser, CommandContext* cmd_cntx) {
  script_mgr_->Run(parser, cmd_cntx->tx(), cmd_cntx->rb(), cmd_cntx->server_conn_cntx());
}

void ServerFamily::LastSave(facade::CmdArgParser parser, CommandContext* cmd_cntx) {
  auto info = thread_safe_save_info_.Get();
  cmd_cntx->rb()->SendLong(info.save_time);
}

void ServerFamily::Latency(facade::CmdArgParser parser, CommandContext* cmd_cntx) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  string sub_cmd = absl::AsciiStrToUpper(parser.Next<string_view>());

  if (sub_cmd == "LATEST" || sub_cmd == "HISTOGRAM") {
    return rb->SendEmptyArray();
  }

  return cmd_cntx->SendError(UnknownSubCmd(sub_cmd, "LATENCY"), kSyntaxErrType);
}

void ServerFamily::ShutdownCmd(facade::CmdArgParser parser, CommandContext* cmd_cntx) {
  // Supported options (case-insensitive):
  // SAVE | NOSAVE, NOW, FORCE, ABORT, SAFE (Valkey-specific, the same as SAVE in Dragonfly)
  struct ShutdownOpts {
    bool save = false;
    bool no_save = false;
    bool now = false;
    bool force = false;
    bool abort = false;
  } opts;

  static constexpr auto kGrammar =
      Compile(Options(Exist("SAVE", &ShutdownOpts::save), Exist("SAFE", &ShutdownOpts::save),
                      Exist("NOSAVE", &ShutdownOpts::no_save), Exist("NOW", &ShutdownOpts::now),
                      Exist("FORCE", &ShutdownOpts::force), Exist("ABORT", &ShutdownOpts::abort)));
  kGrammar.Apply(&parser, &opts);

  if (!parser.Finalize())
    return cmd_cntx->SendError(parser.TakeError().MakeReply());

  // SAVE/SAFE (synonyms) and NOSAVE are mutually exclusive.
  if (opts.save && opts.no_save) {
    return cmd_cntx->SendError(kSyntaxErr);
  }

  if (opts.abort) {
    // We currently do not support aborting an in-progress shutdown sequence.
    return cmd_cntx->SendError("SHUTDOWN ABORT is not supported");
  }

  // Configure save behavior on shutdown according to options.
  if (opts.force) {
    // FORCE implies no snapshot on shutdown regardless of SAVE/SAFE
    save_on_shutdown_ = false;
  } else if (opts.no_save) {
    save_on_shutdown_ = false;
  } else if (opts.save) {
    save_on_shutdown_ = true;
  }

  // Wire NOW/FORCE to a single fast-shutdown flag for listeners.
  facade::g_shutdown_fast.store(opts.now || opts.force, std::memory_order_seq_cst);

  CHECK_NOTNULL(acceptor_)->Stop();
  cmd_cntx->rb()->SendOk();

  // Reset flag for any subsequent restarts (mainly for tests).
  facade::g_shutdown_fast.store(false, std::memory_order_seq_cst);
}

void ServerFamily::Dfly(facade::CmdArgParser parser, CommandContext* cmd_cntx) {
  dfly_cmd_->Run(parser, cmd_cntx);
}

void ServerFamily::SlowLog(CmdArgParser parser, CommandContext* cmd_cntx) {
  facade::ParsedArgs args = parser.UnparsedArgs();
  string sub_cmd = absl::AsciiStrToUpper(args[0]);
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  if (sub_cmd == "HELP") {
    string_view help[] = {
        "SLOWLOG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "GET [<count>]",
        "    Return top <count> entries from the slowlog (default: 10, -1 mean all).",
        "    Entries are made of:",
        "    id, timestamp, time in microseconds, arguments array, client IP and port,",
        "    client name",
        "LEN",
        "    Return the length of the slowlog.",
        "RESET",
        "    Reset the slowlog.",
        "HELP",
        "    Prints this help.",
    };

    rb->SendSimpleStrArr(help);
    return;
  }

  if (sub_cmd == "LEN") {
    vector<int> lengths(service_.proactor_pool().size());
    service_.proactor_pool().AwaitFiberOnAll([&lengths](auto index, auto* context) {
      lengths[index] = ServerState::tlocal()->GetSlowLog().Length();
    });
    int sum = std::accumulate(lengths.begin(), lengths.end(), 0);
    return rb->SendLong(sum);
  }

  if (sub_cmd == "RESET") {
    service_.proactor_pool().AwaitFiberOnAll(
        [](auto index, auto* context) { ServerState::tlocal()->GetSlowLog().Reset(); });
    return rb->SendOk();
  }

  if (sub_cmd == "GET") {
    return SlowLogGet(args, sub_cmd, &service_.proactor_pool(), cmd_cntx);
  }
  cmd_cntx->SendError(UnknownSubCmd(sub_cmd, "SLOWLOG"), kSyntaxErrType);
}

void ServerFamily::Module(facade::CmdArgParser parser, CommandContext* cmd_cntx) {
  string sub_cmd = absl::AsciiStrToUpper(parser.Next<string_view>());
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  if (sub_cmd != "LIST")
    return cmd_cntx->SendError(kSyntaxErr);

  rb->StartArray(2);

  // Json
  rb->StartCollection(2, CollectionType::MAP);
  rb->SendSimpleString("name");
  rb->SendSimpleString("ReJSON");
  rb->SendSimpleString("ver");
  rb->SendLong(20'808);

  // Search
  rb->StartCollection(2, CollectionType::MAP);
  rb->SendSimpleString("name");
  rb->SendSimpleString("search");
  rb->SendSimpleString("ver");
  rb->SendLong(21'015);  // we target v2
}

void ServerFamily::ClientPauseCmd(facade::CmdArgParser parser, CommandContext* cmd_cntx) {
  // Its end turns expiry back on, which an AOF replay must keep off.
  if (GetFlag(FLAGS_aof) && ServerState::tlocal()->gstate() == GlobalState::LOADING)
    return cmd_cntx->SendError(kLoadingErr);

  auto listeners = GetNonPriviligedListeners();

  auto timeout = parser.Next<uint64_t>();
  ClientPause pause_state = ClientPause::ALL;
  if (parser.HasNext()) {
    pause_state = parser.MapNext("WRITE", ClientPause::WRITE, "ALL", ClientPause::ALL);
  }
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  const auto timeout_ms = timeout * 1ms;
  auto is_pause_in_progress = [this, end_time = chrono::steady_clock::now() + timeout_ms] {
    return ServerState::tlocal()->gstate() != GlobalState::SHUTTING_DOWN &&
           chrono::steady_clock::now() < end_time && is_c_pause_in_progress_.load();
  };

  auto cleanup = [this] {
    active_pauses_.fetch_sub(1);
    client_pause_ec_.notify();
  };

  ConnectionContext* cntx = cmd_cntx->server_conn_cntx();
  if (auto pause_fb_opt = Pause(listeners, cntx->ns, cntx->conn(), pause_state,
                                std::move(is_pause_in_progress), cleanup);
      pause_fb_opt) {
    is_c_pause_in_progress_.store(true);
    active_pauses_.fetch_add(1);
    pause_fb_opt->Detach();
    return cmd_cntx->rb()->SendOk();
  }
  cmd_cntx->SendError("Failed to pause all running clients");
}

uint64_t GetDelayMs(uint64_t cycles_ts) {
  if (cycles_ts == UINT64_MAX)  // sentinel: no pending sends on any thread
    return 0;
  return base::CycleClock::ToUsec(base::CycleClock::Now() - cycles_ts) / 1'000;
}

bool ReadProcStats(io::StatusData* sdata) {
#ifdef __linux__
  io::Result<io::StatusData> sdata_res = io::ReadStatusInfo();
  if (!sdata_res) {
    LOG_FIRST_N(ERROR, 10) << "Error fetching /proc/self/status stats. error "
                           << sdata_res.error().message();
    return false;
  }

  size_t total_rss = FetchRssMemory(*sdata_res);
  rss_mem_current.store(total_rss, memory_order_relaxed);
  if (total_rss > glob_memory_peaks.rss.load(memory_order_relaxed))
    glob_memory_peaks.rss.store(total_rss, memory_order_relaxed);

  *sdata = *sdata_res;
  return true;
#else
  return false;
#endif
}

#define HFUNC(x) SetHandler(HandlerFunc(this, &ServerFamily::x))

namespace acl {
constexpr uint32_t kAuth = FAST | CONNECTION;
constexpr uint32_t kBGSave = ADMIN | SLOW | DANGEROUS;
constexpr uint32_t kClient = SLOW | CONNECTION;
constexpr uint32_t kClientAdmin = ADMIN | SLOW | DANGEROUS | CONNECTION;
constexpr uint32_t kConfig = ADMIN | SLOW | DANGEROUS;
constexpr uint32_t kDbSize = KEYSPACE | READ | FAST;
constexpr uint32_t kDebug = ADMIN | SLOW | DANGEROUS;
constexpr uint32_t kFlushDB = KEYSPACE | WRITE | SLOW | DANGEROUS;
constexpr uint32_t kFlushAll = KEYSPACE | WRITE | SLOW | DANGEROUS;
constexpr uint32_t kInfo = SLOW | DANGEROUS;
constexpr uint32_t kHello = FAST | CONNECTION;
constexpr uint32_t kLastSave = ADMIN | FAST | DANGEROUS;
constexpr uint32_t kLatency = ADMIN | SLOW | DANGEROUS;
constexpr uint32_t kMemory = READ | SLOW;
constexpr uint32_t kMemoryAdmin = ADMIN | SLOW | DANGEROUS;
constexpr uint32_t kShrink = WRITE | FAST;
constexpr uint32_t kSave = ADMIN | SLOW | DANGEROUS;
constexpr uint32_t kShutDown = ADMIN | SLOW | DANGEROUS;
constexpr uint32_t kSlaveOf = ADMIN | SLOW | DANGEROUS;
constexpr uint32_t kReplicaOf = ADMIN | SLOW | DANGEROUS;
constexpr uint32_t kReplTakeOver = DANGEROUS;
constexpr uint32_t kReplConf = ADMIN | SLOW | DANGEROUS;
constexpr uint32_t kRole = ADMIN | FAST | DANGEROUS;
constexpr uint32_t kWait = SLOW | CONNECTION | BLOCKING;
constexpr uint32_t kSlowLog = ADMIN | SLOW | DANGEROUS;
constexpr uint32_t kScript = SLOW | SCRIPTING;
constexpr uint32_t kModule = ADMIN | SLOW | DANGEROUS;
// TODO(check this)
constexpr uint32_t kDfly = ADMIN;
}  // namespace acl

void ServerFamily::Register(CommandRegistry* registry) {
  constexpr auto kReplicaOpts = CO::LOADING | CO::ADMIN | CO::GLOBAL_TRANS;
  constexpr auto kMemOpts = CO::LOADING | CO::READONLY;
  registry->StartFamily();
  *registry
      << CI{"AUTH", CO::NOSCRIPT | CO::FAST | CO::LOADING, -2, 0, 0, acl::kAuth}.HFUNC(Auth)
      << CI{"BGSAVE", CO::ADMIN | CO::GLOBAL_TRANS, -1, 0, 0, acl::kBGSave}.HFUNC(BgSave)
      << CI{"CLIENT", CO::NOSCRIPT | CO::LOADING, -2, 0, 0, acl::kClient}.HFUNC(Client)
      << CI{"CLIENT KILL", CO::HIDDEN, -1, 0, 0, acl::kClientAdmin}
      << CI{"CLIENT LIST", CO::HIDDEN, -1, 0, 0, acl::kClientAdmin}
      << CI{"CLIENT MIGRATE", CO::HIDDEN, -1, 0, 0, acl::kClientAdmin}
      << CI{"CLIENT PAUSE", CO::HIDDEN, -1, 0, 0, acl::kClientAdmin}
      << CI{"CLIENT UNPAUSE", CO::HIDDEN, -1, 0, 0, acl::kClientAdmin}
      << CI{"CONFIG", CO::ADMIN | CO::LOADING | CO::DANGEROUS, -2, 0, 0, acl::kConfig}.HFUNC(Config)
      << CI{"DBSIZE", CO::READONLY | CO::FAST | CO::LOADING, 1, 0, 0, acl::kDbSize}.HFUNC(DbSize)
      << CI{"DEBUG", CO::ADMIN | CO::LOADING, -2, 0, 0, acl::kDebug}.HFUNC(Debug)
      << CI{"FLUSHDB", CO::JOURNALED | CO::GLOBAL_TRANS | CO::DANGEROUS, -1, 0, 0, acl::kFlushDB}
             .HFUNC(FlushDb)
      << CI{"FLUSHALL", CO::JOURNALED | CO::GLOBAL_TRANS | CO::DANGEROUS, -1, 0, 0, acl::kFlushAll}
             .HFUNC(FlushDb)
      << CI{"INFO", CO::LOADING, -1, 0, 0, acl::kInfo}.HFUNC(Info)
      << CI{"HELLO", CO::NOSCRIPT | CO::LOADING | CO::FAST, -1, 0, 0, acl::kHello}.HFUNC(Hello)
      << CI{"LASTSAVE", CO::LOADING | CO::FAST, 1, 0, 0, acl::kLastSave}.HFUNC(LastSave)
      << CI{"LATENCY", CO::NOSCRIPT | CO::LOADING, -2, 0, 0, acl::kLatency}.HFUNC(Latency)
      << CI{"MEMORY", kMemOpts, -2, 0, 0, acl::kMemory}.HFUNC(Memory)
      << CI{"MEMORY ARENA", CO::HIDDEN, -1, 0, 0, acl::kMemoryAdmin}
      << CI{"MEMORY DECOMMIT", CO::HIDDEN, -1, 0, 0, acl::kMemoryAdmin}
      << CI{"MEMORY DEFRAGMENT", CO::HIDDEN, -1, 0, 0, acl::kMemoryAdmin}
      << CI{"MEMORY DEFRAGMENT-SEGMENTS", CO::HIDDEN, -1, 0, 0, acl::kMemoryAdmin}
      << CI{"MEMORY TRACK", CO::HIDDEN, -1, 0, 0, acl::kMemoryAdmin}
      << CI{"SHRINK", CO::JOURNALED | CO::FAST, 2, 1, 1, acl::kShrink}.HFUNC(Shrink)
      << CI{"SAVE", CO::ADMIN | CO::GLOBAL_TRANS, -1, 0, 0, acl::kSave}.HFUNC(Save)
      << CI{"SHUTDOWN",    CO::ADMIN | CO::NOSCRIPT | CO::LOADING | CO::DANGEROUS, -1, 0, 0,
            acl::kShutDown}
             .HFUNC(ShutdownCmd)
      << CI{"SLAVEOF", kReplicaOpts, 3, 0, 0, acl::kSlaveOf}.HFUNC(ReplicaOf)
      << CI{"REPLICAOF", kReplicaOpts, -3, 0, 0, acl::kReplicaOf}.HFUNC(ReplicaOf)
      << CI{"ADDREPLICAOF", kReplicaOpts, 5, 0, 0, acl::kReplicaOf}.HFUNC(AddReplicaOf)
      << CI{"REPLTAKEOVER", CO::ADMIN | CO::GLOBAL_TRANS, -2, 0, 0, acl::kReplTakeOver}.HFUNC(
             ReplTakeOver)
      << CI{"REPLCONF", CO::ADMIN | CO::LOADING, -1, 0, 0, acl::kReplConf}.HFUNC(ReplConf)
      << CI{"WAIT", CO::NOSCRIPT | CO::BLOCKING, 3, 0, 0, acl::kWait}.HFUNC(Wait)
      << CI{"ROLE", CO::LOADING | CO::FAST | CO::NOSCRIPT, 1, 0, 0, acl::kRole}.HFUNC(Role)
      << CI{"SLOWLOG", CO::ADMIN | CO::LOADING, -2, 0, 0, acl::kSlowLog}.HFUNC(SlowLog)
      << CI{"SCRIPT", CO::NOSCRIPT | CO::NO_KEY_TRANSACTIONAL, -2, 0, 0, acl::kScript}.HFUNC(Script)
      << CI{"DFLY", CO::ADMIN | CO::GLOBAL_TRANS | CO::HIDDEN, -2, 0, 0, acl::kDfly}.HFUNC(Dfly)
      << CI{"MODULE", CO::ADMIN, 2, 0, 0, acl::kModule}.HFUNC(Module);
}

}  // namespace dfly
