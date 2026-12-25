// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/script_mgr.h"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>

#include <algorithm>
#include <string>

#include "base/flags.h"
#include "base/logging.h"
#include "core/interpreter.h"
#include "facade/error.h"
#include "facade/reply_builder.h"
#include "server/conn_context.h"
#include "server/engine_shard_set.h"
#include "server/server_state.h"
#include "server/transaction.h"

ABSL_FLAG(std::string, default_lua_flags, "",
          "Configure default flags for running Lua scripts: \n - Use 'allow-undeclared-keys' to "
          "allow accessing undeclared keys, \n - Use 'disable-atomicity' to allow "
          "running scripts non-atomically, \n - Use 'legacy-float' to return floats as integers.\n"
          "Specify multiple values separated by space, for example 'allow-undeclared-keys "
          "disable-atomicity' runs scripts non-atomically and allows accessing undeclared keys");

ABSL_FLAG(
    bool, lua_auto_async, false,
    "If enabled, call/pcall with discarded values are automatically replaced with acall/apcall.");

ABSL_FLAG(bool, lua_allow_undeclared_auto_correct, false,
          "If enabled, when a script that is not allowed to run with undeclared keys is trying to "
          "access undeclared keys, automaticaly set the script flag to be able to run with "
          "undeclared key.");

ABSL_FLAG(
    std::vector<std::string>, lua_undeclared_keys_shas, {},
    "Comma-separated list of Lua script SHAs which are allowed to access undeclared keys. SHAs are "
    "only looked at when loading the script, and new values do not affect already-loaded script.");

ABSL_FLAG(std::vector<std::string>, lua_float_as_int_shas, {},
          "Comma-separated list of Lua script SHAs which should return floats as integers. "
          "SHAs are only looked at when loading the script.");

namespace dfly {
using namespace std;
using namespace facade;
using namespace util;

ScriptMgr::ScriptMgr() {
  // Build default script flags
  string flags = absl::GetFlag(FLAGS_default_lua_flags);

  static_assert(ScriptParams{}.atomic && !ScriptParams{}.undeclared_keys &&
                !ScriptParams{}.float_as_int);

  auto err = ScriptParams::ApplyFlags(flags, &default_params_);
  CHECK(!err) << err.Format();
}

ScriptMgr::ScriptKey::ScriptKey(string_view sha) : array{} {
  DCHECK_EQ(sha.size(), size());
  memcpy(data(), sha.data(), size());
}

void ScriptMgr::Run(CmdArgParser parser, Transaction* tx, SinkReplyBuilder* builder,
                    ConnectionContext* cntx) {
  string subcmd = absl::AsciiStrToUpper(parser.Next<string_view>());

  if (subcmd == "HELP") {
    string_view kHelp[] = {
        "SCRIPT <subcommand> [<arg> [value] [opt] ...]",
        "Subcommands are:",
        "EXISTS <sha1> [<sha1> ...]",
        "   Return information about the existence of the scripts in the script cache.",
        "FLUSH",
        "   Flush the Lua scripts cache. Very dangerous on replicas.",
        "LOAD <script>",
        "   Load a script into the scripts cache without executing it.",
        "FLAGS <sha> [flags ...]",
        "   Set specific flags for script. Can be called before the sript is loaded.",
        "   The following flags are possible: ",
        "      - Use 'allow-undeclared-keys' to allow accessing undeclared keys",
        "      - Use 'disable-atomicity' to allow running scripts non-atomically",
        "      - Use 'legacy-float' to return floats as integers",
        "LIST",
        "   Lists loaded scripts.",
        "LATENCY",
        "   Prints latency histograms in usec for every called function.",
        "GC",
        "   Invokes garbage collection on all unused interpreter instances.",
        "HELP",
        "   Prints this help."};
    auto rb = static_cast<RedisReplyBuilder*>(builder);
    return rb->SendSimpleStrArr(kHelp);
  }

  if (subcmd == "EXISTS" && parser.HasNext())
    return ExistsCmd(parser, tx, builder);

  if (subcmd == "FLUSH")
    return FlushCmd(tx, builder);

  if (subcmd == "LIST")
    return ListCmd(tx, builder);

  if (subcmd == "LATENCY")
    return LatencyCmd(tx, builder);

  if (subcmd == "LOAD" && parser.HasAtLeast(1) && !parser.HasAtLeast(2))
    return LoadCmd(parser, tx, builder, cntx);

  if (subcmd == "FLAGS" && parser.HasAtLeast(2))
    return ConfigCmd(parser, tx, builder);

  if (subcmd == "GC")
    return GCCmd(tx, builder);

  string err = absl::StrCat("Unknown subcommand or wrong number of arguments for '", subcmd,
                            "'. Try SCRIPT HELP.");
  builder->SendError(err, kSyntaxErrType);
}

void ScriptMgr::ExistsCmd(CmdArgParser parser, Transaction* tx, SinkReplyBuilder* builder) const {
  CmdArgParser::Range shas = parser.RemainingRange();
  vector<uint8_t> res;
  res.reserve(shas.size());
  for (string_view sha : shas) {
    res.push_back(Find(sha) ? 1 : 0);
  }

  auto rb = static_cast<RedisReplyBuilder*>(builder);
  rb->StartArray(res.size());
  for (uint8_t v : res) {
    rb->SendLong(v);
  }
}

void ScriptMgr::FlushCmd(Transaction* tx, SinkReplyBuilder* builder) {
  FlushAllScript();

  return builder->SendOk();
}

void ScriptMgr::LoadCmd(CmdArgParser parser, Transaction* tx, SinkReplyBuilder* builder,
                        ConnectionContext* cntx) {
  string_view body = parser.Next<string_view>();
  auto rb = static_cast<RedisReplyBuilder*>(builder);
  if (body.empty()) {
    auto sha_buf = Interpreter::FuncSha1(body);
    string_view sha{sha_buf.data(), sha_buf.size()};
    return rb->SendBulkString(sha);
  }

  // Release BorrowedInterpreter object right after the insertion. We want to avoid holding it
  // during the hop below, which may block for a significant time - and potentially exhaust the
  // interpreter pool.
  auto res = [&] {
    BorrowedInterpreter interpreter{tx, &cntx->conn_state};
    return Insert(body, interpreter);
  }();
  if (!res)
    return builder->SendError(res.error().Format());

  // Schedule an empty callback to journal the command via the transaction framework.
  // A concurrent SCRIPT FLUSH can remove the script while this hop is suspended. LOAD still
  // returns its SHA, so EVALSHA may report NOSCRIPT and require the client to reload the script.
  tx->ScheduleSingleHop([](auto* t, auto* shard) { return OpStatus::OK; });

  return rb->SendBulkString(res.value());
}

void ScriptMgr::ConfigCmd(CmdArgParser parser, Transaction* tx, SinkReplyBuilder* builder) {
  string_view sha = parser.Next<string_view>();
  if (sha.size() != ScriptKey{}.size()) {
    return builder->SendError(kSyntaxErr);
  }

  {
    // Release mu_ before waiting on shard locks. An already scheduled EXEC can need the registry
    // to load a script; holding mu_ across this hop would make the two commands wait on each other.
    lock_guard lk{mu_};
    ScriptKey key{sha};
    auto it = db_.find(key);

    // Apply the flags to a copy, so an invalid flag leaves the script unchanged.
    ScriptParams params = it == db_.end() ? ScriptParams{} : ScriptParams{it->second};
    while (parser.HasNext()) {
      if (auto err = ScriptParams::ApplyFlags(parser.Next<string_view>(), &params); err)
        return builder->SendError("Invalid config format: " + err.Format());
    }

    if (it == db_.end())
      it = db_.emplace(key, InternalScriptData{}).first;
    static_cast<ScriptParams&>(it->second) = params;

    // The per-thread params cache doubles as the EVALSHA existence check, so publish only scripts
    // that are actually loaded. Flags of a not yet loaded script stay in db_ until Insert() runs.
    if (it->second.body) {
      UpdateScriptCaches(key, it->second);
    }
  }

  tx->ScheduleSingleHop([](auto* t, auto* shard) { return OpStatus::OK; });

  return builder->SendOk();
}

void ScriptMgr::ListCmd(Transaction* tx, SinkReplyBuilder* builder) const {
  vector<pair<string, ScriptData>> scripts = GetAll();
  auto rb = static_cast<RedisReplyBuilder*>(builder);
  rb->StartArray(scripts.size());
  for (const auto& [sha, data] : scripts) {
    rb->StartArray(2);
    rb->SendBulkString(sha);
    rb->SendBulkString(data.body);
  }
}

void ScriptMgr::LatencyCmd(Transaction* tx, SinkReplyBuilder* builder) const {
  absl::flat_hash_map<std::string, base::Histogram> result;
  fb2::Mutex mu;

  shard_set->pool()->AwaitFiberOnAll([&](auto* pb) {
    auto* ss = ServerState::tlocal();
    mu.lock();
    for (const auto& [fst, snd] : ss->call_latency_histos()) {
      result[fst].Merge(snd);
    }
    mu.unlock();
  });

  auto rb = static_cast<RedisReplyBuilder*>(builder);
  rb->StartArray(result.size());
  for (const auto& k_v : result) {
    rb->StartArray(2);
    rb->SendBulkString(k_v.first);
    rb->SendVerbatimString(k_v.second.ToString());
  }
}

void ScriptMgr::GCCmd(Transaction* tx, SinkReplyBuilder* builder) const {
  auto cb = [](Interpreter* ir) {
    ir->RunGC();
    ThisFiber::Yield();
  };
  shard_set->pool()->AwaitFiberOnAll(
      [cb](auto* pb) { ServerState::tlocal()->AlterInterpreters(cb); });
  return builder->SendOk();
}

// Check if script starts with lua flags instructions (--df flags=...).
io::Result<optional<ScriptMgr::ScriptParams>, GenericError> DeduceParams(string_view body) {
  while (!body.empty() && absl::ascii_isspace(body.front()))
    body.remove_prefix(1);

  constexpr string_view kPrefix = "--!df flags=";
  if (!absl::ConsumePrefix(&body, kPrefix))
    return nullopt;

  size_t flags_len = 0;
  while (flags_len < body.size() && !absl::ascii_isspace(body[flags_len]))
    ++flags_len;

  if (flags_len == body.size())
    return nullopt;

  ScriptMgr::ScriptParams params;
  if (auto err = ScriptMgr::ScriptParams::ApplyFlags(body.substr(0, flags_len), &params); err)
    return nonstd::make_unexpected(err);

  return params;
}

namespace {

unique_ptr<char[]> CharBufFromSV(string_view sv) {
  auto ptr = make_unique<char[]>(sv.size() + 1);
  memcpy(ptr.get(), sv.data(), sv.size());
  ptr[sv.size()] = '\0';
  return ptr;
}

}  // namespace

nonstd::expected<string, GenericError> ScriptMgr::Insert(string_view body,
                                                         Interpreter* interpreter) {
  auto sha_buf = Interpreter::FuncSha1(body);
  string_view sha{sha_buf.data(), sha_buf.size()};

  // An interpreter borrowed across SCRIPT FLUSH keeps its functions, so Exists() alone is not
  // proof that the script is still registered.
  if (interpreter->Exists(sha) && ServerState::tlocal()->GetScriptParams(ScriptKey{sha})) {
    return string{sha};
  }

  auto params_opt = DeduceParams(body);
  if (!params_opt)
    return params_opt.get_unexpected();
  auto params = params_opt->value_or(default_params_);

  if (!params.atomic) {
    // override atomicity for a specific buggy script.
    constexpr string_view sha_4522 =
        "f8133be7f04abd9dfefa83c3b29a9d837cfbda86"sv;  // Sidekiq, see #4522
    if (sha == sha_4522) {
      params.atomic = true;
    }
  }

  const char* kUndeclaredShas[] = {
      "351130589c64523cb98978dc32c64173a31244f3",  // Sidekiq, see #2442
      "6ae15ef4678593dc61f991c9953722d67d822776",  // Sidekiq, see #2442
      "34b1048274c8e50a0cc587a3ed9c383a82bb78c5",  // Sidekiq
      "b725ca33e5b36f318ab1150b8ac955a3d997c872",  // Sentry, see #5495
      "8c4dafdf9b6b7bcf511a0d1ec0518bed9260e16d",  // django-cacheops see #6119
      "3fc258d735c924d5652fceb90b41bea1f1f29e4b",  // django-cacheops see #6119
      "43d401bd2bd0ad864c3ca221512cda1b6215ec23",  // django-cacheops see #272
      // Cm_Cache_Backend_Redis (Magento) - until
      // https://github.com/colinmollenhour/Cm_Cache_Backend_Redis/pull/186 is merged
      "1617c9fb2bda7d790bb1aaa320c1099d81825e64",  // Cm_Cache_Backend_Redis LUA_SAVE
      "39383dcf36d2e71364a666b2a806bc8219cd332d",  // Cm_Cache_Backend_Redis LUA_CLEAN
      "6990147f5d1999b936dac3b6f7e5d2071908bcf3",  // Cm_Cache_Backend_Redis LUA_GC
  };

  if (ranges::find(kUndeclaredShas, sha) != end(kUndeclaredShas)) {
    params.undeclared_keys = true;
  } else {
    auto undeclared_shas = absl::GetFlag(FLAGS_lua_undeclared_keys_shas);
    if (ranges::find(undeclared_shas, sha) != undeclared_shas.end()) {
      params.undeclared_keys = true;
    }
  }

  auto float_as_int_shas = absl::GetFlag(FLAGS_lua_float_as_int_shas);
  if (ranges::find(float_as_int_shas, sha) != float_as_int_shas.end()) {
    params.float_as_int = true;
  }

  // If the script is atomic, check for possible squashing optimizations.
  // For non atomic modes, squashing increases the time locks are held, which
  // can decrease throughput with frequently accessed keys.
  optional<string> async_body;
  if (params.atomic && absl::GetFlag(FLAGS_lua_auto_async)) {
    if (async_body = Interpreter::DetectPossibleAsyncCalls(body); async_body)
      body = *async_body;
  }

  string result;
  Interpreter::AddResult add_result = interpreter->AddFunction(sha, body, &result);
  if (add_result == Interpreter::COMPILE_ERR)
    return nonstd::make_unexpected(GenericError{std::move(result)});

  lock_guard lk{mu_};
  auto [it, _] = db_.emplace(sha, InternalScriptData{params, nullptr});

  if (!it->second.body) {
    it->second.body = CharBufFromSV(body);
  }

  UpdateScriptCaches(sha, it->second);

  return string{sha};
}

optional<ScriptMgr::ScriptData> ScriptMgr::Find(std::string_view sha) const {
  if (sha.size() != ScriptKey{}.size())
    return std::nullopt;

  lock_guard lk{mu_};
  if (auto it = db_.find(sha); it != db_.end() && it->second.body)
    return ScriptData{it->second, it->second.body.get()};

  return std::nullopt;
}

void ScriptMgr::OnScriptError(std::string_view sha, std::string_view error) {
  ++tl_facade_stats->reply_stats.script_error_count;

  // Log script errors at most 5 times a second. The script chooses the error text, whose line
  // breaks could forge a log record.
  LOG_EVERY_T(WARNING, 0.2) << "Error running script (call to " << sha
                            << "): " << absl::StrReplaceAll(error, {{"\r", " "}, {"\n", " "}});

  // If script has undeclared_keys and was not flaged to run in this mode we will change the
  // script flag - this will make script next run to not fail but run as global.
  if (absl::GetFlag(FLAGS_lua_allow_undeclared_auto_correct)) {
    size_t pos = error.rfind(kUndeclaredKeyErr);
    lock_guard lk{mu_};
    auto it = db_.find(sha);
    if (it == db_.end() || !it->second.body) {
      return;
    }

    if (pos != string::npos) {
      it->second.undeclared_keys = true;
      LOG(WARNING) << "Setting undeclared_keys flag for script with sha : (" << sha << ")";
      UpdateScriptCaches(sha, it->second);
    }
  }
}

void ScriptMgr::FlushAllScript() {
  lock_guard lk{mu_};
  db_.clear();

  shard_set->pool()->AwaitFiberOnAll([](auto* pb) {
    ServerState* ss = ServerState::tlocal();
    ss->FlushScriptCache();
  });
}

vector<pair<string, ScriptMgr::ScriptData>> ScriptMgr::GetAll() const {
  vector<pair<string, ScriptData>> res;

  lock_guard lk{mu_};
  res.reserve(db_.size());
  for (const auto& [sha, data] : db_) {
    // Body-less entries only carry flags for a script that was never loaded.
    if (!data.body)
      continue;
    res.emplace_back(string{sha.data(), sha.size()}, ScriptData{data, string{data.body.get()}});
  }

  return res;
}

void ScriptMgr::UpdateScriptCaches(ScriptKey sha, ScriptParams params) const {
  shard_set->pool()->AwaitBrief([&sha, &params](auto index, auto* pb) {
    ServerState::tlocal()->SetScriptParams(sha, params);
  });
}

bool ScriptMgr::AreGlobalByDefault() const {
  return default_params_.undeclared_keys && default_params_.atomic;
}

GenericError ScriptMgr::ScriptParams::ApplyFlags(string_view config, ScriptParams* params) {
  auto parts = absl::StrSplit(config, absl::ByAnyChar(",; "), absl::SkipEmpty());
  for (auto flag : parts) {
    if (flag == "disable-atomicity") {
      params->atomic = false;
      continue;
    }

    if (flag == "allow-undeclared-keys") {
      params->undeclared_keys = true;
      continue;
    }

    if (flag == "legacy-float") {
      params->float_as_int = true;
      continue;
    }

    if (flag == "no-writes") {  // Used by Redis.
      // TODO: lock read-only.
      continue;
    }

    return GenericError{"Invalid flag: "s + string{flag}};
  }

  return {};
}

}  // namespace dfly
