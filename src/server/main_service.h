// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <optional>
#include <utility>

#include "base/varz_value.h"
#include "core/interpreter.h"
#include "facade/service_interface.h"
#include "server/acl/acl_commands_def.h"
#include "server/acl/acl_family.h"
#include "server/acl/user_registry.h"
#include "server/channel_store.h"
#include "server/cluster/cluster_family.h"
#include "server/command_registry.h"
#include "server/config_registry.h"
#include "server/engine_shard_set.h"
#include "server/server_family.h"

namespace util {
class AcceptServer;
}  // namespace util

namespace facade {
class RedisReplyBuilder;
}  // namespace facade

namespace dfly {

using facade::MemcacheParser;

class Service : public facade::ServiceInterface {
 public:
  explicit Service(util::ProactorPool* pp);
  ~Service();

  void Init(util::AcceptServer* acceptor, std::vector<facade::Listener*> listeners);

  void Shutdown();

  // Prepare command execution, verify and execute, reply to context
  facade::DispatchResult DispatchCommand(
      facade::ParsedArgs args, facade::ParsedCommand* parsed_cmd, facade::AsyncPreference apref,
      absl::FunctionRef<void(facade::ParsedCommand*)>* pre_dispatch_cb) final;

  // Execute multiple consecutive commands, possibly in parallel by squashing
  uint32_t DispatchSquashedBatch(
      facade::ParsedCommand* first, unsigned count, facade::ConnectionContext* cntx,
      absl::FunctionRef<void(facade::ParsedCommand*)>* pre_dispatch_cb) final;

  // Check OOM and invoke command with args
  facade::DispatchResult InvokeCmd(const facade::ParsedArgs& tail_args, CommandContext* cmd_cntx);

  // Verify command prepares execution in correct state.
  // It's usually called before command execution. Only for multi/exec transactions it's checked
  // when the command is queued for execution, not before the execution itself.
  std::optional<facade::ErrorReply> VerifyCommandState(const CommandId& cid,
                                                       const facade::ParsedArgs& tail_args,
                                                       const ConnectionContext& cntx);

  facade::ConnectionContext* CreateContext(facade::Connection* owner) final;
  facade::ParsedCommand* AllocateParsedCommand() final;

  const CommandId* FindCmd(std::string_view) const;

  CommandRegistry* mutable_registry() {
    return &registry_;
  }

  facade::ErrorReply ReportUnknownCmd(std::string_view cmd_name) ABSL_LOCKS_EXCLUDED(mu_);

  // Attempts to switch global state from 'from' to 'to'.
  // Returns the PREVIOUS global state (before the switch attempt).
  // If from equals the previous state then the switch is performed and 'from' is returned.
  // Otherwise, does not switch and returns the current (unchanged) state.
  // Upon switch, updates cached global state in threadlocal ServerState struct.
  GlobalState SwitchState(GlobalState from, GlobalState to) ABSL_LOCKS_EXCLUDED(mu_);

  bool RequestLoadingState() ABSL_LOCKS_EXCLUDED(mu_);
  void RemoveLoadingState() ABSL_LOCKS_EXCLUDED(mu_);

  // Holds the server LOADING for one load; destroying it switches back to ACTIVE.
  class LoadingScope {
   public:
    explicit LoadingScope(Service* service) : service_(service) {
    }
    LoadingScope(LoadingScope&& other) noexcept : service_(std::exchange(other.service_, nullptr)) {
    }
    LoadingScope& operator=(LoadingScope&&) = delete;
    ~LoadingScope();

   private:
    Service* service_;
  };

  // ACTIVE -> LOADING for a load that must not overlap another one. nullopt if the server is not
  // ACTIVE, e.g. another load runs or it shuts down.
  std::optional<LoadingScope> EnterExclusiveLoading() ABSL_LOCKS_EXCLUDED(mu_);

  // Return true if state is LOADING and loading_state_counter_ == 0, that is,
  // if no multiple operations require LOADING_STATE at the same time.
  bool IsLoadingExclusively() ABSL_LOCKS_EXCLUDED(mu_);

  void ConfigureHttpHandlers(util::HttpListenerBase* base, bool is_privileged) final;
  void OnConnectionClose(facade::ConnectionContext* cntx) final;

  Service::ContextInfo GetContextInfo(facade::ConnectionContext* cntx) const final;

  uint32_t shard_count() const {
    return shard_set->size();
  }

  // Used by tests.
  bool IsLocked(Namespace* ns, DbIndex db_index, std::string_view key) const;
  bool IsShardSetLocked() const;

  util::ProactorPool& proactor_pool() {
    return pp_;
  }

  absl::flat_hash_map<std::string, unsigned> UknownCmdMap() const;

  ScriptMgr* script_mgr() {
    return server_family_.script_mgr();
  }

  const ScriptMgr* script_mgr() const {
    return server_family_.script_mgr();
  }

  ServerFamily& server_family() {
    return server_family_;
  }

  cluster::ClusterFamily& cluster_family() {
    return cluster_family_;
  }

  acl::UserRegistry& user_registry() {
    return user_registry_;
  }

  // Utility function used in unit tests
  // Do not use in production, only meant to be used by unit tests
  const acl::AclFamily* TestInit();

 private:
  using SinkReplyBuilder = facade::SinkReplyBuilder;

  static void Quit(facade::CmdArgParser parser, CommandContext* cmd_cntx);
  static void Reset(facade::CmdArgParser parser, CommandContext* cmd_cntx);
  static void Multi(facade::CmdArgParser parser, CommandContext* cmd_cntx);

  static void Watch(facade::CmdArgParser parser, CommandContext* cmd_cntx);
  static void Unwatch(facade::CmdArgParser parser, CommandContext* cmd_cntx);

  void Discard(facade::CmdArgParser parser, CommandContext* cmd_cntx);
  void Eval(facade::CmdArgParser parser, CommandContext* cmd_cntx, bool read_only = false);
  void EvalRo(facade::CmdArgParser parser, CommandContext* cmd_cntx);
  void EvalSha(facade::CmdArgParser parser, CommandContext* cmd_cntx, bool read_only = false);
  void EvalShaRo(facade::CmdArgParser parser, CommandContext* cmd_cntx);
  void Exec(facade::CmdArgParser parser, CommandContext* cmd_cntx);
  void Publish(facade::CmdArgParser parser, CommandContext* cmd_cntx);
  void Subscribe(facade::CmdArgParser parser, CommandContext* cmd_cntx);
  void Unsubscribe(facade::CmdArgParser parser, CommandContext* cmd_cntx);
  void PSubscribe(facade::CmdArgParser parser, CommandContext* cmd_cntx);
  void PUnsubscribe(facade::CmdArgParser parser, CommandContext* cmd_cntx);
  void Function(facade::CmdArgParser parser, CommandContext* cmd_cntx);
  void Monitor(facade::CmdArgParser parser, CommandContext* cmd_cntx);
  void Pubsub(facade::CmdArgParser parser, CommandContext* cmd_cntx);
  void Command(facade::CmdArgParser parser, CommandContext* cmd_cntx);

  void PubsubChannels(ChannelStore::ChannelSet channel_set, std::string_view pattern,
                      SinkReplyBuilder* builder);
  void PubsubPatterns(SinkReplyBuilder* builder);
  void PubsubNumSub(ChannelStore::ChannelSet channel_set, facade::ParsedArgs channels,
                    SinkReplyBuilder* builder);

  struct EvalArgs {
    std::string_view sha;
    facade::ParsedArgs keys_args;
    uint32_t num_keys = 0;
  };

  // Return error if not all keys are owned by the server when running in cluster mode
  std::optional<facade::ErrorReply> CheckKeysOwnership(const CommandId& cid,
                                                       const facade::ParsedArgs& args,
                                                       const ConnectionContext& dfly_cntx);

  // Return moved error if we *own* the slot. This function is used from flows that assume our
  // state is TAKEN_OVER which happens after a replica takeover.
  std::optional<facade::ErrorReply> TakenOverSlotError(const CommandId& cid,
                                                       const facade::ParsedArgs& args,
                                                       const ConnectionContext& dfly_cntx);

  bool TryEvalDelex(const EvalArgs& args, CommandContext* cmd_cntx);
  void EvalInternal(const EvalArgs& eval_args, Interpreter* interpreter, bool read_only,
                    CommandContext* cmd_cntx);
  void CallSHA(const facade::ParsedArgs& args, std::string_view sha, Interpreter* interpreter,
               bool read_only, CommandContext* cmd_cntx);

  // Return optional payload - first received error that occured when executing commands.
  std::optional<facade::payload::Payload> FlushEvalAsyncCmds(ConnectionContext* cntx,
                                                             bool force = false);

  void TryEnqueueEvalAsyncCmd(const Interpreter::CallArgs& args, CommandContext* cmd_cntx,
                              facade::RedisReplyBuilder* replier);

  void CallFromScript(Interpreter::CallArgs& args, CommandContext* cmd_cntx);

  std::variant<CommandId*, facade::DispatchResult> HandleMemcacheCommand(
      facade::ParsedCommand* parsed_cmd, facade::AsyncPreference async_pref);

  OpResult<KeyIndex> FindKeys(const CommandId* cid, const facade::ParsedArgs& args);

  void RegisterCommands();
  void Register(CommandRegistry* registry);
  // Helper for registering tiering flags
  void RegisterTieringFlags();

  base::VarzValue::Map GetVarzStats();

  util::ProactorPool& pp_;

  acl::UserRegistry user_registry_;
  acl::AclFamily acl_family_;
  ServerFamily server_family_;
  cluster::ClusterFamily cluster_family_;
  CommandRegistry registry_;
  absl::flat_hash_map<std::string, unsigned> unknown_cmds_;

  const CommandId* exec_cid_;  // command id of EXEC command for pipeline squashing

  mutable util::fb2::Mutex mu_;
  GlobalState global_state_ ABSL_GUARDED_BY(mu_) = GlobalState::ACTIVE;
  uint32_t loading_state_counter_ ABSL_GUARDED_BY(mu_) = 0;
};

}  // namespace dfly
