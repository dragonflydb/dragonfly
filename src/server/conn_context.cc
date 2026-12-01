// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/conn_context.h"

#include <atomic>

#include "base/logging.h"
#include "common/heap_size.h"
#include "facade/reply_builder.h"
#include "server/acl/acl_commands_def.h"
#include "server/channel_store.h"
#include "server/command_registry.h"
#include "server/engine_shard_set.h"
#include "server/server_family.h"
#include "server/server_state.h"
#include "server/transaction.h"
#include "src/facade/dragonfly_connection.h"

namespace dfly {

using namespace std;
using namespace facade;
using cmn::HeapSize;
using cmn::SlowHeapSize;

namespace {
template <typename T> size_t CapBytes(const T& coll) {
  return coll.capacity() * sizeof(typename T::value_type);
}

void SendSubscriptionChangedResponse(string_view action, std::optional<string_view> topic,
                                     unsigned count, RedisReplyBuilder* rb) {
  rb->StartCollection(3, CollectionType::PUSH);
  rb->SendBulkString(action);
  if (topic.has_value())
    rb->SendBulkString(topic.value());
  else
    rb->SendNull();
  rb->SendLong(count);
}

vector<string> FormatExecSlowlog(const ConnectionState& state) {
  const auto& info = state.exec_info;
  return {absl::StrCat("num_cmds: ", info.body.size()), absl::StrCat("is_write: ", info.is_write)};
}

vector<string> FormatEvalSlowlog(const ConnectionState& state) {
  if (!state.script_info)  // EVAL failed to initialize (error)
    return {};

  const auto& sinfo = *state.script_info;
  return {
      string{sinfo.stats.sha, sizeof(sinfo.stats.sha)},
      absl::StrCat("num_cmds: ", sinfo.stats.num_commands),
      absl::StrCat("slow_cmds: ", sinfo.stats.slow_commands.load(memory_order_relaxed)),
      absl::StrCat("tx_mode: ", int(sinfo.stats.tx_mode)),
      absl::StrCat("tx_shards: ", int(sinfo.stats.tx_shards)),
      absl::StrCat("is_write: ", !sinfo.read_only),
      absl::StrCat("lock_tags: ", sinfo.lock_tags.size()),
  };
}

}  // namespace

StoredCmd::StoredCmd(const CommandId* cid, const facade::ParsedArgs& args, facade::ReplyMode mode)
    : cid_{cid}, reply_mode_{mode} {
  backed_ = std::make_unique<cmn::BackedArguments>(args.begin(), args.end(), args.size());
  args_ = facade::ParsedArgs{*backed_};
}

StoredCmd::StoredCmd(const CommandId* cid, cmn::BackedArguments* src, uint8_t tail_index,
                     facade::ReplyMode mode)
    : cid_{cid}, reply_mode_{mode} {
  backed_ = std::make_unique<cmn::BackedArguments>();
  backed_->SwapArgs(*src);
  args_ = facade::ParsedArgs{*backed_, tail_index};
}

std::string StoredCmd::FirstArg() const {
  if (NumArgs() == 0) {
    return {};
  }
  return string{args_.Front()};
}

CmdRef StoredCmd::Ref() const {
  return CmdRef{cid_, args_, reply_mode_};
}

ConnectionContext::ConnectionContext(facade::Connection* owner, acl::UserCredentials cred)
    : facade::ConnectionContext(owner) {
  if (owner) {
    skip_acl_validation = owner->IsPrivileged();
    has_main_or_memcache_listener = owner->IsMainOrMemcache();
  }

  SetAclCredentials(std::move(cred));
}

void ConnectionContext::SetAclCredentials(acl::UserCredentials cred) {
  keys = std::move(cred.keys);
  pub_sub = std::move(cred.pub_sub);
  if (cred.acl_commands.empty()) {
    acl_commands = std::vector<uint64_t>(acl::NumberOfFamilies(), acl::NONE_COMMANDS);
  } else {
    acl_commands = std::move(cred.acl_commands);
  }
  acl_db_idx = cred.db;
  acl_globs_heap_bytes_ = SlowHeapSize(keys.key_globs) + SlowHeapSize(pub_sub.globs);
}

void ConnectionContext::ChangeMonitor(bool start) {
  // Ensure idempotency: MONITOR may be queued multiple times inside MULTI/EXEC.
  if (start == monitor)
    return;

  // This will either remove or register a new connection
  // at the "top level" thread --> ServerState context
  // note that we are registering/removing this connection to the thread at which at run
  // then notify all other threads that there is a change in the number of monitors
  auto& my_monitors = ServerState::tlocal()->Monitors();
  if (start) {
    my_monitors.Add(conn());
  } else {
    VLOG(1) << "connection " << conn()->GetClientId() << " no longer needs to be monitored";
    my_monitors.Remove(conn());
  }
  // Tell other threads that about the change in the number of connection that we monitor
  shard_set->pool()->AwaitBrief(
      [start](unsigned, auto*) { ServerState::tlocal()->Monitors().NotifyChangeCount(start); });
  if (start) {
    EnableMonitoring();
  } else {
    DisableMonitoring();
  }
}

void ConnectionContext::ChangeSubscription(bool to_add, bool to_reply, bool sharded,
                                           const facade::ParsedArgs& args,
                                           facade::RedisReplyBuilder* rb) {
  auto kind = sharded ? SubscriptionKind::kShardChannel : SubscriptionKind::kChannel;
  vector<unsigned> result = ChangeSubscriptions(args, kind, to_add, to_reply);

  if (to_reply) {
    const string_view actionRegular[2] = {"unsubscribe", "subscribe"};
    const string_view actionSharded[2] = {"sunsubscribe", "ssubscribe"};
    const absl::Span<const string_view> action = sharded ? actionSharded : actionRegular;
    SinkReplyBuilder::ReplyScope scope{rb};
    for (size_t i = 0; i < result.size(); ++i) {
      SendSubscriptionChangedResponse(action[to_add], args[i], result[i], rb);
    }
  }
}

void ConnectionContext::ChangePSubscription(bool to_add, bool to_reply,
                                            const facade::ParsedArgs& args,
                                            facade::RedisReplyBuilder* rb) {
  vector<unsigned> result = ChangeSubscriptions(args, SubscriptionKind::kPattern, to_add, to_reply);

  if (to_reply) {
    const char* action[2] = {"punsubscribe", "psubscribe"};
    if (result.size() == 0) {
      return SendSubscriptionChangedResponse(action[to_add], std::nullopt, 0, rb);
    }

    SinkReplyBuilder::ReplyScope scope{rb};
    for (size_t i = 0; i < result.size(); ++i) {
      SendSubscriptionChangedResponse(action[to_add], args[i], result[i], rb);
    }
  }
}

void ConnectionContext::UnsubscribeAll(bool to_reply, bool sharded, facade::RedisReplyBuilder* rb) {
  const auto* sinfo = conn_state.subscribe_info.get();
  if (to_reply && (!sinfo || (sharded ? sinfo->ShardChannels() : sinfo->Channels()).empty())) {
    unsigned count = sinfo ? sinfo->SubscriptionCount(sharded) : 0;
    return SendSubscriptionChangedResponse(sharded ? "sunsubscribe" : "unsubscribe", std::nullopt,
                                           count, rb);
  }
  const auto& subscriptions = sharded ? sinfo->ShardChannels() : sinfo->Channels();
  StringVec channels(subscriptions.begin(), subscriptions.end());
  CmdArgVec arg_vec(channels.begin(), channels.end());
  ChangeSubscription(false, to_reply, sharded, CmdArgList{arg_vec}, rb);
}

void ConnectionContext::PUnsubscribeAll(bool to_reply, facade::RedisReplyBuilder* rb) {
  if (to_reply && (!conn_state.subscribe_info || conn_state.subscribe_info->Patterns().empty())) {
    unsigned count =
        conn_state.subscribe_info ? conn_state.subscribe_info->SubscriptionCount(false) : 0;
    return SendSubscriptionChangedResponse("punsubscribe", std::nullopt, count, rb);
  }

  const auto& subscriptions = conn_state.subscribe_info->Patterns();
  StringVec patterns(subscriptions.begin(), subscriptions.end());
  CmdArgVec arg_vec(patterns.begin(), patterns.end());
  ChangePSubscription(false, to_reply, CmdArgList{arg_vec}, rb);
}

size_t ConnectionState::ExecInfo::UsedMemory() const {
  return GetStoredCmdBytes() + CapBytes(watched_keys) + watched_keys_heap_bytes_;
}

void ConnectionState::ExecInfo::AddWatchedKey(DbIndex db_index, string_view key) {
  watched_keys.emplace_back(db_index, key);
  watched_keys_heap_bytes_ += HeapSize(watched_keys.back().second);
}

size_t ConnectionState::ExecInfo::ClearStoredCmds() {
  const size_t used = GetStoredCmdBytes();
  vector<StoredCmd>{}.swap(body);
  stored_cmd_bytes = 0;
  return used;
}

ConnectionState::ScriptInfo::ScriptInfo(const ConnectionContext& cntx)
    : acl_commands(cntx.acl_commands),
      acl_keys(cntx.keys),
      acl_pub_sub(cntx.pub_sub),
      acl_db_idx(cntx.acl_db_idx),
      acl_globs_heap_bytes_(SlowHeapSize(acl_keys.key_globs) + SlowHeapSize(acl_pub_sub.globs)) {
}

size_t ConnectionState::ScriptInfo::UsedMemory() const {
  return CapBytes(lock_tags) + async_cmds_heap_mem + CapBytes(acl_commands) + acl_globs_heap_bytes_;
}

absl::flat_hash_set<string>& ConnectionState::SubscribeInfo::Store(SubscriptionKind kind) {
  if (kind == SubscriptionKind::kPattern)
    return patterns_;
  return kind == SubscriptionKind::kShardChannel ? shard_channels_ : channels_;
}

bool ConnectionState::SubscribeInfo::Add(string_view channel, SubscriptionKind kind) {
  auto& store = Store(kind);
  auto [it, inserted] = store.emplace(channel);
  if (inserted)
    strings_heap_bytes_ += HeapSize(*it);
  return inserted;
}

bool ConnectionState::SubscribeInfo::Remove(string_view channel, SubscriptionKind kind) {
  auto& store = Store(kind);
  auto it = store.find(channel);
  if (it == store.end())
    return false;

  strings_heap_bytes_ -= HeapSize(*it);
  store.erase(it);
  return true;
}

size_t ConnectionState::SubscribeInfo::UsedMemory() const {
  return CapBytes(channels_) + CapBytes(patterns_) + CapBytes(shard_channels_) +
         strings_heap_bytes_;
}

size_t ConnectionState::UsedMemory() const {
  return HeapSize(exec_info) + HeapSize(script_info) + HeapSize(subscribe_info);
}

size_t ConnectionContext::UsedMemory() const {
  return facade::ConnectionContext::UsedMemory() + HeapSize(conn_state) +
         HeapSize(authed_username) + CapBytes(acl_commands) + acl_globs_heap_bytes_;
}

void ConnectionContext::OnSocketError(uint32_t /* epoll_mask */) {
  if (transaction)
    transaction->CancelBlocking(nullptr);
}

void ConnectionContext::Unsubscribe(std::string_view channel) {
  auto* sinfo = conn_state.subscribe_info.get();
  DCHECK(sinfo);

  // Only cluster slot migrations unsubscribe a connection on its behalf, from shard channels.
  bool erased = sinfo->Remove(channel, SubscriptionKind::kShardChannel);
  DCHECK(erased);
  if (sinfo->IsEmpty()) {
    conn_state.subscribe_info.reset();
    DCHECK_GE(subscriptions, 1u);
    --subscriptions;
  }
}

vector<unsigned> ConnectionContext::ChangeSubscriptions(facade::ParsedArgs channels,
                                                        SubscriptionKind kind, bool to_add,
                                                        bool to_reply) {
  vector<unsigned> result(to_reply ? channels.size() : 0, 0);

  if (!to_add && !conn_state.subscribe_info)
    return result;

  if (!conn_state.subscribe_info) {
    DCHECK(to_add);

    conn_state.subscribe_info.reset(new ConnectionState::SubscribeInfo);
    subscriptions++;
  }

  auto& sinfo = *conn_state.subscribe_info.get();

  int32_t tid = util::ProactorBase::me()->GetPoolIndex();
  DCHECK_GE(tid, 0);

  ChannelStoreUpdater csu{kind, to_add, this, uint32_t(tid)};

  // Gather all the channels we need to subscribe to / remove.
  size_t i = 0;
  for (string_view channel : channels) {
    bool changed = to_add ? sinfo.Add(channel, kind) : sinfo.Remove(channel, kind);
    if (changed)
      csu.Record(channel);

    if (to_reply)
      result[i++] = sinfo.SubscriptionCount(kind == SubscriptionKind::kShardChannel);
  }

  csu.Apply();

  // Important to reset conn_state.subscribe_info only after all references to it were
  // removed.
  if (!to_add && conn_state.subscribe_info->IsEmpty()) {
    conn_state.subscribe_info.reset();
    DCHECK_GE(subscriptions, 1u);
    subscriptions--;
  }

  return result;
}

void ConnectionState::ExecInfo::Clear() {
  DCHECK(!preborrowed_interpreter);  // Must have been released properly
  state = EXEC_INACTIVE;
  error = false;
  const size_t cleared_size = ClearStoredCmds();
  ServerState::tlocal()->stats.stored_cmd_bytes -= cleared_size;
  is_write = false;
  ClearWatched();
}

void ConnectionState::ExecInfo::ClearWatched() {
  watched_keys.clear();
  watched_keys_heap_bytes_ = 0;
  watched_dirty.store(false, memory_order_relaxed);
  watched_existed = 0;
}

bool ConnectionState::ClientTracking::ShouldTrackKeys() const {
  if (!IsTrackingOn()) {
    return false;
  }

  if (option_ == NONE) {
    return true;
  }

  const bool match = IsCachingPending();
  return option_ == OPTIN ? match : !match;
}

void CommandContext::ReuseInternal() {
  cid_ = nullptr;
  tx_ = nullptr;
  tail_args_ = {};
  start_cycle = 0;
}

void CommandContext::RecordLatency(const facade::ParsedArgs& tail_args) const {
  DCHECK_GT(start_cycle, 0u);
  const uint64_t end_cycle = base::CycleClock::Now();
  if (end_cycle < start_cycle) {
    LOG(ERROR) << "Cycle clock moved backwards while recording " << cid_->name()
               << " latency: start=" << start_cycle << ", end=" << end_cycle
               << ", frequency=" << base::CycleClock::Frequency();
    return;
  }

  ServerState* ss = ServerState::SafeTLocal();  // Might have migrated thread, read after invocation
  uint64_t execution_time_usec = base::CycleClock::ToUsec(end_cycle - start_cycle);

  cid_->RecordLatency(ss->thread_index(), execution_time_usec);
  DCHECK(conn_cntx_ != nullptr);

  // TODO: we should probably discard more than only blocking commands here
  const auto* conn = server_conn_cntx()->conn();
  if (conn == nullptr || (cid_->opt_mask() & CO::BLOCKING))
    return;

  if (!ss->ShouldLogSlowCmd(execution_time_usec))  // It was not a slow command
    return;                                        // fast path - no logging is required

  // Slow path - logging is required.
  auto* cntx = static_cast<dfly::ConnectionContext*>(conn_cntx());

  // Log nested commands of scripts that made it into slowlog
  if (auto sinfo = cntx->conn_state.script_info.get(); !cid_->IsMultiTransactional() && sinfo)
    sinfo->stats.slow_commands.fetch_add(1, memory_order_relaxed);

  vector<string> aux_params;
  CmdArgVec aux_slice;
  facade::ParsedArgs slowlog_args = tail_args;

  // Rewrite arguments for exec/eval with stats
  if (cid_->IsMultiTransactional()) {
    if (cid_->IsExec())
      aux_params = FormatExecSlowlog(cntx->conn_state);
    else if (cid_->IsEvalGroup())
      aux_params = FormatEvalSlowlog(cntx->conn_state);

    aux_slice = {aux_params.begin(), aux_params.end()};
    if (tail_args.size() > 0) {
      facade::ParsedArgs args_suffix = tail_args;
      if (!aux_params.empty())
        args_suffix = args_suffix.Tail(1);  // remove script/sha from eval/evalsha
      aux_slice.insert(aux_slice.end(), args_suffix.begin(), args_suffix.end());
    }
    slowlog_args = facade::ArgSlice{aux_slice};
  }

  ServerState::SafeTLocal()->GetSlowLog().Add(*cid_, slowlog_args, conn->GetName(),
                                              conn->RemoteEndpointStr(), execution_time_usec,
                                              absl::GetCurrentTimeNanos() / 1000);
}

}  // namespace dfly
