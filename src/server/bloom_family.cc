// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//
#include <absl/strings/ascii.h>

#include <array>
#include <optional>

#include "core/bloom.h"
#include "facade/cmd_arg_parser.h"
#include "facade/error.h"
#include "facade/reply_builder.h"
#include "server/acl/acl_commands_def.h"
#include "server/command_families.h"
#include "server/command_registry.h"
#include "server/conn_context.h"
#include "server/db_slice.h"
#include "server/engine_shard_set.h"
#include "server/error.h"
#include "server/family_utils.h"
#include "server/transaction.h"

namespace dfly {

using namespace facade;
using namespace std;

namespace {

constexpr double kDefaultFpProb = 0.01;
constexpr double kDefaultGrowFactor = 2;
struct SbfParams {
  uint32_t init_capacity;
  double error;
  double grow_factor = kDefaultGrowFactor;

  bool ok() const {
    return error > 0 and error < 0.5;
  }
};

using AddResult = absl::InlinedVector<OpResult<bool>, 4>;
using ExistsResult = absl::InlinedVector<bool, 4>;

bool IsBeingLoaded(const SBF* sbf) {
  return sbf->num_filters() == 0;
}

OpStatus OpReserve(const SbfParams& params, const OpArgs& op_args, string_view key) {
  auto& db_slice = op_args.GetDbSlice();
  auto op_res = db_slice.AddOrFind(op_args.db_cntx, key, OBJ_SBF);
  RETURN_ON_BAD_STATUS(op_res);

  if (!op_res->is_new)
    return OpStatus::KEY_EXISTS;

  PrimeValue& pv = op_res->it->second;
  pv.SetSBF(params.init_capacity, params.error, params.grow_factor);

  return OpStatus::OK;
}

// Returns true, if item was added, false if it was already "present".
OpResult<AddResult> OpAdd(const OpArgs& op_args, string_view key, ParsedArgs items) {
  auto& db_slice = op_args.GetDbSlice();

  auto op_res = db_slice.AddOrFind(op_args.db_cntx, key, OBJ_SBF);
  RETURN_ON_BAD_STATUS(op_res);

  PrimeValue& pv = op_res->it->second;

  if (op_res->is_new) {
    pv.SetSBF(0, kDefaultFpProb, kDefaultGrowFactor);
  }

  SBF* sbf = pv.GetSBF();
  if (IsBeingLoaded(sbf))
    return OpStatus::BLOOM_FILTER_LOAD_IN_PROGRESS;

  AddResult result(items.size());
  for (size_t i = 0; i < items.size(); ++i) {
    std::optional<bool> added = sbf->Add(ToSV(items[i]));
    result[i] = added ? OpResult<bool>(*added) : OpResult<bool>(OpStatus::BLOOM_FILTER_FULL);
  }
  return result;
}

OpResult<ExistsResult> OpExists(const OpArgs& op_args, string_view key, ParsedArgs items) {
  auto& db_slice = op_args.GetDbSlice();
  OpResult op_res = db_slice.FindReadOnly(op_args.db_cntx, key, OBJ_SBF);
  if (!op_res)
    return op_res.status();
  auto it = (*op_res);

  const SBF* sbf = it->second.GetSBF();
  if (IsBeingLoaded(sbf))
    return OpStatus::BLOOM_FILTER_LOAD_IN_PROGRESS;

  ExistsResult result(items.size());

  for (size_t i = 0; i < items.size(); ++i) {
    result[i] = sbf->Exists(ToSV(items[i]));
  }

  return result;
}

OpStatus OpLoadChunk(const OpArgs& op_args, std::string_view blob, std::string_view key,
                     int64_t cursor) {
  auto& db_slice = op_args.GetDbSlice();

  if (cursor == 1) {  // Init phase
    auto load_result = LoadSBFHeader(blob, CompactObj::memory_resource());
    if (!load_result.has_value()) {
      LOG_EVERY_T(WARNING, 10) << "BF.LOADCHUNK invalid header"
                               << " key=" << key << " cursor=" << cursor
                               << " blob_size=" << blob.size()
                               << " load_res=" << ToString(load_result.error());
      return OpStatus::INVALID_VALUE;
    }

    // type set to nullopt to find any type key and overwrite it, not just SBF
    auto op_res = db_slice.AddOrFind(op_args.db_cntx, key, std::nullopt);
    if (!op_res) {
      CompactObj::DeleteMR<SBF>(load_result.value());
      return op_res.status();
    }

    // LOADCHUNK overwrites existing key
    if (!op_res->is_new) {
      db_slice.RemoveExpire(op_args.db_cntx.db_index, op_res->it);
      db_slice.PrepareOverwrite(op_args.db_cntx, key, &op_res->it->second);
    }

    op_res->it->second.SetSBF(load_result.value());
    return OpStatus::OK;
  }  // cursor == 1 (Init phase)

  // Continue loading chunks into not-yet-fully-loaded filter.
  auto op_res = db_slice.FindMutable(op_args.db_cntx, key, OBJ_SBF);
  if (!op_res)
    return op_res.status();

  SBF* sbf = op_res->it->second.GetSBF();
  if (auto load_res = LoadSBFChunk(cursor, blob, sbf); load_res != SBFLoadResult::kOk) {
    LOG_EVERY_T(WARNING, 10) << "BF.LOADCHUNK invalid chunk"
                             << " key=" << key << " cursor=" << cursor
                             << " blob_size=" << blob.size() << " load_res=" << ToString(load_res);
    return OpStatus::OUT_OF_RANGE;
  }

  return OpStatus::OK;
}

void CmdReserve(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  SbfParams params;

  tie(params.error, params.init_capacity) = parser.Next<double, uint32_t>();

  bool nonscaling = false;
  std::optional<uint32_t> expansion;
  while (parser.HasNext()) {
    uint32_t expansion_value = 0;
    if (parser.Check("NONSCALING")) {
      nonscaling = true;
    } else if (parser.Check("EXPANSION", &expansion_value)) {
      expansion = expansion_value;
    } else {
      break;
    }
  }

  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  if (!parser.Finalize())
    return rb->SendError(kSyntaxErr);

  if (!params.ok())
    return rb->SendError("error rate is out of range", kSyntaxErrType);

  if (expansion && *expansion == 0)
    return rb->SendError("expansion is out of range", kSyntaxErrType);

  if (expansion && nonscaling)
    return rb->SendError("NONSCALING filters cannot expand");

  if (nonscaling)
    params.grow_factor = 0;
  else if (expansion)
    params.grow_factor = *expansion;

  const auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpReserve(params, t->GetOpArgs(shard), key);
  };

  OpStatus res = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));
  if (res == OpStatus::KEY_EXISTS) {
    return rb->SendError("item exists");
  }
  return rb->SendError(res);
}

void CmdAdd(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  ParsedArgs items = parser.RemainingRange(kSyntaxErr);
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  const auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpAdd(t->GetOpArgs(shard), key, items);
  };

  OpResult res = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  OpStatus status = res.status();
  if (res) {
    if (res->front())
      return static_cast<RedisReplyBuilder*>(cmd_cntx->rb())->SendBool(*res->front());
    else
      status = res->front().status();
  }

  return cmd_cntx->SendError(status);
}

void CmdExists(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  ParsedArgs items = parser.RemainingRange(kSyntaxErr);
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  const auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpExists(t->GetOpArgs(shard), key, items);
  };

  OpResult res = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));

  if (!res && res.status() == OpStatus::BLOOM_FILTER_LOAD_IN_PROGRESS)
    return cmd_cntx->SendError(res.status());

  return static_cast<RedisReplyBuilder*>(cmd_cntx->rb())->SendBool(res && res->front());
}

void CmdMAdd(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  ParsedArgs items = parser.RemainingRange(kSyntaxErr);
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  const auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpAdd(t->GetOpArgs(shard), key, items);
  };

  RedisReplyBuilder* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  OpResult res = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (!res)
    return rb->SendError(res.status());
  const AddResult& add_res = *res;

  RedisReplyBuilder::ArrayScope scope{rb, add_res.size()};
  for (const OpResult<bool>& val : add_res) {
    if (val) {
      rb->SendBool(*val);
    } else {
      rb->SendError(val.status());
    }
  }
}

void CmdScanDump(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  const string_view key = parser.Next();
  const int64_t cursor = parser.Next<FInt<int64_t{0}, std::numeric_limits<int64_t>::max()>>();
  if (const auto err = parser.TakeError(); err)
    return rb->SendError(err.MakeReply());

  const auto cb = [&](Transaction* t, EngineShard* shard) -> OpResult<SBFChunk> {
    const auto& db_slice = t->GetDbSlice(shard->shard_id());
    OpResult op_res = db_slice.FindReadOnly(t->GetOpArgs(shard).db_cntx, key, OBJ_SBF);
    if (!op_res)
      return op_res.status();

    const SBF* sbf = op_res.value()->second.GetSBF();
    if (IsBeingLoaded(sbf))
      return OpStatus::BLOOM_FILTER_LOAD_IN_PROGRESS;

    SBFDumpIterator it(*sbf, cursor);
    return it.Next();
  };

  OpResult<SBFChunk> res = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (!res)
    return rb->SendError(res.status());

  RedisReplyBuilder::ArrayScope scope{rb, 2};
  rb->SendLong(res->cursor);
  if (res->cursor == 0)
    DCHECK(res->data.empty()) << " scan ended with inconsistent state";
  rb->SendBulkString(res->data);
}

void CmdLoadChunk(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  const std::string_view key = parser.Next();

  const int64_t cursor = parser.Next<FInt<int64_t{1}, std::numeric_limits<int64_t>::max()>>();
  const std::string_view blob = parser.Next();
  if (const auto err = parser.TakeError(); err)
    return rb->SendError(err.MakeReply());

  const auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpLoadChunk(t->GetOpArgs(shard), blob, key, cursor);
  };

  const OpStatus res = cmd_cntx->tx()->ScheduleSingleHop(std::move(cb));
  if (res == OpStatus::OK)
    return rb->SendOk();
  if (res == OpStatus::INVALID_VALUE)
    return rb->SendError("INVALIDOBJ invalid bloom dump payload");
  return rb->SendError(res);
}

void SendInfoFieldResp2(string_view /*name*/, int64_t value, RedisReplyBuilder* rb) {
  rb->StartArray(1);
  rb->SendLong(value);
}

// RESP3 names the field.
void SendInfoFieldResp3(string_view name, int64_t value, RedisReplyBuilder* rb) {
  rb->StartCollection(1, CollectionType::MAP);
  rb->SendSimpleString(name);
  rb->SendLong(value);
}

void SendInfoFieldResp(string_view name, int64_t value, RedisReplyBuilder* rb) {
  SinkReplyBuilder::ReplyScope scope{rb};
  auto* reply = rb->IsResp3() ? &SendInfoFieldResp3 : &SendInfoFieldResp2;
  reply(name, value, rb);
}

void CmdInfo(CmdArgParser parser, CommandContext* cmd_cntx) {
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());
  const string_view key = parser.Next();

  optional<string_view> field;
  if (parser.HasNext())
    field = parser.Next();

  if (!parser.Finalize())
    return rb->SendError(parser.TakeError().MakeReply());

  const auto cb = [&](Transaction* t, EngineShard* shard) -> OpResult<array<int64_t, 5>> {
    const auto& db_slice = t->GetDbSlice(shard->shard_id());
    OpResult op_res = db_slice.FindReadOnly(t->GetOpArgs(shard).db_cntx, key, OBJ_SBF);
    if (!op_res)
      return op_res.status();

    const SBF* sbf = op_res.value()->second.GetSBF();
    if (IsBeingLoaded(sbf))
      return OpStatus::BLOOM_FILTER_LOAD_IN_PROGRESS;

    return array<int64_t, 5>{
        static_cast<int64_t>(sbf->total_capacity()), static_cast<int64_t>(sbf->MallocUsed()),
        static_cast<int64_t>(sbf->num_filters()), static_cast<int64_t>(sbf->total_items()),
        static_cast<int64_t>(sbf->grow_factor())};
  };

  OpResult<array<int64_t, 5>> res = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  if (!res)
    return rb->SendError(res.status());

  constexpr string_view kNames[] = {"Capacity", "Size", "Number of filters",
                                    "Number of items inserted", "Expansion rate"};
  constexpr string_view kShortNames[] = {"CAPACITY", "SIZE", "FILTERS", "ITEMS", "EXPANSION"};

  if (field) {
    for (size_t i = 0; i < std::size(kShortNames); ++i) {
      if (absl::EqualsIgnoreCase(*field, kShortNames[i]))
        return SendInfoFieldResp(kNames[i], (*res)[i], rb);
    }
    return rb->SendError("Invalid info arguments");
  }

  SinkReplyBuilder::ReplyScope scope{rb};
  rb->StartCollection(std::size(kNames), CollectionType::MAP);
  for (size_t i = 0; i < std::size(kNames); ++i) {
    rb->SendSimpleString(kNames[i]);
    rb->SendLong((*res)[i]);
  }
}

void CmdMExists(CmdArgParser parser, CommandContext* cmd_cntx) {
  string_view key = parser.Next();
  ParsedArgs items = parser.RemainingRange(kSyntaxErr);
  RETURN_ON_PARSE_ERROR(parser, cmd_cntx);

  const auto cb = [&](Transaction* t, EngineShard* shard) {
    return OpExists(t->GetOpArgs(shard), key, items);
  };

  OpResult res = cmd_cntx->tx()->ScheduleSingleHopT(std::move(cb));
  auto* rb = static_cast<RedisReplyBuilder*>(cmd_cntx->rb());

  if (!res && res.status() == OpStatus::BLOOM_FILTER_LOAD_IN_PROGRESS)
    return rb->SendError(res.status());

  RedisReplyBuilder::ArrayScope scope{rb, items.size()};
  for (size_t i = 0; i < items.size(); ++i) {
    rb->SendBool(res && res->at(i));
  }
}

}  // namespace

using CI = CommandId;

#define HFUNC(x) SetHandler(&Cmd##x)

void RegisterBloomFamily(CommandRegistry* registry) {
  registry->StartFamily();

  *registry << CI{"BF.RESERVE", CO::JOURNALED | CO::DENYOOM | CO::FAST, -4, 1, 1, acl::BLOOM}.HFUNC(
                   Reserve)
            << CI{"BF.ADD", CO::JOURNALED | CO::DENYOOM | CO::FAST, 3, 1, 1, acl::BLOOM}.HFUNC(Add)
            << CI{"BF.MADD", CO::JOURNALED | CO::DENYOOM | CO::FAST, -3, 1, 1, acl::BLOOM}.HFUNC(
                   MAdd)
            << CI{"BF.EXISTS", CO::READONLY | CO::FAST, 3, 1, 1, acl::BLOOM}.HFUNC(Exists)
            << CI{"BF.MEXISTS", CO::READONLY | CO::FAST, -3, 1, 1, acl::BLOOM}.HFUNC(MExists)
            << CI{"BF.SCANDUMP", CO::READONLY, 3, 1, 1, acl::BLOOM}.HFUNC(ScanDump)
            << CI{"BF.LOADCHUNK", CO::JOURNALED | CO::DENYOOM, 4, 1, 1, acl::BLOOM}.HFUNC(LoadChunk)
            << CI{"BF.INFO", CO::READONLY, -2, 1, 1, acl::BLOOM}.HFUNC(Info);
};

}  // namespace dfly
