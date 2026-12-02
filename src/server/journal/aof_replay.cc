// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/journal/aof_replay.h"

#include <algorithm>

#include "base/logging.h"
#include "server/common.h"
#include "server/engine_shard_set.h"
#include "server/error.h"
#include "server/journal/aof_chain_reader.h"
#include "server/journal/journal_applier.h"
#include "server/journal/serializer.h"
#include "server/journal/tx_executor.h"
#include "server/server_state.h"
#include "server/transaction.h"

namespace dfly {

using namespace std;

namespace {

// Replays one shard's chain from its cut through the applier, then repairs it. Runs on the shard's
// thread.
error_code ReplayChain(string_view dir, ShardId sid, AofManifest::Cut cut, Service* service,
                       shared_ptr<MultiShardExecution> mse, const atomic_bool* cancel,
                       AofResume* resume, TxId* max_txid) {
  AofChainReader chain(string(dir), sid, shard_set->size());
  RETURN_ON_ERR(chain.Open(cut.seq));

  ExecutionState cntx;
  JournalReader reader{&chain, /*dbid=*/0};
  TransactionReader tx_reader;
  JournalApplier applier(service, std::move(mse));

  // The log holds the outcome of every time decision: deadlines are absolute, and each expiry is a
  // DEL, HDEL or SREM where it happened. Replay must not decide anything by the clock, so it runs
  // at the earliest time the member clock can express, before any logged deadline.
  applier.PinTime(kMemberExpiryBase * 1000);
  TransactionData tx;

  // Records read, compared with the block headers below.
  uint64_t records = 0;
  while (tx_reader.NextTxData(&reader, &cntx, &tx)) {
    if (cancel && cancel->load(memory_order_relaxed))
      return make_error_code(errc::operation_canceled);

    // Before the PING skip: a PING has an LSN too.
    ++records;
    if (tx.opcode == journal::Op::PING)
      continue;
    *max_txid = max(*max_txid, tx.txid);
    if (!applier.Apply(std::move(tx), &cntx)) {
      // A shutdown rejects every command; the caller stops the restore without a failure.
      if (ServerState::tlocal()->gstate() != GlobalState::SHUTTING_DOWN)
        LOG(ERROR) << "Failed to apply an AOF record of shard " << sid;
      return make_error_code(errc::state_not_recoverable);
    }
  }

  // JournalReader reports running out of input as an error, so the loop always ends with one. It is
  // the normal end only if the chain reached the end of its log; otherwise a read or parse failed.
  if (!chain.AtEnd())
    return cntx.GetError();

  // The records parsed must match the block headers, counted from the cut. A chain that does not
  // start at the cut fails it too. A record cut at the end is in neither count.
  uint64_t logged = chain.LastLsn() ? chain.LastLsn() + 1 - cut.lsn : 0;
  if (records != logged) {
    LOG(ERROR) << "AOF shard " << sid << ": read " << records << " records, the block headers say "
               << logged << " from the cut at lsn " << cut.lsn;
    return make_error_code(errc::state_not_recoverable);
  }

  // TODO: resume after a record cut at the end. Only a crash leaves one: a record split across
  // blocks whose first part was written and the rest was not; rotations, shutdowns and heartbeats
  // never split a record across segments. Repair() keeps that block, since rewriting it could tear
  // the complete records it holds. Instead, the resumed segment's header must mark the record
  // abandoned, and replay must drop its bytes at that boundary. Otherwise the next replay sees a
  // new record where it expects the continuation, and stops there.
  if (chain.EndsMidRecord()) {
    LOG(ERROR) << "AOF shard " << sid << ": the log ends inside a record after lsn "
               << chain.LastLsn() << ", resuming after it is not supported yet";
    return make_error_code(errc::state_not_recoverable);
  }

  RETURN_ON_ERR(chain.Repair());
  // An empty chain resumes at its cut.
  *resume = {chain.NextSeq(), max(chain.LastLsn() + 1, cut.lsn), chain.LogSize()};
  return {};
}
}  // namespace

error_code ReplayAof(string_view dir, const AofManifest& manifest, Service* service,
                     const atomic_bool* cancel, vector<AofResume>* resume) {
  uint32_t shard_count = shard_set->size();

  // TODO: replay into a different shard count.
  if (manifest.cuts.size() != shard_count)
    return AofError::kShardCountChanged;
  auto mse = make_shared<MultiShardExecution>(shard_count);
  vector<error_code> errors(shard_count);
  vector<TxId> max_txids(shard_count, 0);
  resume->assign(shard_count, {});

  shard_set->RunBlockingInParallel([&](EngineShard* shard) {
    ShardId sid = shard->shard_id();
    errors[sid] = ReplayChain(dir, sid, manifest.cuts[sid], service, mse, cancel, &(*resume)[sid],
                              &max_txids[sid]);

    // A chain that ended, cleanly or torn, never reaches another barrier: stop counting it, so
    // longer chains can run a global command it lacks.
    // TODO: that global command then exists only in the longer chains, and resuming the logs as
    // they are breaks a later restart. For example, with shards A and B:
    //   Run 1: FLUSHALL G1 reaches B's log but not A's (A's log just ends before it). Crash.
    //   Restart 1: A ends and leaves; B runs G1 alone. Both logs resume.
    //   Run 2: new writes, then FLUSHALL G2 is logged on both shards. Crash.
    //   Restart 2: A's first global command is G2, B's is G1. Their txids differ, so the round
    //   is cancelled (kOutOfOrder) and startup fails until the files are fixed by hand. Without
    //   G2, A would end and leave, and B would run G1 alone after run 2's writes, erasing them.
    // Fix: checkpoint in LOADING after restart 1, see "Resuming the log" in docs/aof.md.
    if (!errors[sid]) {
      mse->RemoveFlow();
    } else {
      if (errors[sid] != errc::operation_canceled &&
          ServerState::tlocal()->gstate() != GlobalState::SHUTTING_DOWN)
        LOG(ERROR) << "AOF replay failed on shard " << sid << ": " << errors[sid].message();

      // The load fails; release the shards waiting at a barrier.
      mse->CancelAllBlockingEntities();
    }
  });

  // Chains waiting at a barrier fail once a cancelled one releases them.
  if (cancel && cancel->load(memory_order_relaxed))
    return make_error_code(errc::operation_canceled);
  for (const error_code& ec : errors) {
    if (ec)
      return ec;
  }

  // MultiShardExecution checks that shards meet the same global command by comparing txids.
  // Txids must not repeat across restarts, or shards that diverged at a crash pass that check: in
  // the example above, G2 could get G1's txid, and restart 2 would run them as one command.
  // Multi-shard tail atomicity, planned in docs/aof.md, also needs txids unique across restarts.
  AdvanceTxIdPast(ranges::max(max_txids));
  return {};
}

}  // namespace dfly
