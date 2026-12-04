// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/journal/journal.h"

#include "base/logging.h"
#include "server/engine_shard_set.h"
#include "server/journal/journal_slice.h"

namespace dfly {
namespace journal {

using namespace std;
using namespace util;

namespace {

// Active only in shard threads.
thread_local JournalSlice journal_slice;

void MaybeStop() {
  EngineShard* shard = EngineShard::tlocal();
  if (shard->journal() && journal_slice.CanStop()) {
    const LSN resume_bound = journal_slice.resume_bound();
    ClearBuffer();
    shard->set_journal(false);
    LOG_EVERY_T(INFO, 1) << "Stopped unused journal on shard " << shard->shard_id()
                         << ": resume boundary " << resume_bound << " evicted";
  }
}

struct DeferredEntry {
  TxId txid;
  Op opcode;
  DbIndex dbid;
  std::optional<SlotId> slot;
  string cmd;
  vector<string> args;
};
thread_local vector<DeferredEntry> tl_deferred;

void Record(TxId txid, Op opcode, DbIndex dbid, std::optional<SlotId> slot,
            Entry::Payload payload) {
  // Some commands write multiple records after checking journal() only once, and MaybeStop might
  // stop the journal.
  if (!EngineShard::tlocal()->journal())
    return;

  journal_slice.AddLogRecord(Entry{txid, opcode, dbid, slot, std::move(payload)});
  MaybeStop();
}

}  // namespace

void StartInThread() {
  journal_slice.Init();

  EngineShard* shard = EngineShard::tlocal();
  shard->set_journal(true);
}

void StartInThreadAtLsn(LSN lsn) {
  StartInThread();
  journal_slice.ResetRingBuffer();
  journal_slice.SetStartingLSN(lsn);
}

void ClearBuffer() {
  journal_slice.ResetRingBuffer();
  // Advance LSN so that any stale LSN from a pre-clear replica no longer
  // matches journal::GetLsn(); otherwise the partial-sync fast path in
  // DflyCmd::IsLSNInPartialSyncBuffer would let a reconnecting replica skip
  // full sync even though the buffer is empty.
  journal_slice.SetStartingLSN(journal_slice.cur_lsn() + 1);
}

error_code Close() {
  VLOG(1) << "Journal::Close";

  auto close_cb = [&](auto* shard) {
    journal_slice.ResetRingBuffer();
    shard->set_journal(false);
  };

  shard_set->RunBriefInParallel(close_cb);

  return {};
}

void AcquireUser(bool start_journal) {
  if (start_journal) {
    StartInThread();
  }
  journal_slice.AcquireUser();
}

void ReleaseUser() {
  journal_slice.ReleaseUser();
}

unsigned GetCallbackCount() {
  return journal_slice.OnChangeCbCount();
}

bool IsLSNInBuffer(LSN lsn) {
  return journal_slice.IsLSNInBuffer(lsn);
}

std::string_view GetEntry(LSN lsn) {
  return journal_slice.GetEntry(lsn);
}

uint32_t RegisterConsumer(JournalConsumerInterface* consumer) {
  return journal_slice.RegisterOnChange(consumer);
}

void UnregisterConsumer(uint32_t id) {
  journal_slice.UnregisterOnChange(id);
}

LSN GetLsn() {
  return journal_slice.cur_lsn();
}

void RecordEntry(TxId txid, Op opcode, DbIndex dbid, std::optional<SlotId> slot,
                 Entry::Payload payload) {
  if (tl_deferred.empty())
    return Record(txid, opcode, dbid, slot, std::move(payload));

  // Flushing may suspend while the payload borrows the caller's data, so queue an owned copy last.
  DeferredEntry entry{txid, opcode, dbid, slot, string(payload.cmd), {}};
  for (string_view arg : base::it::Wrap(cmn::kToSV, payload.args))
    entry.args.emplace_back(arg);
  tl_deferred.push_back(std::move(entry));
  FlushDeferred();
}

void DeferEntry(DbIndex dbid, SlotId slot, string_view cmd, ArgSlice args) {
  tl_deferred.push_back({0, Op::COMMAND, dbid, slot, string(cmd), {args.begin(), args.end()}});
}

void FlushDeferred() {
  // Recording may suspend, and other fibers may defer more meanwhile.
  while (!tl_deferred.empty()) {
    vector<DeferredEntry> entries = std::move(tl_deferred);
    tl_deferred.clear();
    for (const DeferredEntry& e : entries) {
      vector<string_view> args(e.args.begin(), e.args.end());
      Record(e.txid, e.opcode, e.dbid, e.slot, Entry::Payload(e.cmd, ArgSlice{args}));
    }
  }
}

bool SetFlushMode(bool allow_flush) {
  return journal_slice.SetFlushMode(allow_flush);
}

size_t LsnBufferSize() {
  return journal_slice.GetRingBufferSize();
}

size_t LsnBufferBytes() {
  return journal_slice.GetRingBufferBytes();
}

}  // namespace journal
}  // namespace dfly
