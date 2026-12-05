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

thread_local bool tl_throttle_owed = false;  // see RecordAtomic()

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
  // Some commands write multiple records after checking journal() only once, and MaybeStop might
  // stop the journal.
  if (!EngineShard::tlocal()->journal())
    return;

  journal_slice.AddLogRecord(Entry{txid, opcode, dbid, slot, std::move(payload)});
  MaybeStop();
}

void RecordAtomic(DbIndex dbid, SlotId slot, string_view cmd, ArgSlice args) {
  const bool prev = journal_slice.SetFlushMode(false);
  {
    util::FiberAtomicGuard guard;
    RecordEntry(0, Op::COMMAND, dbid, slot, Entry::Payload(cmd, args));
  }

  // Restoring the mode would throttle, which may suspend; ThrottleIfOwed() does it instead. With
  // flushing already disabled, whoever disabled it throttles.
  journal_slice.SetFlushMode(prev, false);
  tl_throttle_owed |= prev;
}

void ThrottleIfOwed() {
  if (std::exchange(tl_throttle_owed, false) && journal_slice.SetFlushMode(false))
    journal_slice.SetFlushMode(true);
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
