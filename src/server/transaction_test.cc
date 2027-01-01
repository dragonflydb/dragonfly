// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/transaction.h"

#include <absl/base/config.h>
#include <absl/flags/reflection.h>
#include <gmock/gmock.h>

// Like dfly_main, route operator new/delete through mimalloc, so that benchmarks measure the
// production allocator. Skipped under ASAN, which must track these allocations to catch lifetime
// bugs.
#ifndef ABSL_HAVE_ADDRESS_SANITIZER
#include <mimalloc-new-delete.h>
#endif

#include "base/flags.h"
#include "base/gtest.h"
#include "base/logging.h"
#include "core/memory_accounting.h"
#include "facade/conn_context.h"
#include "facade/facade_stats.h"
#include "server/acl/acl_commands_def.h"
#include "server/blocking_controller.h"
#include "server/command_registry.h"
#include "server/common.h"
#include "server/db_slice.h"
#include "server/engine_shard.h"
#include "server/engine_shard_set.h"
#include "server/namespaces.h"
#include "server/server_state.h"
#include "util/fibers/pool.h"
#include "util/fibers/synchronization.h"

ABSL_DECLARE_FLAG(bool, force_epoll);
ABSL_DECLARE_FLAG(bool, enable_scope_based_mem_track);

namespace dfly {

using namespace std;
using namespace std::chrono_literals;
using namespace util;
using namespace testing;

constexpr size_t kNumThreads = 3;

constexpr char kShard0Key[] = "x";
constexpr char kShard0AltKey[] = "a";
constexpr char kShard2Key[] = "z";

class TransactionTest : public Test {
 protected:
  void SetUp() override;
  void TearDown() override;

  static void SetUpTestSuite() {
    ServerState::Init(kNumThreads, kNumThreads, nullptr, nullptr);
    if (facade::tl_facade_stats == nullptr)
      facade::tl_facade_stats = new facade::FacadeStats;
  }

  // Runs `pool` and brings up the shard set on top of it.
  void StartShards(ProactorPool* pool);

  static OpStatus Noop(Transaction* /*tx*/, EngineShard* /*shard*/) {
    return OpStatus::OK;
  }

  boost::intrusive_ptr<Transaction> MakeTx(const CommandId* cid, StringVec keys) {
    boost::intrusive_ptr<Transaction> tx(new Transaction{cid});
    auto argv = std::make_shared<CmdArgVec>();
    for (auto& k : keys)
      argv->emplace_back(k);
    arg_holders_.push_back({std::move(keys), argv});
    CmdArgList args{argv->data(), argv->size()};
    CHECK_EQ(OpStatus::OK, tx->InitByArgs(&namespaces->GetDefaultNamespace(), 0, args));
    return tx;
  }

  // Runs `f` on proactor `index` and returns its result.
  template <typename F> auto OnShard(unsigned index, F&& f) {
    return pp_->at(index)->Await(std::forward<F>(f));
  }

  // Polls `pred` on proactor `index` until it holds or `timeout` elapses, yielding between
  // checks so the shard fiber can make progress. Returns whether the condition was met.
  bool AwaitOnShard(unsigned index, std::function<bool()> pred,
                    std::chrono::milliseconds timeout = 5s) {
    return OnShard(index, [&]() -> bool {
      auto deadline = std::chrono::steady_clock::now() + timeout;
      do {
        if (pred())
          return true;
        ThisFiber::SleepFor(5ms);
      } while (std::chrono::steady_clock::now() < deadline);
      return false;
    });
  }

  // Blocks the test for `d` while the shard proactors keep running (used to let a dropped
  // poll be processed). Paced from an otherwise idle proactor.
  void Quiesce(std::chrono::milliseconds d) {
    OnShard(kNumThreads - 1, [d] { ThisFiber::SleepFor(d); });
  }

  // Whether the poll of `tx`, coordinated from proactor `coord`, ran on shard `sid` and was
  // dropped, i.e. `tx` is still armed after the shard queue fiber processed the poll.
  bool PollDropped(Transaction* tx, unsigned sid, unsigned coord) {
    if (!AwaitOnShard(sid, [tx, sid] { return tx->DEBUG_IsArmedInShard(sid); }))
      return false;
    OnShard(coord, [] {});         // the coordinator has queued the poll
    shard_set->Await(sid, [] {});  // and the shard queue has run it
    return OnShard(sid, [tx, sid] { return tx->DEBUG_IsArmedInShard(sid); });
  }

  // Handle for a transaction parked mid-callback while holding running_tx_.
  struct InlineHold {
    fb2::Done parked, release;
    fb2::Fiber fiber;

    bool WaitParked(std::chrono::milliseconds t = 5s) {
      return parked.WaitFor(t);
    }
    void ReleaseAndJoin() {
      release.Notify();
      fiber.Join();
    }
  };

  // Drives `tx` on proactor `index` so that a concluding hop parks while still holding
  // running_tx_ (mimicking an in-callback snapshot/journal preemption). The hop may run inline
  // or on the shard queue fiber depending on CanRunInlined; either way running_tx_ is held while
  // parked. `prelude`, if set, runs earlier hops on the same thread before the parking hop.
  std::unique_ptr<InlineHold> ParkHoldingRunningTx(unsigned index, Transaction* tx,
                                                   std::function<void()> prelude = {}) {
    auto hold = std::make_unique<InlineHold>();
    InlineHold* h = hold.get();
    h->fiber = pp_->at(index)->LaunchFiber([tx, prelude = std::move(prelude), h] {
      if (prelude)
        prelude();
      tx->Execute(
          [h](Transaction*, EngineShard*) {
            h->parked.Notify();
            h->release.Wait();  // running_tx_ == tx while parked here
            return OpStatus::OK;
          },
          true);  // concluding hop
    });
    return hold;
  }

  std::unique_ptr<ProactorPool> pp_;
  absl::FlagSaver flag_saver_;
  // Keep argument backing storage alive for the duration of the test.
  std::vector<std::pair<StringVec, std::shared_ptr<CmdArgVec>>> arg_holders_;
};

void TransactionTest::SetUp() {
  absl::SetFlag(&FLAGS_enable_scope_based_mem_track, true);
  StartShards(fb2::Pool::Epoll(kNumThreads));
}

void TransactionTest::StartShards(ProactorPool* pool) {
  pp_.reset(pool);
  pp_->Run();
  pp_->AwaitBrief([](unsigned index, ProactorBase* p) {
    ServerState::Init(index, kNumThreads, nullptr, nullptr);
    if (facade::tl_facade_stats == nullptr) {
      facade::tl_facade_stats = new facade::FacadeStats;
    }
  });

  shard_set = new EngineShardSet(pp_.get());
  // Pass a no-op shard handler (not nullptr): the periodic shard-handler fiber would
  // otherwise invoke an empty std::function and crash if it fires during the test.
  shard_set->Init(kNumThreads, [] {});
}

void TransactionTest::TearDown() {
  shard_set->PreShutdown();
  shard_set->Shutdown();
  delete shard_set;
  shard_set = nullptr;

  pp_->Stop();
  pp_.reset();
}

// Reproduces a deadlock where the next hop of a continuation transaction (A) is
// silently dropped because an *inline* transaction (B) holds running_tx_ while
// its concluding callback preempts. Nothing re-drives the dropped poll, so A is
// stranded.
//
// Roles:
//   A: 2-hop, multi-shard (keys on shard 0 and shard 2). After hop1 it becomes
//      continuation_trans_ on each shard (removed from the txq).
//   B: 2-hop, single-shard on shard 0 (distinct key), coordinated from shard 0's
//      own thread -> runs inline. Its concluding hop parks while holding
//      running_tx_, simulating a snapshot/journal preemption inside RunCallback.
TEST_F(TransactionTest, ContinuationPollDroppedByInlineTx) {
  // Sanity check the key->shard mapping the scenario relies on.
  ASSERT_EQ(0u, Shard(kShard0Key, shard_set->size()));
  ASSERT_EQ(2u, Shard(kShard2Key, shard_set->size()));
  ASSERT_EQ(0u, Shard(kShard0AltKey, shard_set->size()));
  ;

  static CommandId cid_a{"tx_test_a", 0, -1, 1, -1, acl::NONE};
  static CommandId cid_b{"tx_test_b", 0, -1, 1, -1, acl::NONE};

  auto tx_a = MakeTx(&cid_a, {kShard0Key, kShard2Key});  // multi-shard: shard 0 + shard 2
  auto tx_b = MakeTx(&cid_b, {kShard0AltKey});           // single shard: shard 0

  // Phase 1: A's first (non-concluding) hop -> A becomes continuation on 0 and 2.
  OnShard(1, [&] { tx_a->Execute(Noop, false); });

  // Phase 2: drive B inline on shard 0. hop1 schedules B OOO into the txq; hop2 (concluding)
  // parks while holding running_tx_ on shard 0.
  auto b = ParkHoldingRunningTx(0, tx_b.get(), [&] { tx_b->Execute(Noop, false); });
  ASSERT_TRUE(b->WaitParked()) << "B's concluding hop never parked";

  // Phase 3: A's second (concluding) hop. Arms A on shards 0 and 2.
  //   shard 2: continuation poll runs A's hop2 -> ok.
  //   shard 0: PollExecution sees running_tx_=B and drops A's poll.
  // A's run_barrier never completes on shard 0, so this fiber blocks.
  fb2::Done a_done;
  auto fb_a = pp_->at(1)->LaunchFiber([&] {
    tx_a->Execute(Noop, true);
    a_done.Notify();
  });

  // Wait until A's hop2 has actually been armed (dispatched) on shard 0, then let the shard
  // fiber run and drop that poll.
  ASSERT_TRUE(AwaitOnShard(0, [&] { return tx_a->DEBUG_IsArmedInShard(0); }))
      << "A's hop2 was never armed on shard 0";
  Quiesce(50ms);

  // Phase 4: release B. Its hop2 concludes and clears running_tx_ on shard 0. Because B dropped
  // A's poll while it was running, B must re-drive the poll loop (needs_repoll_) on conclusion
  // and pick up A's stranded continuation.
  b->ReleaseAndJoin();

  // Phase 5: A's hop2 completes once B re-drives the dropped poll. Without the fix nothing
  // re-drives the continuation on shard 0 and A stays stranded forever.
  ASSERT_TRUE(a_done.WaitFor(5s))
      << "A's continuation hop was stranded: the dropped PollExecution on shard 0 "
         "was never replayed after running_tx_ cleared";

  fb_a.Join();
}

// Companion to ContinuationPollDroppedByInlineTx, but for an *awakened* blocking
// transaction (AWAKED_Q) rather than a continuation.
//
// A suspended blocking tx is removed from the txq (transaction.cc RunInShard). When it is
// later awakened, its action hop is polled *with itself as `trans`* and runs via the AWAKED_Q
// branch of PollExecutionInternal (step 1), which only executes when `trans != nullptr`.
//
// If an *inlined* tx holds running_tx_ across a mid-callback preemption when the awaken lands,
// PollExecution drops the poll. The deferred re-drive runs with trans == nullptr, so step 1 is
// skipped and the awakened tx is never re-run - it would be stranded (unlike a continuation, it
// is not recoverable by a generic re-drive).
//
// The fix (Transaction::CanRunInlined): a transaction refuses to inline while the shard has any
// blocked transactions. The tx that could preempt then runs on the shard's own queue fiber, so a
// concurrent awaken's poll queues behind it instead of racing it and being dropped.
//
// Roles:
//   BL: single-shard blocking tx on key "x" (shard 0). Schedules, then suspends via
//       WaitOnWatch; after being awakened it runs an action hop.
//   Z:  single-shard tx on key "a" (shard 0). Its concluding hop parks while holding
//       running_tx_, simulating a snapshot/journal preemption. Without the fix it would run
//       inline and drop BL's awaken poll; with the fix it is forced non-inline.
TEST_F(TransactionTest, AwakenedPollNotDroppedWhenBlockedTxPresent) {
  ASSERT_EQ(0u, Shard(kShard0Key, shard_set->size()));
  ASSERT_EQ(0u, Shard(kShard0AltKey, shard_set->size()));

  static CommandId cid_bl{"tx_test_bl", 0, -1, 1, -1, acl::NONE};
  static CommandId cid_z{"tx_test_z", 0, -1, 1, -1, acl::NONE};

  auto tx_bl = MakeTx(&cid_bl, {kShard0Key});
  auto tx_z = MakeTx(&cid_z, {kShard0AltKey});

  auto ready_checker = [](EngineShard*, const DbContext&, std::string_view) {
    return KeyReadyResult::kReady;
  };

  // Phase 1: BL schedules a first hop, then suspends watching key "x".
  facade::ConnectionContext bl_cntx{nullptr};
  fb2::Done bl_done;
  auto fb_bl = pp_->at(1)->LaunchFiber([&] {
    tx_bl->Execute(Noop, false);  // schedule + first (non-concluding) hop -> stays scheduled
    std::string key = kShard0Key;
    auto tp = Transaction::time_point::max();
    OpStatus st = tx_bl->WaitOnWatch(tp, std::string_view{key}, ready_checker, &bl_cntx);
    ASSERT_EQ(OpStatus::OK, st);
    tx_bl->Execute(Noop, true);  // action hop after wakeup
    bl_done.Notify();
  });

  // Wait until BL is parked inside the blocking barrier (suspended, off the txq).
  ASSERT_TRUE(AwaitOnShard(0, [&] {
    return (tx_bl->DEBUG_GetLocalMask(0) & Transaction::WAS_SUSPENDED) != 0;
  })) << "BL never suspended";

  // Phase 2: try to drive Z inline on shard 0. Because BL is blocked on the shard, the fix
  // forces Z non-inline, so Z runs on the shard's queue fiber; its single concluding hop parks
  // there while holding running_tx_ (Z is not a continuation, so it doesn't block the awaken).
  auto z = ParkHoldingRunningTx(0, tx_z.get());
  ASSERT_TRUE(z->WaitParked()) << "Z's concluding hop never parked";

  // Phase 3: awaken BL on shard 0 while Z holds running_tx_. NotifyPending closes BL's
  // blocking barrier -> BL's coordinator wakes and dispatches its action hop poll to shard 0.
  // Since Z runs on the shard's own queue fiber (not inline), BL's poll queues behind it
  // instead of racing it; without the fix Z would inline and the poll would be dropped.
  OnShard(0, [&] {
    auto* bc = namespaces->GetDefaultNamespace().GetBlockingController(0);
    ASSERT_TRUE(bc != nullptr);
    bc->Awaken(0, kShard0Key);
    bc->NotifyPending();
  });

  // Give BL's coordinator time to wake and dispatch its action poll.
  Quiesce(50ms);

  // Phase 4: release Z. Its hop concludes and clears running_tx_ on shard 0; the shard fiber
  // then processes BL's queued awaken poll.
  z->ReleaseAndJoin();

  // Phase 5: BL's action hop completes. Without the fix, an inlined Z would have dropped the
  // awaken poll and BL would be stranded (a trans==nullptr re-drive cannot re-run an AWAKED_Q).
  ASSERT_TRUE(bl_done.WaitFor(5s))
      << "awakened BL was stranded: its PollExecution on shard 0 was never run";

  fb_bl.Join();
}

// Verifies Task 2.1 of issue #7458: an uncontended, concluding single-shard transaction with an
// empty tx-queue and no in-flight callback on the shard runs inline without ever registering an
// intent lock. If the old (always-Acquire) behavior were still in place, the key would appear
// locked (CheckLock would return false) from inside the callback itself.
TEST_F(TransactionTest, OptimisticFastPathSkipsLockTable) {
  ASSERT_EQ(0u, Shard("a", shard_set->size()));

  static CommandId cid{"tx_test_fastpath", 0, -1, 1, -1, acl::NONE};
  auto tx = MakeTx(&cid, {"a"});

  bool lock_free_during_cb = false;
  OnShard(1, [&] {
    tx->Execute(
        [&](Transaction* t, EngineShard* shard) {
          lock_free_during_cb =
              t->GetDbSlice(shard->shard_id()).CheckLock(IntentLock::EXCLUSIVE, 0, "a");
          return OpStatus::OK;
        },
        true);
  });

  EXPECT_TRUE(lock_free_during_cb)
      << "fast path should run inline without ever registering an intent lock";
}

// NO_KEY_TRANSACTIONAL commands have no fingerprints. Like Acquire and Release, IsLockFree must not
// access their DB, which might not be active.
TEST_F(TransactionTest, IsLockFreeWithoutKeys) {
  OnShard(0, [] {
    DbSlice& db_slice = namespaces->GetDefaultNamespace().GetDbSlice(0);
    db_slice.ActivateDb(3);  // leaves DB 2 inactive
    ASSERT_FALSE(db_slice.IsDbValid(2));
    EXPECT_TRUE(db_slice.IsLockFree(IntentLock::EXCLUSIVE, KeyLockArgs{.db_index = 2, .fps = {}}));
  });
}

// Verifies Tasks 2.2/2.3/2.4 of issue #7458: while a transaction (Z) is mid-callback (running_tx_
// set, simulating a preemption) and never registered a real lock for its own key (fast path), a
// new *conflicting* transaction (W) scheduling on the same shard must lazily register Z's lock on
// its behalf, see the conflict, and queue behind it (not run out of order). Once Z concludes, it
// must release the lazily-registered lock (no leak), and W must then run.
TEST_F(TransactionTest, LazyLockConflictingKey) {
  ASSERT_EQ(0u, Shard("a", shard_set->size()));

  static CommandId cid_z{"tx_test_lz_z", 0, -1, 1, -1, acl::NONE};
  static CommandId cid_w{"tx_test_lz_w", 0, -1, 1, -1, acl::NONE};

  auto tx_z = MakeTx(&cid_z, {"a"});
  auto tx_w = MakeTx(&cid_w, {"a"});  // same key -> conflicts with Z

  // Phase 1: park Z mid-callback on shard 0, holding running_tx_. Z is the very first scheduling
  // attempt on an empty, uncontended shard, so it takes the fast path and never registers a lock.
  auto z = ParkHoldingRunningTx(0, tx_z.get());
  ASSERT_TRUE(z->WaitParked()) << "Z's concluding hop never parked";

  ASSERT_TRUE(OnShard(0, [&] {
    return tx_z->GetDbSlice(0).CheckLock(IntentLock::EXCLUSIVE, 0, "a");
  })) << "Z should not have registered a lock while merely parked, absent a rival scheduler";

  // Phase 2: schedule W on the same key from another thread. Because running_tx_ == Z on shard 0,
  // W must lazily register Z's lock before checking its own -> sees a conflict -> queues instead
  // of racing Z's still in-flight callback.
  std::atomic_bool w_ran{false};
  fb2::Done w_done;
  auto fb_w = pp_->at(1)->LaunchFiber([&] {
    tx_w->Execute(
        [&](Transaction*, EngineShard*) {
          w_ran.store(true, memory_order_relaxed);
          return OpStatus::OK;
        },
        true);
    w_done.Notify();
  });

  // Wait until W's scheduling attempt has landed on shard 0 and queued.
  ASSERT_TRUE(AwaitOnShard(0, [&] { return tx_w->DEBUG_GetTxqPosInShard(0) != TxQueue::kEnd; }))
      << "W was never scheduled (queued) on shard 0";

  EXPECT_FALSE(w_ran.load(memory_order_relaxed))
      << "W ran out of order while Z was still mid-callback";
  EXPECT_FALSE(tx_w->DEBUG_GetLocalMask(0) & Transaction::OUT_OF_ORDER)
      << "W should not be marked OUT_OF_ORDER: it conflicts with Z's (lazily locked) key";

  // Z's lock must now be visible: W's scheduling lazily registered it on Z's behalf.
  ASSERT_FALSE(OnShard(0, [&] {
    return tx_z->GetDbSlice(0).CheckLock(IntentLock::EXCLUSIVE, 0, "a");
  })) << "Z's key lock was not lazily registered while it was mid-callback";

  // Phase 3: release Z. Its callback concludes, and because its lock was lazily registered by W,
  // it must release it (Task 2.4) instead of leaking it. This also drains the deferred poll so W
  // finally runs.
  z->ReleaseAndJoin();

  ASSERT_TRUE(w_done.WaitFor(5s)) << "W was never run after Z concluded";
  EXPECT_TRUE(w_ran.load(memory_order_relaxed));

  ASSERT_TRUE(OnShard(0, [&] {
    return tx_z->GetDbSlice(0).CheckLock(IntentLock::EXCLUSIVE, 0, "a");
  })) << "lock leaked: still registered after both Z and W concluded";

  fb_w.Join();
}

// Companion to LazyLockConflictingKey: a transaction (V) scheduling on a *disjoint* key while Z is
// mid-callback must still see Z's lazily-registered lock (so the table stays accurate), but since
// its own key doesn't overlap, it must be marked OUT_OF_ORDER rather than forced into strict
// queue order. It only actually executes once Z concludes and releases running_tx_, since at most
// one callback may run per shard at a time.
TEST_F(TransactionTest, LazyLockDisjointKeyMarkedOutOfOrder) {
  ASSERT_EQ(0u, Shard(kShard0AltKey, shard_set->size()));
  ASSERT_EQ(0u, Shard(kShard0Key, shard_set->size()));

  static CommandId cid_z{"tx_test_lz2_z", 0, -1, 1, -1, acl::NONE};
  static CommandId cid_v{"tx_test_lz2_v", 0, -1, 1, -1, acl::NONE};

  auto tx_z = MakeTx(&cid_z, {kShard0AltKey});
  auto tx_v = MakeTx(&cid_v, {kShard0Key});  // disjoint key, same shard

  auto z = ParkHoldingRunningTx(0, tx_z.get());
  ASSERT_TRUE(z->WaitParked()) << "Z's concluding hop never parked";

  fb2::Done v_done;
  auto fb_v = pp_->at(1)->LaunchFiber([&] {
    tx_v->Execute(Noop, true);
    v_done.Notify();
  });

  ASSERT_TRUE(AwaitOnShard(0, [&] { return tx_v->DEBUG_GetTxqPosInShard(0) != TxQueue::kEnd; }))
      << "V was never scheduled (queued) on shard 0";

  EXPECT_TRUE(tx_v->DEBUG_GetLocalMask(0) & Transaction::OUT_OF_ORDER)
      << "V should be marked OUT_OF_ORDER: its key is disjoint from Z's";

  z->ReleaseAndJoin();

  ASSERT_TRUE(v_done.WaitFor(5s)) << "V was never run after Z concluded";
  fb_v.Join();
}

TEST_F(TransactionTest, DeferredOutOfOrderPollBypassesContinuation) {
  static CommandId cid{"tx_test_ooo", 0, -1, 1, -1, acl::NONE};
  auto continuation = MakeTx(&cid, {kShard0Key, kShard2Key});
  auto holder = MakeTx(&cid, {kShard0AltKey});
  vector<string> keys;
  for (unsigned i = 0; keys.size() < 2; ++i) {
    string key = "disjoint" + to_string(i);
    if (Shard(key, shard_set->size()) == 0)
      keys.push_back(key);
  }
  auto first = MakeTx(&cid, {keys[0]});
  auto second = MakeTx(&cid, {keys[1]});

  OnShard(1, [&] { continuation->Execute(Noop, false); });
  auto parked = ParkHoldingRunningTx(0, holder.get());
  ASSERT_TRUE(parked->WaitParked());

  // A generic repoll cannot get past the continuation, even though the keys are unlocked.
  vector<Transaction*> order;
  auto record = [&](Transaction* tx, EngineShard*) {
    order.push_back(tx);
    return OpStatus::OK;
  };
  auto a = pp_->at(1)->LaunchFiber([&] { first->Execute(record, true); });
  EXPECT_TRUE(PollDropped(first.get(), 0, 1));

  // Replay runs the continuation first, unlinking its poll from between the two disjoint hops.
  auto middle = pp_->at(1)->LaunchFiber([&] { continuation->Execute(Noop, false); });
  EXPECT_TRUE(PollDropped(continuation.get(), 0, 1));
  auto b = pp_->at(1)->LaunchFiber([&] { second->Execute(record, true); });
  EXPECT_TRUE(PollDropped(second.get(), 0, 1));

  OnShard(0, [&] { EngineShard::tlocal()->PollExecution("duplicate", first.get()); });
  parked->ReleaseAndJoin();
  middle.Join();
  OnShard(0, [&] {
    EXPECT_EQ(EngineShard::tlocal()->GetContTx(), continuation.get());
    EXPECT_THAT(order, ElementsAre(first.get(), second.get()));
    for (const auto& key : keys)
      EXPECT_TRUE(first->GetDbSlice(0).CheckLock(IntentLock::EXCLUSIVE, 0, key));
  });

  OnShard(1, [&] { continuation->Execute(Noop, true); });
  a.Join();
  b.Join();
}

TEST_F(TransactionTest, QueueScanRetiresDeferredPollsBeforeReuse) {
  static CommandId read{"tx_test_read", CO::READONLY, -1, 1, -1, acl::NONE};
  static CommandId exec{"EXEC", 0, -1, 1, -1, acl::NONE};
  auto holder = MakeTx(&read, {kShard0AltKey});
  auto trigger = MakeTx(&read, {kShard0Key});
  auto continuation = MakeTx(&read, {kShard0Key});
  auto older = MakeTx(&read, {kShard0Key});
  boost::intrusive_ptr<Transaction> reused(new Transaction(&exec));
  reused->StartMultiNonAtomic(Transaction::SHARD_LOCAL);
  string_view args[] = {kShard0Key};

  auto parked = ParkHoldingRunningTx(0, holder.get());
  ASSERT_TRUE(parked->WaitParked());

  // All reads can run out of order. Replaying the first poll will also run the following
  // reads via the regular queue, before the replay loop reaches their deferred polls.
  auto submit = [&](Transaction* tx, Transaction::RunnableType cb) {
    OnShard(0, [&] {
      if (tx == reused.get()) {
        tx->MultiSwitchCmd(&read);
        ASSERT_EQ(tx->InitByArgs(&namespaces->GetDefaultNamespace(), 0, CmdArgList{args}),
                  OpStatus::OK);
      }
      tx->SingleHopAsync(cb);
    });
    EXPECT_TRUE(PollDropped(tx, 0, 0));
  };

  // Observe the lifetimes of both the poll that starts replay and the reads it picks up.
  auto live = make_shared<int>();
  auto queued = MakeTx(&read, {kShard0Key});
  for (auto* tx : {trigger.get(), queued.get()})
    tx->SetTrackingCallback([live](Transaction*) {});
  submit(trigger.get(), Noop);
  submit(queued.get(), Noop);
  submit(reused.get(), Noop);

  fb2::Done entered, resume;
  auto cont = pp_->at(1)->LaunchFiber([&] {
    continuation->Execute(
        [&](Transaction*, EngineShard*) {
          entered.Notify();
          resume.Wait();
          return OpStatus::OK;
        },
        false);
  });
  EXPECT_TRUE(PollDropped(continuation.get(), 0, 1));
  parked->release.Notify();
  ASSERT_TRUE(entered.WaitFor(5s));
  trigger.reset();
  queued.reset();
  EXPECT_EQ(live.use_count(), 1);

  // The squasher can already reuse its transaction while the scan is parked. The new
  // command must queue behind the older poll instead of inheriting the first command's place.
  vector<Transaction*> order;
  auto record = [&](Transaction* tx, EngineShard*) {
    order.push_back(tx);
    return OpStatus::OK;
  };
  submit(older.get(), record);
  submit(reused.get(), record);
  resume.Notify();
  parked->fiber.Join();
  cont.Join();
  EXPECT_THAT(order, ElementsAre(older.get(), reused.get()));
  OnShard(1, [&] { continuation->Execute(Noop, true); });
}

// Same as LazyLockDisjointKeyMarkedOutOfOrder, but Z is driven by SingleHopAsync (async squashed
// commands, used when tiering is on) instead of Execute. Z runs optimistically inline and parks
// while holding running_tx_ (like a snapshot OnChange waiting for tiered reads), so V's poll on
// shard 0 is deferred via needs_repoll_. Once Z concludes, SingleHopAsync must re-drive that poll,
// otherwise V is stranded in the tx queue until an unrelated transaction polls shard 0.
TEST_F(TransactionTest, SingleHopAsyncDrainsDeferredPoll) {
  ASSERT_EQ(0u, Shard("a", shard_set->size()));
  ASSERT_EQ(0u, Shard("x", shard_set->size()));

  static CommandId cid_z{"tx_test_async_z", 0, -1, 1, -1, acl::NONE};
  static CommandId cid_v{"tx_test_async_v", 0, -1, 1, -1, acl::NONE};

  auto tx_z = MakeTx(&cid_z, {"a"});
  auto tx_v = MakeTx(&cid_v, {"x"});  // disjoint key, same shard

  // Phase 1: Z's async hop runs inline on shard 0's thread and parks holding running_tx_.
  InlineHold z;
  z.fiber = pp_->at(0)->LaunchFiber([&] {
    tx_z->SingleHopAsync([&](Transaction*, EngineShard*) {
      z.parked.Notify();
      z.release.Wait();  // running_tx_ == Z while parked here
      return OpStatus::OK;
    });
  });
  ASSERT_TRUE(z.WaitParked()) << "Z's async hop never parked";

  // Phase 2: V schedules on shard 0 from another thread. It is queued behind Z and its poll is
  // deferred because Z holds running_tx_.
  fb2::Done v_done;
  auto fb_v = pp_->at(1)->LaunchFiber([&] {
    tx_v->Execute(Noop, true);
    v_done.Notify();
  });

  ASSERT_TRUE(AwaitOnShard(0, [&] { return tx_v->DEBUG_GetTxqPosInShard(0) != TxQueue::kEnd; }))
      << "V was never scheduled (queued) on shard 0";
  Quiesce(50ms);  // let V's poll land on shard 0 and be deferred

  // Phase 3: release Z. Its optimistic async hop concludes and must drain the deferred poll.
  z.ReleaseAndJoin();
  EXPECT_TRUE(tx_z->DEBUG_GetLocalMask(0) & Transaction::OPTIMISTIC_EXECUTION)
      << "Z was expected to run optimistically during scheduling";

  bool v_ran = v_done.WaitFor(5s);
  if (!v_ran)  // unstick V so the test fails instead of hanging
    OnShard(0, [] { EngineShard::tlocal()->PollExecution("test_unstick", nullptr); });
  fb_v.Join();
  ASSERT_TRUE(v_ran) << "V was stranded: the poll deferred by Z's async hop was never replayed";
}

// T is blocked on shards 0 and 2 and woken on shard 2. Its action hop poll on shard 0 is dropped
// while X, run by a drain on a connection fiber, holds running_tx_. A repoll without trans does
// not reach T, so the drain must replay the poll with T.
TEST_F(TransactionTest, BlockedTxPollDroppedDuringReplay) {
  ASSERT_EQ(0u, Shard("a", shard_set->size()));
  ASSERT_EQ(0u, Shard("x", shard_set->size()));
  ASSERT_EQ(2u, Shard("z", shard_set->size()));

  static CommandId cid_t{"tx_test_rp_t", 0, -1, 1, -1, acl::NONE};
  static CommandId cid_h{"tx_test_rp_h", 0, -1, 1, -1, acl::NONE};
  static CommandId cid_x{"tx_test_rp_x", 0, -1, 1, -1, acl::NONE};

  auto tx_t = MakeTx(&cid_t, {"x", "z"});
  auto tx_h = MakeTx(&cid_h, {"a"});
  auto tx_x = MakeTx(&cid_x, {"a"});

  // T: first hop, then it watches once t_watch fires, then its action hop.
  fb2::Done t_first_hop, t_watch, t_done;
  auto fb_t = pp_->at(1)->LaunchFiber([&] {
    tx_t->Execute(Noop, false);
    t_first_hop.Notify();
    t_watch.Wait();
    auto ready = [](EngineShard*, const DbContext&, std::string_view) {
      return KeyReadyResult::kReady;
    };
    facade::ConnectionContext cntx{nullptr};
    auto tp = Transaction::time_point::max();
    ASSERT_EQ(OpStatus::OK, tx_t->WaitOnWatch(tp, Transaction::kShardArgs, ready, &cntx));
    tx_t->Execute(Noop, true);
    t_done.Notify();
  });
  ASSERT_TRUE(t_first_hop.WaitFor(5s));

  // H parks inline holding running_tx_: the polls of T's watch hop and X's first hop drop.
  auto h = ParkHoldingRunningTx(0, tx_h.get());
  ASSERT_TRUE(h->WaitParked());
  t_watch.Notify();
  ASSERT_TRUE(PollDropped(tx_t.get(), 0, 1));

  fb2::Done x_parked, x_release, x_last;
  auto fb_x = pp_->at(1)->LaunchFiber([&] {
    tx_x->Execute(
        [&](Transaction*, EngineShard*) {
          x_parked.Notify();
          x_release.Wait();
          return OpStatus::OK;
        },
        false);
    x_last.Wait();
    tx_x->Execute(Noop, true);
  });
  ASSERT_TRUE(PollDropped(tx_x.get(), 0, 1));

  // H's drain runs T's watch hop and parks X. T's action hop poll drops and X stays the
  // continuation.
  h->release.Notify();
  ASSERT_TRUE(x_parked.WaitFor(5s));
  OnShard(2, [] {
    auto* bc = namespaces->GetDefaultNamespace().GetBlockingController(2);
    bc->Awaken(0, "z");
    bc->NotifyPending();
  });
  ASSERT_TRUE(PollDropped(tx_t.get(), 0, 1));
  x_release.Notify();
  h->fiber.Join();

  bool t_ran = t_done.WaitFor(5s);
  if (!t_ran)  // unstick T so the test fails instead of hanging
    shard_set->Await(0, [&] { EngineShard::tlocal()->PollExecution("test_unstick", tx_t.get()); });
  fb_t.Join();
  EXPECT_TRUE(t_ran) << "T was stranded on shard 0";
  x_last.Notify();
  fb_x.Join();
}

// T is blocked on shard 0 and woken there, but its action hop poll is dropped because a fiber
// other than the shard queue fiber holds running_tx_, e.g. a drain replaying another blocked
// transaction. The holder's drain must replay the poll with T. Until T runs, its shard's
// HasAwakedTransaction() also stops the tx queue.
TEST_F(TransactionTest, AwakenedTxPollDroppedWhileRunning) {
  ASSERT_EQ(0u, Shard("x", shard_set->size()));

  static CommandId cid_t{"tx_test_aw_t", 0, -1, 1, -1, acl::NONE};
  static CommandId cid_h{"tx_test_aw_h", 0, -1, 1, -1, acl::NONE};

  auto tx_t = MakeTx(&cid_t, {"x"});
  auto tx_h = MakeTx(&cid_h, {"a"});  // only stands for the holder of running_tx_

  fb2::Done t_done;
  auto fb_t = pp_->at(1)->LaunchFiber([&] {
    tx_t->Execute(Noop, false);
    auto ready = [](EngineShard*, const DbContext&, std::string_view) {
      return KeyReadyResult::kReady;
    };
    facade::ConnectionContext cntx{nullptr};
    auto tp = Transaction::time_point::max();
    ASSERT_EQ(OpStatus::OK, tx_t->WaitOnWatch(tp, Transaction::kShardArgs, ready, &cntx));
    tx_t->Execute(Noop, true);
    t_done.Notify();
  });

  auto blocking_controller = [] {
    return namespaces->GetDefaultNamespace().GetBlockingController(0);
  };
  ASSERT_TRUE(AwaitOnShard(0, [&] {
    auto* bc = blocking_controller();
    return bc && bc->HasBlockedTransactions();
  }));

  // Wake T, then hold running_tx_ from this fiber before T's action hop poll runs.
  OnShard(0, [&] {
    auto* bc = blocking_controller();
    bc->Awaken(0, "x");
    bc->NotifyPending();
    EngineShard::tlocal()->set_running_tx(tx_h.get());
  });
  ASSERT_TRUE(PollDropped(tx_t.get(), 0, 1));

  // Release running_tx_ and drain, as a holder off the shard queue does when done.
  OnShard(0, [] {
    EngineShard* shard = EngineShard::tlocal();
    shard->set_running_tx(nullptr);
    shard->PollExecutionIfDeferred();
  });

  bool t_ran = t_done.WaitFor(5s);
  if (!t_ran)  // unstick T so the test fails instead of hanging
    shard_set->Await(0, [&] { EngineShard::tlocal()->PollExecution("test_unstick", tx_t.get()); });
  fb_t.Join();
  EXPECT_TRUE(t_ran) << "T awakened on shard 0 was stranded";
}

// Conflicting multi-shard transactions must execute in the same order on all shared shards.
// Keep T0 open as a continuation on shard 2 so disjoint transactions run out of order there.
// Stall T1 (shards 0, 1, 2) on shard 1 after it queues on shard 0, letting T2 (shards 0, 2)
// queue behind T1 on shard 0 and finish out of order on shard 2 before T1 arrives there.
// Since T2 already ran on shard 2, T1 is rejected there and retries after T2.
TEST_F(TransactionTest, ConflictingTxSameOrderXShards) {
  constexpr char kShard1Key[] = "c";
  constexpr char kShard2AltKey[] = "b";
  ASSERT_EQ(1u, Shard(kShard1Key, shard_set->size()));
  ASSERT_EQ(2u, Shard(kShard2AltKey, shard_set->size()));

  static CommandId cid{"tx_test_order", 0, -1, 1, -1, acl::NONE};
  auto t0 = MakeTx(&cid, {kShard2AltKey});
  auto t1 = MakeTx(&cid, {kShard0Key, kShard1Key, kShard2Key});
  auto t2 = MakeTx(&cid, {kShard0Key, kShard2Key});

  string order_of_tx[kNumThreads];
  auto recorder = [&](Transaction* tx, EngineShard* shard) {
    order_of_tx[shard->shard_id()] += tx == t1.get() ? '1' : '2';
    return OpStatus::OK;
  };

  OnShard(2, [&] { t0->Execute(Noop, false); });

  fb2::Fiber t1_fiber, t2_fiber;

  // Fill shard 1's task queue from its consumer fiber so T1 blocks in Add(1, ...).
  shard_set->Await(1, [&] {
    while (EngineShard::tlocal()->GetFiberQueue()->TryAdd([] {})) {
    }

    t1_fiber = pp_->at(0)->LaunchFiber([&] { t1->Execute(recorder, true); });
    EXPECT_TRUE(AwaitOnShard(0, [&] { return t1->DEBUG_GetTxqPosInShard(0) != TxQueue::kEnd; }))
        << "T1 was never scheduled on shard 0";
    EXPECT_EQ(OnShard(2, [&] { return t1->DEBUG_GetTxqPosInShard(2); }), TxQueue::kEnd)
        << "T1 was not held up before shard 2";

    t2_fiber = pp_->at(0)->LaunchFiber([&] { t2->Execute(recorder, true); });
    EXPECT_TRUE(AwaitOnShard(2, [&] { return order_of_tx[2] == "2"; }))
        << "T2 did not run out of order on shard 2";
  });

  t1_fiber.Join();
  t2_fiber.Join();
  OnShard(2, [&] { t0->Conclude(); });

  EXPECT_EQ(order_of_tx[0], "21");
  EXPECT_EQ(order_of_tx[1], "1");
  EXPECT_EQ(order_of_tx[2], "21");
}

// Verify optimistic distributed reads see a consistent snapshot around shard-local writes.
// R1 (shards 0, 1, 2) reads shard 0 and stalls on shard 1. When local writes are enabled, we
// run w0 (shard 0), R2 (shards 0, 2), and w2 (shard 2); R1 can no longer serialize before R2
// on shard 2, so it must retry and observe both writes. Without local writes, R1 runs once.
TEST_F(TransactionTest, DistributedReadsWithLocalWrites) {
  constexpr char kShard1Key[] = "c";
  ASSERT_EQ(1u, Shard(kShard1Key, shard_set->size()));

  static CommandId read{"tx_test_opt_read", CO::READONLY | CO::IDEMPOTENT, -1, 1, -1, acl::NONE};
  static CommandId write{"tx_test_opt_write", 0, -1, 1, -1, acl::NONE};

  for (bool local_writes : {false, true}) {
    SCOPED_TRACE(local_writes);

    auto r1 = MakeTx(&read, {kShard0Key, kShard1Key, kShard2Key});
    auto r2 = MakeTx(&read, {kShard0Key, kShard2Key});
    auto w0 = MakeTx(&write, {kShard0Key});
    auto w2 = MakeTx(&write, {kShard2Key});

    unsigned version[kNumThreads] = {};
    unsigned r1_seen[kNumThreads] = {}, r1_runs[kNumThreads] = {}, r2_seen[kNumThreads] = {};

    auto write_cb = [&](Transaction*, EngineShard* shard) {
      ++version[shard->shard_id()];
      return OpStatus::OK;
    };
    auto r1_cb = [&](Transaction*, EngineShard* shard) {
      ShardId sid = shard->shard_id();
      r1_seen[sid] = version[sid];
      ++r1_runs[sid];
      return OpStatus::OK;
    };
    auto r2_cb = [&](Transaction*, EngineShard* shard) {
      r2_seen[shard->shard_id()] = version[shard->shard_id()];
      return OpStatus::OK;
    };

    fb2::Fiber r1_fiber;

    // Fill shard 1's task queue from its consumer fiber so R1 blocks in Add(1, ...).
    shard_set->Await(1, [&] {
      while (EngineShard::tlocal()->GetFiberQueue()->TryAdd([] {})) {
      }

      r1_fiber = pp_->at(0)->LaunchFiber([&] { r1->Execute(r1_cb, true); });
      EXPECT_TRUE(AwaitOnShard(0, [&] { return r1_runs[0] == 1; })) << "R1 never read x";

      if (local_writes)
        OnShard(0, [&] { w0->Execute(write_cb, true); });
      OnShard(2, [&] { r2->Execute(r2_cb, true); });
      if (local_writes)
        OnShard(2, [&] { w2->Execute(write_cb, true); });
    });

    r1_fiber.Join();

    const unsigned expected = local_writes ? 1 : 0;
    EXPECT_EQ(r2_seen[0], expected);
    EXPECT_EQ(r2_seen[2], 0u);
    EXPECT_EQ(r1_seen[0], expected);
    EXPECT_EQ(r1_seen[2], expected);
    EXPECT_EQ(r1_runs[0], local_writes ? 2u : 1u) << "R1 should retry only after local writes";
  }
}

TEST_F(TransactionTest, DeltaTxScopeWhenAccountingDisabled) {
  OnShard(0, [] {
    auto& resource = *static_cast<MiMemoryResource*>(EngineShard::tlocal()->memory_resource());
    ShutdownMemoryAccounting();
    {
      TxMemoryScope scope{OBJ_STRING};
      ThisFiber::Yield();
    }
    EXPECT_FALSE(MemoryAccountingEnabled());
    EXPECT_EQ(GetTypeAttributedMemory(), TypeAttributedMemory{});
    InitMemoryAccounting(resource);
  });
}

TEST_F(TransactionTest, DeltaInterleavedFibers) {
  // A tx scope yields and another fiber opens a scope while tx is suspended
  OnShard(0, [] {
    const auto mr = EngineShard::tlocal()->memory_resource();

    const auto before = GetTypeAttributedMemory();
    void* p = nullptr;
    void* q = nullptr;
    void* r = nullptr;
    void* background = nullptr;

    {
      bool other_ran = false;
      fb2::Fiber other{"other", [&] {
                         {
                           AtomicMemoryScope list_scope{OBJ_LIST};
                           q = mr->allocate(128);
                         }

                         // Only suspension tracking excludes this unattributed allocation.
                         background = mr->allocate(64);
                         other_ran = true;
                       }};
      TxMemoryScope scope_for_string{OBJ_STRING};
      p = mr->allocate(1024);

      ThisFiber::Yield();
      other.Join();
      ASSERT_TRUE(other_ran);

      AtomicMemoryScope hash_scope{OBJ_HASH};
      r = mr->allocate(512);
    }

    TypeAttributedMemory expected{};
    expected[OBJ_STRING] = 1024;
    expected[OBJ_HASH] = 512;
    expected[OBJ_LIST] = 128;
    auto delta = GetTypeAttributedMemory();
    for (size_t i = 0; i < delta.size(); ++i)
      delta[i] -= before[i];
    EXPECT_EQ(delta, expected);

    mr->deallocate(p, 1024);
    mr->deallocate(q, 128);
    mr->deallocate(r, 512);
    mr->deallocate(background, 64);
  });
}

// Measures the overhead of the transactional framework for single-key commands like GET/SET.
// Every iteration repeats what command dispatch does for such a command: allocate a transaction,
// InitByArgs and run a single concluding hop. The hop callback is empty, so only the transaction
// code is measured.
//
// BM_TxInline:      the coordinator fiber runs on the key's shard thread and the hop runs inline,
//                   i.e. the pure CPU cost of the transaction code.
// BM_TxRemoteSync:  `fibers` coordinator fibers on another thread run blocking hops, so every hop
//                   is a cross-thread round trip, like commands of non-pipelined clients.
// BM_TxRemoteAsync: a coordinator fiber on another thread issues `batch` transactions back to back
//                   with SingleHopAsync and then waits for all of them, like a pipelined connection
//                   whose commands reply asynchronously. A batch lets one wakeup of the shard queue
//                   and of the coordinator fiber serve several transactions.
// The `inline` and `optimistic` counters report the fraction of transactions that took these paths.
//
// Run with: ./transaction_test --bench --gtest_filter='-*' --benchmark_filter=BM_Tx
class TxBenchmark : public TransactionTest {
 public:
  struct Options {
    bool remote = false;       // Whether the coordinator runs on another thread than the shard.
    unsigned fibers = 1;       // Number of coordinator fibers issuing transactions concurrently.
    unsigned async_batch = 0;  // 0 for blocking hops, otherwise the SingleHopAsync batch size.
  };

  TxBenchmark();

  ~TxBenchmark() override {
    TearDown();
  }

  void TestBody() override {
  }

  void Run(const Options& opts, benchmark::State& state);

 private:
  static constexpr ShardId kShard = 0;  // Owns all the benchmark keys.

  // Matches the number of tasks the shard queue consumer drains per wakeup, and stays well below
  // the shard queue capacity, so issuing a batch never blocks on a full queue.
  static constexpr size_t kMaxAsyncBatch = 16;

  struct PathStats {
    uint64_t inline_runs;      // Transactions that ran inline on the coordinator thread.
    uint64_t optimistic_runs;  // Transactions that ran on kShard while being scheduled.
  };

  PathStats ReadPathStats(unsigned coordinator);

  // Runs the benchmark loop, issuing transactions from `num_fibers` fibers on the current thread.
  void RunCoordinators(unsigned num_fibers, unsigned async_batch, benchmark::State& state);

  // Runs a transaction with a single empty hop on `key`, like a GET or a SET.
  void RunTx(string_view key);

  // Issues `count` such transactions on consecutive keys starting at index `first` without
  // waiting, then waits for all of them.
  void RunAsyncBatch(size_t first, size_t count);

  // A minimal SET-like command with a single key at a fixed position.
  CommandId cid_{"BENCH_SET", CO::JOURNALED | CO::DENYOOM, -3, 1, 1, acl::NONE};
  Namespace* ns_ = nullptr;
  vector<string> keys_;
};

TxBenchmark::TxBenchmark() {
  SetUpTestSuite();
#ifdef __linux__
  StartShards(absl::GetFlag(FLAGS_force_epoll) ? fb2::Pool::Epoll(kNumThreads)
                                               : fb2::Pool::IOUring(16, kNumThreads));
#else
  StartShards(fb2::Pool::Epoll(kNumThreads));
#endif

  // Make it a string family command (see kFamilyToType in command_registry.cc), so that
  // RunCallback does the same memory accounting as for real string commands.
  constexpr size_t kStringFamily = 4;
  CHECK_EQ(TypeForFamily(kStringFamily), int(OBJ_STRING));
  cid_.SetFamily(kStringFamily);

  ns_ = &namespaces->GetDefaultNamespace();
  for (unsigned i = 0; keys_.size() < 1024; ++i) {
    string key = absl::StrCat("key:", i);
    if (Shard(key, shard_set->size()) == kShard)
      keys_.push_back(std::move(key));
  }
}

void TxBenchmark::Run(const Options& opts, benchmark::State& state) {
  const unsigned coordinator = opts.remote ? kShard + 1 : kShard;
  CHECK_LE(opts.async_batch, kMaxAsyncBatch);

  const PathStats before = ReadPathStats(coordinator);
  OnShard(coordinator, [&] { RunCoordinators(opts.fibers, opts.async_batch, state); });
  const PathStats after = ReadPathStats(coordinator);

  const double iterations = state.iterations();
  state.SetItemsProcessed(state.iterations());
  state.counters["inline"] = (after.inline_runs - before.inline_runs) / iterations;
  state.counters["optimistic"] = (after.optimistic_runs - before.optimistic_runs) / iterations;
}

TxBenchmark::PathStats TxBenchmark::ReadPathStats(unsigned coordinator) {
  PathStats stats;
  stats.inline_runs =
      OnShard(coordinator, [] { return ServerState::tlocal()->stats.tx_inline_runs; });
  stats.optimistic_runs =
      OnShard(kShard, [] { return EngineShard::tlocal()->stats().tx_optimistic_total; });
  return stats;
}

void TxBenchmark::RunCoordinators(unsigned num_fibers, unsigned async_batch,
                                  benchmark::State& state) {
  // All iterations form a single batch, so the fibers are launched once and share the budget.
  // They run on the same thread, so `next` needs no synchronization.
  const size_t total = state.max_iterations;
  size_t next = 0;
  vector<fb2::Fiber> fibers(num_fibers);
  while (state.KeepRunningBatch(total)) {  // Runs once, the second call stops the timer.
    for (auto& fb : fibers) {
      fb = fb2::Fiber("coordinator", [&] {
        while (next < total) {
          if (async_batch == 0) {
            RunTx(keys_[next++ % keys_.size()]);
            continue;
          }

          // Claim the range before running it, because waiting lets the other fibers advance.
          const size_t first = next;
          const size_t count = std::min<size_t>(async_batch, total - first);
          next += count;
          RunAsyncBatch(first, count);
        }
      });
    }
    for (auto& fb : fibers)
      fb.Join();
  }
}

void TxBenchmark::RunTx(string_view key) {
  string_view args[] = {key, "value"};
  boost::intrusive_ptr<Transaction> tx(new Transaction{&cid_});
  tx->InitByArgs(ns_, 0, CmdArgList{args});
  tx->ScheduleSingleHop(Noop);
}

void TxBenchmark::RunAsyncBatch(size_t first, size_t count) {
  // A transaction references its arguments until its hop finishes.
  string_view args[kMaxAsyncBatch][2];
  boost::intrusive_ptr<Transaction> txs[kMaxAsyncBatch];

  for (size_t i = 0; i < count; ++i) {
    args[i][0] = keys_[(first + i) % keys_.size()];
    args[i][1] = "value";
    txs[i] = new Transaction{&cid_};
    txs[i]->InitByArgs(ns_, 0, CmdArgList{args[i]});
    txs[i]->SingleHopAsync(Noop);
  }

  for (size_t i = 0; i < count; ++i)
    txs[i]->Blocker()->Wait();
}

static void BM_TxInline(benchmark::State& state) {
  TxBenchmark bench;
  bench.Run({}, state);
}
BENCHMARK(BM_TxInline)->MeasureProcessCPUTime()->UseRealTime();

static void BM_TxRemoteSync(benchmark::State& state) {
  TxBenchmark bench;
  bench.Run({.remote = true, .fibers = unsigned(state.range(0))}, state);
}
BENCHMARK(BM_TxRemoteSync)
    ->ArgName("fibers")
    ->Arg(1)
    ->Arg(16)
    ->MeasureProcessCPUTime()
    ->UseRealTime();

static void BM_TxRemoteAsync(benchmark::State& state) {
  TxBenchmark bench;
  bench.Run({.remote = true, .async_batch = unsigned(state.range(0))}, state);
}
BENCHMARK(BM_TxRemoteAsync)
    ->ArgName("batch")
    ->Arg(1)
    ->Arg(16)
    ->MeasureProcessCPUTime()
    ->UseRealTime();

}  // namespace dfly
