// Copyright 2022, Roman Gershman.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/tiered_storage.h"

#include <absl/strings/str_cat.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include "absl/flags/internal/flag.h"
#include "absl/flags/reflection.h"
#include "base/flags.h"
#include "base/logging.h"
#include "facade/facade_test.h"
#include "server/db_slice.h"
#include "server/engine_shard_set.h"
#include "server/namespaces.h"
#include "server/server_state.h"
#ifdef WITH_SEARCH
#include "server/search/doc_index.h"
#endif
#include "core/detail/listpack_wrap.h"
#include "core/memory_accounting.h"
#include "server/test_utils.h"
#include "server/tiering/decoders.h"
#include "strings/human_readable.h"
#include "util/fibers/fibers.h"

extern "C" {
#include "redis/zmalloc.h"
}

using namespace std;
using namespace testing;
using namespace util;

ABSL_DECLARE_FLAG(bool, force_epoll);
ABSL_DECLARE_FLAG(bool, enable_heartbeat_eviction);
ABSL_DECLARE_FLAG(double, eviction_memory_budget_threshold);
ABSL_DECLARE_FLAG(bool, enable_scope_based_mem_track);
ABSL_DECLARE_FLAG(string, tiered_prefix);
ABSL_DECLARE_FLAG(float, tiered_offload_threshold);
ABSL_DECLARE_FLAG(float, tiered_upload_threshold);
ABSL_DECLARE_FLAG(strings::MemoryBytesFlag, tiered_max_pending_bytes);
ABSL_DECLARE_FLAG(strings::MemoryBytesFlag, tiered_max_file_size);
ABSL_DECLARE_FLAG(bool, tiered_experimental_cooling);
ABSL_DECLARE_FLAG(uint32_t, tiered_offload_scan_budget_us);
ABSL_DECLARE_FLAG(uint64_t, registered_buffer_size);
ABSL_DECLARE_FLAG(bool, tiered_experimental_hash_support);
ABSL_DECLARE_FLAG(bool, tiered_experimental_list_support);
ABSL_DECLARE_FLAG(unsigned, list_tiering_threshold);
ABSL_DECLARE_FLAG(bool, serialization_tagged_chunks);
ABSL_DECLARE_FLAG(int32_t, list_max_listpack_size);

namespace dfly {

using absl::GetFlag;
using absl::SetFlag;

string BuildString(size_t len, char c = 'A') {
  return string(len, c);
}

class TieredStorageTest : public BaseFamilyTest {
 protected:
  TieredStorageTest() {
    num_threads_ = 1;
  }

  void SetUp() override {
    if (GetFlag(FLAGS_force_epoll)) {
      LOG(WARNING) << "Can't run tiered tests on EPOLL";
      exit(0);
    }

    // Disable registered buffers in half of the runs to use only small heap allocated buffers
    // to possibly catch out of bounds reads/writes with sanitizers
    if (absl::InsecureBitGen{}() % 2) {
      SetFlag(&FLAGS_registered_buffer_size, 0);
    }

    SetFlag(&FLAGS_enable_scope_based_mem_track, true);
    SetFlag(&FLAGS_tiered_max_pending_bytes, 32_MB);
    if (GetFlag(FLAGS_tiered_prefix).empty()) {
      // Suffixed with the pid so each test run gets its own directory.
      SetFlag(&FLAGS_tiered_prefix, absl::StrCat("/tmp/tiered_storage_test_", getpid()));
    }

    BaseFamilyTest::SetUp();
  }

  void UpdateFromFlags() {
    shard_set->RunBriefInParallel(
        [](EngineShard* shard) { shard->tiered_storage()->UpdateFromFlags(); });
  }

  // Disables uploads on all shards so that offloaded values will stay on disk
  void DisableUploads() {
    SetFlag(&FLAGS_tiered_upload_threshold, 1.0f);
    UpdateFromFlags();
    // The budget turns negative once the heartbeat's CacheStats() has run on every shard.
    ExpectConditionWithinTimeout([] {
      vector<int64_t> budgets(shard_set->size());
      shard_set->RunBriefInParallel([&](EngineShard* shard) {
        budgets[shard->shard_id()] = shard->tiered_storage()->UploadBudget();
      });
      return *std::ranges::max_element(budgets) < 0;
    });
  }

  // Runs a single full offloading pass on the first shard and returns the total number of values
  // stashed by all passes so far. Leaves the periodic passes disabled.
  uint64_t RunOffloadingPass() {
    // Offloading does nothing until the first heartbeat computes the memory budget
    ExpectConditionWithinTimeout([this] {
      return pp_->at(0)->AwaitBrief(
          [] { return EngineShard::tlocal()->tiered_storage()->ShouldOffload(); });
    });

    return pp_->at(0)->AwaitBrief([] {
      auto* ts = EngineShard::tlocal()->tiered_storage();
      const uint64_t visited_before = ts->GetStats().total_offloading_visited;
      SetFlag(&FLAGS_tiered_offload_scan_budget_us, 1'000'000);
      ts->UpdateFromFlags();
      ts->Heartbeat();
      SetFlag(&FLAGS_tiered_offload_scan_budget_us, 0);
      ts->UpdateFromFlags();

      auto stats = ts->GetStats();
      EXPECT_GT(stats.total_offloading_visited, visited_before);
      return stats.total_offloading_stashes;
    });
  }

  // src=[1,2] with offloaded BY weights (w_2 < w_1) and GET targets. uploads are disabled
  pair<string, string> OffloadSortOperands() {
    DisableUploads();

    string o1 = BuildString(3000, 'a'), o2 = BuildString(3000, 'b');
    Run({"RPUSH", "src", "1", "2"});
    Run({"SET", "w_1", absl::StrCat("2.5", string(2997, '0'))});
    Run({"SET", "w_2", absl::StrCat("1.5", string(2997, '0'))});
    Run({"SET", "o_1", o1});
    Run({"SET", "o_2", o2});
    ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == 4; });
    return {o1, o2};
  }

  // A single huge PFADD stays sparse and too small to offload; batch to force dense.
  void BuildDenseHll(string_view key) {
    for (int base = 0; base < 6000; base += 100) {
      vector<string> add = {"PFADD", string(key)};
      for (int i = base; i < base + 100; ++i)
        add.push_back(absl::StrCat(key, ":", i));
      Run(absl::MakeSpan(add));
    }
  }

 private:
  absl::FlagSaver flag_saver_;
};

// Test that should run with both modes of "cooling"
class LatentCoolingTSTest : public TieredStorageTest, public testing::WithParamInterface<bool> {
  void SetUp() override {
    fs.emplace();
    SetFlag(&FLAGS_tiered_experimental_cooling, GetParam());
    TieredStorageTest::SetUp();
  }

  optional<absl::FlagSaver> fs;
};

INSTANTIATE_TEST_SUITE_P(TS, LatentCoolingTSTest, testing::Values(true, false));

// Disabled cooling and all values are offloaded
class PureDiskTSTest : public TieredStorageTest {
 protected:
  // Offload "k" holding value, upload it back via mutate and expect no RAM ledger leak.
  template <typename F> void ExpectNoUploadLeak(std::string_view value, F mutate) {
    Run({"SET", "k", value});
    ExpectConditionWithinTimeout([this] { return GetMetrics().db_stats[0].tiered_entries == 1u; });

    // The first read only marks the entry as touched; the next one uploads it.
    Run({"GET", "k"});
    mutate();

    Run({"DEL", "k"});
    auto metrics = GetMetrics();
    EXPECT_EQ(metrics.db_stats[0].tiered_entries, 0u);
    EXPECT_EQ(metrics.db_stats[0].obj_memory_usage, 0u);
  }

 private:
  void SetUp() override {
    fs.emplace();
    SetFlag(&FLAGS_tiered_offload_threshold, 1.0);
    SetFlag(&FLAGS_tiered_experimental_cooling, false);
    TieredStorageTest::SetUp();
  }

  optional<absl::FlagSaver> fs;
};

// Like PureDiskTSTest but multi-threaded, so squashed async commands are
// dispatched concurrently across several shard threads.
class PureDiskTSMTTest : public TieredStorageTest {
 protected:
  PureDiskTSMTTest() {
    num_threads_ = 8;
  }

  void SetUp() override {
    fs.emplace();
    SetFlag(&FLAGS_tiered_offload_threshold, 1.0);
    SetFlag(&FLAGS_tiered_experimental_cooling, false);
    TieredStorageTest::SetUp();
  }

  optional<absl::FlagSaver> fs;
};

// Perform simple series of SET, GETSET and GET
TEST_P(LatentCoolingTSTest, SimpleGetSet) {
  absl::FlagSaver saver;
  SetFlag(&FLAGS_tiered_offload_threshold, 0.0f);  // disable offloading
  UpdateFromFlags();

  const int kMin = 256;
  const int kMax = tiering::kPageSize + 10;

  // Perform SETs
  for (size_t i = kMin; i < kMax; i++) {
    Run({"SET", absl::StrCat("k", i), BuildString(i)});
  }

  // Make sure all entries were stashed, except the one not filling a small page
  size_t stashes = 0;
  ExpectConditionWithinTimeout([this, &stashes] {
    stashes = GetMetrics().tiered_stats.total_stashes;
    return stashes >= kMax - kMin - 1;
  });

  // All entries were accounted for except that one (see comment above)
  auto metrics = GetMetrics();
  EXPECT_EQ(metrics.db_stats[0].tiered_entries, kMax - kMin - 1);
  EXPECT_LE(metrics.db_stats[0].tiered_used_bytes, (kMax - 1 + kMin) * (kMax - kMin) / 2 - 2047);

  // Perform GETSETs
  for (size_t i = kMin; i < kMax; i++) {
    auto resp = Run({"GETSET", absl::StrCat("k", i), string(i, 'B')});
    ASSERT_EQ(resp, BuildString(i)) << i;
  }

  // Perform GETs
  for (size_t i = kMin; i < kMax; i++) {
    auto resp = Run({"GET", absl::StrCat("k", i)});
    ASSERT_EQ(resp, string(i, 'B')) << i;
    Run({"GET", absl::StrCat("k", i)});  // To enforce uploads.
  }

  metrics = GetMetrics();
  EXPECT_EQ(metrics.db_stats[0].tiered_entries, 0);
  EXPECT_EQ(metrics.db_stats[0].tiered_used_bytes, 0);
}

TEST_F(TieredStorageTest, SetTieringHintSizeLimits) {
  SetTestFlag("tiered_min_value_size", "1024");
  UpdateFromFlags();

  // Use binary strings so ASCII packing doesn't change the serialized size.
  const string value(64, '\xff');
  ASSERT_EQ(Run({"SET", "tiny", value.substr(1), "TH", "COOL"}), "OK");
  ASSERT_EQ(Run({"SET", "key", value, "TH", "COLD"}), "OK");
  EXPECT_EQ(GetMetrics().tiered_stats.small_bins_filling_entries_cnt, 1u);

  // An ordinary overwrite cancels the pending stash and restores the configured minimum.
  ASSERT_EQ(Run({"SET", "key", value}), "OK");
  EXPECT_EQ(GetMetrics().tiered_stats.small_bins_filling_entries_cnt, 0u);
}

TEST_P(LatentCoolingTSTest, SetTieringHint) {
  SetTestFlag("tiered_min_value_size", "4096");
  UpdateFromFlags();

  // Both values share a disk page but have different cooling policies.
  const string value(1500, '\xff');
  ASSERT_EQ(Run({"SET", "cold", value, "TH", "COLD"}), "OK");
  ASSERT_EQ(Run({"SET", "cool", value, "TH", "COOL"}), "OK");
  ASSERT_EQ(Run({"SET", "flush", value, "TH", "COLD"}), "OK");
  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == 2; });

  EXPECT_EQ(Run({"GET", "cold"}), value);
  EXPECT_EQ(GetMetrics().events.ram_misses, 1u);
  EXPECT_EQ(Run({"GET", "cool"}), value);
  EXPECT_EQ(GetMetrics().events.ram_cool_hits, 1u);
}

TEST_P(LatentCoolingTSTest, StrLen) {
  absl::FlagSaver saver;
  SetFlag(&FLAGS_tiered_offload_threshold, 1.0f);  // force offloading
  UpdateFromFlags();

  // Edge case: Non-existent key
  EXPECT_EQ(Run({"STRLEN", "nonexistent"}), 0);

  const int kLen = 4000;
  Run({"SET", "k1", BuildString(kLen)});

  // Make sure it's stashed
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes == 1; });

  auto metrics_before = GetMetrics();

  // Perform STRLEN - should be optimized (no fetch)
  auto resp = Run({"STRLEN", "k1"});
  EXPECT_EQ(resp, kLen);

  auto metrics_after = GetMetrics();
  EXPECT_EQ(metrics_after.tiered_stats.total_fetches, metrics_before.tiered_stats.total_fetches);

  // Now perform APPEND which should trigger a modification pending
  Run({"APPEND", "k1", "suffix"});

  // STRLEN now should still work but will fetch if modification IS pending
  // NOTE: with experimental cooling enabled, the value might still be in memory (CoolQueue)
  // so it might NOT trigger a disk fetch if it was just appended to.
  resp = Run({"STRLEN", "k1"});
  EXPECT_EQ(resp, kLen + 6);

  // Verify fetch happened IF cooling is disabled (direct to disk)
  metrics_after = GetMetrics();
  LOG(INFO) << "GetParam: " << GetParam()
            << " Before: " << metrics_before.tiered_stats.total_fetches
            << " After: " << metrics_after.tiered_stats.total_fetches;
  if (!GetParam()) {
    EXPECT_GT(metrics_after.tiered_stats.total_fetches, metrics_before.tiered_stats.total_fetches);
  }

  // Edge case: Empty string offloaded (if possible, though usually too small)
  // Small strings aren't offloaded by default, but we can test a string just above the limit
  const int kSmallLen = 100;  // Above default tiered_min_value_size
  Run({"SET", "k2", BuildString(kSmallLen)});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 2; });

  EXPECT_EQ(Run({"STRLEN", "k2"}), kSmallLen);
}

TEST_F(TieredStorageTest, IntStrings) {
  absl::FlagSaver saver;
  SetFlag(&FLAGS_tiered_upload_threshold,
          0.0f);  // do not stop uploads based on free-memory threshold (this test does not itself
                  // trigger uploads)
  UpdateFromFlags();

  // STRING object can be encoded as LONG LONG internally
  string short_int_string = BuildString(18, '1');
  Run({"SET", "k1", short_int_string});

  // STRING object is not offloaded due to its small size
  string long_int_string = BuildString(32, '1');
  Run({"SET", "k2", long_int_string});

  // Long STRING object that is offloaded
  string tiered_int_string = BuildString(4096, '1');
  Run({"SET", "k3", tiered_int_string});

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes == 1; });
}

TEST_F(PureDiskTSTest, ColdStringPromotionPolicy) {
  const string value(65549, '\x81');
  for (auto key : {"repeat", "fresh", "write"}) {
    ASSERT_EQ(Run({"SET", key, value}), "OK");
  }
  ExpectConditionWithinTimeout([this] { return GetMetrics().db_stats[0].tiered_entries == 3; });

  // Keep promoted values resident so the next read can verify the absence of disk I/O.
  ASSERT_EQ(Run({"CONFIG", "SET", "tiered_offload_threshold", "0"}), "OK");
  constexpr auto policy = "tiered_promotion_policy";
  EXPECT_THAT(Run({"CONFIG", "GET", policy}).GetVec(), ElementsAre(policy, "second_hit"));
  ASSERT_EQ(Run({"CONFIG", "SET", policy, "never"}), "OK");
  EXPECT_THAT(Run({"CONFIG", "SET", policy, "invalid"}), ErrArg("CONFIG SET failed"));
  EXPECT_THAT(Run({"CONFIG", "GET", policy}).GetVec(), ElementsAre(policy, "never"));

  auto stats = [this] { return GetMetrics().tiered_stats; };
  EXPECT_EQ(Run({"GET", "repeat"}), value);
  EXPECT_THAT(Run({"MGET", "repeat"}), RespElementsAre(value));
  EXPECT_EQ(stats().total_fetches, 2u);
  EXPECT_EQ(stats().total_uploads, 0u);

  // Neither a metadata lookup nor reads under never count as the first hit.
  ASSERT_EQ(Run({"CONFIG", "SET", policy, "second_hit"}), "OK");
  EXPECT_EQ(Run({"STRLEN", "repeat"}), value.size());
  EXPECT_EQ(Run({"GET", "repeat"}), value);
  EXPECT_EQ(stats().total_fetches, 3u);
  EXPECT_EQ(stats().total_uploads, 0u);

  // Switching policies preserves the existing touch.
  ASSERT_EQ(Run({"CONFIG", "SET", policy, "never"}), "OK");
  EXPECT_EQ(Run({"GET", "repeat"}), value);
  EXPECT_EQ(stats().total_uploads, 0u);
  ASSERT_EQ(Run({"CONFIG", "SET", policy, "second_hit"}), "OK");
  EXPECT_THAT(Run({"MGET", "repeat"}), RespElementsAre(value));
  EXPECT_EQ(stats().total_uploads, 1u);

  ASSERT_EQ(Run({"CONFIG", "SET", policy, "first_hit"}), "OK");
  EXPECT_EQ(Run({"GET", "fresh"}), value);
  EXPECT_EQ(stats().total_uploads, 2u);
  EXPECT_THAT(Run({"MGET", "fresh", "repeat"}), RespElementsAre(value, value));
  EXPECT_EQ(stats().total_fetches, 6u);

  // Modified values must return to RAM even when read promotion is disabled.
  ASSERT_EQ(Run({"CONFIG", "SET", policy, "never"}), "OK");
  EXPECT_EQ(Run({"APPEND", "write", "!"}), value.size() + 1);
  EXPECT_EQ(Run({"GET", "write"}), value + "!");
  EXPECT_EQ(stats().total_uploads, 3u);
}

TEST_F(PureDiskTSTest, BorrowLargeStringReplies) {
  DisableUploads();
  ASSERT_EQ(Run({"CONFIG", "SET", "tiered_promotion_policy", "first_hit"}), "OK");
  const string raw(128 * 1024 + 13, '\x81');
  const string packed(65539, 'a');
  ASSERT_EQ(Run({"SET", "raw", raw}), "OK");
  ASSERT_EQ(Run({"SET", "ascii", packed}), "OK");
  ExpectConditionWithinTimeout([this] { return GetMetrics().db_stats[0].tiered_entries == 2; });

  auto before = GetMetrics();
  EXPECT_EQ(Run({"GET", "raw"}), raw);
  auto resp = Run({"MGET", "ascii", "raw", "raw", "missing"});
  ASSERT_EQ(resp.GetVec().size(), 4u);
  EXPECT_EQ(resp.GetVec()[0], packed);
  EXPECT_EQ(resp.GetVec()[1], raw);
  EXPECT_EQ(resp.GetVec()[2], raw);
  EXPECT_EQ(resp.GetVec()[3].type, facade::RespExpr::NIL);

  // The duplicate key shares one disk read, but each reply holds its own pin.
  auto after = GetMetrics();
  EXPECT_EQ(after.tiered_stats.total_fetches, before.tiered_stats.total_fetches + 3);
  EXPECT_EQ(after.tiered_stats.total_uploads, before.tiered_stats.total_uploads);
  EXPECT_EQ(after.facade_stats.reply_stats.borrowed_string_sent_cnt,
            before.facade_stats.reply_stats.borrowed_string_sent_cnt + 4);

  // Borrowed reads bypass the registered buffer pool, so they are not pool fallbacks.
  EXPECT_EQ(after.tiered_stats.total_heap_buf_allocs, before.tiered_stats.total_heap_buf_allocs);
}

TEST_F(TieredStorageTest, BorrowSurvivesCoalescedMutation) {
  pp_->at(0)->AwaitBrief([] {
    const string data(16385, '\x81');
    PrimeValue src{data};
    tiering::StringDecoder decoder{src};
    auto dest = decoder.PrepareRead(data.size());
    EXPECT_EQ(reinterpret_cast<uintptr_t>(dest.data()) % tiering::kPageSize, 0u);
    ASSERT_GE(dest.size(), data.size());
    memcpy(dest.data(), data.data(), data.size());
    decoder.Initialize({reinterpret_cast<char*>(dest.data()), data.size()});
    auto pin = decoder.TryBorrow();
    ASSERT_TRUE(pin);
    EXPECT_EQ(pin->view().data(), reinterpret_cast<char*>(dest.data()));
    decoder.Write()->append("new");
    EXPECT_FALSE(decoder.TryBorrow());
    EXPECT_EQ(decoder.GetView(), data + "new");
    EXPECT_EQ(pin->view(), data);
  });
}

// Use MGET to load multiple offloaded values
TEST_P(LatentCoolingTSTest, MGET) {
  vector<string> command = {"MGET"}, values = {};
  for (char key = 'A'; key <= 'Z'; key++) {
    command.emplace_back(1, key);
    values.emplace_back(3000, key);
    Run({"SET", command.back(), values.back()});
  }

  ExpectConditionWithinTimeout(
      [this, &values] { return GetMetrics().tiered_stats.total_stashes >= values.size(); });

  auto resp = Run(absl::MakeSpan(command));
  auto elements = resp.GetVec();
  for (size_t i = 0; i < elements.size(); i++)
    EXPECT_EQ(elements[i], values[i]);
}

// Test that squashed GET/MGET commands over offloaded values run their disk reads concurrently.
TEST_F(PureDiskTSTest, DISABLED_MGETParallel) {
  // Create kMax strings and offload them. Each value fills its own page so each key maps to a
  // distinct pending read, making concurrent reads observable via pending_read_cnt.
  const int kMax = 500;
  std::string value(3000, 'c');
  for (int i = 0; i < kMax; i++)
    Run({"SET", absl::StrCat("key:", i), value});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= kMax; });

  // Build a batch of GET/MGET commands of varying widths
  vector<vector<string>> cmds;
  for (int i = 0; i < 500; i++) {
    int width = 1 + (i * 7) % 13;  // 1..13 keys
    vector<string> cmd = {width == 1 ? "GET" : "MGET"};
    for (int j = 0; j < width; j++)
      cmd.emplace_back(absl::StrCat("key:", (i * 7 + j) % kMax));
    cmds.push_back(std::move(cmd));
  }

  // Sample the peak number of in-flight tiered reads on the shard while the batch runs
  uint32_t peak_reads = 0;
  uint64_t sample_count = 0;
  atomic_bool sampling{true};
  auto sampler = pp_->at(0)->LaunchFiber([&] {
    while (sampling.load(memory_order_relaxed)) {
      uint32_t cur = EngineShard::tlocal()->tiered_storage()->GetStats().pending_read_cnt;
      sample_count++;
      peak_reads = std::max(cur, peak_reads);
      ThisFiber::Yield();
    }
  });

  // Dispatch them all at once through the squashing pipeline.
  RunMany(cmds);

  sampling.store(false, memory_order_relaxed);
  sampler.JoinIfNeeded();
  auto m = GetMetrics();
  LOG(INFO) << "peak_reads=" << peak_reads << " samples=" << sample_count
            << " total_fetches=" << m.tiered_stats.total_fetches
            << " total_stashes=" << m.tiered_stats.total_stashes;

  // Must be more than max arguments
  if (sample_count > 0) {
    EXPECT_GT(peak_reads, 10u)
        << "expected concurrent tiered reads while executing the squashed batch";
  }
}

// Issue many APPEND commands to an offloaded value that are executed at once (with CLIENT PAUSE).
// They should all finish within the same io completion loop.
TEST_F(TieredStorageTest, AppendStorm) {
  const size_t kAppends = 20;

  absl::FlagSaver saver;
  absl::SetFlag(&FLAGS_tiered_offload_threshold, 1.0);
  absl::SetFlag(&FLAGS_tiered_upload_threshold, 0.0);
  absl::SetFlag(&FLAGS_tiered_experimental_cooling, false);
  UpdateFromFlags();

  // Offload single value
  string base_value(4096, 'a');
  Run({"SET", "key", base_value});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes == 1; });

  // Accumulate APPENDs
  Run({"CLIENT", "pause", "1000"});
  vector<Fiber> fibs;
  for (size_t i = 0; i < kAppends; i++) {
    fibs.emplace_back(pp_->at(0)->LaunchFiber([this, i] {
      Run(absl::StrCat(i), {"APPEND", "key", string(96, 'b')});
    }));
  }

  // Throw in a SETRANGE
  fibs.emplace_back(pp_->at(0)->LaunchFiber([this] {
    Run("range", {"SETRANGE", "key", "0", string(96, 'x')});
  }));

  // Throw in a GETRANGE to a range that keeps constant
  string get_range;
  fibs.emplace_back(pp_->at(0)->LaunchFiber([this, &get_range] {
    get_range = Run("get", {"GETRANGE", "key", "96", "191"}).GetString();
  }));

  // Unlock and wait
  Run({"CLIENT", "unpause"});
  for (auto& f : fibs)
    f.JoinIfNeeded();

  // Check partial result is right
  EXPECT_EQ(get_range, string(96, 'a'));

  // Get value and verify it
  auto value = Run({"GET", "key"});
  EXPECT_EQ(value, string(96, 'x') + string(4000, 'a') + string(kAppends * 96, 'b'));

  // Check value was read no more than once for APPENDs and once for GET
  auto metrics = GetMetrics();
  EXPECT_LE(metrics.tiered_stats.total_fetches, 2u);
  EXPECT_LE(metrics.tiered_stats.total_uploads, 2u);
}

// SETRANGE and GETRANGE
TEST_P(LatentCoolingTSTest, Ranges) {
  Run({"SET", "key", string(3000, 'a')});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  Run({"SETRANGE", "key", "1000", string(1000, 'b')});
  auto resp = Run({"GET", "key"});
  EXPECT_EQ(resp, string(1000, 'a') + string(1000, 'b') + string(1000, 'a'));

  Run({"DEL", "key"});
  Run({"SET", "key", string(1500, 'c') + string(1500, 'd')});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 2; });

  resp = Run({"GETRANGE", "key", "1000", "1999"});
  EXPECT_EQ(resp, string(500, 'c') + string(500, 'd'));
}

// Stash values from different databases and read them back
TEST_P(LatentCoolingTSTest, MultiDb) {
  for (size_t i = 0; i < 10; i++) {
    Run({"SELECT", absl::StrCat(i)});
    Run({"SET", absl::StrCat("k", i), BuildString(3000, char('A' + i))});
  }

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 10; });

  for (size_t i = 0; i < 10; i++) {
    Run({"SELECT", absl::StrCat(i)});
    EXPECT_EQ(GetMetrics().db_stats[i].tiered_entries, 1);
    string key = absl::StrCat("k", i);
    EXPECT_EQ(Run({"GET", key}), BuildString(3000, char('A' + i)));
    Run({"GET", key});
    EXPECT_EQ(GetMetrics().db_stats[i].tiered_entries, 0);
  }
}

// Trigger defragmentation
TEST_F(TieredStorageTest, Defrag) {
  for (char k = 'a'; k < 'a' + 8; k++) {
    Run({"SET", string(1, k), string(600, k)});
  }

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  // 7 out 8 are in one bin, the last one made if flush and is now filling
  auto metrics = GetMetrics();
  ASSERT_EQ(metrics.tiered_stats.small_bins_cnt, 1u);
  ASSERT_EQ(metrics.tiered_stats.small_bins_entries_cnt, 7u);

  // Distorted due to encoded values.
  ASSERT_EQ(metrics.tiered_stats.small_bins_filling_bytes, 537);

  // Reading 3 values still leaves the bin more than half occupied
  for (unsigned j = 0; j < 2; ++j) {
    Run({"GET", string(1, 'a')});
    Run({"GET", string(1, 'b')});
    Run({"GET", string(1, 'c')});
  }
  metrics = GetMetrics();
  EXPECT_EQ(metrics.tiered_stats.small_bins_cnt, 1u);
  EXPECT_EQ(metrics.tiered_stats.small_bins_entries_cnt, 4u);

  // This tirggers defragmentation, as only 3 < 7/2 remain left
  Run({"GET", string(1, 'd')});

  // Wait that any reads caused by defrags has been finished.
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.pending_read_cnt == 0; });
  metrics = GetMetrics();
  EXPECT_EQ(metrics.tiered_stats.total_defrags, 3u);
  EXPECT_EQ(metrics.tiered_stats.small_bins_cnt, 0u);
  EXPECT_EQ(metrics.tiered_stats.allocated_bytes, 0u);
}

// Verify that the background defrag scan (RunDefragScan, driven by the periodic heartbeat)
// discovers and defragments a large number of bins that became fragmented while there was no upload
// budget (so the immediate defrag path in NotifyDelete was skipped). Also checks that once
// everything is compacted the scan does no further work (dynamic / low-cpu behaviour).
TEST_F(TieredStorageTest, RunDefragScan) {
  absl::FlagSaver saver;

  // offload_threshold == 1.0 keeps ShouldOffload() true so the heartbeat always runs offloading
  // (and therefore the defrag scan). The upload_threshold toggles the sign of UploadBudget():
  //   UploadBudget() == memory_budget - upload_threshold * (max_memory_limit / shards)
  // With a single shard and memory_budget == max_memory_limit - used_memory, upload_threshold
  // == 1.0 gives a negative budget (immediate defrag + scan suppressed), and 0.0 gives a positive
  // budget.
  SetFlag(&FLAGS_tiered_offload_threshold, 1.0f);
  SetFlag(&FLAGS_tiered_upload_threshold, 1.0f);
  UpdateFromFlags();
  max_memory_limit = 1024_MB;  // well above used memory, so no eviction interferes

  // Read the current upload budget on the shard (recomputed by the heartbeat's CacheStats()).
  auto upload_budget = [this] {
    return pp_->at(0)->AwaitBrief(
        [] { return EngineShard::tlocal()->tiered_storage()->UploadBudget(); });
  };

  // Integer values, fixed 600-byte width so exactly 7 pack into one 4KB bin (as in the Defrag
  // test). 600 digits overflows int64, so each value is stored as a raw string and is eligible for
  // stashing.
  const int kNum = 700;
  auto value_for = [](int i) {
    string v(600, '0');
    string digits = absl::StrCat(i);
    v.replace(v.size() - digits.size(), digits.size(), digits);
    return v;
  };

  for (int i = 0; i < kNum; i++) {
    Run({"SET", absl::StrCat("k", i), value_for(i)});
  }

  // Wait until all full bins are stashed. kNum/7 bins hold 7 entries each; the trailing few keep
  // the current bin filling.
  const unsigned kBins = kNum / 7;
  ExpectConditionWithinTimeout(
      [&] { return GetMetrics().tiered_stats.small_bins_cnt >= kBins - 1; });

  // Wait until the heartbeat has recomputed a negative budget, so fragmentation below won't trigger
  // the immediate defrag path.
  ExpectConditionWithinTimeout([&] { return upload_budget() < 0; });

  // Fragment every full bin: delete 4 of each consecutive group of 7 keys, leaving 3 (< 7/2).
  for (int i = 0; i < kNum; i++) {
    if (i % 7 < 4)
      Run({"DEL", absl::StrCat("k", i)});
  }

  // No defrag may have happened yet: the immediate path is suppressed and the scan bails on a
  // negative budget. Capture the number of survivors still living in fragmented stashed bins.
  auto frag_metrics = GetMetrics();
  ASSERT_EQ(frag_metrics.tiered_stats.total_defrags, 0u);
  const size_t survivors = frag_metrics.tiered_stats.small_bins_entries_cnt;
  ASSERT_GT(survivors, 0u);

  // Give back upload budget. The next heartbeats run RunDefragScan, which repacks the survivors.
  SetFlag(&FLAGS_tiered_upload_threshold, 0.0f);
  UpdateFromFlags();
  ExpectConditionWithinTimeout([&] { return upload_budget() > 0; });

  // The scan recovers every survivor that lived in a fragmented bin (each is defragged at least
  // once). Wait until all survivors have been recovered and pending reads have drained.
  ExpectConditionWithinTimeout([&] {
    auto m = GetMetrics();
    return m.tiered_stats.total_defrags >= survivors && m.tiered_stats.pending_read_cnt == 0;
  });

  auto after = GetMetrics();
  // Compaction: the survivors now occupy strictly fewer bins than before defragmentation.
  EXPECT_LT(after.tiered_stats.small_bins_cnt, frag_metrics.tiered_stats.small_bins_cnt);

  // Data integrity: every surviving key still returns its original value.
  for (int i = 0; i < kNum; i++) {
    if (i % 7 >= 4) {
      EXPECT_EQ(Run({"GET", absl::StrCat("k", i)}), value_for(i));
    }
  }
}

TEST_F(PureDiskTSTest, BackgroundOffloading) {
  absl::FlagSaver saver;
  SetFlag(&FLAGS_tiered_upload_threshold, 0.0f);  // upload all values
  UpdateFromFlags();

  const int kNum = 500;

  max_memory_limit = kNum * 4096;

  // Stash all values
  string value = BuildString(3000);
  for (size_t i = 0; i < kNum; i++) {
    Run({"SETEX", absl::StrCat("k", i), "100", value});
  }

  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == kNum; });
  ASSERT_EQ(GetMetrics().tiered_stats.total_stashes, kNum);
  ASSERT_EQ(GetMetrics().db_stats[0].tiered_entries, kNum);

  // Trigger re-fetch and test TTL is preserved.
  for (size_t i = 0; i < kNum; i++) {
    string key = absl::StrCat("k", i);
    auto resp = Run({"TTL", key});
    EXPECT_THAT(resp, IntArg(100));

    resp = Run({"GET", key});
    EXPECT_EQ(resp, value);
    resp = Run({"TTL", key});
    EXPECT_THAT(resp, IntArg(100));
    Run({"GET", key});  // enforce uploads
  }

  // Wait for offload to do it all again
  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == kNum; });
  auto resp = Run({"INFO", "ALL"});
  VLOG(1) << "INFO " << resp.GetString();
  auto metrics = GetMetrics();

  // Not all values were necessary uploaded during GET calls, but all that were uploaded
  // should be re-stashed again.
  EXPECT_EQ(metrics.tiered_stats.total_stashes, kNum + metrics.tiered_stats.total_uploads)
      << resp.GetString();
  EXPECT_EQ(metrics.tiered_stats.allocated_bytes, kNum * 4096);
}

// Verify correctness of our offloading startegy, offloading values only after second access.
TEST_F(PureDiskTSTest, OffloadingStrategy) {
  const auto baseline = GetMetrics().type_attributed_memory_bytes[OBJ_STRING];

  // Create value and wait to be offlaoded
  string value = BuildString(3000);
  Run({"set", "key", value});
  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == 1; });

  // Check base values
  auto metrics = GetMetrics();
  EXPECT_EQ(metrics.tiered_stats.total_fetches, 0);
  EXPECT_EQ(metrics.tiered_stats.total_uploads, 0);
  EXPECT_EQ(metrics.tiered_stats.total_stashes, 1);
  EXPECT_EQ(metrics.type_attributed_memory_bytes[OBJ_STRING], baseline);

  // Repeat a few times
  for (size_t i = 1; i <= 3; i++) {
    // Value is not uploaded after first read
    Run({"get", "key"});
    metrics = GetMetrics();
    EXPECT_EQ(metrics.tiered_stats.total_fetches, 2 * i - 1);
    EXPECT_EQ(metrics.tiered_stats.total_uploads, i - 1);

    // But on second read upload should happend at the end of chain due to two touches
    Run({"get", "key"});
    ExpectConditionWithinTimeout([&] { return GetMetrics().tiered_stats.total_uploads == i; });
    metrics = GetMetrics();
    EXPECT_EQ(metrics.tiered_stats.total_fetches, 2 * i);

    // Wait for offloading again
    ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == 1; });
    metrics = GetMetrics();
    EXPECT_EQ(metrics.tiered_stats.total_offloading_stashes, i);
    EXPECT_EQ(metrics.tiered_stats.total_stashes, i + 1);
    EXPECT_EQ(metrics.type_attributed_memory_bytes[OBJ_STRING], baseline);
  }
}

// A value that was read from memory since the previous offloading pass must not be offloaded.
TEST_F(PureDiskTSTest, MemoryHitsDelayOffloading) {
  absl::FlagSaver saver;
  SetFlag(&FLAGS_tiered_offload_scan_budget_us, 0);  // passes are run explicitly below
  UpdateFromFlags();

  // Offload the value and bring it back to memory with two reads
  string value = BuildString(3000);
  Run({"SET", "key", value});
  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == 1; });
  Run({"GET", "key"});
  Run({"GET", "key"});
  ExpectConditionWithinTimeout([&] { return GetMetrics().tiered_stats.total_uploads == 1; });

  // The first pass clears the marks left by the disk reads
  EXPECT_EQ(RunOffloadingPass(), 0u);

  // Memory hits keep the value in memory
  for (int i = 0; i < 3; i++) {
    EXPECT_EQ(Run({"GET", "key"}), value);
    EXPECT_EQ(RunOffloadingPass(), 0u);
  }

  // Offloaded once it is no longer accessed
  EXPECT_EQ(RunOffloadingPass(), 1u);
  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == 1; });

  // Offloading passes don't affect the "accessed since creation" filter of SCAN
  auto scan = Run({"SCAN", "0", "ATTR", "a"});
  EXPECT_THAT(StrArray(scan.GetVec()[1]), ElementsAre("key"));

  // Bring it back to memory. Memory hits don't delay offloading when memory is low.
  Run({"GET", "key"});
  EXPECT_EQ(GetMetrics().tiered_stats.total_uploads, 1u);
  Run({"GET", "key"});
  ExpectConditionWithinTimeout([&] { return GetMetrics().tiered_stats.total_uploads == 2; });
  DisableUploads();
  Run({"GET", "key"});
  EXPECT_EQ(RunOffloadingPass(), 2u);
  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == 1; });

  // A value promoted by its first disk read is spared by the next pass as well
  SetFlag(&FLAGS_tiered_upload_threshold, 0.0f);
  UpdateFromFlags();
  ASSERT_EQ(Run({"CONFIG", "SET", "tiered_promotion_policy", "first_hit"}), "OK");
  EXPECT_EQ(Run({"GET", "key"}), value);
  EXPECT_EQ(GetMetrics().tiered_stats.total_uploads, 3u);
  EXPECT_EQ(RunOffloadingPass(), 2u);
  EXPECT_EQ(RunOffloadingPass(), 3u);
}

// Same defect reached through DbSlice::AddOrUpdate instead of RENAME.
TEST_F(PureDiskTSTest, SortStoreOverOffloadedDestination) {
  Run({"RPUSH", "src", "3", "1", "2"});  // small list, stays in memory
  Run({"SET", "dst", BuildString(3000, 'b')});

  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == 1; });
  ASSERT_EQ(GetMetrics().tiered_stats.allocated_bytes, 4096u);

  EXPECT_THAT(Run({"SORT", "src", "STORE", "dst"}), IntArg(3));

  EXPECT_EQ(GetMetrics().db_stats[0].tiered_entries, 0u);
  ExpectConditionWithinTimeout([&] { return GetMetrics().tiered_stats.allocated_bytes == 0u; });
  EXPECT_THAT(Run({"LRANGE", "dst", "0", "-1"}), RespArray(ElementsAre("1", "2", "3")));

  Run({"FLUSHALL"});
  EXPECT_EQ(GetMetrics().db_stats[0].tiered_entries, 0u);
}

// BY weights and GET targets are read through OpFetchStringValue, which must materialize offloaded
// strings instead of tripping CHECK(!IsExternal()).
TEST_F(PureDiskTSTest, SortByGetOffloaded) {
  auto [o1, o2] = OffloadSortOperands();

  EXPECT_THAT(Run({"SORT", "src", "BY", "w_*"}), RespElementsAre("2", "1"));
  EXPECT_THAT(Run({"SORT_RO", "src", "BY", "w_*", "GET", "o_*"}), RespElementsAre(o2, o1));
  EXPECT_THAT(Run({"SORT", "src", "BY", "nosort", "GET", "#", "GET", "o_*"}),
              RespElementsAre("1", o1, "2", o2));
  EXPECT_THAT(Run({"SORT", "src", "ALPHA", "GET", "o_*"}), RespElementsAre(o1, o2));
  EXPECT_THAT(Run({"SORT", "src", "BY", "w_*", "DESC", "GET", "o_*", "STORE", "dst"}), IntArg(2));
  EXPECT_THAT(Run({"LRANGE", "dst", "0", "-1"}), RespElementsAre(o1, o2));
  EXPECT_THAT(Run({"SORT", "src", "BY", "nosort", "GET", "o_*", "STORE", "dst"}), IntArg(2));
  EXPECT_THAT(Run({"LRANGE", "dst", "0", "-1"}), RespElementsAre(o1, o2));

  // The weight is parsed only after it was read back.
  Run({"SET", "w_1", BuildString(3000, 'x')});
  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == 4; });
  EXPECT_THAT(Run({"SORT", "src", "BY", "w_*"}), ErrArg("can't be converted into double"));

  // Hash fields are read back from offloaded hashes, too.
  SetFlag(&FLAGS_tiered_experimental_hash_support, true);
  UpdateFromFlags();
  Run({"HSET", "h_1", "v", o1});
  Run({"HSET", "h_2", "v", o2});
  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == 6; });
  EXPECT_THAT(Run({"SORT", "src", "BY", "h_*->v", "ALPHA", "GET", "h_*->v", "GET", "h_*->x"}),
              RespElementsAre(o1, ArgType(RespExpr::NIL), o2, ArgType(RespExpr::NIL)));

  EXPECT_EQ(GetMetrics().db_stats[0].tiered_entries, 6u);  // nothing was uploaded
}

// The lookups block inside RunBlockingInParallel fibers while the operands live on other shards;
// a pipeline (the single-key SORTs are squashed, the two-key STORE runs standalone) must neither
// hang nor crash.
TEST_F(PureDiskTSMTTest, SortByGetOffloadedSquashed) {
  auto [o1, o2] = OffloadSortOperands();

  RunMany({{"SORT", "src", "BY", "w_*", "GET", "o_*"},
           {"SORT_RO", "src", "BY", "w_*"},
           {"SORT", "src", "BY", "nosort", "GET", "o_*", "STORE", "dst"}});

  EXPECT_TRUE(GetMetrics().facade_stats.reply_stats.err_count.empty());  // RunMany drops replies
  EXPECT_THAT(Run({"LRANGE", "dst", "0", "-1"}), RespElementsAre(o1, o2));
  EXPECT_EQ(GetMetrics().db_stats[0].tiered_entries, 4u);
  EXPECT_EQ(GetMetrics().tiered_stats.max_pending_bytes, 32_MB * shard_set->size());
}

// The remaining in-place overwrite paths reach the value through DbSlice::AddOrFind and retype it,
// which drops the external reference silently: CompactObj::HasAllocated() is false for an external
// value, so Init*()/Reset() free nothing.
class OffloadedOverwriteTest : public PureDiskTSTest {
 protected:
  // Offloads a 3000 byte string under `key` and returns once it occupies exactly one disk page.
  void OffloadString(string_view key) {
    Run({"SET", key, BuildString(3000, 'b')});
    ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == 1; });
    ASSERT_EQ(GetMetrics().tiered_stats.allocated_bytes, 4096u);
  }

  // The extent must be gone, and FLUSHALL must not trip CHECK_EQ(tiered_entries, 0).
  void ExpectExtentReleased() {
    EXPECT_EQ(GetMetrics().db_stats[0].tiered_entries, 0u);
    ExpectConditionWithinTimeout([&] { return GetMetrics().tiered_stats.allocated_bytes == 0u; });
    Run({"FLUSHALL"});
  }
};

TEST_F(OffloadedOverwriteTest, SetInterStore) {
  Run({"SADD", "s1", "a", "b", "c"});
  OffloadString("dst");

  EXPECT_THAT(Run({"SINTERSTORE", "dst", "s1"}), IntArg(3));

  EXPECT_EQ(Run({"TYPE", "dst"}), "set");
  EXPECT_THAT(Run({"SCARD", "dst"}), IntArg(3));
  ExpectExtentReleased();
}

TEST_F(OffloadedOverwriteTest, ZUnionStore) {
  Run({"ZADD", "z1", "1", "a", "2", "b"});
  OffloadString("dst");

  EXPECT_THAT(Run({"ZUNIONSTORE", "dst", "1", "z1"}), IntArg(2));

  EXPECT_EQ(Run({"TYPE", "dst"}), "zset");
  EXPECT_EQ(Run({"ZSCORE", "dst", "b"}), "2");
  ExpectExtentReleased();
}

TEST_F(OffloadedOverwriteTest, ZRangeStore) {
  Run({"ZADD", "z1", "1", "a", "2", "b"});
  OffloadString("dst");

  EXPECT_THAT(Run({"ZRANGESTORE", "dst", "z1", "0", "-1"}), IntArg(2));

  EXPECT_EQ(Run({"TYPE", "dst"}), "zset");
  ExpectExtentReleased();
}

TEST_F(OffloadedOverwriteTest, JsonSet) {
  OffloadString("dst");

  EXPECT_EQ(Run({"JSON.SET", "dst", "$", R"({"a":1})"}), "OK");

  EXPECT_EQ(Run({"JSON.GET", "dst"}), R"({"a":1})");
  ExpectExtentReleased();
}

TEST_F(OffloadedOverwriteTest, BloomLoadChunk) {
  Run({"BF.RESERVE", "src", "0.01", "100"});
  Run({"BF.ADD", "src", "hello"});

  struct Chunk {
    int64_t cursor;
    string data;
  };
  vector<Chunk> chunks;
  for (int64_t cursor = 0;;) {
    auto resp = Run({"BF.SCANDUMP", "src", absl::StrCat(cursor)});
    const auto& vec = resp.GetVec();
    ASSERT_EQ(vec.size(), 2u);
    cursor = *vec[0].GetInt();
    if (cursor == 0)
      break;
    chunks.push_back({cursor, vec[1].GetString()});
  }
  ASSERT_FALSE(chunks.empty());

  OffloadString("dst");

  for (const auto& [cursor, data] : chunks)
    EXPECT_EQ(Run({"BF.LOADCHUNK", "dst", absl::StrCat(cursor), data}), "OK");

  EXPECT_THAT(Run({"BF.EXISTS", "dst", "hello"}), IntArg(1));
  ExpectExtentReleased();
}

// Test FLUSHALL while reading entries
TEST_F(PureDiskTSTest, FlushAll) {
  const int kNum = 500;
  for (size_t i = 0; i < kNum; i++) {
    Run({"SET", absl::StrCat("k", i), BuildString(3000)});
  }
  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == kNum; });

  // Start reading random entries
  atomic_bool done = false;
  auto reader = pp_->at(0)->LaunchFiber([&] {
    while (!done) {
      Run("reader", {"GET", absl::StrCat("k", rand() % kNum)});
      util::ThisFiber::Yield();
    }
  });

  Metrics metrics;
  ExpectConditionWithinTimeout([&] {
    metrics = GetMetrics();

    // Note that metrics.events.hits is not consistent with total_fetches
    // and it can happen that hits is greater than total_fetches due to in-progress reads.
    return metrics.tiered_stats.total_fetches > 2;
  });
  LOG(INFO) << FormatMetrics(metrics);

  Run({"FLUSHALL"});

  done = true;
  util::ThisFiber::SleepFor(100ms);
  reader.Join();

  metrics = GetMetrics();
  LOG(INFO) << FormatMetrics(metrics);

  EXPECT_EQ(metrics.db_stats.front().tiered_entries, 0u);
}

// Check FLUSHALL clears filling bytes of small bins
TEST_F(TieredStorageTest, FlushPending) {
  absl::FlagSaver saver;
  SetFlag(&FLAGS_tiered_offload_threshold, 1.0f);  // offload all values

  const int kNum = 10;
  for (size_t i = 0; i < kNum; i++) {
    Run({"SET", absl::StrCat("k", i), BuildString(256)});
  }
  ExpectConditionWithinTimeout(
      [&] { return GetMetrics().tiered_stats.small_bins_filling_bytes > 0; });
  Run({"FLUSHALL"});
  EXPECT_EQ(GetMetrics().tiered_stats.small_bins_filling_bytes, 0u);
}

// Test that clients are throttled if many stashes are issued.
// Stashes are released with CLIENT UNPAUSE to occur at the same time
TEST_F(PureDiskTSTest, ThrottleClients) {
  absl::FlagSaver saver;
  absl::SetFlag(&FLAGS_tiered_upload_threshold, 0.0);
  // Set low limit so all clients are throttled
  absl::SetFlag(&FLAGS_tiered_max_pending_bytes, 1);
  UpdateFromFlags();

  // issue client pause to accumualte SETs
  Run({"CLIENT", "PAUSE", "1000"});

  string value(4096, 'a');
  vector<Fiber> fibs;
  for (size_t i = 0; i < 100; i++) {
    fibs.emplace_back(pp_->at(0)->LaunchFiber([this, i, &value] {
      string key = absl::StrCat("k", i);
      Run(key, {"SET", key, value});
    }));
  }
  ThisFiber::Yield();

  // Unpause
  Run({"CLIENT", "UNPAUSE"});

  // Check that we provided backpressure for all the clients.
  auto metrics = GetMetrics();
  EXPECT_EQ(metrics.tiered_stats.total_clients_throttled, fibs.size());
  EXPECT_EQ(metrics.tiered_stats.max_pending_bytes, 1u * shard_set->size());

  for (auto& fib : fibs)
    fib.JoinIfNeeded();

  // Because of the 5ms max wait time for backpressure, we can't rely on the stashes to have
  // finished even after all the fibers joined, so expect the condition with a timeout
  ExpectConditionWithinTimeout(
      [&] { return GetMetrics().tiered_stats.total_stashes == fibs.size(); });
}

// Backing file can't grow beyond its initial 256MB size
class FullDiskTSTest : public TieredStorageTest {
 protected:
  void SetUp() override {
    fs.emplace();
    SetFlag(&FLAGS_tiered_offload_threshold, 1.0);
    SetFlag(&FLAGS_tiered_experimental_cooling, false);
    SetFlag(&FLAGS_tiered_max_file_size, strings::MemoryBytesFlag{300_MB});
    TieredStorageTest::SetUp();
  }

  optional<absl::FlagSaver> fs;
};

// Small bins that fail to stash because the disk is full must release their entries,
// so they can be offloaded again once space is available.
TEST_F(FullDiskTSTest, SmallBinStashFailure) {
  const string big_value = BuildString(4_MB);
  int num_big = 0;
  while (GetMetrics().tiered_stats.total_grow_limit_hits == 0) {
    ASSERT_LT(num_big, 100) << "disk never filled up";
    Run({"SET", absl::StrCat("big", num_big++), big_value});
  }

  const int kNumSmall = 500;
  const string small_value = BuildString(100);
  const uint64_t cancels_before = GetMetrics().tiered_stats.total_cancels;
  for (int i = 0; i < kNumSmall; i++)
    Run({"SET", absl::StrCat("small", i), small_value});

  auto metrics = GetMetrics();
  EXPECT_GT(metrics.tiered_stats.total_cancels, cancels_before);
  EXPECT_EQ(metrics.tiered_stats.total_failed_grows, 0u);

  // Free disk space and wait for background offloading to stash the small values.
  for (int i = 0; i < num_big; i++)
    Run({"DEL", absl::StrCat("big", i)});

  ExpectConditionWithinTimeout(
      [&] { return GetMetrics().tiered_stats.small_bins_entries_cnt >= kNumSmall - 50; });

  metrics = GetMetrics();
  EXPECT_GT(metrics.tiered_stats.total_offloading_runs, 0u);
  EXPECT_GT(metrics.tiered_stats.total_offloading_visited, 0u);
}

TEST_F(FullDiskTSTest, FileUtilization) {
  const string value = BuildString(64_KB);
  for (int i = 0; GetMetrics().tiered_stats.total_grow_limit_hits == 0; i++) {
    ASSERT_LT(i, 10000) << "disk never filled up";
    Run({"SET", absl::StrCat("k", i), value});
  }

  // The 256MB file can't grow within the 300MB limit, so it's mostly full.
  EXPECT_GT(GetMetrics().tiered_stats.max_shard_file_utilization, 0.6);
  EXPECT_EQ(GetMetrics().tiered_stats.total_failed_grows, 0u);

  string shards = Run({"DEBUG", "SHARDS"}).GetString();
  EXPECT_THAT(shards, HasSubstr("shard0_tiered_entries: "));
  EXPECT_THAT(shards, HasSubstr("max_tiered_used_bytes: "));
  EXPECT_THAT(shards, Not(HasSubstr("max_tiered_used_bytes: 0\n")));
}

TEST_F(FullDiskTSTest, FragmentedFileScansAllDbs) {
  SetTestFlag("tiered_offload_scan_budget_us", "0");
  UpdateFromFlags();

  // The only segment now serves small blocks. A 128 KiB value needs another segment.
  const string small(4_KB, '\xff');
  Run({"SET", "seed", small});
  ExpectConditionWithinTimeout([&] {
    return pp_->at(0)->AwaitBrief([] {
      auto* ts = EngineShard::tlocal()->tiered_storage();
      return ts->ShouldOffload() && ts->GetStats().total_stashes == 1;
    });
  });

  // APPEND leaves new values in RAM for the background scan.
  constexpr unsigned kMisses = 8;
  const string medium(128_KB, '\xff');
  for (unsigned i = 0; i < kMisses; ++i)
    Run({"APPEND", absl::StrCat("medium", i), medium});
  Run({"APPEND", "small", small});
  Run({"SELECT", "1"});
  Run({"APPEND", "small", small});

  // Give each DB time for a full pass and inspect the allocations in the same heartbeat.
  SetTestFlag("tiered_offload_scan_budget_us", "100000");
  auto stats = pp_->at(0)->AwaitBrief([] {
    auto* ts = EngineShard::tlocal()->tiered_storage();
    ts->UpdateFromFlags();
    ts->Heartbeat();
    return ts->GetStats();
  });
  EXPECT_EQ(stats.total_cancels, kMisses);
  EXPECT_EQ(stats.total_grow_limit_hits, 1u);
  EXPECT_EQ(stats.allocated_bytes, 3 * 4_KB);
  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[1].tiered_entries == 1; });
  EXPECT_EQ(Run({"GET", "small"}), small);
}

TEST_F(FullDiskTSTest, ReuseSmallBlockAtLimit) {
  constexpr size_t kBlockSize = 512_KB;
  constexpr size_t kNum = 256_MB / kBlockSize;
  const string value(kBlockSize, '\xff');  // Avoid ASCII packing so the file fills exactly.
  for (size_t i = 0; i < kNum; ++i)
    Run({"SET", absl::StrCat("k", i), value});

  ExpectConditionWithinTimeout([&] { return GetMetrics().tiered_stats.total_stashes == kNum; });
  auto full = GetMetrics().tiered_stats;
  ASSERT_EQ(full.allocated_bytes, full.capacity_bytes);

  // The write can't be stashed until a background scan reuses the one freed block.
  Run({"SET", "next", value});
  auto blocked = GetMetrics().tiered_stats;
  ASSERT_GT(blocked.total_grow_limit_hits, full.total_grow_limit_hits);
  Run({"DEL", "k0"});

  ExpectConditionWithinTimeout([&] { return GetMetrics().tiered_stats.total_stashes == kNum + 1; });
  auto stats = GetMetrics().tiered_stats;
  EXPECT_EQ(stats.total_offloading_stashes, blocked.total_offloading_stashes + 1);
  EXPECT_EQ(stats.total_grow_limit_hits, blocked.total_grow_limit_hits);
  EXPECT_EQ(stats.allocated_bytes, full.capacity_bytes);
  EXPECT_EQ(Run({"GET", "next"}), value);
}

TEST_F(TieredStorageTest, Expiry) {
  string val = BuildString(100);
  Run({"psetex", "key1", "1", val});
  AdvanceTime(10);
  Run({"psetex", "key1", "1", val});
  auto resp = Run({"get", "key1"});
  EXPECT_EQ(resp, val);
}

TEST_F(TieredStorageTest, ShortTtlOffloadUnderMemoryPressure) {
  absl::FlagSaver saver;
  // Without memory pressure, short-lived keys are not worth offloading.
  SetFlag(&FLAGS_tiered_offload_threshold, 0.1f);
  UpdateFromFlags();

  const string value = BuildString(3000);

  Run({"SET", "k1", value, "EX", "60"});
  Run({"SET", "k2", value, "EX", "2"});
  Run({"SET", "k3", value});

  auto IsOffloaded = [&](string_view key) {
    bool result = false;
    pp_->at(0)->AwaitBrief([&] {
      EngineShard* shard = EngineShard::tlocal();
      if (!shard)
        return;
      auto& db = namespaces->GetDefaultNamespace().GetDbSlice(shard->shard_id());
      auto it = db.GetDBTable(0)->prime.Find(key);
      result = IsValid(it) && it->second.IsExternal();
    });
    return result;
  };

  // k1 has enough TTL and k3 has none, while k2 expires too soon.
  ExpectConditionWithinTimeout([&] { return IsOffloaded("k1") && IsOffloaded("k3"); });
  EXPECT_FALSE(IsOffloaded("k2"));

  // Simulate low memory so offloading protects the system despite short TTL.
  SetFlag(&FLAGS_tiered_offload_threshold, 1.0f);
  UpdateFromFlags();

  // k4 has the same short TTL as k2, but low memory should still offload it.
  Run({"SET", "k4", value, "EX", "2"});
  ExpectConditionWithinTimeout([&] { return IsOffloaded("k4"); });
}

TEST_F(PureDiskTSTest, SetExistingExpire) {
  const int kNum = 20;
  for (size_t i = 0; i < kNum; i++) {
    Run({"SETEX", absl::StrCat("k", i), "100", BuildString(256)});
  }
  ExpectConditionWithinTimeout([&] { return GetMetrics().tiered_stats.total_stashes > 1; });

  for (size_t i = 0; i < kNum; i++) {
    Run({"SETEX", absl::StrCat("k", i), "100", BuildString(256)});
  }

  for (size_t i = 0; i < kNum; i++) {
    auto resp = Run({"TTL", absl::StrCat("k", i)});
    EXPECT_THAT(resp, IntArg(100));
  }
}

TEST_F(PureDiskTSTest, Dump) {
  const int kNum = 10;
  for (size_t i = 0; i < kNum; i++) {
    Run({"SET", absl::StrCat("k", i), BuildString(3000)});  // big enough to trigger offloading.
  }

  ExpectConditionWithinTimeout([&] { return GetMetrics().tiered_stats.total_stashes == kNum; });

  auto resp = Run({"DUMP", "k0"});
  EXPECT_THAT(Run({"del", "k0"}), IntArg(1));
  resp = Run({"restore", "k0", "0", facade::ToSV(resp.GetBuf())});
  EXPECT_EQ(resp, "OK");
}

TEST_F(PureDiskTSTest, DebugObjHist) {
  SetFlag(&FLAGS_tiered_experimental_hash_support, true);
  UpdateFromFlags();
  const int kNum = 10;
  for (size_t i = 0; i < kNum; i++) {
    Run({"SET", absl::StrCat("k", i), BuildString(3000)});
  }
  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == kNum; });

  auto resp = Run({"DEBUG", "OBJHIST"});
  string hist = resp.GetString();
  EXPECT_THAT(hist, HasSubstr("Values - Data size (in-memory and tiered):\n"
                              "Count: 10 Average: 3000.0000"));
  EXPECT_THAT(hist, HasSubstr("Tiered values - Serialized size:\nCount: 10 "));

  // Offloaded hashes must be reported without touching their (absent) in-memory representation.
  Run({"FLUSHALL"});
  for (size_t i = 0; i < 100; ++i) {
    Run({"HSET", absl::StrCat("hash:", i), "field-a", BuildString(40, 'a'), "field-b",
         BuildString(40, 'b')});
  }
  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries > 0; });

  resp = Run({"DEBUG", "OBJHIST"});
  hist = resp.GetString();
  EXPECT_THAT(hist, HasSubstr("OBJECT:hash"));
  EXPECT_THAT(hist, HasSubstr("Values - Data size (in-memory and tiered):\nCount: 100 "));
  EXPECT_THAT(hist, HasSubstr("Tiered values - Serialized size:\n"));
}

TEST_F(PureDiskTSTest, OffloadedStringSnapshotPreservesMemcacheFlags) {
  SetFlag(&FLAGS_tiered_upload_threshold, 1.0f);
  InitWithDbFilename();

  constexpr uint32_t kFlags = 0x12345678;
  const string key = "mc-flags";
  const string value = BuildString(3000, 'm');
  ASSERT_EQ(Run({"SET", key, value, "_MCFLAGS", absl::StrCat(kFlags)}), "OK");

  auto is_offloaded_string_with_flags = [this, &key] {
    bool result = false;
    pp_->at(0)->AwaitBrief([&] {
      EngineShard* shard = EngineShard::tlocal();
      auto& db = namespaces->GetDefaultNamespace().GetDbSlice(shard->shard_id());
      auto it = db.GetDBTable(0)->prime.Find(key);
      result = IsValid(it) && it->second.IsExternal() && !it->second.IsCool() &&
               it->second.ObjType() == OBJ_STRING &&
               it->second.GetExternalRep() == CompactObj::ExternalRep::STRING &&
               it->second.HasFlag();
    });
    return result;
  };
  ExpectConditionWithinTimeout(is_offloaded_string_with_flags);
  ASSERT_TRUE(is_offloaded_string_with_flags());

  ASSERT_EQ(Run({"DEBUG", "RELOAD"}), "OK");

  EXPECT_THAT(
      RunMC(MemcacheParser::GET, key),
      ElementsAre(absl::StrCat("VALUE ", key, " ", kFlags, " ", value.size()), value, "END"));
}

// Snapshot baselines are built with UploadCopy on a decoder possibly shared with coalesced
// modify-reads. It must expose their modifications (post-image) without consuming them:
// their journal entries may never reach the replica, and NotifyFetched uploads afterwards.
TEST_F(TieredStorageTest, DecoderUploadCopyKeepsSharedState) {
  pp_->at(0)->AwaitBrief([] {
    // STRING: non-ascii bytes keep NONE encoding, so the raw slice equals the plain value.
    const string base(100, '\xF1');
    PrimeValue src{base};
    tiering::StringDecoder dec{src};
    dec.Initialize(base);
    dec.Write()->append(":1:");  // simulate a coalesced APPEND

    PrimeValue stub;
    stub.SetExternal(0, base.size(), CompactObj::ExternalRep::STRING);
    dec.UploadCopy(&stub);
    EXPECT_EQ(stub.ToString(), absl::StrCat(base, ":1:"));
    EXPECT_TRUE(dec.GetMetrics().modified);

    PrimeValue upload_target;
    upload_target.SetExternal(0, base.size(), CompactObj::ExternalRep::STRING);
    dec.Upload(&upload_target);  // NotifyFetched still sees the modification
    EXPECT_EQ(upload_target.ToString(), absl::StrCat(base, ":1:"));

    // SERIALIZED_MAP: same contract for hashes.
    auto lw = detail::ListpackWrap::WithCapacity(64);
    lw.Insert("f1", "v1", false);
    string blob{reinterpret_cast<const char*>(lw.GetPointer()), lw.UsedBytes()};
    zfree(lw.GetPointer());

    tiering::ListpackMapDecoder mdec;
    mdec.Initialize(blob);
    mdec.GetMutable()->Insert("f2", "v2", false);  // simulate a coalesced HSET

    PrimeValue mstub;
    mstub.SetExternal(0, blob.size(), CompactObj::ExternalRep::SERIALIZED_MAP);
    mdec.UploadCopy(&mstub);
    ASSERT_EQ(mstub.ObjType(), OBJ_HASH);
    auto view = detail::ListpackWrap::Readonly(static_cast<uint8_t*>(mstub.RObjPtr()));
    EXPECT_EQ(view.size(), 2u);
    EXPECT_TRUE(mdec.GetMetrics().modified);
  });
}

TEST_F(PureDiskTSTest, OffloadedHashSnapshotReload) {
  SetFlag(&FLAGS_tiered_experimental_hash_support, true);
  SetFlag(&FLAGS_tiered_upload_threshold, 1.0f);
  InitWithDbFilename();

  constexpr size_t kNumHashes = 100;
  auto key_for = [](size_t index) { return absl::StrCat("hash:", index); };
  // Individual fields stay listpack-compatible while each complete hash exceeds the tiering
  // minimum. Multiple hashes fill the small-bin pages and guarantee at least one offload.
  auto value_for = [](size_t index, char fill) {
    return absl::StrCat(BuildString(40, fill), ":", index);
  };

  for (size_t i = 0; i < kNumHashes; ++i) {
    Run({"HSET", key_for(i), "field-a", value_for(i, 'a'), "field-b", value_for(i, 'b')});
  }

  optional<size_t> target_index;
  auto find_offloaded_hash = [this, &target_index, &key_for] {
    bool result = false;
    pp_->at(0)->AwaitBrief([&] {
      EngineShard* shard = EngineShard::tlocal();
      auto& db = namespaces->GetDefaultNamespace().GetDbSlice(shard->shard_id());
      for (size_t i = 0; i < kNumHashes; ++i) {
        auto it = db.GetDBTable(0)->prime.Find(key_for(i));
        if (IsValid(it) && it->second.IsExternal() && !it->second.IsCool() &&
            it->second.ObjType() == OBJ_HASH &&
            it->second.GetExternalRep() == CompactObj::ExternalRep::SERIALIZED_MAP) {
          target_index = i;
          result = true;
          break;
        }
      }
    });
    return result;
  };
  ExpectConditionWithinTimeout(find_offloaded_hash);
  ASSERT_TRUE(target_index.has_value());
  const string target = key_for(*target_index);

  auto dump = Run({"DUMP", target});
  ASSERT_EQ(Run({"RESTORE", "restored-hash", "0", facade::ToSV(dump.GetBuf())}), "OK");
  EXPECT_EQ(Run({"TYPE", "restored-hash"}), "hash");
  EXPECT_THAT(Run({"HLEN", "restored-hash"}), IntArg(2));
  EXPECT_EQ(Run({"HGET", "restored-hash", "field-a"}), value_for(*target_index, 'a'));
  EXPECT_EQ(Run({"HGET", "restored-hash", "field-b"}), value_for(*target_index, 'b'));
  EXPECT_THAT(Run({"DEL", "restored-hash"}), IntArg(1));

  // COPY drives Renamer::SerializeSrc, the second DumpToString caller.
  EXPECT_THAT(Run({"COPY", target, "copied-hash"}), IntArg(1));
  EXPECT_EQ(Run({"TYPE", "copied-hash"}), "hash");
  EXPECT_THAT(Run({"HLEN", "copied-hash"}), IntArg(2));
  EXPECT_EQ(Run({"HGET", "copied-hash", "field-a"}), value_for(*target_index, 'a'));
  EXPECT_EQ(Run({"HGET", "copied-hash", "field-b"}), value_for(*target_index, 'b'));
  EXPECT_THAT(Run({"DEL", "copied-hash"}), IntArg(1));

  ASSERT_EQ(Run({"DEBUG", "RELOAD"}), "OK");

  EXPECT_THAT(Run({"DBSIZE"}), IntArg(kNumHashes));
  for (size_t i = 0; i < kNumHashes; ++i) {
    SCOPED_TRACE(i);
    const string key = key_for(i);
    EXPECT_EQ(Run({"TYPE", key}), "hash");
    EXPECT_THAT(Run({"HLEN", key}), IntArg(2));
    EXPECT_EQ(Run({"HGET", key, "field-a"}), value_for(i, 'a'));
    EXPECT_EQ(Run({"HGET", key, "field-b"}), value_for(i, 'b'));
  }
}

TEST_P(LatentCoolingTSTest, SimpleHash) {
  absl::FlagSaver saver;
  absl::SetFlag(&FLAGS_tiered_experimental_hash_support, true);
  absl::SetFlag(&FLAGS_tiered_upload_threshold, 0.0);  // never upload
  UpdateFromFlags();
  const auto baseline = GetMetrics().type_attributed_memory_bytes[OBJ_HASH];

  static constexpr size_t kNUM = 100;

  auto build_command = [](string_view key) {
    vector<string> cmd = {"HSET", string{key}};
    for (char c = 'a'; c <= 'z'; c++) {
      cmd.push_back(string{1, c});
      cmd.push_back(string{31, 'x'} + c);
    }
    return cmd;
  };

  // Create some hashes
  for (size_t i = 0; i < kNUM; i++) {
    Run(build_command(absl::StrCat("k", i)));
  }

  // Wait for all to be stashed or in end up in bins
  ExpectConditionWithinTimeout([this] {
    auto metrics = GetMetrics();
    size_t sum =
        metrics.tiered_stats.total_stashes + metrics.tiered_stats.small_bins_filling_entries_cnt;
    return sum == kNUM;
  });

  // Verify correctness
  for (size_t i = 0; i < kNUM; i++) {
    string key = absl::StrCat("k", i);
    EXPECT_THAT(Run({"HLEN", key}), IntArg(26));

    auto resp = Run({"HGET", key, string{1, 'f'}});
    auto v = string{31, 'x'} + 'f';
    EXPECT_EQ(resp, v);
  }

  // Start offloading
  SetFlag(&FLAGS_tiered_offload_threshold, 1.0);
  UpdateFromFlags();
  auto wait_offloaded = [this] {
    auto metrics = GetMetrics();
    size_t sum =
        metrics.db_stats[0].tiered_entries + metrics.tiered_stats.small_bins_filling_entries_cnt;
    return sum == kNUM;
  };

  // Wait for all offloads again
  ExpectConditionWithinTimeout(wait_offloaded);

  auto c_key = string{1, 'c'};

  // HDEL
  for (size_t i = 0; i < kNUM; i++) {
    string key = absl::StrCat("k", i);
    EXPECT_THAT(Run({"HDEL", key, c_key}), IntArg(1));
    EXPECT_THAT(Run({"HLEN", key}), IntArg(25));
  }

  // Wait for all offloads again
  ExpectConditionWithinTimeout(wait_offloaded);

  // HSET new field
  for (size_t i = 0; i < kNUM; i++) {
    string key = absl::StrCat("k", i);
    EXPECT_THAT(Run({"HSET", key, c_key, "Some new value"}), IntArg(1));
    EXPECT_THAT(Run({"HLEN", key}), IntArg(26));
    EXPECT_EQ(Run({"HGET", key, c_key}), "Some new value");
  }

  // Wait for all offloads again
  ExpectConditionWithinTimeout(wait_offloaded);

  // HSET replace field
  for (size_t i = 0; i < kNUM; i++) {
    string key = absl::StrCat("k", i);
    EXPECT_THAT(Run({"HSET", key, c_key, "Even more recent value"}), IntArg(0));
    EXPECT_EQ(Run({"HGET", key, c_key}), "Even more recent value");
    EXPECT_THAT(Run({"DEL", key}), IntArg(1));
  }
  EXPECT_EQ(GetMetrics().type_attributed_memory_bytes[OBJ_HASH], baseline);
}

// Regression: the hash field-TTL commands read/mutate the StringMap directly via pv.RObjPtr().
// On an offloaded (external, non-cool) hash that pointer is invalid, so they used to SIGSEGV in
// FieldExpireTime()/SetFieldsExpireTime(). They must now fail gracefully like HGETEX/HSETEX.
TEST_F(TieredStorageTest, HashFieldExpiryOnOffloaded) {
  absl::FlagSaver saver;
  absl::SetFlag(&FLAGS_tiered_experimental_hash_support, true);
  absl::SetFlag(&FLAGS_tiered_experimental_cooling, false);  // no in-memory copy -> truly external
  absl::SetFlag(&FLAGS_tiered_upload_threshold, 0.0);        // never upload back to memory
  UpdateFromFlags();

  static constexpr size_t kNUM = 100;
  auto build = [](string_view key) {
    vector<string> cmd = {"HSET", string{key}};
    for (char c = 'a'; c <= 'z'; c++) {
      cmd.push_back(string{1, c});
      cmd.push_back(string{31, 'x'} + c);
    }
    return cmd;
  };
  for (size_t i = 0; i < kNUM; i++)
    Run(build(absl::StrCat("k", i)));
  ExpectConditionWithinTimeout([this] {
    auto m = GetMetrics();
    return m.tiered_stats.total_stashes + m.tiered_stats.small_bins_filling_entries_cnt == kNUM;
  });

  SetFlag(&FLAGS_tiered_offload_threshold, 1.0);  // force eviction from memory
  UpdateFromFlags();
  auto offloaded = [this] {
    auto m = GetMetrics();
    return m.db_stats[0].tiered_entries + m.tiered_stats.small_bins_filling_entries_cnt == kNUM;
  };
  ExpectConditionWithinTimeout(offloaded);

  // Exercise every key: an offloaded (external) hash can't be inspected/mutated synchronously, so
  // the command must fail gracefully; an in-memory one returns a normal reply. Neither may crash.
  // FIELDTTL/FIELDEXPIRE go through the same FieldExpireTime()/SetFieldsExpireTime() path.
  size_t external_errors = 0;
  for (size_t i = 0; i < kNUM; i++) {
    string key = absl::StrCat("k", i);
    auto httl = Run({"HTTL", key, "FIELDS", "1", "a"});
    Run({"HPEXPIRETIME", key, "FIELDS", "1", "a"});
    Run({"HGETEX", key, "FIELDS", "1", "a"});
    Run({"HEXPIRE", key, "100", "FIELDS", "1", "a"});
    Run({"FIELDTTL", key, "a"});
    Run({"FIELDEXPIRE", key, "100", "a"});
    if (httl.type == RespExpr::ERROR)
      ++external_errors;
  }
  // At least one hash was genuinely external, so the guard (not a crash) handled it.
  EXPECT_GT(external_errors, 0u);

  // The server is still alive and the data is intact (read back through the tiered path).
  EXPECT_THAT(Run({"HLEN", "k0"}), IntArg(26));
  string expected_a = string{31, 'x'} + 'a';
  EXPECT_EQ(Run({"HGET", "k0", string{1, 'a'}}), expected_a);
}

// Offloaded small bin values reference their key back by (dbid, key) pair, so moving/renaming the
// key has to invalidate (delete) the offloaded value
TEST_F(PureDiskTSTest, RenameOffloadedSmallBin) {
  auto is_offloaded = [&](string_view key) {
    return pp_->at(0)->AwaitBrief([&] {
      auto& db = namespaces->GetDefaultNamespace().GetDbSlice(EngineShard::tlocal()->shard_id());
      auto it = db.GetDBTable(0)->prime.Find(key);
      return IsValid(it) && it->second.IsExternal();
    });
  };
  auto val = [](int i) { return string(600, char('a' + i)); };

  const int kNum = 16;
  for (int i = 0; i < kNum; i++)
    Run({"SET", absl::StrCat("k", i), val(i)});
  ExpectConditionWithinTimeout(
      [this] { return GetMetrics().tiered_stats.small_bins_entries_cnt >= 7u; });

  int victim = -1;
  for (int i = 0; i < kNum && victim < 0; i++)
    if (is_offloaded(absl::StrCat("k", i)))
      victim = i;
  ASSERT_GE(victim, 0);
  const string vkey = absl::StrCat("k", victim);

  ASSERT_EQ(Run({"RENAME", vkey, "moved"}), "OK");
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.pending_read_cnt == 0; });
  EXPECT_FALSE(is_offloaded("moved"));
  EXPECT_THAT(Run({"EXISTS", vkey}), IntArg(0));

  // Free the victim's shared page via defrag, then reuse it and check the renamed value survived.
  for (int i = 0; i < kNum; i++)
    if (i != victim)
      Run({"DEL", absl::StrCat("k", i)});
  for (int i = 0; i < kNum; i++)
    Run({"SET", absl::StrCat("r", i), string(600, char('0' + i % 10))});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.pending_read_cnt == 0; });
  EXPECT_EQ(Run({"GET", "moved"}), val(victim));

  Run({"FLUSHALL"});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.allocated_bytes == 0u; });
}

class ListNodeTieringTest : public TieredStorageTest {
  void SetUp() override {
    fs.emplace();
    SetFlag(&FLAGS_tiered_offload_threshold, 1.0f);
    SetFlag(&FLAGS_tiered_experimental_cooling, false);
    // One entry per QList node
    SetFlag(&FLAGS_list_max_listpack_size, 1);
    // Offload nodes at depth >= 2 from both ends
    SetFlag(&FLAGS_list_tiering_threshold, 2u);
    SetFlag(&FLAGS_tiered_experimental_list_support, true);
    TieredStorageTest::SetUp();
  }

 protected:
  void SaveWithConcurrentWrites();

  optional<absl::FlagSaver> fs;
};

// Push 6 large values; verify that at least one QList node is offloaded to disk.
TEST_F(ListNodeTieringTest, StashOccurs) {
  // 2048-byte values ensure QList creation on the very first RPUSH.
  // 6 pushes produce 6 nodes; CoolOff on the 5th push offloads node 2.
  const int kItems = 6;
  for (int i = 0; i < kItems; i++) {
    Run({"RPUSH", "mylist", BuildString(2048, static_cast<char>('a' + i))});
  }

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  EXPECT_GE(GetMetrics().tiered_stats.total_stashes, 1u);
}

TEST_F(ListNodeTieringTest, LLenCorrectAfterStash) {
  const int kItems = 6;
  for (int i = 0; i < kItems; i++) {
    Run({"RPUSH", "mylist", BuildString(2048, static_cast<char>('a' + i))});
  }

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  EXPECT_THAT(Run({"LLEN", "mylist"}), IntArg(kItems));

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });
}

// DEL a list that has fully-offloaded nodes.
TEST_F(ListNodeTieringTest, DeleteAfterStash) {
  const int kItems = 6;
  for (int i = 0; i < kItems; i++) {
    Run({"RPUSH", "mylist", BuildString(2048, static_cast<char>('a' + i))});
  }

  // Wait until stash is complete (io_pending cleared, offloaded=1) before DEL
  // to avoid the use-after-free path for a pending stash.
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  EXPECT_THAT(Run({"DEL", "mylist"}), IntArg(1));
  EXPECT_THAT(Run({"EXISTS", "mylist"}), IntArg(0));
}

// LRANGE all elements forces the QList iterator to call AccessForReads on every
// node, including those that were offloaded to disk. The onload_cb must
// synchronously restore node->entry before returning so LRANGE returns the
// correct values.
TEST_F(ListNodeTieringTest, LoadOccurs) {
  const int kItems = 6;
  vector<string> expected;
  for (int i = 0; i < kItems; i++) {
    string val = BuildString(2048, static_cast<char>('a' + i));
    expected.push_back(val);
    Run({"RPUSH", "mylist", val});
  }

  // Wait for at least one interior node to be offloaded.
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  // LRANGE 0 -1 must traverse all nodes, triggering onload_cb for offloaded
  // interior nodes, and return the correct values.
  auto resp = Run({"LRANGE", "mylist", "0", "-1"});
  const auto& elements = resp.GetVec();
  ASSERT_EQ(static_cast<int>(elements.size()), kItems);
  for (int i = 0; i < kItems; i++) {
    EXPECT_EQ(elements[i].GetString(), expected[i]) << "index " << i;
  }

  // LLEN must still be correct after the load.
  EXPECT_THAT(Run({"LLEN", "mylist"}), IntArg(kItems));
}

// Verify that every element read back from a list with offloaded matches the original.
TEST_F(ListNodeTieringTest, StashedDataMatchesOnLoad) {
  const int kItems = 8;

  // Build values with a unique fill character per position so any swap or
  // corruption is immediately visible.
  vector<string> expected;
  for (int i = 0; i < kItems; i++) {
    expected.push_back(BuildString(2048, static_cast<char>('A' + i)));
    Run({"RPUSH", "mylist", expected.back()});
  }

  // Wait until at least one interior node has been flushed to disk.
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  const auto fetches_before = GetMetrics().tiered_stats.total_fetches;

  // Read every element individually via LINDEX — this forces node-level access
  // and triggers onload_cb for each offloaded node.
  for (int i = 0; i < kItems; i++) {
    auto resp = Run({"LINDEX", "mylist", absl::StrCat(i)});
    EXPECT_EQ(resp, expected[i]) << "LINDEX mismatch at position " << i;
  }

  // At least one fetch must have gone to disk .
  EXPECT_GT(GetMetrics().tiered_stats.total_fetches, fetches_before);

  // Also verify the bulk read path returns identical data.
  auto resp = Run({"LRANGE", "mylist", "0", "-1"});
  const auto& elements = resp.GetVec();
  ASSERT_EQ(static_cast<int>(elements.size()), kItems);
  for (int i = 0; i < kItems; i++) {
    EXPECT_EQ(elements[i].GetString(), expected[i]) << "LRANGE mismatch at position " << i;
  }

  EXPECT_THAT(Run({"LLEN", "mylist"}), IntArg(kItems));
}

// DEL a list whose interior nodes have io_pending=1 (stash in flight).
TEST_F(ListNodeTieringTest, DeleteWhileNodePending) {
  const int kItems = 6;
  for (int i = 0; i < kItems; i++) {
    Run({"RPUSH", "mylist", BuildString(2048, static_cast<char>('a' + i))});
  }

  // DEL immediately — do NOT wait for stashes to complete.
  EXPECT_THAT(Run({"DEL", "mylist"}), IntArg(1));
  EXPECT_THAT(Run({"EXISTS", "mylist"}), IntArg(0));

  // Drain any still-in-flight stash I/Os so allocation counters are final.
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.pending_stash_cnt == 0; });

  auto metrics = GetMetrics();
  EXPECT_EQ(metrics.db_stats[0].tiered_entries, 0u);

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.allocated_bytes == 0; });
}

// RENAME a list whose interior nodes are fully offloaded.
TEST_F(ListNodeTieringTest, RenameWithStashedNodes) {
  const int kItems = 6;
  vector<string> expected;
  for (int i = 0; i < kItems; i++) {
    expected.push_back(BuildString(2048, static_cast<char>('a' + i)));
    Run({"RPUSH", "src", expected.back()});
  }

  // Wait for interior nodes to be fully offloaded to disk.
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  // RENAME fetches data from disk (for offloaded nodes), creates the destination
  // key, and deletes the source — all node delete_cb calls must not crash.
  EXPECT_EQ(Run({"RENAME", "src", "dst"}), "OK");
  EXPECT_THAT(Run({"EXISTS", "src"}), IntArg(0));
  EXPECT_THAT(Run({"LLEN", "dst"}), IntArg(kItems));

  // Verify every element is intact after the rename.
  for (int i = 0; i < kItems; i++) {
    EXPECT_EQ(Run({"LINDEX", "dst", absl::StrCat(i)}), expected[i]) << "index " << i;
  }

  auto metrics = GetMetrics();
  EXPECT_EQ(metrics.db_stats[0].tiered_entries, 0u);  // after reads nodes come back to memory
}

// RENAME a list while its nodes are still io_pending (stash in flight).
TEST_F(ListNodeTieringTest, RenameWhileNodesPending) {
  const int kItems = 6;
  vector<string> expected;
  for (int i = 0; i < kItems; i++) {
    expected.push_back(BuildString(2048, static_cast<char>('a' + i)));
    Run({"RPUSH", "src", expected.back()});
  }

  // RENAME immediately without waiting for stash I/Os to complete.
  EXPECT_EQ(Run({"RENAME", "src", "dst"}), "OK");
  EXPECT_THAT(Run({"EXISTS", "src"}), IntArg(0));
  EXPECT_THAT(Run({"LLEN", "dst"}), IntArg(kItems));

  // Verify data integrity in the renamed key.
  for (int i = 0; i < kItems; i++) {
    EXPECT_EQ(Run({"LINDEX", "dst", absl::StrCat(i)}), expected[i]) << "index " << i;
  }

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.pending_stash_cnt == 0; });
}

// PEXPIRE a list while its nodes are fully offloaded.
TEST_F(ListNodeTieringTest, ExpireListWithStashedNodes) {
  const int kItems = 6;
  for (int i = 0; i < kItems; i++) {
    Run({"RPUSH", "mylist", BuildString(2048, static_cast<char>('a' + i))});
  }

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  // Set a 1 ms TTL and advance time past it.
  Run({"PEXPIRE", "mylist", "1"});
  AdvanceTime(10);

  // Trigger expiry collection.
  Run({"SET", "trigger", "x"});

  EXPECT_THAT(Run({"EXISTS", "mylist"}), IntArg(0));

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.pending_stash_cnt == 0; });

  auto metrics = GetMetrics();
  EXPECT_EQ(metrics.db_stats[0].tiered_entries, 0u);

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.allocated_bytes == 0; });
}

// PEXPIRE a list while its nodes are still io_pending (stash in flight)
TEST_F(ListNodeTieringTest, ExpireListWhileNodesPending) {
  const int kItems = 6;
  for (int i = 0; i < kItems; i++) {
    Run({"RPUSH", "mylist", BuildString(2048, static_cast<char>('a' + i))});
  }

  // Set TTL and advance time before awaiting any stash completion.
  Run({"PEXPIRE", "mylist", "1"});
  AdvanceTime(10);
  Run({"SET", "trigger", "x"});

  EXPECT_THAT(Run({"EXISTS", "mylist"}), IntArg(0));

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.pending_stash_cnt == 0; });

  auto metrics = GetMetrics();
  EXPECT_EQ(metrics.db_stats[0].tiered_entries, 0u);

  // Wait so that all allocated bytes for stashed nodes are freed
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.allocated_bytes == 0; });
}

// FLUSHALL while list nodes are io_pending (stash in flight) or fully offloaded.
TEST_F(ListNodeTieringTest, FlushAllWithTieredListNodes) {
  const int kLists = 4;
  const int kItems = 6;

  for (int l = 0; l < kLists; l++) {
    string key = absl::StrCat("list", l);
    for (int i = 0; i < kItems; i++) {
      Run({"RPUSH", key, BuildString(2048, static_cast<char>('a' + i))});
    }
  }

  // Wait for at least some nodes to be stashed across any list.
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  // FLUSHALL while more stashes may be in flight (mixed pending/stashed state).
  Run({"FLUSHALL"});

  for (int l = 0; l < kLists; l++) {
    EXPECT_THAT(Run({"EXISTS", absl::StrCat("list", l)}), IntArg(0));
  }

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.pending_stash_cnt == 0; });

  auto metrics = GetMetrics();
  EXPECT_EQ(metrics.db_stats[0].tiered_entries, 0u);

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.allocated_bytes == 0; });
}

// LPOP exhausts a list whose interior nodes were offloaded to disk..
TEST_F(ListNodeTieringTest, LPopStashedNodes) {
  const int kItems = 8;
  vector<string> expected;
  for (int i = 0; i < kItems; i++) {
    expected.push_back(BuildString(2048, static_cast<char>('A' + i)));
    Run({"RPUSH", "mylist", expected.back()});
  }

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  // Pop every element and verify order and content.
  for (int i = 0; i < kItems; i++) {
    EXPECT_EQ(Run({"LPOP", "mylist"}), expected[i]) << "pop index " << i;
  }

  // List must be gone after all elements are popped.
  EXPECT_THAT(Run({"EXISTS", "mylist"}), IntArg(0));
}

// Node loads and stash completions during a mutating list operation must not be double counted
// by the key's memory updater.
TEST_F(ListNodeTieringTest, MemoryAccountingWithStashedNodes) {
  const auto baseline = GetMetrics().type_attributed_memory_bytes[OBJ_LIST];
  auto list_memory = [this] { return GetMetrics().db_stats[0].memory_usage_by_type[OBJ_LIST]; };

  const int kItems = 12;
  for (int i = 0; i < kItems; i++)
    Run({"RPUSH", "mylist", BuildString(2048, static_cast<char>('A' + i))});

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 3; });

  for (int i = 0; i < kItems - 1; i++) {
    Run({"LPOP", "mylist"});
    // Pushing to the tail triggers more offloads that may complete during the next pop's load.
    Run({"RPUSH", "mylist", BuildString(2048, 'z')});
  }

  Run({"DEL", "mylist"});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.pending_stash_cnt == 0; });
  EXPECT_EQ(list_memory(), 0u);
  EXPECT_EQ(GetMetrics().type_attributed_memory_bytes[OBJ_LIST], baseline);
}

// MOVE a list whose interior nodes are fully offloaded to a different DB.
TEST_F(ListNodeTieringTest, MoveWithStashedNodes) {
  const int kItems = 6;
  vector<string> expected;
  for (int i = 0; i < kItems; i++) {
    expected.push_back(BuildString(2048, static_cast<char>('a' + i)));
    Run({"RPUSH", "src", expected.back()});
  }

  // Wait for interior nodes to be fully offloaded to disk.
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  // MOVE to db 1 — SetDbIndex materializes all offloaded nodes.
  EXPECT_THAT(Run({"MOVE", "src", "1"}), IntArg(1));
  EXPECT_THAT(Run({"EXISTS", "src"}), IntArg(0));

  // Verify the key exists in db 1 with correct length and contents.
  Run({"SELECT", "1"});
  EXPECT_THAT(Run({"LLEN", "src"}), IntArg(kItems));
  for (int i = 0; i < kItems; i++) {
    EXPECT_EQ(Run({"LINDEX", "src", absl::StrCat(i)}), expected[i]) << "index " << i;
  }

  // No nodes should remain offloaded after the move.
  // auto metrics = GetMetrics();
  // EXPECT_EQ(metrics.db_stats[1].tiered_entries, 0u);
}

// MOVE a list whose interior nodes are still io_pending (stash in flight).
TEST_F(ListNodeTieringTest, MoveWhileNodesPending) {
  const int kItems = 6;
  vector<string> expected;
  for (int i = 0; i < kItems; i++) {
    expected.push_back(BuildString(2048, static_cast<char>('a' + i)));
    Run({"RPUSH", "src", expected.back()});
  }

  // MOVE immediately without waiting for stash I/Os to complete.
  EXPECT_THAT(Run({"MOVE", "src", "1"}), IntArg(1));
  EXPECT_THAT(Run({"EXISTS", "src"}), IntArg(0));

  // Drain any in-flight stash I/Os.
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.pending_stash_cnt == 0; });

  // Verify the key exists in db 1 with correct length and contents.
  Run({"SELECT", "1"});
  EXPECT_THAT(Run({"LLEN", "src"}), IntArg(kItems));
  for (int i = 0; i < kItems; i++) {
    EXPECT_EQ(Run({"LINDEX", "src", absl::StrCat(i)}), expected[i]) << "index " << i;
  }

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.allocated_bytes == 0; });
}

// RPOP exhausts a list from the tail side
// TODO: disabled - tiered list-node completions double-apply obj_memory_usage deltas
// inside the AutoUpdater window, tripping DCHECK_GE in DbSlice::FindMutableInternal.
TEST_F(ListNodeTieringTest, DISABLED_RPopStashedNodes) {
  const int kItems = 8;
  vector<string> expected;
  for (int i = 0; i < kItems; i++) {
    expected.push_back(BuildString(2048, static_cast<char>('A' + i)));
    Run({"RPUSH", "mylist", expected.back()});
  }

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  // Pop from tail → values arrive in reverse order.
  for (int i = kItems - 1; i >= 0; i--) {
    EXPECT_EQ(Run({"RPOP", "mylist"}), expected[i]) << "pop index " << i;
  }

  EXPECT_THAT(Run({"EXISTS", "mylist"}), IntArg(0));
}

TEST_F(ListNodeTieringTest, PushAfterOffloadedNodePromotedToTail) {
  // Allow appending into an existing tail listpack after it is promoted by LTRIM.
  SetFlag(&FLAGS_list_max_listpack_size, -2);

  const int kItems = 10;
  for (int i = 0; i < kItems; i++) {
    Run({"RPUSH", "mylist", BuildString(3000, static_cast<char>('A' + i))});
  }

  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  const int kTrimmedItems = 6;
  EXPECT_EQ(Run({"LTRIM", "mylist", "0", "5"}), "OK");

  string appended = BuildString(64, 'z');
  EXPECT_THAT(Run({"RPUSH", "mylist", appended}), IntArg(kTrimmedItems + 1));
  EXPECT_EQ(Run({"RPOP", "mylist"}), appended);
  EXPECT_THAT(Run({"LLEN", "mylist"}), IntArg(kTrimmedItems));
}

// Reading an offloaded node from disk suspends the snapshot in the middle of the list entry. Writes
// that serialize other buckets meanwhile must not interleave their bytes with the entry. They write
// to another db, so their SELECTDB lands between the list's chunks.
void ListNodeTieringTest::SaveWithConcurrentWrites() {
  const int kLists = 50, kItems = 8, kKeys = 2000;
  vector<vector<string>> expected(kLists);
  for (int l = 0; l < kLists; l++) {
    for (int i = 0; i < kItems; i++) {
      expected[l].push_back(BuildString(2048, static_cast<char>('A' + (l + i) % 26)));
      Run({"RPUSH", absl::StrCat("list:", l), expected[l].back()});
    }
  }
  ExpectConditionWithinTimeout([&] { return GetMetrics().tiered_stats.total_stashes >= kLists; });

  Run({"SELECT", "1"});
  for (int k = 0; k < kKeys; k++)
    Run({"SET", absl::StrCat("key:", k), "v"});
  Run({"SELECT", "0"});

  // Each write serializes the bucket of its key if the snapshot has not reached it yet.
  atomic_bool saved{false};
  auto writer = pp_->at(0)->LaunchFiber([&] {
    Run("writer", {"SELECT", "1"});
    for (int k = 0; !saved.load(memory_order_relaxed); k = (k + 1) % kKeys) {
      Run("writer", {"SET", absl::StrCat("key:", k), "w"});
      ThisFiber::SleepFor(10us);  // let the proactor poll io completions
    }
  });
  EXPECT_EQ(Run({"SAVE"}), "OK");
  saved.store(true, memory_order_relaxed);
  writer.Join();

  ASSERT_EQ(Run({"DEBUG", "RELOAD", "NOSAVE"}), "OK");
  EXPECT_THAT(Run({"DBSIZE"}), IntArg(kLists));
  for (int l = 0; l < kLists; l++) {
    auto resp = Run({"LRANGE", absl::StrCat("list:", l), "0", "-1"});
    ASSERT_THAT(resp, ArrLen(kItems)) << "list " << l;
    for (int i = 0; i < kItems; i++)
      EXPECT_EQ(resp.GetVec()[i].GetString(), expected[l][i]) << "list " << l << " index " << i;
  }
  Run({"SELECT", "1"});
  EXPECT_THAT(Run({"DBSIZE"}), IntArg(kKeys));
  Run({"SELECT", "0"});
}

// Tagged chunks: the disk read is a consume point.
TEST_F(ListNodeTieringTest, SaveWithConcurrentWritesWhileLoadingNodes) {
  InitWithDbFilename();
  SaveWithConcurrentWrites();
  CleanupSnapshots();
}

// Without tagged chunks, the stream mutex keeps other writers out of the entry.
TEST_F(ListNodeTieringTest, SaveWithConcurrentWritesWhileLoadingNodesUntagged) {
  SetFlag(&FLAGS_serialization_tagged_chunks, false);
  InitWithDbFilename();
  SaveWithConcurrentWrites();
  CleanupSnapshots();
}

// Without tagged chunks, a write serializing a list holds the stream mutex while it reads a node
// from disk. The snapshot fiber must not flush (and compress) the partial list meanwhile.
TEST_F(ListNodeTieringTest, SaveWithListWritesWhileLoadingNodesUntagged) {
  SetFlag(&FLAGS_serialization_tagged_chunks, false);
  InitWithDbFilename();

  // 2KB items, so a partial list passes the 8KB flush threshold after a few nodes.
  const int kLists = 50, kItems = 12;
  vector<vector<string>> expected(kLists);
  for (int l = 0; l < kLists; l++) {
    for (int i = 0; i < kItems; i++) {
      expected[l].push_back(BuildString(2048, static_cast<char>('A' + (l + i) % 26)));
      Run({"RPUSH", absl::StrCat("list:", l), expected[l].back()});
    }
  }

  // Wait until the inner nodes of every list are on disk.
  ExpectConditionWithinTimeout([&] { return GetMetrics().tiered_stats.total_stashes >= kLists; });

  // Each push serializes its list if the snapshot has not reached it yet.
  atomic_bool saved{false};
  auto writer = pp_->at(0)->LaunchFiber([&] {
    for (int l = 0; !saved.load(memory_order_relaxed); l = (l + 1) % kLists) {
      Run("writer", {"RPUSH", absl::StrCat("list:", l), "w"});

      // Let the proactor poll io completions.
      ThisFiber::SleepFor(10us);
    }
  });
  EXPECT_EQ(Run({"SAVE"}), "OK");
  saved.store(true, memory_order_relaxed);
  writer.Join();

  // A list cut by a flush fails to load.
  ASSERT_EQ(Run({"DEBUG", "RELOAD", "NOSAVE"}), "OK");
  EXPECT_THAT(Run({"DBSIZE"}), IntArg(kLists));
  for (int l = 0; l < kLists; l++) {
    auto resp = Run({"LRANGE", absl::StrCat("list:", l), "0", "-1"});
    ASSERT_GE(resp.GetVec().size(), size_t(kItems)) << "list " << l;

    // Pushes that precede the snapshot cut are in it.
    for (size_t i = 0; i < resp.GetVec().size(); i++) {
      const string& want = i < kItems ? expected[l][i] : "w";
      EXPECT_EQ(resp.GetVec()[i].GetString(), want) << "list " << l << " index " << i;
    }
  }
  CleanupSnapshots();
}

TEST_F(ListNodeTieringTest, RdbSaveRejected) {
  InitWithDbFilename();
  EXPECT_THAT(Run({"SAVE", "RDB"}), ErrArg("not supported"));
  CleanupSnapshots();
}

// Test MEMORY DECOMMIT COOL command flushes the cool queue
TEST_P(LatentCoolingTSTest, MemoryDecommitCool) {
  absl::FlagSaver saver;
  SetFlag(&FLAGS_tiered_experimental_cooling, true);  // Ensure cooling is enabled
  SetFlag(&FLAGS_tiered_offload_threshold, 0.0f);     // Force offloading
  UpdateFromFlags();

  const int kMin = 256;
  const int kMax = tiering::kPageSize + 10;

  // Create entries that will be cooled down
  for (size_t i = kMin; i < kMax; i++) {
    Run({"SET", absl::StrCat("k", i), BuildString(i)});
  }

  // Wait for entries to be stashed and cooled
  ExpectConditionWithinTimeout(
      [this] { return GetMetrics().tiered_stats.total_stashes >= kMax - kMin - 1; });

  // Get metrics before decommit
  auto metrics_before = GetMetrics();
  ASSERT_GT(metrics_before.tiered_stats.cold_storage_bytes, 0)
      << "Should have cool storage data before decommit";

  // Call MEMORY DECOMMIT COOL
  auto response = Run({"MEMORY", "DECOMMIT", "COOL"});
  ASSERT_EQ(response, "OK");

  // Get metrics after decommit and verify cool queue was flushed
  auto metrics_after = GetMetrics();
  EXPECT_EQ(metrics_after.tiered_stats.cold_storage_bytes, 0)
      << "Cool queue should be flushed after MEMORY DECOMMIT COOL";
  for (int type : {int(OBJ_STRING), kUntrackedMemory}) {
    EXPECT_LT(metrics_after.type_attributed_memory_bytes[type],
              metrics_before.type_attributed_memory_bytes[type])
        << type;
  }
}

// Ensure that uploading still happens even if the memory if occupied by cool entries.
// Uploading should start evicting those to make room for itself, otherwise the cache flow
// might be blocked unless the cold entries are read or evicted due to real memory pressure
TEST_F(TieredStorageTest, CoolQueueDoesNotBlockUpload) {
  absl::FlagSaver saver;
  SetFlag(&FLAGS_tiered_experimental_cooling, true);
  SetFlag(&FLAGS_tiered_offload_threshold, 1.0f);  // always offload
  SetFlag(&FLAGS_tiered_upload_threshold, 0.5f);   // upload only when >50% of maxmemory is free
  UpdateFromFlags();

  const string value = BuildString(tiering::kPageSize);  // occupies a whole page

  struct ShardView {
    int64_t upload_budget = 0;
    size_t cool_bytes = 0;
    ssize_t memory_budget = 0;
  };
  auto view = [&] {
    ShardView v;
    pp_->at(0)->AwaitBrief([&] {
      EngineShard* shard = EngineShard::tlocal();
      auto* ts = shard->tiered_storage();
      auto& db = namespaces->GetDefaultNamespace().GetDbSlice(shard->shard_id());
      v.upload_budget = ts->UploadBudget();
      v.cool_bytes = ts->CoolMemoryUsage();
      v.memory_budget = db.memory_budget();
    });
    return v;
  };

  // Phase A: create a few values and push them fully to disk (out of the cool queue), so that
  // reading them later must go through the disk-fetch/upload path in NotifyFetched.
  const int kExt = 10;
  for (int i = 0; i < kExt; i++)
    Run({"SET", absl::StrCat("ext:", i), value});
  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == kExt; });

  pp_->at(0)->AwaitBrief([] { EngineShard::tlocal()->tiered_storage()->ReclaimMemory(SIZE_MAX); });
  ASSERT_EQ(view().cool_bytes, 0u) << "cool queue should be flushed";

  // Phase B: build a large cool pile from other keys. These stay resident in the cool queue.
  const int kCool = 300;
  for (int i = 0; i < kCool; i++)
    Run({"SET", absl::StrCat("cool:", i), value});
  ExpectConditionWithinTimeout(
      [&] { return GetMetrics().db_stats[0].tiered_entries >= kExt + kCool; });
  ExpectConditionWithinTimeout([&] { return GetMetrics().tiered_stats.cold_storage_bytes > 0; });

  // Shrink maxmemory so that free memory hovers just above the upload threshold, i.e.
  // UploadBudget() is slightly negative while the cool pile is large and fully reclaimable.
  const int64_t kMargin = 128 * 1024;
  pp_->at(0)->AwaitBrief([&] {
    // memory_budget() lags until the next heartbeat, so read the current usage.
    int64_t used = EngineShard::tlocal()->UsedMemory();  // single shard
    // UploadBudget = (max - used) - 0.5 * max = 0.5 * max - used; solve for == -kMargin.
    max_memory_limit = 2 * (used - kMargin);
  });

  // Let the heartbeat recompute the budget and confirm the problematic state.
  ExpectConditionWithinTimeout([&] { return view().upload_budget < 0; });
  auto before = view();
  ASSERT_LT(before.upload_budget, 0);
  ASSERT_GT(before.cool_bytes, size_t(kMargin))
      << "cool pile should dwarf the deficit and be reclaimable";
  const size_t uploads_before = GetMetrics().tiered_stats.total_uploads;

  // The first read only marks the values, so it must not evict any cool entries.
  for (int i = 0; i < kExt; i++)
    EXPECT_EQ(Run({"GET", absl::StrCat("ext:", i)}), value);
  EXPECT_EQ(view().cool_bytes, before.cool_bytes);
  EXPECT_EQ(GetMetrics().tiered_stats.total_uploads, uploads_before);

  // If dropping all cool entries can't make enough room, they are kept and nothing is uploaded.
  SetFlag(&FLAGS_tiered_upload_threshold, 1.0f);
  UpdateFromFlags();
  for (int i = 0; i < kExt; i++)
    EXPECT_EQ(Run({"GET", absl::StrCat("ext:", i)}), value);
  EXPECT_EQ(view().cool_bytes, before.cool_bytes);
  EXPECT_EQ(GetMetrics().tiered_stats.total_uploads, uploads_before);
  SetFlag(&FLAGS_tiered_upload_threshold, 0.5f);
  UpdateFromFlags();

  // Now the next read triggers an upload.
  for (int i = 0; i < kExt; i++)
    EXPECT_EQ(Run({"GET", absl::StrCat("ext:", i)}), value);

  // With the fix, reads reclaim the stale cool pile and bring accessed values back to RAM.
  ExpectConditionWithinTimeout(
      [&] { return GetMetrics().tiered_stats.total_uploads > uploads_before; });
  auto metrics = GetMetrics();
  EXPECT_GT(metrics.tiered_stats.total_uploads, uploads_before)
      << "negative UploadBudget with a large cool queue blocked uploads";
  EXPECT_LT(metrics.tiered_stats.cold_storage_bytes, before.cool_bytes)
      << "cool pile was never reclaimed to make room for uploads";
}

// Writes are rejected above maxmemory even if most of it is taken by cool entries. The heartbeat
// must reclaim them on its own, without offloading values that are in use.
// Runs with and without heartbeat eviction, which reclaims cool entries as well.
class CoolReclaimTSTest : public TieredStorageTest, public testing::WithParamInterface<bool> {};

INSTANTIATE_TEST_SUITE_P(HeartbeatEviction, CoolReclaimTSTest, testing::Bool());

TEST_P(CoolReclaimTSTest, CoolEntriesReclaimedAboveMemoryLimit) {
  absl::FlagSaver saver;
  SetFlag(&FLAGS_enable_heartbeat_eviction, GetParam());
  SetFlag(&FLAGS_eviction_memory_budget_threshold, 0.0);  // evict only what exceeds the limit
  SetFlag(&FLAGS_tiered_experimental_cooling, true);
  SetFlag(&FLAGS_tiered_offload_threshold, 0.0f);  // no offloading while cool memory remains
  SetFlag(&FLAGS_tiered_upload_threshold, 0.0f);
  UpdateFromFlags();

  const size_t kNum = 300;
  const string value = BuildString(tiering::kPageSize);
  for (size_t i = 0; i < kNum; i++)
    Run({"SET", absl::StrCat("k", i), value});
  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == kNum; });

  // Warm up a single value, all others stay cool
  EXPECT_EQ(Run({"GET", "k0"}), value);

  // Exceed the limit by less than what the cool entries occupy
  const size_t kExcess = 128 * 1024;
  const size_t cool_before = GetMetrics().tiered_stats.cold_storage_bytes;
  ASSERT_GT(cool_before, 4 * kExcess);
  pp_->at(0)->AwaitBrief([&] { max_memory_limit = EngineShard::tlocal()->UsedMemory() - kExcess; });

  ExpectConditionWithinTimeout([this] {
    return pp_->at(0)->AwaitBrief(
        [] { return EngineShard::tlocal()->UsedMemory() <= max_memory_limit.load(); });
  });

  // Only the excess is reclaimed and the value in use stays in memory. Eviction and tiering can
  // both reclaim the same excess within a single heartbeat, as they share the budget computed
  // before them.
  const size_t max_reclaimed = GetParam() ? kExcess * 3 : kExcess * 3 / 2;
  auto metrics = GetMetrics();
  EXPECT_LT(metrics.tiered_stats.cold_storage_bytes, cool_before);
  EXPECT_GT(metrics.tiered_stats.cold_storage_bytes, cool_before - max_reclaimed);
  EXPECT_EQ(metrics.tiered_stats.total_offloading_stashes, 0u);
  EXPECT_EQ(metrics.db_stats[0].tiered_entries, kNum - 1);
}

// bitops commands must work on values that tiering has offloaded to disk.
// PureDiskTSTest makes a stashed value fully external (no cool in-memory copy).

namespace {
// A `len`-byte string (large enough to offload) with the given bytes set.
string MakeBitmap(std::initializer_list<std::pair<size_t, uint8_t>> set_bytes, size_t len = 4096) {
  string s(len, '\0');
  for (auto [idx, val] : set_bytes)
    s[idx] = static_cast<char>(val);
  return s;
}
}  // namespace

TEST_F(PureDiskTSTest, BitopsGetBitOnExternal) {
  Run({"SET", "bm", MakeBitmap({{0, 0x80}, {1, 0x01}})});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  EXPECT_EQ(1, CheckedInt({"GETBIT", "bm", "0"}));
  EXPECT_EQ(0, CheckedInt({"GETBIT", "bm", "1"}));
  EXPECT_EQ(1, CheckedInt({"GETBIT", "bm", "15"}));
  EXPECT_EQ(0, CheckedInt({"GETBIT", "bm", "100"}));
  EXPECT_EQ(0, CheckedInt({"GETBIT", "bm", "999999"}));
}

TEST_F(PureDiskTSTest, BitopsSetBitOnExternal) {
  Run({"SET", "bm", MakeBitmap({{0, 0x80}})});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  EXPECT_EQ(0, CheckedInt({"SETBIT", "bm", "5", "1"}));
  EXPECT_EQ(1, CheckedInt({"SETBIT", "bm", "0", "0"}));
  EXPECT_EQ(0, CheckedInt({"GETBIT", "bm", "0"}));
  EXPECT_EQ(1, CheckedInt({"GETBIT", "bm", "5"}));
}

TEST_F(PureDiskTSTest, BitopsBitCountOnExternal) {
  Run({"SET", "bm", MakeBitmap({{0, 0xFF}, {1, 0x0F}})});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  EXPECT_EQ(12, CheckedInt({"BITCOUNT", "bm"}));
  EXPECT_EQ(8, CheckedInt({"BITCOUNT", "bm", "0", "0"}));
  EXPECT_EQ(4, CheckedInt({"BITCOUNT", "bm", "1", "1"}));
}

TEST_F(PureDiskTSTest, BitopsBitPosOnExternal) {
  Run({"SET", "bm", MakeBitmap({{2, 0x40}})});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  EXPECT_EQ(17, CheckedInt({"BITPOS", "bm", "1"}));
  EXPECT_EQ(0, CheckedInt({"BITPOS", "bm", "0"}));
}

TEST_F(PureDiskTSTest, BitopsBitOpAndOnExternal) {
  Run({"SET", "k1", MakeBitmap({{0, 0xFF}})});
  Run({"SET", "k2", MakeBitmap({{0, 0x0F}})});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 2; });

  EXPECT_EQ(4096, CheckedInt({"BITOP", "AND", "dest", "k1", "k2"}));
  EXPECT_EQ(4, CheckedInt({"BITCOUNT", "dest", "0", "0"}));
}

TEST_F(PureDiskTSTest, BitopsBitOpNotOnExternal) {
  Run({"SET", "k1", MakeBitmap({{0, 0xFF}})});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  EXPECT_EQ(4096, CheckedInt({"BITOP", "NOT", "dest", "k1"}));
  EXPECT_EQ(0, CheckedInt({"BITCOUNT", "dest", "0", "0"}));
  EXPECT_EQ(8, CheckedInt({"BITCOUNT", "dest", "1", "1"}));
}

TEST_F(PureDiskTSTest, BitopsBitFieldGetOnExternal) {
  Run({"SET", "bm", MakeBitmap({{0, 0xFF}})});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  EXPECT_THAT(Run({"BITFIELD", "bm", "GET", "u8", "0"}), RespArray(ElementsAre(IntArg(255))));
}

TEST_F(PureDiskTSTest, BitopsBitFieldModifyOnExternal) {
  Run({"SET", "bm", MakeBitmap({{0, 0x00}})});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  EXPECT_THAT(Run({"BITFIELD", "bm", "SET", "u8", "0", "200"}), RespArray(ElementsAre(IntArg(0))));
  EXPECT_THAT(Run({"BITFIELD", "bm", "INCRBY", "u8", "0", "5"}),
              RespArray(ElementsAre(IntArg(205))));
}

TEST_F(PureDiskTSTest, BitopsBitFieldRoOnExternal) {
  Run({"SET", "bm", MakeBitmap({{0, 0x2A}})});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  EXPECT_THAT(Run({"BITFIELD_RO", "bm", "GET", "u8", "0"}), RespArray(ElementsAre(IntArg(42))));
}

// INCRBYFLOAT must not GetSlice() an offloaded value. The value is a valid float
// padded to fill a page so it offloads.
TEST_F(PureDiskTSTest, IncrByFloatOnExternal) {
  const string val = "3.5" + string(4093, '0');
  Run({"SET", "num", val});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });
  ASSERT_GE(GetMetrics().db_stats[0].tiered_entries, 1u);

  EXPECT_EQ(Run({"INCRBYFLOAT", "num", "1.5"}), "5");
  EXPECT_EQ(Run({"GET", "num"}), "5");
}

// A prior read marks the value touched, so the INCRBYFLOAT read warms it back into
// memory (non-external); Delete must be gated on a fresh IsExternal() re-check.
TEST_F(PureDiskTSTest, IncrByFloatOnExternalWarmedUp) {
  const string val = "3.5" + string(4093, '0');
  Run({"SET", "num", val});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });
  ASSERT_GE(GetMetrics().db_stats[0].tiered_entries, 1u);
  Run({"GET", "num"});  // touch: the next read uploads the value

  EXPECT_EQ(Run({"INCRBYFLOAT", "num", "1.5"}), "5");
  EXPECT_EQ(Run({"GET", "num"}), "5");
}

// Memcached APPEND goes through ExtendOrSkip -> ExtendExisting -> GetSlice()
// (unlike RESP APPEND, which is tiered-aware via OpExtend).
TEST_F(PureDiskTSTest, McAppendOnExternal) {
  Run({"SET", "k", string(4096, 'x')});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });
  ASSERT_GE(GetMetrics().db_stats[0].tiered_entries, 1u);

  RunMC(MemcacheParser::APPEND, "k", MCArgs{"suffix", 0});
  EXPECT_EQ(Run({"STRLEN", "k"}), 4102);
}

// Memcached PREPEND shares the ExtendOrSkip path and prepends at the front.
TEST_F(PureDiskTSTest, McPrependOnExternal) {
  Run({"SET", "k", string(4096, 'x')});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });
  ASSERT_GE(GetMetrics().db_stats[0].tiered_entries, 1u);

  RunMC(MemcacheParser::PREPEND, "k", MCArgs{"pre", 0});
  EXPECT_EQ(Run({"GETRANGE", "k", "0", "2"}), "pre");
  EXPECT_EQ(Run({"STRLEN", "k"}), 4099);
}

// A prior read warms the value in on the APPEND read, so ExtendOrSkip must gate
// Delete on a fresh IsExternal() re-check.
TEST_F(PureDiskTSTest, McAppendOnExternalWarmedUp) {
  Run({"SET", "k", string(4096, 'x')});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });
  ASSERT_GE(GetMetrics().db_stats[0].tiered_entries, 1u);
  Run({"GET", "k"});  // touch: the next read uploads the value

  RunMC(MemcacheParser::APPEND, "k", MCArgs{"suffix", 0});
  EXPECT_EQ(Run({"STRLEN", "k"}), 4102);
}

// JSON.GET reads plain string keys with GetString() before parsing.
TEST_F(PureDiskTSTest, JsonGetOnExternalString) {
  const string doc = absl::StrCat("\"", string(4094, 'a'), "\"");
  Run({"SET", "doc", doc});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });
  ASSERT_GE(GetMetrics().db_stats[0].tiered_entries, 1u);

  EXPECT_EQ(Run({"JSON.GET", "doc"}), doc);
}

// DEBUG OBJECT COMPRESS reads via a raw prime-table lookup (no warmup) + GetSlice().
TEST_F(PureDiskTSTest, DebugObjectCompressOnExternal) {
  Run({"SET", "k", string(4096, 'x')});
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });
  ASSERT_GE(GetMetrics().db_stats[0].tiered_entries, 1u);

  auto resp = Run({"DEBUG", "OBJECT", "k", "COMPRESS"});
  EXPECT_THAT(resp.GetString(), testing::HasSubstr("raw_size: 4096"));
}

// HLL reads its value synchronously (GetSlice/GetString), which must handle
// an offloaded value instead of tripping CHECK(!IsExternal()).
TEST_F(PureDiskTSTest, PFCountOnExternal) {
  BuildDenseHll("hll");  // 6000 distinct elements
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 1; });

  // Estimate is within a few percent; a wrong error->0 mapping would fail here.
  EXPECT_NEAR(CheckedInt({"PFCOUNT", "hll"}), 6000, 600);
}

TEST_F(PureDiskTSTest, PFMergeOnExternal) {
  BuildDenseHll("src1");  // src1:* elements
  BuildDenseHll("src2");  // disjoint src2:* elements
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 2; });

  EXPECT_EQ(Run({"PFMERGE", "dst", "src1", "src2"}), "OK");
  // Disjoint sources -> merged cardinality is the sum (~12000).
  EXPECT_NEAR(CheckedInt({"PFCOUNT", "dst"}), 12000, 1200);
}

// PFCOUNT touches the HLL, so the PFADD read warms it back into memory; AddToHll
// must gate Delete on a fresh IsExternal() re-check.
TEST_F(PureDiskTSTest, PFAddOnExternalWarmedUp) {
  BuildDenseHll("hll");
  // Wait for the final HLL (not just an intermediate build value) to be offloaded.
  ExpectConditionWithinTimeout([this] { return GetMetrics().db_stats[0].tiered_entries >= 1; });
  Run({"PFCOUNT", "hll"});  // touch: the next read uploads the value

  Run({"PFADD", "hll", "extra-element"});
  EXPECT_NEAR(CheckedInt({"PFCOUNT", "hll"}), 6000, 600);
}

// RunMany squashes the batch (like Connection::SquashPipeline); a squashed read
// suspending for a tiered read while values offload concurrently must not
// corrupt the shared transaction.
TEST_F(PureDiskTSTest, MGetSquashOnExternal) {
  const int kNum = 12;
  const string big(5000, 'A');
  auto val = [&](int i) { return absl::StrCat(big, "-", i); };  // distinct per key
  for (int rep = 0; rep < 200; ++rep) {
    vector<vector<string>> batch;
    for (int i = 0; i < kNum; ++i)
      batch.push_back({"SET", absl::StrCat("k", i), val(i)});
    for (int i = 0; i < kNum; ++i)
      batch.push_back({"GET", absl::StrCat("k", i)});  // second access -> offload
    for (int j = 0; j < 8; ++j) {
      vector<string> mget = {"MGET"};
      for (int i = 0; i < kNum; ++i)
        mget.push_back(absl::StrCat("k", i));
      batch.push_back(std::move(mget));
      for (int i = 0; i < kNum; ++i)
        batch.push_back({"SETNX", absl::StrCat("k", i), "x"});  // skipped, keys exist
    }
    RunMany(batch);
  }

  EXPECT_EQ(Run({"PING"}), "PONG");
  // MGET must return each value in argument order (the reorder path corruption
  // that #7816/#7817 hit would scramble or drop entries).
  vector<string> mget = {"MGET"};
  for (int i = 0; i < kNum; ++i)
    mget.push_back(absl::StrCat("k", i));
  auto vec = Run(absl::MakeSpan(mget)).GetVec();
  ASSERT_EQ(vec.size(), size_t(kNum));
  for (int i = 0; i < kNum; ++i)
    EXPECT_EQ(vec[i], val(i));
}

// PFMERGE overwrites its destination; an offloaded destination must not hit
// CompactObj::SetString's CHECK(!IsExternal()).
TEST_F(PureDiskTSTest, PFMergeIntoExternal) {
  BuildDenseHll("dst");
  BuildDenseHll("src");
  ExpectConditionWithinTimeout([this] { return GetMetrics().tiered_stats.total_stashes >= 2; });

  EXPECT_EQ(Run({"PFMERGE", "dst", "src"}), "OK");
}

// A squashed async command reads its result after the shared transaction was
// reused by a later command; SETNX must not observe that command's status.
TEST_F(PureDiskTSTest, SetNxSquashResult) {
  Run({"RPUSH", "mylist", "a"});  // wrong type for INCR
  for (int rep = 0; rep < 300; ++rep) {
    vector<vector<string>> batch;
    for (int i = 0; i < 8; ++i) {
      batch.push_back({"SETNX", absl::StrCat("k", i), "v"});
      batch.push_back({"INCR", "mylist"});  // leaves WRONG_TYPE
    }
    RunMany(batch);
  }
  EXPECT_EQ(Run({"PING"}), "PONG");
  // SETNX still reports its own outcome, not a neighbour's status.
  EXPECT_EQ(CheckedInt({"SETNX", "fresh", "v"}), 1);
  EXPECT_EQ(CheckedInt({"SETNX", "fresh", "w"}), 0);
}

// Concurrent asynchronous tiered execution puts pressure on error handling
// that often utilizes global mutable state. Verify no crashes occur
TEST_F(PureDiskTSMTTest, SquashedVerifyFailConcurrent) {
  const int kNum = 32;  // keys span all shards so every shard runs InvokeCmd
  const string big(4000, 'A');
  for (int rep = 0; rep < 400; ++rep) {
    vector<vector<string>> batch;
    // A malformed command (wrong arity) fails VerifyCommandState and yields a
    // long, heap-allocated error string that poisons the shared last_error_.
    batch.push_back({"SET", "k0"});
    for (int i = 0; i < kNum; ++i)
      batch.push_back({"SET", absl::StrCat("k", i), big});
    for (int i = 0; i < kNum; ++i)
      batch.push_back({"GET", absl::StrCat("k", i)});
    RunMany(batch);
  }

  EXPECT_EQ(Run({"PING"}), "PONG");
}

// Expiry removes the entry without the lookup that would have warmed a cool value up.
TEST_F(TieredStorageTest, CoolExpiryReleasesObjectMemory) {
  absl::FlagSaver saver;
  SetFlag(&FLAGS_tiered_offload_threshold, 1.0f);
  SetFlag(&FLAGS_tiered_experimental_cooling, true);
  UpdateFromFlags();

  const int kNum = 20;
  for (int i = 0; i < kNum; ++i)
    Run({"SET", absl::StrCat("k", i), BuildString(4000), "PX", "20000"});

  ExpectConditionWithinTimeout(
      [this] { return GetMetrics().db_stats[0].tiered_entries == unsigned(kNum); });

  // Cool values are tracked by the cool cache only; their bytes left the RAM ledger.
  EXPECT_LT(GetMetrics().db_stats[0].obj_memory_usage, 1000u);
  EXPECT_GT(GetMetrics().tiered_stats.cold_storage_bytes, 0u);

  AdvanceTime(30000);
  for (int i = 0; i < kNum; ++i)
    EXPECT_THAT(Run({"GET", absl::StrCat("k", i)}), ArgType(RespExpr::NIL));

  EXPECT_EQ(CheckedInt({"DBSIZE"}), 0);
  auto metrics = GetMetrics();
  EXPECT_EQ(metrics.db_stats[0].tiered_entries, 0u);
  EXPECT_EQ(metrics.db_stats[0].obj_memory_usage, 0u);
}

TEST_F(PureDiskTSTest, McAppendAfterUploadReleasesObjectMemory) {
  ExpectNoUploadLeak(BuildString(4000), [&] {
    RunMC(MemcacheParser::APPEND, "k", MCArgs{"suffix", 0});
  });
}

TEST_F(PureDiskTSTest, IncrByFloatAfterUploadReleasesObjectMemory) {
  ExpectNoUploadLeak(absl::StrCat("1.", string(4000, '0'), "5"), [&] {
    Run({"INCRBYFLOAT", "k", "1.5"});
  });
}

TEST_F(PureDiskTSTest, BitfieldAfterUploadReleasesObjectMemory) {
  ExpectNoUploadLeak(BuildString(4000), [&] { Run({"BITFIELD", "k", "SET", "u8", "0", "255"}); });
}

TEST_F(PureDiskTSTest, SetBitAfterUploadReleasesObjectMemory) {
  ExpectNoUploadLeak(BuildString(4000), [&] { Run({"SETBIT", "k", "40000", "1"}); });
}

TEST_F(PureDiskTSTest, ReadOnlyBitfieldAfterUploadReleasesObjectMemory) {
  ExpectNoUploadLeak(BuildString(4000), [&] { Run({"BITFIELD", "k", "GET", "u8", "0"}); });
}

// The error path returns before the value is replaced.
TEST_F(PureDiskTSTest, IncrByFloatParseErrorAfterUploadReleasesObjectMemory) {
  ExpectNoUploadLeak(BuildString(4000, 'z'), [&] {
    EXPECT_THAT(Run({"INCRBYFLOAT", "k", "1.5"}), ErrArg("not a valid float"));
  });
}

// The no-delete outcome returns with the value still in place after the conditional read.
TEST_F(PureDiskTSTest, DelExNoMatchAfterUploadReleasesObjectMemory) {
  ExpectNoUploadLeak(BuildString(4000), [&] {
    EXPECT_EQ(CheckedInt({"DELEX", "k", "IFEQ", "nomatch"}), 0);
  });
}

TEST_F(PureDiskTSTest, PfAddInvalidHllAfterUploadReleasesObjectMemory) {
  ExpectNoUploadLeak(BuildString(4000, 'z'), [&] { Run({"PFADD", "k", "elem"}); });
}

TEST_F(PureDiskTSTest, TotalDeletesReported) {
  const int kNum = 5;
  for (int i = 0; i < kNum; ++i)
    Run({"SET", absl::StrCat("k", i), BuildString(4000)});

  ExpectConditionWithinTimeout(
      [this] { return GetMetrics().db_stats[0].tiered_entries == unsigned(kNum); });

  EXPECT_EQ(GetMetrics().tiered_stats.total_deletes, 0u);

  for (int i = 0; i < kNum; ++i)
    Run({"DEL", absl::StrCat("k", i)});

  EXPECT_EQ(GetMetrics().tiered_stats.total_deletes, unsigned(kNum));
}

// Cooling is type agnostic, so a hash can reach the tiered delete path holding a cool record.
TEST_F(TieredStorageTest, CoolHashDeleteDoesNotAbort) {
  absl::FlagSaver saver;
  SetFlag(&FLAGS_tiered_offload_threshold, 1.0f);
  SetFlag(&FLAGS_tiered_experimental_cooling, true);
  SetFlag(&FLAGS_tiered_experimental_hash_support, true);
  UpdateFromFlags();

  // Listpack hashes go through small bins, which only flush at 4KB - one hash never stashes.
  const int kNum = 60;
  for (int i = 0; i < kNum; ++i)
    Run({"HSET", absl::StrCat("h", i), "f", BuildString(200)});

  ExpectConditionWithinTimeout([this] { return GetMetrics().db_stats[0].tiered_entries > 0u; });

  Run({"FLUSHALL"});
  EXPECT_EQ(Run({"PING"}), "PONG");
  EXPECT_EQ(GetMetrics().db_stats[0].obj_memory_usage, 0u);
}

#ifdef WITH_SEARCH

class IndexedHashTieringTest : public TieredStorageTest, public testing::WithParamInterface<bool> {
 protected:
  void SetUp() override {
    SetFlag(&FLAGS_tiered_offload_threshold, 1.0f);
    SetFlag(&FLAGS_tiered_upload_threshold, 0.0f);
    SetFlag(&FLAGS_tiered_experimental_cooling, GetParam());
    SetFlag(&FLAGS_tiered_experimental_hash_support, true);
    TieredStorageTest::SetUp();
  }

  static constexpr int kNumHashes = 150;

  struct HashState {
    size_t external = 0;
    size_t pending = 0;
  };

  void FillHashes(string_view prefix, DbIndex dbid = 0) {
    Run({"SELECT", absl::StrCat(dbid)});
    for (int i = 0; i < kNumHashes; ++i) {
      Run({"HSET", absl::StrCat(prefix, i), "f1", BuildString(48, 'v'), "f2",
           absl::StrCat("s", i)});
    }
    Run({"SELECT", "0"});
  }

  void FillLargeHash(string_view key, char fill, DbIndex dbid = 0) {
    Run({"SELECT", absl::StrCat(dbid)});
    Run({"HSET", key, "f1", BuildString(3000, fill)});
    Run({"SELECT", "0"});
  }

  void CreateIndex(string_view name = "idx", string_view prefix = "h") {
    EXPECT_EQ(Run({"FT.CREATE", name, "ON", "HASH", "PREFIX", "1", prefix, "SCHEMA", "f1", "TEXT"}),
              "OK");
    WaitIndexBuilt();
  }

  void ExpectIndexed(int64_t count, string_view name = "idx") {
    EXPECT_THAT(Run({"FT.SEARCH", name, "*", "LIMIT", "0", "0"}),
                RespArray(ElementsAre(IntArg(count))));
  }

  void WaitIndexBuilt() {
    pp_->at(0)->Await([] { EngineShard::tlocal()->search_indices()->BlockUntilConstructionEnd(); });
  }

  HashState GetHashState(string_view prefix, DbIndex dbid = 0) {
    HashState state;
    pp_->at(0)->AwaitBrief([&] {
      auto& db = namespaces->GetDefaultNamespace().GetDbSlice(EngineShard::tlocal()->shard_id());
      DbTable* table = db.GetDBTable(dbid);
      for (int i = 0; i < kNumHashes; ++i) {
        auto it = table->prime.Find(absl::StrCat(prefix, i));
        if (!IsValid(it))
          continue;
        state.external += it->second.IsExternal();
        state.pending += it->second.HasStashPending();
      }
    });
    return state;
  }

  bool IsHashExternal(string_view key, DbIndex dbid = 0) {
    bool external = false;
    pp_->at(0)->AwaitBrief([&] {
      auto& db = namespaces->GetDefaultNamespace().GetDbSlice(EngineShard::tlocal()->shard_id());
      auto it = db.GetDBTable(dbid)->prime.Find(key);
      external = IsValid(it) && it->second.ObjType() == OBJ_HASH && it->second.IsExternal();
    });
    return external;
  }

 private:
  absl::FlagSaver flag_saver_;
};

INSTANTIATE_TEST_SUITE_P(Cooling, IndexedHashTieringTest, testing::Values(false, true));

TEST_P(IndexedHashTieringTest, HashIndexKeepsDbZeroHashesResident) {
  CreateIndex();
  CreateIndex("other_idx", "z");
  FillHashes("h");
  FillLargeHash("plain", 'p');
  FillLargeHash("h_db1_move", 'm', 1);

  ExpectConditionWithinTimeout([&] { return IsHashExternal("h_db1_move", 1); });
  ASSERT_TRUE(IsHashExternal("h_db1_move", 1));

  HashState db0_h = GetHashState("h");
  EXPECT_EQ(db0_h.external, 0u);
  EXPECT_EQ(db0_h.pending, 0u);
  EXPECT_FALSE(IsHashExternal("plain"));
  ExpectIndexed(kNumHashes);

  Run({"SELECT", "1"});
  EXPECT_THAT(Run({"MOVE", "h_db1_move", "0"}), IntArg(1));
  Run({"SELECT", "0"});
  EXPECT_FALSE(IsHashExternal("h_db1_move"));
  EXPECT_EQ(Run({"HGET", "h_db1_move", "f1"}), BuildString(3000, 'm'));
  ExpectIndexed(kNumHashes + 1);

  EXPECT_EQ(Run({"FT.DROPINDEX", "idx"}), "OK");
  FillLargeHash("still_pinned", 's');
  FillLargeHash("drop_probe", 'd', 1);
  ExpectConditionWithinTimeout([&] { return IsHashExternal("drop_probe", 1); });
  EXPECT_FALSE(IsHashExternal("still_pinned"));
  EXPECT_EQ(Run({"FT.DROPINDEX", "other_idx"}), "OK");
  FillLargeHash("post", 'x');
  ExpectConditionWithinTimeout([&] { return IsHashExternal("post"); });
}

TEST_P(IndexedHashTieringTest, BuildMaterializesMatchingHashes) {
  FillHashes("h");
  FillLargeHash("plain_source", 's');
  FillLargeHash("plain_destination", 'd');
  ExpectConditionWithinTimeout([&] {
    return GetHashState("h").external > 0 && IsHashExternal("plain_source") &&
           IsHashExternal("plain_destination");
  });

  CreateIndex();

  HashState state = GetHashState("h");
  EXPECT_EQ(state.external, 0u);
  EXPECT_EQ(state.pending, 0u);
  EXPECT_TRUE(IsHashExternal("plain_source"));
  EXPECT_TRUE(IsHashExternal("plain_destination"));
  ExpectIndexed(kNumHashes);
  EXPECT_EQ(Run({"HGET", "h5", "f1"}), BuildString(48, 'v'));

  EXPECT_EQ(Run({"RENAME", "plain_source", "h_renamed"}), "OK");
  EXPECT_FALSE(IsHashExternal("h_renamed"));
  ExpectIndexed(kNumHashes + 1);

  EXPECT_EQ(Run({"RENAME", "h0", "plain_destination"}), "OK");
  EXPECT_FALSE(IsHashExternal("plain_destination"));
  ExpectIndexed(kNumHashes);
}

TEST_P(IndexedHashTieringTest, CopyMaterializesExternalSourceAndDestination) {
  const string source0 = "copy_src:0";
  const string source1 = "copy_src:1";
  const string destination = "copy_old:0";
  FillLargeHash(source0, 'a');
  FillLargeHash(source1, 'b');
  FillLargeHash(destination, 'c');
  ExpectConditionWithinTimeout([&] {
    return IsHashExternal(source0) && IsHashExternal(source1) && IsHashExternal(destination);
  });

  CreateIndex("copy_idx", "copy_indexed:");
  ASSERT_TRUE(IsHashExternal(source0));
  ASSERT_TRUE(IsHashExternal(source1));
  ASSERT_TRUE(IsHashExternal(destination));

  EXPECT_THAT(Run({"COPY", source0, destination, "REPLACE"}), IntArg(1));
  EXPECT_FALSE(IsHashExternal(source0));
  EXPECT_FALSE(IsHashExternal(destination));
  EXPECT_EQ(Run({"HGET", destination, "f1"}), BuildString(3000, 'a'));

  EXPECT_THAT(Run({"COPY", source1, "copy_indexed:0"}), IntArg(1));
  EXPECT_FALSE(IsHashExternal(source1));
  EXPECT_FALSE(IsHashExternal("copy_indexed:0"));
  ExpectIndexed(1, "copy_idx");
}

TEST_P(IndexedHashTieringTest, CancelledMaterializationLeavesHashExternal) {
  if (GetParam())
    GTEST_SKIP() << "cool values warm synchronously without a cancellable disk read";

  SetFlag(&FLAGS_tiered_upload_threshold, 1.0f);
  UpdateFromFlags();
  const string key = "cancelled";
  FillLargeHash(key, 'c');
  ExpectConditionWithinTimeout([&] { return IsHashExternal(key); });

  pp_->at(0)->Await([&] {
    auto& db = namespaces->GetDefaultNamespace().GetDbSlice(EngineShard::tlocal()->shard_id());
    auto it = db.GetDBTable(0)->prime.Find(key);
    ASSERT_TRUE(IsValid(it));
    ASSERT_TRUE(it->second.IsExternal());

    auto* ts = EngineShard::tlocal()->tiered_storage();
    tiering::DiskSegment segment = it->second.GetExternalSlice();
    auto future = ts->MaterializeForIndexing(0, key, &it->second);
    ASSERT_TRUE(ts->HasModificationPending(segment));
    ts->CancelLoad(segment);
    EXPECT_FALSE(future.Get());
  });
  ExpectConditionWithinTimeout([&] { return GetMetrics().tiered_stats.pending_read_cnt == 0; });
  EXPECT_TRUE(IsHashExternal(key));
}

TEST_P(IndexedHashTieringTest, BorrowedHnswVectorsStayResident) {
  constexpr int kDim = 512;  // 2 KiB: HNSW borrows the keyspace bytes instead of copying them.
  auto vector_blob = [=](float value) {
    vector<float> values(kDim, value);
    return string(reinterpret_cast<const char*>(values.data()), values.size() * sizeof(float));
  };

  for (int i = 0; i < 3; ++i)
    Run({"HSET", absl::StrCat("vec:", i), "v", vector_blob(i + 1)});
  ExpectConditionWithinTimeout([&] { return GetHashState("vec:").external == 3; });

  EXPECT_EQ(
      Run({"FT.CREATE", "vec_idx", "ON", "HASH", "PREFIX", "1", "vec:", "SCHEMA", "v", "VECTOR",
           "HNSW", "6", "TYPE", "FLOAT32", "DIM", absl::StrCat(kDim), "DISTANCE_METRIC", "L2"}),
      "OK");
  WaitIndexBuilt();

  HashState state = GetHashState("vec:");
  EXPECT_EQ(state.external, 0u);
  EXPECT_EQ(state.pending, 0u);
  ExpectIndexed(3, "vec_idx");

  string query = vector_blob(1.0f);
  auto response =
      Run({"FT.SEARCH", "vec_idx", "*=>[KNN 1 @v $q]", "PARAMS", "2", "q", query, "DIALECT", "2"});
  ASSERT_EQ(response.type, RespExpr::ARRAY);
  ASSERT_GE(response.GetVec().size(), 2u);
  EXPECT_THAT(response.GetVec()[0], IntArg(1));
  EXPECT_EQ(response.GetVec()[1], "vec:0");

  FillLargeHash("pressure", 'p', 1);
  ExpectConditionWithinTimeout([&] { return IsHashExternal("pressure", 1); });
  EXPECT_EQ(GetHashState("vec:").external, 0u);
}

#endif  // WITH_SEARCH

// MGET runs optimistically and when cancelled reruns its shard callback while tiered reads of the
// previous attempt may still be in flight. These orphaned reads must not write into the response
// buffer, which the new attempt reuses or reallocates.
// TODO: disabled - flaky, MGET retries depend on CPU parallelism and are rare on CI runners.
// Run it with --gtest_also_run_disabled_tests on a machine with many cores.
TEST_F(PureDiskTSMTTest, DISABLED_MGetRescheduleWithPendingReads) {
  DisableUploads();

  const auto sz = shard_set->size();
  // big - tiered, read from disk
  // pad - keep flipping size, always allocated before big in the resp storage
  // hot - on another shard concurrent write so that MGET's optimistic run there is cancelled.
  // other - makes the writers of hot multi-shard and prevent inlining
  const string big = "big", hot = "hot", other = "y";
  string pad;
  unsigned i = 0;
  do {
    pad = absl::StrCat("pad", i++);
  } while (Shard(pad, sz) != Shard(big, sz));

  ASSERT_NE(Shard(big, sz), Shard(hot, sz));
  ASSERT_NE(Shard(other, sz), Shard(big, sz));
  ASSERT_NE(Shard(other, sz), Shard(hot, sz));

  const string value(8_KB, 'x');
  const string small_pad(16, 'a'), large_pad(48, 'b');

  Run({"SET", big, value});
  ExpectConditionWithinTimeout([&] { return GetMetrics().db_stats[0].tiered_entries == 1; });
  Run({"SET", hot, "v"});
  Run({"SET", pad, small_pad});

  atomic_bool done{false};
  vector<Fiber> writers;
  for (size_t i = 0; i < 4; i++) {
    writers.push_back(pp_->at(i)->LaunchFiber([&] {
      // contends with mget hot
      while (!done.load(memory_order_relaxed))
        Run({"MSET", hot, "v", other, "v"});
    }));
  }
  writers.push_back(pp_->at(4)->LaunchFiber([&] {
    // keep changing the size of pad, so that on retries the location for big also changes (next to
    // pad)
    for (unsigned i = 0; !done.load(memory_order_relaxed); ++i)
      Run({"SET", pad, i % 2 ? small_pad : large_pad});
  }));

  // Run MGETs until enough of them were rescheduled. The counter is incremented on the coordinator
  // thread, so reading it on the MGET thread counts only the MGET cancellations.
  constexpr uint64_t kMinCancels = 50;
  const auto deadline = absl::Now() + absl::Seconds(30);
  uint64_t cancels = 0;
  pp_->at(pp_->size() - 1)->Await([&] {
    const auto& stats = ServerState::tlocal()->stats;
    const auto base = stats.tx_schedule_cancel_cnt;
    while (cancels < kMinCancels && absl::Now() < deadline) {
      // if our attempt comparison is broken we would get mixed bytes here due to overwriting the
      // buffer
      EXPECT_THAT(Run({"MGET", pad, big, hot}),
                  RespElementsAre(AnyOf(small_pad, large_pad), value, "v"));
      cancels = stats.tx_schedule_cancel_cnt - base;
    }
  });

  done = true;
  for (auto& fb : writers)
    fb.Join();

  EXPECT_GE(cancels, kMinCancels);
}

}  // namespace dfly
