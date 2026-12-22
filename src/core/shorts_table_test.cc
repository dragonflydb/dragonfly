// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "core/shorts_table.h"

#include <absl/numeric/bits.h>
#include <absl/strings/str_cat.h>
#include <mimalloc.h>

#include <random>
#include <unordered_map>
#include <unordered_set>

#include "base/gtest.h"
#include "base/logging.h"
#include "core/mi_memory_resource.h"
#include "core/oah_set.h"

extern "C" {
#include "redis/zmalloc.h"
}

namespace dfly {

using namespace std;

[[maybe_unused]] const bool kThreadLocalAllocatorsInitialized = [] {
  auto* tlh = mi_heap_get_backing();
  init_zmalloc_threadlocal(tlh);
  InitTLStatelessAllocMR(PMR_NS::get_default_resource());
  return true;
}();

static string random_string(mt19937& rand, unsigned len) {
  const string_view alpanum = "1234567890abcdefghijklmnopqrstuvwxyz";
  string ret;
  ret.reserve(len);
  for (size_t i = 0; i < len; ++i)
    ret += alpanum[rand() % alpanum.size()];
  return ret;
}

// Random keys of random length up to kMaxKeyLen; every 4th is not ascii, so it is stored raw.
static string random_key(mt19937& rand) {
  string key = random_string(rand, rand() % (ShortsTable::kMaxKeyLen + 1));
  if (!key.empty() && rand() % 4 == 0)
    key[rand() % key.size()] = char(0x80 | rand());
  return key;
}

class ShortsTableTest : public ::testing::Test {
 protected:
  void TearDown() override {
    ss_.Clear();
    EXPECT_EQ(ss_.ObjMallocUsed(), 0u);
    EXPECT_EQ(zmalloc_used_memory_tl, 0);
  }

  // Checks the set holds exactly `expected` and that its memory accounting is exact.
  void Verify(const unordered_set<string>& expected) {
    ASSERT_EQ(ss_.UpperBoundSize(), expected.size());
    for (const string& key : expected)
      ASSERT_TRUE(ss_.Contains(key)) << key;
    EXPECT_EQ(ss_.ObjMallocUsed() + ss_.SetMallocUsed(), size_t(zmalloc_used_memory_tl));

    unordered_set<string> scanned;
    uint32_t cursor = 0;
    do {
      cursor = ss_.Scan(cursor, [&](string_view key) { EXPECT_TRUE(scanned.emplace(key).second); });
    } while (cursor);
    EXPECT_EQ(scanned, expected);
  }

  ShortsTable ss_;
  mt19937 generator_{0};
};

TEST_F(ShortsTableTest, Basic) {
  EXPECT_FALSE(ss_.Contains("a"));
  EXPECT_FALSE(ss_.Erase("a"));
  EXPECT_EQ(ss_.Scan(0, [](string_view) { FAIL(); }), 0u);

  // An empty key needs no data bytes but still keeps its bucket alive through a rehash.
  EXPECT_TRUE(ss_.Add(""));
  ss_.Reserve(1000);
  Verify({""});
  EXPECT_TRUE(ss_.Erase(""));

  const string max_key(ShortsTable::kMaxKeyLen, 'x');
  const string max_raw_key(ShortsTable::kMaxKeyLen, '\xff');
  const vector<string> keys = {"", "a", "abcdefgh", "abcdefghi", "\xff\xfe", max_key, max_raw_key};
  for (const string& key : keys) {
    EXPECT_TRUE(ss_.Add(key));
    EXPECT_FALSE(ss_.Add(key));
  }
  Verify({keys.begin(), keys.end()});

  EXPECT_FALSE(ss_.Contains("abcdefg"));
  EXPECT_FALSE(ss_.Contains(max_key.substr(1)));
  EXPECT_FALSE(ss_.Contains(max_key + "x"));
  for (const string& key : keys) {
    EXPECT_TRUE(ss_.Erase(key));
    EXPECT_FALSE(ss_.Erase(key));
    EXPECT_FALSE(ss_.Contains(key));
  }
  Verify({});
}

// Keys that pack to the same bytes are told apart by their length in the meta byte.
TEST_F(ShortsTableTest, PackedSizeCollisions) {
  const string key8(8, 'a'), key9 = key8 + '\0';
  EXPECT_TRUE(ss_.Add(key8));
  EXPECT_FALSE(ss_.Contains(key9));
  EXPECT_TRUE(ss_.Add(key9));
  Verify({key8, key9});
}

TEST_F(ShortsTableTest, RandomOps) {
  unordered_set<string> expected;
  for (unsigned round = 0; round < 4; ++round) {
    for (unsigned i = 0; i < 20000; ++i) {
      const string key = random_key(generator_);
      ASSERT_EQ(ss_.Add(key), expected.insert(key).second);
    }
    Verify(expected);
    const size_t buckets = ss_.BucketCount();

    // Erase most keys so the table shrinks repeatedly.
    for (auto it = expected.begin(); it != expected.end();) {
      if (generator_() % 16 == 0) {
        ++it;
        continue;
      }
      ASSERT_TRUE(ss_.Erase(*it));
      it = expected.erase(it);
    }
    EXPECT_LT(ss_.BucketCount(), buckets);
    Verify(expected);
  }
}

TEST_F(ShortsTableTest, ReserveShrink) {
  unordered_set<string> expected;
  for (unsigned i = 0; i < 1000; ++i)
    expected.insert(random_key(generator_));
  vector<string_view> keys(expected.begin(), expected.end());
  EXPECT_EQ(ss_.AddMany(absl::MakeSpan(keys)), expected.size());

  constexpr size_t kLoad = ShortsTable::kMaxLoad;
  const auto buckets_for = [](size_t sz) { return absl::bit_ceil((sz + kLoad - 1) / kLoad); };

  // A shrink by more than 8 bits takes several passes.
  ss_.Reserve(1 << 22);
  EXPECT_EQ(ss_.BucketCount(), buckets_for(1 << 22));
  Verify(expected);
  ss_.Shrink(0);
  EXPECT_EQ(ss_.BucketCount(), buckets_for(expected.size()));
  Verify(expected);

  const size_t buckets = ss_.BucketCount();
  for (unsigned i = 0; i < buckets * kLoad - expected.size(); ++i)
    ss_.Add(absl::StrCat("K", i));
  EXPECT_EQ(ss_.BucketCount(), buckets);
  ss_.Add("grow");
  EXPECT_EQ(ss_.BucketCount(), buckets * 2);
}

// Keys present for the whole scan are reported even when the table resizes between calls.
TEST_F(ShortsTableTest, ScanWhileResizing) {
  unordered_set<string> stable;
  for (unsigned i = 0; i < 2000; ++i)
    stable.insert(absl::StrCat("stable", i));
  for (const string& key : stable)
    ss_.Add(key);

  unordered_set<string> scanned;
  uint32_t cursor = 0;
  unsigned step = 0;
  size_t buckets = ss_.BucketCount();
  bool resized = false;
  do {
    cursor = ss_.Scan(cursor, [&](string_view key) { scanned.emplace(key); });
    if (++step % 8 == 0)
      ss_.Reserve(ss_.BucketCount() * ShortsTable::kMaxLoad * 2);
    else if (step % 8 == 4)
      ss_.Shrink(0);
    resized |= ss_.BucketCount() != buckets;
    buckets = ss_.BucketCount();
  } while (cursor);

  EXPECT_TRUE(resized);
  for (const string& key : stable)
    EXPECT_TRUE(scanned.contains(key)) << key;
}

TEST_F(ShortsTableTest, Expiry) {
  ss_.set_time(100);
  const string packed(40, 'p'), raw(ShortsTable::kMaxKeyLen, '\xff');
  const vector<string> keys = {"", "a", packed, raw, "persistent"};
  for (const string& key : keys)
    EXPECT_TRUE(ss_.Add(key, key == "persistent" ? UINT32_MAX : 10));
  EXPECT_TRUE(ss_.ExpirationUsed());
  Verify({keys.begin(), keys.end()});
  EXPECT_EQ(ss_.ExpiryTime(packed), 110u);
  EXPECT_EQ(ss_.ExpiryTime("persistent"), UINT32_MAX);
  EXPECT_EQ(ss_.ExpiryTime("missing"), nullopt);

  // An existing key keeps its expiry time unless keepttl is false. Changing whether a key has one
  // resizes its slot; changing the time itself is done in place.
  EXPECT_FALSE(ss_.Add(packed, 50));
  EXPECT_EQ(ss_.ExpiryTime(packed), 110u);
  EXPECT_FALSE(ss_.Add(packed, 20, false));
  EXPECT_EQ(ss_.ExpiryTime(packed), 120u);
  EXPECT_TRUE(ss_.SetExpiryTime(raw, UINT32_MAX));
  EXPECT_EQ(ss_.ExpiryTime(raw), UINT32_MAX);
  EXPECT_TRUE(ss_.SetExpiryTime("persistent", 5));
  EXPECT_EQ(ss_.ExpiryTime("persistent"), 105u);
  EXPECT_FALSE(ss_.SetExpiryTime("missing", 5));
  Verify({keys.begin(), keys.end()});

  // At 110 "" and "a" expire; "persistent" too, since it now expires at 105.
  ss_.set_time(110);
  EXPECT_FALSE(ss_.Contains("a"));
  EXPECT_EQ(ss_.ExpiryTime("a"), nullopt);
  EXPECT_FALSE(ss_.SetExpiryTime("a", 100));
  unordered_set<string> scanned;
  for (uint32_t cursor = ss_.Scan(0, [&](string_view k) { scanned.emplace(k); }); cursor;)
    cursor = ss_.Scan(cursor, [&](string_view k) { scanned.emplace(k); });
  EXPECT_EQ(scanned, (unordered_set<string>{packed, raw}));

  // Erasing an expired key reaps it but reports it as missing; adding one reuses its slot.
  EXPECT_FALSE(ss_.Erase("persistent"));
  EXPECT_EQ(ss_.UpperBoundSize(), 4u);
  EXPECT_TRUE(ss_.Add("a"));
  EXPECT_EQ(ss_.ExpiryTime("a"), UINT32_MAX);
  EXPECT_EQ(ss_.UpperBoundSize(), 4u);

  // A time of 0 disables expiry.
  ss_.set_time(0);
  EXPECT_TRUE(ss_.Contains(""));
  ss_.set_time(110);
  EXPECT_FALSE(ss_.Contains(""));
  EXPECT_TRUE(ss_.Erase("a"));
  EXPECT_FALSE(ss_.Erase(""));
  Verify({packed, raw});
}

// Expiry times survive growing and shrinking, and growing drops expired keys.
TEST_F(ShortsTableTest, ExpiryRehash) {
  ss_.set_time(1);
  unordered_map<string, uint32_t> expiry;  // UINT32_MAX for none
  for (unsigned i = 0; i < 20000; ++i) {
    const string key = random_key(generator_);
    const uint32_t ttl = generator_() % 3 ? 1 + generator_() % 4 : UINT32_MAX;
    if (ss_.Add(key, ttl))
      expiry.emplace(key, ttl == UINT32_MAX ? ttl : 1 + ttl);
  }
  const auto check = [&] {
    for (const auto& [key, time] : expiry)
      ASSERT_EQ(ss_.ExpiryTime(key), time) << key;
    EXPECT_EQ(ss_.ObjMallocUsed() + ss_.SetMallocUsed(), size_t(zmalloc_used_memory_tl));
  };
  check();

  // Erase most keys so the table shrinks, merging buckets and their expiry times.
  const size_t buckets = ss_.BucketCount();
  for (auto it = expiry.begin(); it != expiry.end();) {
    if (generator_() % 8 == 0) {
      ++it;
      continue;
    }
    ASSERT_TRUE(ss_.Erase(it->first));
    it = expiry.erase(it);
  }
  EXPECT_LT(ss_.BucketCount(), buckets);
  check();

  // Keys expiring at 2 or 3 are dropped by the next grow.
  ss_.set_time(3);
  erase_if(expiry, [](const auto& kv) { return kv.second <= 3; });
  ss_.Reserve(ss_.BucketCount() * ShortsTable::kMaxLoad * 4);
  EXPECT_EQ(ss_.UpperBoundSize(), expiry.size());
  check();
}

// Fills chains of several links in one InplaceList and erases them in random order.
TEST_F(ShortsTableTest, BucketChains) {
  for (unsigned n : {1u, 8u, 9u, 16u, 17u, 40u}) {
    InplaceList kv;
    vector<string> keys;
    ssize_t used = 0;
    for (unsigned i = 0; i < n; ++i) {
      keys.push_back(random_string(generator_, i % (InplaceList::kMaxLen + 1)));
      ASSERT_FALSE(
          kv.AddUnique(InplaceList::KeyElem(ASCIIStr(keys.back()), uint8_t(i % 3)), &used).found());
      ASSERT_EQ(size_t(used), kv.AllocSize());
    }

    shuffle(keys.begin(), keys.end(), generator_);
    for (const string& key : keys) {
      bool found = false;
      for (uint8_t hash = 0; hash < 3 && !found; ++hash) {
        const InplaceList::Slot slot = kv.Find(InplaceList::KeyElem(ASCIIStr(key), hash));
        if (slot.found()) {
          used += kv.Erase(slot);
          found = true;
        }
      }
      ASSERT_TRUE(found) << key;
      ASSERT_EQ(size_t(used), kv.AllocSize());
    }
    EXPECT_TRUE(kv.Empty());
    EXPECT_EQ(used, 0);
  }
}

// Benchmarks run each scenario against ShortsTable and OAHSet on the same keys.

template <typename Set> size_t MemUsed(Set& s) {
  return s.ObjMallocUsed() + s.SetMallocUsed();
}

static vector<string> RandomStrings(size_t count, unsigned len) {
  mt19937 generator(0);
  vector<string> strs(count);
  for (string& str : strs)
    str = random_string(generator, len);
  return strs;
}

// Pause/ResumeTiming cost microseconds, which would dominate the small sets, so every benchmark
// times only its measured part with the thread CPU clock.
static double ThreadCpuSeconds() {
  timespec ts;
  clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
  return ts.tv_sec + ts.tv_nsec * 1e-9;
}

template <typename Fn> void TimeIteration(benchmark::State& state, const Fn& fn) {
  const double start = ThreadCpuSeconds();
  fn();
  state.SetIterationTime(ThreadCpuSeconds() - start);
}

template <typename Set> void BM_Add(benchmark::State& state) {
  const vector<string> strs = RandomStrings(state.range(0), state.range(1));
  Set ss;
  size_t mem_used = 0;
  for (auto _ : state) {
    ss.Clear();
    ss.Reserve(strs.size());
    TimeIteration(state, [&] {
      for (const string& str : strs)
        ss.Add(str);
    });
    mem_used += MemUsed(ss);
  }
  state.counters["Memory_Used"] = mem_used / state.iterations();
}

// Adds to a set without reserving, so the time includes every grow.
template <typename Set> void BM_AddGrow(benchmark::State& state) {
  const vector<string> strs = RandomStrings(state.range(0), state.range(1));
  size_t mem_used = 0;
  for (auto _ : state) {
    Set ss;
    TimeIteration(state, [&] {
      for (const string& str : strs)
        ss.Add(str);
    });
    mem_used += MemUsed(ss);
  }
  state.counters["Memory_Used"] = mem_used / state.iterations();
}

template <typename Set> void BM_Erase(benchmark::State& state) {
  const vector<string> strs = RandomStrings(state.range(0), state.range(1));
  Set ss;
  for (auto _ : state) {
    for (const string& str : strs)
      ss.Add(str);
    TimeIteration(state, [&] {
      for (const string& str : strs)
        ss.Erase(str);
    });
  }
}

template <typename Set> void BM_Get(benchmark::State& state) {
  vector<string> strs = RandomStrings(state.range(0), state.range(1));
  Set ss;
  for (const string& str : strs)
    ss.Add(str);

  // Lookups in insertion order would favor sets allocating each key separately in that order.
  shuffle(strs.begin(), strs.end(), mt19937(1));
  for (auto _ : state) {
    TimeIteration(state, [&] {
      for (const string& str : strs)
        benchmark::DoNotOptimize(ss.Contains(str));
    });
  }
}

template <typename Set> void BM_Scan(benchmark::State& state) {
  const vector<string> strs = RandomStrings(state.range(0), state.range(1));
  Set ss;
  for (const string& str : strs)
    ss.Add(str);
  for (auto _ : state) {
    TimeIteration(state, [&] {
      uint32_t cursor = 0;
      size_t seen = 0;
      do {
        cursor = ss.Scan(cursor, [&](const auto& key) {
          benchmark::DoNotOptimize(key.size());
          ++seen;
        });
      } while (cursor != 0);
      benchmark::DoNotOptimize(seen);
    });
  }
}

template <typename Set> void BM_Shrink(benchmark::State& state) {
  const vector<string> strs = RandomStrings(state.range(0), state.range(1));
  const size_t shrink_to = absl::bit_ceil(strs.size());
  Set ss;
  for (auto _ : state) {
    ss.Clear();
    for (const string& str : strs)
      ss.Add(str);
    ss.Reserve(shrink_to * 4);
    TimeIteration(state, [&] { ss.Shrink(shrink_to); });
  }
}

#define SET_BENCHMARK(name)                         \
  BENCHMARK_TEMPLATE(name, ShortsTable)             \
      ->ArgNames({"elements", "KeySize"})           \
      ->ArgsProduct({{1000, 100000}, {10, 32, 63}}) \
      ->UseManualTime();                            \
  BENCHMARK_TEMPLATE(name, OAHSet)                  \
      ->ArgNames({"elements", "KeySize"})           \
      ->ArgsProduct({{1000, 100000}, {10, 32, 63}}) \
      ->UseManualTime()

SET_BENCHMARK(BM_Add);
SET_BENCHMARK(BM_AddGrow);
SET_BENCHMARK(BM_Erase);
SET_BENCHMARK(BM_Get);
SET_BENCHMARK(BM_Scan);
SET_BENCHMARK(BM_Shrink);

}  // namespace dfly
