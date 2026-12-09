// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "core/oah_set.h"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <mimalloc.h>

#include <random>
#include <set>
#include <unordered_set>

#include "base/gtest.h"
#include "base/logging.h"
#include "core/detail/bitpacking.h"
#include "core/mi_memory_resource.h"
#include "core/page_usage/page_usage_stats.h"

extern "C" {
#include "redis/zmalloc.h"
}

namespace dfly {

using namespace std;

// Encodes a logical key the way OAHSet does, then serializes it into an entry blob.
static uint64_t CreateEntry(string_view key, uint32_t expiry = UINT32_MAX) {
  const ASCIIStr ek(key);
  return OAHEntry::Create(ek.content(), ek.len(), expiry);
}

// Decodes an entry's logical key (production does this at the table level, via OAHSet::DecodeKey).
static string KeyOf(OAHEntry e) {
  const oah::key::Decoded key = OAHSet::DecodeKey(e);
  return string{key.view()};
}

[[maybe_unused]] const bool kThreadLocalAllocatorsInitialized = [] {
  auto* tlh = mi_heap_get_backing();
  init_zmalloc_threadlocal(tlh);
  InitTLStatelessAllocMR(PMR_NS::get_default_resource());
  return true;
}();

class OAHSetTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ss_ = new OAHSet;
    generator_.seed(0);
  }

  void TearDown() override {
    delete ss_;

    // ensure there are no memory leaks after every test
    EXPECT_EQ(zmalloc_used_memory_tl, 0);
  }

  OAHSet* ss_;
  mt19937 generator_;
};

static string random_string(mt19937& rand, unsigned len) {
  const string_view alpanum = "1234567890abcdefghijklmnopqrstuvwxyz";
  string ret;
  ret.reserve(len);

  for (size_t i = 0; i < len; ++i) {
    ret += alpanum[rand() % alpanum.size()];
  }

  return ret;
}

TEST(OAHKeyCodec, HeaderContentMatchesDecode) {
  auto check = [](const string& key) {
    const ASCIIStr ek(key);
    const uint32_t hdr = oah::size::FieldSize(ek.len());
    vector<char> blob(hdr + ek.content().size() + 1, 0);
    const uint8_t encoded_bit = ek.encoded() * oah::key::kEncodedBit;
    const uint32_t fs = oah::key::WriteHeader(encoded_bit, ek.len(), blob.data());
    EXPECT_EQ(fs, hdr) << key.size();
    memcpy(blob.data() + fs, ek.content().data(), ek.content().size());

    const oah::key::Header h = oah::key::ReadHeader(blob.data());
    EXPECT_EQ(h.field_size, fs) << key.size();
    EXPECT_EQ(h.len, key.size()) << key.size();
    EXPECT_EQ(h.encoded, ASCIIStr(key).encoded()) << key.size();
    EXPECT_EQ(h.content_size, ek.content().size()) << key.size();

    const char* content = blob.data() + h.field_size;
    const oah::key::Stored stored{h, content};
    const oah::key::Decoded decoded = oah::key::Decode(stored);
    EXPECT_EQ(decoded.view(), key) << key.size();
    if (!h.encoded) {
      EXPECT_EQ(decoded.data(), content) << key.size();
    }

    EXPECT_TRUE(oah::key::Matches(h, content, ek.content(), ek.len())) << key.size();

    const ASCIIStr other(key + "Z");
    EXPECT_FALSE(oah::key::Matches(h, content, other.content(), other.len())) << key.size();
  };
  for (uint32_t len : {0u, 1u, 7u, 8u, 63u, 64u, 127u, 128u, 500u})
    check(string(len, 'a'));

  string non_ascii = "abc";
  non_ascii.push_back(static_cast<char>(0x80));
  check(non_ascii);
}

TEST_F(OAHSetTest, ShrinkUsesOverloadAwareTarget) {
  for (unsigned i = 0; i < 5; ++i) {
    EXPECT_TRUE(ss_->Add(absl::StrCat("member", i)));
  }
  ss_->Reserve(128 * OAHSet::kOverloadFactor);
  EXPECT_EQ(ss_->BucketCount(), 128);

  // The requested target is above OAH's minimum.
  ss_->Shrink(8);
  EXPECT_EQ(ss_->BucketCount(), 8u);

  // Automatic shrinking starts strictly below half the bucket count.
  ss_->Erase("member4");
  EXPECT_EQ(ss_->BucketCount(), 8u);
  ss_->Erase("member3");
  EXPECT_EQ(ss_->BucketCount(), 4u);
}

TEST_F(OAHSetTest, ShrinkToMinimumBuckets) {
  struct HashAccess : OAHSet {
    using OAHSet::CalcExtHash;
    using OAHSet::RestoreHash;
  };
  // Reconstruct fingerprints across the 16-bucket boundary, including the 0 -> 1 remap and any
  // displacement into the next aligned window. Every smaller table must derive the same home
  // bucket and fingerprint as from the original hash.
  for (uint32_t prev_log = 2; prev_log <= 20; ++prev_log) {
    for (uint64_t hash : {uint64_t{0}, uint64_t{1} << 52, uint64_t{3} << 52, ~uint64_t{0}}) {
      const uint64_t ext_hash = HashAccess::CalcExtHash(hash, prev_log);
      const uint32_t home_bucket = hash >> (64 - prev_log);
      for (uint32_t displacement = 0; displacement < OAHSet::kDisplacementSize; ++displacement) {
        SCOPED_TRACE(absl::StrCat("capacity_log=", prev_log, ", hash=", hash,
                                  ", displacement=", displacement));
        const uint64_t restored =
            HashAccess::RestoreHash(ext_hash, prev_log, home_bucket + displacement);
        for (uint32_t new_log = 1; new_log < prev_log; ++new_log) {
          EXPECT_EQ(HashAccess::CalcExtHash(restored, new_log),
                    HashAccess::CalcExtHash(hash, new_log));
          EXPECT_EQ(restored >> (64 - new_log), hash >> (64 - new_log));
        }
      }
    }
  }

  ss_->Reserve(1);
  EXPECT_EQ(ss_->BucketCount(), OAHSet::kMinBucketCount);

  vector<string> keys = {"first", "second"};
  for (const string& key : keys)
    EXPECT_TRUE(ss_->Add(key));

  ss_->Reserve(128 * OAHSet::kOverloadFactor);
  ss_->Shrink(16);
  ss_->Shrink(1);
  EXPECT_EQ(ss_->BucketCount(), OAHSet::kMinBucketCount);
  for (const string& key : keys)
    EXPECT_TRUE(ss_->Contains(key));
  ss_->Reserve(16);  // The physical probe slots already satisfy this reservation.
  EXPECT_EQ(ss_->BucketCount(), OAHSet::kMinBucketCount);

  const auto scan_all = [this] {
    unordered_set<string> result;
    uint32_t cursor = 0;
    do {
      cursor = ss_->Scan(cursor, [&](string_view key) { result.emplace(key); });
    } while (cursor != 0);
    return result;
  };

  EXPECT_TRUE(ss_->Add("expired", 1));
  ss_->set_time(1);
  EXPECT_EQ(scan_all(), unordered_set<string>(keys.begin(), keys.end()));

  for (size_t i = keys.size(); i < 34; ++i) {
    keys.push_back(absl::StrCat("member", i));
    EXPECT_TRUE(ss_->Add(keys.back()));
  }

  EXPECT_EQ(scan_all(), unordered_set<string>(keys.begin(), keys.end()));

  keys.push_back("member34");
  EXPECT_TRUE(ss_->Add(keys.back()));  // Grows from the compact minimum representation.
  EXPECT_EQ(ss_->BucketCount(), 32u);
  for (const string& key : keys)
    EXPECT_TRUE(ss_->Contains(key));
}

TEST_F(OAHSetTest, AsciiEncoding) {
  string ascii_key(80, 'a');                // 80 ascii chars -> 70 packed bytes
  string boundary(128, 'b');                // largest ascii-encodable key
  string too_long(129, 'c');                // one over -> raw
  string non_ascii(80, 'd');                //
  non_ascii[40] = static_cast<char>(0xC3);  // a non-ascii byte -> raw

  for (string* k : {&ascii_key, &boundary, &too_long, &non_ascii})
    EXPECT_TRUE(ss_->Add(*k)) << k->size();

  // Duplicate detection runs in the encoded state.
  EXPECT_FALSE(ss_->Add(ascii_key));
  EXPECT_FALSE(ss_->Add(boundary));

  // Encodable keys are packed; the others stay raw.
  auto it = ss_->Find(ascii_key);
  ASSERT_NE(it, ss_->end());
  EXPECT_EQ(it->KeyContent().size(), detail::binpacked_len(80));
  EXPECT_LT(it->KeyContent().size(), ascii_key.size());
  EXPECT_EQ(ss_->Find(boundary)->KeyContent().size(), detail::binpacked_len(128));
  EXPECT_EQ(ss_->Find(too_long)->KeyContent().size(), too_long.size());
  EXPECT_EQ(ss_->Find(non_ascii)->KeyContent().size(), non_ascii.size());

  // Lookups distinguish keys that would pack to the same byte count but differ in length.
  EXPECT_FALSE(ss_->Contains(string(79, 'a')));
  EXPECT_FALSE(ss_->Contains(string(81, 'a')));

  // Iteration reconstructs the logical keys.
  unordered_set<string> seen;
  for (auto e = ss_->begin(); e != ss_->end(); ++e)
    seen.insert(string{KeyOf(*e)});
  for (string* k : {&ascii_key, &boundary, &too_long, &non_ascii})
    EXPECT_TRUE(seen.count(*k)) << k->size();

  for (string* k : {&ascii_key, &boundary, &too_long, &non_ascii}) {
    EXPECT_TRUE(ss_->Erase(*k)) << k->size();
    EXPECT_FALSE(ss_->Contains(*k)) << k->size();
  }
}

TEST_F(OAHSetTest, DecodedKeyLifetimeAndRawZeroCopy) {
  const string first(80, 'a');
  const string second(80, 'b');
  const string raw(129, 'c');  // exceeds the ASCII codec limit, so it stays raw
  ASSERT_TRUE(ss_->Add(first));
  ASSERT_TRUE(ss_->Add(second));
  ASSERT_TRUE(ss_->Add(raw));

  auto first_it = ss_->Find(first);
  auto second_it = ss_->Find(second);
  auto raw_it = ss_->Find(raw);
  ASSERT_NE(first_it, ss_->end());
  ASSERT_NE(second_it, ss_->end());
  ASSERT_NE(raw_it, ss_->end());

  // Each encoded handle owns its decoded bytes, so decoding another key cannot overwrite it.
  auto first_key = Key(first_it);
  const string_view first_view = first_key.view();
  auto second_key = Key(second_it);
  EXPECT_EQ(first_view, first);
  EXPECT_EQ(second_key.view(), second);
  const uintptr_t first_addr = reinterpret_cast<uintptr_t>(&first_key);
  const uintptr_t first_data = reinterpret_cast<uintptr_t>(first_key.data());
  EXPECT_GE(first_data, first_addr);
  EXPECT_LT(first_data, first_addr + sizeof(first_key));

  // Raw keys remain a direct view into the entry instead of being copied into scratch storage.
  auto raw_key = Key(raw_it);
  EXPECT_EQ(raw_key.view(), raw);
  EXPECT_EQ(raw_key.data(), raw_it->KeyContent().data());

  // Scan views are valid in the callback; callers copy them when retaining results. Raw keys stay
  // entry-backed during the callback.
  unordered_set<string> scanned;
  uint32_t cursor = 0;
  do {
    cursor = ss_->Scan(cursor, [&](string_view key) {
      scanned.emplace(key);
      if (key == raw) {
        EXPECT_EQ(key.data(), raw_it->KeyContent().data());
      }
    });
  } while (cursor != 0);
  EXPECT_EQ(scanned, (unordered_set<string>{first, second, raw}));

  // Encoded handles remain self-contained when copied and outlive the entry storage.
  vector<oah::key::Decoded> retained_encoded{first_key, second_key};
  ss_->Clear();
  EXPECT_EQ(first_key.view(), first);
  EXPECT_EQ(second_key.view(), second);
  unordered_set<string> retained_views;
  for (const auto& key : retained_encoded)
    retained_views.emplace(key.view());
  EXPECT_EQ(retained_views, (unordered_set<string>{first, second}));
}

TEST_F(OAHSetTest, PtrVectorLinearThenDouble) {
  uint64_t slot = PtrVector<int>::Create(2);
  PtrVector<int> vp(slot);
  EXPECT_EQ(vp.Size(), 2u);
  vp[0] = 1;
  vp[1] = 2;

  // Linear growth (+2 elements) up to and including kLinearMax (1024); sizes stay even.
  for (size_t expected = 4; expected <= 1024; expected += 2) {
    const size_t prev = vp.Size();
    vp.Grow();
    EXPECT_EQ(vp.Size(), expected);
    EXPECT_EQ(vp[0], 1);     // existing elements preserved across reallocation
    EXPECT_EQ(vp[prev], 0);  // newly added slots are default-constructed
  }
  EXPECT_EQ(vp.Size(), 1024u);

  // At/above kLinearMax the vector switches to doubling (log-mode encoding).
  vp.Grow();
  EXPECT_EQ(vp.Size(), 2048u);
  vp.Grow();
  EXPECT_EQ(vp.Size(), 4096u);
  EXPECT_EQ(vp[0], 1);
  EXPECT_EQ(vp[1], 2);

  PtrVector<int>::Destroy(vp.Release());
}

// Counts live instances so a test can assert that every slot's destructor runs.
struct LiveCounter {
  static inline int live = 0;
  uint64_t v = 0;

  LiveCounter() {
    ++live;
  }
  LiveCounter(LiveCounter&& o) noexcept : v(o.v) {
    o.v = 0;
    ++live;
  }
  LiveCounter& operator=(LiveCounter&& o) noexcept {
    v = o.v;
    o.v = 0;
    return *this;
  }
  ~LiveCounter() {
    --live;
  }
  explicit operator bool() const {
    return v != 0;
  }
};

TEST_F(OAHSetTest, PtrVectorDestroysAllElements) {
  // Regression: Destroy() must run ~T() on every placement-new'd slot, not just the
  // occupied (truthy) ones. Otherwise non-trivially-destructible elements -- including
  // moved-from ones -- are leaked when the backing storage is freed.
  LiveCounter::live = 0;
  uint64_t slot = PtrVector<LiveCounter>::Create(4);
  PtrVector<LiveCounter> vec(slot);
  ASSERT_EQ(LiveCounter::live, 4);  // all four slots are default-constructed

  vec[0].v = 7;                     // occupy one slot; the other three stay "empty"
  vec.Grow();                       // reallocates: moves survivors, frees the old buffer
  ASSERT_EQ(LiveCounter::live, 6);  // linear grow 4 -> 6, old buffer fully destroyed

  PtrVector<LiveCounter>::Destroy(vec.Release());
  EXPECT_EQ(LiveCounter::live, 0);  // every slot, empty or moved-from, was destroyed
}

TEST_F(OAHSetTest, PtrVectorSpareElements) {
  using Vec = PtrVector<LiveCounter, 3>;
  LiveCounter::live = 0;
  uint64_t slot = Vec::Create(4);
  Vec vec(slot);
  EXPECT_EQ(LiveCounter::live, 7);  // spare slots are constructed too

  vec.Raw()[6].v = 2;  // last spare slot
  vec.Resize(2048);    // log-mode size
  EXPECT_EQ(vec.Size(), 2048u);
  EXPECT_EQ(Vec::AllocCountOf(slot), 2051u);
  EXPECT_EQ(vec[6].v, 2u);

  Vec::Destroy(vec.Release());
  EXPECT_EQ(LiveCounter::live, 0);
}

TEST_F(OAHSetTest, OAHEntryTest) {
  uint64_t bits = CreateEntry("0123456789", 2);
  OAHEntry test(bits);

  EXPECT_EQ(KeyOf(test), "0123456789"sv);
  EXPECT_EQ(test.GetExpiry(), 2);

  OAHEntry::Destroy(test.Release());
}

TEST_F(OAHSetTest, KeySizeEncoding) {
  // Round-trips the size encoding across its field-width boundaries -- inline (< 64B), 1 extra
  // byte (< 8KB) and 3 extra bytes (larger) -- both at the OAHEntry level (with/without expiry)
  // and through the full Add/Find/Erase path, whose duplicate detection relies on Key() decoding.
  vector<string> keys;
  for (uint32_t sz : {0u, 63u, 64u, 8191u, 8192u, 100000u}) {
    string key(sz, 'x');
    if (sz)
      key[sz - 1] = 'z';  // make the tail byte observable
    keys.push_back(key);

    for (uint32_t expiry : {UINT32_MAX, 7u}) {
      uint64_t bits = CreateEntry(key, expiry);
      OAHEntry e(bits);
      EXPECT_EQ(KeyOf(e), key);
      EXPECT_EQ(e.HasExpiry(), expiry != UINT32_MAX);
      if (expiry != UINT32_MAX) {
        EXPECT_EQ(e.GetExpiry(), expiry);
      }
      OAHEntry::Destroy(e.Release());
    }
  }

  for (const auto& k : keys)
    EXPECT_TRUE(ss_->Add(k));
  for (const auto& k : keys)
    EXPECT_FALSE(ss_->Add(k));  // duplicate detection relies on Key() decoding the size
  for (const auto& k : keys)
    EXPECT_TRUE(ss_->Contains(k));
  EXPECT_EQ(ss_->UpperBoundSize(), keys.size());
  for (const auto& k : keys)
    EXPECT_TRUE(ss_->Erase(k));
  EXPECT_EQ(ss_->UpperBoundSize(), 0u);
}

TEST_F(OAHSetTest, OAHPtrInsertRemove) {
  // OAHPtr is a non-owning view over a uint64_t slot; the test owns the slot and frees
  // the leftover collision array explicitly at the end.
  uint64_t slot = 0;
  OAHPtr<OAHEntry> test{slot};
  test.Assign(CreateEntry("0123456789", 2));

  EXPECT_EQ(KeyOf(test[0]), "0123456789"sv);
  EXPECT_EQ(test[0].GetExpiry(), 2);

  EXPECT_EQ(test.Insert(CreateEntry("123456789")),
            16);                                        // promote to a 2-element vector
  EXPECT_EQ(test.Insert(CreateEntry("23456789")), 16);  // linear grow 2 -> 4

  uint64_t removed0 = test.Remove(0);
  EXPECT_TRUE(removed0);
  OAHEntry::Destroy(removed0);
  EXPECT_FALSE(test.Remove(0));  // cell already empty -> 0 bits

  uint64_t removed2 = test.Remove(2);
  uint64_t removed1 = test.Remove(1);
  EXPECT_EQ(KeyOf(OAHEntry(removed2)), "23456789");
  EXPECT_EQ(KeyOf(OAHEntry(removed1)), "123456789");
  OAHEntry::Destroy(removed2);
  OAHEntry::Destroy(removed1);

  test.Clear();  // free the now-empty collision array
}

TEST_F(OAHSetTest, OAHSetAddFindTest) {
  OAHSet ss;
  std::set<std::string> test_set;

  for (int i = 0; i < 10000; ++i) {
    test_set.insert(base::RandStr(20));
  }

  for (const auto& s : test_set) {
    EXPECT_TRUE(ss.Add(s));
  }

  for (const auto& s : test_set) {
    auto e = ss.Find(s);
    EXPECT_EQ(KeyOf(*e), s);
  }

  // ~10000 elements at kOverloadFactor=2 (grow when size_ >= table size * 2).
  EXPECT_EQ(ss.BucketCount(), 8192);
}

TEST_F(OAHSetTest, Basic) {
  EXPECT_TRUE(ss_->Add("foo"sv));
  EXPECT_TRUE(ss_->Add("bar"sv));
  uint32_t size = ss_->UpperBoundSize();
  EXPECT_FALSE(ss_->Add("foo"sv));
  EXPECT_FALSE(ss_->Add("bar"sv));
  EXPECT_EQ(ss_->UpperBoundSize(), size);
  EXPECT_TRUE(ss_->Contains("foo"sv));
  EXPECT_TRUE(ss_->Contains("bar"sv));
  EXPECT_EQ(2, ss_->UpperBoundSize());
}

// Regression: re-adding existing keys must never store a duplicate, even
// across multiple rehashes and after entries have overflowed into a vector at
// ext_bid. UpperBoundSize alone is insufficient: a buggy AddUnique would still
// increment size_ exactly once. We iterate and assert each key appears exactly once.
TEST_F(OAHSetTest, NoDuplicateInsertion) {
  constexpr int kNumKeys = 2000;  // enough for several Reserve→Rehash cycles
  std::vector<std::string> keys;
  keys.reserve(kNumKeys);
  for (int i = 0; i < kNumKeys; ++i) {
    keys.push_back(absl::StrCat("dup_key_", i));
    EXPECT_TRUE(ss_->Add(keys.back())) << "first add of " << keys.back();
  }
  const uint32_t size_before = ss_->UpperBoundSize();

  // Re-add every key.
  for (const auto& k : keys) {
    EXPECT_FALSE(ss_->Add(k)) << "re-add of " << k;
  }
  EXPECT_EQ(ss_->UpperBoundSize(), size_before);

  // Erase half, then re-add them — exercises both the empty-slot reuse and
  // the "key was here, now gone, must re-insert" paths in AddUnique.
  for (size_t i = 0; i < keys.size(); i += 2) {
    EXPECT_TRUE(ss_->Erase(keys[i]));
  }
  for (size_t i = 0; i < keys.size(); i += 2) {
    EXPECT_TRUE(ss_->Add(keys[i])) << "re-add after erase of " << keys[i];
  }
  EXPECT_EQ(ss_->UpperBoundSize(), size_before);

  // Final pass: re-add every key, none should be inserted.
  for (const auto& k : keys) {
    EXPECT_FALSE(ss_->Add(k)) << "final re-add of " << k;
  }

  std::unordered_set<std::string> seen;
  size_t total = 0;
  for (auto it = ss_->begin(); it != ss_->end(); ++it) {
    EXPECT_TRUE(seen.insert(std::string(KeyOf(*it))).second) << "duplicate: " << KeyOf(*it);
    ++total;
  }
  EXPECT_EQ(seen.size(), keys.size());
  EXPECT_EQ(total, keys.size());
}

TEST_F(OAHSetTest, StandardAddErase) {
  EXPECT_TRUE(ss_->Add("@@@@@@@@@@@@@@@@") != ss_->end());
  EXPECT_TRUE(ss_->Add("A@@@@@@@@@@@@@@@") != ss_->end());
  EXPECT_TRUE(ss_->Add("AA@@@@@@@@@@@@@@") != ss_->end());
  EXPECT_TRUE(ss_->Add("AAA@@@@@@@@@@@@@") != ss_->end());
  EXPECT_TRUE(ss_->Add("AAAAAAAAA@@@@@@@") != ss_->end());
  EXPECT_TRUE(ss_->Add("AAAAAAAAAA@@@@@@") != ss_->end());
  EXPECT_TRUE(ss_->Add("AAAAAAAAAAAAAAA@") != ss_->end());
  EXPECT_TRUE(ss_->Add("AAAAAAAAAAAAAAAA") != ss_->end());
  EXPECT_TRUE(ss_->Add("AAAAAAAAAAAAAAAD") != ss_->end());
  EXPECT_TRUE(ss_->Add("BBBBBAAAAAAAAAAA") != ss_->end());
  EXPECT_TRUE(ss_->Add("BBBBBBBBAAAAAAAA") != ss_->end());
  EXPECT_TRUE(ss_->Add("CCCCCBBBBBBBBBBB") != ss_->end());

  // Remove link in the middle of chain
  EXPECT_TRUE(ss_->Erase("BBBBBBBBAAAAAAAA"));
  // Remove start of a chain
  EXPECT_TRUE(ss_->Erase("CCCCCBBBBBBBBBBB"));
  // Remove end of link
  EXPECT_TRUE(ss_->Erase("AAA@@@@@@@@@@@@@"));
  // Remove only item in chain
  EXPECT_TRUE(ss_->Erase("AA@@@@@@@@@@@@@@"));
  EXPECT_TRUE(ss_->Erase("AAAAAAAAA@@@@@@@"));
  EXPECT_TRUE(ss_->Erase("AAAAAAAAAA@@@@@@"));
  EXPECT_TRUE(ss_->Erase("AAAAAAAAAAAAAAA@"));
}

TEST_F(OAHSetTest, DisplacedBug) {
  string_view vals[] = {"imY", "OVl", "NhH", "BCe", "YDL", "lpb",
                        "nhF", "xod", "zYR", "PSa", "hce", "cTR"};
  ss_->AddMany(absl::MakeSpan(vals), UINT32_MAX);

  ss_->Add("fIc");
  ss_->Erase("YDL");
  ss_->Add("fYs");
  ss_->Erase("hce");
  ss_->Erase("nhF");
  ss_->Add("dye");
  ss_->Add("xZT");
  ss_->Add("LVK");
  ss_->Erase("zYR");
  ss_->Erase("fYs");
  ss_->Add("ueB");
  ss_->Erase("PSa");
  ss_->Erase("OVl");
  ss_->Add("cga");
  ss_->Add("too");
  ss_->Erase("ueB");
  ss_->Add("HZe");
  ss_->Add("oQn");
  ss_->Erase("too");
  ss_->Erase("HZe");
  ss_->Erase("xZT");
  ss_->Erase("cga");
  ss_->Erase("cTR");
  ss_->Erase("BCe");
  ss_->Add("eua");
  ss_->Erase("lpb");
  ss_->Add("OXK");
  ss_->Add("QmO");
  ss_->Add("SzV");
  ss_->Erase("QmO");
  ss_->Add("jbe");
  ss_->Add("BPN");
  ss_->Add("OfH");
  ss_->Add("Muf");
  ss_->Add("CwP");
  ss_->Erase("Muf");
  ss_->Erase("xod");
  ss_->Add("Cis");
  ss_->Add("Xvd");
  ss_->Erase("SzV");
  ss_->Erase("eua");
  ss_->Add("DGb");
  ss_->Add("leD");
  ss_->Add("MVX");
  ss_->Add("HPq");
}

// Stresses the SIMD Find/Erase probe across every code path: the displacement
// window, the extension vector (forced by many collisions into a tiny table),
// the lazy-zero hash cache left behind by repeated rehashes, and TTL expiry
// observed during a Find/Erase probe. Mixed live/erased/expired members must
// be resolved correctly.
TEST_F(OAHSetTest, SimdFindEraseStress) {
  constexpr size_t kNum = 20000;
  ss_->Reserve(4);  // start tiny so growth + vector overflow both happen
  ss_->set_time(10);

  std::vector<std::string> live;       // present, no TTL
  std::vector<std::string> ttl_alive;  // present, TTL in the future
  std::vector<std::string> ttl_dead;   // inserted with TTL that expires at time=50
  std::vector<std::string> erased;     // inserted then erased

  for (size_t i = 0; i < kNum; ++i) {
    std::string s = absl::StrCat("simd_member_", i);
    switch (i % 4) {
      case 0:
        EXPECT_TRUE(ss_->Add(s));
        live.push_back(s);
        break;
      case 1:
        EXPECT_TRUE(ss_->Add(s, 100));  // expires at 110, survives time=50
        ttl_alive.push_back(s);
        break;
      case 2:
        EXPECT_TRUE(ss_->Add(s, 5));  // expires at 15, dead by time=50
        ttl_dead.push_back(s);
        break;
      default:
        EXPECT_TRUE(ss_->Add(s));
        EXPECT_TRUE(ss_->Erase(s));
        erased.push_back(s);
        break;
    }
  }

  ss_->set_time(50);  // ttl_dead entries are now expired

  for (const auto& s : live) {
    auto it = ss_->Find(s);
    ASSERT_NE(it, ss_->end()) << s;
    EXPECT_EQ(KeyOf(*it), s);
    EXPECT_FALSE(it.HasExpiry());
  }
  for (const auto& s : ttl_alive) {
    auto it = ss_->Find(s);
    ASSERT_NE(it, ss_->end()) << s;
    EXPECT_EQ(it.ExpiryTime(), 110u);
  }
  for (const auto& s : ttl_dead) {
    EXPECT_EQ(ss_->Find(s), ss_->end()) << "should be expired: " << s;
    EXPECT_FALSE(ss_->Erase(s)) << "expired erase: " << s;
  }
  for (const auto& s : erased) {
    EXPECT_EQ(ss_->Find(s), ss_->end()) << "should be erased: " << s;
    EXPECT_FALSE(ss_->Erase(s)) << "double erase: " << s;
  }

  // Erase every live + ttl_alive member via the SIMD probe; each must hit once.
  for (const auto& s : live)
    EXPECT_TRUE(ss_->Erase(s)) << s;
  for (const auto& s : ttl_alive)
    EXPECT_TRUE(ss_->Erase(s)) << s;
  for (const auto& s : live)
    EXPECT_EQ(ss_->Find(s), ss_->end()) << s;
  for (const auto& s : ttl_alive)
    EXPECT_EQ(ss_->Find(s), ss_->end()) << s;

  // Erasing below half the bucket count shrank the table step by step down to its minimum,
  // releasing the spare bucket capacity and collision vectors.
  EXPECT_EQ(ss_->BucketCount(), OAHSet::kMinBucketCount);
  EXPECT_EQ(ss_->SetMallocUsed(), ss_->Capacity() * sizeof(oah::TaggedPtr));
}

TEST_F(OAHSetTest, Resizing) {
  constexpr size_t num_strs = 4096;
  unordered_set<string> strs;
  while (strs.size() != num_strs) {
    auto str = random_string(generator_, 10);
    strs.insert(str);
  }

  unsigned size = 0;
  for (auto it = strs.begin(); it != strs.end(); ++it) {
    const auto& str = *it;
    EXPECT_TRUE(ss_->Add(str, 1));
    EXPECT_EQ(ss_->UpperBoundSize(), size + 1);

    // make sure we haven't lost any items after a grow
    // which happens every power of 2
    if ((size & (size - 1)) == 0) {
      for (auto j = strs.begin(); j != it; ++j) {
        const auto& str = *j;
        auto it = ss_->Find(str);
        ASSERT_NE(it, ss_->end());
        EXPECT_TRUE(it.HasExpiry());
        EXPECT_EQ(it.ExpiryTime(), ss_->time_now() + 1);
      }
    }
    ++size;
  }
}

TEST_F(OAHSetTest, SimpleScan) {
  unordered_set<string_view> info = {"foo", "bar"};
  unordered_set<string> seen;

  for (auto str : info) {
    EXPECT_TRUE(ss_->Add(str));
  }

  uint32_t cursor = 0;
  do {
    cursor = ss_->Scan(cursor, [&](std::string_view str) {
      EXPECT_TRUE(info.count(str));
      seen.insert(string{str});
    });
  } while (cursor != 0);

  EXPECT_EQ(seen.size(), info.size());
  for (string_view s : info)
    EXPECT_TRUE(seen.count(string{s})) << s;
}

// // Ensure REDIS scan guarantees are met
TEST_F(OAHSetTest, ScanGuarantees) {
  unordered_set<string_view> to_be_seen = {"foo", "bar"};
  unordered_set<string_view> not_be_seen = {"AAA", "BBB"};
  unordered_set<string_view> maybe_seen = {"AA@@@@@@@@@@@@@@", "AAA@@@@@@@@@@@@@",
                                           "AAAAAAAAA@@@@@@@", "AAAAAAAAAA@@@@@@"};
  unordered_set<string> seen;

  auto scan_callback = [&](std::string_view str) {
    EXPECT_TRUE(to_be_seen.count(str) || maybe_seen.count(str));
    EXPECT_FALSE(not_be_seen.count(str));
    if (to_be_seen.count(str)) {
      seen.insert(string{str});
    }
  };

  EXPECT_EQ(ss_->Scan(0, scan_callback), 0);

  for (auto str : not_be_seen) {
    EXPECT_TRUE(ss_->Add(str));
  }

  for (auto str : not_be_seen) {
    EXPECT_TRUE(ss_->Erase(str));
  }

  for (auto str : to_be_seen) {
    EXPECT_TRUE(ss_->Add(str));
  }

  // should reach at least the first item in the set
  uint32_t cursor = ss_->Scan(0, scan_callback);

  for (auto str : maybe_seen) {
    EXPECT_TRUE(ss_->Add(str));
  }

  while (cursor != 0) {
    cursor = ss_->Scan(cursor, scan_callback);
  }

  EXPECT_TRUE(seen.size() == to_be_seen.size());
}

TEST_F(OAHSetTest, IntOnly) {
  constexpr size_t num_ints = 8192;
  unordered_set<unsigned int> numbers;
  for (size_t i = 0; i < num_ints; ++i) {
    numbers.insert(i);
    EXPECT_TRUE(ss_->Add(to_string(i)));
  }
  EXPECT_EQ(ss_->UpperBoundSize(), num_ints);

  for (size_t i = 0; i < num_ints; ++i) {
    ASSERT_FALSE(ss_->Add(to_string(i)));
  }
  EXPECT_EQ(ss_->UpperBoundSize(), num_ints);

  size_t num_remove = generator_() % 4096;
  unordered_set<string> removed;

  for (size_t i = 0; i < num_remove; ++i) {
    auto remove_int = generator_() % num_ints;
    auto remove = to_string(remove_int);
    if (numbers.count(remove_int)) {
      ASSERT_TRUE(ss_->Contains(remove)) << remove_int;
      EXPECT_TRUE(ss_->Erase(remove));
      numbers.erase(remove_int);
    } else {
      EXPECT_FALSE(ss_->Erase(remove));
    }

    EXPECT_FALSE(ss_->Contains(remove));
    removed.insert(remove);
  }

  size_t expected_seen = 0;
  auto scan_callback = [&](std::string_view str_v) {
    std::string str(str_v);
    EXPECT_FALSE(removed.count(str));

    if (numbers.count(std::atoi(str.data()))) {
      ++expected_seen;
    }
  };

  uint32_t cursor = 0;
  do {
    cursor = ss_->Scan(cursor, scan_callback);
    // randomly throw in some new numbers
    uint32_t val = generator_();
    ss_->Add(to_string(val));
  } while (cursor != 0);

  EXPECT_GE(expected_seen + removed.size(), num_ints);
}

TEST_F(OAHSetTest, XtremeScanGrow) {
  unordered_set<string> to_see, force_grow, seen;

  while (to_see.size() != 8) {
    to_see.insert(random_string(generator_, 10));
  }

  while (force_grow.size() != 8192) {
    string str = random_string(generator_, 10);

    if (to_see.count(str)) {
      continue;
    }

    force_grow.insert(random_string(generator_, 10));
  }

  for (auto& str : to_see) {
    EXPECT_TRUE(ss_->Add(str));
  }

  auto scan_callback = [&](string_view strv) {
    std::string str(strv);
    if (to_see.count(str)) {
      seen.insert(str);
    }
  };

  uint32_t cursor = ss_->Scan(0, scan_callback);

  // force approx 10 grows
  for (auto& s : force_grow) {
    EXPECT_TRUE(ss_->Add(s));
  }

  while (cursor != 0) {
    cursor = ss_->Scan(cursor, scan_callback);
  }

  EXPECT_EQ(seen.size(), to_see.size());
}

TEST_F(OAHSetTest, Iteration) {
  ss_->Add("foo");
  for (const auto& ptr : *ss_) {
    LOG(INFO) << ptr;
  }
  ss_->Clear();
  constexpr size_t num_items = 8192;
  unordered_set<string> to_insert;

  while (to_insert.size() != num_items) {
    auto str = random_string(generator_, 10);
    if (to_insert.count(str)) {
      continue;
    }

    to_insert.insert(str);
    EXPECT_TRUE(ss_->Add(str));
  }

  ss_->Add("expired", 1);
  ss_->Reserve(num_items * 4 * OAHSet::kOverloadFactor);
  ss_->set_time(2);

  for (const auto& ptr : *ss_) {
    std::string str(KeyOf(ptr));
    EXPECT_TRUE(to_insert.count(str));
    to_insert.erase(str);
  }

  EXPECT_EQ(to_insert.size(), 0);
  EXPECT_EQ(ss_->BucketCount(), num_items * 4);
}

TEST_F(OAHSetTest, SetFieldExpireHasExpiry) {
  EXPECT_TRUE(ss_->Add("k1", 100));
  auto k = ss_->Find("k1");
  EXPECT_TRUE(k.HasExpiry());
  EXPECT_EQ(k.ExpiryTime(), 100);
  k.SetExpiryTime(1);
  EXPECT_TRUE(k.HasExpiry());
  EXPECT_EQ(k.ExpiryTime(), 1);
}

TEST_F(OAHSetTest, SetFieldExpireNoHasExpiry) {
  EXPECT_TRUE(ss_->Add("k1"));
  auto k = ss_->Find("k1");
  EXPECT_FALSE(k.HasExpiry());
  k.SetExpiryTime(10);
  EXPECT_TRUE(k.HasExpiry());
  EXPECT_EQ(k.ExpiryTime(), 10);
}

TEST_F(OAHSetTest, SweepExpired) {
  ss_->set_time(1);
  for (unsigned i = 0; i < 10; ++i)
    EXPECT_TRUE(ss_->Add(absl::StrCat("m", i), i < 5 ? 1 : 10));
  EXPECT_FALSE(ss_->ExpiryDue(1));
  EXPECT_TRUE(ss_->ExpiryDue(2));

  std::vector<std::string> deleted;
  uint32_t cursor = 0;
  do {
    cursor = ss_->SweepExpired(2, cursor, 1, &deleted);
  } while (cursor != 0);
  EXPECT_EQ(deleted.size(), 5u);
  EXPECT_EQ(ss_->UpperBoundSize(), 5u);

  // The pass recomputed the earliest deadline.
  EXPECT_FALSE(ss_->ExpiryDue(10));
  EXPECT_TRUE(ss_->ExpiryDue(11));
}

TEST_F(OAHSetTest, Ttl) {
  EXPECT_TRUE(ss_->Add("bla"sv, 1));
  EXPECT_FALSE(ss_->Add("bla"sv, 1));
  auto it = ss_->Find("bla"sv);
  EXPECT_EQ(1u, it.ExpiryTime());

  ss_->set_time(1);
  EXPECT_TRUE(ss_->Add("bla"sv, 1));
  EXPECT_EQ(1u, ss_->UpperBoundSize());

  for (unsigned i = 0; i < 100; ++i) {
    EXPECT_TRUE(ss_->Add(absl::StrCat("foo", i), 1));
  }
  EXPECT_EQ(101u, ss_->UpperBoundSize());
  it = ss_->Find("foo50");
  EXPECT_EQ("foo50"sv, KeyOf(*it));
  EXPECT_EQ(2u, it.ExpiryTime());

  ss_->Reserve(256 * OAHSet::kOverloadFactor);
  ss_->set_time(2);
  EXPECT_FALSE(ss_->Contains("foo0"));
  EXPECT_EQ(ss_->BucketCount(), 256u);

  // Sweep all `foo` entries without changing capacity.
  std::vector<std::string> deleted;
  uint32_t cursor = 0;
  do {
    cursor = ss_->SweepExpired(2, cursor, 1, &deleted);
  } while (cursor != 0);
  EXPECT_EQ(ss_->BucketCount(), 256u);

  for (unsigned i = 0; i < 100; ++i) {
    EXPECT_TRUE(ss_->Add(absl::StrCat("bar", i)));
  }
  EXPECT_EQ(100u, ss_->UpperBoundSize());
  it = ss_->Find("bar50");
  EXPECT_FALSE(it.HasExpiry());

  for (auto it = ss_->begin(); it != ss_->end(); ++it) {
    ASSERT_TRUE(absl::StartsWith(KeyOf(*it), "bar")) << KeyOf(*it);
    string str(KeyOf(*it));
    VLOG(1) << *it;
  }
}

TEST_F(OAHSetTest, Grow) {
  for (size_t j = 0; j < 10; ++j) {
    for (size_t i = 0; i < 4098; ++i) {
      ss_->Reserve(generator_() % 256);
      auto str = random_string(generator_, 3);
      ss_->Add(str);
    }
    ss_->Clear();
  }
}

TEST_F(OAHSetTest, Reserve) {
  vector<string> strs;

  for (size_t i = 0; i < 10; ++i) {
    strs.push_back(random_string(generator_, 10));
    ss_->Add(strs.back());
  }

  for (size_t j = 2; j < 20; j += 3) {
    ss_->Reserve(j * 20);
    for (size_t i = 0; i < 10; ++i) {
      ASSERT_TRUE(ss_->Contains(strs[i]));
    }
  }
}

TEST_F(OAHSetTest, Fill) {
  for (size_t i = 0; i < 100; ++i) {
    ss_->Add(random_string(generator_, 10));
  }
  OAHSet s2;
  ss_->Fill(&s2);
  EXPECT_EQ(s2.UpperBoundSize(), ss_->UpperBoundSize());
  for (const auto& s : *ss_) {
    EXPECT_TRUE(s2.Contains(KeyOf(s)));
  }
}

TEST_F(OAHSetTest, ExpirationUsedTracking) {
  EXPECT_FALSE(ss_->ExpirationUsed());

  EXPECT_TRUE(ss_->Add("no_ttl"sv));
  EXPECT_FALSE(ss_->ExpirationUsed());

  EXPECT_TRUE(ss_->Add("with_ttl"sv, 100));
  EXPECT_TRUE(ss_->ExpirationUsed());

  ss_->Clear();
  EXPECT_FALSE(ss_->ExpirationUsed());
}

TEST_F(OAHSetTest, AddManyKeepTtl) {
  // keepttl=true: existing entries keep their original TTL (or none).
  EXPECT_TRUE(ss_->Add("k1"sv, 100));
  EXPECT_TRUE(ss_->Add("k2"sv));  // no TTL

  string_view members[] = {"k1"sv, "k2"sv, "k3"sv};
  unsigned added = ss_->AddMany(absl::MakeSpan(members), 200, /*keepttl=*/true);
  EXPECT_EQ(added, 1u);  // only k3 is new

  EXPECT_EQ(ss_->Find("k1"sv).ExpiryTime(), 100u);  // unchanged
  EXPECT_FALSE(ss_->Find("k2"sv).HasExpiry());      // unchanged
  EXPECT_EQ(ss_->Find("k3"sv).ExpiryTime(), 200u);  // newly added with TTL
}

TEST_F(OAHSetTest, AddManyOverwriteTtl) {
  // keepttl=false with TTL: existing entries' expiry is updated to ttl_sec.
  EXPECT_TRUE(ss_->Add("k1"sv, 100));
  EXPECT_TRUE(ss_->Add("k2"sv));  // no TTL initially

  string_view members[] = {"k1"sv, "k2"sv, "k3"sv};
  unsigned added = ss_->AddMany(absl::MakeSpan(members), 200, /*keepttl=*/false);
  EXPECT_EQ(added, 1u);  // only k3 is new

  EXPECT_EQ(ss_->Find("k1"sv).ExpiryTime(), 200u);  // updated
  EXPECT_TRUE(ss_->Find("k2"sv).HasExpiry());       // got TTL
  EXPECT_EQ(ss_->Find("k2"sv).ExpiryTime(), 200u);
  EXPECT_EQ(ss_->Find("k3"sv).ExpiryTime(), 200u);
}

TEST_F(OAHSetTest, AddManyNoTtlIgnoresKeepttl) {
  // ttl_sec == UINT32_MAX: keepttl is irrelevant — existing entries are not touched.
  EXPECT_TRUE(ss_->Add("k1"sv, 100));

  string_view members[] = {"k1"sv};
  unsigned added = ss_->AddMany(absl::MakeSpan(members), UINT32_MAX, /*keepttl=*/false);
  EXPECT_EQ(added, 0u);
  EXPECT_EQ(ss_->Find("k1"sv).ExpiryTime(), 100u);  // unchanged — no TTL provided
}

TEST_F(OAHSetTest, ReallocIfNeededForceReallocates) {
  // With ForceReallocate, every entry's buffer is moved; content (key + TTL) must survive.
  for (size_t i = 0; i < 50; ++i) {
    EXPECT_TRUE(ss_->Add(absl::StrCat("key_", i, "_xxxxxxxx"), 100 + i));
  }
  size_t alloc_before = ss_->ObjMallocUsed();
  EXPECT_GT(alloc_before, 0u);

  PageUsage page_usage{CollectPageStats::NO, 0.9};
  page_usage.SetForceReallocate(true);

  size_t realloced = 0;
  for (auto it = ss_->begin(); it != ss_->end(); ++it) {
    if (it.ReallocIfNeeded(&page_usage))
      ++realloced;
  }
  EXPECT_EQ(realloced, 50u);

  // Every member is still present with its TTL intact.
  for (size_t i = 0; i < 50; ++i) {
    auto it = ss_->Find(absl::StrCat("key_", i, "_xxxxxxxx"));
    ASSERT_NE(it, ss_->end());
    EXPECT_EQ(it.ExpiryTime(), 100u + i);
  }
  // ObjMallocUsed remains roughly consistent (mimalloc usable size for same logical size).
  EXPECT_GT(ss_->ObjMallocUsed(), 0u);
}

TEST_F(OAHSetTest, ReallocIfNeededVectorEntry) {
  // Construct a vector slot directly via Insert — same shape as a colliding bucket.
  // OAHPtr is a non-owning view; the test owns `slot` and frees it at the end.
  uint64_t slot = 0;
  OAHPtr<OAHEntry> e{slot};
  e.Assign(CreateEntry("first_entry_payload"));
  (void)e.Insert(CreateEntry("second_entry_payload"));
  (void)e.Insert(CreateEntry("third_entry_payload"));
  ASSERT_TRUE(e.IsVector());

  // Snapshot inner-entry buffer pointers so we can assert each one moved.
  std::vector<char*> old_inner_ptrs;
  for (uint32_t i = 0; i < e.AsVector().Size(); ++i)
    if (OAHEntry(e.AsVector()[i]))
      old_inner_ptrs.push_back(OAHEntry(e.AsVector()[i]).Raw());
  char* old_vec_buf = e.Raw();

  PageUsage page_usage{CollectPageStats::NO, 0.9};
  page_usage.SetForceReallocate(true);

  bool realloced = false;
  e.ReallocIfNeeded(&page_usage, &realloced);
  EXPECT_TRUE(realloced);
  ASSERT_TRUE(e.IsVector());

  // The vector container buffer was moved.
  EXPECT_NE(e.Raw(), old_vec_buf);

  // Each inner entry's buffer was also moved (recursion into elements happened) and
  // their content is intact.
  std::set<std::string> seen;
  std::vector<char*> new_inner_ptrs;
  auto vec = e.AsVector();
  for (uint32_t i = 0; i < vec.Size(); ++i) {
    OAHEntry cell(vec[i]);
    if (cell) {
      seen.insert(std::string(KeyOf(cell)));
      new_inner_ptrs.push_back(cell.Raw());
    }
  }
  EXPECT_EQ(seen.count("first_entry_payload"), 1u);
  EXPECT_EQ(seen.count("second_entry_payload"), 1u);
  EXPECT_EQ(seen.count("third_entry_payload"), 1u);

  // No new inner pointer should match any old inner pointer (every inner buffer moved).
  ASSERT_EQ(new_inner_ptrs.size(), old_inner_ptrs.size());
  for (char* old_p : old_inner_ptrs) {
    for (char* new_p : new_inner_ptrs) {
      EXPECT_NE(old_p, new_p) << "inner entry buffer not reallocated";
    }
  }

  e.Clear();  // free the collision array + remaining entries
}

TEST_F(OAHSetTest, ReallocIfNeededVectorBucketViaIterator) {
  // Force collisions by overflowing the displacement window: add many entries until
  // at least one bucket becomes a vector, then force-realloc and verify consistency.
  ss_->Reserve(4);  // tiny start
  constexpr size_t num = 100;
  for (size_t i = 0; i < num; ++i)
    ss_->Add(absl::StrCat("vec_member_", i));

  PageUsage page_usage{CollectPageStats::NO, 0.9};
  page_usage.SetForceReallocate(true);

  for (auto it = ss_->begin(); it != ss_->end(); ++it)
    it.ReallocIfNeeded(&page_usage);

  // All members survive the defrag, including any that were inside vector buckets.
  for (size_t i = 0; i < num; ++i)
    EXPECT_TRUE(ss_->Contains(absl::StrCat("vec_member_", i))) << i;
  EXPECT_EQ(ss_->UpperBoundSize(), num);
}

TEST_F(OAHSetTest, ReallocIfNeededNoUnderutilized) {
  // No force flag, no fragmented pages — reallocation should not occur.
  for (size_t i = 0; i < 10; ++i)
    ss_->Add(absl::StrCat("k", i));

  PageUsage page_usage{CollectPageStats::NO, 0.9};
  for (auto it = ss_->begin(); it != ss_->end(); ++it) {
    it.ReallocIfNeeded(&page_usage);
  }
  // It's possible (rare) the heap is underutilized for some entries. Don't assert exactly 0,
  // but verify the set is still consistent.
  for (size_t i = 0; i < 10; ++i)
    EXPECT_TRUE(ss_->Contains(absl::StrCat("k", i)));
}

TEST_F(OAHSetTest, ClearStepEmpty) {
  EXPECT_EQ(ss_->ClearStep(0, 100), 0u);  // nothing to clear, end = SlotCount() = 0
}

TEST_F(OAHSetTest, ClearStepIncremental) {
  // Populate enough to span multiple buckets, then clear in chunks.
  constexpr size_t num = 1000;
  for (size_t i = 0; i < num; ++i)
    ss_->Add(absl::StrCat("k", i), 100);
  EXPECT_GT(ss_->UpperBoundSize(), 0u);
  EXPECT_TRUE(ss_->ExpirationUsed());

  const uint32_t total = ss_->Capacity();
  uint32_t cursor = 0;
  size_t steps = 0;
  while (cursor < total) {
    cursor = ss_->ClearStep(cursor, 64);
    ++steps;
    ASSERT_LT(steps, total) << "ClearStep not making progress";
  }
  EXPECT_EQ(cursor, total);
  EXPECT_EQ(ss_->UpperBoundSize(), 0u);
  EXPECT_EQ(ss_->ObjMallocUsed(), 0u);
}

TEST_F(OAHSetTest, ClearStepFullBucketCount) {
  for (size_t i = 0; i < 100; ++i)
    ss_->Add(absl::StrCat("k", i));
  // One mega-step covering everything.
  uint32_t end = ss_->ClearStep(0, ss_->Capacity());
  EXPECT_EQ(end, ss_->Capacity());
  EXPECT_EQ(ss_->UpperBoundSize(), 0u);
  EXPECT_EQ(ss_->ObjMallocUsed(), 0u);
}

TEST_F(OAHSetTest, GetRandomMemberEmpty) {
  EXPECT_EQ(ss_->GetRandomMember(), ss_->end());
}

TEST_F(OAHSetTest, GetRandomMemberSingle) {
  EXPECT_TRUE(ss_->Add("only"sv));
  auto it = ss_->GetRandomMember();
  ASSERT_NE(it, ss_->end());
  EXPECT_EQ(KeyOf(*it), "only"sv);
}

TEST_F(OAHSetTest, GetRandomMemberSkipsExpired) {
  ss_->Reserve(64 * OAHSet::kOverloadFactor);
  EXPECT_TRUE(ss_->Add("alive"sv, 100));
  EXPECT_TRUE(ss_->Add("dead"sv, 1));

  ss_->set_time(50);  // dead has expired (expiry=1), alive (expiry=100) survives.

  for (size_t i = 0; i < 200; ++i) {
    auto it = ss_->GetRandomMember();
    ASSERT_NE(it, ss_->end());
    EXPECT_EQ(KeyOf(*it), "alive"sv);
  }

  ss_->set_time(100);
  EXPECT_EQ(ss_->GetRandomMember(), ss_->end());
  EXPECT_EQ(ss_->BucketCount(), 64u);
}

TEST_F(OAHSetTest, GetRandomMemberReachesAll) {
  // At kOverloadFactor load there are more members than home buckets, so many of them sit in
  // displaced slots; each of them must still be returned.
  constexpr size_t kNum = 32;
  for (size_t i = 0; i < kNum; ++i)
    EXPECT_TRUE(ss_->Add(absl::StrCat("m", i)));

  std::unordered_set<string> seen;
  for (size_t i = 0; i < 10000 && seen.size() < kNum; ++i) {
    auto it = ss_->GetRandomMember();
    ASSERT_NE(it, ss_->end());
    seen.insert(KeyOf(*it));
  }
  EXPECT_EQ(seen.size(), kNum);
}

TEST_F(OAHSetTest, AddManyKeepTtlFalseSetsExpirationUsed) {
  // Regression: adding TTL to an existing member via AddMany(keepttl=false) must mark
  // expiration_used_ true — otherwise RDB save will skip TTL serialization for the entry.
  EXPECT_TRUE(ss_->Add("k1"sv));  // no TTL
  EXPECT_FALSE(ss_->ExpirationUsed());

  string_view members[] = {"k1"sv};
  ss_->AddMany(absl::MakeSpan(members), 100, /*keepttl=*/false);

  EXPECT_TRUE(ss_->Find("k1"sv).HasExpiry());
  EXPECT_TRUE(ss_->ExpirationUsed()) << "TTL was added to existing member but flag wasn't set";
}

TEST_F(OAHSetTest, ClearStepResetsExpirationUsed) {
  // Regression: ClearStep that fully empties the set must also reset expiration_used_,
  // matching Clear() semantics.
  for (size_t i = 0; i < 50; ++i)
    ss_->Add(absl::StrCat("k", i), 100);
  EXPECT_TRUE(ss_->ExpirationUsed());

  uint32_t cursor = 0;
  while (cursor < ss_->Capacity())
    cursor = ss_->ClearStep(cursor, 16);

  EXPECT_EQ(ss_->UpperBoundSize(), 0u);
  EXPECT_FALSE(ss_->ExpirationUsed())
      << "ExpirationUsed must be false after ClearStep fully empties the set";
}

TEST_F(OAHSetTest, ReallocIfNeededObjMallocUsedConsistent) {
  // Sanity: after force-realloc, obj_alloc_used_ remains the sum of all entries'
  // current AllocSize. Guards against signed-delta arithmetic going wrong on the counter.
  for (size_t i = 0; i < 100; ++i)
    ss_->Add(absl::StrCat("member_", i), 100 + i);

  PageUsage page_usage{CollectPageStats::NO, 0.9};
  page_usage.SetForceReallocate(true);
  for (auto it = ss_->begin(); it != ss_->end(); ++it)
    it.ReallocIfNeeded(&page_usage);

  size_t expected = 0;
  for (auto it = ss_->begin(); it != ss_->end(); ++it)
    expected += (*it).AllocSize();
  EXPECT_EQ(ss_->ObjMallocUsed(), expected);
}

TEST_F(OAHSetTest, ClearResetsObjMallocUsed) {
  for (size_t i = 0; i < 100; ++i) {
    ss_->Add(random_string(generator_, 10));
  }

  EXPECT_GT(ss_->ObjMallocUsed(), 0u);
  EXPECT_GT(ss_->UpperBoundSize(), 0u);

  ss_->Clear();

  EXPECT_EQ(ss_->ObjMallocUsed(), 0u);
  EXPECT_EQ(ss_->UpperBoundSize(), 0u);
}

TEST_F(OAHSetTest, IterateEmpty) {
  for (const auto& s : *ss_) {
    // We're iterating to make sure there is no crash. However, if we got here, it's a bug
    CHECK(false) << "Found entry " << s << " in empty set";
  }
}

static size_t MemUsed(OAHSet& obj) {
  return obj.ObjMallocUsed() + obj.SetMallocUsed();
}

void BM_Clone(benchmark::State& state) {
  mt19937 generator(0);
  OAHSet ss1, ss2;
  unsigned elems = state.range(0);
  unsigned keySize = state.range(1);
  for (size_t i = 0; i < elems; ++i)
    ss1.Add(random_string(generator, keySize));
  ss2.Reserve(ss1.UpperBoundSize());
  while (state.KeepRunning()) {
    for (auto src : ss1) {
      ss2.Add(KeyOf(src));
    }
    state.PauseTiming();
    ss2.Clear();
    ss2.Reserve(ss1.UpperBoundSize());
    state.ResumeTiming();
  }
}
BENCHMARK(BM_Clone)->ArgNames({"elements", "KeySize"})->ArgsProduct({{32000}, {10, 100, 1000}});

void BM_Fill(benchmark::State& state) {
  unsigned elems = state.range(0);
  unsigned keySize = state.range(1);
  mt19937 generator(0);
  OAHSet ss1, ss2;
  for (size_t i = 0; i < elems; ++i)
    ss1.Add(random_string(generator, keySize));

  while (state.KeepRunning()) {
    ss1.Fill(&ss2);
    state.PauseTiming();
    ss2.Clear();
    state.ResumeTiming();
  }
}
BENCHMARK(BM_Fill)->ArgNames({"elements", "KeySize"})->ArgsProduct({{32000}, {10, 100, 1000}});

void BM_Clear(benchmark::State& state) {
  unsigned elems = state.range(0);
  unsigned key_size = state.range(1);
  mt19937 generator(0);
  OAHSet ss;
  while (state.KeepRunning()) {
    state.PauseTiming();
    for (size_t i = 0; i < elems; ++i)
      ss.Add(random_string(generator, key_size));
    state.ResumeTiming();
    ss.Clear();
  }
}
BENCHMARK(BM_Clear)->ArgNames({"elements", "KeySize"})->ArgsProduct({{32000}, {10, 100, 1000}});

void BM_Add(benchmark::State& state) {
  vector<string> strs;
  mt19937 generator(0);
  OAHSet ss;
  unsigned elems = state.range(0);
  unsigned keySize = state.range(1);
  for (size_t i = 0; i < elems; ++i) {
    string str = random_string(generator, keySize);
    strs.push_back(str);
  }
  ss.Reserve(elems);
  size_t mem_used = 0;
  while (state.KeepRunning()) {
    for (auto& str : strs)
      ss.Add(str);
    state.PauseTiming();
    mem_used += MemUsed(ss);
    ss.Clear();
    ss.Reserve(elems);
    state.ResumeTiming();
  }
  state.counters["Memory_Used"] = mem_used / state.iterations();
}
BENCHMARK(BM_Add)
    ->ArgNames({"elements", "KeySize"})
    ->ArgsProduct({{1000, 10000, 100000}, {10, 100, 1000}});

void BM_AddMany(benchmark::State& state) {
  vector<string> strs;
  mt19937 generator(0);
  OAHSet ss;
  unsigned elems = state.range(0);
  unsigned keySize = state.range(1);
  for (size_t i = 0; i < elems; ++i) {
    string str = random_string(generator, keySize);
    strs.push_back(str);
  }
  ss.Reserve(elems);
  vector<string_view> svs;
  for (const auto& str : strs) {
    svs.push_back(str);
  }
  size_t mem_used = 0;
  while (state.KeepRunning()) {
    ss.AddMany(absl::MakeSpan(svs), UINT32_MAX, false);
    state.PauseTiming();
    CHECK_EQ(ss.UpperBoundSize(), elems);
    mem_used += MemUsed(ss);
    ss.Clear();
    ss.Reserve(elems);
    state.ResumeTiming();
  }
  state.counters["Memory_Used"] = mem_used / state.iterations();
}
BENCHMARK(BM_AddMany)
    ->ArgNames({"elements", "KeySize"})
    ->ArgsProduct({{1000, 10000, 100000}, {10, 100, 1000}});

void BM_Erase(benchmark::State& state) {
  std::vector<std::string> strs;
  mt19937 generator(0);
  OAHSet ss;
  auto elems = state.range(0);
  auto keySize = state.range(1);
  for (long int i = 0; i < elems; ++i) {
    std::string str = random_string(generator, keySize);
    strs.push_back(str);
    ss.Add(str);
  }
  state.counters["Memory_Before_Erase"] = MemUsed(ss);
  size_t mem_used = 0;
  while (state.KeepRunning()) {
    for (auto& str : strs) {
      ss.Erase(str);
    }
    state.PauseTiming();
    mem_used += MemUsed(ss);
    for (auto& str : strs) {
      ss.Add(str);
    }
    state.ResumeTiming();
  }
  state.counters["Memory_After_Erase"] = mem_used / state.iterations();
}
BENCHMARK(BM_Erase)
    ->ArgNames({"elements", "KeySize"})
    ->ArgsProduct({{1000, 10000, 100000}, {10, 100, 1000}});

void BM_Get(benchmark::State& state) {
  std::vector<std::string> strs;
  mt19937 generator(0);
  OAHSet ss;
  auto elems = state.range(0);
  auto keySize = state.range(1);
  for (long int i = 0; i < elems; ++i) {
    std::string str = random_string(generator, keySize);
    strs.push_back(str);
    ss.Add(str);
  }
  while (state.KeepRunning()) {
    for (auto& str : strs) {
      ss.Find(str);
    }
  }
}
BENCHMARK(BM_Get)
    ->ArgNames({"elements", "KeySize"})
    ->ArgsProduct({{1000, 10000, 100000}, {10, 100, 1000}});

void BM_Grow(benchmark::State& state) {
  vector<string> strs;
  mt19937 generator(0);
  OAHSet src;
  unsigned elems = 1 << 18;
  for (size_t i = 0; i < elems; ++i) {
    src.Add(random_string(generator, 16), UINT32_MAX);
    strs.push_back(random_string(generator, 16));
  }

  while (state.KeepRunning()) {
    state.PauseTiming();
    OAHSet tmp;
    src.Fill(&tmp);
    // Fill reserves via UpperBoundSize().
    CHECK_EQ(tmp.BucketCount(), elems / OAHSet::kOverloadFactor);
    state.ResumeTiming();
    for (const auto& str : strs) {
      tmp.Add(str);
      if (tmp.BucketCount() >= elems) {
        break;  // we grew
      }
    }

    CHECK_EQ(tmp.BucketCount(), elems);
  }
}
BENCHMARK(BM_Grow);

void BM_GetRandomMember(benchmark::State& state) {
  mt19937 generator(0);
  OAHSet ss;
  unsigned elems = state.range(0);
  unsigned keySize = state.range(1);
  for (size_t i = 0; i < elems; ++i)
    ss.Add(random_string(generator, keySize));

  while (state.KeepRunning()) {
    benchmark::DoNotOptimize(ss.GetRandomMember());
  }
}
BENCHMARK(BM_GetRandomMember)
    ->ArgNames({"elements", "KeySize"})
    ->ArgsProduct({{1000, 10000, 100000}, {10, 100, 1000}});

void BM_Scan(benchmark::State& state) {
  mt19937 generator(0);
  OAHSet ss;
  unsigned elems = state.range(0);
  unsigned keySize = state.range(1);
  for (size_t i = 0; i < elems; ++i)
    ss.Add(random_string(generator, keySize));

  while (state.KeepRunning()) {
    uint32_t cursor = 0;
    size_t seen = 0;
    do {
      cursor = ss.Scan(cursor, [&](const auto& key) {
        // Reading the key size dereferences the key blob, simulating real usage where the
        // scanned key is actually consumed (a bare no-op callback would hide that memory cost).
        benchmark::DoNotOptimize(key.size());
        ++seen;
      });
    } while (cursor != 0);
    benchmark::DoNotOptimize(seen);
  }
}
BENCHMARK(BM_Scan)
    ->ArgNames({"elements", "KeySize"})
    ->ArgsProduct({{1000, 10000, 100000}, {10, 100, 1000}});

void BM_Shrink(benchmark::State& state) {
  mt19937 generator(0);
  unsigned elems = state.range(0);
  unsigned keySize = state.range(1);
  OAHSet src;
  for (size_t i = 0; i < elems; ++i)
    src.Add(random_string(generator, keySize));

  size_t kShrinkTo = absl::bit_ceil(size_t(elems));
  size_t kGrowTo = kShrinkTo * 4;
  OAHSet ss;
  while (state.KeepRunning()) {
    state.PauseTiming();
    ss.Clear();
    src.Fill(&ss);
    ss.Reserve(kGrowTo);
    CHECK_EQ(ss.BucketCount(), kGrowTo / OAHSet::kOverloadFactor);
    state.ResumeTiming();
    ss.Shrink(kShrinkTo);
  }
}
BENCHMARK(BM_Shrink)
    ->ArgNames({"elements", "KeySize"})
    ->ArgsProduct({{1000, 10000, 100000}, {10, 100, 1000}});

// unsigned total_wasted_memory = 0;

// TEST_F(OAHSetTest, ReallocIfNeeded) {
//   auto build_str = [](size_t i) { return to_string(i) + string(131, 'a'); };

//   auto count_waste = [](const mi_heap_t* heap, const mi_heap_area_t* area, void* block,
//                         size_t block_size, void* arg) {
//     size_t used = block_size * area->used;
//     total_wasted_memory += area->committed - used;
//     return true;
//   };

//   for (size_t i = 0; i < 10'000; i++)
//     ss_->Add(build_str(i));

//   for (size_t i = 0; i < 10'000; i++) {
//     if (i % 10 == 0)
//       continue;
//     ss_->Erase(build_str(i));
//   }

//   mi_heap_collect(mi_heap_get_backing(), true);
//   mi_heap_visit_blocks(mi_heap_get_backing(), false, count_waste, nullptr);
//   size_t wasted_before = total_wasted_memory;

//   size_t underutilized = 0;
//   for (auto it = ss_->begin(); it != ss_->end(); ++it) {
//     underutilized += zmalloc_page_is_underutilized(*it, 0.9);
//     it.ReallocIfNeeded(0.9);
//   }
//   // Check there are underutilized pages
//   CHECK_GT(underutilized, 0u);

//   total_wasted_memory = 0;
//   mi_heap_collect(mi_heap_get_backing(), true);
//   mi_heap_visit_blocks(mi_heap_get_backing(), false, count_waste, nullptr);
//   size_t wasted_after = total_wasted_memory;

//   // Check we waste significanlty less now
//   EXPECT_GT(wasted_before, wasted_after * 2);

//   EXPECT_EQ(ss_->UpperBoundSize(), 1000);
//   for (size_t i = 0; i < 1000; i++)
//     EXPECT_EQ(*ss_->Find(build_str(i * 10)), build_str(i * 10));
// }

class ShrinkTest : public OAHSetTest, public ::testing::WithParamInterface<size_t> {};

TEST_P(ShrinkTest, BasicShrink) {
  constexpr size_t num_strs = 1000000;
  size_t shrink_to = GetParam();

  vector<string> strs;
  for (size_t i = 0; i < num_strs; ++i) {
    strs.push_back(random_string(generator_, 10));
    EXPECT_TRUE(ss_->Add(strs.back()));
  }

  // Grow to a larger size.
  constexpr size_t kGrownBuckets = 1u << 22;
  ss_->Reserve(kGrownBuckets * OAHSet::kOverloadFactor);
  size_t original_bucket_count = ss_->BucketCount();
  EXPECT_EQ(original_bucket_count, kGrownBuckets);

  // Shrink to the parameterized size
  ss_->Shrink(shrink_to);

  EXPECT_EQ(ss_->BucketCount(), shrink_to);
  EXPECT_EQ(ss_->UpperBoundSize(), num_strs);

  // Verify all elements are still accessible
  for (const auto& str : strs) {
    EXPECT_TRUE(ss_->Contains(str)) << "Missing: " << str;
  }
}

INSTANTIATE_TEST_SUITE_P(ShrinkSizes, ShrinkTest,
                         ::testing::Values(1u << 21,   // 2M buckets (sparse)
                                           1u << 20,   // 1M buckets (~1 per bucket)
                                           1u << 19),  // 512K buckets (~2 per bucket)
                         [](const auto& info) { return absl::StrCat("buckets_", info.param); });

TEST_F(OAHSetTest, ShrinkWithTTL) {
  constexpr size_t num_strs = 1000000;

  // Track elements by their TTL category
  vector<string> expired_strs;    // TTL 1-50, will expire
  vector<string> surviving_strs;  // TTL 51-100, will survive
  vector<string> no_ttl_strs;     // No TTL, will survive

  for (size_t i = 0; i < num_strs; ++i) {
    string str = random_string(generator_, 10);
    if (i % 3 == 0) {
      // No TTL
      EXPECT_TRUE(ss_->Add(str));
      no_ttl_strs.push_back(str);
    } else if (i % 3 == 1) {
      // TTL 1-50 (will expire when time=50)
      uint32_t ttl = (i % 50) + 1;
      EXPECT_TRUE(ss_->Add(str, ttl));
      expired_strs.push_back(str);
    } else {
      // TTL 51-100 (will survive when time=50)
      uint32_t ttl = (i % 50) + 51;
      EXPECT_TRUE(ss_->Add(str, ttl));
      surviving_strs.push_back(str);
    }
  }

  // Grow to larger size
  ss_->Reserve((1u << 22) * OAHSet::kOverloadFactor);

  // Set time to 50 - this will expire elements with TTL <= 50
  ss_->set_time(50);

  // Shrinking preserves expired entries without inspecting their payloads.
  ss_->Shrink(1 << 21);
  EXPECT_EQ(ss_->BucketCount(), 1u << 21);
  EXPECT_EQ(ss_->UpperBoundSize(), num_strs);

  // Expiry collection preserves bucket capacity.
  EXPECT_EQ(ss_->SizeSlow(), num_strs - expired_strs.size());
  EXPECT_EQ(ss_->BucketCount(), 1u << 21);

  // Once below half the bucket count, the next erase shrinks to the smallest power of two that
  // holds the remaining entries; every survivor must stay reachable with its TTL afterwards.
  EXPECT_TRUE(ss_->Erase(no_ttl_strs.back()));
  no_ttl_strs.pop_back();
  EXPECT_EQ(ss_->BucketCount(), 1u << 20);

  // Verify expired elements are gone
  for (const auto& str : expired_strs) {
    EXPECT_EQ(ss_->Find(str), ss_->end()) << "Should be expired: " << str;
  }

  // Verify surviving TTL elements are still accessible with correct TTL
  for (const auto& str : surviving_strs) {
    auto it = ss_->Find(str);
    ASSERT_NE(it, ss_->end()) << "Missing surviving TTL element: " << str;
    EXPECT_TRUE(it.HasExpiry());
    EXPECT_GT(it.ExpiryTime(), 50u);
  }

  // Verify no-TTL elements are still accessible
  for (const auto& str : no_ttl_strs) {
    auto it = ss_->Find(str);
    ASSERT_NE(it, ss_->end()) << "Missing no-TTL element: " << str;
    EXPECT_FALSE(it.HasExpiry());
  }
}

TEST_F(OAHSetTest, ScanWithShrinkBetweenCalls) {
  // Test that cursor-based scanning works correctly when Grow and Shrink happen between Scan calls
  // This verifies SCAN guarantees: elements present at start and end of scan must be seen
  constexpr size_t num_strs = 1000000;
  vector<string> strs;
  unordered_set<string> must_see;

  // Add elements and track them
  for (size_t i = 0; i < num_strs; ++i) {
    strs.push_back(random_string(generator_, 10));
    EXPECT_TRUE(ss_->Add(strs.back()));
    must_see.insert(strs.back());
  }

  // Note initial bucket count (will be ~1M after adding 1M elements)
  size_t initial_bucket_count = ss_->BucketCount();

  unordered_set<string> seen;
  auto scan_callback = [&](const string_view str) { seen.emplace(str); };

  // Start scanning BEFORE Grow
  uint32_t cursor = ss_->Scan(0, scan_callback);
  EXPECT_NE(cursor, 0u) << "Should not finish in one iteration";

  // Grow to large size in the middle of scanning
  constexpr size_t kGrownBuckets = 1u << 22;
  ss_->Reserve(kGrownBuckets * OAHSet::kOverloadFactor);
  EXPECT_EQ(ss_->BucketCount(), kGrownBuckets);
  EXPECT_GT(ss_->BucketCount(), initial_bucket_count);

  // Continue scanning a bit after Grow
  cursor = ss_->Scan(cursor, scan_callback);

  // Now Shrink in the middle of scanning - this is the key test
  // Elements that existed at scan start must still be visible
  ss_->Shrink(1 << 21);
  EXPECT_EQ(ss_->BucketCount(), 1u << 21);

  // Continue scanning with the same cursor
  constexpr int max_iterations = 1 << 22;
  int iterations = 0;
  while (cursor != 0 && iterations < max_iterations) {
    cursor = ss_->Scan(cursor, scan_callback);
    iterations++;
  }
  EXPECT_LT(iterations, max_iterations) << "Hit iteration limit";
  EXPECT_EQ(cursor, 0u) << "Scan should complete";

  // Verify all original elements were seen
  for (const auto& str : must_see) {
    ASSERT_TRUE(seen.count(str)) << "Missing element after shrink: " << str;
  }
  EXPECT_EQ(seen.size(), must_see.size()) << "Should see exactly all original elements";
}

}  // namespace dfly
