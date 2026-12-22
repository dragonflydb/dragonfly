// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <absl/types/span.h>

#include <algorithm>
#include <bit>
#include <cassert>
#include <functional>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "common/rapidhash.h"
#include "core/inplace_list.h"
#include "core/ptr_vector.h"

namespace dfly {

// A set of short strings (up to kMaxKeyLen bytes) with an OAHSet-like interface. Every bucket is
// a InplaceList that stores its keys inline in one heap block, so a key costs its
// (ascii-packed) bytes plus the shared allocation and 24-byte header overhead, without a per-key
// allocation.
//
// The top cap_log bits of a key's hash select its bucket and the next 8 bits are stored as the
// slot hash byte, filtering lookups before the key bytes are compared. Halving the table merges
// buckets 2b and 2b+1 into b, and the bucket's lowest bit becomes the hash byte's top bit, so a
// shrink (by up to 8 bits at once) rehashes without reading or hashing any key. Growing needs one
// more hash bit, so it unpacks and rehashes every key; the new buckets of a key are 2b or 2b+1,
// so either way the rehash walks both arrays sequentially.
//
// A key may have an expiry time, stored as time_now() + ttl_sec next to its bytes. Expired keys
// are invisible and are reaped lazily: when a lookup or Erase finds them, when Add reuses their
// slot and when Grow rehashes the table. Until then they count in UpperBoundSize. A time_now() of
// 0 disables expiry.
class ShortsTable {
 public:
  static constexpr uint32_t kMaxKeyLen = InplaceList::kMaxLen;

  // The table grows when the average bucket would hold more than kMaxLoad keys and shrinks when it
  // holds fewer than one.
  static constexpr uint32_t kMaxLoad = 8;
  using ItemCb = std::function<void(std::string_view)>;

  ShortsTable() = default;
  ShortsTable(const ShortsTable&) = delete;
  ShortsTable& operator=(const ShortsTable&) = delete;

  ~ShortsTable() {
    Clear();
  }

  // Adds `key` (at most kMaxKeyLen bytes), expiring in `ttl_sec` seconds unless it is UINT32_MAX.
  // Returns false if it is already in the set; an existing key keeps its expiry time unless
  // `keepttl` is false and `ttl_sec` is set.
  bool Add(std::string_view key, uint32_t ttl_sec = UINT32_MAX, bool keepttl = true) {
    assert(key.size() <= kMaxKeyLen);
    if (key.size() > kMaxKeyLen)
      return false;
    Reserve(size_ + 1);

    const ASCIIStr str(key);
    const uint64_t hash = Hash(key);
    const InplaceList::Elem e = InplaceList::KeyElem(str, HashByte(hash), ExpiryFor(ttl_sec));
    InplaceList& bucket = Bucket(BucketId(hash));

    // Adding copies the block into a larger one, so fetch all of it while the hash bytes are
    // checked.
    bucket.PrefetchData();
    ssize_t delta = 0;
    const InplaceList::Slot slot = bucket.AddUnique(e, &delta);
    obj_malloc_used_ += delta;
    if (!slot.found()) {
      expiration_used_ |= e.HasExpiry();
      ++size_;
      return true;
    }

    if (IsExpired(slot)) {
      obj_malloc_used_ += bucket.Replace(slot, e);
      return true;
    }
    if (!keepttl && ttl_sec != UINT32_MAX)
      SetExpiry(&bucket, slot, e);
    return false;
  }

  // Adds `keys` like Add; returns the number of added keys.
  unsigned AddMany(absl::Span<const std::string_view> keys, uint32_t ttl_sec = UINT32_MAX,
                   bool keepttl = true) {
    Reserve(keys.size());
    unsigned res = 0;
    for (std::string_view key : keys)
      res += Add(key, ttl_sec, keepttl);
    return res;
  }

  bool Contains(std::string_view key) const {
    if (size_ == 0 || key.size() > kMaxKeyLen)
      return false;
    const ASCIIStr str(key);
    const uint64_t hash = Hash(key);
    const InplaceList::Slot slot =
        Bucket(BucketId(hash)).Find(InplaceList::KeyElem(str, HashByte(hash)));
    return slot.found() && !(expiration_used_ && IsExpired(slot));
  }

  // Removes `key`. Returns false if it is not in the set or has expired (it is reaped then).
  bool Erase(std::string_view key) {
    if (size_ == 0 || key.size() > kMaxKeyLen)
      return false;
    const ASCIIStr str(key);
    const uint64_t hash = Hash(key);
    InplaceList& bucket = Bucket(BucketId(hash));
    const InplaceList::Slot slot = bucket.Find(InplaceList::KeyElem(str, HashByte(hash)));
    if (!slot.found())
      return false;

    const bool expired = expiration_used_ && IsExpired(slot);
    obj_malloc_used_ += bucket.Erase(slot);
    --size_;
    if (cap_log_ > kMinCapLog && size_ < BucketCount())
      ShrinkBits(1);
    return !expired;
  }

  // The absolute expiry time of `key`, UINT32_MAX if it has none, or nullopt if it is not in the
  // set or has expired.
  std::optional<uint32_t> ExpiryTime(std::string_view key) const {
    if (size_ == 0 || key.size() > kMaxKeyLen)
      return std::nullopt;
    const ASCIIStr str(key);
    const uint64_t hash = Hash(key);
    const InplaceList::Slot slot =
        Bucket(BucketId(hash)).Find(InplaceList::KeyElem(str, HashByte(hash)));
    if (!slot.found() || IsExpired(slot))
      return std::nullopt;
    return slot.Expiry();
  }

  // Makes `key` expire in `ttl_sec` seconds, or never if it is UINT32_MAX. Returns false if `key`
  // is not in the set or has expired.
  bool SetExpiryTime(std::string_view key, uint32_t ttl_sec) {
    if (size_ == 0 || key.size() > kMaxKeyLen)
      return false;
    const ASCIIStr str(key);
    const uint64_t hash = Hash(key);
    InplaceList& bucket = Bucket(BucketId(hash));
    const InplaceList::Elem e = InplaceList::KeyElem(str, HashByte(hash), ExpiryFor(ttl_sec));
    const InplaceList::Slot slot = bucket.Find(e);
    if (!slot.found() || IsExpired(slot))
      return false;
    SetExpiry(&bucket, slot, e);
    return true;
  }

  // Sets the current time, in the unit of ttl_sec; 0 disables expiry.
  void set_time(uint32_t val) {
    time_now_ = val;
  }

  uint32_t time_now() const {
    return time_now_;
  }

  // True once a key was added with an expiry time.
  bool ExpirationUsed() const {
    return expiration_used_;
  }

  // Reports every key of the next non-empty bucket at or after `cursor` and returns the cursor of
  // the following bucket, or 0 when the scan is over. Keys present for the whole scan are reported
  // at least once, even if the set is resized between calls.
  uint32_t Scan(uint32_t cursor, const ItemCb& cb) const {
    if (size_ == 0)
      return 0;

    // A bucket covers the cursors sharing its cap_log top bits, so growing splits a cursor range
    // and shrinking merges two: a resize between calls repeats keys but never skips them.
    const uint32_t shift = 32 - cap_log_;
    for (size_t b = cursor >> shift; b < BucketCount(); ++b) {
      if (Bucket(b).Empty())
        continue;
      Bucket(b).ForEach([&](const InplaceList::Elem& e) {
        if (IsExpired(e))
          return;
        const oah::key::Decoded key = InplaceList::Decode(e);
        cb(key.view());
      });
      return b + 1 < BucketCount() ? (b + 1) << shift : 0;
    }
    return 0;
  }

  // Reserves capacity to hold `sz` keys without growing.
  void Reserve(size_t sz) {
    if (const uint32_t cap_log = CapLogFor(sz); cap_log > cap_log_)
      Grow(cap_log);
  }

  // Shrinks the table to the capacity Reserve(max(sz, size)) would choose, if that is smaller.
  void Shrink(size_t sz) {
    const uint32_t cap_log = CapLogFor(std::max(sz, size_));
    while (cap_log < cap_log_)
      ShrinkBits(std::min(cap_log_ - cap_log, 8u));
  }

  void Clear() {
    for (size_t b = 0; b < BucketCount(); ++b)
      obj_malloc_used_ += Bucket(b).Destroy();
    Buckets::Destroy(buckets_);
    buckets_ = 0;
    cap_log_ = 0;
    size_ = 0;
    expiration_used_ = false;
  }

  size_t UpperBoundSize() const {
    return size_;
  }

  bool Empty() const {
    return size_ == 0;
  }

  size_t BucketCount() const {
    return Buckets::SizeOf(buckets_);
  }

  // Bytes of the key blocks.
  size_t ObjMallocUsed() const {
    return obj_malloc_used_;
  }

  // Bytes of the bucket array.
  size_t SetMallocUsed() const {
    const InplaceList* raw = Buckets::RawOf(buckets_);
    return raw ? zmalloc_usable_size(raw) : 0;
  }

 private:
  static constexpr uint32_t kMinCapLog = 1;
  static constexpr uint64_t kHashSeed = 24061983;
  static constexpr size_t kPrefetchAhead = 16;

  using Buckets = PtrVector<InplaceList>;
  using TaggedPtr = uint64_t;

  // Hashes the original key, not its packed form: the packer writes overlapping partial stores
  // that the hash's wider loads can't be forwarded from, so hashing the packed key stalls until
  // the stores retire. Hashing the original also runs in parallel with the packing.
  static uint64_t Hash(std::string_view key) {
    return rapidhashMicro_withSeed(key.data(), key.size(), kHashSeed);
  }

  InplaceList& Bucket(size_t id) const {
    return Buckets::RawOf(buckets_)[id];
  }

  uint32_t BucketId(uint64_t hash) const {
    return hash >> (64 - cap_log_);
  }

  uint8_t HashByte(uint64_t hash) const {
    return static_cast<uint8_t>(hash >> (56 - cap_log_));
  }

  // The absolute expiry time of a key added with `ttl_sec`, never InplaceList::kNoExpiry by
  // mistake.
  uint32_t ExpiryFor(uint32_t ttl_sec) const {
    if (ttl_sec == UINT32_MAX)
      return InplaceList::kNoExpiry;
    return static_cast<uint32_t>(
        std::min<uint64_t>(uint64_t{time_now_} + ttl_sec, InplaceList::kNoExpiry - 1));
  }

  bool IsExpired(const InplaceList::Elem& e) const {
    return time_now_ != 0 && e.HasExpiry() && e.expiry <= time_now_;
  }

  bool IsExpired(InplaceList::Slot slot) const {
    return time_now_ != 0 && slot.HasExpiry() && slot.Expiry() <= time_now_;
  }

  // Gives the key of `slot` in `bucket` the expiry time of `e`, its query element.
  void SetExpiry(InplaceList* bucket, InplaceList::Slot slot, const InplaceList::Elem& e) {
    const bool had_expiry = slot.HasExpiry();
    if (had_expiry && e.HasExpiry())
      bucket->UpdateExpiry(slot, e.expiry);
    else if (had_expiry != e.HasExpiry())
      obj_malloc_used_ += bucket->Replace(slot, e);
    expiration_used_ |= e.HasExpiry();
  }

  // The smallest cap_log holding `sz` keys without growing.
  static uint32_t CapLogFor(size_t sz) {
    const size_t buckets = std::max<size_t>(1, (sz + kMaxLoad - 1) / kMaxLoad);
    return std::max<uint32_t>(kMinCapLog, std::bit_width(buckets - 1));
  }

  void Grow(uint32_t cap_log) {
    assert(cap_log > cap_log_ && cap_log <= 32);
    TaggedPtr old_ptr = std::exchange(buckets_, Buckets::Create(size_t{1} << cap_log));
    Buckets old(old_ptr);
    cap_log_ = cap_log;

    // Every key of an old bucket moves to one of its new buckets, so each old bucket is rebuilt
    // into new buckets on its own, grouping its keys by target.
    std::vector<uint32_t> ids;
    std::vector<InplaceList::Elem> elems;
    for (size_t b = 0; b < old.Size(); ++b) {
      if (b + kPrefetchAhead < old.Size())
        old[b + kPrefetchAhead].PrefetchData();
      ids.clear();
      elems.clear();
      old[b].ForEach([&](InplaceList::Elem e) {
        // Expired keys are dropped instead of rehashed.
        if (IsExpired(e)) {
          --size_;
          return;
        }
        const oah::key::Decoded key = InplaceList::Decode(e);
        const uint64_t hash = Hash(key.view());
        ids.push_back(BucketId(hash));
        e.hash = HashByte(hash);
        elems.push_back(e);
      });

      // Insertion sort, as a bucket holds a few keys.
      for (size_t i = 1; i < ids.size(); ++i) {
        for (size_t j = i; j > 0 && ids[j - 1] > ids[j]; --j) {
          std::swap(ids[j - 1], ids[j]);
          std::swap(elems[j - 1], elems[j]);
        }
      }
      for (size_t i = 0, end; i < ids.size(); i = end) {
        for (end = i + 1; end < ids.size() && ids[end] == ids[i];)
          ++end;
        obj_malloc_used_ += Bucket(ids[i]).Build(absl::MakeConstSpan(elems).subspan(i, end - i));
      }
      obj_malloc_used_ += old[b].Destroy();
    }
    Buckets::Destroy(old_ptr);
  }

  // Merges each 2^bits consecutive buckets into one; bits <= 8.
  void ShrinkBits(uint32_t bits) {
    assert(bits > 0 && bits <= 8 && cap_log_ - bits >= kMinCapLog);
    TaggedPtr old_ptr = std::exchange(buckets_, Buckets::Create(BucketCount() >> bits));
    Buckets old(old_ptr);
    cap_log_ -= bits;

    const size_t group = size_t{1} << bits;
    for (size_t b = 0; b < old.Size(); b += group) {
      for (size_t p = b + kPrefetchAhead; p < std::min(b + group + kPrefetchAhead, old.Size()); ++p)
        old[p].PrefetchData();
      obj_malloc_used_ += Bucket(b >> bits).Merge(absl::MakeSpan(old.Raw() + b, group), bits);
    }
    Buckets::Destroy(old_ptr);
  }

  TaggedPtr buckets_ = 0;  // a Buckets array
  uint32_t cap_log_ = 0;
  size_t size_ = 0;
  size_t obj_malloc_used_ = 0;
  uint32_t time_now_ = 0;
  bool expiration_used_ = false;
};

}  // namespace dfly
