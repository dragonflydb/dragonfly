// Copyright 2026, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <absl/container/inlined_vector.h>
#include <absl/types/span.h>
#include <sys/types.h>

#include <algorithm>
#include <bit>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <new>
#include <utility>

#include "core/oah_base.h"
#include "core/ptr_vector.h"

extern "C" {
#include "redis/zmalloc.h"
}

namespace dfly {

// inplace_list.h - a ShortsTable bucket: up to kSlots short keys per chain link.
//
// InplaceList is a 24-byte header describing the keys stored in a separate heap block:
//   [0, 8)   a PtrVector<char> word: the data block pointer (null for an empty bucket) and its
//            usable size; tag bit 1 (kNextBit) marks a chained bucket.
//   [8, 16)  one meta byte per slot: kEmpty (0) or a key. Bit 7 (kRawBit) marks a raw key and is
//            clear for an ascii-packed one; bit 6 (kExpiryBit) marks a key with an expiry time;
//            bits 0-5 hold the key length. Only keys of at least ASCIIStr::kMinLen bytes are
//            packed, so 0 is never the meta of a key.
//   [16, 24) one hash byte per slot, chosen by the owning table.
// The block holds the slot data in slot order without gaps, so the candidates of a lookup are
// known from the header alone while the block is being fetched. A slot's data is its key bytes,
// followed by its 4-byte expiry time when kExpiryBit is set. When every slot of the chain is
// used, a new link is allocated on the heap and the last link's block gets an 8-byte pointer to it
// in front of its slot data. Every link holds a key.
class InplaceList {
  static constexpr uint32_t kSlots = 8;
  static constexpr uint8_t kEmpty = 0;
  static constexpr uint8_t kRawBit = 0x80;
  static constexpr uint8_t kExpiryBit = 0x40;
  static constexpr uint8_t kLenMask = 0x3F;
  static constexpr uint32_t kExpirySize = sizeof(uint32_t);
  using Block = PtrVector<char>;
  static constexpr uint64_t kNextBit = oah::kExpiryBit;  // a low tag bit Block ignores
  static constexpr uint32_t kNextSize = sizeof(InplaceList*);
  static constexpr uint64_t k01 = 0x0101010101010101ULL;
  static constexpr uint32_t kSlotsMask = (1u << kSlots) - 1;

 public:
  static constexpr uint32_t kMaxLen = kLenMask;
  static constexpr uint32_t kNoExpiry = UINT32_MAX;

  // A slot's contents: meta byte, hash byte, KeySize(meta) key bytes at `data` and, when the meta
  // has kExpiryBit, the expiry time.
  struct Elem {
    uint8_t meta;
    uint8_t hash;
    const char* data;
    uint32_t expiry = kNoExpiry;

    bool HasExpiry() const {
      return meta & kExpiryBit;
    }
  };

  // The element of key `str` (at most kMaxLen bytes) with hash byte `hash` and expiry time
  // `expiry` (kNoExpiry for none); it points into `str`.
  static Elem KeyElem(const ASCIIStr& str, uint8_t hash, uint32_t expiry = kNoExpiry) {
    const uint8_t expiry_bit = expiry == kNoExpiry ? 0 : kExpiryBit;
    const auto meta = static_cast<uint8_t>(str.len() | (str.encoded() ? 0 : kRawBit) | expiry_bit);
    return {meta, hash, str.content().data(), expiry};
  }

  // The logical key of a key element.
  static oah::key::Decoded Decode(const Elem& e) {
    const uint32_t len = e.meta & kLenMask;
    return oah::key::Decode({{!(e.meta & kRawBit), len, 0, KeySize(e.meta)}, e.data});
  }

  bool Empty() const {
    return Mem() == nullptr;
  }

  // Prefetches the first link's block.
  void PrefetchData() const {
    const uintptr_t mem = reinterpret_cast<uintptr_t>(Mem());
    const uintptr_t end = mem + Base() + Offset(kSlots);
    for (uintptr_t line = mem & ~uintptr_t{63}; line < end; line += 64)
      __builtin_prefetch(reinterpret_cast<const void*>(line), 0, 1);
  }

  // A located key: its chain link and its slot there. `link` is null when no key was found.
  struct Slot {
    InplaceList* link = nullptr;
    uint32_t idx = 0;

    bool found() const {
      return link != nullptr;
    }

    bool HasExpiry() const {
      return link->Meta(idx) & kExpiryBit;
    }

    // The expiry time of the key, kNoExpiry if it has none.
    uint32_t Expiry() const {
      return link->SlotExpiry(idx);
    }
  };

  // Finds the key of `e`; expiry times are ignored. The slot may be modified through this bucket
  // only, by the non-const methods taking it.
  [[gnu::always_inline]] Slot Find(const Elem& e) const {
    return Locate(e, [](const InplaceList*, uint64_t) {});
  }

  // Returns the slot of the key of `e`, or stores `e` in the first empty slot (creating the block
  // or a chain link when needed) and returns an empty slot. Adds the allocation delta to `delta`.
  Slot AddUnique(const Elem& e, ssize_t* delta) {
    // The first link with an empty slot and its empty slots, and the last link.
    InplaceList* free = nullptr;
    uint32_t free_mask = 0;
    InplaceList* last = this;
    const Slot slot = Locate(e, [&](InplaceList* kv, uint64_t metas) {
      if (!free_mask) {
        free = kv;
        free_mask = ZeroMask(metas) & kSlotsMask;
      }
      last = kv;
    });
    if (slot.found())
      return slot;

    if (free_mask) {
      *delta += free->Write(std::countr_zero(free_mask), e);
      return {};
    }
    InplaceList* link = NewLink(delta);
    *delta += link->Build({&e, 1});
    *delta += last->SetNext(link);
    return {};
  }

  // Replaces the key of `slot` with `e`, whose data must not point into this bucket. Returns the
  // allocation delta.
  ssize_t Replace(Slot slot, const Elem& e) {
    return slot.link->Write(slot.idx, e);
  }

  // Sets the expiry time of the key of `slot`, which already has one, in place.
  void UpdateExpiry(Slot slot, uint32_t expiry) {
    assert(slot.HasExpiry());
    InplaceList* kv = slot.link;
    char* data = kv->Mem() + kv->Base() + kv->Offset(slot.idx) + KeySize(kv->Meta(slot.idx));
    std::memcpy(data, &expiry, kExpirySize);
  }

  // Removes the key of `slot`, found through this bucket, freeing its chain link if no key is left
  // there. Returns the allocation delta.
  ssize_t Erase(Slot slot) {
    InplaceList* kv = slot.link;
    if (kv->LiveMask() & ~(1u << slot.idx)) {
      kv->RemoveSlot(slot.idx);
      return 0;
    }

    // The next link, if any, takes the place of the keyless link. Otherwise the parent loses its
    // next pointer.
    InplaceList* next = kv->Next();
    ssize_t delta = -static_cast<ssize_t>(kv->FreeMem());
    if (next) {
      *kv = *next;
      return delta + FreeLink(next);
    }
    if (kv != this) {
      InplaceList* parent = this;
      while (parent->Next() != kv)
        parent = parent->Next();
      parent->ClearNext();
      delta += FreeLink(kv);
    }
    return delta;
  }

  // Fills an empty bucket with `elems`, allocating each chain link's block once. Returns the
  // allocation delta.
  ssize_t Build(absl::Span<const Elem> elems) {
    assert(Empty());
    if (elems.empty())
      return 0;

    // The links are built back to front, so a link's next one exists when its block is written.
    ssize_t delta = 0;
    InplaceList* next = nullptr;
    for (size_t start = (elems.size() - 1) / kSlots * kSlots;; start -= kSlots) {
      InplaceList* link = start ? NewLink(&delta) : this;
      delta += link->BuildLink(elems.subspan(start, kSlots), next);
      if (start == 0)
        return delta;
      next = link;
    }
  }

  // Moves the keys of `group`, the 2^bits buckets a table merges, into this empty bucket, emptying
  // them. A key of group[i] with hash byte h gets hash byte i << (8 - bits) | h >> bits. Returns
  // the allocation delta.
  ssize_t Merge(absl::Span<InplaceList> group, uint32_t bits) {
    assert(Empty());
    const auto high = [&](size_t i) { return static_cast<uint8_t>(i << (8 - bits)); };
    size_t src = 0;
    uint32_t sources = 0, count = 0, size = 0;
    bool chained = false;
    for (size_t i = 0; i < group.size(); ++i) {
      if (group[i].Empty())
        continue;
      src = i;
      ++sources;
      count += std::popcount(group[i].LiveMask());
      size += group[i].Offset(kSlots);
      chained |= group[i].HasNext();
    }

    // A single bucket keeps its blocks: only its hash bytes change.
    if (sources <= 1) {
      *this = std::exchange(group[src], InplaceList{});
      const uint64_t low_bits = k01 * (0xFF >> bits), high_bytes = k01 * high(src);
      for (InplaceList* kv = this; kv; kv = kv->Next()) {
        const uint64_t hashes = ((kv->Hashes() >> bits) & low_bits) | high_bytes;
        std::memcpy(kv->mh_ + kSlots, &hashes, kSlots);
      }
      return 0;
    }

    // Keys fitting one link are copied block by block, as empty slots hold no data.
    if (count <= kSlots && !chained) {
      size_t usable = 0;
      char* mem = static_cast<char*>(zmalloc_usable(std::max(size, 1u), &usable));
      SetMem(mem, usable, false);
      ssize_t delta = static_cast<ssize_t>(usable);
      uint32_t slot = 0;
      for (size_t i = 0; i < group.size(); ++i) {
        InplaceList& kv = group[i];
        if (kv.Empty())
          continue;
        const uint32_t total = kv.Offset(kSlots);
        std::memcpy(mem, kv.Mem(), total);
        mem += total;
        for (uint32_t mask = kv.LiveMask(); mask; mask &= mask - 1) {
          const uint32_t idx = std::countr_zero(mask);
          SetSlot(slot++, kv.Meta(idx), high(i) | (kv.Hash(idx) >> bits));
        }
        delta -= static_cast<ssize_t>(kv.FreeMem());
      }
      return delta;
    }

    absl::InlinedVector<Elem, 4 * kSlots> elems;
    for (size_t i = 0; i < group.size(); ++i) {
      group[i].ForEach([&](Elem e) {
        e.hash = static_cast<uint8_t>(high(i) | (e.hash >> bits));
        elems.push_back(e);
      });
    }
    ssize_t delta = Build(elems);
    for (InplaceList& kv : group)
      delta += kv.Destroy();
    return delta;
  }

  // Frees every block and chain link and empties the bucket. Returns the allocation delta.
  ssize_t Destroy() {
    InplaceList* next = Next();
    ssize_t delta = -static_cast<ssize_t>(FreeMem());
    while (next) {
      InplaceList* link = std::exchange(next, next->Next());
      delta -= static_cast<ssize_t>(link->FreeMem());
      delta += FreeLink(link);
    }
    return delta;
  }

  // Bytes of the blocks and of the heap-allocated chain links.
  size_t AllocSize() const {
    size_t res = Cap();
    for (const InplaceList* kv = Next(); kv; kv = kv->Next())
      res += zmalloc_usable_size(const_cast<InplaceList*>(kv)) + kv->Cap();
    return res;
  }

  // Calls cb(elem) for every key.
  template <typename Cb> void ForEach(const Cb& cb) const {
    for (const InplaceList* kv = this; kv; kv = kv->Next()) {
      const char* data = kv->Data();
      if (kv->HasNext())
        __builtin_prefetch(kv->Next(), 0, 1);
      const uint64_t sizes = kv->DataSizes();
      for (uint32_t mask = kv->LiveMask(); mask; mask &= mask - 1) {
        const uint32_t idx = std::countr_zero(mask);
        cb(kv->SlotElem(idx, data + SumBefore(sizes, idx)));
      }
    }
  }

 private:
  static constexpr uint32_t KeySize(uint8_t meta) {
    const uint32_t len = meta & kLenMask;
    return (meta & kRawBit) ? len : len - len / 8;  // detail::binpacked_len
  }

  static constexpr uint32_t DataSize(uint8_t meta) {
    return KeySize(meta) + ((meta & kExpiryBit) ? kExpirySize : 0);
  }

  // Writes the data of `e` at `dest`; returns the end of it.
  static char* CopyData(const Elem& e, char* dest) {
    const uint32_t size = KeySize(e.meta);
    std::memcpy(dest, e.data, size);
    dest += size;
    if (e.HasExpiry()) {
      std::memcpy(dest, &e.expiry, kExpirySize);
      dest += kExpirySize;
    }
    return dest;
  }

  // Finds the key of `e`, calling on_link(link, metas) for every link searched without a match,
  // where metas are its meta bytes without the expiry bit.
  template <typename OnLink>
  [[gnu::always_inline]] Slot Locate(const Elem& e, const OnLink& on_link) const {
    const uint32_t size = KeySize(e.meta);
    const uint64_t key_meta = k01 * (e.meta & ~kExpiryBit), key_hash = k01 * e.hash;
    for (InplaceList* kv = const_cast<InplaceList*>(this); kv; kv = kv->Next()) {
      const char* data = kv->Data();
      __builtin_prefetch(data, 0, 1);

      // A slot matches when both its meta (but the expiry bit) and hash bytes do. kEmpty never
      // equals a key meta.
      const uint64_t metas = kv->Metas() & ~(k01 * kExpiryBit);
      const uint32_t match = ZeroMask(metas ^ key_meta) & ZeroMask(kv->Hashes() ^ key_hash);
      for (uint32_t mask = match; mask; mask &= mask - 1) {
        const uint32_t idx = std::countr_zero(mask);
        if (std::memcmp(data + kv->Offset(idx), e.data, size) == 0)
          return {kv, idx};
      }
      on_link(kv, metas);
    }
    return {};
  }

  // The element of slot `idx`, whose data is at `data`.
  Elem SlotElem(uint32_t idx, const char* data) const {
    Elem e{Meta(idx), Hash(idx), data};
    if (e.HasExpiry())
      std::memcpy(&e.expiry, data + KeySize(e.meta), kExpirySize);
    return e;
  }

  uint32_t SlotExpiry(uint32_t idx) const {
    const uint8_t meta = Meta(idx);
    uint32_t expiry = kNoExpiry;
    if (meta & kExpiryBit)
      std::memcpy(&expiry, Data() + Offset(idx) + KeySize(meta), kExpirySize);
    return expiry;
  }

  // Fills this empty link with `elems` (at most kSlots), chaining it to `next` if not null. Returns
  // the allocation delta.
  ssize_t BuildLink(absl::Span<const Elem> elems, InplaceList* next) {
    uint32_t size = next ? kNextSize : 0;
    for (const Elem& e : elems)
      size += DataSize(e.meta);

    size_t usable = 0;
    char* mem = static_cast<char*>(zmalloc_usable(std::max(size, 1u), &usable));
    SetMem(mem, usable, next != nullptr);
    if (next) {
      std::memcpy(mem, &next, kNextSize);
      mem += kNextSize;
    }
    uint32_t slot = 0;
    for (const Elem& e : elems) {
      mem = CopyData(e, mem);
      SetSlot(slot++, e.meta, e.hash);
    }
    return static_cast<ssize_t>(usable);
  }

  static InplaceList* NewLink(ssize_t* delta) {
    size_t usable = 0;
    void* ptr = zmalloc_usable(sizeof(InplaceList), &usable);
    *delta += static_cast<ssize_t>(usable);
    return new (ptr) InplaceList;
  }

  // Frees a heap-allocated chain link (not its block). Returns the allocation delta.
  static ssize_t FreeLink(InplaceList* link) {
    const size_t usable = zmalloc_usable_size(link);
    zfree(link);
    return -static_cast<ssize_t>(usable);
  }

  char* Mem() const {
    return Block::RawOf(word_);
  }

  // The usable size of the block.
  uint32_t Cap() const {
    return static_cast<uint32_t>(Block::SizeOf(word_));
  }

  bool HasNext() const {
    return word_ & kNextBit;
  }

  // Bytes in front of the slot data: the next link pointer of a chained bucket.
  uint32_t Base() const {
    return HasNext() ? kNextSize : 0;
  }

  const char* Data() const {
    return Mem() + Base();
  }

  InplaceList* Next() const {
    if (!HasNext())
      return nullptr;
    InplaceList* next;
    std::memcpy(&next, Mem(), kNextSize);
    return next;
  }

  uint8_t Meta(uint32_t idx) const {
    return mh_[idx];
  }

  uint8_t Hash(uint32_t idx) const {
    return mh_[kSlots + idx];
  }

  uint64_t Metas() const {
    uint64_t word;
    std::memcpy(&word, mh_, sizeof(word));
    return word;
  }

  uint64_t Hashes() const {
    uint64_t word;
    std::memcpy(&word, mh_ + kSlots, sizeof(word));
    return word;
  }

  // Bit i is set when slot i is empty.
  uint32_t EmptyMask() const {
    return ZeroMask(Metas()) & kSlotsMask;
  }

  // Bit i is set when slot i holds a key.
  uint32_t LiveMask() const {
    return ~ZeroMask(Metas()) & kSlotsMask;
  }

  // DataSize of every slot, one byte per slot.
  [[gnu::always_inline]] uint64_t DataSizes() const {
    const uint64_t meta = Metas();
    const uint64_t packed = (((meta >> 7) & k01) ^ k01) * 0xFF;
    const uint64_t len = meta & (k01 * kLenMask);
    static_assert(kExpiryBit == kExpirySize << 4);
    const uint64_t expiry = (meta >> 4) & (k01 * kExpirySize);
    return len - ((len >> 3) & (k01 * 0x0F) & packed) + expiry;
  }

  // Sum of the bytes of `sizes` below byte `idx`.
  [[gnu::always_inline]] static uint32_t SumBefore(uint64_t sizes, uint32_t idx) {
    sizes &= idx >= 8 ? ~0ULL : (1ULL << (8 * idx)) - 1;
    sizes = (sizes & 0x00FF00FF00FF00FFULL) + ((sizes >> 8) & 0x00FF00FF00FF00FFULL);
    return static_cast<uint32_t>((sizes * 0x0001000100010001ULL) >> 48);
  }

  // Offset of slot `idx`'s data from Data().
  [[gnu::always_inline]] uint32_t Offset(uint32_t idx) const {
    return SumBefore(DataSizes(), idx);
  }

  // Bit 0 of each byte of `bits` gathered into bit i for byte i.
  static uint32_t Gather(uint64_t bits) {
    return static_cast<uint32_t>(((bits & k01) * 0x0102040810204080ULL) >> 56);
  }

  // Bit i is set when byte i of `x` is zero (exact: no borrow false positives).
  static uint32_t ZeroMask(uint64_t x) {
    constexpr uint64_t k7F = k01 * 0x7F;
    return Gather(~(((x & k7F) + k7F) | x) >> 7);
  }

  void SetMem(char* mem, size_t usable, bool has_next) {
    word_ = Block::Wrap(reinterpret_cast<uint64_t>(mem) | (has_next ? kNextBit : 0), usable);
  }

  void SetSlot(uint32_t idx, uint8_t meta, uint8_t hash) {
    mh_[idx] = meta;
    mh_[kSlots + idx] = hash;
  }

  // Replaces slot `idx` with `e`, reallocating the block if needed. Returns the allocation delta.
  ssize_t Write(uint32_t idx, const Elem& e) {
    const uint64_t sizes = DataSizes();
    const uint32_t base = Base();
    const uint32_t total = base + SumBefore(sizes, kSlots);
    const uint32_t offset = base + SumBefore(sizes, idx);
    const uint32_t tail = offset + DataSize(Meta(idx));
    const uint32_t new_size = DataSize(e.meta);
    assert(e.data < Mem() || e.data >= Mem() + Cap());
    const uint32_t need = std::max(total - tail + offset + new_size, 1u);

    char* mem = Mem();
    ssize_t delta = 0;
    const uint32_t cap = Cap();
    if (cap < need) {
      // Copy into a new block in one pass instead of reallocating and then moving the tail. The
      // allocation does not depend on the old block, so it overlaps that block's prefetch.
      size_t usable = 0;
      char* new_mem = static_cast<char*>(zmalloc_usable(need, &usable));
      if (mem) {
        std::memcpy(new_mem, mem, offset);
        std::memcpy(new_mem + offset + new_size, mem + tail, total - tail);
        zfree(mem);
      }
      delta = static_cast<ssize_t>(usable) - static_cast<ssize_t>(cap);
      mem = new_mem;
      SetMem(mem, usable, base != 0);
    } else {
      std::memmove(mem + offset + new_size, mem + tail, total - tail);
    }
    CopyData(e, mem + offset);
    SetSlot(idx, e.meta, e.hash);
    return delta;
  }

  // Chains `link` after this unchained bucket, prepending its pointer to the block. Returns the
  // allocation delta.
  ssize_t SetNext(InplaceList* link) {
    assert(!HasNext() && !Empty());
    const uint32_t total = Offset(kSlots);
    const uint32_t cap = Cap();
    char* mem = Mem();
    size_t usable = cap;
    if (cap < total + kNextSize) {
      char* new_mem = static_cast<char*>(zmalloc_usable(total + kNextSize, &usable));
      std::memcpy(new_mem + kNextSize, mem, total);
      zfree(mem);
      mem = new_mem;
    } else {
      std::memmove(mem + kNextSize, mem, total);
    }
    std::memcpy(mem, &link, kNextSize);
    SetMem(mem, usable, true);
    return static_cast<ssize_t>(usable) - static_cast<ssize_t>(cap);
  }

  // Drops the next link pointer from the block. Never moves or frees the block.
  void ClearNext() {
    assert(HasNext());
    char* mem = Mem();
    std::memmove(mem, mem + kNextSize, Offset(kSlots));
    SetMem(mem, Cap(), false);
  }

  // Removes slot `idx`'s data and marks it empty. Never moves or frees the block.
  void RemoveSlot(uint32_t idx) {
    const uint64_t sizes = DataSizes();
    const uint32_t base = Base();
    const uint32_t total = base + SumBefore(sizes, kSlots);
    const uint32_t offset = base + SumBefore(sizes, idx);
    const uint32_t tail = offset + DataSize(Meta(idx));
    std::memmove(Mem() + offset, Mem() + tail, total - tail);
    SetSlot(idx, kEmpty, 0);
  }

  // Frees the block and empties the bucket, returning the block's usable size.
  size_t FreeMem() {
    char* mem = Mem();
    if (!mem)
      return 0;
    const size_t usable = Cap();
    zfree(mem);
    *this = InplaceList{};
    return usable;
  }

  uint64_t word_ = 0;
  uint8_t mh_[2 * kSlots] = {};  // metas, then hashes
};

static_assert(sizeof(InplaceList) == 24);

}  // namespace dfly
