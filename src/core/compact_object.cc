// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "core/compact_object.h"

#include <mimalloc.h>

#include <atomic>

// #define XXH_INLINE_ALL
#include <xxhash.h>

#include "core/stream_node.h"

extern "C" {
#include "redis/intset.h"
#include "redis/listpack.h"
#include "redis/redis_aux.h"
#include "redis/sds.h"
#include "redis/stream.h"
#include "redis/util.h"
#include "redis/zmalloc.h"  // for non-string objects.
}
#include <absl/container/flat_hash_map.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include "base/flags.h"
#include "base/logging.h"
#include "core/bloom.h"
#include "core/cms.h"
#include "core/cuckoo.h"
#include "core/detail/bitpacking.h"
#include "core/memory_accounting.h"
#include "core/oah_map.h"
#include "core/oah_set.h"
#include "core/page_usage/page_usage_stats.h"
#include "core/qlist.h"
#include "core/sorted_map.h"
#include "core/string_map.h"
#include "core/string_set.h"
#include "core/tiering_types.h"
#include "core/topk.h"

ABSL_FLAG(bool, string_ascii_encoding, true,
          "Pack ASCII string values on write. Disable for raw, borrowable blob replies.");
ABSL_RETIRED_FLAG(bool, experimental_flat_json, false, "retired.");
ABSL_RETIRED_FLAG(bool, disable_json_defragmentation, false, "retired.");

namespace dfly {
using namespace std;
using detail::ascii_len;
using detail::binpacked_len;
using MemoryResource = detail::RobjWrapper::MemoryResource;

namespace {

constexpr XXH64_hash_t kHashSeed = 24061983;
constexpr size_t kAlignSize = 8u;

CompactObjType TypeForExternalRep(CompactObj::ExternalRep rep) {
  switch (rep) {
    case CompactObj::ExternalRep::STRING:
      return OBJ_STRING;
    case CompactObj::ExternalRep::SERIALIZED_MAP:
      return OBJ_HASH;
    case CompactObj::ExternalRep::LIST_NODE:
      return OBJ_LIST;
  }
  LOG(FATAL) << "Unsupported external representation " << int(rep);
  return kInvalidCompactObjType;
}

size_t UpdateSize(size_t size, int64_t update) {
  int64_t result = static_cast<int64_t>(size) + update;
  if (result < 0) {
    DCHECK(false) << "Can't decrease " << size << " from " << -update;
    LOG_EVERY_T(ERROR, 30) << "Can't decrease " << size << " from " << -update;
  }
  return result;
}

inline void FreeObjSet(unsigned encoding, void* ptr, MemoryResource* mr) {
  switch (encoding) {
    case kEncodingStrMap2:
      VisitSet(ptr, [](auto* ss) {
        using T = std::remove_pointer_t<decltype(ss)>;
        CompactObj::DeleteMR<T>(ss);
      });
      break;

    case kEncodingIntSet:
      zfree((void*)ptr);
      break;
    default:
      LOG(FATAL) << "Unknown set encoding type";
  }
}

void FreeList(unsigned encoding, void* ptr, MemoryResource* mr) {
  if (encoding == kEncodingListPack) {
    lpFree((uint8_t*)ptr);
    return;
  }
  CHECK_EQ(encoding, kEncodingQL2);
  CompactObj::DeleteMR<QList>(ptr);
}

size_t MallocUsedSet(unsigned encoding, void* ptr) {
  switch (encoding) {
    case kEncodingStrMap2:
      return VisitSet(ptr, [ptr](auto* ss) {
        return ss->ObjMallocUsed() + ss->SetMallocUsed() + zmalloc_usable_size(ptr);
      });
    case kEncodingIntSet:
      return intsetBlobLen((intset*)ptr);
  }

  LOG(DFATAL) << "Unknown set encoding type " << encoding;
  return 0;
}

size_t MallocUsedHSet(unsigned encoding, void* ptr) {
  switch (encoding) {
    case kEncodingListPack:
      return zmalloc_usable_size(reinterpret_cast<uint8_t*>(ptr));
    case kEncodingStrMap2:
      return VisitMap(ptr, [ptr](auto* sm) {
        return sm->ObjMallocUsed() + sm->SetMallocUsed() + zmalloc_usable_size(ptr);
      });
  }
  LOG(DFATAL) << "Unknown set encoding type " << encoding;
  return 0;
}

size_t MallocUsedZSet(unsigned encoding, void* ptr) {
  switch (encoding) {
    case OBJ_ENCODING_LISTPACK:
      return zmalloc_usable_size(reinterpret_cast<uint8_t*>(ptr));
    case OBJ_ENCODING_SKIPLIST: {
      detail::SortedMap* ss = (detail::SortedMap*)ptr;
      return ss->MallocSize() + zmalloc_usable_size(ptr);  // DictMallocSize(zs->dict);
    }
  }
  LOG(DFATAL) << "Unknown set encoding type " << encoding;
  return 0;
}

/* This is a helper function with the goal of estimating the memory
 * size of a radix tree that is used to store Stream IDs.
 *
 * Note: to guess the size of the radix tree is not trivial, so we
 * approximate it considering 16 bytes of data overhead for each
 * key (the ID), and then adding the number of bare nodes, plus some
 * overhead due by the data and child pointers. This secret recipe
 * was obtained by checking the average radix tree created by real
 * workloads, and then adjusting the constants to get numbers that
 * more or less match the real memory usage.
 *
 * Actually the number of nodes and keys may be different depending
 * on the insertion speed and thus the ability of the radix tree
 * to compress prefixes. */
size_t streamRadixTreeMemoryUsage(rax* rax) {
  size_t size = sizeof(*rax);
  size = rax->numele * sizeof(streamID);
  size += rax->numnodes * sizeof(raxNode);
  /* Add a fixed overhead due to the aux data pointer, children, ... */
  size += rax->numnodes * sizeof(long) * 30;
  return size;
}

size_t MallocUsedStream(stream* s) {
  size_t asize = sizeof(*s);
  asize += streamRadixTreeMemoryUsage(s->rax);

  /* Now we have to add the listpacks. The last listpack is often non
   * complete, so we estimate the size of the first N listpacks, and
   * use the average to compute the size of the first N-1 listpacks, and
   * finally add the real size of the last node. */
  raxIterator ri;
  raxStart(&ri, s->rax);
  raxSeek(&ri, "^", NULL, 0);
  size_t lpsize = 0, samples = 0;
  while (raxNext(&ri)) {
    /* Use the allocated size, since we overprovision the node initially. */
    lpsize += StreamNodeObj(ri.data).MallocSize();
    samples++;
  }
  if (s->rax->numele <= samples) {
    asize += lpsize;
  } else {
    if (samples)
      lpsize /= samples; /* Compute the average. */
    asize += lpsize * (s->rax->numele - 1);
    /* No need to check if seek succeeded, we enter this branch only
     * if there are a few elements in the radix tree. */
    raxSeek(&ri, "$", NULL, 0);
    raxNext(&ri);
    /* Use the allocated size, since we overprovision the node initially. */
    asize += StreamNodeObj(ri.data).MallocSize();
  }
  raxStop(&ri);

  /* Consumer groups also have a non trivial memory overhead if there
   * are many consumers and many groups, let's count at least the
   * overhead of the pending entries in the groups and consumers
   * PELs. */
  if (s->cgroups) {
    raxStart(&ri, s->cgroups);
    raxSeek(&ri, "^", NULL, 0);
    while (raxNext(&ri)) {
      streamCG* cg = (streamCG*)ri.data;
      asize += sizeof(*cg);
      asize += streamRadixTreeMemoryUsage(cg->pel);
      asize += sizeof(streamNACK) * raxSize(cg->pel);

      /* For each consumer we also need to add the basic data
       * structures and the PEL memory usage. */
      raxIterator cri;
      raxStart(&cri, cg->consumers);
      raxSeek(&cri, "^", NULL, 0);
      while (raxNext(&cri)) {
        const streamConsumer* consumer = (const streamConsumer*)cri.data;
        asize += sizeof(*consumer);
        asize += sdslen(consumer->name);
        asize += streamRadixTreeMemoryUsage(consumer->pel);
        /* Don't count NACKs again, they are shared with the
         * consumer group PEL. */
      }
      raxStop(&cri);
    }
    raxStop(&ri);
  }
  return asize;
}

inline void FreeObjHash(unsigned encoding, void* ptr) {
  switch (encoding) {
    case kEncodingStrMap2:
      VisitMap(ptr, [](auto* sm) {
        using T = std::remove_pointer_t<decltype(sm)>;
        CompactObj::DeleteMR<T>(sm);
      });
      break;
    case kEncodingListPack:
      lpFree((uint8_t*)ptr);
      break;
    default:
      LOG(FATAL) << "Unknown hset encoding type " << encoding;
  }
}

inline void FreeObjZset(unsigned encoding, void* ptr) {
  switch (encoding) {
    case OBJ_ENCODING_SKIPLIST:
      CompactObj::DeleteMR<detail::SortedMap>(ptr);
      break;
    case OBJ_ENCODING_LISTPACK:
      zfree(ptr);
      break;
    default:
      LOG(FATAL) << "Unknown sorted set encoding" << encoding;
  }
}

template <typename Map> pair<void*, bool> DefragStrMap2(Map* sm, PageUsage* page_usage) {
  bool realloced = false;

  // Defrag only moves entries: expiring here would delete fields without journaling them.
  const uint32_t prev_time = sm->time_now();
  sm->set_time(0);
  for (auto it = sm->begin(); it != sm->end(); ++it)
    realloced |= it.ReallocIfNeeded(page_usage);
  sm->set_time(prev_time);

  return {sm, realloced};
}

pair<void*, bool> DefragListPack(uint8_t* lp, PageUsage* page_usage) {
  if (!page_usage->IsPageForObjectUnderUtilized(lp))
    return {lp, false};

  size_t lp_bytes = lpBytes(lp);
  uint8_t* replacement = lpNew(lpBytes(lp));
  memcpy(replacement, lp, lp_bytes);
  lpFree(lp);

  return {replacement, true};
}

pair<void*, bool> DefragIntSet(intset* is, PageUsage* page_usage) {
  if (!page_usage->IsPageForObjectUnderUtilized(is))
    return {is, false};

  const size_t blob_len = intsetBlobLen(is);
  intset* replacement = (intset*)zmalloc(blob_len);
  memcpy(replacement, is, blob_len);

  zfree(is);
  return {replacement, true};
}

pair<void*, bool> DefragSortedMap(detail::SortedMap* sm, PageUsage* page_usage) {
  const bool reallocated = sm->DefragIfNeeded(page_usage);
  return {sm, reallocated};
}

// Iterates over allocations of internal hash data structures and re-allocates
// them if their pages are underutilized.
// Returns pointer to new object ptr and whether any re-allocations happened.
pair<void*, bool> DefragHash(unsigned encoding, void* ptr, PageUsage* page_usage) {
  switch (encoding) {
    // Listpack is stored as a single contiguous array
    case kEncodingListPack: {
      return DefragListPack((uint8_t*)ptr, page_usage);
    }

    // StringMap supports re-allocation of it's internal nodes
    case kEncodingStrMap2: {
      return VisitMap(ptr, [page_usage](auto* sm) { return DefragStrMap2(sm, page_usage); });
    }

    default:
      ABSL_UNREACHABLE();
  }
}

pair<void*, bool> DefragSet(unsigned encoding, void* ptr, PageUsage* page_usage) {
  switch (encoding) {
    // Int sets have flat storage
    case kEncodingIntSet: {
      return DefragIntSet((intset*)ptr, page_usage);
    }

    case kEncodingStrMap2:
      return VisitSet(ptr, [page_usage](auto* ss) { return DefragStrMap2(ss, page_usage); });

    default:
      ABSL_UNREACHABLE();
  }
}

pair<void*, bool> DefragZSet(unsigned encoding, void* ptr, PageUsage* page_usage) {
  switch (encoding) {
    // Listpack is stored as a single contiguous array
    case OBJ_ENCODING_LISTPACK: {
      return DefragListPack((uint8_t*)ptr, page_usage);
    }

    // SKIPLIST really means ScoreMap
    case OBJ_ENCODING_SKIPLIST: {
      return DefragSortedMap((detail::SortedMap*)ptr, page_usage);
    }

    default:
      ABSL_UNREACHABLE();
  }
}

pair<void*, bool> DefragList(unsigned encoding, void* ptr, PageUsage* page_usage) {
  if (encoding == kEncodingListPack) {
    return DefragListPack((uint8_t*)ptr, page_usage);
  }
  auto* qlist_ptr = static_cast<QList*>(ptr);
  bool reallocated = qlist_ptr->DefragIfNeeded(page_usage);
  return {ptr, reallocated};
}

inline void FreeObjStream(void* ptr) {
  freeStream((stream*)ptr);
}

inline const uint8_t* to_byte(const void* s) {
  return reinterpret_cast<const uint8_t*>(s);
}

static_assert(binpacked_len(7) == 7);
static_assert(binpacked_len(8) == 7);
static_assert(binpacked_len(15) == 14);
static_assert(binpacked_len(16) == 14);
static_assert(binpacked_len(17) == 15);
static_assert(binpacked_len(18) == 16);
static_assert(binpacked_len(19) == 17);
static_assert(binpacked_len(20) == 18);
static_assert(ascii_len(14) == 16);
static_assert(ascii_len(15) == 17);
static_assert(ascii_len(16) == 18);
static_assert(ascii_len(17) == 19);

// Internal pin entry tracked by PinnedMap. Not exposed in compact_object.h.
struct PendingRead {
  const void* ptr = nullptr;
  std::atomic<uint32_t> refcnt{0};
  bool orphaned = false;
  bool standalone = false;  // Aligned disk buffer, independent of the shard pin map.

  // Any-thread: decrement refcnt. After this returns, the caller must not
  // touch the pin again — the owning thread may reap it on the next drain.
  void UnpinRead() {
    if (standalone) {
      if (refcnt.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        this->~PendingRead();
        mi_free(this);
      }
      return;
    }
    refcnt.fetch_sub(1, std::memory_order_release);
  }
};

// Zero-copy pin registry for borrowed LargeString buffers.
//
// Threading model:
// - All PinnedMap methods are owning-thread only.
// - Non-owning threads never touch the map; they only call
//   CompactObj::BorrowedString::Unpin() to decrement per-entry refcounts.
// - The owning thread reaps entries with refcnt==0 (and frees orphaned
//   buffers) via CompactObj::DrainPendingReads().
class PinnedMap {
  absl::flat_hash_map<const void*, PendingRead*> pin_map_;

 public:
  ~PinnedMap() {
    // Thread shutdown: free any PendingRead entries that EngineShard::Heartbeat
    // never had a chance to drain. Orphan buffers are best-effort — the
    // thread's mimalloc heap is going away anyway.
    for (auto& [_, pin] : pin_map_)
      delete pin;
  }

  PendingRead* RegisterPin(const void* ptr);
  // Returns true if `ptr` was pinned.
  bool Orphan(const void* ptr);
  // Reaps entries whose refcount reached zero.
  void Drain(MemoryResource* mr);

  bool Empty() const {
    return pin_map_.empty();
  }
};

PendingRead* PinnedMap::RegisterPin(const void* ptr) {
  DCHECK(ptr != nullptr);
  auto [it, inserted] = pin_map_.try_emplace(ptr, nullptr);
  if (inserted) {
    auto* pin = new PendingRead{};
    pin->ptr = ptr;
    pin->refcnt.store(1, std::memory_order_relaxed);
    it->second = pin;
  } else {
    it->second->refcnt.fetch_add(1, std::memory_order_relaxed);
  }
  return it->second;
}

bool PinnedMap::Orphan(const void* ptr) {
  auto it = pin_map_.find(ptr);
  if (it == pin_map_.end())
    return false;
  it->second->orphaned = true;
  return true;
}

void PinnedMap::Drain(MemoryResource* mr) {
  for (auto it = pin_map_.begin(); it != pin_map_.end();) {
    auto* pin = it->second;
    // acquire pairs with PendingRead::UnpinRead's release-store.
    if (pin->refcnt.load(std::memory_order_acquire) > 0) {
      ++it;
      continue;
    }
    if (pin->orphaned) {
      BindAtomicScope(OBJ_STRING)(
          [&] { mr->deallocate(const_cast<void*>(pin->ptr), 0, kAlignSize); });
    }
    auto next = std::next(it);
    pin_map_.erase(it);
    it = next;
    delete pin;
  }
}

class CompactObjBorrowOps : public cmn::BorrowedStringOps {
  void Retain(const cmn::BorrowedString& bs) noexcept override {
    static_cast<PendingRead*>(bs.pin())->refcnt.fetch_add(1, std::memory_order_relaxed);
  }

  void ReleaseInternal(cmn::BorrowedString& bs) noexcept override {
    static_cast<PendingRead*>(bs.pin())->UnpinRead();
  }

  size_t DecodedSize(const cmn::BorrowedString& bs) noexcept override {
    return CompactObj::StrEncoding{bs.encoding(), false}.DecodedSize(bs.view());
  }

  // ASCII1/2: 7 source bytes → 8 decoded bytes for the packed prefix; the
  // last `decoded_size % 8` decoded bytes (if any) are stored verbatim and
  // decode 1:1. ascii_unpack_fast is parameterized by the *decoded* length: an
  // ascii_len of N consumes (N/8)*7 + (N%8) source bytes. So we size the
  // chunk in decoded space (using DecodedSize) and map back to source.
  DecodeResult DecodeChunk(const cmn::BorrowedString& bs, size_t src_len, size_t src_offset,
                           std::span<char> dest) noexcept override {
    constexpr size_t kSrcGroup = 7;
    constexpr size_t kDecGroup = 8;

    const size_t total_dec = DecodedSize(bs);
    // src_offset is always on a packed-group boundary (multiple of 7).
    DCHECK_EQ(src_offset % kSrcGroup, 0u);
    DCHECK_LE(src_offset, src_len);

    const size_t dec_offset = (src_offset / kSrcGroup) * kDecGroup;
    const size_t remaining_dec = total_dec - dec_offset;
    size_t n = std::min(dest.size(), remaining_dec);
    // Non-final chunks must be a multiple of 8 so the next iteration starts
    // on a packed-group boundary.
    if (dec_offset + n < total_dec)
      n &= ~(kDecGroup - 1);

    const uint8_t* src = reinterpret_cast<const uint8_t*>(bs.view().data()) + src_offset;
    detail::ascii_unpack_fast(src, n, dest.data());
    size_t src_consume = (n / kDecGroup) * kSrcGroup + (n % kDecGroup);
    return {src_consume, n};
  }
};

CompactObjBorrowOps g_borrow_ops;

struct TL {
  MemoryResource* local_mr = PMR_NS::get_default_resource();
  string tmp_str;
  size_t small_str_bytes;
  PinnedMap pin_map;
};

// Callback function used in redis/t_stream.cc implementation to
// extract listpack data from a stream rax entry.
uint8_t* StreamNodeGetLp(const void* p) {
  return StreamNodeObj(const_cast<void*>(p)).GetListpack();
}

thread_local TL tl;

}  // namespace

static_assert(sizeof(CompactObj) == 18);

namespace detail {

// Release ls->ptr: orphan to its PendingRead if pinned, else deallocate.
// Tolerates a stale-set read_pending bit (entry already drained) — the
// map lookup either finds the active pin or falls through to deallocate.
// Precondition: ls->ptr != nullptr.
static void ReleasePtr(LargeString* ls, LargeString::MemoryResource* mr) {
  if (!ls->ptr)
    return;

  bool orphaned = ls->read_pending && tl.pin_map.Orphan(ls->ptr);
  if (!orphaned)
    mr->deallocate(ls->ptr, 0, kAlignSize);
  ls->ptr = nullptr;
  ls->read_pending = 0;
}

size_t LargeString::MallocUsed() const {
  return zmalloc_size(ptr);
}

uint64_t LargeString::HashCode() const {
  auto str = AsView();
  return XXH3_64bits_withSeed(str.data(), str.size(), kHashSeed);
}

void LargeString::SetString(string_view s, MemoryResource* mr) {
  DCHECK(!s.empty());

  bool allocate = (ptr == nullptr);

  // Force a fresh buffer when either (a) the new value doesn't fit, or
  // (b) read_pending is set (in-place overwrite would corrupt pinned readers).
  // ReleasePtr either deallocates the old buffer or orphans it to its pending
  // PendingRead entry; either way `ptr` is reset before the new allocation.
  if (ptr && (s.size() > zmalloc_size(ptr) || read_pending)) {
    ReleasePtr(this, mr);
    allocate = true;
  }
  if (allocate) {
    ptr = mr->allocate(s.size(), kAlignSize);
  }

  memcpy(ptr, s.data(), s.size());
  sz = s.size();
}

void LargeString::ReserveString(size_t size, MemoryResource* mr) {
  CHECK_EQ(ptr, nullptr);
  ptr = mr->allocate(size, kAlignSize);
}

void LargeString::AppendString(string_view s, MemoryResource* mr) {
  size_t cur_cap = zmalloc_size(ptr);
  CHECK(cur_cap >= sz + s.size()) << cur_cap << " " << sz << " " << s.size();
  // In-place append would corrupt pinned readers. Today's only caller
  // (rdb_load) never produces pinned values.
  DCHECK(!read_pending);
  memcpy(reinterpret_cast<uint8_t*>(ptr) + sz, s.data(), s.size());
  sz += s.size();
}

void LargeString::Free(MemoryResource* mr) {
  ReleasePtr(this, mr);
  sz = 0;
}

bool LargeString::DefragIfNeeded(PageUsage* page_usage) {
  // Reallocation would invalidate any borrowed view; skip if pinned.
  if (read_pending)
    return false;
  if (page_usage->IsPageForObjectUnderUtilized(ptr)) {
    ReallocateString(tl.local_mr);
    return true;
  }
  return false;
}

void LargeString::ReallocateString(MemoryResource* mr) {
  void* old_ptr = ptr;
  ptr = mr->allocate(sz, kAlignSize);
  memcpy(ptr, old_ptr, sz);
  mr->deallocate(old_ptr, 0, kAlignSize);
}

}  // namespace detail

using namespace std;

auto CompactObj::GetStatsThreadLocal() -> Stats {
  Stats res;
  res.small_string_bytes = tl.small_str_bytes;
  return res;
}

void CompactObj::InitThreadLocal(MemoryResource* mr) {
  tl.local_mr = mr;
  cmn::BorrowedStringOps::Set(&g_borrow_ops);
}

void CompactObj::ClearThreadLocalStats() {
  tl.small_str_bytes = 0;
}

void CompactObj::DrainPendingReads() {
  tl.pin_map.Drain(tl.local_mr);
}

bool CompactObj::HasPendingReads() {
  return !tl.pin_map.Empty();
}

uint32_t CompactObj::TEST_PinRefcnt(const cmn::BorrowedString& bs) noexcept {
  void* pin = bs.pin();
  DCHECK(pin);
  return static_cast<PendingRead*>(pin)->refcnt.load(std::memory_order_acquire);
}

bool CompactObj::TEST_PinOrphaned(const cmn::BorrowedString& bs) noexcept {
  void* pin = bs.pin();
  DCHECK(pin);
  return static_cast<PendingRead*>(pin)->orphaned;
}

CompactObj::~CompactObj() {
  if (HasAllocated()) {
    Free();
  }
}

CompactObj& CompactObj::operator=(CompactObj&& o) noexcept {
  DCHECK(&o != this);
  DCHECK_EQ(is_key_, o.is_key_);

  SetMeta(o.taglen_, o.mask_, o.ObjType());  // frees own previous resources
  encoding_ = o.encoding_;
  memcpy(&u_, &o.u_, sizeof(u_));

  o.taglen_ = 0;  // forget all data
  o.encoding_ = 0;
  o.mask_ = 0;
  return *this;
}

size_t CompactObj::Size() const {
  auto decoded_str_size = [this](size_t raw_size) {
    DCHECK_EQ(ObjType(), OBJ_STRING);
    return GetStrEncoding().DecodedSize(raw_size);
  };

  if (IsInline())
    return decoded_str_size(taglen_);

  switch (taglen_) {
    case SMALL_TAG:
      return decoded_str_size(u_.small_str.size());
    case EXTERNAL_TAG:
      if (ObjType() == OBJ_STRING)
        return decoded_str_size(u_.ext_ptr.serialized_size);
      else
        return u_.ext_ptr.serialized_size;
    case LIST_TAG: {
      void* p = u_.r_obj.inner_obj();
      if (u_.r_obj.encoding() == kEncodingListPack)
        return lpLength((uint8_t*)p);
      return ((QList*)p)->Size();
    }
    case SET_TAG: {
      void* p = u_.r_obj.inner_obj();
      unsigned enc = u_.r_obj.encoding();
      if (enc == kEncodingIntSet)
        return intsetLen((intset*)p);
      if (enc == kEncodingStrMap2)
        return VisitSet(p, [](auto* ss) { return ss->UpperBoundSize(); });
      LOG(FATAL) << "Unexpected SET encoding " << enc;
      return 0;
    }
    case HASH_TAG: {
      void* p = u_.r_obj.inner_obj();
      unsigned enc = u_.r_obj.encoding();
      if (enc == kEncodingListPack)
        return lpLength((uint8_t*)p) / 2;
      if (enc == kEncodingStrMap2)
        return VisitMap(p, [](auto* sm) { return sm->UpperBoundSize(); });
      LOG(FATAL) << "Unexpected HASH encoding " << enc;
      return 0;
    }
    case ZSET_TAG: {
      void* p = u_.r_obj.inner_obj();
      unsigned enc = u_.r_obj.encoding();
      if (enc == OBJ_ENCODING_SKIPLIST)
        return ((detail::SortedMap*)p)->Size();
      if (enc == OBJ_ENCODING_LISTPACK)
        return lpLength((uint8_t*)p) / 2;
      LOG(FATAL) << "Unknown ZSET encoding " << enc;
      return 0;
    }
    case STREAM_TAG:
      // For streams, Size() returns malloc bytes (tracked in r_obj.sz_).
      return u_.r_obj.Size();
    case LARGE_STR_TAG:
      return decoded_str_size(u_.large_str.Size());
    case INT_TAG:
      return absl::AlphaNum(u_.ival).size();
    case SDS_TTL_TAG:
      return decoded_str_size(sdslen(u_.sds_ttl.sds_ptr));
    case JSON_TAG:
      return u_.json_obj.json_ptr->size();
    case SBF_TAG:
      return u_.sbf->current_size();
    case CMS_TAG:
      return 0;
    case TOPK_TAG:
      return u_.topk->Size();
    case CUCKOO_FILTER_TAG:
      return u_.cuckoo_filter->NumItems();
    default:
      LOG(DFATAL) << "Should not reach " << int(taglen_);
      return 0;
  }
}

uint64_t CompactObj::HashCode() const {
  DCHECK(taglen_ != JSON_TAG) << "JSON type cannot be used for keys!";

  if (encoding_ == NONE_ENC) {
    if (IsInline()) {
      return XXH3_64bits_withSeed(u_.inline_str, taglen_, kHashSeed);
    }

    switch (taglen_) {
      case SMALL_TAG:
        return u_.small_str.HashCode();
      case LARGE_STR_TAG:
        return u_.large_str.HashCode();
      case INT_TAG: {
        absl::AlphaNum an(u_.ival);
        return XXH3_64bits_withSeed(an.data(), an.size(), kHashSeed);
      }
      case SDS_TTL_TAG:
        return XXH3_64bits_withSeed(u_.sds_ttl.sds_ptr, sdslen(u_.sds_ttl.sds_ptr), kHashSeed);
    }
  }

  DCHECK(encoding_);

  if (IsInline()) {
    char buf[kInlineLen * 2];
    size_t decoded_len = GetStrEncoding().Decode(string_view{u_.inline_str, taglen_}, buf);
    return XXH3_64bits_withSeed(buf, decoded_len, kHashSeed);
  }

  string_view sv = GetSlice(&tl.tmp_str);
  return XXH3_64bits_withSeed(sv.data(), sv.size(), kHashSeed);
}

uint64_t CompactObj::HashCode(string_view str) {
  return XXH3_64bits_withSeed(str.data(), str.size(), kHashSeed);
}

CompactObjType CompactObj::ObjType() const {
  if (taglen_ == EXTERNAL_TAG) {
    return TypeForExternalRep(static_cast<ExternalRep>(u_.ext_ptr.representation));
  }
  return TypeForTag(taglen_);
}

CompactObjType CompactObj::TypeForTag(uint8_t tag) {
  if (tag <= kInlineLen || tag == INT_TAG || tag == SMALL_TAG || tag == SDS_TTL_TAG ||
      tag == LARGE_STR_TAG)
    return OBJ_STRING;

  switch (tag) {
    case LIST_TAG:
      return OBJ_LIST;
    case SET_TAG:
      return OBJ_SET;
    case HASH_TAG:
      return OBJ_HASH;
    case ZSET_TAG:
      return OBJ_ZSET;
    case STREAM_TAG:
      return OBJ_STREAM;
    case JSON_TAG:
      return OBJ_JSON;
    case SBF_TAG:
      return OBJ_SBF;
    case CMS_TAG:
      return OBJ_CMS;
    case TOPK_TAG:
      return OBJ_TOPK;
    case CUCKOO_FILTER_TAG:
      return OBJ_CUCKOOFILTER;
  }

  LOG(FATAL) << "Unsupported non-external tag " << int(tag);
  return kInvalidCompactObjType;
}

unsigned CompactObj::Encoding() const {
  switch (taglen_) {
    case LIST_TAG:
    case SET_TAG:
    case HASH_TAG:
    case ZSET_TAG:
    case STREAM_TAG:
      return u_.r_obj.encoding();
    case INT_TAG:
      return OBJ_ENCODING_INT;
    case LARGE_STR_TAG:
      return OBJ_ENCODING_RAW;
    default:
      return OBJ_ENCODING_RAW;
  }
}

void CompactObj::InitRobj(CompactObjType type, unsigned encoding, void* obj) {
  DCHECK_NE(type, OBJ_STRING);
  uint8_t tag;
  switch (type) {
    case OBJ_LIST:
      tag = LIST_TAG;
      break;
    case OBJ_SET:
      tag = SET_TAG;
      break;
    case OBJ_HASH:
      tag = HASH_TAG;
      break;
    case OBJ_ZSET:
      tag = ZSET_TAG;
      break;
    case OBJ_STREAM:
      tag = STREAM_TAG;
      break;
    default:
      LOG(FATAL) << "Unsupported type for InitRobj: " << type;
  }
  SetMeta(tag, mask_);
  u_.r_obj.Init(encoding, obj);
}

namespace {
// Dispatches `fn` over the dense set/map backing this CompactObj for
// kEncodingStrMap2. OBJ_HASH uses StringMap by default and OAHMap under --use_oah_map;
// OBJ_SET uses StringSet by default and OAHSet under --use_oah_set.
template <typename Fn> auto DispatchSetOrMap(const CompactObj& obj, Fn&& fn) {
  using R = decltype(fn(static_cast<DenseSet*>(nullptr)));
  if (obj.Encoding() != kEncodingStrMap2) {
    if constexpr (std::is_void_v<R>)
      return;
    else
      return R{};
  }
  if (obj.ObjType() == OBJ_SET)
    return VisitSet(obj.RObjPtr(), std::forward<Fn>(fn));
  return VisitMap(obj.RObjPtr(), std::forward<Fn>(fn));
}
}  // namespace

void CompactObj::SetMemberTime(uint32_t seconds) const {
  DispatchSetOrMap(*this, [seconds](auto* s) { s->set_time(seconds); });
}

uint32_t CompactObj::MemberTime() const {
  return DispatchSetOrMap(*this, [](auto* s) { return s->time_now(); });
}

bool CompactObj::HasMemberExpiration() const {
  return DispatchSetOrMap(*this, [](auto* s) { return s->ExpirationUsed(); });
}

void CompactObj::SetInt(int64_t val) {
  DCHECK(!IsExternal());

  if (INT_TAG != taglen_) {
    SetMeta(INT_TAG, mask_);
    encoding_ = NONE_ENC;
  }

  u_.ival = val;
}

std::optional<int64_t> CompactObj::TryGetInt() const {
  if (taglen_ != INT_TAG)
    return std::nullopt;
  int64_t val = u_.ival;
  return val;
}

auto CompactObj::GetJson() const -> JsonType* {
  if (ObjType() == OBJ_JSON) {
    return u_.json_obj.json_ptr;
  }
  return nullptr;
}

void CompactObj::SetJson(JsonType&& j) {
  if (taglen_ == JSON_TAG) {
    DCHECK(u_.json_obj.json_ptr != nullptr);  // must be allocated
    u_.json_obj.json_ptr->swap(j);
    DCHECK(jsoncons::is_trivial_storage(u_.json_obj.json_ptr->storage_kind()) ||
           u_.json_obj.json_ptr->get_allocator().resource() == tl.local_mr);

    // We do not set bytes_used as this is needed. Consider the two following cases:
    // 1. old json contains 50 bytes. The delta for new one is 50, so the total bytes
    // the new json occupies is 100.
    // 2. old json contains 100 bytes. The delta for new one is -50, so the total bytes
    // the new json occupies is 50.
    // Both of the cases are covered in SetJsonSize and JsonMemTracker. See below.
    return;
  }

  SetMeta(JSON_TAG);
  u_.json_obj.json_ptr = AllocateMR<JsonType>(std::move(j));

  // With trivial storage json_ptr->get_allocator() throws an exception.
  DCHECK(jsoncons::is_trivial_storage(u_.json_obj.json_ptr->storage_kind()) ||
         u_.json_obj.json_ptr->get_allocator().resource() == tl.local_mr);
  u_.json_obj.bytes_used = 0;
}

void CompactObj::SetJsonSize(int64_t size) {
  DCHECK_EQ(taglen_, JSON_TAG);
  // JSON.SET or if mem hasn't changed from a JSON op then we just update.
  int64_t result = static_cast<int64_t>(u_.json_obj.bytes_used) + size;
  if (result < 1) {
    LOG_EVERY_T(ERROR, 20) << "JSON size underflow: " << u_.json_obj.bytes_used << " + " << size
                           << " = " << result;
    u_.json_obj.bytes_used = 1;
  } else {
    u_.json_obj.bytes_used = static_cast<size_t>(result);
  }
}

void CompactObj::AddStreamSize(int64_t delta) {
  DCHECK_EQ(taglen_, STREAM_TAG);

  const uint64_t current = u_.r_obj.Size();
  if (delta >= 0) {
    u_.r_obj.SetSize(current + delta);
    return;
  }

  const int64_t signed_current = static_cast<int64_t>(current);
  if (delta > -signed_current) {
    u_.r_obj.SetSize(signed_current + delta);
    return;
  }

  const size_t slow_measure = MallocUsed(true);
  LOG_EVERY_T(ERROR, 30) << "Invalid stream memory delta: cached=" << current << ", delta=" << delta
                         << ", measured=" << slow_measure;
  u_.r_obj.SetSize(slow_measure);
}

void CompactObj::SetSBF(uint64_t initial_capacity, double fp_prob, double grow_factor) {
  if (taglen_ == SBF_TAG) {  // already json
    *u_.sbf = SBF(initial_capacity, fp_prob, grow_factor, tl.local_mr);
  } else {
    SetMeta(SBF_TAG);
    u_.sbf = AllocateMR<SBF>(initial_capacity, fp_prob, grow_factor, tl.local_mr);
  }
}

SBF* CompactObj::GetSBF() const {
  DCHECK_EQ(SBF_TAG, taglen_);
  return u_.sbf;
}

void CompactObj::SetCMS(uint32_t width, uint32_t depth) {
  if (taglen_ == CMS_TAG) {
    *u_.cms = CMS(width, depth, tl.local_mr);
  } else {
    SetMeta(CMS_TAG);
    u_.cms = AllocateMR<CMS>(width, depth, tl.local_mr);
  }
}

CMS* CompactObj::GetCMS() const {
  DCHECK_EQ(CMS_TAG, taglen_);
  return u_.cms;
}

void CompactObj::SetTOPK(uint32_t k, uint32_t width, uint32_t depth, double decay) {
  if (taglen_ == TOPK_TAG) {
    *u_.topk = TOPK(memory_resource(), k, width, depth, decay);
  } else {
    SetMeta(TOPK_TAG);
    u_.topk = AllocateMR<TOPK>(memory_resource(), k, width, depth, decay);
  }
}

TOPK* CompactObj::GetTOPK() const {
  DCHECK_EQ(TOPK_TAG, taglen_);
  return u_.topk;
}

void CompactObj::SetCuckooFilter(const CuckooFilterOptions& options) {
  // Allocate before touching taglen_/u_: if constructor throws (e.g. bad_alloc)
  // this object must stay in its previous, valid state.
  CuckooFilter* cf = AllocateMR<CuckooFilter>(options, tl.local_mr);
  SetMeta(CUCKOO_FILTER_TAG);  // frees the previous value, whatever tag it had
  u_.cuckoo_filter = cf;
}

CuckooFilter* CompactObj::GetCuckooFilter() const {
  DCHECK_EQ(CUCKOO_FILTER_TAG, taglen_);
  return u_.cuckoo_filter;
}

void CompactObj::SetString(std::string_view str) {
  CHECK(!IsExternal());
  encoding_ = NONE_ENC;

  // Trying auto-detection heuristics first.
  if (str.size() <= 20) {
    long long ival;
    static_assert(sizeof(long long) == 8);

    // We use redis string2ll to be compatible with Redis.
    if (string2ll(str.data(), str.size(), &ival)) {
      SetMeta(INT_TAG, mask_);
      u_.ival = ival;

      return;
    }

    if (str.size() <= kInlineLen) {
      SetMeta(str.size(), mask_);
      if (!str.empty())
        memcpy(u_.inline_str, str.data(), str.size());
      return;
    }
  }

  EncodeString(str);
}

void CompactObj::ReserveString(size_t size) {
  encoding_ = NONE_ENC;
  SetMeta(LARGE_STR_TAG, mask_);

  u_.large_str.ReserveString(size, tl.local_mr);
}

void CompactObj::AppendString(std::string_view str) {
  DCHECK_EQ(taglen_, LARGE_STR_TAG);
  u_.large_str.AppendString(str, tl.local_mr);
}

cmn::BorrowedString CompactObj::StrEncoding::AllocateReadBuffer(size_t length, size_t alignment,
                                                                absl::Span<uint8_t>* dest) const {
  CHECK_GT(length, 0u);
  CHECK_GT(alignment, 0u);
  CHECK_LE(length, SIZE_MAX - alignment - sizeof(PendingRead));
  const size_t capacity = (length + alignment - 1) / alignment * alignment;

  // Put the refcount immediately before the aligned O_DIRECT destination.
  void* mem = mi_malloc_aligned_at(sizeof(PendingRead) + capacity, alignment, sizeof(PendingRead));
  CHECK(mem);
  auto* pin = new (mem) PendingRead{};
  pin->standalone = true;
  pin->refcnt.store(1, memory_order_relaxed);
  *dest = {reinterpret_cast<uint8_t*>(pin + 1), capacity};
  return {{reinterpret_cast<const char*>(dest->data()), length}, 0, enc_, pin};
}

std::optional<cmn::BorrowedString> CompactObj::TryBorrow() const {
  if (taglen_ != LARGE_STR_TAG)
    return std::nullopt;
  if (encoding_ != NONE_ENC && encoding_ != ASCII1_ENC && encoding_ != ASCII2_ENC)
    return std::nullopt;

  string_view view = u_.large_str.AsView();
  size_t decoded_size = Size();

  // Register the pin and stamp read_pending. The bit is bookkeeping; safe to
  // mutate via const_cast.
  PendingRead* pin = tl.pin_map.RegisterPin(view.data());
  const_cast<detail::LargeString&>(u_.large_str).read_pending = 1;

  return cmn::BorrowedString{view, decoded_size, static_cast<uint8_t>(encoding_), pin};
}

string_view CompactObj::GetSlice(string* scratch) const {
  CHECK(!IsExternal());

  if (encoding_) {
    GetString(scratch);
    return *scratch;
  }

  if (IsInline()) {
    return string_view{u_.inline_str, taglen_};
  }

  if (taglen_ == INT_TAG) {
    absl::AlphaNum an(u_.ival);
    scratch->assign(an.Piece());

    return *scratch;
  }

  // no encoding.
  if (taglen_ == LARGE_STR_TAG) {
    return u_.large_str.AsView();
  }

  if (taglen_ == SMALL_TAG) {
    u_.small_str.Get(scratch);
    return *scratch;
  }

  if (taglen_ == SDS_TTL_TAG) {
    return u_.sds_ttl.view();
  }

  LOG(FATAL) << "Bad tag " << int(taglen_);

  return string_view{};
}

bool CompactObj::DefragIfNeeded(PageUsage* page_usage) {
  if (OmitDefrag()) {
    page_usage->RecordNotRequired();
    return false;
  }

  auto defrag_collection = [this, page_usage](auto defrag_fun) {
    void* ptr = u_.r_obj.inner_obj();
    if (ptr == nullptr)
      return false;
    auto [new_ptr, realloced] = defrag_fun(u_.r_obj.encoding(), ptr, page_usage);
    u_.r_obj.set_inner_obj(new_ptr);
    return realloced;
  };

  switch (taglen_) {
    case LIST_TAG:
      return defrag_collection(DefragList);
    case SET_TAG:
      return defrag_collection(DefragSet);
    case HASH_TAG:
      return defrag_collection(DefragHash);
    case ZSET_TAG:
      return defrag_collection(DefragZSet);
    case STREAM_TAG:
      page_usage->RecordNotSupported();
      return false;
    case LARGE_STR_TAG:
      if (u_.large_str.ptr != nullptr) {
        return u_.large_str.DefragIfNeeded(page_usage);
      }
      return false;
    case SMALL_TAG:
      return u_.small_str.DefragIfNeeded(page_usage);
    case JSON_TAG:
      return u_.json_obj.DefragIfNeeded(page_usage);
    case SDS_TTL_TAG:
      if (page_usage->IsPageForObjectUnderUtilized(u_.sds_ttl.sds_ptr)) {
        size_t len = sdslen(u_.sds_ttl.sds_ptr);
        char* new_sds = sdsnewlen(u_.sds_ttl.sds_ptr, len);
        sdsfree(u_.sds_ttl.sds_ptr);
        u_.sds_ttl.sds_ptr = new_sds;
        return true;
      }
      return false;
    case INT_TAG:
      page_usage->RecordNotRequired();
      // this is not relevant in this case
      return false;
    case EXTERNAL_TAG:
      page_usage->RecordNotRequired();
      return false;
    default:
      page_usage->RecordNotRequired();
      // This is the case when the object is at inline_str
      return false;
  }
}

bool CompactObj::HasAllocated() const {
  if (taglen_ == INT_TAG || IsInline() || taglen_ == EXTERNAL_TAG)
    return false;

  // Collection tags + LARGE_STR_TAG share the same {ptr-may-be-null} model.
  if (taglen_ >= LIST_TAG && taglen_ <= STREAM_TAG)
    return u_.r_obj.inner_obj() != nullptr;
  if (taglen_ == LARGE_STR_TAG)
    return u_.large_str.ptr != nullptr;

  DCHECK(taglen_ == SMALL_TAG || taglen_ == JSON_TAG || taglen_ == SBF_TAG || taglen_ == CMS_TAG ||
         taglen_ == SDS_TTL_TAG || taglen_ == TOPK_TAG || taglen_ == CUCKOO_FILTER_TAG);
  return true;
}

bool CompactObj::TagAllowsEmptyValue() const {
  const auto type = ObjType();
  return type == OBJ_JSON || type == OBJ_STREAM || type == OBJ_STRING || type == OBJ_SBF ||
         type == OBJ_CMS || type == OBJ_TOPK || type == OBJ_SET || type == OBJ_CUCKOOFILTER;
}

void __attribute__((noinline)) CompactObj::GetString(string* res) const {
  res->resize(Size());
  GetString(absl::MakeSpan(*res));
}

void CompactObj::GetString(absl::Span<char> sp_dest) const {
  CHECK(!IsExternal());
  DCHECK_GE(sp_dest.size(), Size());
  auto dest = sp_dest.data();

  if (IsInline()) {
    GetStrEncoding().Decode({u_.inline_str, taglen_}, dest);
    return;
  }

  if (taglen_ == INT_TAG) {
    absl::AlphaNum an(u_.ival);
    memcpy(dest, an.data(), an.size());
    return;
  }

  if (encoding_) {
    StrEncoding str_encoding = GetStrEncoding();
    string_view decode_blob = GetEncodedBlob(str_encoding, sp_dest);

    str_encoding.Decode(decode_blob, dest);
    return;
  }

  // no encoding.
  if (taglen_ == LARGE_STR_TAG) {
    memcpy(dest, u_.large_str.ptr, u_.large_str.Size());
    return;
  }

  if (taglen_ == SDS_TTL_TAG) {
    memcpy(dest, u_.sds_ttl.sds_ptr, sdslen(u_.sds_ttl.sds_ptr));
    return;
  }

  if (taglen_ == SMALL_TAG)
    return u_.small_str.Get(dest);

  LOG(FATAL) << "Bad tag " << int(taglen_);
}

void CompactObj::SetExternal(size_t offset, uint32_t sz, ExternalRep rep) {
  SetMeta(EXTERNAL_TAG, mask_, TypeForExternalRep(rep));

  u_.ext_ptr.is_cool = 0;
  u_.ext_ptr.representation = static_cast<uint8_t>(rep);
  u_.ext_ptr.reserved[0] = 0;
  u_.ext_ptr.reserved[1] = 0;
  u_.ext_ptr.page_offset = offset % 4096;
  u_.ext_ptr.serialized_size = sz;
  u_.ext_ptr.offload.page_index = offset / 4096;
}

CompactObj::ExternalRep CompactObj::GetExternalRep() const {
  DCHECK(IsExternal());
  return static_cast<CompactObj::ExternalRep>(u_.ext_ptr.representation);
}

CompactObj CompactObj::CloneExternal() const {
  DCHECK(IsExternal() && !IsCool());

  CompactObj res{is_key_};
  res.taglen_ = taglen_;
  res.mask_ = mask_;
  res.encoding_ = encoding_;
  res.u_.ext_ptr = u_.ext_ptr;
  return res;
}

void CompactObj::SetCool(size_t offset, uint32_t sz, ExternalRep rep,
                         tiering::TieredCoolRecord* record) {
  encoding_ = record->value.encoding_;
  SetMeta(EXTERNAL_TAG, record->value.mask_, TypeForExternalRep(rep));

  u_.ext_ptr.is_cool = 1;
  u_.ext_ptr.representation = static_cast<uint8_t>(rep);
  u_.ext_ptr.page_offset = offset % 4096;
  u_.ext_ptr.serialized_size = sz;
  u_.ext_ptr.cool_record = record;
}

auto CompactObj::GetCool() const -> CoolItem {
  DCHECK(IsExternal() && u_.ext_ptr.is_cool);

  CoolItem res;
  res.page_offset = u_.ext_ptr.page_offset;
  res.serialized_size = u_.ext_ptr.serialized_size;
  res.record = u_.ext_ptr.cool_record;
  return res;
}

void CompactObj::Freeze(size_t offset, size_t sz) {
  SetExternal(offset, sz, GetExternalRep());
}

std::pair<size_t, size_t> CompactObj::GetExternalSlice() const {
  DCHECK_EQ(EXTERNAL_TAG, taglen_);
  auto& ext = u_.ext_ptr;
  size_t offset = ext.page_offset;
  offset += size_t(ext.is_cool ? ext.cool_record->page_index : ext.offload.page_index) * 4096;
  return {offset, size_t(u_.ext_ptr.serialized_size)};
}

string_view CompactObj::GetEncodedBlob(StrEncoding str_encoding, absl::Span<char> dest) const {
  if (taglen_ == LARGE_STR_TAG) {
    return u_.large_str.AsView();
  } else if (IsInline()) {
    return {u_.inline_str, taglen_};
  } else if (taglen_ == SDS_TTL_TAG) {
    return u_.sds_ttl.view();
  }

  CHECK_EQ(taglen_, SMALL_TAG);
  auto& ss = u_.small_str;

  // Write to rightmost location of dest buffer to leave some bytes for inline unpacking.
  size_t decoded_len = str_encoding.DecodedSize(ss.size());
  DCHECK_LE(decoded_len, dest.size());
  char* copy_dest = dest.data() + (decoded_len - ss.size());
  ss.Get(copy_dest);
  return {copy_dest, ss.size()};
}

void CompactObj::Materialize(std::string_view blob, bool is_raw) {
  CHECK(IsExternal()) << int(taglen_);
  DCHECK_EQ(u_.ext_ptr.representation, static_cast<uint8_t>(ExternalRep::STRING));
  DCHECK_GT(blob.size(), kInlineLen);  // There are no mutable commands that shrink strings

  if (is_raw) {
    if (SmallString::CanAllocate(blob.size())) {
      SetMeta(SMALL_TAG, mask_);
      tl.small_str_bytes += u_.small_str.Assign(blob);
    } else {
      SetMeta(LARGE_STR_TAG, mask_);
      u_.large_str.SetString(blob, tl.local_mr);
    }
  } else {
    encoding_ = NONE_ENC;  // reset encoding
    EncodeString(blob);
  }
}

void CompactObj::Reset() {
  if (HasAllocated()) {
    Free();
  }
  taglen_ = 0;
  encoding_ = 0;
  mask_ = 0;
}

uint8_t CompactObj::GetFirstByte() const {
  DCHECK_EQ(ObjType(), OBJ_STRING);

  if (IsInline()) {
    return u_.inline_str[0];
  }

  if (taglen_ == LARGE_STR_TAG) {
    DCHECK(u_.large_str.ptr);
    return *(uint8_t*)u_.large_str.ptr;
  }

  if (taglen_ == SMALL_TAG) {
    return u_.small_str.first_byte();
  }

  if (taglen_ == SDS_TTL_TAG) {
    return u_.sds_ttl.sds_ptr[0];
  }

  if (taglen_ == EXTERNAL_TAG) {
    if (u_.ext_ptr.is_cool) {
      const CompactObj& cooled_obj = u_.ext_ptr.cool_record->value;
      return cooled_obj.GetFirstByte();
    }
    return u_.ext_ptr.reserved[0];
  }

  LOG(DFATAL) << "Bad tag " << int(taglen_);
  return 0;
}

bool CompactObj::GetByteAtIndex(size_t idx, uint8_t* res) const {
  CHECK(!IsExternal());
  DCHECK_EQ(ObjType(), OBJ_STRING);

  if (encoding_) {
    StrEncoding str_encoding = GetStrEncoding();
    char buf[ascii_len(SmallString::kMaxSize)];  // fits any decoded SmallString
    string_view decode_blob = GetEncodedBlob(str_encoding, absl::MakeSpan(buf));

    if (!str_encoding.DecodeByte(decode_blob, idx, res)) {
      VLOG(1) << "Offset out of bounds for encoded string: " << idx
              << " >= " << str_encoding.DecodedSize(decode_blob);
      *res = 0;
      return false;
    }
    return true;
  }

  // No encoding, we can directly access the byte at index.
  string_view sv = GetSlice(&tl.tmp_str);
  if (idx >= sv.size()) {
    VLOG(1) << "Offset out of bounds: " << idx << " >= " << sv.size();
    *res = 0;
    return false;
  }
  *res = sv[idx];
  return true;
}

std::pair<bool, bool> CompactObj::SetByteAtIndex(size_t idx, uint8_t val) {
  CHECK(!IsExternal());
  DCHECK_EQ(ObjType(), OBJ_STRING);

  // Inline string without encoding: modify directly.
  if (IsInline() && !encoding_) {
    if (idx >= taglen_) {
      VLOG(1) << "Offset out of bounds for inline string: " << idx << " >= " << int(taglen_);
      return {false, false};
    }
    u_.inline_str[idx] = val;
    return {true, true};
  }

  // SDS_TTL_TAG raw string without encoding: modify directly.
  if (taglen_ == SDS_TTL_TAG && !encoding_) {
    size_t len = sdslen(u_.sds_ttl.sds_ptr);
    if (idx >= len) {
      return {false, false};
    }
    u_.sds_ttl.sds_ptr[idx] = val;
    return {true, true};
  }

  const bool pending_read = taglen_ == LARGE_STR_TAG && u_.large_str.read_pending;

  // LARGE_STR_TAG raw string without encoding: modify the underlying buffer directly.
  if (taglen_ == LARGE_STR_TAG && !encoding_) {
    if (idx >= u_.large_str.Size()) {
      VLOG(1) << "Offset out of bounds for raw string: " << idx << " >= " << u_.large_str.Size();
      return {false, false};
    }
    if (!pending_read) {
      reinterpret_cast<char*>(u_.large_str.ptr)[idx] = val;
      return {true, true};
    }
  }

  // For ASCII encoded large strings we can modify the underlying buffer directly.
  if (encoding_ && (encoding_ == ASCII1_ENC || encoding_ == ASCII2_ENC) &&
      taglen_ == LARGE_STR_TAG && absl::ascii_isascii(val)) {
    auto* buf = reinterpret_cast<uint8_t*>(u_.large_str.ptr);
    size_t decoded_len = GetStrEncoding().DecodedSize(u_.large_str.Size());
    if (idx >= decoded_len) {
      VLOG(1) << "Offset out of bounds for ASCII encoded string: " << idx << " >= " << decoded_len;
      return {false, false};
    }
    if (!pending_read) {
      detail::ascii_pack_byte(buf, decoded_len, idx, val);
      return {true, true};
    }
  }

  // For other encoded strings, INT_TAG, SMALL_TAG we need to decode, modify, and re-encode.
  string str;
  GetString(&str);
  if (idx >= str.size()) {
    VLOG(1) << "Offset out of bounds: " << idx << " >= " << str.size();
    return {false, false};
  }
  str[idx] = val;
  SetString(str);
  return {true, false};
}

void CompactObj::SetMeta(uint8_t taglen, uint8_t mask, CompactObjType replacement_type) {
  if (!HasAllocated()) {
    memset(u_.inline_str, 0, kInlineLen);
  } else if (is_key_ || !MemoryAccountingEnabled()) {
    // AccountObjectMemory charges key frees separately as OBJ_KEY.
    Free();
  } else {
    const auto old_type = ObjType();
    if (replacement_type == kInvalidCompactObjType)
      replacement_type = TypeForTag(taglen);
    if (old_type != replacement_type) {
      AtomicMemoryScope scope(old_type);
      Free();
    } else {
      Free();
    }
  }
  taglen_ = taglen;
  mask_ = mask;
}

// Frees all resources if owns.
void CompactObj::Free() {
  DCHECK(HasAllocated());

  if (taglen_ >= LIST_TAG && taglen_ <= STREAM_TAG) {
    void* ptr = u_.r_obj.inner_obj();
    unsigned enc = u_.r_obj.encoding();
    DVLOG(1) << "CompactObj::Free collection " << int(taglen_) << " ptr=" << ptr;
    switch (taglen_) {
      case LIST_TAG:
        FreeList(enc, ptr, tl.local_mr);
        break;
      case SET_TAG:
        FreeObjSet(enc, ptr, tl.local_mr);
        break;
      case HASH_TAG:
        FreeObjHash(enc, ptr);
        break;
      case ZSET_TAG:
        FreeObjZset(enc, ptr);
        break;
      case STREAM_TAG:
        FreeObjStream(ptr);
        break;
    }
  } else if (taglen_ == LARGE_STR_TAG) {
    u_.large_str.Free(tl.local_mr);
  } else if (taglen_ == SMALL_TAG) {
    tl.small_str_bytes -= u_.small_str.MallocUsed();
    u_.small_str.Free();
  } else if (taglen_ == JSON_TAG) {
    DVLOG(1) << "Freeing JSON object";
    DeleteMR<JsonType>(u_.json_obj.json_ptr);
  } else if (taglen_ == SBF_TAG) {
    DeleteMR<SBF>(u_.sbf);
  } else if (taglen_ == TOPK_TAG) {
    DeleteMR<TOPK>(u_.topk);
  } else if (taglen_ == CMS_TAG) {
    DeleteMR<CMS>(u_.cms);
  } else if (taglen_ == CUCKOO_FILTER_TAG) {
    DeleteMR<CuckooFilter>(u_.cuckoo_filter);
  } else if (taglen_ == SDS_TTL_TAG) {
    sdsfree(u_.sds_ttl.sds_ptr);
  } else {
    LOG(FATAL) << "Unsupported tag " << int(taglen_);
  }

  memset(u_.inline_str, 0, kInlineLen);
}

size_t CompactObj::MallocUsed(bool slow) const {
  if (!HasAllocated())
    return 0;

  if (taglen_ >= LIST_TAG && taglen_ <= STREAM_TAG) {
    void* ptr = u_.r_obj.inner_obj();
    unsigned enc = u_.r_obj.encoding();
    switch (taglen_) {
      case LIST_TAG:
        if (enc == kEncodingListPack)
          return zmalloc_usable_size(ptr);
        return ((QList*)ptr)->MallocUsed(slow);
      case SET_TAG:
        return MallocUsedSet(enc, ptr);
      case HASH_TAG:
        return MallocUsedHSet(enc, ptr);
      case ZSET_TAG:
        return MallocUsedZSet(enc, ptr);
      case STREAM_TAG:
        return slow ? MallocUsedStream((stream*)ptr) : u_.r_obj.Size();
    }
  }

  if (taglen_ == LARGE_STR_TAG) {
    return u_.large_str.MallocUsed();
  }

  if (taglen_ == JSON_TAG) {
    return u_.json_obj.bytes_used;
  }

  if (taglen_ == SMALL_TAG) {
    return u_.small_str.MallocUsed();
  }

  if (taglen_ == SBF_TAG) {
    return u_.sbf->MallocUsed();
  }

  if (taglen_ == CMS_TAG) {
    return u_.cms->MallocUsed();
  }

  if (taglen_ == SDS_TTL_TAG) {
    return zmalloc_usable_size(sdsAllocPtr(u_.sds_ttl.sds_ptr));
  }

  if (taglen_ == TOPK_TAG) {
    return u_.topk->MallocUsed();
  }

  if (taglen_ == CUCKOO_FILTER_TAG) {
    return u_.cuckoo_filter->MallocUsed();
  }

  LOG(DFATAL) << "should not reach";
  return 0;
}

bool CompactObj::CmpNonInline(std::string_view sv) const {
  DCHECK_GT(taglen_, kInlineLen);
  switch (taglen_) {
    case INT_TAG:
      return absl::AlphaNum(u_.ival).Piece() == sv;
    case LARGE_STR_TAG:
      return u_.large_str.Equal(sv);
    case SMALL_TAG:
      return u_.small_str.Equal(sv);
    case SDS_TTL_TAG:
      return u_.sds_ttl.view() == sv;
    default:
      break;
  }
  return false;
}

bool CompactObj::CmpEncoded(string_view sv) const {
  DCHECK(encoding_);

  // Compare decoded sizes, not packed ones: strings of 8n - 1 and 8n bytes both pack into 7n bytes
  // and only the encoding tells them apart.
  auto size_matches = [&](size_t packed_len) {
    return GetStrEncoding().DecodedSize(packed_len) == sv.size();
  };
  auto cmp_packed = [&](string_view packed) {
    return size_matches(packed.size()) &&
           detail::ascii_compare_packed(to_byte(packed.data()), sv.size(), sv.data());
  };

  if (IsInline())
    return cmp_packed(string_view{u_.inline_str, taglen_});

  if (taglen_ == LARGE_STR_TAG)
    return cmp_packed(u_.large_str.AsView());

  if (taglen_ == SDS_TTL_TAG)
    return cmp_packed(string_view{u_.sds_ttl.sds_ptr, sdslen(u_.sds_ttl.sds_ptr)});

  if (taglen_ == JSON_TAG) {
    return false;  // cannot compare json with string
  }

  if (taglen_ == SMALL_TAG) {
    if (!size_matches(u_.small_str.size()))
      return false;

    // We need to compare an unpacked sv with 2 packed parts.
    // To compare easily ascii with binary we would need to split ascii at 8 bytes boundaries
    // so that we could pack it into complete binary bytes (8 ascii chars produce 7 bytes).
    // I choose a minimal 16 byte prefix:
    // 1. sv must be longer than 16 if we are here (at least 18 actually).
    // 2. 16 chars produce 14 byte blob that should cover the first slice (10 bytes) and 4 bytes
    //    of the second slice.
    // 3. I assume that the first slice is less than 14 bytes which is correct since small string
    //    has only 9-10 bytes in its inline prefix storage.
    DCHECK_GT(sv.size(), 16u);  // we would not be in SMALL_TAG, otherwise.

    auto slice = u_.small_str.Get();
    DCHECK_LT(slice[0].size(), 14u);

    uint8_t tmpbuf[14];
    if (!detail::ascii_try_pack(sv.data(), 16, tmpbuf))
      return false;

    // Compare the first slice.
    if (memcmp(slice[0].data(), tmpbuf, slice[0].size()) != 0)
      return false;

    // Compare the prefix of the second slice.
    size_t pref_len = 14 - slice[0].size();

    if (memcmp(slice[1].data(), tmpbuf + slice[0].size(), pref_len) != 0)
      return false;

    // We verified that the first 16 chars (or 14 bytes) are equal.
    // Lets verify the rest - suffix of the second slice and the suffix of sv.
    return detail::ascii_compare_packed(to_byte(slice[1].data() + pref_len), sv.size() - 16,
                                        sv.data() + 16);
  }
  LOG(FATAL) << "Unsupported tag " << int(taglen_);
  return false;
}

void CompactObj::EncodeString(string_view str) {
  DCHECK_GT(str.size(), kInlineLen);
  DCHECK_EQ(NONE_ENC, encoding_);

  // A string that may fit a SmallString once packed is packed on the stack, a longer one straight
  // into a new LargeString. Binary strings mostly fail within their first chars, so trying those
  // of a longer one on the stack first spares it an allocation that would be thrown away.
  constexpr size_t kProbeLen = 64;
  uint8_t buf[SmallString::kMaxSize];
  static_assert(binpacked_len(kProbeLen) <= sizeof(buf));

  string_view encoded = str;
  size_t encode_len = binpacked_len(str.size());
  bool is_ascii = false;
  detail::LargeString packed{};

  if (is_key_ || absl::GetFlag(FLAGS_string_ascii_encoding)) {
    if (encode_len <= sizeof(buf)) {
      is_ascii = detail::ascii_try_pack(str.data(), str.size(), buf) != 0;
    } else if (detail::ascii_try_pack(str.data(), kProbeLen, buf)) {
      packed.ReserveString(encode_len, tl.local_mr);
      is_ascii =
          detail::ascii_try_pack(str.data(), str.size(), static_cast<uint8_t*>(packed.ptr)) != 0;
      if (is_ascii) {
        packed.sz = encode_len;
        SetMeta(LARGE_STR_TAG, mask_);
        u_.large_str = packed;
      }
    }
  }

  if (is_ascii) {
    size_t rev_len = ascii_len(encode_len);

    if (rev_len == str.size()) {
      encoding_ = ASCII2_ENC;  // str hits its highest bound.
    } else {
      CHECK_EQ(str.size(), rev_len - 1) << "Bad ascii encoding for len " << str.size();
      encoding_ = ASCII1_ENC;  // str is shorter than its highest bound.
    }

    if (encode_len > sizeof(buf))
      return;  // already packed into its LargeString

    encoded = string_view{reinterpret_cast<char*>(buf), encode_len};

    if (encoded.size() <= kInlineLen) {
      SetMeta(encoded.size(), mask_);
      memcpy(u_.inline_str, encoded.data(), encoded.size());

      return;
    }
  }

  DCHECK_GT(encoded.size(), kInlineLen);

  if (SmallString::CanAllocate(encoded.size())) {
    if (taglen_ == SMALL_TAG)
      tl.small_str_bytes -= u_.small_str.MallocUsed();
    else
      SetMeta(SMALL_TAG, mask_);

    tl.small_str_bytes += u_.small_str.Assign(encoded);
    return;
  }

  SetMeta(LARGE_STR_TAG, mask_);
  u_.large_str = packed;
  u_.large_str.SetString(encoded, tl.local_mr);
}

std::array<std::string_view, 2> CompactObj::GetRawString() const {
  DCHECK(!IsExternal());

  if (taglen_ == LARGE_STR_TAG) {
    return {u_.large_str.AsView(), {}};
  }

  if (taglen_ == SMALL_TAG) {
    return u_.small_str.Get();
  }

  if (taglen_ == SDS_TTL_TAG) {
    return {u_.sds_ttl.view(), {}};
  }

  LOG(FATAL) << "Unsupported tag for GetRawString(): " << int(taglen_);
  return {};
}

MemoryResource* CompactObj::memory_resource() {
  return tl.local_mr;
}

string_view CompactObj::SdsTtlString::view() const {
  return string_view{sds_ptr, sdslen(sds_ptr)};
}

bool CompactObj::JsonConsT::DefragIfNeeded(PageUsage* page_usage) {
  const MiMemoryResource* mr = static_cast<MiMemoryResource*>(memory_resource());

  const int64_t before = static_cast<int64_t>(mr->used());
  DCHECK_GE(before, 0) << "Memory usage is more than int64_t max value";

  bool did_defragment = Defragment(*json_ptr, page_usage);

  const int64_t after = static_cast<int64_t>(mr->used());
  DCHECK_GE(after, 0) << "Memory usage is more than int64_t max value";

  if (const int64_t delta = after - before; delta != 0) {
    bytes_used = UpdateSize(bytes_used, delta);
  }

  return did_defragment;
}

constexpr std::pair<CompactObjType, std::string_view> kObjTypeToString[] = {
    {OBJ_STRING, "string"sv},
    {OBJ_LIST, "list"sv},
    {OBJ_SET, "set"sv},
    {OBJ_ZSET, "zset"sv},
    {OBJ_HASH, "hash"sv},
    {OBJ_STREAM, "stream"sv},
    {OBJ_KEY, "key"sv},  // pseudo-type used for memory tracking
    {OBJ_JSON, "ReJSON-RL"sv},
    {OBJ_SBF, "MBbloom--"sv},
    {OBJ_CMS, "CMSk-TYPE"sv},
    {OBJ_TOPK, "TopK-TYPE"sv},
    {OBJ_CUCKOOFILTER, "MBbloomCF"sv}};

std::string_view ObjTypeToString(CompactObjType type) {
  for (auto& p : kObjTypeToString) {
    if (type == p.first) {
      return p.second;
    }
  }

  LOG(DFATAL) << "Unsupported type " << type;
  return "Invalid type"sv;
}

CompactObjType ObjTypeFromString(std::string_view sv) {
  for (auto& p : kObjTypeToString) {
    if (absl::EqualsIgnoreCase(sv, p.second)) {
      return p.first;
    }
  }
  return kInvalidCompactObjType;
}

void CompactKey::SetExpireTime(uint64_t abs_ms) {
  DCHECK(!IsExternal());

  // Already SDS_TTL_TAG — update TTL in place.
  if (taglen_ == SDS_TTL_TAG) {
    u_.sds_ttl.exp_ms = abs_ms;
    return;
  }

  char* new_sds = nullptr;

  if (IsInline()) {
    new_sds = sdsnewlen(u_.inline_str, taglen_);
    // encoding_ preserved as-is.
  } else if (taglen_ == INT_TAG) {
    absl::AlphaNum an(u_.ival);
    new_sds = sdsnewlen(an.data(), an.size());
    encoding_ = NONE_ENC;
  } else if (taglen_ == SMALL_TAG) {
    size_t total = u_.small_str.size();
    new_sds = sdsnewlen(nullptr, total);
    u_.small_str.Get(new_sds);
    tl.small_str_bytes -= u_.small_str.MallocUsed();
    u_.small_str.Free();
  } else if (taglen_ == LARGE_STR_TAG) {
    auto view = u_.large_str.AsView();
    new_sds = sdsnewlen(view.data(), view.size());
    u_.large_str.Free(tl.local_mr);
  } else {
    LOG(FATAL) << "Unexpected tag for SetExpireTime: " << int(taglen_);
  }

  u_.sds_ttl.sds_ptr = new_sds;
  u_.sds_ttl.exp_ms = abs_ms;
  taglen_ = SDS_TTL_TAG;
}

bool CompactKey::ClearExpireTime() {
  if (taglen_ != SDS_TTL_TAG)
    return false;
  DCHECK(!IsExternal());

  string decoded;
  GetString(&decoded);
  SetMeta(0, mask_);
  encoding_ = NONE_ENC;

  SetString(decoded);
  return true;
}

uint64_t CompactKey::GetExpireTime() const {
  if (taglen_ != SDS_TTL_TAG)
    return 0;
  DCHECK(!IsExternal());
  return u_.sds_ttl.exp_ms;
}

size_t CompactObj::StrEncoding::DecodedSize(string_view blob) const {
  return DecodedSize(blob.size());
}

size_t CompactObj::StrEncoding::DecodedSize(size_t blob_size) const {
  switch (enc_) {
    case NONE_ENC:
      return blob_size;
    case ASCII1_ENC:
    case ASCII2_ENC:
      return ascii_len(blob_size) - (enc_ == ASCII1_ENC);
  };
  return 0;
}

size_t CompactObj::StrEncoding::Decode(std::string_view blob, char* dest) const {
  if (blob.empty())
    return 0;
  size_t decoded_len = DecodedSize(blob);
  switch (enc_) {
    case NONE_ENC:
      memcpy(dest, blob.data(), blob.size());
      break;
    case ASCII1_ENC:
    case ASCII2_ENC:
      detail::ascii_unpack_fast(reinterpret_cast<const uint8_t*>(blob.data()), decoded_len, dest);
      break;
  };
  return decoded_len;
}

bool CompactObj::StrEncoding::DecodeByte(std::string_view blob, size_t idx, uint8_t* dest) const {
  if (blob.empty()) {
    return false;
  }
  size_t decoded_len = DecodedSize(blob);
  if (idx >= decoded_len) {
    return false;
  }
  switch (enc_) {
    case NONE_ENC:
      *dest = blob[idx];
      break;
    case ASCII1_ENC:
    case ASCII2_ENC:
      *dest = detail::ascii_unpack_byte(reinterpret_cast<const uint8_t*>(blob.data()), decoded_len,
                                        idx);
      break;
  };
  return true;
}

StringOrView CompactObj::StrEncoding::Decode(std::string_view blob) const {
  switch (enc_) {
    case NONE_ENC:
      return StringOrView::FromView(blob);
    default: {
      string out;
      out.resize(DecodedSize(blob));
      Decode(blob, out.data());
      return StringOrView::FromString(std::move(out));
    }
  }
  return {};
}

/* Create a new stream data structure. */
stream* streamNew() {
  stream* s = (stream*)zmalloc(sizeof(stream));
  s->rax = raxNew();
  s->length = 0;
  s->first_id.ms = 0;
  s->first_id.seq = 0;
  s->last_id.ms = 0;
  s->last_id.seq = 0;
  s->max_deleted_entry_id.seq = 0;
  s->max_deleted_entry_id.ms = 0;
  s->entries_added = 0;
  s->cgroups = NULL; /* Created on demand to save memory when not used. */
  s->getNodeLp = StreamNodeGetLp;
  return s;
}

/* Free a consumer and associated data structures. Note that this function
 * will not reassign the pending messages associated with this consumer
 * nor will delete them from the stream, so when this function is called
 * to delete a consumer, and not when the whole stream is destroyed, the caller
 * should do some work before. */
static void streamFreeConsumer(streamConsumer* sc) {
  raxFree(sc->pel); /* No value free callback: the PEL entries are shared
                       between the consumer and the main stream PEL. */
  sdsfree(sc->name);
  zfree(sc);
}

/* Used for generic free functions. */
static void streamFreeConsumerVoid(void* sc) {
  streamFreeConsumer((streamConsumer*)sc);
}

/* Used for generic free functions. */
static void streamFreeCGVoid(void* cg_) {
  streamCG* cg = (streamCG*)cg_;
  raxFreeWithCallback(cg->pel, zfree);
  raxFreeWithCallback(cg->consumers, streamFreeConsumerVoid);
  zfree(cg);
}

/* Free a stream, including the listpack nodes stored inside the radix tree. */
void freeStream(stream* s) {
  raxFreeWithCallback(s->rax, [](void* p) {
    if (p) {
      StreamNodeObj(p).Free();
    }
  });
  if (s->cgroups)
    raxFreeWithCallback(s->cgroups, streamFreeCGVoid);
  zfree(s);
}

}  // namespace dfly
