// Copyright 2023, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//
#pragma once

#include <absl/container/flat_hash_map.h>

#include <boost/intrusive/list.hpp>
#include <memory>
#include <utility>
#include <vector>

#include "core/dash_internal.h"
#include "core/tiering_types.h"
#include "facade/op_status.h"
#include "io/io.h"  // for io::Result (TODO: replace with nonstd/expected)
#include "server/stats.h"
#include "server/table.h"
#include "server/tiering/common.h"
#include "server/tiering/entry_map.h"
#include "util/fibers/future.h"

namespace dfly {

class DbSlice;

namespace tiering {
enum class PromotionPolicy : uint8_t { kFirstHit, kSecondHit, kNever };

class SmallBins;
struct Decoder;
};  // namespace tiering

struct TieredStorageBase {
  // Min sizes of values taking up full page on their own
  const static size_t kMinOccupancySize = tiering::kPageSize / 2;
  struct StashDescriptor : public tiering::FragmentRef::SerializationDescr {
    StashDescriptor() = default;

    StashDescriptor(const tiering::FragmentRef::SerializationDescr& params)  // NOLINT
        : tiering::FragmentRef::SerializationDescr(params) {
    }

    size_t EstimatedSerializedSize() const;
    size_t Serialize(io::MutableBytes buffer) const;
  };

  struct StashContext {
    DbIndex dbid = 0;
    uint64_t key_expire_ms = 0;  // 0 means no expiry
  };

  template <typename T> using TResult = util::fb2::Future<io::Result<T>>;
};

using BackPressureFuture = std::optional<util::fb2::Future<bool>>;

#ifdef WITH_TIERING

// Manages offloaded values
class TieredStorage : public TieredStorageBase {
  class ShardOpManager;

 public:
  explicit TieredStorage(size_t max_file_size, DbSlice* db_slice);
  ~TieredStorage();  // drop forward declared unique_ptrs

  TieredStorage(TieredStorage&& other) = delete;
  TieredStorage(const TieredStorage& other) = delete;

  std::error_code Open(std::string_view path);
  void Close();

  // Enqueue read external value with generic decoder.
  template <typename D, typename F>
  void Read(tiering::ReadId id, const tiering::DiskSegment& segment, const D& decoder, F&& f,
            tiering::ReadOptions options = {}) {
    // TODO(vlad): untangle endless callback wrapping!
    // Templates don't consider implicit conversions, so explicitly convert to std::function
    auto wrapped_cb = [f = std::forward<F>(f)](io::Result<tiering::Decoder*> res) mutable {
      f(res.transform([](auto* d) { return static_cast<D*>(d); }));
    };
    ReadInternal(id, segment, decoder, wrapped_cb, options);
  }

  // Returns StashDescriptor if a value should be stashed.
  std::optional<StashDescriptor> ShouldStash(const tiering::FragmentRef& fragment_ref,
                                             const StashContext& stash_ctx) const;

  // Stash value identified by (dbid, key), returns optional future for backpressure is not null.
  // if `provide_bp` is set and conditions are met.
  void StashPrimeValue(DbIndex dbid, std::string_view key, const StashDescriptor& blobs,
                       BackPressureFuture* backpressure);

  // Stash partial value identified by pointer.
  void StashPartialValue(tiering::PendingId id, const StashDescriptor& blobs,
                         BackPressureFuture* backpressure);

  // Delete value, must be offloaded (external type)
  void Delete(DbIndex dbid, std::string_view key, tiering::FragmentRef fragment_ref);
  // List node fragments carry no key; per-slot counters cannot follow them.
  void Delete(DbIndex dbid, tiering::FragmentRef fragment_ref);

  // Prepare key to be transferred between databases / renamed.
  // Tiered storage must invalidate all back references to it: values in small bins serializing
  // the key and pending reads referencing the key
  bool PrepareKeyForTransfer(DbIndex dbid, std::string_view key, PrimeValue* pv);

  // Returns true if there is a pending modification for the given segment.
  bool HasModificationPending(tiering::DiskSegment segment) const;

  // Cancel pending stash for the value. Must have HasStashPending() true.
  void CancelStash(tiering::PendingId id, tiering::FragmentRef fragment_ref);

  // Cancel pending load for the value. Must have IsLoadPending() true.
  void CancelLoad(tiering::DiskSegment segment);

  // Run offloading loop until i/o device is loaded or all entries were traversed
  void Heartbeat();

  // Prune cool entries to reach the set memory goal with freed memory
  size_t ReclaimMemory(size_t goal);

  // Returns the primary value, and deletes the cool item as well as its offloaded storage.
  PrimeValue Warmup(DbIndex dbid, std::string_view key, PrimeValue::CoolItem item);

  // Brings an offloaded HASH back into memory so a search index can read its fields. The returned
  // future resolves to false if a disk-resident value could not be read.
  util::fb2::Future<bool> MaterializeForIndexing(DbIndex dbid, std::string_view key,
                                                 PrimeValue* pv);

  TieredStats GetStats() const;

  void UpdateFromFlags();  // Update internal values based on current flag values
  static std::vector<std::string> GetMutableFlagNames();  // Triggers UpdateFromFlags

  bool ShouldOffload() const;  // True if below tiered_offload_threshold

  // In-flight read pressure as a percentage of tiered_max_pending_bytes
  unsigned ReadUsage() const;

  // In-flight write pressure as a percentage of tiered_max_pending_bytes
  unsigned WriteUsage() const;

  // ReadUsage + WriteUsage
  unsigned TotalUsage() const;

  // How much we are above tiered_upload_threshold. Can be negative!
  int64_t UploadBudget() const;
  size_t CoolMemoryUsage() const {
    return stats_.cool_memory_used;
  }

  bool IsClosed() const {
    return is_closed_;
  }

 private:
  void ReadInternal(tiering::ReadId, const tiering::DiskSegment& segment,
                    const tiering::Decoder& decoder,
                    std::function<void(io::Result<tiering::Decoder*>)> cb,
                    tiering::ReadOptions options = {});

  // Whether newly offloaded values should be cooled (added to cool queue) now
  bool ShouldCool(TieringHint hint) const;

  // Moves pv contents to the cool storage and updates pv to point to it.
  void CoolDown(DbIndex db_ind, std::string_view str, const tiering::DiskSegment& segment,
                CompactObj::ExternalRep rep, PrimeValue* pv);

  // Scan small bins for fragmented ones and enqueue for defrag
  void RunDefragScan();

  // Runs offloading and background scans for a single db. Called from Heartbeat per valid db.
  void RunOffloading(DbIndex dbid);

  // Scan prime table buckets for small offloaded values scattered across many disk pages and
  // re-upload fragmented buckets so their values can be re-grouped. Bounded per call by
  // tiered_repack_scan_budget_us. Disabled by default.
  void RunRepackScan(DbIndex dbid);

  PrimeValue TakeCoolValue(tiering::TieredCoolRecord* record);
  tiering::TieredCoolRecord* PopCool();

  detail::DashCursor offloading_cursor_;  // where RunOffloading left off
  detail::DashCursor defrag_cursor_;      // where defrag left off

  // Progress and per-pass accumulators for the background repack scan.
  struct {
    detail::DashCursor cursor;  // where the repack scan left off
    size_t cycle_buckets = 0;   // fragmented buckets seen in the current pass
    size_t cycle_pages = 0;     // disk pages those buckets spread across in the current pass
  } repack_state_;

  // Number of bins the previous defrag scan enqueued. Used to scale the next scan's cpu time-slice.
  unsigned last_defrag_scan_hits_ = 0;

  // Stash operations waiting for completion to throttle
  tiering::EntryMap<::util::fb2::Future<bool>> stash_backpressure_;

  std::unique_ptr<ShardOpManager> op_manager_;
  std::unique_ptr<tiering::SmallBins> bins_;

  using CoolQueue = ::boost::intrusive::list<tiering::TieredCoolRecord>;
  CoolQueue cool_queue_;

  bool is_closed_ = false;

  struct {
    size_t min_value_size;
    bool experimental_cooling;
    size_t max_pending_bytes;
    float offload_threshold;
    float upload_threshold;
    tiering::PromotionPolicy promotion_policy;
    bool experimental_hash_offload;
    bool experimental_list_offload;
    uint32_t repack_scan_budget_us;
    uint32_t repack_max_reads;
    uint32_t repack_acceptable_waste;
    uint32_t min_ttl_to_offload_ms;
    uint32_t offload_scan_budget_us;
    uint32_t defrag_scan_budget_us;
    uint32_t max_pending_defrags;
  } config_;

  mutable struct {
    uint64_t stash_overflow_cnt = 0;
    uint64_t total_deletes = 0;
    uint64_t offloading_usec = 0;
    uint64_t defrag_usec = 0;
    uint64_t offloading_stashes = 0;
    uint64_t offloading_runs = 0;
    uint64_t offloading_visited = 0;
    uint64_t total_clients_throttled = 0;
    size_t cool_memory_used = 0;

    uint64_t total_repacks = 0;
    uint64_t repack_usec = 0;
    float estimated_bin_bucket_fragmentation = 0;
  } stats_;
};

// Read offloaded value. It must be of external string type
void ReadTiered(DbIndex dbid, std::string_view key, const PrimeValue& value,
                std::function<void(io::Result<std::string_view>)> readf, TieredStorage* ts);

// Read offloaded value and apply transformation cb on the read result. Returns future of the
// transformed result.
template <typename T>
TieredStorage::TResult<T> ReadTiered(DbIndex dbid, std::string_view key, const PrimeValue& value,
                                     std::function<T(std::string_view)> cb, TieredStorage* ts) {
  TieredStorage::TResult<T> fut;
  auto read_cb = [fut, cb = std::move(cb)](io::Result<std::string_view> res) mutable {
    fut.Resolve(res.transform([&](std::string_view sv) { return cb(sv); }));
  };
  ReadTiered(dbid, key, value, std::move(read_cb), ts);
  return fut;
}

inline TieredStorage::TResult<std::string> ReadTieredString(DbIndex dbid, std::string_view key,
                                                            const PrimeValue& value,
                                                            TieredStorage* ts) {
  return ReadTiered<std::string>(
      dbid, key, value, [](std::string_view val) { return std::string(val); }, ts);
}

// Read an offloaded top-level value into a detached copy while preserving its type. Usual fetch
// side effects apply.
TieredStorage::TResult<PrimeValue> ReadTieredValue(DbIndex dbid, std::string_view key,
                                                   const PrimeValue& value, TieredStorage* ts);

TieredStorage::TResult<bool> ReadTieredListNode(DbIndex dbid, QList* ql, QList::Node* node,
                                                const tiering::DiskSegment& segment,
                                                TieredStorage* ts);

// Prefetches offloaded list node. This is async and does not block the caller.
// The node's io_pending is set to true until the read completes, and cleared on completion.
void PrefetchTieredListNode(DbIndex dbid, QList* ql, QList::Node* node, TieredStorage* ts);

// Reads offloaded value, and applies modifications on it and return generic result from callback.
// Unlike with immutable Reads - the modified value will be uploaded back to memory.
// This is handled by OpManager when modf completes.
template <typename T>
TieredStorage::TResult<T> ModifyTiered(DbIndex dbid, std::string_view key, const PrimeValue& value,
                                       std::function<T(std::string*)> modf, TieredStorage* ts);

// Stash prime value if it meets criteria. If the value was stashed and `backpressure` is not
// nullptr, assign/set the backpressure future to `*backpressure`.
void StashPrimeValue(DbIndex dbid, std::string_view key, const PrimeKey& pk, PrimeValue* pv,
                     TieredStorage* ts, BackPressureFuture* backpressure);

// Stash list node if it meets criteria.
// Returns true if stash was initiated, false otherwise.
bool StashListNode(DbIndex dbid, QList* ql, QList::Node* node, TieredStorage* ts,
                   BackPressureFuture* backpressure);

#else

class TieredStorage : public TieredStorageBase {
  class ShardOpManager;

 public:
  explicit TieredStorage(size_t max_size, DbSlice* db_slice) {
  }

  TieredStorage(TieredStorage&& other) = delete;
  TieredStorage(const TieredStorage& other) = delete;

  std::error_code Open(std::string_view path) {
    return {};
  }

  void Close() {
  }

  // Read offloaded value. It must be of external type
  void Read(DbIndex dbid, std::string_view key, const PrimeValue& value,
            std::function<void(io::Result<std::string_view>)> readf) {
  }

  template <typename D, typename F>
  void Read(tiering::ReadId id, const tiering::DiskSegment& segment, const D& decoder, F&& f,
            tiering::ReadOptions options = {}) {
  }

  template <typename T>
  TResult<T> Modify(DbIndex dbid, std::string_view key, const PrimeValue& value,
                    std::function<T(std::string*)> modf) {
    return {};
  }

  std::optional<StashDescriptor> ShouldStash(const tiering::FragmentRef& fragment,
                                             const StashContext& stash_ctx) const {
    return {};
  }

  void Stash(DbIndex dbid, std::string_view key, const StashDescriptor& blobs,
             BackPressureFuture* backpressure) {
  }

  void Delete(DbIndex dbid, std::string_view key, tiering::FragmentRef fragment_ref) {
  }

  void Delete(DbIndex dbid, tiering::FragmentRef fragment_ref) {
  }

  bool PrepareKeyForTransfer(DbIndex dbid, std::string_view key, PrimeValue* pv) {
    return true;
  }

  bool HasModificationPending(tiering::DiskSegment segment) const {
    return false;
  }

  size_t ReclaimMemory(size_t goal) {
    return 0;
  }

  unsigned ReadUsage() const {
    return 0;
  }

  unsigned WriteUsage() const {
    return 0;
  }

  unsigned TotalUsage() const {
    return 0;
  }

  size_t CoolMemoryUsage() const {
    return 0;
  }

  void CancelStash(tiering::PendingId id, tiering::FragmentRef fragment_ref) {
  }

  void CancelLoad(tiering::DiskSegment segment) {
  }

  TieredStats GetStats() const {
    return {};
  }

  void Heartbeat() {
  }

  void UpdateFromFlags() {
  }

  static std::vector<std::string> GetMutableFlagNames() {
    return {};
  }

  bool ShouldOffload() const {
    return false;
  }

  int64_t UploadBudget() const {
    return 0;
  }

  PrimeValue Warmup(DbIndex dbid, std::string_view key, PrimeValue::CoolItem item) {
    return PrimeValue{};
  }

  util::fb2::Future<bool> MaterializeForIndexing(DbIndex dbid, std::string_view key,
                                                 PrimeValue* pv) {
    util::fb2::Future<bool> fut;
    fut.Resolve(true);
    return fut;
  }

  bool IsClosed() const {
    return true;
  }
};

template <typename T>
TieredStorage::TResult<T> ReadTiered(DbIndex dbid, std::string_view key, const PrimeValue& value,
                                     std::function<T(std::string_view)> cb, TieredStorage* ts) {
  return {};
}

inline void ReadTiered(DbIndex dbid, std::string_view key, const PrimeValue& value,
                       std::function<void(io::Result<std::string_view>)> readf, TieredStorage* ts) {
}

inline TieredStorage::TResult<std::string> ReadTieredString(DbIndex dbid, std::string_view key,
                                                            const PrimeValue& value,
                                                            TieredStorage* ts) {
  return {};
}

inline TieredStorage::TResult<PrimeValue> ReadTieredValue(DbIndex dbid, std::string_view key,
                                                          const PrimeValue& value,
                                                          TieredStorage* ts) {
  return {};
}

inline TieredStorage::TResult<bool> ReadTieredListNode(DbIndex dbid, QList* ql, QList::Node* node,
                                                       const tiering::DiskSegment& segment,
                                                       TieredStorage* ts) {
  return {};
}

inline void PrefetchTieredListNode(DbIndex dbid, QList* ql, QList::Node* node, TieredStorage* ts) {
}

template <typename T>
TieredStorage::TResult<T> ModifyTiered(DbIndex dbid, std::string_view key, const PrimeValue& value,
                                       std::function<T(std::string*)> modf, TieredStorage* ts) {
  return {};
}

inline void StashPrimeValue(DbIndex dbid, std::string_view key, const PrimeKey& pk, PrimeValue* pv,
                            TieredStorage* ts, BackPressureFuture* backpressure) {
}

inline bool StashListNode(DbIndex dbid, QList* ql, QList::Node* node, TieredStorage* ts,
                          BackPressureFuture* backpressure) {
  return false;
}

#endif  // WITH_TIERING

// Materializes a string value, reading it back from tiered storage if it was offloaded: the
// CompactObj accessors CHECK(!IsExternal()). Blocks the calling fiber while the read is in flight.
inline facade::OpResult<std::string> ReadStringValue(DbIndex dbid, std::string_view key,
                                                     const PrimeValue& pv, TieredStorage* ts) {
  if (!pv.IsExternal())
    return pv.ToString();

  auto res = ReadTieredString(dbid, key, pv, ts).Get();
  if (!res)
    return facade::OpStatus::IO_ERROR;
  return std::move(res).value();
}

// Like ReadStringValue, but borrows an in-memory value; `scratch` backs the view otherwise.
inline facade::OpResult<std::string_view> ReadStringSlice(DbIndex dbid, std::string_view key,
                                                          const PrimeValue& pv, TieredStorage* ts,
                                                          std::string* scratch) {
  if (!pv.IsExternal())
    return pv.GetSlice(scratch);

  auto res = ReadStringValue(dbid, key, pv, ts);
  if (!res)
    return res.status();
  *scratch = std::move(*res);
  return std::string_view{*scratch};
}

}  // namespace dfly
