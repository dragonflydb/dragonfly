// Copyright 2025, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/tiered_storage.h"

#include <mimalloc.h>

#include <array>
#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <variant>

#include "absl/cleanup/cleanup.h"
#include "absl/flags/internal/flag.h"
#include "absl/functional/bind_front.h"
#include "absl/functional/overload.h"
#include "base/flag_utils.h"
#include "base/flags.h"
#include "base/logging.h"
#include "core/detail/listpack_wrap.h"
#include "core/memory_accounting.h"
#include "core/qlist.h"
#include "server/db_slice.h"
#include "server/engine_shard_set.h"
#include "server/search/doc_index.h"
#include "server/server_state.h"
#include "server/snapshot.h"
#include "server/table.h"
#include "server/tiering/common.h"
#include "server/tiering/decoders.h"
#include "server/tiering/external_alloc.h"
#include "server/tiering/op_manager.h"
#include "server/tiering/small_bins.h"
#include "strings/human_readable.h"

extern "C" {
#include "redis/listpack.h"
}

namespace dfly::tiering {

constexpr std::array<std::string_view, 3> kPolicyNames{"first_hit", "second_hit", "never"};

bool AbslParseFlag(std::string_view in, PromotionPolicy* policy, std::string* err) {
  for (size_t i = 0; i < kPolicyNames.size(); ++i) {
    if (in == kPolicyNames[i]) {
      *policy = static_cast<PromotionPolicy>(i);
      return true;
    }
  }
  *err = "Expected first_hit, second_hit or never";
  return false;
}

std::string AbslUnparseFlag(PromotionPolicy policy) {
  return std::string(kPolicyNames[static_cast<size_t>(policy)]);
}

}  // namespace dfly::tiering

using namespace facade;

constexpr size_t kMinOffloadSize = 64;
using AtLeast64 = base::ConstrainedNumericFlagValue<size_t, kMinOffloadSize>;
ABSL_FLAG(AtLeast64, tiered_min_value_size, 64,
          "Minimum size of values eligible for offloading. Must be at least 64");

ABSL_FLAG(bool, tiered_experimental_cooling, true,
          "If true, uses intermediate cooling layer "
          "when offloading values to storage");

ABSL_RETIRED_FLAG(unsigned, tiered_storage_write_depth, 200,
                  "Maximum number of concurrent stash requests issued by background offload. "
                  "Deprecated: prefer tiered_max_pending_bytes.");

ABSL_RETIRED_FLAG(strings::MemoryBytesFlag, tiered_max_pending_stash_bytes, 256_KB,
                  "Deprecated: prefer tiered_max_pending_bytes.");

// 256kb is a realistic limit for moden NVMe drives: in-flight = avg latency * throughput/s
ABSL_FLAG(strings::MemoryBytesFlag, tiered_max_pending_bytes, 256_KB,
          "Cap on the total volume of in-flight bytes to the tiered (disk) device, counting both "
          "reads and writes. Governs stash write backpressure, and throttles background "
          "serialization (snapshot/migration) and defragmentation while the device is overloaded, "
          "so those do not starve client reads.");

ABSL_FLAG(float, tiered_offload_threshold, 0.5,
          "Ratio of free memory (free/max memory) below which offloading starts");

ABSL_FLAG(dfly::tiering::PromotionPolicy, tiered_promotion_policy,
          dfly::tiering::PromotionPolicy::kSecondHit,
          "Promote cold strings to RAM on read (first_hit, second_hit or never).");

ABSL_FLAG(float, tiered_upload_threshold, 0.1,
          "Ratio of free memory (free/max memory) below which uploading stops");

ABSL_FLAG(uint32_t, tiered_repack_scan_budget_us, 0,
          "Base cpu time-slice in microseconds granted to a single background bin-bucket repack "
          "scan, which regroups small offloaded values scattered across disk pages. Set to 0 "
          "(default) to disable repack scans");

ABSL_FLAG(uint32_t, tiered_repack_max_reads, 10,
          "Maximum number of concurrent page reads a single repack scan may issue");

ABSL_FLAG(uint32_t, tiered_repack_acceptable_waste, 2,
          "How many more disk pages than the theoretical minimum a bucket may spread its small "
          "values over before the repack scan regroups it");

ABSL_FLAG(bool, tiered_experimental_hash_support, false, "Experimental hash datatype offloading");

ABSL_FLAG(bool, tiered_experimental_list_support, false, "Experimental list node offloading");

ABSL_FLAG(uint32, tiered_min_ttl_to_offload_ms, 5000,
          "Min remaining TTL in ms for a value to be eligible for offloading");

ABSL_FLAG(uint32, tiered_offload_scan_budget_us, 100,
          "Base cpu time-slice in microseconds granted to a single background offloading scan. "
          "Set to 0 to disable offloading scans");

ABSL_FLAG(uint32, tiered_defrag_scan_budget_us, 2,
          "Base cpu time-slice in microseconds granted to a single background defragmentation "
          "scan. Scales up to 3x this value with the amount of fragmentation found. Set to 0 to "
          "disable defragmentation scans");

ABSL_FLAG(uint32, tiered_max_pending_defrags, 50,
          "Maximum number of concurrent defragmentation read operations");

namespace dfly {

using namespace std;
using namespace util;
using tiering::FragmentRef;
using tiering::KeyRef;
using tiering::TieredCoolRecord;

namespace {

constexpr auto UntrackedScope = BindAtomicScope(kUntrackedMemory);

bool OccupiesWholePages(size_t size) {
  return size >= TieredStorage::kMinOccupancySize;
}

// Stashed bins no longer have bin ids, so this sentinel is used to differentiate from regular reads
constexpr auto kFragmentedBin = tiering::SmallBins::kInvalidBin - 1;

// Called when a value returns to RAM and its disk segment is dropped: the bytes go back to the
// RAM ledger and leave the tiered counters.
void AccountTieredUpload(const FragmentRef& fragment_ref, size_t tiered_len, string_view key,
                         DbTable* db) {
  AccountObjectMemory(key, fragment_ref.ObjType(), fragment_ref.MallocUsed(), db);
  AccountSlotTieredBytes(key, -int64_t(tiered_len), db);
  db->stats.tiered_entries--;
  db->stats.tiered_used_bytes -= tiered_len;
}

tiering::DiskSegment FromCoolItem(const PrimeValue::CoolItem& item) {
  return {item.record->page_index * tiering::kPageSize + item.page_offset, item.serialized_size};
}

string SerializeToString(const TieredStorage::StashDescriptor& blobs) {
  size_t est_size = blobs.EstimatedSerializedSize();
  string s(est_size, 0);
  size_t written = blobs.Serialize({reinterpret_cast<uint8_t*>(s.data()), s.size()});
  s.resize(written);
  return s;
}

}  // anonymous namespace

size_t TieredStorage::StashDescriptor::EstimatedSerializedSize() const {
  return visit(
      absl::Overload{[](const array<string_view, 2>& a) { return a[0].size() + a[1].size(); },
                     [](uint8_t* ptr) {
                       detail::ListpackWrap lw{ptr};
                       return lw.UsedBytes();
                     }},
      blob);
};

size_t TieredStorage::StashDescriptor::Serialize(io::MutableBytes buffer) const {
  DCHECK_LE(EstimatedSerializedSize(), buffer.size());

  switch (rep) {
    case CompactObj::ExternalRep::STRING: {
      auto strs = std::get<std::array<std::string_view, 2>>(blob);
      memcpy(buffer.data(), strs[0].data(), strs[0].size());
      if (!strs[1].empty())
        memcpy(buffer.data() + strs[0].size(), strs[1].data(), strs[1].size());
      return strs[0].size() + strs[1].size();
    }
    case CompactObj::ExternalRep::SERIALIZED_MAP: {
      detail::ListpackWrap lw{std::get<uint8_t*>(blob)};
      size_t bytes = lw.UsedBytes();
      memcpy(buffer.data(), lw.GetPointer(), bytes);
      return bytes;
    }
    case CompactObj::ExternalRep::LIST_NODE: {
      // LIST_NODE uses the string_view pair path (same as STRING).
      auto strs = std::get<std::array<std::string_view, 2>>(blob);
      memcpy(buffer.data(), strs[0].data(), strs[0].size());
      return strs[0].size();
    }
  };
  return 0;
}

class TieredStorage::ShardOpManager : public tiering::OpManager {
  friend class TieredStorage;

 public:
  ShardOpManager(TieredStorage* ts, DbSlice* db_slice, size_t max_size)
      : tiering::OpManager{max_size}, ts_{ts}, db_slice_{*db_slice} {
  }

  // Clear Stash pending flag for entry
  void ClearStashPending(OpManager::KeyRef key) {
    UnblockBackpressure(key, false);
    if (auto pv = Find(key.first, key.second); pv) {
      pv->SetStashPending(false);
      stats_.total_cancels++;
    }
  }

  // Clear stash pending flag for all contained entries of bin
  void ClearStashPending(tiering::SmallBins::BinId id) {
    for (const auto& key : ts_->bins_->ReportStashAborted(id))
      ClearStashPending(key);
  }

  // Clear stash pending flag for list node
  void ClearStashPending(tiering::ListNodeId id) {
    stats_.total_cancels++;
    QList::Node* node = reinterpret_cast<QList::Node*>(std::get<2>(id));
    node->io_pending = 0;
    // If stashing failed we need to decrease offloaded nodes count.
    QList* ql = reinterpret_cast<QList*>(std::get<1>(id));
    ql->AdjustOffloadNodeCount(-1);
  }

  void CancelStash(tiering::KeyRef id, size_t size) {
    UnblockBackpressure(id, false);
    // TODO: Don't recompute size estimate, try-delete bin first
    if (OccupiesWholePages(size)) {
      CancelPending(id);
    } else if (auto bin = ts_->bins_->Delete(id.first, id.second); bin) {
      CancelPending(*bin);
    }
  }

  void CancelStash(tiering::ListNodeId id) {
    QList* ql = reinterpret_cast<QList*>(std::get<1>(id));
    ql->AdjustOffloadNodeCount(-1);
    CancelPending(id);
  }

  DbTableStats* GetDbTableStats(DbIndex dbid) {
    return db_slice_.MutableStats(dbid);
  }

  void DeleteOffloaded(DbIndex dbid, const tiering::DiskSegment& segment);

 private:
  PrimeValue* Find(DbIndex dbid, string_view key) {
    // TODO: Get DbContext for transaction for correct dbid and time
    // Bypass all update and stat mechanisms
    auto it = db_slice_.GetDBTable(dbid)->prime.Find(key);
    return IsValid(it) ? &it->second : nullptr;
  }

  // Load all values from bin by their hashes
  void Defragment(tiering::DiskSegment segment, string_view value);

  void NotifyStashed(const OwnedEntryId& id,
                     const io::Result<tiering::DiskSegment>& segment) override {
    if (!segment) {
      VLOG(1) << "Stash failed " << segment.error().message();
      visit([this](auto id) { ClearStashPending(id); }, id);
    } else {
      visit([this, segment](auto id) { SetExternal(id, *segment); }, id);
    }
  }

  bool NotifyFetched(const OwnedEntryId& id, tiering::DiskSegment segment,
                     tiering::Decoder* decoder, const tiering::ReadOptions& options) override;

  bool NotifyDelete(tiering::DiskSegment segment, bool in_memory) override;

  void EnqueueForDefrag(tiering::DiskSegment segment);

  // If we are low on memory, remove entries from the ColdQueue,
  // and promote their PrimeValues to be fully external.
  void RetireColdEntries(size_t additional_memory);

  // Set value to be an in-memory type again. Update memory stats.
  void Upload(DbIndex dbid, string_view key, string_view value, PrimeValue* pv) {
    DCHECK(!value.empty());
    tiering::BareDecoder decoder;
    decoder.slice = value;
    WithAtomicScope(pv->ObjType(), [&] { decoder.Upload(pv); });
    AccountTieredUpload(*pv, value.size(), key, db_slice_.GetDBTable(dbid));
  }

  // Find entry by key in db_slice and store external segment in place of original value.
  // Update memory stats
  void SetExternal(OpManager::KeyRef key, tiering::DiskSegment segment) {
    UnblockBackpressure(key, true);
    if (auto* pv = Find(key.first, key.second); pv) {
      DbTable* table = db_slice_.GetDBTable(key.first);

      pv->SetStashPending(false);

      // Hits from before the offload must not count as the first disk read
      pv->SetTouched(false);
      table->stats.tiered_entries++;
      table->stats.tiered_used_bytes += segment.length;
      AccountSlotTieredBytes(key.second, segment.length, table);
      stats_.total_stashes++;

      StashDescriptor blobs{FragmentRef{*pv}.GetSerializationDescr()};
      // The value's bytes leave the RAM ledger; a cool copy is tracked by the cool cache only.
      AccountObjectMemory(key.second, pv->ObjType(), -int64_t(pv->MallocUsed()), table);
      if (ts_->ShouldCool(blobs.hint)) {
        RetireColdEntries(pv->MallocUsed());
        ts_->CoolDown(key.first, key.second, segment, blobs.rep, pv);
      } else {
        WithAtomicScope(pv->ObjType(),
                        [&] { pv->SetExternal(segment.offset, segment.length, blobs.rep); });
      }
    } else {
      LOG(DFATAL) << "Should not reach here";
    }
  }

  // Find bin by id and call SetExternal for all contained entries
  void SetExternal(tiering::SmallBins::BinId id, tiering::DiskSegment segment) {
    for (const auto& [sub_dbid, sub_key, sub_segment] : ts_->bins_->ReportStashed(id, segment))
      SetExternal({sub_dbid, sub_key}, sub_segment);
  }

  // Finalize stash for a fragments identified by pointer
  void SetExternal(tiering::ListNodeId id, tiering::DiskSegment segment) {
    DbTable* table = db_slice_.GetDBTable(std::get<0>(id));
    DbTableStats* stats = &table->stats;

    stats->tiered_entries++;
    stats->tiered_used_bytes += segment.length;
    stats_.total_stashes++;

    QList::Node* node = reinterpret_cast<QList::Node*>(std::get<2>(id));
    QList* ql = reinterpret_cast<QList*>(std::get<1>(id));

    node->io_pending = 0;

    // Adjust parent QList node malloc size / number of offloaded nodes.
    ql->AdjustMallocSize(-segment.length);
    ListScope([&] { node->SetExternal(segment.offset, segment.length); });

    AccountSlotTieredBytes(ql->GetKey(), segment.length, table);
    AccountObjectMemory(ql->GetKey(), OBJ_LIST, -int64_t(segment.length), table);
  }

  // If any backpressure (throttling) is active, notify that the operation finished
  void UnblockBackpressure(OpManager::KeyRef id, bool result) {
    if (auto node = ts_->stash_backpressure_.extract(id); !node.empty())
      node.mapped().Resolve(result);
  }

  struct {
    uint64_t total_stashes = 0, total_cancels = 0, total_fetches = 0;
    uint64_t total_defrags = 0;
    uint64_t total_uploads = 0;
    uint32_t pending_defrags = 0;
  } stats_;

  TieredStorage* ts_;
  DbSlice& db_slice_;
};

void TieredStorage::ShardOpManager::Defragment(tiering::DiskSegment segment, string_view page) {
  // Note: Bin could've already been deleted, in that case DeleteBin returns an empty list
  for (auto [dbid, hash, item_segment] : ts_->bins_->DeleteBin(segment, page)) {
    // Search for key with the same hash and value pointing to the same segment.
    // If it still exists, it must correspond to the value stored in this bin
    auto predicate = [item_segment = item_segment](const PrimeKey& key, const PrimeValue& probe) {
      return probe.IsExternal() && tiering::DiskSegment{probe.GetExternalSlice()} == item_segment;
    };
    auto it = db_slice_.GetDBTable(dbid)->prime.FindFirst(hash, predicate);
    if (!IsValid(it))
      continue;

    // TODO: Handle upload and cooling via type dependent decoders

    stats_.total_defrags++;
    string scratch;
    string_view item_key = it->first.GetSlice(&scratch);
    PrimeValue& pv = it->second;
    if (pv.IsCool()) {
      PrimeValue::CoolItem item = pv.GetCool();
      tiering::DiskSegment segment = FromCoolItem(item);

      // We remove it from both cool storage and the offline storage; the value becomes a
      // regular in-memory one, so it returns to the RAM ledger.
      pv = ts_->TakeCoolValue(item.record);
      DbTable* table = db_slice_.GetDBTable(dbid);
      AccountObjectMemory(item_key, pv.ObjType(), pv.MallocUsed(), table);
      AccountSlotTieredBytes(item_key, -int64_t(segment.length), table);
      table->stats.tiered_entries--;
      table->stats.tiered_used_bytes -= segment.length;
    } else {
      // Cut out relevant part of value and restore it to memory
      string_view value = page.substr(item_segment.offset - segment.offset, item_segment.length);
      Upload(dbid, item_key, value, &pv);
    }
  }
}

bool TieredStorage::ShardOpManager::NotifyFetched(const OwnedEntryId& id,
                                                  tiering::DiskSegment segment,
                                                  tiering::Decoder* decoder,
                                                  const tiering::ReadOptions& options) {
  ++stats_.total_fetches;

  if (const auto* i = std::get_if<uintptr_t>(&id); i) {
    if (*i == kFragmentedBin) {  // Generally we read whole bins only for defrag
      auto* bdecoder = static_cast<tiering::BareDecoder*>(decoder);
      Defragment(segment, bdecoder->slice);
      return true;  // delete
    }
  }

  tiering::Decoder::UploadMetrics metrics = decoder->GetMetrics();

  // We must upload the value if it was modified or the caller forces it
  const bool must_upload = metrics.modified || options.force_upload;
  const auto* node_id = std::get_if<tiering::ListNodeId>(&id);

  // Snapshotting causes reads that are not from clients, so ignore request to upload
  // List tiering uploads on it own rules from the ends
  if (!must_upload && !node_id && SliceSnapshot::IsSnaphotInProgress())
    return false;

  // The read was issued either for a list node or for a whole value identified by its key.
  // List nodes are referenced directly by the id and are uploaded on any read, if memory allows.
  // Whole values have to be looked up and are uploaded according to the promotion policy.
  PrimeValue* pv = nullptr;
  if (!node_id) {
    const auto* key = std::get_if<tiering::DbKeyId>(&id);
    pv = key ? Find(key->first, key->second) : nullptr;

    // Sanity check: the value must still be stored in the segment that was read. If it was deleted
    // or overwritten meanwhile, the read is marked as deleting and doesn't reach this function.
    if (!pv || !pv->IsExternal() || segment != pv->GetExternalSlice()) {
      LOG(DFATAL) << "Internal error, should not reach this";
      return false;
    }

    // Decide on promotion before reclaiming any cool memory, so that reads that do not promote
    // the value do not drain the cool queue. Required uploads and bin repacking ignore the policy.
    if (!must_upload && !options.repack) {
      using tiering::PromotionPolicy;
      const auto policy =
          pv->ObjType() == OBJ_STRING ? ts_->config_.promotion_policy : PromotionPolicy::kSecondHit;
      if (policy == PromotionPolicy::kNever)
        return false;

      // Mark the value even if it is promoted right away, so that the next offloading pass spares
      // it, and a hit blocked by low memory is remembered.
      const bool first_hit = !pv->WasTouched();
      pv->SetTouched(true);
      if (first_hit && policy == PromotionPolicy::kSecondHit)
        return false;  // do not promote to RAM
    }
  }

  int64_t needed = int64_t(metrics.estimated_mem_usage);

  // If the value could not fit in RAM even if we evicted every cool entry, do not promote it and
  // keep the cooled queue intact.
  if (!must_upload && ts_->UploadBudget() + int64_t(ts_->CoolMemoryUsage()) <= needed)
    return false;

  // Give way for upload by reducing cooled queue if needed
  constexpr size_t kUploadReclaimMargin = 1_MB;
  if (ts_->UploadBudget() <= needed)
    RetireColdEntries(needed + kUploadReclaimMargin);

  if (!must_upload && ts_->UploadBudget() <= needed)
    return false;

  ++stats_.total_uploads;
  if (node_id) {
    DbIndex db_id = std::get<0>(*node_id);
    QList* ql = reinterpret_cast<QList*>(std::get<1>(*node_id));
    QList::Node* node = reinterpret_cast<QList::Node*>(std::get<2>(*node_id));
    ListScope([&] { decoder->Upload(node); });
    AccountTieredUpload(node, segment.length, ql->GetKey(), db_slice_.GetDBTable(db_id));
  } else {
    const auto& [dbid, key] = std::get<tiering::DbKeyId>(id);
    WithAtomicScope(pv->ObjType(), [&] { decoder->Upload(pv); });
    AccountTieredUpload(*pv, segment.length, key, db_slice_.GetDBTable(dbid));
  }
  return true;
}

bool TieredStorage::ShardOpManager::NotifyDelete(tiering::DiskSegment segment, bool in_memory) {
  DVLOG(2) << "NotifyDelete [" << segment.offset << "," << segment.length << "]";

  if (OccupiesWholePages(segment.length))
    return true;

  auto bin = ts_->bins_->Delete(segment);
  if (bin.empty) {
    return true;
  }

  // If we have memory, upload the page for defrag. It will be reshuffled and offloaded more packed.
  // Otherwise background scans of fragmented bins will discover them
  if (bin.fragmented && ts_->UploadBudget() > 0) {
    // Limit number of IO operations if we need to read from disk (in_memory is false)
    bool underloaded =
        stats_.pending_defrags < ts_->config_.max_pending_defrags && ts_->TotalUsage() < 100;
    if (in_memory || underloaded) {
      EnqueueForDefrag(bin.segment);
    }
  }

  return false;
}

void TieredStorage::ShardOpManager::EnqueueForDefrag(tiering::DiskSegment segment) {
  // Trigger read to signal need for defragmentation. NotifyFetched will handle it on success.
  DVLOG(2) << "Enqueueing bin defragmentation for: " << segment.offset;
  stats_.pending_defrags++;
  Enqueue(
      kFragmentedBin, segment, tiering::BareDecoder{},
      [this](io::Result<tiering::Decoder*> res) { stats_.pending_defrags--; },
      tiering::ReadOptions{.read_only = true});
}

void TieredStorage::ShardOpManager::RetireColdEntries(size_t additional_memory) {
  int64_t budget = ts_->UploadBudget() - additional_memory;
  if (budget > 0)
    return;

  size_t gained = ts_->ReclaimMemory(-budget);
  VLOG(1) << "Upload budget: " << budget << ", gained " << gained;

  // Update memory_budget directly since we know that gained bytes were released.
  // We will overwrite the budget correctly in the next Hearbeat.
  db_slice_.UpdateMemoryParams(gained + db_slice_.memory_budget(), db_slice_.bytes_per_object());
}

void TieredStorage::ShardOpManager::DeleteOffloaded(DbIndex dbid,
                                                    const tiering::DiskSegment& segment) {
  auto* stats = GetDbTableStats(dbid);
  OpManager::DeleteOffloaded(segment);
  stats->tiered_used_bytes -= segment.length;
  stats->tiered_entries--;
}

TieredStorage::TieredStorage(size_t max_size, DbSlice* db_slice)
    : op_manager_{make_unique<ShardOpManager>(this, db_slice, max_size)},
      bins_{make_unique<tiering::SmallBins>()} {
  UpdateFromFlags();
}

TieredStorage::~TieredStorage() {
}

error_code TieredStorage::Open(string_view base_path) {
  // dts - dragonfly tiered storage.
  string path = absl::StrCat(
      base_path, "-", absl::Dec(ProactorBase::me()->GetPoolIndex(), absl::kZeroPad4), ".dts");
  return op_manager_->Open(path);
}

void TieredStorage::Close() {
  is_closed_ = true;
  for (auto& [_, f] : stash_backpressure_)
    f.Resolve(false);
  op_manager_->Close();
}

bool TieredStorage::HasModificationPending(tiering::DiskSegment segment) const {
  return op_manager_->HasModificationPending(segment);
}

void TieredStorage::CancelLoad(tiering::DiskSegment segment) {
  op_manager_->CancelPendingLoad(segment);
}

void TieredStorage::ReadInternal(tiering::ReadId id, const tiering::DiskSegment& segment,
                                 const tiering::Decoder& decoder,
                                 std::function<void(io::Result<tiering::Decoder*>)> cb,
                                 tiering::ReadOptions options) {
  // TODO: improve performance by avoiding one more function wrap
  op_manager_->Enqueue(std::visit([](auto&& value) -> tiering::PendingId { return value; }, id),
                       segment, decoder, std::move(cb), options);
}

void TieredStorage::StashPrimeValue(DbIndex dbid, string_view key, const StashDescriptor& blobs,
                                    BackPressureFuture* backpressure) {
  CHECK(!bins_->IsPending(dbid, key));  // Because has stash pending is false (ShouldStash checks)

  size_t est_size = blobs.EstimatedSerializedSize();
  DCHECK_GT(est_size, 0u);

  tiering::OpManager::PendingId id;
  std::optional<tiering::SmallBins::FilledBin> bin;
  error_code ec;

  if (OccupiesWholePages(est_size)) {  // large enough for own page
    id = KeyRef(dbid, key);
    auto serialize = absl::bind_front(&StashDescriptor::Serialize, &blobs);
    ec = op_manager_->PrepareAndStash(id, est_size, serialize);
  } else if (bin = bins_->Stash(dbid, key, SerializeToString(blobs)); bin) {
    id = bin->id;
    auto serialize = absl::bind_front(&tiering::SmallBins::SerializeBin, bins_.get(), &*bin);
    ec = op_manager_->PrepareAndStash(id, 4_KB, serialize);
  } else {
    return;  // added to bin, no operations pending
  }

  // Set stash pending to false on single value or whole bin
  if (ec) {
    // file_too_large if we reached the limits of the storage,
    // operation_would_block if we need to wait for a file to grow.
    bool to_log = ec != errc::file_too_large && ec != errc::operation_would_block &&
                  ec != errc::operation_in_progress;
    LOG_IF(ERROR, to_log) << "Stash failed: " << ec.message();
    if (bin) {
      // The bin filled up but PrepareAndStash failed before serializing it, so SmallBins never
      // tracked it as pending. Recover its keys directly to clear their stash-pending flags.
      for (const auto& bin_key : bins_->ReportStashFailed(std::move(*bin)))
        op_manager_->ClearStashPending(bin_key);
    } else {
      visit([this](auto id) { op_manager_->ClearStashPending(id); }, id);
    }
    return;
  }

  // Throttle if we're low on memory and the device is at its pressure cap
  // TODO: possibly change to TotalUsage() to give reads priority
  if (backpressure && ShouldOffload() && WriteUsage() >= 100) {
    stats_.total_clients_throttled++;
    *backpressure = stash_backpressure_[{dbid, string{key}}];
  }
}

void TieredStorage::Delete(DbIndex dbid, std::string_view key, FragmentRef fragment_ref) {
  AccountSlotTieredBytes(key, -int64_t(fragment_ref.GetExternalSlice().second),
                         op_manager_->db_slice_.GetDBTable(dbid));
  Delete(dbid, fragment_ref);
}

void TieredStorage::Delete(DbIndex dbid, FragmentRef fragment_ref) {
  DCHECK(!is_closed_);
  DCHECK(!fragment_ref.HasStashPending());
  ++stats_.total_deletes;

  tiering::DiskSegment segment = fragment_ref.GetExternalSlice();
  if (auto* cool = fragment_ref.GetCoolRecord(); cool) {
    // With experimental hash support a cool record may hold a hash, not only a string.
    WithAtomicScope(cool->value.ObjType(), [&] { TakeCoolValue(cool); });
  }
  fragment_ref.ClearOffloaded();
  op_manager_->DeleteOffloaded(dbid, segment);
}

bool TieredStorage::PrepareKeyForTransfer(DbIndex dbid, string_view key, PrimeValue* pv) {
  if (!pv->IsExternal())
    return true;

  DCHECK(!pv->IsCool());  // FindMutableInternal warms cooled values up

  tiering::DiskSegment segment = pv->GetExternalSlice();
  util::fb2::Future<bool> done;
  auto cb = [done](auto res) mutable { done.Resolve(res.has_value()); };

  // Force upload value with bare decoder. Ensure:
  // 1. No small bins endoded keys back reference the key
  // 2. No pending reads back reference the key
  Read(KeyRef{dbid, key}, segment, tiering::BareDecoder{}, std::move(cb),
       tiering::ReadOptions{.read_only = false, .force_upload = true});
  return done.Get();
}

void TieredStorage::CancelStash(tiering::PendingId id, tiering::FragmentRef fragment_ref) {
  DCHECK(fragment_ref.HasStashPending());
  DCHECK(std::holds_alternative<KeyRef>(id) || std::holds_alternative<tiering::ListNodeId>(id));
  std::visit(absl::Overload{[&fragment_ref, this](KeyRef id) {
                              StashDescriptor blobs{fragment_ref.GetSerializationDescr()};
                              op_manager_->CancelStash(id, blobs.EstimatedSerializedSize());
                            },
                            [this](tiering::ListNodeId id) { op_manager_->CancelStash(id); },
                            // Make variant exhaustive, but we should never call with this type.
                            [](uintptr_t) { LOG(DFATAL) << "Invalid id type for CancelStash"; }},
             id);
  fragment_ref.SetStashPending(false);
}

TieredStats TieredStorage::GetStats() const {
  TieredStats stats{};

  {  // ShardOpManager stats
    auto shard_stats = op_manager_->stats_;
    stats.total_fetches = shard_stats.total_fetches;
    stats.total_stashes = shard_stats.total_stashes;
    stats.total_cancels = shard_stats.total_cancels;
    stats.total_defrags = shard_stats.total_defrags;
    stats.total_uploads = shard_stats.total_uploads;
  }

  {  // OpManager stats
    tiering::OpManager::Stats op_stats = op_manager_->GetStats();
    stats.pending_read_cnt = op_stats.pending_read_cnt;
    stats.pending_stash_cnt = op_stats.pending_stash_cnt;
    stats.pending_read_bytes = op_stats.disk_stats.pending_read_bytes;
    stats.allocated_bytes = op_stats.disk_stats.allocated_bytes;
    stats.capacity_bytes = op_stats.disk_stats.capacity_bytes;
    stats.alloc_segment_bytes = op_stats.disk_stats.segment_bytes;
    stats.alloc_large_bytes = op_stats.disk_stats.large_allocated_bytes;
    stats.alloc_free_extent_bytes = op_stats.disk_stats.free_extent_bytes;
    stats.pending_stash_bytes = op_stats.disk_stats.pending_stash_bytes;
    stats.total_heap_buf_allocs = op_stats.disk_stats.heap_buf_alloc_count;
    stats.total_registered_buf_allocs = op_stats.disk_stats.registered_buf_alloc_count;
    stats.total_grow_limit_hits = op_stats.disk_stats.grow_limit_hits;
    stats.total_failed_grows = op_stats.disk_stats.grow_failures;
    if (op_stats.disk_stats.max_file_size > 0) {
      stats.max_shard_file_utilization =
          float(op_stats.disk_stats.allocated_bytes) / op_stats.disk_stats.max_file_size;
    }
  }

  {  // SmallBins stats
    tiering::SmallBins::Stats bins_stats = bins_->GetStats();
    stats.small_bins_cnt = bins_stats.stashed_bins_cnt;
    stats.small_bins_entries_cnt = bins_stats.stashed_entries_cnt;
    stats.small_bins_entries_bytes = bins_stats.stashed_entries_bytes;
    stats.small_bins_filling_bytes = bins_stats.current_bin_bytes;
    stats.small_bins_filling_entries_cnt = bins_stats.current_entries_cnt;
  }

  {  // Own stats
    stats.total_deletes = stats_.total_deletes;
    stats.total_stash_overflows = stats_.stash_overflow_cnt;
    stats.cold_storage_bytes = stats_.cool_memory_used;
    stats.total_offloading_usec = stats_.offloading_usec;
    stats.total_defrag_usec = stats_.defrag_usec;
    stats.total_offloading_stashes = stats_.offloading_stashes;
    stats.total_offloading_runs = stats_.offloading_runs;
    stats.total_offloading_visited = stats_.offloading_visited;
    stats.total_repacks = stats_.total_repacks;
    stats.total_repack_usec = stats_.repack_usec;
    stats.estimated_bin_bucket_fragmentation = stats_.estimated_bin_bucket_fragmentation;
    stats.clients_throttled = stash_backpressure_.size();
    stats.total_clients_throttled = stats_.total_clients_throttled;
    stats.max_pending_bytes = config_.max_pending_bytes;
  }
  return stats;
}

unsigned TieredStorage::ReadUsage() const {
  uint64_t cap = config_.max_pending_bytes;
  if (cap == 0)
    return 0;
  return static_cast<unsigned>(op_manager_->GetStats().disk_stats.pending_read_bytes * 100 / cap);
}

unsigned TieredStorage::WriteUsage() const {
  uint64_t cap = config_.max_pending_bytes;
  if (cap == 0)
    return 0;
  return static_cast<unsigned>(op_manager_->GetStats().disk_stats.pending_stash_bytes * 100 / cap);
}

unsigned TieredStorage::TotalUsage() const {
  return ReadUsage() + WriteUsage();
}

void TieredStorage::UpdateFromFlags() {
  config_ = {
      .min_value_size = absl::GetFlag(FLAGS_tiered_min_value_size),
      .experimental_cooling = absl::GetFlag(FLAGS_tiered_experimental_cooling),
      .max_pending_bytes = absl::GetFlag(FLAGS_tiered_max_pending_bytes),
      .offload_threshold = absl::GetFlag(FLAGS_tiered_offload_threshold),
      .upload_threshold = absl::GetFlag(FLAGS_tiered_upload_threshold),
      .promotion_policy = absl::GetFlag(FLAGS_tiered_promotion_policy),
      .experimental_hash_offload = absl::GetFlag(FLAGS_tiered_experimental_hash_support),
      .experimental_list_offload = absl::GetFlag(FLAGS_tiered_experimental_list_support),
      .repack_scan_budget_us = absl::GetFlag(FLAGS_tiered_repack_scan_budget_us),
      .repack_max_reads = absl::GetFlag(FLAGS_tiered_repack_max_reads),
      .repack_acceptable_waste = absl::GetFlag(FLAGS_tiered_repack_acceptable_waste),
      .min_ttl_to_offload_ms = absl::GetFlag(FLAGS_tiered_min_ttl_to_offload_ms),
      .offload_scan_budget_us = absl::GetFlag(FLAGS_tiered_offload_scan_budget_us),
      .defrag_scan_budget_us = absl::GetFlag(FLAGS_tiered_defrag_scan_budget_us),
      .max_pending_defrags = absl::GetFlag(FLAGS_tiered_max_pending_defrags),
  };

  LOG_IF(WARNING, config_.upload_threshold > config_.offload_threshold)
      << "tiered_upload_threshold should be less than tiered_offload_threshold to maximize cache "
         "and defragmentation effectiveness";
}

std::vector<std::string> TieredStorage::GetMutableFlagNames() {
  return base::GetFlagNames(
      FLAGS_tiered_min_value_size, FLAGS_tiered_experimental_cooling,
      FLAGS_tiered_max_pending_bytes, FLAGS_tiered_offload_threshold, FLAGS_tiered_upload_threshold,
      FLAGS_tiered_promotion_policy, FLAGS_tiered_experimental_hash_support,
      FLAGS_tiered_experimental_list_support, FLAGS_tiered_repack_scan_budget_us,
      FLAGS_tiered_repack_max_reads, FLAGS_tiered_repack_acceptable_waste,
      FLAGS_tiered_min_ttl_to_offload_ms, FLAGS_tiered_offload_scan_budget_us,
      FLAGS_tiered_defrag_scan_budget_us, FLAGS_tiered_max_pending_defrags);
}

bool TieredStorage::ShouldOffload() const {
  // Cool values can be dropped, so count as free as well
  int64_t actual_free = op_manager_->db_slice_.memory_budget() + int64_t(CoolMemoryUsage());
  int64_t target_free = double(config_.offload_threshold) *
                        max_memory_limit.load(memory_order_relaxed) / shard_set->size();
  return actual_free < target_free;
}

int64_t TieredStorage::UploadBudget() const {
  int64_t free_memory = op_manager_->db_slice_.memory_budget();
  int64_t per_shard = max_memory_limit.load(memory_order_relaxed) / shard_set->size();
  return free_memory - double(config_.upload_threshold) * per_shard;
}

void TieredStorage::Heartbeat() {
  DbSlice& db_slice = op_manager_->db_slice_;

  if (config_.repack_scan_budget_us) {
    for (unsigned i = 0; i < db_slice.db_array_size(); ++i) {
      if (db_slice.IsDbValid(i))
        RunRepackScan(i);
    }
  }

  // Writes are rejected above the memory limit even if it can be met by dropping cool values
  if (int64_t budget = db_slice.memory_budget(); budget < 0) {
    size_t gained = ReclaimMemory(-budget);
    db_slice.UpdateMemoryParams(budget + int64_t(gained), db_slice.bytes_per_object());
  }

  if (!ShouldOffload())
    return;

  VLOG(1) << "Running offloading, memory=" << db_slice.memory_budget()
          << ", cool memory: " << CoolMemoryUsage();

  for (unsigned i = 0; i < db_slice.db_array_size(); ++i) {
    if (db_slice.IsDbValid(i))
      RunOffloading(i);
  }
}

void TieredStorage::RunOffloading(DbIndex dbid) {
  if (SliceSnapshot::IsSnaphotInProgress())
    return;

  // Takes up a small bounded amount of time and is best done before offloading (to be picked up)
  RunDefragScan();

  if (config_.offload_scan_budget_us == 0 || !op_manager_->CanOffload())
    return;

  const bool low_memory = UploadBudget() + int64_t(CoolMemoryUsage()) <= 0;

  string tmp;
  auto cb = [this, dbid, low_memory, &tmp](PrimeIterator it) mutable {
    stats_.offloading_visited++;
    auto blobs = ShouldStash(
        it->second, StashContext{.dbid = dbid, .key_expire_ms = it->first.GetExpireTime()});
    if (blobs) {
      // Give values that were accessed since the previous pass a second chance, unless memory is so
      // low that uploads are blocked as well. Otherwise a fully hot dataset would never shrink.
      if (it->second.WasTouched() && !low_memory) {
        it->second.SetTouched(false);
      } else {
        stats_.offloading_stashes++;
        it->second.SetStashPending(true);
        StashPrimeValue(dbid, it->first.GetSlice(&tmp), *blobs, nullptr);
      }
    }
  };

  PrimeTable& table = op_manager_->db_slice_.GetDBTable(dbid)->prime;

  stats_.offloading_runs++;
  const auto start_cycles = base::CycleClock::Now();

  // Loop over entry with time and max stash budget.
  uint64_t cycles = 0;
  do {
    // Ignore ReadUsage() as we potentially running out of memory - writes are more important now
    if (WriteUsage() >= 100)
      break;

    offloading_cursor_ = table.TraverseBySegmentOrder(offloading_cursor_, cb);

    // TODO: yield as background fiber to perform more work on idle
    // Limit allowed cpu-timeslice
    cycles = base::CycleClock::Now() - start_cycles;
    if (base::CycleClock::ToUsec(cycles) >= config_.offload_scan_budget_us)
      break;
  } while (offloading_cursor_ && op_manager_->CanOffload());

  stats_.offloading_usec += base::CycleClock::ToUsec(cycles);
}

void TieredStorage::RunDefragScan() {
  // Scale the cpu time-slice with the backlog found by the previous scan, up to 3x the base
  // budget: sleepy on a stale table, more aggressive while there's fragmentation to clear.
  const uint64_t time_budget_us =
      config_.defrag_scan_budget_us * std::min<uint64_t>(1 + last_defrag_scan_hits_, 3);
  if (time_budget_us == 0)
    return;

  // Skip the scan while the device is overloaded so defrag reads don't starve client reads.
  if (TotalUsage() >= 100)
    return;

  const auto start_cycles = base::CycleClock::Now();

  unsigned hits = 0;
  auto cb = [this, &hits](size_t offset) {
    tiering::DiskSegment segment{offset, tiering::kPageSize};
    if (!op_manager_->HasReadPending(kFragmentedBin, segment)) {
      op_manager_->EnqueueForDefrag({offset, tiering::kPageSize});
      ++hits;
    }
  };

  uint64_t cycles = 0;
  do {
    if (UploadBudget() <= 0)
      break;

    if (op_manager_->stats_.pending_defrags >= config_.max_pending_defrags)
      break;

    defrag_cursor_ = bins_->TraverseFragmented(defrag_cursor_, cb);

    // TODO: yield as background fiber to perform more work on idle
    // Limit allowed cpu-timeslice
    cycles = base::CycleClock::Now() - start_cycles;
    if (base::CycleClock::ToUsec(cycles) >= time_budget_us)
      break;
  } while (defrag_cursor_);

  stats_.defrag_usec += base::CycleClock::ToUsec(cycles);
  last_defrag_scan_hits_ = hits;
}

void TieredStorage::RunRepackScan(DbIndex dbid) {
  // Only run when explicitly enabled and there are small values stashed on disk to regroup.
  if (config_.repack_scan_budget_us == 0 || bins_->GetStats().stashed_bins_cnt == 0)
    return;

  if (SliceSnapshot::IsSnaphotInProgress())
    return;

  PrimeTable& table = op_manager_->db_slice_.GetDBTable(dbid)->prime;
  const auto start_cycles = base::CycleClock::Now();

  size_t issued_reads = 0;

  // With negative upload budget we only recalculate the fragmentation estimate and issue no reads.
  if (UploadBudget() < 0)
    issued_reads = config_.repack_max_reads + 1;

  auto cb = [&](PrimeTable::bucket_iterator it) {
    size_t total_size = 0;
    std::vector<size_t> pages;

    auto it2 = it;
    for (it2.AdvanceIfNotOccupied(); !it2.is_done(); ++it2) {
      PrimeValue& pv = it2->second;
      if (!pv.IsExternal() || pv.IsCool())
        continue;

      tiering::DiskSegment segment{pv.GetExternalSlice()};
      if (OccupiesWholePages(segment.length))
        continue;

      total_size += segment.length;
      size_t page = segment.ContainingPages().offset;
      if (std::find(pages.begin(), pages.end(), page) == pages.end())
        pages.push_back(page);
    }

    if (pages.empty())
      return;

    repack_state_.cycle_buckets++;
    repack_state_.cycle_pages += pages.size();

    // Skip buckets already within the acceptable page-waste bound above the theoretical minimum.
    size_t min_required = total_size / tiering::kPageSize + 1;
    if (pages.size() <= min_required + config_.repack_acceptable_waste)
      return;

    if (issued_reads >= config_.repack_max_reads)
      return;

    stats_.total_repacks++;

    std::string scratch;
    for (it.AdvanceIfNotOccupied(); !it.is_done(); ++it) {
      PrimeValue& pv = it->second;
      if (!pv.IsExternal() || pv.IsCool())
        continue;
      tiering::DiskSegment segment{pv.GetExternalSlice()};
      if (OccupiesWholePages(segment.length))
        continue;

      if (op_manager_->HasModificationPending(segment))
        continue;

      string_view key = it->first.GetSlice(&scratch);
      Read(
          tiering::KeyRef{dbid, key}, segment, tiering::StringDecoder{pv},
          [](io::Result<tiering::StringDecoder*>) {}, tiering::ReadOptions{.repack = true});
    }
    issued_reads += pages.size();
  };

  // TraverseBuckets advances the cursor monotonically each call (visiting a bounded number of
  // buckets and returning an end-cursor once the whole table is covered), so the clock budget
  // alone bounds the scan.
  uint64_t cycles = 0;
  do {
    repack_state_.cursor = table.TraverseBuckets(repack_state_.cursor, cb);
    cycles = base::CycleClock::Now() - start_cycles;
    if (base::CycleClock::ToUsec(cycles) >= config_.repack_scan_budget_us)
      break;
  } while (repack_state_.cursor);

  stats_.repack_usec += base::CycleClock::ToUsec(cycles);

  if (!repack_state_.cursor) {  // completed a full pass over the table
    if (repack_state_.cycle_buckets > 0) {
      stats_.estimated_bin_bucket_fragmentation =
          float(repack_state_.cycle_pages) / float(repack_state_.cycle_buckets);
    }
    repack_state_.cycle_buckets = 0;
    repack_state_.cycle_pages = 0;
  }
}

size_t TieredStorage::ReclaimMemory(size_t goal) {
  size_t gained = 0;
  do {
    size_t memory_before = stats_.cool_memory_used;
    TieredCoolRecord* record = PopCool();
    if (record == nullptr)  // nothing to pull anymore
      break;

    gained += memory_before - stats_.cool_memory_used;

    // Find the entry that points to the cool item and externalize it.
    auto predicate = [record](const PrimeKey& key, const PrimeValue& probe) {
      return probe.IsExternal() && probe.IsCool() && probe.GetCool().record == record;
    };

    PrimeIterator it = op_manager_->db_slice_.GetDBTable(record->db_index)
                           ->prime.FindFirst(record->key_hash, predicate);
    CHECK(IsValid(it));
    PrimeValue& pv = it->second;

    // Now the item is only in storage. Its bytes already left the legacy RAM ledger at cool-down.
    tiering::DiskSegment segment = FromCoolItem(pv.GetCool());
    pv.Freeze(segment.offset, segment.length);

    // Charge the payload free to its object type and the record free to internal memory.
    WithAtomicScope(record->value.ObjType(), [&] { record->value.Reset(); });
    UntrackedScope([&] { CompactObj::DeleteMR<TieredCoolRecord>(record); });
  } while (gained < goal);

  return gained;
}

auto TieredStorage::ShouldStash(const tiering::FragmentRef& fragment_ref,
                                const StashContext& stash_ctx) const
    -> std::optional<StashDescriptor> {
  // Check value state
  if (fragment_ref.IsOffloaded() || fragment_ref.HasStashPending())
    return nullopt;

  const bool should_offload = ShouldOffload();

  if (!should_offload && stash_ctx.key_expire_ms > 0 && config_.min_ttl_to_offload_ms > 0) {
    if (stash_ctx.key_expire_ms <= GetCurrentTimeMs() + config_.min_ttl_to_offload_ms) {
      return nullopt;
    }
  }

  // For now, hash offloading is conditional
  if (fragment_ref.ObjType() == OBJ_HASH && !config_.experimental_hash_offload)
    return nullopt;

  // Prevent new database 0 HASH stashes while an index exists. The index builder materializes
  // matching values that were already external when the index was created.
  auto* search_indices = op_manager_->db_slice_.shard_owner()->search_indices();
  if (stash_ctx.dbid == 0 && fragment_ref.ObjType() == OBJ_HASH && search_indices &&
      search_indices->HasHashIndexes()) {
    return nullopt;
  }

  // For now, list node offloading is conditional
  if (fragment_ref.ObjType() == OBJ_LIST && !config_.experimental_list_offload)
    return nullopt;

  // Estimate value size
  StashDescriptor blobs{fragment_ref.GetSerializationDescr()};
  size_t estimated_size = blobs.EstimatedSerializedSize();
  size_t min_size = blobs.hint == TieringHint::kDefault ? config_.min_value_size : kMinOffloadSize;
  if (estimated_size < min_size)
    return nullopt;

  // If the fragment is list node we offload only if it occupies whole page.
  if (fragment_ref.ObjType() == OBJ_LIST && !OccupiesWholePages(estimated_size))
    return nullopt;

  // Track if we oversaturate disk (backpressure fails to stop clients, possibly many new).
  const auto& disk_stats = op_manager_->GetStats().disk_stats;
  if (WriteUsage() >= 200) {
    ++stats_.stash_overflow_cnt;
    // Discard the write if we don't require offloading to not oversaturate the disk
    if (!should_offload)
      return std::nullopt;
  }

  // An exact fit in the existing file needs no extra page for growth.
  const size_t block_size = tiering::ExternalAllocator::GoodSize(estimated_size);
  if (disk_stats.allocated_bytes + block_size <= disk_stats.max_file_size)
    return blobs;
  return nullopt;
}

bool TieredStorage::ShouldCool(TieringHint hint) const {
  // Don't cool while loading lots of values into memory as those are not client writes
  bool cool =
      hint == TieringHint::kDefault ? config_.experimental_cooling : hint == TieringHint::kCool;
  return cool && ServerState::tlocal()->gstate() != GlobalState::LOADING;
}

void TieredStorage::CoolDown(DbIndex db_ind, std::string_view str,
                             const tiering::DiskSegment& segment, CompactObj::ExternalRep rep,
                             PrimeValue* pv) {
  auto* record = UntrackedScope([] { return CompactObj::AllocateMR<TieredCoolRecord>(); });
  cool_queue_.push_front(*record);
  stats_.cool_memory_used += (sizeof(TieredCoolRecord) + pv->MallocUsed());

  record->key_hash = CompactObj::HashCode(str);
  record->db_index = db_ind;
  record->page_index = segment.offset / tiering::kPageSize;
  record->value = std::move(*pv);

  pv->SetCool(segment.offset, segment.length, rep, record);
}

PrimeValue TieredStorage::Warmup(DbIndex dbid, std::string_view key, PrimeValue::CoolItem item) {
  tiering::DiskSegment segment = FromCoolItem(item);

  // We remove it from both cool storage and the offline storage. The value returns to RAM,
  // so it returns to the RAM ledger as well.
  PrimeValue hot = TakeCoolValue(item.record);
  DbTable* table = op_manager_->db_slice_.GetDBTable(dbid);
  AccountObjectMemory(key, hot.ObjType(), hot.MallocUsed(), table);
  AccountSlotTieredBytes(key, -int64_t(segment.length), table);
  op_manager_->DeleteOffloaded(dbid, segment);
  return hot;
}

util::fb2::Future<bool> TieredStorage::MaterializeForIndexing(DbIndex dbid, string_view key,
                                                              PrimeValue* pv) {
  util::fb2::Future<bool> fut;
  if (!pv->IsExternal()) {
    fut.Resolve(true);
    return fut;
  }

  // A cool value still has its in-memory copy, so bringing it back does not suspend.
  if (pv->IsCool()) {
    *pv = Warmup(dbid, key, pv->GetCool());
    fut.Resolve(true);
    return fut;
  }

  // HASH is the only indexable type that can be offloaded.
  if (pv->GetExternalRep() != CompactObj::ExternalRep::SERIALIZED_MAP) {
    LOG(DFATAL) << "Unexpected representation for an indexed value";
    fut.Resolve(false);
    return fut;
  }

  // Taking a mutable copy marks the decoder as modified. The normal modified-read path then
  // uploads the value and releases its disk segment regardless of the current upload budget.
  Read(
      KeyRef{dbid, key}, pv->GetExternalSlice(), tiering::ListpackMapDecoder{},
      [fut](io::Result<tiering::ListpackMapDecoder*> res) mutable {
        if (res)
          HashScope([&] { (*res)->GetMutable(); });
        fut.Resolve(res.has_value());
      },
      tiering::ReadOptions{.read_only = false});
  return fut;
}

PrimeValue TieredStorage::TakeCoolValue(TieredCoolRecord* record) {
  auto it = CoolQueue::s_iterator_to(*record);
  cool_queue_.erase(it);

  PrimeValue hot{std::move(record->value)};
  stats_.cool_memory_used -= (sizeof(TieredCoolRecord) + hot.MallocUsed());
  UntrackedScope([&] { CompactObj::DeleteMR<TieredCoolRecord>(record); });
  return hot;
}

TieredCoolRecord* TieredStorage::PopCool() {
  if (cool_queue_.empty())
    return nullptr;

  TieredCoolRecord& res = cool_queue_.back();
  cool_queue_.pop_back();
  stats_.cool_memory_used -= (sizeof(TieredCoolRecord) + res.value.MallocUsed());
  return &res;
}

void StashPrimeValue(DbIndex dbid, std::string_view key, const PrimeKey& pk, PrimeValue* pv,
                     TieredStorage* ts, BackPressureFuture* backpressure) {
  if (auto blobs = ts->ShouldStash(
          *pv, TieredStorage::StashContext{.dbid = dbid, .key_expire_ms = pk.GetExpireTime()});
      blobs) {
    pv->SetStashPending(true);
    ts->StashPrimeValue(dbid, key, *blobs, backpressure);
  }
}

bool StashListNode(DbIndex dbid, QList* ql, QList::Node* node, TieredStorage* ts,
                   BackPressureFuture* backpressure) {
  if (auto blobs = ts->ShouldStash(*node, {.dbid = dbid}); blobs) {
    // Increment before stashing; decremented on failure in `ClearStashPending`
    ql->AdjustOffloadNodeCount(1);
    node->io_pending = 1;
    ts->StashPartialValue(tiering::ListNodeId{dbid, ql, node}, *blobs, backpressure);
    return true;
  }
  return false;
}

void TieredStorage::StashPartialValue(tiering::PendingId id, const StashDescriptor& blobs,
                                      BackPressureFuture* backpressure) {
  size_t est_size = blobs.EstimatedSerializedSize();
  DCHECK_GT(est_size, 0u);

  auto serialize = absl::bind_front(&StashDescriptor::Serialize, &blobs);

  error_code ec = op_manager_->PrepareAndStash(id, est_size, serialize);
  if (ec) {
    bool to_log = ec != errc::file_too_large && ec != errc::operation_would_block &&
                  ec != errc::operation_in_progress;
    LOG_IF(ERROR, to_log) << "Node stash failed: " << ec.message();
    std::visit([this](const auto& value) { op_manager_->ClearStashPending(value); }, id);
  }
}

void ReadTiered(DbIndex dbid, std::string_view key, const PrimeValue& value,
                function<void(io::Result<string_view>)> readf, TieredStorage* ts) {
  if (!value.IsExternal() || value.GetExternalRep() != CompactObj::ExternalRep::STRING) {
    readf(nonstd::make_unexpected(make_error_code(errc::invalid_argument)));
    return;
  }

  auto cb = [readf = std::move(readf)](io::Result<tiering::StringDecoder*> res) mutable {
    readf(res.transform([](tiering::StringDecoder* d) { return d->GetView(); }));
  };
  ts->Read(KeyRef{dbid, key}, value.GetExternalSlice(), tiering::StringDecoder{value},
           std::move(cb));
}

TieredStorage::TResult<PrimeValue> ReadTieredValue(DbIndex dbid, std::string_view key,
                                                   const PrimeValue& value, TieredStorage* ts) {
  DCHECK(value.IsExternal());
  DCHECK(!value.IsCool());

  DCHECK(value.GetExternalRep() != CompactObj::ExternalRep::LIST_NODE);

  // Clone the source stub so Upload sees its representation, encoding and flags.
  auto stub = std::make_shared<PrimeValue>();
  static_cast<CompactObj&>(*stub) = value.CloneExternal();

  TieredStorage::TResult<PrimeValue> future;
  auto cb = [future, stub = std::move(stub)](io::Result<tiering::BareDecoder*> res) mutable {
    if (!res) {
      future.Resolve(res.get_unexpected());
      return;
    }

    // Include modifications applied by coalesced reads: their journal entries may never reach
    // the replica, so the baseline must carry their effects.
    (*res)->UploadCopy(stub.get());
    future.Resolve(io::Result<PrimeValue>{std::move(*stub)});
  };
  ts->Read(KeyRef{dbid, key}, value.GetExternalSlice(), tiering::BareDecoder{}, std::move(cb));
  return future;
}

TieredStorage::TResult<bool> ReadTieredListNode(DbIndex dbid, QList* ql, QList::Node* node,
                                                const tiering::DiskSegment& segment,
                                                TieredStorage* ts) {
  TieredStorage::TResult<bool> fut;
  auto read_cb = [fut](const io::Result<tiering::ListNodeDecoder*>& res) mutable {
    fut.Resolve(res.transform([](tiering::ListNodeDecoder* d) { return true; }));
  };
  ts->Read(tiering::ListNodeId{dbid, ql, node}, segment, tiering::ListNodeDecoder{ql},
           std::move(read_cb));
  return fut;
}

void PrefetchTieredListNode(DbIndex dbid, QList* ql, QList::Node* node, TieredStorage* ts) {
  DCHECK(node->offloaded);
  DCHECK(!node->io_pending);
  node->io_pending = 1;
  auto read_cb = [node](const io::Result<tiering::ListNodeDecoder*>& res) {
    node->io_pending = 0;
    if (!res) {
      LOG(WARNING) << "Failed to prefetch list node from tiered storage: " << res.error().message();
    }
  };
  ts->Read(tiering::ListNodeId{dbid, ql, node}, node->GetExternalSlice(),
           tiering::ListNodeDecoder{ql}, std::move(read_cb));
}

template <typename T>
TieredStorage::TResult<T> ModifyTiered(DbIndex dbid, std::string_view key, const PrimeValue& value,
                                       std::function<T(std::string*)> modf, TieredStorage* ts) {
  DCHECK(value.IsExternal());
  DCHECK_EQ(value.ObjType(), OBJ_STRING);

  util::fb2::Future<io::Result<T>> future;

  auto cb = [future, modf = std::move(modf)](io::Result<tiering::StringDecoder*> res) mutable {
    future.Resolve(res.transform([&modf](auto* d) { return modf(d->Write()); }));
  };
  ts->Read(KeyRef{dbid, key}, value.GetExternalSlice(), tiering::StringDecoder{value},
           std::move(cb), tiering::ReadOptions{.read_only = false});

  return future;
}

// Instantiate for size_t only - used in string_family's OpExtend.
template TieredStorage::TResult<size_t> ModifyTiered(DbIndex dbid, std::string_view key,
                                                     const PrimeValue& value,
                                                     std::function<size_t(std::string*)> modf,
                                                     TieredStorage* ts);

}  // namespace dfly
