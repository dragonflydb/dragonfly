// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/tiering/op_manager.h"

#include <variant>

#include "base/logging.h"
#include "core/overloaded.h"
#include "io/io.h"
#include "server/tiering/common.h"
#include "server/tiering/disk_storage.h"
#include "util/fibers/fibers.h"
namespace dfly::tiering {

using namespace std;

OpManager::OwnedEntryId OpManager::ToOwned(PendingId id) {
  return std::visit(Overloaded{[](uintptr_t i) -> OpManager::OwnedEntryId { return i; },
                               [](KeyRef ref) -> OwnedEntryId {
                                 return std::make_pair(ref.first, std::string{ref.second});
                               },
                               [](ListNodeId id) -> OwnedEntryId { return id; }},
                    id);
}

string OpManager::ToString(const OwnedEntryId& id) {
  if (const auto* i = std::get_if<uintptr_t>(&id); i) {
    return absl::StrCat(*i);
  }
  if (const auto* key = std::get_if<ListNodeId>(&id); key) {
    // Format dbid::qlist::node
    return absl::StrCat("(", std::get<0>(*key), ":", absl::StrFormat("%p", std::get<1>(*key)), ":",
                        absl::StrFormat("%p", std::get<2>(*key)), ")");
  }
  const auto& key = std::get<DbKeyId>(id);
  return absl::StrCat("(", key.first, ":", key.second, ")");
}

OpManager::OpManager(size_t max_size) : storage_{max_size} {
}

OpManager::~OpManager() {
  DCHECK(pending_stash_ver_.empty());
  DCHECK(pending_reads_.empty());
}

std::error_code OpManager::Open(std::string_view file) {
  return storage_.Open(file);
}

void OpManager::Close() {
  storage_.Close();
  DCHECK(pending_stash_ver_.empty());
  DCHECK(pending_reads_.empty());
}

void OpManager::Enqueue(PendingId id, DiskSegment segment, const Decoder& decoder, ReadCallback cb,
                        ReadOptions options) {
  DiskSegment pages = segment.ContainingPages();
  auto [it, inserted] = pending_reads_.try_emplace(pages.offset, pages);
  auto& ops = it->second.ForSegment(segment, id, decoder, options);
  ops.read_cbs.emplace_back(std::move(cb));
  if (!inserted)
    return;

  auto io_cb = [this, offset = pages.offset](io::Result<std::string_view> result) {
    ProcessRead(offset, result);
  };

  // A large string owns whole pages. Its decoder stays alive in pending_reads_ through
  // completion, even if all clients cancel. Small bins continue to share pooled reads.
  if (options.borrow && segment.offset == pages.offset && segment.length >= kPageSize) {
    auto* str = dynamic_cast<StringDecoder*>(ops.decoder.get());
    CHECK(str);
    storage_.ReadInto(pages, str->PrepareRead(segment.length), std::move(io_cb));
  } else {
    storage_.Read(pages, std::move(io_cb));
  }
}

bool OpManager::HasModificationPending(DiskSegment segment) const {
  auto it = pending_reads_.find(segment.ContainingPages().offset);
  if (it == pending_reads_.end())
    return false;

  auto* ops_ptr = it->second.Find(segment);
  return ops_ptr && !ops_ptr->options.read_only;
}

bool OpManager::HasReadPending(PendingId id, DiskSegment segment) const {
  auto it = pending_reads_.find(segment.ContainingPages().offset);
  if (it == pending_reads_.end())
    return false;

  auto* ops = it->second.Find(segment);
  return ops && ops->id == ToOwned(id);
}

void OpManager::CancelPending(PendingId id) {
  // If the item isn't offloaded, it has io pending, so cancel it
  DCHECK(pending_stash_ver_.count(ToOwned(id)));
  pending_stash_ver_.erase(ToOwned(id));
}

void OpManager::CancelPendingLoad(DiskSegment segment) {
  auto it = pending_reads_.find(segment.ContainingPages().offset);
  DCHECK(it != pending_reads_.end());
  auto* ops = it->second.Find(segment);
  DCHECK(ops);
  for (auto& read_cb : ops->read_cbs) {
    read_cb(nonstd::make_unexpected(make_error_code(errc::operation_canceled)));
  }
  ops->read_cbs.clear();
}

void OpManager::DeleteOffloaded(DiskSegment segment) {
  EntryOps* pending_read = nullptr;

  auto base_it = pending_reads_.find(segment.ContainingPages().offset);
  if (base_it != pending_reads_.end())
    pending_read = base_it->second.Find(segment);

  if (pending_read) {
    // Mark that the read operation must finalize with deletion.
    pending_read->deleting = true;
  } else if (NotifyDelete(segment, false) && base_it == pending_reads_.end()) {
    storage_.MarkAsFree(segment.ContainingPages());
  }
}

void OpManager::Stash(PendingId id_ref, tiering::DiskSegment segment,
                      util::fb2::RegisteredSlice buf) {
  auto id = ToOwned(id_ref);
  unsigned version = ++pending_stash_counter_;
  pending_stash_ver_[id] = version;

  auto io_cb = [this, version, id = std::move(id), segment](std::error_code ec) {
    ProcessStashed(id, version,
                   ec ? nonstd::make_unexpected(ec) : io::Result<DiskSegment>(segment));
  };

  // May block due to blocking call to Grow.
  storage_.Stash(segment, buf, std::move(io_cb));
}

std::error_code OpManager::PrepareAndStash(PendingId id, size_t length,
                                           const std::function<size_t(io::MutableBytes)>& writer) {
  auto buf = PrepareStash(length);
  if (!buf.has_value())
    return buf.error();

  size_t written = writer(buf->second.bytes);
  Stash(id, {buf->first, written}, buf->second);
  return {};
}

void OpManager::ProcessStashed(const OwnedEntryId& id, unsigned version,
                               const io::Result<DiskSegment>& segment) {
  if (auto it = pending_stash_ver_.find(id);
      it != pending_stash_ver_.end() && it->second == version) {
    pending_stash_ver_.erase(it);
    NotifyStashed(id, segment);
  } else if (segment) {
    // Throw away the value because it's no longer up-to-date even if no error occured
    VLOG(1) << "Releasing segment " << *segment << ", id: " << ToString(id);
    storage_.MarkAsFree(*segment);
  } else {
    LOG(ERROR) << "Stash failed with error " << segment.error();
  }
}

void OpManager::ProcessRead(size_t offset, io::Result<std::string_view> page) {
  util::FiberAtomicGuard guard;  // atomically update items, no in-between states should be possible
  ReadOp* info = &pending_reads_.at(offset);

  // Reorder base read (offset 0) to be last, so reads for defragmentation are handled last.
  // If we already have a page read for defragmentation pending and some other read for the
  // sub-segment is enqueued, we first must handle the sub-segment read, only then the full page
  // read
  for (size_t i = 0; i + 1 < info->entry_ops.size(); i++) {
    if (info->entry_ops[i].segment.offset % kPageSize == 0) {
      std::swap(info->entry_ops[i], info->entry_ops.back());
      break;
    }
  }

  bool deleting_full = false;

  // Notify functions in the loop may append items to info->entry_ops during the traversal
  for (size_t i = 0; i < info->entry_ops.size(); i++) {
    auto& ko = info->entry_ops[i];
    if (page) {
      size_t offset = ko.segment.offset - info->segment.offset;
      ko.decoder->Initialize(page->substr(offset, ko.segment.length));
      for (auto& cb : ko.read_cbs)
        cb(&*ko.decoder);
    } else {
      for (auto& cb : ko.read_cbs)
        cb(page.get_unexpected());
    }

    bool delete_from_storage = ko.deleting;

    // If the item is not being deleted, report is as fetched to be cached potentially.
    // In case it's cached, we might need to delete it.
    if (page.has_value() && !delete_from_storage)
      delete_from_storage |= NotifyFetched(ko.id, ko.segment, &*ko.decoder, ko.options);

    // If the item is being deleted, check if the full page needs to be deleted.
    if (delete_from_storage)
      deleting_full |= NotifyDelete(ko.segment, true);
  }

  if (deleting_full) {
    storage_.MarkAsFree(info->segment);
  }

  pending_reads_.erase(offset);
}

OpManager::EntryOps::EntryOps(OwnedEntryId id, DiskSegment segment, const Decoder& decoder,
                              ReadOptions options)
    : id{std::move(id)}, segment{segment}, decoder{decoder.Clone()}, options{options} {
}

OpManager::EntryOps& OpManager::ReadOp::ForSegment(DiskSegment key_segment, PendingId id,
                                                   const Decoder& decoder, ReadOptions options) {
  DCHECK_GE(key_segment.offset, segment.offset);
  DCHECK_LE(key_segment.length, segment.length);

  for (auto& ops : entry_ops) {
    if (ops.segment.offset == key_segment.offset) {
      auto* stored = ops.decoder.get();
      // We can promote a BareDecoder, but we can't cope with conflicting decoders
      if (typeid(*stored) != typeid(decoder)) {
        if (typeid(*stored) == typeid(BareDecoder)) {
          ops.decoder = decoder.Clone();  // promote generic -> specific
        } else {
          CHECK(typeid(decoder) == typeid(BareDecoder))
              << "conflicting decoders on one segment: " << typeid(*stored).name() << " vs "
              << typeid(decoder).name();
        }
      }
      ops.options.Merge(options);
      return ops;
    }
  }
  return entry_ops.emplace_back(ToOwned(id), key_segment, decoder, options);
}

OpManager::EntryOps* OpManager::ReadOp::Find(DiskSegment key_segment) {
  for (auto& ops : entry_ops) {
    if (ops.segment.offset == key_segment.offset)
      return &ops;
  }
  return nullptr;
}

const OpManager::EntryOps* OpManager::ReadOp::Find(DiskSegment key_segment) const {
  for (auto& ops : entry_ops) {
    if (ops.segment.offset == key_segment.offset)
      return &ops;
  }
  return nullptr;
}

OpManager::Stats OpManager::GetStats() const {
  return {.disk_stats = storage_.GetStats(),
          .pending_read_cnt = pending_reads_.size(),
          .pending_stash_cnt = pending_stash_ver_.size()};
}

}  // namespace dfly::tiering
