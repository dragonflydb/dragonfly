// Copyright 2025, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/tiering/decoders.h"

#include <cstring>

#include "base/logging.h"
#include "core/compact_object.h"
#include "core/detail/listpack_wrap.h"
#include "core/memory_accounting.h"
#include "core/qlist.h"
#include "server/tiering/common.h"

extern "C" {
#include "redis/redis_aux.h"  // for OBJ_HASH
#include "redis/zmalloc.h"
}

namespace dfly::tiering {

std::unique_ptr<Decoder> BareDecoder::Clone() const {
  return std::make_unique<BareDecoder>();
}

void BareDecoder::Initialize(std::string_view slice) {
  this->slice = slice;
}

void BareDecoder::Upload(void* obj) {
  UploadCopy(obj);
}

void BareDecoder::UploadCopy(void* obj) const {
  auto* compact_obj = static_cast<CompactObj*>(obj);
  switch (compact_obj->GetExternalRep()) {
    case CompactObj::ExternalRep::STRING:
      compact_obj->Materialize(slice, true);
      break;
    case CompactObj::ExternalRep::SERIALIZED_MAP: {
      ListpackMapDecoder decoder{};
      decoder.Initialize(slice);
      decoder.Upload(compact_obj);
      break;
    }
    case CompactObj::ExternalRep::LIST_NODE:
      LOG(DFATAL) << "LIST_NODE should not be uploaded to PrimeValue";
      break;
  }
}

Decoder::UploadMetrics BareDecoder::GetMetrics() const {
  return UploadMetrics{.modified = false, .estimated_mem_usage = slice.size()};
}

StringDecoder::StringDecoder(const CompactObj& obj) : StringDecoder{obj.GetStrEncoding()} {
}

StringDecoder::StringDecoder(CompactObj::StrEncoding encoding) : encoding_{encoding} {
}

std::unique_ptr<Decoder> StringDecoder::Clone() const {
  return std::unique_ptr<StringDecoder>{new StringDecoder(encoding_)};
}

void StringDecoder::Initialize(std::string_view slice) {
  BareDecoder::Initialize(slice);
  value_.reset();
  modified_ = false;
}

absl::Span<uint8_t> StringDecoder::PrepareRead(size_t length) {
  absl::Span<uint8_t> dest;
  read_buffer_ = encoding_.AllocateReadBuffer(length, kPageSize, &dest);
  return dest;
}

std::optional<cmn::BorrowedString> StringDecoder::TryBorrow() const {
  // A preceding coalesced write may have replaced the disk image.
  if (!read_buffer_ || modified_)
    return std::nullopt;
  DCHECK_EQ(read_buffer_->view().data(), slice.data());
  DCHECK_EQ(read_buffer_->view().size(), slice.size());
  return read_buffer_->Clone();
}

std::string_view StringDecoder::GetView() const {
  if (!value_)
    value_ = encoding_.Decode(slice);
  return value_->view();
}

void StringDecoder::Upload(void* obj) {
  UploadCopy(obj);
}

void StringDecoder::UploadCopy(void* obj) const {
  CompactObj* compact_obj = reinterpret_cast<CompactObj*>(obj);
  if (modified_)
    compact_obj->Materialize(GetView(), false);
  else
    compact_obj->Materialize(slice, true);
}

Decoder::UploadMetrics StringDecoder::GetMetrics() const {
  return UploadMetrics{
      .modified = modified_,
      .estimated_mem_usage = modified_ ? GetView().size() : encoding_.DecodedSize(slice),
  };
}

std::string* StringDecoder::Write() {
  GetView();
  modified_ = true;
  return value_->GetMutable();
}

ListpackMapDecoder::~ListpackMapDecoder() {
  if (owned_lw_) {
    // If upload was skipped, debit the hash bytes charged by the read callback.
    HashScope([&] { zfree(owned_lw_->GetPointer()); });
  }
}

std::unique_ptr<Decoder> ListpackMapDecoder::Clone() const {
  return std::make_unique<ListpackMapDecoder>();
}

Decoder::UploadMetrics ListpackMapDecoder::GetMetrics() const {
  size_t bytes = owned_lw_ ? owned_lw_->UsedBytes() : slice.size();
  return UploadMetrics{
      .modified = owned_lw_ != nullptr,
      .estimated_mem_usage = bytes,
  };
}

void ListpackMapDecoder::Upload(void* robj) {
  auto* obj = static_cast<CompactObj*>(robj);

  if (!owned_lw_)
    GetMutable();  // Need an owned copy to hand off

  obj->InitRobj(OBJ_HASH, kEncodingListPack, owned_lw_->GetPointer());
  owned_lw_.reset();
}

void ListpackMapDecoder::UploadCopy(void* robj) const {
  auto source = Get();
  std::string_view bytes{reinterpret_cast<const char*>(source.GetPointer()), source.UsedBytes()};
  ListpackMapDecoder detached;
  detached.Initialize(bytes);
  detached.Upload(robj);
}

detail::ListpackWrap ListpackMapDecoder::Get() const {
  if (owned_lw_)
    return *owned_lw_;
  return detail::ListpackWrap::Readonly(
      const_cast<uint8_t*>(reinterpret_cast<const uint8_t*>(slice.data())));
}

detail::ListpackWrap* ListpackMapDecoder::GetMutable() {
  if (!owned_lw_) {
    uint8_t* lp = (uint8_t*)zmalloc(slice.size());
    memcpy(lp, slice.data(), slice.size());
    owned_lw_ = std::make_unique<detail::ListpackWrap>(lp);
  }
  return owned_lw_.get();
}

ListNodeDecoder::ListNodeDecoder(QList* ql) : ql_(ql) {
}

std::unique_ptr<Decoder> ListNodeDecoder::Clone() const {
  return std::make_unique<ListNodeDecoder>(ql_);
}

void ListNodeDecoder::Upload(void* obj) {
  QList::Node* node_obj = reinterpret_cast<QList::Node*>(obj);
  node_obj->Upload(ql_, slice);
}

}  // namespace dfly::tiering
