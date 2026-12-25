// Copyright 2025, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#pragma once

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <variant>

#include "core/compact_object.h"
#include "core/qlist.h"

namespace dfly::detail {
struct ListpackWrap;
}

namespace dfly::tiering {

// Decodes serialized value and provides it to callbacks.
// Acts as generic interface to callback driver (OpManager)
struct Decoder {
  struct UploadMetrics {
    bool modified;               // whether the value as modified
    size_t estimated_mem_usage;  // Estimated memory usage if uploaded
  };

  virtual ~Decoder() = default;

  // Poor man's type-erasure copy
  virtual std::unique_ptr<Decoder> Clone() const = 0;

  // Initialize decoder from slice
  virtual void Initialize(std::string_view slice) = 0;

  // Compute upload metrics to determine if its worth
  virtual UploadMetrics GetMetrics() const = 0;

  // Store value. It's up to implementation to ensure that
  // pointer is cast to correct object type.
  virtual void Upload(void* obj) = 0;
};

// Basic "generic" decoder that just stores the raw disk slice and can upload any prime value
struct BareDecoder : public Decoder {
  std::unique_ptr<Decoder> Clone() const override;
  void Initialize(std::string_view slice) override;
  UploadMetrics GetMetrics() const override;
  void Upload(void* obj) override;

  // Upload the current (possibly modified) state without consuming decoder state.
  // Safe to call on a decoder shared by coalesced reads.
  virtual void UploadCopy(void* obj) const;

  std::string_view slice;
};

// Decodes string value with objects StrEncoding
struct StringDecoder : public BareDecoder {
  explicit StringDecoder(const CompactObj& obj);

  std::unique_ptr<Decoder> Clone() const override;
  void Initialize(std::string_view slice) override;
  UploadMetrics GetMetrics() const override;
  void Upload(void* obj) override;
  void UploadCopy(void* obj) const override;

  // Hold the aligned disk read until the decoder and all borrowed replies release it.
  absl::Span<uint8_t> PrepareRead(size_t length);
  std::optional<cmn::BorrowedString> TryBorrow() const;
  std::string_view GetView() const;

  std::string* Write();

 private:
  explicit StringDecoder(CompactObj::StrEncoding encoding);

  bool modified_ = false;
  CompactObj::StrEncoding encoding_;
  std::optional<cmn::BorrowedString> read_buffer_;
  mutable std::optional<dfly::StringOrView> value_;
};

// Decodes listpack maps stored directly as raw listpack bytes on disk.
struct ListpackMapDecoder : public BareDecoder {
  ~ListpackMapDecoder();

  std::unique_ptr<Decoder> Clone() const override;
  UploadMetrics GetMetrics() const override;
  void Upload(void* obj) override;
  void UploadCopy(void* obj) const override;

  // Read-only view over the raw disk buffer (no allocation)
  dfly::detail::ListpackWrap Get() const;

  // Mutable copy - allocates and copies on first call
  dfly::detail::ListpackWrap* GetMutable();

 private:
  std::unique_ptr<dfly::detail::ListpackWrap> owned_lw_;
};

// Decodes QList::Node
struct ListNodeDecoder : public BareDecoder {
  explicit ListNodeDecoder(QList* ql);
  std::unique_ptr<Decoder> Clone() const override;
  // Initialize and GetMetrics are inherited from BareDecoder (raw slice, unmodified).
  void Upload(void* obj) override;

 private:
  QList* ql_;
};

}  // namespace dfly::tiering
