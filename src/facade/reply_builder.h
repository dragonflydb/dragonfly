// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//
#pragma once

#include <absl/container/flat_hash_map.h>
#include <absl/container/inlined_vector.h>
#include <absl/types/span.h>
#include <sys/uio.h>

#include <boost/intrusive/list.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "common/borrowed_string.h"
#include "facade/facade_stats.h"
#include "facade/facade_types.h"
#include "io/io.h"
#include "io/io_buf.h"

namespace cmn {
class BorrowedString;
}  // namespace cmn

namespace util {
class FiberSocketBase;
}  // namespace util

namespace facade {

enum class RespVersion { kResp2, kResp3 };

// Base class for all reply builders. Offer a simple high level interface for controlling output
// modes and sending basic response types.
// By default, pointer validity for reference types (string_view, const BorrowedString&) is only
// assumed for the Send...() function call. Use ReplyScope if the lifetime is longer to avoid copies
// and enable zero-copy vectorized IO.
class SinkReplyBuilder {
  struct GuardBase {
    bool prev;
    SinkReplyBuilder* rb;
  };

 public:
  constexpr static size_t kMaxInlineSize = 32;
  constexpr static size_t kMaxBufferSize = 8192;

  struct PendingPin : public boost::intrusive::list_base_hook<
                          ::boost::intrusive::link_mode<::boost::intrusive::normal_link>> {
    // base::CycleClock::Now() at Send() entry or at the last write progress.
    // pending_list is kept sorted by this value.
    uint64_t timestamp_cycles;

    PendingPin(uint64_t v = 0) : timestamp_cycles(v) {
    }
  };

  using PendingList =
      boost::intrusive::list<PendingPin, boost::intrusive::constant_time_size<false>,
                             boost::intrusive::cache_last<false>>;

  static thread_local PendingList pending_list;

  // Bytes held for outstanding kernel send notifications by this thread's connections.
  static size_t ZeroCopyBytes();

  // From now on this thread never frees the replies of its outstanding zero-copy sends. Called
  // once at shutdown: stopping the proactor releases them even if the kernel still reads them.
  static void KeepZeroCopyReplies();

  explicit SinkReplyBuilder(util::FiberSocketBase* socket) : socket_(socket) {
  }

  virtual ~SinkReplyBuilder() = default;

  // USE WITH CARE! ReplyScope assumes that all string views in Send calls keep valid for the scopes
  // lifetime. This allows the builder to avoid copies by enqueueing long strings directly for
  // vectorized io.
  struct ReplyScope : GuardBase {
    explicit ReplyScope(SinkReplyBuilder* rb) : GuardBase{std::exchange(rb->scoped_, true), rb} {
    }

    ~ReplyScope();
  };

  // Temporarily pauses an active ReplyScope. While paused, Send calls copy data as usual
  // (no zero-copy refs). Restores the previous scoped_ state on destruction.
  struct ScopePause : GuardBase {
    explicit ScopePause(SinkReplyBuilder* rb) : GuardBase{std::exchange(rb->scoped_, false), rb} {
    }

    ~ScopePause() {
      rb->scoped_ = prev;
    }
  };

  // Aggregator reduces the number of raw send calls by copying data in an intermediate buffer.
  // Prefer ReplyScope if possible to additionally reduce the number of copies.
  struct ReplyAggregator : GuardBase {
    explicit ReplyAggregator(SinkReplyBuilder* rb)
        : GuardBase{std::exchange(rb->batched_, true), rb} {
    }

    ~ReplyAggregator();
  };

  // Send all accumulated data and reset to clear state
  // `additional_bytes` hints how many bytes did not fit into the buffer to possibly grow it
  void Flush(size_t additional_bytes = 0);

  // True if reply bytes are waiting to be flushed.
  bool HasBufferedOutput() const {
    return batch_.TotalSize() != 0;
  }

  std::error_code GetError() const {
    return ec_;
  }

  size_t UsedMemory() const {
    return batch_.BufferCapacity();
  }

  size_t RepliesRecorded() const {
    return replies_recorded_;
  }

  bool IsSendActive() const {
    return send_time_cycles_ > 0;
  }

  void SetBatchMode(bool b) {
    batched_ = b;
  }

  bool IsBatchMode() const {
    return batched_;
  }

  bool IsScoped() const {
    return scoped_;
  }

  void CloseConnection();

  static const ReplyStats& GetThreadLocalStats() {
    return tl_facade_stats->reply_stats;
  }

 public:  // High level interface
  virtual Protocol GetProtocol() const = 0;

  virtual void SendLong(long val) = 0;
  virtual void SendSimpleString(std::string_view str) = 0;

  void SendOk() {
    SendSimpleString("OK");
  }

  virtual void SendError(std::string_view str, std::string_view type = {}) = 0;  // MC and Redis
  void SendError(OpStatus status);
  void SendError(ErrorReply error);
  virtual void SendProtocolError(std::string_view str) = 0;

  std::string ConsumeLastError() {
    return std::exchange(last_error_, {});
  }

  uint64_t GetLastSendTimeCycles() const;

 protected:
  template <typename... Ts>
  void WritePieces(Ts&&... pieces);     // Copy pieces into buffer and reference buffer
  void WriteRef(std::string_view str);  // Add iovec bypassing buffer

  // Chunk-decode `bs` (a packed source) directly into scratch. Used by
  // SendBulkStringBorrowed for encoded variants.
  void WriteDecodedAscii(const cmn::BorrowedString& bs);

  void FlushIfBorrowWouldExceedLimit(const cmn::BorrowedString& str);
  void WriteBorrowedLine(const cmn::BorrowedString& str);

  void FinishScope();  // Called when scope ends to flush buffer if needed
  void Send();

 protected:
  size_t replies_recorded_ = 0;
  std::string last_error_;

 private:
  // Unsent reply data for the next writev. FinishScope copies or flushes external references
  // before the caller's storage expires.
  class PendingBatch {
   public:
    bool Empty() const {
      return vecs_.empty();
    }

    bool IsVecFull() const;

    size_t TotalSize() const {
      return total_size_;
    }

    size_t BufferCapacity() const {
      return buffer_.Capacity();
    }

    size_t BufferAppendLen() const {
      return buffer_.AppendLen();
    }

    absl::Span<iovec> Vecs() {
      return absl::MakeSpan(vecs_);
    }

    size_t ExternalBytes() const {
      return total_size_ - buffer_.InputLen();
    }

    // Returns the write pointer for inline pieces (coalescing with the trailing buffer iovec
    // when possible), or nullptr if vecs_ is full and must be flushed first.
    char* PrepareInline(bool coalesce);
    void CommitInline(size_t written);

    void AppendRef(std::string_view str);

    // Copy external bytes into buffer_ and redirect their iovecs in place. The caller must
    // ensure buffer_ has room for ExternalBytes() without reallocating.
    void CopyExternalRefs();

    // Hand over the buffer so that it can outlive the batch, replacing it with an empty one of
    // the same capacity. The iovecs keep pointing into the returned buffer until Reset().
    base::IoBuf DetachBuffer();

    // Reset all batch state and grow buffer_ when `additional_bytes` requests more capacity.
    void Reset(size_t additional_bytes);

   private:
    size_t total_size_ = 0;  // sum of iov_len in vecs_, in bytes
    base::IoBuf buffer_;     // backing buffer for pieces

    absl::InlinedVector<iovec, 16> vecs_;

    // Number of leading iovecs already known to point into buffer_.
    size_t buffered_vec_cnt_ = 0;
  };

  util::FiberSocketBase* socket_;
  std::error_code ec_;

  bool scoped_ = false, batched_ = false;

  PendingBatch batch_;
  std::vector<cmn::BorrowedString> borrowed_strings_;
  size_t borrowed_bytes_ = 0;

  // base::CycleClock::Now() at Send() entry or at the last write progress, 0 when idle.
  uint64_t send_time_cycles_ = 0;
};

class MCReplyBuilder : public SinkReplyBuilder {
 public:
  explicit MCReplyBuilder(util::FiberSocketBase* socket);

  ~MCReplyBuilder() override = default;

  Protocol GetProtocol() const final {
    return Protocol::MEMCACHE;
  }

  void SendError(std::string_view str, std::string_view type = std::string_view{}) final;

  void SendLong(long val) final;

  void SendValue(MemcacheCmdFlags cmd_flags, std::string_view key, std::string_view value,
                 uint64_t mc_token, uint32_t mc_flag, uint32_t ttl_sec);
  void SendValue(MemcacheCmdFlags cmd_flags, std::string_view key, const cmn::BorrowedString& value,
                 uint64_t mc_token, uint32_t mc_flag, uint32_t ttl_sec);
  void SendSimpleString(std::string_view str) final;
  void SendProtocolError(std::string_view str) final;

  void SendRaw(std::string_view str);

 private:
  template <typename T>
  void SendValueImpl(MemcacheCmdFlags cmd_flags, std::string_view key, const T& value,
                     uint64_t mc_token, uint32_t mc_flag, uint32_t ttl_sec);
};

// Redis reply builder interface for sending RESP data.
class RedisReplyBuilderBase : public SinkReplyBuilder {
 public:
  enum VerbatimFormat : uint8_t { TXT, MARKDOWN };

  explicit RedisReplyBuilderBase(util::FiberSocketBase* socket) : SinkReplyBuilder(socket) {
  }

  ~RedisReplyBuilderBase() override = default;

  Protocol GetProtocol() const final {
    return Protocol::REDIS;
  }

  virtual void SendNull();

  void SendSimpleString(std::string_view str) override;
  virtual void SendBulkString(std::string_view str);  // RESP: Blob String

  // Forward a temporary std::string to the string_view overload. Sending a temporary under a
  // ReplyScope would enqueue it by reference and read it after destruction (use-after-free), so the
  // implementation DCHECKs that the builder is not scoped (when unscoped the value is copied
  // immediately). Constrained to std::string rvalues, so string literals / string_view / lvalue
  // strings are unaffected (a plain `std::string&&` overload would make `SendBulkString("literal")`
  // ambiguous). Defined in the .cc and explicitly instantiated to keep base/logging.h out of here.
  template <typename T>
  requires std::is_same_v<T, std::string>
  void SendBulkString(T&& str);

  // Send a borrowed bulk string. Abstract: every concrete builder decides how
  // (RedisReplyBuilder streams via iovec, the interpreter decodes to a string,
  // squashing steals the value). The rvalue-only interface lets squashing
  // "steal" the borrow.
  virtual void SendBulkStringBorrowed(cmn::BorrowedString&& bs) = 0;

  void SendLong(long val) override;
  virtual void SendDouble(double val);  // RESP: Number
  virtual void SendBool(bool val);      // RESP3: Boolean, RESP2: Integer 1 or 0

  virtual void SendNullArray();
  virtual void StartCollection(unsigned len, CollectionType ct);

  using SinkReplyBuilder::SendError;
  void SendError(std::string_view str, std::string_view type = {}) override;
  void SendProtocolError(std::string_view str) override;

  virtual void SendVerbatimString(std::string_view str, VerbatimFormat format = TXT);

  static char* FormatDouble(double d, char* dest, unsigned len);
  static std::string SerializeCommand(std::string_view command);

  bool IsResp3() const {
    return resp_ == RespVersion::kResp3;
  }

  void SetRespVersion(RespVersion resp_version) {
    resp_ = resp_version;
  }

  RespVersion GetRespVersion() const {
    return resp_;
  }

 private:
  RespVersion resp_ = RespVersion::kResp2;
};

// Non essential redis reply builder functions implemented on top of the base resp protocol
class RedisReplyBuilder : public RedisReplyBuilderBase {
 public:
  RedisReplyBuilder(util::FiberSocketBase* socket) : RedisReplyBuilderBase(socket) {
  }

  ~RedisReplyBuilder() override = default;

  // One-liner for ReplyScope + StartArray
  struct ArrayScope : ReplyScope {
    ArrayScope(RedisReplyBuilder* rb, size_t len) : ReplyScope(rb) {
      rb->StartArray(len);
    }
  };

  // Optimized borrowed-string send: chunk-decode directly into the sink scratch
  // (encoded) or reference the raw bytes (unencoded), avoiding a materialized
  // copy. The const-ref overload is non-consuming, so capture replay can call
  // it while the borrow stays owned by the payload; the rvalue override just
  // forwards to it.
  void SendBulkStringBorrowed(const cmn::BorrowedString& bs);
  void SendBulkStringBorrowed(cmn::BorrowedString&& bs) override;

  void SendSimpleStrArr(const facade::ArgRange& strs);
  void SendBulkStrArr(const facade::ArgRange& strs, CollectionType ct = CollectionType::ARRAY);
  template <typename I> void SendLongArr(absl::Span<const I> longs);

  void StartArray(unsigned len);
  void SendEmptyArray();
};

#define RETURN_ON_PARSE_ERROR(parser, rb)       \
  do {                                          \
    if (auto err = (parser).TakeError(); err) { \
      return (rb)->SendError(err.MakeReply());  \
    }                                           \
  } while (0)

}  // namespace facade
