// Copyright 2022, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//
#include "facade/reply_builder.h"

#include <absl/cleanup/cleanup.h>
#include <absl/container/fixed_array.h>
#include <absl/debugging/leak_check.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>

#include <limits>
#include <memory>

#include "absl/strings/escaping.h"
#include "absl/types/span.h"
#include "base/cycle_clock.h"
#include "base/flags.h"
#include "base/logging.h"
#include "common/borrowed_string.h"
#include "common/dtoa.h"
#include "facade/error.h"
#include "util/fiber_socket_base.h"
#include "util/fibers/proactor_base.h"

#ifdef __linux__
#include "util/fibers/uring_socket.h"
#endif

ABSL_FLAG(bool, zero_copy_send, false,
          "Use io_uring zero-copy sends for large borrowed replies on Linux 6.2 or later.");

#ifdef __APPLE__
#ifndef UIO_MAXIOV
// Some versions of MacOSX dont have IOV_MAX
#define UIO_MAXIOV 1024
#endif
#endif

using namespace std;

namespace facade {

namespace {

constexpr size_t kMaxBatchedBorrowedBytes = 64 * 1024 * 1024;
constexpr char kCRLF[] = "\r\n";
constexpr char kSimplePref[] = "+";
constexpr char kLengthPrefix[] = "$";
constexpr char kDoublePref[] = ",";
constexpr char kLongPref[] = ":";
constexpr char kNullStringR2[] = "$-1\r\n";
constexpr char kNullStringR3[] = "_\r\n";
constexpr char kTrueR3[] = "#t\r\n";
constexpr char kFalseR3[] = "#f\r\n";

template <typename T> size_t piece_size(const T& v) {
  if constexpr (is_array_v<T>)
    return ABSL_ARRAYSIZE(v) - 1;  // expect null terminated
  else if constexpr (is_integral_v<T>)
    return absl::numbers_internal::kFastToBufferSize;
  else  // string_view
    return v.size();
}

template <size_t S> char* write_piece(const char (&arr)[S], char* dest) {
  return (char*)memcpy(dest, arr, S - 1) + (S - 1);
}

template <typename T> enable_if_t<is_integral_v<T>, char*> write_piece(T num, char* dest) {
  static_assert(!is_same_v<T, char>, "Use arrays for single chars");
  return absl::numbers_internal::FastIntToBuffer(num, dest);
}

char* write_piece(string_view str, char* dest) {
  return str.empty() ? dest : (char*)memcpy(dest, str.data(), str.size()) + str.size();
}

#ifdef __linux__
constexpr size_t kZeroCopyMinBytes = 64 * 1024;

// Limits the memory a thread retains for peers that do not acknowledge their replies. Replies
// over the limit are copied into the socket buffer.
constexpr size_t kZeroCopyMaxPendingBytes = 256 * 1024 * 1024;
#endif

// Zero-copy state of a proactor thread. A lease is created and released by the same thread: the
// ring that issued a send also completes it, or drops its callback when the proactor stops.
struct ZeroCopyState {
  size_t pending_bytes = 0;  // retained by live leases

  // Set at shutdown, see SinkReplyBuilder::KeepZeroCopyReplies().
  bool keep_replies = false;
};

thread_local ZeroCopyState tl_zero_copy;

// Keeps a zero-copy reply alive while the kernel reads its pages, which lasts until the peer
// acknowledges them. Every send the kernel has not released holds a reference, so Send() moves
// the reply buffer and pins here instead of waiting for the peer.
struct ZeroCopyLease {
  explicit ZeroCopyLease(size_t reply_bytes) : bytes(reply_bytes) {
    tl_zero_copy.pending_bytes += bytes;
  }

  ~ZeroCopyLease() {
    DCHECK_GE(tl_zero_copy.pending_bytes, bytes);
    tl_zero_copy.pending_bytes -= bytes;

    if (tl_zero_copy.keep_replies) [[unlikely]] {
      absl::IgnoreLeak(new optional<base::IoBuf>(std::move(buffer)));
      absl::IgnoreLeak(new vector<cmn::BorrowedString>(std::move(pins)));
    }
  }

  const size_t bytes;
  optional<base::IoBuf> buffer;
  vector<cmn::BorrowedString> pins;
};

}  // namespace

thread_local SinkReplyBuilder::PendingList SinkReplyBuilder::pending_list;

size_t SinkReplyBuilder::ZeroCopyBytes() {
  return tl_zero_copy.pending_bytes;
}

void SinkReplyBuilder::KeepZeroCopyReplies() {
  tl_zero_copy.keep_replies = true;
}

SinkReplyBuilder::ReplyAggregator::~ReplyAggregator() {
  rb->batched_ = prev;
  if (!prev)
    rb->Flush();
}

SinkReplyBuilder::ReplyScope::~ReplyScope() {
  rb->scoped_ = prev;
  if (!prev)
    rb->FinishScope();
}

void SinkReplyBuilder::SendError(ErrorReply error) {
  if (error.status)
    return SendError(*error.status);
  SendError(error.ToSv(), error.kind);
}

void SinkReplyBuilder::SendError(OpStatus status) {
  if (status == OpStatus::OK)
    return SendSimpleString("OK");
  SendError(StatusToMsg(status));
}

void SinkReplyBuilder::CloseConnection() {
  if (!ec_)
    ec_ = std::make_error_code(std::errc::connection_aborted);
}

template <typename... Ts> void SinkReplyBuilder::WritePieces(Ts&&... pieces) {
  size_t required = (piece_size(pieces) + ...);
  CHECK_LE(required, kMaxBufferSize);

  if (batch_.BufferAppendLen() <= required)
    Flush(required);

  char* dest = batch_.PrepareInline(/*coalesce=*/true);
  if (!dest) {
    Flush();
    dest = batch_.PrepareInline(/*coalesce=*/true);
  }

  char* ptr = dest;
  ([&]() { ptr = write_piece(pieces, ptr); }(), ...);
  batch_.CommitInline(ptr - dest);
}

void SinkReplyBuilder::WriteDecodedAscii(const cmn::BorrowedString& bs) {
  auto* ops = cmn::BorrowedStringOps::Get();
  const size_t src_total = bs.view().size();
  size_t src_offset = 0;

  // Huge strings benefit from max scratch capacity. Going via Flush() (rather
  // than EnsureCapacity directly) drains any pending iovecs first — otherwise
  // a reallocate-grow would dangling-pointer the prefix iovec written by the
  // caller into our own scratch.
  if (batch_.BufferCapacity() < kMaxBufferSize)
    Flush(kMaxBufferSize);

  while (src_offset < src_total) {
    if (batch_.BufferAppendLen() < 64 || batch_.IsVecFull())
      Flush();
    if (ec_)
      break;

    char* dest = batch_.PrepareInline(/*coalesce=*/false);
    DCHECK(dest != nullptr);
    auto r = ops->DecodeChunk(bs, src_total, src_offset,
                              std::span<char>(dest, batch_.BufferAppendLen()));
    DCHECK_GT(r.dec_written, 0u);
    batch_.CommitInline(r.dec_written);
    src_offset += r.src_consumed;
  }
}

void SinkReplyBuilder::WriteRef(std::string_view str) {
  if (str.empty())
    return;
  if (batch_.IsVecFull())
    Flush();
  batch_.AppendRef(str);
}

void SinkReplyBuilder::FlushIfBorrowWouldExceedLimit(const cmn::BorrowedString& str) {
  if (str.IsEncoded() || borrowed_strings_.empty())
    return;

  DCHECK_LT(borrowed_bytes_, kMaxBatchedBorrowedBytes);
  const size_t available = kMaxBatchedBorrowedBytes - borrowed_bytes_;
  if (str.view().size() > available)
    Flush();
}

void SinkReplyBuilder::WriteBorrowedLine(const cmn::BorrowedString& str) {
  if (str.IsEncoded()) {
    WriteDecodedAscii(str);
  } else if (!str.view().empty()) {
    WriteRef(str.view());
    borrowed_strings_.push_back(str.Clone());
    borrowed_bytes_ += str.view().size();
  }
  WritePieces(kCRLF);

  // Nested replies do not run FinishScope. Flush full batches and oversized single values here.
  if (borrowed_bytes_ >= kMaxBatchedBorrowedBytes)
    Flush();
}

void SinkReplyBuilder::Flush(size_t additional_bytes) {
  if (batch_.Empty() && additional_bytes == 0)
    return;

  if (!batch_.Empty())
    Send();

  borrowed_strings_.clear();
  borrowed_bytes_ = 0;
  batch_.Reset(additional_bytes);
}

uint64_t SinkReplyBuilder::GetLastSendTimeCycles() const {
  return send_time_cycles_;
}

void SinkReplyBuilder::Send() {
  DCHECK(socket_ != nullptr);
  DCHECK(!batch_.Empty());
  auto& reply_stats = tl_facade_stats->reply_stats;

  const uint64_t start_cycles = base::CycleClock::Now();
  send_time_cycles_ = start_cycles;
  PendingPin pin(start_cycles);

  DVLOG(2) << "Writing " << batch_.TotalSize() << " bytes";

  // We drive partial writes ourselves instead of calling socket_->Write() so that every bit of
  // progress refreshes the send timestamps. This way slow-but-progressing sends are not
  // reported as stuck. Flush() resets the batch right after Send().
  auto vecs = batch_.Vecs();
  iovec* v = vecs.data();
  iovec* const end = v + vecs.size();
  size_t remaining = batch_.TotalSize();

  shared_ptr<ZeroCopyLease> lease;
#ifdef __linux__

  // Only external references with pins may outlive the reply scope. TLS wraps the socket
  // and must encrypt the bytes through its regular WriteSome path.
  util::fb2::UringSocket* uring = nullptr;
  if (borrowed_bytes_ >= kZeroCopyMinBytes && batch_.ExternalBytes() == borrowed_bytes_ &&
      absl::GetFlag(FLAGS_zero_copy_send)) {
    const size_t lease_bytes = borrowed_bytes_ + batch_.BufferCapacity();
    if (tl_zero_copy.pending_bytes + lease_bytes <= kZeroCopyMaxPendingBytes)
      uring = dynamic_cast<util::fb2::UringSocket*>(socket_);
    if (uring)
      lease = make_shared<ZeroCopyLease>(lease_bytes);
  }
#endif

  pending_list.push_back(pin);
  while (true) {
    io::Result<size_t> res =
#ifdef __linux__
        uring ? uring->WriteSomeZeroCopy(v, end - v, lease) :
#endif
              socket_->WriteSome(v, end - v);
    if (!res) {
      if (res.error() == errc::interrupted)
        continue;

#ifdef __linux__
      // The kernel charges zero-copy pages against RLIMIT_MEMLOCK. Over the limit nothing was
      // sent, so copy the rest of the reply instead of dropping the connection.
      if (uring && res.error() == errc::not_enough_memory) {
        uring = nullptr;
        continue;
      }
#endif

      ec_ = res.error();
      break;
    }

    // We always pass at least one byte, so 0 means no progress is possible. Treat it as an
    // error, like io::Sink::Write() does, instead of spinning.
    if (*res == 0) {
      LOG(DFATAL) << "Invalid vector write result: 0 bytes written, expected at least 1, iov_len="
                  << v->iov_len;
      ec_ = make_error_code(errc::io_error);
      break;
    }

    reply_stats.io_write_calls++;
    reply_stats.io_write_bytes += *res;

    DCHECK_LE(*res, remaining);
    remaining -= *res;
    if (remaining == 0)
      break;

    // Skip fully written iovecs and trim the partially written one. Since some bytes remain,
    // the written prefix ends strictly inside vecs, so v never reaches end here.
    size_t done = *res;
    while (done >= v->iov_len) {
      done -= v->iov_len;
      ++v;
    }
    v->iov_base = reinterpret_cast<char*>(v->iov_base) + done;
    v->iov_len -= done;

    // Restart the stall clock. Moving the pin to the tail keeps pending_list sorted.
    send_time_cycles_ = pin.timestamp_cycles = base::CycleClock::Now();
    if (&pending_list.back() != &pin) {
      pending_list.erase(PendingList::s_iterator_to(pin));
      pending_list.push_back(pin);
    }
  }

  // A send the kernel has not released still holds the lease: hand it the reply.
  if (lease.use_count() > 1) {
    lease->buffer.emplace(batch_.DetachBuffer());
    lease->pins = std::move(borrowed_strings_);
    borrowed_strings_.clear();
  }

  pending_list.erase(PendingList::s_iterator_to(pin));

  send_time_cycles_ = 0;

  uint64_t after_cycles = base::CycleClock::Now();
  reply_stats.send_stats.count++;
  reply_stats.send_stats.total_duration += (after_cycles - start_cycles);
  DVLOG(2) << "Finished writing " << batch_.TotalSize() << " bytes";
}

void SinkReplyBuilder::FinishScope() {
  replies_recorded_++;

  size_t ref_bytes = batch_.ExternalBytes();
  if (batched_ && borrowed_bytes_ != 0) {
    // A mixed batch may also contain caller-owned views that expire at scope exit.
    if (ref_bytes != borrowed_bytes_)
      Flush();
    return;
  }
  if (!batched_ || ref_bytes * 2 >= kMaxBufferSize /* copying isn't worth it */)
    return Flush();

  if (ref_bytes > batch_.BufferAppendLen())
    return Flush(ref_bytes);

  batch_.CopyExternalRefs();
}

bool SinkReplyBuilder::PendingBatch::IsVecFull() const {
  return vecs_.size() >= IOV_MAX - 2;
}

char* SinkReplyBuilder::PendingBatch::PrepareInline(bool coalesce) {
  auto iovec_end = [](const iovec& v) { return reinterpret_cast<char*>(v.iov_base) + v.iov_len; };
  char* dest = reinterpret_cast<char*>(buffer_.AppendBuffer().data());
  if (!coalesce || vecs_.empty() || iovec_end(vecs_.back()) != dest) {
    if (IsVecFull())
      return nullptr;
    vecs_.push_back(iovec{dest, 0});
  }
  return dest;
}

void SinkReplyBuilder::PendingBatch::CommitInline(size_t written) {
  buffer_.CommitWrite(written);
  vecs_.back().iov_len += written;
  total_size_ += written;
}

void SinkReplyBuilder::PendingBatch::AppendRef(std::string_view str) {
  vecs_.push_back(iovec{const_cast<char*>(str.data()), str.size()});
  total_size_ += str.size();
}

void SinkReplyBuilder::PendingBatch::CopyExternalRefs() {
  for (size_t i = buffered_vec_cnt_; i < vecs_.size(); i++) {
    auto ib = buffer_.InputBuffer();
    if (vecs_[i].iov_base >= ib.data() && vecs_[i].iov_base <= ib.data() + ib.size())
      continue;  // this is a piece

    DCHECK_LE(vecs_[i].iov_len, buffer_.AppendLen());
    void* dest = buffer_.AppendBuffer().data();
    memcpy(dest, vecs_[i].iov_base, vecs_[i].iov_len);
    buffer_.CommitWrite(vecs_[i].iov_len);
    vecs_[i].iov_base = dest;
  }
  buffered_vec_cnt_ = vecs_.size();
}

base::IoBuf SinkReplyBuilder::PendingBatch::DetachBuffer() {
  return std::exchange(buffer_, base::IoBuf(buffer_.Capacity()));
}

void SinkReplyBuilder::PendingBatch::Reset(size_t additional_bytes) {
  size_t target_capacity = buffer_.Capacity();
  if (additional_bytes > 0)
    target_capacity = std::max(buffer_.Capacity() + additional_bytes, buffer_.Capacity() * 2);

  total_size_ = 0;
  buffer_.Clear();
  vecs_.clear();
  buffered_vec_cnt_ = 0;

  target_capacity = std::min(target_capacity, kMaxBufferSize);
  if (target_capacity != buffer_.Capacity())
    buffer_.Reserve(target_capacity);
}

MCReplyBuilder::MCReplyBuilder(util::FiberSocketBase* socket) : SinkReplyBuilder(socket) {
}

void MCReplyBuilder::SendValue(MemcacheCmdFlags cmd_flags, string_view key, string_view value,
                               uint64_t mc_token, uint32_t mc_flag, uint32_t ttl_sec) {
  SendValueImpl(cmd_flags, key, value, mc_token, mc_flag, ttl_sec);
}

void MCReplyBuilder::SendValue(MemcacheCmdFlags cmd_flags, string_view key,
                               const cmn::BorrowedString& value, uint64_t mc_token,
                               uint32_t mc_flag, uint32_t ttl_sec) {
  if (!cmd_flags.meta || cmd_flags.return_value)
    FlushIfBorrowWouldExceedLimit(value);
  SendValueImpl(cmd_flags, key, value, mc_token, mc_flag, ttl_sec);
}

template <typename T>
void MCReplyBuilder::SendValueImpl(MemcacheCmdFlags cmd_flags, string_view key, const T& value,
                                   uint64_t mc_token, uint32_t mc_flag, uint32_t ttl_sec) {
  ReplyScope scope(this);
  const size_t size = [&] {
    if constexpr (is_same_v<T, cmn::BorrowedString>) {
      tl_facade_stats->reply_stats.borrowed_string_sent_cnt++;
      return cmn::BorrowedStringOps::Get()->DecodedSize(value);
    } else {
      return value.size();
    }
  }();
  if (cmd_flags.meta) {
    string flags;
    if (cmd_flags.return_flags)
      absl::StrAppend(&flags, " f", mc_flag);
    if (cmd_flags.return_cas)
      absl::StrAppend(&flags, " c", mc_token);
    if (cmd_flags.return_ttl)
      absl::StrAppend(&flags, " t", ttl_sec);

    if (!cmd_flags.return_value) {
      WritePieces("HD ", flags, kCRLF);
      return;
    }
    WritePieces("VA ", size, flags, kCRLF);
  } else {
    DCHECK_LE(key.size(), kMaxBufferSize);
    WritePieces("VALUE ", key, " ", mc_flag, " ", size);
    if (cmd_flags.return_cas)
      WritePieces(" ", mc_token);
    WritePieces(kCRLF);
  }
  if constexpr (is_same_v<T, cmn::BorrowedString>) {
    return WriteBorrowedLine(value);
  } else if (size <= kMaxInlineSize) {
    WritePieces(value);
  } else {
    WriteRef(value);
  }
  WritePieces(kCRLF);
}

void MCReplyBuilder::SendSimpleString(std::string_view str) {
  if (str.empty())
    return;
  ReplyScope scope(this);
  WritePieces(str, kCRLF);
}

void MCReplyBuilder::SendLong(long val) {
  SendSimpleString(absl::StrCat(val));
}

void MCReplyBuilder::SendError(string_view str, std::string_view type) {
  last_error_ = str;
  SendSimpleString(absl::StrCat("SERVER_ERROR ", str));
}

void MCReplyBuilder::SendProtocolError(std::string_view str) {
  SendSimpleString(absl::StrCat("CLIENT_ERROR ", str));
}

void MCReplyBuilder::SendRaw(std::string_view str) {
  ReplyScope scope(this);
  WriteRef(str);
}

void RedisReplyBuilderBase::SendNull() {
  ReplyScope scope(this);
  IsResp3() ? WritePieces(kNullStringR3) : WritePieces(kNullStringR2);
}

void RedisReplyBuilderBase::SendSimpleString(std::string_view str) {
  ReplyScope scope(this);
  if (str.size() <= kMaxInlineSize * 2)
    return WritePieces(kSimplePref, str, kCRLF);

  WritePieces(kSimplePref);
  WriteRef(str);
  WritePieces(kCRLF);
}

void RedisReplyBuilderBase::SendBulkString(std::string_view str) {
  ReplyScope scope(this);
  if (str.size() <= kMaxInlineSize)
    return WritePieces(kLengthPrefix, uint32_t(str.size()), kCRLF, str, kCRLF);

  DVLOG(1) << "SendBulk " << str.size();
  WritePieces(kLengthPrefix, uint32_t(str.size()), kCRLF);
  WriteRef(str);
  WritePieces(kCRLF);
}

template <typename T>
requires std::is_same_v<T, std::string>
void RedisReplyBuilderBase::SendBulkString(T&& str) {
  DCHECK(!IsScoped());
  SendBulkString(std::string_view{str});
}
template void RedisReplyBuilderBase::SendBulkString(std::string&&);

void RedisReplyBuilderBase::SendLong(long val) {
  ReplyScope scope(this);
  WritePieces(kLongPref, val, kCRLF);
}

void RedisReplyBuilderBase::SendDouble(double val) {
  char buf[cmn::kMaxDoubleStrLen];
  static_assert(ABSL_ARRAYSIZE(buf) < kMaxInlineSize, "Write temporary string from buf inline");
  string_view val_str = FormatDouble(val, buf, ABSL_ARRAYSIZE(buf));

  if (!IsResp3())
    return SendBulkString(val_str);

  ReplyScope scope(this);
  WritePieces(kDoublePref, val_str, kCRLF);
}

void RedisReplyBuilderBase::SendBool(bool val) {
  if (!IsResp3())
    return SendLong(val);

  ReplyScope scope(this);
  WritePieces(val ? kTrueR3 : kFalseR3);
}

void RedisReplyBuilderBase::SendNullArray() {
  ReplyScope scope(this);
  IsResp3() ? WritePieces(kNullStringR3) : WritePieces("*-1", kCRLF);
}

constexpr static const char START_SYMBOLS2[4][2] = {"*", "~", "%", ">"};
static_assert(START_SYMBOLS2[unsigned(CollectionType::MAP)][0] == '%' &&
              START_SYMBOLS2[unsigned(CollectionType::SET)][0] == '~');

void RedisReplyBuilderBase::StartCollection(unsigned len, CollectionType ct) {
  if (!IsResp3()) {  // RESP2 supports only arrays
    if (ct == CollectionType::MAP)
      len *= 2;
    ct = CollectionType::ARRAY;
  }
  ReplyScope scope(this);
  WritePieces(START_SYMBOLS2[unsigned(ct)], len, kCRLF);
}

void RedisReplyBuilderBase::SendError(std::string_view str, std::string_view type) {
  // An error is a single line, but its text may quote client input. Replace line breaks with
  // spaces, so that the input cannot inject reply frames.
  string one_line;
  if (str.find_first_of("\r\n") != string_view::npos) {
    one_line = absl::StrReplaceAll(str, {{"\r", " "}, {"\n", " "}});
    str = one_line;
  }

  ReplyScope scope(this);

  if (type.empty()) {
    type = str;
    if (type == kSyntaxErr)
      type = kSyntaxErrType;
  }
  tl_facade_stats->reply_stats.err_count[type]++;
  last_error_ = str;

  if (!absl::StartsWith(str, "-")) {
    WritePieces("-ERR ");
  }

  // An enclosing scope may send the reply after `one_line` or a temporary of the caller is gone,
  // so copy the text instead of referencing it. Split it to fit the buffer.
  constexpr size_t kChunkSize = kMaxBufferSize / 2;
  while (str.size() > kChunkSize) {
    WritePieces(str.substr(0, kChunkSize));
    str.remove_prefix(kChunkSize);
  }
  WritePieces(str, kCRLF);
}

void RedisReplyBuilderBase::SendProtocolError(std::string_view str) {
  SendError(absl::StrCat("-ERR Protocol error: ", str), "protocol_error");
}

char* RedisReplyBuilderBase::FormatDouble(double d, char* dest, unsigned len) {
  DCHECK_GE(len, cmn::kMaxDoubleStrLen);
  cmn::FormatDoubleShortest(d, true, dest);
  return dest;
}

void RedisReplyBuilderBase::SendVerbatimString(std::string_view str, VerbatimFormat format) {
  DCHECK(format <= VerbatimFormat::MARKDOWN);
  if (!IsResp3())
    return SendBulkString(str);

  ReplyScope scope(this);
  WritePieces("=", str.size() + 4, kCRLF, format == VerbatimFormat::MARKDOWN ? "mkd:" : "txt:");
  if (str.size() <= kMaxInlineSize)
    WritePieces(str);
  else
    WriteRef(str);
  WritePieces(kCRLF);
}

std::string RedisReplyBuilderBase::SerializeCommand(std::string_view command) {
  return string{command} + kCRLF;
}

void RedisReplyBuilder::SendBulkStringBorrowed(const cmn::BorrowedString& bs) {
  ReplyScope scope(this);
  tl_facade_stats->reply_stats.borrowed_string_sent_cnt++;

  auto* ops = cmn::BorrowedStringOps::Get();
  size_t total = ops->DecodedSize(bs);

  DVLOG(1) << "SendBulkBorrowed " << total << " enc=" << unsigned(bs.encoding());
  FlushIfBorrowWouldExceedLimit(bs);
  WritePieces(kLengthPrefix, total, kCRLF);
  WriteBorrowedLine(bs);
}

void RedisReplyBuilder::SendBulkStringBorrowed(cmn::BorrowedString&& bs) {
  SendBulkStringBorrowed(static_cast<const cmn::BorrowedString&>(bs));
}

void RedisReplyBuilder::SendSimpleStrArr(const facade::ArgRange& strs) {
  ReplyScope scope(this);
  StartArray(strs.Size());
  for (std::string_view str : strs)
    SendSimpleString(str);
}

void RedisReplyBuilder::SendBulkStrArr(const facade::ArgRange& strs, CollectionType ct) {
  ReplyScope scope(this);
  StartCollection(ct == CollectionType::MAP ? strs.Size() / 2 : strs.Size(), ct);
  for (std::string_view str : strs)
    SendBulkString(str);
}

template <typename I> void RedisReplyBuilder::SendLongArr(absl::Span<const I> longs) {
  static_assert(std::is_integral_v<I>, "Must use integral type");
  ReplyScope scope(this);
  StartArray(longs.size());
  for (auto v : longs) {
    if constexpr (std::is_unsigned_v<I>)
      DCHECK_LE(uint64_t(v), uint64_t(std::numeric_limits<long>::max()));
    SendLong(v);
  }
}

template void RedisReplyBuilder::SendLongArr<long>(absl::Span<const long>);
template void RedisReplyBuilder::SendLongArr<long long>(absl::Span<const long long>);
template void RedisReplyBuilder::SendLongArr<int32_t>(absl::Span<const int32_t>);
template void RedisReplyBuilder::SendLongArr<uint32_t>(absl::Span<const uint32_t>);
template void RedisReplyBuilder::SendLongArr<uint64_t>(absl::Span<const uint64_t>);

void RedisReplyBuilder::StartArray(unsigned len) {
  StartCollection(len, CollectionType::ARRAY);
}

void RedisReplyBuilder::SendEmptyArray() {
  StartArray(0);
}

}  // namespace facade
