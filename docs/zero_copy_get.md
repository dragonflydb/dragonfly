# Zero-Copy GET for Large Strings

A `GET` on a large string value in Dragonfly transports the user-visible
bytes from the shard's `CompactObj` storage to the client socket without
materializing the string anywhere in between. The shard does not allocate
a `std::string`; the reply builder does not buffer the full payload.

The borrowed pointer survives concurrent mutations of the same key via a
Copy-on-Write mechanism: a writer that races a reader installs a fresh
allocation on the `CompactObj` and leaves the old buffer owned by a
refcount-bearing pin, which is freed on the buffer's owning shard once
the last reader is done with it.

## Configuration

- `--get_zero_copy=true` enables borrowing for GET and MGET, including Memcached reads,
  for strings of at least 8 KiB. Small values still use the copy path.
- `--string_ascii_encoding=false` skips ASCII packing for newly written values. This can
  increase memory use. Keys and existing values keep their encoding. The default is true.
  Set it at startup, `CONFIG SET` does not support it.
- `--zero_copy_send=true` enables io_uring zero-copy sends for batches with
  at least 64 KiB of pinned raw strings on Linux 6.2 or later. It defaults to false.
  TLS and epoll continue to use ordinary writes. So do replies that would bring a thread over
  256 MiB of pending zero-copy bytes, and sends the kernel rejects over `RLIMIT_MEMLOCK`.
- `--tcp_rto_min_us=20000` requests a 20 ms retransmission floor on Linux TCP listeners.
  The default of zero keeps the OS setting. Test on the intended network before lowering
  the floor. A short floor can cause spurious retransmissions on higher-latency links.

## SSD reads

A large, page-aligned string read can go directly into a buffer owned by the string decoder.
The allocation contains a reference count immediately before the aligned data. The borrowed
view excludes page padding. Duplicate keys can share the read and hold independent pins.
The last reference frees this allocation on any thread, independently of the shard pin map.

A coalesced write makes a mutable copy. Readers already holding a pin see the original bytes.
Later readers get the modified value. Reads that join a pooled operation also take a copy.
MGET keeps results in their shard slots until all callbacks finish and discards completions
from superseded transaction attempts.

### Promotion to RAM

Use `--tiered_promotion_policy` at startup or `CONFIG SET tiered_promotion_policy never`
at runtime to control which cold string reads can bring a value back into RAM.

| Policy | Behavior |
| --- | --- |
| `second_hit` (default) | Mark the first disk fetch and promote on a later fetch. |
| `first_hit` | Try to promote on every disk fetch, including the first. |
| `never` | Serve the read from SSD without marking the value or promoting it. |

GET and MGET share this policy. Coalesced requests count as one disk fetch. STRLEN does
not fetch the payload. Changing the policy preserves existing marks. Promotion still
requires enough RAM above `tiered_upload_threshold` and pauses during snapshots.
Writes, explicit restores and background bin maintenance use their own upload rules.

## Threading model

Dragonfly's shared-nothing design pins each shard to a single proactor
thread with a thread-local mimalloc heap. A connection is bound to one
proactor; `GET` for a foreign key hops to the owning shard via
`SingleHopT(cb)`, then resumes on the connection's proactor for reply
construction. The socket write itself is fiber-synchronous but may
yield the fiber while waiting on the kernel — other commands on the
same shard can run during that window. While mimalloc supports cross-thread
frees, the design routes in-memory string deallocations back to the owning
shard so we can track memory usage consistently.

## Building blocks

### `detail::LargeString`

The 16-byte storage for non-inline raw strings in `CompactObj`:

```cpp
struct LargeString {
  void* ptr;                   // mimalloc allocation on owning shard
  uint64_t sz : 56;            // current length in bytes
  uint64_t read_pending : 1;   // at least one outstanding read pin
  uint64_t reserved : 7;
};
```

`read_pending` is set when one or more readers hold a borrowed view
into `ptr`. While the bit is set, `LargeString::SetString` and
`LargeString::Free` do not deallocate `ptr` directly; they look it up
in the thread-local pin registry and hand the buffer off to the matching
`PendingRead` entry (which becomes the sole owner of the buffer until the
last reader unpins).

`LargeString::DefragIfNeeded` returns false (no defrag) while
`read_pending` is set — a reallocation would invalidate outstanding
borrowed views.

`LargeString::AppendString` mutates in place and would corrupt pinned
readers; it `CHECK`s `!IsReadPending()`. The only caller is
`rdb_load`, which never produces values that have been pinned.

### `cmn::BorrowedString`

Move-only owning handle for a borrowed bulk string (`src/common/borrowed_string.h`).
Carries the encoded view, an encoding tag (0 = raw, non-zero = packed), and an
opaque pin. The user-visible decoded size is computed on demand by
`BorrowedStringOps::DecodedSize` (the encoding plus the packed view determine
it, so no need to store it in the handle). The destructor releases the pin via
the registered `BorrowedStringOps`.

`CompactObj::TryBorrow()` pins an in-memory string. A tiered string decoder can also
supply a pin. Calling `Clone()` retains a second handle to the same bytes.

### `cmn::BorrowedStringOps`

Abstract interface set once by `CompactObj::InitThreadLocal`. The destructor of
`BorrowedString` detaches the pin and calls `Release(void*)` to decrement its
refcount; `DecodeChunk(...)` unpacks up to `max_count` bytes of an ASCII-packed
source into a destination buffer and returns the number of bytes written
(non-final chunks may be smaller than `max_count` due to alignment).

This is the only seam between `common/` (or `facade/`) and the core internals:
the concrete impl (`CompactObjBorrowOps`, file-local in `compact_object.cc`)
casts the pin to `PendingRead*` and calls `detail::ascii_unpack_fast` — callers
outside `core/` never see either type.

### `CompactObj::TryBorrow`

Returns a `cmn::BorrowedString` iff this `CompactObj` holds a large raw
or packed string; otherwise `std::nullopt` (caller falls back to
`GetSlice`/`ToString`).

```cpp
std::optional<cmn::BorrowedString> CompactObj::TryBorrow() const;
```

On success: stamps `read_pending` on the `LargeString` (via a controlled
`const_cast` — the bit is bookkeeping, not part of the logical value) and
registers a `PendingRead` in the thread-local pin map. The returned
`BorrowedString` owns a reference and releases it at destruction.

### Pin registry

Lives in `compact_object.cc`'s thread-local scope alongside `local_mr`.
Not exposed beyond a handful of `CompactObj` static methods; `EngineShard`
only invokes the periodic drain.

```cpp
// compact_object.cc (internal)
struct PendingRead {
  const void* ptr;
  std::atomic<uint32_t> refcnt;
  bool orphaned;

  void UnpinRead();  // release-store fetch_sub; caller must not touch pin after
};
```

The map is single-threaded — only the owning thread mutates it. Other
threads retain pins via `Clone()` and release them via the handle destructor.
There is no queue: `UnpinRead` is a single release-store `fetch_sub`,
and the owning thread reaps refcnt==0 entries by iterating the map.

Why no cross-thread queue: an earlier design pushed pins onto an MPSC
free list when refcnt hit zero, but that allowed the same pin to be
pushed twice if a new reader pinned the same buffer between the
unpin-to-zero and the drain. Map iteration avoids the race entirely
and costs O(N) per drain where N is the number of in-flight reads on
this thread — small in practice (one pin per active GET reply).

Public surface:

- `CompactObj::TryBorrow()` — owning thread. Entry point for callers.
  Stamps `read_pending`, registers pin, returns the owning `BorrowedString`.
- `CompactObj::DrainPendingReads()` — owning thread, static. Iterates
  the map, reaps zero-refcnt entries: frees orphaned buffers, erases the
  slot, deletes the entry. Called periodically from `EngineShard::Heartbeat`.

When a writer replaces pinned storage, it marks the entry orphaned. The next drain after
the last unpin removes the entry and frees the old bytes.

### Reply builder integration

Redis and Memcached builders decode packed strings into scratch space in chunks. For raw
values they add an iovec and retain a pin. This allows pipelined replies to share a write
even after the original command or captured payload is gone. The builder flushes mixed
batches before caller-owned views expire and limits batched borrows to 64 MiB. A larger
single value flushes on its own.

### Kernel send lifetime

When all external iovecs are pinned, eligible sends can use `WriteSomeZeroCopy`. The fiber
resumes when the kernel accepts bytes. Each outstanding send holds a shared lease on the
pins and framing buffer until the kernel reports that the pages are safe to reuse. Partial
writes share the lease. Shutdown waits up to 100 ms for pending leases. After that, their replies
and values are kept until the process exits.

In `INFO STATS`, compare `borrowed_strings_sent_total` with `zero_copy_send_bytes`.
The byte count includes sends the kernel copied internally. Check `zero_copy_copied_sends`
and `zero_copy_fallbacks` alongside it. `zero_copy_pending_bytes` counts logical payload
bytes and framing capacity held by outstanding leases, including repeated references.

## Concurrency picture

A write racing a read on the same key. Shard A is the buffer's owning
thread; Connection X's proactor is the IO thread constructing the GET reply.

```mermaid
sequenceDiagram
    autonumber
    participant A as Shard A (owning thread)
    participant X as Connection X (proactor)

    Note over A: GET k callback
    A->>A: bs = pv.TryBorrow()<br/>(stamps read_pending, registers pin in tl.pin_map)
    A-->>X: BorrowedString{view, pin} (via SingleHopT return value)

    X->>X: Queue raw iovec and retain a pin

    Note over A: concurrent SET k newval (other connection hops to A)
    A->>A: LargeString::SetString sees read_pending=1
    A->>A: lookup old_ptr in tl.pin_map,<br/>mark orphaned
    A->>A: allocate fresh buffer, clear read_pending

    X->>X: Last send releases the pin after the kernel releases the pages

    Note over A: Heartbeat
    A->>A: DrainPendingReads()<br/>refcnt==0 + orphaned → deallocate old buffer
```

If no mutation occurs between borrow and unpin, the drain finds the
entry with `orphaned=false` and just removes the map slot; the
`CompactObj` continues to own the buffer through its normal lifecycle.

## Race conditions and safety

### Drain vs re-pin

If `UnpinRead` decrements an entry's `refcnt` to zero and another
reader's `TryBorrow` bumps it back to 1 before the next drain, the
drain's iteration observes `refcnt > 0` under acquire ordering and
skips the entry. The map slot continues to point at the same entry;
the new reader's eventual unpin brings it back to zero and the
following drain cycle reaps it. No double-free.

### Post-drain mutation

The `LargeString::read_pending` bit can outlive the corresponding map
entry — after the last reader unpins and the drain has removed the
non-orphaned entry, the bit remains set on the `CompactObj`'s
`LargeString`. A subsequent mutation looks `ptr` up in `tl.pin_map`,
doesn't find it, and falls through to the normal deallocate.

This is safe because the "not found" outcome only happens when no
reader pinned the same address between the unpin-to-zero and the
mutation. If `tl.pin_map` doesn't contain `ptr` at mutation time,
every prior pin's `refcnt` is zero AND no new pin has executed —
nothing is reading `ptr`, and the deallocate is safe. The bit being
stale-set is harmless.

### Defrag

The defrag task would reallocate a `LargeString` buffer in place and
invalidate any outstanding borrowed views. `DefragIfNeeded` returns
false (no defrag) when `read_pending=1`. Once the pins clear, the
next defrag pass picks up the same value.

### Cross-thread free

A pin allocated on shard A but unpinned by a different IO thread is
reaped from A's `tl.pin_map` on A's next drain. After the final decrement in
`UnpinRead`, the IO thread no longer accesses the pin. A can delete the entry
when the drain observes `refcnt == 0`.
The buffer is freed on A's thread via its mimalloc heap, matching where the buffer was allocated.

### Capture and replay

Captured payloads keep a pin until destruction. During replay the builder retains its own
pin for each raw string so a delayed flush can outlive the capture.

## Tag / flag / counter reference

| Symbol | Where | Meaning |
|---|---|---|
| `LARGE_STR_TAG` | `CompactObj::TagEnum` | Heap-allocated raw large string |
| `read_pending` | `detail::LargeString` | One or more readers may be borrowing `ptr` |

## File map

| Concern | File |
|---|---|
| `BorrowedString`, `BorrowedStringOps` interface | `src/common/borrowed_string.h` |
| `read_pending` bit, `TryBorrow`, pin registry, `DrainPendingReads`, `CompactObjBorrowOps` | `src/core/compact_object.{h,cc}` |
| `SendBulkStringBorrowed`, `WriteDecodedAscii` | `src/facade/reply_builder.{h,cc}` |
| Capture/replay override, `Payload` variant alternative | `src/facade/reply_capture.{h,cc}`, `src/facade/reply_payload.h` |
| HTTP-API visitor materialization | `src/server/http_api.cc` |
| Tests | `src/core/compact_object_test.cc` |
