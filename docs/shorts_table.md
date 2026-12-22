# ShortsTable

`ShortsTable` (`src/core/shorts_table.h`) is a hash set of strings up to 63 bytes long. Each
member can have an optional TTL. It has an OAHSet-like interface. Instead of allocating each
member separately, it stores all the members of a bucket in a single heap block. Each bucket is
an `InplaceList` (`src/core/inplace_list.h`).

## Design

### Bucket: `InplaceList` (24 bytes)

```
word_    [0, 8)   PtrVector<char> word: data block pointer + usable size; tag bit = "chained"
metas    [8, 16)  one byte per slot: 0 = empty, else  raw(7) | expiry(6) | length(0-5)
hashes   [16, 24) one byte per slot: 8 hash bits below the bucket id
```

- **Data block:** holds the slots' data in slot order, with no gaps. A slot's data is its key
  bytes, followed by a 4-byte absolute expiry time when the expiry bit is set. Keys of 8 bytes or
  more are ascii-packed to `len - len/8` bytes.
- **Offsets:** computed from the meta bytes with SWAR. A lookup therefore knows its candidate
  slots from the header alone, while the block is still being prefetched.
- **Lookup:** compares all 8 meta bytes and all 8 hash bytes at once (an XOR followed by a SWAR
  zero-byte mask). It runs `memcmp` only on the candidates.
- **Chaining:** when all 8 slots are used, a new 24-byte link is allocated. Its pointer is stored
  in the first 8 bytes of the last link's block. Every link holds at least one member.
- **Single walk per operation:** `Find` and `AddUnique` return a 16-byte `Slot {link, idx}`,
  which `Erase`, `Replace` and `UpdateExpiry` take as input. `AddUnique` remembers the first link
  with a free slot during the lookup, then inserts there or appends a new link.

### Table: `ShortsTable`

- **Hashing:** rapidhash over the raw key. The bucket id is the top `cap_log` bits of the hash,
  and the hash byte is the next 8 bits.
- **Grow:** happens above an average of 8 members per bucket. Each old bucket is rehashed into
  its target buckets, and expired members are dropped.
- **Shrink:** happens below 1 member per bucket. It merges 2^bits buckets without rehashing: the
  hash byte `h` of `group[i]` becomes `i << (8 - bits) | h >> bits`.
- **TTL:**
  - `set_time(now)` sets the current time; 0 disables expiry.
  - The TTL API is `Add(key, ttl_sec, keepttl)`, `ExpiryTime(key)` and
    `SetExpiryTime(key, ttl_sec)`.
  - Expired members are invisible to `Contains`, `Scan` and `ExpiryTime`.
  - They are reclaimed lazily by `Erase`, by `Add` (which reuses their slot) and by `Grow`.
- **Scan:** the cursor is the top bits of a 32-bit value. A resize between calls may repeat
  members but never skips any.

## Memory

Average bytes per member over set sizes from 1K to 1M (in steps of ×1.1, without `Reserve`),
with no TTLs:

| Key length | ShortsTable | OAHSet | Saving |
|---|---|---|---|
| 10 | 15.6 | 24.6 | −37% |
| 32 | 36.1 | 40.6 | −11% |
| 63 | 66.9 | 72.6 | −8% |

The overhead is about 5 bytes per member: 3 bytes of header (24 bytes / 8 slots) plus allocator
rounding. A member with a TTL takes 4 more bytes.

## Performance

These numbers come from a release build, pinned to one CPU, taking the median of 3 runs. The
ratio is ShortsTable time divided by OAHSet time; below 1.0 means ShortsTable is faster.

| Benchmark | 1K/10 | 1K/32 | 1K/63 | 100K/10 | 100K/32 | 100K/63 |
|---|---|---|---|---|---|---|
| Get | 0.58 | 0.57 | 0.59 | 0.36 | 0.63 | 0.87 |
| Scan | 0.43 | 0.42 | 0.47 | 0.31 | 0.28 | 0.33 |
| Erase | 0.74 | 0.75 | 0.80 | 0.75 | 0.85 | 1.09 |
| Add (reserved) | 1.06 | 1.15 | 1.14 | 1.10 | 1.27 | 1.42 |
| AddGrow | 1.09 | 1.10 | 1.18 | 1.11 | 1.12 | 1.20 |
| Shrink | 1.22 | 1.25 | 1.28 | 0.97 | 1.02 | 1.21 |

- Lookups and scans are 1.2–3.5× faster, because the header filters candidates and a bucket's
  members share cache lines.
- Inserts are 6–42% slower, because each insert copies the bucket block. The cost grows with key
  length.
