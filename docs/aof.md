# Sharded Append-Only File (AOF) Design

> **Status:** design proposal. Nothing described here is implemented yet.

This document proposes durable, log-based persistence for Dragonfly, built on the per-shard
journal that replication already uses. Each shard writes its own append-only log, and periodic
snapshots (checkpoints) keep the logs bounded.

The document has two parts:
- **[Part 1: High-Level Design](#part-1-high-level-design)** describes the approach, the
  guarantees and the staging. It is the part to agree on first.
- **[Part 2: Detailed Design](#part-2-detailed-design)** collects the low-level mechanics:
  formats, ordering rules and crash handling. It is intentionally incomplete. Each section ends
  with the edge cases that are known but not yet resolved.

## Table of Contents

**Part 1: High-Level Design**

- [Motivation](#motivation)
- [Goals and Non-Goals](#goals-and-non-goals)
- [Definitions](#definitions)
- [Building Blocks We Reuse](#building-blocks-we-reuse)
- [Architecture](#architecture)
- [Write Path](#write-path)
- [Checkpoints](#checkpoints)
- [Replay](#replay)
- [MVP Guarantees and Restrictions](#mvp-guarantees-and-restrictions)
- [Later Stages](#later-stages)
- [Phasing](#phasing)

**Part 2: Detailed Design**

- [On-Disk Format](#on-disk-format)
- [Writer](#writer)
- [I/O Mode](#io-mode)
- [Checkpoint Protocol](#checkpoint-protocol)
- [Replay Protocol](#replay-protocol)
- [Corruption Scenarios Not Covered](#corruption-scenarios-not-covered)
- [Later Stages in Detail](#later-stages-in-detail)
- [Configuration and Observability](#configuration-and-observability)
- [Implementation Map](#implementation-map)
- [Testing](#testing)
- [Open Questions](#open-questions)

---

# Part 1: High-Level Design

## Motivation

Today Dragonfly persists data only through point-in-time snapshots (RDB/DFS). A crash loses
every write made since the last snapshot. Valkey solves this with AOF, but its AOF is a single
global log. Dragonfly's shared-nothing architecture ([df-share-nothing.md](df-share-nothing.md))
lets each shard write its own log, so there is no global serialization point. Writing into
multiple files also maps well onto modern disks and filesystems that keep several I/O queues.

## Goals and Non-Goals

Goals:
- **Configurable durability.** The MVP loses at most a short window of writes on a crash. A later
  stage adds an `always` mode in which every acknowledged write survives a crash.
- **No cross-shard state on the write hot path.**
- **Bounded log size without operator intervention.** The log is reduced periodically subject to
  implementation policies.
- **Fast recovery.** Shards replay their logs in parallel.

Non-goals:
- The epoll backend. AOF requires io_uring to allow async writes without throttling the request
  flow.
- Loading or producing Valkey-format AOF files.
- Remote or tiered AOF storage (S3). The AOF is local only.
- A hard bound on disk usage. A full disk surfaces through metrics and the error policy.
- Detecting media corruption of data that was already synced (see
  [Corruption Scenarios Not Covered](#corruption-scenarios-not-covered)).

## Definitions

Terms are per shard unless stated otherwise.

- **Journal record:** one serialized write as produced by `JournalSlice`. The AOF stores these
  bytes unchanged.
- **LSN:** the journal's per-shard sequence number of a record.
- **Block:** a header with a CRC followed by one or more journal records. The unit of writing
  and of validation.
- **Segment:** one AOF file of one shard: a header followed by blocks.
- **Chain:** the segments of one shard that replay reads, starting at the checkpoint's cut.
  Normally a single segment.
- **Spare segment:** a segment prepared in the background, so that rotation never waits on file
  creation.
- **`durable_lsn`:** the end of the prefix of records covered by a completed `fdatasync`.
- **Base:** a full snapshot of the dataset, taken at a checkpoint's cut.
- **Cut LSN (`L_i`):** shard i's first record after the base's point-in-time cut.
- **Checkpoint:** a committed base plus its per-shard cut LSNs.
- **Manifest:** the file naming the current base and each shard's cut. Replaced atomically.
- **Global command:** a journaled global transaction (`CO::GLOBAL_TRANS`) that writes a record
  on every shard: FLUSHALL, FLUSHDB, FLUSHSLOTS, FT.CREATE, FT.ALTER, FT.DROPINDEX and
  FT.SYNUPDATE. A `CO::NO_AUTOJOURNAL` global transaction that records itself on one shard only,
  such as MOVE, is *not* a global command for replay.

## Building Blocks We Reuse

- **The journal serializes each record once and fans it out.** `JournalSlice::AddLogRecord`
  ([journal_slice.cc](../src/server/journal/journal_slice.cc)) assigns each record a per-shard
  LSN and hands it to every registered `JournalConsumerInterface`. AOF becomes a third consumer,
  after `ReplicaStreamer` and `SlotMigrationStreamer`.
- **Journal records replay independently per shard.** Global commands (FLUSHALL, FT.CREATE, ...)
  are the exception. Replicas already pair them across shards with a barrier
  (`DflyShardReplica::ExecuteTx` in [replica.cc](../src/server/replica.cc)).
- **Journal records are almost deterministic.** TTLs are journaled as absolute times, and expiry
  and eviction are journaled as `DEL`. Commands still compare deadlines with their transaction's
  clock, though: `SET ... PXAT T` or `PEXPIREAT` with an elapsed `T` deletes the key. A log
  replayed hours later needs special handling for such deadlines (see [Replay](#replay)).
- **Snapshots are point-in-time per shard.** Replication full sync already starts a journal
  consumer exactly at the snapshot's cut ([snapshot.cc](../src/server/snapshot.cc)). That is
  the "base + log from LSN L" model AOF checkpoints need.

## Architecture

```
            shard thread i
  tx ──► journal::RecordEntry ──► JournalSlice (LSN_i, one serialization)
                                        │ ConsumeJournalChange / ThrottleIfNeeded
             ┌──────────────────────────┼──────────────────────────┐
      ReplicaStreamer          SlotMigrationStreamer          AofStreamer (new)
             │                          │                          │
    BufferedSocketWriter       BufferedSocketWriter         AofSegmentWriter (new)
             ▼                          ▼                          ▼
       replica socket            target node socket            segment files
```

- **`AofStreamer`** is a new journal consumer, one per shard. It batches journal records into
  blocks.
- **`AofSegmentWriter`** owns the shard's segment files. It issues writes and syncs through
  io_uring on the shard's own proactor.
- **AOF LSN = journal LSN.** There is no second sequence number.
- **`JournalApplier`** is the apply logic, extracted from `DflyShardReplica::ExecuteTx`. Replica
  stable sync and AOF replay both use it.

All files live in `--dir`, next to the regular snapshot files:

```
appendonly.manifest                   # source of truth: path of the base and per-shard cuts
dump-*.dfs                            # base: a regular snapshot, referenced by path
appendonly-base-<ckpt>-*.dfs          # base written by an automatic checkpoint (AOF-owned)
appendonly-<shard>-<seq>.aof          # segment files, one chain per shard
```

## Write Path

1. The shard appends each journal record to an in-memory **block**.
2. The block is **sealed** when it reaches about 8KB, or at the latest on the shard's heartbeat
   (10ms by default). Each sealed block becomes one async write at a fixed file offset. Writes
   go through the page cache and may be in flight in parallel.
3. Every shard runs `fdatasync` on its log periodically (every second in the MVP). Replies are
   never delayed.
4. **Backpressure.** If the shard's unwritten AOF buffers exceed `--aof_max_buffered_bytes`,
   the shard throttles, as it does for a slow replica.
5. **Errors.** A failed write or sync stops the shard's log: replay would discard everything
   after the hole anyway. The server keeps serving, and the next successful checkpoint resumes
   the log in a new segment.

Details: [Writer](#writer) and [I/O Mode](#io-mode).

## Checkpoints

A log only stays bounded if old records can be deleted, and they can be deleted only once a newer
snapshot contains their effects. A **checkpoint** is such a snapshot (the **base**) together with
the LSN at which it was cut on each shard.

- **Every local save is a checkpoint.** While AOF is on, SAVE, BGSAVE, `--snapshot_cron` and the
  automatic trigger all produce a checkpoint. There is no separate rewrite command. Saves to S3
  or other cloud storage stay plain saves in the MVP.
- **The manifest references the base by path.** A user's save stays an ordinary dump file,
  under the user's own retention policy. Automatic checkpoints write AOF-owned bases instead.
- **Rotation at the cut.** Each shard starts a new segment exactly at the checkpoint's cut. Once
  the new manifest is committed, garbage collection deletes every older segment as whole files,
  and the old base if the AOF created it.
- **Automatic trigger.** A checkpoint runs when the log outgrows
  `max(--aof_rewrite_min_size, base_size * --aof_rewrite_percentage / 100)`, as in Valkey.

This plays the role of Valkey's `BGREWRITEAOF`: the new base comes from memory, not from the old
log, and the snapshot's point-in-time cut replaces `fork()`.

Details: [Checkpoint Protocol](#checkpoint-protocol).

## Replay

When AOF is enabled and a manifest exists, startup loads the base that the manifest names, and
ignores `--dbfilename` for loading. (`--dbfilename` still names the files that saves write, so
bases are usually regular dumps.) Startup then proceeds as follows:

1. Enter `LOADING`.
2. Load the base.
3. Replay each shard's segment chain from its cut LSN, all shards in parallel, through
   `JournalApplier`. Keys are routed to their current owner, so the shard count can change
   between runs.
4. Global commands synchronize across the chains with a barrier.
5. Each chain recovers its **longest valid prefix**. Whatever follows the first invalid block is
   discarded and truncated.
6. Resume logging, or run a fresh checkpoint when the old chains cannot simply be continued (for
   example, after a shard-count change).
7. Enter `ACTIVE`.

**Time-based commands** need special handling, because replay can run long after a deadline the
original command still had ahead of it. Suspending background expiry is not enough, because
commands such as `SET ... EXAT` themselves delete a key whose deadline has passed. Two options are
under consideration (see [Time-based commands](#time-based-commands)):
- **No expiry during replay:** commands store a past deadline instead of deleting, as Valkey does
  while loading its AOF.
- **Logical time:** persist each record's original time, and replay it with the clock pinned to
  that time.

On the first start with `--aof` there is no manifest yet. The server loads `--dbfilename` as
usual, and that dump becomes the first base (adopted directly, or through an initial
checkpoint), because the load bypasses the journal.

Details: [Replay Protocol](#replay-protocol).

## MVP Guarantees and Restrictions

**Loss window.** Replies do not wait for the disk, so the window is best effort, not a hard bound:
- A **process crash** (segfault, OOM kill, `kill -9`) loses the open block (about one heartbeat
  of writes) and sealed blocks whose writes had not completed. Completed writes are in the page
  cache and survive.
- An **OS crash or power loss** loses about the last second of writes, plus anything still queued
  or in flight.
- A slow device can stretch both windows. Metrics show when that happens.

**Consistency after a crash:**
- Each shard recovers a prefix of what it wrote. Global commands are the exception: one that
  survives on any shard is applied on all of them.
- Transactions are not atomic across a crash. A MULTI/EXEC or script can be applied partially,
  and a multi-shard transaction can be applied on some shards only. Replication gives the same
  guarantee today. Later stages close these gaps.

**Restrictions,** lifted by later stages:
- AOF can be enabled only at startup (`--aof`), not through `CONFIG SET`.
- Not supported on replicas. `DFLY LOAD` and `DEBUG RELOAD` are rejected.
- Default namespace only.

## Later Stages

- **[Fsync policy](#fsync-policy).** Configurable `--aof_fsync`: `always` (group commit;
  replies wait until durable), `everysec` (the MVP behavior) and `no`.
- **[Atomic groups](#atomic-groups).** Mark single-shard transaction boundaries in the log, so
  replay applies a MULTI/EXEC or script either whole or not at all.
- **[Re-base](#re-base).** Support the paths that change data without going through the journal
  (enabling AOF at runtime, replicas, `DFLY LOAD`) by taking a checkpoint after them.
- **[Multi-shard tail atomicity](#multi-shard-tail-atomicity).** Hold back a multi-shard
  transaction at the tail until every participating shard's part is known to be present.
- **[Other extensions](#other-extensions).** Direct I/O, partial replica sync from AOF segments,
  S3 saves as checkpoints, a repair tool.

## Phasing

1. **MVP:** log, checkpoints and replay. The log is useless without checkpoints, so they ship
   together.
2. **Fsync policy:** `always` with group commit, and `no`.
3. **Atomic groups.**
4. **Re-base:** `CONFIG SET appendonly`, AOF on replicas, `DFLY LOAD` and `DEBUG RELOAD`.
5. **Optional:** multi-shard tail atomicity, size-based rotation, direct I/O, partial sync from
   AOF, repair tool.

---

# Part 2: Detailed Design

This part records the mechanics worked out so far. It is a working draft: any of it can change
during implementation, and it does not try to resolve every case. Each section ends with an
**Open edge cases** list. A newly found edge case belongs on that list; it does not need a full
solution in this document.

## On-Disk Format

### Directory

AOF files live in `--dir`, next to the regular snapshot files. Local saves are written to `--dir`
as well (`SaveStagesController::BuildFullPath`), so every local save can serve as a base. AOF
requires a local `--dir`; with a remote one (`s3://...`) it refuses to start. A separate
`--aof_dir` is a later extension (see [Other extensions](#other-extensions)).

### Segment header

Written and synced when the segment is prepared as a spare, before any block. It is 64 bytes,
fixed-width little-endian:
- magic `DFAOF1` (6 bytes, includes format version)
- `shard_id` (u32), `shard_count` (u32), segment `seq` (u64)
- `segment_uid` (u64): a random id per prepared file. It seeds the block CRCs, so a block
  validates only in the segment it was written to.
- `reserved` (30 bytes, always 0), for later fields such as a per-run id
- header CRC32C (u32) over the first 60 bytes

The start LSN is not in the header, because it is unknown when the spare is prepared. The first
block's `first_lsn` gives it.

### Blocks

```
[u64 total_block_bytes][u32 crc32c][u64 first_lsn][u32 n_records][u8 flags][payload]
```

- The header is 25 bytes, fixed-width little-endian. `total_block_bytes` covers the whole
  block, header included. The payload is capped at 8KB (`kAofBlockBytes`).
- `payload` is the journal records' bytes (`JournalItem::data`) back to back, with no
  per-record framing. Records are self-delimiting (a `SELECT` prefix where needed, then its
  opcode; a PING is the opcode alone, and every field is length-prefixed).
- A record can span blocks: when it does not fit, the block is filled, sealed, and the record
  continues in the next one, so a huge record spans many blocks. Replay therefore joins the
  payloads of consecutive blocks and decodes them as one stream, like a socket.
- `first_lsn` is the LSN of the first record with any bytes in the block, a continued one
  included. `n_records` counts the records that end in the block; a middle block of a huge
  record has `n_records = 0`. For consecutive blocks, `next.first_lsn == prev.first_lsn +
  prev.n_records` always holds.
- With the logical-time option for [Time-based commands](#time-based-commands), each record
  also carries its original time. How the block encodes it is an open edge case below.
- `crc32c` covers, in this order, `segment_uid`, `payload`, then `total_block_bytes`, `first_lsn`,
  `n_records` and `flags`, each integer in its little-endian on-disk encoding. The CRC field
  itself is not covered. The payload comes before the header fields so the CRC can be computed
  incrementally: `segment_uid` seeds it when the block opens, each appended record extends it,
  and the fields known only when the block is sealed are fed last. The on-disk layout is
  unchanged; only the order of the CRC input differs from the layout.
- `flags`: bit 0 (starts with continuation) means the payload begins with the rest of a record
  from the previous block; bit 1 (ends with partial) means the payload ends with a record that
  continues in the next block. A record that exactly fills a block is not partial. Atomic groups
  use another bit later.
- A block is valid only if `total_block_bytes >= 25`, it fits in the rest of the file, its CRC
  matches, and `first_lsn` is the expected next LSN (by the rule above). A zero
  `total_block_bytes` (a hole or unwritten space) is invalid.
  Replay checks the bounds before reading or allocating.

### Manifest

A small text file, replaced atomically (write temp file, fsync, rename, fsync the directory). It
contains:
- format version and `shard_count`
- current checkpoint id, the base's path (relative to `--dir`) and format (DFS or RDB), and
  whether the base is AOF-owned
- the cut's logical time, `cut_time_ms` (logical-time option only)
- per shard: `cut_seq` (the first segment to read) and `cut_lsn`
- a `bootstrapping` state for the very first start (see [Bootstrap](#bootstrap))

Segments describe themselves, so rotation never touches the manifest. Only a checkpoint commit
does.

Base files store each shard's cut in aux fields: the cut LSN in `aof-cut-lsn` (replacing the
always-zero `aof-preamble`) and the cut segment in `aof-cut-seq` (and, with the logical-time
option, the cut's time in `aof-cut-time`). Replay takes the cuts from the base itself, so a base
is never paired with the wrong cuts:
- A save that reuses a file name renames its new dump over the old base before it commits the
  manifest. After a crash in between, the old manifest points at the new dump. Replay still uses
  that dump's own cuts and starts reading at its own cut segment, so the old segments are never
  read, whether they are torn or damaged by a failed sync.
- A dump written before AOF was enabled (see [Bootstrap](#bootstrap)) has no aux fields. The
  manifest's `cut_lsn` and `cut_seq` (and `cut_time_ms`) apply to it.

**Open edge cases.**
- **Encoding logical time** (logical-time option only). A `base_time_ms` in the block header
  plus a varint delta per record (which requires per-record framing in the payload), or a time
  field in the journal record itself (which also changes the replication format).
- Very large records. A single journal record can be gigabytes (`max_bulk_len` bounds each
  argument, not the record). Records already span blocks; still open is batching many blocks
  into one write, so a 1GB record does not cost about 125k ring submissions.
- Format versioning and upgrade rules, for both segments and the manifest.
- The exact manifest grammar.
- The block size (8KB `kAofBlockBytes`) needs benchmarking.

---

## Writer

### Appending and sealing

- `ConsumeJournalChange(item)` runs on the shard thread, possibly inside an atomic section, and
  must not preempt. It appends the record's bytes to the open block.
- `ThrottleIfNeeded()` runs after records, where the journal allows a flush (outside
  `DisableFlushGuard`). It seals the open block if it reached `kAofBlockBytes`, and applies
  backpressure. It does not seal on every call; that would produce one block per record.
- **The heartbeat seals small blocks.** `EngineShard::Heartbeat()` seals whatever is open, at
  its very top, before the checks that make it skip its other work. A small block therefore
  waits about one heartbeat period (`1000 / --hz` ms), plus however long the previous heartbeat
  ran. That is not a hard bound (see the edge cases). Sealing on every loop iteration would instead
  issue tiny writes that rewrite the same page over and over.
- **Sealing** assigns the block the next file offset and submits it as one async write, without
  waiting for earlier writes. The buffer lives until the write completes.

Parallel writes are safe because a file write carries its own offset; order is encoded in the
offset, not in submission order. They also let the kernel merge adjacent writes.

This mirrors Valkey's `everysec`, which writes its buffer on every event-loop iteration and runs
`fsync` once per second: process crashes are far more common than machine crashes.

### Completion tracking and backpressure

- In-flight writes sit in a FIFO ordered by offset. Completions can arrive out of order;
  `written_lsn` advances over the contiguous prefix of completed writes, and their buffers are
  released.
- A short write is resubmitted for the remaining bytes.
- Backpressure counts every AOF buffer that is not yet written: sealed but not submitted, or in
  flight. Above `--aof_max_buffered_bytes`, the shard waits on
  an `EventCount` that completions notify, like replication throttling in
  `BufferedSocketWriter`.

### Sync

Every `kFSyncMs` (1s), if the active segment has completed but unsynced writes:
1. Set `sync_target` to the end of the contiguous completed prefix *within the active segment*.
2. Issue an async `fdatasync`. At most one is in flight per shard.
3. On completion, advance `durable_lsn`. It combines the active segment with the ones before it,
   so it is read on the shard thread only. That is enough for `everysec`; `always` needs an atomic
   copy that connection threads can wait on (see [Fsync policy](#fsync-policy)).

An `fdatasync` covers one file, and only writes completed before it was issued. So during a
rotation, `durable_lsn` enters the new segment only after the old segment's final sync.

### Rotation and spare segments

A shard rotates only at a checkpoint cut and when the log resumes after a restart. There is no
size-based rotation.

Each shard keeps two segment writers: the **active** one, which receives the records, and the
**spare**, an empty next segment prepared in the background.

- A rotation seals the open block and switches the records to the spare. It never yields and
  never creates a file: a checkpoint first waits until every shard's spare is ready, and only then
  takes the cut. A shard without a spare fails the checkpoint before the cut.
- The next block goes into the spare, right after its header.
- In the background, the old writer drains its writes, issues its final `fdatasync` and closes.
  Then the next spare is prepared.
- **Spare preparation:** create `<segment>.tmp`, write and `fdatasync` the header, link it to its
  final segment name (never replacing an existing segment), remove the tmp name, and `fsync` the
  directory. A final name thus only ever points at a file whose header is durable, and no
  directory fsync sits on the write path.
- No zero-filling and no `fallocate` (see [I/O Mode](#io-mode)).
- A clean shutdown deletes the unused spare.
- A header-only file is an **empty segment**. A crash can leave several in a row (an unused spare,
  an active segment that never got a block). Replay skips them.

### Clean shutdown

Seal and submit the open block, wait for in-flight writes, sync once. The log ends at a block
boundary, and replay has nothing to discard.

### Error handling

**What the MVP does.** No I/O is retried. A failed write leaves a hole, and replay discards
everything after the first hole, so writing on is pointless.
- **Write or sync failure.** The segment's writer keeps its first error and drops every later
  record. `durable_lsn` stops at what that segment had synced. A failed `fsync` could not be
  retried anyway: Linux may already have dropped the dirty pages, so a later sync can succeed
  without the data ("fsyncgate", PostgreSQL 2018).
- **Recovery.** A successful checkpoint whose cut is *after* the failure, because its base comes
  from memory. Its rotation continues the log in a fresh segment, and its commit makes the broken
  segment garbage. Until it commits, `durable_lsn` does not advance past the broken segment.
- **Spare failure.** A spare that fails to open means the disk is failing, as above, and is not
  retried. The shard's log goes on in the active segment, but every later checkpoint fails before
  its cut, so only a restart recovers.
- **Clients.** The server keeps serving reads and writes. Writes accepted while the log is
  stopped are lost if the server restarts before a checkpoint. `INFO persistence` reports the
  failure as `aof_last_write_status:err` until a checkpoint clears it.

**Possible directions.**
- Schedule a checkpoint right after a failure, or right after the one in progress, instead of
  waiting for the next trigger.
- Stricter error policies: reject writes until a checkpoint clears the state (like Redis's
  `MISCONF`), or exit.
- Retry a failed spare, for example on the next checkpoint, so freeing disk space can recover the
  log without a restart.

**Open edge cases.**
- Which error policies to offer (keep serving, reject writes, exit), and which one is the
  default under `always`, where serving writes that cannot become durable breaks the contract.
- Should backpressure ever give up (for example after a timeout) instead of stalling the shard?
- Unsynced data that already left AOF's buffers sits in the page cache, and is bounded only by
  the kernel's dirty-page throttling (`vm.dirty_*`, cgroup writeback). Decide whether that is
  enough.
- Disk full: a checkpoint needs space too, so it may not be able to recover the shard.
- The heartbeat is not a reliable sealing clock. `--hz <= 0` disables it (`GetPeriodicCycleMs`),
  and one iteration can stall the next, for example while it blocks on keyspace-notification
  backpressure. Either require a positive `--hz` and accept the stalls, or give AOF its own flush
  timer.
- Verify that no `DisableFlushGuard` section can span a heartbeat, so the heartbeat never seals
  inside one.
- Cap io-wq workers (`IORING_REGISTER_IOWQ_MAX_WORKERS`) so that a stalled disk does not spawn
  many kernel threads.

---

## I/O Mode

Segments use page-cache I/O (`O_WRONLY | O_CLOEXEC`, no `O_DIRECT`).

- **Why not O_DIRECT.** Blocks are often a few hundred bytes. With 4K alignment, every write
  would either rewrite the partial tail page (write amplification, and a torn rewrite can destroy
  durable bytes) or pad to 4K (wasted space). O_DIRECT also still needs `fdatasync`. A direct I/O
  mode remains a later option.
- **No preallocation.** Zero-filling halves effective bandwidth. `fallocate` has latency and
  leaves unwritten extents whose conversion is a metadata change anyway. Each `fdatasync` then
  also commits the new file size, which is negligible at one sync per second.
- **Page cache hygiene.** AOF data is written once and almost never read. Writes use
  `RWF_DONTCACHE` (Linux 6.14+,
  [LWN](https://lwn.net/ml/all/20241203153232.92224-2-axboe@kernel.dk/)): writeback starts at once
  and the pages are dropped after it completes. It is not a durability flag. If a write returns
  `-EOPNOTSUPP`, retry it without the flag, disable the flag for later writes, and after each sync
  use `sync_file_range` followed by `fadvise(DONTNEED)` on the synced range.
- **Base files** keep the existing O_DIRECT snapshot path, plus a final `FSync()` before the
  rename. Snapshot files are not fsynced today.

### Buffered writes in io_uring

- Buffered writes complete inline on filesystems with `FOP_BUFFER_WASYNC` (XFS, btrfs). On ext4
  they are punted to io-wq, which serializes writes to one inode. The submitting thread never
  blocks either way, but the achievable parallelism depends on the filesystem.
- `fsync`, `sync_file_range` and `fallocate` always run in io-wq.
- For buffered I/O, the device queue depth is set by writeback. Parallel submission mainly cuts
  per-write latency.

### Async I/O vs. writer fiber

Both options submit writes the same way and share format and semantics. They differ only in where
the control logic (completion tracking, syncs, rotation) lives.

| | Option A: pure async (recommended) | Option B: writer fiber |
|---|---|---|
| Control logic | io_uring completion callbacks, as in tiering's `DiskStorage` | A permanent fiber per shard |
| Sync | `AddPeriodic` issues an async `fdatasync` | Fiber-blocking `FSync()` |
| Spare preparation | A short-lived fiber | Inline in the fiber |
| helio changes | Async fsync, `rw_flags` on async writes, async `sync_file_range` / `fadvise` | None |
| Cost | Logic split across callbacks, which must never block | A fiber stack per shard, and a wakeup per completion batch |

Option A avoids a permanent fiber and matches existing code. If the helio additions would delay
the MVP, option B is an acceptable interim step: moving from B to A changes only
`AofSegmentWriter`.

**Open edge cases.**
- Benchmark `RWF_DONTCACHE` against the fallback: throughput, sync latency and page-cache
  footprint.
- Benchmark parallel against serialized submission on ext4 and XFS.

---

## Checkpoint Protocol

### Qualifying saves

A save becomes the checkpoint depending only on where its output lives:

| Save | Checkpoint? |
|---|---|
| Automatic trigger, shard-count change at restart | Yes: an AOF-owned base, `appendonly-base-<ckpt>-*` |
| SAVE, BGSAVE, `--snapshot_cron` to a local file (in `--dir`) | Yes: the manifest references the dump by path |
| S3 or other cloud storage | No, it stays a plain save |

- **User dumps stay the user's.** The AOF never deletes or renames a user's dump. It only
  requires that the dump the manifest references is kept until the next checkpoint. If it is
  missing at startup, replay fails loudly and names the file. `INFO persistence` shows the
  current base (`aof_base_file`), so operators know which dump to keep.
- **AOF-owned bases** come from automatic checkpoints. Writing them under the AOF's own name
  keeps automatic checkpoints from piling up dumps under a timestamped `--dbfilename`. Garbage
  collection deletes an AOF-owned base once a newer checkpoint commits.
- **Plain saves leave the AOF alone.** No cut, no rotation, no manifest commit, and no reset of
  the automatic trigger.
- **Fsync.** A qualifying save fsyncs its files, since a base must be durable.
- **Formats.** DFS and RDB both work as a base.
- **One save at a time** (the existing `SaveStagesController` rule). An automatic checkpoint that
  comes due during a qualifying save is dropped; the running save becomes the checkpoint.
- **Result reporting.** If the save succeeds but its manifest commit fails, SAVE still reports
  success. The failure shows up in [checkpoint health](#checkpoint-health).

### Flow for checkpoint C

1. Take the cut as a *global* transaction, like SAVE, so every shard orders global commands the
   same way relative to it. On each shard, with no preemption in between:
   `RegisterChangeListener`, `L_i = journal::GetLsn()`, and the rotation into the spare. Before
   the cut, the checkpoint waits until every shard's spare is ready, and fails if one is missing. Every record below `L_i` is in the
   base; every record from `L_i` on is in the new segment or later ones.
2. Serialize with the existing `RdbSaver` / `SliceSnapshot` (`stream_journal = false`). Logging
   continues meanwhile.
3. `fsync` each file, rename it into place, `fsync` the directory. A failed `fsync` fails the
   save before its rename, so an existing dump with the same name, possibly the current base,
   stays intact. The base carries its own cut segment (`aof-cut-seq`), so replay after a
   same-name rename never depends on the old segments (see [Manifest](#manifest)).
4. Commit the new manifest atomically.
5. Delete every segment of shard i with `seq < cut_seq_i`, and base C-1 if it is AOF-owned. User
   dumps are never deleted.

### Crash safety

- **Before the commit (step 4):** the old manifest stays valid, and its chain continues through
  the cut without a gap, because nothing was deleted.
- **After the commit:** startup deletes AOF files the manifest does not reference (segments and
  AOF-owned bases), never user dumps.
- **A failed checkpoint** deletes its temp files; logging simply continues.

Disk usage is roughly `base + trigger threshold + one base in progress`, plus the log written
while the checkpoint runs. A slow snapshot under heavy writes can push usage well past the
threshold.

### Checkpoint health

Checkpoints bound the log only while they succeed. `INFO persistence` reports
`aof_last_bgrewrite_status`, `aof_checkpoint_failures` (consecutive), `aof_current_size` and
`aof_rewrite_trigger_size`. Each failure is logged, and the next once-a-second check retries it.

**Open edge cases.**
- The user deletes or moves the dump that is the current base. Replay fails at the next start.
  Decide whether the server should also detect this at runtime (for example with a periodic
  `stat`) and take a new checkpoint.
- A save that reuses a DFS name renames the summary and the shard files one by one. A crash in
  between can leave a mix of old and new files, which the loader rejects on a snapshot-id
  mismatch. Reused DFS names need generation-specific file names, or an atomic commit of the
  whole file set, before such a save can become the base.
- An older dump restored over the base's path has an `aof-cut-seq` that points at deleted
  segments. Replay must reject it as a gap, not replay a partial log onto it.
- Frequent plain saves (for example S3-only backups) can keep delaying the automatic checkpoint.
- A sync failure while a checkpoint is in progress: that checkpoint's cut is too early to clear
  the failed state, so a follow-up checkpoint is needed. The scheduling needs a precise rule.
- The cost of the global cut transaction on a busy server.

---

## Replay Protocol

### Bootstrap

A missing manifest does not prove this is the first start, because a manifest can be lost.
- Bootstrap runs only when `--dir` has no AOF files at all. AOF files without a manifest
  make startup fail, since loading `--dbfilename` could silently replace a newer AOF.
- Bootstrap first writes a manifest in the `bootstrapping` state. Finding that state at startup
  means an interrupted first start: delete the other AOF files and bootstrap again.
- The server loads `--dbfilename` (if present). That load bypasses the journal, so without a
  base the next restart would replay only later writes onto an empty dataset. The loaded
  snapshot therefore becomes the first base, in one of two ways:
  - **Adopt the dump (preferred).** Commit a manifest that references the loaded dump by path.
    No write happens before the load finishes, so the cut is the journal's first LSN on every
    shard, recorded as the manifest's `cut_lsn`. This avoids a full snapshot at startup. A later
    replay must see the same keys this load kept; see [Time-based commands](#time-based-commands).
  - **Initial checkpoint (alternative).** Take a checkpoint while still in `LOADING`, if adoption
    turns out to be impractical.
  - **No dump:** the base is empty, and the manifest simply has none.
- Either way, the `AofStreamer`s register before any write, and the server switches to `ACTIVE`
  only after the manifest commits.
- After bootstrap, `--dbfilename` is never used for loading again. The manifest names the base.

### Steps

1. **Enter LOADING** through the existing `ServerFamily::Load` machinery.
2. **Load base C** without deleting expired keys against the wall clock (see
   [Time-based commands](#time-based-commands)). Background expiry stays off until the tail
   replay ends. Base keys go to whichever shard owns them now.
3. **Validate each chain.** Starting at the base's `cut_seq_i`, segment seqs must be contiguous;
   a gap is a hard error. Empty segments are skipped wherever they appear. The first non-empty
   segment must start at the base's cut `L_i`, and each later one where the previous one's valid
   records end. An LSN discontinuity ends the chain there (step 5).
4. **Replay each chain in its own fiber,** all in parallel. Chain i runs on proactor
   `i % pool size`, as replica flows do. Records below `L_i` are skipped. Records are applied
   through `JournalApplier` (`JournalExecutor` → `Service::DispatchCommand`).
   - Per-key order is preserved, because all of a key's records live in one chain. The same
     argument makes replication across different shard counts correct.
   - Commands with deadlines are handled as in [Time-based commands](#time-based-commands).
5. **Find each chain's end of log** (see [End of log](#end-of-log)).
6. **Resume the log** (see [Resuming the log](#resuming-the-log)).
7. **Finish.** Run `PerformPostLoad` and `ForceReplicasToFullSync()`, then switch to `ACTIVE`.

### Time-based commands

**Problem.** Replay can run long after the original commands. Say both of these originally ran
before `T`:

```
SET k 10 EXAT T
INCRBY k 5
```

Originally, `k = 15` with deadline `T`. Replayed after `T`, `SET ... EXAT T` sees an elapsed
deadline and deletes the key (`SetCmd::DeleteExpiredKey`); `PEXPIREAT` does the same
(`DbSlice::UpdateExpire`). `INCRBY` then recreates `k` as `5`, with no TTL. Turning off lazy and
active expiry (`expire_allowed_`) does not help, because the command itself makes the check.

Two options are under consideration.

**Option 1: no expiry during replay.** Replay never deletes anything because of a past deadline:
- `SET` and the expire family store a past deadline instead of deleting. Lazy and active expiry
  are off, and the base loader keeps expired keys and members. Normal expiry runs after replay
  and removes whatever is past due.
- This is sound because the journal records the *outcome* of every time decision, not the
  decision itself:
  - a `SET` whose deadline had already passed is journaled as `DEL`
    ([string_family.cc](../src/server/string_family.cc), `DeleteExpiredKey`);
  - the expire family journals an elapsed deadline as `DEL`, and otherwise as
    `PEXPIREAT <absolute>` ([generic_family.cc](../src/server/generic_family.cc));
  - lazy and active expiry are journaled as `DEL` (`RecordExpiryBlocking`), and expired set
    members as `SREM`.

  So every deadline in the log was still in the future when its command ran, and every expiry the
  original server observed is already a `DEL` in the log. There is one known exception: member
  expiry by read commands (below).
- Valkey does the same while loading its AOF: nothing counts as expired during the load.
- **Requires every journaled deadline to be absolute.** A relative TTL would be re-anchored at
  replay time and extend the key's life. Set-member `FIELDEXPIRE` is journaled with a relative TTL
  today, and auto-journaled commands that take relative TTLs need an audit.
- At bootstrap, the first load of `--dbfilename` must keep expired keys too, so that their removal
  is journaled as `DEL` rather than dropped silently.
- Implemented in `JournalExecutor`, the same mode could also fix replicas, which today delete a key
  when they apply `SET ... PXAT T` after `T`.

**Option 2: logical time.** Replay runs each record at the time it originally ran:
- Persist each record's logical time: the transaction's `time_now_ms_`, carried into the journal
  entry. `JournalItem::time_ms` is not a substitute, because `JournalSlice::CallOnChange` sets it
  from the wall clock, later than the transaction's clock.
- Replay pins the transaction clock (`DbContext::time_now_ms`) to that time. Commands then make the
  same decisions as before, and lazy expiry during replay happens where it could have happened
  originally. Active expiry runs on the wall clock, so it stays off until replay ends.
- The base is loaded as of its cut time (`aof-cut-time`, or `cut_time_ms` for a dump adopted at
  bootstrap, recorded as the load time).
- Handles relative TTLs without changing what is journaled.

| | Option 1: no expiry during replay | Option 2: logical time |
|---|---|---|
| Log format | No change | A time per record |
| Code | A replay mode in the paths that delete on a past deadline (`SET`, the expire family, field expiry, the loader) | A clock hook in `JournalExecutor`, and every time-dependent path reading the transaction clock |
| Relies on | Every journaled deadline being absolute | Nothing extra |
| Precedent | Valkey's AOF load | None |

**A gap that affects both options: member expiry by reads.** Read commands lazily expire hash
fields and set members without journaling it. Example, with hash `h` on shard 0:
1. At 90s, `HSETEX h EX 10 FIELDS 1 f 5`: `f` expires at 100s.
2. At 99.999s, a multi-shard transaction takes its clock and queues `HINCRBY h f 1` on shard 0.
3. At 100.001s, `HGET h f` runs inline on shard 0, expires `f`, and journals nothing.
4. The queued `HINCRBY` then runs and recreates `f = 1`.

The log holds only `HSETEX` and `HINCRBY`. Originally, `HINCRBY` found no `f` and created
`f = 1` with no TTL. On replay, with either option, `HINCRBY` finds the stale `f = 5` and makes it
`f = 6`, keeping its deadline (the hash `AddOrUpdate` wrapper keeps an existing field's TTL).
Expiry after replay then removes `f`, so `HGET h f` returns `1` originally and `nil` after
recovery. Option 2 does not help, because the transaction clock (99.999s) does not follow
execution order.

The silent expiry alone is harmless: if no write follows, expiry after replay gives the same
state. It diverges only when a later write depends on whether the member existed, or on its TTL.
Two fixes are under consideration:
- **Journal member expirations done by reads** (`HDEL` / `SREM`), as key-level lazy expiry already
  does with `DEL`. This fixes the whole class in one place, and costs a record only when a read
  actually expires a member.
- **Journal read-modify-write commands as their effect:** the resulting value plus the member's
  exact TTL state, for example `HINCRBY` as an `HSETEX`-style record of `f = 1` with no TTL.
  `HSETEX` already journals its effect with absolute deadlines. The record then no longer depends
  on prior state, but every affected command needs it: `HINCRBY`, `HINCRBYFLOAT`, `HSETNX`, `SADD`
  (which would otherwise leave the stale TTL in place), and others to be found.

The two are not exclusive and could both be implemented: journaled expirations as the general
safety net, and effect records where their independence from prior state is worth the extra
work. Either fix would also remove the same divergence on replicas today.

**Open edge cases.**
- Member expiry by reads (see above): journal the expirations, journal read-modify-write
  commands as their effect, or both. At least one is a prerequisite for both options.
- Which option to choose.
- Option 1: audit that every time-based decision is journaled as its outcome, and that every
  journaled deadline is absolute (starting with `FIELDEXPIRE` and `RESTORE`, which can carry a
  relative TTL).
- Option 2: how the time is encoded (see [On-Disk Format](#on-disk-format)); an audit of command
  paths that call `GetCurrentTimeMs()` directly (hash field expiry, `GETEX`, streams, scripts);
  `RdbLoader` deciding expiry against a given time instead of the wall clock.
- Both: whether a snapshot serializes a key whose deadline passes between the cut and its
  serialization.

### Global-command barrier

Global commands meet at the `MultiShardExecution` barrier, keyed by txid.
- One-copy records such as MOVE bypass the barrier. Waiting for copies that never come would
  deadlock.
- The participant count is the number of chains that have not reached end of log, not
  `shard_count`. A chain at end of log counts as arrived at every pending and future barrier,
  and reaching end of log wakes fibers already waiting. Without this, a FLUSHALL present in chain
  A but torn off chain B would block replay forever.
- Applying it is correct: the command did run on every shard, and all of B's surviving records
  precede it.
- Txids restart in every process, but pairing by txid is still safe: all chains hold the same
  sequence of global commands and pass them in lockstep.
- The checkpoint cut is itself a global transaction, so no chain starts after a global command
  that another chain has before its cut.

### End of log

Within a segment, replay reads blocks up to the first invalid one. It moves on to the next
non-empty segment only if the current segment ended cleanly, at end of file, and the next one
starts at the expected LSN. An invalid block anywhere ends the chain. A segment that ends inside
a record also ends the chain, unless the next segment resumed after that record (below).
- Data written after the last sync can reach the disk in any order (parallel writes, writeback),
  so a crashed tail can hold holes and torn blocks followed by valid ones.
- Replay keeps every valid record before the end, and discards everything after it, including
  valid blocks after a hole and later segments.
- It truncates the segment at the end and fsyncs the file. Later segments are renamed to
  `*.discarded`, from highest seq to lowest, with the directory fsynced after each rename. Thus an
  interrupted cleanup leaves the remaining `*.aof` files contiguous and can safely be retried.
  Discarded files are kept until the next checkpoint, and the resumed segment reuses the first
  discarded seq.
- The last valid block may end inside a record whose rest was lost. Replay keeps that block,
  since cutting inside it would break its CRC and lose the complete records it holds, and drops
  only the cut record. The resumed segment starts a new record at the cut record's LSN, and
  nothing on disk is rewritten. A later replay reaching that boundary drops the cut record's
  bytes and continues into the resumed segment.
- Only a resume starts a segment that way: records never span segments, so had the writer
  continued, the cut record would have completed before the next segment, which would start at a
  later LSN. If the resumed segment is missing, empty or torn, the chain ends at the cut as before
  and the next restart resumes there again.
- Valkey (`aof-load-truncated`) truncates the file right after the last complete command and
  appends from there; its log is plain commands, so any command boundary is a valid end. Here the
  cut lands inside a checksummed block: truncating there loses the block's complete records, and
  rewriting the block risks tearing them. Resuming in a new segment at the cut record's LSN drops
  the record without touching any durable byte.
- `aof_load_discarded_bytes` and a warning report what each shard discarded.
- Replay does not tell torn tails from corruption of synced data (see
  [Corruption Scenarios Not Covered](#corruption-scenarios-not-covered)).

### Resuming the log

The files must describe exactly the state replay produced, or a second crash replays them
differently.
- **Every chain replayed a prefix of its own log:** truncation is enough. On each shard, call
  `journal::StartInThreadAtLsn(last_lsn_i + 1)`, open a new segment, and only then register the
  `AofStreamer`, so replayed records are not logged again.
- **A global command was completed by an exhausted chain:** checkpoint in `LOADING`. Otherwise
  the command would exist only in the longer chains: after new writes and a second crash, the
  shorter chain would replay those writes first, and the old FLUSH would then erase them.
  (Cheaper alternative, not chosen: append the missing command to the shorter chains.)
- **Shard count changed:** the old chains cannot continue. Checkpoint in `LOADING`; its cut
  registers the new `AofStreamer`s.

**Open edge cases.**
- **`PerformPostLoad` ordering.** RDB loading defers the base's synonym aux commands until
  `PerformPostLoad`. A tail `FT.SYNUPDATE` (or a DROP and CREATE of the same index) is then
  overwritten by older base metadata. The base must be finalized before tail replay, which
  probably means splitting `PerformPostLoad`.
- **Global commands other than FLUSH completed by an exhausted chain.** For example,
  `FT.DROPINDEX ... DD` deletes documents on that shard. The "prefix except global commands"
  guarantee, and the forced checkpoint, must be defined for every barriered command.
- **An adopted dump replaced during bootstrap.** An external tool could replace the dump between
  the load and the manifest commit, and the manifest would then reference a file that was never
  loaded. Decide whether the manifest also records the file's identity (inode, size, a checksum).
- **Txids across restarts.** Txids restart in every process. Pairing global commands is safe
  while chains pass them in lockstep, but that argument needs verifying in code. A simple way to
  make txids unique for the AOF's lifetime: after replay, start the txid counter (`op_seq`) past
  the highest txid seen in the replayed segments.
- Replay throughput when the shard count changed, since most records are dispatched to another
  thread.
- Search index build time during replay.

---

## Corruption Scenarios Not Covered

At the first invalid block, replay ends the shard's log. It uses the same rule for torn tails
and for corruption of synced data. This leaves the following unprotected:

- **Media corruption of synced data** (bit rot, bad sectors, firmware bugs). Every later record
  of that shard is lost, including writes acknowledged under `always`. It is reported only
  through the load warning and `aof_load_discarded_bytes`.
- **Damage in the middle of the log** discards the rest of the chain. There is no skipping ahead.
- **Cross-shard inconsistency.** The damaged shard recovers a shorter, possibly much older,
  prefix than the others.
- **Corruption that keeps a valid CRC** (about 1 in 2^32 per damaged block).
- **Devices that do not honor flushes.** Synced data is lost without an error.
- **Lost or misdirected writes** leave a hole in synced data.
- **Corruption outside segments.** Base and manifest damage fails the load through the existing
  checks. A lost segment file is a seq gap, which is a hard error.
- **Operator errors.** Files mixed in from elsewhere are caught only in part (by `shard_id`,
  `shard_count`, `segment_uid`, seq and LSN checks). A whole chain restored from an older backup
  of the same node passes.

Possible later additions: a durable-offset record in the segment header, so damage before it is
reported as corruption instead of truncated; fixed framing, as in the LevelDB/RocksDB WAL, so
replay can skip a damaged frame; a strict load mode and a `dfly-aof-check` tool. At the
infrastructure level: checksumming filesystems, storage with power-loss protection, replicas.

---

## Later Stages in Detail

### Fsync policy

Replaces the fixed `kFSyncMs` with `--aof_fsync` (alias `appendfsync`):

| mode | writer | replies | loss window |
|---|---|---|---|
| `always` | Group commit: one `fdatasync` covers every write completed before it; new writes keep flowing meanwhile | Held until `durable_lsn >= L_s` on every shard the transaction touched | No acknowledged writes |
| `everysec` (default) | The MVP behavior | Not delayed | About 1s plus in-flight data |
| `no` | No periodic sync; syncs only at cuts, rotation and shutdown | Not delayed | Up to OS writeback |

`always` does not use `RWF_DSYNC`: with parallel writes, each write would pay for its own sync.

**Reply gating.** When a write transaction concludes, the coordinator records each active shard's
`last_appended_lsn` in `ConnectionContext` (conservative, and free under group commit). The
connection waits right before the reply builder flushes to the socket, so a pipeline or a
squashed EXEC pays one wait. Read-only commands never wait.

**Sync failure under `always`.** The failure wakes every waiter on that shard. A connection whose
target was not reached replaces its buffered success replies with an error saying the write was
applied but not persisted, or closes the connection if it cannot. Valkey exits the process
instead; a `--aof_exit_on_sync_error` flag can offer that.

**Segment recycling.** Frequent syncs make each append also commit size metadata. Reusing
obsolete segments (a new header with a new `segment_uid`) avoids that, as PostgreSQL does with
WAL segments. Benchmark first.

**Open edge cases.**
- A write failure (not only a sync failure) also leaves held replies waiting; the same wake-up
  rule is needed.
- Sync scheduling. `fdatasync` moves from a periodic task to the hot path, with at most one in
  flight; the next one is issued when it completes. Blocks are sealed on every write rather than
  on the heartbeat.
- Ring pressure. Under load, each transaction can cost a write and a sync, so about 2N ring
  entries for N transactions. Group commit reduces the syncs; linking a write with its
  `fdatasync` (`IOSQE_IO_LINK`) is worth evaluating.
- A recycled file's stale blocks fail their CRC only probabilistically (about 1 in 2^32, plus
  `segment_uid` collisions). Decide whether that is acceptable, or scrub them.
- Pipelines mixing shards: a connection only keeps a per-shard maximum LSN, so on failure it
  cannot tell which earlier replies did become durable.

### Atomic groups

A single-shard MULTI/EXEC, EVAL or FCALL writes several records, and today a block boundary can
fall between them (`DisableFlushGuard` covers only expiry and eviction).
- A `journal::AtomicGroupGuard` opens when the transaction starts on a shard and closes after its
  last hop there. It nests.
- Blocks sealed while a group is open carry a `GROUP_CONT` flag. Sealing continues inside a group,
  so a large script neither pins memory nor deadlocks throttling.
- Closing the guard seals the open block without the flag. If that block is empty, it writes a
  header-only group-end block (`total_block_bytes == 25`, which replay does not confuse with a
  hole).
- Replay applies a group only after it sees its closing block, and otherwise truncates the chain
  at the group's first block. For large groups, it validates forward to the closing block, then
  seeks back and applies block by block.
- `durable_lsn` advances only to the end of a block without `GROUP_CONT`.
- Groups make *durability* all-or-nothing, not execution. An EXEC in which one command fails with
  OOM is recorded, and replayed, exactly as it ran. Groups matter when every process in the
  replication group crashes and the AOF is loaded; a live replica already has what the master
  executed.

**Open edge cases.**
- Seal the open block when the outermost guard opens. Otherwise the group's first block also holds
  unrelated earlier records, and dropping a truncated group drops them too.
- Records of unrelated transactions land inside an open group (for example between the hops of
  a lock-ahead MULTI) and share its fate.
- Under `always`, an open group holds back `durable_lsn`, so unrelated replies on that shard wait
  until it closes.

### Re-base

Invariant: **whatever reaches this node's replicas also reaches its AOF.** A path that changes
data without the journal must trigger a **re-base**, a checkpoint whose cut also registers the
`AofStreamer` if needed.
- `CONFIG SET appendonly yes` (first enable at runtime).
- Replica full sync (`RdbLoader` bypasses the journal): stop appending and mark the manifest
  `rebasing` when it starts, re-base when stable sync starts. Stable sync already journals applied
  entries on the replica.
- `DFLY LOAD` and `DEBUG RELOAD`.

Incoming slot migrations need nothing: the target applies them through the journal executor.

#### Crash before the re-base commits

A replica can crash between the start of its full sync and the commit of the base that follows
it. Its manifest is then `rebasing`. A restart loads nothing: the node starts empty, keeps every
AOF file and keeps appending paused, so `aof_state` stays `rebasing`. Only `REPLICAOF` (a full
sync, then the re-base) or `REPLICAOF NO ONE` (the promotion takes the re-base checkpoint) ends
that state. Until then, writes the node accepts are not logged and do not survive a restart.

#### Future recovery design (proposal)

Not implemented. The old files hold the replica's data from before the sync: a past state of the
same datastore, which may be newer than the last backup. A restart could load that old dataset,
log the writes it serves and resume the AOF, and a later full sync would replace the data as
usual.

The difficulty is telling the old log apart from what the re-base already wrote. The re-base's
rotation opens the next segment of each shard, and the manifest's chain is every segment from the
cut onward. Without a fence, replay would continue from the old log into the new master's writes
and apply them on top of the old dataset. Records dropped while appending was paused usually leave
an LSN gap that stops replay, but nothing guarantees one: with no writes during the sync, the LSNs
line up.

Valkey keeps the old manifest during a full sync and writes new data to files it does not name.
Its manifest lists every file by name, so the next base and its log become part of the
dataset only when the manifest naming them is written. Two ways to give the manifest the same
property:

- **List the segments, as Valkey does.** The manifest names each shard's segments instead of
  only the first one. A rotation adds the new segment before it receives records, which means
  listing a spare when it is prepared, not in the cut, which must not block. During a full sync,
  new segments stay unlisted until the base that covers them commits, and startup deletes any
  segment the manifest does not list. The manifest is then the whole truth, with no rebasing state
  on disk, at the cost of a format change, a manifest write per prepared spare, and serializing
  those writes with checkpoint commits.
- **Record where the old log ends.** When the full sync starts, the manifest is marked
  `rebasing` and records each shard's last segment of the old log. The chain stays implicit
  everywhere else. A restart in `rebasing` replays the old log only up to that segment, deletes
  the segments after it, marks the manifest `active` and resumes appending. Further full syncs
  before a commit keep the recorded end, since only the data before the first one is complete.
  It is a single extra field written at the sync start, with a manifest write that already
  happens.

Recording where the old log ends is preferred, because it fits our rotation model. A rotation
happens inside a checkpoint's cut, which must not block, so the manifest cannot follow every
rotation the way Valkey's follows every new file. The boundary needs to be written only once, at
the sync start, where appending has already stopped and a blocking manifest write is allowed.

**Open edge cases.**
- Reporting how recent a restarted node's old dataset is, so the control plane can choose between
  it and the last backup when no other copy remains.
- Non-default namespaces (journal records carry no namespace).

### Multi-shard tail atomicity

A multi-shard transaction can be durable on shard A but not on B. Under `always` this affects
only unacknowledged transactions; replicas have the same semantics today.

Possible fix: carry the participant count in the deprecated per-entry field (always `1u` today).
At the tail, hold back a multi-shard transaction until every other chain has shown its part or
reached end of log. For an incomplete one, end that chain right before its part (later records
may depend on it) and force a checkpoint before `ACTIVE`.

**Open edge cases.**
- Needs txids that are unique across restarts, because tails are not in lockstep. Starting
  `op_seq` past the highest replayed txid gives that (see the
  [Replay Protocol](#replay-protocol) edge cases).
- On by default, or behind a flag?

### Other extensions

- **`--aof_direct_io`**, keeping the partial tail page in memory. Only if benchmarks show that
  double buffering hurts.
- **`--aof_dir`**, a separate AOF directory, for example to put the log on its own device. Bases
  are referenced by path, so this does not change the checkpoint rules.
- **Size-based rotation**, if a later feature needs fixed-size segments. It does not reduce disk
  usage.
- **Partial replica sync from AOF segments,** replacing the in-memory ring buffer (by default
  about maxmemory / shard count / 200 per shard) and extending the window to everything since the
  last checkpoint. Garbage collection would have to respect connected replicas.
- **`dfly-aof-check --fix`**, a repair tool.
- **AOF-owned copies of user bases** (a hard link, a reflink or a copy), so that deleting or
  moving the user's dump cannot break recovery.
- **S3 saves as checkpoints.** The manifest references the base object; startup loads it through
  the S3 snapshot loader and fails loudly if it is missing. The object must be retained until the
  next checkpoint. Alternative: tee the save into a local base as well.
- **`BGREWRITEAOF`** as an alias for a checkpoint, for Valkey tooling.

---

## Configuration and Observability

| Flag | Default | Stage | Notes |
|---|---|---|---|
| `--aof` | `false` | MVP | Alias: `appendonly` |
| `--aof_name` | `appendonly` | MVP | File name prefix |
| `--aof_rewrite_percentage` | 100 | MVP | Auto-checkpoint growth factor |
| `--aof_rewrite_min_size` | 64MB | MVP | Auto-checkpoint minimum size |
| `--aof_max_buffered_bytes` | TBD | MVP | Per-shard backpressure threshold |
| `--aof_fsync` | `everysec` | Fsync policy | `always` / `everysec` / `no`; alias `appendfsync` |
| `--aof_exit_on_sync_error` | `false` | Fsync policy | Exit on a sync failure under `always` |

No new commands in the MVP; SAVE and BGSAVE trigger checkpoints. Later: `CONFIG SET appendfsync`
and `CONFIG SET appendonly`.

`INFO persistence`:
- **MVP, global:** `aof_enabled`, `aof_rewrite_in_progress`, `aof_last_bgrewrite_status`,
  `aof_checkpoint_failures`, `aof_base_file`, `aof_current_size`, `aof_base_size`,
  `aof_rewrite_trigger_size`, `aof_last_write_status`
- **MVP, per shard:** `aof_buffered_bytes`, `aof_unsynced_bytes`, `aof_throttle_usec`,
  `aof_fsync_count`, `aof_fsync_usec_total`, `aof_delayed_fsync`, `aof_load_discarded_bytes`.
  The fsync fields are cumulative counters, so a scraper misses no sync between two reads: the
  mean latency over a window is the ratio of their rates, and `aof_delayed_fsync` counts periodic
  syncs that came due while the previous one still ran.

---

## Implementation Map

| Area | Files | Stage |
|---|---|---|
| `AofStreamer`, `AofSegmentWriter`, segment reader, manifest | `src/server/journal/aof.{h,cc}` (new) | MVP |
| Async fsync, `rw_flags`, fallback `sync_file_range` / `fadvise` (option A) | `helio/util/fibers/uring_file.{h,cc}` | MVP |
| Shared apply logic for replica and replay | `src/server/journal/journal_applier.{h,cc}` (new, from `replica.cc`) | MVP |
| End-of-log-aware barrier for all global commands; MOVE bypasses it (`IsGlobalCmd` only knows FLUSH\* today) | [tx_executor.cc](../src/server/journal/tx_executor.cc) | MVP |
| Time-based commands in replay: a no-expiry replay mode, or persisted logical time and a pinned clock | [string_family.cc](../src/server/string_family.cc), [generic_family.cc](../src/server/generic_family.cc), [executor.cc](../src/server/journal/executor.cc), [transaction.cc](../src/server/transaction.cc) | MVP |
| Seal the open block at the top of `Heartbeat()` | [engine_shard.cc](../src/server/engine_shard.cc) | MVP |
| Always-on journal user; seal and rotate at the cut | [journal_slice.cc](../src/server/journal/journal_slice.cc), [journal.cc](../src/server/journal/journal.cc) | MVP |
| Cut capture, fsync, `aof-cut-lsn` / `aof-cut-seq` aux fields, manifest commit | [snapshot.cc](../src/server/snapshot.cc), [save_stages_controller.cc](../src/server/detail/save_stages_controller.cc) | MVP |
| Startup precedence, base load as of the cut time, INFO, error policy | [server_family.cc](../src/server/server_family.cc), [main_service.cc](../src/server/main_service.cc), `rdb_load.cc` | MVP |
| Durability wait for `always` | [main_service.cc](../src/server/main_service.cc), connection reply flush | Fsync policy |
| `AtomicGroupGuard` | [journal.h](../src/server/journal/journal.h), [transaction.cc](../src/server/transaction.cc) | Atomic groups |
| `JournalApplier` in replica, re-base after full sync | [replica.cc](../src/server/replica.cc) | Re-base |

`AofStreamer` must start the journal itself (`journal::StartInThread()`) before registering:
`RegisterConsumer` only counts users, and a standalone node has no journal otherwise.

---

## Testing

**MVP unit tests** (`aof_test.cc`, next to `journal_test.cc`):
- Block format: CRC byte range, bounds checks on `total_block_bytes`, no large allocation from a
  torn `total_block_bytes`.
- Writer: out-of-order completions advance `written_lsn` only over the contiguous prefix; small
  records share a block until the size limit or heartbeat; the heartbeat seals even when it
  skips its other work; queued buffers count against backpressure.
- Rotation: `durable_lsn` does not enter the new segment before the old one's final sync; LSNs
  stay continuous across rotation.
- Errors: a failed write or sync stops the shard's log until a checkpoint; a failed spare fails
  every later checkpoint before its cut.
- Replay: truncation at the first invalid block, including valid blocks after a hole; empty
  segments skipped anywhere, with LSN continuity checked across them; `.tmp` files ignored;
  truncation is crash-safe and keeps seqs contiguous; a clean shutdown leaves nothing to
  truncate.
- Manifest replacement and garbage collection.

**MVP integration tests** (`tests/dragonfly/aof_test.py`, seeder and `capture()`):
- `kill -9` under load, then restart: data matches up to the loss window.
- A crash injected at each checkpoint step.
- Qualifying and non-qualifying saves; a crash between a same-name save's rename and its
  manifest commit replays with the new dump's own cuts; a deleted base makes startup fail and
  name the file.
- `--snapshot_cron` keeps the AOF bounded; repeated checkpoint failures are reported and later
  recovered.
- Global commands: FLUSHALL mid-log; FT.CREATE / DROPINDEX / CREATE in order; MOVE followed by
  FLUSHALL without deadlock; a FLUSHALL torn off some chains, then a second crash, loses no
  writes made after the first restart.
- Replay after the deadline: `SET k 0 PXAT T; INCR k` restores `k` with its TTL, and a
  `PEXPIREAT` issued before its deadline does not delete the key during replay.
- Restart with more and with fewer proactor threads.
- Bootstrap: first start with an existing dump adopted as the base; a crash during bootstrap; a
  missing manifest with AOF files present fails startup.
- Standalone node with no replicas still logs; non-default namespaces are rejected; a full disk
  is reported as reduced durability, and a checkpoint clears it once space is freed.

**Later stages:** `always` survives `kill -9` with every acknowledged write, and does not hang on
an injected sync failure; atomic groups are applied whole or not at all; a replica with AOF
survives full sync, re-base and a kill.

**Benchmarks:** memtier SET throughput and p99 against AOF off (target: under 10% regression);
parallel vs. serialized submission on ext4 and XFS; `RWF_DONTCACHE` vs. the fallback; `always`
with pipelining.

---

## Open Questions

- Time-based commands in replay: no expiry during replay, or logical time (see
  [Time-based commands](#time-based-commands))?
- Defaults for `--aof_max_buffered_bytes` and `kAofBlockBytes`.
- Should `ThrottleIfNeeded` ever drop AOF instead of stalling the shard?
- Group latency coupling under `always` (see [Atomic groups](#atomic-groups)).
- Multi-shard tail atomicity: default on, or behind a flag?
