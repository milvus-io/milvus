# Primary Key Index Core Library (codec, SST, engine)

- **Created:** 2026-09-17
- **Status:** Draft
- **Component:** `internal/pkindex`
- **Related work:** LSM-based Primary Key Index, issue #52305

## Summary

The LSM-based primary key index (#52305) keeps, per vchannel, a map from
primary key to the segment holding the live row, and consults it on the write
path to deduplicate inserts. This document covers only the storage library
underneath that feature: the package `internal/pkindex` and its three
subpackages, with no dependency on any node, RPC, or WAL code.

| Package | Responsibility |
|---|---|
| `pkindex` | Error categories shared by every role, and their translation into `merr` |
| `codec` | Order-preserving primary key encoding, value encoding, the tombstone value |
| `sst` | SST write, read, iteration, content-addressed naming, checksum verification |
| `engine` | Per-vchannel engine: generations of writes plus a read-only committed SST set, the cycle that hands one over to the other, node-level shared caches |

The library provides mechanism only. When to rotate, flush, upload, install or
drop is decided by its callers, which are not part of this change. Nothing in
Milvus calls the library yet.

## Context

The feature design in #52305 fixes the constraints this library works under:

- One index instance per vchannel, so that dropping a channel is a directory
  delete and instances have independent lifecycles.
- The storage engine's own WAL is off. Durability comes from the Milvus WAL;
  the index is rebuilt by replaying it from a checkpoint.
- The storage engine's automatic compaction is off. Merging is done elsewhere,
  so the streaming node never pays for it on the write path.
- Committed data is a set of immutable SST files whose authoritative copy is in
  object storage. It is only ever replaced as a whole, by a new set, and only
  after the manifest that lists it is committed.
- The streaming node keeps writing at all times. No step of handing data over
  to the committed set may pause writes.

## Goals

- A point lookup that sees, for any key, the most recent write or delete across
  the generations and the committed set.
- Replacing the committed set atomically with respect to concurrent lookups.
- Handing a generation's data over to the committed set without pausing writes
  and without a window in which acknowledged state is unreachable.
- SST files that are interchangeable between the producer on the streaming node
  (memtable flush) and any other producer using `sst`.
- Resuming an interrupted hand-over after a crash without leaking directories.

## Non-goals

- The manifest that records which SST files form the committed set.
- Merging SST files.
- Uploading, downloading, or garbage-collecting files in object storage.
- The write-path decision logic and its integration into the WAL.
- Configuration parameters. The engine takes a `Config` struct; wiring it to
  `paramtable` belongs with the first caller.

## Encoding

A key is the order-preserving encoding of one primary key and carries no
prefix: an engine instance belongs to one vchannel, whose collection has one
primary key field of a fixed type.

- `int64`: 8 bytes big-endian with the sign bit flipped, so bytewise order
  equals numeric order.
- `varchar`: the raw bytes.

Order preservation is what lets an SST's min/max key prune point lookups
without decoding.

Byte 0 of a value is a 1-byte `flags` bitmask selecting the fixed-order optional
fixed-width fields that follow (`bit7 = 0x80` is reserved for future
continuation/extension; unknown bits or a missing `flagLive` bit on non-tombstone
values are rejected as corrupted):

- `0x00` (tombstone, 1 byte): `[0x00]` — PK is deleted.
- `0x01` (`flagLive`, 9 bytes): `[0x01][PartitionID 8B BE]` — live row
  with no expiration (all non-TTL collections, and rows where `ttl_field IS NULL`).
- `0x03` (`flagLive | flagExpireAt`, 17 bytes): `[0x03][PartitionID 8B BE][ExpireAtUs 8B BE]` —
  live row with an active UTC microsecond expiration timestamp (`int64`, full
  signed 64-bit range valid including `<= 0`).

`PartitionID` sits at `b[1:9]` in every live entry (`0x01` and `0x03`), so
hot-path lookups decode fixed big-endian fields with zero protobuf overhead and
zero heap allocations. All value layouts are hand-encoded; golden tests in
`internal/pkindex/codec/value_test.go` pin their exact bytes.

`PKEntry.IsExpired(nowUs)` reports `HasExpireAt && nowUs >= ExpireAtUs`,
matching QueryNode and DataNode TTL filtering (`alive iff ttl_field IS NULL OR
ttl_field > physical_us`). For `collection.ttl.seconds`,
`ExpireAtUsFromTimeTick(tt, ttlSeconds)` computes `physical_ms*1000 + ttlSeconds*1_000_000`
and clamps overflow to `math.MaxInt64`.

A delete is stored as the tombstone value, not as the storage engine's native
tombstone. A delete on the writable side must mask an older entry in the
committed set, and must survive a memtable flush into an SST that later joins
that set; a native tombstone does neither once it leaves its DB.
Physically dropping tombstoned keys is the job of whatever merges SSTs.

The tombstone encoding is reserved. `Engine.Write` uses `Mutation.Delete` to
request a delete and ignores `Value` for that mutation. Otherwise it stores
`Value` as supplied and rejects the tombstone encoding, so the rule is enforced
at the single write entry rather than left to callers.

## SST files

SSTs use Pebble's sstable format with `pebble.DefaultComparer` and a whole-key
bloom filter of 10 bits per key. The format major version is pinned to a named
version rather than to whatever Pebble considers newest, and the table format
is derived from it; raising it is a rolling upgrade, readers first, because the
files are read by other nodes. One Pebble options template in `sst`
carries the version, the comparer and the filter, and the Writer, the Reader
and the generations all build their options from it, so a memtable flush
output and a Writer output cannot drift apart and a flush output can serve as a
committed table as is.

### Identity and description

Which table it is, and what its bytes are, are kept apart from where it is.

- **`sst.ID`** is which table it is: a Milvus global ID, from the same
  allocator that hands out segment and log IDs, passed in by the caller. The
  engine takes it from `Config.AllocID`. It names the file and the object.
- **`sst.Info`** is what the bytes are: the ID, the key range, the entry count,
  the size and the table format. It is identical on every node and is what a
  manifest records. A local path is not part of it, and travels alongside as
  an argument instead.

This package reads and writes local files only. Reading a table straight from
object storage, and caching its blocks on local disk, is a later piece of work;
keeping the abstraction out until then leaves the change to it mechanical.

There is no content addressing and no whole-file checksum. An ID is used once,
so an upload that retries under the same ID is still idempotent, and the
manifest records the object key and the size. Integrity is Pebble's per-block
checksum, verified on every block read, plus a footer that makes a truncated
file fail to open; reading the wrong file is caught by the unique ID together
with the size check `sst.ExpectSize` performs. Hashing the whole file would add
a full read on the flush path for no gain. This follows what comparable systems
do: SlateDB names tables by ULID and records only per-block CRCs, RocksDB-Cloud
and CockroachDB backups name them by a unique number.

### Bloom filter

Deduplicating an insert mostly probes keys that do not exist, and an absent key
is the most expensive point lookup: every committed table whose range covers the
key must be consulted. Range pruning handles monotonically increasing keys, but
not user-supplied random or varchar keys, where every table spans the whole key
space.

Pebble's built-in filter works here without a comparer that defines `Split`.
The sstable writer adds the whole user key when there is no `Split`; the
sstable-level `SeekPrefixGE(prefix, key)` only uses `prefix` to query the
filter; `DB.Get` passes the whole key as the prefix when there is no `Split`.
Only the DB-level `Iterator.SeekPrefixGE`, which the library does not use,
requires `Split`.

Measured once, with a warm cache: 20,000 in-range misses against a table of
200,000 keys went from 60,111 block accesses and 37 ms to 41,707 and 14 ms, for
a 14% larger file. Cold-read benefit has not been measured.

Cost to be aware of: Pebble's table filter is one block per table, about 1.25
bytes per key, and only helps while it stays in the block cache. A table of 2.5
million keys has a filter block of about 3 MB; once evicted, each probe reads it
back whole, which is worse than having no filter. Callers sizing the node-level
cache must budget for it. A memory-resident filter outside the block cache
remains possible later; the filter is not part of any interface.

## Engine

### Two parts

- **Generations**: containers for writes, numbered in time order. Exactly one
  is active and takes writes; the rest are frozen and waiting to hand over.
  Today a generation is a Pebble DB with WAL and automatic compaction disabled
  and `L0StopWritesThreshold` raised out of reach, because a stall here would
  block the Milvus WAL append path. Generations exist because Pebble can delete
  by key range but not by write time: one container per batch makes handing a
  batch over a matter of deleting that container.
- **Committed tables**: read-only SST readers over tables that are already
  uploaded and already listed by a committed manifest. The name states the
  invariant: nothing enters this set before the manifest that lists it is
  committed. They are not ingested into any Pebble DB.

A lookup walks the active generation, then the frozen ones newest first, then
the committed tables in the order they were installed, skipping tables whose
key range excludes the key. The first layer holding the key decides; a
tombstone resolves to "absent" and stops the walk.

**Rejected: one Pebble DB holding both parts, with `IngestAndExcise` swapping in
merge results.** Excise removes the key span from every level, including writes
that arrived after the merge's input was fixed; and a single ingest batch must
be non-overlapping, so "merge output plus newer L0 tables" cannot go in
atomically. With a writer that never stops, this either loses new writes or
requires pausing them.

### Handover cycle

```
gen := RotateGeneration()              // freeze the active generation
flushed := StageFrozen(gen)            // write it out, staged by sst.ID
... upload, commit the manifest ...
InstallCommitted(tables, retire: gen)  // swap in and retire, in one step
```

The engine supplies the steps; driving them is the caller's, because the two
slow parts, uploading and committing, belong to the component that owns object
storage and the manifest. One handover is:

1. `RotateGeneration` freezes the active generation.
2. `StageFrozen` writes each frozen generation out and stages its tables,
   newest generation first. This includes generations an earlier failed or
   interrupted handover left behind.
3. Upload the staged tables, then commit a manifest listing the complete
   committed set.
4. `InstallCommitted` installs that set and retires the generations it covers,
   in one call.

Three things follow, and all three are the caller's to honour because the
engine cannot see them.

- **Retrying is safe.** If step 3 fails the generations stay frozen, and the
  next handover flushes them again to the same tables under the same IDs, so
  re-uploading writes the same objects.
- **Committing must be idempotent.** If step 3 succeeds and step 4 fails, the
  next handover commits those same tables into a manifest that already lists
  them. The manifest's own compare-and-set is where that is settled.
- **One handover at a time per engine**, with no `DropFrozen` alongside it.
  A second would freeze and publish the generations the first is still
  uploading and then retire them, leaving the first reading staging that has
  been deleted. A single background task per vchannel satisfies this.

A handover with nothing to publish retires its empty generations with one
`DropFrozen` call.

A lookup reads the frozen generations newest first, before the committed set,
so a younger generation left frozen when an older one retires would mask the
newer values the committed set holds. The engine therefore accepts a `retire`
list, in `InstallCommitted` and in `DropFrozen` alike, only when it is the
oldest frozen generations with none left in between. It does not check that
the installed tables cover the retired data: after a compaction the manifest
lists other tables than the ones a generation staged, so only the manifest
knows what covers what, and that remains the caller's contract.

None of this runs under an engine lock. Uploading and committing take as long
as the network does and must not block writes or another component's install,
which reaching the engine only through `Lifecycle` is what guarantees.

Rotating first is the fence: once it returns, writes land in the new generation
and can never reach the one being handed over, so its output is stable. The
frozen generation stays in the read path until it retires, so the cycle needs
neither a write pause nor atomicity across steps.

Installing and retiring are one step, not two calls, so coverage cannot go
backwards: there is no window in which the frozen generation is already gone
and the tables that replace it are not yet in. This mirrors Pebble's own flush,
which adds the new L0 files and removes the flushed memtable in one update.

**Rejected: rotate as "open a new DB and delete the old one".** Writes that
arrive after the flush and before the rotation sit in the old memtable, neither
uploaded nor committed; deleting the container loses them.

Invariants:

1. Only a frozen generation is ever written out for upload. There is no
   in-place flush of the active one.
2. Coverage is added before it is removed, which `InstallCommitted` enforces by
   taking the generations to retire as a parameter.
3. `Open` reopens every generation left on disk: the newest becomes active and
   the rest are restored as frozen. A cycle interrupted by a crash can be
   resumed, and no directory leaks. Writes that were only in a memtable are
   lost by design and come back through Milvus WAL replay.
4. Retiring a generation renames its directory to `retired-N`, syncs the
   engine directory, and only then deletes it. The rename is the commit point:
   `Open` deletes `retired-*` directories and never reopens them, so a
   retirement interrupted after the rename cannot bring back a stale
   generation, which would otherwise be read before the committed set. A crash
   between installing the committed set and the rename leaves the generation
   as `gen-N`, and the next `Open` restores it as frozen. The warm start
   then retires it again, because the committed manifest lists every table in
   its `STAGED` list; the vchannel serves reads only after that.

### Staging and idempotent retries

Generation directories use `gen-N`, alongside `staged-N` and `retired-N` under
the engine directory. `Open` discovers generations by the `gen-` prefix; it
does not migrate directories from the earlier naming scheme.

A generation's directory disappears when it retires, so `StageFrozen` writes
the generation out into a staging directory of its own. It flushes the
memtable, then merges all entries of the generation in key order into one
table. Each key keeps only its newest value, and tombstones are kept. Above a
size cap (32 MiB) the output is split into several tables with disjoint key
ranges. Each table is named by the ID allocated for it, and the order is
recorded in a list, `STAGED`, written last. Each table file is synced before it
is renamed into place, and the directory is synced before the list is written,
so a power loss cannot keep a list that names a missing table. An empty
generation gives no tables and an empty list.

The merge solves a read cost. One Pebble memtable flush makes a small file, so
committing the files one by one turned a handover into dozens of tables with
overlapping key ranges, and each lookup checked the bloom filter of every one.

That list is what makes a retry safe. A second call for the same generation
finds it and returns exactly the same tables under exactly the same IDs, so an
upload that already put some of them in object storage simply writes them
again. A staging directory without the list is the debris of an interrupted
attempt and is discarded and redone. Staging left by a generation that no
longer exists is deleted at `Open`.

Staging belongs to the engine and is deleted when the generation retires, so a
publisher that wants to keep serving a committed table from local disk must
make its own link or copy and hand that back as the table's `Path`.

### Recency order of SSTs

A memtable flushes whenever it fills, so one frozen generation commonly holds
several L0 tables with overlapping key ranges. `StageFrozen` resolves them
inside the generation: the merge keeps the newest value of each key, so a
deleted key stays deleted.

The tables `StageFrozen` returns for one generation are in key order and do
not overlap, so their order among themselves does not change what a read sees.
Across generations the key ranges do overlap. `sst.Info` carries no ordering
field: list order is the contract. Whoever records the committed set must keep
a newer generation's tables ahead of an older generation's, and keep the order
`StageFrozen` returned within a generation.

### Locking

Structural operations (`RotateGeneration`, `StageFrozen`, `InstallCommitted`,
`DropFrozen`, `Close`) serialize on one mutex and do their disk IO (opening a
DB, flushing, staging, opening readers, closing a DB, deleting a directory)
while holding only that mutex. `MultiGet` and `Write` never take it. The
read-write locks guarding the generations and the committed set are
write-locked only to swap pointers, and `InstallCommitted` takes both at once,
which is what makes installing and retiring one step as far as a reader is
concerned.

`StageFrozen` and `InstallCommitted` deliberately do not do IO under a read
lock either: Go's `RWMutex` blocks new readers once a writer is waiting, so a
long read-locked flush would stall every `MultiGet` and `Write` as soon as a
rotation queued behind it. The price is that structural operations wait for one
another; writes are unaffected. Publishing, the slowest step of all, happens
outside every one of these locks.

### Shared caches

`SharedResources` holds node-level Pebble resources separated by layer:

- `blockCache` serves read-only committed `sst.Reader` instances exclusively
  (sized by `SharedConfig.CacheBytes`, default 8 MiB in the engine library;
  configured on streaming nodes via `streaming.pkindex.blockCacheSize`, auto
  8% of cgroup RAM with a 64 MiB floor). Because no `pebble.DB` attaches to
  `blockCache`, Pebble's memtable `Cache.Reserve` accounting can never evict
  committed Bloom filter or index blocks.
- `generation.cache` and `generation.tableCache` serve active and frozen
  generation Pebble DBs. `generation.cache` is sized lazily to
  `max(blockCache, 512 MiB)` (Pebble's `NewCache` allocates memory on demand)
  so multiple active vchannels' memtable + recycled-arena reservations leave
  headroom for active/frozen L0 blocks; `generation.tableCache` bounds open
  generation L0 file handles (`MaxOpenFiles`, default 4096; `TableCacheShards`,
  default `GOMAXPROCS`). Committed readers hold their own file handles and do
  not use `generation.tableCache`.

`sst.ReadInfo`, which only reads metadata, reads without caching.

A lookup on the write path runs while the caller holds a lock, so it must not
be the thing that faults an index or a filter in from disk. `InstallCommitted`
therefore calls `Reader.Preload` on every table it opens, before it swaps
anything in, and its contract is that on return the index and filter of every
committed table are in the block cache. Pebble splits the index of a table with
more than a few thousand keys into a top index over partitions, and a seek that
the filter rejects reads none of the partitions; `Preload` therefore walks the
table layout, which reads every index block through the cache and no data
block, and then runs one filter-rejected seek for the filter.

Replacing the committed set usually repeats most of its tables, so a table
already open under the same ID keeps its reader; only tables new to the set are
opened, and only tables dropped from it are closed. That matters because each
reader has its own cache ID in the shared block cache: reopening a table would
strand everything its blocks had cached, and Pebble offers no per-file eviction
for a standalone reader, so those stranded blocks linger until evicted by use.

## Interface

One implementation, `*Engine`, is split into two interfaces cut to how it is
used rather than to how it is built. The deduplication decision and WAL replay
need only the hot path; moving data between the layers, and shutting the engine
down, belong to whoever owns it.

```go
// the hot path
type RW interface {
    MultiGet(ctx, keys [][]byte) ([][]byte, error)  // nil for absent or deleted
    Write(ctx, muts []Mutation) error               // applied in order, atomically
}
type Mutation struct {
    Key    []byte
    Value  []byte
    Delete bool                                     // true ignores Value
}

// data moving between layers, and shutdown
type Lifecycle interface {
    RotateGeneration(ctx) (Generation, error)
    StageFrozen(ctx, gen) ([]StagedTable, error)  // merged, key order, staged by ID
    FrozenGenerations() []Generation               // newest first
    InstallCommitted(ctx, tables []CommittedTable, retire ...Generation) error
    DropFrozen(ctx, gens ...Generation) error        // the oldest frozen ones, in one call
    Stats() Stats
    Close() error                                    // keeps disk state
    Destroy() error                                  // deletes the data directory
}

type CommittedTable struct{ Info sst.Info; Path string }
type StagedTable   struct{ Info sst.Info; Path string }  // in the engine's staging

func Open(ctx, cfg Config) (*Engine, error)
```

Both sides work on the same state under the same locks, so there is one
implementation and not two. `Open` returns the concrete `*Engine`, following
the Go convention of accepting interfaces and returning structs. The method
names come from the RocksDB family, `MultiGet` and `Write`, which is also what
the write-path component above this one already calls them.

The engine moves opaque bytes; encoding belongs to the caller. Its one piece of
value knowledge is the tombstone. Errors are returned as they are; what to do
about a failing engine is the caller's policy. Mocks are generated for `RW` and
`Lifecycle`.

`Stats` is meant to be polled, so it reads counters and never pebble's
metrics. `ActiveBytes` is the logical size written to the active generation
since it became active: the key and value bytes of every mutation `Write`
applied, the key bytes of a delete, and nothing for a rejected batch. Data
that pebble flushed to L0 on its own still counts, which pebble's memtable
size would not show; that size is also the memtable's allocated capacity, not
what was written. Each generation keeps its own counter, so a write is counted
on the generation that took it, and a new active generation starts at 0. After
`Open` the reopened active generation starts at 0 as well, although it may
already hold data from before the restart. When to hand over based on it is
the caller's policy; the engine offers no threshold callback.

## Failure semantics

- `InstallCommitted` does not re-read the content of the tables it installs: it
  opens each new one and checks its size against the `Info`. Beyond that,
  integrity is Pebble's per-block checksum, verified on every read.
- If opening or preloading a new table fails, nothing changes: the committed
  set and the generations are exactly as they were.
- `InstallCommitted` and `DropFrozen` fail before changing anything if a
  generation to retire is not frozen, is named twice, or is not among the
  oldest frozen generations.
- A failed `RotateGeneration` leaves the engine unchanged.
- A failed `DropFrozen` has already removed the generation from the read
  path and must not be retried. If the rename to `retired-N` happened, the
  next `Open` deletes what is left; if not, the next `Open` restores the
  generation as frozen and the caller drops it again.
- A failed publish leaves the frozen generations in place, and the next
  handover re-flushes them to the same IDs and publishes them again.
- A corrupt file is not a missing key. Pebble reports a block it cannot read by
  ending iteration, the same way it reports the end of the data, and carries
  the reason on the iterator instead. A read path that ignores it answers
  "absent" for every key in that block, which for this index means silently
  skipping deduplication, so both the point lookup and the scan check the
  iterator before concluding that a key is not there.

### Errors

The library does not return `merr`. A caller inside the primary key index
branches on what happened, and `merr.Is` matches on the numeric code alone, so
distinct situations that share a code become indistinguishable: an engine that
is closed and a generation that is not frozen would both arrive as
`ServiceInternal`, although one is worth retrying against a reopened engine and
the other is a caller mistake. Errors are therefore shaped in two layers:

- A signal a caller branches on is a sentinel declared by the package that
  returns it: `engine.ErrClosed`, `engine.ErrNotFrozen`.
- How a failure should be reported outward is a category from the package
  `pkindex`, attached with `errors.Mark` so the original error and the context
  each call site added both survive: `ErrIO` for a local disk failure,
  `ErrCorrupted` for stored bytes that do not match the expected layout, and
  `ErrUnavailable` for a condition a retry may clear. A closed engine carries
  both `ErrClosed` and `ErrUnavailable`.
- A failure that is a bug in Milvus rather than a condition to act on — no
  shared resources, a value equal to the reserved tombstone — carries no
  category at all, so nothing downstream retries it or reads it as bad data.

Translation happens once, at the boundary that leaves the primary key index:
`pkindex.ToMerr` for a coordinator's gRPC service or a worker's task
result, and the streamingnode interceptor's own mapping to streaming status
errors. `ToMerr` maps `ErrCorrupted` to `ErrDataIntegrity`, `ErrIO` to
`ErrIoFailed`, `ErrUnavailable` to `ErrServiceUnavailable`, and anything
uncategorized to `ErrServiceInternal`; a `merr` passes through untouched. None
of these is caused by request content, so none is an input error. This mirrors
how the streaming package keeps `walimpls.ErrFenced` internal and translates at
its interceptor boundary. An error that escapes a boundary untranslated crosses
gRPC as code 65535, so each boundary carries a test covering every sentinel and
category it can produce.

A mark is only visible to `github.com/cockroachdb/errors.Is`, which is what
`errors` resolves to across this repository; the standard library's `errors.Is`
does not see it and reports false.

## Feasibility: many DBs per node

One Pebble DB per vchannel was checked before building on it, with 1 to 1024
DBs on one node: idle memory 87 to 125 KB per DB, 1024 DBs opened in parallel in
2.42 s, and no order-of-magnitude loss of aggregate write throughput from 64 to
1024 DBs (single run, variance not estimated). Steady state is about 200 KB and
7 file descriptors per DB. The read path was not part of that measurement.

## Verification

Unit tests, run with `-race`:

- codec: order preservation over 1e5 random pairs for both key types plus the
  boundary values; round trips; the value kind byte; golden bytes for both key
  types and both value kinds.
- pkindex: every category and an uncategorized error translate to the expected
  merr code with the call site's context still in the message; a merr passes
  through.
- sst: round trip; the ID names the file; a flipped byte inside a data block
  fails the point lookup and the scan rather than reading as a missing key;
  flush output and Writer output share the pinned table format; min/max keys;
  `ReadInfo` matches what the Writer reported and does not scan the table; a
  size that does not match the manifest fails the open; a reader uses the cache
  it is given; in-range misses are answered by the filter, not by data blocks;
  after `Preload` a miss costs no cache miss, and on a table with a two-level
  index a hit misses only on its data block; keys out of order are rejected
  as a caller bug, not as a disk failure.
- engine: write then read; delete masks; the active generation overrides the
  committed set; committed recency order; the full handover cycle; concurrent
  writes during a cycle are all retained; several overlapping L0 tables in one
  generation are merged into one staged table that keeps deletes and latest
  values; a large generation is staged as tables with disjoint key ranges;
  the staged tables answer every lookup like the generation did; a failed
  staging writes no `STAGED` and is redone under new IDs; staged tables
  carry the filter; committed lookups hit the node-level cache; a lookup right
  after an install faults in neither index nor filter; a table that stays in
  the set keeps its reader and its cached blocks, and a failed open leaves the
  set untouched; `MultiGet` and
  `Write` proceed while a rotation's or a drop's disk IO is held up; a
  concurrent read never sees a half-applied install; re-staging a generation
  returns the same tables under the same IDs, and an interrupted staging is
  redone; a staged table stays readable until its generation retires, and its
  staging is gone afterwards; retiring a generation that is not frozen
  changes nothing; warm restart restores every generation; `Open` deletes a retired
  generation even when its deletion stopped halfway, together with its
  staging, and never reopens it; unflushed writes do
  not survive a restart; reserved value rejected with no partial write; every
  method rejects work after `Close` with both `ErrClosed` and `ErrUnavailable`;
  an unknown generation reports `ErrNotFrozen`; opening without an ID
  allocator fails; `Destroy`.
- staging: re-flushing a generation returns the same tables under the same IDs,
  and an interrupted staging is redone under fresh ones.

`make static-check` passes.

## Follow-ups

- A caller-driven iterator on `sst.Reader`. The callback `Iter(fn)` cannot
  drive a k-way merge.
- Reporting which Milvus WAL position a frozen generation covers. Writes are
  applied concurrently, so apply order is not timetick order; whether the engine
  or its caller tracks this is undecided.
- Read-path measurements: committed lookup cost, cache hit benefit, cold-read
  benefit of the filter, and the cache budget the filter needs.
- `paramtable` wiring for the data directory, cache size and memtable size.
