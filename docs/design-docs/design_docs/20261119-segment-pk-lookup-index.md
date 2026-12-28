# Segment-local primary key lookup with STL_SORT

[Issue #56178](https://github.com/milvus-io/milvus/issues/56178)

## Summary

A sealed segment can answer primary-key lookups using physical PK order
(`data_sorted`) or a persisted scalar index over the PK column (`pk_indexed`).
Physical sorting rewrites every column, including the vectors. Building an
`STL_SORT` index keeps the original row offsets and writes a separate mapping
from keys to offsets. Its cost depends on key size and row count. It also adds
index build latency, storage and reader memory. A range scan may visit scattered
data pages. Measure these costs separately from the avoided sort rewrite.

The policy applies to the **segment**. New writes to an existing collection
may coexist with older physically sorted segments. The collection schema,
logical row semantics, primary-key type and user index definitions stay unchanged.
The independent write-path deduplication index in #52305 serves a different
purpose. This index supports reads of immutable segments.

## PK-ready policy

`dataCoord.segmentPKReadyPolicy` selects both scheduling and the PK term of
segment readiness. The default configuration enables compaction and sort
compaction. Under these settings `auto` resolves to `either`.

| Policy | Write decision | PK requirement |
| --- | --- | --- |
| `auto` | Use `either` when sort compaction is enabled, otherwise `none` | Inherit the selected policy |
| `either` | Build a lookup on eligible unsorted outputs | Physical ordering or a finished lookup artifact |
| `pk_indexed` | Also schedule lookups on eligible sorted segments | Finished lookup artifact |
| `sorted` | Use the existing sort scheduler | Physical ordering |
| `none` | Keep existing sort scheduling settings | No PK gate |

The sort scheduler also requires `dataCoord.enableCompaction`. Unknown policy
values fall back to `sorted` when sorting is enabled and to `none` otherwise.
Use `sorted` with sort compaction enabled for the previous write strategy.
For a schema that cannot use a single-column PK lookup, including a legacy
namespace collection, both `either` and `pk_indexed` require physical ordering.
This keeps scheduling and readiness consistent even if the cluster uses strict
mode. External collections bypass the PK gate.

### Flush and compaction

1. DataCoord resolves an ordinary INT64 or VARCHAR primary field from the
   local collection cache. A nonempty L1 flush keeps its segment ID, input
   order and truthful sort flags. Both normal flush and flushing-segment
   recovery avoid waiting for a replacement segment. A missing schema uses
   the existing sort path. A flush already hidden for sorting finishes that
   replacement after upgrade.
2. When a flush skips sorting for a PK lookup, DataCoord notifies both the
   index and stats inspectors directly. The implicit lookup, user indexes
   and text/JSON stats can build on the same unsorted segment. Periodic
   reconciliation also covers collections with no user indexes.
   Both sort triggers skip the segment unless the lookup fails under `either`.
   Empty segments, L0 deletes, external data, namespace ordering and import
   or clustering intermediates retain their existing handling.
3. Under `either` or `pk_indexed`, ordinary mix compaction of an eligible
   schema uses `mergeSplit` even when every input is sorted. Existing sorted
   segments transition on their next mix without an upgrade rewrite.
   DataCoord pins the merge settings per task for resource estimation and
   dispatch through the existing plan JSON. Input sort flags remain accurate.
   Other policies and schemas retain their merge settings.
4. Mix can consume visible unsorted inputs with ready lookups. Output offsets
   are new, so each eligible unsorted L1 output gets its own build, including
   staged members. A sorted result from an older plan satisfies `either`
   directly. Strict mode builds a lookup even then. The compactor never
   copies input PK indexes. `CompactionPlan.build_pk_index` remains unused.
5. Ordinary flush publishes data synchronously. Readers can use the unsorted
   fallback while the lookup builds. Staged compaction output must pass PK,
   user-index, data, schema and stats readiness before publication.

### System PK index identity

The index ID is `-pkFieldID`, scoped to the collection. The primary field ID
must be positive. User index IDs are positive. The physical definition
`__milvus_pk_lookup` is derived from schema and uses `index_type=STL_SORT`.
It has no user DDL row. Changing the policy cannot drop ownership of an
existing artifact. The regular index allocator supplies a distinct positive
build ID for each build.

The inspector checks retained tasks and segment summaries before enqueueing.
A running or failed task retains its normal lifecycle. Both the coordinator
fast path and worker threshold checks require a real build even for one row.
A successful worker response with no files cannot satisfy readiness. DataCoord
redispatches such a result only for dispatch versions 1 through 3. At version
4 or later it records a terminal failure. The persisted `IndexVersion` survives
restart and counts all dispatches, including earlier transient retries. A worker
`Retry` still follows the ordinary retry path. If catalog persistence fails,
DataCoord polls the same result again.

### Terminal lookup failures

The newest retained failed build suppresses duplicate scheduling. After the
failure is durable, DataCoord wakes sort selection and staged group inspection.

* With `either` and sorting enabled, physical sort can replace a failed
  unsorted segment. A staged mix uses the existing group sort protocol and
  keeps its sources visible until the replacement passes readiness.
* With `pk_indexed`, or explicit `either` without sorting for an unsorted
  output, a terminal failure aborts the staged mix and keeps its sources.
  Import and clustering retain their own publication protocols.
* An already visible flush stays readable through the existing fallback.
  Without a usable replacement its PK term remains unsatisfied.

### Manifest publication and recovery

Follow the [storage path contract](../../agent_guides/storage/path_contract.md#segment-index-summaries).
StorageV3 uses `dataCoord.index.writeSegmentIndexToManifest=true` by default.

* Creation pins the index store path version on the task. A V3 manifest
  build uses the segment-rooted layout. The scalar worker reads the PK field
  and returns file keys, sizes, versions and encryption metadata. DataCoord
  is the sole manifest publisher.
* `BuildManifestIndexInfo` combines those facts with the stable definition
  and the actual segment manifest base. The manifest owns the file list
  and relative path. No duplicate file list, PK flag or arbitrary collection
  parameters are stored in SegmentInfo.
* Under the existing build and segment locks, `CommitSegmentManifest` writes
  the revision and commits its pointer, index marker, compact index summary
  and task retirement together through the generic catalog’s `UpdateAtomic`. A failed transaction
  leaves the previous revision visible and the task available for retry.
  Concurrent writers use the latest segment revision.
* Readiness reads the newest retained record or completed summary without
  opening object storage. For a manifest completion the field ID, negative
  index ID, type, valid build and artifact marker must agree. A newer failed
  or pending task blocks readiness. User indexes never satisfy this test.
* Older layouts and tasks created with manifest writes disabled follow the
  existing catalog completion path. Recovery combines both sources regardless
  of the current switch. GC and column replacement use the same physical
  identity and file ownership rules as other scalar indexes.

### Loading

DataCoord includes the implicit definition in physical load snapshots.
Full resolution joins it to the pinned manifest or retained file record.
For local resolution QueryNode adds the implicit definition only when the
same response includes its live index ID. This keeps user index selection and
the physical lookup independent. Both loaders derive `pk_index_type=STL_SORT`
from the reserved artifact identity at load time. A user-supplied marker is
ignored. Malformed manifest identities or file paths fail load validation.

When a lookup arrives after the first load, committing the new manifest
revision advances the DataView for the same segment. A reader pinned to the
old view keeps its revision. QueryNode can resolve the new index without
reloading the base data. This does not guarantee immediate eviction of a
previously built lazy PK map. For catalog-only completion, recomputing an
unchanged loadable projection may leave the current view intact. Readers
can continue using the fallback until a subsequent load.

### segcore query dispatch

Segcore prefers the sorted column when both access paths are present.

| # | Operator | Location | data_sorted | pk_indexed (STL_SORT) |
|---|---|---|---|---|
| 1 | `Contain` | `cpp:1071` | column binary search | `IPkLookupReader::Contain` (O(log n)) |
| 2 | `search_pks` | `cpp:5026` | two-pointer merge | `IPkLookupReader::In(K)` — one batch membership |
| 3 | `search_batch_pks` | `cpp:5198` | sorted scan + ts | one `In(K)` over dedup'd keys + per-offset value lookup, then the same insert-ts filter (review #56179: no per-key N-bit bitmap) |
| 4 | `pk_range` | `cpp:5491` | sorted range | `IPkLookupReader::Range` (single-sided) |
| 5 | `pk_binary_range` | `cpp:5594` | sorted range | `IPkLookupReader::Range` (two-sided) |
| 6 | `find_first_n` | `cpp:5705` | sorted column scan, deduped (latest passing row per PK group) | `IPkLookupReader::FindFirstN` (PK-ordered, latest offset per PK) |
| 7 | `find_first_n_element` | `cpp:5769` | + cursor restore, deduped (last doc of each PK group) | lazy pk2offset (PK-ordered, equivalent, latest doc per PK) |
| 8 | Go PK-order merge | `schema.go:4203` | PK order | PK-ordered output via lazy pk2offset |

**Fixed implementation (`STL_SORT`)**: the in-repo STL_SORT scalar index is the
single PK lookup implementation (fixed-type decision 2026-12-08; the earlier
`OTHER` placeholder and its equivalence guarantee are removed). `STL_SORT`
implements
the interface on the in-repo scalar-index surface (registered via
`SortedIndexLoader`, `index/scalar/sort/SortedIndexLoader.cpp:1126`), adding
only the two PK-specific operators (`Contain`, `FindFirstN`) — no changes to the
existing In/Range operators. Operator-set equivalence with `data_sorted` is
inherited from the in-repo surface: segcore dispatches
through `dynamic_cast<const index::IPkLookupReader<T>*>`, so every operator
above runs on the same in-repo reader.

**Bonus**: the `LoadScalarIndex` skip (`cpp:1262`), today gated on
`is_sorted_by_pk_`, generalizes to "skip user PK scalar index when the segment
has any PK access path (`data_sorted` or `pk_indexed`)" — `pk_indexed`
inherits a memory saving that only `data_sorted` had. Loading the system PK
lookup index itself is **replace-tolerant** (treated like `is_replace`): it
erases only user (`pk_index_type == UNKNOWN`) registrations and never the
coexisting PK lookup registration on the same field (review #4830548591).

**Dedup is part of the PK-order contract** (review #4830548202): every PK's rows
form one group, and both access paths emit one row per group — `pk_indexed`
scans each value group and picks the largest unfiltered offset (`data_` has no
timestamp, so the offset is the only monotonic quantity); `data_sorted` scans
the sorted column, where a group's rows are adjacent, and picks the group's last
passing row. `find_first_n_element` emits only the **last** document of each PK
group, which is also the row the query-iterator cursor resolves back to on
resumption (`find_sorted_pk_last_doc_offset`). This dedup is a **behavior
correction on the `data_sorted` path**, which previously returned every passing
row — order-by-PK queries and query iterators showed duplicate PKs. Caveat:
`data_sorted` is produced by `MergeSort`, which breaks equal sort keys by reader
index, not by timestamp, so a group's internal order is column order, not
timestamp order. For the dominant paths (import rows sharing a commit timestamp,
normal upserts) the two orders coincide and both access paths pick the same row;
they can diverge only for a PK whose rows carry strictly decreasing timestamps
across merge-sorted inputs — a pathological pattern where either representative
remains a valid PK-deduped result.

## Replication and upgrades

CDC replicates logical mutations through the existing WAL. Each cluster
derives its own segment IDs, build IDs, indexes and manifest revisions.
No new replication message or DDL is introduced. Deploy compatible readers
and coordinators before enabling writes. An older reader may reject negative
summary IDs. Switching policy changes future scheduling and readiness,
and does not rewrite existing artifacts or make an older binary compatible.

## Verification

The Proxy management endpoint
`GET /api/v1/_dc/segments?in=dc&collection_id=<id>` reports
`pk_lookup_ready` for flushed segments with a known schema. DataCoord
evaluates the current policy on each request. This field describes the PK
condition only. It can be false after flush while the lookup is building,
and true with `is_sorted=false` after publication. An omitted value means
readiness is unknown. The field is computed without persisting extra metadata.

For Mix and ForceMerge tests, wait for the same source IDs across polls.
For each unsorted source verify visibility and PK readiness, and check any
required user indexes separately. Backup tests only need stable flushed
sources with the expected row count. Check handoff by observing placements
of the plan targets, retirement of the sources and the subsequent search.

For a collection with text matching and JSON shredding enabled, verify that
one flush schedules both stats jobs without waiting for reconciliation.
Fixtures that depend on physical sort outputs set
`dataCoord.segmentPKReadyPolicy=sorted` explicitly.

Exercise both PK types with shuffled keys, tiny segments and no user index.
Check the manifest revision, negative summary ID, positive build ID, artifact
files and task retirement. Repeat with a user scalar index on the PK.
Verify point, range, ordered iteration, duplicate keys, deletes and reload.
For staged mix outputs verify fresh offsets and publication after readiness.
Inject a catalog failure between artifact creation and commit, then retry
and verify the old view remains readable. Test disabled manifest writes and
legacy sorted data under `auto`. Check that all-sorted mix plans and resource
estimates agree under both write strategies. Deliver empty results across a
restart and verify the terminal record, sort replacement and strict-mode
abort. Load a later lookup revision while the earlier view is pinned.

For write amplification compare equal workloads before creating any user
index. Sum the increments of `milvus_storage_filesystem_write_bytes` with
`source="origin"` across filesystem instances. Divide by the bytes of the
initial flush (data, stats and initial manifest revisions). Include index files
and the extra manifest revision in the numerator. Cross-check the byte totals
against the object listing and count sort compactions separately. Exclude WAL
and subsequent user-index writes. The ratio varies with vector dimension,
compression, segment size and key distribution.

## Appendix A. The retired SPARSE scheme and its relationship to B+ trees

**Removal decision**: SPARSE (barrier + pages + leaf links) has been removed
from the main scheme; the slot it would have occupied is closed — the
fixed-type decision (2026-12-08) removed the `OTHER` placeholder, and
`STL_SORT` is the single PK lookup implementation (see the
[segcore query dispatch](#segcore-query-dispatch) subsection). This appendix
records only its mechanism and the B+Tree comparison, for future re-evaluation.

### Mechanism record

Each SPARSE page carries a `next` pointer (8 B/page), linking pages into an
ordered chain. Range queries and large-K order-by drop from "cross-page merge"
to "barrier locate start page → chained scan → contiguous in-page OffsetMap
span", absorbing the B+Tree leaf-chain's sequential-scan advantage while
keeping the compact barrier root, chunk alignment, and reuse of the in-page
legacy `OffsetMap`. This is the "static B+Tree leaf-chain shape": take
B+Tree's sequential scan, drop its multi-level structure and dynamism.

### Why not a full B+Tree

SPARSE is, in essence, a **static two-level B+Tree special case**: the root is
the barrier table, the leaves are the dense pages; the only differences from a
B+Tree are multi-level structure, leaf links, and dynamism. Dimension by
dimension:

| Dimension | SPARSE (barrier + pages + leaf links) | B+Tree |
|---|---|---|
| Structure | fixed 2-level: compact root + pages | multi-level h = O(log_B N), node-based storage |
| Point lookup | compact-root binary search, cache-friendly | pointer chase per level (random access) |
| Range scan | chained page scan (zero merge) | leaf-chain scan (same class) |
| Large-K order-by | chained page iterate | leaf-chain iterate (same class) |
| Memory | ÷K (root + pages) | internal nodes + leaf keys ≥ SPARSE |
| Dynamism | static, read-only | online insert/split/merge (unused on immutable segments) |
| Engineering cost | reuse legacy OffsetMap + one dispatch layer (no in-repo B+Tree) | new library + serialization + all operators move to tree paths |
| Layout affinity | pages aligned to chunk (8192 rows) | nodes sized by fanout/page, no affinity |

Decisive factors: sealed segments are **immutable** — B+Tree's dynamism is
discarded wholesale; the workload profile is **point-lookup-dominated** —
B+Tree pays pointer chases on the hot path; and there is **no in-repo B+Tree**
— the engineering cost is a new library. The design therefore absorbs
B+Tree's sequential-scan advantage via inter-page leaf links and does not
introduce a full B+Tree; it is revisited only if future collection shapes are
range-scan-dominated or segments become incrementally updatable.

## Appendix B: pk_indexed (STL_SORT) on-the-fly build at load time — discussion, not adopted

This design does **not** adopt on-the-fly building as a scheme: compaction
pre-building remains the single `pk_indexed` (STL_SORT) build track (see the
Compaction subsection). This appendix records only the discussion — moving the
in-repo lazy build path (`PkIndexTranslator::get_cells`,
`SystemIndexTranslator.cpp:274`: read the full PK column → insert into
`OffsetOrderedArray` → `seal()` sort → compressed offset2pk; the output is the
STL_SORT-shaped pk-ordered slot, cached in an evictable `pk_index_slot`) from "first query
triggers" to "at load" (`BuildPkIndexSlot`'s `eager` flag, `cpp:1029`) — across
three impact dimensions. Code facts show StorageV1 segments were already eager
at load (`cpp:7920` passes `GetStorageVersion() < STORAGE_V2`); StorageV2 moved
to lazy.

### 1. Load overhead

- **CPU**: one O(n log n) sort (`seal()` = `std::sort`) + full-column read
  (`PrefetchChunks` all chunks) + offset2pk compression per load. Same order as
  a persisted lookup build, but paid **per replica, per load**; pre-building
  runs once and is persisted and reused across replicas.
- **Memory peak**: build-time `all_pks` (extra n×8 B for int64) + the unsealed
  array + pk2offset + offset2pk coexist; peak exceeds steady state.
- **Latency**: large-segment sorts can stretch load latency and compete with
  vector-index loading and column loading for CPU — i.e., compaction latency is
  exchanged for load latency. Which side is more sensitive depends on replica
  count and segment size (many replicas amplify the load side).
- **Eviction jitter**: `pk_index_slot` is evictable (`support_eviction=true`);
  eager does not change evictability — a rebuilt index pays O(n log n) again;
  eager only guarantees readiness by the first served query.

### 2. Impact on lazy

The current lazy path (`PinPkIndex`, `cpp:4811` and more) is **the same build
function at a different time**. Moving it to load (eager):

- **Removes the first-query spike**: no more "first query pays the sort"; the
  cost is that the spike lands before load completes and cold segments cannot
  opt out of building.
- **Forces the PK column fully resident**: `get_cells` reads all chunks,
  conflicting with the mmap / lazy column-loading policy — workloads that
  could read the PK column on demand at query time are forced to read the whole
  column at load, touching all chunks early and breaking paged-read locality.
- **data_sorted unaffected**: with `is_sorted_by_pk_`, `get_cells` builds
  no pk2offset (int64 builds only the compressed offset2pk; varchar builds
  nothing) — the on-the-fly discussion applies only to physically unsorted
  `pk_indexed` (STL_SORT) segments.
- Essential trade-off: eager trades away lazy's "defer + evict" elasticity for
  first-query determinism.

### 3. Data-availability timing

- **Write side (when data is queryable)**: an ordinary flush can serve
  through the lazy fallback while the persisted lookup builds. The
  `PKLookupReady` gate delays publication of staged mix replacements.
  Their sources remain visible during the build.
- **Read side (when a segment can serve)**: eager is ready only after the
  load-time sort (available time = column load + sort); lazy can serve right
  after load and pays the sort on the first query. Eager pushes the
  serve-ready moment later by one sort duration.
- **Readiness contract**: on-the-fly makes `pk_indexed` (STL_SORT) ready == "PK
  column loaded" — etcd row, manifest entry, GC, and torn-meta races all
  disappear; but
  readiness can **no longer be declared ahead of time on the compaction side** —
  if "index published before data" scheduling is ever needed, on-the-fly
  cannot provide it.
- **Net**: on-the-fly frees "data availability" from the write-path index pass
  (queryable sooner) at the cost of slower per-replica load (serving later)
  plus losing lazy elasticity.

**Conclusion**: under this three-way trade-off the design keeps `pk_indexed`
(STL_SORT) pre-building as the single build track; this appendix is revisited only
if the workload profile shifts toward "write-path latency sensitivity exceeding
load latency", "replica-count explosion", or "PK-column mmap / on-demand
paging".
