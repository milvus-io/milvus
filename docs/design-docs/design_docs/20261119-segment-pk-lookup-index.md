# Segment-local Primary Key Lookup — the data_sorted Layout Policy and an Optional STL_SORT PK Lookup Index

- **Created:** 2026-11-19
- **Author(s):** TBD
- **Status:** Draft
- **Component:** DataCoord, DataNode, QueryNode, segcore
- **Related work:** Write-path Dedup Index (#52305), Segment-rooted index artifacts, DataCoord segment change staging (§5.3), sorted-int64 membership

## Summary

Milvus keeps a *physical PK order* invariant on sealed segments: after flush, an
asynchronous **sort compaction** fully re-orders every segment by primary key, and
query correctness/performance on the read side keys off the `IsSorted` flag
(`ChunkedSegmentSealedImpl.cpp`, 13 `is_sorted_by_pk_` branch points). This
"Sort-on-Write" layout is the only write-side cost that Milvus pays *beyond* an
LSM system (memtable sort is free in LSM; Milvus rewrites 100% of data twice —
read-all + write-all — in a separate pass).

This design splits "providing access by PK" into **two orthogonal strategies**
rather than treating SORTED as a "virtual index":

| Strategy | Data placement | Index materialization | Extra memory | Meaning |
|---|---|---|---|---|
| `data_sorted` | physically PK-ordered | **none** — the PK column *is* the access path; offset implied by position | 0 | layout strategy (today's behavior) |
| `pk_indexed` (`STL_SORT`) | insert-order (heap) | **the in-repo STL_SORT scalar index** (`ASCENDING_SORT`, built through the indexbuild scalar pipeline) | int64: 16 B/row; varchar: full key | index strategy: reuse the in-repo scalar index; no new data structure |

`data_sorted` and `pk_indexed` are two independent strategies: **sorting is a
physical layout fact, not an index type**. The strategy is selected per
collection (following `EnableSortCompaction`), with **`pk_indexed` as the
default** (decision 2026-12-03; supersedes the earlier `data_sorted` default):
write amplification is paid on every flush-sized batch regardless of query
pattern, so the index strategy is the steady-state default; `data_sorted`
remains an explicit option for deployments that prefer the zero-index, zero-
memory layout. The two can coexist (readiness by OR, see the readiness gate).
The PK lookup index has **exactly one implementation, `STL_SORT`** (fixed-type
decision 2026-12-08: the earlier `OTHER` placeholder and its equivalence
guarantee are removed from this design).

The default flip lands in two steps so readiness never regresses (see the
PK-ready policy section): the `auto` readiness policy turns
pk_indexed-preferred first (Q1-independent — `either`-shaped, accepts legacy
sorted segments through the migration window, keeps `none` where the legacy
gate was off); the compaction default producing `pk_indexed` artifacts ships
with the artifact build (Open question 1), because without a persisted artifact
no `pk_indexed` segment is ever `PKLookupReady`.

The core semantic change: **a segment's ability to serve PK queries is decided
by "PK access path available" (`PKLookupReady`)** — either `data_sorted`
(column binary search available) or `pk_indexed` (index ready) suffices, rather
than "must be physically sorted". Sorting is merely how the `data_sorted`
strategy is implemented.

## Problem: Current Design

### The Sort-on-Write pipeline (today)

1. Growing segments are append-only, PK-unsorted, and served reads via the
   in-memory `pk2offset` (`OffsetOrderedArray`, `InsertRecord.h`) — i.e. the
   read-side hot path is already Index-on-Heap.
2. After flush, segments are PK-unsorted. An independent **sort compaction**
   pass reads 100% of the data, sorts by PK, and writes 100% of the data back
   (`sort_compaction.go`). This is the only write-side cost beyond LSM.
3. `SortReady` (`segment_readiness.go:186`) gates a segment's publish/visibility
   on the sorted flag; segcore dispatches 13 `if (is_sorted_by_pk_)` branches to
   the sorted (column binary search) vs unsorted (`pk2offset`) paths.

### The hidden costs of the current design

- **Write amplification**: full read + full write + O(n log n) sort on every
  flush-sized batch, regardless of query pattern.
- **Readiness coupling**: "query available" == "physically sorted". There is no
  way to publish a segment whose PK access path is ready but whose data is not
  reordered — the two concepts are fused by accident of implementation, not by
  necessity.
- **Flag sprawl**: `IsSorted`, `IsSortedByNamespace`, `SortReady`, plus 13
  segcore branch points, plus the `SystemIndexTranslator` memory estimate —
  every new sort variant doubles the surface.

## Goals / Non-goals

### Goals

- Define **two strategies**: `data_sorted` (layout strategy, today's behavior)
  and `pk_indexed` (index strategy, `STL_SORT` implementation) + a
  **readiness contract** (`PKLookupReady`) — decoupling "physical sorting" from
  "index": sorting is a layout fact, not an index type.
- Make `pk_indexed` (`STL_SORT`) functionally equivalent to `data_sorted`
  across **every existing operator** (point, batch, range, order-by, delete
  replay, Go-side PK-order merge) — `STL_SORT` reuses the in-repo scalar-index
  operators, so equivalence is inherited from the in-repo surface.
- Register the index through the existing index channel — etcd-backed
  `SegmentIndex` row by default, manifest `_index/` artifact when
  `writeSegmentIndexToManifest` is on — so lifetime, GC, replication, and
  load follow established index plumbing (only `pk_indexed` needs it;
  `data_sorted` has no artifact).
- Keep `data_sorted` (today's sorted segments) semantics byte-for-byte
  identical (zero regression, zero migration for existing collections).

### Non-goals

- The **Write-path Dedup Index (#52305)** — a per-vchannel LSM tree consulted
  on the write path to deduplicate inserts. Same "Primary Key Index" name,
  different function point (write-side, cross-segment, "which segment") vs this
  design (read-side, segment-local, "which row"). See
  [Relationship to #52305](#relationship-to-write-path-dedup-index-52305).
- Dynamic (growing-segment) index maintenance — growing segments keep today's
  in-memory `pk2offset`.
- Vector indexes; scalar non-PK indexes.

## Design: Segment-local PK Lookup Index

### Core abstraction

```
SegmentInfo:
  DataSorted           bool   // layout fact: physically PK-ordered (old IsSorted, meaning unchanged)
  // No pk-index mirrors on SegmentInfo (R2): the PK index fact lives in
  // segment index meta and is served by the index catalog.

PK index fact — segment index meta is the ONLY authoritative carrier (R1):
  etcd track:    SegmentIndex row, system IndexID = -(pkFieldID), State=Finished,
                 IndexParams[pk_index_type] = "STL_SORT"
  manifest track: _index/ entry, Properties[pk_index_type] = "STL_SORT"

Wire contract (R3 — only irreducible cross-component signals):
  CompactionPlan.build_pk_index     // DataCoord -> DataNode: whether to build the fixed STL_SORT index; false = do not build
  // The DataNode -> DataCoord direction carries no handshake bit: the
  // pk_indexed fact is the Finished system SegmentIndex row DataCoord itself
  // registers (R1). The inline-build follow-up adds an artifact-location field
  // when the build lands (Open question 1).

segmentReadiness.PKLookupReady(segment):  // dispatch shell over the old SortReady
  DataSorted           -> segment.GetIsSorted() || segment.GetIsSortedByNamespace()   // legacy logic, unchanged
  PKIndexed (STL_SORT) -> index catalog: finished SegmentIndex row IndexID=-(pkFieldID) with pk_index_type marker
  neither              -> true (lazy-build fallback, today's unsorted behavior)
  both (DataSorted && PKIndexed) -> ready if either branch is true (OR)

segcore lookup dispatch:   // replaces 13 x if (is_sorted_by_pk_); DataSorted takes priority over PKIndexed
  DataSorted           -> column binary search (today's sorted paths, unchanged)
  PKIndexed (STL_SORT) -> IPkLookupReader<T> interface: Contain / In(K) / Range×2 / FindFirstN
                         (STL_SORT implements it on the in-repo scalar-index surface)
  neither              -> PinPkIndex lazy build (today's fallback, unchanged)
```

The PK lookup implementation — `STL_SORT` — is an
`IPkLookupReader<T>` (`index/contracts/query/IPkLookupReader.h`): a pure mixin
that extends `IScalarPredicateReader<T>` (In/NotIn/Range) with two PK-specific
operators, `Contain(const T&)` (O(log n) point membership, no row bitmap) and
`FindFirstN(limit, bitset) -> (PK-ordered offsets, has_more)` (the
SORTED-segment order-by contract). The predicate surface is inherited, so
consumers keep using the existing In/Range operators through the interface.

`FindFirstN` dedups by PK value (review #4830548202): each value appears at
most once in the result, as its **largest unfiltered row offset** — the
latest-per-key semantics pk2offset already implements
(`InsertRecord.h` `find_first_n_by_index` / `find_first_n_element_by_index`).
STL_SORT sorts by value alone (`IndexStructure::operator<` compares only the
value), so a value's rows are contiguous but their relative order is
unspecified: `FindFirstN` scans the whole group and emits the maximum passing
offset. `has_more` is true whenever a passing group exists beyond the filled
`limit`; `limit <= 0` means "no limit" (all groups).

Segcore dispatches against `IPkLookupReader`, not against the concrete
STL_SORT reader: the interface is what keeps `STL_SORT` (and any future
implementation) **operator-set equivalent to `data_sorted`** on the shared
surface. Cross-casting to `IPkLookupReader`
never selects a user scalar index on the PK field: a user INVERTED/Trie index
satisfies `IScalarPredicateReader` but never `IPkLookupReader`.

The **pk_indexed fact** travels from DataCoord to segcore as a
system-reserved index-param key `index::PK_INDEX_TYPE` (`"pk_index_type"`,
value `"STL_SORT"`): `MakeSealedIndexRegistration` maps it onto
`IndexRegistration::pk_index_type`, and `HasPkIndex`/`CreatePkIndexReader`
accept only registrations whose type is not `UNKNOWN`. The implementation is
**fixed to `STL_SORT`** (fixed-type decision 2026-12-08; the earlier `OTHER`
placeholder is removed). `UNKNOWN` stays reserved as the marker's zero value:
a user scalar index on the PK field never carries the key, so it stays
invisible to the PK lookup path, and a bug or a legacy segment cannot silently
fall back to a real index.

`DataSorted` and `PKIndexed` are **orthogonal and coexisting**: `DataSorted` is
a physical layout fact (not an index); `PKIndexed` is the access-path contract.
`data_sorted` segments need no index; `pk_indexed` segments carry only the
index; segments with neither fall back to lazy build. Coexisting segments
(`DataSorted && PKIndexed`) are ready by OR and dispatch on the `data_sorted`
path (cheaper, 0 memory).

### Strategy semantics

| Strategy | Access pattern | PK-order output | Range queries | Memory |
|---|---|---|---|---|
| `data_sorted` | column binary search / two-pointer merge | natural (offset order == PK order) | sequential span | 0 |
| `pk_indexed` (`STL_SORT`) | in-repo STL_SORT scalar-index operators | natural (index sorted by pk) | in-repo range operators | int64 16 B/row; varchar full key |

### Manifest registration (opt-in track)

The `_index/` channel (`internal/storagev2/packed/ffi_index.go`) is the
**opt-in** track, selected by `dataCoord.index.writeSegmentIndexToManifest`
(default off); the default track keeps index metadata independent of the
manifest and is described in the next subsection:

- `ManifestIndexDir = "_index"` — index artifacts live under the segment
  manifest base.
- `ManifestIndexInfo` — a completed index artifact registered in the manifest,
  path relative to `_index/`.
- `GetManifestIndexInfos` — read all registered artifacts.

Only `pk_indexed` (`STL_SORT`) registers index files; `data_sorted`
registers **no index artifact** — it is not an index; the offset is implied by
physical position, and readiness reads `IsSorted` directly. This makes "has a
PK lookup index" a manifest predicate that applies only to `pk_indexed`.

**Failure fallback (mandatory)**: if the index meta is missing or corrupt, the
segment is treated as "no PK lookup index" and queries fall back to
`PinPkIndex` lazy build (`ChunkedSegmentSealedImpl.cpp:4810`) — safe
degradation, never a load failure. This fallback also covers legacy segments
(see Compatibility).

### StorageV2: etcd-backed index meta (default track)

On the default track, index metadata is **independent of the manifest**:
DataCoord persists a per-segment `SegmentIndex` etcd row
(`internal/metastore/model/segment_index.go:9`; proto
`pkg/proto/indexpb/index_coord.pb.go:482`) with `IndexType`, `IndexFileKeys`,
`IndexStorePathVersion`, and the index files live under the **index store
root** (build-rooted layout, `IndexStorePathVersion` zero value), not under
the segment manifest base. The PK lookup index follows this default track:

- **Build**: `PKIndexBuilder` writes the artifact to the index store root
  (STL_SORT index files only; `data_sorted` registers nothing — it is not
  an index). **`STL_SORT` reuses the in-repo scalar-index build pipeline (the
  indexbuild scalar channel); the artifact is the in-repo STL_SORT index — no
  new data structure.** DataCoord records a `SegmentIndex` row keyed by (segment, PK
  field) with a **system-reserved index identity** — an auto-built PK index has
  no user `IndexID` (see
  [System PK index identity](#system-pk-index-identity-both-tracks)) — and sets
  `State=Finished` on publication. `State=Finished` is the durable readiness
  source for the etcd-backed branch of `pk_indexed` readiness
  (`PKLookupReady`).
- **Load chain**: querycoord fetches finished rows through `GetIndexInfos`
  (`internal/querycoordv2/meta/coordinator_broker.go:204`), assembles
  `querypb.FieldIndexInfo` (`IndexFiles` / `Uri` / `IndexStorePathVersion`),
  packs them into `SegmentLoadInfo.IndexInfos` (field 11) via
  `PackSegmentLoadInfo` (`internal/querycoordv2/utils/types.go:81`; struct
  `pkg/proto/querypb/query_coord.pb.go:2514`); querynode forwards them in
  `segcorepb.SegmentLoadInfo` (`pkg/proto/segcorepb/segcore.pb.go:1049`); the
  cgo boundary maps each `FieldIndexInfo` to `cgopb.LoadIndexInfo`
  (`pkg/proto/cgopb/cgo_msg.pb.go:25`), which segcore consumes at load time
  (`LoadScalarIndex`, `cpp:1262`).
- **Readiness convergence**: both tracks must converge on the same
  `PKLookupReady` predicate — manifest track: artifact entry present
  (`GetManifestIndexInfos`); etcd track: `SegmentIndex` row present with
  `State=Finished`. The two tracks are exclusive per segment (chosen once by
  `WriteSegmentIndexToManifest()`), so the shell must not double-count, and
  `Ready()` keeps its five-way shape.
- **data_sorted on the etcd track**: `IsSorted` stays the source of truth —
  `data_sorted` segments register no `SegmentIndex` row; legacy segments have
  no row and are unaffected. Rows belong only to `pk_indexed` segments.

### System PK index identity (both tracks)

An auto-built PK lookup index has **no user `IndexID`** — it is not created
through `CreateIndex`, so IndexCoord never allocates one — yet every load path
requires a stable identity: the etcd `SegmentIndex` row is upserted by
`IndexID` within a segment (`IndexMeta.setSegmentIndexSlot` displaces the row
of the same `IndexID`), and the manifest `ManifestIndexInfo` carries `IndexID`
alongside `IndexType`/`Properties`.

**Convention (option A, decision 2026-12-03)**: the system PK index uses a
**deterministic, system-reserved negative `IndexID`** derived from the PK
field — `systemPKIndexID = -(pkFieldID)`. Rationale and guarantees:

- **Deterministic**: a pure function of the schema — no allocator, no
  coordination, idempotent across rebuilds and DataNode retries; re-running
  the same compaction always upserts the same row (never a duplicate).
- **No collision**: user `IndexID`s come from the allocator (`AllocID`,
  `index_service.go:328`) in the positive TSO space; the negative range is
  reserved for system indexes.
- **Unique within a segment**: a segment has exactly one PK field, so
  `-(pkFieldID)` is unique per segment; the same negative value on different
  segments is a different row and is fine.
- **Distinguishes system from user on the same field**: a user INVERTED/Trie
  index on the PK field keeps its positive user `IndexID`; the load path
  separates the two by sign **plus** the semantic marker below.
- **Mirrors the estimate key**: the memory-estimate identity
  (`SystemIndexTranslator.cpp:235`, `seg_{segment_id}_pk_index`) stays
  unchanged; the negative `IndexID` is the metadata-row identity, the two are
  different namespaces that both exist by construction.

**Semantic marker (both tracks)**: the row/entry carries
`IndexParams[pk_index_type] = "STL_SORT"` (etcd: the `indexpb.SegmentIndex`
`IndexParams` that `appendSegmentIndexInfos` forwards into
`FieldIndexInfo.IndexParams`; manifest: `ManifestIndexInfo.Properties`). This
is the same system key segcore's load path already reads
(`MakeSealedIndexRegistration`), so `HasPkIndex` stays fully metadata-driven on
either track, independent of the sign convention.

**Resolved sub-decisions (2026-12-03)**: the three open points are settled —
(1) no base marker: the system ID is exactly `-(pkFieldID)`; future system
indexes on the same segment revisit the convention when they exist; (2) the
manifest track needs no extra discriminator — `pk_index_type` alone is
authoritative (a manifest entry carrying the system key IS a system PK index);
(3) no collection salting: the ID stays a pure function of the field, and a
future per-collection system index introduces its own convention when it
exists.

### Readiness gate (DataCoord)

`segmentReadiness.SortReady` (`segment_readiness.go:186`) becomes a dispatch
shell `PKLookupReady`; `Ready()` (the five-way AND at :126) keeps its shape and
all consumers (`Predicate`, `dist_handler`) are unchanged. The `DataSorted`
branch keeps the legacy `GetIsSorted() || GetIsSortedByNamespace()` logic
verbatim — old collections observe zero behavior change. The `pk_indexed`
(`STL_SORT`) branch reads its readiness source per track: a manifest artifact
entry on the manifest track, or a `SegmentIndex` row with `State=Finished` on
the etcd-backed track (see StorageV2 subsection). Segments with neither
strategy are ready (true, today's unsorted lazy-build fallback behavior);
coexisting segments use OR.

### PK-ready policy (`dataCoord.segmentPKReadyPolicy`)

The collection-level gate is selected explicitly by a new config
`dataCoord.segmentPKReadyPolicy` (refreshable string enum, default `auto`),
replacing the implicit `dataCoord.sortCompaction.enable`-derived selection for
readiness purposes. `dataCoord.sortCompaction.enable` is **deprecated**: it
keeps driving sort-compaction *scheduling* (policy `single.go`, task
`clustering.go`, index/build inspectors, bulk-import paths) unchanged, and only
feeds the `auto` resolution below.

| Policy | Meaning | `PKLookupReady(segment)` |
|---|---|---|
| `auto` (default) | **pk_indexed-preferred** (decision 2026-12-03): `sortCompaction.enable=true` → `either` (pk_indexed accepted, legacy sorted tolerated through the migration window; relaxation vs today's `sorted`, never a regression), `false` → `none` (legacy no-gate preserved verbatim). Once the STL_SORT artifact build (Open question 1) lands and the fleet has converged, `auto` becomes strict `pk_indexed`. | derived from the resolved policy |
| `sorted` | strict data_sorted: only physical PK order satisfies the gate | `IsSorted \|\| IsSortedByNamespace` |
| `pk_indexed` | strict index: only a persisted PK lookup artifact satisfies the gate | finished segment-index row `IndexID=-(pkFieldID)` carrying the `pk_index_type` marker (catalog) |
| `either` | sorted OR pk_indexed — accepts segments upgraded from the legacy sorted layout while a fleet migrates to the index strategy | OR of both branches |
| `none` | no PK-lookup readiness gate — every segment is ready | `true` |

Only the PK-lookup readiness gate (`segmentReadiness.PKLookupReady`) is
governed by this policy; every other `EnableSortCompaction()` consumer keeps
its current semantics. An unknown value degrades to the legacy fallback (never
over-permits readiness); external collections are always exempt.

### segcore query dispatch

Replace the 13 `if (is_sorted_by_pk_)` branch points with priority dispatch —
`DataSorted` before `PKIndexed` (column binary search is cheaper, 0 memory):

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

### Compaction (DataNode)

`canMergeSort` (`mix_compactor.go:591`) dispatches by strategy:

- `data_sorted` inputs → `mergeSortMultipleSegments` (unchanged; explicit option
  after the default flip).
- `pk_indexed` outputs (physically unsorted) → `mergeSplit` (data merged
  without reorder) + **rebuild the PK lookup index** on the merged segment.
  DataNode learns the strategy from the plan-level directive
  `CompactionPlan.build_pk_index` (it has no catalog access); the pk_indexed
  fact is the Finished system SegmentIndex row DataCoord registers (R1), and
  the inline-build follow-up carries the artifact location back on
  `CompactionSegment` (Open question 1).
- **Default** (decision 2026-12-03): new collections resolve to `pk_indexed` —
  `mergeSplit` + rebuild. This branch's dispatch flip ships with the artifact
  build (Open question 1): today `NewPKIndexBuilder` has no wired
  implementation, so a pk_indexed output would carry no Finished system
  SegmentIndex row and never satisfy the gate.

Introduce the **`PKIndexBuilder`** abstraction (needed only by `pk_indexed`):

```
input:  merged segment + whether the output is pk_indexed (only pk_indexed needs it)
output: PK lookup index artifact (_index/ file(s) + manifest entry)
data_sorted            -> no builder (layout already sorted; column is the access path)
pk_indexed (STL_SORT)  -> in-repo scalar-index build pipeline (indexbuild scalar channel); artifact is the in-repo STL_SORT index
```

Write amplification: `pk_indexed` pays only the index-build write (via the
in-repo scalar pipeline for `STL_SORT`), not a full data reorder + rewrite.

## Compatibility and upgrade path

Version deltas observed in the repo (evidence for the migration rules):

| Aspect | v2.6.21 | v3.0.0 | master |
|---|---|---|---|
| `is_sorted_by_pk_` branch points | 9 | 13 | 13 |
| `SystemIndexTranslator` (PK memory estimate) | absent | present | present |
| `IsSortedByNamespace` | 0 refs | 23 | 34 |
| `SortReady` gate (`segment_readiness.go`) | absent | absent | present |

Migration rules:

- Legacy segments without a PK lookup index artifact: `IsSorted=true` maps
  directly to `DataSorted=true` (zero migration); otherwise neither strategy
  applies → lazy-build fallback — identical to today. Zero re-write of existing
  data.
- New artifacts are only produced by compaction/import jobs that understand
  `build_pk_index` (only `pk_indexed`); nothing backfills historical segments.
  `build_pk_index` defaults to false (the proto3 zero value): a segment whose
  segment-index meta never carries the system key has no usable implementation,
  so a bug or a legacy segment cannot silently fall back to the STL_SORT index.
- The `IsSorted`/`IsSortedByNamespace` fields keep their meaning (physical
  reorder facts) so existing consumers (`canMergeSort`, `dist_handler`) do not
  need to change.

## Relationship to Write-path Dedup Index (#52305)

Both features descend from "Primary Key Index" but are orthogonal function
points; this design deliberately does **not** reuse the `primary-key-index/`
document directory or the `pkindex`/`PKIndexCoordService` names:

| | Write-path Dedup Index (#52305) | Segment-local PK Lookup Index (this) |
|---|---|---|
| Function | write-path dedup (upsert anti-duplicate) | read-path row location |
| Scope | per-vchannel LSM tree (cross-segment) | per-segment (segment-local) |
| Writer | streamingnode (with WAL) | datanode (compaction) |
| Question answered | "which segment holds this pk" | "which row (offset) holds this pk" |
| Data structure | LSM / SST | in-repo STL_SORT scalar index |

Naming in this design: `pk_lookup_index` for fields/proto (avoiding
`pk_index`/`pkindex` collisions); the readiness predicate has the internal name
`PKLookupReady` and is documented as `pk_lookup_ready`.

## CDC / Replication

Per the streaming replication rules (docs/agent_guides/streaming-system/
replication/replicate.md): the PK lookup index is **derived physical state** —
each cluster builds it locally from the WAL messages; it is not replicated. The
PK index fact is derived segment index meta (system `SegmentIndex` row /
manifest `_index/` entry written by DataCoord), not a segment-state mirror; the
index files themselves are excluded from replication (built on the secondary
like any local physical layout).

## Verification plan (G1–G4)

- **G1 (data, not just transform)**: audit every construction/consumption point
  of the PK lookup access-path readiness across the whole repo — the 13 segcore
  branch points, `segmentReadiness`, `dist_handler`, `canMergeSort`,
  `SystemIndexTranslator`, `LoadScalarIndex`. Verify the `data_sorted` legacy
  paths are byte-identical after dispatch refactor.
- **G2 (failure modes end-to-end)**: fault-inject missing/corrupt index meta
  for each strategy (`data_sorted`/`pk_indexed`) → confirm the query lands on
  the intended fallback (lazy build / no-index path), never on a load failure
  or a wrong result.
- **G3 (no over-claim)**: commit/PR body claims only what is verified end-to-end;
  this design makes **no performance promises** (the performance comparison has
  been removed from this document); any performance claim must be asserted only
  after measurement.
- **G4 (adversarial self-review)**: enumerate un-traced failure modes (index
  meta torn write, GC racing compaction, mixed-version segments, replication
  topology) before submitting for review.

## Open questions

1. Is the `PKIndexBuilder` `STL_SORT` implementation (reusing the in-repo
   scalar-index pipeline) in scope of this
   design, or a follow-up? (This document defines the contract; implementation
   may land in a second phase.)
2. ~~Does the `SORTED` meta-only file share the manifest entry type with
   `STL_SORT` (a `type` discriminator in the entry)?~~ — void: `data_sorted`
   is not an index and registers no artifact (see the Manifest subsection).
3. Default strategy confirmed as `data_sorted`? — **superseded 2026-12-03: the
   default strategy is `pk_indexed`** (write amplification is paid on every
   flush-sized batch regardless of query pattern, so the index strategy is the
   steady-state default; `data_sorted` stays an explicit option). Landing
   order: the `auto` readiness policy turns pk_indexed-preferred
   (`either`-shaped, Q1-independent) first; the compaction default producing
   `pk_indexed` artifacts ships with the artifact build (question 1), because
   without a persisted artifact no pk_indexed segment is ever `PKLookupReady`.
4. `STL_SORT` reuse scope: only the PK field via the in-repo scalar-index
   pipeline, or generalized to any scalar field? (Currently reusing per PK
   field; no new operators.) — confirm.
5. System identity for the auto-built PK lookup index on the etcd track (only
   `pk_indexed` (`STL_SORT`)): a `SegmentIndex` row requires an `IndexID`;
   reserve a system ID per PK field (mirroring the `SystemIndexTranslator`
   estimate key). — **resolved 2026-12-03 (option A): deterministic
   system-reserved negative `IndexID` = `-(pkFieldID)`, with
   `IndexParams[pk_index_type]="STL_SORT"` as the semantic marker on both
   tracks** (see
   [System PK index identity](#system-pk-index-identity-both-tracks)); the
   negative-base marker, manifest discriminator, and collection-salting
   sub-decisions are resolved (2026-12-03): `-(pkFieldID)` exactly, no extra
   discriminator, no salting.
6. No full B+Tree until in-segment online update becomes a requirement: the
   removed SPARSE scheme (mechanism recorded in Appendix B) absorbed its
   sequential-scan advantage via leaf links; B+Tree's
   multi-level structure and dynamism only pay off in a future where segments
   can be updated incrementally — confirm.
7. Dispatch priority for coexisting segments (`DataSorted && PKIndexed`):
   queries take the `data_sorted` path (column binary search is cheaper,
   0 memory); readiness by OR — confirm.

## References

- `internal/core/src/segcore/ChunkedSegmentSealedImpl.cpp` — 13 sorted branch
  points (:935/:1036/:1262/:3524/:4810/:4932/:5097/:5161/:5220/:5267/:5363/:5382/:5449)
- `internal/core/src/index/Meta.h:62` — `ASCENDING_SORT = "STL_SORT"` (in-repo scalar index type name)
- `internal/core/src/index/scalar/sort/SortedIndexLoader.cpp:1126` — STL_SORT index loader registration
- `internal/core/src/segcore/SegmentLoadInfoTest.cpp:4251/:4272` — STL_SORT carries raw data and must NOT be skipped by `LoadScalarIndex`
- `internal/core/src/segcore/ChunkedSegmentSealedTest.cpp:1441/:1467` — evidence that STL_SORT indexes carry raw data
- `internal/core/src/segcore/ChunkedSegmentSealedImpl.h:1066` —
  `search_pks_with_two_pointers_impl`
- `internal/datacoord/meta/segment_readiness.go:186` — `SortReady`
  (`PKLookupReady` dispatch-shell refactor point)
- `internal/datanode/compactor/mix_compactor.go:591` — `canMergeSort`
- `internal/datanode/compactor/sort_compaction.go` — full reorder pass
- `internal/storagev2/packed/ffi_index.go` — `_index/` manifest channel
- `internal/datacoord/index/meta.go:323` — `WriteSegmentIndexToManifest` (opt-in switch)
- `internal/metastore/model/segment_index.go:9` — etcd-backed `SegmentIndex` row
- `internal/querycoordv2/meta/coordinator_broker.go:204` — `GetIndexInfos` (etcd index meta → querycoord)
- `internal/querycoordv2/utils/types.go:81` — `PackSegmentLoadInfo`
- `pkg/proto/cgopb/cgo_msg.pb.go:25` — `LoadIndexInfo` (cgo boundary)
- `pkg/util/typeutil/schema.go:4203` — `SelectMinPKWithTimestamp` (Go PK-order merge)
- `internal/core/src/segcore/storagev2translator/SystemIndexTranslator.cpp:60-89`
  — PK index memory estimate
- `internal/core/src/segcore/storagev2translator/SystemIndexTranslator.cpp:274`
  — `PkIndexTranslator::get_cells` (on-the-fly PK-slot build; output is the
  STL_SORT shape)
- `internal/core/src/segcore/ChunkedSegmentSealedImpl.cpp:1029` —
  `BuildPkIndexSlot` (`eager` pre-build); `:7920` — load-time eager switch
- `internal/core/src/segcore/InsertRecord.h:728` — `OffsetOrderedArray::seal`
  (`std::sort`)
- `docs/design-docs/design_docs/primary-key-index/core-library.md` and
  `manifest.md` — Write-path Dedup Index (#52305)
- `docs/design-docs/design_docs/20260909-datacoord-segment-change-staging-design.md`
  — §5.3 readiness predicate origin
- `docs/design-docs/design_docs/20261019-segment-rooted-index-artifacts.md` —
  `_index/` artifact placement

## Appendix: Sort-on-Write vs Index-on-Heap — flavor positioning

Background-analysis sediment; the terminology was settled in conversation. Every
PK-ordered read-access scheme is one of two flavors:

| Dimension | Sort-on-Write (sorted columnar) | Index-on-Heap (LSM / append + auxiliary index) |
|---|---|---|
| Physical layout | data physically reordered by PK | insert/append order preserved |
| The PK index | the sorted PK column itself (column *is* the index; 0 memory) | auxiliary pk→offset map (in-memory or on-disk) |
| Write cost | read-all + sort + write-all (full reorder pass) | append-only; no reorder |
| Point lookup | binary search on the column | index lookup, then gather |
| Range scan | sequential span over the column | random gather over row positions |
| Memory | 0 (the index is the column) | index resident (`pk_indexed`) |
| Representative systems | ClickHouse `ORDER BY key`; sorted columnar engines | Cassandra / RocksDB LSM; Milvus growing-segment `pk2offset` |

A third, hybrid flavor sorts only inside the write buffer and flushes sorted
runs (LSM memtable sort): the sort cost is amortized in memory, and range scans
recover run-local sequential access. Milvus's memtable-equivalent — the growing
segment — does not sort at all: it is Index-on-Heap; the sealed segment is the
Sort-on-Write flavor.

**Milvus's four-layer pipeline maps onto the two schools:**

```
WAL → write buffer (pure append) → growing segment (Index-on-Heap: in-memory pk2offset)
     → sealed segment (Sort-on-Write: sort compaction reorders 100% of data)
```

The only write-side cost Milvus pays *beyond* an LSM system is the sealed-segment
sort-compaction pass (full read + full write + O(n log n) sort). Every layer
before it is either free (append) or in-memory (growing-segment index).

**Where this design's two strategies land:**

| This design's strategy | School | Rationale |
|---|---|---|
| `data_sorted` | Sort-on-Write | the sorted column *is* the access path; 0 memory; sequential ranges |
| `pk_indexed` (`STL_SORT`) | Index-on-Heap | in-repo STL_SORT scalar index — explicit mapping for the PK field, reusing in-repo operators |

Choosing per collection therefore chooses between the two schools on the
trade-off triangle of write amplification / memory / range-scan locality.
`pk_indexed` (`STL_SORT`) is the **default** (decision 2026-12-03: the
steady-state choice for write-amplification-sensitive, point-lookup-dominated
workloads); `data_sorted` stays an explicit option for the zero-index,
zero-memory layout. Existing collections keep their current behavior — the
`auto` readiness policy never regresses the legacy gate (see the PK-ready
policy section).

## Appendix B: the SPARSE scheme (removed) — mechanism record and why not a full B+Tree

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

## Appendix C: pk_indexed (STL_SORT) on-the-fly build at load time — discussion, not adopted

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
  compaction pre-building, but paid **per replica, per load**; pre-building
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

- **Write side (when data is queryable)**: with pre-building, segment
  publication depends on compaction finishing the index artifact
  (`PKLookupReady` gate) — the index build sits on the write path and delays
  data availability. With on-the-fly, compaction runs only `mergeSplit` and
  builds no index — the same batch of data becomes queryable sooner. This is
  on-the-fly's largest structural advantage over pre-building.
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
