# No-Raw-Data Mode with Source Location for Parquet External Collections

- **Feature DRI:** weiliu1031
- **Status:** Implemented (PR #56474)
- **Date:** 2026-12-01
- **Updated:** 2026-12-07
- **Source baseline:** Milvus `master` (`support-no-rawdata` branch)
- **Storage dependency:** `milvus-io/milvus-storage` (`bae7a267` / `953f0b5f`)

## Summary

Add a two-phase no-raw-data serving lifecycle for Parquet external collections
using two persisted collection properties:

```yaml
external.no_raw_data_mode: true     # immutable creation-time policy
external.no_raw_data_frozen: true   # one-way Freeze gate before Load / source deletion
```

The default for both is `false`. Setting `external.no_raw_data_mode` to `true`
at creation selects no-raw-data serving and also injects the read-only builtin
column `__source_location__`. There is no separate locator switch, locator-only
mode, or public mode enum. Each locator identifies the original object and its
zero-based physical row ordinal:

```text
s3://<endpoint>/<bucket>/<percent-encoded-key>.parquet#row=1234
```

Milvus computes each requested value on demand from the segment manifest and
matched segment offset. It retains only fragment-level range metadata, not an
offset-to-location cache or a persisted string per row. The existing Int64 virtual
primary key remains unchanged. Enabled collections permit only PK, score, and explicitly
requested locator output, even while source files are still present.

`external.no_raw_data_mode=true` selects the policy; it does not declare that
data is ready for loading or deletion. During the mutable **Build Phase**
(`no_raw_data_frozen=false`), `LoadCollection` / `LoadPartitions` are rejected;
the user refreshes source data and builds eligible vector ANN indexes (and any
optional scalar indexes) while source files remain available. Every
segment/ANN-field pair (and every user-created scalar index on a non-empty
segment) must actually build and persist its index; small-segment skipping is
disabled for this mode, and all-null ANN builds fail before Freeze. Once
preparation finishes, the user explicitly transitions the collection into its
immutable **Serving Phase** by setting `external.no_raw_data_frozen="true"`
alone via `AlterCollection`. Under the exclusive collection broadcast lock,
Freeze atomically validates that the collection is unloaded, has non-empty
flushed segments, has no active refresh jobs or pending refresh schema updates
or uncommitted segment change groups, has an admitted persisted ANN index on
every vector field and every live segment, and has every active scalar index
`Finished`, then synchronously reconciles DataView before committing
`external.no_raw_data_frozen="true"`.

After Freeze commits, schema, index definitions, collection/partition DDLs, and
`BatchUpdateManifest` become permanently read-only (all such mutating DDLs and
control operations — `CreateIndex`, `DropIndex`, `AlterIndex`,
`AlterCollection*`, `RenameCollection`, `AddField`, `DropField`,
`TruncateCollection`, `CreatePartition`, `DropPartition`,
`BatchUpdateManifest`, and `CreateSnapshot` — are rejected, and background
`IndexInspector` / `StatsInspector` skip frozen collections outside an active
frozen refresh waiting for artifacts). A frozen Parquet refresh reuses published
row ranges for surviving files and repacks modified segments under fresh IDs.
The entire previous generation stays loadable until the replacement generation
has passed the same artifact checks required by Freeze.
Once frozen (and after any frozen refresh completes), the owner may safely
delete the source Parquet objects and load the collection. QueryNode
skips injecting external credentials and loading raw external data columns
entirely, validates the segment source map at load, and checks each required
ANN reader before first use. It serves pure ANN Search and
index-satisfied scalar filters without source I/O (including across restart,
release/load, and new replicas). Unindexed external reads or filters return
`Unsupported` cleanly without crashing or poisoning valid ANN resources.

`external.no_raw_data_mode` is immutable after creation, and
`external.no_raw_data_frozen` transitions one-way `false -> true`. Collections
using `EnableDynamicField`, `StructArrayFields`, `SparseFloatVector`,
`ArrayOfVector`, `preserve_field_ids`, or a replication topology cannot select
this mode. `enable_match=true` (`TextIndexJob`) and `ttl_field` (Entity TTL on
`TIMESTAMPTZ`) are supported via Freeze-gated index requirements: before Freeze,
every `enable_match` field must have a completed `TextIndexJob` on every live
segment and `ttl_field` must have a finished visible `STL_SORT` scalar index on
every live segment. `JsonKeyStats` (JSON shredding) is also allowed during the
mutable Build Phase when `common.enabledJSONShredding` is enabled and the
legacy `dataCoord.jsonShreddingTriggerCount` is nonzero, gated at
Freeze so all active/required `JsonKeyIndexJob` tasks finish before external
source files are deleted, and skipped after Freeze.

## Motivation and Existing Behavior

A segment can contain fragments from many Parquet files. Consumers need the
source object and row position to retrieve original data or join search results
with an external processing pipeline. A segment-local virtual primary key does
not directly provide that location and can change when source rows are assigned
to a new segment.

The inspected implementation already provides the required inputs:

- External fragments describe `FilePath`, `StartRow`, `EndRow`, and `RowCount`.
  Large files can be split into multiple fragments. See [fragment metadata][1].
- `SegmentLoadInfo::GetColumnGroups()` exposes and caches manifest column
  groups inside Milvus. See [manifest loading][2].
- Search output materialization has the matched `seg_offsets_` and a captured
  read snapshot. See [output materialization][3].
- Sealed segment state has an immutable publication boundary for load metadata
  and runtime resources. See [published segment state][4].

These interfaces support an implementation in Milvus. No new Parquet data column,
manifest format, or milvus-storage reader API is expected to be necessary.
Volume-backed physical URI resolution remains an integration check described
below.

### Verified Parquet Manifest Layout and Row Order

The following source trace covers the pinned Milvus and milvus-storage versions.
It establishes the producer and reader contracts used by this design. Runtime
validation remains part of the implementation plan.

1. DataNode obtains each file's row count and splits it into physical-file row
   ranges. `SplitFileToFragments` emits `[0, limit)`, `[limit, 2 * limit)`, and
   the final partial range. Segment packing stably sorts fragments by descending
   `RowCount`, then appends each fragment to the currently smallest bin. The
   resulting bin order becomes that segment's manifest order. Source discovery
   order and lexical file order cannot reconstruct segment offsets. [7], [8]
2. `CreateSegmentManifestWithBasePathAndExtfs` routes Parquet through
   `CreateManifestForSegment`. Its `createColumnGroups` preserves the fragment
   slice order when constructing paths and start/end arrays.
   `loon_column_groups_create` produces one original-data column group containing
   all requested source columns, with one ordered file entry per fragment.
   The FFI bridge, transaction append, and Avro array serialization preserve
   that file order. [9], [10], [11], [12], [30]
3. A segment can acquire additional original-data groups. After Add Field,
   refresh calls `patchSegmentForMissingColumns` and
   `AppendSegmentManifestColumns`, which append a group for the missing source
   columns using the retained segment's fragments. Function execution separately
   appends generated-output groups. Therefore enabled collections must support
   several original-data groups and distinguish them from function outputs by
   schema column ownership. [13], [15], [31]
4. Sequential/chunk reads walk files in manifest order. For each file,
   `ColumnGroupReaderImpl::append_file_metadata` intersects its physical
   `[start_index, end_index)` with the Parquet row groups, preserves row-group
   order, and accumulates `global_row_end`. Async open collects the same indexed
   file results before assembling metadata. Parquet row-group offsets accumulate
   physical row counts in file order. [16], [17]
5. Take uses the same coordinate system. `TakeTask::Build` walks manifest files,
   accumulates `end_index - start_index`, and computes each physical file offset
   as `start_index + row_index - logical_start`. The lazy reader passes these
   file offsets to the Parquet reader. The source-location resolver uses this
   same formula with metadata only. [18], [19]

The first implementation accepts original groups with the same ordered
`(path, start_index, end_index)` sequence and Parquet format. This covers new
segments and the current missing-column append producer. Keep a linear ordered
comparison across groups. General equivalence across differently split ranges
is deferred. `sameFragmentSet` and `manifestColumnGroupsToFragments` serve refresh
membership and deduplication, and cannot establish this ordered invariant. Build
the map from the full cached C++ column groups. [14]

The pinned chunk reader rejects stored zero-width ranges, while Take planning
can skip them. For consistent behavior across both paths, enabled segment
preparation requires `0 <= start_index < end_index` for every stored source
entry. Empty query results remain valid. Adding ingestion support for empty
source files is separate from this feature. [16], [18]

## Scope

The first version supports Parquet external collections created with
`external.no_raw_data_mode=true`. Search, HybridSearch, Query, and their iterator
and requery paths recognize the locator through existing output-field mechanisms.
Only eligible pure ANN Search carries the source-independent availability
promise; recognizing an output field does not guarantee that every query's
internal computations can run without the source.

The feature does not change PK values or types, provide reverse lookup by source
location, support other external formats, or make the builtin usable for
filtering, sorting, grouping, aggregation, indexing, or function input. It does
not offer locator output with unrestricted ordinary-field projections. Source
contents and row order must remain immutable while ingesting and building
indexes. Users retain source files until serving readiness has been established.

Existing collections cannot enable or disable the switch in version one. When
it is absent or false, existing schema and query behavior are unchanged; no
builtin is injected. A user-defined field with the same name remains ordinary.

### First-Version Contract After Source Deletion

The supported minimum is pure ANN Search on an eligible persisted vector index,
with PK, score, and `__source_location__` output. This request must work with the
original Parquet objects unavailable, including cold load, release/load, restart,
and loading a new QueryNode replica. Retain the manifest, schema, row counts,
index artifacts, and all index-to-segment row mappings needed by that request.
The locator continues to describe historical provenance; it no longer promises
that the referenced object can be read.

Whenever the switch is true, enforce a PK/score/locator output allowlist across
Search, HybridSearch, Query/Get, iterators, and requery paths. Score is the normal
search-result score/distance, not a physical field or an extra Query output.
Reject ordinary scalar, vector, dynamic-field, and wildcard projections in
Proxy, regardless of whether their values remain readable. Do not silently drop
disallowed fields. Reject aggregation and group-by requests in this first mode
version, including results carried outside ordinary `output_fields`.

Filters and other permitted internal computations need not be classified by a
new exhaustive index-capability framework. QueryNode skips loading raw external
data columns in this mode, so index-satisfied filters succeed without source I/O
while any operation requiring raw external source data returns `Unsupported`
even while source files remain present. This includes unindexed-field scans,
NGRAM candidate verification, and raw JSON/ARRAY reads. An indexed field is not
proof that every operation on it avoids raw reads (for example, `INVERTED`
indexes do not expose `ValueLookup` for `ORDER BY` or column-to-column compare).
See the existing candidate-refinement, arithmetic, and index-selection paths.
[48], [49], [50]

Keep user-visible projection separate from fields required internally for
filtering, reranking, or other execution stages. Enforce the output allowlist
without deleting those dependencies or changing predicate semantics; internal
raw reads remain subject to the same failure handling. Current search planning
can add internal fields and separate group-by results after initial output
translation. [51] Existing request validation still applies, including the
builtin's output-only restrictions. Successful filtered searches, Query,
HybridSearch, and reranking are outside the pure-ANN availability guarantee.

Even a Search without a user filter receives an implicit predicate when
`ttl_field` is configured (`ttl_field IS NULL OR ttl_field > now`), which would
read raw timestamp columns unless satisfied by an index. Under Freeze gating,
`ttl_field` is admitted only when backed by a finished visible `STL_SORT` scalar
index (which evaluates `IS NULL`, `>`, and `ValueLookup` purely from persisted
index artifacts) on every live segment before Freeze. [56], [57]

Index task `Finished` alone is insufficient for eligibility. Current small or
no-build cases can finish without uploading a usable index. The row threshold
defaults to 1024, and nullable-vector eligibility uses effective non-null rows;
`NoTrain` types such as FLAT/BIN_FLAT also take the no-build path. Merely lowering
the threshold does not eliminate all of these cases. [41], [52], [53], [54]

For every retained segment with searchable vectors and every ANN vector field
covered by this mode, require a real persisted search artifact. Force actual
index building rather than merely rejecting skipped segments at Load time:

- Disable the small-data no-build optimization for enabled collections, including
  decisions based on effective non-null rows and, for supported vector-array
  types, element counts. Do not globally lower the threshold or change ordinary
  collections. Keep coordinator classification and worker-preparation decisions
  consistent (`CanCompleteOnCoordinator` and `prepareForWorker`). [69], [70]
- A `NoTrain` classification does not exempt a type from producing persisted
  artifacts. Because `FLAT`/`BIN_FLAT` currently take the no-build path without
  persisted index files in Milvus, version one excludes `NoTrain` types and
  rejects them immediately at `CreateIndex` as well as at Freeze admission and
  QueryNode load. Never report successful indexing solely because training is
  unnecessary. Do not introduce an automatic fallback index type.
- Preserve the selected algorithm's real training/data/parameter constraints.
  Forcing the task to run does not make every configuration valid for tiny data.
  Reject known unsupported configurations early; a build failure remains a
  failure and blocks Freeze admission rather than becoming fake success.
- For nullable vector fields whose effective non-null row count is zero
  (`effectiveRows == 0`), version one excludes all-null required ANN domains
  without introducing a new empty-domain persistence protocol. Because an
  all-null vector build uploads only validity sidecar entries (`valid_data` /
  `valid_data_count` + `SLICE_META`) with no Knowhere engine payload, DataCoord
  `SetJobInfo` rejects engine-free ANN build results as `IndexState_Failed`
  before Freeze can admit them (so an all-null collection is never irreversibly
  frozen). QueryNode also checks the persisted reader's type and
  requires both a positive row count and a positive `VectorIndexReader::ValidCount()`. [80]

Load and Reopen check required artifact descriptors and register the corresponding
index slots. For ANN and TTL indexes, warmup follows four levels in order.
A false `ShouldPreload(field)` disables synchronous warmup. Otherwise an explicit
index policy takes precedence over the collection's vector/scalar index policy,
which defaults to the node's global policy.

- With effective `Sync`, materialization and reader validation finish before
  the new segment generation is published.
- With `Async` or `Disable`, `IndexInventory` checks the reader on first access.
  Concurrent readers share the validation gate for that entry. A waiting caller
  can cancel independently. Only successful prefetch and validation mark the
  entry ready. Failure propagates to the caller and a later access can retry
  using retained artifacts. [83], [84], [88]

Current external fake binlogs carry no actual per-field null counts, while
statistics reconstruction seeds their member fields with zero null counts.
Consequently, coordinator `effectiveRows` can equal the segment row count even
for an all-null source field. These synthesized statistics and missing
statistics are therefore not used to skip ANN builds; DataCoord requires real
engine artifacts at task completion and Freeze, and QueryNode re-verifies
`ValidCount() > 0` before using the reader. [78], [79], [53]

Mandatory Freeze admission applies to all relevant segment/vector-field pairs
and to every active user-created scalar index, not to unindexed scalar fields
and not to the locator builtin. Users still choose an admitted ANN index
configuration through existing index APIs. Creating scalar indexes remains
optional (unindexed scalar filters return `Unsupported` cleanly); however, once
a user creates a physical scalar index on an enabled collection, DataCoord
disables the small-segment no-build threshold (`MinSegmentNumRowsToEnableIndex`)
for every non-empty segment and Freeze requires every active scalar index to be
`Finished` on every live segment so IndexNode never needs to read deleted
source Parquet files after Freeze. Deprecated `JSONFlatIndex` definitions
(logical-only, no physical artifacts) are rejected at `CreateIndex`.

Freeze admission verifies actual persisted artifacts and complete segment
coverage. Scheduling a build is not proof that it succeeded. Never omit a
searchable segment, rely on a raw-vector scan, or count an in-memory interim
index as a retained artifact. `HasRawData` describes value retrieval from an
index; it is not a universal prerequisite for ANN or proof that every operation
avoids source reads. [42]

Admit persisted vector indexes by capability and artifact facts rather than a
hardcoded allowlist of concrete ANN index names:

- Go admission and C++ Segcore consult their local Knowhere registry. Any
  registered (including plugin/cloud indexes such as
  `CARDINAL_TIERED`, `AISAQ`, `SCANN`, `IVF_RABITQ`, `HNSW_*`, `IVF_*`,
  `BIN_IVF_FLAT`, `DISKANN`, etc.) trained vector index that produces real persisted index
  artifacts (`!NO_TRAIN`, non-interim) is admitted, including `AUTOINDEX` once
  expanded into a trained persisted index type.
- `FLAT`, `BIN_FLAT`, `GPU_BRUTE_FORCE`, `GPU_CUVS_BRUTE_FORCE`, all `NO_TRAIN` types, interim/concurrent types
  (`SCANN_DVR`, `*_CC`), unexpanded `AUTOINDEX` / empty types, scalar index
  types on vector fields, and index types not registered in Knowhere are
  rejected at `CreateIndex`, Freeze admission, QueryNode load, and C++ Segcore
  load (`ErrParameterInvalid` / `ErrIndexNotSupported` / `DataFormatBroken`).
  `SparseFloatVector`, `ArrayOfVector`, `EnableDynamicField`, and
  `StructArrayFields` are rejected at schema creation/alteration.
  `enable_match=true` (`TextIndexJob`), `JsonKeyStats` (`JsonKeyIndexJob` when
  enabled), and `ttl_field` (`TIMESTAMPTZ` with visible `STL_SORT`) are
  permitted during the Build Phase and gated at Freeze.

CreateIndex and Freeze validate both the declared and effective build types,
including `override_index_type`. Load checks persisted types, node-local
parameter overrides and complete vector field coverage. Reader validation uses
the effective warmup policy on cold load, reload and new replicas. [65]

The guaranteed ANN path must avoid source reader opening, footer reads, sampling,
raw-column warmup, Take, and raw-data search fallback. The current external
loader and Take paths do not establish this guarantee automatically: in
`ChunkedSegmentSealedImpl::LoadColumnGroups` and `PrepareManifestLoadTasks`,
non-disabled cluster/collection/field warmup policies,
`lazy_column_group_enabled=false`, or `CanUseLazyManifestField` exceptions
(such as `GEOMETRY` with geometry cache or `enable_match` without a text index)
currently trigger eager `OpenChunkReadersAsync` against source Parquet files.
For `external.no_raw_data_mode=true`, `ChunkedSegmentSealedImpl::LoadColumnGroups`
skips injecting external storage credentials/broker properties and skips loading
raw external data columns completely during segment load and reopen so
unavailable source columns or retired external credential brokers never block
publication of a complete ANN-serving generation, and
`milvus_storage::api::Reader::create` performs no remote source I/O on cold
load. DataCoord allows both `TextIndexJob` and `JsonKeyIndexJob` during the unfrozen
Build Phase (gated at Freeze so active/required stats jobs finish before source
deletion) and skips all background stats tasks once Frozen unless a frozen
refresh is in `Waiting` (resolving its job target source/spec per segment
without mutating collection schema), so
deleted source objects never trigger retry loops. Prepare indexes and the source
map independently; unindexed raw external reads fail fast with `Unsupported`. [43], [44]

The explicit Freeze gate (`external.no_raw_data_frozen="true"`) establishes the
one-way commitment boundary before any Load or external source deletion. While
unfrozen (`no_raw_data_frozen=false`), users may freely refresh, add fields, and
drop/rebuild indexes while source Parquet files remain intact (and if source
objects are deleted prematurely during the build phase, refresh or index builds
fail cleanly with typed errors without crashing the service). Once frozen, all
schema, index, partition, and manifest-patch DDLs are rejected as read-only and
background inspectors skip the collection outside the frozen refresh readiness
wait, so Milvus never attempts to reread deleted Parquet objects.
`RefreshExternalCollection` on a frozen Parquet collection re-enters the
freeze-readiness gate (`ValidateNoRawDataRefreshReady`) before reporting
`Finished`. `DropCollection` keeps normal cleanup semantics. [58], [59]

Treat missing source objects and unavailable required physical columns as request
or task errors. Never substitute null/default values, turn a failed predicate
into false, skip an affected segment, or return incomplete successful results.
Preserve legitimate nullable/schema-evolution semantics; storage failure is not
evidence of a logical null. Check failed storage results before dereferencing
readers, columns, or buffers. Preserve typed errors through storage, asynchronous
work, C++/cgo, and Go RPC responses; drain started
work and release partially prepared resources before returning. Reuse the
existing exception-to-status and future-draining mechanisms. Their presence is
not proof that every upstream path is safe: faults must not reach fatal asserts,
uncaught worker exceptions, cross-ABI exceptions, or invalid memory access.
Go panic recovery cannot repair a C++ SIGSEGV. After a missing-source read error,
supported ANN requests on the same process must continue to succeed without
restarting or reloading the affected segment. Apply safe error handling to
ordinary mode as well. [46], [47], [55]

## Public Contract

### No-Raw-Data Collection Properties

The two public collection properties are:

```yaml
external.no_raw_data_mode: true
external.no_raw_data_frozen: true   # set once via AlterCollection after indexes finish
```

- `common.ExternalCollectionNoRawDataModeKey` (`"external.no_raw_data_mode"`, checked via `typeutil.IsExternalCollectionNoRawDataMode` in Go and `Schema::is_no_raw_data_mode()` in C++); absent means `false`. Set only at `CreateCollection` and immutable thereafter.
- `common.ExternalCollectionNoRawDataFrozenKey` (`"external.no_raw_data_frozen"`, checked via `typeutil.IsExternalCollectionNoRawDataFrozen`); absent means `false`. Forbidden at `CreateCollection`; transitions one-way `false -> true` via a standalone `AlterCollection` property update (`external.no_raw_data_frozen="true"` alone) and is irreversible thereafter. Re-sending `external.no_raw_data_frozen="true"` alone on an already frozen collection is an idempotent no-op.

SDKs using string properties send `"true"` or `"false"`. Invalid boolean values
are rejected. These are persisted collection policies, not process-wide options
or request hints. The builtin's presence follows `external.no_raw_data_mode` directly.

Creation with `external.no_raw_data_mode=true` requires an explicit, supported
Parquet external source/spec, resolvable source URIs, and no
`EnableDynamicField`, `StructArrayFields`, `SparseFloatVector`, `ArrayOfVector`,
`preserve_field_ids`, or replication topology. Reject true for internal
collections, other formats, or a deferred source of unknown format. `ttl_field`
(on a `TIMESTAMPTZ` field) and `enable_match=true` (with `enable_analyzer=true`)
are accepted during the mutable Build Phase and verified at Freeze (and again
as defense-in-depth at QueryNode/Segcore load) to ensure every live segment has
a finished visible `STL_SORT` scalar index for `ttl_field` and finished
`TextIndex` artifacts for every `enable_match` field. Never silently clear or
bypass TTL. Enforce these checks at authoritative admission as well as Proxy
validation.

#### Build Phase, Explicit Freeze Gate, and Immutable Serving Lifecycle

An enabled collection uses a two-phase lifecycle so source-deletion invariants
are enforced once at Freeze time rather than via per-refresh/per-load async
state machines across DataCoord, DataView, and QueryCoord:

```text
Phase 1 — Build (no_raw_data_mode=true, no_raw_data_frozen=false; mutable, cannot Load):
  CreateCollection(external.no_raw_data_mode="true")
    -> RefreshExternalCollection (normal refresh; unfrozen TextIndexJob and JsonKeyIndexJob allowed; no raw data copied)
    -> CreateIndex (required ANN index on every vector field, visible STL_SORT on ttl_field if set, + optional scalar indexes)
    -> (optional) AddField / AlterCollection (e.g. ttl_field) / DropIndex / re-Refresh while source Parquet still exists

Freeze Gate (single-point atomic transition under exclusive collection broadcast lock):
  AlterCollection(properties={"external.no_raw_data_frozen": "true"})
    -> QueryCoord checks that the collection has no load configuration
    -> DataCoord fences stats and segment-index producers for this collection and drains
       producers already persisting tasks before checking readiness
    -> rejects active refresh, pending schema publication, and unpublished SegmentChangeGroup
    -> validates nonempty flushed segments (totalRows > 0)
    -> validates every vector field has an admitted ANN index definition
    -> validates ttl_field (if configured) has a visible STL_SORT scalar index definition
    -> validates EVERY active index (vector + ttl_field STL_SORT + optional scalar) is Finished
       on every live segment (required ANN and TTL scalar builds carry non-empty artifacts with
       admitted actual index type)
    -> rejects active TextIndexJob and JsonKeyIndexJob tasks and failures for required stats
    -> requires nonempty TextStatsLogs for match fields and current enabled JsonKeyStats
       for JSON fields on eligible V3 segments
    -> reconciles DataView and broadcasts external.no_raw_data_frozen="true"
    -> releases the producer fence after the WAL acknowledgement updates shared metadata;
       validation or broadcast failure releases the fence so build work can resume

Phase 2 — Serving (no_raw_data_mode=true, no_raw_data_frozen=true; schema/index read-only, Loadable):
  -> Owner may now safely delete source Parquet objects externally
  -> LoadCollection / LoadPartitions (index-only load + manifest SourceLocationMap)
  -> Search / HybridSearch / Query / Iterators (PK + __source_location__ + indexed filters)
  -> RefreshExternalCollection (optional frozen Parquet refresh):
       * validated via ValidateNoRawDataRefresh (Parquet-only; falls back to schema
         external_source/external_spec when omitted)
       * directory-diff incremental semantics: surviving files listed by Explore reuse
         published row ranges (FrozenParquetBaseline) and skip Parquet footer reads so
         intact segments keep their IDs and existing indexes; removed files retire their
         segments; segments requiring manifest updates are repacked under fresh IDs
       * Preparing: persist the job phase before tagging superseded segments (R)
         and writing new flushed, invisible candidates (N) with the job ID.
         Unchanged segments (K) keep their IDs and indexes. Cold load, recovery,
         DataView and row statistics continue to select K + R.
       * Waiting: resolve target source/spec per candidate segment from the
         active refresh job without mutating collection schema. Check ANN, TTL
         STL_SORT, every user index, text and JSON stats on K + N.
       * Committing: persist the decision, expose N and retire R together in
         SegmentMeta with a fresh GC grace period, recompute DataView
         synchronously, publish the target external_source/external_spec to
         collection schema, and complete the WAL-fenced handoff before Finished.
       * Aborting: validation failure, terminal build failure or timeout before
         commit drops N and clears R's ownership without touching collection
         schema. The job remains active until cleanup finishes. Failed leaves
         K + R serving with their original artifacts and schema.
  -> All other mutating DDLs/control ops (CreateIndex, DropIndex, AlterIndex,
     AlterCollection*, RenameCollection, AddField, DropField, TruncateCollection,
     CreatePartition, DropPartition, BatchUpdateManifest) are rejected as read-only
     (Snapshot and CDC remain disabled throughout the collection lifetime);
     outside the frozen refresh readiness wait, IndexInspector and StatsInspector never
     read source Parquet objects again.
```

The persisted `FrozenRefreshPhase` determines startup recovery. A partial
prepare and a wait already project the complete baseline because each segment
records its own role. Before DataView recovery, DataCoord finishes segment
writes for an interrupted commit or abort. Commit retries forward through
DataView, schema update, and publication failures. A phase-less job already in
the old direct-apply wait keeps its previous completion semantics across an
upgrade.

Index and stats builders resolve each candidate segment's target source/spec
from `SegmentInfo.pending_frozen_refresh_job_id` while the job is in `Waiting`,
so collection schema stays on the serving generation until `Committing`. An
aborted frozen refresh therefore never mutates `DescribeCollection`'s
`external_source` or `external_spec`, and a committed refresh publishes them
before reporting `Finished`.

DataCoord rebuilds the latest applied refresh per collection from persisted jobs,
using the largest applied job ID. For candidate-staged frozen refreshes, only
`Committing` and `Finished` jobs count as applied (excluding `Preparing`,
`Waiting`, and `Aborting`); for legacy phase-less refreshes, a finished job, a
segments-applied marker, or a persisted index-wait start identifies an applied
refresh (so a failed legacy direct-apply wait still owes its schema update). GC
retains that job while publication is pending and retires superseded applied
records before the newest one. Batch manifest updates check every segment
against the locked collection before broadcasting.

Calling `LoadCollection` or `LoadPartitions` before freezing returns
`ErrParameterInvalid` directing the user to set `external.no_raw_data_frozen=true`
first. At Freeze time, DataCoord uses `GetAllSegmentIndexSummaries` across legacy
and summary modes to verify that every live flushed segment carries a current,
non-deleted, `Finished` artifact-bearing ANN build with an admitted built index
type, and that every user-created scalar index is also `Finished`. QueryNode
performs defense-in-depth C++ `SourceLocationMap` construction, effective load
parameter validation at load, and a positive `VectorIndexReader::ValidCount()`
check on synchronous warmup or first reader access. [75], [76], [77], [80], [85], [86]

After freezing and deleting source objects externally, release/load, node
restart, and replica scaling continue to work purely from retained manifests
and persisted indexes, while schema/index/lifecycle DDLs remain permanently
rejected as read-only. If the owner later refreshes a frozen Parquet collection
with new or updated Parquet files, `RefreshExternalCollection` waits until all
candidate-generation segments satisfy `ValidateNoRawDataRefreshReady` before reporting
`Finished`.

#### Freeze Gate Rules, Post-Freeze Prohibitions, and Limitation Matrix

##### 1. Freeze Gate Checks (`AlterCollection` with `external.no_raw_data_frozen="true"`)

`AlterCollection(properties={"external.no_raw_data_frozen": "true"})` executes
atomically under RootCoord's exclusive collection broadcast lock (serialized
against refresh, index DDLs, load, and schema alters). Before broadcasting
`external.no_raw_data_frozen="true"`, RootCoord / MixCoord / DataCoord verify
every invariant below and return an explicit typed error if any check fails
(leaving the collection unfrozen with no partial state change):

| Check / Condition | Returned Error | Retriable? | Behavior / Required Action |
|---|---|---|---|
| Non-no-raw-data collection, value `"false"` / invalid boolean, deleting key, or combining with any other property/delete key | `ErrParameterInvalid` (`InputError`) | No | Rejected immediately at Proxy and RootCoord; `external.no_raw_data_frozen="true"` must be sent alone. |
| Collection is already frozen and request sets `external.no_raw_data_frozen="true"` alone | Success (no-op) | — | Idempotent no-op (`errIgnoredAlterCollection`); no WAL broadcast or metadata write. |
| Collection is still loaded (`QueryCoord.IsCollectionLoaded`) | `ErrParameterInvalid` (`InputError`) | No | Must `ReleaseCollection` before freezing. |
| Active refresh job, pending external schema publish, or uncommitted `SegmentChangeGroup` (`Staged`/`Ready`) | `ErrServiceNotReady` | Yes | Wait for refresh/commit to complete, then retry Freeze. |
| Zero live non-empty flushed rows (`len(nonempty) == 0 \|\| totalRows == 0`) | `ErrParameterInvalid` (`InputError`) | No | Run `RefreshExternalCollection` on non-empty Parquet data first. |
| Any flushed segment has non-positive row count (`NumOfRows <= 0`) | `ErrDataIntegrity` | No | Fails closed; malformed segment metadata cannot freeze. |
| Any vector field lacks an admitted ANN index definition, or uses a `NO_TRAIN` / interim / disallowed index type | `ErrParameterInvalid` / `ErrIndexNotSupported` | No | Create a trained persisted vector index (e.g. `AUTOINDEX`, `HNSW`, `IVF_*`, `DISKANN`, `SCANN`, `CARDINAL_TIERED`, etc.) on every vector field first. |
| `ttl_field` is configured without a visible, unambiguous `STL_SORT` scalar index (or references a non-`TIMESTAMPTZ` field) | `ErrParameterInvalid` (`InputError`) | No | Create a visible (`visible=true`) `STL_SORT` scalar index on `ttl_field` before freezing. |
| Any active index (required ANN, required `ttl_field` `STL_SORT`, or optional user-created scalar index) is missing, `Unissued`, `InProgress`, or not the current slot/summary | `ErrServiceNotReady` | Yes | Wait for index builds to finish on every live segment, then retry Freeze. |
| Any active index build is in `Failed` state | `ErrIndexBuildFailed` | No | Inspect failure reason and rebuild/drop the broken index before freezing. |
| Required ANN or `ttl_field` `STL_SORT` finished without artifact files (`!HasArtifact`), or with a disallowed actual built type | `ErrDataIntegrity` / `ErrIndexNotSupported` | No | Fails closed; artifact-less or disallowed builds cannot freeze. |
| Any `TextIndexJob` is active (`Init`/`InProgress`/`Retry`), or any `enable_match` field lacks persisted `TextStatsLogs` with non-empty `Files` | `ErrServiceNotReady` | Yes | Wait for background `TextIndexJob` to finish and commit `TextStatsLogs`, then retry Freeze. |
| `TextIndexJob` is in `Failed` state while the collection has `enable_match` fields | `ErrIndexBuildFailed` | No | Fails closed; resolve the failing text index build before freezing. |
| Any `JsonKeyIndexJob` is active (`Init`/`InProgress`/`Retry`), or JSON shredding is enabled (including the legacy nonzero trigger count) and a JSON field on an eligible V3 segment lacks up-to-date `JsonKeyStats` | `ErrServiceNotReady` | Yes | Wait for background `JsonKeyIndexJob` to finish and commit `JsonKeyStats`, then retry Freeze. |
| `JsonKeyIndexJob` is in `Failed` state for an eligible V3 segment with required JSON stats | `ErrIndexBuildFailed` | No | Fails closed; resolve the failing JSON key stats build before freezing. |
| `DataViewManager.RecomputeNow` fails or returns uninitialized version | Wrapped error / `ErrServiceNotReady` | Yes | Freeze succeeds only after DataView synchronously reconciles the frozen generation (manifests, indexes, `TextStatsLogs`, `JsonKeyStats`) before WAL broadcast. |

##### 2. Operations Forbidden After Freeze (`external.no_raw_data_frozen=true`)

Once `external.no_raw_data_frozen=true` is committed, the transition is
**one-way and irreversible**. Every mutating operation below is rejected without
modifying metadata, emitting WAL mutations, scheduling worker tasks, or reading
external Parquet files:

| Category | Operation / API | Enforcement Layer | What Happens When Called After Freeze |
|---|---|---|---|
| **Unfreeze / Mode Change** | `AlterCollection` deleting `external.no_raw_data_frozen`, setting it to `"false"`, or modifying/deleting `external.no_raw_data_mode` | Proxy + RootCoord (`ParseNoRawDataFreezeAlter`) | Rejected with `ErrParameterInvalid` (`InputError`). Transition is strictly irreversible. |
| **Collection Property Mutation** | `AlterCollection` setting or deleting any collection property (e.g., `ttl_field`, `collection.ttl.seconds`, `enable_dynamic_field`, etc.; user-facing `external_source`/`external_spec` alters are also rejected at Proxy and only synced internally on RootCoord by frozen Parquet `RefreshExternalCollection`) | Proxy + RootCoord (`ParseNoRawDataFreezeAlter` / `ValidateNoRawDataPropsNotFrozen`) | Rejected with `ErrParameterInvalid` (`InputError`): `"frozen no-raw-data collection is read-only and does not support alter collection properties"` (or `"alter dynamic field"`). Setting `external.no_raw_data_frozen="true"` alone remains an idempotent no-op. |
| **Schema & Field Mutation** | `AlterCollectionSchema`, `AddCollectionField`, `DropCollectionField`, `AlterCollectionField` (including toggling `enable_match` / analyzer parameters) | Proxy + RootCoord (`ValidateNoRawDataNotFrozen` / `ValidateNoRawDataFieldMutation`) | Rejected with `ErrParameterInvalid` (`InputError`): `"frozen no-raw-data collection is read-only and does not support ..."`. Schema is permanently immutable. |
| **Collection / Partition Lifecycle Mutation** | `RenameCollection`, `TruncateCollection`, `CreatePartition`, `DropPartition` | RootCoord (`ValidateNoRawDataNotFrozen`) | Rejected with `ErrParameterInvalid` (`InputError`): `"frozen no-raw-data collection is read-only and does not support <op>"`. |
| **External Manifest Patch** | `BatchUpdateManifest` | Proxy + DataCoord (`ValidateNoRawDataNotFrozen`) | Rejected with `ErrParameterInvalid` (`InputError`): `"frozen no-raw-data collection is read-only and does not support batch update manifest"`. No manifest update is started. |
| **Index Mutation** | `CreateIndex`, `AlterIndex`, `DropIndex` | Proxy + DataCoord (`ValidateNoRawDataNotFrozen`) | Rejected with `ErrParameterInvalid` (`InputError`): `"frozen no-raw-data collection is read-only and does not support <create\|alter\|drop> index"`. Existing persisted indexes remain intact. |
| **Background Inspectors & Workers** | `IndexInspector`, `StatsInspector`, `StatsTask` | DataCoord (`IsFrozenCollectionBuildAllowed`) | **No-op / retire when idle; active during the frozen refresh readiness wait**: until the job enters its `Waiting` phase (or legacy pre-upgrade wait with visible target schema), `IndexInspector.CanCreateIndexForSegment` returns `false`, `StatsInspector` returns empty fields and skips `SubmitStatsTask`, and `StatsTask.shouldDropExternalStatsTask` retires pending/reloaded stats tasks without dispatching to workers. During `Waiting`, index and stats workers resolve the active refresh job's target `external_source`/`external_spec` per segment without mutating collection schema, and failed stats tasks are retained until the refresh settles so readiness validation fails fast. |

**Operations explicitly allowed after Freeze:**

- **Serving lifecycle (after source deletion)**: `LoadCollection`, `LoadPartitions`, `ReleaseCollection`, `ReleasePartitions`, replica scaling, QueryNode cold reload, and cluster/Pod restarts (reconstructing `SourceLocationMap` and loading persisted ANN/scalar/text indexes without accessing source Parquet).
- **Read / Metadata APIs (after source deletion)**: `Search`, `HybridSearch`, `Query`, `Get`, `SearchIterator`, `QueryIterator` (within the output/filter contract in §4 below), plus read-only metadata calls (`DescribeCollection`, `DescribeIndex`, `GetLoadState`, `GetLoadingProgress`, `HasCollection`, `ListIndexes`, etc.).
- **Frozen Parquet Refresh**: `RefreshExternalCollection` (validated via `ValidateNoRawDataRefresh` for Parquet-only sources, falling back to schema `external_source`/`external_spec` when omitted). Uses directory-diff semantics: surviving Parquet objects listed by Explore reuse published ranges (`FrozenParquetBaseline`) without rereading footers so intact segments keep their IDs and existing indexes; removed files retire their segments (delete-then-append without keeping old file paths listed is not an append-only mode); new/repacked segments receive fresh IDs and the job stays `InProgress` until every candidate-generation segment passes readiness and the generation commits. A terminal build failure aborts the staged segments.
- **Cleanup**: `DropCollection` retains normal cleanup semantics for Milvus metadata, manifests, and index artifacts.

##### 3. Operations Forbidden Throughout the Lifetime (Before and After Freeze)

These limitations apply whenever `external.no_raw_data_mode=true`, regardless of
freeze state:

| Limitation Area | Disallowed Feature / Operation | Behavior / Error |
|---|---|---|
| **Load Before Freeze** | `LoadCollection` / `LoadPartitions` while `external.no_raw_data_frozen != true` | Rejected at Proxy and QueryCoord with `ErrParameterInvalid` (`InputError`), instructing the caller to freeze first. |
| **Create-Time Policy & Schema** | Non-Parquet formats (e.g., Lance/Iceberg/Delta/Vortex/Paimon), internal collections, unresolved `external_source`/`external_spec`, setting `external.no_raw_data_frozen` at creation, `preserve_field_ids`, `EnableDynamicField=true`, `StructArrayFields`, `SparseFloatVector`, `ArrayOfVector`, user-supplied/mutated/indexed `__source_location__` | Rejected at Proxy and RootCoord admission with `ErrParameterInvalid` (`InputError`). |
| **Vector Index Types** | `FLAT`, `BIN_FLAT`, GPU brute-force indexes, other `NO_TRAIN` indexes, interim/concurrent types (`SCANN_DVR`, `*_CC`), unexpanded `AUTOINDEX` / empty type, or types unregistered in Knowhere | Rejected by capability and artifact checks at `CreateIndex`, Freeze gate, QueryNode load, and C++ Segcore load (`ErrParameterInvalid` / `ErrIndexNotSupported` / `DataFormatBroken`). Trained persisted indexes (including `CARDINAL_TIERED`, `AISAQ`, `SCANN`, `IVF_RABITQ`, `HNSW_*`, `IVF_*`, `DISKANN`, etc.) are admitted without a hardcoded concrete allowlist. Small-segment skipping is disabled so every live segment builds a real index. |
| **JSON Flat Index** | Deprecated `JSONFlatIndex` (logical-only, no physical artifacts) | Rejected at `CreateIndex`; use `JsonKeyStats` (JSON shredding, allowed during Build Phase and gated/stopped at Freeze) and/or typed JSON path scalar indexes instead. |
| **DML Writes** | `Insert`, `Upsert`, `Delete`, `BulkInsert` | Inherited external-table restriction; rejected as unsupported on external collections. |
| **Snapshot & Restore** | `CreateSnapshot` and `RestoreSnapshot` | `CreateSnapshot` is rejected at Proxy (`ErrParameterInvalid`); `RestoreSnapshot` is rejected at DataCoord authoritative restore admission before creating target collections (`ErrParameterInvalid`). |
| **CDC / Cross-Cluster Replication** | Creating a no-raw-data collection on a cluster with replicate topology, or enabling replicate topology while any no-raw-data collection exists | Rejected bidirectionally at RootCoord (`CreateCollection`) and StreamingCoord (`UpdateReplicateConfiguration` / WAL admission). |

##### 4. Serving & Query-Time Limitations (After Source Parquet Deletion)

Output and request-shape rules apply across the collection's entire lifetime
(independent of whether source files still exist):

| Query / Serving Scenario | Behavior & Error Semantics |
|---|---|
| **Allowed `output_fields`** | Only omitted `output_fields`, the virtual PK (`__virtual_pk__`), and/or `__source_location__` (REST default `["*"]` is normalized to PK-only). |
| **Disallowed `output_fields` & Query Shapes** | Requesting any external scalar/vector column, explicit `"*"`, mixed projections, `count(*)` / query aggregations, `search_aggregation`, `group_by`, `highlighter`, `function_chains` output columns, or referencing `__source_location__` in filters, `order_by`, `function_score`, or `function_chains` → rejected at Proxy preflight with `ErrParameterInvalid` (`InputError`), zero source I/O. |
| **Indexed Filters, Text Match & Entity TTL** | Predicates satisfied by persisted scalar indexes (`STL_SORT`, `INVERTED`, `BITMAP`, `TRIE`, `NGRAM`, `RTREE`, typed JSON path index), `TEXT_MATCH` / `PHRASE_MATCH` / `TEXT_MATCH_FUZZY` / `NOT TEXT_MATCH` on `enable_match` fields, and Entity TTL (`ttl_field IS NULL OR ttl_field > now` via `STL_SORT`) execute purely from persisted index artifacts with zero source Parquet I/O. |
| **Unindexed Filters / Raw-Data Fallbacks / External `order_by`** | Any filter or `order_by` requiring raw external column data—including unindexed scalar filters, predicates requiring raw candidate refinement, or `IS NULL` / equality on an `enable_match`-only field without a scalar index—fails closed in Segcore with `ErrorCode::Unsupported` (no source Parquet I/O, no crash, and no poisoning of healthy ANN/indexed serving on the same segment). |
| **Corrupted or Missing Required Artifacts** | Load/Reopen rejects missing required ANN, TTL or text descriptors and malformed source maps. Corrupt readers and zero ANN valid counts fail synchronous warmup or the first deferred reader access. These paths read retained artifacts only. |

### Field Definition

When enabled, Milvus injects this field:

```text
name:           __source_location__
data_type:      VarChar
max_length:     8192
is_primary:     false
auto_id:        false
nullable:       false
external_field: absent
field_id:       allocated by the existing schema field-ID allocator
```

The field is visible in DescribeCollection and persists with the schema. It uses
the normal allocated field-ID namespace, rather than borrowing an ID from the
legacy system fields whose implementations assume Int64 values. Its VarChar
`max_length` is explicitly populated as `8192` bytes (covering worst-case
percent-encoded object keys plus scheme/endpoint/bucket and `#row=<int64>`
without inflating per-field sizing estimates to `65535`). The full formatted
value must fit; truncation is forbidden.

Users cannot add, alter, drop, index, or supply values for this builtin field.
When the feature is enabled, a user-supplied field with the same name is rejected
before injection. Collections with the feature disabled retain normal handling
of any existing user field with that name.

Builtin classification therefore checks collection capability and the persisted
field definition together. A name-only global check would incorrectly reinterpret
an ordinary field in a collection where the feature is disabled.

### Query Behavior

For an enabled collection, request the locator using ordinary output-field APIs:

```python
results = client.search(
    collection_name="parquet_documents",
    data=query_vectors,
    limit=10,
    output_fields=["__source_location__"],
)
```

For example, a hit contains:

```json
{
  "id": 123456789,
  "distance": 0.123,
  "entity": {
    "__source_location__": "s3://endpoint:9000/bucket/data/a.parquet#row=1234"
  }
}
```

PK and score retain their normal search-result representation. The PK field may
also be explicitly requested. The locator is returned only when requested;
omitted output fields must not expose ordinary fields through API defaults (for
REST v1/v2 `query` and `get` endpoints whose omitted `outputFields` would
otherwise default to all fields, no-raw-data mode defaults to PK-only via
`HasRESTDefaultOutputFields`, while SDK methods that explicitly pass `*` are
rejected).
Reject ordinary scalar/vector/dynamic projections, mixed allowed/forbidden
projections, `output_fields=["*"]`, aggregation, and group-by, even when all data
is cached or still exists. Apply this contract across SDK/REST, iterator,
continuation, and requery paths. Query does not acquire a score field.

With the switch false, ordinary projections and wildcards retain existing
behavior. No builtin exists; looking up its name follows normal field lookup,
including any ordinary user field with that name. There is no enabled variant
that combines locator output with ordinary user-visible field output.

The locator uses ordinary VarChar `FieldData` on the wire; PK IDs remain Int64.
Reuse existing public protobuf structures and verify SDK/REST encoding. Reject
unsupported uses of the builtin during request validation. Empty results preserve
the usual empty-output representation and field metadata. Allowed projection
alone does not establish serving readiness or guarantee a successful filtered
Search, Query, HybridSearch, or reranking operation after source deletion.

### Location Encoding and Stability

The proposed encoding is:

```text
<source-object-uri>#row=<zero-based-decimal-row-ordinal>
```

The source URI must identify the original object, with literal delimiter
characters in object keys correctly URI-escaped. Existing percent escapes must
not be double-encoded. Do not apply filesystem path normalization: repeated
slashes, dot segments, and encoded characters can distinguish object keys.
The URI has no authentication material or temporary signed query parameters.

The current Parquet explore producer concatenates raw listed object-key bytes
into its temporary manifest. In enabled mode, deserialize that manifest before
generic relative-path resolution can rewrite an unescaped URI. Escape its raw
key exactly once in both DataCoord and DataNode, then sort/filter the same
canonical paths. A literal `%20` in a listed key becomes `%2520`; it is not an
existing URI escape at this boundary. Persisted segment manifests and emitted
locators already contain canonical URIs and must not be escaped again.

Manifest path spelling for direct-object sources uses endpoint-qualified
physical URIs of the form `scheme://<endpoint>/<bucket>/<percent-encoded-key>`
(for example, `s3://endpoint:9000/bucket/table/a.parquet`), matching the
Explore manifest output and `docs/agent_guides/storage/path_contract.md`.
Source configurations with the same bucket/key on different endpoints remain
distinguishable in the locator contract, and bucket-only URIs without an
endpoint authority are rejected with `DataFormatBroken` by
`SourceLocationMap::Build`. Object-key bytes are percent-encoded once during
explore normalization and preserved verbatim through segment manifests and
emitted `#row=<row>` locators. [22]

The row ordinal is relative to the entire physical Parquet file. It is neither
a segment offset, a row-group-relative position, a filtered result rank, nor a
byte offset. An arbitrary Parquet row has no single byte address for all columns.

The location remains the same across segment repartitioning when the source
object identity, contents, and row order are unchanged. Overwriting an object at
the same URI can invalidate that interpretation; the first version does not
embed an object version or promise identity across source rewrites. The value is
a locator, not a uniqueness constraint or a substitute for a business key.

For sources accessed through a Volume, exposing the underlying endpoint-qualified
physical object URI (e.g., `s3://<endpoint>/<bucket>/prefix/a.parquet#row=N`)
is permitted by policy. Reuse the physical object URI already resolved into
`external_source` and the segment manifest by the existing authorized source
resolution; reject feature enablement only if a deployment cannot provide a
resolvable physical object URI. No per-hit signing or control-plane lookup is
permitted.

## Implementation

### Schema Admission and Lifecycle

Proxy validates the property and user schema, then injects the builtin field.
RootCoord assigns its field ID and persists it with the property. Reuse the
existing `CollectionSchema.Properties` transport. RootCoord puts creation
properties in the schema carried by the create message, the collection model's
`schemaPB` includes persisted properties, and `MarshalCollectionSchema` serializes
them for both native collection creation and schema updates. C++ `Schema` already
reads collection properties for mmap, TTL, and warmup settings. Parse the new
property there and validate the builtin's name, type, flags, and allocated ID.
Go consumers use the same property-plus-field contract through a shared helper.
This uses existing protobuf fields and the existing schema serialization path.
[23], [24], [25], [26]

Canonicalize the creation property into the authoritative schema before either
Proxy or RootCoord runs external schema normalization. Both must see the same
effective property when deciding whether to exempt the builtin. RootCoord
currently validates the schema before its final assignment of creation properties
to `CollectionSchema.Properties`, so that final assignment alone is too late for
this decision. Keep normalization idempotent across both components. [23], [32]

Validate property/field consistency before persistence and when reconstructing
the native schema after load or restart. A disabled collection's ordinary
same-named field retains normal semantics. Preserve the field ID and capability
through permitted schema updates.

The current external schema normalizer requires external mappings and changes
ordinary external fields to nullable. The builtin must be excluded from both
behaviors. See [external schema normalization][5]. This exemption must not allow
users to bypass validation of ordinary mapped fields.

Update all consumers that enumerate physical data fields: external refresh and
manifest construction, schema-to-storage column resolution, load-field selection,
index scheduling, refresh completeness checks, and raw-field readiness checks.
The builtin has no source column, binlog, scalar index, or function output file.
Reuse `StorageColumnResolver` in Go and `IsExternalDataField` /
`IsExternalManifestStoredField` in C++ for physical-column selection, with the
following distinction in the current Parquet path:

- Go `SourceDataColumnName` already excludes a field without an external mapping.
  The C++ external-data and manifest-stored predicates also exclude a field with
  neither an external mapping nor a function-output role. [27]
- Go `ManifestStoredColumnName` instead falls back to the decimal field ID for a
  field without an external mapping. `ManifestStoredFields` and manifest readers
  that derive `neededColumns` from it therefore do not automatically exclude the
  new builtin. Add explicit exclusion using the shared property-plus-builtin
  classification, and audit the downstream field/column mappings. [73], [74]

Keep ordinary same-named fields, virtual PK, and generated function fields on
their existing rules. Add explicit builtin handling where a consumer requires
it, including output readiness and schema validation; do not introduce a second
field-classification system.

Persisted field IDs survive restart and reload. A disabled collection must retain
its existing behavior and field definitions. Schema validation must reject a
property/field mismatch rather than returning a partly enabled collection.

### Segment Source Map

Build an immutable source map while preparing a segment generation for publication.
Read the full cached column groups through `SegmentLoadInfo`. Identify original
Parquet groups using their ownership of source columns mapped in the complete
logical `Schema`. `SealedFieldLayout::get_field_ids()` can be filtered by
`LoadScope` and must not determine this ownership. An index-only or partial-field
load still needs the complete source-column mapping. [33]
Keep the existing distinction between required query fields and preload hints;
omitting a field from `load_fields` does not remove its logical ownership. [87]

Exclude groups owned by generated function outputs. Verify all selected original
groups have the identical ordered file-range sequence described above, then
build one map from that validated sequence. An absent or ambiguous original
group is an error. Group position alone and Parquet format alone cannot identify
provenance.

Each validated fragment contributes one entry. This structure caches only the
fragment boundaries and resolved source URI; it has no entry for each segment
offset and no generated locator cache. For F fragments and N physical rows, its
entry count is F, independent of N. Retain these small prefix ranges to avoid
rescanning the manifest for every hit, then compute only requested locations.

```cpp
struct SourceRange {
    int64_t segment_begin;  // Inclusive segment row offset.
    int64_t segment_end;    // Exclusive segment row offset.
    int64_t file_begin;     // Inclusive source-file row ordinal.
    std::string source_uri;
};
```

Let `length[i] = end_index[i] - start_index[i]`. Then:

```text
segment_begin[i] = sum(length[j] for j < i)
segment_end[i]   = segment_begin[i] + length[i]
file_begin[i]    = start_index[i]
```

Validate ranges, checked integer additions, URI availability, formatted-length
bounds, and agreement with the segment's physical row count. The ordered
comparison must preserve duplicates, file paths, and both range endpoints.
A permutation with the same files and total rows is invalid. Apply these checks
to enabled collections at segment preparation, keeping generic manifest helper
behavior compatible with existing callers.

Negative, reversed, or zero-width persisted ranges are errors. For nonempty files, the normal
producer derives ranges from physical file row counts. Metadata-only map
construction relies on that producer and immutable source contents during build.
It does not reopen every file to verify its footer. Independent physical-row
reads in E2E validate this boundary before source removal. Retained manifest
metadata must suffice to reconstruct the map after source removal.

The source map must also be available for index-only loads and when the requested
outputs contain only the builtin column.

Attach the map to the segment's immutable runtime state and publish it atomically
with the associated manifest/load state. Share the map when preparing another
state over the same immutable manifest and source-resolution context. Rebuild
and revalidate it when either changes. Missing-column append after Add Field is
permitted while source files remain available; runtime publication follows the
segment's published manifest. This avoids cross-manifest layout equivalence and
cache invalidation logic in the first implementation. Account for its memory in
segment resource accounting and release it with the last owning read snapshot.

### Offset Conversion

Given a valid matched segment offset `o`, locate the first range whose
`segment_end > o`, and verify `segment_begin <= o`. Then:

```text
file_row = range.file_begin + o - range.segment_begin
value    = FormatLocation(range.source_uri, file_row)
```

For example:

```text
Segment rows [1000, 1500) map to B.parquet rows [2000, 2500).
A match at segment offset 1123 produces B.parquet#row=2123.
```

Use a shared batch resolver for all output-materialization paths. Resolve each
selected offset and format its locator on demand when the field is requested.
Do not precompute locations for unselected rows or memoize offset-to-string
results across requests. Output strings live only in the request/result buffers.
The resolver preserves the caller's offset order and duplicates. It validates
input bounds and observes query cancellation for large batches. Invalid-hit sentinels must be removed by
the existing result-selection logic before conversion.

The resolver receives the query's already pinned segment state. It uses the real
segment offset directly, without decoding the truncated segment ID from a PK or
performing a DataCoord lookup.

### Query Integration

Because the field is schema-visible, ordinary output name-to-ID resolution can
be reused after the field is admitted as a retrievable builtin. Audit code that
equates retrievability with physical raw-field availability. The relevant Proxy
entry points include [output-field translation][6].

Segcore recognizes the builtin field ID in the shared field-read layer that
accepts a pinned read state, before missing-field/default-value checks or physical
column dispatch. It creates VarChar `FieldData` from the source map and selected
offsets. Search direct output and Query/requery output use the same resolver.

Reuse the current Take dispatch and share one metadata-only resolver.

- Search `FillTargetEntry` first calls `TryTakeForSearch`, then fills fields
  absent from `output_fields_data_`. The existing manifest-stored predicate
  excludes the builtin from Take columns. Resolve it in the subsequent output
  loop before missing-field/default-value or physical-column dispatch. [28]
- Retrieve `TryTakeForRetrieve` assembles the complete output on success. Its
  non-manifest field branch currently materializes virtual PK and continues.
  Add builtin materialization there so the caller's early return retains the
  column. Respect `ignore_non_pk`, requested field order, and offset order. [29]
- Ordinary Retrieve/bulk-subscript dispatch calls the same resolver before
  physical or missing-field handling. A builtin-only request reaches metadata
  materialization when Take has no physical columns to read.
- Ordered and late Arrow materialization through `FillRetrieveFieldsOrdered`
  calls `BulkSubscriptWithSnapshot`. Its missing-field gate must recognize the
  builtin and resolve it using the captured per-segment snapshot. [34], [35]
- `FillOrderByResult` fetches deferred output fields through bulk-subscript and
  must also reach the resolver before missing-field handling. Ordering by an
  ordinary field while projecting only PK/locator is an internal dependency:
  it may fail if that column is unavailable and is outside the pure-ANN guarantee.
  Ordering by the builtin itself is prohibited. [36]

Every entry point passes the already pinned state and original selected offsets.
Keep the existing Take deduplication and result reconstruction for
physical columns. The builtin resolver preserves duplicates and requested order
without a second Take request or an additional post-reduction fetch stage.

Carry the field through existing row-aligned reduction, reranking, pagination,
and serialization. A location must always follow the same row as its PK and
score. HybridSearch and iterator paths need coverage even if they reuse requery.

Apply the [no-raw-data output contract](#first-version-contract-after-source-deletion)
before physical-field materialization, including derived/default output and
separate response fields. Preserve internal execution dependencies and propagate
their read errors. The guaranteed pure-ANN route must reach PK/locator
materialization without opening optional source-column resources.

Materialize only the output candidates selected by the existing execution path.
Direct search may fill shard-local candidates before global reduction; this
design does not claim that exactly the final global top-K values are generated.

### Output Size and Allocation Budget

Include locator bytes in the existing output-size checks before materialization.
`get_field_avg_size()` currently returns zero for a variable-length field without
a physical column or stored size statistics. Ordinary Retrieve and ordered Arrow
materialization use these estimates before fetching fields, so schema admission
alone would let a builtin-only request bypass their allocation preflight.
[37], [38], [35]

During source-map preparation, derive locator-length statistics or a conservative
per-row bound from the encoded URI lengths and physical row ranges. Expose this
metadata to the existing field-size estimation path, including
`get_fields_avg_size()`, without requiring raw-field loading. Use the same pinned
generation for sizing and materialization.

Before allocating a batch's locator strings, calculate their exact total encoded
length from the selected offsets with checked arithmetic. Account for duplicates
and row-number digit changes. Enforce a local materialization allocation bound
before constructing strings, using the existing output-size ceiling as the
maximum for one materialization batch. This protects that allocation, not the
aggregate memory of all concurrent workers or the whole query.

Keep this local bound separate from final response accounting. Direct Search
field materialization does not receive a shared remaining byte budget, and worker
results can contain candidates later discarded by reduction. Do not sum all such
candidate bytes against the final response limit. Include locator bytes in the
existing actual-size checks after reduction and serialization. [60], [61]

Where the existing path explicitly passes a remaining budget, such as ordered
Retrieve/late Arrow output, preserve that scope and include locator estimates
and exact bytes alongside the other fields. Retain its aggregate check for the
selected winning rows. Apply local overflow/allocation checks to direct, Take,
and fallback materialization as well. No new cross-worker shared budget, RPC,
or query-wide allocation-accounting system is required. [35]

## Failure and Compatibility Behavior

Collections with the switch false follow existing behavior and have no injected
builtin. With true, locator output and no-raw-data restrictions are inseparable.
Missing provenance, malformed ranges, incompatible column-group layouts, or an
oversized locator are explicit errors. Do not return empty strings, nulls,
truncated locations, or a best-effort association with another file.

A failed refresh must not publish partial candidate metadata. A failed
load/reopen must not publish a runtime with an old or incomplete source map;
existing in-flight reads keep their pinned state. Optional source-column
failures or failed post-deletion refresh/index-build attempts must not crash
the service or invalidate already-loaded independent ANN resources.

Restart and reload reconstruct the map from retained manifests. There is no
per-row locator migration or rewriting of external files. Enabling the feature
on existing ordinary collections and returning an enabled collection to ordinary
mode are outside version one.

Upgrade and rollout follow Milvus's standard new-feature rule: upgrade all
cluster components to a supporting version before creating collections with
`external.no_raw_data_mode=true`, and do not downgrade below support while
enabled collections remain servable. Version one adds no new cluster-wide
capability-negotiation protocol or scheduler node-version filtering gate.

Snapshot Restore of an enabled collection is unsupported in version one.
Reject it at authoritative restore admission before creating a target or
starting restore work; never strip the switch to restore as an ordinary
collection. Current restoration copies schema and properties into a
preserve-field-ID creation path, so ordinary creation validation alone must
not accidentally bypass restore rejection. [66], [67] No new snapshot recovery
protocol is introduced. Existing behavior for collections with the switch false
remains unchanged; self-contained export already rejects external collections.
[68]

Returning source URIs follows collection read authorization and reveals object
paths to those readers (including underlying S3 bucket/key paths for
Volume-backed sources, as permitted above). The locator grants no object-store
credentials or direct access rights.

Error classification follows Milvus's `merr` conventions: request/configuration
violations (disallowed output fields, post-creation switch mutations,
unsupported index types, missing required `ttl_field` `STL_SORT` index at Freeze,
CDC/Restore exclusions, or unsupported builtin usage) return `InputError`
(`ErrParameterInvalid` / `ErrOperationNotSupported`). `ErrParameterInvalid` is already classified as
InputError; `ErrOperationNotSupported` defaults to SystemError. At a feature
request-rejection boundary that uses the latter, explicitly apply
`merr.WrapErrAsInputError` to the error. Preserve its code and cause; do not
change the shared sentinel's global classification. [81], [82]

Unready index/refresh state (`ErrServiceNotReady`), missing-source object reads,
index-reader failures, and permanent configuration or manifest/provenance
integrity failures (`ErrParameterInvalid`, `ErrIndexNotSupported`,
`ErrDataIntegrity`) preserve their underlying typed error codes, causes, and
classification rather than being masked as empty results, generic input errors,
or retriable not-ready loops. In particular, do not apply the request-level
InputError marker indiscriminately to internal load/read failures.

### Compatibility Requirements for Existing Collections

An absent switch and explicit false select existing behavior. This applies to
collections persisted before the feature and newly created ordinary collections,
including internal collections, Parquet external collections, and other already
supported external formats. It neither expands existing support nor imposes the
enabled-mode restrictions on them. No migration, automatic mode conversion,
external-file rewrite, or manifest-format change is required.

The following are compatibility requirements, not claims of verified isolation:

- Preserve existing schema, field IDs, PK values/types, output encoding, and
  ordinary field-name resolution. Do not inject the builtin or reserve its name
  globally. A disabled collection's user field named `__source_location__` keeps
  its normal mapping, nullability, indexing, and query behavior where supported.
- Preserve ordinary projections, wildcards, filters, Query/Get, HybridSearch,
  iterators/requery, grouping/aggregation, ordering, and function behavior wherever
  already supported. No no-raw allowlist or source-independent availability
  promise applies to these collections.
- Preserve existing index selection, small-segment/nullable/vector-array threshold
  decisions, and NoTrain handling. Forced builds and the ANN support list are
  collection-scoped. Do not change global thresholds, defaults, or scheduling
  policy for ordinary collections.
- Preserve ordinary Load/Release, partial-field/partition loading, automatic
  loading, warmup, raw-vector fallback, refresh, schema evolution, index removal,
  and GC rules. Snapshot/restore, TTL, replication, and other-format limitations
  retain their existing contracts, including operations already rejected before
  this feature.
- Keep physical-field exemptions, strict provenance-range validation, and locator
  size accounting scoped to the property-plus-builtin contract. Shared manifest
  parsers, StorageColumnResolver, native field classification, Take, and reduction
  must not acquire a global name-only special case or stricter ordinary-mode
  acceptance rules as an incidental change.
- Do not build source maps, format locators, or add source/manifest reads solely
  for this feature on the disabled path. Measure shared-path overhead instead of
  assuming that a conditional branch makes the change cost-free.

The intentional shared-path exception is crash-safety repair for missing source
objects or required physical columns. Apply those repairs to ordinary mode too,
but preserve correct success results and existing typed-error/retry semantics
where an error was already handled safely. A formerly unsafe failure may become
an explicit request/task error; it must not become silent null/default data or
partial success. Record any necessary wire-error or retry-contract change
explicitly and validate it end-to-end rather than calling it behavior-neutral.
This exception does not promise source-independent ordinary-mode serving.

Enabled-mode changes are intentional: restricted output, actual indexing of all
searchable segment/ANN-field pairs and active scalar indexes, explicit Freeze
admission checks (with Load gated on `external.no_raw_data_frozen=true`),
cold-load raw-warmup suppression, and TTL/topology/snapshot exclusions follow the
[lifecycle](#no-raw-data-collection-properties) and
[source-deletion](#first-version-contract-after-source-deletion) contracts above.
They must not leak to another collection sharing a Proxy, coordinator, QueryNode,
scheduler, or storage helper.

### CDC and Switchover

The single switch and builtin schema use the existing CreateCollection WAL
transport for durable local application and recovery. The source map remains
derived physical state reconstructed from local manifests; it requires no
per-row payload.

Because locator and no-raw-data serving are bundled, version one has no separate
locator-only CDC path. Enforce the two-way topology exclusion in the
[lifecycle rules](#no-raw-data-collection-properties): enabled creation on a
replicating cluster and topology creation/extension over an enabled collection
are rejected, regardless of load state. Incoming/recovered enabled collections
combined with a topology must fail authoritatively with `ErrDataIntegrity`
(while live request rejections return `ErrParameterInvalid`), never silently
clear the switch or use source-dependent serving.

Ordinary external collections keep existing replication behavior. Their
RefreshExternalCollection message is marked `WithUnreplicable()` and skipped by
CDC. [39], [40] This feature neither changes that behavior nor adds cross-cluster
artifact-readiness coordination. Enabled-mode CDC/switchover support is deferred.

## Performance

For `F` fragments in the canonical source sequence, `G` original-data groups,
and `R` output rows handled by a segment.

- Ordered validation visits `O(G * F)` entries, plus path-comparison work.
- One source map costs `O(F)` construction time plus URI resolution/formatting,
  and `O(F + total URI bytes)` memory.
- Selected-row size accounting and binary-search resolution cost `O(R log F)`
  plus output string construction. A separate sizing pass retains this bound.
- Response size grows with the sum of returned locator lengths.

These bounds describe locator mapping, not the full no-raw-data load cost.
Before publication, ANN-domain validation can materialize indexes that would
otherwise remain lazy. Measure its cold-load latency, index-object I/O, peak
working memory, and cancellation cleanup separately, including multiple ANN
fields and disabled index warmup. Bound the working set through existing load
resource controls; retained-index reads do not violate the no-source-read
contract.

Fifty files correspond to fifty entries only when each contributes one fragment;
otherwise the actual fragment count determines the lookup cost. With fifty
entries, a lookup requires roughly six comparisons.

The resolver adds no object-store reads once the source map is prepared. Loading
the manifest still has its normal metadata cost. Physical fields requested in
the same query can independently trigger object-store I/O. URI copying,
serialization, and network transfer are expected to dominate locator resolution
for large result sets; these are estimates to validate, not measured results.

Avoid per-row persisted strings and an additional RPC per query. Start with a
small immutable range vector; introduce URI deduplication or batch lookup
optimizations only if measurements justify them.

## Validation Plan

### Correctness

- Single-switch absent/false/true values, invalid booleans, unsupported source
  formats, and creation with a deferred/unknown source. True injects the builtin
  and enforces output restrictions immediately. Reject post-creation sets and
  deletion, including same-value assignments and false on an absent key. Cover
  both Proxy and authoritative admission. False keeps ordinary behavior without
  injecting a builtin; local WAL replay preserves the stored creation value.
- Enabled-schema injection, stable field ID after reload, field-name collision,
  and an ordinary same-named field in a disabled collection. Verify the property
  reaches C++ through native creation and UpdateSchema; reject mismatched stored
  property/field definitions. Cover canonicalization before external normalization
  in Proxy and RootCoord, including repeated normalization.
- Exemption from external mappings, nullable rewriting, raw data loading, index
  scheduling, and automatic index creation for the builtin. Cover both Go
  source-column and manifest-column resolution: the builtin must be absent from
  `ManifestStoredFields`, Arrow physical schemas, and reader `neededColumns`,
  while field-to-column positions remain aligned. Ordinary same-named fields,
  virtual PK, and function outputs retain their existing classification.
- During preparation, refresh with a persisted pair and an override pair. Reject
  unsupported format/URI resolution before job admission and preserve the builtin
  and single switch through successful source/spec publication.
- One file, fifty files, uneven file sizes, split files, nonzero source starts,
  first/last rows, and every fragment boundary. Reject zero-width persisted
  fragments, invalid ranges, overflow, row-count mismatch, out-of-range offsets,
  and ambiguous original groups.
- Add a mapped field and refresh while source files remain available. Accept
  multiple original groups with identical ordered ranges; exclude generated
  output groups and reject a permuted group with the same total row count.
  Verify Load succeeds only after required indexes are built and published.
- Object keys containing spaces, Unicode, percent signs, `#`, repeated slashes,
  and dot segments; bucket-qualified and endpoint-qualified paths, including
  identical bucket/key names at different endpoints. Preserve object identity.
- Search direct output, Query, requery, HybridSearch, iterators, Take enabled,
  Take disabled/fallback, index-only loads, explicit locator and PK/locator
  projection, omitted outputs, and empty results. A partial-field LoadScope must
  still use the complete logical schema for original-group ownership.
- FillRetrieveFieldsOrdered/BulkSubscriptWithSnapshot and deferred
  FillOrderByResult output. Order by an ordinary field while projecting PK/locator
  and verify pinned state, selected offsets, and row alignment. Test with the
  required internal data available and unavailable; neither case permits ordinary
  user-visible projections or ordering by the builtin.
- With a fixed fragment count and increasing row count, retain only fragment
  range metadata, never a per-row offset/locator table. Repeated requests compute
  their requested locators without growing a cross-request cache; absent locator
  projection does not format strings. Preserve offset order and duplicates.
- Locator batch budgets with long encoded URIs, large row counts, exact/exceeded
  limits, duplicate offsets, row-number digit boundaries, and checked overflow.
  Cover direct, Take/fallback, and ordered/late Arrow output. Preserve existing
  mixed-field/internal budget accounting without allowing mixed ordinary public
  projections. Do not double-charge estimates and actual bytes. Retain aggregate
  checks wherever an existing remaining budget spans selected segments/batches.
- Multiple workers whose combined local candidates exceed the final-response
  ceiling but whose reduced result fits, with each local allocation within its
  bound. Verify row alignment through reduction, reranking, and pagination.
- Same-manifest map reuse, rebuild after changed manifests or source
  resolution, failed publication, release/reload, and restart. Race refresh
  publication with Freeze admission so an incomplete/unindexed generation or
  pending refresh schema update is never frozen for serving.
- Ordinary collections retain existing schema/query behavior when disabled.

### Existing-Function Regression Acceptance

Validate the [compatibility requirements](#compatibility-requirements-for-existing-collections)
alongside enabled-mode tests. Use the same supported datasets, configurations,
and requests against the pre-feature baseline and candidate. For upgrade/reload
checks, retain the same collection metadata and artifacts: virtual PKs from two
independently created external collections are not an equality oracle. Use exact
result comparisons for deterministic operations and defined score/recall/tie
criteria for ANN; do not mistake legitimate ANN nondeterminism for a regression.

- Load pre-feature persisted collections with the switch absent, and create new
  collections with absent/false values. Cover internal, Parquet external, and
  representative other supported external formats. Verify unchanged schema,
  field IDs, PKs, and persistence/restart behavior, without new builtin fields,
  source maps, or data/manifest rewrites.
- Exercise a disabled collection with an ordinary user field named
  `__source_location__`. Verify normal physical-field validation, external mapping,
  nullable behavior, projection, and supported index/filter operations. In the
  same deployment, the enabled collection's same-named builtin must have its
  separate metadata-only/output-only behavior.
- Regress ordinary scalar/vector/dynamic and mixed projections, `*`, omitted
  output fields, empty results, indexed and unindexed filters, Query/Get,
  HybridSearch, iterators, requery, grouping/aggregation, ordering, and supported
  functions. Cover SDK/REST and Take/ordinary/ordered materialization paths where
  applicable. Compare row/field alignment, PKs, score semantics, pagination,
  serialization, and existing output-limit behavior.
- With identical global configuration, compare index scheduling and publication
  for ordinary and enabled collections below/at/above the size threshold. Include
  nullable effective counts, supported vector-array counts, and NoTrain types.
  Ordinary collections retain baseline skip/build behavior; enabled collections
  require real artifacts or explicit unsupported/build errors. An enabled build
  must not change another collection's policy or global parameter values.
- Regress ordinary Load/Release, partial loading, automatic loading, warmup,
  refresh after release/reload, supported schema changes followed by refresh,
  index removal/recreation, and normal GC. Verify enabled-mode Freeze and Load
  gate checks do not block ordinary operations. Regress existing
  TTL, Snapshot Restore, and replication behavior, retaining pre-existing external
  export/refresh limitations rather than expecting newly supported combinations.
- Keep enabled and ordinary collections active concurrently on shared components.
  Cause enabled output/unsupported-operation rejection and missing-source errors;
  verify ordinary requests retain their own schema, output policy, index policy,
  and lifecycle. Then execute ordinary workloads after release/restart and cache
  reconstruction to detect leaked or incorrectly cached feature classification.
- Fault-inject ordinary-mode source projection, Take, lazy reads, and warmup paths
  touched by shared safety repairs. Require normal errors without native crashes,
  uncaught asynchronous exceptions, cross-ABI exceptions, leaks, or substituted
  data. Verify status/cause propagation and retry/cancellation behavior against
  the established contract; separately record any intentional error behavior
  change. Ordinary-mode success after source removal is not an acceptance promise.
- Measure disabled-path CPU, allocations, latency, and object-store calls against
  the same baseline workload. Require no feature-only source-map allocation,
  locator formatting, or extra source/manifest I/O. Define and report latency and
  resource tolerances before drawing performance conclusions. Record the enabled
  mode's extra build tasks, artifact count/bytes, and build time separately: forced
  small-segment indexing is an intentional cost, not a disabled-path regression.

Passing enabled-mode tests alone is insufficient. Acceptance requires both the
ordinary-mode regression evidence above and the enabled-mode failure-isolation
sequence below. Report the executed cases, baseline/candidate versions, outcomes,
and any unverified combinations; do not claim zero impact from source review or
from a successful build alone.

### Source Removal and Failure Isolation

- Create with `external.no_raw_data_mode=true` and verify property/builtin
  persistence through Describe, restart, release/load, and new replicas. While
  unfrozen and source files remain available, refresh and index builds work
  normally; `LoadCollection` / `LoadPartitions` before Freeze fail cleanly with
  `ErrParameterInvalid`, and failed Freeze admission keeps `mode=true`,
  `frozen=false`. Reject all post-creation attempts to set/delete
  `external.no_raw_data_mode`, and reject any attempt to clear, unset, or bundle
  `external.no_raw_data_frozen` with other properties.
- Reject Freeze admission before a successful refresh generation exists;
  never accept absent or failed refresh as an empty generation. Preserve
  existing errors for no source files, zero-total-row fragment sets, and refresh
  removing all existing segments without replacement. Reject all-null required
  ANN domains at build completion so Freeze fails before irreversibly locking
  the collection, and verify QueryNode defense-in-depth also rejects zero
  `ValidCount()` at synchronous warmup or first reader access, and missing
  ANN descriptors during segment load. Reject Freeze while in-flight refresh jobs, pending refresh
  schema updates, uncommitted segment change groups, or incomplete/failed index
  builds (vector or scalar) remain.
- Freeze synchronously reconciles DataView before committing
  `external.no_raw_data_frozen=true`, ensuring an immediate `LoadCollection` /
  `LoadPartitions` observes every frozen segment. Wait for normal load
  completion across every expected shard/replica before performing the
  source-deletion ANN sequence. Ordinary-mode readiness behavior stays unchanged.
- Support `ttl_field` (Entity TTL on `TIMESTAMPTZ`) in no-raw-data mode only
  when backed by a finished visible `STL_SORT` scalar index on every live
  segment at Freeze, and reject mutating `ttl_field` after Freeze. Verify
  QueryNode and Segcore independently reject loading a segment missing the
  persisted `STL_SORT` artifact, and verify both mixed (expired / NULL /
  unexpired) and all-NULL `ttl_field` segments filter accurately after Parquet
  deletion without raw reads. Never clear or skip TTL to pass checks.
- Support `enable_match=true` (`TEXT_MATCH` / `PHRASE_MATCH`) by allowing
  `TextIndexJob` during the unfrozen Build Phase (and during the frozen refresh
  readiness wait), blocking Freeze / frozen refresh completion while any
  `TextIndexJob` is active/failed or any `enable_match` field lacks persisted
  `TextStatsLogs` files, and stopping idle stats scheduling once frozen. Build
  enabled JSON key stats for eligible V3 segments and retain them for serving. Verify QueryNode/Segcore reject missing text index artifacts with
  `DataFormatBroken`, serve `TEXT_MATCH`/`PHRASE_MATCH`/`TEXT_MATCH_FUZZY`
  (including 3-valued NULL semantics under `NOT TEXT_MATCH`) purely from
  persisted Tantivy files after Parquet deletion, and still reject unindexed
  predicates (such as equality or `IS NULL` without a scalar index) with
  `Unsupported`.
- Allow PK/score/locator Search output and PK/locator Query output at request
  validation, without promising Query success after source deletion. Reject
  scalar/vector/dynamic output, mixed projections, `*`, aggregation, and group-by
  before execution/source I/O. Cover source present/deleted, caches warm/cold,
  empty results, omitted outputs, SDK/REST, HybridSearch, requery, and iterator
  continuations. Preserve internal dependencies. Regress ordinary mixed/wildcard
  outputs and a same-named user field with the switch false.
- Cover below/at/above-threshold segments and nullable vectors whose effective
  count is below threshold. Enabled collections must dispatch real builds and
  publish usable artifacts for all searchable segment/ANN-field pairs and active
  scalar indexes. Collections created with mode=false retain ordinary skip
  behavior. Cover both coordinator completion and worker preparation, including
  supported vector-array count branches.
- Reject `NoTrain` (`FLAT`, `BIN_FLAT`), deprecated `JSONFlatIndex`, and other
  unregistered or GPU brute-force vector types immediately at
  `CreateIndex` as well as at Freeze admission and QueryNode load. Cover
  registered `BIN_IVF_FLAT` as an admitted binary ANN index. Exercise a
  configuration that cannot build on its input: report failure, never fake
  Finished or raw fallback. A fabricated Finished state without artifacts must
  still fail Freeze with `ErrDataIntegrity`. Forced building does not
  automatically index scalar fields.
- Exercise artifact admission in both legacy and summary metadata modes,
  including restart after summary-mode task retirement, a finished entry with
  `HasArtifact=false`, and an obsolete build alongside the currently selected
  build. A valid summary must not be rejected for lacking a task/file list;
  artifact-free or mismatched entries must not satisfy readiness. An entry that
  records an artifact whose files are missing must fail when QueryNode opens the reader.
- Cover non-null, mixed-null, and all-null Parquet ANN fields, including the
  current external fake-binlog path that synthesizes zero null counts. Verify
  that sidecar-only all-null builds fail before Freeze and that QueryNode's
  persisted-index `ValidCount()` check independently rejects zero or unavailable
  counts with `DataFormatBroken` before the reader is used, without raw
  fallback. Repeat on cold load, restart, and new replicas using retained index
  artifacts without opening source objects. After forcing small segment builds,
  freeze, delete sources, and verify ANN hits and locators from those segments
  so they cannot be silently skipped.
- With lazy index slots and index warmup disabled, cover cold loading of multiple
  ANN fields, including fields omitted from preload hints. All required ANN
  domains must still be validated; unhinted scalar fields need not be eagerly
  loaded. Verify retained-index I/O and peak memory are accounted for and
  concurrency is bounded. Inject insufficient memory/resource admission failure
  and cancellation during materialization: return normal errors, release
  temporary readers/pins, and publish no partial serving state. Ensure the
  materialization work runs outside publication/commit locks. Ordinary-mode
  preload behavior remains unchanged.
- Cover registry-based ANN admission across coordinator admission (index type
  and explicit options) and QueryNode local validation (persisted index type,
  load-time type stability after AUTOINDEX/default expansion and node-local
  overrides, complete vector field coverage, and nonempty `ValidCount() > 0`).
  Unsupported configurations fail admission or segment load without raw
  fallback. Repeat on restart and new replicas. A supported type with missing
  artifacts still fails. Scalar-filter support remains independent of this
  configuration list.
- Establish an independent row/locator oracle while source files are present.
  Freeze and complete initial load, delete source files, clear raw caches, and
  verify pure ANN PK/score/locator output after cold load, release/load,
  restart, and a fresh replica—including with cluster/collection raw warmup
  enabled, `lazy_column_group_enabled=false`, and `GEOMETRY`/`JSON` fields
  present (plus `enable_match=true` with persisted text indexes and `ttl_field`
  with persisted `STL_SORT`). Require no source opens, footer reads, sampling,
  warmup, Take, or raw vector fallback.
  Keep required index, manifest, row-count, and mapping metadata.
- Exercise an index-satisfied filter (including `STL_SORT`/`BITMAP` JSON path
  indexes under iterative filter and boost rescoring, and compound GIS R-Tree
  conjunctions), an unindexed-field comparison, NGRAM prefix matching with
  nonempty candidates requiring source-string verification, and JSON/ARRAY
  arithmetic. Force the latter cases to require missing raw data; they must
  return typed errors, not false predicates, defaults, skipped segments, or
  partial success. Test empty-candidate/retained-data success separately.
- Required failure-isolation sequence: freeze, delete source, and clear raw
  caches; cold-load and run pure ANN successfully; run a filter that must read a
  missing column and observe `Unsupported`; run pure ANN successfully again on
  the same process and published segment generation. Verify alignment and ANN
  results against the retained oracle. No restart, reload, or replica rerouting
  may mask the failure; a health check alone is insufficient.
- Inject missing-object/unavailable-column errors at synchronous reads, lazy
  opens, asynchronous tasks, and optional materialization. Exercise permitted
  internal Take/fallback dependencies. Verify typed error propagation, cleanup,
  bounded retries, no crash/restart, and subsequent ANN success. Output rejection
  cannot substitute for these tests. Regress ordinary-mode projection/Take and
  warmup error safety; enabled pure ANN must not warm up source columns.
- Lifecycle boundary and post-freeze immutability checks:
  - While unfrozen, if source files are deleted before rebuilding an index,
    `RefreshExternalCollection` or `DropIndex` + `CreateIndex` fails cleanly
    with typed errors without crashing DataCoord/DataNode/IndexNode, and Freeze
    cannot succeed without complete artifacts.
  - Once frozen, verify all disallowed mutating operations (`CreateIndex`,
    `DropIndex`, `AlterIndex`, `AlterCollection*`, `RenameCollection`,
    `AddField`, `DropField`, `TruncateCollection`, `CreatePartition`,
    `DropPartition`, `BatchUpdateManifest`, `CreateSnapshot`) are rejected as
    read-only without disrupting serving state, while `ReleaseCollection` +
    `LoadCollection`, `DropCollection`, and Parquet `RefreshExternalCollection`
    work as specified (rejecting non-Parquet specs, failing cleanly when source
    objects were deleted, and on incremental Parquet refreshes preserving intact
    segment IDs without footer reads while gating completion on
    `ValidateNoRawDataRefreshReady`).
- Verify request-policy rejections carry `InputError` through the returned
  status, including `ErrOperationNotSupported` errors explicitly marked at the
  rejection boundary. Check that wrapping preserves the code/cause and that
  not-ready, missing-source, index-reader, and integrity failures retain their
  own classification and retry behavior. Regress ordinary uses of the unchanged
  shared sentinel.
- Verify local DDL/WAL recovery of the immutable switch. Reject enabled creation
  on either side of a replicate topology, and topology creation/extension over
  enabled collections regardless of load state. Cover races and unsupported
  recovered combinations without clearing the switch. Disabled external
  collections keep existing replication behavior.
- Reject Snapshot Restore carrying mode=true before target creation or restore
  work. Do not strip the switch or reinject conflicting builtin fields to bypass
  the restriction. Disabled-collection restore keeps existing behavior.

### End to End and Performance

Create Parquet files with a known ordinary row marker. For every returned
location, read the referenced physical row independently and compare its marker
against a PK/vector-to-source-row oracle prepared before deletion. Do not project
an ordinary marker field from the enabled collection to construct this oracle.
Include a segment containing fifty files and another layout containing partial-file
fragments. Use uneven fragment sizes that cause
packing to reorder discovery order, and include ranges crossing Parquet row-group
boundaries. Cover refresh/repartitioning and Add Field followed by refresh
before loading the final generation. Exercise Take and chunk-read paths against
the same independent physical-row oracle.

Compare feature disabled, feature enabled but not projected, and feature enabled
and projected. Measure latency distributions, CPU, allocations, map memory,
response bytes, and object-store request/byte deltas. Test small and large result
counts using the actual fragment count. Separate cold manifest preparation from
warm lookup. Require zero additional remote data reads attributable to warm
locator generation; establish latency budgets from a representative baseline.

Implementation validation uses the designated Milvus worktree as the source
candidate and executes build, unit tests, coverage, and integration/E2E through
`milvus-dev-cli` in the cloud. Required changed executable-line coverage is at
least 99%, with an explicit numerator, denominator, and uncovered-line report.
These are acceptance requirements. Record implementation tests and benchmarks
against the exact candidate separately; a passing build does not establish the
source-deletion or performance contracts.

## Implementation Sequence and Review Gates

1. Verify direct-object and Volume manifest `FilePath` spelling (bucket-qualified
   and endpoint-qualified) and lock down round-trip URI escaping test cases.
2. Add creation/refresh admission, property immutability, persistence, and
   builtin classification using existing schema properties. Canonicalize the
   property before normalization. Verify physical-field exemptions and schema
   propagation and local WAL recovery with targeted Go and C++ tests. Enforce
   topology and Snapshot Restore exclusions for enabled collections.
3. Add ordered original-group validation, the immutable source map, checked batch
   resolver, length accounting, and publication lifecycle with targeted C++ tests.
   Use the complete logical schema for source ownership. Rebuild on a new manifest
   or source-resolution context.
4. Integrate shared field reads and ordered/deferred output. Add checked local
   allocation bounds and include locators in the existing remaining-budget and
   final-response checks at their respective scopes. Verify SDK and REST
   projections using existing FieldData encoding.
5. Implement the [no-raw-data lifecycle rules](#no-raw-data-collection-properties)
   through creation policy (`external.no_raw_data_mode`), the single-point
   exclusive-lock Freeze gate (`external.no_raw_data_frozen`), and post-freeze
   immutability enforcement across Proxy, RootCoord, DataCoord, and QueryCoord
   (`LoadCollection` / `LoadPartitions` gated on `frozen=true`). Force real
   index builds for every searchable segment/ANN-field pair and active scalar
   index by updating coordinator classification and worker preparation together;
   reject engine-free all-null ANN builds before Freeze and verify artifact
   publication through the common legacy/summary inventory. Synchronously
   reconcile DataView at Freeze time so immediate Load observes every frozen
   segment. Add the bounded, cancellable QueryNode persisted-index
   `ValidCount()` check at synchronous warmup or first access and require full
   vector-field coverage at load. Perform reader I/O outside commit locks and
   include its working set in load resource accounting. Apply the
   [source-deletion contract](#first-version-contract-after-source-deletion) to
   cold loading (skipping external credentials and raw-column loading/warmup)
   and all query entry points. Mark request-policy errors as InputError at their
   rejection boundaries without reclassifying internal failures.
6. Run cloud end-to-end validation and performance measurements for both the
   [ordinary-mode regression matrix](#existing-function-regression-acceptance) and
   enabled source-removal/failure-isolation contract. Record intentional shared
   error-handling changes separately from unchanged behavior, then add user
   documentation and release compatibility notes.

Before merging the feature, the DRI selects distinct Primary and Independent
Approvers from `OWNERS_ALIASES.maintainers` (neither may be the DRI and the
Independent Approver must be from another team), holds the design review, and
records both approval stamps on the Design Doc PR linked from the feature PR.

The core design decisions are selected: creation-only policy switch
`external.no_raw_data_mode`, one-way Freeze gate `external.no_raw_data_frozen`,
builtin column `__source_location__` (`VarChar`, `max_length=8192`),
capability-based persisted ANN admission (rejecting `NO_TRAIN`, interim, and
unregistered index types at load rather than hardcoding concrete index names;
`JSONFlatIndex` excluded), rejection of all-null required ANN domains at build
completion (before Freeze) plus warmup-policy-respecting QueryNode validation
(synchronous pre-publish under `Sync`, lazy first-query under `Disable`/`Async`),
endpoint-qualified physical S3/object-store URI exposure (`scheme://<endpoint>/<bucket>/<encoded-key>#row=<row>`)
for direct-object and Volume-backed sources, and standard upgrade-before-enable
rollout guidance. The [no-raw-data lifecycle rules](#no-raw-data-collection-properties),
capability-based vector admission, and separate local allocation/final-response limits are
selected constraints. Existing-collection mode changes, Snapshot creation and
Restore of enabled collections, and enabled-mode CDC/switchover are outside the
first version. Runtime locator generation, the field's output-only semantics,
and the bounded ANN/source-removal failure contract are enforced end-to-end.

## Usage and Upgrade Notes

Create a new Parquet external collection with the property enabled. For example,
using an existing external-source URI and its credential configuration:

```python
schema = client.create_schema(external_source=source_uri, external_spec=source_spec)
schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=128,
                 external_field="embedding")
client.create_collection("external_ann", schema=schema,
                         properties={"external.no_raw_data_mode": "true"})
```

Do not define `__source_location__` yourself. Milvus adds it to the collection
schema. During the build phase, refresh the external collection and wait for
refresh to finish, create a supported persistent ANN index for every vector
field (plus any optional scalar indexes), wait for all index builds to finish,
and then freeze the collection before loading or deleting source objects:

```python
client.alter_collection_properties(
    "external_ann",
    properties={"external.no_raw_data_frozen": "true"},
)
client.load_collection("external_ann")
```

Keep all source objects available until `external.no_raw_data_frozen="true"`
succeeds. Freeze atomically verifies that the collection is unloaded, has
non-empty data, has no active refresh or index builds, and has finished
artifact-bearing ANN builds (plus any user-created scalar indexes, TTL
`STL_SORT`, and required stats) on every segment. Once frozen, schema, index,
partition, and manifest-patch DDLs (`CreateIndex`, `DropIndex`, `AlterIndex`,
`AlterCollection*`, `RenameCollection`, `AddField`, `DropField`,
`TruncateCollection`, `CreatePartition`, `DropPartition`,
`BatchUpdateManifest`, `CreateSnapshot`) are rejected and idle background
inspectors will not read source Parquet objects again. To refresh a frozen
Parquet collection later, call `RefreshExternalCollection` with a Parquet
source/spec (keep surviving Parquet file paths listed if you want existing
frozen segments preserved without footer reads, or switch `external_source` to
replace the dataset) and wait for `RefreshCompleted` before deleting the newly
refreshed Parquet files.

After preparation, request locators explicitly:

```python
hits = client.search(
    "external_ann", data=query_vectors, anns_field="embedding", limit=10,
    search_params={"metric_type": "L2", "params": {"ef": 64}},
    output_fields=["__source_location__"],
)
```

This search example assumes an HNSW index with L2 distance. Each hit contains the
virtual PK, score, and requested locator. Omitted output fields return the usual
PK/score result. Raw-field projections and wildcards are rejected even before
source deletion. Filters are permitted on indexed fields, while filters or other
internal operations requiring unindexed external raw columns return `Unsupported`
even before source deletion. Only the supported pure ANN contract guarantees
continued availability after deletion.

Some SDK Query/Get methods fill omitted projections with `*`. Those requests
are rejected by the wildcard restriction; pass `output_fields=["__virtual_pk__"]`
or `output_fields=["__source_location__"]` explicitly for these methods.

Source deletion is an external operation performed by the owner of the objects
after `external.no_raw_data_frozen="true"` succeeds. Retain Milvus-managed
manifests, indexes, and generated data. A locator preserves the original
object's URI and zero-based row number; it does not recreate a deleted object.
Replacing an object at that URI can invalidate its meaning.

Upgrade all participating components before creating an enabled collection.
Existing collections with the property absent or false retain their existing
behavior; they cannot be converted by altering the property. Enabling the mode
requires a new collection. Do not roll an enabled collection back to binaries
that do not implement this contract. Replication topologies and Snapshot
creation/Restore of enabled collections are unsupported in this version.

## Source References

References are pinned to the Milvus source baseline and its milvus-storage
dependency listed above. They establish the existing producer, reader, and
schema paths. The no-raw-data creation/freeze properties, builtin field, source
map, and Freeze admission rules are additions implemented by this feature.

[1]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/storagev2/packed/manifest_ffi.go#L78
[2]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/segcore/SegmentLoadInfo.cpp#L55
[3]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/segcore/SegmentInterface.cpp#L159
[4]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/segcore/ChunkedSegmentSealedImpl.h#L382
[5]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/pkg/util/typeutil/schema.go#L3158
[6]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/proxy/dql/util_dql.go#L174
[7]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/storagev2/packed/utils.go#L56
[8]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datanode/external/task_update.go#L779
[9]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/storagev2/packed/manifest_ffi.go#L280
[10]: https://github.com/milvus-io/milvus-storage/blob/07f135ea23b6baa921227a9c591746d59649cabe/cpp/src/ffi/column_groups_c.cpp#L26
[11]: https://github.com/milvus-io/milvus-storage/blob/07f135ea23b6baa921227a9c591746d59649cabe/cpp/src/transaction/transaction.cpp#L249
[12]: https://github.com/milvus-io/milvus-storage/blob/07f135ea23b6baa921227a9c591746d59649cabe/cpp/src/manifest.cpp#L70
[13]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datanode/external/task_update.go#L479
[14]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/storagev2/packed/manifest_ffi.go#L213
[15]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datanode/external/function_executor.go#L65
[16]: https://github.com/milvus-io/milvus-storage/blob/07f135ea23b6baa921227a9c591746d59649cabe/cpp/src/format/column_group_reader.cpp#L156
[17]: https://github.com/milvus-io/milvus-storage/blob/07f135ea23b6baa921227a9c591746d59649cabe/cpp/src/format/parquet/parquet_format_reader.cpp#L194
[18]: https://github.com/milvus-io/milvus-storage/blob/07f135ea23b6baa921227a9c591746d59649cabe/cpp/src/format/async_tasks.cpp#L155
[19]: https://github.com/milvus-io/milvus-storage/blob/07f135ea23b6baa921227a9c591746d59649cabe/cpp/src/format/column_group_lazy_reader.cpp#L160
[20]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/proxy/impl.go#L7460
[21]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/proxy/ddl/task.go#L2179
[22]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datacoord/externalrefresh/planner_test.go#L327
[23]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/rootcoord/create_collection_task.go#L683
[24]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/metastore/model/collection.go#L177
[25]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/util/segcore/collection.go#L42
[26]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/common/Schema.cpp#L263
[27]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/pkg/util/typeutil/schema.go#L3499
[28]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/segcore/ChunkedSegmentSealedImpl.cpp#L10312
[29]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/segcore/ChunkedSegmentSealedImpl.cpp#L11134
[30]: https://github.com/milvus-io/milvus-storage/blob/07f135ea23b6baa921227a9c591746d59649cabe/cpp/src/ffi/bridge.cpp#L96
[31]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/storagev2/packed/manifest_ffi.go#L1241
[32]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/rootcoord/create_collection_task.go#L627
[33]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/segcore/SealedFieldLayout.h#L44
[34]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/segcore/ChunkedSegmentSealedImpl.cpp#L1705
[35]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/segcore/retrieve_result_export_c.cpp#L260
[36]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/segcore/SegmentInterface.cpp#L498
[37]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/segcore/ChunkedSegmentSealedImpl.cpp#L4083
[38]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/segcore/SegmentInterface.cpp#L315
[39]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datacoord/services.go#L3122
[40]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/cdc/replication/replicatestream/replicate_stream_client_impl.go#L196
[41]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datacoord/index/task.go#L535
[42]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/index/vector/VectorIndexReader.cpp#L398
[43]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/segcore/ChunkedSegmentSealedImpl.cpp#L2688
[44]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/segcore/ChunkedSegmentSealedImpl.cpp#L10917
[45]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datanode/external/task_update.go#L397
[46]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/common/CGoCatch.h#L26
[47]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/storage/Util.h#L237
[48]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/exec/expression/UnaryExpr.cpp#L2446
[49]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/exec/expression/BinaryArithOpEvalRangeExpr.h#L741
[50]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/exec/expression/IndexPathSelection.h#L285
[51]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/proxy/dql/task_search.go#L601
[52]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/pkg/util/paramtable/component_param.go#L8205
[53]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datacoord/index/task.go#L436
[54]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/util/vecindexmgr/vector_index_mgr_test.go#L110
[55]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/futures/Future.h#L376
[56]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/query/PlanProto.cpp#L806
[57]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/exec/expression/Expr.cpp#L105
[58]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datacoord/index_service.go#L1193
[59]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datacoord/gc/garbage_collector.go#L1942
[60]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/segcore/ChunkedSegmentSealedImpl.cpp#L10299
[61]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/proxy/dql/search_reduce_util.go#L276
[62]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/querycoordv2/ddl_callbacks.go#L54
[63]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/querycoordv2/ddl_callbacks_drop_load_info.go#L69
[64]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/querycoordv2/ddl_callbacks_alter_load_info_load_collection.go#L44
[65]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/pkg/util/indexparams/index_params.go#L371
[66]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datacoord/snapshot/restore_collection.go#L69
[67]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/rootcoord/restore_collection.go#L55
[68]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datacoord/snapshot/exporter.go#L78
[69]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datacoord/index/task.go#L388
[70]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datacoord/index/task.go#L535
[71]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/views/coord/loadstatus/progress.go#L35
[72]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/querycoordv2/collection_readiness.go#L152
[73]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/pkg/util/typeutil/schema.go#L3564
[74]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/storage/record_reader.go#L560
[75]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datacoord/externalrefresh/manager.go#L1012
[76]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datanode/external/task_update.go#L804
[77]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datacoord/externalrefresh/task.go#L326
[78]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datanode/external/task_update.go#L1277
[79]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/storage/statistics.go#L506
[80]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/index/vector/VectorIndexReader.cpp#L552
[81]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/pkg/util/merr/errors.go#L338
[82]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/pkg/util/merr/utils.go#L352
[83]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/segcore/Utils.cpp#L1555
[84]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/core/src/index/vector/VectorIndexReader.cpp#L238
[85]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/datacoord/index/meta.go#L1104
[86]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/metastore/model/segment_index_summary.go#L8
[87]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/views/coord/loadmgr/schema_delta.go#L32
[88]: https://github.com/milvus-io/milvus/blob/b7bd88f038b31941c1ae0fadd8ab0b6936ca5998/internal/querycoordv2/autoscale/resource.go#L102
