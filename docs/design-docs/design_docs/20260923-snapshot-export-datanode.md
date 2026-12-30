# Distributed snapshot export execution on DataNode

- **Feature DRI:** TBD
- **Primary Approver:** TBD
- **Independent Approver:** TBD
- **Design Review:** Pending
- **Status:** Segment-range execution implemented; release and scale validation pending.

## Scope and contract ownership

This document owns distributed Export execution, the shared Export/Restore copy
pipeline, and the Restore preparation/publication changes described below.
[External Snapshot Export and Restore](20260609-external-snapshot-export-restore.md)
owns public APIs, credentials, provider compatibility and bundle relocation.
The [storage path contract](../../agent_guides/storage/path_contract.md) owns
complete-key, path ownership and GC rules.

DataCoord owns source pinning, durable assignment/results, recovery and final
publication. DataNode owns segment inventory, path validation, provider copies
and V6 Avro OCF generation. Public APIs are unchanged. Snapshot writers emit format
6; readers retain raw binary decoding for formats 0–5 and OCF decoding for V6.
Each range must finish rewriting its V6 Avro OCF before reporting completion.

## Export lifecycle

The manager owns submission, component lifecycle and per-job object-store work.
The checker advances jobs and enforces deadlines and metadata retention. The
inspector alone admits tasks and retries worker cleanup from persisted assignments,
including retired tasks after restart. It detaches scheduler entries before Drop;
cleanup needs no free slots and source pins remain until all assignments clear.
Admission and cleanup run in independent inspector loops, so a slow Drop cannot
block other exports from entering the scheduler. The checker owns GC and waits
for a terminal job's callbacks and assignments to drain; this confirmation is
rebuilt after coordinator restart and discarded after job removal.
The shared scheduler stops a dispatch round when the next task cannot fit. Local
removal drains executing callbacks and fences queued callbacks without worker I/O.


```text
DataCoord: pin -> freeze source/configuration -> read top-level metadata
           -> freeze partitioning -> persist missing ranges -> mark plan complete
DataNode:  read assigned Avro -> prepare one segment -> copy physical files
           -> rewrite/write its V6 Avro OCF -> report scalar completion
DataCoord: persist each result -> Drop each writer -> metadata-only finalization
           -> write/read back staging -> persist Publishing
           -> publish/verify final metadata -> persist Completed
```

Submission persists a random `<target-prefix>/exports/<export-id>` namespace.
The frozen request carries snapshot/collection identity, exact metadata path,
source storage identity, target root, external specification and deadline.
New jobs omit instance AK/SK and GCP credential JSON; Azure's account name stays
as storage identity. DataCoord injects instance credentials into execution copies
for planning, dispatch, finalization and Publishing recovery, without persisting
them. A queued task keeps the same request across retries. Legacy requests with
embedded credentials retain their original behavior until terminal cleanup;
`external_spec` is stored once, in the frozen request after preparation.
Workers never resolve snapshot names. The source pin protects the
immutable snapshot during copying; external objects must also remain immutable.

DataCoord reads only top-level metadata to split the manifest list into ranges.
`dataCoord.import.maxSegmentsPerCopyTask` defaults to 100 for both Export and
Restore, including TEXT schemas. Existing persisted groups are not repartitioned;
`snapshot_has_text` is ignored and no longer written. Empty snapshots need no
DataNode task. External Collection export is unsupported, including empty ones.

Every range shares its job UUID namespace:

```text
<job-root>/
  files/...
  snapshots/<collection-id>/manifests/<segment-id>.avro
  _staging/metadata.json
  snapshots/<collection-id>/metadata/<snapshot-id>.json  # final publication
```

A positive frozen partition size marks plan initialization, including empty
snapshots. Worker replacement and coordinator restart preserve the job directory.

The common root preserves relative native-manifest references, including shared
partition LOBs. Confirmed worker loss or a missing task replaces only that range
with a fresh task ID, retaining the output root and other results.
Transient query errors keep the assignment; explicit worker failures fail the job.
Replacement and retirement are persisted atomically. Coordinator restart resumes
these records, and retired IDs accept no results and only perform worker cleanup.
Drop cancels execution without deleting target objects; fresh IDs isolate retries
from delayed Drop requests.

Range replay relies on pinned immutable inputs and semantically equivalent target
content, including stable Avro index ordering. V6 OCF sync markers are random,
so retries need not produce identical Avro bytes. Each successful object write
must expose a complete object: either attempt decodes to the same segment, paths
and index metadata. Late provider writes may overlap a retry;
retired assignments do not block publication. Explicit cloud copy failures still
fail the job. A new Azure attempt may replace a same-source failed/aborted
destination left by a lost worker, once and only if its ETag has not changed.
Cleanup obligations remain durable until worker cleanup succeeds, the worker is
gone, or it explicitly rejects the Export task type as unsupported.
An unsupported worker still fails the Export job, but cannot block its cleanup;
transport failures retain the cleanup obligation.

## Segment preparation and inventory

Export reads top-level metadata once per task and loads only assigned Avro.
Each bounded segment worker reads, validates, inventories, copies and finishes
that segment before taking another. Restore receives source segment descriptions
from DataCoord and uses the same per-segment physical inventory/deduplication.
There is no task-wide inventory, destination map or preparation barrier.

`EnumerateSegmentFiles` shares V1/V2 metadata enumeration and reads the exact
pinned native manifest once. It supplies columns, deltas, stats, LOBs and the
pinned manifest object, supplemented by nonempty PB delta/stats/BM25 paths.
Pathless summaries remain metadata only. V3 insert and TEXT/JSON PB paths do not
create physical copies. Revision zero is empty and has no manifest object.
Neither directory objects nor other native revisions are discovered by LIST;
read failures never fall back to LIST.

Avro `IndexFiles` is the complete vector/scalar index inventory for Export and
Restore, including an empty list. `ManifestHasIndex` does not authorize native
index discovery. Legacy external snapshots with native-only index artifacts
receive no fallback. Native manifests may retain unselected historical index
records whose artifacts are absent from the bundle; Restore retracts them before
publishing selected target indexes. The bundle is a Restore input, not a native
manifest containing every historical index artifact.

External Collection Restore uses the same pinned inventory without directory
listing. Before normalization and planning, it excludes native manifest references
with a valid URI scheme, retaining those references in the copied manifest. This
includes external column, delta and stats references; bucket equality is irrelevant.
The pinned manifest object and snapshot-selected indexes are never filtered by
this rule. A nonempty segment without a pinned manifest object fails.

Export validates each segment's identity, URI/root ownership, source/destination
overlap and native relative-layout preservation before its own writes. Canonical
Avro basenames must be `<segment-id>.avro` and match the decoded segment ID.
Top-level native-manifest entries are authoritative: nonempty V3 segments lacking
an entry fail; DataCoord does not reconstruct entries from Avro/native reads.
For external native references, validate raw scheme/bucket/endpoint/root before
object-key deduplication can hide an invalid alias. Restore uses newly allocated
target IDs and its own path mapping to preserve native layout.

`DeduplicateFileCopies` collapses identical source/destination pairs per segment
and rejects different sources for one destination, including generated Avro
destinations. Source aliases normalize; destination keys remain literal. One
source may have several destinations. There is no cross-segment conflict scan.
Valid segment-owned destinations are disjoint; immutable shared LOBs may be
copied repeatedly within or across tasks. This reduces retained active inventory
at the cost of repeated requests and repeated accounting.

## V6 Avro OCF and relocation

After a segment's physical copies succeed, Export clones its already decoded
record, rewrites explicit paths into `<job-root>/files`, and encodes/writes
V6 Avro OCF through the shared copy permits. It never rereads source Avro or mutates
source records; encoded buffers exist only for active writes. V3 insert
placeholders are cleared, while manifest-owned TEXT/JSON references stay native.
Native manifest objects are copied byte-for-byte; DataCoord relocates
their top-level entry points.

Self-contained bundle relocation uses the shared `RebaseObjectPath` rule.
Restore and milvus-table rebase Avro entry points, native bases and L0 deltalogs
before current-filesystem resolution. Referenced snapshots are not rebased.
Re-export uses the current bundle's `files` root, avoiding repeated prefixes.
No additional public snapshot format version is introduced beyond upstream V6.
Format parsing compatibility does not establish support for native/storage
features missing from an older release.

## Scheduling, concurrency and provider copies

`dataCoord.snapshot.exportMaxConcurrentJobs` (default 1, refreshable) caps
concurrently active export job orchestrators on DataCoord; reconciliation
prioritizes `Publishing`, then `Executing`, ahead of `Pending` jobs so in-flight
work drains before admitting new jobs. Generic CreateTask/QueryTask/DropTask carry
`SnapshotExportCopy`; placement uses the CPU/memory budget from QuerySlot (slots for legacy workers), without
requiring an Export capability field from a shared-pool manager. Workers must
support this task type before Export is enabled. Each Export/Restore task
consumes `dataCoord.snapshot.taskSlotUsage` slots (default 1, omitted from the
default YAML). DataCoord persists the weight at creation and sends it to the
worker; retries and recovery retain it. Export freezes it in the job request,
so all shards of that job share the same weight. Older Export requests use one
slot. Older workers ignore the field and still report one slot during upgrades.
CreateTask properties carry the same effective slot weight as the copy request.
Export and restore copy tasks share the per-task memory budget
`dataCoord.taskResource.copySegmentMemory` (default 1 GiB), subject to the
global task memory floor. The selected
CPU/memory charge is sent in CreateTask properties and included in worker usage
until execution exits, including cancellation while provider calls drain.
Duplicate admission keeps the original charge; completed retained results consume
no CPU/memory budget.
QueryTask consumes the outer state before decoding worker payloads: queued,
retrying or running tasks may have no payload; completion requires a valid result.
Slot accounting is a scheduling budget, not a hard node concurrency limit.
Export has its own registry, independent of Import scheduling.
Create is asynchronous and idempotent for identical inputs; conflicting requests
for one task ID fail. Requests contain no file lists and are limited to 1 MiB.

Each DataNode initializes one shared snapshot copy permit channel sized to
`hardware.GetCPUNum() * dataNode.snapshot.copyConcurrencyPerCPUCore` (default
multiplier 8, minimum 1). Export Avro/native reads and Export/Restore file
operations on that DataNode share this node-wide budget, so concurrent tasks on
the same node cannot multiply object-store fan-out unboundedly. The parameter is
configurable but omitted from the default YAML; the legacy
`dataCoord.snapshot.exportCopyConcurrency` parameter remains deprecated. Task placement uses the shared CPU/memory
scheduler (`copySegmentMemory`, default 1 GiB per copy task); slot weights
remain available for legacy workers. Import configuration does not control
snapshot file-copy concurrency.

Export segment workers are bounded by the shared permit channel. Avro reads
release their permit before inventory/copy processing. Top-level metadata reads
are outside this budget. Ordinary readers retain their existing behavior.
Restore segment workers run in the import pool; their orchestrator stays outside
it and file operations use the shared budget, avoiding recursive pool submission.

`CopyFiles` acquires permits before launching callbacks. Failure cancels queued
work and joins active operations. Avro decode and native calls must return before
cancellation finishes. Other segments may already have written files or committed
manifests when a segment fails. A failed task cannot publish an Export snapshot.
Restore retains all provider-confirmed writes and new manifest revisions,
including successes racing cancellation; one TaskManager update records results
and cleanup files after workers drain. Restore `DropCopySegment` retains its
existing Import `TaskManager` removal/cancellation path.

For Export, `DropSnapshotExportCopy` cancels and joins an existing task;
an absent task succeeds without retaining a deletion marker. A later Create is
subject to normal admission and its execution deadline. Executor shutdown also
joins Export tasks, and draining Export tasks retain slots.
Export task clients are owned and closed by the executor. Registration, query
and Drop identify Export tasks by `(ClusterID, TaskID)`, isolating instances on
shared workers.

Physical data copies remain provider-side; data bytes do not stream through
DataNode. Restore retains `dataNode.import.copyObjectTimeout`. ObjectStore.Copy returns
the object size for Export, Restore and metadata copies. Backends without a
size-returning copy operation query the destination after copying; failure of
that query fails the operation even when the object was already written.
`CopySizeError` preserves the underlying error and write confirmation, so Restore
records the destination for cleanup without counting unverified bytes.
Export discovers sizes during copying, never during planning.
MinIO/S3 stats each source once and uses multipart copy at `minio.multipartCopyThreshold`
(default 1 GiB, effective minimum 10 MiB), or above the
single-copy limit. This shared threshold also affects existing S3 copy callers.
`minio.multipartCopyPartSize` controls part size (default 10 MiB, valid range
10 MiB–5 GiB). Each copy freezes both settings; changes affect subsequent copies.
Parts are `max(configured size, ceil(size / 10000))`, with up to ten concurrent parts per
file and the existing 5 GiB/5 TiB limits. Each part has at most ten SDK calls
with 200 ms–3 s backoff, in addition to transport retries; permanent errors stop.
Source ETags guard parts when available. Failure joins workers then aborts only
its upload with a detached 30-second/three-call bound, preserving the original
error. There is no whole-object retry or persistent multipart checkpoint.
File permits bound files, not HTTP requests: multipart can multiply requests by
ten. GCP/Azure retain their provider copy paths; other size accounting uses the
existing destination-size fallback.

Azure snapshot copies use destination `If-None-Match: *`; ordinary object copies
retain overwrite semantics. Condition/pending conflicts join an
existing copy only after validating source identity, CopyID and status; completed
same-source copies are reusable. After an initial conflict, a same-source
failed/aborted copy observed on the first successful properties read can restart
once with destination `If-Match`;
conflicts revalidate and join the winning copy. Missing ETags or copy IDs prevent
replacement. Once a properties read observes pending, or this call starts a new
copy, a subsequent failure is reported without another restart. Parallel ranges
require upgraded copy workers and immutable sources/job-owned destinations.

## Completion, publication and recovery

Workers return state and scalar `CopiedFiles`, `TotalFiles`, `CopiedBytes`.
Results carry no physical object lists. Completed
file counts include successful Avro/native copies but exclude generated top-level
metadata. Bytes count successful data/index copies only. Shared objects count
again per segment that copies them; this is not unique bundle size. Failed
attempts contribute no accepted totals. Negative/overflow counts fail; zero
bytes is valid. Running progress is volatile, may reset, and is not a checkpoint.

DataCoord persists each accepted result before Drop. After every current writer
exits, finalization reads source top-level metadata only, validates frozen
identity, canonical paths, contiguous range coverage and counters, derives target
paths and writes/readback-validates `_staging/metadata.json`. It builds no global
file map and reads no Avro/native manifest. State, plan and writer-exit
guards are rechecked atomically before persisting `Publishing` with root, URI and
totals. Pre-Publishing storage/catalog failures can rebuild staging from persisted
results; finalization creates no worker assignment.

Publishing recovery uses target staging and persisted job state only, independent
of source availability and the copy deadline, up to a bounded publication grace
window (10 minutes past the copy deadline) with per-attempt timeouts and retry
backoff so a persistently unreachable target cannot hold export concurrency slots
indefinitely. Final metadata publication compares
bytes with staging and verifies ambiguous writes by readback. Matching output is
idempotent; conflicting bytes, missing/corrupt staging, permanent target-access
failure, or exceeding the publication grace window fail closed; transient/ambiguous
storage failures retry within the grace window. Completed is
persisted only after publication verification. Public state remains Executing/99
until then, and URI/bytes remain hidden. Terminal transition clears credentials;
pin cleanup retries precede terminal retention. Failed or abandoned job directories
can leave unpublished objects; generic orphan GC does not reclaim these prefixes.

The job stores frozen inputs, segment count, partition size and a
plan-complete marker. Tasks have separate keys under their job ID, containing
range, assignment, result and retirement state. Planning resumes missing ranges
after partial writes; no worker dispatch or publication is allowed before the
complete plan is durable. Replacement atomically retires one task and creates
its successor. Job transitions and task updates share a per-job lock; polling
and updating one task do not clone or persist its siblings. Metadata writes have
a 1 MiB budget including framing headroom; oversized records fail rather than
entering the transient catalog retry loop. An uncertain task write is replayed
with the same IDs and values before another mutation; after confirmation the
caller must reread the job before retrying. Cleanup removes task records before
the job, after workers exit and retention expires.

Task records are loaded directly from separate keys. DataCoord joins them with
the job record in a local Go view; the durable job protobuf has no task lists.
Unreleased embedded-task formats are not migrated. `copy_cursor` is final-only
and does not resume copying. Legacy plan/fingerprint fields are not populated.
Publishing jobs finish from staging. Workers must support the new Export task
type before distributed Export is enabled. Errors use the shared snapshot-storage
sanitizer; output objects contain no credentials.

## Restore admission and metadata publication

Job creation and recovery read Avro manifests through 16 shared DataCoord
read/decode permits (`snapshotManifestReadPermits`). Native reference validation
belongs to DataNode's per-segment inventory read, and no per-object existence
probes are issued; missing objects fail copying.

Task assembly checks `ctx.Err()` before building a copy request and retains
baseline per-BuildID allocation via `AllocID` for each unique source BuildID
within a target segment (for vector/scalar, TEXT, and JSON key indexes),
deduplicated per target segment. Copy task grouping uses
`dataCoord.import.maxSegmentsPerCopyTask` (requiring a positive value),
`dataCoord.snapshot.taskSlotUsage`, and the shared
`dataCoord.taskResource.copySegmentMemory` budget.

DataNode executes segment copies using the shared node-wide copy permit channel
and republishes copied manifest index entries via
`republishCopiedManifestIndexes`. DataCoord retains its baseline segment
registration, target-manifest readback verification, index installation, and
metadata publication flow.

## Cleanup and verification limits

Restore failure cleanup excludes only the actual target partition's shared
`lobs/` namespace, even for a task that first created a LOB. Durable coordinator
cleanup prefixes remain segment/index-owned. Reference-aware LOB GC owns orphan
reclamation under its safety window; disabling it can retain orphans. Export
Drop removes worker state, never copied objects. This does not establish safe
cleanup for arbitrary externally authored shared-file layouts.

The implementation has targeted local/mock and native-manifest regression tests;
this document does not certify a deployed release. Real cloud copies, rolling
upgrade/downgrade, cross-release restore/load/query and large multi-node
throughput/memory/failure measurements remain release work. Shared permits and
bounded inventories are resource bounds, not measured performance gains.

Key implementation entry points:

- `internal/datacoord/snapshot/export_{manager,meta,checker,inspector,task,shards}.go`
- `internal/datanode/snapshot_export.go`
- `internal/snapshotio/storage/{snapshot_copy,snapshot_export_shards}.go`
- `pkg/snapshotio/{snapshot_pipeline,snapshot_export,snapshot_export_files,file_copy}.go`
- `internal/datanode/importv2/{task_copy_segment,copy_segment_utils}.go`
- `internal/datacoord/copysegment/{task,job}.go`

Summary-mode snapshots store selected BuildIDs globally. Each copy task reads
only its assigned segment range, resolves deferred manifest indexes per segment
via `resolveSnapshotShardIndexFiles`, and reports the accounted BuildIDs in
`SnapshotExportCopyResponse.resolved_build_ids`. DataCoord verifies in
`FinalizeSnapshotExport` that the union across all shards equals the global
BuildID set before publishing `metadata.json`. Segments and shards may report
the same BuildID, because older compactions gave the text indexes of all their
output segments one BuildID. This preserves strict O(N) metadata I/O and memory
across shards.

## Reusable package

[`pkg/snapshotio`](../../../pkg/snapshotio/README.md) provides the shared engine
for Export and backup callers. Milvus adapters retain client
construction, configuration, durable scheduling and publication fencing. Restore
retains business-specific ID/path conversion and visibility while sharing format,
inventory and object-copy execution. Native reads link milvus-storage;
backup callers do not import Milvus internal packages or construct native readers.
