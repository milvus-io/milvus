# DataView Design

- Feature DRI: @chyezh
- Primary Approver: @czs007
- Independent Approver: @congqixia
- Design Review: 2026-07-29

This document defines the DataView manager and its production integration
contracts. QueryView placement, SegmentMeta, Balancer, snapshot I/O and physical
Segment GC have separate owners; the publication and retention interfaces
between those owners are described below.

## Model

Every snapshot also carries its supported read `SchemaVersion`. The explicit
schema publication API, materialization wait and QueryView binding are described
in [DataView schema certification](data_view_schema.md). Ordinary membership
updates preserve that identity; only schema publication advances it.

`DataViewOfCollection` is an immutable collection snapshot once handed to a
consumer through `DataViewRef`:

```text
Collection (SchemaVersion, DataVersion) -> VChannel -> Partition -> loadable (Segment ID, Manifest version, Transform start)
```

Each partition stores `segment_ids`, `segment_manifest_versions` and
`segment_transform_start_after_timeticks` as parallel packed arrays. The cursor
belongs to the selected physical base, not a later mutable SegmentInfo. Keeping
it with the immutable snapshot permits removal, replay and recovery to recalculate
A without substituting another base's coverage. QN still obtains its actual
loaded base cursor atomically through SegmentLoadInfo; this array is not a
separate worker replay position. The manager also stores the collection-level `DataVersion`
(`streaming_version`, `compact_version`). A caller must pass a `LoadableSegment`
descriptor after its own loadability gate:

```go
type LoadableSegment struct {
    SegmentID       int64
    VChannel        string
    PartitionID     int64
    ManifestVersion int64
    TransformStartAfterTimetick uint64 // coverage of the selected physical base
    PartitionStatsVersion int64 // immutable clustering statistics for this partition
    RowNum          int64 // in-memory published footprint, not persisted
}
```

The manager does not query SegmentMeta or infer state, level, visibility,
importing, indexes, manifest versions, delete frontiers, or compaction lineage.
The projection function supplied to `Recompute` is the single source of
membership: it reads the current SegmentMeta and the borrowed previous committed
snapshot, and returns the complete loadable Segment frontier.
Within one snapshot it keeps a Segment ID in only one VChannel/Partition:
re-adding it at the same location with the same Manifest version is a no-op, a
higher Manifest version updates it, and a lower version is a data-integrity
error. Changing its location is also a data-integrity error. It cannot detect
duplicate logical data stored under different Segment IDs; loadability,
completeness, and lineage are projection-function responsibilities.

Manifest version distinguishes an explicit base requirement from indirect
resolution. Zero supplies no explicit Manifest version; a positive value names
a committed Manifest version. The current QN resource path supports StorageV3
with index artifacts in manifests and uses unary `GetQueryViewSegmentLoadInfo`
to resolve a complete current loading snapshot. Ordinary sealed requirements
accept compatible versions at or above the target; external bases require the
exact version. Version zero does not enable a non-V3 fallback. Neither mode uses
a SegmentMeta subscription. Fully deriving every loading dependency directly
from a retained Manifest is outside this RPC's current implementation.

Zero is a resolution mode, not a comparable data revision. Every persisted
DataView must include one `segment_manifest_versions` entry per Segment, even
when its value is zero. Manifest versions are monotonic within successive
DataViews: an existing Segment may keep its version or advance to a higher version, but it
cannot regress. `Recompute` rebuilds every Manifest version from the current
SegmentMeta, so a projection that reports a Manifest version lower than the
stored one is rejected as a data-integrity error. A projection that reports
zero for a Segment whose stored version is positive is preserved (the stored
version is kept) rather than regressed: after an L0 compaction advanced the
Manifest, a replay that has not yet observed the new manifest must not roll the
snapshot back.

The DataCoord producer persists two per-shard inputs with every DataVersion:
`W = GrowingTransformStartAfterTimeTick` and
`A = CompactedTransformStartAfterTimeTick`. Both begin at the VChannel's
CreateCollection WAL TimeTick. W advances only with a final L1 SaveBinlogPaths
publication carrying an SN proof. A is the minimum cursor of the exact Segment
bases in the new snapshot across every partition; it is recomputed on Flush and
Compaction, and may decrease. An empty shard uses A=W.

The shared TransformLog start is calculated as `F = min(W, A)` when projecting
DataView into QueryView. There is no F field in the DataView proto. W and F are
nondecreasing, while published snapshots remain immutable. Recovery uses each
version's own W/A. Checkpoint reports neither calculate these inputs nor trigger
DataView versions. SN proves W using its completely observed WAL prefix and all
L1 Segments whose final publication is outstanding, including concurrent Flush
RPCs and other partitions; it excludes only the Segment in this atomic request.

TransformLog/L0 materialization through T waits for final publication of every
L1 created before T. Pending imports and other asynchronous publications retain
their own fences. See [Transform Start-After TimeTick](transform_start_after_timetick.md)
for the proof, atomic publication requirements, and retention obligations.

### Proposed coverage for concurrent rewrites

[Non-exclusive compaction](../20261223-nonexclusive-compaction.md#coverage-and-watermarks)
extends the W/A baseline for protected channels. Freeze R, the minimum
reserved input cursor across all publishable rewrites, with each new shard
version. An explicitly empty reservation set leaves W/A sufficient. Every
producer, copy, recovery and projection path derives `F = min(W, A, R)`
from the same immutable inputs. A release that advances F can require a
new version even if selected bases do not change.

Before dispatch, reject a reservation below the committed F. During group
publication, compute A from the actual replacement bases and keep other
reservations in R. Never release the outgoing reservation before the selected
outputs protect their own cursors. Recovery restores the live reservation
set before new publication while retaining each old version's frozen bounds.

## Supported read Schema

SchemaVersion is persisted with each immutable collection snapshot. Initial
creation supplies the collection schema. All ordinary mutations clone the latest
schema identity. DDL alone advances it, with CompactVersion +1, either directly
without changing segment bases or with a checked complete materialized projection.
A replay at or behind the committed schema is a no-op. Publication failure leaves
the old snapshot intact. Schema-only changes notify readers just like membership
changes. QueryView takes its schema from this exact snapshot, never from latest
collection metadata. SegmentMeta updates notify schema waiters independently of
the best-effort recompute queue. A waiter registers before reading the projection,
so queue saturation and metadata-only changes cannot lose its wakeup. See
[Schema evolution](schema_evolution.md).

The CreateCollection callback forwards its complete broadcast result through
MixCoord to DataCoord. The adapter derives CollectionID, SchemaVersion,
business VChannels and each channel's initial W/A from that same result; the
control-channel TimeTick is not a business-channel frontier. It does not read
the initial version back from RootCoord metadata, which is published later in
the callback. Restore uses the same creation projection with its original
per-channel append results. Replaying creation preserves an existing DataView.

## Lifecycle

The normal Collection lifecycle is:

```text
absent
  -> OnCreateCollection: persist the empty (1,0) snapshot
  -> active: Recompute rebuilds the snapshot from SegmentMeta; PrepareFlush
     advances streaming for flush
  -> CollectionMeta Dropping: delete every persisted snapshot and manager state
  -> absent from DataViewManager
```

`OnCreateCollection` records all declared VChannels but no Segments. It is
idempotent: if the Collection already has a latest snapshot, it returns that
snapshot's version. The normal DDL path creates this snapshot before any
membership mutation.

An active Collection owns a `latest` entry and a map of retained versions.
Membership mutations are serialized by the Collection lock. `Recompute` clones
the latest immutable snapshot, rebuilds membership and Manifest versions from
the projection, canonicalizes the result, and only when the content changed
persists the complete snapshot and publishes it as the new in-memory latest. A
no-op recompute (unchanged content) returns the current version without
persisting, so any number of pending mutations collapse into a single snapshot
write ("only the last view is updated"). A failed catalog write leaves the
previous latest unchanged. Already issued Refs retain the prior entry, while
`Latest` returns the newly persisted entry.

Collection drop is coordinated by CollectionMeta rather than by a persisted
DataView tombstone. RootCoord first persists CollectionMeta as Dropping, then
DataViewManager tombstones the Collection in memory, removes its manager state,
and deletes the Collection's snapshot prefix. New access no longer finds the
Collection, while an already issued `DataViewRef` continues to own its
in-memory snapshot until `Deref`.

The in-memory `dropped` tombstone is what lets the drop avoid holding the
manager map lock across the prefix deletion: a late mutation (in-flight flush,
queued recompute) observes the tombstone and no-ops instead of recreating the
state or persisting an orphan key behind the prefix delete. The catalog prefix
delete runs under the per-Collection state lock only, so the rare Collection
DDL does not block membership events of other Collections for the duration of
the etcd round trip. The manager-global lock is never held across `state.mu`:
`lockStateForMutation` takes `state.mu` first and only then re-validates under
`m.mu.RLock`, so holding `m.mu` across `state.mu.Lock` would invert the order
and deadlock the whole coordinator.

## Versioning

DataVersion is ordered lexicographically as `(streaming_version,
compact_version)`.

| Event | Version transition |
|---|---|
| Create | first snapshot `(1,0)` |
| Bootstrap | first snapshot `(1,0)` for a Collection that predates DataView management (upgrade migration) |
| Flush (PrepareFlush commit) | `(S,C) -> (S+1,0)` |
| Compaction, index Manifest publication, import, copy, external refresh, drop partition, truncate, L0 manifest advance (Recompute) | `(S,C) -> (S,C+1)` when the rebuilt snapshot differs |
| No membership or Manifest-version change | return the current version without persisting |
| Drop collection | delete all persisted snapshots; no new snapshot |

CompactVersion counts changes within one StreamingVersion epoch. Final Flush
starts the next epoch and resets CompactVersion: `(7,9) -> (8,0)` still advances
the lexicographically ordered DataVersion. Non-streaming publication preserves S
and increments C.

`streaming_version` is the publication epoch used by StreamingNode to decide
whether a flushed Segment must still participate in growing-side queries. Only
the flush atomic txn performs that growing-to-sealed handoff. Every other
membership-changing mutation advances `compact_version`. In particular, L0
compaction advancing a Segment's Manifest version hard-triggers `compact_version
+1`: a Manifest-version change has no dedicated counter and is expressed as a
content change of the rebuilt snapshot. The flush path is the only
`streaming_version` advance, and it is
independent of membership content. Internally, PrepareFlush returns the current
snapshot for unchanged membership; SaveBinlogPaths instead returns the Segment's
persisted first-publication version for an already completed Flush.

Flush membership is published atomically with SegmentMeta. `PrepareFlush`
builds the post-flush snapshot under the Collection lock; the caller composes it
into the same catalog transaction as the SegmentMeta actions
(`UpdateSegmentsInfoAndDataView`), then calls `commit()` on success (loads the
snapshot into memory and releases the lock) or `abort()` on failure (releases
the lock without touching memory). Both callbacks are idempotent. A DataView
that becomes visible therefore implies its SegmentMeta is already committed; the
previous behavior of reporting a DataView catalog failure to StreamingNode
after SegmentMeta committed is gone.

Each snapshot carries `minimum_handoff_data_version`, the oldest DataVersion
that can serve equivalent query results during handoff. Create, bootstrap,
schema changes and membership-changing Recompute set the bound to the new
DataVersion. Flush inherits the previous bound. Atomic segment-group publication
inherits it for sort, mix, clustering, force-merge and storage-version compaction.
Other sources start a new bound. An absent or zero bound on a legacy snapshot
means its own DataVersion. Placement copies the bound to QueryViewMeta, including
when rebuilding from a retained published View.

## Segment Flush publication binding

Each DataView shard records the collection StreamingVersion of the most recent
Flush that added a newly sealed Segment to that shard. The field is
`required_streaming_version` and starts at zero. The Flush transaction persists
it alongside the Segment's first seal. A Flush on another shard, a manifest
refresh and a compaction preserve the shard's value.

QueryCoord copies this value from the selected DataView shard into QueryViewMeta.
Placement changes and repair of a retained QueryView preserve its original
requirement, even when a newer collection DataView exists.

The recovery-storage integration stores `SegmentInfo.sealed_at_data_version`
in the same transaction as the Segment's first Flush DataView. If binlog writes
exceed the transaction limit, they are written first; the Segment record with
the binding and the DataView stay together in the final transaction.
SaveBinlogPaths returns the original version through Status.ExtraInfo. StreamingNode
stores it in SegmentAssignmentMeta before releasing the Flush message handle.

The binding is immutable. A repeated Flush returns it without republishing
membership, even if other segments advanced the collection version, old DataViews
were GCed, or compaction marked the original Segment Dropped. A concurrent retry
rechecks SegmentInfo while holding the PrepareFlush collection lock. The manager's
unchanged-membership result is a current snapshot, not the first-publication
version; callers must not confuse the two.

Empty Segments are retired without DataView membership. Their response explicitly
identifies retirement, and SN persists a lifecycle tombstone rather than a fake
version. A normal successful commit with no version is a protocol error. The
existing integer `SegmentInfo.data_version` retains its content-update semantics.

The binding survives DataView snapshot GC while SegmentMeta exists. Full QueryView
integration must additionally protect Segment records and objects needed by old
views or unacknowledged publications; this change does not enable that GC protocol.

## Import publication

Coordinator-owned CommitImport callbacks synchronously reconcile the committed
SegmentMeta projection before marking ImportJob Completed. The collection broadcast
resource lock orders commits through this durable publication. Failure leaves the
job Committing and retries idempotently. Load/Refresh owns QueryView Up waiting;
import completion itself is independent of QN readiness. Pending uncommitted
imports constrain W advancement without blocking membership publication; see the
[Transform frontier contract](transform_start_after_timetick.md).

## Async reconciliation

TODO: `Recompute` is a stopgap. It rebuilds the whole snapshot from the
SegmentMeta projection, so every offline mutation (compaction, index build,
etc.) converges by reconstruction instead of being applied directly. Once the
DataCoord offline side (compact/index pipelines) is refactored, those owners
should update the DataView directly through specific DataView events, and this
projection-based reconciliation can be retired.

Compaction (mix/clustering/L0/sort/bump-schema-version), copy completion and
background SegmentMeta updates request asynchronous reconciliation after their
metadata mutation commits by calling
`Manager.Recompute(ctx, collectionID)`. Every committed Manifest-pointer change
also requests reconciliation through
the shared post-publication notification path, including single/batched Manifest
transactions, text/JSON stats, index publication, schema bump and backfill.
This path runs outside metadata/Manifest locks after catalog and memory commit,
and requests DataView recomputation. Metadata-only/no-op reconciliations retain
the same version when the projected snapshot is unchanged.
The queue and its worker live inside the Manager: a non-blocking, per-Collection
deduplicated request (a Collection with a pending request is not queued again),
drained by a single worker that rebuilds the snapshot against the injected
SegmentMeta projection, so multiple pending mutations of one Collection
collapse into one snapshot write. An over-capacity queue drops the request with
a warning. The queue is best-effort - a lost entry (crash, failed recompute,
dropped request) is converged by the recovery rebuild, so the DataView is
eventually consistent with SegmentMeta. The projection is injected at
construction (`NewManager(catalog, project)` / `RecoverManager(..., project)`)
and the worker starts with the manager: it is bounded by the constructor's ctx
for `RecoverManager` and by the process lifetime for `NewManager`.

The projection runs under the Collection lock and reads SegmentMeta plus the
previous committed snapshot supplied by the manager: it is
non-blocking and must not re-enter the Manager. It resolves the loadable
membership, including each Segment's Manifest version parsed from SegmentMeta.
Ordinary Flush retains its existing contract. Compaction admission follows the
frontier rules below. A projection that reports a Manifest version lower than the stored
one is a data-integrity error (monotonicity); zero preserves the stored
version.

## Compaction admission and recovery frontier

A compaction result joins DataView only after sorting has completed when sort
compaction is enabled (external collections remain exempt), and every configured
segment-level IndexID is Finished. Scalar indexes and multiple JSON-path indexes
on one field all participate; collection-/vchannel-level indexes without
per-segment builds (such as the `KV` primary key index) are excluded. Small/no-training
indexes use the scheduler's explicit Finished state; this does not require an
index file when the builder intentionally skips training. A collection without
segment-level indexes has no index prerequisite.

The producer flattens the legacy query-recovery lineage selection before
publishing a snapshot. It selects a complete, non-overlapping frontier, retaining
parents while any replacement output is unready. Dropped parents remain eligible
only when retired by compaction. An unready intermediate may be traversed through
its complete ready ancestry, but cannot itself enter DataView. Thus a Mix output
can continue through Sort without being made query-visible first. M:N replacements
and successive sort branches switch only when their selected frontier covers the
whole input set without ancestor/descendant overlap. Empty outputs retire their
inputs without waiting for nonexistent data or indexes.

The previous committed DataView supplies already-admitted Segment IDs. Those
segments remain admitted when later CreateIndex/DropIndex changes requirements;
publication must not regress to an older ancestor frontier. The same snapshot is
supplied during recovery and schema certification. An unready result with no
complete available ancestor frontier makes projection fail closed, preserving the
last complete DataView rather than publishing partial data or an unready leaf.

Physical compaction can still retire parent SegmentMeta before query admission.
Dropped-segment GC snapshots all retained DataView references once per sweep and
protects both those bases and their descendant metadata: intermediate lineage is
needed to relate current leaves to a retained base. After DataView version GC and
all live references move forward, old bases and their intermediate lineage become
eligible for the existing physical GC checks. This also protects unloaded
collections whose latest DataView still selects parents.

Compaction completion and manifest publication trigger reconciliation. Index
completion without a manifest artifact (including small/no-training builds) and
index removal also trigger it. The whole selected frontier and its Manifest
versions enter one new CompactVersion; there is no per-output publication and no
new persistent compaction publication group.

## Manager API

Mutation APIs on `dataview.Manager`:

```go
OnCreateCollection(ctx, event) (*viewpb.DataVersion, error)
OnBootstrapCollection(ctx, event) (*viewpb.DataVersion, error)
PrepareFlush(ctx, event) (view, commit func(), abort func(), err error)
Recompute(ctx, collectionID) error                       // async request
RecomputeNow(ctx, collectionID, project) (*viewpb.DataVersion, error) // sync
OnDropCollection(ctx, collectionID) (*viewpb.DataVersion, error)
```

The projection and the async worker are wired by the constructors, not by
post-construction calls: `NewManager(catalog, project)` builds a manager
serving synchronous operations plus async reconciliation (worker bounded by
the process lifetime), and `RecoverManager(ctx, catalog, validator, project,
liveCollectionIDs, collectionVChannels)` performs the whole recovery pass in
one call - it loads persisted snapshots, reconciles every recoverable live
Collection against the loadable SegmentMeta projection (SegmentMeta is the
source of truth; a no-op when the snapshot already matches), seeds a first
snapshot through the declared vchannel skeleton for a Collection that predates
DataView management (`collectionVChannels` supplies the declared VChannels),
and starts the worker bounded by ctx.

Access uses:

```go
Latest(ctx, collectionID) (DataViewRef, error)
Get(ctx, collectionID, version) (DataViewRef, error)
```

`DataViewRef.DataView()` and `Version()` return copies. The consumer owns the
reference and must call `Deref()` exactly when it finishes using the snapshot;
`Deref()` is idempotent.

`RecomputeNow` synchronously reconciles the Collection snapshot with the
projection: membership and Manifest versions are rebuilt from scratch (a
materialized view of SegmentMeta), so it absorbs every pending mutation since
the last write - compaction input retirement, output publication, L0 manifest
bumps, import, copy, refresh, truncate and partition drops are all expressed by
the projection's return value. A snapshot whose content is unchanged is not
persisted and the current DataVersion is returned. The async worker runs the
same step; `Recompute` is the non-blocking request form of it.

`Projector` is injected by datacoord and runs while the Collection lock is
held: it reads SegmentMeta under `segMu` (RLock) only, is non-blocking, and
must not call back into the Manager. Violating these obligations is a caller
bug (see the precondition on the type).

`Latest` returns a Ref to the current latest entry and `Get` returns a Ref to
the exact requested version. An unknown Collection, a nil version, or a version
that has already been collected returns `(nil, nil)`.

The coordview interface integration retains each QueryView's exact
`DataViewRef` through Preparing, Ready, Up, Down, Unrecoverable, and Dropping,
and releases it only after the Dropped deletion has been persisted. New views
acquire their reference before preempting existing views; a missing version
returns a retriable system error so the caller can rebuild its plan. Recovered
QueryViews reacquire their persisted DataVersion; a genuinely missing version
enters terminal cleanup. MixCoord initializes DataCoord, then QueryCoord with
this provider, and only starts their background workers after both recoveries
complete. Thus exact references are restored before DataView GC can run.

`Get` and GC marking serialize on the per-Collection mutation lock, which a
flush can hold across persistence. `Deref` decrements the shared reference
count atomically, once per acquired reference. It never waits for a flush or
deletes a version. QueryView consumers still call both operations outside
the shard-manager lock. AddPreparing revalidates manager lifecycle and version
ordering after acquiring the reference.

### View consumer interfaces

The current implementation exposes the following consumer contracts:

- [Broadcaster BARRIER ACK](../wal/broadcast_ack_module.md#coordinator-dataview-pins)
  uses `RecomputeNowWithRef` for each business VChannel and restores the
  checkpointed version through exact `Get` before version GC. The task owns
  the pin until its TOMBSTONE is durable or the coordinator shuts down.

- `qviews.DataViewRefProvider.Get` supplies exact-version references to
  `ShardViewRegistry` through `RecoverShardViewRegistryWithDataViews`. Each
  state machine owns one acquired reference.
- `api.DataViewPublisher.RegisterDataViewListener` synchronously replays existing
  immutable collection objects and publishes subsequent updates without a
  missing-update window. Balancer reads these objects from its resident cache.

The [Balancer Cache implementation](balancer_cache.md) replaces the Balancer's
snapshot-pull path with `RegisterDataViewListener` synchronous publication hooks. At each committed publication, DataViewManager supplies a read-only
Collection object with immutable membership and matching RowNum. The native
projection is materialized once and retained for the latest publication. Each
desired shard also publishes `TotalRows` and `SegmentCount`, so reconciliation
does not rescan segments for these aggregates. Indexes and summaries are built
once per published version, not per reconcile. The obsolete global and scoped
DataViewSnapshot pull APIs have been removed.

The hook covers create/bootstrap, recompute publication, successful flush
commit, recovery footprint initialization, and logical collection drop. Abort
does not publish a prepared DataView. Membership, DataVersion, RowNum, and shard
summaries must belong to one publication; later recovery footprint fills must
replace published read objects even if DataVersion is unchanged. The hook does
not perform I/O or re-enter the manager. Registration and initial replay must
not leave a missing-update window.

Neither native planning snapshots nor cache read objects pin DataVersions.
The exact-version `Get` performed by `AddPreparing` remains the acquisition
point against GC. An old read object may remain readable after GC has collected
its version, but it cannot then be used to create a new QueryView; the caller
must replan. Do not expose mutable reference counters/tombstones through the
cache object or call the copying `DataViewRef.DataView()` on its read path.

`DataViewRef.Stats(segmentID)` exposes the reference's per-version RowNum map.
Stats are immutable after publication and are not persisted. Recovery fills
the latest version from SegmentMeta; retained historical versions may have
unknown stats. Shard statistics combine the contributing retained versions,
preferring the newest known footprint for each segment. An explicit presence
flag distinguishes unknown from a published zero; only unknown values may
fall back to known row statistics retained for planning. In the cache,
the fallback and affected node contributions are maintained at publication,
rather than reconstructed by reconciliation. Fallback values can be reclaimed
when no latest/resident view needs them.

Because DataVersion and DataViewRef are Collection-scoped while QueryView is
Shard-scoped, one Shard can otherwise keep an old complete Collection snapshot
pinned. QueryView generation may coalesce intermediate DataVersions, but every
loaded Shard must eventually converge to the latest Collection DataVersion so
old Collection refs can be released.

## Persistence and recovery

Each version is stored as one complete snapshot under:

```text
coord/dv/{collectionID}/versions/{streaming}/{compact}
```

Every effective commit appends a new immutable key. A new `Latest` observes the
new entry, while `Get` can still acquire any exact retained version. Each
version has its own reference counter and remains protected from GC while a
QueryView holds its Ref.

Recovery scans every snapshot under `coord/dv`, groups them by Collection, and
asks the already-recovered CollectionMeta for a decision. A Created Collection
is recovered; a Creating, Dropping, Dropped, or nonexistent Collection is not
recoverable and all of its DataView keys are deleted. A CollectionMeta lookup
failure or unknown state aborts recovery without speculative cleanup. There is
no separate persisted DataView tombstone; CollectionMeta is the authoritative
lifecycle record.

For a valid Collection, recovery picks the maximum version as latest,
initializes runtime ref counts to zero, and keeps the first of two identical
snapshots under one version. A malformed snapshot (missing DataVersion, invalid
identity, or misaligned segment arrays, including an absent Manifest-version
array for nonempty Segments) or a conflicting second snapshot under one version
is skipped with a warning instead of aborting
recovery, so a single bad key cannot brick the Coordinator. The snapshot is not
deleted automatically: automatic deletion could turn metadata corruption into
silent data loss. The bad key stays in etcd for operator inspection and manual
removal. The recovery barrier keeps external writes closed until recovery
completes.

After recovery, `RecoverManager` reconciles every recovered live Collection
against SegmentMeta inside the constructor: SegmentMeta is
the truth, and the DataView snapshot is rebuilt to match it. This converges any
event missed by the async queue (crash between SegmentMeta commit and drain,
dropped request, failed recompute) and is also the one-time seed for a
Collection created before DataView management existed: the bootstrap passes the
declared VChannels plus the currently loadable Segments (Flushed, non-L0,
visible, with a data footprint) resolved from SegmentMeta, and the subsequent
reconcile keeps it converged. A per-Collection failure is logged and skipped so
one anomalous Collection cannot brick Coordinator startup.

DataCoord retries SegmentMeta loading, Collection detail loading, and DataView
recovery independently. It reads completed index summaries from SegmentMeta
and publishes the recovered metadata only after all phases succeed. `RecoverManager` starts its async worker only after recovery succeeds,
so failed attempts do not retain workers or their metadata snapshots.

The first DataView listing runs concurrently with the earlier phases: no
DataView key can change before `RecoverManager`, because every writer goes
through the manager it builds and the DDL callbacks and RPCs that reach it wait
for the recovery barrier. A failed attempt may have deleted or written keys, so
retries list again. `RecoverManager` runs its per-Collection passes on a
worker pool bounded by `metastore.readConcurrency` and the CPU count, and each
pass completes before the next starts: besides the validation rule below,
every deletion and live-Collection validation completes before reconciliation
persists a snapshot. A failed pass returns the error of the lowest failing
Collection, as a serial pass would.

Recovery validates every discovered Collection against CollectionMeta before
deleting any stale prefix. This prevents a transient validation failure from
causing partial, speculative cleanup.

The combined Coordinator uses one in-process recovery barrier. RootCoord first
recovers CollectionMeta, then DataCoord and QueryCoord recover their metadata;
DataCoord's Collection details are part of this synchronous initialization and
are no longer left to a background reload. MixCoord registers the DataCoord,
QueryCoord, RootCoord, and WAL DDL callbacks only after all three Coordinator
initialization/start phases have completed, and only then transitions to
Healthy. The StreamingCoord broadcaster may discover pending callback work but
cannot replay it during recovery.

The distributed MixCoord constructs the gRPC server and registers its services
before recovery, but delays `grpcServer.Serve` until the same recovery barrier
is ready in both normal and active/standby deployments. A standby therefore
does not expose Coordinator gRPC until it wins election and completes recovery;
its liveness is reported through the process HTTP health endpoint, which treats
StandBy as healthy. Consequently external RPCs cannot enter Coordinator or
StreamingCoord handlers during recovery. In-process Coordinator calls and
Coordinator-owned background loops are unaffected. Normal CollectionMeta and
DataViewManager APIs do not carry or wait on the barrier.

## Garbage collection

`GarbageCollect(collectionID, retainLatest)` deletes DataView snapshots only.
A snapshot is retained if it is latest, among the newest `retainLatest`
versions, or protected by a live `DataViewRef`. Physical Segment deletion is a
separate concern.

`retainLatest` is normalized to at least one. DataCoord runs version GC with
`retainLatest = 1` every `dataCoord.gc.dataViewInterval` (60 seconds by default).
Global and collection-level GC pauses protect physical data. They neither
stop version GC nor wait for an ongoing version sweep. Readers that need a
historical snapshot must hold a `DataViewRef`.

Version GC waits for the collection lock so continuous flushes cannot cause
it to skip every sweep. Under the lock, GC marks selected versions with
in-memory tombstones so `Get` cannot acquire new references. GC then releases
the lock and deletes the oldest eligible versions first. After catalog I/O,
GC waits for the lock again to remove confirmed batches from memory and
advance the retention floor.

A catalog error may mean that the store committed a delete but the reply was
lost. GC stops deleting batches for that collection and keeps unconfirmed
candidates tombstoned until a later sweep confirms their deletion. On restart
the manager recovers the versions present in the catalog.

Dropped-segment GC uses `ReferencedSegmentsNonBlocking` to protect members of
retained snapshots, including tombstoned versions whose keys may still exist.
It defers cleanup for busy collections. `dataViewCompactionProtection` extends
this set along parent-to-child lineage to retain the successor metadata needed
to relate current leaves to retained bases.

Coordinator initialization restores DataCoord/DataViews, then QueryCoord/View
references, before starting their background workers. The dropped-segment sweep
must not run ahead of that recovery ordering. This integration protects segment
membership and lineage; it is not a complete retention protocol for every
historical index build, Manifest revision, schema or Summary object.

During shutdown the broadcaster stops version GC and waits for any running
sweep before releasing its remaining DataView references. Unfinished BARRIER
tasks still need the exact versions recorded in their durable ACKs on restart.
A stalled flush can delay the rest of the sweep and graceful shutdown while
version GC waits for the collection lock.

Dropped-segment GC snapshots each relevant PChannel's durable checkpoint from
StreamingNode catalog once at the start of each sweep. All segments and
VChannels on that PChannel reuse its `WALCheckpoint.time_tick` for the sweep;
the next sweep reads a fresh checkpoint. A missing checkpoint or failed read
retains that PChannel's segments. Historical DataCoord checkpoints and the
potentially newer control checkpoint are not GC frontiers. Removed VChannels
must also satisfy the physical checkpoint gate. Segment commit/DML time must
be at or below this frontier, in addition to retention, compaction-index,
loaded-segment, snapshot, collection-pause and retained-DataView/lineage checks.
These gates are cumulative; satisfying the physical checkpoint alone does not
permit deletion of a protected segment.

Dropping a collection persists the CollectionMeta Dropping state before deleting
all DataView snapshots. Existing Refs remain valid from their in-memory snapshot
until released, while new lookups return no DataView after the manager removes
the Collection state. If the process crashes between the two writes, recovery
recognizes the CollectionMeta tombstone and removes the remaining DataView keys.

### WALSummary retention query

`DataViewRetention(pchannel)` selects the smallest DataVersion still present in
each Collection's version map, including temporary GC tombstones. Since each
shard's F is nondecreasing across DataVersions, this covers all retained
versions. `GetDataViewRetention` returns a map from each matching VChannel to F;
it does not aggregate the map into one minimum. Collections without a published
snapshot contribute no entries. RecoveryStorage keeps those channels protected
by their recovered creation TimeTicks (or zero if unknown).

The proposed rewrite constraint participates in the retained version's F.
Ordinary L0 retirement separately uses the **latest committed** version's F
and durable M. The Summary retention query must never return that Delta
watermark in place of the oldest retained version's F.

SN merges returned entries into its per-VChannel retention map before GC. An
omission never clears a pin. Summary remains a continuous PChannel log: each
chunk's Transform sections are checked against their own frontiers, and the
scan stops at the first blocked chunk. The durable L0 cursor must also cover
each Transform section before retirement.

## Removed responsibilities

The manager no longer owns `SegmentStore`, loadability checks, resident/visible
split, temporary flush snapshots, SegmentMeta-derived delete-frontier
projection, event-driven repair, Balancer policy, Segment reference queries,
or caller-supplied protected-version lists. The event API is reduced to
Create/Bootstrap/PrepareFlush/Recompute/Drop; membership is a materialized view
of SegmentMeta rather than an event-accumulated log. The planned frontier
producer extends this projection with a W/A-based, consistent coverage
calculation; it does not restore the removed unsynchronized SegmentMeta-only
frontier calculation. See [Transform Start-After TimeTick](transform_start_after_timetick.md).

## Native scheduling statistics

The coordinator publication adapter exposes physical `RowNum` and scheduling
`LogicalSize` per Segment. By default, `LogicalSize = RowNum +
queryView.logicalSize.segmentBaseCost` (default 16). The static source
`queryView.logicalSize.source` defaults to `rowCount` and is sampled
once when the DataView manager is constructed, including recovery. For `insertBytes`,
`LogicalSize = ceil(Size / bytesPerUnit) + segmentBaseCost`, where Size comes directly from
`SegmentInfo.Stats.insert_binlog_size` (insert MemorySize bytes). It excludes
stats/delta logs and indexes, and is not compressed file size. The static
`queryView.logicalSize.bytesPerUnit` defaults to `64KB` (65536 bytes)
and is parsed with `GetAsSize`; non-positive or invalid values use 64KB. It is
also fixed at manager initialization. One logical unit represents this size; existing balance thresholds
and the fixed cost remain in logical units. With `insertBytes` and the default
64KB unit, the default base cost of 16 represents 1MiB of extra scheduling weight
per Segment; it is not a measurement of memory overhead.

A nonempty segment without a positive byte size uses `RowNum * bytesPerUnit` as its
estimated bytes, equivalently `RowNum` logical units without multiplying.
An empty zero-size segment therefore pays only the fixed cost. This estimate
is a known footprint, not `LostStats`; the latter still means no published
statistics at all. No Schema estimation or new availability flags are added.
Unsupported source values use `rowCount`. Changing the source does not affect an existing manager, even on subsequent
DataView updates; restart is required. Raw Size is retained alongside RowNum
in the in-memory version statistics so incremental updates can carry members
forward without repeatedly adding the fixed cost. Partition, shard, and collection
publications aggregate physical rows and logical sizes independently. The flush
producer captures the cumulative statistics being committed by that request;
requests without Statistics use the row-based fallback. This adapter does not
traverse binlogs or read object storage to reconstruct missing size.

The DataView manager samples one valid cost for each new snapshot and computes
all members' logical sizes before publication. Incremental flush/change-group
snapshots include carried-over members in this calculation. Atomic transaction
prepare freezes the statistics; changing configuration before commit cannot
change the prepared snapshot's cost. Invalid cost values retain the manager's
last valid sampled value.

Changing cost configuration alone does not trigger a DataView update or balance
pass. A membership/Manifest no-op retains the existing statistics. A schema DDL
publication does advance DataView as defined above. The next DataView update
uses the then-current cost. Previously published native
objects and retained DataViewRefs remain immutable, so historical QueryViews
continue using their own footprint. Different DataVersions may therefore carry
different logical sizes for the same Segment.

Logical size follows the existing in-memory SegmentStats lifecycle; this change
does not extend the persisted DataView protocol. After restart, absent statistics
are initialized from the recovery projection and the current cost, using a new
immutable entry. It does not preserve pre-restart cost estimates on disk.

At native publication, each shard indexes its segments across partitions by descending
logical size, breaking ties by ascending segment ID. The index shares the partition
segment objects and leaves the wire order unchanged. A new native version builds its
own index.

Balancer policy consumes logical sizes exclusively: selected target baselines,
RG demand, shard/collection concentration, fanout, candidate ordering, migration
and loading cost, manual movement, and published-view recovery. QueryView
placement statistics forward the retained DataViewRef's physical and logical
statistics together. A single `LostStats` flag describes absence of the entire
footprint; known zero values do not imply missing statistics. The Balancer never
recalculates the model or reads `segmentBaseCost`.

## Partition statistics and pruning

[Global segment pruning](query/segment_pruning.md) defines immutable DataView
statistics references, SN resource readiness and shared ownership, and per-worker
Plan selections. Scalar and vector clustering pruning run on SN during Phase 1;
QN applies the recorded selection before acquiring execution handles.
