# QueryViewHandler Design

- Feature DRI: @chyezh
- Primary Approver: @czs007
- Independent Approver: @weiliu1031
- Design Review: 2026-07-29

> Work-node side components that receive Coord-pushed query views and report state changes back.
> Counterpart to the Coord-side [Syncer](syncer.md).

## 1. Architecture

### Components

- **Coord (ReliableSyncer)**: Pushes query view states to work nodes via gRPC bidirectional stream. Receives state reports back.
- **ViewSyncServer**: Per-stream gRPC handler. Bridges transport and QueryViewHandler. SN/QN share the same implementation. Receives `SyncRequest` from Coord, calls `handler.ApplyViews`, collects reports via `pendingReports`, sends `SyncResponse` back.
- **QueryViewHandler**: Per-node singleton. SN and QN each provide their own implementation. Manages SM instances across shards. Outlives individual gRPC streams.
- **ShardView**: Per-shard internal component. Holds SM instances under a shard-level mutex. Routes Coord pushes and async callbacks to the correct SM.
- **pendingReports**: Per-stream internal buffer. Deduplicates reports by QueryViewKey (last-writer-wins). Bridges async `OnReport` callbacks to the send loop.
- **SegmentManager** (QN) / **ResourceManager** (SN): External dependencies injected via constructor. Drive SM progress through async callbacks.
- **Catalog** (SN only): Persistence interface for crash recovery.

### Data Flow

1. Coord sends `SyncRequest` → ViewSyncServer recv loop.
2. ViewSyncServer converts protos to `ApplyView` (each with `OnReport` callback → `pendingReports.Update`), calls `handler.ApplyViews`.
3. QueryViewHandler routes views to the appropriate ShardView by ShardID.
4. ShardView creates/drives SM instances, invokes Acquire/Release on external deps.
5. External deps call back asynchronously (OnReady, OnDropped, etc.) → ShardView drives SM → SM produces report → `OnReport` callback → `pendingReports.Update`.
6. ViewSyncServer send loop drains `pendingReports` → `stream.Send(SyncResponse)` → Coord.

### Key Invariants

- **Report path unity**: All reports (immediate and asynchronous) flow through the same `OnReport → pendingReports → send loop → stream.Send` path.
- **Callback replacement**: When a stream reconnects and Coord re-pushes, `ApplyViews` replaces old `OnReport` callbacks with new ones. Old callbacks write to a stopped `pendingReports` — silently ignored, no panic.
- **Shard-granularity locking**: Outer mutex protects the shard map; per-shard mutex serializes SM operations. Views on different shards can be applied concurrently.
- **Reachable shard ownership**: An empty shard marks itself detached before
  invoking its callback. The handler deletes only the identical map instance,
  and retries a batch rejected by a detached shard on the current replacement.

## 2. ViewSyncServer

Implements the gRPC `SyncQueryView` bidirectional streaming RPC. Per-stream — created when a stream is established, destroyed when the stream ends.

### recv loop (main goroutine)

1. Receive `SyncRequest` from Coord.
2. `SyncQueryViewsRequest`: convert protos to `ApplyView` (each with `OnReport` → `pendingReports.Update`), call `handler.ApplyViews`.
3. `SyncCloseRequest`: enqueue close signal via `pendingReports.SetCloseResponse()`, return.

### send loop (background goroutine, sole caller of `stream.Send`)

1. Wait on `pendingReports.Ready()`.
2. Drain all pending reports, batch into `SyncResponse`, send.
3. If close flag is set, send `SyncCloseResponse` and exit.

### Stream Lifecycle

1. **Established**: create `pendingReports`, start send loop, enter recv loop.
2. **Reconnection**: Coord re-pushes all views. `ApplyViews` replaces old callbacks. SMs re-report current state (fast-forward).
3. **Graceful close**: Coord sends close request → send loop drains remaining reports → sends close response → exits.
4. **Stream broken**: recv loop returns error → `pendingReports.Close()` → send loop drains and exits. Old callbacks become stale (no-op on closed `pendingReports`).

## 3. QueryViewHandler

The `QueryViewHandler` interface provides state application and ViewFeedback:

```
ApplyViews(views []ApplyView)
TakeViewFeedback() qviews.ViewFeedbackWindow
ViewFeedbackReady() <-chan struct{}
```

Each `ApplyView` carries a coord-pushed `View` and an `OnReport` callback. All state reports — both immediate (from Coord push handling) and asynchronous (from external dependency callbacks) — are delivered exclusively through `OnReport`.

### SM Lifecycle

- **Auto-create**: Unknown QueryViewKey + Preparing state → new SM + resource acquisition.
- **Auto-destroy**: SM reaches Dropped → entry removed from shard map → `onEmpty` callback removes shard if empty.
- **Empty batches on SN**: after applying a complete batch, a shard with no
  entries also detaches through `onEmpty`. Unknown teardown pushes therefore
  report completion without retaining an empty shard.
- **Callback replacement**: Re-apply of same QueryViewKey replaces `OnReport`. Old callback is never invoked after replacement.
- **Operation idempotency**: Duplicate Coord pushes for the same QueryViewKey
  reuse the existing handler entry and replace its callback. The SM consumes
  the pushed state and external dependencies are invoked only when the SM
  produces a new resource operation.

### Unknown View Handling

When a Coord push arrives for a view not in the handler (e.g., node restarted):

| Pushed State | Behavior |
|---|---|
| Preparing | Create new SM, start resource acquisition |
| Down | Report Dropped immediately: the SN has already lost this teardown view, so Coord can fast-forward cleanup |
| Dropped | Report Dropped immediately (let Coord finish cleanup) |
| Other | Report Unrecoverable (state lost, Coord generates replacement) |

## 4. SN vs QN Differences

| Aspect | QN | SN |
|---|---|---|
| External deps | `SegmentManager` | `ResourceManager`, `Catalog` |
| SM states | Preparing → Ready → Dropping → Dropped | Preparing → Ready → Up → Down → Dropping → Dropped |
| Recovery | None (stateless) | UpRecovering from persisted Up views |
| Persistence | None | Up → save; Down/Dropped → delete |
| ApplyViews ordering | Preparing/Up first, then teardown states | Preparing/Up first, then teardown states |

### 4.1 QN: SegmentManager Interaction

**Normal flow (Preparing → Ready → Dropped):**

1. Coord pushes Preparing → handler creates SM → calls `segMgr.Acquire(OnReady, OnUnrecoverable)`.
2. SegmentManager loads segments asynchronously.
   - **Success**: calls `OnReady(readySegments)` (may be called multiple times for incremental progress) → SM advances Preparing → Ready → report Ready to Coord.
   - **Fatal error**: calls `OnUnrecoverable` for the acquire invocation → SM advances Preparing → Unrecoverable → report Unrecoverable to Coord.
3. Coord pushes Dropped → SM enters Dropping → calls `segMgr.Release(OnDropped)`.
4. SegmentManager waits for this View's segment operations and references to
   finish, then joins destruction of unshared or already-closing segment owners.
   Only then does it call `OnDropped` → SM advances Dropping → Dropped → report
   Dropped to Coord → entry cleaned up. A segment still owned by another View
   may remain; per-field/index/ReadState pruning inside that shared segment is
   not part of this whole-segment completion promise.

All callbacks must be asynchronous (not during Acquire/Release) to avoid deadlocking the shard mutex.
Duplicate QueryViewKey handling is owned by the handler/SM pair, not by
`SegmentManager`.

**QueryNode shutdown:** `QNQueryViewHandler.Close(ctx)` rejects new Preparing
Views and turns existing Preparing Views into Unrecoverable, canceling their
preparation and releasing partial resources early. Ready Views keep serving.
Close waits on every admitted View's Dropped completion, including
Unrecoverable and already-Dropping entries; resource cleanup alone does not
erase an Unrecoverable report before Coord withdraws the View.

The first Close context bounds migration. Its cancellation withdraws remaining
Views locally and starts final drain; a context error is not proof of completed
cleanup. Later Close calls join the same shutdown. On normal migration,
ViewSync stays open through the last Dropped report; final drain closes its
streams and joins SegmentManager callbacks and shared workers. Only successful
Close permits the node to destroy segcore. After `queryNode.migrateDataTimeout`,
a node still waiting for QueryViews or legacy resources checks QueryNode sessions.
A successful lookup with no other non-stopping QueryNode ends migration and
triggers local withdrawal. With an active peer or a failed lookup, the node
continues waiting for coordinated migration up to the graceful-stop deadline.
Once the legacy resources and the QueryView handler have both drained, Stop
cancels and joins any outstanding session lookup before tearing down the node.

### 4.2 SN: ResourceManager + Catalog Interaction

**Normal flow (Preparing → Ready → Up → Down → Dropped):**

1. Coord pushes Preparing → handler creates SM (generates Preparing report immediately) → calls `resMgr.Acquire(OnReady, OnUnrecoverable)`.
2. ResourceManager prepares resources asynchronously. `OnReady` advances Preparing → Ready; `OnUnrecoverable` advances Preparing → Unrecoverable and reports the failure to Coord.
3. Coord pushes Up → SM advances Ready → Up → **persist Up** → report Up to Coord.
4. Coord pushes Down → shard records pending Down → waits for the [serving lease](query_view_lease.md) deadline and active query references → SM advances Up → Down → **persist Down (= delete recovery info)** → report Down to Coord. Duplicate Down pushes replace callbacks without renewing or generating an Up/Down report loop.
5. Coord pushes Dropped → SM enters Dropping → **persist Dropped (= delete recovery info)** → calls `resMgr.Release(OnDropped)`.
6. ResourceManager releases resources asynchronously → calls `OnDropped` → SM advances Dropping → Dropped → report Dropped to Coord → entry cleaned up.

**Persist-before-report invariant**: Persistence is always executed before report. If SN crashes after reporting but before persisting, Coord would believe the state advanced while SN lost it.

The handler persists through
a catalog handle scoped to the PChannel writer term. The catalog retries
transient write failures under the WAL lifecycle context. The state machine
keeps the write pending until it succeeds. If the writer is fenced, repeated
Coord pushes still encounter that fence before reporting the transition or
releasing its resources. Query leases and replica discovery use the same
published Up snapshot, including its schema and topology. A fenced transition
leaves that snapshot in place. An explicit lease preemption still withdraws
admission immediately, and WAL shutdown stops new acquisitions.

**Full-view persistence invariant**: The SN-persisted Up view is the complete
`QueryViewOfShard` pushed by Coord, not just `QueryViewOfStreamingNode`. The
StreamingNode-local resource manager only consumes the SN portion. Retaining
the complete topology keeps recovery metadata self-contained. Phase 1 planning
uses this topology; Phase 2 acquisition needs only metadata and a serving
reference. See [Serving Lease](query_view_lease.md).

SN-local persisted key format:

- `streamingnode-meta/wal/{pchannel}/qv/{collectionID}/{replicaID}/{vchannelIndex}/{streamingVersion}/{compactVersion}/{queryVersion}` — `QueryViewOfShard` proto.

The pchannel is already present in the parent path, so the compact key stores
only the canonical vchannel index plus the QueryView/DataView version tuple.
Recovery validates the reconstructed key identity against the persisted proto.

SN-local persisted key format:

- `streamingnode-meta/wal/{pchannel}/query-view/{collectionID}/{replicaID}/{vchannel}/{streamingVersion}/{compactVersion}/{queryVersion}` — `QueryViewOfShard` proto.

The key keeps the full vchannel name and the QueryView/DataView version tuple so
multiple in-flight views for the same shard do not overwrite each other.

### 4.3 SN: Crash Recovery

SN persists only the Up state. On crash recovery:

1. Load persisted full Up shard views from `Catalog`.
2. Create SMs in UpRecovering state (Coord-visible as Up).
3. Construct each recovered shard, install its identity-checked empty callback,
   and publish it in the handler map.
4. Call the injected `resMgr.Acquire(OnReady, OnUnrecoverable)` for each view.
5. `OnRecoveringDone` drives UpRecovering → Up → report Up (the ResourceManager's
   `OnReady` callback is forwarded to `OnRecoveringDone` on the recovery path).
   `OnUnrecoverable` drives UpRecovering → Unrecoverable locally without
   reporting to Coord and retains persisted recovery metadata until Coord later
   pushes Dropped.

The concrete SN resource preparation path is wired through
`PChannelRecoveryManager` and `VChannelRecoveryModule`: it builds or reuses the
shared QueryRuntime, prepares Growing/BM25 resources, and performs local bounded
TransformLog Delete replay during bootstrap. Every recovered view must pass the
final-commit check and applied-event barrier before recovery completes. See
[SN WAL input view](../wal/streamingnode_vchannel_wal_view.md) for the flow and
[preparation failure ownership](../wal/streamingnode_vchannel_wal_view.md#preparation-failure-ownership)
for the intended Worknode/Coord split and current classification limitations.

### 4.4 SN: handleCoordDropped and Persistence Cleanup

When Coord pushes Dropped, the SM enters Dropping. The persist behavior depends on prior state:

| Prior State | pendingPersist |
|---|---|
| Up, UpRecovering | Delete (persisted recovery info exists) |
| Unrecoverable | Delete (may have entered from UpRecovering, stale recovery info on disk) |
| Preparing, Ready, Down | None (no persisted recovery info) |

If resource preparation drives UpRecovering to Unrecoverable, the state
machine retains persisted Up metadata until Coord's Dropped push; deletion is
deferred to that Dropping transition.

### 4.5 SN: Handoff Release Ownership

Normal Dropping and `CloseForHandoff` share one release record per view entry.
The first path starts `ResourceManager.Release` and owns a completion channel;
subsequent paths only reuse and wait on that channel. Handoff detaches and
clears the shard under its mutex, then waits without the mutex for every
existing release callback. This guarantees one Release invocation per view and
still waits for cleanup already in flight.

WAL opening owns the recovered handler together with the recovery resources.
All cleanup paths, including AlterWAL's explicit FLUSHING-stage close, drain
the handler before closing recovery storage and its task scheduler. Successful
opening transfers both to the serving WAL. A release callback must never be
submitted after its scheduler has closed, nor invoked synchronously under the
calling shard lock.

### 4.6 SN: Phase 1 replica lookup

An explicit replica selects only its own shard. Before Phase 1 resolves a
replica, an UnknownReplicaID request snapshots the matching VChannel shards
and tries to acquire an Up lease, skipping candidates without an Up view.
Acquisition happens outside the handler map lock to preserve the shard-to-handler
lock order used by `onEmpty`. The selected shard still chooses its highest Up
version; this fallback does not implement cross-replica consistency routing.

## 5. Liveness Contracts

The handler's response guarantee depends on external dependencies fulfilling callback obligations:

### SegmentManager (QN)

| Operation | Obligation |
|---|---|
| `Acquire` | For each invocation issued by the SM, must eventually invoke at least one of that invocation's `OnReady` or `OnUnrecoverable` callbacks |
| `Release` | For each invocation issued by the SM, must eventually invoke that invocation's `OnDropped` callback exactly once |

### ResourceManager (SN)

| Operation | Obligation |
|---|---|
| `Acquire` | Must eventually invoke exactly one of `OnReady` or `OnUnrecoverable` |
| `Release` | Must eventually invoke `OnDropped` exactly once |

All callbacks must be asynchronous. Synchronous invocation during Acquire/Release will deadlock the shard mutex.

Violating any contract leaves the corresponding view stuck (Preparing/UpRecovering/Dropping) with no report to Coord.

## 6. Package Organization

| Package | Contents |
|---|---|
| `worknode/handler` | `ApplyView`, `QueryViewHandler` interface, `ViewSyncServer`, `pendingReports` |
| `querynodev2/qnview` | `QNQueryViewHandler`, `QNQueryViewStateMachine`, `SegmentManager` interface |
| `streamingnode/server/wal/snview` | `SNQueryViewHandler`, `SNQueryViewStateMachine`, `StreamingNodeResourceManager` interface, pchannel-bound `metastore.StreamingNodeCataLog` usage |

## 7. Partial Resource Handover

The [Balancer policy](balancer_scoring.md#51-failure-does-not-erase-partial-success)
requires reuse of confirmed successful segments even when their Preparing view
fails. Invalidating a target-load contribution is not a resource Release.

The existing QN state machine retains previously ready segment IDs when it
reports Unrecoverable; Release starts only after Coord requests teardown.
ApplyViews processes new Preparing before old teardown within the same batch.
The resource layer synchronously registers complete View requirements and
resource references before scheduling preparation. Each SegmentResource owns
its physical lifecycle and reconciles all live bindings. Unresolved collection
metadata is a dependency of an existing binding, so shared resources remain
protected while it resolves. See [QueryNode resource preparation](qnview/querynode_queryview_resource_preparation.md).

That implementation must establish the new view's compatible segment references
before releasing the old view's references. Acquire must register references
before returning, or provide an equivalent ordered handover. Loading and
callbacks remain asynchronous. Calling Acquire first is insufficient if it
defers reference registration until after Release can unload the resource.

For A with S1/S2 ready and S3 failed, replacement B can retain S1/S2 on the same
live node and load S3 elsewhere. Shared resources remain held by B when A is
released; resources exclusive to A follow ordinary cleanup. Node loss,
incompatibility, missing readiness, or an already-unprotected release path
prevents guaranteed reuse. A reuse miss must fall back to correct loading.

Verify partial-success failure reports, new-reference-before-old-release
ordering, actual reference retention, cleanup when there is no replacement,
and node loss. Handler call-order tests alone do not establish physical reuse.
No RPC change is required for this handover. Validation blocks replacement
preparation, releases the old View, then completes the dependency and verifies
both protected resource reuse and eventual readiness without another push.

## ViewFeedback

[ViewFeedback](view_feedback.md) lives in the SN handler's private
`viewFeedback` child structure, independently of View state machines. Observe updates
only the current window. The existing send loop takes ownership of its map every
five seconds or at 1024 distinct Shards, then sends batches of up to 256 samples.
Size-triggered takes are at least one second apart within a stream; the send loop
continues processing state and close reports during the wait. Empty windows are
skipped, but taking an empty window still advances its Start; failed windows
are dropped rather than replayed.
QN returns no feedback. State callbacks retain their existing View-key semantics.
