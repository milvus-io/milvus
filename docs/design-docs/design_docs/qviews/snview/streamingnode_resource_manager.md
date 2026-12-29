# StreamingNode Query Resource Design

> StreamingNode-side query runtime ownership for QueryView.

This document defines the PChannel-local recovery manager, the VChannel-level
query runtime, and the reference model used by WAL recovery and the
StreamingNode QueryView state machine.

## 1. Purpose

The agreed [schema-handoff refactor](../schema_evolution.md) separates shared
WAL/data ownership from per-view read-schema resource bindings. Exact historical
schema access and those bindings are pending implementation. All GC changes are
deferred; ordinary runtime handles must still protect executing queries.

StreamingNode query resources are owned by the WAL recovery model:

```text
PChannelRecoveryManager
  -> VChannelRecoveryModule
       -> QueryRuntime
            -> QueryRuntimeModule*
```

`RecoveryStorage` restores WAL state and exposes the recovered
`PChannelRecoveryManager`. It does not publish load callbacks, expose live
observers, or own WALView construction APIs.

`VChannelRecoveryModule` owns one VChannel's `VChannelMeta`, Segment state,
summary-backed Transform subscriptions, DataVersion summaries, query-runtime
references, build task, and
live DML dispatch. Once a runtime is recovered, the module continues consuming
DML and the DataView visible to the runtime only grows while the QueryView is
live.

## 2. Boundaries

| Component | Role | Boundary |
|---|---|---|
| `RecoveryStorage` | Restores PChannel WAL state, manages checkpoints, persists dirty module snapshots, and exposes `VChannelManager()`. | It does not build query runtimes, publish load callbacks, or own live observers. |
| `PChannelRecoveryManager` | Owns all `VChannelRecoveryModule` instances on one PChannel, the vchannel index, the shared build scheduler, and the live-event dispatcher. Implements `snview.StreamingNodeResourceManager`. | It does not own QueryView state transitions. |
| `VChannelRecoveryModule` | Owns one VChannel's metadata, growing segments, TransformLog, DataView recovery, QueryRuntime lifecycle, and DML event dispatch. | It does not coordinate across VChannels except through manager-provided scheduler/dispatcher. |
| `QueryRuntime` | Owns one live-event buffer, initializes resource modules from a WAL input view, drains buffered events in WAL order, and advances DataVersion watermarks. | It does not own QueryView references or WAL module snapshots. |
| `QueryRuntimeModule` | Common lifecycle interface implemented by growing segment runtime, IDF oracle runtime, and future resource modules. | It does not manage QueryView references or runtime scheduling. |
| `QueryViewStateMachine` | Owns QueryView transitions. Calls `Acquire` when a local QueryView starts using StreamingNode resources and `Release` when the QueryView leaves. | It does not build csegments, BM25 resources, TransformLog scanners, or DataView snapshots. |

## 3. Normal Acquire

Resource loading is driven by QueryView state transitions:

```text
QueryViewStateMachine.Acquire(qv)
  -> PChannelRecoveryManager.Acquire
  -> VChannelRecoveryModule registers the QueryView reference
  -> if no runtime exists:
       build WAL input view from QueryView meta + DataView + TransformLog
       create QueryRuntime
       submit build task to the shared scheduler
  -> wait for runtime build
  -> advance QueryRuntime to the oldest referenced DataVersion
  -> invoke OnReady asynchronously
```

`AlterLoadConfig` does not create VChannel-local load state. QueryView metadata
identifies the versioned load info, and the QueryView state machine is the load
trigger.

Standalone completion/failure notifications run in their own goroutines, so
they do not wait for NodeScheduler workers occupied by resource preparation.
They remain asynchronous because callers may hold shard/owner locks that the
callbacks acquire again. Build, readiness and resource cleanup work still use
NodeScheduler; their inline completion callbacks run after the work finishes.
Handoff waits for the existing per-view release completion signals.

## 4. Live DML

After a runtime exists, the owning VChannel module forwards live resource events:

```text
VChannelRecoveryModule.ObserveMessage
  -> update VChannelMeta / Segment state / TransformLog
  -> QueryRuntime.ObserveEvent
  -> ordered ApplyLiveEvent on each QueryRuntimeModule
```

Events observed while the runtime build task is still running are buffered in
the same `QueryRuntime` event buffer. After the runtime becomes ready, the shared
dispatcher drains future events through the same per-runtime serialized path.
The shared pool has `max(1, floor(hardware.GetCPUNum() * ratio))` workers per
PChannel. `streaming.queryView.liveEventDispatchConcurrencyRatioPerPChannel`
sets this ratio, defaults to `0.25`, and dynamically resizes existing pools.
Shrinking lets an executing runtime drain finish before retiring its worker;
queued runtimes remain in the shared queue. Closing a dispatcher unregisters
its configuration watcher and joins its workers. Different
runtimes can drain concurrently; one runtime always applies events serially.
This pool updates SN-local query resources; it does not deliver the remote
TransformLog stream to QueryNodes.

## 5. References

The resource reference model is QueryView-only:

```text
resource refs = queryViewRefs[QueryViewVersion]
```

Rules:

1. `Acquire(QueryView)` creates a QueryView reference.
2. The first successful `Acquire` creates the VChannel singleton `QueryRuntime`
   if one does not already exist.
3. Later `Acquire` calls add references and advance the runtime to the oldest
   referenced DataVersion.
4. `Release(QueryView)` removes the corresponding reference.
5. Resources can be closed only after all QueryView references are gone.
6. Serving leases and segment handles retain resources for in-flight queries;
   dropping a view must not reclaim resources that a query still holds.
7. WAL handoff close drains QueryView references through
   `QueryViewStateMachine.CloseForHandoff` before the manager is closed.

## 6. Crash Recovery

Recovery rebuilds state from WAL metadata and QueryView metadata:

1. `RecoveryStorage` recovers `PChannelRecoveryManager` from VChannel metadata,
   Segment metadata, the WALSummary manifest/index, and WAL replay.
2. `SNQueryViewHandler` recovers persisted QueryView state.
3. Recovered QueryView state machines call `Acquire` for local resources.
4. `VChannelRecoveryModule` builds the WAL input view from QueryView meta and
   its captured Segment state and shared WALSummary reader.
5. After runtime initialization, the module continues consuming DML and
   dispatching live resource events to the runtime.

## 7. Interfaces

```go
type StreamingNodeResourceManager interface {
    Acquire(req AcquireResource)
    Release(req ReleaseResource)
}

type QueryRuntimeModule interface {
    Prepare(ctx context.Context, view walview.VChannelWALView) error
    ApplyLiveEvent(ctx context.Context, event walview.VChannelResourceEvent) error
    Advance(version qviews.DataVersion)
    Close()
}
```

The `walview.VChannelWALView` type remains an internal preparation DTO for
runtime modules. It is not exposed by `RecoveryStorage`.

Both initialization catchup and Ready live drain apply events in WAL order.
If an ALTER requires text analyzers, the runtime applies the preceding
events and barriers before releasing the application lock for preparation.
The growing module loads the required files and constructs native analyzers
for the new schema. A failure leaves the write schema and watermark unchanged.
During live drain, preparation runs outside the dispatcher pool. The runtime
keeps one paused batch and its bounded queue. The dispatcher resumes the paused
batch before taking new events. Repeated preparation failures delay this
channel until preparation succeeds or the runtime closes. Close cancels the
wait and releases any queued binding.

Once application starts, the first error stops the batch, including later
modules, events and barrier callbacks. `Initialize` returns preparation and
application errors so the manager can discard the unpublished runtime. Ready
live application uses `context.Background()` and panics on an application
error because query-visible resources may already have been partially modified.

## Current implementation references

Preparation captures the WAL input view and registers the runtime under the
same VChannel lock, preventing a gap between the snapshot and live events.
GrowingRuntime and IDF runtime are implemented and used by SN query planning
and execution; they are not future wiring. The detailed readiness, visibility
and handle ownership rules are in [VChannel WAL Input View](../../wal/streamingnode_vchannel_wal_view.md)
and [QueryView Leases](../query_view_lease.md).

RecoveryStorage owns one persistence checkpoint. Runtime event buffers and
query visibility watermarks do not introduce a second recovery checkpoint.

## Partition statistics and pruning

[Global segment pruning](../query/segment_pruning.md) defines immutable DataView
statistics references, SN resource readiness and shared ownership, and per-worker
Plan selections. Scalar and vector clustering pruning run on SN during Phase 1;
QN applies the recorded selection before acquiring execution handles.
