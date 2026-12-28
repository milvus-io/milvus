# Shard View Manager Design

- Feature DRI: @chyezh
- Primary Approver: @czs007
- Independent Approver: @weiliu1031
- Design Review: 2026-07-29

> This document describes the Coord-side management of QueryViews for one shard
> (vchannel) and the shared flush scheduler used to externalize state-machine
> effects across shards.
> Reference: [Distributed Query View Design](README.md),
> [QueryView State Machine](query_view_state_machine.md),
> [view.proto](../../../../pkg/proto/view.proto),
> [ReliableSyncer](../../../../internal/views/coord/coordview/syncer/reliable_syncer.go),
> [CoordQueryViewStateMachine](../../../../internal/views/coord/coordview/state_machine.go),
> [NodeScheduler](../../../../pkg/util/nodescheduler/scheduler.go).

## 1. Overview

The [schema-handoff contract](schema_evolution.md) retains existing published-old
Up views while target-schema views prepare and reach Up. Serving selection and
retirement are schema-aware, but preparation is not split by schema: each shard
on one replica has at most one Preparing or Ready view.

`ShardViewManager` is the in-memory owner of the QueryViews for one shard on one
replica. It is responsible for:

1. Maintaining the active QueryView set, normally following a double/triple
   buffer pattern.
2. Orchestrating `CoordQueryViewStateMachine` instances and cross-view
   interactions such as preemption and Up-then-Down handoff.
3. Creating response and QueryNode-loss callbacks for node synchronization.
4. Publishing per-shard placement statistics.
5. Emitting one immutable shard-scoped dirty event after each state operation.
6. Maintaining ephemeral preparation-failure backoff across replacement Views.

The manager does not perform ETCD or node-sync I/O itself. All managers owned by
one `ShardViewRegistry` share one `DirtyViewFlushScheduler`. The scheduler merges
events by `ShardID`, claims disjoint shard lanes into concurrent batch tasks,
persists QueryView states, and only then dispatches the corresponding node syncs.

### Architecture Position

```text
QueryView lifecycle caller
        │  AddPreparing / RequestRelease
        ▼
 ShardViewRegistry
        │ owns
        ├──────────────► ShardViewManager per shard
        │                        │
        │                        │ Submit(DirtyViewEvent)
        │                        ▼
        └──────────────► DirtyViewFlushScheduler
                                  │ keyed batching by ShardID
                                  │ Submit multiple batch tasks
                                  ▼
                            NodeScheduler
                                  │
                    ┌─────────────┴─────────────┐
                    ▼                           ▼
             QueryViewCatalog            ReliableSyncer
               ETCD persist              SyncQueryView RPC
                                                │
                                                ▼
                                    ShardViewManager callbacks
```

### Design Principles

- **In-memory state owner**: `ShardViewManager` performs state transitions and
  maintains fast pointers and statistics, but does not block on external I/O.
- **Keyed shared batching**: One task can contain multiple shards, multiple tasks
  can run concurrently, and one `ShardID` never appears in two running tasks.
- **Write-ahead ordering**: Every flush batch completes `SaveQueryViews` before
  calling `SyncViews`.
- **Latest-state coalescing**: Unflushed persist and sync effects are replaced
  independently by newer transitions, allowing the state machine to fast-forward
  without queuing every intermediate state.
- **Callback-driven**: `ReliableSyncer` delivers node responses and QueryNode-loss
  notifications through callbacks registered by the manager.
- **Node-level scheduling**: QueryView flush tasks reuse the common
  `NodeScheduler`; the QueryView package owns no dedicated worker goroutine.
- **Ordered non-blocking submission**: A manager consumes pending effects and
  submits the immutable event while holding `m.mu`, so event enqueue order
  matches state-transition order. `Submit` only merges and enqueues work; ETCD,
  RPC, task execution, and manager callbacks remain outside `m.mu`.

## 2. Components and Dependencies

### 2.1 ShardViewRegistry

`ShardViewRegistry` owns all `ShardViewManager` instances and exactly one
`DirtyViewFlushScheduler`. Recovery opens one explicit Begin/Commit batch,
reconstructs every manager, commits all emitted recovery events, and waits for
the resulting keyed tasks before returning.

The Registry also maintains resident-shard reverse indexes by collection and by
currently placed QueryNode. These indexes support scoped management snapshots.
An empty manager remains resident so later QueryViews for the same replica and
shard continue using the same manager lifecycle. After `RequestRelease`, once
the last QueryView completes durable removal, the released manager is removed
together with its stats and reverse-index entries. An already-empty manager is
removed immediately by `RequestRelease`. A failed first `AddPreparing` also
retires and removes its still-empty manager. Retirement is committed under
`m.mu` before the registry callback; a previously returned manager pointer
cannot accept new work after retirement. Balancer retries through `Ensure`.

`Close` closes the flush scheduler before the QueryView runtime closes the
underlying `ReliableSyncer`.

### 2.2 QueryViewCatalog

The ETCD persistence layer is implemented in
`internal/metastore/kv/queryview/kv_catalog.go`.

Persisted key format:

- `coord/qv/{collectionID}/{replicaID}/{vchannelIndex}/{streamingVersion}/{compactVersion}/{queryVersion}`

The collection and canonical vchannel index reconstruct shard identity while
the version tuple keeps multiple in-flight views distinct. Recovery validates
the key identity against the persisted proto and reports corruption as a data
integrity error.

### 2.3 ReliableSyncer

`ReliableSyncer` provides resumable delivery from Coord to StreamingNode and
QueryNode.

Properties used by this design:

- `SyncGroup.ViewsByNode` groups syncs by `WorkNodeKey`.
- Each `SyncView` carries `OnSyncResponse` and, for QueryNode targets,
  `OnQueryNodeLost`.
- A newer sync for the same QueryView and node replaces the older pending sync
  and its callbacks.
- `SyncViews` returns after the views have been accepted by the reliable syncer.

### 2.4 CoordQueryViewStateMachine

The per-view state machine owns the latest pending external effect:

```go
type queryViewFlush struct {
    Persist *viewpb.QueryViewOfShard
    Sync    []qviews.QueryViewAtWorkNode
}
```

`Persist` and `Sync` have replace semantics. `ConsumeFlush` atomically drains
both values. This is distinct from the reliable syncer's own pending map: the
state-machine pending value represents effects not yet handed to the external
systems, while the syncer pending map represents accepted but not yet
acknowledged RPC work.

### 2.5 DirtyViewFlushScheduler

The Registry-level scheduler owns:

- Pending immutable events merged by `ShardID` and versioned QueryView key.
- The set of inflight `ShardID` lanes.
- Explicit Begin/Commit-held shard lanes.
- Multiple queued or running one-shot batch tasks.
- Batch sizing using `MetaStoreCfg.MaxEtcdTxnNum`.
- Persist-before-sync execution.
- Lifecycle cancellation and explicit waiting for recovery and tests.

Every task runs through the global `NodeScheduler`. A task claims only shard
lanes that are not already inflight. New work for an inflight shard stays pending
until that task finishes; work for an unrelated shard may immediately enter a
different task.

## 3. Interfaces

Managers are constructed only by `ShardViewRegistry`:

```go
func newShardViewManager(
    ctx context.Context,
    shardID qviews.ShardID,
    eventSubmitter dirtyViewEventSubmitter,
    recoveredViews []*viewpb.QueryViewOfShard,
) *ShardViewManager
```

External lifecycle operations remain:

```go
func (m *ShardViewManager) AddPreparing(
    ctx context.Context,
    builder *qviews.QueryViewAtCoordBuilder,
) error

func (m *ShardViewManager) RequestRelease(ctx context.Context) error
```

`AddPreparing` assigns QueryVersion automatically, rejects DataVersion rollback,
and preempts an existing Preparing or Ready view. `RequestRelease` starts the
normal teardown of all views in the shard. Both methods mutate state under
`m.mu`, atomically consume the resulting effects into one `dirtyViewEvent`,
submit that event to the Scheduler, and then release the lock.

`AddPublishedRecovery` may re-place only the greatest resident QueryView, with
its exact DataVersion, SchemaVersion and LoadInfoVersion. It uses the same
DataVersion rollback check as ordinary preparation, before and after acquiring
external references. A newer target view, including an Unrecoverable one,
prevents recovery of an older published view. A new preparation preempts the
previous Preparing/Ready regardless of schema. Balancer uses the retained
published base only while it remains the latest view and target data is pending;
after target preparation starts, ordinary planning recovers the target.

The latest Unrecoverable view remains until its replacement is registered or the
shard is explicitly released. Even a delayed older Up report must not clean it
up. Replacement registration and old-view cleanup share the manager lock and
dirty event; persistence completes before cleanup is sent to workers. This
retained metadata carries the version boundary without a separate watermark.
When an optional migration fails and the serving layout remains preferred,
Balancer registers a successor with that layout (also when optimization is
disabled). This completes the ordinary cleanup handover without discarding
the latest QueryVersion boundary. `ShardStats.HasUnrecoverable` records this
pending lifecycle work independently of retained capacity-failure history.

## 4. Internal Flow

### 4.1 State Transition and Event Submission

Every state-changing entry point follows the same pattern:

1. Acquire `m.mu`.
2. Apply the state-machine input.
3. Run `processStateMachine` for each changed state machine. It consumes that
   state machine's `ConsumeFlush` result into manager-local pending slices and
   updates `preparingView`, `upView`, and cascading Up-then-Down state.
4. Move the accumulated effects into one immutable shard-scoped event with
   persistence, node-sync, and post-persist callback information.
5. While holding `m.mu`, split out any Ready promotion as described below
   and submit the remaining effects to `DirtyViewFlushScheduler` immediately.
6. Release `m.mu`.

The same pattern is used by `AddPreparing`, `RequestRelease`,
`OnSyncResponse`, and `OnQueryNodeLost`. The Scheduler never calls back into a
manager to scan its state.

### 4.2 processStateMachine

`processStateMachine` consumes the current state machine's pending external
effects and handles its in-memory cross-view effects:

- **Preparing/Ready**: Update `preparingView`.
- **Up**: Clear `preparingView` when applicable and retire only lower-version
  Up views with the same SchemaVersion. Refresh the newest-Up pointer without
  using that pointer as a substitute for exact-schema readiness. A different
  schema's Up coverage remains until its read generation is durably superseded.
- **Down**: Clear `upView` when applicable.
- **Unrecoverable**: Clear the fast pointers and remain stable until
  `AddPreparing` or `RequestRelease` advances the view to Dropping.
- **Dropping**: Wait for node callbacks.
- **Dropped**: Move the final ETCD deletion effect into the pending persist
  slice and register a post-persist callback. The state machine remains
  resident until that callback runs after persistence succeeds.

Effects are consumed only from state machines explicitly processed by the
current operation. Untouched resident views are not scanned.

### 4.3 Emitting One Shard Event

`consumeDirtyEventLocked` transfers the current operation's manager-local
pending effects:

1. Acquire `m.mu`.
2. Reuse the persist effects accumulated by `processStateMachine`.
3. Convert accumulated node targets into `syncer.SyncView` values with the
   correct callbacks.
4. Attach callbacks that remove Dropped state machines only after their final
   persistence succeeds.
5. Move the pending effects into one immutable `dirtyViewEvent` keyed by the
   manager's `ShardID`.
6. Clear the manager fields without retaining or reusing the event's backing
   arrays.

No Catalog or ReliableSyncer call is performed while `m.mu` is held.

#### Bounded replica promotion

The registry's in-memory `CohortPromotionBarrier` can defer just the SN
`Sync(Up)` emitted in Ready. Persistence, other syncs, post-persist callbacks
and the shard's backoff continue on the ordinary lane. A promotion cannot
overwrite that lane's deadline. Recovery never reconstructs a wait.

The Balancer publishes the retained active ReplicaIDs and load configuration
generation, excluding suspended replicas. At first Ready, peers are overlapping
preparations for the same VChannel, SchemaVersion, LoadInfoVersion and
DataVersion. Manual moves, missing peers, missing layouts and shards without
provably healthy old Up coverage bypass the wait. Timeouts are sampled at
preparation. `queryView.cohortPromoteTimeout` defaults to 500ms.
`queryView.nonEquivalentCohortPromoteTimeout` defaults to 2s for schema
or load changes and old data below the effective handoff minimum. Zero
disables the corresponding wait. The shortest participating budget bounds
the group from first Ready. Each VChannel has at most one waiting group.
Duplicate reports cannot renew the deadline. Late members of a released
group bypass the wait until a new preparation is accepted.

Preemption, failure, release, schema publication, manager retirement, node
loss and membership changes cancel invalid tickets and release valid peers.
An offline or stopping target QN invalidates its ticket synchronously. Loss
of old coverage alone releases the replacement. The barrier serializes
manager generation, view key and event sequence validation with enqueue.
The lock order is manager or publication writer, barrier, then scheduler.
Node-loss cleanup enters managers separately after invalidation.

All-ready, timeout and disruption use a short scheduler batch around enqueue.
Inflight lanes, backoff, packing and the syncer's 16-view chunks can split
delivery across RPCs. The guarantee is bounded, best-effort release.
`milvus_qv_cohort_barrier_wait_ms` records waits by reason (`all_ready`,
`timeout`, `disrupted`, `bypassed`). Ready state age includes this wait.
DDL and Refresh still require confirmed Up coverage across configured replicas.

### 4.4 Keyed Concurrent Batch Flush

The scheduler merges pending events per `ShardID`. Persist effects are latest-win
per versioned QueryView key; sync effects are latest-win per QueryView key and
WorkNode key. It packs ready, non-inflight shard lanes according to the configured
maximum ETCD transaction operation count.

Each ready shard has one indexed heap entry. The highest signed preparation
priority among its pending Preparing, Ready or Up effects determines its rank.
Sync-only recovery and promotion count. Terminal persists supersede older syncs
of the same View for scoring. Cleanup alone uses priority zero. Merging effects
may raise or lower a shard's rank while each QueryView keeps its original score.
Equal scores use FIFO by readiness; every eight priority selections, the oldest
ready shard gets a turn. Delayed, held and inflight shards are ineligible.
Flush tasks select shards when they start executing. If the next shard will
not fit in a nonempty batch, it stays ready for the next selection.

For each claimed batch the scheduler performs:

1. Flatten all `persists` and persist them. An oversized single-shard batch is
   sorted by ascending view version and split into transactions bounded by
   `maxTxnOps`, preserving a recoverable prefix if shutdown interrupts a chunk.
2. After persistence succeeds, run the batch's post-persist callbacks, including
   durable removal of Dropped state machines.
3. Group every `syncer.SyncView` by
   `WorkNodeKey`.
4. Call `syncer.SyncViews` once for the grouped node syncs.

The ordering is local to each packed batch: all included QueryView states are
persisted before any included node sync is dispatched. Different tasks contain
disjoint shard lanes and may execute concurrently.

If new work for an inflight shard arrives during I/O, it remains pending until
the task completes and is then eligible for a successor task. Unrelated shard
work can be claimed by another task immediately.

`Begin()` opens an explicit batching window without stopping existing tasks.
Events submitted within nested windows are held from new dispatch. The outermost
idempotent `Commit()` releases the held lanes and fans them out into as many
disjoint batch tasks as the configured batch size requires.

### 4.5 Sync Routing

The target state determines routing:

| Sync State | Route To |
|---|---|
| Preparing | SN + all QNs |
| Up | SN only |
| Down | SN only |
| Dropped | SN + all QNs |

### 4.6 Callback Model

Each accepted sync registers callbacks:

- **OnSyncResponse**: Looks up the state machine by version, applies
  `OnNodeStateReported`, processes in-memory cascading effects, publishes stats,
  submits the resulting shard event, and unlocks. It returns whether the current
  node-targeted sync has completed.
- **OnQueryNodeLost**: Registered only for QueryNode targets. It applies
  `OnQueryNodeLost`, processes the resulting state, publishes stats, submits
  the resulting shard event, and unlocks.
  In Preparing this makes the view Unrecoverable;
  in Dropping it treats the lost QueryNode cleanup as complete. The resulting
  shard event is submitted before unlocking to preserve transition order.

Callbacks for an already removed view stop tracking without creating new work.

The `milvus_qv_view_state_max_age_seconds` metric measures time since the last
state transition or resource progress, rather than total time in a state.
While Preparing, an increase in a QueryNode's cumulative ready-segment count
or a node reaching Ready advances progress. While Dropping, a node confirming
Dropped advances cleanup. Compare each report with that same node's previously
accepted report; percentages from different nodes are not comparable. Duplicate
reports, including replay after reconnect, do not renew the timer. A node that
loses resources and later prepares them again can make fresh progress relative
to its latest accepted report. This does not impose a total loading deadline.

The manager attaches this progress decision to its observer event before
replacing the node's previous report. The observer updates readiness buckets on
every report, but renews the timer and oldest-view candidate only on progress or
a view-state transition. Worker-side newly-ready segment callbacks carry deltas,
so any nonempty callback represents progress under that callback contract.

### 4.7 AddPreparing

The implemented [balancing policy](balancer_scoring.md#5-target-load-residency-and-reuse)
adds per-view target contributions and protected partial-resource reuse to this
existing lifecycle. Failed target invalidation must not discard ready segments
or release their references. New target acceptance must publish synchronously;
the replacement's node-side Acquire must protect shared references before old
teardown can unload them. ShardStats now publishes per-view assignments/rows and individual ready-resource
evidence separately from merged segment statistics. Concrete node-side sharing
remains an injected resource-manager contract.

`ShardStats.FailedResources` is derived only from explicitly reported
`QueryViewOfQueryNode.failed_segments` with a known capacity or
unsupported-capability reason, on QNs reporting Unrecoverable. The manager checks the Segment against that QN's View
assignment and retains the exact loading identity and latest failed View version.
It must not infer failure from missing readiness: other QNs and unreported
siblings may still succeed. Generic/legacy Unrecoverable reports and unknown
future reasons retain the lifecycle transition without creating a capacity
penalty. Failure snapshots are copied before publication and retained across
replacement cleanup; new loading identities or a newer successful Up clear them.
An absent failure snapshot stays nil; publication does not allocate an empty
failure map. The map is created only when an explicit capacity or capability
failure fact is accepted.
Allocation reads the failure snapshot and loading identity once per mandatory
shard from its pinned collection. Segment/candidate loops use value lookups,
without channel parsing or version-pointer allocations. Optional optimization
uses the same failure evidence when evaluating new loading destinations.

1. Under the manager lock, reject a released/closed manager or a DataVersion
   older than any resident view.
2. Unlock, build the view, and acquire its exact DataView reference. Acquisition
   may wait for a collection mutation that is performing I/O; manager reads,
   node callbacks and release must remain available during that wait.
3. Re-lock and revalidate lifecycle and DataVersion, then check cancellation.
   A rejected acquisition releases its reference after unlocking. A failed
   first preparation retires the manager only if it is still empty.
4. Assign `max(QueryVersion for the same DataVersion) + 1`, or 1 for a new
   DataVersion, using the current state after acquisition.
5. Preempt an existing Preparing/Ready view and advance Unrecoverable views to
   Dropping. Register the replacement and collect both effects in one event.
6. Update pointers and stats, submit the event under the lock, then unlock.

### 4.8 Preparation publication backoff

`AddPreparing` still accepts the target synchronously: it validates the request,
retains the exact DataView and LoadInfo references, allocates QueryVersion,
updates the in-memory state and publishes Preparing statistics. It does not
sleep or return a retry error because of backoff. Balancer can observe the
in-flight target immediately and does not need a separate failure counter.

Each ShardViewManager owns an in-memory preparation backoff under `m.mu`:
last failed View version, current retry interval, and earliest publication time.
An actual worker report that transitions Preparing/Ready to Unrecoverable
advances the interval from 100 ms exponentially up to 5 s. Duplicate reports,
older failed versions, administrative preemption and Release do not count.
Accepting a replacement, advancing DataVersion, or reporting partial readiness
does not reset the history. A succeeding View newer than the last failure
reaching Up resets it; an older published-schema View reaching Up does not.
Manager removal discards the history, and recovery starts without a persisted
backoff record. No wire or catalog fields are added.

While a preparation exists, dirty events carry the manager's publication
`notBefore`. Pending-event merging uses the latest event's deadline, not the
maximum deadline. Explicit Release clears it. A QueryNode-loss callback affecting
preparation, replacement of a Preparing target with a different QN set, and
published-schema evacuation of a Preparing, Ready or Up view also clear the
deadline without erasing failure history. Published-schema retries after a
reported Unrecoverable preparation keep the deadline even when switching QNs.

DirtyViewFlushScheduler keeps a future-dated shard lane pending and schedules
one cancellable wake task for it. The wake task returns
`nodescheduler.DelayUntil(notBefore)` until due, then enables ordinary batch
claiming. Newer events can replace/cancel that wake task. The delayed lane owns
no worker and cannot block other ready shards. The replacement's Preparing and
its associated old-view cleanup remain in the same lane; the scheduler never
releases old resources ahead of that replacement merely to implement backoff.
The existing persist-before-sync sequence and per-shard serialization remain.
Flush includes delayed lanes; Close cancels and waits for wake tasks as well as
ordinary flush tasks. Unrecoverable persistence/sync failures retain the existing
fatal-error contract; they are not converted into retryable scheduling delays.

NodeScheduler keeps runnable tasks in FIFO order and delayed tasks in a min-heap
ordered by requested deadline (FIFO for equal deadlines). A single reusable timer
promotes due tasks to the runnable queue. Insert/remove costs O(log N), and queued
cancellation removes its entry directly using the stored heap index. Workers do
not scan delayed tasks or sleep waiting for them. A running task remains owned
until Execute returns, even when cancelled. Wrapped deadline errors retain their
deadline; existing bare/marked `ErrDelay` callers retain the 100 ms default.

### 4.9 RequestRelease

- Mark the manager as explicitly released. Ordinary QueryView cleanup does not
  make an empty manager eligible for registry removal.
- Preparing or Ready views enter Unrecoverable.
- Up views enter Down.
- All Unrecoverable views advance to Dropping.
- The manager publishes the new stats, emits and submits one shard event, then
  unlocks.
- If the manager is already empty, notify the registry after unlocking so it
  can remove this released manager immediately.

Cleanup continues asynchronously through reliable node callbacks.

## 5. Recovery and Shutdown

During recovery, persisted views are grouped by `ShardID` and reconstructed as
state machines. Recovered Preparing and Down views create pending sync effects.
Before committing the Begin/Commit window, the Registry installs manager
observers and builds its collection/node indexes, so immediate recovery
callbacks cannot be lost. It then waits for the Scheduler to become idle before
recovery completes. Recovered Unrecoverable views with valid DataView references
remain retained until replacement or explicit release; only views whose exact
DataView is missing start terminal cleanup. Recovery failure first cancels and
waits for flush work, then disables late manager callbacks and releases refs
by detaching ownership under each manager lock and calling `Deref` after
unlocking. Normal durable removal uses the same detach-then-release pattern.
The provider's `Deref` may wait on a collection mutation, so it must not run
while holding the shard-manager lock. Registry removal and stats publication
complete before that wait; the extra reference only delays DataView GC.

On shutdown, the owner closes the Registry and its flush scheduler, then closes
`ReliableSyncer`. This prevents a flush task
from submitting new sync work after the syncer has closed.

## 6. Thread Safety

The [Balancer Cache implementation](balancer_cache.md) uses
`RegisterPublicationListener` for synchronous actual-state publication. At the
manager's in-memory commit, its hook publishes immutable shard state and node
contributions before returning. Registry initialization and final removal also
publish, with source replay/readiness and manager-instance checks. The hook
performs only in-memory cache updates and dirty-key notification, never I/O or
re-entry into a manager. This publication does not wait for the separate
persist-before-sync scheduler and does not change QueryView transitions.

Cache readers retain immutable objects without manager locks. Node totals and
their contribution indexes are maintained on publication, so Balancer no
longer aggregates all placements while constructing a planning snapshot.
The adapter shares the existing immutable `statsLocked()` result; it does not eliminate the cost of that full statistics rebuild.
Incremental statistics publication remains a separate optimization.

- `ShardViewManager.mu` protects its state machines, fast pointers, and atomic
  event creation.
- `DirtyViewFlushScheduler.mu` protects pending events, inflight and held shard
  lanes, queued task accounting, and closed state.
- No ETCD, RPC, task execution, or re-entrant callback runs while a manager lock
  is held. In-memory statistics/cache publication hooks may run under that
  lock; they follow the upstream-to-cache lock order and never call upstream.
- No Catalog or ReliableSyncer I/O runs while the Scheduler lock is held.
- The shared `NodeScheduler` queue is unbounded and non-blocking, so submitting
  an event does not wait for a batch task to execute.

## 7. Invariants

1. **Preemption**: At most one non-draining Preparing or Ready view exists per
   shard.
2. **Max Views**: The total active-view limit is still a separate TODO; a
   preempted draining view may temporarily coexist with its replacement.
3. **DataVersion Rollback Prevention**: A new Preparing view cannot have a lower
   DataVersion than any resident view.
4. **QueryVersion Assignment**: QueryVersion is one greater than the maximum for
   the same DataVersion, or 1 for a new DataVersion.
5. **Write-Ahead Persistence**: A packed flush persists every included state
   before dispatching any included node sync.
6. **Latest-State Coalescing**: Multiple unflushed transitions may skip
   intermediate external states, but retain the latest pending persist and sync
   effects independently.
7. **Dirty-State Preservation**: Work created for an inflight shard is processed
   by a successor task after that shard lane is released.
8. **Up-then-Down**: A new Up view replaces older Up views of the same schema.
   Across schemas, `PublishSchema` retires earlier generations only after durable
   read-schema publication. Delayed Up reports obey the published schema fence;
   an older report cannot displace a greater same-schema Up version.
9. **Deferred Dropping**: Unrecoverable remains stable until replacement or
   release logic advances it to Dropping.
10. **Dropped Persistence**: A Dropped state machine is removed only after its
    final ETCD deletion has been persisted successfully.
11. **Shard-Lane Serialization**: Old and new QueryView versions of one
    `ShardID` cannot be flushed by concurrent tasks.
12. **Cross-Shard Parallelism**: Different `ShardID` lanes may execute in
    different NodeScheduler tasks concurrently.
13. **Registry Cleanup**: Explicit `RequestRelease`, failed first preparation
    of an empty manager, or terminal recovery of exclusively missing DataViews
    makes a manager eligible for registry removal. After the released manager's last QueryView completes
    durable removal, the registry removes that exact empty manager, its stats,
    and its collection/node reverse-index entries. The manager owns the release
    and emptiness preconditions; the registry only rechecks manager identity
    before deletion.

An explicit collection Release also discards the registry's cached public schema
version. Managers created during the next Load inherit the public version read
from RootCoord for that load. Schema publication and Release order their cache
updates under the registry lock, including when Release finds no resident shards.

## 8. Package Location

```text
internal/views/coord/coordview/
    dirty_view_flush_scheduler.go       # Keyed event aggregation and batch tasks
    dirty_view_flush_scheduler_test.go  # Begin/Commit, batching, lane concurrency
    shard_view_registry.go        # Registry and scheduler lifecycle owner
    shard_view_manager.go         # Per-shard in-memory orchestration
    state_machine.go              # Per-view lifecycle and pending effects
    syncer/reliable_syncer.go     # Reliable node delivery
    shard_view_manager_test.go    # Manager lifecycle tests
```

### Failure and construction contracts

Non-shutdown flush errors are fatal: effects have already been consumed and
must not be silently dropped. The scheduler fails loudly so recovery rebuilds
from durable metadata. Expected task-context cancellation during shutdown is
allowed. Ordinary transient catalog write failures retry in ReliableWriteMetaKv.

The original `RecoverShardViewRegistry` entry point remains available for the
standalone lifecycle without DataView reference ownership. Integrated runtimes
must call `RecoverShardViewRegistryWithDataViews` with a non-nil provider before
enabling DataView GC. State-machine constructors similarly retain the original
API and expose explicit `WithRef` variants for reference-owning managers.

## Manual preparation completion

A tracked manual preparation names the exact source QueryView version and binds
an operation-local completion before emitting its first effects. The source must
still be the current planning target at both admission checks. The completion is
resolved once on Up or unsuccessful preparation (including preemption/release).
Later Down, removal, or a newer Up cannot overwrite that result. Failed recovery
shutdown also wakes pending observers. Waiting does not hold manager/reconcile
locks and cancellation does not change the view lifecycle. This is an in-memory
observation handle, not a persisted management job or a new lifecycle state.

### State snapshot ownership

State-machine construction takes ownership of the complete QueryView definition;
callers and `View()` readers must treat its placement payload as immutable.
Metadata-only persistence snapshots allocate a fresh outer protobuf and clone
Meta (including Version and Control), while sharing the immutable QueryNode and
StreamingNode payloads. Later state transitions and control upgrades cannot
change an earlier queued snapshot. Unknown outer wire fields are preserved.

The flush scheduler only retains and reads these snapshots. Catalog
`marshalForPersistence` clones before removing transport-only fields. Sync view
constructors and `IntoProto()` retain their independent deep-copy boundaries;
mutable transport data never aliases the state machine's placement. DataView and
LoadInfo reference acquisition/release timing is unchanged.
