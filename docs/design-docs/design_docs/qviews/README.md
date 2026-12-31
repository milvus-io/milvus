# Distributed Query View Design Document

- Feature DRI: @chyezh
- Primary Approver: @czs007
- Independent Approver: @weiliu1031
- Design Review: 2026-07-29

## 1. Background and Motivation

StreamingNode needs to handle all incremental queries in Milvus while managing all data publish/subscribe operations. If the current delegator logic were placed directly on StreamingNode, it would cause the following problems:

1. All Segment Load/Release operations would need to be forwarded through StreamingNode (including Handoff caused by Compaction and other unrelated operations).
2. All Delete data would need to go through StreamingNode for Segment-level Apply.
3. All queries would need to be triggered through StreamingNode, and Shard-level Reduce would need to be executed by StreamingNode.
4. All QueryNode query result traffic would need to be forwarded through StreamingNode.

StreamingNode would become a compute-intensive and IO-intensive global bottleneck node, and scaling out and implementing multiple replicas would be extremely complex.

## 2. Core Architecture Changes

1. **StreamingNode is no longer responsible for Load/Release of SealedSegments**: QueryCoord directly manages all SealedSegment Load/Release operations. StreamingNode only accepts query view update requests from QueryCoord.
2. **QueryCoord is responsible for generating the globally complete distributed query view**.
3. **StreamingNode is no longer responsible for Search/Query logic forwarding**: Proxy uses a two-phase query approach — it generates a query plan on StreamingNode, then sends the query plan to designated QueryNodes to complete the query, and performs all distributed Reduce operations itself.
4. **StreamingNode no longer actively applies incremental delete data**: After LoadSegment, QueryNode proactively subscribes to the corresponding Delete data from StreamingNode and applies Delete data on its own.

The query execution components include [versioned partition statistics and
segment pruning](query/segment_pruning.md), including conservative fallback,
per-worker/subquery selection, and empty-shard MVCC/result normalization.

## 3. Two-Phase Query Process

For the detailed query-path flow, service boundary, client orchestration, and
shard discovery design, see [Query Client Design](query/query_client.md).
For VChannel-scoped replica selection on StreamingNode, see
[Replica Selection](query/replica_discovery.md).
For Proxy-owned node and View exclusions, see
[QueryView Circuit Breaker](query/query_view_circuit_breaker.md).
For node-side Phase 1 planning and Phase 2 execution, see
[Query Plan Node-Side Design](query/query_plan.md) and
[Query Execution Node-Side Design](query/query_execution.md).
The [SQScheduler design](query/sq_scheduler.md) covers Phase 2 RPC admission,
segment concurrency, queue budgets, Search batching and pinned-read lifetime on both workers.

1. **Phase One**: Proxy generates a Shard-level query plan from StreamingNode using an eligible Up QueryView matching the request schema under the handoff policy:
   - Includes MVCC
   - Query optimization (BM25, Segment filtering, etc.)
   - Query view version
2. **Phase Two**: Proxy sends queries to StreamingNode and QueryNode with the query plan:
   - StreamingNode and QueryNode execute query operations using Segments under the corresponding view version
   - Proxy reduces all results and returns them to the user
3. If a node failure or view invalidation occurs during the process, the query is canceled and retried directly.

### Current SN implementation

- **Phase 1:** `GetQueryPlan` acquires an eligible Up view at the exact request
  SchemaVersion, resolves
  query MVCC, performs request/BM25 optimization and selects the plan's workers.
  `GetMVCCTimestamp` exposes primary-WAL query frontiers. See the
  [consistency-level discussion](#13-consistency-implementation-consistency-level)
  for the current routing limits.
- **Phase 2:** `SearchOnView` and `QueryOnView` acquire the explicit Ready or Up version,
  wait for Growing/Transform MVCC, and pin segments selected by DataVersion and
  partition scope. A [call reference](query_view_lease.md) protects the View
  during acquisition. Only Up renews timed retention. Handles retain resources during execution.
- **Execution dependency:** SN and QN share the QueryView framework and the
  segment stages in `internal/views/sqscheduler`. The scheduler dispatches
  ready work to `internal/views/execution` using the segments pinned by each
  worker. Legacy QueryNode tasks also use this package for execution and reduction.
  With `common.interface.zeroCopy` enabled, both SN
  adapters and legacy `LocalSegment` objects use Arrow batch field refill.
  `fetchFieldsAsRecord` pins/unpins LocalSegments locally and borrows SN
  CSegments protected by the outer query task handles. These handles remain held
  through execution and Arrow-to-proto conversion; the adapter does not release them.
  Boost scorers follow the same ownership rule: SN adapters borrow the pinned
  CSegments through asynchronous scoring, while LocalSegments keep their local
  pin/unpin protocol. Both execute the shared segcore scoring implementation.
- **Scope:** retained requery uses `QueryOnView` with the original View, Schema and MVCC.
  Production Proxy routing is wired. See [plan/schema/snapshot contracts](query/query_plan.md).

Key source paths: `internal/streamingnode/server/queryplan/server.go`,
`internal/streamingnode/server/wal/adaptor/query_plan.go`,
`internal/streamingnode/server/wal/snview/query_task_provider.go`,
`internal/streamingnode/server/viewquery/{scheduler,executor,runner}.go`, and
`internal/views/viewquery/server.go`.

For hybrid search, Phase 1 builds independent mutable sub-requests for the
optimizer. Once optimization succeeds, it transfers each temporary request's
placeholder, serialized plan and partition slice back to its sub-request and
clears those fields in the temporary request. No optimizer retains these slices
after the transfer. Phase 2 expands independent sub-requests again for concurrent
execution; the ownership transfer changes no RPC fields or query semantics.

### Schema handoff

[Versioned Schema and QueryView Handoff](schema_evolution.md) defines the schema
publication and exact-version routing contract. WAL establishes write schema;
Broadcaster exposes the target to DataCoord and QueryView planning; RootCoord
publishes the read schema after complete target handoff. Proxy and workers resolve
exact schemas through `streaming.WAL().SchemaClient()`.

QueryNode CCollection bindings share immutable Schema per CollectionID/SchemaVersion
and isolate index metadata by LoadInfoVersion, with independent View LoadScope.
The Go View retains its binding through queries and preparation operations.
PublishedState and asynchronous native operations retain the exact shared
SealedFieldLayout, which owns its Schema and index metadata; base adoption cannot
invalidate an older operation's borrowed metadata. Compatible columns/readers
remain shared through query completion without copying Schema per Segment.
See [QN resource preparation](qnview/querynode_queryview_resource_preparation.md)
for preparation, borrowing, asynchronous lifetime and compatibility. This native
ownership model covers QN and SealedSegment. SN read bindings use the same
Schema/LoadInfo identities, while Growing write resources retain their separate
WAL-driven lifecycle.

### Advantages

- StreamingNode logic is simplified; no need to migrate Load/Release and other QueryNode interfaces.
- Query processing load no longer converges on StreamingNode, mitigating the single-point bottleneck.
- The global single-point Delegator role is eliminated; Reduce and RPC bottlenecks can be resolved by scaling Proxy.
- Distributed query views facilitate query state persistence (requery, deletebyexpr, etc.).
- Strong consistency queries can eliminate the original tsafe wait time (100-200ms).
- Idle TimeTick can be completely removed from the system (MVCC).
- Recovery speed is improved; StreamingNode and QueryNode recovery do not interfere with each other.

## 4. Distributed Query View

### 4.1 Basic Requirements for Query Views

- **Completeness**: The query plan must contain a complete list of all segments.
- **No Duplication**: The same data must not be queried twice (the same segment may have both growing and sealed replicas simultaneously).
- **Leasable**: The query view should remain valid within a certain time window; queries should not be frequently interrupted due to view invalidation.
- **Swappable**: Query views can be switched quickly without causing unavailability.

### 4.2 Query View Data Composition

For a single Shard of a Collection, the complete distributed query view consists of:

- **Incremental portion** (maintained on StreamingNode):
  - **[A1]** Sealed and visible to Coord, but also loaded as Growing on StreamingNode.
  - **[A2]** Visible to StreamingNode but not to Coord (StreamingNode directly faces the stream and can see Growing Segments immediately; Coord must wait for Flusher to complete Flush before seeing them).
- **Historical portion**:
  - **[B1]** Maintained on QueryNode; Load operations are applied by Coord and are always visible to Coord.

## 5. Data Side — Storage View (DataView)

The complete contract, event triggers, delayed-visibility rules, persistence,
recovery, reference protection, and GC behavior are documented in
[DataView Design](data_view.md).

### 5.1 Overview

The extracted [DataView schema certification](data_view_schema.md) contract
binds new QueryViews to the supported read schema of their selected DataView.
Pending DDL schema targets gate preparation rather than overriding that identity.

The storage view contains all complete, non-duplicate loadable Sealed Segment
data ([B1] and [A1]). A version number DataVersion is introduced:

- **streaming_version**: Incremented only by the flush atomic txn
  (PrepareFlush) for the growing-to-sealed query handoff.
- **compact_version**: Incremented for every other loadable-membership change,
  including import, copy completion, compaction, external refresh, L0 Manifest
  advance, partition drop, and truncate.

Version numbers are ordered lexicographically by
`(streaming_version, compact_version)`.

Completeness and logical non-duplication are projection contracts, not facts
derived by DataViewManager. The manager validates unique Segment-ID placement,
but the projection decides when a Segment is loadable and must not report
overlapping logical data under different Segment IDs.

Each partition carries a packed Manifest-version array parallel to its Segment
IDs. The QN resource path uses committed StorageV3 Manifests, with a
StorageV2 fallback using full Coordinator loading snapshots.
It obtains a complete loading snapshot through `GetQueryViewSegmentLoadInfo`
when a View's requirements cannot reuse resident resources. Positive Manifest
versions constrain that snapshot; version `0` supplies no explicit minimum,
and requires a fresh snapshot per binding before reuse. StorageV2 preparation
retries refresh that snapshot; ready Views do not poll. SegmentMeta Watch is not used.
New Manifest publication drives DataView and QueryView advancement. Full
manifest-only loading without the metadata RPC is a separate capability.

### 5.2 Data Structures

`DataViewOfCollection`, `DataViewOfShard`, `DataViewOfPartition`, and
`DataVersion` are defined in [view.proto](../../../../pkg/proto/view.proto).

### 5.3 Storage View Version Evolution Example

The following timeline shows the current Collection-level snapshot behavior:

| Step | Event | DataView Version | Segments in the View |
|---|---|---|---|
| 1 | Create Collection | `(1,0)` | none; declared VChannels only |
| 2 | Flush Segments 1 and 2 | `(2,0)` | `1, 2` |
| 3 | Flush Segment 3 | `(3,0)` | `1, 2, 3` |
| 4 | L0 compact updates Segment 1 Manifest | `(3,1)` | `1, 2, 3` |
| 5 | Compact Segments 1 and 2 into Segments 4 and 5 | `(3,2)` | `3, 4, 5` |
| 6 | Cluster compaction or reshard | `(3,3)` | `6, 7, 8, 9` |
| 7 | Import Segment 10 | `(3,4)` | `6, 7, 8, 9, 10` |

Each row is a complete immutable snapshot. Every Segment entry also has a
Manifest version; the table omits the value for readability. The Collection
snapshot is identified and ordered by `DataVersion`.

Key observations:
- Only the flush atomic txn causes streaming_version to increment (for
  example, `(1,0) → (2,0) → (3,0)`).
- All other membership changes cause compact_version to increment (for
  example, `(3,1) → (3,2) → (3,3) → (3,4)`).
- L0 compaction changes no membership but advances Segment Manifest versions;
  this hard-triggers compact_version +1. Repeated L0 updates are collapsed by
  the recompute queue before the next drain.
- Compaction replaces its input membership with output membership in one
  snapshot. Clustering compaction keeps its output Segments invisible until
  they are published, so a snapshot rebuilt from the loadable projection never
  exposes them early.
- A Segment's Manifest version is monotonic across DataViews. Replaying the
  same version is a no-op, a higher version advances it, and a lower version is
  rejected (a projection reporting zero preserves the stored version).
- DataCoord persists per-version W (SN-certified final Flush frontier) and A
  (minimum cursor across all selected Segment bases). It derives the shared
  TransformLog start as `min(W, A)` when producing QueryView; DataView has no
  separate derived-cursor proto field. W advances atomically with final L1
  publication, while A is recomputed on every membership/base change, including
  Flush. W and the shared start are monotonic; A may decrease after a late Flush.
  Checkpoint reports cannot generate DataViews. See
  [Transform Start-After TimeTick](transform_start_after_timetick.md) for the
  materialization prerequisite, Import fences, and recovery contract.
- [Non-exclusive L0 and Mix compaction](../20261223-nonexclusive-compaction.md) proposes
  extending the baseline with a per-version reservation bound R. It protects
  future Mix compaction outputs from dispatch through publication. QueryView and Summary
  retention use the protected replay start. The separate Delta watermark
  controls ordinary L0 retirement.

### 5.4 Constraints

- Membership changes create immutable DataVersions through `Recompute`
  (rebuilt from the SegmentMeta projection) or the flush atomic txn.
- DataViewManager does not understand compaction lineage. The projection must
  not report a superseded input Segment again after compaction removes it.
- SegmentMeta and Manifest updates do not automatically rewrite DataView: a
  mutation owner requests an asynchronous recompute after its SegmentMeta
  commit, and the manager-internal worker rebuilds the snapshot from the
  injected projection.
- The storage view version number is at the Collection level (laying the groundwork for future capabilities such as Shard splitting).
- DataView tracks loadable Segment membership and monotonically increasing
  Manifest versions.

## 6. Query Side — Query View (QueryView)

### 6.1 Version Number

Each query view version number is `(D, Q)`, where
`D = (streaming_version, compact_version)`. The full
ordering is therefore lexicographic by `(streaming_version, compact_version,
query_version)`:

- **StreamingVersion or CompactVersion increases**: immediately generate a
  QueryView because the growing/sealed handoff or loaded data changed.
- **Q increases**: Data undergoes load-level redistribution.

The query view version number is at the **ShardOnReplica level**, and its lifecycle is the same as the Load operation lifecycle of the corresponding replica.

### 6.2 Query View Version Evolution Example

The following timeline shows the version evolution process of the query view (QueryView), with each Segment labeled as `SegmentID @NodeID`:

| Step | Event | QueryView Version | Segment Placement |
|---|---|---|---|
| 1 | Place DataView `(2,0)` | `((2,0),1)` | `Segment 1 @Node1`, `Segment 2 @Node1` |
| 2 | Balance: move Segment 2 from Node1 to Node2 | `((2,0),2)` | `Segment 1 @Node1`, `Segment 2 @Node2` |
| 3 | DataView `(3,0)` adds Segment 3 | `((3,0),1)` | `Segment 1 @Node1`, `Segment 2 @Node2`, `Segment 3 @Node2` |
| 4 | Recovery balance after Node2 crashes | `((3,0),2)` | `Segment 1 @Node1`, `Segment 2 @Node1`, `Segment 3 @Node1` |
| 5 | DataView advances to `(3,3)` | `((3,3),1)` | `Segment 6 @Node1`, `Segment 7 @Node2`, `Segment 8 @Node3`, `Segment 9 @Node1`, `Segment 10 @Node2` |

Key observations:
- When composite D increases, Q is reset to 1 (new data at the storage level needs to be redistributed).
- An increase in Q represents pure load-level redistribution (Balance, Recovery); the data itself does not change.
- Node crashes are handled by generating a new QueryView, migrating crashed node's Segments to surviving nodes.

### 6.3 State Enumeration

See the definition of `QueryViewState` in [view.proto](../../../../pkg/proto/view.proto).

### 6.4 Data Structures

See the definitions of `QueryViewOfShard`, `QueryViewMeta`, `QueryViewVersion`,
`QueryViewOfQueryNode`, `QueryViewOfStreamingNode`, and
`QueryViewOfPartition` in [view.proto](../../../../pkg/proto/view.proto).

### 6.5 Constraints

- The version number `((S,C),Q)` of a QueryView in Up state may only increase
  non-strictly; rollback is not allowed.
- A Shard maintains a fixed upper limit of query views (typically 2–3, similar to a Double Buffer / Triple Buffer pipeline design).

## 7. Query View Lifecycle State Machine

The query view maintains consistency across Coord / QueryNode / StreamingNode, with Coord as the leader.

State transition flow:

```
Normal flow:   Preparing → Ready → Up → Down → Dropping → Dropped
Error flow:    Preparing → Unrecoverable → Dropping → Dropped
```

TODO(img/state_machine.png): add the global state machine transition diagram
when the QueryView documentation assets are picked.

For detailed per-node, per-state analysis (entry conditions, automatic behavior, transitions, peer state handling, persistence, and recovery), see [QueryView State Machine Per-Node Analysis](query_view_state_machine.md).

Key constraints:
- Workflows across multiple view versions are completely independent, but through Coord state machine constraints, each node has at most one view in Preparing state.
- QueryNode loss fails Preparing and completes that node's Dropping cleanup. The [Coord promotion barrier](shard_view_management.md#bounded-replica-promotion) also tracks QNs while Ready promotions wait. StreamingNode unavailability is handled by channel assignment, not by the QueryView per-view state machine.

The SN renewable serving lease delays local Up → Down during active use; see
[StreamingNode QueryView Serving Lease](query_view_lease.md).

## 8. Incremental Query Segment Lifecycle

In the target QueryView integration, incremental Segments generated from WAL on
StreamingNode follow Coord-driven lifecycle instructions:

```
Growing → Sealed [flush streaming_version S1] → Release
```

| State | State Transition Condition | Description | Query Behavior |
|---|---|---|---|
| **Growing** | Discovered from WAL | Segment is in Growing state; Coord has not yet managed it | Always queried |
| **Sealed [S1]** | Consumed Flush publication metadata | Segment was added by a DataView whose `streaming_version` is S1 | QueryView DataVersion with `streaming_version < S1`: still query it on SN; `streaming_version >= S1`: the sealed handoff may exclude it from growing-side queries |
| **Release** | SN required streaming-version watermark ≥ S1 and no retained view needs this Segment | Segment does not participate in any queries | Noop |

The Sealed state is retained on StreamingNode until the local required
streaming-version watermark reaches S1. This delayed GC is required for crash
recovery when a persisted Up view is older than the latest local SegmentModule
state: the old Up view still needs a flushed-at-S1 Segment as a growing-side
resource if its DataVersion has `streaming_version < S1`.

The recovery-storage implementation binds the first Flush DataVersion in
DataCoord SegmentInfo and StreamingNode SegmentAssignmentMeta as
`sealed_at_data_version`. Retried commits return this immutable version.
The current SN QueryRuntime integration uses this binding to filter query
membership, advances reclamation by the minimum retained DataVersion, and pins
physical resources for active queries. See the
[SN WAL input view](../wal/streamingnode_vchannel_wal_view.md) for preparation,
readiness and retention; the binding alone is not sufficient without this wiring.

## 9. Historical Query Segment Lifecycle

Sealed Segments on QueryNode:

```
Loaded → Release
```

| State | State Transition Condition | Query Behavior |
|---|---|---|
| **Loaded** | A new incoming view loads this Segment | Queried when the target view uses this segment |
| **Release** | No view on the current QN contains this Segment | Noop |

## 10. Resources and View Dependencies

[Versioned CollectionLoadConfig](collection_load_info.md) supplies immutable
partition/field/index requirements and replica constraints. Index DDL publishes
new versions for loaded collections. QueryViews retain exact LoadInfo references
through final cleanup; recovery rebuilds those references before history GC.
Release withdraws placement intent, requests teardown on resident shard managers and waits for final removal, then
deletes every LoadInfo version. Legacy metadata migration and physical-object
GC remain separate concerns.

- All resources are tied to view dependencies (except growing segments; see Section 8).
- Resource lifecycle ≥ the union of lifecycles of all query views that hold it.
- Resources are released when their associated query views are released.
- Multi-version view support enables atomic updates on nodes to ensure resource liveness, reducing the frequency of resource operations.

StreamingNode resources are prepared by QueryView state machines. The QueryView's
`load_info_version` resolves the required partitions, fields, and index metadata;
`AlterLoadConfig` no longer creates vchannel-local state in `VChannelMeta`.
When QueryView state enters the local Preparing/UpRecovering path, the state
machine calls the PChannel-local
`VChannelRecoveryModule` through `Acquire`; the module builds the query input
view from its StreamingNode-local WAL recovery data view, Segment state, and
TransformLog, then keeps
consuming DML so the recovered DataView only grows while the QueryView is live.
Long-term resource retention is driven by local QueryView references.
QueryNode binds each View's complete requirements to reference-counted resources.
A SegmentResource owns physical preparation, metadata subscriptions and transform
registration; reconciliation satisfies all live bindings while retaining their
read resources. See [QueryNode resource preparation](qnview/querynode_queryview_resource_preparation.md)
for ownership, scheduling, readiness and release.

Target coordination example: if a node cannot satisfy view A's resource
requirements, it reports A as Unrecoverable. Coord can prepare a replacement B
and arrange A's cleanup. Successful shared resources may be reused according to
their ownership rules; this does not require retaining a failed partial SN
bootstrap. The current SN builder closes failed partial modules and constructs
a fresh runtime on a locally retryable attempt. A process killed by OOM cannot
report a view failure; node failure detection must handle that case.

[SN WAL input view and QueryRuntime preparation](../wal/streamingnode_vchannel_wal_view.md)
describes the implemented resource manager, GrowingRuntime bootstrap, readiness
barriers and retention. Later load-info/schema changes and historical load-info
resolution remain explicitly deferred there.
[StreamingNode IDF Oracle Runtime](snview/idf_oracle_runtime.md) defines the
single locally prepared BM25 aggregate shared by all QueryView DataVersions.

## 11. Coord and Node Interactions

### 11.1 Design Principles

- **Coord**: Obtains global information, computes and generates QueryViews, and advances the state machine. No longer manages resource preparation workflows.
- **Node**: Responsible for preparing resources required by QueryViews and reporting resource preparation status.
- **Failure ownership**: Worknodes retry locally recoverable failures. Coord
  handles failures that cannot be resolved by the current node/view, including
  resource shortages requiring placement or allocation changes. See the
  [contract and current gaps](../wal/streamingnode_vchannel_wal_view.md#preparation-failure-ownership).

### 11.2 Component Modules

| Node | Module | Responsibility |
|---|---|---|
| Coord | Node Manager | Service discovery, maintaining the global available QueryNode list |
| Coord | Resource Group Manager | Resource Group partitioning, generating QueryNode-ResourceGroup grouping relationships |
| Coord | CollectionLoadManager / LoadConfigStore | Persisting versioned replica intent and resource-group constraints; the Balancer resolves node placement |
| DataCoord (inside MixCoord) | DataView Manager | Maintaining immutable Collection snapshots and DataViewRefs |
| Coord | Sealed Segment Balancer | Consuming immutable event-published cache entries, assigning disjoint replica node sets, and distributing QueryViews |
| Coord | QueryView Manager | View state machine transitions, syncing view information to all Nodes |
| Streaming Node | PChannel Query Resource Manager | Preparing vchannel resources from versioned load info, exact View schema, SegmentModule views, TransformLog, and BM25 resource RPC |
| Streaming Node | QueryView Manager | Listening for view state machine changes, checking prepared view resources, and publishing the required DataVersion watermark for SN-only eviction |
| Streaming Node | TransformLog adaptor | Local SN bootstrap and remote QN publication share the Summary-backed adaptor. See [TransformLog](../wal/transform_log.md). |
| Streaming Node | Growing Segment Manager | Incremental data management, maintaining Growing Segment lifecycle |
| Query Node | QueryView Manager | Listening for view state machine changes, applying to Sealed Segments |
| Query Node | Sealed Segment Manager | Historical data management, maintaining Sealed Segment lifecycle |
| Query Node | Pure Delete Stream Manager | Remote subscription client with a shared VChannel buffer applying Delete data to each Segment. |

QueryCoord constructs and starts the production QueryView Balancer through
`initQViewsRuntime`. Its background scheduling uses
[Collection-batched Balancer Reconciliation](balancer_scanning.md): cache-owned
scanners retain a directory slice across batches, and local work can run between
collection checkpoints. DataView, LoadInfo and node publications feed the same
runtime cache and shard state machines.

### 11.3 SyncQueryView RPC

The sole RPC that unifies the synchronization layer behavior of StreamingNode
and QueryNode. See the definitions of `ViewSyncService`, `SyncRequest`,
`SyncResponse`, and related messages in
[view.proto](../../../../pkg/proto/view.proto).
See [Syncer](syncer.md) for the Coord-side transport design.

RPC rules:
- The QueryView list is atomically applied to the local QueryViewManager.
- The Node's async Scheduler parses Load/Release operations and applies them to other components.
- After a view reaches its target state, the updated result is pushed to Coord.
- **The Node's Response always carries the latest local state**. This ensures that at any point (including after Recovery), Coord can reconstruct its awareness of the node's true state through a single SyncQueryView interaction, without relying on intermediate states persisted in ETCD.
- State machine transitions strictly follow the rules; signals that break the rules are ignored.
- Can be implemented via polling or Stream RPC (Stream RPC avoids polling overhead).
- Fully idempotent.

## 12. Detailed Node Behavior

For detailed per-node state machine analysis (entry conditions, automatic behavior, transitions, peer state handling, and recovery), see [QueryView State Machine Per-Node Analysis](query_view_state_machine.md).

## 13. Consistency Implementation (Consistency Level)

### StreamingNode session routing

The query client requests a plan by VChannel with request-local routing constraints. The selected
WAL replica performs [replica selection](query/replica_discovery.md) and returns
the actual ShardID and View version.
Strong Phase 1 planning and `GetMVCCTimestamp` use the advertised writer and its term.
Non-Strong planning, explicit snapshots and barriers can use eligible RW and RO
replicas. The default `latency_weighted` policy accounts for latency, penalties
and in-flight work. Other policies use round robin for WAL ordering.
Phase 2 growing-segment execution and retained requery use the same selection
policy for Strong and non-Strong plans, with the planning WAL (`sourceWAL`)
as authoritative fallback. On RO, bounded `OpenScope` waits return `NotPrimary` on lag or
missing View so failover stays inside the SN branch without canceling sibling QN work.

For batch and streaming Search, HybridSearch and Query, the
[query client](query/query_client.md) can hedge planning across WAL replicas
and execution across QueryView replicas independently. A streaming race
publishes one plan and its first reduced output for the whole shard. Hybrid
sub-searches stay together through execution and receive-time recovery.

Explicit executor MVCC and scalar BarrierMVCC have distinct contracts; see
[Query plan](query/query_plan.md). CAS uses the ordinary Strong snapshot with
write-side conflict and history checks, without a separate read certificate.

Target changes:
- GuaranteeTS assignment logic is moved down to StreamingNode, obtained from the WAL system.
- MvccTimestamp and GuaranteeTS are merged and always kept consistent.
- ts will trend toward LSN rather than system time in the future.

## 14. Pure Delete Stream

The current [TransformLog adaptor](../wal/transform_log.md) wraps WALSummary
reads. Local SN bootstrap uses bounded replay; subsequent SN events arrive via
the VChannel live path. The local unbounded mode has scoped notifications, but
remote QN subscriptions use the same adaptor. Summary GC pulls the oldest
retained DataView frontier from Coord on each round; see
[Transform subscriptions](pure_transform_subscription.md).

The following describes the target pure-delete consumption options; the current
QN path uses ordered TransformLog replay and per-segment application:

- During Recovery, pure delete stream subscriptions use batch processing for merging.
- L0 is used on StreamingNode.
- Bloom filter filtering + batch merge of delete data at the Node level.
- Remote Load L0 (conflicts with Bloom filter filtering; choose one of the two).
- Subscription catch-up merging.

## 15. TODO: DDL Query Visibility

[Truncate and Partition Drop Query Visibility](ddl_visibility.md) records the
agreed follow-up: typed TransformLog entries delivered to the affected SN/QN
consumers enable MVCC-based segment exclusion. Until then, DDL query visibility
uses a QueryView handoff fence (QueryCoord target update in the legacy model).
The MVCC extension and distributed delivery are outside the current SN query
extraction PR; a progress barrier alone does not implement DDL visibility.

## QueryNode subsystem extraction

See [implemented scope and production dependencies](querynode_extraction.md),
[resource preparation](qnview/querynode_queryview_resource_preparation.md), and
[query execution](query/query_execution.md). The node waits for applied Transform
MVCC on the exact physical registrations retained by its query handles.
## Balancer implementation

See [Balancer design](balancer_design.md), [Balancer cache](balancer_cache.md),
[Replica placement](replica_placement.md), and
[Incremental scoring](balancer_scoring.md) for the current implementation.
QueryCoord subscribes to DataView, LoadConfig, Registry, node-discovery, and
resource-group publications. MixCoord recovers DataViews before QueryViews so
exact-version references are restored before GC starts. Native publications
retain the dynamically generated Transform frontier and segment Manifest/cursor
metadata; the shard frontier is not persisted.

### Coordinator package-level resource access

`internal/views/coord/resource.Resource()` exposes the recovered DataView
provider, LoadConfig store/manager, ShardViewRegistry, balancer/cache and
readiness notifications shared by the active Coordinator. Initialization
publishes these dependencies before DDL callbacks are enabled. Runtime shutdown
closes readiness; operations reject a closed lifecycle and pending waiters wake.
A subsequent initialization publishes a new instance without letting cleanup of
the old managers invalidate it.

Truncate and Refresh load call `Resource().Refresh` to synchronously publish
DataView changes and wait for serving QueryViews. CreatePartition calls
`Resource().AddPartition` under its existing collection DDL lock; it reuses the
LoadManager persistence/reconciliation path and waits for the resulting load
configuration. No internal operation forwards through QueryCoord/MixCoord RPC
methods. The existing `SyncNewCreatedPartition` wire RPC is only a compatibility
adapter to the same native operation. The legacy Target-based partition job and
`ManualUpdateCurrentTarget` internal entry point are removed.

Retain the existing RPC definition, request/response messages, generated client,
service registration, and server forwarding chain for older callers during
upgrades. Replacing internal routing does not remove the wire API: both the RPC
adapter and native DDL callback apply the QueryView load configuration and wait
for its serving views. Full mixed-version upgrade validation is a separate check.

[DDL visibility](ddl_visibility.md) specifies the DataVersion and configuration
fences and the operations still deferred.

## ViewFeedback

[ViewFeedback](view_feedback.md) collects best-effort access
windows by ShardID in a dedicated top-level SN handler child structure. Windows
are taken every five seconds or at 1024 distinct Shards and sent through persistent
Syncer streams. Coord owns feedback by Replica load-config lifetime and expires
received windows after two minutes, independently of reports and reads.
It publishes copy-on-write Replica snapshots containing LastAccess and
RequestRates averaged over all collection shards, including silent shards.
Global rates sum the normalized Replica rates and update on contribution changes.
Readers receive immutable snapshot pointers without copying.
Feedback does not drive QueryView state machines; Balancer consumes it for
preparation priority.

## Partition statistics and pruning

[Global segment pruning](query/segment_pruning.md) defines immutable DataView
statistics references, SN resource readiness and shared ownership, and per-worker
Plan selections. Scalar and vector clustering pruning run on SN during Phase 1;
QN applies the recorded selection before acquiring execution handles.

- [QueryView preparation priority](query_view_preparation_priority.md) describes how ViewFeedback determines a fixed score for pending QN and SN tasks.
