# Balancer & CollectionLoadManager Design

**Current policy:** [Incremental Score-Based Balancing](balancer_scoring.md)
is implemented in this branch and is authoritative for scoring, target load,
candidate acceptance, and scoring configuration. The normalized-score formulas,
Up/Pending prediction, and their verification cases below are the historical
baseline, retained for comparison. Shared lifecycle, cache, scope, and controller
contracts continue to apply unless superseded by the current policy.

> Reconcile reads the resident cache. QueryNode replica placement first repairs
> balanced, stable collection/RG node targets, then plans shards as one batch.
> Node shortages suspend excess replicas without changing desired configuration.
> Production wiring, RPC changes and StreamingNode replica scheduling remain out of scope.
>
> The [Replica Placement](replica_placement.md) design specifies the updated
> node allocation, suspension and resource reuse contracts.
> References: [Balancer Cache](balancer_cache.md), [Query Views](README.md),
> [Shard View Management](shard_view_management.md), [Syncer](syncer.md).

## 1. Overview

The Balancer and CollectionLoadManager manage QueryViews across replicas and
shards. State ownership is separate from planning:

1. Upstream managers own desired configuration, DataViews, node topology, and
   actual QueryView state.
2. `BalancerCache` receives synchronous publication hooks and maintains
   immutable read objects, actual-load aggregates, and reverse indexes.
3. Scope and scan producers score shard IDs and update a deduplicated priority queue.
   The serial worker requests a placement plan for the next bounded batch.
4. BalancePolicy reads immutable objects and maintains private predicted loads.
5. The executor applies the completed plan through ShardViewManager.

### Architecture

```text
LoadConfigStore    DataViewManager    Node/RG owners    ShardViewRegistry
       \                |                 |                  /
        +---------------+-----------------+-----------------+
                        | synchronous publication hooks
                        v
                  BalancerCache
                  - Collection / Shard entries
                  - Node totals + contribution indexes
                  - RG / discovery indexes and policy config
                        | publish, then enqueue affected keys
                        v
                  Balancer work queue
                        |
                        v
                  Single reconcile loop
                  1. Detach pending scopes
                  2. Resolve keys from cache
                  3. Plan(cache Reader, dirty shards)
                     - pin objects through Get
                     - maintain private projectedRows
                  4. Apply complete batch
                        |
                        v
                  ShardViewManager
                        |
                  Persist and sync scheduler
```

### Design Principles

- **Level-triggered reconciliation**: Hooks publish state before enqueueing
  affected keys. Repeated events coalesce; events arriving during processing
  remain pending for a successor pass.
- **Object-local consistency**: Each read object is immutable and internally
  consistent. Different Get calls need not represent one global instant.
- **Write-side aggregation**: Node totals, shard contributions, desired shard
  totals/counts, and RG candidate indexes are maintained on publication.
  Reconcile does not reconstruct these facts from all segments.
- **Copy-on-write with structural sharing**: Node and Collection are the main
  access units; large Collection children and node contribution indexes share
  unchanged structure. Neither reads nor small writes copy global segment data.
- **Priority batches**: The worker selects shard IDs in signed priority order.
  Each batch shares one projected-load tracker. Apply starts after planning
  the selected shards.
- **Separated state ownership**: The cache is a derived view, not a new owner
  of load lifecycle or QueryView state. No predicted plan is written into it.

## 2. Components

### 2.1 Balancer

After cache readiness, three producers independently expand local collection/shard changes, node/RG changes and periodic scans. All submit scored shard IDs to one heap. A single
worker consumes priority batches, delegates placement decisions, and applies each plan.

```go
type Balancer interface {
    Start(ctx context.Context)
    Stop()
    Trigger(scopes ...TriggerScope)
}

type TriggerScope struct {
    NodeChanged      bool
    DirtyNodes       []int64
    DirtyShards      []qviews.ShardID
    DirtyCollections []int64
}
```

Existing explicit Trigger calls remain supported. `Trigger()` with no scope
requests a full cache scan. The periodic interval defaults to 1 minute; it
runs optimization and catches pending lifecycle work, without
repulling upstream state or rebuilding row accounting.

#### Dynamic configuration

The controller subscribes to ParamTable when its loop starts and unregisters
on shutdown. Registering before the initial read and serializing refreshes
avoids missing startup changes or publishing stale callback values. Planning
pins one immutable effective BalanceConfig for each batch; segment allocation
does not read ParamTable directly.

| Key | Default | Meaning |
|---|---|---|
| `queryView.balancer.optimization.enabled` | `true` | Enables MayOptimize on both event-triggered and periodic reconciles; mandatory placement, recovery, replica isolation, and releases continue when false. |
| `queryView.balancer.reconcileInterval` | `1m` | Positive duration between periodic reconciles. Lower values increase optimization/check frequency and CPU overhead; higher values reduce scans. Event-triggered work is independent. |
| `queryView.balancer.scoring.targetLogicalSizePerNode` | `100000` | Positive logical-size scale for preferred fanout and collection concentration. Increasing favors fewer nodes; decreasing favors spreading. Not a node capacity limit. |

The active scoring and optimization parameters are listed in
[the current configuration table](balancer_scoring.md#35-configuration).

All settings are owned by `ComponentParam.QueryViewCfg`, defined in
`pkg/util/paramtable/query_view_param.go`. The `queryView` namespace is included
in shared component configuration queries. The QueryView autoBalance switch is
independent of the legacy `queryCoord.autoBalance` switch. Earlier unreleased
`queryCoord.queryView.*` keys, including the misspelled interval, have no aliases.

The interval requires a duration unit (for example, `500ms`, `10s`, or `1m`)
within time.Duration range. The current periodic pass visits all collections;
the configuration name does not require that scope for future implementations.
Weights must be finite and nonnegative, with a finite positive sum. Row scales must be
positive int64 values. Invalid refreshes retain the complete last valid config;
at startup the cache has valid defaults. Separately delivered key updates are
not an atomic configuration transaction.

Config publication copies the input and skips unchanged values. Policy changes
request a full pass. Interval-only changes wake the controller and reset its
timer without requesting extra optimization.
An active reconcile is allowed to finish; configuration changes do not preempt
planning or cancel previously submitted Preparing views. Recovery readiness
still gates planning, while config updates can be published during that wait.

Synchronous Reconcile callers may supply a valid cache configuration directly.
Once Start runs, ParamTable owns the runtime configuration. Layout estimation
budgets remain internal constants.

#### Main Loop

The target control flow is schematic:

```text
producers: local changes | topology changes | full scans
           discover and score slices independently, upsert into the same heap

worker:   take the highest-priority shard batch
          read current inputs, classify shards and calculate placements
          apply releases and prepares, then take the next batch
```

A new publication can requeue a shard that is already being planned. Failed
metadata reads and apply operations are reconsidered on input changes and
periodic scans. Explicit collection release runs in the DDL callback.
A periodic cache scan cannot repair an update that the upstream never published.

#### Scope Resolution

Scope resolution uses cache keys and indexes:

- A collection scope combines configured replicas × DataView vchannels with
  resident shards of a loaded collection, including replicas removed by scale-down.
- A direct shard scope targets that ShardID.
- A node-loss/Stopping scope expands through its placed-shard index and the
  affected RG collection index, since replica quotas also change.
- Node addition or recovery expands to desired collections in its RG; a new
  node has no placements to discover through the placed-shard index.
- RG reassignment covers both the old and new groups.
- Full scope combines all desired collections and their resident shards.
  An unkeyed node notification or an unresolvable legacy scope may fall back
  to this full scope without rebuilding the cache.

Shard details are obtained from retained CollectionEntry references. Collection discovery skips shards whose load intent has been withdrawn. Desired config
with a missing/unready DataView waits or retries, rather than releasing views.

#### External System Integration

| Source event | Cache publication | Reconcile scope |
|---|---|---|
| LoadConfig Put/Remove | Desired field and replica/RG indexes | Collection |
| Published collection schema | Latest metadata read before planning; explicit added function field/index delta updates load membership when present | Collection |
| DataView publication/drop | Membership, RowNum, per-shard totals/counts | Collection |
| Preparing completion / Unrecoverable | Actual shard and node contributions | Shard |
| Ordinary progress report | Actual shard and affected node contributions | Periodic optimization may evaluate wider effects |
| Node loss / Stopping | Node eligibility | Placed shards and RG desired collections |
| Node addition / recovery | Node and RG indexes | RG's desired collections |
| RG migration | Old/new RG indexes and node membership | Both RGs |
| Periodic tick | None | Full cache scope |

The full hook, replay, and lock contracts are in
[Balancer Cache](balancer_cache.md#5-source-hooks-and-publication).

#### Management APIs

The existing `GetReplicas` and `LoadBalance` RPCs remain available. Their
implementations use the package-level Coordinator QueryView resources, not the
legacy replica metadata, current target, segment distribution, or task scheduler.

`GetReplicas` reports all replica identities from the current LoadConfig. QN
ownership comes from the Balancer's retained replica layout; serving shard nodes
come from the latest Up placements. A configured shard without an Up view is not
advertised as serving. During handoff, a serving node outside the new target
remains visible until its Up placement retires. The shard leader fields identify
the current primary WAL owner (SN), not a QN delegator. As in the existing API,
replica node lists include leaders; QN migration eligibility is determined from
the QN layout separately. Configuration identity is rechecked after the snapshot,
including release/reload with identical configuration content.

`LoadBalance` and `TransferSegment` use the synchronous, exact-version
[Manual placement](#manual-placement) contract below.
All Segment transfers are moves. Both REST variants ignore the legacy
`copy_mode` parameter; the retained RPC `CopyMode` field is ignored as well.
There is no separate copy-placement path.

`TransferChannel` instead delegates to the WAL Balancer: it moves a whole
PChannel between StreamingNodes and waits for target WAL assignment confirmation,
not QueryView readiness. Coordinator `/management/streaming/transfer` uses the
same operation. The old Proxy `/management/querycoord/transfer/channel` endpoint
is a successful no-op with an explicit deprecated message. See
[manual WAL migration](../../../agent_guides/streaming-system/coordination/channel_management.md#manual-wal-migration).

`SuspendBalance` and `ResumeBalance` persist `false` or `true` to
`queryView.balancer.optimization.enabled`. `CheckBalanceStatus` reads that same
configuration. There is no separate administrative suspension flag. The existing
configuration watcher publishes the changed profile and wakes reconciliation;
an active batch may finish with its pinned profile, and accepted Preparing views
continue. Disabling optimization leaves mandatory placement, recovery,
data/schema/config updates, release and manual placement enabled. These calls
reuse AlterConfig's `UpdateConfigInEtcd` / `AlterConfigsInEtcd` path: commit to
etcd and synchronously refresh the local EtcdSource before returning. Subsequent
processes recover the same value from etcd. No runtime overlay is written, so
later AlterConfig writes or resets remain effective. If the etcd source is
unavailable or persistence/refresh fails, the operation returns an error instead
of falling back to a process-local change.

`ListCheckers`, `ActivateChecker` and `DeactivateChecker` are deprecated. Their
wire endpoints remain available but return `ErrServiceUnimplemented` (code 10)
with a reason identifying the deprecated API and its balance-control alternative.
They neither access nor modify the retired CheckerController.

`CheckQueryNodeDistribution` is also deprecated and returns
`ErrServiceUnimplemented` through its existing RPC. Its old ChannelName/SegmentID
coverage check is removed: it cannot establish QueryView migration completion or
safe source-node shutdown. `LoadBalance` and `TransferSegment` already wait for
the accepted QueryView to become Up; neither promises that all old leases and
in-flight requests on the source node have drained. `GetQueryNodeDistribution`
remains available for inspecting confirmed resources.

Proxy `/management/querycoord/distribution/check` is a deprecated HTTP 200
no-op with an explicit message that no check was performed. It does not call
the deprecated RPC. `/management/query/task_queue/clear` follows the same
HTTP convention and does not clear any queues. Coordinator and QueryCoord
`ClearReadTaskQueue` RPCs return `ErrServiceUnimplemented` with a deprecated
reason, without fan-out to Proxy or QN legacy schedulers. QueryView execution
is not governed by those schedulers. The lower-level worker RPC definitions
remain available; they are no longer invoked by these management endpoints.

### 2.2 BalancePolicy

Policy retains the batch algorithm but takes a read-only cache interface:

```go
type BalancePolicy interface {
    Plan(reader cache.Reader, dirty []qviews.ShardID) *BalancePlan
}

type BalancePlan struct {
    Prepares map[qviews.ShardID]*qviews.QueryViewAtCoordBuilder
    Releases []qviews.ShardID
}
```

These are target signatures. A call-local PlanningContext fixes each input
object after its first Get, so classification, sorting, and allocation reuse
that object's contents. Objects acquired at different times may have different
source revisions. Temporary row predictions belong only to this call; the
policy never mutates cache objects.

| Scenario | Input difference | Algorithm behavior |
|---|---|---|
| Initial load | No current placements | Place from scratch |
| Node crash | Node ineligible | Reassign lost placements, preserve surviving reuse |
| DataVersion change | New immutable desired membership | Rebuild at the new version |
| Scale-out | Additional eligible RG node | Evaluate optional moves with the same scores |
| Periodic balance | Updated actual row totals | Re-evaluate complete candidates |

### 2.3 CollectionLoadManager

Load-config lifecycle facade in `loadmgr`. It absorbs the desired-state parts
of the legacy `CollectionManager` and `ReplicaManager`: parsing DDL callback
messages, persisting `LoadConfig`, and notifying Balancer reconciliation.
Replica node membership is not persisted in load config; Balancer expands each
replica's resource group to live QueryNodes and assigns balanced, stable
per-replica target sets before allocating QueryViews.

```
loadmgr.CollectionLoadManager
├── LoadConfigStore          ← desired state
│   ├── LoadConfig per collection (persisted)
│   ├── Replica RG constraints (persisted, embedded in LoadConfig)
│   └── One immutable complete record per version
│
└── source publication hook  ← synchronous cache update, then dirty notification
```

#### Replica suspension boundary

Suspension is an internal Balancer layout decision: a zero-quota replica stops
receiving new placements and keeps its existing views until it has targets again. Desired load config remains unchanged. Balancer does not
publish discovery state or notify CollectionLoadManager about suspension.
Service discovery follows QueryView lifecycle state through the existing
Registry notifications and view synchronization transports.

#### LoadConfigStore

Owns **desired state**: per-collection load config and replica resource-group
constraints. Does not know about ShardID, views, or live node membership —
focused on LoadConfig persistence and immutable per-collection publication.
The cache registers a source hook; its publish-before-notify contract replaces
the Balancer dependency on a global LoadConfigSnapshot.

```go
// Concrete desired-state owner. Existing snapshot APIs may remain for
// compatibility; Balancer consumes the cache publication instead.
type LoadConfigStore struct { /* ... */ }

// Sole constructor: loads persisted state from ETCD at construction.
func RecoverLoadConfigStore(ctx context.Context, deps LoadConfigStoreDependencies) (*LoadConfigStore, error)

// Put persists the complete config in one QueryView catalog key per version.
func (s *LoadConfigStore) Put(ctx context.Context, cfg *LoadConfig) error

// Remove deletes all retained versions after View cleanup releases references.
func (s *LoadConfigStore) Remove(ctx context.Context, collectionID int64) error

func (s *LoadConfigStore) Snapshot() *LoadConfigSnapshot

// LoadConfig is the complete load configuration for a collection.
type LoadConfig struct {
    DbID                     int64
    CollectionID             int64
    PartitionIDs             []int64
    LoadFields               []*viewpb.LoadFieldConfig  // preload hints; empty follows target schema
    RequiredFields           []*viewpb.LoadFieldConfig  // explicit nonempty internal query scope
    UserSpecifiedReplicaMode bool
    Replicas                 []*ReplicaAssignment
}

// ReplicaAssignment unifies DDL replica config. Runtime node membership is
// derived from ResourceGroup by Balancer.
type ReplicaAssignment struct {
    ReplicaID     int64                   // from DDL
    ResourceGroup string                  // from DDL
    Priority      commonpb.LoadPriority   // from DDL
}

// Deep-copy helpers for mutation by callers.
func (c *LoadConfig) Clone() *LoadConfig
func (r *ReplicaAssignment) Clone() *ReplicaAssignment

// Builder from a DDL message.
func FromAlterLoadConfigMessage(msg *messagespb.AlterLoadConfigMessageHeader) *LoadConfig
```

**Persistence**: `coord/load_info/<collectionID>/<version>` contains the full
`viewpb.CollectionLoadConfig`, including partition membership, field/index
selection, replica IDs, resource groups and priorities. The QueryView catalog
owns this single-key publication; there are no per-partition/per-replica writes
and no writes to legacy load metadata. Message protos remain independent and
are converted explicitly. See [CollectionLoadInfo](collection_load_info.md).
Legacy migration and fault-recovery integration remain TODO.

**Copy-On-Write semantics**: Put clones caller-owned configuration and never
mutates a published value. The target publication hook shares this immutable
value and its source revision with the cache before Put returns. Remove
publishes desired absence before returning. Existing Snapshot APIs can remain
compatibility views but are not the Balancer read path.

**LoadInfoVersion**: A durable ID allocator supplies an increasing identity for
each new immutable publication. Equivalent committed requirements are a no-op;
Release/reload receives a fresh identity. Priority participates in the persisted
configuration. Exact reads retain the selected historical version until its last
View is durably removed. The old content-hash identity is removed.

**Write amplification**: One Save writes the complete collection configuration,
including its replica list. Membership changes do not create orphan child keys.

#### ShardViewRegistry

Owns **actual view state**: ShardViewManager lifecycle and view-derived indexes.

```go
type ShardViewRegistry struct { /* ... */ }

func RecoverShardViewRegistryWithDataViews(
    ctx context.Context,
    catalog queryview.QueryViewCatalog,
    syncer syncer.ReliableSyncer,
    dataViewRefs qviews.DataViewRefProvider,
) (*ShardViewRegistry, error)
func (r *ShardViewRegistry) Ensure(shardID qviews.ShardID) *ShardViewManager
func (r *ShardViewRegistry) Get(shardID qviews.ShardID) *ShardViewManager
func (r *ShardViewRegistry) Snapshot() *ShardViewSnapshot
func (r *ShardViewRegistry) SnapshotForShards(shardIDs []qviews.ShardID) *ShardViewSnapshot
func (r *ShardViewRegistry) CollectionShards(collectionID int64) []qviews.ShardID
func (r *ShardViewRegistry) NodeShards(nodeID int64) []qviews.ShardID
func (r *ShardViewRegistry) ShardIDs() []qviews.ShardID
func (r *ShardViewRegistry) RegisterStatsObserver(observer func(qviews.ShardID, *ShardStats))
```

Registry remains the lifecycle owner of shard managers. With the resident cache,
its source adapter publishes actual shard state and removal into the cache;
cache indexes supply Balancer scope resolution. The listed Snapshot and
RegisterStatsObserver APIs describe the existing implementation, not the new
publication contract. Registration must additionally cover initial replay and
manager removal without missing updates.

The cache shares published immutable statistics, then updates affected node
contributions and reverse indexes. Keeping the existing full `statsLocked()`
calculation initially is possible, but does not eliminate its writer-side
cost. Incremental statistics publication is a separate optimization.

An ordinary empty manager may remain resident. A released manager is removed
after its last view completes durable removal; its cache state is removed with
an identity check so a late callback cannot erase a replacement manager.

#### Operational distribution and quota scope

`GetQueryNodeDistribution` keeps its RPC contract and reports distinct Segment IDs
from Registry-confirmed Ready/Up resources, including retained Down views. It does
not count Preparing targets or advertise Dropping resources as available. This is
an observed loading snapshot, not a physical-memory reclamation barrier. QueryNodes
no longer host channel delegators, so their channel list is empty; serving shard
coverage comes from `GetReplicas`.

Read-quota scope includes desired load configurations and collections with resident
shard managers, in addition to worker metrics. Empty and growing-only collections
must honor read quotas even without QN physical resources. Removing desired load
state does not remove quota coverage while old views remain resident.

#### CollectionLoadManager (Facade)

```go
type CollectionLoadManager interface {
    // Facade parses WAL ack results and calls LoadConfigStore.
    // Store publication updates cache before enqueuing Balancer work.
    UpdateLoadConfig(ctx context.Context, result message.BroadcastResultAlterLoadConfigMessageV2) error
    ReleaseCollection(ctx context.Context, msg *messagespb.DropLoadConfigMessageHeader) error
}
```

**DDL callback integration**:

```
WAL ack of CChannel AlterLoadConfig broadcast
        → CollectionLoadManager.UpdateLoadConfig(result)
         ├── parse result.Message.Header() → LoadConfig
         ├── LoadConfigStore.Put(fullCfg)  // full write + orphan cleanup
         └── store hook: publish cache, then enqueue collID

WAL ack of CChannel DropLoadConfig broadcast
        → CollectionLoadManager.ReleaseCollection(msg.Header())
         ├── LoadConfigStore.StopPlanning(collID) publishes intent withdrawal
         ├── RequestCollectionRelease(collID) starts resident manager teardown
         ├── wait for final collection shard removal
         └── LoadConfigStore.Remove(collID) deletes historical requirements
```

`AlterLoadConfig` and `DropLoadConfig` are CChannel-only broadcasts. Coord uses the
broadcast completion callback to update `CollectionLoadManager`. StreamingNode does not
persist a vchannel-local load config; QueryView metadata identifies the versioned load
info used when the local state machine acquires resources.

`AlterCollection` and `AlterDatabase` already carry replica-count/resource-group
intent in their durable messages. Their ACK callbacks pass this intent directly to
`CollectionLoadManager.UpdateReplicaConfig`. The manager constructs the complete
configuration and reuses the application path of `ApplyLoadConfig`. They reuse surviving ReplicaIDs
and preserve partition, field and user-placement intent. An unloaded collection
stays unloaded. The enclosing exclusive collection/database guard supplies
serialization; recursively calling the `UpdateLoadConfig` RPC would reacquire
a conflicting guard and deadlock. Replaying an already applied placement is a
no-op. A missing resource group does not prevent metadata-cache invalidation.

The cluster load-configuration watcher uses the same configuration construction
and `ApplyLoadConfig` path without broadcasting an `AlterLoadConfig` message.
It acquires the collection resource guard, rereads current desired state and
cluster settings, and persists under that guard. This serializes it with release,
explicit load and collection/database ALTER; a stale watcher snapshot cannot
resurrect a released collection or override newly committed user placement.
The periodically retried cluster configuration is its reconciliation source.
External `UpdateLoadConfig` requests also acquire the collection guard and apply
through the manager directly; they do not create another WAL operation.

**Release semantics.** The DropLoadConfig acknowledgement holds the collection
broadcast lock while it withdraws desired state, requests release on every
resident manager, and waits for node cleanup and durable QueryView deletion.
The registry also includes SN-only Down and Unrecoverable views. An idempotent
release or replay repeats the same request. A subsequent load may proceed once
the callback removes the historical LoadConfigs and releases the broadcast lock.

**Load status derivation**: `LoadStatus` and `LoadPercentage` are derived from view states:

- **Loaded**: All shards for the collection have an Up view.
- **Loading**: At least one shard has no Up view.
- **LoadPercentage**: `count(shards with Up view) / count(total shards) * 100`.

**Recovery**: Register source hooks before recovery, or use a registration and
initial-replay contract without a missing-update window. Recover LoadConfig,
DataView references, shard state, and topology; populate cache aggregates and
indexes; then mark all sources ready and start reconciliation. No first-pass
ledger hydration is required.

## 3. Policy Planning

This section records the historical normalized-score algorithm. The replacement policy and its
quantitative example are in [Incremental Score-Based Balancing](balancer_scoring.md#3-placement-objective).

The default policy first repairs/reuses collection/RG layouts as described in
[Replica Placement](replica_placement.md), using the planning state pinned with each collection. It
then organizes shard work into three phases and processes all dirty shards
in one batch so decisions across shards remain coordinated.

Schema is separate from LoadConfig. QueryView copies SchemaVersion from the
selected immutable DataView. Broadcaster's pending target only gates admission:
while the DataView has not reached that target, retain serving views and defer
ordinary target preparation. DDL installs target load intent before publishing
the supported DataView schema. Published-schema recovery remains independent.
A new DataView/schema supersedes an older-schema Preparing view; duplicate
notifications on the same physical/schema base do not stack preparations.

The cache Reader supplies eligible nodes, actual node row totals and their
contributions, per-segment RowNum, desired shard summaries, and current
placement. PlanningContext retains immutable references and private predictions.
No additional RPC, protobuf, or QueryView lifecycle state is required.

```
Plan(reader, dirty)
    │
    ▼
Phase 0: Repair/reuse balanced collection/RG target node sets
    │
    ▼
Phase 1: Classify each dirty shard
    │
    │  for each shardID in dirty:
    │    actionRelease     → add to plan.Releases
    │    actionMust        → queue as mandatory candidate
    │    actionMayOptimize → queue as optional candidate
    │    actionNone        → skip
    │
    ▼
Phase 2: Process queued candidates and build complete placements with a shared
         steady-state row tracker
    │
    │  Follow the selected batch order.
    │  Rebuild each shard from an empty partial candidate.
    │  After each accepted candidate, update projectedRows so later shards see it.
    │
    ▼
Phase 3: Emit mandatory candidates; emit optional candidates only when
         their complete assignment changed
    │
    ▼
Return BalancePlan { Prepares, Releases }
```

### 3.1 Phase 1: Classify

Compare desired state, actual state and the retained target layout. Before
ordinary classification, a desired replica with zero target nodes keeps its
existing views and waits for a topology change. This also applies when other
replicas in the same resource group have healthy Up views. Stopping prevents new allocation but does not by
itself invalidate an existing Up view's serving coverage. Explicit collection unload takes precedence. An
in-flight view on a lost/ineligible node is replaceable. An Up view outside
its active target requires Must convergence. For other dirty shards:

| Condition (checked in order) | Action |
|---|---|
| Replica removed from a loaded collection, current exists | **Release** once the entire desired placement is serving the current requirements |
| Collection load intent withdrawn | **None** (DDL owns cleanup) |
| Desired present, no Up view, Preparing exists | **None** (avoid stacking) |
| Desired present, no Up view or only Unrecoverable state | **Must** (initial load or post-Unrecoverable) |
| Current Up view and a Preparing view exists | **None** (avoid stacking; retry latest state after the in-flight view finishes) |
| Current DataVersion < DataView DataVersion | **Must** (data changed) |
| Current view references unavailable node | **Must** (node lost) |
| Current `LoadInfoVersion` differs from the collection load-config version | **Must** (partition/field/settings changed) |
| None of the above | **MayOptimize** (steady-state balance) |

### 3.2 Phase 2: Normalized Ordered Allocation

Controller batches retain the shard queue order. Mandatory and optional
classification controls whether a replacement is required. Direct unbounded
policy calls order mandatory work first and use shard load to break ties.
Within a shard, segments are processed by
`RowNum` descending and SegmentID ascending. The explicit secondary ordering
makes planning deterministic.

A shared `projectedRows` tracker starts from pinned NodeEntry row totals.
Before rebuilding a shard, Policy subtracts its contribution from those same
NodeEntry versions; it must not use independently refreshed shard statistics
for that subtraction. The candidate adds each desired segment exactly once.
Accepted replacements update a private delta, so later shards see their
steady-state effect. Desired shard size and segment count come from cached
DataView summaries. See [batch accounting](balancer_cache.md#42-planningcontext-and-predicted-loads).

This is deliberately different from transient preparation accounting. It does
not keep the old shard placement and add the complete replacement on top: doing
so would double-count moved segments and same-node reuse. Preparation overlap
and migration concurrency are execution-layer concerns.

**Hard constraints** (any failure excludes the node):

| Constraint | Description |
|---|---|
| Node Health | Must be alive and not stopping |
| Resource Group | Must belong to this replica's resource group |
| Replica target | Must belong to this replica's nonempty target node set |

**Soft constraints** are three independent normalized scores. Every component
and their weighted combination is bounded in `[0, 1]`.

#### StickinessScore

Stickiness is local to one `(segment, candidateNode)` decision. It never
accumulates the rows moved by earlier segments.

```text
MovePenalty(segment) =
    min(segment.RowNum / StickyRowsScale, 1.0)

StickinessScore(segment, node) =
    1.0
        if node has a valid reusable copy
        or the segment has no historical placement
        or the segment has no eligible reusable location

    1.0 - MovePenalty(segment)
        otherwise
```

Reusable resources are indexed across replicas and require exact PartitionID,
SegmentID, DataVersion and LoadInfoVersion compatibility plus ready state.
The node-layout phase uses raw row costs; the normalized score below remains
a segment placement tradeoff.

The mandatory exception is segment-local. A mandatory shard rebuild still
preserves stickiness for surviving reusable segments; only a segment whose old
location cannot be reused becomes neutral. There are no time factors or
state-specific fractional affinity weights.

#### NodeLoadScore

For a shard with `N` eligible nodes, remove the current shard rows from the
shared tracker and define:

```text
BaseRows(node) = projected rows excluding the shard being rebuilt

ReferenceRows =
    (sum(BaseRows over eligible nodes) + ShardTotalRows) / N
```

`ReferenceRows` is fixed for the entire shard candidate. When tentatively
placing a segment:

```text
ProjectedRows(node) =
    BaseRows(node)
  + rows already assigned to node in the partial candidate
  + segment.RowNum

NodeLoadScore(segment, node) =
    ReferenceRows / (ReferenceRows + ProjectedRows(node))
```

If `ReferenceRows == 0`, the score is `1.0` on every node. Otherwise a
tentative placement with `ProjectedRows == 0` scores `1.0`, a placement at the
reference load scores `0.5`, and increasingly heavy projected placements
approach `0.0`. An empty `BaseRows` entry still includes the tentative
segment's rows in `ProjectedRows`. The fixed reference keeps the normalization
stable while the partial candidate grows.

#### FanoutScore

Fanout is a one-time cost for opening another QueryNode for this shard:

```text
FanoutBudget = min(
    EligibleNodeCount,
    SegmentCount,
    max(1, ceil(ShardTotalRows / RowsPerNodeScale)),
)
```

`FanoutBudget` is a free budget, not a fanout target that must be reached. Let
`OpenedNodes` contain nodes already used by the partial candidate. It starts
empty and is not pre-populated from the old placement.

```text
FanoutScore(segment, node | partialCandidate) =
    1.0  if node is already open
    1.0  if node is new and len(OpenedNodes) < FanoutBudget
    0.0  if node is new and len(OpenedNodes) >= FanoutBudget
```

If an over-budget node still wins, only the segment that opens it pays the
fanout cost. Later segments on the same node reuse the opening with score
`1.0`.

#### Combined placement intent

```text
PlacementIntent(segment, node | partialCandidate) =
    (
        StickinessWeight * StickinessScore
      + NodeLoadWeight   * NodeLoadScore
      + FanoutWeight     * FanoutScore
    )
    / (StickinessWeight + NodeLoadWeight + FanoutWeight)
```

Weights are non-negative and at least one must be positive. They control only
relative contribution; they are not normalization constants. A reusable
segment moves only when the weighted node-load and fanout benefit exceeds its
weighted stickiness loss.

This historical normalized-score example uses the following fixed calibration;
these names are formula symbols, not active configuration keys:

```text
StickinessWeight       = 1
NodeLoadWeight         = 1
FanoutWeight           = 1
StickyRowsScale        = 1,000,000 rows
RowsPerNodeScale       = 100,000 rows
```

These defaults intentionally give the two full-point penalties strong boundary
semantics:

- A segment at or above `StickyRowsScale` cannot be moved by node-load benefit
  alone when fanout is equal. It is one indivisible migration whose movement
  cost has saturated; mandatory relocation is still neutral when no eligible
  reusable copy exists. Large shards remain balanceable by moving their
  smaller, unsaturated segments.
- When stickiness is equal, node-load benefit alone cannot open a node beyond
  `FanoutBudget`. This prevents a shard that fits its row-derived budget from
  spreading only to improve a small load difference. Recalibrating relative
  weights can relax this boundary, but is a policy change that must repeat the
  fanout and migration-cost experiments.

When scores are numerically equal, the allocator prefers a valid reusable copy,
then an already-open node, then lower projected rows, then lower NodeID. The
comparison epsilon handles floating-point precision only and is not a balance
threshold.

### 3.3 Phase 3: Candidate Emission

A complete shard candidate is only the final mapping
`SegmentID -> QueryNodeID`. It does not receive a second aggregate score.
Summing the per-segment values would repeatedly count node load, turn a
one-time fanout opening into a per-segment cost, and reintroduce segment-count
bias.

- Release actions are always emitted.
- Mandatory candidates are emitted whenever allocation succeeds, even if their
  assignments are unchanged, because DataVersion or settings may still need to
  advance.
- Optional candidates are emitted only when the complete assignment differs
  from the current assignment. A changed optional candidate is accepted
  directly.

There is no plan-level `BalanceThreshold`, `CostEfficiencyThreshold`, or
migration-gain score. Stickiness already provides the migration-benefit gate at
the segment decision point. Local version validation, prepare concurrency,
and migration-row throttling belong to plan execution and may delay work, but
do not decide whether a placement is economically worthwhile.

### 3.4 Computation and Cost Boundaries

DataView publication builds the size-ordered shard index in `O(S log S)`. Planning
scans the index in order and evaluates eligible nodes in `O(S*N)` per allocated shard.
Overlapping placement copies can add stickiness-scan work. FanoutBudget remains
a score, not a hard cap on candidate enumeration. A stable optional shard may
still require a full allocation before assignment equality suppresses emission.

The target reconcile work is:

| Work | Location and cost boundary |
|---|---|
| Read Collection/Node objects | Get references; no segment deep copy or global snapshot construction |
| Order dirty shards | Cached TotalRows lookup plus `O(D log D)` sorting |
| Establish node baselines | `O(M)` retained references/scalars; no global consistency requirement |
| Replace candidate contributions | Read the pinned node's contribution index; lookup cost depends on its shared representation |
| Calculate ReferenceRows | Sum predicted eligible-node loads once per candidate |
| Allocate segments | Published segment order and node scoring |
| Return accepted plans | Memory proportional to accepted segment assignments |

RG candidate indexes are maintained when topology changes. No reconcile scans
all placements to recompute node totals, or scans desired segments solely to
compute TotalRows/SegmentCount. Contribution replacement and scoring may still
traverse many nodes; this design does not claim to eliminate every `D*M` term.
The old implementation's detailed bounds are retained in Appendix A as a
baseline, not a guarantee of the target data structure's lookup complexity.

## 4. BalancerCache and PlanningContext

The complete object model, interfaces, hooks, initialization, and consistency
contract are in [Balancer Cache](balancer_cache.md). It replaces the previous
per-cycle BalancerSnapshot and SnapshotBuilder model.

### 4.1 Actual-State Aggregation

Upstream publication and cache updates maintain:

- DataView shard TotalRows and SegmentCount, together with membership and RowNum.
- Actual shard-to-node contributions from retained QueryView statistics.
- Each NodeEntry's Up/Pending totals and its matching contribution index.
- Node/RG eligibility and collection/shard discovery indexes.

Published RowNum is the only load metric. Known zero is distinct from unknown;
exact-version statistics take precedence over historical fallback. This design
adds neither MemSize nor a segment-count node-load score. The native DataView
publication and builder preserve the dynamically generated shard Transform
frontier and each segment's exact Manifest version and Transform cursor. The
shard frontier remains runtime-only as described in
[the frontier design](transform_start_after_timetick.md).

### 4.2 Within-Batch Prediction

PlanningContext pins object references and owns the only mutable planning data:

```text
base[n] = pinnedNode[n].TotalRows
old[n,s] = pinnedNode[n].Contribution(s).TotalRows
projected[n] = base[n] + acceptedDelta[n]

for each eligible shard s in dequeue order:
    candidateBase[n] = projected[n] - old[n,s]
    candidate = allocate(s, candidateBase)
    if accepted:
        acceptedDelta[n] += candidate.Rows[n] - old[n,s]
```

Releases subtract their pinned old contributions before allocation; rejected
optional candidates leave predictions unchanged. The node total and subtracted
contribution belong to one object version, while different nodes and
collections may reflect different times. ReferenceRows and partial assignments
are recomputed from these predictions, not written back to the cache.

### 4.3 Apply and Convergence

The whole batch is planned before any of its actions are applied. Apply retains
DataVersion non-regression and exact-version reference acquisition. The
[placement check](balancer_cache.md#7-applying-plans-from-mixed-time-reads)
guards registration and admission, including the window while acquiring
DataView and LoadInfo references. A stale placement requeues the affected
loaded shard. Independent plans can proceed. Changes after admission follow
normal reconciliation without cross-manager serialization.

Apply does not hold a registry-wide Begin/Commit window: exact-version reference
acquisition may wait for a DataView collection mutation that is doing I/O.
Each accepted action still submits an ordered shard event, including its old
view teardown and replacement together. The flush scheduler coalesces pending
events and preserves persistence-before-sync ordering. Another shard's events
can therefore flush while an acquisition waits. This preserves batch planning;
it does not promise that the single reconcile loop itself never waits on the
reference provider.

## 5. Event Processing Examples

### 5.1 Node Crash Recovery

1. The node owner publishes QN3 as ineligible, then enqueues its placed shards.
2. QueryView failure transitions independently publish actual contributions.
3. Balancer takes up to `queryView.balancer.shardBatchSize` shards in descending preparation priority, reads current cache state, and classifies candidates.
4. Lost placements are redistributed with surviving-copy stickiness preserved.
   Accepted candidates update only the private projected-load delta.
5. Apply creates Preparing views; their source hooks publish actual state.
   Updates during the batch remain queued for a successor pass.

### 5.2 Load Collection

1. CollectionLoadManager persists the desired config through LoadConfigStore.
2. The store hook publishes the Collection desired field and indexes before
   enqueueing C1 and returning.
3. Scope resolution combines configured replicas and published DataView shards.
4. Policy computes eligible placements in dequeue order with one shared projected-load tracker.
5. Apply calls AddPreparing; the exact DataViewRef is acquired before existing
   views can be preempted. Missing versions cause replanning.

### 5.3 Optional Scale-Out

1. Node/RG publication adds the node and enqueues desired collections in the RG,
   even though the new node has no placed shards.
2. Stable shards classify as MayOptimize; existing scores decide each placement.
3. Each complete candidate is compared against its current assignment. Unchanged
   candidates emit no plan; accepted candidates update the shared prediction.
4. The executor applies the completed batch. Cache load values change only
   through actual-state hooks, not through speculative plan construction.

## 6. Thread Safety

| Component | Concurrency model |
|---|---|
| Balancer | Single reconcile goroutine; thread-safe key enqueue |
| BalancerCache | Object/partition locks for publication and lookup; immutable published object graphs |
| PlanningContext | Call-local retained references and mutable prediction deltas |
| BalancePolicy | No shared mutable planning state; one context per Plan call |
| LoadConfigStore | Existing desired-state serialization, then synchronous publication |
| ShardViewRegistry/Manager | Existing lifecycle locks; synchronous actual-state publication |
| Source adapters | Never re-enter upstream from cache locks or perform I/O in hooks |

Readers release cache locks before allocation or plan application. Writers
follow upstream-to-cache lock ordering. Different fields of a shared entry are
merged under its cache lock; published descendants remain immutable.

## 7. Component Responsibilities

| Component | Responsibility | State |
|---|---|---|
| Balancer | Resolve queued scopes, call Policy, apply/requeue | Work queue |
| BalancerCache | Publish readable actual/desired facts and derived indexes | Immutable facts, aggregate contributions, load-scoped planning handles |
| PlanningContext | Reuse per-object reads and coordinate batch predictions | References, candidate-local data, accepted deltas |
| BalancePolicy | Classify, order, allocate, compare | Batch inputs and predictions |
| CollectionLoadManager | Desired load lifecycle through LoadConfigStore | Existing store |
| ShardViewRegistry | Actual manager lifecycle and source publication | Resident managers |
| ShardViewManager | QueryView state and placement/statistics publication | Per-shard state machines and DataViewRefs |

## 8. Package Layout and Migration

The existing implementation lives in:

- `internal/views/coord/balancer/`: loop, scope queue, policy and scoring.
- `internal/views/coord/balancer/cache/`: resident immutable read objects and source subscriptions.
- `internal/views/coord/balancer/api/`: shared publication and read types.
- `internal/views/coord/loadmgr/`: load config owner and lifecycle facade.
- `internal/views/coord/coordview/`: actual QueryView owners and sync scheduler.
- `internal/views/coord/nodeview/`: synchronous node/RG publication adapter.
- `internal/dataview/`: immutable version publication and reference ownership.

The cache subscribes to source publication and initial replay; Policy reads
Reader through its private PlanningContext. Shared API types avoid upstream-to-policy
import cycles. The old snapshot builder, DataView snapshot pull APIs, and node
snapshot adapter have been removed. QueryCoord assembles the production sources
and waits for initial node discovery before the cache readiness barrier opens.

## 9. Future Considerations

The first [incremental scoring implementation](balancer_scoring.md) includes
target accounting, partial-resource reuse evidence, gain acceptance, and
size-ordered single-segment search. Fair bounded batch discovery and migration/loading
budgets remain follow-up work. Defaults require further production calibration.

Further work beyond that first policy implementation includes bounded
cross-shard exchanges with partial-application tracking, quota-preserving layout
owner exchanges, a separate timeout/maintenance contract, and capacity or
non-row load metrics. A retry or timeout must not erase successfully loaded
resources merely because their Preparing view failed.

## 10. Verification

The checks below describe the baseline. The current policy's acceptance,
accounting, failure-reuse, and scale checks are listed in
[its verification section](balancer_scoring.md#7-guarantees-delivery-and-verification).

### 10.1 Score Invariants

1. `StickinessScore`, `NodeLoadScore`, `FanoutScore`, and `PlacementIntent` are
   always within `[0, 1]`.
2. A segment's stickiness does not change because earlier segments moved.
3. `ReferenceRows` remains fixed while one shard candidate is constructed.
4. Opening an over-budget node is penalized once; reusing it is not penalized
   again.
5. Equal-score selection is deterministic and prefers reuse before movement.

### 10.2 Policy Behavior

1. Current shard rows are removed before candidate assignments are added, so
   same-node reuse is not double-counted.
2. Ten small segments whose total rows fit one shard-node target do not
   automatically fan out to ten QueryNodes.
3. A large shard can use more QueryNodes within its row-derived fanout budget
   when node-load benefit justifies it.
4. Small load improvements do not overcome segment stickiness; sufficiently
   large improvements move unsaturated segments, while saturated stickiness is
   the maximum optional movement cost under the equal default weights.
5. Node loss neutralizes stickiness only for segments without an eligible
   reusable copy.
6. DataVersion advancement places new segments without unnecessarily moving
   surviving reusable segments.
7. Optional optimization emits no plan when the complete assignment is
   unchanged and requires no additional gain threshold when it changes.
8. Replanning an applied candidate with unchanged inputs produces no further
   optional plan.
9. Earlier accepted shards update the shared steady-state row tracker seen by
   later shards in the same batch.
10. Under production defaults, pure node-load benefit does not open a node
    beyond `FanoutBudget` when stickiness is equal.

### 10.3 End-to-End Scenarios

1. Initial load balances rows without unnecessary shard fanout.
2. Low-benefit scale-out remains a no-op.
3. High-benefit scale-out moves segments when weighted load gain exceeds
   stickiness.
4. Flush/DataVersion changes preserve reusable placements and load new
   segments.
5. QueryNode failure performs mandatory recovery and converges.
6. A small shard previously spread over many QueryNodes consolidates to a
   smaller node subset.

### 10.4 Cache Publication and Batch Accounting

1. Cache scopes cover dirty collection/shard/node events and removed replicas;
   a new node with no placements still triggers its RG's desired collections.
2. Each retained object stays immutable across concurrent source publications.
   Concurrent updates to different fields do not overwrite one another.
3. Node totals match the contributions included in that same NodeEntry.
   Mixed-time reads still subtract that version's contribution correctly.
4. Desired shard totals and counts are published with their membership/RowNum;
   reconciliation does not rescan segments to compute these summaries.
5. Full reconcile performs no upstream snapshot pull or row-ledger rebuild.
6. Registration/replay, readiness, repeated updates, old-instance callbacks,
   deletion, and updates during processing do not lose work.
7. Failed apply and missing DataView versions requeue. Flush aborts do not
   expose unpublished membership, and cache refs do not bypass DataView GC.
8. Static-input plans match the previous algorithm. ReferenceRows reflects
   earlier accepted candidates rather than a static cached RG total.

See [cache verification](balancer_cache.md#8-migration-performance-and-verification)
for concurrency and performance scenarios.

## Appendix A. Pre-Refactor Implementation Complexity

The following bounds describe the existing SnapshotBuilder-era implementation,
including full projected-row map clones and per-shard node filtering/sorting.
They are retained as the optimization baseline. They do not describe the target
cache's nested-index lookup cost or claim these old copies remain required.

Let:

- `K` be the number of shard IDs passed to `Plan`, including duplicates;
- `D` be the number of unique dirty shards in one `Plan` call;
- `M` be the total number of QueryNodes in the snapshot;
- `A` be the number of dirty shards for which allocation is attempted;
- `L` be the number of release shards, where `A + L <= D`;
- `S_i` be the number of desired segments in shard `i`;
- `R_i` be the number of replica assignments in shard `i`'s load config;
- `G_i` be the number of QueryNodes in shard `i`'s Resource Group;
- `N_i` be the number of eligible QueryNodes for shard `i`;
- `P_i` be the size of shard `i`'s current placement state: its tracked segment
  records plus their `(segment, node)` state entries. In steady state `P_i` is
  `Theta(S_i)`; it can be larger while multiple views overlap.

`N_i <= G_i <= M`. The distinction matters because the current implementation
sorts every node in the Resource Group before filtering out unavailable nodes,
but evaluates scores only on the remaining eligible nodes.

The work for one allocated shard in the current implementation is:

| Step | Time |
|---|---:|
| Classify the shard and calculate its row size | `O(P_i + S_i)` |
| Remove the current shard contribution from projected rows | `O(M + P_i)` |
| Resolve the shard's replica assignment | `O(R_i)` |
| Read published segment order, filtering partitions when needed | linear in shard segments visited |
| Build and sort the eligible-node set and fixed `ReferenceRows` | `O(M + G_i log G_i)` |
| Evaluate every eligible node for every segment | normally `O(S_i * N_i)`, strict worst case `O(N_i * (S_i + P_i))` |
| Compare an optional candidate with the current assignment | `O(P_i + S_i)` |
| Commit an accepted candidate to projected rows | `O(M + N_i)` |

`NodeLoadScore`, `FanoutScore`, weighted aggregation, and tie-breaking are all
`O(1)` for one `(segment, node)` evaluation. Logically, stickiness also needs
only the candidate node's reusable-copy state plus one segment-level boolean:
whether any eligible reusable copy exists. The current implementation derives
that boolean by scanning the segment's current copies during every candidate
node evaluation. Consequently, if a segment has `C_s` current copies, its
strict evaluation cost is `O(N_i * (1 + C_s))`; summed over the shard this is
`O(N_i * (S_i + P_i))`.

In the normal steady state, each segment has at most one relevant current copy,
so `P_i = Theta(S_i)` and candidate-node selection is `O(S_i * N_i)`. During
overlapping views, the strict bound records the additional copy scan. In the
pathological case where every segment is represented on every eligible node,
`P_i = O(S_i * N_i)` and this implementation can reach `O(S_i * N_i^2)`.
Precomputing the segment-level reusable-copy boolean once would reduce that
term back to `O(P_i + S_i * N_i)` without changing placement behavior.

The strict time complexity of one `Plan` call is therefore:

```text
O(
    K
  + D log D
  + M
  + (A + L) * M
  + sum over all dirty shards of (S_i + P_i)
  + sum over allocated shards of (
        R_i
      + S_i
      + G_i log G_i
      + N_i * (S_i + P_i)
    )
)
```

`K` covers deduplication, `D log D` covers candidate/release ordering, and the
standalone `M` term initializes `projectedRows`. The `(A + L) * M` term covers
the full-map clones used to remove a shard and, within the same asymptotic
bound, to install each accepted candidate (`accepted <= A`). Shards classified
as no-op do not pay this clone cost.

For the expected steady state (`P_i = Theta(S_i)`), the batch complexity
simplifies to:

```text
O(
    K
  + D log D
  + M
  + (A + L) * M
  + sum over all dirty shards of (S_i + P_i)
  + sum over allocated shards of (
        R_i
      + S_i
      + G_i log G_i
      + S_i * N_i
    )
)
```

With uniform upper bounds of `S` desired segments, `R` replica assignments,
`G <= M` Resource Group nodes, and `N <= G` eligible nodes per dirty shard,
this is:

```text
O(K + D log D + D * (M + R + S + G log G + S * N))
```

The shard-allocation core is therefore
`O(S * N)` in steady state. Segment sorting is paid once per native DataView publication.
Normalized scoring and fanout tracking add only constant work to each
segment-node comparison. The design deliberately avoids enumerating complete
placements, whose search space would be `N^S`.

Additional working memory, excluding the returned `BalancePlan`, is:

```text
O(D + M + max_i(S_i + N_i + P_i))
```

This covers dirty-shard deduplication and ordering, the shared projected-row
tracker, and the largest partial shard candidate being constructed. The
returned plan itself stores every accepted candidate and segment assignment
and therefore requires
`O(L + acceptedCandidates + sum over accepted candidates of S_i)` space.

These bounds exclude cache publication and replica layout repair. Planning pins
immutable collection objects on demand and reads each node once to initialize
its row baseline. Upstream hooks maintain actual row aggregates before reconcile;
initial and periodic full reconciles do not rebuild a row ledger or pull source
snapshots.

## Integrated QueryView loading and segment inspection

**Load status derivation**: `LoadStatus` and `LoadPercentage` are derived from view states:
- **Expected shards**: The collection's complete metadata vchannel list crossed
  with the current LoadConfig replica list, including shards not yet registered.
- **Loaded**: Every expected shard has an Up view whose `UpLoadInfoVersion`
  equals the current collection `ConfigVersion`.
- **Loading**: At least one expected shard is absent, has no Up view, or has an
  Up view built against another load-config version. An empty expected set does
  not count as loaded.
- **LoadPercentage**: `count(current-config Up expected shards) / count(expected shards) * 100`.

Resource-group-scoped status uses the same calculation, restricted to replicas
assigned to that group in the captured LoadConfig. Unknown groups are rejected;
a known group with no configured replica returns -1 and unavailable, while a
configured replica with missing/not-current Up shards returns 0 or partial
progress. An empty scope retains the collection-wide calculation. Refresh
progress applies its schema/data fences to the same replica scope. Legacy
Target/Distribution progress is not used by these public status surfaces.

Listing loaded partitions without explicit partition IDs returns an empty list
when the collection has no load configuration. Requests for explicit unloaded
partitions still fail; an empty listing does not assert collection readiness.

`loadstatus.Get` is the shared progress/readiness calculation. Collection and
partition status and AutoLoad readiness use it and its `Ready()` result. It reads LoadConfig and its version atomically,
reads one scoped Registry snapshot, then rechecks both the config version and
immutable config object identity. Equivalent config writes retain the content
fingerprint but replace the object, so even an identical write or release/reload
during the read cannot confirm stale completion. If the
version changed, it reports zero progress for the current configuration (or no
configuration after release). Store versions increase across release/reload, so
old Up views cannot satisfy the new load. A successful check describes a point
in time during the call; subsequent configuration changes require a new poll.

`CheckReplicasServiceable` additionally checks availability for each replica
independently. Every expected vchannel must have an Up at the same published
schema and the current load-config version. An unknown public schema during
recovery, a private target Up or a Preparing view cannot establish readiness.
For each selected Up, the check reads the cache's `Alive` flag for every Worker
with sealed segments, matching query planning. An SN-only Up has no Worker
dependency. The complete resident footprint can still include empty partitions,
older generations and views waiting for durable removal.

Reachable Workers can serve existing views during suspension, reassignment
or graceful shutdown. Missing or superseded sessions and missing routes
prevent the affected replica from passing the check. Node publications wake
the existing Balancer work for affected shards and groups. The explicit
management check reads current state on each request. Load progress and
AutoLoad waiters still use version coverage, so a collection can remain at
100 percent while a dependent Worker is unavailable.

**Loaded feature statistics** use the same current-config readiness check over
metadata's complete vchannel set. Counts, replica-number buckets and resource
groups come from the returned immutable LoadConfig, not legacy collection or
replica managers. A RootCoord collection snapshot excludes dropped collections.
Nonempty preload hints are a partial load when they omit required field IDs;
RequiredFields includes dynamic and flattened StructArray fields. Empty hints
mean full preload. These statistics do not imply that fields outside explicit
preload hints are inaccessible to lazy queries.

**Cluster default placement changes** reconcile LoadConfigStore on startup,
configuration notifications, periodic checks and retries. The watcher coalesces
notifications; it unregisters handlers and cancels outstanding work on shutdown.
Each collection update takes the normal exclusive collection broadcast lock,
re-reads the current LoadConfig and cluster defaults, and skips released
collections or user-specified placement unless force override is enabled.
Replica counts are compared per resource group, including repeated group names.
The explicit UpdateLoadConfig RPC uses the same AlterLoadConfig broadcast and
ordered callback. Updates preserve partitions, field requirements and user
intent, retain replica IDs within their original RG, allocate fresh IDs in a destination RG, and return after durable config
application. They do not wait for QueryView Up while holding up updates to other
collections; shared load readiness reports asynchronous convergence. No legacy
replica promotion or Target/Distribution observer participates.

**Query segment inspection**: `GetQuerySegmentInfo` / `GetLoadSegmentInfo`
report the latest serving sealed-segment membership per vchannel from the
Registry's Up views, restricted to replicas in the current LoadConfig. Choose
by `DataVersion`; `QueryVersion` is local to one shard-on-replica and must not be
compared across replicas. Merge node/replica IDs only from Up placements with
that selected DataVersion. Preparing and retained Down placements are excluded,
so a compaction's parent and child memberships are never combined. An empty
latest Up view replaces the older membership too.

The collection's resident shard set and stats are captured under one Registry
lock. Rows and index metadata come from the existing local DataCoord
`GetQueryViewSegmentLoadInfos` method; this API does not query QueryNodes.
`MemSize` retains its existing zero/default semantics. After reading metadata,
recheck the LoadConfig version and scoped immutable shard stats. Retry a changed
snapshot at most three times, then return a retriable service-unavailable error.
An absent config returns no collection segments, including immediately after
release. This describes serving views, so an old-config Up view may still be
reported while the new load config is Loading; it does not imply readiness for
the new configuration.

**Recovery**: On startup: LoadConfigStore recovers from ETCD → ShardViewRegistry recovers persisted managers, stats, and indexes → Balancer triggers a full reconcile that hydrates the row-count ledger before planning.

### Required fields during schema handoff

A schema revision itself remains outside LoadInfoVersion. AlterCollection
reconciles the explicit internal `required_fields` against the acknowledged
target schema, including ordinary columns, Function outputs and StructArray
children. New fields enter required fields without extending an explicit preload
hint; removed fields leave both sets. An empty hint follows the target schema.
QueryCoord persists the resulting LoadConfig under the collection guard before
triggering and waiting for schema handoff. Changes to these field sets change
LoadInfoVersion; semantic-only schema changes can retain it. Index selection
continues to follow current metadata and is not bound by QueryView. Replays are
idempotent, and absent load state is never recreated.

### Partial partition release completion

`ReleasePartitions` holds the collection broadcast lock through both the desired
configuration update and its serving handoff. Partial release waits on the shared
`loadstatus.Wait` predicate: every metadata VChannel × configured replica must
have an Up view with the current LoadInfoVersion. Older Up views and partial
shard coverage do not confirm completion. A repeated release or an unchanged
broadcast request must still wait for an earlier handoff. Cancellation reports
failure without reverting the durable desired configuration.

Releasing the last loaded partition uses DropLoadConfig's existing final-cleanup
acknowledgement. If LoadConfig is already absent, repeat release drains the
Balancer and waits for final Registry removal under the same collection lock.
Physical cleanup of older views after a partial release continues through the
normal serving lease/reference protocol; fresh Phase 1 plans select the new Up.

## Manual placement

`ManualPlace(ctx, scope, modify)` is the common management operation. The optional
scope restricts the snapshot by collection and/or node using resident shard
indexes. NodeID is an index hint, with no source/destination semantics. Missing
entries or managers without a usable view are absent from the snapshot; an empty
snapshot still reaches the callback.

The callback receives an independent `map[ShardID]*QueryViewAtCoordBuilder`. It
owns operation-specific filtering and validation, may remove entries, and decides
whether missing matches are errors. The segment-move adapter implements source
and target semantics, segment matching, replica/RG eligibility and configuration
checks inside this callback. ManualPlace also enforces the shared placement
check for each changed builder. The segment adapter validates all requested source segments
before checking destinations, and validates every selected shard before changing
assignments. Invalid requests therefore submit no views, including mixed
valid/missing segment requests when no other query node is available.
ManualPlace rejects additions without a captured manager/source, which
cannot participate in its source-version submission protocol.

Data integrity is a mandatory ManualPlace invariant. Before any submission, each
retained changed builder must preserve its source metadata (including DataVersion,
SchemaVersion, load version and transform cursor), streaming resources (partition
stats), and exact Segment membership, partition and Manifest version. Segments
may move between nodes but cannot be added, removed or duplicated. Filtering out
an entire shard means no submission for that shard; it does not remove its data.
The comparison uses the captured source view, which already reflects partition
selection, rather than requiring the latest full collection DataView.

Under the reconcile lock, pin worker eligibility, desired loads and target
layouts and snapshot each manager's newest usable target (Preparing/Ready
before an older Up). Run the callback once, detach changed builders and
validate them before the first submission. Compare the original owner of
each segment to its proposed owner. Moving a segment to an existing worker
requires eligibility even when the worker set stays unchanged. The manager
rechecks the exact source version and placement at admission after acquiring
both references. The compatibility MoveSegments path checks the destinations
of the requested moves at the same admission point.
Unchanged builders create no views. Each accepted view carries a one-shot
completion attached before callbacks can run, reporting its first Up or failed
preparation; a newer successful view never completes an older request.

Release the reconcile lock before waiting. Waits are event-driven, bounded by
request context and a server timeout, and return per-shard exact versions and
outcomes. Cancellation ends observation, not the accepted handoff. Return partial
results on submission failure or cancellation; this is not a cross-shard atomic
transaction. Completion state is in-memory and lives only with the operation/view.
`LoadBalance` and `TransferSegment` share this synchronous contract. Copy mode is
not supported by this single-placement operation. Successful placement is not a
permanent pin and does not assert that retained old-view resources are gone.

## Explicit collection teardown control

Explicit collection release sends `preempt_serving_lease` through
`ShardViewRegistry.RequestCollectionRelease`, including for already-Down views.
Replica scale-down retains the ordinary serving lease.
A prepare validates its planned LoadInfoVersion and replica membership against
current intent while the registry lock orders manager registration with the
release snapshot. A previously admitted manager rejects preparation once marked
for release, including after an unlocked reference acquisition.
