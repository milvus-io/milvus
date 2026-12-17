# Online Shard Split Before Switching Traffic

A growing collection can exceed the capacity of a single shard. This protocol splits one source shard `S` into two target shards `T1` and `T2` while unaffected shards `U` keep their existing keys. `S` remains the sole shard serving its rows and deletes until all inherited segments are purified and ready on `T1` and `T2`, enabling a single `g0 -> g2` read-topology cutover without an intermediate cross-stream read generation (`g1`).

## 1. Architecture Overview

The protocol separates shard splitting into two decoupled phases:

1. **Preparation (online, abortable)**:
   - DataCoord persists a `ShardSplitTaskInfo`, allocates two distinct unused PChannels (`ExcludePChannels: c.PChannelNames`) and fresh virtual channel suffixes, and broadcasts `PrepareSplit`.
   - `S` seals existing mixed growing segments and enters `ShardPreparingSplit`. Proxy splits incoming DML for `S` by logical target (`T1`/`T2`), stamps `split_target_ordinal` (and local `split_target_vchannel`), and appends all bodies for `S` in the original single WAL transaction and single idempotency window `Window(S)`.
   - DataNode splits legacy untagged sealed segments on `S` into source-owned, target-tagged sealed segments and replaces them in place in `S`'s `DataView`. Ordinary compactions preserve target tags.
   - Loaded collections prewarm `T1` and `T2` QueryViews (columns and indexes) in `SplitPrewarm` mode without serving queries or attaching an incorrect delete stream.
   - Before `FenceSplit` becomes durable on the source WAL, the split can abort cleanly via `AbortSplit`, clearing target tags and restoring ordinary `S` writes.
2. **Cutover and Retirement (atomic `g0 -> g2` switch)**:
   - While `S` is still writable, DataCoord runs bounded pre-flush rounds (`ManualFlush` with `NewSplitPreflushIdempotencyKey`) and L0 compaction to shrink residual tail data and deletes.
   - DataCoord appends `FenceSplit` to `S` (without holding the collection broadcast lock). `S` assigns `T_switch`, seals remaining growing segments, aborts in-flight transactions, rejects further writes with `SHARD_FENCED`, and exports a cluster-local `IdempotencySeed` from `WALSummary(T_switch)` to local object storage.
   - Once `S` satisfies both independent local proofs — channel checkpoint `cp(S) >= T_switch` and transform materialization `W(S) >= T_switch` — and every surviving sealed segment has `TransformStartAfterTimetick >= T_switch` with zero live L0/compacting/importing segments, DataCoord stages chunked adoption records and atomically commits `Activating` + the new `DataView` (`dv_g2`) in a single etcd transaction while retaining `dv_g0` for source read recovery.
   - Loaded collections upgrade `T1`/`T2` QueryViews to `dv_g2` (reusing prewarmed columns/indexes and attaching target delete streams from `T_switch`).
   - DataCoord broadcasts `ActivateSplit` (`FreshTimeTick=true`) across `[S, T1, T2, control]`. Targets record an immutable top-level `split_genesis_time_tick` (`G_i > T_switch`), initialize `QueryMVCC` and execution visibility, load the local `IdempotencySeed`, and unlock DML. `S` raises `RetireReadFence` rejecting all new Phase 1 `GetQueryPlan` and `GetMVCCTimestamp` calls with `ViewInvalidated` before the broadcast ack callback atomically publishes the new routing and `g2` read topology in RootCoord.
   - Background cleanup conditionally patches adopted segment ownership, releases `S` QueryViews after in-flight Phase 2 leases drain, and retires `S` locally via `RetireSplitShard`.

## 2. Control Messages

| Message | Delivery | Channels | Broadcast Lock | Semantics |
| --- | --- | --- | --- | --- |
| `PrepareSplit` | Replicated broadcast | `[S, T1, T2, control]` | Commit only | Seals mixed growing segments on `S`, transitions `S` to `PreparingSplit` (rejecting untagged writes with `ROUTING_STALE`), creates muted `T1`/`T2` VChannels (`dml_blocked=true`), publishes proxy write-routing table. |
| `AbortSplit` | Replicated broadcast | `[S, T1, T2, control]` | Commit only | Allowed only before a durable source `FenceSplit`. Restores `S` to `Normal`, drops muted `T1`/`T2` VChannels and prewarm views, restores routing. |
| `FenceSplit` | Replicated single-channel WAL append | `[S]` | None | Under `S`'s exclusive VChannel lock, assigns `T_switch`, seals remaining growing segments, aborts open transactions, enforces `SHARD_FENCED`; outside lock, drains `WALSummary(T_switch)` and writes cluster-local `IdempotencySeed`. |
| `ActivateSplit` | Replicated broadcast (`FreshTimeTick=true`) | `[S, T1, T2, control]` | Commit only | Assigns `G_i > T_switch` and persists immutable `split_genesis_time_tick`, initializes `QueryMVCC` and local `IdempotencySeed`, verifies local adoption before opening target DML; raises `RetireReadFence` on `S`; ack callback publishes `g2` topology and inherits `last_truncate_time_tick`. |
| `RetireSplitShard` | Unreplicable cluster-local WAL append | `[S]` | None | After `S` QueryViews are released, stops `S`'s Flusher/DSS/QueryRuntime/FunctionRunner, releases its `PChannelStatsManager` slot, and leaves a compact fence tombstone returning `SHARD_FENCED` to stale DML, schema, and analyzer requests. |

## 3. Task State Machine and Fence Reconciliation

### 3.1 `ShardSplitTaskState` Transitions

| State | Entry Condition | Work Performed | Next State(s) |
| --- | --- | --- | --- |
| `Planning` | `SplitShard` persists task under collection broadcast lock | Initial durable record with `SourceDataviewVersion`, allocated targets, and `ReplicateTopologyVersion` | `Preparing` (primary) or `Aborted` (manual abort) |
| `Preparing` | Task advanced by scheduler | Primary broadcasts `PrepareSplit`; ack installs `PreSplitCompacting` (also creates standby task on replicated ack) | `PreSplitCompacting` (on ack) or `Aborted` (manual abort under broadcast lock before ack) |
| `PreSplitCompacting` | `PrepareSplit` ack observed | DataNode rewrites legacy untagged sealed segments on `S` into target-tagged segments, updating `S`'s `DataView` in place | `Prewarming` (no untagged segments left) or `Aborting` |
| `Prewarming` | Legacy mixed segments drained | Loaded collections publish `SplitPrewarm` `DataView` and wait for `T1`/`T2` prewarm views to report Up; unloaded collections skip view wait | `SyncingSecondary` or `Aborting` |
| `SyncingSecondary` | Prewarm ready | Primary checks secondary readiness (if replicated) and runs bounded pre-flush + L0 bake rounds. Before entering `Fencing`, primary re-verifies topology version and secondary proofs under the collection broadcast lock | `Fencing` (primary armed), `Fencing` (standby/promoted node observes local WAL Fence), or `Aborting` (timeout/topology change/abort, after WAL probe if promoted standby) |
| `Fencing` | Primary persisted `Fencing` (with `FenceAttempt=NotIssued`) or standby observed local Fence | Primary arms `FenceAttempt=Issued` and appends `FenceSplit` to `S`. Once `FenceTimeTick != 0`, every cluster waits for `cp(S) >= T_switch`, `W(S) >= T_switch`, zero live L0/imports/compactions, and certified `TransformStartAfterTimetick >= T_switch`, then commits `AdoptShardSplit` | `Activating` (adoption committed) or `Aborting` (only via `reconcileSplitFence` proving no Fence reached source WAL) |
| `Activating` | Adoption committed (`dv_g2` durable) | Loaded collections wait for `T1`/`T2` serving views at `TargetDataviewVersion`; primary broadcasts `ActivateSplit` | `Cleaning` (on `ActivateSplit` ack) |
| `Cleaning` | `ActivateSplit` ack published `g2` topology | Conditionally patches adopted segment metadata (`CleanShardSplitAdoption`) and releases `S` QueryViews (`ReleaseSplitShard` with bounded per-step timeout) | `RetiringSource` |
| `RetiringSource` | Source views released & segment ownership patched | Appends local `RetireSplitShard` to `S`, waits for `VChannelMeta` to record `ShardRetired`, then calls `PublishRetiredSplitShard` | `Done` |
| `Done` | Source retired & published | Active pointer cleared; adoption chunks dropped | Terminal |
| `Aborting` | Pre-fence abort, secondary timeout, or `reconcileSplitFence` proved no durable Fence | Clears `SplitTargetVchannel` tags, removes prewarm shards from `DataView`, primary broadcasts `AbortSplit` | `Aborted` (on `AbortSplit` ack) |
| `Aborted` | `AbortSplit` ack or pre-Prepare cancellation | Active pointer cleared; adoption chunks dropped | Terminal |

### 3.2 Point of No Return and Fence-Attempt Reconciliation

Persisting `ShardSplitFencing` alone is **not** the point of no return; the point of no return is **`FenceSplit` becoming durable in `S`'s WAL**.

- `FenceAttempt` transitions monotonically: `NotIssued -> Issued -> Reconciling`.
- While `FenceAttempt == NotIssued`, no `FenceSplit` append has been sent. If replication topology changes or a secondary precondition expires, `reconcileSplitFence` disarms directly to `Aborting`.
- Once `FenceAttempt == Issued`, a `FenceSplit` append may be in flight. Before aborting on topology change or secondary timeout, `reconcileSplitFence` acquires the collection broadcast lock, transitions `FenceAttempt` to `Reconciling` (disarming `checkOriginalSplitFence` on `S`), appends a local `ManualFlush` probe to `S`, and waits until `VChannelMeta.TransformMaterializedTimeTick >= probeTimeTick`.
  - If `VChannelMeta.Split.FenceTimeTick != 0`, the Fence won the race and is durable: DataCoord adopts `FenceTimeTick` and continues forward through `Fencing -> Activating`.
  - If `VChannelMeta.Split.FenceTimeTick == 0` after the probe materializes, no original Fence can ever enter `S` (since `checkOriginalSplitFence` runs under `S`'s exclusive VChannel lock and rejects `Reconciling` / mismatched topology versions): DataCoord safely transitions to `Aborting`.
- A promoted standby in `SyncingSecondary` (where `LocalReplicationRevision != 0`) uses the same WAL probe (`abortOrReconcilePromotedSplit`) before aborting so a replicated `FenceSplit` that arrived before promotion is never lost.
- Manual `AbortSplitShard` rejects tasks once they have entered `Fencing` (or already observed a local WAL fence); tasks stuck in `Fencing` due to topology change or secondary timeout are reconciled automatically by `reconcileSplitFence`.

## 4. Routing, Write Path, and `DescribeCollection` Contract

### 4.1 Routing Table and Hashing

- The routing table covers every residue `r in [0, modulus)` exactly once. When a source owns only one residue, doubling `modulus` lifts every unaffected residue into two congruent slots so unaffected shards `U` keep all existing keys.
- In `ShardPreparingSplit`, logical target (`T1`/`T2`) and physical WAL destination (`S`) differ. The unified 3.1 `Insert` V2 and single-message `Upsert` packers group rows by logical target (preserving existing primary keys on AutoID and partial Upserts so deletes remain co-located with preserved rows), attach `split_target_ordinal`, and append all bodies for `S` in one physical-channel append.
- Idempotent AutoID uses the original row offset to pick a slot and allocates a real PK whose hash belongs to that logical target. Deletes and compaction hash the actual PK.
- Stale writers refresh their routing table on `ROUTING_STALE` or `SHARD_FENCED` with bounded retry limits so requests fail fast with `ErrServiceNotReady` instead of spinning indefinitely if routing stops advancing.

### 4.2 Public `DescribeCollection` vs Internal Routing Snapshot

- For unsplit legacy collections (`ShardModulus == 0`), `DescribeCollection` responses remain completely unchanged (`VirtualChannelNames`, `PhysicalChannelNames`, `ShardsNum`, no `ShardInfos` / `RoutingModulus`).
- Once a collection has split (`ShardModulus > 0`), `publicSplitPlacement` projects the published read topology onto `DescribeCollectionResponse`:
  - `VirtualChannelNames`, `PhysicalChannelNames`, and `ShardsNum` reflect the currently published serving shards (during `Prepare`, `T1`/`T2` remain hidden and `S` stays visible; after `ActivateSplit`, `S` is replaced by `T1`/`T2`).
  - `RoutingModulus`, `ShardBy`, and `ShardInfos` expose the published physical shard owners and residue mapping so SDKs/tools inspecting shard layout observe the consistent published view.
- Internally, Proxy fetches `SplitRoutingImage` (`shard_modulus`, `shard_infos`, `published_shard_topology`) atomically from the same RootCoord collection snapshot via `DescribeCollectionInternal`.

## 5. Key Invariants and Cross-Component Dependencies

1. **DataCoord etcd dependency on live WAL append (never on replay)**:
   - On `FenceSplit` admission (`interceptors/shard/split.go`), the source WAL reads `datacoord-meta/shard-split-task/<coll>/<task>` (and, when replication is active, `streamingcoord-meta/replicate-configuration`) under the VChannel exclusive lock to verify the Fence is armed (`Fencing`, `FenceAttempt == Issued`, not dropping, matching `ReplicateTopologyVersion`).
   - On `ActivateSplit` admission (`splitseed/seed.go`), target WALs read the DataCoord task key to verify local adoption is durable (`Activating..Done`, non-zero `FenceTimeTick`, non-nil `TargetDataviewVersion`, and non-empty `AdoptManifestChecksum` via `metautil.HasCommittedSplitAdoption`) and that the local `IdempotencySeed` exists with matching source and fence tick.
   - Neither check runs during WAL recovery/replay (committed WAL entries are authoritative). Transient etcd read failures return a retriable error and immediately release the VChannel exclusive lock.
2. **No `DropPartition` during split (`stableMetaLocked` invariant)**:
   - `CheckShardSplitOperation` rejects `DropPartition` throughout an active split. Because `VChannelView` suppresses `SetTransformMaterializedTimeTick` updates while a partition drop is pending (`closing.go`), keeping `DropPartition` blocked guarantees `probeSplitFenceBeforeAbort` can always observe `TransformMaterializedTimeTick >= probeTimeTick`.
3. **Ambiguous adoption quarantine (`adoptionPending`)**:
   - If `AdoptShardSplit`'s atomic etcd commit returns an error whose outcome is uncertain (the verifying reload also fails), `DataViewManager` marks the collection `adoptionPending = true` before releasing its state lock.
   - While `adoptionPending` is true, concurrent flushes/compactions on unaffected shards `U` receive retriable `ErrServiceNotReady` rather than publishing a diverging `DataView` lineage on top of stale memory. The next `AdoptShardSplit` retry reloads etcd, reconciles memory to `Activating` + committed `dv_g2` if the write succeeded (or clears `adoptionPending` if etcd is still `Fencing`), and resumes normal progress.
4. **Read cutover continuity**:
   - Between `ActivateSplit` appending `RetireReadFence` on `S` and RootCoord publishing `g2`, `S` rejects Phase 1 `GetQueryPlan` with a split-replaced `ViewInvalidated`. QueryClient waits with backoff (bounded by request context without burning `maxRetries`) until `RefreshVChannels` observes the published `g2` read list, then replans cleanly onto `T1`/`T2`.
5. **Source retirement metadata rule**:
   - `RetireSplitShard` is unreplicable and cluster-local (each cluster retires its own source after its own QueryViews drain). Consequently, `PublishRetiredSplitShard` updates RootCoord's collection metadata (`ShardFenced -> ShardRetired`) directly from DataCoord after observing `VChannelMeta.Split.State == ShardRetired`, outside a WAL ack callback.
6. **Idempotency seed lifecycle**:
   - Each target inherits the source's unexpired idempotent Insert results across idle periods and restarts, expiring entries by its own applied MVCC progress and persisting seed release. Active splits pause seed GC on the collection, and chained splits merge unexpired parent seed entries. DataCoord deletes the cluster-local seed object after durable release on both targets (or on collection drop), so primary and standby reclaim seeds independently.

## 6. Operation Rejection Matrix

Operations gated by `CheckShardSplitOperation` (DataCoord RPCs and RootCoord's `splitAdmissionBroadcast` wrapper) while an active split task exists on a collection:

| Operation | Source Gate | `Planning`..`SyncingSecondary` | `Fencing` | `Activating` | `Cleaning`..`RetiringSource` | `Aborting` | When `CollectionDropping=true` |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `DropCollection` | RootCoord `splitAdmissionBroadcast` | Allowed | Allowed | Allowed | Allowed | Allowed | Allowed |
| `CreatePartition` | RootCoord `splitAdmissionBroadcast` | Allowed | Rejected | Allowed | Allowed | Allowed | Rejected |
| `CreateIndex` / `AlterIndex` / `DropIndex` | DataCoord `index_service.go` | Allowed | Rejected | Allowed | Allowed | Allowed | Rejected |
| `Import` | DataCoord `ddl/import.go` | Allowed | Rejected | Rejected | Allowed | Rejected | Rejected |
| `AlterCollection` (schema change) | RootCoord `splitAdmissionBroadcast` | Rejected | Rejected | Rejected | Rejected | Rejected | Rejected |
| `DropPartition` | RootCoord `splitAdmissionBroadcast` | Rejected | Rejected | Rejected | Rejected | Rejected | Rejected |
| `TruncateCollection` | RootCoord `splitAdmissionBroadcast` | Rejected | Rejected | Rejected | Rejected | Rejected | Rejected |
| `CreateSnapshot` | DataCoord `services.go` | Rejected | Rejected | Rejected | Rejected | Rejected | Rejected |
| `RestoreSnapshot` | DataCoord `ddl/callbacks.go` | Rejected | Rejected | Rejected | Rejected | Rejected | Rejected |

Rejected operations return retriable `merr.ErrServiceNotReady` with the active task ID and state.

## 7. Crash Recovery Matrix

| Failure Point | Durable State | Recovery Behavior |
| --- | --- | --- |
| Crash in `Planning` / `Preparing` before `PrepareSplit` ack | Task in etcd (`Planning`/`Preparing`) | Scheduler retries `PrepareSplit` broadcast (idempotent by task ID) or aborts if cancelled. |
| Crash during `PreSplitCompacting` / `Prewarming` | `S` in `PreparingSplit`, tagged & untagged segments in etcd | DataCoord recovers active split pointer (`RecoverShardSplits`), resumes rewriting remaining untagged segments, and re-publishes prewarm `DataView` if loaded. |
| Crash or lost RPC during `FenceSplit` (`FenceAttempt=Issued`) | Task in `Fencing`, `FenceTimeTick=0` | `observeSplitFence` checks `VChannelMeta`; on topology change or timeout, `reconcileSplitFence` disarms to `Reconciling` and probes `S` WAL to determine whether Fence won or lost. |
| Ambiguous `AdoptShardSplit` commit (etcd succeeds, response lost) | Task `Activating` + `dv_g2` in etcd; memory quarantined (`adoptionPending=true`) | Concurrent flushes on `U` blocked with `ErrServiceNotReady`; next retry (or DataCoord restart via `RecoverShardSplits` + `RecoverManager`) reconciles memory to `Activating` + `dv_g2`. |
| Source QN crash between `AdoptShardSplit` and `ActivateSplit` | `dv_g0` retained via `RetainedShardSplitVersion` | QueryCoord rebuilds `S` from retained `dv_g0` (`AddPublishedRecovery`) so `g0` reads stay available until `g2` publishes. |
| Crash after `ActivateSplit` ack before `RetireSplitShard` | `g2` published, task in `Cleaning`/`RetiringSource` | DataCoord resumes `CleanShardSplitAdoption` (conditional CAS per segment), `ReleaseSplitShard`, and local `RetireSplitShard` + `PublishRetiredSplitShard`. |
| Primary failover / double role change (`c1 -> c2 -> c1`) | `ReplicateConfigurationMeta.LocalRevision` increments on every role change | Delayed `FenceSplit` from old primary fails `checkOriginalSplitFence` because `ShardSplitTopologyVersion(cfg, localRevision)` no longer matches `task.ReplicateTopologyVersion`. |
| `DropCollection` during any split state | `CollectionDropping=true` after Drop WAL ack | Preempts split loop; `CompleteDroppedShardSplit` records dropped seed metadata for GC and deletes the active split task. |

## 8. Operational Constraints and Deployment Preconditions

- **Upgrade order**: All components (Proxy, RootCoord, DataCoord, DataNode, QueryCoord, QueryNode, StreamingCoord, StreamingNode) **must** be upgraded to a split-capable version before enabling `dataCoord.shardSplit.enable = true`.
- **PChannel capacity ceiling**: Each split consumes 2 distinct unused PChannels (`ExcludePChannels: c.PChannelNames`). Until retired PChannel reuse is implemented, a collection starting with `S` shards on a cluster with `dmlChannelNum` PChannels can split at most `floor((dmlChannelNum - S) / 2)` times. When PChannels are exhausted, auto-split admission defers with rate-limited warnings and metrics rather than aborting existing shards.
- **Thresholds (`maxShardRows`, `maxShardSize`)**: A threshold of `<= 0` disables that trigger dimension (it never triggers on empty shards).
- **Cross-cluster replication lag**: When a standby cluster's target WAL receives a replicated `ActivateSplit` before the standby's local DataCoord finishes `AdoptShardSplit`, target WAL admission returns `SplitAdoptionPending` and the standby CDC applier backs off in `appendReplicateMessageToWAL` (tracked by metrics) until local adoption completes. This temporarily increases replication lag on the target PChannels without dropping messages or losing ordering.
- **Auto-split abort cooldown & peer reachability**: Repeated failed auto-splits on a collection apply exponential per-collection cooldown (bypassed by manual `SplitShard`), and replicating primaries verify peer reachability and topology match before creating a new split task.

The detailed Chinese implementation walkthrough and historical milestone notes remain in [implementation design, revision 77](https://zilliverse.feishu.cn/docx/VqlOdqkRJoaLESx56ZTcxGB6nyc).
