# Split-Before-Switch: Online Shard Split

## 1. Overview & Motivation

Milvus fixes a collection's shard count (`shards_num`) at creation time. When a single shard `S` becomes a write or data-size hotspot, online shard split splits `S` into two target shards `T1` and `T2` while leaving all untouched sibling shards `U` completely in place (zero data movement, zero interruption).

### Core Design Principles

1. **Split-Before-Switch with Sub-Second Cutover**:
   - **Online Preparation**: DataCoord allocates two unused PChannels (`ExcludePChannels: c.PChannelNames`) and broadcasts `PrepareShardSplit`. `S` seals existing mixed growing segments and enters `ShardSplitSourcePreparing`. Proxy groups writes by target shard and tags the WAL envelope property `_st` (`SplitTarget{ordinal, vchannel}`) while still appending to `S`'s single physical WAL, keeping all DML and `CreateSegment` headers untouched (and fully compatible with CMEK payload encryption). DataNode rewrites historical mixed sealed segments via `HashSplitCompaction` into target-pure segments in place. Normal automatic compaction on `S` is paused for the entire split lifecycle.
   - **Stage 1 (`Compacting` → Normal `S@DV_pure` Load)**: Once `HashSplitCompaction` clears all mixed sealed segments on `S`, the latest `DataView` (`DV_pure`) contains `S` with 100% target-pure sealed segments (`SplitTargetVchannel == T_i`) and no `T1`/`T2` shards yet. DataCoord waits for `S` to reach `Up` at `DV_pure` across all replicas (`SplitViewsReady([S], DV_pure, false)`), establishing that 100% of `A ∪ B` sealed columns and indexes are already resident in QN memory on `S`'s nodes and `S.UpPlacement` is materialized.
   - **Stage 2 (`Prewarming` → Growing-Only Standby `T1`/`T2`)**: DataCoord publishes standby `T1` and `T2` views with **empty `Partitions` (0 sealed segments)** and parent anchor `SplitSource { parent_vchannel: S, growing_start_after_timetick (W), switch_time_tick: 0 }`:
     - **QueryNode**: receives zero RPCs during prewarm (`QueryNodes: []`), eliminating dual-stage sealed prewarm complexity and keeping Balancer non-split overhead at zero.
     - **StreamingNode (`ReplicaQueries` / `GrowingRuntime`)**: hot-tails `S`'s WAL from `parentCP` / `PrepareShardSplit` via physical `MessageID` seek (`DeliverPolicyStartFrom(startMsgID)`, skipping WAL scan altogether when `parentCP.TimeTick >= switchTick`), building `T1`/`T2`-pure growing segments in memory and emitting `SegmentSealed` only after the follower reaches each seal tick.
   - **Stage 3 (`SwitchShardSplit` → Atomic Cutover & Zero-Copy Adoption)**: Once standby growing views are `Up`, all in-flight imports touching `S`/`T1`/`T2` drain under the collection DDL lock, and (when replicated) live CDC secondaries confirm readiness via short-lived `cluster.NewPeerClient` probes, Broadcaster executes a single staged ordered delivery:
     - **Stage 1 (`S`)**: seals residual growing segments (background async flush), rejects new DML (`SHARD_FENCED`), produces `T_switch` persisted on `S`'s `VChannelMeta.split.switch_time_tick`, and raises `RetireReadFence`. `S`'s `TransformLog` emits barrier `SyncUp(T_switch)` atomically under `ReadTransform`'s lock.
     - **Stage 2 (`T1`, `T2`, `control`)**: propagates `T_switch` as `_btt`/TSO sync (`G_i > T_switch`; on CDC secondaries, waits for local `S`'s `VChannelMeta.split.switch_time_tick` in etcd). `DataView` removes `S` and projects `S`'s pure sealed segments onto `T1`/`T2` with fixed `SwitchTimetick = T_switch > 0`. Balancer directly inherits `S.UpPlacement`; QN zero-copy adopts columns and indexes from `S` via `PrepareBaseFromRead` / `AdoptReadState` (zero S3 column/index reload) and chains two standard single-vchannel `TransformLogBuffer`s (`parentBuf` capped at fixed `T_switch` + `targetBuf`, without Stage-2 rewind); SN drains `splitSourceFollower` through `T_switch`, switches `GrowingRuntime` to local `T_i`, and opens writes and Strong reads in place.
   - **Background Tail Drain & Retirement**: `Draining` waits for `T1`/`T2` serving views to report `Up` (`SplitViewsReady(T1/T2, {}, false)`) **before** calling `ReleaseSplitShard(S)` so `S` is never evicted ahead of QN zero-copy adoption. `S`'s flusher asynchronously flushes remaining `<= T_switch` growing segments into `T1`/`T2`'s `DataView` (releasing shadow growing via cross-PChannel `SealedAtDataVersion`), and `T1`/`T2` asynchronously bake any residual `<= T_switch` L0 deletes (or advance cursors locally when no live L0 exists). Old `S` WAL and `WALSummary` remain pinned (for bounded `(A, T_switch]` QN recovery and two-segment `capture` SN recovery) until draining completes, after which `RetireSplitSource` locally retires `S`.
2. **Forward-Only Lifecycle (No `AbortSplit`) & Minimal Derived Metadata**:
   - All eligibility, live session capability (`SessionRaw.ShardSplitCapable` across `Proxy`, `StreamingNode`, `DataNode`, `QueryNode`), PChannel capacity, and CDC peer reachability checks run before `PrepareShardSplit`. Once `PrepareShardSplit` is issued, the split advances monotonically forward with idempotent retries. `DropCollection` may still preempt any state cleanly. If a CDC standby cluster becomes permanently unreachable during `Prewarming`, operators unblock cutover by detaching the failed standby via `AlterReplicateConfig`; planned mid-split `SwitchOver` likewise converges against the live replication topology.
   - Collection routing metadata stores only `shard_modulus` and per-channel `(state, residues)`; the published read shard list, read generation epoch, next virtual channel index, and preparing target physical write channel are derived deterministically rather than duplicated in etcd or WAL control bodies.

## 2. WAL Message Contracts

### 2.1 WAL Envelope Property `_st` (`SplitTarget`)

Instead of adding shard-split fields to `InsertMessageHeader`, `InsertMessageHeaderV2`, `UpsertMessageHeader`, `DeleteMessageHeader`, and `CreateSegmentMessageHeader`, split target routing lives in the reserved WAL message property `_st`:

```protobuf
message SplitTarget {
    uint32 ordinal = 1;  // 0 or 1 in PrepareShardSplit target_vchannels order; stable across CDC replay.
    string vchannel = 2; // Cluster-local target vchannel name; remapped via ordinal on CDC replay.
}
```

- Ordinary non-split writes omit `_st` completely (zero overhead).
- CMEK encrypts only the payload body; `_st` sits in the cleartext WAL envelope alongside `_vc` and `_rh`.
- `WithUpsertDeleteEffects` clones message properties automatically, preserving `_st` across Insert V2 -> Upsert V2 promotion.
- CDC standby WAL interceptors remap `vchannel` from `ordinal` via `OverwriteSplitTarget` without decoding business headers or decrypting payloads.
- Split write admission is enforced authoritatively by a single `splitstate.ValidateAdmission(msg, state)` at `timetick.doAppend` under `vchannelLocker` (after Layer 3 `replicate` checkpoint deduplication and secondary-role checks), with the Layer 0 `idempotency` pre-check restricted to native primary writes that consult the idempotency window.

### 2.2 Three Control Messages

| Message | Delivery | Scope | Semantics |
| --- | --- | --- | --- |
| `PrepareShardSplit` | Replicated broadcast | `[S, T1, T2, control]` | Seals mixed growing segments on `S`, switches `S` to `ShardSplitSourcePreparing`, creates silent `T1`/`T2`, deterministically derives preparing write routing on RootCoord. |
| `SwitchShardSplit` | Replicated staged ordered broadcast | Stage 1: `[S]` -> Stage 2: `[T1, T2, control]` | Single atomic cutover: Stage 1 fences `S`, seals residual growing for async flush, records `T_switch`, raises read fence; Stage 2 propagates `T_switch` (`_btt`/TSO sync) to `T1`/`T2`, opens writes + Strong reads in place, deterministically switches published routing. |
| `RetireSplitSource` | Local unreplicable append | `[S]` | Executed after `Draining` completes and `S`'s QueryView is released; stops `S`'s runtime and leaves a compact fence tombstone. |

## 3. Forward-Only Task State Machine (7 States)

| State | Responsibility | Next State |
| --- | --- | --- |
| `Preparing` | Persisted by `SplitShard` after pre-checks (eligibility, live session capabilities, PChannel allocation, CDC peer reachability); broadcasts `PrepareShardSplit` and blocks ordinary compaction on `S` | `Compacting` |
| `Compacting` | Runs `HashSplitCompaction` on all untagged sealed segments on `S` and waits for `S` to reach `Up` at all-pure `DV_pure` across all replicas (`SplitViewsReady([S], DV_pure, false)`) | `Prewarming` |
| `Prewarming` | Publishes growing-only standby `DataView` (`T1`/`T2` with empty `Partitions`, `SplitSource{parent=S, W, switch=0}`); waits for SN standby `QueryView`s `Up`, live CDC secondaries ready, and active split imports drained under collection DDL lock | `Switching` |
| `Switching` | Staged ordered broadcast `SwitchShardSplit` (`S -> T1, T2, control`), removes `S` from `DataView` and projects `S`'s pure segments onto `T1`/`T2` with fixed `T_switch` | `Draining` |
| `Draining` | Waits for `T1`/`T2` serving views to become `Up` (zero-copy QN adoption) **before** calling `ReleaseSplitShard(S)`; asynchronously flushes `<= T_switch` tail growing into `T1`/`T2` and bakes residual L0 deletes (fast local cursor advance when live L0 is empty); clears `SplitSource` | `RetiringSource` |
| `RetiringSource` | Appends local `RetireSplitSource` on `S`, publishes `ShardRetired` | `Done` |
| `Done` | Clears active split pointer | Terminal |

## 4. Routing Table & `DescribeCollection` Contract

- The Residue routing table covers `[0, shard_modulus)` exactly once. Doubling `shard_modulus` lifts each untouched sibling residue `u` into `{u, u + M}` so unaffected shards `U` keep 100% of existing and future keys.
- Unsplit collections (`ShardModulus == 0`) keep identical `DescribeCollection` output. Split collections project the derived read topology (`ShardNormal` + `ShardSplitSourcePreparing`: `S` during preparation, `T1`/`T2` after `SwitchShardSplit`).
- Multi-shard write semantics match existing Milvus multi-shard collections: Proxy retries only definitive shard-split refusal codes (`ROUTING_STALE` / `SHARD_FENCED`) with bounded backoff across cutover, and projects automatic-replay errors (`SchemaVersionMismatch` and retryable errors) to non-retryable `ErrServiceWriteOutcomeUnknown` once any shard in an earlier or the current round has committed on non-idempotent `Insert` or `Upsert` (while `Delete` preserves initial wave-0 retry semantics and projects multi-wave or post-split-retry partial progress). Write idempotency remains scoped per physical write `VChannel` without cross-split state transfer: an `IdempotencyKey` whose original attempt committed on `S` before `T_switch` (with a lost client response) is not deduplicated if the client retries after `T_switch` onto `T1` or `T2`.

## 5. Failure Recovery & Operational Boundaries

1. **Dual-Source Recovery During `Draining`**: Until all `<= T_switch` tail growing segments flush and all inherited L1 segments reach `TransformStartAfterTimetick >= T_switch`, `S`'s WAL and `WALSummary` remain retained at `min(A_T1, A_T2)`:
   - QN restart/rebalance uses native bounded `TransformLog` subscription `(A, T_switch]` on `S` chained into live `T_i`.
   - SN restart/handoff uses two-segment `capture` recovery (`S <= T_switch` + `T_i >= G_i`).
2. **Concurrent DDL Matrix**: `DropCollection` is always allowed and preempts the split; `AlterCollection`, `DropPartition`, `TruncateCollection`, `CreateSnapshot`, and `RestoreSnapshot` are rejected with retriable `ErrServiceNotReady`; `CreatePartition` and index DDL are rejected only during `Switching`. For `Import`: jobs admitted after `PrepareShardSplit` carry the updated `ShardRouting` snapshot and route directly into target-pure `T1`/`T2` segments; in-flight jobs admitted before `PrepareShardSplit` that commit mixed segments on `S` during `Prewarming` bounce the task back to `Compacting` for rewrite; the `Prewarming -> Switching` transition drains all in-flight imports touching `S`/`T1`/`T2` under the DDL broadcast lock, and new `Import` requests are rejected during `Switching`. Collection `Flush` includes `ShardFenced` draining sources so `Flush` + `GetFlushState` wait for `S`'s `<= T_switch` residual tail before reporting flushed.
3. **PKIndex & PChannel Reuse**: Collections with PKIndex enabled (`streaming.pkindex.enabled` on eligible PK schemas or existing `pkindex-meta/manifest/` state) are gated out until `PKIndexSplit` is implemented; retired PChannel reuse within the same collection is planned as follow-up work.
