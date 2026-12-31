# Primary Key Index Write Path

## Background

When a collection maintains a primary key index on its streaming vchannels, an autocommit row write (`Insert V2` or `Upsert V2`) that overwrites an existing primary key must also delete the previous row at the same visibility timestamp across all partitions of the collection.

Historically, expressing an atomic delete+insert required wrapping writes in a WAL transaction (`BeginTxn` / `Delete` / `Insert` / `CommitTxn`). With the unified `Insert V2` and `Upsert V2` WAL format, `Upsert V2` already carries both inserted rows (field 1) and explicit `UpsertDeleteEffect` entries (field 2) under one `MessageID` and one `TimeTick`. Both formats share the exact same field-1 `InsertRows` wire prefix.

This document specifies how the primary key index integrates directly into the streaming node write path using `Insert V2` / `Upsert V2` without WAL transactions.

## Scope and Admission Rules

The write path activates when the WAL opener supplies a non-nil `InterceptorBuildParam.PKIndexLookup` (owned by the streaming node primary key index recovery manager). When `PKIndexLookup` is nil, the shard builder installs no write guard and existing paths incur zero overhead.

On a vchannel for which `PKIndexLookup.Lookup(vchannel)` returns an active `PKIndexTarget` (`Decider` + `PKDataType`, supporting `Int64` and `VarChar`):

- **Autocommit `Insert V2` and `Upsert V2`**: Admitted through the primary key index write path.
- **Intra-batch duplicate primary keys**: Rejected with `InvalidArgument` (unrecoverable) before entering the in-flight queue.
- **Transactional `Insert` / `Upsert` (`TxnContext != nil`)**: Rejected with `UnrecoverableError`. The WAL transaction pipeline itself remains intact for historical WAL replay and 3.0 rolling-upgrade/replication compatibility (standalone 3.1 deletes send `maxDeleteSize`-split batches as independent autocommit waves rather than WAL transactions). Single-body local `partial_update` CAS `Upsert V2` writes now use autocommit on `master`, and `WithUpsertDeleteEffects` preserves field-3 `PartialUpdateCas` unchanged.
- **Legacy `Insert V1` (`Version != VersionV2`)**: Rejected with `UnrecoverableError`.
- **Autocommit `Delete`**:
  - **All-partitions `Delete` (`PartitionID == common.AllPartitionsID`)** and **single-partition `Delete` (`PartitionID != common.AllPartitionsID`)**: Both are verified through the primary key index write path (`Decider.Decide` with `KindDelete`: all-partitions deletes check key existence without decoding values, while single-partition deletes compare each key's stored `PartitionID`). If zero keys match, append returns `IgnoreOperation` without writing to the WAL (and Proxy allocates a fresh post-append TSO for `sessionTS`); if all keys match with no intra-batch duplicates, the original message passes through with zero copy; if only a subset matches or intra-batch duplicates exist, `shard` derives a filtered immutable message via `message.WithFilteredDeleteBody` (with cipher re-encryption when enabled). `SerializedExprPlan` and transactional single-partition deletes are rejected; legacy transactional all-partitions deletes bypass write-path decision.
- **Replicated messages (`ReplicateHeader != nil`) and control-channel messages**: Bypass write-path decision.

## Architecture and Interceptor Placement

The streaming node WAL interceptor chain order is unchanged:

```text
idempotency -> redo -> lock -> replicate -> timetick -> shard -> partialupdate -> wal
```

The primary key index integrates at three existing boundaries without adding a new interceptor:

1. **`lock` interceptor (`PKIndexGuard`)**:
   - `InterceptorBuildParam.PKIndexGuard` (`interceptors.WriteGuard`) is installed by the `shard` builder when `InterceptorBuildParam.PKIndexLookup` is non-nil.
   - Inside `lock.DoAppend`, after acquiring the shared vchannel lock, and **before** `RowLock` (`partialupdate`) and `TimeTick`:
     - Calls `PKIndexGuard.Acquire(ctx, msg)` and registers `defer func() { release(err) }()`.
     - Because `PKIndexGuard` runs before `RowLock`, same-PK writers are serialized FIFO before timestamp allocation, and a `WaitRequiredError` returns before `RowLock` is touched (preventing cross-lock cycles with `partialupdate`).
     - Release runs in LIFO order (`RowLock` first, then `PKIndexGuard`, then vchannel unlock), so `PKIndexGuard`'s release callback observes the final append error and assigned `TimeTick`.

2. **`redo` interceptor (`WaitRequiredError`)**:
   - When the primary key index is not yet ready (initial table installation) or must wait for recovery observe to catch up to a barrier `TimeTick`, `Decide` returns `*dedup.WaitError` without registering any keys in the in-flight set. Likewise, when a `KV` (`unique=true`) `CreateIndex` is pending observe on the vchannel (via `OnCreateIndexPending`) or a post-`SwitchOver` promotion barrier is active (via `OnPromote`), `pkIndexWALAdapter.Lookup` returns a wait error calling `PChannelIndexManager.WaitObserved(ctx, vchannel, tt)` (see [DDL](ddl.md)).
   - `PKIndexGuard.Acquire` translates both into `*redo.WaitRequiredError`. If a single vchannel's decider closes during `Wait` (for example after `DropCollection` or `DropIndex`), `Wait` returns `nil` so `redo` re-enters safely without fencing the whole PChannel.
   - `lock` releases the vchannel and global locks on return; `redo` catches `*redo.WaitRequiredError`, suspends any outer admission lock via `interceptors.WaitOutsideAppend`, waits (respecting caller cancellation and `GracefulClose`), and retries the append loop.

3. **`shard` interceptor (derived promotion and delete-effect merge) & `timetick` handoff**:
   - In `handleInsertOrUpsert`, after schema validation, optional function materialization, and row sizing, and **before** `AssignSegments`:
     - **`Insert V2` with companion delete PKs**: Calls `message.WithUpsertDeleteEffects` to build a new `Upsert V2` message with one `AllPartitions` delete effect without mutating the original `msg`. Field-1 `InsertRows` bytes are copied unchanged without decoding ordinary column values; cached projection PKs are reused to avoid rescanning; `fastpb.CompactDeleteEffects` compacts full-batch deletes to `AllInsertedKeys`; encryption (if enabled) re-encrypts the derived payload and updates `_ch`. The helper also returns the normalized delete-effect byte size so `shard` skips re-reading the derived message's projection.
     - **`Upsert V2` with companion delete PKs**: Computes the subset of companion PKs not already covered by an existing `AllPartitions` delete effect. Partition-scoped delete effects do not cover other partitions and are preserved untouched. If uncovered keys exist, calls `message.WithUpsertDeleteEffects` to build a new `Upsert V2` appending one `AllPartitions` delete effect while copying field-1 `InsertRows` and field-3 `PartialUpdateCas` unchanged (preserving wire compatibility for autocommit CAS writes once enabled). If all companion PKs are already covered, no rewrite occurs.
     - **Companion delete sizing**: Because companion delete PKs are always a subset of the source batch's inserted PKs, they are emitted as a single `AllPartitions` `UpsertDeleteEffect` rather than split by Proxy's `maxDeleteSize`; total size remains bounded by the source message's `maxInsertSize` and WAL record chunking.
     - **`Insert V2` with zero companion delete PKs**: No rewrite; the original `Insert V2` message is used with zero copying.
   - Because the original `msg` is never mutated, if `AssignSegments` or the downstream append fails or triggers `ErrRedo`, the derived `outMsg` is simply discarded and `redo` retries on the untouched original message without any undo state.
   - Right before dispatching `appendOp(ctx, outMsg)`, `shard` records `outMsg` in `utility.ExtraAppendResult` via `utility.SetAppendResultMessage(ctx, outMsg)`. `timetick` consumes and clears it (`utility.TakeAppendResultMessage(ctx)`) after `append` returns, so on success `IntoImmutableMessage(msgID)` (`Acker.Ack` -> `WriteAheadBuffer` -> `QueryMVCCManager.Publish`) and `MVCCManager.UpdateMVCC` observe the derived `Upsert V2`, while failed attempts clear the field cleanly.

## In-Flight State Machine and Concurrency (`internal/pkindex/dedup`)

The `dedup` package decides for each autocommit write which keys already exist. It reads the vchannel's `engine.RW` and never writes to it; the WAL recovery observe path is the sole writer to the engine.

### Visibility Invariant (Rules A & B)

Between WAL append acknowledgment and recovery observe applying the record to the engine, a key is visible in an in-memory per-vchannel in-flight set:

- **Rule A (Observe)**: Observe writes the record to the engine **first**, then calls `Decider.Observe(tt, pks)` to remove entries committed at `<= tt` from the in-flight set.
- **Rule B (Decide)**: `Decide` checks the in-flight set **first**, then probes the engine (`MultiGet`) for keys that missed the in-flight set.

Together, Rules A and B guarantee that no committed key can fall through the gap between the in-flight set and the engine.

### Per-Key FIFO Serialization

To prevent two concurrent writers of the same primary key from both missing each other and omitting a companion delete, `inflightSet` maintains a per-key FIFO queue where completed entries (`tt > 0`) always precede pending entries (`tt == 0`):

1. `enqueue(pks)` appends a new `inflightWrite` entry to each key's queue under a short mutex and inspects the tail in O(1) to collect any immediately preceding unsettled entry (`ahead`).
2. `waitAhead(ctx, w, ahead)` blocks outside the mutex until every predecessor entry settles (`Appended` or `NotAppended`). If `ctx` is canceled while waiting, the entry marks itself canceled and removes itself only after its own predecessors settle, preserving transitive ordering for waiters behind it.
3. Once all predecessors settle, `Decide` checks the newest settled predecessor in the key queue in O(1) (`items[pending-1]`, tracking both `KindPut` with `PartitionID` and `KindDelete`) and probes the engine (`9`-byte `codec.PKEntry` carrying `PartitionID`) for remaining keys.
4. Because `Decide` runs before `TimeTick` allocation, a later writer on the same key is guaranteed to start timestamp allocation only after the earlier writer's append has completed and obtained an earlier `TimeTick`.

### Intent Resolution (`Appended` / `NotAppended`)

Every `WriteIntent` returned by `Decide` must be resolved exactly once by `lock`'s deferred release callback:

- **`Appended(tt)`** (`appendErr == nil`): Marks the entry committed with its WAL `TimeTick` (for `KindDelete` with partial matches, `commitSubset` commits only the surviving filtered keys) and unblocks waiters. The keys remain visible in the in-flight set until `Observe(tt, pks)` removes them.
- **`NotAppended()`** (`appendErr != nil`): Removes the entry immediately and unblocks waiters. Physical WAL append failures synchronously fence / mark the WAL unavailable at `wal_adaptor` rather than keeping an `InDoubt` intent, so no subsequent write can read stale state after an uncertain append outcome.

## Observability

- **Metrics**:
  - `milvus_streamingnode_pkindex_probed_keys_total{node_id, result="hit"|"miss"}`
  - `milvus_streamingnode_pkindex_companion_delete_keys_total{node_id}` (incremented only on durable append)
  - `milvus_streamingnode_pkindex_delete_filtered_keys_total{node_id}` (keys filtered out by single-partition delete verification)
  - `milvus_streamingnode_pkindex_decide_duration_seconds{node_id}`
  - `milvus_streamingnode_pkindex_lock_wait_duration_seconds{node_id}`
