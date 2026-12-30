# Primary Key Index Write Path

## Background

When a collection maintains a primary key index (`KV` with `unique=true`) on its streaming vchannels, autocommit row writes (`Insert V2` and `Upsert V2`) enforce primary-key uniqueness on the write path:

- **`Insert V2`**: Always rejects the vchannel batch atomically before `RowLock`, `TimeTick`, `shard`, and physical WAL append if any primary key already exists or repeats within the batch, returning `ErrDuplicatePrimaryKey` (code `113`, `InputError`, non-retriable). Zero rows are written and all primary key locks are released immediately. On collections without an active `KV(unique=true)` index, `Insert` keeps its existing behavior.
- **`Upsert V2`**: Always performs last-write-win (LWW) overwrite and prunes unnecessary delete effects: only existing primary keys receive an `AllPartitions` delete effect at the same visibility timestamp, while absent primary keys emit zero delete effects (avoiding redundant deltalog writes and unnecessary `TransformingTimetick` advances).

Historically, expressing an atomic delete+insert required wrapping writes in a WAL transaction (`BeginTxn` / `Delete` / `Insert` / `CommitTxn`). With the unified `Insert V2` and `Upsert V2` WAL format, `Upsert V2` already carries both inserted rows (field 1) and explicit `UpsertDeleteEffect` entries (field 2) under one `MessageID` and one `TimeTick`. Both formats share the exact same field-1 `InsertRows` wire prefix.

This document specifies how the primary key index integrates directly into the streaming node write path using `Insert V2` / `Upsert V2` without WAL transactions.

## Scope and Admission Rules

The write path activates when the WAL opener supplies a non-nil `InterceptorBuildParam.PKIndexLookup` (owned by the streaming node primary key index recovery manager). When `PKIndexLookup` is nil, the shard builder installs no write guard and existing paths incur zero overhead.

On a vchannel for which `PKIndexLookup.Lookup(vchannel)` returns an active `PKIndexTarget` (`Decider` + `PKDataType`, supporting `Int64` and `VarChar`, plus optional `TTLField` spec when `ttl_field` is configured):

- **Autocommit `Insert V2`**: Admitted with `RejectOnConflict=true`. Rejects the vchannel batch with `STREAMING_CODE_PRIMARY_KEY_DUPLICATE` (`22`, gRPC `codes.AlreadyExists`, translated by Proxy to `merr.ErrDuplicatePrimaryKey`, code `113`) if any primary key already exists or repeats within the batch. When zero keys collide, `Insert V2` passes through zero-copy.
- **Autocommit `Upsert V2`**: Admitted with `RejectOnConflict=false` (always LWW overwrite). Prunes unnecessary delete effects for absent keys and upgrades surviving deletes to `AllPartitions` coverage.
- **Intra-batch duplicate primary keys**: Rejected before entering the in-flight queue with `STREAMING_CODE_PRIMARY_KEY_DUPLICATE` (`ErrDuplicatePrimaryKey`) on `Insert V2`, and with `InvalidArgument` (`ErrParameterInvalid`) on `Upsert V2`. Error messages report only the vchannel and conflicting row offset(s), never raw primary key values.
- **Transactional `Insert` / `Upsert` (`TxnContext != nil`)**: Rejected with `UnrecoverableError`. The WAL transaction pipeline itself remains intact for historical WAL replay and 3.0 rolling-upgrade/replication compatibility (standalone 3.1 deletes send `maxDeleteSize`-split batches as independent autocommit waves rather than WAL transactions). Single-body local `partial_update` CAS `Upsert V2` writes now use autocommit on `master`, and `WithUpsertDeleteEffects` preserves field-3 `PartialUpdateCas` unchanged.
- **Legacy `Insert V1` (`Version != VersionV2`)**: Rejected with `UnrecoverableError`.
- **Autocommit `Delete` (both single-partition and all-partitions)**: Verified through the primary key index write path (`Decider.Decide` with `KindDelete` and `inflightSet`). Single-partition deletes (`PartitionID != common.AllPartitionsID`) match keys whose live row resides in the target partition; all-partitions deletes (`PartitionID == common.AllPartitionsID`) match any live key regardless of partition without decoding `PKEntry` values. Matched keys are registered as `KindDelete` in `inflightSet` so an immediate subsequent `Insert` of the same primary key sees the in-flight delete shadowing both the engine and any earlier in-flight `KindPut`, avoiding false `ErrDuplicatePrimaryKey` rejections before observe runs. If zero keys match, append releases key locks immediately and returns `IgnoreOperation` without writing to the WAL (and Proxy allocates a fresh post-append TSO for `sessionTS`); if all keys match with no intra-batch duplicates, the original message passes through with zero copy; if only a subset matches or intra-batch duplicates exist, `shard` derives a filtered immutable message via `message.WithFilteredDeleteBody` (with cipher re-encryption when enabled). `SerializedExprPlan` and native transactional deletes (`TxnContext != nil`) are rejected.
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
   - When the primary key index is not yet ready (initial table installation) or must wait for recovery observe to catch up to a barrier `TimeTick`, `Decide` returns `*dedup.WaitError` without registering any keys in the in-flight set. Likewise, when a `KV` (`unique=true`) `CreateIndex` is pending observe on the vchannel (via `OnCreateIndexPending`), a per-vchannel observe barrier is active (via `OnObserveBarrier`, e.g. after `TruncateCollection` or `DropPartition`), or a post-`SwitchOver` promotion barrier is active (via `OnPromote`), `pkIndexWALAdapter.Lookup` returns a wait error calling `PChannelIndexManager.WaitObserved(ctx, vchannel, tt)` (see [DDL](ddl.md) and [Lifecycle](lifecycle.md)).
   - `PKIndexGuard.Acquire` translates both into `*redo.WaitRequiredError`. If a single vchannel's decider closes during `Wait` (for example after `DropCollection` or `DropIndex`), `Wait` returns `nil` so `redo` re-enters safely without fencing the whole PChannel.
   - `lock` releases the vchannel and global locks on return; `redo` catches `*redo.WaitRequiredError`, suspends any outer admission lock via `interceptors.WaitOutsideAppend`, waits (respecting caller cancellation and `GracefulClose`), and retries the append loop.

3. **`shard` interceptor (delete-effect pruning & upgrade) & `timetick` handoff**:
   - On collections with `ttl_field` configured (`target.TTLField != nil`), `PKIndexGuard.Acquire` reads only the single `TIMESTAMPTZ` column from the `Insert V2` / `Upsert V2` payload via `message.ReadInsertOrUpsertColumn` (without decoding other scalar/vector columns), derives per-row UTC microsecond expirations (`dedup.ExtractTTLFieldExpirations`), and passes them into `Decider.Decide` so in-flight entries carry the exact same expiration semantics as persisted `17`-byte `0x02` entries.
   - On `DropPartition` (`handleDropPartition`), after the exclusive WAL append succeeds, `shard` arms `OnObserveBarrier(vchannel, msg.TimeTick())` so any subsequent write waits until WAL recovery observe records the dropped partition marker into `Decider.SetDroppedPartitions` before probing.
   - On `Insert V2` (`RejectOnConflict=true`), when one or more primary keys hit live (unexpired, non-dropped) rows, `Decide` immediately calls `abort()` to release all in-flight key locks and returns the conflicting row indices via `WriteIntent.ConflictIndices()`. `PKIndexGuard.Acquire` returns `STREAMING_CODE_PRIMARY_KEY_DUPLICATE` (reporting vchannel, conflict count, and first batch offset without raw primary key values) before `RowLock`, `TimeTick`, `shard`, or physical WAL append runs; zero rows are written. When zero live keys collide:
     - If all keys are absent (or belong to dropped partitions), `Insert V2` passes through zero-copy.
     - If one or more keys hit expired-but-uncompacted TTL rows, `Decide` returns those keys via `WriteIntent.CompanionDeletePKs()`, and `shard` upgrades the `Insert V2` via `message.WithUpsertDeleteEffects` to an `Upsert V2` carrying an `AllPartitions` delete effect for those expired PKs (closing Bounded/Eventually torn reads and CDC secondary replication-lag duplicates).
   - On `Upsert V2` (`RejectOnConflict=false`), in `handleInsertOrUpsert`, after schema validation, optional function materialization, and row sizing, and **before** `AssignSegments`:
     - When all existing `DeleteEffects` target only primary keys within `rows.PrimaryKeys` (true for all Proxy-produced Upserts on `KV(unique=true)` collections), `shard` replaces them with ONLY a single `AllPartitions` delete effect for `companionDeletePKs`, or with empty `DeleteEffects` (`DeleteRows = 0`) when `len(companionDeletePKs) == 0`. This prunes useless delete effects for absent primary keys (avoiding redundant L0 deltalog writes and unnecessary `TransformingTimetick` advances in `QueryMVCCManager` / `TransformLog`) and eliminates redundant partition-scoped duplicates while still covering cross-partition overwrites.
     - If existing `DeleteEffects` already match `AllPartitions(companionDeletePKs)` exactly (or both are empty), no rewrite occurs (zero-copy).
     - Otherwise, `message.WithUpsertDeleteEffects` builds a derived `Upsert V2` without mutating the original `msg`: field-1 `InsertRows` and field-3 `PartialUpdateCas` bytes are copied unchanged without decoding ordinary column values, `_puc` and other properties are cloned, `fastpb.CompactDeleteEffects` compacts full-batch deletes to `AllInsertedKeys`, encryption (if enabled) re-encrypts the derived payload and updates `_ch`, and `DeleteRows` is updated in the header (so `RecordDelete` is skipped when pruned to zero).
     - If an `Upsert V2` carries any delete key outside `rows.PrimaryKeys` (or an unrecognized delete-effect scope), `PKIndexGuard.Acquire` explicitly rejects it with `UnrecoverableError` before acquiring key locks rather than preserving untracked delete effects.
     - **Companion delete sizing**: Because `companionDeletePKs` is always a subset of the source batch's inserted primary keys, it is emitted as a single `AllPartitions` `UpsertDeleteEffect` rather than split by Proxy's `maxDeleteSize`; total size remains bounded by the source message's `maxInsertSize` and WAL record chunking.
   - Because the original `msg` is never mutated, if `AssignSegments` or the downstream append fails or triggers `ErrRedo`, the derived `outMsg` is simply discarded and `redo` retries on the untouched original message without any undo state.
   - Right before dispatching `appendOp(ctx, outMsg)`, `shard` records `outMsg` in `utility.ExtraAppendResult` via `utility.SetAppendResultMessage(ctx, outMsg)`. `timetick` consumes and clears it (`utility.TakeAppendResultMessage(ctx)`) after `append` returns, so on success `IntoImmutableMessage(msgID)` (`Acker.Ack` -> `WriteAheadBuffer` -> `QueryMVCCManager.Publish`) and `MVCCManager.UpdateMVCC` observe the rewritten `Upsert V2` (with pruned `DeleteRows`), while failed attempts clear the field cleanly. CDC forwards the primary's rewritten `Upsert V2` verbatim so secondaries apply the exact same rows and pruned delete effects without re-probing.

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
3. Once all predecessors settle, `Decide` checks the newest settled predecessor in the key queue in O(1) (`items[pending-1]`, tracking `KindPut` with `PartitionID` and optional `Expiration`, as well as `KindDelete`) and probes the engine (`codec.DecodePKEntry`, supporting both `9`-byte `0x01` and `17`-byte `0x02` entries) for remaining keys. Both in-flight entries and engine entries are filtered against:
   - **Dropped partitions**: an entry whose `PartitionID` is in the vchannel's active dropped-partition set (published lock-free via `Decider.SetDroppedPartitions`) is treated as absent.
   - **Conservative WAL-clock TTL expiration**: `KindDelete` and `Upsert` (`RejectOnConflict=false`) are **TTL-agnostic** (filtering only by dropped partitions and target `PartitionID`) so explicit deletes on expired-but-uncompacted rows are never skipped and `Upsert` preserves its `AllPartitions` delete effect on expired-but-uncompacted rows. On `Insert` (`RejectOnConflict=true`), `Decide` evaluates TTL expiration against the conservative cluster-TSO WAL clock `max(observedTT, WriteAheadBuffer.LatestTimeTick())` (updated by persisted and volatile TimeTick heartbeats even on idle channels in replica-recovery mode, without advancing `inflightSet.observed` or weakening Rule A). An entry with `HasExpireAt=true` (or an in-flight `collection.ttl.seconds` entry whose effective expiration is `ExpireAtUsFromTimeTick(commitTT, ttlSeconds)`, rounding `physMs++` when logical bits are non-zero) is classified as an expired hit once `entry.IsExpired(safeNowUs)` holds (`safeNowUs = physical_ms(clockTT) * 1000 >= ExpireAtUs`). Entries with `HasExpireAt=false` (e.g. `NULL` `ttl_field`) never expire. Because `clockTT <= newWriteTT`, a write never treats a still-live row as expired; an expired hit allows `Insert` to proceed and upgrades it to an `Upsert V2` with an `AllPartitions` companion delete so Bounded/Eventually readers and CDC secondaries never observe duplicate rows. DataCoord compaction retains expired `0x02` entries for a hardcoded 7-day grace window (`expire_before_us = min(checkpointTT, nowTSO) - 7d`) covering non-iterator `BeginTs`/`ReadTimestamp` read windows, `Bounded` staleness, cross-cluster clock skew, and CDC replication lag including `SwitchOver` (assuming CDC lag remains below 7 days); read-side `ttl_field` filtering under non-`Strong` consistency relies on Proxy deriving `EntityTtlPhysicalTime` from the request timestamp (`BeginTs`) rather than `GuaranteeTimestamp`.
4. Because `Decide` runs before `TimeTick` allocation, a later writer on the same key is guaranteed to start timestamp allocation only after the earlier writer's append has completed and obtained an earlier `TimeTick`.

### Intent Resolution (`Appended` / `NotAppended`)

Every `WriteIntent` returned by `Decide` must be resolved exactly once by `lock`'s deferred release callback (or released immediately inside `Decide` on zero-match `KindDelete` or rejected-conflict `KindPut`):

- **`Appended(tt)`** (`appendErr == nil`): Marks the entry committed with its WAL `TimeTick` (for `KindDelete` with partial matches, `commitSubset` commits only the surviving filtered keys) and unblocks waiters. The keys remain visible in the in-flight set until `Observe(tt, pks)` removes them. Panics if called on a zero-match `KindDelete` or rejected-conflict `KindPut` intent.
- **`NotAppended()`** (`appendErr != nil`): Removes the entry immediately and unblocks waiters (safe no-op on already-aborted zero-match or rejected-conflict intents). Physical WAL append failures synchronously fence / mark the WAL unavailable at `wal_adaptor` rather than keeping an `InDoubt` intent, so no subsequent write can read stale state after an uncertain append outcome.

## Retry, Fencing, and Lost-ACK Safety

- **Single-VChannel atomicity, cross-VChannel independence**: A duplicate rejection inside `PKIndexGuard.Acquire` aborts the entire vchannel batch with zero rows written. Cross-vchannel inserts follow Milvus's standard non-2PC shard dispatch; `evaluateSplitAppend` prioritizes `ErrServiceWriteOutcomeUnknown` over `ErrDuplicatePrimaryKey`, and partial commits preserve `ErrDuplicatePrimaryKey` (a non-retriable `InputError` that does not trigger automatic client replay).
- **Lost-ACK retry safety**:
  - When an `Idempotency-Key` (`_ik`) is present and in the bounded deduplication window, the outermost `idempotency` interceptor returns the cached success before `lock`/`PKIndexGuard` executes.
  - Without `_ik` (or after window eviction), `ResumableProducer` promotes `STREAMING_CODE_PRIMARY_KEY_DUPLICATE` to `AppendOutcomeUnknown` whenever an earlier append attempt had an uncertain outcome (`commitsOnAppend && hadUncertainAttempt`), so Proxy returns `merr.ErrServiceWriteOutcomeUnknown` instead of a false `ErrDuplicatePrimaryKey`.
- **Fenced / shutting-down WAL guard**: Because a rejected-conflict `Insert` (like a 0-match `Delete`) returns before the physical WAL append closure, `wal_adaptor` rewrites `STREAMING_CODE_PRIMARY_KEY_DUPLICATE` to `ChannelFenced` or `OnShutdown` if the WAL became fenced or unavailable while the writer was queued behind a failing predecessor, preventing stale-engine false duplicate rejections.

## Observability

- **Metrics**:
  - `milvus_streamingnode_pkindex_probed_keys_total{node_id, result="hit"|"miss"}` (counts rejected conflicts as probe hits)
  - `milvus_streamingnode_pkindex_companion_delete_keys_total{node_id}` (incremented only on durable append)
  - `milvus_streamingnode_pkindex_delete_filtered_keys_total{node_id}` (keys filtered out by delete verification)
  - `milvus_streamingnode_pkindex_duplicate_rejected_total{node_id}` (insert batches rejected due to duplicate primary keys)
  - `milvus_streamingnode_pkindex_decide_duration_seconds{node_id}`
  - `milvus_streamingnode_pkindex_lock_wait_duration_seconds{node_id}`
