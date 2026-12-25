# MEP: Primary key index recovery at the WAL open

- **Created:** 2026-10-16
- **Updated:** 2026-12-10
- **Author(s):** @bigsheeper
- **Status:** Under Review
- **Component:** StreamingNode, `internal/streamingnode/server/pkindex`
- **Related Issues:** #52305, #54364
- **Related work:** [handover](handover.md), [write path](write-path.md), [core library](core-library.md), [manifest service](manifest.md)

## Summary

When a WAL opens, its recovery storage recovers the primary key index of
the pchannel. It opens the index of every indexed collection and reads the
manifests of the vchannels. The index is a resident module of the recovery
storage: the observe of the storage applies every persisted WAL message to
the index, from the global checkpoint of the pchannel to the recovery
barrier and then live, through one code path. The WAL opener adapts
`RecoverySnapshot.PKIndex` into `InterceptorBuildParam.PKIndexLookup` so
the write path decides writes without writing the engine itself. Committed
table sets are installed in the background, and writes on a vchannel wait
outside the WAL lock until its install finishes. The oldest write that an
index has not committed holds the WAL checkpoint back, so WAL truncation
never drops a write the index does not have.

## Motivation

WAL recovery replays one stream from the global checkpoint of the pchannel
to the recovery barrier and continues the same stream live. Each component
skips the messages it has already persisted and applies the rest. The index
of a vchannel knows its own durable frontier from its manifest
(`checkpoint_time_tick`, see [handover](handover.md)). Without this change:

- Reopening a WAL would lose writes between a vchannel's manifest
  checkpoint and the recovery barrier (the local engine directory is wiped
  on open).
- WAL truncation would not respect uncommitted primary key index writes, so
  a later replay could not rebuild them.
- The `Index.Apply` and `ObserveTimeTick` paths introduced by
  [handover](handover.md) had no caller in `RecoveryStorage`, and the WAL
  opener did not populate `InterceptorBuildParam.PKIndexLookup`.

One pchannel after a restart:

```text
global checkpoint of the pchannel     80
recovery barrier                     150
vchannel A: manifest checkpoint      100   committed tables cover tt <= 100
vchannel B: no manifest                    a collection that never handed over

observe delivers tt 80..150, then live messages:
  A skips tt <= 100, applies (100, 150] and live   committed tables cover <= 100
  B applies (80, 150] and live                     engine starts empty
```

## Lifecycle and Ownership

`openRWWAL` (`internal/streamingnode/server/wal/adaptor/opener.go`) executes:

```text
openRWWAL
  sendFirstTimeTick             appends the initial RecoveryBarrier
  RecoverRecoveryStorage
    recoverRecoveryInfoFromMeta reads checkpoint, VChannelMetas, SegmentMetas
    initRecoveryModules         pkindex.Recover: opens indexes, reads manifests
    runBoundedRecovery          replays stream from global checkpoint to barrier
      observeModulesMessage     Recovery.ObserveMessage for every persisted message
      at the barrier            Recovery.Run: submits background installs, starts handover driver
    buildInitialRecoverySnapshot RecoverySnapshot.PKIndex = Recovery
  opener                        adapts RecoverySnapshot.PKIndex into InterceptorBuildParam.PKIndexLookup and ReplicateManager.OnPromote
  adaptImplsToRWWAL             builds shard/lock interceptors using PKIndexLookup
  close(liveReady)              same scanner continues live through observeMessage

background
  consumeDirtySnapshot          summaryThrough = min(summary.LastAcked, Recovery.LastAcked)
  handover driver               executes handovers (size, tail, soft pressure, stall, flush)
  install task per Index        reconciles sst/, downloads missing/mismatched SSTs, installs, MarkReady
  closeRecoveryResources        Recovery.Close on every exit path
```

Ownership:

- `recoveryStorageImpl` owns `*pkindex.Recovery` alongside
  `walsummary.Manager` and `vchannel.PChannelRecoveryManager`. It creates
  it in `initRecoveryModules`, feeds every persisted message in
  `observeModulesMessage` (and non-persisted TimeTicks via
  `ObserveVolatileTimeTick`), calls `Run` at the barrier, includes
  `LastAcked()` in `consumeDirtySnapshot`, and closes it in
  `closeRecoveryResources` (covering normal close, failed open, cancelled
  open, and WAL switch).
- `RecoverySnapshot.PKIndex` hands `*pkindex.Recovery` to `opener.go`, which
  wraps it in a narrow `pkIndexWALAdapter` implementing
  `interceptors.PKIndexLookup` (plus `OpenCollection` for live
  `CreateCollection` and `ReportCorrupted` for read-path `ErrCorrupted`) and
  wires `WaitUntilAll` into `ReplicateManagerRecoverParam.OnPromote`.
  `Manager.Get` is removed; `Manager` retains its pchannel map only for node
  shutdown cleanup.

Lock order is strictly `r.mu -> pkindex.Recovery.mu / PChannelIndexManager.mu -> Index locks -> dedup.Decider mutex`:

- `pkindexTailLocked` reads `tailController` and `ackTracker` (which have
  their own locks) while `r.mu` is held; it never calls `Metrics()`.
- Closing the index of a dropped collection waits for any running handover
  upload, so `ObserveMessage` returns an `after func(context.Context)`
  closure that `observeMessage` executes on the same goroutine immediately
  after releasing `r.mu` and before observing the next message.

## Package Layout

```text
wal/recovery  ──▶  streamingnode/server/pkindex  ──▶  internal/pkindex/dedup
                   (Recovery, RecoveryParam,           (Observe)
                    recovery.go, recovery_install_task.go,
                    observe.go, sst_store.go, contract.go)
wal/adaptor   ──▶  streamingnode/server/pkindex (pkIndexWALAdapter -> interceptors.PKIndexLookup)
```

All pchannel-level recovery code lives directly in `internal/streamingnode/server/pkindex`:

- `recovery.go`: `Recovery`, `RecoveryParam`, `Recover` (including batched manifest lookup and bounded parallel body reads), `Run`, `Close` (with corruption wipe), `LastAcked`, and `Manager`.
- `recovery_install_task.go`: background `installTask` plus index-level `setCommitted` and `install`.
- `observe.go`: unified `ObserveMessage` and `ObserveVolatileTimeTick`, WAL message projection/decoding, and fatal error classification.
- `sst_store.go` and `contract.go`: size-checked `resolveLocal`, `reconcileDir`, and `ManifestReader` embedded in `Committer`.

## Recovery Steps

1. **Open indexes (`Recover`)**: creates `PChannelIndexManager` with
   `Seed = checkpoint.TimeTick` (driver not started yet) and sequentially
   opens an `Index` for each `NORMAL` vchannel in `VChannelMeta` whose
   `CollectionInfo.PkIndex` is set (matching its `IndexId`, `FieldId`, and
   `CheckpointTimeTick`). `openIndex` stores local files under
   `<root>/<vchannel>/<indexID>/{engine,sst}`, wipes only `engine/`, and keeps
   `sst/` for warm start.
2. **Manifest lookup (`lookupManifests`)**: synchronously batches
   `Committer.GetRecoveryManifests` (up to `MaxRecoveryManifests = 1000`
   refs per call) without claiming the pchannel (fencing happens on
   `CommitFlush` via streaming coordinator pchannel meta), then reads
   manifest bodies in parallel with `Committer.ReadManifest` bounded by
   `defaultManifestReadConcurrency` (64). Each
   body version is verified against its pointer. Indexes with a manifest
   call `setCommitted(view)` and remain unready until installed; indexes
   without a manifest call `MarkReady` immediately.
3. **Unified observe apply (`ObserveMessage`)**:
   - **Insert V2 & Upsert V2**: decodes only the row projection via
     `message.ReadInsertOrUpsertProjection` (sharing the immutable body
     cache without decoding ordinary scalar/vector columns) and maps each
     row's primary key to its partition's `SegmentAssignment.SegmentId`.
     For `Upsert V2`, only `DeleteEffects` with `Scope == AllPartitions`
     produce tombstones (`PartitionId`-scoped effects are skipped).
   - **Legacy Insert V1**: retained for historical WAL replay compatibility.
   - **Delete**: writes tombstones for all post-enable `Delete` messages
     (both `AllPartitions` deletes and write-path-verified single-partition
     deletes, whose surviving keys were already matched against their stored
     `PartitionID` on the write path). Pre-enable / pre-checkpoint messages are
     skipped before `writeOf`.
   - **Transactions (`MessageTypeTxn`)**: preserved for oversized split
     deletes and historical WAL replay; all bodies are merged into a single
     `pkindex.Write` at `Commit().TimeTick()`, applied in one engine batch
     with tombstones before puts.
   - **Replicated messages**: applied identically so secondary clusters keep
     their primary key indexes up to date.
   - **TimeTick, MVCCBarrier, AlterWAL & RecoveryBarrier**: persisted
     TimeTicks, `MVCCBarrier`, `RecoveryBarrier`, and linked `WALSwitch`
     (`AlterWAL`) messages call `ObserveTimeTick(tt, tail)` (advancing
     persisted `lastObserved` and `observedTT`, waking `WaitObserved` and
     `Decider.Observe`, and evaluating handover triggers); `AlterWAL` also
     calls `RequestFlushAll`. Non-persisted TimeTick confirmation barriers
     (`message.IsTimeTickConfirmBarrier`, covering both `TimeTick` and
     `MVCCBarrier`) call `ObserveVolatileTimeTick(tt)`, which advances
     `observedTT` (waking `WaitObserved`) and calls `Decider.Observe(tt, nil)`
     to release `WaitUntil` waiters without moving persisted `lastObserved` or
     `LastAcked`.
   - **CDC secondary promotion**: when `AlterReplicateConfig` transitions a
     cluster from secondary to primary, `ReplicateManager` invokes
     `pkIndexWALAdapter.OnPromote(promotionTT)` (pchannel-wide `WaitObserved`
     barrier) so native writes wait for live observe to process all previously
     replicated DDL and DML messages up to promotion before deciding.
   - **ManualFlush & FlushAll**: call `RequestFlush` / `RequestFlushAll`.
   - **CreateIndex / DropIndex / TruncateCollection / DropCollection**:
     `CreateIndex(KV)` on a data vchannel marks the vchannel pending on the
     append path (`pkIndexWALAdapter.OnCreateIndexPending`) so concurrent
     writes wait outside the WAL lock via `*redo.WaitRequiredError`
     (`WaitObserved`) until observe decides. In observe, `vchannel` decides
     whether `ever_written == NEVER` and sets `pk_index`, after which
     `observeCreateIndex` opens the `Index` and marks it ready. `DropIndex(KV)`
     records a drop barrier on append (`OnDropIndexAppended`) so writes stop
     using the dropped index immediately, and observe detaches it
     (`observeDropIndex`), returning an `after` closure to close the index and
     remove `<root>/<vchannel>/<indexID>` outside `r.mu`.
     `TruncateCollection` resets the open index in place via `ResetIndex` (see
     [ddl.md](ddl.md) and [lifecycle.md](lifecycle.md)). `DropCollection`
     detaches any index on the vchannel and removes `<root>/<vchannel>` in the
     `after` closure.
4. **Background install (`Run` + `installTask`)**: at the recovery barrier,
   `Run` submits one `installTask` per surviving index with a manifest to
   `nodeScheduler` (configured with `nodescheduler.WithBackoff`) and starts
   the handover driver. Each `Execute` call runs a single `Index.install`
   attempt and returns `nodescheduler.ErrDelay` on retryable errors so the
   shared scheduler worker is released during backoff. `Index.install` removes
   unlisted/partial files from `sst/`, reuses local SSTs whose file size
   matches `sst.Info.Size`, downloads missing or size-mismatched SSTs,
   calls `eng.InstallCommitted`, clears the startup manifest view, and marks
   the index ready (closing the `ready` channel to unblock writers waiting
   outside the WAL lock).
5. **Truncation linkage**: `consumeDirtySnapshot` bounds
   `ackTracker.CheckpointThroughWithCount` with
   `min(summaryManager.LastAcked(), pkindex.LastAcked())`.

## Failure Handling

- **Startup (`Recover` and replay before `Run`)**: fatal manifest errors
  (`ErrFenced`, `ErrRejected`, `ErrCorrupted`, contract/version mismatch)
  fail WAL open immediately; transient errors retry with backoff until the
  open context ends. Engine write errors before `Run` are recorded and
  returned by `Run` to fail WAL open; `closeRecoveryResources` closes all
  opened indexes.
- **Live observe errors (after `Run`)**: sets `stopped = true` so no
  subsequent writes are applied and `lastObserved` never advances past a
  skipped write. Errors observed while the WAL/observe context is already
  closing (`ctx.Err() != nil`, `Recovery` closed, or `PChannelIndexManager`
  closed) are logged at Info without calling `OnFatal`. All other errors —
  including cancellation/deadline or closed errors from a downstream
  dependency while the WAL is still active — are classified (`corrupted`,
  `closed`, `canceled`, `io`, `unavailable`, `other`), counted in
  `pkindex_fatal_total{node_id, class}`, and forwarded to `OnFatal` to mark
  the WAL unavailable.
- **Cold start after corruption**: `ErrCorrupted` during observe,
  `installTask`, or write-path `Decide` (`ReportCorrupted`) records the
  vchannel in `Recovery.wipe` and triggers `OnFatal`; `Close` removes the
  vchannel's entire local directory after draining install tasks and closing
  the engine so the next open downloads cleanly from the manifest.
- **Malformed persisted body & terminal decode errors**:
  `message.ErrMalformedBody` or unreadable primary keys in a persisted message
  panic (matching `MustBody` across other `RecoveryStorage` modules).
  Transient cipher failures are retried inside `message.decodePayload`
  (`decryptPayloadWithRetry`) until `ctx` ends; terminal frame/cipher errors
  return immediately so startup fails WAL open and live observe triggers
  `OnFatal` instead of spinning under `r.mu`.

## Metrics

- `milvus_streamingnode_pkindex_fatal_total{node_id, class}`: counts fatal
  observe and install errors that mark a WAL unavailable.

## Out of Scope / Follow-up

- Switching index enablement from `CreateCollection` to
  `CreateIndex(index_type="KV", unique="true")` with per-vchannel `ever_written`
  tracking and `DropIndex` / `TruncateCollection` lifecycle handling.
- Injecting the concrete manifest service RPC `Committer` adapter in
  `streamingnode/server/pkindex.go`.
- Compaction manifest refresh and on-demand / lazy SST recovery.
