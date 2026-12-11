# MEP: Primary key index recovery at the WAL open

- **Created:** 2026-10-16
- **Updated:** 2026-12-10
- **Author(s):** @bigsheeper
- **Status:** Under Review
- **Component:** StreamingNode, `internal/streamingnode/server/pkindex/recovery`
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
    initRecoveryModules         pkrecovery.Recover: opens indexes, reads manifests
    runBoundedRecovery          replays stream from global checkpoint to barrier
      observeModulesMessage     Recovery.ObserveMessage for every persisted message
      at the barrier            Recovery.Run: submits background installs, starts handover driver
    buildInitialRecoverySnapshot RecoverySnapshot.PKIndex = Recovery.Manager()
  opener                        adapts RecoverySnapshot.PKIndex into InterceptorBuildParam.PKIndexLookup
  adaptImplsToRWWAL             builds shard/lock interceptors using PKIndexLookup
  close(liveReady)              same scanner continues live through observeMessage

background
  consumeDirtySnapshot          summaryThrough = min(summary.LastAcked, Recovery.LastAcked)
  handover driver               executes handovers (size, tail, soft pressure, stall, flush)
  install task per Index        reconciles sst/, downloads missing/mismatched SSTs, installs, MarkReady
  closeRecoveryResources        Recovery.Close on every exit path
```

Ownership:

- `recoveryStorageImpl` owns `*pkrecovery.Recovery` alongside
  `walsummary.Manager` and `vchannel.PChannelRecoveryManager`. It creates
  it in `initRecoveryModules`, feeds every persisted message in
  `observeModulesMessage` (and non-persisted TimeTicks via
  `ObserveVolatileTimeTick`), calls `Run` at the barrier, includes
  `LastAcked()` in `consumeDirtySnapshot`, and closes it in
  `closeRecoveryResources` (covering normal close, failed open, cancelled
  open, and WAL switch).
- `RecoverySnapshot.PKIndex` hands the `*pkindex.PChannelIndexManager` to
  `opener.go`, which wraps it in a narrow `pkIndexWALAdapter` implementing
  `interceptors.PKIndexLookup` (and `OpenCollection` for live
  `CreateCollection`). `Manager.Get` is removed; `Manager` retains its
  pchannel map only for node shutdown cleanup.

Lock order is strictly `r.mu -> pkrecovery.Recovery.mu / PChannelIndexManager.mu -> Index locks -> dedup.Decider mutex`:

- `pkindexTailLocked` reads `tailController` and `ackTracker` (which have
  their own locks) while `r.mu` is held; it never calls `Metrics()`.
- Closing the index of a dropped collection waits for any running handover
  upload, so `ObserveMessage` returns an `after func(context.Context)`
  closure that `observeMessage` executes on the same goroutine immediately
  after releasing `r.mu` and before observing the next message.

## Package Layout

```text
wal/recovery  ──▶  pkindex/recovery   ──▶  streamingnode/server/pkindex  ──▶  internal/pkindex/dedup
                   (Recovery, Param,       (Manager, PChannelIndexManager,    (Observe)
                    manifests, observe,     ManifestReader, Index, sstStore,
                    installTask)            Write, SetCommitted, Install)
wal/adaptor   ──▶  streamingnode/server/pkindex (pkIndexWALAdapter -> interceptors.PKIndexLookup)
```

- `internal/streamingnode/server/pkindex` holds the index-level recovery
  primitives (`recovery.go`: `Index.SetCommitted`, `Index.Install`;
  `sst_store.go`: size-checked `resolveLocal` and `reconcileDir`;
  `contract.go`: `ManifestReader` embedded in `Committer`; `pk.go`:
  `PKsOf`).
- `internal/streamingnode/server/pkindex/recovery` holds the pchannel-level
  recovery module (`Recover`, `ObserveMessage`, `ObserveVolatileTimeTick`,
  `Run`, `LastAcked`, `Manager`, `Close`, and `installTask`). It uses only
  the exported API of `streamingnode/server/pkindex` and translates WAL
  messages into `pkindex.Write`.

## Recovery Steps

1. **Open indexes (`Recover`)**: creates `PChannelIndexManager` with
   `Seed = checkpoint.TimeTick` (driver not started yet) and sequentially
   opens an `Index` for each `NORMAL` vchannel in `VChannelMeta` with a
   non-autoID `Int64` or `VarChar` primary key. `openIndex` wipes only the
   `engine/` directory and keeps `sst/` for warm start.
2. **Manifest lookup (`lookupManifests`)**: synchronously batches
   `Committer.GetRecoveryManifests` (up to `MaxRecoveryManifests = 1000`
   refs per call) without claiming the pchannel (fencing happens on
   `CommitFlush` via streaming coordinator pchannel meta), then reads
   manifest bodies in parallel with `Committer.ReadManifest` bounded by
   `streaming.pkindex.recovery.manifestReadConcurrency` (default 64). Each
   body version is verified against its pointer. Indexes with a manifest
   call `SetCommitted(view)` and remain unready until installed; indexes
   without a manifest call `MarkReady` immediately.
3. **Unified observe apply (`ObserveMessage`)**:
   - **Insert V2 & Upsert V2**: decodes only the row projection via
     `message.ReadInsertOrUpsertProjection` (sharing the immutable body
     cache without decoding ordinary scalar/vector columns) and maps each
     row's primary key to its partition's `SegmentAssignment.SegmentId`.
     For `Upsert V2`, only `DeleteEffects` with `Scope == AllPartitions`
     produce tombstones (`PartitionId`-scoped effects are skipped).
   - **Legacy Insert V1**: retained for historical WAL replay compatibility.
   - **Delete**: writes tombstones only when `PartitionID == common.AllPartitionsID`.
     Single-partition deletes are skipped so a delete in one partition
     cannot remove a key still alive in another partition, preserving the
     invariant that the index is a superset of live primary keys.
   - **Transactions (`MessageTypeTxn`)**: preserved for oversized split
     deletes and historical WAL replay; all bodies are merged into a single
     `pkindex.Write` at `Commit().TimeTick()`, applied in one engine batch
     with tombstones before puts.
   - **Replicated messages**: applied identically so secondary clusters keep
     their primary key indexes up to date.
   - **TimeTick & RecoveryBarrier**: persisted TimeTicks and barriers call
     `ObserveTimeTick(tt, tail)` (advancing `lastObserved`, retiring
     in-doubt entries on every `Decider`, and evaluating handover
     triggers). Non-persisted TimeTicks call `ObserveVolatileTimeTick(tt)`,
     which only calls `Decider.Observe(tt, nil)` to release `WaitUntil`
     waiters without moving `lastObserved` or `LastAcked`.
   - **ManualFlush & FlushAll**: call `RequestFlush` / `RequestFlushAll`.
   - **CreateCollection / DropCollection**: live `CreateCollection` opens
     the index synchronously in `shardInterceptor.handleCreateCollection`
     after append succeeds (under the vchannel exclusive lock) and observe
     performs get-or-create. `DropCollection` removes the target in observe
     and returns an `after` closure to close the index and remove its local
     directory outside `r.mu`.
4. **Background install (`Run` + `installTask`)**: at the recovery barrier,
   `Run` submits one `installTask` per surviving index with a manifest to
   `nodeScheduler` and starts the handover driver. `Index.Install` removes
   unlisted/partial files from `sst/`, reuses local SSTs whose file size
   matches `sst.Info.Size`, downloads missing or size-mismatched SSTs,
   calls `eng.InstallCommitted`, and marks the index ready (closing the
   `ready` channel to unblock writers waiting outside the WAL lock).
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
  skipped write. `engine.ErrClosed` and context cancellation are logged at
  Info (WAL closing). Other errors are classified (`corrupted`, `io`,
  `unavailable`, `other`), counted in `pkindex_fatal_total{node_id, class}`,
  and forwarded to `OnFatal` to mark the WAL unavailable.
- **Cold start after corruption**: `ErrCorrupted` during either observe or
  `installTask` records the vchannel in `Recovery.wipe`; `Close` removes
  the vchannel's entire local directory after closing the engine so the
  next open downloads cleanly from the manifest.
- **Malformed persisted body**: `message.ErrMalformedBody` or unreadable
  primary keys in a persisted message panic (matching `MustBody` across
  other `RecoveryStorage` modules). Transient decode errors (for example,
  temporary KMS unavailability) retry with backoff until `ctx` ends.

## Configuration and Metrics

- `streaming.pkindex.recovery.manifestReadConcurrency` (default `64`,
  startup-only): bounds parallel manifest body reads during WAL open.
- `milvus_streamingnode_pkindex_fatal_total{node_id, class}`: counts fatal
  observe and install errors that mark a WAL unavailable.

## Out of Scope / Follow-up

- Switching index enablement from `CreateCollection` to
  `CreateIndex(index_type="PRIMARY_KEY")` with per-vchannel `ever_written`
  tracking and `DropIndex` / `TruncateCollection` lifecycle handling.
- Injecting the concrete manifest service RPC `Committer` adapter in
  `streamingnode/server/pkindex.go`.
- Compaction manifest refresh and on-demand / lazy SST recovery.
