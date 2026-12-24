# `CreateAllSnapshots`: Cluster-Wide Single-Barrier Snapshot Creation

- **Feature DRI:** Pending designation
- **Primary Approver:** Pending designation
- **Independent Approver:** Pending designation
- **Design Review:** Pending scheduling

## 1. Background & Motivation

Creating a snapshot for a single collection (`CreateSnapshot`) broadcasts a collection-scoped WAL message with `AckSyncUp` and executes snapshot generation + persistence in the DataCoord ACK callback.

Profiling a multi-collection cluster (~382 ms per `CreateSnapshot` call) shows that **~98% of the latency is spent waiting on WAL sync and TimeTick confirmation**, while snapshot generation and persistence itself takes only ~4 ms:

| Phase | Observed Latency |
| --- | ---: |
| Proxy receive to broadcast start | ~1 ms |
| WAL append & Woodpecker batch sync (`maxInterval = 200 ms`) | ~172 ms |
| TimeTick sync & persistence (`timeTickInterval = 200 ms`) | ~201 ms |
| Consume & BroadcastAck | ~2 ms |
| `GenSnapshot` + inline metadata JSON + etcd 2PC commit | ~4 ms |
| Network / misc overhead | ~3 ms |

When backing up a cluster with thousands to tens of thousands of collections by invoking `CreateSnapshot` per collection, every collection pays the WAL flush and TimeTick wait independently ($O(N)$ WAL barriers), severely limiting cluster-wide backup throughput. Because this design produces ordinary per-collection `SnapshotInfo` records readable through the existing single-collection Snapshot APIs (`ListSnapshots`, `DescribeSnapshot`, `RestoreSnapshot`, `DropSnapshot`), its target scale is clusters up to tens of thousands of collections (~50k); scaling to 100k–1M collections requires a separate cluster-level snapshot manifest model with $O(1)$ MetaKV keys.

## API and data boundary

On a standalone/non-replicating primary cluster with `dataCoord.snapshot.batchCreateEnabled = true`, `CreateAllSnapshots(name, description, compaction_protection_seconds)` returns a status and a durable job ID. The feature is disabled by default so rolling upgrades cannot broadcast `CreateAllSnapshots` before all StreamingNodes support the new message type. On a cluster with a CDC replicate topology, `CreateAllSnapshots` is rejected with `ErrOperationNotSupported` under `ExclusiveCluster` until batch snapshot replication is supported (per `replicate.md`). Poll `GetCreateAllSnapshotsState(job_id)` for state, progress, failure reason, timestamps and collection counts. The API reports start time in Unix milliseconds and elapsed time in milliseconds. Both calls require the global `PrivilegeCreateAllSnapshots` privilege. Clients can read each ordinary snapshot after that collection commits. A partial failure leaves the successful snapshots available.

The target set consists of collections in Created state at the control-channel fence. Data uses the WAL position of each collection VChannel's PChannel. Schema, partition definitions and index definitions come from the collection at materialization time; `GenSnapshot` verifies that every captured index references a field present in the captured schema and that `SchemaVersion` did not change during capture, retrying on transient `DropField` / `AlterCollectionSchema` races so a torn schema/index pair is never committed. A collection dropped before materialization is skipped. DropCollection marks the job before retiring channel data or cleaning up the collection’s snapshots. Before DropPartition or TruncateCollection retires historical segments, DataCoord durably invalidates the affected collection in outstanding jobs. A worker checks this after selecting the data and before publishing the snapshot. The remaining collections continue. Later collection creation is excluded. Each PChannel has its own boundary.

## Admission and WAL handoff

1. DataCoord checks `dataCoord.snapshot.batchCreateEnabled`, takes `ExclusiveCluster`, validates the request, and checks the committed snapshot name index, active job names and active job limit. The collection source maintains the Created count as collection state changes. An empty cluster records a completed job and returns its ID directly.
2. For a nonempty cluster, DataCoord allocates a job ID, persists a durable pre-broadcast Pending reservation with a short 60-second lease (carrying job ID, name, description, protection duration, start time, and short lease deadline), and broadcasts one cluster-level, unreplicable `CreateAllSnapshots` message with **`BroadcastAckModeNone` (FastAck)**. The header carries only the pre-allocated job ID (`job_id = 4`; fields 1–3 reserved). Body field 1 is reserved. The encoded body is empty.
3. Because `BroadcastAckModeNone` self-acks immediately after WAL append, `ExclusiveCluster` releases without waiting for physical segment flushes or L0 materialization. StreamingNode consumes `CreateAllSnapshots` asynchronously: active growing segments flush, while idle VChannels with no pending deletes or active L0 tasks skip L0 task queueing and etcd `VChannelMeta` rewrites.
4. The callback normalizes every physical channel name, including the PChannel hosting the control channel. It updates the pre-broadcast reservation with the control TimeTick, sorted PChannel fences, target count, and the full execution deadline (`batchCreateJobTimeout`). Under `ExclusiveCluster`, all Created collections predate that fence. A repeat callback for an existing job preserves its original checkpoint. The callback wakes the checker and returns. The broadcaster releases `ExclusiveCluster` and replies to the RPC.

Broadcast count, message body size, DataCoord admission, and ACK callback work are $O(1)$ with respect to collection count (StreamingNode's pre-append interceptor still scans active growing segments on the PChannel to fence new segment allocations). The ~50k snapshot bound is a design target; full cluster-scale E2E validation remains follow-up work.

## Materialization and restart

DataCoord reloads active jobs before compaction and GC start. The checker schedules Pending and Executing jobs with exponential backoff on retries and expires terminal records. Before materializing a collection, `BatchSnapshotManager` verifies via `StreamingNodeCatalog.GetConsumeCheckpoint` (zero StreamingNode RPCs) that each PChannel hosting the collection's VChannels has published a V2 `WALCheckpoint` with `TimeTick >= fence.TimeTick`. Collections on healthy PChannels proceed immediately while collections on any stalled PChannel are deferred without advancing `CursorCollectionId` past them.

Each worker enumerates eligible live IDs once per execution attempt, sorts them and runs bounded chunks. It re-reads each collection and sorts the VChannel seek positions before calling the regular idempotent snapshot creation path. A retained active batch name is reserved against single-collection create and drop calls. This lets a replay distinguish an earlier committed batch snapshot from a conflicting user snapshot.

The job checkpoint is one MetaKV value at `datacoord-meta/batch-snapshot-job/<jobID>` (under the configured metadata root). A write advances the inclusive lower-bound cursor strictly past the contiguous completed prefix together with its succeeded, skipped and failed counts (and failure reason); collections completed or failed out of order ahead of a deferred PChannel are folded into persisted counts and reason only once the cursor passes them (or at terminal save), preventing double counting or stale error reasons on restart. Already committed snapshots reuse their IDs. A normal shutdown leaves unfinished jobs resumable. When a job hits its deadline, `BatchSnapshotManager` reconciles all remaining ambiguous snapshot IDs under a shared 15-second context derived from manager shutdown via `ReconcileCommittedSnapshot` (acquiring per-collection and per-snapshot locks with context cancellation, adopting committed snapshots—falling back to an unloaded `RefIndex` with collection-level protection (and preserving MetaKV budget) if object-storage metadata or MetaKV payload is unreadable—or fencing pending/missing records with conditional `DELETING` mutations before releasing tentative protection and MetaKV budget), clearing each reconciled ID once durable in `SnapshotMeta` while keeping persisted `SucceededCollections` strictly aligned with `CursorCollectionId` until the single terminal save releases the snapshot name reservation (and retaining pending out-of-order outcomes / finalized terminal state in memory so a failed terminal save retries with identical `succeeded`, `skipped`, and `failed` counts). A collection failure after bounded retries increments its failure count and lets other collections continue. The final job state is Failed if that count is nonzero. A job that finishes without failed collections reaches Completed at 100 percent with an empty reason. Collections removed before enumeration are reconciled against the frozen total without inflating `TotalCollections`.

DropPartition and TruncateCollection invalidations use a separate key per affected job and collection. A DDL retry can write the same marker again. Recovery reads these markers for active jobs before serving requests. Cleanup removes them before removing the terminal job record.

## Compaction, GC, and SnapshotMeta scale hardening

Protection starts before the WAL broadcast appends any PChannel fence: DataCoord persists a pre-broadcast Pending reservation with a 60-second lease (under a dedicated `snapshotBarrierMu` handoff lock) blocking compaction, L0 compaction, and external-table refresh across all collections, then updates it to the concrete PChannel fences and full job deadline when the ACK callback runs. An abandoned pre-broadcast reservation expires within 60 seconds (and is immediately released when broadcast fails with `ErrBroadcastTaskNotCreated`, including broadcaster shutdown).

Each active job protects the uncheckpointed suffix of collection IDs, including the chunk currently being processed. A known collection created or restore-completed at or after its control-channel fence is outside that barrier (using `WithBarrierTimeTick` on the broadcast and `SharedClusterResourceKey` on `CompleteRestoreCollection` recording `RestoreCompletedTs` independently of the WAL replay watermark `UpdateTimestamp`). An unknown creation time is protected conservatively. Orphan GC walks with no collection identity are blocked while any job is active. The idle fast path is an atomic load. Active checks depend on the configured number of simultaneous jobs.

DataCoord checks this barrier in compaction, backfill, external-table refresh, and GC admission and when publishing segment metadata (under a single lock order `segment manifest lock -> fieldIndexLock -> segment writer locks -> groupMu -> snapshotBarrierMu`). L0 delete compaction, Spark backfill, and external-table refresh wait only while a batch covers the collection or an individual snapshot is pending (`IsCollectionL0CompactionBlocked`); once committed, long-lived post-commit compaction protection (`compaction_protection_seconds`) continues to protect referenced segments against normal compaction without blocking L0 delete application, backfill commits, or external-table refresh. `PublishClusteringSegments` uses the single-write publication path and marks partial chunked recovery resumable when result segments are already visible.

To support thousands to tens of thousands of ordinary snapshots safely:
- `dataCoord.snapshot.smallSnapshotMaxTotalBytes` defaults to 256 MiB (explicit `0` remains unlimited) so MetaKV inline snapshots cannot exhaust etcd's quota.
- `LoadMetadataBatch` reads unloaded RefIndexes with bounded concurrency (16 workers) and rebuilds protection progressively every 256 snapshots.
- `SnapshotMeta` maintains reference-counted GC/compaction protection state for loaded snapshots so steady-state `DropSnapshot` evicts in $O(|S_{\text{dropped}}|)$ work (also pruning expired `SegmentProtectionUntil` entries while preserving longer active protections on shared segments, and falling back to a same-collection scan when recomputing an active max compaction TTL or a locked full rebuild while any RefIndex is unloaded or pending protections exist) instead of unconditional full-table $O(N)$ rebuilds.
- `recycleSnapshots` lists timed-out PENDING and DELETING snapshots in a single catalog scan.

## Configuration

| Parameter under `dataCoord.snapshot` | Default | Purpose |
| --- | ---: | --- |
| `batchCreateEnabled` | `false` | Gate enabling `CreateAllSnapshots` after all nodes are upgraded |
| `batchCreateConcurrency` | 16 | Concurrent collection materializations per job |
| `batchCreateChunkSize` | 256 | Maximum collection results in one checkpoint |
| `batchCreateJobTimeout` | 3600 | Job deadline in seconds |
| `batchCreateJobRetention` | 86400 | Terminal job retention in seconds |
| `batchCreateMaxConcurrentJobs` | 1 | Maximum active jobs admitted |
| `smallSnapshotMaxTotalBytes` | 268435456 | Logical byte budget (256 MiB) for MetaKV small snapshot payloads |

## Upgrade

Upgrade all coordinators, streaming nodes, and public client bindings before setting `dataCoord.snapshot.batchCreateEnabled = true`. Rolling back while batch jobs are active would remove their compaction and GC barrier; wait for terminal state first. Setting `batchCreateJobRetention` to `0` enables immediate terminal job cleanup, which trades away post-completion status lookup and leaves a small race window for late invalidation writes or crash-replay idempotency; keep a positive retention window in production.
