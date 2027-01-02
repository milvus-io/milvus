# `CreateAllSnapshots`: Cluster-Wide Single-Barrier Snapshot Creation

- **Feature DRI:** Pending designation
- **Primary Approver:** Pending designation
- **Independent Approver:** Pending designation
- **Design Review:** Pending scheduling

## 1. Background & Motivation

The original benchmark used a collection-scoped `AckSyncUp` message per
`CreateSnapshot` call. Current single-collection creation uses a replicable
`BARRIER` and pins a local DataView version per shard. Both paths pay for
one WAL synchronization per collection.

In that benchmark, WAL sync and TimeTick confirmation accounted for about
98% of the 382 ms per call. Snapshot generation and persistence took about
4 ms. These measurements predate CDC support.

| Phase | Observed Latency |
| --- | ---: |
| Proxy receive to broadcast start | ~1 ms |
| WAL append & Woodpecker batch sync (`maxInterval = 200 ms`) | ~172 ms |
| TimeTick sync & persistence (`timeTickInterval = 200 ms`) | ~201 ms |
| Consume & BroadcastAck | ~2 ms |
| `GenSnapshot` + inline metadata JSON + etcd 2PC commit | ~4 ms |
| Network / misc overhead | ~3 ms |

When backing up a cluster with thousands to tens of thousands of collections by invoking `CreateSnapshot` per collection, every collection pays the WAL flush and TimeTick wait independently ($O(N)$ WAL barriers), severely limiting cluster-wide backup throughput. The target is one million collections. Each collection still has an ordinary `SnapshotInfo` for `ListSnapshots`, `DescribeSnapshot`, `RestoreSnapshot` and `DropSnapshot`. Even when all segment metadata is inline, the catalog and the coordinator's live references grow linearly with collection count. Capacity planning must include those records separately from the optional MetaKV payload budget.

## API and data boundary

On a standalone cluster or the primary of a CDC topology with `dataCoord.snapshot.batchCreateEnabled = true`, `CreateAllSnapshots(name, description, compaction_protection_seconds)` returns a status and a durable job ID. The feature is disabled by default so rolling upgrades cannot broadcast `CreateAllSnapshots` before all StreamingNodes support the new message type. CDC requires StorageV3 on both clusters. Secondaries reject new requests and apply the primary’s WAL messages. Every cluster reads its own job progress, so a successful primary response does not guarantee that a secondary has finished materializing snapshots. Poll `GetCreateAllSnapshotsState(job_id)` for state, progress, failure reason, timestamps and collection counts. The API reports start time in Unix milliseconds and elapsed time in milliseconds. Both calls require the global `PrivilegeCreateAllSnapshots` privilege. Clients can read each ordinary snapshot after that collection commits. A partial failure leaves the successful snapshots available.

The primary freezes membership under the cluster DDL lock. A restore joins
the batch only if it was visible on that primary at admission. Each VChannel
uses the cut of its local PChannel. Schema, partition and index definitions
come from the collection at materialization. Standalone `GenSnapshot` checks
schema versions and index field references. CDC pages serialize their reads
with schema and index DDL through the collection resource keys.

Collections with a live KV primary key index and collections dropped before
materialization count as skips. DropCollection marks the job before retiring
channel data or cleaning up snapshots. DropPartition and TruncateCollection
durably invalidate a member before retiring its historical segments. A
standalone worker rechecks invalidations before publishing. A CDC page checks
them under the collection keys and holds those keys through the checkpoint.
Other members can still succeed. Collections created after the cut are excluded.

### Go SDK and REST v2

The Go SDK submits a job with
`client.CreateAllSnapshots(ctx, milvusclient.NewCreateAllSnapshotsOption("nightly").WithDescription("Daily backup").WithCompactionProtectionSeconds(60))`.
The selected database does not restrict the batch. Poll
`client.GetCreateAllSnapshotsState(ctx, milvusclient.NewGetCreateAllSnapshotsStateOption(jobID))`
to read the same job on the connected cluster.

| REST v2 POST path | JSON request | Successful response in `data` |
| --- | --- | --- |
| `/v2/vectordb/snapshots/create_all` | `{"snapshotName":"nightly","description":"Daily backup","compactionProtectionSeconds":60}` | `jobId` |
| `/v2/vectordb/jobs/snapshot/describe_create_all` | `{"jobId":"9007199254740993"}` | `jobId`, `snapshotName`, `state`, `progress`, `reason`, `startTime`, `timeCost`, `totalCollections`, `succeededCollections`, `skippedCollections`, `failedCollections` |

Only `snapshotName` is required on submission. Set `Accept-Type-Allow-Int64: false`
to receive the ID as a decimal string in clients that cannot represent every
64-bit integer. The state endpoint accepts a decimal string or a JSON integer.
If a job with the same name is active or a broadcast outcome is uncertain,
the Go ID or REST `data.jobId` may be positive even when submission returns an
error. Check that ID before retrying. A successful poll can report either
terminal state, `BatchSnapshotJobCompleted` or `BatchSnapshotJobFailed`.
Continue polling while `BatchSnapshotJobPending` or `BatchSnapshotJobExecuting`.

## Standalone admission and WAL handoff

1. DataCoord checks `dataCoord.snapshot.batchCreateEnabled`, takes `ExclusiveCluster`, validates the request, and checks for existing snapshot names. Only one batch job can be admitted at a time. A duplicate active name returns the existing job ID with the error. The collection source maintains the Created count as collection state changes. An empty cluster records a completed job and returns its ID directly.
2. For a nonempty cluster, DataCoord allocates a job ID, persists a durable pre-broadcast Pending reservation with a short 60-second lease (carrying job ID, name, description, protection duration, start time, and short lease deadline), and broadcasts one cluster-level, unreplicable `CreateAllSnapshots` message with **`BroadcastAckModeNone` (FastAck)**. The header carries only the pre-allocated job ID (`job_id = 4`; fields 1–3 reserved). Body field 1 is reserved. The encoded body is empty.
3. Because `BroadcastAckModeNone` self-acks immediately after WAL append, `ExclusiveCluster` releases without waiting for physical segment flushes or L0 materialization. StreamingNode consumes `CreateAllSnapshots` asynchronously: active growing segments flush, while idle VChannels with no pending deletes or active L0 tasks skip L0 task queueing and etcd `VChannelMeta` rewrites.
4. The callback normalizes every physical channel name, including the PChannel hosting the control channel. It updates the pre-broadcast reservation with the control TimeTick, sorted PChannel fences, target count, and the full execution deadline (`batchCreateJobTimeout`). Under `ExclusiveCluster`, all Created collections predate that fence. A repeat callback for an existing job preserves its original checkpoint. The callback wakes the checker and returns. The broadcaster releases `ExclusiveCluster` and replies to the RPC.

Broadcast count, message body size, DataCoord admission, and ACK callback work are $O(1)$ with respect to collection count (StreamingNode's pre-append interceptor still scans active growing segments on the PChannel to fence new segment allocations). Finishing one million collections within the default hour requires at least 278 successful collections per second, before allowing for startup, retries or failover. Validate this rate on the target cluster with its actual storage, catalog and index mix.

## Standalone materialization and restart

DataCoord reloads active jobs before compaction and GC start. The checker schedules Pending and Executing jobs with exponential backoff on retries and expires terminal records. Before materializing a collection, `BatchSnapshotManager` verifies via `StreamingNodeCatalog.GetConsumeCheckpoint` (zero StreamingNode RPCs) that each PChannel hosting the collection's VChannels has published a V2 `WALCheckpoint` with `TimeTick >= fence.TimeTick`. Collections on healthy PChannels proceed immediately while collections on any stalled PChannel are deferred without advancing `CursorCollectionId` past them.

Each worker enumerates eligible live IDs once per execution attempt, sorts them and selects up to 256 ready collections per round. It re-reads each collection and sorts the VChannel seek positions before calling the regular idempotent snapshot creation path. A retained active batch name is reserved against single-collection create and drop calls. This lets a replay distinguish an earlier committed batch snapshot from a conflicting user snapshot.

The job checkpoint is one MetaKV value at `datacoord-meta/batch-snapshot-job/<jobID>` (under the configured metadata root). A write advances the inclusive lower-bound cursor strictly past the contiguous completed prefix together with its succeeded, skipped and failed counts (and failure reason); collections completed or failed out of order ahead of a deferred PChannel are folded into persisted counts and reason only once the cursor passes them (or at terminal save), preventing double counting or stale error reasons on restart. Already committed snapshots reuse their IDs. A normal shutdown leaves unfinished jobs resumable. When a job hits its deadline, `BatchSnapshotManager` reconciles all remaining ambiguous snapshot IDs under a shared 15-second context derived from manager shutdown via `ReconcileCommittedSnapshot` (acquiring per-collection and per-snapshot locks with context cancellation, adopting committed snapshots—falling back to an unloaded `RefIndex` with collection-level protection (and preserving MetaKV budget) if object-storage metadata or MetaKV payload is unreadable—or fencing pending/missing records with conditional `DELETING` mutations before releasing tentative protection and MetaKV budget), clearing each reconciled ID once durable in `SnapshotMeta` while keeping persisted `SucceededCollections` strictly aligned with `CursorCollectionId` until the single terminal save releases the snapshot name reservation (and retaining pending out-of-order outcomes / finalized terminal state in memory so a failed terminal save retries with identical `succeeded`, `skipped`, and `failed` counts). A collection failure after bounded retries increments its failure count and lets other collections continue. The final job state is Failed if that count is nonzero. A job that finishes without failed collections reaches Completed at 100 percent with an empty reason. Collections removed before enumeration are reconciled against the frozen total without inflating `TotalCollections`.

DropPartition and TruncateCollection invalidations use a separate key per affected job and collection. A DDL retry can write the same marker again. Recovery reads these markers for active jobs before serving requests. Cleanup removes them before removing the terminal job record.

## CDC admission, page publication and replay

CDC follows the [single-snapshot generation and restore contract](20261221-snapshot-cdc-replication.md).
The initial WAL entry establishes the data cut. Subsequent control-channel
entries assign generations and advance the job without flushing the cluster
again.

The admission determines the protocol for the lifetime of the job. Joining
a topology leaves an existing standalone job and its snapshots local.
Restore on a replicating cluster requires a generation created through the
replicable protocol. As with single snapshots, adding a secondary or
rebuilding one after forced promotion requires baseline alignment through
backup and restore. A page cannot reconstruct a missing admission or the
local shard positions of an earlier cut.

1. With `ExclusiveCluster`, the primary checks for an active job and
   validates the name, replication role and StorageV3 support. Local restore publication has its
   own gate. Under that gate the primary records the number of Created
   collections and the sorted IDs of unpublished restore targets, including
   permanently failed ones. Only these exceptions depend on local copy
   progress. The gate is released before the broadcast waits for consumers.
   This lets a restore finish while a role change drains earlier DDL.
2. The primary broadcasts one replicable PChannel-level `BARRIER` with
   `job_id` in the header. The body contains the name, description, protection
   duration, frozen count, restore exclusions and absolute deadline. Even an
   empty cut gets a replicated completed job. The admission cost depends on
   the number of PChannels and restore exceptions. More than 32,768 exceptions
   fail admission before the WAL write to bound the MetaKV record size.
3. Each cluster seals its own growing segments and L0 windows. The pending
   broadcast index protects the cluster before the first ACK releases
   post-cut flushes. AckAll saves the job and local PChannel positions under
   the metadata handoff lock before releasing pending protection. A primary
   RPC waits for this handoff. It does not wait for per-collection storage
   writes or the secondary. An uncertain broadcast returns the assigned job
   ID so the caller can query it.
4. Only the current primary enumerates the remaining IDs in order. It uses
   creation before the local control-channel cut and the original primary's
   restore exclusions. A replica's `RestoreCompletedTs` can be later than
   its local fence even for a member. Each page holds a shared cluster key,
   an exclusive batch name key, and the database, collection and snapshot
   keys for its members. Admission rechecks role, cursor, identity and
   eligibility before reserving a contiguous ID range. KV primary key
   indexes and dropped collections count as skips. Destructive invalidations
   and incompatible bases count as failures.
5. Each control-channel page contains the expected and next cursor, eligible
   IDs, first generation ID, skipped and failed counts, reason and terminal
   flags. Pages are capped at 64 collections to bound lock duration and
   header size. A page never requests another PChannel flush. The shared
   ordering key serializes disjoint pages and timeout decisions on replicas.
6. AckAll on each cluster waits for local restore publication when needed.
   A permanently failed restore is skipped according to the single-table DDL
   policy. The worker pins a local StorageV3 DataView for each member. It uses
   the original local shard positions to exclude later flushes and imports
   and retains the L0 deletes above the view's coverage through the cut.
   The existing snapshot writer publishes a replicable generation using
   `first_snapshot_id + offset`. Physical channels, manifests, segment IDs,
   pins and storage locations belong to each cluster.
7. A checkpoint advances only after all writes in a page have a known
   outcome. Retryable or uncertain writes replay the same generation IDs.
   A committed generation is recognized by ID. A late duplicate page cannot
   advance counts twice. A role change resumes from the durable cursor and
   a timeout takes effect through an ordered terminal page, never through an
   independent secondary clock. An already issued page must settle before
   timeout can release its keys. Persistent storage failures can delay the
   job and conflicting DDL beyond the deadline.
8. Before deleting a terminal replicated job, the catalog durably advances
   the recycled control-channel watermark at reserved job ID zero. Recovery
   restores that watermark before dispatch. A replayed admission cannot
   recreate a recycled job and a page alone never creates one.

For example, if a page commits 64 generations and the response is lost,
the next primary reads the saved cursor and allocates IDs only for the
remaining collections. If the cursor write failed, the durable page
replays with its original 64 IDs. A matching committed generation succeeds
idempotently. A local-only generation with the same name remains readable
until its replacement commits, and existing readers keep their pins.

The control-channel cost is one entry per page plus a terminal entry only
when the final decision cannot ride on a data page. An ordinary batch of
one million collections with pages of 64 needs 15,625 control-channel entries
and one cluster barrier. This is a sizing example. No
large-cluster CDC latency measurement is implied.

The two-cluster tests in `tests/integration/replication/snapshot_test.go`
exercise empty and multi-page jobs, generation identity, restore after
switchover, and name reuse. A second scenario stalls local restore,
orders a partition drop behind a snapshot page, restarts the coordinator
and force-promotes the replica. The restored data must still include the
dropped partition and exclude the four pre-cut deletes.

## Compaction, GC, and SnapshotMeta scale hardening

Standalone protection starts before the WAL broadcast appends any PChannel fence. DataCoord persists a pre-broadcast Pending reservation with a 60-second lease (under a dedicated `snapshotBarrierMu` handoff lock) blocking compaction, L0 compaction, and external-table refresh across all collections, then updates it to the concrete PChannel fences and full job deadline when the ACK callback runs. An abandoned pre-broadcast reservation expires within 60 seconds (and is immediately released when broadcast fails with `ErrBroadcastTaskNotCreated`, including broadcaster shutdown).

Each active job protects the uncheckpointed suffix of collection IDs, including the chunk currently being processed. Standalone jobs exclude collections created or restore-completed at or after their control-channel fence. `WithBarrierTimeTick` advances prefetched timestamps. The restore publication gate orders `CompleteRestoreCollection` with admission and keeps `RestoreCompletedTs` independent of the WAL replay watermark `UpdateTimestamp`. CDC jobs conservatively protect the unvisited suffix across differing local restore completion times. Private restore L0 work can proceed so that the local collection can become readable. An unknown creation time is protected conservatively. Orphan GC walks with no collection identity are blocked while any job is active. The idle path checks pending cluster broadcasts before reading the active-job snapshot. The barrier covers all active jobs, including those recovered during a topology change.

DataCoord checks this barrier in compaction, backfill, external-table refresh, and GC admission and when publishing segment metadata (under a single lock order `segment manifest lock -> fieldIndexLock -> segment writer locks -> groupMu -> snapshotBarrierMu`). L0 delete compaction, Spark backfill, and external-table refresh wait only while a batch covers the collection or an individual snapshot is pending (`IsCollectionL0CompactionBlocked`); once committed, long-lived post-commit compaction protection (`compaction_protection_seconds`) continues to protect referenced segments against normal compaction without blocking L0 delete application, backfill commits, or external-table refresh, and in-flight Mix/Sort/Clustering/BumpSchemaVersion tasks only pause publication during transient materialization barriers while failing out immediately on long-lived segment TTL protection so same-channel L0 compaction and worker slots are never pinned. `PublishClusteringSegments` uses the single-write publication path and marks partial chunked recovery resumable when result segments are already visible.

### Costs at one million collections

- The standalone worker sorts the inventory once per attempt. When a channel stalls, it retains completed outcomes above the cursor. Each checkpoint folds only the newly contiguous prefix. A failed checkpoint keeps the unconfirmed outcomes available for reconciliation. The worst case still holds one outcome per collection in memory.
- Snapshot creation keeps collection index definitions and omits segment builds without files. These builds no longer require Avro for otherwise eligible V3 segments. The target inspector evaluates missing builds after restore using the target's index settings. Catalog file paths still require Avro. Each Avro object has an independent encoder and sync marker. Only the immutable writer schema bytes are shared.
- The store checks available budget before preparing a payload and checks again under the reservation lock before writing. New snapshots go directly to object storage when the remaining quota is less than both one maximum payload and 1% of the quota (at most 512 KiB with the default limits). Retries can reuse their existing charge. A zero total limit means unlimited. Size a finite budget using measured encoded payload bytes, catalog overhead and the number of retained generations.
- A chunk log reports duration, worker count, cumulative job outcomes, deferred completions and storage routing. Inline and fallback categories count segment encoding attempts, including retries. Use the committed inventory to measure actual object and catalog counts. Validate memory use, checkpoint lag, catalog latency, object PUTs, CPU profiles, restart time and a sample of restores across both storage modes.
- At startup the coordinator builds coarse protection once. As each reference index loads, it installs precise GC and TTL references and removes that generation's coarse blocks atomically. Failed reads retain GC protection even when the compaction TTL expires. Normal eviction adjusts reference counts and recomputes a shared maximum TTL within the collection. Missing accounting or speculative protection can still require a full rebuild.
- `recycleSnapshots` lists timed-out PENDING and DELETING snapshots in a single catalog scan.

## Configuration

| Parameter under `dataCoord.snapshot` | Default | Purpose |
| --- | ---: | --- |
| `batchCreateEnabled` | `false` | Gate enabling `CreateAllSnapshots` after all nodes are upgraded |
| `batchCreateConcurrency` | 16 | Concurrent collection materializations per job, refreshed between chunks |
| `batchCreateJobTimeout` | 3600 | Job deadline in seconds |
| `batchCreateJobRetention` | 86400 | Terminal job retention in seconds |
| `smallSnapshotMaxTotalBytes` | 268435456 | Logical byte budget (256 MiB) for MetaKV small snapshot payloads |

## Upgrade

Upgrade all coordinators, streaming nodes, CDC components and public client bindings on both clusters before setting `dataCoord.snapshot.batchCreateEnabled = true`. Before rolling back, drain jobs and their replicated pages on all clusters to preserve compaction and GC protection. Setting `batchCreateJobRetention` to `0` allows immediate cleanup of terminal jobs. Keep a positive retention window for post-completion status queries.
