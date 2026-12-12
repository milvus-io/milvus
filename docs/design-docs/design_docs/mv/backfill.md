# Historical backfill for a materialized view

The TimeTick `B_i` of the CreateMaterializedView WAL record on source VChannel `i` separates history from online writes. Backfill processes inserts and deletes with effective timestamps below `B_i`. Online maintenance handles writes above it. Transactions use their commit TimeTick. The ControlChannel TimeTick orders the final callback and dates the catalog entry.

## Capture at the consuming ACK

RootCoord uses `OptBuildBroadcastAckBarrier()` and `OptBuildBroadcastDataViewAnchor(sourceID)` on the Create broadcast. Each source copy acts as a [two-sided Barrier](../wal/broadcast_ack_mode.md). Capture requires no second WAL marker or snapshot object.

1. **Close the prefix.** RecoveryStorage installs the flush fence before dispatch. StreamingNode installs the online binding and seals earlier source segments. The consuming ACK waits for final L1 publication or retirement and for the preceding deletes to reach durable L0 output. Create ends a physical [L0 batch](../wal/l0_materializer.md) even when queued.
2. **Hold later flushes.** L1 pack writes, final commits and L0 output past the cut wait for this shard's durable ACK. Append and scanning continue. Replay restores unfinished fences. Each shard can resume flushing independently of the other ACKs and the offline job.
3. **Pin the source.** Consuming ACKs follow WAL order within a shard. Capture waits for earlier import, partition drop and truncate publications and for a restored collection to become ready. DataCoord reconciles the [loadable projection](../qviews/data_view.md#compaction-admission-and-recovery-frontier) and takes a reference under the collection DataView lock. The resulting collection DataVersion is `D_i`.
4. **Commit the selection.** The Create `AckOnce` callback validates the shard inputs and computes a digest. The Broadcaster saves the local checkpoint, `B_i`, `D_i` and callback metadata in one BroadcastTask update. A failed capture can retry under the fence. An uncertain write retains the original pin and checkpoint for retry. Duplicate ACKs reuse the committed selection. The control copy takes no pin.

Read **only shard `i` from `D_i`**. Two shards can pin different versions of one collection. Two MVs over the same source own independent references, even if some versions coincide.

### Immutable base identity

Each base is identified by partition ID, segment ID, manifest revision and Transform cursor `C(s)`. Every transform through that tick is reflected in the base or cannot affect its rows. Capture validates the identity and positive row count against SegmentInfo. A change of revision or cursor during capture requires another attempt.

- **StorageV3.** The DataView supplies the exact positive manifest revision. The reader uses that revision for both rows and attached deltas. A later manifest at the same root can coexist with the pinned revision.
- **Unversioned storage.** A zero manifest revision requires a separate descriptor keyed by target ID and source segment ID. Capture installs a file hold under the segment lock, then saves the frozen binlogs, deltalogs, commit metadata and row count before the ACK. GC checks the hold around metadata lookup.

A shard digest covers the ordered cursors and deterministic input descriptors. DataCoord recomputes it when opening the job and checks each base again when building its plan. This keeps file lists out of the broadcast and job records. Missing versions, changed inputs, incomplete manifests and unreadable files prevent successful publication.

## Transfer ownership and start work

At `AckAll`, DataCoord acquires its own exact references, sharing a reference per distinct source DataVersion within the job. It persists a `Prepared` job keyed by target ID with the original definition, partition pairs, source schema and properties, shard cuts, versions and digests. It installs the target delete bounds before the first target DataView.

RootCoord registers the target channels, creates the initial DataView and adds the catalog entry. The callback changes the job to `Running` and starts scheduling. The Broadcaster then persists the task tombstone before releasing its pins and DDL locks. The callback requires neither a DataNode nor a serving QueryView. The caller waits for publication outside the locks.

## Retain and replay source deletes

An L0 is absent from DataView membership. A compacted child may have absorbed a delete while a pinned view still selects its parent. The job therefore needs both active L0s and compacted `Dropped` L0s, including their metadata and delta files.

For each live collection and VChannel, compute the [Transform frontier](../qviews/transform_start_after_timetick.md) separately.

- `W` is the WAL frontier certified at final L1 publication. `A` is the minimum `C(s)` over all selected bases and partitions. An empty shard uses `A = W`.
- Each version has `F(D) = min(W, A)`. The GC floor is the minimum `F` across all retained versions. This includes acquirable versions with no current readers and temporary tombstones whose catalog deletion might fail. Since `F` never decreases, the oldest retained version suffices.
- A retired L0 with effective last delete time `E` is eligible only when `E <= floor`. An import commit timestamp overrides the DML position. Expiry, physical WAL checkpoint, GC pause, import, restore, snapshot, reader, index and lineage checks still apply. An unknown end or floor blocks collection. A delete-only shard can retain L0s while `W` stalls. Terminal cleanup requires a confirmed collection drop and drained readers.

For a pinned base, `floor <= F(D_i) <= C(s)`. Every required delete `d > C(s)` has `E >= d > floor`. This protects the necessary L0s without recording their IDs per job, provided coverage has held since the base stopped receiving deltas.

A live base must match its current revision at capture. A retired fallback parent also needs `retained_l0_on_compaction`, set when compaction first retires it under this retention rule. Replaying an older retirement preserves its original proof. Without proof, capture waits for a covered replacement. Previously collected deletes cannot be reconstructed from the floor alone.

## Execute a historical unit

DataCoord groups committed L0s by source channel and partition, excluding unpublished and aborted inputs. It submits one [compaction plan](protocol.md#historical-worker-plan-and-result) per pinned base through the global scheduler, with at most 16 active units per target. Each attempt reserves a plan ID, one target segment ID and a log range. DataCoord protects the output files and records the worker assignment before dispatch. LOB garbage collection skips pending targets and files created during the sweep.

1. DataNode reads the base's own deltas below `B_i`. It also reads deletes with `C(s) < d < B_i` from matching L0s, including all-partition deletes. An L0's own commit timestamp overrides its stored delete times.
2. The [historical projector](../../../../internal/streamingnode/server/wal/materializedview/history.go) keeps the latest applicable delete per primary key for this input. It streams base records and applies the base commit timestamp when present. A delete hides a row at time `t` exactly when `t < d`. An upsert replacement at the same tick survives.
3. The projector resolves fields by ID, evaluates the online predicate and emits matching rows in projection order. It preserves row IDs, primary keys and effective timestamps. The ordinary writer creates target-owned data and statistics. The worker checks physical input counts before filtering.
4. DataCoord validates the attempt and destination. It records an empty result directly or stages a private L1 with its logs before recording completion. Empty shards require no units. Backfill writes no WAL DML and retires no source segments.

## Protect post-cut deletes on the target

Suppose key 7 has score 90 at tick 40 and the predicate is `score >= 80`. After `B_i = 50`, an upsert at tick 60 changes the score to 10. The target receives a delete and no replacement. Losing that delete would resurrect key 7 when its historical row arrives.

Each target shard starts with `W = A = B_i`. While history is pending, `pendingTransformBounds` clips incoming WAL certificates at `B_i`. This keeps the shared source TransformLog available without regressing the frontier. Online ingestion, checkpoints, flush and L0 materialization continue. Target L0 compaction is deferred, including manual scheduling and the fast finish when there are no eligible segments.

After prefix validation each historical L1 carries `C = B_i` and a zero segment commit timestamp. Its effective row times remain intact. Target L0 retirement resumes after complete publication, including all-empty jobs. Queries consume [TransformLog](../qviews/pure_transform_subscription.md) through the ordinary read path.

## Publish and recover

The job serializes publication with cancellation and partition exclusion. It rechecks collection and partition IDs and requires a completed unit for every remaining base. Under the target DataView lock, `PublishChange` adds historical segments to the current online membership. Segment records can span several writes. The final transaction saves the DataView and the `Published` marker together. An empty result can reuse the existing version. An uncertain final write retries the same membership under the lock.

After publication DataCoord releases the source references and target bounds, opens [load admission](flush-and-query-handoff.md) and wakes Create waiters. The marker remains until Drop so replay of the final callback cannot start another job.

| Interruption or operation | Effect |
| --- | --- |
| Restart during capture | Recover legacy file holds even for ACKs without an adopted job. Reattach outstanding broadcast pins by exact version before GC and RPC admission. Replay outstanding shard ACKs under their fences. |
| Restart during execution | Restore bounds, file holds and private segments before projection. Re-pin the original versions before reconciliation. A missing version blocks recovery. A `Prepared` job waits for the final callback. A `Running` job reuses completed units and queries outstanding assignments. |
| Worker failure | Retry an uncertain stage with the original result. Drain a failed attempt and remove partial output keys, even if only binlog keys survived a crash. Allocate new IDs for the next attempt. |
| Interrupted publication | Without the marker, recovery hides staged outputs and retries publication. With the marker, leftover input and unit records need only cleanup. |
| Source partition drop | Persist the excluded source partition ID, drain its assignments and discard its private outputs. Other partitions continue. A recreated partition has a new identity. |
| Drop or source cascade | Persist `Canceling`, drain scheduler callbacks and remote workers, then discard private outputs and release references. An uncertain drain keeps the references. Load stays blocked through catalog removal. The Drop broadcast recovers the source lock on restart. Source teardown follows dependent cleanup. |

## Compatibility and rollback

Deploy Barrier and anchor support, the retention rule and capable DataNodes before issuing anchored Creates. A legacy SyncUp consumer cannot enforce the suffix fence. Older DataNodes cannot execute the backfill plan. Unanchored Create replay preserves online-only behavior. An equivalent retry of a legacy MV keeps its existing ID and coverage.

An unversioned file format can be frozen when its cursor is trustworthy. Ordinary legacy inputs can derive a cursor from their start position and committed imports from their commit tick. A compacted input with unknown coverage cannot use the timestamp of its first surviving row as proof.

An interrupted Create resumes at its original cuts. Missing inputs require repair to continue the same job. Recreating a dropped view allocates a new ID and new cuts.

Before rolling back to components that lack the pins or load gate, stop issuing Creates and let unfinished broadcasts complete. Finish pending jobs or cancel them with DropMaterializedView.
