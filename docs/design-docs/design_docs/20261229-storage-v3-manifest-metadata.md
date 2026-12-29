# Use committed Storage V3 manifests for segment file inventories

- Draft dated 2026-12-29
- Components include StreamingNode, DataCoord, DataNode and storage
- Related work includes [#57269](https://github.com/milvus-io/milvus/issues/57269), [#57242](https://github.com/milvus-io/milvus/pull/57242) and [#57652](https://github.com/milvus-io/milvus/pull/57652)

## Summary

Publish the exact manifest revision and cumulative statistics for ordinary Storage V3 segments. Stop resending the full history of insert, delete, statistics and BM25 file descriptors on each growing checkpoint and at seal. Discard the redundant file arrays when the coordinator installs eligible metadata. Preserve the protobuf fields so older clients and other storage versions keep their existing representation.

## Motivation

For a growing segment with G groups and N equally shaped batches, the old publisher could ship G × N × (N + 1) / 2 insert descriptors before seal. The segment catalog already omits them on recovery. Using their contents to decide whether a deletion has been applied can therefore produce different answers before and after restart.

## Design

| Information | Owner |
| --- | --- |
| Physical file names and membership | The committed manifest revision referenced by SegmentInfo |
| Growing row count and progress | Acknowledged checkpoint and persisted NumOfRows |
| Sizes, counts, format and group membership for scheduling | Cumulative Statistics for the segment |
| New delete identity | Resolved full path in the base manifest and current update batch |

### Publication and replay

The writer still uses measurements for the current batch to update its collector. A column-group measurement has no physical path. The packed writer can roll one group into several files, and the committed manifest records their actual names. A V3 request with a committed descriptor, insert counts, group statistics and counters for any supplied deletes can omit all four file arrays. Keep WithFullBinlogs set to replace a prior publisher's cached arrays. Keep the first start position and every checkpoint. Seal uses the already-published counts. DataCoord publishes the segment together with its DataView version under the existing locking and catalog commit protocol.

StreamingNode keeps a bounded group layout with one cumulative prefix count for old readers that compute loaded rows by summing batches. It has no physical paths or IDs. A node taking over after rollback can append the tail and still recover the whole count. Current readers recover columns from the exact revision and statistics when migrating a layout-free checkpoint. A live snapshot must use durable rows and exclude pending inserts.

### Compaction protocol

For a V3 replacement, the worker can omit the four output arrays when the segment carries a committed revision, cumulative counts, a usable column layout and timestamp bounds. DataCoord uses these bounds when publishing the replacement. Keep the older response for a poller that does not advertise this capability. An additive schema materialization can omit insert descriptors when the column groups in its manifest delta and its incremental statistics cover the new columns.

The submitter and the poller can be different coordinator binaries after failover. The plan opts in to structured L0 results through `enable_manifest_delta_logs`. Each poll separately advertises `accept_manifest_delta_logs` and `omit_manifest_binlogs` through task properties. An old poller must never interpret a hit as an empty result. Project the result on a copy so later polls still see the original.

| Target and participants | Result on the wire |
| --- | --- |
| V1/V2 or no committed V3 descriptor | Existing file arrays |
| V3, old plan or old worker | Legacy output accepted by the current coordinator |
| V3, new L0 plan and capable poller | Only new files in `manifest_delta.delta_logs` |
| V3, new worker and downgraded poller | Legacy delete descriptors reconstructed on demand |
| V3, eligible replacement and capable poller | Pinned manifest and absolute statistics |

### Deletes

The worker writes the delete object. Each `ManifestDeltaLog` contains its full path, entry count, byte measurements, timestamp range and the log ID needed by old readers. The coordinator serializes manifest commits for the target and publishes the new pointer with the corresponding statistics and input retirement. An L0 plan can target several storage versions. A duplicate legacy file can only skip that file, never a pending V3 update in the same batch.

Filter an L0 result inside the manifest transaction against the pinned catalog revision. A newer orphan revision from a failed catalog write cannot certify that a delete was published. Reject inconsistent row counts for one path. Retain a replay mask in request order and update counters only for newly registered entries. An all-replayed request keeps its revision. Missing historical file and row counts can be recovered from the same iteration. Earlier memory sizes and time ranges cannot be inferred from delete file names.

A snapshot that needs additional deletes from a compacted descendant opens the descendant's pinned revision. Propagate a read error instead of publishing a snapshot with missing deletes. Visit each descendant once across converging edges. The ordinary scheduling path does not open a manifest for this lookup.

### Readers

Format compaction uses the recorded formats. Unknown coverage cannot certify that all files have the desired format. Field-size estimates use column-group statistics and fall back conservatively when coverage is absent. Replaying a schema materialization for an already adopted revision must not reinsert a partial file array or advance DataVersion. A legacy path-list request resolves physical insert paths on demand. It uses logical group IDs when they can be matched and actual field IDs for an older backfill without a matching layout. Writer recovery still requires an exact group match.

## Compatibility and migration

Existing protobuf fields retain their numbers. The additions are optional in the wire protocol. No catalog migration is required. V1/V2, uncommitted descriptors, incomplete reports and import validation keep their input arrays as needed. External and schema-unknown collections retain their existing cache representation. Older writers can provide arrays alongside incomplete statistics. Reconstruct layout only for a full report with matching row coverage. For an older ArrayOfVector DISKANN worker, a request-scoped size hint can supply its budget without supplying a file. New workers use the field-size parameters and open the manifest directly.

The DataNode in release 3.0.0 checks for a nonempty insert list before opening a manifest in mix and clustering compaction. Only when dispatching to such a worker, add a single pathless entry carrying rows and memory size to a copy of the plan. A retry on another worker reuses the original plan.

Upgrading the cluster does not convert existing segments. Use the storage version and the committed descriptor on each segment. Older V3 records can have separate log KVs but no Statistics. Compute legacy aggregates before pruning these arrays. A segment without a manifest keeps its file inventory. A failed read of a committed manifest must surface the error. Replacing it with an old array can lose deletes.

Deploy coordinators and workers before upgrading publishers. Existing committed V3 segments can already recover without file arrays. Verify downgrade with an older StreamingNode consuming the bounded prefix and appending another batch before recovery. Version-gated features of older binaries retain their own limitations. Physical metadata remains local to each cluster. CDC replays the logical operations and each cluster chooses its own storage paths.

## Verification plan

- Exercise checkpoint, seal and retry through SaveBinlogPaths with an old full-array request followed by an array-free request. Reopen the coordinator from the same catalog and compare row count, statistics and revision.
- Use real local manifests to test duplicate, partial and conflicting L0 results, orphan revisions, a missing counter baseline, and reads of real physical paths with nontrivial group IDs.
- Check V2 persistence, import replay, external segments, older summaries, index budgets, mixed formats, snapshot cuts and dropped-segment cleanup.
- Before rollout, run a mixed-binary rolling upgrade and downgrade on object storage. Compare heap, RPC bytes and flush latency under repeated writes and concurrent compaction. Check snapshot restore against primary-key visibility across the same cut.
