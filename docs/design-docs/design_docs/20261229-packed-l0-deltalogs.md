# MEP: Standalone packed deltalogs for Storage V3

- **Created:** 2026-12-29
- **Author(s):** @XuanYang-cn
- **Status:** Draft
- **Component:** Storage, StreamingNode, DataNode, DataCoord, QueryNode
- **Related Issues:** [#57541](https://github.com/milvus-io/milvus/issues/57541)
- **Released:** Unreleased

## Summary

Identify each explicit L0 deltalog by its leading bytes, then validate the original file structure before delivering any rows. Introduce compatible readers first. A separate, default-off writer control can then enable standalone packed Parquet for new L0s in Storage V3.

## Motivation

A delete can be written twice. StreamingNode first materializes a primary key (PK) and its delete timestamp (TS) into an L0 segment. DataNode later routes the delete to matching sealed segments during L0 compaction. Today the first write produces a Milvus binlog even with Storage V3 enabled. The second write already uses packed Parquet for native V3 targets.

Use the existing standalone packed writer for the first write once all readers are ready. The L0 remains an explicit list of immutable files under `delta_log/<collection>/<partition>/<segment>/<log>`. Preserve the segment's storage version, catalog representation, snapshot protocol and paths. A single compaction or import can encounter historical files and new files together.

## Public Interfaces

Existing APIs, protobufs, SDKs and snapshot inventories stay compatible. The proposed `common.storage.enablePackedL0Deltalog` setting affects new ordinary L0 writes only. The reader exposes file counts and probe duration for rollout monitoring. The writer will report files and bytes after DataCoord acknowledgement.

## Design Details

### Reading an explicit file

Use the complete key and the source credentials already selected and validated by the caller. Inspect the first four bytes of each file independently. Reuse buffered input where available. For path-based readers, issue a bounded range read so a packed file can still be streamed by the native reader.

| Leading bytes | Decoder | Required layout |
| --- | --- | --- |
| `bc fa ff 00` | Milvus binlog | Descriptor followed by a DELETE event |
| `PAR1` | Standalone packed | One column group with field IDs 0 (PK) and 1 (TS) |
| Short or unknown | None | Fail the read |

The descriptor distinguishes the historical single string column (JSON or the older Int64 `pk,ts` spelling) from `version=MULTI_FIELD` (the `pk` and `ts` columns). Both come from the legacy writer, including the `dataNode.storage.deltalog=parquet` setting. All three layouts can end in `PAR1`. A packed open error can also mean corruption or an unavailable object. Neither a footer signature nor a failed open identifies the outer format.

Check the source layout before using projected columns. In particular the generic packed reader can synthesize null columns for missing fields and project two system fields from an insert file. Check the cached packed metadata, the physical PK type, Int64 timestamps, row counts and non-null values. Accept Int64 and VarChar PKs. Preserve the original delete timestamps and the full sequence of records, including repeated keys. Keep the existing per-consumer timestamp filtering and aggregation rules.

A failed probe, invalid file, cancellation, decoder failure or consumer error fails the operation. Only retry a storage operation under its existing retry policy. Never switch decoders after an error or replay rows already delivered to a visitor. A failed scan cannot publish a partial compaction result. Close the active reader and discard unpublished outputs. Cursor advancement stays coupled to successful publication.

### Integration points

- **L0 compaction.** Use the per-file reader for explicit sources. Continue to batch native manifest entries through the existing packed reader without probing them. For a V3 target, DataNode writes under the target's `_delta/` and returns the delta summary. DataCoord publishes the manifest revision. Older V1 and V2 targets retain their existing append path.
- **Snapshot import.** The persisted explicit list (`legacy_l0_deltalogs`) can carry either encoding. Reserve `manifest_l0_paths` for actual manifests. PreImport and Import must agree on source channel, partition and all-partition scope, inclusive time bounds, duplicate paths and conflicting source contracts. Keep source validation before object access.
- **External Milvus tables.** Refresh and load must use the same source filesystem and authorization for the probe and decoder. Explicit source L0 files can coexist with manifest-managed deltas. Preserve the distinction between real PK references and virtual PK translation.
- **Recovery.** On master, QueryView replays TransformLog, and physical snapshot restore can compact L0 files at the destination. On 3.0, the embedded query worker on a StreamingNode taking over a channel must load pending L0 deletes, including those introduced by restore. Preserve the applied watermark and memory reservation. Each cluster derives its own physical files from replicated logical writes.

### Writing an explicit file

Introduce `common.storage.enablePackedL0Deltalog` with a default of `false`. This is a proposed writer control. Reader support is unconditional. Select the format once when constructing the sync pack for ordinary Delete and the delete effects of Upsert. Use standalone packed only when both Storage V3 and the new control are enabled. Otherwise honor the existing legacy layout setting. Do not infer a file's format from this control, the segment version or the absence of a manifest. No new file version or `FieldBinlog.format` value is required.

Use the standalone writer's `StorageV2` API with the existing storage configuration. Keep the L0 segment attributes unchanged. After a successful close, record the actual file size as `LogSize`, retain the logical `DeleteData.Size()` estimate for `MemorySize`, and preserve entry count and timestamp bounds. Rebuild failed writers and their counters on retry, keep the chosen format and register only the successful result. An unregistered object remains subject to the existing orphan cleanup rules.

## Compatibility, Deprecation, and Migration Plan

1. Ship compatible readers and the disabled writer in the same release if desired. Upgrade compaction and import workers first, then all eligible serving and writing nodes. Keep accepting deletes throughout the upgrade. Existing L0 segments can remain in place.
2. Before enabling writes, verify all possible readers, including replacement images, failover nodes, external consumers and destinations of snapshots. Check correctness and the cost of reading old files with the writer disabled. Decide separately when to enable the writer.
3. Expect mixed files while configuration propagates and old tasks drain. After every writer has switched and in-flight tasks have completed, new ordinary L0 files in V3 should all be packed.
4. Disabling new packed writes reverses the choice for future L0 files after the same drain period. Historical files and snapshots remain readable. Once packed L0 files are written or imported, downgrading to a version unable to read them is unsupported.

## Test Plan

Use real writers for both PK types, both file orders and mixed lists. Check every PK and TS, delete and reinsert the same PK, compact and reload. Exercise short headers, malformed events, unrelated Parquet files, mismatched types, denied access, cancellation and failures after a successful batch. Test snapshot import across restart, external refresh and load, rolling upgrades and physical restore into a cluster with the writer disabled.

Track explicit reads with `milvus_storage_l0_deltalog_read_files_total` by decoder and outcome. A successful read reaches EOF and closes cleanly. Failed opens before layout selection use `unknown` or `legacy`. Measure header acquisition with `milvus_storage_l0_deltalog_probe_duration_seconds`. Count writes and bytes only after registration. Keep object keys and collection identifiers out of metric labels.

Measure actual object requests and bytes, first-batch latency, resource usage and tail latency on equal workloads. Compare baseline Legacy, the new reader over the same files, packed writes, and mixed files after disabling new packed writes. Read identical packed files with an explicitly selected reader to isolate detection cost. Include many small files, few large files, cold and warm reads, compaction backlog and import time. Evaluate rollout with the writer off and adoption of packed writes separately.

## Rejected Alternatives

- A per-file version field would require metadata changes and still leave path-only import plans without a discriminator.
- Trying packed first and falling back to Legacy on an error cannot distinguish a damaged packed object from a Legacy object. A late retry can also repeat records the consumer has already seen.
- A manifest for every L0 would change snapshot reference and lifecycle requirements. Explicit lists already identify the immutable inputs.

## Out of Scope

The operating envelope is ordinary materialized L0 deletes on master and 3.0 under the existing object-storage and metadata publication contracts. This design excludes standalone L0 import, on-demand online materialization, RemoteLoad, TEXT/LOB changes, a general file-version system, migration of old files and changes to older target writers. It adds no cross-file transaction, atomic cluster-wide configuration switch, new recovery protocol or guarantee of downgrade after format adoption.

## References

- [Storage V3 deltalog unification](https://github.com/milvus-io/milvus/issues/57541)
- [WAL L0 materializer](wal/l0_materializer.md)
- [Summary-backed materialization](wal/summary_l0_materializer.md)
- [Storage path contract](../../agent_guides/storage/path_contract.md)
