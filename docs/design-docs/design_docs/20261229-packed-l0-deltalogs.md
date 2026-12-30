# MEP: Standalone packed deltalogs for Storage V3

- **Created:** 2026-12-29
- **Author(s):** @XuanYang-cn
- **Status:** Draft
- **Component:** Storage, StreamingNode, DataNode, DataCoord, QueryNode
- **Related Issues:** [#57541](https://github.com/milvus-io/milvus/issues/57541)
- **Released:** Unreleased

## Summary

Read each explicit L0 deltalog according to its first four bytes. For standalone packed Parquet, use a V3 FFI fragment when the source supplies an exact row count. Keep the V2 path reader for files with unknown counts. Compatible readers work independently of the default-off control for new packed writes.

## Motivation

A delete can be written twice. StreamingNode first materializes a primary key (PK) and its delete timestamp (TS) into an L0 segment. DataNode later routes the delete to matching sealed segments during L0 compaction. Today the first write produces a Milvus binlog even with Storage V3 enabled. The second write already uses packed Parquet for native V3 targets.

Use the existing standalone packed writer for the first write once all readers are ready. The L0 remains an explicit list of immutable files under `delta_log/<collection>/<partition>/<segment>/<log>`. Preserve the segment's storage version, catalog representation, snapshot protocol and paths. A single compaction or import can encounter historical files and new files together.

## Public Interfaces

Existing APIs, protobufs, SDKs and snapshot inventories stay compatible. No new deltalog version, `FieldBinlog.format` value or L0 manifest is needed. The writer control is internal. The reader exposes file counts and probe duration for rollout monitoring. The writer reports files and bytes after DataCoord acknowledgement.

## Design Details

### Reading an explicit file

Use the complete key and the source credentials already selected and validated by the caller. Inspect the first four bytes of each file independently. Reuse buffered input where available. For path-based readers, issue a bounded range read so a packed file can still be streamed by the native reader.

| Leading bytes | Source metadata | Reader |
| --- | --- | --- |
| `bc fa ff 00` | Any | Legacy binlog |
| `PAR1` | Trusted positive `EntriesNum` | V3 FFI, one fragment |
| `PAR1` | Path only or historical zero count | V2 path reader |
| Short or unknown | Any | Fail the read |

**Legacy.** Check the descriptor and DELETE event. The descriptor distinguishes a single string column (JSON or the older Int64 `pk,ts` spelling) from `version=MULTI_FIELD` (the `pk` and `ts` columns). Both layouts have a Milvus envelope, including files written with `dataNode.storage.deltalog=parquet`. All three encodings can end in `PAR1`.

**Packed with a known count.** The standalone writer names its PK and timestamp columns `0` and `1`. Construct the same file-local fragment as `NewDeltalogReaderFromBinlogs` using the complete path and `EntriesNum`. Each fragment covers `[0, EntriesNum)` within its own file, starting again at zero for the next file. Open that file through `NewFFIPackedReaderWithFragments` and request the stored types of columns `0` and `1`. Supplying the expected Arrow schema as the output schema can hide mismatched types with the same physical width. The path-based `NewDeltalogReader` would still use V2 even with `WithVersion(StorageV3)`.

**Packed with an unknown count.** Use the V2 path reader from the outset. Zero in a historical explicit L0 inventory means unknown. Avoid a separate footer lookup to discover the count. Leave the native manifest zero-entry convention, the existing manifest batch reader and historical target deltas with unnamed columns on their existing paths.

**Trust boundary.** A Parquet signature identifies the container. Ordinary internal compaction gets the file identity from the registered deltalogs and the delete paths reconstructed for the plan. Snapshot and external-table consumers must validate their source references, paths and permissions before reading. Only use a count that belongs to that exact file. Check the decoded PK type (Int64 or VarChar), Int64 timestamp, non-null values and the number of rows delivered when known. A fragment can successfully return a prefix if the writer underreports the count. Enforce the exact count at write time and compare registered and physical rows in end-to-end tests. Normal internal reads incur no independent footer request for this check.

**Ordering and failures.** Preserve the sequence of records, including repeated keys and their original timestamps. Check cancellation before opening, before handing off each batch and between files. A failed probe, invalid record, cancellation, decoder failure or consumer error terminates the scan. Only retry a storage operation under its existing retry policy. Never switch decoders after an error or replay delivered rows. Close the active reader and discard unpublished outputs. Cursor advancement stays coupled to successful publication.

### Integration points

- **L0 compaction.** Keep each explicit path paired with its own row count and open one file at a time. Continue to batch native manifest entries through the existing packed reader without probing them. For a V3 target, DataNode writes under the target's `_delta/` and returns the delta summary. DataCoord publishes the manifest revision. Older V1 and V2 targets retain their existing append path.
- **Snapshot import.** The persisted explicit list (`legacy_l0_deltalogs`) carries paths without counts, so packed entries use V2. The same list can also contain both Legacy layouts. Reserve `manifest_l0_paths` for actual manifests. PreImport and Import must agree on source channel, partition and all-partition scope, inclusive time bounds, duplicate paths and conflicting source contracts. Keep source validation before object access.
- **External Milvus tables.** Refresh and load must use the same source filesystem and authorization for the probe and decoder. Preserve per-file counts where available. Explicit source L0 files can coexist with manifest-managed deltas. Preserve the distinction between real PK references and virtual PK translation.
- **Recovery.** On master, QueryView replays TransformLog, and physical snapshot restore can compact L0 files at the destination. On 3.0, the embedded query worker on a StreamingNode taking over a channel must load pending L0 deletes, including those introduced by restore. Preserve the applied watermark and memory reservation. Each cluster derives its own physical files from replicated logical writes.

### Writing an explicit file

`common.storage.enablePackedL0Deltalog` is a refreshable internal boolean with default `false` and `Export: false`. Distribute it through existing internal configuration channels. Omit it from default, generated release and example YAML files. The export flag controls visibility in generated files and provides no access control.

Select the format once when constructing the sync pack for ordinary Delete and the delete effects of Upsert. Use standalone packed only when both `common.storage.useLoonFFI` and the internal control are enabled. Otherwise `dataNode.storage.deltalog` selects the Legacy layout (`json` or `parquet`). Both existing settings retain their defaults, YAML visibility and behavior. No reader depends on these choices.

Use the standalone writer's `StorageV2` API with the existing storage configuration. Keep the L0 segment attributes unchanged. Before writing, require `RowCount`, PK count and timestamp count to agree. After a successful close, register that exact record count as `EntriesNum`, including repeated PKs. Record the actual file size as `LogSize`, preserve timestamp bounds and retain the logical `DeleteData.Size()` estimate for scheduling via `MemorySize`. Rebuild failed writers and their counters on retry. Keep the format fixed, reuse the closed file and count on registration retries, and register only the successful result. Unregistered objects remain subject to the existing orphan cleanup rules.

Typed PK updates have their own schema, writer and retry behavior. The materializer groups them separately. Acknowledging a delete file cannot complete an update group with the same partition and TimeTick range.

## Compatibility, Deprecation, and Migration Plan

1. Ship compatible readers and the disabled writer in the same release if desired. Upgrade compaction and import workers first, then all eligible serving and writing nodes. Keep accepting deletes throughout the upgrade. Existing L0 segments can remain in place.
2. Before enabling writes, verify all possible readers, including replacement images, failover nodes, external consumers and destinations of snapshots. Check correctness and the cost of reading old files with the writer disabled. Decide separately when to enable the writer.
3. Expect mixed files while configuration propagates and old tasks drain. After every writer has switched and in-flight tasks have completed, new ordinary L0 files in V3 should all be packed.
4. Disabling new packed writes reverses the choice for future L0 files after the same drain period. Historical files and snapshots remain readable. Once packed L0 files are written or imported, downgrading to a version unable to read them is unsupported.

## Test Plan

Use real writers for both PK types, multiple file orders and mixed lists. Verify that positive counts reach the FFI fragment reader and that path-only and historical zero counts use V2. Compare registered counts with a full physical scan, including repeated keys. Check every PK and TS, delete and reinsert the same PK, compact and reload. Exercise short headers, malformed events, mismatched types, null values, denied access, cancellation and failures after a successful batch. Verify no failed scan changes reader or replays a delivered batch. Test snapshot import across restart, external refresh and load, rolling upgrades and physical restore into a cluster with the writer disabled.

Track explicit reads with `milvus_storage_l0_deltalog_read_files_total` by decoder and outcome. A successful read reaches EOF and closes cleanly. Failed opens before layout selection use `unknown` or `legacy`. Measure header acquisition with `milvus_storage_l0_deltalog_probe_duration_seconds`. Track acknowledged objects and physical bytes with `milvus_storage_l0_deltalog_registered_files_total` and `milvus_storage_l0_deltalog_registered_bytes_total`, labeled `legacy` or `packed`. Measure each streaming writer attempt with `milvus_storage_l0_deltalog_write_duration_seconds` by format, stage (`write` or `close`) and outcome. Cleanup after a failed write and metadata registration retries do not count as successful closes. Keep object keys and collection identifiers out of metric labels.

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
