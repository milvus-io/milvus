# Storage V3 segment metadata after manifest publication

- **Created** 2026-12-29
- **Authors** @xiaofan-luan
- **Component** Storage
- **Related issue** [#57269](https://github.com/milvus-io/milvus/issues/57269)
- **Status** Proposed

## Motivation

Storage V3 already publishes a manifest revision for a segment. The catalog can recover that revision without recovering separate per-field log records. A cached file list can therefore contain only the files added since the last restart. It cannot prove that an L0 result is new. Sending all previous batches with every flush also sends the first batch once for every subsequent checkpoint.

## Contract

The committed manifest identifies the physical insert, delete, primary-key statistics and BM25 statistics files. The segment row count, positions and cumulative Statistics describe the same checkpoint. Statistics include measurements such as memory size and timestamp bounds that a file listing cannot reconstruct. A reader that needs file names opens the published revision. Opening the latest revision can expose work whose catalog update failed.

A request can still carry files that have yet to be committed. For example, the L0 worker returns each new delete path, its entry count and measurements. The worker does not own the publication of the target segment. DataCoord checks the paths against the transaction's base revision under its manifest lock. Duplicate paths in the batch and on the base contribute no new entries or measurements. A repeated path with a different row count fails the operation. An entirely replayed batch keeps the exact prior pointer. Snapshot generation resolves deletes on compacted descendants at their published revisions and propagates read errors.

## Rollout

1. Make L0 publication, accounting and snapshot reads independent of the cached delete list.
2. Move segment consumers to the manifest and cumulative statistics. Return compact results to coordinators that opt in when polling. Older coordinators can still poll completed tasks after a leadership change. Keep any compatibility summaries local to the task or its response.
3. Stop sending file histories on flush. Replace the growing segment's checkpoint using the durable pack frontier. Retain the original column grouping and one cumulative row count for an older StreamingNode that appends another batch after rollback. This bounded descriptor carries no object paths or log IDs.

## Compatibility

Storage V1 and V2 keep their existing metadata. An empty descriptor or revision zero does not prove that a manifest has been published. Keep legacy inputs where needed for incomplete statistics, partial column materialization, old writers and imports. A failed read of a committed revision must propagate to callers that require the file inventory. No catalog rewrite or protobuf field removal is required.

## Verification

Exercise duplicate and partially overlapping L0 retries, failed catalog publication, mixed storage versions, parent snapshots, out-of-order import completion and repeated polls. Compare flush checkpoints before and after restart, including a rollback followed by another flush. Check that newly committed ordinary V3 segments can load, build indexes and compact with all four log lists empty.
