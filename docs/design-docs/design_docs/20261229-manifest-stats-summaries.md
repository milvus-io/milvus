# StorageV3 summaries for text indexes and JSON key statistics

Draft by @xiaofan-luan for DataCoord and DataNode, 2026-12-29.
Related to [milvus-io/milvus#57269](https://github.com/milvus-io/milvus/issues/57269).

## Summary

Let DataCoord omit `TextStatsLogs[*].Files` and `JsonKeyStats[*].Files`
when the same files have been published in the segment's StorageV3 manifest.
Keep the per-field metadata in the catalog and recover file lists on demand
for snapshots and callers that explicitly request them.

## Motivation

A StorageV3 manifest already contains the file inventory for published text
indexes and JSON key statistics. Duplicating that inventory in SegmentInfo
increases catalog size and the cost of copying segment metadata. DataCoord
still needs field membership, build identity, version, size and format for
scheduling, replay, resource estimates and cleanup. Query loading also uses
the JSON map to identify enabled fields.

## Design Details

### Representation and publication

Keep the existing `TextStatsLogs` and `JsonKeyStats` maps and their protobuf
schemas. A summary omits only `Files`. All other fields survive unchanged,
including the scalar index version for TEXT and data format for JSON.
A segment may contain both summaries and full lists.

* Standalone stats tasks supply full file lists to the manifest transaction.
  DataCoord publishes a detached summary together with the committed revision.
  Failed publication leaves the worker result available for retry and cleanup.
* A V3 compactor commits its text index entries to the manifest before
  returning the resulting revision and the full file lists. DataCoord can
  omit those lists when installing the new segment. The worker RPC is unchanged.
* DataCoord checks eligibility per field at publication. StorageV1/V2,
  unverified imports and files outside the expected layout keep their lists.
  Copy and restore can assign new build IDs, so reading or rewriting existing
  records never converts their full lists to summaries.

The object layout and manifest schema stay unchanged. The summaries describe
local physical artifacts, so each cluster derives its own representation.
There is no new replicated operation or change to the public SDK.

### Reads

Recovery and scheduling read the summary directly. The existing StorageV3
load path resolves files at the pinned revision. By default, `GetSegmentInfo`
returns stats as stored, preserving both full lists and summaries without
reading a manifest for stats. Set `include_stats_files = true` to resolve
missing lists. Older clients omit this field and get the default behavior.

For a StorageV3 segment with a manifest, treat an empty list as a summary
when the field ID matches the map key and the build ID is positive. An inline
text index can have version zero. Records without a manifest, placeholders
without a build ID and entries with files require no lookup. This rule also
applies to older records with the same shape, even when writes are disabled.
If the pinned manifest cannot supply the matching files, export fails.

Snapshots and explicit file requests expand detached records outside metadata locks.
One read covers both families for a segment with summaries. A missing entry,
mismatched build or version, or invalid path fails the operation before any
partial result can be returned. TEXT uses full object keys with any attempt
directory. JSON names remain relative to the field directory until snapshot
export. Historical snapshots read indexes and stats from the pinned revision
together, even if the current catalog points to a newer build.

## Upgrade and rollback

Keep `dataCoord.stats.writeManifestSummaries` at its default of `false`
throughout a rolling upgrade and its rollback window. After all components
support summaries and the rollback window has closed, enable the setting
and restart DataCoord. The setting affects new publications only.
Existing records require no migration. Before enabling writes, update any
client that requires full lists to request them explicitly.

Disabling writes leaves existing summaries in place. Before downgrading to a
DataCoord that requires full lists, restore full file lists from the matching
manifest revisions and verify that no summaries remain. This change does
not provide an automatic backfill or reverse migration.

## Test Plan

Exercise both writer settings, mixed records, zero-version text indexes,
replay, failed publication and invalid manifests. Verify that default RPCs
skip manifest reads, including when the manifest is unavailable. Request
file lists explicitly and check that a failed lookup returns no partial batch.
Round-trip the catalog record with a local V3 manifest and verify nested
TEXT keys and relative JSON names.
Pin a snapshot before a new build and verify that it contains the old files.
For a rolling upgrade, first run old and new workers against both coordinator
versions with writes disabled. Verify existing full lists survive reads. After
the upgrade, enable writes, rebuild both families, restart DataCoord and
compare query results and restored snapshots with the full-list baseline.
