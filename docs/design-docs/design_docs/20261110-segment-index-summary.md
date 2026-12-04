# Segment index summaries

Related issue: #53047.

## Goal and scope

DataCoord recovers index inventory from the catalog. Each completed index is
represented by an existing SegmentIndex row or a SegmentInfo summary. The file
list for a summary with artifacts lives in the associated manifest revision.
A segment may have both representations for different builds during migration.

`dataCoord.index.writeSegmentIndexToManifest` defaults to true and selects
manifest publication and path version 2 for new StorageV3 tasks when Loon FFI
is enabled. An in-flight task keeps its persisted layout. StorageV1/V2 and L0
retain their catalog paths.

`dataCoord.index.manifestIndexBackfill.enabled` defaults to false and controls
forward migration of historical finished StorageV3 catalog rows. DataCoord
starts the inspector only when this setting and effective manifest publication
are both enabled. Restart DataCoord after changing either setting. An inspector
disabled at startup needs a restart to start. A running inspector checks both
settings before each scan.

| Manifest writes | Backfill | New StorageV3 tasks | Historical catalog rows |
| --- | --- | --- | --- |
| false | false | Catalog layout | Remain catalog-backed |
| false | true | Catalog layout | Remain catalog-backed |
| true | false | Manifest layout | Remain catalog-backed |
| true | true | Manifest layout | Eligible rows migrate |

The table assumes Loon FFI is enabled. In every configuration, inventory
consumers read existing summaries and artifact readers resolve catalog files
and published manifest entries.

During a mixed-binary rollout, disable manifest writes and upgrade every
coordinator, DataNode and QueryNode before enabling manifest writes or backfill.
Already migrated rows remain represented by summaries. Reverse migration and
the `manifestIndexRollback.*` settings are removed. Released upgrade sources
store their completed indexes in catalog rows.

## Forward migration

The existing DataCoord inspector selects eligible Finished catalog records and
groups them by segment. Each artifact is copied server-side into the segment's
`_index` directory. The new manifest pointer, summaries and deletion of the
corresponding records commit atomically. Artifact-free completions need only a
catalog transaction. Batches respect the existing copy and catalog limits. An
uncommitted batch retains its catalog records for retry. Restart scans the
remaining records. Direct and staged import commits wake the inspector when
their segment metadata has durably cleared import protection.

Existing local artifact files that need relocation remain catalog-backed.
Legacy row-domain StructArray indexes remain catalog-backed until rebuilt by compaction.
Inventory readers combine the catalog records and summaries. After publish, GC
protects the old and new layout for live builds and keeps snapshot pins
effective across placement changes.

## Metadata and publication

SegmentInfo.index_summaries identifies completed indexes by IndexID, FieldID and
BuildID, including completion without an artifact. It retains sizes and engine
versions needed by coordinator scheduling and accounting. It contains no file
list. Active task state remains keyed by globally allocated BuildID.

A successful build publishes its artifact in the manifest, replaces the summary,
and deletes the durable task record in the existing segment commit transaction.
An empty completion publishes only the summary and retires its task atomically.
In-memory completed records are removed after publication. Stale completion and
removal must not replace or erase a newer build. Data replacement invalidates
summaries under the same segment lock as the manifest change.

`GetAllSegmentIndexSummaries` returns a separate in-memory inventory type for
both catalog records and manifest-backed builds. It contains collection/partition/segment/index/build
identity, task state, deletion state, artifact presence, sizes and engine versions, including active and
pending-cleanup tasks. It has no file metadata and performs no manifest I/O.
Summary lookup, deletion staging and accounting consume this inventory directly.
A summary-only removal has no SegmentIndex task record or task-catalog action;
its inventory and counters are retired only after the segment update succeeds.
Snapshot capture uses this inventory to select manifest builds and keeps the
catalog record when both placements describe the same BuildID.

Index build readiness, deduplication, progress and compaction decisions use
summaries plus catalog records. Full QueryView and `GetIndexInfos` resolve
artifact details from the exact revision selected by the segment snapshot when
`manifest_has_index` is set and the collection has live index definitions.
They filter entries by those definitions and validate identity and paths. They
also read live finished task rows, such as a build that completes after its
segment is dropped. A finished catalog build wins when its BuildID is at least
the manifest BuildID, preserving the source files during a migration handoff.
DataCoord captures the segment revision and current catalog rows together
under the segment writer lock. It releases metadata locks before opening the
manifest. Batch reads share the manifest I/O budget and preserve empty results
for missing segments. Manifest read and validation failures propagate.

Resource preflight requests an index projection alongside `GetSegmentInfo`.
The projection combines the returned segment's summaries with
live index definitions and finished tasks. Artifact presence, memory size and
build row count suffice for estimation. A response entry with zero indexes is
a complete projection. A missing entry uses `GetIndexInfos` for compatibility.
New summaries retain the build's row count. For summaries written before that
field existed, estimates use the segment's persisted row count. Full load
responses still resolve manifest-backed indexes from the manifest.

For an ordinary StorageV3 QueryView segment, QueryNode can
request local index resolution. DataCoord returns live finished catalog tasks,
the manifest pointer and matching replay cursor from the accepted
snapshot without opening the manifest. QueryNode opens that revision once per
preparation and uses it for index artifacts, column groups, delta paths and stats.
The manifest closes when preparation ends. Read states of the same revision
share the imported column groups. The View's selected index definitions supply
its load parameters. Eligible index IDs must also appear in the live collection
definitions returned by the same metadata RPC. An empty live set excludes all
local index artifacts. Finished catalog builds have the same precedence as in
full metadata. Full QueryView remains
available for callers that omit local resolution, external collections and
StorageV2. Released 3.0 reads catalog-backed artifacts through `GetIndexInfos`.
Segment diagnostics read the selected segment's summaries and finished tasks
without opening the manifest. Full metadata batches use the shared manifest
I/O limit and return per-segment errors.

First load and read-state preparation require raw field data or an enabled
index with a file list for each selected function output. An empty catalog
completion does not satisfy this check. An artifact-free manifest completion
remains visible to inventory consumers through its summary.

A QueryView load does not pin index files in DataCoord GC. If preparation
fails after a newer revision retracts an index, an ordinary StorageV3 binding
retries with current metadata and accepts a revision at or above its minimum.
Other bindings can still use their accepted metadata. Manifest reuse also
applies when the load response supplies explicit index files, as happens
for catalog-backed artifacts.

## Prepared manifest revisions

Prepared Spark backfill results publish their requested forward revision using
catalog metadata. DataCoord checks a supplied source version under the manifest
publication lock and reports per-segment statuses. The manifest producer is
responsible for preserving published index entries and the indexed data.
The deprecated `BatchUpdateManifest` keeps its existing broadcast and
pointer-update behavior with the obsolete summary-mode guard removed.

Same-segment external refresh currently stages the index section from its
dispatch revision. A concurrent build or GC retraction can publish a newer
index inventory before the refresh result is adopted. The refresh can then
omit the new artifact or reintroduce a retired entry while retaining the
current marker. Full load and `GetIndexInfos` can consequently omit a live
index even when its summary still reports completion. A refresh that
reintroduces a retired entry can leave it in a manifest whose marker is false.
Fencing refresh publication against its base manifest is a follow-up.

## Cleanup and restore

GC keeps active tasks, current manifest references, importing targets and
snapshot-pinned builds. Superseded artifacts are reclaimed by the build-aware
segment-rooted orphan scan after retention. Dropped index cleanup reads one
segment manifest at a time and retracts its matching summary atomically. Dropped
segments retire completed readiness in one catalog update before removing
files. Their manifests and task rows supply the retry list. Orphan scans reuse
one manifest revision at a time and check snapshot protection again at deletion.

QueryView and `GetIndexInfos` resolve artifacts from the physical inventory
even for Dropped segments. The GC sweep protects retained DataViews, loaded
segments and snapshots before reclamation. If cleanup fails after removing
some files, a load request for that Dropped segment can still receive paths to
removed files. If metadata removal fails after the manifest is deleted, a
cached revision can still return those paths, while a cold manifest read can
fail the `GetIndexInfos` batch. A later GC sweep can remove the remaining
metadata.

A pending snapshot blocks new index deletions in its collection and waits for
already admitted deletions to finish before selecting revisions. The block lasts
until publication installs the build pins or snapshot creation fails.
The V0 orphan scan starts with the BuildID. Its deletions wait until no
collection has a pending snapshot, and every snapshot drains already admitted
V0 orphan deletions before capture. The trailing slash confines each scan and
deletion to its own build directory. In-flight Copy tasks reserve the build
prefix before dispatch. After enumerating candidates, GC scans Copy claims once,
checks the installed rows, then scans published summaries once. This order
covers a Copy claim handed off to a row or summary, and a row retired into a
summary. The summary protects its published index version and GC can reclaim
listed artifacts from older attempts under the same build ID. For a recovered v3.0.7 task without reserved prefixes, GC checks the
partition and segment IDs in a complete listing of each directory. A matching
or unrecognized key defers the build. For an unrelated directory, deletion
uses only the listed keys and checks current snapshot protection.
A failed Copy task cannot publish a late result after its files become
eligible for collection.

Snapshot creation captures explicit Finished catalog records and the BuildIDs
of manifest-backed summaries with the snapshot's exact manifest pointers. The snapshot metadata
marks that manifest-backed file records are deferred. Summaries without files
remain explicit completion records. Restore and export use DataCoord's shared
manifest read limit to resolve deferred records from those versions and verify
that every captured build is accounted for. The self-contained export writes
the complete file list with rewritten paths.

For a target without manifest-backed snapshot support, export the referenced
snapshot on the source version. The target DataNode must support every physical
index layout in the bundle. Export preserves the layout, so v3.0.7 cannot
restore an export containing layout-v2 (segment-rooted) index files.
The referenced snapshot's V6 metadata uses `index_files_from_manifest` to mark
the deferred files. Older readers ignore that field and can accept the snapshot
without copying its index artifacts, causing the target to rebuild them.

Copy/restore validates the worker result against the placement recorded at dispatch.
Targets publish their manifest and summaries or retain catalog records before
becoming visible. Legacy snapshots can supply explicit index files in either
catalog-backed layout. Restore omits artifacts marked as legacy row-domain
and keeps their index definitions, so the target can build current indexes
over the restored data. Before installing any target from a completion response,
DataCoord checks each file-bearing StructArray scalar index on an uninstalled
target against the current dispatch's filtered descriptors. The target segment,
allocated build ID, field ID, source index ID, name and index version must match
one descriptor. Each retry allocates fresh build IDs and replaces the match set.
Cleanup reservations retain earlier directories for reclamation. A DataCoord
restart discards the match set. A missing match or unclassifiable index field
fails the restore with guidance to rerun it as a new job. Admission reads the
registered target schema without reopening the source snapshot. Flushed targets
retain their existing replay and artifact ownership.
Workers that do not report a separate copied-index memory
estimate retain the serialized-size fallback.
L0 delete segments keep their existing format. When a snapshot captures no
index definitions, physical manifest entries left by dropped indexes are
discarded during copy.
An incompatible snapshot returns an explicit unsupported error; no format
conversion or legacy artifact publication is attempted.

The mode and physical index inventory are local cluster state. CDC continues to
replicate logical index DDL; each cluster constructs its own segments, build IDs
and artifacts. No new replicated side effect or WAL message is introduced.

## Validation

Exercise the four write and backfill switch combinations, restart with both
switches disabled, mixed catalog and manifest artifact reads, zero index-manifest
reads during summary projection and snapshot capture, manifest reads during
snapshot file resolution, a switch change with in-flight builds and copy tasks,
atomic catalog failure and retry, source artifact retention during and after
migration, and data replacement and index deletion races. Use the matching
Milvus development container for focused Go and native checks. A live upgrade
should also exercise coordinator failover and QueryNode load with real object
storage.
