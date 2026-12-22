# Storage path contract

Read this before changing storage paths, manifests, local migration, or GC.
Update it with the code when a path or ownership rule changes.

## Complete keys

ChunkManager receives complete keys; it does not prepend its root.

| Backend | Key | Example |
| --- | --- | --- |
| Local | Absolute filesystem path including `localStorage.path` | `/var/lib/milvus/data/insert_log/1/2/3/...` |
| Remote | Bucket-relative object key, normally including `minio.rootPath` | `files/insert_log/1/2/3/...` |

**New local segment namespaces never use minio.rootPath.** Updates to an
existing legacy manifest retain its base path, including the historical prefix;
do not rebase that manifest while appending data or stats. A remote key does not include
the bucket name or a URI scheme. Local loon/Arrow filesystems use `/` as their
filesystem root so a complete key is not joined to the storage root twice.

Explore is a separate layout: local temporary manifests live under
`localStorage.path/__explore_temp__/`; remote manifests live under
`__explore_temp__/` at the bucket root, without `minio.rootPath`.

## Path ownership

- Writers use shared layout helpers: `storage.SegmentManifestBasePath`,
  `SegmentPartitionBasePath`, and the binlog/index helpers in `metautil`.
- Primary key index objects live under
  `minio.rootPath/pk_index/<collectionID>/<indexID>/<vchannel>/`: manifest bodies in
  `manifest/<version>-<uuid>.pb` and SSTs in `sst/<id>.sst`. All writers, the
  manifest service, compaction, and its GC build these keys with
  `internal/pkindex/objpath.go`. `pk_index` is `common.PKIndexPath` and is
  listed in `InternalStorageRootSegments`. The manifest pointers are meta kv
  keys under `pkindex-meta/manifest/<collectionID>/<indexID>/<vchannel>`, built by
  `internal/datacoord/pkindex/manifest`. A flush also reads the streaming
  coordinator key `streamingcoord-meta/wal-topology/<pchannel>`, built by
  `TopologyKey` in `internal/metastore/kv/streamingcoord`.
- Readers consume the complete key recorded in metadata or the manifest.
  They must not prepend another root.
- Some API fields describe relative file names rather than complete keys.
  TEXT stats results contain complete keys; JSON stats results contain names
  relative to their field's stats directory. Resolve those names once at the
  consuming boundary.
- Reshard, Import V2, L0 import and L0 compaction share the scratch root
  `localStorage.path/import_v3_spill/` with Import V3 merge runs. Each task
  removes its own temporary files. Startup cleanup removes abandoned files
  there and preserves durable `import_v3/` fragments and manifests.
- Cleanup uses the same layout as the producer. Preserve remote keys exactly:
  `.`, `..`, and repeated separators are literal object-key components.
- Vortex local mmap files under `<mmap root>/vortex/` are ephemeral caches. The
  sparse filesystem unlinks its pathname on release; retained readers and
  buffers keep the open descriptor/mapping alive until their own release.

## Ordinary import source overrides

Ordinary imports with `storage.*` options use an independent S3-compatible
source bucket and credentials. Their file paths are complete bucket-relative
keys: no scheme or leading slash, and no root prefix or path normalization.
The cluster's internal-layout denylist applies only to imports using cluster
storage; explicitly authenticated external sources use their own object
permissions. All output writes retain the cluster chunk manager and layout.
See [source storage design](../../design-docs/design_docs/20261110-external-import-storage.md).

## Delegator BM25 local cache

The legacy delegator IDF oracle creates a unique directory per sealed-statistics
entry under its channel-local BM25 root. Readers use the entry's `localDir`;
cleanup must delete that exact directory, never reconstruct it from segment ID.
These directories are downloaded caches, not recovery metadata.
Reopen downloads missing fields into a separate unique directory under the same
root, then installs complete field directories under the oracle and entry locks.
Only after installation succeeds are fields, aggregate statistics and disk
accounting published. An obsolete entry can be detached under the oracle lock
and physically removed after unlocking without waiting for a replacement's
remote download. The sync still waits for that entry's local readers and removal.

## VOE files

A VOE file lives under the segment manifest base at `_voe/<uuid>`. Readers use
the recorded name regardless of extension. Scalar V3 entry `__meta__` stores
the integer `voe_version` and the `voe` range directory. A missing version
denotes version 1. Stream keys are `validity/<fieldID>` and `offsets/<fieldID>`
with one `[]` per anonymous Array item since the last named field. Struct
children share their parent's outer offsets. Empty domains omit validity and
keep one zero Array boundary.

Manifest V8 stores an independent VOE group array. Each new group gets
the next zero-based ordinal and lists its field IDs and files. Names are
relative to `_voe/` on disk. Opening a manifest resolves them against that
manifest's own base, including after a segment copy. An empty group retains
its ordinal and has no files. After retractions the transaction enforces at
most one active group per field. Resolve streams only for current members.

Data operations leave VOE membership unchanged. Writers must explicitly
revoke or replace affected fields in the same transaction as the data change.
Spark backfill revokes coverage for replaced fields even when the row count
stays the same.

Sort, Mix, MergeSort, clustering and full schema rewrites build fresh
streams in final row order for each complete Storage V3 output segment.
Data, statistics and VOE groups share one manifest transaction. Growing
segments append rows before VOE exists. Retries use fresh file names and
can leave unreferenced files under a live segment prefix until cleanup.

Internal V3 schema materialization adds a separate group with the new data.
A new Struct uses its parent ID. A new child of an existing Struct uses its
own ID for inner streams and reads the shared outer List through the parent.

JSON shredding writes a new group for each ordinary V3 field, with its
nullable root bitmap and independent typed columns. Path keys append
`/json` and the shredding column name (JSON Pointer and type) to the field
key. Array offsets count immediate elements, including nulls. The stats
transaction revokes that field's previous membership before registering its
new files. It leaves prior snapshots and other members' files unchanged.
If a JSON object repeats a member, omit its path and descendants from the
VOE directory because shredding can merge values from different members.
SHARED paths, numeric path components and EXISTS use the existing readers.

## Manifest index artifacts

When `dataCoord.index.writeSegmentIndexToManifest` is enabled, new StorageV3
vector/scalar index builds select `IndexStorePathVersion=2` and write to
`<manifest base>/_index/<build>/<version>/<file>`. This includes new indexes on
legacy local segments: they follow that existing manifest base. Disabling the
switch preserves the existing version-0/1 layout selection for new tasks.
New or updated index entries must stay inside that `_index` directory. Parent
traversal and external namespaces are errors.
Builds retain their creation-time publication mode across switch changes and
restarts: version 2 finishes in the manifest, while version 0/1 finishes in etcd.
Readers and cleanup use each artifact's persisted version.

Copy-result admission retains ownership for every verified artifact already
published in the target manifest, including historical JSON flat builds. Query
load filtering must not remove those records: orphan GC needs them until the
artifact is retired, and restart can recover them from the manifest.

Index encryption state describes the completed artifact. Catalog records and
segment summaries store its tri-state enum; manifest index properties store
`milvus.index.encryption_state` as `plain` or `encrypted`. Missing or unknown
values retain conservative admission estimates. Copy/restore and metadata
migration preserve this fact without inspecting file contents.

Resolving v2 index files requires the owning segment's manifest base; load and
snapshot consumers report missing or invalid metadata instead of guessing the
canonical base. Snapshot generation uses its selected segment metadata.
See [design and compatibility](../../design-docs/design_docs/20261019-segment-rooted-index-artifacts.md).

## Expression cache files

Sealed expression caches are disposable local files under
`<localStorage.path>/cache/<nodeID>/expr_cache/` with names
`seg_<segment_id>_<generation>_p<pid>_<process_nonce>_<file_sequence>.cache`.
The generation belongs to a published sealed snapshot; the process/file suffix
also distinguishes replacement files after eviction or reconfiguration.
Retirement and eviction detach shared file owners. The last owner closes and
attempts to unlink its exact original path outside publication/cache locks, so outstanding
reads/writes can finish without deleting a newer file. File headers and allocated
slot reservations remain charged through this last-owner cleanup, including
retired files held by in-flight reads/writes; detachment does not reclaim disk
budget. Unlink failures other than an already absent file emit a warning with
the path and errno. Cleanup is best-effort: destruction still releases the
reservation, with no retry queue, so leftover files are no longer charged.
Offset batches retain decoded bitmaps, not file owners.
Missing generations and
growing segments are ineligible. Rebuild cleans old-process `.cache` files while
excluding all files tagged with the current process, including failed-unlink
leftovers. Reclamation of those leftovers is not guaranteed during that process's
lifetime. Cache files are never restored across
restarts and are not manifests or DataCoord GC objects.

## Primary key compaction scratch

DataNode compaction scratch files live under
`<localStorage.path>/pk_index/_compaction/<hex(clusterID)>-<taskID>-<outputIdBegin>/`.
The cluster ID is hex-encoded to keep tenant identities distinct without path
separators. Each task uses the submitting cluster's storage configuration for
remote inputs and outputs. The executor clears only `pk_index/_compaction` before its first task and
removes individual task directories on Drop/reaping. Ordinary local import
sources cannot use the reserved `pk_index` namespace. `_compaction` is outside
the numeric collection directories scanned by PK-index GC and outside the
`cache/` tree removed by QueryNode on non-POSIX startup. The former top-level
`<localStorage.path>/pkindex_compaction` was not reserved against caller staging;
leave it untouched, including during upgrades. Any leftovers from development
builds require operator inspection before manual cleanup.

## Segment index summaries

DataCoord recovers completed vector and scalar index inventory from catalog
rows and SegmentInfo summaries. Manifest-backed completions publish the pointer
and summary and retire the task in one catalog transaction. An artifact-free
completion records a summary without creating a manifest entry. The write
switch chooses placement for newly created tasks. Forward migration also
requires `dataCoord.index.manifestIndexBackfill.enabled`, which defaults to false.
Inventory consumers combine existing records and summaries independently of
both settings. Full QueryView and `GetIndexInfos` resolve load files from live
catalog tasks and the pinned manifest when its index marker is set. Local
QueryView resolves files from live catalog tasks and the manifest it already
opened for preparation.

The system PK lookup uses the same scalar index publication protocol. Its
reserved index ID is the negative of the positive primary field ID. Its
`STL_SORT` summary must reference a real artifact, including on tiny segments.
File keys belong to the manifest for segment-rooted builds. Readers derive
the PK dispatch marker from the physical identity at load time.

The prepared-version form of `CommitBackfillResult` publishes the requested
forward revision without opening either manifest. A supplied source version
must match the current revision. The manifest producer must preserve the
segment's published index entries and the indexed data. The deprecated
`BatchUpdateManifest` keeps its existing broadcast and pointer-update behavior
with the obsolete summary-mode guard removed.

GC checks the current manifest after a task lookup misses. A new snapshot
blocks index reclamation from revision selection through pin publication.
Queued deletes check pins again before removing files. Dropped-segment GC
clears index readiness before removing files and keeps the manifest and task
rows for retry.

V0 orphan GC freezes its listed directories before reading Copy ownership once.
It then checks installed rows and scans published summaries once. A live
summary retains the published V0 version and leaves older attempts eligible
for exact-key cleanup. A recovered
v3.0.7 Copy task has only its destination partition and segment IDs. While
that task can still publish, GC keeps directories containing matching or
unrecognized objects. GC classifies each remaining directory and rechecks
installed ownership and snapshot protection before deleting its listed keys.
When a persisted dispatch plan exists, Copy checks every returned V0 index
artifact against its exact planned directory before publishing any target.
A result outside the plan fails the task and job so the restore can be retried.

Referenced snapshots retain explicit catalog-backed index files and the
selected revision and BuildID of each manifest-backed artifact. Restore and
export resolve those BuildIDs from their pinned manifests. Exported bundles
carry explicit paths. For a target without manifest-backed snapshot support,
export the snapshot on the source version. The target DataNode must support
every physical index layout in the export. Export preserves the layout, so
v3.0.7 cannot restore an export containing layout-v2 (segment-rooted) index files.

See the [index summary design](../../design-docs/design_docs/20261110-segment-index-summary.md).

## Local upgrade compatibility

The primary key index engine uses sibling `gen-N`, `staged-N`, and `retired-N`
directories. `generationDir` creates the generation path and
`existingGenerations` discovers it using the same `gen-` prefix. Engine `Open`
does not migrate earlier generation directory names. The streaming-node
primary key index stores per-vchannel, per-index local state under
`<localStorage.path>/pk_index/_streaming/<vchannel>/<indexID>/{engine,sst}` (reserved
under `common.PKIndexPath`, separate from `_compaction` and numeric collection
directories). These local names do not change the complete object keys built
by `internal/pkindex/objpath.go`.

The official Docker Compose and embedded standalone launchers run Milvus as the
image's `milvus` user. Before starting Milvus, their one-shot volume initializer
changes an uninitialized bind mount to that image user's numeric UID/GID. A
versioned `.milvus-volume-owner-<uid>-<gid>` marker makes the recursive ownership
migration resumable and prevents repeating it on every start. The marker is
written only after the full ownership change succeeds; changing the image UID or
GID causes a new migration. Restoring files with another owner after the marker
was created requires removing the marker before the next start.

Let `R = localStorage.path` and `M = the legacy minio.rootPath`.

| Existing layout | Upgrade behavior |
| --- | --- |
| `R/<layout>/...` | Use directly |
| Manifest base `M/insert_log/...`, files at `R/M/insert_log/...` | Resolve the loaded manifest to the existing absolute path; read in place |
| `R/<R without leading slash>/<layout>/...` | Move displaced layouts into the standard root at standalone startup |
| Unified indexes under the old process CWD | Move recognized index directories if they remain accessible |

Migration uses rename, merges overlapping directories, and falls back to copy
on cross-filesystem moves. It does not overwrite conflicting files. Restart
resumes from remaining sources. Shutdown cancellation is checked while walking
and between file-copy reads; partial temporary copies are never published. There
is no configured migration timeout, reverse migration, or backup.
Old relative `localStorage.path` configurations are not supported.

`normalizeLocalManifestPath` applies only to locally owned segments, not
remote data or foreign/self-contained snapshots. It updates the loaded view,
without writing the catalog; a later ordinary update may persist the path.
Keep the old `minio.rootPath` unchanged while relative legacy manifests remain.
Compatibility rules must not become new-write rules.

TEXT LOB references contain a file ID and row offset, not their source storage
prefix. Compaction may reuse those encoded references only when every source
manifest and the output manifest have the same partition base. When a legacy
local source under `R/M/insert_log/<c>/<p>` is compacted into a canonical output
under `R/insert_log/<c>/<p>`, the source reader must decode TEXT through the
legacy LOB directory and the output writer must create new LOB files under the
canonical directory. Copying references or merely registering the old LOB file
metadata in the output manifest is not sufficient: readers reconstruct the LOB
directory from the output manifest base.

## Necessary checks, at clear boundaries

Snapshot restore fingerprints include segment path spelling. When a self-contained
snapshot moves between storage identities with the same key prefix, the snapshot
reader rewrites only URIs that still identify the original storage. References
already pointing to the destination retain their spelling so persisted restore
jobs can resume. This is a compatibility exception for persisted path spelling,
not a general storage-routing rule. A prefix change retains the existing prefix
replacement behavior. Restore admission still validates storage identity.

For V2 data references in a self-contained snapshot Avro, DataNode reads object
keys from the actual import storage; a bucket in an embedded URI does not select
another storage.
Root confinement still applies. Referenced snapshots retain source identity
validation. Worker-side conversion to object keys does not define the restore
fingerprint.

Snapshot-source import without `external_spec` also accepts a bucket-relative
metadata object key (`[prefix/]snapshots/<collection_id>/metadata/<snapshot_id>.json`)
resolved against the active instance's configured bucket. Same-prefix
self-contained bundles normalize origin-matching URIs to bare object keys during
import preparation, while any remaining scheme-bearing internal reference is
rejected by `ValidateSnapshotImportPaths`. Restore retains its URI-preserving
behavior.

- Configuration initialization requires an absolute local root and freezes it
  against runtime configuration updates.
- Metadata loading resolves recognized legacy paths and checks their identity.
- Deletion validates its segment/field ownership and applicable root boundary.
  Recursive segment prefixes end in `/`, so `2001` cannot match `20010`.
- Avoid repeated URI or path-spelling blacklists. Check the actual range or
  ownership constraint, and share a helper when the semantics are identical.
- Migration recognizes old CWD indexes by layout and
  `milvus_packed_<type>_index.v3` names, rather than moving arbitrary CWD data.
  Packed files move last during a merge so interrupted leaves stay recognizable.
  Symlinks inside migration paths are refused; automatic alias repair is not
  supported. Root confinement alone does not protect an in-root live alias.

## GC coverage and limits

- A dropped segment with a seal version remains protected while a retained
  pre-seal DataView can still read it as growing. The independent TEXT LOB
  sweep also retains files referenced by the manifests of these segments and
  of segments protected by retained sealed views or their compaction lineage.
- For each VChannel, compacted L0 segments remain protected above the minimum
  of the growing and compacted Transform starts across all retained DataViews.
  An unknown end or a missing frontier on a live collection defers GC.
- Index GC retracts an obsolete build by publishing a new manifest revision
  and a deleted SegmentIndex row in one transaction. The row keeps the file
  inventory across restarts. Physical deletion checks snapshot protection
  and compares the minimum retained DataView revision with current SegmentMeta.
  A retained missing or unhealthy segment blocks deletion even at the same
  revision because a dropped segment cannot publish a retraction. Historical
  TEXT and JSON cleanup uses the same rule. A new reader at a converged
  revision does not block cleanup.
- DataView checks use in-memory indexes, including temporary tombstones and
  legacy zero revisions. Workers repeat the checks under the snapshot guard.
  Busy collections defer affected deletions. After Copy, task and summary
  filtering, V0 orphans without an owner require cluster-wide convergence.
- TEXT LOB GC reads current manifests of live and retained dropped segments
  and the manifests of published snapshots. A required read failure aborts
  the sweep. Before deletion, workers verify the snapshot generation and
  DataView convergence for the LOB's collection. Unknown layouts fall back
  to the cluster-wide check. Historical DataViews require no manifest reads.

- V1/V2: delete recorded files and periodically scan standard layouts for
  orphans, including independent `bm25_stats` files.
- Dropped V3 segments: remove the manifest base directory, including data and
  stats, subject to retention and snapshot protection.
- V3 orphan scan: enumerate `insert_log` and reclaim files without segment
  metadata after the protection period. Files belonging to registered V3
  segments are skipped, even if an individual file is absent from the manifest.
- A dedicated build-aware scan handles canonical `insert_log/.../_index`
  orphans, including those in live V3 segments; snapshot and import protections
  still apply.
- Malformed `_index` paths are skipped by the orphan scan because their build
  ownership cannot be established. Dropped-segment directory cleanup still
  covers them; malformed objects without a segment row can remain orphaned.
- Therefore an uncommitted stats file inside a live V3 segment is not guaranteed
  to be reclaimed by DataCoord's orphan scan.
- Primary key index: only the GC in `internal/datacoord/pkindex/gc` deletes
  under `pk_index/`. Per-vchannel GC finds live vchannels through their manifest
  pointers and keeps the manifest bodies in the retention window and the SSTs
  they reference. Whole-index GC (`index_gc.go`) scans manifest pointers and
  `pk_index/<collectionID>/<indexID>/` prefixes, dropping pointers (and
  notifying compaction via `Observer.ManifestDropped`) and deleting all objects
  of deleted/missing indexes and dropped collections after their configured GC
  tolerances. The other orphan scans do not enter `pk_index/`.
- Legacy `R/M/insert_log` orphan/LOB layouts and old Explore temporary paths
  have separate cleanup gaps. Do not claim this PR repairs all such leftovers.
  Startup cannot recover indexes hidden with an old container's CWD.

## Implementation and regression tests

- Roots and writers: `internal/storagev2/loon_root.go`,
  `internal/core/src/storage/loon_ffi/util.cpp`,
  `internal/storage/binlog_record_writer.go`.
- Upgrade: `cmd/roles/local_layout.go`, `internal/storage/localmigrate/*_test.go`.
- Compatibility: `internal/datacoord/meta_local_manifest*.go` and
  `snapshot_local_manifest_test.go`.
- Cleanup: `internal/datacoord/garbage_collector*.go` and `task_stats*.go`.
- Primary key index: `internal/pkindex/objpath.go`,
  `internal/datacoord/pkindex/manifest/metakey.go`,
  `internal/datacoord/pkindex/gc`.

Source review and unit tests do not replace a real version-to-version upgrade
test. Report which versions, layouts, and failure cases were actually exercised.

## Historical index migration

Backfill copies the explicit index files from path version 0/1 into the existing
segment manifest base's `_index/<build>/<version>` and atomically publishes path
version 2 and its summary with catalog-row retirement. Build IDs and file keys
are unchanged. Forward migration requires both manifest publication and
explicit backfill enablement at DataCoord startup. Existing layouts remain
readable with either setting disabled.

Copies use object-storage server-side Copy operations, concurrently with a shared
bounded budget; no download/upload or local migration fallback is permitted.
Copy failure/cancellation leaves visible metadata at the source. Source files
and all three layout aliases of a retained V3 build's recorded keys/version stay
protected from orphan scans until build retirement, subject to snapshot guards.
This also protects partial destinations across failed attempts and restarts.
See the [migration design](../../design-docs/design_docs/20260901-storagev3-manifest-index-backfill.md).
## Analyzer and file resource sources

New file-resource registrations use `common.fileResource.allowedPath` as their
source boundary. Remote keys remain complete keys, defaulting to
`<storage-root>/file_resource`; local sources default to
`<localStorage.path>/file_resource`. Local relative paths resolve to absolute
paths before registration is persisted. Admission rejects out-of-range paths
before backend probes. `common.fileResource.maxFileSize` limits both reported
size and actual reads to 256 MiB by default. Set it to `0` for unlimited size.
Registered resource downloads retain their recorded path across operator policy
changes and remain bounded by the object's reported size, with atomic cache
publication only after a complete download.

New analyzer local dictionaries use `function.analyzer.local_resource_path`
(default `<localStorage.path>/analyzer`) and `function.analyzer.max_dict_size`.
Request-selected TLS files use the separate generic `tls.allowedPath`
(default `<localStorage.path>/tls`) and a fixed 1 MiB admission limit per file.
New relative dictionary/TLS paths are resolved in the schema before validation
and WAL publication. Existing schema restoration uses the recorded definition
without applying the current directory/size policy. Legacy relative paths retain
their process-working-directory meaning. Inline requests and changed definitions
always pass current admission. Error redaction applies to both paths.

These are admission rules, not immutable content snapshots. Operators must retain
admitted files and protect them from replacement; changing policy does not revoke
existing definitions. Source directories and TLS credentials must remain separate
from disposable caches and from each other. CDC replays recorded schema and
resource paths through existing WAL messages, so corresponding files must be
provisioned on every cluster.

## Snapshot export and Restore paths

The [distributed execution design](../../design-docs/design_docs/20260923-snapshot-export-datanode.md)
owns scheduling, inventory, concurrency, statistics, publication and recovery.
The [external snapshot design](../../design-docs/design_docs/20260609-external-snapshot-export-restore.md)
owns bundle layouts, credentials and relocation.

- All Export ranges share their UUID-namespaced `<job-root>`.
  Lost ranges retry with fresh task IDs in the same root. Pinned immutable
  inputs and equivalent decoded Avro records make late/repeated writes safe
  under complete-object writes. V6 OCF sync markers may differ across retries;
  worker cleanup never deletes these target objects.
- Source keys are complete keys. Preserve native relative data/VOE/LOB layout when
  copying pinned native manifests unchanged. Reject mappings that change it.
  V6 Avro OCF records explicit target paths; top-level metadata relocates native
  entry points. Relocating self-contained bundles rebases their root; referenced
  snapshots retain original paths.
- Ordinary V3 physical inventory comes from the pinned manifest plus nonempty
  PB delta/stats/BM25 supplements, never a segment-directory walk. Export
  selects vector/scalar index artifacts from Avro `IndexFiles` for Avro-backed
  segments, resolves deferred manifest indexes against `BuildIds` when
  `IndexFilesFromManifest` is true, and selects live native manifest index
  artifacts for inline V3 segments when `IndexFilesFromManifest` is false.
  Non-external Restore resolves deferred manifest indexes when
  `IndexFilesFromManifest` is true and retains manifest index fallback when
  Avro `IndexFiles` is empty and `ManifestHasIndex` is not false. Missing
  references/read failures fail closed; they do not enable LIST fallback.
- Copy each referenced `_voe/` file as a manifest object. A source VOE
  object may be absent after a copy by an older worker. Skip that object only
  on a confirmed missing source. Leave the manifest unchanged. The reader
  warns once and falls back to binlogs until the next rewrite. VOE files are
  excluded from insert binlog counts and sizes.
- External Collection Restore also uses the pinned inventory. Before normalization,
  it excludes native references carrying a valid URI scheme and preserves them
  in the copied manifest. The manifest object and snapshot-selected indexes still
  copy. This is reference provenance, not a bucket-equality test; no directory walk
  supplies additional objects.
- Small snapshots may store their self-describing payload inline in MetaKV under
  `datacoord-meta/snapshot-payload/<collectionID>/<snapshotID>` (catalog record
  marks `storage_mode = MetaKV`). When a reader needs an S3 location (for
  example Export or external copy), DataCoord materializes a read-only S3 copy
  under the standard snapshot manifest prefix and records `s3_materialized = true`;
  `DropSnapshot` and GC own deleting both the MetaKV payload and any materialized
  S3 directory.
- Validate raw external URI ownership before key deduplication. Destination
  keys remain literal. Per-segment source/destination conflicts fail before that
  segment writes; there is no task/job-wide preparation barrier.
- Shared immutable LOBs may be copied repeatedly. Restore task cleanup excludes
  the actual target partition's `lobs/` namespace; coordinator cleanup prefixes
  stay segment/index-owned. Reference-aware LOB GC owns orphan reclamation under
  its safety window. Disabling it can retain orphan LOBs.
- Export worker removal never deletes copied objects. Failed/abandoned attempt
  prefixes are not reclaimed by generic orphan GC.
