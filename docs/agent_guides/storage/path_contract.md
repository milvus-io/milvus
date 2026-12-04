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
  `minio.rootPath/pk_index/<collectionID>/<vchannel>/`: manifest bodies in
  `manifest/<version>-<uuid>.pb` and SSTs in `sst/<id>.sst`. All writers, the
  manifest service and its GC build these keys with
  `internal/pkindex/objpath.go`. `pk_index` is `common.PKIndexPath` and is
  listed in `InternalStorageRootSegments`. The manifest pointers are meta kv
  keys under `pkindex-meta/manifest/`, built by
  `internal/datacoord/pkindex/manifest`. A flush also reads the streaming
  coordinator key `streamingcoord-meta/pchannel/<pchannel>`, built by
  `BuildPChannelInfoPath` in `internal/metastore/kv/streamingcoord`.
- Readers consume the complete key recorded in metadata or the manifest.
  They must not prepend another root.
- Some API fields describe relative file names rather than complete keys.
  TEXT stats results contain complete keys; JSON stats results contain names
  relative to their field's stats directory. Resolve those names once at the
  consuming boundary.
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

## Manifest index artifacts

When `dataCoord.index.writeSegmentIndexToManifest` is enabled, new StorageV3
vector/scalar index builds select `IndexStorePathVersion=2` and write to
`<manifest base>/_index/<build>/<version>/<file>`. This includes new indexes on
legacy local segments: they follow that existing manifest base. Disabling the
switch preserves the existing version-0/1 layout selection for new tasks.
New or updated index entries must stay inside that `_index` directory; parent
traversal and external namespaces are errors. Existing entries are not migrated.
Builds retain their creation-time publication mode across switch changes and
restarts: version 2 finishes in the manifest, while version 0/1 finishes in etcd.
Readers and cleanup use each artifact's persisted version.
DataCoord keeps file names in memory for every catalog-backed build. It can
release them when the build is published to the segment manifest. Rollback
restores the names to memory when it restores the catalog row.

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
canonical base. `SegmentInfo.ManifestPath` is the sole source of the published
revision for ordinary manifest-backed index file reads. QueryView and snapshot
creation read index files from the captured segment revision. If that lookup
fails and the segment has since published a different revision, the caller
recaptures the segment and its indexes together.
Once a snapshot is created, restore uses the revision recorded in that snapshot.
When a new build replaces the same index, DataCoord keeps the displaced build's
exact keys with its retained task record for a possible rollback.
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

## New-cluster index summary mode

`dataCoord.index.segmentIndexSummariesEnabled` selects an immutable mode at
initial startup of an empty cluster. Completed vector/scalar index inventory
lives in `SegmentInfo.index_summaries`; file lists remain in segment manifests
and are read on demand. Active and pending-cleanup tasks retain catalog rows.
Manifest publication updates the pointer and summary and retires the task in
one catalog transaction. An artifact-free completion retains a summary without
creating a manifest index entry. GC must consult the current manifest after an
active-task lookup misses; absence from the task table does not prove orphanhood.
A new snapshot blocks index reclamation in its collection from revision selection
through pin publication. Queued deletes check snapshot pins again before removing
files. Dropped-segment GC clears completed index readiness before deleting files
and retains the manifest and any task rows for retry.
Referenced snapshots in summary mode record the selected manifest revisions and
build IDs without opening segment manifests. Restore and export resolve the
selected build IDs using those revisions. Exported bundles carry explicit index
file paths.
To restore a summary-mode snapshot on an older reader without manifest-backed
snapshot support, export it on the source version and use the self-contained
bundle. Older readers can ignore the deferred-file marker in referenced
snapshots and rebuild the indexes.
Historical migration, rollback, incompatible snapshot restore and direct manifest
version adoption are unsupported in this mode. See the
[index summary design](../../design-docs/design_docs/20261110-segment-index-summary.md).

## Local upgrade compatibility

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

- V1/V2: delete recorded files and periodically scan standard layouts for
  orphans, including independent `bm25_stats` files.
- Dropped V3 segments: after retention and snapshot checks, remove the
  `index_files` and `index_v1` directories for each known build ID and index
  version, then the manifest base directory with its data, stats and `_index`.
  A marked segment's manifest also identifies builds missing from task metadata.
  The segment and its deletion markers survive a failed storage cleanup.
- Dropping a single V3 index removes that build/version directory in all
  three layouts before retracting its matching manifest entry. Both operations
  locate directories without a per-build file-name lookup. If the segment
  record is already gone, a manifest-backed build can still be cleaned in the
  two external layouts. A catalog-only v0/v1 record without a segment row
  retains legacy file-key cleanup because its storage version is unknown.
- V3 orphan scan: enumerate `insert_log` and reclaim files without segment
  metadata after the protection period. Files belonging to registered V3
  segments are skipped, even if an individual file is absent from the manifest.
- A dedicated build-aware scan handles canonical `insert_log/.../_index`
  orphans, including those in live V3 segments; snapshot and import protections
  still apply. For a finished V3 build with files, its entire current build/version
  directory is protected in each supported migration layout. Orphan scans can
  classify a directory from the cached build record without opening a manifest.
  Extra files in that directory become eligible when the version retires.
- Malformed `_index` paths are skipped by the orphan scan because their build
  ownership cannot be established. Dropped-segment directory cleanup still
  covers them; malformed objects without a segment row can remain orphaned.
- Therefore an uncommitted stats file inside a live V3 segment is not guaranteed
  to be reclaimed by DataCoord's orphan scan.
- Primary key index: only the GC in `internal/datacoord/pkindex/gc` deletes
  under `pk_index/`. It finds a vchannel only through its manifest pointer,
  and keeps the manifest bodies of the retention and the SSTs that they
  reference. The other orphan scans do not enter `pk_index/`. Nothing deletes
  a `pk_index/<collectionID>/` prefix after a collection drop, or the objects
  of a vchannel whose first manifest commit never succeeded.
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
version 2 with catalog-row retirement. Rollback copies v2 files to the
collection-rooted `index_v1` namespace before restoring a path-version-1 catalog
row and retracting the manifest entry. Existing v0/v1 rollback records keep their
layout. Build IDs and file keys are unchanged.

Copies use object-storage server-side Copy operations, concurrently with a shared
bounded budget; no download/upload or local migration fallback is permitted.
Copy failure/cancellation leaves visible metadata at the source. Source files
and all three directory layout aliases of a retained V3 build/version stay
protected from orphan scans until build retirement, subject to snapshot guards.
This also protects partial destinations across failed attempts and restarts.
See the [migration design](../../design-docs/design_docs/20260901-storagev3-manifest-index-backfill.md).

## Analyzer and file resource sources

New file-resource registrations use `common.fileResource.allowedPath` as their
source boundary. Remote keys remain complete keys, defaulting to
`<storage-root>/file_resource`; local sources default to
`<localStorage.path>/file_resource`. Local relative paths resolve to absolute
paths before registration is persisted. Admission rejects out-of-range paths
before backend probes and bounds actual reads as well as size metadata.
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
