# Storage path contract

Read this before changing storage paths, manifests, local migration, or GC.
Update it with the code when a path or ownership rule changes.

## Complete keys

ChunkManager receives complete keys; it does not prepend its root.

| Backend | Key | Example |
| --- | --- | --- |
| Local | Absolute filesystem path including `localStorage.path` | `/var/lib/milvus/data/insert_log/1/2/3/...` |
| Remote | Bucket-relative object key, normally including `minio.rootPath` | `files/insert_log/1/2/3/...` |

**New local segment/index namespaces never use minio.rootPath.** Updates to an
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

## Storage V2 column groups

Rows follow the order in which each column group's files are recorded in
the segment metadata. LogIDs can go down between files, in every group or
only in some. A writer may still hold IDs it cached before a WAL handoff,
and an import records files as they finish. Never sort V2 files by LogID,
and never reject such a list. V1 keeps sorting by numeric LogID, because
existing V1 indexes were built in that order. V3 follows the manifest.

A writer that takes over a channel with V2 growing data drops its cached
IDs, so nodes on an older release, which still sort, read the same rows. A
restore that only receives a directory has no recorded order and sorts
files by path.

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

## Index encryption metadata

New packed scalar index builds record the concrete writer encryption mode in
index task results and catalog metadata. Load admission uses that persisted fact
without reading index files. Snapshots and copy/restore preserve the state.
Historical, non-packed and empty builds retain unknown state and the existing
plugin-based fallback; file-aware loading still uses the actual file marker.

## Ordinary import source overrides

Ordinary imports with `storage.*` options use an independent S3-compatible
source bucket and credentials. Their file paths are complete bucket-relative
keys: no scheme or leading slash, and no root prefix or path normalization.
The cluster's internal-layout denylist applies only to imports using cluster
storage; explicitly authenticated external sources use their own object
permissions. All output writes retain the cluster chunk manager and layout.
See [source storage design](../../design-docs/design_docs/20261110-external-import-storage.md).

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
- Dropped V3 segments: remove the manifest base directory, including data and
  stats, subject to retention and snapshot protection.
- V3 orphan scan: enumerate `insert_log` and reclaim files without segment
  metadata after the protection period. Files belonging to registered V3
  segments are skipped, even if an individual file is absent from the manifest.
- Therefore an uncommitted stats file inside a live V3 segment is not guaranteed
  to be reclaimed by DataCoord's orphan scan.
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

Source review and unit tests do not replace a real version-to-version upgrade
test. Report which versions, layouts, and failure cases were actually exercised.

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
- Source keys are complete keys. Preserve native relative data/LOB layout when
  copying pinned native manifests unchanged. Reject mappings that change it.
  V6 Avro OCF records explicit target paths; top-level metadata relocates native
  entry points. Relocating self-contained bundles rebases their root; referenced
  snapshots retain original paths.
- Ordinary V3 physical inventory comes from the pinned manifest plus nonempty
  PB delta/stats/BM25 supplements, never a segment-directory walk. Export and
  Restore select vector/scalar index artifacts from Avro IndexFiles alone
  (including an empty inventory). Missing references/read failures fail closed;
  they do not enable LIST fallback.
- External Collection Restore also uses the pinned inventory. Before normalization,
  it excludes native references carrying a valid URI scheme and preserves them
  in the copied manifest. The manifest object and snapshot-selected indexes still
  copy. This is reference provenance, not a bucket-equality test; no directory walk
  supplies additional objects.
- Validate raw external URI ownership before key deduplication. Destination
  keys remain literal. Per-segment source/destination conflicts fail before that
  segment writes; there is no task/job-wide preparation barrier.
- Shared immutable LOBs may be copied repeatedly. Restore task cleanup excludes
  the actual target partition's `lobs/` namespace; coordinator cleanup prefixes
  stay segment/index-owned. Reference-aware LOB GC owns orphan reclamation under
  its safety window. Disabling it can retain orphan LOBs.
- Export worker removal never deletes copied objects. Failed/abandoned attempt
  prefixes are not reclaimed by generic orphan GC.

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
