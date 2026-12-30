# External Parquet footer bundles

Opening many small external Parquet files can require a separate remote read
for each footer. DataNode can collect the footers during refresh and store them
in Vortex shards beside the segment manifest. A reader can then fetch metadata
for several files together. Row data still comes from the external source.

## Rollout

Rebuild Milvus and its native libraries together against
[milvus-storage 7eb4f9a](https://github.com/milvus-io/milvus-storage/blob/7eb4f9af15e2eff92127a296e13f9a042d1e9153/docs/exttable-footer-aggregation-design.md).
The Explore output arguments and column group ABI changed. Upgrade readers
and restore workers before enabling writes. The two startup settings are
independent and require a restart.

| Setting | Default | Effect |
| --- | --- | --- |
| `common.storage.footerBundle.writeEnabled` | `false` | Build shards for new raw Parquet external segments during refresh. |
| `common.storage.footerBundle.readEnabled` | `true` | Let new readers look up a footer in a matching shard. Disabling this skips all shard reads. |

Enable writes only for **immutable source paths**. Replacing a file at the
same path with another of equal size can leave stale metadata undetected.
Disable reads to bypass existing bundles. Disabling writes stops new builds
and leaves existing manifests intact.

## Refresh and publication

Explore still produces a temporary manifest for discovery and row counting.
Only after segment assignment does DataNode pass a new segment's column
groups to the storage builder. Both ordinary refresh and function input
creation use the request's collection ID, source and spec for external reads.
The primary filesystem owns the manifest and its shards.

The builder extracts each distinct path once per group. It returns a copy with
the original file order, row ranges and paths, including repeated fragments.
It attaches file and footer sizes to the matching entries. DataNode commits
that copy together with the original Struct bindings. Encrypted or unreadable
footers are skipped. A shard write failure leaves the group readable through
the original files. Hard FFI errors and transaction failures fail the attempt.

At most 64 builds can run per process. Each takes one shared manifest FFI
slot after acquiring a build slot. Open, build, commit and cleanup release
their slots before the next blocking operation. Cancellation interrupts
admission and is checked again after a build. An in-flight native call must
return before Go can release its inputs.

On failure after a build, DataNode attempts to remove only shards returned
for this attempt. A lost commit acknowledgement can hide a successful write.
Cleanup checks publication first and skips deletion when it cannot verify
ownership. A crash or cleanup failure can leave a shard until segment GC.

## Reads and lifecycle

The Go sampling path and the native QueryNode, index and function readers
use the same settings. The storage reader caches shard metadata per reader.
Old manifests, missing or invalid shards and unusable footer entries fall
back to the original Parquet reader. Source read errors still propagate.
To verify a hit, check shard and source footer I/O on a fresh reader as well
as the returned rows. A successful row read alone also occurs on fallback.

Incremental refresh reuses unchanged segments without backfilling them.
Function outputs, added columns, indexes and stats update the existing
manifest and retain the original groups. Each cluster manages these physical
files locally. No WAL message or collection schema change is needed.

The [storage path contract](../../agent_guides/storage/path_contract.md#external-parquet-footer-bundles)
defines ownership and relocation. Snapshot restore enumerates the pinned
manifest and copies its referenced shards under the destination segment
while retaining external URIs. A failed copy follows the existing restore
failure policy even though a reader could fall back. External collection
Export eligibility is unchanged.
