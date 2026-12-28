# Backfill manifest commits on Milvus 3.0

[Upstream design and implementation](https://github.com/milvus-io/milvus/pull/53491).

## Result and publication

Spark writes a result JSON object. Each DataCoord reads it from the configured
object store and commits it against that cluster's catalog. The primary and
standby require separate submissions and validate their own segment identities,
collection schema, partition and flushed state. Roll out a compatible receiver
on each cluster before enabling delta output on the producer.

- V2 carries column groups. DataCoord uses its existing column-group upsert
  and preserves its binlog key and row-count conventions.
- Legacy V3 carries a pre-built manifest version. A positive `sourceVersion`
  pins the revision used to build it. Old results without that field can
  still advance the pointer on the same base. Both forms require an advance.
- Delta V3 carries `ops`. Each operation describes an add or replace by
  field-ID strings, file paths, format and row ranges. Files must belong to
  the target segment's existing `_data/` directory. The handler checks fields
  against the collection schema and checks the schema version before dispatch.

A matching group with the same columns and file paths/ranges is an idempotent
replay. An add conflicts with an existing group with different files. A
replace with different files is a new write. Producers must order distinct
replacements for the same column. A partial replay pins the revision on which
the handler omitted operations. A moved pointer requires reclassification.

## Native storage

Milvus 3.0 pins milvus-storage at
`03e239603a9f39559ef2aba4f616f9cc05cbd1b3`. The synchronous
`packed.CommitManifestUpdates(base, version, ...)` opens a loon transaction
against that revision. A replace stages `loon_transaction_drop_column` and
`loon_transaction_add_column_group` in one transaction. Native apply removes
the target columns, empty groups and their manifest indexes before validating
the new groups. The overwrite resolver applies updates to the specified read
revision. A larger returned version alone cannot prove that a concurrent
catalog update is included.

## DataCoord on 3.0

Manifest preparation reads the current catalog pointer and writes the new
revision outside the segment metadata lock. A delta can rebase on updates
already published when preparation starts. At publication, DataCoord takes
`SegMu`, checks the segment state and base pointer again, and applies the
new pointer to a clone of the latest segment record. A concurrent manifest
change during I/O fails publication. Retrying the result reads the new base.
An unreferenced prepared revision can remain after a conflict or catalog error.

Add and legacy results are prepared with bounded concurrency. Each V3 batch
fits both the RPC batch cap and the catalog's transaction operation limit.
The catalog uses `CommitWithoutFallback` for manifest publication. If the
limit changes while a batch is preparing, an oversized transaction fails
before the first metadata write. Callers receive per-segment outcomes.

A replace uses its own catalog transaction. The index catalog serializes
segment index admissions/removals for that segment and locks matching builds
in build-ID order. It reclaims live build records for the replaced fields.
The same transaction publishes the segment pointer, clears the segment's
text/JSON statistics for those fields, and deletes the affected build keys.
In-memory changes follow catalog success. A subsequent build reads the new
manifest. The index definitions remain available to schedule the rebuild.

The public `BatchUpdateManifest` RPC keeps its existing broadcast path.
`CommitBackfillResult` publishes synchronously. Collection DDL can still
advance the schema between the final schema check and publication. The native
column drop also leaves named manifest statistics and materialized outputs
derived from replaced fields in place. Rebuilding those derived artifacts
requires a separate lifecycle.

## Reporting statistics for a V3 delta

A writer can set `statsContractVersion` to `1` at the result root together
with the snapshot's explicit, non-negative `schemaVersion`. DataCoord checks
it against the live schema before segment classification and again before
each commit batch, including version zero for a new collection. An unavailable
schema returns a retriable service error. A version mismatch requires a new
backfill against the current schema.

Every segment in that result must contain `ops`, its full `rowCount`, and a
`writeStats` object. For example, a writer adding field 105 to a 100,000-row
segment read at manifest revision 7 would include this object in the segment
entry.

```json
{
  "writeStats": {
    "baseVersion": 7,
    "groups": [{
      "fieldIds": [105],
      "format": "parquet",
      "files": [{
        "path": "files/insert_log/10/20/30/_data/v.parquet",
        "startIndex": 0,
        "endIndex": 100000,
        "memorySize": 51200000,
        "fields": {"105": {"nullCount": 0}}
      }]
    }]
  }
}
```

Report one single-field group per operation, in operation order. File paths,
formats and file-local row ranges must match the manifest descriptors.
`memorySize` counts uncompressed in-memory bytes. Report the absolute null
count for each output file, including zero. For element-nullable vector
arrays also report `validElementCount` for each file. Include the rows
preserved by a replacement in all measurements.

DataCoord verifies the source revision, row coverage and existing group
statistics before publication. It rejects a replacement that would split an
existing shared group. A retry after publication must match the files and
statistics already installed. Unversioned results use the legacy commit
path. Writers producing V2 or prebuilt V3 results cannot opt into version 1.

For a V3 delta without `writeStats`, DataCoord removes the old null and
valid-element counts for columns actually replaced when it publishes the new
manifest. Replayed operations keep their counts. An unknown null count lets
the index worker check ordinary nullable vectors if the segment is large
enough. This does not recompute the segment's byte or file totals.

A measured result may rebase after L0 deletes, index publication, or another
change that leaves its target column groups identical to those in the source
revision. DataCoord reads both manifests when needed and checks the complete
target group descriptors. The catalog commit pins the revision it inspected.
A concurrent change after inspection can be retried with the same result.

If a legacy add left a single-field group out of the stored statistics,
include a measured `replace` for that field with fresh files in the next
result. DataCoord can then install the measured group alongside any new
columns, provided the stored file and byte totals match the other groups.
An untouched group with missing measurements or inconsistent baseline totals
requires repair before publishing. A successful single-segment replacement
also wakes the index inspector to schedule missing builds.
