# Design: Bulk Import a Fixed Lance Snapshot

## Summary

Import V3 reads a fixed Lance snapshot, including a historical version. DataCoord splits its live rows into ranges. PreImport counts rows from those ranges. During Reshard, DataNode uses the milvus-storage `lance-table` reader to stream Arrow batches from the pinned version, skip deleted rows and convert the results to `storage.InsertData`.

Issue: #53864

## Goals

- Import a Lance dataset at an explicit version. There is no implicit `latest`.
- Skip rows deleted at that version.
- Import scalar, JSON, array and vector fields of every type, reading in bounded batches.
- Read remote datasets with the credentials of the import storage, or from another S3-compatible bucket given by the import's `storage.*` options.
- Spread a large dataset over several import tasks.

## Non-Goals

- Struct array fields. A collection with one is refused.
- Filling a Geometry field that has no column. The import then fails, as it does for a Parquet file.
- Lance's own JSON type, which is a binary format, dictionary columns, and Lance's date and time types. A JSON or Timestamptz field is read from strings, as from a Parquet file.
- Writing Lance data.
- External buckets reached with anything but static keys (IAM roles, GCP or Azure identities); the `storage.*` import options carry only static keys today.
- Datasets in Milvus's own storage when that is Tencent COS or Huawei OBS. milvus-storage opens Lance datasets only on AWS or MinIO, GCS, Azure, Aliyun and local disk.
- Support for every dataset in Lance's old file format (`data_storage_version` "legacy", before 2.0). One imports when its row groups hold a multiple of 1024 rows, as they do by default, and no row is deleted, because milvus-storage reads 1024 live rows at a time and they must lie in one row group. Any other may fail the import, and one whose manifest has no row counts, as the first Lance versions wrote it, always does; writing the dataset again in format 2.0 or later makes it importable. The old format also loses some nulls, and the import stores what Lance returns: a null number is 0, a null vector is an ordinary one, usually of zeros, a null list is an empty one, and an empty string in a nullable column is null.

## Request Contract

```json
{
  "collectionName": "movies",
  "files": [["data/movies.lance"]],
  "options": {"lance_version": "3"}
}
```

Lance requires Import V3. The `lance_version` option selects a dataset snapshot independently of the Milvus import version. All option values are strings.

- **Path:** the path is the dataset directory and must end with `.lance`. A trailing `/` is allowed, for example `data/movies.lance/`. One import file holds exactly one dataset directory. With `storage.*` options the path is a key in that external bucket. The path may use only ASCII letters, digits and the punctuation a URL path allows unescaped (``-._~!$&'()*+,;=:@/``), and Proxy rejects any other: Lance and milvus-storage put the path into a URL without escaping it, so `#` and `?` end it and `%` is decoded, each of which opens a different key, and a URL cannot hold a space or a non-ASCII character. A URL parser also resolves `.` and `..` segments, so `a/../b.lance` would open `b.lance`; Proxy rejects those segments, an empty segment, which Lance refuses, and a `:` in the first segment, which would be read as a URL scheme. A leading `/` passes for Milvus's own storage, because paths on local storage are absolute; on remote storage it is dropped, as MinIO does for the files of the other formats. With `storage.*` options Proxy rejects it. LanceDB table names (letters, digits, `-`, `_`, `.`) and `key=value` directories pass. A dataset in a directory of another name has to be copied to one with such a name first, for example a table in a child namespace of Lance's directory catalog (`<hash>_<name>`). A branch (`<dataset>/tree/<branch>`) has to be written again as a dataset of its own: its directory, like any shallow clone, refers to the files of its parent by their full URI, and milvus-storage reads those only in the dataset's own bucket.
- **External bucket:** the import's existing `storage.endpoint`, `storage.bucket`, `storage.accessKeyID`, `storage.secretAccessKey`, `storage.useSSL`, `storage.region` and `storage.useVirtualHost` options select an S3-compatible bucket outside Milvus's storage, with static keys, as for the other formats. Three things differ. For an AWS bucket outside `us-east-1`, `storage.region` must be given and `storage.endpoint` must be the endpoint of that region, such as `s3.us-west-2.amazonaws.com`: the client of the other formats finds both by itself, milvus-storage does not. `storage.useVirtualHost` must be `true` for an Aliyun OSS endpoint, which the other formats recognise by its address and milvus-storage does not. And the keys must be allowed to list the bucket as well as to read it: without that permission S3 answers 403 instead of 404 for a key that does not exist, and Lance tries two names for a version's manifest.
- **Dataset version.** Set `lance_version` to a positive integer. Any retained version is valid, including an older snapshot such as `"2"` when the latest is `"3"`. Keep that version and its files available until the import finishes.
- **One dataset per job:** `lance_version` applies to the whole job, so a job imports exactly one Lance dataset. Proxy rejects a request that has a Lance dataset and any other import file, which would otherwise be read at the same version number of an unrelated history.
- **Columns:** the collection schema decides what is read, and the rules are those of a Parquet file. A field is read from the Lance column with the same name, including the dynamic field from a `$meta` column of JSON objects. A field without a column is filled when it is nullable, has a default value or is the dynamic field (except a Geometry field, which fails the import), is generated when it is an auto-ID primary key or a function output, and fails the import otherwise. A column of the Arrow type null, which a writer gives a column that never held a value, is read as nulls. A column for the auto-ID primary key is refused unless the collection sets `allow_insert_auto_id`, one for a BM25 output always, and one for another function output unless the collection sets `collection.function.allowInsertNonBM25FunctionOutputs`. Lance columns of no field are ignored.
- **Types:**

  | Milvus field | Lance (Arrow) column |
  |---|---|
  | Bool | bool |
  | Int8 / Int16 / Int32 / Int64 | a signed integer that is not wider |
  | Float / Double | float32 or float64, or a signed integer |
  | VarChar / Text | string |
  | JSON | string, one JSON value per row |
  | dynamic field (`$meta`) | string, one JSON object per row |
  | Timestamptz / Geometry | string, ISO 8601 / WKT |
  | Array | list of the element type, by the rules above |
  | FloatVector | list of dim float32; if the field is not nullable, also float64 or a signed integer |
  | Float16Vector | list of dim float16, float32 or float64, or of 2 × dim uint8, or binary of 2 × dim bytes |
  | BFloat16Vector | list of dim float32 or float64, or of 2 × dim uint8, or binary of 2 × dim bytes |
  | Int8Vector | list of dim int8 |
  | BinaryVector | list of dim / 8 uint8, or binary |
  | SparseFloatVector | struct of a list `indices` (int32, uint32, int64 or uint64) and a list `values` (float32 or float64), or string with a JSON object |

  A string is utf8 or large_utf8, a binary is binary or large_binary, and a list is list, large_list or, but not inside the struct of a sparse vector, fixed_size_list, which is Lance's vector type. float16 vectors must be a fixed_size_list. Apart from the large types and float16, these are the types a Parquet file may have, and any other type fails the import.

  A null value in a field with a default value is stored as that default, and the row is valid, as the insert path and the Parquet reader store it. JSON fields, arrays and vectors have no default. A null in `$meta` stays null, which reads like `{}`; in a collection created before the dynamic field became nullable (#46419), it fails the import. Otherwise a null row is accepted only for a nullable field, and a null element of an array only when the field sets `element_nullable`. VarChar values are checked against `max_length` and must be valid UTF-8.

## Design

### Validation before a job is created

Proxy checks the dataset path, `lance_version` and the one-dataset limit. It rejects collections with struct array fields. For new requests without an explicit import version, DataCoord applies `dataCoord.import.enableImportV3`. If the selected version is V2, DataCoord rejects the Lance request before writing to the WAL. Replay uses the version recorded in the WAL.

### Splitting the dataset

While the job is Pending, DataCoord explores the dataset and splits the live rows before creating any tasks.

1. `lance.Split` refuses a collection with a struct array field before storage is touched. Proxy does so too, but a replicated request does not pass Proxy.
2. It checks, through the ChunkManager of the source, that the source answers and has a dataset at the path. A call into milvus-storage cannot be interrupted. While one waits for an endpoint that never answers, which takes minutes, the next open of a storage that the process has not used yet waits for it, and then every other open of a storage does as well. The ChunkManager can be interrupted, and reports a wrong bucket or key as it does for the other formats.
3. It calls `packed.ExploreLanceDataset`, which runs milvus-storage `loon_exttable_explore` with format `lance-table` and the property `reader.exttable.snapshot_id = <version>`. Lance opens exactly that version, lists its fragments and writes them to an explore manifest. DataCoord verifies the `dataset_version` of every listed fragment before splitting the live rows. A dataset with no fragments has zero rows.
4. DataCoord orders fragments by path. `splitRows` divides the live rows into nearly equal ranges. DataCoord stores the dataset and manifest paths in `ImportJob.lance_paths` and just the row bounds in each `ImportFile.lance_source`. It saves both in one metadata update while the job is still Pending and unsplit.

Each range is one import file. Small fragments can share a range, and a large fragment can span ranges. The number of ranges is `min(1024, max(1, floor(liveRows / 100000)))`. An empty snapshot yields one empty range.

**Dispatch.** PreImport receives the compact row ranges. DataCoord copies the dataset and manifest paths into each `lance_source` only when building a Reshard plan. The ordinary `paths` field stays empty, so a worker cannot mistake a range for a whole dataset.

**Background work.** The V3 checker runs up to four Lance splits concurrently. Other imports can progress while a source is unavailable. A canceled split returns promptly, although an in-flight native Explore call can still finish in the background.

**Failures.** A missing dataset or version fails the job. DataCoord retries transient storage errors using the V3 classification rules. For external storage it stops retrying after a minute, though an individual attempt can take longer. Cluster storage has no such retry window. The job stays Pending until the split succeeds, fails or the job ends. If ID allocation or metadata persistence fails, the next checker tick retries the split.

### Reading the pinned version

For each nonempty range, Reshard calls `lance.NewReader` on DataNode.

1. Checks the collection again.
2. Finds its rows in the explore manifest (`packed.ReadLanceFragments`): the fragments that hold them, and which rows of each. It checks that every fragment carries the requested version, and leaves out fragments without live rows.
3. Checks an external source again, as the split does, because it may have stopped answering since. Milvus's own bucket was checked when the DataNode accepted the task.
4. Asks one fragment which of the collection's columns the dataset has (`packed.FindFragmentColumns`) and picks the fields to read. milvus-storage refuses to open a fragment for a column it lacks, and explore does not check the columns, so optional columns have to be left out first. Core answers through the reader's own schema (`FormatReader::get_schema`), without reading data; Lance gives every fragment of a version the version's schema, including columns added after the fragment was written, so one fragment answers for the dataset.
5. Opens `NewFFIPackedReaderWithFragments` over those rows and columns. The Lance fragment reader opens the version stored on each fragment and maps logical rows to physical rows, so deleted rows are skipped.
6. Validates the selected columns and types with `parquet.ValidateSchema`. A mismatch fails the job during Reshard. A snapshot with zero live rows skips Reshard and the dataset column check.

Lance's current file format has no row groups, so milvus-storage reads a fragment in chunks of a fixed number of rows, and never less than one chunk at a time. Its default of 8192 rows is 128 MiB for a 4096-dim vector, whatever the buffer size. For Lance fragments that a caller lists itself, as only the import does, `NewPackedFFIReaderWithColumnGroups` therefore sets `reader.logical_chunk_rows` to 1024, about the most a Parquet import reads at a time. Chunks that fit into the buffer together are still read together, not one by one, which would make a read ten times slower at 30 ms per request. milvus-storage judges what fits from the metadata of the file: exactly for a column of a fixed width, by 8 MiB a page for any other, and by the encoded size when that column has only one page. The last is far too low for long text that repeats, and a column that a fragment lacks counts as nothing but is read as nulls. Such a dataset can take as much memory as the decoded rows of an import file, until milvus-storage estimates it better. The estimate also counts the columns that are not read, so the chunks of a dataset with a wide column that the collection lacks, such as images, are read one by one. So are those of a dataset in the old file format, for which milvus-storage has no estimate. Rows that were deleted between the live rows of a chunk are read and decoded with it, so a long run of deleted rows takes the memory of the whole run. Compacting the dataset with `materialize_deletions_threshold=0` and importing the new version avoids that.

At the end of the stream the reader compares the rows it returned with those of its range, and fails the import when some are missing, as they are when the dataset was replaced meanwhile by one with fewer rows. One with as many rows or more is not noticed. A version of a dataset never changes by itself; only deleting the directory and writing it again does this.

Import V3 decides by the class of an error whether to run the task again (`IsTerminalImportV3Err`), and repeats a task without a limit when it does not know the cause of a native error. So Milvus decides for a dataset that milvus-storage cannot open or read:

- When the dataset cannot be opened, the job fails with the reason, unless milvus-storage counts the error as transient, as it does for throttling. On S3 it does not for a failed connection or an HTTP 500, 502 or 504 that meets a read (GET), so an outage that begins between the first request for a file and its reads fails the job after milvus-storage's own retries, which last less than a minute; one that was there before is retried.
- When the storage fails in the middle of a stream, the task runs again. The error loses its class at the Arrow C interface, which passes on only an errno and the text, so the bridge (`streamErr`) looks in the text for the names milvus-storage gives such errors: `StorageTransient...`, and `AwsErrorNonRetryable` for a failed connection or an HTTP 500, 502 or 504. A read that is answered with 403 or 404 has the second name too; the next run finds the reason when it opens the file, and then the job fails. When the outage lasts, the next run meets it before it opens the dataset: the DataNode checks Milvus's own bucket when it accepts a task, and step 3 checks an external source. The rule holds for every import, because import V3 reads its own sorted intermediate files back through the same stream, whatever the format of the source is. Opening one of these files follows the first point. A file that is gone or no longer readable, and data that Lance cannot decode, fail the job.
- The check of step 3 decides as the one before the split, but without the limit of a minute: a timeout, a refused connection, throttling and a 5xx answer are retried until the source is back, while a connection closed without an answer or a host name that does not resolve fails the job.

Some damaged files make Lance's Rust code panic. milvus-storage returns a panic as an error that nothing retries (milvus-storage#916), so the job fails with the reason. Before that version a panic aborted the process: every DataNode the task was sent to, one after another, or DataCoord while it split the dataset, again after each restart, because the job was still Pending. This does not cover every kind of damage. A damaged length can make Lance allocate memory until the process is killed. And a damaged data file, for example one in the old file format that was cut short, can make Lance read without end: the task then never ends, and cancelling the job does not stop the read.

The reader passes no Arrow schema, so milvus-storage returns Lance's native column types. `GetLoonReader` and `openFFIPackedReader` now accept a null schema; milvus-storage's `Reader` already supports one and derives the types from the source format. Asking for Milvus's internal types instead would be unsafe: the Lance bridge projects columns by name only and labels the stream with the requested types.

### Converting batches

`Read` takes record batches until the insert data reaches the buffer size, counting the function outputs Milvus generates after the read, such as embeddings, as the other readers do (`common.ReadBatchFull`). `Read` returns `io.EOF` when the dataset is exhausted, as every import reader does.

A batch is converted a column at a time by the code of the Parquet import: `parquet.AppendArrowColumn` runs a `FieldReader` over a column in memory instead of one in a file. So a Lance column and a Parquet column with the same values give the same rows and the same errors. Every value is copied, because a batch lives in C memory that is released on the next read.

That code expects a column as the Parquet reader returns it, and a Lance column is different. `plainData` bridges the differences without copying values:

- A batch is a slice of up to 1024 rows of a longer one, so its arrays have an offset, and its lists share the values of all rows. The result starts at its own first row and holds the values of its own rows.
- Strings, binaries and lists can have 64-bit offsets. They become 32-bit offsets, so the 1024 rows must have less than 2 GB of string or binary values, and fewer than 2^31 list elements.
- Lance does not check the offsets it decodes, so those of a damaged file can point anywhere. Offsets that decrease or leave the values fail the import; slicing by them would end the process. One case remains: Arrow's C interface does not pass on how long the values of a string or binary column are, and Arrow takes the length from the column's last offset. When that offset is the damaged one, the import reads memory beyond the values, which can end the process.

The Lance reader checks non-null native float16 vectors for NaN and infinity before converting them to bytes. Already packed FP16/BF16 vectors keep their bit patterns. Nullable floating-point arrays follow the Parquet decoder.

### Storage and credentials

- The dataset is read with the import `StorageConfig`, the same storage and credentials the chunk manager uses for import files. Paths keep the chunk manager's convention: bucket-root keys on remote storage and full paths on local storage.
- Explore writes its manifest under `<root>/__explore_temp__/import_<jobID>/<uuid>/`. Each cluster owns a separate root even if CDC peers share a bucket and job ID. Job GC removes the prefix after retention. An Explore call that finishes after GC can leave a late manifest.
- Reshard stages rows on the DataNode's local disk before sorting and publishing fragments.
- Explore records each fragment as an absolute URI, `scheme://address/bucket/key`, and milvus-storage resolves an absolute URI only through `extfs.<alias>.*` properties. Without them every read fails with "No matching external filesystem config". When a reader has no external source, `NewPackedFFIReaderWithColumnGroups` therefore registers the internal filesystem a second time as `extfs.milvus_internal.*` (`MirrorInternalFsAsExtfs`), with the same values and credentials. That entry matches only URIs with the internal address and bucket, so it grants no access the internal filesystem lacks, and relative paths keep resolving through `fs.*`. The URIs hold `minio.address` as it was during the split, so an import that is still running when this setting changes fails and has to be submitted again.

### External bucket

The Lance reader runs in milvus-storage, so the external bucket's credentials have to reach it as properties, not through the Go source ChunkManager that the other formats use. The reader describes the dataset the way an external collection describes its source, with a `packed.ExternalSpecContext`:

- Source: `minio://endpoint/bucket/key` for plain HTTP, `s3://endpoint/bucket/key` for HTTPS.
- Spec: `{"format":"lance-table","extfs":{...}}` with the access keys, `use_ssl`, `use_virtual_host`, `region`, and `cloud_provider` set to `minio`, which keeps the endpoint as given (no AWS endpoint derivation). `region` is `us-east-1` when `storage.region` is absent, because milvus-storage would otherwise sign for the region of the machine it runs on.

`ExploreLanceDataset` injects these `extfs.*` properties and explores the source URI, and the fragment reader receives the same context, so both read the external bucket with its own credentials. Explore still writes its manifest to Milvus's storage, where DataNode reads it. The spec passes the same validation as an external collection's (`specutil.NormalizeExternalSpec`). DataCoord must be able to reach the source too, because it splits the dataset. The credentials are not written to the explore manifest and never logged; [20261110-external-import-storage.md](20261110-external-import-storage.md) describes how the job and the WAL hold them.

### Row counts and size limits

PreImport computes `TotalRows = RowEnd - RowBegin` from the compact range without opening the dataset. DataCoord assigns IDs from the exact row count.

A range has no physical object of its own. PreImport uses `taskcost.InputBytes` to estimate `TotalMemorySize` from the row count and collection schema. DataCoord uses this estimate only to group ranges into Reshard tasks. PreImport leaves `FileSize` and `DecodedBytes` unset, so the progress API reports `fileSize: 0` for a range of unknown physical size. The estimate cannot reduce the memory reservation or reject a range.

During Reshard, DataNode sums `InsertData.GetMemorySize()` across the decoded batches of each range before generating additional fields. The counter resets for each range. If the sum exceeds `dataNode.import.maxImportFileSizeInGB` (default 16 GiB), the job fails without retrying the task. A fragment or dataset may exceed the limit if each range fits.

Reshard opens all fragments of a range before returning the first row. Many small fragments increase startup time and memory use. Compacting the dataset can reduce both.

## Replication

The Import message carries the import version and `lance_version`. Every cluster needs the same dataset under the same key until all clusters finish. Replicating clusters reject external bucket options (`storage.*`).

Each cluster splits its own copy using the same row-count rule. The primary assigns ID ranges by file position. A different count of files or rows fails the secondary job. Equal row counts cannot detect different contents.

If `UpdateImport` arrives before the secondary finishes splitting, the ACK callback retries while holding the collection lock. This can delay an abort, DDL, flush or switchover. After 60 seconds, DataCoord logs `jobID`, `collectionID` and `waitDuration` at most once per minute until the wait ends.

## Compatibility

The change is additive. The null-schema path in `GetLoonReader` and `openFFIPackedReader` is only taken when the caller passes no schema, which existing callers never do. Four shared rules change for the other formats:

- Import V3 retries a transient native error, such as throttling, also when a storage error wraps it, and a failure of Milvus's own storage in the middle of a read of its sorted intermediate files.
- An ordinary import, which is any but a backup or L0 import, can no longer read files below `<root>/__explore_temp__/` on remote storage, where Lance imports keep their manifests. On local storage it never could.
- A Parquet file with a binary column for a vector field that is not nullable is refused when a row is null or has the wrong length. Before, its rows were stored with shifted values when only the total length fit.
- A Parquet file with a column for a field that Milvus can generate, an auto-ID primary key or a function output, is refused when the type of that column does not fit. Before, its numbers were converted, so 1.7 became the primary key 1.

Explore records the requested snapshot version on each fragment. DataCoord verifies those versions before splitting, and readers use the version in the manifest. Use a DNS name or an IPv4 address for the storage endpoint. The current milvus-storage revision can drop the brackets around an IPv6 literal when constructing fragment URIs.

Use Lance import only after every Proxy, coordinator and DataNode is upgraded, in every cluster of a CDC topology. Until then a request can fail, but within one cluster it imports nothing: an older Proxy refuses the path, and an older DataNode finds no file that it can read and fails the task. An older secondary fails its copy of the job, and a commit then imports the rows on the primary only.

Every release must split a dataset by the same rule. The clusters of a CDC topology split it independently, so if a later release changed the rule, clusters on different releases would disagree on the files, and the secondary would fail the job.

## Testing

- Unit tests cover request validation, V2 rejection before WAL append, split boundaries, empty snapshots, metadata-only PreImport, per-range size limits, column conversion, and reads that return a different number of rows than expected.
- DataCoord tests cover duplicate split attempts, retries, cancellation, recovery from persisted ranges, early replicated ID ranges, and manifest cleanup.
- Integration tests in `tests/integration/import/lance_test.go` compare rows from historical and current snapshots under Import V3.
- The Go client suite in `tests/go_client/testcases/import_lance_test.go` exercises pinned versions, deleted rows, range boundaries, external storage, legacy files, missing versions and field values.

## Alternatives Considered

- **One import file for the whole dataset.** One task would read all of it on one DataNode, however large. Rejected.
- **Split only at fragment boundaries.** A single large fragment would keep one worker busy and could exceed the per-range size limit. Splitting by live row count also groups small fragments.
- **Let each task explore the dataset and pick its share.** Every task would list the dataset again, and DataCoord would still need the number of rows to plan. Rejected.
- **Convert to a temporary Parquet file and reuse the Parquet reader.** This was the first version of this design. The Parquet reader reads through the chunk manager, so a local temp file is not readable on remote storage; a full copy also risks disk exhaustion and leaves plaintext outside managed storage. Rejected.
- **A Go Lance client.** No Go module exists, and milvus-storage already ships a Lance reader. Rejected.
- **Resolve the latest version implicitly.** Breaks deterministic imports. Rejected.
