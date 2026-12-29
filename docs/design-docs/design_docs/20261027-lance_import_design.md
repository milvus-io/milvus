# Design: Bulk Import a Fixed Lance Snapshot

## Summary

Bulk import can read one fixed version of a Lance dataset. DataCoord first splits the rows of that version into import files, so a large dataset is read by several tasks. The Lance reader on DataNode reuses milvus-storage's `lance-table` format, which Milvus already links for external collections: it opens the requested dataset version, skips deleted rows and streams Arrow record batches. It converts each batch to `storage.InsertData`, so the rest of the import pipeline is unchanged. No data is staged in a temporary file.

Issue: #53864

## Goals

- Import a Lance dataset at an explicit version; there is no implicit "latest".
- Skip rows deleted at that version.
- Map scalar fields and FP32 vectors, reading in bounded batches.
- Read remote datasets with the credentials of the import storage, or from another S3-compatible bucket given by the import's `storage.*` options.
- Spread a large dataset over several import tasks.

## Non-Goals

- Struct array fields. A collection with one is refused.
- Filling a Geometry field that has no column, which no import does yet.
- Lance's own JSON type, which is a binary format, dictionary columns, and Lance's date and time types. A JSON or Timestamptz field is read from strings, as from a Parquet file.
- Writing Lance data.
- External buckets reached with anything but static keys (IAM roles, GCP or Azure identities); the `storage.*` import options carry only static keys today.
- Datasets in Milvus's own storage when that is Tencent COS or Huawei OBS. milvus-storage opens Lance datasets only on AWS or MinIO, GCS, Azure, Aliyun and local disk.
- Every dataset in Lance's old file format (`data_storage_version` "legacy", before 2.0). One imports when its row groups hold a multiple of 1024 rows, as they do by default, and no row is deleted, because milvus-storage reads 1024 live rows at a time and they must lie in one row group. Any other may fail the import, and one whose manifest has no row counts, as the first Lance versions wrote it, always does; writing the dataset again in format 2.0 or later makes it importable. The old format also loses some nulls, and the import stores what Lance returns: a null number is 0, a null vector is an ordinary one, usually of zeros, a null list is an empty one, and an empty string in a nullable column is null.

## Request Contract

- **Path:** the path is the dataset directory and must end with `.lance`. A trailing `/` is allowed, for example `data/movies.lance/`. One import file holds exactly one dataset directory. With `storage.*` options the path is a key in that external bucket. The path may use only ASCII letters, digits and the punctuation a URL path allows unescaped (``-._~!$&'()*+,;=:@/``), and Proxy rejects any other: Lance and milvus-storage put the path into a URL without escaping it, so `#` and `?` end it and `%` is decoded, each of which opens a different key, and a URL cannot hold a space or a non-ASCII character. A URL parser also resolves `.` and `..` segments, so `a/../b.lance` would open `b.lance`; Proxy rejects those segments, an empty segment, which Lance refuses, and a `:` in the first segment, which would be read as a URL scheme. A leading `/` passes for Milvus's own storage, because paths on local storage are absolute; on remote storage the import then finds no dataset. With `storage.*` options Proxy rejects it. LanceDB table names (letters, digits, `-`, `_`, `.`) and `key=value` directories pass. A dataset in a directory of another name has to be copied to one with such a name first, for example a table in a child namespace of Lance's directory catalog (`<hash>_<name>`). A branch (`<dataset>/tree/<branch>`) has to be written again as a dataset of its own: its directory, like any shallow clone, refers to the files of its parent by their full URI, and milvus-storage reads those only in the dataset's own bucket.
- **External bucket:** the import's existing `storage.endpoint`, `storage.bucket`, `storage.accessKeyID`, `storage.secretAccessKey`, `storage.useSSL`, `storage.region` and `storage.useVirtualHost` options select an S3-compatible bucket outside Milvus's storage, with static keys, as for the other formats. Three things differ. For an AWS bucket outside `us-east-1`, `storage.region` must be given and `storage.endpoint` must be the endpoint of that region, such as `s3.us-west-2.amazonaws.com`: the client of the other formats finds both by itself, milvus-storage does not. `storage.useVirtualHost` must be `true` for an Aliyun OSS endpoint, which the other formats recognise by its address and milvus-storage does not. And the keys must be allowed to list the bucket as well as to read it: without that permission S3 answers 403 instead of 404 for a key that does not exist, and Lance tries two names for a version's manifest.
- **Version:** the option `lance_version` is required. It must be a positive integer (Lance versions are 1-based); `0`, a missing value or a non-integer is rejected. The version must exist until the import is done, so it must not be removed by Lance's `cleanup_old_versions` meanwhile.
- **One dataset per job:** `lance_version` applies to the whole job, so a job imports exactly one Lance dataset. Proxy rejects a request that has a Lance dataset and any other import file, which would otherwise be read at the same version number of an unrelated history.
- **Columns:** the collection schema decides what is read, and the rules are those of a Parquet file. A field is read from the Lance column with the same name, including the dynamic field from a `$meta` column of JSON objects. A field without a column is filled when it is nullable, has a default value or is the dynamic field, is generated when it is an auto-ID primary key or a function output, and fails the import otherwise. A column of the Arrow type null, which a writer gives a column that never held a value, is read as nulls. A column for the auto-ID primary key is refused unless the collection sets `allow_insert_auto_id`, one for a BM25 output always, and one for another function output unless the collection sets `collection.function.allowInsertNonBM25FunctionOutputs`. Lance columns of no field are ignored.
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
  | Float16Vector | list of dim float16, float32 or float64, or of 2 × dim uint8 |
  | BFloat16Vector | list of dim float32 or float64, or of 2 × dim uint8 |
  | Int8Vector | list of dim int8 |
  | BinaryVector | list of dim / 8 uint8, or binary |
  | SparseFloatVector | struct of a list `indices` (int32, uint32, int64 or uint64) and a list `values` (float32 or float64), or string with a JSON object |

  A string is utf8 or large_utf8, a binary is binary or large_binary, and a list is list, large_list or, but not inside the struct of a sparse vector, fixed_size_list, which is Lance's vector type. float16 vectors must be a fixed_size_list. Apart from the large types and float16, these are the types a Parquet file may have, and any other type fails the import.

  A null value in a field with a default value is stored as that default, and the row is valid, as the insert path and the Parquet reader store it. JSON fields, arrays and vectors have no default. A null in `$meta` stays null, which reads like `{}`; in a collection created before the dynamic field became nullable (#46419), it fails the import. Otherwise a null is accepted only for a nullable field. VarChar values are checked against `max_length` and must be valid UTF-8.

## Design

### Validation before a job is created

Proxy already calls `GetFileType` for every import file. It now also calls `ValidateFileTypeOptions`, which checks `lance_version` for a Lance file, so a request with a bad version fails synchronously instead of creating a job that can only fail; the reader checks it again. Proxy also rejects a request that has a Lance dataset and any other import file (`ValidateLanceImportFiles`), because the version applies to the whole job.

### Splitting the dataset

A job starts with one import file, the dataset directory. In Pending, before any task exists, DataCoord splits it: it explores the dataset once, as an external collection refresh explores its source, and gives each import file a range of the dataset's rows.

1. `lance.Split` refuses a collection with a struct array field before storage is touched.
2. It checks, through the ChunkManager of the source, that the source answers and has a dataset at the path. A call into milvus-storage cannot be interrupted, and while one waits for an endpoint that never answers, which takes minutes, milvus-storage holds a lock that every other open of a storage in the process needs. The ChunkManager can be interrupted, and reports a wrong bucket or key as it does for the other formats.
3. It calls `packed.ExploreLanceDataset`, which runs milvus-storage `loon_exttable_explore` with format `lance-table` and the property `reader.exttable.snapshot_id = <version>`. Lance opens exactly that version, lists its fragments and writes them to an explore manifest. Each fragment records the opened version in its `dataset_version` property, and its row count excludes deleted rows.
4. `splitRows` cuts the live rows of the version, numbered through the fragments in the order of their paths, into ranges of the same size. Each range becomes an `ImportFile` with a `LanceImportSource`: the dataset path, the manifest path and the range. DataCoord replaces the job's file with them in one metadata update, and only while the job is still Pending and unsplit.

From there on the dataset is a set of files like any other import: DataCoord groups them into tasks, counts them, sizes them and gives them ID ranges one by one.

**Size of an import file.** Every file has at least 100,000 rows, or 1/1024 of the dataset's when that is more; a smaller dataset is one file. How the rows are spread over fragments does not matter. The thousands of small fragments that frequent appends leave behind share files: every file costs a dataset open, and import V2 scans only two files per preimport task. A large fragment is read by several tasks, and `maxImportFileSizeInGB` applies to the rows of one file and not to the fragment: with a 4096-dim FP32 vector, a fragment of Lance's default 1,048,576 rows is larger than the default limit of 16 GB. A file can still exceed it when a row takes more than about 86 KB, because a file can have up to 199,999 rows, or when the dataset is larger than 1024 times the limit. The setting must then be raised. A job never has more than 1024 files, which bounds its metadata to about that of the largest import request. A version without rows gives one file that reads nothing.

**In the background.** On import V2 and V3 the split runs in a pool of four (`preparer`, which V2 also expands snapshot imports with, in a pool of their own), so a slow source holds up neither the state machine nor imports of other formats. `ExploreLanceDataset` returns when its context ends and leaves a native call that has not returned to finish by itself, so aborting the job or stopping DataCoord does not wait for the source. All Lance imports of the same import version share the four places. A source that does not answer takes one for about a minute, so several of them delay the split of other datasets.

**Failures.** The class of the error decides, as it does for the tasks of import V3 (`IsTerminalImportV3Err`). A missing dataset or version, refused credentials, a host name that does not resolve or a connection that is closed without an answer fails the job at once with its reason. A timeout, a refused connection, throttling and a 5xx answer are retried. An external source gets a minute, and then the job fails too: a wrong endpoint looks like an outage, and a job has no timeout unless its request sets one. Milvus's own storage has no such limit. Giving up there would make the clusters of a CDC topology differ: when only one cluster's storage is down, the others import the rows and it does not. While the job waits it stays Pending, and only DataCoord's log has the reason. Without that storage it ends only when its request set a timeout or its collection is dropped, which a secondary that already has the ID ranges cannot do (see Replication); a job that commits by itself, the default, cannot be aborted. The errors that fail the job at once can still have that effect, and so can a failed connection or an HTTP 500 during explore, which milvus-storage reports as final after its own retries, which last less than a minute. When DataCoord itself fails to allocate IDs or to save the split, the next checker tick splits the dataset again.

**`paths` stays empty.** A split file names the dataset only in `lance_source`, so code that reads `paths` cannot take a range for the whole dataset, and a DataNode that does not know `lance_source` finds no file and fails the task.

**Replication.** Each cluster of a CDC topology splits its own copy of the job, and the primary's ID ranges are matched to files by position, so all clusters must split alike. The split depends only on the number of live rows and on constants, never on configuration, and the order of the rows on the paths of the fragments, so clusters whose buckets hold the same dataset agree. If the number of rows differs, the secondary fails its copy of the job; other rows in the same number are not noticed. The ranges can reach a secondary before it has split the dataset. `UpdateImportAckCallback` then returns a retriable error until the split ends. Until then the message keeps its resource keys on that cluster. They hold back an abort of the job, later DDL on the collection, also dropping it, and its flush, and operations that need its database or the whole cluster for themselves, such as a flush of all collections, a switchover or a forced promotion. Once such an operation waits, later DDL of every collection waits behind it.

### Reading the pinned version

`lance.NewReader`, on DataNode, reads the range of one import file:

1. Checks the collection again.
2. Finds its rows in the explore manifest (`packed.ReadLanceFragments`): the fragments that hold them, and which rows of each. It checks that every fragment carries the requested version, and leaves out fragments without live rows.
3. Checks an external source again, as the split does, because it may have stopped answering since. Milvus's own storage has just answered with the manifest.
4. Asks one fragment which of the collection's columns the dataset has (`packed.FindFragmentColumns`) and picks the fields to read. milvus-storage refuses to open a fragment for a column it lacks, and explore does not check the columns, so optional columns have to be left out first. Core answers through the reader's own schema (`FormatReader::get_schema`), without reading data; Lance gives every fragment of a version the version's schema, including columns added after the fragment was written, so one fragment answers for the dataset.
5. Opens `NewFFIPackedReaderWithFragments` over those rows and columns. The Lance fragment reader opens the version stored on each fragment and maps logical rows to physical rows, so deleted rows are skipped.
6. Checks the columns and their types with the code of the Parquet import (`parquet.ValidateSchema`). Preimport opens only a few fragments, so a dataset that does not fit fails there.

Lance has no row groups, so milvus-storage reads a fragment in chunks of a fixed number of rows, and never less than one chunk at a time. Its default of 8192 rows is 128 MiB for a 4096-dim vector, whatever the buffer size. For Lance fragments that a caller lists itself, as only the import does, `NewPackedFFIReaderWithColumnGroups` therefore sets `reader.logical_chunk_rows` to 1024, about the most a Parquet import reads at a time. Chunks that fit into the buffer together are still read together, not one by one, which would make a read ten times slower at 30 ms per request. milvus-storage judges what fits from the metadata of the file: exactly for a column of a fixed width, by 8 MiB a page for any other, and by the encoded size when that column has only one page. The last is far too low for long text that repeats, and a column that a fragment lacks counts as nothing but is read as nulls. Such a dataset can take as much memory as the decoded rows of an import file, until milvus-storage estimates it better. The estimate also counts the columns that are not read, so the chunks of a dataset with a wide column that the collection lacks, such as images, are read one by one. Rows that were deleted between the live rows of a chunk are read and decoded with it, so a long run of deleted rows takes the memory of the whole run. Compacting the dataset with `materialize_deletions_threshold=0` and importing the new version avoids that.

At the end of the stream the reader compares the rows it returned with those of its range, and fails the import when some are missing, as they are when the dataset was replaced meanwhile by one with fewer rows. One with as many rows or more is not noticed. A version of a dataset never changes by itself; only deleting the directory and writing it again does this.

Import V3 decides by the class of an error whether to run the task again (`IsTerminalImportV3Err`), and repeats a task without a limit when it does not know the cause of a native error. So the reader decides for a dataset that milvus-storage cannot open or read:

- When the dataset cannot be opened, the job fails with the reason, unless milvus-storage counts the error as transient, as it does for throttling. It does not for a failed connection or an HTTP 500, so an outage that begins just then fails the job after milvus-storage's own retries, which last less than a minute.
- When the storage fails in the middle of a stream, the task runs again. The error loses its class at the Arrow C interface, which passes on only an errno and the text, so the reader looks in the text for the names milvus-storage gives such errors: `StorageTransient...`, and `AwsErrorNonRetryable` for a failed connection or an HTTP 500. When the outage lasts, the next run meets it before it opens the dataset: the DataNode checks Milvus's own bucket when it accepts a task, and step 3 checks an external source. A file that is gone or no longer readable, and data that Lance cannot decode, fail the job.
- The check of step 3 decides as the one before the split, but without the limit of a minute, as for the other formats: a timeout, a refused connection, throttling and a 5xx answer are retried until the source is back, while a connection closed without an answer or a host name that does not resolve fails the job.

Import V2 fails the job on any error of a task, as for the other formats.

Some damaged files make Lance's Rust code panic. milvus-storage returns a panic as an error that nothing retries (milvus-storage#916), so the job fails with the reason. Before that version a panic aborted the process: every DataNode the task was sent to, one after another, or DataCoord while it split the dataset, again after each restart, because the job was still Pending. A damaged length can still make Lance allocate memory until the process is killed.

The reader passes no Arrow schema, so milvus-storage returns Lance's native column types. `GetLoonReader` and `openFFIPackedReader` now accept a null schema; milvus-storage's `Reader` already supports one and derives the types from the source format. Asking for Milvus's internal types instead would be unsafe: the Lance bridge projects columns by name only and labels the stream with the requested types.

### Converting batches

`Read` takes record batches until the insert data reaches the buffer size, counting the function outputs Milvus generates after the read, such as embeddings, as the other readers do (`common.ReadBatchFull`). `Read` returns `io.EOF` when the dataset is exhausted, as every import reader does.

A batch is converted a column at a time by the code of the Parquet import: `parquet.AppendArrowColumn` runs a `FieldReader` over a column in memory instead of one in a file. So a Lance column and a Parquet column with the same values give the same rows and the same errors. Every value is copied, because a batch lives in C memory that is released on the next read.

That code expects a column as the Parquet reader returns it, and a Lance column is different. `plainData` bridges the differences without copying values:

- A batch is a slice of up to 1024 rows of a longer one, so its arrays have an offset, and its lists share the values of all rows. The result starts at its own first row and holds the values of its own rows.
- Strings, binaries and lists can have 64-bit offsets. They become 32-bit offsets, for which the 1024 rows must have less than 2 GB of values.
- Lance does not check the offsets it decodes, so those of a damaged file can point anywhere. Offsets that decrease or leave the values fail the import; slicing by them would end the process. One case remains: Arrow's C interface does not pass on how long the values of a string or binary column are, and Arrow takes the length from the column's last offset. When that offset is the damaged one, the import reads memory beyond the values, which can end the process.

float16 vectors become the bytes a Parquet file has for them, after a check for NaN and infinity.

### Storage and credentials

- The dataset is read with the import `StorageConfig`, the same storage and credentials the chunk manager uses for import files. Paths keep the chunk manager's convention: bucket-root keys on remote storage and full paths on local storage.
- Explore writes a small manifest that lists the fragments. It is written under `__explore_temp__/import_<jobID>/<uuid>` in the cluster's storage root. The clusters of a CDC topology import under the same job ID, so with a directory at the bucket root, where external collection refresh keeps its manifests, two clusters that share a bucket would remove each other's. The job's tasks read the manifest, so DataCoord removes the job's directory when it removes the job itself, after its retention; a failed or interrupted attempt to split wrote below the same directory and goes with it.
- The reader writes no row data. The import stages rows on the DataNode's local disk as for every format: V3 always, V2 when the write buffer of a segment would be too small.
- Explore records each fragment as an absolute URI, `scheme://address/bucket/key`, and milvus-storage resolves an absolute URI only through `extfs.<alias>.*` properties. Without them every read fails with "No matching external filesystem config". When a reader has no external source, `NewPackedFFIReaderWithColumnGroups` therefore registers the internal filesystem a second time as `extfs.milvus_internal.*` (`MirrorInternalFsAsExtfs`), with the same values and credentials. That entry matches only URIs with the internal address and bucket, so it grants no access the internal filesystem lacks, and relative paths keep resolving through `fs.*`. The URIs hold `minio.address` as it was during the split, so an import that is still running when this setting changes fails and has to be submitted again.

### External bucket

The Lance reader runs in milvus-storage, so the external bucket's credentials have to reach it as properties, not through the Go source ChunkManager that the other formats use. The reader describes the dataset the way an external collection describes its source, with a `packed.ExternalSpecContext`:

- Source: `minio://endpoint/bucket/key` for plain HTTP, `s3://endpoint/bucket/key` for HTTPS.
- Spec: `{"format":"lance-table","snapshot_id":<version>,"extfs":{...}}` with the access keys, `use_ssl`, `use_virtual_host`, `region`, and `cloud_provider` set to `minio`, which keeps the endpoint as given (no AWS endpoint derivation). `region` is `us-east-1` when `storage.region` is absent, because milvus-storage would otherwise sign for the region of the machine it runs on.

`ExploreLanceDataset` injects these `extfs.*` properties and explores the source URI, and the fragment reader receives the same context, so both read the external bucket with its own credentials. Explore still writes its manifest to Milvus's storage, where DataNode reads it. The spec passes the same validation as an external collection's (`specutil.NormalizeExternalSpec`). DataCoord must be able to reach the source too, because it splits the dataset. The credentials are not written to the explore manifest and never logged; [20261110-external-import-storage.md](20261110-external-import-storage.md) describes how the job and the WAL hold them.

### Size and row count

The files under the dataset directory cannot size one version: Lance keeps the files of every version there, so a dataset that is overwritten or compacted regularly can be far larger than its pinned version.

- The row count of a range is known from the split, which counts the live rows in the explore manifest.
- `Size` is that row count times the average row size of the first batch. `Size` reads the batch ahead and the next `Read` returns it, so no row is read twice.
- Import V3 preimport only needs the row count and the size. `lance.NumRowsAndBytes` returns both without scanning the dataset, as the Parquet footer and the npy header do for those formats. It throws the sampled rows away, so it samples about 1 MiB, or one chunk of 1024 rows when that is larger, and not a whole read buffer. It opens only the first fragments, up to 1024 rows, because milvus-storage opens every fragment of a reader before the first row, one after another. The import itself does that for the whole range, so many small fragments make it slow to start; compacting the dataset helps. The open is one native call, so a task that is cancelled meanwhile ends only after it.

`maxImportFileSizeInGB` applies to the `Size` of each import file. For the other formats that is the size of the file on storage, for Lance the estimated size of the decoded rows, which is larger when the columns are compressed. A dataset can be larger than the limit, and so can a fragment.

## Replication

A Lance import is replicated like any other import. The Import message carries `lance_version`, so every cluster of a CDC topology imports the same version, each from its own bucket. The dataset must therefore exist, unchanged, under the same key in every cluster's bucket until all of them have imported it. A cluster where it is missing, or where a file has another number of rows, fails its copy of the job; other rows in the same number are not noticed, as for the other formats. An external bucket (`storage.*` options) is refused on a replicating cluster, as for the other formats.

## Compatibility

The change is additive. The null-schema path in `GetLoonReader` and `openFFIPackedReader` is only taken when the caller passes no schema, which existing callers never do. Two shared rules change for the other formats. Import V3 retries a transient native error, such as throttling, also when a storage error wraps it. And an import can no longer read files below `<root>/__explore_temp__/` on remote storage, where Lance imports keep their manifests; on local storage it never could.

Use Lance import only after every Proxy, coordinator and DataNode is upgraded, in every cluster of a CDC topology. Until then a request can fail, but within one cluster it imports nothing: an older Proxy refuses the path, and an older DataNode finds no file that it can read and fails the task. An older secondary fails its copy of the job, and a commit then imports the rows on the primary only.

Every release must split a dataset by the same rule. The clusters of a CDC topology split it independently, so if a later release changed the rule, clusters on different releases would disagree on the files, and the secondary would fail the job.

## Testing

- Unit: `lance_version` parsing, `GetFileType` for Lance paths, `FileTypeLance.String()`, `NewReader` dispatch and option validation, field selection against the columns a dataset has, dataset paths a URL would change, type conversion (every field type from every Lance type that fits it, whole columns and slices, with and without nulls; default values, columns of the type null, wrong types, vector dim, VarChar length, array capacity), damaged offsets, that values are copied out of Arrow memory, batch sizing with generated function outputs, `Size` sampling, one Lance dataset per job (Proxy), the V3 preimport metadata path, a range that returns another number of rows, an external source that stops answering after the split, and which errors V3 retries.
- Unit, splitting: the import files read every row of every fragment once, small fragments share a file, a large one is cut and there are never more than 1024 files; finding a range of rows in the manifest; the Pending state on V2 and V3 (success, an outage of Milvus's storage and of an external source, an unreachable source, a missing version, a job aborted during the split, stopping while the source does not answer), and on V3 a split whose import files get no IDs; manifests kept until the job is removed, and removed without an error on object storage; and ID ranges that arrive before the split.
- End to end (`tests/go_client/testcases/import_lance_test.go`): pylance writes a dataset with three versions (write, append, delete) to MinIO. Importing version 1 must return only its rows, and importing version 3 must skip the deleted rows. A third case writes the dataset to another bucket and imports it with `storage.*` options, and a fourth imports one in the old file format. The test also checks that every row is stored exactly once, default-value filling, nulls kept in a nullable field, fields without a column, `$meta`, and the values of JSON, array, sparse and dense vector fields. Each fragment of the first three cases is read in over a hundred chunks, and version 3 is two import files whose border is inside a fragment. CI runs these cases on import V2, which is what a build of master uses; on import V3 they were run by hand.

## Alternatives Considered

- **One import file for the whole dataset.** One task would read all of it on one DataNode, however large. Rejected.
- **Split between fragments only,** as external collection refresh splits its files into tasks. By their number, a dataset of 1500 four-row fragments became 750 import files, two fragments each, and took V2 minutes instead of seconds. By their rows, small fragments can share a file, but one task still reads all of a large fragment, and `maxImportFileSizeInGB` applies to all of it. Neither matters for a refresh task that reads hardly any data; when the collection has functions, it does read their input columns from every row. Rejected.
- **Let each task explore the dataset and pick its share.** Every task would list the dataset again, and DataCoord would still need the number of rows to plan. Rejected.
- **Convert to a temporary Parquet file and reuse the Parquet reader.** This was the first version of this design. The Parquet reader reads through the chunk manager, so a local temp file is not readable on remote storage; a full copy also risks disk exhaustion and leaves plaintext outside managed storage. Rejected.
- **A Go Lance client.** No Go module exists, and milvus-storage already ships a Lance reader. Rejected.
- **Resolve the latest version implicitly.** Breaks deterministic imports. Rejected.
