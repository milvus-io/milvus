# Design: Bulk Import a Fixed Lance Snapshot

## Summary

Bulk import can read one fixed version of a Lance dataset. The Lance reader reuses milvus-storage's `lance-table` format, which Milvus already links for external collections: it opens the requested dataset version, skips deleted rows and streams Arrow record batches. The reader converts each batch to `storage.InsertData`, so the rest of the import pipeline is unchanged. No data is staged in a temporary file.

Issue: #53864

## Goals

- Import a Lance dataset at an explicit version; there is no implicit "latest".
- Skip rows deleted at that version.
- Map scalar fields and FP32 vectors, reading in bounded batches.
- Read remote datasets with the credentials of the import storage, or from another S3-compatible bucket given by the import's `storage.*` options.

## Non-Goals

- Field types other than scalars and FP32 vectors (JSON, arrays, other vector types, struct arrays).
- Writing Lance data.
- External buckets reached with anything but static keys (IAM roles, GCP or Azure identities); the `storage.*` import options carry only static keys today.

## Request Contract

- **Path:** the path is the dataset directory and must end with `.lance`. A trailing `/` is allowed, for example `data/movies.lance/`. One import file holds exactly one dataset directory. With `storage.*` options the path is a key in that external bucket.
- **External bucket:** the import's existing `storage.endpoint`, `storage.bucket`, `storage.accessKeyID`, `storage.secretAccessKey`, `storage.useSSL`, `storage.region` and `storage.useVirtualHost` options select an S3-compatible bucket outside Milvus's storage, with static keys, as for the other formats.
- **Version:** the option `lance_version` is required. It must be a positive integer (Lance versions are 1-based); `0`, a missing value or a non-integer is rejected.
- **Columns:** every field is read from the Lance column with the same name, except the auto-ID primary key, the dynamic field and function output fields, which Milvus produces. Each read field must exist as a column, including nullable fields and fields with a default value; unlike Parquet, a missing column is not filled with nulls or the default, because the milvus-storage FFI does not expose the dataset schema before the read. Extra Lance columns are ignored.
- **Types:**

  | Milvus field | Lance (Arrow) column |
  |---|---|
  | Bool | bool |
  | Int8 / Int16 / Int32 / Int64 | int8 / int16 / int32 / int64 |
  | Float / Double | float32 / float64 |
  | VarChar / String | utf8 or large_utf8 |
  | FloatVector | fixed_size_list<float32, dim>, or list<float32> with dim values per row |

  A null value in a field with a default value is stored as that default, and the row is valid, as the insert path and the Parquet reader store it. Otherwise a null is accepted only for a nullable field. VarChar values are checked against `max_length` and must be valid UTF-8.

## Design

### Validation before a job is created

Proxy and DataCoord already call `GetFileType` for every import file. They now also call `ValidateFileTypeOptions`, which checks `lance_version` for a Lance file, so a request with a bad version fails synchronously instead of creating a job that only fails on DataNode.

### Reading the pinned version

`lance.NewReader`, on DataNode:

1. Picks the fields to read and checks their types against the table above. An unsupported field fails before storage is touched.
2. Calls `packed.ExploreLanceDataset`, which runs milvus-storage `loon_exttable_explore` with format `lance-table` and the property `reader.exttable.snapshot_id = <version>`. Lance opens exactly that version and lists its fragments. Each fragment records the opened version in its `dataset_version` property, and its row count excludes deleted rows. The reader checks that every fragment carries the requested version.
3. Opens `NewFFIPackedReaderWithFragments` over those fragments. The Lance fragment reader opens the version stored on each fragment and maps logical rows to physical rows, so deleted rows are skipped.

The reader passes no Arrow schema, so milvus-storage returns Lance's native column types. `GetLoonReader` and `openFFIPackedReader` now accept a null schema; milvus-storage's `Reader` already supports one and derives the types from the source format. Asking for Milvus's internal types instead would be unsafe: the Lance bridge projects columns by name only and labels the stream with the requested types.

### Converting batches

`Read` takes record batches until the insert data reaches the buffer size, and converts each column by its Milvus type. Every value is copied, because a batch lives in C memory that is released on the next read. `Read` returns `io.EOF` when the dataset is exhausted, as every import reader does.

A batch is converted a column at a time, not a row at a time:

- Fixed-width scalars are appended with one `AppendRows` call per column. The null slots of a nullable column are set to the default value, or to zero, in a copy, because Arrow leaves their contents undefined.
- A string column is copied into one Go string, and each row is a substring of it: one allocation per column.
- An FP32 vector column without nulls is one contiguous range of values and is copied once. A nullable vector column keeps only its valid rows, as `FloatVectorFieldData` stores them.

Validation (nulls, NaN and infinity, UTF-8, `max_length`, offsets and dim) runs before anything is appended.

### Storage and credentials

- The dataset is read with the import `StorageConfig`, the same storage and credentials the chunk manager uses for import files. Paths keep the chunk manager's convention: bucket-root keys on remote storage and full paths on local storage.
- Explore writes a small manifest. It is written under `__explore_temp__/lance_import/<uuid>`, using the same layout DataCoord uses for external collection explore, and removed through the chunk manager as soon as explore returns, on success or failure.
- No row data is written anywhere, so there is no local disk use and no plaintext copy of the dataset.
- Explore records each fragment as an absolute URI, `scheme://address/bucket/key`, and milvus-storage resolves an absolute URI only through `extfs.<alias>.*` properties. Without them every read fails with "No matching external filesystem config". When a reader has no external source, `NewPackedFFIReaderWithColumnGroups` therefore registers the internal filesystem a second time as `extfs.milvus_internal.*` (`MirrorInternalFsAsExtfs`), with the same values and credentials. That entry matches only URIs with the internal address and bucket, so it grants no access the internal filesystem lacks, and relative paths keep resolving through `fs.*`.

### External bucket

The Lance reader runs in milvus-storage, so the external bucket's credentials have to reach it as properties, not through the Go source ChunkManager that the other formats use. The reader describes the dataset the way an external collection describes its source, with a `packed.ExternalSpecContext`:

- Source: `minio://endpoint/bucket/key` for plain HTTP, `s3://endpoint/bucket/key` for HTTPS.
- Spec: `{"format":"lance-table","snapshot_id":<version>,"extfs":{...}}` with the access keys, `use_ssl`, `use_virtual_host`, `region`, and `cloud_provider` set to `minio`, which keeps the endpoint as given (no AWS endpoint derivation).

`ExploreLanceDataset` injects these `extfs.*` properties and explores the source URI, and the fragment reader receives the same context, so both read the external bucket with its own credentials. Explore still writes its manifest to Milvus's storage, and the reader removes it through Milvus's ChunkManager, not the external one. The spec passes the same validation as an external collection's (`specutil.NormalizeExternalSpec`). Credentials stay in process memory and are never logged.

### Size and row count

The files under the dataset directory cannot size one version: Lance keeps the files of every version there, so a dataset that is overwritten or compacted regularly can be far larger than its pinned version. Preimport compares `Size` against `dataNode.import.maxImportFileSizeInGB`, so summing those files would reject valid imports.

- The live row count of the pinned version comes from explore, which reads it from the Lance manifest.
- `Size` is that row count times the average row size of the first batch. `Size` reads the batch ahead and the next `Read` returns it, so no row is read twice.
- Import V3 preimport only needs the row count and the size. `lance.NumRowsAndBytes` returns both without scanning the dataset, as the Parquet footer and the npy header do for those formats.

## Compatibility

The change is additive. Existing formats are unchanged. The null-schema path in `GetLoonReader` and `openFFIPackedReader` is only taken when the caller passes no schema, which existing callers never do.

## Testing

- Unit: `lance_version` parsing, `GetFileType` for Lance paths, `FileTypeLance.String()`, `NewReader` dispatch and option validation, field selection, type conversion (nulls, default values, wrong types, vector dim, VarChar length, sliced Arrow arrays, nullable vectors), that values are copied out of Arrow memory, `Size` sampling, and the V3 preimport metadata path.
- End to end (`tests/go_client/testcases/import_lance_test.go`): pylance writes a dataset with three versions (write, append, delete) to MinIO. Importing version 1 must return only its rows, and importing version 3 must skip the deleted rows. A third case writes the dataset to another bucket and imports it with `storage.*` options. The test also checks default-value filling, nulls kept in a nullable field, and vector values. Each fragment spans many Lance pages.

## Alternatives Considered

- **Convert to a temporary Parquet file and reuse the Parquet reader.** This was the first version of this design. The Parquet reader reads through the chunk manager, so a local temp file is not readable on remote storage; a full copy also risks disk exhaustion and leaves plaintext outside managed storage. Rejected.
- **A Go Lance client.** No Go module exists, and milvus-storage already ships a Lance reader. Rejected.
- **Resolve the latest version implicitly.** Breaks deterministic imports. Rejected.
