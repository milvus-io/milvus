# Design: Bulk Import a Fixed Lance Snapshot

## Summary

Bulk import can read one fixed version of a Lance dataset. The Lance reader reuses milvus-storage's `lance-table` format, which Milvus already links for external collections: it opens the requested dataset version, skips deleted rows and streams Arrow record batches. The reader converts each batch to `storage.InsertData`, so the rest of the import pipeline is unchanged. No data is staged in a temporary file.

Issue: #53864

## Goals

- Import a Lance dataset at an explicit version; there is no implicit "latest".
- Skip rows deleted at that version.
- Map scalar fields and FP32 vectors, reading in bounded batches.
- Read remote datasets with the credentials of the import storage.

## Non-Goals

- Lance datasets outside the import storage (another bucket or provider). A Lance request with `storage.*` source options is rejected in Proxy, because the reader reads through the cluster storage config rather than the task's source ChunkManager.
- Field types other than scalars and FP32 vectors (JSON, arrays, other vector types, struct arrays).
- Writing Lance data.

## Request Contract

- **Path:** the path is the dataset directory and must end with `.lance`. A trailing `/` is allowed, for example `data/movies.lance/`. One import file holds exactly one dataset directory.
- **Version:** the option `lance_version` is required. It must be a positive integer (Lance versions are 1-based); `0`, a missing value or a non-integer is rejected.
- **Columns:** every field is read from the Lance column with the same name, except the auto-ID primary key, the dynamic field and function output fields, which Milvus produces. Each read field must exist as a column. Extra Lance columns are ignored.
- **Types:**

  | Milvus field | Lance (Arrow) column |
  |---|---|
  | Bool | bool |
  | Int8 / Int16 / Int32 / Int64 | int8 / int16 / int32 / int64 |
  | Float / Double | float32 / float64 |
  | VarChar / String | utf8 or large_utf8 |
  | FloatVector | fixed_size_list<float32, dim>, or list<float32> with dim values per row |

  A null value is accepted only for a nullable field. VarChar values are checked against `max_length` and must be valid UTF-8.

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

### Storage and credentials

- The dataset is read with the import `StorageConfig`, the same storage and credentials the chunk manager uses for import files. Paths keep the chunk manager's convention: bucket-root keys on remote storage and full paths on local storage.
- Explore writes a small manifest. It is written under `__explore_temp__/lance_import/<uuid>`, using the same layout DataCoord uses for external collection explore, and removed through the chunk manager as soon as explore returns, on success or failure.
- No row data is written anywhere, so there is no local disk use and no plaintext copy of the dataset.

### Size

`Size` sums the dataset's data files under `<dataset>/data/`. These include files of other versions, so the value can overestimate the pinned version; it is used only as an estimate.

## Compatibility

The change is additive. Existing formats are unchanged. The null-schema path in `GetLoonReader` and `openFFIPackedReader` is only taken when the caller passes no schema, which existing callers never do.

## Testing

- Unit: `lance_version` parsing, `GetFileType` for Lance paths, `FileTypeLance.String()`, `NewReader` dispatch and option validation, field selection, type conversion (nulls, wrong types, vector dim, VarChar length) and that values are copied out of Arrow memory.
- Follow-up: an end-to-end test against a real Lance dataset with several versions and deleted rows, which needs a Lance fixture writer in the test environment.

## Alternatives Considered

- **Convert to a temporary Parquet file and reuse the Parquet reader.** This was the first version of this design. The Parquet reader reads through the chunk manager, so a local temp file is not readable on remote storage; a full copy also risks disk exhaustion and leaves plaintext outside managed storage. Rejected.
- **A Go Lance client.** No Go module exists, and milvus-storage already ships a Lance reader. Rejected.
- **Resolve the latest version implicitly.** Breaks deterministic imports. Rejected.
