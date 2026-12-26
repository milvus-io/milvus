# Design: Import SparseFloatVector Elements in ArrayOfVector Fields

## Summary

This design adds `SparseFloatVector` as a supported element type for
`ArrayOfVector` fields in the bulk import readers (Parquet, JSON and CSV). Each
sparse vector in the array uses an input format that a `SparseFloatVector` field
already accepts, and the readers reuse the existing sparse parsing code.

This is the import-reader part of sparse vector array support. Other layers
(collection creation, storage, binlog serialization and segcore) still reject
this element type. They are listed under Follow-ups.

Issue: #55144

## Motivation

`ArrayOfVector` fields (sub-fields of a struct array field) support the dense
element types `FloatVector`, `BinaryVector`, `Float16Vector`, `BFloat16Vector`
and `Int8Vector`. The import readers reject `SparseFloatVector` elements with
"ArrayOfVector with SparseFloatVector element type is not implemented yet".

Sparse vectors are a first-class Milvus data type, and users want to store a list
of sparse vectors per entity in the same way they store a list of dense vectors.
Import is one of the layers that must accept this data.

## Goals

- Parse sparse vectors inside `ArrayOfVector` fields in the Parquet, JSON and
  CSV import readers
- Accept only input formats that a `SparseFloatVector` field already accepts
- Reuse the existing sparse parsing and validation code
- Keep the behavior of dense `ArrayOfVector` element types unchanged

## Non-Goals

- Allowing sparse `ArrayOfVector` fields at collection creation
- Storage, binlog serialization, segcore and index support for sparse
  `ArrayOfVector` (see Follow-ups)
- Insert/upsert support through the proxy
- New sparse vector input formats

## Background

Dense vector array import is built on a fixed width per vector: a vector's
position in the data is `i * bytesPerVector`, where the width comes from the
field's `dim` param. Helpers such as `vectorArrayBytesPerVector` and the
`GetDim` calls in the reader constructors depend on that width.

A sparse vector has no fixed width. It is a variable-length list of
`(uint32 index, float32 value)` pairs, encoded per vector as sorted 8-byte
pairs (`typeutil.CreateSparseFloatRow`). A sparse field has no `dim` param;
its dimension is the largest index plus one. So sparse elements cannot reuse
the fixed-width paths and need their own per-vector parsing.

## Design

### Input formats

Each element of the array is one sparse vector, in a format already accepted
for a `SparseFloatVector` field:

| Import format | Per-vector format |
|---|---|
| Parquet | JSON-format string, or a struct with `indices` (list of int32/uint32/int64/uint64) and `values` (list of float32/float64) |
| JSON | JSON object: `{"indices": [...], "values": [...]}` or `{"<index>": <value>, ...}` |
| CSV | Same JSON object formats as JSON import |

Example JSON row for a struct array field `items` with a sparse sub-field
`emb`:

```json
{"items": [{"emb": {"indices": [2, 7], "values": [0.25, 0.5]}},
           {"emb": {"10": 1.5}}]}
```

### Output representation

Each row becomes a `schemapb.VectorField` whose data is a
`SparseFloatArray`. `Contents` has one encoded sparse vector per element, and
both `VectorField.Dim` and `SparseFloatArray.Dim` are the largest dimension
among the row's sparse vectors. This matches how a `SparseFloatVector` field
reports its dimension. A null row becomes an empty `SparseFloatArray`
placeholder, the same as for the dense element types.

### Reader changes

- `common/vector_array.go`: `ArrayOfVectorToFieldData` gets a
  `SparseFloatVector` case. Each element must be a JSON object and is parsed
  with `typeutil.CreateSparseFloatRowFromMap`, which sorts the indices and
  validates the row. Errors are wrapped with the field name and element
  position.
- `parquet/field_reader.go`: a new `buildSparseVectorArrayField` reads the
  vectors in `[start, end)` from either an arrow `String` array
  (`parseSparseFloatRowVector`) or an arrow `Struct` array
  (`parseSparseFloatVectorStructRow`). Both the plain field reader and the
  struct field reader call it for sparse fields.
  `buildVectorArrayPayloadFromList` sends its sparse case to the same parser,
  which reports a type error because a list of primitives is not a sparse
  layout. `vectorArrayBytesPerVector` still rejects sparse, now with a message
  saying sparse vectors have no fixed byte size.
- `parquet/util.go`: the expected arrow type for a sparse sub-field is
  `string`, as for a top-level `SparseFloatVector` field, and
  `isArrowDataTypeConvertible` also accepts a valid `indices`/`values` struct.
- `GetDim` is skipped for a sparse element type in the Parquet field and
  struct readers, in `common/struct_array.go`, and in the JSON and CSV row
  parsers, because a sparse field has no `dim` param.

### Null elements

Null elements follow the same rules as for the dense element types. A field
that is not element-nullable rejects a null sparse vector. For an
element-nullable field, the payload holds only the non-null sparse vectors and
the row carries element `valid_data` covering every element.

## Compatibility

- Dense `ArrayOfVector` element types follow the same code paths as before.
  The sparse branches are taken only when the element type is
  `SparseFloatVector`.
- No proto, storage format or API change.
- No CDC/replication impact: import readers only parse files into insert data.

## Test Plan

- `common/vector_array_test.go`: both JSON object formats, unsorted indices,
  empty sparse vectors, empty arrays, element-nullable fields, and invalid
  input (non-object element, indices/values length mismatch, duplicate index,
  invalid index key).
- `parquet/sparse_vector_array_test.go`: a round trip through real Parquet
  files in both the JSON-string and `indices`/`values` struct layouts via
  `NewStructFieldReader`, covering null rows, empty sparse vectors and empty
  arrays. Also null elements with and without element nullability, the error
  cases (invalid JSON, length mismatch, list layout), the arrow schema check,
  and the null-row placeholder.

## Limitations and Follow-ups

These layers still reject sparse `ArrayOfVector` elements, so an import does
not succeed end to end yet:

1. Collection creation: `validateArrayOfVectorFieldSchema` in
   `internal/proxy/ddl/util_ddl.go` allows only fixed-dimension element types.
2. Insert data: `storage.NewFieldData` requires a `dim` param for
   `ArrayOfVector`, and `storage.GetVectorSize` panics for sparse. This must be
   fixed before collection creation allows the type.
3. Binlog serialization: `internal/storage/serde.go` rejects sparse vector
   arrays.
4. Segcore: `VectorArray` and `VectorArrayView` in
   `internal/core/src/common/VectorArray.h` use a fixed-width layout and throw
   `NotImplemented` for sparse. They need a variable-length layout with
   per-vector offsets.
5. Proxy insert/upsert: `vectorArrayElementWidth` and
   `typeutil.NewEmptyArrayOfVectorRow` reject sparse.
6. Index and search: the sparse index types and EmbList metrics that apply to
   sparse `ArrayOfVector` fields need to be confirmed.

Each follow-up can reuse the per-row `SparseFloatArray` representation
defined here.
