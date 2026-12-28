# MEP: Integrate the bit-sliced index with signed integer scalar indexing

- **Created:** 2026-12-05
- **Author(s):** @aldeberts
- **Status:** Under Review
- **Component:** Index (segcore, `internal/core/src/index/scalar/bsi/`)
- **Related Issues:** #53833 (this stage); #53831 (the kernel) and #53832 (serialization), the previous stages; #56737 (Go/DDL exposure and rolling-upgrade handling, the follow-up)
- **Released:** N/A

## Summary

Integrate the bit-sliced index (BSI) with scalar indexing on signed integer
fields inside segcore (C++). The Int32 kernel from #53831 and its packed V3
artifact from #53832 are extended to `int8_t`, `int16_t`, `int32_t` and
`int64_t` through the shared, width-parameterized implementation. A `bsi`
index family (builder, loader, reader) is registered in the existing
registries, and segcore routes the scalar index type `BSI` to it along the
lifecycle every other scalar index follows there: index type adapter, build
session, packed V3 file, sealed-segment loader, cache slot, and the scalar
predicate reader that expressions already use for equality, membership and
range filters.

The index type is not exposed to users by this change. The Go side does not
register it, so Proxy and DataCoord keep rejecting a `CreateIndex` request
that names `BSI` with `ParameterInvalid`. Exposing it through Go/DDL, and
the rolling-upgrade handling that needs, are tracked in #56737. No default
changes.

## Scope

In scope:

- The kernel, its artifact and its load function for all four signed widths.
- `BitSlicedIndexBuilder<T>`, `BitSlicedIndexLoader` and the reader behind
  `CreateBitSlicedIndex<T>`, registered under the family `bsi`.
- The index type `BSI` inside segcore: mapped to the family by
  `AdaptIndexType` on INT8, INT16, INT32 and INT64 fields, built as a packed
  V3 file, loaded by the sealed-segment loader, and priced by the load
  resource estimate.
- Tests that compare the index with a scan for all four widths, including the
  extrema of each type and NULL rows, after a reload.

Out of scope:

- Exposing `BSI` to users. That means registering the index type on the Go
  side (`internal/util/indexparamcheck/`) so that Proxy and DataCoord accept
  it in `CreateIndex` and in snapshot restore, the handling a partly upgraded
  cluster needs before that is safe, and a run against a live cluster. All
  of it is tracked in #56737; see
  [Compatibility](#compatibility-deprecation-and-migration-plan).
- Unsigned integers, and any other value type: BOOL, floating point,
  strings, TIMESTAMPTZ, JSON fields and ARRAY elements are rejected.
- Selecting the index automatically. AUTOINDEX and HYBRID do not choose it
  and there is no cost model that prefers it to another index; this is not a
  new optimizer.
- Growing segments, mmap-backed loading, and a V1/V2 representation.
- A feature-usage counter, a build resource model of its own, and SDK helper
  types. See [Future Work](#future-work).

## Motivation

Issue #53833 asks for the shared bit-width implementation to cover INT8,
INT16, INT32 and INT64 and for build, save, load and equality/range routing
to be connected in one lifecycle path, with results that match scanning.
After #53831 and #53832 the index could be built, written and read back, but
only for `int32_t` and only by code that called the kernel directly: there
was no builder or loader in the registries and no index type, so neither a
build session nor a sealed segment nor an expression could reach it.

This change connects that path inside segcore. Review of the change moved
the user-facing half, the Go/DDL exposure, to #56737, because exposing the
index type is not safe on a partly upgraded cluster yet (see
[Compatibility](#compatibility-deprecation-and-migration-plan)).

## Public Interfaces

### User-visible

None. For reference:

- `CreateIndex` with `index_type = "BSI"` is rejected, as before this
  change. Proxy (`parseIndexParams` in `internal/proxy/ddl/task_index.go`)
  and DataCoord (`CreateIndex` in `internal/datacoord/index_service.go`) look
  the index type up in the checker registry of `indexparamcheck`, which has
  no entry for it, and return `ParameterInvalid`. Snapshot restore
  (`internal/datacoord/snapshot/manager.go`) and adding a field with an
  index (`internal/rootcoord/ddl_callbacks_alter_collection_schema.go`)
  consult the same registry. This is read from the code; the change adds no
  test for it.
- What segcore provides for the day the type is exposed (#56737): on a sealed
  segment whose index is loaded, `==`, `!=`, `<`, `<=`, `>`, `>=`, two-sided
  ranges, `in`, `not in`, `is null` and `is not null` on the field are
  evaluated by the index. The result is the one a scan returns.

No configuration, proto, RPC or metric changes. No existing index type,
default or AUTOINDEX resolution changes.

### Internal, C++

In `internal/core/src/index/scalar/bsi/`:

- **`BitSlicedIndex<T>`** is instantiated for `int8_t`, `int16_t`, `int32_t`
  and `int64_t`; the concept `BitSlicedIndexValue` admits signed integers of
  at most 64 bits. `BitSlicedIndex<T>::Offset` is the unsigned type of a
  row's offset from the minimum. `CellByteSize()` lets the kernel be the cell
  of a `cachinglayer::CacheSlot`.
- **`BitSlicedIndexArtifact<T>`** and **`LoadBitSlicedIndex<T>`** are
  instantiated for the same four types.
  **`ValidateBitSlicedIndexSource<T>(const PackedIndexSource&)`** runs the
  metadata and directory checks of the load plan without allocating bitmaps
  and returns the declared row count.
- **`BitSlicedIndexBuilder<T>`** (`BitSlicedIndexBuilder.h`), an
  `IArtifactBuilder<ScalarBuildInput<T>>`.
- **`ReadBitSlicedIndexValueType(const Config&)`** (`BitSlicedIndexParams.h`),
  which reads and checks the type parameters shared by the builder and the
  loader.
- **`BitSlicedIndexLoader`** (`BitSlicedIndexLoader.h`), an `IndexLoader`
  with `kFamily = families::kBsi`.
- **`CreateBitSlicedIndex<T>(slot, count)`** (`BitSlicedIndexReader.h`),
  which returns the `IIndex` of one loaded index, and
  **`kBitSlicedIndexCaps`**, its capabilities.

Elsewhere in `internal/core/src`:

- `index/Families.h`: `families::kBsi = "bsi"` and `ScalarIndexType::BSI`.
- `index/Meta.h`: `BSI_INDEX_TYPE = "BSI"`.

### Internal, Go

None. `internal/util/indexparamcheck/` is unchanged. The index type
constant and its checker come with the exposure in #56737.

## Design Details

### The kernel for four widths

The encoding is the one of #53831: for every valid row the kernel stores
`u = v - min` as `bit_width(max - min)` bit slices, plus an existence bitmap.
Three places depended on the width.

- **Offsets.** `v - min` is computed by sign-extending both operands to 64
  bits and subtracting modulo 2^64. That is the exact difference for every
  `v >= min`, including an INT64 column that holds both `INT64_MIN` and
  `INT64_MAX`, whose span does not fit `int64_t`. `Offset` is `uint32_t` for
  the types up to `int32_t` and `uint64_t` for `int64_t`; an INT64 column can
  therefore need up to 64 slices.
- **Bounds.** `Range` keeps its bounds in `T`. An exclusive upper bound at
  the type's minimum (`x < min`) and an exclusive lower bound at its maximum
  (`x > max`) are empty ranges and return early; every other exclusive bound
  becomes the inclusive bound `value - 1` or `value + 1`, which cannot
  overflow after that check.
- **`In` by decoding.** The word count of the dense key bitmap is computed
  from `max - min` rather than from the bit count `max - min + 1`, which does
  not fit 64 bits for a column that spans all of `int64_t`. Columns wider than
  `kMaxDenseKeySpan` probe a hash set of the keys, as before.

The slice walks, the validation in `FromState` and the `In` strategy switch
are unchanged and shared by the four instantiations.

### The artifact for four widths

The layout stays version 1. It already recorded the value kind and width
(`bsi_value_kind`, `bsi_value_bits`) and stored the bounds as JSON integers,
so the only change is that `bsi_value_bits` may be 8, 16, 32 or 64. A reader
instantiated for `T` requires `bsi_value_bits == sizeof(T) * 8` and bounds
that fit `T`. A file of one of the other three widths was built for a field
of another type and raises `DataFormatBroken`, as the sort, bitmap and
inverted loaders do when a persisted index disagrees with the schema; a width
that no bit-sliced index has raises `Unsupported`. An existing INT32 artifact
is read as before. An INT64 index has up to 64 slices, so a file holds up to
65 entries.

### What this amends in the earlier stages

The design docs of #53831 and #53832 record those stages and are not
rewritten. These statements in them no longer hold:

- Kernel doc: offsets are kept in `uint32_t` and bounds are computed in
  `int64_t`; the concept rejects `int64_t`; only `int32_t` is instantiated;
  the index is not registered as an index type. See
  [The kernel for four widths](#the-kernel-for-four-widths) and
  [The `bsi` family](#the-bsi-family).
- Serialization doc: `bsi_value_bits` is 8, 16 or 32; a file has up to 33
  entries; format version 1 is for `int32_t` only; the remaining widths only
  need instantiation and tests; a file of another width raises `Unsupported`.
  INT64 also needed the `Offset` type, bounds kept in `T`, and the unsigned
  span in the metadata check.

### The `bsi` family

**Builder.** `BitSlicedIndexBuilder<T>::Build` constructs the kernel from the
`ScalarBuildInput<T>` and wraps it in a `BitSlicedIndexArtifact<T>`. The
registry chooses `T` from the input type; when the parameters name a type
(`value_type`, otherwise `field_type`) it must be the same one, and the two
parameters must agree when both are present. Input without rows raises
`DataIsEmpty`, as the sort and bitmap builders do. A column whose rows are
all NULL is valid input.

**Loader.** `BitSlicedIndexLoader::Create` requires a packed source and a
type in the load parameters, and runs `ValidateBitSlicedIndexSource<T>`: the
version, kind, width, bounds, row and slice counts, and the presence and
exact size of every entry are checked from the metadata and the directory,
before any payload is read. A file whose metadata or directory is
inconsistent therefore fails when the loader is created. Payload defects (a
short stream, a checksum mismatch, slices that break the encoding) surface
when the cell is first loaded, at warmup or on the first query. `Load` moves
the source into a `SingleCellIndexStorageTranslator<BitSlicedIndex<T>>` whose
load function is `LoadBitSlicedIndex<T>`, and creates a cache slot from it.
The kernel itself is the cell, so there is no wrapper type between the cache
and the queries.

**Index and reader.** The object returned by `CreateBitSlicedIndex<T>` owns
the slot and the row count from the metadata, so `Metadata()` and a reader's
`Count()` do not load the kernel. A reader pins the kernel on its first query
or in `Prefetch()`, at most once (`std::call_once`), and keeps the pin until
it is destroyed. It implements `IScalarPredicateReader<T>` and `INullReader`
by forwarding to the kernel.

**Capabilities.** `kBitSlicedIndexCaps` sets `predicate` only. The index is
exact, so no refinement against the raw column is needed. It cannot return a
row's value, so `value_lookup` stays false and the raw column stays loaded
for output fields and value lookups (`has_raw_data = false` in the load
estimate).

### Routing the `BSI` index type

These are the steps inside segcore. The request-level parameter check in
Go is not part of this change (#56737), so today only tests enter this path.

| Step | Where | What it does for `BSI` |
|------|-------|------------------------|
| Index type to family | `AdaptIndexType` (`index/IndexTypeAdapter.cpp`) | Checks the field type, returns the family `bsi` and the artifact type `ScalarIndexType::BSI` |
| Build | `AdaptBuildIndexInfo` (`indexbuilder/IndexBuildCapiAdapter.cpp`), build session | Forces the V3 generation; the registry creates `BitSlicedIndexBuilder<T>` |
| Save | `BitSlicedIndexArtifact<T>::Serialize(IndexEntryWriter&)` | Writes the entries of the file that `PackedScalarIndexFileName(ScalarIndexType::BSI)` names `milvus_packed_bsi_index.v3` |
| Load estimate | `ScalarIndexFileLoadResource` (`index/LoadResource.cpp`) | Inspects the packed file for every engine version; reserves heap only |
| Load | `SealedIndexLoader` (`segcore/indexing/SealedIndexLoader.cpp`) | Opens the file as packed V3 for every engine version; `LoaderRegistry` creates `BitSlicedIndexLoader` |
| Query | Expressions (`exec/expression/`) | Select the index by `caps.predicate` and cast the reader to `IScalarPredicateReader<T>` |

Three points are specific to this index type.

*The field type is checked before the family is chosen.* `AdaptIndexType`
derives a value type and then a family from it. Two of its rules would route
`BSI` wrongly: a TIMESTAMPTZ field has the value type INT64, and a nested
ARRAY falls back to the sort family for an index type it does not name. The
check is therefore made on the field type at the top of `AdaptIndexType`.

*The artifact is packed V3 for every scalar index engine version*, as for the
FM-index: the family has no V1/V2 representation. The build adapter, the
sealed loader and the load estimate each treat `BSI` as V3 regardless of the
version in the request.

*The index is loaded on the heap.* Every entry of the file is read into the
bitmap it becomes. The loader does not read the mmap option, and the load
estimate prices a request that sets it as a heap load. If a load request
carried the option anyway, `SealedIndexLoader` would still label the cache
cell as disk storage; no test loads the index that way. Rejecting
`mmap.enabled` at the request level is a matter for the Go side and belongs
to the exposure (#56737). The load estimate is:

- resident memory: the file size, plus the fixed allowance every scalar index
  gets;
- peak memory: the file size, two row-count bitmaps for the validation walk
  in `FromState`, and the stream overhead of the packed load;
- disk: none.

No expression code changes. Expressions already choose an index from its
capabilities and already evaluate equality, range, `in` and null tests
through `IScalarPredicateReader<T>` and `INullReader`; a reader that
implements them for the field's type is picked up as it is.

### Errors

| Condition | Where | Error | Blame |
|-----------|-------|-------|-------|
| `BSI` on a field that is not INT8/16/32/64 | `AdaptIndexType` | `Unsupported` | System code; the index scheduler is expected to fail such a build once (`getStateFromError`, read from the code) |
| Builder or loader parameters that name another type, ARRAY elements or nested input | family | `DataTypeInvalid` | System: the adapter writes these parameters, so this is an internal contract |
| Build input without rows | builder | `DataIsEmpty` | System, as for the sort and bitmap builders |
| A V1/V2 source | loader | `DataFormatBroken` | System, permanent |
| A file of another version or kind, or of a width no bit-sliced index has | load | `Unsupported` | System |
| A file of the width of another field type | load | `DataFormatBroken` | System, permanent |
| Missing, malformed or inconsistent metadata or entries; slices that break the encoding | load | `DataFormatBroken` | System, permanent |
| A stream that ends before an entry is complete | load (packed-file framework) | `FileReadFailed` | System, retriable |

These are the codes the existing families use for the same conditions; none
is new, and no wire projection changes. The request-level error for a field
of the wrong type, an Input error because the request content itself forces
it, belongs to the Go checker and comes with the exposure (#56737).

## Compatibility, Deprecation, and Migration Plan

- **Defaults.** Nothing creates a `BSI` index: no request can name the index
  type yet, the change adds no AUTOINDEX or HYBRID rule, and the adapter
  takes its new branch only for the index type `BSI`. A test asserts that
  STL_SORT, BITMAP, INVERTED and HYBRID on the four integer types still
  select the sort, bitmap, inverted and hybrid families.
- **Persisted formats.** The packed layout is still version 1. No existing
  artifact changes, and there is nothing to migrate.
- **Rolling upgrade.** This change does not put a partly upgraded cluster at
  risk, because no component sends the index type: Proxy and DataCoord
  reject `BSI` before a build is scheduled (see
  [User-visible](#user-visible)).

  The hazard starts when the type is exposed, which is why the exposure is
  not part of this change. A component that predates this change does not
  know the index type. At the parent commit the index type adapter falls
  back to the sort family for an unknown index type on a non-string field
  (`ScalarFamily` in `index/IndexTypeAdapter.cpp`), so a DataNode built from
  it would not reject a `BSI` build: it would build a sort index under that
  name. A new QueryNode is expected to reject such a file (for a packed V3
  sort file, `DataFormatBroken`: the `bsi_*` metadata is missing), and an
  old QueryNode that is asked to load a `BSI` file is expected to fail the
  load. None of this was run. Failing closed in `ScalarFamily`, admitting a
  new scalar index type only when DataNodes and QueryNodes can build and
  load it, and the Go/DDL exposure that depends on both are tracked in
  #56737.
- **CDC.** Nothing new is replicated or rejected. No `BSI` index definition
  can be created, so none replicates.
- **Rollback.** No request can create a `BSI` index, so a cluster holds no
  `milvus_packed_bsi_index.v3` file and no index definition of that type,
  and rolling nodes back to a version without this change leaves nothing
  behind.
- **Feature usage.** `RecordScalarIndexFamily` (`exec/expression/Expr.h`)
  marks no family bit for `bsi`, so a filter served by the index is reported
  as a scalar-index filter without an index family. This affects reporting
  only. A bit needs a matching key on the Go side and is left to Future Work.
- **Build resources.** No build resource model is added. The index is at
  most one bitmap per value bit plus the existence bitmap, about
  `(W + 1) / W` times the column.
- **SDKs.** Nothing changes. The index type cannot be created through an
  SDK.

## Test Plan

Every query-result check compares with the source rows or with a scan; none
compares the index with itself.

- **Kernel, all widths** (`BitSlicedIndexWidthsTest.cpp`): for each type,
  values at the type's minimum and maximum, bounds at and next to them,
  `In` through both strategies, and for INT64 values that differ only above
  bit 32, a column that spans the whole type, and `In` over a narrow span
  with many keys (the dense-bitmap decode with 64-bit offsets); each checked
  on the built index and after a round trip through the packed file.
- **Family** (`BitSlicedIndexFamilyTest.cpp`): `BSI` is routed to the family
  on the four field types with the artifact type and file name; the adapter
  rejects BOOL, FLOAT, DOUBLE, VARCHAR, TIMESTAMPTZ, JSON (also with a cast
  type), ARRAY (also nested) and vector fields; STL_SORT, BITMAP, INVERTED
  and HYBRID keep their families; the builder and the loader reject
  parameters they cannot hold, empty input, a V1/V2 source and a file of
  another width; a loaded reader answers through `IScalarPredicateReader<T>`
  and `INullReader` from a synchronous and an asynchronous source.
- **Reader and cache slot** (`BitSlicedIndexReaderTest.cpp`): on a slot that
  starts empty and may evict, creating a reader loads nothing, the first
  query loads the kernel once with that reader's context, later queries share
  the pin, `Prefetch()` loads, and the reader keeps the slot alive.
- **Shared reader contracts**: the `Bsi<Type>` and `Bsi<Type>NonNull`
  profiles in `index/test_utils/ScalarReaderBackends.cpp` run the
  catalog-driven suites over the family: `ScalarPredicateReaderTest`,
  `NullReaderTest`, `IndexReaderTest` and the registry tests, and the
  lifecycle cases of `ArtifactBuilderTest.cpp` for all four types. Its
  validity-boundary cases run on the `BsiInt64` profile. The tests in
  `index/PackedIndexLoadTest.cpp` name the profiles they run on, and `Bsi*`
  is not among them.
- **Build, save, load** (`BsiBuildSessionTest` in
  `indexbuilder/ScalarBuildSessionTest.cpp`): for each type, a nullable
  column with the type's minimum and maximum is written as a binlog, built by
  the build session from the wire request, published, inspected and loaded
  through the registry; every `In`, `NotIn`, `Range` and null answer is
  compared with the source rows. The request carries scalar index engine
  version 0, to show that the artifact is V3 regardless.
- **Filters** (`exec/expression/BsiExpressionTest.cpp`): for each type, with
  and without NULL rows, a sealed segment of two chunks gets the index
  through the adapter, builder and packed loader. Unary comparisons, two-sided
  ranges with every inclusivity, `in`, `not in` and null tests are executed on
  that segment and on a twin without the index. Each leaf filter must select
  the index on the first and not on the second, and both must return the rows
  computed from the data. Literals include the type's extrema and the values
  next to them; for the narrower types the comparisons, ranges and key sets
  also use literals outside the type.
- **Sealed loader** (`segcore/indexing/SealedIndexLoaderTest.cpp`): an INT64
  file with the type's extrema and a NULL row is opened by
  `SealedIndexLoader` as packed V3 for engine versions 1 and 3, from a
  synchronous and an asynchronous source, and queried.
- **Load estimate** (`LoadResourceTest.cpp`): heap only and no disk, the same
  with and without mmap and for a low engine version.

Not covered by any test:

- Anything outside segcore. The index type is not exposed, so there is no Go
  test, no run against a live cluster and no query through an SDK; the
  DataNode build entry through cgo, DataCoord's scheduling of a `BSI` build
  and the QueryNode Go paths are not exercised either (#56737).
- The load path as one piece, from `SealedIndexLoader` through the segment
  to an expression: the expression test installs an index that is already
  open, and the sealed-loader test stops at the reader.
- Eviction followed by a second load from the same packed source: the
  reader test uses its own load function and never evicts.
- A payload defect that surfaces through the loader's cache slot; only
  `LoadBitSlicedIndex` is tested with defective payloads.
- A load that requests mmap; only the estimate is tested for it.
- Returning the indexed field as an output field.
- Concurrent first queries on one reader; the reader test uses one thread.
- Growing segments, and the behaviour of old nodes described under Rolling
  upgrade.

## Rejected Alternatives

- **Exposing `BSI` through Proxy and DDL in this change.** An earlier
  revision registered a Go checker for the index type. Review moved that to
  #56737: an older DataNode would build a sort index for the request instead
  of rejecting it, and the handling for that should land together with the
  exposure.
- **Selecting the index through AUTOINDEX or HYBRID.** That changes defaults,
  which the issue excludes, and it needs a cost comparison with the sort and
  bitmap indexes that does not exist yet.
- **A wrapper cell around the kernel in the cache slot.** The slot only needs
  `CellByteSize()`. Adding it to the kernel avoids a type whose only job is
  to forward to it.
- **Reading `T` from the artifact instead of the load parameters.** The
  loader must report its capabilities and value type from parameters alone,
  before any I/O (`DeriveCaps`), and the expression side casts the reader to
  the field's type. Taking `T` from the field and requiring the file to agree
  keeps one source of truth and turns a mismatch into an error.
- **Rejecting unsupported fields only in the builder.** The adapter would
  first have chosen another family for some of them (TIMESTAMPTZ, nested
  ARRAY), and the error would have depended on the routing order.
- **mmap-backed loading.** See Future Work of the serialization stage: the
  validation walks in `FromState` touch every page.
- **Accepting BOOL.** `IsIntegerDataType` includes it, but the issue names
  the four signed widths, and a BOOL column is served by the bitmap index.

## References

- Issue #53833: integrate BSI with signed integer scalar indexing.
- Issue #56737: rolling-upgrade admission and fail-closed routing for new
  scalar index types, and the Go/DDL exposure of `BSI`.
- [`20261013-int32-bit-sliced-index-kernel.md`](20261013-int32-bit-sliced-index-kernel.md)
  (#53831) and
  [`20261021-bit-sliced-index-serialization.md`](20261021-bit-sliced-index-serialization.md)
  (#53832): the kernel and the packed layout.
- `internal/core/src/index/scalar/bsi/README.md`: usage notes.
- `internal/core/src/index/contracts/README.md`: the build, load and query
  contracts.
- `internal/core/src/index/scalar/fmindex/`: the V3-only, opt-in family this
  one follows.
- `docs/dev/error_handling_guide.md`, `docs/dev/error_handling_casebook.md`.

## Future Work

- Go/DDL exposure of `BSI`, with fail-closed routing of unknown scalar index
  types, rolling-upgrade admission and live-cluster coverage (#56737).
- Unsigned integers.
- A feature-usage bit for the family (`RecordScalarIndexFamily`), a build
  resource model, and SDK helper types.
- Selection by AUTOINDEX or HYBRID once there is a cost comparison with the
  sort and bitmap indexes.
- mmap-backed loading and growing-segment support.
