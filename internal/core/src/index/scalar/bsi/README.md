# Bit-sliced index (BSI)

`BitSlicedIndex<T>` is an in-memory bit-sliced index. It evaluates equality,
membership and range predicates on signed integer values exactly, using only
bitmap operations. It is instantiated and tested for `int8_t`, `int16_t`,
`int32_t` and `int64_t`. For the design, its costs and the benchmark results,
measured on `int32_t`, see
[the kernel design doc](../../../../../../docs/design-docs/design_docs/20261013-int32-bit-sliced-index-kernel.md).

The kernel is the engine of the `bsi` index family. Segcore builds, saves,
loads and queries it for the scalar index type `BSI` on INT8, INT16, INT32
and INT64 fields of sealed segments; see
[The `BSI` index type in segcore](#the-bsi-index-type-in-segcore). It is
persisted to and reloaded from the packed V3 index file; see
[Persistence](#persistence). The integration is described in
[its design doc](../../../../../../docs/design-docs/design_docs/20261205-bit-sliced-index-signed-integer-indexing.md).

**The index type is not exposed to users yet.** The Go side does not register
`BSI`, so Proxy and DataCoord reject a `CreateIndex` request that names it
with `ParameterInvalid`. Exposing it through Go/DDL, and the rolling-upgrade
handling that needs, are tracked in #56737.

## The `BSI` index type in segcore

Segcore routes the index type `BSI` to the family for build, save, load and
query. It takes no parameters. Until #56737 exposes the type, only the unit
tests enter this path.

The filter results and the field-type checks below are covered by unit tests
(see [Tests and benchmark](#tests-and-benchmark)). The statements about
Proxy and DataCoord rejecting the type, raw data, growing segments, the mmap
option at load and older components are read from the code and are not
tested.

Once a sealed segment's index is built and loaded, a filter that is one of
these expressions on the field is answered by the index instead of a scan of
the column, with the same result:

```
age == 30            age != 30            age in [18, 21, 65]
age < 30             age <= 30            age not in [18, 21, 65]
age > 30             age >= 30            18 <= age < 65
age is null          age is not null
```

What to expect:

- **Fields.** INT8, INT16, INT32 and INT64 scalar fields, nullable or not.
  For every other field the index type adapter raises `Unsupported`. That
  includes TIMESTAMPTZ (stored as INT64), BOOL, floating-point and string
  fields, JSON fields whatever the cast type, and ARRAY fields of integers.
- **Opt-in.** No default, AUTOINDEX or HYBRID rule selects the family. The
  adapter chooses it only for the index type `BSI`.
- **Segments.** Sealed segments only. The family has no growing-segment
  support, so rows of a growing segment are expected to be filtered by a
  scan; this is not covered by a test.
- **Raw data.** The index cannot return a row's value, so the raw column
  stays loaded and serves output fields and value lookups.
- **Memory.** The index is always loaded on the heap; the loader does not
  read the mmap option. Its resident size is the size of its bitmaps,
  `(k + 1) * ceil(N / 64) * 8` bytes (see [Size and cost](#size-and-cost));
  the file is that plus its metadata and directory.
- **Versions.** The artifact is a packed V3 index file for every scalar index
  engine version. Components older than this change do not know the index
  type: an older DataNode is expected to build a sort index for a `BSI`
  request instead of rejecting it, and an older QueryNode is expected to
  fail to load the file. That is why the type is not exposed yet; see
  #56737.

How a build or load request reaches the kernel inside segcore:

| Step | Code |
|------|------|
| Index type to family | `AdaptIndexType` (`index/IndexTypeAdapter.cpp`): `BSI` selects the `bsi` family (`index/Families.h`) |
| Build | `BitSlicedIndexBuilder<T>` (`BitSlicedIndexBuilder.h`), registered in `BuilderRegistry<ScalarBuildInput<T>>` |
| Save | `BitSlicedIndexArtifact<T>`, written as `milvus_packed_bsi_index.v3` |
| Load | `BitSlicedIndexLoader` (`BitSlicedIndexLoader.h`), registered in `LoaderRegistry`; the kernel is the single cell of a cache slot |
| Query | The reader from `CreateBitSlicedIndex<T>` (`BitSlicedIndexReader.h`) implements `IScalarPredicateReader<T>` and `INullReader`; an expression selects it through the `predicate` capability |

The loader takes `T` from the field's type in the load parameters, and the
artifact's `bsi_value_bits` must agree; a file written for a field of another
width raises `DataFormatBroken`.

## Using the kernel directly

Build the index from a complete `ScalarBuildInput`. The input is borrowed only
during construction. Then query it through the `IScalarPredicateReader<T>` and
`INullReader` mixins:

```cpp
#include "index/scalar/bsi/BitSlicedIndex.h"

using namespace milvus::index;
using milvus::TargetBitmap;

std::vector<int32_t> values{5, 2, 7, 0, 2};          // row 3 is NULL
bool valid[] = {true, true, true, false, true};
const ScalarBuildBatch<int32_t> batch{
    std::span<const int32_t>(values),
    milvus::ValidityView::FromExpanded(valid)};      // empty view = no NULLs
BitSlicedIndexInt32 index(
    ScalarBuildInput<int32_t>{std::span(&batch, 1)});

TargetBitmap eq = index.Range(7, CompareOp::Equal);              // 00100
TargetBitmap le = index.Range(4, CompareOp::LessEqual);          // 01001
TargetBitmap between = index.Range(2, true, 5, false);           // 01001
const int32_t keys[] = {2, 5};
TargetBitmap in = index.In(2, keys);                             // 11001
TargetBitmap nulls = index.IsNull();                             // 00010
```

The input may consist of several batches. Values in rows that are NULL are
ignored. A non-empty validity view must cover the batch's values, as the
`ScalarBuildInput` contract requires.

## Semantics

- Every result has `Count()` bits (all rows, including NULL rows), and 1 means
  a hit.
- NULL rows never match a predicate, including `!=` and `NotIn`. Use
  `IsNull()` / `IsNotNull()` to select them.
- Bounds and constants may be any value of the index's type, including its
  minimum and maximum. An empty range, such as `lo > hi`, returns all zeros.
- `In` / `NotIn` with `n > 0` and `values == nullptr` raise `UnexpectedError`.
  An unknown `CompareOp` raises `OpTypeInvalid`.
- The index is immutable after construction, and const methods are safe to
  call concurrently.

## Persistence

`BitSlicedIndexArtifact<T>` (`BitSlicedIndexArtifact.h`) owns a built index
and writes it to the packed V3 index file through a
`storage::IndexEntryWriter`: the format metadata (`bsi_version`,
`bsi_value_kind`, `bsi_value_bits`, `bsi_slice_count`, `bsi_num_rows`,
`bsi_min`, `bsi_max`) with `PutMeta`, and the existence bitmap and each slice
as one entry each (`bsi_existence`, `bsi_slice_NN`), without copying any
bitmap. There is no V1/V2 representation; `Serialize(storage::FileSink&)`
throws. `LoadBitSlicedIndex<T>` reloads it from a `PackedIndexSource` through
`RunPackedIndexLoad`, the packed load framework: a plan step validates the
metadata and the directory and preallocates the bitmaps, the framework
streams each entry into its bitmap, and `BitSlicedIndex<T>::FromState`
rebuilds the index. The layout is documented in the header and in
[the serialization design doc](../../../../../../docs/design-docs/design_docs/20261021-bit-sliced-index-serialization.md).

```cpp
#include "index/scalar/bsi/BitSlicedIndexArtifact.h"

// `index` is the (non-const) index built above; the artifact takes it over.
BitSlicedIndexArtifactInt32 artifact(std::move(index));
artifact.Serialize(writer);        // storage::IndexEntryWriter&
writer.Finish();                   // the file is complete only after this
artifact.Index().Range(7, CompareOp::Equal);   // still queryable

// With a synchronous reader, the task can be waited for directly.
PackedIndexSource source{std::shared_ptr<storage::IndexEntryReader>(
    storage::IndexEntryReader::Open(input, input->Size()))};
std::unique_ptr<BitSlicedIndexInt32> loaded = folly::coro::blockingWait(
    LoadBitSlicedIndex<int32_t>(source, storage::LoadOptions{}, nullptr));

// With an AsyncIndexEntryReader, open the reader and run the load on the
// async load executor, as RunPackedIndexLoad requires.
auto executor = storage::ResolveLoadExecutor({}, priority);
PackedIndexSource async_source{std::shared_ptr<storage::AsyncIndexEntryReader>(
    folly::coro::blockingWait(folly::coro::co_withExecutor(
        executor, storage::AsyncIndexEntryReader::Open(input, 0, priority))))};
loaded = folly::coro::blockingWait(folly::coro::co_withExecutor(
    executor,
    LoadBitSlicedIndex<int32_t>(async_source, storage::LoadOptions{}, nullptr)));
```

A loaded index answers every query exactly like the one that was written.
Loading is bounded: the plan step checks the version first, then the kind,
width, bounds, row and slice counts, then the presence and exact size of every
entry, all from the directory and the metadata and before any bitmap is
allocated or any payload is read. Failures are clear:

- An unknown format version, value kind or width raises `Unsupported`.
- An artifact of one of the other three widths, which was written for a
  field of another type, raises `DataFormatBroken`.
- Missing or malformed metadata, a missing, truncated or inflated entry, a
  `bsi_*` entry the metadata does not declare, inconsistent bounds or slice
  count (including bounds that no row reaches), or slice bits that break the
  encoding (set on a NULL row, encoding a value above `max`, or past the
  last row) raise `DataFormatBroken`.
- A stream that ends before an entry is complete raises `FileReadFailed`
  from the packed load framework.

`BitSlicedIndexLoader` runs the same load behind a cache slot. Before it
returns a loader, it runs the checks of the plan step
(`ValidateBitSlicedIndexSource<T>`), so a file whose metadata or directory is
inconsistent fails when the loader is created. Payload defects surface when
the cell is first loaded, at warmup or on the first query. `ExistenceWords()`
and `SliceWords(i)` expose the index's words read-only, for serialization and
for tests that compare a reloaded index word by word.

## Size and cost

The index stores `k = bit_width(max - min)` slices plus an existence bitmap.
Each bitmap is rounded up to 64-bit words, for a total of
`(k + 1) * ceil(N / 64) * 8` bytes; `MemoryUsage()` reports it. A narrow value
range therefore stores less than the raw column: `int32` values in
`[0, 1000)` need 10 slices, about 1/3 of the column's `4N` bytes. A column
that spans its whole type needs one slice per value bit, which with the
existence bitmap is slightly more than the raw column (`9N/8` bytes for
`int8`, `33N/8` for `int32`).

- **Point and one-sided range queries:** about `k` to `3k` bitmap passes.
- **Two-sided ranges:** about twice that.
- **`In` with a few key runs:** one walk per run.
- **`In` with many key runs:** a fixed-cost decode instead (see
  `kInWalkSliceBudget` in the header).

Which queries are faster or slower than scanning the raw column depends on `k`
and on selectivity; the benchmark below measures this.

## Tests and benchmark

The tests in this directory are `BitSlicedIndexInt32Test.cpp` (kernel),
`BitSlicedIndexArtifactTest.cpp` (persistence),
`BitSlicedIndexWidthsTest.cpp` (what depends on the width, for all four
types), `BitSlicedIndexFamilyTest.cpp` (index type routing, builder and
loader) and `BitSlicedIndexReaderTest.cpp` (the reader over a cache slot).
They are part of the `index_tests` binary, which also runs the shared reader
contract tests over the `Bsi*` profiles registered in
`index/test_utils/ScalarReaderBackends.cpp`. To run them:

```bash
cmake_build/unittest/index_tests --gtest_filter='BitSlicedIndex*'
cmake_build/unittest/index_tests --gtest_filter='*Bsi*'
```

Two tests outside this directory cover build, save, load through the
registry and query, inside segcore, for all four types, with the type's
extrema and NULL rows:

- `indexbuilder/ScalarBuildSessionTest.cpp` (`BsiBuildSessionTest`) builds
  from a binlog through the build session, publishes the packed file, loads
  it through the registry and compares every answer with the source rows.
- `exec/expression/BsiExpressionTest.cpp` installs the index on a sealed
  segment and checks that each leaf filter selects the index and that every
  filter returns the rows a scan of the same data returns.

Both are part of the `all_tests` binary:

```bash
cmake_build/unittest/all_tests --gtest_filter='Bsi*'
```

`segcore/indexing/SealedIndexLoaderTest.cpp` and `index/LoadResourceTest.cpp`
(both in `index_tests`) cover the sealed-segment loader and the load
estimate for the index type.

There are no Go tests: the index type is not registered on the Go side
(#56737).

The benchmark is in `internal/core/benchmark/BitSlicedIndexBenchmark.cpp`
and is built as `bit_sliced_index_benchmark` along with the unit tests. For
each dataset it reports build time, index size and per-query latency, next to
the raw-column scan that Milvus uses for an unindexed field. It checks every
query result against that scan, and aborts if any result differs. To run it:

```bash
cmake_build/benchmark/bit_sliced_index_benchmark            # 1M and 8M rows
cmake_build/benchmark/bit_sliced_index_benchmark --quick    # 64K rows
cmake_build/benchmark/bit_sliced_index_benchmark --rows=N
```

The output is CSV, one row per (dataset, query).
