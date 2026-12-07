# Bit-sliced index (BSI) kernel

`BitSlicedIndex<T>` is an in-memory bit-sliced index. It evaluates equality,
membership and range predicates on signed integer values exactly, using only
bitmap operations. Only `BitSlicedIndex<int32_t>` (alias `BitSlicedIndexInt32`)
is instantiated and tested. For the design, its costs and the benchmark
results, see
[the design doc](../../../../../../docs/design-docs/design_docs/20261013-int32-bit-sliced-index-kernel.md).

This is a standalone kernel. It is not registered as an index type, and it has
no registry loader or growing-segment support, so no user query reaches it
yet. It can be persisted to and reloaded from the packed V3 index file; see
[Persistence](#persistence).

## Usage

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
- Bounds and constants may be any `int32_t`, including `INT32_MIN` and
  `INT32_MAX`. An empty range, such as `lo > hi`, returns all zeros.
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
auto executor = storage::ResolveAsyncLoadExecutor({}, priority);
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

- An unknown format version, or an artifact written for another value kind
  or width, raises `Unsupported`.
- Missing or malformed metadata, a missing, truncated or inflated entry, a
  `bsi_*` entry the metadata does not declare, inconsistent bounds or slice
  count (including bounds that no row reaches), or slice bits that break the
  encoding (set on a NULL row, encoding a value above `max`, or past the
  last row) raise `DataFormatBroken`.
- A stream that ends before an entry is complete raises `FileReadFailed`
  from the packed load framework.

There is no builder or loader registry entry yet; a caller passes the packed
source directly, as in `BitSlicedIndexArtifactTest.cpp`. `ExistenceWords()`
and `SliceWords(i)` expose the index's words read-only, for serialization and
for tests that compare a reloaded index word by word.

## Size and cost

The index stores `k = bit_width(max - min)` slices plus an existence bitmap.
Each bitmap is rounded up to 64-bit words, for a total of
`(k + 1) * ceil(N / 64) * 8` bytes; `MemoryUsage()` reports it. A narrow value
range therefore stores less than the raw column: values in `[0, 1000)` need
10 slices, about 1/3 of `4N` bytes. A full-range `int32` column needs 32
slices, about the same as the raw column.

- **Point and one-sided range queries:** about `k` to `3k` bitmap passes.
- **Two-sided ranges:** about twice that.
- **`In` with a few key runs:** one walk per run.
- **`In` with many key runs:** a fixed-cost decode instead (see
  `kInWalkSliceBudget` in the header).

Which queries are faster or slower than scanning the raw column depends on `k`
and on selectivity; the benchmark below measures this.

## Tests and benchmark

The tests are in `BitSlicedIndexInt32Test.cpp` (kernel) and
`BitSlicedIndexArtifactTest.cpp` (persistence), both part of the
`index_tests` binary. To run them:

```bash
cmake_build/unittest/index_tests --gtest_filter='BitSlicedIndex*'
```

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
