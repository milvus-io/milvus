# Avocet C++ API reference

Declarations are in `avocet` unless qualified. Each type links to its
public header. For usage and integration guidance, see the
[integer example](example.md) and [Milvus integration](milvus.md).

| Interface | Types and functions |
| --- | --- |
| [Common types](#common-types) | [ScalarKey](#scalarkey), [Result](#result), [Status](#status), [Properties](#properties) |
| [Configuration](#configuration) | [InvertedBuildConfig](#invertedbuildconfig), [LoadConfig](#loadconfig), [SearchConfig](#searchconfig) |
| [Index construction](#index-construction) | [IndexWriter](#indexwriter), [Finish](#finish), [WriteTo](#writeto), [IntoIndex](#intoindex), [failure recovery](#failure-recovery) |
| [Index access](#index-access) | [Index](#index), [ValidityView](#validityview), [BitmapCollector](#bitmapcollector), [CountCollector](#countcollector) |
| [Inverted index](#inverted-index) | [InvertedIndexWriter](#invertedindexwriter), [InvertedIndex](#invertedindex), [InvertedSearcher](#invertedsearcher), [InvertedQuery](#invertedquery), [GetIndexFamily](#getindexfamily), [EstimateResources](#estimateresources), [Open](#open) |
| [Storage interfaces](#storage-interfaces) | [WriteTo](#writeto), [WrittenIndex](#writtenindex), [FileKey](#filekey), [IndexFile](#indexfile), [Directories](#directories) |

**Availability.** This framework revision has a test backend only.
[WriteTo](#writeto) and [Open](#open) return `NotImplemented` at the file
codec.
[IntoIndex](#intoindex) uses a completed build directly.

## Which headers do I need?

For the [integer example](example.md), link `avocet::avocet` and include
`avocet/inverted_index.h`. This covers building, writing one file, opening
it and querying the index. The other headers let a caller depend on a
smaller part of the API or request an additional operation.

| Task | Include |
| --- | --- |
| Build, open or query an inverted index | [`avocet/inverted_index.h`](../include/avocet/inverted_index.h) |
| Hold indexes of different families or borrow a writer for storage | [`avocet/index.h`](../include/avocet/index.h) |
| Select a scalar key type | [`avocet/key.h`](../include/avocet/key.h) |
| Select a bitmap or count collector | [`avocet/collector.h`](../include/avocet/collector.h) |
| Describe individual predicates | [`avocet/query.h`](../include/avocet/query.h) |
| Supply build, load or search options | [`avocet/config.h`](../include/avocet/config.h) |
| Supply a file, byte range or key | [`avocet/index_file.h`](../include/avocet/index_file.h) |
| Resolve or create named streams | [`avocet/directory.h`](../include/avocet/directory.h) |
| Check a result or status | [`avocet/result.h`](../include/avocet/result.h) |

## Common types

### ScalarKey

[`avocet/key.h`](../include/avocet/key.h) · `ScalarKey<Key>`

For inverted indexes, the key type determines the [Arrow input](#addrows) and the available
[query alternatives](#invertedquery). `KeyValue<Key>` is the type of a query value.

| Key | Query value | Scalar Arrow type |
| --- | --- | --- |
| `bool` | `bool` | Boolean |
| `int8_t`, `int16_t`, `int32_t`, `int64_t` | Same as key | Signed integer of the same width |
| `float`, `double` | Same as key | Float, Double respectively |
| `Bytes` | `std::string_view` | Binary or LargeBinary, including embedded NULs |
| `Utf8` | `std::string_view` | String or LargeString with valid UTF-8 |

### Result

[`avocet/result.h`](../include/avocet/result.h) · `Result<T>`

Check the result before accessing it. On success, `*result` yields the
value. A successful `Result<bool>` may contain `false`. A successful
`Result<void>` carries no payload. On failure, `result.error()` gives
the owned [Status](#status).

Execution failures, including those after coroutine suspension, return
a status. Constructing arguments or allocating a coroutine frame can
throw before execution. Language bindings must handle these exceptions.

A `milvus::OpContext*` is borrowed for the call or until task completion,
except that [CreateSearcher](#createsearcher) borrows it for the searcher's
lifetime. Passing `nullptr` disables the host cancellation check.

### Status

[`avocet/result.h`](../include/avocet/result.h) · `Status`, `ErrorCode`

| Member | Meaning |
| --- | --- |
| `ErrorCode Code() const noexcept` | Avocet category for programmatic decisions. |
| `int32_t NativeCode() const noexcept` | Native diagnostic code when available. |
| `std::string_view Message() const noexcept` | Borrows the status. May be empty on allocation failure. |

`Cancelled` and `OutOfMemory` identify cancellation and allocation failure.
The category alone cannot establish whether a build operation consumed
its input. See [failure recovery](#failure-recovery).

### Properties

[`avocet/config.h`](../include/avocet/config.h) · `std::unordered_map<std::string, std::string>`

Configuration options and [artifact metadata](#writtenindex) use the same
map type. Supply options for each operation. Persist metadata unchanged
with the corresponding build. Keep credentials and resource owners out
of both maps.

## Configuration

### InvertedBuildConfig

Each family chooses its own `Writer::Config`. The inverted writer uses
`InvertedBuildConfig`. Other families can define different settings.

[`avocet/inverted_index.h`](../include/avocet/inverted_index.h) · Used by [Create](#create)

| Field | Contract |
| --- | --- |
| `row_count` | Set the exact total across batches, including nulls and empty lists. Inverted indexes accept up to 2^32 rows. Larger counts return `InvalidParameter` before backend selection. |
| `with_positions` | Defaults to `false`. Require positioned `Utf8` tokens, even for an empty index. |
| `build_executor` | Optional shared executor for construction. |
| `store_validity` | Defaults to `false`. Preserve top-level Arrow validity independently of indexed keys. |
| `options` | Build options, including optional [backend selection](#backend-selection). |

### LoadConfig

[`avocet/config.h`](../include/avocet/config.h) · Used by [EstimateResources](#estimateresources) and [Open](#open)

- `read_executor` is a shared executor. A null executor runs work inline.
  A supplied executor must make progress while the calling worker blocks.
- `options` holds load settings, including optional [backend selection](#backend-selection).
  Use the same configuration for estimation and opening.

### SearchConfig

[`avocet/config.h`](../include/avocet/config.h) · Used by [CreateSearcher](#createsearcher)

- `max_scratch_bytes` limits scratch per searcher, including retained
  capacity. `SIZE_MAX` is the default. Zero forbids charged scratch.
  Caller-owned output words and shared cache storage are excluded.
  Scratch used to [count hits](#countcollector) is charged to this limit.
- `options` applies to one searcher. The open index fixes the backend.

## Index construction

### IndexWriter

[`avocet/index.h`](../include/avocet/index.h) · `IndexWriter`

Create a writer with [InvertedIndexWriter](#invertedindexwriter). It owns
one batch build. Run one operation at a time. Pass `IndexWriter&` to
batch and storage code. Keep `I::Writer` to call `IntoIndex`. This operation
requires an rvalue writer and returns `Result<std::shared_ptr<I>>`.

| Writer state | Available operations | `IsUsable()` |
| --- | --- | --- |
| Accepting input | `AddRows`, `Finish` | `true` |
| Finished | `WriteTo` repeatedly, then optionally `IntoIndex` once | `true` |
| Consumed or invalid | Discard the writer | `false` |

Calling an operation in the wrong state returns `Unexpected` and leaves
the state unchanged. `FinishedBytes()` reports the retained payload and
optional row validity after `Finish`. It returns zero while building and
after consumption. It does not measure peak build memory or file size.

#### AddRows

```cpp
[[nodiscard]] virtual Result<void>
AddRows(const arrow::Array& rows, milvus::OpContext* context) noexcept = 0;
```

Borrows `rows` until return. Appends one consecutive row ID per top-level
element. An empty batch advances the count by zero. The inverted writer
accepts [scalar arrays](#scalarkey) and the following row shapes.

| Input | Indexed keys and validity |
| --- | --- |
| Null scalar or null list | No keys. The row is null. |
| List or LargeList of scalars | Skip null elements. Empty and all-null lists remain valid rows. |
| `Utf8` with `with_positions` | List or LargeList of Struct with fields `term` (String or LargeString) and `position` (UInt32), in order. Tokens and fields in valid rows must be non-null. |

Keep analyzer positions, including gaps and duplicates. Positions range
from zero to `UINT32_MAX`. The host analyzes documents and queries.

Slices retain their original offsets. All buffers, including nested
fields, must be CPU-accessible. Validation checks the remaining row count
before scanning the batch. With a cancellable context, validation checks
for cancellation between blocks of offsets, validity bits and UTF-8 bytes.
Even a single large string is scanned in chunks of at most 1 MiB.
Cancellation during validation leaves the writer available for retry.

**Failure.** Invalid batch shape, key type or excess rows return
`InvalidParameter` before append. Correct and retry the batch. An error
during backend append invalidates the writer. Replay all batches on a
new writer.

#### Finish

```cpp
[[nodiscard]] virtual Result<void>
Finish(milvus::OpContext* context) & noexcept = 0;
```

Call `writer->Finish(context)` after appending exactly `row_count` rows.
On success the writer releases the row encoder and keeps the completed
build. Storage code can borrow `const IndexWriter&` to write it without
knowing the key type or family.

Missing rows (`InvalidParameter`) and cancellation before dispatch leave
the writer open for input. Append any missing rows or retry with a live
context. A backend failure during finalization invalidates the writer.

#### WriteTo

```cpp
[[nodiscard]] virtual Result<WrittenIndex>
WriteTo(milvus::OutputStream& output,
        milvus::OpContext* context,
        const FileKey* key = nullptr) const noexcept = 0;

[[nodiscard]] virtual Result<WrittenDirectory>
WriteTo(WriteDirectory& directory, milvus::OpContext* context) const noexcept;
```

The stream overload writes one file at the current output position. The call borrows
the stream, context and [file key](#filekey) until it returns. Omit the key
for plaintext. When encryption is required, fail the operation if key
resolution fails. Never retry with a null key.

On success, commit the stream and publish the [returned metadata](#writtenindex)
with the same immutable file. Avocet leaves closing and publication to the
caller. If writing, metadata collection or closing fails, discard all output
and retry on a fresh stream. The writer stays finished. Serialize one
attempt at a time and wait for it to return before calling [IntoIndex](#intoindex).

The [directory overload](#directories) writes named files. A finished
inverted writer can use either overload on each attempt. Other families
inherit an `Unsupported` result until they implement directory output.

### IntoIndex

The family writer provides this operation for its index type `I`.

```cpp
[[nodiscard]] Result<std::shared_ptr<I>>
IntoIndex(milvus::OpContext* context) && noexcept;
```

Call `std::move(*writer).IntoIndex(context)` for immediate search without
serialization. The result has the same index type as [Open](#open) for
a loadable family. Cancellation before
dispatch preserves the finished build. Dispatch consumes it even on failure.

### Failure recovery

Check `writer->IsUsable()` after failure. For example,
`Cancelled` can occur before append or after a partial append.

| Failed operation | Usable | Consumed or invalid |
| --- | --- | --- |
| `AddRows` | Correct and retry this batch. | Replay all batches on a new writer. |
| `Finish` | Supply missing rows or a live context and retry. | Rebuild from the original rows. |
| `WriteTo` | Discard partial output and retry with a fresh stream or directory. | A write never consumes the build. |
| `IntoIndex` | Retry with a live context. | Rebuild or open a previously saved copy. |

`std::move(*writer)` selects the consuming `IntoIndex` overload. The
owning pointer stays valid, so the caller can check `IsUsable()` on
failure. Moving the `unique_ptr` itself leaves the source pointer empty.

## Index access

### Index

[`avocet/index.h`](../include/avocet/index.h) · `Index`

Use `std::shared_ptr<Index>` to keep different immutable index types in
one container. The base class provides lifetime management only. Keep
the typed handle returned by [IntoIndex](#intoindex) or [Open](#open)
to call [CreateSearcher](#createsearcher). When retrieving a base pointer,
check the expected family and key type first.

#### Do I need an IndexReader?

The open index is the read handle. Call `CreateSearcher` on it for each
request. The searcher holds the index alive, borrows the request context
and can run several queries in sequence. A [Milvus reader](milvus.md#5-execute-a-query-through-a-milvus-reader)
can own this searcher and a storage pin.

For a single predicate, this helper binds the query to the index family
at compile time. `IndexContract<I>` checks both factories, the rvalue-only
`IntoIndex` operation and the synchronous
and asynchronous search methods for both collectors.

```cpp
template <avocet::IndexContract I>
avocet::Result<uint64_t>
CountMatches(const I& index, const typename I::Query& query,
             milvus::OpContext* context, const avocet::SearchConfig& config = {}) {
    auto searcher = index.CreateSearcher(context, config);
    if (!searcher)
        return folly::makeUnexpected(std::move(searcher).error());
    return (*searcher)->Search(query, avocet::CountCollector{});
}
```

### ValidityView

[`avocet/index.h`](../include/avocet/index.h) · `ValidityView`

Keep the index alive while using the view or its bitmap. A stored map
covers even empty and all-valid columns. The host applies null semantics
when negating or combining predicates.

Index implementations call `ValidityView::Create(bitmap, rows)`. It returns
`InvalidParameter` if the borrowed bytes cannot cover all rows.

| Member | Result |
| --- | --- |
| `uint64_t RowCount() const noexcept` | Number of top-level rows. |
| `Result<bool> IsValid(uint64_t row) const noexcept` | Validity bit, or `InvalidParameter` for an out-of-bounds row. |
| `std::span<const uint8_t> DenseBitmap() const noexcept` | Borrowed bytes in Arrow bit order, low bit first. An empty index has zero bytes. |

### BitmapCollector

[`avocet/collector.h`](../include/avocet/collector.h) · `BitmapCollector` and `BitmapView`

`BitmapCollector::output` is a `BitmapView{words, bit_count, bit_offset}`.
Provide one bit per row, starting at `bit_offset` (default zero) in aligned
`uint64_t` words. Bit zero is the low bit. Outside bits are preserved.
Both search methods reject a mismatched count, an overflowing extent or
too few output words with `InvalidParameter` before backend dispatch.

| `BitmapMode` | New value of each output bit |
| --- | --- |
| `Overwrite` (default) | Match |
| `Intersect` | Previous bit AND match |
| `Union` | Previous bit OR match |

Give the writer exclusive access to every touched word through completion.
Even disjoint ranges such as `[0, 32)` and `[32, 64)` share a word.

### CountCollector

[`avocet/collector.h`](../include/avocet/collector.h) · `CountCollector`

Pass `CountCollector{}` to [Search](#search) or [SearchAsync](#searchasync)
to return a `uint64_t` without supplying a bitmap. The explicit tag
selects counting. Bare `{}` still selects `BitmapCollector{}`.

The count equals the number of set bits for the same predicate in
`BitmapMode::Overwrite`.
Each matching row contributes one, even if multiple values or repeated
terms match. An empty result returns zero. `InvertedIndex<Key>::Count()` reports the
total input rows, including rows without keys.

A backend without a count hook returns `Unsupported`.
A failed or cancelled call returns an error with no count.

## Inverted index

### Backend selection

A backend ID selects an implementation already available in the library.
Registration and component formats are internal to the inverted family.

`InvertedBuildConfig::options` and `LoadConfig::options` accept `"inverted_backend"`.
Omitting the key selects `"default"`. Selection is exact. An unavailable
ID returns `Unsupported`. An empty ID or incompatible component formats
return `InvalidConfiguration`. Other options, including `index_type`,
pass through unchanged.

### InvertedIndexWriter

[`avocet/inverted_index.h`](../include/avocet/inverted_index.h) · `InvertedIndexWriter<Key>` derives from [IndexWriter](#indexwriter)

The writer is `final` and owns its state through an opaque implementation.
Rebuild C++ consumers and replace references to `IndexWriter<I>` with
`typename I::Writer` or, for input and storage only, `IndexWriter`.

#### Create

```cpp
[[nodiscard]] static Result<std::unique_ptr<InvertedIndexWriter>>
Create(const InvertedBuildConfig& config) noexcept;
```

Borrows [InvertedBuildConfig](#invertedbuildconfig) for construction and returns an
exclusively owned writer. Requesting positions for a key other than `Utf8`
returns `InvalidParameter`. See [AddRows](#addrows) for the accepted
input and [Finish](#finish) for the transition to a finished build.

### InvertedIndex

[`avocet/inverted_index.h`](../include/avocet/inverted_index.h) · `InvertedIndex<Key>` derives from [Index](#index)

The associated types `Writer`, `Searcher`, `Query` and `Source` name
[InvertedIndexWriter](#invertedindexwriter), [InvertedSearcher](#invertedsearcher),
[InvertedQuery](#invertedquery) and [IndexFile](#indexfile).
Each supported key is checked against
[`IndexContract` and `LoadableIndex`](../include/avocet/index.h).
A loadable family must provide `EstimateResources`, `Open` and `OpenAsync`.
Both open methods return the same family type on success.

| Member | Purpose |
| --- | --- |
| [`EstimateResources`](#estimateresources) | Estimate a load from saved metadata. |
| [`Open` and `OpenAsync`](#open) | Open an [IndexFile](#indexfile) or a [directory](#directories). |
| `uint64_t TermCount() const noexcept` | Number of distinct dictionary terms. |
| `uint64_t Count() const noexcept` | Input rows, including rows with no indexed keys. |
| `InvertedCapabilities Caps() const noexcept` | Supported predicate families and availability of positions. |
| `bool Supports(const InvertedQuery<Key>& query) const noexcept` | Whether capabilities allow this predicate. A multi-term phrase also needs positions. |
| `std::optional<ValidityView> Validity() const noexcept` | Borrowed [validity](#validityview). Absence means validity is unknown. |
| [`CreateSearcher`](#createsearcher) | Create a request for [Search](#search) or [SearchAsync](#searchasync). |

The backend must report the position mode requested at build time or
declared by the stored index, even for an empty index. A mismatch fails
`IntoIndex`, `Open` or `OpenAsync` with `Unexpected`.

Use `Supports` for planning. It skips input validation, cancellation
checks and scratch accounting. Both search modes validate the query first,
then return `Unsupported` without calling the backend searcher if
`Supports(query)` is false. This applies to both collectors.

#### CreateSearcher

```cpp
[[nodiscard]] Result<std::unique_ptr<InvertedSearcher<Key>>>
CreateSearcher(milvus::OpContext* context,
               const SearchConfig& config = {}) const noexcept;
```

Returns an [InvertedSearcher](#invertedsearcher) owned by one request.
Keep `context` alive until the searcher is destroyed. Create separate
searchers for concurrent requests.

Creation fails if the backend cannot enforce a finite
[scratch limit](#searchconfig).

#### EstimateResources

```cpp
[[nodiscard]] static Result<LoadingResourceUsage>
EstimateResources(const Properties& metadata,
                  const LoadConfig& config) noexcept;
```

Estimates a load from [WrittenIndex::metadata](#writtenindex) without
opening a stream, resolving a key or reserving resources. Use the same
artifact and configuration for [Open](#open) or `OpenAsync`. The estimate
includes stored validity and file-format overhead. The backend estimates
the logical index components. Avocet separately uses the required
`avocet.file` property (`plain.v1` or `encrypted.v1`) to account for the
file format, including any decryption buffers. This
framework revision only implements file overhead for `plain.v1`. For
`encrypted.v1` the file overhead calculation returns `NotImplemented`;
unknown file formats return `Unsupported`. Opening still checks the
stored data when the codec is available.

`LoadingResourceUsage` aliases `milvus::cachinglayer::LoadingResourceUsage`.
Each field reports `memory_bytes` and `file_bytes`.

| Field | Demand |
| --- | --- |
| `resident` | Resources retained after opening. |
| `private_overhead` | Temporary resources per load. |
| `shared_overhead` | Temporary resources subject to a shared limit. Reserve in full unless the host enforces that limit. |

**Errors.** Missing or malformed required data returns `CorruptData`.
Unsupported families, metadata versions or estimation capabilities
return `Unsupported`. A key type or format mismatch returns
`InvalidConfiguration`.

#### Open

```cpp
[[nodiscard]] static Result<std::shared_ptr<InvertedIndex>>
Open(Source source,
     const LoadConfig& config,
     milvus::OpContext* context) noexcept;

[[nodiscard]] static folly::coro::Task<
    Result<std::shared_ptr<InvertedIndex>>>
OpenAsync(Source source,
          LoadConfig config,
          milvus::OpContext* context);
```

Both methods also accept `DirectorySource` in place of `Source`.
Pass an [IndexFile](#indexfile) or a non-null
`std::shared_ptr<const ReadDirectory>`. Avocet selects the configured backend before
reading the source. It checks the directory, component extents and format
compatibility before opening the backend. On success the index is ready for
`TermCount()` and [CreateSearcher](#createsearcher).

The asynchronous task owns its source and configuration. Keep `context` and
the stream's backing data alive through completion.

**Availability.** After cancellation and backend selection checks, the
[file reader](../src/inverted/index_file.cpp) returns `NotImplemented`
in this revision.

### InvertedSearcher

[`avocet/inverted_index.h`](../include/avocet/inverted_index.h) · `InvertedSearcher<Key>`

Run one query at a time. Both methods use the context passed to
[CreateSearcher](#createsearcher). Discard partial output after failure
or cancellation.

The searcher keeps the index alive until destruction. You can
release the caller's index pointer after creating a searcher. Keep an
index owner alive for any borrowed [validity view](#validityview).

#### Search

```cpp
[[nodiscard]] Result<void>
Search(const InvertedQuery<Key>& query, BitmapCollector collector) noexcept;

[[nodiscard]] Result<uint64_t>
Search(const InvertedQuery<Key>& query, std::same_as<CountCollector> auto) noexcept;
```

Checks host cancellation before and after execution, validates query
invariants (equal `Phrase` term/offset lengths, `Fuzzy` edit distance at
most two, valid UTF-8 on `Utf8` queries and `PrefixedUtf8Pattern` suffixes,
and valid enum values), and borrows the query until return. Pass a
[BitmapCollector](#bitmapcollector) to write hits to borrowed words or
[CountCollector](#countcollector) to receive the number of matching rows.

#### SearchAsync

```cpp
[[nodiscard]] folly::coro::Task<Result<void>>
SearchAsync(InvertedQuery<Key> query, BitmapCollector collector) &;

[[nodiscard]] folly::coro::Task<Result<uint64_t>>
SearchAsync(InvertedQuery<Key> query, std::same_as<CountCollector> auto) &;
```

Returns a lazy task. It owns the descriptors and borrows the searcher,
key arrays, string data, offsets and any output words. The owning `unique_ptr`
can move. Await completion before destroying or reusing the searcher or
releasing the buffers.
The task checks host and inherited Folly cancellation before dispatch
and after successful execution. UTF-8 query validation also checks both
during long term lists and within large strings, even when the caller
provides only a coroutine token.

### InvertedQuery

[`avocet/inverted_index.h`](../include/avocet/inverted_index.h) · `InvertedQuery<Key>`

`InvertedIndex<Key>::Query` is a variant of the following predicates from
[`avocet/query.h`](../include/avocet/query.h). Only indexed keys can match.
All spans and string views borrow their inputs through query completion.

| Predicate | Key types | Meaning |
| --- | --- | --- |
| `In<Key>` | All | Match any value in `values`. |
| `Range<Key>` | All | Compare in key order. Missing bounds are unbounded. `RangeBound::inclusive` defaults to true. |
| `NumericRange` | Numeric | Compare `int64_t`, `uint64_t` or `double` bounds by numeric value. Signed zeros compare equal. NaN keys never match and a NaN bound matches nothing. |
| `Pattern` | `Bytes`, `Utf8` | Literal prefix, suffix or substring, SQL-like wildcard pattern, or RE2 substring match. |
| `PrefixedUtf8Pattern` | `Bytes` | Match an exact binary prefix and apply a UTF-8 pattern to the suffix. |
| `Fuzzy` | `Utf8` | Match any analyzed term within 0–2 Unicode scalar edits. Adjacent swaps cost one edit. |
| `Match` | `Utf8` | Require `minimum_should_match` analyzed clauses. Zero means one. Duplicate query clauses count separately. |
| `Phrase` | `Utf8` | Match analyzed `terms` at relative `offsets` within `slop`. Both spans must have equal length. Two or more terms require stored positions. |

### GetIndexFamily

[`avocet/config.h`](../include/avocet/config.h)

```cpp
[[nodiscard]] Result<IndexFamily>
GetIndexFamily(const Properties& metadata) noexcept;
```

Identifies the family without I/O. Returns `IndexFamily::Inverted`,
`CorruptData` for a missing or empty family, or `Unsupported` for an
unknown family. If the family is already known, call its estimator
directly. The estimator validates the remaining metadata.

## Storage interfaces

### WrittenIndex

[`avocet/index_file.h`](../include/avocet/index_file.h) · result of [WriteTo](#writeto)

| Field | Meaning |
| --- | --- |
| `bytes` | Bytes appended to the stream, including the footer and any authentication tags. |
| `encrypted` | Whether the supplied file key was used. |
| `metadata` | Owned properties for family dispatch and load estimation. Persist unchanged. |

The host records the file identity and any wrapped key separately. Keep
them bound to the same version as the properties.

### Directories

[`avocet/directory.h`](../include/avocet/directory.h) · `ReadDirectory`, `WriteDirectory`, `OutputFile`, `WrittenFile`, `WrittenDirectory`

The host binds a logical name to storage. A name is borrowed only during
the callback. Resolve it against the published set for one index version.
The host may pack several names into one object or give each a separate
stream. Keep physical paths and the choice of layout in the host.

- `ReadDirectory::OpenInput(name, context)` returns `Result<IndexFile>`.
  Look up a prepared handle locally. The stream provides concurrent
  positional reads and, for asynchronous open, asynchronous positional
  reads. It must retain its storage even after the directory is released.
- `WriteDirectory::CreateOutput(name, context)` returns `Result<OutputFile>`.
  Provide a fresh stream starting at offset zero. Reject duplicate names.
  Use one envelope mode for the set and a separate [file key](#filekey)
  for each encrypted file.
- `WriteDirectory::FinishOutput(name, context)` returns `Result<void>`.
  Avocet calls this once per completed file after recording its byte count.
  The borrow ends when the callback starts. The host may close the
  stream and free its buffers immediately or defer closing until commit.
  A failed callback fails the attempt. If writing stops before the callback,
  keep the stream alive until `WriteTo` returns and then discard it.
- `WrittenDirectory::files` lists the logical name, stored byte count and
  encryption flag of each file. `metadata` applies to the index as a whole.
  Close and commit all streams before publishing the complete set and
  properties together. On any failure discard the whole attempt.

Both public write overloads return `NotImplemented` after preflight,
before touching host outputs. The [directory tests](../tests/inverted/directory_test.cpp)
pass recording sinks directly to the writer implementation and use a test
reader for the resulting buffers. One test sink exercises the directory
callbacks with a single open stream at a time. Filenames and ranges are fixtures.
A public `WriteTo` to `Open` round trip requires the production codec.

### FileKey

[`avocet/index_file.h`](../include/avocet/index_file.h) · `FileKey`

```cpp
[[nodiscard]] static Result<std::shared_ptr<const FileKey>>
FromBytes(std::string_view bytes) noexcept;
```

Copies 16, 24 or 32 binary bytes from the host's key service. Other sizes
return `InvalidConfiguration`. Embedded zero bytes are valid. Clear the
original buffer after the call. A key handle is immutable and its storage
is cleared on destruction. Keep raw keys out of options, properties,
logs and file names.

The key applies to one published file. [AddRows](#addrows),
[Finish](#finish), [IntoIndex](#intoindex) and [EstimateResources](#estimateresources)
need no file key. Build scratch space and local caches require their own
protection. See [Milvus key handling](milvus.md#2-write-one-index-file).

### IndexFile

[`avocet/index_file.h`](../include/avocet/index_file.h) · `InvertedIndex<Key>::Source`

Construct `IndexFile{input}` for a plaintext file or `IndexFile{input, key}`
for an encrypted file. Select the mode from trusted publication state.
A missing or unexpected key returns `InvalidConfiguration`. Authentication
failure returns `CorruptData`. A failed read can leave partial results from
earlier reads. Discard the failed operation's output.

| Field | Contract |
| --- | --- |
| `input` | Shared immutable `milvus::InputStream` supporting concurrent `ReadAt` and, for asynchronous reads, `ReadAtAsync`. |
| `key` | Optional shared handle to a resolved [FileKey](#filekey). |
| `offset` | Start of this file in the stream, in bytes. Defaults to zero. |
| `length` | Size of the file in stored bytes. Defaults to the rest of the stream. |

Only set the bounds when the file occupies part of a larger object. The
stream and any backing buffers must remain readable and unchanged while
the index, its searchers or pending reads can still access them.
