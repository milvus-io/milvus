# Avocet C++ API reference

Declarations are in `avocet` unless qualified. Each type links to its
public header. For complete programs and adapters, see the
[integer example](example.md) and [Milvus integration](milvus.md).

| Interface | Types and functions |
| --- | --- |
| [Common types](#common-types) | [ScalarKey](#scalarkey), [Result](#result), [Status](#status), [Properties](#properties) |
| [Configuration](#configuration) | [BuildConfig](#buildconfig), [LoadConfig](#loadconfig), [SearchConfig](#searchconfig) |
| [Index construction](#index-construction) | [IndexBuilder](#indexbuilder), [BuildResultBase](#buildresultbase), [BuildResult](#buildresult), [failure recovery](#failure-recovery) |
| [Index access](#index-access) | [Index](#index), [ValidityView](#validityview), [Searcher](#searcher), [Query](#query), [BitmapCollector](#bitmapcollector), [CountCollector](#countcollector) |
| [Inverted index](#inverted-index) | [InvertedIndexBuilder](#invertedindexbuilder), [InvertedIndex](#invertedindex), [InvertedSearcher](#invertedsearcher), [GetIndexFamily](#getindexfamily), [EstimateResources](#estimateresources), [Open](#open) |
| [Storage interfaces](#storage-interfaces) | [WriteTo](#writeto), [WrittenIndex](#writtenindex), [FileKey](#filekey), [IndexFile](#indexfile) |
| [Multi-file adapters](#multi-file-adapters) | [WriteFiles](#writefiles), [GetFileMetadata](#getfilemetadata), [FileRange](#filerange), [OpenFiles](#openfiles) |

**Availability.** This framework revision has a test backend only.
[WriteTo](#writeto) and [Open](#open) return `NotImplemented` at the file
codec. [OpenFiles](#openfiles) stops at the directory decoder.
[IntoIndex](#intoindex) uses a completed build directly.

## Which headers do I need?

For the [integer example](example.md), link `avocet::avocet` and include
`avocet/inverted_index.h`. This covers building, writing one file, opening
it and querying the index. The other headers let a caller depend on a
smaller part of the API or request an additional operation.

| Task | Include |
| --- | --- |
| Build or open an inverted index | [`avocet/inverted_index.h`](../include/avocet/inverted_index.h) |
| Share a builder, result, index or searcher across families | [`avocet/index.h`](../include/avocet/index.h) |
| Describe a query, bitmap or count | [`avocet/query.h`](../include/avocet/query.h) |
| Supply build, load or search options | [`avocet/config.h`](../include/avocet/config.h) |
| Supply a file, byte range or key | [`avocet/index_file.h`](../include/avocet/index_file.h) |
| Check a result or status | [`avocet/result.h`](../include/avocet/result.h) |

[Multi-file adapters](#multi-file-adapters) link `avocet::extensions` and include
[`avocet/inverted/multi_file.h`](../extensions/include/avocet/inverted/multi_file.h).
[Backend authors](../../../../../docs/design-docs/design_docs/20261106-scalar-index-library.md#inverted-backend-extensions)
link `avocet::extensions` for the registry and component implementations.

## Common types

### ScalarKey

[`avocet/query.h`](../include/avocet/query.h) · `ScalarKey<Key>`

The key type determines the [Arrow input](#addrows) and the available
[query alternatives](#query). `KeyValue<Key>` is the type of a query value.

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

### BuildConfig

[`avocet/config.h`](../include/avocet/config.h) · Used by [Create](#create)

| Field | Contract |
| --- | --- |
| `row_count` | Set the exact total across batches, including nulls and empty lists. |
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

### IndexBuilder

[`avocet/index.h`](../include/avocet/index.h) · `IndexBuilder<Key>`

Sequential build interface. [InvertedIndexBuilder](#invertedindexbuilder)
implements it. `bool IsUsable() const noexcept` reports whether the builder
still owns its build state.

#### AddRows

```cpp
[[nodiscard]] virtual Result<void>
AddRows(const arrow::Array& rows, milvus::OpContext* context) noexcept = 0;
```

Borrows `rows` until return. Appends one consecutive row ID per top-level
element. An empty batch advances the count by zero. The inverted builder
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
before scanning the batch and can scan UTF-8 bytes in the selected range.

**Failure.** Invalid batch shape, key type or excess rows return
`InvalidParameter` before append. Correct and retry the batch. An error
during backend append invalidates the builder. Replay all batches on a
new builder.

#### Finish

```cpp
[[nodiscard]] virtual Result<std::unique_ptr<BuildResult<Key>>>
Finish(milvus::OpContext* context) && noexcept = 0;
```

Call `std::move(*builder).Finish(context)` after appending exactly
`row_count` rows. Returns exclusive ownership of a [BuildResult](#buildresult).

**Builder state.** Missing rows (`InvalidParameter`) and cancellation
before dispatch leave the builder usable. Append any missing rows or
retry with a live context. Dispatch consumes the builder even if
finalization fails. Check `IsUsable()` after failure.

### BuildResultBase

[`avocet/index.h`](../include/avocet/index.h) · `BuildResultBase`

Storage code can accept `const BuildResultBase&` for any family or key.

| Member | Result |
| --- | --- |
| `bool IsUsable() const noexcept` | Whether the result still owns the completed build. |
| `size_t MemoryUsage() const noexcept` | Memory held in bytes, including validity. Zero after consumption. |

#### WriteTo

```cpp
[[nodiscard]] virtual Result<WrittenIndex>
WriteTo(milvus::OutputStream& output,
        milvus::OpContext* context,
        const FileKey* key = nullptr) const noexcept = 0;
```

Writes one complete file at the current output position. The call borrows
the stream, context and [file key](#filekey) until it returns. Omit the key
for plaintext. When encryption is required, fail the operation if key
resolution fails. Never retry with a null key.

On success, commit the stream and publish the [returned metadata](#writtenindex)
with the same immutable file. Avocet leaves closing and publication to the
caller. If writing, metadata collection or closing fails, discard all output
and retry on a fresh stream. The result remains usable. Serialize one
attempt at a time and wait for it to return before calling [IntoIndex](#intoindex).

### BuildResult

[`avocet/index.h`](../include/avocet/index.h) · `BuildResult<Key>` derives from [BuildResultBase](#buildresultbase)

#### IntoIndex

```cpp
[[nodiscard]] virtual Result<std::shared_ptr<Index<Key>>>
IntoIndex(milvus::OpContext* context) && noexcept = 0;
```

Call `std::move(*result).IntoIndex(context)` for immediate search without
serialization. Returns a shared [Index](#index). Cancellation before
dispatch preserves the result. Dispatch consumes it even on failure.

#### Failure recovery

Check `IsUsable()` on the object that received the call. For example,
`Cancelled` can occur before append or after a partial append.

| Failed operation | Usable | Consumed or invalid |
| --- | --- | --- |
| `AddRows` | Correct and retry this batch. | Replay all batches on a new builder. |
| `Finish` | Supply missing rows or a live context and retry. | Rebuild from the original rows. |
| `WriteTo`, [WriteFiles](#writefiles) | Discard partial output and retry with new streams. | A write never consumes a usable result. |
| `IntoIndex` | Retry with a live context. | Rebuild or open a previously saved copy. |

`std::move(*builder)` and `std::move(*result)` select the consuming overload
on the object. The owning pointer stays valid. Use it to check `IsUsable()`
on failure. Reusing a consumed object returns `Unexpected`. Moving the
`unique_ptr` itself leaves the source pointer empty.

## Index access

### Index

[`avocet/index.h`](../include/avocet/index.h) · `Index<Key>`

Immutable interface shared by concurrent requests. Each family supplies
its own loader. [InvertedIndex](#invertedindex) implements this interface.

| Member | Result |
| --- | --- |
| `int64_t Count() const noexcept` | Input rows, including rows with no indexed keys. |
| `SearchCapabilities Caps() const noexcept` | Supported predicate families and availability of positions. |
| `bool Supports(const Query<Key>& query) const noexcept` | Whether capabilities allow this predicate. A multi-term phrase also needs positions. |
| `std::optional<ValidityView> Validity() const noexcept` | Borrowed [validity](#validityview). Absence means validity is unknown. |

Use `Supports` for planning. It skips input validation, cancellation
checks and scratch accounting.

#### CreateSearcher

```cpp
[[nodiscard]] virtual Result<std::unique_ptr<Searcher<Key>>>
CreateSearcher(milvus::OpContext* context,
               const SearchConfig& config = {}) const noexcept = 0;
```

Returns exclusive ownership of a [Searcher](#searcher) for one request. Keep
`context` alive until the searcher is destroyed. Create separate
searchers for concurrent requests.

Creation fails if the backend cannot enforce a finite
[scratch limit](#searchconfig).

### ValidityView

[`avocet/index.h`](../include/avocet/index.h) · `ValidityView`

Keep the index alive while using the view or its bitmap. A stored map
covers even empty and all-valid columns. The host applies null semantics
when negating or combining predicates.

| Member | Result |
| --- | --- |
| `uint64_t RowCount() const noexcept` | Number of top-level rows. |
| `Result<bool> IsValid(uint64_t row) const noexcept` | Validity bit, or `InvalidParameter` for an out-of-bounds row. |
| `std::span<const uint8_t> DenseBitmap() const noexcept` | Borrowed bytes in Arrow bit order, low bit first. An empty index has zero bytes. |

### Searcher

[`avocet/index.h`](../include/avocet/index.h) · `Searcher<Key>`

Run one query at a time. Both methods use the context passed to
[CreateSearcher](#createsearcher). Discard partial output after failure
or cancellation.

An [InvertedSearcher](#invertedsearcher) keeps the index alive. You can
release the caller's index pointer after creating a searcher. Keep an
index owner alive for any borrowed [validity view](#validityview).

#### Search

```cpp
[[nodiscard]] Result<void>
Search(const Query<Key>& query, BitmapCollector collector) noexcept;

[[nodiscard]] Result<uint64_t>
Search(const Query<Key>& query, std::same_as<CountCollector> auto) noexcept;
```

Checks host cancellation and borrows the query until return. Pass a
[BitmapCollector](#bitmapcollector) to write hits to borrowed words or
[CountCollector](#countcollector) to receive the number of matching rows.

#### SearchAsync

```cpp
[[nodiscard]] folly::coro::Task<Result<void>>
SearchAsync(Query<Key> query, BitmapCollector collector) &;

[[nodiscard]] folly::coro::Task<Result<uint64_t>>
SearchAsync(Query<Key> query, std::same_as<CountCollector> auto) &;
```

Returns a lazy task. It owns the descriptors and borrows the searcher,
key arrays, string data, offsets and any output words. The owning `unique_ptr`
can move. Await completion before destroying or reusing the searcher or
releasing the buffers.
The task checks host and inherited Folly cancellation before dispatch
and after successful execution.

### Query

[`avocet/query.h`](../include/avocet/query.h) · `Query<Key>`

A variant of the following predicates. Only indexed keys can match.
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

### BitmapCollector

[`avocet/query.h`](../include/avocet/query.h) · `BitmapCollector` and `BitmapView`

`BitmapCollector::output` is a `BitmapView{words, bit_count, bit_offset}`.
Provide one bit per row, starting at `bit_offset` (default zero) in aligned
`uint64_t` words. Bit zero is the low bit. Outside bits are preserved.

| `BitmapMode` | New value of each output bit |
| --- | --- |
| `Overwrite` (default) | Match |
| `Intersect` | Previous bit AND match |
| `Union` | Previous bit OR match |

Give the writer exclusive access to every touched word through completion.
Even disjoint ranges such as `[0, 32)` and `[32, 64)` share a word.

### CountCollector

[`avocet/query.h`](../include/avocet/query.h) · `CountCollector`

Pass `CountCollector{}` to [Search](#search) or [SearchAsync](#searchasync)
to return a `uint64_t` without supplying a bitmap. The explicit tag
selects counting. Bare `{}` still selects `BitmapCollector{}`.

The count equals the number of set bits for the same predicate in
`BitmapMode::Overwrite`.
Each matching row contributes one, even if multiple values or repeated
terms match. An empty result returns zero. `Index::Count()` reports the
total input rows, including rows without keys.

A backend without a count hook returns `Unsupported`.
A failed or cancelled call returns an error with no count.

## Inverted index

### Backend selection

A backend ID names a compatible combination of dictionary, postings and
optional positions. Avocet resolves the layout inside the file.

`BuildConfig::options` and `LoadConfig::options` accept `"inverted_backend"`.
Omitting the key selects `"default"`. Selection is exact. An unavailable
ID returns `Unsupported`. An empty ID or incompatible component formats
return `InvalidConfiguration`. Other options, including `index_type`,
pass through unchanged.

### InvertedIndexBuilder

[`avocet/inverted_index.h`](../include/avocet/inverted_index.h) · `InvertedIndexBuilder<Key>` derives from [IndexBuilder](#indexbuilder)

#### Create

```cpp
[[nodiscard]] static Result<std::unique_ptr<InvertedIndexBuilder>>
Create(const BuildConfig& config) noexcept;
```

Borrows [BuildConfig](#buildconfig) for construction and returns an
exclusively owned builder. Requesting positions for a key other than `Utf8`
returns `InvalidParameter`. See [AddRows](#addrows) for the accepted
input and [Finish](#finish) for ownership transfer.

### InvertedSearcher

[`avocet/inverted_index.h`](../include/avocet/inverted_index.h) · `InvertedSearcher<Key>` derives from [Searcher](#searcher)

[CreateSearcher](#createsearcher) returns this object through the common
`Searcher<Key>` interface. It retains a shared reference to the inverted
index through destruction of its request state.

### InvertedIndex

[`avocet/inverted_index.h`](../include/avocet/inverted_index.h) · `InvertedIndex<Key>` derives from [Index](#index)

The associated types `Builder`, `BuildResult`, `Searcher` and `Source` name
[InvertedIndexBuilder](#invertedindexbuilder),
[BuildResult](#buildresult),
[InvertedSearcher](#invertedsearcher) and [IndexFile](#indexfile).
Family implementations can check their declarations with
[`IndexContract` and `LoadableIndex`](../include/avocet/index.h).

| Member | Purpose |
| --- | --- |
| [`EstimateResources`](#estimateresources) | Estimate a load from saved metadata. |
| [`Open` and `OpenAsync`](#open) | Open one [IndexFile](#indexfile). |
| `uint64_t TermCount() const noexcept` | Number of distinct dictionary terms. |
| [`Count`, `Caps`, `Supports`, `Validity`](#index) | Access the common row and query interface. |
| [`CreateSearcher`](#createsearcher) | Create a request for [Search](#search) or [SearchAsync](#searchasync). |

#### EstimateResources

```cpp
[[nodiscard]] static Result<LoadingResourceUsage>
EstimateResources(const Properties& metadata,
                  const LoadConfig& config) noexcept;
```

Estimates a load from [WrittenIndex::metadata](#writtenindex) without
opening a stream, resolving a key or reserving resources. A multi-file
adapter passes the result of [GetFileMetadata](#getfilemetadata).
Use the same artifact and configuration for [Open](#open) or
[OpenFiles](#openfiles). The estimate includes stored validity. Opening
still checks the stored data.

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

Pass an [IndexFile](#indexfile). Avocet selects the configured backend before
reading the source. It checks the directory, component extents and format
compatibility before opening the backend. On success the index is ready for
`TermCount()` and [CreateSearcher](#createsearcher).

The asynchronous task owns its source and configuration. Keep `context` and
the stream's backing data alive through completion.

**Availability.** After cancellation and backend selection checks, the
[file reader](../src/inverted/index_file.cpp) returns `NotImplemented`
in this revision.

To share the open index with family-independent code, convert the returned
`std::shared_ptr<InvertedIndex<Key>>` to `std::shared_ptr<Index<Key>>`.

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

## Multi-file adapters

Link `avocet::extensions` and include
[`avocet/inverted/multi_file.h`](../extensions/include/avocet/inverted/multi_file.h).
The declarations below belong to `avocet::inverted`. The
[adapter](example.md#one-file-per-component) maps logical names to files.
Avocet decides which files to request and validates their layout.
Use [WriteTo](#writeto) and [Open](#open) for a single file.

### WriteFiles

```cpp
using FileProducer = std::function<void(milvus::OutputStream&)>;
using FileWriter = std::function<void(std::string_view name, const FileProducer&)>;

template <ScalarKey Key>
[[nodiscard]] Result<void>
WriteFiles(const BuildResult<Key>& built,
           const FileWriter& write,
           milvus::OpContext* context) noexcept;
```

For each logical name, open an unpublished stream, invoke the producer
synchronously exactly once and close the stream. Neither the name nor
the producer may escape the callback. Record the length and CRC-32C of
each plaintext range. Throw on write or close failure. The adapter
controls file locations and any encryption outside Avocet.

An empty writer returns `InvalidParameter`. A build from a different family
returns `Unsupported`. The build remains usable after a write. Discard
partial output on failure and retry with fresh streams. Serialize one
attempt at a time, before [IntoIndex](#intoindex).

### GetFileMetadata

```cpp
template <ScalarKey Key>
[[nodiscard]] Result<Properties>
GetFileMetadata(const BuildResult<Key>& built) noexcept;
```

Call after [WriteFiles](#writefiles), when the final sizes are known.
Publish the properties and file references together. Pass the saved
properties to [EstimateResources](#estimateresources) before opening.
A backend without metadata support or a different index family returns
`Unsupported`. For a single file use [WrittenIndex::metadata](#writtenindex).

### FileRange

| Field | Contract |
| --- | --- |
| `input` | Shared `milvus::InputStream` supporting concurrent reads. Implement `ReadAtAsync` for asynchronous reads. |
| `offset` | Plaintext byte offset relative to the stream. |
| `length` | Plaintext size in bytes. |
| `crc32c` | CRC-32C of the plaintext range. |

Several ranges may share a stream. Keep any borrowed buffers alive and
immutable while the index, its searchers or outstanding reads can use them.

### OpenFiles

```cpp
using FileReader = std::function<std::optional<FileRange>(std::string_view name)>;

template <ScalarKey Key>
[[nodiscard]] Result<std::shared_ptr<InvertedIndex<Key>>>
OpenFiles(const FileReader& read,
          const LoadConfig& config,
          milvus::OpContext* context) noexcept;

template <ScalarKey Key>
[[nodiscard]] folly::coro::Task<Result<std::shared_ptr<InvertedIndex<Key>>>>
OpenFilesAsync(FileReader read, LoadConfig config, milvus::OpContext* context);
```

Return the recorded [range](#filerange) for each requested name in one
immutable build. Return `std::nullopt` for a name absent from the catalog.
Throw on lookup failures. Use `milvus::SegcoreError` to preserve the native
error code. The asynchronous task owns the callback and configuration.
Name lookup runs synchronously when the task starts. Keep `context` and
borrowed callback state alive until completion.

| Logical name | Required when |
| --- | --- |
| `index_directory`, `dictionary`, `postings` | Always. |
| `positions` | Exactly when the directory declares positions, even for an empty index. |
| `validity` | To restore saved row validity. Omitting it leaves `Validity()` empty. |

An empty reader returns `InvalidParameter`. An absent required range
returns `CorruptData`. Both entry points share the directory and backend
compatibility checks of [Open](#open).

**Availability.** This revision stops at the directory decoder and returns
`NotImplemented` for a complete set of files.
