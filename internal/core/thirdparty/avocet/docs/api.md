# Avocet API contracts

Start with the [text example](example.md) for a complete input and expected
matches. For a failed build, go to [recovery](#build-results-and-failures).

| Stage | Header | Successful result |
| --- | --- | --- |
| Create | [inverted_index.h](../include/avocet/inverted_index.h) | A move-only `InvertedIndexBuilder<Key>` |
| Append and finish | [index_builder.h](../include/avocet/index_builder.h) | `AddRows` appends a batch. `Finish` returns `BuildResult<Key>` by value. |
| Serialize or consume | [build_result.h](../include/avocet/build_result.h) | `WriteComponents` writes to host storage. `IntoIndex` returns `shared_ptr<Index<Key>>`. |
| Plan | [index.h](../include/avocet/index.h) | `Supports` checks a predicate. `CreateSearcher` returns request-local state. |
| Execute | [searcher.h](../include/avocet/searcher.h) | `Search` and `SearchAsync` write to a borrowed bitmap. |

## Namespaces

Use `avocet` for host-facing types. Backend authors use
`avocet::inverted` for registration, component sources and implementation
interfaces. Names in `detail` are private.

## Values and errors

A fallible host operation returns [`Result<T>`](../include/avocet/result.h).
Check the result before reading `*result` or `result->member`. On failure,
`result.error()` holds an owned [`Status`](../include/avocet/status.h).
Use `Code()` for the Avocet category and `Message()` for diagnostics.
`NativeCode()` retains the original backend code when available. A
successful `Result<void>` carries no payload. For `Result<bool>`, a successful
call can still return `false`. Inspect the contained value separately.

Backend hooks can throw. The host API converts failures during execution
into a status, including failures observed after a coroutine resumes.
Cancellation and allocation failure have distinct categories. Argument
construction and coroutine frame allocation can fail before execution.
A language binding must still catch exceptions at its ABI boundary and
keep result storage alive until its consumer releases it.

## Backend registration and selection

Call [`avocet::inverted::RegisterInvertedBackend<Key>`](../include/avocet/inverted/backend.h)
during initialization. The first lookup
freezes registration for that key type, even if the lookup fails. Avocet
rejects empty or duplicate IDs, null backends and late registrations.
Registrations last for the life of the process.

For example, a host that supplies a UTF-8 backend can register it once
under the name `text`. Use the same name in the build options.

```cpp
#include "avocet/inverted/backend.h"

avocet::Result<void>
RegisterText(
    std::shared_ptr<const avocet::inverted::InvertedBackend<avocet::Utf8>> backend) {
    return avocet::inverted::RegisterInvertedBackend<avocet::Utf8>(
        "text", std::move(backend));
}
```

Set `inverted_backend` in the build or load options to select a backend.
Omitting the option selects the ID `default`. The host must register that ID
if it wants to use it. Avocet never retries with another backend.

| Selection error | Code |
| --- | --- |
| Explicitly empty ID | `InvalidConfiguration` |
| Unregistered ID | `Unsupported` |
| Backend incompatible with the inspected component formats | `InvalidConfiguration` |

## Configuration

The three configuration types live in `avocet` and are shared across index
families. Pass one per operation. Each has typed fields and an
`options` map of [`avocet::Properties`](../include/avocet/properties.h).
Avocet forwards the map unchanged, including `index_type` if present.
The selected backend interprets and validates its own keys. Builders must
reject unsupported requirements such as token positions on numeric keys.

| Operation | Configuration | Typed fields |
| --- | --- | --- |
| Construct an `InvertedIndexBuilder<Key>` | `avocet::BuildConfig` | Row count, positions, row validity and build executor |
| Open an inverted index | `avocet::LoadConfig` | Host resources for reading the index |
| Call `CreateSearcher` | `avocet::SearchConfig` | Scratch memory limit, including retained capacity |

Search options apply to one searcher. They cannot change the backend chosen
at build or open. Backend selection alone does not determine warmup or eviction
policy.

Use `index.CreateSearcher(context)` for the defaults. To cap scratch at
64 MiB, call `index.CreateSearcher(context, {.max_scratch_bytes = 64u << 20})`.
A backend must enforce the limit or reject it at searcher creation.
The limit excludes the caller's output bitmap and shared cache storage.

## Build through the shared interfaces

Choose the family at creation. Pass the resulting builder by reference to
code that only needs [IndexBuilder<Key>](../include/avocet/index_builder.h).
This helper expects one batch containing all remaining rows. It returns
the index without serializing it.

```cpp
#include "avocet/index_builder.h"

template <avocet::ScalarKey Key>
avocet::Result<std::shared_ptr<avocet::Index<Key>>>
BuildBatch(avocet::IndexBuilder<Key>& builder,
           const arrow::Array& rows,
           milvus::OpContext* context) {
    auto added = builder.AddRows(rows, context);
    if (!added)
        return folly::makeUnexpected(std::move(added).error());
    auto built = std::move(builder).Finish(context);
    if (!built)
        return folly::makeUnexpected(std::move(built).error());
    return std::move(*built).IntoIndex(context);
}
```

To save the index, call `built->WriteComponents(writer, context)` before
`IntoIndex` and check the returned status. A storage helper can take
`const BuildResultBase&` for any key type. See [component I/O](#component-io).

For inverted metadata, use
`std::dynamic_pointer_cast<avocet::InvertedIndex<Key>>(index)` on the
returned shared pointer and check it before calling `TermCount()`.

## Arrow row input

`AddRows` appends one row per top-level Arrow element. Set
`BuildConfig::row_count` to the total across all batches, including null rows
and empty lists. Row IDs are consecutive. An empty batch adds no rows.

Each input row supplies zero or more scalar keys. Flatten deeper structures
before ingestion. If the host indexes individual elements as rows, it keeps
the mapping to parent rows and any parent validity separately.

| Key or row shape | Arrow input |
| --- | --- |
| `bool`, signed integers of 8, 16, 32 or 64 bits, `float`, `double` | Matching Boolean, integer or floating-point array |
| `avocet::Bytes` | Binary or LargeBinary, including embedded NUL bytes |
| `avocet::Utf8` | String or LargeString with valid UTF-8 |
| Multiple keys per row | List or LargeList of the corresponding scalar type |
| `avocet::Utf8` with `with_positions = true` | List or LargeList of Struct with fields `term` (String or LargeString) and `position` (UInt32), in that order |

**Nulls.** Null scalars and null lists produce no keys. Avocet skips null
elements in ordinary lists. In a valid positioned list, every token and both
fields must be non-null. Children beneath a null row may be null, but their
Arrow buffers must still be structurally valid.

**Positions.** Only `avocet::Utf8` supports `with_positions`. Analyze
documents and queries with the same settings. Preserve the analyzer's
positions, including gaps and duplicates. Both zero and `UINT32_MAX` are
valid positions. Replacing positions with byte offsets or token indices can
change phrase matches. Avocet performs no text normalization.

**Buffers.** All input buffers must be CPU-accessible, including validity
bits, offsets and nested fields. Avocet rejects a batch that exceeds the
remaining row count before scanning its contents.

**Slices and validation.** Pass slices with their original offsets. Before
dispatch, Avocet checks the array structure, key type and token shape. For
lists it checks the selected rows' offsets and fully validates the referenced
child range, including struct fields. Validation may scan UTF-8 bytes and
reports `InvalidParameter` for invalid input. The builder checks the total
row count. The backend enforces component constraints.

**Buffer lifetime.** Avocet borrows the array until `AddRows` returns. A
backend that needs the data later must retain the Arrow buffers or copy the
data. It cannot retain a reference to the caller's array object. Hosts can
feed columns from Arrow IPC record batches directly into `AddRows`.
Uncompressed, memory-mapped IPC may allow buffer reuse. Compressed input
requires decompression.

## Optional row validity

Set `BuildConfig::store_validity` to retain the top-level Arrow validity bits.
The default is `false`. A null list is invalid. An empty list and a valid list
containing only nulls are both valid, even though neither produces any keys.

```cpp
avocet::Result<bool>
FirstRowValid(const avocet::Index<int64_t>& index) {
    auto validity = index.Validity();
    if (!validity)
        return folly::makeUnexpected(avocet::Status(
            avocet::ErrorCode::Unsupported, "Row validity is unavailable"));
    return validity->IsValid(0);
}
```

`Validity()` returns a borrowed [ValidityView](../include/avocet/validity.h).
Keep the index alive while using the view. Absence means validity is unknown.
An enabled map exists even for an empty index or an all-valid column.

Use `RowCount()` and `IsValid(row)` for individual checks. For bulk operations,
`DenseBitmap()` returns an optional borrowed byte span in Arrow bit order.
The current encoding always provides this span. Check the optional before
accessing the bytes so callers can also handle other encodings.

Queries only match indexed keys. Saving validity does not change any result
mode or filter the caller's existing bitmap. The host applies null semantics
when negating predicates or composing results.

## Build results and failures

After a failed call, check `IsUsable()` on the builder or result. The error
code alone cannot tell you whether execution reached the backend. For
example, both cancellation before append and cancellation after a partial
append return `Cancelled`.

| Failure | State after failure | Recovery |
| --- | --- | --- |
| `AddRows` rejects the batch before dispatch | Builder usable | Correct the batch or context and retry it. |
| Backend append fails | Builder invalid | Create a builder and replay all batches, including earlier successes. |
| `Finish` detects missing rows | Builder usable | Append the remaining rows and retry, even when `store_validity` is off. |
| `Finish` or `IntoIndex` detects cancellation before dispatch | Input usable | Retry with a live context. |
| `Finish` or `IntoIndex` fails after dispatch | Input consumed | Rebuild from the original rows. |
| `WriteComponents` fails on a usable result | Result usable | Discard partial output and retry with fresh streams. |

`Finish` and `IntoIndex` consume their inputs on success. Reusing a consumed
object returns `Unexpected`. A consumed result reports zero memory usage.

## Search an open index

`Index<Key>` exposes the row count, query capabilities, optional row validity
and a factory for request-local searchers. `TermCount()` belongs to
`InvertedIndex<Key>`. A caller can share the same query code across index
implementations that support the required operation.

```cpp
#include "avocet/index.h"

avocet::Result<void>
KeepMatches(const avocet::Index<int64_t>& index,
            std::span<const int64_t> keys,
            avocet::BitmapView candidates,
            milvus::OpContext* context) {
    auto searcher = index.CreateSearcher(context);
    if (!searcher)
        return folly::makeUnexpected(std::move(searcher).error());
    return searcher->Search(
        avocet::In<int64_t>{keys},
        avocet::BitmapCollector{candidates, avocet::BitmapMode::Intersect});
}
```

[Query](../include/avocet/query.h) restricts the available operations by key
type. For example, `Phrase` is available only for `Utf8`.
[`BitmapCollector`](../include/avocet/collectors/bitmap.h) borrows the caller's
bitmap until completion. `Search` returns `Result<void>` and `SearchAsync`
returns `folly::coro::Task<Result<void>>`.

`Caps()` describes the open index. Use `Supports(query)` when choosing a
plan. A backend with phrase support can handle zero or one term without
positions. Two or more terms require positions. Capability checks do not
validate input buffers, offsets, cancellation or scratch budgets.

## Queries and cancellation

A searcher is move-only and pins its backend resources. Run one query at
a time per searcher. Keep the context
passed to `CreateSearcher` alive until the searcher is destroyed. Destruction
or move assignment releases request state before the retained index.

`Search` borrows the query and output bitmap for the duration of the call.
Bit zero of a word is its least significant bit. `BitmapMode::Overwrite`
replaces matches, `Intersect` keeps existing matches that also satisfy the
query, and `Union` adds new matches. Bits outside the output range are
preserved.

Concurrent queries need separate searchers. Each writer needs exclusive
access to every `uint64_t` word it touches, including partial words at either
end. For example, bit ranges `[0, 32)` and `[32, 64)` share one word. Use
separate words or synchronize access until each search completes.

The public API checks cancellation before dispatch. Both query entry points
check the searcher's context. Backends must also check cancellation during long
loops and I/O. A null context omits the host cancellation check. Discard
partial output after a failed or cancelled query.

### Asynchronous queries

`SearchAsync` returns a lazy Folly task. Call it on a named searcher and await
the task before moving, destroying or reusing that searcher.

```cpp
folly::coro::Task<avocet::Result<void>>
FindAsync(avocet::Searcher<int64_t>& searcher,
          std::span<const int64_t> keys,
          avocet::BitmapView output) {
    co_return co_await searcher.SearchAsync(
        avocet::In<int64_t>{keys}, avocet::BitmapCollector{output});
}
```

The task owns the query and collector descriptors. Keep the underlying key
arrays, string data and bitmap storage alive until completion. The same
word-level access rules apply while the task is suspended. The task checks
both the searcher's context and the inherited Folly cancellation token.

By default, `SearcherImpl::SearchAsync` calls `Search` inline. Backends that
perform asynchronous I/O can override this hook.

## Component I/O

**Writing.** The synchronous [`ComponentWriter`](../include/avocet/component.h)
receives a borrowed name and producer. Inverted indexes emit `validity`
(if stored), `positions` (if present), `postings`, `dictionary` and
`index_directory`, in that order. For each component, open an unpublished
entry, call the producer exactly once, close the entry and record its
metadata. Neither the producer nor the borrowed output may escape the
callback. Throw on a write or close failure. Publish only after every write
succeeds. On failure, discard partial outputs and retry with fresh ones.

**Reading.** `IndexSource` holds the input streams. For each component,
supply its plaintext offset relative to the stream, its length and its CRC-32C.
Include positions exactly when the index declares them. Streams must support
concurrent reads and stay valid while reads are in flight. Asynchronous reads
require an implementation of `ReadAtAsync`.

When storing validity, handle `"validity"` in the writer.
Record its presence in the host container and pass the entry as
`IndexSource::validity` on reopen. The backend directory stays unchanged.
Omitting the entry leaves `Validity()` empty, as for legacy indexes.
The component contains a versioned 8-byte tag, a little-endian 64-bit row
count and one bit per row, rounded up to whole bytes.

## Inspect and open a saved index

**Availability.** This revision stops at inspection with `NotImplemented`.
An invalid backend selection or cancellation can fail earlier. Use
`IntoIndex` to search a newly built index.

The [open API](../include/avocet/open_index.h) defines two paths for a
future reader. Pass an immutable `inverted::IndexSource` directly to
`OpenIndex<Key>`, or call `InspectIndex` first to check metadata against
a resource limit. A successful inspection owns the streams. `Info()`
borrows metadata until the inspection moves or is destroyed. Opening
consumes the inspection even on failure.

The async variants own their inputs and borrow the context through
completion. `OpenInvertedIndex<Key>` accepts a source and preserves
access to inverted metadata such as `TermCount()`.
