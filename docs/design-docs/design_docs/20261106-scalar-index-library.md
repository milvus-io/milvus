# Avocet scalar index library

Milvus needs to build a scalar index once, optionally persist it, and share
it across queries. Avocet gives C++20 callers a common way to own indexes
and collect matching row IDs. Each family chooses its query type and
defines how to evaluate it.

**Scope.** This change defines the interfaces and the inverted backend
registry. The [recording backend](../../../internal/core/thirdparty/avocet/tests/inverted/recording_backend.h)
exercises dispatch, ownership and failure recovery. The file codec, directory
decoder, production backends and Milvus integration follow separately.
Existing Milvus index selection and Tantivy readers are unchanged.

## Index families and backend selection

The host chooses a family through its writer factory or `Open` function. Within
the inverted family, `inverted_backend` selects a registered implementation
for the key type. Avocet has no registry of index families.

```text
Index
└── InvertedIndex<Key>
    └── backend index

IndexWriter
└── InvertedIndexWriter<Key>
    └── Impl (builder or finished payload, optional validity)

InvertedSearcher<Key>
└── backend searcher
```

The public API lives in `avocet`. Shared
implementation helpers live in `avocet::internal`, and each index family
keeps its implementation in its own namespace. The inverted writer owns
the backend's row encoder until `Finish` and the encoded components
afterwards. The writer tracks row validity with `internal::RowValidity`.

The library handles [backend registration](#internal-inverted-backends).
A caller selects an available implementation by ID. Within the inverted
family, dictionary entries reference postings, which may reference
positions. Avocet checks the selected backend can read them together.

The host supplies a single stream or a
[directory of named streams](../../../internal/core/thirdparty/avocet/include/avocet/directory.h).
Avocet owns the logical file contents,
range planning, checksums and optional block encryption. The backend ID
selects a compatible combination of readers and writers.

## From rows to matches

```text
Arrow batches
      │ AddRows
      ▼
InvertedIndexWriter<Key>
      │ Finish
      ▼
Finished writer ────────────── IntoIndex ──────┐
      │ WriteTo                                │
      ▼                                        ▼
files + properties ─────────── Open ───► shared InvertedIndex<Key>
                                               │ CreateSearcher
                                               ▼
                                      request-local InvertedSearcher<Key>
                                               │ Search
                                               ▼
                                      caller bitmap or hit count
```

### Who creates the writer?

The host resolves the family and key type. For an inverted index over
64-bit integers it calls `InvertedIndex<int64_t>::Writer::Create(config)`.
The returned `unique_ptr` owns the writer. Shared code can borrow it
as an `IndexWriter&` for batch input and storage. The typed writer
returns the same index type as the family's `Open` function.

If the host receives a family name at runtime, it dispatches to the
corresponding writer factory or `Open` function. For example, an n-gram adapter can pass
`index_type=NGRAM` through to an inverted writer. Only `inverted_backend`
selects the backend within that family.

### How do I get a searchable index?

- **After building**, `std::move(*writer).IntoIndex(ctx)` transfers the
  completed build to a shared `InvertedIndex<Key>` without a file round trip.
- **From published data**, `InvertedIndex<Key>::Open(source, config, ctx)`
  returns a shared `InvertedIndex<Key>`. Use `OpenAsync` to await the read.
  Both accept an `IndexFile` or a shared `ReadDirectory` and check formats before
  dispatching to the backend.

Opening belongs to the family. Another family, such as a sorted index,
can take a different source and validate a different layout. A host
can use `std::vector<std::shared_ptr<avocet::Index>>` to own a mix of
families and keys. Keep the typed handle for queries. When retrieving a
base pointer, check the type once at the dispatch boundary, for example
with `std::dynamic_pointer_cast<InvertedIndex<Utf8>>`.

In this revision `WriteTo` and `Open` report `NotImplemented` at the storage
boundary. The [directory tests](../../../internal/core/thirdparty/avocet/tests/inverted/directory_test.cpp)
feed the writer's components directly to recording sinks and use a test reader
to open the resulting buffers. The public write path still needs a codec.

### Who owns the completed build?

`writer->Finish(ctx)` returns `Result<void>`. On success the writer releases
the backend encoder and keeps the finished payload. A storage worker can
borrow `const IndexWriter&` and call `WriteTo` without knowing the key
type. If a write fails, discard its output and retry on a fresh stream
or directory without analyzing or encoding the input rows again.

A caller can also consume the finished writer with `IntoIndex` for immediate
search. If both operations are needed, complete the writes first.

### Why separate an index from a searcher?

Requests share an immutable index. Each searcher binds one request's
context, scratch budget and backend state. A searcher retains the resources
needed to finish a query even if the host releases its index handle.
Concurrent requests use separate searchers. The host still owns the query
buffers and the output bitmap.

An open inverted index is the read handle. `CreateSearcher` returns a
`unique_ptr<InvertedSearcher<Key>>` that pins the index until request
state has been destroyed. Shared helpers check cancellation and bitmap
bounds and translate exceptions into `Status`, including failures after
suspension.

Choose a collector for each call. `BitmapCollector` writes row IDs into
caller-owned words. `CountCollector{}` returns the number of distinct
matching rows without exposing an output buffer. Both use the same
predicate semantics. The host needs the bitmap if it must combine the
hits with another filter or a visibility mask.

## Inheritance and ownership

The [family header](../../../internal/core/thirdparty/avocet/include/avocet/inverted_index.h)
associates the following names with `InvertedIndex<Key>`.

| Name | Type | Lifetime |
| --- | --- | --- |
| `Writer` | `InvertedIndexWriter<Key>` | Exclusive, through writes and optional `IntoIndex` |
| `Searcher` | `InvertedSearcher<Key>` | Exclusive to a request, pins the index |
| `Query` | `InvertedQuery<Key>` | Predicate buffers borrowed through completion |
| `Source` | `IndexFile` | Moved into open |
| `DirectorySource` | `std::shared_ptr<const ReadDirectory>` | Retained through open |

The [C++20 contracts](../../../internal/core/thirdparty/avocet/include/avocet/index.h)
are checked for every supported key. `IndexContract<I>` checks the
writer factory with `I::Writer::Config`, the rvalue-only `IntoIndex` returning
`Result<std::shared_ptr<I>>`, the searcher factory, both
search methods with `I::Query` and each collector, and lvalue-only
`SearchAsync` invocation. `LoadableIndex<I>` separately checks
`EstimateResources`, `Open` and `OpenAsync`. Both open methods take
the family's source and return a shared `I`. The [application tests](../../../internal/core/thirdparty/avocet/tests/index_contract_test.cpp)
call both methods to catch missing definitions at link time.

The inverted writer uses `InvertedBuildConfig`. A different family can
supply its own configuration without accepting token position settings.

### Why does the family choose the query?

An inverted index over UTF-8 accepts analyzed terms and positions.
A text index over the same strings could accept raw text and an analyzer
name. Keeping the query on the family lets a compiler reject a raw text
query passed to an inverted searcher. The [contract tests](../../../internal/core/thirdparty/avocet/tests/index_contract_test.cpp)
use a second family with these signatures only. Tokenization still
belongs to the host in this revision.

The open inverted index exposes `Count()`, `Validity()` and `Caps()`.
Its `Supports(query)` checks artifact-specific requirements, such as
stored positions for a multi-term phrase. The base `Index` has no query
or row interface.

## Internal inverted backends

Applications link `avocet::avocet` and use the
[family API](../../../internal/core/thirdparty/avocet/docs/api.md#which-headers-do-i-need)
to build, open and query an inverted index. The `inverted_backend` option
selects an implementation provided by the library. Applications cannot add
implementations through the public API.

### Component ownership

An index family chooses its component IDs and the combinations that make
a valid index. Shared encoders work with a stream and the values to encode.
The storage helpers only see bytes.

| Layer | Read | Write |
| --- | --- | --- |
| `avocet::inverted` | `Components` maps named slots to sources. | The writer selects a `ComponentKind` for each payload. |
| [`avocet::internal`](../../../internal/core/thirdparty/avocet/include/internal/avocet/component.h) | `ComponentSource` pairs a plaintext range with its CRC32C. | `ComponentSink<Kind>` supplies the selected stream to a `ComponentProducer`. |
| `avocet::internal::storage` | [`FileRange`](../../../internal/core/thirdparty/avocet/include/internal/avocet/storage/file_range.h) retains the stream, offset and exact byte length. | [`WriteBytes`](../../../internal/core/thirdparty/avocet/include/internal/avocet/storage/write_bytes.h) writes a span to a borrowed stream. |

A reader already has its source, so it needs no component ID. On write,
`WriteComponent` passes the ID to the sink and [checks](../../../internal/core/thirdparty/avocet/src/component.cpp)
that it invoked the producer exactly once. The sink must invoke the producer
synchronously. The producer finishes writing before it returns and leaves
the stream open. `WriteBytes` writes up to 64 KiB at a time, retries positive
short writes and checks cancellation between writes and at completion.

The [inverted layout](../../../internal/core/thirdparty/avocet/include/internal/avocet/inverted/component.h)
requires a directory, dictionary and postings. Positions and row validity
are optional. A present source can have a zero-length range. The public
`IndexFile` also permits an omitted length, which selects the rest of the
stream. The file codec is still pending.

The inverted family decides whether to emit validity and selects
`ComponentKind::Validity`. The [validity encoder](../../../internal/core/thirdparty/avocet/src/validity.cpp)
takes a stream, a `ValidityView` and a request context. Another family
can use its own component ID with the same encoder if it stores one
Arrow validity bit per row, in row order. The encoder writes a version
tag, a little-endian row count and the bitmap with zero padding.

The family composes these sources without a common `Component` base.
A dictionary needs term lookup and postings need iteration. A backend
can give each format its own reader while sharing the byte range and
[write protocol](../../../internal/core/thirdparty/avocet/tests/internal/component_sink_test.cpp).
Adding a component means assigning a stable kind, specifying when its
range is present and defining how readers handle files that omit it.
For example, the positions format distinguishes an empty positions
component from an index built without positions.

### Backend lifecycle

In-tree implementations provide an [`inverted::Backend<Key>`](../../../internal/core/thirdparty/avocet/include/internal/avocet/inverted/backend.h).
The application archive contains backend lookup. Only in-tree backends and
tests link the [registration implementation](../../../internal/core/thirdparty/avocet/src/inverted/backend_registration.cpp).
They call `inverted::RegisterBackend<Key>` during initialization.
The first lookup for a key type freezes its registry, even on a miss.
Empty or duplicate IDs, null implementations and late registrations fail.
The registry retains registered backends for the lifetime of the process.
A backend must release request resources when the request finishes, since
its destructor will not run at process exit.

`CreateBuilder` returns an internal row encoder. The [inverted writer](../../../internal/core/thirdparty/avocet/src/inverted/writer.h)
validates batches and owns the optional row bitmap. It retains the bitmap
across `Finish` and serialization retries, then checks the row count when
transferring the bitmap to the index. `Open` accepts the same family formats.

| Family SPI class | Backend hooks |
| --- | --- |
| `inverted::Builder` | `AddRows` appends validated rows. `Finish` produces the encoded components. |
| [`inverted::BuildResult`](../../../internal/core/thirdparty/avocet/include/internal/avocet/inverted/backend.h) | `PayloadBytes` reports memory use. `WritePayload` emits the components and `Describe` supplies their metadata. `OpenBuilt` transfers the payload to a `BackendIndex`. |
| `inverted::BackendIndex` | `Count`, `TermCount` and `Caps` describe the artifact. `CreateSearcher` binds request state. |
| `inverted::Searcher` | `DoSearch` runs a query. `DoCount` returns the number of matching rows. Override `DoSearchAsync` and `DoCountAsync` for reads that suspend. |

The public `InvertedIndexWriter`, `InvertedIndex` and `InvertedSearcher`
classes are `final`. Each owns an opaque `Impl` so backend hooks stay out
of the SDK header. `Open` and `OpenAsync` extract and decode the family-owned
validity component before dispatching the remaining component sources to the
backend.

The default count hook returns `Unsupported`. The asynchronous hooks call
their synchronous counterparts unless the backend overrides them.
Backends check the combination of format IDs and versions in
`inverted::IndexInfo` and report serialized sizes in `inverted::ComponentStats`.
Only `Utf8` supports positions. The position format must match the requested
`with_positions` mode even when the component contains zero bytes. The family
checks the key type before asking a backend to accept the formats during
estimation and open.

Implement `Describe` on the result to persist the index. To support admission
from the returned metadata, implement `EstimateResources` on the backend. The
[recording backend](../../../internal/core/thirdparty/avocet/tests/inverted/recording_backend.h)
implements these hooks. Its [writer tests](../../../internal/core/thirdparty/avocet/tests/inverted/writer_test.cpp)
inject failures at append, finish, serialization and transfer.

## Responsibility boundaries

| Layer | Decisions |
| --- | --- |
| Host | Analyze text, map nested values to rows, apply NULL semantics, publish storage entries and combine predicates. |
| Avocet public API | Validate Arrow batches and row counts, enforce ownership transfers and translate execution failures into `Status`. |
| Inverted backend | Choose compatible dictionary, posting and position formats, enforce resource limits and execute supported queries. |

Two examples illustrate the boundary.

- A null list and an empty list both contribute one row and zero keys.
  With `store_validity` enabled, the host can distinguish them when
  negating a predicate. Storing validity leaves positive matches unchanged.
- Removing a stop word can leave a gap between two tokens. The host passes
  the original positions for documents and queries. The planner checks
  `Supports(query)` because a multi-term phrase needs stored positions.

## Failure boundaries

The [inverted writer](../../../internal/core/thirdparty/avocet/src/inverted/writer.cpp)
selects the accepted input shapes and validates token positions. It uses
[shared Arrow checks](../../../internal/core/thirdparty/avocet/src/arrow_input.cpp)
for buffer access, scalar values and list slices before dispatch. A validation failure leaves the writer usable. Once a backend
starts appending, it can fail after accepting a prefix. Avocet invalidates
the writer in that case so retrying a batch cannot duplicate rows.
The host must replay all batches on a new writer.

Cancellation can happen on either side of that boundary. Check
`IsUsable()` before retrying. The same rule applies to the one-shot
`Finish` and `IntoIndex` calls. See the
[recovery table](../../../internal/core/thirdparty/avocet/docs/api.md#failure-recovery).

## Persistent loading

The [file contract](../../../internal/core/thirdparty/avocet/docs/api.md#indexfile)
separates file ownership from index layout.

| Owner | Responsibilities |
| --- | --- |
| Host | Choose an immutable object version, provide streams and executors, own key policy, publication and admission. |
| Avocet | Write logical files, resolve ranges, authenticate encrypted reads and schedule only the data the selected readers need. |
| Backend | Encode dictionary, postings and optional positions. Read logical byte ranges independent of their physical location. |

The writer needs no key to ingest rows. The publisher supplies a resolved
file key to `WriteTo`. The loader supplies a key for the same version to
`Open` through `IndexFile`. An absent key explicitly requests plaintext.
Failure to obtain a required key aborts the operation. The service owns
wrapping, rotation and access control. A searcher needs no key-service
handle. Temporary build data and decrypted cache files have independent
protection requirements.

[Open](../../../internal/core/thirdparty/avocet/docs/api.md#open) resolves ranges
within one stream or across named streams. A directory binds all names
to a single published version. Two names may refer to disjoint ranges of
one object. The host records physical placement and any layout selector
with its publication and passes them to its loader. Avocet properties
describe the index and its file envelope. Both layouts use the same
`ComponentSink` on write and `Components` on read.

The directory writer borrows streams from the host. After writing the last
byte of a logical file it calls `FinishOutput`, allowing the host to close
that stream and release its buffers. Success returns one `WrittenDirectory`
with per-file facts and shared load metadata. The host closes any remaining
streams and commits all outputs before publishing them together. If any
step fails, discard the entire attempt. A fresh directory can reuse the
finished writer.

Both synchronous and asynchronous opens select a backend
before reading any bytes. Avocet checks the
directory prefix, component extents and compatibility with the selected
backend before handing it the data. The backend validates its own payloads.

See the [library README](../../../internal/core/thirdparty/avocet/README.md)
for build instructions and the [integer example](../../../internal/core/thirdparty/avocet/docs/example.md)
for a complete write, reopen and query sequence.

## Proposed Milvus integration

The [Milvus adapter example](../../../internal/core/thirdparty/avocet/docs/milvus.md)
follows a text build through publication, a cache slot and a request
reader. It identifies where the current packed V3 path needs a raw stream. The flows below cover
ordinary segment indexes published through a manifest.

Milvus owns the segment manifest, file locations and resource reservations.
Avocet owns the meaning and versioning of the index metadata. Its
[estimation API](../../../internal/core/thirdparty/avocet/docs/api.md#estimateresources) works with
ordinary string properties. The Milvus publication and admission steps
below describe a proposed integration. This revision exercises estimation
with a recording backend. The directory reader is still unavailable.

### Write a segment index

```text
Milvus                                              Avocet
  Arrow batches ───────────────────────────────────► AddRows → Finish
  Collection key service → file key + wrapped key        │
  Unpublished output stream + file key ─────────────► IndexWriter::WriteTo
  Stored size, encryption state, properties ◄────────────┘
  Commit the stream
  Publish file identity + properties + wrapped key
    ├── segment manifest
    └── segment index summary for planning
```

Publish one immutable version. A failed write or close invalidates that
attempt. Discard its output and retry using a fresh stream. A caller can
also consume the same build directly for search. Persist the returned
`WrittenIndex::metadata` unchanged. The file key stays out of the manifest,
summary and Avocet properties. Only the host retains its wrapped form.

A summary used for admission must carry the properties associated with
the same file. Keep the existing `mem_size` field unchanged. Runtime
budgets and cache policy belong in `LoadConfig`. A host that stores the
file as a single payload in a larger object supplies only the verified
bounds of that payload. A whole-entry reader requires staging before
random reads are possible.

### Estimate resources and open the index

```text
Milvus                                             Avocet
  Read the summary or manifest
  Resolve family and scalar type
  Properties + LoadConfig ────────────────────────► EstimateResources
  Reserve memory and disk ◄──────────────────────── LoadingResourceUsage
              │ admitted
              ▼
  Resolve the file and unwrap its key
  IndexFile{input, key} + LoadConfig ─────────────► InvertedIndex::Open
                                                      ├── Read footer
                                                      ├── Validate formats
                                                      └── Open backend
  Create a searcher ◄────────────────────────────── shared InvertedIndex<Key>
```

For example, a Milvus `NGRAM` adapter can choose `InvertedIndex<Utf8>`
and pass the properties through unchanged. A generic loader may first
use `GetIndexFamily`. Estimates need no stream, file key or index I/O.
Use the same build and options for opening. If either changes, repeat
admission. Release reservations on failure.

Missing sizes never count as zero. For older publications, use a conservative
estimate when one exists. Otherwise the host must obtain the missing
metadata or report that it cannot estimate the load.

### Account for concurrent loads

`InvertedIndex<Key>::EstimateResources()` returns
`Result<milvus::cachinglayer::LoadingResourceUsage>`. The backend reports
the full demand of one load in memory and file bytes. Milvus applies its
admission policy separately to each dimension.

| Field | What to count | How Milvus reserves it |
| --- | --- | --- |
| `resident` | Resources retained after opening, such as the validity bitmap | Per index, as `IndexCacheConfig::loaded_usage` |
| `private_overhead` | Temporary buffers owned by one load | In full for each active load |
| `shared_overhead` | Temporary work eligible for a common budget or executor limit | In full unless a bound group enforces a limit for that dimension |

For example, ten concurrent loads may each need 200 MiB of read buffers.
If each load runs one read task and a shared executor allows two tasks at
a time, the group can reserve 400 MiB for those buffers. This requires
each task to release its buffers before giving up its worker. Without
that guarantee or another enforced limit, reserve the full 2,000 MiB.

Assign each allocation to one reservation. If the cache already reserves
a posting slice when it loads the slice, exclude that allocation from the
outer index reservation. Release temporary reservations when loading
finishes and retain the resident charge for the lifetime of the resource.
