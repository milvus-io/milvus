# API contracts

Avocet accepts extracted keys and returns row-coordinate bitmaps. The host owns
field semantics, analyzers, validity, persistence containers and publication.
The public facade, including `avocet::InspectInvertedIndex` and
`avocet::OpenInvertedIndex`, is declared in `avocet/inverted_index.h`.
Backend extension contracts are in `avocet/inverted/backend.h`.

This framework increment implements registration, dispatch, ownership and
preflight validation. It has no production backend. Persistent inspection and
opening are not implemented yet. See [the text example](example.md) for the
intended host integration once those components are available.

## Build and deployment

Avocet is a static CMake target (`avocet::avocet`, producing `libavocet.a`).
The planned Milvus integration links it into `libmilvus_core.so`, which contains
segcore. Independent library builds and tests do not require a separately
deployed Avocet shared library. This framework increment does not yet add that
Milvus link dependency.

## Inverted backend registration and options

An inverted backend combines compatible dictionary, posting, position and I/O
components, defines their options and constraints, and runs their build, open
and query workflows. For example, an FST dictionary with one posting format may
be a different composition from the same dictionary with another posting format.
The facade does not impose a fixed component pipeline. This extension belongs
to `InvertedIndex`; other Avocet index types need not have backends.

Register an `inverted::InvertedBackend<Key>` before the first selection for
that key type. Registration freezes on first selection. Duplicate, empty, null
and late registrations are rejected; there is no unregister operation.

`inverted_backend` selects a registered composition by name. If omitted, build
and open request `default`, which must also be registered. No production backend
is registered by this framework. Empty names report `ConfigInvalid`, unknown
names report `Unsupported`, and a selection incompatible with inspected
component formats reports `ConfigInvalid`. No fallback to another registration
occurs. The facade does not enumerate backend names or component combinations.

Build, load and search options use `avocet::Properties`, defined in
`avocet/properties.h`. The backend receives the complete options, including
Milvus's existing `index_type` when supplied. The backend owns component
choices, batching, spill policy and resource limits.
`BuildSpec` carries the row domain, positions flag and executor. Its current
`row_count` field counts rows, including rows with no keys. `LoadConfig`
carries typed execution resources and options. A backend must honor semantic
requirements or reject them. Backend selection does not specify warmup timing
or cache eviction policy.

## Arrow row input

`AddRows(const arrow::Array&, OpContext*)` appends rows in order. The facade and
backend use the same array; no conversion to an Avocet-specific batch is needed.

| Builder key / input | Arrow type |
| --- | --- |
| bool, int8/16/32/64, float, double | Corresponding Boolean, signed integer or floating-point array |
| Bytes | Binary or LargeBinary; arbitrary bytes, including NUL |
| Utf8 | String or LargeString; valid UTF-8, without normalization |
| Multiple keys per row | List or LargeList of the matching scalar type |
| Utf8 with `with_positions=true` | List or LargeList of Struct with fields `term: String/LargeString`, `position: UInt32`, in that order |

- Every top-level element occupies one row, including NULL and empty lists.
  Null scalar values and null lists produce no keys. Null elements inside an
  ordinary key list are skipped. A positioned token and both of its fields must
  be non-null within valid rows. Null token fields beneath null rows are ignored;
  Arrow buffers must still be structurally valid.
- Positioned input contains already-analyzed tokens. The host runs the same
  analyzer configuration for indexed text and queries and preserves its positions,
  including gaps and duplicates. Positions are not byte offsets and must not be
  regenerated from token array indices. Zero and UINT32_MAX are valid positions.
- Slices are accepted with their existing array offset and list offsets. Empty
  batches append no rows. Successful batches append consecutive row IDs; explicit
  sparse or range row-ID mappings are not part of this API.
- The array and its buffers are borrowed until `AddRows` returns. A backend must
  own anything it retains, by retaining Arrow buffers or copying into its own
  representation, and must not retain a reference to the caller's array object.
- Before dispatch, the facade checks Arrow structure, key types and positioned-token
  shape. For list inputs, it checks the selected rows' offsets and fully validates
  only the corresponding child range and struct fields. This can scan offsets
  and UTF-8 bytes in that range. Invalid input reports `InvalidParameter`.
  Cancellation is checked around validation and during list offset and token
  checks. The backend receives the original array and enforces total row count,
  component constraints and resource limits.

Arrow IPC can store input batches. A reader returns a RecordBatch whose column
can be passed directly to `AddRows`. Uncompressed IPC with compatible memory
mapping can reuse data buffers; compressed input requires decompression. This
contract does not mandate IPC for component output or backend intermediate files.
Existing Milvus/Tantivy builders are not changed by this framework contract.

## Ownership and failure

| Operation | Contract |
| --- | --- |
| `Finish` | Produces an `InvertedIndexBuildResult<Key>`; consumes the builder once backend execution begins, including on exception or null return. |
| `WriteComponents` | Does not consume the result. On failure discard incomplete outputs and retry with fresh outputs. An empty writer is rejected before dispatch. |
| `IntoIndex` | Transfers the result into an immutable index; consumes it once backend execution begins, including on failure. |
| `CreateView` | Returns a move-only request view by value. The view retains the index and is used serially; different requests use different views. |
| `Execute` | Borrows the query and writable bitmap for the synchronous call. `ResultMode` selects overwrite, intersection or union. |

`Finish` preserves the builder's key type, and `IntoIndex` uses that type.
Hosts that only serialize can use `InvertedIndexBuildResultBase` to write
components and report memory usage for all key types.

A failed preflight check, including explicit cancellation, leaves the source
unconsumed. Backend exceptions propagate unchanged. Reusing a consumed builder
or result reports `UnexpectedError`. `MemoryUsage()` on a consumed result
returns zero.

Context-taking facade operations check cancellation before dispatch.
`Execute` checks the context bound when the View was created.
Backends must still check it during long loops, I/O and query execution. Keep a
view's borrowed context alive until the view is destroyed, and keep asynchronous
operation contexts alive until completion. A null context means context-free
work. Destroying or move-assigning a view releases backend request state before
its retained index owner.

## Component I/O

`ComponentWriter` is a nonempty synchronous callback. The host opens an
unpublished output and invokes the supplied producer exactly once. Neither
callback argument may escape the call. Components are written in positions
(if present), postings, dictionary, then directory order. The host owns entry
names, integrity metadata, closing, rollback and final publication.

`ComponentSource` owns input streams and identifies plaintext component ranges.
The host supplies offsets, lengths and CRC-32C values from its metadata.
Positions are present exactly when the index declares them. Streams must remain
valid for in-flight reads. Async reads require actual asynchronous stream support.
