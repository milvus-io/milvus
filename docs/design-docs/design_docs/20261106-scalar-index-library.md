# Avocet scalar index library

Milvus needs to build a scalar index once, optionally persist it, and share
it across queries. Avocet gives C++20 callers the same build and search
interfaces across index families. A planner can work with row IDs and
predicates without knowing how a backend represents a key.

**Scope.** This change defines the interfaces and the inverted backend
registry. The [recording backend](../../../internal/core/thirdparty/avocet/tests/inverted/facade_contract_test.cpp)
exercises dispatch, ownership and failure recovery. Production backends,
persistent format inspection and integration with Milvus follow separately.
Existing Milvus index selection and Tantivy readers are unchanged.

## From rows to matches

```text
Arrow batches
     | AddRows
     v
IndexBuilder<Key> -- Finish --> BuildResult<Key> -- IntoIndex --> Index<Key>
                                      |                              |
                               WriteComponents                 CreateSearcher
                                      v                              v
                                 Host storage                  Searcher<Key>
                                                                     | Search
                                                                     v
                                                                Host bitmap
```

The host selects a family when it creates the builder. For example,
`InvertedIndexBuilder<int64_t>::Create` selects an inverted backend.
The rest of the pipeline can accept an `IndexBuilder<int64_t>&`. The key
type stays fixed through `Finish`, `IntoIndex` and `Search`.

### Why keep a build result?

A storage worker needs component bytes and a memory estimate. It can use
`const BuildResultBase&` without knowing the key type. A caller that also
needs immediate search can write the components, then consume the same
`BuildResult<Key>` with `IntoIndex`. A caller that only needs search can
skip serialization entirely.

The host publishes the components together. If a write fails halfway
through, the host discards the incomplete output and can write the same
result again. Rebuilding from the input would repeat analysis and encoding.

### Why separate an index from a searcher?

Requests share an immutable index. Each searcher binds one request's
context, scratch budget and backend state. A searcher retains the resources
needed to finish a query even if the host releases its index handle.
Concurrent requests use separate searchers. The host still owns the query
buffers and the output bitmap.

## Inheritance and ownership

Read each row from left to right. The public object implements the interface
in the middle and holds the backend object on the right. The implementation
objects have separate lifetimes.

| Public object | Public base | Backend state held by the object |
| --- | --- | --- |
| `InvertedIndexBuilder<Key>` | `IndexBuilder<Key>` | Exclusive ownership of `inverted::BuilderImpl<Key>` |
| `BuildResult<Key>` | `BuildResultBase` | Exclusive ownership of `BuildResult<Key>::Impl` |
| `InvertedIndex<Key>` | `Index<Key>` | Shared ownership of `inverted::IndexImpl<Key>` |
| `Searcher<Key>` | None | Exclusive ownership of `SearcherImpl<Key>` and a shared reference to the index resources |

For inverted indexes, `inverted::BuildResultImpl<Key>` derives from
`BuildResult<Key>::Impl`. Its `Open` method wraps the backend index in
`InvertedIndex<Key>`. The public result moves by value and owns the state
that the backend already allocated. Optional row validity travels alongside
that state from builder to result to index.

## Responsibility boundaries

| Layer | Decisions |
| --- | --- |
| Host | Analyze text, map nested values to rows, apply NULL semantics, publish storage entries and combine predicates. |
| Avocet public API | Validate Arrow batches and row counts, enforce ownership transfers and translate execution failures into `Status`. |
| Inverted backend | Choose compatible dictionary, posting and position formats, enforce resource limits and execute supported queries. |

A backend registers a complete combination of components because the
dictionary's references must agree with the layout of postings and
positions. Other index families can implement the shared interfaces
without adopting the inverted registry or its component formats.

Two examples illustrate the boundary.

- A null list and an empty list both contribute one row and zero keys.
  With `store_validity` enabled, the host can distinguish them when
  negating a predicate. Storing validity leaves positive matches unchanged.
- Removing a stop word can leave a gap between two tokens. The host passes
  the original positions for documents and queries. The planner checks
  `Supports(query)` because a multi-term phrase needs stored positions.

## Failure boundaries

An Arrow validation failure leaves the builder usable. Once a backend
starts appending, it can fail after accepting a prefix. Avocet invalidates
the builder in that case so retrying a batch cannot duplicate rows.
The host must replay all batches on a new builder.

Cancellation can happen on either side of that boundary. Check
`IsUsable()` before retrying. The same rule applies to the one-shot
`Finish` and `IntoIndex` calls. See the
[recovery table](../../../internal/core/thirdparty/avocet/docs/api.md#build-results-and-failures).

## Persistent loading

The [open API](../../../internal/core/thirdparty/avocet/include/avocet/open_index.h)
separates inspection from opening so a host can apply a row limit before
allocating backend resources. A move-only inspection ties the metadata to
the streams it describes. This prevents a caller from validating one
source and opening another with the same inspection.

In this revision, inspection returns `NotImplemented`. Use `IntoIndex`
for the in-memory path. See the [library README](../../../internal/core/thirdparty/avocet/README.md)
for build instructions and the [text example](../../../internal/core/thirdparty/avocet/docs/example.md)
for a worked query.
