# Avocet scalar index library

Avocet introduces an independently buildable C++20 inverted-index facade.
Milvus integration will follow once a production backend is available; this
increment does not change Milvus index selection or existing index files.

`InvertedIndexBuilder` selects a registered backend using string key/value
options. The backend receives the complete options and owns input processing.
`InvertedIndexBuildResult<Key>` supports repeated component writes and a single ownership
transfer into an immutable `InvertedIndex`. A request-local `InvertedIndexView`
retains its backing index until the View is destroyed.

Registration is per key type and freezes on first selection. Unknown backend
IDs, duplicate registrations and late registrations fail explicitly. Backend
exceptions propagate through the facade. No production backend is registered
in this increment; persistent format inspection is not implemented yet.

Storage, posting, position, dictionary, query and build components will be
introduced with their own build targets and tests before being composed into
a registered inverted backend. A recording test backend validates the facade's dispatch,
parameter forwarding, consumed-result checks and resource lifetime without
pretending to implement an index.

`BuildSpec` describes the row domain, positions and
host executor. `LoadConfig` carries host execution resources and complete
options. Dictionary formats, block and batch sizes, spill policy, directories
and backend-specific budgets belong to backend-owned KV configuration; the
facade does not filter those keys. Backends validate their options and enforce
their own resource limits.

An inverted backend is a component composition plus its configuration contract
and execution workflow. It chooses compatible dictionaries, postings and positions
and orchestrates build, open and queries. The facade does not impose an internal
pipeline. This extension belongs to `InvertedIndex`; other index types, such as
a sorted scalar index, need not implement it.

`inverted_backend` selects a registered composition for build and open; omission
selects the registered name `default`. Empty names and incompatible component
formats report `ConfigInvalid`; unknown names report `Unsupported`. Selection
never falls back to another backend. Component formats identify compatibility,
not a public enumeration of backend implementations.

The facade selects among registered compositions. Each composition defines how
its components work together.

```text
Milvus adapter
    |
    | avocet/inverted_index.h
    v
Avocet facade ---- select by key type and name ----+
                                                  v
                                           Backend registry
                                                  ^
                                                  | RegisterInvertedBackend
                                                  |
                                           Backend implementation
                                                  |
                                                  +-- Dictionary
                                                  +-- Postings
                                                  +-- Positions (optional)
```

`AddRows` accepts Arrow arrays: matching primitive types for scalars, Binary for
bytes, String for UTF-8, and List for multiple keys per row (including their
large-offset variants). Positioned text uses List<Struct<term, position>> after
host-side analysis. Null and empty rows retain their coordinates. Slices retain
their existing offsets. Arrow IPC batches can be read into the same input API;
this does not constrain the final index format or change existing Milvus builders.

The facade validates Arrow arrays, key types and positioned-token shape before
dispatch, rejects empty component writers, and checks explicit cancellation at
operation entry. Backends still validate their own formats and check cancellation
during long-running work. Total row counts remain a backend build invariant.

`Finish` and `IntoIndex` consume their source once backend execution begins,
including when the backend throws or returns a null result. A failed preflight
check, such as cancellation, leaves the source available. Backend exceptions
propagate unchanged. Component writes leave the result available. Callers discard
incomplete outputs before retrying.

The build result can write components for later opening and can also transfer
ownership to an in-memory index. A caller doing both writes first. The host owns
storage and publication. The open path below describes the planned flow once
format inspection and a backend are available.

```text
Arrow arrays -- AddRows --> Builder -- Finish --> InvertedIndexBuildResult<Key>
                                                     |
                          +--------------------------+-----------------+
                          |                                            |
                          | WriteComponents (repeatable)               | IntoIndex
                          v                                            v
                  Host publishes components                     InvertedIndex
                          |
                          | Host supplies ComponentSource
                          v
                  OpenInvertedIndex
                          |
                          | Inspect formats and open with selected backend
                          v
                    InvertedIndex
```

Each request creates its own View. The View keeps the backend index alive
while executing queries against it.

```text
InvertedIndex -- CreateView --> InvertedIndexView
      |                              |       |
      | owns                         |       | Execute(query, bitmap)
      v                              |       v
Backend index <------- retained -----+   Backend query view
```

Library usage is documented in [API contracts](../../../internal/core/thirdparty/avocet/docs/api.md)
and the [text-index integration example](../../../internal/core/thirdparty/avocet/docs/example.md).
