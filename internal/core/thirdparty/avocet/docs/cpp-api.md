# Avocet Native C++ Interface

Status: 2026-12-03. The current entry point is `avocet::InvertedIndex<Key>`.
The [public header](../include/avocet/inverted_index.h) and
[backend extension header](../include/avocet/extension/inverted_backend.h)
are authoritative for declarations.

## 0. Current Facade and Backend

A Milvus family's Index owns `InvertedIndex<Key>`, and its Reader owns a
request-scoped `InvertedIndexView<Key>`. A backend is the build/open factory behind
the facade; different component combinations can be registered.

| Object | Current responsibility |
| --- | --- |
| `InvertedIndexBuilder<Key>(spec, build_options)` | Receive batches sequentially; Finish returns the completed result |
| `IndexBuildResult` | Report retained memory, write components repeatedly, or consume once through IntoIndex |
| `InvertedIndex<Key>` | Own an immutable backend index; provide Count/TermCount/CreateView |
| `InvertedIndexView<Key>` | Retain the index owner, borrow the request context, and execute serially |
| `extension::InvertedBackend<Key>` | Build from complete Properties; open from identified file information |

```cpp
#include <array>
#include <utility>
#include "avocet/inverted_index.h"

void example() {
    avocet::InvertedIndexBuilder<int64_t> builder(
        {avocet::ReadPolicy::Pinned, 3}, {{"avocet_backend", "resident"}});
    const std::array<int64_t, 2> keys{2, 5};
    const std::array<uint64_t, 4> offsets{0, 1, 1, 2};
    builder.AddDocuments({keys, offsets}, nullptr);
    auto result = std::move(builder).Finish(nullptr);
    // If files are needed, call result.WriteComponents before consuming the result.
    auto index = std::move(result).IntoIndex<int64_t>(nullptr);
    auto view = index->CreateView(nullptr, {}, {});
    std::array<uint64_t, 1> bits{0};
    view->Execute(avocet::In<int64_t>{{keys.data(), 1}}, {bits, 3});
    // bits[0] == 1; the empty document still occupies docID 1.
}
```

`Properties` is an `unordered_map<string, string>`. Build parameters go to the
selected backend; `CreateView(context, search_options, query_config)` supplies
request parameters and explicit resource budgets. Parameters are borrowed during
the call. A backend that needs them later must retain its own copy. The map does
not carry credentials, resource owners, or context. Milvus supplies the complete
build key/value set. Ordinary search and filter-only estimation create an
immutable request snapshot from the processed `SearchInfo.search_params_`; the
migrated native readers pass it when creating their Views. Unknown keys are not filtered
by prefix. Strings retain their values; other JSON values are serialized as
strings. The upstream-consumed element_scope and strict-grouping controls are
not included. Retrieve passes an empty set when no search parameters exist.
At View creation, the built-in backend rejects `avocet_backend` and
`avocet_resident_dictionary` in the search key/value set: these are build-only
options and cannot select an implementation or change the format per request.
Other unknown keys are retained; private backends interpret and validate the
complete received key/value set themselves. Parameter-capture tests passed for
directly retained indexes and synchronous/asynchronous CacheSlot paths; RPC
end-to-end behavior has not been verified.

`ReadPolicy::{Pinned, OnDemand}` describes the residency policy of shared
components, not a list of backend names. The facade selects a registered
implementation using `avocet_backend` or the legacy key `avocet_build_mode`;
when both are absent, builds use Resident. The selected backend determines
`BuildSpec::read_policy`; that field cannot implicitly select a private backend.
Policy values and dictionary type codes in existing files remain unchanged.

The complete load key/value set is stored in `LoadConfig::options`. A supplied
backend name must be registered and support the file; otherwise, the file must
select exactly one matching implementation.
`ValidateInvertedIndexBackend<Key>(info, options)` lets the host check compatibility
after inspecting the file header. It does not read the body, request cache
admission, or validate component contents or CRCs.

`RegisterInvertedBackend<Key>(id, backend)` must be called before the first
build/open lookup for that Key. Duplicate IDs, late registration, missing
backends, or multiple backends accepting the same file fail explicitly.
`OpenInvertedIndex` and `OpenInvertedIndexAsync` select an implementation from the
file information; runtime LoadConfig cannot overwrite the file's build mode.
An asynchronous task owns source/config and borrows context until completion.

File inspection returns read_policy, document_count, and independent string
format IDs and versions for dictionary/posting/position. Legacy directory headers
map to explicit [component format identities](component-format-identity.md)
without changing existing file bytes. Built-in backends match combinations;
unknown components cannot be accepted merely because their mode matches. The new
[metadata envelope](index-envelope-format.md) supports declaring and identifying
component combinations for independent backends. Public component contracts and
composition adapters for existing codecs remain incomplete. Existing writers do
not automatically switch to the envelope.
`extension/posting.h` exposes the existing posting encoding, layout and cursor for
reuse by independent dictionaries. Cursors borrow bytes; callers must retain the
data owner and pin. Blocked-list encoding and BuildPayload have
[public build interfaces](incremental-component-build.md). The complete component
composition contract remains unfinished; see the
[posting interface](posting-component-api.md).

Per-document position lists have a [public component interface](position-component-api.md),
including grouped reads and an independent short-document decoder contract.
Production document-group and shared-delta-group readers/writers are also public,
as are incremental writers for individual lists and production position groups.

Numeric backends can bind readers through `NumericQuerySource`, described in
[numeric-query-extension.md](numeric-query-extension.md), and reuse
`NumericQueryExecutor` for IN/range execution, output merging, and alias
protection. The reader owns dictionary, posting, and pin responsibilities; range
parameters use int64 order keys.

See [query-collectors.md](query-collectors.md) for shared query collectors:
OR, streaming AND, and minimum-match counting accept batches of validated docIDs
without depending on dictionary or posting encodings. Query scheduling and
missing-term handling are not yet exposed as generic interfaces.

See [storage-extension.md](storage-extension.md) for the shared cache-read
interface: `EntryRange` specifies a range within an entry, and `ReadLease` retains
its pins and backing. Backends can reuse the existing ReadPlan/CachedStorage;
returned spans must be kept alive by the lease. Shared L3 query composition
remains work in progress.

FST byte-key-to-uint64 mappings have a [public component interface](fst-map-component.md)
for backends with different posting formats. The production FST metadata adapter
is also public. `extension/fst_builder.h` supports reading key/value entries
incrementally and appending directly to BuildPayload. Production
`BuildFstDictionary` uses that path to append the FST, but still returns a complete
heap vector. `extension/fst_dictionary_builder.h` lets a backend append a complete
dictionary to its own heap/file payload. The non-inline FST branch of production
ByteDictionary also owns a heap/file payload according to the existing temporary
directory configuration. Single-pass term-source and directory interfaces remain
work in progress.

The default build registers only Resident. Other implementations register through
the generic extension interface before the first build or open; unknown IDs fail
explicitly. See [README](../README.md) for public build options.

A View retains its index and remains usable after external Index references are
released. The context must outlive the View and dependent work. Different Views
may run concurrently; one View executes serially. Query inputs and outputs are
borrowed only during synchronous Execute; output is invalid after failure.
A type mismatch or early cancellation in a built-in backend does not consume the
build result. Failure after conversion begins must not be assumed retryable.
Field validity, NOT IN, JSON routing, tokenization, and visibility remain owned
by Milvus.

Public headers are authoritative for interface declarations. The links above
provide separate descriptions of shared formats and components.
