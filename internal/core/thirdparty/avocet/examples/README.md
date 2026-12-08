# Composing a backend from public components

`composed_backend.cpp` is an independently registered Resident `Bytes` backend using
only Avocet public headers and milvus-common. It connects input staging and
sorting, grouped term encoding, selectable dictionary and posting codecs, component writing, Resident read
leases, query dispatch and request scratch. It is built by the standalone
`avocet_composed_backend_test` target and is not registered in Milvus or the
built-in library.

```cpp
#include "composed_backend.h"

avocet::extension::RegisterInvertedBackend<avocet::Bytes>(
    "example-composed", avocet::examples::MakeComposedBackend());
avocet::BuildSpec spec{avocet::ReadPolicy::Pinned, document_count};
spec.max_input_bytes = staging_budget;
avocet::InvertedIndexBuilder<avocet::Bytes> builder(
    spec, {{"avocet_backend", "example-composed"}, {"dictionary_format", "sorted"}, {"posting_format", "raw32"}});
// AddDocuments preserves empty document coordinates and accepts repeated keys.
// Finish returns the standard facade result for WriteComponents / IntoIndex.
```

Register before the first Bytes backend lookup. The caller still owns component
publication and common cache-manager configuration. A write failure leaves the
build result reusable, but all partially written host outputs must be discarded.
The example supports sync and async reopen on Memory or LocalFile backing. It
pins every component as a Resident index.

Input records and the key arena use the existing budgeted PMR allocator. The
limit includes both old and new buffers during geometric growth. Finish's term
metadata and output payloads are outside that staging budget. Empty
`payload_directory` uses heap output; an existing absolute directory uses the
public file-backed BuildPayload. Spill and position input are explicitly
unsupported. No string search options are interpreted by this example.

The backend interprets the unprefixed string option `posting_format`: `compressed`
(default) selects the existing encoder/cursor; `raw32` selects the example's
little-endian docID encoder/cursor. Unknown values fail. These are compile-time
policies binding encoder, reader and format ID; the backend chooses the policy
once when building or opening, without per-document virtual dispatch. The backend independently interprets `dictionary_format`: `fst` (default) or
`sorted`. All four combinations share sorting, component ownership and query
code; each dictionary policy supplies its writer, read view and format ID.

The directory is an envelope v1 identifying `example.bytes.fst` v1 or
`example.bytes.sorted` v1, and either
`avocet.postings` v1 or `example.postings.raw32` v1. Its 16 backend-metadata bytes are two little-endian uint64
values: dictionary metadata length and term count. The FST dictionary uses the existing public codec. The raw posting component is a
concatenation of sorted uint32 docIDs in little-endian order, with DF and list
offsets in dictionary metadata; singleton lists remain in metadata. Reopen
selects the reader from the persisted ID, without build options. Unsupported
versions are rejected. These example identifiers are separate
from built-in formats; this is not a new Milvus format publication or a long-term
compatibility commitment.

Open verifies complete component CRCs, extents, dictionary metadata, posting-list
placement and declared document bounds. Posting bodies are validated lazily
when visited; checked document IDs reach the bitmap collectors. A full read lease
owns reopened bytes; Views retain the immutable Index via the public facade.
Query scratch and open-validation scratch obey their respective limits.

The test runs the four dictionary/posting combinations and covers empty indexes, empty documents, repeated terms, singleton terms,
600 documents crossing posting groups, heap/file builds, sync/async reopen,
Memory/LocalFile caches, binary keys, range/prefix queries, owner release,
corruption, cancellation, resource rejection and partial-write retry. This does
not yet demonstrate spill, positioned text, or production-scale performance.

With standalone dependencies configured:

```sh
cmake --build <build-dir> --parallel 16 --target avocet_composed_backend_test
ctest --test-dir <build-dir> -R '^avocet_composed_backend_test$' --output-on-failure
```

The sorted dictionary example stores one 40-byte row per term, followed by
contiguous key bytes. Each row has five little-endian uint64 fields: key offset,
key length, DF, posting offset, and singleton docID (`UINT64_MAX` means absent).
The backend metadata length is exactly `40 * term_count` for this format. Open
checks contiguous extents, strict key ordering, DF/docID domains and posting
pointers before any query. Find uses binary search over the stored rows; range
iteration and key predicates borrow those bytes without allocating a heap index.
The parser does not use an unvalidated file offset to construct a key view.
