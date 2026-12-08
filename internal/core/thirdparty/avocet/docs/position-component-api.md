# Shared position list component API

`avocet/extension/position.h` publishes the existing per-document position list
encoder, layout and cursor. Production readers use the same implementation through
internal aliases. Consumers must rebuild against the new C++ headers and library;
this extraction does not change stored bytes.

## Encoding and reading

`EncodePositionList` accepts nondecreasing uint32 positions, including duplicates
and UINT32_MAX. It returns an owned vector containing the whole list. The existing
bounded per-list encoder is also [public](incremental-component-build.md);
production construction does not switch to this materializing API.

The dictionary or enclosing position group supplies the count and last position.
`PositionListHeaderSize` and `PositionListLayout` allow a backend to read metadata
first and request individual list-relative groups. `PositionCursor::FromGroup`
uses the group's preceding position as its decoding base. A whole-list cursor can
instead borrow the full encoded list. Skipped payload is not integrity-checked.
Encoded bytes and any cache pins must outlive their layouts and cursors; these
objects do not retain a cache pin themselves. Use a cursor serially and discard it
after an exception. Seek never rewinds, EOF is sticky, and its returned pointer is
invalidated by cursor mutation, movement or destruction.

## Independent short-document readers

The templated cursor constructor accepts a reader implementing
`ReadDocument(ordinal, read_block, span<uint32_t, 256>, context)`. That reader must
validate its source, honor cancellation, and fill 1..256 nondecreasing positions.
The cursor checks the returned count before indexing its own inline buffer.
Reader errors propagate unchanged; an invalid count is an internal contract error.
The decoded cursor owns the resulting values, retaining neither reader nor read
callback nor context. This adds no temporary decoded vector or extra copy.

The existing SharedPositionReader implements this contract for both resident
spans and block callbacks. Resident block bounds checks remain in the reader.
The shared group decoder and document-group directory are exposed separately below.

## Composition boundary

A public-header-only test associates each posting ordinal with a separately
encoded document position list using a fixture-owned range table. It verifies
that noncontiguous docIDs do not serve as document ordinals, while preserving
position duplicates and UINT32_MAX. Separate tests exercise independently loaded
large-list groups, decoded ownership after reader destruction and cursor movement,
invalid decoder counts, and propagation of reader errors.

The original range-table example is not the `avocet.positions` wire format.
The production group codec is now available separately as described below.

## Production document groups

`avocet/extension/document_positions.h` exposes the existing
`EncodeDocumentPositionGroup` and `DocumentPositionGroupView`. Each group holds
1..256 nonempty document lists, in the same order as one posting block. The writer
selects the existing singleton, compact, packed or independent-list encodings;
it does not introduce a new format version. It returns a materialized owned vector.

Concatenate groups in posting order and pass each group's byte length to
`EncodePostingList`. At query time, `PostingCursor::CurrentPositionGroup()` supplies
the term-relative group extent. Its document ordinal modulo 256 selects a record
inside that group, not the docID. The group count is the corresponding posting
block's actual count, including a short final block.

Read up to five prefix bytes (bounded by the known group extent), then use
`DocumentPositionHeaderSizeFromPrefix` to plan the remaining header read. Construct
`DocumentPositionGroupView` with exactly the header bytes and the known complete
group extent. It validates all record references without decoding list payloads.
Retain immutable header bytes and their cache pin for the view's entire lifetime.
`Document` returns value metadata: count, last position, list encoding and a
**group-relative** byte range. Singletons are inline in `last` and require no
payload read. Other records can load their range independently and construct a
`PositionCursor` with the specified encoding. That cursor requires its own payload
owner/pin; retaining only the header does not retain payload.

The inline record path uses the same bounds-checked little-endian read helper.
Its declaration/implementation and typed error declaration live in the public
include tree under `extension/detail` to preserve inlining; they are not separate
extension APIs. Standalone package installation/export remains separate work.

A public-only test now writes 300 noncontiguous docIDs across two posting blocks
using the actual group writer. It loads headers and list bodies into separate
buffers and checks singleton, short and long documents, duplicate positions and
UINT32_MAX. Existing group-format tests retain corruption and compatibility coverage.

## Shared delta groups

`avocet/extension/shared_positions.h` exposes `EncodeSharedPositionGroup`,
`SharedPositionGroupView` and `SharedPositionReader` for tag 0x43. Each group
contains 1..256 documents with 1..256 positions per document. The format packs
128 deltas per block, allowing a block to cross document boundaries; cumulative
positions restart for each document. The current production writer still selects
independent-list groups. Selecting shared groups remains a backend decision.

`SharedPositionHeaderSize` resolves the header extent from five prefix bytes.
The view validates all document metadata, block widths and byte extents; visited
payload blocks are decoded and checked separately. It borrows immutable metadata
and retains fixed-size offset checkpoints. Retain the header's owner and cache pin
for the entire view/reader lifetime. `DocumentPositionGroupView` intentionally
rejects tag 0x43: use the shared view/reader for this format.

`SharedPositionReader::RequiredBytes(document_ordinal, retained_prefix_bytes)`
plans a contiguous group-relative range without changing decoder state. It skips
a cached leading delta block and blocks fully covered by the retained prefix.
The caller must actually retain that prefix and satisfy any callback from it;
passing an unavailable prefix length does not make those bytes available.
Zero-width blocks require no callback or I/O.

`ReadDocument` accepts either a resident group span or a block callback and writes
a complete validated document into caller-owned `span<uint32_t, 256>`. A callback
returns exactly the planned block bytes, valid until that block is decoded; it
must retain any backing pin through that decode. It can then reuse its buffer for
the next callback. The reader caches only decoded deltas, not callback spans.
Output values do not borrow the reader. The public `PositionCursor` constructor
uses this contract to decode directly into its own inline buffer.

Use each reader serially and reconstruct it when changing groups. Discard it and
its output after exceptions. Read failure, cancellation, uint32 prefix overflow,
endpoint disagreement and nonzero tail padding preserve their existing checks
and exception categories. The existing query-memory allocator owner stays in the
private integration header; external backends control how they allocate the
reader and account for it. No allocator wrapper is required by the public codec.

The public consumer test reads documents crossing delta-block boundaries using
only each planned range, checks duplicates and UINT32_MAX, and verifies that an
owned cursor survives reader/buffer destruction. An all-zero group exercises the
no-I/O path. Existing SIMD/scalar tests cover malformed metadata, decoding errors,
reader cancellation, and allocation constraints.

Production document groups also have [incremental construction](incremental-component-build.md)
from summaries and bounded reads. Shared L1 cache/Lease contracts remain separate work.
