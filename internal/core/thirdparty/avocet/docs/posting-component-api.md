# Shared posting component API

`avocet/extension/posting.h` publishes the existing posting list encoder, inspector,
layout and cursor. The library and external backends use the same implementations;
there is no second decoder, virtual dispatch or heap allocation added to cursor
operations. The implementation's BITSET state is declared in an installed detail
header solely to preserve the cursor's inline representation; it is not a separate
extension contract. C++ consumers must rebuild when upgrading these headers.

## Writing

`EncodePostingList(documents, position_group_lengths, context)` accepts sorted,
unique uint32 docIDs and returns the complete encoded list as an owned vector.
Empty input produces the existing zero-block header. The unpositioned format is
`avocet.postings`, version 1. Supplying position lengths selects
`avocet.postings.positions`, version 1: exactly one positive byte length per
256-document posting block is required. Those position bytes are written by the
chosen position component, not this encoder. The dictionary retains DF (document
frequency) and maximum docID as the list's decoding metadata.

This vector writer materializes the encoded list. The existing bounded block
encoder and BuildPayload are now [public construction components](incremental-component-build.md).
Production streaming paths retain the same implementation; they do not switch to
the vector-returning writer.

## Reading and lifetime

`InspectPostingList` derives the encoded extent and document bounds given DF and
position capability. It checks the directory or small-list block headers and only
decodes the first block; it is not an integrity check for all skipped payload.

A Resident backend may construct `PostingCursor` over the complete immutable list.
A backend that loads ranges can first read `PostingListHeaderSize(DF, positioned)`
bytes, construct `PostingListLayout`, and request only the selected group's range.
Each group contains at most 32 posting blocks. `PostingCursor::FromGroup` retains
that group's previous docID base and optional term-relative position extent.
`ByteRange` always measures bytes relative to its documented component/group;
posting group offsets are relative to the list start.

The layout and cursor borrow bytes. The backend must retain the input owner and
any cache pin until all dependent layouts/cursors are destroyed. A cursor does
not acquire a pin or extend a temporary buffer's lifetime. Use each cursor
serially; separate cursors may borrow the same immutable input. `NextBatch`,
`Seek` and `SeekBatch` return transient views into cursor state, invalidated by
mutation, movement or destruction. EOF is sticky and UINT32_MAX is a valid docID.
Query code checks cancellation between bounded batches. Errors invalidate the
cursor; discard it rather than continuing from partially decoded state.

## Composition evidence and limits

The public-only independent backend test now uses the same int16 dictionary with
either its original private posting encoding or this shared posting component.
Both combinations write explicit format IDs in the envelope, reopen synchronously
and asynchronously, and produce the same query result. A View remains usable
after its external Index reference is released, retaining the encoded byte owner.
The public range test separately loads two groups of a 9,000-document list, covers
position extents and UINT32_MAX, and exercises batch and seek operations.

This establishes reuse of the actual posting codec by an independent dictionary.
It does not yet expose existing dictionary/position factories, a generic component
registry or the shared L1 cache/Lease contract. Production
read scheduling, query scratch budgets and full streaming construction remain
with the existing backend implementations until those contracts are extracted.
