# Posting block codec foundation

This is the private block-body contract implemented by `src/posting_codec.*`.
It is not a published file format: list headers, seek directories, positions,
checksums and format-version dispatch are defined by the enclosing components.
Native engines consume these shared bytes through posting cursors. It uses no additional dependency.

A block contains 1..256 strictly increasing uint32 docIDs. Its enclosing list
supplies the count, previous block's last docID (-1 for the first block), and
this block's last docID. The decoder must verify its reconstructed final value.
The caller supplies exact output storage; decode allocates nothing, and output
is invalid after failure. Decode performs at most one block's work per call.

The stored integer is `docID - previous_docID - 1`. This clarifies the design's
delta encoding: an ordinary first delta from -1 to UINT32_MAX needs 33 bits;
subtracting one preserves the entire domain in uint32. Zero means contiguous.
The running endpoint during reconstruction uses 64 bits. Each gap+1 is positive, and at
most 256 steps cannot overflow the accumulator. The final endpoint check therefore
validates the entire increasing sequence before decode returns successfully.
On failure, the output may contain narrowed invalid values and must be discarded;
posting cursors expose their private buffer only after successful decode.
UINT32_MAX is a valid docID, not EOF.

The first byte selects the body:

| Value | Kind | Remaining bytes |
| --- | --- | --- |
| 0 | RUN | None; exactly 256 contiguous docIDs after previous |
| 1 | FOR | Bit width u8 (1..32), then 256 stored integers packed low bits first |
| 2 | BITSET | Bit i represents previous+1+i; low bits first, length ceil((last-previous)/8) |
| 3 | TAIL | Groups of up to four stored integers, each group a control byte then little-endian values |

Full blocks use RUN when all integers are zero. Otherwise the writer compares
the exact FOR and BITSET byte lengths, choosing BITSET only when strictly
smaller; ties use FOR. Short blocks always use TAIL. For each TAIL control byte,
two low-to-high bits per integer encode byte length minus one. Unused control
bits are zero; integers use their shortest representation. FOR uses the maximum
integer's bit width. There is no padding or host-dependent object layout.

TAIL validates complete byte extents before reading. For a complete
group of four equal-width integers, it checks the whole group's extent once and
uses statically sized reads, retaining the canonical-width check for every value.
Mixed-width groups and partial final groups retain individual length checks.

Mixed and partial groups use a four-byte little-endian read and mask when at least
four bytes remain in the body. Lookahead may include following integers or control
bytes, but never extends beyond the body span and requires no padding. With fewer
than four bytes remaining, reads use the declared integer width; three bytes use
a two-byte read plus one byte. Canonical minimum values are checked after masking.


Writer temporary storage is 256 uint32 integers plus the output (at most 1085
bytes for a 255-document TAIL). Full FOR is at most 1026 bytes. BITSET allocation
is bounded by its comparison with FOR; a sparse 32-bit range never allocates a
range-sized bitmap. The decoder rejects larger BITSET bodies, invalid counts,
unknown kinds, noncanonical integer widths, truncated/trailing bytes, excess
bitmap bits, inconsistent cardinality and docID overflow. Malformed persisted
content reports common's DataFormatBroken; invalid writer coordinates report
UnexpectedError. Neither path rewrites an existing error.

Tests include independently specified bytes for all four kinds, all gap bit
widths, UINT32_MAX, 3,000 seeded round-trips, every byte truncation of the first
256 random fixtures, trailing data, and 20,000 seeded malformed bodies with
output guard words. These checks do not replace integrity checks: corruption
that forms another valid block can pass without an enclosing checksum.

On x86-64 with runtime AVX2 support, FOR widths 3..25 use eight-value vector
decoding. Each group reads two bounded 16-byte windows, rearranges their bytes,
and reconstructs the eight docIDs. A group's total increment is at most 2^28,
so its 32-bit prefix sums cannot overflow; the cross-group endpoint remains
64-bit. The tail uses bounded byte reads. Canonical width and the final endpoint
are checked before returning. Other CPUs and widths retain scalar decoding;
a separate test target disables AVX2 and runs the same fixtures.
RUN/BITSET direct bitmap union remains performance work; correctness tests alone
make no throughput claim.

Scalar FOR refills its 64-bit pending buffer with one little-endian 32-bit word at a
time. The validated 256-value payload is a multiple of 32 bits, so the last
refill also has four bytes; fewer than 32 bits remain before a refill. The existing Folly
unaligned load and endian helpers support either byte order. Canonical width,
every reconstructed docID and the final endpoint remain checked. Independent
bit-packed tests cover every width and input offsets 0..31 with exact-size arrays;
see the validation and measurements.

## List layout and forward cursor

`src/posting_list.*` composes blocks into a private list format without positions.
All integers in list headers are fixed-width little-endian. The dictionary owns
DF (uint64, permitting 2^32 documents) and max_docid (uint32); they are supplied to
the cursor and checked against the list. An empty list is the four-byte zero
block count, with DF=0 and max_docid=0.

The list starts with `block_count:u32`. If block_count > 32, this is followed by
ceil(block_count/32) directory entries, each `last_docid:u32, group_end:u32`.
The end is relative to the first block header, not the beginning of the list.
Each group contains 32 blocks except the last. Directory entries must increase
in both fields; the final entry covers the complete payload and declared max.
Small lists have no directory.

Each block has a six-byte header: `last_delta_minus_one:u32, body_length:u16`,
followed by the block body above. Count is 256 except for the final block, where
it is derived from DF. The previous block's last docID is the delta base, with
-1 for the first block. Group endpoints allow jumping directly to a group while
retaining the correct base. Body length is bounded by 1085 bytes. The visited
block headers are checked against group bounds and endpoint metadata before use.

uint32 group offsets suffice for this no-positions layout: for every full block,
the selected body is no larger than `1 + ceil(docID_range/8)` (BITSET is always
an alternative). Summed docID ranges are at most 2^32, and there are at most
2^24 blocks. Including six-byte block headers gives an upper bound near 640 MiB,
plus at most one TAIL and the directory. The writer also checks offset overflow.
This argument does not apply to positions; their offsets need a separate limit.

PostingCursor borrows immutable bytes and keeps one 256-document decode buffer.
Next advances and returns a value. Seek borrows a read-only pointer to the current
or next document >= target and never rewinds. Copy a borrowed docID before the
cursor is mutated, moved or destroyed. Exhaustion is sticky: Next returns an
empty optional and Seek returns nullptr, never a reserved docID. A seek first binary-searches group last_docIDs, skips at most
32 block headers, and decodes only the selected body. Directory validation at
construction is linear in the group count; no block-body scan occurs then.
The decoder allocates no heap memory. The encoder currently materializes the
whole list and uses vector growth; streaming writes and build budgets remain.

NextBatch advances through the remaining documents in one decoded block, excluding
the current document. It returns a borrowed span of at most 256 docIDs and leaves
the cursor on the last returned document; Next, Seek, Ordinal and position-group
inspection can be mixed with it. The span expires on the next cursor mutation.
Empty spans represent sticky EOF. Complete scans use this path to avoid a cursor
call per document, check cancellation before each batch, and retain the same lazy
block validation. No extra decode buffer or heap allocation is introduced.

List tests cover independent byte fixtures, 255/256/257 and 8191/8192/8193
boundaries, 100,000-document scans, mixed Next/Seek near UINT32_MAX, comparison
with std::lower_bound, truncation and metadata corruption. Corrupting an unrelated
block body proves seeks skip it while a scan reports DataFormatBroken. This is
not a checksum substitute: unvisited payloads are intentionally not validated.
There is no file I/O, positions support, or production-format version dispatch
in this increment.

## Separately loaded groups

PostingListLayout borrows only the list header/directory and the declared total
list length, DF and maximum docID. It performs the same directory validation used
by the whole-buffer cursor, without inspecting payload bytes. PostingListHeaderSize
computes the metadata read length from DF (at most 4,194,308 bytes in the uint32
coordinate domain). Group returns a list-relative offset/length, document count,
previous docID and final docID; these preserve delta bases after jumping over
previous groups.

PostingCursor.FromGroup accepts only the selected group's bytes and metadata.
Each group contains at most 32 blocks / 8192 documents; its conservative byte
bound is 32*1091 = 34,912 bytes. The cursor still retains only one decoded block.
The existing complete-list cursor now shares header validation with this layout.
Tests copy each selected group into an independent buffer, compare scans/seeks
with original documents, check truncated windows, and exercise groups ending at
UINT32_MAX. No earlier group payload is required. Range planning and decoding do
not initiate I/O; the caller owns loading and buffer lifetime.

PostingCursor also exposes Ordinal(), the current zero-based position computed
from its decoded block number and buffer offset. Before positioning or after EOF
it is empty. FromGroup reports a group-local rank; callers add that group's start
to associate docIDs with document position references. It changes no stored bytes
and performs no additional decoding, lookup, allocation or synchronization.

## Optional position-group metadata

The private list codec now accepts explicit position capability. Omitting position
lengths preserves every byte of the existing unpositioned format. Supplying lengths
selects a positioned format, with exactly one length per 256-document posting block:

| Field | Without positions | With positions |
| --- | --- | --- |
| List header | block_count:u32 | same |
| Directory entry, only when >32 blocks | last_docid:u32, posting_end:u32 | same plus position_end:u64 |
| Block header | last_delta_minus_one:u32, body_length:u16 | same plus position_length:u64 |
| DocID body | existing block codec | unchanged |

Position lengths describe [document position groups](position-block-codec.md),
not individual documents' position lists. A group has at least one byte, the
compact encoding for TF=1 and position zero in every document. The 32-block directory entry's position_end is cumulative from the term's
positions-region start, while posting_end is relative to the posting payload start.
Each sum is checked before addition. Position lengths/offsets may exceed 4 GiB and
may end at UINT64_MAX. Posting payload offsets remain u32 and enforce that bound.

The reader receives `optional<uint64_t> position_bytes`: nullopt selects the old
format; a value selects the positioned format and supplies the exact term positions
extent. Zero is valid only for an empty posting list. Capability must ultimately
come from persisted index metadata, not runtime LoadConfig or byte guessing. No
Engine directory/descriptor version has been changed by this private codec work.
Concrete mismatched-format fixtures are rejected, but arbitrary bytes cannot be
universally identified without their enclosing format/capability metadata.

PostingListLayout validates all directory entries against both byte extents and
returns GroupPositions(index) for the positions covered by one <=32-block posting
group. PostingCursor advances position offsets while checking every visited block
header, including headers whose docID body is skipped. Directory seeks restore the
position base directly. CurrentPositionGroup() returns the <=256-document position
group for the currently decoded posting block, without reading positions or doing
any allocation. It is empty before positioning, after EOF and in unpositioned mode.
Use Ordinal()%256 to select that group's document reference.

FromGroup accepts the layout's term-relative position region. Its Ordinal remains
posting-group-local, but CurrentPositionGroup remains term-relative; the caller
adds the descriptor's term positions offset once when forming a component read.
The existing PostingGroup struct is unchanged. Only cursor/layout instances gain
optional position state; there is no per-document position object allocation.

Writer and whole-directory validation borrow optional OpContext, checking it at
entry, between blocks / every 1,024 directory entries, and at completion. Cursor
Next/Seek remain bounded by a directory binary search, <=32 block headers and one
block decode. No context is retained. Existing dictionary/cache callers continue
using the unpositioned defaults; these tests do not establish new host cancellation
behavior. Invalid builder length count/minimum/sum is UnexpectedError; malformed
stored ranges/endpoints are DataFormatBroken; cancellation keeps FollyCancel and
allocation exceptions propagate. Existing posting offset-cap failure remains
Unsupported. Discard cursors after exceptions, as before.

Tests retain all old fixed-byte fixtures and add positioned fixed bytes, both
formats, zero/1/255/256/257 and 32-block boundaries, sparse/maximum docIDs, independent
group buffers, 64-bit position extents, exact UINT64_MAX endpoint versus overflow,
corrupt/truncated metadata, skipped bad bodies, 5,000 malformed mutations,
allocation-disabled scans, allocation failure/recovery and cancellation. The real
Tantivy driver now selects document position bytes via the cursor's returned region,
including a corpus with >8,192 matching documents and gaps in original row IDs.
Position payload integrity, real I/O, Engine capability persistence and Phrase
remain subsequent gates; structural checks do not detect every valid-byte mutation.
