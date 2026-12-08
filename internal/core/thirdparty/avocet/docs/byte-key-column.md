# Byte-key columns, versions 1, 3 and 4

This internal column is a foundation for Utf8/Bytes dictionary blocks. It is not
a complete index format: no document coordinates, posting references, logical
Utf8/Bytes tag, directory, checksum or cache ownership are encoded here. Existing
numeric component bytes and supported public Engine types are unchanged.

| Offset | Width | Meaning |
| --- | --- | --- |
| 0 | 1 | Version, currently 1 |
| 1 | 1 | Flags, currently 0 |
| 2 | 2 | Key count N, 0 through 512 |
| 4 | 4 | Payload byte count P |
| 8 | 4 × (N + 1) | Key offsets relative to payload start |
| 8 + 4 × (N + 1) | P | Concatenated key bytes |

All integers are unsigned little-endian. The first offset is zero, offsets never
decrease, and the last offset equals P. The supplied span must contain exactly
the column: trailing bytes are rejected. Each key is the half-open interval
between adjacent offsets. Keys are strictly increasing in unsigned lexicographic
byte order; prefixes sort before their extensions. Therefore only the first key
may be empty, and duplicate keys are invalid. N=0 is an empty column with P=0 and
one zero offset; N=1/P=0 encodes the distinct, valid empty key.

`EncodeByteKeys` takes borrowed sorted keys and owns its output bytes, reserving
the exact encoded size. It rejects an internal build contract violation with
`UnexpectedError`. `ByteKeyBlockView` checks dimensions and all offsets before
borrowing any key, then checks strict order. Invalid stored structure raises
`DataFormatBroken`; unknown versions/flags raise `Unsupported`. An invalid ordinal
passed to KeyAt is an internal caller error. No exception is converted to a miss.

The complete dictionary can privately rebind key columns validated at open across
its complete immutable components. Ordinary raw/prefix/block constructors still
validate their complete inputs.

The validated view retains only a span and count. KeyAt, Find, LowerBound and
UpperBound allocate nothing; returned string_views borrow the original bytes.
The caller must keep them immutable, alive and pinned. Lower/upper bounds return
ordinals in [0,N], permitting later descriptor/range traversal without collecting
matching keys. Lookup is O(log N) byte comparisons; comparisons can scan a long
common prefix. Validation scans offsets and adjacent keys. Raw bytes are not
UTF-8 validated, normalized, case-folded, terminated or escaped.

The uint32 payload limit is representational, not a memory budget. Block assembly
must later enforce both count and byte limits and handle an oversized single key
explicitly. This primitive allocates the encoded column during construction;
it does not prove bounded external builds or remote I/O. Raw keys remain uncompressed
to support direct views. A separate [shared-prefix codec](byte-prefix-column.md)
reuses this column for suffixes when smaller.
Structural checks cannot detect every valid-byte mutation;
integrity belongs to the enclosing component.

Tests specify fixed bytes independently and compare lookup with a separate
unsigned-byte loop. They exercise 511/512-term blocks, all byte values, embedded
NUL, UTF-8 examples, 70,001-byte common prefixes, empty/missing keys, full fixture
truncation, invalid ordinals and 10,000 deterministic mutations. Accepted mutated
columns must round-trip to exactly the same bytes. Successful construction and
lookup are tested with C++ scalar heap allocation disabled.
Oversized key/total payload rejection uses an untouched 4 GiB anonymous mapping,
without allocating or reading 4 GiB of physical data.

## Byte dictionary block

`EncodeByteBlock` attaches posting metadata to a nonempty raw or shared-prefix
key column (1–512 terms), followed by (N+1) little-endian
uint16 descriptor offsets, followed by N descriptors. Offsets are relative to
the first descriptor, start at zero, and match every decoded record boundary.
The final offset covers the entire descriptor tail, without gaps or extra bytes.
`PrefixByteKeysEncodedSize` recognizes both column layouts and computes the extent
so the block reader can split the two sections before validating them.

Descriptors use the existing numeric v1 encoding and shared validation:

- Singleton: uint64 DF=1, uint8 kind=1, uint32 docID (13 bytes).
- External posting: uint64 DF>1, uint8 kind=0, uint64 entry offset, uint64 length,
  uint32 minimum docID, uint32 maximum docID (33 bytes).

The shared codec in term_descriptor.h keeps the document domain, DF, inline
singleton and external-region rules identical for numeric and byte keys. Numeric
block bytes are unchanged. Writers validate descriptors before appending them;
readers validate records against the supplied document count and posting-entry
length. Posting payload remains the responsibility of PostingCursor. Existing
partial-read integrity limitations still apply.

`ByteBlockView` borrows the key column and descriptor section without expanding
either table. Find binary-searches keys and directly accesses the matching record
through the ordinal table. Select returns a lazy cursor over open/closed/optional
byte-order bounds; copied cursors advance independently. Returned keys/cursors
need the immutable source bytes, but do not need the original View object.
Find borrows the caller key; a range key may borrow its caller-provided scratch
until the next modification. Construction and point lookup allocate nothing;
compressed range traversal and UTF-8 validation reconstruct only the current key
in reusable query scratch. Raw range keys still borrow encoded bytes. Descriptor
offset overhead is at most 1,026 bytes per block, with at most 16,896 record bytes.

Tests connect found descriptors to real posting cursors, including a 700-document
list spanning multiple compressed blocks, shared references, inline singletons,
1/2/511/512 terms, a 70,001-byte key and independent range oracles. Corrupt offsets,
record kinds/domains/references, truncated blocks and 10,000 mutations exercise
failure propagation and canonical round trips. Existing numeric fixed-byte and
query tests also run after extracting the shared descriptor codec.

These codecs do not own whole-index directories, caches or public key types.
The dictionary builder partitions by count and its raw byte upper bound, rejecting
oversized individual keys. Encoding materializes the key column and may relocate
it when reserving the descriptor tail; it is not a bounded external build.

## Positioned byte descriptors (directory v2)

The key column and uint16 ordinal table are unchanged. Each v2 descriptor appends
`position_offset:u64, position_length:u64` to the v1 record, giving 29 bytes for
DF=1 and 49 bytes for DF>1. The position offset is relative to the positions entry;
the posting offset remains relative to the postings entry. Singleton docIDs stay
inline with a zero posting reference but still require an external positions
reference. At 512 terms the descriptor tail is at most 25,088 bytes, within u16.

`EncodeByteBlock` and `ByteBlockView` select the layout from optional position-entry
length supplied by the directory. Absence selects v1; presence selects v2. Writers
reject missing or unexpected per-term references instead of silently dropping
positions. All references are checked against their corresponding entry extent
using subtraction to avoid overflow. Positions need at least
`ceil(DF/256)` bytes, one compact all-zero group per posting block; external positioned
postings need their directory header plus at least 15 bytes per posting block.
The document domain is checked before these arithmetic operations. Dictionary
validation does not read either payload.

`ByteTermDescriptor` adds an optional Region to the shared byte-key base; numeric
descriptors remain unchanged. Views/cursors retain a layout flag alongside
borrowed column views. Find and range traversal return both references and
continue to work after the original View is destroyed. Compressed range keys use
caller scratch as described above. The cached posting-batch representation does
not grow. Positioned builders and Engine loading select these descriptors from
the directory capability, independently of the raw/prefix key-column choice.

Tests cover exact v2 bytes, v1/v2 mismatch, singleton and multi-document references,
512 terms, long keys, u64 endpoints, truncated/corrupt references, 10,000 mutations,
allocation failure and allocation-free lookup/ranges. The actual Tantivy position
comparison now follows a decoded byte term through posting ordinals, document
references and position lists, including singleton terms. The positioned Engine and Phrase differential suites separately exercise the
complete query path.

## Compact posting descriptors

The private block encoder can select compact descriptors when the complete tail
is smaller than the legacy offset table and descriptors. The key column is unchanged.
Its first two descriptor bytes are `0xffff`; legacy blocks always start with zero.
The marker is followed by the same five-column encoding used by numeric blocks:
45 bytes of bases/widths and fixed-width rows for DF minus one, minimum docID,
maximum-minus-minimum docID, posting offset and posting length. There is no
per-term descriptor offset table. Numeric wire bytes remain unchanged.

For positioned blocks, N little-endian (offset, length) pairs follow those rows,
16 bytes per term. Their extent follows from the outer position capability and
term count; positions remain uncompressed in this step. The full block constructor
checks every posting domain, canonical column base/width and position reference.
Find and independent cursors use ordinal addressing without allocation. The full
immutable dictionary can privately rebind already-validated rows.

Sorted byte index builders enable the compact choice and record L1 v3/v4 when
any block uses it. The reader rejects compact blocks under a legacy v1/v2 directory.
The internal encoder argument also retains explicit legacy output for compatibility
tests; it is not a user build parameter or a new engine.
See the implementation plan.


## Fixed-width key column (version 3)

The byte-key primitive also accepts `version=3, flags=0, count:u16, stride:u32`,
followed immediately by `count * stride` key bytes. Header integers remain little-endian.
There is no offset table. `stride` is the length of each key, not the total payload.
Count is at most 512; the total payload must still fit uint32. An empty column requires
zero stride. One empty key is valid; multiple empty keys violate strict ordering.
Construction checks the complete extent and strict unsigned-byte key order; the extent
helper needs only the eight-byte header. Lookup reads stride from the immutable header
and uses multiplication, without expanding keys or adding a per-key table.

The private encoder argument permits this format only when every key has the same
length; variable keys use version 1 or the narrow-offset version 4 when enabled. The shared-prefix wrapper may contain a fixed
suffix column. Actual index writers enable it and advertise directory v5/v6 when any
block uses it. Direct codec callers can still explicitly generate legacy columns.
Older directory versions reject a fixed column when the block is decoded.
See the fixed-key plan for integration and evidence.


## Narrow-offset key column (version 4)

Version 4 has the same eight-byte header as version 1: codec 4, zero flags,
count:u16, payload_bytes:u32. Its `(count+1)` offsets are little-endian uint16;
the payload starts at `8+2*(count+1)`. The complete suffix/key payload must fit
65,535 bytes, including the final offset. Payload 65,536 and above retains the
32-bit table. First/last offsets, monotonicity, exact extent and strict key order
are checked just as for v1; a v4 header claiming a larger payload is malformed.
No decoded table is retained, and borrowed key lifetime is unchanged.

The internal encoder capability selects v4 only when enabled; a permitted fixed
column still wins for equal-length keys because it has no offset table at all.
A full 512-key variable block saves 1,026 bytes of offsets. Shared-prefix wrappers
may contain v4 suffixes, and the prefix planner accounts for the extra saving if
removing a prefix takes the payload below the uint16 threshold. This is an
internal format capability, not a new user build parameter or engine.

Actual sorted writers record directory v7/v8 when any block uses narrow offsets.
The reader rejects v4 columns under a v1–v6 directory before exposing their terms;
old readers reject v7/v8 explicitly. Direct codec callers can continue producing
legacy bytes for compatibility fixtures. Positions and posting codecs are unchanged.
