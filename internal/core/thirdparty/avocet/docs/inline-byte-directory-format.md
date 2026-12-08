# Inline Bytes/Utf8 directory

This codec stores a small ordered dictionary directly in `index_directory`.
There is no dictionary block, tree, key-offset array or separate dictionary body.
The public builder chooses this layout when its complete encoding fits
`BuildSpec.max_inline_dictionary_bytes` (default 4096; zero disables it). Existing
byte layouts remain readable; larger dictionaries retain their selected external layout.

All integers are little-endian. The common prefix occupies bytes 0–47:

| Offset | Width | Field |
| --- | --- | --- |
| 0 | 8 | `AVOCETIX` |
| 8 | 4 | Format 1 without positions; 2 with positions |
| 12 | 1 | Dictionary kind 3 (OnDemand) or 4 (`InlineResident`) |
| 13 | 1 | Key type 8 (`Bytes`) or 9 (`Utf8`) |
| 14 | 2 | Comparison version 1 |
| 16 | 8 | Document count, at most 2^32 |
| 24 | 8 | Term count |
| 32 | 8 | Dictionary component length, always zero |
| 40 | 8 | Posting component length |
| 48 | 4 | Payload byte length, excluding the entire header |
| 52 | 8 | Position component length, format 2 only |

The payload starts at byte 52 (v1) or 60 (v2). Each term stores:

1. A u32 key byte length, followed by the original key bytes. Empty keys and embedded
   NUL bytes are allowed. Keys are strictly increasing in existing byte-string order.
   Utf8 validates each complete key without normalization or replacement.
2. The existing posting descriptor: u64 DF and u8 kind, then either an inline u32
   docID (DF=1, kind=1; 13 bytes total), or u64 posting offset/length and u32 min/max
   docID (DF>1, kind=0; 33 bytes total).
3. For v2, u64 position offset and u64 position length (16 bytes). Position data
   remains in its separate component even when the posting docID is inline.

Offsets reference their respective component, never the host's packed file.
A complete directory occupies `header + sum(4 + key_bytes + descriptor_bytes +
position_reference_bytes)`. The measurement API validates terms and returns this
size without allocating. A payload larger than u32 is rejected. Byte length is
used by the existing build-time inline budget; there is no 512-term
block restriction. Both loading policies use the same payload. Resident opening pins all components. The persisted kind determines the loading behavior.

The reader validates exact lengths, counts, sorted unique keys, UTF-8, document
bounds, descriptor discriminants, and posting/position reference domains. Empty
indexes cannot reference nonempty posting/position components. The private codec
accepts positioned Bytes as the existing ByteBlock codec does; this does not add
positions capability to the public Bytes engine. This layer does not validate
posting or position bodies, run phrase queries, or verify an outer component CRC.

The borrowed view keeps no expanded keys/descriptors. Point lookup and range
iteration scan encoded terms without allocation or I/O; point lookup is linear in
the bounded directory, not a large-dictionary search strategy. Metadata must stay
immutable and alive; cursors additionally borrow the view, range bounds and context.
Cancellation is checked during validation, encoding and cursor scans. Encoding
allocates one output vector after exact measurement; allocation failure unwinds
without publishing any component. Unknown formats/kinds/types raise `Unsupported`,
invalid stored data raises `DataFormatBroken`, invalid private build input raises
`UnexpectedError`, size overflow raises `InsufficientResource`, and cancellation
preserves `FollyCancel`. Outer engine allocation-error translation is not exercised
by this private codec test.
