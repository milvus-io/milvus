# Inline numeric term payload

This private payload is intended for small dictionaries stored directly inside
`index_directory`. It has no dictionary blocks, tree, or separately stored key
values for bool. The enclosing directory must supply a format discriminator,
logical key type, term count, document count, and posting component length.
All numeric types can embed this payload in the directory below. Bool always
uses it; other numeric types select it by complete encoded directory size.

Keys are unique and ordered by the existing numeric order-key semantics. The
payload starts with a key column, followed by one existing numeric term descriptor
per key in the same order. There is no per-term key tag or redundant type field.

| Logical type | Key column |
| --- | --- |
| bool | One presence byte: bit 0 means false, bit 1 means true; other bits must be zero |
| int8 / int16 / int32 | 1 / 2 / 4 little-endian bytes per signed two's-complement value |
| int64 / float64 | 8 little-endian bytes per existing int64 order key |
| float32 | 4 little-endian bytes per canonical IEEE binary32 bit pattern |

Bool descriptors appear for false then true when present. No descriptor is
written for a missing value. Empty bool payloads contain one zero byte; empty
other numeric payloads contain no bytes. Term count must agree with the bool
mask. False and true posting references are independent and may overlap in their
document membership; neither is the complement of the other.

Float32 must round-trip through the existing promoted numeric order key without
loss. Negative zero and signaling-NaN wire encodings are rejected before floating
conversion. Quiet-NaN sign/payload and infinities retain existing term-order
semantics. NumericRange semantics are unchanged by physical key encoding.

The descriptor encoding is shared with the sorted numeric format: 13 bytes
for a singleton (`DF`, singleton tag, docID), or 33 bytes for an external posting
(`DF`, external tag, offset, length, minimum and maximum docID). Descriptors are
validated against document and posting domains. Large postings remain external.
This payload alone does not verify referenced posting contents or host checksums.

The borrowed view validates without allocating expanded arrays. Bool lookup is
constant-sized. Other numeric lookups binary-search the fixed-width key column,
then walk the preceding descriptor prefix; iteration decodes each descriptor
once. The enclosing inline byte budget must bound that prefix-walk cost. Lookup
returns the same logical int64 order keys as existing numeric executors.

MeasureInlineNumericTerms validates and computes exact payload bytes without
allocating. The enclosing build policy must include its own directory header and
any routing metadata in the inline byte budget. Encode allocates one output
buffer. View/cursors borrow immutable bytes, and the view must outlive its cursors.
Builder errors use UnexpectedError, invalid payloads use DataFormatBroken,
unknown reader key types use Unsupported, and cancellation remains FollyCancel.

## Inline numeric directory

Inline builds use format version 1, dictionary kind 3 (OnDemand) or 4
(InlineResident), the existing numeric logical key tag, and comparison version 1. The first 48
bytes keep the common directory prefix: magic, version, kind, key type,
comparison version, document count, term count, dictionary bytes, posting bytes.
Dictionary bytes must be zero. Offset 48 holds the four-byte little-endian
payload length; the typed payload starts at offset 52. Total length must match
exactly. For bool, an empty directory is 53 bytes; two singleton terms need 79 bytes;
two external posting descriptors need 119 bytes, independent of row count. Other
numeric empty directories are 52 bytes. Keys retain their 1/2/4/8-byte widths.

The component contract retains a zero-length dictionary entry. It contains no
blocks and causes no source reads. Posting offsets remain relative to Avocet's
posting component; the host still owns packed entry offsets and checksums.
Resident pins all components and checks complete entry CRCs before open returns;
The directory kind persists that choice; LoadConfig cannot override it. Bool
has no blocks, so max_byte_block_bytes does not constrain its builds.

New readers also accept the old numeric kinds 1 (sorted) and 2 (BlockTree) through
existing readers. Old readers reject the new kinds as unsupported. No scalar
version 0–5 route changes: this format belongs to the still-developing scalar
version 6 implementation. This is forward reading compatibility, not proof of
mixed-binary upgrade or downgrade support.


## Build selection

`BuildSpec.max_inline_dictionary_bytes` defaults to 4096 bytes and includes the
52-byte header. Equality fits. Zero disables non-bool inline builds; bool keeps
its fixed inline layout. Bytes/Utf8 selection is unchanged. The build budget is
not a wire field or a runtime override; the persisted dictionary kind is sufficient.
Above the budget, Resident uses sorted L1/L2 with kind 5. Old numeric BlockTree files remain readable. The
writer's four-byte payload length is also respected.

Selection scans records using a bounded key table. The first document costs the
fixed key width plus a 13-byte singleton descriptor; seeing a different document
for that key adds 20 bytes. Repetitions in the same document cost nothing. This
computes the exact encoded size without building posting lists, and stops as soon
as the budget is exceeded. The table has at most (budget-52)/(key width+13) entries;
it stores one docID and a multiple-document flag per key, never all document IDs.
This is an encoded-size policy, not a total build-memory limit.

Queries borrow the encoded directory. IN sorts the requested numeric order keys
once and scans directory descriptors once, avoiding repeated descriptor-prefix
walks; bool retains its two-bit selection. Range scans descriptors in key order.
External postings are batched by max_range_terms_per_batch and existing byte
budgets. Resident keeps the full lease.
