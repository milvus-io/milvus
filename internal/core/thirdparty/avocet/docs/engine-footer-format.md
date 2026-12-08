# Engine footer v1

This is the metadata codec for the published design B component migration. It is
not yet emitted or consumed by the public Engine or Milvus Reader. The existing
`AVOCETIX` directory and its readers remain unchanged. Do not rename that entry
and assume it is a footer: it also contains dictionary data.

The new `engine_footer` is the last entry emitted by Engine. The host may append
family entries before finishing its V3 directory. The host owns entry names,
offsets, lengths, checksums, encryption and publication. Footer encoding performs
no I/O and does not publish anything.

## Byte layout

Exactly 72 bytes, all integers unsigned and little endian. There are no pointers,
variable-length fields, keys, descriptors or terms-index bytes. Integers are read
without assuming input alignment. Footer, comparison and dictionary-encoding
versions currently accept only 1.

| Offset | Width | Field |
| ---: | ---: | --- |
| 0 | 8 | ASCII `AVOCETFT` |
| 8 | 4 | Footer version |
| 12 | 1 | Logical key tag |
| 13 | 1 | Loading policy: 1 Pinned, 2 OnDemand |
| 14 | 1 | Dictionary format |
| 15 | 1 | Capability bits: bit 0 positions present; all other bits unsupported |
| 16 | 4 | Key comparison version |
| 20 | 4 | Dictionary encoding version within the selected format |
| 24 | 8 | Document count |
| 32 | 8 | Distinct term count |
| 40 | 8 | `dictionary` plaintext byte length |
| 48 | 8 | `dictionary_index` plaintext byte length, zero when omitted |
| 56 | 8 | `postings` plaintext byte length |
| 64 | 8 | `positions` plaintext byte length, zero when omitted |

Key tags reuse the existing logical types: 1 Int64, 2 Bool, 3 Int8, 4 Int16,
5 Int32, 6 Float64, 7 Float32, 8 Bytes, 9 Utf8. Comparison version 1 retains the
existing integer ordering, floating-point signed-zero/NaN rules and unsigned
lexicographic byte ordering. Changing component layout does not change comparison
semantics. Dictionary encoding version is separate from the old `AVOCETIX`
version; an old directory must not be reinterpreted as new dictionary bytes.

The C++ value uses the existing numeric/byte key enums in a variant, `ReadPolicy`,
`DictionaryFormat`, and an optional position length. It does not retain a second
capability boolean that can disagree with the optional entry.

## Supported combinations

| Dictionary format | Tag | Key types | Loading mode | dictionary_index |
| --- | ---: | --- | --- | --- |
| BoolSlots | 1 | Bool only | Pinned or OnDemand | Absent |
| Flat | 2 | All except Bool | Pinned or OnDemand | Absent |
| SortedBlocks | 3 | All except Bool | OnDemand | Required, nonzero length |
| BlockTree | 4 | All except Bool | Resident | Absent |

These identifiers describe dictionary structure, independent of loading mode.
They are not the old `DictionaryKind` identifiers. The old SortedResident and
inline directory variants remain readable through the old format; they are not
new footer formats. The [BlockTree body codec](block-tree-component-format.md) now combines blocks and
terms index in one component; other new dictionary-body codecs and public
writing/loading migration remain outstanding.

Positions are currently supported only for Utf8, matching the public Builder.
Capability presence remains meaningful for an empty index: present with length
zero requires an empty positions entry; absent requires no positions entry and a
zero stored length. A later extension to other key types must explicitly add the
capability and its decoding support.

Document count is at most 2^32 because docIDs are uint32. Zero documents imply
zero terms. Bool has at most two terms. Term count cannot exceed dictionary byte
length: every current format consumes at least one byte per term. Zero terms
require zero posting and position lengths. Footer does not impose a minimum
empty dictionary size; the selected body codec validates its own header and
structure. Counts and lengths are not added together, avoiding overflow from
untrusted component sizes.

## Validation and ownership

`EncodeEngineFooter` returns a fixed array. `DecodeEngineFooter` returns an owned
metadata value, borrowing the input only during decoding. Successful calls
allocate no heap storage and have fixed bounded work. They do not need an I/O or
cancellation context; loading/writing callers must perform their usual checks.

- A size other than 72, wrong magic, invalid known-field combination, invalid
  counts, or a position length without capability raises `DataFormatBroken`.
- With the correct size and magic, unknown versions, key/mode/format tags or
  capability bits raise `Unsupported`.
- Invalid internal encoder arguments raise `UnexpectedError`. They are not
  request-content validation failures.
- All failures use the existing typed `SegcoreError`; none is stringified or
  remapped by the codec.

The host/container CRC is authoritative. A footer field changed to another valid
value is not detectable by this codec alone. Future source preparation must
validate the complete footer CRC, exact entry inventory and declared lengths
against actual sources before trusting these fields. Dictionary, posting and
position contents need their own existing validation. A valid footer is not a
valid index.

## Migration gates still outstanding

1. Write Resident terms index and blocks together in `dictionary`, small
   dictionaries in `dictionary`, and optional first-key lookup in optional
   `dictionary_index`; write metadata-only footer last.
2. Prepare the new component inventory and cache slots, preserving independent
   mode selection, admission, CRC verification, async I/O and pinned lifetimes.
3. Read legacy AVOCETIX and new footer layouts with explicit precedence. Reject
   contradictory inventories; never hide a corrupt new footer by falling back.
4. Update host entry mapping and bounded inspection, then exercise all four
   families, failure/retry paths, old files and complete performance gates.

The golden fixture, combination matrix, malformed inputs, 10,000 random round
trips and protected-page checks live in `tests/engine/engine_footer_test.cpp`.
