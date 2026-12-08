# Shared-prefix byte-key column (private codec)

Sorted Bytes/Utf8 block writers select this codec when smaller than raw keys.
Existing raw artifacts stay readable without rewriting.

## Wire layout

A raw [version-1, fixed-width version-3, or narrow-offset version-4 column](byte-key-column.md) is accepted directly. A prefix column
starts with its own version 2, independent of the enclosing directory version:

| Offset | Width | Meaning |
| --- | --- | --- |
| 0 | 1 | Column version 2 |
| 1 | 3 | Reserved, all zero |
| 4 | 4 | Shared prefix byte count P, unsigned little-endian |
| 8 | P | Common prefix bytes |
| 8 + P | variable | Complete flags-zero suffix column: raw v1, fixed-width v3, or narrow-offset v4 |

The nested column must contain 2–512 strictly ordered suffixes. A version-3 suffix
column stores stride rather than total payload length; expanded domain checks use
`count * (prefix_bytes + stride)`. P must be positive.
An empty first suffix is valid: the first complete key then equals the prefix.
There is no recursive nesting. The sum of **complete** key sizes remains at most
UINT32_MAX, as in the raw format; compression does not widen that domain.
Prefix and suffix are arbitrary bytes, including NUL and non-UTF-8 sequences.
A prefix may split a UTF-8 scalar; logical validation must preserve that boundary
when checking complete-key validity, rather than treating both pieces as independent text.

`EncodePrefixByteKeys` validates the same count/order/extent contract as the raw
encoder before inspecting the common prefix. The longest common prefix of the
first and last sorted key is common to every key. It uses the prefix encoding
only when the complete encoded column is smaller. Normally this requires
`(N-1)*P > 8`; with narrow offsets enabled, a prefix that moves the variable suffix
payload from above 65,535 bytes to at most that limit additionally saves `2*(N+1)`
offset bytes. This table saving does not apply to fixed-width columns, which
have no offset table. Equal-length full keys/suffixes still prefer version 3.
Variable columns select v4 when permitted and the suffix payload fits, otherwise v1.

`PrefixByteKeysBuildSize` validates the same inputs and computes the exact encoded
key-column size without allocating. Sorted dictionary build planning uses this
size plus a legacy descriptor upper bound when reserving its output buffer;
compact descriptors can only reduce that bound. Block boundaries still use the
original raw-size budget, so this reservation change does not change stored bytes.

The writer builds the suffix column using `EncodeByteKeys`, then inserts the
header and prefix. This can relocate that temporary vector once; it does not
expand keys on load. It enforces the old wire limits; callers still need to enforce a runtime block
budget. It is not a new external-memory build algorithm. A reader permits a shorter
valid common prefix too; accepted bytes need not be the writer's canonical form.

## Reading and ownership

`PrefixByteKeyBlockView` borrows immutable source bytes. Its members are one
prefix string_view and the existing suffix view. Construction validates the
prefix extent, nested version/flags, counts, offsets, strict suffix order, and
expanded byte domain. Neither construction nor successful queries allocate.

`Prefix()` and `SuffixAt(ordinal)` expose separate pieces, never pretending a
suffix is a full key. `Find`, `LowerBound`, `UpperBound`, and `CompareKeyAt` take
complete caller keys. They compare the common prefix once, then use the existing
suffix binary search. Prefix mismatches skip suffix comparisons. An ordinal
error is checked even when the queried prefix differs.

`PrefixByteKeysEncodedSize` accepts a span containing the outer prefix and the
nested eight-byte header, and computes the full column extent without requiring
the suffix payload. Callers must check that extent before slicing. The view itself
requires exactly the full column; it rejects truncation and trailing bytes.

Unknown versions/reserved bits yield `Unsupported`. Malformed stored dimensions,
order, or extent yield `DataFormatBroken`; bad internal build input/ordinals yield
`UnexpectedError`. Existing SegcoreError values are not caught or flattened.
There is no checksum in this primitive. A mutation that leaves valid structure
can remain valid and change keys; enclosing component integrity still owns that.

## Verification and block integration

Tests include independent fixed bytes, old raw files, exact savings/fallback,
unsigned-byte comparison oracles, 511/512 keys, a 70,001-byte prefix, binary and
UTF-8 split prefixes, no-allocation queries, truncation at every byte, invalid
nested versions/flags/counts/offsets, 10,000 mutations, and uint32 extent overflow.
An untouched 4 GiB mapping checks build rejection before reading huge keys;
a small encoded body checks rejection of an oversized expanded key domain.

ByteBlock uses this extent parser and compares boundary keys without copying.
Find borrows the caller key. Range output reuses caller-provided scratch for one
complete key. UTF-8 validation checks the shared prefix body once; when the prefix
ends in non-ASCII bytes, it retains its final scalar (at most four bytes) with each
suffix for validation. That scalar may be complete or split by the prefix boundary.
Only this tail plus the current suffix needs scratch; an ASCII prefix boundary and
raw columns borrow suffix bytes directly. The same strict UTF-8 validator checks
both the shared body and every remaining key part, preserving cancellation and
DataFormatBroken errors. See the validation measurements.
The outer query owns scratch across blocks, and posting batches copy only metadata.
See the integration plan for host/legacy validation and measured limits; standalone
codec tests alone are not that evidence.


The optimized prefix-bound search dispatches on uint16/uint32 offset width once
before its short-word search loop. Both paths avoid reading beyond each suffix;
protected-page tests cover all 1–17 byte query widths and short variable keys.
