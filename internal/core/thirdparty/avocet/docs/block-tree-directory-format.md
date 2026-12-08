# BlockTree directories (v1–v3)

This directory selects the Resident BlockTree layout. Public Bytes/Utf8 builds
use it above the inline budget unless FST is selected. Numeric builds now use
SortedResident; old numeric BlockTree files remain readable. It uses the existing directory component;
there is no extra manifest, mode field, terms-index component or host storage path.
All integer fields are little-endian.

| Offset | Field | Width |
| --- | --- | --- |
| 0 | Magic ASCII AVOCETIX | 8 |
| 8 | Format version: 1 legacy, 2 Utf8 positions, 3 narrow numeric keys | u32 |
| 12 | Dictionary kind: 2 (BlockTree) | u8 |
| 13 | Existing logical key type | u8 |
| 14 | Comparison version: 1 | u16 |
| 16 | Document count, including documents with no keys | u64 |
| 24 | Term count | u64 |
| 32 | Dictionary component bytes | u64 |
| 40 | Posting component bytes | u64 |
| 48 | Embedded terms-index bytes | u64 |
| 56 | Position component bytes, present only in version 2 | u64 |
| 56 or 64 | Complete BlockTree terms index | variable |

Key tags retain their existing meanings: 1 Int64, 2 Bool, 3 Int8, 4 Int16,
5 Int32, 6 Float64, 7 Float32, 8 Bytes, 9 Utf8. C++ descriptions use a variant of
the existing NumericKeyType and ByteKeyType enums. Version 1 numeric keys retain
the ordered eight-byte encoding. Version 3 uses 1 byte for Bool/Int8, 2 for Int16,
and 4 for Int32/Float32; Int64/Float64 remain version 1. Integer keys flip their
native-width sign bit and use big-endian byte order. Float32 keys use native
IEEE binary32 bits: complement negative bits and flip the sign bit for positive
values. Negative zero is canonicalized to positive zero; signaling NaNs are
quieted by the existing Float32-to-Float64 promotion before encoding. The reader
rejects stored negative zero and signaling NaNs. Logical floating order,
canonicalization, NaN payloads and comparison version do not change.
Bytes and Utf8 use their existing raw byte/scalar-order semantics. Actual key
validation belongs to the dictionary owner, not this metadata-only view.

Version 3 has the same 56-byte header layout as version 1, forbids positions,
and accepts only the five narrow numeric types. Directory/key-width mismatches
are malformed data; an older reader rejects the new directory version. Public
Bool builds still use the inline presence mask, not a BlockTree. Numeric range
bounds retain their existing int64 order-key representation; narrow readers
round a bound to an adjacent representable key and adjust inclusivity by comparing
it with the original bound. This also handles boundaries between Float32 values,
limits outside narrow integer domains and the negative-zero gap.

Version 2 is valid only for Utf8. A position length of zero still declares the
capability and requires the positions component. Version 1 never implies an
optional positions component. The number of terms cannot exceed the dictionary
byte size, documents cannot exceed 2^32, and nonempty terms require documents.
Every positioned term needs at least one position byte (a compact all-zero
singleton group); `terms <= position_bytes` checks this necessary lower bound.
These checks do not prove posting or position payload validity.

An empty dictionary has exactly the 13-byte empty root block, root offset zero,
zero posting bytes and zero position bytes if positions are present. Its terms
index has exactly one value and one floor. A nonempty dictionary retains its
post-order blocks and may have a nonzero root offset. No root field is repeated
in this header: RootOffset derives it from the embedded index's empty-prefix
mapping. The root must leave room for at least a block header in the declared
dictionary component.

BlockTreeDirectoryEncodedSize validates only the fixed header and computes the
full size with overflow checks. It does not access index payload or validate
all semantic counts. BlockTreeDirectoryView requires exactly that extent,
validates counts/capability and the complete embedded terms index, and borrows
immutable bytes without node expansion or heap allocation. Root lookup and
getters do not retain a context or allocate. The owner must keep the directory
pinned, match all actual component lengths, bind the actual dictionary/floors,
compare the actual term count, and validate logical keys before exposing queries.

Encoding reserves one output buffer and checks cancellation while copying index
bytes in 64 KiB chunks. Input metadata and index bytes remain unchanged on
failure. Encoded output is not yet covered by a total build-memory budget.
Invalid internal descriptions raise UnexpectedError; malformed embedded index
bytes preserve DataFormatBroken/Unsupported from their existing decoder. Stored
structural errors raise DataFormatBroken, unknown versions/kinds/key types or
comparison versions raise Unsupported, and cancellation preserves FollyCancel.

The BlockTree reader accepts v1 for all nine key types, v2 for Utf8, and v3
for narrow numeric keys. Other directory kinds are Unsupported. No reader guesses
a missing kind or converts one layout into another. Component integrity and I/O
remain the enclosing loader's responsibility.
