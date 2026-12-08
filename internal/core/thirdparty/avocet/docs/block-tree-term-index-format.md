# BlockTree terms index

New builds write `AVOTIP` version 2. The reader also accepts version 1. These are
Avocet formats, not Lucene file interchange formats. Version 2 uses Lucene103's
three child-label representations and tie preference; it retains Avocet's
compressed labels and preorder subtree extents for allocation-free validation.

## Version 2

The eight-byte header is `AVOTIP`, version byte 2, flags byte 0. All fixed-width
integers below are unsigned little-endian. Varints are canonical unsigned base-128
integers, using the existing BlockTree varint codec.

Each node contains, in order:

| Field | Encoding |
| --- | --- |
| Widths and routing | One byte: bits 0–2 = subtree/child width minus one; bits 3–5 = floor-pointer width minus one; bits 6–7 = routing kind |
| Complete subtree bytes | Subtree width bytes, including this node and all descendants |
| Compressed label length | Varint, at most UINT32_MAX |
| Child count | Varint, 0–256 |
| Floor count | Varint, 0–257; zero means a routing node without a block group |
| Compressed label | Label-length bytes |
| First floor pointer | Floor-pointer width bytes, absent when floor count is zero |
| Remaining floors | Each has a one-byte lower label followed by a floor-pointer width offset |
| Minimum child label | One byte, absent for leaves |
| Routing byte count and routing bytes | Present only for two or more children; count is 1–32 |
| Child pointers | Child-count relative offsets, each subtree width bytes |
| Descendants | Child subtrees in increasing label order |

A root has an empty label and a block group. Other labels are nonempty. A node
without a block group has at least two children. The first child starts exactly
after the current node's own bytes; subsequent child subtrees are contiguous and
must exactly cover the advertised subtree extent. Each child's leading label
must agree with the parent's routing table. Root extent covers the entire entry.
Floor pointers are strictly increasing and within the dictionary; later floor
labels are strictly increasing. The dictionary view separately verifies actual
prefix/group/floor binding against dictionary blocks.

Routing codes match the Lucene103 choices:

- **2, bitmap:** bit zero represents the minimum child label; set bits identify
  existing children. Rank is computed with popcount without expanding the bitmap.
- **1, label array:** all existing labels except the minimum, in increasing order.
- **0, absent-label array:** maximum label followed by missing labels strictly
  between minimum and maximum, in increasing order.

The writer chooses the smallest routing byte count, preferring bitmap, then label
array, then absent-label array on ties. Leaves and single-child nodes use code 0
without a routing table. Subtree/child width is the minimum 1–8 byte width fitting
the complete subtree after accounting for pointer width itself. Floor width is
the minimum fitting that node's largest dictionary offset.

Opening validates routing tables once and retains borrowed bytes only. Lookup
parses bounded node fields and searches the selected routing representation;
it does not repeat routing-order validation or allocate nodes/offset arrays.
Matches borrow their floor table and keep its pointer width, not a decoded copy.

## Compatibility

Version 1 uses the original 16-byte node header and 8-byte pointers. Its reader
and independent byte fixtures remain. New readers accept either version; old
readers reject version 2 as Unsupported. Unknown versions or header flags are
Unsupported; corrupt payloads of known versions are DataFormatBroken. There is
no automatic fallback or on-load rewrite. The enclosing engine layout and its
scalar-version gate are unchanged by this codec revision.

Reference: [Lucene103 TrieBuilder](https://github.com/apache/lucene/blob/releases/lucene/10.3.1/lucene/core/src/java/org/apache/lucene/codecs/lucene103/blocktree/TrieBuilder.java).
