# MEP: Partial loading for STL_SORT scalar indexes

- **Created:** 2026-12-10
- **Author(s):** @congqixia
- **Status:** Under Review
- **Component:** Index
- **Related Issues:** [#56763](https://github.com/milvus-io/milvus/issues/56763)

## Summary

Scalar engine version 7 preserves the global key order of STL_SORT. The
writer splits the completed index into independently loadable key blocks
and forward blocks inside one packed V3 artifact. The forward map still
maps original row IDs to global sorted positions. With warmup disabled, a
point predicate can often read one key block.
A reverse lookup normally reads a forward block followed by a key block.
The default block target is 8 MiB for both explicit indexes and system
primary key indexes.

## Motivation

With scalar index warmup disabled, a cold lookup currently loads the whole
sealed segment's STL_SORT cache cell. Even a request for a single row brings
in sorted data, reverse offsets and validity for the entire index. Segment
size therefore determines the size of the first read. A smaller cache unit
allows lookup and eviction to operate on the rows a query actually uses.

## Public Interfaces

Clients continue to request STL_SORT and use its existing predicate, pattern,
null and value lookup interfaces. HYBRID can select this layout for its sorted
child. The existing scalar index warmup policy controls when cache cells are
loaded. The default is synchronous warmup. Set
`queryNode.segcore.tieredStorage.warmup.scalarIndex` to `disable` to load on
demand.

### Optional index parameters

The v7 STL_SORT writer accepts these build parameters, including when HYBRID
chooses its sorted child. Existing index definitions use the size policy.

| Parameter | Values | Default |
| --- | --- | --- |
| `sort_block_strategy` | `size` or `rows` | `size`, or `rows` if only a row limit is supplied |
| `sort_block_bytes` | 65,536 to 2,147,483,647 bytes for `size` | 8,388,608 (8 MiB) |
| `sort_block_rows` | 1,024 to 2,147,483,647 coordinates for `rows` | 16,384 |

The lower bounds limit directory and cache overhead from tiny blocks.
Specify at most one integer limit and
match it to the selected strategy. For example, the following index definitions
select 2 MiB blocks and 32,768-row blocks respectively.

```json
{"index_type": "STL_SORT", "params": {"sort_block_strategy": "size", "sort_block_bytes": 2097152}}
```

```json
{"index_type": "STL_SORT", "params": {"sort_block_strategy": "rows", "sort_block_rows": 32768}}
```

The parameters travel with the index definition. Each cluster builds its own
artifacts at the negotiated scalar engine version. Versions through v6 use
the legacy layout even when the definition includes these parameters.
Changing the policy for existing artifacts requires rebuilding the index.

## Design Details

### Packed layout and coordinate domain

The existing builder receives all input batches together. It sorts the
numeric pairs once, or produces one ordered dictionary of strings and
their posting lists. Serialization splits these global sequences. Concatenating
the key blocks in directory order recovers the same ordered pairs or
dictionary entries as a single-cell build. Sorting never changes segment row
IDs. Ordinary array postings keep the parent row ID, even when elements
from one array occur in multiple key blocks. Nested fields use flattened
element coordinates.

| Packed entry | Contents |
| --- | --- |
| `sort_<id>_index_data` | A slice of globally sorted numeric pairs or a packed dictionary slice with global row IDs in its postings. |
| `sort_<id>_idx_to_offsets` | One int32 per original coordinate pointing to a global pair or dictionary ordinal. Reverse lookup is disabled for multivalued fields. |
| `sort_<id>_valid_bitset` | Validity for the same coordinates as the offsets, including the distinction between an empty array and NULL. |
| `__meta__` | Layout version, value type, coordinate count, nested flag and the two ordered directories. |

Key cells come first. Each `sort_blocks` record stores `start_ordinal`,
`index_length`, optional key bounds and the string format version when
applicable. Bounds may touch for equal numeric keys. String bounds use
byte arrays. A string boundary over 64 bytes or a non-finite numeric value
disables pruning for that cell. The forward cells follow, with
`start_row`, `num_rows` and `valid_count` in `sort_forward_blocks`.
The two sequences have independent cuts. An index without postings has
only forward cells. The V3 directory supplies physical byte ranges and CRCs.

The policy applies independently to each sequence. In row mode a key block
counts numeric pairs or string postings, and a forward block counts original
coordinates. In size mode the target includes pair padding, or the dictionary
header, offsets, strings and postings. Forward blocks count reverse offsets
and word-rounded validity bytes. A single dictionary entry and its posting
list stay together even when they exceed the target. Metadata, encryption
overhead and JSON existence data are outside these targets.

### Example with shuffled rows

Consider six rows with values `[60, 20, 50, 10, 40, 30]`. For illustration,
use three entries per block. Ordinals and row IDs start at zero.

| Cell | Logical interval | Stored entries |
| --- | --- | --- |
| Key 0 | Ordinals 0–2 | (10, row 3), (20, row 1), (30, row 5) |
| Key 1 | Ordinals 3–5 | (40, row 4), (50, row 2), (60, row 0) |
| Forward 0 | Rows 0–2 | 5, 1, 4 |
| Forward 1 | Rows 3–5 | 0, 3, 2 |

A predicate for 50 reads Key 1 and returns row 2. Looking up row 2 reads
Forward 0, obtains ordinal 4 and reads entry 1 of Key 1. With no rows
filtered out, `FindFirstN(2)` returns rows 3 and 1. The third distinct key
in Key 0 establishes `has_more`, so the scan stops before Key 1.
A scan never needs a merge across blocks, even when input rows are shuffled.

### Query I/O

With warmup disabled, opening the object reads the header, footer, directory
and metadata. The following describes cold payload accesses. A cache hit
avoids the corresponding read.

| Operation | Blocks visited |
| --- | --- |
| PK Contain | Binary search key bounds when available. Stop on the first hit without constructing a row bitmap. |
| PK FindFirstN | Scan key blocks in order until a further distinct passing key establishes has_more. Carry a numeric duplicate across cuts and retain the largest unfiltered original offset per key. |
| Equality, membership and range | Locate candidate intervals in global key order. Mark sparse matches from postings or scan forward blocks for dense matches. A repeated key may span multiple blocks. |
| Not equal and negative membership | Subtract matches from the valid coordinates. Multivalued arrays always use postings so a matching element excludes its entire row. |
| Null checks | Skip uniform forward blocks using valid counts. Mixed blocks supply the actual validity mask. |
| Lookup and gather | Locate forward cells by row and then key cells by ordinal. NULL has no second read. Gather resolves bounded windows and preserves callback order and string lifetimes. |
| String patterns | Scan key dictionaries, with prefix narrowing inside the block. |
| JSON path existence | The first cell owns the segment-wide existence bitmap and reads the missing-path sidecar when present. |

For single-valued fields, membership uses a strictly increasing list
of query keys, the form the plan parser produces, in place. It sorts
and deduplicates any other list once. For a single distinct numeric
IN value, the reader counts rows in blocks whose bounds both equal
that value. If those rows alone justify a scan, it prices the whole
run as an equality range. Partial boundary blocks cannot trigger this
shortcut.

Each pinned numeric key block searches only the query keys between
its first and last key, with the search of the v6 reader. A single
key in a block gallops from the previous match. Two or more keys run
branch-free binary searches of up to 64 keys in lockstep, so their
cache misses overlap. A group shares one search while its first and
last key take the same branch. When at least three quarters of the
keys of a group after its first start where the previous key's match
ends, the keys that follow gallop from the previous match, and the
same share decides again after every 64 keys. With the default block
size, a full key block holds a power-of-two number of entries, so
probe steps of 256 entries or more are odd: halving that size would
put the probes of each level into a few cache sets.

Each pinned string key block likewise searches only the query keys
between its first and last value. On the packed dictionary, two or
more keys with at least four dictionary values per key run the
lockstep search of the v6 string reader, which reads the offset and
then the bytes of each probed value in two prefetched passes per
level. Other lists gallop. The search runs where the dictionary
layout is known, so its probes read the dictionary directly instead
of through the layout interface.

Boolean membership checks the two possible values directly. Sparse
boolean exclusions can clear postings directly when validity is free.
With cold mixed blocks, the combined reads for validity and excluded
postings must fit both the forward scan and the opposite posting run
in bytes and batches. For long strings without directory bounds, the
first and last keys in each pinned dictionary bound the query subrange.

The reader merges adjacent matches within each pinned block and marks
sparse hits immediately. It can fill a bitmap range for a long string
posting after verifying that every row ID is consecutive. Repeated
rows and gaps use individual marks. An all-valid negative predicate
can flip the sparse bitmap in place. Coverage is tracked in key order
independently of scan selection, so excluding every indexed value
returns an empty result without reading validity.

For N coordinates, the v6 cost thresholds are N/16 rows per numeric scan
and N/32 units per string scan. A string dictionary entry costs four
units plus its posting row count. Only unmarked hits count toward a new
scan. A run adjacent to an already deferred interval can extend it
without another pass. At most 16 numeric or 32 string intervals are
deferred. The reader combines the scan and posting bitmaps and excludes
nulls from negative results. Both the cost estimate and scan skip
all-null forward blocks, preserving original row offsets.

If the dictionary size alone does not justify a string range scan, the
reader counts postings while each matching key block is pinned. It marks
sparse slices immediately. If an unmarked slice and the remaining keys
justify a scan, the reader stops opening key windows, releases its pins
and scans the entire interval. Rejecting the scan needs no second walk
over the keys.

The reader compares missing bytes and read batches, accounting for gaps,
pin windows, mapped block limits and encrypted cells. A dense scan may
add one batch of up to 8 MiB. Otherwise it must fit both costs of the
posting path. Reads already spent on string estimation or membership
cannot offset a later scan. String estimation credits only windows
beyond the current pin, including when the decision falls partway
through a window. For negative membership the posting path also
needs each missing mixed validity cell. A scan may fetch those same
cells in contiguous batches. When there are no outstanding key reads,
the estimator can stop once the missing data exceeds both budgets.

After multiple key windows, the reader checks residency again before
executing deferred membership scans. If later pins evicted the row map,
the fallback reopens only the blocks for deferred intervals and merges
those hits with the sparse bitmap. Residency can still change during I/O.

A full interval can use validity directly. For near-total numeric
coverage, the reader can clear the excluded rows if their key blocks
are resident. Uniform validity comes from the directory. For positive
matches, a validity shortcut that needs mixed blocks must fit the
postings budget in both bytes and reads. Each missing mixed block
requires a separate pin that also loads its row-to-ordinal map.
If individual pins cost too many reads for a full interval, the reader
can batch forward cells within the posting budget. This fallback has
no speculative allowance.

The expression layer can reuse a directory-only validity result for
eligible full-segment queries on all-valid or all-null fields. A field
with mixed validity still needs a segment-sized bitmap on a cache miss.
Uniform blocks contribute runs of bits. Each cold mixed block also
loads its row-to-ordinal map, even for a narrow equality query.

The reader pins candidate cells in windows targeting 8 MiB for sync reads
and 32 MiB for async reads. It releases each window after processing it.
Gather groups scattered row and key accesses by cell. When the requested
key cells are cached and fit within 32 MiB, it can pin them together and
pass values directly to the callback in request order. Arithmetic filters
use Gather to batch reverse lookups. Posting-based predicates write
global row IDs into a shared result bitmap across candidate blocks.

The translator sorts missing cell IDs and combines consecutive misses
into batches targeting 8 MiB, including during warmup. A batch always
admits at least one cell. Each mmap batch stages at most 64 blocks.

A sync reader serializes batches while its load context is installed.
Each async cache request runs up to four batches concurrently, subject
to storage admission. They share the immutable directory and use disjoint
destinations. The translator waits for all issued batches in the group
before starting the next group or reporting an error. Resource estimates
sum the scratch and staging needs within a group and reserve the peak
across groups.

The packed reader sorts selected entries by physical offset. It reads each
contiguous byte range once and verifies each entry's CRC before publishing
the batch. Gaps are skipped. A single plain block up to 16 MiB can use the
same path even when it exceeds the batch target. Larger plans and encrypted
entries use the existing sliced reader. Both paths honor load admission,
cancellation, and heap or mmap placement. The cache continues to evict
individual blocks. A failed load drops the batch and permits retry.

### Format validation and failure handling

Opening the index validates the engine and layout versions, block count,
coordinate domain, value type, bounds representation and required entry sizes.
Unsupported versions and inconsistent metadata fail before warmup. Payload
CRC validation occurs when the selected block loads, so corruption in a cold
block can surface on its first access. A failed or cancelled load can be
retried.

## Compatibility, Deprecation, and Migration Plan

DataCoord negotiates the scalar engine version across QueryNodes. An older
QueryNode that omits Maximum contributes its Current version as its upper
bound. DataNode clamps the negotiated version to its own maximum and reports
the actual build version. On load, QueryNode uses the version persisted for
the segment index.

QueryNodes advertise Current 6 and Maximum 7. New builds default to v6,
including the sorted child of HYBRID. To opt in to v7 for new indexes, set
`dataCoord.targetScalarIndexVersion=7` after all QueryNodes support v7.
The target selects the writer. The scalar index warmup policy independently
selects synchronous loading or loading on demand.

Versions 0–6 retain their existing writers and readers, including historical
indexes without a reported engine version. The STL_SORT family selects
the blocked format for engine versions starting at 7. It requires a packed
V3 source, `sort_block_version=1` and explicit starts. A later global
engine version can retain this layout. Unknown layouts fail at open.
Version 6 already supports nullable elements in StructArray scalar fields.
Its readers expect the existing single-block layout. Layout version 1
requires globally ordered keys and a separate forward directory. The
unreleased per-block sorting prototype has no compatibility path.
Before downgrading to readers supporting only version 6 or earlier, rebuild
version 7 artifacts at a supported engine version.

## Test Plan

- Check global key order on descending input. Compare v6 and v7 for duplicate
  values, NULLs, NaN query terms and open or closed bounds. Exercise gather
  order, string patterns, ordinary and nested arrays, HYBRID and JSON projection existence.
- Build from a real binlog, publish the packed artifact, and read it back.
  Exercise the sealed loader after releasing the construction inputs.
- Corrupt the middle of three blocks. With warmup disabled, queries for the
  outer blocks must still succeed. Accessing the damaged block must report a
  CRC error. Restore the bytes and retry. Exercise cancellation and concurrent
  first use with synchronous and asynchronous readers in heap and mmap modes.
- Exercise legacy reads, incompatible engine/layout combinations, malformed
  directories and DataCoord negotiation when a QueryNode omits Maximum.
- Hold the first async payload completion until a second request starts.
  Check peak reservations across five batches and retry after a CRC failure
  in one of two concurrent batches.
- Cluster-level follow-up covers a live rolling upgrade.

### I/O checks

A descending 600,000-row INT64 segment at the 8 MiB target produces two
key blocks. The first holds 524,288 pairs and the second holds 75,712.
Both refer to original row IDs. The reverse map and validity fit in a
single forward block. Check the serialized entries and the row-to-ordinal
round trip on both sides of the cut. Use a counting stream to distinguish
cell reads from coalesced I/O and warm-cache hits.

### Warm-cache performance

A local arm64 C++ microbenchmark used one million shuffled unique values,
a memory-backed packed reader, synchronous warmup and the default block
target. Each operation created a reader. The runs alternated between v6
and v7 with two warmup rounds and 21 measured rounds. The table reports
median time per call. The PK mask admitted every row. Gather requested
1,024 rows at a stride of 7,919 modulo the row count.

| Operation | INT64 v6 | INT64 v7 | VARCHAR v6 | VARCHAR v7 |
| --- | ---: | ---: | ---: | ---: |
| FindFirstN(1000) | 1.50 µs | 1.01 µs | 4.88 µs | 4.51 µs |
| All PKs | 1.06 ms | 1.16 ms | 3.87 ms | 3.86 ms |
| Gather(1024) | 4.42 µs | 6.83 µs | 8.19 µs | 15.66 µs |

Random Gather pays for resolving two directories and pinning scattered
key cells. Its latency increased by 55% for INT64 and 91% for VARCHAR in
this test. Cold object-store latency and cluster throughput require
separate measurements.

## Rejected Alternatives

- **Retain a single cache cell.** A cold point probe loads the full segment.
- **Sort each row block independently.** This loses global ordering and
  requires a merge for PK iteration on shuffled data.
- **Duplicate original values in the forward map.** This saves a second
  lookup but adds another copy of the field, including variable-length keys.

## References

- [#56763](https://github.com/milvus-io/milvus/issues/56763)
- [Block reader and operator routing](../../../internal/core/src/index/scalar/sort/BlockedSortedIndex.h)
- [Multi-cell translator](../../../internal/core/src/index/scalar/sort/SortedBlockTranslator.h)
- [Segcore manifest group translator](../../../internal/core/src/segcore/storagev2translator/ManifestGroupTranslator.cpp)
- [Local SST block reader](../../../internal/pkindex/sst/reader.go)
