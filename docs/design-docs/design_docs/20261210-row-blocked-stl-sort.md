# MEP: Partial loading for STL_SORT scalar indexes

- **Created:** 2026-12-10
- **Author(s):** @congqixia
- **Status:** Under Review
- **Component:** Index
- **Related Issues:** [#56763](https://github.com/milvus-io/milvus/issues/56763)

## Summary

Starting with scalar engine version 7, Milvus writes STL_SORT as a sequence of independently
loadable blocks inside one packed V3 artifact. A reverse lookup can address a
single block by row offset. An equality or range predicate can skip blocks
whose key bounds exclude every match.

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

The builder groups consecutive coordinates across input batches. In size
mode it counts the three serialized entries, including numeric pair padding,
reverse offsets, validity bitmap rounding, and the string dictionary and
postings. The directory, JSON existence sidecar and encryption overhead are
outside the target. A coordinate that exceeds the target occupies its own
block. Row mode closes a block at its coordinate limit. Ordinary arrays use
parent-row coordinates, so all postings for a row belong to the same block.
Nested arrays use flattened element coordinates. A null element keeps its
coordinate and validity bit but contributes no sorted pair or posting.
Each block starts numbering its local coordinates at zero.

| Packed entry | Contents |
| --- | --- |
| `sort_<id>_index_data` | Sorted value and local coordinate pairs for numbers, or a sorted string dictionary with posting lists and offset tables. |
| `sort_<id>_idx_to_offsets` | One int32 per coordinate for the child reader's reverse lookup. |
| `sort_<id>_valid_bitset` | Coordinate validity, including the distinction between an empty array and NULL. |
| `__meta__` | Layout version, value type, coordinate count, nested flag and ordered `sort_blocks` directory. |

Each directory record stores `start_row` and `num_rows` in the
coordinate domain, child metadata, valid coordinate count and optional key
bounds. The loader verifies consecutive coverage from zero through the total
count. Lookup uses binary search on the validated starts. String bounds use byte arrays. Bounds are
omitted for an empty value set, a string boundary over 64 bytes, or a
floating-point block containing a non-finite value. A predicate considers
blocks with missing bounds. The V3 entry directory supplies physical byte
ranges and checksums. A packed string payload retains its own format version.

### Query I/O

With warmup disabled, opening the object reads its header, footer, directory
and metadata. A cell miss loads the three entries for the selected block.
An existing cell serves both forward and reverse access.

| Operation | Blocks visited |
| --- | --- |
| Lookup and gather | Lookup locates one block. Gather pins bounded batches and emits runs in callback order. |
| Equality, membership and range | The reader scans in-memory bounds, queries candidate blocks, and appends local bitmaps in coordinate order. Overlapping key ranges can make every block a candidate. |
| Not equal and negative membership | For a block whose bounds exclude the keys, all valid rows match. Only mixed-validity blocks need a payload read to recover that mask. |
| Null checks | Uniform blocks contribute a bitmap directly from their valid count. Mixed blocks load the cell. |
| String patterns | Visit each block with valid coordinates. Prefix narrowing operates on the dictionary inside the block. |
| JSON path existence | Block zero owns the projection-wide existence bitmap and reads the missing-path sidecar when present. Other blocks evaluate ordinary value predicates independently. |

The reader pins candidate cells in windows targeting 8 MiB for sync reads
and 32 MiB for async reads. It releases each window after processing it.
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
Its readers expect the existing single-block layout. Rebuild any experimental
blocked artifacts written under version 6 by earlier revisions of this PR.
Before downgrading to readers supporting only version 6 or earlier, rebuild
version 7 artifacts at a supported engine version.

## Test Plan

- Compare v6 and v7 result bitmaps across overlapping key ranges, duplicate
  values, NULLs and open or closed bounds. Exercise gather order, string
  patterns, ordinary and nested arrays, HYBRID and JSON projection existence.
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

### MinIO measurements

These measurements predate the engine version change. In this section,
v5 denotes the legacy writer and v6 denotes the experimental blocked writer
now gated by version 7. The results retain their original version labels.

A native macOS arm64 benchmark wrote one packed artifact per configuration
through the V3 direct writer to a local Docker MinIO server. It reopened
the object through the Milvus storage filesystem and async packed reader
in heap mode for each operation. The input was a shuffled permutation of
10 million non-null INT64 values (seed 56764). Gather used the same list
of random row offsets in callback order for both versions. Each trial
checked the values or match count.

The table gives medians of five trials. Cold queries start after opening
the directory with warmup disabled and a fresh index cache. Sync warmup
measures opening and populating the index after opening the file handle.
That row includes metadata reads. Other rows count only query payload.
Reads are positional stream calls. HTTP retries and server-side cache
behavior were not instrumented.

| Operation | v5 ms | v6 ms | v5 reads | v6 reads | v5 bytes | v6 bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Gather 1 | 728.54 | 25.86 | 14 | 1 | 201,250,000 | 8,312,132 |
| Gather 10 | 754.72 | 280.74 | 14 | 9 | 201,250,000 | 75,420,964 |
| Gather 100 | 777.03 | 744.15 | 14 | 24 | 201,250,000 | 201,250,024 |
| Full range | 796.52 | 764.68 | 14 | 24 | 201,250,000 | 201,250,024 |
| Equality | 739.69 | 858.68 | 14 | 24 | 201,250,000 | 201,250,024 |
| IN (3 keys) | 773.77 | 783.65 | 14 | 24 | 201,250,000 | 201,250,024 |
| IS NULL | 749.25 | 0.10 | 14 | 0 | 201,250,000 | 0 |
| Sync warmup | 760.56 | 805.69 | 17 | 27 | 201,315,607 | 201,318,602 |

One selected row landed in the shorter final block. At 100 offsets the
sample touched every block. Shuffling also made all 24 bounds overlap
the equality and IN queries. Sorted input reduced the same predicates
to one and three v6 reads respectively in two additional trials.
Synchronous warmup left zero payload reads for the first full range in
both versions. The higher read counts and slower equality and warmup
times on shuffled keys remain costs of the default policy.

With 50 million shuffled values, the v5 reader fetched 1,006,250,000
bytes in 61 calls for each query. Across three trials the v6 reader
requested 8,388,604 bytes for one offset, 75,497,436 bytes for ten and
570,042,704 bytes for 100, in 1, 9 and 68 calls respectively. A full
range required 120 calls and 1,006,250,112 bytes. The larger run
overlapped local compilation, so only I/O counts are compared here.

The block target also affects sparse access. With one million shuffled
values and the same seed, these were the cold payloads for five trials
per target. Consecutive blocks can share a read during a full scan.

| v6 target | Gather 10 reads | Gather 10 bytes | Full range reads |
| --- | ---: | ---: | ---: |
| 1 MiB | 4 | 6,291,360 | 3 |
| 4 MiB | 3 | 15,930,728 | 3 |
| 8 MiB | 3 | 20,125,008 | 3 |
| 16 MiB | 2 | 20,125,008 | 2 |

These results describe the native reader on a loopback connection.
A production S3 deployment and collection-level reloads need separate
measurements. The earlier MiniCluster results for the experimental
fixed-row writer predate coalescing and concurrent batches.

## Rejected Alternatives

- **Retain a single cache cell.** This preserves the old format but charges a
  full segment load to a one-row lookup.
- **Partition by key range.** This can improve predicate pruning on shuffled
  inputs. A direct row lookup would need a separate row-to-block map, and
  ordinary arrays can have postings in multiple key ranges. Row blocks give
  each coordinate a single address computable without I/O.
- **Cache data, reverse offsets and validity separately.** This could reduce
  bytes for a validity-only read. It would introduce additional pins and
  lifetimes for a lookup that needs all three. The chosen layout keeps the
  existing child reader as the unit of ownership.

## References

- [#56763](https://github.com/milvus-io/milvus/issues/56763)
- [Block reader and operator routing](../../../internal/core/src/index/scalar/sort/BlockedSortedIndex.h)
- [Multi-cell translator](../../../internal/core/src/index/scalar/sort/SortedBlockTranslator.h)
- [Segcore manifest group translator](../../../internal/core/src/segcore/storagev2translator/ManifestGroupTranslator.cpp)
- [Local SST block reader](../../../internal/pkindex/sst/reader.go)
