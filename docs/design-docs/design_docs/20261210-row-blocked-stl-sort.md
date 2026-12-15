# MEP: Partial loading for STL_SORT scalar indexes

- **Created:** 2026-12-10
- **Author(s):** @congqixia
- **Status:** Under Review
- **Component:** Index
- **Related Issues:** [#56763](https://github.com/milvus-io/milvus/issues/56763)

## Summary

Scalar engine version 6 writes STL_SORT as a sequence of independently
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

The v6 STL_SORT writer accepts these build parameters, including when HYBRID
chooses its sorted child. Existing index definitions use the size policy.

| Parameter | Values | Default |
| --- | --- | --- |
| `sort_block_strategy` | `size` or `rows` | `size`, or `rows` if only a row limit is supplied |
| `sort_block_bytes` | Positive integer target in bytes for `size` | 8,388,608 (8 MiB) |
| `sort_block_rows` | Positive integer coordinate limit for `rows` | 16,384 |

Limits must fit in a signed 32-bit integer. Specify at most one limit and
match it to the selected strategy. For example, the following index definitions
select 2 MiB blocks and 32,768-row blocks respectively.

```json
{"index_type": "STL_SORT", "params": {"sort_block_strategy": "size", "sort_block_bytes": 2097152}}
```

```json
{"index_type": "STL_SORT", "params": {"sort_block_strategy": "rows", "sort_block_rows": 32768}}
```

The parameters travel with the index definition. Each cluster builds its own
artifacts at the negotiated scalar engine version. Versions through v5 use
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
Nested arrays use flattened element coordinates. Each block starts numbering
its local coordinates at zero.

| Packed entry | Contents |
| --- | --- |
| `sort_<id>_index_data` | Sorted value and local coordinate pairs for numbers, or a sorted string dictionary with posting lists and offset tables. |
| `sort_<id>_idx_to_offsets` | One int32 per coordinate for the child reader's reverse lookup. |
| `sort_<id>_valid_bitset` | Coordinate validity, including the distinction between an empty array and NULL. |
| `__meta__` | Layout version, value type, coordinate count, nested flag and ordered `sort_blocks` directory. |

Each layout-v2 directory record stores `start_row` and `num_rows` in the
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

The reader selects candidate cells before pinning them in batches targeting
8 MiB. The translator orders the missing cell IDs and groups consecutive
misses, including during warmup. A batch always admits at least one cell.
For mmap, each batch stages at most 64 blocks to bound open file descriptors.
Pins are released after each batch. Requests sharing the packed source take
turns because the synchronous load context is mutable.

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

QueryNodes advertise Current 5 and Maximum 6. New builds default to v5,
including the sorted child of HYBRID. To opt in to v6 for new indexes, set
`dataCoord.targetScalarIndexVersion=6` after all QueryNodes support v6.
The target selects the writer. The scalar index warmup policy independently
selects synchronous loading or loading on demand.

Versions 0–5 retain their existing writers and readers, including historical
indexes without a reported engine version. Version 6 requires a packed V3
source. Writers emit `sort_block_version=2`. Readers also accept layout 1
with implicit 16,384-coordinate starts and validate its fixed block counts.
Earlier experimental v6 readers only understand layout 1. Upgrade those
readers before enabling layout 2 builds. Existing segments can be rebuilt through
the usual index rebuild workflow. Before downgrading all readers to version 5
or earlier, rebuild v6 artifacts at a supported engine version.

## Test Plan

- Compare v5 and v6 result bitmaps across overlapping key ranges, duplicate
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
- Cluster-level follow-up covers a live rolling upgrade and cold reads on
  clustered keys.

### Performance on shuffled keys

These baseline measurements used the original fixed-row layout and
per-entry reads at commit `848388dc17`. The workload predates layout 2 and
range coalescing.

A Linux MiniCluster run using `milvus-dev-cli go-integration` loaded a
collection with one sealed segment, 1,000,000 rows, a two-dimensional FLAT
vector index, and an INT64 STL_SORT index. The keys were a permutation of
0 through 999,999 (seed 56764). Each range counted 100 adjacent key values.
The test checked the loaded segment's row count, its persisted scalar index
version and files, and every query result.

For each configuration, the test released the collection and waited for the
QueryNode to release it between loads. The table gives the median of five
reloads after one initial load. Load time runs from the LoadCollection RPC
to 100% loading progress, polled every 10 ms. The first range runs immediately
after checking segment metadata. The repeated range uses the same predicate.
Eviction was disabled. Cold refers to the QueryNode index cache. OS and
object store caches followed their normal policies.

| Warmup | Engine | Collection reload (ms) | First range (ms) | Repeated range (ms) |
| --- | ---: | ---: | ---: | ---: |
| sync | 5 | 96.66 | 2.47 | 1.87 |
| sync | 6 | 226.05 | 2.57 | 1.95 |
| disable | 5 | 76.84 | 24.18 | 2.49 |
| disable | 6 | 67.51 | 116.22 | 3.16 |

The initial synchronous loads took 4.14 s (v5) and 4.25 s (v6). Across the
five reloads, v6 took 2.34× as long with synchronous warmup. With warmup
disabled, the first range took 4.81× as long. These measurements cover one
segment size, key distribution and deployment.

A separate Linux C++ run counted reads at the packed input stream. The cold
range requested 20,125,000 payload bytes in both versions. It issued three
reads for v5 and 186 for v6 (three entries in each of 62 blocks). Synchronous warmup
moved these reads into the load phase. The updated reader combines adjacent requested entries.

A separate local macOS run used the direct V3 writer and a counting
`RemoteInputStream` over a local file with one million shuffled INT64 values.
For each policy, both sync and async readers ran eight times with each warmup
setting. With warmup off, the cold range returned 100 matches and requested
the following payloads. With synchronous warmup the same reads occurred at
load time and the query made zero additional reads.

| Layout | Blocks | Payload reads | Payload bytes |
| --- | ---: | ---: | ---: |
| v5 | 1 | 3 | 20,125,000 |
| v6 layout 2, 16,384 rows | 62 | 3 | 20,125,000 |
| v6 layout 2, 8 MiB | 3 | 3 | 20,125,008 |

The size policy placed 416,825, 416,825 and 166,350 coordinates in the three
blocks. Rounding each validity bitmap up to a whole word accounts for the
extra eight bytes. These are packed stream counts. S3 HTTP request counts
and updated cluster latency still require separate measurements.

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
