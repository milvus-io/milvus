# MEP: Device DAX backing for sealed data and vector indexes

- **Created:** 2026-12-15
- **Author(s):** @SangJun-Pae
- **Status:** Draft
- **Component:** QueryNode, Storage, Index
- **Related Issues:** #53874

## Summary

This document describes the initial implementation of a subset of the
[DAX-backed mmap proposal](20260928-dax-backed-mmap.md).

Use a Device DAX character device as disposable backing for selected sealed raw
column groups and vector indexes. Existing mmap settings select the data; one
process-local arena manages the device and shares its capacity across collections,
segments, raw chunks and index images. DAX is disabled by default.

The feature changes loading and backing ownership. It preserves raw chunk layouts,
index serialization, query algorithms and remote storage as the recovery source.

## Motivation

File-backed mmap requires local files for sealed field data and vector indexes.
Deployments with a dedicated Device DAX character device cannot use its capacity
directly through that path. A shared arena lets QueryNode place selected data
on the device without creating local backing files or changing the persisted
format.

## Public Interfaces

| Configuration | Default | Observable behavior |
|---|---|---|
| `queryNode.mmap.dax.enabled` | `false` | Select DAX for eligible mmap data on Linux QueryNode and standalone. Changing it requires restart. |
| `queryNode.mmap.dax.devicePath` | Empty | Absolute path to one exclusively assigned device-DAX device. Changing it requires restart. |

Existing raw-field and vector-index mmap settings keep their precedence. DAX
requires eviction to be disabled and forces synchronous warmup for selected
data. No API, proto, SDK, persisted collection property or dedicated DAX metric
is added. Load failures and conservative admission limits are described below.

### Support matrix

| Area | Device DAX support | Conditions or existing behavior |
|---|---|---|
| Runtime | Linux QueryNode and standalone | One exclusively assigned device per process; standalone components share that process's arena. StreamingNode does not open DAX through shared initialization. |
| Sealed raw data | Storage V3 ordinary manifest column groups with effective mmap enabled | Includes ordinary scalar/vector groups and External collections using this path. Existing raw types, including nullable fields, ARRAY and JSON, retain their chunk layout. |
| Vortex-format column groups | Depends on the local loading path | Groups loaded through `VortexColumnGroup` keep their existing backing. Groups resolved to the ordinary Storage V3 raw path can use DAX when mmap is enabled. |
| Other raw paths | No DAX backing | Storage V1/V2 raw data, growing segments and default-value chunks retain their existing backing. |
| Persisted vector indexes | Ordinary non-nullable Faiss HNSW, IVF_FLAT, IVF_SQ8 and IVF_PQ | Effective index mmap must be enabled. HNSW requires index engine version 6 or later. Data types and structures are restricted as described below. |
| FLAT | Ordinary collections use the raw path | DataCoord skips persisted FLAT index builds. Use raw vector mmap for ordinary FLAT collections. The native loader also supports serialized FLAT artifacts. |
| Other vector indexes or structures | Existing file mmap or normal loader | Includes old hnswlib HNSW, other index types, nullable indexes, embedding lists, partitioned HNSW and refine structures. Selection happens before DAX allocation. |
| Scalar/text indexes and statistics | No DAX backing | Scalar indexes, Tantivy, JSON key statistics and other paths outside the supported set retain their existing backing. |

#### Vector index requirements

All of the following must hold for a persisted vector index to use DAX:

- Type: `HNSW` (Faiss, version >= 6), `IVF_FLAT`, `IVF_SQ8`, `IVF_PQ`, or a
  serialized `FLAT` artifact.
- Vector data type: float32, float16, bfloat16 or int8.
- Metric: `L2`, `IP` or `COSINE`.
- Structure: ordinary, non-nullable vectors, without embedding-list, validity,
  refine or partitioned-index structures.
- Artifact: one logical engine entry in a supported serialized format. That
  entry may be assembled from multiple remote slices.

Binary and sparse vector indexes are outside this support set. The nullable
restriction applies to indexes, not to ordinary raw column groups.

Index loading uses existing V1/V2 logical index artifacts, including artifacts
attached to Storage V3 segments. The Storage V3 requirement for raw data does
not restrict the segment storage version for supported indexes. No packed V3
vector index format is introduced.

For an otherwise eligible image, `VectorMemLoader` checks the four-byte header
before allocating DAX space. The refine (`IxRF`) and partitioned HNSW (`IHMV`)
headers select the existing file loader regardless of the declared index type.
Known legacy IVF headers select that loader only for the matching IVF type.
Truncated headers, unknown headers and all other type mismatches fail with
`DataFormatBroken`. The native adapter and Milvus loader must agree on the
headers supported for DAX.

### Main constraints

| Constraint | Behavior |
|---|---|
| Startup configuration | DAX enablement and device path are startup-only. Changing either requires a process restart. |
| Eviction | `queryNode.segcore.tieredStorage.evictionEnabled` must be `false`. Startup rejects DAX with eviction enabled. |
| Warmup and lazy loading | Actual DAX loads complete synchronous warmup before publication, overriding `async`, `disable` and raw preload hints. Remote reads may still use asynchronous I/O. |
| Device ownership | One process owns one device. Concurrent processes need separate devices; no multi-device or cross-process allocator is provided. |
| Capacity | Raw chunks and indexes share one reservation counter. Each allocation checks remaining capacity and a contiguous free range under the same lock. There is no combined segment/collection DAX reservation before loading starts. |
| Failure after DAX selection | Capacity, I/O, corruption and cancellation errors fail the load attempt. They never switch the selected load to files or DRAM. |
| Retry | Existing higher-level retries remain. Persistent capacity shortage can leave an accepted collection load in `Loading`. |
| DRAM and disk | Loading buffers and native metadata still use DRAM. Existing conservative disk admission can reject a load even when DAX has enough capacity. |
| Persistence | DAX contents are disposable. Restart creates an empty arena and reloads data from existing storage. |

Raw mmap and index mmap are independent: an index can use DAX while raw mmap is
disabled, and raw data can use DAX while index mmap is disabled. Selecting DAX
does not move every allocation made by an index out of DRAM.

### Configuration and deployment

This example enables DAX for eligible raw data and vector indexes. It leaves
global warmup settings unchanged so other loads keep their configured policies.

```yaml
queryNode:
  mmap:
    dax:
      enabled: true # Changing this setting requires a restart.
      devicePath: /dev/dax0.0 # Dedicated device with read/write access.
    scalarField: true # Include eligible raw scalar column groups.
    vectorField: true # Include raw vectors when separately loaded.
    vectorIndex: true # Include supported persisted vector index images.
  segcore:
    tieredStorage:
      evictionEnabled: false # Required for DAX across the process.
```

`queryNode.mmap.dax.enabled` defaults to `false`. If the value cannot be parsed
as a boolean, QueryNode treats it as `false` and skips DAX initialization.
`devicePath` defaults to empty and must be an absolute path when DAX is enabled.
QueryNode always warms up DAX-backed data synchronously.

Existing field, collection and index mmap overrides retain their precedence.
Setting `mmap.enabled=false` on an index prevents it from using DAX even when
`queryNode.mmap.vectorIndex=true`. No new API or wire field is required.

Deployment requires:

- An exclusively assigned, disposable Device DAX device accessible for reading
  and writing by the runtime UID. Milvus does not provision or resize devices.
- `/sys/dev/char/<major>:<minor>` with readable `size` and `align`, and a
  `subsystem` link resolving to `/sys/bus/dax`.
- A writable `/run/milvus/dax` directory. Containers exposing the same device
  must bind-mount the same host directory at this path. Provision it for the
  runtime UID before startup and recreate it after host reboot.

Milvus creates missing lock directories when permitted and lock files with mode
`0600`. Existing lock files must be accessible to the runtime UID. With DAX
enabled, initialization rejects unsupported platforms or process roles,
relative or empty device paths, and enabled eviction. QueryNode also fails to
start if it cannot open the device, validate it through sysfs, acquire the lock
or map the device. Processes with DAX disabled do not access the lock directory.

## Design Details

### Shared arena and ownership

Only QueryNode startup opens DAX, after shared segcore initialization and before
segment loads. `MmapManager` publishes one immutable `DaxArena` for the process.
Initialization and arena access use the same native mutex.

`DaxArena` validates the character device through sysfs, acquires a nonblocking
advisory lock at `/run/milvus/dax/<major>:<minor>.lock`, and maps the full device
read/write. Cleanup never unlinks the device or lock file. There is no alternate
lock directory; other programs must honor device assignment because an advisory
lock cannot exclude arbitrary mmap users.

The full device capacity is the allocation limit, without a configurable cap.
Mapping it neither populates nor zeroes the entire device. The mapped arena size
is therefore not a measure of allocated or resident data.

The first-fit allocator reserves 4 KiB aligned contiguous ranges, including
padding, under one mutex. Concurrent raw/index allocations update the same
counter, so neither can reserve space already held by the other. Integer
overflow, insufficient capacity or fragmentation fails the allocation before
writing into its range. Adjacent free ranges coalesce on release, and releasing
an allocation requires no new allocator metadata. A zero-byte request reserves
4 KiB.

Each allocation retains the arena, mapping and ownership lock. Space becomes
reusable only when the last owner releases it. Old query readers can therefore
retain DAX capacity after unload or during replacement; capacity planning must
allow old and new generations to overlap. Individual allocations never unmap
subranges or unlink backing files.

### Loading paths

#### Raw column groups

QueryNode resolves the local loading path for each manifest projection when
preparing the sealed load plan. Admission and execution use the same plan.
For example, a Vortex-format group containing the primary key uses the ordinary
raw path. For Storage V3 groups on that path with effective mmap enabled, the
loader supplies the arena to `ManifestGroupTranslator`.

On the DAX path, `create_group_chunk` reserves one range per `GroupChunk` and
writes through `DaxChunkTarget` using the existing sizing and layout. The field
chunks within that `GroupChunk` share a `ChunkMmapGuard` that retains the
allocation. Remote reads, Arrow normalization and query operators retain their
contracts.

DAX groups use synchronous warmup on load and reopen regardless of global,
collection or field warmup settings and eager-load/preload hints.

#### Vector indexes

1. `VectorMemLoader` selects backing from effective mmap, type, data type,
   version, metric and entry/sidecar inventory. For eligible candidates it reads
   the four-byte decoded logical header before reserving DAX space. Prefix
   reads follow slice order; raw objects use bounded ranges and encoded objects
   admit a complete decode unit.
2. For a supported image, inspect its decoded length and reserve one contiguous
   DAX range. `FileSource::ReadEntryToMemoryAsync` assembles the image directly
   into that range with existing decoding, cancellation and read admission.
   No local index staging file or additional assembled heap image is created.
3. Deserialize a `BinarySet` alias using Knowhere's explicit
   `LoadOptions::borrow_index_data` option. Ordinary deserialization keeps its
   copying behavior.
4. Complete synchronous cache warmup and publish through the existing sealed
   Index/Reader machinery. `KnowhereEngine::backing_owner` retains the range;
   the native handle is destroyed before its backing owner. Readers and deferred
   iterators retain the exact engine generation they use.

With the arena active and index mmap enabled, QueryNode creates the sealed Index
entry eagerly for supported index types, vector data types and engine versions
so it can inspect the artifact before publication. If inspection selects file
backing, the engine cache keeps its configured warmup policy. Other indexes
follow the existing rules for lazy entry creation. DAX-backed engines always
warm up synchronously and their cache slots disallow eviction.

#### Knowhere adapter

The patch in `internal/core/thirdparty/knowhere/patches/borrowed-index-data.patch`
adds borrowed serialized input to the pinned Knowhere and vendored Faiss source.
CMake applies it idempotently and rejects an incompatible source tree. Knowhere
and Milvus must be rebuilt together. Once the dependency change is upstream,
advance the Knowhere revision and remove the patch and its CMake application.

FLAT and Faiss HNSW use bounded `ZeroCopyIOReader` views. IVF borrows inverted-list
payloads, including inline cosine norms, while keeping metadata and quantizers
in DRAM as the file-mmap loader does. Borrowed lists are not unmapped by native
destructors. Bounds checks protect view/list ranges, and parser owners unwind
before their backing is released.

Knowhere receives no DAX device or Milvus allocator. Its caller must keep the
borrowed bytes immutable and alive through native index and iterator destruction.
This contract supports sealed loading, not index build or `Add`.

### Failure and resource accounting

| Condition | Result and cleanup |
|---|---|
| Valid index type/structure outside DAX support | Select the existing file mmap or normal loader before any DAX reservation, even when the arena is full. |
| Capacity exhaustion or fragmentation | Fail with `InsufficientResource`. Diagnostics show the original and aligned request sizes, total capacity, reserved and available bytes, and the largest free range. |
| Allocation, chunk or column group size overflow | Fail with `InsufficientResource` before allocation. The arena reports the requested byte count. The chunk writer identifies which size calculation overflowed. |
| Header rejected by [index selection](#vector-index-requirements) or invalid decoded target length | Fail with `DataFormatBroken`. Header checks precede allocation. Later read failures drain writes and release unpublished backing. |
| Native parser error | Propagate the existing Knowhere error mapping; not every parser error is classified as corrupt data. Supported native objects unwind before image release. |
| Native allocation failure | Preserve `malloc_error` to `MemAllocateFailed` mapping. Release unpublished native objects and DAX backing. |
| Cancellation | Drain issued reads/writes and check cancellation again before publication. Native parsing itself is not interruptible, so cleanup may wait for it to return. |

A failed new-segment load releases partial data from that attempt. Already loaded
segments and readers retain their allocations. Existing QueryView/coordinator
retries remain active; a failure of one load attempt does not guarantee a terminal
API failure. Persistent shortage can repeat loading work until requirements are
released or sufficient capacity becomes available. There is no DAX eviction,
allocator capacity wait or fallback allocation after DAX selection.

Resource admission remains distinct from native capacity protection:

- QueryNode excludes only confirmed DAX raw mmap bytes from disk estimates and
  in-flight disk reservations. Only Parquet groups qualify for this exclusion.
  Vortex-format groups retain their disk estimate even when the local raw path
  uses DAX. These estimates do not reserve DAX capacity.
- For External V3 segments, QueryNode budgets for raw loading whenever a stored
  field may use DAX, even with warmup disabled. It adds a temporary memory
  margin of `estimated raw bytes × (factor - 1)` only when
  `queryNode.externalCollection.rawDataFactor` exceeds 1 (default 2.0).
  External disk estimates remain unchanged because per-group sizes are
  unavailable.
- Index DRAM/disk estimates remain conservative. Read/decode buffers, quantizers
  and native metadata still consume DRAM; an unsliced encoded entry can
  temporarily occupy its full size there.
- Cache DISK/`file_bytes` accounting and QueryCoord prechecks remain unchanged.
  Disk admission may reject a load that would fit in DAX. Existing disk metrics
  are not dedicated DAX allocation metrics.

### Out of scope and follow-ups

- Dedicated DAX metrics, cluster admission/placement and per-node capacity advertisement.
- Multi-device allocation, cross-process sharing, NUMA placement controls and eviction.
- DAX adapters for additional vector engines, scalar/text indexes, `VortexColumnGroup` and statistics.
- External group sizing and complete separation of DRAM, file and DAX accounting.
- Persistent DAX recovery, rolling device handoff and hot-unplug/fault recovery.

## Compatibility, Deprecation, and Migration Plan

DAX is opt-in and disabled by default. Persisted formats, manifests, remote keys,
SDKs, collection properties, WAL and CDC messages are unchanged. Each cluster
chooses its own disposable backing; device paths and allocation offsets are not
replicated.

Restart discards the in-memory allocation map and reloads from existing storage;
DAX contents are not reused. No persistent allocator, recovery superblock or PMDK
dependency is introduced. A replacement process cannot acquire the device while
the previous owner retains its lock. Overlapping processes need separate devices;
rolling device handoff is unsupported. Rollback consists of stopping the process,
disabling DAX and reloading with the existing backing paths.

## Test Plan

| Repository tests | Coverage |
|---|---|
| `DaxArenaTest.cpp`, `DaxChunkTargetTest.cpp` | Alignment, overflow, capacity diagnostics, fragmentation/coalescing, concurrent reservations, bounds and last-owner release. |
| `ManifestGroupTranslatorTest.cpp` | Raw chunk layout, synchronous warmup and failure cleanup through the legacy and asynchronous I/O paths using local test data. |
| `DaxVectorIndexTest.cpp` | Supported type/data-type/metric combinations, borrowed addresses, read-only backing, mmap/warmup settings, reader/iterator lifetime, capacity failures and file selection for unsupported structures. |
| `LegacyIndexFileIOTest.cpp` | Ordered slices, decoded lengths, bounded prefixes, encrypted decoding, cancellation and read failures. |
| `ChunkedSegmentSealedTest.cpp` | Prepared raw load policies and disk admission, including Vortex and External estimates. |
| Go tests in `initcore` and `paramtable` | Startup configuration and validation. |
| Existing vector family, sealed loader, cache and ownership tests | File mmap and ordinary memory paths. |

From the repository root, build the native test targets and load their runtime
environment before running the focused regressions:

```bash
make build-cpp-with-unittest
source scripts/setenv.sh
cmake_build/unittest/index_tests --gtest_filter='DaxVectorIndex.*:Dense/DaxVectorIndexTest.*:DaxPartitionedIndexTest.*'
cmake_build/unittest/all_tests --gtest_filter='LegacyIndexFileIOTest.*:DaxArena.*:DaxArenaDevice.*:DaxChunkTarget.*:ManifestGroupTranslator/ManifestGroupTranslatorTest.*:test_chunk_segment.Dax*'
go test -tags dynamic,test -gcflags='all=-N -l' -count=1 \
  ./internal/util/initcore -run 'Test.*(Dax|DAX)'
(cd pkg && go test -tags dynamic,test -gcflags='all=-N -l' -count=1 \
  ./util/paramtable ./util/merr)
```

Go tests require `-tags dynamic,test -gcflags="all=-N -l"`. Hardware tests
`DaxArenaDevice` and `DaxVectorIndex.RealDeviceLoadSearchAndRelease` opt in through
`MILVUS_TEST_DAX_DEVICE`. They write to the specified device, which must be
exclusively assigned and disposable. Leave the variable unset to skip them.
Anonymous-arena tests do not validate sysfs, device mapping or service recovery.

Before submission, run `make fmt`, `make cppcheck` and `make static-check`.
Use `go test -coverprofile` and `make codecov-cpp` for coverage; report the measured
scope and percentage rather than treating successful focused tests as evidence
that repository-wide coverage requirements have been met.

Service verification should separately exercise release/reload, capacity failure
and recovery, and continued queries against already loaded segments. Unit coverage
does not establish complete corrupt-image fuzzing, sanitizer coverage, service-level
OOM handling, concurrent segment reopen behavior or performance improvements.

## Rejected Alternatives

- **Use a filesystem on persistent memory instead of device-DAX.** This would
  retain filesystem-backed mmap and its ownership model, rather than provide
  direct allocation on an exclusively assigned character device. It remains a
  deployment alternative, but does not implement the device-DAX path here.
- **Fall back to files after a DAX allocation or load failure.** This would make
  an explicit backing choice depend on transient capacity and could hide
  corruption or I/O failures. The [index loader](#vector-index-requirements)
  decides which backing to use before allocating space. Once it selects DAX,
  a failure ends the load attempt.
- **Copy serialized indexes into a temporary heap image before deserialization.**
  This adds a second assembled image in host DRAM and defeats the intended
  backing for native search arrays. The source instead streams into DAX and
  Knowhere borrows supported serialized ranges with explicit owner lifetimes.
- **Introduce a persistent allocator or DAX eviction/tiering.** These require
  recovery metadata or coordinated residency policy beyond disposable local
  backing. Restart reloads from existing storage, and capacity management stays
  an explicit deployment constraint.

## References

- [DAX-backed mmap proposal, #53874](https://github.com/milvus-io/milvus/issues/53874)
- [Storage path and ownership contract](../../agent_guides/storage/path_contract.md)
- [Collection load resource model](qviews/collection_load_info.md)
- [Vector index contracts](../../../internal/core/src/index/vector/README.md)
- [Knowhere patch](../../../internal/core/thirdparty/knowhere/patches/README.md)
