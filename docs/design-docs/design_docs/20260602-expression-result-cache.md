# MEP: Expression Result Cache

- **Created:** 2026-06-02
- **Author(s):** @luzhang
- **Status:** Under Review
- **Component:** QueryNode / Segcore
- **Related Issues:** #55658, [#55566](https://github.com/milvus-io/milvus/issues/55566)
- **Released:** N/A

## Summary

Expression Result Cache is a QueryNode-local cache for scalar filter expression bitmaps. It stores the full active-segment result bitmap produced by an expression and reuses it when the same expression is evaluated again on the same segment snapshot.

The cache is implemented in segcore through `ExprResCacheManager`, with two storage modes:

- **Memory mode:** heap memory, adaptive bitmap compression, frequency and latency admission, and Clock eviction.
- **Disk mode:** one fixed-slot cache file per sealed segment generation, direct `pread`/`pwritev` for slots, frequency and latency admission, per-segment Clock eviction, and global segment-file eviction.

The feature is controlled by refreshable `queryNode.exprCache` parameters. It is disabled by default and does not change query semantics when disabled.

An independently disabled-by-default `queryNode.exprCache.singleFlight.enabled`
switch can coalesce concurrent sealed full-row leaf expression misses. A process-local
flight table tracks ongoing leaf computations separately from the cache
backends. Followers wait for a bounded interval and receive private bitmap
copies; complete results can be shared even when cache admission rejects the
write. Eligible paths include the common scalar-index evaluator (comparisons,
ranges, IN, and row-projected array/JSON predicates), text matches, and EXISTS
through an index or JSON stats. Element-domain results, passive RawData capture,
and other split Get/Put paths do not join flights. See the
[Single-Flight Coordination](#71-single-flight-coordination)
for lifecycle, limits, cancellation, and validation scope.

## Motivation

QueryNode can repeatedly evaluate the same scalar filter expression on the same segment. This happens in repeated search/query workloads, two-stage retrieval, text match filters, JSON path filters, and scalar index/statistics based predicates.

Some expressions are expensive because they need to:

- scan field data,
- evaluate JSON paths,
- access scalar or text indexes,
- build full result and validity bitmaps.

Recomputing the same bitmap wastes CPU and increases tail latency. Caching the full-segment bitmap avoids this work when the effective expression and segment snapshot are unchanged.

Completed-result caching does not suppress duplicate computation while a result is
still being produced. For example, a query and several group-by requests can
share an expensive leaf predicate even when their remaining filters differ.
Single-flight lets eligible concurrent misses reuse that leaf computation,
with bounded waiting and fallback to independent evaluation.

## Goals

- Cache reusable expression result bitmaps by segment and expression signature.
- Support both memory-backed and disk-backed cache modes.
- Coalesce eligible concurrent sealed leaf-expression misses with bounded
  waiting, cancellation, and independent result ownership.
- Preserve correctness when a segment's active row count changes.
- Make cache parameters refreshable without restarting QueryNode.
- Track memory and disk usage through existing cachinglayer metrics.
- Provide shared helpers for expression implementations to use the get-compute-put pattern.
- Preserve the original RawData expression graph and
  `Eval()`/`MoveCursor()`/`PrefetchAsync()` hot paths when cache is disabled.

## Non-Goals

- Sharing cache entries across QueryNodes.
- Persisting disk cache files across process restarts or config rebuilds.
- Supporting growing segments in either backend.
- Caching final search results or vector-search intermediate results.
- Replacing specialized scalar, text, JSON, or vector indexes.
- Coordinating whole-filter, logical-combination, or growing-segment computations.
- Guaranteeing exactly one computation when requests time out or bypass coordination.
- Coalescing passive RawData scans or changing query scheduling.

## Public Interfaces

### QueryNode Configuration

```yaml
queryNode:
  exprCache:
    enabled: true
    singleFlight:
      enabled: false
      maxWaitMs: 1000
      maxFlights: 1024
      maxWaiters: 64
      maxWaitersPerKey: 8
    mode: disk
    minEvalDurationUs: 1000
    admissionThreshold: 2
    wholeFilter:
      enabled: false
      admissionThreshold: 5
    materialization:
      maxBytes: 268435456
    memory:
      maxBytes: 268435456
      compressionEnabled: true
    disk:
      maxBytes: 10737418240
      maxFileSizeBytes: 268435456
```

| Key | Default | Hot-reload | Description |
|-----|---------|------------|-------------|
| `queryNode.exprCache.enabled` | `true` | yes | Enable expression result cache. |
| `queryNode.exprCache.wholeFilter.enabled` | `false` | yes | Allow ordinary search and query requests to cache complete sealed predicates. Requires the cache backend. |
| `queryNode.exprCache.wholeFilter.admissionThreshold` | `5` | yes | Approximate miss count per sealed predicate snapshot. Values outside 1–255 disable ordinary whole-filter caching. |
| `queryNode.exprCache.singleFlight.enabled` | `false` | yes | Coalesce eligible concurrent sealed leaf-expression misses. Requires `exprCache.enabled`. |
| `queryNode.exprCache.singleFlight.maxWaitMs` | `1000` | yes | Maximum synchronous follower wait in milliseconds; valid range is 1–60000. Timeout falls back to computation. |
| `queryNode.exprCache.singleFlight.maxFlights` | `1024` | yes | Maximum live flight records, including detached records still held by requests. Must be positive. |
| `queryNode.exprCache.singleFlight.maxWaiters` | `64` | yes | Maximum concurrent followers per process. Must be positive; tune below available query worker capacity. |
| `queryNode.exprCache.singleFlight.maxWaitersPerKey` | `8` | yes | Maximum concurrent followers per expression snapshot. Must be positive. |
| `queryNode.exprCache.mode` | `disk` | yes | Cache backend: `disk` or `memory`. |
| `queryNode.exprCache.minEvalDurationUs` | `1000` | yes | Skip caching expressions that evaluate faster than this threshold. `0` disables latency admission. |
| `queryNode.exprCache.admissionThreshold` | `2` | yes | Frequency admission threshold for each expression snapshot, shared by memory and disk modes. `1` disables frequency admission. |
| `queryNode.exprCache.materialization.maxBytes` | `268435456` | yes | Maximum heap bytes retained by decoded cache hits, RawData captures, and single-flight shared/follower bitmap pairs across both storage modes. |
| `queryNode.exprCache.memory.maxBytes` | `268435456` | yes | Maximum memory budget for memory mode. |
| `queryNode.exprCache.memory.compressionEnabled` | `true` | yes | Enable adaptive bitmap compression in memory mode. |
| `queryNode.exprCache.disk.maxBytes` | `10737418240` | yes | Maximum reserved header/allocated-slot bytes, including reader-held detached files. Must be positive in disk mode; zero or negative values disable expression caching. |
| `queryNode.exprCache.disk.maxFileSizeBytes` | `268435456` | yes | Maximum cache file size per sealed segment in disk mode. |

### C API

Go-side paramtable refresh propagates config into C++ through:

```cpp
void SetExprResCacheEnable(bool val);
void SetExprResCacheWholeFilterConfig(bool enabled, int64_t threshold);

bool SetExprResCacheSingleFlightConfig(bool enabled,
                                       int64_t max_wait_ms,
                                       int64_t max_flights,
                                       int64_t max_waiters,
                                       int64_t max_waiters_per_key);

void SetExprResCacheConfig(const char* mode,
                           const char* disk_base_path,
                           int64_t materialization_max_bytes,
                           int64_t mem_max_bytes,
                           bool compression_enabled,
                           int32_t admission_threshold,
                           int64_t mem_min_eval_duration_us,
                           int64_t disk_max_bytes,
                           int64_t disk_max_file_size,
                           int64_t disk_min_eval_duration_us);
```

Single-flight configuration has a separate refresh handler. It does not call
`SetExprResCacheConfig` or clear stored results. Invalid flight settings disable
only coordination; ordinary expression caching keeps its current configuration.

### Internal Cache API

`ExprResCacheManager` exposes a mode-independent API:

```cpp
struct Key {
    int64_t segment_id;
    ExprCacheSignature signature; // XXH64 + shared canonical identity
    ExprCacheGenerationPtr generation;
};

struct Value {
    std::shared_ptr<TargetBitmap> result;
    std::shared_ptr<TargetBitmap> valid_result;
    int64_t active_count;
    size_t bytes;
    int64_t eval_duration_us;
};

struct AdmissionTicket {
    uint64_t config_epoch;
    uint64_t key_hash;
    bool admitted;
    uint64_t whole_filter_epoch;
};

enum class LookupResult { Hit, Miss, ResourceLimit };

bool Get(const Key& key, Value& out_value);
LookupResult GetWithStatus(const Key& key, Value& out_value);
std::optional<MaterializationLease>
TryAcquireMaterialization(int64_t active_count);
size_t GetMaterializationBytes() const;
void Put(const Key& key, const Value& value);
AdmissionTicket ObserveMiss(const Key& key,
                            int64_t active_count,
                            SegmentType segment_type,
                            std::optional<int64_t> eval_duration_us = std::nullopt,
                            uint64_t whole_filter_epoch = 0);
void PutAdmitted(const Key& key,
                 const Value& value,
                 const AdmissionTicket& ticket);
void Clear();
RetiredGeneration RetireGeneration(int64_t segment_id,
                                   const ExprCacheGenerationPtr& generation);
bool SetConfig(const CacheConfig& config);
```

`Get` and `GetWithStatus` require the caller to set
`out_value.active_count` before calling. The cache uses it to reject stale
entries and to reserve the decoded bitmap size. `Get` is the compatibility
wrapper; `GetWithStatus` lets batched callers distinguish a real miss from a
materialization-budget rejection.

`ExprResCacheManager` owns the `ExprCacheFlightCoordinator` and exposes it
through `Flights()`.
`ExprCacheHelper::GetOrCompute` accepts an optional
`const ExprCacheFlightOptions*`, containing the request cancellation token.
Passing a non-null options pointer explicitly declares that the compute lambda
independently produces a complete row-level result/validity pair. The default
is no coordination; only complete expression results opt in.

## Design Details

### 1. Architecture

```text
Expression execution
  |
  | ExprCacheHelper::GetOrCompute
  | SegmentExpr::TryCacheGet / CachePut
  | RawExprCacheAdapter
  v
ExprResCacheManager
  |
  +-- Single-flight -> ExprCacheFlightCoordinator
  |       +-- eligible sealed leaf misses only
  |       +-- bounded waits and immutable temporary results
  |       +-- independent map and per-flight locks
  |
  +-- Memory mode -> EntryPool
  |       +-- adaptive compression
  |       +-- latency and frequency admission
  |       +-- Clock eviction
  |
  +-- Disk mode -> DiskSlotFile per sealed segment
          +-- fixed-size raw bitmap slots
          +-- pread / pwritev
          +-- per-file Clock eviction
          +-- global segment-file Clock eviction
```

`ExprResCacheManager` owns mode selection, frequency admission, dynamic config rebuild, segment erasure, and usage metrics. Backend implementations focus on storage-specific behavior.
The coordinator owns flight registration, waiting, and completion; the helper
owns cache lookup, admission, and insertion. Expression implementations retain
their synchronous compute lambdas.

### 2. Cache Key and Value

The external cache key is `(segment_id, generation, expression_signature)`.
Sealed queries take `generation` from their pinned `SegmentReadSnapshot`;
missing snapshots and growing segments bypass caching. Manager entries without
a live snapshot token are rejected. `MATCH` signatures include the complete child
predicate as well as struct name, match type, and count.

The expression signature retains a shared immutable canonical input alongside
its XXH64 hash, lazily memoized with `call_once` on the logical expression and
reused across segment executions. Most leaves use `ToString()`; IN signatures
sort and deduplicate typed serialized values without changing evaluation order.
Hashes locate candidate entries, but equality checks the full canonical input
and derivation domains. Hash collisions cannot by themselves establish a hit.
The signature input must include every parameter that can affect the result:

- field id,
- operator type,
- literal values,
- JSON path,
- text query,
- match options,
- query-time context when relevant.

RawData adapters derive a domain-specific hash from the logical signature and
null-rejection mode, retaining both the shared canonical input and the complete
domain sequence for exact comparison. A null-rejecting scan may omit validity for skipped chunks;
its identity must differ from a scan preserving UNKNOWN and from index results.
`ExprSet` propagates the mode before prefetch/evaluation and stops at `NOT`.
Lookup, admission and insertion use the same derived identity.

The cached value stores:

- result bitmap,
- validity bitmap,
- active row count,
- miss-path evaluation duration for admission decisions.

Correctness depends on:

- the same segment id, same signature, and same active count producing equivalent results under the recorded evaluation semantics;
- callers passing the current segment row count as `active_count`;
- cache hits verifying `active_count`.

If `active_count` mismatches, the entry is treated as stale and the request falls back to normal expression evaluation.

### 3. Memory Backend

Memory mode uses `EntryPool`.

Both backends require sealed snapshot generations. `EntryPool` keys contain
segment id, generation, a 64-bit hash and shared exact signature storage. Active
count remains entry metadata for defensive shape validation. The memory budget
conservatively charges the full retained key per entry, even when its string is
shared; replacing an entry charges the capacity of the map key that survives. In-flight readers can retain a
replaced immutable payload until their last use.

Memory mode stores payloads in heap memory. `CacheCompressor` independently
chooses the encoding for each of the result and validity bitmaps:

| Bitmap pattern | Encoding |
|----------------|----------|
| Sparse bitmap (density <= 3%) | Roaring |
| Very dense bitmap (density >= 97%) | Inverted Roaring |
| Medium-density bitmap | Raw bytes |
| Compression disabled | Raw bytes |

When the validity bitmap is all ones, memory mode records that state as metadata and avoids storing a separate validity payload.

Each bitmap uses its own density, so Raw/Roaring, Raw/inverted Roaring, and
all other combinations are supported. Independent entries record the result
codec, validity codec, and result payload length before the two payloads.
The decoder dispatches each payload using its recorded codec. When both
bitmaps select Raw, the existing Raw layout implies both codecs and avoids
the extra encoding header. Only Raw and Independent are accepted as entry
formats; Roaring and inverted Roaring are per-bitmap codecs inside Independent
entries. Memory entries are process-local and removed from the lookup index
on backend rebuild, so no legacy entry-format compatibility is needed.

Inverted bitmaps are complemented word by word during encoding, without
allocating a full temporary complement bitmap. Raw bitmap bytes are copied
directly into the final entry buffer, including when the companion bitmap
uses Roaring; they need no intermediate payload copy.

Decoding writes Roaring containers directly into the output bitmap: bitmap
containers are copied, array containers set their positions, and run containers
set their ranges. It never expands all set positions into a temporary row-id
array. Roaring payloads use the portable serialization format. Each immutable
EntryPool payload validates its bytes once and retains a read-only container
index pointing into the serialized buffer. Full decode reuses this index without
constructing CRoaring objects or copying containers. Serialized container values
use unaligned-safe loads. View vector capacities are charged to memory.maxBytes,
and remain charged with the payload through its last reader. The materialization
budget reserves only the produced result/validity bitmaps.

Each entry owns an immutable payload through `shared_ptr<const Payload>`.
The payload contains the row count, encoding, compressed bytes, and its memory
reservation. `Lookup` checks the row count and copies this reference under the
pool's shared lock, then releases the lock. The manager also releases its
state lock before reserving output capacity and decoding. No compressed
buffer copy is needed on a hit.

Eviction uses an intrusive doubly linked Clock ring. Each entry links to its
neighbors and points to the key owned by its hash-map node. Inserts and erases update only the affected links,
and replacement retains the node and its Clock position. Hash-map rehashing
preserves key addresses. Lookups update an atomic usage counter; puts take the
exclusive index lock. Clock skips payloads held by readers, since removing
their entries would not immediately free memory. A sweep examines at most
3072 entries (including second-chance visits), independent of cache size. It temporarily
moves candidates to another ring using the same links, without allocating a
key snapshot. It checks their combined reclaimable bytes against the shared
budget and removes them only if the put can fit; otherwise it rejoins the
candidates with all existing entries retained. New hash-map nodes are allocated
before eviction and remain provisional until admission succeeds.
Oversized entries are rejected before evicting existing entries. Replacement
preserves the old mapping if capacity is unavailable; when readers still hold
it, both old and new payloads must fit in the budget.

All memory-backend generations share one byte budget. Buffer capacity and
estimated entry, key, and shared-ownership metadata remain charged until the
last payload reference is released. Erase, clear, and backend rebuild remove
entries immediately; old readers can finish without accessing the retired
pool. The buffer is freed before its charge is returned. Lowering capacity
does not cancel existing readers, but prevents new entries from exceeding the
new limit. This is a retained-payload budget, not a bound on total process RSS
or temporary compression allocations during insertion. Retained read-view metadata
is included; cache-hit reads do not allocate temporary Roaring containers.

### 4. Disk Backend

Disk mode uses `DiskSlotFile`. It is sealed-segment only because slot size is derived from the segment row count at file creation time.

File layout:

```text
[FileHeader 64B][slot_0][slot_1]...[slot_N-1]
```

Slot layout:

```text
[SlotHeader 17B][raw result bitmap][raw valid bitmap]
```

Each segment owns one cache file:

```text
<localStorage.path>/cache/<nodeID>/expr_cache/seg_<segment_id>_<generation>_p<pid>_<process_nonce>_<file_sequence>.cache
```

The in-memory slot index retains the exact canonical identity and derivation
domains, and verifies them before selecting a slot. The header hash is an
additional check; it is not the sole expression identity. Colliding signatures
can occupy distinct slots. Disk files are temporary and never restored.
Config rebuild detaches current
files and cleans abandoned files outside manager locks. Unique process/file
identities prevent delayed cleanup from deleting a replacement file; files
retained by in-flight readers are closed and deletion is attempted by their last
owner. Unlink failure is logged with the path and errno, without retry; destruction
still releases the reservation. Leftovers therefore fall outside the cache budget.

Never-used slots are allocated incrementally with a cursor. The free-slot list
stores only recycled IDs, so its memory does not scale with the file's maximum
slot count. Allocation reuses a recycled ID first. Clock eviction supplies a slot
when the file is full, or when the global budget cannot charge a new slot.

If the same segment later appears with a different row count, the fixed slot file no longer matches the bitmap shape. The manager removes the file and marks the segment ineligible for disk caching until the segment or config is reset.

Disk mode has two size limits:

- `queryNode.exprCache.disk.maxFileSizeBytes` limits one sealed segment file and determines how many fixed slots the segment file can hold.
- `queryNode.exprCache.disk.maxBytes` limits reserved header/allocated-slot bytes across live disk cache files, including detached files. Each file retains `FileHeader + charged_slots * slot_size` until destruction, including staging/recycled slots that may retain disk blocks. Sparse preallocated capacity and filesystem block rounding are not included. In disk mode, the public configuration validator requires a positive value; zero or negative values disable expression caching rather than remove the limit.

Within one `DiskSlotFile`, slot eviction uses Clock. Across segment files, `Get`
hits and `Put` writes touch a segment-level Clock usage counter. Before writing a
header or previously uncharged slot, the writer reserves capacity from a shared
budget. On exhaustion the manager detaches Clock victims other than the writing
segment, destroys them outside its locks, and retries. Reader/writer-held files
are skipped and keep their reservations. Each victim search visits at most
`min(6 * file_count, 256)` candidates, including skipped files, while holding the
directory and Clock locks. Exhausting this scan budget fails the reservation;
the Clock position and decremented usage credits survive for later attempts.
If growth still fails, the writing file reuses a free charged slot, or evicts a
local Clock victim for a new expression.
This reuse neither grows nor releases the reservation. The file's exclusive lock
waits for active reads before unpublishing a victim; its slot is overwritten only
afterward. A put whose exact signature already exists returns under the writer
lock without allocating a slot, reserving capacity, or writing another
bitmap pair: the sealed snapshot result is unchanged. Partial/failed writes keep
their slot reservation until file destruction and return the slot for reuse.
The shared budget survives Clear, retirement and backend/configuration rebuilds.
Shrinking below retained usage blocks growth until enough owners release it.

Global manager locks cover metadata only. Before reserving a new file's header,
a put marks its segment/generation as being created under the directory lock.
Other puts seeing that mark skip caching without waiting or reserving capacity,
even if the file is already published. This keeps them out until the first put
and its failure cleanup finish; cache reads remain allowed. The creator removes
its mark on every exit, after releasing its file owners; Clear and configuration
rebuild leave in-flight marks intact. A file is created outside manager locks
and registered after its config epoch and generation are rechecked. Readers
retain shared file ownership and release manager locks before taking a file lock.
Writers serialize per file, reserve an unpublished slot, release the file index
lock for pwritev, then publish under that lock. The writer lock covers the initial
duplicate check through publication, so concurrent puts of the same key write
only the first published result while it remains cached. First-put cleanup
detaches only empty files; successfully published slots survive a later exception.
Delayed writes cannot republish a retired generation or modify a
replacement backend. Detachment/eviction releases the last owner outside locks.

Slot writes pass a stack-allocated header and the existing result/validity bitmap
buffers to `pwritev`; they do not allocate or copy a complete slot buffer. Inputs
remain valid and unmodified through the synchronous put. Short or failed writes
do not publish the slot and return its ID for reuse while retaining its charge.

### 4.1 Full-Bitmap Materialization Budget

The storage budgets do not cover the decoded bitmaps returned by `Get`:
`memory.maxBytes` counts compressed `EntryPool` payloads and estimated metadata, while
`disk.maxBytes` counts disk slots. Both modes therefore use the independent
`materialization.maxBytes` heap budget.

Each backend first finds the matching entry or slot and checks its active
count under a shared lock. Missing or stale entries return `Miss` without
reserving bitmap capacity or allocating a result holder. Memory lookup retains
an immutable payload reference and releases both manager and pool locks;
disk lookup retains the file owner and uses only its per-file shared lock
during pread. Backend read handles and the acquisition/read helpers are private
to the immediate-read implementation; callers use `Get` or `GetWithStatus`.
Raw adapter prefetch calls `GetWithStatus`, which materializes the complete pair
on a hit and retains it in the adapter for `Eval()` to consume after joining prefetch.
Immediately before decoding or reading the value, the manager
reserves `2 * ceil(active_count / 64) * 8` bytes for the result/validity pair
and allocates its holder. The reservation is non-blocking. If it would exceed
the configured limit, `GetWithStatus` returns `ResourceLimit` without decoding
or reading the value. A successful lookup returns two aliasing `shared_ptr`s
backed by the per-lookup holder. The holder owns both bitmaps and the
reservation, so the bytes remain charged until the last result or validity
reference is released, including
after cache eviction, `Clear()`, or config rebuild. Decoded bitmap pairs are
not shared across queries; their aggregate live bytes are bounded instead.

RawData passive miss capture reserves the same pair size before calling
`reserve()` on its accumulation buffers. If no reservation is available, the
adapter evaluates normally one batch at a time but neither decodes a cache hit
nor captures a full-segment miss. Allocation and exception paths destroy the
buffers before releasing the reservation.

When single-flight is enabled, its immutable shared result pair and each
follower's private copy also reserve this budget. They remain charged until
their holders are released, independently of flight-table removal. Ordinary
query computation buffers, including the leader's original output, remain
outside this materialization budget.

Returned bitmaps own their materialization reservation. Raw adapters retain the
complete decoded pair for later batches, releasing the backend handle after
materialization. Exceptions release the lookup's payload reference and materialization reservation through ownership
cleanup. The storage reservation remains while the payload is still indexed
or held by another reader. Neither reservation's release path acquires the
manager or pool lock.

Offset inputs also require a complete cached pair and its full materialization
reservation. Subsequent batches gather positions from the private in-memory
bitmaps, preserving caller order and duplicates. Disk reads fetch the header
and both complete bitmaps once; no per-word disk read path remains. A sequential
batch covering the entire segment moves the private pair into its output, retaining
the lease with that output rather than copying the bitmap buffers.

### 5. Admission Control

Two admission policies are applied before writing a new entry:

- **Latency admission:** skip expressions whose miss-path evaluation duration is lower than `queryNode.exprCache.minEvalDurationUs`.
- **Frequency admission:** count observations by segment id, generation, expression signature, and active row count; admit the snapshot when its counter reaches `queryNode.exprCache.admissionThreshold`.

Frequency admission is mode-independent and is owned by `ExprResCacheManager`, not by `EntryPool`, so memory and disk use the same policy.

The tracker uses 262,144 one-byte counters (256 KiB per process). When frequency
admission is enabled, every 10,000 admission records trigger a synchronous
scan that halves all counters. The decay interval is independent of the slot
count, keeping old observations from accumulating as the table grows.

Existing keys do not bypass admission. The bounded tracker is approximate:
hash-slot collisions can share counters. Hashes combine segment id, generation,
the 64-bit hash and active count; exact storage identity also checks canonical
input and domains, but excludes active count.

### 6. Dynamic Refresh Semantics

All `queryNode.exprCache` parameters are refreshable.

Refresh behavior is conservative:

- `enabled=false` disables future cache get/put operations.
- When enabling a disabled cache, both startup and the refresh callback apply
  the current config before enabling cache access. Failed setup leaves it disabled.
- Changing backend configuration while enabled calls `SetConfig`.
- `SetConfig` rebuilds the backend and clears existing cache entries.
- In disk mode, `SetConfig` removes old `.cache` files in the target cache directory.
- Invalid config or disk directory creation failure disables the cache and clears backend state.

When thresholds such as `admissionThreshold` or `minEvalDurationUs` change, existing entries are not reinterpreted. They are dropped, and future evaluations repopulate the cache under the new policy.

Changing the effective `wholeFilter.*` policy resets only its own frequency
history and invalidates its outstanding tickets. Existing entries remain
available to eligible readers, including two-stage requests. Already started
reads and writes may finish. The ordinary tracker is released on disable.

The `singleFlight.*` settings refresh independently. Each update advances the
coordinator's policy epoch without rebuilding the backend or clearing its map.
New requests cannot join records from an earlier policy; existing waiters
observe the change during their timed checks and fall back. Existing leaders
retain cleanup ownership and are not forcibly cancelled. Lowering a limit does
not evict live holders; new registrations are rejected until usage permits them.

### 7. Expression Integration

The common integration path is `ExprCacheHelper::GetOrCompute`:

1. Check whether cache is enabled and the segment is eligible.
2. Reject growing segments, missing snapshots and non-cacheable system TTL predicates.
3. Reuse the logical signature to form `(segment_id, generation, signature)`.
4. Attempt cache lookup, distinguishing `Miss` from `ResourceLimit`.
5. On a genuine miss, use single-flight when the caller opts in and coordination
   is enabled; otherwise compute normally.
6. Measure evaluation duration when cache admission may need it.
7. Attempt cache insertion according to the selected path and write permission.

For Volcano-style batched expressions, `BatchedCachedMixin` loads or computes the full-segment bitmap once, then slices it on later `Eval()` calls.

#### Current sub-expression support

This subsection describes the process-level leaf cache controlled by
`queryNode.exprCache`. Two-stage search uses this same cache, as described in
[Two-Stage Search and Entity TTL](#13-two-stage-search-and-entity-ttl).

The current implementation is not a generic cache around every expression
evaluator. It is integrated only into execution paths that produce a reusable
full-segment result bitmap. Selecting the same logical expression does not by
itself make it cacheable: the expression must also select one of the integrated
execution paths below.

| Execution path | Integrated expressions | Conditions and exclusions |
|----------------|------------------------|---------------------------|
| Scalar index, including JSON path indexes | `UnaryRangeExpr` (comparisons, supported string pattern operations, and indexed array equality), `BinaryRangeExpr`, `TermExpr`, `JsonContainsExpr` (`Contains`, `ContainsAny`, and `ContainsAll`), JSON `ExistsExpr`, and the scalar-index branches of `BinaryArithOpEvalRangeExpr` and `TimestamptzArithCompareExpr` | The concrete scalar index must accept the operator. The generic integration covers normal scalar indexes and compatible typed JSON path indexes. An operator rejected by `ShouldUseOp` or an incompatible JSON path/type may fall back to `RawData`; it then participates only when it is in the RawData adapter's supported scope. NGRAM is explicitly routed to its own execution path. |
| JSON statistics | JSON `UnaryRangeExpr`, `BinaryRangeExpr`, `TermExpr`, all implemented `JsonContainsExpr` variants, and `ExistsExpr` | Sealed segments only. `plan_options.expr_use_json_stats` must be enabled, JSON stats must exist, and the nested path must be non-empty and contain no numeric path component. |
| Text index | `TextMatch`, `PhraseMatch`, and `TextMatchFuzzy` in `UnaryRangeExpr` | Uses `segment->GetTextIndex()`. Sealed segments only in both memory and disk modes. Growing text-index results bypass cache reads and writes. |
| RawData, including scans assisted by `SkipIndex` | Row-level `UnaryRangeExpr`, `BinaryRangeExpr`, `TermExpr`, `BinaryArithOpEvalRangeExpr` (primitive scalars, JSON, and ARRAY), `JsonContainsExpr` (JSON and ARRAY contains/any/all), JSON `ExistsExpr`, and `TimestamptzArithCompareExpr` | The resolved path must be `RawData`. Element-level output, VECTOR_ARRAY arithmetic, text-index operators, and NGRAM execution remain unsupported. A miss is inserted only after contiguous, unmasked full-segment coverage. |

The following paths do **not** currently write or read sub-expression entries:

- primary-key index paths;
- NGRAM phase-1/phase-2 execution;
- GIS/RTree execution;
- `NullExpr`, Bloom-filter expressions, field-to-field comparisons, and other
  expression classes that neither call the cache helper nor opt in to the
  RawData adapter;
- logical `AND`, `OR`, and `NOT` results. Their integrated child expressions
  may be cached independently, but the combined result is not cached here.

Some of these implementations keep a bitmap inside one physical expression
object (for example PK and NGRAM execution). That state only avoids duplicate
work within one execution and must not be confused with
`ExprResCacheManager`, which reuses results across requests.

Most offset-input/iterative branches bypass the sub-expression cache because
they evaluate only the supplied candidates. `BinaryRangeExpr` has explicit
full-bitmap-and-gather exceptions for JSON statistics.

#### Effective segment support by backend

The backend capability and the execution paths currently exposed by a segment
must both be considered:

| Result source | Memory, sealed | Memory, growing | Disk, sealed | Disk, growing |
|---------------|----------------|-----------------|--------------|---------------|
| Scalar / JSON path index | yes | no current production path | yes | no |
| JSON statistics | yes | no | yes | no |
| Text index | yes | no | yes | no |
| Eligible row-level RawData, with or without `SkipIndex` assistance | yes | no | yes | no |
| PK / NGRAM / GIS and other excluded paths | no | no | no | no |

Both backends reject growing segments before lookup or insertion. Scalar-index,
JSON-statistics, text-index and eligible RawData expressions can use the sealed
leaf cache. Two-stage requests and ordinary requests with `wholeFilter.enabled` can additionally use whole-filter caching.

#### RawData and SkipIndex integration

> **Status:** implemented. The support tables above include this path.

This implementation extends the memory and disk expression-cache modes to selected
row-level `SegmentExpr` implementations whose resolved execution path is
`ExprExecPath::RawData`. Two-stage search can read these leaf entries, while
requesting whole-filter caching and suppressing raw leaf writes.
It also does not cache `SkipIndex` decisions. The reusable artifact remains the
complete expression result for `[0, active_count)`: one result bitmap and one
validity bitmap, interpreted under the null-rejection mode recorded in the key.

The main constraints are:

- preserve Volcano-style batching instead of eagerly evaluating the whole
  segment on the first `Eval()` call;
- preserve the existing raw evaluator and its `SkipIndex` optimization on a
  cache miss;
- avoid raw-data prefetch and all raw/SkipIndex work on a cache hit;
- write an entry only after one expression instance has observed every row's
  unmasked result in contiguous order;
- retain an internal read-only adapter policy for callers that disable writes;
  ordinary requests enable raw leaf writes; two-stage requests suppress them
  to favor whole-filter entries;
- keep the cache best-effort: lookup, capture, admission, or storage failures
  must fall back to the normal raw path;
- when expression cache is disabled, preserve the original expression objects
  and hot execution path: no raw-cache state, per-batch branch, manager call,
  signature construction, timer, bitmap allocation, copy, or cursor bookkeeping.

##### Execution flow

```text
ExprSet construction, after normal compilation and optimization
  -> expression cache disabled: return the original expression tree unchanged
  -> expression cache enabled: decorate eligible SegmentExpr leaves

Driver prefetch (when enabled and forwarded by the operator)
  -> cache adapter determines the wrapped expression's execution path
  -> RawData + eligible: adapter calls GetWithStatus once
       -> hit: load the full result/validity pair and retain its reservation;
               release the backend handle and skip raw-data prefetch
       -> miss: delegate to the wrapped expression's existing raw-data prefetch
       -> resource limit: prepare raw data; disable cache capture for this instance

Eval
  -> wait for asynchronous prefetch; if none was scheduled, perform the same
     lookup and materialization synchronously through EnsureLookup
  -> hit: reuse the retained pair; move a whole batch, slice batches, or gather
          requested offsets in memory without another backend read
  -> miss: delegate to the existing RawData evaluator, including SkipIndex
           -> writes enabled: passively append the returned unmasked batch
              and put only after exact full-segment coverage
           -> writes disabled: do not observe admission, capture, or put

MoveCursor
  -> parent calls adapter: mark full-segment capture impossible, then delegate
  -> wrapped expression calls its own MoveCursor after producing output:
     adapter is not involved, so capture remains valid
```

The opt-in is implemented as a composition-based adapter around the original
physical expression, not as cache code embedded in every `SegmentExpr`. After
normal expression optimization, `CompileExpressions()` samples the process
cache enable flag once. If it is false, it returns immediately without walking
or rewriting the expression tree. If it is true, a decoration pass wraps only
supported leaves. Ordinary request compilation enables leaf writes. The internal write
policy gates admission, capture, and put, but not lookup. This keeps dynamic
casts and optimizer behavior unchanged and keeps the disabled Eval path
identical to the pre-feature path.

When Driver prefetch is enabled, operators that forward expression prefetch
schedule the adapter on the prefetch thread pool. The adapter resolves the
wrapped `SegmentExpr` execution path and calls `EnsureLookup` before delegating
raw prefetch. A hit decodes the full pair from memory or reads the slot header
and both complete bitmaps from disk, allowing it to skip `PrefetchRawData()`.
The full-pair reservation remains held with the retained bitmaps. A miss
prepares the wrapped expression's data; a materialization-budget rejection
does the same but disables cache capture for this adapter instance.

`Eval()` joins the prefetch future before consuming the pair. If no asynchronous
prefetch was scheduled, its `WaitPrefetch()` calls `EnsureLookup` synchronously.
A `std::once_flag` makes this lookup and materialization run at most once per
adapter. Subsequent offset batches gather from the private pair in memory.

This schedules cache-hit I/O and decoding before expression evaluation so they
can overlap other work. It also starts bitmap memory usage earlier. If an
expression is later skipped by short-circuiting, its prefetched pair may never
be consumed; the read cost and earlier budget occupancy are performance
tradeoffs, not a measured latency improvement. Prefetch does not compute and
populate a missing expression-cache entry; admission and capture remain on the
normal evaluation path.

On a hit, both cached bitmaps must have exactly `active_count` bits. A malformed
or stale value is a miss. The expression retains local `shared_ptr`s, so global
Clock eviction cannot invalidate a bitmap that is already being consumed.
After a valid hit, that expression instance keeps using the retained value in
the normal case. If allocating or copying a requested hit slice/gather fails,
the adapter discards the hit and evaluates that still-aligned batch through the
wrapped raw expression instead.

##### Per-expression state

Raw caching needs state separate from the existing index-result fields. It is
owned only by the cache adapter, which is not constructed when cache is
disabled. An illustrative adapter state is:

```cpp
enum class RawCacheLookupState { Unchecked, Ineligible, Miss, Hit };

struct RawExprCacheState {
    RawCacheLookupState lookup_state{RawCacheLookupState::Unchecked};

    // Full pair materialized during prefetch, or synchronously on first Eval.
    // Aliasing owners retain the materialization lease, not a backend handle.
    std::shared_ptr<TargetBitmap> result;
    std::shared_ptr<TargetBitmap> valid_result;

    // Logical row position consumed by sequential Eval/MoveCursor calls.
    int64_t sequential_pos{0};

    // Frequency admission is observed once, on the first real Eval after miss.
    bool admission_checked{false};
    std::optional<ExprResCacheManager::AdmissionTicket> admission_ticket;

    // Passive miss-path capture.
    bool capturing{false};
    bool full_coverage_possible{true};
    std::optional<ExprResCacheManager::MaterializationLease> capture_lease;
    TargetBitmap captured_result;
    TargetBitmap captured_valid_result;
    int64_t eval_duration_us{0};
};
```

`full_coverage_possible` states the correctness fact that matters: whether this
instance can still reconstruct the complete leaf-expression result. No
`eval_in_progress` flag is needed. Such a name describes a transient call-stack
condition, while cache correctness depends on whether rows were actually
evaluated and captured.

##### Cursor contract

The public `MoveCursor()` signature and the wrapped expression's implementation
do not change. Composition gives the two call sites different receivers:

- a parent such as `ConjunctExpr` sees the adapter. Calling the adapter's
  `MoveCursor()` means that the leaf result was not produced, so the adapter
  breaks full-coverage capture and then delegates physical movement to the
  wrapped expression;
- calls made internally by the wrapped expression after it has produced a
  result execute on the wrapped object itself. They advance its existing cursor
  without entering the adapter and therefore do not invalidate capture;
- on a cache hit, the adapter returns the known bitmap slice, advances its
  logical position, and directly calls the wrapped expression's `MoveCursor()`
  to keep the physical cursor aligned.

This removes the need for an `eval_in_progress` flag, a new
`AdvanceCursorBy()` API, or an audit-and-rewrite of existing result-producing
`MoveCursor()` calls. In particular, existing calls in `SliceCachedResult()` and
constant-result branches retain their current meaning.

| Situation | Cursor operation | Capture effect |
|-----------|------------------|----------------|
| Wrapped raw evaluator returns a normal batch; its existing code advances its own physical cursor | Adapter advances only `sequential_pos` | Append may continue |
| Adapter serves a cache hit | Adapter advances `sequential_pos`, then calls the wrapped expression's `MoveCursor()` | No capture exists on a hit |
| `ConjunctExpr` short-circuits an entire child batch | Parent calls the adapter's `MoveCursor()` | Set `full_coverage_possible=false`, stop and clear capture, then delegate cursor movement |

The adapter computes the actual tail size before delegation and advances its
own `sequential_pos`. Once coverage is broken, capture must not restart later in
the same adapter instance. This prevents a query whose first batch was
short-circuited from writing a suffix bitmap under a full-segment cache key.

##### Cache-hit serving

A helper such as `TryServeRawExprCache(EvalCtx&, VectorPtr&)` should return
whether the request was handled, rather than whether its output pointer is
non-null. End-of-stream is a handled cache hit whose output is legitimately
`nullptr`.

For sequential input:

1. compute `actual_rows = min(batch_size, active_count - sequential_pos)`;
2. move the private pair with its reservation when this batch covers the entire
   segment from position zero; otherwise slice both bitmaps at `sequential_pos`;
3. advance the logical position and call the wrapped expression's existing
   `MoveCursor()` once when `actual_rows > 0`;
4. return `nullptr` when `actual_rows == 0`.

For offset input, gather both bitmaps in the supplied offset order. Shuffled
offsets and duplicates are valid, and offset evaluation does not advance the
sequential cursor.

A full cached leaf result may be returned even when `EvalCtx` has a
`bitmap_input`: the bitmap is an evaluation-work mask supplied by
`ConjunctExpr`, not part of the leaf's logical semantics. Returning the full
leaf value preserves three-valued `AND`/`OR`/`NOT` results. The asymmetric rule
is important: a cache **hit** may ignore the mask, but a cache **miss** must not
capture a masked result because inactive leaf values were not computed.

The first implementation keeps `CanExecuteAllAtOnce() == false` for `RawData`.
Raw cache support must not silently change the surrounding batched operator
lifecycle.

##### Passive miss-path capture

`BatchedCachedMixin` and `ExprCacheHelper::GetOrCompute` are not used for this
path because they compute a full-segment value eagerly. Instead, the adapter
wraps the supported expression as a whole:

1. try to serve a hit;
2. record the logical start row and start the evaluation timer;
3. invoke the unchanged raw evaluator, which may use `ProcessDataChunks()` and
   `SkipIndex`;
4. inspect and append the returned batch;
5. put the value after exact full coverage.

A returned batch may be appended only when all of the following hold:

- the expression is row-level, not element-level;
- there is no offset input;
- `bitmap_input` is absent or all true for the batch;
- the batch starts at `captured_result.size()`, with no gap or overlap;
- result and validity have the same size;
- appending cannot exceed `active_count`;
- `full_coverage_possible` is still true and frequency admission allowed
  capture.

Violation of a coverage condition clears both capture buffers and permanently
sets `full_coverage_possible=false` for that expression instance. A put is
allowed only when both buffers have exactly `active_count` bits. Early operator
termination, cancellation, an exception, or a limit that stops consumption
therefore leaves an incomplete buffer and performs no put.

`eval_duration_us` is the sum of actual raw evaluator time across captured
batches. It excludes cache lookup, bitmap append/copy, compression, and cache
write time so that `minEvalDurationUs` continues to describe the cost avoided
by a future hit.

##### Admission before allocation

The current frequency check occurs inside `Put()`. That is too late for passive
raw capture: a one-off expression would already have allocated and copied a
full-segment pair of bitmaps before being rejected. The manager should expose a
forward-admission API:

```cpp
struct AdmissionTicket {
    uint64_t config_epoch;
    uint64_t key_hash;
    bool admitted;
};

AdmissionTicket ObserveMiss(const Key& key,
                            int64_t active_count,
                            SegmentType segment_type);
void PutAdmitted(const Key& key,
                 const Value& value,
                 const AdmissionTicket& ticket);
```

`ObserveMiss()` is called exactly once per physical expression instance, when
the first real `Eval()` begins after a cache miss. A miss observed only during
prefetch does not count, and an expression skipped exclusively through
`MoveCursor()` does not count. A masked `Eval()` may count as an occurrence even
though it cannot be captured.

With `admissionThreshold=2`, the first actual occurrence of a snapshot is
observed but does not allocate capture buffers; its second occurrence receives
an admitted ticket and may capture, subject to the frequency tracker's
approximate counting. `PutAdmitted()` skips only the duplicate frequency check;
latency, shape, generation, capacity, compression and eviction checks remain.
Tickets bind the admission hash to the config epoch. Growing segments and
retired/missing tokens cannot receive an admitted ticket. A config refresh or
disable/enable transition invalidates previous tickets. Latency admission still
runs after evaluation because its full duration is not known at first admission.

##### SkipIndex behavior

The cache-miss path keeps the existing skip callbacks unchanged:

| Expression | Existing raw skip predicate |
|------------|-----------------------------|
| `PhyUnaryRangeFilterExpr` | `CanSkipUnaryRange` |
| `PhyBinaryRangeFilterExpr` | `CanSkipBinaryRange` |
| `PhyTermFilterExpr` | `CanSkipInQuery` |
| `PhyBinaryArithOpEvalRangeExpr` | `CanSkipBinaryArithRange` |

When `SkipIndex` proves that a chunk cannot match, the raw processing helpers
leave its result bits false and invoke the evaluator callback with null data
where necessary to advance internal batch-mask cursors. A null-rejecting
consumer treats UNKNOWN and FALSE alike, so this path may omit column validity
and leave skipped NULL rows marked as valid FALSE. Such an entry is reusable
only by another null-rejecting evaluation. Under `NOT`, null rejection does not
propagate: nullable predicates retain exact validity, and their cache entries
use the separate three-valued key. Capturing complete row coverage alone does
not make entries interchangeable between these modes.

There is no separate cache for skip decisions. A skip decision is cheap,
chunk-scoped, and cannot replace a row-level result. On a result-cache hit,
`SkipIndex`, field validity, raw chunk access, and the evaluator are all bypassed.
An all-skipped expression is often cheap; latency admission should reject it
when reading a disk slot would cost more than re-running the skip checks.

For mutable columns, v1 must disable raw expression caching for predicates that
reference a patched column. A later version may include a per-(segment, column)
overlay version in the key. Independently, `SkipIndex` must remain patch-aware,
as specified in [Mutable Columns](20260709-mutable-columns.md#interaction-with-chunk-skip-stats-and-the-expression-cache).
The segment implementation in this branch does not yet expose mutable-column
patch/overlay state; adding that feature must add this eligibility guard before
RawData expression caching is enabled for patched columns.

##### Supported raw expression scope

The adapter uses `SupportsRawExprCache()` to opt in and the generic
`SegmentExpr` accessors `GetExecPath()`, `GetSegment()`, `GetActiveCount()`, and
`GetNextBatchSize()` to resolve the execution path, segment, active count, and
batch size. `GetSignatureForRawExprCache()` remains cache-specific because it
includes the RawData namespace and null-rejection mode. These interfaces add no
per-instance cache fields; when caching is disabled, expressions run without
the adapter. The adapter activates caching only when the resolved `exec_path_`
is actually `RawData`. This leaves existing scalar-index, JSON-statistics, primary-key,
text-index, and NGRAM branches unchanged.

The supported classes are row-oriented `SegmentExpr`s with stable expression
signatures and batch cursors compatible with the adapter. The original four
classes also cover the SkipIndex predicates above. JSON/ARRAY contains,
existence checks, JSON/ARRAY arithmetic and length comparisons, and timestamp
interval comparisons use the same capture/hit mechanism:

| Expression | Restrictions |
|------------|----------------------------|
| `PhyUnaryRangeFilterExpr` | Reject element-level mode, text-index operators, and the NGRAM special path. |
| `PhyBinaryRangeFilterExpr` | Reject element-level mode; cache only when its resolved path is RawData. |
| `PhyTermFilterExpr` | Reject element-level mode; cache only when its resolved path is RawData. |
| `PhyBinaryArithOpEvalRangeExpr` | Primitive scalar, JSON, and ARRAY fields, including JSON/ARRAY length comparisons. Reject element-level mode and VECTOR_ARRAY. |
| `PhyJsonContainsFilterExpr` | Row-level JSON/ARRAY `Contains`, `ContainsAny`, and `ContainsAll`; reject element-level mode. |
| `PhyExistsFilterExpr` | Row-level JSON existence checks; reject element-level mode. |
| `PhyTimestamptzArithCompareExpr` | Row-level TIMESTAMPTZ interval arithmetic and comparison; reject element-level mode. |

Decorate these expressions only after the normal compile and optimization
passes, and only when the setup-time cache gate is enabled. Do not add a cache
branch inside their top-level `Eval()`, templated evaluators, or skip callbacks.
A path selected as `ScalarIndex` but later using an offset-specific raw fallback
is outside the first version; it needs an explicit execution-path contract
before it can participate.

The JSON/ARRAY extension preserves the raw evaluator's result and validity
bits, including missing paths, JSON nulls, wrong value types, nullable fields,
mixed/nested JSON array values, and empty contains argument lists. The adapter
does not reinterpret these cases. Index and JSON-statistics branches retain
their existing integration; an adapter whose resolved path is not RawData
delegates to that branch without capturing a second entry.

`NullExpr` remains a follow-up: its non-nullable constant-result fast path has
an independent `precheck_pos_` cursor, which needs an explicit cache-hit and
external-`MoveCursor()` contract before opt-in.

The following remain excluded until they receive a dedicated design:

- element-level expressions, because their output domain is array elements
  rather than `[0, active_count)` and is incompatible with disk fixed slots;
- field-to-field `CompareExpr`, which owns multiple data cursors;
- GIS candidate/refine paths;
- Bloom expressions, whose current `IsCacheable()==false` protects against an
  incomplete key for large blobs;
- NGRAM phase-1/phase-2 execution;
- `MatchExpr`, `CallExpr`, and UDF-like execution until determinism, signature,
  and implementation-version requirements are defined.

Extensions use small opt-in overrides without changing the raw evaluators or
storage format. The manager continues to feed the same full result/validity
bitmap pair into the existing memory or disk backend.

##### Current backend matrix

| Raw result source | Memory, sealed | Memory, growing | Disk, sealed | Disk, growing |
|-------------------|----------------|-----------------|--------------|---------------|
| Eligible row-level RawData expression, with or without SkipIndex assistance | yes | no | yes | no |

This target matrix does not override expression-level exclusions or the mutable
column restriction. Disk remains sealed-only and retains its fixed row-count
validation.

##### Verification matrix

Raw-cache support is a behavioral change, so tests must prove both the stored
value and the work bypassed by a hit:

- **Admission:** threshold 2 observes once per expression instance rather than
  once per batch; frequency hashes include segment id, signature, and active
  count; one-off keys skip full-bitmap capture until admitted;
  never-evaluated `MoveCursor()` instances do not count; tickets reject a
  different segment, signature, active count, or config epoch; latency tests use
  synthetic durations rather than sleeps.
- **Sequential lifecycle:** for `active_count=2500` and `batch_size=1024`, a hit
  returns 1024, 1024, 452, then handled EOF; skipping a batch before evaluation
  positions the next batch correctly; retained hit bitmaps survive global
  eviction.
- **Coverage poisoning:** whole-batch conjunct short-circuit, a skipped first
  batch, and partial `bitmap_input` produce no entry; a later standalone leaf
  evaluation must still be correct. An internal result-producing
  `MoveCursor()` call on the wrapped expression must not poison adapter capture
  or double-advance; an external `MoveCursor()` call on the adapter must poison
  it.
- **SkipIndex:** all-skip, partial-skip, and no-skip cases for all four initial
  expressions, including chunk boundaries, the final partial batch, and
  nullable result/validity pairs.
- **Offsets:** a hit gathers shuffled and duplicate offsets from both bitmaps;
  an offset-input miss does not put.
- **Three-valued logic:** cached and uncached leaf results must be identical
  under `AND`, `OR`, and `NOT`, comparing both result and validity bitmaps.
- **JSON/ARRAY and timestamps:** exercise typed, mixed, and nested JSON
  contains values; empty contains argument lists; missing/null/non-array JSON
  paths; nullable ARRAY fields and out-of-bounds element arithmetic;
  JSON/ARRAY length comparisons; and timestamp interval comparisons. Check
  disabled evaluation, full-segment capture, read-only hits, offset gathers,
  skipped/masked batches, NOT, distinct signatures, and sealed generation
  invalidation. Counters must prove that hits bypass the actual evaluator and
  raw prefetch. Invalid JSON arithmetic must still throw without caching.
- **Backend/segment matrix:** memory sealed, disk sealed, and growing rejection
  in both backends.
- **Bypassed work:** mocks or counters prove a hit does not call
  `PrefetchRawData`, `prefetch_chunks`, `chunk_data`, `get_batch_views`,
  `GetSkipIndex`, or the raw evaluator.
- **Incomplete execution:** early stop, cancellation, and exceptions never put
  a partial value.
- **Concurrency:** simultaneous misses may duplicate capture work in v1, but
  the final entry and every returned result must be valid; single-flight
  suppression is a follow-up.
- **Isolation and performance:** singleton manager tests clear and restore
  enable/config state and use temporary disk directories. Benchmarks compare a
  disk hit with an all-skipped raw scan to tune `minEvalDurationUs`.
- **Disabled-path equivalence:** with cache disabled, assert that no adapter or
  `RawExprCacheState` is constructed and no manager, signature, timer, or bitmap
  capture hook is reached. Compare CPU time and allocations against the
  pre-feature RawData microbenchmark; any statistically significant regression
  blocks rollout.

Integration rules:

- Cache the full active-segment bitmap, not a single batch.
- Include all result-affecting parameters in the signature.
- Cache both result and validity bitmaps for nullable expressions.
- Do not mutate shared bitmaps returned from cache.

### 7.1 Single-Flight Coordination

Single-flight coordinates one eligible leaf expression on a sealed snapshot.
For example, `A AND B` and `A AND C` can share A without sharing either complete
filter. It is available with both memory and disk backends and requires both
`exprCache.enabled` and `exprCache.singleFlight.enabled`. Ordinary cache hits
return before consulting the flight table.

#### Supported execution paths

Cache support alone does not imply single-flight support. Only the following
complete computation boundaries pass `ExprCacheFlightOptions` to the helper:

| Entry point | Supported expressions | Eligibility requirements |
|-------------|-----------------------|--------------------------|
| `SegmentExpr::ProcessIndexChunksImpl` | Indexed unary comparisons, supported string pattern operations, binary ranges, IN/term predicates, compatible JSON path predicates, array equality, and JSON/array contains/any/all | The selected reader returns row coordinates, or the caller explicitly completes element-to-row projection and any exact refinement inside the compute lambda. Both result and validity must cover `active_count`. |
| `PhyUnaryRangeFilterExpr::ExecTextMatch` | `TextMatch`, `PhraseMatch`, and `TextMatchFuzzy` | Sealed segments only. The shared computation includes validity and covered-row normalization, not just the text query. |
| `PhyExistsFilterExpr::EvalJsonExistsForIndex` | JSON index EXISTS | The expression and selected reader must produce row-level results. |
| `PhyExistsFilterExpr::EvalJsonExistsForDataSegmentByStats` | JSON statistics EXISTS | The non-element-level expression computes the complete shredding and shared-data result in one lambda. |

Element-domain results are excluded even when their element count happens to
equal the segment row count. Array contains projects each term's hits to rows
before combining them. Indexed array equality completes candidate projection
and raw-array verification before sharing the result. Intermediate candidates
do not join a flight. Physical JSON flat index paths and their internal validity
artifacts have been removed.

Other JSON statistics paths with separate `TryCacheGet` and `CachePut` calls,
passive RawData capture, PK/NGRAM/GIS paths, whole-filter caching, and logical
`AND`/`OR`/`NOT` results do not participate. Arithmetic or other expression
paths are not implicitly enabled by their use of the result cache. Growing
segments remain excluded in both backends.

A final slice or gather is allowed when the coordinated computation is still
independent of request masks and offsets. Each request prepares its arguments
and reader selection before coordination, then
stores the returned bitmaps and advances its own cursor as it would on a cache
hit. The coordinator never retains a physical expression, reader, `EvalCtx`,
or callback that borrows another request's state.

RawData capture depends on later calls from the parent expression and can be
abandoned by short-circuiting, masking, offsets, or `MoveCursor`. A miss on this
path therefore cannot promise a complete result to waiting requests. Supporting
shared RawData computation requires an independent full-leaf evaluator bound
to the snapshot, with its own cursor and cancellation checks.

#### Identity and admission

A flight key is `(cache_key, active_count, cache_config_epoch)`, where
`cache_key` contains the segment ID, complete expression signature, and retained
generation token. The token must be valid and unretired before joining. Hash
collisions must still compare the full key. The token identifies the version;
the query's snapshot retains the actual read resources.
Only a genuine lookup `Miss` may enter coordination. Lookup errors and
`ResourceLimit` bypass it instead of allocating another materialized result.

Each writable logical miss calls `ObserveMiss` at most once, outside flight
locks. Leader rechecks and follower fallback do not count again. Admitted
tickets from writable participants can contribute to the leader's insertion
decision, preserving frequency admission across concurrent requests. The
leader closes that decision once before calling `PutAdmitted`; later arrivals
do not cause another write. Latency admission uses the leader's compute time,
excluding waiting, shared-result copying, and cache insertion.

Participation and write permission are independent. A read-only participant
can lead or follow but does not record admission. A read-only leader shares its
result without inserting it, even if a writable follower joins. A follower that
has joined a flight never performs its own cache insertion for that miss,
including after fallback. Requests rejected before joining evaluate normally
and may write under the existing admission rules.

#### Execution and completion

```text
cache lookup ---- Hit ----------------------> private request result
     |
    Miss
     |
flight registration
     +-- leader ---> second cache lookup ---> synchronous compute
     |                                           |
     |                                    complete result + validity
     |                                           |
     +-- follower --> bounded wait <---------- Ready
     |                    |                      |
     |               private copy          optional cache Put
     |                                           |
     +-- bypass ---> normal compute         remove flight record
```

A flight transitions once from `Computing` to either `Ready` or `Aborted`.
Registration returns an RAII handle that owns cleanup on every return or
exception. The leader checks the cache again after registration to close the
race with another completed writer. A second hit can satisfy the flight through
an immutable copy without another insertion. A second lookup failure aborts
coordination and wakes followers before normal computation continues.

The leader computes synchronously on its current query thread. It does not
queue work back onto the same worker pool. Only a complete result/validity pair
with both sizes equal to `active_count` may become `Ready`. Shape mismatch,
copy failure, cancellation, or computation failure aborts sharing without
changing the expression's normal result handling or error classification.

The leader reserves shared-result memory only after computation finishes,
immediately before constructing the immutable pair. Pending computations do
not reserve this budget, so ordinary cache hits can still use it for decoding.
If the reservation fails, the leader aborts sharing and wakes followers before
optional cache insertion, while retaining its own computed result.

Before reserving or copying either a computed result or a second cache hit,
the leader checks the flight's live follower count. With no followers, it aborts
sharing without allocating a shared pair; normal cache insertion is unchanged.
A follower joining after the check observes `Aborted` and falls back normally.
The count is a snapshot: followers leaving after a positive check can still
cause an unused copy, but no additional locking is needed around computation
or copying.

`Ready` is published before optional cache insertion. Followers need not wait
for compression, disk writes, or admission. Late followers may reuse a Ready
record while the leader is still inserting. The leader removes its map entry
on exit, matching both key and flight instance so old cleanup cannot remove a
new flight. The record is not retained as a second long-lived result cache.

The flight mutex protects the completion state and immutable result together.
Followers check the state under that mutex and wait with a predicate;
notifications occur after releasing it. Completion before waiting and spurious
wakeups are safe. A fixed `steady_clock` deadline is established when the
follower joins and is never extended by wakeups.

#### Waiting, cancellation, and fallback

Waiters check the caller's cancellation token, flight policy, cache epoch, and
generation retirement at timed intervals of at most 5 ms. This is a polling
interval, not a guaranteed cancellation latency under scheduler contention.
After Ready, the helper rechecks cancellation and cache identity around private
copying before returning the result.

| Condition | Behavior |
|-----------|----------|
| Ready and current identity | Reserve a private bitmap pair, copy the immutable result, and continue the request's own evaluation. |
| Wait timeout, leader abort, policy change, or invalid cache identity | Release coordination resources and compute independently without rejoining that flight or writing a duplicate entry. |
| Follower cancellation | Leave through the request's existing cancellation path; do not start fallback computation. |
| Leader exception or cancellation | Preserve the leader's error and abort the flight. Uncancelled followers evaluate independently. |
| Flight/waiter limit reached | Bypass immediately; do not wait for a slot. |
| Shared-result or private-copy budget/allocation failure | Release reservations and use normal computation. |

A follower timeout does not cancel the leader or remove a Computing record.
Fallback can produce duplicate computation, so single-flight does not guarantee
exactly one evaluation in all circumstances. `maxWaitMs` bounds condition
waiting, not total query duration, cache I/O, lock reacquisition, or synchronous
reader execution. The helper receives a cancellation token rather than a
separate absolute request deadline.

`ComputeScope` prevents a synchronous leader or bypass producer from recursively
joining another flight while computing. Internal validity helpers also remain
outside coordination. This avoids producer-to-producer waiting dependencies
without changing ordinary nested cache lookup. The guard is thread-local and
assumes no coroutine migration during the synchronous compute call.

#### Ownership, resource limits, and invalidation

The leader keeps its normal mutable output and creates an additional immutable
result/validity pair for the flight. Each successful follower receives a private
mutable copy, so moving, flipping, or slicing one request's result cannot alter
another request's result. Shared and follower copies use the materialization
leases described in [Full-Bitmap Materialization Budget](#41-full-bitmap-materialization-budget).
Their charges last until the actual bitmap holders are destroyed, independently
of map removal or backend clearing.

`maxFlights` counts live records, including detached records retained by
followers. `maxWaiters` and `maxWaitersPerKey` bound concurrent follower handles.
No separate key/metadata byte budget is imposed. These limits do not bound total
process RSS or ordinary expression computation buffers.

The coordinator uses its own map mutex and a mutex/condition variable per
flight. Map and flight locks are not nested. Computation, bitmap copying,
cache operations, and waiting do not hold the map lock; no request waits for
a flight while holding manager/backend locks. Cache identity checks during
waiting use atomic state rather than acquiring the backend lock.

Cache clearing or backend rebuild invalidates the cache epoch; disabling cache
and retiring the generation also prevent reuse. Old leaders may finish their
original queries but cannot populate a new backend epoch or retired generation.
Flight-policy updates use the separate policy epoch described in
[Dynamic Refresh Semantics](#6-dynamic-refresh-semantics).
[Segment Lifecycle](#8-segment-lifecycle) keeps atomic retirement inside the
publication lease and backend detachment outside it. Publication does not
acquire flight locks or wait for a producer. Flight registration alone does not
mark backend use, so an unused generation retains the retirement fast path.

### 8. Segment Lifecycle

Each sealed `PublishedSegmentState` owns an `ExprCacheGeneration` token with a
process-unique, monotonically allocated ID. Staging a state can consume an ID;
only the published snapshot is visible to queries. IDs need not be contiguous,
are never reused within the process, and are not stored in segment metadata.
Disk cache files are not reused across restarts.

Read-state forks and adoption clone the published metadata with a fresh token
while sharing column, index, and reader resources. Publishing or destroying one
instance therefore does not retire another instance's cache generation.

All online state publications pass through `PublishStateOnline`. After acquiring
the exclusive `PublishLease` and draining old readers, it retires the previous
token with an atomic flag and publishes the new state before releasing the
lease. Backend detachment happens after releasing the lease: backend cleanup
must not hold a segment publication lease. This post-publication
cleanup is best effort: cache initialization or detachment exceptions cannot
turn an already committed publication into a reported failure. Gate acquisition failures
and cancellation leave the previous token and
cache intact. Successful publications conservatively invalidate the entire
segment generation, including schema/index-only changes. The sealed destructor
retires its own final token; it never erases a newer instance with the same ID.
There is no generation-zero erase API; cleanup uses the exact sealed token.

`Get`, admission, and `Put` check the atomic retirement flag under the manager
state lock. Puts that passed the check before retirement may finish in the old
generation. Disk detachment does not wait for their I/O; they retain an owner
but cannot republish themselves. Memory detachment drains its pool operations.
Retirement remains effective across `Clear`, config rebuild, and disable/enable
because the flag belongs to the token rather than the cache backend. A delayed
writer carries its original snapshot token; it cannot recreate retired entries
or write its bitmap under the latest generation. Admission tickets also include
generation in their key hash.

Retirement and first backend use share one atomic token state. After admission,
`Put` registers backend use under the shared manager lock, before creating any
memory entry, disk file, Clock record, or ineligible-segment metadata. If
retirement wins, registration rejects the write. If registration wins,
retirement observes the sticky backend-use bit and takes the exclusive manager
lock to exclude metadata publication and drain memory writes. Disk I/O already
holding a file owner may finish after detachment without republishing.
A retired token with no backend use returns without
acquiring that lock, including during sealed publication and destruction.
The bit is never reset by eviction, Clear, or disable/re-enable; the current
enabled flag is not evidence that a generation needs no cleanup. Misses,
admission observations, and single-flight participation alone do not set it.
Existing single-flight handles retain their own lifetime; retired followers
fall back and late leaders cannot repopulate the backend.

Memory entries have a secondary intrusive list per `(segment_id, generation)`.
Retirement visits only that generation, detaches entries from the lookup map and
Clock, and returns an allocation-free ownership chain. Disk retirement removes
that generation's file and Clock/ineligible metadata from the manager. Payload
and file destruction happen after both cache locks and the PublishLease are
released. Reader-held payloads remain charged until their last owner releases
them. Disk reservations likewise survive detachment until file cleanup finishes.
Generation-specific filenames keep delayed cleanup from deleting a new file.
Failed unlinks are logged without retry. Rebuild skips all current-process files,
so it does not reclaim current-process leftovers. A later process using the same
directory may clean them up; successful reclamation is not guaranteed.

The tradeoffs are extra per-entry list links/index metadata, a shared token per
snapshot, and cache warming after every publication. Retiring a heavily cached
segment still takes time proportional to its own entry count under the manager
lock; it does not scan unrelated segment entries. Existing frequency counters
are bounded/aged and can retain old generation hashes; they cannot authorize a
retired token. Out-of-band object overwrites without a Milvus state publication
are outside this mechanism: refresh/reopen must publish the new reader state.

### 9. Metrics and Resource Accounting

The cache reports storage and materialization usage, and successful lookups:

| Metric | Meaning |
|--------|---------|
| `internal_cache_loaded_bytes{data_type="OTHER", location="MEMORY"}` | Live compressed payload capacity plus estimated entry metadata, including reader-held retired payloads, and reserved bytes for decoded hits, RawData captures, and single-flight shared/follower bitmap pairs in both backends. |
| `internal_cache_loaded_bytes{data_type="OTHER", location="DISK"}` | Reserved file headers and allocated slots, including staged writes and reader-held detached files. |
| `internal_expr_cache_hit_total` | Total successful expression cache lookups across memory and disk modes. |

The shared memory budget updates the memory gauge when a payload's reservation
is acquired or released. Clear, rebuild, config failure, and switching to disk
do not reset charges for payloads still held by readers. `GetMemoryBytes()`
exposes this counter even when the current backend is disk.
The shared disk budget increments its gauge on reservation and decrements it
when the owning file is destroyed after close/unlink is attempted, including when
unlink fails. Index detachment and backend switches do not reset this gauge.
Failed-unlink leftovers are not charged; this is not a strict physical disk cap.

`internal_expr_cache_hit_total` increments exactly once when an immediate read
through `Get` or `GetWithStatus` successfully materializes the complete pair.
Misses, stale entries, and materialization-budget rejections do not increment it.
Reusing a flight result is not a backend cache hit and does not increment this counter.

Decoded hit values, RawData capture buffers, and single-flight shared/follower
bitmap pairs are accounted separately by
the materialization lease counter and bounded by
`queryNode.exprCache.materialization.maxBytes`. This counter is available
through `GetMaterializationBytes()` for tests and diagnostics. Successful lease
acquisition adds its reserved bytes to the cachinglayer MEMORY gauge; lease
release subtracts them. Lookup misses and rejected reservations do not add a
materialization charge; an admitted miss capture is charged when it reserves
its buffers. Clear, disable, and reconfiguration retain the charge
until outstanding bitmap owners or capture buffers release their leases.
Disk-backed materializations also contribute to MEMORY, not DISK. The storage
and materialization budgets remain independent despite sharing this gauge.

Disk usage is synchronized after:

- disk put,
- segment erase,
- clear,
- config rebuild,
- disk config failure cleanup.

### 10. Concurrency

`ExprResCacheManager` uses:

- `state_mutex_` for config and active backend state;
- `disk_files_mutex_` for the disk segment-file map;
- `disk_clock_mutex_` for segment-level disk Clock metadata;
- the shared compressed-payload budget mutex for short accounting updates;
- the materialization-budget mutex for non-blocking byte reservations;
- the shared disk-budget mutex for reservation and gauge updates;
- atomic `enabled_`.

`Get` and `Put` re-check `IsEnabled()` after acquiring `state_mutex_`. Memory
lookups that already acquired an immutable snapshot may finish after disable,
clear, or config refresh; they do not access the backend again.

Backend concurrency:

- `EntryPool` retains a shared index lock only while finding and retaining the
  payload. Decoding holds neither the pool lock nor the manager state lock;
  puts and erases take the exclusive pool lock.
- `DiskSlotFile` readers hold a shared file lock during pread; writers hold a
  separate writer mutex and publish completed slots under the index lock.
- Disk accounting reads the shared reservation counter without acquiring file locks.

Single-flight uses independent map and per-flight locks as described in
[Single-Flight Coordination](#71-single-flight-coordination). Backend locks
never cover flight waits, and the coordinator does not perform cache I/O.

### 11. Disabled Path Performance

The cache is enabled by default. Setting `queryNode.exprCache.enabled=false`
retains the disabled-path behavior below.

For the RawData integration, returning early inside cache-manager
methods is not sufficient: reaching those methods or a per-batch cache wrapper
would already add work to the hottest path. `CompileExpressions()` checks the
process enable flag once, after existing compilation and optimization. When it
is false, it returns the original expression tree unchanged. No raw-cache
adapter or state is created, and `Eval()`, `MoveCursor()`, and `PrefetchAsync()`
dispatch exactly as they did before this feature.

The single setup-time enable check is the only allowed new operation for a
query compiled while cache is disabled. In particular, the disabled RawData
path has:

- no per-expression or per-batch atomic load or cache branch;
- no cache signature construction or hashing;
- no manager lookup, lock, admission observation, or config-epoch read;
- no timer calls;
- no capture bitmap allocation, reserve, append, copy, or compression;
- no extra cursor state or cursor update;
- no expression-tree decoration or additional virtual dispatch.

Enablement is therefore snapshotted at expression-tree construction for the
RawData adapter. Enabling cache affects newly compiled expression trees; it does
not retrofit an in-flight undecorated tree. Disabling cache still takes effect
immediately in the manager for get/put safety. An already decorated in-flight
tree may fall back to its wrapped evaluator, but this cost applies only to a
tree created while cache was enabled.

Disabled-path equivalence is an acceptance gate, not an informal goal. Unit
tests verify that no adapter/cache hook is reached, and allocation plus CPU
microbenchmarks must show no statistically significant regression from the
pre-feature RawData path.

Integration code should avoid doing cache-only work when disabled. In particular:

- do not build expression cache signatures before checking the query/context cache flag;
- do not clone bitmaps only for cache writes unless the cache is eligible;
- only measure miss-path evaluation time when the result may be admitted into the cache.

With expression caching disabled, `GetOrCompute` skips cache identity and
signature construction before coordination. With single-flight disabled or an
initial cache hit, it does not access the flight map, register waiters, or copy
bitmaps for sharing.

### 12. Failure Handling

The cache is best-effort and must not fail user queries.

Failure behavior:

- invalid mode disables cache;
- non-positive memory or disk size disables cache;
- disk directory creation failure disables cache and clears backend state;
- disk file removal failures are logged as warnings;
- cache miss, stale entry, or ineligible segment falls back to normal expression evaluation.
- query-path cache-only key construction, bitmap cloning, lookup,
  materialization, compression, and storage exceptions are contained at the
  cache boundary; source-of-truth expression evaluation remains outside that
  boundary and its exceptions continue to propagate normally.

Single-flight registration, sharing, and private-copy failures are optional
cache failures and fall back to normal evaluation. Expression exceptions and
request cancellation remain observable through their existing query error
paths; they are not converted into successful empty results. Leader cleanup
must abort unfinished coordination and release waiting requests.

### 13. Whole-Filter Caching, Two-Stage Search and Entity TTL

Ordinary Search and Query requests can opt in through
`queryNode.exprCache.wholeFilter.enabled`. Without both switches, the operator
skips whole-tree eligibility checks, signature construction, reads, admission
and writes. Iterative postfilters and element-level output are outside this path.

On eligible sealed snapshots, look up the final exclusion bitmap before
prefetching leaves, or on first output if driver prefetch is disabled. A hit
skips leaf prefetch and evaluation. On a miss, ordinary leaf policies still
apply. After a complete evaluation, observe the miss once, across all batches,
before reserving temporary space or copying bitmaps. The ordinary tracker uses
the same approximate counting algorithm and decay interval as the leaf tracker
with an independent observation count. With a threshold of five, the fifth
miss normally admits a write and the sixth execution can hit. Warm leaves may
reduce evaluation time, so whole filters skip latency admission. Backend
capacity, materialization limits and snapshot checks still apply.

The counters `internal_expr_cache_whole_filter_hit_total`,
`internal_expr_cache_whole_filter_miss_total` and
`internal_expr_cache_whole_filter_admitted_total` cover ordinary requests.
Admissions count frequency decisions before storage and memory limits.

`FilterBitsNode` retains the existing whole-predicate bitmap cache. The two-stage
request builders set `EnableExprCache` in both stages; stage 1 can insert the
filtered-row bitmap and stage 2 can reuse it before vector search. This skips
combining/evaluating the predicate tree again. Ordinary leaf entries are not
an equivalent replacement, since masked children of a compound expression may
not produce a cacheable full-segment result.

`autoIndex.twoStageSearch.enabled` controls the two-stage algorithm (default
false, also subject to eligibility thresholds). `queryNode.exprCache.enabled`
controls the shared expression cache backend (default true). Two-stage
reuse requires both the backend and request opt-in and uses the original
`admissionThreshold` regardless of the ordinary whole-filter setting. The two-stage algorithm
can execute without caching; ordinary requests can use leaf caching without
enabling two-stage search. Request/proto flags and merge compatibility checks
are retained. Two-stage requests suppress raw/TextMatch leaf writes to avoid
duplicating these entries with whole-filter results.

Whole-filter entries use domain 3 of the memoized logical signature and include
the TTL field and physical time when applicable. They share snapshot generation
identity, storage and materialization budgets with leaf entries.
Hits move the private decoded pair into the output with its lease. Misses and
budget failures evaluate the predicate normally; downstream MVCC/deletion
visibility still applies.

Generated TTL comparison/OR nodes carry a local non-cacheable policy,
honored by raw decoration and indexed leaf paths. This does not propagate to
the user filter or its enclosing AND, nor disable the whole-filter cache;
whole-filter TTL correctness relies on the dynamic context in its key.
The stable `TTL IS NULL` child retains its default cache policy. Currently
`PhyNullExpr` reads field/index validity without using the shared result cache;
removing a policy restriction does not add a new cache integration.

For two-stage search, `QueryContext` can allow whole-filter cache reads and
writes while disabling sub-expression cache writes. This prevents caching both
a full-filter bitmap and duplicate child-expression bitmaps for the same
request path. Existing sub-expression entries remain readable; on a miss, the
request may participate in an eligible leaf flight without affecting admission
or populating the sub-expression cache. If it cannot reuse a flight, it evaluates
normally. A read-only leader also remains read-only even when writable
followers join. Whole-filter results themselves do not join leaf flights.

## Correctness Guarantees

- **No stale row-count reuse.** Every cache hit verifies `active_count`.
- **Nullable correctness.** Result and validity bitmaps are cached together.
- **Sealed only.** Both backends require a live sealed snapshot generation.
- **Best-effort fallback.** Misses and cache failures fall back to regular expression evaluation.
- **Independent result ownership.** Flight followers receive private mutable
  bitmaps; no caller can modify the immutable shared result.
- **Complete results only.** Only complete row-level result/validity pairs can
  satisfy a flight, with the same generation, signature, row count, and cache epoch.
- **Bounded coordination.** Wait deadlines and record/follower limits permit
  fallback without blocking on capacity or forcing duplicate-work suppression.
- **Config changes do not reinterpret entries.** Backend refresh drops existing
  entries; flight-policy refresh changes coordination without clearing the backend.

## Compatibility and Migration

The feature is controlled by `queryNode.exprCache.enabled`, defaulting to `true`.
Deployments with an explicit `false` setting retain that override.

All config values are refreshable. Operators can enable, disable, or tune the cache without restarting QueryNode.

Single-flight is independently disabled by default. Enabling it only affects
eligible sealed cache misses; disabling it preserves ordinary expression caching.

The feature does not change client-facing API or query semantics.

## Test Plan

- `ExprResCacheManager` basic put/get.
- Enable/disable behavior.
- Segment erase in memory and disk mode.
- Memory mode Clock eviction.
- Memory mode active-count stale check.
- Memory and disk frequency admission.
- Memory and disk latency admission.
- Disk mode fixed-slot put/get.
- Disk mode global used-byte capacity eviction.
- Disk mode segment-level Clock eviction.
- Disk mode config rebuild and old `.cache` file cleanup.
- Disk directory creation failure disables cache.
- Disk row-count mismatch rejects inconsistent snapshot shapes.
- Concurrent `SetConfig` with get/put.
- Expression integration tests for TextMatch, JSON, Exists, Term, Range, and index/stat paths.
- Growing TextMatch, PhraseMatch, and TextMatchFuzzy bypass both cache writes
  and unrelated backend entries with the same segment ID.
- RawData disabled-path structural, allocation, and CPU equivalence tests.
- Two-stage requests preserve whole-filter reuse, dynamic TTL keys and snapshot
  invalidation, while ordinary requests retain leaf caching.
- TTL evaluation, typed IN normalization, full-pair offset-hit budgets,
  moved-output leases, staging failures and retirement during blocked disk I/O.

### Single-Flight Verification

Use controlled concurrency windows to verify behavior rather than relying on
sleep timing alone. `ExprCacheFlightTest.cpp` covers the coordinator/helper
protocol, `ExprCacheFlightIndexTest.cpp` covers real scalar/JSON/array callers,
`ExprCacheFlightTextTest.cpp` covers text callers,
`ExprCacheFlightJsonStatsTest` in `JsonContainsByStatsTest.cpp` compares concurrent
JSON-statistics EXISTS evaluation with RawData, and
`internal/util/initcore/expr_cache_flight_test.go` covers configuration refresh
and recovery from invalid limits. Coordinator/helper and scalar-index tests
run against both memory and disk backends.

| Scenario | Required behavior |
|----------|-------------------|
| Concurrent identical eligible misses with sufficient budget and wait time | One computation and at most one insertion attempt through the flight. |
| Different signatures, parameters, segments, generations, row counts, or epochs | No cross-identity reuse. |
| Result ready before a follower waits; spurious wakeups | Correct result without lost notifications or deadline extension. |
| Result computed while validity is still pending | Followers cannot consume a partial pair. |
| Nullable scalar, JSON, text, and projected array predicates | Result and validity match independent evaluation; each request advances its own batch cursor or gathers its own offsets. |
| Element count equals row count | Element-domain results still bypass coordination. |
| Move or mutate a request result | Other requests and the cache remain unchanged. |
| Leader error/cancellation; follower cancellation/timeout | Correct error ownership or fallback, with no leaked records, waiters, or reservations. |
| Nested validity computation | No recursive flight wait. |
| Budget, flight, or waiter limit reached | Immediate bypass or normal fallback without exceeding the configured limits. |
| Admission rejects insertion or cache I/O blocks after Ready | Followers can use the completed result independently of the cache write. |
| No followers, or all followers depart before completion | No shared bitmap allocation or reservation, including during blocked cache insertion; late followers fall back safely. |
| Read-only leader or follower | Coordination does not grant cache-write permission or duplicate admission observations. |
| Clear, backend refresh, flight-policy refresh, disable, or generation retirement | Cache epochs and retired tokens reject stale writes; policy changes stop further joins/waits on old flights. Publication does not wait for a flight. |
| Unused generation retirement during unrelated disk I/O | No backend lock wait; first backend use racing retirement remains safe. |
| Disabled cache, disabled single-flight, or warm hit | No flight-map access or sharing-only allocation. |

`tests/integration/exprcacheflight` exercises concurrent RPC query and group-by
results for scalar comparisons, ranges, IN, string patterns, array predicates,
JSON predicates, and text match variants. The configurations include disabled
caching, disabled coordination, memory and disk modes, and low flight/waiter
limits. Repeated requests, deletion after warmup, and collection release/reload
check result correctness across cache and lifecycle states. RPC concurrency
alone does not prove coalescing or force a timeout; controlled C++ barriers
verify those behaviors and computation counts.

Workload validation should include shared leaves
across different filters, distinct keys, mixed hot/cold traffic, slow producers,
cheap predicates, and large bitmaps. Measure computation counts, CPU, QPS,
p50/p95/p99, and memory under mixed worker-pool load before claiming a throughput
or latency benefit.

## Known Limitations and Follow-Ups

Current limitations:

- Disk cache files are temporary process-local cache files and are not reused after restart.
- Disk mode stores raw bitmaps; compression is memory-only.
- Disk mode supports sealed segments only.
- Cache key quality depends on canonical signature stability and completeness;
  complete identity is checked even when 64-bit hashes collide.
- Current metrics expose usage bytes and backend hit counts, but not flight
  reuse, wait, fallback, admission, or eviction counts.
- Single-flight applies only to the explicitly integrated complete row-level
  computations in the support table; other cached paths are not automatically eligible.
- Synchronous followers still occupy execution threads and can retain read
  resources longer. Waiting does not interrupt a blocked synchronous reader.
- Prefetch can occur before flight registration, so duplicate prefetch I/O is
  not necessarily suppressed.
- Immutable sharing and private copies add work. Cheap expressions, warm hits,
  and distinct-key traffic may not benefit; defaults are not workload tuning results.

Potential follow-ups:

- Add hit/miss/admission/eviction counters.
- Add memory/disk backend latency metrics.
- Evaluate compressed disk slots if disk footprint becomes a bottleneck.
- Introduce a structured expression signature builder to reduce reliance on hand-written `ToString()`.
- Add an operational option to choose whether disabling cache should clear existing entries.
- Audit complete compute boundaries before integrating the remaining JSON
  statistics paths into single-flight.
- Evaluate an independent full-leaf RawData evaluator before allowing requests
  to wait for raw scans; account for work that parent short-circuiting would skip.
- Evaluate non-waiting RawData capture ownership separately if duplicate
  capture buffers or cache writes are a measured problem.
