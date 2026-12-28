# Async Storage V3 Field-Data Loading

- **Created:** 2026-08-11
- **Author(s):** @sparknack
- **Status:** Under Review
- **Component:** QueryNode, Segcore, Storage, Caching Layer
- **Related Issues:** [milvus-io/milvus#51245](https://github.com/milvus-io/milvus/issues/51245)
- **Implementation:** [milvus-io/milvus#51246](https://github.com/milvus-io/milvus/pull/51246)
- **Internal-wait and configuration follow-up:** [milvus-io/milvus#55541](https://github.com/milvus-io/milvus/pull/55541)

## Summary

This design describes the default asynchronous load path for field data backed
by the Storage V3 manifest and column-group reader. The existing caching-layer
`Translator` interface remains synchronous, but the work behind
`ManifestGroupTranslator::get_cells()` is decomposed into coroutine-based read
windows that can overlap remote reads without dedicating one load worker to
each blocking storage request.

Before installing these translators, the batch load path also opens projected
chunk readers through the native asynchronous reader factory.

The design has six main properties:

1. Projected chunk readers are opened on the async-load executor with at most
   16 concurrent opens per call, then passed to translator construction.
2. Requested cache cells are sorted by their physical row-group position and
   grouped into byte-bounded, contiguous read windows.
3. Every window jointly reserves transient bytes and one process-wide load
   admission slot before its storage read is submitted.
4. Remote reads run through the native asynchronous `ChunkReader` API on a
   priority-aware executor.
5. In-memory finalization stays on the load executor, while mmap finalization
   may move to a dedicated local-file executor so blocking file writes do not
   occupy remote-load workers.
6. Caller cancellation and the first sibling failure cancel pending windows;
   failures are published before a window releases its budget lease.

The path is guarded by the internal
`queryNode.segcore.load.asyncReadEnabled` switch, which defaults to
`true`. Explicitly setting it to `false` selects `LoadCellBatchesAsync`, which
awaits admission and HIGH/LOW tasks that perform synchronous reads and
finalization. The retired future-returning `LoadCellBatchAsync` API and `CellLoadFuture` alias are removed.
Change the mode by restarting QueryNode so readers capture the selected mode.
Outer synchronous wrappers and MIDDLE scheduling remain unchanged.

This document covers Storage V3 field data and JSON key-stat column groups.
Index loading is covered by the [index loader design](../legacy-index-async-loading.md).

## Terminology

This document follows the names used by the current Segcore implementation:

| Term | Meaning |
|---|---|
| cache cell | The caching-layer unit returned by a translator. One cell contains one or more adjacent row groups. |
| row group / chunk | A physical reader unit addressed by `ChunkReader`; `chunk_indices` are row-group indices in this path. |
| reader open | Preparing one projected `ChunkReader` through `Reader::get_chunk_reader_async()`, before a translator can load its cells. |
| read window | One async storage request containing one or more adjacent cache cells and all row groups belonging to them. |
| loaded bytes | The estimated final decoded size used to split read windows. |
| transient bytes | The estimated peak temporary memory held from admission through finalization. This is the memory dimension charged by load admission. |
| admission slot | One admitted, unfinished load window, legacy field-data batch, index stream slice, or async metadata preparation operation. It is released with the transient-byte reservation. |
| finalization | Converting Arrow record batches into Milvus `GroupChunk` data, including local mmap-file materialization when enabled. |

This feature is part of the Storage V3 load path. The `storagev2translator`
namespace retains its historical name; it does not define the feature's public
terminology. Loading configuration now lives under `queryNode.segcore.load`,
with native settings in `storage/LoadConfig`. The old
`queryNode.segcore.storageV2.*` loading keys and `common` admission keys are
removed without compatibility aliases. Existing overrides must migrate as
described under [Configuration and Rollout](#configuration-and-rollout).

## Motivation

### Original behavior

Before the coroutine refactor, the manifest translator loaded cells through
the now-removed `LoadCellBatchAsync` API:

```text
cache miss
  -> build CellSpec entries
  -> group adjacent cells into batches
  -> submit batch to the load thread pool
  -> call synchronous ChunkReader::get_chunks()
  -> materialize Arrow tables into GroupChunk
  -> return futures to the synchronous translator
```

This path already merged adjacent row groups and applied load admission.
The current synchronous backend retains those properties and still occupies a
HIGH/LOW worker during each synchronous storage call, even though its caller
awaits completion through `LoadCellBatchesAsync`. For a
wide schema, many row groups, or high object-storage latency, useful parallelism
therefore depends on occupying more load threads.

### Desired behavior

The new path should allow one request to have multiple admitted remote reads in
flight while preserving the existing cache-cell contract and controlling peak
temporary memory. It must also retain load priority, cancellation, mmap
semantics, and error categories across coroutine and executor boundaries.

## Goals

- Open projected chunk readers asynchronously for manifest batch loads and
  JSON key-stat column groups, with bounded per-call concurrency.
- Use the native `ChunkReader::get_chunks_async()` path for Storage V3
  field-data reads.
- Overlap independent read windows without blocking a worker for each remote
  I/O wait.
- Bound admitted transient data across concurrent load calls with the existing
  process-wide load budget.
- Preserve high- and low-priority load scheduling in both budget admission and
  executor queues.
- Preserve the requested cache-cell result order even though physical reads are
  sorted and may complete out of order.
- Keep memory-mode and mmap-mode finalization behavior compatible with the
  existing translator.
- Cancel pending sibling windows after the first failure and propagate the
  original typed error.
- Enable asynchronous storage reads by default while retaining an explicit
  synchronous-backend fallback.
- Reuse the same async pipeline for normal manifest field data and JSON
  key-stat column groups.

## Non-Goals

- Index-loader design, which is documented separately.
- Removing the synchronous storage backend. Its caller now uses
  `LoadCellBatchesAsync`; the old future-returning batch API is removed.
- Changing the public caching-layer `Translator` interface to return a future
  or coroutine.
- Making the entire segment-load API asynchronous. Top-level `Reader::create()`
  and the outer load/translator interfaces remain synchronous.
- Changing cache-cell sizing or cache eviction semantics.
- Allowing a zero-byte read window. A read-window target must be positive.
- Guaranteeing immediate cancellation of a storage request that has already
  been started by the storage library. The pipeline prevents further useful
  work and waits for started children to finish safely.
- Adding dedicated per-window metrics in this PR.

## Architecture

### Integration boundary

`ManifestGroupTranslator` continues to implement the synchronous caching-layer
interface:

```cpp
std::vector<CellResult>
ManifestGroupTranslator::get_cells(OpContext* ctx,
                                   const std::vector<cid_t>& cids);
```

Each translator retains the mode selected during preparation or construction.
A cache miss then selects one of two implementations:

```text
ManifestGroupTranslator::get_cells()
  -> blockingWait(get_cells_async())
       |
       +-- enable_async_load_ == false
       |     -> co_await get_cells_legacy()
       |     -> co_await LoadCellBatchesAsync()
       |          -> await admission and HIGH/LOW task completion
       |          -> tasks perform synchronous reads and finalization
       |
       +-- enable_async_load_ == true
             -> co_await get_cells_via_async_pipeline()
             -> co_await LoadCellsAsync()
```

The outer call is still synchronous because the caching-layer contract is
unchanged. Both branches await their internal work, but only the enabled branch
uses native asynchronous storage reads through `LoadCellsAsync`. The disabled
branch still performs blocking I/O inside HIGH/LOW tasks. Outer synchronous
wrappers and MIDDLE scheduling remain in place; removing them is separate work.

The switch is passed into translators created for:

- eager and lazy Storage V3 sealed-segment column groups; and
- eager and lazy JSON key-stat column groups.

### Async reader preparation

Reader preparation and cell loading are separate stages:

| Stage | Entry point | Responsibility |
|---|---|---|
| reader preparation | `OpenChunkReadersAsync()` in `AsyncChunkReader` | Open projected readers through `Reader::get_chunk_reader_async()` and return them in request order. |
| cell loading | `LoadCellsAsync()` in `AsyncLoadPipeline` | Use an already prepared reader to admit read windows, call `ChunkReader::get_chunks_async()`, and finalize cells. |

`OpenChunkReadersAsync` takes a shared storage `Reader` and a list of
`ChunkReaderOpenSpec` entries. Each entry supplies a column-group index and
shared projected-column names. The returned task is lazy: storage opens start
when it is awaited. The executor keep-alive and `OpContext` cancellation token
are captured at call time, and the reader and projections remain owned until
the opens finish.

For manifest batch loads, the flow is:

```text
build manifest load tasks and projected-column specs
  -> capture enableAsyncLoad
  -> blockingWait(OpenChunkReadersAsync())
       -> shared priority-aware async-load executor
       -> collectAllWindowed(max concurrent opens = 16)
       -> await shared load slot (zero transient-byte charge)
       -> Reader::get_chunk_reader_async(column_group_index, needed_columns)
       -> validate status and non-null reader
       -> release each slot after its open drains
       -> return readers in spec order
  -> reuse prepared readers for column-size estimates
  -> move each reader into its MIDDLE-pool load task
  -> construct ManifestGroupTranslator with the prepared reader
  -> load cells on warmup or cache miss
```

The outer preparation call still waits for the batch before dispatching its
translator-construction tasks. `StageManifestLoadTasks` is shared by the
regular and external-collection batch paths. It fetches size estimates once per
column group from a prepared reader, avoiding an additional synchronous reader
open solely for estimates. The translator retains the mode selected during
preparation, so a configuration change cannot switch it between stages.

JSON key stats use the same helper: eager loading opens one reader projecting
all columns; lazy loading batches one projected reader per column and reuses a
prepared reader for size estimates. These call sites borrow the JSON preparation
request's `OpContext` and use its effective runtime load priority.

The window of 16 is **per `OpenChunkReadersAsync` call**. Each child also
acquires `{transient_bytes: 0, slots: 1}` from the process-wide
`LoadAdmissionController` before invoking the storage factory, sharing its limit
and priority queues with data and index loads. The slot belongs to the open
operation, not the returned reader, and remains held until issued storage work
drains. Footer memory is not charged. A storage reader may open multiple files
internally, so the limit does not directly bound file I/O or total footer memory.

Cancellation is checked before each storage factory invocation. The first
observed open failure cancels pending dispatches; already issued opens are
drained because the storage factory API provides no way to interrupt them.
After draining, caller/context cancellation takes precedence over the first
open failure. Status conversion and non-null validation happen inside each
child before its slot can issue another open. Only a fully successful batch
returns readers, in the original spec order.

With the switch disabled, the batch paths retain synchronous estimate reads
and open each actual reader on its existing worker. This migration does not
cover every reader-construction entry point: the `LoadColumnGroup` overload
taking `RuntimeResourceState*` still calls synchronous `get_chunk_reader()`.
Top-level `Reader::create()` and subsequent metadata access also retain their
synchronous interfaces.

### JSON stats preparation

`JsonStatsTranslator` captures `enableAsyncLoad` when constructed, including when
warmup is disabled. Each preparation attempt passes that mode to `JsonKeyStats`,
its projected-column translators and its BSON translator. Later configuration
changes cannot switch transport midway through initialization or on a cache miss.
Direct `JsonKeyStats::Load` callers use a supplied `FileManagerContext` mode, or
capture the global setting at their first load.

Preparation borrows an `OpContext` for the complete call. A local context merges
the configured priority with the request's override and supplies cancellation to:

1. The direct `meta.json` read and parse. Async mode uses `RemoteInputStream`
   and holds one shared load slot through remote open/read; sync mode uses
   ChunkManager. Neither mode stages another local metadata copy.
2. Parquet footer inspection through `ParquetFormatReader::open_async()` or
   `open()`. Async opens use the shared priority-aware executor and a window of
   at most 16 outstanding files per preparation call. Footer tasks are created
   lazily as the window advances; file paths and metadata results still scale
   with file count. Synchronous first-file reads
   stay on the caller; remaining files use the existing HIGH worker pool. Each
   async footer inspection reserves one shared load slot without charging footer bytes.
3. Eager or lazy projected-reader opening through `OpenChunkReadersAsync`, and
   BSON file inspection during construction of its cache translator.

Schema and row-count preparation inspects each Parquet file once. Row counts are
retained per file; only the first file of each group retains a schema. When
`meta.json` is absent or has no typed keys, the compatibility path additionally
reads the first raw footer through `ParquetFormatReader::MetaTrait` in the pinned
mode. The async compatibility read reserves its own shared slot after the prior
inspection slots are released. This preserves legacy layout KV appended separately
from `ARROW:schema`,
which Arrow's reconstructed schema can omit. All group schemas are registered before any column-group translator is
created. Full Parquet payloads are not materialized for this phase. Subsequent
projected-reader opening may still fetch footer metadata through storage's cache.

Cancellation stops pending dispatch; already-issued storage opens and reads drain
before borrowed contexts, readers or buffers are released. A cancelled attempt
does not publish its outer cache cell; a retry creates a new `JsonKeyStats`.
Synchronous I/O remains non-interruptible while in flight. Metadata buffers and
schemas remain coordination overhead, without a separate payload cache charge.
`Reader::create()`, JSON parsing and the cache's outer `get_cells()` retain their
synchronous interfaces. Actual non-blocking remote I/O depends on the filesystem
backend. The current Parquet adapter still acquires its file handle through
synchronous `OpenInputFile`; native files then perform size/footer I/O through
futures. Generic filesystems may block during handle acquisition or use Arrow's
worker-based fallback. This change does not alter that storage-layer contract.

The BSON transport and directory ownership contract is described in
[the index loader design](../legacy-index-async-loading.md#bson-shared-key-loading).
This migration does not cover old storage V1/V2 raw-field readers or Knowhere's
internal loading operations.

### Cell-load flow

```text
requested cache cell IDs
        |
        v
build CellSpec for each cell
  - row-group start/count
  - estimated loaded bytes
  - estimated transient overhead
        |
        v
BuildAsyncReadWindows
  - stable sort by (file_idx, local_rg_offset)
  - split on file boundary, row-group gap, or byte threshold
        |
        v
for each window, in physical order
  await joint transient-byte and slot admission
        |
        v
schedule admitted window on priority load executor
        |
        v
ChunkReader::get_chunks_async(chunk_indices, parallelism=1)
        |
        +------------------------------+
        | memory finalization          | mmap finalization
        v                              v
load executor / read continuation   LocalFileIOPool when enabled
        |                              |
        +---------------+--------------+
                        v
             release Arrow batches and admission lease
                        |
                        v
             join all window coroutines
                        |
                        v
             restore original cell request order
```

## Cell and Window Planning

### Cell metadata

The translator maps each requested cache cell to a `CellSpec`:

```cpp
struct CellSpec {
    int64_t cid;
    size_t file_idx;
    int64_t local_rg_offset;
    int64_t rg_count;
    int64_t memory_size;
    int64_t loading_overhead_size;
};
```

For the manifest translator in this PR, all cells refer to one logical
`ChunkReader`, so `file_idx` is `0`. The generic planner retains `file_idx` so a
window can never cross a physical-file boundary if other callers use it later.

`memory_size` is derived from the translator's row-group size estimates. The
translator prefers projected-column estimates, then uses the existing sampled,
aggregate, or last-resort fallbacks. This matters for lazy projected columns:
the window target should reflect the columns that will actually be decoded,
not unrelated columns in the same physical column group.

`loading_overhead_size` is the admission charge. It equals `memory_size` for
most field types and is conservatively doubled for array fields, whose Arrow
normalization can retain additional temporary buffers.

### Contiguous-window invariant

`BuildAsyncReadWindows` stable-sorts cells by
`(file_idx, local_rg_offset)`. A new window starts if any of these conditions is
true:

1. the next cell belongs to another file;
2. the next cell does not start exactly at the current window's row-group end;
3. adding the cell would exceed the configured loaded-byte target.

Therefore every current read window contains a contiguous row-group sequence.
The storage API itself accepts arbitrary chunk-index vectors, so continuity is
a pipeline planning decision rather than an API requirement. It preserves
merged sequential reads and avoids silently combining sparse cache misses into
one large logical window.

For example, assume the requested cells become the following physical ranges
after sorting:

```text
cell 0: row groups [0, 2), estimated 4 MiB
cell 1: row groups [2, 4), estimated 4 MiB
cell 2: row groups [4, 6), estimated 4 MiB
cell 3: row groups [8, 9), estimated 1 MiB
```

With an 8 MiB target, the planner creates:

```text
window 0: row groups [0, 4)  -> cells 0, 1
window 1: row groups [4, 6)  -> cell 2
window 2: row groups [8, 9)  -> cell 3, split because [6, 8) is a gap
```

The threshold is a target, not a hard maximum. A cell is never split by this
planner, so one oversized cell forms an oversized single-cell window. This is
required for forward progress and keeps cache-cell finalization atomic.

### Loaded-byte target versus transient budget

Two byte counts intentionally serve different purposes:

| Value | Used for | Reason |
|---|---|---|
| sum of `memory_size` | deciding where to split a read window | approximates the useful decoded result size and I/O granularity |
| sum of `loading_overhead_size` | transient-budget lease | approximates peak temporary memory through Arrow decoding and finalization |

Using the loaded size for grouping prevents a type-specific overhead factor
from unexpectedly changing I/O granularity. Using the overhead size for
admission prevents the same factor from being ignored by memory control.

## Async Scheduling

### Lazy coroutine entry

`LoadCellsAsync` returns a lazy `folly::coro::Task`. No admission or storage
work starts until the task is awaited. The function captures the executor
keep-alive token and the `OpContext` cancellation token before returning, so a
deferred task cannot outlive its executor or accidentally read a later context
state.

### Load executor

Reader preparation and cell loading share the default process-wide
`folly::CPUThreadPoolExecutor` through `ResolveLoadExecutor`.

- A worker limit of `ceil(CPU_NUM × queryNode.segcore.load.executorPoolSizeFactor)`
  with a default of 2 workers per CPU and a maximum of 1,024 workers.
- Weighted URGENT, HIGH and LOW queues by default, or two Folly priorities
  when `queryNode.segcore.load.useSequenceQueue` is disabled.
- Thread name prefix `SEGC_ALOAD_`.
- Linux worker nice value 19, applied at thread creation, including pool growth.

All priority classes run on these nice-19 workers. OS CPU scheduling
priority is separate from the queue ordering: under CPU contention, loading can
receive less CPU time, including demand loads that queries wait for. This is a
fixed default-pool policy, not a dynamically configurable setting. Supplied
executors retain their own thread policy; non-Linux platforms keep the existing
named-thread factory because nice is not uniformly per-thread. Folly logs a
warning and keeps the inherited priority if the OS rejects the nice change.

QueryNode applies the worker limit at startup and watches updates and override deletion.
Configuration alone does not create the executor; its first user creates it with
the latest limit. Updates resize the same executor, preserving queued work and
existing keep-alives. Shrinking may wait for running workers, so configuration
runs off the load workers and does not hold the executor-acquisition lock while
resizing. Resize errors are returned at startup and logged on hot updates; the
resize path attempts to restore the previous limit on failure.

This worker limit is independent of admission slots and the legacy HIGH/LOW
thread-pool coefficients. It does not add preemption or reserve capacity for HIGH
work already blocked behind admitted LOW work.

With the Folly queues, Milvus `LoadPriority::HIGH` maps to Folly high priority
and `LoadPriority::LOW` maps to Folly low priority. The continuation after an
asynchronous storage future is also rebound to this executor and priority.

Reader opening and cell loading can accept a custom executor for tests or
future integration. A custom executor must defer submitted work, support Folly
keep-alive semantics or otherwise outlive the task and all its continuations,
and implement priority submission if it advertises more than one priority.
The selected submission method (`add()` or `addWithPriority()`) must accept
initial tasks and every continuation without rejecting work or throwing. The
same requirements apply to an executor returned by the mmap finalization
provider.

Backpressure belongs before dispatch, using the joint load admission for
cell reads and the existing concurrency limit for reader opens. Executors that
reject submissions when their queues fill are unsupported: a continuation
must still be able to run so admitted work can complete and release resources.
The production load and local-file executors use unbounded priority queues and
keep-alive ownership. Folly schedules both initial tasks and continuations
through `noexcept` paths; an exception during submission, including an
allocation failure, terminates the process instead of reaching the pipeline's
exception handlers. Executor submission failures are outside the recoverable
error contract.

### Window submission

The parent coroutine walks windows in physical order. For each window it first
awaits joint byte and slot admission, then adds the admitted window to an `AsyncScope`.
This ordering has two effects:

- a window cannot enter the executor queue before both resources are reserved;
- the byte budget gates estimated transient memory, including the oversized
  request exception described below; and
- a positive slot capacity independently bounds admitted, unfinished load work,
  even when byte estimates are very small or the byte limit is disabled.

All children are joined before the parent returns or throws. Each child writes
only its own per-window optional slot; the parent assembles the final ordered
result vector after the join.

### Storage read

Each window calls:

```cpp
chunk_reader->get_chunks_async(window.chunk_indices, /*parallelism=*/1)
```

Window-level concurrency is owned by the Milvus pipeline. The per-call
parallelism is set to one to avoid multiplying concurrency inside each window.
The storage reader returns record batches in the same order as the requested
chunk indices; the pipeline validates the returned count before finalization.

The `ChunkReader` interface has a synchronous default implementation of
`get_chunks_async()`, so true non-blocking behavior depends on the selected
storage format providing the native async override. This PR pins a
milvus-storage revision containing that implementation and optionally exposes
the CRT-backed S3 build path through `WITH_CRT`.

## Load Admission

The pipeline shares the process-wide `milvus-common` admission controller with
legacy field-data batches and scalar-index V3 readers. Each window reserves
one slot and its estimated transient bytes in a single request.

```cpp
auto& admission = cachinglayer::LoadAdmissionController::GetInstance();
auto lease = co_await admission.AcquireAsync(
    {windows[i].budget_bytes, 1},
    load_priority,
    window_cancellation_token,
    storage::GetLoadSequence(work_executor.get()));
```

The returned move-only RAII lease owns both reservations. It moves into the
window coroutine and remains alive across remote reads, executor handoffs, and
finalization. Temporary Arrow data is destroyed before the lease returns both
resources. A zero-byte request still consumes and releases its slot. Legacy
blocking and `TryAcquire` callers participate in the same queues and must release
exactly the full request after their temporary data is consumed.

Admission has the following semantics:

- both resources are checked and reserved under the same mutex; waiting requests
  hold neither resource;
- capacity `0` disables only that dimension's limit;
- Urgent, High and Low share admission in weighted rounds (default 32:8:1).
  Each class serves numbered requests in sequence order, breaking ties by
  arrival time, then serves unsequenced requests in arrival order.
- a queue head that cannot fit blocks later requests in that priority class,
  even if smaller requests could fit;
- a request exceeding the byte capacity can run when no other bytes are
  reserved, but cannot bypass the slot limit;
- weighted slot requests above total slot capacity wait for expansion or
  cancellation. All current production requests use one slot, so any positive
  slot capacity permits them to make progress;
- cancellation removes a pending waiter and immediately re-evaluates the queue;
- increasing or disabling either capacity wakes newly eligible waiters;
- shrinking a capacity does not revoke admitted work. New requests wait until
  they fit the new limits, subject to the byte-only oversized exception.

Immediate admission checks cancellation, priority and both capacities before
creating a waiter or registering cancellation callbacks. The asynchronous API
still creates its Future contract. If waiting is necessary, the controller
prepares the waiter and queue node outside the mutex and rechecks admission
before linking the node into the shared queue. Queue-node allocation and
destruction happen outside the mutex.

Each blocking waiter has a one-shot Baton. The operation that changes it from
pending to admitted or cancelled posts that Baton after unlocking, including
when notification precedes the start of the wait. This avoids broadcasting to
unrelated blocking waiters. Promise completion and cancellation-callback
destruction also happen outside the mutex.

Refill loops holding unfinished work use `TryAcquire` so they can consume and
release that work instead of blocking on admission. Callers must not hold an
admission while waiting for child work that needs the same exhausted controller.

The slot capacity counts unfinished windows, batches, and stream slices; it
does not count worker threads or individual storage RPCs. Async reader opens
and index/JSON metadata preparation also reserve one slot with a zero-byte
charge, retaining their per-call concurrency windows. A window or reader open
can fan out inside the storage implementation. Stage-specific I/O or CPU admission
can be considered later
if measurements show that a window-level limit is insufficient.

Explicitly setting both capacities to `0` removes both admission limits.
When async loading is enabled, absent admission parameters default to a
2 GiB transient byte budget
and `20 * hardware.GetCPUNum()` slots. When async loading is disabled, absent
parameters resolve to `0`, preserving the legacy unlimited admission behavior.
Each explicitly configured value, including `0`, takes precedence independently
of the switch. Negative values are normalized to the parameter's declared
async-mode default.

The slot default uses Milvus's effective Go CPU count at initialization
(`GOMAXPROCS`, including its container CPU configuration). The CPU count is a
sizing heuristic for unfinished load work, not a count of executing threads.
The byte budget accounts for estimated temporary data, not RSS, and does not
preallocate memory; the oversized-request exception still applies.

### Admission metrics

The process-wide controller exports these metric families with the prefix
`internal_load_admission_`:

| Suffix | Type | Labels | Meaning |
|---|---|---|---|
| `reserved_bytes` | Gauge | none | Estimated transient bytes reserved by unfinished admitted work, not RSS |
| `capacity_bytes` | Gauge | none | Effective byte capacity; `0` means unlimited |
| `reserved_slots` | Gauge | none | Slots reserved by unfinished admitted work |
| `capacity_slots` | Gauge | none | Effective slot capacity; `0` means unlimited |
| `pending_requests` | Gauge | `priority=high/low` | Requests still waiting without a reservation |
| `oldest_wait_seconds` | Gauge | `priority=high/low` | Age of the queue head, or `0` for an empty queue |
| `queue_wait_seconds` | Histogram | `priority=high/low`, `outcome=admitted/cancelled` | Time from enqueue to the terminal admission or cancellation decision |

The C metrics scrape takes one O(1) resource/queue snapshot under the admission
mutex, then publishes gauges after unlocking. Scrapes serialize publication and
collection so concurrent scrapes cannot mix gauge snapshots. Queue-head age
continues to grow even when no request completes. Reserved values can exceed
capacity after a shrink or, for bytes, an oversized admission; utilization ratios
must exclude zero capacities.

Only requests that actually enter a queue record a monotonic start time. An
admission batch records its completion time under the admission mutex; a queued
cancellation records its own decision time. Each queued request contributes once
to the matching histogram, outside the admission mutex and before notification.
The histogram excludes coroutine resumption delay, immediate admissions,
`TryAcquire` attempts, and cancellation before enqueue. Its `_count` provides
the cumulative number of queued requests resolved with each outcome. Histogram
observations and the gauge snapshot are collected independently, so they are
not an atomic accounting transaction.

Immediate admission and releases that admit no waiters perform no metric updates
or clock reads. The four histogram instances are registered once; updates require
no label lookup or allocation. The histogram library still takes its own mutex,
so contention at very high queue-resolution rates remains a measurement concern.

## Finalization and Local File I/O

### Memory-backed fields

For non-mmap fields, Arrow-to-`GroupChunk` conversion runs in the storage-read
continuation on the load executor. This avoids an unnecessary extra scheduling
hop after the remote future completes.

### Mmap-backed fields

Mmap finalization creates local files and performs blocking write syscalls.
`queryNode.segcore.load.localFileIO.threadPoolSizeFactor` defaults to one worker per effective CPU core.
When the effective value is positive, the translator asks
`LocalFileIOPool` for a keep-alive token only after the remote read succeeds and
then schedules the complete finalization task there.

`LocalFileIOPool` is a priority-aware `CPUThreadPoolExecutor` because the work
is blocking file I/O, not EventBase-driven async I/O. It uses the existing disk
writer thread-count configuration and maps load priority onto its high/low
queues.

The keep-alive is intentionally acquired after remote I/O. Reconfiguring or
disabling the local-file pool therefore does not wait for unrelated remote
reads. Once finalization has been queued, pool shutdown drains that work before
retiring the executor.

`FileWriter` remains synchronous and executes on its calling thread. The local
file pool limits concurrency only for tasks submitted to it; synchronous callers
outside the pool have no additional global write-concurrency limit. The existing
disk write rate limiter and load priority remain in effect.

If `queryNode.segcore.load.localFileIO.threadPoolSizeFactor` is explicitly `0`, no dedicated local-file
executor exists and mmap finalization falls back to the async load executor.
Positive factors are multiplied by the effective CPU count and rounded up. The native pool allows more workers than CPU cores and caps the result at 1024 to limit accidental thread creation. Invalid or overflowing values use the default ratio of 1.

## Cancellation and Failure Propagation

### Cancellation sources

The parent coroutine merges:

- the `OpContext` cancellation token captured at `LoadCellsAsync` call time;
- the cancellation token of the coroutine awaiting the task; and
- an internal sibling-cancellation token owned by `WindowFailureState`.

Cancellation is checked before admission work, after storage read, between cell
finalizations, and before completion.

### First-failure protocol

All window layers share a `WindowFailureState` containing the first exception
and a cancellation source. A read or finalization failure performs this order:

```text
record the first exception
  -> request sibling cancellation
  -> unwind the current coroutine
  -> release the current window's budget lease
```

Publishing failure before releasing the lease is important. If the lease were
released first, the budget queue could admit the next window and start another
storage read before sibling cancellation became visible.

The internal catch points cover the read coroutine, optional local-I/O
finalization coroutine, and result-storage coroutine. This keeps the ordering
valid even when execution crosses to another executor.

Pending budget admission is cancellable. A sibling that already started a
storage operation may still complete inside the storage library, but it checks
the merged token before finalization. The parent joins every child before
returning, which prevents references to parent-owned result slots from escaping.

After the join:

1. caller/context cancellation is surfaced if requested;
2. otherwise the first recorded failure is rethrown;
3. only a failure-free request assembles results.

Both reader opening and cell loading translate Arrow/storage statuses through
`milvus_storage::ToSegcoreError`. Their public entry points also classify native
exceptions that propagate from setup and awaited work: `SegcoreError` codes
are preserved, allocation failures become `MemAllocateFailed`, Folly
cancellation becomes `FollyCancel`, other Folly future failures become
`FollyOtherException`, and untyped failures become `UnexpectedError`.
Awaited failures are classified after
draining work and selecting the error to propagate. Categories already flattened
into an untyped Arrow status upstream cannot be recovered here.

This classification excludes executor submission failures in Folly's
`noexcept` scheduling paths, including allocation failures during submission.
Those failures terminate the process; the first-failure, draining, and lease
release protocol does not provide recovery from them. Executors must meet the
submission requirements described under [Load executor](#load-executor).

## Result Ordering and Ownership

Physical planning is independent of caller order. Every sorted cell carries
its original `request_index`. Window finalization returns
`(request_index, cell_result)` pairs, and the parent fills an ordered optional
slot for every requested cell.

Before returning, the pipeline verifies that:

- every window produced a result;
- every request index is in range; and
- every original request slot was populated.

The caller therefore sees the same ordering contract as the legacy translator,
even if windows were reordered for I/O or completed out of order.

The joint admission lease lives through finalization. This is deliberate:
remote record batches are not considered consumed until the final
`GroupChunk` has been built and the temporary Arrow ownership can unwind.

## Configuration and Rollout

| Parameter | Default | Refresh behavior | Purpose |
|---|---:|---|---|
| `queryNode.segcore.load.asyncReadEnabled` | `true` | restart QueryNode; existing readers retain their mode | selects asynchronous storage reads for supported loaders |
| `queryNode.segcore.load.executorPoolSizeFactor` | `2` | watched dynamically | Workers per CPU, rounded up, independent of admission slots. Invalid factors and requests above 1,024 workers restore the default. |
| `queryNode.segcore.load.fieldData.cellTargetSizeBytes` | `4194304` (4 MiB) | watched dynamically; applies to newly built cells | target average field-data cell size, independent of async reads and cache eviction |
| `queryNode.segcore.load.fieldData.readWindowSizeBytes` | `16777216` (16 MiB) | watched dynamically; non-positive values fall back to 16 MiB | target loaded bytes per contiguous read window |
| `queryNode.segcore.load.admission.transientBudgetBytes` | unset: `2 GiB` with async enabled, otherwise `0` | refreshable; explicit values override the switch | QueryNode admitted transient bytes across load paths |
| `queryNode.segcore.load.admission.slots` | unset: `20 × CPUNUM` with async enabled, otherwise `0` | refreshable; explicit values override the switch | QueryNode admitted, unfinished load windows, batches, index stream slices, and async metadata preparation operations |
| `queryNode.segcore.load.localFileIO.threadPoolSizeFactor` | `1` | watched dynamically | dedicated local I/O workers per CPU core. Explicit `0` uses the async load executor |

The shipped YAML includes `queryNode.segcore.load.executorPoolSizeFactor`.
The remaining keys in this table, including the `localFileIO` group, are
internal and can be set explicitly in custom configuration.

Use the suffixes below under `queryNode.segcore.load.localFileIO` in custom
YAML or dynamic configuration. For example, set
`queryNode.segcore.load.localFileIO.threadPoolSizeFactor` to `0.5` for three
workers on six effective cores.

| Legacy key | New suffix | Default |
|---|---|---|
| `common.diskWriteNumThreads` (ignored) | `threadPoolSizeFactor` | `1` worker per effective core |
| `common.diskWriteMode` | `writeMode` | `buffered` |
| `common.diskWriteBufferSizeKb` | `writeBufferSizeKb` | `64` KiB |
| `common.diskWriteRateLimiter.refillPeriodUs` | `rateLimiter.refillPeriodUs` | `100000` µs |
| `common.diskWriteRateLimiter.avgKBps` | `rateLimiter.avgKBps` | `262144` KiB/s |
| `common.diskWriteRateLimiter.maxBurstKBps` | `rateLimiter.maxBurstKBps` | `524288` KiB/s |
| `common.diskWriteRateLimiter.highPriorityRatio` | `rateLimiter.highPriorityRatio` | `-1` (disabled) |
| `common.diskWriteRateLimiter.middlePriorityRatio` | `rateLimiter.middlePriorityRatio` | `-1` (disabled) |
| `common.diskWriteRateLimiter.lowPriorityRatio` | `rateLimiter.lowPriorityRatio` | `-1` (disabled) |

To preserve an old worker count, divide it by the effective CPU count and
set the factor explicitly. Use zero to keep the dedicated pool disabled.
Rename `threadPoolSizeRatio` to `threadPoolSizeFactor` and keep the same number.
The old ratio key is ignored.
The other eight legacy keys still apply when the new value is missing or
equals its default. Remove the old keys when migrating.

`writeBufferSizeKb` applies to each new sequential writer in both buffered
and direct modes. Values are clamped to 4–65536 KiB and rounded up to a
multiple of 4 KiB. Older buffered deployments could ignore an override.
Check existing overrides before upgrading because larger buffers increase
memory use per concurrent writer.

The previous `queryNode.segcore.storageV2` loading keys and `common` admission
keys are removed without aliases; existing overrides must use the keys above.
Async reads are enabled by default for supported loaders. Without explicit
admission settings, QueryNode applies a 2 GiB transient-byte budget and
20 × CPUNUM slots. The wider slot limit lets the byte budget govern more payload
loads while still bounding metadata operations that reserve slots without bytes.
The fixed worker-count setting `queryNode.segcore.load.executorThreads` has
been removed. To keep 16 workers on a 32-CPU QueryNode, set
`queryNode.segcore.load.executorPoolSizeFactor` to `0.5`.

The native load-mode flag remains false until QueryNode initialization installs
the admission limits and publishes the configured mode. This bootstrap value is
not the QueryNode configuration default; standalone DataNode initialization does
not enable QueryNode's load mode. This document describes the field-data pipeline;
index loading is covered by the separate index design documents.

Admission limits must be non-negative integers. Malformed strings, values outside
int64, and negative values fall back to their declared defaults (2 GiB and
20 × CPUNUM). An explicit zero still disables that limit. If the async executor
factor is non-positive, malformed or would request more than 1,024 workers,
QueryNode falls back to 2 workers per CPU, capped at 1,024. The warning
records the configuration key (`key`), CPU count (`cpus`), worker limit
(`maxWorkers`) and fallback size (`workers`). Check the configuration source
for the rejected value.

Disk writer configuration validates the mode and rate-limiter parameters before
changing the mode, buffer size, or local-file pool. Pool configuration precedes
the remaining updates. This prevents invalid input from partially applying a
configuration; it is not a transaction across arbitrary allocation or thread
creation failures.

QueryNode registers one serialized watcher for the switch and both admission
parameters during initialization, with an immediate post-registration sync to
catch concurrent startup updates. It resolves explicit configuration separately
for each limit: an explicit `0` disables that dimension even with async enabled,
and an explicit positive limit applies even with async disabled. Deleting an
override restores the default for the current switch value (or reveals a
lower-priority source on reset). Limits are installed before publishing an
enabled switch; a disabled switch is published before relaxing the defaults.
DataNode neither initializes nor watches these admission settings. This also
prevents it from overwriting QueryNode's process-wide controller in standalone.

Manifest batch loads capture the switch before reader preparation and carry
that choice into translator construction. JSON key stats similarly use one
captured value for both stages. Changing it does not mutate translators that
already exist:

- enabling it affects newly created column-group translators;
- disabling it stops new translators from selecting the async path;
- existing async translators keep using the selected mode until their segment
  state is replaced or released.

The read-window target is looked up when the async task runs, so an updated
positive value affects subsequent loads performed by existing async
translators. Both admission capacities are process-wide and apply immediately
to subsequent admissions. Updating one does not disable the other. Toggling the
async switch recomputes both defaults while preserving explicit limits. In
particular, disabling async removes any implicit admission limits even though
existing async translators retain their mode; it does not revoke held leases.

Deployment validation and rollback:

1. Configure a positive `queryNode.segcore.load.admission.transientBudgetBytes` appropriate for the
   QueryNode memory envelope, and a positive `queryNode.segcore.load.admission.slots` to
   independently cap unfinished load work.
2. The default `queryNode.segcore.load.localFileIO.threadPoolSizeFactor` isolates mmap finalization on a
   local-file pool sized to the CPU count. Tune it for the local disk workload.
   Synchronous FileWriter operations outside this pool run on the calling thread.
3. Async reads are enabled by default. For a synchronous comparison cohort,
   explicitly set `queryNode.segcore.load.asyncReadEnabled=false`.
4. Restart the affected QueryNodes after changing the mode so all translators
   capture it consistently.
5. Compare load latency, peak memory, object-storage errors, cancellation, and
   query availability with the legacy cohort.
6. For rollback, explicitly set the switch to `false` and restart QueryNode.
   Unset admission limits then become unlimited; explicit limits remain in effect.

## Compatibility

- The caching-layer translator API and returned `GroupChunk` representation do
  not change.
- Cache keys, cell IDs, warmup policy, and eviction support are unchanged.
- Supported loaders use asynchronous storage reads by default. Explicitly
  disabling the switch retains synchronous reads with internal admission and
  task-completion waits handled by `LoadCellBatchesAsync`.
- The retired batch API and old loading configuration keys are not retained
  for compatibility; existing configuration overrides must migrate.
- Batch manifest and JSON key-stat paths use async reader opening when the
  async-read switch is enabled; the outer load interfaces still wait for
  preparation to finish before installing translators.
- The async mode is captured per translator, avoiding a mid-load mode switch.
- Memory and mmap finalization use the same `load_group_chunk()` implementation
  as the legacy path.
- JSON key stats use the same translator and async pipeline instead of a
  separate scheduler.
- Invalid read-window configuration is normalized to 16 MiB; the pipeline does
  not implement a special zero-window mode.

## Alternatives Considered

### Keep using synchronous reads on a larger load pool

This increases object-storage concurrency by adding blocked workers. It couples
I/O latency to thread count and increases scheduling and stack overhead under
many segments.

### Submit one async request per cache cell

This maximizes task count and can turn adjacent row groups into many small
storage calls. Contiguous windows retain I/O merging while allowing bounded
overlap.

### Put every requested cell into one async request

This reduces task count but makes one slow or large request retain all
transient data and weakens memory admission granularity. Sparse cache misses
would also be combined into one logical window.

### Build sparse, non-contiguous windows

`get_chunks_async()` supports arbitrary indices, so this is possible. The
current design splits on gaps to keep each window physically contiguous and
its byte estimate easy to reason about. A future storage-aware planner may
choose sparse batching if measurements show a benefit.

### Release budget immediately after remote read

Arrow buffers and normalization temporaries remain live through finalization.
Releasing at read completion would under-account peak transient memory.

### Run mmap finalization on the remote-load executor only

Blocking local writes can occupy the same workers that should resume remote
read continuations. The optional local-file executor provides isolation while
retaining a fallback for the default zero-thread configuration.

### Keep projected reader creation synchronous

This was the initial scope, but it leaves reader-open waits on the synchronous
path. The implementation now uses a separate bounded reader-preparation stage
so opens can overlap while retaining ownership and draining on failure. Cell
loading still starts from a fully constructed shared `ChunkReader`.

## Testing Strategy

Focused tests should cover the following contracts:

- async reader opening, projection and result ordering, the per-call concurrency
  cap, and reuse of prepared readers;
- reader-open failure stopping pending dispatch, draining issued opens, and
  caller/context cancellation taking precedence over the first open failure;
- contiguous window construction, gap splitting, oversized cells, positive
  read-window validation, and original-order restoration;
- lazy task behavior and execution off the caller thread;
- async storage continuation binding to the configured executor and priority;
- budget-before-submit ordering, high-priority admission, FIFO behavior,
  oversized byte admission, joint resource reservation, zero-byte slot leases,
  dynamic capacities, and cancellation races;
- budget release on propagated setup, storage, finalization, and cancellation
  errors;
- first-failure publication before budget release;
- cancellation while waiting for budget, after storage read, and between cell
  finalizations;
- in-memory versus mmap finalization executor selection;
- local-file pool reconfiguration, draining, concurrency limiting, and write
  error preservation;
- typed storage error preservation and native exception classification at both
  reader-open and cell-load entry points;
- eager and lazy manifest translators, including projected estimates and JSON
  key-stat integration;
- disabled-switch compatibility with the legacy synchronous reader path.

The validation plan includes the C++ unit-test build, targeted async-load and
sealed-segment tests, and `make verifiers`.

## Follow-Up Work

- The [packed scalar-index extension](20260907-async-packed-scalar-index-loading.md)
  reuses this executor and admission controller. Its admission/accounting section
  describes the shared overhead policy based on byte and slot limits.
- Add dedicated window/read/finalization latency metrics before broad rollout.
- Validate the 2 GiB transient budget and CPU-derived slots with the read-window
  default on object-storage and mmap workloads during default-on validation.
- Decide whether native async storage support must become a hard requirement
  instead of allowing the synchronous `get_chunks_async()` fallback.
- Consider a storage-aware sparse-window planner only if contiguous windows
  leave measurable throughput on the table.
- Retain the explicit synchronous fallback during default-on validation; any
  removal of the switch or synchronous backend requires a separate change.

## Key Source Files

| Area | Files |
|---|---|
| bounded async reader preparation | `internal/core/src/segcore/storagev2translator/AsyncChunkReader.{h,cpp}` |
| coroutine pipeline and window planner | `internal/core/src/segcore/storagev2translator/AsyncLoadPipeline.{h,cpp}` |
| shared async executor and priority | `internal/core/src/storage/AsyncLoadExecutor.{h,cpp}` |
| native exception classification | `internal/core/src/segcore/storagev2translator/AsyncLoadException.h` |
| manifest translator integration | `internal/core/src/segcore/storagev2translator/ManifestGroupTranslator.{h,cpp}` |
| per-process async configuration | `internal/core/src/storage/LoadConfig.{h,cpp}` |
| cell metadata and size planning | `internal/core/src/segcore/storagev2translator/GroupCTMeta.h` |
| bytes-and-slots load admission | `milvus-common` in `include/cachinglayer/LoadAdmissionController.h` and `src/cachinglayer/LoadAdmissionController.cpp` |
| mmap finalization executor | `internal/core/src/storage/LocalFileIOPool.{h,cpp}` |
| synchronous local file writer and permits | `internal/core/src/storage/FileWriter.{h,cpp}` |
| sealed segment translator construction | `internal/core/src/segcore/ChunkedSegmentSealedImpl.cpp` |
| JSON key-stat integration | `internal/core/src/index/json_stats/JsonKeyStats.cpp` |
| C/Go configuration bridge | `internal/core/src/common/init_c.{h,cpp}`, `internal/util/initcore/` |
| parameter definitions | `pkg/util/paramtable/component_param.go`, `configs/milvus.yaml` |
| storage dependency/build option | `internal/core/thirdparty/milvus-storage/CMakeLists.txt`, `scripts/core_build.sh`, `Makefile` |
