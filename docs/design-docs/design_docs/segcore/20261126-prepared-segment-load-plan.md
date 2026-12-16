# Per-segment Load Resource Estimates Based on LoadDiff

Status: Design and implementation draft. Date: 2026-11-26.

## Scope

C++ uses the LoadDiff that will actually execute to estimate the additional peak resources needed to load a sealed segment. Go continues to own load scheduling, resource reservations, admission, GPU memory checks, and the final serving state.

Go SegmentLoadPacer owns capacity admission and in-flight resource summaries. This phase adds no inflight-byte limit, task queue, timeout policy, or QueryView scheduling change. It preserves the existing memory measurement (RSS minus shared mappings), disk thresholds, GPU checks and tiered-eviction reservation policy.

## Flow

```text
New sealed base (non-L0)              Reused base
  NewSegment → StartLoadData            Pin a private ReadState
  PrepareSegmentLoadPlan                PrepareReadStateLoadPlan
                ↓                                ↓
         C++ captures the source state and builds LoadDiff
         Go requests an estimate for that exact plan
         Go adds applicable stats, delta logs and GPU requirements
         SegmentLoadPacer checks the combined request once
           ├─ Rejected → Close the plan and discard unpublished state
           └─ Accepted
                ↓                                ↓
  Start PK work alongside load          Apply snapshot delta logs
  Execute plan → Apply delta logs       Execute plan on the private state
  Join PK work → FinalizeLoad           Validate fields
  PinInitialReadState
                ↓                                ↓
         Release the admission after synchronous work and cleanup
```

Go calls `EstimatePreparedSegmentLoad` after native preparation. The options
carry the external read, string/JSON, text index and JSON stats factors.
C++ reads the captured layout, storage version, binlogs and LoadDiff directly
from the plan. Only stateless estimates use `BatchLoadResourceRequest`.

For internal V3 segments without binlogs, Go includes column group sizes and field IDs in `SegmentLoadInfo.estimate_column_groups` at creation or reopen. These statistics never become file paths and are discarded when the manifest load metadata is compacted. External estimates omit the sampled payload only when every planned projection can stay cold, including during index and struct offset construction.

## Resource Semantics

- `loading`: The additional peak resources that executing the plan may require beyond resources already present, including new resources and temporary buffers. When replacing an index, its old resources cannot be deducted before they are released.
- Native estimation returns memory and disk bytes for added usage, private overhead and shared overhead. Added usage includes replacement allocations and deferred-column metadata. Private overhead includes temporary buffers used by one plan. Go applies admission policy and adds timestamp, interim and ancillary allowances separately.
- Plans do not calculate the whole target segment's final footprint. Callers that need that estimate use the separate stateless estimation API.
- These values are estimates derived from current metadata and runtime configuration, not measured RSS. They do not guarantee coverage of unknown allocations inside plugins.
- C++ applies the external read margin to private overhead when the plan reads external payloads. `queryNode.stringJSONMemoryFactor` controls the in-memory string/JSON allowance for ordinary collections. External readers keep their separate factor.
- Each planned sealed struct offset table stores one 32-bit start per row, a final sentinel and a validity bitmap rounded up to 64-bit words. Reused offsets add nothing. These allocations stay in the tiered reservation.
- C++ estimates field/index concurrency, mmap usage, and streaming scratch budgets within a segment. Pacer tracks running demand totals across active admissions, applying the shared read limit once while retaining additive private costs.
- GPU memory checks remain in Go. A native `HasIndexLoads` flag skips this check when the plan neither loads nor replaces indexes. Otherwise the existing whole-target GPU estimate remains conservative, including retained indexes; restricting those estimates to changed indexes is follow-up work. The check reads per-device usage and simulates placement; it is not a GPU reservation shared across requests. This phase adds no `gpu` / `gpu_count` arrays to the C ABI.

Prepare separates physical default fills from schema-evolution markers. A field already supplied by a column or raw-capable persisted index keeps its marker without allocating or charging another column. Both sets contribute to struct-offset bookkeeping and are marked only during finalization.

Default filling uses the stored representation rather than a generic field width
where its shape is known. An all-null vector array has row offsets, lengths and
a validity bitmap, but no vector payload. Struct sub-fields with existing element
offsets retain conservative sizing until those element counts are available to
planning.

Prepared plans exclude persisted scalar, vector, and text index payloads when
execution only registers a factory for first access. Disabling warmup alone
does not exclude an index. A local text build also pays for a new or replaced
lazy scalar index when the build reads that index instead of a raw column.
The decoded TEXT LOB batch has a row limit but no known byte bound.
Persisted indexes use artifact metadata and the mmap policy
captured by the diff. For StructArray fields the bitmap estimate uses parent
rows multiplied by the configured maximum element count per row. Local builds
use source sizes to estimate the output and reserve one Tantivy writer per
segment because the fields build sequentially. That writer allowance applies
in tiered mode as well, before the completed reader is registered in the cache.

Prepared plans also count JSON stats selected for loading or replacement. The
estimate uses `memory_size` from the captured target (including manifest-resolved
stats), the existing JSON expansion factor, and the diff's mmap setting. Retained
or dropped stats add no new budget. Go ancillary estimates exclude these costs
for prepared loads; stateless estimates retain their existing JSON policy.

## SegmentLoadPacer admission

The loader owns preparation, execution, publication and failure cleanup. Its
pacer checks capacity. Each admission handle owns an immutable summary for
one request and releases it once.
They do not retain the C++ plan or segment. The loader calls `Admit` and releases
the returned admission after cleanup; resource reservations are internal to the
pacer. There is no Go admission queue or capacity-wait retry loop. Capacity
checks return success or an error, while tiered cache admission retains its
existing 1-second timeout outside the accounting mutex. Lock contention and
usage sampling can still delay the call; it is not a nonblocking API.

NodeScheduler owns worker dispatch, priority and delayed execution. The pacer
owns load eligibility and its accounting, not a second scheduling queue. The
caller retains retry policy. This phase does not change QueryView retry wiring
or translate admission errors into scheduler errors.

The loader sums private costs and uncapped shared demand separately. For
requests with shared demand, the pacer reads the node limit from C++ once
before taking the accounting lock. Each handle retains the original demand
and the independent reservation needed for cache release.

```text
node memory = sum(private memory) + min(sum(shared memory), shared read limit)
node disk = sum(private disk)
shared read limit = min(workers * per-worker estimate, nonzero byte budget)
```

Only V2/V3 streamed reads currently contribute shared demand. All disk costs,
including temporary files, remain private. C++ bounds offset scratch and writer
buffers by the workers available to one plan. Overlapping plans each pay that
allowance, which can overestimate usage when they compete for the same workers.

A zero byte budget disables the budget bound. Synchronous reads use the batch
target (default 32 MiB). With async reads enabled, V2 still uses synchronous
batches, so the per-worker estimate is the larger of that target and twice the
V3 read window (default 16 MiB) to cover ARRAY expansion. Oversized cells can exceed this
estimate and the controller can allow an exclusive read above the byte budget.
The largest observed shared limit persists until the ledger is idle.

Under the lock, Pacer adds the summary to a candidate copy, applies the caps
and checks RSS and disk usage plus the resulting reservation. Failure leaves
the ledger unchanged. Release subtracts the original uncapped demand once
and reapplies the caps. Both operations take constant work under the lock
with respect to active admission count. StreamingNode restores growing segments independently of this QueryNode ledger.

## QueryView integration

Reconciliation stays synchronous. Each physical preparation combines its native
plan and Go costs in one admission. A zero-demand plan with no companion costs
or GPU requirements can proceed without acquiring a handle.

For a new non-L0 sealed base, `NewSegment` creates the native object synchronously.
`LoadSegment` claims the load before planning. After admission, the loader
starts PK work and executes the initial plan through LoadPool. Eager PK loading
uses the larger of the resolver peak and explicit PK stats. Lazy and skipped
PK loads exclude identified PK logs. The physical loader applies delta logs,
joins PK work and finalizes the segment. `PinInitialReadState` derives the
first read state from the loaded base without another plan or admission.
Failure cleanup destroys the unpublished segment before releasing the handle.

For a compatible base that needs a new read state, `PrepareReadState` pins
a private successor and prepares a plan with the target load fields and hints.
The loader includes historical delta logs in admission and reuses the base's
PK data. It applies the deletes after admission, executes the plan on that
successor and validates the fields. Failure releases the private state before
returning the reservation.

The L0 branch skips sealed data loading. It runs PK work and delta application
inside private read preparation and returns the admission before FinalizeLoad.

No PhysicalLoadScheduler, asynchronous handoff, priority queue, or preparation
window is introduced. The manifest remains owned by synchronous preparation.

Tiered mode retains its existing non-evictable cache reservation policy.
Go excludes cache-managed native costs and shared reads from this reservation.
It retains timestamps, lazy column metadata, struct offsets and local text writer scratch.
Default translators allocate their primary and any distinct tail buffer even
with warmup disabled. Tiered admission charges these buffers once per field
in memory or on disk for mmap, plus the largest construction scratch in memory.
Struct children with existing offsets build cells on demand.
The handle's record remembers the actual cache reservation and
acquisition-time policy; release does not consult the current tiered switch.
Cache reservation/rollback/release occurs outside the accounting mutex.

Synchronous execution and cleanup must finish before releasing the reservation.
The admission owns its demand summary independently of the plan.
On initial-load failure, plans close before unpublished segments are destroyed,
and the reservation is released after destruction. A copied summary remains
usable after plan.Close(), so these paths have no dangling native references.
Asynchronous warmup ownership is unchanged. Actual usage can temporarily overlap
with outstanding reservations; shared scratch aggregation does not remove that
conservative double accounting.

A later PR can add an independent inflight-byte ceiling. It will use new retained resources, excluding temporary overhead;
classifying Go ancillary costs for that ceiling remains follow-up work. This PR
does not implement that ceiling or change execution concurrency or timeouts.

## Plan Ownership and Lifetime

```cpp
struct PreparedLoadPlan {
    Segment* owner;                 // Go protects its lifetime
    weak_ptr<const State> base;     // Does not retain old runtime resources
    SegmentLoadInfo target;
    FieldLayout fields;
    LoadDiff diff;
    bool consumed;                 // Single use, protected by the segment update lock
};
```

Preparation holds the update lock briefly to capture state, including raw-field readiness and retained interim index IDs from the same generation. It does not hold that lock, a query read lease, or a cache-cell pin while reading the manifest or waiting for Go admission.

For V1/V2 binlogs, Prepare removes a projection only when every requested field can skip its raw column and the captured preference permits it. It uses target index metadata for new or replaced indexes and the captured readiness of retained indexes. A pending drop or an interim index tied to a column being replaced cannot justify a skip. The estimator and loader consume the same remaining projections.

Execution checks state identity under the segment update lock. If the state has changed, the plan becomes invalid and returns a retriable error. It must not recompute a larger diff under the old reservation. The caller must release the old plan, prepare a new one, and repeat admission. Successfully published resources belong to the segment and are not destroyed by ReleasePlan.

Cancellation uses the existing CFuture/OpContext mechanism. The native operation must finish before releasing the plan, segment pin, or load reservation. Update locks are independent across segments.

## Planning Metadata and Payload Reads

Prepare may read a fixed-version manifest and the field membership directory of legacy V2 column groups. It does not read field values or index payloads, construct runtime readers or indexes, or perform warmup.

Native preparation is queued at HIGH priority on the existing load CPU executor; plan execution and legacy loading remain NORMAL. The priority aliases use Folly HI_PRI/MID_PRI/LO_PRI directly. This orders pending producers only: it does not preempt running loads or isolate preparation metadata I/O from the shared workers.

`LoadPlanningMetadata()` explicitly indicates that metadata I/O may occur. `GetColumnGroups()` only accesses the prepared cache. Query threads do not trigger implicit reads of published metadata.

A lazy projection in LoadDiff alone is not a guarantee of deferred payload reads. Preparation resolves effective warmup using the same helper as execution and records exact internal V3 projections that can defer payload reads. Execution preserves those decisions across warmup, lazy-load, and local-format configuration changes; subsequent queries materialize the lazy column with warmup disabled.

Only these prepared deferred column projections omit column payload costs from `loading`. They retain a metadata/proxy allowance (including schema metadata), rather than reporting zero memory. Vortex, struct-array offset construction, pending text/interim index builds, and unresolved projections remain conservatively charged. Async warmup and eager index loading retain their existing estimates and budget lifetime; this change does not extend reservations to asynchronous completion.

When supplied size metadata cannot identify a column group, field membership is used when available. Unmatched projections share one whole-input fallback instead of each copying every supplied binlog.

For internal projections with resolved descriptor membership, disjoint fields share one whole-descriptor resident allowance per storage mode (heap or mmap). Repeated fields retain an additional allowance because separate operations can allocate again. Every projection keeps its reader, offset and writer scratch estimates. External and unresolved projections retain conservative accounting. Prepared estimates do not collect native GPU result arrays; the existing Go GPU admission check remains responsible for those requirements.

Missing field sizes or encrypted-slice information retain conservative estimates. Unknown encryption status is not treated as unencrypted. This phase does not change persisted meta/loadinfo protobuf definitions.

## Go and C++ Responsibilities

| Work | Owner |
|---|---|
| Planning, execution, and internal publication of sealed fields/indexes | Worker segcore |
| Capacity admission and resource reservations | Worker Go SegmentLoadPacer |
| GPU checks, scheduling, cancellation, and retries | Worker Go |
| Downloading, parsing, and assembling delta logs, then calling native deletion APIs | Worker Go + segcore, in the order shown above |
| QV PK candidate / delegator BM25Stats | Physical loader / delegator IDF oracle |
| Manager registration and distribution visibility | Go |

Workers and delegators may run on different nodes. Their bloom/BM25Stats costs must not all be folded into the worker's native resource estimate.

## Stateless Callers

QueryCoord has no local segment instance. It continues to use the stateless estimation entry point and shares the underlying size formulas. Growing segments and other paths outside prepared sealed loading retain their existing protocol.

## Required Validation

1. Unchanged fields and indexes do not contribute to the additional loading peak; replacements do not deduct old resources prematurely.
2. Initial loads, empty diffs, default fields, index replacements, and field reloads.
3. V1/V2/V3, manifest metadata reads, and resolving legacy V2 field membership.
4. mmap, mixed eager/lazy projections, enabled/disabled budgets, and unknown encryption status.
5. Resource cleanup after admission rejection, cancellation, stale plans, and partial failures.
6. Go GPU checks, per-path delta ordering, single admission and cleanup after parallel PK work.
7. Continued availability of stateless QueryCoord estimation.

## References

- [LoadDiff-based loading design](20260204-loaddiff_based_segment_load.md)
- [Reopen publication and query leases](../20260720-segment-reopen-request-read-lease-drain-design.md)
- The estimator prototype was based on `34aa0be4eb`. This document describes the intended contract; it does not establish that validation has passed. See the PR for validation status.
