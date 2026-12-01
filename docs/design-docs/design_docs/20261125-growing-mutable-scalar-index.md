# Growing mutable scalar index

## Purpose

Accelerate scalar predicates on Growing segments as inserts arrive, using the existing query API.
The draft is opt-in through `queryNode.segcore.mutableScalarIndex.enabled=true`; it defaults to
false and requires a restart to change. Existing specialized Growing indexes remain in place.

Ordinary Growing scalar fields otherwise rely on raw evaluation. An ordered value directory can
avoid inspecting every value for selective equality, IN, range, and literal prefix predicates.
Broad predicates still pay for postings traversal and result bitmap construction. Query speedup,
insert overhead, and memory cost require measurement; this draft makes no performance claim.

## Data flow and ownership

```text
Existing insert / Growing recovery
             |
      SegmentGrowingImpl -------> retained raw columns -------> value lookup / fallback
             |
       GrowingIndexSet
             |
    per-field appendable owner
             |
     published prefix reader -------------------------------> Expr + visibility masks
```

| Component | Responsibility |
| --- | --- |
| `SegmentGrowingImpl` | Keep its existing resource accounting, feed contiguous raw-ready rows, then publish the visible insert prefix. |
| `GrowingIndexSet` | Select eligible fields, own their appenders, and expose existing abstract reader capabilities. |
| `MutableScalarGrowingIndex` | Maintain value memberships and publish fixed-prefix readers over shared storage. |
| Expr | Use existing predicate dispatch, bound results to the query prefix, and retain existing NULL and visibility semantics. |

The owner is ephemeral derived state. Existing insert/recovery paths reconstruct it; no new WAL
message, persisted index format, CDC state, or seal-time release mechanism is introduced. Its
lifetime follows the physical Growing resource and its outstanding readers.

## Field storage and append

- Initial types are BOOL, INT8/16/32/64, TIMESTAMPTZ, and VARCHAR. Primary-key fields, system fields,
  and VARCHAR fields with text match are excluded. PK lookup retains the existing PK-to-offsets
  mapping without building another B-tree. FLOAT/DOUBLE, ARRAY, JSON, TEXT, and spatial/vector
  types keep their existing paths. This feature is append-only and does not implement PK-update histories.
- The first backend uses `absl::btree_map<value, stable Posting handle>`. Postings hold increasing `uint32_t`
  row offsets in an inline-capacity vector; append rejects row ranges exceeding 2^32 rows before
  modifying storage. A Posting's completed count is also uint32; appending beyond UINT32_MAX
  entries in one Posting is rejected rather than wrapping its published prefix.
  Distinct string keys are owned; borrowed append batches are not
  retained. Raw columns remain the value source, without a second full values array.
- Membership uses offsets lists only. There is no per-value cached bitmap, admission/retention
  threshold, query-hit counter, LRU, or bitmap-specific budget/configuration.
- Numeric and string feed allocate a temporary validity array only for nullable fields;
  non-nullable batches pass `valid == nullptr` through the existing append contract.
- NULL rows advance coverage and are represented by `SharedValidityBitmap`, independently of
  non-NULL value keys. Readers freeze validity, including a private partial tail word.
- Reuse the current `IGrowingIndex`, `IAppendable<ScalarBatch<T>>`, and request-reader contracts.
  Concrete data structures stay behind the construction factory; Segment and Expr require no
  B-tree query API. ART and specialized BOOL/bitmap backends are follow-up comparisons.

Adopt the existing [Abseil B-tree implementation](https://abseil.io/about/design/btree), including
its iterator invalidation rules. Adapt it with synchronized append-only postings and Milvus's
[Growing publication contract](../../../internal/core/src/index/contracts/README.md#growing-publication-protocol).
Do not add a second index manager or per-posting MVCC timestamps.

## Experimental storage layout comparison

`queryNode.segcore.mutableScalarIndex.format` selects `posting` (default) or `single`
at startup. Invalid values fail initialization. Both formats use the same image,
reader interfaces, fixed-prefix publication, NULL bitmap, accounting counter and
single-pass range traversal. The enable switch and field exclusions still apply.

- `posting` retains one owned value key and a stable Posting per distinct value.
- `single` uses `absl::btree_map<(value, uint32 row_offset), empty payload>`; offset
  breaks ties so repeated values remain distinct. It allocates no Posting or
  per-row shared handle. String keys are owned once per row, so this layout can
  duplicate string bytes. Actual entry size includes compiler alignment.
- Single traversal copies up to 256 offsets under the tree lock, then emits after
  unlocking; composite resume keys preserve duplicate values across batches.
  Every single append changes the tree and takes its exclusive lock. No per-entry
  admission state is required. Both layouts enforce the reader's captured prefix.
- The initial comparison is static: 10M shuffled distinct INT64 values, one Growing
  segment, no Sealed segment, expression cache off, warmup, one query thread, IN and
  10%/90% ranges. Base/raw, posting and single use identical data and resources.
  This POC does not introduce an adaptive grouping policy or claim a concurrency gain.

## Optional SortedArray backend

The same startup-only configuration can select an INT64 SortedArray owner:

```yaml
mutableScalarIndex:
  enabled: true
  backend: sorted_array          # default: btree
  format: posting                # B-tree only; ignored by SortedArray
  sortedArrayRebuildRows: 10000   # positive uint32 row count; experimental
```

- Only heap-backed non-PK INT64 fields use SortedArray. Growing mmap columns keep
  raw evaluation because descriptor unregistration can retire blocks before the last
  reader pin is released. Other scalar types also keep raw evaluation;
  specialized text, spatial, and vector owners retain their existing selection rules.
  The B-tree default and its posting/single implementations are unchanged.
- Existing Initialize and staged schema-reopen paths create the owner through
  `GrowingIndexSet::StageAppender`, then feed contiguous raw-ready ranges through
  `IAppendable<ScalarBatch<int64_t>>`. SortedArray borrows the retained scalar column.
- After at least `sortedArrayRebuildRows` new rows, append synchronously rebuilds
  an immutable full-prefix array of `(value, uint32 offset)`. Flush forces a build.
  Readers already in flight retain their old generation; acquiring a reader does
  not wait for an in-progress rebuild. This initial threshold is not a production
  recommendation and rebuilding still adds insert-path work.
- Expr supplies its existing query-visible row end `Q = get_active_count(Q_TS)`
  through Segment / GrowingIndexSet / IGrowingIndex to the reader factory. It uses
  the existing scalar predicate and NULL interfaces without a SortedArray branch.
  If `S` is the pinned generation's sorted end, the reader emits matching sorted
  offsets below `min(S, Q)` and scans existing raw rows `[S, Q)` only when `Q > S`.
  It merges both into the usual result bitmap. Old snapshots with `Q < S` filter
  by original row offset and do not need an all-raw fallback.
- Result and validity have the bounded reader length; publication coverage retains
  its separate meaning. Existing delete/TTL filtering and explicit-offset handling
  remain in the execution framework. No raw-value reader or raw-column release is
  introduced. No duplicated raw-tail array, persistence format, or query timer is added.

## Synchronization

- A per-field writer mutex serializes append and publication. A separate tree reader/writer lock
  protects structural insertion and query lookup/traversal. An existing-value writer lookup can
  proceed without a tree read lock because the writer mutex excludes every structural writer.
- Append reuses `lower_bound` for both membership lookup and hinted new-key insertion. Only an
  absent VARCHAR value creates an owned key. Tree insertion completes before accessing a Posting.
- Each Posting retains InlinedVector and uses an atomic uint16 admission state: the high bit
  closes admission for reallocation; the low 15 bits count active readers. Reader entry uses
  an acquire CAS and reader exit uses a release decrement. Saturated readers wait rather than
  overflowing the count. Only the serialized writer closes admission and waits for existing
  readers to leave before replacing/freeing the offsets buffer; it reopens admission with release
  ordering. Waiting uses `yield`, without a fairness or bounded-wait guarantee.
- Ordinary append does not exclude readers: it initializes a new offset and release-publishes
  an atomic uint32 completed count. Readers acquire that count and traverse only the initialized
  prefix through a separate pointer; they never read concurrently modified vector metadata.
  The pointer changes only with admission closed and readers drained. A completed count alone
  would not protect a reader from reallocation. This adapts the usual reader-registration and
  exclusive-reclamation principle; the compact append-only protocol is specific to this index,
  not a general-purpose or formally lock-free replacement for `shared_mutex`.
- The local 64-bit ABI lays out Posting as vector 24 B, read pointer 8 B, completed count 4 B,
  admission state 2 B, and padding 2 B: 40 B total. Object size depends on the library and ABI.
  Heap-allocated Postings keep stable addresses through Abseil node movement; the storage owns
  them and each reader retains the storage. Posting allocations use the existing charged allocator.
- Point queries take a Posting address under the tree read lock, then release that lock before
  emission. Range/prefix queries collect at most 256 addresses per lock interval, copy a resume
  key, and emit after unlocking. They retain no tree iterators or key references across unlocks;
  an initial upper key prevents following a continuously growing right edge.
- Index execution waits on the required locks. No lock-contention-triggered raw scan fallback
  is introduced. The existing nonblocking publication check on reader pin is unchanged.

## Range execution

- Single-bound and interval ranges reuse the existing positive `ScanRange` path:
  locate the lower boundary and emit matching non-NULL entries into an empty bitmap.
  There is no inside/outside counting prepass, cursor rewind, or complement selection.
- Both layouts use one bounded cursor buffer, copying at most 256 entries per tree-lock
  interval. The owned upper-key bound, Posting reader admission, and pinned row-offset
  visibility checks are unchanged. NULL rows never enter the value tree.
- Equality/IN, literal prefix, and NOT IN/inequality retain their existing execution paths.
  No append statistics, bitmap cache, lock policy, or storage-layout changes are introduced.
- Broad ranges now emit the matching side even when the excluded side is smaller.
  Removing the prepass reduces repeated traversal but does not guarantee a speedup for
  broad ranges; the 10% and 90% cases must be measured separately.

## Publication and query bounds

The existing ordered feed accepts a contiguous range in every field owner before advancing the
Segment ACK. Each owner publishes a reader with fixed `Count()` and `CoveredRowEnd()`, while its
tree remains appendable with a structural lock and per-Posting reader admission. Accepted-range retries do not append twice.
A publication allocation failure leaves the previous publication intact and retries publication
of accepted data. A failure during mutation poisons storage: subsequent reads and appends fail
closed rather than using a potentially partial tree. Existing live apply failure handling remains.
The serialized writer publishes the original exception with a release/acquire failure flag
before releasing the structural lock or reopening Posting admission after a failed reallocation;
queries check it without holding the writer mutex. Old readers still emit only offsets below
their captured count and use their immutable validity snapshot.

For a query timestamp, existing timestamp/ACK logic supplies `N = get_active_count(Q_TS)`.
The reader may cover more than `N` rows; Expr consumes only `[0, N)`, followed by existing
delete/TTL visibility masks. The explicit-offset path accepts a larger bitmap while checking
each requested offset against `N`. No timestamp is duplicated in B-tree postings.

`ReaderCaps::predicate` advertises equality/inequality, IN/NOT IN, and ordered ranges through
`IScalarPredicateReader<T>`; it does not advertise arbitrary expressions. NULL queries use
`INullReader`. For VARCHAR, `pattern_match` exposes the pattern interface, but
`ShouldUseForOp` accepts only literal `PrefixMatch`. Postfix, substring, general LIKE, regex,
other unsupported expressions, and all value lookup keep their raw-column path. Existing
shared expression-cache configuration is preserved; future POC runs should disable it explicitly
to isolate index execution.

## Configuration and memory

All supported predicates emit matching offsets into the existing query-private result bitmap.
NULL queries retain `SharedValidityBitmap`; result and validity bitmaps are query contracts,
not per-value membership caches. Cached membership and the experimental 0.5% density policy
are deferred to keep this iteration simple. The prior emission microbenchmarks remain useful
evidence for future work, not an enabled policy.

| Configuration suffix under `queryNode.segcore.mutableScalarIndex` | Default | Meaning |
| --- | --- | --- |
| `enabled` | `false` | Enable eligible field owners. |

Tree nodes, keys, and stable Posting allocations retain the charged allocator. Offsets vectors
use the default stateless allocator, with no per-vector counter reference. Field storage tracks
their aggregate heap capacity: growth prepares and charges a replacement buffer before swapping
it into the Posting, then releases and refunds the old buffer. Allocation/accounting failure
preserves the old offsets and rolls back the replacement. Inline offsets are already included
in the Posting allocation. Final storage destruction frees all Postings before refunding the
remaining offsets heap charge; readers retain storage until they finish. All these allocations
use the same field counter and cache manager. Storage objects and shared validity buffers use
the same accounting through lifetime guards; old readers retain their buffer charges until
release. Segment resource
estimation and its existing tracking calls remain unchanged and exclude these self-charged
bytes. The scalar owner's `IGrowingIndex::MemoryUsage()` returns this counter without charging
it again. Other owners inherit `nullopt` until they implement reporting; `GrowingIndexSet`
sums available reports for the segment's memory-size report, not a complete total for all index
families. The factory returns only the owner, with no separate accounting callback. These are
allocation counts, not process RSS. Automatic whole-index eviction is outside this draft.

## Draft verification and follow-up

The 2026-11-30 compact-Posting follow-up was compiled as an extracted-production-storage local
probe on Apple M1 Pro/libc++, not as a full Milvus build. Posting size is 40 B versus the preceding
200 B shared-mutex implementation. Optimized checks and ASan/UBSan/TSan passed concurrent
append/read, growth, reader saturation, old-prefix emission, allocation/accounting rollback,
failure publication, and lifetime checks. The probe uses a mock cache manager and bitmap adapter.
In a randomized microbenchmark with a preallocated 10M-bit result, merging 65,536 singleton
Postings took 0.547 ms versus 2.660 ms; a single 65,536-offset Posting was essentially unchanged.
These kernel measurements include both synchronization and object-footprint effects. They do
not establish Linux performance, concurrent-query throughput, E2E latency, or process RSS.

The 2026-11-29 follow-up excludes primary keys at the shared initialization/reopen factory and
specializes set/clear emission. Local source hash `4bf04e44e693` passed the full Release C++/Go
build (GCC 12.3), `check-proto-product`, and `verifiers`. A paired static comparison against the
already-validated atomic-count revision used the same 10,570,000 rows, one Growing segment,
zero Sealed segments, disabled expression cache, and three single-client windows per case.
Each window warmed up for 10 seconds before measuring for 15 seconds; version order alternated.
All 53,315 timed queries returned the expected counts and used the scalar-index path.
PK equality/IN retained the existing PK path; excluded PK range evaluation remained correct
through the raw path. No new UT was added.

| Static case (actual selectivity) | Baseline p50 ms | Candidate p50 ms | Baseline CPU ms/query | Candidate CPU ms/query |
| --- | ---: | ---: | ---: | ---: |
| IN (3.65%) | 2.436 | 2.586 | 2.952 | 3.119 |
| Range (12.43%) | 9.855 | 9.769 | 10.571 | 10.462 |
| Range (90.28%) | 8.732 | 8.910 | 9.455 | 9.552 |

Median measurement-boundary RSS decreased from 4.199 to 2.378 GiB (43.4%). Post-run jemalloc
allocated memory decreased from 3.334 to 1.480 GiB, consistent with removing 10.57 million
redundant singleton PK Postings and their B-tree entries. RSS samples are not a continuous peak
measurement. Runtime disassembly confirmed OR for set and NOT/AND for clear, but the E2E results
do not establish an overall query speedup: IN regressed, while range CPU was approximately flat.
Both changes ran together on separate hosts with the same CPU model and resource limits;
this experiment does not isolate Emit causality or validate concurrent-write behavior.

On 2026-11-28, the atomic-count revision passed a full Release C++/Go build and static E2E
comparison against commit `938e3ae23ba87fb543a84bde42a230b938129757`. The new image used local
source hash `ad5f07a8031a`. Both 1-CU instances served the same frozen 10,570,000-row dataset in
one Growing segment, with no Sealed segments and expression cache disabled. IN and two range
cases each ran three single-client measurement windows after warmup, with alternating version
order. All queries returned the independent oracle's expected counts and used the scalar-index
path. For the historically named 10% and 90% range cases, p50 decreased by 18.2% and 12.7%, and
process CPU per query decreased by 16.8% and 12.9%; IN was essentially unchanged. These are
workload-specific static measurements, not concurrent-write or general performance guarantees.

Static ownership, lock-order, boundary, and failure-path review was performed. The earlier
independent Python model checked 14,641 cost-selection cases and 51,285 integer/string range
queries, including NULLs, inclusive/exclusive bounds, and older prefixes. An additional model
checked 10,000 cases with inaccurate count hints: 693 changed execution direction, with no
result mismatch. These are algorithm-model checks, not C++ concurrency or fault-injection tests.

Before production enablement, validate full reference-scan equivalence, concurrent append/read,
older snapshots, NULL/logical composition, explicit offsets, recovery/schema reopen,
allocation/publication failure, and lifetime/accounting behavior. Compare scan, B-tree, and ART
with identical postings and workloads, including insert cost and SN RSS.
