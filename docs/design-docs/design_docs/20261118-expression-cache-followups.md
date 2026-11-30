# Expression cache follow-ups

Issue: https://github.com/milvus-io/milvus/issues/55658

Baseline: `0c421ad706`, master. This work is independent of the single-flight
implementation in #55567. The expression result cache remains disabled by default.

## Source audit

1. **Disk locking:** confirmed. `ExprResCacheManager::GetWithStatus` retains
   `state_mutex_` and `disk_files_mutex_` through `DiskSlotFile::Get`; `PutInternal`
   retains them through file creation and writes. Readers can run concurrently;
   writers exclude unrelated readers and writers. Retirement takes the exclusive
   state lock. `EntryPool::EvictForPut` examines up to three times the entry count.
2. **Growing:** confirmed. Eligibility is configurable, keys use generation zero,
   and active-count equality rejects old snapshots. The QueryNode release path
   conditionally calls a best-effort C API, while StreamingNode has no equivalent
   cache cleanup. Low hit rates during continuous ingestion are a workload
   expectation, not a measured result; in-memory predicates can still save CPU.
3. **Whole-filter cache:** confirmed gating, not a defect. Only the two-stage
   request builders opt in, and defaults disable two-stage search (thresholds
   are topk 2000 and five segments). Actual usage is unmeasured. Retain this
   existing optimization: stage 2 can reuse the entire predicate bitmap from
   stage 1. Leaf caching is not equivalent, especially for compound filters
   whose later children execute with short-circuit masks.
4. **TTL:** confirmed. `CreateTTLFieldFilterExpression` constructs a changing
   comparison without excluding it from raw or indexed leaf caching.
5. **Signatures:** confirmed repeated `ToString` construction, hashing and
   retained strings. `TermFilterExpr` preserves input order. Exact byte counts
   depend on literal types and sizes; the issue's numbers are examples.
6. **Hit copies:** confirmed full decode before offset gathering, batch copying
   even for a whole-segment output, and a further whole-filter clone.

The four separately listed observations are audited separately from these reviewed
items. This document does not claim measured throughput or tail-latency gains.

## Changes and invariants

### Disk lifetime and locks

Global locks protect lookup, registration, configuration and detachment only.
Readers and writers retain a shared file owner before releasing global locks.
Retirement removes discoverability immediately; operations already holding the
file can finish without recreating a retired generation. The last owner closes
and attempts to remove that file before returning its shared disk reservation.
Deletion failures are logged without retry, and destruction still returns the
reservation. File identities must distinguish replacement files so
delayed cleanup cannot unlink a newer file for the same snapshot.

Per-file readers hold a shared lock. Writers serialize with one another, reserve
an unpublished slot, write outside the index lock, then publish under the index
lock. Replacement preserves the old slot until the new write succeeds. Readers
must never see partially written slots. If no staging capacity is available,
caching may be skipped. Failures remain optional-cache misses, preserving query
evaluation and existing error semantics. Memory Clock work has a fixed scan cap;
an insertion that cannot fit within that cap is rejected without evicting an
insufficient collection of candidates.

Disk admission reserves file headers and new slot extents before writing.
Staged, failed and recycled slots stay conservatively charged until file cleanup,
because removing a slot index entry does not free its blocks. When full, Clock
skips files retained by readers or writers and detaches only directory-owned
files. Ownership is checked without copying the shared pointer, under the same
exclusive directory lock used for detachment; all production acquisitions from
the directory also take that lock, and there are no weak file owners. The scan
remains bounded when every file is pinned. Growth retries only after releasing
victims outside manager locks. If growth still fails, reuse an already charged
free slot in the writing file; otherwise, a new expression can evict a local
Clock victim and reuse its charged slot. Active reads finish before that victim
is unpublished. Reuse preserves the reservation, and a failed write returns the
charged slot for retry without publishing partial data. An existing expression
keeps its old result if no charged staging slot is available.
This does not make admission transactional: an unpinned victim may be reclaimed
before a later reservation or write fails. Clear, retirement, rebuild, shrinking
and backend switches reuse the same disk budget; gauges follow reservation
lifetime. Accounting uses logical header/slot bytes, not filesystem block
rounding or sparse file capacity.

### Sealed-only leaf caching

Remove the growing configuration and runtime eligibility, generation-zero
production identities, and the legacy erase API. Keep explicit negative tests
that growing expressions bypass caching in either backend.

### Preserve the two-stage whole-filter cache

Retain FilterBitsNode caching, request-level EnableExprCache, leaf write policy,
proto fields and merge compatibility checks. The earlier removal is withdrawn.
The two-stage algorithm has its own `autoIndex.twoStageSearch.enabled` switch;
its cache reuse also requires the shared `queryNode.exprCache.enabled` backend.
Both default to false. Normal requests can use leaf caching without two-stage
search. Whole-filter entries store the complete excluded-row bitmap before
MVCC/deletion visibility; leaf entries store a predicate result/validity pair.
They share the backend and budgets but use different signature domains.

Derive whole-filter keys from the memoized logical signature with domain 3,
including the TTL field and physical time whenever the read schema has TTL.
Move private whole-filter hits into output columns while retaining their leases.
Keep miss/budget-failure fallback and snapshot generation retirement semantics.

The request audit follows both producers (delegator and QueryView two-stage
builders) through worker requests, QueryNode/StreamingNode execution options,
segcore SearchRequest, AsyncSearch, SegmentInterface and both ExecPlanNodeVisitor
branches into QueryContext. It includes fallback restoration and task merging.
The proto fields and Go forwarding paths match the baseline. At FilterBitsNode,
request/backend gates, non-cacheable children, generation eligibility and
best-effort lookup failures still select normal predicate evaluation. The
existing `IsCacheable` propagation excludes predicates containing bloom_match;
this boundary was source-audited; its dedicated BloomFilter test was not run.

### TTL eligibility

Mark the injected time-dependent comparison and its enclosing OR as ineligible
for result caching before physical compilation. Keep `TTL IS NULL` under its
default policy: its result is stable within a snapshot. Preserve the local policy
on compiled expressions and consult it at raw decoration and indexed cache
boundaries. It does not spread to the user predicate or parent AND. TTL still
evaluates with the request's physical time and retains NULL semantics. This
leaf policy does not disable opt-in whole-filter caching, whose key includes
the TTL context.

`PhyNullExpr` currently has no shared result-cache integration: it reads validity
from the field or index and flips it for IS NULL; the index path retains validity
within one evaluator. Restoring its default policy does not itself introduce
cross-request caching. Non-nullable fields have a constant-result fast path.
Frequency admission already rejects most one-off keys before storage, so this
optimization primarily removes signature, lookup and admission overhead for
the dynamic comparison. No measured latency benefit is claimed.

### Signature identity

Memoize the canonical signature input and its 128-bit hash once on each
immutable logical expression. Copies across segment-specific expressions and
backend keys share the immutable input instead of copying large strings.
Normalize IN values for signing only; preserve typed literal distinctions and
existing evaluation data.

The hash is only a lookup accelerator. `ExprCacheSignature::operator==` compares
the complete canonical input and the complete sequence of derivation domains
when hashes match. Domains distinguish raw null-rejection modes, whole-filter
results and dynamic TTL context. Derivation shares the original string; it must
not discard identity by hashing only the parent's hash. Thus equal hashes for
different inputs or domains still miss or occupy separate entries/slots.

Both EntryPool and DiskSlotFile's in-memory slot index use this exact equality.
Disk headers continue to carry a 128-bit checksum, checked only after the exact
slot lookup; temporary disk files are never reopened to reconstruct an index.
Frequency admission remains intentionally approximate: colliding hash counters
may affect admission, but cannot establish result identity.

EntryPool conservatively charges the retained canonical input, derivation
storage and estimated allocation metadata per entry, including the old key's
capacity when replacing an existing map node. Sharing saves actual string
copies, but this change does not claim to charge shared strings only once.
Charging once across entries is a separate accounting optimization. The disk
budget continues to measure file bytes, not all in-memory slot-index metadata.

The signature correction adds forced full-hash-collision regressions for memory
and disk lookup and replacement, as well as exact domain identity,
shared input storage and retained-key budget accounting. These cases passed
in the combined-tree C++ cloud run below; that run still had seven failures
in other cases.

### Serving hits

Transfer a private full-segment decoded pair to a single output batch without
copying. Preserve its materialization reservation for the output's lifetime.
This also applies to TextMatch: the result and validity pointers alias the same
lease owner, so their reference count does not imply shared bitmap data.
Both sequential and offset adapters retain a complete private decoded pair and
release the backend read handle after materialization. Offset batches gather
from this pair in caller order, including duplicate positions; they never read
selected words from a disk slot or gather directly from compressed bytes.
The materialization budget charges the complete pair. If that reservation fails,
the raw adapter falls back to normal evaluation without starting miss capture.
Prefetch may perform the complete cache read once; later batches reuse its pair.

Roaring payloads use portable serialization and an immutable read view prepared
before EntryPool publication. The view indexes array, bitset and run containers
by pointers into the retained byte buffer; it validates lengths, sorted keys and
positions, cardinalities, runs and snapshot bounds once. Full decode reuses this
view without CRoaring deserialization or container allocation. View metadata
remains charged with the payload. This is a disposable in-memory encoding;
disk slots continue to hold raw bitmaps.


## Validation

Use Dev CLI with the master baseline for native tests and affected Go packages.
Use controlled barriers and injected read/write failures for disk lifetime,
cross-segment progress, replacement, retirement, clear and configuration races.
Check bounded eviction rejection and reader-held payloads. Exercise ordinary and
two-stage search, TTL expiry/NULL behavior, growing bypass, signature reuse and
IN normalization, full-batch ownership, sparse/duplicate offsets and each codec.
Regenerate protobuf bindings with the repository target and update the removed
configuration option in paramtable and the shipped YAML. Functional
checks do not establish production performance gains; report actual test task
IDs, scope, failures, skips and untested scenarios with the change.

### Combined-tree validation and node-policy naming

The squashed commit `c0eff5aaef` was pushed before running these cloud tasks:

- `go-ut-local-lu-zhang-fix-expr-c-c0eff5a-a2291de681f0f71e-u59677`
  succeeded for all 10 selected Go packages.
- `cpp-ut-local-lu-zhang-fix-expr-c0eff5a-77d91f611264bc8b-u59677`
  failed: 235 tests passed, 7 failed and 3 were skipped (245 executed;
  one existing disabled test was not run). The failures in that run were
  `EntryPoolClockTest.RejectedMultiVictimPutRestoresRing`,
  `ExprResCacheManagerTest.RejectedPutDuringDecodePreservesOtherHits`,
  `EntryPoolV2Test.MemoryAccountingUsesFixedSizeSignature`, and
  `RawExprCacheAdapterTest` cases `AdmissionIsObservedOncePerExpression`,
  `ReadOnlyMissDoesNotObserveAdmissionOrWrite`,
  `MoveOnlyExpressionDoesNotCountForAdmission`, and
  `NullRejectionModesHaveIndependentAdmissionAndHits`.

The subsequent naming-only edit uses `IsResultCacheAllowed`,
`SetResultCacheAllowed` and `result_cache_allowed_` for node policy. Global
`ExprResCacheManager::IsEnabled` and the execution capability
`SupportsRawExprCache` retain their names. Definitions, call sites and existing
policy assertions were renamed together; source comparison confirms no behavior
change. No new build or test was run for this rename. The prior C++ failures
are addressed by the corrections below; their rerun is pending.

### Corrections after the combined-tree failure audit

`AdmissionKeyHash` previously hashed the entire `ExprCacheSignature` object,
including shared ownership addresses. Equal expressions built independently
could accumulate frequency in different slots. Hash only the stable 128-bit
digest, then retain segment, generation and row-count mixing. Exact backend
identity checks remain unchanged. Audit covers both ordinary Put admission and
ObserveMiss/PutAdmitted ticket production and validation, plus raw, indexed and
helper callers. Add memory/disk regressions keeping equal independently built
signatures alive simultaneously, including derived signatures and tickets.

Three test corrections preserve the intended checks: charge complete canonical
signatures instead of asserting a fixed key cost; derive the multi-victim
fixture's payload size from the measured budget; and supply a sealed generation
to the decode-hook lookup, as already done for its inserts. These corrections
and the prior policy rename await a new cloud C++ run after push. No new passing
result is claimed here.

### Admission correction validation and disk reservation follow-up

Commit `5e36aea95d` was pushed before cloud task
`cpp-ut-local-lu-zhang-fix-expr-5e36aea-0be2e224a1f49447-u59677`.
It succeeded: 246 passed, 3 skipped, 249 executed across 32 suites. All seven
previous failures and the new independent-signature admission cases passed.

The subsequent disk reservation change adds regressions for evicted offset
readers across repeated churn, shared owners, Clear, retirement, rebuild, shrinking,
backend switching, concurrent writers, slot-growth rejection and recycled staging
slots. Gauge assertions track retained files through last-owner release. Existing
write-failure tests now allow earlier victims to be reclaimed before pwrite;
failed new files still release their own reservation. This follow-up awaits its
own cloud run after push; the prior passing result does not cover it.

### Disk reservation validation and Roaring read-view follow-up

Cloud task `cpp-ut-local-lu-zhang-fix-expr-71bb562-04da71c30255d16d-u59677`
on pushed commit `71bb562b2a` succeeded: 266 passed, 3 skipped, 269 executed
across 36 suites, including disk registration faults and reservation regressions.

The subsequent Roaring read-view change adds regressions for multi-batch sparse
hits with CRoaring allocation disabled, output-budget rejection, metadata admission
and reader-held charges, unaligned mixed containers, inversion, malformed/truncated
payloads and both sides of the portable offset-table threshold. The existing codec
and adapter suites remain in scope. These new changes await cloud validation after
push; prior passing results do not cover this encoding/read-path change.

### Whole-filter restoration and subsequent TTL policy adjustment

- Commit `aa7f1ed7d1` was pushed before starting validation.
- Go cloud task `go-ut-local-lu-zhang-fix-expr-c-aa7f1ed-bbc22e05197aa3a1-u59677`
  succeeded: all 10 selected packages, 46 top-level tests and their subtests.
- C++ cloud task `cpp-ut-local-lu-zhang-fix-expr-aa7f1ed-20d5dbd097749688-u59677`
  was cancelled at the user's request while compiling; no completed C++ result
  is claimed for that restoration.
- The subsequent change retaining the default IS NULL policy updates the TTL
  regression's logical/physical policy assertions. It has not been built or
  tested. Further validation is deferred until the user requests it.

### Earlier validation (before whole-filter restoration)

These are Dev CLI **cloud** runs with `-b master`, not local execution or PR
Jenkins results.

- Main C++ regression, commit `9bea9fe622`:
  `cpp-ut-local-lu-zhang-fix-expr-9bea9fe-2361e6afb1504afd-u59677` succeeded.
  194 passed and 3 skipped out of 197 selected tests. The skips are the memory
  parameterizations of three disk-only concurrency tests; their disk variants
  passed. One existing disabled test was not executed. The scope
  includes expression cache, EntryPool, DiskSlotFile, compression, TextMatch,
  TTL physical time, FilterBits tracing, JSON flat expressions and FM index.
- Go API/configuration validation, commit `14fbd61010`:
  `go-ut-local-lu-zhang-fix-expr-c-14fbd61-afc4de01ed27ef26-u59677` succeeded.
  All 10 selected packages passed, with 46 top-level tests plus subtests:
  delegator, search tasks, segments, QueryNode/StreamingNode ViewQuery,
  QueryView client/server, segcore, initcore and paramtable. The selection
  covers two-stage search, request merging, execution options, segment/search
  calls and configuration callbacks. These results precede restoration.
- TextMatch follow-up, commit `9f12e1714e`:
  `cpp-ut-local-lu-zhang-fix-expr-9f12e17-2961ab1e6f7209aa-u59677` passed all
  7 selected `*TextMatchCache*` tests, including the new whole-output lease
  lifetime regression. These results precede whole-filter restoration.

Earlier C++ runs were not green: the `2553b3a81d` run found two old slot tests
that expected inconsistent active counts to be accepted; those tests now
verify rejection without overwriting an existing slot and replacement at a
fixed row count. The `14fbd61010` run found that the new JSON offset fixture
left the default disk mode without a directory. The fixture now explicitly
selects memory mode and removes raw data before warming, exercising the
index-only offset path. Both corrections passed in the main C++ run above.

No Dev CLI deployment E2E, sanitizer run or performance benchmark was performed.

### Portable-payload test correction

For commit `3803a258b0`, retained logs from Dev CLI cloud task
`cpp-ut-local-lu-zhang-fix-expr-3803a25-742c3adbea4dd926-u59677` show
269 passed, 3 skipped and 1 failed out of 273 tests across 37 suites.
The failure is `CacheCompressorTest.OneNullStoresOnlyNullPosition`: its
independent inspection still calls `roaring_bitmap_deserialize_safe`, although
`CompressRoaring` now writes portable bytes. The correction uses
`roaring_bitmap_portable_deserialize_safe`, preserving the cardinality,
NULL-position and full-decode assertions. Production encoding and read paths
are unchanged.

Dev CLI cloud task
`cpp-ut-local-lu-zhang-fix-expr-3803a25-d6faecc5345f299f-u59677`
validated the local correction on top of `3803a258b0` with `-b master
--allow-dirty`. It succeeded: 270 passed, 3 skipped and 0 failed out of
273 selected tests across 37 suites. The previously failing test passed.
The skips are the memory parameterizations of three disk-only concurrency
tests; their disk variants passed. One existing disabled test was not run.
The scope includes cache admission and lifetime, disk reservations, Roaring
read views, sparse reads, TTL, whole-filter reuse, TextMatch, JSON flat
expressions, FM index and manifest-reopen invalidation. This is incremental
Dev CLI cloud validation, not a local test or a new PR Jenkins result.

The [PR Jenkins run for the same commit](https://jenkins-milvus-ci.milvus.io/job/MILVUS-CI-V2-PR-PIPELINES/job/milvus-build-ut-ciloop-pipeline-for-tcus/6465/pipeline-overview/)
reports successful build, code checks, Go UT and integration tests, with
23,259 C++ tests passed and 1 failed. Its detailed failure log was not accessible;
the failure identity above comes from the separate Dev CLI run.
The PR also reports successful default E2E and Go SDK checks for that commit.
These Jenkins results do not validate the subsequent test correction and are
distinct from the Dev CLI runs listed above.


### Pinned-file eviction regression validation

On top of PR head `8dfe75f525`, Dev CLI cloud task
`cpp-ut-local-lu-zhang-fix-expr-8dfe75f-b55a492119a35845-u59677`
ran the new assertions against the original implementation: 6 passed and
6 failed out of 12 tests. Failures reproduce loss of fresh lookup hits under
reader-held churn, multiple pinned files, a paused disk read, concurrent
admissions, and writers paused before or after slot publication.

The corrected source was uploaded with `-b master --allow-dirty` as task
`cpp-ut-local-lu-zhang-fix-expr-8dfe75f-e27796e72375276a-u59677`.
The task succeeded with 190 passed, 3 skipped and 0 failed out of
193 tests across 22 suites. All six failing regression cases now pass.
The scope includes expression caches, EntryPool, DiskSlotFile, disk admission
and CacheCompressor. The three skips are memory parameterizations of disk-only
concurrency cases; the corresponding disk cases pass. Additional checks cover
evicting idle files while readers retain other files, eviction after the final
owner releases, and existing retirement/configuration/budget behavior.

The ownership audit covers directory acquisitions in Lookup and PutInternal,
ReadHandle copies, writer-local owners, explicit generation retirement and
backend cleanup. No weak DiskSlotFile acquisition path exists. The change adds
no file lock; detached files still release outside manager locks. These results
are Dev CLI cloud tests, not PR Jenkins, sanitizer or performance results.

## Separately audited observations (outside these follow-ups)

- **Config refresh flushes entries: confirmed.** `init_core.go` registers the
  same `UpdateExprResCacheConfig` callback for thresholds, capacities and mode;
  the C API calls `SetConfig`, which rebuilds the backend. This behavior remains.
- **Disk-pressure integration: confirmed.** `diskUsageFetcher` measures the
  local storage root through `GetLocalUsedSize`/`LocalChunkManager::GetSizeOfDir`;
  expression-cache files are under that root. `segment_loader.go` rejects loads
  against `DiskCapacityLimit`. Expression eviction runs on its own put/budget
  path, with no callback from that load-pressure rejection. This is distinct
  from the cache's own logical used-slot budget and remains a follow-up.
- **ResourceLimit fallback: confirmed for GetOrCompute.** It consumes boolean
  `Get`, evaluates on any failed lookup and can then attempt `Put`. Raw adapters
  already distinguish ResourceLimit and suppress capture; these follow-ups
  preserve that distinction when materialization is deferred to Eval.
- **Metrics: confirmed with a qualification.** The dedicated event counter is
  successful cache reads; miss/admission/eviction counters are absent. Memory
  and disk byte gauges also exist, so the cache is not entirely unaccounted.

Optional asynchronous disk writes are not included. Writes remain synchronous
on their calling query thread, but no manager lock covers their I/O. No claim
of measured production hit-rate or latency improvement is made.

The offset-selective backend read optimization has been withdrawn. Both
backends materialize the full result/validity pair; disk hits read the slot
header and the two complete bitmaps. Raw offset batches reuse the decoded pair
without retaining a file handle between batches. The backend offset APIs and
compressed membership/gather path have been removed. Whole-output moves,
portable full decoding, exact signatures and disk ownership accounting remain.

The historical test results above describe their respective source versions,
including the now-withdrawn selective read path. The final withdrawal source on
`337d6473ac` was uploaded with `-b master --allow-dirty` as Dev CLI cloud task
`cpp-ut-local-lu-zhang-fix-expr-337d647-ad11f9ddc8443815-u59677`.
Its completed test log reports **242 passed, 3 skipped and 0 failed**, out of
245 tests across 35 suites. The skips are memory variants of disk-only tests;
the corresponding disk variants passed. This is cloud C++ validation, not a
local run or PR Jenkins result. No sanitizer or performance result is claimed.

Regression coverage includes multi-batch reuse after backend cleanup and actual
file deletion, full-pair budget rejection with raw fallback in both backends,
offset fallback after a whole-output move, indexed offset evaluation, full
codec decoding and the existing concurrency/lifecycle cases. The prior source
without the additional post-move guard passed 241 tests with the same 3 skips
in task `cpp-ut-local-lu-zhang-fix-expr-337d647-685d8f208a50e991-u59677`.
The known charged-slot reuse and failed-unlink retry gaps are separate follow-ups,
not fixed by this withdrawal.

### Charged-slot reuse on budget exhaustion

The subsequent correction retains global growth admission and adds a local
fallback when it fails. It reuses charged free slots or an existing Clock victim
without limiting the file capacity to the total budget. This also permits
replacement when other files occupy the budget and are pinned by readers.
The uncharged slot ID remains free for later growth; reused slots do not alter
the charged high-water mark. Same-expression updates retain their old result
when a separate charged staging slot is unavailable.

Regressions cover repeated replacement in a single file, cold-versus-hot victim
selection, multiple reader-held files, preservation of an existing expression,
write failure followed by reuse, and active reads during replacement. The
failed-unlink behavior is governed by the best-effort decision below.

Validation on 2026-11-26 used Dev CLI cloud C++ tasks with `-b master
--allow-dirty`. Before the correction, task
`cpp-ut-local-lu-zhang-fix-expr-337d647-2599f5dbdcf2ae93-u59677` compiled and
failed all six targeted regression cases on missing replacement/admission.
After the correction, task
`cpp-ut-local-lu-zhang-fix-expr-337d647-f5e17024650e8e99-u59677` succeeded:
**247 passed, 3 skipped, 0 failed**, across 250 tests in 35 suites. All six
targeted cases passed, including the active-reader case with an additional
assertion that the writer remains blocked while the read holds the slot.
The three skips are memory variants of disk-only lifecycle tests; their disk
variants passed. The broader run includes the prior full-bitmap/offset-withdrawal
regressions. Post-upload C++ edits were formatting only. This is cloud C++
validation, not PR Jenkins, local execution, sanitizer or performance validation.

### Best-effort unlink decision (2026-11-27)

Keep failed file deletion simple: warn with the exact path, errno and error text,
then continue cleanup. An already absent file (`ENOENT`) is not a warning.
Construction rollback and normal last-owner cleanup use the same non-throwing
helper. No retry queue, background worker or retained reservation is added.

This explicitly accepts residual disk usage: reservation destruction releases
the logical charge even if unlink failed. Current-process leftovers are skipped
by rebuild cleanup and may remain for the process lifetime. A later process can
attempt cleanup in the same directory, but there is no guaranteed reclamation.
The PR must not claim strict physical disk accounting or automatic unlink retry.

Dev CLI cloud task
`cpp-ut-local-lu-zhang-fix-expr-337d647-d34ca0447e078be0-u59677` compiled this
change and ran the targeted DiskSlotFile, DiskCache and ExprCacheGeneration
regressions: **68 passed, 3 skipped, 0 failed**, across 71 tests in 7 suites.
The skips are memory variants of disk-only cases; their disk variants passed.
This logging-only change adds no tests or unlink-fault injection. The failure
branch was traced in source; this run is regression coverage, not a claim that
failed-file reclamation or runtime warning output was fault-injection verified.


### Immediate disk-read probe cleanup (2026-11-30)

The immediate Get/GetWithStatus path now retains its backend without the
preliminary Contains probe. DiskSlotFile::Get checks the signature and row count
once before reserving the full bitmap pair. Successful immediate reads touch
the segment Clock after the file lock is released. Standalone metadata Lookup
keeps its original check and touch; deferred ReadWithStatus does not touch the
segment or heat a replacement file through an old handle.

Integration preserves the remote full-pair implementation from 56688fdd04:
both memory and disk hits retain complete results for subsequent offset batches,
and selective backend APIs remain removed. Raw prefetch already materializes
the full pair through GetWithStatus, so it now also avoids the duplicate probe.
Gathered outputs retain the existing ordinary query-output allocation semantics.
Pinned-file eviction, charged-slot reuse and best-effort unlink are unchanged.

New regressions cover large independently constructed signatures, metadata
misses and stale row counts, budget rejection, Clock touch counts, short reads,
and detached handles. Raw tests cover hit prefetch and a missing expression in
an existing segment file. The indexed offset regression covers both backends
and reuses its private pair after truncation and file deletion. Existing remote
regressions cover full-pair budget fallback and raw multi-batch lifetime.

The pre-integration source passed Dev CLI cloud C++ task
`cpp-ut-local-lu-zhang-fix-expr-8dfe75f-7b0c5cc0062d171e-u59677`
(239 passed, 3 skipped, 0 failed). That result does not validate this integrated
tree. Integrated validation passed in Dev CLI cloud C++ task
`cpp-ut-local-lu-zhang-fix-expr-8c5b20a-8db3865f1030244c-u59677`, using
`cpp-ut local . -b master --allow-dirty -t all_tests` and filter
`*ExprCache*:*ExprResCacheManager*:*DiskCache*:*DiskSlotFile*:*EntryPool*:*CacheCompressor*:*JsonFlatExpressionTest*:*IterativeFilter*`.
Post-upload C++ edits only correct comments about standalone metadata Lookup;
no executable code changed. No latency improvement is claimed.

The integrated run executed 250 tests across 29 suites: 247 passed, 3 skipped,
0 failed. Both backends passed the new independent-signature and detached-handle
tests, and the JSON index reuse and raw prefetch regressions passed. The three
skips are memory variants of disk-only concurrency cases; their disk variants
passed. These are Dev CLI cloud results, not local C++ or PR Jenkins results.
Local clang-format-15 and `git diff --check` checks passed.
