# Growing VARCHAR sorted-prefix index

## Scope

- Add an opt-in, append-only sorted index for heap-backed, non-primary-key VARCHAR
  fields without text match. Existing text, vector, spatial and raw evaluation
  paths retain their behavior.
- Keep one sorted-single layout: a contiguous array of `(const char*, uint32 length, uint32 offset)`.
  Entries occupy 16 bytes on the supported 64-bit ABI. No grouped postings, frequency map, automatic layout selection, B-tree, or INT64
  backend is included in this extracted feature.
- Build only from 100,000 completed rows. Rebuild the complete prefix after another
  50,000 rows by default. Smaller segments use raw evaluation.
- Keep sorted-prefix plus raw-tail execution inside the reader, behind the existing
  `IGrowingIndex` and scalar reader interfaces.

## Existing conventions and reuse

- Adopt the repository's immutable Growing publication contract: a pin retains
  its Index version, coverage and dependencies while newer versions are published.
- Reuse standard sorting/binary search and the sealed sorted reader's membership
  and literal-prefix boundary helpers. Prefix lookup locates both boundaries.
- Adapt the existing chunk-backed raw source pattern to VARCHAR: retain chunks and
  borrow character payload rather than creating another string store.
- Reject per-value mutable containers and adaptive grouping for this implementation.
  Previous experiments did not establish a broad E2E benefit sufficient to justify
  their additional policy and lifecycle complexity. The size thresholds are empirical
  starting values, not industry-wide constants or general performance guarantees.

## Configuration

```yaml
queryNode:
  segcore:
    growingStringIndex:
      enabled: false
      rebuildRows: 50000
```

Both settings require restart. `rebuildRows` must be in `[1, 4294967295]`.
The first-build minimum is fixed at 100,000 rows. Invalid configuration fails
initialization before updating the C++ configuration.

## Query-lazy admission

An owner is created only when the global switch is enabled, the requesting
QueryView includes a persistent index for the field, the segment has at least
100,000 completed rows, and a supported filter actually needs that field.
Missing request metadata does not fall back to the segment's construction metadata.
There is no new field schema property or WAL/CDC state.

V0 accepts heap-backed, non-PK top-level VARCHAR without text match. Analyzer-only
fields follow the same four gates; `enable_analyzer` alone does not enable this
index. Output-only fields, empty IN, constant NULL checks, and unsupported patterns
must not create an owner.

Before admission, a View observing DROP cannot create an owner from stale physical
segment metadata. After admission, the owner follows the physical GrowingSegment:
DROP does not revoke it, stop tail coverage, or disable later rebuilds. An older
retained View keeps its own metadata. This reuses the existing Growing lifetime
rather than introducing hot retirement or metadata mutation.

## Ownership and append

```text
Segment raw VARCHAR chunks ───────────────────────► output lookup / raw fallback
          │ retained chunk snapshots
          ▼
GrowingIndexSet → sorted-string owner
                       │
                       ├─ immutable sorted prefix: (pointer, length, row offset)[]
                       ├─ pinned raw tail: [sorted_end, query_row_end)
                       └─ raw validity + query coverage
                                      │
                               query-bound reader
                                      ▼
                         existing Expr bitmap execution
```

- The existing mandatory index feed and visibility ACK remain authoritative.
  Sorted owners do not consume TextBatch or maintain append-time validity copies.
  After ACK, notification supplies only the completed end and never waits for LOW.
- Before lazy admission there is no sorted owner, per-row index state, or build job.
  Admission and maintenance coalesce with try-locks; busy or failed optional work
  leaves raw evaluation available. Existing vector/text/spatial feed is unchanged.
- The shared LOW executor permits at most one queued/running build per field.
  A job retains owned sources and cancellation state, never a Segment/owner raw
  pointer. Raw pinning and value/validity enumeration run in the worker.
- The first generation sorts the full captured prefix. A rebuild sorts only
  `[old_sorted_end, build_end)` and linearly merges it with old entries into a new
  immutable generation. Equal values retain every original row offset. Validity
  reuses the old prefix and reads only the added tail. The new generation pins all
  raw chunks but does not retain a chain of previous sorted arrays.
- Build boundaries use actual completed rows, not rounded multiples: building
  173k while rows reach 230k yields 173k sorted plus a 57k raw tail. Queries collect
  ready results; pending first builds use raw. Shared LOW load contention remains
  possible; no dedicated pool or priority change is introduced.
- Raw character payload remains owned by pinned chunks. Index entries and tail
  readers reference it; raw data is also retained for output and unsupported predicates.
- The physical Growing lifetime governs ownership. No persistence, new WAL/CDC
  messages, PK-update history, or seal-time release behavior is introduced.

## Query behavior

- Expr passes its existing completed visible-row boundary (`active_count`) through
  `PinGrowingIndex` to `CreateReaderForRows`. Other families use the default reader
  factory and retain their current behavior.
- Each request pin covers its proven query-visible row end, independently of
  a missed/coalesced append notification. The sorted generation may be older or
  newer than that bound; raw-tail coverage is fixed for this request.
- IN/NOT IN, comparisons, binary range, NULL and literal prefix produce row bitmaps.
  Unsupported string patterns use existing raw fallback through `ShouldUseForOp`.
- Sorted entries are selected by value and filtered by their original row offsets.
  Queries older than `sorted_end` therefore remain correct without discarding the index.
- The reader scans only `[sorted_end, Count)` in raw chunks and merges those hits into
  the same result bitmap. NULL validity applies to both parts. Expr sees no split.
- Broad ranges may emit the smaller complement using sorted coordinates; no
  pre-traversal of per-value postings is needed to choose the direction.
- Existing query-level deletion/MVCC masks and explicit-offset gathering remain in
  the execution framework. The index does not store per-entry mutation timestamps.

## Memory and failure behavior

- Charge owned PMR buffers, validity storage and generation/read-state objects through
  the existing caching-layer resource account. Old pinned generations stay charged.
- `IGrowingIndex::MemoryUsage` reports available tracked bytes; other owners return
  `nullopt`. `GrowingIndexSet` aggregates these reports for segment reporting without
  charging them again through the segment's raw-data estimate. This is not process RSS.
- Optional submission/build failures clear the failed future and retain the old
  generation or all-raw fallback. They cannot fail Append, stall ACK, or poison
  later queries. The same failed boundary is not retried on every query; a later
  completed boundary or explicit Flush can retry. Request-publication allocation
  failure uses raw without discarding an already built generation.
- Actual raw evaluation errors and invalid query bounds still propagate. The
  optional-work failure boundary does not swallow errors from the raw evaluator.
- Incremental merge reduces repeated comparisons to
  `O(delta log delta + prefix + delta)`, but still allocates a complete output;
  old/new arrays and tail scratch can overlap. No delta-only memory claim is made.
- A retained pin keeps raw chunks, sorted entries and validity alive after the owner
  is destroyed. Releases refund their corresponding allocations.
- Mmap storage is excluded because its descriptor can retire blocks before the final
  reader releases its pin. Rows are bounded by the uint32 offset domain.

## Validation scope

Focused tests cover raw-versus-indexed Expr results, NULL/logical composition,
explicit offsets, older query boundaries, first-build/rebuild thresholds, source
lifetime, schema reopen, unsupported patterns, PK/mmap exclusion, concurrent append
with retained readers, allocation rollback, retry and final memory refund. Tests
also exercise actual CCollection-to-Search/Retrieve metadata, DROP before/after
admission, concurrent first queries, blocked LOW workers with advancing ACK, and
tail-only merge source visits. These are validation targets, not performance claims.

Performance reports from the earlier experimental branch motivated this extraction;
they do not certify performance of this standalone branch. Re-run E2E performance
and sustained ingestion validation before enabling the feature by default.
