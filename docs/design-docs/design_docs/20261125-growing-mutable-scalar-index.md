# Growing VARCHAR sorted-prefix index

## Scope

- Add an opt-in, append-only sorted index for heap-backed, non-primary-key VARCHAR
  fields without text match. Existing text, vector, spatial and raw evaluation
  paths retain their behavior.
- Keep one sorted-single layout: a contiguous array of `(const char*, uint32 length, uint32 offset)`.
  Entries occupy 16 bytes on the supported 64-bit ABI. No grouped postings, frequency map, automatic layout selection, B-tree, or INT64
  backend is included in this extracted feature.
- Build only from 100,000 accepted rows. Rebuild the complete prefix after another
  50,000 rows by default. Smaller segments use raw evaluation.
- Keep sorted-prefix plus raw-tail execution inside the reader, behind the existing
  `IGrowingIndex`, `IAppendable<TextBatch>` and scalar reader interfaces.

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

## Field opt-in

- Set `enable_growing_index=true` in field type parameters; absent means false.
  The global `growingStringIndex.enabled` switch is an additional operational gate.
- V0 accepts non-PK top-level VARCHAR without `enable_match`. Analyzer-only fields
  may opt in; `enable_analyzer` alone never creates this scalar index.
- Creation and field-property ALTER use existing schema validation, metadata and
  schema WAL/CDC. Dropping the property restores false. New physical Growing
  owners use the new setting; existing readers/owners retire normally after the
  existing schema-change fence/flush lifecycle, with no immediate hot replacement.

## Ownership and append

```text
Segment raw VARCHAR chunks ───────────────────────► output lookup / raw fallback
          │ retained chunk snapshots
          ▼
GrowingIndexSet → sorted-string owner
                       │
                       ├─ immutable sorted prefix: (pointer, length, row offset)[]
                       ├─ pinned raw tail: [sorted_end, accepted_end)
                       └─ frozen validity + coverage
                                      │
                               query-bound reader
                                      ▼
                         existing Expr bitmap execution
```

- Segment feeds contiguous raw-ready batches through its existing text-batch path.
  Non-nullable feeds allocate no temporary validity array.
- Below the first-build minimum, append accepts rows without publishing an index;
  Flush/reopen also respects that minimum. Raw data remains available.
- Once built, each append publishes coverage through its accepted end. The sorted
  generation is reused until the accumulated tail reaches the rebuild threshold.
- A rebuild sorts `[0, accepted_end)` into a replacement generation, then publishes
  it atomically with the latest raw tail and validity. Work runs on the shared
  LOW executor with at most one queued/running build per field owner. Append
  never waits for sorting; queries collect ready results through CommitIfNeeded.
  Build boundaries use the actual accepted prefix, not rounded 50k multiples.
  Cold pending owners use raw evaluation; old readers retain their generation.
  The shared LOW pool can contend with other loads; no dedicated pool is added.
- Raw character payload remains owned by pinned chunks. Index entries and tail
  readers reference it; raw data is also retained for output and unsupported predicates.
- The physical Growing lifetime governs ownership. No persistence, new WAL/CDC
  messages, PK-update history, or seal-time release behavior is introduced.

## Query behavior

- Expr passes its existing completed visible-row boundary (`active_count`) through
  `PinGrowingIndex` to `CreateReaderForRows`. Other families use the default reader
  factory and retain their current behavior.
- The reader fixes `Count=min(published_count, query_row_end)`. Publication coverage
  remains the full accepted prefix and is checked by the existing Expr selection.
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
- Construction failure destroys unpublished allocations and preserves the previous
  publication. Accepted-but-unpublished rows are retried before accepting another
  range. Duplicate append retries do not duplicate rows.
- A failed initial build leaves an empty pin and the raw path available. Exceptions
  other than optional build allocation failure propagate through maintenance.
  Allocation failure is retried on a later append boundary or explicit Flush,
  not once per query. A ready result survives publication failure for retry.
- A retained pin keeps raw chunks, sorted entries and validity alive after the owner
  is destroyed. Releases refund their corresponding allocations.
- Mmap storage is excluded because its descriptor can retire blocks before the final
  reader releases its pin. Rows are bounded by the uint32 offset domain.

## Validation scope

Focused tests cover raw-versus-indexed Expr results, NULL/logical composition,
explicit offsets, older query boundaries, first-build/rebuild thresholds, source
lifetime, schema reopen, unsupported patterns, PK/mmap exclusion, concurrent append
with retained readers, allocation rollback, retry and final memory refund.

Performance reports from the earlier experimental branch motivated this extraction;
they do not certify performance of this standalone branch. Re-run E2E performance
and sustained ingestion validation before enabling the feature by default.
