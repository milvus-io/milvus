# MEP: Opt-in candidate fusion diagnostics

- **Created:** 2026-12-08
- **Author(s):** @suhasagg
- **Status:** Under Review
- **Component:** Other (FunctionChain)
- **Related Issues:** #56519

## Summary
Add a default-off merge parameter `diagnostics` which records one aggregate event on an existing sampled, recording trace span after a successful merge. No response schema changes.

## Motivation
Hybrid-search tuning needs to distinguish recall branch depth from cross-branch overlap without exposing IDs or performing a second search.

## Public Interfaces
The declarative merge operator accepts an optional boolean `diagnostics` (default false) for all existing merge strategies. The internal Go builder supports `WithMergeDiagnostics(true)`. Both the option and a sampled recording context are required. No new metric labels, dependency, or response fields.

## Design Details
The shared merge loop accumulates raw input rows per branch and unique candidate counts per query chunk. Candidate identity uses the existing candidateKey including element identity. A candidate encountered in two or more distinct branches contributes one to the shared count; repeats within one branch do not. Counts sum over chunks, so the same ID in different queries is counted independently. One trace event contains strategy, query count, per-branch row counts, unique/shared/single-branch counts and elapsed nanoseconds. Timing includes diagnostic collection and successful merge construction but excludes input validation and later sorting/grouping operators. No IDs, vectors, payloads or query strings are emitted. The temporary map is bounded by existing validated candidate rows within one chunk; it is not retained across chunks or invocations. No extra timing, scans or allocation on the default path; a disabled/nonrecording span produces no event. Failed merges do not emit a success event.

## Compatibility, Deprecation, and Migration Plan
Default false and no ranking change. Existing serialized requests behave as before. No migration or persisted state. New diagnostics parameters should only be sent to versions that support them; older servers may reject unknown merge parameters. Trace export depends on the existing deployment tracing configuration.

## Test Plan
Unit coverage: overlap, repeated rows, empty branches, element identities, distinct ID types, multi-branch duplicates. Arrow tests compare enabled/disabled RRF and weighted output and inspect the aggregate span event for two chunks. Run full chain suite and lint, and existing BenchmarkMergeOp with and without the option in a sampled context before considering any default change. Only isolated candidate counter tests have run so far; full native/Arrow/OpenTelemetry integration and benchmarks remain pending.

## Rejected Alternatives
Unconditional counters add overhead to the hot path; global labels containing candidate identity leak data and cause high cardinality; extra client queries may observe different snapshots. A public response extension is unnecessary for the initial opt-in instrumentation.

## References
- #56519
- #54345
- #52319
