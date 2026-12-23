# Predicate optimization in the Go expression pipeline

The shared parser produces an executable, normalized `planpb.Expr` before
attempting typed rewrites. If optimization is disabled or fails, the parser
returns that normalized predicate.

**Default: on.** Disabling the typed attempt retains normalization, not the legacy
rewriter. Review the [safety gates](#safety-gates) before rollout.

## Parser contract

1. The [parser](../../../internal/parser/planparserv2/plan_parser_v2.go) reads
   `proxy.enablePredicateOptimization` once per predicate, including cache hits.
   It parses, binds templates with membership preflight, checks for NaN and
   notifies the parsed-expression observer. The cache holds syntax, not an
   optimized plan. The observer sees the bound tree before in-place changes.
2. [Mandatory normalization](../../../internal/parser/planparserv2/normalization/README.md)
   mutates the request's protobuf and may replace its root. It splits mixed JSON
   membership, expands array candidates, handles incompatible empty arrays,
   prepares ordered numeric scans and removes repeated primary keys where
   needed. These are executor or consumer requirements, not optional speedups.
   Placement validation follows. Errors through this point fail the parse.
3. For enabled, nonblank input, the [typed attempt](../../../internal/parser/planparserv2/predicate_opt/orchestration/roundtrip.go)
   infers contextual types during import, checks the graph, rewrites, exports
   and validates placement again. Export must establish the native execution
   invariants for every newly constructed node. For example, if domain merge
   turns `x == 3 OR x == 1 OR x == 2` into numeric membership, the exporter
   must emit ordered candidates `[1, 2, 3]`. The original normalization pass
   never saw this term, and placement validation does not check ordering.
   If the exporter cannot satisfy a required invariant, it must refuse the
   candidate. Only a complete candidate can replace the
   normalized source. On refusal, returned error or nil candidate,
   [Apply](../../../internal/parser/planparserv2/predicate_opt/orchestration/integration.go)
   returns that source. Disabled and blank inputs skip the attempt.
4. Callers assemble plans and enforce their own request and size limits.
   These checks are not retried with a different predicate. Treat returned
   predicates as immutable: submessages may be shared. Clone before mutation.

This applies to query/count, search and hybrid subrequests, boost filters and
delete paths that parse expressions. Prebuilt plans and template-only parsing
do not enter this hook. A refresh between the main filter and a scorer can
affect just the scorer. The attempt is synchronous; client cancellation does
not interrupt individual passes. Fallback handles returned failures, not panics
or resource exhaustion.

## Why use a typed graph?

Field bindings, nullability and scoped references constrain which transformations
preserve TRUE, FALSE and UNKNOWN. For example, a missing JSON path need not make
a comparison FALSE. Import can preserve a supported opaque Boolean leaf while
rewriting siblings; unresolved types can instead refuse the whole attempt.
Translation costs CPU and allocations but keeps these rules out of the native
compatibility walk. Export uses existing protobuf nodes, not a new wire format.

The [nine passes](../../../internal/parser/planparserv2/predicate_opt/orchestration/README.md)
run once each: term normalization, flattening, scoped contextual rewriting,
Boolean cleanup, common factoring, scalar domain merge, another Boolean cleanup,
array containment normalization and array containment grouping. Factoring can
expose a disjunction of equalities for domain merge. The result need not have
the original shape. A smaller plan alone does not establish faster execution.

## Safety gates

Admission and routing depend on the final validated plan, not a proof of logical
equivalence. Review these externally visible differences before cutover:

- **All rows:** an explicit TRUE plan rejects an unlimited non-aggregate query
  or an all-row delete (1100). A retained compound predicate such as
  `not (pk == 1 and pk == 2)` on a required key can match every row without
  triggering that guard. This can change a rejected delete into one that
  removes every row. Before cutover, explicitly decide whether final-plan
  admission is acceptable. If rejection must be stable, enforce it independently
  of optional rewriting and test disabled, refused and failed attempts against
  the same survivor IDs. A bounded query or count is a separate control.
- **Delete counts:** a direct key delete counts submitted keys, including missing
  keys, after deduplication. A query-based delete counts matching keys. For
  one present and one absent key, the counts can be two and one respectively.
- **Partition isolation:** equality on a single tenant is admissible. A retained
  disjunction can be rejected even when simplification yields that same equality.
  A multi-tenant predicate must not cross the isolation boundary.

**Empty-array execution cost.** Ordinary single-level array comparisons with
`[]` are executable without lowering. Segcore rejects whole nested-array
equality, so normalization must lower empty candidates in nested-array
membership to `array_length(field) == 0` before optional optimization.
The legacy length comparison can read only lengths and validity on supporting
columns, whereas direct equality may read array payloads. Before cutover,
compare both forms on cold arrays, including NULL rows, in both optimizer
modes. An optional length rewrite alone cannot preserve that I/O behavior
when optimization is disabled or refused.

Compare legacy, disabled, enabled, unsupported and failed attempts. Check
rejection codes, counts and surviving IDs on disposable data, including ordinary
and hybrid searches. For semantic parity check both P and NOT P, including nullable rows, scoped
offsets, growing and sealed segments, scans and indexes. Require evidence of
actual candidate acceptance, not just matching results after fallback.
See the [integration tests](../../../tests/integration/predicateoptimization/README.md)
for the current coverage and its limits.

## Configuration and rollout

| Refreshable key | Current default | Effect on this implementation |
| --- | --- | --- |
| `proxy.enablePredicateOptimization` | `true` | Selects the Go attempt per predicate. False keeps mandatory normalization and placement checks. |
| `common.enabledOptimizeExpr` | `true` | Controls native expression optimization at compilation, not the Go attempt. Existing compiled expressions are not rebuilt. |

Defaults are defined in [paramtable](../../../pkg/util/paramtable/component_param.go)
and [milvus.yaml](../../../configs/milvus.yaml). Keep the native setting fixed
when comparing Go modes. Verify effective values per process; a configuration
store update alone does not prove native setter delivery.

After the safety gates pass, record the known-good image, configuration and
baseline results. In an isolated canary, explicitly set the Go key to false,
verify normalized execution, then enable it and repeat the same traffic.
Check the effective setting on every parser process and allow in-flight
requests to drain. Compare exact IDs, errors, mutation counts, search rankings,
planning CPU and allocations, plan sizes, tail latency and throughput. Include
large OR and IN lists as well as simplifiable filters. The rate-limited warning
`built-in predicate optimization failed; retaining original` does not identify
the stage, distinguish refusal from failure or measure an attempt rate.

## Rollback

- **Optional performance regression only:** stop expansion, set
  `proxy.enablePredicateOptimization: false` in the active configuration
  (nested under `proxy` in YAML), verify propagation and replay controls after
  in-flight parses finish. If the baseline does not recover, revert the release.
- **Wrong results, unsafe admission, unexpected writes or uncertain cause:**
  stop affected traffic, preserve evidence and restore the previously validated
  binaries and their matching configuration across affected roles. Verify
  versions, effective settings and baseline controls before resuming. The Go
  switch cannot restore legacy rewriting or undo mandatory changes. A binary
  rollback cannot recover deleted rows; reconcile writes and follow the
  deployment's data recovery procedure separately.
