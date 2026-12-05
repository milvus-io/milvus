# MEP: Scalar Expression Execution and Internal Projection

- **Created:** 2026-11-30
- **Author(s):** @zhagnlu
- **Status:** Draft
- **Component:** QueryNode / Segcore / Parser
- **Related Issues:** Pending; link the feature issue before submitting the PR for review.
- **Released:** Not released

## Summary

Separate scalar expression compilation, query resource preparation, batch
evaluation, and data access. Reuse this execution foundation for scalar filters,
candidate filtering, and an internal Project operator that produces multiple
typed columns. Add structured alias binding so a later projection can reference
an earlier result without evaluating its producer again.

The implementation coexists with the legacy expression framework.
`queryNode.segcore.enableExprExecutionV2` enables the migrated filtering paths
and defaults to `false`. Explicit internal Project plans use the new evaluator
independently of this switch. This document describes the implemented internal
boundaries; it does not announce a public projection API or a default-on rollout.

## Motivation

Legacy expression execution combines calculation with segment access, index
selection, chunk cursors, and cached execution state. That coupling makes it
difficult to reuse a calculation over a different row selection or an upstream
computed column. A filtering bitmap is also insufficient to represent a numeric
or string projection, a nullable Boolean output, or several named results.

Ranked-search workloads need a foundation that can filter rows, read selected
columns, calculate intermediate values, and pass those values to later operators.
This change supplies the scalar execution and internal projection portion of
that flow. Aggregation, ranking policy, and distributed ordering need their own
semantics and integration work.

### Goals

- Keep compiled calculation structure separate from query resources and mutable
  batch state.
- Evaluate multiple typed outputs over explicit selections, preserving NULLs,
  row coordinates, and the lifetime of returned values.
- Share input reads and explicitly bound predicate results within execution.
- Support continuous ranges and sparse, reordered, or duplicate offsets through
  the same expression interface.
- Reuse intermediate Project outputs through stable result identities.
- Preserve the legacy route for unsupported filtering plans without hiding
  failures after a new execution route has been selected.

### Non-goals

- Public `output_fields` expressions, SQL-style `AS` parsing, new request proto
  fields, or SDK/REST projection support.
- General functions, CASE, aggregate expressions, or nested-value projection in
  the structured alias binder.
- Automatic common-subexpression elimination, cost-based materialization, or
  query-wide expression-plan caching.
- QueryNode/Proxy distributed ordering, merging, pagination, or workload-specific
  phrase counting and score accumulation.
- Removing the legacy evaluator or claiming universal performance improvement.

## Public Interfaces

### Execution switch

```yaml
queryNode:
  segcore:
    enableExprExecutionV2: false
```

| Property | Behavior |
| --- | --- |
| Default | `false`; eligible existing filtering operators use legacy execution. |
| Enabled paths | Supported FilterBits execution and CandidateFilter consumers, including iterative filtering and Boost predicate evaluation. |
| Unsupported plans | Select legacy filtering during capability/plan preparation. |
| Reload | Not refreshable; restart QueryNode/StreamingNode after changing the service setting. |
| Internal override | `QueryConfig::kEnableExprExecutionV2` uses `expression.enable_expr_execution_v2`; this is not a new public request parameter. |
| Internal Project | An explicitly constructed Project plan uses the new evaluator regardless of the filtering switch. |

The Go initialization path forwards the setting through
`SetDefaultExprExecutionV2Enabled`. A query configuration captures the default so
its execution mode remains stable for that query. The existing expression batch
size controls batched execution; no separate Project batch-size setting is added.

### Internal interfaces

`ParseScalarExpr` is a Go parser entry for supported scalar values and predicates.
`ParseExpr` remains BOOL-only for filtering. The scalar entry does not accept an
AS list or expose projection through public query requests.

At the C++ boundary, `BindProjection` accepts named input fields and an ordered
list of `NamedProjection` items. `MakeProjectionPlan` lowers the bound result to
internal scan and data-batch Project nodes. These are structured interfaces, not
a new SQL parser. Lower-level Project nodes can evaluate supported compiled
predicates as Boolean columns; the named binder currently accepts field/name
references, supported scalar literals, and numeric `+`, `-`, `*`, and `/`.

No persisted data/index format, public result protocol, or dedicated public
metrics API is introduced. The new FilterBits route uses the existing scalar
latency metric. It does not use the legacy whole-filter result cache; workload
comparisons must account for that difference.

## Design Details

### Responsibilities and lifetimes

| Layer | Main objects | Responsibility and state |
| --- | --- | --- |
| Logical expressions and binding | `TypedExpr`, `ProjectionBinding`, `ResultColumnId` | Describe computation, resolve names, and validate dependencies and result metadata. |
| Compilation | `ExprCompiler`, `CompiledExprPlan`, `InputLayout` | Record expression roots, input requirements, predicate alternatives, and evaluation properties. No query resource or batch cursor belongs here. |
| Query preparation | `ExecutionPreparer`, `PreparedExecution` | Select predicate routes and bind the resources and factories required by this query. |
| Batch execution | `ExecutionBatch`, `BatchInput`, `InputSlot`, `PredicateBatch` | Track available values, validity, computed coverage, and predicate results for a batch. |
| Calculation | `scalar::Expr`, `scalar::ExprSet`, scalar kernels | Compute typed results for selected batch positions through an evaluation context. |
| Access | `ReadBatchBinding`, `ScanNode`, `PositionNode`, column/index readers | Map batch positions to source rows and access growing/sealed data or indexes. |
| Operators | `FilterBitsExecution`, `CandidateFilter`, `PhyScalarProjectScanNode`, `PhyScalarProjectNode` | Produce filter masks or typed data batches and integrate with the execution driver. |

Compilation records alternative index queries but does not open query resources.
Preparation chooses a route and establishes source ownership. Payload access is
requested through bound sources during execution. A compiled plan can be prepared
for separate queries; that property does not make prepared readers or mutable
batch workspaces safe for concurrent use.

The existing index lifecycle remains in place: an `IIndex` owns a version and
creates a request reader. The scalar execution adapters consume those readers;
they do not introduce a second index-loading or cache-management subsystem.

### Row coordinates, coverage, and NULLs

`ReadBatchBinding` is either a contiguous source range or an owned offset mapping.
Expressions work in batch coordinates, while readers and index results may use
segment coordinates. An offset batch such as `[7, 2, 7]` has three output positions;
both references to source row 7 must remain present and in order.

`SelectionView` specifies which batch positions an expression must define. A
result carries its logical type, immutable value representation, and two distinct
properties:

- **Defined rows:** positions whose result is available. An unrequested position
  is not implicitly a computed NULL.
- **Validity:** which defined positions contain a non-NULL value.

An empty selection does not invoke the expression implementation or load payloads.
`BatchInput` fills missing requested coverage and reuses previously obtained
values. A validity-only read can avoid loading values when the backend supports
it. Source geometry, type, and coverage are checked before publication.

BOOL expressions preserve TRUE, FALSE, and UNKNOWN. Filter consumers keep TRUE
only, folding UNKNOWN into exclusion. Project preserves nullable BOOL values as
data instead of treating every Boolean vector as a filter mask. Row-level NULLs
on upstream data batches propagate to projected children.

### Predicate route selection

Preparation selects one of three routes for a compiled predicate:

| Route | Execution |
| --- | --- |
| `Raw` | Read required values or validity and evaluate the scalar expression. |
| `ExactIndex` | Use a reader result that supplies the predicate semantics required by the consumer. |
| `Refine` | Combine candidate/proof information with exact raw evaluation of unresolved rows. |

Index completeness is explicit. A TRUE-only result is not automatically a full
three-valued Boolean value, and absence from a candidate bitmap alone does not
establish FALSE rather than NULL. Refinement retains proven FALSE and NULL rows,
evaluates unresolved selected rows, and checks that the candidate source did not
omit a row found TRUE by exact evaluation.

`IndexNode` retains a successfully validated query result for reuse within its
prepared execution. `PredicateBatch` maps that result into batch coordinates.
This is query-local reuse, not admission into the legacy global expression cache.
Eligible index-only plans can execute over the whole segment; plans requiring
raw inputs or an explicitly batch-only backend retain bounded batch execution.

Unsupported compilation or unavailable required capabilities can decline the new
filter route during preparation. A read failure, cancellation, invalid index
result, or evaluation exception after route selection propagates to the caller.
There is no catch-all retry through the legacy evaluator. Explicit internal
Project plans reject unsupported expressions instead of silently substituting a
legacy projection implementation.

### Reader ownership and failure boundaries

`ColumnReader::ReadRange` and `Take` describe finite, independently positioned
requests. `ScanNode` uses the range interface; `PositionNode` uses offsets.
`ColumnReaderAdapter`, growing readers, and index-backed value readers hide
backend-specific chunk and storage representations.

Bound readers retain the source generation needed by deferred reads. Returned
views must retain their backing owner, or copy data when a backend cannot safely
lend it. Published results can outlive a reader cursor or a reusable execution
workspace. Rebinding a workspace cannot mutate an already returned view.

The query's `OpContext` is borrowed for synchronous execution and must outlive its
reader operations. Cancellation checkpoints are forwarded through `ReadContext`
and evaluation. Input coverage and cached index results are published only after
successful reads and validation. A failed reusable workspace is not silently
reused as if the failed batch had completed. FilterBits publishes its exclusion
bitmap and completion state only after every batch succeeds. A later Project
failure aborts the driver request; this design does not promise resumable scan
operator retries or client-visible partial query results.

### Project scan and output batches

The internal scan path consumes a row-level exclusion bitmap downstream of MVCC
processing. It traverses eligible offsets in the segment's primary-key traversal
order and returns bounded batches. Growing traversal preserves the existing
latest-visible-offset behavior for duplicate primary keys.

An already consecutive offset batch uses a range read; other batches use Take
without changing their order. The iterator avoids first materializing every
matching row into one offset vector. The exclusion bitmap and any retained
whole-segment index results can still scale with segment size, so bounded output
batches are not a guarantee of constant total query memory.

`ScalarProject::Eval` evaluates several roots over the same execution batch and
returns a typed `RowVector`. Upstream Project consumes typed data columns through
explicit bindings; an absent result binding must not fall back to a same-numbered
collection field. Adapters materialize representations for legacy consumers when
necessary. Empty output retains its logical schema. Named alias lowering uses
scalar input columns; it does not add nested-value output support.

### Alias identity and intermediate-result reuse

Collection `FieldId` identifies stored data. `ResultColumnId` identifies a bound
input or computed result within the projection plan. Display names are not the
execution identity. Binding records type, nullability, visibility, and storage
provenance where applicable.

Names resolve against declared inputs and preceding items. Binding rejects
unknown names, forward/self references, duplicate aliases, reserved alias names,
and collisions with input names, except an unchanged same-name passthrough.
Directly constructed bound plans are validated again when lowered.

For example, the following notation describes a structured plan; it is not
accepted public query syntax:

```text
a + 1        AS adjusted
adjusted * 2 AS score
adjusted + 3 AS extra
```

The scan reads `a`. One Project stage produces `adjusted`. The next stage produces
`score` and `extra` together, both referencing the already computed `adjusted`
column. A final projection selects visible outputs and assigns display names.
Adjacent independent items share a stage; a dependency on an item produced by
the current stage starts another stage.

This avoids recomputing an explicitly named producer. It does not detect arbitrary
equivalent expression trees. The current lowering carries intermediate columns
through later stages; general liveness-based column pruning and cost-based
materialization remain future optimizations. A hidden result may still be needed
and evaluated by later items; hiding a name is not an instruction to skip its
calculation.

### Arithmetic and evaluation order

Internal numeric value arithmetic promotes integer operands to INT64 and uses
DOUBLE when floating operands are involved. Integer add, subtract, and multiply
use the low 64 bits through unsigned arithmetic, avoiding signed-overflow undefined
behavior and matching the intended SIMD wrap behavior. The shared bitset scalar
tails use the same rule, which also affects callers outside the opt-in route.

The value-arithmetic implementation checks zero division and unrepresentable
integer division when the operation is evaluated. Kernels must not evaluate
unrequested or NULL payloads merely to fill a dense vector. Logical short-circuit
and reorder properties constrain when potentially throwing expressions may run;
this is not a general guarantee that every invalid expression is accepted during
compilation or binding.

## Compatibility, Deprecation, and Migration Plan

The filtering switch is disabled by default. Enabling it can change execution
cost and cache usage, but supported predicates are intended to preserve existing
query semantics. Unsupported preparation keeps the legacy filtering route.
Correctness and failure tests must cover both switch values.

TTL behavior comes from the logical query schema, not the sealed physical field
layout. Existing MVCC/delete processing remains responsible for visibility. The
Project scan consumes its resulting exclusion bitmap and does not replace that
processing with an independent visibility implementation.

There is no data migration, index rebuild, or persisted-schema change for this
feature. To roll back the opt-in filtering route, set
`enableExprExecutionV2: false` and restart the affected nodes. That setting does
not disable explicitly constructed internal Project plans. Public exposure of
Project will need its own capability and mixed-version compatibility design.

No old expression API is removed. Default-on rollout, legacy removal, and
distributed/public projection integration are separate changes. They require
broader correctness, failure, cache-behavior, and performance evidence than the
targeted validation recorded below.

## Test Plan

Tests should establish semantic parity and failure behavior, not only successful
compilation. The implementation contains the following coverage areas:

| Area | Representative suites and checks |
| --- | --- |
| Compilation and binding | `ExprCompilerTest`, `ProjectionBindingTest`: types, invalid references, result identities, stage grouping, and producer evaluation counts. |
| Batch and vector contracts | `BatchInputTest`, `ScalarExprTest`, `VectorAccessTest`: partial coverage, validity-only requests, duplicates, ownership, and reset behavior. |
| Predicates and physical selection | `PredicateTest`, `PhysicalPlanTest`, `PointReaderTest`: exact/raw/refine routes, candidate proofs, NULL semantics, and index-result reuse. |
| Readers and failures | `ColumnReaderAdapterTest`: multi-cell reads, malformed results, retained values, cancellation, and failure/retry under CurrentCell and Batch pin policies. |
| Operators and projection | `FilterBitsOperatorTest`, `CandidateTypedIndexTest`, `JsonCandidateTest`, `ScalarProjectScanTest`, `ScalarProjectTest`: visibility, sparse batches, empty outputs, upstream bindings, and driver failure handling. |
| Parser and configuration | Go parser and paramtable tests: scalar parsing, BOOL filter restriction, templates, default-off mode, and configuration naming. |
| Performance | Projection timing/memory benchmark and scalar execution harness: selectivity, batch size, data types, NULL density, raw/index/stats routes, and alias reuse. |

### Recorded validation

The final implementation and fixture fixes were validated by a Milvus Dev CLI
cloud C++ task on 2026-11-27: **222 tests passed, one opt-in projection timing
benchmark was skipped, and no selected tests failed**. The tested tree is the
code tree retained by the subsequent squash; adding this document changes no
executable source.

Task: `cpp-ut-local-lu-zhang-head-0c7949c-ed6d36f99b65bc58-u59677`.

The selected GTest filter was:

```text
*ColumnReaderAdapterTest*:*Project*:*CandidateFilter*:*FilterBitsOperator*:*ScalarExecutionPerformanceTest.CorrectnessAndRouting*:*PointReaderTest*:*PhysicalPlanTest*:*ScalarIndexReaderTest*
```

The four raw/mixed/index/stats correctness cases passed. The skipped case was
`ScalarProjectionBenchmarkTest.TimingAndMemoryMatrix`, which requires explicit
selection. This run does not establish final-revision performance parity or
complete coverage of the framework. Earlier post-merge production-image and
targeted Go validation succeeded before the execution-switch rename; Go tests
were not rerun after that rename. These are Dev CLI cloud results, not local
tests or PR Jenkins results. No cluster E2E result is claimed.

### Remaining validation

Before broader rollout, run the complete relevant predicate, compiler, batch,
complex-expression, candidate-index, and snapshot suites, and rerun the affected Go tests on the
final configuration names. Select actual GTest suite names: for example,
`CandidateTypedIndexTest` and `JsonCandidateTest` are declared in
`CandidateFilterTest.cpp`, so the recorded `*CandidateFilter*` pattern does not
select those suites. Include failure paths such as later-cell I/O errors,
cancellation before publication, wrong-domain index results, and selected versus
unselected arithmetic errors. Compare the new and legacy paths with identical
data and configuration, accounting for expression-cache differences; include
sparse selections and retained-memory measurements. Public and distributed
integration will require additional E2E tests when those interfaces are added.

## Rejected Alternatives

| Alternative | Reason for this design |
| --- | --- |
| Extend segment-bound legacy expressions to own projection state | Retains the coupling between computation, cursor advancement, resource ownership, and batch coverage. |
| Expand every alias into a copy of its producer expression | Duplicates computation and makes explicit intermediate-result reuse impossible to verify. |
| Use collection FieldIds or output names for computed results | Conflates storage identity with result identity and permits accidental storage fallback or name collisions. |
| Treat every index bitmap as an exact Boolean result | Loses candidate completeness and FALSE/NULL distinctions needed by projection and logical expressions. |
| Catch runtime failures and retry through legacy execution | Hides real read/cancellation failures and can change observable execution semantics after partial work. |
| Add automatic CSE and a public projection protocol in the same change | Introduces separate optimization, compatibility, and distributed-result contracts before the execution foundation is validated. |

## References

- [Contribution and design-document requirements](../../../CONTRIBUTING.md#design-documents).
- [Expression result cache](20260602-expression-result-cache.md).
- [Index lifecycle and reader contracts](../../../internal/core/src/index/contracts/README.md).
- [Segment index inventory and binding](../../../internal/core/src/segcore/indexing/README.md).
- [Compiled plan](../../../internal/core/src/exec/plan/CompiledExprPlan.h) and
  [execution preparation](../../../internal/core/src/exec/plan/ExecutionPreparer.cpp).
- [Batch inputs](../../../internal/core/src/exec/input/BatchInput.h) and
  [scalar expression interface](../../../internal/core/src/exec/expression/ScalarExpr.h).
- [Reader interface](../../../internal/core/src/segcore/reader/ColumnReader.h) and
  [predicate refinement](../../../internal/core/src/exec/predicate/RefineNode.cpp).
- [Project operators](../../../internal/core/src/exec/operator/ScalarProjectNode.cpp),
  [alias binding](../../../internal/core/src/exec/plan/ProjectionBinding.cpp), and
  [internal scalar parser](../../../internal/parser/planparserv2/scalar_parser.go).
- [Performance harness and methodology](../../../internal/core/unittest/scalar_execution_perf.md).

The related feature issue is still required in this document and the PR body;
no unrelated issue is used as a placeholder. The PR should link this document as
`design doc: docs/design-docs/design_docs/20261130-scalar-expression-execution-and-projection.md`.
