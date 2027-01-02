# Predicate rewrite schedule

The [parser](../../plan_parser_v2.go) binds template values, checks membership
budgets and NaNs, runs [mandatory normalization](../../normalization/README.md)
and validates element-filter placement. The resulting predicate is executable
without the optimizer. Errors in these steps are parser errors, not reasons to
fall back.

For each nonblank bound predicate, the parser uses the value of
`proxy.enablePredicateOptimization` captured for that parse, including on cache
hits. `common.enabledOptimizeExpr` independently controls native expression
optimization. Blank predicates and `ParseExprTemplate` bypass the typed schedule.

## Entry points and ownership

- [Optimize](rewrite.go) imports the normalized predicate, checks the typed
  tree, runs the schedule, exports a native predicate and validates it.
- [RoundTrip](roundtrip.go) follows the same path without running rewrite
  passes. It isolates translation and export from rewriting.
- [Apply](integration.go) is the parser's fallback boundary. An error at any
  stage or a nil candidate returns the exact normalized source pointer. No
  partial candidate escapes. This does not recover panics.

The source must be stable and acyclic. The translator runs [type inference](../type_analysis/README.md)
once per import. The validator and caller must treat the candidate as immutable:
it can share submessages with the source and between occurrences.

## Rewrite order

Each row in [rewriteRules](rewrite.go) runs once, in order.

| Pass | Purpose |
| --- | --- |
| 1. Term normalization | Deduplicate after field conversion, lower eligible singletons, simplify Boolean domains and safe negated equalities. |
| 2. Logical flattening | Flatten nested chains of the same logical operator. |
| 3. Scoped contextual rewriting | Use facts only where their guards and scope apply. |
| 4. Boolean cleanup | Simplify Boolean expressions when removing operands is safe. |
| 5. Common factoring | Absorb redundant groups and extract shared factors. |
| 6. Scalar domain merge | Combine same-column constraints, including residuals from factoring. |
| 7. Boolean cleanup | Simplify constants introduced by domain merging. |
| 8. Array containment normalization | Simplify individual containment predicates. |
| 9. Array containment grouping | Combine compatible positive calls under AND or OR and negated exclusions under AND. |

For example, factoring `(F AND x = 1) OR (F AND x = 2)` exposes
`x = 1 OR x = 2`, which domain merge can replace with `x IN [1, 2]`.
If another branch already contains that IN predicate, the new common factor
is not extracted in this attempt. The schedule does not iterate to a fixed point.

## Rewrite contracts

- **Types and truth values.** Input sanity checks arity and operand compatibility.
  Replacements must preserve the complete type and three-valued semantics, not
  just the rows selected by a filter. An empty interval can become FALSE for a
  non-nullable column, but a missing array element must still yield UNKNOWN
  under NOT. A rule that declines a local rewrite can retain rewritten children.
- **Precision.** FLOAT comparisons and membership use float32 precision.
  Distinct bounds can coincide after narrowing: for an ARRAY<FLOAT> element,
  `0.99999999 < a[0] < 1.00000001` becomes `1 < a[0] < 1`.
  [Range analysis](../analysis/value_set/ranges/float_range.go) uses the
  declared width to find neighbors. Timestamptz uses a distinct domain of
  signed Unix microseconds, not an implicit cast to Int64.
- **Opaque expressions.** A preserved leaf can coexist with rewritten siblings.
  For example, direct whole-array comparisons against a typed empty array stay
  native. Omission safety is a separate decision: an exposed random sampling
  node blocks omission. The [omission check](../analysis/boolean_cleanup/boolean_cleanup_analyzer.go)
  examines opaque roots without traversing sealed payloads or evaluating calls.
- **Bound templates.** Factoring, deduplication and domain merging compare
  bound literal values, not template names. Reconstruction can consume names:
  `x IN [1,2,3] AND x NOT IN {excluded}` with `excluded = [2,5]` can become
  `x IN [1,3]`. The result is not a reusable unbound template.

## Verification

[Schedule tests](rewrite_test.go) check ordering and failure paths.
[Public API tests](tests/) cover round trips, residual simplification and
validation. The [parser tests](../tests/pipeline_acceptance_test.go) check
which tree the caller actually receives.

From the repository root:

```sh
go test -tags dynamic,test -gcflags="all=-N -l" -count=1 ./internal/parser/planparserv2/predicate_opt/orchestration/...
```
