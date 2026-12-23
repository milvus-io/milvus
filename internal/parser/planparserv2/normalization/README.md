# Native predicate normalization

`Normalize` prepares bound `planpb.Expr` trees without consulting optimization switches or importing the legacy rewriter or `predicate_opt`. It mutates native messages and can replace the root; callers must use the returned expression.

After binding templates and rejecting NaN inputs, the parser calls `Normalize` directly. It validates element-filter placement before optional typed optimization. Disabled, refused and failed attempts retain the normalized input.

## One traversal

The [walker](normalization.go) visits logical operands, sampling predicates, MATCH predicates, both element-filter branches, calls and arithmetic. It leaves reverse membership (`IsInField`), empty terms and unbound placeholders alone.

Membership expansion builds a balanced OR. The [equality constructor](normalization.go#L213) applies the same [empty-array check](normalization.go#L221) as a direct comparison, so the walker returns the expansion without visiting the generated tree. Only whole-array equality and inequality against an empty literal with `same_type=false` become length comparisons.

Inline `[]` and untyped SDK empty lists have `same_type=true` and remain direct comparisons. An empty JSON-data binding has `same_type=false`: [ArrayView](../../../core/src/common/Array.h#L833) rejects it even at length zero, while [ArrayValueView](../../../core/src/common/ArrayValue.h#L270) accepts equal zero lengths first. The length check avoids this disagreement without modifying the bound literal. It does not apply to JSON paths, subscripts or element-level references.

| Requirement | Owner | Regression coverage |
| --- | --- | --- |
| Visit each input branch and preserve metadata, balance and idempotence. | [Traversal](normalization.go) | [TestNormalizeTraversal and TestNormalizeNestedArrayExpansion](normalization_test.go) |
| Split mixed JSON by kind and expand array candidates to equality. | [Membership lowering](normalization.go#L59) | [TestNormalizeJSONMembership](json_term_test.go), [TestNormalizeWholeArrayMembership](array_test.go) |
| Handle incompatible empty literals in direct and generated comparisons. | [Array compatibility](normalization.go#L221) | [TestNormalizeArrayComparison](array_test.go), [binding tests](../fill_expression_value_test.go#L169) |
| Sort and deduplicate numeric scans, including timestamps, numeric struct elements and INT64 primary-key offset reads. SIMD tails and offset reads use binary search. Keep missing entries distinct from zero. | [Scan dispatch](normalization.go#L80) and [candidate preparation](normalization.go#L174) | [TestNormalizeNumericScanCandidates and TestNormalizeNilDistinctFromZero](membership_test.go), [native parity](../predicate_opt/native/parity_test.go) |
| Keep VARCHAR primary keys once in first-seen order. Simple deletes count supplied IDs. | [Key preparation](normalization.go#L202) | [TestSimpleDeleteRepeatedPrimaryKeys](../../../proxy/dml/task_delete_test.go#L1154) |
| Preserve order and duplicates in other strings, Booleans, JSON scalar buckets and array subscripts. | [Scan dispatch](normalization.go#L80) | [TestNormalizeMembershipByConsumer](membership_test.go), [TestOptionalMembershipPreparation](../predicate_builtin_rewrite_comparison_test.go#L511) |

An element-level struct field uses its scalar element type. A subscript such as `arr[0]` uses the array executor even when the selected element is numeric.

For example, `j["k"] IN [1, "a", [2]]` becomes `j["k"] IN [1] OR j["k"] IN ["a"] OR j["k"] == [2]`. Each scalar term has one value kind; only arrays require equality. `NOT IN` negates the entire disjunction. The [typed term rewriter](../predicate_opt/concrete_rewriter/term_normalization_rewriter.go) can simplify scalar singletons when the full predicate is supported. Disabled or failed optimization leaves the terms intact.

The [parser](../parser_visitor.go#L2061) encodes Boolean predicates as `AlwaysTrueExpr` or its negation during construction, before balancing can move a literal into a non-template subtree. Boolean call arguments remain scalar values. [Parser tests](../logical_chain_test.go#L196) check this contract after binding, before normalization.

Native execution supports NOT over equality. Normalization preserves that form;
only the [typed term rewriter](../predicate_opt/concrete_rewriter/term_normalization_rewriter.go)
may simplify it to `!=` when equivalent. This also applies to equalities created by membership lowering.

The [parser boundary](../plan_parser_v2.go#L261) runs this walk even on cache hits. [Serving tests](../predicate_builtin_rewrite_comparison_test.go#L404) cover switch capture, cache reuse and fallback to the normalized source. See the [typed schedule](../predicate_opt/orchestration/README.md) for optional rewrites.
