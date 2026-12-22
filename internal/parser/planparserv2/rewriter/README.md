## Expression Rewriter (planparserv2/rewriter)

This module performs rule-based logical rewrites on parsed `planpb.Expr` trees right after template value filling and before planning/execution.

### Entry
- `RewriteExpr(*planpb.Expr) *planpb.Expr` (in `entry.go`)
  - Recursively visits the expression tree and applies a set of composable, side-effect-free rewrite rules.
  - Uses global configuration from `paramtable.Get().CommonCfg.EnabledOptimizeExpr`
- `RewriteExprWithConfig(*planpb.Expr, bool) *planpb.Expr` (in `entry.go`)
  - Same as `RewriteExpr` but allows custom configuration for testing or special cases.

### Configuration

The rewriter can be configured via the following parameter (refreshable at runtime):

| Parameter | Default | Description |
|-----------|---------|-------------|
| `common.enabledOptimizeExpr` | `true` | Enable query expression optimization including ARRAY contains merge, range simplification, IN/NOT IN merge, TEXT_MATCH merge, and all other optimizations |

**IMPORTANT**: IN/NOT IN value list sorting and deduplication **always** runs regardless of this configuration setting, because the execution engine depends on sorted value lists.

### Implemented Rules

1) IN / NOT IN normalization and merges (`term_in.go`)
- OR-equals to IN (same column):
  - `a == v1 OR a == v2 ...` → `a IN (v1, v2, ...)`
  - Numeric columns only merge when count > threshold (default 150); others when count > 1.
- AND-not-equals to NOT IN (same column):
  - `a != v1 AND a != v2 ...` → `NOT (a IN (v1, v2, ...))`
  - Same thresholds as above.
- IN vs Equal redundancy elimination (same column):
  - AND: `(a ∈ S) AND (a = v)`:
    - if `v ∈ S` → `a = v`
    - if `v ∉ S` → contradiction → constant `false`
  - OR:  `(a ∈ S) OR (a = v)` → `a ∈ (S ∪ {v})` (always union)
- IN with IN union:
  - OR: `(a ∈ S1) OR (a ∈ S2)` → `a ∈ (S1 ∪ S2)` with sorting/dedup
  - AND: `(a ∈ S1) AND (a ∈ S2)` → `a ∈ (S1 ∩ S2)`; empty intersection → constant `false`
- On an ordinary integer column, `IN A AND NOT IN B` → `IN (A \ B)`, including a singleton inclusion represented by `==`.
- `NOT IN A AND NOT IN B` unions the exclusion lists and can absorb same-column `!=`.
- `IN A OR NOT IN B` → `NOT IN (B \ A)`, including a singleton inclusion represented by `==`. `NOT IN A OR NOT IN B` intersects the exclusion lists.
- Sort and deduplicate `IN` / `NOT IN` value lists (supported types: bool, int64, float64, string).

2) TEXT_MATCH OR merge (`text_match.go`)
- Merge ORs of `TEXT_MATCH(field, "literal")` on the same column (no options):
  - Concatenate literals with a single space in the order they appear; no tokenization, deduplication, or sorting is performed.
  - Example: `TEXT_MATCH(f, "A C") OR TEXT_MATCH(f, "B D")` → `TEXT_MATCH(f, "A C B D")`
- If any `TEXT_MATCH` in the group has options (e.g., `minimum_should_match`), this optimization is skipped for that group.

3) ARRAY contains merge (`array_contains.go`)
- OR on the same physical ARRAY column:
  - `array_contains(a, x) OR array_contains(a, y)` → `array_contains_any(a, [x, y])`
  - Existing `array_contains_any` nodes are absorbed, so arbitrarily long and nested OR chains close into one node.
- AND on the same physical ARRAY column:
  - `array_contains(a, x) AND array_contains(a, y)` → `array_contains_all(a, [x, y])`
  - Existing `array_contains_all` nodes are absorbed, so arbitrarily long and nested AND chains close into one node.
- At least two compatible source nodes are required. Values retain first-encounter order, duplicates are removed without sorting, and the merged node is emitted at the group's first position.
- The rule is keyed by `ColumnInfo`, including nested path and element-level identity. Different fields and the opposite Any/All operator remain separate.
- Only `ColumnInfo.DataType == Array` participates. JSON columns remain unchanged even though ARRAY and JSON predicates share `JSONContainsExpr` and either function spelling may be used on an ARRAY column.
- Nil, array-valued, unknown, and NaN elements are excluded from merging. `ElementsSameType` is recomputed and consumed template metadata is cleared on the merged node.

4) Range predicate simplification (`range.go`)
- AND tighten (same column):
  - Lower bounds: `a > 10 AND a > 20` → `a > 20` (pick strongest lower)
  - Upper bounds: `a < 50 AND a < 60` → `a < 50` (pick strongest upper)
  - Mixed lower and upper: `a > 10 AND a < 50` → `10 < a < 50` (BinaryRangeExpr)
  - Inclusion respected (>, >=, <, <=). On ties, exclusive is considered stronger than inclusive for tightening.
- OR weaken (same column, same direction):
  - Lower bounds: `a > 10 OR a > 20` → `a > 10` (pick weakest lower)
  - Upper bounds: `a < 10 OR a < 20` → `a < 20` (pick weakest upper)
  - Inclusion respected, preferring inclusive for weakening in ties.
- Mixed-direction OR (lower vs upper) is not merged.
- Equivalent-bound collapses (same column, same value):
  - AND: `a ≥ x AND a > x` → `a > x`; `a ≤ y AND a < y` → `a < y`
  - OR:  `a ≥ x OR a > x` → `a ≥ x`; `a ≤ y OR a < y` → `a ≤ y`
  - Symmetric dedup: `a > 10 AND a ≥ 10` → `a > 10`; `a < 5 OR a ≤ 5` → `a ≤ 5`
- IN ∩ range filtering:
  - AND: `(a ∈ {…}) AND (range)` → keep only values in the set that satisfy the range
    - e.g., `{1,3,5} AND a > 3` → `{5}`
- Supported columns for range optimization:
  - Scalar: Int8/Int16/Int32/Int64, Float/Double, VarChar
  - Array element access: when indexing an element (e.g., `ArrayInt[0]`), the element type above applies
  - JSON/dynamic fields with nested paths (e.g., `JSONField["price"]`, `$meta["age"]`) are range-optimized
    - Type determined from literal value (int, float, string)
    - Numeric types (int and float) are compatible and normalized to Double for merging
    - Different type categories are not merged (e.g., `json["a"] > 10` and `json["a"] > "hello"` remain separate)
    - Bool literals are not optimized (no meaningful ranges)
- Literal compatibility:
  - Integer columns require integer literals (e.g., `Int64Field > 10`)
  - Float/Double columns accept both integer and float literals (e.g., `FloatField > 10` or `> 10.5`)
- Column identity:
  - Merges only happen within the same `ColumnInfo` (including nested path and element index). For example, `ArrayInt[0]` and `ArrayInt[1]` are different columns and are not merged with each other.
- BinaryRangeExpr merging:
  - AND: Merge multiple `BinaryRangeExpr` nodes on the same column to compute intersection (max lower, min upper)
    - `(10 < x < 50) AND (20 < x < 40)` → `(20 < x < 40)`
    - Empty intersection → constant `false`
  - AND with UnaryRangeExpr: Update appropriate bound of `BinaryRangeExpr`
    - `(10 < x < 50) AND (x > 30)` → `(30 < x < 50)`
  - AND with equality on an ordinary integer column: treat `x == v` as the closed interval `[v, v]` and keep the original equality when the intersection is nonempty. An empty intersection can fold to `false` only when the column is non-nullable.
  - OR with equality on an ordinary integer column: union `[v, v]` with a containing or adjacent range, including a one-sided range. For example, `x == 7 OR x > 7` becomes `x >= 7`, and `x == 7 OR (8 <= x <= 10)` becomes `7 <= x <= 10`.
  - OR: Merge overlapping or adjacent `BinaryRangeExpr` nodes into wider interval
    - `(10 < x < 25) OR (20 < x < 40)` → `(10 < x < 40)` (overlapping)
    - `(10 < x <= 20) OR (20 <= x < 30)` → `(10 < x < 30)` (adjacent with inclusive)
    - Disjoint intervals remain separate: `(10 < x < 20) OR (30 < x < 40)` → remains as OR
  - Inclusivity handling: AND prefers exclusive on equal bounds (stronger), OR prefers inclusive (weaker)

### Operand Order
- Every rule keeps the written order of an AND/OR chain. Operands that a rule does not merge keep their relative positions, a merged result takes the position of the first operand it replaces, and a chain where nothing merges comes out in its input order. Same-column groups are collected in maps, but the output position depends only on operand indices (`applyOperandMerges` in `util.go`), so the plan is deterministic.
- Segcore cost-reorders the conjunct at the root of a filter and the AND/OR conjuncts nested directly in it (`ReorderConjunctExpr` does not recurse through NOT). Any other conjunct, for example one under NOT, runs its operands in plan order, and each operand receives the candidate rows left by the operands before it. Moving an expensive operand such as `MATCH_*` ahead of a cheap one would make it run without that candidate mask.
- The order affects only cost: AND/OR are commutative in Kleene logic, so the result is the same in any order.

### General Notes
- All merges require operands to target the same column (same `ColumnInfo`, including nested path/element type).
- Rewrite runs after template value filling; template placeholders do not appear here.
- Each `MatchExpr` rewrites same-element OR equalities to IN and tightens AND bounds. Both MATCH and ELEMENT_FILTER can fold conflicting equalities or empty intervals at the element predicate root to FALSE because only TRUE contributes a hit. ELEMENT_FILTER keeps its document predicate and returns the positions of matching elements. The quantifier retains parent validity and empty-array semantics. Both operators accept explicit TRUE and FALSE predicates. Queries using those literals require QueryNodes that support element-sized constant predicates.
- Sorting/dedup for IN/NOT IN is deterministic; duplicates are removed post-sort.
- Numeric-threshold for OR→IN / AND≠→NOT IN is defined in `util.go` (`defaultConvertOrToInNumericLimit`, default 150).
- Nullable fields keep contradiction/tautology predicates instead of folding to valid `true`/`false`, because NULL must remain unknown under outer logical operators such as `NOT`. Fixed JSON/array paths also avoid domain-wide folds that assume every path/index exists.

### Pass Ordering (current)
- OR branch:
  1. Merge connected integer equality and range predicates before a nested OR can turn its equalities into IN. Otherwise use the existing bottom-up traversal.
  2. ARRAY `Contains` / `ContainsAny` → `ContainsAny`
  3. OR `==` → IN
  4. TEXT_MATCH merge (no options; currently disabled)
  5. Range weaken (same-direction bounds)
  6. BinaryRangeExpr merge (overlapping/adjacent intervals)
  7. IN ∪ IN union
  8. IN and NOT IN simplification
  9. IN vs Equal redundancy elimination
  10. Fold back to BinaryExpr
- AND branch:
  1. Flatten
  2. ARRAY `Contains` / `ContainsAll` → `ContainsAll`
  3. Range tighten / interval construction
  4. BinaryRangeExpr merge (intersection, also with UnaryRangeExpr)
  5. IN ∪ IN intersection (if any)
  6. IN with `!=` filtering
  7. IN ∩ range filtering
  8. IN vs Equal redundancy elimination
  9. AND `!=` → NOT IN
  10. Fold back to BinaryExpr

Each construction of IN will be normalized (sorted and deduplicated). TEXT_MATCH OR merge concatenates literals with a single space; no tokenization, deduplication, or sorting is performed.

### File Structure
- `entry.go`      — rewrite entry and visitor orchestration
- `util.go`       — shared helpers (column keying, value classification, sorting/dedup, constructors)
- `array_contains.go` — physical ARRAY contains Any/All merges
- `term_in.go`    — IN/NOT IN normalization and conversions
- `text_match.go` — TEXT_MATCH OR merge (no options)
- `range.go`      — range tightening/weakening and interval construction

### Future Extensions
- More IN-range algebra (e.g., `IN` vs exact equality propagation across subtrees).
- Merging phrase_match or other string ops with clearly-defined token rules.
- More algebraic simplifications around equality and null checks:
  - Extend equality contradiction detection beyond ordinary integer columns.
  - Tautology detection: `(a > 10) OR (a <= 10)` → `true` (for non-NULL values)
  - Absorption laws: `(a > 10) OR ((a > 10) AND (b > 20))` → `a > 10`
- Advanced BinaryRangeExpr merging:
  - OR with 3+ intervals: Currently limited to 2 intervals. Full interval merging algorithm needed for `(10 < x < 20) OR (15 < x < 25) OR (22 < x < 30)` → `(10 < x < 30)`.
  - OR with unbounded + bounded: Currently skipped. Could optimize `(x > 10) OR (5 < x < 15)` → `x > 5`.
