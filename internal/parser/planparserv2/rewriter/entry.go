package rewriter

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func RewriteExpr(e *planpb.Expr) *planpb.Expr {
	optimizeEnabled := paramtable.Get().CommonCfg.EnabledOptimizeExpr.GetAsBool()
	return RewriteExprWithConfig(e, optimizeEnabled)
}

func RewriteExprWithConfig(e *planpb.Expr, optimizeEnabled bool) *planpb.Expr {
	if e == nil {
		return nil
	}
	e = normalizeTermExprs(e)
	e = normalizeEmptyArrayComparisons(e)
	v := &visitor{optimizeEnabled: optimizeEnabled}
	res := v.visitExpr(e)
	if out, ok := res.(*planpb.Expr); ok && out != nil {
		return out
	}
	return e
}

type visitor struct {
	optimizeEnabled bool
}

func (v *visitor) visitExpr(expr *planpb.Expr) interface{} {
	switch real := expr.GetExpr().(type) {
	case *planpb.Expr_BinaryExpr:
		return v.visitBinaryExpr(real.BinaryExpr)
	case *planpb.Expr_UnaryExpr:
		return v.visitUnaryExpr(real.UnaryExpr)
	case *planpb.Expr_TermExpr:
		return v.visitTermExpr(real.TermExpr)
	case *planpb.Expr_ValueExpr:
		return v.visitValueExpr(real.ValueExpr, expr)
	case *planpb.Expr_RandomSampleExpr:
		real.RandomSampleExpr.Predicate = v.visitExpr(real.RandomSampleExpr.GetPredicate()).(*planpb.Expr)
		return expr
	case *planpb.Expr_MatchExpr:
		if v.optimizeEnabled {
			m := real.MatchExpr
			// Keep MATCH_ANY(arr, FALSE). Both [] and [NULL] have zero hits,
			// but a NULL array yields UNKNOWN. Folding the whole MATCH to FALSE
			// would make NOT MATCH_ANY select NULL arrays. MATCH_ALL also needs
			// the array length: with zero hits, only an empty array matches.
			m.Predicate = v.rewriteMatchPredicate(m.GetPredicate(), true)
		}
		return expr
	case *planpb.Expr_ElementFilterExpr:
		ef := real.ElementFilterExpr
		ef.Predicate = v.visitExpr(ef.GetPredicate()).(*planpb.Expr)
		ef.ElementExpr = v.visitExpr(ef.GetElementExpr()).(*planpb.Expr)
		// Keep the usual element_filter rewrites (including IN and text rules).
		// Only at the root may a contradiction on a nullable element become
		// FALSE: the filter selects definite TRUE hits, just like MATCH.
		b := ef.ElementExpr.GetBinaryExpr()
		if v.optimizeEnabled && b != nil && b.GetOp() == planpb.BinaryExpr_LogicalAnd {
			ef.ElementExpr = v.mergeElementComparisons(b.GetOp(), flattenLogicalExpr(b), true)
		}
		return expr
	// no optimization for other types
	default:
		return expr
	}
}

func (v *visitor) visitBinaryExpr(expr *planpb.BinaryExpr) interface{} {
	if v.optimizeEnabled && expr.GetOp() == planpb.BinaryExpr_LogicalOr {
		return v.visitOrExpr(expr)
	}
	left := v.visitExpr(expr.GetLeft()).(*planpb.Expr)
	right := v.visitExpr(expr.GetRight()).(*planpb.Expr)
	if !v.optimizeEnabled {
		return &planpb.Expr{
			Expr: &planpb.Expr_BinaryExpr{
				BinaryExpr: &planpb.BinaryExpr{
					Left:  left,
					Right: right,
					Op:    expr.GetOp(),
				},
			},
		}
	}
	switch expr.GetOp() {
	case planpb.BinaryExpr_LogicalAnd:
		return v.mergeAnd(left, right)
	default:
		return &planpb.Expr{
			Expr: &planpb.Expr_BinaryExpr{
				BinaryExpr: &planpb.BinaryExpr{
					Left:  left,
					Right: right,
					Op:    expr.GetOp(),
				},
			},
		}
	}
}

func (v *visitor) visitOrExpr(expr *planpb.BinaryExpr) *planpb.Expr {
	parts := flattenOr(expr.GetLeft(), expr.GetRight())
	for i, part := range parts {
		parts[i] = v.visitExpr(part).(*planpb.Expr)
	}
	// See equality points before a lower OR node converts them to an IN list.
	if combined := combineOrPointRanges(parts); len(combined) < len(parts) {
		if len(combined) == 1 {
			return combined[0]
		}
		optimized := v.mergeOrParts(combined)
		preserveOrOperandOrder(combined, optimized)
		return foldBinary(planpb.BinaryExpr_LogicalOr, optimized)
	}

	// Replay the existing bottom-up merges on the original tree when the
	// point-range rule does not change it. The leaves have already been visited.
	next := 0
	var mergeChild func(*planpb.Expr) *planpb.Expr
	mergeChild = func(e *planpb.Expr) *planpb.Expr {
		if be := e.GetBinaryExpr(); be != nil && be.GetOp() == planpb.BinaryExpr_LogicalOr {
			left, right := mergeChild(be.GetLeft()), mergeChild(be.GetRight())
			return foldBinary(planpb.BinaryExpr_LogicalOr, v.mergeOrParts(flattenOr(left, right)))
		}
		part := parts[next]
		next++
		return part
	}
	left, right := mergeChild(expr.GetLeft()), mergeChild(expr.GetRight())
	return foldBinary(planpb.BinaryExpr_LogicalOr, v.mergeOrParts(flattenOr(left, right)))
}

func (v *visitor) mergeOrParts(parts []*planpb.Expr) []*planpb.Expr {
	parts = combineArrayContains(parts, planpb.JSONContainsExpr_ContainsAny)
	parts = v.combineOrEqualsToIn(parts)
	parts = v.combineOrTextMatchToMerged(parts)
	parts = v.combineOrRangePredicates(parts)
	parts = v.combineOrBinaryRanges(parts)
	parts = v.combineOrInWithIn(parts)
	parts = v.combineOrInWithNotEqual(parts)
	return v.combineOrInWithEqual(parts)
}

// Restore the relative order of operands that the legacy OR rules kept.
func preserveOrOperandOrder(source, rewritten []*planpb.Expr) {
	counts := make(map[*planpb.Expr]int, len(rewritten))
	for _, part := range rewritten {
		counts[part]++
	}
	survivors := make([]*planpb.Expr, 0, len(rewritten))
	for _, part := range source {
		if counts[part] > 0 {
			survivors = append(survivors, part)
			counts[part]--
		}
	}
	next := 0
	for i, part := range rewritten {
		if counts[part] == 0 {
			rewritten[i] = survivors[next]
			next++
		}
	}
}

func (v *visitor) mergeAnd(left, right *planpb.Expr) *planpb.Expr {
	parts := flattenAnd(left, right)
	parts = combineArrayContains(parts, planpb.JSONContainsExpr_ContainsAll)
	parts = combineAndRangePredicates(parts, canFoldPredicateToBoolConstant)
	parts = v.combineAndBinaryRanges(parts)
	parts = v.combineAndInWithIn(parts)
	parts = v.combineAndInWithNotEqual(parts)
	parts = v.combineAndInWithRange(parts)
	parts = v.combineAndInWithEqual(parts)
	parts = v.combineAndNotEqualsToNotIn(parts)
	return foldBinary(planpb.BinaryExpr_LogicalAnd, parts)
}

func (v *visitor) visitUnaryExpr(expr *planpb.UnaryExpr) interface{} {
	if !v.optimizeEnabled {
		child := v.visitExpr(expr.GetChild()).(*planpb.Expr)
		return &planpb.Expr{
			Expr: &planpb.Expr_UnaryExpr{
				UnaryExpr: &planpb.UnaryExpr{
					Op:    expr.GetOp(),
					Child: child,
				},
			},
		}
	}

	// Handle NOT(TermExpr) before visiting child.
	// Skip bool types here — they are handled via visitTermExpr bool optimization + NOT simplification.
	if expr.GetOp() == planpb.UnaryExpr_Not {
		if te := expr.GetChild().GetTermExpr(); te != nil {
			sortTermValues(te)
			col := te.GetColumnInfo()
			if v.optimizeEnabled && effectiveDataType(col) == schemapb.DataType_Bool {
				if !canFoldPredicateToBoolConstant(col) && boolValuesCoverDomain(te.GetValues()) {
					return notExpr(&planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: te}})
				}
				// Let other bool NOT IN flow through to visitTermExpr for bool-specific optimization.
			} else if col != nil && len(te.GetValues()) == 1 {
				if !canRewriteNotEqual(col, te.GetValues()[0]) {
					return notExpr(&planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: te}})
				}
				// Single-value NOT IN → != (avoids SIMD setup overhead for trivial case)
				return newUnaryRangeExpr(col, planpb.OpType_NotEqual, te.GetValues()[0])
			}
		}
	}

	child := v.visitExpr(expr.GetChild()).(*planpb.Expr)

	if expr.GetOp() == planpb.UnaryExpr_Not {
		// NOT (NOT AlwaysTrue) → AlwaysTrue
		if IsAlwaysFalseExpr(child) {
			return newAlwaysTrueExpr()
		}
		// NOT AlwaysTrueExpr → AlwaysFalseExpr
		// Handles: non-nullable bool NOT IN [true, false] → AlwaysFalse
		if IsAlwaysTrueExpr(child) {
			return newAlwaysFalseExpr()
		}
		// NOT (IS NOT NULL) → IS NULL
		if ne := child.GetNullExpr(); ne != nil {
			if ne.GetOp() == planpb.NullExpr_IsNotNull {
				return newNullExpr(ne.GetColumnInfo(), planpb.NullExpr_IsNull)
			}
			if ne.GetOp() == planpb.NullExpr_IsNull {
				return newNullExpr(ne.GetColumnInfo(), planpb.NullExpr_IsNotNull)
			}
		}
		// NOT (col == val) → col != val
		// Handles: bool NOT IN [true] → != true, bool NOT IN [false] → != false
		if ure := child.GetUnaryRangeExpr(); ure != nil && ure.GetOp() == planpb.OpType_Equal {
			if !canRewriteNotEqual(ure.GetColumnInfo(), ure.GetValue()) {
				return &planpb.Expr{
					Expr: &planpb.Expr_UnaryExpr{
						UnaryExpr: &planpb.UnaryExpr{
							Op:    expr.GetOp(),
							Child: child,
						},
					},
				}
			}
			return newUnaryRangeExpr(ure.GetColumnInfo(), planpb.OpType_NotEqual, ure.GetValue())
		}
	}

	return &planpb.Expr{
		Expr: &planpb.Expr_UnaryExpr{
			UnaryExpr: &planpb.UnaryExpr{
				Op:    expr.GetOp(),
				Child: child,
			},
		},
	}
}

func (v *visitor) visitTermExpr(expr *planpb.TermExpr) interface{} {
	sortTermValues(expr)
	if !v.optimizeEnabled {
		return &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: expr}}
	}

	// Optimize bool IN expressions:
	// - in [true, false] → AlwaysTrueExpr for non-nullable fields; nullable fields keep TermExpr
	// - in [true] → == true (uses fast SIMD path instead of slow scalar loop)
	// - in [false] → == false
	if v.optimizeEnabled && effectiveDataType(expr.GetColumnInfo()) == schemapb.DataType_Bool {
		values := expr.GetValues()
		if allBoolVals(values) {
			if boolValuesCoverDomain(values) {
				if !canFoldPredicateToBoolConstant(expr.GetColumnInfo()) {
					return &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: expr}}
				}
				return newAlwaysTrueExpr()
			}
			if len(values) == 1 {
				return newUnaryRangeExpr(expr.GetColumnInfo(), planpb.OpType_Equal, values[0])
			}
		}
	}

	// Single-value IN → == (avoids SIMD setup overhead for trivial case)
	if len(expr.GetValues()) == 1 {
		return newUnaryRangeExpr(expr.GetColumnInfo(), planpb.OpType_Equal, expr.GetValues()[0])
	}

	return &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: expr}}
}

func boolValuesCoverDomain(values []*planpb.GenericValue) bool {
	hasFalse, hasTrue := false, false
	for _, val := range values {
		if val.GetBoolVal() {
			hasTrue = true
		} else {
			hasFalse = true
		}
	}
	return hasTrue && hasFalse
}

// allBoolVals returns true if all values in the slice are BoolVal type.
func allBoolVals(values []*planpb.GenericValue) bool {
	if len(values) == 0 {
		return false
	}
	for _, v := range values {
		if _, ok := v.GetVal().(*planpb.GenericValue_BoolVal); !ok {
			return false
		}
	}
	return true
}

// visitValueExpr converts constant boolean ValueExpr to AlwaysTrueExpr/AlwaysFalseExpr.
// This handles cases like "1==1" which the parser constant-folds into ValueExpr(bool=true),
// normalizing them to the canonical AlwaysTrueExpr/AlwaysFalseExpr representation.
func (v *visitor) visitValueExpr(expr *planpb.ValueExpr, original *planpb.Expr) interface{} {
	if !v.optimizeEnabled {
		return original
	}
	val := expr.GetValue()
	if boolVal, ok := val.GetVal().(*planpb.GenericValue_BoolVal); ok {
		if boolVal.BoolVal {
			return newAlwaysTrueExpr()
		}
		return newAlwaysFalseExpr()
	}
	return original
}

func flattenOr(a, b *planpb.Expr) []*planpb.Expr {
	out := make([]*planpb.Expr, 0, 4)
	collectOr(a, &out)
	collectOr(b, &out)
	return out
}

func collectOr(e *planpb.Expr, out *[]*planpb.Expr) {
	if be := e.GetBinaryExpr(); be != nil && be.GetOp() == planpb.BinaryExpr_LogicalOr {
		collectOr(be.GetLeft(), out)
		collectOr(be.GetRight(), out)
		return
	}
	*out = append(*out, e)
}

func flattenAnd(a, b *planpb.Expr) []*planpb.Expr {
	out := make([]*planpb.Expr, 0, 4)
	collectAnd(a, &out)
	collectAnd(b, &out)
	return out
}

func collectAnd(e *planpb.Expr, out *[]*planpb.Expr) {
	if be := e.GetBinaryExpr(); be != nil && be.GetOp() == planpb.BinaryExpr_LogicalAnd {
		collectAnd(be.GetLeft(), out)
		collectAnd(be.GetRight(), out)
		return
	}
	*out = append(*out, e)
}

func foldBinary(op planpb.BinaryExpr_BinaryOp, exprs []*planpb.Expr) *planpb.Expr {
	if len(exprs) == 0 {
		return nil
	}

	// Handle AlwaysTrue and AlwaysFalse optimizations (single-pass)
	switch op {
	case planpb.BinaryExpr_LogicalAnd:
		filtered := make([]*planpb.Expr, 0, len(exprs))
		hasAlwaysFalse := false
		for _, e := range exprs {
			if IsAlwaysFalseExpr(e) {
				hasAlwaysFalse = true
				continue
			}
			if !IsAlwaysTrueExpr(e) {
				// Filter out AlwaysTrue (since AlwaysTrue AND X = X)
				filtered = append(filtered, e)
			}
		}
		if hasAlwaysFalse {
			// Preserve partition key predicates alongside AlwaysFalse so Proxy
			// partition key isolation validation and single-partition pruning
			// still see the partition key constraint.
			partKeyExprs := make([]*planpb.Expr, 0, 1)
			for _, p := range filtered {
				if ExprContainsPartitionKey(p) {
					partKeyExprs = append(partKeyExprs, p)
				}
			}
			if len(partKeyExprs) == 0 {
				return newAlwaysFalseExpr()
			}
			exprs = append(partKeyExprs, newAlwaysFalseExpr())
			break
		}
		exprs = filtered
		// If all were AlwaysTrue, return AlwaysTrue
		if len(exprs) == 0 {
			return newAlwaysTrueExpr()
		}
	case planpb.BinaryExpr_LogicalOr:
		filtered := make([]*planpb.Expr, 0, len(exprs))
		for _, e := range exprs {
			if IsAlwaysTrueExpr(e) {
				// OR: any AlwaysTrue → entire expression is AlwaysTrue
				return newAlwaysTrueExpr()
			}
			if !IsAlwaysFalseExpr(e) {
				// Filter out AlwaysFalse (since AlwaysFalse OR X = X)
				filtered = append(filtered, e)
			}
		}
		exprs = filtered
		// If all were AlwaysFalse, return AlwaysFalse
		if len(exprs) == 0 {
			return newAlwaysFalseExpr()
		}
	}

	if len(exprs) == 1 {
		return exprs[0]
	}
	cur := exprs[0]
	for i := 1; i < len(exprs); i++ {
		cur = &planpb.Expr{
			Expr: &planpb.Expr_BinaryExpr{
				BinaryExpr: &planpb.BinaryExpr{
					Left:  cur,
					Right: exprs[i],
					Op:    op,
				},
			},
		}
	}
	return cur
}
