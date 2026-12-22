package rewriter

import (
	"maps"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

var jsonTermKindOrder = []string{"bool", "int64", "float", "string", "array"}

// normalizeTermExprs enforces the execution invariant that every TermExpr can
// be dispatched to one scalar executor. JSON terms are partitioned by concrete
// value kind, while whole-ARRAY membership is lowered to array equality
// branches because segcore has no array-valued TermExpr executor. This is
// correctness normalization, not an optional optimization.
func normalizeTermExprs(expr *planpb.Expr) *planpb.Expr {
	if expr == nil {
		return nil
	}

	switch real := expr.GetExpr().(type) {
	case *planpb.Expr_BinaryExpr:
		real.BinaryExpr.Left = normalizeTermExprs(real.BinaryExpr.GetLeft())
		real.BinaryExpr.Right = normalizeTermExprs(real.BinaryExpr.GetRight())
		return expr
	case *planpb.Expr_UnaryExpr:
		real.UnaryExpr.Child = normalizeTermExprs(real.UnaryExpr.GetChild())
		return expr
	case *planpb.Expr_BinaryArithExpr:
		real.BinaryArithExpr.Left = normalizeTermExprs(real.BinaryArithExpr.GetLeft())
		real.BinaryArithExpr.Right = normalizeTermExprs(real.BinaryArithExpr.GetRight())
		return expr
	case *planpb.Expr_CallExpr:
		for i, parameter := range real.CallExpr.GetFunctionParameters() {
			real.CallExpr.FunctionParameters[i] = normalizeTermExprs(parameter)
		}
		return expr
	case *planpb.Expr_RandomSampleExpr:
		real.RandomSampleExpr.Predicate = normalizeTermExprs(real.RandomSampleExpr.GetPredicate())
		return expr
	case *planpb.Expr_ElementFilterExpr:
		real.ElementFilterExpr.ElementExpr = normalizeTermExprs(real.ElementFilterExpr.GetElementExpr())
		real.ElementFilterExpr.Predicate = normalizeTermExprs(real.ElementFilterExpr.GetPredicate())
		return expr
	case *planpb.Expr_MatchExpr:
		real.MatchExpr.Predicate = normalizeTermExprs(real.MatchExpr.GetPredicate())
		return expr
	case *planpb.Expr_TermExpr:
		return normalizeTermExpr(expr, real.TermExpr)
	default:
		return expr
	}
}

func normalizeTermExpr(original *planpb.Expr, term *planpb.TermExpr) *planpb.Expr {
	if term == nil || term.GetColumnInfo() == nil || term.GetIsInField() || len(term.GetValues()) == 0 {
		return original
	}

	columnInfo := term.GetColumnInfo()
	if columnInfo.GetDataType() == schemapb.DataType_Array &&
		len(columnInfo.GetNestedPath()) == 0 && !columnInfo.GetIsElementLevel() {
		parts := make([]*planpb.Expr, 0, len(term.GetValues()))
		for _, value := range term.GetValues() {
			if valueCaseWithNil(value) != "array" {
				return original
			}
			parts = append(parts, newUnaryRangeExpr(
				columnInfo, planpb.OpType_Equal, value))
		}
		return foldBinary(planpb.BinaryExpr_LogicalOr, parts)
	}

	if columnInfo.GetDataType() != schemapb.DataType_JSON {
		sortTermValues(term)
		return original
	}

	buckets := make(map[string][]*planpb.GenericValue)
	for _, value := range term.GetValues() {
		kind := valueCaseWithNil(value)
		buckets[kind] = append(buckets[kind], value)
	}

	// A homogeneous scalar JSON term is already executable. Array-valued JSON
	// membership is lowered to equality branches because TermExpr has no array
	// executor.
	if len(buckets) == 1 {
		if _, hasArrays := buckets["array"]; !hasArrays {
			sortTermValues(term)
			return original
		}
	}

	parts := make([]*planpb.Expr, 0, len(buckets))
	for _, kind := range jsonTermKindOrder {
		values := buckets[kind]
		if len(values) == 0 {
			continue
		}
		if kind == "array" {
			for _, value := range values {
				parts = append(parts, newUnaryRangeExpr(
					term.GetColumnInfo(), planpb.OpType_Equal, value))
			}
			continue
		}
		if len(values) == 1 {
			parts = append(parts, newUnaryRangeExpr(
				term.GetColumnInfo(), planpb.OpType_Equal, values[0]))
		} else {
			parts = append(parts, newTermExpr(term.GetColumnInfo(), sortGenericValues(values)))
		}
	}

	// Preserve an unexpected kind instead of dropping user values. The final
	// planner validation/segcore guard remains responsible for rejecting kinds
	// that cannot be executed. Visit them in sorted order so that the plan does
	// not depend on map iteration order.
	for _, kind := range slices.Sorted(maps.Keys(buckets)) {
		if values := buckets[kind]; !slices.Contains(jsonTermKindOrder, kind) && len(values) > 0 {
			parts = append(parts, newTermExpr(term.GetColumnInfo(), sortGenericValues(values)))
		}
	}

	if len(parts) == 0 {
		return original
	}
	return foldBinary(planpb.BinaryExpr_LogicalOr, parts)
}

func valueGroupKey(col *planpb.ColumnInfo, values ...*planpb.GenericValue) (string, bool) {
	if col == nil || !canBuildTermExpr(values...) {
		return "", false
	}
	// IN intersections and exclusions compare plan literals. Distinct literals
	// can represent the same element after narrowing (e.g. FLOAT 2^24+1).
	if col.GetIsElementLevel() {
		dt := effectiveDataType(col)
		for _, value := range values {
			if !elementLiteralIsExact(dt, value) {
				return "", false
			}
		}
	}
	key := columnKey(col)
	if col.GetDataType() == schemapb.DataType_JSON {
		key += "|" + valueCase(values[0])
	}
	return key, true
}

func termGroupKey(term *planpb.TermExpr) (string, bool) {
	if term == nil || term.GetIsInField() {
		return "", false
	}
	return valueGroupKey(term.GetColumnInfo(), term.GetValues()...)
}
