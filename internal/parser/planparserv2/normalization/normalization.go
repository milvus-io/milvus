// Package normalization prepares native predicates independently of optional optimization.
package normalization

import (
	"math"
	"slices"
	"sort"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/exprutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Prepare a bound predicate for native execution. Predicate constants must
// already be executable. The tree is mutated in place, but the root may change.
func Normalize(expr *planpb.Expr) *planpb.Expr {
	return normalizeExpr(expr)
}

// Visit only the input tree. Each leaf produces a ready-to-use replacement.
func normalizeExpr(expr *planpb.Expr) *planpb.Expr {
	if expr == nil {
		return nil
	}

	switch real := expr.GetExpr().(type) {
	case *planpb.Expr_BinaryExpr:
		real.BinaryExpr.Left = normalizeExpr(real.BinaryExpr.GetLeft())
		real.BinaryExpr.Right = normalizeExpr(real.BinaryExpr.GetRight())
	case *planpb.Expr_UnaryExpr:
		real.UnaryExpr.Child = normalizeExpr(real.UnaryExpr.GetChild())
	case *planpb.Expr_BinaryArithExpr:
		real.BinaryArithExpr.Left = normalizeExpr(real.BinaryArithExpr.GetLeft())
		real.BinaryArithExpr.Right = normalizeExpr(real.BinaryArithExpr.GetRight())
	case *planpb.Expr_CallExpr:
		for i, parameter := range real.CallExpr.GetFunctionParameters() {
			real.CallExpr.FunctionParameters[i] = normalizeExpr(parameter)
		}
	case *planpb.Expr_RandomSampleExpr:
		real.RandomSampleExpr.Predicate = normalizeExpr(real.RandomSampleExpr.GetPredicate())
	case *planpb.Expr_ElementFilterExpr:
		real.ElementFilterExpr.ElementExpr = normalizeExpr(real.ElementFilterExpr.GetElementExpr())
		real.ElementFilterExpr.Predicate = normalizeExpr(real.ElementFilterExpr.GetPredicate())
	case *planpb.Expr_MatchExpr:
		real.MatchExpr.Predicate = normalizeExpr(real.MatchExpr.GetPredicate())
	case *planpb.Expr_TermExpr:
		return normalizeTermExpr(expr, real.TermExpr)
	case *planpb.Expr_UnaryRangeExpr:
		return normalizeEmptyArrayUnaryRange(expr, real.UnaryRangeExpr)
	}
	return expr
}

// Expand array candidates, split mixed JSON lists by kind, and prepare scalar
// values only where native scans or primary-key deletes require it.
func normalizeTermExpr(original *planpb.Expr, term *planpb.TermExpr) *planpb.Expr {
	if term == nil || term.GetColumnInfo() == nil || term.GetIsInField() || len(term.GetValues()) == 0 {
		return original
	}

	columnInfo := term.GetColumnInfo()
	if columnInfo.GetDataType() == schemapb.DataType_Array &&
		len(columnInfo.GetNestedPath()) == 0 && !columnInfo.GetIsElementLevel() {
		parts := make([]*planpb.Expr, 0, len(term.GetValues()))
		for _, value := range term.GetValues() {
			if valueKindOf(value) != kindArray {
				return original
			}
			parts = append(parts, inheritTemplateBinding(newArrayEquality(columnInfo, value), original, term))
		}
		return exprutil.BuildBalancedBinary(planpb.BinaryExpr_LogicalOr, parts)
	}

	if columnInfo.GetDataType() != schemapb.DataType_JSON {
		// Match segcore dispatch: struct elements use scalar scans, but
		// subscripts such as arr[0] use the array executor.
		kind := columnInfo.GetDataType()
		if columnInfo.GetIsElementLevel() {
			kind = columnInfo.GetElementType()
		}
		// SIMD tails and offset reads require sorted, unique numeric inputs.
		switch {
		case typeutil.IsIntegerType(kind) || kind == schemapb.DataType_Timestamptz:
			term.Values = sortAndDeduplicateNumericValues(term.Values, (*planpb.GenericValue).GetInt64Val)
		case typeutil.IsFloatingType(kind):
			term.Values = sortAndDeduplicateNumericValues(term.Values, (*planpb.GenericValue).GetFloatVal)
		case kind == schemapb.DataType_VarChar && columnInfo.GetIsPrimaryKey():
			// Simple deletes count every supplied ID, but do not require order.
			term.Values = uniqueStringKeys(term.Values)
		}
		return original
	}

	// Homogeneous scalar terms need no split. Arrays still require equality leaves.
	values := term.GetValues()
	first := valueKindOf(values[0])
	end := 1
	for end < len(values) && valueKindOf(values[end]) == first {
		end++
	}
	if end == len(values) && first != kindArray {
		return original
	}

	var buckets [kindCount][]*planpb.GenericValue
	// Cap the prefix so later appends cannot overwrite unread candidates.
	buckets[first] = values[:end:end]
	for _, value := range values[end:] {
		kind := valueKindOf(value)
		buckets[kind] = append(buckets[kind], value)
	}

	// One equality per array and at most one term per other kind.
	parts := make([]*planpb.Expr, 0, len(buckets[kindArray])+int(kindCount)-1)
	for kind := range kindCount {
		values := buckets[kind]
		if len(values) == 0 {
			continue
		}
		// Native membership cannot execute array candidates, even in a homogeneous list.
		if kind == kindArray {
			for _, value := range values {
				parts = append(parts, inheritTemplateBinding(newArrayEquality(columnInfo, value), original, term))
			}
			continue
		}
		// Leave singleton lowering to the typed optimizer.
		parts = append(parts, inheritTemplateBinding(newTermExpr(columnInfo, values), original, term))
	}
	return exprutil.BuildBalancedBinary(planpb.BinaryExpr_LogicalOr, parts)
}

// Declaration order determines the branch order in the balanced OR.
type valueKind uint8

const (
	kindBool valueKind = iota
	kindInt64
	kindFloat
	kindString
	kindArray
	// Preserve missing and unsupported values for downstream validation.
	kindNil
	kindOther
	kindCount
)

// Classify by protobuf variant without coercing numeric values.
func valueKindOf(v *planpb.GenericValue) valueKind {
	switch v.GetVal().(type) {
	case nil:
		return kindNil
	case *planpb.GenericValue_BoolVal:
		return kindBool
	case *planpb.GenericValue_Int64Val:
		return kindInt64
	case *planpb.GenericValue_FloatVal:
		return kindFloat
	case *planpb.GenericValue_StringVal:
		return kindString
	case *planpb.GenericValue_ArrayVal:
		return kindArray
	default:
		return kindOther
	}
}

// Carry the source membership's template provenance to a rewritten leaf so
// typed translation and log redaction still recognize caller-supplied values.
func inheritTemplateBinding(expr *planpb.Expr, original *planpb.Expr, term *planpb.TermExpr) *planpb.Expr {
	expr.IsTemplate = original.GetIsTemplate()
	switch payload := expr.GetExpr().(type) {
	case *planpb.Expr_TermExpr:
		payload.TermExpr.TemplateVariableName = term.GetTemplateVariableName()
	case *planpb.Expr_UnaryRangeExpr:
		payload.UnaryRangeExpr.TemplateVariableName = term.GetTemplateVariableName()
	}
	return expr
}

// Keep the original column metadata and candidate order within each JSON bucket.
func newTermExpr(col *planpb.ColumnInfo, values []*planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_TermExpr{
			TermExpr: &planpb.TermExpr{
				ColumnInfo: col,
				Values:     values,
			},
		},
	}
}

// Keep a missing entry distinct from zero. Parser inputs have already
// rejected NaN, but keep it last for directly constructed plans.
func sortAndDeduplicateNumericValues[K int64 | float64](values []*planpb.GenericValue, key func(*planpb.GenericValue) K) []*planpb.GenericValue {
	if len(values) < 2 {
		return values
	}
	numbers := values
	firstMissing := slices.IndexFunc(values, func(v *planpb.GenericValue) bool { return v.GetVal() == nil })
	var missing *planpb.GenericValue
	if firstMissing >= 0 {
		missing = values[firstMissing]
		numbers = values[:firstMissing]
		for _, v := range values[firstMissing+1:] {
			if v.GetVal() != nil {
				numbers = append(numbers, v)
			}
		}
	}
	sort.Slice(numbers, func(i, j int) bool {
		x, y := key(numbers[i]), key(numbers[j])
		return x < y || (math.IsNaN(float64(y)) && !math.IsNaN(float64(x)))
	})
	numbers = slices.CompactFunc(numbers, func(a, b *planpb.GenericValue) bool {
		return key(a) == key(b)
	})
	if firstMissing >= 0 {
		numbers = append(numbers, missing)
	}
	return numbers
}

// Preserve first occurrence order and distinguish missing keys from "".
func uniqueStringKeys(values []*planpb.GenericValue) []*planpb.GenericValue {
	type key struct {
		value   string
		missing bool
	}
	return lo.UniqBy(values, func(v *planpb.GenericValue) key {
		return key{v.GetStringVal(), v.GetVal() == nil}
	})
}

// Check each generated leaf here so the traversal need not revisit the OR tree.
func newArrayEquality(col *planpb.ColumnInfo, val *planpb.GenericValue) *planpb.Expr {
	unary := &planpb.UnaryRangeExpr{ColumnInfo: col, Op: planpb.OpType_Equal, Value: val}
	expr := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: unary}}
	return normalizeEmptyArrayUnaryRange(expr, unary)
}

// Use length zero when native equality cannot reliably compare a whole array with [].
func normalizeEmptyArrayUnaryRange(original *planpb.Expr, unaryRange *planpb.UnaryRangeExpr) *planpb.Expr {
	col := unaryRange.GetColumnInfo()
	op := unaryRange.GetOp()
	array := unaryRange.GetValue().GetArrayVal()

	isWholeArray := col.GetDataType() == schemapb.DataType_Array &&
		len(col.GetNestedPath()) == 0 && !col.GetIsElementLevel()
	isEquality := op == planpb.OpType_Equal || op == planpb.OpType_NotEqual
	isEmptyLiteral := array != nil && len(array.GetArray()) == 0

	// Segcore rejects whole nested-array equality, and its array views
	// disagree on empty literals with same_type=false.
	needsLengthCheck := col.GetElementType() == schemapb.DataType_Array || !array.GetSameType()

	if isWholeArray && isEquality && isEmptyLiteral && needsLengthCheck {
		return newArrayLengthComparison(col, op)
	}
	return original
}

// Compare the array length with zero using the original == or != operator.
func newArrayLengthComparison(col *planpb.ColumnInfo, op planpb.OpType) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{
			BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{
				ColumnInfo: col,
				ArithOp:    planpb.ArithOpType_ArrayLength,
				Op:         op,
				Value: &planpb.GenericValue{
					Val: &planpb.GenericValue_Int64Val{Int64Val: 0},
				},
			},
		},
	}
}
