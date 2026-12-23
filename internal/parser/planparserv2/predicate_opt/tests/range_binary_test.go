package tests

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Test BinaryRangeExpr AND BinaryRangeExpr - intersection
func TestRewrite_BinaryRange_AND_BinaryRange_Intersection(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 < x < 50) AND (20 < x < 40) → AND(x > 20, x < 40)
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10 and Int64Field < 50) and (Int64Field > 20 and Int64Field < 40)`, nil)
	require.NoError(t, err)
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterThan, kind: boundInt, intV: 20},
		&unaryBound{op: planpb.OpType_LessThan, kind: boundInt, intV: 40})
}

// Test BinaryRangeExpr AND BinaryRangeExpr - tighter lower
func TestRewrite_BinaryRange_AND_BinaryRange_TighterLower(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 < x < 50) AND (5 < x < 40) → AND(x > 10, x < 40)
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10 and Int64Field < 50) and (Int64Field > 5 and Int64Field < 40)`, nil)
	require.NoError(t, err)
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterThan, kind: boundInt, intV: 10},
		&unaryBound{op: planpb.OpType_LessThan, kind: boundInt, intV: 40})
}

// Test BinaryRangeExpr AND BinaryRangeExpr - tighter upper
func TestRewrite_BinaryRange_AND_BinaryRange_TighterUpper(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 < x < 50) AND (15 < x < 60) → AND(x > 15, x < 50)
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10 and Int64Field < 50) and (Int64Field > 15 and Int64Field < 60)`, nil)
	require.NoError(t, err)
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterThan, kind: boundInt, intV: 15},
		&unaryBound{op: planpb.OpType_LessThan, kind: boundInt, intV: 50})
}

// Test BinaryRangeExpr AND BinaryRangeExpr - empty intersection
func TestRewrite_BinaryRange_AND_BinaryRange_EmptyIntersection(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 < x < 20) AND (30 < x < 40) → false
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10 and Int64Field < 20) and (Int64Field > 30 and Int64Field < 40)`, nil)
	require.NoError(t, err)
	require.True(t, isPlanFalse(expr))
}

// Test BinaryRangeExpr AND BinaryRangeExpr - equal bounds, both inclusive
func TestRewrite_BinaryRange_AND_BinaryRange_EqualBounds_BothInclusive(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 <= x <= 10) AND (10 <= x <= 20) → x == 10
	expr, err := parser.ParseExpr(helper, `(Int64Field >= 10 and Int64Field <= 10) and (Int64Field >= 10 and Int64Field <= 20)`, nil)
	require.NoError(t, err)
	assertUnaryBound(t, expr, &unaryBound{op: planpb.OpType_Equal, kind: boundInt, intV: 10})
}

// Test BinaryRangeExpr AND BinaryRangeExpr - equal bounds, one exclusive → false
func TestRewrite_BinaryRange_AND_BinaryRange_EqualBounds_Exclusive(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 < x <= 20) AND (5 <= x < 10) → false (bounds meet at 10 but exclusive)
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10 and Int64Field <= 20) and (Int64Field >= 5 and Int64Field < 10)`, nil)
	require.NoError(t, err)
	require.True(t, isPlanFalse(expr))
}

// Test BinaryRangeExpr AND UnaryRangeExpr - tighten lower bound
func TestRewrite_BinaryRange_AND_UnaryRange_TightenLower(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 < x < 50) AND (x > 30) → AND(x > 30, x < 50)
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10 and Int64Field < 50) and Int64Field > 30`, nil)
	require.NoError(t, err)
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterThan, kind: boundInt, intV: 30},
		&unaryBound{op: planpb.OpType_LessThan, kind: boundInt, intV: 50})
}

// Test BinaryRangeExpr AND UnaryRangeExpr - tighten upper bound
func TestRewrite_BinaryRange_AND_UnaryRange_TightenUpper(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 < x < 50) AND (x < 25) → AND(x > 10, x < 25)
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10 and Int64Field < 50) and Int64Field < 25`, nil)
	require.NoError(t, err)
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterThan, kind: boundInt, intV: 10},
		&unaryBound{op: planpb.OpType_LessThan, kind: boundInt, intV: 25})
}

// Test BinaryRangeExpr AND UnaryRangeExpr - weaker bound (no change)
func TestRewrite_BinaryRange_AND_UnaryRange_WeakerBound(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (20 < x < 30) AND (x > 10) → AND(x > 20, x < 30) (10 is weaker than 20)
	expr, err := parser.ParseExpr(helper, `(Int64Field > 20 and Int64Field < 30) and Int64Field > 10`, nil)
	require.NoError(t, err)
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterThan, kind: boundInt, intV: 20},
		&unaryBound{op: planpb.OpType_LessThan, kind: boundInt, intV: 30})
}

// Test BinaryRangeExpr OR BinaryRangeExpr - overlapping → union
func TestRewrite_BinaryRange_OR_BinaryRange_Overlapping(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 < x < 25) OR (20 < x < 40) → AND(x > 10, x < 40)
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10 and Int64Field < 25) or (Int64Field > 20 and Int64Field < 40)`, nil)
	require.NoError(t, err)
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterThan, kind: boundInt, intV: 10},
		&unaryBound{op: planpb.OpType_LessThan, kind: boundInt, intV: 40})
}

// Test BinaryRangeExpr OR BinaryRangeExpr - adjacent (inclusive) → union
func TestRewrite_BinaryRange_OR_BinaryRange_Adjacent(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 < x <= 20) OR (20 <= x < 30) → AND(x > 10, x < 30)
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10 and Int64Field <= 20) or (Int64Field >= 20 and Int64Field < 30)`, nil)
	require.NoError(t, err)
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterThan, kind: boundInt, intV: 10},
		&unaryBound{op: planpb.OpType_LessThan, kind: boundInt, intV: 30})
}

// Test BinaryRangeExpr OR BinaryRangeExpr - disjoint (no merge)
func TestRewrite_BinaryRange_OR_BinaryRange_Disjoint(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 < x < 20) OR (30 < x < 40) → remains as OR
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10 and Int64Field < 20) or (Int64Field > 30 and Int64Field < 40)`, nil)
	require.NoError(t, err)
	// Should remain as BinaryExpr OR since intervals are disjoint
	be := expr.GetBinaryExpr()
	require.NotNil(t, be, "disjoint intervals should not merge")
	require.Equal(t, planpb.BinaryExpr_LogicalOr, be.GetOp())
}

// Test BinaryRangeExpr OR BinaryRangeExpr - adjacent but both exclusive (no merge)
func TestRewrite_BinaryRange_OR_BinaryRange_AdjacentExclusive(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 < x < 20) OR (20 < x < 30) → remains as OR (gap at 20)
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10 and Int64Field < 20) or (Int64Field > 20 and Int64Field < 30)`, nil)
	require.NoError(t, err)
	be := expr.GetBinaryExpr()
	require.NotNil(t, be, "exclusive adjacent intervals should not merge")
	require.Equal(t, planpb.BinaryExpr_LogicalOr, be.GetOp())
}

// Test BinaryRangeExpr OR BinaryRangeExpr - prefer inclusive when merging
func TestRewrite_BinaryRange_OR_BinaryRange_PreferInclusive(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 <= x < 25) OR (15 <= x <= 30) → AND(x >= 10, x <= 30)
	expr, err := parser.ParseExpr(helper, `(Int64Field >= 10 and Int64Field < 25) or (Int64Field >= 15 and Int64Field <= 30)`, nil)
	require.NoError(t, err)
	// Lower 10 (from first), upper 30 (from second); both prefer inclusive.
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterEqual, kind: boundInt, intV: 10},
		&unaryBound{op: planpb.OpType_LessEqual, kind: boundInt, intV: 30})
}

// Test BinaryRangeExpr OR BinaryRangeExpr - equal lower values, mixed inclusivity.
// A union must keep the weaker (inclusive) bound regardless of operand order.
func TestRewrite_BinaryRange_OR_BinaryRange_EqualLower_PreferInclusive(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 < x < 30) OR (10 <= x < 20) → AND(x >= 10, x < 30)
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10 and Int64Field < 30) or (Int64Field >= 10 and Int64Field < 20)`, nil)
	require.NoError(t, err)
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterEqual, kind: boundInt, intV: 10},
		&unaryBound{op: planpb.OpType_LessThan, kind: boundInt, intV: 30})
}

// Test BinaryRangeExpr OR BinaryRangeExpr - same as above with the operands swapped.
// Both orders must produce the same plan.
func TestRewrite_BinaryRange_OR_BinaryRange_EqualLower_PreferInclusive_Swapped(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 <= x < 20) OR (10 < x < 30) → AND(x >= 10, x < 30)
	expr, err := parser.ParseExpr(helper, `(Int64Field >= 10 and Int64Field < 20) or (Int64Field > 10 and Int64Field < 30)`, nil)
	require.NoError(t, err)
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterEqual, kind: boundInt, intV: 10},
		&unaryBound{op: planpb.OpType_LessThan, kind: boundInt, intV: 30})
}

// Test BinaryRangeExpr OR BinaryRangeExpr - equal lower values on VarChar.
// The predicate optimizer decomposes the merged binary range into two
// unary ranges, matching the numeric decomposition contract.
func TestRewrite_BinaryRange_OR_BinaryRange_EqualLower_VarChar(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// ("b" < x <= "d") OR ("b" <= x <= "c") → AND(x >= "b", x <= "d")
	expr, err := parser.ParseExpr(helper, `(VarCharField > "b" and VarCharField <= "d") or (VarCharField >= "b" and VarCharField <= "c")`, nil)
	require.NoError(t, err)
	be := expr.GetBinaryExpr()
	require.NotNil(t, be)
	require.Equal(t, planpb.BinaryExpr_LogicalAnd, be.GetOp())
	require.Equal(t, planpb.OpType_GreaterEqual, be.GetLeft().GetUnaryRangeExpr().GetOp())
	require.Equal(t, "b", be.GetLeft().GetUnaryRangeExpr().GetValue().GetStringVal())
	require.Equal(t, planpb.OpType_LessEqual, be.GetRight().GetUnaryRangeExpr().GetOp())
	require.Equal(t, "d", be.GetRight().GetUnaryRangeExpr().GetValue().GetStringVal())
}

// Test with Float fields
func TestRewrite_BinaryRange_AND_Float(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (1.0 < x < 5.0) AND (2.0 < x < 4.0) → AND(x > 2.0, x < 4.0)
	expr, err := parser.ParseExpr(helper, `(FloatField > 1.0 and FloatField < 5.0) and (FloatField > 2.0 and FloatField < 4.0)`, nil)
	require.NoError(t, err)
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterThan, kind: boundFloat, fV: 2.0},
		&unaryBound{op: planpb.OpType_LessThan, kind: boundFloat, fV: 4.0})
}

// Test with VarChar fields. The predicate optimizer decomposes the merged
// binary range into two unary ranges, matching the numeric decomposition.
func TestRewrite_BinaryRange_OR_VarChar_Overlapping(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// ("b" < x < "m") OR ("j" < x < "z") → AND(x > "b", x < "z")
	expr, err := parser.ParseExpr(helper, `(VarCharField > "b" and VarCharField < "m") or (VarCharField > "j" and VarCharField < "z")`, nil)
	require.NoError(t, err)
	be := expr.GetBinaryExpr()
	require.NotNil(t, be)
	require.Equal(t, planpb.BinaryExpr_LogicalAnd, be.GetOp())
	require.Equal(t, planpb.OpType_GreaterThan, be.GetLeft().GetUnaryRangeExpr().GetOp())
	require.Equal(t, "b", be.GetLeft().GetUnaryRangeExpr().GetValue().GetStringVal())
	require.Equal(t, planpb.OpType_LessThan, be.GetRight().GetUnaryRangeExpr().GetOp())
	require.Equal(t, "z", be.GetRight().GetUnaryRangeExpr().GetValue().GetStringVal())
}

// Test mixing BinaryRange with multiple UnaryRanges
func TestRewrite_BinaryRange_AND_MultipleUnary(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 < x < 100) AND (x > 20) AND (x < 80) → AND(x > 20, x < 80)
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10 and Int64Field < 100) and Int64Field > 20 and Int64Field < 80`, nil)
	require.NoError(t, err)
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterThan, kind: boundInt, intV: 20},
		&unaryBound{op: planpb.OpType_LessThan, kind: boundInt, intV: 80})
}

// Test three BinaryRanges with AND
func TestRewrite_BinaryRange_AND_ThreeBinaryRanges(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (5 < x < 100) AND (10 < x < 90) AND (15 < x < 80) → AND(x > 15, x < 80)
	expr, err := parser.ParseExpr(helper, `(Int64Field > 5 and Int64Field < 100) and (Int64Field > 10 and Int64Field < 90) and (Int64Field > 15 and Int64Field < 80)`, nil)
	require.NoError(t, err)
	assertAndUnaryRange(t, expr,
		&unaryBound{op: planpb.OpType_GreaterThan, kind: boundInt, intV: 15},
		&unaryBound{op: planpb.OpType_LessThan, kind: boundInt, intV: 80})
}

// Test BinaryRange on different columns should not merge
func TestRewrite_BinaryRange_AND_DifferentColumns(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (10 < Int64Field < 50) AND (20 < FloatField < 40) → both remain
	expr, err := parser.ParseExpr(helper, `(Int64Field > 10 and Int64Field < 50) and (FloatField > 20 and FloatField < 40)`, nil)
	require.NoError(t, err)
	be := expr.GetBinaryExpr()
	require.NotNil(t, be, "different columns should not merge")
	require.Equal(t, planpb.BinaryExpr_LogicalAnd, be.GetOp())
}

// Test BinaryRange with JSON different paths should not merge
func TestRewrite_BinaryRange_AND_JSON_DifferentPaths(t *testing.T) {
	helper := buildSchemaHelperWithJSON(t)
	// (10 < json["a"] < 50) AND (20 < json["b"] < 40) → both remain
	expr, err := parser.ParseExpr(helper, `(JSONField["a"] > 10 and JSONField["a"] < 50) and (JSONField["b"] > 20 and JSONField["b"] < 40)`, nil)
	require.NoError(t, err)
	be := expr.GetBinaryExpr()
	require.NotNil(t, be, "different JSON paths should not merge")
	require.Equal(t, planpb.BinaryExpr_LogicalAnd, be.GetOp())
}

// Test OR with unbounded lower + bounded interval
func TestRewrite_BinaryRange_OR_UnboundedLower_Bounded(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (x > 10) OR (5 < x < 15) → x >= 6
	expr, err := parser.ParseExpr(helper, `Int64Field > 10 or (Int64Field > 5 and Int64Field < 15)`, nil)
	require.NoError(t, err)
	assertUnaryBound(t, expr, &unaryBound{op: planpb.OpType_GreaterEqual, kind: boundInt, intV: 6})
}

// Test OR with unbounded upper + bounded interval
func TestRewrite_BinaryRange_OR_UnboundedUpper_Bounded(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (x < 20) OR (10 < x < 30) → x <= 29
	expr, err := parser.ParseExpr(helper, `Int64Field < 20 or (Int64Field > 10 and Int64Field < 30)`, nil)
	require.NoError(t, err)
	assertUnaryBound(t, expr, &unaryBound{op: planpb.OpType_LessEqual, kind: boundInt, intV: 29})
}

// Test OR with unbounded lower + unbounded upper
func TestRewrite_BinaryRange_OR_UnboundedBoth(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	// (x > 10) OR (x < 20) → true
	expr, err := parser.ParseExpr(helper, `Int64Field > 10 or Int64Field < 20`, nil)
	require.NoError(t, err)
	require.True(t, isPlanTrue(expr))
}

// boundKind selects which value field of unaryBound is asserted.
type boundKind int

const (
	boundInt boundKind = iota
	boundFloat
	boundString
)

// unaryBound describes one half of an optimized AND-of-two-unary-ranges shape.
type unaryBound struct {
	op   planpb.OpType
	kind boundKind
	intV int64
	fV   float64
	sV   string
}

// assertAndUnaryRange asserts that expr is LogicalAnd(lo, hi) where each side
// is a UnaryRangeExpr — the shape the predicate optimizer produces for a
// merged scalar binary range (it never emits BinaryRangeExpr).
func assertAndUnaryRange(t *testing.T, expr *planpb.Expr, lo, hi *unaryBound) {
	t.Helper()
	be := expr.GetBinaryExpr()
	require.NotNil(t, be, "should decompose to binary AND")
	require.Equal(t, planpb.BinaryExpr_LogicalAnd, be.GetOp())
	left, right := be.GetLeft(), be.GetRight()
	if op := left.GetUnaryRangeExpr().GetOp(); op == planpb.OpType_LessThan || op == planpb.OpType_LessEqual {
		left, right = right, left
	}
	assertUnaryBound(t, left, lo)
	assertUnaryBound(t, right, hi)
}

func assertUnaryBound(t *testing.T, expr *planpb.Expr, want *unaryBound) {
	t.Helper()
	ue := expr.GetUnaryRangeExpr()
	require.NotNil(t, ue)
	if want.kind == boundInt && ue.GetOp() != want.op {
		// An integer-valued literal alone is not enough: Float/JSON columns
		// still admit values between neighboring integers.
		require.Contains(t, []schemapb.DataType{schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64}, ue.GetColumnInfo().GetDataType())
		adjusted := *want
		switch want.op {
		case planpb.OpType_GreaterThan:
			require.NotEqual(t, int64(math.MaxInt64), want.intV)
			adjusted.op, adjusted.intV = planpb.OpType_GreaterEqual, want.intV+1
		case planpb.OpType_LessThan:
			require.NotEqual(t, int64(math.MinInt64), want.intV)
			adjusted.op, adjusted.intV = planpb.OpType_LessEqual, want.intV-1
		}
		want = &adjusted
	}
	require.Equal(t, want.op, ue.GetOp())
	switch want.kind {
	case boundInt:
		require.Equal(t, want.intV, ue.GetValue().GetInt64Val())
	case boundFloat:
		require.InDelta(t, want.fV, ue.GetValue().GetFloatVal(), 1e-9)
	case boundString:
		require.Equal(t, want.sV, ue.GetValue().GetStringVal())
	}
}
