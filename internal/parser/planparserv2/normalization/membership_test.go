package normalization

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func boolean(v bool) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: v}}
}

func floating(v float64) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: v}}
}

func text(v string) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: v}}
}

// Build expected trees without using the production membership constructors.
func term(col *planpb.ColumnInfo, values ...*planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: col, Values: values}}}
}

func intTerm(col *planpb.ColumnInfo, values ...int64) *planpb.Expr {
	vals := make([]*planpb.GenericValue, len(values))
	for i, v := range values {
		vals[i] = integer(v)
	}
	return term(col, vals...)
}

func comparison(col *planpb.ColumnInfo, op planpb.OpType, v *planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: col, Op: op, Value: v}}}
}

func TestNormalizeMembership(t *testing.T) {
	i := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Int64}
	b := &planpb.ColumnInfo{FieldId: 105, DataType: schemapb.DataType_Bool}
	s := &planpb.ColumnInfo{FieldId: 102, DataType: schemapb.DataType_VarChar}
	for _, tc := range []struct {
		name        string
		input, want *planpb.Expr
	}{
		{"multiple", intTerm(i, 3, 1, 1), intTerm(i, 1, 3)},
		{"singleton", intTerm(i, 5), intTerm(i, 5)},
		{"not multiple", negate(intTerm(i, 3, 1, 1)), negate(intTerm(i, 1, 3))},
		{"not singleton", negate(intTerm(i, 5)), negate(intTerm(i, 5))},
		{"bool", term(b, boolean(true), boolean(false), boolean(true)), term(b, boolean(true), boolean(false), boolean(true))},
		{"string", term(s, text("b"), text("a"), text("b")), term(s, text("b"), text("a"), text("b"))},
		{"integer", intTerm(i, 10, 9, 4, 6, 6, 7, 1, 2, 3, 5, 8), intTerm(i, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)},
	} {
		t.Run(tc.name, func(t *testing.T) { requireNormalized(t, tc.input, tc.want) })
	}
}

func TestNormalizeMembershipByConsumer(t *testing.T) {
	subscript := &planpb.ColumnInfo{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, NestedPath: []string{"0"}}
	requireNormalized(t, intTerm(subscript, 3, 1, 3), intTerm(subscript, 3, 1, 3))

	pk := &planpb.ColumnInfo{DataType: schemapb.DataType_VarChar, IsPrimaryKey: true}
	requireNormalized(t, term(pk, text("b"), text("a"), text("b")), term(pk, text("b"), text("a")))
	got := Normalize(term(pk, text(""), nil, text(""), nil))
	require.Len(t, got.GetTermExpr().Values, 2)
	require.True(t, proto.Equal(text(""), got.GetTermExpr().Values[0]))
	require.Nil(t, got.GetTermExpr().Values[1])
}

func TestNormalizeNumericScanCandidates(t *testing.T) {
	// Small numeric terms use binary search for offsets and SIMD tails.
	// The contract applies to the effective element type, not just the
	// storage type of a struct subfield.
	for _, kind := range []schemapb.DataType{
		schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32,
		schemapb.DataType_Int64, schemapb.DataType_Timestamptz,
		schemapb.DataType_Float, schemapb.DataType_Double,
	} {
		t.Run(kind.String(), func(t *testing.T) {
			for _, col := range []*planpb.ColumnInfo{
				{FieldId: 101, DataType: kind},
				{FieldId: 102, DataType: schemapb.DataType_Array, ElementType: kind, IsElementLevel: true},
			} {
				if kind == schemapb.DataType_Float || kind == schemapb.DataType_Double {
					requireNormalized(t, term(col, floating(3), floating(1), floating(3)), term(col, floating(1), floating(3)))
				} else {
					requireNormalized(t, intTerm(col, 3, 1, 3), intTerm(col, 1, 3))
				}
			}
		})
	}
	// PK offset reads bypass the PK index. Keep exact integers above 2^53.
	pk := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}
	const n = 1 << 53
	requireNormalized(t, intTerm(pk, n+1, n, n+1), intTerm(pk, n, n+1))

	// Native preparation deduplicates plan literals before FLOAT narrowing.
	// Do not collapse distinct doubles just because they round to one float.
	f := &planpb.ColumnInfo{FieldId: 103, DataType: schemapb.DataType_Float}
	next := math.Nextafter(1, 2)
	requireNormalized(t, term(f, floating(next), floating(1), floating(next)), term(f, floating(1), floating(next)))
}

func TestNormalizeReverseMembership(t *testing.T) {
	col := &planpb.ColumnInfo{FieldId: 301, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}
	reverse := func(v int64) *planpb.Expr {
		e := intTerm(col, v)
		e.GetTermExpr().IsInField = true
		return e
	}
	for _, tc := range []struct {
		name  string
		input *planpb.Expr
	}{
		{"singleton", reverse(42)},
		{"not", negate(reverse(42))},
		{"and", logical(planpb.BinaryExpr_LogicalAnd, reverse(1), reverse(2))},
	} {
		t.Run(tc.name, func(t *testing.T) { requireNormalized(t, tc.input, tc.input) })
	}
}

func TestNormalizeNilDistinctFromZero(t *testing.T) {
	col := &planpb.ColumnInfo{FieldId: 302, DataType: schemapb.DataType_Int64}
	input := proto.CloneOf(intTerm(col, 0, 0, 0, 5))
	// Cloning a repeated message can turn nil into an empty message.
	input.GetTermExpr().Values[1] = nil
	got := Normalize(input)
	require.True(t, proto.Equal(term(col, integer(0), integer(5), nil), got), "got %v", got)
	require.Len(t, got.GetTermExpr().GetValues(), 3)
	require.Nil(t, got.GetTermExpr().Values[2])

	// Keep the first missing representation even when a later entry is nil.
	missing := &planpb.GenericValue{}
	got = Normalize(term(col, missing, integer(5), nil, integer(0), integer(5)))
	require.True(t, proto.Equal(term(col, integer(0), integer(5), missing), got), "got %v", got)
	require.Same(t, missing, got.GetTermExpr().Values[2])
}

func TestNormalizeNonMergeableMembership(t *testing.T) {
	col := &planpb.ColumnInfo{FieldId: 111, DataType: schemapb.DataType_Double}
	for _, reverse := range []bool{false, true} {
		second := math.NaN()
		if reverse {
			second = 2
		}
		in := term(col, floating(1), floating(second))
		in.GetTermExpr().IsInField = reverse
		for _, op := range []planpb.BinaryExpr_BinaryOp{planpb.BinaryExpr_LogicalAnd, planpb.BinaryExpr_LogicalOr} {
			input := logical(op, in, comparison(col, planpb.OpType_NotEqual, floating(1)))
			requireNormalized(t, input, input)
		}
	}
}

func TestNormalizeFloatTermsCoalesceNaNsAndSignedZeros(t *testing.T) {
	for _, fieldType := range []schemapb.DataType{schemapb.DataType_Float, schemapb.DataType_Double} {
		col := &planpb.ColumnInfo{FieldId: 111, DataType: fieldType}
		in := term(col, floating(math.NaN()), floating(0), floating(math.Inf(1)),
			floating(math.Float64frombits(0xfff8000000000001)), floating(math.Copysign(0, -1)), floating(math.Inf(-1)))
		vals := Normalize(in).GetTermExpr().GetValues()
		require.Len(t, vals, 4)
		require.Equal(t, math.Inf(-1), vals[0].GetFloatVal())
		require.Zero(t, vals[1].GetFloatVal())
		require.Equal(t, math.Inf(1), vals[2].GetFloatVal())
		require.True(t, math.IsNaN(vals[3].GetFloatVal()))
	}
}

func TestNormalizeNaNComparisons(t *testing.T) {
	col := &planpb.ColumnInfo{FieldId: 104, DataType: schemapb.DataType_Float}
	eq := func(v float64) *planpb.Expr { return comparison(col, planpb.OpType_Equal, floating(v)) }
	ne := func(v float64) *planpb.Expr { return comparison(col, planpb.OpType_NotEqual, floating(v)) }
	or := planpb.BinaryExpr_LogicalOr
	for _, input := range []*planpb.Expr{
		logical(or, eq(1), eq(math.NaN())),
		logical(or, logical(or, eq(1), eq(2)), eq(math.NaN())),
		logical(planpb.BinaryExpr_LogicalAnd, ne(1), ne(math.NaN())),
	} {
		requireNormalized(t, input, input)
	}
}

func TestNormalizeTermGuards(t *testing.T) {
	col := &planpb.ColumnInfo{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}
	array := arrayLiteral(col.ElementType, integer(1))
	placeholder := term(col)
	placeholder.IsTemplate = true
	placeholder.GetTermExpr().TemplateVariableName = "ids"

	for _, tc := range []struct {
		name  string
		input *planpb.Expr
	}{
		{"nil term", &planpb.Expr{Expr: &planpb.Expr_TermExpr{}}},
		{"missing column", term(nil, integer(2), integer(1))},
		{"empty list", term(col)},
		{"unbound placeholder", placeholder},
		{"scalar after array", term(col, array, integer(2))},
		{"missing before array", term(col, nil, array)},
		{"missing after array", term(col, array, nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := proto.Clone(tc.input)
			require.Same(t, tc.input, Normalize(tc.input))
			require.True(t, proto.Equal(before, tc.input), "changed %v to %v", before, tc.input)
		})
	}
}
