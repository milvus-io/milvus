package normalization

import (
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func arrayLiteral(kind schemapb.DataType, values ...*planpb.GenericValue) *planpb.GenericValue {
	return &planpb.GenericValue{Val: &planpb.GenericValue_ArrayVal{ArrayVal: &planpb.Array{ElementType: kind, SameType: true, Array: values}}}
}

func lengthZero(col *planpb.ColumnInfo, op planpb.OpType) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{
		ColumnInfo: col, ArithOp: planpb.ArithOpType_ArrayLength, Op: op, Value: integer(0),
	}}}
}

func TestNormalizeArrayComparison(t *testing.T) {
	col := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true}
	empty := &planpb.GenericValue{Val: &planpb.GenericValue_ArrayVal{ArrayVal: &planpb.Array{ElementType: schemapb.DataType_JSON}}}
	for _, op := range []planpb.OpType{planpb.OpType_Equal, planpb.OpType_NotEqual} {
		t.Run(op.String(), func(t *testing.T) {
			for _, kind := range []schemapb.DataType{schemapb.DataType_None, col.ElementType} {
				ordinary := comparison(col, op, arrayLiteral(kind))
				requireNormalized(t, ordinary, ordinary)
			}
			requireNormalized(t, comparison(col, op, empty), lengthZero(col, op))
		})
	}
	for _, tc := range []struct {
		name  string
		col   *planpb.ColumnInfo
		value *planpb.GenericValue
	}{
		{"array element", &planpb.ColumnInfo{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, NestedPath: []string{"0"}}, empty},
		{"element level", &planpb.ColumnInfo{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, IsElementLevel: true}, empty},
		{"json path", &planpb.ColumnInfo{DataType: schemapb.DataType_JSON, NestedPath: []string{"array"}}, empty},
		{"nonempty", &planpb.ColumnInfo{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}, arrayLiteral(schemapb.DataType_Int64, integer(1))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := comparison(tc.col, planpb.OpType_Equal, tc.value)
			requireNormalized(t, input, input)
		})
	}
}

func TestNormalizeEmptyArrayComparisonGuards(t *testing.T) {
	col := &planpb.ColumnInfo{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}
	empty := arrayLiteral(schemapb.DataType_JSON)
	empty.GetArrayVal().SameType = false
	for _, tc := range []struct {
		name  string
		input *planpb.Expr
	}{
		{"nil unary range", &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{}}},
		{"missing column", comparison(nil, planpb.OpType_Equal, empty)},
		{"ordering comparison", comparison(col, planpb.OpType_GreaterThan, empty)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireNormalized(t, tc.input, tc.input)
		})
	}
}

func TestNormalizeWholeArrayMembership(t *testing.T) {
	col := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true}
	empty := arrayLiteral(col.ElementType)
	a := arrayLiteral(col.ElementType, integer(1), integer(2))
	b := arrayLiteral(col.ElementType, integer(3), integer(4))
	eq, or := planpb.OpType_Equal, planpb.BinaryExpr_LogicalOr
	requireNormalized(t, term(col, empty, a), logical(or, comparison(col, eq, empty), comparison(col, eq, a)))
	mixed := arrayLiteral(schemapb.DataType_JSON)
	mixed.GetArrayVal().SameType = false
	requireNormalized(t, negate(term(col, mixed, a)), negate(logical(or, lengthZero(col, eq), comparison(col, eq, a))))
	requireNormalized(t, negate(term(col, a, b)), negate(logical(or, comparison(col, eq, a), comparison(col, eq, b))))

	floats := &planpb.ColumnInfo{FieldId: 201, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float, Nullable: true}
	x, y := arrayLiteral(floats.ElementType, floating(1.5)), arrayLiteral(floats.ElementType, floating(2.5))
	requireNormalized(t, term(floats, x, y), logical(or, comparison(floats, eq, x), comparison(floats, eq, y)))
}
