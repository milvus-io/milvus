package type_analysis

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func valueExpr(value *planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: value}}}
}

func arithmetic(op planpb.ArithOpType, left, right *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_BinaryArithExpr{BinaryArithExpr: &planpb.BinaryArithExpr{
		Op: op, Left: left, Right: right,
	}}}
}

func TestKnownTypesBottomUp(t *testing.T) {
	integer := columnExpr(&planpb.ColumnInfo{DataType: schemapb.DataType_Int16, Nullable: true})
	literal := valueExpr(&planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 23}})
	sum := arithmetic(planpb.ArithOpType_Add, integer, literal)
	floating := columnExpr(&planpb.ColumnInfo{DataType: schemapb.DataType_Float})
	product := arithmetic(planpb.ArithOpType_Mul, sum, floating)
	reference := columnExpr(jsonPath())
	root := &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{
		FunctionName: "unregistered", FunctionParameters: []*planpb.Expr{reference, product},
	}}}
	before := proto.Clone(root)
	var inference TypeInference
	require.NoError(t, inference.Collect(root))
	for expr, expected := range map[*planpb.Expr]*semantics.Type{
		integer: semantics.Int16TypeNullable, literal: semantics.Int64Type,
		sum: semantics.Int64TypeNullable, floating: semantics.Float32Type,
		product: semantics.Float64TypeNullable,
	} {
		require.NotNil(t, inference.knownTypes[expr])
		require.True(t, expected.Equal(inference.knownTypes[expr]))
	}
	require.NotContains(t, inference.knownTypes, reference)
	require.NotContains(t, inference.knownTypes, root)
	require.Same(t, root, inference.constraints[reference.GetColumnExpr().GetInfo()][0].Context)
	require.True(t, proto.Equal(before, root))
}

func TestKnownTypeRules(t *testing.T) {
	integer := valueExpr(&planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 2}})
	floating := valueExpr(&planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: 1.5}})
	nullableColumn := &planpb.ColumnInfo{DataType: schemapb.DataType_Int64, Nullable: true}
	nullableComparison := comparison(nullableColumn)
	cases := []struct {
		name     string
		expr     *planpb.Expr
		expected *semantics.Type
	}{
		{"bool literal", valueExpr(&planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: true}}), semantics.BoolType},
		{"string literal", valueExpr(&planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "abc"}}), semantics.NewVarCharType(nil, false)},
		{"nan type", valueExpr(&planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: math.NaN()}}), semantics.Float64Type},
		{"unbound value", valueExpr(nil), nil},
		{"array literal", valueExpr(&planpb.GenericValue{Val: &planpb.GenericValue_ArrayVal{ArrayVal: &planpb.Array{}}}), nil},
		{"varchar needs schema", columnExpr(&planpb.ColumnInfo{DataType: schemapb.DataType_VarChar}), nil},
		{"legacy string", columnExpr(&planpb.ColumnInfo{DataType: schemapb.DataType_String, Nullable: true}), semantics.NewVarCharType(nil, true)},
		{"whole json", columnExpr(&planpb.ColumnInfo{DataType: schemapb.DataType_JSON}), semantics.NewScalarType(schemapb.DataType_JSON, false)},
		{"json path", columnExpr(jsonPath()), nil},
		{"array element", columnExpr(&planpb.ColumnInfo{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, NestedPath: []string{"0"}}), nil},
		{"integer division", arithmetic(planpb.ArithOpType_Div, integer, integer), semantics.Int64Type},
		{"mixed addition", arithmetic(planpb.ArithOpType_Add, integer, floating), semantics.Float64Type},
		{"integer modulo", arithmetic(planpb.ArithOpType_Mod, integer, integer), semantics.Int64Type},
		{"float modulo unresolved", arithmetic(planpb.ArithOpType_Mod, integer, floating), nil},
		{"bitwise", arithmetic(planpb.ArithOpType_BitXor, integer, integer), semantics.Int64Type},
		{"unknown operator", arithmetic(planpb.ArithOpType(999), integer, integer), nil},
		{"json arithmetic unresolved", arithmetic(planpb.ArithOpType_Add, columnExpr(jsonPath()), integer), nil},
		{"array length", arithmetic(planpb.ArithOpType_ArrayLength, columnExpr(&planpb.ColumnInfo{DataType: schemapb.DataType_Array, Nullable: true}), nil), semantics.Int64TypeNullable},
		{"json length", arithmetic(planpb.ArithOpType_ArrayLength, columnExpr(jsonPath()), nil), semantics.Int64TypeNullable},
		{"scalar comparison", comparison(&planpb.ColumnInfo{DataType: schemapb.DataType_Int64}), semantics.BoolType},
		{"nullable comparison", nullableComparison, semantics.BoolTypeNullable},
		{"json comparison", comparison(jsonPath()), semantics.BoolTypeNullable},
		{"null test", &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: nullableColumn, Op: planpb.NullExpr_IsNull}}}, semantics.BoolType},
		{"not", &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: nullableComparison}}}, semantics.BoolTypeNullable},
		{"logical", &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: nullableComparison, Right: comparison(jsonPath())}}}, semantics.BoolTypeNullable},
		{"logical unknown child", &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionName: "unknown"}}}}}}, nil},
		{"opaque value set", &planpb.Expr{Expr: &planpb.Expr_ValueSetExpr{ValueSetExpr: &planpb.ValueSetExpr{
			ColumnInfo: &planpb.ColumnInfo{DataType: schemapb.DataType_Int64},
		}}}, semantics.BoolTypeNullable},
		{"opaque match", &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{Predicate: nullableComparison}}}, semantics.BoolTypeNullable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var inference TypeInference
			require.NoError(t, inference.Collect(tc.expr))
			actual, found := inference.knownTypes[tc.expr]
			if tc.expected == nil {
				require.False(t, found)
			} else {
				require.True(t, found)
				require.True(t, tc.expected.Equal(actual), "expected %s, got %s", tc.expected, actual)
			}
		})
	}
}
