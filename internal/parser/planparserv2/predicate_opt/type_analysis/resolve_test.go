package type_analysis

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestResolveContextDomains(t *testing.T) {
	integer := &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 9007199254740993}}
	floating := &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: 2.5}}
	text := &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "a"}}
	boolean := &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: true}}
	nan := &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: math.NaN()}}
	column := jsonPath()
	unary := func(op planpb.OpType, value *planpb.GenericValue) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: op, Value: value}}}
	}
	interval := func(lower, upper *planpb.GenericValue) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{ColumnInfo: column, LowerValue: lower, UpperValue: upper}}}
	}
	membership := func(values ...*planpb.GenericValue) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: column, Values: values}}}
	}
	numeric := semantics.JSONNumericDomain.WithNullability(true)
	reverse := membership(integer)
	reverse.GetTermExpr().IsInField = true
	cases := []struct {
		name string
		expr *planpb.Expr
		want *semantics.Type
	}{
		{"exact integer comparison", unary(planpb.OpType_GreaterThan, integer), numeric},
		{"fractional comparison", unary(planpb.OpType_LessEqual, floating), numeric},
		{"string comparison", unary(planpb.OpType_Equal, text), semantics.NewVarCharType(nil, true)},
		{"bool equality", unary(planpb.OpType_NotEqual, boolean), semantics.BoolTypeNullable},
		{"bool ordering refused", unary(planpb.OpType_GreaterThan, boolean), nil},
		{"mixed numeric range", interval(integer, floating), numeric},
		{"conflicting range", interval(integer, text), nil},
		{"nan bound refused", interval(integer, nan), nil},
		{"nan equality typed", unary(planpb.OpType_Equal, nan), numeric},
		{"heterogeneous membership", membership(integer, text), semantics.NewUnionType([]*semantics.Type{numeric, semantics.NewVarCharType(nil, false)}, true)},
		{"integer membership", membership(integer, integer), numeric},
		{"mixed numeric membership", membership(floating, integer, floating), numeric},
		{"invalid trailing candidate", membership(text, boolean, integer, floating, &planpb.GenericValue{}), nil},
		{"reverse membership unresolved", reverse, nil},
		{"empty membership unresolved", membership(), nil},
		{"unbound comparison", unary(planpb.OpType_Equal, nil), nil},
		{"prefix", unary(planpb.OpType_PrefixMatch, text), semantics.NewVarCharType(nil, true)},
		{"invalid prefix", unary(planpb.OpType_PrefixMatch, integer), nil},
		{"arithmetic from computed peer", arithmetic(planpb.ArithOpType_Add, columnExpr(column), arithmetic(planpb.ArithOpType_Mul, valueExpr(integer), valueExpr(floating))), semantics.Float64TypeNullable},
		{"reverse arithmetic", arithmetic(planpb.ArithOpType_Add, valueExpr(integer), columnExpr(column)), semantics.Int64TypeNullable},
		{"floating modulo refused", arithmetic(planpb.ArithOpType_Mod, columnExpr(column), valueExpr(floating)), nil},
		{"unknown call", &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionName: "unknown", FunctionParameters: []*planpb.Expr{columnExpr(column)}}}}, nil},
		{"bare path", columnExpr(column), nil},
		{"array length preserves json", arithmetic(planpb.ArithOpType_ArrayLength, columnExpr(column), nil), semantics.NewScalarType(schemapb.DataType_JSON, true)},
		{"exists preserves json", &planpb.Expr{Expr: &planpb.Expr_ExistsExpr{ExistsExpr: &planpb.ExistsExpr{Info: column}}}, semantics.NewScalarType(schemapb.DataType_JSON, true)},
		{"null preserves json", &planpb.Expr{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: column, Op: planpb.NullExpr_IsNull}}}, semantics.NewScalarType(schemapb.DataType_JSON, true)},
		{"lowered arithmetic", &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{ColumnInfo: column, ArithOp: planpb.ArithOpType_Add, RightOperand: integer, Op: planpb.OpType_GreaterThan, Value: integer}}}, semantics.Int64TypeNullable},
		{"conflicting lowered comparison", &planpb.Expr{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{ColumnInfo: column, ArithOp: planpb.ArithOpType_Add, RightOperand: integer, Op: planpb.OpType_GreaterThan, Value: text}}}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := proto.Clone(tc.expr)
			var inference TypeInference
			err := inference.Infer(tc.expr)
			if tc.want == nil {
				require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
				require.Empty(t, inference.resolvedTypes)
				require.Empty(t, inference.constraints)
				require.Empty(t, inference.knownTypes)
			} else {
				require.NoError(t, err)
				got, found := inference.ResolvedType(column, tc.expr)
				require.True(t, found)
				require.True(t, tc.want.Equal(got), "want %s, got %s", tc.want, got)
				require.Len(t, inference.resolvedTypes[column], 1)
			}
			require.True(t, proto.Equal(before, tc.expr))
		})
	}
}

// Union equality ignores order, so check the alternatives directly.
func TestJSONMembershipDomainOrder(t *testing.T) {
	column := jsonPath()
	text := &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "a"}}
	boolean := &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: true}}
	number := &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: 2.5}}
	expr := &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{
		ColumnInfo: column, Values: []*planpb.GenericValue{text, number, text, boolean, number},
	}}}
	var inference TypeInference
	require.NoError(t, inference.Infer(expr))
	typ, ok := inference.ResolvedType(column, expr)
	require.True(t, ok)
	var kinds []schemapb.DataType
	for _, alternative := range typ.Alternatives() {
		kinds = append(kinds, alternative.Kind())
	}
	require.Equal(t, []schemapb.DataType{schemapb.DataType_VarChar, schemapb.DataType_Int64, schemapb.DataType_Double, schemapb.DataType_Bool}, kinds)
}

func TestResolveSharedColumnPerContext(t *testing.T) {
	column := jsonPath()
	numeric := comparison(column)
	text := comparison(column)
	text.GetUnaryRangeExpr().Value = &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "a"}}
	root := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalOr, Left: numeric, Right: text}}}
	var inference TypeInference
	require.NoError(t, inference.Infer(root))
	n, ok := inference.ResolvedType(column, numeric)
	require.True(t, ok)
	s, ok := inference.ResolvedType(column, text)
	require.True(t, ok)
	require.True(t, n.IsUnion())
	require.True(t, s.Equal(semantics.NewVarCharType(nil, true)))
	require.Len(t, inference.resolvedTypes[column], 2)
	inference.constraints[column] = append(inference.constraints[column], inference.constraints[column][0])
	require.NoError(t, inference.Resolve())
	require.Len(t, inference.resolvedTypes[column], 2)
	root.GetBinaryExpr().Left, root.GetBinaryExpr().Right = text, numeric
	require.NoError(t, inference.Infer(root))
	reversed, _ := inference.ResolvedType(column, numeric)
	require.True(t, n.Equal(reversed))
	root.GetBinaryExpr().Right = columnExpr(column)
	// A standalone leaf use in a logical operation has no scalar typing rule.
	require.Error(t, inference.Infer(root))
	require.Empty(t, inference.resolvedTypes)
}

func TestResolveFailureIsAtomic(t *testing.T) {
	first, second := jsonPath(), jsonPath()
	supported := comparison(first)
	unsupported := &planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionName: "unknown", FunctionParameters: []*planpb.Expr{columnExpr(second)}}}}
	root := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Left: supported, Right: unsupported}}}
	var inference TypeInference
	require.NoError(t, inference.Infer(supported))
	require.NoError(t, inference.Collect(root))
	require.ErrorIs(t, inference.Resolve(), merr.ErrServiceUnimplemented)
	require.Empty(t, inference.resolvedTypes)
	require.Len(t, inference.constraints, 2)
	require.NoError(t, inference.Infer(supported))
	require.Len(t, inference.resolvedTypes, 1)
}

func TestResolveCollectedContextAssertions(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("requires debug assertions")
	}
	column, unrelated := jsonPath(), jsonPath()
	contexts := []*planpb.Expr{
		comparison(unrelated),
		{Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{ColumnInfo: unrelated}}},
		{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: unrelated}}},
		{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{ColumnInfo: unrelated}}},
		{Expr: &planpb.Expr_ExistsExpr{ExistsExpr: &planpb.ExistsExpr{Info: unrelated}}},
		{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: unrelated}}},
		{Expr: &planpb.Expr_JsonContainsExpr{JsonContainsExpr: &planpb.JSONContainsExpr{ColumnInfo: unrelated}}},
		arithmetic(planpb.ArithOpType_Add, columnExpr(unrelated), columnExpr(unrelated)),
		arithmetic(planpb.ArithOpType_ArrayLength, columnExpr(unrelated), columnExpr(column)),
	}
	var inference TypeInference
	for _, context := range contexts {
		require.Panics(t, func() { inference.resolveContext(column, context) })
	}
	require.Panics(t, func() { inference.resolveContext(column, nil) })
	require.Panics(t, func() { inference.resolveContext(nil, comparison(column)) })
}
