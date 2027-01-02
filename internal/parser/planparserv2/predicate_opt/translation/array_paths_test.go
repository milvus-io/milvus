package translation_test

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func arraySchema(t *testing.T, kind schemapb.DataType, nullable bool) (*typeutil.SchemaHelper, *planpb.ColumnInfo) {
	t.Helper()
	schema, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
		FieldID: 100, Name: "a", DataType: schemapb.DataType_Array, ElementType: kind, Nullable: nullable,
		TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "16"}},
	}}})
	require.NoError(t, err)
	return schema, &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Array, ElementType: kind, Nullable: nullable, NestedPath: []string{"0"}}
}

func arrayComparison(column *planpb.ColumnInfo, op planpb.OpType, value *planpb.GenericValue) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: op, Value: value}}}
}

func TestIndexedArrayRoundTrip(t *testing.T) {
	for _, value := range []*semantics.Value{
		semantics.NewBool(semantics.BoolType, true),
		semantics.NewInteger(semantics.Int8Type, 7), semantics.NewInteger(semantics.Int16Type, 7),
		semantics.NewInteger(semantics.Int32Type, 7), semantics.NewInteger(semantics.Int64Type, 7),
		semantics.NewFloat(semantics.Float32Type, 1.5), semantics.NewFloat(semantics.Float64Type, 1.5),
		semantics.NewVarChar(semantics.NewVarCharType(nil, false), "abc"),
	} {
		for _, nullable := range []bool{false, true} {
			t.Run(value.Type().String()+"/"+strconv.FormatBool(nullable), func(t *testing.T) {
				schema, column := arraySchema(t, value.Type().Kind(), nullable)
				column.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
				translator := translation.NewTranslator(schema, runtime.SharedFunctionContext())
				for _, source := range []*planpb.Expr{
					arrayComparison(column, planpb.OpType_Equal, value.GetGenericValue()),
					{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: column, Values: []*planpb.GenericValue{value.GetGenericValue()}}}},
				} {
					snapshot := proto.Clone(source)
					result, err := translator.FromExpr(source, semantics.BoolType)
					require.NoError(t, err)
					require.True(t, result.Type().Nullable())
					ref := result.ChildAt(0).(*expressions.ReferenceExpression)
					require.True(t, ref.Type().Nullable())
					require.Equal(t, expressions.NewIndexComponent(0), ref.PathComponentAt(0))
					if value.Type().Kind() == schemapb.DataType_VarChar {
						bound, ok := ref.Type().MaxBytes()
						require.True(t, ok)
						require.Equal(t, uint64(16), bound)
					}
					exported, err := result.ToExpr()
					require.NoError(t, err)
					require.True(t, proto.Equal(snapshot, exported))
					require.True(t, proto.Equal(snapshot, source))
				}
			})
		}
	}
}

func TestIndexedArrayFloatNarrowing(t *testing.T) {
	schema, column := arraySchema(t, schemapb.DataType_Float, false)
	column.NestedPath = []string{"0"}
	source := arrayComparison(column, planpb.OpType_Equal, semantics.NewFloat(semantics.Float64Type, 0.1).GetGenericValue())
	before := proto.Clone(source)
	result, err := orchestration.Optimize(source, schema, func(*planpb.Expr) error { return nil })
	require.NoError(t, err)
	want := arrayComparison(column, planpb.OpType_Equal, semantics.NewFloat(semantics.Float32Type, float64(float32(0.1))).GetGenericValue())
	require.True(t, proto.Equal(want, result))
	require.True(t, proto.Equal(before, source))
}

func TestIndexedArrayAdmissionLimits(t *testing.T) {
	i := func(n int64) *planpb.GenericValue {
		return semantics.NewInteger(semantics.Int64Type, n).GetGenericValue()
	}
	for _, tc := range []struct {
		name  string
		kind  schemapb.DataType
		path  []string
		value *planpb.GenericValue
	}{
		{"multiple indexes", schemapb.DataType_Int64, []string{"0", "1"}, i(1)},
		{"narrow integer", schemapb.DataType_Int8, []string{"0"}, i(200)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema, column := arraySchema(t, tc.kind, false)
			column.NestedPath = tc.path
			source := arrayComparison(column, planpb.OpType_Equal, tc.value)
			snapshot := proto.Clone(source)
			_, err := orchestration.Optimize(source, schema, func(*planpb.Expr) error { return nil })
			require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
			require.True(t, proto.Equal(snapshot, source))
		})
	}
	schema, column := arraySchema(t, schemapb.DataType_Int64, false)
	translator := translation.NewTranslator(schema, runtime.SharedFunctionContext())
	for _, index := range []string{"2147483648", "9223372036854775807"} {
		column.NestedPath = []string{index}
		result, err := translator.FromExpr(arrayComparison(column, planpb.OpType_Equal, i(1)), nil)
		require.NoError(t, err)
		exported, err := result.ToExpr()
		require.NoError(t, err)
		require.Equal(t, index, exported.GetUnaryRangeExpr().ColumnInfo.NestedPath[0])
	}
	column.NestedPath = []string{"0"}
	comparison, err := translator.FromExpr(arrayComparison(column, planpb.OpType_Equal, i(1)), nil)
	require.NoError(t, err)
	_, err = expressions.NewSpecialFormExpression(expressions.IsNull, []expressions.Expression{comparison.ChildAt(0)}).ToExpr()
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)

	column.NestedPath = []string{"0"}
	for _, source := range []*planpb.Expr{
		{Expr: &planpb.Expr_NullExpr{NullExpr: &planpb.NullExpr{ColumnInfo: column, Op: planpb.NullExpr_IsNull}}},
		{Expr: &planpb.Expr_CompareExpr{CompareExpr: &planpb.CompareExpr{LeftColumnInfo: column, RightColumnInfo: column, Op: planpb.OpType_Equal}}},
		{Expr: &planpb.Expr_BinaryArithOpEvalRangeExpr{BinaryArithOpEvalRangeExpr: &planpb.BinaryArithOpEvalRangeExpr{ColumnInfo: column, ArithOp: planpb.ArithOpType_Add, RightOperand: i(1), Op: planpb.OpType_Equal, Value: i(2)}}},
	} {
		_, err := translator.FromExpr(source, nil)
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	}
}

func TestIndexedArrayDomainMerge(t *testing.T) {
	schema, column := arraySchema(t, schemapb.DataType_Int64, false)
	i := func(n int64) *planpb.GenericValue {
		return semantics.NewInteger(semantics.Int64Type, n).GetGenericValue()
	}
	bound := func(op planpb.OpType, n int64) *planpb.Expr { return arrayComparison(column, op, i(n)) }
	and := func(a, b *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: a, Right: b}}}
	}
	or := func(a, b *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalOr, Left: a, Right: b}}}
	}
	interval := func(lo, hi int64) *planpb.Expr {
		return and(bound(planpb.OpType_GreaterEqual, lo), bound(planpb.OpType_LessEqual, hi))
	}
	different := proto.Clone(column).(*planpb.ColumnInfo)
	different.NestedPath = []string{"1"}
	for _, tc := range []struct {
		name             string
		source, expected *planpb.Expr
	}{
		{"stronger bound", and(bound(planpb.OpType_GreaterThan, 10), bound(planpb.OpType_GreaterThan, 20)), bound(planpb.OpType_GreaterThan, 20)},
		{"weaker bound", or(bound(planpb.OpType_GreaterThan, 10), bound(planpb.OpType_GreaterThan, 20)), bound(planpb.OpType_GreaterEqual, 11)},
		{"membership", or(bound(planpb.OpType_Equal, 1), bound(planpb.OpType_Equal, 3)), &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: column, Values: []*planpb.GenericValue{i(1), i(3)}}}}},
		{"compact interval union", or(interval(4, 6), or(interval(0, 3), interval(8, 9))), or(interval(0, 6), interval(8, 9))},
		{"bounded range", &planpb.Expr{Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{ColumnInfo: column, LowerValue: i(10), UpperValue: i(20)}}}, nil},
		{"contradiction retains unknown", and(bound(planpb.OpType_GreaterThan, 10), bound(planpb.OpType_LessThan, 0)), nil},
		{"negated contradiction", &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: and(bound(planpb.OpType_GreaterThan, 10), bound(planpb.OpType_LessThan, 0))}}}, nil},
		{"different indexes", and(bound(planpb.OpType_GreaterThan, 10), arrayComparison(different, planpb.OpType_LessThan, i(5))), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := orchestration.Optimize(tc.source, schema, func(*planpb.Expr) error { return nil })
			require.NoError(t, err)
			if tc.expected != nil {
				require.True(t, proto.Equal(tc.expected, got), "got %v", got)
			}
			p := func(n int64) *int64 { return &n }
			for value := int64(-1); value <= 10; value++ {
				row := []*int64{p(value)}
				require.Equal(t, evalArrayPredicate(t, tc.source, row), evalArrayPredicate(t, got, row), "value=%d", value)
			}
			for _, row := range [][]*int64{nil, {}, {nil}, {p(-1)}, {p(1)}, {p(3)}, {p(15)}, {p(25), p(2)}} {
				require.Equal(t, evalArrayPredicate(t, tc.source, row), evalArrayPredicate(t, got, row))
			}
		})
	}
}

// Models native comparison/IN missing-element semantics independently of optimizer typing.
func evalArrayPredicate(t *testing.T, expr *planpb.Expr, row []*int64) int {
	t.Helper()
	truth := func(v bool) int {
		if v {
			return 1
		}
		return 0
	}
	if b := expr.GetBinaryExpr(); b != nil {
		a, c := evalArrayPredicate(t, b.Left, row), evalArrayPredicate(t, b.Right, row)
		if b.Op == planpb.BinaryExpr_LogicalAnd {
			if a == 0 || c == 0 {
				return 0
			}
			if a < 0 || c < 0 {
				return -1
			}
			return 1
		}
		if a == 1 || c == 1 {
			return 1
		}
		if a < 0 || c < 0 {
			return -1
		}
		return 0
	}
	if u := expr.GetUnaryExpr(); u != nil {
		v := evalArrayPredicate(t, u.Child, row)
		if v < 0 {
			return v
		}
		return 1 - v
	}
	if expr.GetAlwaysTrueExpr() != nil {
		return 1
	}
	if v := expr.GetValueExpr(); v != nil {
		return truth(v.Value.GetBoolVal())
	}
	var column *planpb.ColumnInfo
	if u := expr.GetUnaryRangeExpr(); u != nil {
		column = u.ColumnInfo
	} else if b := expr.GetBinaryRangeExpr(); b != nil {
		column = b.ColumnInfo
	} else if in := expr.GetTermExpr(); in != nil {
		column = in.ColumnInfo
		if len(in.Values) == 0 {
			return 0
		}
	}
	require.NotNil(t, column, "unexpected predicate %v", expr)
	index, err := strconv.ParseInt(column.NestedPath[0], 10, 64)
	require.NoError(t, err)
	if index >= int64(len(row)) || row[index] == nil {
		return -1
	}
	value := *row[index]
	if b := expr.GetBinaryRangeExpr(); b != nil {
		return truth((value > b.LowerValue.GetInt64Val() || b.LowerInclusive && value == b.LowerValue.GetInt64Val()) &&
			(value < b.UpperValue.GetInt64Val() || b.UpperInclusive && value == b.UpperValue.GetInt64Val()))
	}
	if u := expr.GetUnaryRangeExpr(); u != nil {
		switch u.Op {
		case planpb.OpType_Equal:
			return truth(value == u.Value.GetInt64Val())
		case planpb.OpType_GreaterThan:
			return truth(value > u.Value.GetInt64Val())
		case planpb.OpType_GreaterEqual:
			return truth(value >= u.Value.GetInt64Val())
		case planpb.OpType_LessEqual:
			return truth(value <= u.Value.GetInt64Val())
		case planpb.OpType_LessThan:
			return truth(value < u.Value.GetInt64Val())
		}
	}
	if in := expr.GetTermExpr(); in != nil {
		for _, v := range in.Values {
			if value == v.GetInt64Val() {
				return 1
			}
		}
		return 0
	}
	t.Fatalf("unexpected predicate %v", expr)
	return 0
}
