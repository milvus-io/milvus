package translation_test

import (
	"math"
	"math/big"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func jsonSchema(t *testing.T) *typeutil.SchemaHelper {
	t.Helper()
	schema, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "j", DataType: schemapb.DataType_JSON}}})
	require.NoError(t, err)
	return schema
}

func jsonColumn() *planpb.ColumnInfo {
	return &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_JSON, NestedPath: []string{"p", "nested"}}
}

func TestJSONComparisonRoundTrip(t *testing.T) {
	schema := jsonSchema(t)
	ctx := runtime.SharedFunctionContext()
	translator := translation.NewTranslator(schema, ctx)
	for _, value := range []*semantics.Value{
		semantics.NewInteger(semantics.Int64Type, 9007199254740993),
		semantics.NewInteger(semantics.Int64Type, math.MinInt64),
		semantics.NewInteger(semantics.Int64Type, math.MaxInt64),
		semantics.NewFloat(semantics.Float64Type, 10.5),
		semantics.NewFloat(semantics.Float64Type, 1.00000001),
		semantics.NewFloat(semantics.Float64Type, math.Copysign(0, -1)),
		semantics.NewFloat(semantics.Float64Type, math.Inf(1)),
		semantics.NewFloat(semantics.Float64Type, math.NaN()),
		semantics.NewVarChar(semantics.NewVarCharType(nil, false), "abc"),
		semantics.NewBool(semantics.BoolType, true),
	} {
		for _, op := range []planpb.OpType{planpb.OpType_Equal, planpb.OpType_NotEqual, planpb.OpType_GreaterThan, planpb.OpType_LessEqual} {
			t.Run(value.String()+"/"+op.String(), func(t *testing.T) {
				column := jsonColumn()
				column.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
				source := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: op, Value: value.GetGenericValue(), TemplateVariableName: "bound"}}}
				snapshot := proto.Clone(source)
				result, err := translator.FromExpr(source, semantics.BoolType)
				ordered := op != planpb.OpType_Equal && op != planpb.OpType_NotEqual
				if ordered && (value.Type().Kind() == schemapb.DataType_Bool || value.Type().Kind() == schemapb.DataType_Double && math.IsNaN(value.Float())) {
					require.Nil(t, result)
					require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
					return
				}
				require.NoError(t, err)
				require.IsType(t, &expressions.CallExpression{}, result)
				require.True(t, result.Type().Equal(semantics.BoolTypeNullable))
				reference := result.ChildAt(0).(*expressions.ReferenceExpression)
				require.True(t, reference.Type().Nullable())
				require.True(t, proto.Equal(column, reference.ColumnInfo()))
				if value.Type().Kind() == schemapb.DataType_Int64 || value.Type().Kind() == schemapb.DataType_Double {
					require.True(t, reference.Type().IsJSONNumeric())
				} else {
					require.True(t, reference.Type().EqualIgnoringOuterNullability(value.Type()))
				}
				literal := result.ChildAt(1).(*expressions.LiteralExpression)
				require.True(t, literal.Value().Equal(value))
				exported, err := result.ToExpr()
				require.NoError(t, err)
				require.True(t, proto.Equal(source, exported))
				require.True(t, proto.Equal(snapshot, source))
				optimized, err := orchestration.Optimize(source, schema, func(*planpb.Expr) error { return nil })
				require.NoError(t, err)
				require.True(t, proto.Equal(source, optimized))
				// Literal-first calls retain the exact payload and reverse native ordering.
				call := result.(*expressions.CallExpression)
				operator, _ := call.Operator()
				handle, err := ctx.ComparisonFunction(operator, literal.Type(), reference.Type())
				require.NoError(t, err)
				reversed, err := expressions.NewCallExpression(ctx, handle, []expressions.Expression{literal, reference})
				require.NoError(t, err)
				native, err := reversed.ToExpr()
				require.NoError(t, err)
				expectedOp := op
				if op == planpb.OpType_GreaterThan {
					expectedOp = planpb.OpType_LessThan
				}
				if op == planpb.OpType_LessEqual {
					expectedOp = planpb.OpType_GreaterEqual
				}
				require.Equal(t, expectedOp, native.GetUnaryRangeExpr().Op)
				require.True(t, proto.Equal(value.GetGenericValue(), native.GetUnaryRangeExpr().Value))
			})
		}
	}
	// Union support must not introduce general mixed-width scalar overloads.
	_, err := ctx.ComparisonFunction(fu.GreaterThan, semantics.Int8Type, semantics.Int64Type)
	require.Error(t, err)
}

func TestJSONRangesAndMembership(t *testing.T) {
	schema := jsonSchema(t)
	translator := translation.NewTranslator(schema, runtime.SharedFunctionContext())
	integer := semantics.NewInteger(semantics.Int64Type, 9007199254740993).GetGenericValue()
	floating := semantics.NewFloat(semantics.Float64Type, 9007199254740994).GetGenericValue()
	text := semantics.NewVarChar(semantics.NewVarCharType(nil, false), "abc").GetGenericValue()
	source := &planpb.Expr{Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{ColumnInfo: jsonColumn(), LowerValue: integer, UpperValue: floating, LowerInclusive: true}}}
	result, err := translator.FromExpr(source, semantics.BoolType)
	require.NoError(t, err)
	require.Equal(t, expressions.LogicalKind, result.Kind())
	require.Same(t, result.ChildAt(0).ChildAt(0), result.ChildAt(1).ChildAt(0))
	native, err := result.ToExpr()
	require.NoError(t, err)
	binary := native.GetBinaryExpr()
	require.NotNil(t, binary)
	require.Equal(t, planpb.OpType_GreaterEqual, binary.Left.GetUnaryRangeExpr().Op)
	require.True(t, proto.Equal(integer, binary.Left.GetUnaryRangeExpr().Value))
	require.Equal(t, planpb.OpType_LessThan, binary.Right.GetUnaryRangeExpr().Op)
	require.True(t, proto.Equal(floating, binary.Right.GetUnaryRangeExpr().Value))
	for _, values := range [][]*planpb.GenericValue{{integer}, {floating}, {text}, {integer, text, floating, integer}} {
		source := &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: jsonColumn(), Values: values}}}
		result, err := translator.FromExpr(source, semantics.BoolType)
		require.NoError(t, err)
		require.Equal(t, expressions.SpecialFormKind, result.Kind())
		require.NoError(t, expressions.CheckSanity(result))
		native, err := result.ToExpr()
		require.NoError(t, err)
		var collected []*planpb.GenericValue
		var visit func(*planpb.Expr)
		visit = func(expr *planpb.Expr) {
			if binary := expr.GetBinaryExpr(); binary != nil {
				require.Equal(t, planpb.BinaryExpr_LogicalOr, binary.Op)
				visit(binary.Left)
				visit(binary.Right)
				return
			}
			term := expr.GetTermExpr()
			require.NotNil(t, term)
			require.True(t, proto.Equal(source.GetTermExpr().ColumnInfo, term.ColumnInfo))
			for _, v := range term.Values {
				require.IsType(t, term.Values[0].Val, v.Val)
			}
			collected = append(collected, term.Values...)
		}
		visit(native)
		require.Len(t, collected, len(values))
		used := make([]bool, len(collected))
		for _, expected := range values {
			found := false
			for i, actual := range collected {
				if !used[i] && proto.Equal(expected, actual) {
					used[i] = true
					found = true
					break
				}
			}
			require.True(t, found, "missing literal %s", expected)
		}
		optimized, err := orchestration.Optimize(source, schema, func(*planpb.Expr) error { return nil })
		require.NoError(t, err)
		if len(values) == 1 {
			// Singleton membership lowers to equality, matching the legacy term
			// visitor; the multi-value union IN stays an OR of homogeneous terms.
			comparison := optimized.GetUnaryRangeExpr()
			require.NotNil(t, comparison, "singleton JSON IN should lower to ==")
			require.Equal(t, planpb.OpType_Equal, comparison.GetOp())
			require.True(t, proto.Equal(source.GetTermExpr().ColumnInfo, comparison.ColumnInfo))
			require.True(t, proto.Equal(values[0], comparison.Value))
		} else {
			require.True(t, proto.Equal(native, optimized))
		}
		imported, err := translator.FromExpr(native, semantics.BoolType)
		require.NoError(t, err)
		again, err := imported.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(native, again))
	}
}

func TestJSONContextIdentityAndDenseRanges(t *testing.T) {
	schema := jsonSchema(t)
	column := jsonColumn()
	comparison := func(op planpb.OpType, value *semantics.Value) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: op, Value: value.GetGenericValue()}}}
	}
	number := comparison(planpb.OpType_GreaterThan, semantics.NewInteger(semantics.Int64Type, 10))
	text := comparison(planpb.OpType_Equal, semantics.NewVarChar(semantics.NewVarCharType(nil, false), "abc"))
	for _, right := range []*planpb.Expr{text, comparison(planpb.OpType_LessThan, semantics.NewFloat(semantics.Float64Type, 10.5))} {
		source := &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: number, Right: right}}}
		snapshot := proto.Clone(source)
		result, err := translation.NewTranslator(schema, runtime.SharedFunctionContext()).FromExpr(source, semantics.BoolType)
		require.NoError(t, err)
		leftRef := result.ChildAt(0).ChildAt(0).(*expressions.ReferenceExpression)
		rightRef := result.ChildAt(1).ChildAt(0).(*expressions.ReferenceExpression)
		require.True(t, leftRef.Type().IsJSONNumeric())
		require.Equal(t, right != text, leftRef.Equal(rightRef))
		require.True(t, proto.Equal(leftRef.ColumnInfo(), rightRef.ColumnInfo()))
		candidate, err := orchestration.Optimize(source, schema, func(*planpb.Expr) error { return nil })
		require.NoError(t, err)
		require.True(t, proto.Equal(source, candidate))
		require.True(t, proto.Equal(snapshot, source))
	}
}

func TestJSONUnsupportedScopesRemainRefused(t *testing.T) {
	schema := jsonSchema(t)
	for _, edit := range []func(*planpb.ColumnInfo){
		func(c *planpb.ColumnInfo) { c.NestedPath = nil },
		func(c *planpb.ColumnInfo) { c.IsElementLevel = true },
	} {
		column := jsonColumn()
		edit(column)
		source := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: planpb.OpType_Equal, Value: semantics.NewInteger(semantics.Int64Type, 1).GetGenericValue()}}}
		result, err := translation.NewTranslator(schema, runtime.SharedFunctionContext()).FromExpr(source, semantics.BoolType)
		require.Nil(t, result)
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	}
}

func TestJSONDomainMerging(t *testing.T) {
	schema := jsonSchema(t)
	i := func(n int64) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: n}}
	}
	f := func(n float64) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: n}}
	}
	s := func(v string) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: v}}
	}
	b := func(v bool) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: v}}
	}
	column := jsonColumn()
	cmp := func(op planpb.OpType, value *planpb.GenericValue) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: column, Op: op, Value: value}}}
	}
	in := func(values ...*planpb.GenericValue) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: column, Values: values}}}
	}
	and := func(left, right *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: left, Right: right}}}
	}
	or := func(left, right *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalOr, Left: left, Right: right}}}
	}
	not := func(child *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: child}}}
	}
	cases := []struct {
		name         string
		source, want *planpb.Expr
	}{
		{"stronger mixed lower bound", and(cmp(planpb.OpType_GreaterThan, i(10)), cmp(planpb.OpType_GreaterThan, f(20.5))), cmp(planpb.OpType_GreaterThan, f(20.5))},
		{"exact integer beyond double precision", and(cmp(planpb.OpType_GreaterEqual, f(9007199254740992)), cmp(planpb.OpType_GreaterEqual, i(9007199254740993))), cmp(planpb.OpType_GreaterEqual, i(9007199254740993))},
		{"fractional gap survives", and(cmp(planpb.OpType_GreaterThan, i(10)), cmp(planpb.OpType_LessThan, i(11))), nil},
		{"contradiction preserves unknown", and(cmp(planpb.OpType_GreaterThan, i(100)), cmp(planpb.OpType_LessThan, i(50))), nil},
		{"numeric membership intersection", and(in(i(1), i(2), i(3)), cmp(planpb.OpType_GreaterThan, f(2.5))), cmp(planpb.OpType_Equal, i(3))},
		{"mixed membership intersection", and(in(i(1), f(2.5)), cmp(planpb.OpType_GreaterThan, i(1))), cmp(planpb.OpType_Equal, f(2.5))},
		{"points are not an integer interval", or(cmp(planpb.OpType_Equal, i(1)), cmp(planpb.OpType_Equal, i(2))), in(i(1), i(2))},
		{"overlapping ranges", or(and(cmp(planpb.OpType_GreaterThan, i(10)), cmp(planpb.OpType_LessThan, i(20))), and(cmp(planpb.OpType_GreaterThan, i(15)), cmp(planpb.OpType_LessThan, i(30)))), and(cmp(planpb.OpType_GreaterThan, i(10)), cmp(planpb.OpType_LessThan, i(30)))},
		{"equivalent numeric points", or(cmp(planpb.OpType_Equal, i(1)), cmp(planpb.OpType_Equal, f(1))), cmp(planpb.OpType_Equal, i(1))},
		{"NaN retained by inequality", and(cmp(planpb.OpType_NotEqual, i(1)), cmp(planpb.OpType_NotEqual, i(2))), nil},
		{"nullable union under NOT", not(or(or(and(cmp(planpb.OpType_GreaterThan, i(4)), cmp(planpb.OpType_LessThan, i(8))), and(cmp(planpb.OpType_GreaterEqual, i(0)), cmp(planpb.OpType_LessEqual, i(3)))), and(cmp(planpb.OpType_GreaterThan, i(2)), cmp(planpb.OpType_LessEqual, i(6))))), not(and(cmp(planpb.OpType_GreaterEqual, i(0)), cmp(planpb.OpType_LessThan, i(8))))},
		{"negated ranges preserve NaN", or(not(cmp(planpb.OpType_LessThan, i(1))), not(cmp(planpb.OpType_LessThan, f(2.5)))), not(cmp(planpb.OpType_LessThan, i(1)))},
		{"string range strengthening", and(cmp(planpb.OpType_GreaterThan, s("a")), cmp(planpb.OpType_GreaterThan, s("b"))), cmp(planpb.OpType_GreaterThan, s("b"))},
		{"string membership intersection", and(in(s("a"), s("b")), cmp(planpb.OpType_GreaterThan, s("a"))), cmp(planpb.OpType_Equal, s("b"))},
		{"bool equality intersection", and(in(b(true), b(false)), cmp(planpb.OpType_Equal, b(true))), cmp(planpb.OpType_Equal, b(true))},
		{"shared column contexts reduce independently", and(and(cmp(planpb.OpType_GreaterThan, i(10)), cmp(planpb.OpType_GreaterThan, f(20.5))), and(cmp(planpb.OpType_GreaterThan, s("a")), cmp(planpb.OpType_GreaterThan, s("b")))), and(cmp(planpb.OpType_GreaterThan, f(20.5)), cmp(planpb.OpType_GreaterThan, s("b")))},
		{"shared column OR contexts reduce independently", or(or(cmp(planpb.OpType_GreaterThan, i(10)), cmp(planpb.OpType_GreaterThan, i(20))), or(cmp(planpb.OpType_GreaterThan, s("a")), cmp(planpb.OpType_GreaterThan, s("b")))), or(cmp(planpb.OpType_GreaterThan, i(10)), cmp(planpb.OpType_GreaterThan, s("a")))},
		{"different contexts stay distinct", and(cmp(planpb.OpType_GreaterThan, i(10)), cmp(planpb.OpType_Equal, s("a"))), nil},
	}
	samples := []*planpb.GenericValue{nil, {}, {Val: &planpb.GenericValue_ArrayVal{ArrayVal: &planpb.Array{}}}, b(true), b(false), s("a"), s("b"), s("z"), i(math.MinInt64), i(math.MaxInt64), i(0), i(1), i(2), i(3), f(1.5), f(2.5), i(10), f(10.5), i(11), i(15), i(20), f(20.5), i(30), i(50), i(100), i(9007199254740992), i(9007199254740993), f(9007199254740994), f(math.Copysign(0, -1)), f(math.Inf(-1)), f(math.Inf(1)), f(math.NaN())}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := proto.Clone(tc.source)
			got, err := orchestration.Optimize(tc.source, schema, func(*planpb.Expr) error { return nil })
			require.NoError(t, err)
			expected := tc.want
			if expected == nil {
				expected = tc.source
			}
			require.True(t, proto.Equal(expected, got), "expected %s, got %s", expected, got)
			require.True(t, proto.Equal(snapshot, tc.source))
			for _, value := range samples {
				require.Equal(t, jsonPredicateTruth(t, tc.source, value), jsonPredicateTruth(t, got, value), "value=%s", value)
				require.Equal(t, jsonPredicateTruth(t, not(tc.source), value), jsonPredicateTruth(t, not(got), value), "NOT value=%s", value)
			}
		})
	}
}

// Evaluates the logical JSON contract independently of optimizer sets and function lookup.
// -1 is UNKNOWN, including missing/null paths and incompatible JSON kinds.
func jsonPredicateTruth(t *testing.T, expr *planpb.Expr, value *planpb.GenericValue) int {
	t.Helper()
	if node := expr.GetUnaryExpr(); node != nil {
		result := jsonPredicateTruth(t, node.Child, value)
		if result < 0 {
			return -1
		}
		return 1 - result
	}
	if node := expr.GetBinaryExpr(); node != nil {
		left, right := jsonPredicateTruth(t, node.Left, value), jsonPredicateTruth(t, node.Right, value)
		if node.Op == planpb.BinaryExpr_LogicalAnd {
			if left == 0 || right == 0 {
				return 0
			}
			if left < 0 || right < 0 {
				return -1
			}
			return 1
		}
		if left == 1 || right == 1 {
			return 1
		}
		if left < 0 || right < 0 {
			return -1
		}
		return 0
	}
	compare := func(bound *planpb.GenericValue, op planpb.OpType) int {
		numeric := func(v *planpb.GenericValue) bool {
			switch v.GetVal().(type) {
			case *planpb.GenericValue_Int64Val, *planpb.GenericValue_FloatVal:
				return true
			}
			return false
		}
		order := 0
		if numeric(value) && numeric(bound) {
			rational := func(v *planpb.GenericValue) *big.Rat {
				if n, ok := v.Val.(*planpb.GenericValue_Int64Val); ok {
					return new(big.Rat).SetInt64(n.Int64Val)
				}
				return new(big.Rat).SetFloat64(v.GetFloatVal())
			}
			x, xFloat := value.GetVal().(*planpb.GenericValue_FloatVal)
			y, yFloat := bound.GetVal().(*planpb.GenericValue_FloatVal)
			if xFloat && math.IsNaN(x.FloatVal) || yFloat && math.IsNaN(y.FloatVal) {
				if op == planpb.OpType_NotEqual {
					return 1
				}
				return 0
			}
			if xFloat && math.IsInf(x.FloatVal, 0) {
				if yFloat && x.FloatVal == y.FloatVal {
					order = 0
				} else if math.IsInf(x.FloatVal, -1) {
					order = -1
				} else {
					order = 1
				}
			} else if yFloat && math.IsInf(y.FloatVal, 0) {
				if math.IsInf(y.FloatVal, -1) {
					order = 1
				} else {
					order = -1
				}
			} else {
				order = rational(value).Cmp(rational(bound))
			}
		} else {
			switch x := value.GetVal().(type) {
			case *planpb.GenericValue_StringVal:
				y, ok := bound.GetVal().(*planpb.GenericValue_StringVal)
				if !ok {
					return -1
				}
				order = strings.Compare(x.StringVal, y.StringVal)
			case *planpb.GenericValue_BoolVal:
				y, ok := bound.GetVal().(*planpb.GenericValue_BoolVal)
				if !ok {
					return -1
				}
				if x.BoolVal != y.BoolVal {
					if x.BoolVal {
						order = 1
					} else {
						order = -1
					}
				}
			default:
				return -1
			}
		}
		matched := false
		switch op {
		case planpb.OpType_Equal:
			matched = order == 0
		case planpb.OpType_NotEqual:
			matched = order != 0
		case planpb.OpType_GreaterThan:
			matched = order > 0
		case planpb.OpType_GreaterEqual:
			matched = order >= 0
		case planpb.OpType_LessThan:
			matched = order < 0
		case planpb.OpType_LessEqual:
			matched = order <= 0
		default:
			t.Fatalf("unexpected comparison %s", op)
		}
		if matched {
			return 1
		}
		return 0
	}
	if node := expr.GetUnaryRangeExpr(); node != nil {
		return compare(node.Value, node.Op)
	}
	if node := expr.GetTermExpr(); node != nil {
		result := 0
		for _, bound := range node.Values {
			next := compare(bound, planpb.OpType_Equal)
			if next == 1 {
				return 1
			}
			if next < 0 {
				result = -1
			}
		}
		return result
	}
	t.Fatalf("unexpected JSON oracle input %s", expr)
	return -1
}
