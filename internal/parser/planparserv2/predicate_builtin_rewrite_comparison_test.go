package planparserv2

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	cr "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	builtin "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestBuiltinRewriteFromParser(t *testing.T) {
	params := paramtable.Get()
	serving := &params.ProxyCfg.EnablePredicateOptimization
	native := &params.CommonCfg.EnabledOptimizeExpr
	servingBefore, nativeBefore := serving.GetValue(), native.GetValue()
	require.NoError(t, params.Save(serving.Key, "false"))
	t.Cleanup(func() {
		require.NoError(t, params.Save(serving.Key, servingBefore))
		require.NoError(t, params.Save(native.Key, nativeBefore))
	})
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "x", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 102, Name: "items", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
	}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	evaluator := rewritePlanEvaluator{scalar: inPlanEvaluator{fieldID: 101, nullable: true}, arrayFieldID: 102}
	rows := []rewriteSemanticRow{
		{scalar: inSemanticRow{value: 0}, array: []int64{1}},
		{scalar: inSemanticRow{value: 1}},
		{scalar: inSemanticRow{value: 2}, array: []int64{1}},
		{scalar: inSemanticRow{value: 3}, array: []int64{2}},
		{scalar: inSemanticRow{null: true}, array: []int64{1}},
	}

	tests := []struct {
		name, text       string
		want             []inTruth
		opaqueArithmetic bool
	}{
		{"redundant membership", "x in [1] and x in [1, 2]", []inTruth{inFalse, inTrue, inFalse, inFalse, inUnknown}, false},
		{"redundant bounds", "x > 1 and x > 2", []inTruth{inFalse, inFalse, inFalse, inTrue, inUnknown}, false},
		{"contradiction", "x > 1 and x <= 1", []inTruth{inFalse, inFalse, inFalse, inFalse, inUnknown}, false},
		{"tautology", "x > 1 or x <= 1", []inTruth{inTrue, inTrue, inTrue, inTrue, inUnknown}, false},
		{"range", "1 <= x < 3", []inTruth{inFalse, inTrue, inTrue, inFalse, inUnknown}, false},
		{"nullable guard", "x is not null and x > 1", []inTruth{inFalse, inFalse, inTrue, inTrue, inFalse}, false},
		{"nullable disjunction", "x is null or x > 1", []inTruth{inFalse, inFalse, inTrue, inTrue, inTrue}, false},
		{"negated guard", "not (x in [1] and x in [1, 2])", []inTruth{inTrue, inFalse, inTrue, inTrue, inUnknown}, false},
		{"array membership", "array_contains_any(items, [1]) and x > 1", []inTruth{inFalse, inFalse, inTrue, inFalse, inUnknown}, false},
		{"opaque arithmetic", "x > 1 and (x > 0 and x + 1 > 2)", []inTruth{inFalse, inFalse, inTrue, inTrue, inUnknown}, true},
	}
	for _, nativeEnabled := range []bool{false, true} {
		require.NoError(t, params.Save(native.Key, fmt.Sprint(nativeEnabled)))
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s/native=%t", test.name, nativeEnabled), func(t *testing.T) {
				source, err := ParseExpr(helper, test.text, nil)
				require.NoError(t, err)
				before, schemaBefore := proto.Clone(source), proto.Clone(schema)

				builtInValidations := 0
				candidate, err := builtin.Optimize(source, helper, func(candidate *planpb.Expr) error {
					builtInValidations++
					return validateElementFilterPlacement(candidate)
				})
				require.NoError(t, err)
				require.NotNil(t, candidate)
				require.Equal(t, 1, builtInValidations)
				require.True(t, proto.Equal(before, source))
				require.True(t, proto.Equal(schemaBefore, schema))

				if !nativeEnabled && test.name == "redundant membership" {
					require.NotNil(t, source.GetBinaryExpr())
					equal := candidate.GetUnaryRangeExpr()
					require.NotNil(t, equal)
					require.Equal(t, planpb.OpType_Equal, equal.GetOp())
					require.Equal(t, int64(101), equal.GetColumnInfo().GetFieldId())
					require.True(t, equal.GetColumnInfo().GetNullable())
					require.Equal(t, int64(1), equal.GetValue().GetInt64Val())
				}
				if test.name == "array membership" {
					original := source.GetBinaryExpr().GetLeft().GetJsonContainsExpr()
					builtInArray := candidate.GetBinaryExpr().GetLeft().GetJsonContainsExpr()
					require.NotNil(t, original)
					require.NotNil(t, builtInArray)
					require.Equal(t, planpb.JSONContainsExpr_ContainsAny, original.GetOp())
					expected := proto.Clone(original).(*planpb.JSONContainsExpr)
					expected.Op = planpb.JSONContainsExpr_Contains
					require.True(t, proto.Equal(expected, builtInArray))
				}
				if test.opaqueArithmetic {
					originalOpaque := findArithmeticPredicates(source)
					optimizedOpaque := findArithmeticPredicates(candidate)
					require.Len(t, originalOpaque, 1)
					require.Len(t, optimizedOpaque, 1)
					require.True(t, proto.Equal(originalOpaque[0], optimizedOpaque[0]))
					if !nativeEnabled {
						scalar := candidate.GetBinaryExpr().GetLeft().GetUnaryRangeExpr()
						require.NotNil(t, scalar)
						require.Equal(t, planpb.OpType_GreaterThan, scalar.GetOp())
						require.Equal(t, int64(1), scalar.GetValue().GetInt64Val())
					}
				}
				plans := map[string]*planpb.Expr{"original": source, "built-in": candidate}
				for name, plan := range plans {
					for i, row := range rows {
						got, err := evaluator.eval(plan, row)
						require.NoError(t, err, "%s: %v", name, plan)
						require.Equal(t, test.want[i], got, "%s row=%+v plan=%v", name, row, plan)
					}
				}
			})
		}
	}
}

func TestBuiltinExceptionalSemantics(t *testing.T) {
	params := paramtable.Get()
	serving := &params.ProxyCfg.EnablePredicateOptimization
	native := &params.CommonCfg.EnabledOptimizeExpr
	servingBefore, nativeBefore := serving.GetValue(), native.GetValue()
	require.NoError(t, params.Save(serving.Key, "false"))
	t.Cleanup(func() {
		require.NoError(t, params.Save(serving.Key, servingBefore))
		require.NoError(t, params.Save(native.Key, nativeBefore))
	})
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "x", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 102, Name: "items", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 103, Name: "f", DataType: schemapb.DataType_Double, Nullable: true},
		{FieldID: 104, Name: "doc", DataType: schemapb.DataType_JSON},
	}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	evaluator := rewritePlanEvaluator{
		scalar:       inPlanEvaluator{fieldID: 101, nullable: true},
		arrayFieldID: 102, arrayNullable: true, floatFieldID: 103, jsonFieldID: 104,
	}
	arrayRows := []rewriteSemanticRow{
		{scalar: inSemanticRow{null: true}, arrayNull: true},
		{scalar: inSemanticRow{value: 2}, arrayNull: true, keyPresent: true},
		{scalar: inSemanticRow{value: 0}, array: []int64{1, 2}, keyPresent: true},
		{scalar: inSemanticRow{value: 2}},
		{scalar: inSemanticRow{value: 2}, array: []int64{1}, keyPresent: true},
		{scalar: inSemanticRow{value: 2}, array: []int64{1, 2, 2}, keyPresent: true},
	}
	intRows := []rewriteSemanticRow{
		{scalar: inSemanticRow{value: math.MinInt64}},
		{scalar: inSemanticRow{value: 0}},
		{scalar: inSemanticRow{value: 9007199254740992}},
		{scalar: inSemanticRow{value: 9007199254740993}},
		{scalar: inSemanticRow{value: math.MaxInt64}},
		{scalar: inSemanticRow{null: true}},
	}
	floatRows := []rewriteSemanticRow{
		{float: math.Inf(-1)},
		{float: -1},
		{float: math.Copysign(0, -1)},
		{float: 0},
		{float: 1},
		{float: math.Inf(1)},
		{float: math.NaN()},
		{floatNull: true},
	}
	tests := []struct {
		name, text     string
		rows           []rewriteSemanticRow
		want           []inTruth
		builtinRefusal string
	}{
		{"nullable array contains", "array_contains(items, 1) and x > 1", arrayRows, []inTruth{inUnknown, inUnknown, inFalse, inFalse, inTrue, inTrue}, ""},
		{"nullable array any", "array_contains_any(items, [1, 2]) and x > 1", arrayRows, []inTruth{inUnknown, inUnknown, inFalse, inFalse, inTrue, inTrue}, ""},
		{"negated array any", "not array_contains_any(items, [1, 2]) or x is null", arrayRows, []inTruth{inTrue, inUnknown, inFalse, inTrue, inFalse, inFalse}, ""},
		{"nullable array guard", "items is null or array_contains(items, 1)", arrayRows, []inTruth{inTrue, inTrue, inTrue, inFalse, inTrue, inTrue}, "unsupported reference domain Array"},
		{"opaque contains all", "array_contains_all(items, [1, 2]) and x > 1", arrayRows, []inTruth{inUnknown, inUnknown, inFalse, inFalse, inFalse, inTrue}, ""},
		{"opaque existence", `exists doc["key"] and x > 1`, arrayRows, []inTruth{inFalse, inTrue, inFalse, inFalse, inTrue, inTrue}, ""},
		{"large integers", "x > 9007199254740992 and x != 9223372036854775807", intRows, []inTruth{inFalse, inFalse, inFalse, inTrue, inFalse, inUnknown}, ""},
		{"minimum integer", "x < -9223372036854775807", intRows, []inTruth{inTrue, inFalse, inFalse, inFalse, inFalse, inUnknown}, ""},
		{"float excluded middle", "f > 0.0 or f <= 0.0", floatRows, []inTruth{inTrue, inTrue, inTrue, inTrue, inTrue, inTrue, inFalse, inUnknown}, ""},
		{"float redundant bounds", "f > -1.0 and f > 0.0", floatRows, []inTruth{inFalse, inFalse, inFalse, inFalse, inTrue, inTrue, inFalse, inUnknown}, ""},
		{"float zero", "f >= 0.0 and f <= 0.0", floatRows, []inTruth{inFalse, inFalse, inTrue, inTrue, inFalse, inFalse, inFalse, inUnknown}, ""},
		{"float not equal", "f != 0.0", floatRows, []inTruth{inTrue, inTrue, inFalse, inFalse, inTrue, inTrue, inTrue, inUnknown}, ""},
		{"float range", "-1.0 <= f < 1.0", floatRows, []inTruth{inFalse, inTrue, inTrue, inTrue, inFalse, inFalse, inFalse, inUnknown}, ""},
	}
	for _, nativeEnabled := range []bool{false, true} {
		require.NoError(t, params.Save(native.Key, fmt.Sprint(nativeEnabled)))
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s/native=%t", test.name, nativeEnabled), func(t *testing.T) {
				source, err := ParseExpr(helper, test.text, nil)
				require.NoError(t, err)
				before, schemaBefore := proto.Clone(source), proto.Clone(schema)
				plans := map[string]*planpb.Expr{"original": source}
				candidate, err := builtin.Optimize(source, helper, validateElementFilterPlacement)
				if test.builtinRefusal != "" {
					require.ErrorContains(t, err, test.builtinRefusal)
					require.Nil(t, candidate)
				} else {
					require.NoError(t, err)
					require.NotNil(t, candidate)
					if !nativeEnabled && test.name == "float redundant bounds" {
						require.False(t, proto.Equal(source, candidate), "expected an actual float rewrite")
					}
					plans["built-in"] = candidate
				}
				require.True(t, proto.Equal(before, source))
				require.True(t, proto.Equal(schemaBefore, schema))
				for name, plan := range plans {
					for i, row := range test.rows {
						got, err := evaluator.eval(plan, row)
						require.NoError(t, err, "%s: %v", name, plan)
						require.Equal(t, test.want[i], got, "%s row=%+v plan=%v", name, row, plan)
					}
				}
			})
		}
	}
}

type rewriteSemanticRow struct {
	scalar     inSemanticRow
	array      []int64
	arrayNull  bool
	float      float64
	floatNull  bool
	keyPresent bool
}

type rewritePlanEvaluator struct {
	scalar        inPlanEvaluator
	arrayFieldID  int64
	arrayNullable bool
	floatFieldID  int64
	jsonFieldID   int64
}

func (e rewritePlanEvaluator) eval(expr *planpb.Expr, row rewriteSemanticRow) (inTruth, error) {
	switch node := expr.GetExpr().(type) {
	case *planpb.Expr_UnaryExpr:
		if node.UnaryExpr.GetOp() != planpb.UnaryExpr_Not {
			return inFalse, fmt.Errorf("unsupported unary op: %v", node.UnaryExpr.GetOp())
		}
		value, err := e.eval(node.UnaryExpr.GetChild(), row)
		return inTrue - value, err
	case *planpb.Expr_BinaryExpr:
		left, err := e.eval(node.BinaryExpr.GetLeft(), row)
		if err != nil {
			return inFalse, err
		}
		right, err := e.eval(node.BinaryExpr.GetRight(), row)
		if err != nil {
			return inFalse, err
		}
		switch node.BinaryExpr.GetOp() {
		case planpb.BinaryExpr_LogicalAnd:
			return min(left, right), nil
		case planpb.BinaryExpr_LogicalOr:
			return max(left, right), nil
		default:
			return inFalse, fmt.Errorf("unsupported binary op: %v", node.BinaryExpr.GetOp())
		}
	case *planpb.Expr_NullExpr:
		predicate := node.NullExpr
		null := row.scalar.null
		if predicate.GetColumnInfo().GetFieldId() == e.arrayFieldID && e.arrayFieldID != 0 {
			if err := e.checkArrayColumn(predicate.GetColumnInfo()); err != nil {
				return inFalse, err
			}
			null = row.arrayNull
		} else if err := e.scalar.column(predicate.GetColumnInfo()); err != nil {
			return inFalse, err
		}
		switch predicate.GetOp() {
		case planpb.NullExpr_IsNull:
			return inTruthOf(null), nil
		case planpb.NullExpr_IsNotNull:
			return inTruthOf(!null), nil
		default:
			return inFalse, fmt.Errorf("unsupported null op: %v", predicate.GetOp())
		}
	case *planpb.Expr_JsonContainsExpr:
		predicate := node.JsonContainsExpr
		if err := e.checkArrayColumn(predicate.GetColumnInfo()); err != nil {
			return inFalse, err
		}
		if predicate.GetOp() != planpb.JSONContainsExpr_Contains && predicate.GetOp() != planpb.JSONContainsExpr_ContainsAny &&
			predicate.GetOp() != planpb.JSONContainsExpr_ContainsAll {
			return inFalse, fmt.Errorf("unsupported array operation: %v", predicate.GetOp())
		}
		if len(predicate.GetElements()) == 0 || predicate.GetOp() == planpb.JSONContainsExpr_Contains && len(predicate.GetElements()) != 1 {
			return inFalse, fmt.Errorf("unsupported array candidates: %v", predicate.GetElements())
		}
		matched := predicate.GetOp() == planpb.JSONContainsExpr_ContainsAll
		for _, candidate := range predicate.GetElements() {
			value, err := inIntValue(candidate)
			if err != nil {
				return inFalse, err
			}
			found := false
			for _, element := range row.array {
				found = found || element == value
			}
			if predicate.GetOp() == planpb.JSONContainsExpr_ContainsAll {
				matched = matched && found
			} else {
				matched = matched || found
			}
		}
		if row.arrayNull {
			return inUnknown, nil
		}
		return inTruthOf(matched), nil
	case *planpb.Expr_ExistsExpr:
		info := node.ExistsExpr.GetInfo()
		if info == nil || info.GetFieldId() != e.jsonFieldID || e.jsonFieldID == 0 ||
			info.GetDataType() != schemapb.DataType_JSON || len(info.GetNestedPath()) != 1 || info.GetNestedPath()[0] != "key" {
			return inFalse, fmt.Errorf("unsupported exists column: %v", info)
		}
		return inTruthOf(row.keyPresent), nil
	case *planpb.Expr_UnaryRangeExpr:
		predicate := node.UnaryRangeExpr
		if predicate.GetColumnInfo().GetFieldId() == e.floatFieldID && e.floatFieldID != 0 {
			return e.floatCompare(predicate.GetColumnInfo(), predicate.GetOp(), predicate.GetValue(), row)
		}
	case *planpb.Expr_BinaryRangeExpr:
		predicate := node.BinaryRangeExpr
		if predicate.GetColumnInfo().GetFieldId() == e.floatFieldID && e.floatFieldID != 0 {
			lower, upper := planpb.OpType_GreaterThan, planpb.OpType_LessThan
			if predicate.GetLowerInclusive() {
				lower = planpb.OpType_GreaterEqual
			}
			if predicate.GetUpperInclusive() {
				upper = planpb.OpType_LessEqual
			}
			left, err := e.floatCompare(predicate.GetColumnInfo(), lower, predicate.GetLowerValue(), row)
			if err != nil {
				return inFalse, err
			}
			right, err := e.floatCompare(predicate.GetColumnInfo(), upper, predicate.GetUpperValue(), row)
			return min(left, right), err
		}
	}
	return e.scalar.eval(expr, row.scalar)
}

func (e rewritePlanEvaluator) checkArrayColumn(column *planpb.ColumnInfo) error {
	if e.arrayFieldID == 0 || column == nil || column.GetFieldId() != e.arrayFieldID ||
		column.GetDataType() != schemapb.DataType_Array || column.GetElementType() != schemapb.DataType_Int64 || column.GetNullable() != e.arrayNullable {
		return fmt.Errorf("unsupported array column: %v", column)
	}
	return nil
}

func (e rewritePlanEvaluator) floatCompare(column *planpb.ColumnInfo, op planpb.OpType, value *planpb.GenericValue, row rewriteSemanticRow) (inTruth, error) {
	if column == nil || column.GetFieldId() != e.floatFieldID || column.GetDataType() != schemapb.DataType_Double || !column.GetNullable() {
		return inFalse, fmt.Errorf("unsupported float column: %v", column)
	}
	operand, ok := value.GetVal().(*planpb.GenericValue_FloatVal)
	if !ok {
		return inFalse, fmt.Errorf("expected floating value: %v", value)
	}
	if row.floatNull {
		return inUnknown, nil
	}
	var matched bool
	switch op {
	case planpb.OpType_Equal:
		matched = row.float == operand.FloatVal
	case planpb.OpType_NotEqual:
		matched = row.float != operand.FloatVal
	case planpb.OpType_LessThan:
		matched = row.float < operand.FloatVal
	case planpb.OpType_LessEqual:
		matched = row.float <= operand.FloatVal
	case planpb.OpType_GreaterThan:
		matched = row.float > operand.FloatVal
	case planpb.OpType_GreaterEqual:
		matched = row.float >= operand.FloatVal
	default:
		return inFalse, fmt.Errorf("unsupported float comparison: %v", op)
	}
	return inTruthOf(matched), nil
}

func findArithmeticPredicates(expr *planpb.Expr) []*planpb.Expr {
	var found []*planpb.Expr
	walkExpr(expr, func(node *planpb.Expr) bool {
		if node.GetBinaryArithOpEvalRangeExpr() != nil {
			found = append(found, node)
		}
		return false
	})
	return found
}

func TestBuiltinServingParserSwitch(t *testing.T) {
	params := paramtable.Get()
	serving := &params.ProxyCfg.EnablePredicateOptimization
	previous := serving.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(serving.Key, previous)) })
	helper := newTestSchemaHelper(t)
	require.NoError(t, params.Save(serving.Key, "false"))
	baseline, err := ParseExpr(helper, "Int64Field > 7", nil)
	require.NoError(t, err)
	candidate := alwaysTrueExpr()
	calls := 0
	patch := mockey.Mock(builtin.Optimize).To(func(source *planpb.Expr, schema *typeutil.SchemaHelper, validate func(*planpb.Expr) error) (*planpb.Expr, error) {
		calls++
		require.Same(t, helper, schema)
		require.True(t, proto.Equal(baseline, source))
		require.NoError(t, validate(source))
		nested := &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{
			Op: planpb.UnaryExpr_Not, Child: &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{}}},
		}}}
		require.Error(t, validate(nested))
		return candidate, nil
	}).Build()
	defer patch.UnPatch()

	for _, initial := range []bool{false, true} {
		require.NoError(t, params.Save(serving.Key, fmt.Sprint(initial)))
		calls = 0
		got, err := parseExprInner(helper, "Int64Field > 7", nil, &ParserVisitorArgs{OnParsedExpr: func(*planpb.Expr) {
			require.NoError(t, params.Save(serving.Key, fmt.Sprint(!initial)))
		}})
		require.NoError(t, err)
		if initial {
			require.Equal(t, 1, calls)
			require.Same(t, candidate, got)
		} else {
			require.Zero(t, calls)
			require.True(t, proto.Equal(baseline, got))
		}
		calls = 0
		got, err = ParseExpr(helper, "Int64Field > 7", nil)
		require.NoError(t, err)
		if initial {
			require.Zero(t, calls)
			require.True(t, proto.Equal(baseline, got))
		} else {
			require.Equal(t, 1, calls)
			require.Same(t, candidate, got)
		}
	}
}

func TestBuiltinServingCachedMembership(t *testing.T) {
	configureExprCache(t, "true", "2")
	helper := newTestSchemaHelper(t)
	params := paramtable.Get()
	flag := &params.ProxyCfg.EnablePredicateOptimization
	previous := flag.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(flag.Key, previous)) })

	const query = "Int64Field in [3, 3]"
	var cached any
	for _, enabled := range []string{"true", "false", "true"} {
		require.NoError(t, params.Save(flag.Key, enabled))
		got, err := ParseExpr(helper, query, nil)
		require.NoError(t, err)
		ast, ok := exprCache().get(query)
		require.True(t, ok)
		if cached == nil {
			cached = ast
		} else {
			require.Same(t, cached, ast)
		}
		if enabled == "true" {
			require.Equal(t, planpb.OpType_Equal, got.GetUnaryRangeExpr().GetOp())
			require.Equal(t, int64(3), got.GetUnaryRangeExpr().GetValue().GetInt64Val())
		} else {
			values := got.GetTermExpr().GetValues()
			require.Len(t, values, 1)
			require.Equal(t, int64(3), values[0].GetInt64Val())
		}
	}
}

func TestBuiltinServingActuallyRewrites(t *testing.T) {
	params := paramtable.Get()
	serving, native := &params.ProxyCfg.EnablePredicateOptimization, &params.CommonCfg.EnabledOptimizeExpr
	servingBefore, nativeBefore := serving.GetValue(), native.GetValue()
	t.Cleanup(func() {
		require.NoError(t, params.Save(serving.Key, servingBefore))
		require.NoError(t, params.Save(native.Key, nativeBefore))
	})
	require.NoError(t, params.Save(native.Key, "false"))
	require.NoError(t, params.Save(serving.Key, "false"))
	helper := newTestSchemaHelper(t)
	const query = "Int64Field in [1] and Int64Field in [1, 2]"
	source, err := ParseExpr(helper, query, nil)
	require.NoError(t, err)
	require.NotNil(t, source.GetBinaryExpr())
	require.NoError(t, params.Save(serving.Key, "true"))
	served, err := ParseExpr(helper, query, nil)
	require.NoError(t, err)
	equal := served.GetUnaryRangeExpr()
	require.NotNil(t, equal)
	require.Equal(t, planpb.OpType_Equal, equal.GetOp())
	require.Equal(t, int64(1), equal.GetValue().GetInt64Val())
}

func TestOptionalMembershipPreparation(t *testing.T) {
	helper := newTestSchemaHelper(t)
	flag := &paramtable.Get().ProxyCfg.EnablePredicateOptimization
	ints := &schemapb.TemplateArrayValue{Data: &schemapb.TemplateArrayValue_LongData{LongData: &schemapb.LongArray{Data: []int64{3, 1, 3}}}}
	strs := &schemapb.TemplateArrayValue{Data: &schemapb.TemplateArrayValue_StringData{StringData: &schemapb.StringArray{Data: []string{"b", "a", "b"}}}}
	bools := &schemapb.TemplateArrayValue{Data: &schemapb.TemplateArrayValue_BoolData{BoolData: &schemapb.BoolArray{Data: []bool{true, false, true}}}}
	for _, tc := range []struct {
		field, list, optimized string
		bound                  *schemapb.TemplateArrayValue
	}{
		{"VarCharField", `["b", "a", "b"]`, `VarCharField in ["a", "b"]`, strs},
		{"BoolField", "[true, false, true]", "true", bools},
		{`JSONField["key"]`, "[3, 1, 3]", `JSONField["key"] in [1, 3]`, ints},
		{"ArrayField[0]", "[3, 1, 3]", "ArrayField[0] in [1, 3]", ints},
	} {
		for _, list := range []string{tc.list, "{values}"} {
			query := tc.field + " in " + list
			t.Run(query, func(t *testing.T) {
				bindings := map[string]*schemapb.TemplateValue{
					"values": {Val: &schemapb.TemplateValue_ArrayVal{ArrayVal: tc.bound}},
				}
				old := flag.SwapTempValue("false")
				t.Cleanup(func() { flag.SwapTempValue(old) })
				var bound *planpb.Expr
				source, err := parseExprInner(helper, query, bindings, &ParserVisitorArgs{OnParsedExpr: func(e *planpb.Expr) {
					bound = proto.CloneOf(e)
				}})
				require.NoError(t, err)
				require.Len(t, bound.GetTermExpr().GetValues(), 3)
				require.True(t, proto.Equal(bound, source), "bound %s, got %s", bound, source)

				flag.SwapTempValue("true")
				got, err := ParseExpr(helper, query, bindings)
				require.NoError(t, err)
				want, err := ParseExprTemplate(helper, tc.optimized, nil)
				require.NoError(t, err)
				if list == "{values}" {
					// The optimized term keeps the whole-list redaction name so
					// caller-supplied values stay elided from explain/log output.
					// Compare the prepared membership with that hint removed.
					got = proto.Clone(got).(*planpb.Expr)
					got.IsTemplate = false
					if term := got.GetTermExpr(); term != nil {
						term.TemplateVariableName = ""
					}
				}
				require.True(t, proto.Equal(want, got), "want %s, got %s", want, got)
			})
		}
	}
}

func TestBuiltinServingParserOutcomes(t *testing.T) {
	params := paramtable.Get()
	serving := &params.ProxyCfg.EnablePredicateOptimization
	previous := serving.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(serving.Key, previous)) })
	helper := newTestSchemaHelper(t)
	for _, test := range []struct {
		name, text string
		values     map[string]*schemapb.TemplateValue
		fault      string
	}{
		{"accepted", "Int64Field > 1 and Int64Field > 2", nil, ""},
		{"import failure", "Int64Field in [7]", nil, "import"},
		{"sanity failure", "Int64Field in [7]", nil, "sanity"},
		{"last pass failure", "Int64Field in [7] and BoolField == true", nil, "rewrite"},
		{"export failure after singleton lowering", "Int64Field in [7]", nil, "export"},
		{"deep validation failure", strings.Repeat("Int64Field > 0 and ", 256) + "Int64Field in [7]", nil, "validation"},
		{"empty array with sibling", "ArrayField == [] and Int64Field in [1]", nil, ""},
		{"bound empty array with sibling", "ArrayField != {empty} and Int64Field in [1]", map[string]*schemapb.TemplateValue{
			"empty": {Val: &schemapb.TemplateValue_ArrayVal{ArrayVal: &schemapb.TemplateArrayValue{}}},
		}, ""},
		{"empty array validation failure", "ArrayField != [] and Int64Field in [1]", nil, "validation"},
		{"nonempty array fallback", "ArrayField not in [[], [1]]", nil, "unsupported"},
		{"duplicate strings", `VarCharField in ["b", "a", "b"]`, nil, ""},
		{"duplicate strings validation failure", `VarCharField in ["b", "a", "b"]`, nil, "validation"},
		{"duplicate strings fallback", `VarCharField in ["b", "a", "b"] and JSONField["key"] == [1]`, nil, "unsupported"},
		{"duplicate booleans", "BoolField in [true, false, true]", nil, ""},
		{"duplicate JSON integers", `JSONField["key"] in [3, 1, 3]`, nil, ""},
		{"duplicate subscript integers", "ArrayField[0] in [3, 1, 3]", nil, ""},
		{"JSON singleton", `JSONField["key"] in [1]`, nil, ""},
		{"mixed JSON with array", `JSONField["key"] not in [1, "v", [2]]`, nil, "unsupported"},
		{"mixed JSON validation failure", `JSONField["key"] in [1, "v"]`, nil, "validation"},
		{"json comparison", `JSONField["key"] == 1`, nil, ""},
		{"unsupported", `JSONField["key"] == [1]`, nil, "unsupported"},
		{"negated array fallback", `not (JSONField["key"] == [1])`, nil, "unsupported"},
		{"constant fallback", `(true or Int64Field > 0) and JSONField["key"] == [1]`, nil, "unsupported"},
		{"constant validation failure", "(false and Int64Field > 0) and Int64Field > 5", nil, "validation"},
		{"negated equality validation failure", "not (Int64Field == 7)", nil, "validation"},
		{"bound template", "Int64Field > {threshold}", map[string]*schemapb.TemplateValue{
			"threshold": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 7}},
		}, ""},
		{"partial candidate", "Int64Field > 7", nil, "partial"},
		{"validation failure", "Int64Field > 7", nil, "validation"},
		{"missing candidate", "Int64Field > 7", nil, "missing"},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.NoError(t, params.Save(serving.Key, "false"))
			baseline, err := ParseExpr(helper, test.text, test.values)
			require.NoError(t, err)
			require.NoError(t, params.Save(serving.Key, "true"))
			var source, before, candidate *planpb.Expr
			var attemptErr error
			// Fail inside the real attempt, including after earlier passes have
			// lowered the singleton. Only the normalized source may escape.
			switch test.fault {
			case "import":
				defer mockey.Mock((*translation.Translator).FromExpr).Return(nil, merr.ErrServiceInternal).Build().UnPatch()
			case "sanity":
				defer mockey.Mock(expressions.CheckSanity).Return(merr.ErrServiceInternal).Build().UnPatch()
			case "rewrite":
				defer mockey.Mock((*cr.ArrayContainmentGroupingRewriter).RewriteLogical).Return(utils.Optional[expressions.Expression]{}, merr.ErrServiceInternal).Build().UnPatch()
			case "export":
				defer mockey.Mock((*expressions.CallExpression).ToExpr).Return(nil, merr.ErrServiceInternal).Build().UnPatch()
			}
			calls, validations := 0, 0
			var run func(*planpb.Expr, *typeutil.SchemaHelper, func(*planpb.Expr) error) (*planpb.Expr, error)
			patch := mockey.Mock(builtin.Optimize).Origin(&run).To(func(expr *planpb.Expr, schema *typeutil.SchemaHelper, validate func(*planpb.Expr) error) (*planpb.Expr, error) {
				calls++
				source, before = expr, proto.Clone(expr).(*planpb.Expr)
				if test.fault == "partial" {
					candidate = alwaysTrueExpr()
					return candidate, merr.ErrServiceInternal
				}
				if test.fault == "missing" {
					return nil, nil
				}
				candidate, attemptErr = run(expr, schema, func(candidate *planpb.Expr) error {
					validations++
					if err := validate(candidate); err != nil {
						return err
					}
					if test.fault == "validation" {
						return merr.ErrServiceInternal
					}
					return nil
				})
				return candidate, attemptErr
			}).Build()
			defer patch.UnPatch()
			got, err := ParseExpr(helper, test.text, test.values)
			require.NoError(t, err)
			require.Equal(t, 1, calls)
			require.True(t, proto.Equal(baseline, source))
			require.True(t, proto.Equal(before, source))
			if test.fault == "" {
				require.NoError(t, attemptErr)
				require.Equal(t, 1, validations)
				require.Same(t, candidate, got)
				require.NotSame(t, source, got)
			} else {
				require.Same(t, source, got)
				if test.fault == "partial" {
					require.NotSame(t, candidate, got)
				} else {
					require.Nil(t, candidate)
				}
				switch test.fault {
				case "import", "sanity", "rewrite", "export":
					require.ErrorIs(t, attemptErr, merr.ErrServiceInternal)
					require.ErrorContains(t, attemptErr, "predicate orchestration: "+test.fault)
					require.Zero(t, validations)
				case "validation":
					require.ErrorIs(t, attemptErr, merr.ErrServiceInternal)
					require.Equal(t, 1, validations)
				case "unsupported":
					require.ErrorIs(t, attemptErr, merr.ErrServiceUnimplemented)
					require.Zero(t, validations)
				}
			}
		})
	}
}

func TestBuiltinServingParserBypass(t *testing.T) {
	params := paramtable.Get()
	item := &params.ProxyCfg.EnablePredicateOptimization
	previous := item.GetValue()
	require.NoError(t, params.Save(item.Key, "true"))
	t.Cleanup(func() { require.NoError(t, params.Save(item.Key, previous)) })
	patch := mockey.Mock(builtin.Optimize).To(func(*planpb.Expr, *typeutil.SchemaHelper, func(*planpb.Expr) error) (*planpb.Expr, error) {
		t.Fatal("optimization must be bypassed")
		return nil, nil
	}).Build()
	defer patch.UnPatch()
	helper := newTestSchemaHelper(t)
	for _, text := range []string{"", " \t\n"} {
		got, err := ParseExpr(helper, text, nil)
		require.NoError(t, err)
		require.NotNil(t, got.GetAlwaysTrueExpr())
	}
	_, err := ParseExprTemplate(helper, "Int64Field > {threshold}", nil)
	require.NoError(t, err)
	_, err = ParseExpr(helper, "Int64Field > {threshold}", nil)
	require.Error(t, err)
	_, err = ParseExpr(helper, "Int64Field >", nil)
	require.Error(t, err)
	budget := &params.ProxyCfg.MaxMembershipFilterPlanSize
	oldBudget := budget.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(budget.Key, oldBudget)) })
	require.NoError(t, params.Save(budget.Key, "128"))
	_, err = ParseExpr(helper, "membership_match(Int64Field, {rb}, type=roaring)",
		map[string]*schemapb.TemplateValue{"rb": bytesTemplate(make([]byte, 4096))})
	require.ErrorIs(t, err, merr.ErrParameterTooLarge)
	_, err = ParseExpr(helper, `not element_filter(struct_array, $[sub_int] > 1)`, nil)
	require.Error(t, err)
}

func TestBuiltinServingScorerSwitchCapture(t *testing.T) {
	params := paramtable.Get()
	item := &params.ProxyCfg.EnablePredicateOptimization
	previous := item.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(item.Key, previous)) })
	helper := newTestSchemaHelper(t)
	for _, initial := range []bool{false, true} {
		t.Run(fmt.Sprint(initial), func(t *testing.T) {
			require.NoError(t, params.Save(item.Key, fmt.Sprint(initial)))
			var values []int64
			var run func(*planpb.Expr, *typeutil.SchemaHelper, func(*planpb.Expr) error) (*planpb.Expr, error)
			patch := mockey.Mock(builtin.Optimize).Origin(&run).To(func(source *planpb.Expr, schema *typeutil.SchemaHelper, validate func(*planpb.Expr) error) (*planpb.Expr, error) {
				values = append(values, source.GetUnaryRangeExpr().GetValue().GetInt64Val())
				return run(source, schema, validate)
			}).Build()
			defer patch.UnPatch()
			score := &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{{
				Type: schemapb.FunctionType_Rerank,
				Params: []*commonpb.KeyValuePair{
					{Key: "reranker", Value: "boost"},
					{Key: "filter", Value: "Int64Field < 20"},
					{Key: "weight", Value: "2"},
				},
			}}}
			observed := 0
			plan, err := CreateSearchPlanArgs(helper, "Int64Field > 7", "FloatVectorField", &planpb.QueryInfo{GroupByFieldId: -1}, nil, score, &ParserVisitorArgs{OnParsedExpr: func(*planpb.Expr) {
				observed++
				if observed == 1 {
					require.NoError(t, params.Save(item.Key, fmt.Sprint(!initial)))
				}
			}})
			require.NoError(t, err)
			require.Len(t, plan.GetScorers(), 1)
			require.Equal(t, 2, observed)
			expected := int64(20)
			if initial {
				expected = 7
			}
			require.Equal(t, []int64{expected}, values)
		})
	}
}
