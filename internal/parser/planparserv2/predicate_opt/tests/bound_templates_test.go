package tests

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/reconstruction"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/interpreter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Binding precedes optimization. Compare real bound inputs with literal controls,
// then evaluate scalar candidates against independent expectations, including NULL.
func TestBuiltinBoundTemplates(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "Int64Field", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 101, Name: "JSONField", DataType: schemapb.DataType_JSON},
	}})
	require.NoError(t, err)
	paramtable.Init()
	params := paramtable.Get()
	oldLegacy := params.CommonCfg.EnabledOptimizeExpr.SwapTempValue("false")
	oldBuiltin := params.ProxyCfg.EnablePredicateOptimization.SwapTempValue("false")
	t.Cleanup(func() {
		params.CommonCfg.EnabledOptimizeExpr.SwapTempValue(oldLegacy)
		params.ProxyCfg.EnablePredicateOptimization.SwapTempValue(oldBuiltin)
	})
	scalar := func(v int64) *schemapb.TemplateValue {
		return &schemapb.TemplateValue{Val: &schemapb.TemplateValue_Int64Val{Int64Val: v}}
	}
	ids := func(values ...int64) map[string]*schemapb.TemplateValue {
		return map[string]*schemapb.TemplateValue{"ids": {Val: &schemapb.TemplateValue_ArrayVal{ArrayVal: &schemapb.TemplateArrayValue{Data: &schemapb.TemplateArrayValue_LongData{LongData: &schemapb.LongArray{Data: values}}}}}}
	}
	for _, tc := range []struct {
		name, query, literal string
		values               map[string]*schemapb.TemplateValue
		want                 func(int64) bool
	}{
		{"union", `Int64Field in {ids} OR Int64Field == 424243`, `Int64Field >= 424241 AND Int64Field <= 424243`, ids(424242, 424241, 424242), func(v int64) bool { return v >= 424241 && v <= 424243 }},
		{"exclusion", `Int64Field in [424241,424242,424243] AND Int64Field not in {ids}`, `Int64Field in [424241,424243]`, ids(424242), func(v int64) bool { return v == 424241 || v == 424243 }},
		{"intersection", `Int64Field in {ids} AND Int64Field in [424242,424243]`, `Int64Field == 424242`, ids(424241, 424242), func(v int64) bool { return v == 424242 }},
		{"equal_names", `Int64Field == {x} AND Int64Field == {y}`, `Int64Field == 424242`, map[string]*schemapb.TemplateValue{"x": scalar(424242), "y": scalar(424242)}, func(v int64) bool { return v == 424242 }},
		{"term", `Int64Field in {ids}`, `Int64Field in [424241, 424242]`, ids(424241, 424242), func(v int64) bool { return v == 424241 || v == 424242 }},
		{"singleton", `Int64Field in {ids}`, `Int64Field in [424242]`, ids(424242), func(v int64) bool { return v == 424242 }},
		{"unary", `Int64Field == {x}`, `Int64Field == 424242`, map[string]*schemapb.TemplateValue{"x": scalar(424242)}, func(v int64) bool { return v == 424242 }},
		{"lower", `{lo} < Int64Field < 500000`, `424242 < Int64Field < 500000`, map[string]*schemapb.TemplateValue{"lo": scalar(424242)}, func(v int64) bool { return v > 424242 && v < 500000 }},
		{"upper", `0 < Int64Field < {hi}`, `0 < Int64Field < 424242`, map[string]*schemapb.TemplateValue{"hi": scalar(424242)}, func(v int64) bool { return v > 0 && v < 424242 }},
		{"operand", `Int64Field + {x} == 5`, `Int64Field + 424242 == 5`, map[string]*schemapb.TemplateValue{"x": scalar(424242)}, func(v int64) bool { return v+424242 == 5 }},
		{"value", `Int64Field + 1 == {x}`, `Int64Field + 1 == 424242`, map[string]*schemapb.TemplateValue{"x": scalar(424242)}, func(v int64) bool { return v+1 == 424242 }},
		{"json", `json_contains(JSONField, {x})`, `json_contains(JSONField, 424242)`, map[string]*schemapb.TemplateValue{"x": scalar(424242)}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params.ProxyCfg.EnablePredicateOptimization.SwapTempValue("false")
			source, err := parser.ParseExpr(helper, tc.query, tc.values)
			require.NoError(t, err)
			before := proto.Clone(source)
			validated := false
			candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { validated = true; return nil })
			require.NoError(t, err)
			require.True(t, validated)
			require.True(t, proto.Equal(before, source))
			params.ProxyCfg.EnablePredicateOptimization.SwapTempValue("true")
			served, err := parser.ParseExpr(helper, tc.query, tc.values)
			require.NoError(t, err)
			require.True(t, proto.Equal(candidate, served))
			control, err := parser.ParseExpr(helper, tc.literal, nil)
			require.NoError(t, err)
			if tc.want == nil {
				// JSON stays opaque; compare the executable payload independently of its name.
				require.True(t, proto.Equal(source, candidate))
				payload := proto.Clone(candidate.GetJsonContainsExpr()).(*planpb.JSONContainsExpr)
				payload.TemplateVariableName = ""
				require.True(t, proto.Equal(control.GetJsonContainsExpr(), payload))
				return
			}
			if tc.name == "singleton" {
				require.Equal(t, planpb.OpType_Equal, candidate.GetUnaryRangeExpr().GetOp())
				require.Equal(t, int64(424242), candidate.GetUnaryRangeExpr().GetValue().GetInt64Val())
				plain := proto.Clone(candidate).(*planpb.Expr)
				plain.IsTemplate = false
				plain.GetUnaryRangeExpr().TemplateVariableName = ""
				require.True(t, proto.Equal(control, plain))
			}
			if tc.name == "term" {
				// An unchanged multi-value IN keeps its original metadata.
				require.Equal(t, "ids", candidate.GetTermExpr().GetTemplateVariableName())
				require.True(t, proto.Equal(source, candidate))
			}
			// Provenance differs from literal controls; compare their evaluated
			// semantics below rather than requiring protobuf identity.
			context := boundTemplateEvaluationContext()
			translator := translation.NewTranslator(helper, context)
			switch tc.name {
			case "union", "exclusion", "intersection", "equal_names":
				beforeRoot, err := translator.FromExpr(source, semantics.BoolType)
				require.NoError(t, err)
				afterRoot, err := translator.FromExpr(candidate, semantics.BoolType)
				require.NoError(t, err)
				controlRoot, err := translator.FromExpr(control, semantics.BoolType)
				require.NoError(t, err)
				require.True(t, reconstruction.MeasureExpression(afterRoot).LessThan(reconstruction.MeasureExpression(beforeRoot)))
				require.True(t, afterRoot.EquivalentConservatively(controlRoot))
			}
			evaluator := interpreter.NewExpressionInterpreterWithFunctionContext(context)
			for _, stage := range []*planpb.Expr{source, candidate, control} {
				root, err := translator.FromExpr(stage, semantics.BoolType)
				require.NoError(t, err)
				values := []*semantics.Value{semantics.NewNull(semantics.Int64TypeNullable)}
				for _, v := range []int64{-424238, -424237, -1, 0, 1, 424240, 424241, 424242, 424243, 499999, 500000} {
					values = append(values, semantics.NewInteger(semantics.Int64TypeNullable, v))
				}
				for _, value := range values {
					result, err := evaluator.Evaluate(root, compositionEnvironment(func(*expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
						return utils.Some(value), nil
					}))
					require.NoError(t, err)
					require.Equal(t, value.IsNull(), result.IsNull())
					if !value.IsNull() {
						require.Equal(t, tc.want(value.Integer()), result.Bool(), "input=%d", value.Integer())
					}
				}
			}
		})
	}
}

// Independent scalar evaluators for the finite fixture domain (no overflow inputs).
// Production Optimize still uses its real catalog without evaluation callbacks.
func boundTemplateEvaluationContext() *fc.FunctionContext {
	var entries []declarations.FunctionDeclaration
	var implementations []fc.ImplementationRegistration
	for _, op := range []fu.OperatorType{fu.Equal, fu.LessThan, fu.LessThanOrEqual, fu.GreaterThan, fu.GreaterThanOrEqual, fu.Add} {
		resultType := semantics.BoolType
		if op == fu.Add {
			resultType = semantics.Int64Type
		}
		metadata := functions.NewFunctionMetadata(functions.NewFunctionSignature([]*semantics.Type{semantics.Int64Type, semantics.Int64Type}, resultType), string(op), utils.Optional[fu.BuiltInFunctionName]{}, utils.Some(op), []fu.NullPolicy{fu.PropagateNull, fu.PropagateNull})
		declaration := functions.DeclarationFromMetadata(fu.NewFunctionName("bound_template_test", string(op)), metadata)
		entries = append(entries, declaration)
		implementations = append(implementations, fc.ImplementationRegistration{Name: declaration.Name, Signature: declaration.Signature, Implementation: func(args []*semantics.Value) (*semantics.Value, error) {
			a, b := args[0].Integer(), args[1].Integer()
			var value bool
			switch op {
			case fu.Add:
				return semantics.NewInteger(semantics.Int64Type, a+b), nil
			case fu.Equal:
				value = a == b
			case fu.LessThan:
				value = a < b
			case fu.LessThanOrEqual:
				value = a <= b
			case fu.GreaterThan:
				value = a > b
			case fu.GreaterThanOrEqual:
				value = a >= b
			}
			return semantics.NewBool(semantics.BoolType, value), nil
		}})
	}
	return fc.NewFunctionContext(fc.NewFunctionCatalog(entries), implementations)
}
