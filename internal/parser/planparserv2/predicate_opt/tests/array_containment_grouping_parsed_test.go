package tests

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/interpreter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	rd "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime/declarations"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Registers the array containment declarations with independent evaluator implementations.
func parsedContainmentContext(evaluations *int) *fc.FunctionContext {
	containment := rd.ArrayContainmentDeclarations()
	declarations := append(rd.ScalarComparisonDeclarations(), containment...)
	registrations := make([]fc.ImplementationRegistration, 0, len(containment))
	for _, declaration := range containment {
		name, _ := declaration.BuiltInName.Get()
		registrations = append(registrations, fc.ImplementationRegistration{Name: declaration.Name, Signature: declaration.Signature, Implementation: func(args []*semantics.Value) (*semantics.Value, error) {
			*evaluations++
			items := args[0].Elements()
			candidates := []*semantics.Value{args[1]}
			if name == fu.BuiltInArrayContainsAny || name == fu.BuiltInArrayContainsAll {
				candidates = args[1].Elements()
			}
			found := func(candidate *semantics.Value) bool {
				for _, item := range items {
					if item.Integer() == candidate.Integer() {
						return true
					}
				}
				return false
			}
			result := name == fu.BuiltInArrayContainsAll
			for _, candidate := range candidates {
				if name == fu.BuiltInArrayContainsAll {
					if !found(candidate) {
						result = false
						break
					}
				} else if found(candidate) {
					result = true
					break
				}
			}
			return semantics.NewBool(semantics.BoolType, result), nil
		}})
	}
	return fc.NewFunctionContext(fc.NewFunctionCatalog(declarations), registrations)
}

// Verifies the intended native containment shape and independent truth equivalence on parsed input.
func TestParsedArrayContainmentGrouping(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for _, setting := range []*paramtable.ParamItem{&params.ProxyCfg.EnablePredicateOptimization, &params.CommonCfg.EnabledOptimizeExpr} {
		old := setting.SwapTempValue("false")
		t.Cleanup(func() { setting.SwapTempValue(old) })
	}
	for _, nullable := range []bool{false, true} {
		t.Run(fmt.Sprintf("nullable=%t", nullable), func(t *testing.T) {
			helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{
					FieldID: 100, Name: "items", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: nullable,
					TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}},
				},
			}})
			require.NoError(t, err)
			evaluations := 0
			evalContext := parsedContainmentContext(&evaluations)
			for _, tc := range []struct {
				query    string
				op       planpb.JSONContainsExpr_JSONOp
				elements []int64
				negated  bool
			}{
				{"array_contains(items, 1) or array_contains(items, 2)", planpb.JSONContainsExpr_ContainsAny, []int64{1, 2}, false},
				{"array_contains(items, 1) or array_contains_any(items, [2, 3])", planpb.JSONContainsExpr_ContainsAny, []int64{1, 2, 3}, false},
				{"array_contains(items, 1) and array_contains(items, 2)", planpb.JSONContainsExpr_ContainsAll, []int64{1, 2}, false},
				{"array_contains(items, 1) and array_contains_all(items, [2, 3])", planpb.JSONContainsExpr_ContainsAll, []int64{1, 2, 3}, false},
				{"not array_contains(items, 1) and not array_contains(items, 2)", planpb.JSONContainsExpr_ContainsAny, []int64{1, 2}, true},
			} {
				t.Run(tc.query, func(t *testing.T) {
					source, err := planparserv2.ParseExpr(helper, tc.query, nil)
					require.NoError(t, err)
					before := proto.Clone(source)
					candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
					require.NoError(t, err)
					require.True(t, proto.Equal(before, source))
					node := candidate
					if tc.negated {
						require.Equal(t, planpb.UnaryExpr_Not, node.GetUnaryExpr().GetOp())
						node = node.GetUnaryExpr().GetChild()
					}
					contains := node.GetJsonContainsExpr()
					require.NotNil(t, contains)
					require.Equal(t, tc.op, contains.GetOp())
					require.Equal(t, tc.elements, int64Elements(contains.GetElements()))
					assertParsedContainmentTruth(t, helper, evalContext, source, candidate, nullable)
				})
			}
			require.Positive(t, evaluations)
		})
	}
}

// Evaluates the imported source and candidate over sample arrays and compares complete Values.
func assertParsedContainmentTruth(t *testing.T, helper *typeutil.SchemaHelper, ctx *fc.FunctionContext, source, candidate *planpb.Expr, nullable bool) {
	t.Helper()
	translator := translation.NewTranslator(helper, ctx)
	sourceExpr, err := translator.FromExpr(source, semantics.BoolType)
	require.NoError(t, err)
	candidateExpr, err := translator.FromExpr(candidate, sourceExpr.Type())
	require.NoError(t, err)
	array := semantics.NewArrayType(semantics.Int64Type, false).WithNullability(nullable)
	reference := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: nullable}, array, "items")
	evaluator := interpreter.NewExpressionInterpreterWithFunctionContext(ctx)
	for _, row := range [][]int64{nil, {}, {1}, {2}, {1, 2}, {3}, {2, 2}} {
		value := semantics.NewArray(array, intValues(row))
		env := compositionEnvironment(func(ref *expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
			require.True(t, reference.Equal(ref))
			return utils.Some(value), nil
		})
		gotSource, err := evaluator.Evaluate(sourceExpr, env)
		require.NoError(t, err)
		gotCandidate, err := evaluator.Evaluate(candidateExpr, env)
		require.NoError(t, err)
		require.True(t, gotSource.Equal(gotCandidate), "row %v: source %s, candidate %s", row, gotSource, gotCandidate)
		require.True(t, gotSource.Type().Equal(gotCandidate.Type()))
	}
	if nullable {
		null := semantics.NewNull(array)
		env := compositionEnvironment(func(ref *expressions.ReferenceExpression) (utils.Optional[*semantics.Value], error) {
			require.True(t, reference.Equal(ref))
			return utils.Some(null), nil
		})
		gotSource, err := evaluator.Evaluate(sourceExpr, env)
		require.NoError(t, err)
		gotCandidate, err := evaluator.Evaluate(candidateExpr, env)
		require.NoError(t, err)
		require.True(t, gotSource.Equal(gotCandidate))
	}
}

func int64Elements(values []*planpb.GenericValue) []int64 {
	result := make([]int64, len(values))
	for i, value := range values {
		result[i] = value.GetInt64Val()
	}
	return result
}

func intValues(values []int64) []*semantics.Value {
	result := make([]*semantics.Value, len(values))
	for i, value := range values {
		result[i] = semantics.NewInteger(semantics.Int64Type, value)
	}
	return result
}
