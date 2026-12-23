package tests

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestParsedArrayContainmentAdmission(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for _, setting := range []*paramtable.ParamItem{&params.ProxyCfg.EnablePredicateOptimization, &params.CommonCfg.EnabledOptimizeExpr} {
		old := setting.SwapTempValue("false")
		t.Cleanup(func() { setting.SwapTempValue(old) })
	}
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{
			FieldID: 100, Name: "items", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}},
		},
	}})
	require.NoError(t, err)
	bindings := map[string]*schemapb.TemplateValue{
		"candidate": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 1}},
	}
	for _, query := range []string{
		"array_contains(items, {candidate})", "array_contains_any(items, [1])",
		"array_contains_any(items, [])", "array_contains_all(items, [])", "array_contains_all(items, [1, 2, 2])",
	} {
		t.Run(query, func(t *testing.T) {
			source, err := planparserv2.ParseExpr(helper, query, bindings)
			require.NoError(t, err)
			before := proto.Clone(source)
			expression, err := translation.NewTranslator(helper, runtime.SharedFunctionContext()).FromExpr(source, nil)
			require.NoError(t, err)
			require.Equal(t, expressions.CallKind, expression.Kind())
			candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
			require.NoError(t, err)
			require.True(t, proto.Equal(before, source))
			node := candidate.GetJsonContainsExpr()
			require.NotNil(t, node)
			if query == "array_contains_any(items, [1])" {
				require.Equal(t, planpb.JSONContainsExpr_Contains, node.Op)
				require.Equal(t, int64(1), node.Elements[0].GetInt64Val())
			}
			if query == "array_contains(items, {candidate})" {
				require.Equal(t, "candidate", node.TemplateVariableName)
				require.Equal(t, int64(1), node.Elements[0].GetInt64Val())
			}
		})
	}
	for _, query := range []string{
		"array_contains_any(items, [1.0, 2.0])", "array_contains_all(items, [1.0, 2.0])",
	} {
		t.Run(query, func(t *testing.T) {
			source, err := planparserv2.ParseExpr(helper, query, nil)
			require.NoError(t, err)
			before := proto.Clone(source)
			expression, err := translation.NewTranslator(helper, runtime.SharedFunctionContext()).FromExpr(source, nil)
			require.Nil(t, expression)
			require.ErrorContains(t, err, "predicate translation")
			validations := 0
			validate := func(*planpb.Expr) error { validations++; return nil }
			candidate, err := orchestration.Optimize(source, helper, validate)
			require.Nil(t, candidate)
			require.ErrorContains(t, err, "predicate orchestration: import")
			require.Zero(t, validations)
			require.Same(t, source, orchestration.Apply(source, helper, validate))
			require.Zero(t, validations)
			require.True(t, proto.Equal(before, source))
		})
	}
}
