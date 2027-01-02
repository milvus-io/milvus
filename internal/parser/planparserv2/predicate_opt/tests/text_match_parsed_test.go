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

// Verifies the parsed TextMatch leaf survives the full schedule and round-trips bit-exact.
func TestParsedTextMatchRoundTrip(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for _, setting := range []*paramtable.ParamItem{&params.ProxyCfg.EnablePredicateOptimization, &params.CommonCfg.EnabledOptimizeExpr} {
		old := setting.SwapTempValue("false")
		t.Cleanup(func() { setting.SwapTempValue(old) })
	}
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{
			FieldID: 100, Name: "doc", DataType: schemapb.DataType_VarChar, Nullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "32"}, {Key: "enable_match", Value: "True"}},
		},
	}})
	require.NoError(t, err)
	for _, query := range []string{
		`text_match(doc, "A C")`,
		`text_match(doc, "A C", minimum_should_match=1)`,
	} {
		t.Run(query, func(t *testing.T) {
			source, err := planparserv2.ParseExpr(helper, query, nil)
			require.NoError(t, err)
			before := proto.Clone(source)
			expression, err := translation.NewTranslator(helper, runtime.SharedFunctionContext()).FromExpr(source, nil)
			require.NoError(t, err)
			node := expression.(*expressions.TextMatchExpression)
			require.Equal(t, planpb.OpType_TextMatch, node.Op())
			require.Equal(t, "A C", node.Literal())
			require.Equal(t, int64(100), node.Reference().FieldID())
			candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
			require.NoError(t, err)
			require.NotNil(t, candidate)
			require.True(t, proto.Equal(source, candidate))
			require.True(t, proto.Equal(before, source))
		})
	}
}

// Phrase and fuzzy predicates remain opaque and round-trip through the schedule unchanged.
func TestParsedTextMatchOpaqueOperators(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for _, setting := range []*paramtable.ParamItem{&params.ProxyCfg.EnablePredicateOptimization, &params.CommonCfg.EnabledOptimizeExpr} {
		old := setting.SwapTempValue("false")
		t.Cleanup(func() { setting.SwapTempValue(old) })
	}
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{
			FieldID: 100, Name: "doc", DataType: schemapb.DataType_VarChar, Nullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "32"}, {Key: "enable_match", Value: "True"}},
		},
	}})
	require.NoError(t, err)
	for _, query := range []string{
		`phrase_match(doc, "A C")`,
		`text_match_fuzzy(doc, "A C", max_edit_distance=1)`,
	} {
		t.Run(query, func(t *testing.T) {
			source, err := planparserv2.ParseExpr(helper, query, nil)
			require.NoError(t, err)
			before := proto.Clone(source)
			expression, err := translation.NewTranslator(helper, runtime.SharedFunctionContext()).FromExpr(source, nil)
			require.NoError(t, err)
			require.Equal(t, expressions.OpaqueKind, expression.Kind())
			candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
			require.NoError(t, err)
			require.NotNil(t, candidate)
			require.True(t, proto.Equal(source, candidate))
			require.True(t, proto.Equal(before, source))
		})
	}
}

// The typed TextMatch OR-merge is removed: space-joining query strings can alter
// tokenization across query boundaries, so branches stay separate.
func TestParsedTextMatchNoMerge(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for _, setting := range []*paramtable.ParamItem{&params.ProxyCfg.EnablePredicateOptimization, &params.CommonCfg.EnabledOptimizeExpr} {
		old := setting.SwapTempValue("false")
		t.Cleanup(func() { setting.SwapTempValue(old) })
	}
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{
			FieldID: 100, Name: "doc", DataType: schemapb.DataType_VarChar, Nullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "32"}, {Key: "enable_match", Value: "True"}},
		},
		{
			FieldID: 101, Name: "other", DataType: schemapb.DataType_VarChar, Nullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "32"}, {Key: "enable_match", Value: "True"}},
		},
	}})
	require.NoError(t, err)
	t.Run("same column", func(t *testing.T) {
		source, err := planparserv2.ParseExpr(helper, `text_match(doc, "A C") or text_match(doc, "B D")`, nil)
		require.NoError(t, err)
		before := proto.Clone(source)
		candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
		require.NoError(t, err)
		require.ElementsMatch(t, []string{"A C", "B D"}, parsedTextMatchLiterals(t, candidate))
		require.True(t, proto.Equal(before, source))
	})
	t.Run("balanced tree", func(t *testing.T) {
		source, err := planparserv2.ParseExpr(helper, `text_match(doc, "A") or (text_match(doc, "B C") or text_match(doc, "D"))`, nil)
		require.NoError(t, err)
		candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
		require.NoError(t, err)
		require.ElementsMatch(t, []string{"A", "B C", "D"}, parsedTextMatchLiterals(t, candidate))
	})
	t.Run("mixed columns", func(t *testing.T) {
		source, err := planparserv2.ParseExpr(helper, `text_match(doc, "A") or text_match(other, "B") or text_match(doc, "C")`, nil)
		require.NoError(t, err)
		candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
		require.NoError(t, err)
		require.ElementsMatch(t, []string{"A", "B", "C"}, parsedTextMatchLiterals(t, candidate))
	})
	t.Run("option bearing", func(t *testing.T) {
		source, err := planparserv2.ParseExpr(helper, `text_match(doc, "A") or text_match(doc, "B", minimum_should_match=1)`, nil)
		require.NoError(t, err)
		before := proto.Clone(source)
		candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
		require.NoError(t, err)
		require.True(t, proto.Equal(source, candidate))
		require.True(t, proto.Equal(before, source))
	})
	t.Run("negation", func(t *testing.T) {
		source, err := planparserv2.ParseExpr(helper, `not (text_match(doc, "A") or text_match(doc, "B"))`, nil)
		require.NoError(t, err)
		candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
		require.NoError(t, err)
		require.Equal(t, planpb.UnaryExpr_Not, candidate.GetUnaryExpr().GetOp())
		require.ElementsMatch(t, []string{"A", "B"}, parsedTextMatchLiterals(t, candidate.GetUnaryExpr().GetChild()))
	})
}

func parsedTextMatchLiterals(t *testing.T, expr *planpb.Expr) []string {
	t.Helper()
	var result []string
	var visit func(*planpb.Expr)
	visit = func(node *planpb.Expr) {
		if node == nil {
			return
		}
		if unary := node.GetUnaryRangeExpr(); unary != nil && unary.GetOp() == planpb.OpType_TextMatch {
			result = append(result, unary.GetValue().GetStringVal())
			return
		}
		if binary := node.GetBinaryExpr(); binary != nil {
			visit(binary.GetLeft())
			visit(binary.GetRight())
		}
	}
	visit(expr)
	return result
}
