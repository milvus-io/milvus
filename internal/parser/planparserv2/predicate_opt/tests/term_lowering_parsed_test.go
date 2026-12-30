package tests

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	pt "github.com/milvus-io/milvus/internal/parser/planparserv2/internal/predicatetest"
	cr "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// The built-in TermNormalizationRewriter owns singleton and Boolean-domain
// membership lowering now that the legacy term visitor no longer performs it.
func TestParsedTermNormalization(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for _, setting := range []*paramtable.ParamItem{&params.ProxyCfg.EnablePredicateOptimization, &params.CommonCfg.EnabledOptimizeExpr} {
		old := setting.SwapTempValue("false")
		t.Cleanup(func() { setting.SwapTempValue(old) })
	}
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "x", DataType: schemapb.DataType_Int64},
		{FieldID: 102, Name: "b", DataType: schemapb.DataType_Bool},
		{FieldID: 103, Name: "nb", DataType: schemapb.DataType_Bool, Nullable: true},
	}})
	require.NoError(t, err)
	for _, tc := range []struct {
		name        string
		query       string
		alwaysTrue  bool
		alwaysFalse bool
		equalField  int64
		equalOp     planpb.OpType
		equalVal    *planpb.GenericValue
		term        bool
		notTerm     bool
	}{
		{name: "int_singleton", query: `x in [5]`, equalField: 101, equalOp: planpb.OpType_Equal, equalVal: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 5}}},
		{name: "int_not_singleton", query: `x not in [5]`, equalField: 101, equalOp: planpb.OpType_NotEqual, equalVal: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 5}}},
		{name: "bool_singleton", query: `b in [true]`, equalField: 102, equalOp: planpb.OpType_Equal, equalVal: &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: true}}},
		{name: "bool_domain", query: `b in [true, false]`, alwaysTrue: true},
		{name: "bool_not_domain", query: `b not in [true, false]`, alwaysFalse: true},
		{name: "nullable_bool_domain", query: `nb in [true, false]`, term: true},
		{name: "nullable_bool_not_domain", query: `nb not in [true, false]`, notTerm: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, err := planparserv2.ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			before := proto.Clone(source)
			candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
			require.NoError(t, err)
			require.NotNil(t, candidate)
			require.True(t, proto.Equal(before, source), "optimizer must not mutate its input")
			switch {
			case tc.alwaysTrue:
				require.NotNil(t, candidate.GetAlwaysTrueExpr())
			case tc.alwaysFalse:
				require.Equal(t, planpb.UnaryExpr_Not, candidate.GetUnaryExpr().GetOp())
				require.NotNil(t, candidate.GetUnaryExpr().GetChild().GetAlwaysTrueExpr())
			case tc.term:
				require.NotNil(t, candidate.GetTermExpr(), "want a retained TermExpr, got %s", candidate)
			case tc.notTerm:
				unary := candidate.GetUnaryExpr()
				require.NotNil(t, unary, "want NOT(Term), got %s", candidate)
				require.Equal(t, planpb.UnaryExpr_Not, unary.GetOp())
				require.NotNil(t, unary.GetChild().GetTermExpr(), "want a retained TermExpr under NOT, got %s", candidate)
			default:
				ure := candidate.GetUnaryRangeExpr()
				require.NotNil(t, ure, "want an equality, got %s", candidate)
				require.Equal(t, tc.equalField, ure.GetColumnInfo().GetFieldId())
				require.Equal(t, tc.equalOp, ure.GetOp())
				require.True(t, proto.Equal(tc.equalVal, ure.GetValue()))
			}
		})
	}
}

// Bypass native preparation so neither the parser nor a later domain pass
// can hide a missed reduction in the term rule.
func TestRawDuplicateTerms(t *testing.T) {
	paramtable.Init()
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "s", DataType: schemapb.DataType_VarChar, Nullable: true},
		{FieldID: 102, Name: "flag", DataType: schemapb.DataType_Bool},
		{FieldID: 103, Name: "nb", DataType: schemapb.DataType_Bool, Nullable: true},
		{FieldID: 104, Name: "doc", DataType: schemapb.DataType_JSON},
		{FieldID: 105, Name: "d", DataType: schemapb.DataType_Double},
	}})
	require.NoError(t, err)
	ctx := runtime.SharedFunctionContext()
	rule := rewriter.NewExpressionTreeRewriter[struct{}](cr.NewTermNormalizationRewriter(ctx))
	t.Run("bound list keeps first occurrences until export", func(t *testing.T) {
		source := proto.CloneOf(pt.ParseRaw(t, helper, "s in {values}"))
		values := pt.ParseRaw(t, helper, `s in ["b","a","b"]`).GetTermExpr().GetValues()
		require.NoError(t, planparserv2.FillExpressionValue(source, map[string]*planpb.GenericValue{
			"values": {Val: &planpb.GenericValue_ArrayVal{ArrayVal: &planpb.Array{
				ElementType: schemapb.DataType_VarChar, SameType: true, Array: values,
			}}},
		}))
		before := proto.Clone(source)
		root, err := translation.NewTranslator(helper, ctx).FromExpr(source, semantics.BoolType)
		require.NoError(t, err)
		result, err := rule.Rewrite(root, struct{}{})
		require.NoError(t, err)
		require.Equal(t, 3, result.ChildCount())
		require.Equal(t, "b", result.ChildAt(1).(*expressions.LiteralExpression).Value().VarChar())
		require.Equal(t, "a", result.ChildAt(2).(*expressions.LiteralExpression).Value().VarChar())
		got, err := result.ToExpr()
		require.NoError(t, err)
		plain := proto.Clone(got).(*planpb.Expr)
		plain.IsTemplate = false
		plain.GetTermExpr().TemplateVariableName = ""
		require.True(t, proto.Equal(pt.ParseRaw(t, helper, `s in ["a","b"]`), plain), "%s", got)
		require.True(t, proto.Equal(before, source))
	})
	for _, tc := range []struct{ query, want string }{
		{`s in ["b","b"]`, `s == "b"`},
		{`s not in ["b","b"]`, `s != "b"`},
		{`s in ["b","a","b"]`, `s in ["a","b"]`},
		{`flag in [true,false,true]`, `true`},
		{`flag not in [true,false,true]`, `false`},
		{`nb in [true,false,true]`, `nb in [false,true]`},
		{`nb not in [true,false,true]`, `nb not in [false,true]`},
		{`nb in [false,false]`, `nb == false`},
		{`doc["v"] in [9007199254740993,9007199254740992,9007199254740993]`, `doc["v"] in [9007199254740992,9007199254740993]`},
		{`d in [-0.0,0.0]`, `d == -0.0`},
	} {
		t.Run(tc.query, func(t *testing.T) {
			source := pt.ParseRaw(t, helper, tc.query)
			before := proto.Clone(source)
			want := pt.ParseRaw(t, helper, tc.want)
			root, err := translation.NewTranslator(helper, ctx).FromExpr(source, semantics.BoolType)
			require.NoError(t, err)
			result, err := rule.Rewrite(root, struct{}{})
			require.NoError(t, err)
			require.True(t, root.Type().Equal(result.Type()))
			got, err := result.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(want, got), "want %s, got %s", want, got)
			candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { return nil })
			require.NoError(t, err)
			require.True(t, proto.Equal(want, candidate), "want %s, got %s", want, candidate)
			require.Same(t, source, orchestration.Apply(source, helper, func(*planpb.Expr) error { return merr.ErrServiceInternal }))
			require.True(t, proto.Equal(before, source))
		})
	}
}
