package orchestration

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/reconstruction"
	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/scoped_contextual_rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func TestElementFilterTypedRewrite(t *testing.T) {
	elementScope, matchScope := new(expressions.FieldScopeId), new(expressions.FieldScopeId)
	ref := matchReference(elementScope)
	weak := matchComparison(t, ref, fu.GreaterThan, 10)
	strong := matchComparison(t, ref, fu.GreaterThan, 20)
	// These predicates select different elements of [3,25]; neither can constrain the other.
	document := matchWrapper(matchComparison(t, matchReference(matchScope), fu.LessThan, 5), matchScope)
	for _, tc := range []struct {
		name       string
		body, want expressions.Expression
	}{
		{"bounds", expressions.NewLogicalExpression(expressions.And, []expressions.Expression{strong, weak}), strong},
		{"constant", expressions.NewLogicalExpression(expressions.And, []expressions.Expression{strong, matchComparison(t, ref, fu.LessThan, 5)}), expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, false))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := expressions.NewElementFilterExpression(tc.body, document, "items", elementScope)
			before, err := root.ToExpr()
			require.NoError(t, err)
			result, err := rewrite(root, runtime.SharedFunctionContext())
			require.NoError(t, err)
			require.NoError(t, expressions.CheckSanity(result))
			got := result.(*expressions.ElementFilterExpression)
			require.Same(t, elementScope, got.FieldScopeId())
			require.True(t, tc.want.EquivalentConservatively(got.ElementExpr()))
			require.True(t, document.Equal(got.Predicate()))
			native, err := got.ToExpr()
			require.NoError(t, err)
			require.Equal(t, "items", native.GetElementFilterExpr().StructName)
			wantBody, err := tc.want.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(wantBody, native.GetElementFilterExpr().ElementExpr))
			require.True(t, proto.Equal(before.GetElementFilterExpr().Predicate, native.GetElementFilterExpr().Predicate))
			after, err := root.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(before, after))
			bodySize, documentSize := reconstruction.MeasureExpression(tc.body), reconstruction.MeasureExpression(document)
			size := reconstruction.MeasureExpression(root)
			require.Equal(t, 1+bodySize.NodeCount+documentSize.NodeCount, size.NodeCount)
			require.Equal(t, 1+bodySize.EstimatedOperations+documentSize.EstimatedOperations, size.EstimatedOperations)
		})
	}
	// An outer contextual guard may replace its own occurrence, never a different element binding.
	outerRef := matchReference(matchScope)
	guard := matchComparison(t, outerRef, fu.GreaterThan, 20)
	filter := expressions.NewElementFilterExpression(weak, matchComparison(t, outerRef, fu.GreaterThan, 10), "items", elementScope)
	root := expressions.NewLogicalExpression(expressions.And, []expressions.Expression{guard, filter})
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](scoped.NewScopedContextualRewriter(runtime.SharedFunctionContext())).Rewrite(root, struct{}{})
	require.NoError(t, err)
	got := result.ChildAt(1).(*expressions.ElementFilterExpression)
	require.Same(t, elementScope, got.FieldScopeId())
	require.True(t, weak.Equal(got.ElementExpr()))
	require.True(t, got.Predicate().(*expressions.LiteralExpression).Value().Bool())
}

func TestElementFilterElementLevelNullOptimization(t *testing.T) {
	checkElementNullOptimization(t, func(body *planpb.Expr) *planpb.Expr {
		// The document MATCH binds the same field independently of the selected element.
		document := &planpb.Expr{Expr: &planpb.Expr_MatchExpr{MatchExpr: &planpb.MatchExpr{
			StructName: "items", MatchType: planpb.MatchType_MatchAny, Predicate: priceNull(planpb.NullExpr_IsNull),
		}}}
		return &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{
			StructName: "items", ElementExpr: body, Predicate: document,
		}}}
	})
}
