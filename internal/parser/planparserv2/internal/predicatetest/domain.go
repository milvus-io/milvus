package predicatetest

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/reconstruction"
	cr "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter"
	merge "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/domain_merge_rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	typedrewriter "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Flattening is preparation, not credited as a DomainMerge reduction. No scoped,
// factoring or Boolean-cleanup pass can mask missing DomainMerge coverage here.
func DomainMerge(t *testing.T, source *planpb.Expr, schema *typeutil.SchemaHelper) (*planpb.Expr, bool) {
	t.Helper()
	snapshot := proto.Clone(source)
	context := runtime.SharedFunctionContext()
	root, err := translation.NewTranslator(schema, context).FromExpr(source, nil)
	require.NoError(t, err)
	require.NoError(t, expressions.CheckSanity(root))
	flat, err := typedrewriter.NewExpressionTreeRewriter[struct{}](cr.NewLogicalFlatteningRewriter()).Rewrite(root, struct{}{})
	require.NoError(t, err)
	merged, err := typedrewriter.NewExpressionTreeRewriter[struct{}](merge.NewDomainMergeRewriter(context)).Rewrite(flat, struct{}{})
	require.NoError(t, err)
	require.True(t, flat.Type().Equal(merged.Type()))
	require.NoError(t, expressions.CheckSanity(merged))
	before, after := reconstruction.MeasureExpression(flat), reconstruction.MeasureExpression(merged)
	changed := !flat.Equal(merged)
	if changed {
		require.True(t, after.NodeCount < before.NodeCount || after.NodeCount == before.NodeCount && after.NodeCount-after.LiteralOccurrences < before.NodeCount-before.LiteralOccurrences, "DomainMerge must reduce typed structure")
	}
	result, err := merged.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(snapshot, source), "standalone merge mutated input")
	return result, changed
}

// Counts scalar tests, treating a two-sided range as two comparisons. This is a
// fixture assertion about simplification, not a runtime cost model.
func AtomCount(e *planpb.Expr) int {
	if b := e.GetBinaryExpr(); b != nil {
		return AtomCount(b.Left) + AtomCount(b.Right)
	}
	if u := e.GetUnaryExpr(); u != nil {
		return AtomCount(u.Child)
	}
	if e.GetAlwaysTrueExpr() != nil || e.GetValueExpr() != nil {
		return 0
	}
	if e.GetBinaryRangeExpr() != nil {
		return 2
	}
	return 1
}
