package concrete_rewriter

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Preserves the whole-list binding when deduplicating or lowering a bound IN.
func TestTermNormalizationPreservesTemplateBinding(t *testing.T) {
	ctx := runtime.SharedFunctionContext()
	field := expressions.NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64}, semantics.Int64Type, "age")
	seven := expressions.NewTemplateLiteralExpression(semantics.NewInteger(semantics.Int64Type, 7), "ids")
	nine := expressions.NewTemplateLiteralExpression(semantics.NewInteger(semantics.Int64Type, 9), "ids")

	// Deduplicating [7, 7, 9] rebuilds the term but keeps the whole-list binding.
	bound := expressions.NewBoundInExpression([]expressions.Expression{field, seven, seven, nine}, "ids")
	result, err := rewriter.NewExpressionTreeRewriter[struct{}](NewTermNormalizationRewriter(ctx)).Rewrite(bound, struct{}{})
	require.NoError(t, err)
	native, err := result.ToExpr()
	require.NoError(t, err)
	require.Equal(t, "ids", native.GetTermExpr().GetTemplateVariableName())
	require.True(t, native.GetIsTemplate())
	require.Len(t, native.GetTermExpr().GetValues(), 2)

	// Lowering [7] to == keeps the name on the comparison literal.
	single := expressions.NewBoundInExpression([]expressions.Expression{field, seven, seven}, "ids")
	result, err = rewriter.NewExpressionTreeRewriter[struct{}](NewTermNormalizationRewriter(ctx)).Rewrite(single, struct{}{})
	require.NoError(t, err)
	native, err = result.ToExpr()
	require.NoError(t, err)
	require.Equal(t, "ids", native.GetUnaryRangeExpr().GetTemplateVariableName())
}
