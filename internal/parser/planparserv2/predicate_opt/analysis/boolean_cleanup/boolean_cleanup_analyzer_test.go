package boolean_cleanup_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/boolean_cleanup"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func TestIsOmittable(t *testing.T) {
	yes := expressions.NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	opaque := expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_CallExpr{CallExpr: &planpb.CallExpr{FunctionName: "unknown"}}}, semantics.BoolType, "unknown")
	sampling := expressions.NewOpaqueExpression(&planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{SampleFactor: 0.5}}}, semantics.BoolType, "sampling")
	for _, tc := range []struct {
		name string
		node expressions.Expression
		want bool
	}{
		{"literal", yes, true},
		{"opaque", opaque, true},
		{"sampling", sampling, false},
		{"omittable children", expressions.NewLogicalExpression(expressions.And, []expressions.Expression{yes, opaque}), true},
		{"sampling child", expressions.NewLogicalExpression(expressions.And, []expressions.Expression{yes, sampling}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, analyzer := range []*boolean_cleanup.BooleanCleanupAnalyzer{
				boolean_cleanup.NewBooleanCleanupAnalyzer(),
				boolean_cleanup.NewMemoizedBooleanCleanupAnalyzer(),
			} {
				for range 2 {
					require.Equal(t, tc.want, analyzer.IsOmittable(tc.node))
				}
			}
		})
	}
}
