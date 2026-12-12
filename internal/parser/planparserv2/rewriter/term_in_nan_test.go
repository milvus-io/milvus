package rewriter_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

func TestRewrite_NaNNotGroupedIntoTermExpr(t *testing.T) {
	helper := buildSchemaHelperForRewriteT(t)
	nanTpl := map[string]*schemapb.TemplateValue{
		"nan": {
			Val: &schemapb.TemplateValue_FloatVal{FloatVal: math.NaN()},
		},
	}

	t.Run("OR equal with NaN is not merged into TermExpr", func(t *testing.T) {
		expr, err := parser.ParseExpr(helper, `FloatField == 1.0 || FloatField == {nan}`, nanTpl)
		require.NoError(t, err)
		be := expr.GetBinaryExpr()
		require.NotNil(t, be, "NaN equality must not be merged into TermExpr")
		require.Equal(t, planpb.BinaryExpr_LogicalOr, be.GetOp())
		require.NotNil(t, be.GetLeft().GetUnaryRangeExpr())
		require.NotNil(t, be.GetRight().GetUnaryRangeExpr())
	})

	t.Run("OR equal with finite values and NaN merges only finite values", func(t *testing.T) {
		expr, err := parser.ParseExpr(helper, `FloatField == 1.0 || FloatField == 2.0 || FloatField == {nan}`, nanTpl)
		require.NoError(t, err)
		be := expr.GetBinaryExpr()
		require.NotNil(t, be)
		require.Equal(t, planpb.BinaryExpr_LogicalOr, be.GetOp())

		var term *planpb.TermExpr
		var nanEq *planpb.UnaryRangeExpr
		for _, child := range []*planpb.Expr{be.GetLeft(), be.GetRight()} {
			if te := child.GetTermExpr(); te != nil {
				term = te
			}
			if ue := child.GetUnaryRangeExpr(); ue != nil {
				nanEq = ue
			}
		}
		require.NotNil(t, term)
		require.Len(t, term.GetValues(), 2)
		require.NotNil(t, nanEq)
		require.True(t, math.IsNaN(nanEq.GetValue().GetFloatVal()))
	})

	t.Run("AND not-equal with NaN is not merged into NOT TermExpr", func(t *testing.T) {
		expr, err := parser.ParseExpr(helper, `FloatField != 1.0 && FloatField != {nan}`, nanTpl)
		require.NoError(t, err)
		be := expr.GetBinaryExpr()
		require.NotNil(t, be, "NaN inequality must not be merged into NOT TermExpr")
		require.Equal(t, planpb.BinaryExpr_LogicalAnd, be.GetOp())
		require.NotNil(t, be.GetLeft().GetUnaryRangeExpr())
		require.NotNil(t, be.GetRight().GetUnaryRangeExpr())
	})
}
