package rewriter_test

import (
	"math"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/rewriter"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestParseExpr_RejectsNaN(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "nan_test",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "FloatField", DataType: schemapb.DataType_Float},
			{FieldID: 102, Name: "DoubleField", DataType: schemapb.DataType_Double},
			{FieldID: 103, Name: "JSONField", DataType: schemapb.DataType_JSON},
		},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	nanTpl := map[string]*schemapb.TemplateValue{
		"nan": {
			Val: &schemapb.TemplateValue_FloatVal{FloatVal: math.NaN()},
		},
		"list_with_nan": {
			Val: &schemapb.TemplateValue_ArrayVal{
				ArrayVal: &schemapb.TemplateArrayValue{
					Data: &schemapb.TemplateArrayValue_DoubleData{
						DoubleData: &schemapb.DoubleArray{Data: []float64{1.0, math.NaN()}},
					},
				},
			},
		},
		"nested_list_with_nan": {
			Val: &schemapb.TemplateValue_ArrayVal{
				ArrayVal: &schemapb.TemplateArrayValue{
					Data: &schemapb.TemplateArrayValue_ArrayData{
						ArrayData: &schemapb.TemplateArrayValueArray{
							Data: []*schemapb.TemplateArrayValue{
								{
									Data: &schemapb.TemplateArrayValue_DoubleData{
										DoubleData: &schemapb.DoubleArray{Data: []float64{math.NaN()}},
									},
								},
							},
						},
					},
				},
			},
		},
	}

	rejected := []struct {
		name string
		expr string
		tpl  map[string]*schemapb.TemplateValue
	}{
		{"template scalar equal", `FloatField == {nan}`, nanTpl},
		{"template scalar in list", `FloatField in {list_with_nan}`, nanTpl},
		{"template nested array", `JSONField["a"] == {nested_list_with_nan}`, nanTpl},
		{"template under false AND", `false && FloatField == {nan}`, nanTpl},
		{"constant fold Inf - Inf", `FloatField == 1e308 * 10 - 1e308 * 10`, nil},
		{"constant fold 0 * Inf", `FloatField < 0 * (1e308 * 10)`, nil},
		{"constant fold Inf / Inf", `FloatField == (1e308 * 10) / (1e308 * 10)`, nil},
		{"constant fold Inf + (-Inf)", `FloatField == (1e308 * 10) + (-1e308 * 10)`, nil},
		{"constant fold IN list NaN", `FloatField in [1.0, 1e308 * 10 - 1e308 * 10]`, nil},
		{"constant fold JSON path NaN", `JSONField["n"] == 1e308 * 10 - 1e308 * 10`, nil},
		{"constant fold power NaN", `FloatField == (-1.0) ** 0.5`, nil},
		{"constant fold power NaN predicate", `(-1.0) ** 0.5 != 1.0`, nil},
		{"constant fold random_sample NaN", `random_sample((-1.0) ** 0.5)`, nil},
	}

	for _, tc := range rejected {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parser.ParseExpr(helper, tc.expr, tc.tpl)
			require.Error(t, err)
			require.True(t, errors.Is(err, merr.ErrQueryPlan), "expected ErrQueryPlan, got %v", err)
			require.ErrorContains(t, err, "cannot use NaN in filter expression")
		})
	}

	t.Run("positive and negative Inf remain allowed", func(t *testing.T) {
		expr, err := parser.ParseExpr(helper, `DoubleField < 1e308 * 10 && DoubleField > -1e308 * 10`, nil)
		require.NoError(t, err)
		require.NotNil(t, expr)
	})
}

func TestRewrite_NaNNotGroupedIntoTermExpr(t *testing.T) {
	col := &planpb.ColumnInfo{
		FieldId:  104,
		DataType: schemapb.DataType_Float,
	}
	makeEq := func(v float64) *planpb.Expr {
		return &planpb.Expr{
			Expr: &planpb.Expr_UnaryRangeExpr{
				UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo: col,
					Op:         planpb.OpType_Equal,
					Value: &planpb.GenericValue{
						Val: &planpb.GenericValue_FloatVal{FloatVal: v},
					},
				},
			},
		}
	}
	makeNe := func(v float64) *planpb.Expr {
		return &planpb.Expr{
			Expr: &planpb.Expr_UnaryRangeExpr{
				UnaryRangeExpr: &planpb.UnaryRangeExpr{
					ColumnInfo: col,
					Op:         planpb.OpType_NotEqual,
					Value: &planpb.GenericValue{
						Val: &planpb.GenericValue_FloatVal{FloatVal: v},
					},
				},
			},
		}
	}
	makeOr := func(l, r *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{
			Expr: &planpb.Expr_BinaryExpr{
				BinaryExpr: &planpb.BinaryExpr{
					Op:    planpb.BinaryExpr_LogicalOr,
					Left:  l,
					Right: r,
				},
			},
		}
	}
	makeAnd := func(l, r *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{
			Expr: &planpb.Expr_BinaryExpr{
				BinaryExpr: &planpb.BinaryExpr{
					Op:    planpb.BinaryExpr_LogicalAnd,
					Left:  l,
					Right: r,
				},
			},
		}
	}

	t.Run("OR equal with NaN is not merged into TermExpr", func(t *testing.T) {
		expr := rewriter.RewriteExprWithConfig(makeOr(makeEq(1.0), makeEq(math.NaN())), true)
		be := expr.GetBinaryExpr()
		require.NotNil(t, be, "NaN equality must not be merged into TermExpr")
		require.Equal(t, planpb.BinaryExpr_LogicalOr, be.GetOp())
		require.NotNil(t, be.GetLeft().GetUnaryRangeExpr())
		require.NotNil(t, be.GetRight().GetUnaryRangeExpr())
	})

	t.Run("OR equal with finite values and NaN merges only finite values", func(t *testing.T) {
		expr := rewriter.RewriteExprWithConfig(makeOr(makeOr(makeEq(1.0), makeEq(2.0)), makeEq(math.NaN())), true)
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
		expr := rewriter.RewriteExprWithConfig(makeAnd(makeNe(1.0), makeNe(math.NaN())), true)
		be := expr.GetBinaryExpr()
		require.NotNil(t, be, "NaN inequality must not be merged into NOT TermExpr")
		require.Equal(t, planpb.BinaryExpr_LogicalAnd, be.GetOp())
		require.NotNil(t, be.GetLeft().GetUnaryRangeExpr())
		require.NotNil(t, be.GetRight().GetUnaryRangeExpr())
	})
}
