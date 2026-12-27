package rewriter_test

import (
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/rewriter"
	"github.com/milvus-io/milvus/internal/util/exprutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestParseExpr_AllowsNaNScalarPredicates(t *testing.T) {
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

	accepted := []struct {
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
	}

	for _, tc := range accepted {
		t.Run(tc.name, func(t *testing.T) {
			expr, err := parser.ParseExpr(helper, tc.expr, tc.tpl)
			require.NoError(t, err)
			require.NotNil(t, expr)
		})
	}

	t.Run("NaN is not a probability", func(t *testing.T) {
		_, err := parser.ParseExpr(helper, `random_sample((-1.0) ** 0.5)`, nil)
		require.ErrorIs(t, err, merr.ErrQueryPlan)
	})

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

// Compare independently specified matches with the bound and rewritten plans.
// Rows 0, 1, 2 reproduce the NaN, 1, 2 ordering from #53971.
func TestNaNPredicateTruthTable(t *testing.T) {
	helper := ecBuildSchemaHelper(t)
	rows := []float64{math.Float64frombits(0xfff8000000000042), 1, 2, math.Inf(-1), math.Copysign(0, -1), 0, 16777216, math.Inf(1)}
	values := ecBuildTemplateValues(t, map[string]any{
		"n": "NaN", "inf": math.Inf(1),
		"a": []any{"NaN", 1.0, 16777216.0, "NaN"},
		"b": []any{16777217.0, "NaN"},
	})
	for _, field := range []string{"NullableFloat32Field", "NullableDoubleField"} {
		// 16777217 rounds to 16777216 only in a FLOAT column.
		intersection := []int{0}
		if field == "NullableFloat32Field" {
			intersection = append(intersection, 6)
		}
		for _, tc := range []struct {
			expr string
			hits []int
		}{
			{"$ in [2.0]", []int{2}},
			{"$ not in [2.0]", []int{0, 1, 3, 4, 5, 6, 7}},
			{"isnan($)", []int{0}},
			{"$ == {n}", []int{0}},
			{"{n} == $", []int{0}},
			{"$ != {n}", []int{1, 2, 3, 4, 5, 6, 7}},
			{"{n} > $", []int{1, 2, 3, 4, 5, 6, 7}},
			{"$ > {inf}", []int{0}},
			{"{inf} < $ <= {n}", []int{0}},
			{"{n} >= $ > {inf}", []int{0}},
			{"$ == {n} && $ > 0", []int{0}},
			{"$ == {n} && $ <= {inf}", nil},
			{"isnan($) || $ == 0", []int{0, 4, 5}},
			{"$ in {a} && $ in {b}", intersection},
			{"$ in {a} && $ != {n}", []int{1, 6}},
			{"$ in {a} && $ <= {inf}", []int{1, 6}},
			{"$ not in {a} && $ < {n}", []int{2, 3, 4, 5, 7}},
			{"$ == (-1.0) ** 0.5", []int{0}},
			{"$ * 0.0 == {n}", []int{0, 3, 7}},
		} {
			str := strings.ReplaceAll(tc.expr, "$", field)
			t.Run(str, func(t *testing.T) {
				for _, negated := range []bool{false, true} {
					predicate := str
					if negated {
						predicate = "not (" + predicate + ")"
					}
					for _, opt := range []bool{false, true} {
						plan, raw, err := ecParsePlan(t, helper, predicate, values, opt, false)
						require.NoError(t, err)
						out, err := exprutil.ParseExprFromPlan(plan)
						require.NoError(t, err)
						for i, v := range rows {
							row := ecRow{fields: map[int64]any{ecFieldNullableFloat32: float32(v), ecFieldNullableDouble: v}}
							want := ecBoolTri(slices.Contains(tc.hits, i) != negated)
							require.Equal(t, want, ecEvalExpr(t, raw, row), "%s row %d", predicate, i)
							require.Equal(t, want, ecEvalExpr(t, out, row), "%s opt=%v row %d", predicate, opt, i)
						}
						require.Equal(t, ecTriUnknown, ecEvalExpr(t, out, ecRow{}), "%s opt=%v NULL", predicate, opt)
					}
				}
			})
		}
	}
}
