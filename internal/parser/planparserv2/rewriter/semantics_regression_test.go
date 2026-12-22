package rewriter_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/rewriter"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func buildFloat32SchemaHelperT(t *testing.T) *typeutil.SchemaHelper {
	t.Helper()
	schema := &schemapb.CollectionSchema{
		Name: "float32_rewrite_test",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "Float32Field", DataType: schemapb.DataType_Float},
			{FieldID: 102, Name: "DoubleField", DataType: schemapb.DataType_Double},
		},
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	return helper
}

func TestRewrite_Float32NarrowingSemantics(t *testing.T) {
	helper := buildFloat32SchemaHelperT(t)

	// 1.0 and 1.00000001 narrow to the same float32(1.0) in segcore.
	t.Run("strict range between float32-equal bounds folds to AlwaysFalse", func(t *testing.T) {
		expr, err := parser.ParseExpr(helper, `Float32Field > 1.0 && Float32Field < 1.00000001`, nil)
		require.NoError(t, err)
		require.True(t, rewriter.IsAlwaysFalseExpr(expr))

		// DoubleField must preserve float64 precision (non-empty interval).
		dblExpr, err := parser.ParseExpr(helper, `DoubleField > 1.0 && DoubleField < 1.00000001`, nil)
		require.NoError(t, err)
		require.False(t, rewriter.IsAlwaysFalseExpr(dblExpr))
	})

	t.Run("inclusive range between float32-equal bounds reduces to tight inclusive binary range", func(t *testing.T) {
		expr, err := parser.ParseExpr(helper, `Float32Field >= 1.0 && Float32Field <= 1.00000001`, nil)
		require.NoError(t, err)
		require.False(t, rewriter.IsAlwaysFalseExpr(expr))
		bre := expr.GetBinaryRangeExpr()
		require.NotNil(t, bre)
		require.True(t, bre.GetLowerInclusive())
		require.True(t, bre.GetUpperInclusive())
		require.Equal(t, float32(1.0), float32(bre.GetLowerValue().GetFloatVal()))
		require.Equal(t, float32(1.0), float32(bre.GetUpperValue().GetFloatVal()))
	})

	t.Run("IN with Equal uses float32 equality", func(t *testing.T) {
		expr, err := parser.ParseExpr(helper, `Float32Field in [1.0, 2.0] && Float32Field == 1.00000001`, nil)
		require.NoError(t, err)
		require.False(t, rewriter.IsAlwaysFalseExpr(expr))
		ure := expr.GetUnaryRangeExpr()
		require.NotNil(t, ure)
		require.Equal(t, planpb.OpType_Equal, ure.GetOp())
		require.Equal(t, float32(1.0), float32(ure.GetValue().GetFloatVal()))
	})

	t.Run("IN intersected with IN uses float32 equality", func(t *testing.T) {
		expr, err := parser.ParseExpr(helper, `Float32Field in [1.0, 2.0] && Float32Field in [1.00000001, 3.0]`, nil)
		require.NoError(t, err)
		require.False(t, rewriter.IsAlwaysFalseExpr(expr))
		te := expr.GetTermExpr()
		require.NotNil(t, te)
		require.Len(t, te.GetValues(), 1)
		require.Equal(t, float32(1.0), float32(te.GetValues()[0].GetFloatVal()))
	})

	t.Run("IN filtered by strict range uses float32 comparison", func(t *testing.T) {
		expr, err := parser.ParseExpr(helper, `Float32Field in [1.0, 2.0] && Float32Field > 1.00000001`, nil)
		require.NoError(t, err)
		require.False(t, rewriter.IsAlwaysFalseExpr(expr))
		te := expr.GetTermExpr()
		require.NotNil(t, te)
		require.Len(t, te.GetValues(), 1)
		require.Equal(t, float32(2.0), float32(te.GetValues()[0].GetFloatVal()))
	})

	t.Run("indexed ARRAY<FLOAT> IN with NotEqual is not dropped via float64 mismatch", func(t *testing.T) {
		col := &planpb.ColumnInfo{
			FieldId:     201,
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Float,
			NestedPath:  []string{"0"},
		}
		input := &planpb.Expr{
			Expr: &planpb.Expr_BinaryExpr{
				BinaryExpr: &planpb.BinaryExpr{
					Op: planpb.BinaryExpr_LogicalAnd,
					Left: &planpb.Expr{
						Expr: &planpb.Expr_TermExpr{
							TermExpr: &planpb.TermExpr{
								ColumnInfo: col,
								Values: []*planpb.GenericValue{
									{Val: &planpb.GenericValue_FloatVal{FloatVal: 1.0}},
									{Val: &planpb.GenericValue_FloatVal{FloatVal: 1.00000001}},
								},
							},
						},
					},
					Right: &planpb.Expr{
						Expr: &planpb.Expr_UnaryRangeExpr{
							UnaryRangeExpr: &planpb.UnaryRangeExpr{
								ColumnInfo: col,
								Op:         planpb.OpType_NotEqual,
								Value:      &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: 1.0}},
							},
						},
					},
				},
			},
		}
		res := rewriter.RewriteExprWithConfig(input, true)
		be := res.GetBinaryExpr()
		require.NotNil(t, be, "ARRAY<FLOAT> IN + != must stay unmerged to preserve float32 narrowing")
		require.Equal(t, planpb.BinaryExpr_LogicalAnd, be.GetOp())
	})
}

func TestRewrite_MandatoryNormalization_TermSortAndValueExpr(t *testing.T) {
	col := &planpb.ColumnInfo{
		FieldId:        101,
		DataType:       schemapb.DataType_Int64,
		IsElementLevel: true,
	}

	for _, optimizeEnabled := range []bool{false, true} {
		t.Run("MatchExpr sorts TermExpr and normalizes ValueExpr(bool)", func(t *testing.T) {
			input := &planpb.Expr{
				Expr: &planpb.Expr_MatchExpr{
					MatchExpr: &planpb.MatchExpr{
						StructName: "s",
						MatchType:  planpb.MatchType_MatchAny,
						Predicate: &planpb.Expr{
							Expr: &planpb.Expr_BinaryExpr{
								BinaryExpr: &planpb.BinaryExpr{
									Op: planpb.BinaryExpr_LogicalAnd,
									Left: &planpb.Expr{
										Expr: &planpb.Expr_TermExpr{
											TermExpr: &planpb.TermExpr{
												ColumnInfo: col,
												Values: []*planpb.GenericValue{
													{Val: &planpb.GenericValue_Int64Val{Int64Val: 3}},
													{Val: &planpb.GenericValue_Int64Val{Int64Val: 1}},
													{Val: &planpb.GenericValue_Int64Val{Int64Val: 2}},
												},
											},
										},
									},
									Right: &planpb.Expr{
										Expr: &planpb.Expr_ValueExpr{
											ValueExpr: &planpb.ValueExpr{
												Value: &planpb.GenericValue{
													Val: &planpb.GenericValue_BoolVal{BoolVal: true},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			}
			res := rewriter.RewriteExprWithConfig(input, optimizeEnabled)
			me := res.GetMatchExpr()
			require.NotNil(t, me)
			pred := me.GetPredicate()
			require.NotNil(t, pred)

			// Walk predicate: no ValueExpr(bool) may remain, and TermExpr must be sorted [1, 2, 3].
			var foundTerm *planpb.TermExpr
			var walk func(*planpb.Expr)
			walk = func(e *planpb.Expr) {
				if e == nil {
					return
				}
				require.Nil(t, e.GetValueExpr(), "ValueExpr(bool) must not remain in MatchExpr predicate")
				if te := e.GetTermExpr(); te != nil {
					foundTerm = te
				}
				if be := e.GetBinaryExpr(); be != nil {
					walk(be.GetLeft())
					walk(be.GetRight())
				}
				if ue := e.GetUnaryExpr(); ue != nil {
					walk(ue.GetChild())
				}
			}
			walk(pred)
			require.NotNil(t, foundTerm)
			require.Len(t, foundTerm.GetValues(), 3)
			require.Equal(t, int64(1), foundTerm.GetValues()[0].GetInt64Val())
			require.Equal(t, int64(2), foundTerm.GetValues()[1].GetInt64Val())
			require.Equal(t, int64(3), foundTerm.GetValues()[2].GetInt64Val())
		})
	}

	t.Run("root constant and NOT(constant) normalize when EnabledOptimizeExpr is false", func(t *testing.T) {
		pt := paramtable.Get()
		pt.Save(pt.CommonCfg.EnabledOptimizeExpr.Key, "false")
		t.Cleanup(func() {
			pt.Reset(pt.CommonCfg.EnabledOptimizeExpr.Key)
		})
		helper := buildSchemaHelperForRewriteT(t)

		expr, err := parser.ParseExpr(helper, `1 == 1`, nil)
		require.NoError(t, err)
		require.True(t, rewriter.IsAlwaysTrueExpr(expr))

		expr, err = parser.ParseExpr(helper, `not (1 == 1)`, nil)
		require.NoError(t, err)
		require.Nil(t, expr.GetValueExpr())
		require.True(t, rewriter.IsAlwaysFalseExpr(expr))

		// Direct AST NOT(ValueExpr(true)) must also normalize its child even when optimize=false.
		notValTrue := &planpb.Expr{
			Expr: &planpb.Expr_UnaryExpr{
				UnaryExpr: &planpb.UnaryExpr{
					Op: planpb.UnaryExpr_Not,
					Child: &planpb.Expr{
						Expr: &planpb.Expr_ValueExpr{
							ValueExpr: &planpb.ValueExpr{
								Value: &planpb.GenericValue{
									Val: &planpb.GenericValue_BoolVal{BoolVal: true},
								},
							},
						},
					},
				},
			},
		}
		res := rewriter.RewriteExprWithConfig(notValTrue, false)
		ue := res.GetUnaryExpr()
		require.NotNil(t, ue)
		require.Equal(t, planpb.UnaryExpr_Not, ue.GetOp())
		require.True(t, rewriter.IsAlwaysTrueExpr(ue.GetChild()))
	})

	t.Run("OR domain-covering float ranges do not fold to AlwaysTrue", func(t *testing.T) {
		floatHelper := buildFloat32SchemaHelperT(t)
		for _, exprStr := range []string{
			`Float32Field < 0.0 || Float32Field == 0.0 || Float32Field > 0.0`,
			`DoubleField < 0.0 || DoubleField == 0.0 || DoubleField > 0.0`,
		} {
			expr, err := parser.ParseExpr(floatHelper, exprStr, nil)
			require.NoError(t, err, exprStr)
			require.False(t, rewriter.IsAlwaysTrueExpr(expr), exprStr)
		}

		// Non-nullable struct element float subfield must also stay unfolded (legacy stored NaN safety).
		elemFloatCol := &planpb.ColumnInfo{
			FieldId:        401,
			DataType:       schemapb.DataType_Array,
			ElementType:    schemapb.DataType_Float,
			IsElementLevel: true,
		}
		makeRange := func(op planpb.OpType, v float64) *planpb.Expr {
			return &planpb.Expr{
				Expr: &planpb.Expr_UnaryRangeExpr{
					UnaryRangeExpr: &planpb.UnaryRangeExpr{
						ColumnInfo: elemFloatCol,
						Op:         op,
						Value:      &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: v}},
					},
				},
			}
		}
		elemOr := &planpb.Expr{
			Expr: &planpb.Expr_BinaryExpr{
				BinaryExpr: &planpb.BinaryExpr{
					Op:   planpb.BinaryExpr_LogicalOr,
					Left: makeRange(planpb.OpType_LessThan, 0.0),
					Right: &planpb.Expr{
						Expr: &planpb.Expr_BinaryExpr{
							BinaryExpr: &planpb.BinaryExpr{
								Op:    planpb.BinaryExpr_LogicalOr,
								Left:  makeRange(planpb.OpType_Equal, 0.0),
								Right: makeRange(planpb.OpType_GreaterThan, 0.0),
							},
						},
					},
				},
			},
		}
		require.False(t, rewriter.IsAlwaysTrueExpr(rewriter.RewriteExprWithConfig(elemOr, true)))

		// Non-nullable integer domain cover with equality point still folds to AlwaysTrue.
		intHelper := buildSchemaHelperForRewriteT(t)
		intExpr, err := parser.ParseExpr(intHelper, `Int64Field < 0 || Int64Field == 0 || Int64Field > 0`, nil)
		require.NoError(t, err)
		require.True(t, rewriter.IsAlwaysTrueExpr(intExpr))
	})

	t.Run("CallExpr boolean parameter keeps ValueExpr untouched", func(t *testing.T) {
		call := &planpb.Expr{
			Expr: &planpb.Expr_CallExpr{
				CallExpr: &planpb.CallExpr{
					FunctionName: "dummy_fn",
					FunctionParameters: []*planpb.Expr{
						{
							Expr: &planpb.Expr_ValueExpr{
								ValueExpr: &planpb.ValueExpr{
									Value: &planpb.GenericValue{
										Val: &planpb.GenericValue_BoolVal{BoolVal: true},
									},
								},
							},
						},
					},
				},
			},
		}
		res := rewriter.RewriteExprWithConfig(call, true)
		require.NotNil(t, res.GetCallExpr())
		require.NotNil(t, res.GetCallExpr().GetFunctionParameters()[0].GetValueExpr())
	})
}

func TestRewrite_IsInFieldPreservedAndNilSortSafe(t *testing.T) {
	col := &planpb.ColumnInfo{
		FieldId:     301,
		DataType:    schemapb.DataType_Array,
		ElementType: schemapb.DataType_Int64,
	}

	t.Run("single-value IsInField TermExpr is not rewritten to UnaryRangeExpr", func(t *testing.T) {
		inField := &planpb.Expr{
			Expr: &planpb.Expr_TermExpr{
				TermExpr: &planpb.TermExpr{
					ColumnInfo: col,
					Values: []*planpb.GenericValue{
						{Val: &planpb.GenericValue_Int64Val{Int64Val: 42}},
					},
					IsInField: true,
				},
			},
		}
		res := rewriter.RewriteExprWithConfig(inField, true)
		te := res.GetTermExpr()
		require.NotNil(t, te, "IsInField TermExpr must remain TermExpr")
		require.True(t, te.GetIsInField())
		require.Len(t, te.GetValues(), 1)
		require.Equal(t, int64(42), te.GetValues()[0].GetInt64Val())
	})

	t.Run("NOT of single-value IsInField TermExpr is not rewritten to NotEqual", func(t *testing.T) {
		notInField := &planpb.Expr{
			Expr: &planpb.Expr_UnaryExpr{
				UnaryExpr: &planpb.UnaryExpr{
					Op: planpb.UnaryExpr_Not,
					Child: &planpb.Expr{
						Expr: &planpb.Expr_TermExpr{
							TermExpr: &planpb.TermExpr{
								ColumnInfo: col,
								Values: []*planpb.GenericValue{
									{Val: &planpb.GenericValue_Int64Val{Int64Val: 42}},
								},
								IsInField: true,
							},
						},
					},
				},
			},
		}
		res := rewriter.RewriteExprWithConfig(notInField, true)
		ue := res.GetUnaryExpr()
		require.NotNil(t, ue)
		require.Equal(t, planpb.UnaryExpr_Not, ue.GetOp())
		te := ue.GetChild().GetTermExpr()
		require.NotNil(t, te)
		require.True(t, te.GetIsInField())
	})

	t.Run("AND of two IsInField TermExprs is not merged via termGroupKey", func(t *testing.T) {
		makeInField := func(v int64) *planpb.Expr {
			return &planpb.Expr{
				Expr: &planpb.Expr_TermExpr{
					TermExpr: &planpb.TermExpr{
						ColumnInfo: col,
						Values: []*planpb.GenericValue{
							{Val: &planpb.GenericValue_Int64Val{Int64Val: v}},
						},
						IsInField: true,
					},
				},
			}
		}
		andExpr := &planpb.Expr{
			Expr: &planpb.Expr_BinaryExpr{
				BinaryExpr: &planpb.BinaryExpr{
					Op:    planpb.BinaryExpr_LogicalAnd,
					Left:  makeInField(1),
					Right: makeInField(2),
				},
			},
		}
		res := rewriter.RewriteExprWithConfig(andExpr, true)
		be := res.GetBinaryExpr()
		require.NotNil(t, be, "IsInField TermExprs must not be intersected as scalar IN sets")
		require.True(t, be.GetLeft().GetTermExpr().GetIsInField())
		require.True(t, be.GetRight().GetTermExpr().GetIsInField())
	})

	t.Run("TermExpr sorting preserves nil entry without colliding with zero value", func(t *testing.T) {
		intCol := &planpb.ColumnInfo{
			FieldId:  302,
			DataType: schemapb.DataType_Int64,
		}
		term := &planpb.Expr{
			Expr: &planpb.Expr_TermExpr{
				TermExpr: &planpb.TermExpr{
					ColumnInfo: intCol,
					Values: []*planpb.GenericValue{
						{Val: &planpb.GenericValue_Int64Val{Int64Val: 0}},
						nil,
						{Val: &planpb.GenericValue_Int64Val{Int64Val: 0}},
						{Val: &planpb.GenericValue_Int64Val{Int64Val: 5}},
					},
				},
			},
		}
		res := rewriter.RewriteExprWithConfig(term, false)
		te := res.GetTermExpr()
		require.NotNil(t, te)
		require.Len(t, te.GetValues(), 3)
		require.Equal(t, int64(0), te.GetValues()[0].GetInt64Val())
		require.Equal(t, int64(5), te.GetValues()[1].GetInt64Val())
		require.Nil(t, te.GetValues()[2])
	})
}
