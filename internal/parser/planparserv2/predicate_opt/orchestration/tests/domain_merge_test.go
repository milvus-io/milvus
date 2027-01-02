package tests

import (
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pt "github.com/milvus-io/milvus/internal/parser/planparserv2/internal/predicatetest"
	extraction "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/fact_extraction"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/reconstruction"
	cr "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter"
	merge "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/domain_merge_rewriter"
	scoped "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/scoped_contextual_rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	builtin "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	typedrewriter "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Floating IN means disjunction of IEEE equalities. This corpus deliberately
// does not reproduce the downstream binary-search bug that can match NaN rows.
func TestFloatingLogicalSemantics(t *testing.T) {
	for _, kind := range []schemapb.DataType{schemapb.DataType_Float, schemapb.DataType_Double} {
		for _, nullable := range []bool{false, true} {
			helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "f", DataType: kind, Nullable: nullable},
				{FieldID: 102, Name: "x", DataType: schemapb.DataType_Int64},
			}})
			require.NoError(t, err)
			col := &planpb.ColumnInfo{FieldId: 101, DataType: kind, Nullable: nullable}
			cmp := func(op planpb.OpType, v float64) *planpb.Expr { return unaryRange(col, op, f64Val(v)) }
			eq := func(v float64) *planpb.Expr { return cmp(planpb.OpType_Equal, v) }
			ne := func(v float64) *planpb.Expr { return cmp(planpb.OpType_NotEqual, v) }
			in := func(vs ...float64) *planpb.Expr {
				values := make([]*planpb.GenericValue, 0, len(vs))
				for _, v := range vs {
					values = append(values, f64Val(v))
				}
				return &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{ColumnInfo: col, Values: values}}}
			}
			// Synthetic plans bypass parser rejection. IEEE equality never matches
			// NaN, so the typed result needs no separate NaN comparison.
			nan := math.Float64frombits(0x7ff8000000000042)
			wantFinite := map[string]*planpb.Expr{
				"nan_eq_union":        eq(1),
				"nan_mixed_union":     in(1, 2),
				"nan_ne_intersection": ne(1),
			}
			for _, tc := range []struct {
				name   string
				source *planpb.Expr
				want   func(float64) bool
			}{
				{"in_and_ne", andExpr(in(1, 2), ne(2)), func(f float64) bool { return f == 1 }},
				{"in_or_ne", orExpr(in(1, 2), ne(1)), func(float64) bool { return true }},
				{"generated_in", orExpr(eq(1), eq(2)), func(f float64) bool { return f == 1 || f == 2 }},
				{"generated_not_in", andExpr(ne(1), ne(2)), func(f float64) bool { return f != 1 && f != 2 }},
				{"in_intersection", andExpr(in(1, 2), in(2, 3)), func(f float64) bool { return f == 2 }},
				{"in_union", orExpr(in(1, 2), in(2, 3)), func(f float64) bool { return f == 1 || f == 2 || f == 3 }},
				{"in_and_not_in", andExpr(in(1, 2, 3), pt.Negate(in(2, 4))), func(f float64) bool { return f == 1 || f == 3 }},
				{"in_or_not_in", orExpr(in(1, 2), pt.Negate(in(2, 3))), func(f float64) bool { return f != 3 }},
				{"not_in_and_not_in", andExpr(pt.Negate(in(1, 2)), pt.Negate(in(2, 3))), func(f float64) bool { return f != 1 && f != 2 && f != 3 }},
				{"not_in_or_not_in", orExpr(pt.Negate(in(1, 2)), pt.Negate(in(2, 3))), func(f float64) bool { return f != 2 }},
				{"range_guard", andExpr(cmp(planpb.OpType_GreaterThan, 1), in(1, 2)), func(f float64) bool { return f == 2 }},
				{"range_points", orExpr(andExpr(cmp(planpb.OpType_GreaterEqual, 1), cmp(planpb.OpType_LessEqual, 1)), andExpr(cmp(planpb.OpType_GreaterEqual, 2), cmp(planpb.OpType_LessEqual, 2))), func(f float64) bool { return f == 1 || f == 2 }},
				{"ordered_universe_excludes_nan", orExpr(cmp(planpb.OpType_LessThan, 0), cmp(planpb.OpType_GreaterEqual, 0)), func(f float64) bool { return !math.IsNaN(f) }},
				{"nan_member", in(1, nan), func(f float64) bool { return f == 1 }},
				{"only_nan_member", in(nan), func(float64) bool { return false }},
				{"only_nan_exclusion", pt.Negate(in(nan)), func(float64) bool { return true }},
				{"nan_in_merge", andExpr(in(1, 2, nan), ne(2)), func(f float64) bool { return f == 1 }},
				{"nan_eq", eq(nan), func(float64) bool { return false }},
				{"nan_ne", ne(nan), func(float64) bool { return true }},
				{"nan_eq_union", orExpr(eq(nan), eq(1)), func(f float64) bool { return f == 1 }},
				{"nan_mixed_union", orExpr(eq(1), eq(2), eq(nan)), func(f float64) bool { return f == 1 || f == 2 }},
				{"nan_ne_intersection", andExpr(ne(nan), ne(1)), func(f float64) bool { return f != 1 }},
				{"nan_ordered", cmp(planpb.OpType_GreaterEqual, nan), func(float64) bool { return false }},
				{"zero_duplicates", andExpr(in(math.Copysign(0, -1), 0, 1), ne(1)), func(f float64) bool { return f == 0 }},
				{"infinities", orExpr(eq(math.Inf(-1)), eq(math.Inf(1))), func(f float64) bool { return math.IsInf(f, 0) }},
			} {
				for _, variant := range []string{"plain", "reversed", "not", "mixed"} {
					if variant == "reversed" && tc.source.GetBinaryExpr() == nil {
						continue
					}
					t.Run(fmt.Sprintf("%s/nullable=%t/%s/%s", kind, nullable, tc.name, variant), func(t *testing.T) {
						source := proto.Clone(tc.source).(*planpb.Expr)
						switch variant {
						case "reversed":
							b := source.GetBinaryExpr()
							b.Left, b.Right = b.Right, b.Left
						case "not":
							source = pt.Negate(source)
						case "mixed":
							source = andExpr(source, eqI64(&planpb.ColumnInfo{FieldId: 102, DataType: schemapb.DataType_Int64}, 7))
						}
						samples := []any{math.Inf(-1), float64(-1), math.Copysign(0, -1), float64(0), float64(1), float64(1.5), float64(2), float64(3), float64(4), math.Inf(1), nan}
						if kind == schemapb.DataType_Float {
							samples = append(samples, float64(math.SmallestNonzeroFloat32), float64(math.MaxFloat32), float64(math.Nextafter32(1, 2)))
						} else {
							samples = append(samples, math.SmallestNonzeroFloat64, math.MaxFloat64, math.Nextafter(1, 2))
						}
						if nullable {
							samples = append(samples, nil)
						}
						xValues := []int64{7}
						if variant == "mixed" {
							xValues = []int64{6, 7}
						}
						var rows []pt.Row
						var wants []pt.Truth
						for _, value := range samples {
							for _, x := range xValues {
								want := pt.Unknown
								if value != nil {
									want = pt.Bool(tc.want(value.(float64)))
								}
								if variant == "not" {
									want = pt.Not(want)
								}
								if variant == "mixed" {
									want = pt.And(want, pt.Bool(x == 7))
								}
								rows = append(rows, pt.Row{101: value, 102: x})
								wants = append(wants, want)
							}
						}
						outputs := checkFloatingLogicalStages(t, source, helper, rows, wants, variant != "mixed")

						if expected := wantFinite[tc.name]; expected != nil {
							switch variant {
							case "not":
								expected = pt.Negate(expected)
							case "mixed":
								expected = andExpr(expected, eqI64(&planpb.ColumnInfo{FieldId: 102, DataType: schemapb.DataType_Int64}, 7))
							}
							require.True(t, proto.Equal(expected, outputs["pipeline"]), "want %v, got %v", expected, outputs["pipeline"])
						}

						if variant == "plain" && (tc.name == "generated_in" || tc.name == "generated_not_in") {
							for _, stage := range []string{"reconstruction", "domain_merge", "pipeline"} {
								result := outputs[stage]
								if tc.name == "generated_not_in" && stage != "reconstruction" {
									// Direct reconstruction admits NOT IN, but rewrite acceptance keeps
									// the original two inequalities because they cost fewer operations.
									require.True(t, proto.Equal(source, result), stage)
									continue
								}
								require.NotNil(t, result, "%s must generate membership", stage)
								if tc.name == "generated_not_in" {
									result = result.GetUnaryExpr().GetChild()
								}
								require.Len(t, result.GetTermExpr().GetValues(), 2, stage)
							}
						}
					})
				}
			}
		}
	}
}

// Exercise timestamp set and range algebra independently of the legacy schedule.
func TestTimestampDomains(t *testing.T) {
	for _, nullable := range []bool{false, true} {
		t.Run(fmt.Sprintf("nullable_%t", nullable), func(t *testing.T) {
			helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 101, Name: "ts", DataType: schemapb.DataType_Timestamptz, Nullable: nullable},
			}})
			require.NoError(t, err)
			col := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Timestamptz, Nullable: nullable}
			cmp := func(op planpb.OpType, n int64) *planpb.Expr {
				return unaryRange(col, op, &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: n}})
			}
			t.Run("bound_template", func(t *testing.T) {
				source := cmp(planpb.OpType_GreaterThan, -1)
				source.GetUnaryRangeExpr().TemplateVariableName = "since"
				snapshot := proto.Clone(source)
				served, err := builtin.Optimize(source, helper, func(*planpb.Expr) error { return nil })
				require.NoError(t, err)
				require.True(t, proto.Equal(snapshot, served))
				require.True(t, proto.Equal(snapshot, source))
			})
			rows := []pt.Row{}
			for _, n := range []int64{math.MinInt64, math.MinInt64 + 1, -1, 0, 1, 2, 3, 4, 9007199254740992, 9007199254740993, math.MaxInt64 - 1, math.MaxInt64} {
				rows = append(rows, pt.Row{101: n})
			}
			if nullable {
				rows = append(rows, pt.Row{101: nil})
			}
			for _, tc := range []struct {
				name   string
				source *planpb.Expr
				want   func(int64) bool
			}{
				{"union", orExpr(eqI64(col, 1), eqI64(col, 3)), func(n int64) bool { return n == 1 || n == 3 }},
				{"exclusion", andExpr(cmp(planpb.OpType_NotEqual, 1), cmp(planpb.OpType_NotEqual, 3)), func(n int64) bool { return n != 1 && n != 3 }},
				{"set_intersection", andExpr(termI64(col, 0, 1, 3), termI64(col, 1, 3, 4)), func(n int64) bool { return n == 1 || n == 3 }},
				{"range_filter", andExpr(termI64(col, -1, 1, 3), cmp(planpb.OpType_GreaterThan, 0)), func(n int64) bool { return n == 1 || n == 3 }},
				{"binary_range", andExpr(&planpb.Expr{Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{
					ColumnInfo: col, LowerValue: eqI64(col, 0).GetUnaryRangeExpr().GetValue(), UpperValue: eqI64(col, 4).GetUnaryRangeExpr().GetValue(), LowerInclusive: true, UpperInclusive: true,
				}}}, cmp(planpb.OpType_GreaterThan, 1)), func(n int64) bool { return n > 1 && n <= 4 }},
				{"precision", andExpr(termI64(col, 9007199254740992, 9007199254740993), cmp(planpb.OpType_NotEqual, 9007199254740992)), func(n int64) bool { return n == 9007199254740993 }},
				{"open_min", andExpr(cmp(planpb.OpType_GreaterThan, math.MinInt64), cmp(planpb.OpType_LessEqual, math.MinInt64+1)), func(n int64) bool { return n == math.MinInt64+1 }},
				{"open_max", andExpr(cmp(planpb.OpType_GreaterEqual, math.MaxInt64-1), cmp(planpb.OpType_LessThan, math.MaxInt64)), func(n int64) bool { return n == math.MaxInt64-1 }},
			} {
				t.Run(tc.name, func(t *testing.T) {
					merged, changed := pt.DomainMerge(t, tc.source, helper)
					if tc.name == "exclusion" {
						require.False(t, changed)
						require.True(t, proto.Equal(tc.source, merged))
					} else {
						require.True(t, changed)
					}
					validations := 0
					served, err := builtin.Optimize(tc.source, helper, func(*planpb.Expr) error { validations++; return nil })
					require.NoError(t, err)
					require.Equal(t, 1, validations)
					if tc.name == "exclusion" {
						require.True(t, proto.Equal(tc.source, served))
					}
					for _, candidate := range []*planpb.Expr{merged, served} {
						pt.WalkLogical(candidate, func(e *planpb.Expr) {
							var c *planpb.ColumnInfo
							if u := e.GetUnaryRangeExpr(); u != nil {
								c = u.GetColumnInfo()
							}
							if term := e.GetTermExpr(); term != nil {
								c = term.GetColumnInfo()
							}
							if c != nil {
								require.Equal(t, schemapb.DataType_Timestamptz, c.GetDataType())
								require.Equal(t, nullable, c.GetNullable())
							}
						})
						for _, row := range rows {
							want := pt.Unknown
							if n, ok := row[101].(int64); ok {
								want = pt.Bool(tc.want(n))
							}
							require.Equal(t, want, pt.Eval(t, candidate, row, nil))
							require.Equal(t, pt.Not(want), pt.Eval(t, pt.Negate(candidate), row, nil))
						}
					}
				})
			}
		})
	}
}

// Check each layer independently against IEEE/equality-based truth, not native
// binary-search membership. The known downstream NaN bug is not this oracle.
func checkFloatingLogicalStages(t *testing.T, source *planpb.Expr, schema *typeutil.SchemaHelper, rows []pt.Row, want []pt.Truth, singleColumn bool) map[string]*planpb.Expr {
	t.Helper()
	snapshot := proto.Clone(source)
	wire := proto.MarshalOptions{Deterministic: true}
	before, err := wire.Marshal(snapshot)
	require.NoError(t, err)
	context := runtime.SharedFunctionContext()
	root, err := translation.NewTranslator(schema, context).FromExpr(source, nil)
	require.NoError(t, err)
	require.NoError(t, expressions.CheckSanity(root))
	outputs := map[string]*planpb.Expr{"source": source}
	export := func(name string, candidate expressions.Expression) {
		require.True(t, root.Type().Equal(candidate.Type()), name)
		require.NoError(t, expressions.CheckSanity(candidate), name)
		for i, row := range rows {
			require.Equal(t, want[i], evalFloatingTyped(t, candidate, row), "%s typed row=%v", name, row)
		}
		result, err := candidate.ToExpr()
		if err != nil {
			// Existing export limitation: NaN membership literals may remain
			// after a standalone pass. Check their typed logical outcome above.
			require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
			require.ErrorContains(t, err, "NaN IN predicate literal is unsupported")
			return
		}
		outputs[name] = result
	}
	summary, exact := extraction.NewScalarExtractor(context).Extract(root).Summary().Get()
	require.Equal(t, singleColumn, exact, "single-column fixtures must have exact summaries")
	if exact {
		for i, row := range rows {
			truth := semantics.False
			if row[101] == nil {
				var present bool
				truth, present = summary.NullTruth().Get()
				require.True(t, present)
			} else {
				value := semantics.NewFloat(summary.Operand().Type().WithNullability(false), row[101].(float64))
				if summary.TrueSet().NonNullValues().Contains(value) {
					truth = semantics.True
				} else if summary.NullSet().NonNullValues().Contains(value) {
					truth = semantics.Null
				}
			}
			expected := map[pt.Truth]semantics.TruthValue{pt.False: semantics.False, pt.True: semantics.True, pt.Unknown: semantics.Null}[want[i]]
			require.Equal(t, expected, truth, "extraction row=%v", row)
		}
		if rebuilt, present := reconstruction.NewScalarReconstructor(context).Reconstruct(summary, reconstruction.CanonicalBehavior).Get(); present {
			export("reconstruction", rebuilt)
		}
	}
	flat, err := typedrewriter.NewExpressionTreeRewriter[struct{}](cr.NewLogicalFlatteningRewriter()).Rewrite(root, struct{}{})
	require.NoError(t, err)
	for name, rule := range map[string]typedrewriter.ExpressionRewriter[struct{}]{
		"domain_merge":      merge.NewDomainMergeRewriter(context),
		"scoped_contextual": scoped.NewScopedContextualRewriter(context),
	} {
		candidate, err := typedrewriter.NewExpressionTreeRewriter[struct{}](rule).Rewrite(flat, struct{}{})
		require.NoError(t, err, name)
		export(name, candidate)
	}
	validations := 0
	var validated *planpb.Expr
	candidate, err := builtin.Optimize(source, schema, func(e *planpb.Expr) error { validations++; validated = e; return nil })
	if err != nil {
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
		require.ErrorContains(t, err, "NaN IN predicate literal is unsupported")
		require.Zero(t, validations)
		require.Nil(t, candidate)
		require.Same(t, source, builtin.Apply(source, schema, func(*planpb.Expr) error { t.Fatal("refused export reached validation"); return nil }))
		outputs["fallback"] = source
	} else {
		require.Equal(t, 1, validations)
		require.Same(t, validated, candidate)
		outputs["pipeline"] = candidate
	}
	for name, result := range outputs {
		for i, row := range rows {
			require.Equal(t, want[i], pt.Eval(t, result, row, nil), "%s row=%v result=%v", name, row, result)
		}
	}
	require.True(t, proto.Equal(snapshot, source), "attempt mutated source")
	// proto.Equal treats all NaN payloads as equal.
	after, err := wire.Marshal(source)
	require.NoError(t, err)
	require.Equal(t, before, after, "attempt changed the source encoding")
	return outputs
}

// Evaluate NaN-containing typed IN directly because its native export currently
// refuses. Other atoms use the independent plan oracle, never scalar summaries.
func evalFloatingTyped(t *testing.T, node expressions.Expression, row pt.Row) pt.Truth {
	t.Helper()
	if logical, ok := node.(*expressions.LogicalExpression); ok {
		if logical.Operator() == expressions.Not {
			return pt.Not(evalFloatingTyped(t, logical.ChildAt(0), row))
		}
		result := pt.True
		if logical.Operator() == expressions.Or {
			result = pt.False
		}
		for _, child := range logical.Children() {
			value := evalFloatingTyped(t, child, row)
			if logical.Operator() == expressions.And {
				result = pt.And(result, value)
			} else {
				result = pt.Or(result, value)
			}
		}
		return result
	}
	if in, ok := node.(*expressions.SpecialFormExpression); ok && in.Form() == expressions.In {
		ref, ok := in.ChildAt(0).(*expressions.ReferenceExpression)
		require.True(t, ok)
		value := row[ref.FieldID()]
		if value == nil {
			return pt.Unknown
		}
		for _, child := range in.Children()[1:] {
			literal, ok := child.(*expressions.LiteralExpression)
			require.True(t, ok)
			if value.(float64) == literal.Value().Float() {
				return pt.True
			}
		}
		return pt.False
	}
	plan, err := node.ToExpr()
	require.NoError(t, err)
	return pt.Eval(t, plan, row, nil)
}
