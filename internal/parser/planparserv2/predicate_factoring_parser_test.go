package planparserv2_test

import (
	"fmt"
	"math"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	pt "github.com/milvus-io/milvus/internal/parser/planparserv2/internal/predicatetest"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/normalization"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/reconstruction"
	factoring "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/common_factoring_rewriter"
	merge "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/concrete_rewriter/domain_merge_rewriter"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	builtin "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/translation"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Exercise the actual parser boundary, including its placement validator. These
// inputs are already normalized; only an accepted optimizer attempt should
// factor common terms or merge tenant predicates.
func TestFactoringParserIntegration(t *testing.T) {
	for _, direction := range []struct {
		name, query  string
		mergedTenant string
	}{
		{"or", `(tenant == 7 and price > 100) or (tenant == 7 and rating > 4)`, ""},
		{"and", `(tenant == 7 or price > 100) and (tenant == 7 or rating > 4)`, ""},
		{"discrete_or", `(tenant in [7,8] or tenant in [8,9]) and price > 100`, `tenant in [7,8,9]`},
		{"range_and", `tenant in [7,8,9] and tenant > 7 and price > 100`, `tenant in [8,9]`},
		{"range_or", `(7 < tenant < 10 or 8 < tenant < 12) and price > 100`, `tenant in [8,9,10,11]`},
		{"discrete_and", `tenant not in [7,8] and tenant not in [8,9] and price > 100`, `tenant not in [7,8,9]`},
	} {
		for _, mode := range []struct {
			name   string
			legacy bool
		}{
			{"legacy_enabled", true},
			{"legacy_disabled", false},
		} {
			for _, stage := range []string{"disabled", "accepted", "import", "sanity", "rewrite", "export", "missing_export", "validation"} {
				t.Run(fmt.Sprintf("%s/%s/%s", direction.name, mode.name, stage), func(t *testing.T) {
					configure := pt.Switches(t)
					configure(mode.legacy, stage != "disabled")
					schema := pt.FactorSchema(t)
					factor := pt.ParseRaw(t, schema, `tenant == 7`)
					query := direction.query
					wantSource := pt.ParseRaw(t, schema, query)
					var wantMerged, price *planpb.Expr
					if direction.mergedTenant != "" {
						price = pt.ParseRaw(t, schema, "price > 100")
						wantMerged = pt.ParseRaw(t, schema, "("+direction.mergedTenant+") and price > 100")
					}
					// Capture the actual fallback pointer even when Apply is bypassed.
					var prefix, snapshot *planpb.Expr
					var normalize func(*planpb.Expr) *planpb.Expr
					prefixCalls := 0
					patch := mockey.Mock(normalization.Normalize).Origin(&normalize).To(func(source *planpb.Expr) *planpb.Expr {
						prefixCalls++
						prefix = normalize(source)
						snapshot = proto.Clone(prefix).(*planpb.Expr)
						return prefix
					}).Build()
					t.Cleanup(func() { patch.UnPatch() })
					injected := merr.WrapErrServiceInternalMsg("injected optimizer integration failure")
					var fault *mockey.Mocker
					switch stage {
					case "import":
						fault = mockey.Mock((*translation.Translator).FromExpr).Return(nil, injected).Build()
					case "sanity":
						fault = mockey.Mock(expressions.CheckSanity).Return(injected).Build()
					case "rewrite":
						if direction.mergedTenant != "" {
							fault = mockey.Mock((*merge.DomainMergeRewriter).RewriteLogical).Return(utils.Optional[expressions.Expression]{}, injected).Build()
						} else {
							fault = mockey.Mock((*factoring.CommonFactoringRewriter).RewriteLogical).Return(utils.Optional[expressions.Expression]{}, injected).Build()
						}
					case "export":
						fault = mockey.Mock((*expressions.LogicalExpression).ToExpr).Return(nil, injected).Build()
					case "missing_export":
						fault = mockey.Mock((*expressions.LogicalExpression).ToExpr).Return(nil, nil).Build()
					case "validation":
						// The parser accepts the prefix; the real post-export validator
						// rejects this deliberately misplaced element-filter candidate.
						invalid := pt.Negate(&planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{
							ElementFilterExpr: &planpb.ElementFilterExpr{},
						}})
						fault = mockey.Mock((*expressions.LogicalExpression).ToExpr).Return(invalid, nil).Build()
					}
					if fault != nil {
						t.Cleanup(func() { fault.UnPatch() })
					}
					observation := observeParserAttempt(t)
					served, err := parser.ParseExpr(schema, query, nil)
					require.NoError(t, err)
					require.Equal(t, 1, prefixCalls)
					require.True(t, proto.Equal(snapshot, prefix), "attempt must not mutate its fallback")
					require.True(t, proto.Equal(wantSource, prefix), "unexpected reduction before optimization: %v", prefix)
					wantPrefix := 2
					if direction.mergedTenant != "" {
						require.GreaterOrEqual(t, pt.AtomCount(prefix), 3)
					} else {
						require.Equal(t, wantPrefix, pt.CountEqual(prefix, factor))
					}
					if stage == "disabled" {
						require.Zero(t, observation.attempts)
					} else {
						require.Equal(t, 1, observation.attempts)
						require.Same(t, prefix, observation.source)
					}
					if stage == "accepted" {
						require.NoError(t, observation.err)
						require.Equal(t, 1, observation.validations)
						require.Same(t, observation.candidate, served)
						require.NotSame(t, prefix, served)
						if direction.mergedTenant != "" {
							require.Equal(t, 1, pt.CountEqual(served, price), "retain the independent price predicate")
							// Accept equivalent interval and membership representations.
							rows := pt.EnumerateRows([]int64{pt.FactorTenant, pt.FactorPrice}, map[int64][]any{
								pt.FactorTenant: {nil, int64(6), int64(7), int64(8), int64(9), int64(10), int64(11), int64(12)},
								pt.FactorPrice:  {nil, 100.0, 101.0},
							})
							pt.RequireSameThreeValued(t, wantMerged, served, rows, query)
							translator := translation.NewTranslator(schema, runtime.SharedFunctionContext())
							before, err := translator.FromExpr(prefix, semantics.BoolType)
							require.NoError(t, err)
							after, err := translator.FromExpr(served, semantics.BoolType)
							require.NoError(t, err)
							require.Less(t, reconstruction.MeasureExpression(after).EstimatedOperations, reconstruction.MeasureExpression(before).EstimatedOperations)
						} else {
							require.Equal(t, 1, pt.CountEqual(served, factor))
						}
						pt.RequireSameThreeValued(t, prefix, served, pt.FactorRows(), query)
						pt.RequireSameThreeValued(t, pt.Negate(prefix), pt.Negate(served), pt.FactorRows(), query)
						return
					}
					require.Same(t, prefix, served)
					require.True(t, proto.Equal(snapshot, served))
					if direction.mergedTenant == "" {
						require.Equal(t, wantPrefix, pt.CountEqual(served, factor))
					}
					require.Nil(t, observation.candidate)
					switch stage {
					case "disabled":
						require.NoError(t, observation.err)
					case "import":
						require.ErrorIs(t, observation.err, injected)
						require.ErrorContains(t, observation.err, "predicate orchestration: import")
					case "missing_export":
						require.ErrorContains(t, observation.err, "missing export candidate")
					case "validation":
						require.ErrorContains(t, observation.err, "predicate orchestration: validation")
						require.ErrorContains(t, observation.err, "element_filter must be the top-level")
						require.Equal(t, 1, observation.validations)
					default:
						require.ErrorIs(t, observation.err, injected)
						require.ErrorContains(t, observation.err, "predicate orchestration: "+stage)
					}
					if stage != "validation" {
						require.Zero(t, observation.validations)
					}
				})
			}
		}
	}
}

func TestFactoringJSONAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, predicate string
		accepted        bool
	}{
		{"numeric path", `JSONField["a"] > 1`, true},
		{"array literal", `JSONField["a"] == [1]`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			configure := pt.Switches(t)
			schema := pt.FactorSchema(t)
			configure(false, false)
			factor := pt.ParseRaw(t, schema, `tenant == 7`)
			predicate := pt.ParseRaw(t, schema, tc.predicate)
			query := `((tenant == 7 and price > 100) or (tenant == 7 and rating > 4)) and ` + tc.predicate
			configure(true, true)
			observation := observeParserAttempt(t)
			got, err := parser.ParseExpr(schema, query, nil)
			require.NoError(t, err)
			require.Equal(t, 1, observation.attempts)
			require.Equal(t, 2, pt.CountEqual(observation.source, factor))
			require.Equal(t, 1, pt.CountEqual(got, predicate))
			require.True(t, proto.Equal(observation.snapshot, observation.source))
			if tc.accepted {
				require.NoError(t, observation.err)
				require.Equal(t, 1, observation.validations)
				require.Same(t, observation.candidate, got)
				require.Equal(t, 1, pt.CountEqual(got, factor))
				var rows []pt.Row
				for _, row := range pt.FactorRows() {
					for _, value := range []any{nil, int64(0), int64(1), 1.5, "a", true} {
						copy := pt.Row{}
						for id, scalar := range row {
							copy[id] = scalar
						}
						copy[predicate.GetUnaryRangeExpr().GetColumnInfo().GetFieldId()] = map[string]any{"a": value}
						rows = append(rows, copy)
					}
				}
				pt.RequireSameThreeValued(t, observation.source, got, rows, tc.name)
				pt.RequireSameThreeValued(t, pt.Negate(observation.source), pt.Negate(got), rows, "NOT "+tc.name)
			} else {
				require.ErrorIs(t, observation.err, merr.ErrServiceUnimplemented)
				require.Zero(t, observation.validations)
				require.Nil(t, observation.candidate)
				require.Same(t, observation.source, got)
				require.Equal(t, 2, pt.CountEqual(got, factor))
			}
		})
	}
}

// Normalization belongs to the executable fallback in every switch mode.
// Both array equalities survive fallback, including the ordinary empty literal.
func TestFactoringFallbackNormalization(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		for _, builtin := range []bool{false, true} {
			t.Run(fmt.Sprintf("legacy=%t/builtin=%t", legacy, builtin), func(t *testing.T) {
				pt.Switches(t)(legacy, builtin)
				schema := predicateDomainSchema(t)
				observation := observeParserAttempt(t)
				served, err := parser.ParseExpr(schema, `x in [3,1,3] and j["k"] in [1,"v"] and a in [[],[1]]`, nil)
				require.NoError(t, err)
				if builtin {
					require.Equal(t, 1, observation.attempts)
					require.ErrorIs(t, observation.err, merr.ErrServiceUnimplemented)
					require.ErrorContains(t, observation.err, "predicate orchestration: import")
					require.Zero(t, observation.validations)
					require.Same(t, observation.source, served)
					require.True(t, proto.Equal(observation.snapshot, served))
				} else {
					require.Zero(t, observation.attempts)
				}
				terms, jsonLeaves := 0, 0
				var arraySizes []int
				var walk func(*planpb.Expr)
				walk = func(e *planpb.Expr) {
					if b := e.GetBinaryExpr(); b != nil {
						walk(b.Left)
						walk(b.Right)
					}
					if u := e.GetUnaryExpr(); u != nil {
						walk(u.Child)
					}
					if term := e.GetTermExpr(); term != nil {
						switch term.ColumnInfo.DataType {
						case schemapb.DataType_Int64:
							terms++
							require.Len(t, term.Values, 2)
							require.Equal(t, int64(1), term.Values[0].GetInt64Val())
							require.Equal(t, int64(3), term.Values[1].GetInt64Val())
						case schemapb.DataType_JSON:
							jsonLeaves++
							require.Len(t, term.Values, 1)
						default:
							t.Fatal("whole-array term was not lowered")
						}
					}
					if u := e.GetUnaryRangeExpr(); u != nil {
						switch u.ColumnInfo.DataType {
						case schemapb.DataType_JSON:
							jsonLeaves++
						case schemapb.DataType_Array:
							require.Equal(t, planpb.OpType_Equal, u.Op)
							require.True(t, u.Value.GetArrayVal().GetSameType())
							arraySizes = append(arraySizes, len(u.Value.GetArrayVal().GetArray()))
						}
					}
					require.Nil(t, e.GetBinaryArithOpEvalRangeExpr())
				}
				walk(served)
				require.Equal(t, 1, terms)
				require.Equal(t, 2, jsonLeaves)
				require.Equal(t, []int{0, 1}, arraySizes)
			})
		}
	}
}

// Sampling wrappers preserve their body without factoring after cutover.
// Unfactored baselines document the accepted coverage difference; unwrapped
// controls prove built-in activation on the same predicates.
func TestFactoringParserSamplingGate(t *testing.T) {
	for _, direction := range []struct{ name, query string }{
		{"or", `(tenant == 7 and price > 100) or (tenant == 7 and rating > 4)`},
		{"and", `(tenant == 7 or price > 100) and (tenant == 7 or rating > 4)`},
	} {
		for _, sampled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/sampled=%t", direction.name, sampled), func(t *testing.T) {
				configure := pt.Switches(t)
				configure(true, false)
				schema := pt.FactorSchema(t)
				factor := pt.ParseRaw(t, schema, `tenant == 7`)
				query := direction.query
				if sampled {
					query = "(" + query + ") and random_sample(.5)"
				}

				baseline, err := parser.ParseExpr(schema, query, nil)

				require.NoError(t, err)
				require.Equal(t, 2, countScopePredicate(baseline, factor))
				observation := observeParserAttempt(t)
				configure(true, true)
				served, err := parser.ParseExpr(schema, query, nil)
				require.NoError(t, err)
				require.Equal(t, 1, observation.attempts)
				require.NoError(t, observation.err)
				require.Equal(t, 1, observation.validations)
				require.Same(t, observation.candidate, served)
				require.True(t, proto.Equal(observation.snapshot, observation.source))
				require.Equal(t, 2, countScopePredicate(observation.source, factor))
				if sampled {
					require.NotNil(t, served.GetRandomSampleExpr())
					require.Equal(t, float32(0.5), served.GetRandomSampleExpr().SampleFactor)
					require.Same(t, observation.source, served, "accepted opaque preservation is not factoring coverage")
					require.Equal(t, 2, countScopePredicate(served, factor))
					// Compare only the deterministic body; this is not an oracle for
					// matching random draws from two native sampling executions.
					pt.RequireSameThreeValued(t, baseline.GetRandomSampleExpr().Predicate, served.GetRandomSampleExpr().Predicate, pt.FactorRows(), query)
				} else {
					require.NotSame(t, observation.source, served)
					require.Equal(t, 1, countScopePredicate(served, factor))
					pt.RequireSameThreeValued(t, baseline, served, pt.FactorRows(), query)
				}
			})
		}
	}
}

// Separates accepted reduction, accepted opaque preservation and whole-attempt refusal.
func TestFactoringScopeCoverage(t *testing.T) {
	fields := []*schemapb.FieldSchema{
		{FieldID: 100, Name: "x", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 101, Name: "a", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 102, Name: "b", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 103, Name: "j", DataType: schemapb.DataType_JSON, Nullable: true},
		{FieldID: 104, Name: "s", DataType: schemapb.DataType_String, Nullable: true},
		{FieldID: 105, Name: "f", DataType: schemapb.DataType_Float, Nullable: true},
		{FieldID: 106, Name: "tiny", DataType: schemapb.DataType_Int8, Nullable: true},
		{FieldID: 107, Name: "text", DataType: schemapb.DataType_VarChar, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "2"}}},
		{FieldID: 200, Name: "items[value]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
	}
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: fields})
	require.NoError(t, err)
	col := func(id int64) *planpb.ColumnInfo {
		return &planpb.ColumnInfo{FieldId: id, DataType: fields[id-100].DataType, Nullable: true}
	}
	iv := func(v int64) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: v}}
	}
	fv := func(v float64) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: v}}
	}
	sv := func(v string) *planpb.GenericValue {
		return &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: v}}
	}
	eq := func(id int64, v *planpb.GenericValue) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: col(id), Op: planpb.OpType_Equal, Value: v}}}
	}
	and := func(a, b *planpb.Expr) *planpb.Expr { return tailLogical(planpb.BinaryExpr_LogicalAnd, a, b) }
	or := func(a, b *planpb.Expr) *planpb.Expr { return tailLogical(planpb.BinaryExpr_LogicalOr, a, b) }
	f, a, b := eq(100, iv(1)), eq(101, iv(1)), eq(102, iv(1))
	source := func(f *planpb.Expr) *planpb.Expr { return or(and(f, a), and(proto.Clone(f).(*planpb.Expr), b)) }
	exists := func(path string) *planpb.Expr {
		return &planpb.Expr{Expr: &planpb.Expr_ExistsExpr{ExistsExpr: &planpb.ExistsExpr{Info: &planpb.ColumnInfo{FieldId: 103, DataType: schemapb.DataType_JSON, NestedPath: []string{path}}}}}
	}
	nativeRange := &planpb.Expr{Expr: &planpb.Expr_BinaryRangeExpr{BinaryRangeExpr: &planpb.BinaryRangeExpr{ColumnInfo: col(106), LowerValue: iv(-200), UpperValue: iv(100), LowerInclusive: true, UpperInclusive: true}}}
	for _, tc := range []struct {
		name          string
		factor, input *planpb.Expr
		copies        int
		refused       bool
	}{
		{"scalar", f, source(f), 1, false},
		{"exists_residual", f, or(and(f, exists("a")), and(proto.Clone(f).(*planpb.Expr), exists("b"))), 1, false},
		{"legacy_string", eq(104, sv("a")), source(eq(104, sv("a"))), 1, false},
		{"exact_float32", eq(105, fv(1.5)), source(eq(105, fv(1.5))), 1, false},
		{"narrowing_float32", eq(105, fv(float64(float32(0.1)))), source(eq(105, fv(0.1))), 1, false},
		{"integer_width", eq(106, iv(200)), source(eq(106, iv(200))), 2, true},
		{"varchar_bound", eq(107, sv("long")), source(eq(107, sv("long"))), 2, true},
		{"native_range", nativeRange, source(nativeRange), 2, false},
		{"sampling_body", f, &planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{SampleFactor: 0.5, Predicate: source(f)}}}, 2, false},
		{"element_document", f, &planpb.Expr{Expr: &planpb.Expr_ElementFilterExpr{ElementFilterExpr: &planpb.ElementFilterExpr{StructName: "items", ElementExpr: &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{ColumnInfo: &planpb.ColumnInfo{FieldId: 200, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, IsElementLevel: true}, Op: planpb.OpType_Equal, Value: iv(1)}}}, Predicate: source(f)}}}, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pt.Switches(t)(true, false)
			original := proto.Clone(tc.input)

			omitted := normalization.Normalize(proto.CloneOf(tc.input))
			// Native scalar simplification can already remove impossible out-of-width equalities.
			// Check the raw optimizer boundary too, independently of mandatory normalization.
			validated := 0
			result, err := builtin.Optimize(tc.input, helper, func(*planpb.Expr) error { validated++; return nil })
			if tc.refused {
				require.Nil(t, result)
				require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
				require.Zero(t, validated)
				require.Same(t, tc.input, builtin.Apply(tc.input, helper, func(*planpb.Expr) error { t.Fatal("refused input reached validation"); return nil }))
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, validated)
				require.Equal(t, tc.copies, countScopePredicate(result, tc.factor))
				served, err := builtin.Optimize(omitted, helper, func(*planpb.Expr) error { return nil })
				require.NoError(t, err)
				require.Equal(t, tc.copies, countScopePredicate(served, tc.factor))
			}
			require.True(t, proto.Equal(original, tc.input))
		})
	}
}

// Exercise the parser and complete schedule, including the domain merges enabled
// by String admission. The independent row oracle checks all three truth values.
func TestStringParserOptimization(t *testing.T) {
	for _, nullable := range []bool{false, true} {
		for _, tc := range []struct {
			query    string
			factored bool
		}{
			{`(s == "a" and a == 1) or (s == "a" and b == 1)`, true},
			{`(s == "a" or a == 1) and (s == "a" or b == 1)`, true},
			{`s == "a" or s == "b"`, false},
			{`s > "a" and s <= "z"`, false},
			{`s >= "a" and s < "z"`, false},
			{`s in ["", "a", "b", "界"] and s != "b"`, false},
			{`not (s == "a" and s != "a")`, false},
			{`s is null or s == "界"`, false},
		} {
			t.Run(fmt.Sprintf("nullable=%t/%s", nullable, tc.query), func(t *testing.T) {
				configure := pt.Switches(t)
				configure(false, false)
				helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "s", DataType: schemapb.DataType_String, Nullable: nullable},
					{FieldID: 101, Name: "a", DataType: schemapb.DataType_Int64, Nullable: nullable},
					{FieldID: 102, Name: "b", DataType: schemapb.DataType_Int64, Nullable: nullable},
				}})
				require.NoError(t, err)
				source, err := parser.ParseExpr(helper, tc.query, nil)
				require.NoError(t, err)
				observation := observeParserAttempt(t)
				configure(false, true)
				served, err := parser.ParseExpr(helper, tc.query, nil)
				require.NoError(t, err)
				require.NoError(t, observation.err)
				require.Equal(t, 1, observation.attempts)
				require.Equal(t, 1, observation.validations)
				require.Same(t, observation.candidate, served)
				require.True(t, proto.Equal(observation.snapshot, observation.source))
				if tc.factored {
					configure(false, false)
					factor, err := parser.ParseExpr(helper, `s == "a"`, nil)
					require.NoError(t, err)
					require.Equal(t, 2, countScopePredicate(source, factor))
					require.Equal(t, 2, countScopePredicate(observation.snapshot, factor))
					require.Equal(t, 1, countScopePredicate(served, factor))
				}
				var checkColumns func(protoreflect.Message)
				checkColumns = func(message protoreflect.Message) {
					if column, ok := message.Interface().(*planpb.ColumnInfo); ok && column.FieldId == 100 {
						require.Equal(t, schemapb.DataType_String, column.DataType)
						require.Equal(t, nullable, column.Nullable)
					}
					message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
						if field.Message() != nil {
							if field.IsList() {
								for i := 0; i < value.List().Len(); i++ {
									checkColumns(value.List().Get(i).Message())
								}
							} else {
								checkColumns(value.Message())
							}
						}
						return true
					})
				}
				checkColumns(served.ProtoReflect())
				texts := []any{"", "a", "b", "z", "界"}
				ints := []any{int64(0), int64(1)}
				if nullable {
					texts = append(texts, nil)
					ints = append(ints, nil)
				}
				var rows []pt.Row
				for _, s := range texts {
					for _, a := range ints {
						for _, b := range ints {
							rows = append(rows, pt.Row{100: s, 101: a, 102: b})
						}
					}
				}
				require.True(t, proto.Equal(source, observation.snapshot))
				pt.RequireSameThreeValued(t, source, served, rows, "built-in")
			})
		}
	}
}

func TestCommonFactoringTemplates(t *testing.T) {
	configure := pt.Switches(t)
	configure(true, false)
	schema := pt.FactorSchema(t)
	for _, value := range []int64{7, 8} {
		t.Run(fmt.Sprint(value), func(t *testing.T) {
			values := map[string]*schemapb.TemplateValue{}
			for key, v := range map[string]int64{"a": 7, "b": value, "p": 100} {
				values[key] = &schemapb.TemplateValue{Val: &schemapb.TemplateValue_Int64Val{Int64Val: v}}
			}
			query := `(tenant == {a} and price > {p}) or (tenant == {b} and rating > 4)`
			configure(true, false)
			omitted, err := parser.ParseExpr(schema, query, values)
			require.NoError(t, err)
			observation := observeParserAttempt(t)
			configure(true, true)
			served, err := parser.ParseExpr(schema, query, values)
			require.NoError(t, err)
			require.NoError(t, observation.err)
			require.Equal(t, 1, observation.attempts)
			require.Equal(t, 1, observation.validations)
			require.Same(t, observation.candidate, served)
			require.True(t, proto.Equal(omitted, observation.snapshot))
			require.True(t, proto.Equal(observation.snapshot, observation.source))
			pt.RequireSameThreeValued(t, omitted, served, pt.FactorRows(), query)
			factor := pt.ParseRaw(t, schema, `tenant == 7`)
			wantFactors := 1
			if value == 7 {
				// The source has two equal bound values; the candidate factors them.
				wantFactors = 2
			}
			require.Equal(t, 1, countEqualIgnoringTemplates(served, factor))
			require.Equal(t, wantFactors, countEqualIgnoringTemplates(omitted, factor))
		})
	}
}

// The parser must reject bound NaN values before optimization.
// A finite binding of the same query must still reach the enabled optimizer.
func testNaNTemplateRejection(t *testing.T, schema *typeutil.SchemaHelper) {
	scalar := func(v float64) *schemapb.TemplateValue {
		return &schemapb.TemplateValue{Val: &schemapb.TemplateValue_FloatVal{FloatVal: v}}
	}
	list := func(v float64) *schemapb.TemplateValue {
		return &schemapb.TemplateValue{Val: &schemapb.TemplateValue_ArrayVal{
			ArrayVal: &schemapb.TemplateArrayValue{Data: &schemapb.TemplateArrayValue_DoubleData{
				DoubleData: &schemapb.DoubleArray{Data: []float64{1, v}},
			}},
		}}
	}
	for _, tc := range []struct {
		name, query string
		bind        func(float64) *schemapb.TemplateValue
	}{
		{"equal", "f == {v}", scalar},
		{"not_equal", "f != {v}", scalar},
		{"membership", "f in {v}", list},
		{"mixed_or", "f == 1.0 or f == 2.0 or f == {v}", scalar},
	} {
		for _, enabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/enabled=%t", tc.name, enabled), func(t *testing.T) {
				pt.Switches(t)(false, enabled)
				observation := observeParserAttempt(t)
				parse := func(v float64) (*planpb.Expr, error) {
					return parser.ParseExpr(schema, tc.query, map[string]*schemapb.TemplateValue{"v": tc.bind(v)})
				}
				rejected, err := parse(math.NaN())
				require.ErrorIs(t, err, merr.ErrQueryPlan)
				require.ErrorContains(t, err, "cannot use NaN in filter expression")
				require.Nil(t, rejected)
				require.Zero(t, observation.attempts)
				require.Zero(t, observation.validations)

				finite, err := parse(3)
				require.NoError(t, err)
				require.NotNil(t, finite)
				if enabled {
					require.Equal(t, 1, observation.attempts)
					require.NoError(t, observation.err)
					require.Equal(t, 1, observation.validations)
					require.Same(t, observation.candidate, finite)
				} else {
					require.Zero(t, observation.attempts)
					require.Zero(t, observation.validations)
				}
			})
		}
	}
}

// Disable optional legacy rewrites so they cannot mask built-in behavior.
func TestFloatingParserContract(t *testing.T) {
	for _, kind := range []schemapb.DataType{schemapb.DataType_Float, schemapb.DataType_Double} {
		schema, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "f", DataType: kind, Nullable: true}}})
		require.NoError(t, err)
		t.Run(fmt.Sprintf("%s/nan_template", kind), func(t *testing.T) {
			testNaNTemplateRejection(t, schema)
		})
		for _, tc := range []struct {
			name, query string
			values      map[string]*schemapb.TemplateValue
			want        func(float64) bool
		}{
			{"intersection", "f in [1.0,2.0] and f != 2.0", nil, func(f float64) bool { return f == 1 }},
			{"generated_in", "f == 1.0 or f == 2.0", nil, func(f float64) bool { return f == 1 || f == 2 }},
			{"template_union", "f == {a} or f == {b}", map[string]*schemapb.TemplateValue{
				"a": {Val: &schemapb.TemplateValue_FloatVal{FloatVal: 1}}, "b": {Val: &schemapb.TemplateValue_FloatVal{FloatVal: 2}},
			}, func(f float64) bool { return f == 1 || f == 2 }},
		} {
			t.Run(fmt.Sprintf("%s/%s", kind, tc.name), func(t *testing.T) {
				configure := pt.Switches(t)
				configure(false, false)
				source, err := parser.ParseExpr(schema, tc.query, tc.values)
				require.NoError(t, err)
				snapshot := proto.Clone(source)
				observation := observeParserAttempt(t)
				configure(false, true)
				candidate, err := parser.ParseExpr(schema, tc.query, tc.values)
				require.NoError(t, err)
				require.Equal(t, 1, observation.attempts)
				require.NoError(t, observation.err)
				require.Equal(t, 1, observation.validations)
				require.Same(t, observation.candidate, candidate)
				require.True(t, proto.Equal(snapshot, observation.snapshot), "enabled and disabled parses must supply the same input")
				require.True(t, proto.Equal(observation.snapshot, observation.source))
				if tc.name == "generated_in" || tc.name == "template_union" {
					// Neither binding nor normalization should have grouped the equalities.
					or := source.GetBinaryExpr()
					require.NotNil(t, or)
					require.Equal(t, planpb.BinaryExpr_LogicalOr, or.GetOp())
					want := pt.ParseRaw(t, schema, "f in [1.0, 2.0]")
					for i, child := range []*planpb.Expr{or.GetLeft(), or.GetRight()} {
						eq := child.GetUnaryRangeExpr()
						require.NotNil(t, eq)
						require.Equal(t, planpb.OpType_Equal, eq.GetOp())
						require.True(t, proto.Equal(want.GetTermExpr().GetColumnInfo(), eq.GetColumnInfo()))
						require.Equal(t, float64(i+1), eq.GetValue().GetFloatVal())
					}
					require.True(t, proto.Equal(want, candidate), "expected %v, got %v", want, candidate)
					require.Empty(t, candidate.GetTermExpr().GetTemplateVariableName())
				}
				for _, value := range []any{nil, math.Inf(-1), float64(-1), math.Copysign(0, -1), float64(0), float64(1), float64(2), math.Inf(1), math.NaN()} {
					want := pt.Unknown
					if value != nil {
						want = pt.Bool(tc.want(value.(float64)))
					}
					row := pt.Row{101: value}
					require.Equal(t, want, pt.Eval(t, source, row, nil))
					require.Equal(t, pt.Not(want), pt.Eval(t, pt.Negate(source), row, nil))
					require.Equal(t, want, pt.Eval(t, candidate, row, nil))
					require.Equal(t, pt.Not(want), pt.Eval(t, pt.Negate(candidate), row, nil))
				}
				validations := 0
				fallback := builtin.Apply(source, schema, func(*planpb.Expr) error { validations++; return merr.ErrServiceInternal })
				require.Equal(t, 1, validations)
				require.Same(t, source, fallback)
				require.True(t, proto.Equal(snapshot, source))
			})
		}
	}
}

// countEqualIgnoringTemplates is pt.CountEqual with template variable names and
// flags cleared on both sides.
func countEqualIgnoringTemplates(e, target *planpb.Expr) int {
	strip := func(x *planpb.Expr) *planpb.Expr {
		x = proto.Clone(x).(*planpb.Expr)
		var walk func(*planpb.Expr)
		walk = func(n *planpb.Expr) {
			if n == nil {
				return
			}
			n.IsTemplate = false
			switch real := n.GetExpr().(type) {
			case *planpb.Expr_UnaryRangeExpr:
				real.UnaryRangeExpr.TemplateVariableName = ""
			case *planpb.Expr_BinaryRangeExpr:
				real.BinaryRangeExpr.LowerTemplateVariableName = ""
				real.BinaryRangeExpr.UpperTemplateVariableName = ""
			case *planpb.Expr_TermExpr:
				real.TermExpr.TemplateVariableName = ""
			case *planpb.Expr_BinaryExpr:
				walk(real.BinaryExpr.GetLeft())
				walk(real.BinaryExpr.GetRight())
			case *planpb.Expr_UnaryExpr:
				walk(real.UnaryExpr.GetChild())
			}
		}
		walk(x)
		return x
	}
	return pt.CountEqual(strip(e), strip(target))
}

// Includes wrapper bodies when counting native predicate occurrences.
func countScopePredicate(root, needle *planpb.Expr) int {
	count := 0
	var visit func(protoreflect.Message)
	visit = func(m protoreflect.Message) {
		if e, ok := m.Interface().(*planpb.Expr); ok && proto.Equal(e, needle) {
			count++
			return
		}
		m.Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
			if f.Message() == nil {
				return true
			}
			if f.IsList() {
				for i := 0; i < v.List().Len(); i++ {
					visit(v.List().Get(i).Message())
				}
			} else {
				visit(v.Message())
			}
			return true
		})
	}
	visit(root.ProtoReflect())
	return count
}
