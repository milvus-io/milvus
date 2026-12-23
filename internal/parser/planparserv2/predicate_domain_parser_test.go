package planparserv2_test

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	pt "github.com/milvus-io/milvus/internal/parser/planparserv2/internal/predicatetest"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/normalization"
	builtin "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestNegatedEqualityServing(t *testing.T) {
	helper := predicateDomainSchema(t)
	for _, tc := range []struct {
		query    string
		bindings map[string]*schemapb.TemplateValue
		sampled  bool
	}{
		{"not (n == 7)", nil, false},
		{"not (n == {v})", map[string]*schemapb.TemplateValue{"v": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 7}}}, false},
		{"not (n == 7) and random_sample(0.5)", nil, true},
	} {
		t.Run(tc.query, func(t *testing.T) {
			configure := pt.Switches(t)
			configure(false, false)
			attempt := observeParserAttempt(t)
			source, err := parser.ParseExpr(helper, tc.query, tc.bindings)
			require.NoError(t, err)
			require.Zero(t, attempt.attempts)
			body := source
			if tc.sampled {
				body = source.GetRandomSampleExpr().GetPredicate()
			}
			require.Equal(t, planpb.UnaryExpr_Not, body.GetUnaryExpr().GetOp())
			eq := body.GetUnaryExpr().GetChild().GetUnaryRangeExpr()
			require.Equal(t, planpb.OpType_Equal, eq.GetOp())
			require.Equal(t, int64(7), eq.GetValue().GetInt64Val())

			configure(false, true)
			got, err := parser.ParseExpr(helper, tc.query, tc.bindings)
			require.NoError(t, err)
			require.Equal(t, 1, attempt.attempts)
			require.NoError(t, attempt.err)
			require.Same(t, attempt.candidate, got)
			require.True(t, proto.Equal(source, attempt.source))
			require.True(t, proto.Equal(attempt.snapshot, attempt.source))
			if tc.sampled {
				require.Same(t, attempt.source, got, "sampling keeps its opaque predicate")
				return
			}
			ne := got.GetUnaryRangeExpr()
			require.Equal(t, planpb.OpType_NotEqual, ne.GetOp())
			require.Equal(t, eq.GetValue().GetInt64Val(), ne.GetValue().GetInt64Val())
			require.True(t, proto.Equal(eq.GetColumnInfo(), ne.GetColumnInfo()))
		})
	}
}

func TestScalarBoundary(t *testing.T) {
	// Each oracle is independent of both rewrite implementations. This corpus
	// establishes harness sensitivity, not exhaustive domain/native parity.
	cases := scalarDomainCases()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			configure := pt.Switches(t)
			helper := predicateDomainSchema(t)
			configure(true, false)
			baseline, err := parser.ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			require.True(t, proto.Equal(pt.ParseRaw(t, helper, tc.query), baseline), "normalization must not merge scalar predicates")
			observation := observeParserAttempt(t)
			configure(true, true)
			served, err := parser.ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			require.Equal(t, 1, observation.attempts)
			require.NoError(t, observation.err)
			require.Equal(t, 1, observation.validations)
			require.Same(t, observation.candidate, served)
			require.True(t, proto.Equal(baseline, observation.snapshot))
			require.True(t, proto.Equal(observation.snapshot, observation.source), "built-in must not mutate its source")
			if tc.name == "C02" {
				require.True(t, proto.Equal(baseline, served), "two sparse inequalities already cost fewer operations")
			} else {
				require.False(t, proto.Equal(baseline, served), "acceptance alone is not rewrite evidence")
				require.Less(t, pt.AtomCount(served), pt.AtomCount(baseline), "export shape changes alone are not simplification evidence")
			}
			for x := int64(-2); x <= 52; x++ {
				for _, expr := range []*planpb.Expr{baseline, served} {
					require.Equal(t, pt.Bool(tc.want(x)), pt.Eval(t, expr, pt.Row{101: x}, nil), "x=%d", x)
				}
			}
		})
	}
}

func TestJSONNormalization(t *testing.T) {
	configure := pt.Switches(t)
	helper := predicateDomainSchema(t)
	configure(true, false)
	// Split mixed JSON membership, but preserve the empty ARRAY comparison
	// through typed import and export while optimizing its siblings.
	query := `(x == 1 or x == 3) and j["k"] in [1, "v"] and a == []`
	normalized, err := parser.ParseExpr(helper, query, nil)
	require.NoError(t, err)
	observation := observeParserAttempt(t)
	configure(true, true)
	served, err := parser.ParseExpr(helper, query, nil)
	require.NoError(t, err)
	require.Equal(t, 1, observation.attempts)
	require.NoError(t, observation.err)
	require.NotNil(t, observation.candidate)
	require.Equal(t, 1, observation.validations)
	require.Same(t, observation.candidate, served)
	require.True(t, proto.Equal(observation.snapshot, observation.source))
	// Inspect the actual input as well as the disabled parse, independent of JSON leaf order.
	scalar := pt.ParseRaw(t, helper, "x == 1 or x == 3")
	require.Equal(t, 1, pt.CountEqual(normalized, scalar))
	require.Equal(t, 1, pt.CountEqual(observation.snapshot, scalar))
	require.Equal(t, 1, pt.CountEqual(served, pt.ParseRaw(t, helper, "x in [1,3]")))
	for _, literal := range []string{"1", `"v"`} {
		term := pt.ParseRaw(t, helper, `j["k"] in [`+literal+"]")
		require.Equal(t, 1, pt.CountEqual(normalized, term))
		require.Equal(t, 1, pt.CountEqual(observation.snapshot, term))
		require.Equal(t, 1, pt.CountEqual(served, pt.ParseRaw(t, helper, `j["k"] == `+literal)))
	}
	for _, source := range []*planpb.Expr{normalized, observation.snapshot, served} {
		require.Equal(t, 1, pt.CountEqual(source, pt.ParseRaw(t, helper, "a == []")))
	}
}

func TestTailConstantChildCutover(t *testing.T) {
	for _, tc := range []struct {
		query string
		value bool
	}{
		{"(true or x > 0) and x > 5", true},
		{"(false and x > 0) and x > 5", false},
	} {
		t.Run(tc.query, func(t *testing.T) {
			configure := pt.Switches(t)
			configure(false, false)
			helper := predicateDomainSchema(t)
			comparison, err := parser.ParseExpr(helper, "x > 5", nil)
			require.NoError(t, err)
			observation := observeParserAttempt(t)
			source, err := parser.ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			require.Zero(t, observation.attempts)
			want := tailLogical(planpb.BinaryExpr_LogicalAnd, tailConstant(tc.value), comparison)
			require.True(t, proto.Equal(want, source), "got %v", source)

			configure(false, true)
			served, err := parser.ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			require.NoError(t, observation.err)
			require.Equal(t, 1, observation.attempts)
			require.Equal(t, 1, observation.validations)
			require.Same(t, observation.candidate, served)
			require.True(t, proto.Equal(observation.snapshot, source))
			wantServed := comparison
			if !tc.value {
				wantServed = tailConstant(false)
			}
			require.True(t, proto.Equal(wantServed, served), "got %v", served)
			for x := int64(4); x <= 6; x++ {
				for _, expr := range []*planpb.Expr{source, served} {
					require.Equal(t, pt.Bool(tc.value && x > 5), pt.Eval(t, expr, pt.Row{101: x}, nil))
				}
			}
		})
	}
}

func TestDisabledSwitches(t *testing.T) {
	configure := pt.Switches(t)
	helper := predicateDomainSchema(t)
	observation := observeParserAttempt(t)
	configure(false, false)
	source, err := parser.ParseExpr(helper, "x in [3,1,3]", nil)
	require.NoError(t, err)
	require.Zero(t, observation.attempts)
	term := source.GetTermExpr()
	require.NotNil(t, term)
	require.Len(t, term.Values, 2)
	require.Equal(t, int64(1), term.Values[0].GetInt64Val())
	require.Equal(t, int64(3), term.Values[1].GetInt64Val())
	configure(false, true)
	served, err := parser.ParseExpr(helper, "x == 1 or x == 3", nil)
	require.NoError(t, err)
	require.Equal(t, 1, observation.attempts)
	require.NoError(t, observation.err)
	require.Same(t, observation.candidate, served)
	require.Equal(t, 1, observation.validations)
	require.True(t, proto.Equal(pt.ParseRaw(t, helper, "x == 1 or x == 3"), observation.snapshot))
	require.True(t, proto.Equal(observation.snapshot, observation.source))
	require.True(t, proto.Equal(pt.ParseRaw(t, helper, "x in [1,3]"), served))
}

// Synthetic bound trees isolate tail cleanup from parser constant folding.
// This tests three-valued results, not merely which rows pass the filter.
func TestTailNullableCleanup(t *testing.T) {
	for _, op := range []planpb.BinaryExpr_BinaryOp{planpb.BinaryExpr_LogicalAnd, planpb.BinaryExpr_LogicalOr} {
		for _, value := range []bool{false, true} {
			for _, constantFirst := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%t/first=%t", op, value, constantFirst), func(t *testing.T) {
					pt.Switches(t)(true, false)
					schema := predicateDomainSchema(t)
					atom, err := parser.ParseExpr(schema, "n > 5", nil)
					require.NoError(t, err)
					left, right := atom, tailConstant(value)
					if constantFirst {
						left, right = right, left
					}
					source := tailLogical(op, left, right)

					normalized := normalization.Normalize(proto.CloneOf(source))
					require.True(t, proto.Equal(source, normalized), "normalization must retain the nullable expression and constant")
					observation := observeParserAttempt(t)
					served := builtin.Apply(normalized, schema, func(*planpb.Expr) error { return nil })
					require.NoError(t, observation.err)
					require.Equal(t, 1, observation.attempts)
					require.Equal(t, 1, observation.validations)
					require.Same(t, observation.candidate, served)
					require.True(t, proto.Equal(observation.snapshot, normalized))
					require.False(t, proto.Equal(normalized, served))
					for _, state := range []int{-1, 0, 1} { // UNKNOWN, FALSE, TRUE for n > 5
						want := state
						if op == planpb.BinaryExpr_LogicalAnd && !value {
							want = 0
						}
						if op == planpb.BinaryExpr_LogicalOr && value {
							want = 1
						}
						for _, candidate := range []*planpb.Expr{source, normalized, served} {
							require.Equal(t, want, tailTruth(t, candidate, state))
						}
					}
				})
			}
		}
	}
}

func TestTailExistsCleanup(t *testing.T) {
	for _, op := range []planpb.BinaryExpr_BinaryOp{planpb.BinaryExpr_LogicalAnd, planpb.BinaryExpr_LogicalOr} {
		for _, decisive := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/decisive=%t", op, decisive), func(t *testing.T) {
				pt.Switches(t)(true, false)
				schema := predicateDomainSchema(t)
				opaque, err := parser.ParseExpr(schema, `exists j["k"]`, nil)
				require.NoError(t, err)
				value := op == planpb.BinaryExpr_LogicalAnd
				if decisive {
					value = !value
				}
				source := tailLogical(op, tailConstant(value), opaque)
				omitted := normalization.Normalize(proto.CloneOf(source))
				observation := observeParserAttempt(t)
				served := builtin.Apply(omitted, schema, func(*planpb.Expr) error { return nil })
				require.NoError(t, observation.err)
				require.Equal(t, 1, observation.attempts)
				require.Equal(t, 1, observation.validations)
				require.Same(t, observation.candidate, served)
				require.True(t, proto.Equal(observation.snapshot, omitted))
				if decisive {
					require.Nil(t, served.GetBinaryExpr(), "EXISTS may be omitted")
					expected := 0
					if op == planpb.BinaryExpr_LogicalOr {
						expected = 1
					}
					require.Equal(t, expected, tailTruth(t, served, 0))
				} else {
					require.True(t, proto.Equal(opaque, served))
				}
			})
		}
	}
}

// Built-in cleanup exposes the factor hidden by a neutral constant that the
// normalization preserves.
func TestTailFactoringCutover(t *testing.T) {
	pt.Switches(t)(true, false)
	schema := predicateDomainSchema(t)
	parse := func(query string) *planpb.Expr {
		e, err := parser.ParseExpr(schema, query, nil)
		require.NoError(t, err)
		return e
	}
	factor := parse("x > 5")
	a, b := parse(`exists j["a"]`), parse(`exists j["b"]`)
	source := tailLogical(planpb.BinaryExpr_LogicalOr, tailConstant(false), tailLogical(planpb.BinaryExpr_LogicalOr,
		tailLogical(planpb.BinaryExpr_LogicalAnd, proto.Clone(factor).(*planpb.Expr), a),
		tailLogical(planpb.BinaryExpr_LogicalAnd, proto.Clone(factor).(*planpb.Expr), b)))

	normalized := normalization.Normalize(proto.CloneOf(source))
	observation := observeParserAttempt(t)
	served := builtin.Apply(normalized, schema, func(*planpb.Expr) error { return nil })
	require.NoError(t, observation.err)
	require.Equal(t, 1, observation.attempts)
	require.Equal(t, 1, observation.validations)
	require.Same(t, observation.candidate, served)
	require.True(t, proto.Equal(observation.snapshot, normalized))
	require.Equal(t, 2, pt.CountEqual(normalized, factor))
	require.Equal(t, 1, pt.CountEqual(served, factor))
	require.Equal(t, 1, pt.CountEqual(served, a))
	require.Equal(t, 1, pt.CountEqual(served, b))
}

// Cleanup must expose shared scalar factors while preserving nullable truth values.
func TestTailScalarFactoringCutover(t *testing.T) {
	pt.Switches(t)(true, false)
	schema, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "x", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 102, Name: "n", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 103, Name: "m", DataType: schemapb.DataType_Int64, Nullable: true},
	}})
	require.NoError(t, err)
	parse := func(query string) *planpb.Expr {
		e, err := parser.ParseExpr(schema, query, nil)
		require.NoError(t, err)
		return e
	}
	factor, a, b := parse("x > 5"), parse("n > 7"), parse("m > 9")
	source := tailLogical(planpb.BinaryExpr_LogicalOr, tailConstant(false), tailLogical(planpb.BinaryExpr_LogicalOr,
		tailLogical(planpb.BinaryExpr_LogicalAnd, factor, a),
		tailLogical(planpb.BinaryExpr_LogicalAnd, proto.Clone(factor).(*planpb.Expr), b)))

	normalized := normalization.Normalize(proto.CloneOf(source))
	observation := observeParserAttempt(t)
	served := builtin.Apply(normalized, schema, func(*planpb.Expr) error { return nil })
	require.NoError(t, observation.err)
	require.Equal(t, 1, observation.attempts)
	require.Equal(t, 1, observation.validations)
	require.Same(t, observation.candidate, served)
	require.True(t, proto.Equal(observation.snapshot, normalized))
	require.Equal(t, 2, pt.CountEqual(normalized, factor))
	require.Equal(t, 1, pt.CountEqual(served, factor))
	require.Equal(t, 1, pt.CountEqual(served, a))
	require.Equal(t, 1, pt.CountEqual(served, b))
	// FALSE=0, UNKNOWN=1, TRUE=2, independently interpreted with Kleene min/max.
	var truth func(*planpb.Expr, map[int64]int) int
	truth = func(e *planpb.Expr, values map[int64]int) int {
		if e.GetAlwaysTrueExpr() != nil {
			return 2
		}
		if u := e.GetUnaryExpr(); u != nil {
			require.Equal(t, planpb.UnaryExpr_Not, u.Op)
			return 2 - truth(u.Child, values)
		}
		if u := e.GetUnaryRangeExpr(); u != nil {
			require.Equal(t, planpb.OpType_GreaterThan, u.Op)
			require.Equal(t, map[int64]int64{101: 5, 102: 7, 103: 9}[u.ColumnInfo.FieldId], u.Value.GetInt64Val())
			return values[u.ColumnInfo.FieldId]
		}
		b := e.GetBinaryExpr()
		require.NotNil(t, b)
		left, right := truth(b.Left, values), truth(b.Right, values)
		if b.Op == planpb.BinaryExpr_LogicalAnd {
			return min(left, right)
		}
		require.Equal(t, planpb.BinaryExpr_LogicalOr, b.Op)
		return max(left, right)
	}
	for x := 0; x < 3; x++ {
		for n := 0; n < 3; n++ {
			for m := 0; m < 3; m++ {
				values := map[int64]int{101: x, 102: n, 103: m}
				want := min(x, max(n, m))
				for _, e := range []*planpb.Expr{source, normalized, served} {
					require.Equal(t, want, truth(e, values))
				}
			}
		}
	}
}

type scalarDomainCase struct {
	name, query string
	want        func(int64) bool
}

func scalarDomainCases() []scalarDomainCase {
	return []scalarDomainCase{
		{"C01", "x == 1 or x == 3", func(x int64) bool { return x == 1 || x == 3 }},
		{"C02", "x != 1 and x != 3", func(x int64) bool { return x != 1 && x != 3 }},
		{"C03", "x in [1,3] or x in [3,5]", func(x int64) bool { return x == 1 || x == 3 || x == 5 }},
		{"C04", "x in [1,3,5] and x in [3,5,7]", func(x int64) bool { return x == 3 || x == 5 }},
		{"C05", "x in [1,3] and x == 3", func(x int64) bool { return x == 3 }},
		{"C06", "x in [1,3] or x == 5", func(x int64) bool { return x == 1 || x == 3 || x == 5 }},
		{"C07", "x in [1,3,5] and x != 3", func(x int64) bool { return x == 1 || x == 5 }},
		{"C08", "x in [1,3] or x != 3", func(int64) bool { return true }},
		{"C09", "x in [1,3,5] and x > 3", func(x int64) bool { return x == 5 }},
		{"C10_C12_dependency_group", "x > 10 and x > 20", func(x int64) bool { return x > 20 }},
		{"C11", "x > 10 or x > 20", func(x int64) bool { return x > 10 }},
		{"C12", "10 < x < 50 and 20 < x < 40", func(x int64) bool { return x > 20 && x < 40 }},
		{"C13", "10 < x < 25 or 20 < x < 40", func(x int64) bool { return x > 10 && x < 40 }},
	}
}

// Compare standalone domain merging before and after normalization with the production pipeline.
func TestDomainMergeJoint(t *testing.T) {
	cases := scalarDomainCases()
	for _, tc := range pt.ExclusionCases() {
		cases = append(cases, scalarDomainCase{tc.Name, strings.ReplaceAll(tc.Filter, "%s", "x"), tc.Matches})
	}
	// Range boundary and no-reduction controls supplement the legacy witnesses.
	cases = append(cases,
		scalarDomainCase{"consecutive_exclusions", "x != 1 and x != 2 and x != 3", func(x int64) bool { return x < 1 || x > 3 }},
		scalarDomainCase{"adjacent", "x <= 10 or x >= 11", func(int64) bool { return true }},
		scalarDomainCase{"open_gap", "x < 10 or x > 10", func(x int64) bool { return x != 10 }},
		scalarDomainCase{"inclusive_point", "x >= 10 and x <= 10", func(x int64) bool { return x == 10 }},
		scalarDomainCase{"empty", "x > 10 and x < 11", func(int64) bool { return false }},
		scalarDomainCase{"disjoint", "x < 10 or x > 20", func(x int64) bool { return x < 10 || x > 20 }},
		scalarDomainCase{"int8_limits", "x >= -128 and x <= 127", func(x int64) bool { return x >= -128 && x <= 127 }},
	)
	for _, kind := range []schemapb.DataType{schemapb.DataType_Int8, schemapb.DataType_Int64} {
		for _, nullable := range []bool{false, true} {
			for _, tc := range cases {
				t.Run(fmt.Sprintf("%s/nullable=%t/%s", kind, nullable, tc.name), func(t *testing.T) {
					configure := pt.Switches(t)
					helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
						{FieldID: 101, Name: "x", DataType: kind, Nullable: nullable},
					}})
					require.NoError(t, err)
					configure(false, false)
					raw := pt.ParseRaw(t, helper, tc.query)
					disabled, err := parser.ParseExpr(helper, tc.query, nil)
					require.NoError(t, err)
					standalone, reduced := pt.DomainMerge(t, raw, helper)
					// Required positive witnesses. Nullable universal/empty domains and
					// equally-sized interval reconstructions may intentionally stay intact.
					if tc.name == "C02" {
						// Two sparse inequalities cost less than NOT IN under the operation estimate.
						require.False(t, reduced)
						require.True(t, proto.Equal(raw, standalone))
					} else if !nullable && tc.name != "disjoint" && tc.name != "int8_limits" {
						require.True(t, reduced, "standalone replacement must do real work")
					}
					configure(true, false)
					normalized, err := parser.ParseExpr(helper, tc.query, nil)
					require.NoError(t, err)
					require.True(t, proto.Equal(disabled, normalized), "legacy switch must not change the optimizer input")
					normalizedMerge, normalizedReduced := pt.DomainMerge(t, normalized, helper)
					observation := observeParserAttempt(t)
					configure(true, true)
					served, err := parser.ParseExpr(helper, tc.query, nil)
					require.NoError(t, err)
					require.Equal(t, 1, observation.attempts)
					require.NoError(t, observation.err)
					require.Equal(t, 1, observation.validations)
					require.Same(t, observation.candidate, served)
					require.True(t, proto.Equal(normalized, observation.snapshot))
					require.True(t, proto.Equal(observation.snapshot, observation.source))
					// Also send NOT through the real schedule; wrapping only the
					// exported result would miss optimizer-specific NOT handling.
					servedNot, err := parser.ParseExpr(helper, "not ("+tc.query+")", nil)
					require.NoError(t, err)
					require.NoError(t, observation.err)
					require.Equal(t, 2, observation.attempts)
					require.Equal(t, 2, observation.validations)
					require.True(t, proto.Equal(observation.snapshot, observation.source))
					require.Same(t, observation.candidate, servedNot)
					for x := int64(-128); x <= 127; x++ {
						require.Equal(t, pt.Not(pt.Bool(tc.want(x))), pt.Eval(t, servedNot, pt.Row{101: x}, nil), "optimized NOT, x=%d", x)
						for _, expr := range []*planpb.Expr{raw, disabled, standalone, normalized, normalizedMerge, served} {
							want := pt.Bool(tc.want(x))
							require.Equal(t, want, pt.Eval(t, expr, pt.Row{101: x}, nil), "x=%d", x)
							require.Equal(t, pt.Not(want), pt.Eval(t, pt.Negate(expr), pt.Row{101: x}, nil), "NOT, x=%d", x)
							if nullable {
								require.Equal(t, pt.Unknown, pt.Eval(t, expr, pt.Row{}, nil))
								require.Equal(t, pt.Unknown, pt.Eval(t, pt.Negate(expr), pt.Row{}, nil))
							}
						}
					}
					if nullable {
						require.Equal(t, pt.Unknown, pt.Eval(t, servedNot, pt.Row{}, nil))
					}
					t.Logf("raw_reduced=%t normalized_reduced=%t", reduced, normalizedReduced)
				})
			}
		}
	}
}

func TestDomainMergeDomains(t *testing.T) {
	configure := pt.Switches(t)
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "s", DataType: schemapb.DataType_String, Nullable: true},
		{FieldID: 102, Name: "v", DataType: schemapb.DataType_VarChar, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "2"}}},
		{FieldID: 103, Name: "b", DataType: schemapb.DataType_Bool, Nullable: true},
		{FieldID: 104, Name: "f", DataType: schemapb.DataType_Float, Nullable: true},
		{FieldID: 105, Name: "tiny", DataType: schemapb.DataType_Int8, Nullable: true},
		{FieldID: 106, Name: "j", DataType: schemapb.DataType_JSON},
		{FieldID: 107, Name: "a", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float},
		{FieldID: 108, Name: "wide", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 109, Name: "d", DataType: schemapb.DataType_Double, Nullable: true},
	}})
	require.NoError(t, err)
	for _, tc := range []struct {
		name, query string
		refused     bool
		id          int64
		rows        []any
	}{
		// Protect integer lookup precision above 2^53, as in the legacy
		// scalar-key tests, and exercise inclusive int64 domain endpoints.
		{"wide_integer", "wide in [9007199254740992,9007199254740993] and wide != 9007199254740992", false, 108, []any{nil, int64(1 << 53), int64(1<<53 + 1), int64(1<<53 + 2)}},
		{"int64_endpoints", "wide >= -9223372036854775808 and wide <= 9223372036854775807", false, 108, []any{nil, int64(math.MinInt64), int64(math.MaxInt64), int64(0)}},
		{"string_union", `s == "a" or s == "b"`, false, 101, []any{nil, "", "a", "b", "c"}},
		{"varchar_exclusion", `v in ["a","b"] and v != "b"`, false, 102, []any{nil, "", "a", "b", "c"}},
		{"bool_intersection", "b == true and b != false", false, 103, []any{nil, false, true}},
		// Exact finite rows only. This does NOT certify native IN on NaN rows.
		{"float32_exact", "f in [1.5,2.5] and f != 2.5", false, 104, []any{nil, float64(0), float64(1.5), float64(2.5)}},
		{"float64_exact", "d in [1.5,2.5] and d != 2.5", false, 109, []any{nil, float64(0), float64(1.5), float64(2.5), math.NaN()}},
		{"float32_narrowing", "f == 0.1 or f == 0.2", false, 104, []any{nil, float32(0), float32(0.1), float32(0.2), math.Nextafter32(0.1, 1)}},
		{"integer_width", "tiny == 200 or tiny == 201", true, 0, nil},
		{"varchar_bound", `v == "long" or v == "longer"`, true, 0, nil},
		{"json_path", `j["k"] == 1 or j["k"] == 3`, false, 0, nil},
		// Same indexed Float32 queries as term_in_array_float_test.go.
		{"array_index", "a[0] == 1.5 or a[0] == 2.5", false, 0, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			configure(false, false)
			raw := pt.ParseRaw(t, helper, tc.query)
			disabled, err := parser.ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			require.True(t, proto.Equal(raw, disabled), "these fixtures must reach optimization unmerged")
			snapshot := proto.Clone(raw)
			var merged *planpb.Expr
			if tc.refused {
				validations := 0
				candidate, err := builtin.Optimize(raw, helper, func(*planpb.Expr) error { validations++; return nil })
				require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
				require.Nil(t, candidate)
				require.Zero(t, validations)
				require.Same(t, raw, builtin.Apply(raw, helper, func(*planpb.Expr) error { t.Fatal("refusal reached validation"); return nil }))
			} else {
				var changed bool
				merged, changed = pt.DomainMerge(t, raw, helper)
				require.Equal(t, tc.name != "int64_endpoints", changed, "nullable universal range must stay intact")
				switch tc.name {
				case "json_path":
					require.True(t, proto.Equal(pt.ParseRaw(t, helper, `j["k"] in [1,3]`), merged))
				case "array_index":
					require.True(t, proto.Equal(pt.ParseRaw(t, helper, `a[0] in [1.5,2.5]`), merged))
				}
				rows := make([]pt.Row, 0, len(tc.rows))
				for _, value := range tc.rows {
					rows = append(rows, pt.Row{tc.id: value})
				}
				pt.RequireSameThreeValued(t, raw, merged, rows, "standalone")
				pt.RequireSameThreeValued(t, pt.Negate(raw), pt.Negate(merged), rows, "standalone NOT")
			}
			configure(true, false)
			normalized, err := parser.ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			observation := observeParserAttempt(t)
			configure(true, true)
			served, err := parser.ParseExpr(helper, tc.query, nil)
			require.NoError(t, err)
			require.Equal(t, 1, observation.attempts)
			require.True(t, proto.Equal(disabled, normalized))
			require.True(t, proto.Equal(normalized, observation.snapshot))
			require.True(t, proto.Equal(observation.snapshot, observation.source))
			if tc.refused {
				require.ErrorIs(t, observation.err, merr.ErrServiceUnimplemented)
				require.Nil(t, observation.candidate)
				require.Zero(t, observation.validations)
				require.Same(t, observation.source, served)
			} else {
				require.NoError(t, observation.err)
				require.Equal(t, 1, observation.attempts)
				require.Equal(t, 1, observation.validations)
				require.Same(t, observation.candidate, served)
				if tc.name == "int64_endpoints" {
					// Either inclusive endpoint covers all Int64 values but still yields UNKNOWN on NULL.
					bounds := raw.GetBinaryExpr()
					require.True(t, proto.Equal(served, bounds.GetLeft()) || proto.Equal(served, bounds.GetRight()), "expected one inclusive bound, got %v", served)
				} else {
					require.True(t, proto.Equal(merged, served), "standalone %v, served %v", merged, served)
				}
				rows := make([]pt.Row, 0, len(tc.rows))
				for _, value := range tc.rows {
					rows = append(rows, pt.Row{tc.id: value})
				}
				pt.RequireSameThreeValued(t, raw, normalized, rows, "normalized")
				pt.RequireSameThreeValued(t, raw, served, rows, "served")
				pt.RequireSameThreeValued(t, pt.Negate(raw), pt.Negate(served), rows, "served NOT")
			}
			require.True(t, proto.Equal(snapshot, raw))
		})
	}
}

func TestDomainMergeOpaqueAndTemplates(t *testing.T) {
	configure := pt.Switches(t)
	configure(false, false)
	helper := predicateDomainSchema(t)
	body, err := parser.ParseExpr(helper, "x == 1 or x == 3", nil)
	require.NoError(t, err)
	_, changed := pt.DomainMerge(t, body, helper)
	require.True(t, changed, "unwrapped positive control")
	for _, source := range []*planpb.Expr{
		{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{SampleFactor: 0.5, Predicate: body}}},
	} {
		t.Run(fmt.Sprintf("%T", source.Expr), func(t *testing.T) {
			// Preservation does not establish native random-draw equivalence.
			snapshot := proto.Clone(source)
			merged, changed := pt.DomainMerge(t, source, helper)
			require.False(t, changed)
			require.True(t, proto.Equal(source, merged))
			validations := 0
			candidate, err := builtin.Optimize(source, helper, func(*planpb.Expr) error { validations++; return nil })
			require.NoError(t, err)
			require.Equal(t, 1, validations)
			require.True(t, proto.Equal(source, candidate))
			require.True(t, proto.Equal(snapshot, source))
		})
	}
	t.Run("templates", func(t *testing.T) {
		values := map[string]*schemapb.TemplateValue{
			"a": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 1}},
			"b": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 3}},
		}
		configure(true, false)
		source, err := parser.ParseExpr(helper, "x == {a} or x == {b}", values)
		require.NoError(t, err)
		or := source.GetBinaryExpr()
		require.Equal(t, planpb.BinaryExpr_LogicalOr, or.GetOp())
		for i, child := range []*planpb.Expr{or.GetLeft(), or.GetRight()} {
			eq := child.GetUnaryRangeExpr()
			require.Equal(t, planpb.OpType_Equal, eq.GetOp())
			require.Equal(t, []int64{1, 3}[i], eq.GetValue().GetInt64Val())
		}
		merged, changed := pt.DomainMerge(t, source, helper)
		require.True(t, changed)
		expected, err := parser.ParseExpr(helper, "x in [1,3]", nil)
		require.NoError(t, err)
		require.True(t, proto.Equal(expected, merged), "bound values must merge")
		observation := observeParserAttempt(t)
		configure(true, true)
		served, err := parser.ParseExpr(helper, "x == {a} or x == {b}", values)
		require.NoError(t, err)
		require.Equal(t, 1, observation.attempts)
		require.NoError(t, observation.err)
		require.Equal(t, 1, observation.validations)
		require.Same(t, observation.candidate, served)
		require.True(t, proto.Equal(source, observation.snapshot))
		require.True(t, proto.Equal(observation.snapshot, observation.source))
		require.True(t, proto.Equal(expected, served), "bound values must merge in the production schedule")
	})
	t.Run("native_range", func(t *testing.T) {
		schema, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, Name: "tiny", DataType: schemapb.DataType_Int8}}})
		require.NoError(t, err)
		source, err := parser.ParseExpr(schema, "-200 <= tiny <= 100", nil)
		require.NoError(t, err)
		merged, changed := pt.DomainMerge(t, source, schema)
		require.False(t, changed)
		require.True(t, proto.Equal(source, merged))
		candidate, err := builtin.Optimize(source, schema, func(*planpb.Expr) error { return nil })
		require.NoError(t, err)
		require.True(t, proto.Equal(source, candidate))
	})
}

func predicateDomainSchema(t *testing.T) *typeutil.SchemaHelper {
	t.Helper()
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "x", DataType: schemapb.DataType_Int64},
		{FieldID: 102, Name: "n", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 103, Name: "j", DataType: schemapb.DataType_JSON},
		{FieldID: 104, Name: "a", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
	}})
	require.NoError(t, err)
	return helper
}

func tailConstant(value bool) *planpb.Expr {
	e := &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}
	if !value {
		return &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: e}}}
	}
	return e
}

func tailLogical(op planpb.BinaryExpr_BinaryOp, left, right *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: op, Left: left, Right: right}}}
}

func tailTruth(t *testing.T, e *planpb.Expr, atom int) int {
	t.Helper()
	if e.GetAlwaysTrueExpr() != nil {
		return 1
	}
	if u := e.GetUnaryExpr(); u != nil {
		v := tailTruth(t, u.Child, atom)
		if v < 0 {
			return v
		}
		return 1 - v
	}
	if u := e.GetUnaryRangeExpr(); u != nil {
		require.Equal(t, int64(102), u.ColumnInfo.FieldId)
		require.Equal(t, planpb.OpType_GreaterThan, u.Op)
		require.Equal(t, int64(5), u.Value.GetInt64Val())
		return atom
	}
	if b := e.GetBinaryExpr(); b != nil {
		l, r := tailTruth(t, b.Left, atom), tailTruth(t, b.Right, atom)
		if b.Op == planpb.BinaryExpr_LogicalAnd {
			if l == 0 || r == 0 {
				return 0
			}
			if l < 0 || r < 0 {
				return -1
			}
			return 1
		}
		require.Equal(t, planpb.BinaryExpr_LogicalOr, b.Op)
		if l == 1 || r == 1 {
			return 1
		}
		if l < 0 || r < 0 {
			return -1
		}
		return 0
	}
	t.Fatalf("unsupported tail oracle node %T", e.Expr)
	return 0
}
