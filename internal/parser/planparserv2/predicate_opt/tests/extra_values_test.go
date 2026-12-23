package tests

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Preserve real text options while allowing surrounding scalar predicates to
// simplify. Explicit candidate validation distinguishes success from fallback.
func TestBuiltinExtraValuesOpaqueOptimization(t *testing.T) {
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "body", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "256"}, {Key: "enable_match", Value: "true"}}},
		{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int64},
	}})
	require.NoError(t, err)
	paramtable.Init()
	params := paramtable.Get()
	oldLegacy := params.CommonCfg.EnabledOptimizeExpr.SwapTempValue("false")
	oldBuiltin := params.ProxyCfg.EnablePredicateOptimization.SwapTempValue("false")
	t.Cleanup(func() {
		params.CommonCfg.EnabledOptimizeExpr.SwapTempValue(oldLegacy)
		params.ProxyCfg.EnablePredicateOptimization.SwapTempValue(oldBuiltin)
	})
	for _, legacy := range []string{"false", "true"} {
		t.Run("legacy="+legacy, func(t *testing.T) {
			params.CommonCfg.EnabledOptimizeExpr.SwapTempValue(legacy)
			for _, tc := range []struct {
				name, query string
				op          planpb.OpType
				extras      []int64
			}{
				{"text_default", "text_match(body, %s)", planpb.OpType_TextMatch, nil},
				{"text_min", "text_match(body, %s, minimum_should_match=1)", planpb.OpType_TextMatch, []int64{1}},
				{"text_max", "text_match(body, %s, minimum_should_match=1000)", planpb.OpType_TextMatch, []int64{1000}},
				{"phrase_default", "phrase_match(body, %s)", planpb.OpType_PhraseMatch, []int64{0}},
				{"phrase_slop", "phrase_match(body, %s, 2)", planpb.OpType_PhraseMatch, []int64{2}},
				{"phrase_max", "phrase_match(body, %s, 4294967295)", planpb.OpType_PhraseMatch, []int64{4294967295}},
				{"fuzzy_zero", "text_match_fuzzy(body, %s, max_edit_distance=0)", planpb.OpType_TextMatchFuzzy, []int64{0}},
				{"fuzzy_one", "text_match_fuzzy(body, %s, max_edit_distance=1)", planpb.OpType_TextMatchFuzzy, []int64{1}},
				{"fuzzy_two", "text_match_fuzzy(body, %s, max_edit_distance=2)", planpb.OpType_TextMatchFuzzy, []int64{2}},
			} {
				for _, bound := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/bound=%v", tc.name, bound), func(t *testing.T) {
						operand := `"alpha beta"`
						var values map[string]*schemapb.TemplateValue
						if bound {
							operand = "{q}"
							values = map[string]*schemapb.TemplateValue{"q": {Val: &schemapb.TemplateValue_StringVal{StringVal: "alpha beta"}}}
						}
						leaf := fmt.Sprintf(tc.query, operand)
						for _, shape := range []struct {
							query        string
							reducedBound int64
						}{
							{leaf, 0},
							{"(" + leaf + ") and age > 7", 0},
							{"age > 7 or (" + leaf + ")", 0},
							{"not (" + leaf + ")", 0},
							{"(" + leaf + ") and (age > 7 and age > 10)", 10},
							{"(" + leaf + ") or (age > 7 or age > 10)", 7},
							{"not ((" + leaf + ") and (age > 7 and age > 10))", 10},
						} {
							query := shape.query
							t.Run(query, func(t *testing.T) {
								params.ProxyCfg.EnablePredicateOptimization.SwapTempValue("false")
								source, err := parser.ParseExpr(helper, query, values)
								require.NoError(t, err)
								leaves := extraValueLeaves(source, tc.op)
								require.Len(t, leaves, 1)
								require.Equal(t, "alpha beta", leaves[0].Value.GetStringVal())
								require.Len(t, leaves[0].ExtraValues, len(tc.extras))
								for i, expected := range tc.extras {
									require.Equal(t, expected, leaves[0].ExtraValues[i].GetInt64Val())
								}
								before := proto.Clone(source)
								validated := false
								candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { validated = true; return nil })
								require.NoError(t, err)
								require.NotNil(t, candidate)
								require.True(t, validated)
								retained := extraValueLeaves(candidate, tc.op)
								require.Len(t, retained, 1)
								// Typed text_match rebuilds its native leaf on export, so
								// bit-exact preservation is its contract; phrase/fuzzy
								// predicates stay opaque and share the source payload.
								if tc.op == planpb.OpType_TextMatch {
									require.True(t, proto.Equal(leaves[0], retained[0]))
								} else {
									require.Same(t, leaves[0], retained[0])
									require.True(t, proto.Equal(leaves[0], retained[0]))
								}
								if shape.reducedBound != 0 {
									scalar := append(extraValueLeaves(candidate, planpb.OpType_GreaterThan), extraValueLeaves(candidate, planpb.OpType_GreaterEqual)...)
									require.Len(t, scalar, 1)
									// Integer-domain reconstruction may canonicalize > n as >= n+1.
									bound := scalar[0].Value.GetInt64Val()
									if scalar[0].Op == planpb.OpType_GreaterEqual {
										require.Equal(t, shape.reducedBound+1, bound)
									} else {
										require.Equal(t, shape.reducedBound, bound)
									}
									if legacy == "false" {
										require.Len(t, extraValueLeaves(source, planpb.OpType_GreaterThan), 2)
										require.False(t, proto.Equal(before, candidate), "must demonstrate sibling simplification")
									}
								}
								require.True(t, proto.Equal(before, source))
								params.ProxyCfg.EnablePredicateOptimization.SwapTempValue("true")
								served, err := parser.ParseExpr(helper, query, values)
								require.NoError(t, err)
								require.True(t, proto.Equal(candidate, served))
							})
						}
					})
				}
			}
		})
	}
	// Ordinary scalar comparisons do not acquire text options and still optimize.
	for _, op := range []string{"==", "!=", "<", "<=", ">", ">="} {
		t.Run("scalar/"+op, func(t *testing.T) {
			params.ProxyCfg.EnablePredicateOptimization.SwapTempValue("false")
			source, err := parser.ParseExpr(helper, "age "+op+" 7", nil)
			require.NoError(t, err)
			require.NotNil(t, source.GetUnaryRangeExpr())
			require.Empty(t, source.GetUnaryRangeExpr().ExtraValues)
			validated := false
			candidate, err := orchestration.Optimize(source, helper, func(*planpb.Expr) error { validated = true; return nil })
			require.NoError(t, err)
			require.True(t, validated)
			require.True(t, proto.Equal(source, candidate))
		})
	}
	// Invalid option values still fail during parsing, before opaque admission.
	for _, query := range []string{
		`text_match(body, "q", minimum_should_match=0)`,
		`text_match(body, "q", minimum_should_match=1001)`,
		`phrase_match(body, "q", -1)`,
		`phrase_match(body, "q", 4294967296)`,
		`text_match_fuzzy(body, "q", max_edit_distance=3)`,
	} {
		t.Run("invalid/"+query, func(t *testing.T) {
			for _, enabled := range []string{"false", "true"} {
				params.ProxyCfg.EnablePredicateOptimization.SwapTempValue(enabled)
				source, err := parser.ParseExpr(helper, query, nil)
				require.Error(t, err)
				require.Nil(t, source)
			}
		})
	}
}

func extraValueLeaves(source *planpb.Expr, op planpb.OpType) []*planpb.UnaryRangeExpr {
	if leaf := source.GetUnaryRangeExpr(); leaf != nil && leaf.Op == op {
		return []*planpb.UnaryRangeExpr{leaf}
	}
	if unary := source.GetUnaryExpr(); unary != nil {
		return extraValueLeaves(unary.Child, op)
	}
	if binary := source.GetBinaryExpr(); binary != nil {
		return append(extraValueLeaves(binary.Left, op), extraValueLeaves(binary.Right, op)...)
	}
	return nil
}
