package tests

import (
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func pipelineSchema(t *testing.T) *typeutil.SchemaHelper {
	t.Helper()
	helper, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "x", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 102, Name: "f", DataType: schemapb.DataType_Double, Nullable: true},
		{FieldID: 103, Name: "doc", DataType: schemapb.DataType_JSON},
		{FieldID: 104, Name: "body", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "256"}, {Key: "enable_match", Value: "true"}}},
	}, StructArrayFields: []*schemapb.StructArrayFieldSchema{{FieldID: 200, Name: "items", Fields: []*schemapb.FieldSchema{
		{FieldID: 201, Name: "items[price]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}}},
	}}}})
	require.NoError(t, err)
	return helper
}

func enablePipeline(t *testing.T) {
	t.Helper()
	paramtable.Init()
	cfg := paramtable.Get()
	oldBuiltin := cfg.ProxyCfg.EnablePredicateOptimization.SwapTempValue("true")
	oldLegacy := cfg.CommonCfg.EnabledOptimizeExpr.SwapTempValue("false")
	t.Cleanup(func() {
		cfg.ProxyCfg.EnablePredicateOptimization.SwapTempValue(oldBuiltin)
		cfg.CommonCfg.EnabledOptimizeExpr.SwapTempValue(oldLegacy)
	})
}

type optimizeFunc = func(*planpb.Expr, *typeutil.SchemaHelper, func(*planpb.Expr) error) (*planpb.Expr, error)

// Call the real entry point with the patch removed. Mockey's Origin copies
// the ARM64 stack-growth branch without relocating its PC-relative target.
// Restore observation before returning so duplicate parser calls still fail.
func observeOptimization(t *testing.T, observe optimizeFunc) optimizeFunc {
	t.Helper()
	patch := mockey.Mock(orchestration.Optimize).To(observe).Build()
	t.Cleanup(func() { patch.UnPatch() })
	return func(e *planpb.Expr, schema *typeutil.SchemaHelper, validate func(*planpb.Expr) error) (*planpb.Expr, error) {
		patch.UnPatch()
		defer patch.Patch()
		return orchestration.Optimize(e, schema, validate)
	}
}

// Observe the real Optimize call and delegate to the actual parser placement
// validator. Parse success alone cannot distinguish optimization from fallback.
func TestParserPipelineAcceptedCandidates(t *testing.T) {
	enablePipeline(t)
	helper := pipelineSchema(t)
	for _, legacy := range []string{"false", "true"} {
		paramtable.Get().CommonCfg.EnabledOptimizeExpr.SwapTempValue(legacy)
		for _, query := range []string{
			"x < pk", "pk < x", "0 <= x <= 2", "0 < x < 2", "0 <= x < 2", "0 < x <= 2",
			"pk - 1 > 2", "f + 1 > 1.0", "x > 9007199254740992 and x != 9223372036854775807",
			"x is null or x > 1", "x > 1 or x <= 1", "not (x > 1 and x <= 1)",
			"f > 0.0 or f <= 0.0", "f >= 0.0 and f <= 0.0", "x in [1] and x in [1, 2]",
			"json_contains(doc[\"values\"], 1) and (pk > 7 and pk > 10)",
			"phrase_match(body, \"alpha beta\", 2) and (pk > 7 and pk > 10)",
			"element_filter(items, $[price] > 50)",
			"pk > 7 and pk > 10 and element_filter(items, $[price] > 50)",
		} {
			t.Run(fmt.Sprintf("legacy=%s/%s", legacy, query), func(t *testing.T) {
				calls, validations := 0, 0
				var accepted *planpb.Expr
				var run optimizeFunc
				run = observeOptimization(t, func(source *planpb.Expr, schema *typeutil.SchemaHelper, validate func(*planpb.Expr) error) (*planpb.Expr, error) {
					calls++
					before := proto.Clone(source)
					candidate, err := run(source, schema, func(e *planpb.Expr) error { validations++; return validate(e) })
					require.NoError(t, err)
					require.NotNil(t, candidate)
					require.True(t, proto.Equal(before, source))
					accepted = candidate
					return candidate, err
				})
				served, err := parser.ParseExpr(helper, query, nil)
				require.NoError(t, err)
				require.Equal(t, 1, calls)
				require.Equal(t, 1, validations)
				require.Same(t, accepted, served)
			})
		}
	}
}

// Fault-inject an illegal placement at validation, using the parser's real
// validator to originate the error; Apply must return the normalized source.
func TestParserPipelinePlacementFailureFallback(t *testing.T) {
	enablePipeline(t)
	helper := pipelineSchema(t)
	var source, partial *planpb.Expr
	var failure error
	calls, validations := 0, 0
	var run optimizeFunc
	run = observeOptimization(t, func(e *planpb.Expr, schema *typeutil.SchemaHelper, validate func(*planpb.Expr) error) (*planpb.Expr, error) {
		calls++
		source = e
		before := proto.Clone(source)
		candidate, err := run(e, schema, func(exported *planpb.Expr) error {
			validations++
			partial = exported
			require.NotNil(t, exported.GetElementFilterExpr())
			illegal := &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: exported}}}
			return validate(illegal)
		})
		require.Nil(t, candidate)
		require.True(t, proto.Equal(before, source))
		failure = err
		return candidate, err
	})
	served, err := parser.ParseExpr(helper, "pk > 7 and pk > 10 and element_filter(items, $[price] > 50)", nil)
	require.NoError(t, err)
	require.Equal(t, 1, calls)
	require.Equal(t, 1, validations)
	require.NotNil(t, partial)
	require.ErrorIs(t, failure, merr.ErrQueryPlan)
	require.ErrorContains(t, failure, "predicate orchestration: validation")
	require.ErrorContains(t, failure, "element_filter must be the top-level")
	require.Same(t, source, served)
	// Parser type checks and illegal user placement reject before Optimize.
	calls = 0
	_, err = parser.ParseExpr(helper, "pk + 0.5 > 2.0", nil)
	require.ErrorContains(t, err, "cannot perform arithmetic between Int64 field and Double")
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorIs(t, err, merr.ErrQueryPlan)
	require.Equal(t, merr.Code(merr.ErrQueryPlan), merr.Code(err))
	require.Zero(t, calls)
	_, err = parser.ParseExpr(helper, "not element_filter(items, $[price] > 50)", nil)
	require.Error(t, err)
	require.Zero(t, calls)
}
