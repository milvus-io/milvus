package planparserv2

import (
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// A shared empty-filter wrapper races during binding. Check ownership even
// without the race detector, since every result still evaluates to true.
func TestConcurrentEmptyPredicate(t *testing.T) {
	helper := newTestSchemaHelper(t)
	var results [8]*planpb.Expr
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range results {
		wg.Go(func() {
			<-start
			expr, err := ParseExpr(helper, "", nil)
			if assert.NoError(t, err) {
				results[i] = expr
			}
		})
	}
	close(start)
	wg.Wait()

	seen := make(map[*planpb.Expr]bool)
	for _, expr := range results {
		require.NotNil(t, expr.GetAlwaysTrueExpr())
		require.False(t, seen[expr], "empty filters must not share a predicate")
		seen[expr] = true
	}
}

// A refresh after binding must not change this predicate's captured setting.
// A scorer with the same filter reuses the AST, not the main filter's decision.
func TestPredicateRefreshDuringBinding(t *testing.T) {
	configureExprCache(t, "true", "2")
	params := paramtable.Get()
	goFlag, native := &params.ProxyCfg.EnablePredicateOptimization, &params.CommonCfg.EnabledOptimizeExpr
	oldGo, oldNative := goFlag.GetValue(), native.GetValue()
	t.Cleanup(func() {
		require.NoError(t, params.Save(goFlag.Key, oldGo))
		require.NoError(t, params.Save(native.Key, oldNative))
	})
	helper := newTestSchemaHelper(t)
	const query = "Int64Field in [7]"
	score := &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{{
		Type: schemapb.FunctionType_Rerank,
		Params: []*commonpb.KeyValuePair{
			{Key: "reranker", Value: "boost"},
			{Key: "filter", Value: query},
			{Key: "weight", Value: "2"},
		},
	}}}
	check := func(e *planpb.Expr, enabled bool) {
		t.Helper()
		if enabled {
			require.Equal(t, planpb.OpType_Equal, e.GetUnaryRangeExpr().GetOp())
			require.Equal(t, int64(7), e.GetUnaryRangeExpr().GetValue().GetInt64Val())
		} else {
			require.Len(t, e.GetTermExpr().GetValues(), 1)
			require.Equal(t, int64(7), e.GetTermExpr().GetValues()[0].GetInt64Val())
		}
	}
	for _, nativeValue := range []string{"false", "true"} {
		require.NoError(t, params.Save(native.Key, nativeValue))
		for _, enabled := range []bool{false, true} {
			require.NoError(t, params.Save(goFlag.Key, strconv.FormatBool(enabled)))
			var ast any
			observed := 0
			args := &ParserVisitorArgs{OnParsedExpr: func(*planpb.Expr) {
				observed++
				cached, ok := exprCache().get(query)
				require.True(t, ok)
				if observed == 1 {
					ast = cached
					require.NoError(t, params.Save(goFlag.Key, strconv.FormatBool(!enabled)))
				} else {
					require.Same(t, ast, cached)
				}
			}}
			plan, err := CreateSearchPlanArgs(helper, query, "FloatVectorField", &planpb.QueryInfo{GroupByFieldId: -1}, nil, score, args)
			require.NoError(t, err)
			require.Equal(t, 2, observed)
			require.Len(t, plan.GetScorers(), 1)
			check(plan.GetVectorAnns().GetPredicates(), enabled)
			check(plan.GetScorers()[0].GetFilter(), !enabled)
		}
	}
}

// Share an AST and a read-only schema across requests with different bindings.
// Concurrent readers may see either setting, but never a different request's
// value or an intermediate rewrite. Also exercise shared opaque source nodes.
func TestConcurrentPredicateRefresh(t *testing.T) {
	configureExprCache(t, "true", "8")
	params := paramtable.Get()
	flag := &params.ProxyCfg.EnablePredicateOptimization
	previous := flag.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(flag.Key, previous)) })
	schema := newTestSchema(true)
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	schemaBefore := proto.Clone(schema)
	require.NoError(t, params.Save(flag.Key, "false"))
	source, err := ParseExpr(helper, `exists JSONField["key"] and Int64Field in [1]`, nil)
	require.NoError(t, err)
	before := proto.Clone(source)
	expected, err := orchestration.Optimize(source, helper, validateElementFilterPlacement)
	require.NoError(t, err)
	require.False(t, proto.Equal(expected, source))

	const query = "Int64Field in {ids}"
	const workers = 8
	type binding struct {
		values  map[string]*schemapb.TemplateValue
		off, on *planpb.Expr
	}
	var bindings [workers]binding
	for i := range bindings {
		ids := &schemapb.LongArray{Data: []int64{int64(i + 1)}}
		array := &schemapb.TemplateArrayValue{Data: &schemapb.TemplateArrayValue_LongData{LongData: ids}}
		b := &bindings[i]
		b.values = map[string]*schemapb.TemplateValue{"ids": {Val: &schemapb.TemplateValue_ArrayVal{ArrayVal: array}}}
		require.NoError(t, params.Save(flag.Key, "false"))
		b.off, err = ParseExpr(helper, query, b.values)
		require.NoError(t, err)
		require.NoError(t, params.Save(flag.Key, "true"))
		b.on, err = ParseExpr(helper, query, b.values)
		require.NoError(t, err)
		require.Equal(t, int64(i+1), b.on.GetUnaryRangeExpr().GetValue().GetInt64Val())
		require.Len(t, b.off.GetTermExpr().GetValues(), 1)
		require.Equal(t, int64(i+1), b.off.GetTermExpr().GetValues()[0].GetInt64Val())
	}
	ast, ok := exprCache().get(query)
	require.True(t, ok)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, b := range bindings {
		wg.Go(func() {
			<-start
			for range 64 {
				got, err := ParseExpr(helper, query, b.values)
				if !assert.NoError(t, err) || !assert.True(t, proto.Equal(got, b.off) || proto.Equal(got, b.on)) {
					return
				}
				candidate, err := orchestration.Optimize(source, helper, validateElementFilterPlacement)
				if !assert.NoError(t, err) || !assert.True(t, proto.Equal(candidate, expected)) {
					return
				}
			}
		})
	}
	wg.Go(func() {
		<-start
		for i := range 256 {
			if !assert.NoError(t, params.Save(flag.Key, strconv.FormatBool(i%2 == 0))) {
				return
			}
		}
	})
	close(start)
	wg.Wait()
	again, ok := exprCache().get(query)
	require.True(t, ok)
	require.Same(t, ast, again)
	require.True(t, proto.Equal(before, source))
	require.True(t, proto.Equal(schemaBefore, schema))
}
