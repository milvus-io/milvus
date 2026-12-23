package tests

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/tests/touchstone"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Compare warm retrieve planning with and without predicate optimization.
func BenchmarkPredicateIntegration(b *testing.B) {
	paramtable.Init()
	params := paramtable.Get()
	serving := &params.ProxyCfg.EnablePredicateOptimization
	cache := &params.ProxyCfg.ExprParseCacheEnabled
	for _, item := range []*paramtable.ParamItem{serving, cache} {
		key, previous := item.Key, item.GetValue()
		b.Cleanup(func() { require.NoError(b, params.Save(key, previous)) })
	}
	require.NoError(b, params.Save(serving.Key, "false"))
	require.NoError(b, params.Save(cache.Key, "true"))

	helper, err := typeutil.CreateSchemaHelper(touchstone.Schema("benchmark", false))
	require.NoError(b, err)
	for _, workload := range touchstone.PerformanceWorkloads() {
		for _, enabled := range []bool{false, true} {
			mode := strconv.FormatBool(enabled)
			b.Run(workload.Name+"/parser_serving="+mode, func(b *testing.B) {
				require.NoError(b, params.Save(serving.Key, mode))
				plan, err := planparserv2.CreateRetrievePlan(helper, workload.Query, nil)
				require.NoError(b, err)
				b.ReportAllocs()
				for b.Loop() {
					plan, err = planparserv2.CreateRetrievePlan(helper, workload.Query, nil)
					if err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(proto.Size(plan)), "plan-B")
			})
		}
	}
}
