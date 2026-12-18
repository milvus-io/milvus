// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package proxy

import (
	"context"
	"strconv"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/dml"
	"github.com/milvus-io/milvus/internal/proxy/internal/querytest"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/ratelimitutil"
)

func configureByteUsage(t *testing.T, enabled, dedicated bool) (legacy, reporter *queryUsageReporter) {
	t.Helper()
	paramtable.Init()
	flag := &Params.ProxyCfg.EnableByteUsageMetrics
	oldFlag := flag.SwapTempValue(strconv.FormatBool(enabled))
	oldHook, oldReporter := hookutil.GetExtension(), extension.RequestUsageReporter()
	t.Cleanup(func() {
		flag.SwapTempValue(oldFlag)
		hookutil.SetTestExtension(oldHook)
		extension.SetRequestUsageReporter(oldReporter)
	})
	legacy = &queryUsageReporter{value: 7}
	reporter = &queryUsageReporter{value: 13}
	hookutil.SetTestExtension(legacy)
	if dedicated {
		extension.SetRequestUsageReporter(reporter)
	} else {
		extension.SetRequestUsageReporter(nil)
	}
	return legacy, reporter
}

// Exercise the public RPCs and real task admissions. Only the shard results
// are supplied by the fixture so the compiler and usage accounting both run.
func TestProxyByteUsageReads(t *testing.T) {
	oldRate := rateCol
	var err error
	rateCol, err = ratelimitutil.NewRateCollector(ratelimitutil.DefaultWindow, ratelimitutil.DefaultGranularity, false)
	require.NoError(t, err)
	t.Cleanup(func() { rateCol = oldRate })

	for _, tc := range []struct {
		name               string
		enabled, dedicated bool
	}{
		{"disabled", false, false},
		{"metrics only", true, false},
		{"reporter only", false, true},
		{"both", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			legacy, reporter := configureByteUsage(t, tc.enabled, tc.dedicated)
			wantUsage := tc.enabled || tc.dedicated
			autoLoad := &Params.ProxyCfg.EnableAutoLoad
			old := autoLoad.SwapTempValue("false")
			t.Cleanup(func() { autoLoad.SwapTempValue(old) })
			node := NewExecuteDQLTestProxy(t, 1, 1)
			schema := searchByPKTestSchema(false)
			schema.Fields[0].DataType = schemapb.DataType_VarChar
			querytest.UseBatch(t)
			client := attachProxySearch(t, node, schema)
			defer mockey.Mock(viewReadHost.AllocTimestamp).Return(uint64(42), nil).Build().UnPatch()
			db := t.Name()
			t.Cleanup(func() { metrics.CleanupProxyDBMetrics(paramtable.GetNodeID(), db) })

			client.Query = func(_ context.Context, r *viewpb.QueryOnViewRequest) (*internalpb.RetrieveResults, error) {
				assert.Equal(t, wantUsage, r.GetLegacyReq().GetCollectQueryReadUsage())
				ids := &schemapb.StringArray{Data: []string{"notebook"}}
				pk := &schemapb.FieldData{
					FieldId: 100, FieldName: "id", Type: schemapb.DataType_VarChar,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: ids}}},
				}
				return &internalpb.RetrieveResults{
					Ids: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: ids}}, FieldsData: []*schemapb.FieldData{pk},
					CostAggregation: &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 40}},
				}, nil
			}

			var taskErr error
			var cancel context.CancelFunc
			client.Search = func(ctx context.Context, r *viewpb.SearchOnViewRequest) (*internalpb.SearchResults, error) {
				req := r.GetLegacyReq()
				assert.Equal(t, wantUsage, req.GetCollectSearchReadUsage())
				assert.Equal(t, wantUsage, querymeter.SearchUsageFromContext(ctx) != nil)
				if taskErr != nil {
					return nil, taskErr
				}
				if cancel != nil {
					cancel()
				}
				data := &schemapb.SearchResultData{
					NumQueries: 1, TopK: 1, Topks: []int64{1}, Scores: []float32{1},
					Ids: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"book"}}}},
				}
				row := &internalpb.SearchResults{NumQueries: 1, SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: 40}}
				if req.GetIsAdvanced() {
					row.IsAdvanced = true
					row.SubResults = []*internalpb.SubSearchResults{{MetricType: "IP", NumQueries: 1, TopK: 1, ResultData: data}}
				} else {
					data.TopK = req.GetTopk()
					row.MetricType, row.TopK, row.ResultData = "IP", data.TopK, data
				}
				return row, nil
			}

			check := func(op string, status *commonpb.Status, calls int) {
				t.Helper()
				require.NoError(t, merr.Error(status))
				cost := legacy.value
				if tc.dedicated {
					cost = reporter.value
					require.Empty(t, legacy.reports)
					require.Len(t, reporter.reports, calls)
					report := reporter.reports[calls-1].(map[string]any)
					require.Equal(t, op, report[hookutil.OpTypeKey])
					require.EqualValues(t, 48, report[hookutil.BytesKey])
					require.NotContains(t, report, hookutil.ResultDataSizeKey)
				} else {
					require.Empty(t, reporter.reports)
					require.Len(t, legacy.reports, calls)
					report := legacy.reports[calls-1].(map[string]any)
					require.Equal(t, op, report[hookutil.OpTypeKey])
					require.Contains(t, report, hookutil.ResultDataSizeKey)
					require.Contains(t, report, hookutil.RelatedDataSizeKey)
					require.Contains(t, report, hookutil.RelatedCntKey)
					require.NotContains(t, report, hookutil.BytesKey)
				}
				require.Equal(t, cost, GetCostValue(status))
				counter := metrics.ProxyReportValue.WithLabelValues(paramtable.GetStringNodeID(), op, db, GetCurUserFromContextOrDefault(t.Context()))
				require.EqualValues(t, cost, testutil.ToFloat64(counter))
				if wantUsage {
					assertReadUsageBytes(t, op, db, 40, 8)
				} else {
					assertReadUsageBytes(t, op, db, 0, 0)
				}
			}
			page, err := node.Query(t.Context(), &milvuspb.QueryRequest{
				DbName: db, CollectionName: "collection", Expr: "id != \"\"", OutputFields: []string{"id"}, QueryParams: []*commonpb.KeyValuePair{{Key: IteratorField, Value: "true"}},
			})
			require.NoError(t, err)
			check(hookutil.OpTypeQuery, page.GetStatus(), 1)
			req := retrySearchRequest()
			req.DbName, req.SearchParams[0].Value = db, "vec"
			result, err := node.Search(t.Context(), req)
			require.NoError(t, err)
			check(hookutil.OpTypeSearch, result.GetStatus(), 2)
			hybridReq := retryHybridRequest()
			hybridReq.DbName, hybridReq.Requests = db, []*milvuspb.SearchRequest{req}
			hybridReq.RankParams = append(hybridReq.RankParams, &commonpb.KeyValuePair{Key: "strategy", Value: "rrf"}, &commonpb.KeyValuePair{Key: "params", Value: `{"k":60}`})
			hybrid, err := node.HybridSearch(t.Context(), hybridReq)
			require.NoError(t, err)
			check(hookutil.OpTypeHybridSearch, hybrid.GetStatus(), 3)

			taskErr = merr.ErrServiceUnavailable
			failed, err := node.Search(t.Context(), req)
			require.NoError(t, err)
			require.Error(t, merr.Error(failed.GetStatus()))
			require.Equal(t, 3, len(legacy.reports)+len(reporter.reports))
			taskErr = nil
			ctx, cancelSearch := context.WithCancel(t.Context())
			defer cancelSearch()
			cancel = cancelSearch
			canceled, err := node.Search(ctx, req)
			require.NoError(t, err)
			require.Equal(t, merr.CanceledCode, canceled.GetStatus().GetCode())
			cancel = nil
			if wantUsage {
				assertReadUsageBytes(t, hookutil.OpTypeSearch, db, 40, 8)
			}
			if tc.enabled && !tc.dedicated {
				checkByteUsageFallback(t, node, req, legacy, reporter, client)
			}
		})
	}
}

// A fallback completes two searches. The legacy hook sees both, but
// only the final result contributes returned bytes. Refreshing the config
// and installing a reporter between attempts must not redirect this RPC.
func checkByteUsageFallback(t *testing.T, node *Proxy, req *milvuspb.SearchRequest, legacy, reporter *queryUsageReporter, client *querytest.Shards) {
	t.Helper()
	limit := &Params.AutoIndexConfig.EnableResultLimitCheck
	old := limit.SwapTempValue("true")
	defer limit.SwapTempValue(old)
	req.SearchParams[1].Value = "2" // The optimized page contains just one hit.
	attempts := 0
	search := client.Search
	client.Search = func(ctx context.Context, r *viewpb.SearchOnViewRequest) (*internalpb.SearchResults, error) {
		row, err := search(ctx, r)
		if err != nil {
			return nil, err
		}
		attempts++
		assert.Equal(t, attempts == 1, r.GetLegacyReq().GetIsTopkReduce())
		row.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 100 * int64(attempts)}
		row.ResultData.AllSearchCount = 10 * int64(attempts)
		if attempts == 1 {
			Params.ProxyCfg.EnableByteUsageMetrics.SwapTempValue("false")
			extension.SetRequestUsageReporter(reporter)
			row.IsTopkReduce = true
			row.ResultData.Ids.GetStrId().Data[0] = "discarded optimized hit"
		}
		return row, nil
	}
	before := len(legacy.reports)
	result, err := node.Search(t.Context(), req)
	require.NoError(t, err)
	require.NoError(t, merr.Error(result.GetStatus()))
	require.Equal(t, 2, attempts)
	require.Len(t, legacy.reports, before+2)
	for i, raw := range legacy.reports[before:] {
		report := raw.(map[string]any)
		require.EqualValues(t, 100*(i+1), report[hookutil.RelatedDataSizeKey])
		require.EqualValues(t, 10*(i+1), report[hookutil.RelatedCntKey])
		require.NotContains(t, report, hookutil.BytesKey)
	}
	first := legacy.reports[before].(map[string]any)
	last := legacy.reports[before+1].(map[string]any)
	require.Greater(t, first[hookutil.ResultDataSizeKey], last[hookutil.ResultDataSizeKey])
	require.Empty(t, reporter.reports)
	require.Equal(t, legacy.value, GetCostValue(result.GetStatus()))
	assertReadUsageBytes(t, hookutil.OpTypeSearch, req.GetDbName(), 40+80, 8+8)
}

func TestProxyByteUsageExtraSearches(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		dedicated, refresh, fail bool
	}{
		{name: "ordinary hook with recall"},
		{name: "dedicated reporter with recall", dedicated: true},
		{name: "ordinary hook with recall refresh", refresh: true},
		{name: "dedicated reporter with recall refresh", dedicated: true, refresh: true},
		{name: "failed fallback", fail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			legacy, reporter := configureByteUsage(t, true, tc.dedicated)
			limit := &Params.AutoIndexConfig.EnableResultLimitCheck
			old := limit.SwapTempValue("true")
			defer limit.SwapTempValue(old)
			node := NewExecuteDQLTestProxy(t, 1, 1)
			client := attachProxySearch(t, node, searchByPKTestSchema(false))
			if tc.refresh {
				defer mockey.Mock(viewReadHost.InvalidateCollection).Return().Build().UnPatch()
			}
			req := retrySearchRequest()
			req.DbName, req.SearchParams[0].Value, req.SearchParams[1].Value = t.Name(), "vec", "2"
			t.Cleanup(func() { metrics.CleanupProxyDBMetrics(paramtable.GetNodeID(), req.DbName) })
			calls := 0
			client.Search = func(_ context.Context, r *viewpb.SearchOnViewRequest) (*internalpb.SearchResults, error) {
				calls++
				assert.Equal(t, calls == 1, r.GetLegacyReq().GetIsTopkReduce())
				assert.Equal(t, calls == 3 || calls == 5, r.GetLegacyReq().GetIsRecallEvaluation())
				if tc.fail && calls == 2 {
					return nil, merr.ErrServiceInternal
				}
				if tc.refresh && calls == 3 {
					return nil, merr.ErrQueryViewNotReady
				}
				return &internalpb.SearchResults{
					MetricType: "IP", NumQueries: 1, TopK: 2, IsTopkReduce: calls == 1, IsRecallEvaluation: calls == 2 || calls == 4,
					SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: 40},
					ResultData: &schemapb.SearchResultData{
						NumQueries: 1, TopK: 2, Topks: []int64{1}, Scores: []float32{1}, AllSearchCount: int64(calls),
						Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}},
					},
				}, nil
			}

			result, err := node.Search(t.Context(), req)
			require.NoError(t, err)
			if tc.fail {
				require.ErrorIs(t, merr.Error(result.GetStatus()), merr.ErrServiceInternal)
				require.Equal(t, 2, calls)
				require.Len(t, legacy.reports, 1)
				require.Empty(t, reporter.reports)
				assertReadUsageBytes(t, hookutil.OpTypeSearch, req.DbName, 0, 0)
				return
			}
			require.NoError(t, merr.Error(result.GetStatus()))
			completed := []int{1, 2, 3}
			if tc.refresh {
				completed = []int{1, 2, 4, 5} // Only the first ground-truth scan failed.
			}
			require.Equal(t, completed[len(completed)-1], calls)
			require.Equal(t, []float32{1}, result.GetResults().GetRecalls())
			// The winning page contains an int64 ID, a float32 score and a float32 recall.
			queried := 40 * len(completed)
			assertReadUsageBytes(t, hookutil.OpTypeSearch, req.DbName, float64(queried), 16)
			if tc.dedicated {
				require.Empty(t, legacy.reports)
				require.Len(t, reporter.reports, 1)
				require.EqualValues(t, queried+16, reporter.reports[0].(map[string]any)[hookutil.BytesKey])
				require.Equal(t, reporter.value, GetCostValue(result.GetStatus()))
			} else {
				require.Empty(t, reporter.reports)
				require.Len(t, legacy.reports, len(completed))
				for i, report := range legacy.reports {
					require.EqualValues(t, completed[i], report.(map[string]any)[hookutil.RelatedCntKey])
				}
				require.Equal(t, legacy.value, GetCostValue(result.GetStatus()))
			}
		})
	}
}

func TestProxyByteUsageMutations(t *testing.T) {
	for _, tc := range []struct {
		name, op    string
		autoID      bool
		write, read float64
	}{
		{"insert", hookutil.OpTypeInsert, false, 24, 0},
		{"delete by key", hookutil.OpTypeDelete, false, 16, 0},
		{"delete by filter", hookutil.OpTypeDelete, false, 24, 61},
		{"auto ID upsert", hookutil.OpTypeUpsert, true, 32, 61},
	} {
		t.Run(tc.name, func(t *testing.T) {
			legacy, _ := configureByteUsage(t, true, false)
			env := newDMLAutoLoadEnv(t, "hot", tc.autoID)
			// Charge the standalone lookup and skip the insert append.
			lookup := &internalpb.QueryReadUsage{DataBytes: 61}
			env.client.server.retrieveResult.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: lookup}
			env.client.server.retrieveResult.AllRetrieveCount = 19
			insert := mockey.Mock((*dml.InsertTask).Execute).Return(nil).Build()
			defer insert.UnPatch()

			nodeID := paramtable.GetStringNodeID()
			writes := metrics.ProxyWriteUsageBytes.WithLabelValues(nodeID, tc.op, "db")
			reads := metrics.ProxyReadUsageBytes.WithLabelValues(nodeID, tc.op, "db", "query")
			returns := metrics.ProxyReadUsageBytes.WithLabelValues(nodeID, tc.op, "db", "return")
			w, q, r := testutil.ToFloat64(writes), testutil.ToFloat64(reads), testutil.ToFloat64(returns)
			var result *milvuspb.MutationResult
			switch tc.op {
			case hookutil.OpTypeInsert:
				var err error
				result, err = env.node.Insert(env.node.ctx, &milvuspb.InsertRequest{
					DbName: "db", CollectionName: "collection", NumRows: 1, FieldsData: autoLoadTestRow(),
				})
				require.NoError(t, err)
			case hookutil.OpTypeUpsert:
				result = env.upsert(t, false)
			case hookutil.OpTypeDelete:
				expr := "id in [7, 8]"
				if tc.read != 0 {
					expr = "id > 0"
				}
				result = env.delete(t, expr)
			}
			require.NoError(t, merr.Error(result.GetStatus()))
			require.Equal(t, legacy.value, GetCostValue(result.GetStatus()))
			require.Len(t, legacy.reports, 1)
			report := legacy.reports[0].(map[string]any)
			require.Equal(t, tc.op, report[hookutil.OpTypeKey])
			require.NotContains(t, report, hookutil.WriteBytesKey)
			require.NotContains(t, report, hookutil.BytesKey)
			if tc.op == hookutil.OpTypeDelete && tc.read != 0 {
				require.EqualValues(t, 19, report[hookutil.RelatedCntKey])
			}
			require.Equal(t, tc.write, testutil.ToFloat64(writes)-w)
			require.Equal(t, tc.read, testutil.ToFloat64(reads)-q)
			require.Equal(t, r, testutil.ToFloat64(returns))
		})
	}
}

func TestProxyByteUsageMissingLookup(t *testing.T) {
	legacy, _ := configureByteUsage(t, true, false)
	env := newDMLAutoLoadEnv(t, "hot", false)
	nodeID := paramtable.GetStringNodeID()
	writes := metrics.ProxyWriteUsageBytes.WithLabelValues(nodeID, hookutil.OpTypeDelete, "db")
	reads := metrics.ProxyReadUsageBytes.WithLabelValues(nodeID, hookutil.OpTypeDelete, "db", "query")
	w, q := testutil.ToFloat64(writes), testutil.ToFloat64(reads)
	result := env.delete(t, "id > 0")
	require.ErrorContains(t, merr.Error(result.GetStatus()), "did not report read usage")
	require.Zero(t, env.wal.calls)
	require.Empty(t, legacy.reports)
	require.Equal(t, w, testutil.ToFloat64(writes))
	require.Equal(t, q, testutil.ToFloat64(reads))
}

func TestProxyByteUsageMutationOutcomes(t *testing.T) {
	for _, dedicated := range []bool{false, true} {
		t.Run("dedicated="+strconv.FormatBool(dedicated), func(t *testing.T) {
			legacy, reporter := configureByteUsage(t, true, dedicated)
			db := t.Name()
			t.Cleanup(func() { metrics.CleanupProxyDBMetrics(paramtable.GetNodeID(), db) })
			node := &Proxy{viewQueryClient: struct{ queryclient.ViewQueryClient }{}}
			op := hookutil.OpTypeUpsert
			usage := mutationUsage{writeBytes: 24, queryBytes: 61, hasQuery: true}
			counter := metrics.ProxyWriteUsageBytes.WithLabelValues(paramtable.GetStringNodeID(), op, db)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			node.requestUsage().reportMutation(ctx, merr.Success(), op, db, map[string]any{}, usage)
			node.requestUsage().reportMutation(t.Context(), merr.Status(merr.ErrServiceUnavailable), op, db, map[string]any{}, usage)
			require.Zero(t, testutil.ToFloat64(counter))
			assertReadUsageBytes(t, op, db, 0, 0)
			require.Empty(t, reporter.reports)
			if dedicated {
				require.Empty(t, legacy.reports)
			} else {
				// The ordinary hook still observes completed mutation tasks.
				require.Len(t, legacy.reports, 2)
			}

			status := merr.Success()
			node.requestUsage().reportMutation(t.Context(), status, op, db, map[string]any{}, usage)
			require.EqualValues(t, 24, testutil.ToFloat64(counter))
			assertReadUsageBytes(t, op, db, 61, 0)
			if dedicated {
				require.Empty(t, legacy.reports)
				require.Len(t, reporter.reports, 1)
				require.Equal(t, reporter.value, GetCostValue(status))
			} else {
				require.Empty(t, reporter.reports)
				require.Len(t, legacy.reports, 3)
				require.Equal(t, legacy.value, GetCostValue(status))
			}
		})
	}
}
