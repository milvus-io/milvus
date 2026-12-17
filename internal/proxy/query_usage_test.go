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
	"testing"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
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

type queryUsageReporter struct {
	hookutil.DefaultExtension
	reports []any
	value   int
}

func (r *queryUsageReporter) Report(report any) int {
	r.reports = append(r.reports, report)
	return r.value
}

func TestQueryReportsOneUsageValue(t *testing.T) {
	paramtable.Init()
	previousRateCollector := rateCol
	var err error
	rateCol, err = ratelimitutil.NewRateCollector(ratelimitutil.DefaultWindow, ratelimitutil.DefaultGranularity, false)
	require.NoError(t, err)
	t.Cleanup(func() { rateCol = previousRateCollector })

	mockey.PatchConvey("only a successful Query emits usage", t, func() {
		node := &Proxy{viewQueryClient: struct{ queryclient.ViewQueryClient }{}}
		request := &milvuspb.QueryRequest{DbName: t.Name(), CollectionName: "collection"}
		t.Cleanup(func() { metrics.CleanupProxyDBMetrics(paramtable.GetNodeID(), request.GetDbName()) })
		reporter := &queryUsageReporter{}
		oldReporter := extension.RequestUsageReporter()
		extension.SetRequestUsageReporter(reporter)
		t.Cleanup(func() { extension.SetRequestUsageReporter(oldReporter) })
		mockey.Mock((*Proxy).ensureCollectionReady).Return(nil).Build()
		usageBytes := querymeter.ReadBytes{Queried: 61, Returned: 12}
		var execErr error
		var cancel context.CancelFunc
		mockey.Mock((*Proxy).executeQuery).To(func(_ *Proxy, _ context.Context, _ *milvuspb.QueryRequest, reporting requestUsage) (*milvuspb.QueryResults, querymeter.ReadBytes, error) {
			require.True(t, reporting.collectRead)
			if cancel != nil {
				cancel()
			}
			return &milvuspb.QueryResults{Status: merr.Status(execErr)}, usageBytes, execErr
		}).Build()

		response, err := node.Query(t.Context(), request)
		require.NoError(t, err)
		require.True(t, merr.Ok(response.GetStatus()))
		require.Len(t, reporter.reports, 1)
		report := reporter.reports[0].(map[string]any)
		require.Len(t, report, 4)
		require.Equal(t, int64(73), report["bytes"])
		assertReadUsageBytes(t, hookutil.OpTypeQuery, request.GetDbName(), 61, 12)

		execErr = merr.WrapErrServiceInternalMsg("missing query read usage")
		response, err = node.Query(t.Context(), request)
		require.NoError(t, err)
		require.False(t, merr.Ok(response.GetStatus()))
		require.Len(t, reporter.reports, 1)
		assertReadUsageBytes(t, hookutil.OpTypeQuery, request.GetDbName(), 61, 12)

		execErr = nil
		ctx, cancelQuery := context.WithCancel(t.Context())
		cancel = cancelQuery
		response, err = node.Query(ctx, request)
		require.NoError(t, err)
		require.False(t, merr.Ok(response.GetStatus()))
		require.Len(t, reporter.reports, 1)
		assertReadUsageBytes(t, hookutil.OpTypeQuery, request.GetDbName(), 61, 12)

		cancel = nil
		request.QueryParams = []*commonpb.KeyValuePair{{Key: IteratorField, Value: "true"}}
		queried, returned := float64(61), float64(12)
		for i, pageBytes := range []querymeter.ReadBytes{{Queried: 80, Returned: 10}, {Queried: 20}} {
			request.GuaranteeTimestamp = uint64(i) * 100
			usageBytes = pageBytes
			response, err = node.Query(t.Context(), request)
			require.NoError(t, err)
			require.True(t, merr.Ok(response.GetStatus()))
			require.Len(t, reporter.reports, i+2)
			page := reporter.reports[i+1].(map[string]any)
			require.Equal(t, pageBytes.Total(), page["bytes"])
			queried += float64(pageBytes.Queried)
			returned += float64(pageBytes.Returned)
			assertReadUsageBytes(t, hookutil.OpTypeQuery, request.GetDbName(), queried, returned)
		}
	})
}

func TestSearchReportsOneUsageValue(t *testing.T) {
	paramtable.Init()
	mockey.PatchConvey("only a successful Search emits its accumulated usage", t, func() {
		node := NewExecuteDQLTestProxy(t, 1, 1)
		client := attachProxySearch(t, node, searchByPKTestSchema(false))
		request := retrySearchRequest()
		request.DbName = t.Name()
		request.SearchParams[0].Value = "vec"
		policy := Params.CommonCfg.SearchRequeryPolicy.SwapTempValue("always")
		defer Params.CommonCfg.SearchRequeryPolicy.SwapTempValue(policy)
		t.Cleanup(func() { metrics.CleanupProxyDBMetrics(paramtable.GetNodeID(), request.GetDbName()) })
		reporter := &queryUsageReporter{}
		oldReporter := extension.RequestUsageReporter()
		extension.SetRequestUsageReporter(reporter)
		t.Cleanup(func() { extension.SetRequestUsageReporter(oldReporter) })
		// The first retained read fails after ANN has already charged its
		// bytes. Recovery repeats ANN in a new admission, then fetches the PK.
		attempts := 0
		var fail error
		ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{3}}}}
		client.Plan = func(_ context.Context, r *viewpb.GetQueryPlanRequest, plan *viewpb.QueryPlan) error {
			assert.NotNil(t, r.GetLegacySearchRequest(), "retained Query must skip planning")
			plan.Version.QueryVersion = int64(attempts + 1)
			return nil
		}
		client.Search = func(ctx context.Context, r *viewpb.SearchOnViewRequest) (*internalpb.SearchResults, error) {
			attempts++
			assert.NotNil(t, querymeter.SearchUsageFromContext(ctx))
			assert.True(t, r.GetLegacyReq().GetCollectSearchReadUsage())
			data := &schemapb.SearchResultData{NumQueries: 1, TopK: 1, Topks: []int64{1}, Ids: ids, Scores: []float32{1}}
			return &internalpb.SearchResults{
				MetricType: "IP", NumQueries: 1, TopK: 1, ResultData: data, SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: 40},
			}, nil
		}
		client.Query = func(_ context.Context, r *viewpb.QueryOnViewRequest) (*internalpb.RetrieveResults, error) {
			assert.EqualValues(t, attempts, r.GetVersion().GetQueryVersion())
			assert.True(t, r.GetLegacyReq().GetCollectQueryReadUsage())
			if attempts == 1 {
				return nil, merr.ErrInconsistentRequery
			}
			if fail != nil {
				return nil, fail
			}
			pk := searchByPKQueryResult([]int64{3}, nil, nil).FieldsData[0]
			return &internalpb.RetrieveResults{
				Ids: ids, FieldsData: []*schemapb.FieldData{pk}, CostAggregation: &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 10}},
			}, nil
		}

		response, err := node.Search(t.Context(), request)
		require.NoError(t, err)
		require.NoError(t, merr.Error(response.GetStatus()))
		require.Equal(t, 2, attempts)
		require.EqualValues(t, 2, client.SearchCalls.Load(), "metered Search must use unary RPCs")
		require.EqualValues(t, 2, client.QueryCalls.Load())
		require.Len(t, reporter.reports, 1)
		report := reporter.reports[0].(map[string]any)
		require.Len(t, report, 4)
		require.Equal(t, hookutil.OpTypeSearch, report[hookutil.OpTypeKey])
		require.EqualValues(t, 102, report[hookutil.BytesKey])
		assertReadUsageBytes(t, hookutil.OpTypeSearch, request.GetDbName(), 90, 12)

		fail = merr.WrapErrServiceInternalMsg("missing search read usage")
		response, err = node.Search(t.Context(), request)
		require.NoError(t, err)
		require.False(t, merr.Ok(response.GetStatus()))
		require.Len(t, reporter.reports, 1)
		assertReadUsageBytes(t, hookutil.OpTypeSearch, request.GetDbName(), 90, 12)

		fail = nil
		ctx, cancelSearch := context.WithCancel(t.Context())
		cancelSearch()
		response, err = node.Search(ctx, request)
		require.NoError(t, err)
		require.False(t, merr.Ok(response.GetStatus()))
		require.Len(t, reporter.reports, 1)
		assertReadUsageBytes(t, hookutil.OpTypeSearch, request.GetDbName(), 90, 12)
	})
}

func TestHybridSearchReportsOneUsageValue(t *testing.T) {
	paramtable.Init()
	mockey.PatchConvey("HybridSearch bills the final response and shared query stages once", t, func() {
		node := NewExecuteDQLTestProxy(t, 1, 1)
		schema := searchByPKTestSchema(false)
		schema.Fields[0].DataType = schemapb.DataType_VarChar
		client := attachProxySearch(t, node, schema)
		request := retryHybridRequest()
		request.DbName = t.Name()
		request.Requests[0].SearchParams[0].Value = "vec"
		request.RankParams = append(request.RankParams, &commonpb.KeyValuePair{Key: "strategy", Value: "rrf"}, &commonpb.KeyValuePair{Key: "params", Value: `{"k":60}`})
		t.Cleanup(func() { metrics.CleanupProxyDBMetrics(paramtable.GetNodeID(), request.GetDbName()) })
		reporter := &queryUsageReporter{}
		oldReporter := extension.RequestUsageReporter()
		extension.SetRequestUsageReporter(reporter)
		t.Cleanup(func() { extension.SetRequestUsageReporter(oldReporter) })
		var execErr error
		client.Channels = []string{"v0", "v1"}
		client.Search = func(ctx context.Context, r *viewpb.SearchOnViewRequest) (*internalpb.SearchResults, error) {
			assert.NotNil(t, querymeter.SearchUsageFromContext(ctx))
			assert.True(t, r.GetLegacyReq().GetIsAdvanced())
			assert.True(t, r.GetLegacyReq().GetCollectSearchReadUsage())
			if execErr != nil {
				return nil, execErr
			}
			// Both shards contribute read bytes. Fusion returns one four-byte
			// string PK and a float32 score.
			if r.GetShardId().GetVchannel() == "v1" {
				return &internalpb.SearchResults{IsAdvanced: true, NumQueries: 1, SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: 16}}, nil
			}
			data := &schemapb.SearchResultData{NumQueries: 1, TopK: 1, Topks: []int64{1}, Scores: []float32{.8}, Ids: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"book"}}}}}
			row := &internalpb.SearchResults{IsAdvanced: true, NumQueries: 1, SearchReadUsage: &internalpb.QueryReadUsage{DataBytes: 110}, SubResults: []*internalpb.SubSearchResults{{MetricType: "IP", NumQueries: 1, TopK: 1, ResultData: data}}}
			return row, nil
		}

		response, err := node.HybridSearch(t.Context(), request)
		require.NoError(t, err)
		require.NoError(t, merr.Error(response.GetStatus()))
		require.Len(t, reporter.reports, 1)
		report := reporter.reports[0].(map[string]any)
		require.Len(t, report, 4)
		require.Equal(t, hookutil.OpTypeHybridSearch, report[hookutil.OpTypeKey])
		require.EqualValues(t, 134, report[hookutil.BytesKey])
		assertReadUsageBytes(t, hookutil.OpTypeHybridSearch, request.GetDbName(), 126, 8)

		execErr = merr.WrapErrServiceInternalMsg("missing sub-search usage")
		response, err = node.HybridSearch(t.Context(), request)
		require.NoError(t, err)
		require.False(t, merr.Ok(response.GetStatus()))
		require.Len(t, reporter.reports, 1)
		assertReadUsageBytes(t, hookutil.OpTypeHybridSearch, request.GetDbName(), 126, 8)
	})
}

func TestSearchUsageCanceledDuringResponseSizing(t *testing.T) {
	paramtable.Init()
	for _, op := range []string{hookutil.OpTypeSearch, hookutil.OpTypeHybridSearch} {
		for _, canceler := range []string{"client", "operator"} {
			t.Run(op+"/"+canceler, func(t *testing.T) {
				mockey.PatchConvey("cancellation during response sizing emits no usage", t, func() {
					node := &Proxy{requests: newTestRequests(), viewQueryClient: struct{ queryclient.ViewQueryClient }{}}
					reporter := &queryUsageReporter{value: 7}
					oldReporter := extension.RequestUsageReporter()
					extension.SetRequestUsageReporter(reporter)
					t.Cleanup(func() { extension.SetRequestUsageReporter(oldReporter) })

					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					db := t.Name()
					t.Cleanup(func() { metrics.CleanupProxyDBMetrics(paramtable.GetNodeID(), db) })
					counter := metrics.ProxyReportValue.WithLabelValues(paramtable.GetStringNodeID(), op, db, GetCurUserFromContextOrDefault(ctx))
					before := testutil.ToFloat64(counter)

					result := &milvuspb.SearchResults{
						Status:  merr.Success(),
						Results: &schemapb.SearchResultData{Scores: []float32{1, 2}},
					}
					mockey.Mock((*Proxy).runSearch).Return(result).Build()
					var operatorCanceled bool
					mockey.Mock(storage.LogicalSearchResultBytes).To(func(*schemapb.SearchResultData, *schemapb.CollectionSchema) (uint64, error) {
						if canceler == "operator" {
							canceled, _ := node.cancelRequests(ctx, []string{testReqID(1)}, "", "root", "late cancel")
							operatorCanceled = len(canceled) == 1
						} else {
							cancel()
						}
						return 8, nil
					}).Build()

					var response *milvuspb.SearchResults
					var err error
					if op == hookutil.OpTypeSearch {
						response, err = node.Search(ctx, &milvuspb.SearchRequest{DbName: db, CollectionName: "collection"})
					} else {
						response, err = node.HybridSearch(ctx, &milvuspb.HybridSearchRequest{DbName: db, CollectionName: "collection"})
					}
					require.NoError(t, err)
					require.Empty(t, reporter.reports)
					require.Equal(t, before, testutil.ToFloat64(counter))
					assertReadUsageBytes(t, op, db, 0, 0)
					if canceler == "operator" {
						require.True(t, operatorCanceled)
						require.ErrorIs(t, merr.Error(response.GetStatus()), merr.ErrRequestCanceled)
					} else {
						require.Equal(t, merr.CanceledCode, response.GetStatus().GetCode())
					}
				})
			})
		}
	}
}

func TestMutationsReportReadAndWriteUsage(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name  string
		op    string
		usage mutationUsage
	}{
		{name: "insert", op: hookutil.OpTypeInsert, usage: mutationUsage{writeBytes: 32}},
		{name: "delete by PK", op: hookutil.OpTypeDelete, usage: mutationUsage{writeBytes: 8}},
		{name: "delete with no matches", op: hookutil.OpTypeDelete, usage: mutationUsage{queryBytes: 61, hasQuery: true}},
		{name: "upsert", op: hookutil.OpTypeUpsert, usage: mutationUsage{writeBytes: 24, queryBytes: 61, hasQuery: true}},
	} {
		t.Run(tc.name, func(t *testing.T) { testMutationUsageMetrics(t, tc.op, tc.usage) })
	}
}

func testMutationUsageMetrics(t *testing.T, op string, usage mutationUsage) {
	ctx := t.Context()
	db := t.Name()
	t.Cleanup(func() { metrics.CleanupProxyDBMetrics(paramtable.GetNodeID(), db) })
	reporter := &queryUsageReporter{value: 7}
	nodeID := paramtable.GetStringNodeID()
	counter := metrics.ProxyReportValue.WithLabelValues(nodeID, op, db, GetCurUserFromContextOrDefault(ctx))
	writeCounter := metrics.ProxyWriteUsageBytes.WithLabelValues(nodeID, op, db)
	reporting := requestUsage{reporter: reporter, collectWrite: true}
	reporting.reportMutation(ctx, merr.Success(), op, db, map[string]any{}, usage)
	require.Len(t, reporter.reports, 1)
	report := reporter.reports[0].(map[string]any)
	require.Equal(t, op, report[hookutil.OpTypeKey])
	require.Equal(t, usage.writeBytes, report[hookutil.WriteBytesKey])
	if usage.hasQuery {
		require.Equal(t, usage.queryBytes, report[hookutil.BytesKey])
	} else {
		require.NotContains(t, report, hookutil.BytesKey)
	}
	require.Equal(t, float64(7), testutil.ToFloat64(counter))
	require.Equal(t, float64(usage.writeBytes), testutil.ToFloat64(writeCounter))
	assertReadUsageBytes(t, op, db, float64(usage.queryBytes), 0)

	reporting.reportMutation(ctx, merr.Status(merr.ErrServiceUnavailable), op, db, map[string]any{}, usage)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	reporting.reportMutation(canceled, merr.Success(), op, db, map[string]any{}, usage)
	require.Len(t, reporter.reports, 1)
	require.Equal(t, float64(7), testutil.ToFloat64(counter))
	require.Equal(t, float64(usage.writeBytes), testutil.ToFloat64(writeCounter))
	assertReadUsageBytes(t, op, db, float64(usage.queryBytes), 0)
}

func assertReadUsageBytes(t *testing.T, op, db string, queried, returned float64) {
	t.Helper()
	nodeID := paramtable.GetStringNodeID()
	require.Equal(t, queried, testutil.ToFloat64(metrics.ProxyReadUsageBytes.WithLabelValues(nodeID, op, db, "query")))
	require.Equal(t, returned, testutil.ToFloat64(metrics.ProxyReadUsageBytes.WithLabelValues(nodeID, op, db, "return")))
}
