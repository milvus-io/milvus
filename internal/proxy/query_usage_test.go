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
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/reqregistry"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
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

func TestLegacySearchPassReports(t *testing.T) {
	node, client := newDQLRetryProxy(t, "hot")
	previous := extension.RequestUsageReporter()
	defer extension.SetRequestUsageReporter(previous)
	extension.SetRequestUsageReporter(nil)
	t.Run("single passes and internal lookups", func(t *testing.T) {
		legacy := &queryUsageReporter{value: 9}
		defer mockey.Mock(hookutil.GetExtension).Return(legacy).Build().UnPatch()
		req := retrySearchRequest(t)
		req.SearchInput = &milvuspb.SearchRequest_Ids{Ids: retryIDs(1)}
		req.OutputFields = []string{"vector"}
		out, err := node.Search(node.ctx, req)
		require.NoError(t, err)
		require.NoError(t, merr.Error(out.GetStatus()))
		require.EqualValues(t, 2, client.server.queries.Load())
		require.Equal(t, 9, GetCostValue(out.Status))
		require.Len(t, legacy.reports, 1)
		require.Equal(t, hookutil.OpTypeSearch, legacy.reports[0].(map[string]any)[hookutil.OpTypeKey])
		query, err := node.Query(node.ctx, retryQueryRequest())
		require.NoError(t, err)
		require.NoError(t, merr.Error(query.GetStatus()))
		require.Equal(t, 9, GetCostValue(query.Status))
		require.Len(t, legacy.reports, 2)
		require.Equal(t, hookutil.OpTypeQuery, legacy.reports[1].(map[string]any)[hookutil.OpTypeKey])
		hybrid, err := node.HybridSearch(node.ctx, retryHybridRequest(t))
		require.NoError(t, err)
		require.NoError(t, merr.Error(hybrid.GetStatus()))
		require.Equal(t, 9, GetCostValue(hybrid.Status))
		require.Len(t, legacy.reports, 3)
		require.Equal(t, hookutil.OpTypeHybridSearch, legacy.reports[2].(map[string]any)[hookutil.OpTypeKey])
	})
	for _, setting := range []*paramtable.ParamItem{&Params.AutoIndexConfig.EnableResultLimitCheck, &Params.QueryNodeCfg.StorageUsageTrackingEnabled} {
		old := setting.GetValue()
		require.NoError(t, Params.Save(setting.Key, "true"))
		t.Cleanup(func() { require.NoError(t, Params.Save(setting.Key, old)) })
	}
	for _, tc := range []struct {
		name                                       string
		recall, fail, cancel, metered, nonpositive bool
	}{
		{name: "fallback"},
		{name: "fallback_and_gt", recall: true},
		{name: "nonpositive_fallback_value", recall: true, nonpositive: true},
		{name: "failed_gt", recall: true, fail: true},
		{name: "late_cancel", recall: true, cancel: true},
		{name: "usage_reporter", recall: true, metered: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node.requests = newTestRequests()
			legacy, usage := &queryUsageReporter{}, &queryUsageReporter{value: 7}
			if tc.metered {
				extension.SetRequestUsageReporter(usage)
				defer extension.SetRequestUsageReporter(nil)
			}
			defer mockey.Mock(hookutil.GetExtension).Return(legacy).Build().UnPatch()
			defer mockey.Mock((*queryUsageReporter).Report).To(func(r *queryUsageReporter, report any) int {
				require.Empty(t, node.listRunningRequests(reqregistry.Filter{}))
				r.reports = append(r.reports, report)
				if r == legacy {
					if tc.nonpositive && len(r.reports) == 2 {
						return -1
					}
					return 11 * len(r.reports)
				}
				return r.value
			}).Build().UnPatch()
			if tc.cancel {
				var finish func(context.Context, *reqregistry.Entry, *commonpb.Status) *commonpb.Status
				defer mockey.Mock(finishRequest).Origin(&finish).To(func(ctx context.Context, entry *reqregistry.Entry, status *commonpb.Status) *commonpb.Status {
					canceled, _ := node.cancelRequests(ctx, []string{testReqID(1)}, "", "root", "late cancel")
					require.Len(t, canceled, 1)
					return finish(ctx, entry, status)
				}).Build().UnPatch()
			}

			req := retrySearchRequest(t)
			for _, param := range req.SearchParams {
				if param.Key == "topk" {
					param.Value = "2"
				}
			}
			op, user := hookutil.OpTypeSearch, GetCurUserFromContextOrDefault(node.ctx)
			counter := metrics.ProxyReportValue.WithLabelValues(paramtable.GetStringNodeID(), op, req.DbName, user)
			before := testutil.ToFloat64(counter)
			var expected []any
			calls := 0
			defer mockey.Mock(mockey.GetMethod(client.ViewQueryClient, "searchBatch")).To(func(_ context.Context, in *internalpb.SearchRequest) ([]*internalpb.SearchResults, []queryclient.ShardPlan, error) {
				calls++
				require.Equal(t, calls == 1, in.GetIsTopkReduce())
				require.Equal(t, calls == 4, in.GetIsRecallEvaluation())
				if calls == 2 {
					return nil, nil, merr.ErrQueryViewNotReady // retry the fallback
				}
				pass := int64(len(expected) + 1)
				ids := []int64{1, 2}
				switch pass {
				case 1:
					ids = ids[:1]
				case 3:
					if tc.fail {
						return nil, nil, merr.ErrParameterInvalid
					}
					ids[1] = 123456
				}
				r := retrySearchChunk(2, ids)
				r.IsTopkReduce, r.IsRecallEvaluation = pass == 1, pass == 2 && tc.recall
				r.ResultData.AllSearchCount = 10 * pass
				r.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 100 * pass}
				r.ScannedRemoteBytes, r.ScannedTotalBytes = pass, 4*pass
				r.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: uint64(10 * pass)}
				// The legacy hook sizes each completed pass before adding recalls.
				out := &milvuspb.SearchResults{CollectionName: req.CollectionName, Status: merr.Success(), Results: proto.CloneOf(r.ResultData)}
				out.Results.PrimaryFieldName = "id"
				out.Results.TopK = int64(len(ids))
				SetStorageCost(out.Status, segcore.StorageCost{ScannedRemoteBytes: pass, ScannedTotalBytes: 4 * pass})
				expected = append(expected, map[string]any{
					hookutil.OpTypeKey: op, hookutil.DatabaseKey: req.DbName, hookutil.UsernameKey: user,
					hookutil.RelatedCntKey: 10 * pass, hookutil.RelatedDataSizeKey: 100 * pass, hookutil.ResultDataSizeKey: proto.Size(out),
				})
				return []*internalpb.SearchResults{r}, nil, nil
			}).Build().UnPatch()

			checkScan := captureScannedBytes(t, metrics.SearchLabel, req.DbName, req.CollectionName)
			out, err := node.Search(node.ctx, req)
			require.NoError(t, err)
			passes := len(expected)
			checkScan(passes * (passes + 1) / 2)
			if tc.recall {
				require.Equal(t, 4, calls)
			} else {
				require.Equal(t, 3, calls)
			}
			if tc.fail || tc.cancel {
				if tc.cancel {
					require.ErrorIs(t, merr.Error(out.GetStatus()), merr.ErrRequestCanceled)
				} else {
					require.ErrorIs(t, merr.Error(out.GetStatus()), merr.ErrParameterInvalid)
				}
				require.Empty(t, legacy.reports)
				require.Empty(t, usage.reports)
				require.Equal(t, before, testutil.ToFloat64(counter))
				return
			}
			require.NoError(t, merr.Error(out.GetStatus()))
			require.Equal(t, "8", out.Status.ExtraInfo["scanned_total_bytes"])
			if tc.metered {
				require.Empty(t, legacy.reports)
				require.Len(t, usage.reports, 1)
				require.EqualValues(t, 60+24+4, usage.reports[0].(map[string]any)[hookutil.BytesKey])
				require.Equal(t, 7, GetCostValue(out.Status))
				require.Equal(t, before+7, testutil.ToFloat64(counter))
				return
			}
			require.Empty(t, usage.reports)
			require.Equal(t, expected, legacy.reports)
			if tc.nonpositive {
				require.Zero(t, GetCostValue(out.Status))
				require.Equal(t, before+44, testutil.ToFloat64(counter))
				return
			}
			require.Equal(t, 22, GetCostValue(out.Status))
			if tc.recall {
				require.Equal(t, before+66, testutil.ToFloat64(counter))
			} else {
				require.Equal(t, before+33, testutil.ToFloat64(counter))
			}
		})
	}
}

func TestQueryReportsOneUsageValue(t *testing.T) {
	paramtable.Init()
	previousRateCollector := rateCol
	var err error
	rateCol, err = ratelimitutil.NewRateCollector(ratelimitutil.DefaultWindow, ratelimitutil.DefaultGranularity, false)
	require.NoError(t, err)
	t.Cleanup(func() { rateCol = previousRateCollector })

	mockey.PatchConvey("only a successful Query emits usage", t, func() {
		node := newReadTestProxy()
		request := &milvuspb.QueryRequest{DbName: t.Name(), CollectionName: "collection"}
		t.Cleanup(func() { metrics.CleanupProxyDBMetrics(paramtable.GetNodeID(), request.GetDbName()) })
		reporter := &queryUsageReporter{}
		oldReporter := extension.RequestUsageReporter()
		extension.SetRequestUsageReporter(reporter)
		t.Cleanup(func() { extension.SetRequestUsageReporter(oldReporter) })
		old := Params.QueryNodeCfg.StorageUsageTrackingEnabled.SwapTempValue("true")
		defer Params.QueryNodeCfg.StorageUsageTrackingEnabled.SwapTempValue(old)
		checkScan := captureScannedBytes(t, metrics.QueryLabel, request.DbName, request.CollectionName)
		usageBytes := querymeter.ReadBytes{Queried: 61, Returned: 12}
		var execErr error
		var cancel context.CancelFunc
		mockey.Mock((*publicReadTestClient).Query).To(func(_ *publicReadTestClient, _ context.Context, req *queryclient.QueryRequest) (*queryclient.QueryResponse, error) {
			require.True(t, req.Options.CollectReadUsage)
			if cancel != nil {
				cancel()
			}
			return &queryclient.QueryResponse{Results: &milvuspb.QueryResults{Status: merr.Status(execErr)}, Meta: queryclient.ExecutionMeta{Usage: usageBytes, StorageCost: segcore.StorageCost{ScannedRemoteBytes: 1, ScannedTotalBytes: 4}}}, execErr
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

		checkScan(1)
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
		node := newReadTestProxy()
		request := &milvuspb.SearchRequest{DbName: t.Name(), CollectionName: "collection"}
		t.Cleanup(func() { metrics.CleanupProxyDBMetrics(paramtable.GetNodeID(), request.GetDbName()) })
		reporter := &queryUsageReporter{}
		oldReporter := extension.RequestUsageReporter()
		extension.SetRequestUsageReporter(reporter)
		t.Cleanup(func() { extension.SetRequestUsageReporter(oldReporter) })

		attempts := 0
		var cancel context.CancelFunc
		var fail error
		mockey.Mock((*publicReadTestClient).Search).To(func(_ *publicReadTestClient, _ context.Context, req *queryclient.SearchRequest) (*queryclient.SearchResponse, error) {
			attempts++
			require.True(t, req.Options.CollectReadUsage)
			if cancel != nil {
				cancel()
			}
			return &queryclient.SearchResponse{Results: &milvuspb.SearchResults{Status: merr.Status(fail)}, Meta: queryclient.ExecutionMeta{Usage: querymeter.ReadBytes{Queried: 90, Returned: 12}}}, fail
		}).Build()

		response, err := node.Search(t.Context(), request)
		require.NoError(t, err)
		require.True(t, merr.Ok(response.GetStatus()))
		require.Equal(t, 1, attempts)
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
		defer cancelSearch()
		cancel = cancelSearch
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
		node := newReadTestProxy()
		request := &milvuspb.HybridSearchRequest{DbName: t.Name(), CollectionName: "collection"}
		t.Cleanup(func() { metrics.CleanupProxyDBMetrics(paramtable.GetNodeID(), request.GetDbName()) })
		reporter := &queryUsageReporter{}
		oldReporter := extension.RequestUsageReporter()
		extension.SetRequestUsageReporter(reporter)
		t.Cleanup(func() { extension.SetRequestUsageReporter(oldReporter) })
		var execErr error
		mockey.Mock((*publicReadTestClient).HybridSearch).To(func(_ *publicReadTestClient, _ context.Context, req *queryclient.HybridSearchRequest) (*queryclient.SearchResponse, error) {
			require.True(t, req.Options.CollectReadUsage)
			return &queryclient.SearchResponse{Results: &milvuspb.SearchResults{Status: merr.Status(execErr)}, Meta: queryclient.ExecutionMeta{Usage: querymeter.ReadBytes{Queried: 126, Returned: 8}}}, execErr
		}).Build()

		response, err := node.HybridSearch(t.Context(), request)
		require.NoError(t, err)
		require.True(t, merr.Ok(response.GetStatus()))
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

func TestSearchUsageCanceledBeforeReporting(t *testing.T) {
	paramtable.Init()
	for _, op := range []string{hookutil.OpTypeSearch, hookutil.OpTypeHybridSearch} {
		for _, canceler := range []string{"client", "operator"} {
			t.Run(op+"/"+canceler, func(t *testing.T) {
				mockey.PatchConvey("cancellation before reporting emits no usage", t, func() {
					node := newReadTestProxy()
					node.requests = newTestRequests()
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
					var operatorCanceled bool
					finish := func() (*queryclient.SearchResponse, error) {
						if canceler == "operator" {
							canceled, _ := node.cancelRequests(ctx, []string{testReqID(1)}, "", "root", "late cancel")
							operatorCanceled = len(canceled) == 1
						} else {
							cancel()
						}
						return &queryclient.SearchResponse{Results: result, Meta: queryclient.ExecutionMeta{Usage: querymeter.ReadBytes{Returned: 8}}}, nil
					}
					mockey.Mock((*publicReadTestClient).Search).To(func(_ *publicReadTestClient, _ context.Context, _ *queryclient.SearchRequest) (*queryclient.SearchResponse, error) {
						return finish()
					}).Build()
					mockey.Mock((*publicReadTestClient).HybridSearch).To(func(_ *publicReadTestClient, _ context.Context, _ *queryclient.HybridSearchRequest) (*queryclient.SearchResponse, error) {
						return finish()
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
	reportMutationUsage(ctx, merr.Success(), reporter, op, db, map[string]any{}, usage)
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

	reportMutationUsage(ctx, merr.Status(merr.ErrServiceUnavailable), reporter, op, db, map[string]any{}, usage)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	reportMutationUsage(canceled, merr.Success(), reporter, op, db, map[string]any{}, usage)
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

func captureScannedBytes(t *testing.T, label, db, collection string) func(int) {
	id := paramtable.GetStringNodeID()
	remote := metrics.ProxyScannedRemoteMB.WithLabelValues(id, label, db, collection)
	total := metrics.ProxyScannedTotalMB.WithLabelValues(id, label, db, collection)
	beforeRemote, beforeTotal := testutil.ToFloat64(remote), testutil.ToFloat64(total)
	return func(bytes int) {
		t.Helper()
		require.Equal(t, float64(bytes), (testutil.ToFloat64(remote)-beforeRemote)*(1<<20))
		require.Equal(t, float64(4*bytes), (testutil.ToFloat64(total)-beforeTotal)*(1<<20))
	}
}

func TestHybridSearchScannedBytes(t *testing.T) {
	node := newReadTestProxy()
	previous := extension.RequestUsageReporter()
	defer extension.SetRequestUsageReporter(previous)
	old := Params.QueryNodeCfg.StorageUsageTrackingEnabled.SwapTempValue("true")
	defer Params.QueryNodeCfg.StorageUsageTrackingEnabled.SwapTempValue(old)
	defer mockey.Mock((*publicReadTestClient).HybridSearch).To(func(_ context.Context, req *queryclient.HybridSearchRequest) (*queryclient.SearchResponse, error) {
		out := &queryclient.SearchResponse{Results: &milvuspb.SearchResults{Status: merr.Success()}}
		require.NotNil(t, req.Options.OnSearchPass)
		for _, n := range []int64{1, 2} {
			out.Meta.StorageCost = segcore.StorageCost{ScannedRemoteBytes: n, ScannedTotalBytes: 4 * n}
			req.Options.OnSearchPass(out.Results, 0, out.Meta.StorageCost, false)
		}
		return out, nil
	}).Build().UnPatch()
	for _, metered := range []bool{false, true} {
		extension.SetRequestUsageReporter(nil)
		if metered {
			extension.SetRequestUsageReporter(&queryUsageReporter{})
		}
		req := retryHybridRequest(t)
		check := captureScannedBytes(t, metrics.HybridSearchLabel, req.DbName, req.CollectionName)
		out, err := node.HybridSearch(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, "8", out.Status.ExtraInfo["scanned_total_bytes"])
		check(3)
	}
}
