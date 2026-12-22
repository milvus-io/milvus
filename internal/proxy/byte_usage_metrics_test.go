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
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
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

// Complete tasks at the queue boundary so the public RPCs still construct the
// requests, select the hook, set client cost and publish the final counters.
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
			node := &Proxy{
				viewQueryClient: struct{ queryclient.Client }{},
				sched:           &scheduler.TaskScheduler{DqQueue: &scheduler.DqTaskQueue{}},
			}
			node.UpdateStateCode(commonpb.StateCode_Healthy)
			db := t.Name()
			t.Cleanup(func() { metrics.CleanupProxyDBMetrics(paramtable.GetNodeID(), db) })

			var searchResult *milvuspb.SearchResults
			var queryResult *milvuspb.QueryResults
			var taskErr error
			var cancel context.CancelFunc
			enqueue := mockey.Mock((*scheduler.DqTaskQueue).Enqueue).To(func(_ *scheduler.DqTaskQueue, task taskmodel.Task) error {
				switch qt := task.(type) {
				case *queryTask:
					require.Equal(t, wantUsage, qt.GetCollectQueryReadUsage())
					queryResult = &milvuspb.QueryResults{Status: merr.Success()}
				case *searchTask:
					require.Equal(t, wantUsage, qt.GetCollectSearchReadUsage())
					meter := querymeter.SearchUsageFromContext(qt.TraceCtx())
					require.Equal(t, wantUsage, meter != nil)
					if meter != nil {
						require.NoError(t, meter.AddRead(&internalpb.QueryReadUsage{DataBytes: 40}))
					}
					searchResult = &milvuspb.SearchResults{
						Status:  merr.Success(),
						Results: &schemapb.SearchResultData{Scores: []float32{1, 2}},
					}
				default:
					t.Fatalf("unexpected task %T", task)
				}
				task.Notify(taskErr)
				if cancel != nil {
					cancel()
				}
				return nil
			}).Build()
			defer enqueue.UnPatch()
			query := mockey.Mock((*queryTask).Result).To(func(*queryTask) *milvuspb.QueryResults { return queryResult }).Build()
			defer query.UnPatch()
			sizes := mockey.Mock((*queryTask).UsageBytes).Return(querymeter.ReadBytes{Queried: 40, Returned: 8}).Build()
			defer sizes.UnPatch()
			search := mockey.Mock((*searchTask).Result).To(func(*searchTask) *milvuspb.SearchResults { return searchResult }).Build()
			defer search.UnPatch()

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
				DbName: db, CollectionName: "collection", QueryParams: []*commonpb.KeyValuePair{{Key: IteratorField, Value: "true"}},
			})
			require.NoError(t, err)
			check(hookutil.OpTypeQuery, page.GetStatus(), 1)
			req := &milvuspb.SearchRequest{DbName: db, CollectionName: "collection", Nq: 1}
			result, err := node.Search(t.Context(), req)
			require.NoError(t, err)
			check(hookutil.OpTypeSearch, result.GetStatus(), 2)
			hybrid, err := node.HybridSearch(t.Context(), &milvuspb.HybridSearchRequest{DbName: db, CollectionName: "collection", Requests: []*milvuspb.SearchRequest{req}})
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
				checkByteUsageFallback(t, node, req, legacy, reporter)
			}
		})
	}
}

// A fallback completes two search tasks. The legacy hook sees both, but
// only the final result contributes returned bytes. Refreshing the config
// and installing a reporter between attempts must not redirect this RPC.
func checkByteUsageFallback(t *testing.T, node *Proxy, req *milvuspb.SearchRequest, legacy, reporter *queryUsageReporter) {
	t.Helper()
	limit := &Params.AutoIndexConfig.EnableResultLimitCheck
	old := limit.SwapTempValue("true")
	defer limit.SwapTempValue(old)
	reduce := mockey.Mock((*searchTask).IsTopkReduce).Return(true).Build()
	defer reduce.UnPatch()
	attempts := 0
	insufficient := mockey.Mock((*searchTask).ResultSizeInsufficient).To(func(*searchTask) bool {
		attempts++
		if attempts == 1 {
			Params.ProxyCfg.EnableByteUsageMetrics.SwapTempValue("false")
			extension.SetRequestUsageReporter(reporter)
			return true
		}
		return false
	}).Build()
	defer insufficient.UnPatch()
	before := len(legacy.reports)
	result, err := node.Search(t.Context(), req)
	require.NoError(t, err)
	require.NoError(t, merr.Error(result.GetStatus()))
	require.Equal(t, 2, attempts)
	require.Len(t, legacy.reports, before+2)
	require.Empty(t, reporter.reports)
	require.Equal(t, legacy.value, GetCostValue(result.GetStatus()))
	assertReadUsageBytes(t, hookutil.OpTypeSearch, req.GetDbName(), 40+80, 8+8)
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
			// The fixture replaces query rendering and the upsert append. Supply
			// the completed lookup and skip the insert append as well.
			lookup := &internalpb.QueryReadUsage{DataBytes: 61}
			env.client.server.retrieveResult.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: lookup}
			env.client.server.retrieveResult.AllRetrieveCount = 19
			read := mockey.Mock((*queryTask).ReadUsage).To(func(qt *queryTask) *internalpb.QueryReadUsage {
				if qt.GetCollectQueryReadUsage() {
					return lookup
				}
				return nil
			}).Build()
			defer read.UnPatch()
			insert := mockey.Mock((*insertTask).Execute).Return(nil).Build()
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
			node := &Proxy{viewQueryClient: struct{ queryclient.Client }{}}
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
