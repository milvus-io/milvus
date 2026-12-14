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
	"math"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/reqregistry"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/queryclient/frontend"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type publicReadTestClient struct{ queryclient.ViewQueryClient }

func (*publicReadTestClient) Search(context.Context, *queryclient.SearchRequest) (*queryclient.SearchResponse, error) {
	panic("use mockey")
}

func (*publicReadTestClient) HybridSearch(context.Context, *queryclient.HybridSearchRequest) (*queryclient.SearchResponse, error) {
	panic("use mockey")
}

func (*publicReadTestClient) Query(context.Context, *queryclient.QueryRequest) (*queryclient.QueryResponse, error) {
	panic("use mockey")
}

func newReadTestProxy() *Proxy {
	node := &Proxy{viewQueryClient: &publicReadTestClient{}}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	return node
}

func TestDirectAdmissionTracksOnlyLocalSaturation(t *testing.T) {
	node := newReadTestProxy()
	wait := metrics.ProxyWaitForSearchResultLatency.WithLabelValues(paramtable.GetStringNodeID(), metrics.SearchLabel)
	before := proxyHistogramSampleCount(t, wait)
	node.requests = newTestRequests()
	capacity := mockey.Mock((*Proxy).readCapacity).Return(int64(1)).Build()
	defer capacity.UnPatch()
	entered := make(chan struct{})
	call := mockey.Mock((*publicReadTestClient).Search).To(func(_ *publicReadTestClient, ctx context.Context, _ *queryclient.SearchRequest) (*queryclient.SearchResponse, error) {
		close(entered)
		<-ctx.Done()
		return nil, context.Cause(ctx)
	}).Build()
	defer call.UnPatch()
	finished := make(chan *commonpb.Status, 1)
	request := &milvuspb.SearchRequest{CollectionName: "coll"}
	go func() { r, _ := node.Search(t.Context(), request); finished <- r.Status }()
	<-entered
	require.True(t, node.IsDQLQueueFull())
	entries := node.listRunningRequests(reqregistry.Filter{})
	require.Len(t, entries, 1)
	ctx, rejected := scheduler.WithDQLAdmissionTracking(t.Context())
	r, err := node.Search(ctx, request)
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(r.Status), merr.ErrServiceTooManyRequests)
	require.True(t, rejected.Load())
	canceled, _ := node.cancelRequests(t.Context(), []string{testReqID(1)}, "", "root", "stop")
	require.Len(t, canceled, 1)
	require.ErrorIs(t, merr.Error(<-finished), merr.ErrRequestCanceled)
	require.False(t, node.IsDQLQueueFull())
	call.UnPatch()
	overload := mockey.Mock((*publicReadTestClient).Search).Return(nil, merr.WrapErrTooManyRequests(2)).Build()
	defer overload.UnPatch()
	ctx, rejected = scheduler.WithDQLAdmissionTracking(t.Context())
	r, err = node.Search(ctx, request)
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(r.Status), merr.ErrServiceTooManyRequests)
	require.False(t, rejected.Load())
	require.Equal(t, before, proxyHistogramSampleCount(t, wait))
}

func TestPublicReadMetrics(t *testing.T) {
	node, client := newDQLRetryProxy(t, "hot")
	vectors := metrics.ProxySearchVectors.WithLabelValues(paramtable.GetStringNodeID(), "db", "collection", extension.QueryResourceGroupFromContext(node.ctx))
	for _, tc := range []struct {
		name, label string
		nq          []int64
		want        float64
	}{
		{"search negative", metrics.SearchLabel, []int64{-1}, 0},
		{"hybrid negative", metrics.HybridSearchLabel, []int64{-1}, 0},
		{"hybrid mixed", metrics.HybridSearchLabel, []int64{-1, 2}, 0},
		{"hybrid overflow", metrics.HybridSearchLabel, []int64{math.MaxInt64, 1}, 0},
		{"hybrid double overflow", metrics.HybridSearchLabel, []int64{math.MaxInt64, math.MaxInt64, 3}, 0},
		{"search", metrics.SearchLabel, []int64{1}, 1},
		{"hybrid", metrics.HybridSearchLabel, []int64{1, 1}, 2},
		{"query", metrics.QueryLabel, nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := paramtable.GetStringNodeID()
			received := metrics.ProxyReceivedNQ.WithLabelValues(id, tc.label, "db", "collection")
			wait := metrics.ProxyWaitForSearchResultLatency.WithLabelValues(id, tc.label)
			before, samples := testutil.ToFloat64(received), proxyHistogramSampleCount(t, wait)
			wantVectors := testutil.ToFloat64(vectors)
			var status *commonpb.Status
			require.NotPanics(t, func() {
				switch tc.label {
				case metrics.SearchLabel:
					req := retrySearchRequest(t)
					req.Nq = tc.nq[0]
					out, err := node.Search(node.ctx, req)
					require.NoError(t, err)
					require.Equal(t, tc.nq[0], req.GetNq())
					status = out.GetStatus()
				case metrics.HybridSearchLabel:
					req := retryHybridRequest(t)
					req.Requests = nil
					for _, n := range tc.nq {
						sub := retrySearchRequest(t)
						sub.Nq = n
						req.Requests = append(req.Requests, sub)
					}
					original := proto.CloneOf(req)
					out, err := node.HybridSearch(node.ctx, req)
					require.NoError(t, err)
					require.True(t, proto.Equal(original, req))
					if tc.want > 0 {
						require.EqualValues(t, 1, out.GetResults().GetNumQueries())
					}
					status = out.GetStatus()
				case metrics.QueryLabel:
					out, err := node.Query(node.ctx, retryQueryRequest())
					require.NoError(t, err)
					status = out.GetStatus()
				}
			})
			if tc.want == 0 {
				require.ErrorIs(t, merr.Error(status), merr.ErrParameterInvalid)
			} else {
				require.NoError(t, merr.Error(status))
				samples++
				if tc.label != metrics.QueryLabel {
					wantVectors += tc.want
				}
			}
			require.Equal(t, wantVectors, testutil.ToFloat64(vectors))
			require.Equal(t, before+tc.want, testutil.ToFloat64(received))
			require.Equal(t, samples, proxyHistogramSampleCount(t, wait))
		})
	}
	t.Run("advanced Search counts each query once", func(t *testing.T) {
		req := retryHybridRequest(t)
		req.Requests = append(req.Requests, retrySearchRequest(t))
		before := testutil.ToFloat64(vectors)
		out, err := node.Search(node.ctx, frontend.ConvertHybridSearchToSearch(req))
		require.NoError(t, err)
		require.NoError(t, merr.Error(out.GetStatus()))
		require.Equal(t, before+1, testutil.ToFloat64(vectors))
	})
	t.Run("search by PK does not report a public query", func(t *testing.T) {
		wait := metrics.ProxyWaitForSearchResultLatency.WithLabelValues(paramtable.GetStringNodeID(), metrics.QueryLabel)
		samples, reads := proxyHistogramSampleCount(t, wait), client.server.queries.Load()
		req := retrySearchRequest(t)
		req.SearchInput = &milvuspb.SearchRequest_Ids{Ids: retryIDs(1)}
		out, err := node.Search(node.ctx, req)
		require.NoError(t, err)
		require.NoError(t, merr.Error(out.GetStatus()))
		require.Equal(t, reads+1, client.server.queries.Load())
		require.Equal(t, samples, proxyHistogramSampleCount(t, wait))
	})
}

func TestExplainSearchUsesLivePartitionKeyPolicy(t *testing.T) {
	node, client := newDQLRetryProxy(t, "hot")
	key, old := Params.ProxyCfg.MustUsePartitionKey.Key, Params.ProxyCfg.MustUsePartitionKey.GetValue()
	t.Cleanup(func() { require.NoError(t, Params.Save(key, old)) })
	req := retrySearchRequest(t)
	for _, value := range []string{"true", "false", "true"} {
		require.NoError(t, Params.Save(key, value))
		plans := client.server.plans.Load()
		searches, queries := client.server.searches.Load(), client.server.queries.Load()
		plan, explainErr := node.ExplainSearch(node.ctx, req)
		require.Equal(t, plans, client.server.plans.Load())
		result, err := node.Search(node.ctx, req)
		require.NoError(t, err)
		query, err := node.Query(node.ctx, retryQueryRequest())
		require.NoError(t, err)
		if value == "true" {
			require.Nil(t, plan)
			require.ErrorIs(t, explainErr, merr.ErrParameterInvalid)
			require.ErrorContains(t, explainErr, "mustUsePartitionKey")
			require.ErrorIs(t, merr.Error(result.GetStatus()), merr.ErrParameterInvalid)
			require.ErrorIs(t, merr.Error(query.GetStatus()), merr.ErrParameterInvalid)
			require.ErrorContains(t, merr.Error(query.GetStatus()), "mustUsePartitionKey")
		} else {
			require.NoError(t, explainErr)
			require.NotNil(t, plan)
			require.NoError(t, merr.Error(result.GetStatus()))
			require.NoError(t, merr.Error(query.GetStatus()))
			plans += 2
			searches++
			queries++
		}
		require.Equal(t, plans, client.server.plans.Load())
		require.Equal(t, searches, client.server.searches.Load())
		require.Equal(t, queries, client.server.queries.Load())
	}
}

func TestDirectReadSlowQueriesRetainEveryCompletion(t *testing.T) {
	node := newReadTestProxy()
	node.slowQueries = expirable.NewLRU[Timestamp, *metricsinfo.SlowQuery](20, nil, time.Minute)
	req := &milvuspb.SearchRequest{DbName: "catalog", CollectionName: "docs", Dsl: "id > 1"}
	hybrid := &milvuspb.HybridSearchRequest{CollectionName: "docs", DbName: "catalog", Requests: []*milvuspb.SearchRequest{req}}
	query := &milvuspb.QueryRequest{DbName: "catalog", CollectionName: "docs", Expr: "id > 1"}
	ops := []readOperation{
		{searchRequestInfo(req), metrics.SearchLabel, hookutil.OpTypeSearch, req},
		{hybridSearchRequestInfo(hybrid), metrics.HybridSearchLabel, hookutil.OpTypeHybridSearch, hybrid},
		{queryRequestInfo(query), metrics.QueryLabel, hookutil.OpTypeQuery, query},
	}
	meta := queryclient.ExecutionMeta{NumQueries: 1, FallbackSearchCount: 1, FallbackStillInsufficient: true, RecallSearchCount: 1}
	for _, op := range ops {
		node.observeRead(t.Context(), op, meta, time.Hour)
	}
	require.Len(t, node.slowQueries.Values(), len(ops))
}

func TestDirectReadRejectsUninitializedClientAndPreservesCancellation(t *testing.T) {
	node := newReadTestProxy()
	node.viewQueryClient = nil
	client, err := node.admitRead(t.Context())
	require.Nil(t, client)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Zero(t, node.publicReads.Load())
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(merr.ErrRequestCanceled)
	_, err = node.admitRead(ctx)
	require.ErrorIs(t, err, merr.ErrRequestCanceled)
	require.Zero(t, node.publicReads.Load())
}

func TestProxyBoundPartitions(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		t.Run(map[bool]string{false: "explicit", true: "key"}[keyed], func(t *testing.T) {
			coord := &MockMixCoordClientInterface{}
			cache, err := NewMetaCache(coord)
			require.NoError(t, err)
			node := &Proxy{}
			node.setMetaCache(cache)
			host := proxyQueryDependencies{node}
			req := retryQueryRequest()
			req.CollectionName = "alias"
			req.PartitionNames = []string{"part_0"}
			if keyed {
				req.PartitionNames = nil
				req.Expr = "tenant == 1"
			}
			schema, err := newSchemaInfo(&schemapb.CollectionSchema{Name: "original", Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "tenant", DataType: schemapb.DataType_Int64, IsPartitionKey: keyed},
				{FieldID: 102, Name: "vector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}}},
			}})
			require.NoError(t, err)
			id := int64(100)
			defer mockey.Mock((*MetaCache).GetCollectionInfo).To(func(context.Context, string, string, int64) (*collectionInfo, error) {
				return &collectionInfo{CollID: id, DBName: "db", Schema: schema}, nil
			}).Build().UnPatch()
			meta, err := host.GetCollectionMeta(t.Context(), req.DbName, req.CollectionName, 0)
			require.NoError(t, err)
			id = 200
			defer mockey.Mock((*MockMixCoordClientInterface).ShowPartitions).To(func(_ context.Context, in *milvuspb.ShowPartitionsRequest, _ ...grpc.CallOption) (*milvuspb.ShowPartitionsResponse, error) {
				require.EqualValues(t, 100, in.CollectionID)
				require.Empty(t, in.CollectionName)
				require.Equal(t, "db", in.DbName)
				return &milvuspb.ShowPartitionsResponse{Status: merr.Success(), PartitionNames: []string{"part_0"}, PartitionIDs: []int64{11}, CreatedTimestamps: []uint64{1}, CreatedUtcTimestamps: []uint64{1}}, nil
			}).Build().UnPatch()
			plan, err := frontend.BindQuery(t.Context(), &queryclient.QueryRequest{Req: req}, meta, host, queryclient.CurrentRuntimeConfig(), 1, 1, nil, false, nil, nil)
			require.NoError(t, err)
			require.Equal(t, []int64{11}, plan.PartitionIDs)
			search := retrySearchRequest(t)
			search.CollectionName, search.PartitionNames, search.Dsl = req.CollectionName, req.PartitionNames, req.Expr
			hybrid := retryHybridRequest(t)
			hybrid.CollectionName, hybrid.PartitionNames = req.CollectionName, req.PartitionNames
			hybrid.Requests = []*milvuspb.SearchRequest{search, search}
			for _, h := range []*milvuspb.HybridSearchRequest{nil, hybrid} {
				sp, err := frontend.CompileSearch(t.Context(), search, h, frontend.SearchConfig{Meta: meta, Metadata: host, Runtime: queryclient.CurrentRuntimeConfig(), Timestamp: 1})
				require.NoError(t, err)
				require.Equal(t, []int64{11}, sp.PartitionIDs)
				for _, sub := range sp.SubReqs {
					require.Equal(t, []int64{11}, sub.PartitionIDs)
				}
			}
		})
	}
}

type readPhaseRecorder struct{ events []string }

func (r *readPhaseRecorder) BeginAttempt() func() {
	r.events = append(r.events, "begin")
	return func() { r.events = append(r.events, "finish") }
}
func (r *readPhaseRecorder) SetRequestPhase(phase string) { r.events = append(r.events, phase) }

func TestPublicReadExecutionPhase(t *testing.T) {
	node, client := newDQLRetryProxy(t, "hot")
	rec := &readPhaseRecorder{}
	ctx := extension.WithDQLObserver(node.ctx, rec)
	attempt := []string{"begin", "execute", "finish"}
	node.publicReads.Inc()
	r, err := node.Search(ctx, retrySearchRequest(t))
	node.publicReads.Dec()
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(r.Status), merr.ErrServiceTooManyRequests)
	require.Empty(t, rec.events)
	req := retrySearchRequest(t)
	req.SearchInput = &milvuspb.SearchRequest_Ids{Ids: retryIDs(1)}
	req.OutputFields = []string{"vector"}
	r, err = node.Search(ctx, req)
	require.NoError(t, err)
	require.NoError(t, merr.Error(r.Status))
	require.EqualValues(t, 2, client.server.queries.Load())
	require.Equal(t, attempt, rec.events)
	rec.events = nil
	r, err = node.HybridSearch(ctx, retryHybridRequest(t))
	require.NoError(t, err)
	require.NoError(t, merr.Error(r.Status))
	require.Equal(t, attempt, rec.events)
	rec.events = nil
	for _, label := range []string{metrics.UpsertQueryLabel, metrics.DeleteQueryLabel} {
		_, err := client.Query(ctx, &queryclient.QueryRequest{Req: retryQueryRequest(), Options: queryclient.RequestOptions{QueryLabel: label}})
		require.NoError(t, err)
	}
	require.Empty(t, rec.events)
	mockRetryReadiness(t, 1, func(int) (*commonpb.Status, error) { return merr.Success(), nil })
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	var first context.Context
	var cancelDuringRead bool
	mockRetryQuery(t, client, func(ctx context.Context, _ *internalpb.RetrieveRequest) error {
		if first == nil {
			first = ctx
			return merr.ErrCollectionNotLoaded
		}
		extension.ObserveDQLPhase(first, "execute")
		if cancelDuringRead {
			cancel()
			return context.Canceled
		}
		return nil
	})
	q, err := node.Query(ctx, retryQueryRequest())
	require.NoError(t, err)
	require.NoError(t, merr.Error(q.Status))
	require.Equal(t, append(attempt, attempt...), rec.events)
	rec.events = nil
	cancelDuringRead = true
	q, err = node.Query(canceled, retryQueryRequest())
	require.NoError(t, err)
	require.EqualValues(t, merr.CanceledCode, q.Status.GetCode())
	require.Equal(t, attempt, rec.events)
}
