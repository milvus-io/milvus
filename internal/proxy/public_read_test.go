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
	"time"

	"github.com/bytedance/mockey"
	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/proxy/reqregistry"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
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
