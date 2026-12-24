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
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/proxy/reqregistry"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// TestOperatorCancelWhileWaitingForAutoLoad covers the part of a DQL request
// where the retry loop asks the coordinator to load the collection after
// the first attempt reports it missing. The request must already be registered at
// that point, an operator cancel must end the wait, and the client must get
// ErrRequestCanceled rather than a plain context error.
func TestOperatorCancelWhileWaitingForAutoLoad(t *testing.T) {
	enableAutoLoad(t)
	oldRateCol := rateCol
	t.Cleanup(func() { rateCol = oldRateCol })
	search := mockey.Mock((*Proxy).search).Return(
		&milvuspb.SearchResults{Status: merr.Status(merr.ErrCollectionNotLoaded)}, false, false, false, nil).Build()
	hybrid := mockey.Mock((*Proxy).hybridSearch).Return(
		&milvuspb.SearchResults{Status: merr.Status(merr.ErrCollectionNotLoaded)}, false, false, nil).Build()
	query := mockey.Mock((*Proxy).executeQuery).Return(
		&milvuspb.QueryResults{Status: merr.Status(merr.ErrCollectionNotLoaded)}, querymeter.ReadBytes{}, nil).Build()
	t.Cleanup(func() {
		search.UnPatch()
		hybrid.UnPatch()
		query.UnPatch()
	})

	for _, tc := range []struct {
		name string
		typ  string
		call func(ctx context.Context, node *Proxy) (*commonpb.Status, error)
	}{
		{"search", reqregistry.TypeSearch, func(ctx context.Context, node *Proxy) (*commonpb.Status, error) {
			rsp, err := node.Search(ctx, &milvuspb.SearchRequest{DbName: "db", CollectionName: "collection", Nq: 1})
			return rsp.GetStatus(), err
		}},
		{"hybrid search", reqregistry.TypeHybridSearch, func(ctx context.Context, node *Proxy) (*commonpb.Status, error) {
			rsp, err := node.HybridSearch(ctx, &milvuspb.HybridSearchRequest{DbName: "db", CollectionName: "collection"})
			return rsp.GetStatus(), err
		}},
		{"query", reqregistry.TypeQuery, func(ctx context.Context, node *Proxy) (*commonpb.Status, error) {
			rsp, err := node.Query(ctx, &milvuspb.QueryRequest{DbName: "db", CollectionName: "collection", Expr: "id > 0"})
			return rsp.GetStatus(), err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			coord := mocks.NewMockMixCoordClient(t)
			waiting := make(chan struct{})
			coord.EXPECT().EnsureCollectionReady(mock.Anything, mock.Anything).RunAndReturn(
				func(ctx context.Context, _ *querypb.EnsureCollectionReadyRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
					close(waiting)
					<-ctx.Done()
					return nil, ctx.Err()
				}).Once()
			node := &Proxy{
				mixCoord:  coord,
				metaCache: mockSearchCollectionMeta(t, 100, []string{"v0"}),
				requests:  newTestRequests(),
			}
			node.UpdateStateCode(commonpb.StateCode_Healthy)
			require.NoError(t, node.initRateCollector())

			type outcome struct {
				status *commonpb.Status
				err    error
			}
			done := make(chan outcome, 1)
			go func() {
				status, err := tc.call(t.Context(), node)
				done <- outcome{status: status, err: err}
			}()
			awaitAutoLoadSchedulerResult(t, waiting)

			listed := node.listRunningRequests(reqregistry.Filter{})
			require.Len(t, listed, 1, "the request is listable while it waits for the load")
			require.Equal(t, tc.typ, listed[0].Type)

			canceled, notFound := node.cancelRequests(context.Background(), []string{listed[0].RequestID}, "", "root", "test")
			require.Len(t, canceled, 1)
			require.Empty(t, notFound)

			result := awaitAutoLoadSchedulerResult(t, done)
			require.NoError(t, result.err)
			require.Equal(t, merr.RequestCanceledCode, result.status.GetCode())
			require.Empty(t, node.listRunningRequests(reqregistry.Filter{}), "the entry is removed when the RPC returns")
		})
	}
}

// A completed child must not finish the parent's registry entry. Exercise
// public Search, including its registration and deferred response finalizer.
func TestExecuteDQLChildCompletionKeepsParentCancelable(t *testing.T) {
	enableAutoLoad(t)
	oldRateCol := rateCol
	t.Cleanup(func() { rateCol = oldRateCol })
	search := mockey.Mock((*Proxy).search).To(func(*Proxy, context.Context, *milvuspb.SearchRequest, requestUsage, bool, bool, bool) (*milvuspb.SearchResults, bool, bool, bool, error) {
		return &milvuspb.SearchResults{Status: merr.Status(merr.ErrCollectionNotLoaded)}, false, false, false, nil
	}).Build()
	t.Cleanup(func() { search.UnPatch() })
	p := NewExecuteDQLTestProxy(t, 1, 1)
	p.setMetaCache(&executeDQLTestCache{Cache: mockSearchCollectionMeta(t, 100, []string{"v0"})})
	require.NoError(t, p.initRateCollector())
	coord := mocks.NewMockMixCoordClient(t)
	p.mixCoord = coord
	coord.EXPECT().EnsureCollectionReady(mock.Anything, mock.Anything).
		Return(merr.Status(merr.ErrParameterInvalid), nil).Once()
	waiting := make(chan struct{})
	stopped := make(chan error, 1)
	coord.EXPECT().EnsureCollectionReady(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, _ *querypb.EnsureCollectionReadyRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
			close(waiting)
			<-ctx.Done()
			stopped <- context.Cause(ctx)
			return nil, ctx.Err()
		}).Once()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	prepare := func(context.Context) (*milvuspb.SearchRequest, error) {
		return &milvuspb.SearchRequest{DbName: "db", CollectionName: "collection", Nq: 1}, nil
	}
	go func() {
		results, err := p.RunExecuteDQL(ctx, ExecuteDQLOptions{MaxConcurrency: 1},
			[]ExecuteDQLPrepare{prepare, prepare, prepare}, p.Search)
		if len(results) != 0 {
			t.Error("operator cancellation returned completed child results")
		}
		done <- err
	}()
	awaitAutoLoadSchedulerResult(t, waiting)
	listed, err := p.ListLocalRunningRequests(ctx, &milvuspb.ListRunningRequestsRequest{})
	require.NoError(t, err)
	require.Len(t, listed.GetRequests(), 1, "children share the batch's registration")
	batch := listed.Requests[0]
	require.Equal(t, reqregistry.TypeExecuteDQL, batch.GetType())
	require.True(t, batch.GetCancellable())
	canceled, err := p.CancelLocalRequests(ctx, &milvuspb.CancelRequestsRequest{RequestIds: []string{batch.GetRequestId()}})
	require.NoError(t, err)
	require.Len(t, canceled.GetCanceled(), 1, "the first child's completion did not finish the parent")
	require.ErrorIs(t, awaitAutoLoadSchedulerResult(t, done), merr.ErrRequestCanceled)
	require.ErrorIs(t, awaitAutoLoadSchedulerResult(t, stopped), merr.ErrRequestCanceled)
	require.NoError(t, ctx.Err())
	listed, err = p.ListLocalRunningRequests(ctx, &milvuspb.ListRunningRequestsRequest{})
	require.NoError(t, err)
	require.Empty(t, listed.GetRequests())
}
