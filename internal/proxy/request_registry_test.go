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
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/proxy/reqregistry"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/crypto"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func kv(key, value string) *commonpb.KeyValuePair {
	return &commonpb.KeyValuePair{Key: key, Value: value}
}

// A search that does not declare nq is counted by what it carries, both for the
// registry and for the rate limiter.
func TestSearchRequestNq(t *testing.T) {
	placeholder := func(rows int) *milvuspb.SearchRequest_PlaceholderGroup {
		values := make([][]byte, rows)
		for i := range values {
			values[i] = []byte{0, 0, 0, 0}
		}
		blob, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{
			{Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: values},
		}})
		require.NoError(t, err)
		return &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: blob}
	}
	intIDs := &milvuspb.SearchRequest_Ids{Ids: &schemapb.IDs{
		IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}}},
	}}

	assert.Equal(t, int64(0), searchRequestNq(&milvuspb.SearchRequest{}))
	assert.Equal(t, int64(3), searchRequestNq(&milvuspb.SearchRequest{SearchInput: placeholder(3)}))
	assert.Equal(t, int64(4), searchRequestNq(&milvuspb.SearchRequest{SearchInput: intIDs}))
	// a declared nq is taken as it is; the search task checks it
	assert.Equal(t, int64(7), searchRequestNq(&milvuspb.SearchRequest{Nq: 7, SearchInput: placeholder(3)}))
	// a malformed group is the search task's to refuse
	assert.Equal(t, int64(0), searchRequestNq(&milvuspb.SearchRequest{
		SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: []byte{0xff}},
	}))

	hybrid := &milvuspb.HybridSearchRequest{Requests: []*milvuspb.SearchRequest{
		{SearchInput: placeholder(2)},
		{Nq: 5, SearchInput: placeholder(5)},
	}}
	assert.Equal(t, int64(7), hybridSearchRequestNq(hybrid))

	assert.Equal(t, int64(3), searchRequestInfo(&milvuspb.SearchRequest{SearchInput: placeholder(3)}).NQ)
	assert.Equal(t, int64(4), searchRequestInfo(&milvuspb.SearchRequest{SearchInput: intIDs}).NQ)
	assert.Equal(t, int64(7), hybridSearchRequestInfo(hybrid).NQ)

	// The limiter skips a request that costs 0 tokens, so these have to cost
	// their rows.
	cache := NewMockCache(t)
	cache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{DBID: 100}, nil)
	cache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(int64(1), nil)
	_, _, rt, tokens, err := GetRequestInfo(context.Background(), cache, &milvuspb.SearchRequest{
		DbName: "db", CollectionName: "c", SearchInput: placeholder(3),
	})
	require.NoError(t, err)
	assert.Equal(t, internalpb.RateType_DQLSearch, rt)
	assert.Equal(t, 3, tokens)
	_, _, rt, tokens, err = GetRequestInfo(context.Background(), cache, &milvuspb.HybridSearchRequest{
		DbName: "db", CollectionName: "c", Requests: hybrid.GetRequests(),
	})
	require.NoError(t, err)
	assert.Equal(t, internalpb.RateType_DQLSearch, rt)
	assert.Equal(t, 7, tokens)
}

func TestRequestInfoExtraction(t *testing.T) {
	t.Run("search", func(t *testing.T) {
		info := searchRequestInfo(&milvuspb.SearchRequest{
			DbName: "db", CollectionName: "c", Nq: 7, Dsl: "a > 1",
			SearchParams: []*commonpb.KeyValuePair{kv("metric_type", "L2"), kv("topk", "10")},
		})
		assert.Equal(t, reqregistry.TypeSearch, info.Type)
		assert.Equal(t, "db", info.DBName)
		assert.Equal(t, "c", info.CollectionName)
		assert.Equal(t, int64(7), info.NQ)
		assert.Equal(t, int64(10), info.TopK)
		assert.Equal(t, "a > 1", info.Expr)

		// limit is accepted as an alias of topk; a malformed value yields 0
		assert.Equal(t, int64(5), searchRequestInfo(&milvuspb.SearchRequest{SearchParams: []*commonpb.KeyValuePair{kv("limit", "5")}}).TopK)
		assert.Equal(t, int64(0), searchRequestInfo(&milvuspb.SearchRequest{SearchParams: []*commonpb.KeyValuePair{kv("topk", "ten")}}).TopK)
	})

	t.Run("hybrid search", func(t *testing.T) {
		info := hybridSearchRequestInfo(&milvuspb.HybridSearchRequest{
			DbName: "db", CollectionName: "c",
			Requests: []*milvuspb.SearchRequest{
				{Nq: 2, Dsl: "x", SearchParams: []*commonpb.KeyValuePair{kv("topk", "20")}},
				{Nq: 3, Dsl: "y", SearchParams: []*commonpb.KeyValuePair{kv("topk", "30")}},
			},
			RankParams: []*commonpb.KeyValuePair{kv("limit", "15")},
		})
		assert.Equal(t, reqregistry.TypeHybridSearch, info.Type)
		assert.Equal(t, int64(5), info.NQ, "nq is summed over the sub-requests")
		assert.Equal(t, int64(15), info.TopK, "the final limit wins over the sub-request topk")
		assert.Equal(t, "x", info.Expr)

		// without a rank limit the largest sub-request topk is reported
		assert.Equal(t, int64(30), hybridSearchRequestInfo(&milvuspb.HybridSearchRequest{
			Requests: []*milvuspb.SearchRequest{
				{SearchParams: []*commonpb.KeyValuePair{kv("topk", "20")}},
				{SearchParams: []*commonpb.KeyValuePair{kv("topk", "30")}},
			},
		}).TopK)
	})

	t.Run("query", func(t *testing.T) {
		info := queryRequestInfo(&milvuspb.QueryRequest{
			DbName: "db", CollectionName: "c", Expr: "id in [1,2]",
			QueryParams: []*commonpb.KeyValuePair{kv("limit", "100")},
		})
		assert.Equal(t, reqregistry.TypeQuery, info.Type)
		assert.Equal(t, int64(0), info.NQ)
		assert.Equal(t, int64(100), info.TopK)
		assert.Equal(t, "id in [1,2]", info.Expr)
	})
}

func TestClientAddrFromContext(t *testing.T) {
	assert.Equal(t, "", clientAddrFromContext(context.Background()))
	addr := &net.TCPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 12345}
	ctx := peer.NewContext(context.Background(), &peer.Peer{Addr: addr})
	assert.Equal(t, "10.0.0.1:12345", clientAddrFromContext(ctx))
}

func TestStatusIfCanceled(t *testing.T) {
	ok := merr.Success()
	assert.Same(t, ok, statusIfCanceled(context.Background(), ok), "a live ctx leaves the status alone")

	// a client-side cancellation is not an operator cancel
	clientCtx, clientCancel := context.WithCancel(context.Background())
	clientCancel()
	timeout := merr.Status(context.Canceled)
	assert.Same(t, timeout, statusIfCanceled(clientCtx, timeout))

	// an operator cancel replaces whatever status the inner layers produced
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(merr.WrapErrRequestCanceled("root", "heavy"))
	status := statusIfCanceled(ctx, merr.Status(context.Canceled))
	assert.ErrorIs(t, merr.Error(status), merr.ErrRequestCanceled)
	assert.False(t, status.GetRetriable())
}

// finishRequest is the last step of Search, HybridSearch and Query. A cancel
// reported to the operator as canceled must reach the client as
// ErrRequestCanceled even when the request already has a result, and a cancel
// that comes after must be reported as not found and leave the result alone.
func TestFinishRequest(t *testing.T) {
	t.Run("canceled after the result was computed", func(t *testing.T) {
		node := &Proxy{requests: newTestRequests()}
		ctx, entry := node.registerRequest(context.Background(), queryRequestInfo(&milvuspb.QueryRequest{CollectionName: "c"}))
		defer node.unregisterRequest(entry)

		canceled, notFound := node.cancelRequests(context.Background(), []string{entry.RequestID()}, "", "root", "late")
		require.Len(t, canceled, 1)
		require.Empty(t, notFound)

		status := finishRequest(ctx, entry, merr.Success())
		assert.ErrorIs(t, merr.Error(status), merr.ErrRequestCanceled)
	})

	t.Run("cancel after the answer is fixed", func(t *testing.T) {
		node := &Proxy{requests: newTestRequests()}
		ctx, entry := node.registerRequest(context.Background(), queryRequestInfo(&milvuspb.QueryRequest{CollectionName: "c"}))
		defer node.unregisterRequest(entry)

		ok := merr.Success()
		require.Same(t, ok, finishRequest(ctx, entry, ok))

		canceled, notFound := node.cancelRequests(context.Background(), []string{entry.RequestID()}, "", "root", "late")
		assert.Empty(t, canceled)
		assert.Equal(t, []string{entry.RequestID()}, notFound)
		assert.Same(t, ok, statusIfCanceled(ctx, ok), "the answer does not change after finishRequest")
		assert.Empty(t, node.listRunningRequests(reqregistry.Filter{}))
	})

	t.Run("unregistered request", func(t *testing.T) {
		ok := merr.Success()
		assert.Same(t, ok, finishRequest(context.Background(), nil, ok))
	})
}

func TestRegisterAndCancelRequestOnProxy(t *testing.T) {
	node := &Proxy{requests: newTestRequests()}

	parent := peer.NewContext(context.Background(), &peer.Peer{Addr: &net.TCPAddr{IP: net.IPv4(10, 0, 0, 2), Port: 1}})
	ctx, entry := node.registerRequest(parent, searchRequestInfo(&milvuspb.SearchRequest{DbName: "db", CollectionName: "c", Nq: 1}))
	require.NotNil(t, entry)
	assert.Same(t, entry, reqregistry.FromContext(ctx))
	assert.Equal(t, testReqID(1), entry.RequestID())

	listed := node.listRunningRequests(reqregistry.Filter{DBName: "db"})
	require.Len(t, listed, 1)
	assert.Equal(t, testReqID(1), listed[0].RequestID)
	assert.Equal(t, "10.0.0.2:1", listed[0].ClientAddr)
	assert.Equal(t, reqregistry.StateQueued, listed[0].State)
	assert.Empty(t, node.listRunningRequests(reqregistry.Filter{DBName: "other"}))

	entry.MarkRunning(30 * time.Millisecond)
	running := node.listRunningRequests(reqregistry.Filter{DBName: "db"})
	require.Len(t, running, 1)
	require.Equal(t, int64(30), toRunningRequestInfo(running[0]).GetQueuedMs())

	canceled, notFound := node.cancelRequests(context.Background(), []string{testReqID(1), testReqID(2)}, "", "root", "test")
	require.Len(t, canceled, 1)
	assert.Equal(t, []string{testReqID(2)}, notFound)
	assert.Equal(t, testReqID(1), canceled[0].RequestID)
	assert.ErrorIs(t, reqregistry.CancelCause(ctx), merr.ErrRequestCanceled)
	assert.True(t, canceled[0].ElapsedMS >= 0)
	require.Equal(t, int64(30), toRunningRequestInfo(canceled[0]).GetQueuedMs())

	node.unregisterRequest(entry)
	assert.Empty(t, node.listRunningRequests(reqregistry.Filter{}))
	// unregister is nil-safe for the unregistered path
	node.unregisterRequest(nil)
}

func TestRegisterRequestIsBestEffort(t *testing.T) {
	t.Run("no registry", func(t *testing.T) {
		node := &Proxy{}
		ctx, entry := node.registerRequest(context.Background(), reqregistry.Info{})
		assert.Nil(t, entry)
		assert.Nil(t, reqregistry.FromContext(ctx))
		canceled, notFound := node.cancelRequests(context.Background(), []string{testReqID(1)}, "", "root", "")
		assert.Empty(t, canceled)
		assert.Equal(t, []string{testReqID(1)}, notFound)
		assert.Nil(t, node.listRunningRequests(reqregistry.Filter{}))
	})

	t.Run("registration needs no coordinator", func(t *testing.T) {
		// The id comes from the proxy itself, so a proxy whose meta cache
		// (and with it the coordinator's id allocator) is unavailable still
		// registers every request and can cancel it.
		node := &Proxy{requests: newTestRequests()}
		ctx, entry := node.registerRequest(context.Background(), reqregistry.Info{})
		require.NotNil(t, entry)
		defer node.unregisterRequest(entry)
		assert.Equal(t, testReqID(1), entry.RequestID())
		assert.Nil(t, ctx.Err())
		assert.Equal(t, 1, node.requests.Len())
	})
}

func TestUnregisterReleasesContextWithoutOperatorCause(t *testing.T) {
	node := &Proxy{requests: newTestRequests()}

	ctx, entry := node.registerRequest(context.Background(), reqregistry.Info{})
	node.unregisterRequest(entry)
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("unregister must release the derived ctx")
	}
	assert.Nil(t, reqregistry.CancelCause(ctx))
}

// TestCancelCountsOnlyWhatItActuallyCanceled locks the counter to the number
// of requests that were really stopped, not to the number of ids asked for or
// to the number of API calls: an operator reading it must not be misled by a
// cancel that found nothing, or by one that named several ids at once.
func TestCancelCountsOnlyWhatItActuallyCanceled(t *testing.T) {
	paramtable.Init()
	nodeID := strconv.FormatInt(paramtable.GetNodeID(), 10)
	counter := metrics.ProxyRequestCanceledTotal.WithLabelValues(nodeID, reqregistry.TypeSearch)
	before := testutil.ToFloat64(counter)

	node := &Proxy{requests: newTestRequests()}

	_, e1 := node.registerRequest(context.Background(), searchRequestInfo(&milvuspb.SearchRequest{DbName: "db", CollectionName: "c"}))
	_, e2 := node.registerRequest(context.Background(), searchRequestInfo(&milvuspb.SearchRequest{DbName: "db", CollectionName: "c"}))
	defer node.unregisterRequest(e1)
	defer node.unregisterRequest(e2)

	// Duplicate IDs in one call must not create another counter increment
	// or target-side audit. Unknown IDs are reported once as well.
	logs := captureProxyLogs(t)
	canceled, notFound := node.cancelRequests(context.Background(), []string{testReqID(1), testReqID(1), testReqID(2), testReqID(99), testReqID(99)}, "", "root", "test")
	require.Len(t, canceled, 2)
	assert.Equal(t, []string{testReqID(99)}, notFound)
	assert.Equal(t, float64(2), testutil.ToFloat64(counter)-before)
	assert.Equal(t, 2, strings.Count(logs.String(), "request canceled by operator"))

	// canceling the same requests again, before they have left, still
	// returns them, now in state Canceling, but counts nothing
	canceled, notFound = node.cancelRequests(context.Background(), []string{testReqID(1), testReqID(2)}, "", "root", "test")
	require.Len(t, canceled, 2)
	assert.Empty(t, notFound)
	for _, info := range canceled {
		assert.Equal(t, reqregistry.StateCanceling, info.State)
	}
	assert.Equal(t, float64(2), testutil.ToFloat64(counter)-before)
	assert.Equal(t, 2, strings.Count(logs.String(), "request canceled by operator"))

	// and the list shows them as canceling until they leave
	for _, info := range node.listRunningRequests(reqregistry.Filter{}) {
		assert.Equal(t, reqregistry.StateCanceling, info.State)
	}
}

func TestListLocalRunningRequests(t *testing.T) {
	node := &Proxy{requests: newTestRequests()}
	node.UpdateStateCode(commonpb.StateCode_Healthy)

	_, e1 := node.registerRequest(context.Background(), searchRequestInfo(&milvuspb.SearchRequest{
		DbName: "db1", CollectionName: "c1", Nq: 3,
		SearchParams: []*commonpb.KeyValuePair{kv("topk", "10")},
	}))
	_, e2 := node.registerRequest(context.Background(), queryRequestInfo(&milvuspb.QueryRequest{
		DbName: "db2", CollectionName: "c2", Expr: "id > 0",
	}))
	defer node.unregisterRequest(e1)
	defer node.unregisterRequest(e2)

	resp, err := node.ListLocalRunningRequests(context.Background(), &milvuspb.ListRunningRequestsRequest{})
	require.NoError(t, err)
	require.True(t, merr.Ok(resp.GetStatus()))
	require.Len(t, resp.GetRequests(), 2)
	byID := lo.KeyBy(resp.GetRequests(), func(r *milvuspb.RunningRequestInfo) string { return r.GetRequestId() })
	assert.Equal(t, reqregistry.TypeSearch, byID[testReqID(1)].GetType())
	assert.Equal(t, "db1", byID[testReqID(1)].GetDbName())
	assert.Equal(t, int64(3), byID[testReqID(1)].GetNq())
	assert.Equal(t, int64(10), byID[testReqID(1)].GetTopk())
	assert.True(t, byID[testReqID(1)].GetCancellable())
	assert.NotZero(t, byID[testReqID(1)].GetStartTimeMs())
	assert.Equal(t, reqregistry.TypeQuery, byID[testReqID(2)].GetType())
	assert.Equal(t, "id > 0", byID[testReqID(2)].GetExpr())

	// the filters are applied on this proxy, not by the caller
	resp, err = node.ListLocalRunningRequests(context.Background(), &milvuspb.ListRunningRequestsRequest{DbName: "db2"})
	require.NoError(t, err)
	require.Len(t, resp.GetRequests(), 1)
	assert.Equal(t, testReqID(2), resp.GetRequests()[0].GetRequestId())

	resp, err = node.ListLocalRunningRequests(context.Background(), &milvuspb.ListRunningRequestsRequest{MinElapsedMs: 1 << 40})
	require.NoError(t, err)
	assert.Empty(t, resp.GetRequests())

	// the largest threshold the field can carry excludes every request
	resp, err = node.ListLocalRunningRequests(context.Background(), &milvuspb.ListRunningRequestsRequest{MinElapsedMs: math.MaxInt64})
	require.NoError(t, err)
	require.True(t, merr.Ok(resp.GetStatus()))
	assert.Empty(t, resp.GetRequests())
}

func TestCancelLocalRequests(t *testing.T) {
	node := &Proxy{requests: newTestRequests()}
	node.UpdateStateCode(commonpb.StateCode_Healthy)

	ctx, entry := node.registerRequest(context.Background(), searchRequestInfo(&milvuspb.SearchRequest{DbName: "db", CollectionName: "c"}))
	defer node.unregisterRequest(entry)

	resp, err := node.CancelLocalRequests(context.Background(), &milvuspb.CancelRequestsRequest{
		// a repeated id does not repeat its row in the answer
		RequestIds: []string{testReqID(1), testReqID(2), testReqID(1), testReqID(2)},
		Reason:     "too heavy",
	})
	require.NoError(t, err)
	require.True(t, merr.Ok(resp.GetStatus()))
	require.Len(t, resp.GetCanceled(), 1)
	assert.Equal(t, testReqID(1), resp.GetCanceled()[0].GetRequestId())
	// an id this proxy does not hold is reported back; only the coordinator,
	// which sees every proxy, can call it not found for the cluster
	assert.Equal(t, []string{testReqID(2)}, resp.GetNotFound())

	cause := reqregistry.CancelCause(ctx)
	require.ErrorIs(t, cause, merr.ErrRequestCanceled)
	assert.Contains(t, cause.Error(), "too heavy")
	// this proxy did not authenticate the operator, so it names none
	assert.NotContains(t, cause.Error(), "operator")
}

func TestPublicRunningRequestHandlersDelegateToCoordinator(t *testing.T) {
	node := &Proxy{requests: newTestRequests()}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	mixc := mocks.NewMockMixCoordClient(t)
	node.mixCoord = mixc

	mixc.EXPECT().ListRunningRequests(mock.Anything, mock.MatchedBy(func(req *milvuspb.ListRunningRequestsRequest) bool {
		return req.GetBase().GetMsgType() == commonpb.MsgType_ListRunningRequests
	})).Return(&milvuspb.ListRunningRequestsResponse{
		Status:   merr.Success(),
		Requests: []*milvuspb.RunningRequestInfo{{RequestId: "999-to03zu-5", ProxyId: 999}},
	}, nil)
	listResp, err := node.ListRunningRequests(context.Background(), &milvuspb.ListRunningRequestsRequest{})
	require.NoError(t, err)
	require.Len(t, listResp.GetRequests(), 1)
	// the answer is the cluster's, not this proxy's registry
	assert.Equal(t, int64(999), listResp.GetRequests()[0].GetProxyId())

	// the cluster's answer: 5 stopped by this call, 8 was already Canceling
	// from an earlier call and is only echoed back
	logs := captureProxyLogs(t)
	mixc.EXPECT().CancelRequests(mock.Anything, mock.MatchedBy(func(req *milvuspb.CancelRequestsRequest) bool {
		return req.GetBase().GetMsgType() == commonpb.MsgType_CancelRequests
	})).Return(&milvuspb.CancelRequestsResponse{
		Status: merr.Success(),
		Canceled: []*milvuspb.RunningRequestInfo{
			{
				RequestId: "999-to03zu-5", ProxyId: 999, ElapsedMs: 42, State: reqregistry.StateRunning,
				User: "search_owner", DbName: "test_db", CollectionName: "test_collection",
			},
			{RequestId: "999-to03zu-8", ProxyId: 999, State: reqregistry.StateCanceling},
		},
		NotFound:     []string{"999-to03zu-6"},
		Undetermined: []string{"999-to03zu-7"},
	}, nil)
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		util.HeaderAuthorize, crypto.Base64Encode("ops_user:test-password"),
	))
	cancelResp, err := node.CancelRequests(ctx, &milvuspb.CancelRequestsRequest{
		RequestIds: []string{"999-to03zu-5", "999-to03zu-6", "999-to03zu-8"}, Reason: "operator_cancel",
	})
	require.NoError(t, err)
	require.Len(t, cancelResp.GetCanceled(), 2)
	assert.Equal(t, int64(42), cancelResp.GetCanceled()[0].GetElapsedMs())
	assert.Equal(t, []string{"999-to03zu-6"}, cancelResp.GetNotFound())
	assert.Equal(t, []string{"999-to03zu-7"}, cancelResp.GetUndetermined())
	// the audit trail names this operator for 5 only; the repeated cancel of
	// 8 is answered but not attributed to them
	assert.Equal(t, 1, strings.Count(logs.String(), "request canceled by operator"))
	for _, field := range []string{
		"[requestID=999-to03zu-5]", "[operator=ops_user]", "[user=search_owner]",
		"[servedByProxyID=999]", "[reason=operator_cancel]", "[db=test_db]", "[collection=test_collection]",
	} {
		assert.Contains(t, logs.String(), field)
	}
	assert.NotContains(t, logs.String(), "999-to03zu-8")
}

func TestCancelRequestsRejectsEmptyIDs(t *testing.T) {
	node := &Proxy{requests: newTestRequests()}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	// no coordinator call is expected: the request never leaves this proxy
	resp, err := node.CancelRequests(context.Background(), &milvuspb.CancelRequestsRequest{})
	require.NoError(t, err)
	assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrParameterMissing)
}

func TestRunningRequestHandlersRejectUnhealthyProxy(t *testing.T) {
	node := &Proxy{requests: newTestRequests()}
	node.UpdateStateCode(commonpb.StateCode_Abnormal)

	listResp, err := node.ListRunningRequests(context.Background(), &milvuspb.ListRunningRequestsRequest{})
	require.NoError(t, err)
	assert.False(t, merr.Ok(listResp.GetStatus()))

	cancelResp, err := node.CancelRequests(context.Background(), &milvuspb.CancelRequestsRequest{RequestIds: []string{testReqID(1)}})
	require.NoError(t, err)
	assert.False(t, merr.Ok(cancelResp.GetStatus()))

	localListResp, err := node.ListLocalRunningRequests(context.Background(), &milvuspb.ListRunningRequestsRequest{})
	require.NoError(t, err)
	assert.False(t, merr.Ok(localListResp.GetStatus()))

	localCancelResp, err := node.CancelLocalRequests(context.Background(), &milvuspb.CancelRequestsRequest{RequestIds: []string{testReqID(1)}})
	require.NoError(t, err)
	assert.False(t, merr.Ok(localCancelResp.GetStatus()))
}

// A caller without the privilege is held to their own requests: the entry
// proxy names the caller as the user, and refuses to name anyone else.
func TestRunningRequestCallsHeldToCaller(t *testing.T) {
	newNode := func(t *testing.T) (*Proxy, *mocks.MockMixCoordClient) {
		node := &Proxy{requests: newTestRequests()}
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		mixc := mocks.NewMockMixCoordClient(t)
		node.mixCoord = mixc
		return node, mixc
	}
	held := withOwnRequestsOnly(GetContext(context.Background(), "pat:pwd"))

	t.Run("list names the caller", func(t *testing.T) {
		node, mixc := newNode(t)
		mixc.EXPECT().ListRunningRequests(mock.Anything, mock.MatchedBy(func(req *milvuspb.ListRunningRequestsRequest) bool {
			return req.GetUser() == "pat"
		})).Return(&milvuspb.ListRunningRequestsResponse{Status: merr.Success()}, nil).Twice()
		for _, user := range []string{"", "pat"} {
			resp, err := node.ListRunningRequests(held, &milvuspb.ListRunningRequestsRequest{User: user})
			require.NoError(t, err)
			assert.True(t, merr.Ok(resp.GetStatus()))
		}
	})

	t.Run("list of another user is denied", func(t *testing.T) {
		node, _ := newNode(t)
		resp, err := node.ListRunningRequests(held, &milvuspb.ListRunningRequestsRequest{User: "bob"})
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrPrivilegeNotPermitted)
	})

	t.Run("cancel names the caller", func(t *testing.T) {
		node, mixc := newNode(t)
		mixc.EXPECT().CancelRequests(mock.Anything, mock.MatchedBy(func(req *milvuspb.CancelRequestsRequest) bool {
			return req.GetUser() == "pat"
		})).Return(&milvuspb.CancelRequestsResponse{Status: merr.Success()}, nil).Once()
		resp, err := node.CancelRequests(held, &milvuspb.CancelRequestsRequest{RequestIds: []string{testReqID(1)}})
		require.NoError(t, err)
		assert.True(t, merr.Ok(resp.GetStatus()))
	})

	t.Run("cancel of another user is denied", func(t *testing.T) {
		node, _ := newNode(t)
		resp, err := node.CancelRequests(held, &milvuspb.CancelRequestsRequest{RequestIds: []string{testReqID(1)}, User: "bob"})
		require.NoError(t, err)
		assert.ErrorIs(t, merr.Error(resp.GetStatus()), merr.ErrPrivilegeNotPermitted)
	})

	t.Run("a privileged caller is not held", func(t *testing.T) {
		node, mixc := newNode(t)
		mixc.EXPECT().ListRunningRequests(mock.Anything, mock.MatchedBy(func(req *milvuspb.ListRunningRequestsRequest) bool {
			return req.GetUser() == ""
		})).Return(&milvuspb.ListRunningRequestsResponse{Status: merr.Success()}, nil).Once()
		mixc.EXPECT().CancelRequests(mock.Anything, mock.MatchedBy(func(req *milvuspb.CancelRequestsRequest) bool {
			return req.GetUser() == "bob"
		})).Return(&milvuspb.CancelRequestsResponse{Status: merr.Success()}, nil).Once()
		ctx := GetContext(context.Background(), "olive:pwd")
		_, err := node.ListRunningRequests(ctx, &milvuspb.ListRunningRequestsRequest{})
		require.NoError(t, err)
		_, err = node.CancelRequests(ctx, &milvuspb.CancelRequestsRequest{RequestIds: []string{testReqID(1)}, User: "bob"})
		require.NoError(t, err)
	})
}

// The owner named on a cancel is checked by the proxy holding the request.
func TestCancelLocalRequestsHeldToOwner(t *testing.T) {
	node := &Proxy{requests: newTestRequests()}
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	aliceCtx, _ := node.requests.Register(context.Background(), reqregistry.Info{User: "alice"})
	bobCtx, _ := node.requests.Register(context.Background(), reqregistry.Info{User: "bob"})

	resp, err := node.CancelLocalRequests(context.Background(), &milvuspb.CancelRequestsRequest{RequestIds: []string{testReqID(1), testReqID(2)}, User: "alice"})
	require.NoError(t, err)
	require.Len(t, resp.GetCanceled(), 1)
	assert.Equal(t, testReqID(1), resp.GetCanceled()[0].GetRequestId())
	assert.Equal(t, []string{testReqID(2)}, resp.GetNotFound())
	assert.Error(t, aliceCtx.Err())
	assert.NoError(t, bobCtx.Err())
}

// newTestRequests returns a registry whose ids are those of proxy 25 started
// at 2026-11-04 23:31:06 UTC, so a test can name the n-th request it
// registers as testReqID(n).
func newTestRequests() *reqregistry.Registry {
	r := reqregistry.New()
	r.SetIdentity(25, time.Unix(1793835066, 0))
	return r
}

func testReqID(seq int) string {
	return "25-to03zu-" + strconv.FormatInt(int64(seq), 36)
}
