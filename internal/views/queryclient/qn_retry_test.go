package queryclient

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	searchstream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/queryclient/routing"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestQNDispatchBudget(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cause  error
		credit bool
		hide   bool
		calls  int
	}{
		{"overload", merr.ErrServiceTooManyRequests, false, false, 1},
		{"node", status.Error(codes.Unavailable, "disconnected"), false, false, 1},
		{"transient", merr.ErrServiceUnavailable, false, false, 1},
		{"admitted", merr.ErrServiceUnavailable, true, false, 2},
		{"view", viewerror.NewViewInvalidated("retired"), false, false, 2},
		{"no-candidate", merr.ErrServiceTooManyRequests, true, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			retry := NewQueryRetryContext()
			ctx := WithQueryRetryContext(t.Context(), retry)
			planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
				return retrySearchPlan(vc, 1, 11, true), nil
			}}
			calls := 0
			svc := &legacyServiceClient{searchOnView: func(_ context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
				calls++
				if calls == 1 {
					if tc.hide {
						retry.excludeNode(12, routing.LocalNodeExclusion{Until: time.Now().Add(time.Minute)})
					}
					return nil, tc.cause
				}
				return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{}}, nil
			}}
			client := newTestShard(4, planner, svc)
			defer client.Close()
			client.selector = firstReplicaSelector{}
			client.retryBudget = ha.NewRetryBudgetWithParams(time.Now(), 0, 0, 1)
			if !tc.credit {
				require.True(t, client.retryBudget.TryConsume(time.Now()))
			}
			samples := 0
			client.config = func() SelectionConfig { samples++; return SelectionConfig{LatencyWeighted: samples == 1} }
			_, err := client.Search(ctx, retrySearchRequest())
			if tc.calls == 1 {
				require.ErrorIs(t, err, tc.cause)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, 1, samples)
			require.Equal(t, tc.calls, calls)
			require.Equal(t, calls, retry.ShardAttempts(1, "p_1v0"))
			require.Equal(t, tc.hide, client.retryBudget.TryConsume(time.Now()))
			_, ok := client.qnStats.P99(1, time.Now())
			require.Equal(t, tc.calls == 2, ok)
		})
	}
}

func TestQNDepositAcrossViewWaitAndWholeRetry(t *testing.T) {
	retry := NewQueryRetryContext()
	ctx := WithQueryRetryContext(t.Context(), retry)
	plans := 0
	planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		plans++
		if plans <= 2 {
			return nil, viewerror.NewViewNotFound("preparing")
		}
		return retrySearchPlan(vc, 1, 11, false), nil
	}}
	service := &legacyServiceClient{searchResults: map[string]*internalpb.SearchResults{"p_1v0": {}}}
	client := newTestShard(4, planner, service)
	defer client.Close()
	client.loadChecks = patchLoadCheck(t, func(context.Context, *querypb.GetQueryViewLoadInfoRequest) (*querypb.GetQueryViewLoadInfoResponse, error) {
		return &querypb.GetQueryViewLoadInfoResponse{Status: merr.Success()}, nil
	})
	client.retryBudget = ha.NewRetryBudgetWithParams(time.Now(), 0.5, 0, 1)
	require.True(t, client.retryBudget.TryConsume(time.Now()))
	_, err := client.Search(ctx, retrySearchRequest())
	require.NoError(t, err)
	require.Equal(t, 3, plans)
	require.False(t, client.retryBudget.TryConsume(time.Now()))
	require.True(t, retry.TryBeginWholeRetry(1, nil))
	_, err = client.Search(ctx, retrySearchRequest())
	require.NoError(t, err)
	require.False(t, client.retryBudget.TryConsume(time.Now()))
	client.retryBudget.Deposit(time.Now())
	require.True(t, client.retryBudget.TryConsume(time.Now()), "exactly one initial credit")
}

func TestQNWholeRetryCharge(t *testing.T) {
	for _, stream := range []bool{false, true} {
		retry := NewQueryRetryContext()
		ctx := WithQueryRetryContext(t.Context(), retry)
		client := newTestShard(4, &legacyPlanClient{plans: map[string]*fixturePlan{"p_1v0": legacySearchPlan(qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}, qviews.NewQueryNode(11))}}, &legacyServiceClient{searchResults: map[string]*internalpb.SearchResults{"p_1v0": {}}})
		client.retryBudget = ha.NewRetryBudgetWithParams(time.Now(), 0, 0, 0)
		_, err := client.Search(ctx, retrySearchRequest())
		require.NoError(t, err)
		worker := &workNodeFailure{node: qviews.NewQueryNode(11), shardID: qviews.ShardID{VChannel: "p_1v0"}, collectionID: 1, err: merr.ErrServiceUnavailable}
		if stream {
			require.ErrorIs(t, retry.publicStreamError(worker), worker.err)
		} else {
			require.ErrorIs(t, retry.publicError(worker), worker.err)
		}
		require.True(t, retry.TryBeginWholeRetry(1, nil))
		_, err = client.Search(ctx, retrySearchRequest())
		require.ErrorIs(t, err, worker.err)
		require.Equal(t, 1, retry.ShardAttempts(1, "p_1v0"))
		client.Close()
	}
}

func TestQNStreamRestartSharesConfigAndCredit(t *testing.T) {
	planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		resp := retrySearchPlan(vc, 1, 11, true)
		resp.Groups[0].Request = &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: req.GetLegacySearchRequest()}
		return resp, nil
	}}
	calls := 0
	service := &legacyServiceClient{searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
		calls++
		return &fakeSearchStream{ctx: ctx, recv: []fakeSearchStreamRecv{{err: merr.ErrServiceTooManyRequests}}}, nil
	}}
	client := newTestShard(4, planner, service)
	defer client.Close()
	reads := 0
	client.config = func() SelectionConfig { reads++; return SelectionConfig{} }
	client.retryBudget = ha.NewRetryBudgetWithParams(time.Now(), 0.5, 0, 1)
	require.True(t, client.retryBudget.TryConsume(time.Now()))
	streams, _, err := client.SearchStreams(t.Context(), &ShardSearchRequest{VChannel: "p_1v0", Req: newTestSearchRequest(1)}, 128)
	require.NoError(t, err)
	_, err = streams[0].Recv()
	require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
	require.NoError(t, streams[0].Close())
	require.Equal(t, 1, calls)
	require.Equal(t, 1, reads)
	_, ok := client.qnStats.P99(100, time.Now())
	require.False(t, ok)
	client.retryBudget.Deposit(time.Now())
	require.True(t, client.retryBudget.TryConsume(time.Now()))
}

func TestQNReturnHitLocationsSharesBudgetAndStats(t *testing.T) {
	const channel = "p_1v0"
	planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		return retrySearchPlan(vc, 1, 11, true), nil
	}}
	var calls atomic.Int64
	service := &legacyServiceClient{searchOnView: func(_ context.Context, _ qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		calls.Add(1)
		return nil, merr.ErrServiceTooManyRequests
	}}
	client := newTestLegacy(Config{}, planner, service, &legacyResolver{vchannels: []string{channel}})
	s := client.shardClient
	defer s.Close()
	require.Equal(t, SelectionConfig{Decay: 10 * time.Second, MinShare: 0.001, HedgeMinDelay: 200 * time.Millisecond}, s.selectionConfig())
	s.retryBudget = ha.NewRetryBudgetWithParams(time.Now(), 0, 0, 1)
	s.selector = firstReplicaSelector{}
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			_, err := client.Search(t.Context(), &LegacySearchRequest{ReturnHitLocations: i%2 == 0, Req: newTestSearchRequest(1)})
			assert.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
		})
	}
	wg.Wait()
	require.EqualValues(t, 13, calls.Load())
	require.False(t, s.retryBudget.TryConsume(time.Now()))
	for _, id := range []int64{11, 12} {
		_, ok := s.qnStats.ReadNode(id, time.Now(), time.Minute)
		require.True(t, ok)
		require.Equal(t, ha.NodeEstimate{}, s.qnStats.Estimate(routing.QNKey{CollectionID: 100, NodeID: id}, time.Now(), time.Minute))
	}
}

func TestQNConcurrentLogicalShardDeposit(t *testing.T) {
	retry := NewQueryRetryContext()
	key := logicalShard{1, "p_1v0"}
	var deposited atomic.Int64
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			if retry.TryMarkDeposited(key) {
				deposited.Add(1)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, deposited.Load())
	require.True(t, retry.TryMarkDeposited(logicalShard{2, key.vchannel}))
	require.True(t, retry.TryMarkDeposited(logicalShard{1, "p_1v1"}))
}

func TestQNPlanningAdmissionAndRetry(t *testing.T) {
	for _, nodeFailure := range []bool{false, true} {
		retry := NewQueryRetryContext()
		plans := 0
		planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			plans++
			if plans == 1 {
				if nodeFailure {
					return nil, status.Error(codes.Unavailable, "connection lost")
				}
				return nil, viewerror.NewAllCandidatesExcluded()
			}
			return retrySearchPlan(vc, 1, 11, false), nil
		}}
		if nodeFailure {
			// Inject the post-WAL error so shard admission has to charge its own retry.
			mockPlanResult(t, planner)
		}
		client := newTestShard(4, planner, &legacyServiceClient{searchResults: map[string]*internalpb.SearchResults{"p_1v0": {}}})
		client.retryBudget = ha.NewRetryBudgetWithParams(time.Now(), 0, 0, 0)
		_, err := client.Search(WithQueryRetryContext(t.Context(), retry), retrySearchRequest())
		client.Close()
		if nodeFailure {
			require.Equal(t, queryNodeFailure, classifyQueryError(err))
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, 2, plans)
		require.Equal(t, 1, retry.ShardAttempts(1, "p_1v0"))
	}
}

func TestQNStreamBudgetDeniedBlocksWholeRetry(t *testing.T) {
	planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		resp := retrySearchPlan(vc, 1, 11, true)
		resp.Groups[0].Request = &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: req.GetLegacySearchRequest()}
		return resp, nil
	}}
	var calls atomic.Int32
	service := &legacyServiceClient{searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
		calls.Add(1)
		if req.GetShardId().GetVchannel() == "p_1v1" {
			return &fakeSearchStream{ctx: ctx, recv: []fakeSearchStreamRecv{{err: status.Error(codes.Unavailable, "qn down")}}}, nil
		}
		return &fakeSearchStream{ctx: ctx, recv: []fakeSearchStreamRecv{{err: io.EOF}}}, nil
	}}
	client := newTestLegacy(Config{}, planner, service, &legacyResolver{vchannels: []string{"p_1v0", "p_1v1"}})
	defer client.shardClient.Close()
	client.shardClient.retryBudget = ha.NewRetryBudgetWithParams(time.Now(), 0, 0, 1)
	require.True(t, client.shardClient.retryBudget.TryConsume(time.Now()))

	retry := NewQueryRetryContext()
	ctx := WithQueryRetryContext(t.Context(), retry)
	res, err := client.Search(ctx, &LegacySearchRequest{
		AllowStreaming:         true,
		ReduceStreamChunkBytes: 128,
		Req:                    newTestSearchRequest(1),
	})
	require.NoError(t, err)
	_, err = res.Stream.Recv()
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.NoError(t, res.Stream.Close())
	require.False(t, IsStreamWorkerError(err), "budget-denied restart must not be wrapped as retryable streamWorkerError")
	require.False(t, retry.AdmitStreamReceiveRetry(1, res, err), "budget-denied stream failure must not trigger whole-request retry")
	require.False(t, retry.TryBeginWholeRetry(1, nil), "budget denial must block whole-request retries")
	require.EqualValues(t, 2, calls.Load(), "each vchannel opens once with no restart fanout")
}
