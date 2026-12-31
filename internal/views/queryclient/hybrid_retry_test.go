package queryclient

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	searchstream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/queryclient/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestHybridReceiveArbitration(t *testing.T) {
	overload := merr.ErrServiceTooManyRequests
	unavailable := status.Error(codes.Unavailable, "gone")
	wal := wal.MarkGroupOverload(overload)
	for _, tc := range []struct {
		name  string
		a, b  error
		admit bool
	}{
		{"cancel", overload, context.Canceled, true},
		{"unavailable", overload, unavailable, true},
		{"both", overload, overload, true},
		{"no alternative", overload, overload, false},
		{"spent", overload, overload, false},
		{"wal", overload, wal, false},
		{"wal unavailable", wal, unavailable, false},
		{"input", overload, merr.ErrParameterInvalid, false},
		{"excluded", unavailable, viewerror.NewAllCandidatesExcluded(), false},
		{"rate limit", unavailable, merr.ErrServiceRateLimit, false},
		{"local", unavailable, &viewerror.LocalClientError{Cause: unavailable}, false},
		{"schema", unavailable, merr.ErrQueryViewSchemaMismatch, false},
		{"not loaded", unavailable, merr.ErrCollectionNotLoaded, false},
		{"bad input", unavailable, merr.WrapErrAsInputError(merr.ErrServiceUnavailable), false},
		{"exhausted", overload, unavailable, false},
		{"unavailable only", unavailable, context.Canceled, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, reverse := range []bool{false, true} {
				r := NewQueryRetryContext()
				ctx := WithQueryRetryContext(t.Context(), r)
				keys := []logicalShard{{100, "p_100v0"}, {100, "p_100v1"}}
				planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
					return streamPlan(req.GetLegacySearchRequest(), vc, vc == keys[0].vchannel || tc.name != "no alternative"), nil
				}}
				service := &legacyServiceClient{searchOnViewStream: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
					child := &fakeSearchStream{}
					// One distinct failing vchannel per sub-search. Both reducers run
					// to completion, even if only the first public error survives.
					index := int(req.LegacyReq.FieldId - 101)
					if req.ShardId.Vchannel == keys[index].vchannel {
						child.recv = []fakeSearchStreamRecv{{err: []error{tc.a, tc.b}[index]}}
					}
					return child, nil
				}}
				c := newTestLegacy(Config{}, planner, service, &legacyResolver{vchannels: []string{keys[0].vchannel, keys[1].vchannel}})
				c.shardClient.selector = firstReplicaSelector{}
				result, err := c.Search(ctx, &LegacySearchRequest{Req: hybridStreamRequest(), AllowStreaming: true, ReduceStreamChunkBytes: 128})
				require.NoError(t, err)
				var public error
				for i := range 2 {
					if reverse {
						i = 1 - i
					}
					stream := result.SubStreams[i]
					_, err = stream.Recv()
					require.Error(t, err)
					if public == nil && !merr.IsCanceledOrTimeout(err) {
						public = err
					}
					require.NoError(t, stream.Close())
				}
				c.shardClient.Close()
				if tc.name == "spent" {
					r.markOverloadSwitched(keys[1])
				}
				if tc.name == "exhausted" {
					r.maxWholeAttempts = 1
				}
				for _, key := range keys {
					require.NoError(t, r.shards[key].charge)
					require.Nil(t, r.shards[key].pendingOverload)
				}
				require.Equal(t, tc.admit, r.AdmitStreamReceiveRetry(100, result, public))
				for i, key := range keys {
					b := r.shards[key]
					want := tc.admit && []error{tc.a, tc.b}[i] == overload
					require.Equal(t, want, b.pendingOverload != nil)
					if want {
						require.EqualValues(t, 1, b.pendingOverload.replicaID)
						require.ErrorIs(t, b.charge, overload)
					} else if tc.admit && []error{tc.a, tc.b}[i] == unavailable {
						require.ErrorIs(t, b.charge, unavailable)
					} else {
						require.NoError(t, b.charge)
					}
				}
				require.Equal(t, tc.admit, r.wholeAttempts == 2)
			}
		})
	}
}

func TestHybridReceiveRejectUnattributed(t *testing.T) {
	key := logicalShard{100, "p_100v0"}
	r := NewQueryRetryContext()
	result := &LegacySearchResult{round: &hybridReceiveRound{}}
	result.round.record(shardReceiveFailure{key: key, err: merr.ErrServiceTooManyRequests, hasAlternative: true})
	for _, err := range []error{merr.ErrServiceUnavailable, merr.ErrServiceTooManyRequests, merr.ErrServiceInternal} {
		require.False(t, r.AdmitStreamReceiveRetry(100, result, err))
	}
	result.round.failures = nil
	result.round.record(shardReceiveFailure{key: key, err: &workNodeFailure{node: qviews.NewQueryNode(11), err: status.Error(codes.Unavailable, "gone")}})
	require.False(t, r.AdmitStreamReceiveRetry(100, result, merr.ErrServiceTooManyRequests))
	for _, ordinary := range []*LegacySearchResult{nil, {}} {
		r.workerAttributedFailure = true
		require.False(t, r.AdmitStreamReceiveRetry(100, ordinary, merr.ErrServiceTooManyRequests))
	}
	require.Empty(t, r.shards)
}

func TestHybridReceiveForcedSwitch(t *testing.T) {
	for _, mode := range []string{"writer fallback", "no token", "same replica", "planning failure", "switched unavailable", "late hedge overload"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := NewQueryRetryContext()
				ctx := WithQueryRetryContext(t.Context(), r)
				key := logicalShard{100, "p_100v0"}
				var plans atomic.Int32
				var calls [5]atomic.Int32
				planner := &legacyPlanClient{planWithOptions: func(ctx context.Context, vc string, req *viewpb.GetQueryPlanRequest, opts wal.PlanOptions) (*viewpb.GetQueryPlanResponse, *types.PChannelInfoAssigned, error) {
					pass := plans.Add(1)
					onlyOld := pass == 2 && (mode == "writer fallback" || mode == "same replica")
					resp := streamPlan(req.GetLegacySearchRequest(), vc, !onlyOld)
					resp.Groups[0].Routes[0].QueryVersion = int64(10 + pass)
					if !onlyOld {
						addAlternative(resp, 3, 13)
						addAlternative(resp, 4, 14)
					}
					var source *types.PChannelInfoAssigned
					assert.Equal(t, pass > 1, opts.FailFast)
					if mode == "planning failure" && pass == 2 {
						return nil, nil, status.Error(codes.Unavailable, "writer unavailable")
					}
					if mode == "writer fallback" && pass == 2 {
						source = &types.PChannelInfoAssigned{Channel: types.PChannelInfo{AccessMode: types.AccessModeRO}}
					}
					assert.Equal(t, pass == 3, opts.WriterFirst)
					return resp, source, nil
				}}
				mockPlanResult(t, planner)
				service := &legacyServiceClient{searchOnViewStream: func(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
					id := req.ShardId.ReplicaId
					calls[id].Add(1)
					if mode == "late hedge overload" {
						if id == 1 {
							<-ctx.Done()
							return nil, ctx.Err()
						}
						chunk := newTestSearchChunk(req.LegacyReq.Topk, []int64{2}, []float32{1})
						chunk.MetricType = req.LegacyReq.MetricType
						return &fakeSearchStream{recv: []fakeSearchStreamRecv{{chunk: chunk}, {err: merr.ErrServiceTooManyRequests}}}, nil
					}
					if id == 1 {
						return &fakeSearchStream{recv: []fakeSearchStreamRecv{{err: merr.ErrServiceTooManyRequests}}}, nil
					}
					if mode == "switched unavailable" {
						return &fakeSearchStream{recv: []fakeSearchStreamRecv{{err: status.Error(codes.Unavailable, "gone")}}}, nil
					}
					return &fakeSearchStream{}, nil
				}}
				c := newTestLegacy(Config{}, planner, service, &legacyResolver{vchannels: []string{key.vchannel}})
				s := c.shardClient
				defer s.Close()
				s.selector = firstReplicaSelector{}
				s.config = func() SelectionConfig {
					return SelectionConfig{HedgeEnabled: mode == "late hedge overload", HedgeMinDelay: time.Millisecond}
				}
				s.retryBudget = ha.NewRetryBudgetWithParams(time.Now(), 0, 0, 6)
				if mode == "no token" {
					s.retryBudget = ha.NewRetryBudgetWithParams(time.Now(), 0, 0, 0)
				}
				request := &LegacySearchRequest{Req: hybridStreamRequest(), AllowStreaming: true, ReduceStreamChunkBytes: 1}
				result, err := c.Search(ctx, request)
				require.NoError(t, err)
				for _, stream := range result.SubStreams {
					if mode == "late hedge overload" {
						_, err = stream.Recv()
						require.NoError(t, err)
					}
					_, err = stream.Recv()
					require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
					require.NoError(t, stream.Close())
				}
				require.Len(t, result.round.failures, 2)
				if mode == "late hedge overload" {
					require.True(t, result.round.failures[0].hedgeSent)
					require.EqualValues(t, 2, result.round.failures[0].replicaID)
					require.False(t, r.AdmitStreamReceiveRetry(100, result, err))
					require.Nil(t, r.takeOverload(key))
					return
				}
				require.True(t, r.AdmitStreamReceiveRetry(100, result, err))
				require.NotNil(t, r.shards[key].pendingOverload)
				result, err = c.Search(ctx, request)
				require.Nil(t, r.takeOverload(key))
				require.EqualValues(t, 2, calls[1].Load())
				if mode == "no token" || mode == "same replica" || mode == "planning failure" {
					require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
					require.Zero(t, calls[2].Load())
					require.False(t, r.shards[key].overloadSwitched)
					return
				}
				require.NoError(t, err)
				require.True(t, r.shards[key].overloadSwitched)
				require.EqualValues(t, 2, result.Plans[0].ShardID.ReplicaID)
				for _, stream := range result.SubStreams {
					_, err = stream.Recv()
					require.NoError(t, stream.Close())
				}
				if mode == "switched unavailable" {
					require.ErrorIs(t, err, merr.ErrServiceUnavailable)
					require.False(t, r.AdmitStreamReceiveRetry(100, result, err))
				} else {
					require.ErrorIs(t, err, io.EOF)
					require.EqualValues(t, 3, plans.Load())
				}
				require.Zero(t, calls[3].Load())
				require.Zero(t, calls[4].Load())
			})
		})
	}
}

func TestHybridReceiveSameReducerVeto(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		r := NewQueryRetryContext()
		ctx := WithQueryRetryContext(t.Context(), r)
		req := hybridStreamRequest()
		start := make(chan struct{})
		var both sync.WaitGroup
		both.Add(2)
		planner := &legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			return streamPlan(req, vc, true), nil
		}}
		service := &legacyServiceClient{searchOnViewStream: func(_ context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (searchstream.ReduceStream, error) {
			isWAL := req.ShardId.Vchannel == "p_100v1"
			if req.LegacyReq.FieldId == 102 {
				return &fakeSearchStream{}, nil
			}
			return &joinedFailureStream{recv: func() error {
				both.Done()
				both.Wait()
				if isWAL == reverse {
					<-start
				} else {
					close(start)
				}
				if isWAL {
					return wal.MarkGroupOverload(merr.ErrServiceTooManyRequests)
				}
				return status.Error(codes.Unavailable, "down")
			}}, nil
		}}
		c := newTestLegacy(Config{}, planner, service, &legacyResolver{vchannels: []string{"p_100v0", "p_100v1"}})
		defer c.shardClient.Close()
		result, err := c.Search(ctx, &LegacySearchRequest{Req: req, AllowStreaming: true, ReduceStreamChunkBytes: 128})
		require.NoError(t, err)
		_, err = result.SubStreams[0].Recv()
		for _, stream := range result.SubStreams {
			require.NoError(t, stream.Close())
		}
		require.Len(t, result.round.failures, 2)
		require.False(t, r.AdmitStreamReceiveRetry(100, result, err))
	}
}

type joinedFailureStream struct {
	fakeSearchStream
	recv func() error
}

func (s *joinedFailureStream) Recv() (*internalpb.SearchResults, error) { return nil, s.recv() }

func TestHybridReceiveSetupErrors(t *testing.T) {
	req := hybridStreamRequest()
	s := newTestShard(1, &legacyPlanClient{plans: map[string]*fixturePlan{}}, &legacyServiceClient{})
	defer s.Close()
	c := &legacyClient{shardClient: s, shardResolver: &legacyResolver{vchannels: []string{"p_100v0"}}}
	resolver := mockey.Mock((*legacyResolver).ResolveVChannels).Return(nil, merr.ErrServiceUnavailable).Build()
	_, resolveErr := c.Search(t.Context(), &LegacySearchRequest{Req: req, AllowStreaming: true})
	resolver.UnPatch()
	require.ErrorIs(t, resolveErr, merr.ErrServiceUnavailable)
	bad := &LegacySearchRequest{Req: &internalpb.SearchRequest{IsAdvanced: true}, AllowStreaming: true}
	_, err := c.Search(t.Context(), bad)
	require.Error(t, err)
	s.wal = wal.NewRouter(testSNTransport(&legacyPlanClient{getQueryPlan: func(_ context.Context, vc string, _ *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		return streamPlan(req, vc, false), nil
	}}, nil), nil)
	patch := mockey.Mock(searchstream.NewHybridGroupReduceStream).Return(nil, merr.ErrServiceInternal).Build()
	defer patch.UnPatch()
	req.GroupByFieldId = 101
	_, err = c.Search(t.Context(), &LegacySearchRequest{Req: req, AllowStreaming: true, ReduceStreamChunkBytes: 128})
	require.Error(t, err)
}
