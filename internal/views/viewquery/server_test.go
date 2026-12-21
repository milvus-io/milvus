//go:build test && dynamic

package viewquery

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	mock_segcore "github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/views/execution/executiontest"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type scopeProviderFunc func(ReadScope) (*OpenedReadScope, error)

func (fn scopeProviderFunc) OpenScope(_ context.Context, scope ReadScope) (*OpenedReadScope, error) {
	return fn(scope)
}

func (scopeProviderFunc) Prewarm(context.Context, *viewpb.PrewarmOnViewRequest) error {
	panic("unexpected prewarm")
}

func newTestFramework(t *testing.T, provider SegmentHandleProvider) *Framework {
	t.Helper()
	scheduler := sqscheduler.NewSQScheduler(0, metrics.QueryNodeSQScheduler)
	t.Cleanup(scheduler.Close)
	return NewFramework(provider, optimizer.NewNoopLocalOptimizer(), scheduler)
}

func emptyReadScope(scope ReadScope, release func()) *OpenedReadScope {
	return &OpenedReadScope{Release: func() {}, Pin: func(context.Context, *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error) {
		return sqscheduler.NewPinnedSegments(nil, 0, 0, scope.ShardID.VChannel, nil, release), nil
	}}
}

func TestFrameworkNonEmptySearchTuningFlags(t *testing.T) {
	fixture := executiontest.NewSegments(t, 1, 24, executiontest.Options{SkipSearchReq: true})
	t.Cleanup(fixture.Cleanup)
	server := newTestFramework(t, scopeProviderFunc(func(scope ReadScope) (*OpenedReadScope, error) {
		return &OpenedReadScope{Release: func() {}, Pin: func(context.Context, *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error) {
			return sqscheduler.NewPinnedSegments(fixture.Collection, querypb.DataScope_Historical, typeutil.MaxTimestamp,
				scope.ShardID.VChannel, []sqscheduler.PinnedSegment{{Segment: fixture.Segments[0]}}, nil), nil
		}}, nil
	}))
	search, err := mock_segcore.GenQueryRequest(fixture.Collection.GetCCollection(), fixture.SegmentIDs, 1, 3, executiontest.CollectionID)
	require.NoError(t, err)
	req := streamTestRequest()
	req.LegacyReq = search.Req
	req.LegacyReq.Topk = 5
	req.LegacyReq.IsTopkReduce = true
	req.LegacyReq.IsRecallEvaluation = true
	check := func(t *testing.T, result *internalpb.SearchResults) {
		t.Helper()
		data, err := segments.DecodeSearchResults(t.Context(), []*internalpb.SearchResults{result})
		require.NoError(t, err)
		require.Len(t, data, 1)
		require.NotEmpty(t, data[0].GetScores())
		require.EqualValues(t, 5, result.GetTopK())
		require.True(t, result.GetIsTopkReduce())
		require.True(t, result.GetIsRecallEvaluation())
	}
	t.Run("batch", func(t *testing.T) {
		response, err := server.SearchOnView(t.Context(), req)
		require.NoError(t, err)
		check(t, response.GetLegacyResults())
	})
	t.Run("stream", func(t *testing.T) {
		client, cleanup := startSearchStreamTestServer(t, server)
		defer cleanup()
		stream, err := reduce.NewSearchGRPCReduceStream(t.Context(), client, req)
		require.NoError(t, err)
		defer stream.Close()
		check(t, recvSearchStreamChunk(t, stream))
	})
}

func TestFrameworkDelegatesAndReleasesEmptyReads(t *testing.T) {
	var scopes []ReadScope
	var releases int
	server := newTestFramework(t, scopeProviderFunc(func(s ReadScope) (*OpenedReadScope, error) {
		scopes = append(scopes, s)
		return emptyReadScope(s, func() { releases++ }), nil
	}))
	search := validSearchRequest()
	search.LegacyReq.Nq, search.LegacyReq.Topk = 2, 3
	out, err := server.SearchOnView(t.Context(), search)
	require.NoError(t, err)
	result := out.GetLegacyResults()
	require.EqualValues(t, 2, result.GetNumQueries())
	require.EqualValues(t, 3, result.GetTopK())
	require.EqualValues(t, 2, result.GetResultData().GetNumQueries())
	require.Equal(t, []int64{0, 0}, result.GetResultData().GetTopks())
	query := validQueryRequest()
	rows, err := server.QueryOnView(t.Context(), query)
	require.NoError(t, err)
	require.NotNil(t, rows.GetLegacyResults().GetStatus())
	require.Len(t, scopes, 2)
	for _, scope := range scopes {
		require.Equal(t, testShardID(), scope.ShardID)
		require.Equal(t, testVersion(), scope.Version)
	}
	require.Same(t, search.Mvcc, scopes[0].MVCC)
	require.Same(t, query.Mvcc, scopes[1].MVCC)
	require.Equal(t, 2, releases)
}

func TestFrameworkPropagatesReadScopeErrors(t *testing.T) {
	cause := viewerror.NewViewNotFound("missing view")
	released := 0
	for _, failPin := range []bool{false, true} {
		server := newTestFramework(t, scopeProviderFunc(func(s ReadScope) (*OpenedReadScope, error) {
			if !failPin {
				return nil, cause
			}
			return &OpenedReadScope{Release: func() { released++ }, Pin: func(context.Context, *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error) {
				return nil, cause
			}}, nil
		}))
		_, err := server.SearchOnView(t.Context(), validSearchRequest())
		require.Same(t, cause, err)
	}
	require.Equal(t, 1, released)
}

func TestServerRejectsInvalidRequestShape(t *testing.T) {
	server := NewFramework(nil, nil, nil)

	_, err := server.SearchOnView(context.Background(), &viewpb.SearchOnViewRequest{})

	require.Error(t, err)
	assert.Equal(t, viewpb.ViewCode_VIEW_CODE_UNKNOWN, viewerror.AsViewError(err).Code)
}

func validSearchRequest() *viewpb.SearchOnViewRequest {
	return &viewpb.SearchOnViewRequest{
		LegacyReq: &internalpb.SearchRequest{CollectionID: 10},
		ShardId:   testShardID().IntoProto(),
		Version:   testVersion().IntoProto(),
		Mvcc:      &viewpb.QueryPlanMVCC{GrowingTimetick: 101, TransformingTimetick: 99},
	}
}

func validQueryRequest() *viewpb.QueryOnViewRequest {
	return &viewpb.QueryOnViewRequest{
		LegacyReq: &internalpb.RetrieveRequest{CollectionID: 10},
		ShardId:   testShardID().IntoProto(),
		Version:   testVersion().IntoProto(),
		Mvcc:      &viewpb.QueryPlanMVCC{GrowingTimetick: 101, TransformingTimetick: 99},
	}
}

func testShardID() qviews.ShardID {
	return qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
}

func testVersion() qviews.QueryViewVersion {
	return qviews.QueryViewVersion{
		DataVersion:  qviews.DataVersion{StreamingVersion: 2, CompactVersion: 3},
		QueryVersion: 4,
	}
}

type admissionTestStream struct {
	viewpb.ViewQueryService_SearchOnViewStreamServer
	ctx     context.Context
	sending chan struct{}
}

func (s *admissionTestStream) Context() context.Context { return s.ctx }
func (s *admissionTestStream) Recv() (*viewpb.SearchOnViewStreamRequest, error) {
	return &viewpb.SearchOnViewStreamRequest{Payload: &viewpb.SearchOnViewStreamRequest_Request{Request: streamTestRequest()}}, nil
}

func (s *admissionTestStream) Send(*viewpb.SearchOnViewStreamResponse) error {
	close(s.sending)
	<-s.ctx.Done()
	return s.ctx.Err()
}

func TestFrameworkRPCAdmission(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg.MaxUnsolvedQueueSize
	old := cfg.SwapTempValue("1")
	defer cfg.SwapTempValue(old)
	server := (&streamWorker{result: streamTestResult()}).framework()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stream := &admissionTestStream{ctx: ctx, sending: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- server.SearchOnViewStream(stream) }()
	select {
	case <-stream.sending:
	case err := <-done:
		t.Fatalf("stream failed before send: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("stream never reached send")
	}
	_, err := server.SearchOnView(ctx, nil)
	require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
	_, err = server.QueryOnView(ctx, nil)
	require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
	_, err = server.StatisticsOnView(ctx, nil)
	require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
	require.ErrorIs(t, server.SearchOnViewStream(nil), merr.ErrServiceTooManyRequests)
	require.ErrorIs(t, server.QueryOnViewStream(nil), merr.ErrServiceTooManyRequests)
	cfg.SwapTempValue("0")
	_, err = server.SearchOnView(ctx, nil)
	require.Error(t, err)
	require.NotErrorIs(t, err, merr.ErrServiceTooManyRequests)
	cfg.SwapTempValue("1")
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	_, err = server.SearchOnView(t.Context(), streamTestRequest())
	require.NoError(t, err)
	require.Zero(t, server.activeRPCs.Load())
}

func TestFrameworkFullTriggersCleanup(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg.MaxUnsolvedQueueSize
	old := cfg.SwapTempValue("1")
	defer cfg.SwapTempValue(old)
	server := newTestFramework(t, nil)
	require.NotNil(t, server.onFull)
	cleanup := server.onFull
	runs := 0
	server.onFull = func() { runs++; cleanup() }
	require.NoError(t, server.enterRPC())
	require.Zero(t, runs)
	require.ErrorIs(t, server.enterRPC(), merr.ErrServiceTooManyRequests)
	require.Equal(t, 1, runs)
	require.EqualValues(t, 1, server.activeRPCs.Load())
	server.onFull = func() { server.activeRPCs.Add(-1) }
	require.NoError(t, server.enterRPC())
	require.EqualValues(t, 1, server.activeRPCs.Load())
	server.activeRPCs.Add(-1)
}

func TestFrameworkQueryCanceledBeforeScan(t *testing.T) {
	scheduler := sqscheduler.NewSQScheduler(1, metrics.QueryNodeSQScheduler)
	defer scheduler.Close()
	server := NewFramework(nil, nil, scheduler)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := server.QueryOnView(ctx, validQueryRequest())
	require.ErrorIs(t, err, context.Canceled)
}

// Prewarm only needs the resource identity: there is no predicate or MVCC wait.
func TestServerPrewarmValidatesIdentityAndPreservesFailure(t *testing.T) {
	failure := viewerror.NewViewNotFound("retired view")
	provider := &prewarmTaskProvider{failure: failure}
	server := NewFramework(provider, nil, nil)
	for _, req := range []*viewpb.PrewarmOnViewRequest{nil, {}, {ShardId: testShardID().IntoProto()}, {ShardId: &viewpb.ShardID{}, Version: testVersion().IntoProto()}} {
		_, err := server.PrewarmOnView(t.Context(), req)
		require.Error(t, err)
	}
	require.Zero(t, provider.calls)
	req := &viewpb.PrewarmOnViewRequest{ShardId: testShardID().IntoProto(), Version: testVersion().IntoProto()}
	_, err := server.PrewarmOnView(t.Context(), req)
	require.Same(t, failure, err)
	require.Same(t, req, provider.request)
	provider.failure = nil
	resp, err := server.PrewarmOnView(t.Context(), req)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, 2, provider.calls)
}

func TestFrameworkPrewarmAdmissionLeavesForegroundCapacity(t *testing.T) {
	cfg := &paramtable.Get().QueryNodeCfg.MaxUnsolvedQueueSize
	old := cfg.SwapTempValue("1")
	defer cfg.SwapTempValue(old)
	provider := &prewarmTaskProvider{scopeProviderFunc: func(s ReadScope) (*OpenedReadScope, error) {
		return emptyReadScope(s, func() {}), nil
	}}
	server := newTestFramework(t, provider)
	provider.onPrewarm = func() {
		_, err := server.PrewarmOnView(t.Context(), nil)
		require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
		_, err = server.QueryOnView(t.Context(), validQueryRequest())
		require.NoError(t, err)
	}
	req := &viewpb.PrewarmOnViewRequest{ShardId: testShardID().IntoProto(), Version: testVersion().IntoProto()}
	_, err := server.PrewarmOnView(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, 1, provider.calls)
	require.Zero(t, server.activePrewarms.Load())
	require.Zero(t, server.activeRPCs.Load())
}

type prewarmTaskProvider struct {
	scopeProviderFunc
	onPrewarm func()
	request   *viewpb.PrewarmOnViewRequest
	failure   error
	calls     int
}

func (p *prewarmTaskProvider) Prewarm(_ context.Context, req *viewpb.PrewarmOnViewRequest) error {
	p.calls++
	p.request = req
	if p.onPrewarm != nil {
		p.onPrewarm()
	}
	return p.failure
}
