package handler

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// ---------------------------------------------------------------------------
// Test constants and helpers
// ---------------------------------------------------------------------------

const (
	testCollectionID int64 = 100
	testReplicaID    int64 = 1
	testVChannel           = "v0_c0"
	testTimeUnit           = 10 * time.Millisecond
)

func newTestQNView(nodeID int64, version int64, state viewpb.QueryViewState) qviews.QueryViewAtWorkNode {
	meta := &viewpb.QueryViewMeta{
		CollectionId: testCollectionID,
		ReplicaId:    testReplicaID,
		Vchannel:     testVChannel,
		Version: &viewpb.QueryViewVersion{
			DataVersion:  &viewpb.DataVersion{StreamingVersion: version, CompactVersion: 1},
			QueryVersion: version,
		},
		State: state,
	}
	qnView := &viewpb.QueryViewOfQueryNode{
		NodeId: nodeID,
		Partitions: []*viewpb.QueryViewOfPartition{
			{PartitionId: 10, SegmentIds: []int64{1000 + nodeID}},
		},
	}
	return qviews.NewQueryViewAtQueryNode(meta, qnView)
}

func newTestSNView(version int64, state viewpb.QueryViewState) qviews.QueryViewAtWorkNode {
	meta := &viewpb.QueryViewMeta{
		CollectionId: testCollectionID,
		ReplicaId:    testReplicaID,
		Vchannel:     testVChannel,
		Version: &viewpb.QueryViewVersion{
			DataVersion:  &viewpb.DataVersion{StreamingVersion: version, CompactVersion: 1},
			QueryVersion: version,
		},
		State: state,
	}
	return qviews.NewQueryViewAtStreamingNode(meta, &viewpb.QueryViewOfStreamingNode{})
}

// ---------------------------------------------------------------------------
// mockServerStream — implements viewpb.ViewSyncService_SyncQueryViewServer
// ---------------------------------------------------------------------------

type mockServerStream struct {
	ctx    context.Context
	sendCh chan *viewpb.SyncResponse // captures what server sends
	recvCh chan *viewpb.SyncRequest  // test injects requests
}

func newMockServerStream(ctx context.Context) *mockServerStream {
	return &mockServerStream{
		ctx:    ctx,
		sendCh: make(chan *viewpb.SyncResponse, 100),
		recvCh: make(chan *viewpb.SyncRequest, 100),
	}
}

func (s *mockServerStream) Send(resp *viewpb.SyncResponse) error {
	select {
	case <-s.ctx.Done():
		return s.ctx.Err()
	case s.sendCh <- resp:
		return nil
	}
}

func (s *mockServerStream) Recv() (*viewpb.SyncRequest, error) {
	select {
	case <-s.ctx.Done():
		return nil, io.EOF
	case req, ok := <-s.recvCh:
		if !ok {
			return nil, io.EOF
		}
		return req, nil
	}
}

func (s *mockServerStream) SetHeader(metadata.MD) error  { return nil }
func (s *mockServerStream) SendHeader(metadata.MD) error { return nil }
func (s *mockServerStream) SetTrailer(metadata.MD)       {}
func (s *mockServerStream) Context() context.Context     { return s.ctx }
func (s *mockServerStream) SendMsg(m interface{}) error  { return nil }
func (s *mockServerStream) RecvMsg(m interface{}) error  { return nil }

// injectViewsRequest sends a views request into the stream.
func (s *mockServerStream) injectViewsRequest(views ...*viewpb.QueryViewOfShard) {
	s.recvCh <- &viewpb.SyncRequest{
		Request: &viewpb.SyncRequest_Views{
			Views: &viewpb.SyncQueryViewsRequest{
				QueryViews: views,
			},
		},
	}
}

// injectCloseRequest sends a close request into the stream.
func (s *mockServerStream) injectCloseRequest() {
	s.recvCh <- &viewpb.SyncRequest{
		Request: &viewpb.SyncRequest_Close{
			Close: &viewpb.SyncCloseRequest{},
		},
	}
}

// waitSend waits for a response to appear on sendCh within timeout.
func (s *mockServerStream) waitSend(timeout time.Duration) (*viewpb.SyncResponse, bool) {
	select {
	case resp := <-s.sendCh:
		return resp, true
	case <-time.After(timeout):
		return nil, false
	}
}

// collectSent drains all currently buffered responses.
func (s *mockServerStream) collectSent() []*viewpb.SyncResponse {
	var resps []*viewpb.SyncResponse
	for {
		select {
		case resp := <-s.sendCh:
			resps = append(resps, resp)
		default:
			return resps
		}
	}
}

// ---------------------------------------------------------------------------
// mockHandler — implements QueryViewHandler
// ---------------------------------------------------------------------------

type mockHandler struct {
	mu         sync.Mutex
	applyFn    func(views []ApplyView)
	applyCalls int
}

func newMockHandler() *mockHandler {
	return &mockHandler{}
}

func (h *mockHandler) ApplyViews(views []ApplyView) {
	h.mu.Lock()
	fn := h.applyFn
	h.mu.Unlock()
	if fn != nil {
		fn(views)
	}
	h.mu.Lock()
	h.applyCalls++
	h.mu.Unlock()
}

func (h *mockHandler) getApplyCalls() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.applyCalls
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func TestViewSyncServer_NormalFlow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream := newMockServerStream(ctx)
	handler := newMockHandler()

	// Handler immediately reports Ready state via OnReport callback.
	handler.applyFn = func(views []ApplyView) {
		for _, av := range views {
			av.OnReport(newTestQNView(
				av.View.(*qviews.QueryViewAtQueryNode).NodeID(),
				av.View.Version().QueryVersion,
				viewpb.QueryViewState_QueryViewStateReady,
			))
		}
	}

	server := NewViewSyncServer(handler)

	// Run SyncQueryView in background.
	errCh := make(chan error, 1)
	go func() {
		errCh <- server.SyncQueryView(stream)
	}()

	// Send a views request.
	view := newTestQNView(1, 1, viewpb.QueryViewState_QueryViewStatePreparing)
	stream.injectViewsRequest(view.IntoProto())

	// Expect a report back.
	resp, ok := stream.waitSend(5 * testTimeUnit)
	require.True(t, ok, "expected report")
	require.NotNil(t, resp.GetViews())
	assert.Len(t, resp.GetViews().QueryViews, 1)
	assert.Equal(t, viewpb.QueryViewState_QueryViewStateReady, resp.GetViews().QueryViews[0].Meta.State)

	// Close stream.
	cancel()
	err := <-errCh
	assert.Nil(t, err)
}

func TestViewSyncServer_AsyncReport(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream := newMockServerStream(ctx)
	handler := newMockHandler()

	// Store OnReport callbacks.
	var callbacks []func(qviews.QueryViewAtWorkNode)
	var cbMu sync.Mutex

	handler.applyFn = func(views []ApplyView) {
		cbMu.Lock()
		for _, av := range views {
			callbacks = append(callbacks, av.OnReport)
		}
		cbMu.Unlock()
	}

	server := NewViewSyncServer(handler)

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.SyncQueryView(stream)
	}()

	// Send a views request.
	view := newTestQNView(1, 1, viewpb.QueryViewState_QueryViewStatePreparing)
	stream.injectViewsRequest(view.IntoProto())

	// Wait for handler to be called.
	require.Eventually(t, func() bool {
		cbMu.Lock()
		defer cbMu.Unlock()
		return len(callbacks) > 0
	}, 5*testTimeUnit, time.Millisecond)

	// Invoke async report callback.
	cbMu.Lock()
	cb := callbacks[0]
	cbMu.Unlock()

	readyView := newTestQNView(1, 1, viewpb.QueryViewState_QueryViewStateReady)
	cb(readyView)

	// Expect async report to appear on the stream.
	resp, ok := stream.waitSend(5 * testTimeUnit)
	require.True(t, ok, "expected async report")
	require.NotNil(t, resp.GetViews())
	assert.Len(t, resp.GetViews().QueryViews, 1)
	assert.Equal(t, viewpb.QueryViewState_QueryViewStateReady, resp.GetViews().QueryViews[0].Meta.State)

	cancel()
	<-errCh
}

func TestPendingReports_CloseConcurrentWithUpdate(t *testing.T) {
	for i := 0; i < 100; i++ {
		pending := newPendingReports()
		started := make(chan struct{})
		done := make(chan struct{})
		var panicValue atomic.Value

		go func() {
			defer close(done)
			defer func() {
				if r := recover(); r != nil {
					panicValue.Store(r)
				}
			}()
			close(started)
			pending.Update(newTestQNView(1, int64(i+1), viewpb.QueryViewState_QueryViewStateReady))
		}()
		<-started
		pending.Close()
		<-done

		if value := panicValue.Load(); value != nil {
			t.Fatalf("pending report update panicked after close: %v", value)
		}
	}
}

func TestPendingReports_UpdateAfterCloseIgnored(t *testing.T) {
	pending := newPendingReports()
	pending.Close()
	pending.Update(newTestQNView(1, 1, viewpb.QueryViewState_QueryViewStateReady))

	protos, closing := pending.Drain()
	assert.Empty(t, protos)
	assert.False(t, closing)
}

func TestViewSyncServer_CloseRequest(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream := newMockServerStream(ctx)
	handler := newMockHandler()
	server := NewViewSyncServer(handler)

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.SyncQueryView(stream)
	}()

	// Send close request.
	stream.injectCloseRequest()

	// Expect close response.
	resp, ok := stream.waitSend(5 * testTimeUnit)
	require.True(t, ok, "expected close response")
	assert.NotNil(t, resp.GetClose())

	// SyncQueryView should return nil.
	err := <-errCh
	assert.Nil(t, err)
}

func TestViewSyncServer_StreamEOF(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream := newMockServerStream(ctx)
	handler := newMockHandler()
	server := NewViewSyncServer(handler)

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.SyncQueryView(stream)
	}()

	// Close the recv channel to simulate EOF.
	close(stream.recvCh)

	err := <-errCh
	assert.Nil(t, err)
}

func TestViewSyncServer_MultipleViews(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream := newMockServerStream(ctx)
	handler := newMockHandler()

	handler.applyFn = func(views []ApplyView) {
		for _, av := range views {
			av.OnReport(newTestQNView(
				av.View.(*qviews.QueryViewAtQueryNode).NodeID(),
				av.View.Version().QueryVersion,
				viewpb.QueryViewState_QueryViewStateReady,
			))
		}
	}

	server := NewViewSyncServer(handler)

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.SyncQueryView(stream)
	}()

	// Send batch of 3 views (different view keys).
	v1 := newTestQNView(1, 1, viewpb.QueryViewState_QueryViewStatePreparing)
	v2 := newTestQNView(2, 2, viewpb.QueryViewState_QueryViewStatePreparing)
	v3 := newTestQNView(3, 3, viewpb.QueryViewState_QueryViewStatePreparing)
	stream.injectViewsRequest(v1.IntoProto(), v2.IntoProto(), v3.IntoProto())

	// Expect response(s) containing all 3 reports (may be batched or split).
	var allViews []*viewpb.QueryViewOfShard
	require.Eventually(t, func() bool {
		resps := stream.collectSent()
		for _, r := range resps {
			if v := r.GetViews(); v != nil {
				allViews = append(allViews, v.QueryViews...)
			}
		}
		return len(allViews) >= 3
	}, 10*testTimeUnit, time.Millisecond)
	assert.Len(t, allViews, 3)

	cancel()
	<-errCh
}

func TestViewSyncServer_StreamingNodeView(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream := newMockServerStream(ctx)
	handler := newMockHandler()

	handler.applyFn = func(views []ApplyView) {
		for _, av := range views {
			av.OnReport(newTestSNView(
				av.View.Version().QueryVersion,
				viewpb.QueryViewState_QueryViewStateReady,
			))
		}
	}

	server := NewViewSyncServer(handler)

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.SyncQueryView(stream)
	}()

	// Send a streaming node view.
	view := newTestSNView(1, viewpb.QueryViewState_QueryViewStatePreparing)
	stream.injectViewsRequest(view.IntoProto())

	resp, ok := stream.waitSend(5 * testTimeUnit)
	require.True(t, ok, "expected sync report")
	assert.Len(t, resp.GetViews().QueryViews, 1)
	assert.NotNil(t, resp.GetViews().QueryViews[0].StreamingNode)

	cancel()
	<-errCh
}

func TestViewSyncServer_AsyncReportAfterContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	stream := newMockServerStream(ctx)
	handler := newMockHandler()

	var callbacks []func(qviews.QueryViewAtWorkNode)
	var cbMu sync.Mutex

	handler.applyFn = func(views []ApplyView) {
		cbMu.Lock()
		for _, av := range views {
			callbacks = append(callbacks, av.OnReport)
		}
		cbMu.Unlock()
	}

	server := NewViewSyncServer(handler)

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.SyncQueryView(stream)
	}()

	view := newTestQNView(1, 1, viewpb.QueryViewState_QueryViewStatePreparing)
	stream.injectViewsRequest(view.IntoProto())

	require.Eventually(t, func() bool {
		cbMu.Lock()
		defer cbMu.Unlock()
		return len(callbacks) > 0
	}, 5*testTimeUnit, time.Millisecond)

	// Cancel context first.
	cancel()
	<-errCh

	// Invoking OnReport after cancel should not panic (non-blocking skip).
	cbMu.Lock()
	cb := callbacks[0]
	cbMu.Unlock()

	readyView := newTestQNView(1, 1, viewpb.QueryViewState_QueryViewStateReady)
	assert.NotPanics(t, func() {
		cb(readyView)
	})
}

func TestPendingReports_Deduplication(t *testing.T) {
	pending := newPendingReports()

	// Update the same view key twice — only the latest state should be kept.
	pending.Update(newTestQNView(1, 1, viewpb.QueryViewState_QueryViewStatePreparing))
	pending.Update(newTestQNView(1, 1, viewpb.QueryViewState_QueryViewStateReady))

	protos, closing := pending.Drain()
	assert.False(t, closing)
	require.Len(t, protos, 1)
	assert.Equal(t, viewpb.QueryViewState_QueryViewStateReady, protos[0].Meta.State)
}

func TestPendingReports_CloseResponse(t *testing.T) {
	pending := newPendingReports()

	pending.Update(newTestQNView(1, 1, viewpb.QueryViewState_QueryViewStateReady))
	pending.SetCloseResponse()

	protos, closing := pending.Drain()
	assert.True(t, closing)
	assert.Len(t, protos, 1)
}

func TestViewSyncServer_EmptyApplyResult(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream := newMockServerStream(ctx)
	handler := newMockHandler()

	// Handler does not call OnReport — no reports.
	handler.applyFn = func(views []ApplyView) {}

	server := NewViewSyncServer(handler)

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.SyncQueryView(stream)
	}()

	view := newTestQNView(1, 1, viewpb.QueryViewState_QueryViewStatePreparing)
	stream.injectViewsRequest(view.IntoProto())

	// Give some time for processing.
	time.Sleep(3 * testTimeUnit)

	// No responses should have been sent.
	resps := stream.collectSent()
	assert.Empty(t, resps)

	assert.Equal(t, 1, handler.getApplyCalls())

	cancel()
	<-errCh
}

func (*mockHandler) TakeViewFeedback() qviews.ViewFeedbackWindow { return qviews.ViewFeedbackWindow{} }

func (*mockHandler) ViewFeedbackReady() <-chan struct{} { return nil }

func TestQueryViewSyncStreamIdentityMetadata(t *testing.T) {
	_, ok := DecodeQueryViewSyncStreamFromIncomingContext(context.Background())
	require.False(t, ok)

	ctx := EncodeQueryViewSyncStreamToOutgoingContext(context.Background(), 0, 1)
	_, ok = metadata.FromOutgoingContext(ctx)
	require.False(t, ok)

	ctx = EncodeQueryViewSyncStreamToOutgoingContext(context.Background(), 10, 0)
	_, ok = metadata.FromOutgoingContext(ctx)
	require.False(t, ok)

	outCtx := EncodeQueryViewSyncStreamToOutgoingContext(context.Background(), 10, 7)
	md, ok := metadata.FromOutgoingContext(outCtx)
	require.True(t, ok)
	inCtx := metadata.NewIncomingContext(context.Background(), md)
	id, ok := DecodeQueryViewSyncStreamFromIncomingContext(inCtx)
	require.True(t, ok)
	require.Equal(t, QueryViewSyncStreamIdentity{CoordEpoch: 10, Seq: 7}, id)

	badEpochMD := metadata.Pairs(queryViewSyncCoordEpochMetadataKey, "invalid", queryViewSyncStreamSeqMetadataKey, "7")
	_, ok = DecodeQueryViewSyncStreamFromIncomingContext(metadata.NewIncomingContext(context.Background(), badEpochMD))
	require.False(t, ok)

	badSeqMD := metadata.Pairs(queryViewSyncCoordEpochMetadataKey, "10", queryViewSyncStreamSeqMetadataKey, "invalid")
	_, ok = DecodeQueryViewSyncStreamFromIncomingContext(metadata.NewIncomingContext(context.Background(), badSeqMD))
	require.False(t, ok)
}

func TestViewSyncServer_StreamGenerationFencing(t *testing.T) {
	withStreamID := func(coordEpoch, seq uint64) context.Context {
		out := EncodeQueryViewSyncStreamToOutgoingContext(context.Background(), coordEpoch, seq)
		md, _ := metadata.FromOutgoingContext(out)
		return metadata.NewIncomingContext(context.Background(), md)
	}

	t.Run("superseded_stream_apply_rejected_and_cross_epoch_fenced", func(t *testing.T) {
		h := newMockHandler()
		var appliedVersions []int64
		var mu sync.Mutex
		h.applyFn = func(views []ApplyView) {
			mu.Lock()
			for _, v := range views {
				appliedVersions = append(appliedVersions, v.View.Version().QueryVersion)
			}
			mu.Unlock()
		}
		server := NewViewSyncServer(h)

		ctxA, cancelA := context.WithCancel(withStreamID(10, 1))
		defer cancelA()
		genA, supA, err := server.registerStream(ctxA)
		require.NoError(t, err)
		defer server.unregisterStream(supA)

		// New coordinator B (higher epoch=20, seq=1) takes over.
		ctxB, cancelB := context.WithCancel(withStreamID(20, 1))
		defer cancelB()
		streamB := newMockServerStream(ctxB)
		errChB := make(chan error, 1)
		go func() {
			errChB <- server.SyncQueryView(streamB)
		}()

		// Wait for stream B to supersede stream A.
		select {
		case <-supA:
		case <-time.After(time.Second):
			t.Fatal("expected stream B to supersede stream A")
		}

		// Stale stream A calling handleViewsRequest MUST be rejected without invoking handler.
		v1 := newTestQNView(1, 1, viewpb.QueryViewState_QueryViewStateUp)
		require.False(t, server.handleViewsRequest(genA, newPendingReports(), &viewpb.SyncQueryViewsRequest{
			QueryViews: []*viewpb.QueryViewOfShard{v1.IntoProto()},
		}))

		// Active stream B's views apply normally.
		v2 := newTestQNView(1, 2, viewpb.QueryViewState_QueryViewStateUp)
		streamB.injectViewsRequest(v2.IntoProto())
		require.Eventually(t, func() bool {
			return h.getApplyCalls() == 1
		}, time.Second, 5*time.Millisecond)
		mu.Lock()
		require.Equal(t, []int64{2}, appliedVersions)
		mu.Unlock()

		// Delayed reordered stream from old Coord A (lower epoch=10 EVEN with higher seq=99)
		// MUST be rejected without closing active stream B!
		errOldCoord := server.SyncQueryView(newMockServerStream(withStreamID(10, 99)))
		require.Equal(t, codes.Aborted, grpcstatus.Code(errOldCoord))

		// Same epoch with equal seq=1 MUST also be rejected without closing stream B.
		errSameSeq := server.SyncQueryView(newMockServerStream(withStreamID(20, 1)))
		require.Equal(t, codes.Aborted, grpcstatus.Code(errSameSeq))

		// Legacy untagged stream MUST be rejected once maxCoordEpoch > 0 without closing stream B.
		errUntagged := server.SyncQueryView(newMockServerStream(context.Background()))
		require.Equal(t, codes.Aborted, grpcstatus.Code(errUntagged))

		// Stream B stays active and can still apply views after all stale rejections.
		v3 := newTestQNView(1, 3, viewpb.QueryViewState_QueryViewStateDown)
		streamB.injectViewsRequest(v3.IntoProto())
		require.Eventually(t, func() bool {
			return h.getApplyCalls() == 2
		}, time.Second, 5*time.Millisecond)

		cancelB()
		<-errChB
	})

	t.Run("legacy_untagged_streams_allowed_when_no_epoch_registered", func(t *testing.T) {
		server := NewViewSyncServer(newMockHandler())
		gen1, sup1, err := server.registerStream(context.Background())
		require.NoError(t, err)
		defer server.unregisterStream(sup1)

		gen2, sup2, err := server.registerStream(context.Background())
		require.NoError(t, err)
		defer server.unregisterStream(sup2)
		require.Greater(t, gen2, gen1)
		<-sup1
	})

	t.Run("close_active_stream_blocks_delayed_open", func(t *testing.T) {
		server := NewViewSyncServer(newMockHandler())
		server.CloseActiveStream()
		err := server.SyncQueryView(newMockServerStream(context.Background()))
		require.Equal(t, codes.Aborted, grpcstatus.Code(err))
	})
}

func TestViewSyncServer_LegacyCoordTakeoverWithResolver(t *testing.T) {
	withStreamID := func(coordEpoch, seq uint64) context.Context {
		out := EncodeQueryViewSyncStreamToOutgoingContext(context.Background(), coordEpoch, seq)
		md, _ := metadata.FromOutgoingContext(out)
		return metadata.NewIncomingContext(context.Background(), md)
	}

	var (
		mu            sync.Mutex
		liveEpoch     uint64 = 10
		supportsEpoch        = true
		hasOwner             = true
		resolveErr    error
		resolveCalls  int
	)
	resolver := func(context.Context) (uint64, bool, bool, error) {
		mu.Lock()
		defer mu.Unlock()
		resolveCalls++
		return liveEpoch, supportsEpoch, hasOwner, resolveErr
	}
	setOwner := func(epoch uint64, cap bool, owner bool, err error) {
		mu.Lock()
		liveEpoch, supportsEpoch, hasOwner, resolveErr = epoch, cap, owner, err
		mu.Unlock()
	}

	h := newMockHandler()
	server := NewViewSyncServerWithCoordResolver(h, resolver)

	// 1. Upgraded Coord A (epoch=10, seq=1) connects and syncs with ZERO etcd resolver calls.
	ctxA, cancelA := context.WithCancel(withStreamID(10, 1))
	streamA := newMockServerStream(ctxA)
	errChA := make(chan error, 1)
	go func() { errChA <- server.SyncQueryView(streamA) }()
	streamA.injectViewsRequest(newTestQNView(1, 1, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
	require.Eventually(t, func() bool { return h.getApplyCalls() == 1 }, time.Second, 5*time.Millisecond)
	mu.Lock()
	require.Zero(t, resolveCalls, "upgraded streams must never invoke etcd resolver")
	mu.Unlock()
	cancelA()
	<-errChA

	// 2. While active Coord A still advertises capability (epoch=10, supportsEpoch=true, hasOwner=true),
	// an untagged stream MUST be rejected.
	err := server.SyncQueryView(newMockServerStream(context.Background()))
	require.Equal(t, codes.Aborted, grpcstatus.Code(err))

	// 3. When no active coordinator exists in etcd (epoch=0, supportsEpoch=false, hasOwner=false),
	// an untagged stream MUST be rejected.
	setOwner(0, false, false, nil)
	err = server.SyncQueryView(newMockServerStream(context.Background()))
	require.Equal(t, codes.Aborted, grpcstatus.Code(err))

	// 4. When resolver fails (etcd error), untagged stream fails closed with Unavailable.
	setOwner(0, false, false, errors.New("etcd unavailable"))
	err = server.SyncQueryView(newMockServerStream(context.Background()))
	require.Equal(t, codes.Unavailable, grpcstatus.Code(err))

	// 5. Legacy Coord B legitimately wins election (liveEpoch=20, supportsEpoch=false, hasOwner=true)
	// and connects untagged -> MUST succeed and sync!
	setOwner(20, false, true, nil)
	ctxB1, cancelB1 := context.WithCancel(context.Background())
	streamB1 := newMockServerStream(ctxB1)
	errChB1 := make(chan error, 1)
	go func() { errChB1 <- server.SyncQueryView(streamB1) }()
	streamB1.injectViewsRequest(newTestQNView(1, 2, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
	require.Eventually(t, func() bool { return h.getApplyCalls() == 2 }, time.Second, 5*time.Millisecond)

	// 6. Stale upgraded Coord A (epoch=10, seq=99) arriving late MUST be rejected
	// without closing legacy Coord B's active stream!
	err = server.SyncQueryView(newMockServerStream(withStreamID(10, 99)))
	require.Equal(t, codes.Aborted, grpcstatus.Code(err))
	streamB1.injectViewsRequest(newTestQNView(1, 3, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
	require.Eventually(t, func() bool { return h.getApplyCalls() == 3 }, time.Second, 5*time.Millisecond)
	cancelB1()
	<-errChB1

	// 7. Legacy Coord B disconnects and reconnects untagged on same epoch=20 -> MUST succeed!
	ctxB2, cancelB2 := context.WithCancel(context.Background())
	streamB2 := newMockServerStream(ctxB2)
	errChB2 := make(chan error, 1)
	go func() { errChB2 <- server.SyncQueryView(streamB2) }()
	streamB2.injectViewsRequest(newTestQNView(1, 4, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
	require.Eventually(t, func() bool { return h.getApplyCalls() == 4 }, time.Second, 5*time.Millisecond)
	cancelB2()
	<-errChB2

	// 8. Upgraded Coord C wins election (liveEpoch=30, supportsEpoch=true, hasOwner=true):
	// dead legacy Coord B trying to reconnect untagged BEFORE C opens its first stream
	// MUST be rejected immediately!
	setOwner(30, true, true, nil)
	err = server.SyncQueryView(newMockServerStream(context.Background()))
	require.Equal(t, codes.Aborted, grpcstatus.Code(err))

	// 9. Upgraded Coord C (epoch=30, seq=1) connects and syncs normally.
	ctxC, cancelC := context.WithCancel(withStreamID(30, 1))
	streamC := newMockServerStream(ctxC)
	errChC := make(chan error, 1)
	go func() { errChC <- server.SyncQueryView(streamC) }()
	streamC.injectViewsRequest(newTestQNView(1, 5, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
	require.Eventually(t, func() bool { return h.getApplyCalls() == 5 }, time.Second, 5*time.Millisecond)

	// 10. A stale resolver lookup returning liveEpoch < maxCoordEpoch (e.g. 20 < 30)
	// MUST be rejected without closing active stream C.
	setOwner(20, false, true, nil)
	err = server.SyncQueryView(newMockServerStream(context.Background()))
	require.Equal(t, codes.Aborted, grpcstatus.Code(err))

	cancelC()
	<-errChC
}

func TestViewSyncServer_DualLegacyNonPreemptionAndFloorAdvancement(t *testing.T) {
	withStreamID := func(coordEpoch, seq uint64) context.Context {
		out := EncodeQueryViewSyncStreamToOutgoingContext(context.Background(), coordEpoch, seq)
		md, _ := metadata.FromOutgoingContext(out)
		return metadata.NewIncomingContext(context.Background(), md)
	}

	t.Run("dual_legacy_neither_preempts_nor_locks_out_and_both_revoked_on_advance", func(t *testing.T) {
		h := newMockHandler()
		var applied []int64
		var mu sync.Mutex
		h.applyFn = func(views []ApplyView) {
			mu.Lock()
			for _, v := range views {
				applied = append(applied, v.View.Version().QueryVersion)
			}
			mu.Unlock()
		}
		var (
			ownerMu       sync.Mutex
			liveEpoch     uint64 = 40
			supportsEpoch        = false
			hasOwner             = true
		)
		server := NewViewSyncServerWithCoordResolver(h, func(context.Context) (uint64, bool, bool, error) {
			ownerMu.Lock()
			defer ownerMu.Unlock()
			return liveEpoch, supportsEpoch, hasOwner, nil
		})

		// Ordering (a): stale legacy B arrives first reading D's (40, false, true);
		// legitimate legacy D arriving second MUST NOT be locked out and MUST apply cleanly!
		ctxB, cancelB := context.WithCancel(context.Background())
		defer cancelB()
		streamB := newMockServerStream(ctxB)
		errChB := make(chan error, 1)
		go func() { errChB <- server.SyncQueryView(streamB) }()
		streamB.injectViewsRequest(newTestQNView(1, 1, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Eventually(t, func() bool { return h.getApplyCalls() == 1 }, time.Second, 5*time.Millisecond)

		ctxD, cancelD := context.WithCancel(context.Background())
		streamD := newMockServerStream(ctxD)
		errChD := make(chan error, 1)
		go func() { errChD <- server.SyncQueryView(streamD) }()
		streamD.injectViewsRequest(newTestQNView(1, 2, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Eventually(t, func() bool { return h.getApplyCalls() == 2 }, time.Second, 5*time.Millisecond)

		// D disconnects and reconnects cleanly while B is still open!
		cancelD()
		<-errChD
		ctxD2, cancelD2 := context.WithCancel(context.Background())
		defer cancelD2()
		streamD2 := newMockServerStream(ctxD2)
		errChD2 := make(chan error, 1)
		go func() { errChD2 <- server.SyncQueryView(streamD2) }()
		streamD2.injectViewsRequest(newTestQNView(1, 3, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Eventually(t, func() bool { return h.getApplyCalls() == 3 }, time.Second, 5*time.Millisecond)

		// Ordering (b): B2 connects while D2 is already active -> D2 is NOT closed and continues applying!
		ctxB2, cancelB2 := context.WithCancel(context.Background())
		defer cancelB2()
		streamB2 := newMockServerStream(ctxB2)
		errChB2 := make(chan error, 1)
		go func() { errChB2 <- server.SyncQueryView(streamB2) }()
		streamB2.injectViewsRequest(newTestQNView(1, 4, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Eventually(t, func() bool { return h.getApplyCalls() == 4 }, time.Second, 5*time.Millisecond)

		streamD2.injectViewsRequest(newTestQNView(1, 5, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Eventually(t, func() bool { return h.getApplyCalls() == 5 }, time.Second, 5*time.Millisecond)
		mu.Lock()
		require.Equal(t, []int64{1, 2, 3, 4, 5}, applied)
		mu.Unlock()

		// Ordering (c): Empty snapshot (45, false, false) revokes ALL legacy streams (B, D2, B2) at once!
		ownerMu.Lock()
		liveEpoch, supportsEpoch, hasOwner = 45, false, false
		ownerMu.Unlock()
		server.AdvanceObservedCoord(45, false, false)

		streamB.injectViewsRequest(newTestQNView(1, 6, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Equal(t, codes.Aborted, grpcstatus.Code(<-errChB))
		streamD2.injectViewsRequest(newTestQNView(1, 7, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Equal(t, codes.Aborted, grpcstatus.Code(<-errChD2))
		streamB2.injectViewsRequest(newTestQNView(1, 8, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Equal(t, codes.Aborted, grpcstatus.Code(<-errChB2))
		require.Equal(t, 5, h.getApplyCalls())

		// Upgraded C (50, 1) connects as the sole fenced stream and applies cleanly.
		ctxC, cancelC := context.WithCancel(withStreamID(50, 1))
		streamC := newMockServerStream(ctxC)
		errChC := make(chan error, 1)
		go func() { errChC <- server.SyncQueryView(streamC) }()
		streamC.injectViewsRequest(newTestQNView(1, 9, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Eventually(t, func() bool { return h.getApplyCalls() == 6 }, time.Second, 5*time.Millisecond)
		cancelC()
		<-errChC
	})

	t.Run("paused_legacy_open_and_active_stream_revoked_before_upgraded_C_connects", func(t *testing.T) {
		h := newMockHandler()
		var (
			mu            sync.Mutex
			liveEpoch     uint64 = 20
			supportsEpoch        = false
			hasOwner             = true
			pauseNext            = false
			pausedCh             = make(chan struct{})
			releaseCh            = make(chan struct{})
		)
		server := NewViewSyncServerWithCoordResolver(h, func(context.Context) (uint64, bool, bool, error) {
			mu.Lock()
			e, sup, owner, pause := liveEpoch, supportsEpoch, hasOwner, pauseNext
			if pause {
				pauseNext = false
			}
			mu.Unlock()
			if pause {
				close(pausedCh)
				<-releaseCh
			}
			return e, sup, owner, nil
		})

		// Active legacy stream B1 opens at (20, false, true).
		ctxB1, cancelB1 := context.WithCancel(context.Background())
		defer cancelB1()
		streamB1 := newMockServerStream(ctxB1)
		errChB1 := make(chan error, 1)
		go func() { errChB1 <- server.SyncQueryView(streamB1) }()
		streamB1.injectViewsRequest(newTestQNView(1, 1, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Eventually(t, func() bool { return h.getApplyCalls() == 1 }, time.Second, 5*time.Millisecond)

		// Second legacy B2 calls resolver, gets (20, false, true), and pauses BEFORE applyMu!
		mu.Lock()
		pauseNext = true
		mu.Unlock()
		errChB2 := make(chan error, 1)
		go func() { errChB2 <- server.SyncQueryView(newMockServerStream(context.Background())) }()
		<-pausedCh

		// Upgraded Coord C (30, true, true) wins election in etcd (BEFORE C connects):
		// AdvanceObservedCoord advances floor to (30, true, true) and revokes B1 immediately!
		mu.Lock()
		liveEpoch, supportsEpoch, hasOwner = 30, true, true
		mu.Unlock()
		server.AdvanceObservedCoord(30, true, true)

		// Active stream B1 cannot apply views anymore (rejected with Aborted).
		streamB1.injectViewsRequest(newTestQNView(1, 2, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Equal(t, codes.Aborted, grpcstatus.Code(<-errChB1))
		require.Equal(t, 1, h.getApplyCalls())

		// Paused B2 resumes with stale (20, false, true) -> MUST be rejected with Aborted!
		close(releaseCh)
		require.Equal(t, codes.Aborted, grpcstatus.Code(<-errChB2))

		// Upgraded Coord C (30, 1) connects and applies cleanly; delayed B is still rejected.
		ctxC, cancelC := context.WithCancel(withStreamID(30, 1))
		streamC := newMockServerStream(ctxC)
		errChC := make(chan error, 1)
		go func() { errChC <- server.SyncQueryView(streamC) }()
		streamC.injectViewsRequest(newTestQNView(1, 3, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Eventually(t, func() bool { return h.getApplyCalls() == 2 }, time.Second, 5*time.Millisecond)
		require.Equal(t, codes.Aborted, grpcstatus.Code(server.SyncQueryView(newMockServerStream(context.Background()))))

		// Zero-epoch AdvanceObservedCoord MUST be a strict no-op while C is active:
		// activeStreamGen, activeClose, maxStreamSeq, and maxCoordEpoch stay unchanged
		// and stream C continues applying views.
		server.stateMu.Lock()
		genBefore := server.activeStreamGen
		closeBefore := server.activeClose
		seqBefore := server.maxStreamSeq
		epochBefore := server.maxCoordEpoch
		server.stateMu.Unlock()

		server.AdvanceObservedCoord(0, false, false)
		server.AdvanceObservedCoord(0, true, true)

		server.stateMu.Lock()
		require.Equal(t, genBefore, server.activeStreamGen)
		require.Equal(t, closeBefore, server.activeClose)
		require.Equal(t, seqBefore, server.maxStreamSeq)
		require.Equal(t, epochBefore, server.maxCoordEpoch)
		server.stateMu.Unlock()

		streamC.injectViewsRequest(newTestQNView(1, 4, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Eventually(t, func() bool { return h.getApplyCalls() == 3 }, time.Second, 5*time.Millisecond)

		cancelC()
		<-errChC

		// Advancing to a higher legacy epoch (50, false, true) rejects a stale untagged liveEpoch (40 < 50).
		server.AdvanceObservedCoord(50, false, true)
		mu.Lock()
		liveEpoch, supportsEpoch, hasOwner = 40, false, true
		mu.Unlock()
		require.Equal(t, codes.Aborted, grpcstatus.Code(server.SyncQueryView(newMockServerStream(context.Background()))))
	})

	t.Run("empty_snapshot_and_probes_revoke_active_legacy_and_block_stale_streams", func(t *testing.T) {
		h := newMockHandler()
		var (
			mu            sync.Mutex
			liveEpoch     uint64 = 20
			supportsEpoch        = false
			hasOwner             = true
			pauseNext            = false
			pausedCh             = make(chan struct{})
			releaseCh            = make(chan struct{})
		)
		server := NewViewSyncServerWithCoordResolver(h, func(context.Context) (uint64, bool, bool, error) {
			mu.Lock()
			e, sup, owner, pause := liveEpoch, supportsEpoch, hasOwner, pauseNext
			if pause {
				pauseNext = false
			}
			mu.Unlock()
			if pause {
				close(pausedCh)
				<-releaseCh
			}
			return e, sup, owner, nil
		})

		// 1. Active legacy B1 (20, false, true) + paused B2 reading (20, false, true).
		ctxB1, cancelB1 := context.WithCancel(context.Background())
		defer cancelB1()
		streamB1 := newMockServerStream(ctxB1)
		errChB1 := make(chan error, 1)
		go func() { errChB1 <- server.SyncQueryView(streamB1) }()
		streamB1.injectViewsRequest(newTestQNView(1, 1, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Eventually(t, func() bool { return h.getApplyCalls() == 1 }, time.Second, 5*time.Millisecond)

		mu.Lock()
		pauseNext = true
		mu.Unlock()
		errChB2 := make(chan error, 1)
		go func() { errChB2 <- server.SyncQueryView(newMockServerStream(context.Background())) }()
		<-pausedCh

		// Delayed initial empty Get / post-compaction empty snapshot at rev=25 (hasOwner=false)
		// revokes active B1, rejects paused B2, rejects stale tagged (20, 2), and refuses to
		// treat rev=25 as a legacy owner!
		server.AdvanceObservedCoord(25, false, false)

		streamB1.injectViewsRequest(newTestQNView(1, 2, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Equal(t, codes.Aborted, grpcstatus.Code(<-errChB1))
		require.Equal(t, 1, h.getApplyCalls())

		close(releaseCh)
		require.Equal(t, codes.Aborted, grpcstatus.Code(<-errChB2))
		require.Equal(t, codes.Aborted, grpcstatus.Code(server.SyncQueryView(newMockServerStream(withStreamID(20, 2)))))

		// Untagged stream at rev=25 with hasOwner=false (and even a stale resolver returning
		// (25, false, true)) MUST be rejected because rev=25 has ownerRequiresEpoch=true!
		mu.Lock()
		liveEpoch, supportsEpoch, hasOwner = 25, false, false
		mu.Unlock()
		require.Equal(t, codes.Aborted, grpcstatus.Code(server.SyncQueryView(newMockServerStream(context.Background()))))
		mu.Lock()
		liveEpoch, supportsEpoch, hasOwner = 25, false, true
		mu.Unlock()
		require.Equal(t, codes.Aborted, grpcstatus.Code(server.SyncQueryView(newMockServerStream(context.Background()))))

		// 2. Subsequent higher-epoch legacy D (30, false, true) connects cleanly.
		mu.Lock()
		liveEpoch, supportsEpoch, hasOwner = 30, false, true
		mu.Unlock()
		ctxD, cancelD := context.WithCancel(context.Background())
		defer cancelD()
		streamD := newMockServerStream(ctxD)
		errChD := make(chan error, 1)
		go func() { errChD <- server.SyncQueryView(streamD) }()
		streamD.injectViewsRequest(newTestQNView(1, 3, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Eventually(t, func() bool { return h.getApplyCalls() == 2 }, time.Second, 5*time.Millisecond)

		// Empty probe (LookupActiveCoordEpoch -> rev=35, hasOwner=false) while D is STILL ACTIVE
		// MUST advance floor to 35 and revoke active D immediately!
		mu.Lock()
		liveEpoch, supportsEpoch, hasOwner = 35, false, false
		mu.Unlock()
		require.Equal(t, codes.Aborted, grpcstatus.Code(server.SyncQueryView(newMockServerStream(context.Background()))))
		streamD.injectViewsRequest(newTestQNView(1, 4, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Equal(t, codes.Aborted, grpcstatus.Code(<-errChD))
		require.Equal(t, 2, h.getApplyCalls())

		// 3. Subsequent legacy E (40, false, true) connects cleanly, then an upgraded probe
		// (rev=45, supportsEpoch=true, hasOwner=true) while E is STILL ACTIVE MUST revoke E!
		mu.Lock()
		liveEpoch, supportsEpoch, hasOwner = 40, false, true
		mu.Unlock()
		ctxE, cancelE := context.WithCancel(context.Background())
		defer cancelE()
		streamE := newMockServerStream(ctxE)
		errChE := make(chan error, 1)
		go func() { errChE <- server.SyncQueryView(streamE) }()
		streamE.injectViewsRequest(newTestQNView(1, 5, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Eventually(t, func() bool { return h.getApplyCalls() == 3 }, time.Second, 5*time.Millisecond)

		mu.Lock()
		liveEpoch, supportsEpoch, hasOwner = 45, true, true
		mu.Unlock()
		require.Equal(t, codes.Aborted, grpcstatus.Code(server.SyncQueryView(newMockServerStream(context.Background()))))
		streamE.injectViewsRequest(newTestQNView(1, 6, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Equal(t, codes.Aborted, grpcstatus.Code(<-errChE))
		require.Equal(t, 3, h.getApplyCalls())

		// 4. Upgraded successor C (45, 1) connects cleanly after the probe.
		ctxC, cancelC := context.WithCancel(withStreamID(45, 1))
		streamC := newMockServerStream(ctxC)
		errChC := make(chan error, 1)
		go func() { errChC <- server.SyncQueryView(streamC) }()
		streamC.injectViewsRequest(newTestQNView(1, 7, viewpb.QueryViewState_QueryViewStatePreparing).IntoProto())
		require.Eventually(t, func() bool { return h.getApplyCalls() == 4 }, time.Second, 5*time.Millisecond)
		cancelC()
		<-errChC
	})
}
