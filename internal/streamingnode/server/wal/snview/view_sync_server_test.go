package snview

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	serviceinterceptor "github.com/milvus-io/milvus/internal/util/streamingutil/service/interceptor"
	streamingstatus "github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	worknodehandler "github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestPChannelViewSyncServerRejectsUnavailableWAL(t *testing.T) {
	server := NewPChannelViewSyncServer(&fakeViewSyncWALManager{
		err: streamingstatus.NewChannelNotExist("p0"),
	})
	stream := newTestSyncQueryViewServerStream(newIncomingViewSyncContext(types.PChannelInfo{
		Name:       "p0",
		Term:       1,
		AccessMode: types.AccessModeRW,
	}))

	err := server.SyncQueryView(stream)

	require.Error(t, err)
	streamingErr := streamingstatus.AsStreamingError(err)
	require.True(t, streamingErr.IsWrongStreamingNode())
	require.Same(t, server.walManager.(*fakeViewSyncWALManager).err, err) // wire encoding belongs to the interceptor
}

func TestPChannelViewSyncServerClosesStreamWhenWALCloses(t *testing.T) {
	walDone := make(chan struct{})
	server := NewPChannelViewSyncServer(&fakeViewSyncWALManager{
		wal: fakeViewSyncWAL{unavailable: walDone},
	})
	stream := newTestSyncQueryViewServerStream(newIncomingViewSyncContext(types.PChannelInfo{
		Name:       "p0",
		Term:       1,
		AccessMode: types.AccessModeRW,
	}))

	done := make(chan error, 1)
	go func() {
		done <- server.SyncQueryView(stream)
	}()
	<-stream.recvStarted

	close(walDone)

	select {
	case resp := <-stream.sendCh:
		require.NotNil(t, resp.GetClose())
	case <-time.After(time.Second):
		t.Fatal("expected sync stream close response after WAL closed")
	}
	close(stream.recvCh)
	require.NoError(t, <-done)
}

func TestPChannelViewSyncServerUsesWrappedWALProvider(t *testing.T) {
	walDone := make(chan struct{})
	raw := fakeViewSyncWAL{unavailable: walDone}
	server := NewPChannelViewSyncServer(&fakeViewSyncWALManager{
		wal: wrappedTestWAL{WAL: raw, raw: raw},
	})
	stream := newTestSyncQueryViewServerStream(newIncomingViewSyncContext(types.PChannelInfo{
		Name:       "p0",
		Term:       1,
		AccessMode: types.AccessModeRW,
	}))

	done := make(chan error, 1)
	go func() {
		done <- server.SyncQueryView(stream)
	}()
	select {
	case <-stream.recvStarted:
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("expected sync stream to start")
	}

	close(walDone)

	select {
	case resp := <-stream.sendCh:
		require.NotNil(t, resp.GetClose())
	case <-time.After(time.Second):
		t.Fatal("expected sync stream close response after WAL closed")
	}
	close(stream.recvCh)
	require.NoError(t, <-done)
}

func newIncomingViewSyncContext(pchannel types.PChannelInfo) context.Context {
	outgoingCtx := worknodehandler.EncodeQueryViewPChannelToOutgoingContext(context.Background(), pchannel)
	md, _ := metadata.FromOutgoingContext(outgoingCtx)
	return metadata.NewIncomingContext(context.Background(), md)
}

type fakeViewSyncWALManager struct {
	wal wal.WAL
	err error
}

func (m *fakeViewSyncWALManager) Open(context.Context, types.PChannelInfo) error {
	return nil
}

func (m *fakeViewSyncWALManager) GetAvailableWAL(types.PChannelInfo) (wal.WAL, error) {
	return m.wal, m.err
}

func (m *fakeViewSyncWALManager) GetAvailableRawWALByPChannel(string) (wal.WAL, error) {
	return nil, nil
}

func (m *fakeViewSyncWALManager) Metrics() (*types.StreamingNodeMetrics, error) {
	return &types.StreamingNodeMetrics{}, nil
}

func (m *fakeViewSyncWALManager) Remove(context.Context, types.PChannelInfo) error {
	return nil
}

func (m *fakeViewSyncWALManager) Close() {}

type fakeViewSyncWAL struct {
	wal.WAL
	unavailable <-chan struct{}
}

func (w fakeViewSyncWAL) Unavailable() <-chan struct{} {
	return w.unavailable
}

func (w fakeViewSyncWAL) QueryViewHandler() worknodehandler.QueryViewHandler {
	return fakeViewSyncQueryViewHandler{}
}

type wrappedTestWAL struct {
	wal.WAL
	raw wal.WAL
}

func (w wrappedTestWAL) UnwrapWAL() wal.WAL {
	return w.raw
}

type fakeViewSyncQueryViewHandler struct{}

func (fakeViewSyncQueryViewHandler) ApplyViews([]worknodehandler.ApplyView) {}

type testSyncQueryViewServerStream struct {
	ctx         context.Context
	sendCh      chan *viewpb.SyncResponse
	recvCh      chan *viewpb.SyncRequest
	recvStarted chan struct{}
	recvOnce    sync.Once
}

func newTestSyncQueryViewServerStream(ctx context.Context) *testSyncQueryViewServerStream {
	return &testSyncQueryViewServerStream{
		ctx:         ctx,
		sendCh:      make(chan *viewpb.SyncResponse, 8),
		recvCh:      make(chan *viewpb.SyncRequest, 8),
		recvStarted: make(chan struct{}),
	}
}

func (s *testSyncQueryViewServerStream) Send(resp *viewpb.SyncResponse) error {
	s.sendCh <- resp
	return nil
}

func (s *testSyncQueryViewServerStream) Recv() (*viewpb.SyncRequest, error) {
	s.recvOnce.Do(func() {
		close(s.recvStarted)
	})
	req, ok := <-s.recvCh
	if !ok {
		return nil, io.EOF
	}
	return req, nil
}

func (s *testSyncQueryViewServerStream) SetHeader(metadata.MD) error  { return nil }
func (s *testSyncQueryViewServerStream) SendHeader(metadata.MD) error { return nil }
func (s *testSyncQueryViewServerStream) SetTrailer(metadata.MD)       {}
func (s *testSyncQueryViewServerStream) Context() context.Context     { return s.ctx }
func (s *testSyncQueryViewServerStream) SendMsg(interface{}) error    { return nil }
func (s *testSyncQueryViewServerStream) RecvMsg(interface{}) error    { return nil }

func TestViewSyncTransportUsesViewErrorProtocol(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failure error
		code    viewpb.ViewCode
	}{
		{"missing WAL", streamingstatus.NewChannelNotExist("p0"), viewpb.ViewCode_VIEW_CODE_NOT_PRIMARY},
		{"old term", streamingstatus.NewUnmatchedChannelTerm("p0", 1, 2), viewpb.ViewCode_VIEW_CODE_NOT_PRIMARY},
		{"closed manager", streamingstatus.NewOnShutdownError("closed"), viewpb.ViewCode_VIEW_CODE_ON_SHUTDOWN},
	} {
		mockey.PatchConvey(tc.name, t, func() {
			mockey.Mock((*fakeViewSyncWALManager).GetAvailableWAL).Return(nil, tc.failure).Build()
			listener := bufconn.Listen(1024 * 1024)
			server := grpc.NewServer(grpc.StreamInterceptor(serviceinterceptor.NewServiceStreamServerInterceptor()))
			viewpb.RegisterViewSyncServiceServer(server, NewPChannelViewSyncServer(&fakeViewSyncWALManager{}))
			go func() { _ = server.Serve(listener) }()
			defer server.Stop()
			defer listener.Close()
			conn, err := grpc.NewClient("passthrough:///view-sync", grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
				grpc.WithStreamInterceptor(serviceinterceptor.NewServiceStreamClientInterceptor(typeutil.StreamingNodeRole)))
			require.NoError(t, err)
			defer conn.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ctx = worknodehandler.EncodeQueryViewPChannelToOutgoingContext(ctx, types.PChannelInfo{Name: "p0", Term: 1, AccessMode: types.AccessModeRW})
			stream, err := viewpb.NewViewSyncServiceClient(conn).SyncQueryView(ctx)
			require.NoError(t, err)
			_, err = stream.Recv()
			require.Error(t, err)
			require.Equal(t, tc.code, viewerror.AsViewError(err).Code)
			for _, detail := range grpcstatus.Convert(err).Details() {
				_, isStreaming := detail.(*streamingpb.StreamingError)
				require.False(t, isStreaming)
			}
		})
	}
}

func (fakeViewSyncQueryViewHandler) TakeViewFeedback() qviews.ViewFeedbackWindow {
	return qviews.ViewFeedbackWindow{}
}

func (fakeViewSyncQueryViewHandler) ViewFeedbackReady() <-chan struct{} { return nil }

type handlerBackedViewSyncWAL struct {
	wal.WAL
	unavailable <-chan struct{}
	handler     worknodehandler.QueryViewHandler
}

func (w *handlerBackedViewSyncWAL) Unavailable() <-chan struct{} {
	return w.unavailable
}

func (w *handlerBackedViewSyncWAL) QueryViewHandler() worknodehandler.QueryViewHandler {
	return w.handler
}

type blockingRecvSyncStream struct {
	*testSyncQueryViewServerStream
	blockAfterRecv <-chan struct{}
	onRecvReturned func()
}

func (s *blockingRecvSyncStream) Recv() (*viewpb.SyncRequest, error) {
	req, err := s.testSyncQueryViewServerStream.Recv()
	if err == nil && s.blockAfterRecv != nil {
		if s.onRecvReturned != nil {
			s.onRecvReturned()
		}
		<-s.blockAfterRecv
	}
	return req, err
}

func TestPChannelViewSyncServerFencesStaleStreamReplayAndCallbackOverwrite(t *testing.T) {
	const (
		pchannel = "p0"
		vchannel = "p0_100v0"
		collID   = int64(100)
	)
	newStreamCtx := func(clientID string, seq uint64) context.Context {
		out := worknodehandler.EncodeQueryViewPChannelToOutgoingContext(context.Background(), types.PChannelInfo{
			Name:       pchannel,
			Term:       1,
			AccessMode: types.AccessModeRW,
		})
		out = worknodehandler.EncodeQueryViewSyncStreamToOutgoingContext(out, clientID, seq)
		md, _ := metadata.FromOutgoingContext(out)
		return metadata.NewIncomingContext(context.Background(), md)
	}
	makeSNProto := func(sv, qv int64, loadVer uint64, state viewpb.QueryViewState, preempt bool) *viewpb.QueryViewOfShard {
		pb := &viewpb.QueryViewOfShard{
			Meta: &viewpb.QueryViewMeta{
				CollectionId:    collID,
				ReplicaId:       1,
				Vchannel:        vchannel,
				LoadInfoVersion: loadVer,
				Version: &viewpb.QueryViewVersion{
					DataVersion:  &viewpb.DataVersion{StreamingVersion: sv},
					QueryVersion: qv,
				},
				State: state,
			},
			StreamingNode: &viewpb.QueryViewOfStreamingNode{},
		}
		if preempt {
			pb.Meta.Control = &viewpb.QueryViewControl{PreemptServingLease: true}
		}
		return pb
	}
	waitReportState := func(t *testing.T, stream *testSyncQueryViewServerStream, qv int64, want viewpb.QueryViewState) {
		t.Helper()
		deadline := time.After(3 * time.Second)
		for {
			select {
			case resp := <-stream.sendCh:
				for _, v := range resp.GetViews().GetQueryViews() {
					if v.GetMeta().GetVersion().GetQueryVersion() == qv && v.GetMeta().GetState() == want {
						return
					}
				}
			case <-deadline:
				t.Fatalf("timed out waiting for qv=%d state=%v", qv, want)
			}
		}
	}

	t.Run("stale_stream_v1_up_cannot_resurrect_after_v1_dropped", func(t *testing.T) {
		cat := newMockCatalog()
		resMgr := newMockResourceManager()
		h := recoverSNQueryViewHandler(t.Context(), pchannel, cat, resMgr, nil)
		h.leaseDuration = 0
		t.Cleanup(h.CloseForHandoff)

		walDone := make(chan struct{})
		defer close(walDone)
		server := NewPChannelViewSyncServer(&fakeViewSyncWALManager{
			wal: &handlerBackedViewSyncWAL{unavailable: walDone, handler: h},
		})

		// Stream A receives V1 Up and pauses RIGHT BEFORE entering ApplyViews.
		streamAPaused := make(chan struct{})
		releaseStreamA := make(chan struct{})
		var pauseOnce sync.Once
		streamABase := newTestSyncQueryViewServerStream(newStreamCtx("coord-1", 1))
		streamA := &blockingRecvSyncStream{
			testSyncQueryViewServerStream: streamABase,
			blockAfterRecv:                releaseStreamA,
			onRecvReturned:                func() { pauseOnce.Do(func() { close(streamAPaused) }) },
		}
		errChA := make(chan error, 1)
		go func() {
			errChA <- server.SyncQueryView(streamA)
		}()
		<-streamABase.recvStarted

		// Inject stale V1 Up into Stream A and wait until Recv returned (paused before handleViewsRequest).
		streamABase.recvCh <- &viewpb.SyncRequest{
			Request: &viewpb.SyncRequest_Views{
				Views: &viewpb.SyncQueryViewsRequest{
					QueryViews: []*viewpb.QueryViewOfShard{
						makeSNProto(1, 1, 1, viewpb.QueryViewState_QueryViewStateUp, false),
					},
				},
			},
		}
		<-streamAPaused

		// Stream B connects on the same writer term (superseding Stream A) and drives:
		// V1 Preparing -> Ready -> Up, V2 Preparing -> Ready -> Up, V1 Down -> Dropped.
		streamB := newTestSyncQueryViewServerStream(newStreamCtx("coord-1", 2))
		errChB := make(chan error, 1)
		go func() {
			errChB <- server.SyncQueryView(streamB)
		}()
		<-streamB.recvStarted

		v1Key := qviews.QueryViewKey{
			ShardID:          qviews.ShardID{ReplicaID: 1, VChannel: vchannel},
			QueryViewVersion: qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 1}, QueryVersion: 1},
		}
		v2Key := qviews.QueryViewKey{
			ShardID:          qviews.ShardID{ReplicaID: 1, VChannel: vchannel},
			QueryViewVersion: qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 2}, QueryVersion: 2},
		}

		// Drive V1 Preparing -> Ready -> Up on Stream B.
		streamB.recvCh <- &viewpb.SyncRequest{Request: &viewpb.SyncRequest_Views{Views: &viewpb.SyncQueryViewsRequest{
			QueryViews: []*viewpb.QueryViewOfShard{makeSNProto(1, 1, 1, viewpb.QueryViewState_QueryViewStatePreparing, false)},
		}}}
		var reqV1 AcquireResource
		require.Eventually(t, func() bool {
			var ok bool
			reqV1, ok = resMgr.getAcquired(v1Key)
			return ok
		}, 2*time.Second, 5*time.Millisecond)
		reqV1.OnReady()
		waitReportState(t, streamB, 1, viewpb.QueryViewState_QueryViewStateReady)

		streamB.recvCh <- &viewpb.SyncRequest{Request: &viewpb.SyncRequest_Views{Views: &viewpb.SyncQueryViewsRequest{
			QueryViews: []*viewpb.QueryViewOfShard{makeSNProto(1, 1, 1, viewpb.QueryViewState_QueryViewStateUp, false)},
		}}}
		waitReportState(t, streamB, 1, viewpb.QueryViewState_QueryViewStateUp)

		// Drive V2 Preparing -> Ready -> Up on Stream B.
		streamB.recvCh <- &viewpb.SyncRequest{Request: &viewpb.SyncRequest_Views{Views: &viewpb.SyncQueryViewsRequest{
			QueryViews: []*viewpb.QueryViewOfShard{makeSNProto(2, 2, 2, viewpb.QueryViewState_QueryViewStatePreparing, false)},
		}}}
		var reqV2 AcquireResource
		require.Eventually(t, func() bool {
			var ok bool
			reqV2, ok = resMgr.getAcquired(v2Key)
			return ok
		}, 2*time.Second, 5*time.Millisecond)
		reqV2.OnReady()
		waitReportState(t, streamB, 2, viewpb.QueryViewState_QueryViewStateReady)

		streamB.recvCh <- &viewpb.SyncRequest{Request: &viewpb.SyncRequest_Views{Views: &viewpb.SyncQueryViewsRequest{
			QueryViews: []*viewpb.QueryViewOfShard{makeSNProto(2, 2, 2, viewpb.QueryViewState_QueryViewStateUp, false)},
		}}}
		waitReportState(t, streamB, 2, viewpb.QueryViewState_QueryViewStateUp)

		// Retire V1 via Down -> Dropped on Stream B.
		streamB.recvCh <- &viewpb.SyncRequest{Request: &viewpb.SyncRequest_Views{Views: &viewpb.SyncQueryViewsRequest{
			QueryViews: []*viewpb.QueryViewOfShard{makeSNProto(1, 1, 1, viewpb.QueryViewState_QueryViewStateDown, true)},
		}}}
		waitReportState(t, streamB, 1, viewpb.QueryViewState_QueryViewStateDown)
		streamB.recvCh <- &viewpb.SyncRequest{Request: &viewpb.SyncRequest_Views{Views: &viewpb.SyncQueryViewsRequest{
			QueryViews: []*viewpb.QueryViewOfShard{makeSNProto(1, 1, 1, viewpb.QueryViewState_QueryViewStateDropped, false)},
		}}}
		require.Eventually(t, func() bool { return resMgr.releasedCount() >= 1 }, 2*time.Second, 5*time.Millisecond)
		resMgr.invokeReleaseCallback(v1Key)
		waitReportState(t, streamB, 1, viewpb.QueryViewState_QueryViewStateDropped)

		// Release paused Stream A carrying stale V1 Up.
		close(releaseStreamA)
		errA := <-errChA
		require.Equal(t, codes.Aborted, grpcstatus.Code(errA))

		// V1 MUST NOT be recreated in SN handler or KV, and AcquireUpView(V1) MUST fail.
		_, err := h.AcquireUpView(t.Context(), v1Key.ShardID, v1Key.QueryViewVersion)
		require.Error(t, err)
		cat.mu.Lock()
		require.Len(t, cat.saved, 1)
		for _, v := range cat.saved {
			require.EqualValues(t, 2, v.GetMeta().GetVersion().GetQueryVersion(), "only V2 may remain persisted in KV")
		}
		cat.mu.Unlock()

		// Retiring V2 leaves KV completely empty and never resurrects V1 on restart.
		streamB.recvCh <- &viewpb.SyncRequest{Request: &viewpb.SyncRequest_Views{Views: &viewpb.SyncQueryViewsRequest{
			QueryViews: []*viewpb.QueryViewOfShard{makeSNProto(2, 2, 2, viewpb.QueryViewState_QueryViewStateDown, true)},
		}}}
		waitReportState(t, streamB, 2, viewpb.QueryViewState_QueryViewStateDown)
		cat.mu.Lock()
		require.Empty(t, cat.saved)
		cat.mu.Unlock()
		_, err = h.AcquireUpView(t.Context(), v1Key.ShardID, v1Key.QueryViewVersion)
		require.Error(t, err)

		// Finish dropping V2 so CloseForHandoff cleanup completes immediately.
		streamB.recvCh <- &viewpb.SyncRequest{Request: &viewpb.SyncRequest_Views{Views: &viewpb.SyncQueryViewsRequest{
			QueryViews: []*viewpb.QueryViewOfShard{makeSNProto(2, 2, 2, viewpb.QueryViewState_QueryViewStateDropped, false)},
		}}}
		require.Eventually(t, func() bool { return resMgr.releasedCount() >= 2 }, 2*time.Second, 5*time.Millisecond)
		resMgr.invokeReleaseCallback(v2Key)
		waitReportState(t, streamB, 2, viewpb.QueryViewState_QueryViewStateDropped)

		close(streamB.recvCh)
		require.NoError(t, <-errChB)
	})

	t.Run("stale_stream_down_cannot_overwrite_preempted_callback", func(t *testing.T) {
		cat := newMockCatalog()
		resMgr := newMockResourceManager()
		h := recoverSNQueryViewHandler(t.Context(), pchannel, cat, resMgr, nil)
		h.leaseDuration = 5 * time.Second
		t.Cleanup(h.CloseForHandoff)

		walDone := make(chan struct{})
		defer close(walDone)
		server := NewPChannelViewSyncServer(&fakeViewSyncWALManager{
			wal: &handlerBackedViewSyncWAL{unavailable: walDone, handler: h},
		})

		v1Key := qviews.QueryViewKey{
			ShardID:          qviews.ShardID{ReplicaID: 1, VChannel: vchannel},
			QueryViewVersion: qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 1}, QueryVersion: 1},
		}

		// Bring V1 to Up via Stream 0 and hold an active query lease (queryRefs > 0).
		stream0 := newTestSyncQueryViewServerStream(newStreamCtx("coord-1", 1))
		errCh0 := make(chan error, 1)
		go func() { errCh0 <- server.SyncQueryView(stream0) }()
		<-stream0.recvStarted
		stream0.recvCh <- &viewpb.SyncRequest{Request: &viewpb.SyncRequest_Views{Views: &viewpb.SyncQueryViewsRequest{
			QueryViews: []*viewpb.QueryViewOfShard{makeSNProto(1, 1, 1, viewpb.QueryViewState_QueryViewStatePreparing, false)},
		}}}
		var reqV1 AcquireResource
		require.Eventually(t, func() bool {
			var ok bool
			reqV1, ok = resMgr.getAcquired(v1Key)
			return ok
		}, 2*time.Second, 5*time.Millisecond)
		reqV1.OnReady()
		waitReportState(t, stream0, 1, viewpb.QueryViewState_QueryViewStateReady)
		stream0.recvCh <- &viewpb.SyncRequest{Request: &viewpb.SyncRequest_Views{Views: &viewpb.SyncQueryViewsRequest{
			QueryViews: []*viewpb.QueryViewOfShard{makeSNProto(1, 1, 1, viewpb.QueryViewState_QueryViewStateUp, false)},
		}}}
		waitReportState(t, stream0, 1, viewpb.QueryViewState_QueryViewStateUp)
		lease, err := h.AcquireUpView(t.Context(), v1Key.ShardID, v1Key.QueryViewVersion)
		require.NoError(t, err)
		close(stream0.recvCh)
		require.NoError(t, <-errCh0)

		// Stream A receives ordinary Down (PreemptServingLease=false) and pauses right before ApplyViews.
		streamAPaused := make(chan struct{})
		releaseStreamA := make(chan struct{})
		var pauseOnce sync.Once
		streamABase := newTestSyncQueryViewServerStream(newStreamCtx("coord-1", 2))
		streamA := &blockingRecvSyncStream{
			testSyncQueryViewServerStream: streamABase,
			blockAfterRecv:                releaseStreamA,
			onRecvReturned:                func() { pauseOnce.Do(func() { close(streamAPaused) }) },
		}
		errChA := make(chan error, 1)
		go func() { errChA <- server.SyncQueryView(streamA) }()
		<-streamABase.recvStarted
		streamABase.recvCh <- &viewpb.SyncRequest{Request: &viewpb.SyncRequest_Views{Views: &viewpb.SyncQueryViewsRequest{
			QueryViews: []*viewpb.QueryViewOfShard{makeSNProto(1, 1, 1, viewpb.QueryViewState_QueryViewStateDown, false)},
		}}}
		<-streamAPaused

		// Stream B connects and sends preempted Down (PreemptServingLease=true) while queryRefs > 0.
		streamB := newTestSyncQueryViewServerStream(newStreamCtx("coord-1", 3))
		errChB := make(chan error, 1)
		go func() { errChB <- server.SyncQueryView(streamB) }()
		<-streamB.recvStarted
		streamB.recvCh <- &viewpb.SyncRequest{Request: &viewpb.SyncRequest_Views{Views: &viewpb.SyncQueryViewsRequest{
			QueryViews: []*viewpb.QueryViewOfShard{makeSNProto(1, 1, 1, viewpb.QueryViewState_QueryViewStateDown, true)},
		}}}
		require.Eventually(t, func() bool {
			h.mu.Lock()
			shard := h.shards[v1Key.ShardID]
			h.mu.Unlock()
			if shard == nil {
				return false
			}
			shard.mu.Lock()
			defer shard.mu.Unlock()
			entry := shard.views[v1Key.QueryViewVersion]
			return entry != nil && entry.pendingDown && entry.sm.Meta().GetControl().GetPreemptServingLease()
		}, 2*time.Second, 5*time.Millisecond)

		// Release stale Stream A BEFORE queryRefs drops to 0.
		close(releaseStreamA)
		errA := <-errChA
		require.Equal(t, codes.Aborted, grpcstatus.Code(errA))

		// Release the active query lease -> Stream B MUST still receive the final Down confirmation!
		lease.Release()
		waitReportState(t, streamB, 1, viewpb.QueryViewState_QueryViewStateDown)

		// Finish dropping V1 so CloseForHandoff cleanup completes immediately.
		streamB.recvCh <- &viewpb.SyncRequest{Request: &viewpb.SyncRequest_Views{Views: &viewpb.SyncQueryViewsRequest{
			QueryViews: []*viewpb.QueryViewOfShard{makeSNProto(1, 1, 1, viewpb.QueryViewState_QueryViewStateDropped, false)},
		}}}
		require.Eventually(t, func() bool { return resMgr.releasedCount() >= 1 }, 2*time.Second, 5*time.Millisecond)
		resMgr.invokeReleaseCallback(v1Key)
		waitReportState(t, streamB, 1, viewpb.QueryViewState_QueryViewStateDropped)

		close(streamB.recvCh)
		require.NoError(t, <-errChB)
	})
}
