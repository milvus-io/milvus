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
	newStreamCtx := func(coordEpoch, seq uint64) context.Context {
		out := worknodehandler.EncodeQueryViewPChannelToOutgoingContext(context.Background(), types.PChannelInfo{
			Name:       pchannel,
			Term:       1,
			AccessMode: types.AccessModeRW,
		})
		out = worknodehandler.EncodeQueryViewSyncStreamToOutgoingContext(out, coordEpoch, seq)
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
		streamABase := newTestSyncQueryViewServerStream(newStreamCtx(10, 1))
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
		streamB := newTestSyncQueryViewServerStream(newStreamCtx(10, 2))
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
		stream0 := newTestSyncQueryViewServerStream(newStreamCtx(10, 1))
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
		streamABase := newTestSyncQueryViewServerStream(newStreamCtx(10, 2))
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
		streamB := newTestSyncQueryViewServerStream(newStreamCtx(10, 3))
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

type dynamicViewSyncWALManager struct {
	mu      sync.Mutex
	onGet   func(channel types.PChannelInfo) (wal.WAL, error)
	current wal.WAL
	term    int64
}

func (m *dynamicViewSyncWALManager) GetAvailableWAL(channel types.PChannelInfo) (wal.WAL, error) {
	m.mu.Lock()
	onGet := m.onGet
	cur := m.current
	term := m.term
	m.mu.Unlock()
	if onGet != nil {
		return onGet(channel)
	}
	if term > 0 && channel.Term != term {
		return nil, streamingstatus.NewUnmatchedChannelTerm(channel.Name, channel.Term, term)
	}
	return cur, nil
}

type recordingQueryViewHandler struct {
	mu    sync.Mutex
	calls int
}

func (h *recordingQueryViewHandler) ApplyViews([]worknodehandler.ApplyView) {
	h.mu.Lock()
	h.calls++
	h.mu.Unlock()
}

func (h *recordingQueryViewHandler) getCalls() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.calls
}

func (*recordingQueryViewHandler) TakeViewFeedback() qviews.ViewFeedbackWindow {
	return qviews.ViewFeedbackWindow{}
}

func (*recordingQueryViewHandler) ViewFeedbackReady() <-chan struct{} { return nil }

func TestPChannelViewSyncServerRejectsStaleWALLookupOnTermAndHandlerRotation(t *testing.T) {
	newCtx := func(term int64, epoch, seq uint64) context.Context {
		out := worknodehandler.EncodeQueryViewPChannelToOutgoingContext(context.Background(), types.PChannelInfo{
			Name:       "p0",
			Term:       term,
			AccessMode: types.AccessModeRW,
		})
		out = worknodehandler.EncodeQueryViewSyncStreamToOutgoingContext(out, epoch, seq)
		md, _ := metadata.FromOutgoingContext(out)
		return metadata.NewIncomingContext(context.Background(), md)
	}
	sampleReq := &viewpb.SyncRequest{
		Request: &viewpb.SyncRequest_Views{
			Views: &viewpb.SyncQueryViewsRequest{
				QueryViews: []*viewpb.QueryViewOfShard{{
					Meta: &viewpb.QueryViewMeta{
						CollectionId: 100,
						ReplicaId:    1,
						Vchannel:     "p0_100v0",
						Version:      &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}, QueryVersion: 1},
						State:        viewpb.QueryViewState_QueryViewStatePreparing,
					},
					StreamingNode: &viewpb.QueryViewOfStreamingNode{},
				}},
			},
		},
	}

	for _, tc := range []struct {
		name     string
		newTerm  int64
		closeOld bool
	}{
		{name: "term_rotation", newTerm: 2, closeOld: true},
		{name: "same_term_handler_rotation", newTerm: 1, closeOld: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wal1Done := make(chan struct{})
			t.Cleanup(func() {
				select {
				case <-wal1Done:
				default:
					close(wal1Done)
				}
			})
			wal2Done := make(chan struct{})
			t.Cleanup(func() { close(wal2Done) })

			h1 := &recordingQueryViewHandler{}
			h2 := &recordingQueryViewHandler{}
			wal1 := &handlerBackedViewSyncWAL{unavailable: wal1Done, handler: h1}
			wal2 := &handlerBackedViewSyncWAL{unavailable: wal2Done, handler: h2}

			mgr := &dynamicViewSyncWALManager{current: wal1, term: 1}
			server := NewPChannelViewSyncServer(mgr)

			// Pause A right after its initial GetAvailableWAL returned (term=1, h1).
			pausedA := make(chan struct{})
			releaseA := make(chan struct{})
			var pauseOnce sync.Once
			mgr.onGet = func(ch types.PChannelInfo) (wal.WAL, error) {
				mgr.mu.Lock()
				cur, term := mgr.current, mgr.term
				mgr.mu.Unlock()
				if cur == wal1 {
					pauseOnce.Do(func() {
						close(pausedA)
						<-releaseA
					})
					return wal1, nil
				}
				if term > 0 && ch.Term != term {
					return nil, streamingstatus.NewUnmatchedChannelTerm(ch.Name, ch.Term, term)
				}
				return cur, nil
			}

			streamA := newTestSyncQueryViewServerStream(newCtx(1, 10, 1))
			errChA := make(chan error, 1)
			go func() { errChA <- server.SyncQueryView(streamA) }()
			<-pausedA

			// Rotate WAL to (tc.newTerm, h2) and let Stream B register (epoch=20, seq=1) & sync.
			mgr.mu.Lock()
			mgr.current = wal2
			mgr.term = tc.newTerm
			mgr.mu.Unlock()
			if tc.closeOld {
				close(wal1Done)
			}

			streamB := newTestSyncQueryViewServerStream(newCtx(tc.newTerm, 20, 1))
			errChB := make(chan error, 1)
			go func() { errChB <- server.SyncQueryView(streamB) }()
			<-streamB.recvStarted
			streamB.recvCh <- sampleReq
			require.Eventually(t, func() bool { return h2.getCalls() == 1 }, 2*time.Second, 5*time.Millisecond)

			// Release stale Stream A -> MUST be rejected without closing B or wiping B's watermark!
			close(releaseA)
			errA := <-errChA
			require.Error(t, errA)
			require.Equal(t, 0, h1.getCalls())

			// B MUST still be alive and syncing.
			streamB.recvCh <- sampleReq
			require.Eventually(t, func() bool { return h2.getCalls() == 2 }, 2*time.Second, 5*time.Millisecond)

			// B's (epoch=20, seq=1) watermark MUST still be intact: older epoch=10 stream on newTerm is rejected.
			errOlderEpoch := server.SyncQueryView(newTestSyncQueryViewServerStream(newCtx(tc.newTerm, 10, 99)))
			require.Equal(t, codes.Aborted, grpcstatus.Code(errOlderEpoch))

			close(streamB.recvCh)
			require.NoError(t, <-errChB)
		})
	}
}

func TestPChannelViewSyncServerCleansUpEntryWhenWALUnavailable(t *testing.T) {
	newCtx := func(term int64, epoch, seq uint64) context.Context {
		out := worknodehandler.EncodeQueryViewPChannelToOutgoingContext(context.Background(), types.PChannelInfo{
			Name:       "p0",
			Term:       term,
			AccessMode: types.AccessModeRW,
		})
		out = worknodehandler.EncodeQueryViewSyncStreamToOutgoingContext(out, epoch, seq)
		md, _ := metadata.FromOutgoingContext(out)
		return metadata.NewIncomingContext(context.Background(), md)
	}

	t.Run("wal_unavailable_removes_entry_and_closes_stream", func(t *testing.T) {
		walDone := make(chan struct{})
		h := &recordingQueryViewHandler{}
		server := NewPChannelViewSyncServer(&fakeViewSyncWALManager{
			wal: &handlerBackedViewSyncWAL{unavailable: walDone, handler: h},
		})
		stream := newTestSyncQueryViewServerStream(newCtx(1, 10, 1))
		errCh := make(chan error, 1)
		go func() { errCh <- server.SyncQueryView(stream) }()
		<-stream.recvStarted

		server.mu.Lock()
		_, exists := server.slots["p0"]
		server.mu.Unlock()
		require.True(t, exists)

		close(walDone)
		select {
		case resp := <-stream.sendCh:
			require.NotNil(t, resp.GetClose())
		case <-time.After(2 * time.Second):
			t.Fatal("expected close response when WAL becomes unavailable")
		}
		close(stream.recvCh)
		require.NoError(t, <-errCh)

		require.Eventually(t, func() bool {
			server.mu.Lock()
			defer server.mu.Unlock()
			_, ok := server.slots["p0"]
			return !ok
		}, 2*time.Second, 5*time.Millisecond)
	})

	t.Run("delayed_cleanup_of_old_entry_does_not_remove_replacement", func(t *testing.T) {
		wal1Done := make(chan struct{})
		t.Cleanup(func() { close(wal1Done) })
		wal2Done := make(chan struct{})
		t.Cleanup(func() { close(wal2Done) })

		h1 := &recordingQueryViewHandler{}
		h2 := &recordingQueryViewHandler{}
		wal1 := &handlerBackedViewSyncWAL{unavailable: wal1Done, handler: h1}
		wal2 := &handlerBackedViewSyncWAL{unavailable: wal2Done, handler: h2}
		mgr := &dynamicViewSyncWALManager{current: wal1, term: 1}
		server := NewPChannelViewSyncServer(mgr)

		// Install E1 on term 1.
		s1 := newTestSyncQueryViewServerStream(newCtx(1, 10, 1))
		errCh1 := make(chan error, 1)
		go func() { errCh1 <- server.SyncQueryView(s1) }()
		<-s1.recvStarted

		slot := server.acquireSlot("p0")
		slot.mu.Lock()
		oldEntry := slot.entry
		slot.mu.Unlock()
		require.NotNil(t, oldEntry)
		server.releaseSlot("p0", slot)

		// Rotate to E2 on term 2.
		mgr.mu.Lock()
		mgr.current = wal2
		mgr.term = 2
		mgr.mu.Unlock()
		s2 := newTestSyncQueryViewServerStream(newCtx(2, 20, 1))
		errCh2 := make(chan error, 1)
		go func() { errCh2 <- server.SyncQueryView(s2) }()
		<-s2.recvStarted
		close(s1.recvCh)
		require.NoError(t, <-errCh1)

		// Simulate delayed cleanup of E1 firing AFTER E2 replaced it.
		server.removeEntryIfSame(slot, oldEntry)

		slot.mu.Lock()
		curEntry := slot.entry
		slot.mu.Unlock()
		require.NotNil(t, curEntry)
		require.NotSame(t, oldEntry, curEntry, "delayed cleanup of E1 must NOT delete replacement E2")
		require.EqualValues(t, 2, curEntry.term)

		// E2's active stream must remain usable.
		close(s2.recvCh)
		require.NoError(t, <-errCh2)
	})
}

func TestPChannelViewSyncServerLegacyCoordTakeover(t *testing.T) {
	walDone := make(chan struct{})
	t.Cleanup(func() { close(walDone) })

	h := &recordingQueryViewHandler{}
	var (
		mu            sync.Mutex
		liveEpoch     uint64 = 10
		supportsEpoch        = true
		hasOwner             = true
	)
	resolver := func(context.Context) (uint64, bool, bool, error) {
		mu.Lock()
		defer mu.Unlock()
		return liveEpoch, supportsEpoch, hasOwner, nil
	}
	server := NewPChannelViewSyncServerWithCoordResolver(&fakeViewSyncWALManager{
		wal: &handlerBackedViewSyncWAL{unavailable: walDone, handler: h},
	}, resolver)

	newCtx := func(epoch, seq uint64) context.Context {
		out := worknodehandler.EncodeQueryViewPChannelToOutgoingContext(context.Background(), types.PChannelInfo{
			Name:       "p0",
			Term:       1,
			AccessMode: types.AccessModeRW,
		})
		out = worknodehandler.EncodeQueryViewSyncStreamToOutgoingContext(out, epoch, seq)
		md, _ := metadata.FromOutgoingContext(out)
		return metadata.NewIncomingContext(context.Background(), md)
	}
	req := &viewpb.SyncRequest{
		Request: &viewpb.SyncRequest_Views{
			Views: &viewpb.SyncQueryViewsRequest{
				QueryViews: []*viewpb.QueryViewOfShard{{
					Meta: &viewpb.QueryViewMeta{
						CollectionId: 100,
						ReplicaId:    1,
						Vchannel:     "p0_100v0",
						Version:      &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}, QueryVersion: 1},
						State:        viewpb.QueryViewState_QueryViewStatePreparing,
					},
					StreamingNode: &viewpb.QueryViewOfStreamingNode{},
				}},
			},
		},
	}

	// Upgraded Coord A (epoch=10, seq=1) connects, syncs, and exits.
	sA := newTestSyncQueryViewServerStream(newCtx(10, 1))
	errChA := make(chan error, 1)
	go func() { errChA <- server.SyncQueryView(sA) }()
	<-sA.recvStarted
	sA.recvCh <- req
	require.Eventually(t, func() bool { return h.getCalls() == 1 }, 2*time.Second, 5*time.Millisecond)
	close(sA.recvCh)
	require.NoError(t, <-errChA)

	// Legacy Coord B takes over (liveEpoch=20, supportsEpoch=false, hasOwner=true) untagged -> succeeds & syncs.
	mu.Lock()
	liveEpoch, supportsEpoch, hasOwner = 20, false, true
	mu.Unlock()
	sB := newTestSyncQueryViewServerStream(newCtx(0, 0))
	errChB := make(chan error, 1)
	go func() { errChB <- server.SyncQueryView(sB) }()
	<-sB.recvStarted
	sB.recvCh <- req
	require.Eventually(t, func() bool { return h.getCalls() == 2 }, 2*time.Second, 5*time.Millisecond)

	// Stale upgraded Coord A (epoch=10, seq=99) is rejected without disrupting B.
	require.Equal(t, codes.Aborted, grpcstatus.Code(server.SyncQueryView(newTestSyncQueryViewServerStream(newCtx(10, 99)))))
	close(sB.recvCh)
	require.NoError(t, <-errChB)

	// Upgraded Coord C wins election (liveEpoch=30, supportsEpoch=true, hasOwner=true) -> dead legacy B rejected.
	mu.Lock()
	liveEpoch, supportsEpoch, hasOwner = 30, true, true
	mu.Unlock()
	require.Equal(t, codes.Aborted, grpcstatus.Code(server.SyncQueryView(newTestSyncQueryViewServerStream(newCtx(0, 0)))))
}

func TestPChannelViewSyncServerLegacyNonPreemptionAndWatchAdvancement(t *testing.T) {
	walDone := make(chan struct{})
	t.Cleanup(func() { close(walDone) })

	h := &recordingQueryViewHandler{}
	var (
		mu            sync.Mutex
		liveEpoch     uint64 = 20
		supportsEpoch        = false
		hasOwner             = true
		pauseNext            = false
		pausedCh             = make(chan struct{})
		releaseCh            = make(chan struct{})
	)
	resolver := func(context.Context) (uint64, bool, bool, error) {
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
	}
	server := NewPChannelViewSyncServerWithCoordResolver(&fakeViewSyncWALManager{
		wal: &handlerBackedViewSyncWAL{unavailable: walDone, handler: h},
	}, resolver)

	newCtx := func(epoch, seq uint64) context.Context {
		out := worknodehandler.EncodeQueryViewPChannelToOutgoingContext(context.Background(), types.PChannelInfo{
			Name:       "p0",
			Term:       1,
			AccessMode: types.AccessModeRW,
		})
		out = worknodehandler.EncodeQueryViewSyncStreamToOutgoingContext(out, epoch, seq)
		md, _ := metadata.FromOutgoingContext(out)
		return metadata.NewIncomingContext(context.Background(), md)
	}
	req := &viewpb.SyncRequest{
		Request: &viewpb.SyncRequest_Views{
			Views: &viewpb.SyncQueryViewsRequest{
				QueryViews: []*viewpb.QueryViewOfShard{{
					Meta: &viewpb.QueryViewMeta{
						CollectionId: 100,
						ReplicaId:    1,
						Vchannel:     "p0_100v0",
						Version:      &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}, QueryVersion: 1},
						State:        viewpb.QueryViewState_QueryViewStatePreparing,
					},
					StreamingNode: &viewpb.QueryViewOfStreamingNode{},
				}},
			},
		},
	}

	// 1. Dual legacy compatibility: D connects at (20, false, true); delayed legacy B reading
	// (20, false, true) neither closes D nor is locked out; D stays active and applies cleanly!
	sD := newTestSyncQueryViewServerStream(newCtx(0, 0))
	errChD := make(chan error, 1)
	go func() { errChD <- server.SyncQueryView(sD) }()
	<-sD.recvStarted
	sD.recvCh <- req
	require.Eventually(t, func() bool { return h.getCalls() == 1 }, 2*time.Second, 5*time.Millisecond)

	sB := newTestSyncQueryViewServerStream(newCtx(0, 0))
	errChB := make(chan error, 1)
	go func() { errChB <- server.SyncQueryView(sB) }()
	<-sB.recvStarted
	sB.recvCh <- req
	require.Eventually(t, func() bool { return h.getCalls() == 2 }, 2*time.Second, 5*time.Millisecond)

	sD.recvCh <- req
	require.Eventually(t, func() bool { return h.getCalls() == 3 }, 2*time.Second, 5*time.Millisecond)

	// 2. Paused legacy open B2 reads (20, false, true) and pauses; watch notifies upgraded C
	// (30, true, true) BEFORE C opens -> revokes BOTH active sD & sB AND rejects paused B2!
	mu.Lock()
	pauseNext = true
	mu.Unlock()
	errChB2 := make(chan error, 1)
	go func() { errChB2 <- server.SyncQueryView(newTestSyncQueryViewServerStream(newCtx(0, 0))) }()
	<-pausedCh

	mu.Lock()
	liveEpoch, supportsEpoch, hasOwner = 30, true, true
	mu.Unlock()
	server.AdvanceObservedCoord(30, true, true)

	// Both active sD and sB are revoked and reject further ApplyViews with Aborted.
	sD.recvCh <- req
	require.Equal(t, codes.Aborted, grpcstatus.Code(<-errChD))
	sB.recvCh <- req
	require.Equal(t, codes.Aborted, grpcstatus.Code(<-errChB))
	require.Equal(t, 3, h.getCalls())

	// Paused B2 is rejected upon resume.
	close(releaseCh)
	require.Equal(t, codes.Aborted, grpcstatus.Code(<-errChB2))

	// 3. Upgraded C (30, 1) connects and applies cleanly; delayed legacy is still rejected.
	sC := newTestSyncQueryViewServerStream(newCtx(30, 1))
	errChC := make(chan error, 1)
	go func() { errChC <- server.SyncQueryView(sC) }()
	<-sC.recvStarted
	sC.recvCh <- req
	require.Eventually(t, func() bool { return h.getCalls() == 4 }, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, codes.Aborted, grpcstatus.Code(server.SyncQueryView(newTestSyncQueryViewServerStream(newCtx(0, 0)))))

	// Zero-epoch AdvanceObservedCoord MUST be a no-op while sC is active:
	// observed state does not change and sC remains active and can still apply views.
	server.AdvanceObservedCoord(0, false, false)
	server.AdvanceObservedCoord(0, true, true)
	server.mu.Lock()
	require.EqualValues(t, 30, server.observedEpoch)
	require.True(t, server.observedSupportsEpoch)
	require.True(t, server.observedHasOwner)
	server.mu.Unlock()
	sC.recvCh <- req
	require.Eventually(t, func() bool { return h.getCalls() == 5 }, 2*time.Second, 5*time.Millisecond)

	close(sC.recvCh)
	require.NoError(t, <-errChC)

	// 4. New-slot floor inheritance (including WAL with nil unavailable channel):
	// verify using TAGGED streams (which bypass coordOwnerResolver!) that a newly created
	// slot inherits exact observedEpoch=30 (rejects (20, 1) AND (29, 1), accepts (30, 1)).
	noUnavailH := &recordingQueryViewHandler{}
	noUnavailServer := NewPChannelViewSyncServerWithCoordResolver(&fakeViewSyncWALManager{
		wal: &handlerBackedViewSyncWAL{unavailable: nil, handler: noUnavailH},
	}, resolver)
	noUnavailServer.AdvanceObservedCoord(25, false, false)
	noUnavailServer.AdvanceObservedCoord(30, true, true)
	require.Equal(t, codes.Aborted, grpcstatus.Code(noUnavailServer.SyncQueryView(newTestSyncQueryViewServerStream(newCtx(20, 1)))))
	require.Equal(t, codes.Aborted, grpcstatus.Code(noUnavailServer.SyncQueryView(newTestSyncQueryViewServerStream(newCtx(29, 1)))))
	require.Zero(t, noUnavailH.getCalls())

	sNew := newTestSyncQueryViewServerStream(newCtx(30, 1))
	errChNew := make(chan error, 1)
	go func() { errChNew <- noUnavailServer.SyncQueryView(sNew) }()
	<-sNew.recvStarted
	sNew.recvCh <- req
	require.Eventually(t, func() bool { return noUnavailH.getCalls() == 1 }, 2*time.Second, 5*time.Millisecond)
	close(sNew.recvCh)
	require.NoError(t, <-errChNew)
}

type multiPChannelWALManager struct {
	mu   sync.Mutex
	wals map[string]wal.WAL
}

func (m *multiPChannelWALManager) GetAvailableWAL(channel types.PChannelInfo) (wal.WAL, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.wals[channel.Name], nil
}

type blockingQueryViewHandler struct {
	recordingQueryViewHandler
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (h *blockingQueryViewHandler) ApplyViews(views []worknodehandler.ApplyView) {
	h.once.Do(func() {
		close(h.entered)
		<-h.release
	})
	h.recordingQueryViewHandler.ApplyViews(views)
}

func TestPChannelViewSyncServerCrossSlotProbeAndNonBlockingRevocation(t *testing.T) {
	newCtx := func(pchannel string, epoch, seq uint64) context.Context {
		out := worknodehandler.EncodeQueryViewPChannelToOutgoingContext(context.Background(), types.PChannelInfo{
			Name:       pchannel,
			Term:       1,
			AccessMode: types.AccessModeRW,
		})
		out = worknodehandler.EncodeQueryViewSyncStreamToOutgoingContext(out, epoch, seq)
		md, _ := metadata.FromOutgoingContext(out)
		return metadata.NewIncomingContext(context.Background(), md)
	}
	newReq := func(pchannel string) *viewpb.SyncRequest {
		return &viewpb.SyncRequest{
			Request: &viewpb.SyncRequest_Views{
				Views: &viewpb.SyncQueryViewsRequest{
					QueryViews: []*viewpb.QueryViewOfShard{{
						Meta: &viewpb.QueryViewMeta{
							CollectionId: 100,
							ReplicaId:    1,
							Vchannel:     pchannel + "_100v0",
							Version:      &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}, QueryVersion: 1},
							State:        viewpb.QueryViewState_QueryViewStatePreparing,
						},
						StreamingNode: &viewpb.QueryViewOfStreamingNode{},
					}},
				},
			},
		}
	}

	t.Run("cross_slot_probe_propagates_to_other_slots_and_new_slots", func(t *testing.T) {
		done0, done1, done2 := make(chan struct{}), make(chan struct{}), make(chan struct{})
		t.Cleanup(func() { close(done0); close(done1); close(done2) })

		h0, h1, h2 := &recordingQueryViewHandler{}, &recordingQueryViewHandler{}, &recordingQueryViewHandler{}
		mgr := &multiPChannelWALManager{
			wals: map[string]wal.WAL{
				"p0": &handlerBackedViewSyncWAL{unavailable: done0, handler: h0},
				"p1": &handlerBackedViewSyncWAL{unavailable: done1, handler: h1},
				"p2": &handlerBackedViewSyncWAL{unavailable: done2, handler: h2},
			},
		}
		var (
			mu            sync.Mutex
			liveEpoch     uint64 = 20
			supportsEpoch        = false
			hasOwner             = true
		)
		resolver := func(context.Context) (uint64, bool, bool, error) {
			mu.Lock()
			defer mu.Unlock()
			return liveEpoch, supportsEpoch, hasOwner, nil
		}
		server := NewPChannelViewSyncServerWithCoordResolver(mgr, resolver)

		// Watch is paused; both p0 and p1 have active legacy streams at epoch 20.
		s0 := newTestSyncQueryViewServerStream(newCtx("p0", 0, 0))
		errCh0 := make(chan error, 1)
		go func() { errCh0 <- server.SyncQueryView(s0) }()
		<-s0.recvStarted
		s0.recvCh <- newReq("p0")
		require.Eventually(t, func() bool { return h0.getCalls() == 1 }, 2*time.Second, 5*time.Millisecond)

		s1 := newTestSyncQueryViewServerStream(newCtx("p1", 0, 0))
		errCh1 := make(chan error, 1)
		go func() { errCh1 <- server.SyncQueryView(s1) }()
		<-s1.recvStarted
		s1.recvCh <- newReq("p1")
		require.Eventually(t, func() bool { return h1.getCalls() == 1 }, 2*time.Second, 5*time.Millisecond)

		// A probe on p0 observes empty snapshot (35, false, false) while Watch is paused.
		mu.Lock()
		liveEpoch, supportsEpoch, hasOwner = 35, false, false
		mu.Unlock()
		require.Equal(t, codes.Aborted, grpcstatus.Code(server.SyncQueryView(newTestSyncQueryViewServerStream(newCtx("p0", 0, 0)))))

		// Both p0 AND p1 active streams at 20 MUST be revoked immediately and fenced out of ApplyViews!
		s0.recvCh <- newReq("p0")
		require.Equal(t, codes.Aborted, grpcstatus.Code(<-errCh0))
		require.Equal(t, 1, h0.getCalls())

		s1.recvCh <- newReq("p1")
		require.Equal(t, codes.Aborted, grpcstatus.Code(<-errCh1))
		require.Equal(t, 1, h1.getCalls())

		// Brand-new slot p2 MUST inherit the propagated floor 35:
		// rejects tagged (20, 1) AND (34, 1), accepts tagged (36, 1)!
		require.Equal(t, codes.Aborted, grpcstatus.Code(server.SyncQueryView(newTestSyncQueryViewServerStream(newCtx("p2", 20, 1)))))
		require.Equal(t, codes.Aborted, grpcstatus.Code(server.SyncQueryView(newTestSyncQueryViewServerStream(newCtx("p2", 34, 1)))))
		require.Zero(t, h2.getCalls())

		s2 := newTestSyncQueryViewServerStream(newCtx("p2", 36, 1))
		errCh2 := make(chan error, 1)
		go func() { errCh2 <- server.SyncQueryView(s2) }()
		<-s2.recvStarted
		s2.recvCh <- newReq("p2")
		require.Eventually(t, func() bool { return h2.getCalls() == 1 }, 2*time.Second, 5*time.Millisecond)
		close(s2.recvCh)
		require.NoError(t, <-errCh2)
	})

	t.Run("slow_apply_on_p0_does_not_block_revoking_p1", func(t *testing.T) {
		done0, done1 := make(chan struct{}), make(chan struct{})
		t.Cleanup(func() { close(done0); close(done1) })

		h0 := &blockingQueryViewHandler{
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		h1 := &recordingQueryViewHandler{}
		mgr := &multiPChannelWALManager{
			wals: map[string]wal.WAL{
				"p0": &handlerBackedViewSyncWAL{unavailable: done0, handler: h0},
				"p1": &handlerBackedViewSyncWAL{unavailable: done1, handler: h1},
			},
		}
		server := NewPChannelViewSyncServerWithCoordResolver(mgr, func(context.Context) (uint64, bool, bool, error) {
			return 20, false, true, nil
		})

		// Start active streams on p0 and p1 at epoch 20.
		s0 := newTestSyncQueryViewServerStream(newCtx("p0", 0, 0))
		errCh0 := make(chan error, 1)
		go func() { errCh0 <- server.SyncQueryView(s0) }()
		<-s0.recvStarted

		s1 := newTestSyncQueryViewServerStream(newCtx("p1", 0, 0))
		errCh1 := make(chan error, 1)
		go func() { errCh1 <- server.SyncQueryView(s1) }()
		<-s1.recvStarted
		s1.recvCh <- newReq("p1")
		require.Eventually(t, func() bool { return h1.getCalls() == 1 }, 2*time.Second, 5*time.Millisecond)

		// Block p0 inside ApplyViews (holding p0.applyMu).
		s0.recvCh <- newReq("p0")
		<-h0.entered

		// AdvanceObservedCoord(35, false, false) MUST return promptly WITHOUT blocking on p0.applyMu!
		advDone := make(chan struct{})
		go func() {
			server.AdvanceObservedCoord(35, false, false)
			close(advDone)
		}()
		select {
		case <-advDone:
		case <-time.After(time.Second):
			close(h0.release)
			t.Fatal("AdvanceObservedCoord blocked behind slow ApplyViews on p0")
		}

		// p1 MUST already be revoked while p0 is still blocked inside ApplyViews!
		s1.recvCh <- newReq("p1")
		require.Equal(t, codes.Aborted, grpcstatus.Code(<-errCh1))
		require.Equal(t, 1, h1.getCalls())

		// Now unblock p0 and confirm p0's subsequent ApplyViews is also rejected with Aborted.
		close(h0.release)
		require.Eventually(t, func() bool { return h0.getCalls() == 1 }, 2*time.Second, 5*time.Millisecond)
		s0.recvCh <- newReq("p0")
		require.Equal(t, codes.Aborted, grpcstatus.Code(<-errCh0))
		require.Equal(t, 1, h0.getCalls())
	})
}
