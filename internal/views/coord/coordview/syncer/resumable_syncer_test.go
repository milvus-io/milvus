package syncer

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
	"google.golang.org/grpc/metadata"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/views/qviews"
	worknodehandler "github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// newResumableTestSetup creates a resumableSyncer with a mockViewSyncClient
// that exposes streams via a channel. The openStreamFn creates mock streams
// using the ctx passed by the syncer (critical for proper cancellation).
func newResumableTestSetup(t *testing.T) (
	rs *resumableSyncer,
	streamReady chan *mockStream,
	cancel context.CancelFunc,
) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	node := qviews.NewQueryNode(1)
	client := newMockViewSyncClient()
	streamReady = make(chan *mockStream, 5)

	client.openStreamFn = func(ctx context.Context, _ qviews.WorkNode) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
		s := newMockStream(ctx)
		streamReady <- s
		return s, nil
	}

	rs = newResumableSyncer(ctx, node, client, nil)
	return rs, streamReady, cancel
}

// waitStream waits for a mockStream to appear on the channel.
func waitStream(t *testing.T, ch chan *mockStream) *mockStream {
	t.Helper()
	select {
	case s := <-ch:
		return s
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for stream")
		return nil
	}
}

func TestResumable_SyncAndReceiveResponse(t *testing.T) {
	rs, streamReady, cancel := newResumableTestSetup(t)
	defer cancel()
	defer rs.Close()

	stream := waitStream(t, streamReady)

	var respCalled atomic.Bool
	sv := newTestSyncView(1, 1, func(resp qviews.QueryViewAtWorkNode) bool {
		respCalled.Store(true)
		return true
	}, nil)

	rs.Sync([]SyncView{sv})

	// Wait for the stream to receive the sent request.
	req, ok := stream.waitSend(time.Second)
	require.True(t, ok, "should receive a send")
	require.NotNil(t, req.GetViews())
	assert.Len(t, req.GetViews().QueryViews, 1)

	// Inject response — same view proto (simulating node response).
	stream.injectResponse(sv.View.IntoProto())

	// Wait for callback.
	assert.True(t, waitForCond(respCalled.Load, time.Second),
		"OnSyncResponse should be called")
}

func TestResumable_StreamBreakAndReconnect(t *testing.T) {
	rs, streamReady, cancel := newResumableTestSetup(t)
	defer cancel()
	defer rs.Close()

	s1 := waitStream(t, streamReady)

	// Sync a view.
	sv := newTestSyncView(1, 1, func(qviews.QueryViewAtWorkNode) bool { return false }, nil)
	rs.Sync([]SyncView{sv})

	// Wait for the view to be sent on stream 1.
	_, ok := s1.waitSend(time.Second)
	require.True(t, ok)

	// Break the first stream by closing its recvCh (causes Recv to return EOF).
	close(s1.recvCh)

	// Wait for reconnection — second stream should be opened.
	s2 := waitStream(t, streamReady)

	// After reconnect, rePush should resend pending entries.
	req, ok := s2.waitSend(time.Second)
	require.True(t, ok, "pending entry should be re-pushed on reconnect")
	require.NotNil(t, req.GetViews())
	assert.Len(t, req.GetViews().QueryViews, 1)
}

func TestResumable_CloseDoesNotDrain(t *testing.T) {
	rs, streamReady, cancel := newResumableTestSetup(t)
	defer cancel()

	stream := waitStream(t, streamReady)

	var lostCalled atomic.Bool
	sv := newTestSyncView(1, 1, nil, func(qviews.QueryNode) { lostCalled.Store(true) })
	rs.Sync([]SyncView{sv})

	// Wait for send to confirm it's in pending.
	stream.waitSend(time.Second)

	// Close — should NOT call OnQueryNodeLost.
	rs.Close()
	assert.False(t, lostCalled.Load(), "Close should not drain pending entries")

	// Pending entries should still be collectible.
	protos := rs.pending.CollectProtos()
	assert.Len(t, protos, 1)
}

func TestResumable_DrainPendingIfQueryNodeLost(t *testing.T) {
	rs, streamReady, cancel := newResumableTestSetup(t)
	defer cancel()

	_ = waitStream(t, streamReady)

	var lostCount atomic.Int32
	for i := int64(1); i <= 3; i++ {
		sv := newTestSyncView(1, i, nil, func(qviews.QueryNode) { lostCount.Add(1) })
		rs.Sync([]SyncView{sv})
	}

	// Give time for views to be sent (they may be batched into fewer sends).
	time.Sleep(50 * testTimeUnit)

	rs.Close()
	rs.DrainPendingIfNodeLost()

	assert.Equal(t, int32(3), lostCount.Load())
}

func TestResumable_BatchSending(t *testing.T) {
	rs, streamReady, cancel := newResumableTestSetup(t)
	defer cancel()
	defer rs.Close()

	stream := waitStream(t, streamReady)

	// Sync more than sendBatchSize (16) views.
	const numViews = 20
	for i := int64(1); i <= numViews; i++ {
		sv := newTestSyncView(1, i, nil, nil)
		rs.Sync([]SyncView{sv})
	}

	// Collect all sent requests within a reasonable time.
	var totalViews int
	deadline := time.After(2 * time.Second)
	for totalViews < numViews {
		select {
		case req := <-stream.sendCh:
			if views := req.GetViews(); views != nil {
				batch := len(views.QueryViews)
				assert.LessOrEqual(t, batch, sendBatchSize, "batch should not exceed sendBatchSize")
				totalViews += batch
			}
		case <-deadline:
			t.Fatalf("timeout: only received %d/%d views", totalViews, numViews)
		}
	}
	assert.Equal(t, numViews, totalViews)
}

func TestResumable_RePushClearsUnsent(t *testing.T) {
	rs, streamReady, cancel := newResumableTestSetup(t)
	defer cancel()
	defer rs.Close()

	s1 := waitStream(t, streamReady)

	// Sync a view.
	sv := newTestSyncView(1, 1, func(qviews.QueryViewAtWorkNode) bool { return false }, nil)
	rs.Sync([]SyncView{sv})
	s1.waitSend(time.Second)

	// Upsert another view (same key) while stream is still alive.
	sv2 := newTestSyncView(1, 1, func(qviews.QueryViewAtWorkNode) bool { return false }, nil)
	rs.Sync([]SyncView{sv2})
	s1.waitSend(time.Second)

	// Break stream.
	close(s1.recvCh)

	// Wait for reconnect.
	s2 := waitStream(t, streamReady)

	// rePush should send exactly 1 entry (the current pending entry),
	// NOT 2 (which would happen if stale unsent wasn't cleared).
	req, ok := s2.waitSend(time.Second)
	require.True(t, ok)
	assert.Len(t, req.GetViews().QueryViews, 1, "rePush should send exactly the current entries")
}

func TestResumable_ResponseCallbackCanEnqueueFollowUpForSameView(t *testing.T) {
	rs, streamReady, cancel := newResumableTestSetup(t)
	defer cancel()
	defer rs.Close()

	stream := waitStream(t, streamReady)

	followUp := newTestSyncViewWithState(1, 1, qviews.QueryViewStateDropped, nil, nil)
	first := newTestSyncViewWithState(1, 1, qviews.QueryViewStateDown, func(qviews.QueryViewAtWorkNode) bool {
		rs.Sync([]SyncView{followUp})
		return true
	}, nil)

	rs.Sync([]SyncView{first})

	req, ok := stream.waitSend(time.Second)
	require.True(t, ok)
	require.Len(t, req.GetViews().QueryViews, 1)
	assert.Equal(t, viewpb.QueryViewState(qviews.QueryViewStateDown), req.GetViews().QueryViews[0].GetMeta().GetState())

	stream.injectResponse(req.GetViews().QueryViews[0])

	req, ok = stream.waitSend(time.Second)
	require.True(t, ok, "follow-up sync enqueued from callback should be sent")
	require.Len(t, req.GetViews().QueryViews, 1)
	assert.Equal(t, viewpb.QueryViewState(qviews.QueryViewStateDropped), req.GetViews().QueryViews[0].GetMeta().GetState())
}

// TestResumable_OpenStreamError verifies the syncer retries with backoff on stream open failure.
func TestResumable_OpenStreamError(t *testing.T) {
	node := qviews.NewQueryNode(1)
	client := newMockViewSyncClient()

	var attempts atomic.Int32
	streamReady := make(chan *mockStream, 5)

	client.openStreamFn = func(ctx context.Context, _ qviews.WorkNode) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
		n := attempts.Add(1)
		if n <= 2 {
			return nil, io.ErrUnexpectedEOF
		}
		s := newMockStream(ctx)
		streamReady <- s
		return s, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rs := newResumableSyncer(ctx, node, client, nil)
	defer rs.Close()

	// Sync a view — it should eventually be sent after retries.
	sv := newTestSyncView(1, 1, nil, nil)
	rs.Sync([]SyncView{sv})

	stream := waitStream(t, streamReady)
	_, ok := stream.waitSend(3 * time.Second)
	assert.True(t, ok, "view should be sent after retries")
	assert.GreaterOrEqual(t, int(attempts.Load()), 3, "should have retried at least twice")
}

func TestResumable_RePushFailureClosesAndCancelsAttempt(t *testing.T) {
	node := qviews.NewQueryNode(1)
	client := newMockViewSyncClient()
	openStarted := make(chan struct{})
	allowOpen := make(chan struct{})
	firstStream := make(chan *mockStream, 1)
	var attempts atomic.Int32

	client.openStreamFn = func(ctx context.Context, _ qviews.WorkNode) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
		if attempts.Add(1) > 1 {
			return nil, io.ErrUnexpectedEOF
		}
		close(openStarted)
		<-allowOpen
		stream := newMockStream(ctx)
		stream.setSendErr(io.ErrUnexpectedEOF)
		firstStream <- stream
		return stream, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := newResumableSyncer(ctx, node, client, nil)
	defer rs.Close()
	<-openStarted
	rs.Sync([]SyncView{newTestSyncView(1, 1, nil, nil)})
	close(allowOpen)
	stream := <-firstStream

	assert.True(t, waitForCond(func() bool {
		return stream.ctx.Err() != nil && stream.closeCount() == 1
	}, time.Second), "failed re-push must cancel and close the stream attempt")
}

func TestResumable_SendFailureCancelsBlockedRecv(t *testing.T) {
	node := qviews.NewQueryNode(1)
	client := newMockViewSyncClient()
	streamReady := make(chan *mockStream, 2)
	var attempts atomic.Int32

	client.openStreamFn = func(ctx context.Context, _ qviews.WorkNode) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
		stream := newMockStream(ctx)
		if attempts.Add(1) == 1 {
			stream.setSendErr(io.ErrUnexpectedEOF)
		}
		streamReady <- stream
		return stream, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := newResumableSyncer(ctx, node, client, nil)
	defer rs.Close()
	first := waitStream(t, streamReady)
	rs.Sync([]SyncView{newTestSyncView(1, 1, nil, nil)})
	second := waitStream(t, streamReady)

	assert.NotSame(t, first, second)
	assert.True(t, waitForCond(func() bool {
		return first.ctx.Err() != nil && first.closeCount() == 1
	}, time.Second), "send failure must cancel blocked recv and close the attempt")
}

func TestResumable_CloseSendAfterSendLoopStops(t *testing.T) {
	rs, streamReady, cancel := newResumableTestSetup(t)
	defer cancel()
	defer rs.Close()

	stream := waitStream(t, streamReady)
	first := newTestSyncView(1, 1, func(qviews.QueryViewAtWorkNode) bool { return false }, nil)
	rs.Sync([]SyncView{first})
	_, ok := stream.waitSend(time.Second)
	require.True(t, ok)

	stream.blockNextSend.Store(true)
	rs.Sync([]SyncView{newTestSyncView(1, 1, func(qviews.QueryViewAtWorkNode) bool { return false }, nil)})
	select {
	case <-stream.sendEntered:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for blocked send")
	}

	close(stream.recvCh)
	assert.Eventually(t, func() bool {
		return stream.closeCount() > 0
	}, time.Second, time.Millisecond)
	assert.False(t, stream.closeBeforeSendReturn.Load(), "CloseSend must wait for Send to return")
}

func TestResumable_RapidBreaksUseReconnectBackoff(t *testing.T) {
	node := qviews.NewQueryNode(1)
	client := newMockViewSyncClient()
	attemptTimes := make(chan time.Time, 16)
	client.openStreamFn = func(ctx context.Context, _ qviews.WorkNode) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
		select {
		case attemptTimes <- time.Now():
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		stream := newMockStream(ctx)
		close(stream.recvCh)
		return stream, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	rs := newResumableSyncer(ctx, node, client, nil)
	first := <-attemptTimes
	second := <-attemptTimes
	cancel()
	rs.Close()

	assert.GreaterOrEqual(t, second.Sub(first), 40*time.Millisecond)
}

func TestResumable_SlowOpenDoesNotResetReconnectBackoff(t *testing.T) {
	node := qviews.NewQueryNode(1)
	client := newMockViewSyncClient()
	attempts := make(chan struct {
		n  int32
		at time.Time
	}, 8)
	slowOpenReturned := make(chan time.Time, 1)
	var attempt atomic.Int32
	client.openStreamFn = func(ctx context.Context, _ qviews.WorkNode) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
		n := attempt.Add(1)
		if n == 6 {
			timer := time.NewTimer(stableStreamDuration + 100*time.Millisecond)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			}
			slowOpenReturned <- time.Now()
		}
		attempts <- struct {
			n  int32
			at time.Time
		}{n: n, at: time.Now()}
		stream := newMockStream(ctx)
		close(stream.recvCh)
		return stream, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	rs := newResumableSyncer(ctx, node, client, nil)
	defer rs.Close()
	defer cancel()

	var seventh time.Time
	deadline := time.After(10 * time.Second)
	for seventh.IsZero() {
		select {
		case current := <-attempts:
			if current.n == 7 {
				seventh = current.at
			}
		case <-deadline:
			t.Fatal("timed out waiting for the seventh reconnect attempt")
		}
	}
	slowReturnedAt := <-slowOpenReturned
	assert.GreaterOrEqual(t, seventh.Sub(slowReturnedAt), 200*time.Millisecond,
		"time spent opening a stream must not count as stable stream health")
}

// TestResumable_ConcurrentSyncAndRecv verifies no races when sync and recv happen concurrently.
func TestResumable_ConcurrentSyncAndRecv(t *testing.T) {
	rs, streamReady, cancel := newResumableTestSetup(t)
	defer cancel()
	defer rs.Close()

	stream := waitStream(t, streamReady)

	const numViews = 50
	var wg sync.WaitGroup
	var respCount atomic.Int32

	for i := int64(1); i <= numViews; i++ {
		wg.Add(1)
		go func(ver int64) {
			defer wg.Done()
			sv := newTestSyncView(1, ver, func(qviews.QueryViewAtWorkNode) bool {
				respCount.Add(1)
				return true
			}, nil)
			rs.Sync([]SyncView{sv})
		}(i)
	}
	wg.Wait()

	// Drain all sent requests and respond to each.
	deadline := time.After(3 * time.Second)
	responded := 0
	for responded < numViews {
		select {
		case req := <-stream.sendCh:
			if v := req.GetViews(); v != nil {
				for _, qv := range v.QueryViews {
					stream.injectResponse(qv)
					responded++
				}
			}
		case <-deadline:
			t.Fatalf("timeout: responded to %d/%d", responded, numViews)
		}
	}

	assert.True(t, waitForCond(func() bool { return respCount.Load() >= numViews }, 2*time.Second))
}

func TestResumable_SendBatchedEmptyAndSendError(t *testing.T) {
	rs := &resumableSyncer{node: qviews.NewQueryNode(1)}
	stream := newMockStream(context.Background())

	require.NoError(t, rs.sendBatched(stream, nil))
	assert.Empty(t, stream.collectSent())

	stream.setSendErr(io.ErrUnexpectedEOF)
	err := rs.sendBatched(stream, []*viewpb.QueryViewOfShard{newTestQNView(1, 1).IntoProto()})
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Empty(t, stream.collectSent())
}

func TestResumable_RecvLoopIgnoresNonViewResponse(t *testing.T) {
	rs := &resumableSyncer{node: qviews.NewQueryNode(1), pending: newPendingSyncQueryViews()}
	stream := newMockStream(context.Background())
	stream.recvCh <- &viewpb.SyncResponse{}
	close(stream.recvCh)

	rs.recvLoop(context.Background(), stream)
}

func TestResumable_SendLoopReturnsWhenContextDone(t *testing.T) {
	rs := &resumableSyncer{node: qviews.NewQueryNode(1), pending: newPendingSyncQueryViews()}
	stream := newMockStream(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	rs.sendLoop(ctx, stream)
	assert.Empty(t, stream.collectSent())
}

func newTestSyncViewWithState(
	nodeID int64,
	version int64,
	state qviews.QueryViewState,
	onResp func(qviews.QueryViewAtWorkNode) bool,
	onQueryNodeLost func(qviews.QueryNode),
) SyncView {
	view := newTestQNView(nodeID, version)
	pb := view.IntoProto()
	pb.Meta.State = viewpb.QueryViewState(state)
	return SyncView{
		View:            qviews.NewQueryViewAtWorkNodeFromProto(pb),
		OnSyncResponse:  onResp,
		OnQueryNodeLost: onQueryNodeLost,
	}
}

func TestResumable_MonotonicStreamIdentityMetadata(t *testing.T) {
	const coordEpoch uint64 = 42
	client := newMockViewSyncClient()
	node := qviews.NewQueryNode(1)
	client.addNode(node)

	var (
		mu         sync.Mutex
		identities []worknodehandler.QueryViewSyncStreamIdentity
	)
	streamReady := make(chan *mockStream, 8)
	client.openStreamFn = func(streamCtx context.Context, _ qviews.WorkNode) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
		md, ok := metadata.FromOutgoingContext(streamCtx)
		require.True(t, ok)
		id, ok := worknodehandler.DecodeQueryViewSyncStreamFromIncomingContext(metadata.NewIncomingContext(context.Background(), md))
		require.True(t, ok)
		mu.Lock()
		identities = append(identities, id)
		mu.Unlock()
		s := newMockStream(streamCtx)
		streamReady <- s
		return s, nil
	}

	rs := NewReliableSyncerWithEpoch(client, nil, nil, coordEpoch).(*reliableSyncer)
	defer rs.Close()

	require.NoError(t, rs.SyncViews(t.Context(), SyncGroup{
		ViewsByNode: map[qviews.WorkNodeKey][]SyncView{
			node.Key(): {{View: newTestQNView(1, 1)}},
		},
	}))
	s1 := waitStream(t, streamReady)
	// Break stream -> reconnect gets strictly higher seq under same coordEpoch.
	close(s1.recvCh)
	_ = waitStream(t, streamReady)

	// Simulate QN flapping (removed & drained, then rediscovered on same Coord):
	// new resumableSyncer MUST continue strictly increasing seq (never resetting to 1).
	client.removeNode(node)
	rs.drainRemovedNodes()
	client.addNode(node)
	require.NoError(t, rs.SyncViews(t.Context(), SyncGroup{
		ViewsByNode: map[qviews.WorkNodeKey][]SyncView{
			node.Key(): {{View: newTestQNView(1, 2)}},
		},
	}))
	_ = waitStream(t, streamReady)

	mu.Lock()
	defer mu.Unlock()
	require.GreaterOrEqual(t, len(identities), 3)
	for i, id := range identities {
		require.Equal(t, coordEpoch, id.CoordEpoch)
		if i > 0 {
			require.Greater(t, id.Seq, identities[i-1].Seq)
		}
	}
}

func TestReliableSyncer_RemovedSyncerCannotAllocateHigherSeqOrStealReplacement(t *testing.T) {
	const coordEpoch uint64 = 42
	client := newMockViewSyncClient()
	node := qviews.NewQueryNode(1)
	client.addNode(node)

	var (
		mu         sync.Mutex
		identities []worknodehandler.QueryViewSyncStreamIdentity
	)
	streamReady := make(chan *mockStream, 8)
	client.openStreamFn = func(streamCtx context.Context, _ qviews.WorkNode) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
		md, ok := metadata.FromOutgoingContext(streamCtx)
		require.True(t, ok)
		id, ok := worknodehandler.DecodeQueryViewSyncStreamFromIncomingContext(metadata.NewIncomingContext(context.Background(), md))
		require.True(t, ok)
		mu.Lock()
		identities = append(identities, id)
		mu.Unlock()
		s := newMockStream(streamCtx)
		streamReady <- s
		return s, nil
	}

	rs := NewReliableSyncerWithEpoch(client, nil, nil, coordEpoch).(*reliableSyncer)
	defer rs.Close()

	// Syncer A connects with seq=1.
	require.NoError(t, rs.SyncViews(t.Context(), SyncGroup{
		ViewsByNode: map[qviews.WorkNodeKey][]SyncView{
			node.Key(): {{View: newTestQNView(1, 1)}},
		},
	}))
	sA := waitStream(t, streamReady)
	rs.mu.Lock()
	syncerA := rs.resumableSyncers[node.Key()]
	rs.mu.Unlock()
	require.NotNil(t, syncerA)

	// Simulate the exact removal window: remove syncer A from rs.resumableSyncers
	// (canceling it under rs.mu), immediately allow QN to reappear and replacement
	// syncer B to connect (allocating seq=2), and THEN invoke syncer A's allocator
	// as if syncer A woke up from reconnect backoff!
	client.removeNode(node)
	rs.drainRemovedNodes()
	require.ErrorIs(t, syncerA.ctx.Err(), context.Canceled, "syncer A must be canceled under lock upon removal")

	client.addNode(node)
	require.NoError(t, rs.SyncViews(t.Context(), SyncGroup{
		ViewsByNode: map[qviews.WorkNodeKey][]SyncView{
			node.Key(): {{View: newTestQNView(1, 2)}},
		},
	}))
	sB := waitStream(t, streamReady)
	require.NotSame(t, sA, sB)

	// Even if syncer A somehow attempted to allocate a sequence after B was created,
	// its owner-verified allocStreamSeq MUST reject it (returning 0, false) without
	// bumping rs.streamSeq or stealing B's stream!
	seqBefore := rs.streamSeq.Load()
	seqA, okA := syncerA.nextStreamSeq()
	require.False(t, okA)
	require.Zero(t, seqA)
	require.Equal(t, seqBefore, rs.streamSeq.Load())

	// Verify B's stream received strictly higher seq than A's initial stream and stays open.
	mu.Lock()
	require.Len(t, identities, 2)
	require.Equal(t, uint64(1), identities[0].Seq)
	require.Equal(t, uint64(2), identities[1].Seq)
	mu.Unlock()
	require.Nil(t, sB.Context().Err())

	// Also verify that if A had ALREADY pre-allocated seq=1 BEFORE removal and
	// paused before reaching ViewSyncServer while B registered seq=2, ViewSyncServer
	// rejects A (seq=1 < seq=2) with Aborted and leaves B open.
	var applied int
	var applyMu sync.Mutex
	srv := worknodehandler.NewViewSyncServer(&testSyncApplyHandler{onApply: func() {
		applyMu.Lock()
		applied++
		applyMu.Unlock()
	}})
	inCtx := func(epoch, seq uint64) context.Context {
		out := worknodehandler.EncodeQueryViewSyncStreamToOutgoingContext(context.Background(), epoch, seq)
		md, _ := metadata.FromOutgoingContext(out)
		return metadata.NewIncomingContext(context.Background(), md)
	}
	srvB := newTestServerStream(inCtx(coordEpoch, 2))
	errChSrvB := make(chan error, 1)
	go func() { errChSrvB <- srv.SyncQueryView(srvB) }()
	srvB.recvCh <- &viewpb.SyncRequest{Request: &viewpb.SyncRequest_Views{Views: &viewpb.SyncQueryViewsRequest{
		QueryViews: []*viewpb.QueryViewOfShard{newTestQNView(1, 2).IntoProto()},
	}}}
	require.Eventually(t, func() bool {
		applyMu.Lock()
		defer applyMu.Unlock()
		return applied == 1
	}, 2*time.Second, 5*time.Millisecond)

	// Pre-allocated stale A (seq=1) arrives AFTER B (seq=2) -> rejected with Aborted, B stays active!
	srvA := newTestServerStream(inCtx(coordEpoch, 1))
	require.Equal(t, codes.Aborted, grpcstatus.Code(srv.SyncQueryView(srvA)))
	srvB.recvCh <- &viewpb.SyncRequest{Request: &viewpb.SyncRequest_Views{Views: &viewpb.SyncQueryViewsRequest{
		QueryViews: []*viewpb.QueryViewOfShard{newTestQNView(1, 3).IntoProto()},
	}}}
	require.Eventually(t, func() bool {
		applyMu.Lock()
		defer applyMu.Unlock()
		return applied == 2
	}, 2*time.Second, 5*time.Millisecond)
	close(srvB.recvCh)
	require.NoError(t, <-errChSrvB)
}

type testSyncApplyHandler struct {
	onApply func()
}

func (h *testSyncApplyHandler) ApplyViews([]worknodehandler.ApplyView) {
	if h.onApply != nil {
		h.onApply()
	}
}

func (*testSyncApplyHandler) TakeViewFeedback() qviews.ViewFeedbackWindow {
	return qviews.ViewFeedbackWindow{}
}
func (*testSyncApplyHandler) ViewFeedbackReady() <-chan struct{} { return nil }

type testServerStream struct {
	ctx    context.Context
	recvCh chan *viewpb.SyncRequest
	sendCh chan *viewpb.SyncResponse
}

func newTestServerStream(ctx context.Context) *testServerStream {
	return &testServerStream{
		ctx:    ctx,
		recvCh: make(chan *viewpb.SyncRequest, 8),
		sendCh: make(chan *viewpb.SyncResponse, 8),
	}
}

func (s *testServerStream) Send(r *viewpb.SyncResponse) error { s.sendCh <- r; return nil }
func (s *testServerStream) Recv() (*viewpb.SyncRequest, error) {
	r, ok := <-s.recvCh
	if !ok {
		return nil, io.EOF
	}
	return r, nil
}
func (s *testServerStream) SetHeader(metadata.MD) error  { return nil }
func (s *testServerStream) SendHeader(metadata.MD) error { return nil }
func (s *testServerStream) SetTrailer(metadata.MD)       {}
func (s *testServerStream) Context() context.Context     { return s.ctx }
func (s *testServerStream) SendMsg(any) error            { return nil }
func (s *testServerStream) RecvMsg(any) error            { return nil }
