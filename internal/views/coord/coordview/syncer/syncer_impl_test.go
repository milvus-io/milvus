package syncer

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// reliableTestSetup creates a ReliableSyncer backed by a mockViewSyncClient.
// Streams are created with the syncer's ctx and exposed via streamReady channel.
type reliableTestSetup struct {
	syncer      ReliableSyncer
	client      *mockViewSyncClient
	streamReady chan *mockStream
}

func newReliableTestSetup(t *testing.T, nodes ...qviews.WorkNode) *reliableTestSetup {
	t.Helper()
	client := newMockViewSyncClient()
	for _, n := range nodes {
		client.addNode(n)
	}

	streamReady := make(chan *mockStream, 10)
	client.openStreamFn = func(ctx context.Context, _ qviews.WorkNode) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
		s := newMockStream(ctx)
		streamReady <- s
		return s, nil
	}

	syncer := NewReliableSyncer(client, nil, nil)
	return &reliableTestSetup{
		syncer:      syncer,
		client:      client,
		streamReady: streamReady,
	}
}

func (s *reliableTestSetup) waitStream(t *testing.T) *mockStream {
	t.Helper()
	select {
	case stream := <-s.streamReady:
		return stream
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for stream")
		return nil
	}
}

func TestReliable_NormalFlow(t *testing.T) {
	node := qviews.NewQueryNode(1)
	setup := newReliableTestSetup(t, node)
	defer setup.syncer.Close()

	var respCalled atomic.Bool
	sv := newTestSyncView(1, 1, func(resp qviews.QueryViewAtWorkNode) bool {
		respCalled.Store(true)
		return true
	}, nil)

	err := setup.syncer.SyncViews(context.Background(), newTestSyncGroup(sv))
	require.NoError(t, err)

	stream := setup.waitStream(t)

	// Wait for send.
	req, ok := stream.waitSend(time.Second)
	require.True(t, ok)
	require.NotNil(t, req.GetViews())

	// Inject response.
	stream.injectResponse(sv.View.IntoProto())

	// Wait for callback.
	assert.True(t, waitForCond(respCalled.Load, time.Second))
}

func TestReliable_NodeNotFound_NotifiesQueryNodeLostAsynchronously(t *testing.T) {
	// The test directory confirms this ID is absent.
	setup := newReliableTestSetup(t)
	defer setup.syncer.Close()

	firstLostStarted := make(chan struct{})
	secondLostStarted := make(chan struct{})
	releaseFirstLost := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(releaseFirstLost) })

	sv1 := newTestSyncView(1, 1, nil, func(qviews.QueryNode) {
		close(firstLostStarted)
		<-releaseFirstLost
	})
	sv2 := newTestSyncView(1, 2, nil, func(qviews.QueryNode) {
		close(secondLostStarted)
	})

	group := newTestSyncGroup(sv1, sv2)
	syncReturned := make(chan error, 1)
	go func() {
		syncReturned <- setup.syncer.SyncViews(context.Background(), group)
	}()

	select {
	case err := <-syncReturned:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("SyncViews should not wait for OnQueryNodeLost callback to complete")
	}

	select {
	case <-firstLostStarted:
	case <-time.After(time.Second):
		t.Fatal("OnQueryNodeLost should be notified for lost query node")
	}

	select {
	case <-secondLostStarted:
		t.Fatal("lost-node notifications for one node should run in one goroutine")
	case <-time.After(50 * testTimeUnit):
	}

	// The caller owns this slice again after SyncViews returns. Hold the
	// first notification while replacing the second entry in its buffer.
	group.ViewsByNode[sv1.View.WorkNode().Key()][1] = newTestSyncView(2, 3, nil, func(qviews.QueryNode) {
		t.Error("caller buffer reused by the loss callback")
	})
	releaseOnce.Do(func() { close(releaseFirstLost) })
	select {
	case <-secondLostStarted:
	case <-time.After(time.Second):
		t.Fatal("OnQueryNodeLost should continue notifying remaining views")
	}
}

func TestReliable_StreamingNodeNotFoundDoesNotCallQueryNodeLost(t *testing.T) {
	setup := newReliableTestSetup(t)
	defer setup.syncer.Close()

	var lostCalled atomic.Bool
	sv := SyncView{
		View:            newTestSNView(1),
		OnQueryNodeLost: func(qviews.QueryNode) { lostCalled.Store(true) },
	}

	err := setup.syncer.SyncViews(context.Background(), newTestSyncGroup(sv))
	require.NoError(t, err)

	assert.False(t, lostCalled.Load(), "StreamingNode loss should not invoke OnQueryNodeLost")
}

func TestReliable_LazyCreation(t *testing.T) {
	node := qviews.NewQueryNode(1)
	client := newMockViewSyncClient()
	client.addNode(node)

	var streamOpened atomic.Bool
	client.openStreamFn = func(ctx context.Context, _ qviews.WorkNode) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
		streamOpened.Store(true)
		return newMockStream(ctx), nil
	}

	syncer := NewReliableSyncer(client, nil, nil)
	defer syncer.Close()

	// No stream opened initially.
	time.Sleep(20 * testTimeUnit)
	assert.False(t, streamOpened.Load(), "no stream should be opened before SyncViews")

	// Trigger lazy creation.
	sv := newTestSyncView(1, 1, nil, nil)
	err := syncer.SyncViews(context.Background(), newTestSyncGroup(sv))
	require.NoError(t, err)

	assert.True(t, waitForCond(streamOpened.Load, time.Second),
		"stream should be opened on first SyncViews")
}

func TestReliable_QueryNodeLostViaWatch(t *testing.T) {
	node := qviews.NewQueryNode(1)
	setup := newReliableTestSetup(t, node)
	defer setup.syncer.Close()

	var lostCalled atomic.Bool
	sv := newTestSyncView(1, 1,
		func(qviews.QueryViewAtWorkNode) bool { return false },
		func(qviews.QueryNode) { lostCalled.Store(true) },
	)

	err := setup.syncer.SyncViews(context.Background(), newTestSyncGroup(sv))
	require.NoError(t, err)

	// Wait for stream and the view to be sent.
	stream := setup.waitStream(t)
	stream.waitSend(time.Second)

	// Remove node from service discovery.
	setup.client.removeNode(node)
	setup.client.notifyNodeChanged()

	assert.True(t, waitForCond(lostCalled.Load, 2*time.Second),
		"OnQueryNodeLost should be called after node removal")
}

func TestReliable_NodeChangedNotifierIsNonBlocking(t *testing.T) {
	node := qviews.NewQueryNode(1)
	setup := newReliableTestSetup(t, node)
	defer setup.syncer.Close()

	require.NoError(t, setup.syncer.SyncViews(context.Background(), newTestSyncGroup(
		newTestSyncView(1, 1, func(qviews.QueryViewAtWorkNode) bool { return false }, nil),
	)))
	setup.waitStream(t)

	drainStarted := make(chan struct{})
	releaseDrain := make(chan struct{})
	var startedOnce sync.Once
	setup.client.isNodeLostFn = func(qviews.WorkNode) bool {
		startedOnce.Do(func() { close(drainStarted) })
		<-releaseDrain
		return false
	}

	notifierReturned := make(chan struct{})
	go func() {
		setup.client.notifyNodeChanged()
		close(notifierReturned)
	}()

	select {
	case <-drainStarted:
	case <-time.After(time.Second):
		close(releaseDrain)
		t.Fatal("node-change drain did not start")
	}

	select {
	case <-notifierReturned:
	case <-time.After(50 * testTimeUnit):
		close(releaseDrain)
		t.Fatal("node-changed notifier waited for drain work")
	}
	close(releaseDrain)
}

func TestReliable_StreamBreakRecovery(t *testing.T) {
	node := qviews.NewQueryNode(1)
	setup := newReliableTestSetup(t, node)
	defer setup.syncer.Close()

	sv := newTestSyncView(1, 1,
		func(qviews.QueryViewAtWorkNode) bool { return false },
		nil,
	)

	err := setup.syncer.SyncViews(context.Background(), newTestSyncGroup(sv))
	require.NoError(t, err)

	// Wait for first stream and the view to be sent.
	s1 := setup.waitStream(t)
	s1.waitSend(time.Second)

	// Break stream.
	close(s1.recvCh)

	// Wait for reconnect.
	s2 := setup.waitStream(t)

	// Pending view should be re-pushed.
	req, ok := s2.waitSend(time.Second)
	require.True(t, ok, "view should be re-pushed on reconnect")
	assert.Len(t, req.GetViews().QueryViews, 1)
}

func TestReliable_EntryReplacement(t *testing.T) {
	node := qviews.NewQueryNode(1)
	setup := newReliableTestSetup(t, node)
	defer setup.syncer.Close()

	var oldCalled, newCalled atomic.Bool
	sv1 := newTestSyncView(1, 1, func(qviews.QueryViewAtWorkNode) bool {
		oldCalled.Store(true)
		return true
	}, nil)
	sv2 := newTestSyncView(1, 1, func(qviews.QueryViewAtWorkNode) bool {
		newCalled.Store(true)
		return true
	}, nil)

	// First SyncViews triggers lazy syncer creation which opens the stream.
	err := setup.syncer.SyncViews(context.Background(), newTestSyncGroup(sv1))
	require.NoError(t, err)

	stream := setup.waitStream(t)
	stream.waitSend(time.Second)

	err = setup.syncer.SyncViews(context.Background(), newTestSyncGroup(sv2))
	require.NoError(t, err)
	stream.waitSend(time.Second)

	// Inject response — should invoke the new callback.
	stream.injectResponse(sv2.View.IntoProto())

	assert.True(t, waitForCond(newCalled.Load, time.Second))
	assert.False(t, oldCalled.Load(), "old callback should be silently replaced")
}

func TestReliable_OnSyncResponseFalse_ContinueMonitoring(t *testing.T) {
	node := qviews.NewQueryNode(1)
	setup := newReliableTestSetup(t, node)
	defer setup.syncer.Close()

	var callCount atomic.Int32
	sv := newTestSyncView(1, 1, func(qviews.QueryViewAtWorkNode) bool {
		n := callCount.Add(1)
		return n >= 2 // return false on first call, true on second
	}, nil)

	err := setup.syncer.SyncViews(context.Background(), newTestSyncGroup(sv))
	require.NoError(t, err)

	stream := setup.waitStream(t)
	stream.waitSend(time.Second)

	// First response — callback returns false → entry stays.
	stream.injectResponse(sv.View.IntoProto())
	assert.True(t, waitForCond(func() bool { return callCount.Load() >= 1 }, time.Second))

	// Second response — callback returns true → entry removed.
	stream.injectResponse(sv.View.IntoProto())
	assert.True(t, waitForCond(func() bool { return callCount.Load() >= 2 }, time.Second))

	// Third response — entry already removed, callback should NOT be called.
	stream.injectResponse(sv.View.IntoProto())
	time.Sleep(20 * testTimeUnit)
	assert.Equal(t, int32(2), callCount.Load(), "callback should not be called after entry removal")
}

func TestReliable_ClosedReturnsError(t *testing.T) {
	setup := newReliableTestSetup(t)

	err := setup.syncer.Close()
	require.NoError(t, err)

	sv := newTestSyncView(1, 1, nil, nil)
	err = setup.syncer.SyncViews(context.Background(), newTestSyncGroup(sv))
	assert.ErrorIs(t, err, ErrSyncerClosed)
}

func TestReliable_ConcurrentSyncViews(t *testing.T) {
	node := qviews.NewQueryNode(1)
	setup := newReliableTestSetup(t, node)
	defer setup.syncer.Close()

	const numGoroutines = 10
	var wg sync.WaitGroup
	wg.Add(numGoroutines)

	for i := 0; i < numGoroutines; i++ {
		go func(idx int) {
			defer wg.Done()
			sv := newTestSyncView(1, int64(idx+1), func(qviews.QueryViewAtWorkNode) bool { return true }, nil)
			err := setup.syncer.SyncViews(context.Background(), newTestSyncGroup(sv))
			assert.NoError(t, err)
		}(i)
	}

	wg.Wait()

	stream := setup.waitStream(t)

	// All views should eventually be sent (no panics, no deadlocks).
	var totalViews int
	deadline := time.After(2 * time.Second)
	for totalViews < numGoroutines {
		select {
		case req := <-stream.sendCh:
			if v := req.GetViews(); v != nil {
				totalViews += len(v.QueryViews)
			}
		case <-deadline:
			t.Fatalf("timeout: received %d/%d views", totalViews, numGoroutines)
		}
	}
}

func TestReliable_IdempotentResponse(t *testing.T) {
	node := qviews.NewQueryNode(1)
	setup := newReliableTestSetup(t, node)
	defer setup.syncer.Close()

	var callCount atomic.Int32
	sv := newTestSyncView(1, 1, func(qviews.QueryViewAtWorkNode) bool {
		callCount.Add(1)
		return true // remove on first response
	}, nil)

	err := setup.syncer.SyncViews(context.Background(), newTestSyncGroup(sv))
	require.NoError(t, err)

	stream := setup.waitStream(t)
	stream.waitSend(time.Second)

	// First response removes the entry.
	stream.injectResponse(sv.View.IntoProto())
	assert.True(t, waitForCond(func() bool { return callCount.Load() >= 1 }, time.Second))

	// Second response — entry already gone → no-op.
	stream.injectResponse(sv.View.IntoProto())
	time.Sleep(20 * testTimeUnit)
	assert.Equal(t, int32(1), callCount.Load(), "second response should be no-op")
}

func TestReliable_NodeRemovedDuringSync(t *testing.T) {
	node := qviews.NewQueryNode(1)
	setup := newReliableTestSetup(t, node)
	defer setup.syncer.Close()

	var lostCalled atomic.Bool
	sv := newTestSyncView(1, 1,
		func(qviews.QueryViewAtWorkNode) bool { return false },
		func(qviews.QueryNode) { lostCalled.Store(true) },
	)

	err := setup.syncer.SyncViews(context.Background(), newTestSyncGroup(sv))
	require.NoError(t, err)

	// Wait for the stream and view to propagate.
	stream := setup.waitStream(t)
	stream.waitSend(time.Second)

	// Remove node.
	setup.client.removeNode(node)
	setup.client.notifyNodeChanged()

	// The view should be drained via OnQueryNodeLost.
	assert.True(t, waitForCond(lostCalled.Load, 2*time.Second))
}

func TestReliable_NodeChangeDrainCannotInterleaveWithLazyCreation(t *testing.T) {
	node := qviews.NewQueryNode(1)
	setup := newReliableTestSetup(t, node)
	defer setup.syncer.Close()

	firstAliveEntered := make(chan struct{})
	releaseFirstAlive := make(chan struct{})
	var aliveCalls atomic.Int32
	setup.client.isNodeLostFn = func(node qviews.WorkNode) bool {
		if aliveCalls.Add(1) == 1 {
			close(firstAliveEntered)
			<-releaseFirstAlive
			return false
		}
		setup.client.mu.Lock()
		defer setup.client.mu.Unlock()
		return !setup.client.aliveNodes[node.Key()]
	}

	var lostCalled atomic.Bool
	sv := newTestSyncView(1, 1, nil, func(qviews.QueryNode) {
		lostCalled.Store(true)
	})
	syncReturned := make(chan error, 1)
	go func() {
		syncReturned <- setup.syncer.SyncViews(context.Background(), newTestSyncGroup(sv))
	}()

	select {
	case <-firstAliveEntered:
	case <-time.After(time.Second):
		t.Fatal("IsNodeLost should be called during lazy syncer creation")
	}

	setup.client.removeNode(node)
	notifyReturned := make(chan struct{})
	go func() {
		setup.client.notifyNodeChanged()
		close(notifyReturned)
	}()

	select {
	case <-notifyReturned:
	case <-time.After(time.Second):
		t.Fatal("node-changed notifier should not wait for drain work")
	}

	close(releaseFirstAlive)
	select {
	case err := <-syncReturned:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("SyncViews should finish after IsNodeLost is released")
	}
	assert.True(t, waitForCond(lostCalled.Load, time.Second),
		"node-change drain should run after lazy syncer creation")
}

func TestReliable_SyncViewsToNodeEnqueuesBeforeNodeChangeDrain(t *testing.T) {
	node := qviews.NewQueryNode(1)
	setup := newReliableTestSetup(t, node)
	defer setup.syncer.Close()

	err := setup.syncer.SyncViews(context.Background(), newTestSyncGroup(newTestSyncView(1, 1, nil, nil)))
	require.NoError(t, err)
	stream := setup.waitStream(t)
	stream.waitSend(time.Second)

	var lostCalled atomic.Bool
	sv := newTestSyncView(1, 2, nil, func(qviews.QueryNode) {
		lostCalled.Store(true)
	})
	inner := setup.syncer.(*reliableSyncer)
	closed, lostViews := inner.syncViewsToNode(context.Background(), node.Key(), []SyncView{sv})
	require.False(t, closed)
	require.Empty(t, lostViews)

	setup.client.removeNode(node)
	setup.client.notifyNodeChanged()

	assert.True(t, waitForCond(lostCalled.Load, 2*time.Second),
		"views enqueued by syncViewsToNode must be drained if node-change drain runs immediately after")
}

func TestReliable_SyncViewsContextCanceled(t *testing.T) {
	setup := newReliableTestSetup(t)
	defer setup.syncer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := setup.syncer.SyncViews(ctx, newTestSyncGroup())
	require.ErrorIs(t, err, context.Canceled)
}

func TestReliable_EmptyViewListDoesNotCreateSyncer(t *testing.T) {
	node := qviews.NewQueryNode(1)
	setup := newReliableTestSetup(t, node)
	defer setup.syncer.Close()

	err := setup.syncer.SyncViews(context.Background(), SyncGroup{
		ViewsByNode: map[qviews.WorkNodeKey][]SyncView{
			node.Key(): nil,
		},
	})
	require.NoError(t, err)

	inner := setup.syncer.(*reliableSyncer)
	inner.mu.Lock()
	defer inner.mu.Unlock()
	assert.Empty(t, inner.resumableSyncers)
}

func TestReliable_CloseIsIdempotent(t *testing.T) {
	setup := newReliableTestSetup(t)
	require.NoError(t, setup.syncer.Close())
	require.NoError(t, setup.syncer.Close())
}

func TestReliable_InitialPChannelsAndLaterViews(t *testing.T) {
	client := newMockViewSyncClient()
	initial := qviews.StreamingNode{PChannel: "initial"}
	client.addNode(initial)
	type openedStream struct {
		node   qviews.WorkNode
		stream *mockStream
	}
	opened := make(chan openedStream, 8)
	client.openStreamFn = func(ctx context.Context, node qviews.WorkNode) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
		stream := newMockStream(ctx)
		opened <- openedStream{node: node, stream: stream}
		return stream, nil
	}
	s := NewReliableSyncer(client, nil, []string{initial.PChannel, initial.PChannel})
	defer s.Close()
	next := func() openedStream {
		select {
		case stream := <-opened:
			return stream
		case <-time.After(time.Second):
			t.Fatal("missing SN stream")
			return openedStream{}
		}
	}
	first := next()
	require.Equal(t, initial, first.node)
	require.Empty(t, first.stream.sendCh, "initial channels need no pending View")

	// The first View for a channel absent from the startup snapshot creates it.
	view := newTestSNView(1)
	client.addNode(view.WorkNode())
	acked := make(chan struct{})
	require.NoError(t, s.SyncViews(t.Context(), newTestSyncGroup(SyncView{
		View: view, OnSyncResponse: func(qviews.QueryViewAtWorkNode) bool { close(acked); return true },
	})))
	later := next()
	require.Equal(t, view.WorkNode(), later.node)
	_, sent := later.stream.waitSend(time.Second)
	require.True(t, sent)
	later.stream.injectResponse(view.IntoProto())
	require.True(t, waitFor(acked, time.Second))

	// Empty pending state must not stop the new target from reconnecting.
	close(later.stream.recvCh)
	reconnected := next()
	require.Equal(t, later.node, reconnected.node)
	require.Empty(t, reconnected.stream.sendCh)
	require.Empty(t, opened, "duplicate initial channels must share a syncer")
	require.NoError(t, s.Close())
	require.ErrorIs(t, first.stream.Context().Err(), context.Canceled)
	require.ErrorIs(t, reconnected.stream.Context().Err(), context.Canceled)
}
