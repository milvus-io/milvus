package syncer

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/internal/views/coord/nodeview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// Capture the resolver's existing subscription. The syncer may neither
// register another watcher nor list all nodes on an enqueue or a drain.
func syncWorkerRoutes(t *testing.T, manager *fakeQueryNodeViewSyncClient) (*nodeview.QueryNodePublisher, func(int64, *qnmanager.NodeInfo)) {
	t.Helper()
	var onNode func(int64, *qnmanager.NodeInfo)
	defer mockey.Mock((*fakeQueryNodeViewSyncClient).RegisterQueryNodeListener).To(
		func(_ *fakeQueryNodeViewSyncClient, _ context.Context, listener func(int64, *qnmanager.NodeInfo)) (func(), error) {
			onNode = listener
			return func() {}, nil
		}).Build().UnPatch()
	list := mockey.Mock((*fakeQueryNodeViewSyncClient).GetAllQueryNodes).Return(nil, context.DeadlineExceeded).Build()
	t.Cleanup(func() { list.UnPatch(); assert.Zero(t, list.Times()) })
	return newSyncWorkers(t, manager), onNode
}

func TestWorkerSyncConfirmedLossWithoutBalancePublication(t *testing.T) {
	for _, phase := range []string{"first empty list", "delete before route", "superseded lease"} {
		t.Run(phase, func(t *testing.T) {
			manager := &fakeQueryNodeViewSyncClient{}
			open := mockey.Mock((*fakeQueryNodeViewSyncClient).CreateViewSyncClient).Return(nil, context.DeadlineExceeded).Build()
			defer open.UnPatch()
			workers, resolve := syncWorkerRoutes(t, manager)
			var publications atomic.Int32
			defer workers.RegisterNodeListener(func(int64, *api.NodeInfo) { publications.Add(1) })()
			client := NewDefaultViewSyncClient(workers, manager, nil)
			s := NewReliableSyncer(client, nil, nil).(*reliableSyncer)
			defer s.Close()
			lost := make(chan int64, 2)
			sv := newTestSyncView(1, 1, nil, func(node qviews.QueryNode) { lost <- node.ID })
			require.NoError(t, s.SyncViews(t.Context(), newTestSyncGroup(sv)))
			route := &qnmanager.NodeInfo{ServerID: 1, Address: "worker", LeaseID: 8}
			session := &nodeview.Session{ServerID: 1, Worker: true, Address: "worker", LeaseID: 8}
			switch phase {
			case "first empty list":
				resolve(1, route)
			case "delete before route":
				workers.BeginSessions(1, map[int64]*nodeview.Session{1: session})
				workers.FinishSessions()
			case "superseded lease":
				session.Superseded = true
				workers.BeginSessions(1, map[int64]*nodeview.Session{1: session})
				workers.FinishSessions()
				resolve(1, route)
				resolve(1, nil)
			}

			// Force an observation of the intermediate state before allowing
			// the actual loss notification to drive the final drain.
			s.drainRemovedNodes()
			s.mu.Lock()
			rs := s.resumableSyncers[sv.View.WorkNode().Key()]
			s.mu.Unlock()
			require.NotNil(t, rs)
			require.Len(t, rs.pending.CollectProtos(), 1)
			require.Empty(t, lost)
			require.False(t, client.IsNodeLost(qviews.NewQueryNode(1)))
			if phase == "first empty list" {
				workers.BeginSessions(2, nil)
			} else {
				workers.BeginSessions(2, map[int64]*nodeview.Session{1: nil})
			}
			workers.FinishSessions()
			resolve(1, route)
			select {
			case id := <-lost:
				require.EqualValues(t, 1, id)
			case <-time.After(2 * time.Second):
				t.Fatal("missed authoritative deletion without a node publication")
			}
			require.True(t, client.IsNodeLost(qviews.NewQueryNode(1)))
			require.Empty(t, rs.pending.CollectProtos())
			require.NoError(t, s.Close())
			require.Empty(t, lost)
			require.Zero(t, publications.Load())
			require.Zero(t, open.Times())
		})
	}
}

func TestWorkerSyncTransportRetryAndRevocation(t *testing.T) {
	manager := &fakeQueryNodeViewSyncClient{}
	workers, resolve := syncWorkerRoutes(t, manager)
	client := NewDefaultViewSyncClient(workers, manager, nil)
	var attempts atomic.Int32
	defer mockey.Mock((*fakeQueryNodeViewSyncClient).CreateViewSyncClient).To(
		func(_ *fakeQueryNodeViewSyncClient, _ context.Context, id int64) (viewpb.ViewSyncServiceClient, error) {
			assert.EqualValues(t, 1, id)
			if attempts.Add(1) == 1 {
				return nil, context.DeadlineExceeded
			}
			return &capturingViewSyncServiceClient{}, nil
		}).Build().UnPatch()
	opens := make(chan *mockStream, 4)
	defer mockey.Mock((*capturingViewSyncServiceClient).SyncQueryView).To(
		func(_ *capturingViewSyncServiceClient, ctx context.Context, _ ...grpc.CallOption) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
			stream := newMockStream(ctx)
			opens <- stream
			return stream, nil
		}).Build().UnPatch()

	s := NewReliableSyncer(client, nil, nil).(*reliableSyncer)
	defer s.Close()
	var callbacks atomic.Int32
	lost, ack := make(chan struct{}, 1), make(chan struct{}, 1)
	sv := newTestSyncView(1, 1, func(qviews.QueryViewAtWorkNode) bool {
		callbacks.Add(1)
		ack <- struct{}{}
		return false
	}, func(qviews.QueryNode) { lost <- struct{}{} })
	require.NoError(t, s.SyncViews(t.Context(), newTestSyncGroup(sv)))
	session := nodeview.Session{ServerID: 1, Worker: true, Address: "worker", LeaseID: 5}
	publish := func(revision int64, session nodeview.Session) {
		workers.BeginSessions(revision, map[int64]*nodeview.Session{1: &session})
		workers.FinishSessions()
	}
	route := &qnmanager.NodeInfo{ServerID: 1, Address: "worker", LeaseID: 5}
	publish(1, session)
	resolve(1, route)
	next := func() *mockStream {
		stream := waitStream(t, opens)
		req, ok := stream.waitSend(time.Second)
		require.True(t, ok)
		require.Len(t, req.GetViews().GetQueryViews(), 1)
		require.Empty(t, lost)
		return stream
	}
	first := next()
	require.EqualValues(t, 2, attempts.Load())
	session.Stopping = true
	publish(2, session)
	require.NoError(t, first.Context().Err())
	first.injectResponse(sv.View.IntoProto())
	require.True(t, waitFor(ack, time.Second))
	resolve(1, nil)
	require.True(t, waitFor(first.Context().Done(), time.Second))
	s.drainRemovedNodes()
	require.Empty(t, lost)
	resolve(1, route)
	second := next()
	require.EqualValues(t, 1, first.closeCount())

	// The same ID now has a different lease. The stale resolver replay cannot
	// resurrect the old stream, and the pending view is sent on a fresh one.
	session.LeaseID++
	publish(3, session)
	resolve(1, route)
	require.True(t, waitFor(second.Context().Done(), time.Second))
	require.False(t, workers.Lookup(1).Routable)
	resolve(1, &qnmanager.NodeInfo{ServerID: 1, Address: "worker", LeaseID: 6})
	third := next()
	session.Superseded = true
	publish(4, session)
	require.True(t, waitFor(third.Context().Done(), time.Second))
	s.drainRemovedNodes()
	require.Empty(t, lost)
	require.EqualValues(t, 4, attempts.Load())
	resolve(1, nil)
	workers.BeginSessions(5, map[int64]*nodeview.Session{1: nil})
	workers.FinishSessions()
	require.True(t, waitFor(lost, 2*time.Second))
	require.NoError(t, s.Close())
	require.EqualValues(t, 1, callbacks.Load())
	require.EqualValues(t, 1, second.closeCount())
	require.EqualValues(t, 1, third.closeCount())
	require.Empty(t, opens)
	require.Empty(t, lost)
}

func TestWorkerSyncRouteWithdrawnDuringConnect(t *testing.T) {
	manager := &fakeQueryNodeViewSyncClient{}
	workers, resolve := syncWorkerRoutes(t, manager)
	workers.BeginSessions(1, map[int64]*nodeview.Session{1: {ServerID: 1, Worker: true, Address: "worker"}})
	workers.FinishSessions()
	resolve(1, &qnmanager.NodeInfo{ServerID: 1, Address: "worker"})
	client := NewDefaultViewSyncClient(workers, manager, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	defer mockey.Mock((*fakeQueryNodeViewSyncClient).CreateViewSyncClient).To(
		func(_ *fakeQueryNodeViewSyncClient, _ context.Context, _ int64) (viewpb.ViewSyncServiceClient, error) {
			close(entered)
			<-release
			return &capturingViewSyncServiceClient{}, nil
		}).Build().UnPatch()
	connect := mockey.Mock((*capturingViewSyncServiceClient).SyncQueryView).Return(nil, context.DeadlineExceeded).Build()
	defer connect.UnPatch()
	result := make(chan error, 1)
	go func() {
		_, err := client.OpenSyncStream(t.Context(), qviews.NewQueryNode(1))
		result <- err
	}()
	<-entered
	resolve(1, nil)
	close(release)
	require.ErrorIs(t, <-result, context.Canceled)
	require.Zero(t, connect.Times())
}

func TestWorkerSyncCloseJoinsLastLoss(t *testing.T) {
	workers := newSyncWorkers(t, &fakeQueryNodeViewSyncClient{})
	workers.BeginSessions(1, nil)
	workers.FinishSessions()
	s := NewReliableSyncer(NewDefaultViewSyncClient(workers, nil, nil), nil, nil).(*reliableSyncer)
	started, release := make(chan struct{}), make(chan struct{})
	var finished atomic.Bool
	sv := newTestSyncView(1, 1, nil, func(qviews.QueryNode) {
		close(started)
		<-release
		finished.Store(true)
	})
	require.NoError(t, s.SyncViews(t.Context(), newTestSyncGroup(sv)))
	<-started
	var stops sync.WaitGroup
	for range 3 {
		stops.Go(func() {
			assert.NoError(t, s.Close())
			assert.True(t, finished.Load())
		})
	}
	<-s.ctx.Done()
	require.ErrorIs(t, s.SyncViews(t.Context(), newTestSyncGroup(sv)), ErrSyncerClosed)
	close(release)
	stops.Wait()
}

func TestWorkerSyncFencesBufferedTraffic(t *testing.T) {
	manager := &fakeQueryNodeViewSyncClient{viewClient: &capturingViewSyncServiceClient{}}
	workers, resolve := syncWorkerRoutes(t, manager)
	workers.BeginSessions(1, map[int64]*nodeview.Session{1: {ServerID: 1, Worker: true, Address: "worker"}})
	workers.FinishSessions()
	resolve(1, &qnmanager.NodeInfo{ServerID: 1, Address: "worker"})
	client := NewDefaultViewSyncClient(workers, manager, nil)
	// This transport already buffered a reply and has not seen cancellation.
	transport := newMockStream(t.Context())
	transport.injectResponse(newTestQNView(1, 1).IntoProto())
	defer mockey.Mock((*capturingViewSyncServiceClient).SyncQueryView).Return(transport, nil).Build().UnPatch()
	stream, err := client.OpenSyncStream(t.Context(), qviews.NewQueryNode(1))
	require.NoError(t, err)
	resolve(1, nil)
	require.ErrorIs(t, stream.Send(&viewpb.SyncRequest{}), context.Canceled)
	require.Empty(t, transport.collectSent())
	resp, err := stream.Recv()
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, resp)
	require.NoError(t, stream.CloseSend())
	require.EqualValues(t, 1, transport.closeCount())
	require.False(t, client.IsNodeLost(qviews.NewQueryNode(1)))
}
