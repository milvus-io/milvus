package grpcquerynode

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

type distributedQueryNodeTaskFunc func(context.Context) error

func (f distributedQueryNodeTaskFunc) Execute(ctx context.Context) error {
	return f(ctx)
}

func TestLazyQNSegmentManagerNilCallbacksUseNodeScheduler(t *testing.T) {
	scheduler := nodescheduler.New(1)
	t.Cleanup(scheduler.Close)

	started := make(chan struct{})
	releaseBlocker := make(chan struct{})
	blocker := scheduler.Submit(distributedQueryNodeTaskFunc(func(context.Context) error {
		close(started)
		<-releaseBlocker
		return nil
	}))
	<-started

	mgr := &lazyQNSegmentManager{scheduler: scheduler}
	unrecoverable := make(chan struct{}, 1)
	dropped := make(chan struct{}, 1)
	mgr.Acquire(qnview.AcquireSegments{OnUnrecoverable: func(failures ...*viewpb.SegmentPerparingFailure) {
		assert.Empty(t, failures, "an unavailable runtime has no segment capacity failure")
		unrecoverable <- struct{}{}
	}})
	mgr.Acquire(qnview.AcquireSegments{})
	mgr.Release(qnview.ReleaseSegments{OnDropped: func() { dropped <- struct{}{} }})

	select {
	case <-unrecoverable:
		t.Fatal("acquire callback bypassed node scheduler")
	case <-dropped:
		t.Fatal("release callback bypassed node scheduler")
	case <-time.After(20 * time.Millisecond):
	}

	close(releaseBlocker)
	require.NoError(t, blocker.Wait(context.Background()))
	select {
	case <-unrecoverable:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for acquire callback")
	}
	select {
	case <-dropped:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for release callback")
	}
}

func TestLazyQNSegmentManagerSealedPKCandidates(t *testing.T) {
	key := qviews.QueryViewKey{ShardID: qviews.ShardID{VChannel: "channel"}}
	partitions := []*viewpb.QueryViewOfPartition{{PartitionId: 10, SegmentIds: []int64{100}}}
	mgr := &lazyQNSegmentManager{}
	require.Empty(t, mgr.SealedPKCandidates(key, partitions))

	want := []pkoracle.PKFilterTarget{pkoracle.NewBloomFilterSet(100, 10, commonpb.SegmentState_Sealed)}
	patch := mockey.Mock((*qnview.SegmentResourceManager).SealedPKCandidates).To(func(_ *qnview.SegmentResourceManager, gotKey qviews.QueryViewKey, gotPartitions []*viewpb.QueryViewOfPartition) []pkoracle.PKFilterTarget {
		require.Equal(t, key, gotKey)
		require.Equal(t, partitions, gotPartitions)
		return want
	}).Build()
	defer patch.UnPatch()
	mgr.build = func() qnview.SegmentManager { return &qnview.SegmentResourceManager{} }
	require.Equal(t, want, mgr.SealedPKCandidates(key, partitions))
}

func TestRegisterQueryViewServers(t *testing.T) {
	server := &Server{grpcServer: grpc.NewServer()}
	server.registerQueryViewServers()
	t.Cleanup(server.grpcServer.Stop)

	services := server.grpcServer.GetServiceInfo()
	_, ok := services["milvus.proto.view.ViewSyncService"]
	assert.True(t, ok)
	_, ok = services["milvus.proto.view.ViewQueryService"]
	assert.True(t, ok)
}

func TestLazyQNSegmentManagerForwardsPreparationFailure(t *testing.T) {
	mockey.PatchConvey("initialized runtime preserves the exact segment failure", t, func() {
		resources := &qnview.SegmentResourceManager{}
		failure := &viewpb.SegmentPerparingFailure{SegmentId: 123, Reason: viewpb.SegmentPerparingFailure_MemoryLimitExceeded}
		acquired := mockey.Mock((*qnview.SegmentResourceManager).Acquire).To(func(_ *qnview.SegmentResourceManager, req qnview.AcquireSegments) {
			req.OnUnrecoverable(failure)
		}).Build()
		mgr := &lazyQNSegmentManager{manager: resources}
		called := false
		mgr.Acquire(qnview.AcquireSegments{OnUnrecoverable: func(failures ...*viewpb.SegmentPerparingFailure) {
			called = true
			require.Len(t, failures, 1)
			assert.Equal(t, failure, failures[0])
		}})
		assert.True(t, called)
		assert.EqualValues(t, 1, acquired.Times())
	})
}

type noopQNSegmentManager struct{}

func (noopQNSegmentManager) Close() {}

func (noopQNSegmentManager) Acquire(qnview.AcquireSegments) {}

func (noopQNSegmentManager) Release(qnview.ReleaseSegments) {}

func (noopQNSegmentManager) SealedPKCandidates(qviews.QueryViewKey, []*viewpb.QueryViewOfPartition) []pkoracle.PKFilterTarget {
	return nil
}

func (noopQNSegmentManager) AcquireSealedSegmentHandles(context.Context, qviews.QueryViewKey, *viewpb.QueryViewOfQueryNode, uint64) ([]qnview.SealedSegmentHandle, error) {
	return nil, nil
}

func (noopQNSegmentManager) WaitTransformVisible(context.Context, qviews.QueryViewKey, uint64) error {
	return nil
}

type queryViewWALWithTransport struct{ streaming.WALAccesser }

func (*queryViewWALWithTransport) TransformLogStreamManager() wal.TransformLogStreamManager {
	panic("patch with mockey")
}

func TestQueryViewTransformTransportUnavailable(t *testing.T) {
	patch := mockey.Mock(streaming.WAL).Return(nil).Build()
	defer patch.UnPatch()
	manager := queryViewTransformLogStreamManager()
	require.NotNil(t, manager)
	stream, err := manager.AcquireStream(t.Context(), "pchannel")
	require.Nil(t, stream)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
}

func TestQueryViewTransformTransportInstalled(t *testing.T) {
	patchWAL := mockey.Mock(streaming.WAL).Return(&queryViewWALWithTransport{}).Build()
	defer patchWAL.UnPatch()
	expected := wal.NewTransformLogErrorAccesser(context.Canceled)
	patchProvider := mockey.Mock((*queryViewWALWithTransport).TransformLogStreamManager).Return(expected).Build()
	defer patchProvider.UnPatch()
	require.Equal(t, expected, queryViewTransformLogStreamManager())
}

func TestLazyQNSegmentManagerCloseDoesNotInitialize(t *testing.T) {
	mockey.PatchConvey("closing unused QueryView RPC services must not allocate a runtime", t, func() {
		m := &lazyQNSegmentManager{build: func() qnview.SegmentManager { t.Fatal("unexpected lazy initialization"); return nil }}
		m.Close()
		require.Nil(t, m.get())
		resources := &qnview.SegmentResourceManager{}
		closed := mockey.Mock((*qnview.SegmentResourceManager).Close).Return().Build()
		m = &lazyQNSegmentManager{manager: resources}
		m.Close()
		m.Close()
		require.Nil(t, m.get())
		require.EqualValues(t, 1, closed.Times())
	})
}

type prewarmForwardingSegmentManager struct {
	noopQNSegmentManager
	mu       sync.Mutex
	acquired map[qviews.QueryViewKey]qnview.AcquireSegments
	prewarm  func(context.Context, qviews.QueryViewKey, *viewpb.QueryViewOfQueryNode) error
}

func (m *prewarmForwardingSegmentManager) Acquire(req qnview.AcquireSegments) {
	m.mu.Lock()
	if m.acquired == nil {
		m.acquired = make(map[qviews.QueryViewKey]qnview.AcquireSegments)
	}
	m.acquired[req.Key] = req
	m.mu.Unlock()
}

func (m *prewarmForwardingSegmentManager) Prewarm(ctx context.Context, key qviews.QueryViewKey, view *viewpb.QueryViewOfQueryNode) error {
	return m.prewarm(ctx, key, view)
}

func TestQueryViewPrewarmWiringThroughLazySegmentManager(t *testing.T) {
	viewProto := &viewpb.QueryViewOfQueryNode{
		NodeId: 1,
		Partitions: []*viewpb.QueryViewOfPartition{
			{PartitionId: 10, SegmentIds: []int64{1000, 1001}},
		},
	}
	meta := &viewpb.QueryViewMeta{
		CollectionId: 100,
		ReplicaId:    1,
		Vchannel:     "by-dev-rootcoord-dml_0_100v0",
		Version: &viewpb.QueryViewVersion{
			DataVersion:  &viewpb.DataVersion{StreamingVersion: 1, CompactVersion: 1},
			QueryVersion: 1,
		},
		State: viewpb.QueryViewState_QueryViewStatePreparing,
	}
	qv := qviews.NewQueryViewAtQueryNode(meta, viewProto)
	key := qv.QueryViewKey()

	// Uninitialized lazy manager returns ErrServiceUnavailable.
	uninit := &lazyQNSegmentManager{}
	require.ErrorIs(t, uninit.Prewarm(t.Context(), key, &viewpb.QueryViewOfQueryNode{}), merr.ErrServiceUnavailable)

	// Underlying manager without SegmentPrewarmer returns ErrServiceUnimplemented.
	unsupported := &lazyQNSegmentManager{build: func() qnview.SegmentManager { return noopQNSegmentManager{} }}
	require.ErrorIs(t, unsupported.Prewarm(t.Context(), key, &viewpb.QueryViewOfQueryNode{}), merr.ErrServiceUnimplemented)

	// Wire the full production chain: Framework -> QNQueryViewHandler -> lazyQNSegmentManager -> underlying manager.
	prevConcurrency := qnview.PrewarmConcurrency()
	require.Equal(t, 2, qnview.ConfigurePrewarmConcurrency(2))
	t.Cleanup(func() { qnview.ConfigurePrewarmConcurrency(prevConcurrency) })

	underlying := &prewarmForwardingSegmentManager{}
	lazyMgr := &lazyQNSegmentManager{
		build: func() qnview.SegmentManager { return underlying },
	}
	qvHandler := qnview.NewQNQueryViewHandler(lazyMgr)
	framework := viewquery.NewFramework(qvHandler, qvHandler.LocalOptimizer(), nil)

	ready := make(chan qviews.QueryViewState, 2)
	qvHandler.ApplyViews([]handler.ApplyView{{
		View: qv,
		OnReport: func(v qviews.QueryViewAtWorkNode) {
			ready <- v.State()
		},
	}})

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	underlying.mu.Lock()
	acq, ok := underlying.acquired[key]
	underlying.mu.Unlock()
	require.True(t, ok)
	acq.OnReady(map[int64][]int64{10: {1000, 1001}})
	select {
	case state := <-ready:
		require.Equal(t, qviews.QueryViewStateReady, state)
	case <-ctx.Done():
		t.Fatal("timed out waiting for view to become Ready")
	}

	type prewarmStart struct {
		key     qviews.QueryViewKey
		view    *viewpb.QueryViewOfQueryNode
		release chan struct{}
	}
	var active, maxActive atomic.Int32
	started := make(chan prewarmStart, 4)
	underlying.prewarm = func(ctx context.Context, gotKey qviews.QueryViewKey, gotView *viewpb.QueryViewOfQueryNode) error {
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		release := make(chan struct{})
		started <- prewarmStart{key: gotKey, view: gotView, release: release}
		defer active.Add(-1)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	req := &viewpb.PrewarmOnViewRequest{
		ShardId: key.ShardID.IntoProto(),
		Version: key.QueryViewVersion.IntoProto(),
	}

	done := make([]chan error, 3)
	for i := range done {
		done[i] = make(chan error, 1)
		go func(ch chan error) {
			_, err := framework.PrewarmOnView(ctx, req)
			ch <- err
		}(done[i])
	}

	releases := make([]chan struct{}, 0, 3)
	for range 2 {
		select {
		case ev := <-started:
			require.Equal(t, key, ev.key)
			require.NotNil(t, ev.view)
			releases = append(releases, ev.release)
		case <-ctx.Done():
			t.Fatal("timed out waiting for 2 concurrent PrewarmOnView calls to reach underlying manager")
		}
	}
	require.EqualValues(t, 2, maxActive.Load())

	// The 3rd request must queue while both slots are occupied.
	select {
	case ev := <-started:
		close(ev.release)
		t.Fatal("3rd PrewarmOnView bypassed concurrency limit of 2")
	case <-time.After(60 * time.Millisecond):
	}

	// Free one slot so the 3rd enters immediately.
	close(releases[0])
	select {
	case ev := <-started:
		require.Equal(t, key, ev.key)
		require.NotNil(t, ev.view)
		releases = append(releases, ev.release)
	case <-ctx.Done():
		t.Fatal("queued 3rd PrewarmOnView did not enter after slot freed")
	}

	close(releases[1])
	close(releases[2])
	for i, ch := range done {
		select {
		case err := <-ch:
			require.NoError(t, err, "request %d", i)
		case <-ctx.Done():
			t.Fatalf("request %d did not finish", i)
		}
	}
	require.EqualValues(t, 2, maxActive.Load())

	// Underlying error must propagate transparently through lazyQNSegmentManager -> handler -> Framework.
	injected := errors.New("storage prewarm failed")
	underlying.prewarm = func(context.Context, qviews.QueryViewKey, *viewpb.QueryViewOfQueryNode) error {
		return injected
	}
	_, err := framework.PrewarmOnView(ctx, req)
	require.ErrorIs(t, err, injected)
}
