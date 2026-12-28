package grpcquerynode

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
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
