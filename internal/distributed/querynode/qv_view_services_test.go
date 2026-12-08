package grpcquerynode

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	qn "github.com/milvus-io/milvus/internal/querynodev2"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/querynodev2/tasks"
	qnviewquery "github.com/milvus-io/milvus/internal/querynodev2/viewquery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	readscheduler "github.com/milvus-io/milvus/internal/util/searchutil/scheduler"
	"github.com/milvus-io/milvus/internal/views/qviews"
	sharedviewquery "github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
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
	mgr.Acquire(qnview.AcquireSegments{OnUnrecoverable: func() { unrecoverable <- struct{}{} }})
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

func TestRegisterQueryViewServers(t *testing.T) {
	server := grpc.NewServer()
	registerQueryViewServers(server, noopQNSegmentManager{}, nil)

	services := server.GetServiceInfo()
	_, ok := services["milvus.proto.view.ViewSyncService"]
	assert.True(t, ok)
	_, ok = services["milvus.proto.view.ViewQueryService"]
	assert.True(t, ok)
}

type noopQNSegmentManager struct{}

func (noopQNSegmentManager) Close() {}

func (noopQNSegmentManager) Acquire(qnview.AcquireSegments) {}

func (noopQNSegmentManager) Release(qnview.ReleaseSegments) {}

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
		resources := &qnview.SegmentResourceManager{}
		closed := mockey.Mock((*qnview.SegmentResourceManager).Close).Return().Build()
		m.manager = resources
		m.Close()
		require.EqualValues(t, 1, closed.Times())
	})
}

type stubReadableSegment struct {
	qnview.TransformSegment
	qnview.ReadableSealedSegment
}

func (stubReadableSegment) VChannel() string                 { return "v1" }
func (stubReadableSegment) Collection() *segments.Collection { return nil }
func (stubReadableSegment) QuerySegment() segments.Segment   { return nil }

type stubSealedHandle struct {
	qnview.SealedSegmentHandle
}

func (stubSealedHandle) ID() int64                        { return 1 }
func (stubSealedHandle) Segment() qnview.TransformSegment { return stubReadableSegment{} }

func TestRegisterQueryViewServersResolvesServerIDAfterInit(t *testing.T) {
	paramtable.Init()

	var capturedExecutor qnviewquery.SegmentTaskExecutor
	patchRegister := mockey.Mock(registerQueryViewQueryServer).To(
		func(_ *grpc.Server, _ sharedviewquery.TaskProvider, executor qnviewquery.SegmentTaskExecutor) {
			capturedExecutor = executor
		},
	).Build()
	defer patchRegister.UnPatch()

	node := &qn.QueryNode{}
	srv := &Server{
		grpcServer: grpc.NewServer(),
		querynode:  node,
	}
	// Register before Init sets s.serverID (s.serverID is 0 here).
	srv.registerQueryViewServers()
	require.NotNil(t, capturedExecutor)

	wantServerID := paramtable.GetNodeID() + 333
	srv.serverID.Store(wantServerID)

	sentinel := errors.New("captured scheduled task")
	var scheduledTasks []readscheduler.Task
	patchSchedule := mockey.Mock((*qn.QueryNode).ScheduleQueryViewRead).To(
		func(_ *qn.QueryNode, task readscheduler.Task) error {
			scheduledTasks = append(scheduledTasks, task)
			return sentinel
		},
	).Build()
	defer patchSchedule.UnPatch()

	mvcc := &viewpb.QueryPlanMVCC{TransformingTimetick: 10}
	_, err := capturedExecutor.Query(t.Context(), []qnview.QNQuerySegmentTask{
		{Handle: stubSealedHandle{}, Request: &internalpb.RetrieveRequest{CollectionID: 1}, MVCC: mvcc},
	})
	require.ErrorIs(t, err, sentinel)

	_, err = capturedExecutor.Search(t.Context(), []qnview.QNSearchSegmentTask{
		{Handle: stubSealedHandle{}, Request: &internalpb.SearchRequest{CollectionID: 1, Nq: 1}, MVCC: mvcc},
	})
	require.ErrorIs(t, err, sentinel)

	require.Len(t, scheduledTasks, 2)
	queryTask, ok := scheduledTasks[0].(*tasks.QueryTask)
	require.True(t, ok)
	assert.Equal(t, wantServerID, queryTask.GetNodeID())

	searchTask, ok := scheduledTasks[1].(*tasks.SearchTask)
	require.True(t, ok)
	assert.Equal(t, wantServerID, searchTask.GetNodeID())
}
