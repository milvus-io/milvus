package querynodev2

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/querynodev2/pipeline"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/util"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type shutdownSegmentManager struct {
	qnview.SegmentManager
	releasing chan struct{}
	drain     chan struct{}
	closed    chan struct{}
}

func (m *shutdownSegmentManager) Acquire(req qnview.AcquireSegments) {
	go req.OnReady(map[int64][]int64{10: {100}})
}

func (m *shutdownSegmentManager) Release(req qnview.ReleaseSegments) {
	close(m.releasing)
	go func() {
		<-m.drain
		req.OnDropped()
	}()
}

func (m *shutdownSegmentManager) Close() {
	close(m.closed)
}

func TestQueryViewOnlyNodeStopWithoutActivePeer(t *testing.T) {
	mockey.PatchConvey("shutdown withdraws a Ready view when the last QueryNode stops", t, func() {
		paramtable.Init()
		params := paramtable.Get()
		require.NoError(t, params.Save(params.QueryNodeCfg.GracefulStopTimeout.Key, "4"))
		defer params.Reset(params.QueryNodeCfg.GracefulStopTimeout.Key)
		require.NoError(t, params.Save(params.QueryNodeCfg.MigrateDataTimeout.Key, "50ms"))
		defer params.Reset(params.QueryNodeCfg.MigrateDataTimeout.Key)

		node := NewQueryNode(t.Context(), nil)
		node.UpdateStateCode(commonpb.StateCode_Healthy)
		node.serverID = 1
		node.manager = segments.NewManager()
		node.pipelineManager = pipeline.NewManager(nil, nil, nil)
		node.session = &sessionutil.Session{}
		mockey.Mock((*sessionutil.Session).GoingStop).Return(nil).Build()
		mockey.Mock((*sessionutil.Session).Stop).Return().Build()
		mockey.Mock((*sessionutil.Session).GetSessions).Return(map[string]*sessionutil.Session{
			"querynode-1": {SessionRaw: sessionutil.SessionRaw{ServerID: 1, Stopping: true}},
		}, int64(1), nil).Build()
		mockey.Mock(util.MustSelectWALName).Return(message.WALNameWoodpecker).Build()
		var nativeClosed atomic.Bool
		mockey.Mock((*QueryNode).CloseSegcore).To(func(*QueryNode) { nativeClosed.Store(true) }).Build()

		manager := &shutdownSegmentManager{
			releasing: make(chan struct{}),
			drain:     make(chan struct{}),
			closed:    make(chan struct{}),
		}
		h := qnview.NewQNQueryViewHandler(manager)
		node.SetQueryViewHandler(h)
		listener := bufconn.Listen(1024 * 1024)
		server := grpc.NewServer()
		viewpb.RegisterViewSyncServiceServer(server, handler.NewViewSyncServer(h))
		defer server.Stop()
		go func() { _ = server.Serve(listener) }()
		conn, err := grpc.NewClient("passthrough:///queryview", grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
		require.NoError(t, err)
		defer conn.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		stream, err := viewpb.NewViewSyncServiceClient(conn).SyncQueryView(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&viewpb.SyncRequest{Request: &viewpb.SyncRequest_Views{
			Views: &viewpb.SyncQueryViewsRequest{QueryViews: []*viewpb.QueryViewOfShard{{
				Meta: &viewpb.QueryViewMeta{
					CollectionId: 1,
					ReplicaId:    2,
					Vchannel:     "shutdown-vchannel",
					Version:      &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 2}, QueryVersion: 1},
					State:        viewpb.QueryViewState_QueryViewStatePreparing,
				},
				QueryNode: []*viewpb.QueryViewOfQueryNode{{
					NodeId:     node.GetNodeID(),
					Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 10, SegmentIds: []int64{100}}},
				}},
			}}},
		}}))
		for {
			response, err := stream.Recv()
			require.NoError(t, err)
			views := response.GetViews().GetQueryViews()
			if len(views) > 0 && views[0].GetMeta().GetState() == viewpb.QueryViewState_QueryViewStateReady {
				require.Equal(t, []int64{100}, views[0].GetQueryNode()[0].GetPartitions()[0].GetReadySegmentIds())
				break
			}
		}
		require.NoError(t, conn.Close())

		var drainOnce sync.Once
		finishDrain := func() { drainOnce.Do(func() { close(manager.drain) }) }
		stopped := make(chan error, 1)
		start := time.Now()
		go func() { stopped <- node.Stop() }()
		defer func() {
			finishDrain()
			select {
			case err := <-stopped:
				require.NoError(t, err)
				require.True(t, nativeClosed.Load())
			case <-time.After(6 * time.Second):
				t.Error("Stop did not finish after allowing the view to drain")
			}
		}()
		select {
		case <-manager.releasing:
			t.Logf("Ready view entered resource release after %s", time.Since(start))
			require.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond)
		case <-time.After(2500 * time.Millisecond):
			t.Fatal("Ready view was not withdrawn before the graceful-stop deadline")
		}
		require.False(t, nativeClosed.Load(), "segcore closed before the view finished draining")
		finishDrain()
		select {
		case <-manager.closed:
		case <-time.After(2 * time.Second):
			t.Fatal("QueryView segment manager did not close")
		}
	})
}

func TestQueryViewNodeStopWaitsForMigrationAndDrain(t *testing.T) {
	for _, mode := range []string{"migrated", "timeout", "no_peers", "lookup_failure", "legacy_cluster_stopping", "rocksmq"} {
		t.Run(mode, func(t *testing.T) {
			mockey.PatchConvey("the node delegates lifecycle to Close and joins cleanup after cancellation", t, func() {
				paramtable.Init()
				params := paramtable.Get()
				require.NoError(t, params.Save(params.QueryNodeCfg.GracefulStopTimeout.Key, "1"))
				require.NoError(t, params.Save(params.QueryNodeCfg.MigrateDataTimeout.Key, "0s"))
				defer params.Reset(params.QueryNodeCfg.GracefulStopTimeout.Key)
				defer params.Reset(params.QueryNodeCfg.MigrateDataTimeout.Key)
				node := NewQueryNode(context.Background(), nil)
				node.UpdateStateCode(commonpb.StateCode_Healthy)
				node.session = &sessionutil.Session{}
				node.SetQueryViewHandler(qnview.NewQNQueryViewHandler(nil))
				mockey.Mock((*sessionutil.Session).GoingStop).Return(nil).Build()
				mockey.Mock((*sessionutil.Session).Stop).Return().Build()
				wal := message.WALNamePulsar
				if mode == "rocksmq" {
					wal = message.WALNameRocksmq
				}
				mockey.Mock(util.MustSelectWALName).Return(wal).Build()
				var lookupErr error
				if mode == "lookup_failure" {
					lookupErr = context.DeadlineExceeded
				}
				hasPeer := mode == "migrated" || mode == "timeout"
				peers := mockey.Mock((*QueryNode).hasOtherActiveQueryNode).Return(hasPeer, lookupErr).Build()
				if mode == "legacy_cluster_stopping" {
					node.pipelineManager = pipeline.NewManager(nil, nil, nil)
					mockey.Mock(mockey.GetMethod(node.pipelineManager, "Num")).Return(1).Build()
				}
				started, migrated, draining, finish := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
				closeError := make(chan error, 1)
				var calls atomic.Int32
				var drainOnce sync.Once
				mockey.Mock((*qnview.QNQueryViewHandler).Close).To(func(_ *qnview.QNQueryViewHandler, ctx context.Context) error {
					if calls.Add(1) == 1 {
						close(started)
						select {
						case <-ctx.Done():
							closeError <- ctx.Err()
							return ctx.Err()
						case <-migrated:
							closeError <- ctx.Err()
						}
					}
					drainOnce.Do(func() { close(draining) })
					<-finish
					return nil
				}).Build()
				var nativeClosed atomic.Bool
				mockey.Mock((*QueryNode).CloseSegcore).To(func(*QueryNode) { nativeClosed.Store(true) }).Build()
				done := make(chan struct{})
				go func() { _ = node.Stop(); close(done) }()
				select {
				case <-started:
				case <-time.After(5 * time.Second):
					t.Fatal("Close was not called")
				}
				if mode == "migrated" {
					// An active peer gives Coord time to withdraw the view. The
					// node continues serving until the handler finishes.
					select {
					case err := <-closeError:
						t.Fatalf("migration ended before Coord withdrawal: %v", err)
					case <-time.After(20 * time.Millisecond):
					}
					require.Equal(t, commonpb.StateCode_Healthy, node.lifetime.GetState())
					close(migrated)
				}
				select {
				case <-draining:
				case <-time.After(5 * time.Second):
					t.Fatal("cleanup was not joined")
				}
				require.False(t, nativeClosed.Load())
				switch mode {
				case "migrated":
					require.NoError(t, <-closeError)
				case "rocksmq", "no_peers", "legacy_cluster_stopping":
					require.ErrorIs(t, <-closeError, context.Canceled)
				default:
					require.ErrorIs(t, <-closeError, context.DeadlineExceeded)
				}
				switch mode {
				case "timeout", "no_peers", "lookup_failure", "legacy_cluster_stopping":
					require.Positive(t, peers.Times())
				case "rocksmq":
					require.Zero(t, peers.Times())
				}
				close(finish)
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Fatal("Stop did not complete")
				}
				require.True(t, nativeClosed.Load())
				require.NoError(t, node.Stop())
			})
		})
	}
}
