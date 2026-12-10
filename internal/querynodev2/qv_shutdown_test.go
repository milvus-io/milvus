package querynodev2

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/querynodev2/pipeline"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/util"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestQueryViewNodeStopWaitsForMigrationAndDrain(t *testing.T) {
	for _, mode := range []string{"migrated", "timeout", "lookup_failure", "stalled_lookup", "no_peers", "legacy_cluster_stopping", "rocksmq"} {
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
				scheduler := sqscheduler.NewSQScheduler(1, metrics.QueryNodeSQScheduler)
				defer scheduler.Close()
				node.SetQueryViewServices(qnview.NewQNQueryViewHandler(nil), scheduler)
				mockey.Mock((*sessionutil.Session).GoingStop).Return(nil).Build()
				mockey.Mock((*sessionutil.Session).Stop).Return().Build()
				wal := message.WALNamePulsar
				if mode == "rocksmq" {
					wal = message.WALNameRocksmq
				}
				mockey.Mock(util.MustSelectWALName).Return(wal).Build()
				lookupStarted := make(chan struct{})
				lookupResult := make(chan error, 1)
				peers := mockey.Mock((*sessionutil.Session).GetSessions).To(func(_ *sessionutil.Session, ctx context.Context, _ string) (map[string]*sessionutil.Session, int64, error) {
					switch mode {
					case "migrated", "stalled_lookup":
						close(lookupStarted)
						<-ctx.Done()
						lookupResult <- ctx.Err()
						return nil, 0, ctx.Err()
					case "timeout":
						peer := &sessionutil.Session{SessionRaw: sessionutil.SessionRaw{ServerID: node.GetNodeID() + 1}}
						return map[string]*sessionutil.Session{"peer": peer}, 0, nil
					case "lookup_failure":
						return nil, 0, context.DeadlineExceeded
					default:
						return nil, 0, nil
					}
				}).Build()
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
				var closeScheduler func(*sqscheduler.SQScheduler)
				var schedulerClosed atomic.Bool
				mockey.Mock((*sqscheduler.SQScheduler).Close).Origin(&closeScheduler).To(func(s *sqscheduler.SQScheduler) {
					closeScheduler(s)
					schedulerClosed.Store(true)
				}).Build()
				mockey.Mock((*QueryNode).CloseSegcore).To(func(*QueryNode) { nativeClosed.Store(schedulerClosed.Load()) }).Build()
				done := make(chan struct{})
				go func() { _ = node.Stop(); close(done) }()
				select {
				case <-started:
				case <-time.After(5 * time.Second):
					t.Fatal("Close was not called")
				}
				if mode == "migrated" {
					// Coord can finish migration even while the session read is blocked.
					select {
					case <-lookupStarted:
					case <-time.After(5 * time.Second):
						t.Fatal("session lookup did not start")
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
				require.Equal(t, mode != "migrated", schedulerClosed.Load(), "forced drain must cancel scheduler work before waiting for View references")
				switch mode {
				case "migrated":
					require.NoError(t, <-closeError)
				case "rocksmq", "no_peers", "legacy_cluster_stopping":
					require.ErrorIs(t, <-closeError, context.Canceled)
				default:
					require.ErrorIs(t, <-closeError, context.DeadlineExceeded)
				}
				if mode == "rocksmq" {
					require.Zero(t, peers.Times())
				} else {
					require.Positive(t, peers.Times())
				}
				close(finish)
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Fatal("Stop did not complete")
				}
				require.True(t, nativeClosed.Load())
				if mode == "migrated" {
					require.ErrorIs(t, <-lookupResult, context.Canceled)
				}
				require.NoError(t, node.Stop())
			})
		})
	}
}

func (suite *QueryNodeSuite) TestStopCancelsLookupAfterMixedMigration() {
	for _, order := range []string{"segment_first", "views_first"} {
		suite.Run(order, func() {
			t := suite.T()
			metaRoot := fmt.Sprintf("milvus-ut/mixed-migration/%d", time.Now().UnixNano())
			defer suite.etcd.Delete(context.Background(), metaRoot, clientv3.WithPrefix())
			suite.node = NewQueryNode(context.Background(), suite.factory)
			suite.prepareMigratingNode(metaRoot, "15")
			requestTimeout := suite.params.EtcdCfg.RequestTimeout.Key
			require.NoError(t, suite.params.Save(requestTimeout, "10000"))
			defer suite.params.Reset(requestTimeout)
			node := suite.node
			scheduler := sqscheduler.NewSQScheduler(1, metrics.QueryNodeSQScheduler)
			defer scheduler.Close()
			node.SetQueryViewServices(qnview.NewQNQueryViewHandler(nil), scheduler)

			mockey.PatchConvey("a blocked session read lasts only while migration is pending", t, func() {
				lookup := make(chan context.Context, 1)
				peers := mockey.Mock((*sessionutil.Session).GetSessions).To(func(_ *sessionutil.Session, ctx context.Context, _ string) (map[string]*sessionutil.Session, int64, error) {
					lookup <- ctx
					<-ctx.Done()
					return nil, 0, ctx.Err()
				}).Build()
				viewsMigrated := make(chan struct{})
				mockey.Mock((*qnview.QNQueryViewHandler).Close).To(func(_ *qnview.QNQueryViewHandler, ctx context.Context) error {
					select {
					case <-viewsMigrated:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}).Build()
				done := make(chan struct{})
				go func() { _ = node.Stop(); close(done) }()

				var lookupCtx context.Context
				select {
				case lookupCtx = <-lookup:
				case <-time.After(5 * time.Second):
					t.Fatal("session lookup did not start")
				}
				removeSegment := func() {
					_, removed := node.manager.Segment.Remove(t.Context(), 200, querypb.DataScope_Historical)
					require.Equal(t, 1, removed)
				}
				first, last := removeSegment, func() { close(viewsMigrated) }
				if order == "views_first" {
					first, last = last, first
				}
				first()
				// Leave one resource pending across a polling tick.
				select {
				case <-lookupCtx.Done():
					t.Error("session lookup ended while migration was still pending")
				case <-time.After(1200 * time.Millisecond):
				}
				start := time.Now()
				last()
				<-done
				require.Less(t, time.Since(start), 4*time.Second, "Stop should observe drain on the next polling tick")
				require.ErrorIs(t, lookupCtx.Err(), context.Canceled)
				require.Equal(t, 1, peers.Times())
			})
		})
	}
}

func (suite *QueryNodeSuite) TestStopDrainsReadyViewWithoutPeers() {
	t := suite.T()
	node := suite.node
	cfg := &suite.params.QueryNodeCfg
	require.NoError(t, suite.params.Save(cfg.MigrateDataTimeout.Key, "1s"))
	require.NoError(t, suite.params.Save(cfg.GracefulStopTimeout.Key, "10"))
	defer suite.params.Reset(cfg.MigrateDataTimeout.Key)
	defer suite.params.Reset(cfg.GracefulStopTimeout.Key)
	metaRoot := fmt.Sprintf("milvus-ut/stop-ready-view/%d", time.Now().UnixNano())
	defer suite.etcd.Delete(t.Context(), metaRoot, clientv3.WithPrefix())
	sess := sessionutil.NewSessionWithEtcd(node.ctx, metaRoot, suite.etcd)
	sess.Init(typeutil.QueryNodeRole, "addr-stopping", false)
	sess.Register()
	node.session, node.serverID = sess, sess.ServerID
	node.manager = segments.NewManager()

	mockey.PatchConvey("the last QueryNode withdraws a Ready view and drains its lease", t, func() {
		mockey.Mock(util.MustSelectWALName).Return(message.WALNameWoodpecker).Build()
		var acquire qnview.AcquireSegments
		mockey.Mock((*qnview.SegmentResourceManager).Acquire).To(func(_ *qnview.SegmentResourceManager, req qnview.AcquireSegments) {
			acquire = req
		}).Build()
		released := make(chan qnview.ReleaseSegments, 1)
		mockey.Mock((*qnview.SegmentResourceManager).Release).To(func(_ *qnview.SegmentResourceManager, req qnview.ReleaseSegments) {
			released <- req
		}).Build()
		managerClosed := mockey.Mock((*qnview.SegmentResourceManager).Close).Return().Build()
		nativeClosed := mockey.Mock((*QueryNode).CloseSegcore).Return().Build()
		h := qnview.NewQNQueryViewHandler(&qnview.SegmentResourceManager{})
		scheduler := sqscheduler.NewSQScheduler(1, metrics.QueryNodeSQScheduler)
		defer scheduler.Close()
		node.SetQueryViewServices(h, scheduler)
		view := qviews.NewQueryViewAtQueryNode(&viewpb.QueryViewMeta{
			ReplicaId:    1,
			Vchannel:     "test-v0",
			CollectionId: 1,
			Version: &viewpb.QueryViewVersion{
				DataVersion:  &viewpb.DataVersion{StreamingVersion: 2, CompactVersion: 2},
				QueryVersion: 1,
			},
			State: viewpb.QueryViewState_QueryViewStatePreparing,
		}, &viewpb.QueryViewOfQueryNode{
			NodeId:     sess.ServerID,
			Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 1, SegmentIds: []int64{10}}},
		})
		h.ApplyViews([]handler.ApplyView{{View: view}})
		acquire.OnReady(map[int64][]int64{1: {10}})
		key := view.QueryViewKey()
		lease, err := h.AcquireReadyView(t.Context(), key.ShardID, key.QueryViewVersion)
		require.NoError(t, err)
		defer lease.Release()

		start := time.Now()
		done := make(chan error, 1)
		go func() { done <- node.Stop() }()
		select {
		case <-h.Closing():
		case <-time.After(15 * time.Second):
			t.Fatal("local withdrawal did not start")
		}
		withdrawalDelay := time.Since(start)
		require.Empty(t, released)
		require.Zero(t, managerClosed.Times())
		require.Zero(t, nativeClosed.Times())
		lease.Release()
		select {
		case release := <-released:
			require.Equal(t, key, release.Key)
			require.Zero(t, nativeClosed.Times())
			release.OnDropped()
		case <-time.After(5 * time.Second):
			t.Fatal("view was not released after the last query lease")
		}
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("Stop did not finish after Dropped")
		}
		require.Equal(t, 1, managerClosed.Times())
		require.Equal(t, 1, nativeClosed.Times())
		require.GreaterOrEqual(t, withdrawalDelay, time.Second)
		require.Less(t, withdrawalDelay, 5*time.Second, "local withdrawal waited for the graceful-stop deadline")
	})
}
