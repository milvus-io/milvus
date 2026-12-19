package querycoordv2

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/dataview"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	datacatalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/kv/queryview"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

type recoverySNStream struct {
	grpc.ClientStream
	ctx context.Context
}

func (*recoverySNStream) Send(*viewpb.SyncRequest) error      { panic("patch with mockey") }
func (*recoverySNStream) Recv() (*viewpb.SyncResponse, error) { panic("patch with mockey") }
func (*recoverySNStream) CloseSend() error                    { panic("patch with mockey") }

// Interpose at the SN transport. Both directions still go through the default
// client, reliable syncer, per-node pending map and real manager callbacks.
func captureRecoverySN(t *testing.T, deps qviewsRuntimeDependencies) func(viewpb.QueryViewState, bool) {
	t.Helper()
	sent := make(chan *viewpb.QueryViewOfShard, 8)
	replies := make(chan *viewpb.SyncResponse, 8)
	opened := mockey.Mock(mockey.GetMethod(deps.streamingNodeViewSyncClient, "SyncQueryView")).To(
		func(ctx context.Context, pchannel string) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
			assert.Equal(t, "p", pchannel)
			return &recoverySNStream{ctx: ctx}, nil
		}).Build()
	t.Cleanup(func() { assert.Equal(t, 1, opened.Times()); opened.UnPatch() })
	send := mockey.Mock((*recoverySNStream).Send).To(func(_ *recoverySNStream, req *viewpb.SyncRequest) error {
		for _, v := range req.GetViews().GetQueryViews() {
			sent <- proto.Clone(v).(*viewpb.QueryViewOfShard)
		}
		return nil
	}).Build()
	t.Cleanup(func() { send.UnPatch() })
	recv := mockey.Mock((*recoverySNStream).Recv).To(func(stream *recoverySNStream) (*viewpb.SyncResponse, error) {
		select {
		case response := <-replies:
			return response, nil
		case <-stream.ctx.Done():
			return nil, stream.ctx.Err()
		}
	}).Build()
	t.Cleanup(func() { recv.UnPatch() })
	closed := mockey.Mock((*recoverySNStream).CloseSend).Return(nil).Build()
	t.Cleanup(func() { assert.Equal(t, 1, closed.Times()); closed.UnPatch() })

	// Wait until the actual state machine has seen the response.
	report := mockey.Mock((*coordview.CoordQueryViewStateMachine).OnNodeStateReported).Build()
	t.Cleanup(func() { report.UnPatch() })
	return func(state viewpb.QueryViewState, ack bool) {
		t.Helper()
		select {
		case v := <-sent:
			require.Equal(t, state, v.GetMeta().GetState())
			if ack {
				before := report.Times()
				replies <- &viewpb.SyncResponse{Response: &viewpb.SyncResponse_Views{Views: &viewpb.SyncQueryViewsResponse{QueryViews: []*viewpb.QueryViewOfShard{v}}}}
				require.Eventually(t, func() bool { return report.Times() > before }, 3*time.Second, time.Millisecond)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("no SN command for %s", state)
		}
	}
}

func TestWorkerSyncRecoveryBeforeServerStart(t *testing.T) {
	const (
		preparing = viewpb.QueryViewState_QueryViewStatePreparing
		down      = viewpb.QueryViewState_QueryViewStateDown
		dropped   = viewpb.QueryViewState_QueryViewStateDropped
		failed    = viewpb.QueryViewState_QueryViewStateUnrecoverable
	)
	defer mockey.Mock(channel.GetClusterChannels).Return(message.ClusterChannels{}).Build().UnPatch()
	defer mockey.Mock(sessionutil.SaveServerInfo).Return().Build().UnPatch()
	defer mockey.Mock((*LoadConfigWatcher).applyLoadConfigChanges).Return(nil).Build().UnPatch()
	for _, state := range []viewpb.QueryViewState{preparing, down} {
		t.Run(state.String(), func(t *testing.T) {
			s := newWorkerTestCatalog(t, nil)
			s.ctx, s.cancel = context.WithCancel(t.Context())
			s.session = &sessionutil.Session{}
			s.cluster = session.NewCluster(s.nodeMgr, nil)
			client, root := kvfactory.GetEtcdAndPath()
			kv := etcdkv.NewEtcdKV(client, root+"/recovery-"+uuid.NewString())
			t.Cleanup(func() { require.NoError(t, kv.RemoveWithPrefix(context.Background(), "")) })
			data, err := dataview.RecoverManager(s.ctx, datacatalog.NewCatalog(kv, "", ""),
				func(context.Context, int64) (bool, error) { return true, nil }, nil, nil, nil)
			require.NoError(t, err)
			version, err := data.OnBootstrapCollection(s.ctx, dataview.BootstrapCollectionDataViewEvent{
				CollectionID: 1, VChannels: []string{"p_1v0"},
				Segments: []dataview.LoadableSegment{{SegmentID: 101, PartitionID: 1, VChannel: "p_1v0", RowNum: 100, ManifestVersion: 7}},
			})
			require.NoError(t, err)
			probe, err := data.Get(s.ctx, 1, version)
			require.NoError(t, err)
			require.NotNil(t, probe)
			probe.Deref()
			deref := mockey.Mock(mockey.GetMethod(probe, "Deref")).Build()
			defer deref.UnPatch()
			catalog := queryview.NewQueryViewCatalog(kv, "coord")
			view := workerView(11, "p_1v0", 0, 1, 10)
			view.Meta.State = state
			view.Meta.Version.DataVersion = version
			require.NoError(t, catalog.SaveQueryViews(s.ctx, []*viewpb.QueryViewOfShard{view}))
			persisted := func() viewpb.QueryViewState {
				views, err := catalog.ListQueryViews(s.ctx)
				require.NoError(t, err)
				require.Len(t, views, 1)
				return views[0].GetMeta().GetState()
			}
			loadDeps := loadmgrtest.Dependencies(t)
			store, err := loadmgr.RecoverLoadConfigStore(s.ctx, loadDeps)
			require.NoError(t, err)
			require.NoError(t, store.Put(s.ctx, &loadmgr.LoadConfig{CollectionID: 1, PartitionIDs: []int64{1}, Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 11}}}))
			deps := newDefaultQViewsRuntimeDependencies(kv, catalog, client, s.meta.ResourceManager, nil)
			deps.loadConfigDependencies = loadDeps
			deps.dataViewProvider = data
			deps.balancerFactory = func(*cache.Cache) qviewsBalancer { return &fakeRuntimeBalancer{} }
			sn := captureRecoverySN(t, deps)
			defer mockey.Mock(mockey.GetMethod(deps.queryNodeManager, "RegisterQueryNodeListener")).To(
				func(_ context.Context, fn func(int64, *qnmanager.NodeInfo)) (func(), error) {
					s.onNode = fn
					fn(10, &qnmanager.NodeInfo{ServerID: 10, Address: "worker"})
					return func() {}, nil
				}).Build().UnPatch()
			dial := mockey.Mock(mockey.GetMethod(deps.queryNodeManager, "CreateViewSyncClient")).Return(nil, context.DeadlineExceeded).Build()
			defer dial.UnPatch()
			var released atomic.Int32
			var acquire func(*loadmgr.LoadConfigStore, context.Context, int64, uint64) (func(), error)
			defer mockey.Mock((*loadmgr.LoadConfigStore).AcquireLoadInfo).Origin(&acquire).To(
				func(store *loadmgr.LoadConfigStore, ctx context.Context, id int64, version uint64) (func(), error) {
					release, err := acquire(store, ctx, id, version)
					return func() { release(); released.Add(1) }, err
				}).Build().UnPatch()
			deleting, allow := make(chan struct{}), make(chan struct{})
			resume := sync.OnceFunc(func() { close(allow) })
			var save func(context.Context, []*viewpb.QueryViewOfShard) error
			defer mockey.Mock(mockey.GetMethod(catalog, "SaveQueryViews")).Origin(&save).To(func(ctx context.Context, views []*viewpb.QueryViewOfShard) error {
				if views[0].GetMeta().GetState() == dropped {
					close(deleting)
					<-allow
				}
				return save(ctx, views)
			}).Build().UnPatch()

			batches := make(chan sessionutil.SessionBatch, 2)
			defer mockey.Mock(sessionutil.WatchServiceBatches).Return((<-chan sessionutil.SessionBatch)(batches), func() {}, nil).Build().UnPatch()
			s.qviewsRuntime, err = newQViewsRuntime(s.ctx, deps)
			require.NoError(t, err, "recovery flush must not wait for the first QC list")
			defer s.Stop()
			defer resume()
			r := s.qviewsRuntime
			manager := r.shardViewRegistry.Get(qviews.ShardID{ReplicaID: 11, VChannel: "p_1v0"})
			require.NotNil(t, manager)
			require.False(t, r.nodePublisher.Lost(10))
			sn(state, state == down)
			snapshot := map[string]*sessionutil.Session{}
			old := createTestSession(10, "worker", false)
			if state == down {
				sn(dropped, true)
				snapshot["old"] = old
			} else {
				require.NotNil(t, manager.Stats().PreparingVersion)
			}
			require.Equal(t, state, persisted())
			require.Zero(t, dial.Times())
			require.Equal(t, []int64{10}, manager.Stats().ResidentNodes)
			batches <- sessionutil.SessionBatch{Revision: 1, Snapshot: snapshot}
			require.NoError(t, s.Start())

			if state == preparing {
				require.True(t, r.nodePublisher.Lost(10))
				require.Eventually(t, func() bool {
					views, err := catalog.ListQueryViews(s.ctx)
					return err == nil && len(views) == 1 && views[0].GetMeta().GetState() == failed
				}, 3*time.Second, 10*time.Millisecond)
				require.Zero(t, dial.Times())
				require.Nil(t, manager.Stats().PreparingVersion)
				require.NoError(t, manager.RequestRelease(s.ctx))
				sn(dropped, true)
			} else {
				require.Eventually(t, func() bool { return dial.Times() > 0 }, 3*time.Second, time.Millisecond)
				s.suspend(t, 10)
				s.onNode(10, nil)
				batches <- sessionutil.SessionBatch{Revision: 2, Events: []sessionutil.SessionEvent{
					{EventType: sessionutil.SessionAddEvent, Session: createTestSession(20, "worker", false)},
				}}
				require.Eventually(t, func() bool { return r.nodePublisher.Lookup(10).Session.Superseded }, 3*time.Second, time.Millisecond)
				require.False(t, r.nodePublisher.Lost(10))
				require.Equal(t, down, persisted())
				require.Zero(t, deref.Times())
				require.Zero(t, released.Load())
				select {
				case <-deleting:
					t.Fatal("attempted Dropped before the old lease disappeared")
				default:
				}
				batches <- sessionutil.SessionBatch{Revision: 3, Events: []sessionutil.SessionEvent{
					{EventType: sessionutil.SessionDelEvent, Session: old},
				}}
			}
			select {
			case <-deleting:
			case <-time.After(3 * time.Second):
				t.Fatal("confirmed loss and SN acknowledgement did not complete Dropping")
			}
			require.True(t, r.nodePublisher.Lost(10))
			require.Equal(t, []int64{10}, manager.Stats().ResidentNodes)
			require.Zero(t, deref.Times())
			require.Zero(t, released.Load())
			resume()
			require.Eventually(t, func() bool { return deref.Times() == 1 }, 3*time.Second, time.Millisecond)
			require.Empty(t, manager.Stats().ResidentNodes)
			require.EqualValues(t, 1, released.Load())
			remaining, err := catalog.ListQueryViews(s.ctx)
			require.NoError(t, err)
			require.Empty(t, remaining)
			require.NoError(t, s.Stop())
			require.Equal(t, 1, deref.Times())
		})
	}
}
