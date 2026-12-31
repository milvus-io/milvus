package adaptor

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	worknodehandler "github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type queryShutdownTestResMgr struct {
	mu        sync.Mutex
	acquired  map[qviews.QueryViewKey]snview.AcquireResource
	onRelease func(snview.ReleaseResource)
}

func newQueryShutdownTestResMgr(onRelease func(snview.ReleaseResource)) *queryShutdownTestResMgr {
	return &queryShutdownTestResMgr{
		acquired:  make(map[qviews.QueryViewKey]snview.AcquireResource),
		onRelease: onRelease,
	}
}

func (m *queryShutdownTestResMgr) Acquire(req snview.AcquireResource) {
	m.mu.Lock()
	m.acquired[req.Key] = req
	m.mu.Unlock()
}

func (m *queryShutdownTestResMgr) Release(req snview.ReleaseResource) {
	if m.onRelease != nil {
		m.onRelease(req)
	}
	go req.OnDropped()
}

func (m *queryShutdownTestResMgr) getAcquired(key qviews.QueryViewKey) (snview.AcquireResource, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	req, ok := m.acquired[key]
	return req, ok
}

type failingQueryViewMetaKV struct {
	kv.MetaKv
	entered chan struct{}
	once    sync.Once
}

func (*failingQueryViewMetaKV) Load(context.Context, string) (string, error) { return "1", nil }

func (f *failingQueryViewMetaKV) MultiSaveAndRemove(
	ctx context.Context,
	_ map[string]string,
	_ []string,
	_ ...predicates.Predicate,
) error {
	f.once.Do(func() {
		close(f.entered)
	})
	if err := ctx.Err(); err != nil {
		return err
	}
	return merr.WrapErrIoFailedReason("etcd unavailable")
}

func newQueryShutdownTestView(vchannel string, replicaID int64, state viewpb.QueryViewState) *viewpb.QueryViewOfShard {
	return &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{
			CollectionId: 1,
			ReplicaId:    replicaID,
			Vchannel:     vchannel,
			State:        state,
			Version: &viewpb.QueryViewVersion{
				DataVersion:  &viewpb.DataVersion{StreamingVersion: 1},
				QueryVersion: 1,
			},
		},
		StreamingNode: &viewpb.QueryViewOfStreamingNode{},
	}
}

func newQueryShutdownTestWAL(
	t *testing.T,
	catalog metastore.StreamingNodeCataLog,
	resMgr snview.StreamingNodeResourceManager,
	views []*viewpb.QueryViewOfShard,
	replicated bool,
) *walAdaptorImpl {
	t.Helper()
	paramtable.Init()
	resource.InitForTest(t)

	walImpls := newFirstTimeTickWALImpls(func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return walimplstest.NewTestMessageID(1), nil
	})
	roWAL := adaptImplsToROWAL(walImpls, func() {})
	firstBarrier, err := sendFirstTimeTick(context.Background(), walImpls, nil)
	require.NoError(t, err)
	param := newInterceptorParams(context.Background(), walImpls, firstBarrier)
	shardManager := mock_shards.NewMockShardManager(t)
	shardManager.EXPECT().Close().Return()
	param.ShardManager = shardManager

	w := adaptImplsToRWWAL(roWAL, nil, param)
	owner := roWAL
	if replicated {
		w.readSide = adaptImplsToROWAL(newFirstTimeTickWALImpls(nil), func() {})
		w.readSide.replicaBuffer = replica.NewBuffer(0, replica.WithCacheEnabled(false))
		owner = w.readSide
	}
	w.queryViewHandler = snview.RecoverPChannelSNQueryViewHandler(
		owner.availableCtx,
		walImpls.Channel().Name,
		catalog,
		resMgr,
		views,
	)
	if replicated {
		w.readSide.readViews = w.queryViewHandler
	}
	return w
}

func TestWALCloseWakesRecoveryWaitersBeforeResourceRelease(t *testing.T) {
	t.Run("writer", func(t *testing.T) { testWALCloseWakesRecoveryWaiters(t, false) })
	t.Run("replicated writer", func(t *testing.T) { testWALCloseWakesRecoveryWaiters(t, true) })
}

func testWALCloseWakesRecoveryWaiters(t *testing.T, replicated bool) {
	mockey.PatchConvey("close wakes recovery waiters before lifetime drain and resource release", t, func() {
		var acquireExited atomic.Bool
		var released atomic.Int32
		resMgr := newQueryShutdownTestResMgr(func(snview.ReleaseResource) {
			require.True(t, acquireExited.Load(), "query plan waiter must exit before handoff releases view resources")
			released.Add(1)
		})
		recovered := newQueryShutdownTestView("first-time-tick-test_1v0", 1, viewpb.QueryViewState_QueryViewStateUp)
		w := newQueryShutdownTestWAL(t, nil, resMgr, []*viewpb.QueryViewOfShard{recovered}, replicated)

		entered := make(chan struct{})
		var enterOnce sync.Once
		var orig func(*snview.SNQueryViewHandler, context.Context, time.Time, time.Time, qviews.ShardID, *int32, snview.PlanningOptions) (*snview.QueryViewLease, error)
		mockey.Mock((*snview.SNQueryViewHandler).AcquireUpViewForPlanning).Origin(&orig).To(
			func(h *snview.SNQueryViewHandler, ctx context.Context, readyDeadline, recoveryDeadline time.Time, shardID qviews.ShardID, schema *int32, opts snview.PlanningOptions) (*snview.QueryViewLease, error) {
				enterOnce.Do(func() { close(entered) })
				lease, err := orig(h, ctx, readyDeadline, recoveryDeadline, shardID, schema, opts)
				acquireExited.Store(true)
				return lease, err
			},
		).Build()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		planErr := make(chan error, 1)
		go func() {
			_, err := w.GetQueryPlan(ctx, &viewpb.GetQueryPlanRequest{
				ShardId: qviews.NewShardIDFromQVMeta(recovered.GetMeta()).IntoProto(),
				Mvcc:    &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 1}},
				Request: &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{CollectionID: 1}},
			})
			planErr <- err
		}()
		waitFenceTestSignal(t, entered)
		// Let AcquireUpViewAtSchema park on the shard recovery channel.
		time.Sleep(20 * time.Millisecond)

		start := time.Now()
		w.Close()
		elapsed := time.Since(start)
		require.Less(t, elapsed, 2*time.Second, "recovery waiter should wake without waiting for the 3s force-cancel timeout")

		err := waitFenceTestError(t, planErr)
		viewErr := viewerror.AsViewError(err)
		require.NotNil(t, viewErr)
		require.True(t, viewErr.IsOnShutdown(), "%v", err)
		require.True(t, viewErr.IsRetryable(), "%v", err)
		require.EqualValues(t, 1, released.Load())
	})
}

func TestWALDemotePreservesReaderQueryAcquisition(t *testing.T) {
	mockey.PatchConvey("an Up view and its resources survive writer demotion", t, func() {
		mockey.Mock((*roWALAdaptorImpl).startFollowing).Return().Build()
		var released atomic.Int32
		resMgr := newQueryShutdownTestResMgr(func(snview.ReleaseResource) { released.Add(1) })
		view := newQueryShutdownTestView("first-time-tick-test_1v0", 1, viewpb.QueryViewState_QueryViewStateUp)
		w := newQueryShutdownTestWAL(t, nil, resMgr, []*viewpb.QueryViewOfShard{view}, true)
		key := viewKey(view)
		acquire, ok := resMgr.getAcquired(key)
		require.True(t, ok)
		acquire.OnReady()

		reader := w.Demote()
		defer reader.Close()
		require.Same(t, w.readSide, reader)
		require.True(t, reader.IsAvailable())
		lease, err := w.readSide.readViews.AcquireUpView(context.Background(), key.ShardID, key.QueryViewVersion)
		require.NoError(t, err)
		lease.Release()
		require.Zero(t, released.Load())
	})
}

func TestWALCloseArmsForceCancelBeforeWaitingForShardLocks(t *testing.T) {
	mockey.PatchConvey("stalled SaveQueryViews under shard lock cannot prevent forced cancellation", t, func() {
		metaKV := &failingQueryViewMetaKV{entered: make(chan struct{})}
		catalog, err := streamingnode.NewCataLog(metaKV).ClaimRecoveryWriter(t.Context(), "first-time-tick-test", 1)
		require.NoError(t, err)
		var released atomic.Int32
		resMgr := newQueryShutdownTestResMgr(func(snview.ReleaseResource) {
			released.Add(1)
		})

		recovered := newQueryShutdownTestView("first-time-tick-test_1v1", 1, viewpb.QueryViewState_QueryViewStateUp)
		w := newQueryShutdownTestWAL(t, catalog, resMgr, []*viewpb.QueryViewOfShard{recovered}, false)

		// Prepare a second shard and stall its Up persistence inside ReliableWriteMetaKv
		// while holding that shard's mutex.
		preparingProto := newQueryShutdownTestView("first-time-tick-test_1v0", 1, viewpb.QueryViewState_QueryViewStatePreparing)
		preparingView := qviews.NewFullQueryViewAtStreamingNode(preparingProto.GetMeta(), preparingProto.GetStreamingNode(), nil)
		w.queryViewHandler.ApplyViews([]worknodehandler.ApplyView{{View: preparingView}})
		acquired, ok := resMgr.getAcquired(preparingView.QueryViewKey())
		require.True(t, ok)
		acquired.OnReady()

		applyDone := make(chan struct{})
		go func() {
			defer close(applyDone)
			upProto := newQueryShutdownTestView("first-time-tick-test_1v0", 1, viewpb.QueryViewState_QueryViewStateUp)
			upView := qviews.NewFullQueryViewAtStreamingNode(upProto.GetMeta(), upProto.GetStreamingNode(), nil)
			w.queryViewHandler.ApplyViews([]worknodehandler.ApplyView{{View: upView}})
		}()
		waitFenceTestSignal(t, metaKV.entered)

		entered := make(chan struct{})
		var enterOnce sync.Once
		var orig func(*snview.SNQueryViewHandler, context.Context, time.Time, time.Time, qviews.ShardID, *int32, snview.PlanningOptions) (*snview.QueryViewLease, error)
		mockey.Mock((*snview.SNQueryViewHandler).AcquireUpViewForPlanning).Origin(&orig).To(
			func(h *snview.SNQueryViewHandler, ctx context.Context, readyDeadline, recoveryDeadline time.Time, shardID qviews.ShardID, schema *int32, opts snview.PlanningOptions) (*snview.QueryViewLease, error) {
				enterOnce.Do(func() { close(entered) })
				return orig(h, ctx, readyDeadline, recoveryDeadline, shardID, schema, opts)
			},
		).Build()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		planErr := make(chan error, 1)
		go func() {
			_, err := w.GetQueryPlan(ctx, &viewpb.GetQueryPlanRequest{
				ShardId: qviews.NewShardIDFromQVMeta(recovered.GetMeta()).IntoProto(),
				Mvcc:    &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 1}},
				Request: &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{CollectionID: 1}},
			})
			planErr <- err
		}()
		waitFenceTestSignal(t, entered)

		closeDone := make(chan struct{})
		go func() {
			defer close(closeDone)
			w.Close()
		}()

		select {
		case <-closeDone:
		case <-time.After(8 * time.Second):
			w.availableCancel()
			t.Fatal("WAL Close hung waiting for shard mutex before arming forced cancellation")
		}
		waitFenceTestSignal(t, applyDone)

		err = waitFenceTestError(t, planErr)
		viewErr := viewerror.AsViewError(err)
		require.NotNil(t, viewErr)
		require.True(t, viewErr.IsOnShutdown(), "%v", err)
		require.EqualValues(t, 2, released.Load())
	})
}
