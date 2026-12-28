package adaptor

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	worknodehandler "github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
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
		var orig func(*snview.SNQueryViewHandler, context.Context, qviews.ShardID, *int32, snview.PlanningOptions) (*snview.QueryViewLease, error)
		mockey.Mock((*snview.SNQueryViewHandler).AcquireUpViewForPlanning).Origin(&orig).To(
			func(h *snview.SNQueryViewHandler, ctx context.Context, shardID qviews.ShardID, schema *int32, opts snview.PlanningOptions) (*snview.QueryViewLease, error) {
				enterOnce.Do(func() { close(entered) })
				lease, err := orig(h, ctx, shardID, schema, opts)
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
		var orig func(*snview.SNQueryViewHandler, context.Context, qviews.ShardID, *int32, snview.PlanningOptions) (*snview.QueryViewLease, error)
		mockey.Mock((*snview.SNQueryViewHandler).AcquireUpViewForPlanning).Origin(&orig).To(
			func(h *snview.SNQueryViewHandler, ctx context.Context, shardID qviews.ShardID, schema *int32, opts snview.PlanningOptions) (*snview.QueryViewLease, error) {
				enterOnce.Do(func() { close(entered) })
				return orig(h, ctx, shardID, schema, opts)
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

type handoffFailingDecryptCipher struct {
	decryptAttempts atomic.Int64
	reachedRetry    chan struct{}
}

type handoffNoopEncryptor struct{}

func (handoffNoopEncryptor) Encrypt(plainText []byte) ([]byte, error) {
	return append([]byte(nil), plainText...), nil
}

func (*handoffFailingDecryptCipher) Init(map[string]string) error { return nil }
func (*handoffFailingDecryptCipher) GetEncryptor(int64, int64) (hook.Encryptor, []byte, error) {
	return handoffNoopEncryptor{}, []byte("safe-key"), nil
}

func (c *handoffFailingDecryptCipher) GetDecryptor(int64, int64, []byte) (hook.Decryptor, error) {
	if c.decryptAttempts.Add(1) == 2 {
		close(c.reachedRetry)
	}
	return nil, errors.New("ezk permission denied for ezID=7")
}

func (*handoffFailingDecryptCipher) GetUnsafeKey(int64, int64) []byte { return nil }

type handoffDecryptingModule struct {
	mu       sync.Mutex
	onPrep   func(string, *handoffDecryptingModule)
	applyErr atomic.Pointer[error]
	closed   atomic.Bool
}

func (m *handoffDecryptingModule) Prepare(_ context.Context, view walview.VChannelWALView) error {
	if m.onPrep != nil {
		m.onPrep(view.VChannel, m)
	}
	return nil
}

func (m *handoffDecryptingModule) ApplyLiveEvent(ctx context.Context, event walview.VChannelResourceEvent) error {
	if event.Message == nil {
		return nil
	}
	// Mirror idf.Runtime holding its internal mutex across ApplyLiveEvent so
	// BeforeRelease also contends with a stuck decrypt retry unless cancelled early.
	m.mu.Lock()
	defer m.mu.Unlock()
	err := messageutil.RangeDeleteEffects(ctx, event.Message, func(int64, *schemapb.IDs) {})
	if err != nil {
		m.applyErr.Store(&err)
	}
	return err
}

func (m *handoffDecryptingModule) BeforeRelease(ctx context.Context, _ qviews.DataVersion) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return ctx.Err()
}

func (*handoffDecryptingModule) Advance(qviews.DataVersion) {}
func (m *handoffDecryptingModule) Close()                   { m.closed.Store(true) }

type handoffDecryptingModuleBuilder struct {
	onPrep func(string, *handoffDecryptingModule)
}

func (b handoffDecryptingModuleBuilder) NewRuntime() (queryresource.QueryRuntimeModule, error) {
	return &handoffDecryptingModule{onPrep: b.onPrep}, nil
}

func TestROWALCloseForHandoffNoDeadlockDuringLiveDecryptRetry(t *testing.T) {
	for _, tc := range []struct {
		name     string
		replica2 int64
	}{
		{name: "same_shard_two_views", replica2: 1},
		{name: "cross_replica_two_views", replica2: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paramtable.Init()
			resource.InitForTest(t)

			cipher := &handoffFailingDecryptCipher{reachedRetry: make(chan struct{})}
			useAdaptorTestCipher(t, cipher)

			badVChannel := "first-time-tick-test_bad_v0"
			goodVChannel := "first-time-tick-test_good_v0"

			mutable := message.NewDeleteMessageBuilderV1().
				WithVChannel(badVChannel).
				WithHeader(&message.DeleteMessageHeader{CollectionId: 100, Rows: 1}).
				WithBody(&msgpb.DeleteRequest{
					CollectionID: 100,
					PartitionID:  10,
					NumRows:      1,
					PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{42}}}},
				}).
				MustBuildMutable()
			pre, err := message.EncryptBodyForWAL(mutable, 7, 100)
			require.NoError(t, err)
			encrypted, err := message.AssembleEncryptedWALMessage(mutable, pre)
			require.NoError(t, err)
			imm := encrypted.
				WithTimeTick(20).
				WithLastConfirmed(walimplstest.NewTestMessageID(1)).
				IntoImmutableMessage(walimplstest.NewTestMessageID(2))

			var modulesMu sync.Mutex
			modulesByVC := make(map[string]*handoffDecryptingModule)
			var originalNewManager func(queryresource.Config) *queryresource.Manager
			patch := mockey.Mock(queryresource.NewManager).Origin(&originalNewManager).To(func(cfg queryresource.Config) *queryresource.Manager {
				cfg.Builders = []queryresource.QueryRuntimeModuleBuilder{handoffDecryptingModuleBuilder{
					onPrep: func(vc string, m *handoffDecryptingModule) {
						modulesMu.Lock()
						modulesByVC[vc] = m
						modulesMu.Unlock()
					},
				}}
				cfg.CaptureView = func(_ context.Context, meta *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) error {
					install(walview.VChannelWALView{VChannel: meta.GetVchannel()})
					return nil
				}
				return originalNewManager(cfg)
			}).Build()
			defer patch.UnPatch()

			roWAL := adaptImplsToROWAL(newFirstTimeTickWALImpls(nil), func() {})
			roWAL.replicaBuffer = replica.NewBuffer(10)
			roWAL.readQueries = vchannel.NewReplicaQueries(roWAL.availableCtx, roWAL.Channel().Name, roWAL.replicaBuffer, 10)
			roWAL.readViews = snview.RecoverPChannelSNQueryViewHandler(roWAL.availableCtx, roWAL.Channel().Name, nil, roWAL.readQueries, nil)

			applyPreparing := func(vc string, replicaID, dv int64) <-chan struct{} {
				ready := make(chan struct{})
				var once sync.Once
				pb := &viewpb.QueryViewOfShard{
					Meta: &viewpb.QueryViewMeta{
						CollectionId: 100,
						ReplicaId:    replicaID,
						Vchannel:     vc,
						State:        viewpb.QueryViewState_QueryViewStatePreparing,
						Version: &viewpb.QueryViewVersion{
							DataVersion:  &viewpb.DataVersion{StreamingVersion: dv},
							QueryVersion: 1,
						},
					},
					StreamingNode: &viewpb.QueryViewOfStreamingNode{},
				}
				view := qviews.NewFullQueryViewAtStreamingNode(pb.GetMeta(), pb.GetStreamingNode(), nil)
				roWAL.readViews.ApplyViews([]worknodehandler.ApplyView{{
					View: view,
					OnReport: func(reported qviews.QueryViewAtWorkNode) {
						if reported.State() == qviews.QueryViewStateReady {
							once.Do(func() { close(ready) })
						}
					},
				}})
				return ready
			}

			readyBad1 := applyPreparing(badVChannel, 1, 1)
			readyBad2 := applyPreparing(badVChannel, tc.replica2, 2)
			readyGood := applyPreparing(goodVChannel, 1, 1)
			for name, ch := range map[string]<-chan struct{}{"bad1": readyBad1, "bad2": readyBad2, "good": readyGood} {
				select {
				case <-ch:
				case <-time.After(5 * time.Second):
					t.Fatalf("view %s did not become ready", name)
				}
			}

			// Feed encrypted WAL message with cold body cache to trigger endless GetDecryptor retry.
			roWAL.readQueries.Observe([]message.ImmutableMessage{imm}, 20)
			select {
			case <-cipher.reachedRetry:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for GetDecryptor retry loop to start")
			}

			// roWAL.Close() runs StopQueryAcquisition -> readQueries.Stop() -> readViews.CloseForHandoff() -> readQueries.Close().
			closeDone := make(chan struct{})
			go func() {
				roWAL.Close()
				close(closeDone)
			}()
			select {
			case <-closeDone:
			case <-time.After(5 * time.Second):
				t.Fatal("roWAL.Close() deadlocked in CloseForHandoff while GetDecryptor was retrying")
			}

			modulesMu.Lock()
			badMod := modulesByVC[badVChannel]
			goodMod := modulesByVC[goodVChannel]
			modulesMu.Unlock()
			require.NotNil(t, badMod)
			require.NotNil(t, goodMod)
			require.True(t, badMod.closed.Load())
			require.True(t, goodMod.closed.Load())
			require.GreaterOrEqual(t, cipher.decryptAttempts.Load(), int64(2))
			errPtr := badMod.applyErr.Load()
			require.NotNil(t, errPtr)
			require.ErrorIs(t, *errPtr, context.Canceled)
		})
	}
}

type queryShutdownTestRecoveryStorage struct {
	manager *vchannel.PChannelRecoveryManager
	closed  atomic.Bool
}

func (*queryShutdownTestRecoveryStorage) Metrics() recovery.RecoveryMetrics {
	return recovery.RecoveryMetrics{}
}

func (*queryShutdownTestRecoveryStorage) GetCheckpoint(context.Context) *recovery.WALCheckpoint {
	return nil
}

func (s *queryShutdownTestRecoveryStorage) VChannelManager() *vchannel.PChannelRecoveryManager {
	return s.manager
}

func (s *queryShutdownTestRecoveryStorage) Close() {
	s.closed.Store(true)
	if s.manager != nil {
		s.manager.Close()
	}
}

func TestRWWALCloseForHandoffNoDeadlockDuringLiveDecryptRetry(t *testing.T) {
	for _, tc := range []struct {
		name             string
		replica2         int64
		useOpenResources bool
	}{
		{name: "same_shard_two_views", replica2: 1},
		{name: "cross_replica_two_views", replica2: 2},
		{name: "open_resources_cross_replica_two_views", replica2: 2, useOpenResources: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paramtable.Init()
			resource.InitForTest(t)

			cipher := &handoffFailingDecryptCipher{reachedRetry: make(chan struct{})}
			useAdaptorTestCipher(t, cipher)

			const pchannel = "first-time-tick-test"
			badVChannel := pchannel + "_bad_v0"
			goodVChannel := pchannel + "_good_v0"

			mutable := message.NewDeleteMessageBuilderV1().
				WithVChannel(badVChannel).
				WithHeader(&message.DeleteMessageHeader{CollectionId: 100, Rows: 1}).
				WithBody(&msgpb.DeleteRequest{
					CollectionID: 100,
					PartitionID:  10,
					NumRows:      1,
					PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{42}}}},
				}).
				MustBuildMutable()
			pre, err := message.EncryptBodyForWAL(mutable, 7, 100)
			require.NoError(t, err)
			encrypted, err := message.AssembleEncryptedWALMessage(mutable, pre)
			require.NoError(t, err)
			imm := encrypted.
				WithTimeTick(20).
				WithLastConfirmed(walimplstest.NewTestMessageID(1)).
				IntoImmutableMessage(walimplstest.NewTestMessageID(2))

			var modulesMu sync.Mutex
			modulesByVC := make(map[string]*handoffDecryptingModule)
			newVChannelMeta := func(vc string) *streamingpb.VChannelMeta {
				return &streamingpb.VChannelMeta{
					Vchannel: vc,
					State:    streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
					CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
						CollectionId: 100,
						Schemas: []*streamingpb.CollectionSchemaOfVChannel{
							{
								Schema:             &schemapb.CollectionSchema{Version: 0},
								CheckpointTimeTick: 10,
								State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
							},
						},
					},
				}
			}

			manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
				PChannel: pchannel,
				VChannelMetas: map[string]*streamingpb.VChannelMeta{
					badVChannel:  newVChannelMeta(badVChannel),
					goodVChannel: newVChannelMeta(goodVChannel),
				},
				QueryRuntimeModuleBuilders: []queryresource.QueryRuntimeModuleBuilder{
					handoffDecryptingModuleBuilder{
						onPrep: func(vc string, m *handoffDecryptingModule) {
							modulesMu.Lock()
							modulesByVC[vc] = m
							modulesMu.Unlock()
						},
					},
				},
			})
			require.NoError(t, err)
			t.Cleanup(manager.Close)

			var handler *snview.SNQueryViewHandler
			var closeTarget func()
			var rs *queryShutdownTestRecoveryStorage
			if tc.useOpenResources {
				handler = snview.RecoverPChannelSNQueryViewHandler(t.Context(), pchannel, nil, manager, nil)
				resources := &walOpenResources{
					queryManager:     manager,
					queryViewHandler: handler,
				}
				closeTarget = func() {
					resources.Close()
					manager.Close()
				}
			} else {
				w := newQueryShutdownTestWAL(t, nil, manager, nil, false)
				rs = &queryShutdownTestRecoveryStorage{manager: manager}
				w.param.RecoveryStorage = rs
				w.viewResourceManager = manager
				handler = w.queryViewHandler
				closeTarget = w.Close
			}

			applyPreparing := func(vc string, replicaID, dv int64) (qviews.QueryViewKey, <-chan struct{}) {
				ready := make(chan struct{})
				var once sync.Once
				pb := &viewpb.QueryViewOfShard{
					Meta: &viewpb.QueryViewMeta{
						CollectionId: 100,
						ReplicaId:    replicaID,
						Vchannel:     vc,
						State:        viewpb.QueryViewState_QueryViewStatePreparing,
						Version: &viewpb.QueryViewVersion{
							DataVersion:  &viewpb.DataVersion{StreamingVersion: dv},
							QueryVersion: 1,
						},
					},
					StreamingNode: &viewpb.QueryViewOfStreamingNode{},
				}
				view := qviews.NewFullQueryViewAtStreamingNode(pb.GetMeta(), pb.GetStreamingNode(), nil)
				handler.ApplyViews([]worknodehandler.ApplyView{{
					View: view,
					OnReport: func(reported qviews.QueryViewAtWorkNode) {
						if reported.State() == qviews.QueryViewStateReady {
							once.Do(func() { close(ready) })
						}
					},
				}})
				return view.QueryViewKey(), ready
			}

			badKey1, readyBad1 := applyPreparing(badVChannel, 1, 1)
			_, readyBad2 := applyPreparing(badVChannel, tc.replica2, 2)
			_, readyGood := applyPreparing(goodVChannel, 1, 1)
			for name, ch := range map[string]<-chan struct{}{"bad1": readyBad1, "bad2": readyBad2, "good": readyGood} {
				select {
				case <-ch:
				case <-time.After(5 * time.Second):
					t.Fatalf("view %s did not become ready", name)
				}
			}

			// Feed encrypted WAL message with cold body cache into the shared
			// VChannelRecoveryModule QueryRuntime to trigger endless GetDecryptor retry.
			rt, ok := manager.GetQueryRuntime(badKey1)
			require.True(t, ok)
			require.True(t, rt.ObserveEvent(t.Context(), walview.VChannelResourceEvent{Message: imm}))
			select {
			case <-cipher.reachedRetry:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for GetDecryptor retry loop to start")
			}

			// Closing a non-replica RW WAL (readSide == nil) or partial-open walOpenResources
			// must call StopQueryResources() before CloseForHandoff() so dual-view handoff
			// release never deadlocks on module mutexes held by a stuck decrypt retry.
			closeDone := make(chan struct{})
			go func() {
				closeTarget()
				close(closeDone)
			}()
			select {
			case <-closeDone:
			case <-time.After(5 * time.Second):
				t.Fatal("RW WAL Close deadlocked in CloseForHandoff while GetDecryptor was retrying")
			}

			if rs != nil {
				require.True(t, rs.closed.Load())
			}
			modulesMu.Lock()
			badMod := modulesByVC[badVChannel]
			goodMod := modulesByVC[goodVChannel]
			modulesMu.Unlock()
			require.NotNil(t, badMod)
			require.NotNil(t, goodMod)
			require.True(t, badMod.closed.Load())
			require.True(t, goodMod.closed.Load())
			require.GreaterOrEqual(t, cipher.decryptAttempts.Load(), int64(2))
			errPtr := badMod.applyErr.Load()
			require.NotNil(t, errPtr)
			require.ErrorIs(t, *errPtr, context.Canceled)
		})
	}
}
