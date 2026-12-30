package snview

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	nodecatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// buildPersistKey constructs a unique persistence key from view metadata.
// Used only by mockCatalog to simulate catalog behavior.
func buildPersistKey(meta *viewpb.QueryViewMeta) string {
	return fmt.Sprintf("%d/%s/%d/%d/%d",
		meta.ReplicaId,
		meta.Vchannel,
		meta.Version.DataVersion.StreamingVersion,
		meta.Version.DataVersion.CompactVersion,
		meta.Version.QueryVersion,
	)
}

// ---------------------------------------------------------------------------
// Mock catalog
// ---------------------------------------------------------------------------

type mockCatalog struct {
	metastore.StreamingNodeCataLog
	mu    sync.Mutex
	saved map[string]*viewpb.QueryViewOfShard
}

func newMockCatalog() *mockCatalog {
	return &mockCatalog{
		saved: make(map[string]*viewpb.QueryViewOfShard),
	}
}

func (c *mockCatalog) SaveQueryViews(_ context.Context, _ string, views []*viewpb.QueryViewOfShard) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, view := range views {
		key := buildPersistKey(view.Meta)
		persistState := qviews.QueryViewState(view.Meta.State)
		switch persistState {
		case qviews.QueryViewStateUp:
			c.saved[key] = view
		default:
			delete(c.saved, key)
		}
	}
	return nil
}

func (c *mockCatalog) ListQueryViews(context.Context, string) ([]*viewpb.QueryViewOfShard, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	views := make([]*viewpb.QueryViewOfShard, 0, len(c.saved))
	for _, view := range c.saved {
		views = append(views, view)
	}
	return views, nil
}

func (c *mockCatalog) savedCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.saved)
}

// ---------------------------------------------------------------------------
// Mock ResourceManager
// ---------------------------------------------------------------------------

type mockResourceManager struct {
	runtime         QueryRuntime
	mu              sync.Mutex
	acquired        map[qviews.QueryViewKey]AcquireResource
	acquiredOrder   []qviews.QueryViewKey
	released        []qviews.QueryViewKey
	releaseCallback map[qviews.QueryViewKey]func() // captured OnDropped callbacks
}

func newMockResourceManager() *mockResourceManager {
	return &mockResourceManager{
		acquired:        make(map[qviews.QueryViewKey]AcquireResource),
		releaseCallback: make(map[qviews.QueryViewKey]func()),
	}
}

func (m *mockResourceManager) Acquire(req AcquireResource) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.acquired[req.Key] = req
	m.acquiredOrder = append(m.acquiredOrder, req.Key)
}

func (m *mockResourceManager) Release(req ReleaseResource) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.released = append(m.released, req.Key)
	m.releaseCallback[req.Key] = req.OnDropped
}

func (m *mockResourceManager) invokeReleaseCallback(key qviews.QueryViewKey) {
	m.mu.Lock()
	cb := m.releaseCallback[key]
	delete(m.releaseCallback, key)
	m.mu.Unlock()
	if cb != nil {
		cb()
	}
}

func (m *mockResourceManager) getAcquired(key qviews.QueryViewKey) (AcquireResource, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	req, ok := m.acquired[key]
	return req, ok
}

func (m *mockResourceManager) acquiredCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.acquired)
}

func (m *mockResourceManager) acquiredKeys() []qviews.QueryViewKey {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]qviews.QueryViewKey{}, m.acquiredOrder...)
}

func (m *mockResourceManager) releasedCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.released)
}

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

func buildHandlerTestMeta(version int64) *viewpb.QueryViewMeta {
	return &viewpb.QueryViewMeta{
		CollectionId: testCollectionID,
		ReplicaId:    testReplicaID,
		Vchannel:     testVChannel,
		Version: &viewpb.QueryViewVersion{
			DataVersion:  &viewpb.DataVersion{StreamingVersion: version, CompactVersion: 1},
			QueryVersion: version,
		},
		State: viewpb.QueryViewState_QueryViewStatePreparing,
	}
}

func newPreparingSNView(version int64) qviews.QueryViewAtWorkNode {
	return qviews.NewQueryViewAtStreamingNode(buildHandlerTestMeta(version), &viewpb.QueryViewOfStreamingNode{})
}

func newSNViewWithState(version int64, state viewpb.QueryViewState) qviews.QueryViewAtWorkNode {
	meta := buildHandlerTestMeta(version)
	meta.State = state
	return qviews.NewQueryViewAtStreamingNode(meta, &viewpb.QueryViewOfStreamingNode{})
}

type reportCollector struct {
	mu      sync.Mutex
	reports []qviews.QueryViewAtWorkNode
}

func (c *reportCollector) onReport(report qviews.QueryViewAtWorkNode) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reports = append(c.reports, report)
}

func (c *reportCollector) get() []qviews.QueryViewAtWorkNode {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]qviews.QueryViewAtWorkNode{}, c.reports...)
}

func (c *reportCollector) last() qviews.QueryViewAtWorkNode {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.reports) == 0 {
		return nil
	}
	return c.reports[len(c.reports)-1]
}

func (c *reportCollector) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.reports)
}

// ---------------------------------------------------------------------------
// 1. ApplyViews — new Preparing view triggers Acquire
// ---------------------------------------------------------------------------

func TestSNHandler_ApplyViews_NewPreparing(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	rc := &reportCollector{}
	view := newPreparingSNView(1)
	h.ApplyViews([]handler.ApplyView{
		{View: view, OnReport: rc.onReport},
	})

	// SN SM generates Preparing report on construction.
	require.Equal(t, 1, rc.count())
	assert.Equal(t, qviews.QueryViewStatePreparing, rc.last().State())
	// No persistence for Preparing.
	assert.Equal(t, 0, cat.savedCount())
	// ResourceManager should have been called with Acquire.
	key := view.QueryViewKey()
	_, ok := mgr.getAcquired(key)
	require.True(t, ok)
}

func TestSNHandler_AcquireUnrecoverableReportsUnrecoverable(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	rc := &reportCollector{}
	view := newPreparingSNView(1)
	h.ApplyViews([]handler.ApplyView{{View: view, OnReport: rc.onReport}})
	req, ok := mgr.getAcquired(view.QueryViewKey())
	require.True(t, ok)
	require.NotNil(t, req.OnUnrecoverable)

	req.OnUnrecoverable()

	require.Equal(t, 2, rc.count())
	assert.Equal(t, qviews.QueryViewStateUnrecoverable, rc.last().State())
	assert.Equal(t, 0, cat.savedCount())
}

// The same physical resources survive the writer-to-reader handoff.
type replicaTestResources struct {
	*mockResourceManager
	reader bool
}

func (r *replicaTestResources) RetryFailedPreparation() bool { return r.reader }

func TestSNHandler_RearmFailedPreparationOnDemotion(t *testing.T) {
	for _, tc := range []struct {
		name      string
		recovered bool
		late      bool
	}{
		{"failed local preparation", false, false},
		{"in-flight local failure", false, true},
		{"in-flight recovery failure", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := &replicaTestResources{mockResourceManager: newMockResourceManager()}
			view := newPreparingSNView(1)
			key := view.QueryViewKey()
			var durable []*viewpb.QueryViewOfShard
			if tc.recovered {
				durable = []*viewpb.QueryViewOfShard{newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateUp).IntoProto()}
			}
			h := recoverSNQueryViewHandler(t.Context(), testPChannel, nil, res, durable)
			writer, reader := &reportCollector{}, &reportCollector{}
			h.ApplyViews([]handler.ApplyView{{View: view, OnReport: writer.onReport}})
			old, ok := res.getAcquired(key)
			require.True(t, ok)
			if !tc.late {
				old.OnUnrecoverable()
				require.Equal(t, qviews.QueryViewStateUnrecoverable, writer.last().State())
			}

			res.reader = true
			command := []handler.ApplyView{{View: view, OnReport: reader.onReport}}
			h.ApplyViews(command)
			if tc.late {
				old.OnUnrecoverable()
			}
			require.Equal(t, qviews.QueryViewStatePreparing, reader.last().State())
			h.ApplyViews(command)
			require.Len(t, res.acquiredKeys(), 2)
			require.Zero(t, res.releasedCount())
			old.OnReady()
			old.OnUnrecoverable()
			require.Equal(t, 1, reader.count())

			current, ok := res.getAcquired(key)
			require.True(t, ok)
			require.True(t, current.Retry)
			current.OnReady()
			require.Equal(t, qviews.QueryViewStateReady, reader.last().State())
			h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDown), OnReport: reader.onReport}})
			current.OnUnrecoverable()
			require.Equal(t, qviews.QueryViewStateDown, reader.last().State())
			require.Len(t, res.acquiredKeys(), 2)
			h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDropped), OnReport: reader.onReport}})
			res.invokeReleaseCallback(key)
			require.Equal(t, qviews.QueryViewStateDropped, reader.last().State())
			h.CloseForHandoff()
		})
	}
}

func TestSNHandler_ApplyViews_UnknownViewReportsUnrecoverable(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	// Non-Preparing, non-Dropped state for unknown view → Unrecoverable.
	rc := &reportCollector{}
	h.ApplyViews([]handler.ApplyView{
		{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateReady), OnReport: rc.onReport},
	})

	require.Equal(t, 1, rc.count())
	assert.Equal(t, qviews.QueryViewStateUnrecoverable, rc.last().State())
	assert.Equal(t, 0, mgr.acquiredCount())
}

func TestSNHandler_ApplyViews_UnknownDownReportsDropped(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	rc := &reportCollector{}
	h.ApplyViews([]handler.ApplyView{
		{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDown), OnReport: rc.onReport},
	})

	require.Equal(t, 1, rc.count())
	assert.Equal(t, qviews.QueryViewStateDropped, rc.last().State())
	assert.Equal(t, 0, mgr.acquiredCount())
}

func TestSNHandler_ApplyViews_DroppedOnUnknownViewReportsBack(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	// Coord pushes Dropped for a view SN doesn't know (e.g., after restart).
	// SN must report Dropped back so Coord can finish cleanup.
	rc := &reportCollector{}
	h.ApplyViews([]handler.ApplyView{
		{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDropped), OnReport: rc.onReport},
	})

	require.Equal(t, 1, rc.count())
	assert.Equal(t, qviews.QueryViewStateDropped, rc.last().State())
	assert.Equal(t, 0, mgr.acquiredCount())
}

// ---------------------------------------------------------------------------
// 2. ResourceManager callback → Ready
// ---------------------------------------------------------------------------

func TestSNHandler_ResourceManagerCallback_TransitionToReady(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	rc := &reportCollector{}
	view := newPreparingSNView(1)
	h.ApplyViews([]handler.ApplyView{
		{View: view, OnReport: rc.onReport},
	})

	key := view.QueryViewKey()
	req, _ := mgr.getAcquired(key)

	// ResourceManager calls OnReady.
	req.OnReady()

	require.Equal(t, 2, rc.count()) // Preparing + Ready
	assert.Equal(t, qviews.QueryViewStateReady, rc.last().State())
	// No persistence for Ready.
	assert.Equal(t, 0, cat.savedCount())
}

// ---------------------------------------------------------------------------
// 3. Coord Up — Ready → Up (persists)
// ---------------------------------------------------------------------------

func TestSNHandler_CoordUp_PersistsRecoveryInfo(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	rc := &reportCollector{}
	view := newPreparingSNView(1)
	h.ApplyViews([]handler.ApplyView{
		{View: view, OnReport: rc.onReport},
	})

	key := view.QueryViewKey()
	req, _ := mgr.getAcquired(key)
	req.OnReady()

	// Coord pushes Up.
	h.ApplyViews([]handler.ApplyView{
		{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateUp), OnReport: rc.onReport},
	})

	require.Equal(t, 3, rc.count()) // Preparing + Ready + Up
	assert.Equal(t, qviews.QueryViewStateUp, rc.last().State())
	assert.Equal(t, 1, cat.savedCount())
}

func TestSNHandler_PersistCancellationDoesNotReport(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	ctx, cancel := context.WithCancel(context.Background())
	h := recoverSNQueryViewHandler(ctx, testPChannel, cat, mgr, nil)

	rc := &reportCollector{}
	view := newPreparingSNView(1)
	h.ApplyViews([]handler.ApplyView{{View: view, OnReport: rc.onReport}})
	req, ok := mgr.getAcquired(view.QueryViewKey())
	require.True(t, ok)
	req.OnReady()
	require.Equal(t, 2, rc.count())

	mockSave := mockey.Mock((*mockCatalog).SaveQueryViews).
		To(func(_ *mockCatalog, ctx context.Context, _ string, _ []*viewpb.QueryViewOfShard) error {
			return ctx.Err()
		}).Build()
	t.Cleanup(func() { mockSave.UnPatch() })
	cancel()
	require.NotPanics(t, func() {
		h.ApplyViews([]handler.ApplyView{{
			View:     newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateUp),
			OnReport: rc.onReport,
		}})
	})
	assert.Equal(t, 2, rc.count(), "unpersisted Up must not be reported")
}

func TestSNHandler_FencedTransitionOnCoordRepush(t *testing.T) {
	for _, state := range []viewpb.QueryViewState{
		viewpb.QueryViewState_QueryViewStateUp,
		viewpb.QueryViewState_QueryViewStateDown,
		viewpb.QueryViewState_QueryViewStateDropped,
	} {
		t.Run(state.String(), func(t *testing.T) {
			ctx := t.Context()
			client, _ := kvfactory.GetEtcdAndPath()
			store := etcdkv.NewEtcdKV(client, "snview-fence-"+uuid.NewString())
			t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
			cat := nodecatalog.NewCataLog(store)
			writer, err := cat.ClaimRecoveryWriter(ctx, "p0", 1)
			require.NoError(t, err)
			mgr := newMockResourceManager()
			h := recoverSNQueryViewHandler(ctx, "p0", writer, mgr, nil)
			reports := &reportCollector{}
			push := func(version int64, state viewpb.QueryViewState) qviews.QueryViewKey {
				meta := buildHandlerTestMeta(version)
				meta.Vchannel = fmt.Sprintf("p0_%dv0", meta.CollectionId)
				meta.State = state
				var nodes []*viewpb.QueryViewOfQueryNode
				if state == viewpb.QueryViewState_QueryViewStateUp {
					nodes = []*viewpb.QueryViewOfQueryNode{{NodeId: version}}
					meta.SchemaVersion = int32(version)
					meta.LoadInfoVersion = uint64(version)
				}
				view := qviews.NewFullQueryViewAtStreamingNode(meta, &viewpb.QueryViewOfStreamingNode{}, nodes)
				h.ApplyViews([]handler.ApplyView{{View: view, OnReport: reports.onReport}})
				return view.QueryViewKey()
			}
			ready := func(version int64) {
				key := push(version, viewpb.QueryViewState_QueryViewStatePreparing)
				req, ok := mgr.getAcquired(key)
				require.True(t, ok)
				req.OnReady()
			}
			ready(1)
			serving := push(1, viewpb.QueryViewState_QueryViewStateUp)
			ready(2)
			if state != viewpb.QueryViewState_QueryViewStateUp {
				push(2, viewpb.QueryViewState_QueryViewStateUp)
			}
			before := reports.count()
			_, err = cat.ClaimRecoveryWriter(ctx, "p0", 2)
			require.NoError(t, err)

			v2 := push(2, state)
			push(2, state)
			require.Equal(t, before, reports.count(), "a re-push must not acknowledge a fenced write")
			require.Zero(t, mgr.releasedCount(), "a fenced delete must not release resources")

			shard := serving.ShardID
			expected := v2
			if state == viewpb.QueryViewState_QueryViewStateUp {
				expected = serving // Only v1 made it to the catalog.
				_, err := h.AcquireUpView(ctx, shard, v2.QueryViewVersion)
				require.Error(t, err)
			}

			watch := h.replicas.Watch()
			defer watch.Close()
			watch.Subscribe(shard.VChannel)
			replicas := watch.Pop().GetReplicas()
			require.Len(t, replicas, 1)
			require.Equal(t, expected.QueryViewVersion, qviews.FromProtoQueryViewVersion(replicas[0].GetMaxUpViewVersion()))

			latest, err := h.AcquireLatestUpView(ctx, shard)
			require.NoError(t, err)
			require.Equal(t, expected.QueryViewVersion, latest.Version)
			latest.Release()
			schema := int32(expected.QueryViewVersion.QueryVersion)
			matching, err := h.AcquireUpViewAtSchema(ctx, shard, schema)
			require.NoError(t, err)
			require.Equal(t, expected.QueryViewVersion, matching.Version)
			matching.Release()
			exact, err := h.AcquireUpView(ctx, shard, expected.QueryViewVersion)
			require.NoError(t, err)
			require.Equal(t, viewpb.QueryViewState_QueryViewStateUp, exact.Meta.GetState())
			require.True(t, proto.Equal(exact.Meta, exact.View.GetMeta()))
			require.EqualValues(t, schema, exact.Meta.GetLoadInfoVersion())
			require.Len(t, exact.View.GetQueryNode(), 1)
			require.Equal(t, expected.QueryViewVersion.QueryVersion, exact.View.GetQueryNode()[0].GetNodeId())
			exact.Release()

			if state == viewpb.QueryViewState_QueryViewStateDown {
				// Coord can strengthen an earlier Down after its catalog delete was fenced.
				meta := buildHandlerTestMeta(2)
				meta.Vchannel, meta.State = shard.VChannel, state
				meta.Control = &viewpb.QueryViewControl{PreemptServingLease: true}
				view := qviews.NewQueryViewAtStreamingNode(meta, &viewpb.QueryViewOfStreamingNode{})
				h.ApplyViews([]handler.ApplyView{{View: view, OnReport: reports.onReport}})
				_, err = h.AcquireUpView(ctx, shard, v2.QueryViewVersion)
				require.Error(t, err)
				require.Equal(t, serving.QueryViewVersion, qviews.FromProtoQueryViewVersion(watch.Pop().GetReplicas()[0].GetMaxUpViewVersion()))
				require.Equal(t, before, reports.count())
			}
			lease, err := h.AcquireUpView(ctx, serving.ShardID, serving.QueryViewVersion)
			require.NoError(t, err)
			lease.Release()
		})
	}
}

func TestSNHandler_PersistFailureIsTerminal(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	rc := &reportCollector{}
	view := newPreparingSNView(1)
	h.ApplyViews([]handler.ApplyView{{View: view, OnReport: rc.onReport}})
	req, ok := mgr.getAcquired(view.QueryViewKey())
	require.True(t, ok)
	req.OnReady()
	require.Equal(t, 2, rc.count())

	mockSave := mockey.Mock((*mockCatalog).SaveQueryViews).
		Return(merr.WrapErrServiceInternalMsg("injected persist failure")).Build()
	t.Cleanup(func() { mockSave.UnPatch() })
	require.Panics(t, func() {
		h.ApplyViews([]handler.ApplyView{{
			View:     newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateUp),
			OnReport: rc.onReport,
		}})
	})
	assert.Equal(t, 2, rc.count(), "unpersisted Up must not be reported")
}

func TestSNHandler_ApplyRetriesAfterShardDetached(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)
	first := newPreparingSNView(1)
	firstKey := first.QueryViewKey()
	h.ApplyViews([]handler.ApplyView{{View: first}})
	h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDropped)}})
	require.Equal(t, 1, mgr.releasedCount())

	resolved := make(chan struct{})
	resume := make(chan struct{})
	var blockOnce sync.Once
	var origin func(*SNQueryViewHandler, qviews.ShardID) *snShardView
	mock := mockey.Mock((*SNQueryViewHandler).getOrCreateShard).
		To(func(handler *SNQueryViewHandler, shardID qviews.ShardID) *snShardView {
			shard := origin(handler, shardID)
			blockOnce.Do(func() {
				close(resolved)
				<-resume
			})
			return shard
		}).Origin(&origin).Build()
	t.Cleanup(func() { mock.UnPatch() })

	second := newPreparingSNView(2)
	applyDone := make(chan struct{})
	go func() {
		h.ApplyViews([]handler.ApplyView{{View: second}})
		close(applyDone)
	}()
	<-resolved

	mgr.invokeReleaseCallback(firstKey)
	close(resume)
	<-applyDone

	h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(2, viewpb.QueryViewState_QueryViewStateDropped)}})
	assert.Equal(t, 2, mgr.releasedCount(), "replacement view must remain reachable for release")
}

func TestSNHandler_RecoveryPublishesShardBeforeAcquire(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	meta := buildHandlerTestMeta(1)
	meta.State = viewpb.QueryViewState_QueryViewStateUp
	persistedView := &viewpb.QueryViewOfShard{
		Meta:          meta,
		StreamingNode: &viewpb.QueryViewOfStreamingNode{},
	}
	key := newPreparingSNView(1).QueryViewKey()

	var origin func(
		context.Context,
		string,
		qviews.ShardID,
		map[qviews.QueryViewVersion]*snQueryViewStateMachine,
		metastore.StreamingNodeCataLog,
		StreamingNodeResourceManager,
	) *snShardView
	mock := mockey.Mock(recoverSnShardView).To(func(
		ctx context.Context,
		pchannel string,
		shardID qviews.ShardID,
		views map[qviews.QueryViewVersion]*snQueryViewStateMachine,
		catalog metastore.StreamingNodeCataLog,
		resMgr StreamingNodeResourceManager,
	) *snShardView {
		shard := origin(ctx, pchannel, shardID, views, catalog, resMgr)
		if _, acquired := mgr.getAcquired(key); acquired {
			shard.ApplyViews([]handler.ApplyView{{
				View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDropped),
			}})
			mgr.invokeReleaseCallback(key)
		}
		return shard
	}).Origin(&origin).Build()
	t.Cleanup(func() { mock.UnPatch() })

	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, []*viewpb.QueryViewOfShard{persistedView})
	h.mu.Lock()
	shard := h.shards[key.ShardID]
	h.mu.Unlock()
	require.NotNil(t, shard)
	shard.mu.Lock()
	viewCount := len(shard.views)
	shard.mu.Unlock()
	assert.Equal(t, 1, viewCount, "recovery callback must not empty a shard before it is published")
	assert.Equal(t, 1, mgr.acquiredCount())
}

func TestSNHandler_CloseForHandoffWaitsForExistingRelease(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)
	view := newPreparingSNView(1)
	key := view.QueryViewKey()
	h.ApplyViews([]handler.ApplyView{{View: view}})
	h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDropped)}})
	require.Equal(t, 1, mgr.releasedCount())

	handoffDone := make(chan struct{})
	go func() {
		h.CloseForHandoff()
		close(handoffDone)
	}()

	assert.Never(t, func() bool {
		return mgr.releasedCount() > 1
	}, 100*time.Millisecond, 5*time.Millisecond, "handoff must reuse the in-flight release")
	mgr.invokeReleaseCallback(key)
	require.Eventually(t, func() bool {
		select {
		case <-handoffDone:
			return true
		default:
			return false
		}
	}, time.Second, 5*time.Millisecond)
	assert.Equal(t, 1, mgr.releasedCount())
}

// ---------------------------------------------------------------------------
// 4. Coord Down — Up → Down (deletes recovery info)
// ---------------------------------------------------------------------------

func TestSNHandler_CoordDown_DeletesRecoveryInfo(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	rc := &reportCollector{}
	view := newPreparingSNView(1)
	h.ApplyViews([]handler.ApplyView{
		{View: view, OnReport: rc.onReport},
	})

	key := view.QueryViewKey()
	req, _ := mgr.getAcquired(key)
	req.OnReady()

	// Coord Up.
	h.ApplyViews([]handler.ApplyView{
		{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateUp), OnReport: rc.onReport},
	})
	assert.Equal(t, 1, cat.savedCount())

	// Coord Down.
	h.ApplyViews([]handler.ApplyView{
		{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDown), OnReport: rc.onReport},
	})
	assert.Equal(t, qviews.QueryViewStateDown, rc.last().State())
	assert.Equal(t, 0, cat.savedCount()) // deleted
}

// ---------------------------------------------------------------------------
// 5. Coord Dropped — Dropping → Release → Dropped
// ---------------------------------------------------------------------------

func TestSNHandler_CoordDropped_DroppingThenDropped(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	rc := &reportCollector{}
	view := newPreparingSNView(1)
	key := view.QueryViewKey()
	h.ApplyViews([]handler.ApplyView{
		{View: view, OnReport: rc.onReport},
	})
	assert.Equal(t, 1, rc.count()) // Preparing

	// Push Dropped → SM enters Dropping, Release called.
	h.ApplyViews([]handler.ApplyView{
		{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDropped), OnReport: rc.onReport},
	})

	// No report yet — SM is in Dropping, waiting for Release callback.
	assert.Equal(t, 1, rc.count()) // still just Preparing
	assert.Equal(t, 1, mgr.releasedCount())

	// ResourceManager completes release → SM transitions Dropping → Dropped.
	mgr.invokeReleaseCallback(key)

	require.Equal(t, 2, rc.count())
	assert.Equal(t, qviews.QueryViewStateDropped, rc.last().State())

	// Entry removed: stale OnReady callback is a no-op.
	req, _ := mgr.getAcquired(key)
	req.OnReady()
	assert.Equal(t, 2, rc.count())
}

func TestSNHandler_CoordDropped_WhileDropping_Ignored(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	rc := &reportCollector{}
	view := newPreparingSNView(1)
	key := view.QueryViewKey()
	h.ApplyViews([]handler.ApplyView{
		{View: view, OnReport: rc.onReport},
	})

	// Push Dropped → SM enters Dropping.
	h.ApplyViews([]handler.ApplyView{
		{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDropped), OnReport: rc.onReport},
	})
	assert.Equal(t, 1, mgr.releasedCount())

	// Coord re-pushes Dropped while SM is Dropping → no additional Release.
	h.ApplyViews([]handler.ApplyView{
		{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDropped), OnReport: rc.onReport},
	})
	assert.Equal(t, 1, mgr.releasedCount()) // no double Release

	// Release callback completes → Dropped report.
	mgr.invokeReleaseCallback(key)
	assert.Equal(t, qviews.QueryViewStateDropped, rc.last().State())
}

// ---------------------------------------------------------------------------
// 7. Recover — crash recovery
// ---------------------------------------------------------------------------

func TestSNHandler_Recover_CreatesUpRecoveringViews(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()

	meta := buildHandlerTestMeta(1)
	meta.State = viewpb.QueryViewState_QueryViewStateUp
	persistedView := &viewpb.QueryViewOfShard{
		Meta:          meta,
		StreamingNode: &viewpb.QueryViewOfStreamingNode{},
	}

	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, []*viewpb.QueryViewOfShard{persistedView})

	// ResourceManager should have Acquire called for recovered Up views.
	key := newPreparingSNView(1).QueryViewKey()
	acquireReq, ok := mgr.getAcquired(key)
	require.True(t, ok)

	// Register callback via ApplyViews (simulating Coord re-push).
	rc := &reportCollector{}
	h.ApplyViews([]handler.ApplyView{
		{View: newPreparingSNView(1), OnReport: rc.onReport},
	})

	// UpRecovering: Coord re-push Preparing → no report (SM suppresses).
	assert.Equal(t, 0, rc.count())

	// WAL catches up via ResourceManager callback.
	acquireReq.OnReady()

	require.Equal(t, 1, rc.count())
	assert.Equal(t, qviews.QueryViewStateUp, rc.last().State())
	// Already persisted as Up — no new save (catalog save count unchanged).
}

func TestSNHandler_Recover_AcquiresUpViewsInVersionOrder(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()

	meta2 := buildHandlerTestMeta(2)
	meta2.State = viewpb.QueryViewState_QueryViewStateUp
	meta1 := buildHandlerTestMeta(1)
	meta1.State = viewpb.QueryViewState_QueryViewStateUp

	recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, []*viewpb.QueryViewOfShard{
		{Meta: meta2, StreamingNode: &viewpb.QueryViewOfStreamingNode{}},
		{Meta: meta1, StreamingNode: &viewpb.QueryViewOfStreamingNode{}},
	})

	keys := mgr.acquiredKeys()
	require.Len(t, keys, 2)
	assert.True(t, keys[1].QueryViewVersion.GT(keys[0].QueryViewVersion))
}

// ---------------------------------------------------------------------------
// 8. Callback replacement on re-apply
// ---------------------------------------------------------------------------

func TestSNHandler_CallbackReplacement(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	rc1 := &reportCollector{}
	view := newPreparingSNView(1)
	h.ApplyViews([]handler.ApplyView{
		{View: view, OnReport: rc1.onReport},
	})
	assert.Equal(t, 1, rc1.count()) // Preparing

	// Make Ready via callback.
	key := view.QueryViewKey()
	req, _ := mgr.getAcquired(key)
	req.OnReady()
	assert.Equal(t, 2, rc1.count()) // Preparing + Ready

	// Re-apply with new callback.
	rc2 := &reportCollector{}
	h.ApplyViews([]handler.ApplyView{
		{View: newPreparingSNView(1), OnReport: rc2.onReport},
	})

	// rc1 unchanged, rc2 gets re-report.
	assert.Equal(t, 2, rc1.count())
	require.Equal(t, 1, rc2.count())
	assert.Equal(t, qviews.QueryViewStateReady, rc2.last().State())
}

// ---------------------------------------------------------------------------
// 9. Full lifecycle
// ---------------------------------------------------------------------------

func TestSNHandler_FullLifecycle(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	rc := &reportCollector{}
	view := newPreparingSNView(1)
	key := view.QueryViewKey()

	// 1. Apply Preparing → report Preparing, Acquire called.
	h.ApplyViews([]handler.ApplyView{
		{View: view, OnReport: rc.onReport},
	})
	require.Equal(t, 1, rc.count())
	assert.Equal(t, qviews.QueryViewStatePreparing, rc.last().State())

	// 2. ResourceManager OnReady → Ready.
	req, _ := mgr.getAcquired(key)
	req.OnReady()
	require.Equal(t, 2, rc.count())
	assert.Equal(t, qviews.QueryViewStateReady, rc.last().State())

	// 3. Coord Up → persist.
	h.ApplyViews([]handler.ApplyView{
		{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateUp), OnReport: rc.onReport},
	})
	require.Equal(t, 3, rc.count())
	assert.Equal(t, qviews.QueryViewStateUp, rc.last().State())
	assert.Equal(t, 1, cat.savedCount())

	// 4. Coord Down → delete persist.
	h.ApplyViews([]handler.ApplyView{
		{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDown), OnReport: rc.onReport},
	})
	require.Equal(t, 4, rc.count())
	assert.Equal(t, qviews.QueryViewStateDown, rc.last().State())
	assert.Equal(t, 0, cat.savedCount())

	// 5. Coord Dropped → Dropping, Release called.
	h.ApplyViews([]handler.ApplyView{
		{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDropped), OnReport: rc.onReport},
	})
	assert.Equal(t, 4, rc.count()) // no report yet (Dropping)
	assert.Equal(t, 1, mgr.releasedCount())

	// 6. Release callback → Dropped.
	mgr.invokeReleaseCallback(key)
	require.Equal(t, 5, rc.count())
	assert.Equal(t, qviews.QueryViewStateDropped, rc.last().State())

	// 7. Further callbacks are no-op.
	req.OnReady()
	assert.Equal(t, 5, rc.count())
}

// ---------------------------------------------------------------------------
// 10. Multiple versions in same shard
// ---------------------------------------------------------------------------

func TestSNHandler_MultipleVersions(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	rc1 := &reportCollector{}
	rc2 := &reportCollector{}
	view1 := newPreparingSNView(1)
	view2 := newPreparingSNView(2)

	h.ApplyViews([]handler.ApplyView{
		{View: view1, OnReport: rc1.onReport},
		{View: view2, OnReport: rc2.onReport},
	})

	// Both get Preparing report.
	assert.Equal(t, 1, rc1.count())
	assert.Equal(t, 1, rc2.count())

	// Only notify version 1 ready via callback.
	key1 := view1.QueryViewKey()
	req1, _ := mgr.getAcquired(key1)
	req1.OnReady()

	assert.Equal(t, 2, rc1.count())
	assert.Equal(t, qviews.QueryViewStateReady, rc1.last().State())
	assert.Equal(t, 1, rc2.count()) // version 2 unaffected
}

// ---------------------------------------------------------------------------
// 11. Concurrency safety
// ---------------------------------------------------------------------------

func TestSNHandler_ConcurrentApplyAndCallback(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	const numViews = 20
	var wg sync.WaitGroup
	var readyCount atomic.Int32

	for i := int64(1); i <= numViews; i++ {
		view := newPreparingSNView(i)
		h.ApplyViews([]handler.ApplyView{
			{View: view, OnReport: func(report qviews.QueryViewAtWorkNode) {
				if report.State() == qviews.QueryViewStateReady {
					readyCount.Add(1)
				}
			}},
		})
	}

	// Invoke all callbacks concurrently.
	for i := int64(1); i <= numViews; i++ {
		wg.Add(1)
		go func(version int64) {
			defer wg.Done()
			view := newPreparingSNView(version)
			key := view.QueryViewKey()
			req, ok := mgr.getAcquired(key)
			if ok {
				req.OnReady()
			}
		}(i)
	}

	wg.Wait()
	assert.Equal(t, int32(numViews), readyCount.Load())
}

// ---------------------------------------------------------------------------
// 13. Recover with callback via ApplyViews re-push, then Coord Down
// ---------------------------------------------------------------------------

func TestSNHandler_Recover_ThenCoordDown(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()

	meta := buildHandlerTestMeta(1)
	meta.State = viewpb.QueryViewState_QueryViewStateUp
	persistedView := &viewpb.QueryViewOfShard{
		Meta:          meta,
		StreamingNode: &viewpb.QueryViewOfStreamingNode{},
	}
	cat.SaveQueryViews(context.Background(), testPChannel, []*viewpb.QueryViewOfShard{persistedView})

	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, []*viewpb.QueryViewOfShard{persistedView})

	// Coord pushes Down to recovered view.
	rc := &reportCollector{}
	h.ApplyViews([]handler.ApplyView{
		{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDown), OnReport: rc.onReport},
	})

	require.Equal(t, 1, rc.count())
	assert.Equal(t, qviews.QueryViewStateDown, rc.last().State())
	// Recovery info deleted.
	assert.Equal(t, 0, cat.savedCount())
}

// ---------------------------------------------------------------------------
// 14. Recover callback on unknown shard/version ignored
// ---------------------------------------------------------------------------

func TestSNHandler_RecoverCallback_AfterDropped_Ignored(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()

	// Recover a view, then drop it, then invoke the stale Recover callback.
	meta := buildHandlerTestMeta(1)
	meta.State = viewpb.QueryViewState_QueryViewStateUp
	persistedView := &viewpb.QueryViewOfShard{
		Meta:          meta,
		StreamingNode: &viewpb.QueryViewOfStreamingNode{},
	}

	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, []*viewpb.QueryViewOfShard{persistedView})

	key := newPreparingSNView(1).QueryViewKey()
	acquireReq, ok := mgr.getAcquired(key)
	require.True(t, ok)

	// Drop the view via Coord push.
	rc := &reportCollector{}
	h.ApplyViews([]handler.ApplyView{
		{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDropped), OnReport: rc.onReport},
	})
	mgr.invokeReleaseCallback(key)
	require.Equal(t, 1, rc.count())
	assert.Equal(t, qviews.QueryViewStateDropped, rc.last().State())

	// Stale recovered Acquire callback after entry removed should be no-op.
	acquireReq.OnReady()
	assert.Equal(t, 1, rc.count())
}

// ---------------------------------------------------------------------------
// 15. Dropped from Up — deletes recovery info via Dropping
// ---------------------------------------------------------------------------

func TestSNHandler_DroppedFromUp_DeletesRecoveryInfo(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)

	rc := &reportCollector{}
	view := newPreparingSNView(1)
	key := view.QueryViewKey()

	h.ApplyViews([]handler.ApplyView{
		{View: view, OnReport: rc.onReport},
	})
	req, _ := mgr.getAcquired(key)
	req.OnReady()

	// Up.
	h.ApplyViews([]handler.ApplyView{
		{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateUp), OnReport: rc.onReport},
	})
	assert.Equal(t, 1, cat.savedCount())

	// Dropped from Up → Dropping (persist deleted immediately), Release called.
	h.ApplyViews([]handler.ApplyView{
		{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDropped), OnReport: rc.onReport},
	})
	assert.Equal(t, 0, cat.savedCount()) // recovery info deleted immediately
	assert.Equal(t, 1, mgr.releasedCount())

	// Release callback → Dropped.
	mgr.invokeReleaseCallback(key)
	assert.Equal(t, qviews.QueryViewStateDropped, rc.last().State())
}

// ---------------------------------------------------------------------------
// 16. Recover async callback flow
// ---------------------------------------------------------------------------

func TestSNHandler_Recover_AcquireCallbackFlow(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()

	meta := buildHandlerTestMeta(1)
	meta.State = viewpb.QueryViewState_QueryViewStateUp
	persistedView := &viewpb.QueryViewOfShard{
		Meta:          meta,
		StreamingNode: &viewpb.QueryViewOfStreamingNode{},
	}

	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, []*viewpb.QueryViewOfShard{persistedView})

	// Recovered views acquire resources through the same ordered Acquire path.
	assert.Equal(t, 1, mgr.acquiredCount())

	key := newPreparingSNView(1).QueryViewKey()
	acquireReq, ok := mgr.getAcquired(key)
	require.True(t, ok)
	assert.NotNil(t, acquireReq.OnReady)

	// Register callback via ApplyViews.
	rc := &reportCollector{}
	h.ApplyViews([]handler.ApplyView{
		{View: newPreparingSNView(1), OnReport: rc.onReport},
	})
	assert.Equal(t, 0, rc.count()) // UpRecovering suppresses

	// WAL catch-up completes.
	acquireReq.OnReady()

	require.Equal(t, 1, rc.count())
	assert.Equal(t, qviews.QueryViewStateUp, rc.last().State())
}

func (m *mockResourceManager) QueryRuntime(qviews.QueryViewKey) (QueryRuntime, bool) {
	return m.runtime, m.runtime != nil
}

func newFullSNViewWithState(version int64, state viewpb.QueryViewState, qnNodeIDs ...int64) qviews.QueryViewAtWorkNode {
	meta := buildHandlerTestMeta(version)
	meta.State = state
	queryNodes := make([]*viewpb.QueryViewOfQueryNode, 0, len(qnNodeIDs))
	for _, nodeID := range qnNodeIDs {
		queryNodes = append(queryNodes, &viewpb.QueryViewOfQueryNode{
			NodeId: nodeID,
			Partitions: []*viewpb.QueryViewOfPartition{
				{PartitionId: 10, SegmentIds: []int64{nodeID * 100}},
			},
		})
	}
	return qviews.NewFullQueryViewAtStreamingNode(meta, &viewpb.QueryViewOfStreamingNode{}, queryNodes)
}

func TestSNHandler_SealedSegmentIDsOnlyWhenSplitSourcePresent(t *testing.T) {
	cat := newMockCatalog()
	mgr := newMockResourceManager()
	h := recoverSNQueryViewHandler(t.Context(), testPChannel, cat, mgr, nil)

	buildSplitOrPostDrainView := func(streamingVer int64, state viewpb.QueryViewState, splitSource *viewpb.SplitSource, segIDs ...int64) qviews.QueryViewAtWorkNode {
		meta := buildHandlerTestMeta(streamingVer)
		meta.State = state
		meta.SplitSource = splitSource
		return qviews.NewFullQueryViewAtStreamingNode(
			meta,
			&viewpb.QueryViewOfStreamingNode{},
			[]*viewpb.QueryViewOfQueryNode{{
				NodeId:     1,
				Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 10, SegmentIds: segIDs}},
			}},
		)
	}

	preDrainView := buildSplitOrPostDrainView(1, viewpb.QueryViewState_QueryViewStatePreparing,
		&viewpb.SplitSource{ParentVchannel: "p0_1v0", GrowingStartAfterTimetick: 10, SwitchTimetick: 50}, 101, 102)
	postDrainView := buildSplitOrPostDrainView(2, viewpb.QueryViewState_QueryViewStatePreparing, nil, 101, 102, 201)

	rc := &reportCollector{}
	h.ApplyViews([]handler.ApplyView{
		{View: preDrainView, OnReport: rc.onReport},
		{View: postDrainView, OnReport: rc.onReport},
	})

	req1, ok := mgr.getAcquired(preDrainView.QueryViewKey())
	require.True(t, ok)
	require.Equal(t, []int64{101, 102}, req1.SealedSegmentIDs)

	req2, ok := mgr.getAcquired(postDrainView.QueryViewKey())
	require.True(t, ok)
	require.Empty(t, req2.SealedSegmentIDs, "post-drain view without SplitSource must not populate SealedSegmentIDs")

	// Also verify recovery path when both a pre-drain Up view and a post-drain Up view recover on the same shard.
	mgrRecover := newMockResourceManager()
	preRecover := buildSplitOrPostDrainView(1, viewpb.QueryViewState_QueryViewStateUp,
		&viewpb.SplitSource{ParentVchannel: "p0_1v0", GrowingStartAfterTimetick: 10, SwitchTimetick: 50}, 101, 102).IntoProto()
	postRecover := buildSplitOrPostDrainView(2, viewpb.QueryViewState_QueryViewStateUp, nil, 101, 102, 201).IntoProto()
	_ = recoverSNQueryViewHandler(t.Context(), testPChannel, cat, mgrRecover, []*viewpb.QueryViewOfShard{preRecover, postRecover})

	rec1, ok := mgrRecover.getAcquired(preDrainView.QueryViewKey())
	require.True(t, ok)
	require.Equal(t, []int64{101, 102}, rec1.SealedSegmentIDs)

	rec2, ok := mgrRecover.getAcquired(postDrainView.QueryViewKey())
	require.True(t, ok)
	require.Empty(t, rec2.SealedSegmentIDs, "recovered post-drain view must not inherit SealedSegmentIDs from sibling pre-drain view")
}
