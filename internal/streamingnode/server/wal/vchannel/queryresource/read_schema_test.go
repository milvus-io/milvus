package queryresource

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestReadSchemasShareSameBindingAcrossViewsAndReclaimUnusedSchemas(t *testing.T) {
	paramtable.Init()
	schema := mock_segcore.GenTestCollectionSchema("read-schemas", schemapb.DataType_Int64, false)
	pool := &readSchemaPool{resources: make(map[collectionSchemaKey]*readSchema)}
	module := &readSchemas{pool: pool}
	runtime := NewQueryRuntime(module)
	defer runtime.Close()
	view := walview.VChannelWALView{CollectionID: 7331, VChannel: "v1", Schema: schema}
	view.CaptureQueryView = func(meta *viewpb.QueryViewMeta, capture func(walview.VChannelWALView)) bool {
		next := view
		next.Schema = proto.Clone(schema).(*schemapb.CollectionSchema)
		next.Schema.Version = meta.GetSchemaVersion()
		capture(next)
		return true
	}
	require.NoError(t, runtime.Initialize(t.Context(), view))
	bind := func(version int32, load uint64) *viewResources {
		ref := runtime.bindView(&viewpb.QueryViewMeta{CollectionId: 7331, SchemaVersion: version, LoadInfoVersion: load})
		require.NoError(t, ref.prepare(t.Context(), nil))
		return ref
	}
	first, second := bind(1, 10), bind(1, 10)
	old, _ := first.readRuntime()
	shared, _ := second.readRuntime()
	require.Same(t, old.schema, shared.schema, "Views with the same schema and load version share their immutable binding")
	require.True(t, old.schema.pin())
	first.retire()
	require.NoError(t, first.release())
	require.Len(t, pool.resources, 1)
	second.retire()
	require.NoError(t, second.release())
	require.Empty(t, pool.resources)
	require.Equal(t, 1, old.schema.refs, "native handle outlives the View guards")
	replacement := bind(1, 10)
	current, _ := replacement.readRuntime()
	require.NotSame(t, old.schema, current.schema)
	require.NotEqual(t, old.schema.functionKey, current.schema.functionKey)
	old.schema.release()
	require.Equal(t, 0, old.schema.refs)
	require.Equal(t, 1, current.schema.refs)
	for version := int32(2); version < 12; version++ {
		next := bind(version, uint64(version))
		replacement.retire()
		require.NoError(t, replacement.release())
		replacement = next
		require.Len(t, pool.resources, 1, "history must not accumulate while the runtime remains live")
	}
	replacement.retire()
	require.NoError(t, replacement.release())
	require.Empty(t, pool.resources)
}

func TestReadSchemaPreparationRejectsWrongCapture(t *testing.T) {
	module := &readSchemas{pool: &readSchemaPool{resources: make(map[collectionSchemaKey]*readSchema)}, capture: func(_ *viewpb.QueryViewMeta, capture func(walview.VChannelWALView)) bool {
		capture(walview.VChannelWALView{Schema: &schemapb.CollectionSchema{Version: 3}})
		return true
	}}
	binding := module.BindView(&viewpb.QueryViewMeta{SchemaVersion: 1})
	require.ErrorIs(t, binding.Prepare(context.Background(), nil), merr.ErrServiceNotReady)
	module.capture = nil
	require.ErrorIs(t, binding.Prepare(context.Background(), nil), merr.ErrServiceNotReady, "an unavailable exact snapshot must not fall back to another schema")
	binding.Release()
	require.Empty(t, module.pool.resources)
}

func TestReadSchemaLoadScopesIsolateIndexMetadata(t *testing.T) {
	paramtable.Init()
	pool := &readSchemaPool{resources: make(map[collectionSchemaKey]*readSchema)}
	params := []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}}
	schema := &schemapb.CollectionSchema{Name: "shared-indexes", Version: 1, Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
		{FieldID: 101, Name: "a", DataType: schemapb.DataType_FloatVector, TypeParams: params},
		{FieldID: 102, Name: "b", DataType: schemapb.DataType_FloatVector, TypeParams: params},
	}}
	module := &readSchemas{pool: pool, capture: func(_ *viewpb.QueryViewMeta, fn func(walview.VChannelWALView)) bool {
		fn(walview.VChannelWALView{CollectionID: 7882, Schema: schema})
		return true
	}}
	index := func(id int64) *indexpb.IndexInfo {
		return &indexpb.IndexInfo{CollectionID: 7882, FieldID: id, IndexID: id, TypeParams: params, IndexParams: []*commonpb.KeyValuePair{{Key: "index_type", Value: "HNSW"}, {Key: "metric_type", Value: "COSINE"}}}
	}
	provider := fakeLoadInfoProvider{}
	patch := mockey.Mock(fakeLoadInfoProvider.QueryViewLoadInfo).To(func(_ fakeLoadInfoProvider, _ context.Context, _ int64, version uint64) (QueryViewLoadInfo, error) {
		field := int64(version)
		return QueryViewLoadInfo{LoadFields: loadFields(100), RequiredFields: loadFields(100, field), IndexInfos: []*indexpb.IndexInfo{index(field)}}, nil
	}).Build()
	defer patch.UnPatch()
	a := module.BindView(&viewpb.QueryViewMeta{SchemaVersion: 1, LoadInfoVersion: 101}).(*readSchemaBinding)
	b := module.BindView(&viewpb.QueryViewMeta{SchemaVersion: 1, LoadInfoVersion: 102}).(*readSchemaBinding)
	defer a.Release()
	defer b.Release()
	require.NoError(t, a.Prepare(t.Context(), provider))
	require.NoError(t, b.Prepare(t.Context(), provider))
	require.NoError(t, a.Prepare(t.Context(), provider))
	require.NotSame(t, a.schema, b.schema)
	require.Len(t, a.schema.collection.IndexMeta().GetIndexMetas(), 1)
	require.Len(t, b.schema.collection.IndexMeta().GetIndexMetas(), 1)
	holder, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{make([]byte, 16)}}}})
	require.NoError(t, err)
	for field, binding := range map[int64]*readSchemaBinding{101: a, 102: b} {
		handle := &readSchemaHandle{schema: binding.schema}
		require.True(t, handle.CanReadHitField(field))
		require.False(t, handle.CanReadHitField(999))
		plan, err := proto.Marshal(&planpb.PlanNode{Node: &planpb.PlanNode_VectorAnns{VectorAnns: &planpb.VectorANNS{VectorType: planpb.VectorType_FloatVector, FieldId: field, PlaceholderTag: "$0", QueryInfo: &planpb.QueryInfo{Topk: 10, MetricType: "COSINE", SearchParams: "{}", RoundDecimal: -1}}}})
		require.NoError(t, err)
		req, err := segcore.NewSearchRequest(binding.schema.collection, &querypb.SearchRequest{Req: &internalpb.SearchRequest{SerializedExprPlan: plan, MetricType: "COSINE"}}, holder)
		require.NoError(t, err)
		req.Delete()
	}
}

func TestReadSchemaFailedPreparationDoesNotRetainOwnership(t *testing.T) {
	paramtable.Init()
	schema := mock_segcore.GenTestCollectionSchema("failed-binding", schemapb.DataType_Int64, false)
	pool := &readSchemaPool{resources: make(map[collectionSchemaKey]*readSchema)}
	module := &readSchemas{pool: pool, capture: func(_ *viewpb.QueryViewMeta, fn func(walview.VChannelWALView)) bool {
		fn(walview.VChannelWALView{CollectionID: 7883, Schema: schema})
		return true
	}}
	b := module.BindView(&viewpb.QueryViewMeta{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, b.Prepare(ctx, nil), context.Canceled)
	require.Empty(t, pool.resources)
	b.Release()
	mockey.PatchConvey("native allocation failure leaves no cached schema", t, func() {
		mockey.Mock(segcore.CreateCCollection).Return(nil, merr.WrapErrServiceNotReadyMsg("native unavailable")).Build()
		require.ErrorIs(t, b.Prepare(t.Context(), nil), merr.ErrServiceNotReady)
		require.Empty(t, pool.resources)
	})
}

func TestReadSchemaPreparesTextAnalyzersBeforePublication(t *testing.T) {
	paramtable.Init()
	pool := &readSchemaPool{resources: make(map[collectionSchemaKey]*readSchema)}
	view := readSchemaTestView(7884, "")
	params := &commonpb.KeyValuePair{Key: common.AnalyzerParamKey, Value: `{"tokenizer":"unknown_tokenizer"}`}
	view.Schema.Fields = append(view.Schema.Fields, &schemapb.FieldSchema{
		FieldID: 101, Name: "body", DataType: schemapb.DataType_VarChar, Nullable: true,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "256"},
			{Key: common.EnableAnalyzerKey, Value: "true"},
			{Key: common.EnableMatchKey, Value: "true"},
			params,
		},
	})
	_, err := pool.acquire(t.Context(), view, 1)
	require.ErrorContains(t, err, "unknown_tokenizer")
	require.Empty(t, pool.resources)

	params.Value = `{"tokenizer":"standard"}`
	binding, err := pool.acquire(t.Context(), view, 1)
	require.NoError(t, err)
	pool.release(binding)
	require.Empty(t, pool.resources)
}

func readSchemaTestView(id int64, ez string) walview.VChannelWALView {
	schema := &schemapb.CollectionSchema{
		Name: "read-schema", Version: 1,
		Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64}},
	}
	if ez != "" {
		schema.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: ez}}
	}
	return walview.VChannelWALView{CollectionID: id, Schema: schema}
}

func awaitReadSchemaResult[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(5 * time.Second):
		t.Fatal("read schema operation blocked")
		var zero T
		return zero
	}
}

func TestReadSchemaPoolBlockedCipherLookup(t *testing.T) {
	paramtable.Init()
	pool := &readSchemaPool{resources: make(map[collectionSchemaKey]*readSchema)}
	blocked := readSchemaTestView(7890, "19")
	entered, resume := make(chan struct{}), make(chan struct{})
	defer mockey.Mock(hookutil.GetCollectionPluginContext).To(func(_ []*commonpb.KeyValuePair, id int64) (*indexcgopb.StoragePluginContext, error) {
		if id == blocked.CollectionID {
			close(entered)
			<-resume
		}
		return &indexcgopb.StoragePluginContext{EncryptionKey: "key"}, nil
	}).Build().UnPatch()
	defer mockey.Mock(segcore.PutOrRefPluginContext).Return(nil).Build().UnPatch()
	unref := mockey.Mock(segcore.UnRefPluginContext).Return(nil).Build()
	defer unref.UnPatch()

	cached := readSchemaTestView(7891, "")
	original, err := pool.acquire(t.Context(), cached, 1)
	require.NoError(t, err)
	defer pool.release(original)
	var workers sync.WaitGroup
	defer workers.Wait()
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	acquireAndRelease := func(view walview.VChannelWALView) <-chan error {
		done := make(chan error, 1)
		workers.Go(func() {
			schema, err := pool.acquire(t.Context(), view, 1)
			if err == nil {
				pool.release(schema)
			}
			done <- err
		})
		return done
	}
	pending := acquireAndRelease(blocked)
	awaitResourceSignal(t, entered)
	require.NoError(t, awaitReadSchemaResult(t, acquireAndRelease(readSchemaTestView(7892, ""))))
	require.NoError(t, awaitReadSchemaResult(t, acquireAndRelease(readSchemaTestView(7893, "20"))))
	require.Equal(t, 1, unref.Times(), "the other EZ was released while lookup was blocked")
	require.NoError(t, awaitReadSchemaResult(t, acquireAndRelease(cached)))
	unblock()
	require.NoError(t, awaitReadSchemaResult(t, pending))
	require.Equal(t, 2, unref.Times())
	require.Same(t, original, pool.resources[original.key])
	require.Equal(t, 1, original.owners)
}

// Only used when no other goroutine can be looking up or publishing a binding
// during cleanup, so a failed TryLock means the caller kept the pool locked.
func observeReadSchemaReleases(t *testing.T, pool *readSchemaPool) *mockey.Mocker {
	t.Helper()
	var release func(*segcore.CCollection)
	return mockey.Mock((*segcore.CCollection).Release).Origin(&release).To(func(c *segcore.CCollection) {
		if pool.mu.TryLock() {
			pool.mu.Unlock()
		} else {
			t.Error("CCollection.Release called with readSchemaPool.mu held")
		}
		release(c)
	}).Build()
}

// Hold each candidate after real allocation so neither can publish before both miss.
type gatedSchemaManager struct {
	function.FunctionRunnerManager
	allocated chan string
	resume    chan struct{}
}

func (m *gatedSchemaManager) Alloc(id int64, key string, schema *schemapb.CollectionSchema) error {
	if err := m.FunctionRunnerManager.Alloc(id, key, schema); err != nil {
		return err
	}
	m.allocated <- key
	<-m.resume
	return nil
}

func TestReadSchemaPoolConcurrentMiss(t *testing.T) {
	paramtable.Init()
	view := readSchemaTestView(7894, "21")
	pool := &readSchemaPool{resources: make(map[collectionSchemaKey]*readSchema)}
	module := &readSchemas{pool: pool, capture: func(_ *viewpb.QueryViewMeta, fn func(walview.VChannelWALView)) bool {
		fn(view)
		return true
	}}
	manager := &gatedSchemaManager{
		FunctionRunnerManager: function.NewFunctionRunnerManager(),
		allocated:             make(chan string, 2),
		resume:                make(chan struct{}),
	}
	defer manager.Close()
	defer mockey.Mock(function.GetManager).Return(manager).Build().UnPatch()
	defer mockey.Mock(hookutil.GetCollectionPluginContext).Return(&indexcgopb.StoragePluginContext{EncryptionKey: "key"}, nil).Build().UnPatch()
	register := mockey.Mock(segcore.PutOrRefPluginContext).Return(nil).Build()
	defer register.UnPatch()
	unref := mockey.Mock(segcore.UnRefPluginContext).Return(nil).Build()
	defer unref.UnPatch()
	releases := observeReadSchemaReleases(t, pool)
	defer releases.UnPatch()

	meta := &viewpb.QueryViewMeta{CollectionId: view.CollectionID, SchemaVersion: 1, LoadInfoVersion: 10}
	a := module.BindView(meta).(*readSchemaBinding)
	b := module.BindView(meta).(*readSchemaBinding)
	releaseA, releaseB := sync.OnceFunc(a.Release), sync.OnceFunc(b.Release)
	defer releaseA()
	defer releaseB()
	var workers sync.WaitGroup
	defer workers.Wait()
	unblock := sync.OnceFunc(func() { close(manager.resume) })
	defer unblock()
	done := make(chan error, 2)
	workers.Go(func() { done <- a.Prepare(t.Context(), nil) })
	workers.Go(func() { done <- b.Prepare(t.Context(), nil) })
	first := awaitReadSchemaResult(t, manager.allocated)
	second := awaitReadSchemaResult(t, manager.allocated)
	require.NotEqual(t, first, second)
	require.Equal(t, 2, register.Times())
	unblock()
	require.NoError(t, awaitReadSchemaResult(t, done))
	require.NoError(t, awaitReadSchemaResult(t, done))
	require.Same(t, a.schema, b.schema)
	require.Equal(t, 2, a.schema.owners)
	require.Same(t, a.schema, pool.resources[a.schema.key])
	require.Equal(t, 1, releases.Times(), "only the duplicate collection should be released")

	checkKey := func(key string) error {
		_, err := manager.RunWithRunner(t.Context(), view.CollectionID, key, 100, func(function.FunctionRunner) error { return nil })
		return err
	}
	winner, loser := first, second
	if a.schema.functionKey == second {
		winner, loser = second, first
	}
	require.Equal(t, winner, a.schema.functionKey)
	require.ErrorIs(t, checkKey(loser), merr.ErrServiceUnavailable)
	require.NoError(t, checkKey(winner))
	releaseA()
	require.Equal(t, 1, b.schema.owners)
	require.Zero(t, unref.Times())
	releaseB()
	require.Empty(t, pool.resources)
	require.Equal(t, 1, unref.Times(), "the duplicate must not retain a cipher reference")
	require.ErrorIs(t, checkKey(winner), merr.ErrServiceUnavailable)
}

func TestReadSchemaPoolAllocFailure(t *testing.T) {
	paramtable.Init()
	pool := &readSchemaPool{resources: make(map[collectionSchemaKey]*readSchema)}
	defer mockey.Mock(hookutil.GetCollectionPluginContext).Return(&indexcgopb.StoragePluginContext{EncryptionKey: "key"}, nil).Build().UnPatch()
	defer mockey.Mock(segcore.PutOrRefPluginContext).Return(nil).Build().UnPatch()
	unref := mockey.Mock(segcore.UnRefPluginContext).Return(nil).Build()
	defer unref.UnPatch()
	defer mockey.Mock(mockey.GetMethod(function.GetManager(), "Alloc")).Return(merr.ErrServiceUnavailable).Build().UnPatch()
	defer observeReadSchemaReleases(t, pool).UnPatch()

	schema, err := pool.acquire(t.Context(), readSchemaTestView(7895, "22"), 1)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Nil(t, schema)
	require.Empty(t, pool.resources)
	require.Equal(t, 1, unref.Times())
}

type schemaTestHandle struct {
	snview.GrowingSegmentHandle
	segment segcore.CSegment
}

func (h *schemaTestHandle) Segment() segcore.CSegment { return h.segment }

func (*schemaTestHandle) Release() { panic("Release must be patched by Mockey") }

func TestNativeHandleRetainsReadSchemaAfterLastView(t *testing.T) {
	paramtable.Init()
	schema := mock_segcore.GenTestCollectionSchema("native-schema-pin", schemapb.DataType_Int64, false)
	pool := &readSchemaPool{resources: make(map[collectionSchemaKey]*readSchema)}
	module := &readSchemas{pool: pool}
	runtime := NewQueryRuntime(module)
	defer runtime.Close()
	view := walview.VChannelWALView{CollectionID: 7884, Schema: schema}
	view.CaptureQueryView = func(_ *viewpb.QueryViewMeta, capture func(walview.VChannelWALView)) bool { capture(view); return true }
	require.NoError(t, runtime.Initialize(t.Context(), view))
	ref := runtime.bindView(&viewpb.QueryViewMeta{})
	require.NoError(t, ref.prepare(t.Context(), nil))
	read, ok := ref.readRuntime()
	require.True(t, ok)
	require.Same(t, schema, read.Schema())
	require.NotNil(t, read.GlobalOptimizer())
	releases := 0
	mockey.PatchConvey("native handle pins schema, including conversion after withdrawal", t, func() {
		require.NoError(t, initcore.InitLocalChunkManager(t.TempDir()))
		require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
		native, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: read.schema.collection, SegmentID: 3, SegmentType: segcore.SegmentTypeGrowing})
		require.NoError(t, err)
		defer native.Release()
		mockey.Mock((*schemaTestHandle).Release).To(func(*schemaTestHandle) { releases++ }).Build()
		mockey.Mock((*QueryRuntime).AcquireGrowingSegmentHandles).To(func(*QueryRuntime, context.Context, qviews.DataVersion, []int64) ([]snview.GrowingSegmentHandle, error) {
			return []snview.GrowingSegmentHandle{&schemaTestHandle{segment: native}}, nil
		}).Build()
		version := qviews.DataVersion{StreamingVersion: 9, CompactVersion: 3}
		handles, err := read.AcquireGrowingSegmentHandles(t.Context(), version, nil)
		require.NoError(t, err)
		ref.retire()
		require.ErrorIs(t, ref.release(), nodescheduler.ErrDelay, "View cleanup waits for execution handles")
		require.NotEmpty(t, pool.resources)
		require.Equal(t, 2, read.schema.refs)
		require.Same(t, read.schema.collection, handles[0].Collection())
		pinned := handles[0].(snview.BorrowableGrowingSegmentHandle)
		require.Equal(t, snview.GrowingSearchIdentity{Collection: read.schema.collection, Segment: native.RawPointer(), Version: version}, pinned.SearchIdentity())
		unpin := pinned.Borrow()
		secondBorrow := pinned.Borrow()
		handles[0].Release()
		handles[0].Release()
		require.Zero(t, releases)
		require.ErrorIs(t, ref.release(), nodescheduler.ErrDelay)
		require.Same(t, read.schema.collection, handles[0].Collection())
		unpin()
		unpin()
		require.Zero(t, releases)
		secondBorrow()
		require.Equal(t, 1, releases)
		require.NoError(t, ref.release())
		require.Empty(t, pool.resources)
		require.Zero(t, read.schema.refs)
		_, err = read.AcquireGrowingSegmentHandles(t.Context(), qviews.DataVersion{}, nil)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, releases, "retired View rejects acquisition before touching physical resources")
	})
	mockey.PatchConvey("physical acquisition error is preserved", t, func() {
		mockey.Mock((*QueryRuntime).AcquireGrowingSegmentHandles).Return(nil, context.Canceled).Build()
		_, err := read.AcquireGrowingSegmentHandles(t.Context(), qviews.DataVersion{}, nil)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestReadSchemaReadyFastPath(t *testing.T) {
	paramtable.Init()
	pool := &readSchemaPool{resources: make(map[collectionSchemaKey]*readSchema)}
	module := &readSchemas{pool: pool}
	schema := mock_segcore.GenTestCollectionSchema("ready-schema", schemapb.DataType_Int64, false)
	schema.Version = 3
	meta := &viewpb.QueryViewMeta{CollectionId: 73191, SchemaVersion: 3, LoadInfoVersion: 8}
	captures := 0
	require.NoError(t, module.Prepare(t.Context(), walview.VChannelWALView{
		CaptureReadSchema: func(_ context.Context, _ *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) bool {
			captures++
			install(walview.VChannelWALView{CollectionID: meta.CollectionId, Schema: schema})
			return true
		},
	}))
	provider := fakeLoadInfoProvider{}
	loads := mockey.Mock(fakeLoadInfoProvider.QueryViewLoadInfo).Return(QueryViewLoadInfo{RequiredFields: loadFields(100)}, nil).Build()
	defer loads.UnPatch()
	entered, unblock := make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	runners := mockey.Mock(mockey.GetMethod(function.GetManager(), "RunWithRunner")).To(func(context.Context, int64, string, int64, func(function.FunctionRunner) error) (bool, error) {
		if first.CompareAndSwap(false, true) {
			close(entered)
			<-unblock
			return false, context.Canceled
		}
		return true, nil
	}).Build()
	defer runners.UnPatch()
	resume := sync.OnceFunc(func() { close(unblock) })
	defer resume()
	done := make(chan error, 1)
	go func() { done <- module.BindView(meta).Prepare(t.Context(), provider) }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("unexpected early completion %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("runner did not start")
	}
	bind := func(m *viewpb.QueryViewMeta) *readSchemaBinding {
		b := module.BindView(m).(*readSchemaBinding)
		require.NoError(t, b.Prepare(t.Context(), provider))
		return b
	}
	owner := bind(meta)
	resume()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Equal(t, 2, runners.Times(), "unready entry must not bypass runner validation")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, module.BindView(meta).Prepare(ctx, provider), context.Canceled)
	hit := bind(meta)
	require.Same(t, owner.schema, hit.schema)
	require.Equal(t, 2, owner.schema.owners)
	require.Equal(t, 2, captures)
	require.Equal(t, 2, loads.Times())
	require.Equal(t, 2, runners.Times())
	legacy := proto.CloneOf(meta)
	legacy.CollectionId = 0
	bind(legacy).Release()
	legacy = proto.CloneOf(meta)
	legacy.LoadInfoVersion = 0
	a, b := bind(legacy), bind(legacy)
	a.Release()
	b.Release()
	owner.Release()
	hit.Release()
	require.Empty(t, pool.resources)
	reload := bind(meta)
	require.NotSame(t, owner.schema, reload.schema)
	reload.Release()
	require.Equal(t, 6, captures)
	require.Equal(t, 6, loads.Times())
	require.Equal(t, 6, runners.Times())
}

func TestReadSchemaCanceledDuringRunner(t *testing.T) {
	paramtable.Init()
	schema := mock_segcore.GenTestCollectionSchema("canceled-schema", schemapb.DataType_Int64, false)
	module := &readSchemas{pool: &readSchemaPool{resources: make(map[collectionSchemaKey]*readSchema)}}
	module.capture = func(meta *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) bool {
		install(walview.VChannelWALView{CollectionID: meta.CollectionId, Schema: schema})
		return true
	}
	meta := &viewpb.QueryViewMeta{CollectionId: 73192, SchemaVersion: schema.Version, LoadInfoVersion: 9}
	b := module.BindView(meta).(*readSchemaBinding)
	require.ErrorIs(t, b.Prepare(t.Context(), fakeLoadInfoProvider{err: nodescheduler.ErrDelay}), nodescheduler.ErrDelay)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	defer mockey.Mock(mockey.GetMethod(function.GetManager(), "RunWithRunner")).To(func(_ context.Context, _ int64, _ string, _ int64, run func(function.FunctionRunner) error) (bool, error) {
		cancel()
		return true, run(nil)
	}).Build().UnPatch()
	require.ErrorIs(t, b.Prepare(ctx, fakeLoadInfoProvider{loadInfo: QueryViewLoadInfo{RequiredFields: loadFields(100)}}), context.Canceled)
	require.Nil(t, b.schema)
	require.Empty(t, module.pool.resources)
}
