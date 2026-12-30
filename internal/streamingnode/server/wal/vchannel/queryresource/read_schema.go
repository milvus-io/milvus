package queryresource

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/clusterquery"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Read bindings are process-local and isolate index metadata by load version.
// Their CCollections share the parsed immutable Schema through segcore's pool.
type collectionSchemaKey struct {
	collectionID    int64
	schemaVersion   int32
	loadInfoVersion uint64
}
type readSchemaPool struct {
	mu        sync.Mutex
	resources map[collectionSchemaKey]*readSchema
}

var (
	sharedReadSchemas    = readSchemaPool{resources: make(map[collectionSchemaKey]*readSchema)}
	readSchemaGeneration atomic.Uint64
)

type readSchemaBuilder struct{}

func NewReadSchemaModuleBuilder() QueryRuntimeModuleBuilder { return readSchemaBuilder{} }
func (readSchemaBuilder) NewRuntime() (QueryRuntimeModule, error) {
	return &readSchemas{pool: &sharedReadSchemas}, nil
}

type readSchemas struct {
	pool               *readSchemaPool
	capture            func(*viewpb.QueryViewMeta, func(walview.VChannelWALView)) bool
	captureWithContext func(context.Context, *viewpb.QueryViewMeta, func(walview.VChannelWALView)) bool
}

func (r *readSchemas) Prepare(_ context.Context, view walview.VChannelWALView) error {
	r.capture = view.CaptureQueryView
	r.captureWithContext = view.CaptureQueryViewWithContext
	if view.CaptureReadSchema != nil {
		r.captureWithContext = view.CaptureReadSchema
	} else if view.CaptureQueryMetadata != nil {
		r.captureWithContext = view.CaptureQueryMetadata
	}
	return nil
}

func (*readSchemas) ApplyLiveEvent(context.Context, walview.VChannelResourceEvent) error {
	return nil
}
func (*readSchemas) Advance(qviews.DataVersion) {}
func (*readSchemas) Close()                     {} // View guards own the pool references.
func (r *readSchemas) BindView(meta *viewpb.QueryViewMeta) QueryViewResource {
	return &readSchemaBinding{module: r, meta: meta}
}

type readSchemaBinding struct {
	module *readSchemas
	meta   *viewpb.QueryViewMeta
	schema *readSchema
}

func (b *readSchemaBinding) Prepare(ctx context.Context, provider LoadInfoProvider) error {
	if b.schema != nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.meta.GetCollectionId() > 0 && b.meta.GetLoadInfoVersion() > 0 {
		key := collectionSchemaKey{
			collectionID:    b.meta.GetCollectionId(),
			schemaVersion:   b.meta.GetSchemaVersion(),
			loadInfoVersion: b.meta.GetLoadInfoVersion(),
		}
		if schema := b.module.pool.tryAcquireReady(key); schema != nil {
			b.schema = schema
			return nil
		}
	}
	var view walview.VChannelWALView
	base := walview.VChannelWALView{CaptureQueryView: b.module.capture, CaptureQueryViewWithContext: b.module.captureWithContext}
	if !base.Capture(ctx, b.meta, func(v walview.VChannelWALView) { view = v }) {
		return merr.WrapErrServiceNotReadyMsg("query view read schema snapshot is not ready")
	}
	if view.Schema == nil || view.Schema.GetVersion() != b.meta.GetSchemaVersion() {
		return merr.WrapErrServiceNotReadyMsg("query view read schema snapshot version mismatch")
	}
	if provider != nil {
		info, err := provider.QueryViewLoadInfo(ctx, view.CollectionID, b.meta.GetLoadInfoVersion())
		if err != nil {
			return err
		}
		view.LoadFields = info.LoadFields
		view.RequiredFields = info.RequiredFields
		view.IndexInfos = info.IndexInfos
	}
	schema, err := b.module.pool.acquire(ctx, view, b.meta.GetLoadInfoVersion())
	if err != nil {
		return err
	}
	// Runner initialization may read external resources. The acquired guard keeps
	// its schema alive without holding the shared collection registry lock.
	for _, field := range view.RequiredFields {
		if _, err := function.GetManager().RunWithRunner(ctx, view.CollectionID, schema.functionKey, field.GetFieldId(), func(function.FunctionRunner) error { return nil }); err != nil {
			b.module.pool.release(schema)
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		b.module.pool.release(schema)
		return err
	}
	b.module.pool.markReady(schema)
	b.schema = schema
	return nil
}

func (b *readSchemaBinding) Release() {
	if b.schema != nil {
		b.module.pool.release(b.schema)
	}
}

type readSchema struct {
	requiredFields  map[int64]struct{} // nil for legacy views without a load scope
	mu              sync.Mutex
	collection      *segcore.CCollection
	indexInfos      []*indexpb.IndexInfo
	functionKey     string
	refs            int  // pool base reference plus native execution handles
	owners          int  // View guards, protected by pool.mu
	ready           bool // all required runners initialized, protected by pool.mu
	key             collectionSchemaKey
	fieldIndexOnce  sync.Once
	fieldIndexTypes map[int64]*viewpb.FieldIndexTypes
}

func (p *readSchemaPool) tryAcquireReady(key collectionSchemaKey) *readSchema {
	p.mu.Lock()
	defer p.mu.Unlock()
	if existing := p.resources[key]; existing != nil && existing.ready {
		existing.owners++
		return existing
	}
	return nil
}

func (p *readSchemaPool) markReady(s *readSchema) {
	p.mu.Lock()
	s.ready = true
	p.mu.Unlock()
}

func (p *readSchemaPool) acquire(ctx context.Context, view walview.VChannelWALView, version uint64) (*readSchema, error) {
	key := collectionSchemaKey{view.CollectionID, view.Schema.GetVersion(), version}
	p.mu.Lock()
	if existing := p.resources[key]; existing != nil {
		existing.owners++
		p.mu.Unlock()
		return existing, nil
	}
	p.mu.Unlock()

	// Creating a collection may wait for a cipher key. Keep unrelated views moving.
	req := &segcore.CreateCCollectionRequest{CollectionID: view.CollectionID, Schema: view.Schema, ShareSchema: true}
	var physicalIndexes []*indexpb.IndexInfo
	if len(view.IndexInfos) > 0 {
		physicalIndexes = segcore.PhysicalIndexInfos(view.IndexInfos, view.Schema)
		index := segcore.ComposeCollectionIndexMeta(ctx, view.IndexInfos, view.Schema)
		if len(index.GetIndexMetas()) > 0 && index.GetMaxIndexRowCount() > 0 {
			req.IndexMeta = index
		}
	}
	collection, err := segcore.CreateCCollection(req)
	if err != nil {
		return nil, err
	}
	created := &readSchema{
		collection:  collection,
		indexInfos:  physicalIndexes,
		functionKey: fmt.Sprintf("query-read/%d/%d/%d", key.collectionID, key.schemaVersion, readSchemaGeneration.Add(1)),
		refs:        1,
		owners:      1,
		key:         key,
	}
	if view.RequiredFields != nil {
		created.requiredFields = make(map[int64]struct{}, len(view.RequiredFields))
		for _, field := range view.RequiredFields {
			created.requiredFields[field.GetFieldId()] = struct{}{}
		}
	}
	if err := function.GetManager().Alloc(view.CollectionID, created.functionKey, view.Schema); err != nil {
		collection.Release()
		return nil, err
	}

	p.mu.Lock()
	if existing := p.resources[key]; existing != nil {
		existing.owners++
		p.mu.Unlock()
		created.release()
		return existing, nil
	}
	p.resources[key] = created
	p.mu.Unlock()
	return created, nil
}

func (p *readSchemaPool) release(s *readSchema) {
	p.mu.Lock()
	s.owners--
	last := s.owners == 0
	if last {
		delete(p.resources, s.key)
	}
	p.mu.Unlock()
	if last {
		s.release()
	}
}

func (s *readSchema) pin() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.refs == 0 {
		return false
	}
	s.refs++
	return true
}

func (s *readSchema) release() {
	s.mu.Lock()
	s.refs--
	last := s.refs == 0
	s.mu.Unlock()
	if last {
		function.GetManager().Release(s.collection.ID(), s.functionKey)
		s.collection.Release()
	}
}

func (v *viewResources) readRuntime() (*ReadRuntime, bool) {
	if v == nil {
		return nil, false
	}
	var schema *readSchema
	var idf idfOracle
	var clusterView *clusterquery.PinnedClusterView
	for _, resource := range v.modules {
		if binding, ok := resource.(*readSchemaBinding); ok {
			schema = binding.schema
		}
		if oracle, ok := resource.(idfOracle); ok {
			idf = oracle
		}
		if cb, ok := resource.(*clusterViewBinding); ok {
			clusterView = cb.pinnedView()
		}
	}
	if schema == nil {
		return nil, false
	}
	return &ReadRuntime{
		QueryRuntime: v.runtime,
		schema:       schema,
		resources:    v,
		idf:          idf,
		clusterView:  clusterView,
	}, true
}

// ReadRuntime binds query planning and handles to one immutable read schema.
// A QueryView lease owns the enclosing runtime; each handle also pins its schema.
type ReadRuntime struct {
	partitionStats map[int64]*storage.PartitionStatsSnapshot
	*QueryRuntime
	schema      *readSchema
	resources   *viewResources
	idf         idfOracle
	clusterView *clusterquery.PinnedClusterView
}

func (r *ReadRuntime) AcquireGrowingSegmentHandles(ctx context.Context, version qviews.DataVersion, partitions []int64) ([]snview.GrowingSegmentHandle, error) {
	operationCtx, end, err := r.resources.begin(ctx)
	if err != nil {
		return nil, err
	}
	handles, err := r.QueryRuntime.AcquireGrowingSegmentHandles(operationCtx, version, partitions)
	if err != nil {
		end()
		return nil, err
	}
	if len(handles) == 0 {
		end()
		return handles, nil
	}
	var remaining atomic.Int64
	remaining.Store(int64(len(handles)))
	done := func() {
		if remaining.Add(-1) == 0 {
			end()
		}
	}
	for i, handle := range handles {
		if !r.schema.pin() {
			for _, acquired := range handles[:i] {
				acquired.Release()
			}
			for _, acquired := range handles[i:] {
				acquired.Release()
				done()
			}
			return nil, merr.WrapErrServiceNotReadyMsg("query read schema is released")
		}
		pinned := &readSchemaHandle{GrowingSegmentHandle: handle, schema: r.schema, version: version, done: done}
		pinned.refs.Store(1)
		handles[i] = pinned
	}
	return handles, nil
}

type readSchemaHandle struct {
	snview.GrowingSegmentHandle
	schema  *readSchema
	version qviews.DataVersion
	refs    atomic.Int64
	done    func()
	once    sync.Once
}

func (h *readSchemaHandle) Collection() *segcore.CCollection { return h.schema.collection }
func (h *readSchemaHandle) CanReadHitField(id int64) bool {
	if h.schema.requiredFields == nil {
		return true
	}
	_, loaded := h.schema.requiredFields[id]
	return loaded
}

func (h *readSchemaHandle) SearchIdentity() snview.GrowingSearchIdentity {
	return snview.GrowingSearchIdentity{Segment: h.Segment().RawPointer(), Collection: h.Collection(), Version: h.version}
}

// A borrower must hold a live handle when it acquires another reference.
func (h *readSchemaHandle) Borrow() func() {
	h.refs.Add(1)
	return sync.OnceFunc(h.dropRef)
}

func (h *readSchemaHandle) Release() { h.once.Do(h.dropRef) }

func (h *readSchemaHandle) dropRef() {
	if h.refs.Add(-1) == 0 {
		h.GrowingSegmentHandle.Release()
		h.schema.release()
		h.done()
	}
}

func (r *ReadRuntime) GlobalOptimizer() optimizer.GlobalOptimizer {
	return globalOptimizer{
		resources:         r.resources,
		schema:            r.Schema(),
		partitionStats:    r.partitionStats,
		clusterView:       r.clusterView,
		idf:               r.idf,
		functionRunnerKey: r.schema.functionKey,
	}
}

func (r *ReadRuntime) hasVectorIndex(fieldID int64) bool {
	if r == nil || r.schema == nil || fieldID <= 0 {
		return false
	}
	validIndexType := func(indexParams, typeParams []*commonpb.KeyValuePair) bool {
		idxType := strings.TrimSpace(common.GetIndexType(indexParams))
		if idxType == "" {
			idxType = strings.TrimSpace(common.GetIndexType(typeParams))
		}
		return idxType != "" && !strings.EqualFold(idxType, "INVALID")
	}
	if len(r.schema.indexInfos) > 0 {
		for _, index := range r.schema.indexInfos {
			if index != nil && index.GetFieldID() == fieldID && validIndexType(index.GetIndexParams(), index.GetTypeParams()) {
				return true
			}
		}
		return false
	}
	if r.schema.collection == nil || r.schema.collection.IndexMeta() == nil {
		return false
	}
	for _, index := range r.schema.collection.IndexMeta().GetIndexMetas() {
		if index != nil && index.GetFieldID() == fieldID && validIndexType(index.GetIndexParams(), index.GetTypeParams()) {
			return true
		}
	}
	return false
}

// RouteClusterSearch executes lock-free in-memory Phase-1 Vector Cluster Index routing on the Up ReadRuntime.
// Returns true if any QueryWorkNode SegmentSelection was pruned because all segments on that node were PRUNED_EMPTY.
func (r *ReadRuntime) RouteClusterSearch(ctx context.Context, plan *viewpb.QueryPlan, view *viewpb.QueryViewOfShard) bool {
	if r == nil || r.clusterView == nil || plan == nil || plan.GetLegacySearchRequest() == nil {
		return false
	}
	if !r.hasVectorIndex(plan.GetLegacySearchRequest().GetFieldId()) {
		return false
	}
	routed, fallback, pruned := clusterquery.RoutePinnedView(ctx, plan, view, r.clusterView)
	nodeID := paramtable.GetStringNodeID()
	if routed > 0 {
		metrics.StreamingNodeClusterHeadScopes.WithLabelValues(nodeID, "routed").Add(float64(routed))
	}
	if fallback > 0 {
		metrics.StreamingNodeClusterHeadScopes.WithLabelValues(nodeID, "fallback").Add(float64(fallback))
	}
	return pruned
}

func (r *ReadRuntime) Schema() *schemapb.CollectionSchema { return r.schema.collection.Schema() }
