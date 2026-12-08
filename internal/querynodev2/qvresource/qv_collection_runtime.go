package qvresource

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

type qvCollectionManager interface {
	Get(collectionID int64) *segments.Collection
	PutOrRef(collectionID int64, schema *schemapb.CollectionSchema, meta *segcorepb.CollectionIndexMeta, loadMeta *querypb.LoadMetaInfo) error
	Ref(collectionID int64, count uint32) bool
	Unref(collectionID int64, count uint32) bool
}

type collectionRuntimeKey struct {
	collectionID    int64
	schemaVersion   int32
	loadInfoVersion uint64
}

type queryViewCollectionRuntimeManager struct {
	meta           qnview.QueryViewLoadMetadataProvider
	schemas        streaming.SchemaClient
	mu             sync.Mutex
	collections    map[collectionRuntimeKey]qvCollectionManager
	newCollections func() qvCollectionManager
}

// NewCollectionRuntimeManager shares collection runtimes across compatible QueryViews.
func NewCollectionRuntimeManager(meta qnview.QueryViewLoadMetadataProvider, schemas streaming.SchemaClient) *queryViewCollectionRuntimeManager {
	return &queryViewCollectionRuntimeManager{
		meta: meta, schemas: schemas,
		collections:    make(map[collectionRuntimeKey]qvCollectionManager),
		newCollections: func() qvCollectionManager { return segments.NewQueryViewCollectionManager() },
	}
}

func (m *queryViewCollectionRuntimeManager) Acquire(ctx context.Context, view *qviews.QueryViewAtQueryNode) (ret qnview.CollectionRuntimeGuard, retryable bool, retErr error) {
	timer := runtimeAcquire.Begin()
	defer timer.EndError(&retErr)
	if view == nil {
		return nil, false, merr.WrapErrServiceInternalMsg("query view is nil")
	}
	pb := view.IntoProto()
	meta := pb.GetMeta()
	collection, err := m.schemas.GetSchemaVersion(ctx, streaming.GetSchemaVersionRequest{
		VChannel: meta.GetVchannel(), Version: meta.GetSchemaVersion(),
	})
	if err != nil {
		return nil, isRetryableCollectionRuntimeError(err), err
	}
	if collection == nil || collection.CollectionSchema == nil {
		return nil, false, merr.WrapErrServiceInternalMsg("collection metadata is incomplete")
	}
	if collection.GetVersion() != meta.GetSchemaVersion() {
		return nil, false, merr.WrapErrServiceInternalMsg("query view requires schema %d, streaming returned %d", meta.GetSchemaVersion(), collection.GetVersion())
	}
	loadInfo, err := m.loadInfo(ctx, meta)
	if err != nil {
		return nil, isRetryableCollectionRuntimeError(err), err
	}
	physicalIndexes := segcore.PhysicalIndexInfos(loadInfo.IndexInfos, collection.CollectionSchema)
	// The parsed native Schema is shared by collection and SchemaVersion; each
	// LoadInfoVersion gets its own immutable index-metadata binding. Per-channel
	// WAL ticks do not identify either resource.
	key := collectionRuntimeKey{meta.GetCollectionId(), meta.GetSchemaVersion(), meta.GetLoadInfoVersion()}
	m.mu.Lock()
	defer m.mu.Unlock()
	collections := m.collections[key]
	if collections == nil {
		indexMeta := segments.ComposeIndexMeta(ctx, physicalIndexes, collection.CollectionSchema)
		collections = m.newCollections()
		if err := collections.PutOrRef(
			meta.GetCollectionId(), collection.CollectionSchema, indexMeta,
			&querypb.LoadMetaInfo{
				LoadType:     querypb.LoadType_LoadCollection,
				CollectionID: meta.GetCollectionId(),
				DbName:       collection.GetDbName(),
			},
		); err != nil {
			return nil, isRetryablePutOrRefError(err), err
		}
		m.collections[key] = collections
	} else {
		collections.Ref(meta.GetCollectionId(), 1)
	}
	localCollection := collections.Get(meta.GetCollectionId())
	var ccollection *segcore.CCollection
	if localCollection != nil {
		localCollection = localCollection.WithLoadScope(loadInfo.PartitionIDs, loadInfoFieldIDs(loadInfo), loadInfoHintIDs(loadInfo))
		ccollection = localCollection.GetCCollection()
	}
	guard := &queryViewCollectionRuntimeGuard{
		manager:       m,
		key:           key,
		collection:    localCollection,
		collectionID:  meta.GetCollectionId(),
		databaseName:  collection.GetDbName(),
		schema:        collection.CollectionSchema,
		schemaVersion: int64(meta.GetSchemaVersion()),
		ccollection:   ccollection,
		indexes:       physicalIndexes,
	}
	guard.refs.Store(1)
	return guard, false, nil
}

func isRetryablePutOrRefError(err error) bool {
	return isRetryableCollectionRuntimeError(err) &&
		(errors.Is(err, merr.ErrServiceUnavailable) || errors.Is(err, merr.ErrServiceNotReady))
}

func isRetryableCollectionRuntimeError(err error) bool {
	if err == nil || merr.GetErrorType(err) == merr.InputError {
		return false
	}
	return !status.AsStreamingError(err).IsUnrecoverable() &&
		!errors.Is(err, merr.ErrCollectionNotFound) &&
		!errors.Is(err, merr.ErrDatabaseNotFound) &&
		!errors.Is(err, merr.ErrPartitionNotFound) &&
		!errors.Is(err, merr.ErrSegmentNotFound) &&
		!errors.Is(err, merr.ErrIndexNotFound)
}

func (m *queryViewCollectionRuntimeManager) loadInfo(ctx context.Context, meta *viewpb.QueryViewMeta) (ret qnview.QueryViewLoadInfo, retErr error) {
	timer := runtimeMetadata.Begin()
	defer timer.EndError(&retErr)
	info, err := m.meta.GetQueryViewLoadInfo(ctx, meta.GetCollectionId(), qnview.QueryViewLoadInfoVersionFromProto(meta.GetLoadInfoVersion()))
	if err != nil {
		return qnview.QueryViewLoadInfo{}, err
	}
	if info.CollectionID != meta.GetCollectionId() || uint64(info.Version) != meta.GetLoadInfoVersion() {
		return qnview.QueryViewLoadInfo{}, merr.WrapErrServiceNotReadyMsg("requested load snapshot (%d, %d), received (%d, %d)", meta.GetCollectionId(), meta.GetLoadInfoVersion(), info.CollectionID, info.Version)
	}

	return info, nil
}

type queryViewCollectionRuntimeGuard struct {
	refs          atomic.Int64
	manager       *queryViewCollectionRuntimeManager
	key           collectionRuntimeKey
	collection    *segments.Collection
	collectionID  int64
	databaseName  string
	schema        *schemapb.CollectionSchema
	schemaVersion int64
	ccollection   *segcore.CCollection
	indexes       []*indexpb.IndexInfo
}

func (g *queryViewCollectionRuntimeGuard) CollectionID() int64 {
	return g.collectionID
}

func (g *queryViewCollectionRuntimeGuard) DatabaseName() string {
	return g.databaseName
}

func (g *queryViewCollectionRuntimeGuard) Schema() *schemapb.CollectionSchema {
	return g.schema
}

func (g *queryViewCollectionRuntimeGuard) SchemaVersion() int64 {
	return g.schemaVersion
}

func (g *queryViewCollectionRuntimeGuard) CCollection() *segcore.CCollection {
	return g.ccollection
}

func (g *queryViewCollectionRuntimeGuard) Collection() *segments.Collection {
	return g.collection
}

func (g *queryViewCollectionRuntimeGuard) Retain() {
	g.refs.Add(1)
}

func (g *queryViewCollectionRuntimeGuard) Release() {
	if g.refs.Add(-1) == 0 {
		g.manager.release(g.key)
	}
}

func (m *queryViewCollectionRuntimeManager) release(key collectionRuntimeKey) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.releaseLocked(key)
}

func (m *queryViewCollectionRuntimeManager) releaseLocked(key collectionRuntimeKey) {
	if m.collections[key].Unref(key.collectionID, 1) {
		delete(m.collections, key)
	}
}

func loadInfoFieldIDs(info qnview.QueryViewLoadInfo) []int64 {
	fields := make([]int64, 0, len(info.RequiredFields))
	for _, field := range info.RequiredFields {
		fields = append(fields, field.GetFieldId())
	}
	return fields
}

func loadInfoHintIDs(info qnview.QueryViewLoadInfo) []int64 {
	fields := make([]int64, 0, len(info.LoadFields))
	for _, field := range info.LoadFields {
		fields = append(fields, field.GetFieldId())
	}
	return fields
}

func (g *queryViewCollectionRuntimeGuard) IndexInfos() []*indexpb.IndexInfo { return g.indexes }

var (
	runtimeAcquire  = stage.New("queryNode", "prepare", "collection_runtime")
	runtimeMetadata = stage.New("queryNode", "prepare", "collection_metadata")
)
