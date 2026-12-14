package queryclient

import (
	"context"
	"sync"

	lru "github.com/hashicorp/golang-lru/v2"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type readSchemaKey struct {
	id      int64
	version int32
	updated uint64
}

// A standalone host receives no Proxy DDL invalidations. Resolve names and aliases
// against Coord and cache the immutable read schema by its published identity.
type clusterMetadata struct {
	mix     types.MixCoordClient
	schemas streaming.WALAccesser
	mu      sync.RWMutex
	cache   *lru.Cache[readSchemaKey, *schemautil.SchemaInfo]
}

func newSchemaCache() *lru.Cache[readSchemaKey, *schemautil.SchemaInfo] {
	// New fails only for a non-positive capacity.
	c, _ := lru.New[readSchemaKey, *schemautil.SchemaInfo](1024)
	return c
}

func newClusterMetadata(mix types.MixCoordClient, schemas streaming.WALAccesser) *clusterMetadata {
	return &clusterMetadata{
		mix:     mix,
		schemas: schemas,
		cache:   newSchemaCache(),
	}
}

func (m *clusterMetadata) clear() {
	m.mu.Lock()
	m.cache = newSchemaCache()
	m.mu.Unlock()
}

func (m *clusterMetadata) InvalidateCollection(context.Context, string, string) { m.clear() }

func (m *clusterMetadata) GetCollectionMeta(ctx context.Context, db, name string, id int64) (*CollectionMeta, error) {
	// Capture the cache before any RPC. A refresh racing this attempt replaces
	// the entire map, so an old flight cannot repopulate the new generation.
	m.mu.RLock()
	cache := m.cache
	m.mu.RUnlock()
	col, err := m.mix.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{
		Base:           commonpbutil.NewMsgBase(commonpbutil.WithMsgType(commonpb.MsgType_DescribeCollection)),
		DbName:         db,
		CollectionName: name,
		CollectionID:   id,
	})
	if err := merr.CheckRPCCall(col, err); err != nil {
		if id == 0 {
			err = merr.WrapErrAsInputErrorWhen(err, merr.ErrCollectionNotFound, merr.ErrDatabaseNotFound)
		}
		return nil, err
	}
	isolation, err := common.IsPartitionKeyIsolationKvEnabled(col.GetProperties()...)
	if err != nil {
		return nil, err
	}
	key := readSchemaKey{col.GetCollectionID(), col.GetSchema().GetVersion(), col.GetUpdateTimestamp()}
	schema, ok := cache.Get(key)
	if !ok {
		schema, err = streaming.GetPublishedReadSchema(ctx, m.schemas, col)
		if err != nil {
			return nil, err
		}
		cache.Add(key, schema)
	}

	ttl, _ := common.GetCollectionTTL(schema.GetProperties())
	dbName := col.GetDbName()
	if dbName == "" && id == 0 {
		dbName = db
		if dbName == "" {
			dbName = util.DefaultDBName
		}
	}
	return &CollectionMeta{
		CollectionID:          key.id,
		DBID:                  col.GetDbId(),
		DBName:                dbName,
		Name:                  schema.GetName(),
		Schema:                schema,
		VChannels:             col.GetVirtualChannelNames(),
		ConsistencyLevel:      col.GetConsistencyLevel(),
		PartitionKeyIsolation: isolation,
		QueryMode:             common.GetQueryMode(col.GetProperties()...),
		UpdateTimestamp:       key.updated,
		CollectionTTL:         max(0, ttl),
		Properties:            col.GetProperties(),
	}, nil
}

func (m *clusterMetadata) GetPartitions(ctx context.Context, db, name string) (map[string]int64, error) {
	col, err := m.GetCollectionMeta(ctx, db, name, 0)
	if err != nil {
		return nil, err
	}
	return m.partitionsByID(ctx, col)
}

func (m *clusterMetadata) partitionsByID(ctx context.Context, col *CollectionMeta) (map[string]int64, error) {
	rsp, err := m.mix.ShowPartitions(ctx, &milvuspb.ShowPartitionsRequest{
		Base:         commonpbutil.NewMsgBase(commonpbutil.WithMsgType(commonpb.MsgType_ShowPartitions)),
		DbName:       col.DBName,
		CollectionID: col.CollectionID,
	})
	if err := merr.CheckRPCCall(rsp, err); err != nil {
		return nil, err
	}
	if len(rsp.PartitionIDs) != len(rsp.PartitionNames) || len(rsp.CreatedTimestamps) != len(rsp.PartitionNames) || len(rsp.CreatedUtcTimestamps) != len(rsp.PartitionNames) {
		return nil, merr.WrapErrServiceInternalMsg("misaligned partition metadata for collection %d", col.CollectionID)
	}
	result := make(map[string]int64, len(rsp.PartitionNames))
	for i, name := range rsp.PartitionNames {
		result[name] = rsp.PartitionIDs[i]
	}
	return result, nil
}

func (m *clusterMetadata) GetPartitionsIndex(ctx context.Context, db, name string) ([]string, error) {
	partitions, err := m.GetPartitions(ctx, db, name)
	if err != nil {
		return nil, err
	}
	return partitionIndex(partitions)
}

func (m *clusterMetadata) GetPartitionsByID(ctx context.Context, col *CollectionMeta) (map[string]int64, []string, error) {
	ids, err := m.partitionsByID(ctx, col)
	if err != nil || !col.Schema.IsPartitionKeyCollection() {
		return ids, nil, err
	}
	index, err := partitionIndex(ids)
	return ids, index, err
}

func partitionIndex(partitions map[string]int64) ([]string, error) {
	names, _, err := typeutil.RearrangePartitionsForPartitionKey(partitions)
	if err != nil {
		return nil, merr.Wrap(err, "invalid partition key metadata")
	}
	return names, nil
}
