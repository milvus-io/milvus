package resource

import (
	"reflect"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storage"
	clientmanager "github.com/milvus-io/milvus/internal/streamingnode/client/manager"
	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/stats"
	tinspector "github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/inspector"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchantempstore"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/idalloc"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var r *resourceImpl // singleton resource instance

// optResourceInit is the option to initialize the resource.
type optResourceInit func(r *resourceImpl)

// OptETCD provides the etcd client to the resource.
func OptETCD(etcd *clientv3.Client) optResourceInit {
	return func(r *resourceImpl) {
		r.etcdClient = etcd
	}
}

// OptChunkManager provides the chunk manager to the resource.
func OptChunkManager(chunkManager storage.ChunkManager) optResourceInit {
	return func(r *resourceImpl) {
		r.chunkManager = chunkManager
	}
}

// OptPKIndexManager provides the primary key index manager to the resource.
func OptPKIndexManager(m *snpkindex.Manager) optResourceInit {
	return func(r *resourceImpl) {
		r.pkindexManager = m
	}
}

// OptRootCoordClient provides the root coordinator client to the resource.
func OptMixCoordClient(mixCoordClient *syncutil.Future[types.MixCoordClient]) optResourceInit {
	return func(r *resourceImpl) {
		r.mixCoordClient = mixCoordClient
		r.timestampAllocator = idalloc.NewTSOAllocator(r.mixCoordClient)
		r.idAllocator = idalloc.NewIDAllocator(r.mixCoordClient)
		r.vchannelTempStorage = vchantempstore.NewVChannelTempStorage(r.mixCoordClient)
	}
}

func (r *resourceImpl) ReplicaClient() *clientmanager.WALReplicaClient { return r.replicaClient }
func OptReplicaClient(etcd *clientv3.Client) optResourceInit {
	return func(r *resourceImpl) { r.replicaClient = clientmanager.NewWALReplicaClient(etcd) }
}

// OptStreamingNodeCatalog provides the streaming node catalog to the resource.
func OptStreamingNodeCatalog(catalog metastore.StreamingNodeCataLog) optResourceInit {
	return func(r *resourceImpl) {
		r.streamingNodeCatalog = catalog
	}
}

// Apply initializes the singleton of resources.
// Should be call when streaming node startup.
func Apply(opts ...optResourceInit) {
	for _, opt := range opts {
		opt(r)
	}
}

// Done finish all initialization of resources.
func Init(opts ...optResourceInit) {
	newR := &resourceImpl{}
	for _, opt := range opts {
		opt(newR)
	}

	newR.logger = mlog.With(mlog.FieldModule(typeutil.StreamingNodeRole))
	newR.segmentStatsManager = stats.NewStatsManager()
	newR.timeTickInspector = tinspector.NewTimeTickSyncInspector()
	assertNotNil(newR.ChunkManager())
	assertNotNil(newR.TSOAllocator())
	assertNotNil(newR.MixCoordClient())
	assertNotNil(newR.StreamingNodeCatalog())
	assertNotNil(newR.SegmentStatsManager())
	assertNotNil(newR.TimeTickInspector())
	r = newR
}

// Release releases the singleton of resources.
func Release() {
	if r.replicaClient != nil {
		r.replicaClient.Close()
	}
	r.timeTickInspector.Close()
}

// Resource access the underlying singleton of resources.
func Resource() *resourceImpl {
	return r
}

// resourceImpl is a basic resource dependency for streamingnode server.
// All utility on it is concurrent-safe and singleton.
type resourceImpl struct {
	replicaClient        *clientmanager.WALReplicaClient
	logger               *mlog.Logger
	timestampAllocator   idalloc.Allocator
	idAllocator          idalloc.Allocator
	etcdClient           *clientv3.Client
	metaKV               kv.MetaKv
	chunkManager         storage.ChunkManager
	mixCoordClient       *syncutil.Future[types.MixCoordClient]
	streamingNodeCatalog metastore.StreamingNodeCataLog
	segmentStatsManager  *stats.StatsManager
	timeTickInspector    tinspector.TimeTickSyncInspector
	vchannelTempStorage  *vchantempstore.VChannelTempStorage
	pkindexManager       *snpkindex.Manager
}

// TSOAllocator returns the timestamp allocator to allocate timestamp.
func (r *resourceImpl) TSOAllocator() idalloc.Allocator {
	return r.timestampAllocator
}

// IDAllocator returns the id allocator to allocate id.
func (r *resourceImpl) IDAllocator() idalloc.Allocator {
	return r.idAllocator
}

// ETCD returns the etcd client.
func (r *resourceImpl) ETCD() *clientv3.Client {
	return r.etcdClient
}

// ChunkManager returns the chunk manager.
func (r *resourceImpl) ChunkManager() storage.ChunkManager {
	return r.chunkManager
}

// PKIndexManager returns the primary key index manager, nil when it is not set.
func (r *resourceImpl) PKIndexManager() *snpkindex.Manager {
	return r.pkindexManager
}

// RootCoordClient returns the root coordinator client.
func (r *resourceImpl) MixCoordClient() *syncutil.Future[types.MixCoordClient] {
	return r.mixCoordClient
}

// StreamingNodeCataLog returns the streaming node catalog.
func (r *resourceImpl) StreamingNodeCatalog() metastore.StreamingNodeCataLog {
	return r.streamingNodeCatalog
}

func (r *resourceImpl) SegmentStatsManager() *stats.StatsManager {
	return r.segmentStatsManager
}

func (r *resourceImpl) TimeTickInspector() tinspector.TimeTickSyncInspector {
	return r.timeTickInspector
}

// VChannelTempStorage returns the vchannel temp storage.
func (r *resourceImpl) VChannelTempStorage() *vchantempstore.VChannelTempStorage {
	return r.vchannelTempStorage
}

func (r *resourceImpl) Logger() *mlog.Logger {
	return r.logger
}

// assertNotNil panics if the resource is nil.
func assertNotNil(v interface{}) {
	iv := reflect.ValueOf(v)
	if !iv.IsValid() {
		panic("nil resource")
	}
	switch iv.Kind() {
	case reflect.Ptr, reflect.Slice, reflect.Map, reflect.Func, reflect.Interface:
		if iv.IsNil() {
			panic("nil resource")
		}
	}
}

// OptMetaKV supplies the configured cluster metadata store used by split admission.
func OptMetaKV(store kv.MetaKv) optResourceInit { return func(r *resourceImpl) { r.metaKV = store } }
func (r *resourceImpl) MetaKV() kv.MetaKv       { return r.metaKV }
