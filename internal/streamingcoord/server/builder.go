package server

import (
	"context"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/service"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

type ServerBuilder struct {
	etcdClient              *clientv3.Client
	metaKV                  kv.MetaKv
	session                 sessionutil.SessionInterface
	mixCoordClient          *syncutil.Future[types.MixCoordClient]
	hasNoRawDataCollections func(context.Context) (bool, error)
}

func NewServerBuilder() *ServerBuilder {
	return &ServerBuilder{}
}

func (b *ServerBuilder) WithETCD(e *clientv3.Client) *ServerBuilder {
	b.etcdClient = e
	return b
}

func (b *ServerBuilder) WithMetaKV(metaKV kv.MetaKv) *ServerBuilder {
	b.metaKV = metaKV
	return b
}

func (b *ServerBuilder) WithMixCoordClient(mixCoordClient *syncutil.Future[types.MixCoordClient]) *ServerBuilder {
	b.mixCoordClient = mixCoordClient
	return b
}

func (b *ServerBuilder) WithSession(session sessionutil.SessionInterface) *ServerBuilder {
	b.session = session
	return b
}

func (b *ServerBuilder) WithNoRawDataCollectionCheck(check func(context.Context) (bool, error)) *ServerBuilder {
	b.hasNoRawDataCollections = check
	return b
}

func (s *ServerBuilder) Build() *Server {
	resource.Init(
		resource.OptETCD(s.etcdClient),
		resource.OptTopologyCatalog(streamingcoord.NewReplicaTopologyCatalog(s.metaKV)),
		resource.OptStreamingCatalog(streamingcoord.NewCataLog(s.metaKV)),
		resource.OptStreamingNodeCatalog(streamingnode.NewCataLog(s.metaKV)),
		resource.OptMixCoordClient(s.mixCoordClient),
		resource.OptSession(s.session),
	)
	return &Server{
		logger:            resource.Resource().Logger().With(mlog.FieldComponent("server")),
		session:           s.session,
		assignmentService: service.NewAssignmentService(s.hasNoRawDataCollections),
		broadcastService:  service.NewBroadcastService(),
	}
}
