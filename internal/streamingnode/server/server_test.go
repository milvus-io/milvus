package server

import (
	"path"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/types"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func TestInitServiceRegistersWALAndQueryServices(t *testing.T) {
	s := &Server{grpcServer: grpc.NewServer()}
	defer s.grpcServer.Stop()
	s.initService()
	services := s.grpcServer.GetServiceInfo()
	for _, name := range []string{
		streamingpb.StreamingNodeHandlerService_ServiceDesc.ServiceName,
		streamingpb.StreamingNodeManagerService_ServiceDesc.ServiceName,
		viewpb.ViewSyncService_ServiceDesc.ServiceName,
		viewpb.ViewQueryService_ServiceDesc.ServiceName,
		viewpb.QueryPlanService_ServiceDesc.ServiceName,
	} {
		require.Contains(t, services, name)
	}
}

func TestServerBuilderWiresChannelViewCatalog(t *testing.T) {
	defer mockey.Mock((*Server).init).Return().Build().UnPatch()
	client, root := kvfactory.GetEtcdAndPath()
	store := etcdkv.NewEtcdKV(client, path.Join(root, t.Name(), uuid.NewString()))
	defer func() { require.NoError(t, store.RemoveWithPrefix(t.Context(), "")) }()
	view := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{
		Vchannel: "p_1v0", CollectionId: 1, ReplicaId: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}, QueryVersion: 1},
		State: viewpb.QueryViewState_QueryViewStateUp,
	}, StreamingNode: &viewpb.QueryViewOfStreamingNode{}}
	writer, err := streamingnode.NewCataLog(store).ClaimRecoveryWriter(t.Context(), "p", 1)
	require.NoError(t, err)
	require.NoError(t, writer.SaveQueryViews(t.Context(), "p", []*viewpb.QueryViewOfShard{view}))
	s := NewServerBuilder().WithETCD(client).WithMetaKV(store).
		WithChunkManager(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))).
		WithMixCoordClient(syncutil.NewFuture[types.MixCoordClient]()).Build()
	defer func() {
		if s.pkindexManager != nil {
			s.pkindexManager.Close()
		}
		if s.pkindexManifestClient != nil {
			s.pkindexManifestClient.Close()
		}
		resource.Release()
	}()
	recovered, err := resource.Resource().StreamingNodeCatalog().ListQueryViews(t.Context(), "p")
	require.NoError(t, err)
	require.Len(t, recovered, 1)
	require.Equal(t, view.Meta.Vchannel, recovered[0].Meta.Vchannel)
	require.Equal(t, view.Meta.State, recovered[0].Meta.State)
}
