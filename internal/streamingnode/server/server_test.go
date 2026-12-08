package server

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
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
