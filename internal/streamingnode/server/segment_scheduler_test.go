package server

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/walmanager"
	"github.com/milvus-io/milvus/internal/views/segmentscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
)

type schedulerTestWALManager struct{ walmanager.Manager }

func (*schedulerTestWALManager) Close() { panic("patched by Mockey") }

func TestSegmentSchedulerClosesBeforeWAL(t *testing.T) {
	grpcServer := grpc.NewServer()
	defer grpcServer.Stop()
	s := &Server{walManager: &schedulerTestWALManager{}}
	s.registerGRPCService(grpcServer)
	require.Contains(t, grpcServer.GetServiceInfo(), "milvus.proto.view.ViewQueryService")
	defer s.segmentScheduler.Close()

	// At the point where the WAL drops its resources, even a new Query must
	// see the scheduler's shutdown cause before it can touch a segment.
	closeWAL := mockey.Mock((*schedulerTestWALManager).Close).To(func(*schedulerTestWALManager) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := s.segmentScheduler.BeginSQ(ctx, segmentscheduler.SQInput[segmentscheduler.SQMeta]{Payload: segmentscheduler.SQMeta{Operation: "query"}})
		var cause *viewerror.ViewError
		require.ErrorAs(t, err, &cause)
		require.True(t, cause.IsOnShutdown())
	}).Build()
	defer closeWAL.UnPatch()
	release := mockey.Mock(resource.Release).Return().Build()
	defer release.UnPatch()
	s.Stop()
	require.Equal(t, 1, closeWAL.Times())
}
