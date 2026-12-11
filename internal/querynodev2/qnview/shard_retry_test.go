//go:build test && dynamic

package qnview_test

import (
	"context"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	serviceinterceptor "github.com/milvus-io/milvus/internal/util/streamingutil/service/interceptor"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/sqscheduler/schedulertest"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	sharedviewquery "github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Each plan changes the pinned version, its segment selection and the MVCC.
type retryPlanFixture struct {
	queryclient.QueryPlanClient
	calls atomic.Int64
}

func (*retryPlanFixture) ResolveVChannels(context.Context, int64) ([]string, error) {
	return []string{"p_1v0"}, nil
}

type fixedSubscription struct{ qviews.ReplicaSnapshot }

func (f fixedSubscription) Snapshot() qviews.ReplicaSnapshot { return f.ReplicaSnapshot }
func (fixedSubscription) Close() error                       { return nil }

func (*retryPlanFixture) SubscribeReplicas(_ string, handler wal.ReplicaWatchHandler) (wal.ReplicaWatchSubscription, error) {
	sub := fixedSubscription{qviews.ReplicaSnapshot{Valid: true, Replicas: []qviews.Replica{{ReplicaID: 1}}}}
	handler(sub.Snapshot())
	return sub, nil
}

func (p *retryPlanFixture) GetQueryPlan(_ context.Context, shard qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
	version := p.calls.Add(1)
	return &viewpb.GetQueryPlanResponse{Plan: &viewpb.QueryPlan{
		ShardId: shard.IntoProto(), Version: qviews.QueryViewVersion{QueryVersion: version}.IntoProto(),
		Mvcc:      &viewpb.QueryPlanMVCC{GrowingTimetick: uint64(version + 1), TransformingTimetick: uint64(version + 1)},
		Request:   &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: req.GetLegacySearchRequest()},
		WorkNodes: []*viewpb.QueryPlanWorkNode{{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 705}}}},
	}}, nil
}

type retryScopeProvider struct{ handles []qnview.SealedSegmentHandle }

func (p retryScopeProvider) OpenScope(_ context.Context, scope sharedviewquery.ReadScope) (*sharedviewquery.OpenedReadScope, error) {
	handles := p.handles
	if scope.Version.QueryVersion > 1 {
		handles = handles[1:]
	}
	return &sharedviewquery.OpenedReadScope{Release: func() {}, Pin: func(context.Context, *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error) {
		return pinnedSealedReads(append([]qnview.SealedSegmentHandle(nil), handles...), scope.MVCC.GetTransformingTimetick(), true), nil
	}}, nil
}

type retrySearchRPC struct {
	queryclient.ViewQueryServiceClient
	rpc viewpb.ViewQueryServiceClient
}

func (r retrySearchRPC) SearchOnView(ctx context.Context, _ qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	return r.rpc.SearchOnView(ctx, req)
}

func testScheduledShardRetry(t *testing.T, scheduler *sqscheduler.SQScheduler, handles []qnview.SealedSegmentHandle) {
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer(grpc.UnaryInterceptor(serviceinterceptor.NewServiceUnaryServerInterceptor()))
	viewpb.RegisterViewQueryServiceServer(server, sharedviewquery.NewFramework(retryScopeProvider{handles}, optimizer.NewNoopLocalOptimizer(), scheduler))
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	conn, err := grpc.NewClient("passthrough:///querynode",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithUnaryInterceptor(serviceinterceptor.NewServiceUnaryClientInterceptor(typeutil.QueryNodeRole)))
	require.NoError(t, err)
	defer conn.Close()
	plans := new(retryPlanFixture)
	client := queryclient.NewLegacyViewQueryClient(queryclient.ViewQueryClientConfig{MaxRetries: 2}, plans, retrySearchRPC{rpc: viewpb.NewViewQueryServiceClient(conn)}, plans)
	defer client.Close()
	var origin func(context.Context, *segments.SearchRequest, []segments.Segment) ([]*segments.SearchResult, error)
	ids := make(chan int64, 4)
	business := merr.SegcoreError(2042, "invalid ef")
	scan := mockey.Mock(segments.SearchSelectedSegments).Origin(&origin).To(func(ctx context.Context, req *segments.SearchRequest, selected []segments.Segment) ([]*segments.SearchResult, error) {
		// Mockey calls through reflection, which can grow the caller stack.
		// Own the selection across blocking and Origin calls.
		selected = slices.Clone(selected)
		id := selected[0].ID()
		ids <- id
		switch plans.calls.Load() {
		case 1:
			if id == 2 {
				return nil, viewerror.NewViewInvalidated("retired after segment 1 completed")
			}
		case 3:
			return nil, business
		}
		return origin(ctx, req, selected)
	}).Build()
	defer scan.UnPatch()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req := &queryclient.LegacySearchRequest{Req: schedulertest.FloatANN(t, 1)}
	result, err := client.Legacy().Search(ctx, req)
	require.NoError(t, err)
	require.EqualValues(t, 2, plans.calls.Load())
	require.Len(t, result.Results, 1)
	require.Len(t, result.Plans, 1)
	require.EqualValues(t, 2, result.Plans[0].Version.QueryVersion)
	require.EqualValues(t, 3, result.Plans[0].Mvcc.TransformingTimetick)
	require.Equal(t, map[string]uint64{"p_1v0": 3}, result.Results[0].GetChannelsMvcc())
	rows, err := segments.DecodeSearchResults(ctx, result.Results)
	require.NoError(t, err)
	require.Equal(t, []int64{2}, rows[0].GetIds().GetIntId().GetData())
	require.Equal(t, []int64{1, 2, 2}, []int64{receive(t, ids), receive(t, ids), receive(t, ids)})

	_, err = client.Legacy().Search(ctx, req)
	require.Error(t, err)
	require.EqualValues(t, 3, plans.calls.Load())
	require.Equal(t, merr.Code(business), merr.Code(err))
	require.Equal(t, merr.GetErrorType(business), merr.GetErrorType(err))
	require.Equal(t, merr.IsRetryableErr(business), merr.IsRetryableErr(err))
}
