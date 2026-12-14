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

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	serviceinterceptor "github.com/milvus-io/milvus/internal/util/streamingutil/service/interceptor"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/sqscheduler/schedulertest"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	sharedviewquery "github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Each plan changes the pinned version, its segment selection and the MVCC.
type retryPlanFixture struct {
	queryclient.QueryPlanClient
	queryclient.MetadataProvider
	meta  *queryclient.CollectionMeta
	calls atomic.Int64
}

func (p *retryPlanFixture) GetCollectionMeta(context.Context, string, string, int64) (*queryclient.CollectionMeta, error) {
	return p.meta, nil
}
func (*retryPlanFixture) AllocOne(context.Context) (uint64, error) { return 100, nil }
func (*retryPlanFixture) GetQueryViewLoadInfo(context.Context, *querypb.GetQueryViewLoadInfoRequest, ...grpc.CallOption) (*querypb.GetQueryViewLoadInfoResponse, error) {
	return &querypb.GetQueryViewLoadInfoResponse{Status: merr.Success()}, nil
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
	schema, err := schemautil.NewSchemaInfo(schedulertest.VectorSchema())
	require.NoError(t, err)
	plans := &retryPlanFixture{meta: &queryclient.CollectionMeta{CollectionID: 1, Name: "batch", Schema: schema, VChannels: []string{"p_1v0"}}}
	cfg := queryclient.CurrentRuntimeConfig()
	cfg.EnableReduceStream = false
	client, err := queryclient.NewViewQueryClient(queryclient.Config{MaxRetries: 2, RuntimeConfig: func() queryclient.RuntimeConfig { return cfg }}, queryclient.Dependencies{
		Metadata: plans, TimestampAllocator: plans, LoadInfoClient: plans, QueryPlanClient: plans, QueryServiceClient: retrySearchRPC{rpc: viewpb.NewViewQueryServiceClient(conn)},
	})
	require.NoError(t, err)
	defer client.Close()
	req := &queryclient.SearchRequest{Req: &milvuspb.SearchRequest{
		CollectionName: "batch", Nq: 1, DslType: commonpb.DslType_BoolExprV1,
		SearchParams: []*commonpb.KeyValuePair{{Key: "anns_field", Value: "vec"}, {Key: "metric_type", Value: "L2"}, {Key: "topk", Value: "1"}, {Key: "params", Value: "{}"}},
		SearchInput:  &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: schedulertest.FloatANN(t, 1).GetPlaceholderGroup()},
	}}
	var origin func(context.Context, *segments.SearchRequest, []segments.Segment) ([]*segments.SearchResult, error)
	ids := make(chan int64, 4)
	business := merr.SegcoreError(2042, "invalid ef")
	scan := mockey.Mock(segments.SearchSelectedSegments).Origin(&origin).To(func(ctx context.Context, req *segments.SearchRequest, selected []segments.Segment) ([]*segments.SearchResult, error) {
		// The caller may build the one-segment slice on its stack. Own the
		// backing array before calling the original through mockey reflection.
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

	result, err := client.Search(ctx, req)
	require.NoError(t, err)
	require.EqualValues(t, 2, plans.calls.Load())
	require.NoError(t, merr.Error(result.Results.GetStatus()))
	require.Len(t, result.Meta.Plans, 1)
	require.EqualValues(t, 2, result.Meta.Plans[0].Version.QueryVersion)
	require.EqualValues(t, 3, result.Meta.Plans[0].Mvcc.TransformingTimetick)
	require.Equal(t, map[string]uint64{"p_1v0": 3}, result.Meta.ChannelSnapshots)
	require.Equal(t, []int64{2}, result.Results.GetResults().GetIds().GetIntId().GetData())
	require.Equal(t, []int64{1, 2, 2}, []int64{receive(t, ids), receive(t, ids), receive(t, ids)})

	_, err = client.Search(ctx, req)
	require.Error(t, err)
	require.EqualValues(t, 3, plans.calls.Load())
	require.Equal(t, merr.Code(business), merr.Code(err))
	require.Equal(t, merr.GetErrorType(business), merr.GetErrorType(err))
	require.Equal(t, merr.IsRetryableErr(business), merr.IsRetryableErr(err))
}
