//go:build test && dynamic

package qnview_test

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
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
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Each plan changes the pinned version, its segment selection and the MVCC.
type retryPlanFixture struct {
	queryclient.QueryPlanClient
	collection queryclient.CollectionMetadata
	calls      atomic.Int64
}

func (p *retryPlanFixture) ResolveCollection(context.Context, string, string) (*queryclient.CollectionMetadata, error) {
	return &p.collection, nil
}

func (*retryPlanFixture) InvalidateCollection(context.Context, string, string) {
	panic("shard retry must not refresh the collection")
}

func (p *retryPlanFixture) ResolveVChannels(context.Context, int64) ([]string, error) {
	return p.collection.VChannels, nil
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
	return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: &viewpb.QueryPlan{
		ShardId: shard.IntoProto(), Version: qviews.QueryViewVersion{QueryVersion: version}.IntoProto(),
		Mvcc:      &viewpb.QueryPlanMVCC{GrowingTimetick: uint64(version + 1), TransformingTimetick: uint64(version + 1)},
		Request:   &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: req.GetLegacySearchRequest()},
		WorkNodes: []*viewpb.QueryPlanWorkNode{{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 705}}}},
	}}}, nil
}

type retryScopeProvider struct {
	handles []qnview.SealedSegmentHandle
	before  func(physicalScan) error
}

func (p retryScopeProvider) OpenScope(_ context.Context, scope sharedviewquery.ReadScope) (*sharedviewquery.OpenedReadScope, error) {
	handles := p.handles
	if scope.Version.QueryVersion > 1 {
		handles = handles[1:]
	}
	return &sharedviewquery.OpenedReadScope{Release: func() {}, Pin: func(context.Context, *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error) {
		reads := pinnedSealedReads(append([]qnview.SealedSegmentHandle(nil), handles...), scope.MVCC.GetTransformingTimetick(), true)
		observeScans(reads, p.before)
		return reads, nil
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
	// Exercise the unary RPC that sees the partial segment failure.
	stream := &paramtable.Get().ProxyCfg.EnableReduceStream
	old := stream.SwapTempValue("false")
	defer stream.SwapTempValue(old)
	schema, err := schemautil.NewSchemaInfo(schedulertest.VectorSchema())
	require.NoError(t, err)
	plans := &retryPlanFixture{collection: queryclient.CollectionMetadata{
		CollectionID: 1, CollectionName: schema.GetName(), Schema: schema, VChannels: []string{"p_1v0"},
	}}
	ids := make(chan int64, 4)
	business := merr.SegcoreError(2042, "invalid ef")
	before := func(scan physicalScan) error {
		ids <- scan.segment
		switch plans.calls.Load() {
		case 1:
			if scan.segment == 2 {
				return viewerror.NewViewInvalidated("retired after segment 1 completed")
			}
		case 3:
			return business
		}
		return nil
	}
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer(grpc.UnaryInterceptor(serviceinterceptor.NewServiceUnaryServerInterceptor()))
	viewpb.RegisterViewQueryServiceServer(server, sharedviewquery.NewFramework(retryScopeProvider{handles: handles, before: before}, optimizer.NewNoopLocalOptimizer(), scheduler))
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	conn, err := grpc.NewClient("passthrough:///querynode",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithUnaryInterceptor(serviceinterceptor.NewServiceUnaryClientInterceptor(typeutil.QueryNodeRole)))
	require.NoError(t, err)
	defer conn.Close()
	client := queryclient.NewViewQueryClient(queryclient.ViewQueryClientConfig{MetadataProvider: plans, MaxRetries: 2},
		plans, retrySearchRPC{rpc: viewpb.NewViewQueryServiceClient(conn)}, plans)
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req := &queryclient.SearchRequest{
		ReadRequest: queryclient.ReadRequest{CollectionName: schema.GetName(), CollectionID: 1},
		SubSearchRequest: queryclient.SubSearchRequest{
			AnnsField: "vec", PlaceholderGroup: schedulertest.FloatANN(t, 1).PlaceholderGroup,
			MetricType: "L2", NQ: 1, TopK: 1, Params: []byte("{}"), RoundDecimal: -1,
		},
	}
	result, err := client.Search(ctx, req)
	require.NoError(t, err)
	require.EqualValues(t, 2, plans.calls.Load())
	require.Equal(t, []int64{1}, result.Result.GetResults().GetTopks())
	require.Len(t, result.Plans, 1)
	require.EqualValues(t, 2, result.Plans[0].Version.QueryVersion)
	require.EqualValues(t, 3, result.Plans[0].Mvcc.TransformingTimetick)
	require.Equal(t, map[string]uint64{"p_1v0": 3}, result.ChannelSnapshots)
	require.Equal(t, []int64{2}, result.Result.GetResults().GetIds().GetIntId().GetData())
	require.Equal(t, []int64{1, 2, 2}, []int64{receive(t, ids), receive(t, ids), receive(t, ids)})
	require.Empty(t, ids)

	_, err = client.Search(ctx, req)
	require.Error(t, err)
	require.EqualValues(t, 3, plans.calls.Load())
	require.EqualValues(t, 2, receive(t, ids))
	require.Empty(t, ids)
	require.Equal(t, merr.Code(business), merr.Code(err))
	require.Equal(t, merr.GetErrorType(business), merr.GetErrorType(err))
	require.Equal(t, merr.IsRetryableErr(business), merr.IsRetryableErr(err))
}
