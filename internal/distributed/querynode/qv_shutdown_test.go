package grpcquerynode

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	qn "github.com/milvus-io/milvus/internal/querynodev2"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/util"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler/schedulertest"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func dialViewServer(t *testing.T, server *grpc.Server) *grpc.ClientConn {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///queryview", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestQueryViewShutdownClosesSyncStream(t *testing.T) {
	server := grpc.NewServer()
	h := qnview.NewQNQueryViewHandler(noopQNSegmentManager{})
	registerQueryViewSyncHandler(server, h)
	conn := dialViewServer(t, server)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stream, err := viewpb.NewViewSyncServiceClient(conn).SyncQueryView(ctx)
	require.NoError(t, err)
	require.NoError(t, h.Close(ctx))
	response, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, response.GetClose())
	require.NoError(t, stream.CloseSend())
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
	done := make(chan struct{})
	go func() { server.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("ViewSync blocked gRPC graceful shutdown")
	}
}

type migrationReadSegment struct {
	read       segments.Segment
	collection *segments.Collection
	qnview.TransformSegment
}

func (migrationReadSegment) VChannel() string                   { return "v1" }
func (s migrationReadSegment) QuerySegment() segments.Segment   { return s.read }
func (s migrationReadSegment) Collection() *segments.Collection { return s.collection }

type migrationReadHandle struct {
	qnview.SealedSegmentHandle
	segment migrationReadSegment
}

func (migrationReadHandle) ID() int64                          { return 10 }
func (h migrationReadHandle) Segment() qnview.TransformSegment { return h.segment }
func (migrationReadHandle) Release()                           {}

type migrationSegmentManager struct {
	noopQNSegmentManager
	handle   migrationReadHandle
	acquired chan qnview.AcquireSegments
}

func (m migrationSegmentManager) Acquire(req qnview.AcquireSegments) { m.acquired <- req }

func (migrationSegmentManager) Release(req qnview.ReleaseSegments) { go req.OnDropped() }

func (m migrationSegmentManager) AcquireSealedSegmentHandles(context.Context, qviews.QueryViewKey, *viewpb.QueryViewOfQueryNode, uint64) ([]qnview.SealedSegmentHandle, error) {
	return []qnview.SealedSegmentHandle{m.handle}, nil
}

func TestReadyViewReadsDuringQueryNodeStop(t *testing.T) {
	mockey.PatchConvey("serve a Ready view until Coord withdraws it", t, func() {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		server, err := NewServer(ctx, nil)
		require.NoError(t, err)
		server.grpcServer = grpc.NewServer()

		acquired := make(chan qnview.AcquireSegments, 2)
		initcore.InitExecExpressionFunctionFactory()
		require.NoError(t, initcore.InitLocalChunkManager(t.TempDir()))
		require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
		require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))
		schema := schedulertest.VectorSchema()
		index := &segcorepb.CollectionIndexMeta{MaxIndexRowCount: 1000, IndexMetas: []*segcorepb.FieldIndexMeta{{CollectionID: 1, FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: "index_type", Value: "FLAT"}, {Key: "metric_type", Value: "L2"}}}}}
		collection, err := segments.NewCollection(1, schema, index, nil)
		require.NoError(t, err)
		defer segments.DeleteCollection(collection)
		native, err := collection.CreateCSegment(t.Context(), &segcore.CreateCSegmentRequest{SegmentID: 10, SegmentType: segcore.SegmentTypeGrowing})
		require.NoError(t, err)
		defer native.Release()
		segment := segments.NewGrowingSegmentForViewQuery(segments.ViewQueryGrowingSegmentInfo{VChannel: "v1", CollectionID: 1}, native)
		handle := migrationReadHandle{segment: migrationReadSegment{collection: collection, read: segment}}
		h := qnview.NewQNQueryViewHandler(migrationSegmentManager{handle: handle, acquired: acquired})
		mockey.Mock(qnview.NewQNQueryViewHandler).Return(h).Build()
		mockey.Mock((*sessionutil.Session).GoingStop).Return(nil).Build()
		mockey.Mock(util.MustSelectWALName).Return(message.WALNamePulsar).Build()
		mockey.Mock((*qn.QueryNode).CloseSegcore).Return().Build()

		server.registerQueryViewServers()
		client := viewpb.NewViewQueryServiceClient(dialViewServer(t, server.grpcServer))
		qnView := &viewpb.QueryViewOfQueryNode{NodeId: 1, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 1, SegmentIds: []int64{10}}}}
		apply := func(version int64, state qviews.QueryViewState, report func(qviews.QueryViewAtWorkNode)) {
			meta := &viewpb.QueryViewMeta{Vchannel: "v1", Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}, QueryVersion: version}, State: viewpb.QueryViewState(state)}
			h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtQueryNode(meta, qnView), OnReport: report}})
		}
		ignoreReport := func(qviews.QueryViewAtWorkNode) {}
		apply(1, qviews.QueryViewStatePreparing, ignoreReport)
		var ready qnview.AcquireSegments
		select {
		case ready = <-acquired:
		case <-ctx.Done():
			t.Fatal("View did not start preparing")
		}
		ready.OnReady(map[int64][]int64{1: {10}})

		// Stop retires Preparing views before it waits for Coord to withdraw Ready ones.
		migrating := make(chan struct{})
		apply(2, qviews.QueryViewStatePreparing, func(view qviews.QueryViewAtWorkNode) {
			if view.State() == qviews.QueryViewStateUnrecoverable {
				close(migrating)
			}
		})
		stopped := make(chan error, 1)
		go func() { stopped <- server.Stop() }()
		defer func() {
			apply(1, qviews.QueryViewStateDropped, ignoreReport)
			apply(2, qviews.QueryViewStateDropped, ignoreReport)
			select {
			case err := <-stopped:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Error("QueryNode did not stop after View withdrawal")
			}
		}()
		select {
		case <-migrating:
		case <-ctx.Done():
			t.Fatal("QueryNode did not enter View migration")
		}
		shard, version := ready.Key.ShardID.IntoProto(), ready.Key.QueryViewVersion.IntoProto()
		mvcc := &viewpb.QueryPlanMVCC{TransformingTimetick: 1}
		t.Run("Search", func(t *testing.T) {
			_, err := client.SearchOnView(ctx, &viewpb.SearchOnViewRequest{ShardId: shard, Version: version, Mvcc: mvcc, LegacyReq: schedulertest.FloatANN(t, 1)})
			require.NoError(t, err)
		})
		t.Run("Query", func(t *testing.T) {
			helper, err := typeutil.CreateSchemaHelper(schema)
			require.NoError(t, err)
			plan, err := planparserv2.CreateRetrievePlan(helper, "id > 0", nil)
			require.NoError(t, err)
			plan.OutputFieldIds = []int64{100, common.TimeStampField}
			expr, err := proto.Marshal(plan)
			require.NoError(t, err)
			_, err = client.QueryOnView(ctx, &viewpb.QueryOnViewRequest{ShardId: shard, Version: version, Mvcc: mvcc, LegacyReq: &internalpb.RetrieveRequest{CollectionID: 1, SerializedExprPlan: expr, OutputFieldsId: plan.OutputFieldIds, Limit: 2}})
			require.NoError(t, err)
		})
	})
}
