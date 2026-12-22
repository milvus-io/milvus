package grpcquerynode

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	grpcstatus "google.golang.org/grpc/status"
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
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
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

func TestQueryNodeViewSyncLegacyCoordTakeover(t *testing.T) {
	var (
		mu            sync.Mutex
		liveEpoch     uint64 = 10
		supportsEpoch        = true
		hasOwner             = true
	)
	resolver := func(context.Context) (uint64, bool, bool, error) {
		mu.Lock()
		defer mu.Unlock()
		return liveEpoch, supportsEpoch, hasOwner, nil
	}

	server := grpc.NewServer()
	h := qnview.NewQNQueryViewHandler(noopQNSegmentManager{})
	registerQueryViewSyncHandler(server, h, resolver)
	conn := dialViewServer(t, server)
	client := viewpb.NewViewSyncServiceClient(conn)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// 1. Upgraded Coord A (epoch=10, seq=1) connects and cleanly closes.
	streamA, err := client.SyncQueryView(handler.EncodeQueryViewSyncStreamToOutgoingContext(ctx, 10, 1))
	require.NoError(t, err)
	require.NoError(t, streamA.Send(&viewpb.SyncRequest{Request: &viewpb.SyncRequest_Close{Close: &viewpb.SyncCloseRequest{}}}))
	respA, err := streamA.Recv()
	require.NoError(t, err)
	require.NotNil(t, respA.GetClose())
	require.NoError(t, streamA.CloseSend())
	_, err = streamA.Recv()
	require.ErrorIs(t, err, io.EOF)

	// 2. Legacy Coord B takes over (liveEpoch=20, supportsEpoch=false, hasOwner=true) untagged -> connects and syncs!
	mu.Lock()
	liveEpoch, supportsEpoch, hasOwner = 20, false, true
	mu.Unlock()
	streamB, err := client.SyncQueryView(ctx)
	require.NoError(t, err)
	require.NoError(t, streamB.Send(&viewpb.SyncRequest{Request: &viewpb.SyncRequest_Close{Close: &viewpb.SyncCloseRequest{}}}))
	respB, err := streamB.Recv()
	require.NoError(t, err)
	require.NotNil(t, respB.GetClose())
	require.NoError(t, streamB.CloseSend())
	_, err = streamB.Recv()
	require.ErrorIs(t, err, io.EOF)

	// 3. Stale upgraded Coord A (epoch=10, seq=99) is rejected with Aborted.
	staleA, err := client.SyncQueryView(handler.EncodeQueryViewSyncStreamToOutgoingContext(ctx, 10, 99))
	require.NoError(t, err)
	_, err = staleA.Recv()
	require.Equal(t, codes.Aborted, grpcstatus.Code(err))

	// 4. Upgraded Coord C wins election (liveEpoch=30, supportsEpoch=true, hasOwner=true) -> dead legacy B rejected!
	mu.Lock()
	liveEpoch, supportsEpoch, hasOwner = 30, true, true
	mu.Unlock()
	staleB, err := client.SyncQueryView(ctx)
	require.NoError(t, err)
	_, err = staleB.Recv()
	require.Equal(t, codes.Aborted, grpcstatus.Code(err))

	// 5. Verify Server.registerQueryViewServers wires etcdCli into LookupActiveCoordEpoch end-to-end.
	etcdCli, err := etcd.GetEtcdClient(
		paramtable.Get().EtcdCfg.UseEmbedEtcd.GetAsBool(),
		paramtable.Get().EtcdCfg.EtcdUseSSL.GetAsBool(),
		paramtable.Get().EtcdCfg.Endpoints.GetAsStrings(),
		paramtable.Get().EtcdCfg.EtcdTLSCert.GetValue(),
		paramtable.Get().EtcdCfg.EtcdTLSKey.GetValue(),
		paramtable.Get().EtcdCfg.EtcdTLSCACert.GetValue(),
		paramtable.Get().EtcdCfg.EtcdTLSMinVersion.GetValue(),
	)
	require.NoError(t, err)
	defer etcdCli.Close()
	qnSrv := &Server{
		ctx:        ctx,
		grpcServer: grpc.NewServer(),
		etcdCli:    etcdCli,
	}
	qnSrv.registerQueryViewServers()
	wiredConn := dialViewServer(t, qnSrv.grpcServer)
	wiredClient := viewpb.NewViewSyncServiceClient(wiredConn)
	// No active MixCoord in ephemeral test etcd -> untagged stream rejected via wired LookupActiveCoordEpoch.
	untagged, err := wiredClient.SyncQueryView(ctx)
	require.NoError(t, err)
	_, err = untagged.Recv()
	require.Equal(t, codes.Aborted, grpcstatus.Code(err))
}

func TestQueryNodeViewSyncLegacyNonPreemptionAndWatchAdvancement(t *testing.T) {
	var (
		mu            sync.Mutex
		liveEpoch     uint64 = 40
		supportsEpoch        = false
		hasOwner             = true
		pauseNext            = false
		pausedCh             = make(chan struct{})
		releaseCh            = make(chan struct{})
	)
	resolver := func(context.Context) (uint64, bool, bool, error) {
		mu.Lock()
		e, sup, owner, pause := liveEpoch, supportsEpoch, hasOwner, pauseNext
		if pause {
			pauseNext = false
		}
		mu.Unlock()
		if pause {
			close(pausedCh)
			<-releaseCh
		}
		return e, sup, owner, nil
	}

	server := grpc.NewServer()
	h := qnview.NewQNQueryViewHandler(noopQNSegmentManager{})
	syncSrv := registerQueryViewSyncHandler(server, h, resolver)
	conn := dialViewServer(t, server)
	client := viewpb.NewViewSyncServiceClient(conn)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	droppedProbe := func(qver int64) *viewpb.SyncRequest {
		return &viewpb.SyncRequest{
			Request: &viewpb.SyncRequest_Views{
				Views: &viewpb.SyncQueryViewsRequest{
					QueryViews: []*viewpb.QueryViewOfShard{{
						Meta: &viewpb.QueryViewMeta{
							CollectionId: 100,
							ReplicaId:    1,
							Vchannel:     "v0",
							Version: &viewpb.QueryViewVersion{
								DataVersion:  &viewpb.DataVersion{StreamingVersion: 1},
								QueryVersion: qver,
							},
							State: viewpb.QueryViewState_QueryViewStateDropped,
						},
						QueryNode: []*viewpb.QueryViewOfQueryNode{{NodeId: 1}},
					}},
				},
			},
		}
	}

	// 1. Dual legacy compatibility: B connects first at (40, false, true); legitimate D connecting
	// second is neither locked out nor preempted, and both round-trip Dropped reports cleanly.
	streamB, err := client.SyncQueryView(ctx)
	require.NoError(t, err)
	require.NoError(t, streamB.Send(droppedProbe(1)))
	respB1, err := streamB.Recv()
	require.NoError(t, err)
	require.Len(t, respB1.GetViews().GetQueryViews(), 1)
	require.Equal(t, viewpb.QueryViewState_QueryViewStateDropped, respB1.GetViews().GetQueryViews()[0].GetMeta().GetState())

	streamD, err := client.SyncQueryView(ctx)
	require.NoError(t, err)
	require.NoError(t, streamD.Send(droppedProbe(2)))
	respD1, err := streamD.Recv()
	require.NoError(t, err)
	require.Len(t, respD1.GetViews().GetQueryViews(), 1)
	require.Equal(t, viewpb.QueryViewState_QueryViewStateDropped, respD1.GetViews().GetQueryViews()[0].GetMeta().GetState())

	// Confirm streamB is also still active (not preempted by streamD).
	require.NoError(t, streamB.Send(droppedProbe(3)))
	respB2, err := streamB.Recv()
	require.NoError(t, err)
	require.Len(t, respB2.GetViews().GetQueryViews(), 1)
	require.Equal(t, viewpb.QueryViewState_QueryViewStateDropped, respB2.GetViews().GetQueryViews()[0].GetMeta().GetState())

	// 2. Paused legacy B2 reads (40, false, true) and pauses; watch notifies upgraded C
	// (50, true, true) BEFORE C opens -> revokes BOTH active streamD & streamB AND rejects paused B2!
	mu.Lock()
	pauseNext = true
	mu.Unlock()
	errChB2 := make(chan error, 1)
	go func() {
		s, openErr := client.SyncQueryView(ctx)
		if openErr != nil {
			errChB2 <- openErr
			return
		}
		_, recvErr := s.Recv()
		errChB2 <- recvErr
	}()
	<-pausedCh

	mu.Lock()
	liveEpoch, supportsEpoch, hasOwner = 50, true, true
	mu.Unlock()
	syncSrv.AdvanceObservedCoord(50, true, true)

	// Both active streamD and streamB receive SyncCloseResponse and cannot apply views anymore.
	respD, err := streamD.Recv()
	require.NoError(t, err)
	require.NotNil(t, respD.GetClose())
	require.NoError(t, streamD.Send(droppedProbe(4)))
	_, err = streamD.Recv()
	require.Equal(t, codes.Aborted, grpcstatus.Code(err))

	respBClose, err := streamB.Recv()
	require.NoError(t, err)
	require.NotNil(t, respBClose.GetClose())
	require.NoError(t, streamB.Send(droppedProbe(5)))
	_, err = streamB.Recv()
	require.Equal(t, codes.Aborted, grpcstatus.Code(err))

	// Paused B2 is rejected upon resume.
	close(releaseCh)
	require.Equal(t, codes.Aborted, grpcstatus.Code(<-errChB2))

	// 3. Upgraded C (50, 1) connects and closes cleanly; delayed legacy is still rejected.
	streamC, err := client.SyncQueryView(handler.EncodeQueryViewSyncStreamToOutgoingContext(ctx, 50, 1))
	require.NoError(t, err)
	staleB, err := client.SyncQueryView(ctx)
	require.NoError(t, err)
	_, err = staleB.Recv()
	require.Equal(t, codes.Aborted, grpcstatus.Code(err))

	require.NoError(t, streamC.Send(&viewpb.SyncRequest{Request: &viewpb.SyncRequest_Close{Close: &viewpb.SyncCloseRequest{}}}))
	respC, err := streamC.Recv()
	require.NoError(t, err)
	require.NotNil(t, respC.GetClose())
	require.NoError(t, streamC.CloseSend())
	_, err = streamC.Recv()
	require.ErrorIs(t, err, io.EOF)
}
