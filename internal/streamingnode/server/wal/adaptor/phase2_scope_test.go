package adaptor

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/growingruntime"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Keep real view recovery, leases, growing visibility and pins. Only substitute
// the catalog-backed runtime lookup for these independent in-memory readers.
func phase2Readers(t *testing.T) func(*schemapb.CollectionSchema) (*roWALAdaptorImpl, *growingruntime.Runtime, func()) {
	runtimes := make(map[*vchannel.ReplicaQueries]*queryresource.QueryRuntime)
	lookup := mockey.Mock((*vchannel.ReplicaQueries).QueryRuntime).To(func(q *vchannel.ReplicaQueries, _ qviews.QueryViewKey) (snview.QueryRuntime, bool) {
		return runtimes[q], true
	}).Build()
	t.Cleanup(func() { lookup.UnPatch() })
	return func(schema *schemapb.CollectionSchema) (*roWALAdaptorImpl, *growingruntime.Runtime, func()) {
		r := newQueryReader(t, 1)
		growing, err := (growingruntime.SnapshotBuilder{}).NewRuntime()
		require.NoError(t, err)
		runtime := queryresource.NewQueryRuntime(growing)
		t.Cleanup(runtime.Close)
		require.NoError(t, runtime.Initialize(t.Context(), walview.VChannelWALView{CollectionID: 1, VChannel: replicaVC, Schema: schema}))
		require.NoError(t, growing.ApplyLiveEvent(t.Context(), walview.VChannelResourceEvent{QueryBarrier: &walview.QueryBarrierEvent{TimeTick: 1}}))
		runtimes[r.readQueries] = runtime
		res := struct {
			*queryShutdownTestResMgr
			snview.QueryRuntimeProvider
		}{newQueryShutdownTestResMgr(nil), r.readQueries}
		var views []*viewpb.QueryViewOfShard
		for _, version := range []int64{1, 2} {
			view := newQueryShutdownTestView(replicaVC, 1, viewpb.QueryViewState_QueryViewStateUp)
			view.Meta.SchemaVersion = 1
			view.Meta.Version.DataVersion.StreamingVersion = version
			views = append(views, view)
		}
		r.readViews = snview.RecoverPChannelSNQueryViewHandler(r.availableCtx, "p", nil, res, views)
		t.Cleanup(r.readViews.CloseForHandoff)
		return r, growing, func() {
			for _, v := range views {
				req, ok := res.getAcquired(viewKey(v))
				require.True(t, ok)
				req.OnReady()
			}
		}
	}
}

func phase2Scope(g, transform uint64) viewquery.ReadScope {
	return viewquery.ReadScope{
		ShardID:       qviews.ShardID{VChannel: replicaVC, ReplicaID: 1},
		Version:       qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 1}, QueryVersion: 1},
		SchemaVersion: proto.Int32(1),
		MVCC:          &viewpb.QueryPlanMVCC{GrowingTimetick: g, TransformingTimetick: transform},
	}
}

func TestROPhase2ScopeBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		newReader := phase2Readers(t)
		r, growing, ready := newReader(nil)
		ctx := t.Context()
		scope := phase2Scope(8, 10)
		advance := func(tick uint64) {
			require.NoError(t, growing.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{QueryBarrier: &walview.QueryBarrierEvent{TimeTick: tick}}))
		}
		start := time.Now()
		time.AfterFunc(10*time.Millisecond, func() { r.replicaBuffer.Observe(nil, 10) })
		time.AfterFunc(20*time.Millisecond, ready)
		time.AfterFunc(30*time.Millisecond, func() { advance(10) })
		opened, err := r.OpenScope(ctx, scope)
		require.NoError(t, err)
		require.Equal(t, 30*time.Millisecond, time.Since(start))
		time.Sleep(2 * readWALWaitBudget(ctx))
		pinned, err := opened.Pin(ctx, nil)
		require.NoError(t, err)
		require.Empty(t, pinned.Segments)
		pinned.Release()
		opened.Release()

		// Time spent waiting for the physical prefix reduces the visibility wait.
		scope = phase2Scope(10, 20)
		start = time.Now()
		time.AfterFunc(40*time.Millisecond, func() { r.replicaBuffer.Observe(nil, 20) })
		_, err = r.OpenScope(ctx, scope)
		require.True(t, viewerror.AsViewError(err).IsNotPrimary(), "%v", err)
		require.Equal(t, readWALWaitBudget(ctx), time.Since(start))

		// The RW shares this reader and can wait past the RO deadline.
		writer := &walAdaptorImpl{readSide: r}
		time.AfterFunc(2*readWALWaitBudget(ctx), func() { advance(20) })
		opened, err = writer.OpenScope(ctx, scope)
		require.NoError(t, err)
		opened.Release()
		scope = phase2Scope(21, 20)
		_, err = r.OpenScope(ctx, scope)
		require.True(t, viewerror.AsViewError(err).IsNotPrimary())
		scope.SkipGrowing = true
		opened, err = r.OpenScope(ctx, scope)
		require.NoError(t, err)
		opened.Release()
		r.lifetime.Wait()
	})
}

func TestROPhase2ScopeErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		newReader := phase2Readers(t)
		r, _, ready := newReader(nil)
		ctx := t.Context()
		scope := phase2Scope(1, 1)
		_, err := r.OpenScope(ctx, scope)
		require.True(t, viewerror.AsViewError(err).IsNotPrimary())
		ready()
		scope.SchemaVersion = proto.Int32(2)
		_, err = r.OpenScope(ctx, scope)
		require.True(t, viewerror.AsViewError(err).IsSchemaMismatch())
		scope.Version.QueryVersion++
		_, err = r.OpenScope(ctx, scope)
		require.True(t, viewerror.AsViewError(err).IsNotPrimary())
		scope.ShardID.VChannel = "other_1v0"
		_, err = r.OpenScope(ctx, scope)
		require.True(t, viewerror.AsViewError(err).IsNotPrimary())
		missing := newQueryReader(t, 1)
		missing.readViews = nil
		_, err = missing.OpenScope(ctx, phase2Scope(1, 1))
		require.True(t, viewerror.AsViewError(err).IsNotPrimary())
		_, err = (&walAdaptorImpl{readSide: missing}).OpenScope(ctx, phase2Scope(1, 1))
		require.True(t, viewerror.AsViewError(err).IsViewNotFound())

		scope = phase2Scope(1, 2)
		short, cancel := context.WithTimeout(ctx, time.Millisecond)
		defer cancel()
		_, err = r.OpenScope(short, scope)
		require.True(t, viewerror.AsViewError(err).IsNotPrimary())
		require.NoError(t, short.Err())
		<-short.Done()
		_, err = r.OpenScope(short, scope)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		canceled, stop := context.WithCancel(ctx)
		time.AfterFunc(time.Millisecond, stop)
		_, err = r.OpenScope(canceled, scope)
		require.ErrorIs(t, err, context.Canceled)
		time.AfterFunc(time.Millisecond, r.replicaBuffer.Close)
		_, err = r.OpenScope(ctx, scope)
		require.True(t, viewerror.AsViewError(err).IsOnShutdown())
		r2, _, _ := newReader(nil)
		time.AfterFunc(time.Millisecond, r2.availableCancel)
		_, err = r2.OpenScope(ctx, scope)
		require.True(t, viewerror.AsViewError(err).IsOnShutdown())
		r.lifetime.Wait()
		r2.lifetime.Wait()
	})
}

func TestStrongPhase2ReplicaData(t *testing.T) {
	initcore.InitExecExpressionFunctionFactory()
	initcore.InitLocalChunkManager(t.TempDir())
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))
	schema := &schemapb.CollectionSchema{Version: 1, Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}}},
	}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	plan, err := planparserv2.CreateRetrievePlan(helper, "pk >= 0", nil)
	require.NoError(t, err)
	plan.OutputFieldIds = []int64{100}
	blob, err := proto.Marshal(plan)
	require.NoError(t, err)
	newReader := phase2Readers(t)
	a, ga, readyA := newReader(schema)
	b, gb, readyB := newReader(schema)
	readyA()
	readyB()
	ctx := t.Context()
	writer := &walAdaptorImpl{readSide: a, roWALAdaptorImpl: newQueryReader(t, 1)}
	writer.writerCtx, writer.cancelWriter = context.WithCancel(ctx)
	defer writer.cancelWriter()
	writer.replicaPublisher = replica.NewPublisher(nil)
	check := func(scope viewquery.ReadScope, want ...int64) {
		t.Helper()
		for _, provider := range []viewquery.SegmentHandleProvider{writer, b} {
			opened, err := provider.OpenScope(ctx, scope)
			require.NoError(t, err)
			pinned, err := opened.Pin(ctx, nil)
			opened.Release()
			require.NoError(t, err)
			func() {
				defer pinned.Release()
				var got []int64
				for _, seg := range pinned.Segments {
					retrieve, err := segcore.NewRetrievePlan(pinned.Collection.GetCCollection(), blob, pinned.ReadTimestamp, 0, commonpb.ConsistencyLevel_Strong, 0, 0)
					require.NoError(t, err)
					defer retrieve.Delete()
					rows, err := seg.Segment.Retrieve(ctx, retrieve)
					require.NoError(t, err)
					got = append(got, rows.GetFieldsData()[0].GetScalars().GetLongData().GetData()...)
				}
				require.ElementsMatch(t, want, got)
			}()
		}
	}
	check(phase2Scope(1, 1))
	apply := func(msg message.ImmutableMessage) {
		for _, g := range []*growingruntime.Runtime{ga, gb} {
			require.NoError(t, g.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: msg}))
		}
		a.replicaBuffer.Observe(nil, msg.TimeTick())
		b.replicaBuffer.Observe(nil, msg.TimeTick())
	}
	ids := func(keys ...int64) *schemapb.IDs {
		return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: keys}}}
	}
	apply(message.NewInsertMessageBuilderV2().WithVChannel(replicaVC).
		WithHeader(&message.InsertMessageHeaderV2{CollectionId: 1, SchemaVersion: proto.Int32(1), Partitions: []*message.PartitionSegmentAssignment{{PartitionId: 10, Rows: 2, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 100}}}}).
		WithBody(&message.InsertMessageBody{Rows: &message.InsertRows{PrimaryKeys: ids(7, 8), RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: []int64{1, 2}}}, Columns: []*schemapb.FieldData{
			{FieldId: 101, Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4}}}}}},
		}}}).MustBuildMutable().WithTimeTick(10).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(10)))
	check(phase2Scope(10, 1), 7, 8)
	apply(message.NewDeleteMessageBuilderV1().WithVChannel(replicaVC).
		WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).
		WithBody(&msgpb.DeleteRequest{Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_Delete}, CollectionID: 1, PartitionID: 10, PrimaryKeys: ids(7), Timestamps: []uint64{20}, NumRows: 1}).
		MustBuildMutable().WithTimeTick(20).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(20)))
	check(phase2Scope(20, 20), 8)
	apply(message.NewFlushMessageBuilderV2().WithVChannel(replicaVC).WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 100}).
		WithBody(&message.FlushMessageBody{}).MustBuildMutable().WithTimeTick(30).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(30)))
	old := phase2Scope(30, 20)
	next := old
	next.Version.DataVersion.StreamingVersion = 2
	for _, g := range []*growingruntime.Runtime{gb, ga} {
		require.NoError(t, g.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 100, SealedAtDataVersion: next.Version.DataVersion}}))
		check(old, 8)
	}
	check(next)
	skip := old
	skip.SkipGrowing = true
	check(skip)
	// Force writer admission to drain while both physical readers keep their data.
	require.True(t, writer.writeAdmission.Enter())
	go func() { <-writer.availableCtx.Done(); writer.writeAdmission.Leave() }()
	require.True(t, status.IsHandoffForced(writer.SealHandoff(ctx)))
	check(old, 8)
	writer = &walAdaptorImpl{readSide: b}
	b = a
	check(old, 8)
	check(next)
}

func TestROScopeZeroBudgetAndReady(t *testing.T) {
	multiplier := &paramtable.Get().QueryViewCfg.ReadWaitTimeTickMultiplier
	defer multiplier.SwapTempValue(multiplier.SwapTempValue("0"))
	synctest.Test(t, func(t *testing.T) {
		r, _, ready := phase2Readers(t)(nil)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		scope := phase2Scope(1, 1)
		reject := func(s viewquery.ReadScope) {
			t.Helper()
			_, err := r.OpenScope(ctx, s)
			require.True(t, viewerror.AsViewError(err).IsNotPrimary(), "%v", err)
			require.Equal(t, start, time.Now())
		}
		reject(scope) // UpRecovering
		ready()
		reject(phase2Scope(2, 1)) // scanner behind
		r.replicaBuffer.Observe(nil, 2)
		reject(phase2Scope(2, 1)) // growing behind
		reject(phase2Scope(1, 2)) // transform behind
		opened, err := r.OpenScope(ctx, scope)
		require.NoError(t, err)
		opened.Release()

		res := struct {
			*queryShutdownTestResMgr
			snview.QueryRuntimeProvider
		}{newQueryShutdownTestResMgr(nil), r.readQueries}
		r.readViews = snview.RecoverPChannelSNQueryViewHandler(r.availableCtx, "p", nil, res, nil)
		defer r.readViews.CloseForHandoff()
		v := newQueryShutdownTestView(replicaVC, 1, viewpb.QueryViewState_QueryViewStatePreparing)
		v.Meta.SchemaVersion = 1
		r.readViews.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(v)}})
		reject(scope)
		resource, ok := res.getAcquired(viewKey(v))
		require.True(t, ok)
		resource.OnReady()
		opened, err = r.OpenScope(ctx, scope)
		require.NoError(t, err)
		opened.Release()
		require.Equal(t, start, time.Now())
		r.lifetime.Wait()
	})
}
