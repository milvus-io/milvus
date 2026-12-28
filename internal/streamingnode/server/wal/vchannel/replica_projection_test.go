package vchannel

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/idf"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestReplicaCaptureReadSchema(t *testing.T) {
	ctx := t.Context()
	s := mockReplicaCaptureSource(t)
	catalog := resource.Resource().StreamingNodeCatalog()
	targeted := mockey.Mock(mockey.GetMethod(catalog, "GetVChannelWithSchemas")).To(func(_ context.Context, _ string, name string) (*streamingpb.VChannelMeta, error) {
		for _, vc := range s.vcs {
			if vc.Vchannel == name {
				return vc, nil
			}
		}
		return nil, nil
	}).Build()
	defer targeted.UnPatch()
	q := NewReplicaQueries(ctx, "p", replica.NewBuffer(30), 30)
	defer q.Close()
	schema := mock_segcore.GenTestCollectionSchema("replica", schemapb.DataType_Int64, false)
	schema.Version = 1
	binders := make(map[string]queryresource.QueryViewResourceModule)
	for _, vc := range s.vcs {
		vc.CollectionInfo.Schemas[1].Schema = schema
		base := <-startReplicaCapture(ctx, q, vc.Vchannel, 1)
		require.NoError(t, base.err)
		module, err := queryresource.NewReadSchemaModuleBuilder().NewRuntime()
		require.NoError(t, err)
		t.Cleanup(module.Close)
		require.NoError(t, module.Prepare(ctx, base.view))
		binders[vc.Vchannel] = module.(queryresource.QueryViewResourceModule)
	}

	// Only v1 has observed version 2 since bootstrap. Version 1 must still
	// resolve on both channels, including while the new bindings prepare.
	next := proto.CloneOf(schema)
	next.Version = 2
	tail := []message.ImmutableMessage{message.NewSchemaChangeMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.SchemaChangeMessageHeader{CollectionId: 1}).WithBody(&message.SchemaChangeMessageBody{Schema: next}).
		MustBuildMutable().WithTimeTick(35).IntoImmutableMessage(walimplstest.NewTestMessageID(35))}
	q.buffer.Observe(tail, 40)
	q.Observe(tail, 40)

	requests := []struct {
		vc      string
		version int32
		wantErr error
	}{
		{"v1", 1, nil},
		{"v2", 1, nil},
		{"v1", 2, nil},
		{"v2", 2, merr.ErrServiceNotReady},
	}
	var wg sync.WaitGroup
	errs := make([]error, len(requests))
	start := make(chan struct{})
	for i, req := range requests {
		meta := replicaCaptureMeta(req.vc, 1)
		meta.SchemaVersion = req.version
		binding := binders[req.vc].BindView(meta)
		t.Cleanup(binding.Release)
		wg.Go(func() {
			<-start
			errs[i] = binding.Prepare(ctx, nil)
		})
	}
	close(start)
	wg.Wait()
	for i, req := range requests {
		require.ErrorIs(t, errs[i], req.wantErr, "%s schema %d", req.vc, req.version)
	}
	require.Equal(t, len(errs), targeted.Times())
	require.Equal(t, len(s.vcs), s.listVC.Times(), "only initial captures scan the PChannel")
	require.Equal(t, len(s.vcs), s.listSegments.Times())
	require.Equal(t, len(s.vcs), s.summary.Times())
}

type replicaReplayEvents struct {
	events []wal.TransformLogStreamEvent
	done   chan struct{}
}

func (r *replicaReplayEvents) Handle(e wal.TransformLogStreamEvent) { r.events = append(r.events, e) }
func (r *replicaReplayEvents) Close()                               { close(r.done) }

func TestReplicaCaptureIDFAndGrowingRefresh(t *testing.T) {
	s := mockReplicaCaptureSource(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	q := NewReplicaQueries(ctx, "p", replica.NewBuffer(30), 30)
	defer q.Close()
	meta := replicaCaptureMeta("v1", 1)
	base := <-startReplicaCapture(ctx, q, "v1", 1)
	require.NoError(t, base.err)
	module, err := idf.NewProvider(nil).NewRuntime()
	require.NoError(t, err)
	defer module.Close()
	var projected walview.VChannelWALView
	capture := base.view.CaptureQueryMetadata
	base.view.CaptureQueryMetadata = func(ctx context.Context, target *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) bool {
		return capture(ctx, target, func(v walview.VChannelWALView) {
			projected = v
			install(v)
		})
	}
	require.NoError(t, module.Prepare(ctx, base.view))

	tail := []message.ImmutableMessage{
		message.NewCreateSegmentMessageBuilderV2().WithVChannel("v1").
			WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 101, SchemaVersion: 1}).
			WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().WithTimeTick(32).IntoImmutableMessage(walimplstest.NewTestMessageID(32)),
		message.NewDeleteMessageBuilderV1().WithVChannel("v1").
			WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).
			WithBody(&msgpb.DeleteRequest{
				Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_Delete}, CollectionID: 1, PartitionID: 10, Timestamps: []uint64{35},
				PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}},
			}).
			MustBuildMutable().WithTimeTick(35).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(35)),
	}
	q.buffer.Observe(tail, 40)
	q.Observe(tail, 40)
	binding := module.(queryresource.QueryViewResourceModule).BindView(meta)
	defer binding.Release()
	require.NoError(t, binding.Prepare(ctx, nil))
	require.Equal(t, 1, s.summary.Times())
	require.Nil(t, projected.TransformLogStream)
	require.EqualValues(t, 40, projected.BaseGrowingTimeTick)
	require.Len(t, projected.SegmentSnapshot.Segments, 1)
	require.EqualValues(t, 101, projected.SegmentSnapshot.Segments[0].SegmentID)

	var full walview.VChannelWALView
	require.True(t, base.view.Capture(ctx, meta, func(v walview.VChannelWALView) { full = v }))
	require.Equal(t, 2, s.summary.Times())
	require.Len(t, full.SegmentSnapshot.Segments, 1)
	require.True(t, proto.Equal(projected.SegmentSnapshot.Segments[0].Assignment, full.SegmentSnapshot.Segments[0].Assignment))
	handler := &replicaReplayEvents{done: make(chan struct{})}
	sub, err := full.TransformLogStream.Subscribe(ctx, wal.TransformLogSubscriptionOption{
		VChannel: full.VChannel, StartAfterTimeTick: full.DeleteReplayStartAfterTimeTick, EndTimeTick: full.BaseTransformTimeTick, Handler: handler,
	})
	require.NoError(t, err)
	defer sub.Close()
	<-handler.done
	require.NoError(t, ctx.Err())
	require.NoError(t, full.TransformLogStream.Error())
	require.Len(t, handler.events, 2)
	require.EqualValues(t, 35, handler.events[0].Entry.GetTimeTick())
	require.EqualValues(t, 40, handler.events[1].SyncUp.TimeTick)
}

func TestReplicaCaptureConcurrentTailAndDelta(t *testing.T) {
	source := mockReplicaCaptureSource(t)
	source.segments = []*streamingpb.SegmentAssignmentMeta{replicaTestSegment(1, 10, 0)}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	buffer := replica.NewBuffer(30)
	defer buffer.Close()
	q := NewReplicaQueries(ctx, "p", buffer, 30)
	defer q.Close()
	batch := func(tt uint64) []message.ImmutableMessage {
		del := message.NewDeleteMessageBuilderV1().WithVChannel("v1").
			WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).
			WithBody(&msgpb.DeleteRequest{
				Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_Delete}, CollectionID: 1, PartitionID: 10, Timestamps: []uint64{tt},
				PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}},
			}).MustBuildMutable().WithTimeTick(tt).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
		return []message.ImmutableMessage{replicaInsert(tt-1, 1), del}
	}
	tail, delta := batch(35), batch(45)
	buffer.Observe(tail, 40)
	q.Observe(tail, 40)
	started, resume := make(chan struct{}), make(chan struct{})
	var observe func(*walsummary.QueryStreamBuilder, context.Context, []message.ImmutableMessage)
	defer mockey.Mock((*walsummary.QueryStreamBuilder).Observe).Origin(&observe).To(func(b *walsummary.QueryStreamBuilder, ctx context.Context, msgs []message.ImmutableMessage) {
		if len(msgs) > 0 && msgs[0].TimeTick() == 34 {
			close(started)
			select {
			case <-resume:
			case <-ctx.Done():
			}
		}
		observe(b, ctx, msgs)
	}).Build().UnPatch()
	result := startReplicaCapture(ctx, q, "v1", 1)
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("initial replay did not start")
	}
	buffer.Observe(delta, 50)
	q.Observe(delta, 50)
	close(resume)
	captured := <-result
	require.NoError(t, captured.err)
	view := captured.view
	require.EqualValues(t, 50, view.BaseGrowingTimeTick)
	require.EqualValues(t, 50, view.BaseTransformTimeTick)
	require.Len(t, view.SegmentSnapshot.Segments, 1)
	inserts := view.SegmentSnapshot.Segments[0].Data.InsertMessages
	require.Len(t, inserts, 2)
	require.EqualValues(t, 34, inserts[0].TimeTick())
	require.EqualValues(t, 44, inserts[1].TimeTick())
	handler := &replicaReplayEvents{done: make(chan struct{})}
	sub, err := view.TransformLogStream.Subscribe(ctx, wal.TransformLogSubscriptionOption{
		VChannel: "v1", StartAfterTimeTick: 30, EndTimeTick: 50, Handler: handler,
	})
	require.NoError(t, err)
	defer sub.Close()
	<-handler.done
	require.NoError(t, ctx.Err())
	require.NoError(t, view.TransformLogStream.Error())
	require.Len(t, handler.events, 3)
	require.EqualValues(t, 35, handler.events[0].Entry.GetTimeTick())
	require.EqualValues(t, 45, handler.events[1].Entry.GetTimeTick())
	require.EqualValues(t, 50, handler.events[2].SyncUp.TimeTick)
}
