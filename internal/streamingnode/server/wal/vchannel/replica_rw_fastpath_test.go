package vchannel

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	sncatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/growingruntime"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/l0materializer"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/segment"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

func replicaTestMeta(version int64) *viewpb.QueryViewMeta {
	return &viewpb.QueryViewMeta{
		CollectionId: 1, Vchannel: "v1", SchemaVersion: 1, RequiredStreamingVersion: version,
		Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: version}},
	}
}

func replicaTestSegment(id, partition, sealed int64) *streamingpb.SegmentAssignmentMeta {
	s := &streamingpb.SegmentAssignmentMeta{
		Vchannel: "v1", CollectionId: 1, PartitionId: partition, SegmentId: id, SchemaVersion: 1,
		State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING, CheckpointTimeTick: 30,
		Stat: &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 25},
	}
	if sealed != 0 {
		s.State = streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED
		s.SealedAtDataVersion = &viewpb.DataVersion{StreamingVersion: sealed}
	}
	return s
}

func newReplicaWriter(t *testing.T, q *ReplicaQueries, vc *streamingpb.VChannelMeta, observed uint64, summary *walsummary.Manager, segments ...*streamingpb.SegmentAssignmentMeta) *PChannelRecoveryManager {
	t.Helper()
	assignments := make(map[int64]*streamingpb.SegmentAssignmentMeta)
	for _, seg := range segments {
		assignments[seg.SegmentId] = seg
	}
	writer, err := NewPChannelRecoveryManager(PChannelManagerConfig{
		PChannel: q.channel, QueryRetention: q, InitialObservedTimeTick: observed,
		VChannelMetas: map[string]*streamingpb.VChannelMeta{vc.Vchannel: vc}, Segments: assignments,
		SummaryManager: summary, Runtime: moduleapi.Runtime{Scheduler: &recordingVChannelScheduler{}},
	})
	require.NoError(t, err)
	t.Cleanup(writer.Close)
	return writer
}

func mockReplicaCatalog(t *testing.T, vc *streamingpb.VChannelMeta, assignments ...*streamingpb.SegmentAssignmentMeta) func(int) {
	t.Helper()
	catalog := sncatalog.NewCataLog(nil)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	list := mockey.Mock(mockey.GetMethod(catalog, "ListVChannel")).Return([]*streamingpb.VChannelMeta{vc}, nil).Build()
	segments := mockey.Mock(mockey.GetMethod(catalog, "ListSegmentAssignment")).Return(assignments, nil).Build()
	summary := mockey.Mock(walsummary.ReadSnapshot).Return(&walsummary.Snapshot{}, nil).Build()
	t.Cleanup(func() { summary.UnPatch(); segments.UnPatch(); list.UnPatch() })
	return func(n int) {
		t.Helper()
		require.Equal(t, n, list.Times())
		require.Equal(t, n, segments.Times())
		require.Equal(t, n, summary.Times())
	}
}

type writerReplayEvents chan wal.TransformLogStreamEvent

func (events writerReplayEvents) Handle(event wal.TransformLogStreamEvent) { events <- event }
func (events writerReplayEvents) Close()                                   { close(events) }

func TestReplicaWriterSteadyCapture(t *testing.T) {
	checkReads := mockReplicaCatalog(t, restoreSchemaTestMeta())
	window := mockey.Mock((*replica.RecoveryCursor).TryWindowRangeL1).Return(nil, false, io.ErrUnexpectedEOF).Build()
	defer window.UnPatch()
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(40), 40)
	defer q.Close()
	summary := newTestSummaryManager(t, &recordingVChannelScheduler{})
	var finalized bool
	observeSummaryDelete(t, summary, "v1", 40, &finalized)
	writer := newReplicaWriter(t, q, restoreSchemaTestMeta(), 40, summary,
		replicaTestSegment(1, 10, 0), replicaTestSegment(2, 10, 2), replicaTestSegment(3, 10, 3), replicaTestSegment(4, 11, 0))
	detach := q.BindWriter(writer)
	defer detach()
	require.Nil(t, writer.Module("v1").queryTransformLogStream)
	require.Nil(t, writer.queryTransformLogStream)
	require.EqualValues(t, 40, writer.ObservedTimeTick())
	writer.ObserveProgress(35)
	require.EqualValues(t, 40, writer.ObservedTimeTick())
	meta := replicaTestMeta(2)
	var view walview.VChannelWALView
	require.NoError(t, q.capture(t.Context(), meta, func(v walview.VChannelWALView) { view = v }))
	require.Equal(t, "p", view.PChannel)
	require.EqualValues(t, 40, view.BaseGrowingTimeTick)
	require.EqualValues(t, 40, view.BaseTransformTimeTick)
	require.EqualValues(t, 24, view.DeleteReplayStartAfterTimeTick)
	require.IsType(t, &walsummary.Stream{}, view.TransformLogStream)
	require.NotNil(t, view.CaptureQueryMetadata)
	require.NotNil(t, view.CaptureReadSchema)
	require.Len(t, view.SegmentSnapshot.Segments, 2)
	require.Len(t, view.SegmentSnapshot.FlushedSegments, 1)
	require.EqualValues(t, 2, view.SegmentSnapshot.FlushedSegments[0].SegmentID)
	for _, s := range view.SegmentSnapshot.Segments {
		require.EqualValues(t, 10, s.PartitionID)
		if s.SegmentID == 3 {
			require.EqualValues(t, 3, s.SealedAtDataVersion.StreamingVersion)
		} else {
			require.EqualValues(t, 1, s.SegmentID)
		}
	}
	events := make(writerReplayEvents, 4)
	sub, err := view.TransformLogStream.Subscribe(t.Context(), wal.TransformLogSubscriptionOption{
		VChannel: view.VChannel, StartAfterTimeTick: view.DeleteReplayStartAfterTimeTick, EndTimeTick: view.BaseTransformTimeTick, Handler: events,
	})
	require.NoError(t, err)
	defer sub.Close()
	for i := range 2 {
		select {
		case event := <-events:
			if i == 0 {
				require.EqualValues(t, 40, event.Entry.GetTimeTick())
			} else {
				require.EqualValues(t, 40, event.SyncUp.TimeTick)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("bounded Delete replay did not finish")
		}
	}
	q.SetWriter(true)
	var ids []int64
	enqueue := func(e walview.VChannelResourceEvent) bool { ids = append(ids, e.SegmentSealed.SegmentID); return true }
	require.NoError(t, view.SyncShardAssignments(t.Context(), 3, enqueue))
	require.NoError(t, view.SyncShardAssignments(t.Context(), 3, enqueue))
	require.Equal(t, []int64{3}, ids)
	next := replicaTestMeta(3)
	next.TransformStartAfterTimetick = 32
	require.True(t, view.Capture(t.Context(), next, func(v walview.VChannelWALView) {
		require.NotSame(t, view.TransformLogStream, v.TransformLogStream)
		require.Len(t, v.SegmentSnapshot.Segments, 1)
		require.Len(t, v.SegmentSnapshot.FlushedSegments, 2)
		require.EqualValues(t, 32, v.DeleteReplayStartAfterTimeTick)
	}))
	require.Zero(t, window.Times())
	// Once the scanner advances, a failed delta read must stop installation.
	q.buffer.Observe(nil, 41)
	q.Observe(nil, 41)
	require.ErrorIs(t, q.capture(t.Context(), meta, nil), io.ErrUnexpectedEOF)
	require.Equal(t, 1, window.Times())
	checkReads(0)
}

func replicaInsert(tt uint64, id int64) message.ImmutableMessage {
	return message.NewInsertMessageBuilderV1().WithVChannel("v1").
		WithHeader(&message.InsertMessageHeader{CollectionId: 1, Partitions: []*message.PartitionSegmentAssignment{
			{PartitionId: 10, Rows: 1, SegmentAssignment: &message.SegmentAssignment{SegmentId: id}},
		}}).WithBody(&message.InsertRequest{CollectionID: 1, PartitionID: 10, NumRows: 1}).
		MustBuildMutable().WithTimeTick(tt).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
}

func replicaTxn(t *testing.T) message.ImmutableMessage {
	t.Helper()
	txn := message.TxnContext{TxnID: 1}
	begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().WithTimeTick(34).WithTxnContext(txn).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(34))
	commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).
		MustBuildMutable().WithTimeTick(38).WithTxnContext(txn).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(38))
	b := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin))
	b.Add(replicaInsert(35, 1))
	b.Add(replicaInsert(36, 1))
	msg, err := b.Build(message.MustAsImmutableCommitTxnMessageV2(commit))
	require.NoError(t, err)
	return msg
}

func observeReplicaInsert(ctx context.Context, writer *PChannelRecoveryManager, msg message.ImmutableMessage) error {
	owner := message.NewOwnedImmutableMessage(msg, nil)
	defer owner.Release()
	retained := owner.Clone()
	defer retained.Release()
	return writer.ObserveMessage(ctx, retained)
}

func TestReplicaWriterUnrecoverableSegment(t *testing.T) {
	checkReads := mockReplicaCatalog(t, restoreSchemaTestMeta(), replicaTestSegment(1, 10, 0))
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(30), 30)
	defer q.Close()
	writer := newReplicaWriter(t, q, restoreSchemaTestMeta(), 30, walsummary.NewManager(walsummary.ManagerConfig{}),
		replicaTestSegment(1, 10, 0), replicaTestSegment(2, 10, 2))
	defer q.BindWriter(writer)()
	module := writer.Module("v1")
	growing, committed := module.segments[1], module.segments[2]
	// Invoke the actual failure sweep, including release of retained inserts.
	markUnrecoverable := mockey.GetMethod(growing, "markUnrecoverable").(func(*segment.SegmentView, context.Context, error))
	markUnrecoverable(committed, t.Context(), merr.ErrServiceInternal)
	var view walview.VChannelWALView
	capture := func() error {
		return q.capture(t.Context(), replicaTestMeta(2), func(v walview.VChannelWALView) { view = v })
	}
	require.NoError(t, capture())
	require.IsType(t, &walsummary.Stream{}, view.TransformLogStream)
	require.Len(t, view.SegmentSnapshot.FlushedSegments, 1)
	require.EqualValues(t, 2, view.SegmentSnapshot.FlushedSegments[0].SegmentID)
	checkReads(0)

	batch := []message.ImmutableMessage{replicaInsert(31, 1), replicaInsert(32, 1)}
	q.buffer.Observe(batch, 32)
	q.Observe(batch, 32)
	require.NoError(t, observeReplicaInsert(t.Context(), writer, batch[0]))
	module.RequestPersistThrough(31)
	require.NoError(t, observeReplicaInsert(t.Context(), writer, batch[1]))
	require.EqualValues(t, 32, writer.ObservedTimeTick())
	markUnrecoverable(growing, t.Context(), merr.ErrServiceInternal)
	visible, ok := growing.VisibleSnapshot("v1", qviews.DataVersion{})
	require.True(t, ok)
	require.EqualValues(t, 30, visible.Assignment.CheckpointTimeTick)
	require.Empty(t, visible.Data.InsertMessages)

	require.NoError(t, capture())
	require.Len(t, view.SegmentSnapshot.Segments, 1)
	require.Equal(t, batch, view.SegmentSnapshot.Segments[0].Data.InsertMessages)
	checkReads(1)
	require.NoError(t, view.TransformLogStream.Close())
}

func TestReplicaWriterPendingAfterL0Failure(t *testing.T) {
	checkReads := mockReplicaCatalog(t, restoreSchemaTestMeta())
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(30), 30)
	defer q.Close()
	writer := newReplicaWriter(t, q, restoreSchemaTestMeta(), 30, walsummary.NewManager(walsummary.ManagerConfig{}), replicaTestSegment(1, 10, 0))
	defer q.BindWriter(writer)()
	batch := []message.ImmutableMessage{replicaInsert(31, 1), replicaInsert(32, 1), replicaInsert(33, 1)}
	q.buffer.Observe(batch, 33)
	q.Observe(batch, 33)
	require.NoError(t, observeReplicaInsert(t.Context(), writer, batch[0]))
	defer mockey.Mock((*l0materializer.WALMaterializer).ObserveMessage).Return(io.ErrUnexpectedEOF).Build().UnPatch()
	require.ErrorIs(t, observeReplicaInsert(t.Context(), writer, batch[1]), io.ErrUnexpectedEOF)
	module := writer.Module("v1")
	require.EqualValues(t, 31, writer.ObservedTimeTick())
	require.EqualValues(t, 31, module.queryObservedTimeTick)
	visible, ok := module.segments[1].VisibleSnapshot("v1", qviews.DataVersion{})
	require.True(t, ok)
	require.Equal(t, batch[:2], visible.Data.InsertMessages)

	var view walview.VChannelWALView
	require.NoError(t, q.capture(t.Context(), replicaTestMeta(1), func(v walview.VChannelWALView) { view = v }))
	require.Len(t, view.SegmentSnapshot.Segments, 1)
	require.Equal(t, batch, view.SegmentSnapshot.Segments[0].Data.InsertMessages)
	checkReads(0)
}

func TestReplicaWriterDelta(t *testing.T) {
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(30), 30)
	defer q.Close()
	ahead := replicaTestSegment(2, 10, 0)
	ahead.CheckpointTimeTick = 33
	writer := newReplicaWriter(t, q, restoreSchemaTestMeta(), 30, walsummary.NewManager(walsummary.ManagerConfig{}), replicaTestSegment(1, 10, 0), ahead)
	defer q.BindWriter(writer)()
	first := replicaInsert(31, 1)
	owner := message.NewOwnedImmutableMessage(first, nil)
	defer owner.Release()
	dispatch := owner.Clone()
	defer dispatch.Release()
	require.NoError(t, writer.ObserveMessage(t.Context(), dispatch))
	require.EqualValues(t, 31, writer.ObservedTimeTick())
	writer.Module("v1").RequestPersistThrough(31)
	keys := &schemapb.LongArray{Data: []int64{42}}
	upsert := message.NewUpsertMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.UpsertMessageHeader{CollectionId: 1, Partitions: []*message.PartitionSegmentAssignment{
			{PartitionId: 10, Rows: 1, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 1}},
		}}).WithBody(&message.UpsertMessageBody{Rows: &messagespb.InsertRows{
		RowIdsEncoding: &messagespb.InsertRows_RowIds{RowIds: keys}, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: keys}},
	}}).MustBuildMutable().WithTimeTick(39).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(39))
	batch := []message.ImmutableMessage{
		first, replicaInsert(32, 1), replicaInsert(33, 2), replicaTxn(t), upsert,
		message.NewAlterCollectionMessageBuilderV2().WithVChannel("v1").
			WithHeader(&message.AlterCollectionMessageHeader{CollectionId: 1, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionName}}}).
			WithBody(&message.AlterCollectionMessageBody{Updates: &message.AlterCollectionMessageUpdates{CollectionName: "renamed"}}).
			MustBuildMutable().WithTimeTick(40).IntoImmutableMessage(walimplstest.NewTestMessageID(40)),
		message.NewCreatePartitionMessageBuilderV1().WithVChannel("v1").WithHeader(&message.CreatePartitionMessageHeader{CollectionId: 1, PartitionId: 20}).
			WithBody(&message.CreatePartitionRequest{}).MustBuildMutable().WithTimeTick(41).IntoImmutableMessage(walimplstest.NewTestMessageID(41)),
		message.NewCreateSegmentMessageBuilderV2().WithVChannel("v1").WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 20, SegmentId: 3, SchemaVersion: 1}).
			WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().WithTimeTick(42).IntoImmutableMessage(walimplstest.NewTestMessageID(42)),
		message.NewSchemaChangeMessageBuilderV2().WithVChannel("v1").WithHeader(&message.SchemaChangeMessageHeader{CollectionId: 1}).
			WithBody(&message.SchemaChangeMessageBody{Schema: &schemapb.CollectionSchema{Version: 2}}).MustBuildMutable().WithTimeTick(43).IntoImmutableMessage(walimplstest.NewTestMessageID(43)),
	}
	q.buffer.Observe(batch, 43)
	q.Observe(batch, 43)
	var view walview.VChannelWALView
	capture := func() error {
		return q.capture(t.Context(), replicaTestMeta(1), func(v walview.VChannelWALView) { view = v })
	}
	require.NoError(t, capture())
	require.EqualValues(t, 43, view.BaseGrowingTimeTick)
	require.Equal(t, "renamed", view.Schema.Name)
	require.EqualValues(t, 2, view.WriteSchema.Version)
	require.Len(t, view.SegmentSnapshot.Segments, 3)
	for _, seg := range view.SegmentSnapshot.Segments {
		if seg.SegmentID == 1 {
			require.EqualValues(t, 30, seg.Assignment.CheckpointTimeTick)
			require.Equal(t, []message.ImmutableMessage{first, batch[1], batch[3], upsert}, seg.Data.InsertMessages)
		} else {
			require.Empty(t, seg.Data.InsertMessages)
		}
	}
	drop := message.NewDropPartitionMessageBuilderV1().WithVChannel("v1").WithHeader(&message.DropPartitionMessageHeader{CollectionId: 1, PartitionId: 10}).
		WithBody(&message.DropPartitionRequest{}).MustBuildMutable().WithTimeTick(44).IntoImmutableMessage(walimplstest.NewTestMessageID(44))
	q.buffer.Observe([]message.ImmutableMessage{drop}, 44)
	q.Observe([]message.ImmutableMessage{drop}, 44)
	require.NoError(t, capture())
	require.Len(t, view.SegmentSnapshot.Segments, 1)
	require.EqualValues(t, 3, view.SegmentSnapshot.Segments[0].SegmentID)
	end := message.NewDropCollectionMessageBuilderV1().WithVChannel("v1").WithHeader(&message.DropCollectionMessageHeader{CollectionId: 1}).
		WithBody(&message.DropCollectionRequest{}).MustBuildMutable().WithTimeTick(45).IntoImmutableMessage(walimplstest.NewTestMessageID(45))
	q.buffer.Observe([]message.ImmutableMessage{end}, 45)
	q.Observe([]message.ImmutableMessage{end}, 45)
	require.ErrorIs(t, capture(), merr.ErrServiceNotReady)
	require.True(t, writer.Module("v1").IsActive())
	require.Len(t, writer.Module("v1").segments, 2)
	require.EqualValues(t, 30, writer.Module("v1").vchannelView.AssignmentMeta().CheckpointTimeTick)
}

func TestReplicaWriterWaitAndAssignmentOrdering(t *testing.T) {
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(30), 30)
	defer q.Close()
	seal := replicaTestSegment(1, 10, 3)
	seal.CheckpointTimeTick = 50
	later := replicaTestSegment(2, 10, 5)
	later.CheckpointTimeTick = 80
	writer := newReplicaWriter(t, q, restoreSchemaTestMeta(), 40, walsummary.NewManager(walsummary.ManagerConfig{}), seal, later)
	defer q.BindWriter(writer)()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	canceled, stop := context.WithCancel(ctx)
	stop()
	require.ErrorIs(t, q.capture(canceled, replicaTestMeta(2), nil), context.Canceled)
	var covered atomic.Int64
	require.ErrorIs(t, q.syncAssignments(canceled, "v1", &covered, 3, nil), context.Canceled)
	capture := make(chan error, 1)
	var view walview.VChannelWALView
	go func() { capture <- q.capture(ctx, replicaTestMeta(2), func(v walview.VChannelWALView) { view = v }) }()
	select {
	case <-time.After(25 * time.Millisecond):
	case err := <-capture:
		t.Fatalf("capture passed WAL frontier early %v", err)
	}
	q.buffer.Observe(nil, 50)
	q.Observe(nil, 50)
	require.ErrorIs(t, q.syncAssignments(ctx, "v1", &covered, 3, func(walview.VChannelResourceEvent) bool { return false }), context.Canceled)
	require.Zero(t, covered.Load())
	var sent atomic.Int64
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			err := q.syncAssignments(ctx, "v1", &covered, 3, func(e walview.VChannelResourceEvent) bool { sent.Add(e.SegmentSealed.SegmentID); return true })
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, sent.Load())
	require.EqualValues(t, 3, covered.Load())
	select {
	case err := <-capture:
		t.Fatalf("capture ignored later segment checkpoint %v", err)
	default:
	}
	q.buffer.Observe(nil, 80)
	q.Observe(nil, 80)
	require.NoError(t, <-capture)
	require.EqualValues(t, 80, view.BaseGrowingTimeTick)
	writer.ObserveProgress(90)
	go func() { capture <- q.capture(ctx, replicaTestMeta(2), func(v walview.VChannelWALView) { view = v }) }()
	select {
	case <-time.After(25 * time.Millisecond):
	case err := <-capture:
		t.Fatalf("capture ignored writer progress %v", err)
	}
	q.buffer.Observe(nil, 90)
	q.Observe(nil, 90)
	require.NoError(t, <-capture)
	require.EqualValues(t, 90, view.BaseGrowingTimeTick)
}

func TestReplicaWriterSyncsMissingSealFromMemory(t *testing.T) {
	ctx := t.Context()
	channel := restoreSchemaTestMeta()
	catalog := &replicaSealTestCatalog{channel: channel}
	catalog.assignments.Store([]*streamingpb.SegmentAssignmentMeta(nil))
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	q := NewReplicaQueries(ctx, "p", replica.NewBuffer(30), 30)
	defer q.Close()
	writer := newReplicaWriter(t, q, channel, 30, nil)
	detach := q.BindWriter(writer)
	q.SetWriter(true)

	var view walview.VChannelWALView
	require.NoError(t, q.captureView(ctx, replicaTestMeta(1), captureMetadata, func(v walview.VChannelWALView) { view = v }))
	require.NotNil(t, view.EnqueueSegmentSeals)
	future := replicaTestSegment(100, 10, 3)
	future.CheckpointTimeTick = 40
	lower := replicaTestSegment(101, 10, 2)
	module := writer.Module("v1")
	module.mu.Lock()
	for _, assignment := range []*streamingpb.SegmentAssignmentMeta{future, lower} {
		module.segments[assignment.SegmentId] = segment.NewSegmentViewFromMetaWithConfig(assignment, nil, module.segmentViewConfig())
	}
	module.mu.Unlock()

	var sealed []walview.SegmentSealedEvent
	enqueue := func(e walview.VChannelResourceEvent) bool {
		sealed = append(sealed, *e.SegmentSealed)
		return true
	}
	require.NoError(t, view.EnqueueSegmentSeals(ctx, []int64{100}, enqueue))
	require.Empty(t, sealed, "writer seal cannot overtake the local WAL")
	q.Observe(nil, 40)
	require.NoError(t, view.EnqueueSegmentSeals(ctx, []int64{100}, enqueue))
	require.Equal(t, []walview.SegmentSealedEvent{
		{SegmentID: 100, VChannel: "v1", SealedAtDataVersion: qviews.DataVersion{StreamingVersion: 3}},
	}, sealed)
	require.NoError(t, view.SyncShardAssignments(ctx, 2, enqueue))
	require.Len(t, sealed, 2)
	require.EqualValues(t, 101, sealed[1].SegmentID, "an individual future seal does not advance coverage")
	require.Zero(t, catalog.reads.Load())

	detach()
	q.SetWriter(false)
	catalog.assignments.Store([]*streamingpb.SegmentAssignmentMeta{future})
	require.NoError(t, view.EnqueueSegmentSeals(ctx, []int64{100}, enqueue))
	require.EqualValues(t, 1, catalog.reads.Load())
	require.Len(t, sealed, 3)
	require.Equal(t, sealed[0], sealed[2])
}

func TestReplicaWriterFallback(t *testing.T) {
	checkReads := mockReplicaCatalog(t, restoreSchemaTestMeta())
	for i, name := range []string{"unbound", "missing module", "removed", "no summary", "truncated", "missing view"} {
		t.Run(name, func(t *testing.T) {
			q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(30), 30)
			defer q.Close()
			vc := restoreSchemaTestMeta()
			summary := walsummary.NewManager(walsummary.ManagerConfig{})
			observed := uint64(30)
			switch name {
			case "missing module":
				vc.Vchannel = "v2"
			case "no summary":
				summary = nil
			case "truncated":
				observed = 29
			}
			writer := newReplicaWriter(t, q, vc, observed, summary)
			switch name {
			case "removed":
				writer.Module("v1").removed = true
			case "missing view":
				writer.Module("v1").vchannelView = nil
			case "no summary":
				require.True(t, writer.SummaryStream() == nil)
			}
			if name != "unbound" {
				defer q.BindWriter(writer)()
			}
			var view walview.VChannelWALView
			require.NoError(t, q.capture(t.Context(), replicaTestMeta(1), func(v walview.VChannelWALView) { view = v }))
			require.EqualValues(t, 30, view.BaseGrowingTimeTick)
			require.NotSame(t, writer.queryTransformLogStream, view.TransformLogStream)
			require.NoError(t, view.TransformLogStream.Close())
			checkReads(i + 1)
			if name == "removed" || name == "missing module" {
				var covered atomic.Int64
				handled, err := q.trySyncAssignmentsFromWriter(t.Context(), "v1", &covered, 1, nil)
				require.NoError(t, err)
				require.False(t, handled)
			}
		})
	}
}

func TestReplicaWriterClosingAndVersionFloor(t *testing.T) {
	checkReads := mockReplicaCatalog(t, restoreSchemaTestMeta())
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(40), 40)
	defer q.Close()
	vc := restoreSchemaTestMeta()
	vc.SegmentDataVersionSummary = &viewpb.DataVersion{StreamingVersion: 2}
	writer := newReplicaWriter(t, q, vc, 40, walsummary.NewManager(walsummary.ManagerConfig{}), replicaTestSegment(1, 10, 0))
	defer q.BindWriter(writer)()
	source := writer.Module("v1").vchannelView
	require.ErrorIs(t, q.capture(t.Context(), replicaTestMeta(1), nil), merr.ErrServiceNotReady)
	source.beginDropLocked(10, 35)
	require.NoError(t, q.capture(t.Context(), replicaTestMeta(2), func(v walview.VChannelWALView) {
		require.Empty(t, v.SegmentSnapshot.Segments)
		require.EqualValues(t, 40, v.DeleteReplayStartAfterTimeTick)
	}))
	source.beginDropLocked(0, 36)
	require.ErrorIs(t, q.capture(t.Context(), replicaTestMeta(2), nil), merr.ErrServiceNotReady)
	checkReads(0)
}

func replicaGrowingMeta(channel string) *streamingpb.VChannelMeta {
	vc := restoreSchemaTestMeta()
	vc.Vchannel = channel
	schema := mock_segcore.GenTestCollectionSchema("rw-query", schemapb.DataType_Int64, false)
	schema.Version = 1
	vc.CollectionInfo.Schemas[1].Schema = schema
	return vc
}

func registerReplicaGrowingManager(q *ReplicaQueries, channel string) *queryresource.Manager {
	mgr := queryresource.NewManager(queryresource.Config{
		Dispatcher: q.dispatch, Scheduler: nodescheduler.Get(), CaptureView: q.capture,
		NewAssignmentCheck: q.newAssignmentCheck, RetryFailedPreparation: q.RetryFailedPreparation,
		Builders: []queryresource.QueryRuntimeModuleBuilder{queryresource.NewGrowingRuntimeModuleBuilder(nil)},
	})
	q.active.Insert(channel, &queryChannel{resources: mgr, refs: make(map[qviews.QueryViewKey]*snview.AcquireResource)})
	return mgr
}

func TestReplicaWriterSummaryIsolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	q := NewReplicaQueries(ctx, "p", replica.NewBuffer(40), 40)
	summary := newTestSummaryManager(t, &recordingVChannelScheduler{})
	var finalized bool
	observeSummaryDelete(t, summary, "v2", 39, &finalized)
	segB := replicaTestSegment(2, 10, 0)
	segB.Vchannel = "v2"
	writer, err := NewPChannelRecoveryManager(PChannelManagerConfig{
		PChannel: q.channel, QueryRetention: q, InitialObservedTimeTick: 40, SummaryManager: summary,
		Runtime:       moduleapi.Runtime{Scheduler: &recordingVChannelScheduler{}},
		VChannelMetas: map[string]*streamingpb.VChannelMeta{"v1": replicaGrowingMeta("v1"), "v2": replicaGrowingMeta("v2")},
		Segments:      map[int64]*streamingpb.SegmentAssignmentMeta{1: replicaTestSegment(1, 10, 0), 2: segB},
	})
	require.NoError(t, err)
	defer writer.Close()
	defer q.BindWriter(writer)()
	q.SetWriter(true)

	// B has read its Delete but needs coverage through 40. Fail A while
	// B's subscription is still waiting for the same writer to advance.
	readingB := make(chan struct{})
	var failA, replayedA atomic.Bool
	failA.Store(true)
	var read func(*walsummary.Manager, context.Context, string, uint64, uint64, walsummary.ReadLimits) (walsummary.TransformBatch, error)
	patch := mockey.Mock((*walsummary.Manager).ReadTransform).Origin(&read).To(func(m *walsummary.Manager, ctx context.Context, vc string, after, through uint64, limits walsummary.ReadLimits) (walsummary.TransformBatch, error) {
		if m == summary && vc == "v1" && failA.Load() {
			return walsummary.TransformBatch{}, merr.ErrIoPermissionDenied
		}
		batch, err := read(m, ctx, vc, after, through, limits)
		if m == summary && len(batch.Entries) > 0 {
			switch vc {
			case "v1":
				replayedA.Store(batch.Entries[0].GetTimeTick() == 40)
			case "v2":
				close(readingB)
			}
		}
		return batch, err
	}).Build()
	defer patch.UnPatch()
	defer q.Close()
	acquire := func(vc string) <-chan bool {
		registerReplicaGrowingManager(q, vc)
		meta := replicaTestMeta(1)
		meta.Vchannel = vc
		key := qviews.QueryViewKey{ShardID: qviews.NewShardIDFromQVMeta(meta), QueryViewVersion: qviews.FromProtoQueryViewVersion(meta.Version)}
		ready := make(chan bool, 1)
		q.Acquire(snview.AcquireResource{Key: key, Meta: meta, OnReady: func() { ready <- true }, OnUnrecoverable: func() { ready <- false }})
		return ready
	}
	readyB := acquire("v2")
	select {
	case <-readingB:
	case <-ctx.Done():
		t.Fatal("v2 did not read its Delete")
	}
	var view walview.VChannelWALView
	require.NoError(t, q.capture(ctx, replicaTestMeta(1), func(v walview.VChannelWALView) { view = v }))
	runtime, err := growingruntime.SnapshotBuilder{}.NewRuntime()
	require.NoError(t, err)
	defer runtime.Close()
	require.ErrorIs(t, runtime.Prepare(ctx, view), merr.ErrIoPermissionDenied)
	require.ErrorIs(t, view.TransformLogStream.Error(), merr.ErrIoPermissionDenied)

	observeSummaryDelete(t, summary, "v1", 40, &finalized)
	expectReplicaAdmission(t, readyB, true)
	failA.Store(false)
	expectReplicaAdmission(t, acquire("v1"), true)
	require.True(t, replayedA.Load(), "the rebuilt shard must read its Delete")
	require.ErrorIs(t, view.TransformLogStream.Error(), merr.ErrIoPermissionDenied)
}

func TestReplicaWriterDemotion(t *testing.T) {
	vc := replicaGrowingMeta("v1")
	checkReads := mockReplicaCatalog(t, vc)
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(30), 30)
	defer q.Close()
	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	writer := newReplicaWriter(t, q, vc, 30, summary, replicaTestSegment(1, 10, 0))
	detach := q.BindWriter(writer)
	q.SetWriter(true)
	mgr := registerReplicaGrowingManager(q, "v1")
	reading := make(chan struct{}, 1)
	var read func(*walsummary.Manager, context.Context, string, uint64, uint64, walsummary.ReadLimits) (walsummary.TransformBatch, error)
	patch := mockey.Mock((*walsummary.Manager).ReadTransform).Origin(&read).To(func(m *walsummary.Manager, ctx context.Context, vc string, after, through uint64, limits walsummary.ReadLimits) (walsummary.TransformBatch, error) {
		batch, err := read(m, ctx, vc, after, through, limits)
		if m == summary {
			select {
			case reading <- struct{}{}:
			default:
			}
		}
		return batch, err
	}).Build()
	defer patch.UnPatch()
	meta := replicaTestMeta(1)
	key := qviews.QueryViewKey{ShardID: qviews.NewShardIDFromQVMeta(meta), QueryViewVersion: qviews.FromProtoQueryViewVersion(meta.Version)}
	ready := make(chan bool, 1)
	q.Acquire(snview.AcquireResource{Key: key, Meta: meta, OnReady: func() { ready <- true }, OnUnrecoverable: func() { ready <- false }})
	select {
	case <-reading:
	case <-time.After(5 * time.Second):
		t.Fatal("writer did not start bounded replay")
	}
	stream := writer.SummaryStream()
	events := make(writerReplayEvents, 1)
	opt := wal.TransformLogSubscriptionOption{VChannel: "v1", EndTimeTick: 30, Handler: events}
	sub, err := stream.Subscribe(t.Context(), opt)
	require.NoError(t, err)
	defer sub.Close()
	checkReads(0)
	detach()
	writer.Close()
	q.SetWriter(false)
	select {
	case _, open := <-events:
		require.False(t, open)
	case <-time.After(5 * time.Second):
		t.Fatal("demotion did not cancel the active replay")
	}
	require.ErrorIs(t, stream.Error(), context.Canceled)
	_, err = writer.SummaryStream().Subscribe(t.Context(), opt)
	require.ErrorIs(t, err, context.Canceled)
	expectReplicaAdmission(t, ready, true)
	checkReads(1)
	runtime, ok := mgr.QueryRuntime(key)
	require.True(t, ok)
	next := newReplicaWriter(t, q, vc, 30, walsummary.NewManager(walsummary.ManagerConfig{}))
	detach = q.BindWriter(next)
	q.SetWriter(true)
	require.NoError(t, q.capture(t.Context(), meta, func(v walview.VChannelWALView) {
		require.IsType(t, &walsummary.Stream{}, v.TransformLogStream)
		require.NoError(t, v.TransformLogStream.Error())
	}))
	checkReads(1)
	detach()
	next.Close()
	q.SetWriter(false)
	current, ok := mgr.QueryRuntime(key)
	require.True(t, ok)
	require.Same(t, runtime, current)
	q.Observe(nil, 31)
	require.NoError(t, current.PrepareQueryView(t.Context()))
}

func TestReplicaWriterProgress(t *testing.T) {
	var absent *PChannelRecoveryManager
	require.NoError(t, absent.ObserveMessage(t.Context(), nil))
	_, err := NewPChannelRecoveryManager(PChannelManagerConfig{})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	invalid := replicaTestSegment(1, 10, 0)
	invalid.State = streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_SEALED
	invalid.SchemaVersion = 99
	_, err = NewPChannelRecoveryManager(PChannelManagerConfig{
		PChannel: "p", VChannelMetas: map[string]*streamingpb.VChannelMeta{"v1": restoreSchemaTestMeta()},
		Segments: map[int64]*streamingpb.SegmentAssignmentMeta{1: invalid},
	})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(30), 30)
	defer q.Close()
	writer := newReplicaWriter(t, q, restoreSchemaTestMeta(), 30, walsummary.NewManager(walsummary.ManagerConfig{}))
	owner := message.NewOwnedImmutableMessage(replicaInsert(31, 1), nil)
	defer owner.Release()
	dispatch := owner.Clone()
	defer dispatch.Release()
	failure := mockey.Mock((*VChannelRecoveryModule).ObserveMessage).Return(true, io.ErrUnexpectedEOF).Build()
	defer failure.UnPatch()
	require.ErrorIs(t, writer.ObserveMessage(t.Context(), dispatch), io.ErrUnexpectedEOF)
	require.EqualValues(t, 30, writer.ObservedTimeTick())
	var wg sync.WaitGroup
	for tt := uint64(31); tt <= 90; tt++ {
		wg.Go(func() { writer.ObserveProgress(tt) })
	}
	wg.Wait()
	require.EqualValues(t, 90, writer.ObservedTimeTick())
}

func TestReplicaWriterRecreateFromDelta(t *testing.T) {
	header := &message.CreateCollectionMessageHeader{CollectionId: 1, PartitionIds: []int64{10}}
	body := &message.CreateCollectionRequest{CollectionID: 1, PartitionIDs: []int64{10}, CollectionSchema: &schemapb.CollectionSchema{Name: "recreated", Version: 1}}
	for _, msg := range []message.ImmutableMessage{
		message.NewCreateCollectionMessageBuilderV1().WithVChannel("v1").WithHeader(header).WithBody(body).
			MustBuildMutable().WithTimeTick(31).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(31)),
		message.NewRestoreSnapshotMessageBuilderV2().WithVChannel("v1").WithHeader(&message.RestoreSnapshotMessageHeader{CollectionId: 1}).
			WithBody(&message.RestoreSnapshotMessageBody{CollectionHeader: header, Collection: body}).
			MustBuildMutable().WithTimeTick(31).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(31)),
	} {
		t.Run(msg.MessageType().String(), func(t *testing.T) {
			q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(30), 30)
			defer q.Close()
			vc := restoreSchemaTestMeta()
			vc.State = streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED
			writer := newReplicaWriter(t, q, vc, 30, walsummary.NewManager(walsummary.ManagerConfig{}))
			defer q.BindWriter(writer)()
			q.buffer.Observe([]message.ImmutableMessage{msg}, 31)
			q.Observe([]message.ImmutableMessage{msg}, 31)
			var view walview.VChannelWALView
			require.NoError(t, q.capture(t.Context(), replicaTestMeta(1), func(v walview.VChannelWALView) { view = v }))
			require.Equal(t, "recreated", view.Schema.Name)
			require.False(t, writer.Module("v1").IsActive())
		})
	}
}

func TestReplicaWriterConcurrentCapture(t *testing.T) {
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(30), 30)
	defer q.Close()
	writer := newReplicaWriter(t, q, restoreSchemaTestMeta(), 30, walsummary.NewManager(walsummary.ManagerConfig{}), replicaTestSegment(1, 10, 0))
	defer q.BindWriter(writer)()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	messages := make(chan message.ImmutableMessage, 8)
	var wg sync.WaitGroup
	wg.Go(func() {
		defer close(messages)
		for tick := uint64(31); tick <= 100; tick++ {
			msg := replicaInsert(tick, 1)
			batch := []message.ImmutableMessage{msg}
			q.buffer.Observe(batch, tick)
			messages <- msg
			q.Observe(batch, tick)
		}
	})
	wg.Go(func() {
		for msg := range messages {
			owner := message.NewOwnedImmutableMessage(msg, nil)
			retained := owner.Clone()
			if err := writer.ObserveMessage(ctx, retained); err != nil {
				t.Error(err)
			}
			retained.Release()
			owner.Release()
		}
	})
	check := func() {
		var view walview.VChannelWALView
		require.NoError(t, q.capture(ctx, replicaTestMeta(1), func(v walview.VChannelWALView) { view = v }))
		require.Len(t, view.SegmentSnapshot.Segments, 1)
		inserts := view.SegmentSnapshot.Segments[0].Data.InsertMessages
		require.Len(t, inserts, int(view.BaseGrowingTimeTick-30))
		for i, msg := range inserts {
			require.Equal(t, uint64(i+31), msg.TimeTick())
		}
	}
	for range 20 {
		check()
	}
	wg.Wait()
	require.EqualValues(t, 100, writer.ObservedTimeTick())
	check()
}

func TestReplicaWriterCaptureScopes(t *testing.T) {
	ctx := t.Context()
	vc := restoreSchemaTestMeta()
	checkReads := mockReplicaCatalog(t, vc)
	catalog := resource.Resource().StreamingNodeCatalog()
	targeted := mockey.Mock(mockey.GetMethod(catalog, "GetVChannelWithSchemas")).Return(vc, nil).Build()
	defer targeted.UnPatch()
	q := NewReplicaQueries(ctx, "p", replica.NewBuffer(30), 30)
	defer q.Close()
	writer := newReplicaWriter(t, q, vc, 30, nil, replicaTestSegment(1, 10, 0))
	defer q.BindWriter(writer)()
	streams := mockey.Mock((*PChannelRecoveryManager).SummaryStream).Build()
	defer streams.UnPatch()
	snapshots := mockey.Mock((*segment.SegmentView).ReplicaSnapshot).Build()
	defer snapshots.UnPatch()

	meta := replicaTestMeta(1)
	var base walview.VChannelWALView
	require.NoError(t, q.captureView(ctx, meta, captureMetadata, func(v walview.VChannelWALView) { base = v }))
	require.Nil(t, base.TransformLogStream)
	require.Len(t, base.SegmentSnapshot.Segments, 1)
	require.NotNil(t, base.SyncShardAssignments)
	require.NotNil(t, base.CaptureQueryViewWithContext)
	require.NotNil(t, base.CaptureQueryMetadata)
	require.NotNil(t, base.CaptureReadSchema)
	require.Equal(t, 1, snapshots.Times())

	// A schema refresh needs the DDL from the suffix, but no segment data.
	batch := []message.ImmutableMessage{
		replicaInsert(31, 1),
		message.NewSchemaChangeMessageBuilderV2().WithVChannel("v1").WithHeader(&message.SchemaChangeMessageHeader{CollectionId: 1}).
			WithBody(&message.SchemaChangeMessageBody{Schema: &schemapb.CollectionSchema{Version: 2}}).MustBuildMutable().WithTimeTick(32).IntoImmutableMessage(walimplstest.NewTestMessageID(32)),
	}
	q.buffer.Observe(batch, 32)
	q.Observe(batch, 32)
	next := replicaTestMeta(1)
	next.SchemaVersion = 2
	var schema walview.VChannelWALView
	require.True(t, base.CaptureReadSchema(ctx, next, func(v walview.VChannelWALView) { schema = v }))
	require.Equal(t, "p", schema.PChannel)
	require.EqualValues(t, 2, schema.Schema.GetVersion())
	require.Empty(t, schema.SegmentSnapshot)
	require.Nil(t, schema.TransformLogStream)
	require.Nil(t, schema.SyncShardAssignments)
	require.Nil(t, schema.WithResourceEventLock)
	require.Nil(t, schema.CaptureQueryViewWithContext)
	require.Nil(t, schema.CaptureQueryMetadata)
	require.Nil(t, schema.CaptureReadSchema)
	require.Equal(t, 1, snapshots.Times(), "schema refresh must skip segment snapshots")

	var metadata walview.VChannelWALView
	require.True(t, base.CaptureQueryMetadata(ctx, next, func(v walview.VChannelWALView) { metadata = v }))
	require.EqualValues(t, 2, metadata.Schema.GetVersion())
	require.Nil(t, metadata.TransformLogStream)
	require.Len(t, metadata.SegmentSnapshot.Segments, 1)
	require.Len(t, metadata.SegmentSnapshot.Segments[0].Data.InsertMessages, 1)
	require.Equal(t, 2, snapshots.Times())
	require.Zero(t, streams.Times())
	require.Zero(t, targeted.Times())
	checkReads(0)
}

func TestReplicaWriterCanceledBeforeInstall(t *testing.T) {
	q := NewReplicaQueries(t.Context(), "p", replica.NewBuffer(30), 30)
	defer q.Close()
	writer := newReplicaWriter(t, q, restoreSchemaTestMeta(), 30, nil)
	defer q.BindWriter(writer)()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// Cancel after the WAL wait, while the view is being built.
	stop := cancel
	defer mockey.Mock(buildReplicaView).To(func(context.Context, *viewpb.QueryViewMeta, *VChannelView, map[int64]*streamingpb.SegmentAssignmentMeta, []message.ImmutableMessage, uint64) (walview.VChannelWALView, error) {
		stop()
		return walview.VChannelWALView{}, nil
	}).Build().UnPatch()
	install := func(walview.VChannelWALView) { t.Fatal("installed a canceled capture") }
	require.ErrorIs(t, q.captureView(ctx, replicaTestMeta(1), captureSchema, install), context.Canceled)
	stop = q.cancel
	require.ErrorIs(t, q.captureView(t.Context(), replicaTestMeta(1), captureMetadata, install), context.Canceled)
}
