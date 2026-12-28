package idf

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRetainedOracleIgnoresDroppedFunctionInLiveWrites(t *testing.T) {
	id := rmq.NewRmqID(1)
	splitMsg := message.NewFlushMessageBuilderV2().
		WithVChannel("p0_1v0").
		WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 2, SegmentId: 101}).
		WithBody(&message.FlushMessageBody{}).
		MustBuildMutable().WithLastConfirmed(id).WithTimeTick(10).IntoImmutableMessage(id)
	sr := &schemaRefresh{timeTick: 100}
	require.False(t, sr.includes(walview.VChannelResourceEvent{Message: splitMsg}))
	require.True(t, sr.includes(walview.VChannelResourceEvent{Message: splitMsg, FromSplitSource: true}))

	schema := &schemapb.CollectionSchema{Version: 1, Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
		{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
		{FieldID: 103, Name: "other_text", DataType: schemapb.DataType_VarChar},
		{FieldID: 104, Name: "other_sparse", DataType: schemapb.DataType_SparseFloatVector},
		{FieldID: 105, Name: "removed_required_column", DataType: schemapb.DataType_Int64},
	}, Functions: []*schemapb.FunctionSchema{
		{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{101}, OutputFieldIds: []int64{102}},
		{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{103}, OutputFieldIds: []int64{104}},
	}}
	r, err := newOracleRuntime(t.Context(), nil, walview.VChannelWALView{
		Schema: schema, RequiredFields: testRequiredFields(schema), WriteSchema: schema,
		SegmentSnapshot: walview.VisibleSegmentSnapshot{DataVersion: qviews.DataVersion{StreamingVersion: 1}},
	}, nil, true)
	require.NoError(t, err)
	defer r.Close()
	insert := func(segmentID int64, tick uint64, both bool) message.ImmutableMessage {
		original := message.MustAsImmutableInsertMessageV1(bm25Insert(t, segmentID, 2, tick))
		body := proto.Clone(original.MustBody()).(*msgpb.InsertRequest)
		otherText := proto.Clone(body.FieldsData[0]).(*schemapb.FieldData)
		otherText.FieldId = 103
		otherSparse := proto.Clone(body.FieldsData[1]).(*schemapb.FieldData)
		otherSparse.FieldId = 104
		if !both {
			body.FieldsData = nil
		}
		body.FieldsData = append(body.FieldsData, otherText, otherSparse)
		return message.NewInsertMessageBuilderV1().WithVChannel("v1").WithHeader(original.Header()).WithBody(body).
			MustBuildMutable().WithTimeTick(tick).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(int64(tick)))
	}
	require.NoError(t, r.ApplyLiveEvent(t.Context(), walview.VChannelResourceEvent{Message: insert(20, 10, true)}))
	require.EqualValues(t, 1, r.growingStore.segments[20].stats[102].NumRow())
	next := proto.Clone(schema).(*schemapb.CollectionSchema)
	next.Version = 2
	next.Fields = next.Fields[2:4]
	next.Functions = next.Functions[1:]
	alter := message.NewAlterCollectionMessageBuilderV2().WithVChannel("v1").WithHeader(&message.AlterCollectionMessageHeader{
		CollectionId: 1, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionSchema}},
	}).WithBody(&message.AlterCollectionMessageBody{Updates: &messagespb.AlterCollectionMessageUpdates{Schema: next}}).
		MustBuildMutable().WithTimeTick(11).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(11))
	require.NoError(t, r.ApplyLiveEvent(t.Context(), walview.VChannelResourceEvent{Message: alter}))
	raw := insert(21, 12, false)
	before := proto.Clone(message.MustAsImmutableInsertMessageV1(raw).MustBody())
	require.NoError(t, r.ApplyLiveEvent(t.Context(), walview.VChannelResourceEvent{Message: raw}))
	require.EqualValues(t, 1, r.schema.GetVersion(), "read semantics cannot follow the write frontier")
	require.EqualValues(t, 1, r.growingStore.segments[20].stats[102].NumRow(), "old contribution remains retained")
	require.Zero(t, r.growingStore.segments[21].stats[102].NumRow(), "removed function cannot consume new writes")
	require.EqualValues(t, 1, r.growingStore.segments[21].stats[104].NumRow(), "unchanged function continues consuming")
	require.True(t, proto.Equal(before, message.MustAsImmutableInsertMessageV1(raw).MustBody()))
	recovered, err := newOracleRuntime(t.Context(), &Provider{}, walview.VChannelWALView{
		Schema: schema, RequiredFields: testRequiredFields(schema), WriteSchema: next,
		SegmentSnapshot: walview.VisibleSegmentSnapshot{Segments: []walview.VisibleSegment{
			{SegmentID: 20, PartitionID: 10, Schema: schema, Data: walview.SegmentSnapshotData{InsertMessages: []message.ImmutableMessage{insert(20, 10, true)}}},
			{SegmentID: 21, PartitionID: 10, Schema: next, Data: walview.SegmentSnapshotData{InsertMessages: []message.ImmutableMessage{raw}}},
		}},
	}, nil, true)
	require.NoError(t, err)
	defer recovered.Close()
	require.EqualValues(t, 1, recovered.growingStore.segments[20].stats[102].NumRow())
	require.Zero(t, recovered.growingStore.segments[21].stats[102].NumRow())
	require.EqualValues(t, 1, recovered.growingStore.segments[21].stats[104].NumRow())
}

func TestIDFOracleSplitSourceDrainedReplaySkipAndSchemaRefreshFilter(t *testing.T) {
	ctx := t.Context()
	id := rmq.NewRmqID(1)
	msg30 := message.NewFlushMessageBuilderV2().WithVChannel("p0_1v0").
		WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 101}).
		WithBody(&message.FlushMessageBody{}).MustBuildMutable().WithLastConfirmed(id).WithTimeTick(30).IntoImmutableMessage(id)
	msg31 := message.NewFlushMessageBuilderV2().WithVChannel("p0_1v0").
		WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 101}).
		WithBody(&message.FlushMessageBody{}).MustBuildMutable().WithLastConfirmed(id).WithTimeTick(31).IntoImmutableMessage(id)

	dv51 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 1}
	dv52 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 2}
	dv53 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 3}

	sr := &schemaRefresh{timeTick: 100, splitSourceTimeTick: 30, version: dv51}
	require.False(t, sr.includes(walview.VChannelResourceEvent{Message: msg30, FromSplitSource: true}))
	require.True(t, sr.includes(walview.VChannelResourceEvent{Message: msg31, FromSplitSource: true}))
	require.True(t, sr.includes(walview.VChannelResourceEvent{SplitSourceDrained: &walview.SplitSourceDrainedEvent{DataVersion: dv52}, FromSplitSource: true}))

	schema := fieldTestSchema(1, 102)
	// Snapshot segment 501 has CheckpointTimeTick=25, plus an already-checkpointed tail insert at 20 (skipped) and uncheckpointed 30 (applied).
	r, err := newOracleRuntime(ctx, &Provider{}, walview.VChannelWALView{
		CollectionID:   1,
		VChannel:       "p1_1v1",
		Schema:         schema,
		WriteSchema:    schema,
		RequiredFields: testRequiredFields(schema),
		SegmentSnapshot: walview.VisibleSegmentSnapshot{
			DataVersion: dv51,
			Segments: []walview.VisibleSegment{{
				SegmentID:       501,
				PartitionID:     10,
				Schema:          schema,
				FromSplitSource: true,
				Assignment: &streamingpb.SegmentAssignmentMeta{
					SegmentId:          501,
					PartitionId:        10,
					CheckpointTimeTick: 25,
					Stat:               &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 10},
				},
				Data: walview.SegmentSnapshotData{
					InsertMessages: []message.ImmutableMessage{
						bm25Insert(t, 501, 2, 20), // <= CheckpointTimeTick(25): must skip
						bm25Insert(t, 501, 4, 30), // > CheckpointTimeTick(25): must apply
					},
				},
			}},
		},
	}, nil, true)
	require.NoError(t, err)
	defer r.Close()

	require.EqualValues(t, 1, r.growingStore.segments[501].stats[102].NumRow())
	require.True(t, r.growingStore.segments[501].fromSplitSource)

	// Live replay at <= CheckpointTimeTick(25) must also be skipped without error or double-counting.
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 501, 2, 25), FromSplitSource: true}))
	require.EqualValues(t, 1, r.growingStore.segments[501].stats[102].NumRow())

	// Local segment 601 created at P_target tick 100; P_target ManualFlush at 150 flushes 601 but MUST NOT flush P_source 501.
	createLocal := message.NewCreateSegmentMessageBuilderV2().WithVChannel("p1_1v1").
		WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 601}).
		WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().WithLastConfirmed(id).WithTimeTick(100).IntoImmutableMessage(id)
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: createLocal}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 601, 6, 110)}))
	manualFlush := message.NewManualFlushMessageBuilderV2().WithVChannel("p1_1v1").
		WithHeader(&message.ManualFlushMessageHeader{CollectionId: 1}).
		WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable().WithLastConfirmed(id).WithTimeTick(150).IntoImmutableMessage(id)
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: manualFlush}))
	require.False(t, r.growingStore.segments[501].flushed, "P_target ManualFlush must not mark P_source growing segment flushed")
	require.True(t, r.growingStore.segments[601].flushed)

	// Live FromSplitSource CreateSegment(502) + Insert(502) also marks 502 fromSplitSource.
	createSplit502 := message.NewCreateSegmentMessageBuilderV2().WithVChannel("p0_1v0").
		WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 502}).
		WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().WithLastConfirmed(id).WithTimeTick(40).IntoImmutableMessage(id)
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: createSplit502, FromSplitSource: true}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 502, 8, 45), FromSplitSource: true}))
	require.True(t, r.growingStore.segments[502].fromSplitSource)

	// SplitSourceDrained at dv53 drain-seals 501 & 502 at dv53 without touching local 601; earlier dv52 tightens them to dv52.
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SplitSourceDrained: &walview.SplitSourceDrainedEvent{DataVersion: dv53},
		FromSplitSource:    true,
	}))
	require.NotNil(t, r.growingStore.segments[501].sealedAt)
	require.Equal(t, dv53, *r.growingStore.segments[501].sealedAt)
	require.Nil(t, r.growingStore.segments[601].sealedAt)

	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SplitSourceDrained: &walview.SplitSourceDrainedEvent{DataVersion: dv52},
		FromSplitSource:    true,
	}))
	require.Equal(t, dv52, *r.growingStore.segments[501].sealedAt)
	// Late SegmentSealed at higher dv53 does not widen drain-sealed 502 past dv52.
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 502, SealedAtDataVersion: dv53},
	}))
	require.Equal(t, dv52, *r.growingStore.segments[502].sealedAt)

	// Advancing lazy oracle to dv52 cleans up drain-sealed 501 & 502 while retaining local 601.
	require.NoError(t, r.PrepareDataVersion(ctx, dv52))
	require.NotContains(t, r.growingStore.segments, int64(501))
	require.NotContains(t, r.growingStore.segments, int64(502))
	require.Contains(t, r.growingStore.segments, int64(601))
}

func TestGrowingBM25StatsRejectIncompleteOutput(t *testing.T) {
	original := message.MustAsImmutableInsertMessageV1(bm25Insert(t, 20, 2))
	body := proto.Clone(original.MustBody()).(*msgpb.InsertRequest)
	body.NumRows = 2
	raw := message.NewInsertMessageBuilderV1().WithVChannel("v1").WithHeader(original.Header()).WithBody(body).
		MustBuildMutable().WithTimeTick(10).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(10))
	insert := walview.SegmentInsertMessage{RowsReader: func() messageutil.InsertRowsReader { rows, _, _ := messageutil.AsInsertRowsReader(raw); return rows }(), Assignment: original.Header().GetPartitions()[0]}
	stats := bm25Stats{}
	stats.getOrCreate(102)
	require.ErrorIs(t, (&oracleRuntime{}).collectGrowingInsertStats(t.Context(), stats, insert), merr.ErrDataIntegrity)
	require.Zero(t, stats[102].NumRow())
}

func TestGrowingStatsMaterializesOnlyRequiredBM25(t *testing.T) {
	original := message.MustAsImmutableInsertMessageV1(bm25Insert(t, 20, 2))
	body := proto.Clone(original.MustBody()).(*msgpb.InsertRequest)
	body.FieldsData = body.FieldsData[:1]
	raw := message.NewInsertMessageBuilderV1().WithVChannel("v1").WithHeader(original.Header()).WithBody(body).
		MustBuildMutable().WithTimeTick(10).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(10))
	insert := walview.SegmentInsertMessage{RowsReader: func() messageutil.InsertRowsReader { rows, _, _ := messageutil.AsInsertRowsReader(raw); return rows }(), Assignment: original.Header().GetPartitions()[0]}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "enable_analyzer", Value: "true"}, {Key: "max_length", Value: "256"}}},
		{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		{FieldID: 103, Name: "other_text", DataType: schemapb.DataType_VarChar},
		{FieldID: 104, Name: "minhash", DataType: schemapb.DataType_BinaryVector, IsFunctionOutput: true},
	}, Functions: []*schemapb.FunctionSchema{
		{Name: "bm25", Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"text"}, InputFieldIds: []int64{101}, OutputFieldNames: []string{"sparse"}, OutputFieldIds: []int64{102}},
		{Name: "minhash", Type: schemapb.FunctionType_MinHash, InputFieldNames: []string{"other_text"}, InputFieldIds: []int64{103}, OutputFieldNames: []string{"minhash"}, OutputFieldIds: []int64{104}},
	}}
	stats := bm25Stats{}
	stats.getOrCreate(102)
	r, err := newOracleRuntime(t.Context(), nil, walview.VChannelWALView{Schema: schema, RequiredFields: testRequiredFields(schema)}, nil, true)
	require.NoError(t, err)
	defer r.Close()
	require.Same(t, schema, r.schema, "oracle borrows the immutable schema")
	require.NoError(t, r.collectGrowingInsertStats(t.Context(), stats, insert))
	require.EqualValues(t, 1, stats[102].NumRow())
	require.Positive(t, stats[102].GetAvgdl())
	require.Len(t, message.MustAsImmutableInsertMessageV1(raw).MustBody().GetFieldsData(), 1, "materialization must preserve retained WAL body")
}
