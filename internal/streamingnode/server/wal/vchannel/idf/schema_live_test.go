package idf

import (
	"context"
	"math"
	"strconv"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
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
	r, err := newOracleRuntimeWithSplitState(t.Context(), nil, walview.VChannelWALView{
		Schema: schema, RequiredFields: testRequiredFields(schema), WriteSchema: schema,
		SegmentSnapshot: walview.VisibleSegmentSnapshot{DataVersion: qviews.DataVersion{StreamingVersion: 1}},
	}, nil, true, oracleInitialSplitState{})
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
	recovered, err := newOracleRuntimeWithSplitState(t.Context(), &Provider{}, walview.VChannelWALView{
		Schema: schema, RequiredFields: testRequiredFields(schema), WriteSchema: next,
		SegmentSnapshot: walview.VisibleSegmentSnapshot{Segments: []walview.VisibleSegment{
			{SegmentID: 20, PartitionID: 10, Schema: schema, Data: walview.SegmentSnapshotData{InsertMessages: []message.ImmutableMessage{insert(20, 10, true)}}},
			{SegmentID: 21, PartitionID: 10, Schema: next, Data: walview.SegmentSnapshotData{InsertMessages: []message.ImmutableMessage{raw}}},
		}},
	}, nil, true, oracleInitialSplitState{})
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
	r, err := newOracleRuntimeWithSplitState(ctx, &Provider{}, walview.VChannelWALView{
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
	}, nil, true, oracleInitialSplitState{})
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
	r, err := newOracleRuntimeWithSplitState(t.Context(), nil, walview.VChannelWALView{Schema: schema, RequiredFields: testRequiredFields(schema)}, nil, true, oracleInitialSplitState{})
	require.NoError(t, err)
	defer r.Close()
	require.Same(t, schema, r.schema, "oracle borrows the immutable schema")
	require.NoError(t, r.collectGrowingInsertStats(t.Context(), stats, insert))
	require.EqualValues(t, 1, stats[102].NumRow())
	require.Positive(t, stats[102].GetAvgdl())
	require.Len(t, message.MustAsImmutableInsertMessageV1(raw).MustBody().GetFieldsData(), 1, "materialization must preserve retained WAL body")
}

func TestNewC3IDFOracleSplitSourceTombstonesEarlySealsAndCleanupRetention(t *testing.T) {
	ctx := t.Context()
	id := rmq.NewRmqID(1)
	schema := fieldTestSchema(1, 102)
	dv2 := qviews.DataVersion{StreamingVersion: 2, CompactVersion: 1}
	dv3 := qviews.DataVersion{StreamingVersion: 2, CompactVersion: 2}

	cm := storage.NewLocalChunkManager()
	provider := NewProvider(nil, WithChunkManager(cm))
	mkSealedRes := func(segID int64, tf float32) *datapb.StreamingNodeBM25Resource {
		s := storage.NewBM25Stats()
		s.Append(map[uint32]float32{7: tf})
		b, err := s.Serialize()
		require.NoError(t, err)
		p := t.TempDir() + "/bm25"
		require.NoError(t, cm.Write(ctx, p, b))
		return &datapb.StreamingNodeBM25Resource{
			SegmentId:      segID,
			PartitionId:    10,
			StorageVersion: storage.StorageV2,
			Bm25Binlogs:    []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{LogPath: p}}}},
		}
	}

	// Initialize eager oracle at dv2 with BaseSplitSourceTimeTick=35:
	// - VisibleSegment 501 (FromSplitSource, CheckpointTimeTick=20): snapshot inserts at ts=15 (skipped) & ts=30 (applied), then replaySkipThrough raised to 35!
	// - VisibleSegment 502 (FromSplitSource, CheckpointTimeTick=40, SealedAtDataVersion=dv3): pre-sealed visible segment.
	// - FlushedSegments 503 (FromSplitSource, FlushTimeTick=60, SealedAtDataVersion=dv2) + unloaded partition 999.
	r, err := newOracleRuntimeWithSplitState(ctx, provider, walview.VChannelWALView{
		CollectionID:            1,
		VChannel:                "p1_1v1",
		PartitionIDs:            []int64{10},
		Schema:                  schema,
		WriteSchema:             schema,
		RequiredFields:          testRequiredFields(schema),
		BaseSplitSourceTimeTick: 35,
		SegmentSnapshot: walview.VisibleSegmentSnapshot{
			DataVersion: dv2,
			Segments: []walview.VisibleSegment{
				{
					SegmentID:       501,
					PartitionID:     10,
					Schema:          schema,
					FromSplitSource: true,
					Assignment: &streamingpb.SegmentAssignmentMeta{
						SegmentId:          501,
						PartitionId:        10,
						CheckpointTimeTick: 20,
						Stat:               &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 10},
					},
					Data: walview.SegmentSnapshotData{
						InsertMessages: []message.ImmutableMessage{
							bm25Insert(t, 501, 2, 15), // <= 20: skipped
							bm25Insert(t, 501, 4, 30), // in (20, 35]: applied before replaySkipThrough raises to 35
						},
					},
				},
				{
					SegmentID:           502,
					PartitionID:         10,
					Schema:              schema,
					FromSplitSource:     true,
					SealedAtDataVersion: dv3.IntoProto(),
					Assignment: &streamingpb.SegmentAssignmentMeta{
						SegmentId:          502,
						PartitionId:        10,
						CheckpointTimeTick: 40,
					},
				},
			},
			FlushedSegments: []walview.FlushedSegment{
				{SegmentID: 503, PartitionID: 10, FlushTimeTick: 60, SealedAtDataVersion: dv2, FromSplitSource: true},
				{SegmentID: 507, PartitionID: 10, FlushTimeTick: 25, SealedAtDataVersion: dv2, FromSplitSource: true},
				{SegmentID: 999, PartitionID: 99, FlushTimeTick: 60, SealedAtDataVersion: dv2, FromSplitSource: true},
			},
		},
	}, []*datapb.StreamingNodeBM25Resource{mkSealedRes(503, 6)}, false, oracleInitialSplitState{})
	require.NoError(t, err)
	defer r.Close()

	r.applySegmentSealedEvent(walview.SegmentSealedEvent{}, false)
	r.advanceSplitSourceTimeTick(0)

	require.EqualValues(t, 35, r.splitSourceGrowingTimeTick)
	require.EqualValues(t, 35, r.growingStore.segments[501].replaySkipThrough)
	require.EqualValues(t, 2, r.currentStats[102].NumRow(), "1 row from growing 501 + 1 row from sealed 503")
	require.Contains(t, r.growingStore.segments, int64(503), "FlushedSegment 503 tombstone must be retained while splitSourceGrowingTimeTick(35) <= flushTimeTick(60)")
	require.NotContains(t, r.growingStore.segments, int64(999))

	// Duplicate live replay on 501 at ts <= 35 is skipped by raised replaySkipThrough.
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 501, 4, 35), FromSplitSource: true}))
	require.EqualValues(t, 2, r.currentStats[102].NumRow())

	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{
			SegmentID:           502,
			SealedAtDataVersion: dv3,
			FlushTimeTick:       41,
			FromSplitSource:     true,
		},
	}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		Message: message.NewFlushMessageBuilderV2().WithVChannel("p0_1v0").
			WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 502}).
			WithBody(&message.FlushMessageBody{}).
			MustBuildMutable().WithTimeTick(42).WithLastConfirmed(id).IntoImmutableMessage(id),
		FromSplitSource: true,
	}))

	mkCreate := func(segID int64, ts uint64) message.ImmutableMessage {
		return message.NewCreateSegmentMessageBuilderV2().
			WithVChannel("p0_1v0").
			WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: segID}).
			WithBody(&message.CreateSegmentMessageBody{}).
			MustBuildMutable().WithLastConfirmed(id).WithTimeTick(ts).IntoImmutableMessage(id)
	}
	mkFlush := func(segID int64, ts uint64) message.ImmutableMessage {
		return message.NewFlushMessageBuilderV2().
			WithVChannel("p0_1v0").
			WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: segID}).
			WithBody(&message.FlushMessageBody{}).
			MustBuildMutable().WithLastConfirmed(id).WithTimeTick(ts).IntoImmutableMessage(id)
	}

	// Late split-source replay on FlushedSegment tombstone 503 (CreateSegment=45, Insert=50, Flush=60) MUST NOT error or double-count!
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkCreate(503, 45), FromSplitSource: true}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 503, 6, 50), FromSplitSource: true}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkFlush(503, 60), FromSplitSource: true}))
	require.EqualValues(t, 2, r.currentStats[102].NumRow())
	require.Contains(t, r.growingStore.segments, int64(503), "still retained at ts == 60")

	// Early SegmentSealedEvent on unseen 504 (FlushTimeTick=80) and unseen 505 (FlushTimeTick=0, FromSplitSource=true) BEFORE CreateSegment/Insert!
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{
			SegmentID:           504,
			VChannel:            "p1_1v1",
			SealedAtDataVersion: dv2,
			FlushTimeTick:       80,
			FromSplitSource:     true,
		},
		FromSplitSource: true,
	}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{
			SegmentID:           505,
			VChannel:            "p1_1v1",
			SealedAtDataVersion: dv3,
			FlushTimeTick:       0,
			FromSplitSource:     true,
		},
		FromSplitSource: true,
	}))
	require.Contains(t, r.growingStore.segments, int64(504), "early sealed tombstone 504 must be retained until splitSourceGrowingTimeTick > 80")

	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkCreate(504, 65), FromSplitSource: true}))
	require.NotContains(t, r.growingStore.segments, int64(503), "ts=65 > 60 cleans up tombstone 503")
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 504, 8, 70), FromSplitSource: true}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkCreate(505, 72), FromSplitSource: true}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 505, 8, 75), FromSplitSource: true}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkFlush(504, 80), FromSplitSource: true}))
	require.EqualValues(t, 2, r.currentStats[102].NumRow(), "early-sealed 504 & 505 replays must skip without error or double-count")

	// SplitSource QueryBarrier at ts=81 advances splitSourceGrowingTimeTick > 80 and cleans up tombstone 504!
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: 81},
		FromSplitSource: true,
	}))
	require.EqualValues(t, 81, r.splitSourceGrowingTimeTick)
	require.NotContains(t, r.growingStore.segments, int64(504))

	// After SplitSourceDrainedEvent, unsealed split-source 501 is evicted from currentStats/growingStore,
	// and any late FromSplitSource CreateSegment/Insert is skipped without creating unsealed growing entries.
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
		SplitSourceDrained: &walview.SplitSourceDrainedEvent{DataVersion: dv2},
		FromSplitSource:    true,
	}))
	require.EqualValues(t, 1, r.currentStats[102].NumRow(), "drain-sealing 501 at dv2 evicts its unsealed growing contribution")
	require.NotContains(t, r.growingStore.segments, int64(501))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: mkCreate(506, 90), FromSplitSource: true}))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 506, 8, 95), FromSplitSource: true}))
	require.NotContains(t, r.growingStore.segments, int64(506))
}

func TestNewH1IDFRuntimePersistsSplitSourceDrainedAndTimeTickBeforeFieldBinding(t *testing.T) {
	mockey.PatchConvey("idf.Runtime persists SplitSourceDrained and splitSourceGrowingTimeTick while len(fields)==0", t, func() {
		mockey.Mock((*Provider).getSealedBM25Resources).Return(nil, nil).Build()
		ctx := t.Context()
		id := rmq.NewRmqID(1)
		schema := fieldTestSchema(1, 102)
		dv51 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 1}
		dv52 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 2}
		dv53 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 3}

		// Case 1: SplitSourceDrainedEvent arrives before any BM25 field binding exists (len(r.fields) == 0).
		rt := &Runtime{provider: NewProvider(&mocks.MockMixCoordClient{})}
		defer rt.Close()
		snapshot := walview.VChannelWALView{
			CollectionID:   1,
			VChannel:       "p1_1v1",
			Schema:         schema,
			WriteSchema:    schema,
			PartitionIDs:   []int64{10},
			RequiredFields: testRequiredFields(schema),
			SegmentSnapshot: walview.VisibleSegmentSnapshot{
				DataVersion: dv52,
				Segments: []walview.VisibleSegment{{
					SegmentID:       501,
					PartitionID:     10,
					Schema:          schema,
					FromSplitSource: true,
					Assignment:      &streamingpb.SegmentAssignmentMeta{SegmentId: 501, PartitionId: 10},
				}},
			},
		}
		snapshot.CaptureQueryView = func(_ *viewpb.QueryViewMeta, cb func(walview.VChannelWALView)) bool {
			cb(snapshot)
			return true
		}
		require.NoError(t, rt.Prepare(ctx, snapshot))
		require.Empty(t, rt.fields)

		// Deliver FromSplitSource message, barrier, and SplitSourceDrained(dv53 -> tightened to dv51) while len(rt.fields) == 0.
		flush40 := message.NewFlushMessageBuilderV2().WithVChannel("p0_1v0").
			WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 501}).
			WithBody(&message.FlushMessageBody{}).MustBuildMutable().WithLastConfirmed(id).WithTimeTick(40).IntoImmutableMessage(id)
		require.NoError(t, rt.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: flush40, FromSplitSource: true}))
		require.NoError(t, rt.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
			QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: 55},
			FromSplitSource: true,
		}))
		require.NoError(t, rt.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
			SplitSourceDrained: &walview.SplitSourceDrainedEvent{DataVersion: dv53},
			FromSplitSource:    true,
		}))
		require.NoError(t, rt.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
			SplitSourceDrained: &walview.SplitSourceDrainedEvent{DataVersion: dv51},
			FromSplitSource:    true,
		}))

		// Now bind the first BM25 view: newly installed field oracle MUST inherit SplitSourceDrained(dv51) & MaxUint64-1!
		binding := rt.BindView(&viewpb.QueryViewMeta{
			CollectionId:  1,
			Vchannel:      "p1_1v1",
			SchemaVersion: 1,
			Version:       &viewpb.QueryViewVersion{DataVersion: dv52.IntoProto()},
		}).(*viewBinding)
		require.NoError(t, binding.Prepare(ctx, nil))
		require.Len(t, binding.fields, 1)
		oracle := binding.fields[0].oracle
		require.True(t, oracle.hasSplitSourceDrained)
		require.Equal(t, dv51, oracle.splitSourceDrainedVersion)
		require.Equal(t, uint64(math.MaxUint64-1), oracle.splitSourceGrowingTimeTick)
		require.NotContains(t, oracle.growingStore.segments, int64(501), "unsealed split-source 501 must be drain-sealed at dv51 <= dv52 and cleaned up")

		// Case 2: Only FromSplitSource QueryBarrier(75) arrives before BindView.Prepare (no SplitSourceDrained yet),
		// followed by live FromSplitSource QueryBarrier(85) forwarded via schemaRefresh.includes!
		rt2 := &Runtime{provider: NewProvider(&mocks.MockMixCoordClient{})}
		defer rt2.Close()
		snap2 := walview.VChannelWALView{
			CollectionID:            1,
			VChannel:                "p1_1v1",
			Schema:                  schema,
			WriteSchema:             schema,
			PartitionIDs:            []int64{10},
			RequiredFields:          testRequiredFields(schema),
			BaseSplitSourceTimeTick: 20,
			SegmentSnapshot:         walview.VisibleSegmentSnapshot{DataVersion: dv51},
		}
		snap2.CaptureQueryView = func(_ *viewpb.QueryViewMeta, cb func(walview.VChannelWALView)) bool {
			cb(snap2)
			return true
		}
		require.NoError(t, rt2.Prepare(ctx, snap2))
		require.NoError(t, rt2.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
			QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: 75},
			FromSplitSource: true,
		}))
		b2 := rt2.BindView(&viewpb.QueryViewMeta{
			CollectionId:  1,
			Vchannel:      "p1_1v1",
			SchemaVersion: 1,
			Version:       &viewpb.QueryViewVersion{DataVersion: dv51.IntoProto()},
		}).(*viewBinding)
		require.NoError(t, b2.Prepare(ctx, nil))
		require.EqualValues(t, 75, b2.fields[0].oracle.splitSourceGrowingTimeTick)

		// Non-split QueryBarrier is ignored by schemaRefresh.includes, while FromSplitSource QueryBarrier(85) advances field oracle!
		require.NoError(t, rt2.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
			QueryBarrier: &walview.QueryBarrierEvent{TimeTick: 900},
		}))
		require.EqualValues(t, 75, b2.fields[0].oracle.splitSourceGrowingTimeTick)
		require.NoError(t, rt2.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
			QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: 85},
			FromSplitSource: true,
		}))
		require.EqualValues(t, 85, b2.fields[0].oracle.splitSourceGrowingTimeTick)
	})
}

func TestIDFOracleSealCoverageWithSplitSourceSegments(t *testing.T) {
	capturingStage := &schemaRefresh{capturing: true}
	require.True(t, capturingStage.includes(walview.VChannelResourceEvent{
		SplitSourceDrained: &walview.SplitSourceDrainedEvent{DataVersion: qviews.DataVersion{StreamingVersion: 5}},
		FromSplitSource:    true,
	}))
	postCaptureStage := &schemaRefresh{version: qviews.DataVersion{StreamingVersion: 5, CompactVersion: 1}}
	require.False(t, postCaptureStage.includes(walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{
			SegmentID:           601,
			SealedAtDataVersion: qviews.DataVersion{StreamingVersion: 5, CompactVersion: 0},
		},
	}), "already-covered local seal <= stage.version must remain excluded")
	require.True(t, postCaptureStage.includes(walview.VChannelResourceEvent{
		SegmentSealed: &walview.SegmentSealedEvent{
			SegmentID:           505,
			SealedAtDataVersion: qviews.DataVersion{StreamingVersion: 5, CompactVersion: 0},
			FromSplitSource:     true,
		},
		FromSplitSource: true,
	}), "split-source seal <= stage.version must be forwarded because P_target RequiredStreamingVersion does not cover P_source")

	for _, lazy := range []bool{false, true} {
		t.Run("lazy="+strconv.FormatBool(lazy), func(t *testing.T) {
			ctx := t.Context()
			params := paramtable.Get()
			key := params.QueryViewCfg.IDFLazyLoadSealedStats.Key
			require.NoError(t, params.Save(key, strconv.FormatBool(lazy)))
			defer params.Reset(key)

			base, mkResource := newTestOracle(t)
			base.provider.client = datapb.NewDataCoordClient(nil)
			rt := &Runtime{provider: base.provider}
			defer rt.Close()

			dv50 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 0}
			dv51 := qviews.DataVersion{StreamingVersion: 5, CompactVersion: 1}
			target := dv50
			var resources []*datapb.StreamingNodeBM25Resource
			mockViewResources(t, base, &target, &resources)

			view := walview.VChannelWALView{
				CollectionID:             1,
				VChannel:                 "p1_1v1",
				PartitionIDs:             []int64{10},
				Schema:                   base.schema,
				WriteSchema:              base.schema,
				RequiredFields:           testRequiredFields(base.schema),
				RequiredStreamingVersion: 2,
				SegmentSnapshot:          walview.VisibleSegmentSnapshot{DataVersion: dv50},
				SyncShardAssignments:     func(context.Context, int64, func(walview.VChannelResourceEvent) bool) error { return nil },
			}
			view.CaptureQueryView = func(meta *viewpb.QueryViewMeta, install func(walview.VChannelWALView)) bool {
				snap := view
				snap.SegmentSnapshot.DataVersion = qviews.FromProtoDataVersion(meta.GetVersion().GetDataVersion())
				snap.RequiredStreamingVersion = meta.GetRequiredStreamingVersion()
				install(snap)
				return true
			}
			require.NoError(t, rt.Prepare(ctx, view))

			binding := rt.BindView(&viewpb.QueryViewMeta{
				CollectionId:             1,
				Vchannel:                 "p1_1v1",
				SchemaVersion:            base.schema.GetVersion(),
				RequiredStreamingVersion: 2,
				Version:                  &viewpb.QueryViewVersion{DataVersion: dv50.IntoProto()},
			}).(*viewBinding)
			defer binding.Release()
			require.NoError(t, binding.Prepare(ctx, nil))
			oracle := binding.fields[0].oracle
			require.True(t, oracle.sealCoverageKnown)
			require.EqualValues(t, 2, oracle.appliedSealedVersion)

			// Unseen local (!FromSplitSource) seal at higher version must NOT fabricate a phantom growing segment.
			require.NoError(t, rt.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
				SegmentSealed: &walview.SegmentSealedEvent{
					SegmentID:           999,
					SealedAtDataVersion: qviews.DataVersion{StreamingVersion: 6},
				},
			}))
			require.NotContains(t, oracle.growingStore.segments, int64(999))

			id := rmq.NewRmqID(1)
			// 1. Local segment 601 observes a future-version WAL Flush (not yet sealed in dv51).
			createLocal := message.NewCreateSegmentMessageBuilderV2().WithVChannel("p1_1v1").
				WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 601}).
				WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().WithLastConfirmed(id).WithTimeTick(100).IntoImmutableMessage(id)
			flushLocal := message.NewFlushMessageBuilderV2().WithVChannel("p1_1v1").
				WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 601}).
				WithBody(&message.FlushMessageBody{}).MustBuildMutable().WithLastConfirmed(id).WithTimeTick(120).IntoImmutableMessage(id)
			require.NoError(t, rt.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: createLocal}))
			require.NoError(t, rt.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 601, 2, 110)}))
			require.NoError(t, rt.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: flushLocal}))

			// 2. Inherited split-source segment 505 observes a FromSplitSource WAL Flush and was compacted into sealed 701 at dv51.
			createSplit := message.NewCreateSegmentMessageBuilderV2().WithVChannel("p0_1v0").
				WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 505}).
				WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().WithLastConfirmed(id).WithTimeTick(30).IntoImmutableMessage(id)
			flushSplit := message.NewFlushMessageBuilderV2().WithVChannel("p0_1v0").
				WithHeader(&message.FlushMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 505}).
				WithBody(&message.FlushMessageBody{}).MustBuildMutable().WithLastConfirmed(id).WithTimeTick(40).IntoImmutableMessage(id)
			require.NoError(t, rt.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: createSplit, FromSplitSource: true}))
			require.NoError(t, rt.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: bm25Insert(t, 505, 4, 35), FromSplitSource: true}))
			require.NoError(t, rt.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: flushSplit, FromSplitSource: true}))

			// Even after SealedVersionCovered(2) covers P_target's RequiredStreamingVersion=2,
			// flushed split-source 505 (without sealedAt) MUST still delay dv51 so 505 is never double-counted with compacted 701!
			require.NoError(t, rt.ApplyLiveEvent(ctx, coveredThrough(2)))
			target = dv51
			res701 := mkResource(701, 4)
			res701.PartitionId = 10
			resources = []*datapb.StreamingNodeBM25Resource{res701}
			if lazy {
				require.NoError(t, binding.advance(ctx, dv51, 2))
				require.ErrorIs(t, oracle.ensureMaterialized(ctx), merr.ErrServiceNotReady)
			} else {
				require.ErrorIs(t, binding.advance(ctx, dv51, 2), nodescheduler.ErrDelay)
			}

			// Delivering FromSplitSource SegmentSealed(505, dv50 <= field.coverage.version) unblocks dv51,
			// while local future-flushed 601 remains growing without blocking dv51!
			require.NoError(t, rt.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
				SegmentSealed: &walview.SegmentSealedEvent{
					SegmentID:           505,
					VChannel:            "p1_1v1",
					SealedAtDataVersion: dv50,
					FlushTimeTick:       40,
					FromSplitSource:     true,
				},
				FromSplitSource: true,
			}))
			require.NoError(t, rt.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{
				QueryBarrier:    &walview.QueryBarrierEvent{TimeTick: 45},
				FromSplitSource: true,
			}))
			require.NoError(t, binding.advance(ctx, dv51, 2))
			_, avg, err := oracle.BuildIDF(ctx, dv51, 102, nil)
			require.NoError(t, err)
			require.Equal(t, float64(3), avg, "must include 1 row (tf=4) from sealed 701 + 1 row (tf=2) from future-flushed local growing 601")
			require.Contains(t, oracle.currentSealed, int64(701))
			require.Contains(t, oracle.currentGrowing, int64(601))
			require.NotContains(t, oracle.currentGrowing, int64(505))
			require.NotContains(t, oracle.growingStore.segments, int64(505))
		})
	}
}