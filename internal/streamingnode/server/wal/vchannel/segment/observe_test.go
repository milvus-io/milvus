package segment

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
)

func TestObserveInsertUsesSingleCheckpoint(t *testing.T) {
	raw := newObserveTestInsert(t, 10, []*messagespb.PartitionSegmentAssignment{
		newObserveTestAssignment(1, 3, 4),
	})
	batches, err := BuildInsertBatches(raw)
	require.NoError(t, err)
	batch := batches[1]

	view := newObserveTestSegment(0)
	owner := message.NewOwnedImmutableMessage(raw, nil)
	dispatch := owner.Clone()
	require.True(t, view.ObserveInsert(context.Background(), dispatch, batch))
	dispatch.Release()
	owner.Release()

	meta := view.AssignmentMeta()
	assert.Equal(t, uint64(10), meta.GetCheckpointTimeTick(), "observation watermark advances to the observed insert timetick")
	assert.Equal(t, uint64(3), meta.GetStat().GetModifiedRows())
	assert.Nil(t, view.ConsumeDirtyAndGetSnapshot())
	view.mu.Lock()
	assert.Len(t, view.pending.entries, 1)
	pending := view.pending.takeAll()
	view.mu.Unlock()
	releaseMessages(pending.retainedHandles())
}

func TestObserveInsertSkipsPersistedCheckpoint(t *testing.T) {
	raw := newObserveTestInsert(t, 10, []*messagespb.PartitionSegmentAssignment{
		newObserveTestAssignment(1, 3, 4),
	})
	batches, err := BuildInsertBatches(raw)
	require.NoError(t, err)
	view := newObserveTestSegment(10)
	owner := message.NewOwnedImmutableMessage(raw, nil)
	dispatch := owner.Clone()

	assert.False(t, view.ObserveInsert(context.Background(), dispatch, batches[1]))
	dispatch.Release()
	owner.Release()
	view.mu.Lock()
	defer view.mu.Unlock()
	assert.Empty(t, view.pending.entries)
}

type durableSnapshotTestPackWriter struct {
	pack *flushPack
}

func (w *durableSnapshotTestPackWriter) FlushInsertBuffer(_ context.Context, pack *flushPack) (*flushResult, error) {
	w.pack = pack
	return &flushResult{PersistedStorage: &streamingpb.L1SegmentPersistedStorage{
		Binlogs:     []*streamingpb.L1SegmentBinLogs{{FromTimeTick: pack.FromTimeTick, ToTimeTick: pack.ToTimeTick}},
		Statistics:  &datapb.Statistics{InsertBinlogSize: 123},
		DeltaBinlog: []*datapb.FieldBinlog{{FieldID: 100}},
	}}, nil
}

func TestSegmentSnapshotContainsOnlyDurableInsertEffects(t *testing.T) {
	writer := &durableSnapshotTestPackWriter{}
	publication := mockey.Mock((*segmentLifecycleWriter).PersistGrowingSegment).Return(nil).Build()
	t.Cleanup(func() { publication.UnPatch() })
	view := newSegmentView(
		&streamingpb.SegmentAssignmentMeta{
			SegmentId:          1,
			State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
			CheckpointTimeTick: 5,
			PersistedStorage:   &streamingpb.L1SegmentPersistedStorage{},
			Stat:               &streamingpb.SegmentAssignmentStat{ModifiedRows: 1, ModifiedBinarySize: 2},
		},
		5,
		false,
		writeOnlyInsertBuffer{},
		nil,
		runtimeConfig{packWriter: writer, lifecycle: &segmentLifecycleWriter{}, owner: testSegmentOwner{}, runtime: moduleapi.Runtime{Scheduler: &recordingSegmentScheduler{}}},
	)

	observe := func(timetick, rows, bytes uint64) {
		raw := newObserveTestInsert(t, timetick, []*messagespb.PartitionSegmentAssignment{
			newObserveTestAssignment(1, rows, bytes),
		})
		batches, err := BuildInsertBatches(raw)
		require.NoError(t, err)
		owner := message.NewOwnedImmutableMessage(raw, nil)
		dispatch := owner.Clone()
		require.True(t, view.ObserveInsert(context.Background(), dispatch, batches[1]))
		dispatch.Release()
		owner.Release()
	}

	observe(10, 3, 4)
	view.mu.Lock()
	firstFlush := view.newFlushL1BufferTaskLocked()
	view.mu.Unlock()
	observe(20, 5, 6)

	require.NoError(t, firstFlush.Execute(context.Background()))
	require.NotNil(t, writer.pack)
	assert.Equal(t, uint64(10), writer.pack.Meta.GetCheckpointTimeTick())
	assert.Equal(t, uint64(4), writer.pack.Meta.GetStat().GetModifiedRows())
	assert.Equal(t, uint64(6), writer.pack.Meta.GetStat().GetModifiedBinarySize())
	snapshot := view.ConsumeDirtyAndGetSnapshot()
	require.NotNil(t, snapshot)
	assert.Equal(t, uint64(10), snapshot.GetCheckpointTimeTick())
	assert.Equal(t, uint64(4), snapshot.GetStat().GetModifiedRows())
	assert.Equal(t, uint64(6), snapshot.GetStat().GetModifiedBinarySize())
	require.Len(t, snapshot.GetPersistedStorage().GetBinlogs(), 1)
	assert.Equal(t, int64(123), snapshot.GetPersistedStorage().GetStatistics().GetInsertBinlogSize())
	require.Len(t, snapshot.GetPersistedStorage().GetDeltaBinlog(), 1)
	assert.Equal(t, int64(100), snapshot.GetPersistedStorage().GetDeltaBinlog()[0].GetFieldID())

	// The live view already includes the later pending insert, but that effect
	// must not leak into the catalog snapshot before its object write completes.
	live := view.AssignmentMeta()
	assert.Equal(t, uint64(9), live.GetStat().GetModifiedRows())
	assert.Equal(t, uint64(12), live.GetStat().GetModifiedBinarySize())
	require.NotSame(t, view.meta.PersistedStorage, view.durableMeta.PersistedStorage)
	require.NotSame(t, view.meta.PersistedStorage.DeltaBinlog[0], view.durableMeta.PersistedStorage.DeltaBinlog[0])
	firstBinlog := view.meta.PersistedStorage.Binlogs[0]
	firstStatistics := view.meta.PersistedStorage.Statistics
	view.mu.Lock()
	secondFlush := view.newFlushL1BufferTaskLocked()
	view.mu.Unlock()
	require.NoError(t, secondFlush.Execute(context.Background()))
	require.Len(t, view.meta.PersistedStorage.Binlogs, 2)
	require.Len(t, view.durableMeta.PersistedStorage.Binlogs, 2)
	require.Equal(t, uint64(10), firstBinlog.GetToTimeTick())
	require.Equal(t, uint64(20), view.meta.PersistedStorage.Binlogs[1].GetToTimeTick())
	require.NotSame(t, firstStatistics, view.meta.PersistedStorage.Statistics, "later flushes replace Statistics")
	require.Len(t, snapshot.GetPersistedStorage().GetBinlogs(), 1)
	require.Len(t, live.GetPersistedStorage().GetBinlogs(), 1)
	require.Len(t, view.ConsumeDirtyAndGetSnapshot().GetPersistedStorage().GetBinlogs(), 1, "the in-flight snapshot stays frozen")
	view.MarkSnapshotPersisted(snapshot)
	next := view.ConsumeDirtyAndGetSnapshot()
	require.Equal(t, uint64(20), next.GetCheckpointTimeTick())
	require.Equal(t, uint64(9), next.GetStat().GetModifiedRows())
	require.Len(t, next.GetPersistedStorage().GetBinlogs(), 2)
	snapshot.PersistedStorage.Binlogs[0].ToTimeTick = 99
	snapshot.PersistedStorage.Statistics.InsertBinlogSize = 999
	require.Equal(t, uint64(10), firstBinlog.GetToTimeTick())
	require.Equal(t, int64(123), view.meta.PersistedStorage.Statistics.GetInsertBinlogSize())
	view.MarkSnapshotPersisted(next)
	view.mu.Lock()
	assert.False(t, view.dirty)
	view.mu.Unlock()

	view.mu.Lock()
	pending := view.pending.takeAll()
	view.mu.Unlock()
	releaseMessages(pending.retainedHandles())
}

func TestBuildInsertBatchesAggregatesTxnBySegment(t *testing.T) {
	txnContext := message.TxnContext{TxnID: 1}
	messageID := rmq.NewRmqID(1)
	begin := message.NewBeginTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{}).
		WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().
		WithTxnContext(txnContext).
		WithTimeTick(1).
		WithLastConfirmed(messageID).
		IntoImmutableMessage(messageID)
	builder := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin))
	builder.Add(newObserveTestInsert(t, 2, []*messagespb.PartitionSegmentAssignment{
		newObserveTestAssignment(1, 2, 3),
	}))
	builder.Add(newObserveTestInsert(t, 3, []*messagespb.PartitionSegmentAssignment{
		newObserveTestAssignment(1, 5, 7),
		newObserveTestAssignment(2, 11, 13),
	}))
	commit := message.NewCommitTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.CommitTxnMessageHeader{}).
		WithBody(&message.CommitTxnMessageBody{}).
		MustBuildMutable().
		WithTxnContext(txnContext).
		WithTimeTick(10).
		WithLastConfirmed(messageID).
		IntoImmutableMessage(rmq.NewRmqID(2))
	txn, err := builder.Build(message.MustAsImmutableCommitTxnMessageV2(commit))
	require.NoError(t, err)

	batches, err := BuildInsertBatches(txn)
	require.NoError(t, err)
	require.Len(t, batches, 2)
	assert.Len(t, batches[1].assignments, 2)
	assert.Equal(t, uint64(7), batches[1].rows)
	assert.Equal(t, uint64(10), batches[1].binarySize)
	assert.Equal(t, uint64(10), batches[1].timeTick)
	assert.Len(t, batches[2].assignments, 1)
	assert.Equal(t, uint64(11), batches[2].rows)
	assert.Equal(t, uint64(13), batches[2].binarySize)
}

func newObserveTestSegment(checkpoint uint64) *SegmentView {
	return newSegmentView(
		&streamingpb.SegmentAssignmentMeta{
			SegmentId:          1,
			State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
			CheckpointTimeTick: checkpoint,
			Stat:               &streamingpb.SegmentAssignmentStat{},
		},
		checkpoint,
		false,
		writeOnlyInsertBuffer{},
		nil,
		runtimeConfig{owner: testSegmentOwner{}, runtime: moduleapi.Runtime{Scheduler: &recordingSegmentScheduler{}}},
	)
}

func newObserveTestAssignment(segmentID int64, rows, binarySize uint64) *messagespb.PartitionSegmentAssignment {
	return &messagespb.PartitionSegmentAssignment{
		Rows:       rows,
		BinarySize: binarySize,
		SegmentAssignment: &messagespb.SegmentAssignment{
			SegmentId: segmentID,
		},
	}
}

func newObserveTestInsert(
	t *testing.T,
	timetick uint64,
	assignments []*messagespb.PartitionSegmentAssignment,
) message.ImmutableMessage {
	t.Helper()
	mutable := message.NewInsertMessageBuilderV1().
		WithVChannel("v1").
		WithHeader(&message.InsertMessageHeader{CollectionId: 1, Partitions: assignments}).
		WithBody(&msgpb.InsertRequest{}).
		MustBuildMutable()
	return mutable.WithTimeTick(timetick).
		WithLastConfirmed(rmq.NewRmqID(int64(timetick))).
		IntoImmutableMessage(rmq.NewRmqID(int64(timetick + 1)))
}

func TestMaterializedViewEmptyPackRetiresInputBudget(t *testing.T) {
	source := newObserveTestAssignment(7, 30, 120)
	source.MaterializedViewAssignments = []*messagespb.MaterializedViewInsertAssignment{{MaterializedViewId: 42, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 1}}}
	input := newObserveTestInsert(t, 10, []*messagespb.PartitionSegmentAssignment{source})
	target := newObserveTestInsert(t, 10, []*messagespb.PartitionSegmentAssignment{newObserveTestAssignment(1, 0, 120)})
	batches, err := BuildInsertBatches(target)
	require.NoError(t, err)
	require.NoError(t, ApplyMaterializedInputBudget(batches, input, 42))
	view := newObserveTestSegment(5)
	view.materializedView = true
	var completed bool
	owner := message.NewOwnedImmutableMessage(target, func() { completed = true })
	retained := owner.Clone()
	require.True(t, view.ObserveInsert(t.Context(), retained, batches[1]))
	retained.Release()
	owner.Release()
	require.False(t, completed)
	require.NoError(t, view.FlushInsertChunk(t.Context(), 10))
	require.True(t, completed)
	snapshot := view.ConsumeDirtyAndGetSnapshot()
	require.EqualValues(t, 30, snapshot.GetStat().GetModifiedRows())
	require.EqualValues(t, 0, persistedOutputRows(snapshot))
	require.EqualValues(t, 10, snapshot.GetCheckpointTimeTick())
	require.False(t, view.shouldObserveInsertLocked(10))
}
