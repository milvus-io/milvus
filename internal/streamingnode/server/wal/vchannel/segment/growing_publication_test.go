package segment

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestGrowingPublicationRetriesBeforeCompletingInsert(t *testing.T) {
	ctx := context.Background()
	view := newObserveTestSegment(5)
	view.lifecycle = &segmentLifecycleWriter{coord: &coordStub{}, serverID: 1}
	view.packWriter = &growingBulkPackWriter{}
	writes := 0
	var writtenStorage *streamingpb.L1SegmentPersistedStorage
	write := mockey.Mock((*growingBulkPackWriter).FlushInsertBuffer).To(func(_ *growingBulkPackWriter, _ context.Context, pack *flushPack) (*flushResult, error) {
		writes++
		writtenStorage = &streamingpb.L1SegmentPersistedStorage{
			Binlogs: []*streamingpb.L1SegmentBinLogs{{
				FromTimeTick: pack.FromTimeTick, ToTimeTick: pack.ToTimeTick,
				FieldBinlog: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogPath: "files/insert_log/1/2/3/100/101"}}}},
			}},
			Statistics: &datapb.Statistics{NullCounts: map[int64]int64{100: 1}},
		}
		return &flushResult{PersistedStorage: writtenStorage}, nil
	}).Build()
	t.Cleanup(func() { write.UnPatch() })
	var requests []*datapb.SaveBinlogPathsRequest
	fail := true
	publication := mockey.Mock((*coordStub).SaveBinlogPaths).To(func(_ *coordStub, _ context.Context, req *datapb.SaveBinlogPathsRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
		requests = append(requests, proto.Clone(req).(*datapb.SaveBinlogPathsRequest))
		if fail {
			// A failed RPC must not mutate the cached write result used on retry.
			req.Field2BinlogPaths[0].Binlogs[0].LogID = 999
			req.Stats.NullCounts[100] = 99
			return nil, merr.WrapErrServiceUnavailableMsg("coordinator unavailable")
		}
		if req.GetFlushed() {
			return dataview.FlushResultStatus(&viewpb.DataVersion{StreamingVersion: 2}), nil
		}
		return merr.Success(), nil
	}).Build()
	t.Cleanup(func() { publication.UnPatch() })

	observe := func(tt uint64, done *bool) {
		raw := newObserveTestInsert(t, tt, []*messagespb.PartitionSegmentAssignment{newObserveTestAssignment(1, 3, 4)})
		batches, err := BuildInsertBatches(raw)
		require.NoError(t, err)
		owned := message.NewOwnedImmutableMessage(raw, func() { *done = true })
		retained := owned.Clone()
		view.ObserveInsert(ctx, retained, batches[1])
		retained.Release()
		owned.Release()
	}
	first, later := false, false
	observe(10, &first)
	view.mu.Lock()
	through := view.enqueuePendingFlushChunkLocked()
	view.mu.Unlock()
	observe(20, &later)
	require.Error(t, view.FlushInsertChunk(ctx, through))
	require.False(t, first)
	cached := writtenStorage.Binlogs[0].FieldBinlog[0].Binlogs[0]
	require.Empty(t, cached.GetLogPath())
	require.EqualValues(t, 101, cached.GetLogID())
	require.Empty(t, view.meta.GetPersistedStorage().GetBinlogs())
	require.Empty(t, view.durableMeta.GetPersistedStorage().GetBinlogs())
	require.Equal(t, uint64(5), view.durableMeta.GetCheckpointTimeTick())
	require.Nil(t, view.ConsumeDirtyAndGetSnapshot(), "failed publication must not expose a durable checkpoint")
	fail = false
	require.NoError(t, view.FlushInsertChunk(ctx, through))
	require.Equal(t, 1, writes, "RPC retry must reuse the written pack")
	liveStorage, durableStorage := view.meta.PersistedStorage, view.durableMeta.PersistedStorage
	require.NotSame(t, liveStorage, durableStorage)
	require.Len(t, liveStorage.Binlogs, 1, "successful retry appends each batch once")
	require.Len(t, durableStorage.Binlogs, 1)
	require.Same(t, liveStorage.Binlogs[0], durableStorage.Binlogs[0])
	require.Same(t, liveStorage.Statistics, durableStorage.Statistics)
	cached.LogID = 999
	writtenStorage.Statistics.NullCounts[100] = 99
	require.Empty(t, liveStorage.Binlogs[0].FieldBinlog[0].Binlogs[0].GetLogPath())
	require.EqualValues(t, 101, liveStorage.Binlogs[0].FieldBinlog[0].Binlogs[0].GetLogID())
	require.True(t, proto.Equal(liveStorage.Binlogs[0].FieldBinlog[0], requests[1].Field2BinlogPaths[0]))
	require.Equal(t, int64(1), durableStorage.Statistics.GetNullCounts()[100])
	require.True(t, first)
	require.False(t, later)
	require.Len(t, requests, 2)
	require.True(t, proto.Equal(requests[0], requests[1]))
	require.False(t, requests[1].GetFlushed())
	require.True(t, requests[1].GetWithFullBinlogs())
	require.Equal(t, int64(3), requests[1].GetCheckPoints()[0].GetNumOfRows())
	require.Equal(t, uint64(10), requests[1].GetCheckPoints()[0].GetPosition().GetTimestamp())
	snapshot := view.ConsumeDirtyAndGetSnapshot()
	require.Equal(t, uint64(10), snapshot.GetCheckpointTimeTick())
	require.Equal(t, uint64(3), snapshot.GetStat().GetModifiedRows())
	require.Len(t, snapshot.GetPersistedStorage().GetBinlogs(), 1)
	require.Len(t, requests[1].GetStartPositions(), 1)
	start := requests[1].GetStartPositions()[0].GetStartPosition()
	require.Equal(t, uint64(10), start.GetTimestamp(), "first Insert, not CreateSegment")
	require.Equal(t, adaptor.MustGetMQWrapperIDFromMessage(rmq.NewRmqID(10)).Serialize(), start.GetMsgID(), "LastConfirmed, not the raw message ID 11")
	require.Equal(t, commonpb.WALName_RocksMQ, start.GetWALName())
	require.True(t, proto.Equal(start, requests[1].GetCheckPoints()[0].GetPosition()))

	// Simulate losing the successful first publication's SN snapshot. Replay
	// must rebuild the same first position already accepted by Coordinator.
	replayed := newObserveTestSegment(5)
	replayed.lifecycle, replayed.packWriter = view.lifecycle, view.packWriter
	original := view
	view = replayed
	completed := false
	observe(10, &completed)
	view.RequestPersistThrough(10)
	require.NoError(t, view.FlushInsertChunk(ctx, 10))
	require.True(t, completed)
	require.True(t, proto.Equal(start, requests[2].GetStartPositions()[0].GetStartPosition()))
	view = original

	// Once the SN snapshot is durable, recovery skips the first pack and
	// subsequent packs leave Coordinator's original StartPosition untouched.
	recovered := newSegmentViewFromMeta(snapshot, nil, runtimeConfig{lifecycle: view.lifecycle, packWriter: view.packWriter, owner: testSegmentOwner{}})
	view = recovered
	completed = false
	observe(20, &completed)
	view.mu.Lock()
	through = view.enqueuePendingFlushChunkLocked()
	view.mu.Unlock()
	require.NoError(t, view.FlushInsertChunk(ctx, through))
	require.True(t, completed)
	require.Len(t, recovered.meta.PersistedStorage.Binlogs, 2)
	for i, binlog := range recovered.meta.PersistedStorage.Binlogs {
		require.Same(t, binlog, recovered.durableMeta.PersistedStorage.Binlogs[i], "restored and newly flushed entries stay shared")
	}
	require.Same(t, recovered.meta.PersistedStorage.Statistics, recovered.durableMeta.PersistedStorage.Statistics)
	require.Empty(t, requests[3].GetStartPositions())
	require.Equal(t, uint64(20), requests[3].GetCheckPoints()[0].GetPosition().GetTimestamp())
	require.Equal(t, adaptor.MustGetMQWrapperIDFromMessage(rmq.NewRmqID(20)).Serialize(), requests[3].GetCheckPoints()[0].GetPosition().GetMsgID())
	_, err := view.lifecycle.CommitL1Segment(ctx, view.AssignmentMeta())
	require.NoError(t, err)
	require.True(t, requests[4].GetFlushed())
	require.Empty(t, requests[4].GetStartPositions())
	require.Empty(t, requests[4].GetCheckPoints(), "final commit preserves the already registered DmlPosition")
	view = original
	view.mu.Lock()
	pending := view.pending.takeAll()
	view.mu.Unlock()
	releaseMessages(pending.retainedHandles())
}

func TestGrowingPublicationRejectsInvalidLogID(t *testing.T) {
	ctx := t.Context()
	view := newObserveTestSegment(5)
	view.packWriter = &growingBulkPackWriter{}
	view.lifecycle = &segmentLifecycleWriter{}
	write := mockey.Mock((*growingBulkPackWriter).FlushInsertBuffer).Return(&flushResult{
		PersistedStorage: &streamingpb.L1SegmentPersistedStorage{
			Binlogs: []*streamingpb.L1SegmentBinLogs{{
				FieldBinlog: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "files/insert_log/1/2/3/100/0"}}}},
			}},
		},
	}, nil).Build()
	defer write.UnPatch()
	publish := mockey.Mock((*segmentLifecycleWriter).PersistGrowingSegment).Return(nil).Build()
	defer publish.UnPatch()

	raw := newObserveTestInsert(t, 10, []*messagespb.PartitionSegmentAssignment{newObserveTestAssignment(1, 3, 4)})
	batches, err := BuildInsertBatches(raw)
	require.NoError(t, err)
	owner := message.NewOwnedImmutableMessage(raw, nil)
	dispatch := owner.Clone()
	require.True(t, view.ObserveInsert(ctx, dispatch, batches[1]))
	dispatch.Release()
	owner.Release()
	view.mu.Lock()
	task := view.newFlushL1BufferTaskLocked()
	view.mu.Unlock()
	require.ErrorIs(t, task.Execute(ctx), merr.ErrDataIntegrity)
	require.Error(t, view.unrecoverableErr())
	require.Zero(t, publish.Times())
	require.EqualValues(t, 5, view.durableMeta.GetCheckpointTimeTick())
}
