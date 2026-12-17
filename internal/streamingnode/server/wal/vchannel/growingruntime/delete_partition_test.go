package growingruntime

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestDeletePartitionIsolation(t *testing.T) {
	for _, mode := range []string{"live", "live_txn", "bootstrap", "bootstrap_txn"} {
		for _, scope := range []struct {
			name       string
			partition  int64
			segmentIDs []int64
		}{
			{"partition_10", 10, []int64{1, 2}},
			{"partition_20", 20, []int64{3}},
			{"absent_partition", 30, nil},
			{"all_partitions", common.AllPartitionsID, []int64{1, 2, 3}},
		} {
			t.Run(mode+"/"+scope.name, func(t *testing.T) {
				r := newRuntime()
				defer r.Close()
				// Identical primary keys can exist in different partitions. Check
				// the recipients before segcore applies the delete to those keys.
				var visited []int64
				patch := mockey.Mock((*growingSegment).applyDelete).To(func(s *growingSegment, _ context.Context, keys storage.PrimaryKeys, timestamps []typeutil.Timestamp) error {
					visited = append(visited, s.segmentID)
					require.Equal(t, int64(1), keys.Get(0).GetValue())
					require.Equal(t, []uint64{100}, timestamps, "transaction deletes use the commit timestamp")
					return nil
				}).Build()
				defer patch.UnPatch()
				msg := newPartitionDeleteMessage(t, scope.partition, strings.HasSuffix(mode, "_txn"))
				if strings.HasPrefix(mode, "bootstrap") {
					manager := walsummary.NewManager(walsummary.ManagerConfig{PChannel: "p1"})
					manager.ObserveMessage(context.Background(), msg)
					stream := walsummary.NewStream(manager)
					defer stream.Close()
					require.NoError(t, r.Prepare(context.Background(), walview.VChannelWALView{
						VChannel: "v1", CollectionID: 1,
						BaseGrowingTimeTick: 100, BaseTransformTimeTick: 100,
						TransformLogStream: stream,
						SegmentSnapshot: walview.VisibleSegmentSnapshot{Segments: []walview.VisibleSegment{
							{SegmentID: 1, PartitionID: 10},
							{SegmentID: 2, PartitionID: 10},
							{SegmentID: 3, PartitionID: 20},
						}},
					}))
				} else {
					for id, partition := range map[int64]int64{1: 10, 2: 10, 3: 20} {
						require.True(t, r.addSegment(newGrowingSegment(nil, id, partition)))
					}
					require.NoError(t, r.dispatchMessage(context.Background(), msg, false, true))
				}
				require.ElementsMatch(t, scope.segmentIDs, visited)
			})
		}
	}
}

func TestBootstrapRetriesTransformReads(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	store := walsummary.NewStore(cm, "p1", 1)
	entry := messageutil.BuildTransformLogEntry(newPartitionDeleteMessage(t, 10, true), messageutil.TransformEntryOption{})
	footer, size, err := store.WriteChunk(ctx, 0, map[string]*walsummary.ChunkSections{
		"v1": {Transform: []*streamingpb.VChannelSummaryTransformRecord{{TimeTick: entry.GetTimeTick(), Delete: entry.GetDelete()}}},
	}, walsummary.TimeTickRange{Start: 1, End: 100})
	require.NoError(t, err)
	require.NoError(t, store.WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{
		Chunks: []*streamingpb.PChannelSummaryChunkIndexEntry{{
			Generation: 0, Term: 1, ObjectSize: size, StartTimeTick: 1, EndTimetick: 100, Vchannels: footer.GetChunks(),
		}},
		Coverage: &streamingpb.SummaryCoverage{Generation: 0, Term: 1, StartTimeTick: 1, EndTimeTick: 100},
	}))
	manager := walsummary.NewManager(walsummary.ManagerConfig{PChannel: "p1", Term: 1, Store: store})
	require.NoError(t, manager.Restore(ctx))
	// Inject below the shared load so bootstrap exercises real chunk retry,
	// decoding and delivery rather than bypassing the owner of retries.
	var reads atomic.Int64
	var original func(*storage.LocalChunkManager, context.Context, string) ([]byte, error)
	readPatch := mockey.Mock((*storage.LocalChunkManager).Read).Origin(&original).To(func(cm *storage.LocalChunkManager, ctx context.Context, key string) ([]byte, error) {
		if reads.Add(1) <= 2 {
			return nil, merr.ErrIoTooManyRequests
		}
		return original(cm, ctx, key)
	}).Build()
	defer readPatch.UnPatch()
	var applied int
	applyPatch := mockey.Mock((*growingSegment).applyDelete).To(func(s *growingSegment, _ context.Context, keys storage.PrimaryKeys, timestamps []typeutil.Timestamp) error {
		applied++
		require.Equal(t, int64(1), s.segmentID)
		require.Equal(t, int64(1), keys.Get(0).GetValue())
		require.Equal(t, []uint64{100}, timestamps, "replay preserves the transaction commit timestamp")
		return nil
	}).Build()
	defer applyPatch.UnPatch()
	stream := walsummary.NewStream(manager)
	defer stream.Close()
	r := newRuntime()
	defer r.Close()
	require.NoError(t, r.Prepare(ctx, walview.VChannelWALView{
		VChannel: "v1", CollectionID: 1,
		BaseGrowingTimeTick: 100, BaseTransformTimeTick: 100,
		TransformLogStream: stream,
		SegmentSnapshot: walview.VisibleSegmentSnapshot{Segments: []walview.VisibleSegment{
			{SegmentID: 1, PartitionID: 10},
		}},
	}))
	require.Equal(t, int64(3), reads.Load())
	require.Equal(t, 1, applied, "temporary read failures must not duplicate application")
	require.Equal(t, uint64(100), r.AppliedTransformTimeTick())
}

func TestPartitionDeleteNoopInputs(t *testing.T) {
	r := newRuntime()
	defer r.Close()
	require.True(t, r.addSegment(newGrowingSegment(nil, 1, 10)))
	patch := mockey.Mock((*growingSegment).applyDelete).Return(context.Canceled).Build()
	defer patch.UnPatch()
	ctx := context.Background()
	empty := message.NewDeleteMessageBuilderV1().WithVChannel("v1").
		WithHeader(&message.DeleteMessageHeader{CollectionId: 1}).WithBody(&msgpb.DeleteRequest{
		PartitionID: 10,
		PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{}}},
	}).MustBuildMutable().WithTimeTick(100).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(100))
	require.NoError(t, r.applyLiveDeleteMessage(ctx, empty))
	require.NoError(t, r.applyTransformLogEntry(ctx, nil))
	require.NoError(t, r.applyTransformLogEntry(ctx, &streamingpb.TransformLogEntry{}))
	require.Zero(t, patch.Times(), "empty deletes must not reach segcore")
}

func TestPartitionDeletePropagatesFailure(t *testing.T) {
	for _, replay := range []bool{false, true} {
		r := newRuntime()
		require.True(t, r.addSegment(newGrowingSegment(nil, 1, 10)))
		require.True(t, r.addSegment(newGrowingSegment(nil, 2, 10)))
		patch := mockey.Mock((*growingSegment).applyDelete).Return(context.Canceled).Build()
		msg := newPartitionDeleteMessage(t, 10, false)
		var err error
		if replay {
			err = r.applyTransformLogEntry(context.Background(), messageutil.BuildTransformLogEntry(msg, messageutil.TransformEntryOption{}))
		} else {
			err = r.dispatchMessage(context.Background(), msg, false, true)
		}
		calls := patch.Times()
		patch.UnPatch()
		r.Close()
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, calls, "stop applying the delete after the first failure")
	}
}

func newPartitionDeleteMessage(t *testing.T, partitionID int64, transactional bool) message.ImmutableMessage {
	t.Helper()
	timestamp := uint64(100)
	if transactional {
		timestamp = 99
	}
	deleted := message.NewDeleteMessageBuilderV1().WithVChannel("v1").
		WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).
		WithBody(&msgpb.DeleteRequest{
			CollectionID: 1,
			PartitionID:  partitionID,
			PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
			Timestamps:   []uint64{timestamp},
		}).MustBuildMutable().WithTimeTick(timestamp).
		WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(int64(timestamp)))
	if !transactional {
		return deleted
	}
	txnContext := message.TxnContext{TxnID: 100, Keepalive: time.Second}
	begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().WithTxnContext(txnContext).WithTimeTick(98).
		WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(98))
	commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).
		MustBuildMutable().WithTxnContext(txnContext).WithTimeTick(100).
		WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(100))
	txn, err := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin)).
		Add(deleted).Build(message.MustAsImmutableCommitTxnMessageV2(commit))
	require.NoError(t, err)
	return txn
}

func TestDeleteSkipsParsingWithoutMatchingSegments(t *testing.T) {
	var nilRuntime *Runtime
	require.Nil(t, nilRuntime.segmentsSnapshotForPartition(10))

	r := newRuntime()
	defer r.Close()
	r.segments[1] = &growingSegment{segmentID: 1, partitionID: 10}

	var parseCalls atomic.Int32
	var origParse func(*schemapb.IDs) storage.PrimaryKeys
	parsePatch := mockey.Mock(storage.ParseIDs2PrimaryKeysBatch).Origin(&origParse).To(func(ids *schemapb.IDs) storage.PrimaryKeys {
		parseCalls.Add(1)
		return origParse(ids)
	}).Build()
	defer parsePatch.UnPatch()

	var applied atomic.Int32
	applyPatch := mockey.Mock((*growingSegment).applyDelete).To(func(_ *growingSegment, _ context.Context, _ storage.PrimaryKeys, _ []typeutil.Timestamp) error {
		applied.Add(1)
		return nil
	}).Build()
	defer applyPatch.UnPatch()

	// Partition mismatch skips parsing for both live delete and transform log replay.
	require.NoError(t, r.applyLiveDeleteMessage(context.Background(), newPartitionDeleteMessage(t, 20, false)))
	require.NoError(t, r.applyTransformLogEntry(context.Background(), &streamingpb.TransformLogEntry{
		TimeTick: 100,
		Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
			Blocks: []*streamingpb.TransformDeleteBlock{{
				PartitionId: 20,
				PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
			}},
		}},
	}))
	require.Zero(t, parseCalls.Load())
	require.Zero(t, applied.Load())

	// Matching partition parses once per delete block.
	require.NoError(t, r.applyLiveDeleteMessage(context.Background(), newPartitionDeleteMessage(t, 10, false)))
	require.Equal(t, int32(1), parseCalls.Load())
	require.Equal(t, int32(1), applied.Load())
}
