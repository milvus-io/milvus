package recovery

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

type legacyMigrationCatalog struct {
	metastore.StreamingNodeCataLog
	anchor *streamingpb.WALCheckpoint
}

func (c *legacyMigrationCatalog) GetLegacyReplayAnchor(context.Context, string) (*streamingpb.WALCheckpoint, error) {
	return proto.CloneOf(c.anchor), nil
}

func mockLegacySchemaLookup(t *testing.T) {
	t.Helper()
	patch := mockey.Mock((*recoveryStorageImpl).describeCollectionSchema).Return(nil, merr.ErrCollectionNotFound).Build()
	t.Cleanup(func() { patch.UnPatch() })
}

// Exercise migration and real segment observation together: a boundary Insert
// must populate the pending buffer, and a boundary CreateSegment must restore
// an allocation removed during migration. Neither may be treated as completed.
func TestLegacyMigrationReplaysInclusiveBoundary(t *testing.T) {
	for _, boundary := range []string{"insert", "create_segment"} {
		for _, recovery := range []string{"initial", "restart", "retry_after_components"} {
			t.Run(boundary+"/"+recovery, func(t *testing.T) {
				ctx := t.Context()
				mockLegacySchemaLookup(t)
				catalog := &legacyMigrationCatalog{}
				resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
				checkpoint := &utility.WALCheckpoint{
					MessageID: walimplstest.NewTestMessageID(90), TimeTick: 900,
					Magic: utility.RecoveryMagicStreamingInitialized,
				}
				channelMeta := newLegacyRecoveryTestVChannel("v1", 1, 10)
				allocation := &streamingpb.SegmentAssignmentMeta{
					CollectionId: 1, PartitionId: 10, SegmentId: 1, Vchannel: "v1",
					CheckpointTimeTick: 900,
					State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
					Stat:               &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 50},
				}
				if boundary == "create_segment" {
					allocation.Stat.CreateSegmentTimeTick = 100
				}
				durable := &datapb.SegmentInfo{
					ID: 1, CollectionID: 1, PartitionID: 10, InsertChannel: "v1",
					State: commonpb.SegmentState_Growing, NumOfRows: 5,
					DmlPosition: &msgpb.MsgPosition{Timestamp: 90},
				}
				if boundary == "create_segment" {
					durable = nil // Allocation must be removed and rebuilt by WAL.
				}
				seek := &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(10), TimeTick: 100}
				getCheckpoint := mockey.Mock((*recoveryStorageImpl).getLegacyVChannelCheckpoint).Return(seek, []int64{1}, nil).Build()
				defer getCheckpoint.UnPatch()
				getSegment := mockey.Mock((*recoveryStorageImpl).getLegacySegmentInfo).Return(durable, nil).Build()
				defer getSegment.UnPatch()
				vchannels := map[string]*streamingpb.VChannelMeta{"v1": channelMeta}
				segments := map[int64]*streamingpb.SegmentAssignmentMeta{1: allocation}
				savedCheckpoint := checkpoint.IntoProto()
				savedChannel := proto.Clone(channelMeta).(*streamingpb.VChannelMeta)
				savedSegment := proto.Clone(allocation).(*streamingpb.SegmentAssignmentMeta)
				saves := 0
				save := mockey.Mock((*legacyMigrationCatalog).SaveRecoverySnapshot).To(func(
					_ *legacyMigrationCatalog, _ context.Context, _ string, snapshot *metastore.WALRecoverySnapshot,
				) error {
					saves++
					if meta := snapshot.VChannels["v1"]; meta != nil {
						savedChannel = proto.Clone(meta).(*streamingpb.VChannelMeta)
					}
					if meta := snapshot.SegmentAssignments[1]; meta != nil {
						savedSegment = proto.Clone(meta).(*streamingpb.SegmentAssignmentMeta)
					}
					for _, id := range snapshot.RemovedSegmentIDs {
						if id == 1 {
							savedSegment = nil
						}
					}
					if recovery == "retry_after_components" && saves == 1 {
						catalog.anchor = proto.CloneOf(snapshot.LegacyReplayAnchor)
						return context.DeadlineExceeded
					}
					savedCheckpoint = proto.CloneOf(snapshot.ConsumeCheckpoint)
					return nil
				}).Build()
				defer save.UnPatch()
				newStore := func(cp *utility.WALCheckpoint) *recoveryStorageImpl {
					store := newTestRecoveryStorage(t, cp)
					t.Cleanup(store.closeRecoveryResources)
					return store
				}
				store := newStore(checkpoint)
				migrated, err := store.migrateLegacyRecoveryInfo(ctx, vchannels, segments)
				if recovery == "retry_after_components" {
					require.ErrorIs(t, err, context.DeadlineExceeded)
					require.False(t, migrated)
					require.True(t, proto.Equal(checkpoint.IntoProto(), savedCheckpoint))
					require.EqualValues(t, 900, savedChannel.GetCheckpointTimeTick())
					getCheckpoint.UnPatch()
					// The DataCoord seek has advanced since the interrupted migration.
					ids := []int64(nil)
					if savedSegment != nil {
						ids = []int64{1}
					}
					defer mockey.Mock((*recoveryStorageImpl).getLegacyVChannelCheckpoint).Return(checkpoint, ids, nil).Build().UnPatch()
					store = newStore(utility.NewWALCheckpointFromProto(savedCheckpoint))
					vchannels = map[string]*streamingpb.VChannelMeta{"v1": savedChannel}
					segments = make(map[int64]*streamingpb.SegmentAssignmentMeta)
					if savedSegment != nil {
						segments[1] = savedSegment
					}
					migrated, err = store.migrateLegacyRecoveryInfo(ctx, vchannels, segments)
				}
				require.NoError(t, err)
				require.True(t, migrated)
				require.Zero(t, savedCheckpoint.GetTimeTick())
				require.EqualValues(t, 900, savedCheckpoint.GetControlCheckpointTimeTick(), "control retains its independent frontier")
				require.Zero(t, store.ackTracker.CompletedPoint().TimeTick)
				if recovery == "restart" {
					store = newStore(utility.NewWALCheckpointFromProto(savedCheckpoint))
					vchannels = map[string]*streamingpb.VChannelMeta{"v1": savedChannel}
					segments = make(map[int64]*streamingpb.SegmentAssignmentMeta)
					if savedSegment != nil {
						segments[1] = savedSegment
					}
					migrated, err = store.migrateLegacyRecoveryInfo(ctx, vchannels, segments)
					require.NoError(t, err)
					require.False(t, migrated, "reopening V2 must not depend on an in-memory migrated flag")
				}

				// Leave persistence tasks queued so the snapshot demonstrates
				// replayed rows and the tracker cannot claim they are durable.
				submit := mockey.Mock(mockey.GetMethod(store.taskScheduler, "Submit")).Return(nodescheduler.TaskHandle(nil)).Build()
				defer submit.UnPatch()
				manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
					PChannel: store.channel.Name, VChannelMetas: vchannels, Segments: segments,
					Runtime: moduleapi.Runtime{Scheduler: store.taskScheduler, Notifier: store},
				})
				require.NoError(t, err)
				store.vchannelManager = manager
				store.installCheckpoint(store.checkpoint)
				stream := &blockingRecoveryStream{ch: make(chan message.ImmutableMessage, 3), closed: make(chan struct{})}
				insertTick := uint64(100)
				expectedRows := uint64(7)
				if boundary == "create_segment" {
					require.Empty(t, segments)
					stream.ch <- message.NewCreateSegmentMessageBuilderV2().WithVChannel("v1").
						WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 10, SegmentId: 1}).
						WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().WithTimeTick(100).
						WithLastConfirmed(seek.MessageID).IntoImmutableMessage(walimplstest.NewTestMessageID(11))
					insertTick, expectedRows = 101, 2
				}
				stream.ch <- message.NewInsertMessageBuilderV1().WithVChannel("v1").
					WithHeader(&message.InsertMessageHeader{
						CollectionId: 1, Partitions: []*messagespb.PartitionSegmentAssignment{{
							PartitionId: 10, Rows: 2, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 1},
						}},
					}).WithBody(&msgpb.InsertRequest{NumRows: 2}).MustBuildMutable().WithTimeTick(insertTick).
					WithLastConfirmed(seek.MessageID).IntoImmutableMessage(walimplstest.NewTestMessageID(12))
				barrier := message.NewRecoveryBarrierMessageBuilderV2().WithVChannel("").
					WithHeader(&message.RecoveryBarrierMessageHeader{}).WithBody(&message.RecoveryBarrierMessageBody{}).
					MustBuildMutable().WithTimeTick(200).WithLastConfirmed(seek.MessageID).
					IntoImmutableMessage(walimplstest.NewTestMessageID(13))
				stream.ch <- barrier
				builder := &recordingRecoveryStreamBuilder{stream: stream}
				snapshot, err := store.runBoundedRecovery(ctx, builder, barrier)
				require.NoError(t, err)
				require.True(t, seek.MessageID.EQ(builder.param.StartCheckpoint))
				state, ok := snapshot.WritePathRecovery.GrowingSegments[1]
				require.True(t, ok, "the boundary allocation must survive recovery")
				require.Equal(t, expectedRows, state.Stat.GetModifiedRows(), "the boundary rows must enter the real segment buffer")
				require.Zero(t, store.ackTracker.CompletedPoint().TimeTick, "unpersisted rows must hold back the completed prefix")
			})
		}
	}
}

func TestLegacyMigrationReconcilesSegmentCatalogs(t *testing.T) {
	legacy := map[int64]*streamingpb.SegmentAssignmentMeta{
		1: {CollectionId: 10, PartitionId: 20, SegmentId: 1, Vchannel: "v1", CheckpointTimeTick: 900, Stat: &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 10, ModifiedRows: 999}},
		3: {CollectionId: 10, PartitionId: 20, SegmentId: 3, Vchannel: "v1", CheckpointTimeTick: 900, Stat: &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 200}},
	}
	durable := map[int64]*datapb.SegmentInfo{
		1: {ID: 1, CollectionID: 10, PartitionID: 20, InsertChannel: "v1", State: commonpb.SegmentState_Growing, NumOfRows: 5, DmlPosition: &msgpb.MsgPosition{Timestamp: 100}},
		2: {ID: 2, CollectionID: 10, PartitionID: 20, InsertChannel: "v1", State: commonpb.SegmentState_Sealed, NumOfRows: 7, StartPosition: &msgpb.MsgPosition{Timestamp: 20}, DmlPosition: &msgpb.MsgPosition{Timestamp: 100}, ManifestPath: "prefix", SchemaVersion: 3},
	}
	patch := mockey.Mock((*recoveryStorageImpl).getLegacySegmentInfo).To(func(_ *recoveryStorageImpl, _ context.Context, id int64) (*datapb.SegmentInfo, error) {
		return durable[id], nil
	}).Build()
	defer patch.UnPatch()
	store := &recoveryStorageImpl{}
	cp := &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(90), TimeTick: 100}
	recovered, removed, err := store.rebuildLegacySegmentSnapshots(context.Background(), legacy, map[int64]string{1: "v1", 2: "v1"}, cp)
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{3}, removed)
	require.Len(t, recovered, 2)
	require.EqualValues(t, 5, recovered[1].GetStat().GetModifiedRows())
	require.EqualValues(t, 100, recovered[1].GetCheckpointTimeTick())
	require.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_SEALED, recovered[2].GetState())
	require.Equal(t, "prefix", recovered[2].GetPersistedStorage().GetManifestPath())
	require.EqualValues(t, 3, recovered[2].GetSchemaVersion())
	// Without a replayable creation, missing state cannot be silently omitted.
	cp.TimeTick = 201
	_, _, err = store.rebuildLegacySegmentSnapshots(context.Background(), legacy, map[int64]string{2: "v1"}, cp)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestLegacyMigrationEmptyRetiredAllocation(t *testing.T) {
	info := &datapb.SegmentInfo{ID: 2, CollectionID: 10, PartitionID: 20, InsertChannel: "v1", State: commonpb.SegmentState_Sealed}
	allocation, err := legacyAllocationFromDurable(info, 100)
	require.NoError(t, err)
	snapshot, keep, err := rebuildLegacySegmentSnapshot(allocation, info)
	require.NoError(t, err)
	require.True(t, keep)
	require.Zero(t, snapshot.GetStat().GetModifiedRows())
	require.EqualValues(t, 100, snapshot.GetCheckpointTimeTick())
	info.NumOfRows = 1
	_, err = legacyAllocationFromDurable(info, 100)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

// A V2 follower can stage its published baseline and consume the pinned suffix
// before the old writer seals. An interrupted V1 migration cannot enter staging.
func TestMigrationHandoffStagesOnlyCommittedFormat(t *testing.T) {
	ctx := t.Context()
	cp := &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 100, Magic: utility.RecoveryMagicStreamingInitialized}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	resource.InitForTest(t, resource.OptChunkManager(cm))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	target := types.PChannelInfo{Name: t.Name(), Term: 2}
	s := &FrozenSnapshot{Checkpoint: cp}
	require.NoError(t, s.Prepare(ctx, target, nil, nil))
	require.Nil(t, s.staged)
	cp.Magic = utility.RecoveryMagicRecoveryStorageV2
	store := walsummary.NewStore(cm, target.Name, target.Term)
	var err error
	s.summary, err = walsummary.ReadSnapshot(ctx, store, target.Term)
	require.NoError(t, err)
	buffer := replica.NewBuffer(0)
	defer buffer.Close()
	cursor, _, err := buffer.Pin(true)
	require.NoError(t, err)
	defer cursor.Close()
	tick := func(ts uint64) message.ImmutableMessage {
		return message.NewTimeTickMessageBuilderV1().WithAllVChannel().WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).MustBuildMutable().WithTimeTick(ts).WithLastConfirmed(cp.MessageID).IntoImmutableMessage(cp.MessageID)
	}
	buffer.Observe([]message.ImmutableMessage{tick(100), tick(101)}, 101)
	defer s.Close()
	require.NoError(t, s.Prepare(ctx, target, cursor, nil))
	require.NotNil(t, s.staged)
	require.True(t, s.staged.taskScheduler.staging.Load())
	require.EqualValues(t, 101, s.staged.ackTracker.CompletedPoint().TimeTick)
}

func TestMigrationFailsBeforeReplicaScannerCanOpen(t *testing.T) {
	ctx := t.Context()
	channel := types.PChannelInfo{Name: t.Name(), Term: 5}
	catalog := &legacyMigrationCatalog{}
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	cp := &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(10), TimeTick: 900, Term: 5, Magic: 99}
	_, err := MigrateReplicaCheckpoint(ctx, channel, cp)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	cp.Magic = utility.RecoveryMagicStreamingInitialized
	patch := mockey.Mock(readRecoveryMeta).Return(nil, nil, context.DeadlineExceeded).Build()
	_, err = MigrateReplicaCheckpoint(ctx, channel, cp)
	patch.UnPatch()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	patch = mockey.Mock(readRecoveryMeta).Return(nil, nil, nil).Build()
	defer patch.UnPatch()
	load := mockey.Mock((*legacyMigrationCatalog).GetLegacyReplayAnchor).Return(nil, context.DeadlineExceeded).Build()
	_, err = MigrateReplicaCheckpoint(ctx, channel, cp)
	load.UnPatch()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	catalog.anchor = (&utility.WALCheckpoint{MessageID: rmq.NewRmqID(2), TimeTick: 20}).IntoProto()
	_, err = MigrateReplicaCheckpoint(ctx, channel, cp)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.Equal(t, utility.RecoveryMagicStreamingInitialized, cp.Magic)
}

// A late component publication is visible even when it precedes publication
// of the next global checkpoint. An abandoned candidate must keep its WAL pin.
func TestUnconfirmedRecoveryRechecksComponents(t *testing.T) {
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	resource.InitForTest(t, resource.OptChunkManager(cm))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	target := types.PChannelInfo{Name: t.Name(), Term: 8}
	store := walsummary.NewStore(cm, target.Name, 7)
	cp := &utility.WALCheckpoint{TimeTick: 100, Term: 7, Magic: utility.RecoveryMagicRecoveryStorageV2, MessageID: walimplstest.NewTestMessageID(1)}
	for _, change := range []string{"vchannel", "segment", "summary", "checkpoint changed after claim", "read failure"} {
		t.Run(change, func(t *testing.T) {
			summary, err := walsummary.ReadSnapshot(ctx, store, 8)
			require.NoError(t, err)
			view := newLegacyRecoveryTestVChannel("v", 1, 2)
			view.CheckpointTimeTick = 100
			view.CollectionInfo.Partitions[0].State = streamingpb.PartitionState_PARTITION_STATE_NORMAL
			segment := newRecoveryTestGrowingSegment("v", 1, 4)
			segment.PartitionId, segment.CheckpointTimeTick, segment.Stat.CreateSegmentTimeTick = 2, 100, 10
			s := &FrozenSnapshot{
				Checkpoint: cp.Clone(), summary: summary,
				vchannels: map[string]*streamingpb.VChannelMeta{"v": view},
				segments:  map[int64]*streamingpb.SegmentAssignmentMeta{4: segment},
			}
			buf := replica.NewBuffer(100)
			defer buf.Close()
			cursor, _, err := buf.Pin(true)
			require.NoError(t, err)
			defer cursor.Close()
			defer s.Close()
			s.unconfirmed = true
			require.NoError(t, s.Prepare(ctx, target, cursor, nil))
			// Recovery normalizes its working copy. The durable segment must stay untouched.
			require.Nil(t, s.segments[4].PersistedStorage)
			claimed := cp.Clone()
			claimed.Term = 8
			actual := FrozenSnapshot{vchannels: s.vchannels, segments: s.segments, summary: summary}
			actual.Checkpoint = claimed.Clone()
			var readErr error
			switch change {
			case "vchannel":
				actual.vchannels = nil
			case "segment":
				actual.segments = nil
			case "summary":
				require.NoError(t, store.WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{}))
				actual.summary, err = walsummary.ReadSnapshot(ctx, store, 8)
				require.NoError(t, err)
			case "checkpoint changed after claim":
				actual.Checkpoint.TimeTick++
			case "read failure":
				readErr = context.DeadlineExceeded
			}
			defer mockey.Mock(ReadFrozenSnapshot).Return(&actual, readErr).Build().UnPatch()
			got, err := s.Confirm(ctx, target, claimed)
			if readErr != nil || change == "checkpoint changed after claim" {
				require.Error(t, err)
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.Same(t, &actual, got)
			require.Nil(t, s.staged)
		})
	}
}

// A torn read before the persistence drain can be retried after the claim.
// A drained source or a canceled promotion must surface the staging error.
func TestPrepareWriterSnapshotDiscardsPartialRecovery(t *testing.T) {
	resource.InitForTest(t)
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	for _, tc := range []struct {
		name            string
		drained, cancel bool
	}{
		{name: "speculative"},
		{name: "drained", drained: true},
		{name: "canceled", cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancel {
				cancel()
			}
			s := &FrozenSnapshot{
				Checkpoint: &utility.WALCheckpoint{Magic: utility.RecoveryMagicRecoveryStorageV2},
				vchannels:  map[string]*streamingpb.VChannelMeta{"v": {}},
				summary:    &walsummary.Snapshot{},
			}
			defer mockey.Mock(ReadFrozenSnapshot).Return(s, nil).Build().UnPatch()
			got, err := PrepareWriterSnapshot(ctx, types.PChannelInfo{Name: t.Name()}, nil, 0, nil, tc.drained)
			if tc.drained || tc.cancel {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
			} else {
				require.NoError(t, err)
			}
			require.Nil(t, got)
			require.Nil(t, s.staged)
		})
	}
}
