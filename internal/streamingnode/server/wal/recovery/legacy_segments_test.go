package recovery

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/segment"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/views/qviews"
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
				var discovered []int64
				if durable != nil {
					discovered = []int64{1}
				}
				getCheckpoint := mockey.Mock((*recoveryStorageImpl).getLegacyChannelRecoveryInfo).Return(seek, discovered, nil).Build()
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
					require.Nil(t, snapshot.ConsumeCheckpoint)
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
					defer mockey.Mock((*recoveryStorageImpl).getLegacyChannelRecoveryInfo).Return(checkpoint, ids, nil).Build().UnPatch()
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
				require.True(t, proto.Equal(checkpoint.IntoProto(), savedCheckpoint))
				require.EqualValues(t, 900, store.checkpoint.ControlCheckpointTimeTick, "control retains its independent frontier")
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
					require.True(t, migrated, "a restart before the first durable v2 prefix resumes the migration")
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

// Discovery can race DataCoord GC. An unavailable ID retries the lookup, while
// a conflicting owner or corrupt durable prefix must stop the migration.
func TestLegacyMigrationRejectsInvalidDiscoveredSegment(t *testing.T) {
	info := legacySchemaMigrationSegment(20, 1)
	var durable *datapb.SegmentInfo
	defer mockey.Mock((*recoveryStorageImpl).getLegacySegmentInfo).To(func(_ *recoveryStorageImpl, _ context.Context, _ int64) (*datapb.SegmentInfo, error) {
		return durable, nil
	}).Build().UnPatch()
	for _, tc := range []struct {
		name   string
		change func(*datapb.SegmentInfo)
		want   error
	}{
		{"disappeared", nil, merr.ErrServiceUnavailable},
		{"channel changed", func(s *datapb.SegmentInfo) { s.InsertChannel = "other" }, merr.ErrDataIntegrity},
		{"missing start", func(s *datapb.SegmentInfo) { s.StartPosition = nil }, merr.ErrDataIntegrity},
		{"unknown state", func(s *datapb.SegmentInfo) { s.State = commonpb.SegmentState(99) }, merr.ErrDataIntegrity},
		{"negative rows", func(s *datapb.SegmentInfo) { s.NumOfRows = -1 }, merr.ErrDataIntegrity},
		{"missing DML frontier", func(s *datapb.SegmentInfo) { s.DmlPosition = nil }, merr.ErrDataIntegrity},
		{"unknown storage format", func(s *datapb.SegmentInfo) { s.StorageVersion = 42 }, merr.ErrServiceUnimplemented},
	} {
		t.Run(tc.name, func(t *testing.T) {
			durable = nil
			if tc.change != nil {
				durable = proto.CloneOf(info)
				tc.change(durable)
			}
			recovered, _, err := (&recoveryStorageImpl{}).rebuildLegacySegmentSnapshots(t.Context(), nil, map[int64]string{info.ID: "v1"}, &utility.WALCheckpoint{TimeTick: 10})
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, recovered)
		})
	}
}

func TestLegacyMigrationRejectsInvalidVersionedComponents(t *testing.T) {
	rs := &recoveryStorageImpl{checkpoint: &utility.WALCheckpoint{Magic: utility.RecoveryMagicStreamingInitialized}}
	for _, tc := range []struct {
		name   string
		change func(*streamingpb.VChannelMeta, *streamingpb.SegmentAssignmentMeta)
	}{
		{"future channel version", func(v *streamingpb.VChannelMeta, _ *streamingpb.SegmentAssignmentMeta) { v.RecoveryVersion++ }},
		{"future segment version", func(_ *streamingpb.VChannelMeta, s *streamingpb.SegmentAssignmentMeta) { s.RecoveryVersion++ }},
		{"channel owner missing", func(v *streamingpb.VChannelMeta, _ *streamingpb.SegmentAssignmentMeta) {
			v.CollectionInfo.CollectionId = 0
		}},
		{"channel schema missing", func(v *streamingpb.VChannelMeta, _ *streamingpb.SegmentAssignmentMeta) {
			v.CollectionInfo.Schemas = nil
		}},
		{"channel schema body missing", func(v *streamingpb.VChannelMeta, _ *streamingpb.SegmentAssignmentMeta) {
			v.CollectionInfo.Schemas[0].Schema = nil
		}},
		{"channel schema ahead of checkpoint", func(v *streamingpb.VChannelMeta, _ *streamingpb.SegmentAssignmentMeta) { v.CheckpointTimeTick-- }},
		{"partition owner missing", func(v *streamingpb.VChannelMeta, _ *streamingpb.SegmentAssignmentMeta) {
			v.CollectionInfo.Partitions[0].PartitionId = 0
		}},
		{"segment owner missing", func(_ *streamingpb.VChannelMeta, s *streamingpb.SegmentAssignmentMeta) { s.SegmentId = 0 }},
		{"segment partition missing", func(_ *streamingpb.VChannelMeta, s *streamingpb.SegmentAssignmentMeta) { s.PartitionId = 0 }},
		{"segment channel missing", func(_ *streamingpb.VChannelMeta, s *streamingpb.SegmentAssignmentMeta) { s.Vchannel = "" }},
		{"unknown segment state", func(_ *streamingpb.VChannelMeta, s *streamingpb.SegmentAssignmentMeta) { s.State = 99 }},
		{"segment frontier missing", func(_ *streamingpb.VChannelMeta, s *streamingpb.SegmentAssignmentMeta) { s.CheckpointTimeTick = 0 }},
		{"segment create missing", func(_ *streamingpb.VChannelMeta, s *streamingpb.SegmentAssignmentMeta) {
			s.State = streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING
			s.Stat.CreateSegmentTimeTick = 0
		}},
		{"segment frontier before create", func(_ *streamingpb.VChannelMeta, s *streamingpb.SegmentAssignmentMeta) {
			s.Stat.CreateSegmentTimeTick = 201
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := legacySchemaMigrationVChannel()
			v.RecoveryVersion = utility.RecoveryMagicRecoveryStorageV2
			s := &streamingpb.SegmentAssignmentMeta{
				RecoveryVersion: utility.RecoveryMagicRecoveryStorageV2, CollectionId: 10, PartitionId: 20, SegmentId: 1, Vchannel: "v1",
				State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED, CheckpointTimeTick: 200,
				Stat: &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 10},
			}
			tc.change(v, s)
			migrated, err := rs.migrateLegacyRecoveryInfo(t.Context(), map[string]*streamingpb.VChannelMeta{"v1": v}, map[int64]*streamingpb.SegmentAssignmentMeta{1: s})
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.False(t, migrated)
		})
	}
}

func TestLegacyMigrationRetiredSegmentReplaysFirstInsert(t *testing.T) {
	const firstInsert = 100
	for _, tc := range []struct {
		name       string
		start, dml *msgpb.MsgPosition
		seek       uint64
		wantInsert bool
	}{
		{"first data position", &msgpb.MsgPosition{Timestamp: firstInsert}, nil, firstInsert, true},
		{"no segment position", nil, nil, firstInsert, true},
		{"physical replay precedes seek timestamp", nil, nil, firstInsert + 10, true},
		{"first batch already persisted", &msgpb.MsgPosition{Timestamp: firstInsert}, &msgpb.MsgPosition{Timestamp: firstInsert}, firstInsert, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &datapb.SegmentInfo{
				ID: 2, CollectionID: 10, PartitionID: 20, InsertChannel: "v1", State: commonpb.SegmentState_Growing,
				StartPosition: tc.start, DmlPosition: tc.dml,
			}
			if tc.dml != nil {
				info.NumOfRows = 2
			}
			meta, err := rebuildLegacySegmentSnapshot(nil, info, tc.seek)
			require.NoError(t, err)
			require.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_SEALED, meta.GetState())
			require.Equal(t, tc.dml.GetTimestamp(), meta.GetCheckpointTimeTick())
			require.NoError(t, validateRecoveredViewMeta(nil, map[int64]*streamingpb.SegmentAssignmentMeta{2: meta}, true))
			view := segment.NewSegmentViewFromMetaWithConfig(meta, nil, segment.ViewConfig{})
			require.True(t, view.Registered())
			create := message.NewCreateSegmentMessageBuilderV2().WithVChannel("v1").
				WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 10, PartitionId: 20, SegmentId: 2}).
				WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().
				WithTimeTick(firstInsert - 1).IntoImmutableMessage(walimplstest.NewTestMessageID(11))
			createOwner := message.NewOwnedImmutableMessage(create, nil)
			createHandle := createOwner.Clone()
			require.False(t, view.ObserveCreateSegmentMessageV2(t.Context(), message.MustAsRetainedImmutableCreateSegmentMessageV2(createHandle)))
			createHandle.Release()
			createOwner.Release()
			msg := message.NewInsertMessageBuilderV1().WithVChannel("v1").
				WithHeader(&message.InsertMessageHeader{CollectionId: 10, Partitions: []*messagespb.PartitionSegmentAssignment{{
					PartitionId: 20, Rows: 2, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 2},
				}}}).WithBody(&msgpb.InsertRequest{NumRows: 2}).MustBuildMutable().
				WithTimeTick(firstInsert).IntoImmutableMessage(walimplstest.NewTestMessageID(12))
			batches, err := segment.BuildInsertBatches(msg)
			require.NoError(t, err)
			owner := message.NewOwnedImmutableMessage(msg, nil)
			defer owner.Release()
			dispatch := owner.Clone()
			defer dispatch.Release()
			require.Equal(t, tc.wantInsert, view.ObserveInsert(t.Context(), dispatch, batches[2]))
			require.False(t, view.ObserveInsert(t.Context(), dispatch, batches[2]))
			require.EqualValues(t, 2, view.AssignmentMeta().GetStat().GetModifiedRows())
		})
	}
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
	s := &FrozenSnapshot{Checkpoint: cp.IntoProto()}
	require.NoError(t, s.Prepare(ctx, target, nil, nil))
	require.Nil(t, s.staged)
	s.Checkpoint.RecoveryMagic = utility.RecoveryMagicRecoveryStorageV2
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
	s.vchannels = map[string]*streamingpb.VChannelMeta{"v1": legacySchemaMigrationVChannel()}
	reader := &retentionProbe{}
	require.NoError(t, s.Prepare(ctx, target, cursor, reader))
	// Promotion installs the publisher-aware retention source after staging.
	writer := &retentionProbe{}
	WithQueryRetention(writer)(s.staged)
	s.staged.vchannelManager.Module("v1").ConsumeCleanupSnapshots(moduleapi.CleanupContext{PhysicalTimeTick: 101})
	require.Equal(t, []string{"v1"}, writer.seen)
	require.Empty(t, reader.seen)
	require.NotNil(t, s.staged)
	require.True(t, s.staged.taskScheduler.staging.Load())
	require.EqualValues(t, 101, s.staged.ackTracker.CompletedPoint().TimeTick)
}

func TestLegacyAlterWALMigrationGate(t *testing.T) {
	resource.InitForTest(t)
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	// Only an idle switch may reach the component metadata read.
	defer mockey.Mock(readRecoveryMeta).Return(nil, nil, context.DeadlineExceeded).Build().UnPatch()
	channel := types.PChannelInfo{Name: t.Name(), Term: 2}
	for _, tc := range []struct {
		stage streamingpb.AlterWALStage
		want  error
	}{
		{streamingpb.AlterWALStage_NONE, context.DeadlineExceeded},
		{streamingpb.AlterWALStage_FLUSHING, merr.ErrDataIntegrity},
		{streamingpb.AlterWALStage_ADVANCE_CHECKPOINT, merr.ErrDataIntegrity},
	} {
		t.Run(tc.stage.String(), func(t *testing.T) {
			cp := utility.NewWALCheckpointFromProto(&streamingpb.WALCheckpoint{
				MessageId:     walimplstest.NewTestMessageID(10).IntoProto(),
				RecoveryMagic: utility.RecoveryMagicStreamingInitialized,
				AlterWalState: &streamingpb.AlterWALState{Stage: tc.stage},
			})
			catalog := &legacyMigrationCatalog{}
			migrated, err := MigrateReplicaCheckpoint(t.Context(), channel, cp, catalog)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, migrated)

			rs := newRecoveryStorage(channel, cp, WithWriterCatalog(catalog))
			defer rs.closeRecoveryResources()
			require.ErrorIs(t, rs.recoverRecoveryInfoFromMeta(t.Context(), channel), tc.want)
		})
	}
}

func TestMigrationFailsBeforeReplicaScannerCanOpen(t *testing.T) {
	ctx := t.Context()
	channel := types.PChannelInfo{Name: t.Name(), Term: 5}
	catalog := &legacyMigrationCatalog{}
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	cp := &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(10), TimeTick: 900, Term: 5, Magic: 99}
	_, err := MigrateReplicaCheckpoint(ctx, channel, cp, catalog)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	cp.Magic = utility.RecoveryMagicStreamingInitialized
	patch := mockey.Mock(readRecoveryMeta).Return(nil, nil, context.DeadlineExceeded).Build()
	_, err = MigrateReplicaCheckpoint(ctx, channel, cp, catalog)
	patch.UnPatch()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	patch = mockey.Mock(readRecoveryMeta).Return(nil, nil, nil).Build()
	defer patch.UnPatch()
	load := mockey.Mock((*legacyMigrationCatalog).GetLegacyReplayAnchor).Return(nil, context.DeadlineExceeded).Build()
	_, err = MigrateReplicaCheckpoint(ctx, channel, cp, catalog)
	load.UnPatch()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	catalog.anchor = (&utility.WALCheckpoint{MessageID: rmq.NewRmqID(2), TimeTick: 20}).IntoProto()
	_, err = MigrateReplicaCheckpoint(ctx, channel, cp, catalog)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.Equal(t, utility.RecoveryMagicStreamingInitialized, cp.Magic)
}

func TestPrepareWriterSnapshotDiscardsPartialRecovery(t *testing.T) {
	resource.InitForTest(t)
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	s := &FrozenSnapshot{
		Checkpoint: (&utility.WALCheckpoint{Magic: utility.RecoveryMagicRecoveryStorageV2, MessageID: walimplstest.NewTestMessageID(1)}).IntoProto(),
		vchannels:  map[string]*streamingpb.VChannelMeta{"v": {}},
		summary:    &walsummary.Snapshot{},
	}
	defer mockey.Mock(ClaimWriterSnapshot).Return(s, nil).Build().UnPatch()
	got, err := PrepareWriterSnapshot(t.Context(), types.PChannelInfo{Name: t.Name()}, nil, 0, nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.Nil(t, got)
	require.Nil(t, s.staged)
}

func TestPrepareWriterSnapshotCatalogFailures(t *testing.T) {
	catalog := mock_metastore.NewMockStreamingNodeCataLog(t)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	channel := types.PChannelInfo{Name: t.Name(), Term: 8}
	for _, phase := range []string{"claim", "checkpoint", "components", "summary", "missing checkpoint"} {
		t.Run(phase, func(t *testing.T) {
			if phase == "claim" {
				defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).ClaimRecoveryWriter).Return(nil, context.DeadlineExceeded).Build().UnPatch()
			}
			var cp *streamingpb.WALCheckpoint
			if phase != "missing checkpoint" {
				cp = &streamingpb.WALCheckpoint{TimeTick: 10}
			}
			var cpErr, componentsErr, summaryErr error
			switch phase {
			case "checkpoint":
				cpErr = context.DeadlineExceeded
			case "components":
				componentsErr = context.DeadlineExceeded
			case "summary":
				summaryErr = context.DeadlineExceeded
			}
			defer mockey.Mock((*mock_metastore.MockStreamingNodeCataLog).GetConsumeCheckpoint).Return(cp, cpErr).Build().UnPatch()
			defer mockey.Mock(readRecoveryMeta).Return(nil, nil, componentsErr).Build().UnPatch()
			defer mockey.Mock(walsummary.ReadSnapshot).Return(nil, summaryErr).Build().UnPatch()
			staged, err := PrepareWriterSnapshot(t.Context(), channel, nil, 0, nil)
			require.Nil(t, staged)
			if phase == "missing checkpoint" {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
			} else {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}
		})
	}
}

type retentionProbe struct{ seen []string }

func (r *retentionProbe) OldestDataVersion(vc string) (qviews.DataVersion, bool) {
	r.seen = append(r.seen, vc)
	return qviews.DataVersion{}, true
}

func TestFrozenSnapshotPrepareRejectsUnsafeReplay(t *testing.T) {
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	resource.InitForTest(t, resource.OptChunkManager(cm))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	channel := types.PChannelInfo{Name: t.Name(), Term: 2}
	cp := &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10, Magic: utility.RecoveryMagicRecoveryStorageV2}
	for _, stage := range []string{"summary", "modules", "missing replay anchor"} {
		t.Run(stage, func(t *testing.T) {
			summary, err := walsummary.ReadSnapshot(t.Context(), walsummary.NewStore(cm, channel.Name, channel.Term), channel.Term)
			require.NoError(t, err)
			snapshot := &FrozenSnapshot{Checkpoint: cp.IntoProto(), summary: summary}
			defer snapshot.Close()
			buffer := replica.NewBuffer(10, replica.WithL1MaxBytes(0))
			defer buffer.Close()
			cursor, _, err := buffer.Pin(true)
			require.NoError(t, err)
			defer cursor.Close()
			buffer.Observe([]message.ImmutableMessage{message.NewTimeTickMessageBuilderV1().
				WithAllVChannel().WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).
				MustBuildMutable().WithTimeTick(11).WithLastConfirmed(cp.MessageID).
				IntoImmutableMessage(walimplstest.NewTestMessageID(2))}, 11)
			want := context.DeadlineExceeded
			switch stage {
			case "summary":
				defer mockey.Mock((*recoveryStorageImpl).newSummaryManager).Return(nil, want).Build().UnPatch()
			case "modules":
				defer mockey.Mock((*recoveryStorageImpl).initRecoveryModules).Return(want).Build().UnPatch()
			default:
				want = merr.ErrServiceUnavailable
			}
			require.ErrorIs(t, snapshot.Prepare(t.Context(), channel, cursor, nil), want)
			require.True(t, snapshot.staged.taskScheduler.staging.Load())
		})
	}
}

func TestFrozenSnapshotStagedBroadcastAck(t *testing.T) {
	for _, activate := range []bool{false, true} {
		t.Run(map[bool]string{false: "discard", true: "activate"}[activate], func(t *testing.T) {
			ctx := t.Context()
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			resource.InitForTest(t, resource.OptChunkManager(cm))
			t.Cleanup(resource.Resource().TimeTickInspector().Close)
			builder := &recordingRecoveryStreamBuilder{}
			cp := &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10, Magic: utility.RecoveryMagicRecoveryStorageV2}
			channel := builder.Channel()
			summary, err := walsummary.ReadSnapshot(ctx, walsummary.NewStore(cm, channel.Name, channel.Term), channel.Term)
			require.NoError(t, err)
			snapshot := &FrozenSnapshot{Checkpoint: cp.IntoProto(), summary: summary}
			defer snapshot.Close()
			buffer := replica.NewBuffer(0)
			defer buffer.Close()
			cursor, _, err := buffer.Pin(true)
			require.NoError(t, err)
			defer cursor.Close()

			events := make(chan uint64, 2)
			var newModule func(moduleapi.Runtime) *broadcastAckModule
			defer mockey.Mock(newBroadcastAckModule).Origin(&newModule).To(func(runtime moduleapi.Runtime) *broadcastAckModule {
				m := newModule(runtime)
				m.ack = func(_ context.Context, msg message.ImmutableMessage, _ *anypb.Any) error {
					events <- msg.TimeTick()
					return nil
				}
				return m
			}).Build().UnPatch()
			defer mockey.Mock(commitLegacyImportVChannel).To(func(_ context.Context, req *datapb.HandleCommitVchannelRequest) error {
				events <- req.CommitTimestamp
				return nil
			}).Build().UnPatch()
			msg := newBroadcastAckMessageWith(t, message.NewCommitImportMessageBuilderV2().
				WithHeader(&message.CommitImportMessageHeader{JobId: 42}).WithBody(&message.CommitImportMessageBody{}).
				WithBroadcast([]string{"v1"}, message.OptBuildBroadcastAckBarrier()), 1, 20)
			buffer.Observe([]message.ImmutableMessage{msg}, 20)
			require.NoError(t, snapshot.Prepare(ctx, channel, cursor, nil))
			staged := snapshot.staged
			staged.broadcastAck.dispatchReadyTasks()
			require.False(t, staged.flushBarrier.Allows("v1", 21))
			require.Empty(t, events)
			if !activate {
				snapshot.Close()
				require.Empty(t, events)
				require.False(t, staged.flushBarrier.Allows("v1", 21))
				return
			}

			probe := recoveryProbe(30, walimplstest.NewTestMessageID(11))
			builder.stream = recoveryLeg(t, probe)
			admission := replica.NewPersistenceAdmission(ctx)
			defer mockey.Mock(testRecoveryWriter.SaveRecoverySnapshot).Return(nil).Build().UnPatch()
			writer, _, err := snapshot.Recover(ctx, builder, cp, probe, WithWriterCatalog(testRecoveryWriter{}), WithWriterPersistence(admission),
				WithRecoveryComplete(func(*RecoverySnapshot) {
					require.True(t, staged.broadcastAck.staging.Load())
					require.Same(t, admission, staged.broadcastAck.admission.Load())
					require.Empty(t, events)
				}))
			require.NoError(t, err)
			defer writer.Close()
			require.EqualValues(t, 20, awaitAckEvent(t, events)) // Legacy commit.
			require.EqualValues(t, 20, awaitAckEvent(t, events)) // Broadcast ACK.
			require.Eventually(t, func() bool { return staged.flushBarrier.Allows("v1", 21) }, time.Second, time.Millisecond)
		})
	}
}

type minStartRangeReader struct {
	minStart message.MessageID
	msgs     []message.ImmutableMessage
}

func (r minStartRangeReader) ReadRange(_ context.Context, start message.MessageID, after, through uint64, _ string) ([]message.ImmutableMessage, error) {
	if start.LT(r.minStart) {
		return nil, merr.WrapErrServiceUnavailable("replica replay start position was truncated")
	}
	var out []message.ImmutableMessage
	for _, m := range r.msgs {
		if m.TimeTick() > after && m.TimeTick() <= through {
			out = append(out, m)
		}
	}
	return out, nil
}

func TestFrozenSnapshotPrepareAdvancesStaleReplicaCheckpoint(t *testing.T) {
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	resource.InitForTest(t, resource.OptChunkManager(cm))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)

	channel := types.PChannelInfo{Name: t.Name(), Term: 2}
	cp1ID := walimplstest.NewTestMessageID(10)
	cp2ID := walimplstest.NewTestMessageID(20)
	cp2 := &utility.WALCheckpoint{MessageID: cp2ID, TimeTick: 20, Magic: utility.RecoveryMagicRecoveryStorageV2}

	tickMsg := func(tt uint64, id int64) message.ImmutableMessage {
		return message.NewTimeTickMessageBuilderV1().
			WithAllVChannel().WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).
			MustBuildMutable().WithTimeTick(tt).WithLastConfirmed(walimplstest.NewTestMessageID(id)).
			IntoImmutableMessage(walimplstest.NewTestMessageID(id))
	}
	m20, m30 := tickMsg(20, 20), tickMsg(30, 30)
	reader := minStartRangeReader{minStart: cp2ID, msgs: []message.ImmutableMessage{m20, m30}}

	// Case 1: RO buffer lags at stale cp1 (10), evicted (10, 30], and physical WAL was
	// truncated to cp2 (20). Prepare must advance buffer & cursor to cp2 and succeed.
	summary, err := walsummary.ReadSnapshot(t.Context(), walsummary.NewStore(cm, channel.Name, channel.Term), channel.Term)
	require.NoError(t, err)
	b := replica.NewBuffer(10, replica.WithCheckpointID(cp1ID), replica.WithRangeReader(reader), replica.WithL1MaxBytes(0))
	defer b.Close()
	b.Observe([]message.ImmutableMessage{m20, m30}, 30)
	cursor, _, err := b.Pin(true)
	require.NoError(t, err)
	defer cursor.Close()

	snapshot := &FrozenSnapshot{Checkpoint: cp2.IntoProto(), summary: summary}
	defer snapshot.Close()
	require.NoError(t, snapshot.Prepare(t.Context(), channel, cursor, nil))

	// Case 2: RO scanner lags behind catalog checkpoint (b.through=15 < cp2.TimeTick=20).
	bLag := replica.NewBuffer(10, replica.WithCheckpointID(cp1ID), replica.WithRangeReader(reader), replica.WithL1MaxBytes(0))
	defer bLag.Close()
	bLag.Observe([]message.ImmutableMessage{tickMsg(15, 15)}, 15)
	cLag, _, err := bLag.Pin(true)
	require.NoError(t, err)
	defer cLag.Close()

	snapshotLag := &FrozenSnapshot{Checkpoint: cp2.IntoProto(), summary: summary}
	defer snapshotLag.Close()
	require.NoError(t, snapshotLag.Prepare(t.Context(), channel, cLag, nil))
}
