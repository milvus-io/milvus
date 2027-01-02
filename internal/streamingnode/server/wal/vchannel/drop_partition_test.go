// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package vchannel

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/l0materializer"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/segment"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestCollectionBarrierFlushesAllEarlierSegmentsBeforeL0Completion(t *testing.T) {
	for _, tc := range []struct {
		name           string
		emptyPartition bool
		snapshot       bool
		generic        bool
		createAll      bool
	}{
		{name: "drop_nonempty"},
		{name: "drop_empty", emptyPartition: true},
		{name: "snapshot_nonempty", snapshot: true},
		{name: "snapshot_empty", emptyPartition: true, snapshot: true},
		{name: "generic_index_barrier", generic: true},
		{name: "generic_empty_barrier", generic: true, emptyPartition: true},
		{name: "create_all_snapshots", createAll: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			scheduler := &recordingVChannelScheduler{}
			lifecycle := segment.NewSegmentLifecycleWriter(nil, 1)
			var committed []int64
			patch := mockey.Mock(mockey.GetMethod(lifecycle, "CommitL1SegmentWithTransformStart")).To(func(_ context.Context, meta *streamingpb.SegmentAssignmentMeta, _ uint64) (*viewpb.DataVersion, error) {
				committed = append(committed, meta.GetSegmentId())
				return &viewpb.DataVersion{StreamingVersion: 1}, nil
			}).Build()
			defer patch.UnPatch()
			metas := map[int64]*streamingpb.SegmentAssignmentMeta{
				2: newMaterializationBlockerMeta(2, 50, false),
				// Metadata can be ahead of replay. Segments created after this request
				// must remain growing and do not block completion through 100.
				3: newMaterializationBlockerMeta(3, 150, false),
			}
			expectedCommits := []int64{2}
			if !tc.emptyPartition {
				metas[1] = newMaterializationBlockerMeta(1, 40, false)
				expectedCommits = append(expectedCommits, 1)
			}
			for _, meta := range metas {
				meta.State = streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING
			}
			metas[3].PartitionId = 2
			summary := walsummary.NewManager(walsummary.ManagerConfig{})
			module, err := NewModule(ModuleConfig{
				PChannel: "p1", VChannel: "v1",
				VChannelMeta: &streamingpb.VChannelMeta{
					Vchannel: "v1", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
					CollectionInfo: &streamingpb.CollectionInfoOfVChannel{CollectionId: 1, Partitions: []*streamingpb.PartitionInfoOfVChannel{
						{PartitionId: 1, State: streamingpb.PartitionState_PARTITION_STATE_NORMAL},
						{PartitionId: 2, State: streamingpb.PartitionState_PARTITION_STATE_NORMAL},
					}},
				},
				Segments: metas, SegmentLifecycle: lifecycle, SummaryManager: summary,
				Runtime: moduleapi.Runtime{Scheduler: scheduler},
			})
			require.NoError(t, err)
			raw := message.NewDropPartitionMessageBuilderV1().WithVChannel("v1").
				WithHeader(&message.DropPartitionMessageHeader{CollectionId: 1, PartitionId: 1}).
				WithBody(&message.DropPartitionRequest{}).MustBuildMutable().WithTimeTick(100).
				WithLastConfirmed(walimplstest.NewTestMessageID(100)).IntoImmutableMessage(walimplstest.NewTestMessageID(101))
			if tc.snapshot {
				raw = message.NewCreateSnapshotMessageBuilderV2().WithVChannel("v1").
					WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 1, Name: "snapshot"}).
					WithBody(&message.CreateSnapshotMessageBody{}).MustBuildMutable().WithTimeTick(100).
					WithLastConfirmed(walimplstest.NewTestMessageID(100)).IntoImmutableMessage(walimplstest.NewTestMessageID(101))
			} else if tc.createAll {
				raw = batchSnapshotCut(100, message.BroadcastAckModeNone)
			}
			if tc.generic {
				b := message.NewCreateIndexMessageBuilderV2().WithHeader(&message.CreateIndexMessageHeader{CollectionId: 1}).WithBody(&message.CreateIndexMessageBody{}).WithBroadcast([]string{"v1"}, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast().WithBroadcastID(42)
				raw = b.SplitIntoMutableMessage()[0].WithTimeTick(100).WithLastConfirmed(walimplstest.NewTestMessageID(100)).IntoImmutableMessage(walimplstest.NewTestMessageID(101))
			}
			tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
			owner := tracker.Track(raw)
			retained := owner.Clone()
			summary.ObserveMessage(ctx, raw)
			observed, observeErr := module.ObserveMessage(ctx, retained)
			require.NoError(t, observeErr)
			require.True(t, observed)
			retained.Release()
			owner.Release()
			if tc.generic {
				require.Empty(t, scheduler.tasks, "ACK mode must not introduce L1/L0 Flush")
				require.Empty(t, committed)
				for _, view := range module.segments {
					require.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING, view.AssignmentMeta().GetState())
				}
				require.Zero(t, module.l0Materializer.MaterializedTimeTick())
				require.EqualValues(t, 100, tracker.CompletedPoint().TimeTick)
				return
			}
			expectedState := streamingpb.PartitionState_PARTITION_STATE_NORMAL
			if tc.snapshot {
				expectedState = streamingpb.PartitionState_PARTITION_STATE_NORMAL
			}
			require.Equal(t, expectedState, module.vchannelView.meta.CollectionInfo.Partitions[0].State)
			require.Equal(t, streamingpb.PartitionState_PARTITION_STATE_NORMAL, module.vchannelView.meta.CollectionInfo.Partitions[1].State)
			require.Zero(t, tracker.CompletedPoint().TimeTick)
			require.Len(t, scheduler.tasks, len(expectedCommits), "L0 admission waits for all earlier final commits")
			for i := range expectedCommits {
				require.NoError(t, scheduler.tasks[i].Execute(ctx))
				if !tc.createAll || i < len(expectedCommits)-1 {
					require.Zero(t, tracker.CompletedPoint().TimeTick, "remaining L1 or L0 work still holds the request")
				}
			}
			require.ElementsMatch(t, expectedCommits, committed)
			if tc.createAll {
				// An empty Summary window has no L0 dependency. The L1 handles
				// still fence the cut without writing a new VChannelMeta.
				require.Len(t, scheduler.tasks, len(expectedCommits))
				require.EqualValues(t, 100, tracker.CompletedPoint().TimeTick)
				require.Zero(t, module.vchannelView.AssignmentMeta().GetTransformMaterializedTimeTick())
				require.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING, module.segments[3].AssignmentMeta().GetState())
				return
			}
			require.Len(t, scheduler.tasks, len(expectedCommits)+1)
			require.NoError(t, scheduler.tasks[len(expectedCommits)].Execute(ctx))
			if !tc.snapshot {
				require.Zero(t, tracker.CompletedPoint().TimeTick, "Drop waits for child tombstone publication")
				for _, snapshot := range module.ConsumeDirtySnapshots() {
					snapshot.MarkPersisted()
				}
				require.Equal(t, streamingpb.PartitionState_PARTITION_STATE_TOMBSTONED, module.vchannelView.meta.CollectionInfo.Partitions[0].State)
			}
			require.Equal(t, uint64(100), module.l0Materializer.MaterializedTimeTick())
			require.Equal(t, uint64(100), tracker.CompletedPoint().TimeTick)
			require.Equal(t, uint64(100), module.vchannelView.AssignmentMeta().GetTransformMaterializedTimeTick())
			require.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING, module.segments[3].AssignmentMeta().GetState())
		})
	}
}

func TestCreateAllSnapshotsSeparatesRecoveredAndLiveDeletes(t *testing.T) {
	ctx := t.Context()
	// Delete@90 is durable in Summary and will not be replayed from the WAL.
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	scheduler := &recordingVChannelScheduler{}
	source := walsummary.NewManager(walsummary.ManagerConfig{
		PChannel: "p1", Term: 1, Store: walsummary.NewStore(cm, "p1", 1),
		Runtime: moduleapi.Runtime{Scheduler: scheduler},
	})
	var released bool
	observeSummaryDelete(t, source, "v1", 90, &released)
	require.True(t, released)
	source.RequestFlushThrough(90)
	for i := 0; i < len(scheduler.tasks); i++ {
		require.NoError(t, scheduler.tasks[i].Execute(ctx))
	}
	require.EqualValues(t, 90, source.LastAcked())

	summary := walsummary.NewManager(walsummary.ManagerConfig{
		PChannel: "p1", Term: 2, Store: walsummary.NewStore(cm, "p1", 2),
	})
	require.NoError(t, summary.Restore(ctx))
	scheduler.tasks = nil
	lifecycle := segment.NewSegmentLifecycleWriter(nil, 1)
	defer mockey.Mock(mockey.GetMethod(lifecycle, "CommitL1SegmentWithTransformStart")).
		Return(&viewpb.DataVersion{StreamingVersion: 1}, nil).Build().UnPatch()
	var batches []l0materializer.MaterializeRequest
	defer mockey.Mock((*l0materializer.SyncMaterializer).Materialize).To(func(_ *l0materializer.SyncMaterializer, _ context.Context, req l0materializer.MaterializeRequest) error {
		batches = append(batches, req)
		return nil
	}).Build().UnPatch()
	meta := newMaterializationBlockerMeta(1, 50, false)
	meta.State = streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING
	module, err := NewModule(ModuleConfig{
		PChannel: "p1", VChannel: "v1", VChannelMeta: &streamingpb.VChannelMeta{Vchannel: "v1", TransformMaterializedTimeTick: 50},
		Segments: map[int64]*streamingpb.SegmentAssignmentMeta{1: meta}, SegmentLifecycle: lifecycle,
		SummaryManager: summary, Runtime: moduleapi.Runtime{Scheduler: scheduler},
		L0Materializer: &l0materializer.SyncMaterializer{}, L0MaterializeBytes: 1 << 20,
	})
	require.NoError(t, err)
	tracker := messageack.NewTracker(utility.WALCheckpoint{TimeTick: 90}, nil, nil)
	cut := func(tt uint64, mode message.BroadcastAckMode) {
		t.Helper()
		raw := batchSnapshotCut(tt, mode)
		require.NoError(t, summary.ObserveForRecovery(ctx, raw))
		owner := tracker.Track(raw)
		defer owner.Release()
		handle := owner.Clone()
		defer handle.Release()
		observed, err := module.ObserveMessage(ctx, handle)
		require.NoError(t, err)
		require.True(t, observed)
	}
	cut(100, message.BroadcastAckModeNone)
	observeVChannelDelete(t, module, "v1", 110, summary)
	cut(120, message.BroadcastAckModeBarrier)
	observeVChannelDelete(t, module, "v1", 130, summary)
	require.Len(t, scheduler.tasks, 1, "only L1 can run before final publication")
	require.NoError(t, scheduler.tasks[0].Execute(ctx))
	require.Less(t, tracker.CompletedPoint().TimeTick, uint64(100))
	for i, tt := range []uint64{100, 120} {
		require.Len(t, scheduler.tasks, i+2)
		require.NoError(t, scheduler.tasks[i+1].Execute(ctx))
		require.Len(t, batches, i+1)
		require.Equal(t, tt, batches[i].TargetTimeTick)
		require.Len(t, batches[i].Entries, 1)
		require.Equal(t, tt-10, batches[i].Entries[0].GetTimeTick())
		require.Equal(t, tt, tracker.CompletedPoint().TimeTick)
		require.Equal(t, tt, module.vchannelView.MaterializedTimeTick())
	}
	require.Len(t, scheduler.tasks, 3, "the post-cut tail stays buffered")
	cut(140, message.BroadcastAckModeNone)
	require.Len(t, scheduler.tasks, 4)
	require.NoError(t, scheduler.tasks[3].Execute(ctx))
	require.Len(t, batches, 3)
	require.Len(t, batches[2].Entries, 1)
	require.EqualValues(t, 130, batches[2].Entries[0].GetTimeTick())
	persistDirtySnapshots(module)
	cut(150, message.BroadcastAckModeBarrier)
	require.EqualValues(t, 150, tracker.CompletedPoint().TimeTick)
	require.Len(t, scheduler.tasks, 4, "an idle channel needs no further L0 task")
	require.Empty(t, module.ConsumeDirtySnapshots(), "an empty cut must not dirty VChannelMeta")
}

func batchSnapshotCut(tt uint64, mode message.BroadcastAckMode) message.ImmutableMessage {
	builder := message.NewCreateAllSnapshotsMessageBuilderV2().
		WithHeader(&message.CreateAllSnapshotsMessageHeader{JobId: int64(tt)}).
		WithBody(&message.CreateAllSnapshotsMessageBody{})
	if mode == message.BroadcastAckModeNone {
		builder.WithUnreplicable()
	}
	broadcast := builder.WithClusterLevelBroadcast(message.ClusterChannels{
		Channels: []string{"p1"}, ControlChannel: "p1_vcchan",
	}, message.OptBuildBroadcastAckMode(mode)).MustBuildBroadcast().WithBroadcastID(tt)
	return broadcast.SplitIntoMutableMessage()[0].WithTimeTick(tt).
		WithLastConfirmed(walimplstest.NewTestMessageID(int64(tt - 1))).IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
}

func TestWritePathRecoveryExcludesRetiredPartitions(t *testing.T) {
	meta := &streamingpb.VChannelMeta{
		Vchannel: "v1", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
			CollectionId: 100,
			Partitions: []*streamingpb.PartitionInfoOfVChannel{
				{PartitionId: 1, State: streamingpb.PartitionState_PARTITION_STATE_NORMAL},
				{PartitionId: 2, State: streamingpb.PartitionState_PARTITION_STATE_NORMAL},
				{PartitionId: 3, State: streamingpb.PartitionState_PARTITION_STATE_TOMBSTONED, CheckpointTimeTick: 50},
			},
		},
	}
	view := NewVChannelView(meta, 0, false)
	msg := message.NewDropPartitionMessageBuilderV1().WithVChannel("v1").
		WithHeader(&message.DropPartitionMessageHeader{CollectionId: 100, PartitionId: 2}).
		WithBody(&message.DropPartitionRequest{}).MustBuildMutable().WithTimeTick(100).
		WithLastConfirmed(walimplstest.NewTestMessageID(99)).IntoImmutableMessage(walimplstest.NewTestMessageID(100))
	require.True(t, view.ObserveDropPartitionMessageV1(message.MustAsImmutableDropPartitionMessageV1(msg)))
	live, ok := view.WritePathRecoveryState()
	require.True(t, ok)
	require.Equal(t, []int64{1}, live.PartitionIDs)
	require.Equal(t, streamingpb.PartitionState_PARTITION_STATE_NORMAL, view.AssignmentMeta().CollectionInfo.Partitions[1].State)
	view.CompleteDrop(100)
	snapshot, _ := view.ConsumeDirtyAndGetSnapshot()
	data, err := proto.Marshal(snapshot)
	require.NoError(t, err)
	restored := &streamingpb.VChannelMeta{}
	require.NoError(t, proto.Unmarshal(data, restored))
	recovered := NewVChannelView(restored, 100, false)
	state, ok := recovered.WritePathRecoveryState()
	require.True(t, ok)
	require.Equal(t, []int64{1}, state.PartitionIDs)
	// Recovery filtering must not erase metadata still needed by Summary GC.
	partitions := recovered.AssignmentMeta().GetCollectionInfo().GetPartitions()
	require.Len(t, partitions, 3)
	require.Equal(t, streamingpb.PartitionState_PARTITION_STATE_TOMBSTONED, partitions[1].GetState())
	require.Equal(t, streamingpb.PartitionState_PARTITION_STATE_TOMBSTONED, partitions[2].GetState())
}
