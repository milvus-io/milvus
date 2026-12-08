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

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/segment"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

func TestDropPartitionAckDoesNotWaitForOtherPartitionPublication(t *testing.T) {
	for _, empty := range []bool{false, true} {
		name := "nonempty"
		if empty {
			name = "empty"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			scheduler := &recordingVChannelScheduler{}
			lifecycle := segment.NewSegmentLifecycleWriter(nil, 1)
			patch := mockey.Mock(mockey.GetMethod(lifecycle, "CommitL1SegmentWithPublication")).To(func(_ context.Context, meta *streamingpb.SegmentAssignmentMeta, _ uint64) (*viewpb.DataVersion, bool, error) {
				return &viewpb.DataVersion{StreamingVersion: 1}, meta.GetPartitionId() == 2, nil
			}).Build()
			defer patch.UnPatch()
			metas := map[int64]*streamingpb.SegmentAssignmentMeta{2: newMaterializationBlockerMeta(2, 50, false)}
			if !empty {
				metas[1] = newMaterializationBlockerMeta(1, 40, false)
			}
			for _, meta := range metas {
				meta.State = streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING
			}
			module, err := NewModule(ModuleConfig{
				PChannel: "p1", VChannel: "v1",
				VChannelMeta: &streamingpb.VChannelMeta{
					Vchannel: "v1", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
					CollectionInfo: &streamingpb.CollectionInfoOfVChannel{CollectionId: 1, Partitions: []*streamingpb.PartitionInfoOfVChannel{
						{PartitionId: 1, State: streamingpb.PartitionState_PARTITION_STATE_NORMAL},
						{PartitionId: 2, State: streamingpb.PartitionState_PARTITION_STATE_NORMAL},
					}},
				},
				Segments: metas, SegmentLifecycle: lifecycle, Runtime: moduleapi.Runtime{Scheduler: scheduler},
			})
			require.NoError(t, err)
			tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
			observe := func(raw message.ImmutableMessage) {
				t.Helper()
				owner := tracker.Track(raw)
				retained := owner.Clone()
				require.True(t, module.ObserveMessage(ctx, retained))
				retained.Release()
				owner.Release()
			}
			drop := message.NewDropPartitionMessageBuilderV1().WithVChannel("v1").
				WithHeader(&message.DropPartitionMessageHeader{CollectionId: 1, PartitionId: 1}).WithBody(&message.DropPartitionRequest{}).
				MustBuildMutable().WithTimeTick(100).WithLastConfirmed(walimplstest.NewTestMessageID(99)).IntoImmutableMessage(walimplstest.NewTestMessageID(100))
			observe(drop)
			tasks := append([]nodescheduler.Task(nil), scheduler.tasks...)
			for _, task := range tasks {
				require.NoError(t, task.Execute(ctx))
			}
			if !empty {
				require.Zero(t, tracker.CompletedPoint().TimeTick, "the dropped partition still needs durable child tombstones")
			}
			persistDirtySnapshots(module)
			require.Equal(t, uint64(100), tracker.CompletedPoint().TimeTick, "another partition's query publication cannot hold the Drop ACK")
			require.Equal(t, streamingpb.PartitionState_PARTITION_STATE_TOMBSTONED, module.vchannelView.AssignmentMeta().GetCollectionInfo().GetPartitions()[0].GetState())
			require.Nil(t, module.segments[2].AssignmentMeta().GetSealedAtDataVersion())
			require.True(t, module.segments[2].AssignmentMeta().GetFlushDataDurable())
			truncate := message.NewTruncateCollectionMessageBuilderV2().WithVChannel("v1").
				WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 1}).WithBody(&message.TruncateCollectionMessageBody{}).
				MustBuildMutable().WithTimeTick(200).WithLastConfirmed(walimplstest.NewTestMessageID(199)).IntoImmutableMessage(walimplstest.NewTestMessageID(200))
			observe(truncate)
			require.NoError(t, scheduler.tasks[len(scheduler.tasks)-1].Execute(ctx))
			require.Equal(t, uint64(200), tracker.CompletedPoint().TimeTick)
		})
	}
}

func TestCollectionBarrierFlushesAllEarlierSegmentsBeforeL0Completion(t *testing.T) {
	for _, tc := range []struct {
		name           string
		emptyPartition bool
		snapshot       bool
	}{
		{name: "drop_nonempty"},
		{name: "drop_empty", emptyPartition: true},
		{name: "snapshot_nonempty", snapshot: true},
		{name: "snapshot_empty", emptyPartition: true, snapshot: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			scheduler := &recordingVChannelScheduler{}
			lifecycle := segment.NewSegmentLifecycleWriter(nil, 1)
			var committed []int64
			patch := mockey.Mock(mockey.GetMethod(lifecycle, "CommitL1SegmentWithPublication")).To(func(_ context.Context, meta *streamingpb.SegmentAssignmentMeta, _ uint64) (*viewpb.DataVersion, bool, error) {
				committed = append(committed, meta.GetSegmentId())
				return &viewpb.DataVersion{StreamingVersion: 1}, false, nil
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
				Segments: metas, SegmentLifecycle: lifecycle,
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
			expectedState := streamingpb.PartitionState_PARTITION_STATE_NORMAL
			if tc.snapshot {
				expectedState = streamingpb.PartitionState_PARTITION_STATE_NORMAL
			}
			require.Equal(t, expectedState, module.vchannelView.meta.CollectionInfo.Partitions[0].State)
			require.Equal(t, streamingpb.PartitionState_PARTITION_STATE_NORMAL, module.vchannelView.meta.CollectionInfo.Partitions[1].State)
			require.Zero(t, tracker.CompletedPoint().TimeTick)
			require.Len(t, scheduler.tasks, len(expectedCommits)+1, "L1 and L0 schedule independently")
			for i := range expectedCommits {
				require.NoError(t, scheduler.tasks[i].Execute(ctx))
				require.Zero(t, tracker.CompletedPoint().TimeTick, "L0 still holds the request")
			}
			require.ElementsMatch(t, expectedCommits, committed)
			require.Len(t, scheduler.tasks, len(expectedCommits)+1)
			require.NoError(t, scheduler.tasks[len(expectedCommits)].Execute(ctx))
			if !tc.snapshot {
				if !tc.emptyPartition {
					require.Zero(t, tracker.CompletedPoint().TimeTick, "Drop waits for its own child tombstone publication")
				}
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
