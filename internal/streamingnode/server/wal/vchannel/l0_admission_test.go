package vchannel

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/l0materializer"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/segment"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

func TestFlushWaitsForL1BeforeL0Completion(t *testing.T) {
	for _, migration := range []bool{false, true} {
		t.Run(map[bool]string{false: "ManualFlush", true: "migration FlushAll"}[migration], func(t *testing.T) {
			scheduler := nodescheduler.New(1)
			defer scheduler.Close()
			var tasks []nodescheduler.Task
			patch := mockey.Mock(mockey.GetMethod(scheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
				tasks = append(tasks, task)
				return nil
			}).Build()
			defer patch.UnPatch()
			lifecycle := segment.NewSegmentLifecycleWriter(nil, 1)
			commit := mockey.Mock(mockey.GetMethod(lifecycle, "CommitL1Segment")).Return(&viewpb.DataVersion{StreamingVersion: 1}, nil).Build()
			defer commit.UnPatch()
			writeL0 := mockey.Mock((*l0materializer.SyncMaterializer).Materialize).Return(nil).Build()
			defer writeL0.UnPatch()
			meta := newMaterializationBlockerMeta(1, 100, false)
			meta.State = streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING
			module, err := NewModule(ModuleConfig{
				SummaryManager: walsummary.NewManager(walsummary.ManagerConfig{}),
				PChannel:       "p1", VChannel: "v1", VChannelMeta: &streamingpb.VChannelMeta{Vchannel: "v1"},
				Segments: map[int64]*streamingpb.SegmentAssignmentMeta{1: meta}, Runtime: moduleapi.Runtime{Scheduler: scheduler}, SegmentLifecycle: lifecycle,
				L0Materializer: &l0materializer.SyncMaterializer{},
			})
			require.NoError(t, err)
			flush := message.NewManualFlushMessageBuilderV2().WithVChannel("v1").WithUnreplicable().
				WithHeader(&message.ManualFlushMessageHeader{CollectionId: 1}).
				WithBody(&message.ManualFlushMessageBody{GlobalStatsTargets: []*datapb.GlobalStatsDiffTarget{{FieldId: 102, Format: "map"}}}).MustBuildMutable()
			if migration {
				// The upgrade writer must release an idle Delete blocked by a pre-upgrade growing L1.
				observeVChannelDelete(t, module, "v1", 150, module.summaryManager)
				require.Empty(t, tasks)
				flush = message.NewFlushAllMessageBuilderV2().WithAllVChannel().WithUnreplicable().
					WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}).MustBuildMutable()
			}
			raw := flush.WithTimeTick(200).WithLastConfirmed(walimplstest.NewTestMessageID(199)).IntoImmutableMessage(walimplstest.NewTestMessageID(200))
			tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
			owner := tracker.Track(raw)
			retained := owner.Clone()
			module.summaryManager.ObserveMessage(t.Context(), raw)
			module.ObserveMessage(context.Background(), retained)
			retained.Release()
			owner.Release()
			require.Empty(t, module.RecoverySnapshot().GrowingSegments)
			if !migration {
				starts := module.segmentViewConfig().GlobalStatsStarts
				require.Len(t, starts, 1)
				require.EqualValues(t, 200, starts[0].StartTimeTick)
			}
			require.Len(t, tasks, 1)
			require.NoError(t, tasks[0].Execute(t.Context()))
			require.Zero(t, tracker.CompletedPoint().TimeTick)
			require.Len(t, tasks, 2)
			require.NoError(t, tasks[1].Execute(t.Context()))
			if migration {
				require.Equal(t, 1, writeL0.Times())
			}
			require.Equal(t, uint64(200), tracker.CompletedPoint().TimeTick)
			persistDirtySnapshots(module)
			require.Equal(t, uint64(200), module.vchannelView.PersistedMaterializedTimeTick())
		})
	}
}

func TestManagerDefersIdleDeletesWhileL1IsGrowing(t *testing.T) {
	scheduler := nodescheduler.New(1)
	defer scheduler.Close()
	tasks := make(chan nodescheduler.Task, 2)
	patch := mockey.Mock(mockey.GetMethod(scheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
		tasks <- task
		return nil
	}).Build()
	defer patch.UnPatch()
	writer := mockey.Mock((*l0materializer.SyncMaterializer).Materialize).Return(nil).Build()
	defer writer.UnPatch()
	meta := newMaterializationBlockerMeta(1, 50, false)
	meta.State = streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING
	manager, err := NewPChannelRecoveryManager(PChannelManagerConfig{SummaryManager: walsummary.NewManager(walsummary.ManagerConfig{}), PChannel: "p1", VChannelMetas: map[string]*streamingpb.VChannelMeta{"v1": {Vchannel: "v1"}}, Segments: map[int64]*streamingpb.SegmentAssignmentMeta{1: meta}, Runtime: moduleapi.Runtime{Scheduler: scheduler}, L0Materializer: &l0materializer.SyncMaterializer{}})
	require.NoError(t, err)
	defer manager.Close()
	module := manager.Module("v1")
	observeVChannelDelete(t, module, "v1", 100, module.summaryManager)
	require.Empty(t, tasks)
	manager.RequestL0BacklogThrough("v1", 100)
	require.Len(t, tasks, 1)
	require.NoError(t, (<-tasks).Execute(t.Context()))
	require.Empty(t, tasks)
	require.Zero(t, writer.Times())
	require.True(t, module.segments[1].IsGrowing())
	require.EqualValues(t, 50, module.l0Materializer.MaterializedTimeTick(), "only the empty prefix through L is safe")
}

func TestL0WaitsForFinalPublicationAfterGrowingRegistration(t *testing.T) {
	scheduler := nodescheduler.New(1)
	defer scheduler.Close()
	var tasks []nodescheduler.Task
	patch := mockey.Mock(mockey.GetMethod(scheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
		tasks = append(tasks, task)
		return nil
	}).Build()
	defer patch.UnPatch()
	lifecycle := segment.NewSegmentLifecycleWriter(nil, 1)
	ensure := mockey.Mock(mockey.GetMethod(lifecycle, "EnsureGrowingSegment")).Return(nil).Build()
	defer ensure.UnPatch()
	writer := mockey.Mock((*l0materializer.SyncMaterializer).Materialize).Return(nil).Build()
	defer writer.UnPatch()
	module, err := NewModule(ModuleConfig{SummaryManager: walsummary.NewManager(walsummary.ManagerConfig{}), PChannel: "p1", VChannel: "v1", VChannelMeta: &streamingpb.VChannelMeta{Vchannel: "v1"}, Runtime: moduleapi.Runtime{Scheduler: scheduler}, SegmentLifecycle: lifecycle, L0Materializer: &l0materializer.SyncMaterializer{}, L0MaterializeBytes: 1})
	require.NoError(t, err)
	raw := message.NewCreateSegmentMessageBuilderV2().WithVChannel("v1").WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 1, PartitionId: 1, SegmentId: 1}).WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().WithTimeTick(50).WithLastConfirmed(walimplstest.NewTestMessageID(49)).IntoImmutableMessage(walimplstest.NewTestMessageID(50))
	module.segments[1] = segment.NewSegmentViewFromCreateSegmentMessageWithConfig(message.MustAsImmutableCreateSegmentMessageV2(raw), nil, module.segmentViewConfig())
	owner := message.NewOwnedImmutableMessage(raw, nil)
	retained := owner.Clone()
	module.summaryManager.ObserveMessage(t.Context(), raw)
	module.ObserveMessage(context.Background(), retained)
	retained.Release()
	owner.Release()
	observeVChannelDelete(t, module, "v1", 100, module.summaryManager)
	require.Len(t, tasks, 1)
	require.NoError(t, tasks[0].Execute(context.Background()))
	require.True(t, module.segments[1].Registered())
	require.Len(t, tasks, 1)
	require.True(t, module.segments[1].IsGrowing())
	require.Zero(t, module.l0Materializer.MaterializedTimeTick())
	// Recovered final publication is sufficient even before the Segment's
	// tombstone is removed from the owner map.
	meta := newMaterializationBlockerMeta(1, 50, true)
	module.segments[1] = segment.NewSegmentViewFromMetaWithConfig(meta, nil, module.segmentViewConfig())
	module.SegmentDataUpdated(1, module.segments[1])
	require.Len(t, tasks, 2)
	require.NoError(t, tasks[1].Execute(context.Background()))
	require.Equal(t, uint64(100), module.l0Materializer.MaterializedTimeTick())
}
