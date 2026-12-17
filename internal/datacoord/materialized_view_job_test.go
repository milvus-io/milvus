package datacoord

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func prepareBackfill(t *testing.T, count int) (*Server, *materializedViewJob) {
	t.Helper()
	ctx := t.Context()
	s, info := backfillServer(t)
	for i := 0; i < count; i++ {
		addBackfillSource(s, 501+int64(i), 0)
	}
	ack, release := captureBackfill(t, s, info)
	defer release()
	acks := map[string]*message.AppendResult{"p_11v0": ack}
	require.NoError(t, s.PrepareMaterializedViewBackfill(ctx, info, acks))
	require.NoError(t, s.PrepareMaterializedViewBackfill(ctx, info, acks))
	j, ok := s.materializedViewJobs.Get(22)
	require.True(t, ok)
	require.Len(t, j.refs, 1)
	require.EqualValues(t, 70, s.meta.MaterializedViews.Bounds(22)["p_22v0"])
	s.meta.MetaStore.PutCollection(&meta.CollectionInfo{ID: 22, SourceCollectionID: 11, Schema: info.Schema, State: etcdpb.CollectionState_CollectionCreated, VChannelNames: []string{"p_22v0"}, Partitions: []int64{222}})
	_, err := s.dataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 22, VChannels: []string{"p_22v0"}, TransformStarts: map[string]uint64{"p_22v0": 70}})
	require.NoError(t, err)
	s.meta.ChunkManager = storage.NewLocalChunkManager()
	s.cluster2 = session.NewCluster(session.NewNodeManager(nil))
	s.globalScheduler = task.NewGlobalTaskScheduler(ctx, s.cluster2)
	s.serverLoopCtx, s.serverLoopCancel = context.WithCancel(ctx)
	t.Cleanup(func() {
		s.serverLoopCancel()
		s.serverLoopWg.Wait()
		s.globalScheduler.Stop()
		j.releaseRefs()
	})
	next := int64(1000)
	ids := mockey.Mock(allocator.AllocNWithContext).To(func(_ context.Context, _ allocator.Allocator, n int64) (int64, int64, error) {
		next += n
		return next - n, next, nil
	}).Build()
	t.Cleanup(func() { ids.UnPatch() })
	return s, j
}

func backfillOutput(t *materializedViewTask, rows int64) *datapb.CompactionPlanResult {
	r := &datapb.CompactionPlanResult{PlanID: t.GetTaskID(), Channel: t.plan.Channel, Type: t.plan.Type, PartitionId: t.partition, State: datapb.CompactionTaskState_completed}
	if rows > 0 {
		r.Segments = []*datapb.CompactionSegment{{
			SegmentID: t.unit.SegmentId, Channel: t.plan.Channel, NumOfRows: rows, StorageVersion: storage.StorageV2,
			Stats:               &datapb.Statistics{InsertBinlogCount: 1, StatsBinlogSize: 8},
			InsertLogs:          []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: t.unit.SegmentId + 1, EntriesNum: rows, TimestampFrom: 20, TimestampTo: 60}}}},
			Field2StatslogPaths: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: t.unit.SegmentId + 2, EntriesNum: rows}}}},
		}}
	}
	return r
}

func TestMaterializedViewBackfillPublish(t *testing.T) {
	ctx := t.Context()
	s, j := prepareBackfill(t, 2)
	for _, d := range []struct {
		id, part   int64
		start, end uint64
		dropped    bool
	}{
		{601, 111, 10, 30, false},
		{602, 111, 20, 40, true},
		{603, common.AllPartitionsID, 40, 50, false},
		{604, 112, 40, 50, false},
		{605, 111, 70, 80, false},
		{606, 111, 0, 0, false},
	} {
		seg := &datapb.SegmentInfo{
			ID: d.id, CollectionID: 11, PartitionID: d.part, InsertChannel: "p_11v0", Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Flushed,
			StartPosition: &msgpb.MsgPosition{Timestamp: d.start}, DmlPosition: &msgpb.MsgPosition{Timestamp: d.end},
			Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: d.id + 10, EntriesNum: 1}}}},
		}
		if d.dropped {
			seg.State = commonpb.SegmentState_Dropped
			seg.Compacted = true
		}
		s.meta.Segments.SetSegment(d.id, meta.NewSegmentInfo(seg))
	}
	require.NoError(t, j.step(ctx, s))
	require.Len(t, j.work.active, 2)
	first := j.work.active[501]
	var deletes []int64
	for _, seg := range first.plan.SegmentBinlogs[1:] {
		deletes = append(deletes, seg.SegmentID)
	}
	require.ElementsMatch(t, []int64{602, 603, 606}, deletes)
	require.EqualValues(t, 30, first.plan.MaterializedViewBackfill.TransformStartAfterTimetick)
	require.Positive(t, first.GetTaskSlot())
	require.False(t, first.GetTaskResource().IsZero())
	require.Zero(t, first.GetTaskVersion())
	require.False(t, first.GetTaskTime(taskcommon.TimeQueue).IsZero())
	create := mockey.Mock(mockey.GetMethod(s.cluster2, "CreateCompaction")).Return(context.DeadlineExceeded).Build()
	defer create.UnPatch()
	query := mockey.Mock(mockey.GetMethod(s.cluster2, "QueryCompaction")).Return(nil, context.DeadlineExceeded).Build()
	defer query.UnPatch()
	for i, id := range []int64{501, 502} {
		x := j.work.active[id]
		x.CreateTaskOnWorker(7, s.cluster2, x.GetTaskResource())
		require.Equal(t, taskcommon.InProgress, x.GetTaskState())
		query.Return(nil, context.DeadlineExceeded)
		x.QueryTaskOnWorker(s.cluster2)
		require.Equal(t, taskcommon.InProgress, x.GetTaskState())
		query.Return(&datapb.CompactionPlanResult{State: datapb.CompactionTaskState_executing}, nil)
		x.QueryTaskOnWorker(s.cluster2)
		query.Return(backfillOutput(x, 4-int64(i)*4), nil)
		x.QueryTaskOnWorker(s.cluster2)
		require.Equal(t, taskcommon.Finished, x.GetTaskState())
		x.DropTaskOnWorker(s.cluster2)
		require.True(t, s.MaterializedViewPending(22))
		require.NoError(t, j.step(ctx, s))
		if i == 0 {
			private := s.meta.GetSegment(ctx, x.unit.SegmentId)
			require.True(t, private.GetIsImporting())
			members, err := s.meta.LoadableProjection(ctx, 22, nil)
			require.NoError(t, err)
			require.Empty(t, members)
			// An online flush can commit before the last historical unit.
			online := private.Clone()
			online.ID = 900
			online.IsInvisible, online.IsImporting = false, false
			online.TransformStartAfterTimetick = 75
			s.meta.Segments.SetSegment(900, online)
			_, err = s.dataViewManager.RecomputeNow(ctx, 22, s.meta.LoadableProjection)
			require.NoError(t, err)
		}
	}
	require.NoError(t, s.WaitMaterializedViewBackfill(ctx, 22))
	require.False(t, s.MaterializedViewPending(22))
	require.Empty(t, j.refs)
	require.False(t, s.meta.MaterializedViews.RetainsFile(501))
	seg := s.meta.GetSegment(ctx, first.unit.SegmentId)
	require.False(t, seg.GetIsImporting())
	require.EqualValues(t, 70, seg.GetTransformStartAfterTimetick())
	require.Zero(t, seg.GetCommitTimestamp())
	require.EqualValues(t, 20, seg.GetStartPosition().GetTimestamp())
	require.EqualValues(t, 60, seg.GetDmlPosition().GetTimestamp())
	require.EqualValues(t, 4, seg.GetNumOfRows())
	latest, err := s.dataViewManager.Latest(ctx, 22)
	require.NoError(t, err)
	defer latest.Deref()
	require.ElementsMatch(t, []int64{first.unit.SegmentId, 900}, latest.DataView().Shards[0].Partitions[0].SegmentIds)
	require.NoError(t, s.PrepareMaterializedViewBackfill(ctx, j.record.MaterializedView, nil))
	require.NoError(t, s.StartMaterializedViewBackfill(ctx, 22))
	require.False(t, s.materializedViewJobs.Contain(22))
	// Dropping a published view also reclaims progress left behind by a failed cleanup.
	require.NoError(t, s.saveMaterializedViewRecord(ctx, first.unit))
	require.NoError(t, s.CancelMaterializedViewBackfill(ctx, 22))
	jobs, err := recoverMaterializedViewJobs(ctx, s.meta)
	require.NoError(t, err)
	require.Empty(t, jobs)
}

func TestMaterializedViewBackfillRecovery(t *testing.T) {
	ctx := t.Context()
	s, j := prepareBackfill(t, 3)
	j.record.State = datapb.MaterializedViewBackfillJob_Running
	require.NoError(t, s.saveMaterializedViewRecord(ctx, j.record))
	require.NoError(t, j.step(ctx, s))
	for id, x := range j.work.active {
		x.CreateTaskOnWorker(9, s.cluster2, x.resource)
		if id == 501 {
			require.NoError(t, x.stage(backfillOutput(x, 0)))
		}
		if id == 502 {
			require.NoError(t, x.stage(backfillOutput(x, 3)))
		}
		s.globalScheduler.RemoveTask(x.GetTaskID())
	}
	// Model a crash after writing visible records but before committing the
	// DataView and publication marker. Ordinary recovery must re-hide them.
	staged := s.meta.GetSegment(ctx, j.units[502].SegmentId).Clone()
	staged.IsImporting, staged.IsInvisible = false, false
	s.meta.Segments.SetSegment(staged.GetID(), staged)
	s.meta.MaterializedViews.Release(22)
	j.releaseRefs()
	jobs, err := recoverMaterializedViewJobs(ctx, s.meta)
	require.NoError(t, err)
	require.True(t, s.MaterializedViewPending(22))
	require.True(t, s.meta.MaterializedViews.RetainsFile(501))
	require.True(t, s.meta.MaterializedViews.RetainsFile(staged.GetID()))
	require.True(t, s.meta.GetSegment(ctx, staged.GetID()).GetIsImporting())
	restored := jobs[22]
	require.NotNil(t, restored)
	defer restored.releaseRefs()
	manager, err := dataview.RecoverManager(ctx, s.catalog, func(context.Context, int64) (bool, error) { return true, nil }, s.meta.LoadableProjection, []int64{11, 22}, nil, dataview.WithRecoveryRefs(jobs.restoreRefs))
	require.NoError(t, err)
	s.dataViewManager, s.meta.DataViewManager = manager, manager
	s.materializedViewJobs.Insert(22, restored)
	require.Len(t, restored.refs, 1)
	require.NoError(t, restored.step(ctx, s))
	require.Len(t, restored.work.active, 1)
	x := restored.work.active[503]
	require.Equal(t, taskcommon.InProgress, x.GetTaskState())
	require.EqualValues(t, 9, x.unit.NodeId)
	require.Equal(t, j.units[503].PlanId, x.GetTaskID())
	oldID := x.unit.SegmentId
	x.QueryTaskOnWorker(s.cluster2)
	require.Equal(t, taskcommon.Failed, x.GetTaskState())
	require.ErrorIs(t, restored.step(ctx, s), merr.ErrServiceNotReady)
	require.False(t, s.meta.MaterializedViews.RetainsFile(oldID))
	require.NoError(t, restored.step(ctx, s))
	x = restored.work.active[503]
	require.NotEqual(t, oldID, x.unit.SegmentId)
	require.Equal(t, taskcommon.Init, x.GetTaskState())
	require.NoError(t, x.stage(backfillOutput(x, 0)))
	x.state.Store(int32(taskcommon.Finished))
	require.NoError(t, restored.step(ctx, s))
	require.False(t, s.MaterializedViewPending(22))
	require.False(t, s.meta.GetSegment(ctx, staged.GetID()).GetIsImporting())
	// Leftover progress after publication is cleanup only.
	require.NoError(t, s.saveMaterializedViewRecord(ctx, x.unit))
	jobs, err = recoverMaterializedViewJobs(ctx, s.meta)
	require.NoError(t, err)
	require.Empty(t, jobs)
	page, err := s.catalog.List(ctx, metastore.MaterializedViewBackfillUnitType, nil, metastore.ListOptions{})
	require.NoError(t, err)
	require.Empty(t, page.Values)
}

func TestMaterializedViewBackfillResumePrepared(t *testing.T) {
	ctx := t.Context()
	s, original := prepareBackfill(t, 0)
	// Crash after adoption and target creation, before AckAll marks the job Running.
	original.releaseRefs()
	s.meta.MaterializedViews.Release(22)
	jobs, err := recoverMaterializedViewJobs(ctx, s.meta)
	require.NoError(t, err)
	require.NoError(t, jobs.restoreRefs(ctx, s.dataViewManager))
	j := jobs[22]
	s.materializedViewJobs.Insert(22, j)
	j.start(s)
	require.False(t, j.started)
	require.True(t, s.MaterializedViewPending(22))
	require.NoError(t, s.PrepareMaterializedViewBackfill(ctx, original.record.MaterializedView, nil))
	require.NoError(t, s.StartMaterializedViewBackfill(ctx, 22))
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	// Both the original Create and an immediate retry may proceed to Load.
	for range 2 {
		require.NoError(t, s.WaitMaterializedViewBackfill(wait, 22))
		require.False(t, s.MaterializedViewPending(22))
	}
	marker, _, err := s.catalog.Get(ctx, metastore.MaterializedViewBackfillJobType, []string{"22"})
	require.NoError(t, err)
	require.Equal(t, datapb.MaterializedViewBackfillJob_Published, marker.(*datapb.MaterializedViewBackfillJob).State)
}

func TestMaterializedViewBackfillCancelInterruptedStage(t *testing.T) {
	ctx := t.Context()
	s, j := prepareBackfill(t, 1)
	j.record.State = datapb.MaterializedViewBackfillJob_Running
	require.NoError(t, s.saveMaterializedViewRecord(ctx, j.record))
	require.NoError(t, j.step(ctx, s))
	x := j.work.active[501]
	x.CreateTaskOnWorker(7, s.cluster2, x.resource)
	s.globalScheduler.RemoveTask(x.GetTaskID())
	// A chunked stage can persist a binlog key before the SegmentInfo and
	// completion record. After restart there is no in-memory worker result.
	kv := s.catalog.(*catalogkv.Catalog).MetaKv
	key := fmt.Sprintf("%s/22/222/%d/100", metastore.InsertBinlogType.Root, x.unit.SegmentId)
	data, err := proto.Marshal(backfillOutput(x, 2).Segments[0].InsertLogs[0])
	require.NoError(t, err)
	require.NoError(t, kv.Save(ctx, key, string(data)))
	j.releaseRefs()
	s.meta.MaterializedViews.Release(22)
	jobs, err := recoverMaterializedViewJobs(ctx, s.meta)
	require.NoError(t, err)
	require.NoError(t, jobs.restoreRefs(ctx, s.dataViewManager))
	s.materializedViewJobs.Insert(22, jobs[22])
	require.True(t, s.meta.MaterializedViews.RetainsFile(x.unit.SegmentId))
	require.NoError(t, s.CancelMaterializedViewBackfill(ctx, 22))
	found, err := kv.Has(ctx, key)
	require.NoError(t, err)
	require.False(t, found)
	require.True(t, s.MaterializedViewPending(22))
}

func TestMaterializedViewBackfillCancellation(t *testing.T) {
	ctx := t.Context()
	s, j := prepareBackfill(t, materializedViewWindow+2)
	require.NoError(t, s.StartMaterializedViewBackfill(ctx, 22))
	require.NoError(t, s.StartMaterializedViewBackfill(ctx, 22))
	require.Eventually(t, func() bool {
		j.mu.Lock()
		defer j.mu.Unlock()
		return j.work != nil && len(j.work.active) == materializedViewWindow && len(j.work.pending) == 2
	}, 5*time.Second, time.Millisecond)
	detached, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, s.WaitMaterializedViewBackfill(detached, 22), context.Canceled)
	require.True(t, s.MaterializedViewPending(22))
	require.NoError(t, s.CancelMaterializedViewBackfill(ctx, 22))
	<-j.done
	require.ErrorIs(t, j.err, merr.ErrCollectionNotFound)
	require.Empty(t, j.refs)
	require.ErrorIs(t, s.WaitMaterializedViewBackfill(ctx, 22), merr.ErrCollectionNotFound)
	require.True(t, s.MaterializedViewPending(22))
	require.Empty(t, j.units)
	require.Zero(t, s.globalScheduler.GetPendingTaskCount(taskcommon.Compaction))
	require.NoError(t, s.CancelMaterializedViewBackfill(ctx, 22))
	require.NoError(t, s.DropCollectionDataView(ctx, 22))
	require.False(t, s.MaterializedViewPending(22))
	require.ErrorIs(t, s.WaitMaterializedViewBackfill(ctx, 23), merr.ErrCollectionNotFound)
}

func TestMaterializedViewBackfillExcludePartition(t *testing.T) {
	ctx := t.Context()
	s, j := prepareBackfill(t, 2)
	require.NoError(t, j.step(ctx, s))
	x := j.work.active[501]
	require.NoError(t, x.stage(backfillOutput(x, 2)))
	y := j.work.active[502]
	y.CreateTaskOnWorker(7, s.cluster2, y.resource)
	require.NoError(t, s.excludeMaterializedViewPartitions(ctx, 12, []int64{111}))
	require.NoError(t, s.excludeMaterializedViewPartitions(ctx, 11, []int64{112}))
	require.Len(t, j.work.active, 2)
	drop := mockey.Mock(mockey.GetMethod(s.cluster2, "DropCompaction")).Return(context.DeadlineExceeded).Build()
	defer drop.UnPatch()
	require.ErrorIs(t, s.NotifyDropPartition(ctx, "p_11v0", 11, []int64{111}), context.DeadlineExceeded)
	require.NotEmpty(t, j.refs)
	require.True(t, s.meta.MaterializedViews.RetainsFile(y.unit.SegmentId))
	require.ErrorIs(t, j.step(ctx, s), context.DeadlineExceeded)
	require.True(t, s.MaterializedViewPending(22))
	drop.Return(nil)
	require.NoError(t, s.NotifyDropPartition(ctx, "p_11v0", 11, []int64{111}))
	require.Empty(t, j.units)
	require.Empty(t, j.work.active)
	require.Equal(t, commonpb.SegmentState_Dropped, s.meta.GetSegment(ctx, x.unit.SegmentId).GetState())
	require.Equal(t, []int64{111}, j.record.ExcludedSourcePartitions)
	require.NoError(t, j.step(ctx, s))
	require.False(t, s.MaterializedViewPending(22))
}

func TestMaterializedViewBackfillRejectsInvalidCut(t *testing.T) {
	ctx := t.Context()
	s, info := backfillServer(t)
	ack, release := captureBackfill(t, s, info)
	defer release()
	acks := map[string]*message.AppendResult{"p_11v0": ack}
	require.ErrorIs(t, s.PrepareMaterializedViewBackfill(ctx, info, nil), merr.ErrDataIntegrity)
	shard := &datapb.MaterializedViewBackfillShard{}
	require.NoError(t, ack.AckOnceMeta.UnmarshalTo(shard))
	shard.DataVersion.StreamingVersion++
	ack.AckDataVersion = shard.DataVersion
	var err error
	ack.AckOnceMeta, err = anypb.New(shard)
	require.NoError(t, err)
	require.ErrorIs(t, s.PrepareMaterializedViewBackfill(ctx, info, acks), merr.ErrDataIntegrity)
	require.False(t, s.MaterializedViewPending(22))
	shard.InputDigest = nil
	ack.AckOnceMeta, err = anypb.New(shard)
	require.NoError(t, err)
	require.ErrorIs(t, s.PrepareMaterializedViewBackfill(ctx, info, acks), merr.ErrDataIntegrity)
	_, err = newMaterializedViewJob(&datapb.MaterializedViewBackfillJob{})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestMaterializedViewBackfillRejectsForeignOutput(t *testing.T) {
	ctx := t.Context()
	s, j := prepareBackfill(t, 1)
	require.NoError(t, j.step(ctx, s))
	x := j.work.active[501]
	r := backfillOutput(x, 1)
	for _, change := range []func(*datapb.CompactionPlanResult){
		func(r *datapb.CompactionPlanResult) { r.PlanID++ },
		func(r *datapb.CompactionPlanResult) { r.PartitionId++ },
		func(r *datapb.CompactionPlanResult) { r.Channel = "p_11v0" },
		func(r *datapb.CompactionPlanResult) { r.Segments[0].SegmentID = 501 },
		func(r *datapb.CompactionPlanResult) {
			r.Segments[0].InsertLogs[0].Binlogs[0].LogPath = "insert_log/11/111/501/100/1"
		},
		func(r *datapb.CompactionPlanResult) {
			r.Segments[0].InsertLogs[0].Binlogs[0].LogID = x.plan.PreAllocatedLogIDs.End
		},
		func(r *datapb.CompactionPlanResult) { r.Segments[0].InsertLogs[0].Binlogs = nil },
		func(r *datapb.CompactionPlanResult) { r.Segments[0].Field2StatslogPaths = nil },
		func(r *datapb.CompactionPlanResult) {
			r.Segments[0].StorageVersion = storage.StorageV3
			r.Segments[0].Manifest = packed.MarshalManifestPath("insert_log/11/111/501", 1)
		},
	} {
		invalid := proto.CloneOf(r)
		change(invalid)
		require.ErrorIs(t, x.stage(invalid), merr.ErrDataIntegrity)
		require.False(t, x.unit.Completed)
	}
	require.ErrorIs(t, j.publish(ctx, s), merr.ErrDataIntegrity)
	r.Segments[0].StorageVersion = storage.StorageV3
	r.Segments[0].Manifest = packed.MarshalManifestPath(storage.SegmentManifestBasePath(s.meta.CompactionStorageRoot(), 22, 222, x.unit.SegmentId), 1)
	r.Segments[0].Field2StatslogPaths = nil
	require.NoError(t, x.stage(r))
	require.NoError(t, s.CancelMaterializedViewBackfill(ctx, 22))
	require.Equal(t, commonpb.SegmentState_Flushed, s.meta.GetSegment(ctx, 501).GetState())
}

// The second ACK can observe changes to both channels. Replaying that version
// for the first cut would duplicate the online insert in segment 503.
func TestMaterializedViewBackfillShardCuts(t *testing.T) {
	ctx := t.Context()
	s, info := backfillServer(t, "q_11v1")
	info.Meta.Shards = append(info.Meta.Shards, &etcdpb.MaterializedViewShard{PhysicalChannel: "q", Offset: 1, CreateTimetick: 80})
	addBackfillSource(s, 501, 3)
	first, releaseFirst := captureBackfill(t, s, info)
	addBackfillSource(s, 502, 0)
	secondBase := s.meta.GetSegment(ctx, 502).Clone()
	secondBase.InsertChannel = "q_11v1"
	s.meta.Segments.SetSegment(502, secondBase)
	addBackfillSource(s, 503, 0)
	online := s.meta.GetSegment(ctx, 503).Clone()
	online.TransformStartAfterTimetick = 75
	s.meta.Segments.SetSegment(503, online)
	second, releaseSecond := captureBackfillShard(t, s, info, "q_11v1", 80)
	require.False(t, proto.Equal(first.AckDataVersion, second.AckDataVersion))
	acks := map[string]*message.AppendResult{"p_11v0": first, "q_11v1": second}
	require.NoError(t, s.PrepareMaterializedViewBackfill(ctx, info, acks))
	releaseFirst()
	releaseSecond()
	j, ok := s.materializedViewJobs.Get(22)
	require.True(t, ok)
	require.Len(t, j.refs, 2)
	require.NoError(t, j.loadWork(ctx, s))
	require.ElementsMatch(t, []int64{501, 502}, j.work.pending)
	require.Equal(t, map[string]uint64{"p_22v0": 70, "q_22v1": 80}, s.meta.MaterializedViews.Bounds(22))

	// Recover from the persisted Prepare while the catalog still has no
	// target. A later schema name is irrelevant to the frozen predicate.
	j.releaseRefs()
	s.materializedViewJobs.Remove(22)
	s.meta.MaterializedViews.Release(22)
	info.Schema.Fields[0].Name = "renamed"
	require.NoError(t, s.PrepareMaterializedViewBackfill(ctx, info, nil))
	j, ok = s.materializedViewJobs.Get(22)
	require.True(t, ok)
	defer j.releaseRefs()
	require.NotEqual(t, "renamed", j.record.SourceSchema.Fields[0].Name)
	require.NoError(t, j.loadWork(ctx, s))
	require.ElementsMatch(t, []int64{501, 502}, j.work.pending)

	// Two shards can also share a single exact reference.
	j.releaseRefs()
	j.record.Shards[0].DataVersion = j.record.Shards[1].DataVersion
	require.NoError(t, j.pin(ctx, s.dataViewManager))
	require.Len(t, j.refs, 1)
	j.releaseRefs()
	j.record.Shards[0].DataVersion = proto.CloneOf(first.AckDataVersion)
	j.record.Shards[0].DataVersion.StreamingVersion += 100
	jobs := recoveredMaterializedViews{22: j}
	require.ErrorIs(t, jobs.restoreRefs(ctx, s.dataViewManager), merr.ErrDataIntegrity)
	require.Empty(t, j.refs)
}

func TestMaterializedViewBackfillWorkerRetry(t *testing.T) {
	ctx := t.Context()
	s, j := prepareBackfill(t, 2)
	require.NoError(t, j.step(ctx, s))
	x := j.work.active[501]
	fail := mockey.Mock(mockey.GetMethod(s.catalog, "Update")).Return(merr.ErrServiceUnavailable).Build()
	defer fail.UnPatch()
	x.CreateTaskOnWorker(7, s.cluster2, x.resource)
	require.Zero(t, x.unit.NodeId)
	require.Equal(t, taskcommon.Init, x.GetTaskState())
	require.ErrorIs(t, x.stage(backfillOutput(x, 0)), merr.ErrServiceUnavailable)
	require.ErrorIs(t, x.stage(backfillOutput(x, 2)), merr.ErrServiceUnavailable)
	require.False(t, x.unit.Completed)
	result := backfillOutput(x, 1)
	query := mockey.Mock(mockey.GetMethod(s.cluster2, "QueryCompaction")).Return(result, nil).Build()
	defer query.UnPatch()
	x.state.Store(int32(taskcommon.InProgress))
	x.QueryTaskOnWorker(s.cluster2)
	require.Equal(t, taskcommon.InProgress, x.GetTaskState())
	require.ErrorIs(t, s.StartMaterializedViewBackfill(ctx, 22), merr.ErrServiceUnavailable)
	require.ErrorIs(t, s.CancelMaterializedViewBackfill(ctx, 22), merr.ErrServiceUnavailable)
	require.ErrorIs(t, s.excludeMaterializedViewPartitions(ctx, 11, []int64{111}), merr.ErrServiceUnavailable)
	fail.UnPatch()
	query.Return(nil, merr.ErrNodeNotFound)
	x.QueryTaskOnWorker(s.cluster2)
	require.Equal(t, taskcommon.Finished, x.GetTaskState())
	require.True(t, x.unit.Completed)
	// A result for another plan must not make this output durable.
	other := j.work.active[502]
	query.Return(result, nil)
	other.QueryTaskOnWorker(s.cluster2)
	require.Equal(t, taskcommon.Failed, other.GetTaskState())
	require.ErrorIs(t, j.step(ctx, s), merr.ErrServiceNotReady)
	require.NoError(t, j.step(ctx, s))
	y := j.work.active[502]
	require.NotEqual(t, other.GetTaskID(), y.GetTaskID())
	require.NotEqual(t, other.unit.SegmentId, y.unit.SegmentId)
	query.Return(&datapb.CompactionPlanResult{State: datapb.CompactionTaskState_failed, FailStatus: merr.Status(merr.ErrDataIntegrity)}, nil)
	y.QueryTaskOnWorker(s.cluster2)
	require.Equal(t, taskcommon.Failed, y.GetTaskState())
	require.NoError(t, s.CancelMaterializedViewBackfill(ctx, 22))
}

func TestMaterializedViewBackfillResumeCancellation(t *testing.T) {
	ctx := t.Context()
	s, j := prepareBackfill(t, 1)
	require.NoError(t, j.step(ctx, s))
	x := j.work.active[501]
	x.CreateTaskOnWorker(7, s.cluster2, x.resource)
	drop := mockey.Mock(mockey.GetMethod(s.cluster2, "DropCompaction")).Return(context.DeadlineExceeded).Build()
	defer drop.UnPatch()
	x.DropTaskOnWorker(s.cluster2)
	require.ErrorIs(t, s.CancelMaterializedViewBackfill(ctx, 22), context.DeadlineExceeded)
	require.NotEmpty(t, j.refs)
	require.True(t, s.meta.MaterializedViews.RetainsFile(x.unit.SegmentId))
	jobs, err := recoverMaterializedViewJobs(ctx, s.meta)
	require.NoError(t, err)
	j.releaseRefs()
	require.NoError(t, jobs.restoreRefs(ctx, s.dataViewManager))
	recovered := jobs[22]
	require.Equal(t, datapb.MaterializedViewBackfillJob_Canceling, recovered.record.State)
	s.materializedViewJobs.Insert(22, recovered)
	drop.Return(nil)
	require.NoError(t, recovered.step(ctx, s))
	require.ErrorIs(t, s.WaitMaterializedViewBackfill(ctx, 22), merr.ErrCollectionNotFound)
	require.Empty(t, recovered.refs)
	require.False(t, s.meta.MaterializedViews.RetainsFile(x.unit.SegmentId))
	require.NoError(t, s.DropCollectionDataView(ctx, 22))
	require.False(t, s.MaterializedViewPending(22))
}

func TestMaterializedViewBackfillProtectsTargetFrontier(t *testing.T) {
	ctx := t.Context()
	s, j := prepareBackfill(t, 1)
	flush := func(want uint64) {
		next, commit, abort, err := s.dataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{
			CollectionID: 22, GrowingTransformStarts: map[string]uint64{"p_22v0": 100},
		})
		require.NoError(t, err)
		defer abort()
		require.Equal(t, want, next.Shards[0].GrowingTransformStartAfterTimetick)
		require.NoError(t, s.catalog.Update(ctx, metastore.SaveDataView(next)))
		commit()
	}
	flush(70)
	require.NoError(t, j.step(ctx, s))
	x := j.work.active[501]
	require.NoError(t, x.stage(backfillOutput(x, 0)))
	x.state.Store(int32(taskcommon.Finished))
	require.NoError(t, j.step(ctx, s))
	flush(100)
	latest, err := s.dataViewManager.Latest(ctx, 22)
	require.NoError(t, err)
	defer latest.Deref()
	require.Empty(t, latest.DataView().Shards[0].Partitions)
}

func TestMaterializedViewBackfillRejectsStaleGeneration(t *testing.T) {
	ctx := t.Context()
	s, j := prepareBackfill(t, 1)
	require.NoError(t, j.step(ctx, s))
	x := j.work.active[501]
	require.NoError(t, x.stage(backfillOutput(x, 2)))
	x.state.Store(int32(taskcommon.Finished))
	target := s.meta.GetCollection(22)
	stale := *target
	stale.SourceCollectionID = 99
	s.meta.MetaStore.PutCollection(&stale)
	require.ErrorIs(t, j.step(ctx, s), merr.ErrServiceNotReady)
	missing := *target
	missing.Partitions = []int64{223}
	s.meta.MetaStore.PutCollection(&missing)
	require.ErrorIs(t, j.step(ctx, s), merr.ErrServiceNotReady)
	s.meta.MetaStore.PutCollection(target)
	seg := s.meta.GetSegment(ctx, x.unit.SegmentId)
	changed := seg.Clone()
	changed.TransformStartAfterTimetick++
	s.meta.Segments.SetSegment(changed.ID, changed)
	require.ErrorIs(t, j.step(ctx, s), merr.ErrDataIntegrity)
	s.meta.Segments.SetSegment(seg.ID, seg)
	require.ErrorIs(t, s.meta.PublishMaterializedView(ctx, 22, []int64{501}), merr.ErrDataIntegrity)
	save := mockey.Mock(mockey.GetMethod(s.catalog, "Update")).Return(merr.ErrServiceUnavailable).Build()
	defer save.UnPatch()
	require.ErrorIs(t, j.step(ctx, s), merr.ErrServiceUnavailable)
	require.True(t, s.MaterializedViewPending(22))
	require.True(t, s.meta.GetSegment(ctx, seg.ID).GetIsImporting())
	require.NotEmpty(t, j.refs)
	save.UnPatch()
	require.NoError(t, j.step(ctx, s))
	require.False(t, s.MaterializedViewPending(22))
}

func TestMaterializedViewBackfillShutdownKeepsAssignment(t *testing.T) {
	ctx := t.Context()
	s, j := prepareBackfill(t, 2)
	s.ctx = s.serverLoopCtx
	require.NoError(t, s.StartMaterializedViewBackfill(ctx, 22))
	require.Eventually(t, func() bool {
		j.mu.Lock()
		defer j.mu.Unlock()
		return j.work != nil && len(j.work.active) == 2
	}, 5*time.Second, time.Millisecond)
	j.mu.Lock()
	assigned := j.work.active[501]
	assigned.CreateTaskOnWorker(9, s.cluster2, assigned.resource)
	j.work.active[502].state.Store(int32(taskcommon.Failed))
	j.mu.Unlock()
	j.wake <- struct{}{}
	require.Eventually(t, func() bool {
		j.mu.Lock()
		defer j.mu.Unlock()
		return len(j.work.active) == 1
	}, 5*time.Second, time.Millisecond)
	s.serverLoopCancel()
	s.serverLoopWg.Wait()
	require.ErrorIs(t, s.WaitMaterializedViewBackfill(ctx, 22), context.Canceled)
	require.Zero(t, s.globalScheduler.GetPendingTaskCount(taskcommon.Compaction))
	jobs, err := recoverMaterializedViewJobs(ctx, s.meta)
	require.NoError(t, err)
	require.True(t, proto.Equal(assigned.unit, jobs[22].units[501]))
	require.Len(t, jobs[22].units, 1)
}

func TestMaterializedViewBackfillFailsClosedOnInputLoss(t *testing.T) {
	ctx := t.Context()
	s, j := prepareBackfill(t, 1)
	require.NoError(t, j.loadWork(ctx, s))
	base := j.work.bases[501]
	base.digest[0] ^= 1
	_, err := j.makeTask(ctx, s, base)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	// A retained assignment for an unrelated base is not publishable.
	j.units[10000] = &datapb.MaterializedViewBackfillUnit{}
	require.ErrorIs(t, j.loadWork(ctx, s), merr.ErrDataIntegrity)
	delete(j.units, 10000)
	require.NoError(t, s.catalog.Update(ctx, metastore.DropMaterializedViewBackfillRecords(22)...))
	_, err = j.makeTask(ctx, s, j.work.bases[501])
	require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
	j.work = nil
	require.ErrorIs(t, j.step(ctx, s), merr.ErrIoKeyNotFound)
	require.True(t, s.MaterializedViewPending(22))
	require.NotEmpty(t, j.refs)
	require.NoError(t, s.CancelMaterializedViewBackfill(ctx, 22))
}

func TestMaterializedViewBackfillUncertainWrites(t *testing.T) {
	ctx := t.Context()
	t.Run("cancel after lost stage response", func(t *testing.T) {
		s, j := prepareBackfill(t, 1)
		require.NoError(t, j.step(ctx, s))
		x := j.work.active[501]
		x.CreateTaskOnWorker(7, s.cluster2, x.resource)
		query := mockey.Mock(mockey.GetMethod(s.cluster2, "QueryCompaction")).Return(backfillOutput(x, 2), nil).Build()
		defer query.UnPatch()
		var update func(*catalogkv.Catalog, context.Context, ...metastore.UpdateAction) error
		lost := mockey.Mock((*catalogkv.Catalog).Update).Origin(&update).To(func(c *catalogkv.Catalog, ctx context.Context, actions ...metastore.UpdateAction) error {
			if err := update(c, ctx, actions...); err != nil {
				return err
			}
			return context.DeadlineExceeded
		}).Build()
		defer lost.UnPatch()
		x.QueryTaskOnWorker(s.cluster2)
		lost.UnPatch()
		require.False(t, x.unit.Completed)
		require.NotNil(t, x.pendingOutput)
		require.Nil(t, s.meta.GetSegment(ctx, x.unit.SegmentId))
		segments, err := metastore.ListSegments(ctx, s.catalog, 22, "")
		require.NoError(t, err)
		require.Len(t, segments, 1)
		require.NoError(t, s.CancelMaterializedViewBackfill(ctx, 22))
		segments, err = metastore.ListSegments(ctx, s.catalog, 22, "")
		require.NoError(t, err)
		require.Empty(t, segments)
	})
	t.Run("retry after lost publication response", func(t *testing.T) {
		s, j := prepareBackfill(t, 1)
		require.NoError(t, j.step(ctx, s))
		x := j.work.active[501]
		require.NoError(t, x.stage(backfillOutput(x, 2)))
		x.state.Store(int32(taskcommon.Finished))
		var update func(*catalogkv.Catalog, context.Context, ...metastore.UpdateAction) error
		commits := 0
		lost := mockey.Mock((*catalogkv.Catalog).UpdateAtomic).Origin(&update).To(func(c *catalogkv.Catalog, ctx context.Context, actions ...metastore.UpdateAction) error {
			if err := update(c, ctx, actions...); err != nil {
				return err
			}
			if _, ok := actions[0].Entry.(*viewpb.DataViewOfCollection); ok {
				commits++
				if commits == 1 {
					return context.DeadlineExceeded
				}
			}
			return nil
		}).Build()
		defer lost.UnPatch()
		require.NoError(t, j.step(ctx, s))
		require.Equal(t, 2, commits)
		latest, err := s.dataViewManager.Latest(ctx, 22)
		require.NoError(t, err)
		defer latest.Deref()
		require.Equal(t, []int64{x.unit.SegmentId}, latest.DataView().Shards[0].Partitions[0].SegmentIds)
	})
}

func TestMaterializedViewBackfillRecoveryPages(t *testing.T) {
	s, info := backfillServer(t)
	ctx := t.Context()
	addBackfillSource(s, 501, 0)
	_, release := captureBackfill(t, s, info)
	defer release()
	// Crash after a durable shard ACK and before AckAll adopts the job.
	s.meta.MaterializedViews.Release(22)
	for id := int64(1000); id < 1130; id++ {
		require.NoError(t, s.saveMaterializedViewRecord(ctx, &datapb.MaterializedViewBackfillJob{
			TargetId: id, State: datapb.MaterializedViewBackfillJob_Published,
		}))
	}
	require.NoError(t, s.saveMaterializedViewRecord(ctx, &datapb.MaterializedViewBackfillUnit{TargetId: 1129, BaseId: 712}))
	jobs, err := recoverMaterializedViewJobs(ctx, s.meta)
	require.NoError(t, err)
	require.Empty(t, jobs)
	require.True(t, s.meta.MaterializedViews.RetainsFile(501))
	require.NoError(t, s.saveMaterializedViewRecord(ctx, &datapb.MaterializedViewBackfillUnit{TargetId: 999, BaseId: 713}))
	_, err = recoverMaterializedViewJobs(ctx, s.meta)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.NoError(t, s.removeMaterializedViewJob(ctx, 999))
	require.NoError(t, s.saveMaterializedViewRecord(ctx, &datapb.MaterializedViewBackfillJob{TargetId: 999}))
	_, err = recoverMaterializedViewJobs(ctx, s.meta)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}
