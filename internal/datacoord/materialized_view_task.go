package datacoord

import (
	"context"
	"crypto/sha256"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// A backfill uses ordinary compaction placement and RPCs. Its input is owned
// by another collection, so it has no source retirement or replacement step.
type materializedViewTask struct {
	*taskcommon.Times
	s             *Server
	ctx           context.Context
	unit          *datapb.MaterializedViewBackfillUnit
	plan          *datapb.CompactionPlan
	pendingOutput *datapb.CompactionPlanResult
	partition     int64
	tick          uint64
	resource      taskcommon.Resource
	state         atomic.Int32
	wake          chan<- struct{}
}

func (j *materializedViewJob) makeTask(ctx context.Context, s *Server, base materializedViewBase) (*materializedViewTask, error) {
	input, err := s.materializedViewInput(ctx, j.source, j.target, base, false)
	if err != nil {
		return nil, err
	}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(input)
	if err != nil {
		return nil, err
	}
	if sha256.Sum256(data) != base.digest {
		return nil, merr.WrapErrDataIntegrityMsg("source segment %d changed after capture", base.id)
	}
	seg := s.meta.GetSegment(ctx, base.id)
	if seg == nil {
		return nil, merr.WrapErrDataIntegrityMsg("missing pinned segment %d", base.id)
	}
	schema, info := j.record.SourceSchema, j.record.MaterializedView
	pk, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return nil, err
	}
	cut := j.cuts[base.channel]
	plan := &datapb.CompactionPlan{
		Type: datapb.CompactionType_MaterializedViewBackfillCompaction, Channel: cut.channel, Schema: schema, TotalRows: input.Rows,
		SlotUsage:                Params.DataCoordCfg.MixCompactionSlotUsage.GetAsInt64(),
		MaterializedViewBackfill: &datapb.MaterializedViewBackfillPlan{MaterializedView: info, TransformStartAfterTimetick: base.cursor},
		SegmentBinlogs:           []*datapb.CompactionSegmentBinlogs{input.Base},
	}
	t := &materializedViewTask{
		Times: taskcommon.NewTimes(), s: s, ctx: ctx,
		unit: j.units[base.id], plan: plan, partition: j.partitions[base.partition],
		tick: cut.tick, wake: j.wake,
	}
	if t.unit != nil {
		// The assignment was durable before the old coordinator dispatched it.
		// Query that attempt first, even if it never received the Create RPC.
		plan.PlanID = t.unit.PlanId
		t.resource = taskresource.Default()
		t.state.Store(int32(taskcommon.InProgress))
		return t, nil
	}

	inputBytes := taskresource.EstimateSegmentSize(seg, schema)
	readerBytes := taskresource.CompactionReaderMemory(seg, schema)
	deletes := taskresource.DeleteMapBytes(seg, pk.GetDataType())
	for _, partition := range []int64{base.partition, common.AllPartitionsID} {
		for _, l0 := range j.work.deletes[base.channel][partition] {
			end := meta.SegmentEffectiveDmlTs(l0.SegmentInfo)
			if end != 0 && end <= base.cursor {
				continue
			}
			plan.SegmentBinlogs = append(plan.SegmentBinlogs, materializedViewDescriptor(l0))
			deletes += taskresource.DeleteMapBytes(l0, pk.GetDataType())
		}
	}
	t.resource = taskresource.MixCompaction(inputBytes, readerBytes, deletes)
	plan.JsonParams, err = compaction.GenerateJSONParams(info.Schema)
	if err != nil {
		return nil, err
	}
	if err = meta.WrapPluginContext(j.source, schema.GetProperties(), plan); err != nil {
		return nil, err
	}
	if err = meta.WrapPluginContext(j.target, info.Schema.GetProperties(), plan); err != nil {
		return nil, err
	}

	// One writer can emit a log per target field, both system fields and PK
	// stats even if the source manifest has no individual binlog entries.
	logs := max(int64(len(info.Schema.Fields)+3), seg.EnsureStats().GetInsertBinlogCount())
	logs *= max(int64(1), Params.DataCoordCfg.CompactionPreAllocateIDExpansionFactor.GetAsInt64())
	begin, end, err := allocator.AllocNWithContext(ctx, s.allocator, logs+2)
	if err != nil {
		return nil, err
	}
	plan.PlanID = begin
	plan.PreAllocatedSegmentIDs = &datapb.IDRange{Begin: begin + 1, End: begin + 2}
	plan.PreAllocatedLogIDs = &datapb.IDRange{Begin: begin + 2, End: end}
	plan.BeginLogID = begin + 2
	t.unit = &datapb.MaterializedViewBackfillUnit{TargetId: j.target, BaseId: base.id, PlanId: begin, SegmentId: begin + 1}
	s.meta.MaterializedViews.Hold(j.target, t.unit.SegmentId)
	t.state.Store(int32(taskcommon.Init))
	return t, nil
}

func (t *materializedViewTask) GetTaskID() int64             { return t.unit.PlanId }
func (t *materializedViewTask) GetTaskType() taskcommon.Type { return taskcommon.Compaction }
func (t *materializedViewTask) GetTaskState() taskcommon.State {
	return taskcommon.State(t.state.Load())
}
func (t *materializedViewTask) GetTaskSlot() int64                   { return t.plan.SlotUsage }
func (t *materializedViewTask) GetTaskResource() taskcommon.Resource { return t.resource }
func (t *materializedViewTask) GetTaskVersion() int64                { return 0 }
func (t *materializedViewTask) GetTaskTime(kind taskcommon.TimeType) time.Time {
	return kind.GetTaskTime(t.Times)
}

func (t *materializedViewTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	t.unit.NodeId = nodeID
	if err := t.s.saveMaterializedViewRecord(t.ctx, t.unit); err != nil {
		t.unit.NodeId = 0
		mlog.Warn(t.ctx, "failed to persist materialized view assignment", mlog.Int64("planID", t.GetTaskID()), mlog.Err(err))
		return
	}
	if err := cluster.CreateCompaction(nodeID, t.plan, t.unit.TargetId, resource); err != nil {
		// A lost RPC response can leave a running task. Query this exact ID.
		mlog.Warn(t.ctx, "checking materialized view dispatch", mlog.Int64("planID", t.GetTaskID()), mlog.Err(err))
	}
	t.state.Store(int32(taskcommon.InProgress))
}

func (t *materializedViewTask) QueryTaskOnWorker(cluster session.Cluster) {
	// A lost catalog response can follow a successful worker read. Retry
	// that exact result even if the worker has since disappeared.
	result := t.pendingOutput
	var err error
	if result == nil {
		result, err = cluster.QueryCompaction(t.unit.NodeId, &datapb.CompactionStateRequest{PlanID: t.GetTaskID()})
	}
	if err != nil && !errors.Is(err, merr.ErrNodeNotFound) && !errors.Is(err, merr.ErrCompactionResultNotFound) {
		return
	}
	if err == nil && result.GetState() == datapb.CompactionTaskState_executing {
		return
	}
	state := taskcommon.Failed
	if err == nil && result.GetState() == datapb.CompactionTaskState_completed {
		if err = t.stage(result); err != nil {
			mlog.Warn(t.ctx, "failed to stage materialized view output", mlog.Int64("planID", t.GetTaskID()), mlog.Err(err))
			if !errors.Is(err, merr.ErrDataIntegrity) {
				t.pendingOutput = result
				return
			}
		} else {
			state = taskcommon.Finished
		}
	} else {
		if err == nil {
			err = merr.Error(result.GetFailStatus())
		}
		mlog.Warn(t.ctx, "materialized view worker attempt failed", mlog.Int64("planID", t.GetTaskID()), mlog.Err(err))
	}
	t.pendingOutput = nil
	t.state.Store(int32(state))
	select {
	case t.wake <- struct{}{}:
	default:
	}
}

func (t *materializedViewTask) DropTaskOnWorker(cluster session.Cluster) {
	if err := dropMaterializedViewTask(cluster, t.unit); err != nil {
		mlog.Warn(t.ctx, "failed to clear materialized view worker task", mlog.Int64("planID", t.GetTaskID()), mlog.Err(err))
	}
}

func dropMaterializedViewTask(cluster session.Cluster, u *datapb.MaterializedViewBackfillUnit) error {
	if u.NodeId == 0 {
		return nil
	}
	err := cluster.DropCompaction(u.NodeId, u.PlanId)
	if errors.Is(err, merr.ErrNodeNotFound) {
		return nil
	}
	return err
}

func (t *materializedViewTask) stage(result *datapb.CompactionPlanResult) error {
	if result.PlanID != t.GetTaskID() || result.Type != t.plan.Type || result.Channel != t.plan.Channel ||
		result.PartitionId != t.partition || len(result.Segments) > 1 {
		return merr.WrapErrDataIntegrityMsg("mismatched materialized view result for plan %d", t.GetTaskID())
	}
	next := proto.CloneOf(t.unit)
	next.Completed = true
	next.Empty = len(result.Segments) == 0
	if next.Empty {
		if err := t.s.saveMaterializedViewRecord(t.ctx, next); err != nil {
			return err
		}
	} else {
		out := result.Segments[0]
		if err := t.validateOutput(out); err != nil {
			return err
		}
		fallback := &msgpb.MsgPosition{ChannelName: t.plan.Channel, Timestamp: t.tick}
		start, end := meta.RecalculateSegmentPosition(out.InsertLogs, t.plan.Channel, fallback, fallback)
		seg := &datapb.SegmentInfo{
			ID: next.SegmentId, CollectionID: next.TargetId, PartitionID: t.partition, InsertChannel: t.plan.Channel,
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsImporting: true, IsInvisible: true,
			NumOfRows: out.NumOfRows, MaxRowNum: t.plan.TotalRows, StartPosition: start, DmlPosition: end,
			Binlogs: out.InsertLogs, Statslogs: out.Field2StatslogPaths, Bm25Statslogs: out.Bm25Logs,
			StorageVersion: out.StorageVersion, ManifestPath: out.Manifest, ExpirQuantiles: out.ExpirQuantiles,
			SchemaVersion:               t.plan.MaterializedViewBackfill.MaterializedView.Schema.GetVersion(),
			TransformStartAfterTimetick: t.tick, CreateTs: t.tick,
		}
		if err := t.s.meta.StageMaterializedViewSegment(t.ctx, seg, out.Stats, next); err != nil {
			return err
		}
	}
	t.unit.Completed, t.unit.Empty = true, next.Empty
	return nil
}

func (t *materializedViewTask) validateOutput(out *datapb.CompactionSegment) error {
	id := t.unit.SegmentId
	if out.GetSegmentID() != id || out.Channel != t.plan.Channel || out.NumOfRows <= 0 || out.NumOfRows > t.plan.TotalRows ||
		len(out.Deltalogs) > 0 || len(out.InsertLogs) == 0 || out.Stats.GetInsertBinlogCount() <= 0 {
		return merr.WrapErrDataIntegrityMsg("invalid materialized view segment %d", id)
	}
	if out.StorageVersion == storage.StorageV3 {
		root, revision, err := packed.UnmarshalManifestPath(out.Manifest)
		expected := storage.SegmentManifestBasePath(t.s.meta.CompactionStorageRoot(), t.unit.TargetId, t.partition, id)
		if err != nil || revision <= packed.ManifestEarliest || root != expected {
			return merr.WrapErrDataIntegrityMsg("unexpected manifest for materialized view segment %d", id)
		}
	} else if out.StorageVersion != storage.StorageV2 || out.Manifest != "" || len(out.Field2StatslogPaths) == 0 {
		return merr.WrapErrDataIntegrityMsg("unexpected storage for materialized view segment %d", id)
	}
	// Only compressed IDs cross the RPC. Readers reconstruct paths from the
	// target collection, partition and segment, including after recovery.
	for _, groups := range [][]*datapb.FieldBinlog{out.InsertLogs, out.Field2StatslogPaths, out.Bm25Logs} {
		for _, g := range groups {
			if len(g.GetBinlogs()) == 0 {
				return merr.WrapErrDataIntegrityMsg("missing logs for materialized view segment %d", id)
			}
			for _, log := range g.Binlogs {
				if log == nil || log.LogPath != "" || (out.StorageVersion != storage.StorageV3 &&
					(log.LogID <= id || (t.plan.PreAllocatedLogIDs != nil && log.LogID >= t.plan.PreAllocatedLogIDs.End))) {
					return merr.WrapErrDataIntegrityMsg("unexpected log for materialized view segment %d", id)
				}
			}
		}
	}
	return nil
}
