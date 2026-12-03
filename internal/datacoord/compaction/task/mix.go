package task

import (
	"context"
	"fmt"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ CompactionTask = (*MixCompactionTask)(nil)

type MixCompactionTask struct {
	taskProto atomic.Value // *datapb.CompactionTask

	Allocator          allocator.Allocator
	Meta               meta.CompactionMeta
	compactionTaskMeta *CompactionTaskMeta

	ievm index.IndexEngineVersionManager

	times *taskcommon.Times

	slotUsage atomic.Int64
	resource  taskresource.Cache
}

func (t *MixCompactionTask) GetTaskID() int64 {
	return t.GetTaskProto().GetPlanID()
}

func (t *MixCompactionTask) GetTaskType() taskcommon.Type {
	return taskcommon.Compaction
}

func (t *MixCompactionTask) GetTaskState() taskcommon.State {
	return taskcommon.FromCompactionState(t.GetTaskProto().GetState())
}

// GetTaskResource prices a sort compaction by the segment it sorts (it reads
// and rewrites all of it) and a mix compaction by its writer, simultaneously
// resident merge-sort readers, and delete maps (mixCompactionInputs).
func (t *MixCompactionTask) GetTaskResource() taskcommon.Resource {
	return t.resource.Get(func() (taskcommon.Resource, bool) {
		taskProto := t.GetTaskProto()
		if taskProto.GetType() != datapb.CompactionType_SortCompaction {
			inputSize, readerBytes, deleteMapBytes, ok := mixCompactionInputs(t.Meta, taskProto)
			if !ok {
				return taskresource.Default(), false
			}
			return taskresource.MixCompaction(inputSize, readerBytes, deleteMapBytes), true
		}
		inputs := taskProto.GetInputSegments()
		segment := t.Meta.GetHealthySegment(context.TODO(), inputs[0])
		if segment == nil {
			return taskresource.Default(), false
		}
		size := taskresource.EstimateSegmentSize(segment, taskProto.GetSchema())
		if size <= 0 {
			return taskresource.Default(), false
		}
		return taskresource.SortCompaction(size), true
	})
}

func (t *MixCompactionTask) GetTaskSlot() int64 {
	slotUsage := t.slotUsage.Load()
	if slotUsage == 0 {
		slotUsage = paramtable.Get().DataCoordCfg.MixCompactionSlotUsage.GetAsInt64()
		if t.GetTaskProto().GetType() == datapb.CompactionType_SortCompaction {
			segment := t.Meta.GetHealthySegment(context.Background(), t.GetTaskProto().GetInputSegments()[0])
			if segment != nil {
				segSize := segment.GetSegmentSize()
				slotUsage = CalculateStatsTaskSlot(segSize)
				mlog.Info(context.TODO(), "mixCompactionTask get task slot",
					mlog.Int64("segment size", segSize), mlog.Int64("task slot", slotUsage))
			}
		}
		t.slotUsage.Store(slotUsage)
	}
	return slotUsage
}

func (t *MixCompactionTask) SetTaskTime(timeType taskcommon.TimeType, time time.Time) {
	t.times.SetTaskTime(timeType, time)
}

func (t *MixCompactionTask) GetTaskTime(timeType taskcommon.TimeType) time.Time {
	return timeType.GetTaskTime(t.times)
}

func (t *MixCompactionTask) GetTaskVersion() int64 {
	return int64(t.GetTaskProto().GetRetryTimes())
}

func (t *MixCompactionTask) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	plan, err := t.BuildCompactionRequest()
	if err != nil {
		mlog.Warn(context.TODO(), "mixCompactionTask failed to build compaction request", mlog.Err(err))
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(err.Error()))
		if err != nil {
			mlog.Warn(context.TODO(), "mixCompactionTask failed to updateAndSaveTaskMeta", mlog.Err(err))
		}
		return
	}

	err = cluster.CreateCompaction(nodeID, plan, t.GetTaskProto().GetCollectionID(), resource)
	if err != nil {
		// Compaction tasks may be refused by DataNode because of slot limit. In this case, the node id is reset
		//  to enable a retry in compaction.checkCompaction().
		// This is tricky, we should remove the reassignment here.
		originNodeID := t.GetTaskProto().GetNodeID()
		mlog.Warn(context.TODO(), "mixCompactionTask failed to notify compaction tasks to DataNode",
			mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
			mlog.Int64("nodeID", originNodeID),
			mlog.Err(err))
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining), SetNodeID(meta.NullNodeID))
		if err != nil {
			mlog.Warn(context.TODO(), "mixCompactionTask failed to updateAndSaveTaskMeta", mlog.Err(err))
		}
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", originNodeID), t.GetTaskProto().GetType().String(), metrics.Executing).Dec()
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", meta.NullNodeID), t.GetTaskProto().GetType().String(), metrics.Pending).Inc()
		return
	}
	mlog.Info(context.TODO(), "mixCompactionTask notify compaction tasks to DataNode")

	opts := []compactionTaskOpt{SetState(datapb.CompactionTaskState_executing), SetNodeID(nodeID)}
	if plan.GetClusterMappingSnapshot() != nil {
		ref := proto.Clone(plan.GetClusterMappingSnapshot()).(*clusteringpb.ClusterSnapshotRef)
		opts = append(opts, func(p *datapb.CompactionTask) {
			p.MappingSnapshot = ref
		})
	}
	err = t.UpdateAndSaveTaskMeta(opts...)
	if err != nil {
		mlog.Warn(context.TODO(), "mixCompactionTask failed to updateAndSaveTaskMeta", mlog.Err(err))
	}
}

func (t *MixCompactionTask) QueryTaskOnWorker(cluster session.Cluster) {
	task := t.GetTaskProto()
	// Group registration is the durable result anchor. A worker result or
	// task-meta response can be lost after it commits; resume without asking
	// the worker to execute the same logical change again.
	{
		m := t.Meta
		group, err := m.GetCompactionChangeGroup(task)
		if err != nil {
			mlog.Warn(m.CompactionContext(), "cannot resume compaction change group", mlog.Int64("planID", task.GetPlanID()), mlog.Err(err))
			return
		}
		if group != nil {
			if err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_meta_saved), setResultSegments(meta.CompactionGroupResultIDs(group, task))); err == nil {
				t.processMetaSaved()
			}
			return
		}
	}
	result, err := cluster.QueryCompaction(task.GetNodeID(), &datapb.CompactionStateRequest{
		PlanID: task.GetPlanID(),
	})
	if err != nil || result == nil {
		if errors.Is(err, merr.ErrCompactionResultNotFound) {
			if dropErr := cluster.DropCompaction(task.GetNodeID(), task.GetPlanID()); dropErr != nil {
				mlog.Warn(context.TODO(), "mixCompactionTask failed to drop task with unavailable result",
					mlog.Int64("planID", task.GetPlanID()),
					mlog.Int64("nodeID", task.GetNodeID()),
					mlog.Err(dropErr))
				return
			}
		}

		mlog.Warn(context.TODO(), "mixCompactionTask failed to get compaction result", mlog.Err(err))
		if err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_pipelining), SetNodeID(meta.NullNodeID)); err != nil {
			mlog.Warn(context.TODO(), "mixCompactionTask failed to updateAndSaveTaskMeta", mlog.Err(err))
		}
		return
	}
	switch result.GetState() {
	case datapb.CompactionTaskState_completed:
		if len(result.GetSegments()) == 0 {
			mlog.Info(context.TODO(), "compaction result is empty, all data may have been deleted")
		}
		err = t.Meta.ValidateSegmentStateBeforeCompleteCompactionMutation(t.GetTaskProto())
		if err != nil {
			t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(err.Error()))
			return
		}
		if err := t.SaveSegmentMeta(result); err != nil {
			mlog.Warn(context.TODO(), "mixCompactionTask failed to save segment meta", mlog.Err(err))
			if errors.Is(err, merr.ErrIllegalCompactionPlan) {
				err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(err.Error()))
				if err != nil {
					mlog.Warn(context.TODO(), "mixCompactionTask failed to setState failed", mlog.Err(err))
				}
			}
			return
		}
		UpdateCompactionSegmentSizeMetrics(result.GetSegments())
		t.processMetaSaved()
	case datapb.CompactionTaskState_pipelining, datapb.CompactionTaskState_executing:
		return
	case datapb.CompactionTaskState_timeout:
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_timeout), setFailReason("DataNode reported compaction timeout"))
		if err != nil {
			mlog.Warn(context.TODO(), "update clustering compaction task meta failed", mlog.Err(err))
			return
		}
	case datapb.CompactionTaskState_failed:
		mlog.Info(context.TODO(), "mixCompactionTask fail in datanode",
			mlog.String("failReason", compactionFailReason(result)))
		err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed),
			setFailReason(compactionFailReason(result)))
		if err != nil {
			mlog.Warn(context.TODO(), "fail to updateAndSaveTaskMeta")
		}
	default:
		mlog.Error(context.TODO(), "not support compaction task state", mlog.String("state", result.GetState().String()))
		err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed),
			setFailReason(fmt.Sprintf("DataNode returned unsupported compaction state: %s", result.GetState().String())))
		if err != nil {
			mlog.Warn(context.TODO(), "update clustering compaction task meta failed", mlog.Err(err))
			return
		}
	}
}

func (t *MixCompactionTask) DropTaskOnWorker(cluster session.Cluster) {
	if err := cluster.DropCompaction(t.GetTaskProto().GetNodeID(), t.GetTaskProto().GetPlanID()); err != nil {
		mlog.Warn(context.TODO(), "mixCompactionTask processCompleted unable to drop compaction plan")
	}
}

func (t *MixCompactionTask) GetTaskProto() *datapb.CompactionTask {
	task := t.taskProto.Load()
	if task == nil {
		return nil
	}
	return task.(*datapb.CompactionTask)
}

func NewMixCompactionTask(t *datapb.CompactionTask,
	allocator allocator.Allocator,
	mt meta.CompactionMeta,
	compactionTaskMeta *CompactionTaskMeta,
	ievm index.IndexEngineVersionManager,
) *MixCompactionTask {
	task := &MixCompactionTask{
		Allocator:          allocator,
		Meta:               mt,
		compactionTaskMeta: compactionTaskMeta,
		ievm:               ievm,
		times:              taskcommon.NewTimes(),
	}
	task.taskProto.Store(t)
	return task
}

func (t *MixCompactionTask) processMetaSaved() bool {
	{
		m := t.Meta
		group, err := m.GetCompactionChangeGroup(t.GetTaskProto())
		if err != nil {
			return false
		}
		if group != nil {
			switch group.State {
			case model.SegmentChangeStateStaged, model.SegmentChangeStateReady:
				if _, materialized := group.SortJobs[t.GetTaskID()]; !materialized {
					return false
				}
			case model.SegmentChangeStateFailed, model.SegmentChangeStateAborted:
				if err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(group.FailReason)); err != nil {
					return false
				}
				return true
			}
		}
	}
	var resultOpts []compactionTaskOpt
	{
		m := t.Meta
		if group, err := m.GetCompactionChangeGroup(t.GetTaskProto()); err == nil && group != nil {
			resultOpts = append(resultOpts, setResultSegments(meta.CompactionGroupResultIDs(group, t.GetTaskProto())))
		}
	}
	if err := t.UpdateAndSaveTaskMeta(append(resultOpts, SetState(datapb.CompactionTaskState_completed))...); err != nil {
		mlog.Warn(context.TODO(), "mixCompactionTask failed to proccessMetaSaved", mlog.Err(err))
		return false
	}

	return t.processCompleted()
}

func (t *MixCompactionTask) saveTaskMeta(task *datapb.CompactionTask) error {
	return t.compactionTaskMeta.SaveCompactionTask(context.TODO(), task)
}

func (t *MixCompactionTask) SaveTaskMeta() error {
	return t.saveTaskMeta(t.GetTaskProto())
}

func (t *MixCompactionTask) SaveSegmentMeta(result *datapb.CompactionPlanResult) error {
	if err := binlog.CompressCompactionBinlogs(result.GetSegments()); err != nil {
		return err
	}
	newSegments, err := t.Meta.CompleteCompactionMutation(context.TODO(), t.taskProto.Load().(*datapb.CompactionTask), result)
	if err != nil {
		return err
	}
	newSegmentIDs := lo.Map(newSegments, func(s *meta.SegmentInfo, _ int) UniqueID { return s.GetID() })
	meta.NotifySegmentIndexBuild(newSegmentIDs...)
	meta.NotifySegmentStatsBuild(newSegmentIDs...)

	// Legacy mutations publish immediately and need an asynchronous snapshot
	// reconciliation. Staged results leave the inputs live; the group inspector
	// owns their later DataView publication and retirement.
	{
		mt := t.Meta
		group, err := mt.GetCompactionChangeGroup(t.GetTaskProto())
		if err != nil {
			return err
		}
		if group == nil {
			mt.RecomputeCompactionDataView(context.TODO(), t.GetTaskProto().GetCollectionID())
		} else {
			newSegmentIDs = meta.CompactionGroupResultIDs(group, t.GetTaskProto())
		}
	}

	err = t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_meta_saved), setResultSegments(newSegmentIDs))
	if err != nil {
		mlog.Warn(context.TODO(), "mixCompaction failed to setState meta saved", mlog.Err(err))
		return err
	}
	mlog.Info(context.TODO(), "mixCompactionTask success to save segment meta")
	return nil
}

// Note: return True means exit this state machine.
// ONLY return True for Completed, Failed or Timeout
func (t *MixCompactionTask) Process() bool {
	lastState := t.GetTaskProto().GetState().String()
	processResult := false
	switch t.GetTaskProto().GetState() {
	case datapb.CompactionTaskState_meta_saved:
		processResult = t.processMetaSaved()
	case datapb.CompactionTaskState_completed:
		processResult = t.processCompleted()
	case datapb.CompactionTaskState_failed:
		processResult = t.ProcessFailed()
	case datapb.CompactionTaskState_timeout:
		processResult = true
	}
	currentState := t.GetTaskProto().GetState().String()
	if currentState != lastState {
		mlog.Info(context.TODO(), "mix compaction task state changed", mlog.String("lastState", lastState), mlog.String("currentState", currentState))
	}
	return processResult
}

func (t *MixCompactionTask) GetLabel() string {
	return fmt.Sprintf("%d-%s", t.taskProto.Load().(*datapb.CompactionTask).PartitionID, t.GetTaskProto().GetChannel())
}

func (t *MixCompactionTask) NeedReAssignNodeID() bool {
	return t.GetTaskProto().GetState() == datapb.CompactionTaskState_pipelining && (t.GetTaskProto().GetNodeID() == 0 || t.GetTaskProto().GetNodeID() == meta.NullNodeID)
}

func (t *MixCompactionTask) processCompleted() bool {
	if err := t.resetSegmentCompacting(); err != nil {
		return false
	}
	mlog.Info(context.TODO(), "mixCompactionTask processCompleted done")
	return true
}

func (t *MixCompactionTask) resetSegmentCompacting() error {
	plan := t.GetTaskProto()
	if plan.GetType() == datapb.CompactionType_SortCompaction && plan.GetClusterOwnerPlanId() > 0 {
		if owner, ok := t.Meta.(interface {
			ReleaseClusterSortClaim(*datapb.CompactionTask) error
		}); ok {
			return owner.ReleaseClusterSortClaim(plan)
		}
		return nil
	}
	t.Meta.SetSegmentsCompacting(context.TODO(), plan.GetInputSegments(), false)
	return nil
}

func (t *MixCompactionTask) ShadowClone(opts ...compactionTaskOpt) *datapb.CompactionTask {
	taskClone := proto.Clone(t.GetTaskProto()).(*datapb.CompactionTask)
	for _, opt := range opts {
		opt(taskClone)
	}
	return taskClone
}

func (t *MixCompactionTask) ProcessFailed() bool {
	return true
}

func (t *MixCompactionTask) Clean() bool {
	return t.doClean() == nil
}

func (t *MixCompactionTask) doClean() error {
	{
		m := t.Meta
		group, err := m.GetCompactionChangeGroup(t.GetTaskProto())
		if err != nil {
			return err
		}
		materialized := false
		if group != nil {
			_, materialized = group.SortJobs[t.GetTaskID()]
		}
		if group != nil && !group.IsTerminal() && !materialized {
			if err := m.AbortProducerChange(context.TODO(), group, "compaction task canceled before group publication"); err != nil {
				return err
			}
		}
	}
	privateSort := t.GetTaskProto().GetType() == datapb.CompactionType_SortCompaction && t.GetTaskProto().GetClusterOwnerPlanId() > 0
	// Release the fenced child before persisting cleaned. Recovery will retry
	// either side of this checkpoint without disturbing a replacement.
	if privateSort {
		if err := t.resetSegmentCompacting(); err != nil {
			return err
		}
	}
	err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_cleaned))
	if err != nil {
		mlog.Warn(context.TODO(), "mixCompactionTask fail to updateAndSaveTaskMeta", mlog.Err(err))
		return err
	}
	// resetSegmentCompacting must be the last step of Clean, to make sure resetSegmentCompacting only called once
	// otherwise, it may unlock segments locked by other compaction tasks
	if !privateSort {
		t.resetSegmentCompacting()
	}
	mlog.Info(context.TODO(), "mixCompactionTask clean done")
	return nil
}

func (t *MixCompactionTask) UpdateAndSaveTaskMeta(opts ...compactionTaskOpt) error {
	// if task state is completed, cleaned, failed, timeout, then do append end time and save
	if t.GetTaskProto().State == datapb.CompactionTaskState_completed ||
		t.GetTaskProto().State == datapb.CompactionTaskState_cleaned ||
		t.GetTaskProto().State == datapb.CompactionTaskState_failed ||
		t.GetTaskProto().State == datapb.CompactionTaskState_timeout {
		ts := time.Now().Unix()
		opts = append(opts, setEndTime(ts))
	}

	task := t.ShadowClone(opts...)
	err := t.saveTaskMeta(task)
	if err != nil {
		return err
	}
	t.SetTask(task)
	return nil
}

func (t *MixCompactionTask) SetNodeID(id UniqueID) error {
	return t.UpdateAndSaveTaskMeta(SetNodeID(id))
}

func (t *MixCompactionTask) SetTask(task *datapb.CompactionTask) {
	t.taskProto.Store(task)
}

func (t *MixCompactionTask) BuildCompactionRequest() (*datapb.CompactionPlan, error) {
	taskProto := t.taskProto.Load().(*datapb.CompactionTask)
	taskSchema := taskProto.GetSchema()
	if taskSchema == nil {
		return nil, merr.WrapErrIllegalCompactionPlan("compaction task schema is nil")
	}
	taskSchemaVersion := taskSchema.GetVersion()
	compactionParams, err := compaction.GenerateJSONParams(taskSchema)
	if err != nil {
		return nil, err
	}
	plan := &datapb.CompactionPlan{
		PlanID:                    taskProto.GetPlanID(),
		StartTime:                 taskProto.GetStartTime(),
		Type:                      taskProto.GetType(),
		Channel:                   taskProto.GetChannel(),
		CollectionTtl:             taskProto.GetCollectionTtl(),
		TotalRows:                 taskProto.GetTotalRows(),
		Schema:                    taskSchema,
		PreAllocatedSegmentIDs:    taskProto.GetPreAllocatedSegmentIDs(),
		SlotUsage:                 t.GetSlotUsage(),
		MaxSize:                   taskProto.GetMaxSize(),
		MaxSegmentRows:            taskProto.GetMaxSegmentRows(),
		JsonParams:                compactionParams,
		CurrentScalarIndexVersion: t.ievm.ResolveScalarIndexVersion(),
	}
	if taskProto.GetType() == datapb.CompactionType_SortCompaction && len(taskProto.GetInputSegments()) == 1 {
		{
			m := t.Meta
			if g := m.GetSegmentChangeGroupBySegmentID(m.CompactionContext(), taskProto.GetInputSegments()[0]); g != nil && (g.AwaitCommitFence || g.HasCluster()) {
				// Pending import rows acquire their effective timestamp at the
				// commit fence, and staged cluster mapping outputs already
				// filtered TTL once when building DriftPartial / cluster_counts.
				plan.CollectionTtl = 0
				plan.DisableEntityTtl = true
			}
		}
	}

	// Both SortCompaction and MixCompaction build text indexes inline and need the analyzer resources in ref mode.
	if fileresource.IsRefMode(paramtable.Get().CommonCfg.DNFileResourceMode.GetValue()) &&
		(taskProto.GetType() == datapb.CompactionType_SortCompaction || taskProto.GetType() == datapb.CompactionType_MixCompaction) &&
		len(taskSchema.GetFileResourceIds()) > 0 {
		resources, err := t.Meta.GetFileResources(context.Background(), taskSchema.GetFileResourceIds()...)
		if err != nil {
			mlog.Warn(context.TODO(), "get file resources for collection failed", mlog.Int64("collectionID", taskProto.GetCollectionID()), mlog.Err(err))
			return nil, merr.Wrap(err, "get file resources for compaction failed")
		}
		plan.FileResources = resources
	}

	segIDMap := make(map[int64][]*datapb.FieldBinlog, len(plan.SegmentBinlogs))
	segments := make([]*meta.SegmentInfo, 0, len(taskProto.GetInputSegments()))
	for _, segID := range taskProto.GetInputSegments() {
		segInfo := t.Meta.GetHealthySegment(context.TODO(), segID)
		if segInfo == nil {
			return nil, merr.WrapErrSegmentNotFound(segID)
		}
		if taskSchemaVersion < segInfo.GetSchemaVersion() {
			return nil, merr.WrapErrIllegalCompactionPlanMsg("compaction task schema version %d is older than input segment %d schema version %d", taskSchemaVersion, segInfo.GetID(), segInfo.GetSchemaVersion())
		}
		plan.SegmentBinlogs = append(plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			SegmentID:              segID,
			CollectionID:           segInfo.GetCollectionID(),
			PartitionID:            segInfo.GetPartitionID(),
			Level:                  segInfo.GetLevel(),
			ClusterGroupId:         segInfo.GetClusterGroupId(),
			ClusterFieldId:         segInfo.GetClusterFieldId(),
			ClusterStatsLogs:       segInfo.GetClusterStatsLogs(),
			ClusterSnapshotVersion: segInfo.GetClusterSnapshotVersion(),
			InsertChannel:          segInfo.GetInsertChannel(),
			FieldBinlogs:           segInfo.GetBinlogs(),
			Field2StatslogPaths:    segInfo.GetStatslogs(),
			Deltalogs:              segInfo.GetDeltalogs(),
			IsSorted:               segInfo.GetIsSorted(),
			IsSortedByNamespace:    segInfo.GetIsSortedByNamespace(),
			StorageVersion:         segInfo.GetStorageVersion(),
			Manifest:               segInfo.GetManifestPath(),
			FieldLogicalSizes:      meta.SegmentFieldLogicalSizes(segInfo.SegmentInfo),
			CommitTimestamp:        segInfo.GetCommitTimestamp(),
		})
		segIDMap[segID] = segInfo.GetDeltalogs()
		segments = append(segments, segInfo)
	}

	if taskProto.GetType() == datapb.CompactionType_MixCompaction {
		if _, err := clusterutil.MixOutputLevel(plan.GetSegmentBinlogs()); err != nil {
			return nil, err
		}
		// Attach the scope's current ClusterSnapshotRef and MCDP delta path when
		// compacting L2 cluster-owned segments so physical deletes / TTL purges
		// emit negative centroid deltas for async ClusterMaintenanceCompaction.
		if len(plan.GetSegmentBinlogs()) > 0 && clusterutil.HasClusterOwnership(plan.GetSegmentBinlogs()[0]) {
			if m, ok := t.Meta.(*meta.Meta); ok && m.DataViewManager != nil && m.ChunkManager != nil {
				fieldID := plan.GetSegmentBinlogs()[0].GetClusterFieldId()
				if ref := lookupMixClusterSnapshot(m, taskProto.GetCollectionID(), taskProto.GetPartitionID(), taskProto.GetChannel(), fieldID); ref != nil {
					plan.ClusterMappingSnapshot = proto.Clone(ref).(*clusteringpb.ClusterSnapshotRef)
					plan.ClusteringKeyField = fieldID
					plan.ClusterAttempt = 1
					plan.ClusterDriftPartialPath = metautil.BuildClusterDeltaPath(
						m.ChunkManager.RootPath(),
						taskProto.GetCollectionID(),
						taskProto.GetPartitionID(),
						taskProto.GetChannel(),
						fieldID,
						taskProto.GetPlanID(),
						1,
					)
				}
			}
		}
	}
	if err := meta.WrapPluginContext(taskProto.GetCollectionID(), taskSchema.GetProperties(), plan); err != nil {
		return nil, err
	}

	logIDRange, err := PreAllocateBinlogIDs(t.Allocator, segments, taskSchema)
	if err != nil {
		return nil, err
	}
	plan.PreAllocatedLogIDs = logIDRange
	// BeginLogID is deprecated, but still assign it for compatibility.
	plan.BeginLogID = logIDRange.Begin

	mlog.Info(context.TODO(), "Compaction handler refreshed mix compaction plan", mlog.Int64("maxSize", plan.GetMaxSize()),
		mlog.Any("PreAllocatedLogIDs", logIDRange), mlog.Any("segID2DeltaLogs", segIDMap))
	return plan, nil
}

func lookupMixClusterSnapshot(m *meta.Meta, collectionID, partitionID int64, channel string, fieldID int64) *clusteringpb.ClusterSnapshotRef {
	if m == nil || m.DataViewManager == nil || fieldID <= 0 {
		return nil
	}
	lease, err := m.DataViewManager.Latest(m.CompactionContext(), collectionID)
	if err != nil || lease == nil {
		return nil
	}
	defer lease.Deref()
	dv := lease.DataView()
	if dv == nil {
		return nil
	}
	for _, shard := range dv.GetShards() {
		if shard.GetVchannel() != channel {
			continue
		}
		for _, part := range shard.GetPartitions() {
			if part.GetPartitionId() != partitionID {
				continue
			}
			for _, ref := range part.GetClusterStats() {
				if ref.GetScope().GetFieldId() == fieldID {
					return ref
				}
			}
		}
	}
	return nil
}

func (t *MixCompactionTask) GetSlotUsage() int64 {
	return t.GetTaskSlot()
}

// compactionInputSize sums the sizes of a compaction's input segments, or
// reports ok=false when one of them is not in meta (dropped between enqueue
// and dispatch) so the caller prices at the floor without caching.
func compactionInputSize(compactionMeta meta.CompactionMeta, taskProto *datapb.CompactionTask) (int64, bool) {
	var size int64
	for _, segID := range taskProto.GetInputSegments() {
		segment := compactionMeta.GetHealthySegment(context.TODO(), segID)
		if segment == nil {
			return 0, false
		}
		size += taskresource.EstimateSegmentSize(segment, taskProto.GetSchema())
	}
	return size, true
}

// mixCompactionInputs walks a mix compaction's inputs once and returns their
// streamed size (as compactionInputSize), reader windows and delete-map memory the worker
// holds at once. mergeSplit reads one input at a time and drops its map before
// the next, so the largest input's map is what it holds. storage.MergeSort
// keeps the map of every input until the merge ends, so on that path they add
// up. The worker picks the path with compaction.CanMergeSort from the plan's sorted
// flags, the input count and the compaction params, which DataCoord generates
// for the plan using compaction.GenParams. Both use the shared predicate.
// ok=false when an input is not in meta or the schema has no primary key.
func mixCompactionInputs(compactionMeta meta.CompactionMeta, taskProto *datapb.CompactionTask) (inputSize, readerBytes, deleteMapBytes int64, ok bool) {
	schema := taskProto.GetSchema()
	pk, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return 0, 0, 0, false
	}
	inputs := taskProto.GetInputSegments()
	plan := &datapb.CompactionPlan{Schema: schema}
	var sum, largest int64
	for _, segID := range inputs {
		segment := compactionMeta.GetHealthySegment(context.TODO(), segID)
		if segment == nil {
			return 0, 0, 0, false
		}
		inputSize += taskresource.EstimateSegmentSize(segment, schema)
		readerBytes += taskresource.CompactionReaderMemory(segment, schema)
		plan.SegmentBinlogs = append(plan.SegmentBinlogs, &datapb.CompactionSegmentBinlogs{
			IsSorted: segment.GetIsSorted(), IsSortedByNamespace: segment.GetIsSortedByNamespace(),
		})
		bytes := taskresource.DeleteMapBytes(segment, pk.GetDataType())
		sum += bytes
		largest = max(largest, bytes)
	}
	if compaction.CanMergeSort(plan, compaction.GenParams()) {
		return inputSize, readerBytes, sum, true
	}
	return inputSize, 0, largest, true
}
