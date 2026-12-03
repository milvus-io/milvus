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

package compaction

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/targets"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var maxCompactionTaskExecutionDuration = map[datapb.CompactionType]time.Duration{
	datapb.CompactionType_RestoreLevel0DeleteCompaction: 30 * time.Minute,
	datapb.CompactionType_MixCompaction:                 30 * time.Minute,
	datapb.CompactionType_Level0DeleteCompaction:        30 * time.Minute,
	datapb.CompactionType_ClusteringCompaction:          60 * time.Minute,
	datapb.CompactionType_SortCompaction:                20 * time.Minute,
	datapb.CompactionType_BumpSchemaVersionCompaction:   30 * time.Minute,
	datapb.CompactionType_ClusterMaintenanceCompaction:  30 * time.Minute,
}

type CompactionInspector interface {
	Start()
	Stop()
	// enqueueCompaction start to enqueue compaction task and return immediately
	EnqueueCompaction(task *datapb.CompactionTask) error
	// isFull returns true if the task queue is full, or pending and running
	// tasks reach dataCoord.compaction.maxTaskNum
	isFull() bool
	// get compaction tasks by signal id
	GetCompactionTasksNumBySignalID(signalID int64) int
	GetCompactionInfo(ctx context.Context, signalID int64) *policy.CompactionInfo
	RemoveTasksByChannel(channel string)
	getCompactionTasksNum(filters ...compactionTaskFilter) int
}

var _ CompactionInspector = (*Inspector)(nil)

type Inspector struct {
	LookupRestoreJob func(context.Context, int64) *datapb.CopySegmentJob
	queueTasks       *CompactionQueue

	executingGuard lock.RWMutex
	executingTasks map[int64]ctask.CompactionTask // planID -> task

	cleaningGuard lock.RWMutex
	cleaningTasks map[int64]ctask.CompactionTask // planID -> task

	meta               meta.CompactionMeta
	compactionTaskMeta *ctask.CompactionTaskMeta
	indexMeta          *index.IndexMeta
	analyzeMeta        *analyze.AnalyzeMeta
	partitionStatsMeta *partitionstats.PartitionStatsMeta
	// compactionTargetMeta refines the state of a trigger that has a compaction target; nil disables it.
	compactionTargetMeta *targets.CompactionTargetMeta
	// partitionStatsCleaner removes stale partition stats versions; clustering tasks share it.
	partitionStatsCleaner partitionstats.PartitionStatsCleaner
	allocator             allocator.Allocator
	analyzeScheduler      task.GlobalScheduler
	handler               meta.Handler
	scheduler             task.GlobalScheduler
	ievm                  index.IndexEngineVersionManager
	copySegmentMeta       interface{ ActiveCopyCollectionIDs() []int64 }

	stopCh   chan struct{}
	stopOnce sync.Once
	stopWg   sync.WaitGroup
}

func (c *Inspector) SetCopySegmentMeta(provider any) {
	c.copySegmentMeta, _ = provider.(interface{ ActiveCopyCollectionIDs() []int64 })
}

func (c *Inspector) segmentChangeL0Exclusions() typeutil.Set[string] {
	var copyCollectionIDs []int64
	if paramtable.Get().DataCoordCfg.SegmentChangeEnabled.GetAsBool() && c.copySegmentMeta != nil {
		copyCollectionIDs = c.copySegmentMeta.ActiveCopyCollectionIDs()
	}
	return c.meta.SegmentChangeL0Channels(copyCollectionIDs)
}

func (c *Inspector) GetCompactionInfo(ctx context.Context, triggerID int64) *policy.CompactionInfo {
	tasks := c.compactionTaskMeta.GetCompactionTasksByTriggerID(triggerID)
	info := policy.SummaryCompactionState(triggerID, tasks)
	if triggerID == -1 {
		return info
	}

	targetMeta := c.compactionTargetMeta
	if targetMeta == nil {
		return info
	}
	target, runtimeActive := targetMeta.GetCompactionTargetStatus(triggerID)
	if target == nil {
		return info
	}
	// An invalid or future task state must remain fail-closed. Target lifecycle
	// state can refine pending/completed semantics, but cannot classify a task
	// that summaryCompactionState did not recognize.
	if info.UnclassifiedCnt != 0 {
		return info
	}
	switch target.GetState() {
	case datapb.TargetState_TARGET_STATE_ACTIVE:
		if !runtimeActive {
			info.State = commonpb.CompactionState_UndefiedState
		} else {
			// A target remains pending until reconciliation marks it inactive,
			// even when an earlier event has already completed.
			info.State = commonpb.CompactionState_Executing
		}
	case datapb.TargetState_TARGET_STATE_INACTIVE:
		if info.ExecutingCnt != 0 {
			return info
		}
		info.State = commonpb.CompactionState_Completed
	default:
		info.State = commonpb.CompactionState_UndefiedState
	}
	return info
}

func (c *Inspector) GetCompactionTasksNumBySignalID(triggerID int64) int {
	cnt := 0
	c.queueTasks.ForEach(func(ct ctask.CompactionTask) {
		if ct.GetTaskProto().GetTriggerID() == triggerID {
			cnt += 1
		}
	})
	c.executingGuard.RLock()
	for _, t := range c.executingTasks {
		if t.GetTaskProto().GetTriggerID() == triggerID {
			cnt += 1
		}
	}
	c.executingGuard.RUnlock()
	return cnt
}

func NewCompactionInspector(mt meta.CompactionMeta,
	compactionTaskMeta *ctask.CompactionTaskMeta, indexMeta *index.IndexMeta, analyzeMeta *analyze.AnalyzeMeta, partitionStatsMeta *partitionstats.PartitionStatsMeta,
	compactionTargetMeta *targets.CompactionTargetMeta, partitionStatsCleaner partitionstats.PartitionStatsCleaner, allocator allocator.Allocator, handler meta.Handler, scheduler task.GlobalScheduler, analyzeScheduler task.GlobalScheduler, ievm index.IndexEngineVersionManager,
) *Inspector {
	capacity := paramtable.Get().DataCoordCfg.CompactionTaskQueueCapacity.GetAsInt()
	return &Inspector{
		queueTasks:            NewCompactionQueue(capacity, getPrioritizer()),
		meta:                  mt,
		compactionTaskMeta:    compactionTaskMeta,
		indexMeta:             indexMeta,
		analyzeMeta:           analyzeMeta,
		partitionStatsMeta:    partitionStatsMeta,
		compactionTargetMeta:  compactionTargetMeta,
		partitionStatsCleaner: partitionStatsCleaner,
		allocator:             allocator,
		stopCh:                make(chan struct{}),
		executingTasks:        make(map[int64]ctask.CompactionTask),
		cleaningTasks:         make(map[int64]ctask.CompactionTask),
		handler:               handler,
		scheduler:             scheduler,
		analyzeScheduler:      analyzeScheduler,
		ievm:                  ievm,
	}
}

func (c *Inspector) checkSchedule() {
	err := c.checkCompaction()
	if err != nil {
		mlog.Info(context.TODO(), "fail to update compaction", mlog.Err(err))
	}
	c.cleanFailedTasks()
	c.schedule()
}

// clusterProducer identifies an exclusive topology-replacement producer
// (R0 / FullRetrain). Concurrent AssignOnly shuffles and zero-segment
// ClusterMaintenanceCompaction tasks do not hold partition-channel exclusivity.
func clusterProducer(t *datapb.CompactionTask) bool {
	return t.GetType() == datapb.CompactionType_ClusteringCompaction &&
		t.GetAnalyzeMode() == clusteringpb.AnalyzeMode_TrainAndAssign
}

func isConcurrentClusterShuffle(t *datapb.CompactionTask) bool {
	return t.GetType() == datapb.CompactionType_ClusteringCompaction &&
		t.GetAnalyzeMode() == clusteringpb.AnalyzeMode_AssignOnly
}

func isGlobalClusteringTask(t *datapb.CompactionTask) bool {
	return t.GetType() == datapb.CompactionType_ClusteringCompaction &&
		t.GetAnalyzeMode() != clusteringpb.AnalyzeMode_AnalyzeModeUnspecified
}

func isClusterMaintenance(t *datapb.CompactionTask) bool {
	return t.GetType() == datapb.CompactionType_ClusterMaintenanceCompaction
}

func clusterMaintenanceScopeKey(t *datapb.CompactionTask) string {
	s := t.GetClusterScope()
	if s == nil && t.GetExpectedSnapshot() != nil {
		s = t.GetExpectedSnapshot().GetScope()
	}
	if s == nil {
		return fmt.Sprintf("%d/%d/%s/%d", t.GetCollectionID(), t.GetPartitionID(), t.GetChannel(), t.GetClusteringKeyField().GetFieldID())
	}
	return fmt.Sprintf("%d/%d/%s/%d", s.GetCollectionId(), s.GetPartitionId(), s.GetChannel(), s.GetFieldId())
}

func (c *Inspector) durableClusterOwners() []meta.ClusterCompactionOwner {
	if durable, ok := c.meta.(interface {
		ActiveClusterCompactionOwners() []meta.ClusterCompactionOwner
	}); ok {
		return durable.ActiveClusterCompactionOwners()
	}
	return nil
}

func (c *Inspector) durableClusterShuffleOwners() []meta.ClusterCompactionOwner {
	if durable, ok := c.meta.(interface {
		ActiveClusterShuffleOwners() []meta.ClusterCompactionOwner
	}); ok {
		return durable.ActiveClusterShuffleOwners()
	}
	return nil
}

func (c *Inspector) hasActiveClusterMaintenance(scope *clusteringpb.ClusterScope) bool {
	if scope == nil {
		return false
	}
	if checker, ok := c.meta.(interface {
		HasActiveClusterMaintenance(*clusteringpb.ClusterScope) bool
	}); ok {
		return checker.HasActiveClusterMaintenance(scope)
	}
	return false
}

func (c *Inspector) releaseProducer(t *datapb.CompactionTask) {
	switch {
	case clusterProducer(t):
		c.compactionTaskMeta.ReleaseClusterProducer(t)
	case isConcurrentClusterShuffle(t):
		c.compactionTaskMeta.ReleaseClusterShuffle(t)
	case isClusterMaintenance(t):
		c.compactionTaskMeta.ReleaseClusterMaintenance(t)
	}
}

func (c *Inspector) pendingClusterSort(t *datapb.CompactionTask) bool {
	if t.GetType() != datapb.CompactionType_SortCompaction || t.GetClusterOwnerPlanId() <= 0 || len(t.GetInputSegments()) != 1 {
		return false
	}
	return meta.PendingClusterSort(c.meta.GetSegmentChangeGroupBySegmentID(context.TODO(), t.GetInputSegments()[0]), t)
}

func (c *Inspector) schedule() []ctask.CompactionTask {
	selected := make([]ctask.CompactionTask, 0)

	// Sync before the empty-queue early return, so a configuration change made
	// while the queue happens to be empty is still adopted. The cost on an
	// empty queue is one lock acquisition and one string compare -- the
	// re-prioritize loop iterates zero times.
	c.queueTasks.SyncPrioritizer(getPrioritizerName())

	pending, waiting := c.queueTasks.clusterWaiters()
	if pending == 0 {
		return selected
	}

	l0ChannelExcludes := typeutil.NewSet[string]()
	mixChannelExcludes := typeutil.NewSet[string]()
	clusterChannelExcludes := typeutil.NewSet[string]()
	mixLabelExcludes := typeutil.NewSet[string]()
	clusterLabelExcludes := typeutil.NewSet[string]()
	shuffleChannels := typeutil.NewSet[string]()
	shuffleLabels := typeutil.NewSet[string]()
	maintenanceScopes := typeutil.NewSet[string]()
	maintenanceLabels := typeutil.NewSet[string]()
	stagedL0Excludes := c.segmentChangeL0Exclusions()
	owners := make(map[string]int64)
	exclusiveChannels := typeutil.NewSet[string]()
	own := func(label, channel string, id int64) {
		if old, ok := owners[label]; ok && old != id {
			owners[label] = -1
		} else {
			owners[label] = id
		}
		exclusiveChannels.Insert(channel)
	}
	// Groups survive the interval between a worker finishing and the latest
	// DataView committing, including a coordinator restart during cleanup.
	for _, o := range c.durableClusterOwners() {
		own(fmt.Sprintf("%d-%s", o.PartitionID, o.Channel), o.Channel, o.PlanID)
	}
	for _, o := range c.durableClusterShuffleOwners() {
		shuffleChannels.Insert(o.Channel)
		shuffleLabels.Insert(fmt.Sprintf("%d-%s", o.PartitionID, o.Channel))
	}
	c.cleaningGuard.RLock()
	for _, t := range c.cleaningTasks {
		tp := t.GetTaskProto()
		switch {
		case clusterProducer(tp):
			own(t.GetLabel(), tp.GetChannel(), tp.GetPlanID())
		case isClusterMaintenance(tp):
			maintenanceScopes.Insert(clusterMaintenanceScopeKey(tp))
			maintenanceLabels.Insert(t.GetLabel())
		}
	}
	c.cleaningGuard.RUnlock()

	c.executingGuard.RLock()
	for _, t := range c.executingTasks {
		waiting.rememberDependencies(t)
		tp := t.GetTaskProto()
		if clusterProducer(tp) {
			own(t.GetLabel(), tp.GetChannel(), tp.GetPlanID())
		}
		switch tp.GetType() {
		case datapb.CompactionType_Level0DeleteCompaction, datapb.CompactionType_RestoreLevel0DeleteCompaction:
			l0ChannelExcludes.Insert(tp.GetChannel())
		case datapb.CompactionType_MixCompaction, datapb.CompactionType_SortCompaction, datapb.CompactionType_BumpSchemaVersionCompaction:
			mixChannelExcludes.Insert(tp.GetChannel())
			mixLabelExcludes.Insert(t.GetLabel())
		case datapb.CompactionType_ClusteringCompaction:
			clusterChannelExcludes.Insert(tp.GetChannel())
			if isConcurrentClusterShuffle(tp) {
				shuffleChannels.Insert(tp.GetChannel())
				shuffleLabels.Insert(t.GetLabel())
			} else {
				clusterLabelExcludes.Insert(t.GetLabel())
			}
		case datapb.CompactionType_ClusterMaintenanceCompaction:
			maintenanceScopes.Insert(clusterMaintenanceScopeKey(tp))
			maintenanceLabels.Insert(t.GetLabel())
		}
	}
	c.executingGuard.RUnlock()

	excluded := make([]ctask.CompactionTask, 0)
	defer func() {
		// Add back the excluded tasks
		for _, t := range excluded {
			c.queueTasks.enqueue(t, true)
		}
	}()

	// The schedule loop will stop if either:
	// 1. no more task to schedule (the task queue is empty)
	// 2. no available slots
	for i := 0; ; i++ {
		t, err := waiting.dequeue(c.queueTasks, i >= pending)
		if err != nil {
			break // 1. no more task to schedule
		}

		plan := t.GetTaskProto()
		owner := owners[t.GetLabel()]
		isL0 := plan.GetType() == datapb.CompactionType_Level0DeleteCompaction || plan.GetType() == datapb.CompactionType_RestoreLevel0DeleteCompaction
		privateSort := plan.GetType() == datapb.CompactionType_SortCompaction && plan.GetClusterOwnerPlanId() > 0
		if privateSort && !c.pendingClusterSort(plan) {
			// The replacement owns the input. Retire this queued plan without
			// releasing that claim or touching its parent's publication group.
			done := t.ShadowClone(ctask.SetState(datapb.CompactionTaskState_cleaned))
			done.FailReason = "private Sort reservation expired"
			if err := c.compactionTaskMeta.SaveCompactionTask(context.TODO(), done); err != nil {
				excluded = append(excluded, t)
				continue
			}
			t.SetTask(done)
			metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", meta.NullNodeID), plan.GetType().String(), metrics.Pending).Dec()
			continue
		}
		if owner != plan.GetPlanID() && waiting.mustWait(t, privateSort) {
			excluded = append(excluded, t)
			continue
		}
		if (isL0 && (exclusiveChannels.Contain(plan.GetChannel()) || shuffleChannels.Contain(plan.GetChannel()))) ||
			(owner != 0 && owner != plan.GetPlanID() && !(privateSort && owner == plan.GetClusterOwnerPlanId())) {
			excluded = append(excluded, t)
			continue
		}

		switch t.GetTaskProto().GetType() {
		case datapb.CompactionType_Level0DeleteCompaction, datapb.CompactionType_RestoreLevel0DeleteCompaction:
			if t.GetTaskProto().GetType() == datapb.CompactionType_Level0DeleteCompaction && stagedL0Excludes.Contain(t.GetTaskProto().GetChannel()) {
				// Never-dispatched L0 work can be replanned after publication.
				// Remove it from the queue so it cannot consume the planning
				// budget needed by the group's internal sort tasks.
				failed := proto.Clone(t.GetTaskProto()).(*datapb.CompactionTask)
				failed.State = datapb.CompactionTaskState_failed
				failed.FailReason = "L0 deferred while segment change publication is pending"
				if err := c.compactionTaskMeta.SaveCompactionTask(context.TODO(), failed); err != nil {
					excluded = append(excluded, t)
					continue
				}
				t.SetTask(failed)
				c.cleaningGuard.Lock()
				c.cleaningTasks[t.GetTaskID()] = t
				c.cleaningGuard.Unlock()
				metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()), t.GetTaskProto().GetType().String(), metrics.Pending).Dec()
				metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()), t.GetTaskProto().GetType().String(), metrics.Done).Inc()
				continue
			}
			if mixChannelExcludes.Contain(t.GetTaskProto().GetChannel()) ||
				clusterChannelExcludes.Contain(t.GetTaskProto().GetChannel()) {
				excluded = append(excluded, t)
				continue
			}
			l0ChannelExcludes.Insert(t.GetTaskProto().GetChannel())
			selected = append(selected, t)
		case datapb.CompactionType_MixCompaction, datapb.CompactionType_SortCompaction, datapb.CompactionType_BumpSchemaVersionCompaction:
			// BumpSchemaVersionCompaction shares the same exclusion rules as Mix/Sort:
			// - Channel-level mutual exclusion with L0 (L0 may write delta logs to any segment on the channel)
			// - Label-level exclusion registered for Clustering awareness
			if l0ChannelExcludes.Contain(t.GetTaskProto().GetChannel()) {
				excluded = append(excluded, t)
				continue
			}
			mixChannelExcludes.Insert(t.GetTaskProto().GetChannel())
			mixLabelExcludes.Insert(t.GetLabel())
			selected = append(selected, t)
		case datapb.CompactionType_ClusteringCompaction:
			if isConcurrentClusterShuffle(plan) {
				// Concurrent AssignOnly shuffle:
				// - Mutually exclusive with L0 on the channel, legacy Clustering, and exclusive TrainAndAssign (via owner check above)
				// - Allowed concurrently with other AssignOnly shuffles and MixCompaction on disjoint segments
				if l0ChannelExcludes.Contain(plan.GetChannel()) ||
					clusterLabelExcludes.Contain(t.GetLabel()) {
					excluded = append(excluded, t)
					continue
				}
				clusterChannelExcludes.Insert(plan.GetChannel())
				shuffleChannels.Insert(plan.GetChannel())
				shuffleLabels.Insert(t.GetLabel())
				selected = append(selected, t)
			} else {
				if l0ChannelExcludes.Contain(plan.GetChannel()) ||
					mixLabelExcludes.Contain(t.GetLabel()) ||
					clusterLabelExcludes.Contain(t.GetLabel()) ||
					shuffleLabels.Contain(t.GetLabel()) ||
					(clusterProducer(plan) && maintenanceLabels.Contain(t.GetLabel())) {
					excluded = append(excluded, t)
					continue
				}
				clusterChannelExcludes.Insert(plan.GetChannel())
				clusterLabelExcludes.Insert(t.GetLabel())
				if clusterProducer(plan) {
					own(t.GetLabel(), plan.GetChannel(), plan.GetPlanID())
				}
				selected = append(selected, t)
			}
		case datapb.CompactionType_ClusterMaintenanceCompaction:
			// Zero-segment metadata maintenance: serialized per scope and blocked only
			// by an exclusive TopologyReplace owner (already checked above).
			scopeKey := clusterMaintenanceScopeKey(plan)
			if maintenanceScopes.Contain(scopeKey) {
				excluded = append(excluded, t)
				continue
			}
			maintenanceScopes.Insert(scopeKey)
			maintenanceLabels.Insert(t.GetLabel())
			selected = append(selected, t)
		}

		c.executingGuard.Lock()
		c.executingTasks[t.GetTaskProto().GetPlanID()] = t
		c.scheduler.Enqueue(t)
		mlog.Info(context.TODO(), "compaction task enqueued",
			mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
			mlog.String("type", t.GetTaskProto().GetType().String()),
			mlog.String("channel", t.GetTaskProto().GetChannel()),
			mlog.String("label", t.GetLabel()),
			mlog.Int64s("inputSegments", t.GetTaskProto().GetInputSegments()),
		)
		c.executingGuard.Unlock()
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", meta.NullNodeID), t.GetTaskProto().GetType().String(), metrics.Pending).Dec()
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()), t.GetTaskProto().GetType().String(), metrics.Executing).Inc()
	}
	return selected
}

func (c *Inspector) Start() {
	c.stopWg.Add(2)
	go c.loopSchedule()
	go c.loopClean()
}

func (c *Inspector) loopSchedule() {
	interval := paramtable.Get().DataCoordCfg.CompactionScheduleInterval.GetAsDuration(time.Millisecond)
	mlog.Info(context.TODO(), "compactionInspector start loop schedule", mlog.Duration("schedule interval", interval))
	defer c.stopWg.Done()

	scheduleTicker := time.NewTicker(interval)
	defer scheduleTicker.Stop()
	for {
		select {
		case <-c.stopCh:
			mlog.Info(context.TODO(), "compactionInspector quit loop schedule")
			return

		case <-scheduleTicker.C:
			c.checkSchedule()
		}
	}
}

func (c *Inspector) loopClean() {
	interval := Params.DataCoordCfg.CompactionGCIntervalInSeconds.GetAsDuration(time.Second)
	mlog.Info(context.TODO(), "compactionInspector start clean check loop", mlog.Any("gc interval", interval))
	defer c.stopWg.Done()
	cleanTicker := time.NewTicker(interval)
	defer cleanTicker.Stop()
	for {
		select {
		case <-c.stopCh:
			mlog.Info(context.TODO(), "Compaction inspector quit loopClean")
			return
		case <-cleanTicker.C:
			c.Clean()
		}
	}
}

func (c *Inspector) Clean() {
	c.cleanCompactionTaskMeta()
	c.cleanPartitionStats()
}

func (c *Inspector) cleanCompactionTaskMeta() {
	// gc clustering compaction tasks
	triggers := c.compactionTaskMeta.GetCompactionTasks()
	for _, tasks := range triggers {
		for _, task := range tasks {
			if task.State == datapb.CompactionTaskState_cleaned {
				if task.GetType() == datapb.CompactionType_RestoreLevel0DeleteCompaction && c.LookupRestoreJob != nil {
					job := c.LookupRestoreJob(context.TODO(), task.GetTriggerID())
					if job != nil && job.GetState() != datapb.CopySegmentJobState_CopySegmentJobCompleted && job.GetState() != datapb.CopySegmentJobState_CopySegmentJobFailed {
						continue // The restore owner still needs the durable completion proof.
					}
				}
				retentionStart := task.GetEndTime()
				if retentionStart == 0 {
					// Tasks persisted before end_time was populated retain the
					// historical start-time behavior after an upgrade.
					retentionStart = task.GetStartTime()
				}
				duration := time.Since(time.Unix(retentionStart, 0)).Seconds()
				if duration > Params.DataCoordCfg.CompactionDropToleranceInSeconds.GetAsDuration(time.Second).Seconds() {
					// try best to delete meta
					err := c.compactionTaskMeta.DropCompactionTask(context.TODO(), task)
					mlog.Debug(context.TODO(), "drop compaction task meta", mlog.Int64("planID", task.PlanID))
					if err != nil {
						mlog.Warn(context.TODO(), "fail to drop task", mlog.Int64("planID", task.PlanID), mlog.Err(err))
					}
				}
			}
		}
	}
}

func (c *Inspector) cleanPartitionStats() error {
	mlog.Debug(context.TODO(), "start gc partitionStats meta and files")
	// gc partition stats
	channelPartitionStatsInfos := make(map[string][]*datapb.PartitionStatsInfo)
	unusedPartStats := make([]*datapb.PartitionStatsInfo, 0)
	if c.partitionStatsMeta == nil {
		return nil
	}
	infos := c.partitionStatsMeta.ListAllPartitionStatsInfos()
	for _, info := range infos {
		collInfo := c.meta.GetCollection(info.GetCollectionID())
		if collInfo == nil {
			unusedPartStats = append(unusedPartStats, info)
			continue
		}
		channel := fmt.Sprintf("%d/%d/%s", info.CollectionID, info.PartitionID, info.VChannel)
		if _, ok := channelPartitionStatsInfos[channel]; !ok {
			channelPartitionStatsInfos[channel] = make([]*datapb.PartitionStatsInfo, 0)
		}
		channelPartitionStatsInfos[channel] = append(channelPartitionStatsInfos[channel], info)
	}
	mlog.Debug(context.TODO(), "channels with PartitionStats meta", mlog.Int("len", len(channelPartitionStatsInfos)))

	for _, info := range unusedPartStats {
		mlog.Debug(context.TODO(), "collection has been dropped, remove partition stats",
			mlog.Int64("collID", info.GetCollectionID()))
		if err := c.partitionStatsCleaner.CleanPartitionStatsInfo(context.TODO(), info); err != nil {
			mlog.Warn(context.TODO(), "gcPartitionStatsInfo fail", mlog.Err(err))
			return err
		}
	}

	for channel, infos := range channelPartitionStatsInfos {
		sort.Slice(infos, func(i, j int) bool {
			return infos[i].Version > infos[j].Version
		})
		mlog.Debug(context.TODO(), "PartitionStats in channel", mlog.String("channel", channel), mlog.Int("len", len(infos)))
		if len(infos) > 2 {
			for i := 2; i < len(infos); i++ {
				info := infos[i]
				if err := c.partitionStatsCleaner.CleanPartitionStatsInfo(context.TODO(), info); err != nil {
					mlog.Warn(context.TODO(), "gcPartitionStatsInfo fail", mlog.Err(err))
					return err
				}
			}
		}
	}
	return nil
}

func (c *Inspector) Stop() {
	c.stopOnce.Do(func() {
		close(c.stopCh)
	})
	c.stopWg.Wait()
}

func (c *Inspector) RemoveTasksByChannel(channel string) {
	mlog.Info(context.TODO(), "removing tasks by channel", mlog.String("channel", channel))
	c.queueTasks.RemoveAll(func(task ctask.CompactionTask) bool {
		if task.GetTaskProto().GetChannel() == channel {
			mlog.Info(context.TODO(), "Compaction inspector removing tasks by channel",
				mlog.String("channel", channel),
				mlog.Int64("planID", task.GetTaskProto().GetPlanID()),
				mlog.Int64("node", task.GetTaskProto().GetNodeID()),
			)
			metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", task.GetTaskProto().GetNodeID()), task.GetTaskProto().GetType().String(), metrics.Pending).Dec()
			c.releaseProducer(task.GetTaskProto())
			return true
		}
		return false
	})

	c.executingGuard.Lock()
	for id, task := range c.executingTasks {
		mlog.Info(context.TODO(), "Compaction inspector removing tasks by channel",
			mlog.String("channel", channel), mlog.Int64("planID", id), mlog.Any("task_channel", task.GetTaskProto().GetChannel()))
		if task.GetTaskProto().GetChannel() == channel {
			mlog.Info(context.TODO(), "Compaction inspector removing tasks by channel",
				mlog.String("channel", channel),
				mlog.Int64("planID", task.GetTaskProto().GetPlanID()),
				mlog.Int64("node", task.GetTaskProto().GetNodeID()),
			)
			delete(c.executingTasks, id)
			c.releaseProducer(task.GetTaskProto())
			metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", task.GetTaskProto().GetNodeID()), task.GetTaskProto().GetType().String(), metrics.Executing).Dec()
		}
	}
	c.executingGuard.Unlock()
}

func (c *Inspector) submitTask(t ctask.CompactionTask) error {
	return c.enqueuePending(t, c.requiredPendingSort(t.GetTaskProto()))
}

func (c *Inspector) enqueuePending(t ctask.CompactionTask, required bool) error {
	if err := c.queueTasks.enqueue(t, required); err != nil {
		return err
	}
	metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", meta.NullNodeID), t.GetTaskProto().GetType().String(), metrics.Pending).Inc()
	return nil
}

// restoreTask used to restore Task from etcd
func (c *Inspector) restoreTask(t ctask.CompactionTask) {
	c.executingGuard.Lock()
	c.executingTasks[t.GetTaskProto().GetPlanID()] = t
	c.scheduler.Enqueue(t)
	c.executingGuard.Unlock()
	metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()), t.GetTaskProto().GetType().String(), metrics.Executing).Inc()
}

// getCompactionTask return compaction
func (c *Inspector) getCompactionTask(planID int64) ctask.CompactionTask {
	var t ctask.CompactionTask = nil
	c.queueTasks.ForEach(func(task ctask.CompactionTask) {
		if task.GetTaskProto().GetPlanID() == planID {
			t = task
		}
	})
	if t != nil {
		return t
	}

	c.executingGuard.RLock()
	defer c.executingGuard.RUnlock()
	t = c.executingTasks[planID]
	return t
}

type contextCompactionEnqueuer interface {
	EnqueueCompactionWithContext(ctx context.Context, task *datapb.CompactionTask) error
}

func enqueueCompaction(ctx context.Context, inspector CompactionInspector, task *datapb.CompactionTask) error {
	if enqueuer, ok := inspector.(contextCompactionEnqueuer); ok {
		return enqueuer.EnqueueCompactionWithContext(ctx, task)
	}
	return inspector.EnqueueCompaction(task)
}

func (c *Inspector) releaseInputClaim(t ctask.CompactionTask) {
	plan := t.GetTaskProto()
	if isClusterMaintenance(plan) {
		return
	}
	if plan.GetType() == datapb.CompactionType_SortCompaction && plan.GetClusterOwnerPlanId() > 0 {
		if owner, ok := c.meta.(interface {
			ReleaseClusterSortClaim(*datapb.CompactionTask) error
		}); ok {
			if err := owner.ReleaseClusterSortClaim(plan); err != nil {
				mlog.Warn(context.TODO(), "retry releasing private Sort reservation", mlog.Int64("planID", plan.GetPlanID()), mlog.Err(err))
				c.cleaningGuard.Lock()
				c.cleaningTasks[plan.GetPlanID()] = t
				c.cleaningGuard.Unlock()
			}
		}
		return
	}
	c.meta.SetSegmentsCompacting(context.Background(), plan.GetInputSegments(), false)
}

func (c *Inspector) EnqueueCompaction(task *datapb.CompactionTask) error {
	return c.EnqueueCompactionWithContext(context.Background(), task)
}

func (c *Inspector) EnqueueCompactionWithContext(ctx context.Context, task *datapb.CompactionTask) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	producer := clusterProducer(task)
	shuffle := isConcurrentClusterShuffle(task)
	maintenance := isClusterMaintenance(task)
	l0 := task.GetType() == datapb.CompactionType_Level0DeleteCompaction
	if l0 {
		switch {
		case c.queueTasks.reserveSlot():
			defer c.queueTasks.releaseSlot()
		case c.canPlanL0AtCapacity(task.GetChannel()) && c.queueTasks.reserveL0Turn(task.GetChannel()):
			defer c.queueTasks.releaseL0Turn(task.GetChannel())
		default:
			return errFull
		}
	}
	if producer {
		if !c.compactionTaskMeta.AdmitClusterProducer(task, false) {
			return merr.WrapErrCompactionPlanConflict("global producer already admitted for partition and channel")
		}
		defer func() {
			if err != nil {
				c.compactionTaskMeta.ReleaseClusterProducer(task)
			}
		}()
		if !c.queueTasks.reserveSlot() {
			return errFull
		}
		defer c.queueTasks.releaseSlot()
		for _, owner := range c.durableClusterOwners() {
			if owner.PartitionID == task.GetPartitionID() && owner.Channel == task.GetChannel() {
				return merr.WrapErrCompactionPlanConflict("global publication already owns partition and channel")
			}
		}
	}
	if shuffle {
		if c.compactionTaskMeta.HasClusterProducer(task.GetPartitionID(), task.GetChannel()) {
			return merr.WrapErrCompactionPlanConflict("global exclusive producer already admitted for partition and channel")
		}
		for _, owner := range c.durableClusterOwners() {
			if owner.PartitionID == task.GetPartitionID() && owner.Channel == task.GetChannel() {
				return merr.WrapErrCompactionPlanConflict("global exclusive publication already owns partition and channel")
			}
		}
		c.compactionTaskMeta.TrackClusterShuffle(task)
		defer func() {
			if err != nil {
				c.compactionTaskMeta.ReleaseClusterShuffle(task)
			}
		}()
	}
	if maintenance {
		if !c.compactionTaskMeta.AdmitClusterMaintenance(task, false) {
			return merr.WrapErrCompactionPlanConflict("cluster maintenance already admitted for scope")
		}
		defer func() {
			if err != nil {
				c.compactionTaskMeta.ReleaseClusterMaintenance(task)
			}
		}()
		if !c.queueTasks.reserveSlot() {
			return errFull
		}
		defer c.queueTasks.releaseSlot()
		for _, owner := range c.durableClusterOwners() {
			if owner.PartitionID == task.GetPartitionID() && owner.Channel == task.GetChannel() {
				return merr.WrapErrCompactionPlanConflict("global exclusive publication already owns partition and channel")
			}
		}
		scope := task.GetClusterScope()
		if scope == nil && task.GetExpectedSnapshot() != nil {
			scope = task.GetExpectedSnapshot().GetScope()
		}
		if c.hasActiveClusterMaintenance(scope) {
			return merr.WrapErrCompactionPlanConflict("cluster maintenance publication already active for scope")
		}
	}
	log := mlog.With(mlog.Int64("planID", task.GetPlanID()), mlog.Int64("triggerID", task.GetTriggerID()), mlog.FieldCollectionID(task.GetCollectionID()), mlog.String("type", task.GetType().String()))
	t, err := c.admitCompactionTask(task)
	if err != nil {
		// Conflict is normal
		if errors.Is(err, merr.ErrCompactionPlanConflict) {
			log.RatedInfo(ctx, rate.Limit(60), "Failed to create compaction task, compaction plan conflict", mlog.Err(err))
		} else {
			log.Warn(ctx, "Failed to create compaction task, unable to create compaction task", mlog.Err(err))
		}
		return err
	}

	taskCreateTS, err := c.allocator.AllocTimestamp(ctx)
	if err != nil {
		c.releaseInputClaim(t)
		log.Warn(ctx, "Failed to enqueue compaction task, unable to allocate task create timestamp", mlog.Err(err))
		return err
	}
	startTime := tsoutil.PhysicalTime(taskCreateTS).Unix()
	t.SetTask(t.ShadowClone(ctask.SetStartTime(startTime), ctask.SetCreateTs(taskCreateTS)))
	if err := ctx.Err(); err != nil {
		c.releaseInputClaim(t)
		return err
	}
	err = c.compactionTaskMeta.SaveCompactionTask(ctx, t.GetTaskProto())
	if err != nil {
		if ctx.Err() != nil {
			if dropErr := c.compactionTaskMeta.DropCompactionTask(context.Background(), t.GetTaskProto()); dropErr != nil {
				log.Warn(ctx, "failed to drop compaction task meta after canceled save", mlog.Err(dropErr))
			}
		}
		c.releaseInputClaim(t)
		log.Warn(ctx, "Failed to enqueue compaction task, unable to save task meta", mlog.Err(err))
		return err
	}
	if err = c.enqueuePending(t, producer || maintenance || l0 || c.requiredPendingSort(t.GetTaskProto())); err != nil {
		log.Warn(ctx, "submit compaction task failed", mlog.Err(err))
		if dropErr := c.compactionTaskMeta.DropCompactionTask(context.Background(), t.GetTaskProto()); dropErr != nil {
			log.Warn(ctx, "failed to drop compaction task meta after submit failure", mlog.Err(dropErr))
		}
		c.compactionTaskMeta.RemoveTaskStats(t.GetTaskProto().GetPlanID())
		c.releaseInputClaim(t)
		return err
	}
	// After the queue accepted it: a full queue makes the trigger plan the
	// same compaction again on its next tick.
	recordCompactionType(task.GetType())
	log.Info(ctx, "Compaction plan submitted")
	return nil
}

// newCompactionTask only constructs the state machine; it neither claims
// segments nor interprets an existing segment change group.
func (c *Inspector) newCompactionTask(t *datapb.CompactionTask) (ctask.CompactionTask, error) {
	var task ctask.CompactionTask
	switch t.GetType() {
	case datapb.CompactionType_MixCompaction, datapb.CompactionType_SortCompaction:
		task = ctask.NewMixCompactionTask(t, c.allocator, c.meta, c.compactionTaskMeta, c.ievm)
	case datapb.CompactionType_Level0DeleteCompaction, datapb.CompactionType_RestoreLevel0DeleteCompaction:
		l0 := ctask.NewL0CompactionTask(t, c.allocator, c.meta, c.compactionTaskMeta)
		l0.LookupRestoreJob = c.LookupRestoreJob
		task = l0
	case datapb.CompactionType_ClusteringCompaction:
		task = ctask.NewClusteringCompactionTask(t, c.allocator, c.meta, c.compactionTaskMeta, c.indexMeta, c.analyzeMeta, c.partitionStatsMeta, c.partitionStatsCleaner, c.handler, c.analyzeScheduler, c.ievm)
	case datapb.CompactionType_BumpSchemaVersionCompaction:
		task = ctask.NewBumpSchemaVersionTask(t, c.allocator, c.meta, c.compactionTaskMeta, c.ievm)
	case datapb.CompactionType_ClusterMaintenanceCompaction:
		task = ctask.NewClusterMaintenanceCompactionTask(t, c.allocator, c.meta, c.compactionTaskMeta)
	default:
		return nil, merr.WrapErrIllegalCompactionPlan("illegal compaction type")
	}
	return task, nil
}

// admitCompactionTask accepts new work. Existing durable output belongs to the
// recovery path and must never be re-stamped or have its reservations rolled back
// by EnqueueCompaction's new-task failure handling.
func (c *Inspector) admitCompactionTask(t *datapb.CompactionTask) (ctask.CompactionTask, error) {
	task, err := c.newCompactionTask(t)
	if err != nil {
		return nil, err
	}
	group, err := c.meta.GetCompactionChangeGroup(t)
	if err != nil {
		return nil, err
	}
	if group != nil {
		return nil, merr.WrapErrCompactionPlanConflict("compaction plan already has a durable segment change group")
	}
	if t.GetType() == datapb.CompactionType_Level0DeleteCompaction && c.segmentChangeL0Exclusions().Contain(t.GetChannel()) {
		// Global producers and concurrent shuffles hold the channel L0 fence
		// through publication. Keep arriving L0 inputs queued with their original
		// age so new shuffles pause behind L0 and cannot starve it.
		global := false
		for _, o := range c.durableClusterOwners() {
			if o.Channel == t.GetChannel() {
				global = true
				break
			}
		}
		if !global {
			for _, o := range c.durableClusterShuffleOwners() {
				if o.Channel == t.GetChannel() {
					global = true
					break
				}
			}
		}
		if !global {
			return nil, merr.WrapErrServiceUnavailableMsg("L0 compaction is deferred while segment change publication is pending")
		}
	}
	if err := c.claimCompactionInputs(t); err != nil {
		return nil, err
	}
	return task, nil
}

// claimCompactionInputs validates input/snapshot state and atomically reserves
// inputs. Both new tasks and recovered tasks without durable outputs need this.
func (c *Inspector) claimCompactionInputs(t *datapb.CompactionTask) error {
	if isClusterMaintenance(t) {
		return nil
	}
	if err := c.meta.ValidateSegmentStateBeforeCompleteCompactionMutation(t); err != nil {
		return err
	}
	if c.meta.ReserveGroupSort(t) {
		return nil
	}
	if t.GetType() == datapb.CompactionType_SortCompaction && t.GetClusterOwnerPlanId() > 0 {
		return merr.WrapErrCompactionPlanConflict("private Sort reservation expired")
	}
	exist, succeed := c.meta.CheckAndSetSegmentsCompacting(context.TODO(), t.GetInputSegments())
	if !exist {
		return merr.WrapErrIllegalCompactionPlan("segment not exist")
	}
	if !succeed {
		return merr.WrapErrCompactionPlanConflict("segment is compacting")
	}
	return nil
}

// checkCompaction retrieves executing tasks and calls each task's Process() method
// to evaluate its state and progress through the state machine.
// Completed tasks are removed from executingTasks.
// Tasks that fail or timeout are moved from executingTasks to cleaningTasks,
// where task-specific clean logic is performed asynchronously.
func (c *Inspector) checkCompaction() error {
	// Get executing executingTasks before GetCompactionState from DataNode to prevent false failure,
	//  for DC might add new task while GetCompactionState.

	var finishedTasks []ctask.CompactionTask
	c.executingGuard.RLock()
	for _, t := range c.executingTasks {
		c.checkDelay(t)
		finished := t.Process()
		if finished {
			finishedTasks = append(finishedTasks, t)
		}
	}
	c.executingGuard.RUnlock()

	// delete all finished
	c.executingGuard.Lock()
	for _, t := range finishedTasks {
		delete(c.executingTasks, t.GetTaskProto().GetPlanID())
		mlog.Info(context.TODO(), "compaction task finished",
			mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
			mlog.String("type", t.GetTaskProto().GetType().String()),
			mlog.String("state", t.GetTaskProto().GetState().String()),
			mlog.String("channel", t.GetTaskProto().GetChannel()),
			mlog.String("label", t.GetLabel()),
			mlog.FieldNodeID(t.GetTaskProto().GetNodeID()),
			mlog.Int64s("inputSegments", t.GetTaskProto().GetInputSegments()),
			mlog.String("reason", t.GetTaskProto().GetFailReason()),
		)
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()), t.GetTaskProto().GetType().String(), metrics.Executing).Dec()
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()), t.GetTaskProto().GetType().String(), metrics.Done).Inc()
	}
	c.executingGuard.Unlock()

	// insert task need to clean
	c.cleaningGuard.Lock()
	for _, t := range finishedTasks {
		if t.GetTaskProto().GetState() == datapb.CompactionTaskState_failed ||
			t.GetTaskProto().GetState() == datapb.CompactionTaskState_timeout ||
			t.GetTaskProto().GetState() == datapb.CompactionTaskState_completed {
			mlog.Info(context.TODO(), "task need to clean",
				mlog.FieldCollectionID(t.GetTaskProto().GetCollectionID()),
				mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
				mlog.String("state", t.GetTaskProto().GetState().String()))
			c.cleaningTasks[t.GetTaskProto().GetPlanID()] = t
		} else {
			c.releaseProducer(t.GetTaskProto())
		}
	}
	c.cleaningGuard.Unlock()

	return nil
}

// cleanFailedTasks performs task define Clean logic
// while compactionInspector.Clean is to do garbage collection for cleaned tasks
func (c *Inspector) cleanFailedTasks() {
	c.cleaningGuard.RLock()
	cleanedTasks := make([]ctask.CompactionTask, 0)
	for _, t := range c.cleaningTasks {
		clean := t.Clean()
		if clean {
			cleanedTasks = append(cleanedTasks, t)
		}
	}
	c.cleaningGuard.RUnlock()
	c.cleaningGuard.Lock()
	for _, t := range cleanedTasks {
		delete(c.cleaningTasks, t.GetTaskProto().GetPlanID())
		c.releaseProducer(t.GetTaskProto())
	}
	c.cleaningGuard.Unlock()
}

// isFull returns true if the queue reaches its capacity, or pending and running
// tasks reach dataCoord.compaction.maxTaskNum. Automatic compaction checks it
// before planning and before each submission, so maxTaskNum is a soft cap.
func (c *Inspector) isFull() bool {
	pending := c.queueTasks.Len()
	if c.queueTasks.capacity > 0 && pending >= c.queueTasks.capacity {
		return true
	}
	maxTaskNum := Params.DataCoordCfg.CompactionMaxTaskNum.GetAsInt()
	if maxTaskNum <= 0 {
		return false
	}
	c.executingGuard.RLock()
	running := len(c.executingTasks)
	c.executingGuard.RUnlock()
	return pending+running >= maxTaskNum
}

func (c *Inspector) checkDelay(t ctask.CompactionTask) {
	maxExecDuration := maxCompactionTaskExecutionDuration[t.GetTaskProto().GetType()]
	startTime := time.Unix(t.GetTaskProto().GetStartTime(), 0)
	execDuration := time.Since(startTime)
	if execDuration >= maxExecDuration {
		mlog.RatedWarn(context.TODO(), rate.Limit(60), "compaction task is delay",
			mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
			mlog.String("type", t.GetTaskProto().GetType().String()),
			mlog.String("state", t.GetTaskProto().GetState().String()),
			mlog.FieldVChannel(t.GetTaskProto().GetChannel()),
			mlog.FieldNodeID(t.GetTaskProto().GetNodeID()),
			mlog.Time("startTime", startTime),
			mlog.Duration("execDuration", execDuration))
	}
}

func (c *Inspector) getCompactionTasksNum(filters ...compactionTaskFilter) int {
	cnt := 0
	isMatch := func(task ctask.CompactionTask) bool {
		for _, f := range filters {
			if !f(task) {
				return false
			}
		}
		return true
	}
	c.queueTasks.ForEach(func(task ctask.CompactionTask) {
		if isMatch(task) {
			cnt += 1
		}
	})
	c.executingGuard.RLock()
	for _, t := range c.executingTasks {
		if isMatch(t) {
			cnt += 1
		}
	}
	c.executingGuard.RUnlock()
	return cnt
}

type compactionTaskFilter func(task ctask.CompactionTask) bool

func CollectionIDCompactionTaskFilter(collectionID int64) compactionTaskFilter {
	return func(task ctask.CompactionTask) bool {
		return task.GetTaskProto().GetCollectionID() == collectionID
	}
}

func L0CompactionCompactionTaskFilter() compactionTaskFilter {
	return func(task ctask.CompactionTask) bool {
		return ctask.IsL0Compaction(task.GetTaskProto().GetType())
	}
}

var (
	ioPool         *conc.Pool[any]
	ioPoolInitOnce sync.Once
)

func initIOPool() {
	capacity := Params.DataNodeCfg.IOConcurrency.GetAsInt()
	if capacity > 32 {
		capacity = 32
	}
	// error only happens with negative expiry duration or with negative pre-alloc size.
	ioPool = conc.NewPool[any](capacity)
}

func getOrCreateIOPool() *conc.Pool[any] {
	ioPoolInitOnce.Do(initIOPool)
	return ioPool
}

// HasCompactionTask reports whether an admitted restore plan still has an active attempt.
func (c *Inspector) HasCompactionTask(planID int64) bool { return c.getCompactionTask(planID) != nil }
