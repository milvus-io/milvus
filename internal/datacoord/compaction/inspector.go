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
	"github.com/milvus-io/milvus/internal/dataview"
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
	datapb.CompactionType_ClusterShuffleCompaction:      60 * time.Minute,
	datapb.CompactionType_SortCompaction:                20 * time.Minute,
	datapb.CompactionType_BumpSchemaVersionCompaction:   30 * time.Minute,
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

type schedulePass struct {
	dropped  map[string]struct{}
	tasks    []ctask.CompactionTask
	startIdx int
}

type Inspector struct {
	LookupRestoreJob func(context.Context, int64) *datapb.CopySegmentJob
	queueTasks       *CompactionQueue

	executingGuard          lock.RWMutex
	executingTasks          map[int64]ctask.CompactionTask            // planID -> task
	executingTasksByChannel map[string]map[int64]ctask.CompactionTask // channel -> planID -> task

	// schedulePassMu guards activeSchedulePasses and schedulePassSeq with ~ns hold time only.
	// Lock order when nested (schedulePassMu is a strict leaf lock):
	//   queueTasks.lock -> schedulePassMu
	//   executingGuard  -> schedulePassMu
	schedulePassMu       lock.Mutex
	schedulePassSeq      uint64
	activeSchedulePasses map[*schedulePass]struct{}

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
	if c.copySegmentMeta != nil {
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

func (c *Inspector) collectInFlightScheduleTasks() []ctask.CompactionTask {
	c.schedulePassMu.Lock()
	if len(c.activeSchedulePasses) == 0 {
		c.schedulePassMu.Unlock()
		return nil
	}
	var tasks []ctask.CompactionTask
	for pass := range c.activeSchedulePasses {
		for _, t := range pass.tasks[pass.startIdx:] {
			if _, dropped := pass.dropped[t.GetTaskProto().GetChannel()]; dropped {
				continue
			}
			tasks = append(tasks, t)
		}
	}
	c.schedulePassMu.Unlock()
	return tasks
}

type taskIdentity struct {
	planID int64
	task   ctask.CompactionTask
}

func compactionTaskIdentity(t ctask.CompactionTask) taskIdentity {
	if planID := t.GetTaskProto().GetPlanID(); planID != 0 {
		return taskIdentity{planID: planID}
	}
	return taskIdentity{task: t}
}

func (c *Inspector) GetCompactionTasksNumBySignalID(triggerID int64) int {
	// Scan in pipeline order (queueTasks -> activeSchedulePasses -> executingTasks)
	// with identity deduplication so tasks in schedule handoff are never missed or
	// double-counted.
	seen := make(map[taskIdentity]struct{})
	if c.queueTasks != nil {
		c.queueTasks.ForEach(func(ct ctask.CompactionTask) {
			if ct.GetTaskProto().GetTriggerID() == triggerID {
				seen[compactionTaskIdentity(ct)] = struct{}{}
			}
		})
	}
	for _, t := range c.collectInFlightScheduleTasks() {
		if t.GetTaskProto().GetTriggerID() == triggerID {
			seen[compactionTaskIdentity(t)] = struct{}{}
		}
	}
	c.executingGuard.RLock()
	for _, t := range c.executingTasks {
		if t.GetTaskProto().GetTriggerID() == triggerID {
			seen[compactionTaskIdentity(t)] = struct{}{}
		}
	}
	c.executingGuard.RUnlock()
	return len(seen)
}

func (c *Inspector) bindClusterShuffleTaskSource() {
	fullMeta, ok := c.meta.(*meta.Meta)
	if !ok || fullMeta == nil || c.compactionTaskMeta == nil {
		return
	}
	taskMeta := c.compactionTaskMeta
	fullMeta.SetClusterShuffleTaskSource(func(collectionID int64, visit func(planID int64, scope *clusteringpb.ClusterScope, routeRef *clusteringpb.ClusterSnapshotRef, targetGroupIDs, inputSegIDs []int64)) {
		taskMeta.RLock()
		defer taskMeta.RUnlock()
		for _, tasks := range taskMeta.CompactionTasks {
			for _, task := range tasks {
				if task == nil || task.GetType() != datapb.CompactionType_ClusterShuffleCompaction {
					continue
				}
				if collectionID > 0 && task.GetCollectionID() != collectionID {
					continue
				}
				switch task.GetState() {
				case datapb.CompactionTaskState_completed,
					datapb.CompactionTaskState_failed,
					datapb.CompactionTaskState_timeout,
					datapb.CompactionTaskState_cleaned:
					continue
				}
				visit(task.GetPlanID(), resolveShuffleTaskScope(task), task.GetRouteSnapshot(), task.GetTargetClusterGroupIds(), task.GetInputSegments())
			}
		}
	})
}

func NewCompactionInspector(mt meta.CompactionMeta,
	compactionTaskMeta *ctask.CompactionTaskMeta, indexMeta *index.IndexMeta, analyzeMeta *analyze.AnalyzeMeta, partitionStatsMeta *partitionstats.PartitionStatsMeta,
	compactionTargetMeta *targets.CompactionTargetMeta, partitionStatsCleaner partitionstats.PartitionStatsCleaner, allocator allocator.Allocator, handler meta.Handler, scheduler, analyzeScheduler task.GlobalScheduler, ievm index.IndexEngineVersionManager,
) *Inspector {
	capacity := paramtable.Get().DataCoordCfg.CompactionTaskQueueCapacity.GetAsInt()
	insp := &Inspector{
		queueTasks:              NewCompactionQueue(capacity, getPrioritizer()),
		meta:                    mt,
		compactionTaskMeta:      compactionTaskMeta,
		indexMeta:               indexMeta,
		analyzeMeta:             analyzeMeta,
		partitionStatsMeta:      partitionStatsMeta,
		compactionTargetMeta:    compactionTargetMeta,
		partitionStatsCleaner:   partitionStatsCleaner,
		allocator:               allocator,
		stopCh:                  make(chan struct{}),
		executingTasks:          make(map[int64]ctask.CompactionTask),
		executingTasksByChannel: make(map[string]map[int64]ctask.CompactionTask),
		activeSchedulePasses:    make(map[*schedulePass]struct{}),
		cleaningTasks:           make(map[int64]ctask.CompactionTask),
		handler:                 handler,
		scheduler:               scheduler,
		analyzeScheduler:        analyzeScheduler,
		ievm:                    ievm,
	}
	insp.bindClusterShuffleTaskSource()
	return insp
}

func (c *Inspector) checkSchedule() {
	err := c.checkCompaction()
	if err != nil {
		mlog.Info(context.TODO(), "fail to update compaction", mlog.Err(err))
	}
	c.cleanFailedTasks()
	c.schedule()
}

func (c *Inspector) schedule() []ctask.CompactionTask {
	selected := make([]ctask.CompactionTask, 0)

	// Sync before the empty-queue early return, so a configuration change made
	// while the queue happens to be empty is still adopted. The cost on an
	// empty queue is one lock acquisition and one string compare -- the
	// re-prioritize loop iterates zero times.
	c.queueTasks.SyncPrioritizer(getPrioritizerName())

	if c.queueTasks.Len() == 0 {
		return selected
	}

	stagedL0Excludes := c.segmentChangeL0Exclusions()
	if stagedL0Excludes.Len() > 0 {
		// Process deferred L0 tasks before popping schedulable work and keep
		// each deferred task in queueTasks until SaveCompactionTask succeeds.
		// This preserves queue capacity and query visibility while Save blocks,
		// and avoids drop-resurrection or full-queue task loss on Save failure.
		deferredL0Items := c.queueTasks.peekByChannels(stagedL0Excludes, func(t ctask.CompactionTask) bool {
			return t.GetTaskProto().GetType() == datapb.CompactionType_Level0DeleteCompaction
		})
		for _, item := range deferredL0Items {
			if !c.queueTasks.containsItem(item) {
				continue
			}
			t := item.value
			failed := proto.Clone(t.GetTaskProto()).(*datapb.CompactionTask)
			failed.State = datapb.CompactionTaskState_failed
			failed.FailReason = "L0 deferred while segment change publication is pending"
			if err := c.compactionTaskMeta.SaveCompactionTask(context.TODO(), failed); err != nil {
				continue
			}
			removed := c.queueTasks.removeItem(item)
			t.SetTask(failed)
			c.cleaningGuard.Lock()
			c.cleaningTasks[t.GetTaskID()] = t
			c.cleaningGuard.Unlock()
			if removed {
				metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()), t.GetTaskProto().GetType().String(), metrics.Pending).Dec()
			}
			metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()), t.GetTaskProto().GetType().String(), metrics.Done).Inc()
		}
	}

	if c.queueTasks.Len() == 0 {
		return selected
	}

	// Register this pass before popping from queueTasks so any concurrent
	// RemoveTasksByChannel that misses a popped candidate marks pass.dropped
	// before we commit it under executingGuard.Lock(), and query methods observe
	// popped candidates with zero visibility gap.
	pass := &schedulePass{}
	c.schedulePassMu.Lock()
	if c.activeSchedulePasses == nil {
		c.activeSchedulePasses = make(map[*schedulePass]struct{})
	}
	c.schedulePassSeq++
	c.activeSchedulePasses[pass] = struct{}{}
	c.schedulePassMu.Unlock()
	defer func() {
		c.schedulePassMu.Lock()
		delete(c.activeSchedulePasses, pass)
		c.schedulePassMu.Unlock()
	}()

	l0ChannelExcludes := typeutil.NewSet[string]()
	mixChannelExcludes := typeutil.NewSet[string]()
	clusterChannelExcludes := typeutil.NewSet[string]()
	mixLabelExcludes := typeutil.NewSet[string]()
	clusterLabelExcludes := typeutil.NewSet[string]()

	c.executingGuard.RLock()
	for _, t := range c.executingTasks {
		switch t.GetTaskProto().GetType() {
		case datapb.CompactionType_Level0DeleteCompaction, datapb.CompactionType_RestoreLevel0DeleteCompaction:
			l0ChannelExcludes.Insert(t.GetTaskProto().GetChannel())
		case datapb.CompactionType_MixCompaction, datapb.CompactionType_SortCompaction, datapb.CompactionType_BumpSchemaVersionCompaction:
			mixChannelExcludes.Insert(t.GetTaskProto().GetChannel())
			mixLabelExcludes.Insert(t.GetLabel())
		case datapb.CompactionType_ClusteringCompaction:
			clusterChannelExcludes.Insert(t.GetTaskProto().GetChannel())
			clusterLabelExcludes.Insert(t.GetLabel())
		case datapb.CompactionType_ClusterShuffleCompaction:
			clusterChannelExcludes.Insert(t.GetTaskProto().GetChannel())
		}
	}
	c.executingGuard.RUnlock()

	candidates := c.queueTasks.selectForSchedule(
		func(t ctask.CompactionTask) bool {
			ch := t.GetTaskProto().GetChannel()
			switch t.GetTaskProto().GetType() {
			case datapb.CompactionType_Level0DeleteCompaction, datapb.CompactionType_RestoreLevel0DeleteCompaction:
				if t.GetTaskProto().GetType() == datapb.CompactionType_Level0DeleteCompaction && stagedL0Excludes.Contain(ch) {
					return false
				}
				if mixChannelExcludes.Contain(ch) || clusterChannelExcludes.Contain(ch) {
					return false
				}
				l0ChannelExcludes.Insert(ch)
				return true
			case datapb.CompactionType_MixCompaction, datapb.CompactionType_SortCompaction, datapb.CompactionType_BumpSchemaVersionCompaction:
				// BumpSchemaVersionCompaction shares the same exclusion rules as Mix/Sort:
				// - Channel-level mutual exclusion with L0 (L0 may write delta logs to any segment on the channel)
				// - Label-level exclusion registered for Clustering awareness
				if l0ChannelExcludes.Contain(ch) {
					return false
				}
				mixChannelExcludes.Insert(ch)
				mixLabelExcludes.Insert(t.GetLabel())
				return true
			case datapb.CompactionType_ClusteringCompaction:
				if l0ChannelExcludes.Contain(ch) ||
					mixLabelExcludes.Contain(t.GetLabel()) ||
					clusterLabelExcludes.Contain(t.GetLabel()) {
					return false
				}
				clusterChannelExcludes.Insert(ch)
				clusterLabelExcludes.Insert(t.GetLabel())
				return true
			case datapb.CompactionType_ClusterShuffleCompaction:
				if l0ChannelExcludes.Contain(ch) {
					return false
				}
				clusterChannelExcludes.Insert(ch)
				return true
			default:
				return true
			}
		},
		func(popped []ctask.CompactionTask) {
			c.schedulePassMu.Lock()
			pass.tasks = popped
			c.schedulePassMu.Unlock()
		},
	)

	for i, t := range candidates {
		plan := t.GetTaskProto()
		c.executingGuard.Lock()
		c.schedulePassMu.Lock()
		_, isDropped := pass.dropped[plan.GetChannel()]
		if isDropped {
			pass.startIdx = i + 1
			c.schedulePassMu.Unlock()
			c.executingGuard.Unlock()
			metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", meta.NullNodeID), plan.GetType().String(), metrics.Pending).Dec()
			continue
		}
		c.schedulePassMu.Unlock()

		// A dropped restore may have been dequeued just before cancellation.
		if plan.GetType() == datapb.CompactionType_RestoreLevel0DeleteCompaction && c.LookupRestoreJob != nil {
			job := c.LookupRestoreJob(context.TODO(), plan.GetTriggerID())
			if job == nil || job.GetState() == datapb.CopySegmentJobState_CopySegmentJobFailed {
				c.schedulePassMu.Lock()
				pass.startIdx = i + 1
				c.schedulePassMu.Unlock()
				c.executingGuard.Unlock()
				metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprint(meta.NullNodeID), plan.GetType().String(), metrics.Pending).Dec()
				continue
			}
		}

		c.addExecutingTaskLocked(t)
		// Advance pass.startIdx while still holding executingGuard.Lock() so t is
		// already visible in executingTasks before leaving activeSchedulePasses.
		c.schedulePassMu.Lock()
		pass.startIdx = i + 1
		c.schedulePassMu.Unlock()
		c.scheduler.Enqueue(t)
		c.executingGuard.Unlock()

		selected = append(selected, t)
		mlog.Info(context.TODO(), "compaction task enqueued",
			mlog.Int64("planID", plan.GetPlanID()),
			mlog.String("type", plan.GetType().String()),
			mlog.String("channel", plan.GetChannel()),
			mlog.String("label", t.GetLabel()),
			mlog.Int64s("inputSegments", plan.GetInputSegments()),
		)
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", meta.NullNodeID), plan.GetType().String(), metrics.Pending).Dec()
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", plan.GetNodeID()), plan.GetType().String(), metrics.Executing).Inc()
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

// AbortRestoreCompactions also drains work already handed to the global
// scheduler. DropVirtualChannel may already have removed the local queue entry.
func (c *Inspector) AbortRestoreCompactions(ctx context.Context, jobID int64) error {
	c.queueTasks.RemoveAll(func(t ctask.CompactionTask) bool {
		plan := t.GetTaskProto()
		if plan.GetType() != datapb.CompactionType_RestoreLevel0DeleteCompaction || plan.GetTriggerID() != jobID {
			return false
		}
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprint(meta.NullNodeID), plan.GetType().String(), metrics.Pending).Dec()
		return true
	})
	for _, plan := range c.compactionTaskMeta.GetCompactionTasksByTriggerID(jobID) {
		if plan.GetType() != datapb.CompactionType_RestoreLevel0DeleteCompaction || ctask.IsCompactionTaskCleaned(plan) {
			continue
		}
		id := plan.GetPlanID()
		c.executingGuard.Lock()
		if task, ok := c.removeExecutingTaskLocked(id); ok {
			metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprint(task.GetTaskProto().GetNodeID()), plan.GetType().String(), metrics.Executing).Dec()
		}
		c.executingGuard.Unlock()
		c.scheduler.AbortAndRemoveTask(id)
		c.cleaningGuard.Lock()
		delete(c.cleaningTasks, id)
		c.cleaningGuard.Unlock()
		plan.State = datapb.CompactionTaskState_cleaned
		plan.TerminalState = datapb.CompactionTaskState_failed
		plan.FailReason = "restore target dropped"
		if err := c.compactionTaskMeta.SaveCompactionTask(ctx, plan); err != nil {
			return err
		}
		c.meta.SetSegmentsCompacting(ctx, plan.GetInputSegments(), false)
	}
	return nil
}

func (c *Inspector) addExecutingTaskLocked(t ctask.CompactionTask) {
	planID := t.GetTaskProto().GetPlanID()
	ch := t.GetTaskProto().GetChannel()
	if old, exists := c.executingTasks[planID]; exists {
		oldCh := old.GetTaskProto().GetChannel()
		if oldCh != ch {
			if byPlan, ok := c.executingTasksByChannel[oldCh]; ok {
				delete(byPlan, planID)
				if len(byPlan) == 0 {
					delete(c.executingTasksByChannel, oldCh)
				}
			}
		}
	}
	c.executingTasks[planID] = t
	if c.executingTasksByChannel == nil {
		c.executingTasksByChannel = make(map[string]map[int64]ctask.CompactionTask)
	}
	byPlan, ok := c.executingTasksByChannel[ch]
	if !ok {
		byPlan = make(map[int64]ctask.CompactionTask)
		c.executingTasksByChannel[ch] = byPlan
	}
	byPlan[planID] = t
}

func (c *Inspector) removeExecutingTaskLocked(planID int64) (ctask.CompactionTask, bool) {
	t, exists := c.executingTasks[planID]
	if !exists {
		return nil, false
	}
	delete(c.executingTasks, planID)
	ch := t.GetTaskProto().GetChannel()
	if byPlan, ok := c.executingTasksByChannel[ch]; ok {
		delete(byPlan, planID)
		if len(byPlan) == 0 {
			delete(c.executingTasksByChannel, ch)
		}
	}
	return t, true
}

func (c *Inspector) removeExecutingTasksByChannelLocked(channel string) []ctask.CompactionTask {
	byPlan, ok := c.executingTasksByChannel[channel]
	if !ok || len(byPlan) == 0 {
		return nil
	}
	delete(c.executingTasksByChannel, channel)
	removed := make([]ctask.CompactionTask, 0, len(byPlan))
	for planID, t := range byPlan {
		delete(c.executingTasks, planID)
		removed = append(removed, t)
	}
	return removed
}

func (c *Inspector) RemoveTasksByChannel(channel string) {
	var removedQueued []ctask.CompactionTask
	var removedClusterTasks []ctask.CompactionTask
	if c.queueTasks != nil {
		removedQueued = c.queueTasks.removeByChannel(channel)
		for _, t := range removedQueued {
			metrics.DataCoordCompactionTaskNum.WithLabelValues(
				fmt.Sprintf("%d", meta.NullNodeID),
				t.GetTaskProto().GetType().String(),
				metrics.Pending,
			).Dec()
			if t.GetTaskProto().GetType() == datapb.CompactionType_ClusterShuffleCompaction {
				removedClusterTasks = append(removedClusterTasks, t)
			}
		}
	}

	// Fence any in-flight schedule() pass that already popped a candidate for
	// channel before removeByChannel ran, so it does not re-insert the task
	// into executingTasks after we check executingTasksByChannel below.
	c.schedulePassMu.Lock()
	for pass := range c.activeSchedulePasses {
		if pass.dropped == nil {
			pass.dropped = make(map[string]struct{})
		}
		pass.dropped[channel] = struct{}{}
	}
	c.schedulePassMu.Unlock()

	var removedExecuting []ctask.CompactionTask
	c.executingGuard.RLock()
	needWriteLock := len(c.executingTasksByChannel[channel]) > 0
	c.executingGuard.RUnlock()
	if needWriteLock {
		c.executingGuard.Lock()
		removedExecuting = c.removeExecutingTasksByChannelLocked(channel)
		c.executingGuard.Unlock()
	}
	for _, t := range removedExecuting {
		metrics.DataCoordCompactionTaskNum.WithLabelValues(
			fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()),
			t.GetTaskProto().GetType().String(),
			metrics.Executing,
		).Dec()
		if t.GetTaskProto().GetType() == datapb.CompactionType_ClusterShuffleCompaction {
			if c.scheduler != nil {
				c.scheduler.AbortAndRemoveTask(t.GetTaskID())
			}
			removedClusterTasks = append(removedClusterTasks, t)
		}
	}
	for _, task := range removedClusterTasks {
		if !task.Clean() {
			c.cleaningGuard.Lock()
			c.cleaningTasks[task.GetTaskProto().GetPlanID()] = task
			c.cleaningGuard.Unlock()
		}
	}

	if len(removedQueued) > 0 || len(removedExecuting) > 0 {
		mlog.Info(context.TODO(), "compaction inspector removed tasks by channel",
			mlog.FieldVChannel(channel),
			mlog.Int("queuedRemoved", len(removedQueued)),
			mlog.Int("executingRemoved", len(removedExecuting)),
		)
	}
}

func (c *Inspector) submitTask(t ctask.CompactionTask) error {
	return c.submitTaskWithCap(t, false)
}

func (c *Inspector) submitTaskWithCap(t ctask.CompactionTask, bypassCapacity bool) error {
	var err error
	if bypassCapacity {
		err = c.queueTasks.EnqueueRequired(t)
	} else {
		err = c.queueTasks.Enqueue(t)
	}
	if err != nil {
		return err
	}
	metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", meta.NullNodeID), t.GetTaskProto().GetType().String(), metrics.Pending).Inc()
	return nil
}

// restoreTask used to restore Task from etcd
func (c *Inspector) restoreTask(t ctask.CompactionTask) {
	c.executingGuard.Lock()
	c.addExecutingTaskLocked(t)
	c.scheduler.Enqueue(t)
	c.executingGuard.Unlock()
	metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()), t.GetTaskProto().GetType().String(), metrics.Executing).Inc()
}

// getCompactionTask return compaction
func (c *Inspector) getCompactionTask(planID int64) ctask.CompactionTask {
	var t ctask.CompactionTask
	if c.queueTasks != nil {
		c.queueTasks.ForEach(func(task ctask.CompactionTask) {
			if task.GetTaskProto().GetPlanID() == planID {
				t = task
			}
		})
	}
	if t != nil {
		return t
	}
	for _, task := range c.collectInFlightScheduleTasks() {
		if task.GetTaskProto().GetPlanID() == planID {
			return task
		}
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
	// A truncate or snapshot may have started since the policy selected the inputs.
	// Single-segment sorts and schema rewrites can be prerequisites of earlier DDL.
	switch task.GetType() {
	case datapb.CompactionType_MixCompaction, datapb.CompactionType_Level0DeleteCompaction, datapb.CompactionType_ClusteringCompaction:
		if policy.HasPendingTruncateOrSnapshot(task.GetCollectionID()) {
			return merr.WrapErrCompactionPlanConflict("collection has a pending truncate or snapshot")
		}
	}
	if enqueuer, ok := inspector.(contextCompactionEnqueuer); ok {
		return enqueuer.EnqueueCompactionWithContext(ctx, task)
	}
	return inspector.EnqueueCompaction(task)
}

func (c *Inspector) EnqueueCompaction(task *datapb.CompactionTask) error {
	return c.EnqueueCompactionWithContext(context.Background(), task)
}

func (c *Inspector) EnqueueCompactionWithContext(ctx context.Context, task *datapb.CompactionTask) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	log := mlog.With(mlog.Int64("planID", task.GetPlanID()), mlog.Int64("triggerID", task.GetTriggerID()), mlog.FieldCollectionID(task.GetCollectionID()), mlog.String("type", task.GetType().String()))

	t, err := c.admitCompactionTask(ctx, task)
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
		c.meta.SetSegmentsCompacting(context.Background(), t.GetTaskProto().GetInputSegments(), false)
		log.Warn(ctx, "Failed to enqueue compaction task, unable to allocate task create timestamp", mlog.Err(err))
		return err
	}
	startTime := tsoutil.PhysicalTime(taskCreateTS).Unix()
	t.SetTask(t.ShadowClone(ctask.SetStartTime(startTime), ctask.SetCreateTs(taskCreateTS)))
	if err := ctx.Err(); err != nil {
		c.meta.SetSegmentsCompacting(context.Background(), t.GetTaskProto().GetInputSegments(), false)
		return err
	}
	err = c.compactionTaskMeta.SaveCompactionTask(ctx, t.GetTaskProto())
	if err != nil {
		if ctx.Err() != nil {
			if dropErr := c.compactionTaskMeta.DropCompactionTask(context.Background(), t.GetTaskProto()); dropErr != nil {
				log.Warn(ctx, "failed to drop compaction task meta after canceled save", mlog.Err(dropErr))
			}
		}
		c.meta.SetSegmentsCompacting(context.Background(), t.GetTaskProto().GetInputSegments(), false)
		log.Warn(ctx, "Failed to enqueue compaction task, unable to save task meta", mlog.Err(err))
		return err
	}
	// Dekker post-save fence: verify DataView's active ClusterSnapshotRef did not advance while
	// saving the task so Refresh's PullClusterScopeInflight never misses this task's MinInflightVersion.
	if t.GetTaskProto().GetType() == datapb.CompactionType_ClusterShuffleCompaction {
		if fenceErr := c.validateClusterShuffleRouteSnapshot(ctx, t.GetTaskProto()); fenceErr != nil {
			if dropErr := c.compactionTaskMeta.DropCompactionTask(context.Background(), t.GetTaskProto()); dropErr != nil {
				log.Warn(ctx, "failed to drop stale cluster shuffle task meta", mlog.Err(dropErr))
				c.cleaningGuard.Lock()
				c.cleaningTasks[t.GetTaskProto().GetPlanID()] = t
				c.cleaningGuard.Unlock()
			}
			c.compactionTaskMeta.RemoveTaskStats(t.GetTaskProto().GetPlanID())
			c.meta.SetSegmentsCompacting(context.Background(), t.GetTaskProto().GetInputSegments(), false)
			return fenceErr
		}
	}

	bypassCap := c.isRequiredGroupSortTask(t.GetTaskProto())
	if err = c.submitTaskWithCap(t, bypassCap); err != nil {
		log.Warn(ctx, "submit compaction task failed", mlog.Err(err))
		if dropErr := c.compactionTaskMeta.DropCompactionTask(context.Background(), t.GetTaskProto()); dropErr != nil {
			log.Warn(ctx, "failed to drop compaction task meta after submit failure", mlog.Err(dropErr))
			c.cleaningGuard.Lock()
			c.cleaningTasks[t.GetTaskProto().GetPlanID()] = t
			c.cleaningGuard.Unlock()
		}
		c.compactionTaskMeta.RemoveTaskStats(t.GetTaskProto().GetPlanID())
		c.meta.SetSegmentsCompacting(context.Background(), t.GetTaskProto().GetInputSegments(), false)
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
	case datapb.CompactionType_ClusterShuffleCompaction:
		task = ctask.NewClusterShuffleTask(t, c.allocator, c.meta, c.compactionTaskMeta, c.handler, c.ievm)
	case datapb.CompactionType_BumpSchemaVersionCompaction:
		task = ctask.NewBumpSchemaVersionTask(t, c.allocator, c.meta, c.compactionTaskMeta, c.ievm)
	default:
		return nil, merr.WrapErrIllegalCompactionPlan("illegal compaction type")
	}
	return task, nil
}

// admitCompactionTask accepts new work. Existing durable output belongs to the
// recovery path and must never be re-stamped or have its reservations rolled back
// by EnqueueCompaction's new-task failure handling.
func (c *Inspector) admitCompactionTask(ctx context.Context, t *datapb.CompactionTask) (ctask.CompactionTask, error) {
	// A visible sort changes the segment ID and clears CommitTimestamp.
	// Recheck at admission in case a snapshot started after policy selection.
	if t.GetType() == datapb.CompactionType_SortCompaction && policy.HasPendingSnapshot(t.GetCollectionID()) {
		for _, seg := range c.meta.GetSegmentInfos(t.GetInputSegments()) {
			if !seg.GetIsInvisible() && !seg.GetIsImporting() {
				return nil, merr.WrapErrCompactionPlanConflict("collection has a pending snapshot")
			}
		}
	}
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
		return nil, merr.WrapErrServiceUnavailableMsg("L0 compaction is deferred while segment change publication is pending")
	}
	if t.GetType() == datapb.CompactionType_ClusterShuffleCompaction {
		if err := c.validateClusterShuffleRouteSnapshot(ctx, t); err != nil {
			return nil, err
		}
	}
	if err := c.claimCompactionInputs(t); err != nil {
		return nil, err
	}
	return task, nil
}

func (c *Inspector) validateClusterShuffleRouteSnapshot(ctx context.Context, t *datapb.CompactionTask) error {
	scope := resolveShuffleTaskScope(t)
	routeRef := t.GetRouteSnapshot()
	if scope == nil || routeRef == nil || routeRef.GetVersion() <= 0 {
		return merr.WrapErrIllegalCompactionPlan("cluster shuffle task requires valid route snapshot")
	}
	fullMeta, ok := c.meta.(*meta.Meta)
	if !ok || fullMeta == nil || fullMeta.DataViewManager == nil {
		return nil
	}
	lease, err := fullMeta.DataViewManager.Latest(ctx, t.GetCollectionID())
	if err != nil {
		return err
	}
	if lease == nil {
		return merr.WrapErrCompactionPlanConflict("collection DataView unavailable during cluster shuffle admission")
	}
	activeRef := dataview.FindPartitionClusterSnapshotRef(fullMeta.CompactionStorageRoot(), lease.DataView(), scope)
	lease.Deref()
	if !proto.Equal(activeRef, routeRef) {
		return merr.WrapErrCompactionPlanConflict("cluster route snapshot changed before shuffle admission")
	}
	return nil
}

func resolveShuffleTaskScope(t *datapb.CompactionTask) *clusteringpb.ClusterScope {
	if rs := t.GetRouteSnapshot(); rs != nil && rs.GetScope() != nil {
		return proto.Clone(rs.GetScope()).(*clusteringpb.ClusterScope)
	}
	if t.GetClusteringKeyField() == nil || t.GetCollectionID() <= 0 || t.GetPartitionID() <= 0 || t.GetChannel() == "" {
		return nil
	}
	return &clusteringpb.ClusterScope{
		CollectionId: t.GetCollectionID(),
		PartitionId:  t.GetPartitionID(),
		Channel:      t.GetChannel(),
		FieldId:      t.GetClusteringKeyField().GetFieldID(),
	}
}

func (c *Inspector) isRequiredGroupSortTask(t *datapb.CompactionTask) bool {
	if t.GetType() != datapb.CompactionType_SortCompaction || len(t.GetInputSegments()) != 1 {
		return false
	}
	g := c.meta.GetSegmentChangeGroupBySegmentID(c.meta.CompactionContext(), t.GetInputSegments()[0])
	return g != nil && !g.IsTerminal()
}

// claimCompactionInputs validates input/snapshot state and atomically reserves
// inputs. Both new tasks and recovered tasks without durable outputs need this.
func (c *Inspector) claimCompactionInputs(t *datapb.CompactionTask) error {
	if err := c.meta.ValidateSegmentStateBeforeCompleteCompactionMutation(t); err != nil {
		return err
	}
	if c.meta.ReserveGroupSort(t) {
		return nil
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
		if _, ok := c.removeExecutingTaskLocked(t.GetTaskProto().GetPlanID()); !ok {
			continue
		}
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
	}
	c.cleaningGuard.Unlock()
}

// isFull returns true if the queue reaches its capacity, or pending and running
// tasks reach dataCoord.compaction.maxTaskNum. Automatic compaction checks it
// before planning and before each submission, so maxTaskNum is a soft cap.
func (c *Inspector) isFull() bool {
	maxTaskNum := Params.DataCoordCfg.CompactionMaxTaskNum.GetAsInt()
	if maxTaskNum <= 0 {
		return c.queueTasks.Len() >= c.queueTasks.capacity
	}

	// O(1), zero-allocation seqlock fast path: if no schedulePass was active
	// or started between reading queue length and executing length, no task
	// moved between queueTasks and executingTasks during the check.
	c.schedulePassMu.Lock()
	seq1 := c.schedulePassSeq
	active1 := len(c.activeSchedulePasses)
	c.schedulePassMu.Unlock()

	qLen := c.queueTasks.Len()
	if qLen >= c.queueTasks.capacity || qLen >= maxTaskNum {
		return true
	}

	c.executingGuard.RLock()
	execLen := len(c.executingTasks)
	c.executingGuard.RUnlock()
	if execLen >= maxTaskNum {
		return true
	}

	c.schedulePassMu.Lock()
	seq2 := c.schedulePassSeq
	active2 := len(c.activeSchedulePasses)
	c.schedulePassMu.Unlock()
	if active1 == 0 && active2 == 0 && seq1 == seq2 {
		return qLen+execLen >= maxTaskNum
	}

	// Slow path (only while a schedulePass is active or overlapped): scan in
	// forward pipeline order (queueTasks -> activeSchedulePasses -> executingTasks)
	// with identity deduplication and early exit once maxTaskNum is reached.
	return c.isFullSlow(maxTaskNum)
}

func (c *Inspector) isFullSlow(maxTaskNum int) bool {
	seen := make(map[taskIdentity]struct{})
	c.queueTasks.forEachUntil(func(task ctask.CompactionTask) bool {
		seen[compactionTaskIdentity(task)] = struct{}{}
		return len(seen) < maxTaskNum
	})
	if len(seen) >= maxTaskNum {
		return true
	}
	for _, t := range c.collectInFlightScheduleTasks() {
		seen[compactionTaskIdentity(t)] = struct{}{}
		if len(seen) >= maxTaskNum {
			return true
		}
	}
	c.executingGuard.RLock()
	for _, t := range c.executingTasks {
		seen[compactionTaskIdentity(t)] = struct{}{}
		if len(seen) >= maxTaskNum {
			c.executingGuard.RUnlock()
			return true
		}
	}
	c.executingGuard.RUnlock()
	return false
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
	isMatch := func(task ctask.CompactionTask) bool {
		for _, f := range filters {
			if !f(task) {
				return false
			}
		}
		return true
	}
	seen := make(map[taskIdentity]struct{})
	if c.queueTasks != nil {
		c.queueTasks.ForEach(func(task ctask.CompactionTask) {
			if isMatch(task) {
				seen[compactionTaskIdentity(task)] = struct{}{}
			}
		})
	}
	for _, t := range c.collectInFlightScheduleTasks() {
		if isMatch(t) {
			seen[compactionTaskIdentity(t)] = struct{}{}
		}
	}
	c.executingGuard.RLock()
	for _, t := range c.executingTasks {
		if isMatch(t) {
			seen[compactionTaskIdentity(t)] = struct{}{}
		}
	}
	c.executingGuard.RUnlock()
	return len(seen)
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
