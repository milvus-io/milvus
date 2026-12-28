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
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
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
	dropped map[string]struct{}
}

type admitPass struct {
	dropped bool
}

type cleaningEntry struct {
	task             ctask.CompactionTask
	ownsSegmentLocks bool
}

type canceledEntry struct {
	task             ctask.CompactionTask
	ownsSegmentLocks bool
}

type Inspector struct {
	LookupRestoreJob func(context.Context, int64) *datapb.CopySegmentJob
	queueTasks       *CompactionQueue

	executingGuard            lock.RWMutex
	executingTasks            map[int64]ctask.CompactionTask // planID -> task
	executingTasksByChannel   map[string]map[int64]struct{}  // channel -> set of planIDs
	executingTaskMetricNodeID map[int64]int64                // planID -> nodeID recorded in Executing gauge
	// processKeyLock serializes checkCompaction()'s Process() per planID so
	// executingGuard.RLock() is never held across slow Process() I/O, while
	// checkCanceledTasks() can non-blockingly verify Process() exited before Clean().
	processKeyLock *lock.KeyLock[int64]

	// schedulePassMu guards activeSchedulePasses and activeAdmitPasses with ~ns hold time only.
	// Lock order when nested:
	//   queueTasks.lock -> schedulePassMu
	//   executingGuard  -> schedulePassMu
	schedulePassMu       lock.Mutex
	activeSchedulePasses map[*schedulePass]struct{}
	activeAdmitPasses    map[string]map[*admitPass]struct{}

	cleaningGuard lock.RWMutex
	// canceledTasks tracks dispatched/in-flight canceled tasks that remain owned
	// by globalTaskScheduler (and analyzeScheduler for Clustering) until the
	// worker finishes and DropTaskOnWorker cleans up the worker entry.
	canceledTasks map[int64]*canceledEntry // planID -> canceled task awaiting scheduler exit
	cleaningTasks map[int64]*cleaningEntry // planID -> task ready for Clean() -> State=cleaned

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
		queueTasks:                NewCompactionQueue(capacity, getPrioritizer()),
		meta:                      mt,
		compactionTaskMeta:        compactionTaskMeta,
		indexMeta:                 indexMeta,
		analyzeMeta:               analyzeMeta,
		partitionStatsMeta:        partitionStatsMeta,
		compactionTargetMeta:      compactionTargetMeta,
		partitionStatsCleaner:     partitionStatsCleaner,
		allocator:                 allocator,
		stopCh:                    make(chan struct{}),
		executingTasks:            make(map[int64]ctask.CompactionTask),
		executingTasksByChannel:   make(map[string]map[int64]struct{}),
		executingTaskMetricNodeID: make(map[int64]int64),
		processKeyLock:            lock.NewKeyLock[int64](),
		activeSchedulePasses:      make(map[*schedulePass]struct{}),
		activeAdmitPasses:         make(map[string]map[*admitPass]struct{}),
		canceledTasks:             make(map[int64]*canceledEntry),
		cleaningTasks:             make(map[int64]*cleaningEntry),
		handler:                   handler,
		scheduler:                 scheduler,
		analyzeScheduler:          analyzeScheduler,
		ievm:                      ievm,
	}
}

func (c *Inspector) checkSchedule() {
	err := c.checkCompaction()
	if err != nil {
		mlog.Info(context.TODO(), "fail to update compaction", mlog.Err(err))
	}
	c.checkCanceledTasks()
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

	// Register this scheduling pass BEFORE selectForSchedule so any concurrent
	// RemoveTasksByChannel that misses a popped candidate in queueTasks will
	// either mark pass.dropped before we detach under executingGuard.Lock(), or
	// observe the committed task in executingTasks after executingGuard.Unlock().
	pass := &schedulePass{}
	c.schedulePassMu.Lock()
	if c.activeSchedulePasses == nil {
		c.activeSchedulePasses = make(map[*schedulePass]struct{})
	}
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
	stagedL0Excludes := c.segmentChangeL0Exclusions()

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
		}
	}
	c.executingGuard.RUnlock()

	candidates, deferredL0Items := c.queueTasks.selectForSchedule(func(t ctask.CompactionTask) scheduleDecision {
		ch := t.GetTaskProto().GetChannel()
		switch t.GetTaskProto().GetType() {
		case datapb.CompactionType_Level0DeleteCompaction, datapb.CompactionType_RestoreLevel0DeleteCompaction:
			if t.GetTaskProto().GetType() == datapb.CompactionType_Level0DeleteCompaction && stagedL0Excludes.Contain(ch) {
				// Never-dispatched L0 work can be replanned after publication.
				// Handle etcd persistence outside queueTasks.lock below.
				return scheduleDeferL0
			}
			if mixChannelExcludes.Contain(ch) || clusterChannelExcludes.Contain(ch) {
				return scheduleKeep
			}
			l0ChannelExcludes.Insert(ch)
			return scheduleSelect
		case datapb.CompactionType_MixCompaction, datapb.CompactionType_SortCompaction, datapb.CompactionType_BumpSchemaVersionCompaction:
			// BumpSchemaVersionCompaction shares the same exclusion rules as Mix/Sort:
			// - Channel-level mutual exclusion with L0 (L0 may write delta logs to any segment on the channel)
			// - Label-level exclusion registered for Clustering awareness
			if l0ChannelExcludes.Contain(ch) {
				return scheduleKeep
			}
			mixChannelExcludes.Insert(ch)
			mixLabelExcludes.Insert(t.GetLabel())
			return scheduleSelect
		case datapb.CompactionType_ClusteringCompaction:
			if l0ChannelExcludes.Contain(ch) ||
				mixLabelExcludes.Contain(t.GetLabel()) ||
				clusterLabelExcludes.Contain(t.GetLabel()) {
				return scheduleKeep
			}
			clusterChannelExcludes.Insert(ch)
			clusterLabelExcludes.Insert(t.GetLabel())
			return scheduleSelect
		default:
			return scheduleSelect
		}
	})

	var canceledDuringHandoff []ctask.CompactionTask
	if len(candidates) > 0 {
		c.executingGuard.Lock()
		c.schedulePassMu.Lock()
		dropped := make(map[string]struct{}, len(pass.dropped))
		for ch := range pass.dropped {
			dropped[ch] = struct{}{}
		}
		c.schedulePassMu.Unlock()

		for _, t := range candidates {
			plan := t.GetTaskProto()
			if _, isDropped := dropped[plan.GetChannel()]; isDropped {
				canceledDuringHandoff = append(canceledDuringHandoff, t)
				continue
			}
			// A restore may have been dropped after this task left the queue.
			if plan.GetType() == datapb.CompactionType_RestoreLevel0DeleteCompaction && c.LookupRestoreJob != nil {
				job := c.LookupRestoreJob(context.TODO(), plan.GetTriggerID())
				if job == nil || job.GetState() == datapb.CopySegmentJobState_CopySegmentJobFailed {
					metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprint(meta.NullNodeID), plan.GetType().String(), metrics.Pending).Dec()
					continue
				}
			}
			c.addExecutingTaskLocked(t)
			c.scheduler.Enqueue(t)
			selected = append(selected, t)
		}
		c.executingGuard.Unlock()

		for _, t := range selected {
			mlog.Info(context.TODO(), "compaction task enqueued",
				mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
				mlog.String("type", t.GetTaskProto().GetType().String()),
				mlog.String("channel", t.GetTaskProto().GetChannel()),
				mlog.String("label", t.GetLabel()),
				mlog.Int64s("inputSegments", t.GetTaskProto().GetInputSegments()),
			)
			metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", meta.NullNodeID), t.GetTaskProto().GetType().String(), metrics.Pending).Dec()
		}
		if len(canceledDuringHandoff) > 0 {
			for _, t := range canceledDuringHandoff {
				metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", meta.NullNodeID), t.GetTaskProto().GetType().String(), metrics.Pending).Dec()
				metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()), t.GetTaskProto().GetType().String(), metrics.Done).Inc()
			}
			c.enqueueQueuedClean(canceledDuringHandoff)
			mlog.Info(context.TODO(), "compaction inspector canceled tasks during schedule handoff",
				mlog.Int("canceledCount", len(canceledDuringHandoff)),
			)
		}
	}

	// Process staged L0 deferrals while pass remains registered in
	// activeSchedulePasses so any concurrent RemoveTasksByChannel during
	// removeItem / SaveCompactionTask sets pass.dropped[ch].
	isPassDropped := func(ch string) bool {
		c.schedulePassMu.Lock()
		_, dropped := pass.dropped[ch]
		c.schedulePassMu.Unlock()
		return dropped
	}
	for _, item := range deferredL0Items {
		if !c.queueTasks.removeItem(item) {
			continue
		}
		t := item.value
		ch := t.GetTaskProto().GetChannel()
		if isPassDropped(ch) {
			metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", meta.NullNodeID), t.GetTaskProto().GetType().String(), metrics.Pending).Dec()
			metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()), t.GetTaskProto().GetType().String(), metrics.Done).Inc()
			c.enqueueQueuedClean([]ctask.CompactionTask{t})
			continue
		}
		failed := t.ShadowClone(ctask.SetState(datapb.CompactionTaskState_failed))
		failed.FailReason = "L0 deferred while segment change publication is pending"
		if failed.GetEndTime() == 0 {
			failed.EndTime = time.Now().Unix()
		}
		if err := c.compactionTaskMeta.SaveCompactionTask(context.TODO(), failed); err != nil {
			// Put back without enforcing queue capacity so transient save failures
			// never drop admitted tasks, segment locks, or Pending gauge entries.
			// Check pass.dropped atomically inside queueTasks.lock so a concurrent
			// RemoveTasksByChannel can never race and resurrect a dropped L0 task.
			if !c.queueTasks.requeueDeferredWithFence(t, func() bool { return isPassDropped(ch) }) {
				metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", meta.NullNodeID), t.GetTaskProto().GetType().String(), metrics.Pending).Dec()
				metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()), t.GetTaskProto().GetType().String(), metrics.Done).Inc()
				c.enqueueQueuedClean([]ctask.CompactionTask{t})
				continue
			}
			mlog.Warn(context.TODO(), "re-enqueued deferred L0 task after meta save failure",
				mlog.Int64("planID", t.GetTaskProto().GetPlanID()), mlog.Err(err))
			continue
		}
		t.SetTask(failed)
		c.cleaningGuard.Lock()
		if c.cleaningTasks == nil {
			c.cleaningTasks = make(map[int64]*cleaningEntry)
		}
		c.cleaningTasks[t.GetTaskID()] = &cleaningEntry{task: t, ownsSegmentLocks: true}
		c.cleaningGuard.Unlock()
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", meta.NullNodeID), t.GetTaskProto().GetType().String(), metrics.Pending).Dec()
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()), t.GetTaskProto().GetType().String(), metrics.Done).Inc()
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
	remover, confirmsWorkerDrop := c.scheduler.(task.PendingTaskRemover)
	waitingForCleanup := false
	for _, plan := range c.compactionTaskMeta.GetCompactionTasksByTriggerID(jobID) {
		if plan.GetType() != datapb.CompactionType_RestoreLevel0DeleteCompaction || ctask.IsCompactionTaskCleaned(plan) {
			continue
		}
		id := plan.GetPlanID()
		c.executingGuard.Lock()
		c.removeExecutingTaskLocked(id)
		c.executingGuard.Unlock()
		if confirmsWorkerDrop {
			if remover.HasTask(id) {
				remover.CancelTask(id)
				if !remover.TryRemovePendingTask(id) {
					waitingForCleanup = true
					continue
				}
			}
			// Channel removal already owns cleanup. It releases the segment
			// locks only after the scheduler confirms worker Drop.
			c.cleaningGuard.RLock()
			_, canceled := c.canceledTasks[id]
			_, cleaning := c.cleaningTasks[id]
			c.cleaningGuard.RUnlock()
			if canceled || cleaning {
				waitingForCleanup = true
				continue
			}
		} else {
			c.scheduler.AbortAndRemoveTask(id)
			c.cleaningGuard.Lock()
			delete(c.cleaningTasks, id)
			c.cleaningGuard.Unlock()
		}
		plan.State = datapb.CompactionTaskState_cleaned
		plan.TerminalState = datapb.CompactionTaskState_failed
		plan.FailReason = "restore target dropped"
		if err := c.compactionTaskMeta.SaveCompactionTask(ctx, plan); err != nil {
			return err
		}
		c.meta.SetSegmentsCompacting(ctx, plan.GetInputSegments(), false)
	}
	if waitingForCleanup {
		return merr.WrapErrServiceUnavailableMsg("waiting for restore compaction cleanup for job %d", jobID)
	}
	return nil
}

func (c *Inspector) addExecutingTaskLocked(t ctask.CompactionTask) {
	taskProto := t.GetTaskProto()
	planID := taskProto.GetPlanID()
	ch := taskProto.GetChannel()
	nodeID := taskProto.GetNodeID()
	if old, exists := c.executingTasks[planID]; exists {
		oldCh := old.GetTaskProto().GetChannel()
		if oldCh != ch {
			if ids, ok := c.executingTasksByChannel[oldCh]; ok {
				delete(ids, planID)
				if len(ids) == 0 {
					delete(c.executingTasksByChannel, oldCh)
				}
			}
		}
		oldNodeID := c.executingTaskMetricNodeID[planID]
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", oldNodeID), old.GetTaskProto().GetType().String(), metrics.Executing).Dec()
	}
	c.executingTasks[planID] = t
	c.executingTaskMetricNodeID[planID] = nodeID
	ids, ok := c.executingTasksByChannel[ch]
	if !ok {
		ids = make(map[int64]struct{})
		c.executingTasksByChannel[ch] = ids
	}
	ids[planID] = struct{}{}
	metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", nodeID), taskProto.GetType().String(), metrics.Executing).Inc()
}

func (c *Inspector) removeExecutingTaskLocked(planID int64) (ctask.CompactionTask, bool) {
	t, exists := c.executingTasks[planID]
	if !exists {
		return nil, false
	}
	delete(c.executingTasks, planID)
	metricNodeID := c.executingTaskMetricNodeID[planID]
	delete(c.executingTaskMetricNodeID, planID)
	ch := t.GetTaskProto().GetChannel()
	if ids, ok := c.executingTasksByChannel[ch]; ok {
		delete(ids, planID)
		if len(ids) == 0 {
			delete(c.executingTasksByChannel, ch)
		}
	}
	metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", metricNodeID), t.GetTaskProto().GetType().String(), metrics.Executing).Dec()
	return t, true
}

func (c *Inspector) removeExecutingTasksByChannelLocked(channel string) []ctask.CompactionTask {
	ids, ok := c.executingTasksByChannel[channel]
	if !ok || len(ids) == 0 {
		return nil
	}
	delete(c.executingTasksByChannel, channel)
	removed := make([]ctask.CompactionTask, 0, len(ids))
	for planID := range ids {
		if t, exists := c.executingTasks[planID]; exists {
			delete(c.executingTasks, planID)
			metricNodeID := c.executingTaskMetricNodeID[planID]
			delete(c.executingTaskMetricNodeID, planID)
			metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", metricNodeID), t.GetTaskProto().GetType().String(), metrics.Executing).Dec()
			removed = append(removed, t)
		}
	}
	return removed
}

func (c *Inspector) registerAdmitPass(channel string, pass *admitPass) {
	c.schedulePassMu.Lock()
	if c.activeAdmitPasses == nil {
		c.activeAdmitPasses = make(map[string]map[*admitPass]struct{})
	}
	passes, ok := c.activeAdmitPasses[channel]
	if !ok {
		passes = make(map[*admitPass]struct{})
		c.activeAdmitPasses[channel] = passes
	}
	passes[pass] = struct{}{}
	c.schedulePassMu.Unlock()
}

func (c *Inspector) unregisterAdmitPass(channel string, pass *admitPass) {
	c.schedulePassMu.Lock()
	if passes, ok := c.activeAdmitPasses[channel]; ok {
		delete(passes, pass)
		if len(passes) == 0 {
			delete(c.activeAdmitPasses, channel)
		}
	}
	c.schedulePassMu.Unlock()
}

func (c *Inspector) isClusteringPublished(taskProto *datapb.CompactionTask) bool {
	if taskProto == nil || taskProto.GetType() != datapb.CompactionType_ClusteringCompaction {
		return false
	}
	if taskProto.GetState() == datapb.CompactionTaskState_completed ||
		taskProto.GetTerminalState() == datapb.CompactionTaskState_completed {
		return true
	}
	if c.meta != nil {
		if g := c.meta.GetProducerChangeGroup(model.SegmentChangeSourceClustering, taskProto.GetPlanID(), taskProto.GetChannel()); g != nil && g.State == model.SegmentChangeStateCommitted {
			return true
		}
	}
	if c.partitionStatsMeta != nil {
		collID := taskProto.GetCollectionID()
		partID := taskProto.GetPartitionID()
		ch := taskProto.GetChannel()
		planID := taskProto.GetPlanID()
		if c.partitionStatsMeta.GetPartitionStats(collID, partID, ch, planID) != nil ||
			c.partitionStatsMeta.GetCurrentPartitionStatsVersion(collID, partID, ch) == planID {
			return true
		}
	}
	return false
}

// resolveTerminalStateOnCancel normalizes a detached/exited task to a terminal
// state before entering cleaningTasks without ever downgrading already
// completed or committed outputs to failed.
func (c *Inspector) resolveTerminalStateOnCancel(t ctask.CompactionTask) bool {
	taskProto := t.GetTaskProto()
	state := taskProto.GetState()
	if state == datapb.CompactionTaskState_cleaned || state == datapb.CompactionTaskState_unknown {
		return false
	}

	nowUnix := time.Now().Unix()
	if taskProto.GetType() == datapb.CompactionType_ClusteringCompaction && c.isClusteringPublished(taskProto) {
		if state != datapb.CompactionTaskState_completed ||
			taskProto.GetTerminalState() != datapb.CompactionTaskState_completed ||
			taskProto.GetFailReason() != "" {
			fixed := t.ShadowClone(ctask.PromotePublishedCompleted())
			if fixed.GetEndTime() == 0 {
				fixed.EndTime = nowUnix
			}
			t.SetTask(fixed)
		}
		return true
	}

	// Preserve already-committed outputs in committed/materialized change groups
	// (even if the task previously recorded failed/timeout/meta_saved).
	if taskProto.GetType() != datapb.CompactionType_ClusteringCompaction {
		var hasGroup bool
		if c.meta != nil {
			if group, err := c.meta.GetCompactionChangeGroup(taskProto); err == nil && group != nil {
				hasGroup = true
				if group.State == model.SegmentChangeStateCommitted {
					fixed := t.ShadowClone(ctask.PromotePublishedCompleted())
					if fixed.GetEndTime() == 0 {
						fixed.EndTime = nowUnix
					}
					t.SetTask(fixed)
					return true
				}
				if group.State != model.SegmentChangeStateFailed &&
					group.State != model.SegmentChangeStateAborted {
					if _, materialized := group.SortJobs[taskProto.GetPlanID()]; materialized {
						fixed := t.ShadowClone(ctask.PromotePublishedCompleted())
						if fixed.GetEndTime() == 0 {
							fixed.EndTime = nowUnix
						}
						t.SetTask(fixed)
						return true
					}
				}
			}
		}
		if !hasGroup && state == datapb.CompactionTaskState_meta_saved {
			fixed := t.ShadowClone(ctask.PromotePublishedCompleted())
			if fixed.GetEndTime() == 0 {
				fixed.EndTime = nowUnix
			}
			t.SetTask(fixed)
			return true
		}
	}

	switch state {
	case datapb.CompactionTaskState_completed:
		if taskProto.GetTerminalState() != datapb.CompactionTaskState_completed ||
			taskProto.GetFailReason() != "" {
			fixed := t.ShadowClone(ctask.PromotePublishedCompleted())
			if fixed.GetEndTime() == 0 {
				fixed.EndTime = nowUnix
			}
			t.SetTask(fixed)
		}
		return true
	case datapb.CompactionTaskState_failed:
		if ctask.IsInternalFailReasonMarker(taskProto.GetFailReason()) {
			fixed := t.ShadowClone(ctask.PromoteCanceledFailed(ctask.CanceledChannelDropReason))
			if fixed.GetEndTime() == 0 {
				fixed.EndTime = nowUnix
			}
			t.SetTask(fixed)
		}
		return true
	case datapb.CompactionTaskState_timeout:
		if cancelable, ok := t.(task.Cancelable); ok && cancelable.IsCanceled() {
			fixed := t.ShadowClone(ctask.PromoteCanceledFailed(ctask.CanceledChannelDropReason))
			if fixed.GetEndTime() == 0 {
				fixed.EndTime = nowUnix
			}
			t.SetTask(fixed)
		}
		return true
	}

	canceled := t.ShadowClone(ctask.PromoteCanceledFailed(ctask.CanceledChannelDropReason))
	if canceled.GetEndTime() == 0 {
		canceled.EndTime = nowUnix
	}
	t.SetTask(canceled)
	return true
}

// enqueueQueuedClean routes never-dispatched tasks (removed from queueTasks or
// fenced during admission/schedule handoff) straight into cleaningTasks in pure
// memory without touching meta or partitionStatsMeta locks. If a Clustering
// task still has an AnalyzeTask tracked in analyzeScheduler (e.g. a recovered
// terminal AnalyzeTask awaiting EnqueuePendingDrop), route it through
// canceledTasks so Clean() never runs before AnalyzeTask exits analyzeScheduler.
func (c *Inspector) enqueueQueuedClean(tasks []ctask.CompactionTask) {
	if len(tasks) == 0 {
		return
	}
	nowUnix := time.Now().Unix()
	entries := make([]*cleaningEntry, 0, len(tasks))
	var trackedCanceled []ctask.CompactionTask
	for _, t := range tasks {
		taskProto := t.GetTaskProto()
		state := taskProto.GetState()
		if state == datapb.CompactionTaskState_cleaned || state == datapb.CompactionTaskState_unknown {
			continue
		}
		if taskProto.GetType() == datapb.CompactionType_ClusteringCompaction {
			if analyzeID := taskProto.GetAnalyzeTaskID(); analyzeID > 0 && c.analyzeScheduler != nil {
				if remover, ok := c.analyzeScheduler.(task.PendingTaskRemover); ok {
					remover.CancelTask(analyzeID)
					_ = remover.TryRemovePendingTask(analyzeID)
					if remover.HasTask(analyzeID) {
						if cancelable, ok := t.(task.Cancelable); ok {
							cancelable.Cancel()
						}
						trackedCanceled = append(trackedCanceled, t)
						continue
					}
				}
			}
		}
		switch state {
		case datapb.CompactionTaskState_completed,
			datapb.CompactionTaskState_failed,
			datapb.CompactionTaskState_timeout:
		default:
			canceled := t.ShadowClone(ctask.PromoteCanceledFailed(ctask.CanceledChannelDropReason))
			if canceled.GetEndTime() == 0 {
				canceled.EndTime = nowUnix
			}
			t.SetTask(canceled)
		}
		entries = append(entries, &cleaningEntry{task: t, ownsSegmentLocks: true})
	}
	if len(trackedCanceled) > 0 {
		c.enqueueTrackedCanceled(trackedCanceled, true)
	}
	if len(entries) == 0 {
		return
	}
	c.cleaningGuard.Lock()
	if c.cleaningTasks == nil {
		c.cleaningTasks = make(map[int64]*cleaningEntry)
	}
	for _, entry := range entries {
		c.cleaningTasks[entry.task.GetTaskProto().GetPlanID()] = entry
	}
	c.cleaningGuard.Unlock()
}

func (c *Inspector) enqueueTrackedCanceled(tasks []ctask.CompactionTask, ownsSegmentLocks bool) {
	if len(tasks) == 0 {
		return
	}
	c.cleaningGuard.Lock()
	if c.canceledTasks == nil {
		c.canceledTasks = make(map[int64]*canceledEntry)
	}
	for _, t := range tasks {
		c.canceledTasks[t.GetTaskProto().GetPlanID()] = &canceledEntry{
			task:             t,
			ownsSegmentLocks: ownsSegmentLocks,
		}
	}
	c.cleaningGuard.Unlock()
}

func (c *Inspector) isSchedulerStillTracking(sched task.GlobalScheduler, taskID int64) bool {
	if sched == nil || taskID <= 0 {
		return false
	}
	if remover, ok := sched.(task.PendingTaskRemover); ok {
		return remover.HasTask(taskID)
	}
	return false
}

// checkCanceledTasks moves dispatched/in-flight canceled tasks into cleaningTasks
// once globalTaskScheduler (and analyzeScheduler for Clustering) has collected
// the worker result, called DropTaskOnWorker, and completely exited callbacks.
func (c *Inspector) checkCanceledTasks() {
	c.cleaningGuard.RLock()
	if len(c.canceledTasks) == 0 {
		c.cleaningGuard.RUnlock()
		return
	}
	snapshot := make([]*canceledEntry, 0, len(c.canceledTasks))
	for _, entry := range c.canceledTasks {
		snapshot = append(snapshot, entry)
	}
	c.cleaningGuard.RUnlock()

	var ready []*canceledEntry
	for _, entry := range snapshot {
		taskProto := entry.task.GetTaskProto()
		planID := taskProto.GetPlanID()
		// P1-4: Continuously try to remove pending AnalyzeTask in case it entered
		// analyzeScheduler after RemoveTasksByChannel or fell back to Init on error.
		if taskProto.GetType() == datapb.CompactionType_ClusteringCompaction {
			if analyzeID := taskProto.GetAnalyzeTaskID(); analyzeID > 0 {
				if remover, ok := c.analyzeScheduler.(task.PendingTaskRemover); ok && remover.HasTask(analyzeID) {
					remover.CancelTask(analyzeID)
					_ = remover.TryRemovePendingTask(analyzeID)
				}
			}
		}
		// P1: Proactively remove already-terminal tasks that have no pending
		// worker drop from scheduler.pendingTasks so they cannot be starved
		// behind a lower-ID head task blocked on zero worker slots.
		hasPendingDrop := taskProto.GetNodeID() > 0
		if !hasPendingDrop {
			if tracker, ok := entry.task.(ctask.DispatchedNodeTracker); ok && tracker.LastDispatchedNodeID() > 0 {
				hasPendingDrop = true
			}
		}
		if !hasPendingDrop &&
			(taskProto.GetState() == datapb.CompactionTaskState_failed ||
				taskProto.GetState() == datapb.CompactionTaskState_completed) {
			if remover, ok := c.scheduler.(task.PendingTaskRemover); ok && remover.HasTask(planID) {
				_ = remover.TryRemovePendingTask(planID)
			}
		}
		if c.isSchedulerStillTracking(c.scheduler, planID) {
			continue
		}
		if taskProto.GetType() == datapb.CompactionType_ClusteringCompaction {
			if analyzeID := taskProto.GetAnalyzeTaskID(); analyzeID > 0 && c.isSchedulerStillTracking(c.analyzeScheduler, analyzeID) {
				continue
			}
		}
		// P2-7: Verify any concurrent checkCompaction() Process() call for this
		// planID has exited before resolving terminal state and moving to Clean().
		if c.processKeyLock != nil {
			if !c.processKeyLock.TryLock(planID) {
				continue
			}
			c.processKeyLock.Unlock(planID)
		}
		ready = append(ready, entry)
	}
	if len(ready) == 0 {
		return
	}

	toClean := make([]*cleaningEntry, 0, len(ready))
	for _, entry := range ready {
		if c.resolveTerminalStateOnCancel(entry.task) {
			toClean = append(toClean, &cleaningEntry{
				task:             entry.task,
				ownsSegmentLocks: entry.ownsSegmentLocks,
			})
		}
	}

	c.cleaningGuard.Lock()
	if c.cleaningTasks == nil {
		c.cleaningTasks = make(map[int64]*cleaningEntry)
	}
	for _, entry := range ready {
		delete(c.canceledTasks, entry.task.GetTaskProto().GetPlanID())
	}
	for _, entry := range toClean {
		c.cleaningTasks[entry.task.GetTaskProto().GetPlanID()] = entry
	}
	c.cleaningGuard.Unlock()
}

func (c *Inspector) RemoveTasksByChannel(channel string) {
	markPassesDropped := func() {
		c.schedulePassMu.Lock()
		if passes, ok := c.activeAdmitPasses[channel]; ok {
			for pass := range passes {
				pass.dropped = true
			}
		}
		for pass := range c.activeSchedulePasses {
			if pass.dropped == nil {
				pass.dropped = make(map[string]struct{})
			}
			pass.dropped[channel] = struct{}{}
		}
		c.schedulePassMu.Unlock()
	}

	// Step 0: Fence any in-flight EnqueueCompactionWithContext and active
	// schedule() passes before scanning queueTasks.
	markPassesDropped()

	// Step 1+2: Remove matching tasks in queueTasks (Bucket 1) and atomically
	// re-mark active schedule/admit passes while still holding queueTasks.lock.
	// This guarantees both candidate handoffs and deferred-L0 requeues
	// (requeueDeferredWithFence) either happen before Step 1 (and get removed
	// here) or observe pass.dropped[channel] == true under queueTasks.lock.
	var removedQueued []ctask.CompactionTask
	if c.queueTasks != nil {
		removedQueued = c.queueTasks.removeByChannelWithFence(channel, markPassesDropped)
		for _, t := range removedQueued {
			metrics.DataCoordCompactionTaskNum.WithLabelValues(
				fmt.Sprintf("%d", meta.NullNodeID),
				t.GetTaskProto().GetType().String(),
				metrics.Pending,
			).Dec()
			metrics.DataCoordCompactionTaskNum.WithLabelValues(
				fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()),
				t.GetTaskProto().GetType().String(),
				metrics.Done,
			).Inc()
		}
	}

	// Step 3: Detach matching tasks already committed to executingTasks.
	// checkCompaction() only holds executingGuard.RLock() for a fast map snapshot
	// (not across Process() I/O), so this write lock never blocks behind slow
	// Process() work on other channels.
	var removedExecuting []ctask.CompactionTask
	c.executingGuard.RLock()
	needWriteLock := len(c.executingTasksByChannel[channel]) > 0
	c.executingGuard.RUnlock()
	if needWriteLock {
		c.executingGuard.Lock()
		removedExecuting = c.removeExecutingTasksByChannelLocked(channel)
		c.executingGuard.Unlock()
	}

	// Step 4: Route Bucket 1 (queued, never dispatched) directly to cleaningTasks
	// in pure memory without acquiring meta or partitionStatsMeta locks.
	c.enqueueQueuedClean(removedQueued)

	// Step 5: For detached executing tasks, non-blockingly remove pending
	// (un-dispatched) tasks from globalTaskScheduler / analyzeScheduler (Bucket 2),
	// while keeping dispatched/in-flight tasks tracked until DropTaskOnWorkerWithError
	// confirms cleanup (Bucket 3). All detached executing tasks pass through
	// canceledTasks -> checkCanceledTasks() so RemoveTasksByChannel never blocks
	// on Process() or partitionStatsMeta locks.
	trackedForWorkerDrop := 0
	for _, t := range removedExecuting {
		metrics.DataCoordCompactionTaskNum.WithLabelValues(
			fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()),
			t.GetTaskProto().GetType().String(),
			metrics.Done,
		).Inc()
		if cancelable, ok := t.(task.Cancelable); ok {
			cancelable.Cancel()
		}
		taskProto := t.GetTaskProto()
		planID := taskProto.GetPlanID()

		analyzeTracked := false
		if taskProto.GetType() == datapb.CompactionType_ClusteringCompaction {
			if analyzeID := taskProto.GetAnalyzeTaskID(); analyzeID > 0 {
				if remover, ok := c.analyzeScheduler.(task.PendingTaskRemover); ok {
					remover.CancelTask(analyzeID)
					if !remover.TryRemovePendingTask(analyzeID) {
						analyzeTracked = true
					}
				}
			}
		}

		hasTrackedNode := taskProto.GetNodeID() > 0
		if !hasTrackedNode {
			if tracker, ok := t.(ctask.DispatchedNodeTracker); ok && tracker.LastDispatchedNodeID() > 0 {
				hasTrackedNode = true
			}
		}

		removedFromScheduler := false
		if !analyzeTracked {
			if c.scheduler == nil {
				removedFromScheduler = true
			} else if remover, ok := c.scheduler.(task.PendingTaskRemover); ok {
				if !hasTrackedNode {
					removedFromScheduler = remover.TryRemovePendingTask(planID)
				} else if !remover.HasTask(planID) {
					removedFromScheduler = true
				}
			} else if !hasTrackedNode {
				c.scheduler.RemoveTask(planID)
				removedFromScheduler = true
			}
		}

		if !removedFromScheduler {
			trackedForWorkerDrop++
		}
	}

	c.enqueueTrackedCanceled(removedExecuting, true)

	if len(removedQueued) > 0 || len(removedExecuting) > 0 {
		mlog.Info(context.TODO(), "compaction inspector removed tasks by channel",
			mlog.FieldVChannel(channel),
			mlog.Int("queuedRemoved", len(removedQueued)),
			mlog.Int("executingRemoved", len(removedExecuting)),
			mlog.Int("trackedForWorkerDrop", trackedForWorkerDrop),
		)
	}
}

func (c *Inspector) submitTask(t ctask.CompactionTask) error {
	_, err := c.queueTasks.enqueueWithFence(t, nil, func() {
		metrics.DataCoordCompactionTaskNum.WithLabelValues(
			fmt.Sprintf("%d", meta.NullNodeID),
			t.GetTaskProto().GetType().String(),
			metrics.Pending,
		).Inc()
	})
	return err
}

func (c *Inspector) submitTaskWithFence(t ctask.CompactionTask, channel string, admit *admitPass) (bool, error) {
	return c.queueTasks.enqueueWithFence(
		t,
		func() bool {
			c.schedulePassMu.Lock()
			dropped := admit.dropped
			if passes, ok := c.activeAdmitPasses[channel]; ok {
				delete(passes, admit)
				if len(passes) == 0 {
					delete(c.activeAdmitPasses, channel)
				}
			}
			c.schedulePassMu.Unlock()
			return !dropped
		},
		func() {
			metrics.DataCoordCompactionTaskNum.WithLabelValues(
				fmt.Sprintf("%d", meta.NullNodeID),
				t.GetTaskProto().GetType().String(),
				metrics.Pending,
			).Inc()
		},
	)
}

// restoreTask used to restore Task from etcd
func (c *Inspector) restoreTask(t ctask.CompactionTask) {
	c.executingGuard.Lock()
	c.addExecutingTaskLocked(t)
	c.scheduler.Enqueue(t)
	c.executingGuard.Unlock()
}

// restoreTaskWithPendingDrop restores a post-result task (meta_saved, indexing,
// statistic, or completed) that still has NodeID > 0 after restart: it remains
// in executingTasks to advance business state normally, while EnqueuePendingDrop
// instructs globalTaskScheduler to confirm DropTaskOnWorkerWithError before
// checkCompaction allows Clean().
func (c *Inspector) restoreTaskWithPendingDrop(t ctask.CompactionTask) {
	c.executingGuard.Lock()
	c.addExecutingTaskLocked(t)
	if remover, ok := c.scheduler.(task.PendingTaskRemover); ok {
		remover.EnqueuePendingDrop(t)
	} else if c.scheduler != nil {
		c.scheduler.Enqueue(t)
	}
	c.executingGuard.Unlock()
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
	channel := task.GetChannel()
	admit := &admitPass{}
	c.registerAdmitPass(channel, admit)
	defer c.unregisterAdmitPass(channel, admit)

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
	enqueued, err := c.submitTaskWithFence(t, channel, admit)
	if err != nil {
		log.Warn(ctx, "submit compaction task failed", mlog.Err(err))
		if dropErr := c.compactionTaskMeta.DropCompactionTask(context.Background(), t.GetTaskProto()); dropErr != nil {
			log.Warn(ctx, "failed to drop compaction task meta after submit failure", mlog.Err(dropErr))
		}
		c.compactionTaskMeta.RemoveTaskStats(t.GetTaskProto().GetPlanID())
		c.meta.SetSegmentsCompacting(context.Background(), t.GetTaskProto().GetInputSegments(), false)
		return err
	}
	if !enqueued {
		log.Info(ctx, "compaction task canceled because channel was dropped during admission", mlog.FieldVChannel(channel))
		c.enqueueQueuedClean([]ctask.CompactionTask{t})
		return merr.WrapErrChannelNotFound(channel)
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
	default:
		return nil, merr.WrapErrIllegalCompactionPlan("illegal compaction type")
	}
	return task, nil
}

// admitCompactionTask accepts new work. Existing durable output belongs to the
// recovery path and must never be re-stamped or have its reservations rolled back
// by EnqueueCompaction's new-task failure handling.
func (c *Inspector) admitCompactionTask(t *datapb.CompactionTask) (ctask.CompactionTask, error) {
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
	if err := c.claimCompactionInputs(t); err != nil {
		return nil, err
	}
	return task, nil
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
	// Snapshot executingTasks under RLock and release immediately so slow
	// Process() I/O on one channel never blocks RemoveTasksByChannel on another.
	c.executingGuard.RLock()
	snapshot := make([]ctask.CompactionTask, 0, len(c.executingTasks))
	for _, t := range c.executingTasks {
		snapshot = append(snapshot, t)
	}
	c.executingGuard.RUnlock()

	var finishedTasks []ctask.CompactionTask
	for _, t := range snapshot {
		planID := t.GetTaskProto().GetPlanID()
		if c.processKeyLock != nil {
			c.processKeyLock.Lock(planID)
		}
		c.executingGuard.RLock()
		cur, stillExecuting := c.executingTasks[planID]
		c.executingGuard.RUnlock()
		if !stillExecuting || cur != t {
			if c.processKeyLock != nil {
				c.processKeyLock.Unlock(planID)
			}
			continue
		}
		c.checkDelay(t)
		finished := t.Process()
		if c.processKeyLock != nil {
			c.processKeyLock.Unlock(planID)
		}
		if finished {
			finishedTasks = append(finishedTasks, t)
		}
	}

	// delete all finished (only tasks actually detached here move to cleaningTasks/canceledTasks)
	removedFinished := make([]ctask.CompactionTask, 0, len(finishedTasks))
	c.executingGuard.Lock()
	for _, t := range finishedTasks {
		if _, ok := c.removeExecutingTaskLocked(t.GetTaskProto().GetPlanID()); !ok {
			continue
		}
		removedFinished = append(removedFinished, t)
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
		metrics.DataCoordCompactionTaskNum.WithLabelValues(fmt.Sprintf("%d", t.GetTaskProto().GetNodeID()), t.GetTaskProto().GetType().String(), metrics.Done).Inc()
	}
	c.executingGuard.Unlock()

	// Route finished tasks: if still tracked in scheduler/analyzeScheduler (e.g.
	// waiting for DropTaskOnWorkerWithError to confirm), stage in canceledTasks
	// until scheduler exits; otherwise move directly to cleaningTasks.
	if len(removedFinished) > 0 {
		var waitScheduler []ctask.CompactionTask
		var readyToClean []ctask.CompactionTask
		for _, t := range removedFinished {
			state := t.GetTaskProto().GetState()
			if state != datapb.CompactionTaskState_failed &&
				state != datapb.CompactionTaskState_timeout &&
				state != datapb.CompactionTaskState_completed {
				continue
			}
			planID := t.GetTaskProto().GetPlanID()
			stillTracked := c.isSchedulerStillTracking(c.scheduler, planID)
			if !stillTracked && t.GetTaskProto().GetType() == datapb.CompactionType_ClusteringCompaction {
				if analyzeID := t.GetTaskProto().GetAnalyzeTaskID(); analyzeID > 0 {
					stillTracked = c.isSchedulerStillTracking(c.analyzeScheduler, analyzeID)
				}
			}
			if stillTracked {
				// P2-8: A detached timeout task maps to taskcommon.Retry in
				// globalTaskScheduler. Marking it canceled guarantees the
				// scheduler bypasses backoff/zero-slot stalls, promotes
				// timeout -> failed in QueryTaskOnWorker, and confirms
				// DropTaskOnWorkerWithError before unregistering.
				if state == datapb.CompactionTaskState_timeout {
					if cancelable, ok := t.(task.Cancelable); ok {
						cancelable.Cancel()
					}
				}
				waitScheduler = append(waitScheduler, t)
			} else {
				readyToClean = append(readyToClean, t)
			}
		}
		if len(waitScheduler) > 0 {
			c.enqueueTrackedCanceled(waitScheduler, true)
		}
		if len(readyToClean) > 0 {
			c.cleaningGuard.Lock()
			if c.cleaningTasks == nil {
				c.cleaningTasks = make(map[int64]*cleaningEntry)
			}
			for _, t := range readyToClean {
				mlog.Info(context.TODO(), "task need to clean",
					mlog.FieldCollectionID(t.GetTaskProto().GetCollectionID()),
					mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
					mlog.String("state", t.GetTaskProto().GetState().String()))
				c.cleaningTasks[t.GetTaskProto().GetPlanID()] = &cleaningEntry{
					task:             t,
					ownsSegmentLocks: true,
				}
			}
			c.cleaningGuard.Unlock()
		}
	}

	return nil
}

func (c *Inspector) hasTrackedAnalyzeTask(taskProto *datapb.CompactionTask) bool {
	if taskProto == nil || taskProto.GetType() != datapb.CompactionType_ClusteringCompaction {
		return false
	}
	analyzeID := taskProto.GetAnalyzeTaskID()
	return analyzeID > 0 && c.isSchedulerStillTracking(c.analyzeScheduler, analyzeID)
}

func (c *Inspector) cleanEntry(entry *cleaningEntry) bool {
	// Final invariant guard: never run Clean() or delete a Clustering task's
	// AnalyzeTask record while analyzeScheduler still tracks that AnalyzeTask.
	if c.hasTrackedAnalyzeTask(entry.task.GetTaskProto()) {
		return false
	}
	if entry.ownsSegmentLocks {
		return entry.task.Clean()
	}
	// Recovered obsolete tasks do not own segment compacting locks (another active
	// task may hold them) and must not delete published partition stats. Mark any
	// non-terminal AnalyzeTask as failed so AnalyzeInspector never resurrects it,
	// then persist State=cleaned directly.
	taskProto := entry.task.GetTaskProto()
	if taskProto.GetType() == datapb.CompactionType_ClusteringCompaction {
		if analyzeID := taskProto.GetAnalyzeTaskID(); analyzeID > 0 && c.analyzeMeta != nil {
			if at := c.analyzeMeta.GetTask(analyzeID); at != nil &&
				at.GetState() != indexpb.JobState_JobStateFinished &&
				at.GetState() != indexpb.JobState_JobStateFailed {
				if err := c.analyzeMeta.UpdateStateAndNodeID(analyzeID, indexpb.JobState_JobStateFailed, ctask.CanceledChannelDropReason, 0); err != nil {
					mlog.Warn(context.TODO(), "compactionInspector failed to mark recovered analyze task failed",
						mlog.Int64("planID", taskProto.GetPlanID()),
						mlog.Int64("analyzeTaskID", analyzeID),
						mlog.Err(err))
					return false
				}
			}
		}
	}
	cleaned := entry.task.ShadowClone(ctask.SetState(datapb.CompactionTaskState_cleaned))
	if cleaned.GetEndTime() == 0 {
		cleaned.EndTime = time.Now().Unix()
	}
	if c.compactionTaskMeta != nil {
		if err := c.compactionTaskMeta.SaveCompactionTask(context.TODO(), cleaned); err != nil {
			mlog.Warn(context.TODO(), "compactionInspector failed to persist cleaned state for recovered task",
				mlog.Int64("planID", cleaned.GetPlanID()), mlog.Err(err))
			return false
		}
	}
	entry.task.SetTask(cleaned)
	return true
}

// cleanFailedTasks performs task define Clean logic
// while compactionInspector.Clean is to do garbage collection for cleaned tasks
func (c *Inspector) cleanFailedTasks() {
	c.cleaningGuard.RLock()
	if len(c.cleaningTasks) == 0 {
		c.cleaningGuard.RUnlock()
		return
	}
	snapshot := make([]*cleaningEntry, 0, len(c.cleaningTasks))
	for _, entry := range c.cleaningTasks {
		snapshot = append(snapshot, entry)
	}
	c.cleaningGuard.RUnlock()

	cleanedIDs := make([]int64, 0, len(snapshot))
	for _, entry := range snapshot {
		if c.hasTrackedAnalyzeTask(entry.task.GetTaskProto()) {
			continue
		}
		if c.cleanEntry(entry) {
			taskProto := entry.task.GetTaskProto()
			if taskProto.GetType() == datapb.CompactionType_ClusteringCompaction {
				if analyzeID := taskProto.GetAnalyzeTaskID(); analyzeID > 0 {
					if remover, ok := c.analyzeScheduler.(task.PendingTaskRemover); ok {
						remover.ClearPendingCancel(analyzeID)
					}
				}
			}
			cleanedIDs = append(cleanedIDs, taskProto.GetPlanID())
		}
	}
	if len(cleanedIDs) == 0 {
		return
	}
	c.cleaningGuard.Lock()
	for _, planID := range cleanedIDs {
		delete(c.cleaningTasks, planID)
	}
	c.cleaningGuard.Unlock()
}

// isFull returns true if the queue reaches its capacity, or pending and running
// tasks reach dataCoord.compaction.maxTaskNum. Automatic compaction checks it
// before planning and before each submission, so maxTaskNum is a soft cap.
func (c *Inspector) isFull() bool {
	pending := c.queueTasks.Len()
	if pending >= c.queueTasks.capacity {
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
