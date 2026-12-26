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

package stats

import (
	"context"
	"runtime"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	taskcommon "github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type StatsInspector interface {
	Start()
	Stop()
	SubmitStatsTask(originSegmentID, targetSegmentID int64, subJobType indexpb.StatsSubJob, canRecycle bool, resources []*internalpb.FileResourceInfo) error
	GetStatsTask(originSegmentID int64, subJobType indexpb.StatsSubJob) *indexpb.StatsTask
	DropStatsTask(originSegmentID int64, subJobType indexpb.StatsSubJob) error
}

var _ StatsInspector = (*Inspector)(nil)

type Inspector struct {
	ctx    context.Context
	cancel context.CancelFunc

	loopWg sync.WaitGroup

	notifyStatsChan     chan int64
	notifiedStatsSegsCh chan struct{}
	pendingStatsMu      sync.Mutex
	// notifiedStatsSegs holds the segments notified since the last round; a
	// notification round processes exactly these.
	notifiedStatsSegs typeutil.UniqueSet
	// pendingStatsSegs holds the segments to retry (startup scan, deferred or
	// failed attempts); only the ticker processes them.
	pendingStatsSegs typeutil.UniqueSet

	mt            *meta.Meta
	statsTaskMeta *StatsTaskMeta

	scheduler           task.GlobalScheduler
	allocator           allocator.Allocator
	handler             meta.Handler
	compactionInspector compaction.CompactionInspector
	ievm                index.IndexEngineVersionManager
}

func NewStatsInspector(ctx context.Context,
	notifyStatsChan chan int64,
	mt *meta.Meta,
	statsTaskMeta *StatsTaskMeta,
	scheduler task.GlobalScheduler,
	allocator allocator.Allocator,
	handler meta.Handler,
	compactionInspector compaction.CompactionInspector,
	ievm index.IndexEngineVersionManager,
) *Inspector {
	ctx, cancel := context.WithCancel(ctx)
	return &Inspector{
		ctx:                 ctx,
		cancel:              cancel,
		loopWg:              sync.WaitGroup{},
		notifyStatsChan:     notifyStatsChan,
		notifiedStatsSegsCh: make(chan struct{}, 1),
		notifiedStatsSegs:   typeutil.NewUniqueSet(),
		pendingStatsSegs:    typeutil.NewUniqueSet(),
		mt:                  mt,
		statsTaskMeta:       statsTaskMeta,
		scheduler:           scheduler,
		allocator:           allocator,
		handler:             handler,
		compactionInspector: compactionInspector,
		ievm:                ievm,
	}
}

// notifyStatsSegments queues segments for the next notification round.
func (si *Inspector) notifyStatsSegments(segIDs ...UniqueID) {
	if len(segIDs) == 0 {
		return
	}

	si.pendingStatsMu.Lock()
	defer si.pendingStatsMu.Unlock()
	si.notifiedStatsSegs.Insert(segIDs...)
	select {
	case si.notifiedStatsSegsCh <- struct{}{}:
	default:
	}
}

// requeuePendingStatsSegments keeps segments for the ticker to retry.
func (si *Inspector) requeuePendingStatsSegments(segIDs ...UniqueID) {
	si.pendingStatsMu.Lock()
	defer si.pendingStatsMu.Unlock()
	si.pendingStatsSegs.Insert(segIDs...)
}

// popStatsSegments takes the notified segments, plus the pending ones when
// withPending is set. A notified segment supersedes its pending retry.
func (si *Inspector) popStatsSegments(withPending bool) []UniqueID {
	si.pendingStatsMu.Lock()
	segIDs := si.notifiedStatsSegs.Collect()
	si.notifiedStatsSegs = typeutil.NewUniqueSet()
	if !withPending {
		si.pendingStatsSegs.Remove(segIDs...)
		si.pendingStatsMu.Unlock()
		return segIDs
	}
	pending := si.pendingStatsSegs
	si.pendingStatsSegs = typeutil.NewUniqueSet()
	si.pendingStatsMu.Unlock()

	// The swapped-out backlog is owned here, so merge it outside the lock.
	pending.Insert(segIDs...)
	return pending.Collect()
}

func (si *Inspector) Start() {
	// Become the statsBuildCh consumer before any producer starts.
	meta.SetStatsBuildConsumer(si.ctx.Done())
	si.loopWg.Add(1)
	go si.forwardStatsBuildCh(si.ctx)
	si.warnDeprecatedThrottleConfigs()
	si.ReloadFromMeta()
	si.requeuePendingStatsSegments(si.getStatsCandidateSegments(si.ctx, si.mt.GetCollections()...)...)
	si.loopWg.Add(2)
	go si.triggerStatsTaskLoop()
	go si.cleanupStatsTasksLoop()
}

// warnDeprecatedThrottleConfigs tells operators whose config still carries the
// old JSON throttle that it no longer has any effect, instead of letting the
// setting disappear silently on upgrade.
func (si *Inspector) warnDeprecatedThrottleConfigs() {
	for _, item := range []*paramtable.ParamItem{
		&Params.DataCoordCfg.JSONStatsTriggerCount,
		&Params.DataCoordCfg.JSONStatsTriggerInterval,
	} {
		if item.GetValue() == item.DefaultValue {
			continue
		}
		mlog.Warn(si.ctx, "deprecated config is set and no longer throttles stats tasks, use dataCoord.statsTaskPendingLimit instead",
			mlog.String("key", item.Key),
			mlog.String("value", item.GetValue()))
	}
	if jsonShreddingDisabledByDeprecatedConfig() {
		mlog.Warn(si.ctx, "dataCoord.jsonShreddingTriggerCount is 0, keeping JSON key index submission disabled for compatibility",
			mlog.String("suggestion", "set common.enabledJSONShredding to false instead"))
	}
}

// jsonShreddingDisabledByDeprecatedConfig reports whether the deprecated
// jsonShreddingTriggerCount is still being used as a kill switch. The removed
// limiter broke out of the loop once the submitted count reached the configured
// value, so 0 disabled JSON key-index submission on the very first segment.
// Silently re-enabling shredding for an operator who had set 0 would undo a
// deliberate decision, so that one value keeps its meaning.
func jsonShreddingDisabledByDeprecatedConfig() bool {
	return Params.DataCoordCfg.JSONStatsTriggerCount.GetAsInt() == 0
}

func (si *Inspector) Stop() {
	si.cancel()
	si.loopWg.Wait()
}

func (si *Inspector) ReloadFromMeta() {
	tasks := si.statsTaskMeta.GetAllTasks()
	for _, st := range tasks {
		if st.GetState() != indexpb.JobState_JobStateInit &&
			st.GetState() != indexpb.JobState_JobStateRetry &&
			st.GetState() != indexpb.JobState_JobStateInProgress {
			continue
		}
		taskSlot := int64(0)
		segment := si.mt.GetHealthySegment(si.ctx, st.GetSegmentID())
		if segment != nil {
			// Only the local cache is consulted: recovery runs synchronously in
			// Start(), so it must not load collections through rootcoord. On a
			// cold cache the estimation falls back to the conservative segment
			// size, which is the pre-optimization behavior.
			coll := si.getCollection(segment.GetCollectionID())
			taskSlot = ctask.CalculateStatsTaskSlot(si.estimateStatsTaskSize(coll, segment, st.GetSubJobType()))
		}
		si.scheduler.Enqueue(newStatsTask(
			proto.Clone(st).(*indexpb.StatsTask),
			taskSlot,
			si.mt,
			si.statsTaskMeta,
			si.handler,
			si.allocator,
			si.ievm,
		))
	}
}

func (si *Inspector) triggerStatsTaskLoop() {
	mlog.Info(si.ctx, "start checkStatsTaskLoop...")
	defer si.loopWg.Done()

	ticker := time.NewTicker(Params.DataCoordCfg.TaskCheckInterval.GetAsDuration(time.Second))
	defer ticker.Stop()
	reconcileInterval := getStatsReconcileInterval()
	reconcileTicker := time.NewTicker(reconcileInterval)
	defer reconcileTicker.Stop()
	lastReconcileAt := time.Now()

	for {
		select {
		case <-si.ctx.Done():
			mlog.Warn(si.ctx, "DataCoord context done, exit checkStatsTaskLoop...")
			return
		case <-ticker.C:
			si.processStatsSegments(si.ctx, true)
			if nextInterval := getStatsReconcileInterval(); nextInterval != reconcileInterval {
				reconcileInterval = nextInterval
				resetTicker(reconcileTicker, reconcileInterval)
				if time.Since(lastReconcileAt) >= reconcileInterval {
					si.notifyStatsSegments(si.getStatsCandidateSegments(si.ctx, si.mt.GetCollections()...)...)
					lastReconcileAt = time.Now()
				}
			}
		case <-si.notifiedStatsSegsCh:
			si.processStatsSegments(si.ctx, false)
		case <-reconcileTicker.C:
			si.notifyStatsSegments(si.getStatsCandidateSegments(si.ctx, si.mt.GetCollections()...)...)
			lastReconcileAt = time.Now()
			if nextInterval := getStatsReconcileInterval(); nextInterval != reconcileInterval {
				reconcileInterval = nextInterval
				resetTicker(reconcileTicker, reconcileInterval)
			}
		case collectionID := <-si.notifyStatsChan:
			mlog.Info(si.ctx, "receive stats notify", mlog.FieldCollectionID(collectionID))
			if collection := si.mt.GetCollection(collectionID); collection != nil {
				si.notifyStatsSegments(si.getStatsCandidateSegments(si.ctx, collection)...)
			}
		}
	}
}

// forwardStatsBuildCh moves segments from statsBuildCh into the notified set.
// It runs apart from triggerStatsTaskLoop so that a sender waiting on a full
// channel never waits for a stats round to finish.
func (si *Inspector) forwardStatsBuildCh(ctx context.Context) {
	defer si.loopWg.Done()
	ch := meta.GetStatsBuildChSingleton()
	for {
		select {
		case <-ctx.Done():
			return
		case segID := <-ch:
			// Take what is already buffered too, so a burst costs one log line
			// and one wake-up of the trigger loop.
			segIDs := []UniqueID{segID}
		drain:
			for len(segIDs) < cap(ch) {
				select {
				case segID = <-ch:
					segIDs = append(segIDs, segID)
				default:
					break drain
				}
			}
			mlog.Info(ctx, "receive segments to check stats", mlog.Int64s("segmentIDs", segIDs))
			si.notifyStatsSegments(segIDs...)
		}
	}
}

const (
	statsReconcileCollectionYieldBatch    = 1024
	defaultStatsReconcileFallbackInterval = 100 * time.Second
)

func getStatsReconcileInterval() time.Duration {
	if interval := Params.DataCoordCfg.StatsReconcileInterval.GetAsDuration(time.Second); interval > 0 {
		return interval
	}
	if checkInterval := Params.DataCoordCfg.TaskCheckInterval.GetAsDuration(time.Second); checkInterval > 0 {
		return checkInterval * 10
	}
	return defaultStatsReconcileFallbackInterval
}

func resetTicker(t *time.Ticker, d time.Duration) {
	t.Stop()
	select {
	case <-t.C:
	default:
	}
	t.Reset(d)
}

var statsSubJobs = []indexpb.StatsSubJob{indexpb.StatsSubJob_TextIndexJob, indexpb.StatsSubJob_JsonKeyIndexJob}

// statsFields lists the fields of a collection that need text or JSON key stats.
type statsFields struct {
	pk         meta.PKLookupPolicy
	text, json []UniqueID
	external   bool
	staged     typeutil.UniqueSet
}

func getStatsFields(collection *meta.CollectionInfo) statsFields {
	fields := statsFields{external: collection.IsExternal(), pk: meta.NewPKLookupPolicy(collection)}
	jsonEnabled := Params.CommonCfg.EnabledJSONKeyStats.GetAsBool() && !jsonShreddingDisabledByDeprecatedConfig()
	if collection == nil || collection.Schema == nil {
		return fields
	}
	if !collection.HasTextMatchField() && (!jsonEnabled || !collection.HasJSONField()) {
		return fields
	}
	collectField := func(field *schemapb.FieldSchema) {
		switch {
		case typeutil.IsTextMatchEnabled(field):
			fields.text = append(fields.text, field.GetFieldID())
		case jsonEnabled && typeutil.IsJSONType(field.GetDataType()):
			fields.json = append(fields.json, field.GetFieldID())
		}
	}
	for _, field := range collection.Schema.GetFields() {
		collectField(field)
	}
	for _, structField := range collection.Schema.GetStructArrayFields() {
		for _, field := range structField.GetFields() {
			collectField(field)
		}
	}
	return fields
}

// segmentNeedsStats reports whether the segment itself lacks the stats of
// subJobType. It reads only the segment, not the stats task meta.
func segmentNeedsStats(segment *meta.SegmentInfo, fields statsFields, subJobType indexpb.StatsSubJob) bool {
	allowUnsorted := fields.external || fields.pk.Builds(segment) || (!meta.EnableSortCompaction() && fields.staged.Contain(segment.GetID()))
	switch subJobType {
	case indexpb.StatsSubJob_TextIndexJob:
		return meta.NeedDoTextIndex(segment, fields.text, allowUnsorted)
	case indexpb.StatsSubJob_JsonKeyIndexJob:
		return (!fields.external || meta.CanBuildExternalJSONKeyIndex(segment)) &&
			meta.NeedDoJSONKeyIndex(segment, fields.json, allowUnsorted)
	default:
		return false
	}
}

// needStatsTask reports whether the segment needs a stats task of subJobType
// that is not in meta yet.
func (si *Inspector) needStatsTask(segment *meta.SegmentInfo, fields statsFields, subJobType indexpb.StatsSubJob) bool {
	return segmentNeedsStats(segment, fields, subJobType) &&
		!si.statsTaskMeta.HasStatsTask(segment.GetID(), subJobType)
}

// getStatsCandidateSegments returns the IDs of the segments of the given
// collections that still miss a text or JSON key stats task.
func (si *Inspector) getStatsCandidateSegments(ctx context.Context, collections ...*meta.CollectionInfo) []UniqueID {
	jsonEnabled := Params.CommonCfg.EnabledJSONKeyStats.GetAsBool() && !jsonShreddingDisabledByDeprecatedConfig()
	var segIDs []UniqueID
	for idx, collection := range collections {
		if idx > 0 && idx%statsReconcileCollectionYieldBatch == 0 {
			if ctx.Err() != nil {
				return segIDs
			}
			runtime.Gosched()
		}
		// Fast O(1) skip using cached CollectionInfo schema flags before
		// scanning fields, checking staged members, or calling SelectSegments.
		if collection == nil || (!collection.HasTextMatchField() && (!jsonEnabled || !collection.HasJSONField())) {
			continue
		}
		fields := getStatsFields(collection)
		// No field to build stats for means no candidate segment, so skip the
		// collection before scanning all of its segments.
		if len(fields.text) == 0 && len(fields.json) == 0 {
			continue
		}
		fields.staged = si.mt.StagedSegmentMembers(collection.ID)
		// Select by the segment-local checks; the task lookups follow.
		segments := si.mt.SelectSegments(ctx, meta.WithCollection(collection.ID), meta.SegmentFilterFunc(func(segment *meta.SegmentInfo) bool {
			return lo.SomeBy(statsSubJobs, func(subJobType indexpb.StatsSubJob) bool {
				return segmentNeedsStats(segment, fields, subJobType)
			})
		}))
		for _, segment := range segments {
			if lo.SomeBy(statsSubJobs, func(subJobType indexpb.StatsSubJob) bool {
				return si.needStatsTask(segment, fields, subJobType)
			}) {
				segIDs = append(segIDs, segment.GetID())
			}
		}
	}
	return segIDs
}

func (si *Inspector) processStatsSegments(ctx context.Context, withPending bool) {
	segIDs := si.popStatsSegments(withPending)
	fieldsByCollection := make(map[UniqueID]statsFields)
	resourcesByCollection := make(map[UniqueID]fileResourceLookup)
	for i, segID := range segIDs {
		segment := si.mt.GetHealthySegment(ctx, segID)
		if segment == nil {
			continue
		}
		collection := si.mt.GetCollection(segment.GetCollectionID())
		if collection == nil {
			continue
		}
		fields, ok := fieldsByCollection[collection.ID]
		if !ok {
			fields = getStatsFields(collection)
			fields.staged = si.mt.StagedSegmentMembers(collection.ID)
			fieldsByCollection[collection.ID] = fields
		}
		for _, subJobType := range statsSubJobs {
			if !si.needStatsTask(segment, fields, subJobType) {
				continue
			}
			// A backlogged scheduler ends the round instead of checking every
			// remaining segment; the next tick retries them.
			if !si.canSubmitStatsTask(subJobType) {
				si.requeuePendingStatsSegments(segIDs[i:]...)
				return
			}
			resources, err := si.getStatsTaskResources(ctx, collection, subJobType, resourcesByCollection)
			if err == nil {
				err = si.submitStatsTask(segment, segID, subJobType, true, resources)
			}
			if err != nil {
				mlog.RatedWarn(ctx, rate.Limit(1), "create stats task for segment failed, wait for retry",
					mlog.FieldSegmentID(segID), mlog.String("subJobType", subJobType.String()), mlog.Err(err))
				si.requeuePendingStatsSegments(segID)
			}
		}
	}
}

// fileResourceLookup is one collection's file resource lookup in a round.
type fileResourceLookup struct {
	resources []*internalpb.FileResourceInfo
	err       error
}

// getStatsTaskResources returns the file resources a stats task needs: only a
// text index task in ref mode needs any. A collection's lookup runs at most once
// per round, so a failing one is not repeated for each of its segments.
func (si *Inspector) getStatsTaskResources(ctx context.Context, collection *meta.CollectionInfo,
	subJobType indexpb.StatsSubJob, cache map[UniqueID]fileResourceLookup,
) ([]*internalpb.FileResourceInfo, error) {
	if subJobType != indexpb.StatsSubJob_TextIndexJob ||
		!fileresource.IsRefMode(paramtable.Get().CommonCfg.DNFileResourceMode.GetValue()) ||
		len(collection.Schema.GetFileResourceIds()) == 0 {
		return nil, nil
	}
	lookup, ok := cache[collection.ID]
	if !ok {
		lookup.resources, lookup.err = si.mt.GetFileResources(ctx, collection.Schema.GetFileResourceIds()...)
		cache[collection.ID] = lookup
	}
	return lookup.resources, lookup.err
}

// canSubmitStatsTask reports whether the global scheduler still has room for a
// new stats task. The pending queue is shared by every task type, so the count is
// scoped to stats work: an index or compaction backlog must not starve text-index
// and JSON-shredding submission. Stats tasks waiting on a retry backoff are
// counted, because they still occupy queue depth. A segment skipped here stays
// pending and is retried on the next TaskCheckInterval tick.
func (si *Inspector) canSubmitStatsTask(subJobType indexpb.StatsSubJob) bool {
	pendingTaskCount := si.scheduler.GetPendingTaskCount(taskcommon.Stats)
	pendingTaskLimit := Params.DataCoordCfg.StatsTaskPendingLimit.GetAsInt()
	if pendingTaskCount > pendingTaskLimit {
		mlog.RatedInfo(si.ctx, rate.Limit(10), "skip submitting stats task because global scheduler has too many pending tasks",
			mlog.Int("pendingTaskCount", pendingTaskCount),
			mlog.Int("pendingTaskLimit", pendingTaskLimit),
			mlog.String("subJobType", subJobType.String()))
		return false
	}
	return true
}

// cleanupStatsTasks clean up the finished/failed stats tasks
func (si *Inspector) cleanupStatsTasksLoop() {
	mlog.Info(si.ctx, "start cleanupStatsTasksLoop...")
	defer si.loopWg.Done()

	ticker := time.NewTicker(Params.DataCoordCfg.GCInterval.GetAsDuration(time.Second))
	defer ticker.Stop()

	for {
		select {
		case <-si.ctx.Done():
			mlog.Warn(si.ctx, "DataCoord context done, exit cleanupStatsTasksLoop...")
			return
		case <-ticker.C:
			start := time.Now()
			mlog.Info(si.ctx, "start cleanupUnusedStatsTasks...", mlog.Time("startAt", start))

			taskIDs := si.statsTaskMeta.CanCleanedTasks()
			for _, taskID := range taskIDs {
				if err := si.statsTaskMeta.DropStatsTask(si.ctx, taskID); err != nil {
					// ignore err, if remove failed, wait next GC
					mlog.Warn(si.ctx, "clean up stats task failed", mlog.FieldTaskID(taskID), mlog.Err(err))
				}
			}
			mlog.Info(si.ctx, "cleanupUnusedStatsTasks done", mlog.Duration("timeCost", time.Since(start)))
		}
	}
}

func (si *Inspector) SubmitStatsTask(originSegmentID, targetSegmentID int64,
	subJobType indexpb.StatsSubJob, canRecycle bool,
	resources []*internalpb.FileResourceInfo,
) error {
	originSegment := si.mt.GetHealthySegment(si.ctx, originSegmentID)
	if originSegment == nil {
		return merr.WrapErrSegmentNotFound(originSegmentID)
	}
	if si.isExternalCollection(originSegment.GetCollectionID()) {
		if subJobType == indexpb.StatsSubJob_JsonKeyIndexJob && !meta.CanBuildExternalJSONKeyIndex(originSegment) {
			mlog.Info(si.ctx,
				"skip submit external json stats task without v3 manifest",
				mlog.FieldCollectionID(originSegment.GetCollectionID()),
				mlog.FieldSegmentID(originSegmentID))
			return nil
		}
		if subJobType != indexpb.StatsSubJob_TextIndexJob &&
			subJobType != indexpb.StatsSubJob_JsonKeyIndexJob {
			mlog.Info(si.ctx,
				"skip submit stats task for external collection",
				mlog.FieldCollectionID(originSegment.GetCollectionID()),
				mlog.FieldSegmentID(originSegmentID),
				mlog.String("subJobType", subJobType.String()))
			return nil
		}
	}
	if si.statsTaskMeta.HasStatsTask(originSegmentID, subJobType) {
		mlog.RatedInfo(si.ctx, rate.Limit(10), "stats task already exists",
			mlog.FieldCollectionID(originSegment.GetCollectionID()),
			mlog.FieldSegmentID(originSegmentID),
			mlog.String("subJobType", subJobType.String()))
		return nil
	}
	if !si.canSubmitStatsTask(subJobType) {
		return nil
	}
	return si.submitStatsTask(originSegment, targetSegmentID, subJobType, canRecycle, resources)
}

// submitStatsTask allocates, persists and enqueues a stats task. The caller has
// already checked that the segment needs it and that the scheduler has room.
func (si *Inspector) submitStatsTask(originSegment *meta.SegmentInfo, targetSegmentID int64,
	subJobType indexpb.StatsSubJob, canRecycle bool,
	resources []*internalpb.FileResourceInfo,
) error {
	originSegmentID := originSegment.GetID()
	taskID, err := si.allocator.AllocID(context.Background())
	if err != nil {
		return err
	}
	coll := si.getCollection(originSegment.GetCollectionID())
	originSegmentSize := si.estimateStatsTaskSize(coll, originSegment, subJobType)

	taskSlot := ctask.CalculateStatsTaskSlot(originSegmentSize)
	t := &indexpb.StatsTask{
		CollectionID:    originSegment.GetCollectionID(),
		PartitionID:     originSegment.GetPartitionID(),
		SegmentID:       originSegmentID,
		InsertChannel:   originSegment.GetInsertChannel(),
		TaskID:          taskID,
		Version:         0,
		NodeID:          0,
		State:           indexpb.JobState_JobStateInit,
		FailReason:      "",
		TargetSegmentID: targetSegmentID,
		SubJobType:      subJobType,
		CanRecycle:      canRecycle,
		FileResources:   resources,
	}
	if err = si.statsTaskMeta.AddStatsTask(t); err != nil {
		if errors.Is(err, merr.ErrTaskDuplicate) {
			mlog.RatedInfo(si.ctx, rate.Limit(10), "stats task already exists", mlog.FieldTaskID(taskID),
				mlog.FieldCollectionID(originSegment.GetCollectionID()),
				mlog.FieldSegmentID(originSegment.GetID()))
			return nil
		}
		return err
	}
	si.scheduler.Enqueue(newStatsTask(proto.Clone(t).(*indexpb.StatsTask), taskSlot, si.mt, si.statsTaskMeta, si.handler, si.allocator, si.ievm))
	mlog.Info(si.ctx,
		"submit stats task success", mlog.FieldTaskID(taskID),
		mlog.String("subJobType", subJobType.String()),
		mlog.FieldCollectionID(originSegment.GetCollectionID()),
		mlog.Int64("originSegmentID", originSegmentID),
		mlog.Int64("targetSegmentID", targetSegmentID), mlog.Int64("taskSlot", taskSlot))
	return nil
}

func (si *Inspector) GetStatsTask(originSegmentID int64, subJobType indexpb.StatsSubJob) *indexpb.StatsTask {
	task := si.statsTaskMeta.GetStatsTaskBySegmentID(originSegmentID, subJobType)
	mlog.Info(si.ctx, "statsJobManager get stats task state", mlog.FieldSegmentID(originSegmentID),
		mlog.String("subJobType", subJobType.String()), mlog.String("state", task.GetState().String()),
		mlog.String("failReason", task.GetFailReason()))
	return task
}

func (si *Inspector) DropStatsTask(originSegmentID int64, subJobType indexpb.StatsSubJob) error {
	task := si.statsTaskMeta.GetStatsTaskBySegmentID(originSegmentID, subJobType)
	if task == nil {
		return nil
	}
	si.scheduler.AbortAndRemoveTask(task.GetTaskID())
	if err := si.statsTaskMeta.MarkTaskCanRecycle(task.GetTaskID()); err != nil {
		return err
	}

	mlog.Info(si.ctx, "statsJobManager drop stats task success", mlog.FieldSegmentID(originSegmentID),
		mlog.FieldTaskID(task.GetTaskID()), mlog.String("subJobType", subJobType.String()))
	return nil
}

// statsTaskFieldIDs returns the fields the stats task reads, or nil when it is
// not restricted to a subset of the columns.
func statsTaskFieldIDs(schema *schemapb.CollectionSchema, subJobType indexpb.StatsSubJob) []int64 {
	var predicate func(field *schemapb.FieldSchema) bool
	switch subJobType {
	case indexpb.StatsSubJob_JsonKeyIndexJob:
		predicate = func(field *schemapb.FieldSchema) bool {
			return typeutil.IsJSONType(field.GetDataType())
		}
	case indexpb.StatsSubJob_TextIndexJob:
		predicate = typeutil.IsTextMatchEnabled
	default:
		return nil
	}

	fieldIDs := make([]int64, 0)
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		if predicate(field) {
			fieldIDs = append(fieldIDs, field.GetFieldID())
		}
	}
	return fieldIDs
}

// estimateStatsTaskSize returns the data size the stats task handles, which
// drives the task slot estimation.
//
// Manifest-backed StorageV3 json key index and text index tasks project the
// columns they index, while the segment size covers every column. This is worst
// for external segments, which report one synthetic column group holding all
// of them. StorageV2 and any other stats task read conservatively as the whole
// segment. The segment size is also kept whenever estimation is not possible,
// including for V3 segments recovered after a restart, whose FieldBinlog
// arrays are not persisted (see isV3Segment in the datacoord catalog).
func (si *Inspector) estimateStatsTaskSize(coll *meta.CollectionInfo, segment *meta.SegmentInfo, subJobType indexpb.StatsSubJob) int64 {
	segmentSize := segment.GetSegmentSize()

	readSize := segmentSize
	if coll != nil && meta.SupportsFieldProjection(segment) && len(segment.GetBinlogs()) > 0 {
		if fieldIDs := statsTaskFieldIDs(coll.Schema, subJobType); len(fieldIDs) > 0 {
			fieldsSize, err := meta.EstimateFieldsReadSize(coll.Schema, segment, fieldIDs)
			if err != nil {
				// rated: the trigger loop re-estimates pending segments every
				// tick, before the duplicate-task check can suppress them
				mlog.RatedWarn(si.ctx, rate.Limit(1), "failed to estimate stats task field size, fallback to segment size",
					mlog.FieldSegmentID(segment.GetID()),
					mlog.String("subJobType", subJobType.String()),
					mlog.Int64("segmentSize", segmentSize),
					mlog.Err(err))
			} else {
				readSize = fieldsSize
			}
		}
	}

	if subJobType == indexpb.StatsSubJob_JsonKeyIndexJob {
		// The json key index task also writes shredded column data of a size
		// comparable to what it reads, so it handles roughly twice the data.
		// The text index task is deliberately not doubled: its inverted index
		// is bounded by the tokenized column, and the pre-existing whole
		// segment estimation never doubled it either.
		return readSize * 2
	}
	return readSize
}

func (si *Inspector) getCollection(collectionID int64) *meta.CollectionInfo {
	if si.mt == nil {
		return nil
	}
	return si.mt.GetCollection(collectionID)
}

func (si *Inspector) isExternalCollection(collectionID int64) bool {
	coll := si.getCollection(collectionID)
	return coll != nil && coll.IsExternal()
}
