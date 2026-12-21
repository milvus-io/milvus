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
	"sync"
	"time"

	"github.com/cockroachdb/errors"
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

	mt            *meta.Meta
	statsTaskMeta *StatsTaskMeta

	scheduler           task.GlobalScheduler
	allocator           allocator.Allocator
	handler             meta.Handler
	compactionInspector compaction.CompactionInspector
	ievm                index.IndexEngineVersionManager
}

func NewStatsInspector(ctx context.Context,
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
		mt:                  mt,
		statsTaskMeta:       statsTaskMeta,
		scheduler:           scheduler,
		allocator:           allocator,
		handler:             handler,
		compactionInspector: compactionInspector,
		ievm:                ievm,
	}
}

func (si *Inspector) Start() {
	si.warnDeprecatedThrottleConfigs()
	si.ReloadFromMeta()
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

	round := 0
	for {
		select {
		case <-si.ctx.Done():
			mlog.Warn(si.ctx, "DataCoord context done, exit checkStatsTaskLoop...")
			return
		case <-ticker.C:
			si.triggerStatsTasks(round)
			round++
		}
	}
}

// triggerStatsTasks runs one discovery round. The sub-jobs share a single
// admission budget and each trigger returns as soon as it is refused, so
// whichever runs first claims the capacity. Alternate text and JSON per round,
// otherwise a long text-index backlog starves JSON shredding for as long as it
// takes to drain - days on a large collection.
func (si *Inspector) triggerStatsTasks(round int) {
	if round%2 == 0 {
		si.triggerTextStatsTask()
		si.triggerJSONKeyIndexStatsTask()
	} else {
		si.triggerJSONKeyIndexStatsTask()
		si.triggerTextStatsTask()
	}
	si.triggerBM25StatsTask()
}

func (si *Inspector) enableBM25() bool {
	return false
}

func needDoBM25(segment *meta.SegmentInfo, fieldIDs []UniqueID) bool {
	// TODO: docking bm25 stats task
	return false
}

// canSubmitStatsTask reports whether the global scheduler still has room for a
// new stats task. The pending queue is shared by every task type, so the count is
// scoped to stats work: an index or compaction backlog must not starve text-index
// and JSON-shredding submission. Stats tasks waiting on a retry backoff are
// counted, because they still occupy queue depth. Discovery re-runs on every
// TaskCheckInterval tick, so a segment skipped here is picked up again once the
// stats queue drains.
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

func (si *Inspector) triggerTextStatsTask() {
	collections := si.mt.GetCollections()
	for _, collection := range collections {
		if collection == nil || !si.mt.IsFrozenCollectionBuildAllowed(collection.ID, collection.Schema) {
			continue
		}
		if !si.canSubmitStatsTask(indexpb.StatsSubJob_TextIndexJob) {
			return
		}
		needTriggerFieldIDs := statsTaskFieldIDs(collection.Schema, indexpb.StatsSubJob_TextIndexJob)
		// needDoTextIndex is false for every segment once there is no field to
		// index, so skip the collection before scanning all of its segments.
		if len(needTriggerFieldIDs) == 0 {
			continue
		}
		allowUnsorted := collection.IsExternal()
		segments := si.mt.SelectSegments(si.ctx, meta.WithCollection(collection.ID), meta.SegmentFilterFunc(func(seg *meta.SegmentInfo) bool {
			if !meta.NeedDoTextIndex(seg, needTriggerFieldIDs, allowUnsorted) {
				return false
			}
			// A segment whose task is already in meta must not be re-submitted;
			// filtering it out here keeps the per-tick work proportional to the
			// segments that still need a task instead of to all of them.
			// Note this runs under meta.segMu.RLock, so keep it to a map read.
			return !si.statsTaskMeta.HasStatsTask(seg.GetID(), indexpb.StatsSubJob_TextIndexJob)
		}))

		resources := []*internalpb.FileResourceInfo{}
		var err error
		if fileresource.IsRefMode(paramtable.Get().CommonCfg.DNFileResourceMode.GetValue()) &&
			len(collection.Schema.GetFileResourceIds()) > 0 {
			resources, err = si.mt.GetFileResources(si.ctx, collection.Schema.GetFileResourceIds()...)
			if err != nil {
				mlog.Warn(si.ctx, "get file resources for collection failed, wait for retry", mlog.FieldCollectionID(collection.ID), mlog.Err(err))
				continue
			}
		}

		for _, segment := range segments {
			if !si.canSubmitStatsTask(indexpb.StatsSubJob_TextIndexJob) {
				return
			}
			if err := si.SubmitStatsTask(segment.GetID(), segment.GetID(), indexpb.StatsSubJob_TextIndexJob, true, resources); err != nil {
				mlog.Warn(si.ctx, "create stats task with text index for segment failed, wait for retry",
					mlog.FieldSegmentID(segment.GetID()), mlog.Err(err))
				continue
			}
		}
	}
}

func (si *Inspector) triggerJSONKeyIndexStatsTask() {
	if jsonShreddingDisabledByDeprecatedConfig() {
		mlog.RatedWarn(si.ctx, rate.Limit(0.1), "skip JSON key index stats task, dataCoord.jsonShreddingTriggerCount is set to 0",
			mlog.String("suggestion", "set common.enabledJSONShredding to false instead"))
		return
	}
	collections := si.mt.GetCollections()
	for _, collection := range collections {
		if collection == nil || !meta.IsJSONKeyStatsEnabled() || !si.mt.IsFrozenCollectionBuildAllowed(collection.ID, collection.Schema) {
			continue
		}
		if !si.canSubmitStatsTask(indexpb.StatsSubJob_JsonKeyIndexJob) {
			return
		}
		needTriggerFieldIDs := make([]UniqueID, 0)
		for _, field := range typeutil.GetAllFieldSchemas(collection.Schema) {
			if typeutil.IsJSONType(field.GetDataType()) {
				needTriggerFieldIDs = append(needTriggerFieldIDs, field.GetFieldID())
			}
		}
		// Same as the text loop: no field to shred means no candidate segment,
		// which also short-circuits every collection once JSON shredding is off.
		if len(needTriggerFieldIDs) == 0 {
			continue
		}
		allowUnsorted := collection.IsExternal()
		segments := si.mt.SelectSegments(si.ctx, meta.WithCollection(collection.ID), meta.SegmentFilterFunc(func(seg *meta.SegmentInfo) bool {
			if collection.IsExternal() && !meta.CanBuildExternalJSONKeyIndex(seg) {
				return false
			}
			if !meta.NeedDoJSONKeyIndex(seg, needTriggerFieldIDs, allowUnsorted) {
				return false
			}
			return !si.statsTaskMeta.HasStatsTask(seg.GetID(), indexpb.StatsSubJob_JsonKeyIndexJob)
		}))
		for _, segment := range segments {
			if !si.canSubmitStatsTask(indexpb.StatsSubJob_JsonKeyIndexJob) {
				return
			}
			if err := si.SubmitStatsTask(segment.GetID(), segment.GetID(), indexpb.StatsSubJob_JsonKeyIndexJob, true, nil); err != nil {
				mlog.Warn(si.ctx, "create stats task with json key index for segment failed, wait for retry:",
					mlog.FieldSegmentID(segment.GetID()), mlog.Err(err))
				continue
			}
		}
	}
}

func (si *Inspector) triggerBM25StatsTask() {
	// BM25 stats tasks are not docked yet, so every collection would be scanned
	// for nothing. Drop out before touching the segment meta at all.
	if !si.enableBM25() {
		return
	}
	collections := si.mt.GetCollections()
	for _, collection := range collections {
		if collection == nil || collection.IsExternal() {
			continue
		}
		if !si.canSubmitStatsTask(indexpb.StatsSubJob_BM25Job) {
			return
		}
		needTriggerFieldIDs := make([]UniqueID, 0)
		for _, field := range collection.Schema.GetFields() {
			// TODO: docking bm25 stats task
			if si.enableBM25() {
				needTriggerFieldIDs = append(needTriggerFieldIDs, field.GetFieldID())
			}
		}
		segments := si.mt.SelectSegments(si.ctx, meta.WithCollection(collection.ID), meta.SegmentFilterFunc(func(seg *meta.SegmentInfo) bool {
			if !seg.GetIsSorted() && !seg.GetIsSortedByNamespace() {
				return false
			}
			if !needDoBM25(seg, needTriggerFieldIDs) {
				return false
			}
			return !si.statsTaskMeta.HasStatsTask(seg.GetID(), indexpb.StatsSubJob_BM25Job)
		}))

		for _, segment := range segments {
			if !si.canSubmitStatsTask(indexpb.StatsSubJob_BM25Job) {
				return
			}
			if err := si.SubmitStatsTask(segment.GetID(), segment.GetID(), indexpb.StatsSubJob_BM25Job, true, nil); err != nil {
				mlog.Warn(si.ctx, "create stats task with bm25 for segment failed, wait for retry",
					mlog.FieldSegmentID(segment.GetID()), mlog.Err(err))
				continue
			}
		}
	}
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
				if si.mt != nil && si.mt.HasActiveExternalRefresh != nil {
					if task := si.statsTaskMeta.GetStatsTask(taskID); task != nil &&
						task.GetState() == indexpb.JobState_JobStateFailed &&
						si.mt.HasActiveExternalRefresh(task.GetCollectionID()) {
						continue
					}
				}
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
	leave, ok := si.mt.FreezeGate.EnterProducer(originSegment.GetCollectionID())
	if !ok {
		return nil
	}
	defer leave()
	coll := si.getCollection(originSegment.GetCollectionID())
	if coll != nil && !si.mt.IsFrozenCollectionBuildAllowed(coll.ID, coll.Schema) {
		return nil
	}
	if coll != nil && coll.IsExternal() {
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
	// The trigger loops check admission before getting here; this guard covers
	// callers that reach the StatsInspector interface directly.
	if !si.canSubmitStatsTask(subJobType) {
		return nil
	}
	taskID, err := si.allocator.AllocID(context.Background())
	if err != nil {
		return err
	}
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
	if coll != nil && coll.Schema != nil && meta.SupportsFieldProjection(segment) && len(segment.GetBinlogs()) > 0 {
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
