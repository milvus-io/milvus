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
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// recoverCompactionTask reconciles a persisted task with its durable output
// group before the scheduler can query or resubmit work to a DataNode.
func (c *Inspector) recoverCompactionTask(t *datapb.CompactionTask) (ctask.CompactionTask, error) {
	task, err := c.newCompactionTask(t)
	if err != nil {
		return nil, err
	}
	group, err := c.meta.GetCompactionChangeGroup(t)
	if err != nil {
		return nil, err
	}
	if group == nil {
		// No output transaction exists yet. Retain the original input and
		// snapshot validation, including admission of unfinished inner sorts.
		// Do not apply the new-task L0 exclusion here: executing L0 tasks must
		// remain tracked, and schedule() handles stale queued L0 tasks.
		if err := c.claimCompactionInputs(t); err != nil {
			return nil, err
		}
		c.seedRecoveredClusterTracking(t, nil)
		return task, nil
	}

	// The durable transaction already owns its parents. Reconstruct the
	// checkpoint instead of claiming them again or rerunning the worker.
	restored := proto.Clone(t).(*datapb.CompactionTask)
	switch restored.GetState() {
	case datapb.CompactionTaskState_failed, datapb.CompactionTaskState_timeout, datapb.CompactionTaskState_completed:
		// Keep terminal decisions so Clean can abort unpublished output.
	default:
		restored.State = datapb.CompactionTaskState_meta_saved
		if restored.GetType() == datapb.CompactionType_ClusterShuffleCompaction {
			restored.State = datapb.CompactionTaskState_indexing
		}
	}
	restored.ResultSegments = meta.CompactionGroupResultIDs(group, t)
	task.SetTask(restored)
	c.meta.SetSegmentsCompacting(context.TODO(), t.GetInputSegments(), true)
	c.seedRecoveredClusterTracking(restored, group)
	return task, nil
}

func (c *Inspector) seedRecoveredClusterTracking(t *datapb.CompactionTask, group *model.SegmentChangeGroup) {
	if t == nil {
		return
	}
	isTerminal := t.GetState() == datapb.CompactionTaskState_completed ||
		t.GetState() == datapb.CompactionTaskState_failed ||
		t.GetState() == datapb.CompactionTaskState_timeout ||
		t.GetState() == datapb.CompactionTaskState_cleaned
	if isTerminal && (group == nil || group.IsTerminal()) {
		return
	}
	if t.GetType() == datapb.CompactionType_ClusterShuffleCompaction && c.compactionTaskMeta != nil {
		c.compactionTaskMeta.TrackClusterShuffle(resolveShuffleTaskScope(t), t.GetPlanID(), t.GetTargetClusterGroupIds()...)
	}
	c.registerClusterInflight(t, group)
}

func (c *Inspector) seedRecoveredStagedGroupsInflight() {
	fullMeta, ok := c.meta.(*meta.Meta)
	if !ok || fullMeta == nil {
		return
	}
	for _, owner := range fullMeta.ActiveClusterShuffleOwners() {
		if owner.Scope == nil || owner.PlanID <= 0 {
			continue
		}
		if g := fullMeta.GetSegmentChangeGroup(context.Background(), owner.Scope.GetCollectionId(), owner.PlanID); g != nil && !g.IsTerminal() {
			if g.HasCluster() && g.Cluster.BaseSnapshotVersion > 0 {
				fullMeta.DeltaLedger().RegisterInflight(owner.Scope, owner.PlanID, g.Cluster.BaseSnapshotVersion)
			}
		}
	}
}

func (c *Inspector) LoadMeta() error {
	triggers := c.compactionTaskMeta.GetCompactionTasks()
	var failedTasks []*datapb.CompactionTask
	for _, tasks := range triggers {
		for _, task := range tasks {
			if ctask.IsCompactionTaskCleaned(task) {
				mlog.Info(context.TODO(), "compactionInspector loadMeta abandon compactionTask",
					mlog.Int64("planID", task.GetPlanID()),
					mlog.String("type", task.GetType().String()),
					mlog.String("state", task.GetState().String()))
				continue
			}
			if task.GetType() == datapb.CompactionType_ClusteringCompaction {
				if err := c.retireLegacyClusteringCompactionTask(context.TODO(), task); err != nil {
					return errors.Wrapf(err, "retire legacy clustering compaction task %d", task.GetPlanID())
				}
				continue
			}

			t, err := c.recoverCompactionTask(task)
			if err != nil {
				// Invalid or obsolete plans can be discarded, but a recovery
				// failure must not erase the durable task or start scheduling
				// with an unverified group lineage.
				if !errors.Is(err, merr.ErrIllegalCompactionPlan) &&
					!errors.Is(err, merr.ErrCompactionPlanConflict) &&
					!errors.Is(err, merr.ErrSegmentNotFound) &&
					!errors.Is(err, merr.ErrCompactionBlocked) {
					return errors.Wrapf(err, "recover compaction task %d", task.GetPlanID())
				}
				mlog.Info(context.TODO(), "compactionInspector loadMeta obsolete compactionTask, defer cleanup",
					mlog.Int64("planID", task.GetPlanID()),
					mlog.String("type", task.GetType().String()),
					mlog.String("state", task.GetState().String()),
					mlog.Err(err),
				)
				failedTasks = append(failedTasks, task)
				continue
			}
			if t.NeedReAssignNodeID() {
				if err = c.submitTaskWithCap(t, true); err != nil {
					mlog.Info(context.TODO(), "compactionInspector loadMeta submit task failed, defer cleanup",
						mlog.Int64("planID", task.GetPlanID()),
						mlog.String("type", task.GetType().String()),
						mlog.String("state", task.GetState().String()),
						mlog.Err(err),
					)
					failedTasks = append(failedTasks, task)
					continue
				}
				mlog.Info(context.TODO(), "compactionInspector loadMeta submitTask",
					mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
					mlog.Int64("triggerID", t.GetTaskProto().GetTriggerID()),
					mlog.FieldCollectionID(t.GetTaskProto().GetCollectionID()),
					mlog.String("type", task.GetType().String()),
					mlog.String("state", t.GetTaskProto().GetState().String()))
			} else {
				c.restoreTask(t)
				mlog.Info(context.TODO(), "compactionInspector loadMeta restoreTask",
					mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
					mlog.Int64("triggerID", t.GetTaskProto().GetTriggerID()),
					mlog.FieldCollectionID(t.GetTaskProto().GetCollectionID()),
					mlog.String("type", task.GetType().String()),
					mlog.String("state", t.GetTaskProto().GetState().String()))
			}
		}
	}

	c.seedRecoveredStagedGroupsInflight()
	if len(failedTasks) > 0 {
		c.stopWg.Add(1)
		go c.cleanupFailedCompactionTasks(failedTasks)
	}
	return nil
}

func (c *Inspector) cleanupFailedCompactionTasks(tasks []*datapb.CompactionTask) {
	defer c.stopWg.Done()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-c.stopCh:
			cancel()
		case <-ctx.Done():
		}
	}()

	total := len(tasks)
	mlog.Info(ctx, "start cleaning up failed compaction tasks", mlog.Int("total", total))
	cleaned := 0
	for _, task := range tasks {
		select {
		case <-ctx.Done():
			mlog.Info(ctx, "failed compaction task cleanup aborted",
				mlog.Int("cleaned", cleaned),
				mlog.Int("remaining", total-cleaned))
			return
		default:
		}
		if err := c.compactionTaskMeta.DropCompactionTask(ctx, task); err != nil {
			mlog.Warn(ctx, "drop failed compaction task failed",
				mlog.Int64("planID", task.GetPlanID()), mlog.Err(err))
			continue
		}
		cleaned++
	}
	mlog.Info(ctx, "failed compaction task cleanup finished",
		mlog.Int("cleaned", cleaned),
		mlog.Int("total", total))
}

// retireLegacyClusteringCompactionTask safely rolls back any pre-upgrade non-completed
// CompactionType_ClusteringCompaction task during rolling upgrade while keeping already-committed
// historical replacements durable and aging the task out via CompactionTaskState_cleaned.
func (c *Inspector) retireLegacyClusteringCompactionTask(ctx context.Context, task *datapb.CompactionTask) error {
	if task == nil {
		return nil
	}
	group, err := c.meta.GetCompactionChangeGroup(task)
	if err != nil {
		return err
	}

	retired := proto.Clone(task).(*datapb.CompactionTask)
	nowUnix := time.Now().Unix()
	if retired.GetEndTime() == 0 {
		retired.EndTime = nowUnix
	}

	if (group != nil && group.State == model.SegmentChangeStateCommitted) ||
		task.GetState() == datapb.CompactionTaskState_completed {
		if group != nil {
			retired.ResultSegments = meta.CompactionGroupResultIDs(group, task)
		} else if len(task.GetInputSegments()) > 0 {
			var ops []meta.UpdateOperator
			for _, segID := range task.GetInputSegments() {
				ops = append(ops, meta.UpdateStatusOperator(segID, commonpb.SegmentState_Dropped))
			}
			if err := c.meta.UpdateSegmentsInfo(ctx, ops...); err != nil {
				return err
			}
		}
		retired.State = datapb.CompactionTaskState_cleaned
		if err := c.compactionTaskMeta.SaveCompactionTask(ctx, retired); err != nil {
			return err
		}
		c.meta.SetSegmentsCompacting(ctx, task.GetInputSegments(), false)
		return nil
	}

	const retireReason = "legacy clustering compaction retired on upgrade"
	if group != nil && !group.IsTerminal() {
		if err := c.meta.AbortProducerChange(ctx, group, retireReason); err != nil {
			return err
		}
	} else if group == nil {
		var ops []meta.UpdateOperator
		hasResultSegments := len(task.GetResultSegments()) > 0
		for _, segID := range task.GetResultSegments() {
			ops = append(ops, meta.UpdateStatusOperator(segID, commonpb.SegmentState_Dropped))
		}
		for _, segID := range task.GetTmpSegments() {
			ops = append(ops, meta.UpdateStatusOperator(segID, commonpb.SegmentState_Dropped))
			if !hasResultSegments {
				toSegments, _ := c.meta.GetCompactionTo(segID)
				for _, toSeg := range toSegments {
					ops = append(ops, meta.UpdateStatusOperator(toSeg.GetID(), commonpb.SegmentState_Dropped))
				}
			}
		}
		if len(ops) > 0 {
			if err := c.meta.UpdateSegmentsInfo(ctx, ops...); err != nil {
				return err
			}
		}
		if c.partitionStatsCleaner != nil && task.GetPlanID() > 0 {
			_ = c.partitionStatsCleaner.CleanPartitionStatsInfo(ctx, &datapb.PartitionStatsInfo{
				CollectionID: task.GetCollectionID(),
				PartitionID:  task.GetPartitionID(),
				VChannel:     task.GetChannel(),
				Version:      task.GetPlanID(),
				SegmentIDs:   task.GetResultSegments(),
			})
		}
	}

	if task.GetAnalyzeTaskID() > 0 && c.analyzeMeta != nil {
		if at := c.analyzeMeta.GetTask(task.GetAnalyzeTaskID()); at != nil &&
			at.GetState() != indexpb.JobState_JobStateFinished &&
			at.GetState() != indexpb.JobState_JobStateFailed {
			_ = c.analyzeMeta.UpdateState(task.GetAnalyzeTaskID(), indexpb.JobState_JobStateFailed, retireReason)
		}
	}

	retired.State = datapb.CompactionTaskState_cleaned
	if retired.GetFailReason() == "" {
		retired.FailReason = retireReason
	}
	if err := c.compactionTaskMeta.SaveCompactionTask(ctx, retired); err != nil {
		return err
	}
	c.meta.SetSegmentsCompacting(ctx, task.GetInputSegments(), false)
	mlog.Info(ctx, "retired pre-upgrade legacy clustering compaction task",
		mlog.Int64("planID", task.GetPlanID()),
		mlog.String("prevState", task.GetState().String()))
	return nil
}
