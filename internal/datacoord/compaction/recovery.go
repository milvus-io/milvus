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

	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/task"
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
		if restored.GetType() == datapb.CompactionType_ClusteringCompaction {
			restored.State = datapb.CompactionTaskState_indexing
		}
	}
	restored.ResultSegments = meta.CompactionGroupResultIDs(group, t)
	task.SetTask(restored)
	c.meta.SetSegmentsCompacting(context.TODO(), t.GetInputSegments(), true)
	return task, nil
}

// isDispatchedObsoleteTask reports whether a non-cleaned obsolete task may
// still hold worker-side state (DataNode compaction entry via NodeID or analyze
// entry via AnalyzeTaskID), regardless of persisted state (executing, analyzing,
// failed, timeout, completed, or Clustering pipelining).
func isDispatchedObsoleteTask(t *datapb.CompactionTask) bool {
	if t == nil || ctask.IsCompactionTaskCleaned(t) {
		return false
	}
	return t.GetNodeID() > 0 || (t.GetType() == datapb.CompactionType_ClusteringCompaction && t.GetAnalyzeTaskID() > 0)
}

// enqueueAnalyzePendingDropIfNeeded registers any terminal AnalyzeTask
// (Finished/Failed) that still retains a positive NodeID after restart into
// analyzeScheduler via EnqueuePendingDrop. AnalyzeInspector skips terminal
// tasks, so without this registration a crash between FinishTask and DropAnalyze
// would allow the parent Clustering task to clean up and delete the AnalyzeTask
// record while leaking the DataNode entry.
func (c *Inspector) enqueueAnalyzePendingDropIfNeeded(taskProto *datapb.CompactionTask) {
	if taskProto.GetType() != datapb.CompactionType_ClusteringCompaction {
		return
	}
	analyzeID := taskProto.GetAnalyzeTaskID()
	if analyzeID <= 0 || c.analyzeMeta == nil || c.analyzeScheduler == nil {
		return
	}
	at := c.analyzeMeta.GetTask(analyzeID)
	if at == nil || at.GetNodeID() <= 0 {
		return
	}
	if at.GetState() != indexpb.JobState_JobStateFinished &&
		at.GetState() != indexpb.JobState_JobStateFailed {
		return
	}
	analyzeTask := analyze.NewAnalyzeTask(proto.Clone(at).(*indexpb.AnalyzeTask), c.meta, c.analyzeMeta)
	if remover, ok := c.analyzeScheduler.(task.PendingTaskRemover); ok {
		remover.EnqueuePendingDrop(analyzeTask)
	}
}

func (c *Inspector) LoadMeta() error {
	triggers := c.compactionTaskMeta.GetCompactionTasks()
	var failedTasks []*datapb.CompactionTask
	for _, tasks := range triggers {
		for _, taskProto := range tasks {
			if ctask.IsCompactionTaskCleaned(taskProto) {
				mlog.Info(context.TODO(), "compactionInspector loadMeta abandon compactionTask",
					mlog.Int64("planID", taskProto.GetPlanID()),
					mlog.String("type", taskProto.GetType().String()),
					mlog.String("state", taskProto.GetState().String()))
				continue
			}

			t, err := c.recoverCompactionTask(taskProto)
			if err != nil {
				// Invalid or obsolete plans can be discarded, but a recovery
				// failure must not erase the durable task or start scheduling
				// with an unverified group lineage.
				if !errors.Is(err, merr.ErrIllegalCompactionPlan) &&
					!errors.Is(err, merr.ErrCompactionPlanConflict) &&
					!errors.Is(err, merr.ErrSegmentNotFound) &&
					!errors.Is(err, merr.ErrCompactionBlocked) {
					return errors.Wrapf(err, "recover compaction task %d", taskProto.GetPlanID())
				}
				// P2-2: A non-clustering task already in completed or meta_saved has
				// durably committed its segment mutation; failing claim on restart is
				// expected because the compaction itself replaced its inputs. Never
				// downgrade it to failed: promote to completed, confirm worker Drop
				// if NodeID > 0 (without re-querying), and persist cleaned/completed
				// with ownsSegmentLocks=false.
				if taskProto.GetType() != datapb.CompactionType_ClusteringCompaction &&
					(taskProto.GetState() == datapb.CompactionTaskState_completed ||
						taskProto.GetState() == datapb.CompactionTaskState_meta_saved) {
					if cleanupTask, buildErr := c.newCompactionTask(taskProto); buildErr == nil {
						promoted := cleanupTask.ShadowClone(ctask.PromotePublishedCompleted())
						if promoted.GetEndTime() == 0 {
							promoted.EndTime = time.Now().Unix()
						}
						cleanupTask.SetTask(promoted)
						mlog.Info(context.TODO(), "compactionInspector loadMeta already-published non-clustering compactionTask, preserving completed and confirming drop",
							mlog.Int64("planID", taskProto.GetPlanID()),
							mlog.String("type", taskProto.GetType().String()),
							mlog.String("state", taskProto.GetState().String()),
							mlog.FieldNodeID(taskProto.GetNodeID()),
							mlog.Err(err),
						)
						if taskProto.GetNodeID() > 0 && c.scheduler != nil {
							if remover, ok := c.scheduler.(task.PendingTaskRemover); ok {
								remover.EnqueuePendingDrop(cleanupTask)
							} else {
								c.scheduler.Enqueue(cleanupTask)
							}
						}
						c.enqueueTrackedCanceled([]ctask.CompactionTask{cleanupTask}, false)
						continue
					}
				}
				if isDispatchedObsoleteTask(taskProto) && c.scheduler != nil {
					if cleanupTask, buildErr := c.newCompactionTask(taskProto); buildErr == nil {
						if cancelable, ok := cleanupTask.(task.Cancelable); ok {
							cancelable.Cancel()
						}
						if verifier, ok := cleanupTask.(ctask.RestartDropVerifier); ok {
							verifier.MarkRestartVerifyDrop()
						}
						if taskProto.GetType() == datapb.CompactionType_ClusteringCompaction {
							c.enqueueAnalyzePendingDropIfNeeded(taskProto)
							if analyzeID := taskProto.GetAnalyzeTaskID(); analyzeID > 0 {
								if remover, ok := c.analyzeScheduler.(task.PendingTaskRemover); ok {
									remover.CancelTask(analyzeID)
								}
							}
						}
						mlog.Info(context.TODO(), "compactionInspector loadMeta obsolete dispatched compactionTask, tracking for worker drop",
							mlog.Int64("planID", taskProto.GetPlanID()),
							mlog.String("type", taskProto.GetType().String()),
							mlog.String("state", taskProto.GetState().String()),
							mlog.FieldNodeID(taskProto.GetNodeID()),
							mlog.Int64("analyzeTaskID", taskProto.GetAnalyzeTaskID()),
							mlog.Err(err),
						)
						c.scheduler.Enqueue(cleanupTask)
						c.enqueueTrackedCanceled([]ctask.CompactionTask{cleanupTask}, false)
						continue
					}
				}
				mlog.Info(context.TODO(), "compactionInspector loadMeta obsolete compactionTask, defer cleanup",
					mlog.Int64("planID", taskProto.GetPlanID()),
					mlog.String("type", taskProto.GetType().String()),
					mlog.String("state", taskProto.GetState().String()),
					mlog.Err(err),
				)
				failedTasks = append(failedTasks, taskProto)
				continue
			}
			c.enqueueAnalyzePendingDropIfNeeded(taskProto)
			if t.NeedReAssignNodeID() {
				if err = c.submitTask(t); err != nil {
					mlog.Info(context.TODO(), "compactionInspector loadMeta submit task failed, defer cleanup",
						mlog.Int64("planID", taskProto.GetPlanID()),
						mlog.String("type", taskProto.GetType().String()),
						mlog.String("state", taskProto.GetState().String()),
						mlog.Err(err),
					)
					failedTasks = append(failedTasks, taskProto)
					continue
				}
				mlog.Info(context.TODO(), "compactionInspector loadMeta submitTask",
					mlog.Int64("planID", t.GetTaskProto().GetPlanID()),
					mlog.Int64("triggerID", t.GetTaskProto().GetTriggerID()),
					mlog.FieldCollectionID(t.GetTaskProto().GetCollectionID()),
					mlog.String("type", taskProto.GetType().String()),
					mlog.String("state", t.GetTaskProto().GetState().String()))
			} else {
				restoredProto := t.GetTaskProto()
				restoredState := restoredProto.GetState()
				switch {
				case restoredProto.GetNodeID() > 0 &&
					(restoredState == datapb.CompactionTaskState_failed ||
						restoredState == datapb.CompactionTaskState_timeout) &&
					c.scheduler != nil:
					// P1-2: Normal claimable recovery of a failed/timeout task
					// that still carries NodeID > 0 (e.g. crash before worker
					// Drop confirmed). Verify the DataNode reached terminal state
					// and confirm DropTaskOnWorkerWithError while keeping
					// ownsSegmentLocks=true so Clean() unlocks segments after Drop.
					if cancelable, ok := t.(task.Cancelable); ok {
						cancelable.Cancel()
					}
					if verifier, ok := t.(ctask.RestartDropVerifier); ok {
						verifier.MarkRestartVerifyDrop()
					}
					c.scheduler.Enqueue(t)
					c.enqueueTrackedCanceled([]ctask.CompactionTask{t}, true)
					mlog.Info(context.TODO(), "compactionInspector loadMeta restore failed/timeout task for worker drop verification",
						mlog.Int64("planID", restoredProto.GetPlanID()),
						mlog.Int64("triggerID", restoredProto.GetTriggerID()),
						mlog.FieldCollectionID(restoredProto.GetCollectionID()),
						mlog.FieldNodeID(restoredProto.GetNodeID()),
						mlog.String("type", taskProto.GetType().String()),
						mlog.String("state", restoredState.String()))
				case restoredProto.GetNodeID() > 0 &&
					(restoredState == datapb.CompactionTaskState_meta_saved ||
						restoredState == datapb.CompactionTaskState_indexing ||
						restoredState == datapb.CompactionTaskState_statistic ||
						restoredState == datapb.CompactionTaskState_completed):
					// P1-2: Post-result task still carrying NodeID > 0 (crash
					// between result commit and confirmed worker Drop). Keep
					// advancing business state in executingTasks while scheduling
					// a confirmed DropTaskOnWorkerWithError without re-querying.
					c.restoreTaskWithPendingDrop(t)
					mlog.Info(context.TODO(), "compactionInspector loadMeta restoreTaskWithPendingDrop",
						mlog.Int64("planID", restoredProto.GetPlanID()),
						mlog.Int64("triggerID", restoredProto.GetTriggerID()),
						mlog.FieldCollectionID(restoredProto.GetCollectionID()),
						mlog.FieldNodeID(restoredProto.GetNodeID()),
						mlog.String("type", taskProto.GetType().String()),
						mlog.String("state", restoredState.String()))
				default:
					c.restoreTask(t)
					mlog.Info(context.TODO(), "compactionInspector loadMeta restoreTask",
						mlog.Int64("planID", restoredProto.GetPlanID()),
						mlog.Int64("triggerID", restoredProto.GetTriggerID()),
						mlog.FieldCollectionID(restoredProto.GetCollectionID()),
						mlog.String("type", taskProto.GetType().String()),
						mlog.String("state", restoredState.String()))
				}
			}
		}
	}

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
