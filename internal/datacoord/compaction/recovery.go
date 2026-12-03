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
	"slices"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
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
	if (!isGlobalClusteringTask(t) && !isClusterMaintenance(t)) || !group.HasCluster() || !group.Cluster.AwaitingOutputs {
		restored.ResultSegments = meta.CompactionGroupResultIDs(group, t)
	}
	switch restored.GetState() {
	case datapb.CompactionTaskState_failed, datapb.CompactionTaskState_timeout, datapb.CompactionTaskState_completed:
		// Keep terminal decisions so Clean can abort unpublished output.
	default:
		switch {
		case isClusterMaintenance(t) && group.HasCluster():
			switch group.State {
			case model.SegmentChangeStateAborted, model.SegmentChangeStateFailed:
				restored.State = datapb.CompactionTaskState_failed
			case model.SegmentChangeStateCommitted:
				restored.State = datapb.CompactionTaskState_completed
			}
		case isGlobalClusteringTask(t) && group.HasCluster():
			switch {
			case group.State == model.SegmentChangeStateAborted || group.State == model.SegmentChangeStateFailed:
				restored.State = datapb.CompactionTaskState_failed
			case group.Cluster.AwaitingOutputs: // Keep the worker checkpoint, including a partially materialized replay.
			case group.Cluster.Finalized || group.State == model.SegmentChangeStateCommitted:
				restored.State = datapb.CompactionTaskState_indexing
			default:
				restored.State = datapb.CompactionTaskState_statistic
			}
			if !group.Cluster.AwaitingOutputs {
				restored.TmpSegments = append([]int64(nil), group.InitialSegmentIDs...)
			}
		case t.GetType() == datapb.CompactionType_ClusteringCompaction:
			restored.State = datapb.CompactionTaskState_indexing
		default:
			restored.State = datapb.CompactionTaskState_meta_saved
		}
	}
	task.SetTask(restored)
	if !group.ClusterDropped() && len(t.GetInputSegments()) > 0 {
		c.meta.SetSegmentsCompacting(context.TODO(), t.GetInputSegments(), true)
	}
	return task, nil
}

// Previously deployed coordinators could persist multiple queued producers on
// disjoint L1 inputs. Restore publishers and assigned jobs before considering
// unstarted candidates in admission order. Never discard a job with a group.
func (c *Inspector) clusterRecoveryOrder(triggers map[int64][]*datapb.CompactionTask) (established, waiting []*datapb.CompactionTask, durable map[clusterLabel]bool, err error) {
	counts := make(map[clusterLabel]int)
	for _, tasks := range triggers {
		for _, p := range tasks {
			if clusterProducer(p) && !ctask.IsCompactionTaskCleaned(p) {
				counts[labelOf(p)]++
			}
		}
	}
	durable = make(map[clusterLabel]bool)
	owners := make(map[int64]bool)
	running := make(map[clusterLabel]int64)
	for _, o := range c.durableClusterOwners() {
		durable[clusterLabel{o.PartitionID, o.Channel}] = true
		owners[o.PlanID] = true
	}
	for _, tasks := range triggers {
		for _, p := range tasks {
			pending := clusterProducer(p) && p.GetState() == datapb.CompactionTaskState_pipelining &&
				(p.GetNodeID() == 0 || p.GetNodeID() == meta.NullNodeID) && !owners[p.GetPlanID()]
			scope := labelOf(p)
			if clusterProducer(p) && !ctask.IsCompactionTaskCleaned(p) && counts[scope] > 1 {
				g, e := c.meta.GetCompactionChangeGroup(p)
				if e != nil {
					return nil, nil, nil, e
				}
				pending = pending && g == nil
				terminal := p.GetState() == datapb.CompactionTaskState_completed || p.GetState() == datapb.CompactionTaskState_failed ||
					p.GetState() == datapb.CompactionTaskState_timeout || (g != nil && g.IsTerminal())
				if !pending && !terminal {
					// Discard only an unassigned plan without a publication. Two
					// dispatched owners must never be replayed against the same R.
					if prior, ok := running[scope]; ok {
						return nil, nil, nil, merr.WrapErrDataIntegrityMsg("conflicting dispatched global compactions %d and %d", prior, p.GetPlanID())
					}
					running[scope] = p.GetPlanID()
				}
			}
			if pending {
				waiting = append(waiting, p)
			} else {
				established = append(established, p)
			}
		}
	}
	slices.SortFunc(waiting, admissionOrder)
	return established, waiting, durable, nil
}

type clusterLabel struct {
	partition int64
	channel   string
}

func labelOf(p *datapb.CompactionTask) clusterLabel {
	return clusterLabel{p.GetPartitionID(), p.GetChannel()}
}

func (c *Inspector) LoadMeta() error {
	established, waiting, durable, err := c.clusterRecoveryOrder(c.compactionTaskMeta.GetCompactionTasks())
	if err != nil {
		return errors.Wrap(err, "recover global compaction ownership")
	}
	var failedTasks []*datapb.CompactionTask
	for pass, tasks := range [2][]*datapb.CompactionTask{established, waiting} {
		for _, task := range tasks {
			if ctask.IsCompactionTaskCleaned(task) {
				mlog.Info(context.TODO(), "compactionInspector loadMeta abandon compactionTask",
					mlog.Int64("planID", task.GetPlanID()),
					mlog.String("type", task.GetType().String()),
					mlog.String("state", task.GetState().String()))
				continue
			}

			if pass == 1 && (durable[labelOf(task)] || c.compactionTaskMeta.HasClusterProducer(task.GetPartitionID(), task.GetChannel())) {
				// No input has been claimed in this process for this plan. Mark it
				// cleaned directly so neither release nor retry touches the winner.
				done := proto.Clone(task).(*datapb.CompactionTask)
				done.State = datapb.CompactionTaskState_cleaned
				done.FailReason = "superseded by an admitted global producer during recovery"
				done.EndTime = time.Now().Unix()
				if err := c.compactionTaskMeta.SaveCompactionTask(context.TODO(), done); err != nil {
					return errors.Wrapf(err, "retire superseded global compaction %d", task.GetPlanID())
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
			switch {
			case clusterProducer(task):
				c.compactionTaskMeta.AdmitClusterProducer(task, true)
			case isConcurrentClusterShuffle(task):
				c.compactionTaskMeta.TrackClusterShuffle(task)
			case isClusterMaintenance(task):
				c.compactionTaskMeta.AdmitClusterMaintenance(task, true)
			}
			if t.NeedReAssignNodeID() {
				// This task already owns its durable admission. A reduced
				// configured capacity cannot discard its inputs or its group.
				c.enqueuePending(t, true)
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
