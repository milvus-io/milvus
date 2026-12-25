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

package bulkimport

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	importcommon "github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/internal/util/importutilv2/parquet"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ ImportTask = (*preImportV3Task)(nil)

// preImportV3Task is the Import V3 count-only preimport control record. It runs
// before the reshard stage so the primary can allocate exact per-file ID ranges
// from the exact row counts, instead of sizing files at broadcast. It does no
// hashing and carries no hashed bucket stats.
type preImportV3Task struct {
	task atomic.Pointer[datapb.PreImportTaskV3]
	mode atomic.Pointer[preImportMode]

	importMeta ImportMeta
	meta       *meta.Meta
	tr         *timerecord.TimeRecorder
	times      *taskcommon.Times
	retryTimes int64
}

func newPreImportTaskV3(p *datapb.PreImportTaskV3, importMeta ImportMeta, mt ...*meta.Meta) *preImportV3Task {
	t := &preImportV3Task{
		importMeta: importMeta,
		tr:         newTaskRecorder("preimport v3 task", p.GetCreatedTime()),
		times:      taskcommon.NewTimes(),
	}
	if len(mt) > 0 {
		t.meta = mt[0]
	}
	t.task.Store(p)
	return t
}

func (p *preImportV3Task) GetJobID() int64 {
	return p.task.Load().GetJobId()
}

func (p *preImportV3Task) GetTaskID() int64 {
	return p.task.Load().GetTaskId()
}

func (p *preImportV3Task) GetCollectionID() int64 {
	return p.task.Load().GetCollectionId()
}

func (p *preImportV3Task) GetNodeID() int64 {
	return p.task.Load().GetNodeId()
}

func (p *preImportV3Task) GetState() datapb.ImportTaskStateV2 {
	return p.task.Load().GetState()
}

func (p *preImportV3Task) GetReason() string {
	return p.task.Load().GetReason()
}

// GetFileStats returns nil: this task carries the V3-shaped stats readable via
// GetV3FileStats. It exists only to satisfy the generic ImportTask accessor.
func (p *preImportV3Task) GetFileStats() []*datapb.ImportFileStats {
	return nil
}

func (p *preImportV3Task) GetV3FileStats() []*datapb.ImportV3FileStats {
	return p.task.Load().GetFileStats()
}

func (p *preImportV3Task) GetSnapshotPlanPath() string {
	return p.task.Load().GetSnapshotPlanPath()
}

func (p *preImportV3Task) GetRunID() int64 {
	return p.task.Load().GetRunId()
}

func (p *preImportV3Task) GetCreatedTime() string {
	return p.task.Load().GetCreatedTime()
}

func (p *preImportV3Task) GetCompleteTime() string {
	return p.task.Load().GetCompleteTime()
}

func (p *preImportV3Task) GetTaskType() taskcommon.Type {
	return taskcommon.PreImportV3
}

func (p *preImportV3Task) GetTaskState() taskcommon.State {
	return taskcommon.FromImportState(p.GetState())
}

// GetTaskSlot charges one legacy slot. Resource scheduling distinguishes
// metadata reads from full scans in GetTaskResource.
func (p *preImportV3Task) GetTaskSlot() int64 {
	return 1
}

// A pending scan has no decoded measurement. All files share one task budget.
func (p *preImportV3Task) GetTaskResource() taskcommon.Resource {
	mode := p.resolveMode()
	if mode.snapshot {
		return taskresource.PreImportV3Snapshot()
	}
	if mode.metadataOnly {
		if mode.hasParquet {
			// The ranged GET and Arrow destination coexist during the copy.
			return taskresource.PreImportV3Metadata(parquet.FooterMaxSize())
		}
		return taskresource.PreImportV3Metadata(0)
	}
	return taskresource.PreImportV3Scan(p.task.Load().GetSegmentTargetBytes())
}

type preImportMode struct {
	metadataOnly, hasParquet, snapshot bool
}

// Resolve the frozen input files, independent of any statistics returned
// by a previous attempt. Unresolved or mixed inputs keep the scan budget.
func (p *preImportV3Task) resolveMode() preImportMode {
	if mode := p.mode.Load(); mode != nil {
		return *mode
	}
	if p.importMeta == nil {
		return preImportMode{}
	}
	job := p.importMeta.GetJob(context.TODO(), p.GetJobID())
	if job == nil {
		return preImportMode{}
	}
	if importutilv2.IsSnapshotSource(job.GetOptions()) {
		resolved := preImportMode{metadataOnly: true, snapshot: true}
		p.mode.Store(&resolved)
		return resolved
	}
	files := preImportV3Files(p, job)
	if len(files) == 0 || len(files) != len(p.GetV3FileStats()) {
		return preImportMode{}
	}
	metadataOnly, hasParquet := importutilv2.PreImportV3Metadata(files, job.GetOptions())
	resolved := preImportMode{metadataOnly: metadataOnly, hasParquet: hasParquet}
	p.mode.Store(&resolved)
	return resolved
}

func (p *preImportV3Task) SetTaskTime(timeType taskcommon.TimeType, time time.Time) {
	p.times.SetTaskTime(timeType, time)
}

func (p *preImportV3Task) GetTaskTime(timeType taskcommon.TimeType) time.Time {
	return timeType.GetTaskTime(p.times)
}

func (p *preImportV3Task) GetTaskVersion() int64 {
	return p.retryTimes
}

func (p *preImportV3Task) setState(state datapb.ImportTaskStateV2) {
	p.task.Load().State = state
}

// fail marks the task Failed with its reason. The state machine's
// preImportingHandler propagates it to the job on the next tick, keeping the
// reason visible without the task wrapper writing the job state.
func (p *preImportV3Task) Fail(reason string) {
	if err := p.importMeta.UpdateTask(context.TODO(), p.GetTaskID(),
		UpdateState(datapb.ImportTaskStateV2_Failed), UpdateReason(reason)); err != nil {
		mlog.Warn(context.TODO(), "failed to mark preimport v3 task failed", WrapTaskLog(p, mlog.Err(err))...)
	}
}

func (p *preImportV3Task) setReason(reason string) {
	p.task.Load().Reason = reason
}

func (p *preImportV3Task) setCompleteTime(completeTime string) {
	p.task.Load().CompleteTime = completeTime
}

func (p *preImportV3Task) setNodeID(nodeID int64) {
	p.task.Load().NodeId = nodeID
}

func (p *preImportV3Task) setV3FileStats(fileStats []*datapb.ImportV3FileStats) {
	p.task.Load().FileStats = fileStats
	p.mode.Store(nil)
}

func (p *preImportV3Task) setSnapshotPlanPath(planPath string) {
	p.task.Load().SnapshotPlanPath = planPath
}

func (p *preImportV3Task) setRunID(runID int64) {
	p.task.Load().RunId = runID
}

func (p *preImportV3Task) CreateTaskOnWorker(nodeID int64, cluster session.Cluster, resource taskcommon.Resource) {
	mlog.Info(context.TODO(), "processing pending preimport v3 task...", WrapTaskLog(p)...)
	job := p.importMeta.GetJob(context.TODO(), p.GetJobID())
	if job == nil || job.GetState() == internalpb.ImportJobState_Failed || job.GetState() == internalpb.ImportJobState_Completed {
		return
	}
	req, err := AssemblePreImportV3Request(p, job)
	if err != nil {
		mlog.Warn(context.TODO(), "assemble preimport v3 request failed", WrapTaskLog(p, mlog.Err(err))...)
		if merr.IsRetryableErr(err) || merr.IsCanceledOrTimeout(err) {
			p.retryTimes++
			return
		}
		p.Fail(err.Error())
		return
	}
	req.ReadBasisBytes = taskresource.BoundedSegmentBasis(0, p.task.Load().GetSegmentTargetBytes())
	err = cluster.CreatePreImportV3(nodeID, req, req.GetTaskSlot(), resource)
	if err != nil {
		mlog.Warn(context.TODO(), "preimport v3 failed", WrapTaskLog(p, mlog.Err(err))...)
		// Raw transport errors are not terminal and retry; a deterministic
		// rejection fails the task.
		if importcommon.IsTerminalImportV3Err(err) {
			p.Fail(err.Error())
			return
		}
		if runID := p.GetRunID(); runID > 0 {
			_ = p.importMeta.UpdateTask(context.TODO(), p.GetTaskID(), UpdateRunID(runID+1))
		}
		p.retryTimes++
		return
	}
	err = p.importMeta.UpdateTask(context.TODO(), p.GetTaskID(),
		UpdateState(datapb.ImportTaskStateV2_InProgress),
		UpdateNodeID(nodeID))
	if err != nil {
		mlog.Warn(context.TODO(), "update import task failed", WrapTaskLog(p, mlog.Err(err))...)
		return
	}
	pendingDuration := p.GetTR().RecordSpan()
	metrics.ImportTaskLatency.WithLabelValues(metrics.ImportStagePending, p.GetType().String()).Observe(float64(pendingDuration.Milliseconds()))
	mlog.Info(
		context.TODO(),
		"preimport v3 task start to execute",
		WrapTaskLog(p, mlog.Int64("scheduledNodeID", nodeID), mlog.Duration("taskTimeCost/pending", pendingDuration))...)
}

func (p *preImportV3Task) QueryTaskOnWorker(cluster session.Cluster) {
	req := &datapb.QueryPreImportV3Request{
		JobId:  p.GetJobID(),
		TaskId: p.GetTaskID(),
	}
	resp, err := cluster.QueryPreImportV3(p.GetNodeID(), req)
	if err != nil || resp.GetState() == datapb.ImportTaskStateV2_Retry {
		retryActions := []UpdateAction{UpdateState(datapb.ImportTaskStateV2_Pending)}
		if runID := p.GetRunID(); runID > 0 {
			if p.GetNodeID() != meta.NullNodeID {
				_ = cluster.DropPreImportV3(p.GetNodeID(), p.GetTaskID())
			}
			retryActions = append(retryActions, UpdateRunID(runID+1), UpdateNodeID(meta.NullNodeID))
		}
		updateErr := p.importMeta.UpdateTask(context.TODO(), p.GetTaskID(), retryActions...)
		if updateErr != nil {
			mlog.Warn(context.TODO(), "failed to update preimport v3 task state to pending", WrapTaskLog(p, mlog.Err(updateErr))...)
		}
		mlog.Info(
			context.TODO(),
			"reset preimport v3 task state to pending due to error occurs",
			WrapTaskLog(p, mlog.Err(err), mlog.String("reason", resp.GetReason()))...)
		return
	}
	if resp.GetState() == datapb.ImportTaskStateV2_Failed {
		// Only mark the TASK failed with its reason. The job is failed by the
		// state machine on the checker's next tick (preImportingHandler), so the
		// reason stays visible without the task wrapper writing the job state.
		p.Fail(resp.GetReason())
		mlog.Warn(context.TODO(), "preimport v3 failed", WrapTaskLog(p, mlog.String("reason", resp.GetReason()))...)
		return
	}
	actions := []UpdateAction{}
	if resp.GetState() == datapb.ImportTaskStateV2_InProgress {
		if resp.GetFileStats() == nil {
			return
		}
		actions = append(actions, UpdateV3FileStats(resp.GetFileStats()))
	}
	if resp.GetState() == datapb.ImportTaskStateV2_Completed {
		job := p.importMeta.GetJob(context.TODO(), p.GetJobID())
		if job != nil && importutilv2.IsSnapshotSource(job.GetOptions()) {
			if job.GetState() == internalpb.ImportJobState_Failed || job.GetState() == internalpb.ImportJobState_Completed {
				return
			}
			planPath := resp.GetSnapshotPlanPath()
			if planPath == "" {
				p.Fail("snapshot preimport v3 completed without a plan path")
				return
			}
			if p.meta == nil || p.meta.ChunkManager == nil {
				mlog.Warn(context.TODO(), "snapshot plan storage is unavailable, will retry acceptance", WrapTaskLog(p)...)
				return
			}
			plan, loadErr := loadSnapshotImportPlan(context.TODO(), p.meta.ChunkManager, planPath)
			if loadErr == nil {
				loadErr = validateSnapshotImportPlan(plan, p.GetRunID())
			}
			if loadErr != nil {
				if importcommon.IsTerminalImportV3Err(loadErr) {
					p.Fail(loadErr.Error())
					return
				}
				mlog.Warn(context.TODO(), "accept snapshot preimport v3 plan failed transiently, will retry", WrapTaskLog(p, mlog.Err(loadErr))...)
				return
			}
			if j, ok := job.(*Job); ok {
				j.setSnapshotPlan(plan)
			}
			actions = append(actions, UpdateSnapshotPlanPath(planPath), UpdateState(datapb.ImportTaskStateV2_Completed))
		} else if resp.GetSnapshotPlanPath() != "" {
			// Snapshot response arrived after the job was removed.
			return
		} else {
			actions = append(actions, UpdateV3FileStats(resp.GetFileStats()))
			actions = append(actions, UpdateState(datapb.ImportTaskStateV2_Completed))
		}
	}
	if len(actions) > 0 {
		err = p.importMeta.UpdateTask(context.TODO(), p.GetTaskID(), actions...)
		if err != nil {
			mlog.Warn(context.TODO(), "update preimport v3 task failed", WrapTaskLog(p, mlog.Err(err))...)
			return
		}
	}
	mlog.Info(context.TODO(), "query preimport v3", WrapTaskLog(p, mlog.String("respState", resp.GetState().String()),
		mlog.Any("fileStats", resp.GetFileStats()))...)
	if resp.GetState() == datapb.ImportTaskStateV2_Completed {
		preimportDuration := p.GetTR().RecordSpan()
		metrics.ImportTaskLatency.WithLabelValues(metrics.ImportStagePreImport, p.GetType().String()).Observe(float64(preimportDuration.Milliseconds()))
		mlog.Info(context.TODO(), "preimport v3 done", WrapTaskLog(p, mlog.Duration("taskTimeCost/preimport", preimportDuration))...)
	}
}

func (p *preImportV3Task) DropTaskOnWorker(cluster session.Cluster) {
	if p.GetNodeID() == meta.NullNodeID {
		return
	}
	// ErrNodeNotFound means the bound DataNode already left, so the drop is
	// vacuously done: clear the binding anyway. Returning on it would leave
	// NodeID set forever and the terminal-job GC's prepare phase stuck.
	err := cluster.DropPreImportV3(p.GetNodeID(), p.GetTaskID())
	if err != nil && !errors.Is(err, merr.ErrNodeNotFound) {
		mlog.Warn(context.TODO(), "drop preimport v3 failed", WrapTaskLog(p, mlog.Err(err))...)
		return
	}
	_ = p.importMeta.UpdateTask(context.TODO(), p.GetTaskID(), UpdateNodeID(meta.NullNodeID))
}

func (p *preImportV3Task) GetType() TaskType {
	return PreImportTaskV3Type
}

func (p *preImportV3Task) GetTR() *timerecord.TimeRecorder {
	return p.tr
}

func (p *preImportV3Task) Clone() ImportTask {
	cloned := &preImportV3Task{
		importMeta: p.importMeta,
		meta:       p.meta,
		tr:         p.tr,
		times:      p.times,
	}
	cloned.task.Store(typeutil.Clone(p.task.Load()))
	cloned.mode.Store(p.mode.Load())
	return cloned
}

func (p *preImportV3Task) GetSource() datapb.ImportTaskSourceV2 {
	return datapb.ImportTaskSourceV2_Request
}

func (p *preImportV3Task) MarshalJSON() ([]byte, error) {
	importTask := metricsinfo.ImportTask{
		JobID:        p.GetJobID(),
		TaskID:       p.GetTaskID(),
		CollectionID: p.GetCollectionID(),
		NodeID:       p.GetNodeID(),
		State:        p.GetState().String(),
		Reason:       p.GetReason(),
		TaskType:     p.GetType().String(),
		CreatedTime:  p.GetCreatedTime(),
		CompleteTime: p.GetCompleteTime(),
	}
	return json.Marshal(importTask)
}
