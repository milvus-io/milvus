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

package metastore

import (
	"context"
	"reflect"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The DataCoord task and job types: proto values at
// datacoord-meta/{kind}/{id}, unchanged from the typed catalog methods.
// Each has a Save constructor, which creates or replaces the record, and a
// Drop constructor.

// Import (v2 and v3) and reshard.
var (
	ImportJobType = registerProtoType("datacoord-meta/import-job", 1,
		func(v *datapb.ImportJob) []string { return []string{id(v.GetJobID())} })
	PreImportTaskType = registerProtoType("datacoord-meta/preimport-task", 1,
		func(v *datapb.PreImportTask) []string { return []string{id(v.GetTaskID())} })
	ImportTaskType = registerProtoType("datacoord-meta/import-task", 1,
		func(v *datapb.ImportTaskV2) []string { return []string{id(v.GetTaskID())} })
	ReshardTaskType = registerProtoType("datacoord-meta/reshard-task", 1,
		func(v *datapb.ReshardTask) []string { return []string{id(v.GetTaskId())} })
	ImportTaskV3Type = registerProtoType("datacoord-meta/import-task-v3", 1,
		func(v *datapb.ImportTaskV3) []string { return []string{id(v.GetTaskId())} })
	PreImportTaskV3Type = registerProtoType("datacoord-meta/preimport-v3-task", 1,
		func(v *datapb.PreImportTaskV3) []string { return []string{id(v.GetTaskId())} })
)

func SaveImportJob(job *datapb.ImportJob) UpdateAction { return save(job) }

func DropImportJob(jobID int64) UpdateAction { return drop(&datapb.ImportJob{JobID: jobID}) }

func SavePreImportTask(task *datapb.PreImportTask) UpdateAction { return save(task) }

func DropPreImportTask(taskID int64) UpdateAction {
	return drop(&datapb.PreImportTask{TaskID: taskID})
}

func SaveImportTask(task *datapb.ImportTaskV2) UpdateAction { return save(task) }

func DropImportTask(taskID int64) UpdateAction { return drop(&datapb.ImportTaskV2{TaskID: taskID}) }

func SaveReshardTask(task *datapb.ReshardTask) UpdateAction { return save(task) }

func DropReshardTask(taskID int64) UpdateAction { return drop(&datapb.ReshardTask{TaskId: taskID}) }

func SaveImportTaskV3(task *datapb.ImportTaskV3) UpdateAction { return save(task) }

func DropImportTaskV3(taskID int64) UpdateAction { return drop(&datapb.ImportTaskV3{TaskId: taskID}) }

func SavePreImportTaskV3(task *datapb.PreImportTaskV3) UpdateAction { return save(task) }

func DropPreImportTaskV3(taskID int64) UpdateAction {
	return drop(&datapb.PreImportTaskV3{TaskId: taskID})
}

// Copy segment.
var (
	CopySegmentJobType = registerProtoType("datacoord-meta/copy-segment-job", 1,
		func(v *datapb.CopySegmentJob) []string { return []string{id(v.GetJobId())} })
	CopySegmentTaskType = registerProtoType("datacoord-meta/copy-segment-task", 1,
		func(v *datapb.CopySegmentTask) []string { return []string{id(v.GetTaskId())} })
)

func SaveCopySegmentJob(job *datapb.CopySegmentJob) UpdateAction { return save(job) }

func DropCopySegmentJob(jobID int64) UpdateAction {
	return drop(&datapb.CopySegmentJob{JobId: jobID})
}

func SaveCopySegmentTask(task *datapb.CopySegmentTask) UpdateAction { return save(task) }

func DropCopySegmentTask(taskID int64) UpdateAction {
	return drop(&datapb.CopySegmentTask{TaskId: taskID})
}

// Compaction. A compaction task sits at {type}/{triggerID}/{planID}, the
// type being the enum name.
var (
	CompactionTaskType = registerProtoType("datacoord-meta/compaction-task", 3,
		func(v *datapb.CompactionTask) []string {
			return []string{v.GetType().String(), id(v.GetTriggerID()), id(v.GetPlanID())}
		})
	CompactionTargetType = registerProtoType("datacoord-meta/compaction-target", 1,
		func(v *datapb.CompactionTarget) []string { return []string{id(v.GetTargetID())} })
)

func SaveCompactionTask(task *datapb.CompactionTask) UpdateAction { return save(task) }

func DropCompactionTask(task *datapb.CompactionTask) UpdateAction {
	return drop(&datapb.CompactionTask{Type: task.GetType(), TriggerID: task.GetTriggerID(), PlanID: task.GetPlanID()})
}

func SaveCompactionTarget(record *datapb.CompactionTarget) UpdateAction { return save(record) }

func DropCompactionTarget(targetID int64) UpdateAction {
	return drop(&datapb.CompactionTarget{TargetID: targetID})
}

// GetCompactionTarget loads the compaction target targetID. A missing
// target is merr.ErrIoKeyNotFound.
func GetCompactionTarget(ctx context.Context, c GenericCatalog, targetID int64) (*datapb.CompactionTarget, error) {
	v, _, err := c.Get(ctx, CompactionTargetType, []string{id(targetID)})
	if err != nil {
		return nil, err
	}
	return v.(*datapb.CompactionTarget), nil
}

// Stats tasks.
var StatsTaskType = registerProtoType("datacoord-meta/stats-task", 1,
	func(v *indexpb.StatsTask) []string { return []string{id(v.GetTaskID())} })

func SaveStatsTask(task *indexpb.StatsTask) UpdateAction { return save(task) }

func DropStatsTask(taskID int64) UpdateAction { return drop(&indexpb.StatsTask{TaskID: taskID}) }

// External collection refresh. A job is the failover anchor of its tasks:
// compose task writes before the job write in one Update, so the job lands
// last on the chunked fallback.
var (
	RefreshJobType = registerProtoType("datacoord-meta/external-collection-refresh-job", 1,
		func(v *datapb.ExternalCollectionRefreshJob) []string { return []string{id(v.GetJobId())} })
	RefreshTaskType = registerProtoType("datacoord-meta/external-collection-refresh-task", 1,
		func(v *datapb.ExternalCollectionRefreshTask) []string { return []string{id(v.GetTaskId())} })
)

func SaveRefreshJob(job *datapb.ExternalCollectionRefreshJob) UpdateAction { return save(job) }

func DropRefreshJob(jobID int64) UpdateAction {
	return drop(&datapb.ExternalCollectionRefreshJob{JobId: jobID})
}

func SaveRefreshTask(task *datapb.ExternalCollectionRefreshTask) UpdateAction { return save(task) }

func DropRefreshTask(taskID int64) UpdateAction {
	return drop(&datapb.ExternalCollectionRefreshTask{TaskId: taskID})
}

// Snapshots, at {collectionID}/{snapshotID}, batch snapshot jobs, and export snapshot jobs.
var (
	SnapshotType = registerProtoType("datacoord-meta/snapshot", 2,
		func(v *datapb.SnapshotInfo) []string { return []string{id(v.GetCollectionId()), id(v.GetId())} })
	BatchSnapshotJobType = registerProtoType("datacoord-meta/batch-snapshot-job", 1,
		func(v *datapb.BatchSnapshotJob) []string { return []string{id(v.GetJobId())} })
	ExportSnapshotJobType = registerProtoType("datacoord-meta/export-snapshot-job", 1,
		func(v *datapb.ExportSnapshotJob) []string { return []string{id(v.GetJobId())} })
)

func SaveSnapshot(snapshot *datapb.SnapshotInfo) UpdateAction { return save(snapshot) }

func DropSnapshot(collectionID, snapshotID int64) UpdateAction {
	return drop(&datapb.SnapshotInfo{CollectionId: collectionID, Id: snapshotID})
}

func SaveBatchSnapshotJob(job *datapb.BatchSnapshotJob) UpdateAction { return save(job) }

func DropBatchSnapshotJob(jobID int64) UpdateAction {
	return drop(&datapb.BatchSnapshotJob{JobId: jobID})
}

// BatchSnapshotInvalidation records a destructive DDL invalidation for a
// collection covered by an active batch snapshot job.
type BatchSnapshotInvalidation struct {
	JobID        int64
	CollectionID int64
	Operation    string
}

// BatchSnapshotInvalidationType is the model type of batch snapshot
// invalidation markers, stored as raw operation strings at
// datacoord-meta/batch-snapshot-invalidation/{jobID}/{collectionID}.
var BatchSnapshotInvalidationType = RegisterModelType(ModelType{
	Root:   "datacoord-meta/batch-snapshot-invalidation",
	Depth:  2,
	GoType: reflect.TypeOf((*BatchSnapshotInvalidation)(nil)),
	Coordinate: func(v any) []string {
		inv := v.(*BatchSnapshotInvalidation)
		return []string{id(inv.JobID), id(inv.CollectionID)}
	},
	Marshal: func(v any) ([]byte, error) {
		return []byte(v.(*BatchSnapshotInvalidation).Operation), nil
	},
	Unmarshal: func(coordinate []string, value []byte) (any, error) {
		if len(coordinate) != 2 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid batch snapshot invalidation key %v", coordinate)
		}
		jobID, err := strconv.ParseInt(coordinate[0], 10, 64)
		if err != nil {
			return nil, merr.WrapErrDataIntegrity(err, "invalid batch snapshot job ID")
		}
		collectionID, err := strconv.ParseInt(coordinate[1], 10, 64)
		if err != nil {
			return nil, merr.WrapErrDataIntegrity(err, "invalid batch snapshot collection ID")
		}
		return &BatchSnapshotInvalidation{
			JobID:        jobID,
			CollectionID: collectionID,
			Operation:    string(value),
		}, nil
	},
})

func SaveBatchSnapshotInvalidation(jobID, collectionID int64, operation string) UpdateAction {
	return save(&BatchSnapshotInvalidation{JobID: jobID, CollectionID: collectionID, Operation: operation})
}

// DropBatchSnapshotInvalidations returns an UpdateAction that removes every
// invalidation marker belonging to jobID.
func DropBatchSnapshotInvalidations(jobID int64) UpdateAction {
	return UpdateAction{Type: ActionDelete, Entry: Subtree{Type: BatchSnapshotInvalidationType, Coordinate: []string{id(jobID)}}}
}

// ListBatchSnapshotInvalidations lists the invalidation markers of job jobID.
func ListBatchSnapshotInvalidations(ctx context.Context, c GenericCatalog, jobID int64) (map[int64]string, error) {
	listed, err := ListValues[*BatchSnapshotInvalidation](ctx, c, BatchSnapshotInvalidationType, []string{id(jobID)})
	if err != nil {
		return nil, err
	}
	invalid := make(map[int64]string, len(listed))
	for _, inv := range listed {
		invalid[inv.CollectionID] = inv.Operation
	}
	return invalid, nil
}

func SaveExportSnapshotJob(job *datapb.ExportSnapshotJob) UpdateAction { return save(job) }

func DropExportSnapshotJob(jobID int64) UpdateAction {
	return drop(&datapb.ExportSnapshotJob{JobId: jobID})
}

// ExportSnapshotTask is a copy task of the export snapshot job JobID. The
// task proto does not carry its job; the key does.
type ExportSnapshotTask struct {
	JobID int64
	Task  *datapb.SnapshotExportCopyTask
}

// ExportSnapshotTaskType is the model type of export snapshot copy tasks,
// stored at datacoord-meta/export-snapshot-task/{jobID}/{taskID}. A record
// whose task ID disagrees with its key fails to load.
var ExportSnapshotTaskType = RegisterModelType(ModelType{
	Root:   "datacoord-meta/export-snapshot-task",
	Depth:  2,
	GoType: reflect.TypeOf((*ExportSnapshotTask)(nil)),
	Coordinate: func(v any) []string {
		t := v.(*ExportSnapshotTask)
		return []string{id(t.JobID), id(t.Task.GetTaskId())}
	},
	Marshal: func(v any) ([]byte, error) {
		return proto.Marshal(v.(*ExportSnapshotTask).Task)
	},
	Unmarshal: func(coordinate []string, value []byte) (any, error) {
		task := &datapb.SnapshotExportCopyTask{}
		if err := proto.Unmarshal(value, task); err != nil {
			return nil, err
		}
		if len(coordinate) != 2 || coordinate[1] != id(task.GetTaskId()) {
			return nil, merr.WrapErrDataIntegrityMsg("snapshot export task key does not match its ID")
		}
		jobID, err := strconv.ParseInt(coordinate[0], 10, 64)
		if err != nil {
			return nil, merr.WrapErrDataIntegrityMsg("invalid snapshot export task key %v", coordinate)
		}
		return &ExportSnapshotTask{JobID: jobID, Task: task}, nil
	},
})

func SaveExportSnapshotTask(jobID int64, task *datapb.SnapshotExportCopyTask) UpdateAction {
	return save(&ExportSnapshotTask{JobID: jobID, Task: task})
}

func DropExportSnapshotTask(jobID, taskID int64) UpdateAction {
	return drop(&ExportSnapshotTask{JobID: jobID, Task: &datapb.SnapshotExportCopyTask{TaskId: taskID}})
}

// DropExportSnapshotTasks returns an UpdateAction that removes every task of
// job jobID.
func DropExportSnapshotTasks(jobID int64) UpdateAction {
	return UpdateAction{Type: ActionDelete, Entry: Subtree{Type: ExportSnapshotTaskType, Coordinate: []string{id(jobID)}}}
}

// ListExportSnapshotTasks lists the tasks of job jobID.
func ListExportSnapshotTasks(ctx context.Context, c GenericCatalog, jobID int64) ([]*datapb.SnapshotExportCopyTask, error) {
	listed, err := ListValues[*ExportSnapshotTask](ctx, c, ExportSnapshotTaskType, []string{id(jobID)})
	if err != nil {
		return nil, err
	}
	tasks := make([]*datapb.SnapshotExportCopyTask, 0, len(listed))
	for _, t := range listed {
		tasks = append(tasks, t.Task)
	}
	return tasks, nil
}
