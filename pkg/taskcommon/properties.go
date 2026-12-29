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

package taskcommon

import (
	"fmt"
	"strconv"

	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// properties keys
const (
	// request
	ClusterIDKey    = "cluster_id"
	TaskIDKey       = "task_id"
	TypeKey         = "task_type"
	SubTypeKey      = "task_sub_type" // optional, only for Stats
	SlotKey         = "task_slot"
	CPUKey          = "task_cpu"     // optional, absent from a coordinator that predates it
	MemoryKey       = "task_memory"  // optional, absent from a coordinator that predates it
	NumRowsKey      = "num_row"      // optional, only for Index, Stats
	TaskVersionKey  = "task_version" // optional, for version-aware tasks
	CollectionIDKey = "collection_id"
	// optional: the names of the collection a task works on; absent when the
	// coordinator cannot resolve the collection.
	CollectionNameKey = "collection_name"
	DatabaseIDKey     = "database_id"
	DatabaseNameKey   = "database_name"

	// A coordinator can be rolled back while a compaction is in flight.
	// Negotiate the result shape with the poller, even for an existing plan.
	AcceptManifestDeltaLogsKey = "accept_manifest_delta_logs"
	OmitManifestBinlogsKey     = "omit_manifest_binlogs"

	// result
	StateKey      = "task_state"
	ReasonKey     = "task_reason"
	CostTimeKey   = "cost_time"
	CostCPUNumKey = "cost_cpu_num"
)

type Properties map[string]string

func NewProperties(properties map[string]string) Properties {
	if properties == nil {
		properties = map[string]string{}
	}
	return properties
}

func WrapErrTaskPropertyLack(lackProperty string, taskID any) error {
	// Task properties are populated by the coordinator, never by user input, so a
	// missing property is an internal protocol violation (e.g. a mixed-version
	// rolling upgrade), not a user error.
	return merr.WrapErrServiceInternalMsg("cannot find property '%s' for task '%v'", lackProperty, taskID)
}

func (p Properties) AppendClusterID(clusterID string) {
	p[ClusterIDKey] = clusterID
}

func (p Properties) AppendTaskID(taskID int64) {
	p[TaskIDKey] = fmt.Sprintf("%d", taskID)
}

func (p Properties) AppendType(t Type) {
	switch t {
	case PreImport, PreImportV3, Import, Reshard, ImportV3, Compaction, Index, Stats, Analyze, RefreshExternalCollection, CopySegment, ExternalCopySegment, SnapshotExportCopy, PKIndexCompaction:
		p[TypeKey] = t
	default:
		p[TypeKey] = TypeNone
	}
}

func (p Properties) AppendSubType(subType string) {
	p[SubTypeKey] = subType
}

func (p Properties) AppendTaskSlot(slot int64) {
	p[SlotKey] = fmt.Sprintf("%d", slot)
}

// AppendTaskResource carries DataCoord's estimate of what the task will occupy
// on the worker for its whole run, alongside the scalar slot.
func (p Properties) AppendTaskResource(r Resource) {
	p[CPUKey] = fmt.Sprintf("%d", r.CPU)
	p[MemoryKey] = fmt.Sprintf("%d", r.Memory)
}

func (p Properties) AppendNumRows(rows int64) {
	p[NumRowsKey] = fmt.Sprintf("%d", rows)
}

func (p Properties) AppendTaskVersion(version int64) {
	p[TaskVersionKey] = fmt.Sprintf("%d", version)
}

func (p Properties) AppendCollectionID(collectionID int64) {
	p[CollectionIDKey] = fmt.Sprintf("%d", collectionID)
}

func (p Properties) AppendCollectionName(collectionName string) {
	p[CollectionNameKey] = collectionName
}

func (p Properties) AppendDatabaseID(databaseID int64) {
	p[DatabaseIDKey] = fmt.Sprintf("%d", databaseID)
}

func (p Properties) AppendDatabaseName(databaseName string) {
	p[DatabaseNameKey] = databaseName
}

func (p Properties) AppendReason(reason string) {
	p[ReasonKey] = reason
}

func (p Properties) AppendTaskState(state State) {
	p[StateKey] = state.String()
}

func (p Properties) AppendCostTime(costTime int64) {
	p[CostTimeKey] = fmt.Sprintf("%d", costTime)
}

func (p Properties) AppendCostCPUNum(costCPUNum int64) {
	p[CostCPUNumKey] = fmt.Sprintf("%d", costCPUNum)
}

func (p Properties) GetTaskType() (Type, error) {
	if _, ok := p[TypeKey]; !ok {
		return "", WrapErrTaskPropertyLack(TypeKey, p[TaskIDKey])
	}
	switch p[TypeKey] {
	case PreImport, PreImportV3, Import, Reshard, ImportV3, Compaction, Index, Stats, Analyze, RefreshExternalCollection, CopySegment, ExternalCopySegment, SnapshotExportCopy, PKIndexCompaction:
		return p[TypeKey], nil
	default:
		// Task types are assigned by the coordinator. An unrecognized type means
		// this worker does not implement the coordinator's task protocol, which is
		// a system capability mismatch rather than invalid user input.
		return p[TypeKey], merr.Wrapf(merr.ErrServiceUnimplemented,
			"unrecognized task type '%s', taskID=%s", p[TypeKey], p[TaskIDKey])
	}
}

func (p Properties) GetJobType() (indexpb.JobType, error) {
	taskType, err := p.GetTaskType()
	if err != nil {
		return indexpb.JobType_JobTypeNone, err
	}
	switch taskType {
	case Index:
		return indexpb.JobType_JobTypeIndexJob, nil
	case Stats:
		return indexpb.JobType_JobTypeStatsJob, nil
	case Analyze:
		return indexpb.JobType_JobTypeAnalyzeJob, nil
	default:
		return indexpb.JobType_JobTypeNone, nil
	}
}

func (p Properties) GetSubTaskType() string {
	return p[SubTypeKey]
}

func (p Properties) GetClusterID() (string, error) {
	if _, ok := p[ClusterIDKey]; !ok {
		return "", WrapErrTaskPropertyLack(ClusterIDKey, p[TaskIDKey])
	}
	return p[ClusterIDKey], nil
}

func (p Properties) GetTaskID() (int64, error) {
	if _, ok := p[TaskIDKey]; !ok {
		return 0, WrapErrTaskPropertyLack(TaskIDKey, 0)
	}
	return strconv.ParseInt(p[TaskIDKey], 10, 64)
}

func (p Properties) GetTaskState() (State, error) {
	if _, ok := p[StateKey]; !ok {
		return 0, WrapErrTaskPropertyLack(StateKey, p[TaskIDKey])
	}
	stateStr := p[StateKey]
	if _, ok := indexpb.JobState_value[stateStr]; !ok {
		return None, merr.WrapErrParameterInvalidMsg("invalid task state '%v', taskID=%s", stateStr, p[TaskIDKey])
	}
	return State(indexpb.JobState_value[stateStr]), nil
}

func (p Properties) GetTaskReason() string {
	return p[ReasonKey]
}

func (p Properties) GetTaskSlot() (int64, error) {
	if _, ok := p[SlotKey]; !ok {
		return 0, WrapErrTaskPropertyLack(SlotKey, p[TaskIDKey])
	}
	return strconv.ParseInt(p[SlotKey], 10, 64)
}

// GetTaskResource reads DataCoord's estimate. Older coordinators omit both keys;
// CreateTask converts their scalar slot to a resource estimate at RPC ingress.
// Otherwise both keys must contain nonnegative integers.
func (p Properties) GetTaskResource() (Resource, error) {
	cpuStr, cpuOK := p[CPUKey]
	memoryStr, memoryOK := p[MemoryKey]
	if !cpuOK && !memoryOK {
		return Resource{}, nil
	}
	if !cpuOK {
		return Resource{}, WrapErrTaskPropertyLack(CPUKey, p[TaskIDKey])
	}
	if !memoryOK {
		return Resource{}, WrapErrTaskPropertyLack(MemoryKey, p[TaskIDKey])
	}
	cpu, err := strconv.ParseInt(cpuStr, 10, 64)
	if err != nil {
		return Resource{}, merr.WrapErrServiceInternalErr(err, "invalid %s", CPUKey)
	}
	memory, err := strconv.ParseInt(memoryStr, 10, 64)
	if err != nil {
		return Resource{}, merr.WrapErrServiceInternalErr(err, "invalid %s", MemoryKey)
	}
	if cpu < 0 || memory < 0 {
		return Resource{}, merr.WrapErrServiceInternalMsg("negative task resource: cpu=%d memory=%d", cpu, memory)
	}
	return Resource{CPU: cpu, Memory: memory}, nil
}

func (p Properties) GetNumRows() int64 {
	if _, ok := p[NumRowsKey]; !ok {
		return 0
	}
	rows, err := strconv.ParseInt(p[NumRowsKey], 10, 64)
	if err != nil {
		return 0
	}
	return rows
}

func (p Properties) GetTaskVersion() int64 {
	if _, ok := p[TaskVersionKey]; !ok {
		return 0
	}
	version, err := strconv.ParseInt(p[TaskVersionKey], 10, 64)
	if err != nil {
		return 0
	}
	return version
}

func (p Properties) GetCollectionID() (int64, error) {
	if _, ok := p[CollectionIDKey]; !ok {
		return 0, WrapErrTaskPropertyLack(CollectionIDKey, p[TaskIDKey])
	}
	collectionID, err := strconv.ParseInt(p[CollectionIDKey], 10, 64)
	if err != nil {
		return 0, err
	}
	return collectionID, nil
}

// GetCollectionName returns "" when the coordinator sent no name.
func (p Properties) GetCollectionName() string {
	return p[CollectionNameKey]
}

// GetDatabaseID returns 0 when the coordinator sent no database ID or an
// unparsable one.
func (p Properties) GetDatabaseID() int64 {
	databaseID, err := strconv.ParseInt(p[DatabaseIDKey], 10, 64)
	if err != nil {
		return 0
	}
	return databaseID
}

// GetDatabaseName returns "" when the coordinator sent no name.
func (p Properties) GetDatabaseName() string {
	return p[DatabaseNameKey]
}

func (p Properties) GetCostTime() int64 {
	if _, ok := p[CostTimeKey]; !ok {
		return 0
	}
	costTime, err := strconv.ParseInt(p[CostTimeKey], 10, 64)
	if err != nil {
		return 0
	}
	return costTime
}

func (p Properties) GetCostCPUNum() int64 {
	if _, ok := p[CostCPUNumKey]; !ok {
		return 0
	}
	costCPUNum, err := strconv.ParseInt(p[CostCPUNumKey], 10, 64)
	if err != nil {
		return 0
	}
	return costCPUNum
}
