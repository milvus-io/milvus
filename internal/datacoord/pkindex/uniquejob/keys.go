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

// Package uniquejob coordinates DataCoord primary-key uniqueness jobs
// (online PKIndex backfill and future deduplication) via a single
// level-triggered reconciler backed by etcd metadata.
package uniquejob

import (
	"fmt"
	"strconv"

	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
)

const (
	// JobMetaPrefix is the etcd key prefix for PKUniqueJobMeta entries:
	// datacoord-meta/pk-job/<collectionID>/<jobID>.
	JobMetaPrefix = "datacoord-meta/pk-job/"
	// TaskMetaPrefix is the etcd key prefix for PKTaskMeta entries:
	// datacoord-meta/pk-task/<jobID>/<logical_id>.
	TaskMetaPrefix = "datacoord-meta/pk-task/"
)

// JobMetaKey returns datacoord-meta/pk-job/<collectionID>/<jobID>.
func JobMetaKey(collectionID, jobID int64) string {
	return JobMetaPrefix + strconv.FormatInt(collectionID, 10) + "/" + strconv.FormatInt(jobID, 10)
}

// TaskMetaKey returns datacoord-meta/pk-task/<jobID>/<logicalID>.
func TaskMetaKey(jobID int64, logicalID string) string {
	return TaskMetaPrefix + strconv.FormatInt(jobID, 10) + "/" + logicalID
}

// ScanLogicalID returns the stable logical task ID for a scan-sort batch on vc.
func ScanLogicalID(vc string, batchIdx int32) string {
	return fmt.Sprintf("%s/scan/%d", vc, batchIdx)
}

// SplitLogicalID returns the stable logical task ID for the split planner on vc.
func SplitLogicalID(vc string) string {
	return vc + "/split"
}

// MergeLogicalID returns the stable logical task ID for a range-merge reducer on vc.
func MergeLogicalID(vc string, reducerIdx int32) string {
	return fmt.Sprintf("%s/merge/%d", vc, reducerIdx)
}

// IsTerminalJobState reports whether state is Completed or Failed.
func IsTerminalJobState(state pkindexpb.PKJobState) bool {
	return state == pkindexpb.PKJobState_PK_JOB_STATE_COMPLETED ||
		state == pkindexpb.PKJobState_PK_JOB_STATE_FAILED
}

// IsTerminalTaskState reports whether state is Finished or Failed.
func IsTerminalTaskState(state pkindexpb.PKTaskState) bool {
	return state == pkindexpb.PKTaskState_PK_TASK_STATE_FINISHED ||
		state == pkindexpb.PKTaskState_PK_TASK_STATE_FAILED
}
