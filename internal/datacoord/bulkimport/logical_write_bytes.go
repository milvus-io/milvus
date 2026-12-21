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
	"math"
	"sort"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

// Both checkers have already waited for all import tasks to complete.
// The batch lookup deduplicates candidate IDs across tasks.
func completedImportSegments(mt *meta.Meta, tasks []ImportTask) []*meta.SegmentInfo {
	var ids []int64
	for _, task := range tasks {
		ids = append(ids, ImportTaskSegmentIDs(task)...)
	}
	var segments []*meta.SegmentInfo
	for _, segment := range mt.Segments.GetSegmentsByIDs(ids) {
		if meta.IsSegmentHealthy(segment) && segment.GetNumOfRows() > 0 {
			segments = append(segments, segment)
		}
	}
	return segments
}

const missingStats = "missing_stats"

// LogicalWriteSnapshot holds one import job's payload or its first unavailable size.
type LogicalWriteSnapshot struct {
	Bytes  int64
	Reason string

	taskID    int64
	segmentID int64
	applied   bool
}

func saturatingAddInt64(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

// extractSegmentLogicalWriteBytes validates the scalar logical write bytes
// reported for one completed import segment result. Zero-row segments and
// exempt jobs contribute a measured 0; non-V3 writes or missing/negative
// measurements return nil (fail-open).
func extractSegmentLogicalWriteBytes(
	job ImportJob,
	rows int64,
	manifestPath string,
	reportedBytes *int64,
) *int64 {
	if rows <= 0 {
		return proto.Int64(0)
	}
	if job == nil || job.GetSchema() == nil || importutilv2.IsBackup(job.GetOptions()) || importutilv2.IsL0Import(job.GetOptions()) {
		return proto.Int64(0)
	}
	if manifestPath == "" || reportedBytes == nil || *reportedBytes < 0 {
		return nil
	}
	return proto.Int64(*reportedBytes)
}

func extractImportV2TaskLogicalWriteBytes(job ImportJob, segments []*datapb.ImportSegmentInfo) *int64 {
	var total int64
	for _, info := range segments {
		segBytes := extractSegmentLogicalWriteBytes(
			job,
			info.GetImportedRows(),
			info.GetManifestPath(),
			info.LogicalWriteBytes,
		)
		if segBytes == nil {
			return nil
		}
		total = saturatingAddInt64(total, *segBytes)
	}
	return proto.Int64(total)
}

func extractImportV3TaskLogicalWriteBytes(job ImportJob, results []*datapb.ImportTaskV3Result) *int64 {
	var total int64
	for _, result := range results {
		segBytes := extractSegmentLogicalWriteBytes(
			job,
			result.GetRows(),
			result.GetManifestPath(),
			result.LogicalWriteBytes,
		)
		if segBytes == nil {
			return nil
		}
		total = saturatingAddInt64(total, *segBytes)
	}
	return proto.Int64(total)
}

func taskLogicalWriteBytes(task ImportTask) (int64, bool) {
	if provider, ok := task.(interface {
		getLogicalWriteBytes() (int64, bool)
	}); ok {
		return provider.getLogicalWriteBytes()
	}
	return 0, false
}

func firstTaskSegmentID(task ImportTask) int64 {
	if ids := ImportTaskSegmentIDs(task); len(ids) > 0 {
		return ids[0]
	}
	return 0
}

// ComputeLogicalWriteBytes aggregates scalar logical write bytes recorded on
// the job's completed import tasks. Each task persists its scalar total on
// completion so the measurement survives DataCoord restarts and is
// garbage-collected with the import job without ever residing in SegmentInfo.
//
// Snapshot before V2 sort can apply TTL and before publication allows
// compaction. Commit never backfills from published segments.
func ComputeLogicalWriteBytes(job ImportJob, tasks []ImportTask) LogicalWriteSnapshot {
	if job.GetSchema() == nil || importutilv2.IsBackup(job.GetOptions()) || importutilv2.IsL0Import(job.GetOptions()) {
		return LogicalWriteSnapshot{}
	}
	ordered := append([]ImportTask(nil), tasks...)
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].GetTaskID() < ordered[j].GetTaskID()
	})
	var total int64
	for _, task := range ordered {
		bytes, ok := taskLogicalWriteBytes(task)
		if !ok {
			return LogicalWriteSnapshot{
				Reason:    missingStats,
				taskID:    task.GetTaskID(),
				segmentID: firstTaskSegmentID(task),
			}
		}
		total = saturatingAddInt64(total, bytes)
	}
	return LogicalWriteSnapshot{Bytes: total}
}

// apply runs under the import meta lock before UpdateJobState. UpdateJob can
// return nil without running any actions for a removed or terminal job.
func (s *LogicalWriteSnapshot) apply(job ImportJob) {
	if job.GetState() == internalpb.ImportJobState_Importing {
		job.(*Job).LogicalWriteBytes = s.Bytes
		s.applied = true
	}
}

// observe is called only after the catalog write succeeds.
func (s LogicalWriteSnapshot) observe(ctx context.Context, job ImportJob) {
	if !s.applied || s.Reason == "" {
		return
	}
	version := job.GetVersion().String()
	metrics.ImportLogicalWriteBytesFallbacks.WithLabelValues(s.Reason, version).Inc()
	mlog.Warn(ctx, "import logical size unavailable, reporting zero for job",
		mlog.FieldJobID(job.GetJobID()), mlog.String("jobVersion", version),
		mlog.String("reason", s.Reason), mlog.FieldTaskID(s.taskID),
		mlog.FieldSegmentID(s.segmentID))
}
