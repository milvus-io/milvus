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

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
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

// ComputeLogicalWriteBytes measures StorageV3 payloads as written, including
// filled DefaultValue fields and empty $meta ("{}", two bytes per row).
// Snapshot on leaving Importing, before V2 sort can apply TTL or
// lose TEXT sizes, and before publication allows compaction during retries.
// Jobs already past Importing at upgrade (Sorting, IndexBuilding, Uncommitted or
// Committing) may report zero. Commit never backfills from published segments.
func ComputeLogicalWriteBytes(ctx context.Context, job ImportJob, segments []*meta.SegmentInfo) int64 {
	if importutilv2.IsBackup(job.GetOptions()) || importutilv2.IsL0Import(job.GetOptions()) {
		return 0
	}
	fieldIDs := logicalWriteAllowedFieldIDs(job.GetSchema())
	var total int64
	for _, segment := range segments {
		// SegmentFieldLogicalSizes also rejects non-V3 and stale manifests.
		sizes := meta.SegmentFieldLogicalSizes(segment.SegmentInfo)
		if sizes == nil {
			metrics.ImportLogicalWriteBytesFallbacks.Inc()
			mlog.Warn(ctx, "import logical bytes unavailable for segment, reporting zero for job",
				mlog.FieldJobID(job.GetJobID()), mlog.FieldSegmentID(segment.GetID()),
				mlog.Int64("storageVersion", segment.GetStorageVersion()))
			return 0
		}
		for _, id := range fieldIDs {
			size := sizes.GetFields()[id]
			if size == nil {
				metrics.ImportLogicalWriteBytesFallbacks.Inc()
				mlog.Warn(ctx, "missing import field logical size, reporting zero for job",
					mlog.FieldJobID(job.GetJobID()), mlog.FieldSegmentID(segment.GetID()), mlog.FieldFieldID(id))
				return 0
			}
			total += int64(size.GetPayloadBytes())
		}
	}
	return total
}

func logicalWriteAllowedFieldIDs(schema *schemapb.CollectionSchema) []int64 {
	allowInsertAutoID, _ := common.IsAllowInsertAutoID(schema.Properties...)
	var ids []int64
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		if field.FieldID < common.StartOfUserFieldID || field.IsFunctionOutput {
			continue
		}
		if field.IsPrimaryKey && field.AutoID && !allowInsertAutoID {
			continue
		}
		ids = append(ids, field.FieldID)
	}
	return ids
}
