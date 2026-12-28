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
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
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

const (
	missingStats = "missing_stats"
	missingField = "missing_field"
)

// LogicalWriteSnapshot holds one import job's payload or its first unavailable size.
type LogicalWriteSnapshot struct {
	Bytes  int64
	Reason string

	segmentID      int64
	storageVersion int64
	fieldID        int64
	applied        bool
}

// ComputeLogicalWriteBytes measures materialized StorageV3 payloads. The frozen
// schema cannot tell which columns a file supplied. With allow_insert_auto_id
// or allowInsertNonBM25FunctionOutputs enabled, even omitted PKs or embedding
// outputs count once generated, like filled defaults and empty $meta ("{}", 2 B/row).
//
// Snapshot before V2 sort can apply TTL or lose TEXT sizes and before publication
// allows compaction. Jobs already past Importing at upgrade may report zero.
// Commit never backfills from published segments.
func ComputeLogicalWriteBytes(job ImportJob, segments []*meta.SegmentInfo) LogicalWriteSnapshot {
	if job.GetSchema() == nil || importutilv2.IsBackup(job.GetOptions()) || importutilv2.IsL0Import(job.GetOptions()) {
		return LogicalWriteSnapshot{}
	}
	fieldIDs := logicalWriteAllowedFieldIDs(job.GetSchema())
	var total int64
	for _, segment := range segments {
		// SegmentFieldLogicalSizes also rejects non-V3 and stale manifests.
		sizes := meta.SegmentFieldLogicalSizes(segment.SegmentInfo)
		if sizes == nil {
			return LogicalWriteSnapshot{Reason: missingStats, segmentID: segment.GetID(), storageVersion: segment.GetStorageVersion()}
		}
		for _, id := range fieldIDs {
			size := sizes.GetFields()[id]
			if size == nil {
				return LogicalWriteSnapshot{Reason: missingField, segmentID: segment.GetID(), storageVersion: segment.GetStorageVersion(), fieldID: id}
			}
			total += int64(size.GetPayloadBytes())
		}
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
	fields := []mlog.Field{
		mlog.FieldJobID(job.GetJobID()), mlog.String("jobVersion", version),
		mlog.String("reason", s.Reason), mlog.FieldSegmentID(s.segmentID),
		mlog.Int64("storageVersion", s.storageVersion),
	}
	if s.Reason == missingField {
		fields = append(fields, mlog.FieldFieldID(s.fieldID))
	}
	mlog.Warn(ctx, "import logical size unavailable, reporting zero for job", fields...)
}

func logicalWriteAllowedFieldIDs(schema *schemapb.CollectionSchema) []int64 {
	allowInsertAutoID, _ := common.IsAllowInsertAutoID(schema.GetProperties()...)
	precomputed := typeutil.NewUniqueSet()
	if common.GetCollectionAllowInsertNonBM25FunctionOutputs(schema.GetProperties()) {
		for _, fn := range schema.GetFunctions() {
			// Both import pipelines always recompute BM25 and MinHash.
			if fn.GetType() == schemapb.FunctionType_BM25 || fn.GetType() == schemapb.FunctionType_MinHash {
				continue
			}
			precomputed.Insert(fn.GetOutputFieldIds()...)
		}
	}
	var ids []int64
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		id := field.GetFieldID()
		if id < common.StartOfUserFieldID || (field.GetIsFunctionOutput() && !precomputed.Contain(id)) {
			continue
		}
		if typeutil.IsAutoPKField(field) && !allowInsertAutoID {
			continue
		}
		ids = append(ids, id)
	}
	return ids
}
