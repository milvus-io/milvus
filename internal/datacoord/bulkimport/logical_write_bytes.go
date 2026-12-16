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

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ComputeJobLogicalWriteBytes aggregates the logical payload bytes written by an
// import job across its final healthy committed segments.
//
// Accounting rules:
//   - Backup/Restore and L0 delete imports are exempt and return 0.
//   - Only user input fields from typeutil.GetAllFieldSchemas(schema) are counted:
//     system fields (< StartOfUserFieldID), function output fields, and AutoID
//     primary keys (unless allow_insert_auto_id=true) are excluded.
//   - Only FieldLogicalSize.PayloadBytes is summed; ValidityBits is excluded.
//   - Segment IDs are deduplicated across V2 (avoiding double counting original
//     and sorted segments), V3, and committed staged segment change groups; only
//     healthy non-empty segments from ImportTaskSourceV2_Request tasks are counted.
//   - Fail-Open: if any non-empty committed segment lacks valid FieldLogicalSizes
//     (e.g. StorageV1/V2 when useLoonFFI=false), log a warning and return 0 rather
//     than blocking commit or returning a partial total.
func ComputeJobLogicalWriteBytes(ctx context.Context, job ImportJob, importMeta ImportMeta, mt *meta.Meta) int64 {
	if job == nil || importMeta == nil || mt == nil || mt.Segments == nil {
		return 0
	}
	if importutilv2.IsBackup(job.GetOptions()) || importutilv2.IsL0Import(job.GetOptions()) {
		return 0
	}
	allowedFieldIDs := logicalWriteAllowedFieldIDs(job.GetSchema())
	if len(allowedFieldIDs) == 0 {
		return 0
	}

	segments := collectFinalCommittedImportSegments(ctx, job.GetJobID(), importMeta, mt)
	if len(segments) == 0 {
		return 0
	}

	var totalBytes uint64
	var overflowed bool
	for _, seg := range segments {
		sizes := meta.SegmentFieldLogicalSizes(seg.SegmentInfo)
		if sizes == nil {
			mlog.Warn(ctx, "missing field logical sizes for committed import segment, fail-open returning 0",
				mlog.FieldJobID(job.GetJobID()),
				mlog.FieldCollectionID(job.GetCollectionID()),
				mlog.FieldSegmentID(seg.GetID()),
				mlog.Int64("storageVersion", seg.GetStorageVersion()),
				mlog.Int64("numRows", seg.GetNumOfRows()))
			return 0
		}
		if overflowed {
			continue
		}
		fields := sizes.GetFields()
		for fieldID := range allowedFieldIDs {
			fieldSize := fields[fieldID]
			if fieldSize == nil {
				continue
			}
			payload := fieldSize.GetPayloadBytes()
			if payload > math.MaxInt64-totalBytes {
				totalBytes = math.MaxInt64
				overflowed = true
				break
			}
			totalBytes += payload
		}
	}
	if overflowed {
		mlog.Warn(ctx, "logical write bytes overflow int64 for import job, clamping to MaxInt64",
			mlog.FieldJobID(job.GetJobID()),
			mlog.FieldCollectionID(job.GetCollectionID()))
		return math.MaxInt64
	}
	return int64(totalBytes)
}

func logicalWriteAllowedFieldIDs(schema *schemapb.CollectionSchema) map[int64]struct{} {
	if schema == nil {
		return nil
	}
	allowInsertAutoID, _ := common.IsAllowInsertAutoID(schema.GetProperties()...)
	allFields := typeutil.GetAllFieldSchemas(schema)
	allowed := make(map[int64]struct{}, len(allFields))
	for _, field := range allFields {
		if field == nil {
			continue
		}
		fieldID := field.GetFieldID()
		if fieldID < common.StartOfUserFieldID {
			continue
		}
		if field.GetIsFunctionOutput() {
			continue
		}
		if field.GetIsPrimaryKey() && field.GetAutoID() && !allowInsertAutoID {
			continue
		}
		allowed[fieldID] = struct{}{}
	}
	return allowed
}

func collectFinalCommittedImportSegments(ctx context.Context, jobID int64, importMeta ImportMeta, mt *meta.Meta) []*meta.SegmentInfo {
	seen := make(map[int64]struct{})
	segments := make([]*meta.SegmentInfo, 0)
	addSegment := func(segID int64) {
		if _, ok := seen[segID]; ok {
			return
		}
		seen[segID] = struct{}{}
		seg := mt.GetSegment(ctx, segID)
		if seg == nil || !meta.IsSegmentHealthy(seg) || seg.GetNumOfRows() == 0 {
			return
		}
		segments = append(segments, seg)
	}

	// Import V2 request tasks: prefer healthy sorted replacement over its
	// original segment when sort compaction paired them 1:1, and always drop
	// non-healthy (e.g. Dropped) segments.
	for _, task := range importMeta.GetTaskByJob(ctx, jobID, WithType(ImportTaskType), WithRequestSource()) {
		t, ok := task.(*Task)
		if !ok {
			continue
		}
		output := t.Task.Load()
		originals := output.GetSegmentIDs()
		sorted := output.GetSortedSegmentIDs()
		if len(sorted) == len(originals) && len(sorted) > 0 {
			for i, sortedID := range sorted {
				if meta.IsSegmentHealthy(mt.GetSegment(ctx, sortedID)) {
					addSegment(sortedID)
					continue
				}
				addSegment(originals[i])
			}
			continue
		}
		for _, segID := range originals {
			addSegment(segID)
		}
		for _, segID := range sorted {
			addSegment(segID)
		}
	}

	// Import V3 request tasks: ImportTaskSegmentIDs only returns the active
	// segment ID of Completed tasks.
	for _, task := range importMeta.GetTaskByJob(ctx, jobID, WithType(ImportTaskV3Type), WithRequestSource()) {
		for _, segID := range ImportTaskSegmentIDs(task) {
			addSegment(segID)
		}
	}

	// Include committed staged segment-change replacements (if any replaced an
	// original segment which is now Dropped). Deduplication via seen avoids
	// double counting unmodified staged segments.
	for _, source := range []model.SegmentChangeSource{model.SegmentChangeSourceImportJob, model.SegmentChangeSourceCDCReplicated} {
		for _, group := range mt.ProducerChangeGroups(source, jobID, "") {
			if group.State != model.SegmentChangeStateCommitted {
				continue
			}
			for _, segID := range group.NewSegmentIDs {
				addSegment(segID)
			}
		}
	}

	return segments
}
