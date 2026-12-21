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

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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
	missingStats = storage.LogicalWriteFallbackMissingStats
	missingField = storage.LogicalWriteFallbackMissingField
)

// LogicalWriteSnapshot holds one import job's payload or its first unavailable size.
type LogicalWriteSnapshot struct {
	Bytes  int64
	Reason string

	taskID    int64
	segmentID int64
	fieldID   int64
	applied   bool
}

func saturatingAddInt64(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

// extractSegmentLogicalWriteBytes resolves the scalar logical write bytes (or
// structured fallback reason) for one completed import segment result, covering
// all rolling-upgrade paths:
//   - Zero-row segments or exempt jobs contribute a measured 0.
//   - New workers populate reportedBytes directly on StorageV3 results, or
//     reportedFallback when a required field or snapshot was missing.
//   - Legacy workers omit reportedBytes/reportedFallback but ship deprecated
//     Statistics.FieldLogicalSizes; DataCoord extracts the scalar total (or
//     exact missing_field / missing_stats fallback) here before stripping
//     FieldLogicalSizes from SegmentInfo.
//   - Non-V3 writes or missing/incomplete stats return nil with a structured
//     LogicalWriteFallback (fail-open).
func extractSegmentLogicalWriteBytes(
	job ImportJob,
	segmentID int64,
	rows int64,
	manifestPath string,
	reportedBytes *int64,
	reportedFallback *datapb.LogicalWriteFallback,
	legacySizes *datapb.FieldLogicalSizes,
) (*int64, *datapb.LogicalWriteFallback) {
	if rows <= 0 {
		return proto.Int64(0), nil
	}
	if job == nil || job.GetSchema() == nil || importutilv2.IsBackup(job.GetOptions()) || importutilv2.IsL0Import(job.GetOptions()) {
		return proto.Int64(0), nil
	}
	if manifestPath == "" {
		return nil, storage.LogicalWriteBytesFallback(segmentID, 0)
	}
	if reportedBytes != nil {
		if *reportedBytes < 0 {
			return nil, storage.LogicalWriteBytesFallback(segmentID, 0)
		}
		return proto.Int64(*reportedBytes), nil
	}
	if reportedFallback != nil && reportedFallback.GetReason() != "" {
		fb := proto.CloneOf(reportedFallback)
		if fb.GetSegmentId() == 0 {
			fb.SegmentId = segmentID
		}
		return nil, fb
	}
	if legacySizes != nil {
		if err := meta.CheckFieldLogicalSizes(legacySizes, rows, manifestPath); err != nil {
			return nil, storage.LogicalWriteBytesFallback(segmentID, 0)
		}
		total, missingID, ok := storage.SumLogicalWriteBytes(job.GetSchema(), legacySizes, rows)
		if !ok {
			return nil, storage.LogicalWriteBytesFallback(segmentID, missingID)
		}
		return proto.Int64(total), nil
	}
	return nil, storage.LogicalWriteBytesFallback(segmentID, 0)
}

func extractImportV2TaskLogicalWriteBytes(job ImportJob, segments []*datapb.ImportSegmentInfo) (*int64, *datapb.LogicalWriteFallback) {
	var total int64
	for _, info := range segments {
		segBytes, fallback := extractSegmentLogicalWriteBytes(
			job,
			info.GetSegmentID(),
			info.GetImportedRows(),
			info.GetManifestPath(),
			info.LogicalWriteBytes,
			info.GetLogicalWriteFallback(),
			info.GetStats().GetFieldLogicalSizes(), //nolint:staticcheck // rolling-upgrade fallback from legacy worker
		)
		if segBytes == nil {
			return nil, fallback
		}
		total = saturatingAddInt64(total, *segBytes)
	}
	return proto.Int64(total), nil
}

func extractImportV3TaskLogicalWriteBytes(job ImportJob, segmentIDs []int64, results []*datapb.ImportTaskV3Result) (*int64, *datapb.LogicalWriteFallback) {
	var total int64
	for i, result := range results {
		var segID int64
		if i < len(segmentIDs) {
			segID = segmentIDs[i]
		}
		segBytes, fallback := extractSegmentLogicalWriteBytes(
			job,
			segID,
			result.GetRows(),
			result.GetManifestPath(),
			result.LogicalWriteBytes,
			result.GetLogicalWriteFallback(),
			result.GetStatistics().GetFieldLogicalSizes(), //nolint:staticcheck // rolling-upgrade fallback from legacy worker
		)
		if segBytes == nil {
			return nil, fallback
		}
		total = saturatingAddInt64(total, *segBytes)
	}
	return proto.Int64(total), nil
}

func taskLogicalWriteMetering(task ImportTask) (int64, *datapb.LogicalWriteFallback, bool) {
	if provider, ok := task.(interface {
		getLogicalWriteMetering() (int64, *datapb.LogicalWriteFallback, bool)
	}); ok {
		return provider.getLogicalWriteMetering()
	}
	return 0, nil, false
}

func firstTaskSegmentID(task ImportTask) int64 {
	if ids := ImportTaskSegmentIDs(task); len(ids) > 0 {
		return ids[0]
	}
	return 0
}

type rawSegmentInfoLoader interface {
	LoadRawSegmentInfo(ctx context.Context, collectionID, partitionID, segmentID int64) (*datapb.SegmentInfo, error)
}

func legacySegmentFieldLogicalSizes(segment *datapb.SegmentInfo) *datapb.FieldLogicalSizes {
	sizes := segment.GetStats().GetFieldLogicalSizes() //nolint:staticcheck // one-time startup migration
	if sizes.GetVersion() == storage.FieldLogicalSizeVersion &&
		segment.GetStorageVersion() == storage.StorageV3 &&
		segment.GetLevel() != datapb.SegmentLevel_L0 &&
		segment.GetFieldLogicalSizesManifest() != "" && //nolint:staticcheck
		packed.SameManifestPath(segment.GetFieldLogicalSizesManifest(), segment.GetManifestPath()) && //nolint:staticcheck
		meta.CheckFieldLogicalSizes(sizes, segment.GetNumOfRows(), segment.GetManifestPath()) == nil {
		return sizes
	}
	return nil
}

func isEligibleForLegacyTaskMigration(job ImportJob) bool {
	if job.GetSchema() == nil || importutilv2.IsBackup(job.GetOptions()) || importutilv2.IsL0Import(job.GetOptions()) {
		return false
	}
	if isV3Job(job) {
		return job.GetState() == internalpb.ImportJobState_Importing
	}
	switch job.GetState() {
	case internalpb.ImportJobState_PreImporting,
		internalpb.ImportJobState_AssigningIDRange,
		internalpb.ImportJobState_Importing:
		return true
	default:
		return false
	}
}

// migrateInFlightLegacyImportTasks performs a one-time startup migration for
// in-flight jobs that already have Completed V2/V3 tasks written by an older
// DataCoord (where logical_write_bytes and logical_write_fallback are both
// unset on the task, while the legacy per-field totals still sit in etcd on
// the un-scrubbed SegmentInfo records). For V2, jobs in PreImporting or
// AssigningIDRange are also included because createImportTasks publishes
// Request import tasks individually before transitioning the job to Importing,
// and the inspector can already schedule and complete earlier tasks while the
// job is still in those states.
//
// Only the small set of segments owned by those in-flight tasks is read from
// KV via LoadRawSegmentInfo; the temporary proto is discarded immediately after
// extracting the scalar (or fallback) and is never retained in memory. If any
// KV read or task persistence fails transiently, the error is returned so
// startup retry can re-run idempotently without overwriting any legacy segment
// record in etcd.
func migrateInFlightLegacyImportTasks(ctx context.Context, catalog metastore.GenericCatalog, mt *meta.Meta, importMeta *Meta) error {
	if mt == nil || importMeta == nil {
		return nil
	}
	rawLoader, ok := catalog.(rawSegmentInfoLoader)
	if !ok {
		return nil
	}

	var importingJobs []ImportJob
	for _, job := range importMeta.Jobs {
		if !isEligibleForLegacyTaskMigration(job) {
			continue
		}
		importingJobs = append(importingJobs, job)
	}
	sort.Slice(importingJobs, func(i, j int) bool {
		return importingJobs[i].GetJobID() < importingJobs[j].GetJobID()
	})

	for _, job := range importingJobs {
		filters := []ImportTaskFilter{
			WithStates(datapb.ImportTaskStateV2_Completed),
		}
		if isV3Job(job) {
			filters = append(filters, WithType(ImportTaskV3Type))
		} else {
			filters = append(filters, WithType(ImportTaskType), WithRequestSource())
		}
		completedTasks := importMeta.GetTaskByJob(ctx, job.GetJobID(), filters...)
		sort.Slice(completedTasks, func(i, j int) bool {
			return completedTasks[i].GetTaskID() < completedTasks[j].GetTaskID()
		})

		seenSegs := make(map[int64]struct{})
		for _, task := range completedTasks {
			// Skip tasks already migrated or produced by a new DataCoord.
			_, existingFallback, hasBytes := taskLogicalWriteMetering(task)
			if hasBytes || existingFallback != nil {
				for _, segID := range ImportTaskSegmentIDs(task) {
					seenSegs[segID] = struct{}{}
				}
				continue
			}

			migratedBytes, migratedFallback, err := migrateLegacyTaskLogicalWriteBytes(ctx, rawLoader, mt, job, task, seenSegs)
			if err != nil {
				return err
			}
			if err := importMeta.UpdateTask(ctx, task.GetTaskID(), UpdateLogicalWriteMetering(migratedBytes, migratedFallback)); err != nil {
				return err
			}
			mlog.Info(ctx, "migrated legacy completed import task logical write metering",
				mlog.FieldJobID(job.GetJobID()),
				mlog.FieldTaskID(task.GetTaskID()),
				mlog.Bool("hasBytes", migratedBytes != nil),
				mlog.Int64("logicalWriteBytes", migratedBytesVal(migratedBytes)),
				mlog.String("fallbackReason", migratedFallback.GetReason()))
		}
	}
	return nil
}

func migratedBytesVal(v *int64) int64 {
	if v == nil {
		return 0
	}
	return *v
}

func migrateLegacyTaskLogicalWriteBytes(
	ctx context.Context,
	rawLoader rawSegmentInfoLoader,
	mt *meta.Meta,
	job ImportJob,
	task ImportTask,
	seenSegs map[int64]struct{},
) (*int64, *datapb.LogicalWriteFallback, error) {
	var total int64
	for _, segID := range ImportTaskSegmentIDs(task) {
		if _, dup := seenSegs[segID]; dup {
			continue
		}
		seenSegs[segID] = struct{}{}

		memSeg := mt.GetSegment(ctx, segID)
		if !meta.IsSegmentHealthy(memSeg) || memSeg.GetNumOfRows() <= 0 {
			continue
		}
		if memSeg.GetCollectionID() != job.GetCollectionID() ||
			memSeg.GetStorageVersion() != storage.StorageV3 ||
			memSeg.GetLevel() == datapb.SegmentLevel_L0 ||
			memSeg.GetManifestPath() == "" {
			return nil, storage.LogicalWriteBytesFallback(segID, 0), nil
		}

		rawSeg, err := rawLoader.LoadRawSegmentInfo(ctx, memSeg.GetCollectionID(), memSeg.GetPartitionID(), segID)
		if err != nil {
			if errors.Is(err, merr.ErrIoKeyNotFound) {
				return nil, storage.LogicalWriteBytesFallback(segID, 0), nil
			}
			return nil, nil, err
		}
		if rawSeg.GetID() != segID ||
			rawSeg.GetCollectionID() != job.GetCollectionID() ||
			rawSeg.GetPartitionID() != memSeg.GetPartitionID() ||
			rawSeg.GetNumOfRows() != memSeg.GetNumOfRows() {
			return nil, storage.LogicalWriteBytesFallback(segID, 0), nil
		}
		sizes := legacySegmentFieldLogicalSizes(rawSeg)
		if sizes == nil {
			return nil, storage.LogicalWriteBytesFallback(segID, 0), nil
		}
		segBytes, missingID, ok := storage.SumLogicalWriteBytes(job.GetSchema(), sizes, rawSeg.GetNumOfRows())
		if !ok {
			return nil, storage.LogicalWriteBytesFallback(segID, missingID), nil
		}
		total = saturatingAddInt64(total, segBytes)
	}
	return proto.Int64(total), nil, nil
}

// ComputeLogicalWriteBytes aggregates scalar logical write bytes recorded on
// the job's completed import tasks. Because each task persists its scalar total
// (or structured fallback reason) on completion, the measurement survives
// DataCoord restarts and is garbage-collected with the import job without ever
// residing in SegmentInfo.
//
// Snapshot before V2 sort can apply TTL and before publication allows
// compaction. Jobs already past Importing at upgrade may report zero.
// Commit never backfills from published segments.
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
		bytes, fallback, ok := taskLogicalWriteMetering(task)
		if !ok {
			reason := missingStats
			segID := firstTaskSegmentID(task)
			var fieldID int64
			if fallback != nil {
				if fallback.GetReason() != "" {
					reason = fallback.GetReason()
				}
				if fallback.GetSegmentId() != 0 {
					segID = fallback.GetSegmentId()
				}
				fieldID = fallback.GetFieldId()
			}
			return LogicalWriteSnapshot{
				Reason:    reason,
				taskID:    task.GetTaskID(),
				segmentID: segID,
				fieldID:   fieldID,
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
	fields := []mlog.Field{
		mlog.FieldJobID(job.GetJobID()), mlog.String("jobVersion", version),
		mlog.String("reason", s.Reason), mlog.FieldTaskID(s.taskID),
		mlog.FieldSegmentID(s.segmentID),
	}
	if s.Reason == missingField {
		fields = append(fields, mlog.FieldFieldID(s.fieldID))
	}
	mlog.Warn(ctx, "import logical size unavailable, reporting zero for job", fields...)
}
