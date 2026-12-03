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

package copysegment

import (
	"math"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// registerRestoreSegments resumes registration from the durable Job, before
// dispatching any copy tasks. AddSegment preserves already-registered records.
func (c *Checker) registerRestoreSegments(job CopySegmentJob) error {
	snapshot, err := loadCopySnapshot(c.Ctx, job, c.SnapshotSource, c.Meta.ReadManifestIndexesWithIO)
	if err != nil {
		return err
	}
	sources := make(map[int64]*datapb.SegmentDescription, len(snapshot.Segments))
	for _, segment := range snapshot.Segments {
		sources[segment.GetSegmentId()] = segment
	}
	var sourceSchema *schemapb.CollectionSchema
	if snapshot.Collection != nil {
		sourceSchema = snapshot.Collection.GetSchema()
	}
	recipe := job.(*Job)
	for _, mapping := range job.GetIdMappings() {
		source := sources[mapping.GetSourceSegmentId()]
		if source == nil {
			return merr.WrapErrDataIntegrityMsg("restore source segment %d is absent from snapshot", mapping.GetSourceSegmentId())
		}
		channel, ok := recipe.GetChannelMapping()[source.GetChannelName()]
		if !ok {
			return merr.WrapErrDataIntegrityMsg("restore job has no mapping for source channel %s", source.GetChannelName())
		}
		var localSource *meta.SegmentInfo
		if !job.GetExternal() && c.Meta != nil && c.Meta.Segments != nil {
			localSource = c.Meta.GetSegment(c.Ctx, source.GetSegmentId())
		}
		resolvedStats := ResolveRestoreSegmentStats(source, localSource, sourceSchema)
		segment := RestoredSegmentInfo(
			source,
			job.GetCollectionId(),
			mapping.GetPartitionId(),
			mapping.GetTargetSegmentId(),
			channel,
			recipe.GetTransformStartAfterTimeticks()[channel],
			resolvedStats,
		)
		if err := c.Meta.AddSegment(c.Ctx, segment); err != nil {
			return err
		}
	}
	return nil
}

func RestoredSegmentInfo(source *datapb.SegmentDescription, collectionID, partitionID, segmentID int64, channel string, start uint64, stats *datapb.Statistics) *meta.SegmentInfo {
	startPos := proto.Clone(source.GetStartPosition()).(*msgpb.MsgPosition)
	dmlPos := proto.Clone(source.GetDmlPosition()).(*msgpb.MsgPosition)
	if startPos != nil {
		startPos.ChannelName = channel
	}
	if dmlPos != nil {
		dmlPos.ChannelName = channel
	}
	return meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: segmentID, CollectionID: collectionID, PartitionID: partitionID,
		InsertChannel: channel, NumOfRows: source.GetNumOfRows(),
		State: commonpb.SegmentState_Importing, IsImporting: true,
		MaxRowNum: Params.DataCoordCfg.SegmentMaxSize.GetAsInt64(),
		Level:     source.GetSegmentLevel(), LastExpireTime: math.MaxUint64,
		StartPosition: startPos, DmlPosition: dmlPos,
		StorageVersion: source.GetStorageVersion(), IsSorted: source.GetIsSorted(),
		CommitTimestamp: source.GetCommitTimestamp(), TransformStartAfterTimetick: start,
		Stats: clonePortableStats(stats),
	})
}

func clonePortableStats(stats *datapb.Statistics) *datapb.Statistics {
	if stats == nil {
		return nil
	}
	cloned := proto.Clone(stats).(*datapb.Statistics)
	cloned.FieldLogicalSizes = nil
	return cloned
}

// HasNonEmptyStats reports whether stats carries any non-zero counter,
// timestamp bound, map entry, format, or load-resource metadata.
func HasNonEmptyStats(stats *datapb.Statistics) bool {
	if stats == nil {
		return false
	}
	return stats.GetInsertBinlogSize() > 0 ||
		stats.GetStatsBinlogSize() > 0 ||
		stats.GetDeltaBinlogSize() > 0 ||
		stats.GetDeleteNumRows() > 0 ||
		stats.GetInsertBinlogCount() > 0 ||
		stats.GetDeltaBinlogCount() > 0 ||
		stats.GetTimestampFrom() > 0 ||
		stats.GetTimestampTo() > 0 ||
		stats.GetDeltaTimestampFrom() > 0 ||
		stats.GetDeltaTimestampTo() > 0 ||
		len(stats.GetTimestampQuantiles()) > 0 ||
		len(stats.GetNullCounts()) > 0 ||
		len(stats.GetValidElementCounts()) > 0 ||
		len(stats.GetFormats()) > 0 ||
		len(stats.GetLoadResource().GetColumnGroups()) > 0
}

// RequiresRestoreInsertStats reports whether a restored segment needs
// insert-byte statistics preserved or reconstructed beyond FieldBinlog arrays.
func RequiresRestoreInsertStats(storageVersion int64, level datapb.SegmentLevel, numOfRows int64) bool {
	return storageVersion >= storage.StorageV3 && level != datapb.SegmentLevel_L0 && numOfRows > 0
}

// ResolveAuthoritativeSegmentStats returns real Statistics for a snapshot
// segment from either SegmentDescription.Stats or a same-cluster local source
// at the exact same pinned manifest revision. It never fabricates estimates,
// and retains partial authoritative counters (such as delete counts when
// insert bytes are missing) instead of discarding them.
func ResolveAuthoritativeSegmentStats(
	source *datapb.SegmentDescription,
	localSource *meta.SegmentInfo,
) *datapb.Statistics {
	requiresInsert := RequiresRestoreInsertStats(source.GetStorageVersion(), source.GetSegmentLevel(), source.GetNumOfRows())
	requiresL0Delta := source.GetStorageVersion() >= storage.StorageV3 &&
		source.GetSegmentLevel() == datapb.SegmentLevel_L0 &&
		len(source.GetDeltalogs()) == 0

	srcStats := clonePortableStats(source.GetStats())
	if !HasNonEmptyStats(srcStats) {
		srcStats = nil
	}
	if srcStats != nil {
		if (!requiresInsert && !requiresL0Delta) ||
			(requiresInsert && srcStats.GetInsertBinlogSize() > 0) ||
			(requiresL0Delta && hasDeltaStats(srcStats)) {
			return srcStats
		}
	}

	var localStats *datapb.Statistics
	if localSource != nil &&
		source.GetManifestPath() != "" &&
		packed.SameManifestPath(localSource.GetManifestPath(), source.GetManifestPath()) {
		candidate := clonePortableStats(localSource.EnsureStats())
		if HasNonEmptyStats(candidate) {
			localStats = candidate
		}
	}
	if localStats != nil {
		if (requiresInsert && localStats.GetInsertBinlogSize() > 0) ||
			(requiresL0Delta && hasDeltaStats(localStats)) {
			if srcStats != nil {
				mergeMissingStats(localStats, srcStats)
			}
			return localStats
		}
	}
	if srcStats != nil {
		if localStats != nil {
			mergeMissingStats(srcStats, localStats)
		}
		return srcStats
	}
	return localStats
}

// ResolveRestoreSegmentStats resolves authoritative Statistics first, derives
// available fields from snapshot FieldBinlogs (keeping measured insert size
// when binlog coverage is complete), and fills only a missing insert size with
// a schema-based estimate for legacy manifest-only V3 snapshots.
func ResolveRestoreSegmentStats(
	source *datapb.SegmentDescription,
	localSource *meta.SegmentInfo,
	schema *schemapb.CollectionSchema,
) *datapb.Statistics {
	resolved := ResolveAuthoritativeSegmentStats(source, localSource)
	if !RequiresRestoreInsertStats(source.GetStorageVersion(), source.GetSegmentLevel(), source.GetNumOfRows()) {
		return resolved
	}
	if resolved != nil && resolved.GetInsertBinlogSize() > 0 {
		return resolved
	}

	derived := storage.BuildStatsFromFieldBinlogs(
		source.GetBinlogs(),
		source.GetStatslogs(),
		source.GetBm25Statslogs(),
		source.GetDeltalogs(),
	)
	completeBinlogs := hasCompleteInsertBinlogCoverage(source.GetBinlogs(), schema, source.GetNumOfRows()) &&
		derived.GetInsertBinlogSize() > 0

	if resolved == nil {
		resolved = derived
	} else {
		mergeMissingStats(resolved, derived)
		if completeBinlogs {
			resolved.InsertBinlogSize = derived.GetInsertBinlogSize()
		}
	}

	if !completeBinlogs {
		if est := estimateRestoreInsertSize(schema, source.GetNumOfRows()); est > resolved.GetInsertBinlogSize() {
			resolved.InsertBinlogSize = est
		}
	}
	if !HasNonEmptyStats(resolved) {
		return nil
	}
	return resolved
}

func hasCompleteInsertBinlogCoverage(binlogs []*datapb.FieldBinlog, schema *schemapb.CollectionSchema, numOfRows int64) bool {
	if len(binlogs) == 0 || numOfRows <= 0 {
		return false
	}
	coveredFields := make(map[int64]struct{}, len(binlogs))
	hasOpaqueGroup0 := false
	hasNonEmpty := false
	for _, fb := range binlogs {
		if len(fb.GetBinlogs()) == 0 {
			continue
		}
		hasNonEmpty = true
		var entries int64
		for _, b := range fb.GetBinlogs() {
			entries += b.GetEntriesNum()
		}
		if entries != numOfRows {
			return false
		}
		if childFields := fb.GetChildFields(); len(childFields) > 0 {
			for _, fID := range childFields {
				coveredFields[fID] = struct{}{}
			}
		} else {
			if fb.GetFieldID() == 0 {
				hasOpaqueGroup0 = true
			}
			coveredFields[fb.GetFieldID()] = struct{}{}
		}
	}
	if !hasNonEmpty {
		return false
	}
	if schema != nil && !hasOpaqueGroup0 {
		for _, field := range schema.GetFields() {
			if field.GetFieldID() < common.StartOfUserFieldID ||
				field.GetNullable() ||
				field.GetIsDynamic() ||
				field.GetExternalField() != "" {
				continue
			}
			if _, ok := coveredFields[field.GetFieldID()]; !ok {
				return false
			}
		}
	}
	return true
}

func mergeMissingStats(dst, src *datapb.Statistics) bool {
	if dst == nil || src == nil {
		return false
	}
	modified := false
	if dst.StatsBinlogSize == 0 && src.GetStatsBinlogSize() > 0 {
		dst.StatsBinlogSize = src.GetStatsBinlogSize()
		modified = true
	}
	if !hasDeltaStats(dst) && hasDeltaStats(src) {
		dst.DeltaBinlogSize = src.GetDeltaBinlogSize()
		dst.DeleteNumRows = src.GetDeleteNumRows()
		dst.DeltaBinlogCount = src.GetDeltaBinlogCount()
		dst.DeltaTimestampFrom = src.GetDeltaTimestampFrom()
		dst.DeltaTimestampTo = src.GetDeltaTimestampTo()
		modified = true
	}
	if dst.InsertBinlogCount == 0 && src.GetInsertBinlogCount() > 0 {
		dst.InsertBinlogCount = src.GetInsertBinlogCount()
		modified = true
	}
	if dst.TimestampFrom == 0 && src.GetTimestampFrom() > 0 {
		dst.TimestampFrom = src.GetTimestampFrom()
		modified = true
	}
	if dst.TimestampTo == 0 && src.GetTimestampTo() > 0 {
		dst.TimestampTo = src.GetTimestampTo()
		modified = true
	}
	if len(dst.TimestampQuantiles) == 0 && len(src.GetTimestampQuantiles()) > 0 {
		dst.TimestampQuantiles = append([]int64(nil), src.GetTimestampQuantiles()...)
		modified = true
	}
	if len(src.GetNullCounts()) > 0 {
		if dst.NullCounts == nil {
			dst.NullCounts = make(map[int64]int64, len(src.GetNullCounts()))
		}
		for fieldID, count := range src.GetNullCounts() {
			if _, exists := dst.NullCounts[fieldID]; !exists {
				dst.NullCounts[fieldID] = count
				modified = true
			}
		}
	}
	if len(src.GetValidElementCounts()) > 0 {
		if dst.ValidElementCounts == nil {
			dst.ValidElementCounts = make(map[int64]int64, len(src.GetValidElementCounts()))
		}
		for fieldID, count := range src.GetValidElementCounts() {
			if _, exists := dst.ValidElementCounts[fieldID]; !exists {
				dst.ValidElementCounts[fieldID] = count
				modified = true
			}
		}
	}
	if len(dst.Formats) == 0 && len(src.GetFormats()) > 0 {
		dst.Formats = append([]string(nil), src.GetFormats()...)
		modified = true
	}
	if dst.LoadResource == nil && src.GetLoadResource() != nil {
		dst.LoadResource = proto.Clone(src.GetLoadResource()).(*datapb.LoadResourceStatistics)
		modified = true
	}
	return modified
}

func estimateRestoreInsertSize(schema *schemapb.CollectionSchema, numOfRows int64) int64 {
	if schema == nil || numOfRows <= 0 {
		return 0
	}
	bytesPerRow, err := typeutil.EstimateSizePerRecord(schema)
	if err != nil || bytesPerRow <= 0 {
		return 0
	}
	perRow := int64(bytesPerRow)
	if numOfRows > math.MaxInt64/perRow {
		return math.MaxInt64
	}
	return perRow * numOfRows
}

func hasDeltaStats(stats *datapb.Statistics) bool {
	return stats.GetDeltaBinlogSize() > 0 || stats.GetDeleteNumRows() > 0 || stats.GetDeltaBinlogCount() > 0
}

// MergeRestoreDeltaStats incrementally folds added deltalogs into stats without
// resetting previously accumulated manifest-owned delta counters.
func MergeRestoreDeltaStats(stats *datapb.Statistics, addedDeltalogs []*datapb.FieldBinlog) {
	if stats == nil || len(addedDeltalogs) == 0 {
		return
	}
	deltaInc := storage.BuildStatsFromFieldBinlogs(nil, nil, nil, addedDeltalogs)
	stats.DeltaBinlogSize += deltaInc.GetDeltaBinlogSize()
	stats.DeltaBinlogCount += deltaInc.GetDeltaBinlogCount()
	stats.DeleteNumRows += deltaInc.GetDeleteNumRows()
	if tsFrom := deltaInc.GetDeltaTimestampFrom(); tsFrom != 0 && (stats.DeltaTimestampFrom == 0 || tsFrom < stats.DeltaTimestampFrom) {
		stats.DeltaTimestampFrom = tsFrom
	}
	if tsTo := deltaInc.GetDeltaTimestampTo(); tsTo > stats.DeltaTimestampTo {
		stats.DeltaTimestampTo = tsTo
	}
}
