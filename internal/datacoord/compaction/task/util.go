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

package task

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Both insert and delete readers use the pinned manifest on V3, including
// on older workers that already handle catalog-recovered segments. Preserve
// file lists for legacy inputs and for tasks that carry extra file metadata.
func compactionInput(id int64, segment *meta.SegmentInfo, schema *schemapb.CollectionSchema) *datapb.CompactionSegmentBinlogs {
	input := &datapb.CompactionSegmentBinlogs{
		SegmentID:         id,
		CollectionID:      segment.GetCollectionID(),
		PartitionID:       segment.GetPartitionID(),
		Level:             segment.GetLevel(),
		InsertChannel:     segment.GetInsertChannel(),
		IsSorted:          segment.GetIsSorted(),
		StorageVersion:    segment.GetStorageVersion(),
		Manifest:          segment.GetManifestPath(),
		FieldLogicalSizes: meta.SegmentFieldLogicalSizes(segment.SegmentInfo),
		CommitTimestamp:   segment.GetCommitTimestamp(),
	}
	if len(segment.GetBinlogs())+len(segment.GetStatslogs())+len(segment.GetDeltalogs()) == 0 {
		return input
	}
	stats := segment.GetStats()
	if input.GetStorageVersion() == storage.StorageV3 && !segment.GetIsImporting() &&
		segment.GetLastExternalRefreshJobId() == 0 && !typeutil.IsExternalCollection(schema) &&
		stats.GetInsertBinlogCount() > 0 && len(stats.GetLoadResource().GetColumnGroups()) > 0 &&
		(len(segment.GetDeltalogs()) == 0 || stats.GetDeltaBinlogCount() > 0) &&
		storagev2.HasCommittedManifestPath(input.GetManifest()) {
		return input
	}
	input.FieldBinlogs = segment.GetBinlogs()
	input.Field2StatslogPaths = segment.GetStatslogs()
	input.Deltalogs = segment.GetDeltalogs()
	return input
}

func UpdateCompactionSegmentSizeMetrics(segments []*datapb.CompactionSegment) {
	var totalSize int64
	for _, seg := range segments {
		totalSize += getCompactedSegmentSize(seg)
	}
	// observe size in bytes
	metrics.DataCoordCompactedSegmentSize.WithLabelValues().Observe(float64(totalSize))
}

func getCompactedSegmentSize(s *datapb.CompactionSegment) int64 {
	if s.GetStorageVersion() == storage.StorageV3 && s.GetManifest() != "" && len(s.GetInsertLogs()) == 0 && s.GetStats().GetInsertBinlogCount() > 0 {
		stats := s.GetStats()
		return stats.GetInsertBinlogSize() + stats.GetStatsBinlogSize() + stats.GetDeltaBinlogSize()
	}
	var segmentSize int64
	if s != nil {
		for _, binlogs := range s.GetInsertLogs() {
			for _, l := range binlogs.GetBinlogs() {
				segmentSize += l.GetMemorySize()
			}
		}

		for _, deltaLogs := range s.GetDeltalogs() {
			for _, l := range deltaLogs.GetBinlogs() {
				segmentSize += l.GetMemorySize()
			}
		}

		for _, statsLogs := range s.GetField2StatslogPaths() {
			for _, l := range statsLogs.GetBinlogs() {
				segmentSize += l.GetMemorySize()
			}
		}
	}

	return segmentSize
}

func CalculateStatsTaskSlot(segmentSize int64) int64 {
	defaultSlots := Params.DataCoordCfg.StatsTaskSlotUsage.GetAsInt64()
	if segmentSize > 512*1024*1024 {
		taskSlot := max(segmentSize/512/1024/1024, 1) * defaultSlots
		return max(taskSlot, 1)
	} else if segmentSize > 100*1024*1024 {
		return max(defaultSlots/2, 1)
	} else if segmentSize > 10*1024*1024 {
		return max(defaultSlots/4, 1)
	}
	return max(defaultSlots/8, 1)
}
