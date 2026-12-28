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

package storage

import (
	"maps"
	"path"
	"slices"
	"strconv"

	"github.com/milvus-io/milvus/internal/json"
)

type SegmentStats struct {
	FieldStats []FieldStats `json:"fieldStats"`
	NumRows    int
}

func NewSegmentStats(fieldStats []FieldStats, rows int) *SegmentStats {
	return &SegmentStats{
		FieldStats: fieldStats,
		NumRows:    rows,
	}
}

type PartitionStatsSnapshot struct {
	SegmentStats map[UniqueID]SegmentStats `json:"segmentStats"`
	Version      int64
}

func NewPartitionStatsSnapshot() *PartitionStatsSnapshot {
	return &PartitionStatsSnapshot{
		SegmentStats: make(map[UniqueID]SegmentStats, 0),
	}
}

func (ps *PartitionStatsSnapshot) GetVersion() int64 {
	if ps == nil {
		return 0
	}
	return ps.Version
}

func (ps *PartitionStatsSnapshot) SetVersion(v int64) {
	ps.Version = v
}

func (ps *PartitionStatsSnapshot) UpdateSegmentStats(segmentID UniqueID, segmentStats SegmentStats) {
	ps.SegmentStats[segmentID] = segmentStats
}

func DeserializePartitionsStatsSnapshot(data []byte) (*PartitionStatsSnapshot, error) {
	var messageMap map[string]*json.RawMessage
	err := json.Unmarshal(data, &messageMap)
	if err != nil {
		return nil, err
	}

	partitionStats := &PartitionStatsSnapshot{
		SegmentStats: make(map[UniqueID]SegmentStats),
	}
	err = json.Unmarshal(*messageMap["segmentStats"], &partitionStats.SegmentStats)
	if err != nil {
		return nil, err
	}
	return partitionStats, nil
}

func SerializePartitionStatsSnapshot(partStats *PartitionStatsSnapshot) ([]byte, error) {
	// Missing entries keep their segments eligible for scanning. Do not
	// manufacture numeric bounds for NaN, infinity or an all-null bucket.
	// Copy the map only on the exceptional path, preserving the producer's
	// exact in-memory statistics.
	if partStats == nil {
		return json.Marshal(partStats)
	}
	snapshot := partStats
	for id, segment := range partStats.SegmentStats {
		// A row count is meaningful even when there are no field bounds.
		// Omit only a zero-value placeholder left by a legacy remap.
		safe := segment.NumRows != 0 || segment.FieldStats != nil
		for i := range segment.FieldStats {
			if !segment.FieldStats[i].hasJSONSafeBounds() {
				safe = false
				break
			}
		}
		if safe {
			continue
		}
		if snapshot == partStats {
			copied := *partStats
			copied.SegmentStats = maps.Clone(partStats.SegmentStats)
			snapshot = &copied
		}
		// Preserve unrelated fields in multi-field snapshots. DeleteFunc
		// mutates the slice, so work on a private copy only on this path.
		if len(segment.FieldStats) > 1 {
			segment.FieldStats = slices.DeleteFunc(slices.Clone(segment.FieldStats), func(field FieldStats) bool {
				return !field.hasJSONSafeBounds()
			})
			if len(segment.FieldStats) > 0 {
				snapshot.SegmentStats[id] = segment
				continue
			}
		}
		delete(snapshot.SegmentStats, id)
	}
	return json.Marshal(snapshot)
}

func FindPartitionStatsMaxVersion(filePaths []string) (int64, string) {
	maxVersion := int64(-1)
	maxVersionFilePath := ""
	for _, filePath := range filePaths {
		versionStr := path.Base(filePath)
		version, err := strconv.ParseInt(versionStr, 10, 64)
		if err != nil {
			continue
		}
		if version > maxVersion {
			maxVersion = version
			maxVersionFilePath = filePath
		}
	}
	return maxVersion, maxVersionFilePath
}
