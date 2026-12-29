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

package compactor

import (
	"slices"

	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/shallowcopy"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// A 3.0.0 coordinator still persists per-group KVs and rejects log ID zero.
// Reserve the IDs once from the same range as the writer's stats files. A
// rollback can change the poller after this task has already completed.
func assignManifestLogIDs(version int64, groups []*datapb.FieldBinlog, alloc allocator.Interface) error {
	if version != storage.StorageV3 || len(groups) == 0 {
		return nil
	}
	start, _, err := alloc.Alloc(uint32(len(groups)))
	if err != nil {
		return merr.Wrap(err, "reserve legacy manifest log IDs")
	}
	if start <= 0 {
		return merr.WrapErrServiceInternalMsg("invalid preallocated manifest log ID %d", start)
	}
	for i, group := range groups {
		if len(group.GetBinlogs()) != 1 || group.GetBinlogs()[0] == nil {
			return merr.WrapErrServiceInternalMsg("expected one writer summary for manifest group %d", group.GetFieldID())
		}
		// Older writers supplied a placeholder path. A legacy coordinator
		// would parse its basename and overwrite the allocated ID.
		group.Binlogs[0].LogPath = ""
		group.Binlogs[0].LogID = start + int64(i)
	}
	return nil
}

// The manifest writer reports one measurement per column group. Keep the
// per-group details needed by old pollers, without retaining the protobufs
// or their copies of the field counters already present in Statistics.
type legacyManifestGroup struct {
	fieldID, logID, logSize, memorySize int64
	format                              string
	fields                              []int64
}

type legacyManifestOutput struct {
	index           int
	groups          []legacyManifestGroup
	emptyStatsEntry bool
}

// Only ordinary replacements and additive schema changes using ManifestDelta
// have complete statistics. Metadata-only changes and old plans that require
// a fully committed additive manifest keep their original response.
func canOmitManifestBinlogs(kind datapb.CompactionType, seg *datapb.CompactionSegment) bool {
	switch kind {
	case datapb.CompactionType_MixCompaction, datapb.CompactionType_SortCompaction,
		datapb.CompactionType_ClusteringCompaction, datapb.CompactionType_BumpSchemaVersionCompaction:
	default:
		return false
	}
	if seg.GetStorageVersion() != storage.StorageV3 || seg.GetSplitTargetVchannel() != "" ||
		len(seg.GetDeltalogs()) != 0 || len(seg.GetBm25Logs()) != 0 {
		return false
	}
	// MultiSegmentWriter historically returns a single nil stats entry.
	if stats := seg.GetField2StatslogPaths(); len(stats) > 0 && (len(stats) != 1 || stats[0] != nil) {
		return false
	}
	stats := seg.GetStats()
	groups := stats.GetLoadResource().GetColumnGroups()
	if stats.GetInsertBinlogCount() <= 0 || len(groups) == 0 || len(groups) != len(seg.GetInsertLogs()) {
		return false
	}
	for _, group := range groups {
		if len(group.GetFieldIds()) == 0 {
			return false
		}
	}
	if delta := seg.GetManifestDelta(); delta != nil {
		return kind == datapb.CompactionType_BumpSchemaVersionCompaction && seg.GetManifest() == "" &&
			storagev2.HasCommittedManifestPath(seg.GetBaseManifest()) && len(delta.GetColumnGroups()) == len(groups)
	}
	return seg.GetBaseManifest() == "" && len(seg.GetFieldLogicalSizeUpdateIds()) == 0 &&
		stats.GetTimestampFrom() > 0 && stats.GetTimestampTo() >= stats.GetTimestampFrom() &&
		storagev2.HasCommittedManifestPath(seg.GetManifest())
}

// The executor owns the result until publication. Release the writer
// measurements here, including references held by finished cluster buffers.
func compactManifestOutputs(result *datapb.CompactionPlanResult) []legacyManifestOutput {
	if result.GetState() != datapb.CompactionTaskState_completed {
		return nil
	}
	var legacy []legacyManifestOutput
	for i, seg := range result.GetSegments() {
		if !canOmitManifestBinlogs(result.GetType(), seg) {
			continue
		}
		groups := make([]legacyManifestGroup, 0, len(seg.GetInsertLogs()))
		for _, group := range seg.GetInsertLogs() {
			if len(group.GetBinlogs()) != 1 || group.GetBinlogs()[0].GetLogID() <= 0 {
				break
			}
			log := group.GetBinlogs()[0]
			groups = append(groups, legacyManifestGroup{
				fieldID: group.GetFieldID(), fields: group.GetChildFields(), format: group.GetFormat(),
				logID: log.GetLogID(), logSize: log.GetLogSize(), memorySize: log.GetMemorySize(),
			})
		}
		if len(groups) != len(seg.GetInsertLogs()) {
			continue
		}
		legacy = append(legacy, legacyManifestOutput{index: i, groups: groups, emptyStatsEntry: len(seg.GetField2StatslogPaths()) != 0})
		seg.InsertLogs, seg.Field2StatslogPaths = nil, nil
	}
	return legacy
}

func (task *taskState) resultForPoll(omitManifestBinlogs bool) *datapb.CompactionPlanResult {
	if omitManifestBinlogs || len(task.legacy) == 0 {
		return task.result
	}
	out := shallowcopy.Message(task.result)
	out.Segments = slices.Clone(task.result.Segments)
	for _, legacy := range task.legacy {
		seg := shallowcopy.Message(out.Segments[legacy.index])
		out.Segments[legacy.index] = seg
		if legacy.emptyStatsEntry {
			seg.Field2StatslogPaths = []*datapb.FieldBinlog{nil}
		}
		stats := seg.GetStats()
		seg.InsertLogs = make([]*datapb.FieldBinlog, 0, len(legacy.groups))
		for _, group := range legacy.groups {
			log := &datapb.Binlog{
				LogID: group.logID, LogSize: group.logSize, MemorySize: group.memorySize,
				EntriesNum: seg.GetNumOfRows(), TimestampFrom: stats.GetTimestampFrom(), TimestampTo: stats.GetTimestampTo(),
			}
			if seg.GetManifestDelta() == nil {
				log.FieldNullCounts = groupCounters(group.fields, stats.GetNullCounts())
				log.FieldValidElementCounts = groupCounters(group.fields, stats.GetValidElementCounts())
			}
			seg.InsertLogs = append(seg.InsertLogs, &datapb.FieldBinlog{
				FieldID: group.fieldID, ChildFields: group.fields, Format: group.format, Binlogs: []*datapb.Binlog{log},
			})
		}
	}
	return out
}

func groupCounters(fields []int64, counts map[int64]int64) map[int64]int64 {
	var result map[int64]int64
	for _, id := range fields {
		if n, ok := counts[id]; ok {
			if result == nil {
				result = make(map[int64]int64)
			}
			result[id] = n
		}
	}
	return result
}
