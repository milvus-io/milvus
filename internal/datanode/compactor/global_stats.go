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

	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Row selection calls Add and Delete serially for each plan, even with concurrent reads.
// Each writer consumes borrowed rows for one field and format, then writes its diff on Close.
type globalStatsWriter interface {
	Add(record storage.Record, row int) error
	Delete(record storage.Record, row int) error
	Close() (*datapb.GlobalStatsDelta, error)
}

type globalStatsField struct {
	id     int64
	writer globalStatsWriter
	target *datapb.GlobalStatsDiffTarget
}

type globalStatsInput struct {
	covered, uncovered []globalStatsField
	err                error
}

type compactionGlobalStats struct {
	fields []globalStatsField
	inputs map[int64]*globalStatsInput
}

func newCompactionGlobalStats(plan *datapb.CompactionPlan, config *indexpb.StorageConfig, upload func(map[string][]byte) error) (*compactionGlobalStats, error) {
	targets := plan.GetGlobalStatsTargets()
	if len(targets) == 0 {
		return nil, nil
	}
	ids := plan.GetPreAllocatedLogIDs()
	count := int64(len(targets))
	if ids.GetBegin() <= 0 || ids.GetEnd() < ids.GetBegin() || ids.GetEnd()-ids.GetBegin() < count {
		return nil, merr.WrapErrServiceInternalMsg("global stats compaction has insufficient preallocated file IDs")
	}
	firstFileID := ids.GetEnd() - count
	stats := &compactionGlobalStats{inputs: make(map[int64]*globalStatsInput)}
	// preCompact has already checked the input segments.
	collectionID := plan.GetSegmentBinlogs()[0].GetCollectionID()
	for i, target := range targets {
		if target.GetFormat() != model.GlobalStatsFormatMap {
			return nil, merr.WrapErrDataIntegrityMsg("unsupported compaction Global stats format %q", target.GetFormat())
		}
		id := target.GetFieldId()
		fileID := firstFileID + int64(i)
		writer := &bm25MapStatsWriter{
			fieldID: id,
			fileID:  fileID,
			path:    storage.GlobalBM25DiffPath(config.GetRootPath(), collectionID, plan.GetChannel(), id, fileID),
			upload:  upload,
		}
		stats.fields = append(stats.fields, globalStatsField{id: id, writer: writer, target: target})
	}
	for _, segment := range plan.GetSegmentBinlogs() {
		input := &globalStatsInput{}
		for _, field := range stats.fields {
			if slices.Contains(field.target.GetLackSegmentIds(), segment.GetSegmentID()) {
				input.uncovered = append(input.uncovered, field)
			} else {
				input.covered = append(input.covered, field)
			}
		}
		stats.inputs[segment.GetSegmentID()] = input
	}
	// Reserve the tail after opening the inputs, before segment writers construct their allocators.
	plan.PreAllocatedLogIDs = &datapb.IDRange{Begin: ids.GetBegin(), End: firstFileID}
	return stats, nil
}

func (s *compactionGlobalStats) bindInput(segmentID int64, storedFields map[int64]struct{}) *globalStatsInput {
	if s == nil {
		return nil
	}
	input := s.inputs[segmentID]
	// A field first materialized by this compaction contributes only its retained rows.
	covered := input.covered[:0]
	for _, field := range input.covered {
		if _, ok := storedFields[field.id]; ok {
			covered = append(covered, field)
		} else {
			input.uncovered = append(input.uncovered, field)
		}
	}
	input.covered = covered
	return input
}

// Covered fields already count surviving rows. Only uncovered fields need backfilling.
func (input *globalStatsInput) Add(record storage.Record, row int) {
	if input == nil || input.err != nil {
		return
	}
	for _, field := range input.uncovered {
		if err := field.writer.Add(record, row); err != nil {
			input.err = err
			return
		}
	}
}

func (input *globalStatsInput) Delete(record storage.Record, row int) {
	if input == nil || input.err != nil {
		return
	}
	for _, field := range input.covered {
		if err := field.writer.Delete(record, row); err != nil {
			input.err = err
			return
		}
	}
}

// Selection predicates can only return bool. Check their errors before closing any writer.
func (s *compactionGlobalStats) finish(result *datapb.CompactionPlanResult) (*datapb.CompactionPlanResult, error) {
	if s == nil {
		return result, nil
	}
	for _, input := range s.inputs {
		if input.err != nil {
			return nil, input.err
		}
	}
	deltas := make([]*datapb.GlobalStatsDelta, 0, len(s.fields))
	for _, field := range s.fields {
		delta, err := field.writer.Close()
		if err != nil {
			return nil, err
		}
		delta.TargetGlobalIds = field.target.GetGlobalIds()
		// A successful writer covers every planned lack, including inputs with no surviving rows.
		delta.MergedInputSegmentIds = field.target.GetLackSegmentIds()
		deltas = append(deltas, delta)
	}
	result.GlobalStats = deltas
	return result, nil
}
