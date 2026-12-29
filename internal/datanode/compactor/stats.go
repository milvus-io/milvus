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

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// buildCompactionOutputStats produces the Statistics that ships on a
// CompactionSegment. The receiver (DataCoord) copies this verbatim onto
// SegmentInfo.Stats — it does NOT recompute — so this is the authoritative
// place to populate aggregate metrics for compaction outputs.
//
// statsBlobSize is the cumulative bloom-filter + BM25 blob memory size the
// writer observed while emitting stats. Both V2 and V3 writers track it on
// BinlogRecordWriter.GetStatsBlobSize: V2's value is the sum of
// statslog/bm25 FieldBinlog MemorySize fields; V3's value is the sum of
// raw blob lengths committed into the manifest. Passing it through this
// helper avoids the trap of trying to recompute from FieldBinlog arrays —
// V3 writers deliberately leave the statslog and bm25 FieldBinlogs nil
// because stats are embedded in the manifest, so an array-based recompute
// would silently report zero.
//
// deltalogs is normally nil for insert-side compactors (mix / sort /
// bump-schema produce fresh segments without deltas) and non-nil only for
// L0 compaction outputs, which carry only deltas and no inserts.
func buildCompactionOutputStats(insertLogs, deltalogs []*datapb.FieldBinlog, statsBlobSize int64) *datapb.Statistics {
	s := storage.BuildStatsFromFieldBinlogs(insertLogs, nil, nil, deltalogs)
	s.StatsBinlogSize = statsBlobSize
	return s
}

// buildMaterializationStatsDelta produces the Statistics INCREMENT that ships
// on an in-place schema-bump materialization result. DataCoord adds it onto
// the segment's existing SegmentInfo.Stats rather than replacing it — see the
// contract on CompactionSegment.stats in data_coord.proto.
//
// Materialization appends function-output columns to an existing segment: it
// writes no rows, no deletes and no new timestamps, so only the additive
// fields are populated. Everything else is deliberately left zero, which is
// what tells the receiver to leave those aggregates alone.
//
// memorySizes and nullCounts are keyed by physical field ID. Survivor groups
// can contain multiple fields, so only the byte total is aggregated by group.
// A group with no recorded memory size still counts as one binlog and still
// gets a null_counts entry: the field is physically present in the segment,
// and the presence contract in storage.BuildStatsFromFieldBinlogs requires an
// entry for every such field, zero included.
//
// validElementCounts carries the valid element counts of the VectorArray
// output fields; an output without an entry (not a VectorArray, or not
// countable) gets none.
func buildMaterializationStatsDelta(
	columnGroups []storagecommon.ColumnGroup,
	memorySizes map[int64]int,
	nullCounts map[int64]int64,
	validElementCounts map[int64]int64,
	statsBlobSize int64,
) *datapb.Statistics {
	s := &datapb.Statistics{
		StatsBinlogSize: statsBlobSize,
		NullCounts:      make(map[int64]int64, len(columnGroups)),
	}
	for _, group := range columnGroups {
		if s.LoadResource == nil {
			s.LoadResource = &datapb.LoadResourceStatistics{}
		}
		size := materializedGroupSize(group, memorySizes)
		s.LoadResource.ColumnGroups = append(s.LoadResource.ColumnGroups, &datapb.ColumnGroupStatistics{
			GroupId: group.GroupID, FieldIds: slices.Clone(group.Fields), MemorySize: size,
		})
		if group.Format != "" && !slices.Contains(s.Formats, group.Format) {
			s.Formats = append(s.Formats, group.Format)
		}
		s.InsertBinlogSize += size
		s.InsertBinlogCount++
		for _, id := range group.Fields {
			s.NullCounts[id] = nullCounts[id]
			if n, ok := validElementCounts[id]; ok {
				if s.ValidElementCounts == nil {
					s.ValidElementCounts = make(map[int64]int64)
				}
				s.ValidElementCounts[id] = n
			}
		}
	}
	slices.Sort(s.Formats)
	return s
}

func materializedGroupSize(group storagecommon.ColumnGroup, sizes map[int64]int) int64 {
	var size int64
	for _, id := range group.Fields {
		size += int64(sizes[id])
	}
	return size
}
