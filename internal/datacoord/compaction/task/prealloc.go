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
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// PreAllocateBinlogIDs pre-allocates binlog IDs based on the total number of binlogs from
// the segments for compaction, multiplied by an expansion factor.
// The schema is used to calculate a minimum ID count for V3 manifest segments where
// binlog metadata may be empty but stats output still requires IDs.
func PreAllocateBinlogIDs(allocator allocator.Allocator, segmentInfos []*meta.SegmentInfo, schema *schemapb.CollectionSchema) (*datapb.IDRange, error) {
	binlogNum := int64(0)
	for _, s := range segmentInfos {
		// Insert / delta counts come from Statistics. Stats and BM25
		// stats arrays are still iterated because Statistics doesn't
		// carry a per-segment stat-file count today (V3 leaves these
		// arrays empty regardless; V2 sees the cumulative arrays here).
		stats := s.EnsureStats()
		binlogNum += stats.GetInsertBinlogCount() + stats.GetDeltaBinlogCount()
		for _, l := range s.GetStatslogs() {
			binlogNum += int64(len(l.GetBinlogs()))
		}
		for _, l := range s.GetBm25Statslogs() {
			binlogNum += int64(len(l.GetBinlogs()))
		}
	}
	// Compaction output always needs IDs for PK stats (1) and BM25 stats (per BM25 function).
	// For V3 manifest segments, binlog metadata may be empty since data is managed by manifest,
	// but stats output still requires IDs. Calculate the minimum from schema directly.
	minIDsFromSchema := int64(1) // 1 for PK stats
	if schema != nil {
		for _, fn := range schema.GetFunctions() {
			if fn.GetType() == schemapb.FunctionType_BM25 {
				minIDsFromSchema++
			}
		}
	}
	if binlogNum < minIDsFromSchema {
		binlogNum = minIDsFromSchema
	}
	n := binlogNum * int64(paramtable.Get().DataCoordCfg.CompactionPreAllocateIDExpansionFactor.GetAsInt())
	begin, end, err := allocator.AllocN(n)
	return &datapb.IDRange{Begin: begin, End: end}, err
}

// PreAllocateL0BinlogIDs bounds streaming fan-out by one output per input
// physical row per target. UPDATE EntriesNum counts shared-assignment records,
// not affected PKs. Empty legacy metadata retains at least one ID per file.
func PreAllocateL0BinlogIDs(alloc allocator.Allocator, sources []*meta.SegmentInfo, targets int) (*datapb.IDRange, error) {
	var rows int64
	for _, source := range sources {
		var sourceRows int64
		for _, field := range source.GetDeltalogs() {
			for _, binlog := range field.GetBinlogs() {
				n := max(int64(1), binlog.GetEntriesNum())
				if n > math.MaxUint32-sourceRows {
					return nil, merr.WrapErrServiceInternalMsg("L0 output ID reservation exceeds allocator capacity")
				}
				sourceRows += n
			}
		}
		// Reopened V3 L0 segments carry their counts in Stats, not FieldBinlogs.
		if len(source.GetDeltalogs()) == 0 {
			stats := source.EnsureStats()
			sourceRows = max(sourceRows, stats.GetDeleteNumRows())
			if stats.GetUpdateNumRows() > math.MaxUint32-sourceRows {
				return nil, merr.WrapErrServiceInternalMsg("L0 output ID reservation exceeds allocator capacity")
			}
			sourceRows += stats.GetUpdateNumRows()
		}
		if sourceRows > math.MaxUint32-rows {
			return nil, merr.WrapErrServiceInternalMsg("L0 output ID reservation exceeds allocator capacity")
		}
		rows += sourceRows
	}
	rows = max(int64(1), rows)
	if targets <= 0 || int64(targets) > math.MaxUint32/rows {
		return nil, merr.WrapErrServiceInternalMsg("invalid L0 output ID reservation for %d targets", targets)
	}
	begin, end, err := alloc.AllocN(rows * int64(targets))
	return &datapb.IDRange{Begin: begin, End: end}, err
}
