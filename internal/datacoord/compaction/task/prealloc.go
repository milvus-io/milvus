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
	binlogNum := countInputBinlogs(segmentInfos)
	minIDsFromSchema := minOutputIDsFromSchema(schema)
	if binlogNum < minIDsFromSchema {
		binlogNum = minIDsFromSchema
	}
	n := binlogNum * int64(paramtable.Get().DataCoordCfg.CompactionPreAllocateIDExpansionFactor.GetAsInt())
	begin, end, err := allocator.AllocN(n)
	return &datapb.IDRange{Begin: begin, End: end}, err
}

// countInputBinlogs sums the number of binlog / stats files across the input
// segments. This is the measured file count of the compaction input.
func countInputBinlogs(segmentInfos []*meta.SegmentInfo) int64 {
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
	return binlogNum
}

// minOutputIDsFromSchema returns the minimum number of log IDs a compaction
// output always needs: PK stats (1) plus one per BM25 function. For V3 manifest
// segments binlog metadata may be empty, but stats output still requires IDs,
// so this floor is derived from the schema directly.
func minOutputIDsFromSchema(schema *schemapb.CollectionSchema) int64 {
	minIDs := int64(1) // 1 for PK stats
	if schema != nil {
		for _, fn := range schema.GetFunctions() {
			if fn.GetType() == schemapb.FunctionType_BM25 {
				minIDs++
			}
		}
	}
	return minIDs
}

// clusteringLogIDCushion multiplies the clustering log-ID estimate to absorb
// variance between the measured input binlogs-per-segment and the actual
// output (clustering re-partitions by key, so output file counts vary). Under-
// estimation only costs a retry (worker log-ID exhaustion is a retriable
// error), so a small cushion is sufficient.
const clusteringLogIDCushion = int64(2)

// PreAllocateClusteringBinlogIDs pre-allocates binlog/stats log IDs for a
// clustering compaction. Unlike the shared PreAllocateBinlogIDs (which scales
// the input binlog count by the global preAllocateIDExpansionFactor), this
// scales the MEASURED input binlog count by the ratio of estimated OUTPUT
// segments to input segments, times a small fixed cushion:
//
//	n = inputBinlogNum * (estOutputSegments / inputSegments) * cushion
//
// Rationale: binlogs-per-segment is roughly stable across input and output
// (same schema / storage format / segment size), so the output file count is
// well approximated by scaling the measured input file count by how the segment
// count changes. This keeps n bounded by the OUTPUT segment count rather than
// by the (unbounded) input file count, which is what caused the previous
// input-binlogs x 10000 formula to overflow the allocator's uint32 batch cap on
// large datasets. It deliberately does NOT use preAllocateIDExpansionFactor.
//
// n is floored at the schema minimum and hard-capped at the allocator's single-
// batch maximum. Exceeding that cap returns a non-retryable parameter error so
// the task fails loudly instead of retrying an unsatisfiable allocation forever.
func PreAllocateClusteringBinlogIDs(
	allocator allocator.Allocator,
	segmentInfos []*meta.SegmentInfo,
	schema *schemapb.CollectionSchema,
	totalRows int64,
	preferSegmentRows int64,
) (*datapb.IDRange, error) {
	inputBinlogNum := countInputBinlogs(segmentInfos)
	minIDs := minOutputIDsFromSchema(schema)

	inputSegments := int64(len(segmentInfos))
	estOutputSegments := estimateClusteringOutputSegments(totalRows, preferSegmentRows)

	// n = inputBinlogNum * estOutputSegments / inputSegments * cushion,
	// computed in float to avoid intermediate int64 overflow on very large inputs.
	var n int64
	if inputBinlogNum <= 0 || inputSegments <= 0 {
		// No measurable input files (e.g. V3 manifest segments with empty
		// binlog arrays). Fall back to the schema floor scaled by the output
		// segment estimate so every output segment still gets its stats IDs.
		n = minIDs * estOutputSegments
	} else {
		ratio := float64(estOutputSegments) / float64(inputSegments)
		n = int64(math.Ceil(float64(inputBinlogNum) * ratio * float64(clusteringLogIDCushion)))
	}

	if n < minIDs {
		n = minIDs
	}
	if n > math.MaxUint32 {
		// Non-retryable: ErrParameterInvalid is in the InputError family, so the
		// clustering task fails permanently instead of looping. AllocN enforces
		// the same uint32 batch cap.
		return nil, merr.WrapErrParameterInvalidMsg(
			"clustering compaction too large to allocate log IDs in a single batch: "+
				"estimated %d (inputBinlogs=%d, inputSegments=%d, estOutputSegments=%d), max %d",
			n, inputBinlogNum, inputSegments, estOutputSegments, uint64(math.MaxUint32),
		)
	}

	begin, end, err := allocator.AllocN(n)
	return &datapb.IDRange{Begin: begin, End: end}, err
}

// estimateClusteringOutputSegments estimates how many segments a clustering
// compaction will produce: ceil(totalRows / preferSegmentRows), floored at 1.
func estimateClusteringOutputSegments(totalRows, preferSegmentRows int64) int64 {
	if totalRows <= 0 || preferSegmentRows <= 0 {
		return 1
	}
	est := (totalRows + preferSegmentRows - 1) / preferSegmentRows
	if est < 1 {
		est = 1
	}
	return est
}
