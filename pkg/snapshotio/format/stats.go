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

package format

import (
	"math"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// HasNonEmptySegmentStats reports whether stats carries any non-zero counter,
// timestamp bound, map entry, format, or load-resource metadata.
func HasNonEmptySegmentStats(stats *datapb.Statistics) bool {
	if stats == nil {
		return false
	}
	return stats.GetInsertBinlogSize() > 0 ||
		stats.GetStatsBinlogSize() > 0 ||
		stats.GetDeltaBinlogSize() > 0 ||
		stats.GetDeleteNumRows() > 0 ||
		stats.GetUpdateNumRows() > 0 ||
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

// HasDeltaSegmentStats reports whether stats carries any non-zero delta counter.
func HasDeltaSegmentStats(stats *datapb.Statistics) bool {
	return stats.GetDeltaBinlogSize() > 0 || stats.GetDeleteNumRows() > 0 || stats.GetUpdateNumRows() > 0 || stats.GetDeltaBinlogCount() > 0
}

// CapSegmentStatsSize bounds value so value + max(0, otherA) + max(0, otherB)
// never overflows int64 in GetSegmentSize.
func CapSegmentStatsSize(otherA, otherB, value int64) int64 {
	if value <= 0 {
		return 0
	}
	limit := int64(math.MaxInt64)
	if otherA > 0 {
		limit -= otherA
	}
	if otherB > 0 {
		if otherB >= limit {
			return 0
		}
		limit -= otherB
	}
	if value > limit {
		return limit
	}
	return value
}

// CapInsertBinlogSize bounds an insert size so InsertBinlogSize +
// StatsBinlogSize + DeltaBinlogSize never overflows int64 in GetSegmentSize.
func CapInsertBinlogSize(stats *datapb.Statistics, insertSize int64) int64 {
	if stats == nil {
		return CapSegmentStatsSize(0, 0, insertSize)
	}
	return CapSegmentStatsSize(stats.GetStatsBinlogSize(), stats.GetDeltaBinlogSize(), insertSize)
}
