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

package compaction

import (
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// CanMergeSort reports whether this plan is eligible for storage.MergeSort,
// which merges without sorting and so requires every input to already be
// ordered by the plan's merge key. A plan that is not eligible falls back to
// mergeSplit, which does not assume ordering.
//
// Strategy dispatch: only data_sorted inputs (physically PK-ordered) are
// eligible. pk_indexed inputs carry a segment-local PK lookup index instead of
// a physical reorder — they are insert-order (heap) and can never merge-sort;
// the sorted-flag check below already rejects them (a pk_indexed segment has
// IsSorted=false). A coexisting segment (DataSorted && PKIndexed) is
// physically ordered. DataCoord disables UseMergeSort on lookup-enabled mix
// plans so even an all-sorted input group can switch to unsorted outputs.
func CanMergeSort(plan *datapb.CompactionPlan, params Params) bool {
	if !params.UseMergeSort {
		return false
	}
	for _, segment := range plan.GetSegmentBinlogs() {
		if !segment.GetIsSorted() {
			return false
		}
	}
	// Each reader holds a live record, so memory grows with the reader count. A
	// single segment is allowed: merge sort keeps the output flagged sorted,
	// whereas mergeSplit emits it unsorted for a lookup build or a later sort.
	return len(plan.GetSegmentBinlogs()) <= params.MaxSegmentMergeSort
}
