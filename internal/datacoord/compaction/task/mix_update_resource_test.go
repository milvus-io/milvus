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
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestMixTaskUpdateLookupMemory(t *testing.T) {
	paramtable.Init()
	useSortedPKPolicy(t)
	for _, sorted := range []bool{false, true} {
		mt := NewDefaultMockCompactionMeta(t)
		for i, id := range []int64{10, 11} {
			mt.EXPECT().GetHealthySegment(mock.Anything, id).Return(&meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID: id, StorageVersion: 3, IsSorted: sorted, ManifestPath: "manifest",
				Stats: &datapb.Statistics{InsertBinlogSize: 128 * mib, UpdateNumRows: int64(i+1) << 20, DeltaBinlogSize: 8 * mib},
			}}).Once()
		}
		task := NewMixCompactionTask(&datapb.CompactionTask{
			Type:          datapb.CompactionType_MixCompaction,
			InputSegments: []int64{10, 11},
			Schema:        taskresource.FixtureSchema(),
			MaxSize:       128 * mib,
		}, nil, mt, nil, index.NewTestVersionManager())
		// One streaming output plus the larger input for MergeSplit, both inputs for MergeSort.
		want := int64(128+2*384+8) * mib
		if sorted {
			want += (384 + 8) * mib
		}
		require.Equal(t, want, task.GetTaskResource().Memory, "mergeSort=%v", sorted)
	}
}

func TestSortTaskUpdateLookupMemory(t *testing.T) {
	paramtable.Init()
	measure := func(n int64) int64 {
		mt := NewDefaultMockCompactionMeta(t)
		mt.EXPECT().GetHealthySegment(mock.Anything, int64(10)).Return(&meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{ID: 10, NumOfRows: 2 << 20, Stats: &datapb.Statistics{InsertBinlogSize: 3 * gib, DeltaBinlogSize: 8 * mib, UpdateNumRows: n}},
		}).Once()
		task := NewMixCompactionTask(&datapb.CompactionTask{Type: datapb.CompactionType_SortCompaction, InputSegments: []int64{10}}, nil, mt, nil, index.NewTestVersionManager())
		return task.GetTaskResource().Memory
	}
	require.Equal(t, 384*mib, measure(1<<20)-measure(0))
}
