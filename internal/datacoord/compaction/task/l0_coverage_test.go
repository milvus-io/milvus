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

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestCoveredL0KeepsSharedFiles(t *testing.T) {
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	addL0SaveMetaFixture(t, m, []int64{91},
		&datapb.SegmentInfo{ID: 10, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, TransformStartAfterTimetick: 100},
		&datapb.SegmentInfo{ID: 11, State: commonpb.SegmentState_Dropped, Level: datapb.SegmentLevel_L1, TransformStartAfterTimetick: 100})
	job := &datapb.CompactionTask{Type: datapb.CompactionType_Level0DeleteCompaction, InputSegments: []int64{91}, Coverage: &datapb.CompactionCoverage{Starts: map[int64]uint64{10: 100, 11: 100}, Through: 200, L0Ids: []int64{91}}}
	task := NewL0CompactionTask(job, nil, m, nil)
	require.NoError(t, task.SaveSegmentMeta(nil))
	require.Error(t, task.SaveSegmentMeta([]*datapb.CompactionSegment{{SegmentID: 12}}))
	for range 2 {
		require.NoError(t, task.SaveSegmentMeta([]*datapb.CompactionSegment{{SegmentID: 10}, {SegmentID: 11}}))
		require.EqualValues(t, 200, m.GetSegment(t.Context(), 10).GetTransformStartAfterTimetick())
		require.EqualValues(t, 100, m.GetSegment(t.Context(), 11).GetTransformStartAfterTimetick())
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 91).GetState())
	}
}
