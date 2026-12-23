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
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestRewriteReservations(t *testing.T) {
	m := &CompactionTaskMeta{}
	v := &viewpb.DataViewOfCollection{CollectionId: 7}
	for id, start := range map[int64]uint64{1: 100, 2: 150} {
		m.indexReservation(&datapb.CompactionTask{PlanID: id, CollectionID: 7, Channel: "c", Type: datapb.CompactionType_MixCompaction, InputSegments: []int64{id}, Coverage: &datapb.CompactionCoverage{Starts: map[int64]uint64{id: start}, L0Ids: []int64{3}}})
	}
	for _, want := range []uint64{100, 150, 0} {
		b, err := m.RewriteBounds(context.Background(), v)
		require.NoError(t, err)
		require.Equal(t, want, b["c"])
		require.Equal(t, want > 0, m.PinsL0(3))
		if want == 0 {
			break
		}
		id := int64(1)
		if want == 150 {
			id = 2
		}
		job := m.reservations[id]
		job.State = datapb.CompactionTaskState_failed
		m.indexReservation(job)
		require.True(t, m.PinsL0(3))
		job.State = datapb.CompactionTaskState_cleaned
		m.indexReservation(job)
	}
}

func TestCoverageResultHandshake(t *testing.T) {
	job := &datapb.CompactionTask{PlanID: 1}
	r := &datapb.CompactionPlanResult{PlanID: 1}
	require.NoError(t, checkCoverageResult(job, r))
	job.Coverage = &datapb.CompactionCoverage{Token: []byte{1}}
	require.Error(t, checkCoverageResult(job, r))
	r.CoverageToken = []byte{1}
	require.NoError(t, checkCoverageResult(job, r))
	r.PlanID++
	require.Error(t, checkCoverageResult(job, r))
}
