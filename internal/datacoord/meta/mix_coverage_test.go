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

package meta

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestMixCursorUsesFrozenParents(t *testing.T) {
	parents := []*SegmentInfo{{SegmentInfo: &datapb.SegmentInfo{ID: 1, TransformStartAfterTimetick: 250}}, {SegmentInfo: &datapb.SegmentInfo{ID: 2, TransformStartAfterTimetick: 250}}}
	task := &datapb.CompactionTask{PlanID: 9, Coverage: &datapb.CompactionCoverage{Starts: map[int64]uint64{1: 100, 2: 150}, Through: 200, Token: []byte{1}}}
	r := &datapb.CompactionPlanResult{PlanID: 9, CoverageToken: []byte{1}}
	c, err := mixOutputCursor(task, r, parents)
	require.NoError(t, err)
	require.EqualValues(t, 200, c)
	r.CoverageToken = nil
	_, err = mixOutputCursor(task, r, parents)
	require.Error(t, err)
	task.Coverage = nil
	c, err = mixOutputCursor(task, r, parents)
	require.NoError(t, err)
	require.EqualValues(t, 250, c)
}
