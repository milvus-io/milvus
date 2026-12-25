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
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (s *LevelZeroCompactionTaskSuite) TestProcessReturnsCheckedNoMatchTargets() {
	t := s.T()
	filters := make(map[int64]*pkoracle.BloomFilterSet)
	for id, pk := range map[int64]int64{20: 1, 21: 4, 22: 5} {
		bf := pkoracle.NewBloomFilterSetWithBatchSize(100)
		require.NoError(t, bf.UpdatePKRange(&storage.Int64FieldData{Data: []int64{pk}}))
		filters[id] = bf
	}
	bloom := mockey.Mock((*LevelZeroCompactionTask).loadBF).Return(filters, nil).Build()
	defer bloom.UnPatch()
	// The suite's DELETE log contains keys 1, 2 and 3.
	inputs := []*datapb.CompactionSegmentBinlogs{{
		PartitionID: common.AllPartitionsID,
		Deltalogs:   []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "delta"}}}},
	}}
	targets := []*datapb.CompactionSegmentBinlogs{{SegmentID: 20}, {SegmentID: 21}, {SegmentID: 22}}
	results, err := s.task.process(t.Context(), 0, targets, inputs)
	require.NoError(t, err)
	byID := make(map[int64]*datapb.CompactionSegment)
	for _, result := range results {
		byID[result.GetSegmentID()] = result
	}
	require.Len(t, byID, 3)
	require.NotEmpty(t, byID[20].GetDeltalogs())
	require.Empty(t, byID[21].GetDeltalogs())
	require.Empty(t, byID[22].GetDeltalogs())
	failure := merr.WrapErrServiceUnavailableMsg("injected delta write failure")
	failed := mockey.Mock((*LevelZeroCompactionTask).splitAndWrite).Return(nil, failure).Build()
	defer failed.UnPatch()
	results, err = s.task.process(t.Context(), 0, targets, inputs)
	require.ErrorIs(t, err, failure)
	require.Empty(t, results, "failure must not certify no-match targets")
}
