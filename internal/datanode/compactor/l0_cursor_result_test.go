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
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestL0ProcessReturnsCheckedNoMatchTargets(t *testing.T) {
	task := &LevelZeroCompactionTask{BinlogIO: io.NewBinlogIO(nil), compactionParams: compaction.GenParams(), plan: &datapb.CompactionPlan{SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{{CollectionID: 100}}, Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64}}}}}
	deletes := mockey.Mock(compaction.ComposeDeleteDataFromSegments).Return(storage.NewDeleteData([]storage.PrimaryKey{storage.NewInt64PrimaryKey(1)}, []uint64{100}), nil).Build()
	defer deletes.UnPatch()
	batch := mockey.Mock(getMaxBatchSize).To(func(targets []l0Target, _ map[int64]l0ScopeBudget, _, _ uint64) int { return min(2, len(targets)) }).Build()
	defer batch.UnPatch()
	bloom := mockey.Mock((*LevelZeroCompactionTask).loadBF).To(func(_ *LevelZeroCompactionTask, _ context.Context, targets []l0Target) (map[int64]*pkoracle.BloomFilterSet, error) {
		out := make(map[int64]*pkoracle.BloomFilterSet)
		for _, target := range targets {
			out[target.GetSegmentID()] = pkoracle.NewBloomFilterSet()
		}
		return out, nil
	}).Build()
	defer bloom.UnPatch()
	write := mockey.Mock((*LevelZeroCompactionTask).distributeDeletes).To(func(_ *LevelZeroCompactionTask, _ context.Context, _ *storage.DeleteData, targets map[int64]*pkoracle.BloomFilterSet, out map[int64]*l0Output, _ schemapb.DataType) error {
		if _, exists := targets[20]; exists {
			out[20].addLog(&datapb.Binlog{LogID: 30, EntriesNum: 1})
		}
		return nil
	}).Build()
	defer write.UnPatch()
	results, err := task.process(t.Context(), []*datapb.CompactionSegmentBinlogs{{SegmentID: 20}, {SegmentID: 21}, {SegmentID: 22}}, []*datapb.CompactionSegmentBinlogs{{Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "input"}}}}}})
	require.NoError(t, err)
	byID := make(map[int64]*datapb.CompactionSegment)
	for _, result := range results {
		byID[result.GetSegmentID()] = result
	}
	require.Len(t, byID, 3)
	require.Equal(t, 1, deletes.Times())
	require.NotEmpty(t, byID[20].GetDeltalogs())
	require.Empty(t, byID[21].GetDeltalogs())
	require.Empty(t, byID[22].GetDeltalogs())
	write.UnPatch()
	failure := merr.WrapErrServiceUnavailableMsg("injected delta write failure")
	failed := mockey.Mock((*LevelZeroCompactionTask).distributeDeletes).Return(failure).Build()
	defer failed.UnPatch()
	results, err = task.process(t.Context(), []*datapb.CompactionSegmentBinlogs{{SegmentID: 20}}, []*datapb.CompactionSegmentBinlogs{{Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "input"}}}}}})
	require.ErrorIs(t, err, failure)
	require.Empty(t, results, "failure must not certify no-match targets")
}
