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

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestHashSplitCompactionEmitsRowsAndBytesMetrics(t *testing.T) {
	mockMeta := newTestCompactionMeta(t)
	mockCatalog := mocks.NewGenericCatalog(t)
	taskMeta := NewCompactionTaskMetaOverCatalog(mockCatalog)
	mockCluster := session.NewMockCluster(t)

	taskProto := &datapb.CompactionTask{
		PlanID:        42,
		TriggerID:     7,
		CollectionID:  10,
		PartitionID:   20,
		Channel:       "p0_10v0",
		Type:          datapb.CompactionType_HashSplitCompaction,
		NodeID:        1,
		State:         datapb.CompactionTaskState_executing,
		InputSegments: []int64{100},
	}
	task := NewMixCompactionTask(taskProto, nil, mockMeta, taskMeta, index.NewTestVersionManager())

	result := &datapb.CompactionPlanResult{
		PlanID: 42,
		State:  datapb.CompactionTaskState_completed,
		Segments: []*datapb.CompactionSegment{
			{
				SegmentID: 201,
				NumOfRows: 1200,
				InsertLogs: []*datapb.FieldBinlog{
					{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 4096}}},
				},
			},
			{
				SegmentID: 202,
				NumOfRows: 800,
				InsertLogs: []*datapb.FieldBinlog{
					{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: 2048}}},
				},
			},
		},
	}

	mockMeta.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
	mockMeta.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Once()
	mockMeta.EXPECT().CompleteCompactionMutation(mock.Anything, mock.Anything, mock.Anything).Return(nil, nil).Once()
	mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, mock.Anything, mock.Anything).Return().Maybe()
	mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Maybe()
	mockCluster.EXPECT().QueryCompaction(int64(1), mock.Anything).Return(result, nil).Once()

	nodeID := paramtable.GetStringNodeID()
	rowsBefore := testutil.ToFloat64(metrics.DataCoordShardSplitCompactionRowsTotal.WithLabelValues(nodeID))
	bytesBefore := testutil.ToFloat64(metrics.DataCoordShardSplitCompactionBytesTotal.WithLabelValues(nodeID))

	task.QueryTaskOnWorker(mockCluster)

	require.Equal(t, rowsBefore+2000, testutil.ToFloat64(metrics.DataCoordShardSplitCompactionRowsTotal.WithLabelValues(nodeID)))
	require.Equal(t, bytesBefore+6144, testutil.ToFloat64(metrics.DataCoordShardSplitCompactionBytesTotal.WithLabelValues(nodeID)))
}
