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
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestGlobalClusterValidateSourcesAllowsFullRetrainAndRejectsInitialL2(t *testing.T) {
	ctx := t.Context()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)

	field := &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_FloatVector}
	m.Segments.SetSegment(1, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1, CollectionID: 10, PartitionID: 20, InsertChannel: "ch",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, NumOfRows: 10,
	}))
	m.Segments.SetSegment(2, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 2, CollectionID: 10, PartitionID: 20, InsertChannel: "ch",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, NumOfRows: 10,
		ClusterFieldId: 101, ClusterGroupId: 7, ClusterSnapshotVersion: 3,
	}))

	// Initial TrainAndAssign (ExpectedSnapshot == nil) rejects existing L2 inputs.
	_, err = validateGlobalSources(ctx, m, &datapb.CompactionTask{
		PlanID:             50,
		AnalyzeMode:        clusteringpb.AnalyzeMode_TrainAndAssign,
		ClusteringKeyField: field,
		InputSegments:      []int64{1, 2},
	})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// Full retrain (TrainAndAssign with ExpectedSnapshot != nil) admits both L1 and existing L2 inputs.
	ref := &clusteringpb.ClusterSnapshotRef{
		Scope:   &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch", FieldId: 101},
		Version: 3,
		Path:    "files/cluster_snapshot/10/20/ch/101/3",
	}
	repairGroups, err := validateGlobalSources(ctx, m, &datapb.CompactionTask{
		PlanID:             51,
		AnalyzeMode:        clusteringpb.AnalyzeMode_TrainAndAssign,
		ExpectedSnapshot:   ref,
		ClusteringKeyField: field,
		InputSegments:      []int64{1, 2},
	})
	require.NoError(t, err)
	require.Equal(t, []int64{7}, repairGroups)
}
