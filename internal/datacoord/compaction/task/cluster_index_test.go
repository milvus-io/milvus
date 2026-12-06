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

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestClusterTaskClassificationAndShuffleValidation(t *testing.T) {
	ref := &clusteringpb.ClusterSnapshotRef{
		Scope:   &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch", FieldId: 101},
		Version: 3,
		Path:    "files/cluster_snapshot/10/20/ch/101/3/snapshot",
	}

	vecTrain := &datapb.CompactionTask{
		PlanID:      50,
		Type:        datapb.CompactionType_ClusteringCompaction,
		AnalyzeMode: clusteringpb.AnalyzeMode_VectorClusterTrain,
	}
	require.True(t, isClusterIndexTask(vecTrain))
	require.True(t, needsVectorAnalyze(vecTrain))

	scalarR0 := &datapb.CompactionTask{
		PlanID:            51,
		Type:              datapb.CompactionType_ClusteringCompaction,
		CandidateSnapshot: ref,
	}
	require.True(t, isClusterIndexTask(scalarR0))
	require.False(t, needsVectorAnalyze(scalarR0))

	// ClusterShuffleCompaction is handled by ClusterShuffleTask, not ClusteringCompactionTask.
	shuffle := &datapb.CompactionTask{
		PlanID:           52,
		Type:             datapb.CompactionType_ClusterShuffleCompaction,
		ExpectedSnapshot: ref,
	}
	require.False(t, isClusterIndexTask(shuffle))
	require.False(t, needsVectorAnalyze(shuffle))

	// ClusterShuffleTask rejects plans missing ExpectedSnapshot.
	badShuffle := NewClusterShuffleTask(&datapb.CompactionTask{
		PlanID: 53,
		Type:   datapb.CompactionType_ClusterShuffleCompaction,
	}, nil, nil, nil, nil, nil)
	_, err := badShuffle.BuildCompactionRequest()
	require.Error(t, err)
	require.Contains(t, err.Error(), "requires expected snapshot")
}
