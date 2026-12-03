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

package analyzecgowrapper

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestClusterDriftUnsupportedBackend(t *testing.T) {
	row := &schemapb.VectorField{
		Dim: 1,
		Data: &schemapb.VectorField_FloatVector{
			FloatVector: &schemapb.FloatArray{Data: []float32{0}},
		},
	}
	keys := &clusteringpb.ClusteringCentroidsStats{Centroids: []*schemapb.VectorField{row}}
	raw, err := proto.Marshal(keys)
	require.NoError(t, err)
	_, err = OpenClusterDrift(raw, schemapb.DataType_FloatVector, "L2", "UNREGISTERED_CLUSTER_BACKEND", 0, 1)
	require.ErrorIs(t, err, merr.ErrSegcoreUnsupported)
	_, err = BuildCompactionPlan(context.Background(), keys, schemapb.DataType_FloatVector, []int64{1}, "UNREGISTERED_CLUSTER_BACKEND", nil, 42)
	require.ErrorIs(t, err, merr.ErrSegcoreUnsupported)
	_, err = OpenClusterDrift(raw, schemapb.DataType_FloatVector, "L2", TestClusterBackend(), 1, 1)
	require.Error(t, err)
}

func TestComputeGroupCentroidDriftAndAdvanceVersions(t *testing.T) {
	vec := func(x, y float32) *schemapb.VectorField {
		return &schemapb.VectorField{
			Dim:  2,
			Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{x, y}}},
		}
	}
	// Two centroids at (1001, 0) and (999, 0): dispersion around (1000, 0) is 1.0
	// despite the 1000 translation offset.
	prev := &clusteringpb.ClusteringCentroidsStats{Centroids: []*schemapb.VectorField{vec(1001, 0), vec(999, 0)}}
	next := &clusteringpb.ClusteringCentroidsStats{Centroids: []*schemapb.VectorField{vec(1001.06, 0), vec(999, 0)}}
	groups := []int64{10, 20}

	step1, err := ComputeGroupCentroidDrift(prev, next, schemapb.DataType_FloatVector, 2, groups)
	require.NoError(t, err)
	require.InDelta(t, 0.06, step1[10], 1e-4)
	require.Equal(t, 0.0, step1[20])

	snap1 := &clusteringpb.ClusterStatsSnapshot{
		Version:            1,
		ClusterGroupIds:    groups,
		GroupScoreVersions: InitialGroupScoreVersions(1, groups),
	}
	cum2, ver2 := AdvanceGroupScoreVersions(snap1, 2, step1, groups, 0.1)
	// Group 10 moved 6% (< 10% tolerance), so its score version stays at 1.
	require.Equal(t, int64(1), ver2[10])
	require.Equal(t, int64(1), ver2[20])
	require.InDelta(t, 0.06, cum2[10], 1e-4)

	snap2 := &clusteringpb.ClusterStatsSnapshot{
		Version:              2,
		ClusterGroupIds:      groups,
		GroupCumulativeDrift: cum2,
		GroupScoreVersions:   ver2,
	}
	next3 := &clusteringpb.ClusteringCentroidsStats{Centroids: []*schemapb.VectorField{vec(1001.11, 0), vec(999, 0)}}
	step2, err := ComputeGroupCentroidDrift(next, next3, schemapb.DataType_FloatVector, 2, groups)
	require.NoError(t, err)
	require.InDelta(t, 0.05/1.03, step2[10], 1e-3)

	cum3, ver3 := AdvanceGroupScoreVersions(snap2, 3, step2, groups, 0.1)
	// Cumulative drift reached 0.11 >= 0.10: group 10 advances to v3 and resets cumDrift; group 20 stays at v1.
	require.Equal(t, int64(3), ver3[10])
	require.Equal(t, int64(1), ver3[20])
	require.Equal(t, 0.0, cum3[10])
}
