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
