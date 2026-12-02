//go:build cluster_backend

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
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestClusterDriftAndFirstGrouping(t *testing.T) {
	ctx := context.Background()
	for _, dtype := range []schemapb.DataType{schemapb.DataType_FloatVector, schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector} {
		for _, metric := range []string{"L2", "COSINE"} {
			t.Run(dtype.String()+"/"+metric, func(t *testing.T) {
				encode := typeutil.Float32ArrayToBytes
				if dtype == schemapb.DataType_Float16Vector {
					encode = typeutil.Float32ArrayToFloat16Bytes
				}
				if dtype == schemapb.DataType_BFloat16Vector {
					encode = typeutil.Float32ArrayToBFloat16Bytes
				}
				asKey := func(v []float32) *schemapb.VectorField {
					key := &schemapb.VectorField{Dim: int64(len(v))}
					switch dtype {
					case schemapb.DataType_FloatVector:
						key.Data = &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: v}}
					case schemapb.DataType_Float16Vector:
						key.Data = &schemapb.VectorField_Float16Vector{Float16Vector: encode(v)}
					case schemapb.DataType_BFloat16Vector:
						key.Data = &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: encode(v)}
					}
					return key
				}
				old := []float32{10, 0}
				added := []float32{30, 0}
				expected := []float32{14, 0}
				if metric == "COSINE" {
					old = []float32{1, 0}
					added = []float32{0, 100}
					expected = []float32{float32(4 / math.Sqrt(17)), float32(1 / math.Sqrt(17))}
				}
				kept := asKey([]float32{float32(math.Copysign(0, -1)), 1})
				keys := &clusteringpb.ClusteringCentroidsStats{Centroids: []*schemapb.VectorField{asKey([]float32{-1, 0}), asKey(old), kept}}
				raw, err := proto.Marshal(keys)
				require.NoError(t, err)
				groups, err := BuildCompactionPlan(ctx, keys, dtype, []int64{3, 2, 0}, TestClusterBackend(), map[string]string{"metric_type": metric}, 4)
				require.NoError(t, err)
				require.Len(t, groups, 3)
				require.GreaterOrEqual(t, groups[0], int32(0))
				require.GreaterOrEqual(t, groups[1], int32(0))
				require.EqualValues(t, -1, groups[2])
				handle, err := OpenClusterDrift(raw, dtype, metric, TestClusterBackend(), 1, 2)
				require.NoError(t, err)
				defer func() { require.NoError(t, handle.Close()) }()
				clear(raw)
				candidate, changed, err := handle.Finalize(ctx, []int64{80, 0})
				require.NoError(t, err)
				require.False(t, changed)
				require.True(t, proto.Equal(candidate.Centroids[0], keys.Centroids[1]))
				require.Error(t, handle.Accumulate(ctx, encode(added), []uint32{0}))
				for _, size := range []int{7, 13} {
					data := []byte{0}
					offsets := make([]uint32, size)
					for i := range offsets {
						data = append(data, encode(added)...)
						offsets[i] = 1
					}
					require.NoError(t, handle.Accumulate(ctx, data[1:], offsets))
				}
				require.Error(t, handle.Accumulate(ctx, []byte{0}, []uint32{1}))
				require.Error(t, handle.Accumulate(ctx, encode([]float32{float32(math.NaN()), 0}), []uint32{1}))
				_, _, err = handle.Finalize(ctx, []int64{-1, 0})
				require.Error(t, err)
				candidate, changed, err = handle.Finalize(ctx, []int64{80, 0})
				require.NoError(t, err)
				require.True(t, changed)
				require.Len(t, candidate.Centroids, 2)
				require.True(t, proto.Equal(candidate.Centroids[0], asKey(expected)), "candidate %v, want %v", candidate.Centroids[0], asKey(expected))
				before, err := proto.Marshal(kept)
				require.NoError(t, err)
				after, err := proto.Marshal(candidate.Centroids[1])
				require.NoError(t, err)
				require.Equal(t, before, after)
				require.NoError(t, handle.Close())
				require.Error(t, handle.Accumulate(ctx, nil, nil))
			})
		}
	}
}
