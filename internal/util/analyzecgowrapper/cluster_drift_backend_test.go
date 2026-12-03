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
				fin, err := handle.Finalize(ctx, []int64{80, 0}, 0.5)
				require.NoError(t, err)
				require.False(t, fin.CentroidsMoved)
				require.Equal(t, []int64{80, 0}, fin.NextCounts)
				require.True(t, proto.Equal(fin.Centroids.Centroids[0], keys.Centroids[1]))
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
				_, err = handle.Finalize(ctx, []int64{-1, 0}, 0.5)
				require.Error(t, err)
				fin, err = handle.Finalize(ctx, []int64{80, 0}, 0.5)
				require.NoError(t, err)
				require.True(t, fin.CentroidsMoved)
				require.Equal(t, []int64{100, 0}, fin.NextCounts)
				require.Equal(t, []bool{false, false}, fin.DegradedFlags)
				require.Len(t, fin.Centroids.Centroids, 2)
				require.True(t, proto.Equal(fin.Centroids.Centroids[0], asKey(expected)), "candidate %v, want %v", fin.Centroids.Centroids[0], asKey(expected))
				before, err := proto.Marshal(kept)
				require.NoError(t, err)
				after, err := proto.Marshal(fin.Centroids.Centroids[1])
				require.NoError(t, err)
				require.Equal(t, before, after)
				require.NoError(t, handle.Close())
				require.Error(t, handle.Accumulate(ctx, nil, nil))
			})
		}
	}
}

func TestClusterDriftPositiveNegativeFinalize(t *testing.T) {
	ctx := context.Background()
	asKey := func(v []float32) *schemapb.VectorField {
		return &schemapb.VectorField{
			Dim:  int64(len(v)),
			Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: v}},
		}
	}
	// 4 buckets:
	// 0: light delete (10 -> delete 2 at [20,0], add 2 at [0,0]): safe subtract -> (10*[10,0] - 2*[20,0] + 2*[0,0])/10 = [6,0]
	// 1: heavy delete (10 -> delete 8 at [10,0], add 2 at [30,0]): n_survive=2 < 0.5*10 -> convex fallback (2*[10,0]+2*[30,0])/4 = [20,0], degraded=true
	// 2: full delete + replace (10 -> delete 10 at [10,0], add 4 at [50,0]): n_survive=0 -> exact pos mean [50,0], degraded=false
	// 3: full delete empty (5 -> delete 5 at [10,0], add 0): n_survive=0, p=0 -> count=0, preserve old [10,0]
	keys := &clusteringpb.ClusteringCentroidsStats{
		Centroids: []*schemapb.VectorField{
			asKey([]float32{10, 0}),
			asKey([]float32{10, 0}),
			asKey([]float32{10, 0}),
			asKey([]float32{10, 0}),
		},
	}
	raw, err := proto.Marshal(keys)
	require.NoError(t, err)

	h1, err := OpenClusterDrift(raw, schemapb.DataType_FloatVector, "L2", TestClusterBackend(), 0, 4)
	require.NoError(t, err)
	defer h1.Close()

	// Bucket 0: pos 2x[0,0], neg 2x[20,0]
	require.NoError(t, h1.Accumulate(ctx, typeutil.Float32ArrayToBytes([]float32{0, 0, 0, 0}), []uint32{0, 0}))
	require.NoError(t, h1.AccumulateNegative(ctx, typeutil.Float32ArrayToBytes([]float32{20, 0, 20, 0}), []uint32{0, 0}))

	// Bucket 1: pos 2x[30,0], neg 8x[10,0]
	require.NoError(t, h1.Accumulate(ctx, typeutil.Float32ArrayToBytes([]float32{30, 0, 30, 0}), []uint32{1, 1}))
	neg1 := make([]float32, 0, 16)
	off1 := make([]uint32, 0, 8)
	for range 8 {
		neg1 = append(neg1, 10, 0)
		off1 = append(off1, 1)
	}
	require.NoError(t, h1.AccumulateNegative(ctx, typeutil.Float32ArrayToBytes(neg1), off1))

	// Bucket 2: pos 4x[50,0], neg 10x[10,0]
	require.NoError(t, h1.Accumulate(ctx, typeutil.Float32ArrayToBytes([]float32{50, 0, 50, 0, 50, 0, 50, 0}), []uint32{2, 2, 2, 2}))
	neg2 := make([]float32, 0, 20)
	off2 := make([]uint32, 0, 10)
	for range 10 {
		neg2 = append(neg2, 10, 0)
		off2 = append(off2, 2)
	}
	require.NoError(t, h1.AccumulateNegative(ctx, typeutil.Float32ArrayToBytes(neg2), off2))

	// Bucket 3: neg 5x[10,0]
	neg3 := make([]float32, 0, 10)
	off3 := make([]uint32, 0, 5)
	for range 5 {
		neg3 = append(neg3, 10, 0)
		off3 = append(off3, 3)
	}
	require.NoError(t, h1.AccumulateNegative(ctx, typeutil.Float32ArrayToBytes(neg3), off3))

	// Round-trip through ExportPartial -> MergePartial into a fresh handle.
	partial, err := h1.ExportPartial(99)
	require.NoError(t, err)
	h2, err := OpenClusterDrift(raw, schemapb.DataType_FloatVector, "L2", TestClusterBackend(), 0, 4)
	require.NoError(t, err)
	defer h2.Close()
	require.NoError(t, h2.MergePartial(partial))

	fin, err := h2.Finalize(ctx, []int64{10, 10, 10, 5}, 0.5)
	require.NoError(t, err)
	require.True(t, fin.CentroidsMoved)
	require.Equal(t, []int64{10, 4, 4, 0}, fin.NextCounts)
	require.Equal(t, []bool{false, true, false, false}, fin.DegradedFlags)
	require.InDelta(t, float32(6), fin.Centroids.Centroids[0].GetFloatVector().GetData()[0], 1e-4)
	require.InDelta(t, float32(20), fin.Centroids.Centroids[1].GetFloatVector().GetData()[0], 1e-4)
	require.InDelta(t, float32(50), fin.Centroids.Centroids[2].GetFloatVector().GetData()[0], 1e-4)
	require.InDelta(t, float32(10), fin.Centroids.Centroids[3].GetFloatVector().GetData()[0], 1e-4)
}
