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

package clusterutil

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

func fp32Bytes(vals ...float32) []byte {
	out := make([]byte, len(vals)*4)
	for i, v := range vals {
		binary.LittleEndian.PutUint32(out[i*4:i*4+4], math.Float32bits(v))
	}
	return out
}

func TestPlanDeltaAccumulatorBuildRowsAndCosineZeroNorm(t *testing.T) {
	acc, err := NewPlanDeltaAccumulator(schemapb.DataType_FloatVector, 4, "L2")
	require.NoError(t, err)

	k1 := ClusterKey{GroupID: 20, ClusterID: 2}
	k2 := ClusterKey{GroupID: 10, ClusterID: 1}
	k3 := ClusterKey{GroupID: 10, ClusterID: 3}

	require.NoError(t, acc.AddRawVector(k1, fp32Bytes(3, 4, 0, 0), +1))
	require.NoError(t, acc.AddRawVector(k2, fp32Bytes(1, 2, 3, 4), +1))
	require.NoError(t, acc.AddRawVector(k2, fp32Bytes(3, 4, 5, 6), +1))
	// Net-zero bucket must be pruned.
	require.NoError(t, acc.AddRawVector(k3, fp32Bytes(9, 9, 9, 9), +1))
	require.NoError(t, acc.AddRawVector(k3, fp32Bytes(9, 9, 9, 9), -1))

	rows := acc.BuildRows()
	require.Len(t, rows, 2)
	require.Equal(t, int64(10), rows[0].GroupID)
	require.Equal(t, int32(1), rows[0].ClusterLocalID)
	require.Equal(t, int64(2), rows[0].DeltaN)

	require.Equal(t, int64(20), rows[1].GroupID)
	require.Equal(t, int32(2), rows[1].ClusterLocalID)
	require.Equal(t, int64(1), rows[1].DeltaN)
	require.InDelta(t, 5.0, rows[1].DeltaNorm, 1e-12)
	require.InDelta(t, 0.6, rows[1].DeltaCentroid[0], 1e-6)
	require.InDelta(t, 0.8, rows[1].DeltaCentroid[1], 1e-6)

	// COSINE unit normalization before accumulation, and zero-norm vector contributes delta_n=+1, u(0)=0!
	cosAcc, err := NewPlanDeltaAccumulator(schemapb.DataType_FloatVector, 2, "COSINE")
	require.NoError(t, err)
	require.NoError(t, cosAcc.AddRawVector(k2, fp32Bytes(0, 0), +1))
	require.NoError(t, cosAcc.AddRawVector(k2, fp32Bytes(3, 0), +1))
	require.NoError(t, cosAcc.AddRawVector(k2, fp32Bytes(0, 4), +1))
	require.NoError(t, cosAcc.AddFloat32Vector(k1, []float32{0, 0}, +1))
	cosRows := cosAcc.BuildRows()
	require.Len(t, cosRows, 2)
	// k2: 3 rows (1 zero-norm + 2 non-zero unit vectors -> norm = sqrt(2))
	require.Equal(t, int64(3), cosRows[0].DeltaN)
	require.InDelta(t, math.Sqrt(2), cosRows[0].DeltaNorm, 1e-12)
	require.InDelta(t, 1.0/math.Sqrt(2), cosRows[0].DeltaCentroid[0], 1e-6)
	require.InDelta(t, 1.0/math.Sqrt(2), cosRows[0].DeltaCentroid[1], 1e-6)
	// k1: 1 zero-norm row -> DeltaN=1, DeltaNorm=0, DeltaCentroid=[0, 0]
	require.Equal(t, int64(1), cosRows[1].DeltaN)
	require.Equal(t, 0.0, cosRows[1].DeltaNorm)
	require.Equal(t, []float32{0, 0}, cosRows[1].DeltaCentroid)
}
