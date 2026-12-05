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
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

func TestCentroidsMCCNRoundTripAndCorruption(t *testing.T) {
	floats := []float32{1.5, -2.25, 0.0, 4.5, -0.5, 3.0}
	payload := make([]byte, len(floats)*4)
	for i, v := range floats {
		binary.LittleEndian.PutUint32(payload[i*4:], math.Float32bits(v))
	}
	raw, err := MarshalCentroidsMCCN(3, 2, schemapb.DataType_FloatVector, "L2", payload)
	require.NoError(t, err)
	require.Equal(t, CentroidsHeaderSize+len(payload), len(raw))

	hdr, decoded, err := UnmarshalCentroidsMCCN(raw)
	require.NoError(t, err)
	require.Equal(t, int64(3), hdr.Count)
	require.Equal(t, int64(2), hdr.Dim)
	require.Equal(t, schemapb.DataType_FloatVector, hdr.DataType)
	require.Equal(t, "L2", hdr.MetricType)
	require.Equal(t, payload, decoded)

	// Bit flip in payload must fail CRC32C check.
	corrupted := append([]byte(nil), raw...)
	corrupted[len(corrupted)-1] ^= 0x01
	_, _, err = UnmarshalCentroidsMCCN(corrupted)
	require.Error(t, err)

	// Truncated file must fail.
	_, _, err = UnmarshalCentroidsMCCN(raw[:CentroidsHeaderSize-1])
	require.Error(t, err)
}

func TestScalarRangesBuildAndFindGroup(t *testing.T) {
	// Int64 equal-depth quantiles with nullable support.
	samples := make([]any, 0, 1000)
	for i := int64(0); i < 1000; i++ {
		samples = append(samples, i)
	}
	ranges, err := BuildScalarRangesFromSamples(schemapb.DataType_Int64, samples, 4, 500, true)
	require.NoError(t, err)
	require.Len(t, ranges, 4)
	require.Nil(t, ranges[0].GetLowerBound())
	require.Nil(t, ranges[len(ranges)-1].GetUpperBound())
	require.True(t, ranges[0].GetContainsNull())
	require.False(t, ranges[1].GetContainsNull())

	// NULL routes deterministically to group 0.
	idx, gid, err := FindScalarGroup(schemapb.DataType_Int64, ranges, nil)
	require.NoError(t, err)
	require.Equal(t, 0, idx)
	require.Equal(t, int64(500), gid)

	// Extreme values below min and above max route to first and last group.
	idx, gid, err = FindScalarGroup(schemapb.DataType_Int64, ranges, int64(-999999))
	require.NoError(t, err)
	require.Equal(t, 0, idx)
	require.Equal(t, int64(500), gid)

	idx, gid, err = FindScalarGroup(schemapb.DataType_Int64, ranges, int64(999999))
	require.NoError(t, err)
	require.Equal(t, 3, idx)
	require.Equal(t, int64(503), gid)

	// Exact boundary check: split value goes to upper bucket because [lower, upper).
	split := ranges[1].GetLowerBound().GetLongData()
	idx, _, err = FindScalarGroup(schemapb.DataType_Int64, ranges, split-1)
	require.NoError(t, err)
	require.Equal(t, 0, idx)
	idx, _, err = FindScalarGroup(schemapb.DataType_Int64, ranges, split)
	require.NoError(t, err)
	require.Equal(t, 1, idx)

	// VarChar ranges + Scalar snapshot validation.
	strSamples := []any{"apple", "banana", "cherry", "date", "elderberry", "fig", "grape", "honeydew"}
	strRanges, err := BuildScalarRangesFromSamples(schemapb.DataType_VarChar, strSamples, 3, 100, false)
	require.NoError(t, err)
	require.Len(t, strRanges, 3)

	snapMeta := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:   SnapshotFormatVersion,
		Scope:           &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 101},
		Version:         10,
		TopologyVersion: 10,
		DataType:        schemapb.DataType_VarChar,
		GroupLiveRows:   map[int64]int64{100: 3, 101: 3, 102: 2},
		Spec: &clusteringpb.ClusterStatsSnapshot_Scalar{
			Scalar: &clusteringpb.ScalarClusterSpec{Ranges: strRanges},
		},
	}
	snap, err := NewSnapshot(snapMeta)
	require.NoError(t, err)
	require.True(t, IsScalarSnapshot(snap.Metadata()))
	require.False(t, IsVectorSnapshot(snap.Metadata()))
}
