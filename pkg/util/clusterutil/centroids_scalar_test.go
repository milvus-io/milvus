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
	"github.com/x448/float16"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func float32ToFloat16Bits(f float32) uint16 {
	return float16.Fromfloat32(f).Bits()
}

func float32ToBFloat16Bits(v float32) uint16 {
	bits := math.Float32bits(v)
	if math.IsNaN(float64(v)) {
		return uint16(bits>>16) | 0x0040
	}
	bits += 0x7fff + ((bits >> 16) & 1)
	return uint16(bits >> 16)
}

func EncodeFloat32Vector(src []float32, dtype schemapb.DataType, dst []byte) error {
	elemBytes := VectorElementBytes(dtype)
	if elemBytes == 0 || len(dst) != len(src)*elemBytes {
		return merr.WrapErrParameterInvalidMsg("invalid vector encode buffer len=%d dim=%d dtype=%s", len(dst), len(src), dtype)
	}
	switch dtype {
	case schemapb.DataType_FloatVector:
		for d, v := range src {
			binary.LittleEndian.PutUint32(dst[d*4:d*4+4], math.Float32bits(v))
		}
	case schemapb.DataType_BFloat16Vector:
		for d, v := range src {
			binary.LittleEndian.PutUint16(dst[d*2:d*2+2], float32ToBFloat16Bits(v))
		}
	case schemapb.DataType_Float16Vector:
		for d, v := range src {
			binary.LittleEndian.PutUint16(dst[d*2:d*2+2], float32ToFloat16Bits(v))
		}
	}
	return nil
}

func FindScalarGroup(dtype schemapb.DataType, ranges []*clusteringpb.ScalarGroupRange, val any) (int, int64, error) {
	return FindScalarGroupWithNullGroup(dtype, ranges, 0, val)
}

func TestVectorMathAndCodecs(t *testing.T) {
	require.Equal(t, 100000, TargetCentroidCount(100_000_000, 0.301, 16, 1_000_000))
	require.Equal(t, 391, TargetCentroidCount(1, 0.301, 16, 1_000_000))
	require.Equal(t, 500, TargetCentroidCount(1, 0.301, 500, 1_000_000))
	require.InDelta(t, 0.0, RelativeCentroidShiftL2([]float32{1, 0}, []float32{1, 0}), 1e-12)
	require.InDelta(t, 0.0005, RelativeCentroidShiftL2([]float32{1, 0}, []float32{1.0005, 0}), 1e-7)

	for _, dtype := range []schemapb.DataType{
		schemapb.DataType_FloatVector,
		schemapb.DataType_Float16Vector,
		schemapb.DataType_BFloat16Vector,
	} {
		src := []float32{1.5, -2.25, 0.0, 4.0}
		buf := make([]byte, len(src)*VectorElementBytes(dtype))
		require.NoError(t, EncodeFloat32Vector(src, dtype, buf))
		dst64 := make([]float64, len(src))
		norm, err := DecodeRawVectorToFloat64(buf, dtype, len(src), dst64)
		require.NoError(t, err)
		require.Greater(t, norm, 0.0)
		dst32 := make([]float32, len(src))
		isZero, err := DecodeRawVectorToFloat32(buf, dtype, len(src), dst32)
		require.NoError(t, err)
		require.False(t, isZero)
		for i := range src {
			require.InDelta(t, src[i], dst32[i], 1e-2)
		}
	}
}

func TestScalarRangesBuildBoolNaNAndFindGroup(t *testing.T) {
	// Int64 equal-depth quantiles with nullable support via dedicated pure-NULL is_null_group (500) + normal range groups (501..504).
	samples := make([]any, 0, 1000)
	for i := int64(0); i < 1000; i++ {
		samples = append(samples, i)
	}
	groups, ranges, err := BuildInitialScalarGroupsFromSamples(schemapb.DataType_Int64, samples, 4, 500, true)
	require.NoError(t, err)
	require.Len(t, ranges, 4)
	require.Len(t, groups, 5)
	require.Nil(t, ranges[0].GetLowerBound())
	require.Nil(t, ranges[len(ranges)-1].GetUpperBound())
	require.Equal(t, int64(500), groups[0].GetGroupId())
	require.True(t, groups[0].GetIsNullGroup())
	require.Nil(t, groups[0].GetScalarRange())
	require.False(t, groups[1].GetIsNullGroup())

	// NULL routes strictly to the dedicated pure-NULL is_null_group (500, disjoint from ranges 501..504).
	idx, gid, err := FindScalarGroupWithNullGroup(schemapb.DataType_Int64, ranges, 500, nil)
	require.NoError(t, err)
	require.Equal(t, -1, idx)
	require.Equal(t, int64(500), gid)

	// F12: Routing NULL without a valid dedicated nullGroupID (or colliding with a normal range group) must return ErrDataIntegrity.
	_, _, err = FindScalarGroupWithNullGroup(schemapb.DataType_Int64, ranges, 0, nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, _, err = FindScalarGroupWithNullGroup(schemapb.DataType_Int64, ranges, 501, nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, _, err = FindScalarGroup(schemapb.DataType_Int64, ranges, nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// Extreme values below min and above max route to first and last normal range group (501 and 504).
	idx, gid, err = FindScalarGroup(schemapb.DataType_Int64, ranges, int64(-999999))
	require.NoError(t, err)
	require.Equal(t, 0, idx)
	require.Equal(t, int64(501), gid)

	idx, gid, err = FindScalarGroup(schemapb.DataType_Int64, ranges, int64(999999))
	require.NoError(t, err)
	require.Equal(t, 3, idx)
	require.Equal(t, int64(504), gid)

	// Exact boundary check: split value goes to upper bucket because [lower, upper).
	split := ranges[1].GetLowerBound().GetLongData()
	idx, _, err = FindScalarGroup(schemapb.DataType_Int64, ranges, split-1)
	require.NoError(t, err)
	require.Equal(t, 0, idx)
	idx, _, err = FindScalarGroup(schemapb.DataType_Int64, ranges, split)
	require.NoError(t, err)
	require.Equal(t, 1, idx)

	// Float/Double NaN routes deterministically to the +inf last active group.
	fSamples := []any{float64(-10), float64(0), float64(10), math.NaN(), float64(20)}
	fRanges, err := BuildScalarRangesFromSamples(schemapb.DataType_Double, fSamples, 2, 700)
	require.NoError(t, err)
	require.Len(t, fRanges, 2)
	idx, gid, err = FindScalarGroup(schemapb.DataType_Double, fRanges, math.NaN())
	require.NoError(t, err)
	require.Equal(t, len(fRanges)-1, idx)
	require.Equal(t, fRanges[len(fRanges)-1].GetGroupId(), gid)

	// Bool scalar support (false < true).
	bGroups, bRanges, err := BuildInitialScalarGroupsFromSamples(schemapb.DataType_Bool, []any{false, false, true, true}, 4, 800, false)
	require.NoError(t, err)
	require.Len(t, bRanges, 2)
	_, gidFalse, err := FindScalarGroup(schemapb.DataType_Bool, bRanges, false)
	require.NoError(t, err)
	_, gidTrue, err := FindScalarGroup(schemapb.DataType_Bool, bRanges, true)
	require.NoError(t, err)
	require.Equal(t, int64(800), gidFalse)
	require.Equal(t, int64(801), gidTrue)

	// Scalar snapshot validation including a draining parent group + lineage on child groups.
	snapMeta := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  SnapshotFormatVersion,
		Scope:          &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 101},
		Version:        10,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_Bool,
		Groups: []*clusteringpb.GroupState{
			{
				GroupId:           799,
				DisableVersion:    10,
				GroupTotalRows:    5,
				CrossGroupRatio:   1.0,
				CrossClusterRatio: 1.0,
				ScalarRange:       &clusteringpb.ScalarGroupRange{GroupId: 799},
			},
			{
				GroupId:      bGroups[0].GetGroupId(),
				FromGroupIds: []int64{799},
				ScalarRange:  bGroups[0].GetScalarRange(),
			},
			{
				GroupId:      bGroups[1].GetGroupId(),
				FromGroupIds: []int64{799},
				ScalarRange:  bGroups[1].GetScalarRange(),
			},
		},
		Spec: &clusteringpb.ClusterStatsSnapshot_Scalar{
			Scalar: &clusteringpb.ScalarClusterSpec{Ranges: bRanges},
		},
	}
	snap, err := NewSnapshot(snapMeta)
	require.NoError(t, err)
	require.True(t, IsScalarSnapshot(snap.Metadata()))
	require.False(t, IsVectorSnapshot(snap.Metadata()))

	// Normal or draining scalar groups carrying scalar_range must NOT set is_null_group.
	snapMeta.Groups[0].IsNullGroup = true
	require.ErrorIs(t, ValidateSnapshot(snapMeta), merr.ErrServiceInternal)
	snapMeta.Groups[0].IsNullGroup = false

	// Nullable scalar snapshot allocates dedicated pure-NULL is_null_group (scalar_range == nil) alongside normal range groups.
	nullGroups, nullRanges, err := BuildInitialScalarGroupsFromSamples(schemapb.DataType_Bool, []any{false, true}, 4, 900, true)
	require.NoError(t, err)
	require.Len(t, nullRanges, 2)
	require.Len(t, nullGroups, 3)
	require.True(t, nullGroups[0].GetIsNullGroup())
	require.Nil(t, nullGroups[0].GetScalarRange())
	nullScalarSnap := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  SnapshotFormatVersion,
		Scope:          snapMeta.Scope,
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_Bool,
		Groups:         nullGroups,
		Spec:           &clusteringpb.ClusterStatsSnapshot_Scalar{Scalar: &clusteringpb.ScalarClusterSpec{Ranges: nullRanges}},
	}
	require.NoError(t, ValidateSnapshot(nullScalarSnap))
	require.Equal(t, int64(900), FindUniqueNullGroupID(nullScalarSnap))
}

func TestFP16CarryOverflowAndBF16NaN(t *testing.T) {
	// Odd-exponent mantissa carry boundaries must round up to the next power of two, never halve.
	cases := []struct {
		in       float32
		wantBits uint16
		wantVal  float64
	}{
		{0.4999999, 0x3800, 0.5},
		{1.9995117, 0x4000, 2.0},
		{1.9999999, 0x4000, 2.0},
		{7.999999, 0x4800, 8.0},
		{-1.9999999, 0xc000, -2.0},
		{65504.0, 0x7bff, 65504.0},
	}
	for _, tc := range cases {
		gotBits := float32ToFloat16Bits(tc.in)
		require.Equal(t, tc.wantBits, gotBits, "input=%v", tc.in)
		require.Equal(t, tc.wantVal, float16BitsToFloat64(gotBits), "input=%v", tc.in)

		buf := make([]byte, 2)
		require.NoError(t, EncodeFloat32Vector([]float32{tc.in}, schemapb.DataType_Float16Vector, buf))
		require.Equal(t, tc.wantBits, binary.LittleEndian.Uint16(buf))
	}

	// 65520.0 overflows FP16 max normal (65504) and rounds to +Inf (0x7c00), which Decode rejects as non-finite.
	infBuf := make([]byte, 2)
	require.NoError(t, EncodeFloat32Vector([]float32{65520.0}, schemapb.DataType_Float16Vector, infBuf))
	require.Equal(t, uint16(0x7c00), binary.LittleEndian.Uint16(infBuf))
	_, err := DecodeRawVectorToFloat64(infBuf, schemapb.DataType_Float16Vector, 1, make([]float64, 1))
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// BF16 NaNs (including max payload 0x7fffffff and signaling 0x7f800001) must remain NaN, never wrap to -0.0 or Inf.
	for _, nanBits := range []uint32{0x7fffffff, 0xffffffff, 0x7fc00000, 0x7f800001} {
		nanF32 := math.Float32frombits(nanBits)
		bfBuf := make([]byte, 2)
		require.NoError(t, EncodeFloat32Vector([]float32{nanF32}, schemapb.DataType_BFloat16Vector, bfBuf))
		bf16 := binary.LittleEndian.Uint16(bfBuf)
		decoded := math.Float32frombits(uint32(bf16) << 16)
		require.True(t, math.IsNaN(float64(decoded)), "nanBits=0x%x encoded to bf16=0x%x (%v)", nanBits, bf16, decoded)
		_, err := DecodeRawVectorToFloat64(bfBuf, schemapb.DataType_BFloat16Vector, 1, make([]float64, 1))
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
}

func TestSkewedScalarQuantilesAndIntegerRangeChecks(t *testing.T) {
	// Skewed Bool (60% false, 40% true) with targetGroups=2 must split into (-inf, true) and [true, +inf).
	bRanges, err := BuildScalarRangesFromSamples(
		schemapb.DataType_Bool,
		[]any{false, false, false, true, true},
		2,
		900,
	)
	require.NoError(t, err)
	require.Len(t, bRanges, 2)
	require.True(t, bRanges[1].GetLowerBound().GetBoolData())

	// Even extreme skew (99% false, 1% true) must split at true when targetGroups >= 2.
	extremeBool := make([]any, 100)
	for i := 0; i < 99; i++ {
		extremeBool[i] = false
	}
	extremeBool[99] = true
	bRanges2, err := BuildScalarRangesFromSamples(schemapb.DataType_Bool, extremeBool, 2, 910)
	require.NoError(t, err)
	require.Len(t, bRanges2, 2)

	// Constant Bool distribution still yields 0 splits (1 group).
	constRanges, err := BuildScalarRangesFromSamples(schemapb.DataType_Bool, []any{false, false, false}, 2, 920)
	require.NoError(t, err)
	require.Len(t, constRanges, 1)

	// Skewed Int64 [1, 1, 1, 1, 2] with targetGroups=2 must split at 2.
	splits, err := ExtractStrictlyIncreasingQuantiles(schemapb.DataType_Int64, []any{int64(1), int64(1), int64(1), int64(1), int64(2)}, 2)
	require.NoError(t, err)
	require.Len(t, splits, 1)
	require.Equal(t, int64(2), splits[0].GetLongData())

	// Integer bounds checks in ScalarToValueField: reject silent truncation on Int8 / Int16 / Int32.
	vf8, err := ScalarToValueField(schemapb.DataType_Int8, int64(math.MaxInt8))
	require.NoError(t, err)
	require.Equal(t, int32(math.MaxInt8), vf8.GetIntData())
	_, err = ScalarToValueField(schemapb.DataType_Int8, int64(math.MaxInt8)+1)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	_, err = ScalarToValueField(schemapb.DataType_Int8, int32(math.MinInt8)-1)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)

	vf16, err := ScalarToValueField(schemapb.DataType_Int16, int64(math.MinInt16))
	require.NoError(t, err)
	require.Equal(t, int32(math.MinInt16), vf16.GetIntData())
	_, err = ScalarToValueField(schemapb.DataType_Int16, int64(math.MaxInt16)+1)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	_, err = ScalarToValueField(schemapb.DataType_Int16, int32(math.MinInt16)-1)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)

	vf32, err := ScalarToValueField(schemapb.DataType_Int32, int64(math.MaxInt32))
	require.NoError(t, err)
	require.Equal(t, int32(math.MaxInt32), vf32.GetIntData())
	_, err = ScalarToValueField(schemapb.DataType_Int32, int64(1)<<32)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	_, err = ScalarToValueField(schemapb.DataType_Int32, int64(math.MinInt32)-1)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}
