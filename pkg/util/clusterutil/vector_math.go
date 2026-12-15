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
	"strings"

	"github.com/x448/float16"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	MaxActiveClusterGroups   = 384
	ClusterTurnoverSlotCount = 16
	MaxTotalClusterGroups    = MaxActiveClusterGroups + ClusterTurnoverSlotCount
)

// CentroidRow represents one row in the single-RowGroup 8-column centroids.parquet table.
// Only normal Vector groups (!is_special_group) own centroid rows; cluster_local_id is strictly > 0.
type CentroidRow struct {
	GroupID            int64
	ClusterLocalID     int32
	DisableVersion     int32
	FromLocalID        int32
	RowCount           int64
	SumNorm            float64
	UnsplittableHotkey bool
	Centroid           []float32
}

func (c CentroidRow) Clone() CentroidRow {
	out := c
	if c.Centroid != nil {
		out.Centroid = append([]float32(nil), c.Centroid...)
	}
	return out
}

// NormalizeMetricType canonicalizes and validates a Vector Cluster Index metric ("L2", "IP", "COSINE").
func NormalizeMetricType(metric string) (string, error) {
	switch strings.ToUpper(strings.TrimSpace(metric)) {
	case "L2":
		return "L2", nil
	case "IP":
		return "IP", nil
	case "COSINE":
		return "COSINE", nil
	default:
		return "", merr.WrapErrParameterInvalidMsg("unsupported vector cluster metric %q", metric)
	}
}

// IsApproximateVectorIndexType reports whether indexType is a verified dense-float
// approximate vector index eligible for heuristic centroid-distance segment pruning.
// Exact/brute-force indexes (such as FLAT, SVS_FLAT, GPU_BRUTE_FORCE, GPU_CUVS_BRUTE_FORCE)
// and empty or unknown index types return false so exact search retains all segments.
func IsApproximateVectorIndexType(indexType string) bool {
	switch strings.ToUpper(strings.TrimSpace(indexType)) {
	case "HNSW", "HNSW_SQ", "HNSW_PQ", "HNSW_PRQ", "HNSW_RABITQ",
		"IVF_FLAT", "IVF_FLAT_CC", "IVF_SQ8", "IVF_SQ_CC", "IVF_PQ", "IVF_RABITQ", "IVF_RABITQ_FASTSCAN",
		"SCANN", "SCANN_DVR",
		"DISKANN", "AISAQ",
		"ANNOY",
		"GPU_IVF_FLAT", "GPU_IVF_PQ", "GPU_CAGRA",
		"GPU_CUVS_IVF_FLAT", "GPU_CUVS_IVF_PQ", "GPU_CUVS_CAGRA",
		"SVS_VAMANA", "SVS_VAMANA_LVQ", "SVS_VAMANA_LEANVEC":
		return true
	default:
		return false
	}
}

// TargetCentroidCount evaluates the power-law curve:
//
//	K*(N) = clamp(round(100,000 * (max(1, N) / 100,000,000)^k), minK, maxK)
func TargetCentroidCount(validRows int64, exponent float64, minK, maxK int) int {
	if minK < 1 {
		minK = 1
	}
	if maxK < minK {
		maxK = minK
	}
	if exponent <= 0 || math.IsNaN(exponent) || math.IsInf(exponent, 0) {
		exponent = 0.301
	}
	n := float64(max(int64(1), validRows))
	raw := 100000.0 * math.Pow(n/100000000.0, exponent)
	if math.IsNaN(raw) || math.IsInf(raw, 1) || raw >= float64(maxK) {
		return maxK
	}
	k := int(math.Round(raw))
	if k < minK {
		return minK
	}
	if k > maxK {
		return maxK
	}
	return k
}

// TargetCentroidRows returns L_target(N) = max(1, N) / K*(N).
func TargetCentroidRows(validRows int64, kStar int) float64 {
	if kStar < 1 {
		kStar = 1
	}
	return float64(max(int64(1), validRows)) / float64(kStar)
}

// ScaledL2NormFP64 computes ||v||_2 without intermediate overflow or underflow.
func ScaledL2NormFP64(v []float64) float64 {
	var scale float64
	ssq := 1.0
	for _, x := range v {
		if x == 0 {
			continue
		}
		ax := math.Abs(x)
		if math.IsNaN(ax) || math.IsInf(ax, 0) {
			return ax
		}
		if scale < ax {
			r := scale / ax
			ssq = 1.0 + ssq*r*r
			scale = ax
		} else {
			r := ax / scale
			ssq += r * r
		}
	}
	if scale == 0 {
		return 0
	}
	return scale * math.Sqrt(ssq)
}

// RelativeCentroidShiftL2 computes ||c_new - c_old||_2 / max(1e-12, ||c_old||_2).
func RelativeCentroidShiftL2(oldVec, newVec []float32) float64 {
	if len(oldVec) != len(newVec) || len(oldVec) == 0 {
		return 0
	}
	var diffSq, oldSq float64
	for i := range oldVec {
		o := float64(oldVec[i])
		d := float64(newVec[i]) - o
		diffSq += d * d
		oldSq += o * o
	}
	denom := math.Max(1e-12, math.Sqrt(oldSq))
	return math.Sqrt(diffSq) / denom
}

func float32ToFloat16Bits(f float32) uint16 {
	return float16.Fromfloat32(f).Bits()
}

func float16BitsToFloat64(h uint16) float64 {
	return float64(float16.Frombits(h).Float32())
}

func float32ToBFloat16Bits(v float32) uint16 {
	bits := math.Float32bits(v)
	if math.IsNaN(float64(v)) {
		// Preserve sign and upper payload while forcing quiet NaN bit so NaN never wraps to -0.0 or Inf.
		return uint16(bits>>16) | 0x0040
	}
	bits += 0x7fff + ((bits >> 16) & 1)
	return uint16(bits >> 16)
}

// VectorElementBytes returns the byte width of one vector coordinate for dense float vector types.
func VectorElementBytes(dtype schemapb.DataType) int {
	switch dtype {
	case schemapb.DataType_FloatVector:
		return 4
	case schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
		return 2
	default:
		return 0
	}
}

// EncodeFloat32Vector encodes an FP32 vector slice into raw bytes of target DataType (FloatVector / Float16Vector / BFloat16Vector).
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

// DecodeRawVectorToFloat64 decodes one packed vector byte slice into dst (len == dim)
// and returns its scaled L2 norm.
func DecodeRawVectorToFloat64(raw []byte, dtype schemapb.DataType, dim int, dst []float64) (float64, error) {
	if len(dst) != dim {
		return 0, merr.WrapErrParameterInvalidMsg("invalid fp64 vector dst len %d != %d", len(dst), dim)
	}
	switch dtype {
	case schemapb.DataType_FloatVector:
		if len(raw) != dim*4 {
			return 0, merr.WrapErrDataIntegrityMsg("invalid fp32 vector width %d != %d", len(raw), dim*4)
		}
		for d := 0; d < dim; d++ {
			v := float64(math.Float32frombits(binary.LittleEndian.Uint32(raw[d*4 : d*4+4])))
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return 0, merr.WrapErrDataIntegrityMsg("non-finite fp32 coordinate at %d", d)
			}
			dst[d] = v
		}
	case schemapb.DataType_BFloat16Vector:
		if len(raw) != dim*2 {
			return 0, merr.WrapErrDataIntegrityMsg("invalid bf16 vector width %d != %d", len(raw), dim*2)
		}
		for d := 0; d < dim; d++ {
			bits := uint32(binary.LittleEndian.Uint16(raw[d*2:d*2+2])) << 16
			v := float64(math.Float32frombits(bits))
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return 0, merr.WrapErrDataIntegrityMsg("non-finite bf16 coordinate at %d", d)
			}
			dst[d] = v
		}
	case schemapb.DataType_Float16Vector:
		if len(raw) != dim*2 {
			return 0, merr.WrapErrDataIntegrityMsg("invalid fp16 vector width %d != %d", len(raw), dim*2)
		}
		for d := 0; d < dim; d++ {
			v := float16BitsToFloat64(binary.LittleEndian.Uint16(raw[d*2 : d*2+2]))
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return 0, merr.WrapErrDataIntegrityMsg("non-finite fp16 coordinate at %d", d)
			}
			dst[d] = v
		}
	default:
		return 0, merr.WrapErrParameterInvalidMsg("unsupported vector dtype %s", dtype)
	}
	return ScaledL2NormFP64(dst), nil
}

// DecodeRawVectorToFloat32 decodes one packed vector byte slice into dst (len == dim)
// and reports whether its L2 norm is zero.
func DecodeRawVectorToFloat32(raw []byte, dtype schemapb.DataType, dim int, dst []float32) (isZeroNorm bool, err error) {
	if len(dst) != dim {
		return false, merr.WrapErrParameterInvalidMsg("invalid fp32 vector dst len %d != %d", len(dst), dim)
	}
	allZero := true
	switch dtype {
	case schemapb.DataType_FloatVector:
		if len(raw) != dim*4 {
			return false, merr.WrapErrDataIntegrityMsg("invalid fp32 vector width %d != %d", len(raw), dim*4)
		}
		for d := 0; d < dim; d++ {
			v := math.Float32frombits(binary.LittleEndian.Uint32(raw[d*4 : d*4+4]))
			if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
				return false, merr.WrapErrDataIntegrityMsg("non-finite fp32 coordinate at %d", d)
			}
			if v != 0 {
				allZero = false
			}
			dst[d] = v
		}
	case schemapb.DataType_BFloat16Vector:
		if len(raw) != dim*2 {
			return false, merr.WrapErrDataIntegrityMsg("invalid bf16 vector width %d != %d", len(raw), dim*2)
		}
		for d := 0; d < dim; d++ {
			bits := uint32(binary.LittleEndian.Uint16(raw[d*2:d*2+2])) << 16
			v := math.Float32frombits(bits)
			if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
				return false, merr.WrapErrDataIntegrityMsg("non-finite bf16 coordinate at %d", d)
			}
			if v != 0 {
				allZero = false
			}
			dst[d] = v
		}
	case schemapb.DataType_Float16Vector:
		if len(raw) != dim*2 {
			return false, merr.WrapErrDataIntegrityMsg("invalid fp16 vector width %d != %d", len(raw), dim*2)
		}
		for d := 0; d < dim; d++ {
			v := float32(float16BitsToFloat64(binary.LittleEndian.Uint16(raw[d*2 : d*2+2])))
			if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
				return false, merr.WrapErrDataIntegrityMsg("non-finite fp16 coordinate at %d", d)
			}
			if v != 0 {
				allZero = false
			}
			dst[d] = v
		}
	default:
		return false, merr.WrapErrParameterInvalidMsg("unsupported vector dtype %s", dtype)
	}
	return allZero, nil
}
