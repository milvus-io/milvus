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
	"cmp"
	"math"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// DeltaParquetRow represents one row in the 5-column <delta_log_id>.parquet CompactionDelta table.
// Rows are strictly sorted ascending by (GroupID, ClusterLocalID) with 0 < ClusterLocalID < MaxInt32.
type DeltaParquetRow struct {
	GroupID        int64
	ClusterLocalID int32
	DeltaN         int64
	DeltaNorm      float64
	DeltaCentroid  []float32 // FP32 unit direction vector (all 0.0 when DeltaNorm == 0)
}

// PlanDeltaAccumulator accumulates sparse per-bucket (delta_n, FP64 deltaSum) changes for normal Vector groups
// during ClusterShuffleCompaction or intra-group L2 compactions.
// Vector NULL rows enter is_special_group (tracked only via group_row_deltas/null_row_deltas);
// COSINE zero-norm vectors route to normal buckets with unit direction contribution u(0) = 0 (delta_n += sign, deltaSum += 0).
type PlanDeltaAccumulator struct {
	dtype      schemapb.DataType
	metricType string
	isCosine   bool
	dim        int
	buckets    map[ClusterKey]*deltaBucket
	scratch    []float64
}

type deltaBucket struct {
	deltaN   int64
	deltaSum []float64
}

func NewPlanDeltaAccumulator(dtype schemapb.DataType, dim int64, metricType string) (*PlanDeltaAccumulator, error) {
	if dim <= 0 || VectorElementBytes(dtype) <= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("invalid delta accumulator dtype=%s dim=%d", dtype, dim)
	}
	m, err := NormalizeMetricType(metricType)
	if err != nil {
		return nil, err
	}
	return &PlanDeltaAccumulator{
		dtype:      dtype,
		metricType: m,
		isCosine:   m == "COSINE",
		dim:        int(dim),
		buckets:    make(map[ClusterKey]*deltaBucket),
		scratch:    make([]float64, int(dim)),
	}, nil
}

func (a *PlanDeltaAccumulator) MetricType() string {
	if a == nil {
		return ""
	}
	return a.metricType
}

func (a *PlanDeltaAccumulator) Dim() int {
	if a == nil {
		return 0
	}
	return a.dim
}

// AddRawVector adds (+1) or subtracts (-1) one valid non-null raw vector row.
// Under COSINE, zero-norm vectors contribute delta_n += sign and direction vector u(0) = 0.
func (a *PlanDeltaAccumulator) AddRawVector(key ClusterKey, raw []byte, sign int64) error {
	if sign != 1 && sign != -1 {
		return merr.WrapErrParameterInvalidMsg("delta sign must be +1 or -1, got %d", sign)
	}
	if key.GroupID <= 0 || key.ClusterID <= 0 || key.ClusterID == math.MaxInt32 {
		return merr.WrapErrDataIntegrityMsg("invalid delta cluster key (%d, %d)", key.GroupID, key.ClusterID)
	}
	l2Norm, err := DecodeRawVectorToFloat64(raw, a.dtype, a.dim, a.scratch)
	if err != nil {
		return err
	}
	if a.isCosine {
		if l2Norm <= 0 {
			clear(a.scratch)
		} else {
			inv := 1.0 / l2Norm
			for d := 0; d < a.dim; d++ {
				a.scratch[d] *= inv
			}
		}
	}
	return a.addDecodedFP64(key, a.scratch, sign)
}

// AddFloat32Vector adds (+1) or subtracts (-1) an FP32 vector slice.
func (a *PlanDeltaAccumulator) AddFloat32Vector(key ClusterKey, vec []float32, sign int64) error {
	if sign != 1 && sign != -1 {
		return merr.WrapErrParameterInvalidMsg("delta sign must be +1 or -1, got %d", sign)
	}
	if key.GroupID <= 0 || key.ClusterID <= 0 || key.ClusterID == math.MaxInt32 {
		return merr.WrapErrDataIntegrityMsg("invalid delta cluster key (%d, %d)", key.GroupID, key.ClusterID)
	}
	if len(vec) != a.dim {
		return merr.WrapErrDataIntegrityMsg("invalid float32 vector len %d != %d", len(vec), a.dim)
	}
	for d, v := range vec {
		fv := float64(v)
		if math.IsNaN(fv) || math.IsInf(fv, 0) {
			return merr.WrapErrDataIntegrityMsg("non-finite float32 coordinate at %d", d)
		}
		a.scratch[d] = fv
	}
	if a.isCosine {
		l2Norm := ScaledL2NormFP64(a.scratch)
		if l2Norm <= 0 {
			clear(a.scratch)
		} else {
			inv := 1.0 / l2Norm
			for d := 0; d < a.dim; d++ {
				a.scratch[d] *= inv
			}
		}
	}
	return a.addDecodedFP64(key, a.scratch, sign)
}

func (a *PlanDeltaAccumulator) addDecodedFP64(key ClusterKey, vec []float64, sign int64) error {
	b := a.buckets[key]
	if b == nil {
		b = &deltaBucket{deltaSum: make([]float64, a.dim)}
		a.buckets[key] = b
	}
	b.deltaN += sign
	fSign := float64(sign)
	for d := 0; d < a.dim; d++ {
		b.deltaSum[d] += fSign * vec[d]
	}
	return nil
}

// Merge folds another PlanDeltaAccumulator into a.
func (a *PlanDeltaAccumulator) Merge(other *PlanDeltaAccumulator) error {
	if other == nil || len(other.buckets) == 0 {
		return nil
	}
	if a.dim != other.dim || a.metricType != other.metricType {
		return merr.WrapErrDataIntegrityMsg("cannot merge incompatible PlanDeltaAccumulators")
	}
	for key, ob := range other.buckets {
		b := a.buckets[key]
		if b == nil {
			b = &deltaBucket{deltaSum: make([]float64, a.dim)}
			a.buckets[key] = b
		}
		b.deltaN += ob.deltaN
		for d := 0; d < a.dim; d++ {
			b.deltaSum[d] += ob.deltaSum[d]
		}
	}
	return nil
}

// BuildRows materializes all non-zero net delta buckets sorted strictly ascending by (group_id, cluster_local_id).
// All-zero buckets (delta_n == 0 && delta_norm == 0) are omitted.
func (a *PlanDeltaAccumulator) BuildRows() []DeltaParquetRow {
	if a == nil || len(a.buckets) == 0 {
		return nil
	}
	rows := make([]DeltaParquetRow, 0, len(a.buckets))
	for key, b := range a.buckets {
		norm := ScaledL2NormFP64(b.deltaSum)
		if b.deltaN == 0 && norm == 0 {
			continue
		}
		dir := make([]float32, a.dim)
		if norm > 0 {
			inv := 1.0 / norm
			for d := 0; d < a.dim; d++ {
				u := b.deltaSum[d] * inv
				if u > 1.0 {
					u = 1.0
				} else if u < -1.0 {
					u = -1.0
				}
				dir[d] = float32(u)
			}
		}
		rows = append(rows, DeltaParquetRow{
			GroupID:        key.GroupID,
			ClusterLocalID: key.ClusterID,
			DeltaN:         b.deltaN,
			DeltaNorm:      norm,
			DeltaCentroid:  dir,
		})
	}
	slices.SortFunc(rows, func(x, y DeltaParquetRow) int {
		if c := cmp.Compare(x.GroupID, y.GroupID); c != 0 {
			return c
		}
		return cmp.Compare(x.ClusterLocalID, y.ClusterLocalID)
	})
	return rows
}
