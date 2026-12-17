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

package queryclient

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func calcSchema(s *schemapb.CollectionSchema) *schemautil.SchemaInfo {
	info, err := schemautil.NewSchemaInfo(s)
	if err != nil {
		panic(err)
	}
	return info
}

func TestEncodeCalcDistanceVector(t *testing.T) {
	t.Run("float", func(t *testing.T) {
		got, err := encodeCalcDistanceVector([]byte(`[1,2,3,4]`), schemapb.DataType_FloatVector, 4)
		require.NoError(t, err)
		assert.Equal(t, typeutil.Float32ArrayToBytes([]float32{1, 2, 3, 4}), got)
		_, err = encodeCalcDistanceVector([]byte(`[1,2]`), schemapb.DataType_FloatVector, 4)
		require.Error(t, err)
	})

	t.Run("int8", func(t *testing.T) {
		got, err := encodeCalcDistanceVector([]byte(`[1,-2,3,4]`), schemapb.DataType_Int8Vector, 4)
		require.NoError(t, err)
		assert.Equal(t, typeutil.Int8ArrayToBytes([]int8{1, -2, 3, 4}), got)
		_, err = encodeCalcDistanceVector([]byte(`[1.5]`), schemapb.DataType_Int8Vector, 1)
		require.Error(t, err)
	})

	t.Run("float16", func(t *testing.T) {
		got, err := encodeCalcDistanceVector([]byte(`[1,2]`), schemapb.DataType_Float16Vector, 2)
		require.NoError(t, err)
		assert.Equal(t, typeutil.Float32ArrayToFloat16Bytes([]float32{1, 2}), got)
	})

	t.Run("bfloat16", func(t *testing.T) {
		got, err := encodeCalcDistanceVector([]byte(`[1,2]`), schemapb.DataType_BFloat16Vector, 2)
		require.NoError(t, err)
		assert.Equal(t, typeutil.Float32ArrayToBFloat16Bytes([]float32{1, 2}), got)
	})

	t.Run("binary", func(t *testing.T) {
		got, err := encodeCalcDistanceVector([]byte(`[0,255,1]`), schemapb.DataType_BinaryVector, 24)
		require.NoError(t, err)
		assert.Equal(t, []byte{0x00, 0xff, 0x01}, got)
		_, err = encodeCalcDistanceVector([]byte(`[0,256]`), schemapb.DataType_BinaryVector, 16)
		require.Error(t, err)
		_, err = encodeCalcDistanceVector([]byte(`[0,1]`), schemapb.DataType_BinaryVector, 24)
		require.Error(t, err)
		_, err = encodeCalcDistanceVector([]byte(`[0,1]`), schemapb.DataType_BinaryVector, 12)
		require.Error(t, err)
	})

	t.Run("sparse object", func(t *testing.T) {
		got, err := encodeCalcDistanceVector([]byte(`{"1":0.5,"0":0.1}`), schemapb.DataType_SparseFloatVector, 0)
		require.NoError(t, err)
		indices, values := typeutil.SortSparseFloatRow([]uint32{0, 1}, []float32{0.1, 0.5})
		assert.Equal(t, typeutil.CreateSparseFloatRow(indices, values), got)
	})

	t.Run("sparse pairs", func(t *testing.T) {
		got, err := encodeCalcDistanceVector([]byte(`[{"index":1,"value":0.5},{"index":0,"value":0.1}]`), schemapb.DataType_SparseFloatVector, 0)
		require.NoError(t, err)
		indices, values := typeutil.SortSparseFloatRow([]uint32{1, 0}, []float32{0.5, 0.1})
		assert.Equal(t, typeutil.CreateSparseFloatRow(indices, values), got)
		_, err = encodeCalcDistanceVector([]byte(`[1,2,3]`), schemapb.DataType_SparseFloatVector, 0)
		require.Error(t, err)
	})
}

func TestValidateMetricTypeForVector(t *testing.T) {
	require.NoError(t, func() error {
		_, err := validateMetricTypeForVector("l2", schemapb.DataType_FloatVector)
		return err
	}())
	for _, dt := range []schemapb.DataType{
		schemapb.DataType_FloatVector, schemapb.DataType_Int8Vector,
		schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector,
	} {
		for _, m := range []string{"L2", "IP", "COSINE"} {
			got, err := validateMetricTypeForVector(m, dt)
			require.NoError(t, err, "%s/%s", dt, m)
			assert.Equal(t, m, got)
		}
		_, err := validateMetricTypeForVector("HAMMING", dt)
		require.Error(t, err)
	}
	for _, m := range []string{"HAMMING", "JACCARD"} {
		got, err := validateMetricTypeForVector(m, schemapb.DataType_BinaryVector)
		require.NoError(t, err)
		assert.Equal(t, m, got)
	}
	_, err := validateMetricTypeForVector("L2", schemapb.DataType_BinaryVector)
	require.Error(t, err)
	got, err := validateMetricTypeForVector("IP", schemapb.DataType_SparseFloatVector)
	require.NoError(t, err)
	assert.Equal(t, "IP", got)
	for _, m := range []string{"L2", "COSINE"} {
		_, err = validateMetricTypeForVector(m, schemapb.DataType_SparseFloatVector)
		require.Error(t, err)
	}
}

func TestValidateCosineRefVector(t *testing.T) {
	require.Error(t, validateCosineRefVector(typeutil.Float32ArrayToBytes([]float32{0, 0}), schemapb.DataType_FloatVector))
	require.NoError(t, validateCosineRefVector(typeutil.Float32ArrayToBytes([]float32{0, 1}), schemapb.DataType_FloatVector))
	require.NoError(t, validateCosineRefVector(typeutil.Int8ArrayToBytes([]int8{0, 1}), schemapb.DataType_Int8Vector))
	require.Error(t, validateCosineRefVector(typeutil.Int8ArrayToBytes([]int8{0, 0}), schemapb.DataType_Int8Vector))
	// sparse and binary are handled by their own metric semantics
	require.NoError(t, validateCosineRefVector([]byte{1}, schemapb.DataType_SparseFloatVector))
	require.NoError(t, validateCosineRefVector([]byte{0}, schemapb.DataType_BinaryVector))
}

func TestIsSupportedCalcDistanceVectorType(t *testing.T) {
	for _, dt := range []schemapb.DataType{
		schemapb.DataType_FloatVector, schemapb.DataType_Int8Vector,
		schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector,
		schemapb.DataType_BinaryVector, schemapb.DataType_SparseFloatVector,
	} {
		assert.True(t, isSupportedCalcDistanceVectorType(dt), dt.String())
	}
	assert.False(t, isSupportedCalcDistanceVectorType(schemapb.DataType_Array))
	assert.False(t, isSupportedCalcDistanceVectorType(schemapb.DataType_VarChar))
}

func TestResolveCalcDistance_DirectVector(t *testing.T) {
	schema := calcSchema(&schemapb.CollectionSchema{
		Name: "cd",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}},
			},
		},
	})
	task := &queryCompiler{schema: schema}

	spec := &calcDistanceSpec{CalcDistanceRequest: CalcDistanceRequest{FieldName: "vec", MetricType: "L2", Vector: []byte(`[1,2,3,4]`)}}
	require.NoError(t, task.parseCalcDistanceVector(spec))
	assert.Equal(t, schemapb.DataType_FloatVector, spec.refVectorType)
	assert.Equal(t, typeutil.Float32ArrayToBytes([]float32{1, 2, 3, 4}), spec.refVector)
	assert.NotNil(t, spec.vectorField)
	assert.Equal(t, metric.L2, spec.MetricType)

	// zero-norm reference with COSINE is rejected
	spec = &calcDistanceSpec{CalcDistanceRequest: CalcDistanceRequest{FieldName: "vec", MetricType: "COSINE", Vector: []byte(`[0,0,0,0]`)}}
	require.Error(t, task.parseCalcDistanceVector(spec))

	// dimension mismatch
	spec = &calcDistanceSpec{CalcDistanceRequest: CalcDistanceRequest{FieldName: "vec", MetricType: "L2", Vector: []byte(`[1,2]`)}}
	require.Error(t, task.parseCalcDistanceVector(spec))

	// unknown field
	spec = &calcDistanceSpec{CalcDistanceRequest: CalcDistanceRequest{FieldName: "nope", MetricType: "L2", Vector: []byte(`[1,2,3,4]`)}}
	require.Error(t, task.parseCalcDistanceVector(spec))
}

func TestResolveCalcDistance_UnsupportedFieldType(t *testing.T) {
	schema := calcSchema(&schemapb.CollectionSchema{
		Name: "cd",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "name", DataType: schemapb.DataType_VarChar},
		},
	})
	task := &queryCompiler{schema: schema}
	spec := &calcDistanceSpec{CalcDistanceRequest: CalcDistanceRequest{FieldName: "name", MetricType: "L2", Vector: []byte(`["x"]`)}}
	require.Error(t, task.parseCalcDistanceVector(spec))
}

// TestResolveCalcDistance_SparseEmptyReference pins that an all-zero sparse
// reference vector is accepted: the empty compact encoding IS the canonical
// all-zero sparse row, so the empty-vector guard must not reject it (the guard
// applies only to fixed-dimension dense types, whose expected lengths are all
// positive).
func TestResolveCalcDistance_SparseEmptyReference(t *testing.T) {
	schema := calcSchema(&schemapb.CollectionSchema{
		Name: "cd",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
		},
	})
	task := &queryCompiler{schema: schema}

	for _, input := range []string{
		`{}`,
		`{"indices":[],"values":[]}`,
		`[]`,
	} {
		spec := &calcDistanceSpec{CalcDistanceRequest: CalcDistanceRequest{FieldName: "sparse", MetricType: "IP", Vector: []byte(input)}}
		require.NoError(t, task.parseCalcDistanceVector(spec))
		assert.Equal(t, schemapb.DataType_SparseFloatVector, spec.refVectorType)
		assert.Empty(t, spec.refVector)
		assert.Equal(t, metric.IP, spec.MetricType)
	}
}

func TestValidateRefVectorValues(t *testing.T) {
	require.NoError(t, validateRefVectorValues(
		typeutil.Float32ArrayToBytes([]float32{1, 2, 3, 4}), schemapb.DataType_FloatVector))
	require.Error(t, validateRefVectorValues(
		typeutil.Float32ArrayToBytes([]float32{1, float32(math.NaN())}), schemapb.DataType_FloatVector))
	require.Error(t, validateRefVectorValues(
		typeutil.Float32ArrayToBytes([]float32{1, float32(math.Inf(1))}), schemapb.DataType_FloatVector))
	// a large finite float32 narrows to +Inf in float16
	require.Error(t, validateRefVectorValues(
		typeutil.Float32ArrayToFloat16Bytes([]float32{1, 1e20}), schemapb.DataType_Float16Vector))
	require.Error(t, validateRefVectorValues(
		typeutil.Float32ArrayToBFloat16Bytes([]float32{1, float32(math.NaN())}), schemapb.DataType_BFloat16Vector))
	// int8 / sparse / binary carry no NaN concept
	require.NoError(t, validateRefVectorValues([]byte{1, 2}, schemapb.DataType_Int8Vector))
	require.NoError(t, validateRefVectorValues([]byte{1}, schemapb.DataType_SparseFloatVector))
	require.NoError(t, validateRefVectorValues([]byte{1}, schemapb.DataType_BinaryVector))
}

// TestResolveCalcDistance_Float16InfRejected pins the NaN/Inf validation on the
// resolve path: a large finite input becomes Inf when narrowed to float16 and
// must be rejected with an explicit error instead of yielding an all-Inf
// distance column.
func TestResolveCalcDistance_Float16InfRejected(t *testing.T) {
	schema := calcSchema(&schemapb.CollectionSchema{
		Name: "cd",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_Float16Vector,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}},
			},
		},
	})
	task := &queryCompiler{schema: schema}
	spec := &calcDistanceSpec{CalcDistanceRequest: CalcDistanceRequest{FieldName: "vec", MetricType: "L2", Vector: []byte(`[1,2,3,1e20]`)}}
	require.Error(t, task.parseCalcDistanceVector(spec))

	spec = &calcDistanceSpec{CalcDistanceRequest: CalcDistanceRequest{FieldName: "vec", MetricType: "L2", Vector: []byte(`[1,2,3,4]`)}}
	require.NoError(t, task.parseCalcDistanceVector(spec))
}

func calcDistanceTask() (*queryCompiler, *calcDistanceSpec) {
	schema := calcSchema(&schemapb.CollectionSchema{
		Name: "cd",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}},
			},
		},
	})
	var vectorField *schemapb.FieldSchema
	for _, f := range schema.GetFields() {
		if f.GetFieldID() == 101 {
			vectorField = f
		}
	}
	return &queryCompiler{
			schema: schema,
			plan: &planpb.PlanNode{Node: &planpb.PlanNode_Query{
				Query: &planpb.QueryPlanNode{},
			}},
		}, &calcDistanceSpec{
			CalcDistanceRequest: CalcDistanceRequest{FieldName: "vec", MetricType: metric.L2, OutputName: "distance"},
			refVector:           typeutil.Float32ArrayToBytes([]float32{1, 2, 3, 4}),
			refVectorType:       schemapb.DataType_FloatVector,
			vectorField:         vectorField,
		}
}

func TestApplyCalcDistanceToPlan(t *testing.T) {
	task, spec := calcDistanceTask()
	require.NoError(t, task.applyCalcDistanceToPlan(spec))

	cd := task.plan.GetQuery().GetCalcDistance()
	require.NotNil(t, cd)
	assert.True(t, cd.GetReturnDistance())
	assert.Equal(t, metric.L2, cd.GetMetricType())
	assert.Equal(t, int64(101), cd.GetVectorFieldId())
	assert.Equal(t, "distance", cd.GetDistanceOutputName())
	assert.Equal(t, schemapb.DataType_FloatVector, cd.GetRefVectorType())
	assert.Equal(t, [][]byte{typeutil.Float32ArrayToBytes([]float32{1, 2, 3, 4})}, cd.GetRefVectors())
	// the target vector field is injected into the plan output ids so segcore
	// fetches its raw data
	assert.Equal(t, []int64{101}, task.plan.GetOutputFieldIds())
	assert.Equal(t, "distance", spec.OutputName)
}

// TestApplyCalcDistanceToPlan_OutputNameConflict verifies that a user-chosen
// calc_distance.output_name colliding with the query's final output column set
// is rejected, never silently renamed.
func TestApplyCalcDistanceToPlan_OutputNameConflict(t *testing.T) {
	// a user output column with the same name is rejected
	task, spec := calcDistanceTask()
	task.OutputFields = []string{"distance"}
	require.Error(t, task.applyCalcDistanceToPlan(spec))

	// a schema field (via translatedOutputFields) with the same name is rejected
	task, spec = calcDistanceTask()
	task.Fields = []string{"distance"}
	require.Error(t, task.applyCalcDistanceToPlan(spec))

	// a non-colliding name is accepted and carried through unchanged
	task, spec = calcDistanceTask()
	task.Fields = []string{"vec"}
	require.NoError(t, task.applyCalcDistanceToPlan(spec))
	assert.Equal(t, "distance", task.plan.GetQuery().GetCalcDistance().GetDistanceOutputName())
}

func TestApplyCalcDistanceToPlan_InjectNoDuplicate(t *testing.T) {
	task, spec := calcDistanceTask()
	task.plan.OutputFieldIds = []int64{100, 101}
	require.NoError(t, task.applyCalcDistanceToPlan(spec))
	ids := task.plan.GetOutputFieldIds()
	count := 0
	for _, id := range ids {
		if id == 101 {
			count++
		}
	}
	assert.Equal(t, 1, count, "vector field id must be injected at most once")
	assert.Equal(t, []int64{100, 101}, ids)
}

// TestApplyCalcDistanceToPlan_DynamicAndPkCollision verifies that the collision
// check covers the requested dynamic-field keys ($meta keys unpacked by the
// SDK), the primary key field (always present in the output even when not
// listed in output_fields) and the target vector field's own name.
func TestApplyCalcDistanceToPlan_DynamicAndPkCollision(t *testing.T) {
	// a requested dynamic-field key literally named "distance" ($meta["distance"])
	// collides with the output name and must be rejected
	task, spec := calcDistanceTask()
	task.DynamicFields = []string{"distance"}
	require.Error(t, task.applyCalcDistanceToPlan(spec))

	// a primary-key field literally named "distance" also collides, since the
	// PK column is always present in the output even when not requested
	schema := calcSchema(&schemapb.CollectionSchema{
		Name: "cd",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "distance", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}},
			},
		},
	})
	var vectorField *schemapb.FieldSchema
	for _, f := range schema.GetFields() {
		if f.GetFieldID() == 101 {
			vectorField = f
		}
	}
	task, spec = &queryCompiler{
		schema: schema,
		plan: &planpb.PlanNode{Node: &planpb.PlanNode_Query{
			Query: &planpb.QueryPlanNode{},
		}},
	}, &calcDistanceSpec{
		CalcDistanceRequest: CalcDistanceRequest{FieldName: "vec", MetricType: metric.L2, OutputName: "distance"},
		refVector:           typeutil.Float32ArrayToBytes([]float32{1, 2, 3, 4}),
		refVectorType:       schemapb.DataType_FloatVector,
		vectorField:         vectorField,
	}
	require.Error(t, task.applyCalcDistanceToPlan(spec))

	// output_name equal to the target vector field's own name is rejected even
	// when that field is absent from output_fields: its column is dropped after
	// scoring, but a distance column named after it would make callers mistake
	// the Float32 distances for raw vectors.
	task, spec = calcDistanceTask()
	spec.OutputName = "vec"
	require.Error(t, task.applyCalcDistanceToPlan(spec))
}

func exprResults(fieldsData ...*schemapb.FieldData) *milvuspb.QueryResults {
	return &milvuspb.QueryResults{
		Status:     &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success},
		FieldsData: fieldsData,
	}
}

func vectorFieldData(dataType schemapb.DataType, vf *schemapb.VectorField) *schemapb.FieldData {
	return &schemapb.FieldData{
		Type:    dataType,
		FieldId: 101,
		Field:   &schemapb.FieldData_Vectors{Vectors: vf},
	}
}

// TestResolveExpressionVector covers the expression-form reference-vector
// resolution: 0-row / multi-row / status errors and per-type canonical byte
// extraction from the internal query result.
func TestResolveExpressionVector(t *testing.T) {
	t.Run("zero rows", func(t *testing.T) {
		_, err := extractExpressionVector(exprResults(vectorFieldData(schemapb.DataType_FloatVector, &schemapb.VectorField{
			Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{}}},
		})), 101, "vec", 4)
		require.Error(t, err)
	})

	t.Run("null row", func(t *testing.T) {
		// a nullable target field whose matched row is NULL returns compact
		// data: the ValidData bitmap still reports the matched row, but the
		// vector payload is empty. The error must say the row is null, not
		// "matched no rows".
		res := exprResults(vectorFieldData(schemapb.DataType_FloatVector, &schemapb.VectorField{
			Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{}}},
		}))
		res.FieldsData[0].ValidData = []bool{false}
		_, err := extractExpressionVector(res, 101, "vec", 4)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "is null")
	})

	t.Run("nullable multi rows one valid", func(t *testing.T) {
		// a nullable field matching two rows with one NULL: the compact payload
		// exposes a single valid row (length matches "exactly one"), but the
		// ValidData bitmap reports two logical rows, so the expression must be
		// rejected rather than silently using the sole valid row.
		res := exprResults(vectorFieldData(schemapb.DataType_FloatVector, &schemapb.VectorField{
			Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4}}},
		}))
		res.FieldsData[0].ValidData = []bool{true, false}
		_, err := extractExpressionVector(res, 101, "vec", 4)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "must match exactly one vector")
	})

	t.Run("multi rows", func(t *testing.T) {
		_, err := extractExpressionVector(exprResults(vectorFieldData(schemapb.DataType_FloatVector, &schemapb.VectorField{
			Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4, 5, 6, 7, 8}}},
		})), 101, "vec", 4)
		require.Error(t, err)
	})

	t.Run("status error", func(t *testing.T) {
		_, err := extractExpressionVector(&milvuspb.QueryResults{
			Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_UnexpectedError, Reason: "boom"},
		}, 101, "vec", 4)
		require.Error(t, err)
	})

	t.Run("float vector", func(t *testing.T) {
		got, err := extractExpressionVector(exprResults(vectorFieldData(schemapb.DataType_FloatVector, &schemapb.VectorField{
			Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4}}},
		})), 101, "vec", 4)
		require.NoError(t, err)
		assert.Equal(t, typeutil.Float32ArrayToBytes([]float32{1, 2, 3, 4}), got)
	})

	t.Run("binary vector", func(t *testing.T) {
		got, err := extractExpressionVector(exprResults(vectorFieldData(schemapb.DataType_BinaryVector, &schemapb.VectorField{
			Data: &schemapb.VectorField_BinaryVector{BinaryVector: []byte{0x0F, 0xAA}},
		})), 101, "vec", 16)
		require.NoError(t, err)
		assert.Equal(t, []byte{0x0F, 0xAA}, got)
	})

	t.Run("float16 vector", func(t *testing.T) {
		got, err := extractExpressionVector(exprResults(vectorFieldData(schemapb.DataType_Float16Vector, &schemapb.VectorField{
			Data: &schemapb.VectorField_Float16Vector{Float16Vector: []byte{1, 2, 3, 4, 5, 6, 7, 8}},
		})), 101, "vec", 4)
		require.NoError(t, err)
		assert.Equal(t, []byte{1, 2, 3, 4, 5, 6, 7, 8}, got)
	})

	t.Run("bfloat16 vector", func(t *testing.T) {
		got, err := extractExpressionVector(exprResults(vectorFieldData(schemapb.DataType_BFloat16Vector, &schemapb.VectorField{
			Data: &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: []byte{1, 2, 3, 4}},
		})), 101, "vec", 2)
		require.NoError(t, err)
		assert.Equal(t, []byte{1, 2, 3, 4}, got)
	})

	t.Run("int8 vector", func(t *testing.T) {
		got, err := extractExpressionVector(exprResults(vectorFieldData(schemapb.DataType_Int8Vector, &schemapb.VectorField{
			Data: &schemapb.VectorField_Int8Vector{Int8Vector: []byte{1, 2, 3, 4}},
		})), 101, "vec", 4)
		require.NoError(t, err)
		assert.Equal(t, []byte{1, 2, 3, 4}, got)
	})

	t.Run("sparse vector", func(t *testing.T) {
		row := typeutil.CreateSparseFloatRow([]uint32{0, 2}, []float32{1, 2})
		got, err := extractExpressionVector(exprResults(vectorFieldData(schemapb.DataType_SparseFloatVector, &schemapb.VectorField{
			Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{Contents: [][]byte{row}}},
		})), 101, "vec", 0)
		require.NoError(t, err)
		assert.Equal(t, row, got)
	})

	t.Run("dimension mismatch", func(t *testing.T) {
		_, err := extractExpressionVector(exprResults(vectorFieldData(schemapb.DataType_FloatVector, &schemapb.VectorField{
			Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2}}},
		})), 101, "vec", 4)
		require.Error(t, err)
	})
}

func TestCalcDistanceInputErrors(t *testing.T) {
	for _, kind := range []schemapb.DataType{schemapb.DataType_FloatVector, schemapb.DataType_Int8Vector, schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector, schemapb.DataType_BinaryVector} {
		t.Run(kind.String(), func(t *testing.T) {
			for _, input := range []string{"{}", "[]"} {
				_, err := encodeCalcDistanceVector([]byte(input), kind, 16)
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
			}
		})
	}
	for _, kind := range []schemapb.DataType{schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector} {
		for _, value := range []string{"[0,0]", "[0,1]"} {
			vec, err := encodeCalcDistanceVector([]byte(value), kind, 2)
			require.NoError(t, err)
			err = validateCosineRefVector(vec, kind)
			if value == "[0,0]" {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
			} else {
				require.NoError(t, err)
			}
		}
	}
	_, err := encodeCalcDistanceVector([]byte("{}"), schemapb.DataType_JSON, 0)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	_, err = encodeCalcDistanceVector([]byte(`{"indices":[1],"values":[]}`), schemapb.DataType_SparseFloatVector, 0)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestCalcDistanceReferenceValidation(t *testing.T) {
	for _, tc := range []struct {
		dim, metric, reason string
	}{
		{"invalid", "L2", "dimension resolution failed"},
		{"0", "L2", "invalid dimension 0"},
		{"2", "HAMMING", "metric_type HAMMING is not supported"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			meta := searchCollection(t, 3)
			meta.Schema.Fields[2].TypeParams[0].Value = tc.dim
			q := queryCompiler{schema: meta.Schema, req: &QueryRequest{CalcDistance: &CalcDistanceRequest{
				FieldName: "vec", MetricType: tc.metric, OutputName: "d", Expression: "id == 1",
			}}}
			err := q.prepareCalcDistanceSpec()
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, tc.reason)
		})
	}

	spec := &calcDistanceSpec{CalcDistanceRequest: CalcDistanceRequest{FieldName: "vec"}, refVectorType: schemapb.DataType_FloatVector, dim: 2}
	err := spec.validateReference(typeutil.Float32ArrayToBytes([]float32{1}))
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "got 4 bytes, want 8")
}
