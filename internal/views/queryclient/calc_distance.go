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
	"context"
	"encoding/json"
	"math"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/internal/views/queryclient/plan"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const CalcDistanceKey = "calc_distance"

// Resolution is attempt-local. An invalidated view must resolve the vector
// again against the replacement binding without modifying the caller's input.
type calcDistanceSpec struct {
	CalcDistanceRequest
	vectorField   *schemapb.FieldSchema
	refVector     []byte
	refVectorType schemapb.DataType
	dim           int64
}

func (t *queryCompiler) prepareCalcDistanceSpec() error {
	req := t.req.CalcDistance
	if req == nil {
		return nil
	}
	if len(t.Aggregates) > 0 || len(t.req.GroupBy) > 0 {
		return merr.WrapErrParameterInvalidMsg("%s is not supported with aggregation or group_by", CalcDistanceKey)
	}
	if req.OutputName == "" {
		return merr.WrapErrParameterInvalidMsg("%s requires output_name", CalcDistanceKey)
	}
	if (len(req.Vector) == 0) == (req.Expression == "") {
		return merr.WrapErrParameterInvalidMsg("%s requires exactly one vector or expression", CalcDistanceKey)
	}
	spec := &calcDistanceSpec{CalcDistanceRequest: *req}
	if err := t.parseCalcDistanceVector(spec); err != nil {
		return err
	}
	t.distance = spec
	return t.applyCalcDistanceToPlan(spec)
}

// applyCalcDistanceToPlan writes the calc_distance spec into the query plan and
// injects the target vector field into the output field ids so segcore fetches
// its raw data for the QueryNode-side distance computation.
func (t *queryCompiler) applyCalcDistanceToPlan(spec *calcDistanceSpec) error {
	fieldID := spec.vectorField.GetFieldID()

	// inject the vector field into the plan's output field ids (deduplicated)
	// so segcore fetches its raw data. The RetrieveRequest's OutputFieldsId is
	// intentionally left untouched: the QueryNode uses it to decide whether the
	// user requested the vector field (keep it) or only calc_distance needs it
	// (drop after computing).
	found := false
	for _, id := range t.plan.OutputFieldIds {
		if id == fieldID {
			found = true
			break
		}
	}
	if !found {
		t.plan.OutputFieldIds = append(t.plan.OutputFieldIds, fieldID)
	}

	// validate the user-provided output column name against the query's final
	// output column set: explicit schema/user-requested fields, the requested
	// dynamic-field keys (a $meta key would otherwise collide after the SDK
	// unpacks $meta), and the primary key field (always present in the output
	// even when not listed in output_fields). A collision would emit two columns
	// with the same name, which no SDK can reconstruct, so it is rejected.
	taken := make(map[string]bool, len(t.OutputFields)+len(t.Fields)+len(t.DynamicFields))
	for _, name := range t.OutputFields {
		taken[name] = true
	}
	for _, name := range t.Fields {
		taken[name] = true
	}
	for _, name := range t.DynamicFields {
		taken[name] = true
	}
	for _, field := range t.schema.GetFields() {
		if field.GetIsPrimaryKey() {
			taken[field.GetName()] = true
		}
	}
	// The target vector field is dropped from the result when the user does not
	// list it in output_fields (its column is consumed for scoring), but a
	// distance column named after it would still collide semantically: callers
	// see a Float32 column with the vector field's name and mistake it for raw
	// vectors.
	taken[spec.vectorField.GetName()] = true
	if taken[spec.OutputName] {
		return merr.WrapErrParameterInvalidMsg("%s.output_name %s conflicts with an existing output field name", CalcDistanceKey, spec.OutputName)
	}

	query := t.plan.GetQuery()
	query.CalcDistance = &planpb.CalcDistanceSpec{
		ReturnDistance:     true,
		MetricType:         spec.MetricType,
		VectorFieldId:      fieldID,
		DistanceOutputName: spec.OutputName,
		RefVectorType:      spec.refVectorType,
		// reference vector in its canonical byte encoding for the field's type
		RefVectors: [][]byte{spec.refVector},
	}
	return nil
}

// parseCalcDistanceVector validates both forms without reading data. Only
// literal vectors are available until the reference scan finishes.
func (t *queryCompiler) parseCalcDistanceVector(spec *calcDistanceSpec) error {
	// find and validate the target vector field
	var vectorField *schemapb.FieldSchema
	for _, field := range t.schema.GetFields() {
		if field.GetName() == spec.FieldName {
			vectorField = field
			break
		}
	}
	if vectorField == nil {
		return merr.WrapErrParameterInvalidMsg("%s.field %s does not exist", CalcDistanceKey, spec.FieldName)
	}
	if !isSupportedCalcDistanceVectorType(vectorField.GetDataType()) {
		return merr.WrapErrParameterInvalidMsg("%s.field %s has unsupported vector type %s",
			CalcDistanceKey, spec.FieldName, vectorField.GetDataType().String())
	}
	// sparse vectors carry their own dimension per row; only fixed-dimension
	// dense types have a schema dim to validate the reference against
	var (
		dim int64
		err error
	)
	if vectorField.GetDataType() != schemapb.DataType_SparseFloatVector {
		dim, err = typeutil.GetDim(vectorField)
		if err != nil {
			return merr.Combine(merr.Wrapf(err, "%s.field %s dimension resolution failed", CalcDistanceKey, spec.FieldName), merr.ErrParameterInvalid)
		}
		if dim <= 0 {
			return merr.WrapErrParameterInvalidMsg("%s.field %s has invalid dimension %d", CalcDistanceKey, spec.FieldName, dim)
		}
	}

	metricType, err := validateMetricTypeForVector(spec.MetricType, vectorField.GetDataType())
	if err != nil {
		return err
	}
	spec.MetricType = metricType
	spec.vectorField = vectorField
	spec.refVectorType = vectorField.GetDataType()

	spec.dim = dim
	if spec.Expression != "" {
		return nil
	}
	spec.refVector, err = encodeCalcDistanceVector(spec.Vector, spec.refVectorType, dim)
	if err != nil {
		return err
	}
	return spec.validateReference(spec.refVector)
}

func (spec *calcDistanceSpec) validateReference(vector []byte) error {
	// validate the byte length against the expected encoding of the field type
	if expected, fixed := expectedRefVectorBytesLen(spec.refVectorType, spec.dim); fixed && int64(len(vector)) != expected {
		return merr.WrapErrParameterInvalidMsg("%s.vector dimension does not match field %s: got %d bytes, want %d",
			CalcDistanceKey, spec.FieldName, len(vector), expected)
	}
	// An empty canonical encoding IS the valid all-zero sparse vector (the
	// dense types above always decode to a non-empty payload because dim > 0),
	// so the empty-vector check applies only to the fixed-dimension types.
	if spec.refVectorType != schemapb.DataType_SparseFloatVector && len(vector) == 0 {
		return merr.WrapErrParameterInvalidMsg("%s.vector must not be an empty vector", CalcDistanceKey)
	}
	// a reference vector containing NaN/Inf would poison the whole distance
	// column regardless of metric; reject it up front
	if err := validateRefVectorValues(vector, spec.refVectorType); err != nil {
		return err
	}
	// a zero-norm dense reference vector would produce NaN for every row under
	// COSINE (CosineImplPure divides by sqrt(normA*normB)); reject it up front
	// so the caller gets an explicit error instead of a silent all-NaN column
	if spec.MetricType == metric.COSINE {
		if err := validateCosineRefVector(vector, spec.refVectorType); err != nil {
			return err
		}
	}
	return nil
}

// validateRefVectorValues rejects a reference vector containing NaN or Inf
// values, which would otherwise poison the entire distance column. Float16 and
// BFloat16 are decoded for the check (a large finite float32 becomes Inf when
// narrowed to half precision). Int8 has no NaN representation, and sparse and
// binary vectors have no NaN concept, so they need no check.
func validateRefVectorValues(refVector []byte, dataType schemapb.DataType) error {
	switch dataType {
	case schemapb.DataType_FloatVector:
		for _, v := range typeutil.BytesToFloat32Vector(refVector) {
			if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
				return merr.WrapErrParameterInvalidMsg("%s.vector contains NaN or Inf values, which are not allowed", CalcDistanceKey)
			}
		}
	case schemapb.DataType_Float16Vector:
		for _, v := range typeutil.Float16BytesToFloat32Vector(refVector) {
			if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
				return merr.WrapErrParameterInvalidMsg("%s.vector contains NaN or Inf values (float16), which are not allowed", CalcDistanceKey)
			}
		}
	case schemapb.DataType_BFloat16Vector:
		for _, v := range typeutil.BFloat16BytesToFloat32Vector(refVector) {
			if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
				return merr.WrapErrParameterInvalidMsg("%s.vector contains NaN or Inf values (bfloat16), which are not allowed", CalcDistanceKey)
			}
		}
	}
	return nil
}

// validateCosineRefVector rejects a zero-norm reference vector for COSINE.
// Sparse rows already return 0 for zero norms (SparseCosineImpl) and binary
// vectors are metric-restricted to HAMMING/JACCARD, so only dense float-like
// types need the check.
func validateCosineRefVector(refVector []byte, dataType schemapb.DataType) error {
	switch dataType {
	case schemapb.DataType_FloatVector:
		for _, v := range typeutil.BytesToFloat32Vector(refVector) {
			if v != 0 {
				return nil
			}
		}
	case schemapb.DataType_Int8Vector:
		for _, b := range refVector {
			if int8(b) != 0 {
				return nil
			}
		}
	case schemapb.DataType_Float16Vector:
		for _, v := range typeutil.Float16BytesToFloat32Vector(refVector) {
			if v != 0 {
				return nil
			}
		}
	case schemapb.DataType_BFloat16Vector:
		for _, v := range typeutil.BFloat16BytesToFloat32Vector(refVector) {
			if v != 0 {
				return nil
			}
		}
	default:
		// sparse / binary: handled by their own metric semantics
		return nil
	}
	return merr.WrapErrParameterInvalidMsg("%s.vector has zero norm, which is not allowed with metric_type COSINE", CalcDistanceKey)
}

// isSupportedCalcDistanceVectorType reports whether the vector field type can
// be a calc_distance target.
func isSupportedCalcDistanceVectorType(dataType schemapb.DataType) bool {
	switch dataType {
	case schemapb.DataType_FloatVector,
		schemapb.DataType_BinaryVector,
		schemapb.DataType_Float16Vector,
		schemapb.DataType_BFloat16Vector,
		schemapb.DataType_Int8Vector,
		schemapb.DataType_SparseFloatVector:
		return true
	}
	return false
}

// expectedRefVectorBytesLen returns the byte length of the canonical reference
// vector encoding for a fixed-dimension field type. The bool is false for
// variable-dimension types (sparse), where no length check applies.
func expectedRefVectorBytesLen(dataType schemapb.DataType, dim int64) (int64, bool) {
	switch dataType {
	case schemapb.DataType_FloatVector:
		return dim * 4, true
	case schemapb.DataType_BinaryVector:
		return dim / 8, true
	case schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
		return dim * 2, true
	case schemapb.DataType_Int8Vector:
		return dim, true
	case schemapb.DataType_SparseFloatVector:
		return 0, false
	}
	return 0, false
}

// encodeCalcDistanceVector interprets the raw JSON direct-vector input according
// to the target field's data type and returns the canonical byte encoding stored
// in the plan and consumed by the QueryNode.
func encodeCalcDistanceVector(input json.RawMessage, dataType schemapb.DataType, dim int64) ([]byte, error) {
	switch dataType {
	case schemapb.DataType_FloatVector:
		var data []float32
		if err := json.Unmarshal(input, &data); err != nil {
			return nil, merr.Combine(merr.Wrapf(err, "%s.vector must be a JSON array of numbers", CalcDistanceKey), merr.ErrParameterInvalid)
		}
		if len(data) != int(dim) {
			return nil, merr.WrapErrParameterInvalidMsg("%s.vector dimension %d does not match field dimension %d", CalcDistanceKey, len(data), dim)
		}
		return typeutil.Float32ArrayToBytes(data), nil
	case schemapb.DataType_Int8Vector:
		var data []int8
		if err := json.Unmarshal(input, &data); err != nil {
			return nil, merr.Combine(merr.Wrapf(err, "%s.vector must be a JSON array of integers for an int8 vector field", CalcDistanceKey), merr.ErrParameterInvalid)
		}
		if len(data) != int(dim) {
			return nil, merr.WrapErrParameterInvalidMsg("%s.vector dimension %d does not match field dimension %d", CalcDistanceKey, len(data), dim)
		}
		return typeutil.Int8ArrayToBytes(data), nil
	case schemapb.DataType_Float16Vector:
		var data []float32
		if err := json.Unmarshal(input, &data); err != nil {
			return nil, merr.Combine(merr.Wrapf(err, "%s.vector must be a JSON array of numbers for a float16 vector field", CalcDistanceKey), merr.ErrParameterInvalid)
		}
		if len(data) != int(dim) {
			return nil, merr.WrapErrParameterInvalidMsg("%s.vector dimension %d does not match field dimension %d", CalcDistanceKey, len(data), dim)
		}
		return typeutil.Float32ArrayToFloat16Bytes(data), nil
	case schemapb.DataType_BFloat16Vector:
		var data []float32
		if err := json.Unmarshal(input, &data); err != nil {
			return nil, merr.Combine(merr.Wrapf(err, "%s.vector must be a JSON array of numbers for a bfloat16 vector field", CalcDistanceKey), merr.ErrParameterInvalid)
		}
		if len(data) != int(dim) {
			return nil, merr.WrapErrParameterInvalidMsg("%s.vector dimension %d does not match field dimension %d", CalcDistanceKey, len(data), dim)
		}
		return typeutil.Float32ArrayToBFloat16Bytes(data), nil
	case schemapb.DataType_BinaryVector:
		if dim%8 != 0 {
			return nil, merr.WrapErrParameterInvalidMsg("%s.field dimension %d is not a multiple of 8 for a binary vector field", CalcDistanceKey, dim)
		}
		var data []int
		if err := json.Unmarshal(input, &data); err != nil {
			return nil, merr.Combine(merr.Wrapf(err, "%s.vector must be a JSON array of byte values (0-255) for a binary vector field", CalcDistanceKey), merr.ErrParameterInvalid)
		}
		if len(data) != int(dim/8) {
			return nil, merr.WrapErrParameterInvalidMsg("%s.vector byte count %d does not match field byte count %d", CalcDistanceKey, len(data), dim/8)
		}
		ref := make([]byte, len(data))
		for i, v := range data {
			if v < 0 || v > 255 {
				return nil, merr.WrapErrParameterInvalidMsg("%s.vector element %d is out of range [0, 255] for a binary vector field", CalcDistanceKey, i)
			}
			ref[i] = byte(v)
		}
		return ref, nil
	case schemapb.DataType_SparseFloatVector:
		if len(input) > 0 && input[0] == '{' {
			row, err := typeutil.CreateSparseFloatRowFromJSON(input)
			if err != nil {
				return nil, merr.Combine(merr.Wrapf(err, "%s.vector must be a sparse vector JSON object ({\"indices\":[...],\"values\":[...]} or {\"1\":0.1,...})", CalcDistanceKey), merr.ErrParameterInvalid)
			}
			return row, nil
		}
		var pairs []struct {
			Index uint32  `json:"index"`
			Value float32 `json:"value"`
		}
		if err := json.Unmarshal(input, &pairs); err != nil {
			return nil, merr.Combine(merr.Wrapf(err, "%s.vector must be a JSON array of {\"index\":...,\"value\":...} pairs for a sparse vector field", CalcDistanceKey), merr.ErrParameterInvalid)
		}
		indices := make([]uint32, len(pairs))
		values := make([]float32, len(pairs))
		for i, p := range pairs {
			indices[i] = p.Index
			values[i] = p.Value
		}
		indices, values = typeutil.SortSparseFloatRow(indices, values)
		row := typeutil.CreateSparseFloatRow(indices, values)
		if err := typeutil.ValidateSparseFloatRows(row); err != nil {
			return nil, merr.Combine(merr.Wrapf(err, "%s.vector is not a valid sparse vector", CalcDistanceKey), merr.ErrParameterInvalid)
		}
		return row, nil
	default:
		return nil, merr.WrapErrParameterInvalidMsg("%s.field has unsupported vector type %s", CalcDistanceKey, dataType.String())
	}
}

func (q *queryCompiler) distanceLookup(b *boundRead) plan.LogicalLookup {
	d := q.distance
	return plan.LogicalLookup{
		Purpose: plan.LookupCalcDistanceRef, DBName: b.DBName, CollectionName: q.req.CollectionName,
		Expr: d.Expression, PrimaryField: q.pk, TargetField: d.FieldName,
		OutputFields: []string{d.FieldName}, Username: q.req.Username,
		CalcDistance: &plan.CalcDistanceLookupSpec{FieldName: d.FieldName, MetricType: d.MetricType, OutputName: d.OutputName},
	}
}

// The reference scan inherits the main scan's partition selection. Its own
// predicate never widens that selection or initiates another read loop.
func (q *queryCompiler) referencePlan(ctx context.Context, b *boundRead, lookup *plan.LogicalLookup) (frame.CompiledQueryPlan, error) {
	ref := queryCompiler{req: &QueryRequest{
		ReadRequest: ReadRequest{
			DBName: lookup.DBName, CollectionName: lookup.CollectionName,
			OutputFields: lookup.OutputFields, Timezone: q.timezone, Wire: WireOptions{Raw: true},
		},
		Filter: Filter{Expr: lookup.Expr}, Limit: 2, Username: lookup.Username,
	}}
	if err := ref.prepare(ctx, &CollectionMetadata{Schema: q.schema}); err != nil {
		return frame.CompiledQueryPlan{}, err
	}
	request, err := ref.compile(ctx, b, nil)
	return frame.CompiledQueryPlan{Request: request}, err
}

func (q *queryCompiler) extractCalcDistanceRef(ctx context.Context, lookup *plan.LogicalLookup, batch *frame.QueryBatch) ([]byte, error) {
	d := q.distance
	result, err := nodes.ReduceRetainedRequery(ctx, batch, frame.QueryWireSpec{
		OutputFieldIDs: []int64{d.vectorField.GetFieldID()}, OutputFields: lookup.OutputFields,
		CollectionName: lookup.CollectionName, PrimaryFieldName: lookup.PrimaryField.GetName(),
	})
	if err != nil {
		return nil, err
	}
	vector, err := extractExpressionVector(result.Result, d.vectorField.GetFieldID(), lookup.TargetField, d.dim)
	if err != nil {
		return nil, err
	}
	return vector, d.validateReference(vector)
}

func extractExpressionVector(queryResult *milvuspb.QueryResults, fieldID int64, outputField string, dim int64) ([]byte, error) {
	if err := merr.Error(queryResult.GetStatus()); err != nil {
		return nil, err
	}
	var vec []byte
	var fieldType schemapb.DataType
	// a nullable vector field returns compact data (valid rows only): an
	// expression matching only NULL rows yields an empty payload but a
	// ValidData bitmap still reporting the matched rows. matchedNullRows turns
	// that into a "matched a null row" error instead of a misleading
	// "matched no rows". A nullable field matching more than one row (some
	// NULL, some not) exposes a payload smaller than the logical row count, so
	// matchedMultipleRows records the logical count for the exactly-one check.
	matchedNullRows := false
	matchedMultipleRows := false
	found := false
	for _, fd := range queryResult.GetFieldsData() {
		if fd.GetFieldId() == fieldID {
			found = true
			fieldType = fd.GetType()
			validData := typeutil.GetFieldDataValidData(fd)
			validCount := 0
			for _, v := range validData {
				if v {
					validCount++
				}
			}
			matchedNullRows = len(validData) > 0 && validCount == 0
			matchedMultipleRows = len(validData) > 1
			switch fieldType {
			case schemapb.DataType_FloatVector:
				vec = typeutil.Float32ArrayToBytes(fd.GetVectors().GetFloatVector().GetData())
			case schemapb.DataType_BinaryVector:
				vec = fd.GetVectors().GetBinaryVector()
			case schemapb.DataType_Float16Vector:
				vec = fd.GetVectors().GetFloat16Vector()
			case schemapb.DataType_BFloat16Vector:
				vec = fd.GetVectors().GetBfloat16Vector()
			case schemapb.DataType_Int8Vector:
				vec = fd.GetVectors().GetInt8Vector()
			case schemapb.DataType_SparseFloatVector:
				contents := fd.GetVectors().GetSparseFloatVector().GetContents()
				switch len(contents) {
				case 0:
					if matchedNullRows {
						return nil, merr.WrapErrParameterInvalidMsg("%s.vector expression matched a row whose %s vector is null", CalcDistanceKey, outputField)
					}
					return nil, merr.WrapErrParameterInvalidMsg("%s.vector expression matched no rows", CalcDistanceKey)
				case 1:
					vec = contents[0]
				default:
					return nil, merr.WrapErrParameterInvalidMsg("%s.vector expression must resolve to a single sparse vector row", CalcDistanceKey)
				}
			}
			break
		}
	}
	if !found {
		return nil, merr.WrapErrServiceInternalMsg("%s.vector expression query did not return the vector field %s", CalcDistanceKey, outputField)
	}
	// verify the expression matched exactly one row: for fixed-dim types the
	// payload must equal exactly one row's bytes (0 rows and >1 rows get clear
	// errors); the sparse row count is checked during extraction above.
	if expected, fixed := expectedRefVectorBytesLen(fieldType, dim); fixed && int64(len(vec)) != expected {
		if len(vec) == 0 {
			if matchedNullRows {
				return nil, merr.WrapErrParameterInvalidMsg("%s.vector expression matched a row whose %s vector is null", CalcDistanceKey, outputField)
			}
			return nil, merr.WrapErrParameterInvalidMsg("%s.vector expression matched no rows", CalcDistanceKey)
		}
		return nil, merr.WrapErrParameterInvalidMsg("%s.vector expression must match exactly one vector", CalcDistanceKey)
	}
	// a nullable field reports the logical matched-row count in ValidData; when
	// more than one row matched but the compact payload exposed a single valid
	// row, the payload-length check above could not tell them apart.
	if matchedMultipleRows && len(vec) > 0 {
		return nil, merr.WrapErrParameterInvalidMsg("%s.vector expression must match exactly one vector", CalcDistanceKey)
	}
	return vec, nil
}

// validateMetricTypeForVector returns the upper-cased metric if supported for
// the given vector field type, else an error. The supported set follows the
// brute-force computable metrics of each vector family.
func validateMetricTypeForVector(metricType string, dataType schemapb.DataType) (string, error) {
	var supported []string
	switch dataType {
	case schemapb.DataType_BinaryVector:
		supported = []string{metric.HAMMING, metric.JACCARD}
	case schemapb.DataType_SparseFloatVector:
		// knowhere's sparse search supports only IP (and BM25, which is a text
		// relevance score, not a vector distance); calc_distance follows that
		// scope and does not invent a sparse COSINE.
		supported = []string{metric.IP}
	default:
		// dense float-like families: FloatVector, Float16, BFloat16, Int8
		supported = []string{metric.L2, metric.IP, metric.COSINE}
	}
	m := strings.ToUpper(metricType)
	for _, s := range supported {
		if m == s {
			return m, nil
		}
	}
	return "", merr.WrapErrParameterInvalidMsg("%s metric_type %s is not supported for vector field type %s, only %v for now",
		CalcDistanceKey, metricType, dataType.String(), supported)
}
