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

package typeutil

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unsafe"

	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type getVariableFieldLengthPolicy int

const (
	maxPolicy    getVariableFieldLengthPolicy = 0
	avgPolicy    getVariableFieldLengthPolicy = 1
	customPolicy getVariableFieldLengthPolicy = 2
)

func getVarFieldLength(fieldSchema *schemapb.FieldSchema, policy getVariableFieldLengthPolicy) (int, error) {
	maxLength := 0
	var err error

	paramsMap := make(map[string]string)
	for _, p := range fieldSchema.TypeParams {
		paramsMap[p.Key] = p.Value
	}

	switch fieldSchema.DataType {
	case schemapb.DataType_VarChar, schemapb.DataType_Blob:
		maxLengthPerRowValue, ok := paramsMap[common.MaxLengthKey]
		if !ok {
			return 0, merr.WrapErrParameterMissingMsg("the max_length was not specified, field type is %s", fieldSchema.DataType.String())
		}
		maxLength, err = strconv.Atoi(maxLengthPerRowValue)
		if err != nil {
			return 0, err
		}
		switch policy {
		case maxPolicy:
			return maxLength, nil
		case avgPolicy:
			return maxLength / 2, nil
		case customPolicy:
			// TODO this is a hack and may not accurate, we should rely on estimate size per record
			// However we should report size and datacoord calculate based on size
			// https://github.com/milvus-io/milvus/issues/17687
			estimateLimit := GetVarCharEstimateLength()
			if maxLength > estimateLimit {
				return estimateLimit, nil
			}
			return maxLength, nil
		default:
			return 0, merr.WrapErrServiceInternalMsg("unrecognized getVariableFieldLengthPolicy %v", policy)
		}
		// Text type does not require max_length, use the same estimate as JSON/Array fields
	case schemapb.DataType_Text:
		return GetDynamicFieldEstimateLength(), nil
		// geometry field max length now consider the same as json field, which is 512 bytes
	case schemapb.DataType_Array, schemapb.DataType_JSON, schemapb.DataType_Geometry:
		return GetDynamicFieldEstimateLength(), nil
	default:
		return 0, merr.WrapErrParameterInvalidMsg("field %s is not a variable-length type", fieldSchema.DataType.String())
	}
}

// HasTextField returns whether schema contains a TEXT field.
func HasTextField(schema *schemapb.CollectionSchema) bool {
	if schema == nil {
		return false
	}
	for _, field := range schema.GetFields() {
		if field.GetDataType() == schemapb.DataType_Text {
			return true
		}
	}
	return false
}

func ValidateTextRequiresStorageV3(schema *schemapb.CollectionSchema, storageV3Enabled bool) error {
	if HasTextField(schema) && !storageV3Enabled {
		return merr.WrapErrParameterInvalidMsg("TEXT field requires StorageV3; enable common.storage.useLoonFFI")
	}
	return nil
}

// EstimateSizePerRecord returns the estimate size of a record in a collection
func EstimateSizePerRecord(schema *schemapb.CollectionSchema) (int, error) {
	return estimateSizeBy(schema, customPolicy)
}

func EstimateMaxSizePerRecord(schema *schemapb.CollectionSchema) (int, error) {
	return estimateSizeBy(schema, maxPolicy)
}

func EstimateAvgSizePerRecord(schema *schemapb.CollectionSchema) (int, error) {
	return estimateSizeBy(schema, avgPolicy)
}

func estimateSizeBy(schema *schemapb.CollectionSchema, policy getVariableFieldLengthPolicy) (int, error) {
	res := 0
	allFields := GetAllFieldSchemas(schema)
	for _, fs := range allFields {
		switch fs.DataType {
		case schemapb.DataType_Bool, schemapb.DataType_Int8:
			res++
		case schemapb.DataType_Int16:
			res += 2
		case schemapb.DataType_Int32, schemapb.DataType_Float:
			res += 4
		case schemapb.DataType_Int64, schemapb.DataType_Double, schemapb.DataType_Timestamptz:
			res += 8
		case schemapb.DataType_VarChar, schemapb.DataType_Text, schemapb.DataType_Blob, schemapb.DataType_Array, schemapb.DataType_JSON, schemapb.DataType_Geometry:
			maxLengthPerRow, err := getVarFieldLength(fs, policy)
			if err != nil {
				return 0, err
			}
			res += maxLengthPerRow
		case schemapb.DataType_BinaryVector:
			for _, kv := range fs.TypeParams {
				if kv.Key == common.DimKey {
					v, err := strconv.Atoi(kv.Value)
					if err != nil {
						return -1, err
					}
					res += v / 8
					break
				}
			}
		case schemapb.DataType_FloatVector:
			for _, kv := range fs.TypeParams {
				if kv.Key == common.DimKey {
					v, err := strconv.Atoi(kv.Value)
					if err != nil {
						return -1, err
					}
					res += v * 4
					break
				}
			}
		case schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
			for _, kv := range fs.TypeParams {
				if kv.Key == common.DimKey {
					v, err := strconv.Atoi(kv.Value)
					if err != nil {
						return -1, err
					}
					res += v * 2
					break
				}
			}
		case schemapb.DataType_SparseFloatVector:
			// TODO(SPARSE, zhengbuqian): size of sparse flaot vector
			// varies depending on the number of non-zeros. Using sparse vector
			// generated by SPLADE as reference and returning size of a sparse
			// vector with 150 non-zeros.
			res += GetSparseFloatVectorEstimateLength()
		case schemapb.DataType_Int8Vector:
			for _, kv := range fs.TypeParams {
				if kv.Key == common.DimKey {
					v, err := strconv.Atoi(kv.Value)
					if err != nil {
						return -1, err
					}
					res += v
					break
				}
			}
		case schemapb.DataType_ArrayOfVector:
			dim := 0
			for _, kv := range fs.TypeParams {
				if kv.Key == common.DimKey {
					v, err := strconv.Atoi(kv.Value)
					if err != nil {
						return -1, err
					}
					dim = v
				}
			}
			assumedArrayLen := 10
			// Estimate size based on element type
			switch fs.ElementType {
			case schemapb.DataType_FloatVector:
				res += assumedArrayLen * dim * 4
			case schemapb.DataType_BinaryVector:
				res += assumedArrayLen * (dim / 8)
			case schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
				res += assumedArrayLen * dim * 2
			case schemapb.DataType_Int8Vector:
				res += assumedArrayLen * dim
			default:
				return 0, merr.WrapErrParameterInvalidMsg("unsupported element type in VectorArray: %s", fs.ElementType.String())
			}
		}
	}
	return res, nil
}

func CalcScalarSize(column *schemapb.FieldData) int {
	res := 0
	switch column.GetType() {
	case schemapb.DataType_Bool:
		res += len(column.GetScalars().GetBoolData().GetData())
	case schemapb.DataType_Int8:
		res += len(column.GetScalars().GetIntData().GetData())
	case schemapb.DataType_Int16:
		res += len(column.GetScalars().GetIntData().GetData()) * 2
	case schemapb.DataType_Int32:
		res += len(column.GetScalars().GetIntData().GetData()) * 4
	case schemapb.DataType_Int64:
		res += len(column.GetScalars().GetLongData().GetData()) * 8
	case schemapb.DataType_Float:
		res += len(column.GetScalars().GetFloatData().GetData()) * 4
	case schemapb.DataType_Double:
		res += len(column.GetScalars().GetDoubleData().GetData()) * 8
	case schemapb.DataType_Timestamptz:
		res += len(column.GetScalars().GetTimestamptzData().GetData()) * 8
	case schemapb.DataType_VarChar, schemapb.DataType_Text:
		for _, str := range column.GetScalars().GetStringData().GetData() {
			res += len(str)
		}
	case schemapb.DataType_Array:
		for _, array := range column.GetScalars().GetArrayData().GetData() {
			res += CalcScalarSize(&schemapb.FieldData{
				Field: &schemapb.FieldData_Scalars{Scalars: array},
				Type:  column.GetScalars().GetArrayData().GetElementType(),
			})
		}
	case schemapb.DataType_JSON:
		for _, str := range column.GetScalars().GetJsonData().GetData() {
			res += len(str)
		}
	case schemapb.DataType_Geometry:
		for _, str := range column.GetScalars().GetGeometryData().GetData() {
			res += len(str)
		}
	default:
		panic("Unknown data type:" + column.Type.String())
	}
	return res
}

func calcVectorSize(column *schemapb.VectorField, vectorType schemapb.DataType) int {
	res := 0
	switch vectorType {
	case schemapb.DataType_BinaryVector:
		res += len(column.GetBinaryVector())
	case schemapb.DataType_FloatVector:
		res += len(column.GetFloatVector().Data) * 4
	case schemapb.DataType_Float16Vector:
		res += len(column.GetFloat16Vector()) * 2
	case schemapb.DataType_BFloat16Vector:
		res += len(column.GetBfloat16Vector()) * 2
	case schemapb.DataType_SparseFloatVector:
		panic("unimplemented")
	case schemapb.DataType_Int8Vector:
		res += len(column.GetInt8Vector())
	case schemapb.DataType_ArrayOfVector:
		panic("unreachable")
	default:
		panic("Unknown data type:" + vectorType.String())
	}
	return res
}

func EstimateEntitySize(fieldsData []*schemapb.FieldData, rowOffset int, fieldIdxs ...int64) (int, error) {
	res := 0
	for i, fs := range fieldsData {
		fieldIdx := int64(rowOffset)
		if i < len(fieldIdxs) {
			fieldIdx = fieldIdxs[i]
		}
		switch fs.GetType() {
		case schemapb.DataType_Bool, schemapb.DataType_Int8:
			res++
		case schemapb.DataType_Int16:
			res += 2
		case schemapb.DataType_Int32, schemapb.DataType_Float:
			res += 4
		case schemapb.DataType_Int64, schemapb.DataType_Double, schemapb.DataType_Timestamptz:
			res += 8
		case schemapb.DataType_VarChar, schemapb.DataType_Text:
			if rowOffset >= len(fs.GetScalars().GetStringData().GetData()) {
				return 0, merr.WrapErrParameterInvalidMsg("offset out range of field datas")
			}
			res += len(fs.GetScalars().GetStringData().Data[rowOffset])
		case schemapb.DataType_Array:
			if rowOffset >= len(fs.GetScalars().GetArrayData().GetData()) {
				return 0, merr.WrapErrParameterInvalidMsg("offset out range of field datas")
			}
			array := fs.GetScalars().GetArrayData().GetData()[rowOffset]
			if fs.GetScalars().GetArrayData().GetElementType() == schemapb.DataType_Array || array.GetArrayData() != nil {
				// A recursive array row no longer carries enough leaf-type
				// information in ArrayArray.element_type to derive its logical
				// byte width (Int8/Int16/Int32 all share IntArray, for example).
				// The insert splitter needs a safe wire-size estimate, so use the
				// actual protobuf size for recursive rows.
				res += proto.Size(array)
				break
			}
			res += CalcScalarSize(&schemapb.FieldData{
				Field: &schemapb.FieldData_Scalars{Scalars: array},
				Type:  fs.GetScalars().GetArrayData().GetElementType(),
			})
		case schemapb.DataType_JSON:
			if rowOffset >= len(fs.GetScalars().GetJsonData().GetData()) {
				return 0, merr.WrapErrParameterInvalidMsg("offset out range of field datas")
			}
			res += len(fs.GetScalars().GetJsonData().GetData()[rowOffset])
		case schemapb.DataType_Geometry:
			if rowOffset >= len(fs.GetScalars().GetGeometryData().GetData()) {
				return 0, merr.WrapErrParameterInvalidMsg("offset out range of field datas")
			}
			res += len(fs.GetScalars().GetGeometryData().GetData()[rowOffset])
		case schemapb.DataType_BinaryVector,
			schemapb.DataType_FloatVector,
			schemapb.DataType_Float16Vector,
			schemapb.DataType_BFloat16Vector,
			schemapb.DataType_Int8Vector,
			schemapb.DataType_SparseFloatVector:
			validData := GetFieldDataValidData(fs)
			isNullRow := len(validData) > 0 && rowOffset < len(validData) && !validData[rowOffset]
			if isNullRow {
				continue
			}
			switch fs.GetType() {
			case schemapb.DataType_BinaryVector:
				res += int(fs.GetVectors().GetDim() / 8)
			case schemapb.DataType_FloatVector:
				res += int(fs.GetVectors().GetDim() * 4)
			case schemapb.DataType_Float16Vector:
				res += int(fs.GetVectors().GetDim() * 2)
			case schemapb.DataType_BFloat16Vector:
				res += int(fs.GetVectors().GetDim() * 2)
			case schemapb.DataType_SparseFloatVector:
				vec := fs.GetVectors().GetSparseFloatVector()
				if int(fieldIdx) < len(vec.Contents) {
					res += len(vec.Contents[fieldIdx])
				}
			case schemapb.DataType_Int8Vector:
				res += int(fs.GetVectors().GetDim())
			}
		case schemapb.DataType_ArrayOfVector:
			arrayVector := fs.GetVectors().GetVectorArray()
			if int(fieldIdx) >= len(arrayVector.GetData()) {
				return 0, merr.WrapErrParameterInvalidMsg("offset out range of field datas")
			}
			res += calcVectorSize(arrayVector.GetData()[fieldIdx], arrayVector.GetElementType())
		default:
			panic("Unknown data type:" + fs.GetType().String())
		}
	}
	return res, nil
}

// SchemaHelper provides methods to get the schema of fields
type SchemaHelper struct {
	schema              *schemapb.CollectionSchema
	nameOffset          map[string]int
	idOffset            map[int64]int
	primaryKeyOffset    int
	partitionKeyOffset  int
	clusteringKeyOffset int
	dynamicFieldOffset  int
	// include sub-fields in StructArrayField
	allFields []*schemapb.FieldSchema
	timezone  string
}

// CreateSchemaHelper returns a new SchemaHelper object
func CreateSchemaHelper(schema *schemapb.CollectionSchema) (*SchemaHelper, error) {
	if schema == nil {
		return nil, merr.WrapErrParameterInvalidMsg("schema is nil")
	}

	allFields := GetAllFieldSchemas(schema)

	schemaHelper := SchemaHelper{
		schema:              schema,
		allFields:           allFields,
		nameOffset:          make(map[string]int),
		idOffset:            make(map[int64]int),
		primaryKeyOffset:    -1,
		partitionKeyOffset:  -1,
		clusteringKeyOffset: -1,
		dynamicFieldOffset:  -1,
	}
	for offset, field := range allFields {
		if _, ok := schemaHelper.nameOffset[field.Name]; ok {
			return nil, merr.WrapErrParameterInvalidMsg("duplicated fieldName: %s", field.Name)
		}
		if _, ok := schemaHelper.idOffset[field.FieldID]; ok {
			return nil, merr.WrapErrParameterInvalidMsg("duplicated fieldID: %d", field.FieldID)
		}
		schemaHelper.nameOffset[field.Name] = offset
		schemaHelper.idOffset[field.FieldID] = offset
		if field.IsPrimaryKey {
			if schemaHelper.primaryKeyOffset != -1 {
				return nil, merr.WrapErrParameterInvalidMsg("primary key is not unique")
			}
			schemaHelper.primaryKeyOffset = offset
		}

		if field.IsPartitionKey {
			if schemaHelper.partitionKeyOffset != -1 {
				return nil, merr.WrapErrParameterInvalidMsg("partition key is not unique")
			}
			schemaHelper.partitionKeyOffset = offset
		}

		if field.IsClusteringKey {
			if schemaHelper.clusteringKeyOffset != -1 {
				return nil, merr.WrapErrParameterInvalidMsg("clustering key is not unique")
			}
			schemaHelper.clusteringKeyOffset = offset
		}

		if field.IsDynamic {
			if schemaHelper.dynamicFieldOffset != -1 {
				return nil, merr.WrapErrParameterInvalidMsg("dynamic field is not unique")
			}
			schemaHelper.dynamicFieldOffset = offset
		}
	}

	found := false
	for _, kv := range schema.GetProperties() {
		if kv.Key == common.TimezoneKey {
			schemaHelper.timezone = kv.Value
			found = true
			break
		}
	}
	if !found {
		schemaHelper.timezone = common.DefaultTimezone
	}
	return &schemaHelper, nil
}

// Returns CollectionSchema.Fields without traversing StructArrayFields.
// Older schemas may store flattened children here; callers binding document
// fields must also exclude names recognized by IsStructSubField.
// The borrowed slice and field nodes must not be mutated.
func (helper *SchemaHelper) TopLevelFields() []*schemapb.FieldSchema {
	return helper.schema.GetFields()
}

// GetTimezone returns the timezone string associated with the schema.
func (helper *SchemaHelper) GetTimezone() string {
	return helper.timezone
}

// GetVersion returns the version of the collection schema used to build this helper.
func (helper *SchemaHelper) GetVersion() int32 {
	return helper.schema.GetVersion()
}

// GetPrimaryKeyField returns the schema of the primary key
func (helper *SchemaHelper) GetPrimaryKeyField() (*schemapb.FieldSchema, error) {
	if helper.primaryKeyOffset == -1 {
		return nil, merr.WrapErrParameterInvalidMsg("failed to get primary key field: no primary in schema")
	}
	return helper.allFields[helper.primaryKeyOffset], nil
}

// GetPartitionKeyField returns the schema of the partition key
func (helper *SchemaHelper) GetPartitionKeyField() (*schemapb.FieldSchema, error) {
	if helper.partitionKeyOffset == -1 {
		return nil, merr.WrapErrParameterInvalidMsg("failed to get partition key field: no partition key in schema")
	}
	return helper.allFields[helper.partitionKeyOffset], nil
}

// GetClusteringKeyField returns the schema of the clustering key.
// If not found, an error shall be returned.
func (helper *SchemaHelper) GetClusteringKeyField() (*schemapb.FieldSchema, error) {
	if helper.clusteringKeyOffset == -1 {
		return nil, merr.WrapErrParameterInvalidMsg("failed to get clustering key field: not clustering key in schema")
	}
	return helper.allFields[helper.clusteringKeyOffset], nil
}

// GetDynamicField returns the field schema of dynamic field if exists.
// if there is no dynamic field defined in schema, error will be returned.
func (helper *SchemaHelper) GetDynamicField() (*schemapb.FieldSchema, error) {
	if helper.dynamicFieldOffset == -1 {
		return nil, merr.WrapErrParameterInvalidMsg("failed to get dynamic field: no dynamic field in schema")
	}
	return helper.allFields[helper.dynamicFieldOffset], nil
}

// GetFieldFromName is used to find the schema by field name
func (helper *SchemaHelper) GetFieldFromName(fieldName string) (*schemapb.FieldSchema, error) {
	offset, ok := helper.nameOffset[fieldName]
	if !ok {
		return nil, merr.WrapErrParameterInvalidMsg("failed to get field schema by name: fieldName(%s) not found", fieldName)
	}
	return helper.allFields[offset], nil
}

// GetFieldFromNameDefaultJSON is used to find the schema by field name, if not exist, use json field
func (helper *SchemaHelper) GetFieldFromNameDefaultJSON(fieldName string) (*schemapb.FieldSchema, error) {
	offset, ok := helper.nameOffset[fieldName]
	if !ok {
		return helper.getDefaultJSONField(fieldName)
	}
	fieldSchema := helper.allFields[offset]
	return fieldSchema, nil
}

// GetUserFieldFromName resolves a user-supplied field name without exposing
// storage system columns. Internal consumers can still use GetFieldFromName.
func (helper *SchemaHelper) GetUserFieldFromName(fieldName string) (*schemapb.FieldSchema, error) {
	field, err := helper.GetFieldFromName(fieldName)
	if err != nil {
		return nil, err
	}
	if common.IsSystemField(field.GetFieldID()) {
		return nil, merr.WrapErrParameterInvalidMsg("failed to get field schema by name: fieldName(%s) not found", fieldName)
	}
	return field, nil
}

// GetUserFieldFromNameDefaultJSON keeps dynamic-key resolution for names that
// are not declared user fields, including names shared with system columns.
func (helper *SchemaHelper) GetUserFieldFromNameDefaultJSON(fieldName string) (*schemapb.FieldSchema, error) {
	if offset, ok := helper.nameOffset[fieldName]; ok {
		field := helper.allFields[offset]
		if !common.IsSystemField(field.GetFieldID()) {
			return field, nil
		}
	}
	return helper.getDefaultJSONField(fieldName)
}

func (helper *SchemaHelper) GetStructArrayFieldFromName(fieldName string) *schemapb.StructArrayFieldSchema {
	for _, field := range helper.schema.StructArrayFields {
		if field.Name == fieldName {
			return field
		}
	}
	return nil
}

// HasStructArrayField also recognizes older schemas with only flattened children.
func (helper *SchemaHelper) HasStructArrayField(name string) bool {
	if helper.GetStructArrayFieldFromName(name) != nil {
		return true
	}
	prefix := name + "["
	for _, field := range helper.schema.GetFields() {
		if strings.HasPrefix(field.GetName(), prefix) && strings.HasSuffix(field.GetName(), "]") {
			return true
		}
	}
	return false
}

func (helper *SchemaHelper) IsFieldTextMatchEnabled(fieldId int64) bool {
	field, err := helper.GetFieldFromID(fieldId)
	if err != nil {
		return false
	}
	return IsTextMatchEnabled(field)
}

func (helper *SchemaHelper) getDefaultJSONField(fieldName string) (*schemapb.FieldSchema, error) {
	for _, f := range helper.schema.GetFields() {
		if f.DataType == schemapb.DataType_JSON && f.IsDynamic {
			return f, nil
		}
	}
	return nil, merr.WrapErrParameterInvalidMsg("field %s not exist", fieldName)
}

// GetFieldFromID returns the schema of specified field
func (helper *SchemaHelper) GetFieldFromID(fieldID int64) (*schemapb.FieldSchema, error) {
	offset, ok := helper.idOffset[fieldID]
	if !ok {
		return nil, merr.WrapErrParameterInvalidMsg("fieldID(%d) not found", fieldID)
	}
	return helper.allFields[offset], nil
}

// GetVectorDimFromID returns the dimension of specified field
func (helper *SchemaHelper) GetVectorDimFromID(fieldID int64) (int, error) {
	sch, err := helper.GetFieldFromID(fieldID)
	if err != nil {
		return 0, err
	}
	if !IsVectorType(sch.DataType) {
		return 0, merr.WrapErrParameterInvalidMsg("field type = %s not has dim", schemapb.DataType_name[int32(sch.DataType)])
	}
	for _, kv := range sch.TypeParams {
		if kv.Key == common.DimKey {
			dim, err := strconv.Atoi(kv.Value)
			if err != nil {
				return 0, err
			}
			return dim, nil
		}
	}
	return 0, merr.WrapErrParameterInvalidMsg("fieldID(%d) not has dim", fieldID)
}

func (helper *SchemaHelper) GetFunctionByOutputField(field *schemapb.FieldSchema) (*schemapb.FunctionSchema, error) {
	for _, function := range helper.schema.GetFunctions() {
		for _, id := range function.GetOutputFieldIds() {
			if field.GetFieldID() == id {
				return function, nil
			}
		}
	}
	return nil, merr.WrapErrParameterInvalidMsg("function not exist")
}

// As of now, only BM25 function output field is not supported to retrieve raw field data
func (helper *SchemaHelper) CanRetrieveRawFieldData(field *schemapb.FieldSchema) bool {
	if !field.IsFunctionOutput {
		return true
	}

	f, err := helper.GetFunctionByOutputField(field)
	if err != nil {
		return false
	}

	return f.GetType() != schemapb.FunctionType_BM25
}

func (helper *SchemaHelper) GetCollectionName() string {
	return helper.schema.Name
}

func IsBinaryVectorType(dataType schemapb.DataType) bool {
	return dataType == schemapb.DataType_BinaryVector
}

func IsIntVectorType(dataType schemapb.DataType) bool {
	return dataType == schemapb.DataType_Int8Vector
}

func IsDenseFloatVectorType(dataType schemapb.DataType) bool {
	switch dataType {
	case schemapb.DataType_FloatVector, schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
		return true
	default:
		return false
	}
}

func IsArrayOfVectorType(dataType schemapb.DataType) bool {
	return dataType == schemapb.DataType_ArrayOfVector
}

// return VectorTypeSize for each dim (byte)
func VectorTypeSize(dataType schemapb.DataType) float64 {
	switch dataType {
	case schemapb.DataType_FloatVector, schemapb.DataType_SparseFloatVector:
		return 4.0
	case schemapb.DataType_BinaryVector:
		return 0.125
	case schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
		return 2.0
	case schemapb.DataType_Int8Vector:
		return 1.0
	default:
		return 0.0
	}
}

func IsSparseFloatVectorType(dataType schemapb.DataType) bool {
	return dataType == schemapb.DataType_SparseFloatVector
}

func IsFloatVectorType(dataType schemapb.DataType) bool {
	return IsDenseFloatVectorType(dataType) || IsSparseFloatVectorType(dataType)
}

func IsFixDimVectorType(dataType schemapb.DataType) bool {
	return IsBinaryVectorType(dataType) || IsDenseFloatVectorType(dataType) || IsIntVectorType(dataType)
}

// IsVectorType returns true if input is a vector type, otherwise false
func IsVectorType(dataType schemapb.DataType) bool {
	return IsBinaryVectorType(dataType) || IsFloatVectorType(dataType) || IsIntVectorType(dataType) || IsVectorArrayType(dataType)
}

func IsVectorArrayType(dataType schemapb.DataType) bool {
	return dataType == schemapb.DataType_ArrayOfVector
}

// NewEmptyArrayOfVectorRow builds a row-dense ArrayOfVector placeholder for a null row.
func NewEmptyArrayOfVectorRow(dim int64, elementType schemapb.DataType) (*schemapb.VectorField, error) {
	vf := &schemapb.VectorField{Dim: dim}
	switch elementType {
	case schemapb.DataType_FloatVector:
		vf.Data = &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{}}
	case schemapb.DataType_BinaryVector:
		vf.Data = &schemapb.VectorField_BinaryVector{BinaryVector: []byte{}}
	case schemapb.DataType_Float16Vector:
		vf.Data = &schemapb.VectorField_Float16Vector{Float16Vector: []byte{}}
	case schemapb.DataType_BFloat16Vector:
		vf.Data = &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: []byte{}}
	case schemapb.DataType_Int8Vector:
		vf.Data = &schemapb.VectorField_Int8Vector{Int8Vector: []byte{}}
	default:
		return nil, merr.WrapErrParameterInvalidMsg("unsupported ArrayOfVector element type %s", elementType)
	}
	return vf, nil
}

// IsClusteringKeyType returns true if the data type is supported as a clustering key.
// Supported scalar types: Int8, Int16, Int32, Int64, Float, Double, VarChar, String, Timestamptz.
// Supported vector types: FloatVector.
func IsClusteringKeyType(dataType schemapb.DataType) bool {
	switch dataType {
	case schemapb.DataType_Int8, schemapb.DataType_Int16,
		schemapb.DataType_Int32, schemapb.DataType_Int64,
		schemapb.DataType_Float, schemapb.DataType_Double,
		schemapb.DataType_VarChar, schemapb.DataType_String,
		schemapb.DataType_Timestamptz:
		return true
	default:
		return dataType == schemapb.DataType_FloatVector
	}
}

// IsIntegerType returns true if input is an integer type, otherwise false
func IsIntegerType(dataType schemapb.DataType) bool {
	switch dataType {
	case schemapb.DataType_Int8, schemapb.DataType_Int16,
		schemapb.DataType_Int32, schemapb.DataType_Int64:
		return true
	default:
		return false
	}
}

func IsJSONType(dataType schemapb.DataType) bool {
	return dataType == schemapb.DataType_JSON
}

func IsGeometryType(dataType schemapb.DataType) bool {
	return dataType == schemapb.DataType_Geometry
}

func IsTimestamptzType(dataType schemapb.DataType) bool {
	return dataType == schemapb.DataType_Timestamptz
}

func IsBlobType(dataType schemapb.DataType) bool {
	return dataType == schemapb.DataType_Blob
}

func HasBlobField(schema *schemapb.CollectionSchema) bool {
	for _, field := range schema.GetFields() {
		if IsBlobType(field.GetDataType()) {
			return true
		}
	}
	return false
}

func IsArrayType(dataType schemapb.DataType) bool {
	return dataType == schemapb.DataType_Array
}

// IsFloatingType returns true if input is a floating type, otherwise false
func IsFloatingType(dataType schemapb.DataType) bool {
	switch dataType {
	case schemapb.DataType_Float, schemapb.DataType_Double:
		return true
	default:
		return false
	}
}

// IsArithmetic returns true if input is of arithmetic type, otherwise false.
func IsArithmetic(dataType schemapb.DataType) bool {
	return IsIntegerType(dataType) || IsFloatingType(dataType)
}

// IsBoolType returns true if input is a bool type, otherwise false
func IsBoolType(dataType schemapb.DataType) bool {
	switch dataType {
	case schemapb.DataType_Bool:
		return true
	default:
		return false
	}
}

// IsStringType returns true if input is a varChar type, otherwise false
func IsStringType(dataType schemapb.DataType) bool {
	switch dataType {
	case schemapb.DataType_String, schemapb.DataType_VarChar, schemapb.DataType_Text:
		return true
	default:
		return false
	}
}

// IsTextType returns true if input is a TEXT type, otherwise false
// TEXT type is stored as LOB (Large Object) references in sealed segments,
// requiring special handling during search (requery pattern)
func IsTextType(dataType schemapb.DataType) bool {
	return dataType == schemapb.DataType_Text
}

func IsArrayContainStringElementType(dataType schemapb.DataType, elementType schemapb.DataType) bool {
	if IsArrayType(dataType) {
		if elementType == schemapb.DataType_String || elementType == schemapb.DataType_VarChar {
			return true
		}
	}
	return false
}

func IsVariableDataType(dataType schemapb.DataType) bool {
	return IsStringType(dataType) || IsArrayType(dataType) || IsJSONType(dataType) || IsVectorArrayType(dataType) || IsGeometryType(dataType) || IsBlobType(dataType)
}

func IsPrimitiveType(dataType schemapb.DataType) bool {
	return IsArithmetic(dataType) || IsStringType(dataType) || IsBoolType(dataType) || IsTimestamptzType(dataType)
}

// PrepareResultFieldData construct this slice fo FieldData for final result reduce
// this shall preallocate the space for field data internal slice prevent slice growing cost.
func PrepareResultFieldData(sample []*schemapb.FieldData, topK int64) []*schemapb.FieldData {
	result := make([]*schemapb.FieldData, 0, len(sample))
	for _, fieldData := range sample {
		result = append(result, PrepareFieldData(fieldData, topK, -1))
	}
	return result
}

// PrepareFieldData preallocates one destination FieldData matching fieldData's layout.
// For compact nullable vector columns, a non-negative vectorRows supplies the exact
// valid vector count to reserve without rescanning fieldData's full validity mask.
func PrepareFieldData(fieldData *schemapb.FieldData, topK, vectorRows int64) *schemapb.FieldData {
	fd := &schemapb.FieldData{
		Type:      fieldData.Type,
		FieldName: fieldData.FieldName,
		FieldId:   fieldData.FieldId,
		IsDynamic: fieldData.IsDynamic,
	}
	switch fieldType := fieldData.Field.(type) {
	case *schemapb.FieldData_Scalars:
		scalarField := fieldData.GetScalars()
		scalar := &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{},
		}
		switch fieldType.Scalars.Data.(type) {
		case *schemapb.ScalarField_BoolData:
			scalar.Scalars.Data = &schemapb.ScalarField_BoolData{
				BoolData: &schemapb.BoolArray{
					Data: make([]bool, 0, topK),
				},
			}
		case *schemapb.ScalarField_IntData:
			scalar.Scalars.Data = &schemapb.ScalarField_IntData{
				IntData: &schemapb.IntArray{
					Data: make([]int32, 0, topK),
				},
			}
		case *schemapb.ScalarField_LongData:
			scalar.Scalars.Data = &schemapb.ScalarField_LongData{
				LongData: &schemapb.LongArray{
					Data: make([]int64, 0, topK),
				},
			}
		case *schemapb.ScalarField_TimestamptzData:
			scalar.Scalars.Data = &schemapb.ScalarField_TimestamptzData{
				TimestamptzData: &schemapb.TimestamptzArray{
					Data: make([]int64, 0, topK),
				},
			}
		case *schemapb.ScalarField_FloatData:
			scalar.Scalars.Data = &schemapb.ScalarField_FloatData{
				FloatData: &schemapb.FloatArray{
					Data: make([]float32, 0, topK),
				},
			}
		case *schemapb.ScalarField_DoubleData:
			scalar.Scalars.Data = &schemapb.ScalarField_DoubleData{
				DoubleData: &schemapb.DoubleArray{
					Data: make([]float64, 0, topK),
				},
			}
		case *schemapb.ScalarField_StringData:
			scalar.Scalars.Data = &schemapb.ScalarField_StringData{
				StringData: &schemapb.StringArray{
					Data: make([]string, 0, topK),
				},
			}
		case *schemapb.ScalarField_JsonData:
			scalar.Scalars.Data = &schemapb.ScalarField_JsonData{
				JsonData: &schemapb.JSONArray{
					Data: make([][]byte, 0, topK),
				},
			}
		case *schemapb.ScalarField_GeometryData:
			scalar.Scalars.Data = &schemapb.ScalarField_GeometryData{
				GeometryData: &schemapb.GeometryArray{
					Data: make([][]byte, 0, topK),
				},
			}
		case *schemapb.ScalarField_GeometryWktData:
			scalar.Scalars.Data = &schemapb.ScalarField_GeometryWktData{
				GeometryWktData: &schemapb.GeometryWktArray{
					Data: make([]string, 0, topK),
				},
			}
		case *schemapb.ScalarField_BytesData:
			scalar.Scalars.Data = &schemapb.ScalarField_BytesData{
				BytesData: &schemapb.BytesArray{
					Data: make([][]byte, 0, topK),
				},
			}
		case *schemapb.ScalarField_MolData:
			scalar.Scalars.Data = &schemapb.ScalarField_MolData{
				MolData: &schemapb.MolArray{
					Data: make([][]byte, 0, topK),
				},
			}
		case *schemapb.ScalarField_ArrayData:
			scalar.Scalars.Data = &schemapb.ScalarField_ArrayData{
				ArrayData: &schemapb.ArrayArray{
					Data:        make([]*schemapb.ScalarField, 0, topK),
					ElementType: scalarField.GetArrayData().GetElementType(),
				},
			}
		}
		fd.Field = scalar
	case *schemapb.FieldData_Vectors:
		vectorField := fieldData.GetVectors()
		dim := vectorField.GetDim()
		// A compact nullable vector column holds a payload only for its
		// valid rows, which may be none, so reserve for the valid share
		// of the sample.
		rows := topK
		if IsCompactNullableVectorFieldData(fieldData) {
			if vectorRows >= 0 {
				rows = vectorRows
			} else {
				validData := GetFieldDataValidData(fieldData)
				valid := int64(len(validData) - lo.Count(validData, false))
				rows = (topK*valid + int64(len(validData)) - 1) / int64(len(validData))
			}
		}
		vectors := &schemapb.FieldData_Vectors{
			Vectors: &schemapb.VectorField{
				Dim: dim,
			},
		}
		switch fieldType.Vectors.Data.(type) {
		case *schemapb.VectorField_FloatVector:
			vectors.Vectors.Data = &schemapb.VectorField_FloatVector{
				FloatVector: &schemapb.FloatArray{
					Data: make([]float32, 0, dim*rows),
				},
			}
		case *schemapb.VectorField_Float16Vector:
			vectors.Vectors.Data = &schemapb.VectorField_Float16Vector{
				Float16Vector: make([]byte, 0, rows*dim*2),
			}
		case *schemapb.VectorField_Bfloat16Vector:
			vectors.Vectors.Data = &schemapb.VectorField_Bfloat16Vector{
				Bfloat16Vector: make([]byte, 0, rows*dim*2),
			}
		case *schemapb.VectorField_BinaryVector:
			vectors.Vectors.Data = &schemapb.VectorField_BinaryVector{
				BinaryVector: make([]byte, 0, rows*dim/8),
			}
		case *schemapb.VectorField_SparseFloatVector:
			vectors.Vectors.Data = &schemapb.VectorField_SparseFloatVector{
				SparseFloatVector: &schemapb.SparseFloatArray{
					// dim to be updated when appending data.
					Dim:      0,
					Contents: make([][]byte, 0, rows),
				},
			}
			vectors.Vectors.Dim = 0
		case *schemapb.VectorField_Int8Vector:
			vectors.Vectors.Data = &schemapb.VectorField_Int8Vector{
				Int8Vector: make([]byte, 0, rows*dim),
			}
		case *schemapb.VectorField_VectorArray:
			vectors.Vectors.Data = &schemapb.VectorField_VectorArray{
				VectorArray: &schemapb.VectorArray{
					Dim:         vectorField.GetVectorArray().GetDim(),
					ElementType: vectorField.GetVectorArray().GetElementType(),
					Data:        make([]*schemapb.VectorField, 0, topK),
				},
			}
		}
		fd.Field = vectors
	case *schemapb.FieldData_StructArrays:
		fd.Field = &schemapb.FieldData_StructArrays{
			StructArrays: &schemapb.StructArrayField{
				Fields: PrepareResultFieldData(fieldData.GetStructArrays().GetFields(), topK),
			},
		}
	}
	if len(GetFieldDataValidData(fieldData)) > 0 {
		SetFieldDataValidData(fd, make([]bool, 0, topK))
	}
	return fd
}

// PresizeAppendFieldData returns the destination columns for AppendFieldData
// to fill with at most rows rows taken from sources, which share one column
// layout. AppendFieldData creates a nil column from the first row it appends
// and then grows it row by row. This preallocates the columns whose result
// does not depend on which rows are appended: scalars and non-nullable dense
// vectors. The other columns stay nil and are created lazily as before, so
// the output is the same as appending into nil columns:
//   - a nullable vector column whose rows are all null keeps its payload unset;
//   - a sparse vector column takes its Dim from the source of its first row;
//   - struct arrays and payload kinds PrepareResultFieldData does not know.
//
// The columns follow the first source that has any. With rows <= 0, or when
// the sources do not share one layout, every column stays nil.
func PresizeAppendFieldData(rows int64, sources ...[]*schemapb.FieldData) []*schemapb.FieldData {
	var sample []*schemapb.FieldData
	for _, source := range sources {
		if len(source) > 0 {
			sample = source
			break
		}
	}
	dst := make([]*schemapb.FieldData, len(sample))
	if rows <= 0 {
		return dst
	}

	// Any source may be the one that carries validity for a vector column.
	nullableVectors := make([]bool, len(sample))
	for _, source := range sources {
		if len(source) == 0 {
			continue
		}
		// AppendFieldData creates a missing column at its index in the
		// source, which would displace a presized column in a different
		// layout. Leave every column to it then, as before.
		if len(source) != len(sample) {
			return dst
		}
		for i, fieldData := range source {
			if fieldData.GetFieldId() != sample[i].GetFieldId() {
				return dst
			}
			nullableVectors[i] = nullableVectors[i] || IsCompactNullableVectorFieldData(fieldData)
		}
	}

	for i, fieldData := range sample {
		if nullableVectors[i] {
			continue
		}
		vectors := fieldData.GetVectors()
		presizable := fieldData.GetScalars() != nil ||
			vectors.GetVectorArray() != nil ||
			vectors != nil && vectors.GetSparseFloatVector() == nil && vectors.GetDim() > 0
		if !presizable {
			continue
		}
		column := PrepareResultFieldData(sample[i:i+1], rows)[0]
		if column.GetScalars().GetData() != nil || column.GetVectors().GetData() != nil {
			dst[i] = column
		}
	}
	return dst
}

type FieldDataIdxComputer struct {
	fieldsData                     []*schemapb.FieldData
	lastRowIdx                     int64
	dataIndices                    []int64
	isVector                       []bool
	nullableVectorWithoutValidData []bool
	resultBuffer                   []int64
}

func NewFieldDataIdxComputer(fieldsData []*schemapb.FieldData) *FieldDataIdxComputer {
	return NewFieldDataIdxComputerWithSchema(fieldsData, nil)
}

func NewFieldDataIdxComputerWithSchema(fieldsData []*schemapb.FieldData, schema *schemapb.CollectionSchema) *FieldDataIdxComputer {
	c := &FieldDataIdxComputer{
		fieldsData:                     fieldsData,
		lastRowIdx:                     0,
		dataIndices:                    make([]int64, len(fieldsData)),
		isVector:                       make([]bool, len(fieldsData)),
		nullableVectorWithoutValidData: make([]bool, len(fieldsData)),
		resultBuffer:                   make([]int64, len(fieldsData)),
	}

	fieldSchemas := make(map[int64]*schemapb.FieldSchema)
	if schema != nil {
		for _, field := range schema.GetFields() {
			fieldSchemas[field.GetFieldID()] = field
		}
	}

	for i, fieldData := range fieldsData {
		validData := GetFieldDataValidData(fieldData)
		fieldSchema := fieldSchemas[fieldData.GetFieldId()]
		isVector := IsSupportedNullableVectorType(fieldData.GetType())
		isNullableVector := false
		if fieldSchema != nil {
			isVector = IsSupportedNullableVectorType(fieldSchema.GetDataType())
			isNullableVector = fieldSchema.GetNullable() && isVector
		}
		c.isVector[i] = isVector && (len(validData) > 0 || isNullableVector)
		c.nullableVectorWithoutValidData[i] = isNullableVector && len(validData) == 0
	}
	return c
}

func (c *FieldDataIdxComputer) Compute(rowIdx int64) []int64 {
	if rowIdx < c.lastRowIdx {
		c.lastRowIdx = 0
		for i := range c.dataIndices {
			c.dataIndices[i] = 0
		}
	}

	for i, fieldData := range c.fieldsData {
		if c.isVector[i] {
			if c.nullableVectorWithoutValidData[i] {
				c.resultBuffer[i] = -1
				continue
			}
			validData := GetFieldDataValidData(fieldData)
			for j := c.lastRowIdx; j < rowIdx && j < int64(len(validData)); j++ {
				if validData[j] {
					c.dataIndices[i]++
				}
			}
			c.resultBuffer[i] = c.dataIndices[i]
		} else {
			c.resultBuffer[i] = rowIdx
		}
	}

	c.lastRowIdx = rowIdx
	return c.resultBuffer
}

// ColumnDataIdxs appends to dst the data index Compute gives column col for
// each of rowIdxs. It takes rowIdxs in any order in one linear pass, where
// Compute needs them ascending to stay linear.
func (c *FieldDataIdxComputer) ColumnDataIdxs(col int, rowIdxs []int64, dst []int64) []int64 {
	switch {
	case c.nullableVectorWithoutValidData[col]:
		for range rowIdxs {
			dst = append(dst, -1)
		}
	case c.isVector[col]:
		// rank[i] is the number of valid rows before row i.
		validData := GetFieldDataValidData(c.fieldsData[col])
		rank := make([]int64, len(validData)+1)
		for i, valid := range validData {
			rank[i+1] = rank[i]
			if valid {
				rank[i+1]++
			}
		}
		for _, rowIdx := range rowIdxs {
			dst = append(dst, rank[min(rowIdx, int64(len(validData)))])
		}
	default:
		dst = append(dst, rowIdxs...)
	}
	return dst
}

// CreateFieldDataRangeView creates FieldData views for the logical row range
// [rowStart, rowEnd). The returned values share their backing data with src;
// only protobuf wrapper objects and slice headers are newly allocated. It
// returns false when the range or field variant cannot safely use a view.
//
// dataStarts and dataEnds are the physical row bounds returned by
// FieldDataIdxComputer. They differ from the logical bounds for compact
// nullable vector payloads.
func CreateFieldDataRangeView(
	src []*schemapb.FieldData,
	rowStart, rowEnd int64,
	dataStarts, dataEnds []int64,
) ([]*schemapb.FieldData, bool) {
	if rowStart < 0 || rowEnd <= rowStart {
		return nil, false
	}

	result := make([]*schemapb.FieldData, len(src))
	for i, fieldData := range src {
		if fieldData == nil {
			return nil, false
		}

		validData := GetFieldDataValidData(fieldData)
		var validDataView []bool
		if len(validData) > 0 {
			var ok bool
			validDataView, ok = fieldDataRangeView(validData, rowStart, rowEnd)
			if !ok {
				return nil, false
			}
		}

		view := &schemapb.FieldData{
			Type:      fieldData.GetType(),
			FieldName: fieldData.GetFieldName(),
			FieldId:   fieldData.GetFieldId(),
			IsDynamic: fieldData.GetIsDynamic(),
		}

		switch field := fieldData.GetField().(type) {
		case *schemapb.FieldData_Scalars:
			scalars, ok := createScalarFieldRangeView(field.Scalars, rowStart, rowEnd)
			if !ok {
				return nil, false
			}
			view.Field = &schemapb.FieldData_Scalars{Scalars: scalars}
		case *schemapb.FieldData_Vectors:
			dataStart, dataEnd := rowStart, rowEnd
			if IsSupportedNullableVectorType(fieldData.GetType()) && len(validData) > 0 {
				if i >= len(dataStarts) || i >= len(dataEnds) {
					return nil, false
				}
				dataStart, dataEnd = dataStarts[i], dataEnds[i]
			}
			vectors, ok := createVectorFieldRangeView(field.Vectors, rowStart, rowEnd, dataStart, dataEnd)
			if !ok {
				return nil, false
			}
			view.Field = &schemapb.FieldData_Vectors{Vectors: vectors}
		default:
			// Keep the fast path behavior identical to AppendFieldData. Do not
			// forward field variants that the row-wise implementation does not
			// currently handle.
			return nil, false
		}
		if len(validDataView) > 0 {
			SetFieldDataValidData(view, validDataView)
		}

		result[i] = view
	}

	return result, true
}

func fieldDataRangeView[T any](data []T, start, end int64) ([]T, bool) {
	if start < 0 || end < start || end > int64(len(data)) {
		return nil, false
	}
	return data[int(start):int(end):int(end)], true
}

func fieldDataVectorRange(start, end, width int64, dataLen int) (int, int, bool) {
	if start < 0 || end < start || width < 0 {
		return 0, 0, false
	}
	if width == 0 {
		return 0, 0, true
	}
	if end > int64(dataLen)/width {
		return 0, 0, false
	}
	return int(start * width), int(end * width), true
}

func createScalarFieldRangeView(src *schemapb.ScalarField, start, end int64) (*schemapb.ScalarField, bool) {
	if src == nil {
		return nil, false
	}

	result := &schemapb.ScalarField{}
	switch data := src.GetData().(type) {
	case *schemapb.ScalarField_BoolData:
		view, ok := fieldDataRangeView(data.BoolData.GetData(), start, end)
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: view}}
	case *schemapb.ScalarField_IntData:
		view, ok := fieldDataRangeView(data.IntData.GetData(), start, end)
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: view}}
	case *schemapb.ScalarField_LongData:
		view, ok := fieldDataRangeView(data.LongData.GetData(), start, end)
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: view}}
	case *schemapb.ScalarField_FloatData:
		view, ok := fieldDataRangeView(data.FloatData.GetData(), start, end)
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: view}}
	case *schemapb.ScalarField_DoubleData:
		view, ok := fieldDataRangeView(data.DoubleData.GetData(), start, end)
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: view}}
	case *schemapb.ScalarField_StringData:
		view, ok := fieldDataRangeView(data.StringData.GetData(), start, end)
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: view}}
	case *schemapb.ScalarField_ArrayData:
		view, ok := fieldDataRangeView(data.ArrayData.GetData(), start, end)
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
			Data:        view,
			ElementType: data.ArrayData.GetElementType(),
		}}
	case *schemapb.ScalarField_JsonData:
		view, ok := fieldDataRangeView(data.JsonData.GetData(), start, end)
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: view}}
	case *schemapb.ScalarField_TimestamptzData:
		view, ok := fieldDataRangeView(data.TimestamptzData.GetData(), start, end)
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: view}}
	case *schemapb.ScalarField_GeometryData:
		view, ok := fieldDataRangeView(data.GeometryData.GetData(), start, end)
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.ScalarField_GeometryData{GeometryData: &schemapb.GeometryArray{Data: view}}
	case *schemapb.ScalarField_GeometryWktData:
		view, ok := fieldDataRangeView(data.GeometryWktData.GetData(), start, end)
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.ScalarField_GeometryWktData{GeometryWktData: &schemapb.GeometryWktArray{Data: view}}
	case nil:
		// AppendFieldData creates an empty ScalarField for an unset oneof.
	default:
		return nil, false
	}

	return result, true
}

func createVectorFieldRangeView(
	src *schemapb.VectorField,
	rowStart, rowEnd, dataStart, dataEnd int64,
) (*schemapb.VectorField, bool) {
	if src == nil || src.GetDim() < 0 || dataStart < 0 || dataEnd < dataStart {
		return nil, false
	}

	result := &schemapb.VectorField{Dim: src.GetDim()}
	physicalRows := dataEnd - dataStart
	if physicalRows == 0 {
		// AppendFieldData leaves the vector oneof unset when every selected
		// row is null.
		return result, true
	}

	dim := src.GetDim()
	switch data := src.GetData().(type) {
	case *schemapb.VectorField_BinaryVector:
		start, end, ok := fieldDataVectorRange(dataStart, dataEnd, dim/8, len(data.BinaryVector))
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.VectorField_BinaryVector{BinaryVector: data.BinaryVector[start:end:end]}
	case *schemapb.VectorField_FloatVector:
		start, end, ok := fieldDataVectorRange(dataStart, dataEnd, dim, len(data.FloatVector.GetData()))
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.VectorField_FloatVector{
			FloatVector: &schemapb.FloatArray{Data: data.FloatVector.GetData()[start:end:end]},
		}
	case *schemapb.VectorField_Float16Vector:
		if dim > math.MaxInt64/2 {
			return nil, false
		}
		start, end, ok := fieldDataVectorRange(dataStart, dataEnd, dim*2, len(data.Float16Vector))
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.VectorField_Float16Vector{Float16Vector: data.Float16Vector[start:end:end]}
	case *schemapb.VectorField_Bfloat16Vector:
		if dim > math.MaxInt64/2 {
			return nil, false
		}
		start, end, ok := fieldDataVectorRange(dataStart, dataEnd, dim*2, len(data.Bfloat16Vector))
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: data.Bfloat16Vector[start:end:end]}
	case *schemapb.VectorField_SparseFloatVector:
		contents, ok := fieldDataRangeView(data.SparseFloatVector.GetContents(), dataStart, dataEnd)
		if !ok {
			return nil, false
		}
		var selectedDim int64
		for _, row := range contents {
			rowDim := SparseFloatRowDim(row)
			if rowDim > selectedDim {
				selectedDim = rowDim
			}
		}
		result.Dim = data.SparseFloatVector.GetDim()
		result.Data = &schemapb.VectorField_SparseFloatVector{
			SparseFloatVector: &schemapb.SparseFloatArray{
				Contents: contents,
				Dim:      selectedDim,
			},
		}
	case *schemapb.VectorField_Int8Vector:
		start, end, ok := fieldDataVectorRange(dataStart, dataEnd, dim, len(data.Int8Vector))
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.VectorField_Int8Vector{Int8Vector: data.Int8Vector[start:end:end]}
	case *schemapb.VectorField_VectorArray:
		view, ok := fieldDataRangeView(data.VectorArray.GetData(), rowStart, rowEnd)
		if !ok {
			return nil, false
		}
		result.Data = &schemapb.VectorField_VectorArray{VectorArray: &schemapb.VectorArray{
			Dim:         data.VectorArray.GetDim(),
			Data:        view,
			ElementType: data.VectorArray.GetElementType(),
		}}
	case nil:
		// AppendFieldData leaves the vector oneof unset for an unset source.
	default:
		return nil, false
	}

	return result, true
}

func AppendFieldData(dst, src []*schemapb.FieldData, idx int64, fieldIdxs ...int64) (appendSize int64) {
	// AppendFieldData copies a single row, so reduce loops call it once per row
	// with the same dst. Building a FieldId index up front therefore repeats
	// identical work on every row.
	//
	// dst and src are index-parallel in every caller -- the lazy-creation
	// branch below already relies on that when it does `dst[i] = ...` -- so the
	// column can normally be found by index. The map is only built when that
	// does not hold for some column, which preserves the previous behavior
	// without paying for it in the common case.
	var dstMap map[int64]*schemapb.FieldData
	for i, fieldData := range src {
		fieldIdx := idx
		if i < len(fieldIdxs) {
			fieldIdx = fieldIdxs[i]
		}
		var (
			dstFieldData *schemapb.FieldData
			ok           bool
		)
		if i < len(dst) && dst[i] != nil && dst[i].FieldId == fieldData.FieldId {
			dstFieldData, ok = dst[i], true
		} else {
			if dstMap == nil {
				dstMap = make(map[int64]*schemapb.FieldData, len(dst))
				for _, fd := range dst {
					if fd != nil {
						dstMap[fd.FieldId] = fd
					}
				}
			}
			dstFieldData, ok = dstMap[fieldData.FieldId]
		}
		if !ok {
			dstFieldData = &schemapb.FieldData{
				Type:      fieldData.Type,
				FieldName: fieldData.FieldName,
				FieldId:   fieldData.FieldId,
				IsDynamic: fieldData.IsDynamic,
			}
			// Callers size dst to at least len(src). Keep that a hard failure
			// rather than silently dropping the column: the pre-existing code
			// wrote dst[i] unguarded and panicked here, and a silent drop would
			// surface much later as missing data. The write stays inside the
			// bounds-checked branch because gosec's G602 does not treat a
			// preceding panic as terminating.
			if i < len(dst) {
				dst[i] = dstFieldData
			} else {
				panic(fmt.Sprintf("AppendFieldData: dst has %d columns, src has %d; "+
					"callers must size dst to at least len(src)", len(dst), len(src)))
			}
		}
		srcValidData := GetFieldDataValidData(fieldData)
		appendValidity := len(srcValidData) != 0 || fieldIdx < 0
		valid := fieldIdx >= 0
		if len(srcValidData) != 0 {
			valid = srcValidData[idx]
		}
		switch fieldType := fieldData.Field.(type) {
		case *schemapb.FieldData_Scalars:
			if dstFieldData.GetScalars() == nil {
				dstFieldData.Field = &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{},
				}
			}
			dstScalar := dstFieldData.GetScalars()
			switch srcScalar := fieldType.Scalars.Data.(type) {
			case *schemapb.ScalarField_BoolData:
				if dstScalar.GetBoolData() == nil {
					dstScalar.Data = &schemapb.ScalarField_BoolData{
						BoolData: &schemapb.BoolArray{
							Data: []bool{srcScalar.BoolData.Data[idx]},
						},
					}
				} else {
					dstScalar.GetBoolData().Data = append(dstScalar.GetBoolData().Data, srcScalar.BoolData.Data[idx])
				}
				/* #nosec G103 */
				appendSize += int64(unsafe.Sizeof(srcScalar.BoolData.Data[idx]))
			case *schemapb.ScalarField_IntData:
				if dstScalar.GetIntData() == nil {
					dstScalar.Data = &schemapb.ScalarField_IntData{
						IntData: &schemapb.IntArray{
							Data: []int32{srcScalar.IntData.Data[idx]},
						},
					}
				} else {
					dstScalar.GetIntData().Data = append(dstScalar.GetIntData().Data, srcScalar.IntData.Data[idx])
				}
				/* #nosec G103 */
				appendSize += int64(unsafe.Sizeof(srcScalar.IntData.Data[idx]))
			case *schemapb.ScalarField_LongData:
				if dstScalar.GetLongData() == nil {
					dstScalar.Data = &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{
							Data: []int64{srcScalar.LongData.Data[idx]},
						},
					}
				} else {
					dstScalar.GetLongData().Data = append(dstScalar.GetLongData().Data, srcScalar.LongData.Data[idx])
				}
				/* #nosec G103 */
				appendSize += int64(unsafe.Sizeof(srcScalar.LongData.Data[idx]))
			case *schemapb.ScalarField_FloatData:
				if dstScalar.GetFloatData() == nil {
					dstScalar.Data = &schemapb.ScalarField_FloatData{
						FloatData: &schemapb.FloatArray{
							Data: []float32{srcScalar.FloatData.Data[idx]},
						},
					}
				} else {
					dstScalar.GetFloatData().Data = append(dstScalar.GetFloatData().Data, srcScalar.FloatData.Data[idx])
				}
				/* #nosec G103 */
				appendSize += int64(unsafe.Sizeof(srcScalar.FloatData.Data[idx]))
			case *schemapb.ScalarField_DoubleData:
				if dstScalar.GetDoubleData() == nil {
					dstScalar.Data = &schemapb.ScalarField_DoubleData{
						DoubleData: &schemapb.DoubleArray{
							Data: []float64{srcScalar.DoubleData.Data[idx]},
						},
					}
				} else {
					dstScalar.GetDoubleData().Data = append(dstScalar.GetDoubleData().Data, srcScalar.DoubleData.Data[idx])
				}
				/* #nosec G103 */
				appendSize += int64(unsafe.Sizeof(srcScalar.DoubleData.Data[idx]))
			case *schemapb.ScalarField_StringData:
				if dstScalar.GetStringData() == nil {
					dstScalar.Data = &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{
							Data: []string{srcScalar.StringData.Data[idx]},
						},
					}
				} else {
					dstScalar.GetStringData().Data = append(dstScalar.GetStringData().Data, srcScalar.StringData.Data[idx])
				}
				appendSize += int64(len(srcScalar.StringData.Data[idx]))
			case *schemapb.ScalarField_ArrayData:
				if dstScalar.GetArrayData() == nil {
					dstScalar.Data = &schemapb.ScalarField_ArrayData{
						ArrayData: &schemapb.ArrayArray{
							Data:        []*schemapb.ScalarField{srcScalar.ArrayData.Data[idx]},
							ElementType: srcScalar.ArrayData.ElementType,
						},
					}
				} else {
					dstScalar.GetArrayData().Data = append(dstScalar.GetArrayData().Data, srcScalar.ArrayData.Data[idx])
				}
				appendSize += int64(proto.Size(srcScalar.ArrayData.Data[idx]))
			case *schemapb.ScalarField_JsonData:
				if dstScalar.GetJsonData() == nil {
					dstScalar.Data = &schemapb.ScalarField_JsonData{
						JsonData: &schemapb.JSONArray{
							Data: [][]byte{srcScalar.JsonData.Data[idx]},
						},
					}
				} else {
					dstScalar.GetJsonData().Data = append(dstScalar.GetJsonData().Data, srcScalar.JsonData.Data[idx])
				}
				appendSize += int64(len(srcScalar.JsonData.Data[idx]))
			case *schemapb.ScalarField_TimestamptzData:
				if dstScalar.GetTimestamptzData() == nil {
					dstScalar.Data = &schemapb.ScalarField_TimestamptzData{
						TimestamptzData: &schemapb.TimestamptzArray{
							Data: []int64{srcScalar.TimestamptzData.Data[idx]},
						},
					}
				} else {
					dstScalar.GetTimestamptzData().Data = append(dstScalar.GetTimestamptzData().Data, srcScalar.TimestamptzData.Data[idx])
				}
				/* #nosec G103 */
				appendSize += int64(unsafe.Sizeof(srcScalar.TimestamptzData.Data[idx]))
			case *schemapb.ScalarField_GeometryData:
				if dstScalar.GetGeometryData() == nil {
					dstScalar.Data = &schemapb.ScalarField_GeometryData{
						GeometryData: &schemapb.GeometryArray{
							Data: [][]byte{srcScalar.GeometryData.Data[idx]},
						},
					}
				} else {
					dstScalar.GetGeometryData().Data = append(dstScalar.GetGeometryData().Data, srcScalar.GeometryData.Data[idx])
				}
				appendSize += int64(len(srcScalar.GeometryData.Data[idx]))
			// just for result
			case *schemapb.ScalarField_GeometryWktData:
				if dstScalar.GetGeometryWktData() == nil {
					dstScalar.Data = &schemapb.ScalarField_GeometryWktData{
						GeometryWktData: &schemapb.GeometryWktArray{
							Data: []string{srcScalar.GeometryWktData.Data[idx]},
						},
					}
				} else {
					dstScalar.GetGeometryWktData().Data = append(dstScalar.GetGeometryWktData().Data, srcScalar.GeometryWktData.Data[idx])
				}
				appendSize += int64(len(srcScalar.GeometryWktData.Data[idx]))
			case *schemapb.ScalarField_BytesData:
				if dstScalar.GetBytesData() == nil {
					dstScalar.Data = &schemapb.ScalarField_BytesData{
						BytesData: &schemapb.BytesArray{
							Data: [][]byte{srcScalar.BytesData.Data[idx]},
						},
					}
				} else {
					dstScalar.GetBytesData().Data = append(dstScalar.GetBytesData().Data, srcScalar.BytesData.Data[idx])
				}
				appendSize += int64(len(srcScalar.BytesData.Data[idx]))
			case *schemapb.ScalarField_MolData:
				if dstScalar.GetMolData() == nil {
					dstScalar.Data = &schemapb.ScalarField_MolData{
						MolData: &schemapb.MolArray{
							Data: [][]byte{srcScalar.MolData.Data[idx]},
						},
					}
				} else {
					dstScalar.GetMolData().Data = append(dstScalar.GetMolData().Data, srcScalar.MolData.Data[idx])
				}
				appendSize += int64(len(srcScalar.MolData.Data[idx]))
			}
		case *schemapb.FieldData_Vectors:
			dim := fieldType.Vectors.Dim
			if dstFieldData.GetVectors() == nil {
				dstFieldData.Field = &schemapb.FieldData_Vectors{
					Vectors: &schemapb.VectorField{
						Dim: dim,
					},
				}
			}
			dstVector := dstFieldData.GetVectors()
			if dstVector.GetDim() == 0 && IsFixDimVectorType(fieldData.GetType()) {
				// Older QueryNodes omit the dimension for all-null columns.
				// Recover it when a later shard supplies vector metadata.
				dstVector.Dim = dim
			}
			isNullRow := fieldIdx < 0 || (len(srcValidData) > 0 && !srcValidData[idx])

			switch srcVector := fieldType.Vectors.Data.(type) {
			case *schemapb.VectorField_BinaryVector:
				if !isNullRow {
					if dstVector.GetBinaryVector() == nil {
						srcToCopy := srcVector.BinaryVector[fieldIdx*(dim/8) : (fieldIdx+1)*(dim/8)]
						dstVector.Data = &schemapb.VectorField_BinaryVector{
							BinaryVector: make([]byte, len(srcToCopy)),
						}
						copy(dstVector.Data.(*schemapb.VectorField_BinaryVector).BinaryVector, srcToCopy)
					} else {
						dstBinaryVector := dstVector.Data.(*schemapb.VectorField_BinaryVector)
						dstBinaryVector.BinaryVector = append(dstBinaryVector.BinaryVector, srcVector.BinaryVector[fieldIdx*(dim/8):(fieldIdx+1)*(dim/8)]...)
					}
					appendSize += dim / 8
				}
			case *schemapb.VectorField_FloatVector:
				if !isNullRow {
					if dstVector.GetFloatVector() == nil {
						srcToCopy := srcVector.FloatVector.Data[fieldIdx*dim : (fieldIdx+1)*dim]
						dstVector.Data = &schemapb.VectorField_FloatVector{
							FloatVector: &schemapb.FloatArray{
								Data: make([]float32, len(srcToCopy)),
							},
						}
						copy(dstVector.Data.(*schemapb.VectorField_FloatVector).FloatVector.Data, srcToCopy)
					} else {
						dstVector.GetFloatVector().Data = append(dstVector.GetFloatVector().Data, srcVector.FloatVector.Data[fieldIdx*dim:(fieldIdx+1)*dim]...)
					}
					appendSize += dim * 4
				}
			case *schemapb.VectorField_Float16Vector:
				if !isNullRow {
					if dstVector.GetFloat16Vector() == nil {
						srcToCopy := srcVector.Float16Vector[fieldIdx*(dim*2) : (fieldIdx+1)*(dim*2)]
						dstVector.Data = &schemapb.VectorField_Float16Vector{
							Float16Vector: make([]byte, len(srcToCopy)),
						}
						copy(dstVector.Data.(*schemapb.VectorField_Float16Vector).Float16Vector, srcToCopy)
					} else {
						dstFloat16Vector := dstVector.Data.(*schemapb.VectorField_Float16Vector)
						dstFloat16Vector.Float16Vector = append(dstFloat16Vector.Float16Vector, srcVector.Float16Vector[fieldIdx*(dim*2):(fieldIdx+1)*(dim*2)]...)
					}
					appendSize += dim * 2
				}
			case *schemapb.VectorField_Bfloat16Vector:
				if !isNullRow {
					if dstVector.GetBfloat16Vector() == nil {
						srcToCopy := srcVector.Bfloat16Vector[fieldIdx*(dim*2) : (fieldIdx+1)*(dim*2)]
						dstVector.Data = &schemapb.VectorField_Bfloat16Vector{
							Bfloat16Vector: make([]byte, len(srcToCopy)),
						}
						copy(dstVector.Data.(*schemapb.VectorField_Bfloat16Vector).Bfloat16Vector, srcToCopy)
					} else {
						dstBfloat16Vector := dstVector.Data.(*schemapb.VectorField_Bfloat16Vector)
						dstBfloat16Vector.Bfloat16Vector = append(dstBfloat16Vector.Bfloat16Vector, srcVector.Bfloat16Vector[fieldIdx*(dim*2):(fieldIdx+1)*(dim*2)]...)
					}
					appendSize += dim * 2
				}
			case *schemapb.VectorField_SparseFloatVector:
				if !isNullRow {
					if dstVector.GetSparseFloatVector() == nil {
						dstVector.Data = &schemapb.VectorField_SparseFloatVector{
							SparseFloatVector: &schemapb.SparseFloatArray{
								Dim:      0,
								Contents: make([][]byte, 0),
							},
						}
						dstVector.Dim = srcVector.SparseFloatVector.Dim
					}
					vec := dstVector.Data.(*schemapb.VectorField_SparseFloatVector).SparseFloatVector
					appendSize += appendSparseFloatArraySingleRow(vec, srcVector.SparseFloatVector, fieldIdx)
				}
			case *schemapb.VectorField_Int8Vector:
				if !isNullRow {
					if dstVector.GetInt8Vector() == nil {
						srcToCopy := srcVector.Int8Vector[fieldIdx*dim : (fieldIdx+1)*dim]
						dstVector.Data = &schemapb.VectorField_Int8Vector{
							Int8Vector: make([]byte, len(srcToCopy)),
						}
						copy(dstVector.Data.(*schemapb.VectorField_Int8Vector).Int8Vector, srcToCopy)
					} else {
						dstInt8Vector := dstVector.Data.(*schemapb.VectorField_Int8Vector)
						dstInt8Vector.Int8Vector = append(dstInt8Vector.Int8Vector, srcVector.Int8Vector[fieldIdx*dim:(fieldIdx+1)*dim]...)
					}
					appendSize += dim
				}
			case *schemapb.VectorField_VectorArray:
				if dstVector.GetVectorArray() == nil {
					dstVector.Data = &schemapb.VectorField_VectorArray{
						VectorArray: &schemapb.VectorArray{
							Data:        []*schemapb.VectorField{srcVector.VectorArray.Data[fieldIdx]},
							Dim:         srcVector.VectorArray.Dim,
							ElementType: srcVector.VectorArray.ElementType,
						},
					}
				} else {
					dstVector.GetVectorArray().Data = append(dstVector.GetVectorArray().Data, srcVector.VectorArray.Data[fieldIdx])
				}
				appendSize += int64(proto.Size(srcVector.VectorArray.Data[fieldIdx]))
			}
		}
		if appendValidity {
			dstValidData := GetFieldDataValidData(dstFieldData)
			SetFieldDataValidData(dstFieldData, append(dstValidData, valid))
		}
	}

	return
}

// CalcFieldDataPayloadSize returns the total payload byte size across fields,
// using the same per-type accounting rules as AppendFieldData.
func CalcFieldDataPayloadSize(fields ...*schemapb.FieldData) int64 {
	var total int64
	for _, fd := range fields {
		if fd == nil {
			continue
		}
		switch field := fd.Field.(type) {
		case *schemapb.FieldData_Scalars:
			if field.Scalars == nil {
				continue
			}
			switch data := field.Scalars.Data.(type) {
			case *schemapb.ScalarField_BoolData:
				total += int64(len(data.BoolData.GetData()))
			case *schemapb.ScalarField_IntData:
				total += int64(len(data.IntData.GetData())) * 4
			case *schemapb.ScalarField_LongData:
				total += int64(len(data.LongData.GetData())) * 8
			case *schemapb.ScalarField_FloatData:
				total += int64(len(data.FloatData.GetData())) * 4
			case *schemapb.ScalarField_DoubleData:
				total += int64(len(data.DoubleData.GetData())) * 8
			case *schemapb.ScalarField_TimestamptzData:
				total += int64(len(data.TimestamptzData.GetData())) * 8
			case *schemapb.ScalarField_StringData:
				for _, s := range data.StringData.GetData() {
					total += int64(len(s))
				}
			case *schemapb.ScalarField_ArrayData:
				for _, elem := range data.ArrayData.GetData() {
					total += int64(proto.Size(elem))
				}
			case *schemapb.ScalarField_JsonData:
				for _, b := range data.JsonData.GetData() {
					total += int64(len(b))
				}
			case *schemapb.ScalarField_GeometryData:
				for _, b := range data.GeometryData.GetData() {
					total += int64(len(b))
				}
			case *schemapb.ScalarField_GeometryWktData:
				for _, s := range data.GeometryWktData.GetData() {
					total += int64(len(s))
				}
			case *schemapb.ScalarField_BytesData:
				for _, b := range data.BytesData.GetData() {
					total += int64(len(b))
				}
			case *schemapb.ScalarField_MolData:
				for _, b := range data.MolData.GetData() {
					total += int64(len(b))
				}
			}
		case *schemapb.FieldData_Vectors:
			if field.Vectors == nil {
				continue
			}
			switch data := field.Vectors.Data.(type) {
			case *schemapb.VectorField_BinaryVector:
				total += int64(len(data.BinaryVector))
			case *schemapb.VectorField_FloatVector:
				total += int64(len(data.FloatVector.GetData())) * 4
			case *schemapb.VectorField_Float16Vector:
				total += int64(len(data.Float16Vector))
			case *schemapb.VectorField_Bfloat16Vector:
				total += int64(len(data.Bfloat16Vector))
			case *schemapb.VectorField_Int8Vector:
				total += int64(len(data.Int8Vector))
			case *schemapb.VectorField_SparseFloatVector:
				for _, row := range data.SparseFloatVector.GetContents() {
					total += int64(len(row))
				}
			case *schemapb.VectorField_VectorArray:
				for _, elem := range data.VectorArray.GetData() {
					total += int64(proto.Size(elem))
				}
			}
		case *schemapb.FieldData_StructArrays:
			if field.StructArrays != nil {
				total += CalcFieldDataPayloadSize(field.StructArrays.GetFields()...)
			}
		}
	}
	return total
}

func AppendFieldDataByColumn(dst, src *schemapb.FieldData, dataIndices []int64, rowIndices ...[]int64) {
	if dst == nil || src == nil {
		return
	}

	// Handle ValidData: use rowIndices if provided, otherwise use dataIndices.
	if srcValidData := GetFieldDataValidData(src); len(srcValidData) > 0 {
		validIndices := dataIndices
		if len(rowIndices) > 0 {
			validIndices = rowIndices[0]
		}
		switch src.Field.(type) {
		case *schemapb.FieldData_Scalars:
			if dst.GetScalars() == nil {
				dst.Field = &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{}}
			}
		case *schemapb.FieldData_Vectors:
			if dst.GetVectors() == nil {
				dst.Field = &schemapb.FieldData_Vectors{
					Vectors: &schemapb.VectorField{Dim: src.GetVectors().GetDim()},
				}
			}
		}
		dstValidData := slices.Grow(GetFieldDataValidData(dst), len(validIndices))
		for _, idx := range validIndices {
			dstValidData = append(dstValidData, srcValidData[int(idx)])
		}
		SetFieldDataValidData(dst, dstValidData)
	}

	// Return early if no data to copy
	if len(dataIndices) == 0 {
		return
	}

	switch srcField := src.Field.(type) {
	case *schemapb.FieldData_Scalars:
		if dst.GetScalars() == nil {
			dst.Field = &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{},
			}
		}
		dstScalar := dst.GetScalars()
		switch srcScalar := srcField.Scalars.Data.(type) {
		case *schemapb.ScalarField_BoolData:
			if dstScalar.GetBoolData() == nil {
				dstScalar.Data = &schemapb.ScalarField_BoolData{
					BoolData: &schemapb.BoolArray{Data: make([]bool, 0, len(dataIndices))},
				}
			}
			dstScalar.GetBoolData().Data = appendAt(dstScalar.GetBoolData().Data, srcScalar.BoolData.Data, dataIndices)
		case *schemapb.ScalarField_IntData:
			if dstScalar.GetIntData() == nil {
				dstScalar.Data = &schemapb.ScalarField_IntData{
					IntData: &schemapb.IntArray{Data: make([]int32, 0, len(dataIndices))},
				}
			}
			dstScalar.GetIntData().Data = appendAt(dstScalar.GetIntData().Data, srcScalar.IntData.Data, dataIndices)
		case *schemapb.ScalarField_LongData:
			if dstScalar.GetLongData() == nil {
				dstScalar.Data = &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{Data: make([]int64, 0, len(dataIndices))},
				}
			}
			dstScalar.GetLongData().Data = appendAt(dstScalar.GetLongData().Data, srcScalar.LongData.Data, dataIndices)
		case *schemapb.ScalarField_FloatData:
			if dstScalar.GetFloatData() == nil {
				dstScalar.Data = &schemapb.ScalarField_FloatData{
					FloatData: &schemapb.FloatArray{Data: make([]float32, 0, len(dataIndices))},
				}
			}
			dstScalar.GetFloatData().Data = appendAt(dstScalar.GetFloatData().Data, srcScalar.FloatData.Data, dataIndices)
		case *schemapb.ScalarField_DoubleData:
			if dstScalar.GetDoubleData() == nil {
				dstScalar.Data = &schemapb.ScalarField_DoubleData{
					DoubleData: &schemapb.DoubleArray{Data: make([]float64, 0, len(dataIndices))},
				}
			}
			dstScalar.GetDoubleData().Data = appendAt(dstScalar.GetDoubleData().Data, srcScalar.DoubleData.Data, dataIndices)
		case *schemapb.ScalarField_StringData:
			if dstScalar.GetStringData() == nil {
				dstScalar.Data = &schemapb.ScalarField_StringData{
					StringData: &schemapb.StringArray{Data: make([]string, 0, len(dataIndices))},
				}
			}
			dstScalar.GetStringData().Data = appendAt(dstScalar.GetStringData().Data, srcScalar.StringData.Data, dataIndices)
		case *schemapb.ScalarField_ArrayData:
			if dstScalar.GetArrayData() == nil {
				dstScalar.Data = &schemapb.ScalarField_ArrayData{
					ArrayData: &schemapb.ArrayArray{
						Data:        make([]*schemapb.ScalarField, 0, len(dataIndices)),
						ElementType: srcScalar.ArrayData.ElementType,
					},
				}
			}
			dstScalar.GetArrayData().Data = appendAt(dstScalar.GetArrayData().Data, srcScalar.ArrayData.Data, dataIndices)
		case *schemapb.ScalarField_JsonData:
			if dstScalar.GetJsonData() == nil {
				dstScalar.Data = &schemapb.ScalarField_JsonData{
					JsonData: &schemapb.JSONArray{Data: make([][]byte, 0, len(dataIndices))},
				}
			}
			dstScalar.GetJsonData().Data = appendAt(dstScalar.GetJsonData().Data, srcScalar.JsonData.Data, dataIndices)
		case *schemapb.ScalarField_GeometryData:
			if dstScalar.GetGeometryData() == nil {
				dstScalar.Data = &schemapb.ScalarField_GeometryData{
					GeometryData: &schemapb.GeometryArray{Data: make([][]byte, 0, len(dataIndices))},
				}
			}
			dstScalar.GetGeometryData().Data = appendAt(dstScalar.GetGeometryData().Data, srcScalar.GeometryData.Data, dataIndices)
		case *schemapb.ScalarField_GeometryWktData:
			if dstScalar.GetGeometryWktData() == nil {
				dstScalar.Data = &schemapb.ScalarField_GeometryWktData{
					GeometryWktData: &schemapb.GeometryWktArray{Data: make([]string, 0, len(dataIndices))},
				}
			}
			dstScalar.GetGeometryWktData().Data = appendAt(dstScalar.GetGeometryWktData().Data, srcScalar.GeometryWktData.Data, dataIndices)
		case *schemapb.ScalarField_TimestamptzData:
			if dstScalar.GetTimestamptzData() == nil {
				dstScalar.Data = &schemapb.ScalarField_TimestamptzData{
					TimestamptzData: &schemapb.TimestamptzArray{Data: make([]int64, 0, len(dataIndices))},
				}
			}
			dstScalar.GetTimestamptzData().Data = appendAt(dstScalar.GetTimestamptzData().Data, srcScalar.TimestamptzData.Data, dataIndices)
		}
	case *schemapb.FieldData_Vectors:
		dim := srcField.Vectors.Dim
		if dst.GetVectors() == nil {
			dst.Field = &schemapb.FieldData_Vectors{
				Vectors: &schemapb.VectorField{Dim: dim},
			}
		}
		dstVector := dst.GetVectors()
		switch srcVector := srcField.Vectors.Data.(type) {
		case *schemapb.VectorField_BinaryVector:
			if dstVector.GetBinaryVector() == nil {
				dstVector.Data = &schemapb.VectorField_BinaryVector{
					BinaryVector: make([]byte, 0, len(dataIndices)*int(dim/8)),
				}
			}
			binary := dstVector.Data.(*schemapb.VectorField_BinaryVector)
			binary.BinaryVector = appendRowsAt(binary.BinaryVector, srcVector.BinaryVector, dataIndices, dim/8)
		case *schemapb.VectorField_FloatVector:
			if dstVector.GetFloatVector() == nil {
				dstVector.Data = &schemapb.VectorField_FloatVector{
					FloatVector: &schemapb.FloatArray{Data: make([]float32, 0, len(dataIndices)*int(dim))},
				}
			}
			dstVector.GetFloatVector().Data = appendRowsAt(dstVector.GetFloatVector().Data, srcVector.FloatVector.Data, dataIndices, dim)
		case *schemapb.VectorField_Float16Vector:
			if dstVector.GetFloat16Vector() == nil {
				dstVector.Data = &schemapb.VectorField_Float16Vector{
					Float16Vector: make([]byte, 0, len(dataIndices)*int(dim*2)),
				}
			}
			fp16 := dstVector.Data.(*schemapb.VectorField_Float16Vector)
			fp16.Float16Vector = appendRowsAt(fp16.Float16Vector, srcVector.Float16Vector, dataIndices, dim*2)
		case *schemapb.VectorField_Bfloat16Vector:
			if dstVector.GetBfloat16Vector() == nil {
				dstVector.Data = &schemapb.VectorField_Bfloat16Vector{
					Bfloat16Vector: make([]byte, 0, len(dataIndices)*int(dim*2)),
				}
			}
			bf16 := dstVector.Data.(*schemapb.VectorField_Bfloat16Vector)
			bf16.Bfloat16Vector = appendRowsAt(bf16.Bfloat16Vector, srcVector.Bfloat16Vector, dataIndices, dim*2)
		case *schemapb.VectorField_SparseFloatVector:
			if dstVector.GetSparseFloatVector() == nil {
				dstVector.Data = &schemapb.VectorField_SparseFloatVector{
					SparseFloatVector: &schemapb.SparseFloatArray{
						Dim:      srcVector.SparseFloatVector.Dim,
						Contents: make([][]byte, 0, len(dataIndices)),
					},
				}
			}
			dstVector.GetSparseFloatVector().Contents = appendAt(dstVector.GetSparseFloatVector().Contents, srcVector.SparseFloatVector.Contents, dataIndices)
		case *schemapb.VectorField_Int8Vector:
			if dstVector.GetInt8Vector() == nil {
				dstVector.Data = &schemapb.VectorField_Int8Vector{
					Int8Vector: make([]byte, 0, len(dataIndices)*int(dim)),
				}
			}
			i8 := dstVector.Data.(*schemapb.VectorField_Int8Vector)
			i8.Int8Vector = appendRowsAt(i8.Int8Vector, srcVector.Int8Vector, dataIndices, dim)
		case *schemapb.VectorField_VectorArray:
			if srcVector.VectorArray == nil {
				return
			}
			if dstVector.GetVectorArray() == nil {
				dstVector.Data = &schemapb.VectorField_VectorArray{
					VectorArray: &schemapb.VectorArray{
						Data:        make([]*schemapb.VectorField, 0, len(dataIndices)),
						Dim:         srcVector.VectorArray.Dim,
						ElementType: srcVector.VectorArray.ElementType,
					},
				}
			}
			dstVector.GetVectorArray().Data = appendAt(dstVector.GetVectorArray().Data, srcVector.VectorArray.Data, dataIndices)
		}
	case *schemapb.FieldData_StructArrays:
		appendStructFieldDataByColumn(dst, srcField.StructArrays, dataIndices, rowIndices...)
	}
}

// appendAt appends src[idx] for each of indices, growing dst once.
func appendAt[T any](dst, src []T, indices []int64) []T {
	dst = slices.Grow(dst, len(indices))
	for _, idx := range indices {
		dst = append(dst, src[idx])
	}
	return dst
}

// appendRowsAt appends the width-element row src[idx*width:(idx+1)*width]
// for each of indices, growing dst once.
func appendRowsAt[T any](dst, src []T, indices []int64, width int64) []T {
	dst = slices.Grow(dst, len(indices)*int(width))
	for _, idx := range indices {
		dst = append(dst, src[idx*width:(idx+1)*width]...)
	}
	return dst
}

func appendStructFieldDataByColumn(dst *schemapb.FieldData, src *schemapb.StructArrayField, dataIndices []int64, rowIndices ...[]int64) {
	if src == nil {
		return
	}
	if dst.GetStructArrays() == nil {
		dst.Field = &schemapb.FieldData_StructArrays{
			StructArrays: &schemapb.StructArrayField{
				Fields: PrepareResultFieldData(src.GetFields(), int64(len(dataIndices))),
			},
		}
	}
	dstStruct := dst.GetStructArrays()
	dstSubFields := make(map[int64]*schemapb.FieldData, len(dstStruct.GetFields()))
	for _, dstSubField := range dstStruct.GetFields() {
		dstSubFields[dstSubField.GetFieldId()] = dstSubField
	}
	for _, srcSubField := range src.GetFields() {
		dstSubField := dstSubFields[srcSubField.GetFieldId()]
		if dstSubField == nil {
			newFields := PrepareResultFieldData([]*schemapb.FieldData{srcSubField}, int64(len(dataIndices)))
			dstSubField = newFields[0]
			dstStruct.Fields = append(dstStruct.Fields, dstSubField)
			dstSubFields[dstSubField.GetFieldId()] = dstSubField
		}
		AppendFieldDataByColumn(dstSubField, srcSubField, dataIndices, rowIndices...)
	}
}

// DeleteFieldData delete fields data appended last time
func DeleteFieldData(dst []*schemapb.FieldData) {
	for i, fieldData := range dst {
		switch fieldType := fieldData.Field.(type) {
		case *schemapb.FieldData_Scalars:
			if dst[i] == nil || dst[i].GetScalars() == nil {
				return
			}
			dstScalar := dst[i].GetScalars()
			switch fieldType.Scalars.Data.(type) {
			case *schemapb.ScalarField_BoolData:
				dstScalar.GetBoolData().Data = dstScalar.GetBoolData().Data[:len(dstScalar.GetBoolData().Data)-1]
			case *schemapb.ScalarField_IntData:
				dstScalar.GetIntData().Data = dstScalar.GetIntData().Data[:len(dstScalar.GetIntData().Data)-1]
			case *schemapb.ScalarField_LongData:
				dstScalar.GetLongData().Data = dstScalar.GetLongData().Data[:len(dstScalar.GetLongData().Data)-1]
			case *schemapb.ScalarField_TimestamptzData:
				dstScalar.GetTimestamptzData().Data = dstScalar.GetTimestamptzData().Data[:len(dstScalar.GetTimestamptzData().Data)-1]
			case *schemapb.ScalarField_FloatData:
				dstScalar.GetFloatData().Data = dstScalar.GetFloatData().Data[:len(dstScalar.GetFloatData().Data)-1]
			case *schemapb.ScalarField_DoubleData:
				dstScalar.GetDoubleData().Data = dstScalar.GetDoubleData().Data[:len(dstScalar.GetDoubleData().Data)-1]
			case *schemapb.ScalarField_StringData:
				dstScalar.GetStringData().Data = dstScalar.GetStringData().Data[:len(dstScalar.GetStringData().Data)-1]
			case *schemapb.ScalarField_ArrayData:
				dstScalar.GetArrayData().Data = dstScalar.GetArrayData().Data[:len(dstScalar.GetArrayData().Data)-1]
			case *schemapb.ScalarField_JsonData:
				dstScalar.GetJsonData().Data = dstScalar.GetJsonData().Data[:len(dstScalar.GetJsonData().Data)-1]
			case *schemapb.ScalarField_GeometryData:
				dstScalar.GetGeometryData().Data = dstScalar.GetGeometryData().Data[:len(dstScalar.GetGeometryData().Data)-1]
			}
		case *schemapb.FieldData_Vectors:
			if dst[i] == nil || dst[i].GetVectors() == nil {
				return
			}
			dim := fieldType.Vectors.Dim
			dstVector := dst[i].GetVectors()
			switch fieldType.Vectors.Data.(type) {
			case *schemapb.VectorField_BinaryVector:
				dstBinaryVector := dstVector.Data.(*schemapb.VectorField_BinaryVector)
				dstBinaryVector.BinaryVector = dstBinaryVector.BinaryVector[:len(dstBinaryVector.BinaryVector)-int(dim/8)]
			case *schemapb.VectorField_FloatVector:
				dstVector.GetFloatVector().Data = dstVector.GetFloatVector().Data[:len(dstVector.GetFloatVector().Data)-int(dim)]
			case *schemapb.VectorField_Float16Vector:
				dstFloat16Vector := dstVector.Data.(*schemapb.VectorField_Float16Vector)
				dstFloat16Vector.Float16Vector = dstFloat16Vector.Float16Vector[:len(dstFloat16Vector.Float16Vector)-int(dim*2)]
			case *schemapb.VectorField_Bfloat16Vector:
				dstBfloat16Vector := dstVector.Data.(*schemapb.VectorField_Bfloat16Vector)
				dstBfloat16Vector.Bfloat16Vector = dstBfloat16Vector.Bfloat16Vector[:len(dstBfloat16Vector.Bfloat16Vector)-int(dim*2)]
			case *schemapb.VectorField_SparseFloatVector:
				trimSparseFloatArray(dstVector.GetSparseFloatVector())
			case *schemapb.VectorField_Int8Vector:
				dstInt8Vector := dstVector.Data.(*schemapb.VectorField_Int8Vector)
				dstInt8Vector.Int8Vector = dstInt8Vector.Int8Vector[:len(dstInt8Vector.Int8Vector)-int(dim)]
			case *schemapb.VectorField_VectorArray:
				dstVector.GetVectorArray().Data = dstVector.GetVectorArray().Data[:len(dstVector.GetVectorArray().Data)-1]
			}
		}
	}
}

func UpdateFieldData(base, update []*schemapb.FieldData, baseIdx, updateIdx int64) error {
	// Create a map for quick lookup of update fields by field ID
	updateFieldMap := make(map[string]*schemapb.FieldData)
	for _, fieldData := range update {
		updateFieldMap[fieldData.FieldName] = fieldData
	}
	// Iterate through base fields and update if corresponding field exists in update
	for _, baseFieldData := range base {
		updateFieldData, exists := updateFieldMap[baseFieldData.FieldName]
		if !exists {
			// No update for this field, keep original value
			continue
		}

		// Update ValidData if present
		updateValidData := GetFieldDataValidData(updateFieldData)
		if len(updateValidData) != 0 {
			baseValidData := GetFieldDataValidData(baseFieldData)
			if len(baseValidData) != 0 {
				baseValidData[baseIdx] = updateValidData[updateIdx]
				SetFieldDataValidData(baseFieldData, baseValidData)
			}
		}

		// Update field data based on type
		switch baseFieldType := baseFieldData.Field.(type) {
		case *schemapb.FieldData_Scalars:
			updateFieldType := updateFieldData.Field.(*schemapb.FieldData_Scalars)
			baseScalar := baseFieldType.Scalars
			updateScalar := updateFieldType.Scalars

			switch baseScalar.Data.(type) {
			case *schemapb.ScalarField_BoolData:
				updateData := updateScalar.GetBoolData()
				baseData := baseScalar.GetBoolData()
				if updateData != nil && baseData != nil &&
					int(updateIdx) < len(updateData.Data) && int(baseIdx) < len(baseData.Data) {
					baseData.Data[baseIdx] = updateData.Data[updateIdx]
				}
			case *schemapb.ScalarField_IntData:
				updateData := updateScalar.GetIntData()
				baseData := baseScalar.GetIntData()
				if updateData != nil && baseData != nil &&
					int(updateIdx) < len(updateData.Data) && int(baseIdx) < len(baseData.Data) {
					baseData.Data[baseIdx] = updateData.Data[updateIdx]
				}
			case *schemapb.ScalarField_LongData:
				updateData := updateScalar.GetLongData()
				baseData := baseScalar.GetLongData()
				if updateData != nil && baseData != nil &&
					int(updateIdx) < len(updateData.Data) && int(baseIdx) < len(baseData.Data) {
					baseData.Data[baseIdx] = updateData.Data[updateIdx]
				}
			case *schemapb.ScalarField_FloatData:
				updateData := updateScalar.GetFloatData()
				baseData := baseScalar.GetFloatData()
				if updateData != nil && baseData != nil &&
					int(updateIdx) < len(updateData.Data) && int(baseIdx) < len(baseData.Data) {
					baseData.Data[baseIdx] = updateData.Data[updateIdx]
				}
			case *schemapb.ScalarField_DoubleData:
				updateData := updateScalar.GetDoubleData()
				baseData := baseScalar.GetDoubleData()
				if updateData != nil && baseData != nil &&
					int(updateIdx) < len(updateData.Data) && int(baseIdx) < len(baseData.Data) {
					baseData.Data[baseIdx] = updateData.Data[updateIdx]
				}
			case *schemapb.ScalarField_StringData:
				updateData := updateScalar.GetStringData()
				baseData := baseScalar.GetStringData()
				if updateData != nil && baseData != nil &&
					int(updateIdx) < len(updateData.Data) && int(baseIdx) < len(baseData.Data) {
					baseData.Data[baseIdx] = updateData.Data[updateIdx]
				}
			case *schemapb.ScalarField_ArrayData:
				updateData := updateScalar.GetArrayData()
				baseData := baseScalar.GetArrayData()
				if updateData != nil && baseData != nil &&
					int(updateIdx) < len(updateData.Data) && int(baseIdx) < len(baseData.Data) {
					baseData.Data[baseIdx] = updateData.Data[updateIdx]
				}
			case *schemapb.ScalarField_JsonData:
				updateData := updateScalar.GetJsonData()
				baseData := baseScalar.GetJsonData()
				if updateData != nil && baseData != nil &&
					int(updateIdx) < len(updateData.Data) && int(baseIdx) < len(baseData.Data) {
					if baseFieldData.GetIsDynamic() {
						// dynamic field is a json with only 1 level nested struct,
						// so we need to unmarshal and iterate updateData's key value, and update the baseData's key value
						newJSON, err := mergeDynamicJSON(baseData.Data[baseIdx], updateData.Data[updateIdx])
						if err != nil {
							return err
						}
						baseScalar.GetJsonData().Data[baseIdx] = newJSON
					} else {
						baseScalar.GetJsonData().Data[baseIdx] = updateData.Data[updateIdx]
					}
				}
			case *schemapb.ScalarField_TimestamptzData:
				updateData := updateScalar.GetTimestamptzData()
				baseData := baseScalar.GetTimestamptzData()
				if updateData != nil && baseData != nil &&
					int(updateIdx) < len(updateData.Data) && int(baseIdx) < len(baseData.Data) {
					baseData.Data[baseIdx] = updateData.Data[updateIdx]
				}
			case *schemapb.ScalarField_GeometryData:
				updateData := updateScalar.GetGeometryData()
				baseData := baseScalar.GetGeometryData()
				if updateData != nil && baseData != nil &&
					int(updateIdx) < len(updateData.Data) && int(baseIdx) < len(baseData.Data) {
					baseData.Data[baseIdx] = updateData.Data[updateIdx]
				}
			case *schemapb.ScalarField_GeometryWktData:
				updateData := updateScalar.GetGeometryWktData()
				baseData := baseScalar.GetGeometryWktData()
				if updateData != nil && baseData != nil &&
					int(updateIdx) < len(updateData.Data) && int(baseIdx) < len(baseData.Data) {
					baseData.Data[baseIdx] = updateData.Data[updateIdx]
				}
			default:
				return merr.WrapErrParameterInvalidMsg("unsupported scalar field type: %s", baseFieldData.Type.String())
			}

		case *schemapb.FieldData_Vectors:
			updateFieldType := updateFieldData.Field.(*schemapb.FieldData_Vectors)
			baseVector := baseFieldType.Vectors
			updateVector := updateFieldType.Vectors
			dim := baseVector.Dim

			switch baseVector.Data.(type) {
			case *schemapb.VectorField_BinaryVector:
				baseData := baseVector.GetBinaryVector()
				updateData := updateVector.GetBinaryVector()
				if baseData != nil && updateData != nil {
					baseStartIdx := baseIdx * (dim / 8)
					baseEndIdx := (baseIdx + 1) * (dim / 8)
					updateStartIdx := updateIdx * (dim / 8)
					updateEndIdx := (updateIdx + 1) * (dim / 8)
					if int(updateEndIdx) <= len(updateData) && int(baseEndIdx) <= len(baseData) {
						copy(baseData[baseStartIdx:baseEndIdx], updateData[updateStartIdx:updateEndIdx])
					}
				}
			case *schemapb.VectorField_FloatVector:
				baseData := baseVector.GetFloatVector()
				updateData := updateVector.GetFloatVector()
				if baseData != nil && updateData != nil {
					baseStartIdx := baseIdx * dim
					baseEndIdx := (baseIdx + 1) * dim
					updateStartIdx := updateIdx * dim
					updateEndIdx := (updateIdx + 1) * dim
					if int(updateEndIdx) <= len(updateData.Data) && int(baseEndIdx) <= len(baseData.Data) {
						copy(baseData.Data[baseStartIdx:baseEndIdx], updateData.Data[updateStartIdx:updateEndIdx])
					}
				}
			case *schemapb.VectorField_Float16Vector:
				baseData := baseVector.GetFloat16Vector()
				updateData := updateVector.GetFloat16Vector()
				if baseData != nil && updateData != nil {
					baseStartIdx := baseIdx * (dim * 2)
					baseEndIdx := (baseIdx + 1) * (dim * 2)
					updateStartIdx := updateIdx * (dim * 2)
					updateEndIdx := (updateIdx + 1) * (dim * 2)
					if int(updateEndIdx) <= len(updateData) && int(baseEndIdx) <= len(baseData) {
						copy(baseData[baseStartIdx:baseEndIdx], updateData[updateStartIdx:updateEndIdx])
					}
				}
			case *schemapb.VectorField_Bfloat16Vector:
				baseData := baseVector.GetBfloat16Vector()
				updateData := updateVector.GetBfloat16Vector()
				if baseData != nil && updateData != nil {
					baseStartIdx := baseIdx * (dim * 2)
					baseEndIdx := (baseIdx + 1) * (dim * 2)
					updateStartIdx := updateIdx * (dim * 2)
					updateEndIdx := (updateIdx + 1) * (dim * 2)
					if int(updateEndIdx) <= len(updateData) && int(baseEndIdx) <= len(baseData) {
						copy(baseData[baseStartIdx:baseEndIdx], updateData[updateStartIdx:updateEndIdx])
					}
				}
			case *schemapb.VectorField_SparseFloatVector:
				baseData := baseVector.GetSparseFloatVector()
				updateData := updateVector.GetSparseFloatVector()
				if baseData != nil && updateData != nil && int(baseIdx) < len(baseData.Contents) && int(updateIdx) < len(updateData.Contents) {
					baseData.Contents[baseIdx] = updateData.Contents[updateIdx]
					// Update dimension if necessary
					if updateData.Dim > baseData.Dim {
						baseData.Dim = updateData.Dim
					}
				}
			case *schemapb.VectorField_Int8Vector:
				baseData := baseVector.GetInt8Vector()
				updateData := updateVector.GetInt8Vector()
				if baseData != nil && updateData != nil {
					baseStartIdx := baseIdx * dim
					baseEndIdx := (baseIdx + 1) * dim
					updateStartIdx := updateIdx * dim
					updateEndIdx := (updateIdx + 1) * dim
					if int(updateEndIdx) <= len(updateData) && int(baseEndIdx) <= len(baseData) {
						copy(baseData[baseStartIdx:baseEndIdx], updateData[updateStartIdx:updateEndIdx])
					}
				}
			default:
				return merr.WrapErrParameterInvalidMsg("unsupported vector field type: %s", baseFieldData.Type.String())
			}
		default:
			return merr.WrapErrParameterInvalidMsg("unsupported field type: %s", baseFieldData.Type.String())
		}
	}

	return nil
}

// UpdateArrayFieldByColumnWithOp merges mapped Array rows in place. REPLACE
// delegates whole-field replacement, including field-level nulls, to
// UpdateFieldDataByColumn. The other ops share row traversal, not null semantics:
//   - APPEND/REMOVE skip a null operand row without changing the base or its
//     validity. A successful merge marks the base row valid.
//   - PATH_REPLACE requires non-null base and operand rows. It replaces one
//     existing element; it never creates a parent, extends an array, or skips
//     a null operand. A null Array row is distinct from an Array element null.
//
// maxCapacity only caps APPEND's result (-1 disables that check). PATH_REPLACE
// requires exactly one zero-based pathIndex, shared by all mapped rows. Other
// ops omit pathIndex, preserving their existing call form.
func UpdateArrayFieldByColumnWithOp(
	base, update *schemapb.FieldData,
	baseIndices, updateIndices []int64,
	op schemapb.FieldPartialUpdateOp_OpType,
	maxCapacity int,
	pathIndex ...int,
) error {
	if op == schemapb.FieldPartialUpdateOp_REPLACE {
		return UpdateFieldDataByColumn(base, update, baseIndices, updateIndices)
	}
	if base == nil || update == nil || len(baseIndices) == 0 {
		return nil
	}
	if len(baseIndices) != len(updateIndices) {
		return merr.WrapErrParameterInvalidMsg("baseIndices and updateIndices length mismatch: %d vs %d", len(baseIndices), len(updateIndices))
	}
	if base.GetType() != schemapb.DataType_Array {
		return merr.WrapErrParameterInvalidMsg("op %s requires Array field, got %s", op.String(), base.GetType().String())
	}
	baseScalar := base.GetScalars()
	updateScalar := update.GetScalars()
	if baseScalar.GetArrayData() == nil || updateScalar.GetArrayData() == nil {
		return merr.WrapErrParameterInvalidMsg("op %s requires non-nil ArrayData on both base and update", op.String())
	}
	baseData := baseScalar.GetArrayData().Data
	updateData := updateScalar.GetArrayData().Data
	elementType := baseScalar.GetArrayData().GetElementType()
	isPathReplace := op == schemapb.FieldPartialUpdateOp_PATH_REPLACE
	if isPathReplace {
		if update.GetType() != schemapb.DataType_Array {
			return merr.WrapErrParameterInvalidMsg("PATH_REPLACE requires Array field data")
		}
		// REST omits operand ElementType until insertPreExecute, after this
		// merge. Use the schema-validated base type without changing the operand;
		// ApplyArrayRowOp still checks the concrete row payload.
		if got := updateScalar.GetArrayData().GetElementType(); got != schemapb.DataType_None && got != elementType {
			return merr.WrapErrParameterInvalidMsg("PATH_REPLACE element type mismatch: %s vs %s", elementType.String(), got.String())
		}
	}
	baseValidData := GetFieldDataValidData(base)
	updateValidData := GetFieldDataValidData(update)
	for i, baseIdx := range baseIndices {
		updateIdx := updateIndices[i]
		if isPathReplace {
			if baseIdx < 0 || baseIdx >= int64(len(baseData)) || updateIdx < 0 || updateIdx >= int64(len(updateData)) {
				return merr.WrapErrParameterInvalidMsg("PATH_REPLACE row index is out of range")
			}
			if len(baseValidData) > 0 && baseIdx >= int64(len(baseValidData)) {
				return merr.WrapErrParameterInvalidMsg("PATH_REPLACE base valid_data is shorter than its row mapping")
			}
			if len(updateValidData) > 0 && updateIdx >= int64(len(updateValidData)) {
				return merr.WrapErrParameterInvalidMsg("PATH_REPLACE operand valid_data is shorter than its row mapping")
			}
			if len(baseValidData) > 0 && !baseValidData[baseIdx] {
				return merr.WrapErrParameterInvalidMsg("PATH_REPLACE cannot target a null parent Array row")
			}
		}
		if len(updateValidData) > 0 && !updateValidData[updateIdx] {
			if isPathReplace {
				return merr.WrapErrParameterInvalidMsg("PATH_REPLACE operand Array row must not be null")
			}
			// APPEND/REMOVE retain their existing null-operand no-op semantics.
			continue
		}
		merged, err := ApplyArrayRowOp(baseData[baseIdx], updateData[updateIdx], op, elementType, maxCapacity, pathIndex...)
		if err != nil {
			return err
		}
		baseData[baseIdx] = merged
		// APPEND/REMOVE can materialize a previously-null row. PATH_REPLACE
		// requires a valid parent and leaves its validity representation untouched.
		if !isPathReplace && len(baseValidData) > 0 {
			baseValidData[baseIdx] = true
			SetFieldDataValidData(base, baseValidData)
		}
	}
	return nil
}

func UpdateFieldDataByColumn(base, update *schemapb.FieldData, baseIndices, updateIndices []int64) error {
	if base == nil || update == nil || len(baseIndices) == 0 {
		return nil
	}
	if len(baseIndices) != len(updateIndices) {
		return merr.WrapErrParameterInvalidMsg("baseIndices and updateIndices length mismatch: %d vs %d", len(baseIndices), len(updateIndices))
	}
	if IsCompactNullableVectorFieldData(base) {
		return updateCompactNullableVectorFieldDataByColumn(base, update, baseIndices, updateIndices)
	}

	// Handle ValidData
	updateValidData := GetFieldDataValidData(update)
	baseValidData := GetFieldDataValidData(base)
	if len(updateValidData) > 0 && len(baseValidData) > 0 {
		for i, baseIdx := range baseIndices {
			updateIdx := updateIndices[i]
			baseValidData[baseIdx] = updateValidData[updateIdx]
		}
		SetFieldDataValidData(base, baseValidData)
	}

	switch baseField := base.Field.(type) {
	case *schemapb.FieldData_Scalars:
		updateField := update.Field.(*schemapb.FieldData_Scalars)
		baseScalar := baseField.Scalars
		updateScalar := updateField.Scalars

		switch baseScalar.Data.(type) {
		case *schemapb.ScalarField_BoolData:
			baseData := baseScalar.GetBoolData().Data
			updateData := updateScalar.GetBoolData().Data
			for i, baseIdx := range baseIndices {
				baseData[baseIdx] = updateData[updateIndices[i]]
			}
		case *schemapb.ScalarField_IntData:
			baseData := baseScalar.GetIntData().Data
			updateData := updateScalar.GetIntData().Data
			for i, baseIdx := range baseIndices {
				baseData[baseIdx] = updateData[updateIndices[i]]
			}
		case *schemapb.ScalarField_LongData:
			baseData := baseScalar.GetLongData().Data
			updateData := updateScalar.GetLongData().Data
			for i, baseIdx := range baseIndices {
				baseData[baseIdx] = updateData[updateIndices[i]]
			}
		case *schemapb.ScalarField_FloatData:
			baseData := baseScalar.GetFloatData().Data
			updateData := updateScalar.GetFloatData().Data
			for i, baseIdx := range baseIndices {
				baseData[baseIdx] = updateData[updateIndices[i]]
			}
		case *schemapb.ScalarField_DoubleData:
			baseData := baseScalar.GetDoubleData().Data
			updateData := updateScalar.GetDoubleData().Data
			for i, baseIdx := range baseIndices {
				baseData[baseIdx] = updateData[updateIndices[i]]
			}
		case *schemapb.ScalarField_StringData:
			baseData := baseScalar.GetStringData().Data
			updateData := updateScalar.GetStringData().Data
			for i, baseIdx := range baseIndices {
				baseData[baseIdx] = updateData[updateIndices[i]]
			}
		case *schemapb.ScalarField_ArrayData:
			baseData := baseScalar.GetArrayData().Data
			updateData := updateScalar.GetArrayData().Data
			for i, baseIdx := range baseIndices {
				baseData[baseIdx] = updateData[updateIndices[i]]
			}
		case *schemapb.ScalarField_JsonData:
			baseData := baseScalar.GetJsonData().Data
			updateData := updateScalar.GetJsonData().Data
			if base.GetIsDynamic() {
				// dynamic field is a json with only 1 level nested struct,
				// so we need to unmarshal and iterate updateData's key value, and update the baseData's key value
				for i, baseIdx := range baseIndices {
					updateIdx := updateIndices[i]
					newJSON, err := mergeDynamicJSON(baseData[baseIdx], updateData[updateIdx])
					if err != nil {
						return err
					}
					baseData[baseIdx] = newJSON
				}
			} else {
				for i, baseIdx := range baseIndices {
					baseData[baseIdx] = updateData[updateIndices[i]]
				}
			}
		case *schemapb.ScalarField_GeometryData:
			baseData := baseScalar.GetGeometryData().Data
			updateData := updateScalar.GetGeometryData().Data
			for i, baseIdx := range baseIndices {
				baseData[baseIdx] = updateData[updateIndices[i]]
			}
		case *schemapb.ScalarField_GeometryWktData:
			baseData := baseScalar.GetGeometryWktData().Data
			updateData := updateScalar.GetGeometryWktData().Data
			for i, baseIdx := range baseIndices {
				baseData[baseIdx] = updateData[updateIndices[i]]
			}
		case *schemapb.ScalarField_TimestamptzData:
			baseData := baseScalar.GetTimestamptzData().Data
			updateData := updateScalar.GetTimestamptzData().Data
			for i, baseIdx := range baseIndices {
				baseData[baseIdx] = updateData[updateIndices[i]]
			}
		}
	case *schemapb.FieldData_Vectors:
		updateField := update.Field.(*schemapb.FieldData_Vectors)
		baseVector := baseField.Vectors
		updateVector := updateField.Vectors
		dim := baseVector.Dim

		switch baseVector.Data.(type) {
		case *schemapb.VectorField_BinaryVector:
			baseData := baseVector.GetBinaryVector()
			updateData := updateVector.GetBinaryVector()
			elemSize := dim / 8
			for i, baseIdx := range baseIndices {
				updateIdx := updateIndices[i]
				copy(baseData[baseIdx*elemSize:(baseIdx+1)*elemSize], updateData[updateIdx*elemSize:(updateIdx+1)*elemSize])
			}
		case *schemapb.VectorField_FloatVector:
			baseData := baseVector.GetFloatVector().Data
			updateData := updateVector.GetFloatVector().Data
			for i, baseIdx := range baseIndices {
				updateIdx := updateIndices[i]
				copy(baseData[baseIdx*dim:(baseIdx+1)*dim], updateData[updateIdx*dim:(updateIdx+1)*dim])
			}
		case *schemapb.VectorField_Float16Vector:
			baseData := baseVector.GetFloat16Vector()
			updateData := updateVector.GetFloat16Vector()
			elemSize := dim * 2
			for i, baseIdx := range baseIndices {
				updateIdx := updateIndices[i]
				copy(baseData[baseIdx*elemSize:(baseIdx+1)*elemSize], updateData[updateIdx*elemSize:(updateIdx+1)*elemSize])
			}
		case *schemapb.VectorField_Bfloat16Vector:
			baseData := baseVector.GetBfloat16Vector()
			updateData := updateVector.GetBfloat16Vector()
			elemSize := dim * 2
			for i, baseIdx := range baseIndices {
				updateIdx := updateIndices[i]
				copy(baseData[baseIdx*elemSize:(baseIdx+1)*elemSize], updateData[updateIdx*elemSize:(updateIdx+1)*elemSize])
			}
		case *schemapb.VectorField_SparseFloatVector:
			baseData := baseVector.GetSparseFloatVector().Contents
			updateData := updateVector.GetSparseFloatVector().Contents
			for i, baseIdx := range baseIndices {
				baseData[baseIdx] = updateData[updateIndices[i]]
			}
		case *schemapb.VectorField_Int8Vector:
			baseData := baseVector.GetInt8Vector()
			updateData := updateVector.GetInt8Vector()
			for i, baseIdx := range baseIndices {
				updateIdx := updateIndices[i]
				copy(baseData[baseIdx*dim:(baseIdx+1)*dim], updateData[updateIdx*dim:(updateIdx+1)*dim])
			}
		case *schemapb.VectorField_VectorArray:
			baseData := baseVector.GetVectorArray().Data
			updateData := updateVector.GetVectorArray().Data
			for i, baseIdx := range baseIndices {
				baseData[baseIdx] = updateData[updateIndices[i]]
			}
		}
	}

	return nil
}

// IsCompactNullableVectorFieldData reports whether field uses compact nullable vector payload.
func IsCompactNullableVectorFieldData(field *schemapb.FieldData) bool {
	return len(GetFieldDataValidData(field)) > 0 && IsSupportedNullableVectorType(field.GetType())
}

func updateCompactNullableVectorFieldDataByColumn(base, update *schemapb.FieldData, baseIndices, updateIndices []int64) error {
	if !IsSupportedNullableVectorType(update.GetType()) {
		return merr.WrapErrParameterInvalidMsg("cannot update nullable vector field %s with %s", base.GetType().String(), update.GetType().String())
	}
	if update.GetType() != base.GetType() {
		return merr.WrapErrParameterInvalidMsg("cannot update nullable vector field %s with %s", base.GetType().String(), update.GetType().String())
	}

	baseValidData := GetFieldDataValidData(base)
	updateValidData := GetFieldDataValidData(update)
	if len(updateValidData) == 0 {
		return merr.WrapErrParameterInvalidMsg("nullable vector field %s missing ValidData", update.GetFieldName())
	}

	updateByBaseIdx := make(map[int]int, len(baseIndices))
	for i, baseIdx := range baseIndices {
		updateIdx := updateIndices[i]
		if baseIdx < 0 || int(baseIdx) >= len(baseValidData) {
			return merr.WrapErrParameterInvalidMsg("base index %d out of range for nullable vector field %s", baseIdx, base.GetFieldName())
		}
		if updateIdx < 0 || int(updateIdx) >= len(updateValidData) {
			return merr.WrapErrParameterInvalidMsg("update index %d out of range for nullable vector field %s", updateIdx, update.GetFieldName())
		}
		updateByBaseIdx[int(baseIdx)] = int(updateIdx)
	}

	basePhysicalIndices, _ := BuildNullableVectorDataIndices(baseValidData)
	updatePhysicalIndices, _ := BuildNullableVectorDataIndices(updateValidData)
	newValidData := append([]bool(nil), baseValidData...)
	for baseIdx, updateIdx := range updateByBaseIdx {
		newValidData[baseIdx] = updateValidData[updateIdx]
	}

	baseVector := base.GetVectors()
	updateVector := update.GetVectors()
	if baseVector == nil || updateVector == nil {
		return merr.WrapErrParameterInvalidMsg("nullable vector field data is nil")
	}
	dim := baseVector.GetDim()
	if dim == 0 {
		dim = updateVector.GetDim()
	}
	if dim != 0 {
		baseVector.Dim = dim
	}

	switch base.GetType() {
	case schemapb.DataType_BinaryVector:
		elemSize := dim / 8
		newData := make([]byte, 0, int64(countValid(newValidData))*elemSize)
		appendRow := func(vector *schemapb.VectorField, physicalIdx int) error {
			data := vector.GetBinaryVector()
			start := int64(physicalIdx) * elemSize
			end := start + elemSize
			if start < 0 || end > int64(len(data)) {
				return merr.WrapErrParameterInvalidMsg("binary vector physical index %d out of range", physicalIdx)
			}
			newData = append(newData, data[start:end]...)
			return nil
		}
		if err := rebuildCompactNullableVectorData(newValidData, updateByBaseIdx, basePhysicalIndices, updatePhysicalIndices, appendRow, baseVector, updateVector); err != nil {
			return err
		}
		baseVector.Data = &schemapb.VectorField_BinaryVector{BinaryVector: newData}
	case schemapb.DataType_FloatVector:
		newData := make([]float32, 0, int64(countValid(newValidData))*dim)
		appendRow := func(vector *schemapb.VectorField, physicalIdx int) error {
			data := vector.GetFloatVector().GetData()
			start := int64(physicalIdx) * dim
			end := start + dim
			if start < 0 || end > int64(len(data)) {
				return merr.WrapErrParameterInvalidMsg("float vector physical index %d out of range", physicalIdx)
			}
			newData = append(newData, data[start:end]...)
			return nil
		}
		if err := rebuildCompactNullableVectorData(newValidData, updateByBaseIdx, basePhysicalIndices, updatePhysicalIndices, appendRow, baseVector, updateVector); err != nil {
			return err
		}
		baseVector.Data = &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: newData}}
	case schemapb.DataType_Float16Vector:
		elemSize := dim * 2
		newData := make([]byte, 0, int64(countValid(newValidData))*elemSize)
		appendRow := func(vector *schemapb.VectorField, physicalIdx int) error {
			data := vector.GetFloat16Vector()
			start := int64(physicalIdx) * elemSize
			end := start + elemSize
			if start < 0 || end > int64(len(data)) {
				return merr.WrapErrParameterInvalidMsg("float16 vector physical index %d out of range", physicalIdx)
			}
			newData = append(newData, data[start:end]...)
			return nil
		}
		if err := rebuildCompactNullableVectorData(newValidData, updateByBaseIdx, basePhysicalIndices, updatePhysicalIndices, appendRow, baseVector, updateVector); err != nil {
			return err
		}
		baseVector.Data = &schemapb.VectorField_Float16Vector{Float16Vector: newData}
	case schemapb.DataType_BFloat16Vector:
		elemSize := dim * 2
		newData := make([]byte, 0, int64(countValid(newValidData))*elemSize)
		appendRow := func(vector *schemapb.VectorField, physicalIdx int) error {
			data := vector.GetBfloat16Vector()
			start := int64(physicalIdx) * elemSize
			end := start + elemSize
			if start < 0 || end > int64(len(data)) {
				return merr.WrapErrParameterInvalidMsg("bfloat16 vector physical index %d out of range", physicalIdx)
			}
			newData = append(newData, data[start:end]...)
			return nil
		}
		if err := rebuildCompactNullableVectorData(newValidData, updateByBaseIdx, basePhysicalIndices, updatePhysicalIndices, appendRow, baseVector, updateVector); err != nil {
			return err
		}
		baseVector.Data = &schemapb.VectorField_Bfloat16Vector{Bfloat16Vector: newData}
	case schemapb.DataType_SparseFloatVector:
		baseSparse := baseVector.GetSparseFloatVector()
		updateSparse := updateVector.GetSparseFloatVector()
		if updateSparse == nil {
			return merr.WrapErrParameterInvalidMsg("sparse float vector update data is nil")
		}
		baseDim := int64(0)
		if baseSparse != nil {
			baseDim = baseSparse.GetDim()
		}
		newSparse := &schemapb.SparseFloatArray{
			Dim:      maxInt64(baseDim, updateSparse.GetDim()),
			Contents: make([][]byte, 0, countValid(newValidData)),
		}
		appendRow := func(vector *schemapb.VectorField, physicalIdx int) error {
			data := vector.GetSparseFloatVector()
			if data == nil || physicalIdx < 0 || physicalIdx >= len(data.GetContents()) {
				return merr.WrapErrParameterInvalidMsg("sparse vector physical index %d out of range", physicalIdx)
			}
			row := data.GetContents()[physicalIdx]
			newSparse.Contents = append(newSparse.Contents, row)
			if rowDim := SparseFloatRowDim(row); rowDim > newSparse.Dim {
				newSparse.Dim = rowDim
			}
			return nil
		}
		if err := rebuildCompactNullableVectorData(newValidData, updateByBaseIdx, basePhysicalIndices, updatePhysicalIndices, appendRow, baseVector, updateVector); err != nil {
			return err
		}
		baseVector.Data = &schemapb.VectorField_SparseFloatVector{SparseFloatVector: newSparse}
		baseVector.Dim = newSparse.GetDim()
	case schemapb.DataType_Int8Vector:
		elemSize := dim
		newData := make([]byte, 0, int64(countValid(newValidData))*elemSize)
		appendRow := func(vector *schemapb.VectorField, physicalIdx int) error {
			data := vector.GetInt8Vector()
			start := int64(physicalIdx) * elemSize
			end := start + elemSize
			if start < 0 || end > int64(len(data)) {
				return merr.WrapErrParameterInvalidMsg("int8 vector physical index %d out of range", physicalIdx)
			}
			newData = append(newData, data[start:end]...)
			return nil
		}
		if err := rebuildCompactNullableVectorData(newValidData, updateByBaseIdx, basePhysicalIndices, updatePhysicalIndices, appendRow, baseVector, updateVector); err != nil {
			return err
		}
		baseVector.Data = &schemapb.VectorField_Int8Vector{Int8Vector: newData}
	default:
		return merr.WrapErrParameterInvalidMsg("unsupported nullable vector field type %s", base.GetType().String())
	}

	SetFieldDataValidData(base, newValidData)
	return nil
}

func rebuildCompactNullableVectorData(
	validData []bool,
	updateByBaseIdx map[int]int,
	basePhysicalIndices []int,
	updatePhysicalIndices []int,
	appendRow func(vector *schemapb.VectorField, physicalIdx int) error,
	baseVector *schemapb.VectorField,
	updateVector *schemapb.VectorField,
) error {
	for logicalIdx, valid := range validData {
		if !valid {
			continue
		}
		if updateIdx, ok := updateByBaseIdx[logicalIdx]; ok {
			if err := appendRow(updateVector, updatePhysicalIndices[updateIdx]); err != nil {
				return err
			}
			continue
		}
		if err := appendRow(baseVector, basePhysicalIndices[logicalIdx]); err != nil {
			return err
		}
	}
	return nil
}

func maxInt64(lhs, rhs int64) int64 {
	if lhs > rhs {
		return lhs
	}
	return rhs
}

func countValid(validData []bool) int {
	validCount := 0
	for _, valid := range validData {
		if valid {
			validCount++
		}
	}
	return validCount
}

// mergeDynamicJSON merges an update document over a base document without
// decoding the values.
//
// Decoding into map[string]interface{} rounds every number to float64, so a
// partial update of one key silently rewrote every other key in the row:
// 9007199254740993 came back as ...992 even though the caller never touched it.
// json.RawMessage keeps each value as the bytes it already was.
func mergeDynamicJSON(base []byte, update []byte) ([]byte, error) {
	baseMap := make(map[string]json.RawMessage)
	updateMap := make(map[string]json.RawMessage)
	if err := json.Unmarshal(base, &baseMap); err != nil {
		return nil, merr.Wrap(err, "failed to unmarshal base json")
	}
	if err := json.Unmarshal(update, &updateMap); err != nil {
		return nil, merr.Wrap(err, "failed to unmarshal update json")
	}
	// A literal null unmarshals into a map as nil with no error -- the one
	// non-object document the error paths above do not catch -- and writing
	// into the nil map then panics. Such a row is insertable through the
	// dynamic-field validation, so merging over it must work: an empty base
	// lets the update repair the row, and a null update simply says nothing.
	if baseMap == nil {
		baseMap = make(map[string]json.RawMessage, len(updateMap))
	}
	for k, v := range updateMap {
		baseMap[k] = v
	}
	merged, err := json.Marshal(baseMap)
	if err != nil {
		return nil, merr.Wrap(err, "failed to marshal merged json")
	}
	return merged, nil
}

// MergeFieldData appends fields data to dst
func MergeFieldData(dst []*schemapb.FieldData, src []*schemapb.FieldData) error {
	fieldID2Data := make(map[int64]*schemapb.FieldData)
	for _, data := range dst {
		if _, ok := data.Field.(*schemapb.FieldData_StructArrays); ok {
			panic("struct is not flattened")
		}

		fieldID2Data[data.FieldId] = data
	}
	for _, srcFieldData := range src {
		switch fieldType := srcFieldData.Field.(type) {
		case *schemapb.FieldData_Scalars:
			if _, ok := fieldID2Data[srcFieldData.FieldId]; !ok {
				return merr.WrapErrParameterInvalidMsg("fields in src but not in dst: " + srcFieldData.Type.String())
			}
			fieldData := fieldID2Data[srcFieldData.FieldId]
			SetFieldDataValidData(fieldData, append(GetFieldDataValidData(fieldData), GetFieldDataValidData(srcFieldData)...))
			dstScalar := fieldData.GetScalars()
			switch srcScalar := fieldType.Scalars.Data.(type) {
			case *schemapb.ScalarField_BoolData:
				if dstScalar.GetBoolData() == nil {
					dstScalar.Data = &schemapb.ScalarField_BoolData{
						BoolData: &schemapb.BoolArray{
							Data: srcScalar.BoolData.Data,
						},
					}
				} else {
					dstScalar.GetBoolData().Data = append(dstScalar.GetBoolData().Data, srcScalar.BoolData.Data...)
				}
			case *schemapb.ScalarField_IntData:
				if dstScalar.GetIntData() == nil {
					dstScalar.Data = &schemapb.ScalarField_IntData{
						IntData: &schemapb.IntArray{
							Data: srcScalar.IntData.Data,
						},
					}
				} else {
					dstScalar.GetIntData().Data = append(dstScalar.GetIntData().Data, srcScalar.IntData.Data...)
				}
			case *schemapb.ScalarField_LongData:
				if dstScalar.GetLongData() == nil {
					dstScalar.Data = &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{
							Data: srcScalar.LongData.Data,
						},
					}
				} else {
					dstScalar.GetLongData().Data = append(dstScalar.GetLongData().Data, srcScalar.LongData.Data...)
				}
			case *schemapb.ScalarField_TimestamptzData:
				if dstScalar.GetTimestamptzData() == nil {
					dstScalar.Data = &schemapb.ScalarField_TimestamptzData{
						TimestamptzData: &schemapb.TimestamptzArray{
							Data: srcScalar.TimestamptzData.Data,
						},
					}
				} else {
					dstScalar.GetTimestamptzData().Data = append(dstScalar.GetTimestamptzData().Data, srcScalar.TimestamptzData.Data...)
				}
			case *schemapb.ScalarField_FloatData:
				if dstScalar.GetFloatData() == nil {
					dstScalar.Data = &schemapb.ScalarField_FloatData{
						FloatData: &schemapb.FloatArray{
							Data: srcScalar.FloatData.Data,
						},
					}
				} else {
					dstScalar.GetFloatData().Data = append(dstScalar.GetFloatData().Data, srcScalar.FloatData.Data...)
				}
			case *schemapb.ScalarField_DoubleData:
				if dstScalar.GetDoubleData() == nil {
					dstScalar.Data = &schemapb.ScalarField_DoubleData{
						DoubleData: &schemapb.DoubleArray{
							Data: srcScalar.DoubleData.Data,
						},
					}
				} else {
					dstScalar.GetDoubleData().Data = append(dstScalar.GetDoubleData().Data, srcScalar.DoubleData.Data...)
				}
			case *schemapb.ScalarField_StringData:
				if dstScalar.GetStringData() == nil {
					dstScalar.Data = &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{
							Data: srcScalar.StringData.Data,
						},
					}
				} else {
					dstScalar.GetStringData().Data = append(dstScalar.GetStringData().Data, srcScalar.StringData.Data...)
				}
			case *schemapb.ScalarField_ArrayData:
				if dstScalar.GetArrayData() == nil {
					dstScalar.Data = &schemapb.ScalarField_ArrayData{
						ArrayData: &schemapb.ArrayArray{
							Data:        srcScalar.ArrayData.Data,
							ElementType: srcScalar.ArrayData.ElementType,
						},
					}
				} else {
					dstScalar.GetArrayData().Data = append(dstScalar.GetArrayData().Data, srcScalar.ArrayData.Data...)
				}
			case *schemapb.ScalarField_JsonData:
				if dstScalar.GetJsonData() == nil {
					dstScalar.Data = &schemapb.ScalarField_JsonData{
						JsonData: &schemapb.JSONArray{
							Data: srcScalar.JsonData.Data,
						},
					}
				} else {
					dstScalar.GetJsonData().Data = append(dstScalar.GetJsonData().Data, srcScalar.JsonData.Data...)
				}
			case *schemapb.ScalarField_GeometryData:
				if dstScalar.GetGeometryData() == nil {
					dstScalar.Data = &schemapb.ScalarField_GeometryData{
						GeometryData: &schemapb.GeometryArray{
							Data: srcScalar.GeometryData.Data,
						},
					}
				} else {
					dstScalar.GetGeometryData().Data = append(dstScalar.GetGeometryData().Data, srcScalar.GeometryData.Data...)
				}
			case *schemapb.ScalarField_BytesData:
				if dstScalar.GetBytesData() == nil {
					dstScalar.Data = &schemapb.ScalarField_BytesData{
						BytesData: &schemapb.BytesArray{
							Data: srcScalar.BytesData.Data,
						},
					}
				} else {
					dstScalar.GetBytesData().Data = append(dstScalar.GetBytesData().Data, srcScalar.BytesData.Data...)
				}
			default:
				return merr.WrapErrParameterInvalidMsg("unsupported data type: " + srcFieldData.Type.String())
			}
		case *schemapb.FieldData_Vectors:
			if _, ok := fieldID2Data[srcFieldData.FieldId]; !ok {
				return merr.WrapErrParameterInvalidMsg("fields in src but not in dst: " + srcFieldData.Type.String())
			}
			fieldData := fieldID2Data[srcFieldData.FieldId]
			// Merge ValidData for nullable vectors
			SetFieldDataValidData(fieldData, append(GetFieldDataValidData(fieldData), GetFieldDataValidData(srcFieldData)...))
			dstVector := fieldData.GetVectors()
			switch srcVector := fieldType.Vectors.Data.(type) {
			case *schemapb.VectorField_BinaryVector:
				if dstVector.GetBinaryVector() == nil {
					dstVector.Data = &schemapb.VectorField_BinaryVector{
						BinaryVector: srcVector.BinaryVector,
					}
				} else {
					dstBinaryVector := dstVector.Data.(*schemapb.VectorField_BinaryVector)
					dstBinaryVector.BinaryVector = append(dstBinaryVector.BinaryVector, srcVector.BinaryVector...)
				}
			case *schemapb.VectorField_Float16Vector:
				if dstVector.GetFloat16Vector() == nil {
					dstVector.Data = &schemapb.VectorField_Float16Vector{
						Float16Vector: srcVector.Float16Vector,
					}
				} else {
					dstFloat16Vector := dstVector.Data.(*schemapb.VectorField_Float16Vector)
					dstFloat16Vector.Float16Vector = append(dstFloat16Vector.Float16Vector, srcVector.Float16Vector...)
				}
			case *schemapb.VectorField_Bfloat16Vector:
				if dstVector.GetBfloat16Vector() == nil {
					dstVector.Data = &schemapb.VectorField_Bfloat16Vector{
						Bfloat16Vector: srcVector.Bfloat16Vector,
					}
				} else {
					dstBfloat16Vector := dstVector.Data.(*schemapb.VectorField_Bfloat16Vector)
					dstBfloat16Vector.Bfloat16Vector = append(dstBfloat16Vector.Bfloat16Vector, srcVector.Bfloat16Vector...)
				}
			case *schemapb.VectorField_FloatVector:
				if dstVector.GetFloatVector() == nil {
					dstVector.Data = &schemapb.VectorField_FloatVector{
						FloatVector: &schemapb.FloatArray{
							Data: srcVector.FloatVector.Data,
						},
					}
				} else {
					dstVector.GetFloatVector().Data = append(dstVector.GetFloatVector().Data, srcVector.FloatVector.Data...)
				}
			case *schemapb.VectorField_SparseFloatVector:
				if dstVector.GetSparseFloatVector() == nil {
					dstVector.Data = &schemapb.VectorField_SparseFloatVector{
						SparseFloatVector: srcVector.SparseFloatVector,
					}
				} else {
					appendSparseFloatArray(dstVector.GetSparseFloatVector(), srcVector.SparseFloatVector)
				}
			case *schemapb.VectorField_Int8Vector:
				if dstVector.GetInt8Vector() == nil {
					dstVector.Data = &schemapb.VectorField_Int8Vector{
						Int8Vector: srcVector.Int8Vector,
					}
				} else {
					dstInt8Vector := dstVector.Data.(*schemapb.VectorField_Int8Vector)
					dstInt8Vector.Int8Vector = append(dstInt8Vector.Int8Vector, srcVector.Int8Vector...)
				}
			case *schemapb.VectorField_VectorArray:
				if dstVector.GetVectorArray() == nil {
					dstVector.Data = &schemapb.VectorField_VectorArray{
						VectorArray: &schemapb.VectorArray{
							Dim:         srcVector.VectorArray.Dim,
							ElementType: srcVector.VectorArray.ElementType,
							Data:        srcVector.VectorArray.Data,
						},
					}
				} else {
					dstVector.GetVectorArray().Data = append(dstVector.GetVectorArray().Data, srcVector.VectorArray.Data...)
				}
			case nil:
				// nullable vector field where all rows are null — no vector data to merge
			default:
				return merr.WrapErrParameterInvalidMsg("unsupported data type: " + srcFieldData.Type.String())
			}
		}
	}

	return nil
}

// GetTotalFieldsNum get total fields number, including StructArrayField itself.
func GetTotalFieldsNum(schema *schemapb.CollectionSchema) int {
	num := len(schema.GetFields())
	for _, structArrayField := range schema.GetStructArrayFields() {
		// +1 for the StructArrayField itself
		num += len(structArrayField.GetFields()) + 1
	}
	return num
}

// GetAllFieldSchemas returns every FieldSchema contained
// in CollectionSchema, including those under StructArrayField.
func GetAllFieldSchemas(schema *schemapb.CollectionSchema) []*schemapb.FieldSchema {
	all := make([]*schemapb.FieldSchema, 0, len(schema.GetFields())+5)
	all = append(all, schema.GetFields()...)
	for _, structField := range schema.GetStructArrayFields() {
		all = append(all, structField.Fields...)
	}
	return all
}

// FindFieldSchemaByID returns the first non-nil match in GetAllFieldSchemas
// order (top-level fields, then struct sub-fields) without allocating a slice.
// It returns nil if the field is absent.
func FindFieldSchemaByID(schema *schemapb.CollectionSchema, fieldID int64) *schemapb.FieldSchema {
	for _, field := range schema.GetFields() {
		if field != nil && field.GetFieldID() == fieldID {
			return field
		}
	}
	for _, structField := range schema.GetStructArrayFields() {
		for _, field := range structField.GetFields() {
			if field != nil && field.GetFieldID() == fieldID {
				return field
			}
		}
	}
	return nil
}

// IsExternalCollection reports whether any field or Struct parent declares an
// external_field mapping.
func IsExternalCollection(schema *schemapb.CollectionSchema) bool {
	if schema == nil {
		return false
	}
	for _, field := range GetAllFieldSchemas(schema) {
		if field.GetExternalField() != "" {
			return true
		}
	}
	for _, structField := range schema.GetStructArrayFields() {
		if structField.GetExternalField() != "" {
			return true
		}
	}
	return false
}

// GetVectorFieldSchemas get vector fields schema from collection schema.
func GetVectorFieldSchemas(schema *schemapb.CollectionSchema) []*schemapb.FieldSchema {
	ret := make([]*schemapb.FieldSchema, 0)
	for _, fieldSchema := range schema.GetFields() {
		if IsVectorType(fieldSchema.DataType) {
			ret = append(ret, fieldSchema)
		}
	}
	for _, structArrayField := range schema.GetStructArrayFields() {
		for _, fieldSchema := range structArrayField.GetFields() {
			if IsVectorType(fieldSchema.DataType) {
				ret = append(ret, fieldSchema)
			}
		}
	}

	return ret
}

// HasVectorField reports whether the schema declares at least one vector typed
// field, counting top-level fields, struct array sub-fields and function output
// fields (function outputs are materialized as fields). A collection created
// without a vector field keeps that property for its lifetime; every decision of
// the form "does this collection have vectors" goes through this predicate.
func HasVectorField(schema *schemapb.CollectionSchema) bool {
	return len(GetVectorFieldSchemas(schema)) > 0
}

func GetDenseVectorFieldSchemas(schema *schemapb.CollectionSchema) []*schemapb.FieldSchema {
	ret := make([]*schemapb.FieldSchema, 0)
	for _, fieldSchema := range schema.GetFields() {
		if IsDenseFloatVectorType(fieldSchema.DataType) || IsBinaryVectorType(fieldSchema.DataType) || IsIntVectorType(fieldSchema.DataType) {
			ret = append(ret, fieldSchema)
		}
	}
	return ret
}

// GetPrimaryFieldSchema get primary field schema from collection schema
func GetPrimaryFieldSchema(schema *schemapb.CollectionSchema) (*schemapb.FieldSchema, error) {
	for _, fieldSchema := range schema.GetFields() {
		if fieldSchema.IsPrimaryKey {
			return fieldSchema, nil
		}
	}

	return nil, merr.WrapErrParameterInvalidMsg("primary field is not found")
}

// NormalizeAndValidateExternalCollectionSchema ensures unsupported features are
// disabled for external collections. For non-milvus-table formats, it also
// mutates each user field to set nullable=true. The mutation is intentional:
// external Parquet sources may contain nulls, and non-nullable fields would
// silently produce incorrect results when reading those nulls. Milvus-table
// keeps the mapped source snapshot nullability because the target field
// definition must match the source field. Its Struct children map by name;
// omitted external_field values are filled after all checks succeed.
//
// Validation runs in two passes: pass 1 checks every field; pass 2 mutates
// only after all checks succeed. Without this split, a failing check on a
// later field would leave earlier fields with their Nullable bit silently
// flipped — the caller receives an error but the schema pointer it owns is
// already partially mutated.
func NormalizeAndValidateExternalCollectionSchema(schema *schemapb.CollectionSchema) error {
	// External source and spec form an atomic tuple. They must be both
	// empty (deferred to a later refresh) or both non-empty (ready to
	// load). One-without-the-other leaves the collection in a half-
	// initialized state that no refresh path can recover from cleanly.
	srcSet := schema.GetExternalSource() != ""
	specSet := schema.GetExternalSpec() != ""
	if srcSet != specSet {
		return merr.WrapErrParameterInvalidMsg("external collection %s requires external_source and external_spec to be both set or both empty (source_set=%t, spec_set=%t)",
			schema.GetName(), srcSet, specSet)
	}

	if !IsExternalCollection(schema) {
		return nil
	}

	if schema.GetEnableDynamicField() && !isMilvusTableStorageSpec(schema.GetExternalSpec()) {
		return merr.WrapErrParameterInvalidMsg("external collection %s does not support dynamic field", schema.GetName())
	}

	generatedColumns := externalGeneratedColumnOwners(schema)

	isMilvusTable := false
	if schema.GetExternalSpec() != "" {
		var err error
		isMilvusTable, err = isMilvusTableExternalSpec(schema.GetExternalSpec())
		if err != nil {
			return err
		}
	}
	if isMilvusTable && hasFunctionOutput(schema) {
		return merr.WrapErrParameterInvalidMsg("milvus-table external collection %s does not support function output fields", schema.GetName())
	}
	allowRealPrimaryKey := hasUserPrimaryKey(schema) && isMilvusTable
	structColumns, err := externalStructMappings(schema)
	if err != nil {
		return err
	}

	// Pass 1: validate all user fields. No mutation here so a failure at any
	// field leaves the input schema untouched.
	externalFieldOwners := make(map[string][]*schemapb.FieldSchema)
	for _, field := range GetAllFieldSchemas(schema) {
		if IsExternalSystemOrVirtualField(field.GetName()) {
			continue
		}

		// Function output fields are computed internally, skip all external-data checks.
		if isExternalGeneratedField(schema, field) {
			if field.GetExternalField() != "" {
				return merr.WrapErrParameterInvalidMsg("function output field '%s' in external collection %s must not have external_field mapping", field.GetName(), schema.GetName())
			}
			continue
		}

		if field.GetIsPrimaryKey() && !allowRealPrimaryKey {
			return merr.WrapErrParameterInvalidMsg("external collection %s does not support user-defined primary key field %s", schema.GetName(), field.GetName())
		}
		if field.GetIsPartitionKey() {
			return merr.WrapErrParameterInvalidMsg("external collection %s does not support partition key field %s", schema.GetName(), field.GetName())
		}
		if field.GetIsClusteringKey() {
			return merr.WrapErrParameterInvalidMsg("external collection %s does not support clustering key field %s", schema.GetName(), field.GetName())
		}
		if field.GetAutoID() {
			return merr.WrapErrParameterInvalidMsg("external collection %s does not support auto id on field %s", schema.GetName(), field.GetName())
		}

		ext := field.GetExternalField()
		if name, ok := structColumns[field]; ok {
			ext = name
		}
		if ext == "" {
			return merr.WrapErrParameterInvalidMsg("field '%s' in external collection %s must have external_field mapping", field.GetName(), schema.GetName())
		}
		externalFieldOwners[ext] = append(externalFieldOwners[ext], field)

		if err := validateExternalFieldTypeForSchema(schema, field); err != nil {
			return err
		}

		if outputField, ok := generatedColumns[ext]; ok {
			return merr.WrapErrParameterInvalidMsg("external_field %q on field '%s' in external collection %s conflicts with generated function output field '%s' (field id %d)",
				ext, field.GetName(), schema.GetName(), outputField.GetName(), outputField.GetFieldID())
		}
	}

	// Each external_field mapping must back at most one user field. A single
	// source field cannot satisfy two distinct type bindings, and even same-type
	// aliasing has no semantic value here.
	if err := validateUniqueExternalFieldOwners(externalFieldOwners); err != nil {
		return err
	}

	// Fill implicit mappings only after validation, without changing field names.
	for field, name := range structColumns {
		field.ExternalField = name
	}
	if isMilvusTable {
		return nil
	}
	for _, parent := range schema.GetStructArrayFields() {
		parent.Nullable = true
	}

	// Pass 2: normalize. All fields passed validation; safe to mutate.
	// Force nullable for external user fields: Parquet columns can contain
	// nulls, and non-nullable fields would silently produce incorrect results.
	for _, field := range GetAllFieldSchemas(schema) {
		if IsExternalSystemOrVirtualField(field.GetName()) {
			continue
		}
		// Function output fields are computed internally.
		if isExternalGeneratedField(schema, field) {
			continue
		}
		if !field.GetNullable() {
			field.Nullable = true
		}
		if _, ok := structColumns[field]; ok && field.GetTypeSchema() != nil {
			field.TypeSchema.Nullable = true
		}
	}

	return nil
}

// externalStructMappings validates Struct parent and child external_field
// mappings before any schema mutation. Every Struct parent in an external
// collection must explicitly set external_field.
func externalStructMappings(schema *schemapb.CollectionSchema) (map[*schemapb.FieldSchema]string, error) {
	mappings := make(map[*schemapb.FieldSchema]string)
	isMilvusTable := isMilvusTableStorageSpec(schema.GetExternalSpec())
	seenParentExt := make(map[string]string, len(schema.GetStructArrayFields()))
	for _, parent := range schema.GetStructArrayFields() {
		parentExt := parent.GetExternalField()
		if parentExt == "" {
			return nil, merr.WrapErrParameterInvalidMsg("struct field '%s' in external collection %s must have external_field mapping", parent.GetName(), schema.GetName())
		}
		if prev, dup := seenParentExt[parentExt]; dup {
			return nil, merr.WrapErrParameterInvalidMsg("external_field %q is mapped by multiple struct fields: %q and %q", parentExt, prev, parent.GetName())
		}
		seenParentExt[parentExt] = parent.GetName()
		if !isMilvusTable {
			// A parent Arrow column can back its children, but cannot also be
			// interpreted as an unrelated top-level scalar or JSON field.
			for _, field := range schema.GetFields() {
				if field.GetExternalField() != "" && field.GetExternalField() == parentExt {
					return nil, merr.WrapErrParameterInvalidMsg("external_field %q on field %q conflicts with Struct parent %q (external_field=%q)", field.GetExternalField(), field.GetName(), parent.GetName(), parentExt)
				}
			}
		}
		for _, field := range parent.GetFields() {
			shortName := field.GetName()
			if IsStructSubField(shortName) {
				prefix := parent.GetName() + "["
				if !strings.HasPrefix(shortName, prefix) || !strings.HasSuffix(shortName, "]") {
					return nil, merr.WrapErrParameterInvalidMsg("struct %q child %q has an invalid source path", parent.GetName(), field.GetName())
				}
				shortName = shortName[len(prefix) : len(shortName)-1]
			}
			expectedExt := ConcatStructFieldName(parentExt, shortName)
			if field.GetExternalField() != "" && field.GetExternalField() != expectedExt {
				return nil, merr.WrapErrParameterInvalidMsg("struct %q child %q must map to %q; external_field=%q", parent.GetName(), field.GetName(), expectedExt, field.GetExternalField())
			}
			mappings[field] = expectedExt
		}
	}
	return mappings, nil
}

// externalStructParent returns the physical external column name of the Struct
// parent that owns field, using schema membership rather than parsing arbitrary
// source column names.
func externalStructParent(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema) string {
	if field == nil {
		return ""
	}
	for _, parent := range schema.GetStructArrayFields() {
		for _, child := range parent.GetFields() {
			if child == field || (field.GetFieldID() != 0 && child.GetFieldID() == field.GetFieldID()) {
				if parent.GetExternalField() != "" {
					return parent.GetExternalField()
				}
				return parent.GetName()
			}
		}
	}
	return ""
}

func validateUniqueExternalFieldOwners(externalFieldOwners map[string][]*schemapb.FieldSchema) error {
	for ext, owners := range externalFieldOwners {
		if len(owners) <= 1 {
			continue
		}
		parts := make([]string, 0, len(owners))
		for _, f := range owners {
			parts = append(parts, fmt.Sprintf("%s (%s)", f.GetName(), f.GetDataType().String()))
		}
		return merr.WrapErrParameterInvalidMsg("external_field %q is mapped by multiple fields: %s; each external_field must be referenced by at most one user field",
			ext, strings.Join(parts, ", "))
	}
	return nil
}

func externalGeneratedColumnOwners(schema *schemapb.CollectionSchema) map[string]*schemapb.FieldSchema {
	generatedColumns := make(map[string]*schemapb.FieldSchema)
	for _, field := range schema.GetFields() {
		if field.GetFieldID() == 0 {
			continue
		}
		if IsFunctionOutputField(schema, field) {
			generatedColumns[strconv.FormatInt(field.GetFieldID(), 10)] = field
		}
	}
	return generatedColumns
}

func isExternalGeneratedField(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema) bool {
	return IsFunctionOutputField(schema, field)
}

func hasFunctionOutput(schema *schemapb.CollectionSchema) bool {
	if schema == nil {
		return false
	}
	for _, field := range schema.GetFields() {
		if IsFunctionOutputField(schema, field) {
			return true
		}
	}
	for _, fn := range schema.GetFunctions() {
		if len(fn.GetOutputFieldNames()) > 0 || len(fn.GetOutputFieldIds()) > 0 {
			return true
		}
	}
	return false
}

// ValidateExternalCollectionResolvedSchema checks external-collection
// constraints after RootCoord has resolved field IDs and function output IDs.
// At this point generated function outputs can be matched by their field-ID
// based external column names, so this is the shared post-resolution validation
// boundary for create, add-field, and alter-schema flows. Keep external user
// field checks here as well so those flows consistently reject unsupported
// source field types, duplicate external_field owners, and mappings that
// collide with generated output columns.
func ValidateExternalCollectionResolvedSchema(schema *schemapb.CollectionSchema) error {
	if !IsExternalCollection(schema) {
		return nil
	}
	if _, err := externalStructMappings(schema); err != nil {
		return err
	}
	if NewStorageColumnResolver(schema).IsMilvusTable() && hasFunctionOutput(schema) {
		return merr.WrapErrParameterInvalidMsg("milvus-table external collection %s does not support function output fields", schema.GetName())
	}
	generatedColumns := externalGeneratedColumnOwners(schema)
	externalFieldOwners := make(map[string][]*schemapb.FieldSchema)
	for _, field := range GetAllFieldSchemas(schema) {
		if IsExternalSystemOrVirtualField(field.GetName()) {
			continue
		}
		if isExternalGeneratedField(schema, field) {
			if field.GetExternalField() != "" {
				return merr.WrapErrParameterInvalidMsg("function output field '%s' in external collection %s must not have external_field mapping", field.GetName(), schema.GetName())
			}
			continue
		}
		if err := validateExternalFieldTypeForSchema(schema, field); err != nil {
			return err
		}
		ext := field.GetExternalField()
		if ext == "" {
			continue
		}
		outputField, ok := generatedColumns[ext]
		if !ok {
			externalFieldOwners[ext] = append(externalFieldOwners[ext], field)
			continue
		}
		return merr.WrapErrParameterInvalidMsg("external_field %q on field '%s' in external collection %s conflicts with generated function output field '%s' (field id %d)",
			ext, field.GetName(), schema.GetName(), outputField.GetName(), outputField.GetFieldID())
	}
	return validateUniqueExternalFieldOwners(externalFieldOwners)
}

func hasUserPrimaryKey(schema *schemapb.CollectionSchema) bool {
	for _, field := range schema.GetFields() {
		if field.GetIsPrimaryKey() && !IsExternalSystemOrVirtualField(field.GetName()) {
			return true
		}
	}
	return false
}

func isMilvusTableExternalSpec(externalSpec string) (bool, error) {
	spec, err := specutil.ParseExternalSpec(externalSpec)
	if err != nil {
		return false, err
	}
	return spec.Format == specutil.FormatMilvusTable, nil
}

// IsExternalSystemOrVirtualField returns true for names reserved by the
// external-table pipeline (RowID, Timestamp, VirtualPK) and never present in
// user-provided external source data.
func IsExternalSystemOrVirtualField(name string) bool {
	return name == common.RowIDFieldName ||
		name == common.TimeStampFieldName ||
		name == common.VirtualPKFieldName
}

func isExternalSystemOrVirtualField(name string) bool {
	return IsExternalSystemOrVirtualField(name)
}

// ValidateMilvusTableSchemaIdentity checks that every target milvus-table data
// field maps to exactly one source snapshot data field through ExternalField.
// Struct children may be projected by name; selected children retain their
// definitions and parent membership. Target function output fields are unsupported.
// Unmapped source fields are optional. Source function outputs are optional
// source columns: a target ordinary field may map to them. Target and source
// field IDs are independent. Refresh checks source field ID stability against
// persisted manifest bindings separately from this logical schema validation.
func ValidateMilvusTableSchemaIdentity(target, source *schemapb.CollectionSchema) error {
	if target == nil {
		return merr.WrapErrParameterInvalidMsg("target schema is nil")
	}
	if source == nil {
		return merr.WrapErrParameterInvalidMsg("source snapshot schema is nil")
	}
	if target.GetEnableDynamicField() != source.GetEnableDynamicField() {
		return merr.WrapErrParameterInvalidMsg("dynamic field setting mismatch: target=%v source=%v",
			target.GetEnableDynamicField(), source.GetEnableDynamicField())
	}

	// Struct shape is defined by the parent; selected children must belong to
	// that same source parent even when their target IDs are allocated separately.
	sourceStructs := make(map[string]*schemapb.StructArrayFieldSchema)
	sourceParents := make(map[string]string)
	for _, parent := range source.GetStructArrayFields() {
		sourceStructs[parent.GetName()] = parent
		for _, field := range parent.GetFields() {
			sourceParents[field.GetName()] = parent.GetName()
		}
	}
	targetParents := make(map[string]string)
	seenParents := make(map[string]bool)
	seenSourceParents := make(map[string]string)
	for _, parent := range target.GetStructArrayFields() {
		sourceParentName := parent.GetExternalField()
		if sourceParentName == "" {
			return merr.WrapErrParameterInvalidMsg("target struct %q must set external_field mapping to a source snapshot struct", parent.GetName())
		}
		original, ok := sourceStructs[sourceParentName]
		if !ok {
			return merr.WrapErrParameterInvalidMsg("target struct %q (external_field=%q) is missing from the source snapshot", parent.GetName(), sourceParentName)
		}
		if seenParents[parent.GetName()] {
			return merr.WrapErrParameterInvalidMsg("duplicate target struct %q", parent.GetName())
		}
		seenParents[parent.GetName()] = true
		if prev, dup := seenSourceParents[sourceParentName]; dup {
			return merr.WrapErrParameterInvalidMsg("source snapshot struct %q is mapped by multiple target structs: %q and %q", sourceParentName, prev, parent.GetName())
		}
		seenSourceParents[sourceParentName] = parent.GetName()
		if len(parent.GetFields()) == 0 {
			return merr.WrapErrParameterInvalidMsg("target struct %q must select at least one source child", parent.GetName())
		}
		left := proto.Clone(parent).(*schemapb.StructArrayFieldSchema)
		right := proto.Clone(original).(*schemapb.StructArrayFieldSchema)
		left.Name, right.Name = "", ""
		left.ExternalField, right.ExternalField = "", ""
		left.Fields, right.Fields = nil, nil
		left.Description, right.Description = "", ""
		left.TypeParams = normalizeMilvusTableKVPairs(left.TypeParams)
		right.TypeParams = normalizeMilvusTableKVPairs(right.TypeParams)
		left.FieldID, right.FieldID = 0, 0
		if !proto.Equal(left, right) {
			return merr.WrapErrParameterInvalidMsg("struct definition mismatch for %q", parent.GetName())
		}
		for _, field := range parent.GetFields() {
			targetParents[field.GetName()] = sourceParentName
		}
	}
	for _, field := range GetAllFieldSchemas(target) {
		if sourceParent := targetParents[field.GetName()]; sourceParent != "" {
			shortName, err := ExtractStructFieldName(field.GetName())
			if err != nil {
				return merr.WrapErrParameterInvalidMsg("struct child %q has an invalid name", field.GetName())
			}
			expectedExt := ConcatStructFieldName(sourceParent, shortName)
			if field.GetExternalField() != expectedExt {
				return merr.WrapErrParameterInvalidMsg("struct child %q must map to %q; external_field=%q", field.GetName(), expectedExt, field.GetExternalField())
			}
		}
		if targetParents[field.GetName()] != sourceParents[field.GetExternalField()] {
			return merr.WrapErrParameterInvalidMsg("source struct membership mismatch for field %q", field.GetName())
		}
	}
	if hasFunctionOutput(target) {
		return merr.WrapErrParameterInvalidMsg("milvus-table external collection %s does not support function output fields", target.GetName())
	}

	targetFields := milvusTableMappableUserFieldMap(target)
	allSourceFields := milvusTableUserFieldMap(source)
	targetFieldCount := milvusTableMappableUserFieldCount(target)
	if targetFieldCount != len(targetFields) {
		return merr.WrapErrParameterInvalidMsg("duplicate target field names")
	}
	targetUsesVirtualPK := milvusTableUsesVirtualPrimaryKey(target)
	mappedSourceFields := make(map[string]string, len(targetFields))
	for targetName, targetField := range targetFields {
		sourceName := targetField.GetExternalField()
		if sourceName == "" {
			return merr.WrapErrParameterInvalidMsg("target field %q must set external_field mapping to a source snapshot field", targetName)
		}
		sourceField, ok := allSourceFields[sourceName]
		if !ok {
			return merr.WrapErrParameterInvalidMsg("target field %q maps to source field %q, but source snapshot schema has no such field",
				targetName, sourceName)
		}
		if owner, ok := mappedSourceFields[sourceName]; ok {
			return merr.WrapErrParameterInvalidMsg("source snapshot field %q is mapped by multiple target fields: %q and %q",
				sourceName, owner, targetName)
		}
		mappedSourceFields[sourceName] = targetName
		if err := validateMilvusTableFieldIdentity(targetField, sourceField, targetUsesVirtualPK, IsFunctionOutputField(source, sourceField)); err != nil {
			return merr.Wrapf(err, "field %q mapped to source field %q", targetName, sourceName)
		}
	}
	for sourceName, sourceField := range allSourceFields {
		if !sourceField.GetIsPrimaryKey() && !sourceField.GetIsPartitionKey() && !sourceField.GetIsClusteringKey() {
			continue
		}
		if _, mapped := mappedSourceFields[sourceName]; !mapped {
			return merr.WrapErrParameterInvalidMsg("source snapshot field %q is not mapped by target schema", sourceName)
		}
	}
	return nil
}

// IsFunctionOutputField reports whether field is marked as a collection
// function output. Create/alter paths are expected to normalize this marker
// before schema validation and storage column resolution.
func IsFunctionOutputField(_ *schemapb.CollectionSchema, field *schemapb.FieldSchema) bool {
	return field != nil && field.GetIsFunctionOutput()
}

type storageColumnResolverConfig struct {
	externalSpec string
}

// StorageColumnResolverOption configures StorageColumnResolver.
type StorageColumnResolverOption func(*storageColumnResolverConfig)

// WithStorageColumnExternalSpec lets callers provide the external spec carried
// by the source manifest context. It is only an override hint; if it does not
// resolve to milvus-table, the resolver still falls back to schema.ExternalSpec.
func WithStorageColumnExternalSpec(externalSpec string) StorageColumnResolverOption {
	return func(config *storageColumnResolverConfig) {
		config.externalSpec = externalSpec
	}
}

// StorageColumnResolver centralizes the mapping from Milvus fields to physical
// storage columns. Source columns are columns read from the user's external
// source; manifest-stored columns are columns read from Milvus segment
// manifests after refresh or function execution.
type StorageColumnResolver struct {
	schema        *schemapb.CollectionSchema
	hasSource     bool
	isMilvusTable bool
}

// NewStorageColumnResolver builds a resolver from schema.ExternalSpec. Callers
// should prefer schema as the source of truth; use WithStorageColumnExternalSpec
// only for legacy paths where an external filesystem context carries the spec.
func NewStorageColumnResolver(schema *schemapb.CollectionSchema, opts ...StorageColumnResolverOption) *StorageColumnResolver {
	config := &storageColumnResolverConfig{}
	for _, opt := range opts {
		if opt != nil {
			opt(config)
		}
	}

	hasSource := false
	isMilvusTable := false
	if config.externalSpec != "" {
		isMilvusTable = isMilvusTableStorageSpec(config.externalSpec)
	}
	if schema != nil {
		hasSource = schema.GetExternalSource() != ""
		if !isMilvusTable {
			isMilvusTable = isMilvusTableStorageSpec(schema.GetExternalSpec())
		}
	}

	return &StorageColumnResolver{
		schema:        schema,
		hasSource:     hasSource,
		isMilvusTable: isMilvusTable,
	}
}

// isMilvusTableStorageSpec treats a spec that does not parse as not
// milvus-table. That includes a persisted spec that sets a key twice (see
// specutil.ValidateExternalSpecKeys). Reading such a collection's data still
// fails, because specutil.NormalizeExternalSpec rejects the same spec before
// it is passed to native code.
func isMilvusTableStorageSpec(externalSpec string) bool {
	spec, err := specutil.ParseExternalSpec(externalSpec)
	return err == nil && spec.Format == specutil.FormatMilvusTable
}

// IsMilvusTable reports whether the resolver is using milvus-table physical
// column rules.
func (r *StorageColumnResolver) IsMilvusTable() bool {
	return r != nil && r.isMilvusTable
}

// SourceDataColumnName returns the physical column name in the external source.
// Function outputs are target-local generated columns and are never source data.
func (r *StorageColumnResolver) SourceDataColumnName(field *schemapb.FieldSchema) (string, bool) {
	if field == nil {
		return "", false
	}
	var schema *schemapb.CollectionSchema
	if r != nil {
		schema = r.schema
	}
	if IsFunctionOutputField(schema, field) {
		return "", false
	}
	if IsExternalSystemOrVirtualField(field.GetName()) {
		return "", false
	}
	if r != nil && r.isMilvusTable {
		return strconv.FormatInt(field.GetFieldID(), 10), true
	}
	if extField := field.GetExternalField(); extField != "" {
		if r != nil {
			if parent := externalStructParent(r.schema, field); parent != "" {
				return parent, true
			}
		}
		return extField, true
	}
	return "", false
}

// SourceDataColumnNames returns source physical columns required by refresh,
// including parent columns shared by ordinary Struct children. Milvus-table
// addresses Struct leaves by numeric field IDs and includes
// insert timestamps when retaining a source primary key.
func (r *StorageColumnResolver) SourceDataColumnNames() []string {
	if r == nil || r.schema == nil {
		return nil
	}
	columns := make([]string, 0, len(GetAllFieldSchemas(r.schema)))
	for _, field := range GetAllFieldSchemas(r.schema) {
		columnName, ok := r.SourceDataColumnName(field)
		if ok {
			if !slices.Contains(columns, columnName) {
				columns = append(columns, columnName)
			}
		} else if !r.hasSource && !r.isMilvusTable && !IsFunctionOutputField(r.schema, field) && !IsExternalSystemOrVirtualField(field.GetName()) {
			// Preserve the historical helper behavior for non-external schemas:
			// callers that use this on ordinary schemas get field names.
			columns = append(columns, field.GetName())
		}
	}
	if r.isMilvusTable && hasUserPrimaryKey(r.schema) {
		// Real-PK milvus-table segments import source deltalogs. Keep the
		// source insert timestamp column so segcore can preserve Milvus
		// delete/reinsert ordering when loading those deltas.
		columns = append(columns, strconv.FormatInt(common.TimeStampField, 10))
	}
	if len(columns) == 0 {
		return nil
	}
	return columns
}

// IsSourceDataField reports whether the field is backed by user external source
// data. It intentionally excludes ordinary non-external fields.
func (r *StorageColumnResolver) IsSourceDataField(field *schemapb.FieldSchema) bool {
	_, ok := r.SourceDataColumnName(field)
	return ok
}

// ManifestStoredColumnName returns the physical column name used when reading a
// Milvus segment manifest. For milvus-table, refreshed source fields and
// target-local function outputs are addressed by numeric field IDs; virtual PK
// is not stored as a source column.
func (r *StorageColumnResolver) ManifestStoredColumnName(field *schemapb.FieldSchema) (string, bool) {
	if field == nil {
		return "", false
	}
	if r != nil && r.isMilvusTable {
		if field.GetName() == common.VirtualPKFieldName {
			return "", false
		}
		return strconv.FormatInt(field.GetFieldID(), 10), true
	}
	if extField := field.GetExternalField(); extField != "" {
		if r != nil {
			if parent := externalStructParent(r.schema, field); parent != "" {
				return parent, true
			}
		}
		return extField, true
	}
	return strconv.FormatInt(field.GetFieldID(), 10), true
}

// ManifestStoredFields returns all fields that can be read from a segment
// manifest with ManifestStoredColumnName.
func (r *StorageColumnResolver) ManifestStoredFields() []*schemapb.FieldSchema {
	if r == nil || r.schema == nil {
		return nil
	}
	allFields := GetAllFieldSchemas(r.schema)
	fields := make([]*schemapb.FieldSchema, 0, len(allFields))
	for _, field := range allFields {
		if _, ok := r.ManifestStoredColumnName(field); ok {
			fields = append(fields, field)
		}
	}
	return fields
}

func milvusTableUserFieldMap(schema *schemapb.CollectionSchema) map[string]*schemapb.FieldSchema {
	fields := make(map[string]*schemapb.FieldSchema, len(GetAllFieldSchemas(schema)))
	for _, field := range GetAllFieldSchemas(schema) {
		if isExternalSystemOrVirtualField(field.GetName()) {
			continue
		}
		fields[field.GetName()] = field
	}
	return fields
}

func milvusTableMappableUserFieldMap(schema *schemapb.CollectionSchema) map[string]*schemapb.FieldSchema {
	fields := make(map[string]*schemapb.FieldSchema, len(GetAllFieldSchemas(schema)))
	for _, field := range GetAllFieldSchemas(schema) {
		if isExternalSystemOrVirtualField(field.GetName()) || IsFunctionOutputField(schema, field) {
			continue
		}
		fields[field.GetName()] = field
	}
	return fields
}

func milvusTableMappableUserFieldCount(schema *schemapb.CollectionSchema) int {
	count := 0
	for _, field := range GetAllFieldSchemas(schema) {
		if isExternalSystemOrVirtualField(field.GetName()) || IsFunctionOutputField(schema, field) {
			continue
		}
		count++
	}
	return count
}

func milvusTableUsesVirtualPrimaryKey(schema *schemapb.CollectionSchema) bool {
	for _, field := range schema.GetFields() {
		if field.GetIsPrimaryKey() {
			return field.GetName() == common.VirtualPKFieldName
		}
	}
	return false
}

func validateMilvusTableFieldIdentity(target, source *schemapb.FieldSchema, targetUsesVirtualPK bool, sourceFunctionOutputAsDataField bool) error {
	sourcePKAsDataField := targetUsesVirtualPK && source.GetIsPrimaryKey() && !target.GetIsPrimaryKey()
	targetComparable := comparableMilvusTableField(target, sourcePKAsDataField, false)
	sourceComparable := comparableMilvusTableField(source, sourcePKAsDataField, sourceFunctionOutputAsDataField)
	if !proto.Equal(targetComparable, sourceComparable) {
		return merr.WrapErrParameterInvalidMsg("definition mismatch between target and source snapshot schema")
	}
	return nil
}

func comparableMilvusTableField(field *schemapb.FieldSchema, sourcePKAsDataField bool, sourceFunctionOutputAsDataField bool) *schemapb.FieldSchema {
	clone := proto.Clone(field).(*schemapb.FieldSchema)
	clone.FieldID = 0
	if sourcePKAsDataField {
		clone.IsPrimaryKey = false
		clone.AutoID = false
	}
	if sourceFunctionOutputAsDataField {
		clone.IsFunctionOutput = false
	}
	// Internal provenance and text-admission markers are absent from the
	// public schema used to declare the target projection.
	stripStructAdded := IsStructSubField(field.GetName())
	clone.TypeParams = slices.DeleteFunc(clone.TypeParams, func(kv *commonpb.KeyValuePair) bool {
		return kv.GetKey() == common.ArrayTextMatchKey ||
			(stripStructAdded && kv.GetKey() == common.StructSubFieldAddedKey)
	})
	clone.Name = ""
	clone.ExternalField = ""
	clone.Description = ""
	clone.TypeParams = normalizeMilvusTableKVPairs(clone.GetTypeParams())
	clone.IndexParams = normalizeMilvusTableKVPairs(clone.GetIndexParams())
	return clone
}

func normalizeMilvusTableKVPairs(kvs []*commonpb.KeyValuePair) []*commonpb.KeyValuePair {
	if len(kvs) == 0 {
		return nil
	}
	out := make([]*commonpb.KeyValuePair, 0, len(kvs))
	for _, kv := range kvs {
		out = append(out, &commonpb.KeyValuePair{Key: kv.GetKey(), Value: kv.GetValue()})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].GetKey() == out[j].GetKey() {
			return out[i].GetValue() < out[j].GetValue()
		}
		return out[i].GetKey() < out[j].GetKey()
	})
	return out
}

// validateExternalFieldTypeForSchema admits native list arrays for snapshots and declared Struct children.
func validateExternalFieldTypeForSchema(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema) error {
	if (isMilvusTableStorageSpec(schema.GetExternalSpec()) || externalStructParent(schema, field) != "") && IsNativeListArrayField(field) {
		return ValidateFieldTypeSchema(field)
	}
	return validateExternalFieldType(schema.GetName(), field)
}

// validateExternalFieldType applies external-collection restrictions that
// depend on the complete field schema, not only its top-level data type.
func validateExternalFieldType(collectionName string, field *schemapb.FieldSchema) error {
	if field.GetElementNullable() &&
		(field.GetDataType() == schemapb.DataType_Array || field.GetDataType() == schemapb.DataType_ArrayOfVector) {
		return merr.WrapErrParameterInvalidMsg("element-nullable %s field %s in external collection %s is not supported yet",
			field.GetDataType().String(), field.GetName(), collectionName)
	}
	if IsNestedArrayTypeSchema(field.GetTypeSchema()) {
		return merr.WrapErrParameterInvalidMsg("external collection %s does not support recursive ARRAY field %s",
			collectionName, field.GetName())
	}
	if !isExternalFieldTypeSupported(field.GetDataType()) {
		return merr.WrapErrParameterInvalidMsg("external collection %s does not support field type %s on field %s",
			collectionName, field.GetDataType().String(), field.GetName())
	}
	return nil
}

// isExternalFieldTypeSupported returns true if the given data type can be
// reliably used in external collections (both load and take modes).
//
// Sparse source columns are normalized from Arrow map/struct containers to
// the Milvus-native sparse binary representation at read time.
func isExternalFieldTypeSupported(dt schemapb.DataType) bool {
	switch dt {
	case schemapb.DataType_Bool,
		schemapb.DataType_Int8,
		schemapb.DataType_Int16,
		schemapb.DataType_Int32,
		schemapb.DataType_Int64,
		schemapb.DataType_Float,
		schemapb.DataType_Double,
		schemapb.DataType_VarChar,
		schemapb.DataType_Text,
		schemapb.DataType_JSON,
		schemapb.DataType_Array,
		schemapb.DataType_Timestamptz,
		schemapb.DataType_Geometry,
		schemapb.DataType_FloatVector,
		schemapb.DataType_Float16Vector,
		schemapb.DataType_BFloat16Vector,
		schemapb.DataType_BinaryVector,
		schemapb.DataType_Int8Vector,
		schemapb.DataType_SparseFloatVector,
		schemapb.DataType_ArrayOfVector:
		return true
	default:
		return false
	}
}

func IsFieldSparseFloatVector(schema *schemapb.CollectionSchema, fieldID int64) bool {
	fieldSchema := GetField(schema, fieldID)
	return fieldSchema != nil && IsSparseFloatVectorType(fieldSchema.DataType)
}

// GetPartitionKeyFieldSchema get partition field schema from collection schema
func GetPartitionKeyFieldSchema(schema *schemapb.CollectionSchema) (*schemapb.FieldSchema, error) {
	for _, fieldSchema := range schema.GetFields() {
		if fieldSchema.IsPartitionKey {
			return fieldSchema, nil
		}
	}

	return nil, merr.WrapErrParameterInvalidMsg("partition key field is not found")
}

// GetDynamicField returns the dynamic field if it exists.
func GetDynamicField(schema *schemapb.CollectionSchema) *schemapb.FieldSchema {
	for _, fieldSchema := range schema.GetFields() {
		if fieldSchema.GetIsDynamic() {
			return fieldSchema
		}
	}
	return nil
}

// HasPartitionKey check if a collection schema has PartitionKey field
func HasPartitionKey(schema *schemapb.CollectionSchema) bool {
	for _, fieldSchema := range schema.Fields {
		if fieldSchema.IsPartitionKey {
			return true
		}
	}
	return false
}

func IsFieldDataTypeSupportMaterializedView(fieldSchema *schemapb.FieldSchema) bool {
	return IsIntegerType(fieldSchema.DataType) || IsStringType(fieldSchema.DataType)
}

// HasClusterKey check if a collection schema has ClusterKey field
func HasClusterKey(schema *schemapb.CollectionSchema) bool {
	for _, fieldSchema := range schema.Fields {
		if fieldSchema.IsClusteringKey {
			return true
		}
	}
	return false
}

// GetPrimaryFieldData get primary field data from all field data inserted from sdk
func GetPrimaryFieldData(datas []*schemapb.FieldData, primaryFieldSchema *schemapb.FieldSchema) (*schemapb.FieldData, error) {
	primaryFieldID := primaryFieldSchema.FieldID
	primaryFieldName := primaryFieldSchema.Name

	var primaryFieldData *schemapb.FieldData
	for _, field := range datas {
		if field.FieldId == primaryFieldID || field.FieldName == primaryFieldName {
			primaryFieldData = field
			break
		}
	}

	if primaryFieldData == nil {
		return nil, merr.WrapErrParameterInvalidMsg("can't find data for primary field: %v", primaryFieldName)
	}

	return primaryFieldData, nil
}

func GetField(schema *schemapb.CollectionSchema, fieldID int64) *schemapb.FieldSchema {
	preficate := func(field *schemapb.FieldSchema) bool {
		return field.GetFieldID() == fieldID
	}

	if field := lo.FindOrElse(schema.GetFields(), nil, preficate); field != nil {
		return field
	}

	for _, structField := range schema.GetStructArrayFields() {
		if field := lo.FindOrElse(structField.Fields, nil, preficate); field != nil {
			return field
		}
	}

	return nil
}

func GetFieldByName(schema *schemapb.CollectionSchema, fieldName string) *schemapb.FieldSchema {
	preficate := func(field *schemapb.FieldSchema) bool {
		return field.GetName() == fieldName
	}

	if field := lo.FindOrElse(schema.GetFields(), nil, preficate); field != nil {
		return field
	}

	for _, structField := range schema.GetStructArrayFields() {
		if field := lo.FindOrElse(structField.Fields, nil, preficate); field != nil {
			return field
		}
	}

	return nil
}

func GetFunctionOutputField(schema *schemapb.CollectionSchema, fn *schemapb.FunctionSchema) *schemapb.FieldSchema {
	if outputIDs := fn.GetOutputFieldIds(); len(outputIDs) > 0 {
		return GetField(schema, outputIDs[0])
	}
	if outputNames := fn.GetOutputFieldNames(); len(outputNames) > 0 {
		return GetFieldByName(schema, outputNames[0])
	}
	return nil
}

// GetFieldByID returns the field schema with the given field ID, or nil if not found.
func GetFieldByID(schema *schemapb.CollectionSchema, fieldID int64) *schemapb.FieldSchema {
	predicate := func(field *schemapb.FieldSchema) bool {
		return field.GetFieldID() == fieldID
	}
	if field := lo.FindOrElse(schema.GetFields(), nil, predicate); field != nil {
		return field
	}
	for _, structField := range schema.GetStructArrayFields() {
		if field := lo.FindOrElse(structField.Fields, nil, predicate); field != nil {
			return field
		}
	}
	return nil
}

func IsPrimaryFieldDataExist(datas []*schemapb.FieldData, primaryFieldSchema *schemapb.FieldSchema) bool {
	primaryFieldID := primaryFieldSchema.FieldID
	primaryFieldName := primaryFieldSchema.Name

	var primaryFieldData *schemapb.FieldData
	for _, field := range datas {
		if field.FieldId == primaryFieldID || field.FieldName == primaryFieldName {
			primaryFieldData = field
			break
		}
	}

	return primaryFieldData != nil
}

func IsAutoPKField(field *schemapb.FieldSchema) bool {
	return field.GetIsPrimaryKey() && field.GetAutoID()
}

func AppendSystemFields(schema *schemapb.CollectionSchema) *schemapb.CollectionSchema {
	newSchema := proto.Clone(schema).(*schemapb.CollectionSchema)
	newSchema.Fields = append(newSchema.Fields, &schemapb.FieldSchema{
		FieldID:      int64(common.RowIDField),
		Name:         common.RowIDFieldName,
		IsPrimaryKey: false,
		DataType:     schemapb.DataType_Int64,
	})
	newSchema.Fields = append(newSchema.Fields, &schemapb.FieldSchema{
		FieldID:      int64(common.TimeStampField),
		Name:         common.TimeStampFieldName,
		IsPrimaryKey: false,
		DataType:     schemapb.DataType_Int64,
	})
	return newSchema
}

func GetId(src *schemapb.IDs, idx int) (int, any) {
	switch src.IdField.(type) {
	case *schemapb.IDs_IntId:
		return 8, src.GetIntId().Data[idx]
	case *schemapb.IDs_StrId:
		return len(src.GetStrId().Data[idx]), src.GetStrId().Data[idx]
	default:
		panic("unknown pk type")
	}
}

func AppendID(dst *schemapb.IDs, src any) {
	switch value := src.(type) {
	case int64:
		if dst.GetIdField() == nil {
			dst.IdField = &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: []int64{value},
				},
			}
		} else {
			dst.GetIntId().Data = append(dst.GetIntId().Data, value)
		}
	case string:
		if dst.GetIdField() == nil {
			dst.IdField = &schemapb.IDs_StrId{
				StrId: &schemapb.StringArray{
					Data: []string{value},
				},
			}
		} else {
			dst.GetStrId().Data = append(dst.GetStrId().Data, value)
		}
	default:
		// TODO
	}
}

func AppendIDs(dst *schemapb.IDs, src *schemapb.IDs, idx int) {
	switch src.IdField.(type) {
	case *schemapb.IDs_IntId:
		if dst.GetIdField() == nil {
			dst.IdField = &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: []int64{src.GetIntId().Data[idx]},
				},
			}
		} else {
			dst.GetIntId().Data = append(dst.GetIntId().Data, src.GetIntId().Data[idx])
		}
	case *schemapb.IDs_StrId:
		if dst.GetIdField() == nil {
			dst.IdField = &schemapb.IDs_StrId{
				StrId: &schemapb.StringArray{
					Data: []string{src.GetStrId().Data[idx]},
				},
			}
		} else {
			dst.GetStrId().Data = append(dst.GetStrId().Data, src.GetStrId().Data[idx])
		}
	default:
		// TODO
	}
}

func GetSizeOfIDs(data *schemapb.IDs) int {
	result := 0
	if data.GetIdField() == nil {
		return result
	}

	switch data.GetIdField().(type) {
	case *schemapb.IDs_IntId:
		result = len(data.GetIntId().GetData())
	case *schemapb.IDs_StrId:
		result = len(data.GetStrId().GetData())
	default:
		// TODO::
	}

	return result
}

func GetPKSize(fieldData *schemapb.FieldData) int {
	switch fieldData.GetType() {
	case schemapb.DataType_Int64:
		return len(fieldData.GetScalars().GetLongData().GetData())
	case schemapb.DataType_VarChar:
		return len(fieldData.GetScalars().GetStringData().GetData())
	}
	return 0
}

func IsPrimaryFieldType(dataType schemapb.DataType) bool {
	if dataType == schemapb.DataType_Int64 || dataType == schemapb.DataType_VarChar {
		return true
	}

	return false
}

func GetPK(data *schemapb.IDs, idx int64) interface{} {
	if int64(GetSizeOfIDs(data)) <= idx {
		return nil
	}
	switch data.GetIdField().(type) {
	case *schemapb.IDs_IntId:
		return data.GetIntId().GetData()[idx]
	case *schemapb.IDs_StrId:
		return data.GetStrId().GetData()[idx]
	}
	return nil
}

func GetDataIterator(field *schemapb.FieldData) func(int) any {
	if validData := GetFieldDataValidData(field); len(validData) > 0 {
		if IsCompactNullableVectorFieldData(field) {
			idxs, _ := BuildNullableVectorDataIndices(validData)
			return func(idx int) any {
				if idxs[idx] == -1 {
					return nil
				}
				return getData(field, idxs[idx])
			}
		}
		idxs := CompactScalarDataIndices(field)
		if idxs == nil {
			// Full-size format: data array has the same length as ValidData,
			// values at invalid positions are zero-filled. Use direct indexing.
			return func(idx int) any {
				if !validData[idx] {
					return nil
				}
				return getData(field, idx)
			}
		}

		return func(idx int) any {
			if idxs[idx] == -1 {
				return nil
			}
			return getData(field, idxs[idx])
		}
	}
	return func(idx int) any {
		return getData(field, idx)
	}
}

// CompactScalarDataIndices maps logical rows to payload slots for compact
// scalar fields, as used by group keys. Dense fields need no index table.
func CompactScalarDataIndices(field *schemapb.FieldData) []int {
	valid := GetFieldDataValidData(field)
	if len(valid) == 0 || getScalarDataLen(field) == len(valid) {
		return nil
	}
	idxs, _ := BuildNullableVectorDataIndices(valid)
	return idxs
}

// getScalarDataLen returns the length of the scalar data array in a FieldData.
// For vector types or unrecognized types, returns -1.
func getScalarDataLen(field *schemapb.FieldData) int {
	switch field.GetType() {
	case schemapb.DataType_Bool:
		return len(field.GetScalars().GetBoolData().GetData())
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		return len(field.GetScalars().GetIntData().GetData())
	case schemapb.DataType_Int64:
		return len(field.GetScalars().GetLongData().GetData())
	case schemapb.DataType_Float:
		return len(field.GetScalars().GetFloatData().GetData())
	case schemapb.DataType_Double:
		return len(field.GetScalars().GetDoubleData().GetData())
	case schemapb.DataType_Timestamptz:
		return len(field.GetScalars().GetTimestamptzData().GetData())
	case schemapb.DataType_VarChar, schemapb.DataType_Text:
		return len(field.GetScalars().GetStringData().GetData())
	}
	return -1
}

func getData(field *schemapb.FieldData, idx int) any {
	switch field.GetType() {
	case schemapb.DataType_Bool:
		return field.GetScalars().GetBoolData().GetData()[idx]
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		return field.GetScalars().GetIntData().GetData()[idx]
	case schemapb.DataType_Int64:
		return field.GetScalars().GetLongData().GetData()[idx]
	case schemapb.DataType_Float:
		return field.GetScalars().GetFloatData().GetData()[idx]
	case schemapb.DataType_Double:
		return field.GetScalars().GetDoubleData().GetData()[idx]
	case schemapb.DataType_Timestamptz:
		return field.GetScalars().GetTimestamptzData().GetData()[idx]
	case schemapb.DataType_VarChar, schemapb.DataType_Text:
		return field.GetScalars().GetStringData().GetData()[idx]
	case schemapb.DataType_FloatVector:
		dim := int(field.GetVectors().GetDim())
		return field.GetVectors().GetFloatVector().GetData()[idx*dim : (idx+1)*dim]
	case schemapb.DataType_BinaryVector:
		dim := int(field.GetVectors().GetDim())
		dataBytes := dim / 8
		return field.GetVectors().GetBinaryVector()[idx*dataBytes : (idx+1)*dataBytes]
	case schemapb.DataType_Float16Vector:
		dim := int(field.GetVectors().GetDim())
		dataBytes := dim * 2
		return field.GetVectors().GetFloat16Vector()[idx*dataBytes : (idx+1)*dataBytes]
	case schemapb.DataType_BFloat16Vector:
		dim := int(field.GetVectors().GetDim())
		dataBytes := dim * 2
		return field.GetVectors().GetBfloat16Vector()[idx*dataBytes : (idx+1)*dataBytes]
	case schemapb.DataType_SparseFloatVector:
		return field.GetVectors().GetSparseFloatVector().Contents[idx]
	case schemapb.DataType_Int8Vector:
		dim := int(field.GetVectors().GetDim())
		dataBytes := dim
		return field.GetVectors().GetInt8Vector()[idx*dataBytes : (idx+1)*dataBytes]
	}
	return nil
}

func AppendPKs(pks *schemapb.IDs, pk interface{}) {
	switch realPK := pk.(type) {
	case int64:
		if pks.GetIntId() == nil {
			pks.IdField = &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: make([]int64, 0),
				},
			}
		}
		pks.GetIntId().Data = append(pks.GetIntId().GetData(), realPK)
	case string:
		if pks.GetStrId() == nil {
			pks.IdField = &schemapb.IDs_StrId{
				StrId: &schemapb.StringArray{
					Data: make([]string, 0),
				},
			}
		}
		pks.GetStrId().Data = append(pks.GetStrId().GetData(), realPK)
	}
}

// SwapPK swaps i-th PK with j-th PK
func SwapPK(data *schemapb.IDs, i, j int) {
	switch f := data.GetIdField().(type) {
	case *schemapb.IDs_IntId:
		f.IntId.Data[i], f.IntId.Data[j] = f.IntId.Data[j], f.IntId.Data[i]
	case *schemapb.IDs_StrId:
		f.StrId.Data[i], f.StrId.Data[j] = f.StrId.Data[j], f.StrId.Data[i]
	}
}

// ComparePKInSlice returns if i-th PK < j-th PK
func ComparePKInSlice(data *schemapb.IDs, i, j int) bool {
	switch f := data.GetIdField().(type) {
	case *schemapb.IDs_IntId:
		return f.IntId.Data[i] < f.IntId.Data[j]
	case *schemapb.IDs_StrId:
		return f.StrId.Data[i] < f.StrId.Data[j]
	}
	return false
}

// ComparePK returns if i-th PK of dataA > j-th PK of dataB
func ComparePK(pkA, pkB interface{}) bool {
	switch v := pkA.(type) {
	case int64:
		return v < pkB.(int64)
	case string:
		return v < pkB.(string)
	}
	return false
}

// CompareSearchResultTieKey returns true if entry idxA of dataA orders before
// entry idxB of dataB by (PK, ElementIndex) when scores are equal.
func CompareSearchResultTieKey(dataA *schemapb.SearchResultData, idxA int64, dataB *schemapb.SearchResultData, idxB int64) bool {
	pkA := GetPK(dataA.GetIds(), idxA)
	pkB := GetPK(dataB.GetIds(), idxB)
	if ComparePK(pkA, pkB) {
		return true
	}
	if ComparePK(pkB, pkA) {
		return false
	}
	elemsA := dataA.GetElementIndices().GetData()
	elemsB := dataB.GetElementIndices().GetData()
	if idxA >= 0 && int(idxA) < len(elemsA) && idxB >= 0 && int(idxB) < len(elemsB) {
		return elemsA[idxA] < elemsB[idxB]
	}
	return false
}

type ResultWithID interface {
	GetIds() *schemapb.IDs
	GetHasMoreResult() bool
}

type ResultWithTimestamp interface {
	GetTimestamps() []int64
}

// SelectMinPK select the index of the minPK in results T of the cursors.
func SelectMinPK[T ResultWithID](results []T, cursors []int64) (int, bool) {
	var (
		sel               = -1
		drainResult       = false
		minIntPK    int64 = math.MaxInt64

		firstStr = true
		firstInt = true
		minStrPK string
	)
	for i, cursor := range cursors {
		// if cursor has run out of all results from one result and this result has more matched results
		// in this case we have tell reduce to stop because better results may be retrieved in the following iteration
		if int(cursor) >= GetSizeOfIDs(results[i].GetIds()) && (results[i].GetHasMoreResult()) {
			drainResult = true
			continue
		}

		pkInterface := GetPK(results[i].GetIds(), cursor)
		switch pk := pkInterface.(type) {
		case string:
			if firstStr || pk < minStrPK {
				firstStr = false
				minStrPK = pk
				sel = i
			}
		case int64:
			if firstInt || pk < minIntPK {
				firstInt = false
				minIntPK = pk
				sel = i
			}
		default:
			continue
		}
	}

	return sel, drainResult
}

func SelectMinPKWithTimestamp[T interface {
	ResultWithID
	ResultWithTimestamp
}](results []T, cursors []int64) (int, bool) {
	var (
		sel                = -1
		drainResult        = false
		maxTimestamp int64 = 0
		minIntPK     int64 = math.MaxInt64

		firstStr = true
		minStrPK string
	)
	for i, cursor := range cursors {
		timestamps := results[i].GetTimestamps()
		// if cursor has run out of all results from one result and this result has more matched results
		// in this case we have tell reduce to stop because better results may be retrieved in the following iteration
		if int(cursor) >= GetSizeOfIDs(results[i].GetIds()) && (results[i].GetHasMoreResult()) {
			drainResult = true
			continue
		}

		pkInterface := GetPK(results[i].GetIds(), cursor)

		switch pk := pkInterface.(type) {
		case string:
			ts := timestamps[cursor]
			if firstStr || pk < minStrPK || (pk == minStrPK && ts > maxTimestamp) {
				firstStr = false
				minStrPK = pk
				sel = i
				maxTimestamp = ts
			}
		case int64:
			ts := timestamps[cursor]
			if pk < minIntPK || (pk == minIntPK && ts > maxTimestamp) {
				minIntPK = pk
				sel = i
				maxTimestamp = ts
			}
		default:
			continue
		}
	}

	return sel, drainResult
}

func appendSparseFloatArray(dst, src *schemapb.SparseFloatArray) {
	if len(src.Contents) == 0 {
		return
	}
	if dst.Dim < src.Dim {
		dst.Dim = src.Dim
	}
	dst.Contents = append(dst.Contents, src.Contents...)
}

// return the size of indices and values of the appended row
func appendSparseFloatArraySingleRow(dst, src *schemapb.SparseFloatArray, idx int64) int64 {
	row := src.Contents[idx]
	dst.Contents = append(dst.Contents, row)
	rowDim := SparseFloatRowDim(row)
	if rowDim == 0 {
		return 0
	}
	if dst.Dim < rowDim {
		dst.Dim = rowDim
	}
	return int64(len(row))
}

func trimSparseFloatArray(vec *schemapb.SparseFloatArray) {
	if len(vec.Contents) == 0 {
		return
	}
	// not decreasing dim of the entire SparseFloatArray, as we don't want to
	// iterate through the entire array to find the new max dim. Correctness
	// will not be affected.
	vec.Contents = vec.Contents[:len(vec.Contents)-1]
}

func ValidateSparseFloatRows(rows ...[]byte) error {
	for _, row := range rows {
		if row == nil {
			return merr.WrapErrParameterInvalidMsg("nil sparse float vector")
		}
		if len(row)%8 != 0 {
			return merr.WrapErrParameterInvalidMsg("invalid data length in sparse float vector: %d (must be 8-byte aligned)", len(row))
		}
		for i := 0; i < SparseFloatRowElementCount(row); i++ {
			idx := SparseFloatRowIndexAt(row, i)
			if idx == math.MaxUint32 {
				return merr.WrapErrParameterInvalidMsg("invalid index in sparse float vector: must be less than 2^32-1")
			}
			if i > 0 && idx <= SparseFloatRowIndexAt(row, i-1) {
				return merr.WrapErrParameterInvalidMsg("unsorted or same indices in sparse float vector")
			}
			val := SparseFloatRowValueAt(row, i)
			if err := VerifyFloat(float64(val)); err != nil {
				return err
			}
			if val < 0 {
				return merr.WrapErrParameterInvalidMsg("negative value in sparse float vector")
			}
		}
	}
	return nil
}

// SparseFloatRowUtils
func SparseFloatRowElementCount(row []byte) int {
	if row == nil {
		return 0
	}
	return len(row) / 8
}

// does not check for out-of-range access
func SparseFloatRowIndexAt(row []byte, idx int) uint32 {
	return common.Endian.Uint32(row[idx*8:])
}

// does not check for out-of-range access
func SparseFloatRowValueAt(row []byte, idx int) float32 {
	return math.Float32frombits(common.Endian.Uint32(row[idx*8+4:]))
}

func SparseFloatRowSetAt(row []byte, pos int, idx uint32, value float32) {
	binary.LittleEndian.PutUint32(row[pos*8:], idx)
	binary.LittleEndian.PutUint32(row[pos*8+4:], math.Float32bits(value))
}

func SortSparseFloatRow(indices []uint32, values []float32) ([]uint32, []float32) {
	elemCount := len(indices)

	indexOrder := make([]int, elemCount)
	for i := range indexOrder {
		indexOrder[i] = i
	}

	sort.Slice(indexOrder, func(i, j int) bool {
		return indices[indexOrder[i]] < indices[indexOrder[j]]
	})

	sortedIndices := make([]uint32, elemCount)
	sortedValues := make([]float32, elemCount)
	for i, index := range indexOrder {
		sortedIndices[i] = indices[index]
		sortedValues[i] = values[index]
	}

	return sortedIndices, sortedValues
}

func CreateAndSortSparseFloatRow(sparse map[uint32]float32) []byte {
	row := make([]byte, len(sparse)*8)
	data := lo.MapToSlice(sparse, func(indices uint32, value float32) Pair[uint32, float32] {
		return Pair[uint32, float32]{indices, value}
	})
	sort.Slice(data, func(i, j int) bool { return data[i].A < data[j].A })
	for i := 0; i < len(data); i++ {
		SparseFloatRowSetAt(row, i, data[i].A, data[i].B)
	}
	return row
}

func CreateSparseFloatRow(indices []uint32, values []float32) []byte {
	row := make([]byte, len(indices)*8)
	for i := 0; i < len(indices); i++ {
		SparseFloatRowSetAt(row, i, indices[i], values[i])
	}
	return row
}

// accepted format:
//   - {"indices": [1, 2, 3], "values": [0.1, 0.2, 0.3]}    # format1
//   - {"1": 0.1, "2": 0.2, "3": 0.3}                       # format2
//
// we don't require the indices to be sorted from user input, but the returned
// byte representation must have indices sorted
func CreateSparseFloatRowFromMap(input map[string]interface{}) ([]byte, error) {
	var indices []uint32
	var values []float32

	if len(input) == 0 {
		// for empty json input, return empty sparse row
		return CreateSparseFloatRow(indices, values), nil
	}

	getValue := func(key interface{}) (float32, error) {
		var val float64
		switch v := key.(type) {
		case int:
			val = float64(v)
		case float64:
			val = v
		case json.Number:
			if num, err := strconv.ParseFloat(v.String(), 64); err == nil {
				val = num
			} else {
				return 0, merr.WrapErrParameterInvalidMsg("invalid value type in JSON: %s", reflect.TypeOf(v))
			}
		default:
			return 0, merr.WrapErrParameterInvalidMsg("invalid value type in JSON: %s", reflect.TypeOf(key))
		}
		// Check before float32 conversion can round a negative weight to zero.
		if val < 0 || VerifyFloat(val) != nil {
			return 0, merr.WrapErrParameterInvalidMsg("invalid value in JSON: %v", val)
		}
		if val > math.MaxFloat32 {
			return 0, merr.WrapErrParameterInvalidMsg("value too large in JSON: %v", val)
		}
		return float32(val), nil
	}

	getIndex := func(key interface{}) (uint32, error) {
		var idx int64
		switch v := key.(type) {
		case int:
			idx = int64(v)
		case float64:
			// check if the float64 is actually an integer
			if v != float64(int64(v)) {
				return 0, merr.WrapErrParameterInvalidMsg("invalid index in JSON: %v", v)
			}
			idx = int64(v)
		case json.Number:
			if num, err := strconv.ParseInt(v.String(), 0, 64); err == nil {
				idx = num
			} else {
				return 0, err
			}
		default:
			return 0, merr.WrapErrParameterInvalidMsg("invalid index type in JSON: %s", reflect.TypeOf(key))
		}
		if idx < 0 {
			return 0, merr.WrapErrParameterInvalidMsg("negative index in JSON: %d", idx)
		}
		if idx >= math.MaxUint32 {
			return 0, merr.WrapErrParameterInvalidMsg("index too large in JSON: %v", idx)
		}
		return uint32(idx), nil
	}

	jsonIndices, ok1 := input["indices"].([]interface{})
	jsonValues, ok2 := input["values"].([]interface{})

	if ok1 && ok2 {
		// try format1
		for _, idx := range jsonIndices {
			index, err := getIndex(idx)
			if err != nil {
				return nil, err
			}
			indices = append(indices, index)
		}
		for _, val := range jsonValues {
			value, err := getValue(val)
			if err != nil {
				return nil, err
			}
			values = append(values, value)
		}
	} else if !ok1 && !ok2 {
		// try format2
		for k, v := range input {
			// Base 10 is mandatory: the accepted format documents the key as a
			// decimal index. With base 0 strconv infers the base from the
			// prefix, so "010" silently became index 8 and "0x10" index 16,
			// while "08"/"09" were rejected as invalid octal.
			idx, err := strconv.ParseUint(k, 10, 32)
			if err != nil {
				return nil, merr.WrapErrParameterInvalidMsg("invalid index in JSON: %s must be a decimal index in [0, 2^32-1)", k)
			}

			val, err := getValue(v)
			if err != nil {
				return nil, err
			}

			indices = append(indices, uint32(idx))
			values = append(values, val)
		}
	} else {
		return nil, merr.WrapErrParameterInvalidMsg("invalid JSON input")
	}

	if len(indices) != len(values) {
		return nil, merr.WrapErrParameterInvalidMsg("indices and values length mismatch")
	}

	sortedIndices, sortedValues := SortSparseFloatRow(indices, values)
	row := CreateSparseFloatRow(sortedIndices, sortedValues)
	if err := ValidateSparseFloatRows(row); err != nil {
		return nil, err
	}
	return row, nil
}

func CreateSparseFloatRowFromJSON(input []byte) ([]byte, error) {
	var vec map[string]interface{}
	decoder := json.NewDecoder(bytes.NewReader(input))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(&vec)
	if err != nil {
		return nil, err
	}
	return CreateSparseFloatRowFromMap(vec)
}

// dim of a sparse float vector is the maximum/last index + 1.
// for an empty row, dim is 0.
func SparseFloatRowDim(row []byte) int64 {
	if len(row) == 0 {
		return 0
	}
	return int64(SparseFloatRowIndexAt(row, SparseFloatRowElementCount(row)-1)) + 1
}

// placeholderGroup is a serialized PlaceholderGroup, return estimated total
// number of non-zero elements of all the sparse vectors in the placeholderGroup
// This is a rough estimate, and should be used only for statistics.
func EstimateSparseVectorNNZFromPlaceholderGroup(placeholderGroup []byte, nq int) int {
	overheadBytes := math.Max(10, float64(nq*3))
	return (len(placeholderGroup) - int(overheadBytes)) / 8
}

func GetNeedProcessFunctions(fieldIDs []int64, functions []*schemapb.FunctionSchema, allowNonBM25Outputs bool, partialUpdate bool) ([]*schemapb.FunctionSchema, error) {
	if len(functions) == 0 {
		return functions, nil
	}

	fieldIDFuncMapping := map[int64]*schemapb.FunctionSchema{}
	funCandidate := map[string]*schemapb.FunctionSchema{}

	for _, functionSchema := range functions {
		funCandidate[functionSchema.Name] = functionSchema
		for _, fieldID := range functionSchema.OutputFieldIds {
			fieldIDFuncMapping[fieldID] = functionSchema
		}
	}

	for _, fieldID := range fieldIDs {
		if f, exists := fieldIDFuncMapping[fieldID]; exists {
			if f.Type == schemapb.FunctionType_BM25 {
				return nil, merr.WrapErrParameterInvalidMsg("attempt to insert bm25 function output field")
			}
			if !allowNonBM25Outputs {
				return nil, merr.WrapErrParameterInvalidMsg("Insert data has function output field, but collection's property `collection.function.allowInsertNonBM25FunctionOutputs` is not enable")
			}
			delete(funCandidate, f.Name)
		}
	}

	needProcessFunctions := []*schemapb.FunctionSchema{}
	for _, functionSchema := range funCandidate {
		if partialUpdate {
			// If some input exists, push it down to the function for processing
			allInputNotExist := true
			for _, inputID := range functionSchema.InputFieldIds {
				if slices.Contains(fieldIDs, inputID) {
					allInputNotExist = false
					break
				}
			}
			if !allInputNotExist {
				needProcessFunctions = append(needProcessFunctions, functionSchema)
			}
		} else {
			needProcessFunctions = append(needProcessFunctions, functionSchema)
		}
	}
	return needProcessFunctions, nil
}

// HasBM25Function reports whether the schema produces BM25 sparse vectors.
func HasBM25Function(schema *schemapb.CollectionSchema) bool {
	for _, function := range schema.GetFunctions() {
		if function.GetType() == schemapb.FunctionType_BM25 {
			return true
		}
	}
	return false
}

// BM25OutputFieldIDs returns the sparse fields whose stored values contribute BM25 statistics.
func BM25OutputFieldIDs(schema *schemapb.CollectionSchema) ([]int64, error) {
	var ids []int64
	for _, fn := range schema.GetFunctions() {
		if fn.GetType() != schemapb.FunctionType_BM25 {
			continue
		}
		if len(fn.GetOutputFieldIds()) != 1 {
			return nil, merr.WrapErrDataIntegrityMsg("BM25 function must have one output field")
		}
		id := fn.GetOutputFieldIds()[0]
		if GetField(schema, id).GetDataType() != schemapb.DataType_SparseFloatVector {
			return nil, merr.WrapErrDataIntegrityMsg("BM25 output field %d must be sparse", id)
		}
		if slices.Contains(ids, id) {
			return nil, merr.WrapErrDataIntegrityMsg("multiple BM25 functions for field %d", id)
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids, nil
}

func IsBM25FunctionOutputField(field *schemapb.FieldSchema, collSchema *schemapb.CollectionSchema) bool {
	if !IsFunctionOutputField(collSchema, field) || field.GetDataType() != schemapb.DataType_SparseFloatVector {
		return false
	}

	for _, fSchema := range collSchema.GetFunctions() {
		if fSchema.GetType() == schemapb.FunctionType_BM25 {
			if len(fSchema.GetOutputFieldNames()) != 0 && field.GetName() == fSchema.GetOutputFieldNames()[0] {
				return true
			}
			if len(fSchema.GetOutputFieldIds()) != 0 && field.GetFieldID() == fSchema.GetOutputFieldIds()[0] {
				return true
			}
		}
	}
	return false
}

func isFunctionInputFieldOfType(coll *schemapb.CollectionSchema, field *schemapb.FieldSchema, fnType schemapb.FunctionType) bool {
	if coll == nil || field == nil {
		return false
	}
	for _, fn := range coll.GetFunctions() {
		if fn.GetType() != fnType {
			continue
		}
		if field.GetFieldID() != 0 && len(fn.GetInputFieldIds()) > 0 {
			for _, id := range fn.GetInputFieldIds() {
				if field.GetFieldID() == id {
					return true
				}
			}
			continue
		}
		for _, name := range fn.GetInputFieldNames() {
			if field.GetName() == name {
				return true
			}
		}
	}
	return false
}

func IsBm25FunctionInputField(coll *schemapb.CollectionSchema, field *schemapb.FieldSchema) bool {
	return isFunctionInputFieldOfType(coll, field, schemapb.FunctionType_BM25)
}

// IsMinHashFunctionInputField reports whether field is the input of a MinHash
// function. Like BM25, MinHash tokenizes the input text through the field's
// analyzer, so its analyzer params must not change after backfill or stored
// signatures would silently disagree with newly written ones.
func IsMinHashFunctionInputField(coll *schemapb.CollectionSchema, field *schemapb.FieldSchema) bool {
	return isFunctionInputFieldOfType(coll, field, schemapb.FunctionType_MinHash)
}

func IsMinHashFunctionOutputField(field *schemapb.FieldSchema, collSchema *schemapb.CollectionSchema) bool {
	if !IsFunctionOutputField(collSchema, field) || field.GetDataType() != schemapb.DataType_BinaryVector {
		return false
	}

	for _, fSchema := range collSchema.GetFunctions() {
		if fSchema.GetType() == schemapb.FunctionType_MinHash {
			if len(fSchema.GetOutputFieldNames()) != 0 && field.GetName() == fSchema.GetOutputFieldNames()[0] {
				return true
			}
			if len(fSchema.GetOutputFieldIds()) != 0 && field.GetFieldID() == fSchema.GetOutputFieldIds()[0] {
				return true
			}
		}
	}
	return false
}

// ConcatStructFieldName transforms struct field names to structName[fieldName] format
// This ensures global uniqueness while allowing same field names across different structs
func ConcatStructFieldName(structName string, fieldName string) string {
	return fmt.Sprintf("%s[%s]", structName, fieldName)
}

// IsStructSubField checks if a field name follows the "structName[fieldName]" convention,
// indicating it is a sub-field within a StructArrayField.
func IsStructSubField(fieldName string) bool {
	return strings.Contains(fieldName, "[")
}

func ExtractStructFieldName(fieldName string) (string, error) {
	parts := strings.Split(fieldName, "[")
	if len(parts) == 1 {
		return fieldName, nil
	} else if len(parts) == 2 {
		return parts[1][:len(parts[1])-1], nil
	} else {
		return "", merr.WrapErrParameterInvalidMsg("invalid struct field name: %s, more than one [ found", fieldName)
	}
}

// ApplyArrayRowOp applies a FieldPartialUpdateOp to a single Array-field row.
//
// base and update are per-row values from ArrayArray.Data. elementType is the
// schema-validated base element type. This helper does not modify either input:
//   - REPLACE returns update as-is, replacing the entire row (it may alias update).
//   - APPEND concatenates elements and checks maxCapacity (-1 disables the check).
//   - REMOVE removes all matching values; it may return base unchanged.
//   - PATH_REPLACE copies base and overwrites exactly one existing element with
//     the singleton update. It preserves length and order and ignores maxCapacity.
//
// APPEND/REMOVE treat nil payloads as empty arrays; PATH_REPLACE rejects them and
// element valid_data. Field-level null bits belong to FieldData and are handled
// by UpdateArrayFieldByColumnWithOp, not by this per-row primitive.
// Only PATH_REPLACE consumes pathIndex and requires exactly one index.
func ApplyArrayRowOp(
	base, update *schemapb.ScalarField,
	op schemapb.FieldPartialUpdateOp_OpType,
	elementType schemapb.DataType,
	maxCapacity int,
	pathIndex ...int,
) (*schemapb.ScalarField, error) {
	switch op {
	case schemapb.FieldPartialUpdateOp_REPLACE:
		return update, nil
	case schemapb.FieldPartialUpdateOp_ARRAY_APPEND:
		return appendArrayRow(base, update, elementType, maxCapacity)
	case schemapb.FieldPartialUpdateOp_ARRAY_REMOVE:
		return removeArrayRow(base, update, elementType)
	case schemapb.FieldPartialUpdateOp_PATH_REPLACE:
		if len(pathIndex) != 1 {
			return nil, merr.WrapErrParameterInvalidMsg("PATH_REPLACE requires exactly one array index")
		}
		return replaceArrayRowElement(base, update, elementType, pathIndex[0])
	default:
		return nil, merr.WrapErrParameterInvalidMsg("unsupported FieldPartialUpdateOp: %s", op.String())
	}
}

func replaceArrayRowElement(base, update *schemapb.ScalarField, elementType schemapb.DataType, index int) (*schemapb.ScalarField, error) {
	if base == nil || update == nil {
		return nil, merr.WrapErrParameterInvalidMsg("PATH_REPLACE requires non-nil Array rows")
	}
	if len(GetArrayElementValidData(base)) != 0 || len(GetArrayElementValidData(update)) != 0 {
		return nil, merr.WrapErrParameterInvalidMsg("PATH_REPLACE does not support Array element valid_data")
	}

	// Keep row metadata and unknown protobuf fields, and never mutate request
	// operands or a query result that still shares the original base payload.
	out := proto.Clone(base).(*schemapb.ScalarField)
	var err error
	switch elementType {
	case schemapb.DataType_Bool:
		if out.GetBoolData() == nil || update.GetBoolData() == nil {
			return nil, merr.WrapErrParameterInvalidMsg("Array row payload does not match element type %s", elementType.String())
		}
		err = replaceArrayElement(out.GetBoolData().GetData(), update.GetBoolData().GetData(), index)
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		if out.GetIntData() == nil || update.GetIntData() == nil {
			return nil, merr.WrapErrParameterInvalidMsg("Array row payload does not match element type %s", elementType.String())
		}
		err = replaceArrayElement(out.GetIntData().GetData(), update.GetIntData().GetData(), index)
	case schemapb.DataType_Int64:
		if out.GetLongData() == nil || update.GetLongData() == nil {
			return nil, merr.WrapErrParameterInvalidMsg("Array row payload does not match element type %s", elementType.String())
		}
		err = replaceArrayElement(out.GetLongData().GetData(), update.GetLongData().GetData(), index)
	case schemapb.DataType_Float:
		if out.GetFloatData() == nil || update.GetFloatData() == nil {
			return nil, merr.WrapErrParameterInvalidMsg("Array row payload does not match element type %s", elementType.String())
		}
		err = replaceArrayElement(out.GetFloatData().GetData(), update.GetFloatData().GetData(), index)
	case schemapb.DataType_Double:
		if out.GetDoubleData() == nil || update.GetDoubleData() == nil {
			return nil, merr.WrapErrParameterInvalidMsg("Array row payload does not match element type %s", elementType.String())
		}
		err = replaceArrayElement(out.GetDoubleData().GetData(), update.GetDoubleData().GetData(), index)
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		if out.GetStringData() == nil || update.GetStringData() == nil {
			return nil, merr.WrapErrParameterInvalidMsg("Array row payload does not match element type %s", elementType.String())
		}
		err = replaceArrayElement(out.GetStringData().GetData(), update.GetStringData().GetData(), index)
	default:
		return nil, merr.WrapErrParameterInvalidMsg("PATH_REPLACE does not support Array element type %s", elementType.String())
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

func replaceArrayElement[T any](dst, update []T, index int) error {
	if index < 0 || index >= len(dst) {
		return merr.WrapErrParameterInvalidMsg("PATH_REPLACE index %d is out of range for Array length %d", index, len(dst))
	}
	if len(update) != 1 {
		return merr.WrapErrParameterInvalidMsg("PATH_REPLACE operand must contain exactly one Array element")
	}
	dst[index] = update[0]
	return nil
}

func appendArrayRow(
	base, update *schemapb.ScalarField,
	elementType schemapb.DataType,
	maxCapacity int,
) (*schemapb.ScalarField, error) {
	switch elementType {
	case schemapb.DataType_Bool:
		b := base.GetBoolData().GetData()
		u := update.GetBoolData().GetData()
		merged := make([]bool, 0, len(b)+len(u))
		merged = append(merged, b...)
		merged = append(merged, u...)
		if maxCapacity >= 0 && len(merged) > maxCapacity {
			return nil, newArrayCapacityError(len(merged), maxCapacity)
		}
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: merged}}}, nil
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		b := base.GetIntData().GetData()
		u := update.GetIntData().GetData()
		merged := make([]int32, 0, len(b)+len(u))
		merged = append(merged, b...)
		merged = append(merged, u...)
		if maxCapacity >= 0 && len(merged) > maxCapacity {
			return nil, newArrayCapacityError(len(merged), maxCapacity)
		}
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: merged}}}, nil
	case schemapb.DataType_Int64:
		b := base.GetLongData().GetData()
		u := update.GetLongData().GetData()
		merged := make([]int64, 0, len(b)+len(u))
		merged = append(merged, b...)
		merged = append(merged, u...)
		if maxCapacity >= 0 && len(merged) > maxCapacity {
			return nil, newArrayCapacityError(len(merged), maxCapacity)
		}
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: merged}}}, nil
	case schemapb.DataType_Float:
		b := base.GetFloatData().GetData()
		u := update.GetFloatData().GetData()
		merged := make([]float32, 0, len(b)+len(u))
		merged = append(merged, b...)
		merged = append(merged, u...)
		if maxCapacity >= 0 && len(merged) > maxCapacity {
			return nil, newArrayCapacityError(len(merged), maxCapacity)
		}
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: merged}}}, nil
	case schemapb.DataType_Double:
		b := base.GetDoubleData().GetData()
		u := update.GetDoubleData().GetData()
		merged := make([]float64, 0, len(b)+len(u))
		merged = append(merged, b...)
		merged = append(merged, u...)
		if maxCapacity >= 0 && len(merged) > maxCapacity {
			return nil, newArrayCapacityError(len(merged), maxCapacity)
		}
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: merged}}}, nil
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		b := base.GetStringData().GetData()
		u := update.GetStringData().GetData()
		merged := make([]string, 0, len(b)+len(u))
		merged = append(merged, b...)
		merged = append(merged, u...)
		if maxCapacity >= 0 && len(merged) > maxCapacity {
			return nil, newArrayCapacityError(len(merged), maxCapacity)
		}
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: merged}}}, nil
	default:
		return nil, merr.WrapErrParameterInvalidMsg("ARRAY_APPEND does not support element type: %s", elementType.String())
	}
}

func removeArrayRow(
	base, update *schemapb.ScalarField,
	elementType schemapb.DataType,
) (*schemapb.ScalarField, error) {
	switch elementType {
	case schemapb.DataType_Bool:
		b := base.GetBoolData().GetData()
		u := update.GetBoolData().GetData()
		if len(b) == 0 || len(u) == 0 {
			return base, nil
		}
		remove := make(map[bool]struct{}, len(u))
		for _, v := range u {
			remove[v] = struct{}{}
		}
		out := make([]bool, 0, len(b))
		for _, v := range b {
			if _, skip := remove[v]; !skip {
				out = append(out, v)
			}
		}
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: out}}}, nil
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		b := base.GetIntData().GetData()
		u := update.GetIntData().GetData()
		if len(b) == 0 || len(u) == 0 {
			return base, nil
		}
		remove := make(map[int32]struct{}, len(u))
		for _, v := range u {
			remove[v] = struct{}{}
		}
		out := make([]int32, 0, len(b))
		for _, v := range b {
			if _, skip := remove[v]; !skip {
				out = append(out, v)
			}
		}
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: out}}}, nil
	case schemapb.DataType_Int64:
		b := base.GetLongData().GetData()
		u := update.GetLongData().GetData()
		if len(b) == 0 || len(u) == 0 {
			return base, nil
		}
		remove := make(map[int64]struct{}, len(u))
		for _, v := range u {
			remove[v] = struct{}{}
		}
		out := make([]int64, 0, len(b))
		for _, v := range b {
			if _, skip := remove[v]; !skip {
				out = append(out, v)
			}
		}
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: out}}}, nil
	case schemapb.DataType_Float:
		// Linear scan: float32 equality is position-wise exact; hashing is
		// valid but yields no speedup in typical cardinalities.
		b := base.GetFloatData().GetData()
		u := update.GetFloatData().GetData()
		if len(b) == 0 || len(u) == 0 {
			return base, nil
		}
		out := make([]float32, 0, len(b))
		for _, v := range b {
			if !containsFloat32(u, v) {
				out = append(out, v)
			}
		}
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: out}}}, nil
	case schemapb.DataType_Double:
		b := base.GetDoubleData().GetData()
		u := update.GetDoubleData().GetData()
		if len(b) == 0 || len(u) == 0 {
			return base, nil
		}
		out := make([]float64, 0, len(b))
		for _, v := range b {
			if !containsFloat64(u, v) {
				out = append(out, v)
			}
		}
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: out}}}, nil
	case schemapb.DataType_VarChar, schemapb.DataType_String:
		b := base.GetStringData().GetData()
		u := update.GetStringData().GetData()
		if len(b) == 0 || len(u) == 0 {
			return base, nil
		}
		remove := make(map[string]struct{}, len(u))
		for _, v := range u {
			remove[v] = struct{}{}
		}
		out := make([]string, 0, len(b))
		for _, v := range b {
			if _, skip := remove[v]; !skip {
				out = append(out, v)
			}
		}
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: out}}}, nil
	default:
		return nil, merr.WrapErrParameterInvalidMsg("ARRAY_REMOVE does not support element type: %s", elementType.String())
	}
}

func containsFloat32(haystack []float32, needle float32) bool {
	// NaN is intentionally treated as never equal to any value, matching
	// IEEE-754 semantics — an ARRAY_REMOVE request targeting NaN cannot
	// delete NaN elements from the base.
	for _, v := range haystack {
		if v == needle {
			return true
		}
	}
	return false
}

func containsFloat64(haystack []float64, needle float64) bool {
	for _, v := range haystack {
		if v == needle {
			return true
		}
	}
	return false
}

func newArrayCapacityError(got, max int) error {
	return merr.WrapErrParameterInvalidMsg("array length %d exceeds max_capacity %d", got, max)
}
