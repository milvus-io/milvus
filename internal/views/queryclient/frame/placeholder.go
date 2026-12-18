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

package frame

import (
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// placeholderTypeToDataType maps PlaceholderType to corresponding DataType
var placeholderTypeToDataType = map[commonpb.PlaceholderType]schemapb.DataType{
	commonpb.PlaceholderType_FloatVector:       schemapb.DataType_FloatVector,
	commonpb.PlaceholderType_Float16Vector:     schemapb.DataType_Float16Vector,
	commonpb.PlaceholderType_BFloat16Vector:    schemapb.DataType_BFloat16Vector,
	commonpb.PlaceholderType_BinaryVector:      schemapb.DataType_BinaryVector,
	commonpb.PlaceholderType_Int8Vector:        schemapb.DataType_Int8Vector,
	commonpb.PlaceholderType_SparseFloatVector: schemapb.DataType_SparseFloatVector,
}

var embeddingListPlaceholderTypeToDataType = map[commonpb.PlaceholderType]schemapb.DataType{
	commonpb.PlaceholderType_EmbListFloatVector:    schemapb.DataType_FloatVector,
	commonpb.PlaceholderType_EmbListFloat16Vector:  schemapb.DataType_Float16Vector,
	commonpb.PlaceholderType_EmbListBFloat16Vector: schemapb.DataType_BFloat16Vector,
	commonpb.PlaceholderType_EmbListBinaryVector:   schemapb.DataType_BinaryVector,
	commonpb.PlaceholderType_EmbListInt8Vector:     schemapb.DataType_Int8Vector,
}

// PlaceholderVectorType returns the vector type and whether the placeholder
// encodes lists of vectors. Non-vector inputs have DataType_None.
func PlaceholderVectorType(pt commonpb.PlaceholderType) (schemapb.DataType, bool) {
	if dt, ok := placeholderTypeToDataType[pt]; ok {
		return dt, false
	}
	dt, list := embeddingListPlaceholderTypeToDataType[pt]
	return dt, list
}

// SearchFieldSchema resolves a field against the schema pinned for this read.
func SearchFieldSchema(schema *schemapb.CollectionSchema, fieldID int64) (*schemapb.FieldSchema, error) {
	if schema == nil {
		return nil, merr.WrapErrServiceInternalMsg("collection schema is unavailable for search field %d", fieldID)
	}
	field := typeutil.GetFieldByID(schema, fieldID)
	if field == nil {
		return nil, merr.WrapErrServiceInternalMsg(
			"search field %d not found in collection schema %q", fieldID, schema.GetName())
	}
	return field, nil
}

// ValidateFunctionOutputDimensions checks the model result before it can be
// cached or sent to a worker. Sparse outputs have their own validation.
func ValidateFunctionOutputDimensions(schema *schemapb.CollectionSchema, phgBytes []byte, fieldID int64) error {
	field, err := SearchFieldSchema(schema, fieldID)
	if err != nil {
		return err
	}
	if !typeutil.IsFixDimVectorType(field.GetDataType()) && !typeutil.IsArrayOfVectorType(field.GetDataType()) {
		return nil
	}
	var phg commonpb.PlaceholderGroup
	if err := proto.Unmarshal(phgBytes, &phg); err != nil {
		return merr.WrapErrFunctionFailed(err, "failed to unmarshal placeholder group")
	}
	return validateDimensions(&phg, field, merr.WrapErrFunctionFailedMsg)
}

// ValidatePlaceholderDimensions checks client vectors using their encoded
// element widths, including FP16 and BF16 after conversion.
func ValidatePlaceholderDimensions(phg *commonpb.PlaceholderGroup, field *schemapb.FieldSchema) error {
	return validateDimensions(phg, field, merr.WrapErrParameterInvalidMsg)
}

func validateDimensions(
	phg *commonpb.PlaceholderGroup,
	fieldSchema *schemapb.FieldSchema,
	newDimensionError func(string, ...any) error,
) error {
	if fieldSchema == nil ||
		(!typeutil.IsFixDimVectorType(fieldSchema.GetDataType()) && !typeutil.IsArrayOfVectorType(fieldSchema.GetDataType())) {
		return nil
	}

	var dim int64
	dimLoaded := false
	for _, placeholder := range phg.GetPlaceholders() {
		vectorType, isEmbeddingList, matchesField := placeholderVectorType(placeholder.GetType(), fieldSchema)
		if !matchesField {
			continue
		}
		if !dimLoaded {
			var err error
			dim, err = typeutil.GetDim(fieldSchema)
			if err != nil {
				// GetDim classifies malformed parameters as input errors. Here
				// they came from the bound collection schema, not the request.
				return merr.WrapErrServiceInternalErr(err, "failed to get dimension for field %q", fieldSchema.GetName())
			}
			dimLoaded = true
		}
		bytesPerVector, isFixedDimension := vectorBytesForDimension(vectorType, dim)
		if !isFixedDimension {
			continue
		}
		if bytesPerVector <= 0 {
			return merr.WrapErrServiceInternalMsg(
				"invalid vector dimension %d for field %q", dim, fieldSchema.GetName())
		}

		for valueIndex, value := range placeholder.GetValues() {
			actualBytes := int64(len(value))
			if isEmbeddingList {
				if actualBytes%bytesPerVector != 0 {
					return newDimensionError(
						"vector dimension mismatch for field %q at placeholder %q, value %d: expected each vector to have dimension %d (%d bytes), actual byte length %d is not a multiple of %d",
						fieldSchema.GetName(), placeholder.GetTag(), valueIndex, dim, bytesPerVector, actualBytes, bytesPerVector)
				}
				continue
			}

			if actualBytes != bytesPerVector {
				return newDimensionError(
					"vector dimension mismatch for field %q at placeholder %q, value %d: expected dimension %d (%d bytes), actual byte length %d",
					fieldSchema.GetName(), placeholder.GetTag(), valueIndex, dim, bytesPerVector, actualBytes)
			}
		}
	}

	return nil
}

func placeholderVectorType(placeholderType commonpb.PlaceholderType, fieldSchema *schemapb.FieldSchema) (schemapb.DataType, bool, bool) {
	fieldType := fieldSchema.GetDataType()
	if typeutil.IsArrayOfVectorType(fieldType) {
		fieldType = fieldSchema.GetElementType()
	}

	dt, list := PlaceholderVectorType(placeholderType)
	return dt, list, dt == fieldType && (!list || typeutil.IsArrayOfVectorType(fieldSchema.GetDataType()))
}

func vectorBytesForDimension(vectorType schemapb.DataType, dim int64) (int64, bool) {
	switch vectorType {
	case schemapb.DataType_FloatVector:
		return dim * 4, true
	case schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
		return dim * 2, true
	case schemapb.DataType_BinaryVector:
		if dim%8 != 0 {
			return 0, true
		}
		return dim / 8, true
	case schemapb.DataType_Int8Vector:
		return dim, true
	default:
		return 0, false
	}
}
