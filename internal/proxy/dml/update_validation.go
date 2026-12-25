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

package dml

import (
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/fieldvalidator"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/parameterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func validateUpdatePKs(ids *schemapb.IDs, schema *schemaInfo) error {
	// Count all submitted PKs before deduplication and routing.
	count := typeutil.GetSizeOfIDs(ids)
	limit := paramtable.Get().ProxyCfg.PKUpdateMaxPKCount.GetAsInt()
	if count > limit {
		return merr.Wrapf(merr.ErrParameterTooLarge, "update primary key count %d exceeds limit %d", count, limit)
	}
	pk, err := schema.GetPkField()
	if err != nil {
		return err
	}
	switch pk.GetDataType() {
	case schemapb.DataType_Int64:
		if len(ids.GetIntId().GetData()) == 0 {
			return merr.WrapErrParameterInvalidMsg("update requires nonempty INT64 primary keys")
		}
	case schemapb.DataType_VarChar:
		keys := ids.GetStrId().GetData()
		if len(keys) == 0 {
			return merr.WrapErrParameterInvalidMsg("update requires nonempty VARCHAR primary keys")
		}
		maxLength, err := parameterutil.GetMaxLength(pk)
		if err != nil {
			return err
		}
		for _, key := range keys {
			if !utf8.ValidString(key) || int64(len(key)) > maxLength {
				return merr.WrapErrParameterInvalidMsg("invalid update primary key: invalid UTF-8 or max_length exceeded")
			}
		}
	default:
		return merr.WrapErrServiceInternalMsg("unsupported primary key schema type %s", pk.GetDataType())
	}
	return nil
}

// Convert only the supplied literal to the existing one-row validation shape.
// No defaults, omitted columns or PK expansion are materialized here.
func updateLiteralScalars(field *schemapb.FieldSchema, literal *schemapb.UpdateLiteral) (*schemapb.ScalarField, error) {
	badType := func() (*schemapb.ScalarField, error) {
		return nil, merr.WrapErrParameterInvalidMsg("update literal does not match field %s (%s)", field.GetName(), field.GetDataType())
	}
	if field.GetDataType() == schemapb.DataType_Array {
		arr := literal.GetArrayValue()
		if arr == nil || arr.GetData() == nil {
			return badType()
		}
		for _, v := range arr.GetStringData().GetData() {
			if !utf8.ValidString(v) {
				return nil, merr.WrapErrParameterInvalidMsg("update array %s contains invalid UTF-8", field.GetName())
			}
		}
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
			ElementType: field.GetElementType(), Data: []*schemapb.ScalarField{arr},
		}}}, nil
	}
	v := literal.GetScalarValue()
	if v == nil {
		return badType()
	}
	s := &schemapb.ScalarField{}
	switch x := v.GetData().(type) {
	case *schemapb.ValueField_BoolData:
		if field.GetDataType() != schemapb.DataType_Bool {
			return badType()
		}
		s.Data = &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: []bool{x.BoolData}}}
	case *schemapb.ValueField_IntData:
		if field.GetDataType() != schemapb.DataType_Int8 && field.GetDataType() != schemapb.DataType_Int16 && field.GetDataType() != schemapb.DataType_Int32 {
			return badType()
		}
		s.Data = &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{x.IntData}}}
	case *schemapb.ValueField_LongData:
		if field.GetDataType() != schemapb.DataType_Int64 {
			return badType()
		}
		s.Data = &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{x.LongData}}}
	case *schemapb.ValueField_FloatData:
		if field.GetDataType() != schemapb.DataType_Float {
			return badType()
		}
		s.Data = &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: []float32{x.FloatData}}}
	case *schemapb.ValueField_DoubleData:
		if field.GetDataType() != schemapb.DataType_Double {
			return badType()
		}
		s.Data = &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: []float64{x.DoubleData}}}
	case *schemapb.ValueField_StringData:
		if field.GetDataType() != schemapb.DataType_VarChar {
			return badType()
		}
		if !utf8.ValidString(x.StringData) {
			return nil, merr.WrapErrParameterInvalidMsg("update field %s contains invalid UTF-8", field.GetName())
		}
		s.Data = &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{x.StringData}}}
	default:
		return badType()
	}
	return s, nil
}

func (t *UpdateTask) validateUpdateAssignments(schema *schemaInfo) ([]*messagespb.UpdateAssignment, error) {
	assignments := t.request.GetAssignments()
	if len(assignments) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("update requires at least one assignment")
	}
	helper := schema.SchemaHelper
	restricted := typeutil.PKUpdateFieldRestriction(schema.CollectionSchema)
	seen := map[int64]bool{}
	result := make([]*messagespb.UpdateAssignment, 0, min(len(assignments), len(schema.GetFields())))
	validator := fieldvalidator.NewValidateUtil(fieldvalidator.WithNANCheck(), fieldvalidator.WithMaxLenCheck(), fieldvalidator.WithOverflowCheck(), fieldvalidator.WithMaxCapCheck())
	for _, a := range assignments {
		if a == nil || a.GetFieldName() == "" || a.GetLiteral().GetValue() == nil {
			return nil, merr.WrapErrParameterInvalidMsg("assignment requires a field name and an explicit literal")
		}
		field, err := helper.GetUserFieldFromName(a.GetFieldName())
		if err != nil {
			return nil, err
		}
		if seen[field.GetFieldID()] {
			return nil, merr.WrapErrParameterInvalidMsg("duplicate update assignment for field %s", a.GetFieldName())
		}
		seen[field.GetFieldID()] = true
		// A later DDL can promote any TIMESTAMPTZ field to ttl_field while
		// its updates are still pending. Keep this restriction on new writes.
		if field.GetDataType() == schemapb.DataType_Timestamptz || restricted(field) {
			return nil, merr.WrapErrParameterInvalidMsg("field %s cannot be updated", field.GetName())
		}
		if !typeutil.SupportsPKUpdateType(field) {
			return nil, merr.WrapErrParameterInvalidMsg("field %s has unsupported update type %s", field.GetName(), field.GetDataType())
		}
		literal := a.GetLiteral()
		if n, ok := literal.GetValue().(*schemapb.UpdateLiteral_SetNull); ok {
			if !n.SetNull {
				return nil, merr.WrapErrParameterInvalidMsg("update set_null must be true for field %s", field.GetName())
			}
			if value := field.GetDefaultValue(); value != nil {
				literal = &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: proto.Clone(value).(*schemapb.ValueField)}}
			} else if !field.GetNullable() {
				return nil, merr.WrapErrParameterInvalidMsg("field %s does not accept this NULL assignment", field.GetName())
			}
		} else {
			// Validation expands compact nullable arrays in place. Bound both the
			// values and the validity mask before copying the caller's literal.
			if row := literal.GetArrayValue(); row != nil && field.GetElementNullable() {
				if !scalarArrayPayloadMatches(row, field.GetElementType()) {
					return nil, merr.WrapErrParameterInvalidMsg("update array element type does not match field %s", field.GetName())
				}
				limit, err := parameterutil.GetMaxCapacity(field)
				if err != nil {
					return nil, err
				}
				if int64(max(perRowArrayLen(row, field.GetElementType()), len(typeutil.GetArrayElementValidData(row)))) > limit {
					return nil, merr.WrapErrParameterInvalidMsg("update array %s exceeds max capacity %d", field.GetName(), limit)
				}
				literal = proto.Clone(literal).(*schemapb.UpdateLiteral)
			}
			scalars, err := updateLiteralScalars(field, literal)
			if err != nil {
				return nil, err
			}
			fd := &schemapb.FieldData{FieldName: field.GetName(), FieldId: field.GetFieldID(), Type: field.GetDataType(), Field: &schemapb.FieldData_Scalars{Scalars: scalars}}
			if field.GetNullable() {
				typeutil.SetFieldDataValidData(fd, []bool{true})
			}
			if err := validator.Validate([]*schemapb.FieldData{fd}, helper, 1); err != nil {
				return nil, err
			}
			// Count each client-supplied value once, before routing it to multiple PKs and shards.
			if t.meterWriteUsage {
				n, err := storage.LogicalWriteFieldBytes(fd, field)
				if err != nil {
					return nil, err
				}
				t.writeBytes += int64(n)
			}
		}
		result = append(result, &messagespb.UpdateAssignment{FieldId: field.GetFieldID(), Literal: literal})
	}
	// BM25's by_field selector is an implicit input, absent from the declared input list.
	for _, fn := range schema.GetFunctions() {
		if fn.GetType() != schemapb.FunctionType_BM25 {
			continue
		}
		for _, inputID := range fn.GetInputFieldIds() {
			selectorID, err := schema.GetMultiAnalyzerNameFieldID(inputID)
			if err != nil {
				return nil, err
			}
			if seen[selectorID] {
				return nil, merr.WrapErrParameterInvalidMsg("BM25 analyzer selector field %d cannot be updated", selectorID)
			}
		}
	}
	return result, nil
}
