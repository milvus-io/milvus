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
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/fieldvalidator"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func updateScalar(v *schemapb.ValueField) *schemapb.UpdateLiteral {
	return &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: v}}
}

func updateNull() *schemapb.UpdateLiteral {
	return &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}
}

func validateUpdateAssignments(schema *schemapb.CollectionSchema, assignments []*milvuspb.UpdateAssignment) ([]*messagespb.UpdateAssignment, error) {
	task := &UpdateTask{request: &milvuspb.UpdateRequest{Assignments: assignments}}
	info, err := newSchemaInfo(schema)
	if err != nil {
		return nil, err
	}
	return task.validateUpdateAssignments(info)
}

func updateTestSchema(field *schemapb.FieldSchema) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{Name: "people", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}, field,
	}}
}

func TestPKUpdateLiteralValidation(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		typ   schemapb.DataType
		value *schemapb.ValueField
	}{
		{schemapb.DataType_Bool, &schemapb.ValueField{Data: &schemapb.ValueField_BoolData{BoolData: false}}},
		{schemapb.DataType_Int8, &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: -128}}},
		{schemapb.DataType_Int16, &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 32767}}},
		{schemapb.DataType_Int32, &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 0}}},
		{schemapb.DataType_Int64, &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 0}}},
		{schemapb.DataType_VarChar, &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: ""}}},
	} {
		t.Run(tc.typ.String(), func(t *testing.T) {
			field := &schemapb.FieldSchema{FieldID: 101, Name: "value", DataType: tc.typ, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "32"}}}
			schema := updateTestSchema(field)
			for _, literal := range []*schemapb.UpdateLiteral{updateScalar(tc.value), updateNull()} {
				original := proto.Clone(literal)
				got, err := validateUpdateAssignments(schema, []*milvuspb.UpdateAssignment{{FieldName: "value", Literal: literal}})
				require.NoError(t, err)
				require.EqualValues(t, 101, got[0].GetFieldId())
				require.True(t, proto.Equal(literal, original), "validation must not change the request")
				require.True(t, proto.Equal(literal, got[0].GetLiteral()))
			}
		})
	}
}

func TestPKUpdateArrayValidation(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		typ  schemapb.DataType
		data *schemapb.ScalarField
	}{
		{schemapb.DataType_Bool, &schemapb.ScalarField{Data: &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: []bool{false, true}}}}},
		{schemapb.DataType_Int8, &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{-128, 127}}}}},
		{schemapb.DataType_Int16, &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{-32768, 32767}}}}},
		{schemapb.DataType_Int32, &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{0, 1}}}}},
		{schemapb.DataType_Int64, &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2}}}}},
		{schemapb.DataType_Float, &schemapb.ScalarField{Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: []float32{1.5}}}}},
		{schemapb.DataType_Double, &schemapb.ScalarField{Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: []float64{2.5}}}}},
		{schemapb.DataType_VarChar, &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{}}}},
	} {
		t.Run(tc.typ.String(), func(t *testing.T) {
			field := &schemapb.FieldSchema{FieldID: 101, Name: "value", DataType: schemapb.DataType_Array, ElementType: tc.typ, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "8"}, {Key: "max_length", Value: "32"}}}
			literal := &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: tc.data}}
			got, err := validateUpdateAssignments(updateTestSchema(field), []*milvuspb.UpdateAssignment{{FieldName: "value", Literal: literal}})
			require.NoError(t, err)
			require.True(t, proto.Equal(literal, got[0].GetLiteral()))
		})
	}
}

func TestPKUpdateNullableArrayOnWire(t *testing.T) {
	paramtable.Init()
	field := &schemapb.FieldSchema{
		FieldID: 101, Name: "tags", DataType: schemapb.DataType_Array,
		ElementType: schemapb.DataType_Int32, ElementNullable: true,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "8"}},
	}
	elements := &schemapb.ScalarField{
		ValidData: []bool{true, false, true},
		Data:      &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{7, 9}}},
	}
	req := &milvuspb.UpdateAssignment{FieldName: field.Name, Literal: &schemapb.UpdateLiteral{
		Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: elements},
	}}
	original := proto.Clone(req)
	assignments, err := validateUpdateAssignments(updateTestSchema(field), []*milvuspb.UpdateAssignment{req})
	require.NoError(t, err)
	require.True(t, proto.Equal(original, req))

	msgs, err := buildUpdateMessages(10, 7, -1, []string{"p_10v0"}, partialUpdateCASIDs([]int64{1, 2}), assignments, nil)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	wire := msgs[0].IntoMessageProto()
	body := message.MustAsMutableUpdateMessageV2(message.NewMutableMessageBeforeAppend(wire.Payload, wire.Properties)).MustBody()
	require.Len(t, body.GetAssignments(), 1)
	got := body.GetAssignments()[0].GetLiteral().GetArrayValue()
	require.Equal(t, []int32{7, 0, 9}, got.GetIntData().GetData())
	require.Equal(t, []bool{true, false, true}, got.GetValidData())

	for _, row := range []*schemapb.ScalarField{
		{ValidData: make([]bool, 9), Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{}}},
		{ValidData: []bool{true}, Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: make([]int32, 9)}}},
		{ValidData: []bool{true}, Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{7}}}},
	} {
		req.Literal.Value = &schemapb.UpdateLiteral_ArrayValue{ArrayValue: row}
		_, err := validateUpdateAssignments(updateTestSchema(field), []*milvuspb.UpdateAssignment{req})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
}

func TestPKUpdateRejectsInvalidAssignments(t *testing.T) {
	paramtable.Init()
	valid := updateScalar(&schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 18}})
	for _, name := range []string{"empty", "nil", "unsupported", "unknown", "duplicate", "absent", "type_mismatch", "null", "null_false", "overflow", "length", "nested_array"} {
		t.Run(name, func(t *testing.T) {
			field := &schemapb.FieldSchema{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64}
			schema := updateTestSchema(field)
			assignments := []*milvuspb.UpdateAssignment{{FieldName: "value", Literal: valid}}
			switch name {
			case "empty":
				assignments = nil
			case "nil":
				assignments[0] = nil
			case "unsupported":
				field.DataType = schemapb.DataType_JSON
			case "unknown":
				assignments[0].FieldName = "missing"
			case "duplicate":
				assignments = append(assignments, assignments[0])
			case "absent":
				assignments[0].Literal = &schemapb.UpdateLiteral{}
			case "type_mismatch":
				field.DataType = schemapb.DataType_Bool
			case "null":
				assignments[0].Literal = updateNull()
			case "null_false":
				field.Nullable = true
				assignments[0].Literal = &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: false}}
			case "overflow":
				field.DataType = schemapb.DataType_Int8
				assignments[0].Literal = updateScalar(&schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 128}})
			case "length":
				field.DataType = schemapb.DataType_VarChar
				field.TypeParams = []*commonpb.KeyValuePair{{Key: "max_length", Value: "1"}}
				assignments[0].Literal = updateScalar(&schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: "too long"}})
			case "nested_array":
				field.DataType = schemapb.DataType_Array
				field.ElementType = schemapb.DataType_Array
			}
			_, err := validateUpdateAssignments(schema, assignments)
			require.Error(t, err)
		})
	}
}

func TestPKUpdatePrimaryKeyValidation(t *testing.T) {
	paramtable.Init()
	schema := mustNewSchemaInfo(updateTestSchema(&schemapb.FieldSchema{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int64}))
	require.Error(t, validateUpdatePKs(nil, schema))
	require.Error(t, validateUpdatePKs(&schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"x"}}}}, schema))
	require.NoError(t, validateUpdatePKs(&schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{0, -1, 100}}}}, schema))
}

func TestPKUpdateInvalidArrayValues(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name string
		typ  schemapb.DataType
		data *schemapb.ScalarField
	}{
		{"nan", schemapb.DataType_Float, &schemapb.ScalarField{Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: []float32{float32(math.NaN())}}}}},
		{"inf", schemapb.DataType_Double, &schemapb.ScalarField{Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: []float64{math.Inf(1)}}}}},
		{"utf8", schemapb.DataType_VarChar, &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{string([]byte{0xff})}}}}},
		{"type", schemapb.DataType_Int64, &schemapb.ScalarField{Data: &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: []bool{true}}}}},
		{"overflow", schemapb.DataType_Int8, &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{128}}}}},
		{"capacity", schemapb.DataType_Int64, &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2, 3}}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			field := &schemapb.FieldSchema{FieldID: 101, Name: "value", DataType: schemapb.DataType_Array, ElementType: tc.typ, TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "2"}, {Key: "max_length", Value: "32"}}}
			_, err := validateUpdateAssignments(updateTestSchema(field), []*milvuspb.UpdateAssignment{{FieldName: "value", Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ArrayValue{ArrayValue: tc.data}}}})
			require.Error(t, err)
		})
	}
}

func TestPKUpdateNullDefaultsOnWire(t *testing.T) {
	paramtable.Init()
	age := &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 18}}
	zero := &schemapb.ValueField{Data: &schemapb.ValueField_LongData{}}
	empty := &schemapb.ValueField{Data: &schemapb.ValueField_StringData{}}
	off := &schemapb.ValueField{Data: &schemapb.ValueField_BoolData{}}
	epoch := &schemapb.ValueField{Data: &schemapb.ValueField_TimestamptzData{}}
	legacy := &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: "1970-01-01T08:00:01+08:00"}}
	for _, tc := range []struct {
		name     string
		typ      schemapb.DataType
		nullable bool
		def      *schemapb.ValueField
		want     *schemapb.UpdateLiteral
	}{
		{"nullable_default", schemapb.DataType_Int32, true, age, updateScalar(age)},
		{"required_default", schemapb.DataType_Int32, false, age, updateScalar(age)},
		{"nullable_no_default", schemapb.DataType_Int32, true, nil, updateNull()},
		{"required_no_default", schemapb.DataType_Int32, false, nil, nil},
		{"zero", schemapb.DataType_Int64, true, zero, updateScalar(zero)},
		{"empty_string", schemapb.DataType_VarChar, true, empty, updateScalar(empty)},
		{"false", schemapb.DataType_Bool, true, off, updateScalar(off)},
		{"epoch", schemapb.DataType_Timestamptz, true, epoch, nil},
		{"legacy_timestamp", schemapb.DataType_Timestamptz, true, legacy, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := updateTestSchema(&schemapb.FieldSchema{FieldID: 101, Name: "value", DataType: tc.typ, Nullable: tc.nullable, DefaultValue: tc.def})
			schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "omitted", DataType: schemapb.DataType_Int32, DefaultValue: age})
			before := proto.Clone(schema)
			request := &milvuspb.UpdateAssignment{FieldName: "value", Literal: updateNull()}
			got, err := validateUpdateAssignments(schema, []*milvuspb.UpdateAssignment{request})
			require.True(t, proto.Equal(schema, before))
			require.True(t, request.GetLiteral().GetSetNull())
			if tc.want == nil {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.Empty(t, got)
				return
			}
			require.NoError(t, err)
			ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}
			msgs, err := buildUpdateMessages(10, 7, -1, []string{"p_10v0"}, ids, got, nil)
			require.NoError(t, err)
			require.Len(t, msgs, 1)
			wire := message.MustAsMutableUpdateMessageV2(msgs[0]).MustBody().GetAssignments()
			require.Len(t, wire, 1)
			require.EqualValues(t, 101, wire[0].GetFieldId())
			require.True(t, proto.Equal(tc.want, wire[0].GetLiteral()), "want %v, got %v", tc.want, wire[0].GetLiteral())
		})
	}

	field := &schemapb.FieldSchema{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int32, Nullable: true, DefaultValue: age}
	schema := updateTestSchema(field)
	given := updateScalar(&schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 35}})
	got, err := validateUpdateAssignments(schema, []*milvuspb.UpdateAssignment{{FieldName: "age", Literal: given}})
	require.NoError(t, err)
	require.True(t, proto.Equal(given, got[0].GetLiteral()))
	_, err = validateUpdateAssignments(schema, []*milvuspb.UpdateAssignment{{FieldName: "age", Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: false}}}})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestPKUpdateNullMatchesInsert(t *testing.T) {
	paramtable.Init()
	for _, nullable := range []bool{true, false} {
		field := &schemapb.FieldSchema{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int32, Nullable: nullable, DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 18}}}
		schema := updateTestSchema(field)
		helper, err := typeutil.CreateSchemaHelper(schema)
		require.NoError(t, err)
		column := &schemapb.FieldData{FieldName: field.Name, FieldId: field.FieldID, Type: field.DataType, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{}}, ValidData: []bool{false},
		}}}
		require.NoError(t, fieldvalidator.NewValidateUtil().Validate([]*schemapb.FieldData{column}, helper, 1))
		require.Equal(t, []int32{18}, column.GetScalars().GetIntData().GetData())
		update, err := validateUpdateAssignments(schema, []*milvuspb.UpdateAssignment{{FieldName: "age", Literal: updateNull()}})
		require.NoError(t, err)
		require.Equal(t, column.GetScalars().GetIntData().GetData()[0], update[0].GetLiteral().GetScalarValue().GetIntData())
	}
}

func TestPKUpdateTimestampAdmission(t *testing.T) {
	paramtable.Init()
	field := &schemapb.FieldSchema{FieldID: 101, Name: "event_time", DataType: schemapb.DataType_Timestamptz, Nullable: true}
	s := updateTestSchema(field)
	s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "sequence", DataType: schemapb.DataType_Int64})
	valid := &milvuspb.UpdateAssignment{FieldName: "sequence", Literal: updateScalar(&schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 123}})}
	_, err := validateUpdateAssignments(s, []*milvuspb.UpdateAssignment{valid})
	require.NoError(t, err)
	for _, ttl := range []bool{false, true} {
		if ttl {
			s.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "event_time"}}
		}
		for _, v := range []*schemapb.UpdateLiteral{updateScalar(&schemapb.ValueField{Data: &schemapb.ValueField_TimestamptzData{TimestamptzData: 123}}), updateNull()} {
			got, err := validateUpdateAssignments(s, []*milvuspb.UpdateAssignment{valid, {FieldName: "event_time", Literal: v}})
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, "event_time")
			require.False(t, merr.IsRetryableErr(err))
			require.Empty(t, got)
		}
	}
}

func TestPKUpdateSubmittedPKLimit(t *testing.T) {
	paramtable.Init()
	maxKeys := &paramtable.Get().ProxyCfg.PKUpdateMaxPKCount
	old := maxKeys.SwapTempValue("4")
	defer maxKeys.SwapTempValue(old)
	for _, typ := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		for _, count := range []int{0, 3, 4, 5} {
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
				FieldID: 100, Name: "pk", DataType: typ, IsPrimaryKey: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "32"}},
			}}}
			// All keys are equal: deduplication must not bypass the submitted cap.
			ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: make([]int64, count)}}}
			if typ == schemapb.DataType_VarChar {
				ids.IdField = &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: make([]string, count)}}
			}
			err := validateUpdatePKs(ids, mustNewSchemaInfo(schema))
			switch count {
			case 0:
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
			case 5:
				require.ErrorIs(t, err, merr.ErrParameterTooLarge)
			default:
				require.NoError(t, err)
			}
		}
	}
}

func TestPKUpdateRestrictedFields(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "tenant", IsPartitionKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 102, Name: "group", IsClusteringKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 103, Name: "input", DataType: schemapb.DataType_Int64},
			{FieldID: 104, Name: "output", DataType: schemapb.DataType_Int64},
			{FieldID: 105, Name: "ttl", DataType: schemapb.DataType_Timestamptz},
			{FieldID: 106, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "enable_match", Value: "true"}}},
			{FieldID: 107, Name: "age", DataType: schemapb.DataType_Int64},
			{FieldID: 110, Name: "input_by_id", DataType: schemapb.DataType_Int64},
			{FieldID: 111, Name: "output_by_name", DataType: schemapb.DataType_Int64},
		},
		Functions: []*schemapb.FunctionSchema{
			{InputFieldNames: []string{"input"}, OutputFieldIds: []int64{104}},
			{InputFieldIds: []int64{110}, OutputFieldNames: []string{"output_by_name"}},
		},
		Properties:        []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "ttl"}},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{Name: "items", FieldID: 108, Fields: []*schemapb.FieldSchema{{Name: "items[price]", FieldID: 109, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}}}},
	}
	restricted := typeutil.PKUpdateFieldRestriction(schema)
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		t.Run(field.Name, func(t *testing.T) {
			require.Equal(t, field.Name != "age", restricted(field))
			lit := updateScalar(&schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 1}})
			_, err := validateUpdateAssignments(schema, []*milvuspb.UpdateAssignment{{FieldName: field.Name, Literal: lit}})
			if field.Name == "age" {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			if common.IsSystemField(field.FieldID) {
				require.ErrorContains(t, err, "not found")
				require.NotContains(t, err.Error(), "cannot be updated")
			} else {
				require.ErrorContains(t, err, "cannot be updated")
			}
		})
	}
}

func TestPKUpdateInvalidUTF8(t *testing.T) {
	lit := updateScalar(&schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: string([]byte{0xff})}})
	for _, tc := range []struct {
		kind schemapb.DataType
		want string
	}{
		{schemapb.DataType_VarChar, "invalid UTF-8"},
		{schemapb.DataType_Int64, "does not match field"},
	} {
		_, err := validateUpdateAssignments(updateTestSchema(&schemapb.FieldSchema{FieldID: 101, Name: "label", DataType: tc.kind}), []*milvuspb.UpdateAssignment{{FieldName: "label", Literal: lit}})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, tc.want)
	}
}

func TestPKUpdateTextFieldAdmission(t *testing.T) {
	paramtable.Init()
	for _, match := range []string{"", "false", "true", "TRUE", "1"} {
		for _, null := range []bool{false, true} {
			t.Run(match+map[bool]string{false: "/value", true: "/null"}[null], func(t *testing.T) {
				field := &schemapb.FieldSchema{
					FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar, Nullable: true,
					TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "32"}, {Key: "enable_analyzer", Value: "true"}},
				}
				if match != "" {
					field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: "enable_match", Value: match})
				}
				schema := updateTestSchema(field)
				literal := updateScalar(&schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: "hello"}})
				if null {
					literal = updateNull()
				}
				_, err := validateUpdateAssignments(schema, []*milvuspb.UpdateAssignment{{FieldName: "text", Literal: literal}})
				blocked := match != "" && match != "false"
				require.Equal(t, blocked, typeutil.PKUpdateFieldRestriction(schema)(field))
				if blocked {
					require.ErrorIs(t, err, merr.ErrParameterInvalid)
					require.ErrorContains(t, err, "field text cannot be updated")
					require.False(t, merr.IsRetryableErr(err))
				} else {
					require.NoError(t, err)
				}
			})
		}
	}
}

func TestPKUpdateFloatScalar(t *testing.T) {
	paramtable.Init()
	for _, typ := range []schemapb.DataType{schemapb.DataType_Float, schemapb.DataType_Double} {
		t.Run(typ.String(), func(t *testing.T) {
			field := &schemapb.FieldSchema{Name: "score", FieldID: 101, DataType: typ}
			raw := updateTestSchema(field)
			apply := func(lit *schemapb.UpdateLiteral) ([]*messagespb.UpdateAssignment, error) {
				return validateUpdateAssignments(raw, []*milvuspb.UpdateAssignment{{FieldName: "score", Literal: lit}})
			}
			value := func(x float64, asFloat bool) *schemapb.ValueField {
				if asFloat {
					return &schemapb.ValueField{Data: &schemapb.ValueField_FloatData{FloatData: float32(x)}}
				}
				return &schemapb.ValueField{Data: &schemapb.ValueField_DoubleData{DoubleData: x}}
			}
			f := typ == schemapb.DataType_Float
			for _, x := range []float64{0, -0.25, math.Nextafter(1, 2), float64(math.Nextafter32(1, 2)), math.MaxFloat32} {
				lit := updateScalar(value(x, f))
				a, err := apply(lit)
				require.NoError(t, err)
				ms, err := buildUpdateMessages(10, 7, 3, []string{"p_10v0"}, partialUpdateCASIDs([]int64{10, 20}), a, nil)
				require.NoError(t, err)
				w := ms[0].IntoMessageProto()
				b := message.MustAsMutableUpdateMessageV2(message.NewMutableMessageBeforeAppend(w.GetPayload(), w.GetProperties())).MustBody()
				require.EqualValues(t, 101, b.Assignments[0].FieldId)
				require.True(t, proto.Equal(lit, b.Assignments[0].Literal))
			}
			for _, x := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
				_, err := apply(updateScalar(value(x, f)))
				require.Error(t, err)
			}
			_, err := apply(updateScalar(value(1, !f)))
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			_, err = apply(updateNull())
			require.Error(t, err)
			field.Nullable = true
			a, err := apply(updateNull())
			require.NoError(t, err)
			require.True(t, a[0].Literal.GetSetNull())
			field.DefaultValue = value(1.25, f)
			a, err = apply(updateNull())
			require.NoError(t, err)
			require.True(t, proto.Equal(field.DefaultValue, a[0].Literal.GetScalarValue()))
		})
	}
}
