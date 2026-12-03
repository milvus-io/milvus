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

package schemautil

import (
	"strconv"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ValidateVarCharArrayTextMatch checks text options on newly supplied VarChar arrays.
func ValidateVarCharArrayTextMatch(field *schemapb.FieldSchema) error {
	if field.GetDataType() != schemapb.DataType_Array || field.GetElementType() != schemapb.DataType_VarChar {
		return nil
	}
	var match, analyzer bool
	for _, kv := range field.GetTypeParams() {
		if kv.GetKey() != common.EnableMatchKey && kv.GetKey() != common.EnableAnalyzerKey {
			continue
		}
		value, err := strconv.ParseBool(kv.GetValue())
		if err != nil {
			return merr.WrapErrParameterInvalidMsg("invalid %s on field %s", kv.GetKey(), field.GetName())
		}
		if kv.GetKey() == common.EnableMatchKey {
			match = value
		} else {
			analyzer = value
		}
	}
	if match && !analyzer {
		return merr.WrapErrParameterInvalidMsg("field %s with enable_match requires enable_analyzer", field.GetName())
	}
	return nil
}

// ValidateStructSubFieldTextMatch accepts text parameters on scalar VarChar
// leaves. A nested Array has its own type schema and cannot be a text document.
func ValidateStructSubFieldTextMatch(field *schemapb.FieldSchema) error {
	if field.GetDataType() == schemapb.DataType_Array && field.GetElementType() == schemapb.DataType_VarChar {
		return ValidateVarCharArrayTextMatch(field)
	}
	params := [][]*commonpb.KeyValuePair{field.GetTypeParams()}
	for node := field.GetTypeSchema(); node != nil; node = node.GetArrayElement() {
		params = append(params, node.GetTypeParams())
	}
	for _, kvs := range params {
		for _, kv := range kvs {
			if kv.GetKey() != common.EnableMatchKey && kv.GetKey() != common.EnableAnalyzerKey {
				continue
			}
			if enabled, err := strconv.ParseBool(kv.GetValue()); err == nil && !enabled {
				continue
			}
			return merr.WrapErrParameterInvalidMsg("%s is not supported on struct sub-field %s", kv.GetKey(), field.GetName())
		}
	}
	return nil
}

// ValidateStructSubFieldsTextMatch applies ValidateStructSubFieldTextMatch to every
// sub-field of the given structs.
func ValidateStructSubFieldsTextMatch(schemas []*schemapb.StructArrayFieldSchema) error {
	for _, structField := range schemas {
		for _, field := range structField.GetFields() {
			if err := ValidateStructSubFieldTextMatch(field); err != nil {
				return err
			}
		}
	}
	return nil
}

// MarkStructSubFieldTextMatch admits text analysis for a newly submitted scalar
// VarChar child that turns on enable_analyzer. Stored schemas, restore and
// WAL replay must retain their marker state instead of calling this function.
func MarkStructSubFieldTextMatch(field *schemapb.FieldSchema) {
	if field.GetDataType() != schemapb.DataType_Array || field.GetElementType() != schemapb.DataType_VarChar {
		return
	}
	analyzer := false
	for _, param := range field.GetTypeParams() {
		switch param.GetKey() {
		case common.ArrayTextMatchKey:
			return
		case common.EnableAnalyzerKey:
			enabled, err := strconv.ParseBool(param.GetValue())
			analyzer = err == nil && enabled
		}
	}
	if !analyzer {
		return
	}
	field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.ArrayTextMatchKey, Value: "true"})
}

func MarkStructSubFieldsTextMatch(schemas []*schemapb.StructArrayFieldSchema) {
	for _, parent := range schemas {
		for _, field := range parent.GetFields() {
			MarkStructSubFieldTextMatch(field)
		}
	}
}

// MarkCollectionArrayTextMatch admits text analysis on all newly submitted
// flat Array<VarChar> fields (top-level fields and struct sub-fields) that enable
// enable_analyzer. Stored schemas, restore, and WAL replay must retain their
// existing marker state instead of calling this function.
func MarkCollectionArrayTextMatch(schema *schemapb.CollectionSchema) {
	for _, field := range schema.GetFields() {
		MarkStructSubFieldTextMatch(field)
	}
	MarkStructSubFieldsTextMatch(schema.GetStructArrayFields())
}

// ValidateStructSubFieldTextMatchMarker checks any ArrayTextMatchKey supplied on
// a flat Array<VarChar> field (top-level or struct sub-field) and enforces
// text-match flag rules (including enable_analyzer=true) when the marker is set.
func ValidateStructSubFieldTextMatchMarker(field *schemapb.FieldSchema) error {
	for node := field.GetTypeSchema(); node != nil; node = node.GetArrayElement() {
		for _, kv := range node.GetTypeParams() {
			if kv.GetKey() == common.ArrayTextMatchKey {
				return merr.WrapErrParameterInvalidMsg("type param %s requires a VarChar array field and value true, field %q", common.ArrayTextMatchKey, field.GetName())
			}
		}
	}
	marked := false
	analyzer := false
	for _, param := range field.GetTypeParams() {
		switch param.GetKey() {
		case common.ArrayTextMatchKey:
			if param.GetValue() != "true" || field.GetDataType() != schemapb.DataType_Array || field.GetElementType() != schemapb.DataType_VarChar {
				return merr.WrapErrParameterInvalidMsg("type param %s requires a VarChar array field and value true, field %q", common.ArrayTextMatchKey, field.GetName())
			}
			marked = true
		case common.EnableAnalyzerKey:
			enabled, err := strconv.ParseBool(param.GetValue())
			analyzer = err == nil && enabled
		}
	}
	if marked {
		if err := ValidateStructSubFieldTextMatch(field); err != nil {
			return err
		}
		if !analyzer {
			return merr.WrapErrParameterInvalidMsg("type param %s requires enable_analyzer=true, field %q", common.ArrayTextMatchKey, field.GetName())
		}
	}
	return nil
}

// ValidateStructSubFieldsTextMatchMarker validates ArrayTextMatchKey across all
// struct sub-fields. Unmarked legacy children stay inactive without error.
func ValidateStructSubFieldsTextMatchMarker(schemas []*schemapb.StructArrayFieldSchema) error {
	for _, parent := range schemas {
		for _, field := range parent.GetFields() {
			if err := ValidateStructSubFieldTextMatchMarker(field); err != nil {
				return err
			}
		}
	}
	return nil
}
