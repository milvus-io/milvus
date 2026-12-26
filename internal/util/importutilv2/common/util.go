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

package common

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func CheckVarcharLength(str string, maxLength int64, field *schemapb.FieldSchema) error {
	if (int64)(len(str)) > maxLength {
		return merr.WrapErrParameterInvalidMsg("value length(%d) for field %s exceeds max_length(%d)", len(str), field.GetName(), maxLength)
	}
	return nil
}

func CheckArrayCapacity(arrLength int, maxCapacity int64, field *schemapb.FieldSchema) error {
	if (int64)(arrLength) > maxCapacity {
		return merr.WrapErrParameterInvalidMsg("array capacity(%d) for field %s exceeds max_capacity(%d)", arrLength, field.GetName(), maxCapacity)
	}
	return nil
}

// FunctionOutputBytesPerRow estimates the width of columns generated after
// decoding. A supplied output already counts towards the decoded batch.
func FunctionOutputBytesPerRow(schema *schemapb.CollectionSchema, data *storage.InsertData) (int, error) {
	var outputs []*schemapb.FieldSchema
	for _, field := range schema.GetFields() {
		if !field.GetIsFunctionOutput() {
			continue
		}
		if column := data.Data[field.GetFieldID()]; column != nil && column.RowNum() > 0 {
			continue
		}
		outputs = append(outputs, field)
	}
	if len(outputs) == 0 {
		return 0, nil
	}
	return typeutil.EstimateMaxSizePerRecord(&schemapb.CollectionSchema{Fields: outputs})
}

// ReadBatchFull counts decoded columns once, including the output fields
// generated from this batch. Temporary copies use the task's existing headroom.
func ReadBatchFull(schema *schemapb.CollectionSchema, data *storage.InsertData, bufferSize int) bool {
	width, err := FunctionOutputBytesPerRow(schema, data)
	return err != nil || data.GetMemorySize()+width*data.GetRowNum() >= bufferSize
}

func EstimateReadCountPerBatch(bufferSize int, schema *schemapb.CollectionSchema) (int64, error) {
	sizePerRecord, err := typeutil.EstimateMaxSizePerRecord(schema)
	if err != nil {
		return 0, err
	}
	if sizePerRecord <= 0 || bufferSize <= 0 {
		return 0, merr.WrapErrParameterInvalidMsg("invalid size, sizePerRecord=%d, bufferSize=%d", sizePerRecord, bufferSize)
	}
	return max(1, min(1000, int64(bufferSize)/int64(sizePerRecord))), nil
}

// SafeStringForError safely converts a string for use in error messages.
// It replaces invalid UTF-8 sequences with their hex representation to avoid
// gRPC serialization errors while still providing useful debugging information.
func SafeStringForError(s string) string {
	if utf8.ValidString(s) {
		return s
	}

	var result strings.Builder
	for i, r := range s {
		if r == utf8.RuneError {
			// Invalid UTF-8 sequence, encode as hex
			fmt.Fprintf(&result, "\\x%02x", s[i])
		} else {
			result.WriteRune(r)
		}
	}
	return result.String()
}

// SafeStringForErrorWithLimit safely converts a string for use in error messages
// with a length limit to prevent extremely long error messages.
func SafeStringForErrorWithLimit(s string, maxLen int) string {
	safe := SafeStringForError(s)
	if len(safe) <= maxLen {
		return safe
	}
	return safe[:maxLen] + "..."
}

func CheckValidUTF8(s string, field *schemapb.FieldSchema) error {
	if !typeutil.IsUTF8(s) {
		// Use safe string representation to avoid gRPC serialization errors
		safeValue := SafeStringForErrorWithLimit(s, 100)
		return merr.WrapErrParameterInvalidMsg("field '%s' contains invalid UTF-8 data, value=%s", field.GetName(), safeValue)
	}
	return nil
}

func CheckValidString(s string, maxLength int64, field *schemapb.FieldSchema) error {
	if err := CheckValidUTF8(s, field); err != nil {
		return err
	}
	if err := CheckVarcharLength(s, maxLength, field); err != nil {
		return err
	}
	return nil
}

// CheckProvidedField returns an error when an import file provides a field that
// Milvus generates: an auto-ID primary key, unless the collection sets
// allow_insert_auto_id, and a function output, unless it is not a BM25 one and
// the collection allows inserting such outputs.
func CheckProvidedField(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema) error {
	if typeutil.IsAutoPKField(field) {
		if allowInsertAutoID, _ := common.IsAllowInsertAutoID(schema.GetProperties()...); !allowInsertAutoID {
			return merr.WrapErrImportFailedMsg("the primary key '%s' is auto-generated, no need to provide", field.GetName())
		}
	}
	if field.GetIsFunctionOutput() {
		if typeutil.IsBM25FunctionOutputField(field, schema) {
			return merr.WrapErrImportFailedMsg("not allowed to provide data for BM25 function output field '%s'", field.GetName())
		}
		if !common.GetCollectionAllowInsertNonBM25FunctionOutputs(schema.GetProperties()) {
			return merr.WrapErrImportFailedMsg("not allowed to provide data for function output field '%s', "+
				"set collection property '%s' to enable", field.GetName(), common.CollectionAllowInsertNonBM25FunctionOutputs)
		}
	}
	return nil
}

// RemoveUnpopulatedFunctionOutputFields removes function output fields that have no data
// from the InsertData. These fields are computed downstream (e.g., BM25 sparse vectors),
// not from the data source.
func RemoveUnpopulatedFunctionOutputFields(schema *schemapb.CollectionSchema, insertData *storage.InsertData) {
	for _, field := range schema.GetFields() {
		if field.GetIsFunctionOutput() {
			if data, ok := insertData.Data[field.GetFieldID()]; ok && data.RowNum() == 0 {
				delete(insertData.Data, field.GetFieldID())
			}
		}
	}
}

// GetSchemaTimezone retrieves the timezone string from the CollectionSchema's properties.
// It falls back to common.DefaultTimezone if the key is not found or the value is empty.
func GetSchemaTimezone(schema *schemapb.CollectionSchema) string {
	// 1. Attempt to retrieve the timezone value from the schema's properties.
	// We assume funcutil.TryGetAttrByKeyFromRepeatedKV returns the value and a boolean indicating existence.
	// If the key is not found, the returned timezone string will be the zero value ("").
	timezone, _ := funcutil.TryGetAttrByKeyFromRepeatedKV(common.TimezoneKey, schema.GetProperties())

	// 2. If the retrieved value is empty, use the system default timezone.
	if timezone == "" {
		timezone = common.DefaultTimezone
	}

	return timezone
}
