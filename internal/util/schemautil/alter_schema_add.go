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
	"strings"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type AlterSchemaAddKind int

const (
	AlterSchemaAddField AlterSchemaAddKind = iota + 1
	AlterSchemaAddFunction
	AlterSchemaAddFunctionField
	AlterSchemaAddStructSubField
)

type AlterSchemaAddPlan struct {
	Kind     AlterSchemaAddKind
	Field    *schemapb.FieldSchema
	Function *schemapb.FunctionSchema
	// StructPath is the parent struct s of a struct sub-field add, parsed
	// from the field name s[b]; Field keeps the full name s[b].
	StructPath string
	// Index meta bound to the newly added field, parsed from
	// FieldInfo.index_name/extra_params. A vector-type function output field
	// always materializes a bound index so that bump-schema-version compaction
	// results are never blocked on a missing vector index; empty or AUTOINDEX
	// params resolve to concrete ones via the AutoIndex config at prepare.
	IndexName        string
	IndexExtraParams []*commonpb.KeyValuePair
}

func (p *AlterSchemaAddPlan) HasField() bool {
	return p != nil && p.Field != nil
}

func (p *AlterSchemaAddPlan) HasFunction() bool {
	return p != nil && p.Function != nil
}

// SubFieldName returns b of a struct sub-field add whose field name is s[b].
func (p *AlterSchemaAddPlan) SubFieldName() string {
	return strings.TrimSuffix(strings.TrimPrefix(p.Field.GetName(), p.StructPath+"["), "]")
}

// NormalizeExternalStructSubFieldMapping binds a new child to its physical parent.
// Short child names are accepted only for ordinary external collections;
// milvus-table requires either empty or canonical parent_ext[child].
func NormalizeExternalStructSubFieldMapping(parent *schemapb.StructArrayFieldSchema, rawName, extField string, allowShortName bool) (string, error) {
	parentExt := parent.GetExternalField()
	if parentExt == "" {
		parentExt = parent.GetName()
	}
	expected := typeutil.ConcatStructFieldName(parentExt, rawName)
	if extField != "" && (!allowShortName || extField != rawName) && extField != expected {
		return "", merr.WrapErrParameterInvalidMsg("struct %q child %q must map to %q; external_field=%q", parent.GetName(), rawName, expected, extField)
	}
	return expected, nil
}

func ParseAlterSchemaAddRequest(addRequest *milvuspb.AlterCollectionSchemaRequest_AddRequest) (*AlterSchemaAddPlan, error) {
	if addRequest == nil {
		return nil, merr.WrapErrParameterInvalidMsg("add_request is nil")
	}

	fieldInfos := addRequest.GetFieldInfos()
	funcSchemas := addRequest.GetFuncSchema()
	if len(funcSchemas) > 1 {
		return nil, merr.WrapErrParameterInvalidMsg("For now, at most one function schema is supported")
	}
	if len(fieldInfos) > 1 {
		return nil, merr.WrapErrParameterInvalidMsg("For now, only one field info is supported")
	}

	var field *schemapb.FieldSchema
	var indexName string
	var indexExtraParams []*commonpb.KeyValuePair
	var structPath string
	if len(fieldInfos) == 1 {
		fieldInfo := fieldInfos[0]
		if fieldInfo == nil || fieldInfo.GetFieldSchema() == nil {
			return nil, merr.WrapErrParameterInvalidMsg("fieldSchema is nil in fieldInfos")
		}
		field = fieldInfo.GetFieldSchema()
		indexName = fieldInfo.GetIndexName()
		indexExtraParams = fieldInfo.GetExtraParams()
		var err error
		if structPath, err = ParseStructSubFieldName(field.GetName()); err != nil {
			return nil, err
		}
	}
	var function *schemapb.FunctionSchema
	if len(funcSchemas) == 1 {
		function = funcSchemas[0]
		if function == nil {
			return nil, merr.WrapErrParameterInvalidMsg("function schema is nil")
		}
	}
	if structPath != "" {
		if function != nil {
			return nil, merr.WrapErrParameterInvalidMsg("adding a struct sub-field cannot be combined with a function")
		}
		if indexName != "" || len(indexExtraParams) != 0 {
			return nil, merr.WrapErrParameterInvalidMsg("binding an index while adding a struct sub-field is not supported yet")
		}
		return &AlterSchemaAddPlan{Kind: AlterSchemaAddStructSubField, Field: field, StructPath: structPath}, nil
	}

	switch {
	case field != nil && function != nil:
		return &AlterSchemaAddPlan{
			Kind:             AlterSchemaAddFunctionField,
			Field:            field,
			Function:         function,
			IndexName:        indexName,
			IndexExtraParams: indexExtraParams,
		}, nil
	case field != nil:
		return &AlterSchemaAddPlan{Kind: AlterSchemaAddField, Field: field}, nil
	case function != nil:
		return &AlterSchemaAddPlan{Kind: AlterSchemaAddFunction, Function: function}, nil
	default:
		return nil, merr.WrapErrParameterInvalidMsg("fieldInfos and function schema are both empty")
	}
}

// ParseStructSubFieldName parses the name of a field to add. A name s[b] adds
// sub-field b to struct s and returns s; a name without brackets adds a
// top-level field and returns "". Only one level is supported in this release.
func ParseStructSubFieldName(name string) (string, error) {
	open := strings.IndexByte(name, '[')
	if open < 0 {
		if strings.IndexByte(name, ']') >= 0 {
			return "", invalidStructSubFieldName(name)
		}
		return "", nil
	}
	structName, rest := name[:open], name[open:]
	segments := 0
	for rest != "" {
		end := strings.IndexByte(rest, ']')
		if rest[0] != '[' || end < 0 {
			return "", invalidStructSubFieldName(name)
		}
		segment := rest[1:end]
		if segment == "" || strings.IndexByte(segment, '[') >= 0 {
			return "", invalidStructSubFieldName(name)
		}
		segments++
		rest = rest[end+1:]
	}
	if structName == "" {
		return "", invalidStructSubFieldName(name)
	}
	if segments > 1 {
		return "", merr.WrapErrParameterInvalidMsg("nested struct is not supported: field name %q must be struct_name[sub_field_name]", name)
	}
	return structName, nil
}

func invalidStructSubFieldName(name string) error {
	return merr.WrapErrParameterInvalidMsg("invalid struct sub-field name %q: must be struct_name[sub_field_name]", name)
}

func ValidateAlterSchemaAddFunctionPlan(plan *AlterSchemaAddPlan) error {
	if !plan.HasFunction() {
		return nil
	}

	function := plan.Function
	switch plan.Kind {
	case AlterSchemaAddFunction:
		return merr.WrapErrParameterInvalidMsg(
			"adding a function over existing fields is not supported; use add_function_field to add the function together with its new output field")
	case AlterSchemaAddFunctionField:
		if err := validateAddFunctionFieldAllowed(function); err != nil {
			return err
		}
		if err := validateAddFunctionFieldInputOutput(function); err != nil {
			return err
		}
		if function.GetOutputFieldNames()[0] != plan.Field.GetName() {
			return merr.WrapErrParameterInvalidMsg(
				"function output field %q must be the newly-added field %q",
				function.GetOutputFieldNames()[0],
				plan.Field.GetName(),
			)
		}
		// A vector output field always gets a bound index (empty/AUTOINDEX params
		// resolve via the AutoIndex config at prepare): without an index meta,
		// bump-schema-version compaction results can never pass the
		// indexed-visibility check and the whole backfill pipeline silently stalls.
		return nil
	default:
		return merr.WrapErrParameterInvalidMsg("unknown alter schema add request kind")
	}
}

func validateAddFunctionFieldAllowed(function *schemapb.FunctionSchema) error {
	switch function.GetType() {
	case schemapb.FunctionType_BM25, schemapb.FunctionType_MinHash:
		return nil
	default:
		return merr.WrapErrParameterInvalidMsg("For now, only BM25 and MinHash functions are supported in add_function_field interface")
	}
}

func validateAddFunctionFieldInputOutput(function *schemapb.FunctionSchema) error {
	switch function.GetType() {
	case schemapb.FunctionType_BM25:
		if len(function.GetInputFieldNames()) != 1 || len(function.GetOutputFieldNames()) != 1 {
			return merr.WrapErrParameterInvalidMsg("BM25 function should have exactly one input field and exactly one output field")
		}
		return nil
	case schemapb.FunctionType_MinHash:
		if len(function.GetInputFieldNames()) != 1 || len(function.GetOutputFieldNames()) != 1 {
			return merr.WrapErrParameterInvalidMsg("MinHash function should have exactly one input field and exactly one output field")
		}
		return nil
	default:
		return merr.WrapErrParameterInvalidMsg("unsupported function type in alter schema task: %s", function.GetType().String())
	}
}

// CheckNoFunctionCascade rejects a new function whose input field is the output
// field of an existing function. Cascade (function-on-function) is unsupported:
// the executor has no topological execution and backfill has no dependency
// ordering, so a chained output can never be materialized in a defined order.
func CheckNoFunctionCascade(existingFunctions []*schemapb.FunctionSchema, newFunction *schemapb.FunctionSchema) error {
	if newFunction == nil {
		return nil
	}
	existingOutputs := typeutil.NewSet[string]()
	for _, fn := range existingFunctions {
		existingOutputs.Insert(fn.GetOutputFieldNames()...)
	}
	for _, input := range newFunction.GetInputFieldNames() {
		if existingOutputs.Contain(input) {
			return merr.WrapErrParameterInvalidMsg(
				"function %s input field %s is the output of another function; function cascade is not supported",
				newFunction.GetName(), input)
		}
	}
	return nil
}

// subFieldMaxCapacityParams returns the type params holding a struct
// sub-field's max_capacity: the root of type_schema for a nested Array, the
// field's own type params otherwise.
func subFieldMaxCapacityParams(field *schemapb.FieldSchema) []*commonpb.KeyValuePair {
	if typeutil.IsNestedArrayTypeSchema(field.GetTypeSchema()) {
		return field.GetTypeSchema().GetTypeParams()
	}
	return field.GetTypeParams()
}

// FillAddedStructSubFieldMaxCapacity sets max_capacity on a sub-field being
// added to parent. All sub-fields of a struct share one max_capacity, so the
// value comes from the existing sub-fields. A value given in the request must
// equal it. A nested Array may also mirror it in its own type params.
func FillAddedStructSubFieldMaxCapacity(parent *schemapb.StructArrayFieldSchema, field *schemapb.FieldSchema) error {
	var structCapacity string
	for _, sibling := range parent.GetFields() {
		if value, ok := common.GetStringValue(subFieldMaxCapacityParams(sibling), common.MaxCapacityKey); ok {
			structCapacity = value
			break
		}
	}
	if structCapacity == "" {
		return nil
	}

	given := [][]*commonpb.KeyValuePair{subFieldMaxCapacityParams(field)}
	if typeutil.IsNestedArrayTypeSchema(field.GetTypeSchema()) {
		given = append(given, field.GetTypeParams())
	}
	for _, params := range given {
		value, ok := common.GetStringValue(params, common.MaxCapacityKey)
		if ok && !sameCapacity(value, structCapacity) {
			return merr.WrapErrParameterInvalidMsg(
				"max_capacity of added sub-field %s is %s, but struct field %s uses %s; omit it to use the struct's value",
				field.GetName(), value, parent.GetName(), structCapacity)
		}
	}

	if _, ok := common.GetStringValue(subFieldMaxCapacityParams(field), common.MaxCapacityKey); ok {
		return nil
	}
	param := &commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: structCapacity}
	if typeutil.IsNestedArrayTypeSchema(field.GetTypeSchema()) {
		field.TypeSchema.TypeParams = append(field.TypeSchema.TypeParams, param)
	} else {
		field.TypeParams = append(field.TypeParams, param)
	}
	return nil
}

func sameCapacity(a, b string) bool {
	x, errA := strconv.ParseInt(a, 10, 64)
	y, errB := strconv.ParseInt(b, 10, 64)
	if errA != nil || errB != nil {
		return a == b
	}
	return x == y
}

// StructFieldAlterableKeys lists the properties alter_collection_field accepts
// on a struct field or a struct sub-field. max_capacity is shared by all
// sub-fields of a struct, and sub-fields get no text index, so max_capacity,
// max_length and the analyzer params are not alterable there. The
// warmup.scalarField-style keys are only read from collection properties, so
// fields take the unqualified warmup and evictable keys.
var StructFieldAlterableKeys = []string{
	common.MmapEnabledKey,
	common.FieldDescriptionKey,
	common.WarmupKey,
	common.EvictableKey,
}

// StructAlterTarget reports whether name is a struct field or a struct
// sub-field of schema, as "struct field" or "struct sub-field". It returns ""
// for anything else.
func StructAlterTarget(schema *schemapb.CollectionSchema, name string) string {
	for _, structField := range schema.GetStructArrayFields() {
		if structField.GetName() == name {
			return "struct field"
		}
		for _, sub := range structField.GetFields() {
			if sub.GetName() == name {
				return "struct sub-field"
			}
		}
	}
	return ""
}

// ValidateStructFieldAlterKeys rejects properties that alter_collection_field
// cannot change on a struct field or a struct sub-field.
func ValidateStructFieldAlterKeys(target, name string, keys []string) error {
	for _, key := range keys {
		if !lo.Contains(StructFieldAlterableKeys, key) {
			return merr.WrapErrParameterInvalidMsg("%s can not be altered on %s %s", key, target, name)
		}
	}
	return nil
}
