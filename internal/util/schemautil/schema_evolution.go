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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ValidateSchemaEvolution validates that a proposed schema can safely replace
// the committed schema without reinterpreting existing rows or leaving an
// inconsistent field graph.
func ValidateSchemaEvolution(oldSchema, newSchema *schemapb.CollectionSchema) error {
	if oldSchema == nil || newSchema == nil {
		return merr.WrapErrParameterInvalidMsg("old and new collection schemas must not be nil")
	}

	oldFields, err := buildEvolutionFieldMaps(oldSchema)
	if err != nil {
		return err
	}
	newFields, err := buildEvolutionFieldMaps(newSchema)
	if err != nil {
		return err
	}

	if err := validateKeptEvolutionFields(oldSchema, newSchema, oldFields, newFields); err != nil {
		return err
	}
	if err := validateAddedEvolutionFields(oldFields, newFields, newSchema); err != nil {
		return err
	}
	if err := validateDroppedEvolutionFields(oldFields, newFields, newSchema); err != nil {
		return err
	}
	// Function-graph validation (single producer, output binding, alter-immutability,
	// cascade) is owned by internal/util/function/validator (see #51360); this gate
	// intentionally only enforces the non-function structural invariants below.
	if err := validateEvolutionClusteringKey(newSchema); err != nil {
		return err
	}
	if err := validateEvolutionDynamicGraph(newSchema); err != nil {
		return err
	}
	return validateMaxFieldIDEvolution(oldSchema, newSchema, oldFields, newFields)
}

type evolutionFieldMaps struct {
	fields          map[int64]*schemapb.FieldSchema
	structFields    map[int64]*schemapb.StructArrayFieldSchema
	structSubFields map[int64]struct{}
	structParents   map[int64]int64
	allIDs          map[int64]string
}

func buildEvolutionFieldMaps(schema *schemapb.CollectionSchema) (*evolutionFieldMaps, error) {
	result := &evolutionFieldMaps{
		fields:          make(map[int64]*schemapb.FieldSchema),
		structFields:    make(map[int64]*schemapb.StructArrayFieldSchema),
		structSubFields: make(map[int64]struct{}),
		structParents:   make(map[int64]int64),
		allIDs:          make(map[int64]string),
	}
	addID := func(id int64, kind string) error {
		if previous, ok := result.allIDs[id]; ok {
			return merr.WrapErrParameterInvalidMsg("duplicate field id %d is used by both %s and %s", id, previous, kind)
		}
		result.allIDs[id] = kind
		return nil
	}

	for _, field := range schema.GetFields() {
		if field == nil {
			return nil, merr.WrapErrParameterInvalidMsg("collection schema contains a nil field")
		}
		if err := addID(field.GetFieldID(), "field"); err != nil {
			return nil, err
		}
		result.fields[field.GetFieldID()] = field
	}
	for _, structField := range schema.GetStructArrayFields() {
		if structField == nil {
			return nil, merr.WrapErrParameterInvalidMsg("collection schema contains a nil struct field")
		}
		if err := addID(structField.GetFieldID(), "struct field"); err != nil {
			return nil, err
		}
		result.structFields[structField.GetFieldID()] = structField
		for _, field := range structField.GetFields() {
			if field == nil {
				return nil, merr.WrapErrParameterInvalidMsg("struct field %q contains a nil sub-field", structField.GetName())
			}
			if err := addID(field.GetFieldID(), "struct sub-field"); err != nil {
				return nil, err
			}
			result.fields[field.GetFieldID()] = field
			result.structSubFields[field.GetFieldID()] = struct{}{}
			result.structParents[field.GetFieldID()] = structField.GetFieldID()
		}
	}
	return result, nil
}

func validateKeptEvolutionFields(oldSchema, newSchema *schemapb.CollectionSchema, oldFields, newFields *evolutionFieldMaps) error {
	for id, oldKind := range oldFields.allIDs {
		if newKind, kept := newFields.allIDs[id]; kept && oldKind != newKind {
			return merr.WrapErrParameterInvalidMsg("cannot change field id %d from %s to %s", id, oldKind, newKind)
		}
	}
	for id, oldParent := range oldFields.structParents {
		if newParent, kept := newFields.structParents[id]; kept && oldParent != newParent {
			return merr.WrapErrParameterInvalidMsg("cannot move struct sub-field id %d from parent %d to parent %d", id, oldParent, newParent)
		}
	}
	for id, oldField := range oldFields.fields {
		newField, kept := newFields.fields[id]
		if !kept {
			continue
		}
		if oldFields.allIDs[id] != newFields.allIDs[id] {
			return merr.WrapErrParameterInvalidMsg("cannot change the kind of field id %d in place", id)
		}
		_, isStructSub := newFields.structSubFields[id]
		if err := validateKeptEvolutionField(oldSchema, newSchema, oldField, newField, isStructSub); err != nil {
			return err
		}
	}
	for id, oldField := range oldFields.structFields {
		newField, kept := newFields.structFields[id]
		if !kept {
			continue
		}
		if oldField.GetName() != newField.GetName() {
			return merr.WrapErrParameterInvalidMsg("cannot rename struct field id %d from %q to %q", id, oldField.GetName(), newField.GetName())
		}
		if oldField.GetExternalField() != newField.GetExternalField() {
			return merr.WrapErrParameterInvalidMsg("cannot change the external_field of struct field %q in place", oldField.GetName())
		}
		if oldField.GetNullable() != newField.GetNullable() {
			return merr.WrapErrParameterInvalidMsg("cannot change the nullability of struct field %q in place", oldField.GetName())
		}
		if err := validateNumericBoundsEvolution(oldField.GetName(), oldField.GetTypeParams(), newField.GetTypeParams()); err != nil {
			return err
		}
	}
	return nil
}

func validateKeptEvolutionField(oldSchema, newSchema *schemapb.CollectionSchema, oldField, newField *schemapb.FieldSchema, isStructSub bool) error {
	name := oldField.GetName()
	switch {
	case name != newField.GetName():
		return merr.WrapErrParameterInvalidMsg("cannot rename field id %d from %q to %q", oldField.GetFieldID(), name, newField.GetName())
	case oldField.GetDataType() != newField.GetDataType():
		return merr.WrapErrParameterInvalidMsg("cannot change the data type of field %q in place", name)
	case oldField.GetElementType() != newField.GetElementType():
		return merr.WrapErrParameterInvalidMsg("cannot change the element type of field %q in place", name)
	case oldField.GetElementNullable() != newField.GetElementNullable():
		return merr.WrapErrParameterInvalidMsg("cannot change the element nullability of field %q in place", name)
	case oldField.GetNullable() != newField.GetNullable():
		return merr.WrapErrParameterInvalidMsg("cannot change the nullability of field %q in place", name)
	case !oldField.GetIsFunctionOutput() && newField.GetIsFunctionOutput():
		return merr.WrapErrParameterInvalidMsg("cannot repurpose existing field %q as a function output", name)
	case IsAddedStructSubField(oldField) != IsAddedStructSubField(newField):
		return merr.WrapErrParameterInvalidMsg("cannot change the origin marker of struct sub-field %q in place", name)
	case oldField.GetIsPrimaryKey() != newField.GetIsPrimaryKey(),
		oldField.GetIsPartitionKey() != newField.GetIsPartitionKey(),
		oldField.GetAutoID() != newField.GetAutoID(),
		oldField.GetIsDynamic() != newField.GetIsDynamic():
		return merr.WrapErrParameterInvalidMsg("cannot change the structural role of field %q in place", name)
	case oldField.GetIsClusteringKey() && !newField.GetIsClusteringKey():
		return merr.WrapErrParameterInvalidMsg("cannot unset clustering key of field %q in place", name)
	}
	if !oldField.GetIsClusteringKey() && newField.GetIsClusteringKey() {
		if isStructSub {
			return merr.WrapErrParameterInvalidMsg("clustering key is not supported for struct field, field name = %s", name)
		}
		if err := validateEnableClusteringKeyField(oldSchema, newField); err != nil {
			return err
		}
	}
	if err := validateTypeSchemaEvolution(name, oldField.GetTypeSchema(), newField.GetTypeSchema()); err != nil {
		return err
	}
	if err := typeutil.ValidateFieldTypeSchema(newField); err != nil {
		return err
	}
	if typeutil.IsNestedArrayTypeSchema(newField.GetTypeSchema()) {
		rootCapacity, _, err := evolutionNumericValue(
			newField.GetTypeSchema().GetTypeParams(), common.MaxCapacityKey)
		if err != nil {
			return merr.WrapErrParameterInvalidMsg(
				"field %q has an invalid type_schema root max_capacity", name)
		}
		mirrorCapacity, hasMirror, err := evolutionNumericValue(
			newField.GetTypeParams(), common.MaxCapacityKey)
		if err != nil {
			return merr.WrapErrParameterInvalidMsg(
				"field %q has an invalid max_capacity mirror", name)
		}
		if hasMirror && mirrorCapacity != rootCapacity {
			return merr.WrapErrParameterInvalidMsg(
				"type param %s of nested array field %s must match type_schema root capacity %d",
				common.MaxCapacityKey, name, rootCapacity)
		}
	}
	return validateNumericBoundsEvolution(name, oldField.GetTypeParams(), newField.GetTypeParams())
}

func validateTypeSchemaEvolution(fieldName string, oldTypeSchema, newTypeSchema *schemapb.TypeSchema) error {
	if oldTypeSchema == nil || newTypeSchema == nil {
		if oldTypeSchema == nil && newTypeSchema == nil {
			return nil
		}
		return merr.WrapErrParameterInvalidMsg("cannot change the type schema of field %q in place", fieldName)
	}
	if oldTypeSchema.GetNullable() != newTypeSchema.GetNullable() {
		return merr.WrapErrParameterInvalidMsg("cannot change the type schema of field %q in place", fieldName)
	}

	switch oldKind := oldTypeSchema.GetKind().(type) {
	case *schemapb.TypeSchema_ArrayElement:
		newKind, ok := newTypeSchema.GetKind().(*schemapb.TypeSchema_ArrayElement)
		if !ok || oldKind.ArrayElement == nil || newKind.ArrayElement == nil {
			return merr.WrapErrParameterInvalidMsg("cannot change the type schema of field %q in place", fieldName)
		}
		if err := validateNumericBoundsEvolution(fieldName, oldTypeSchema.GetTypeParams(), newTypeSchema.GetTypeParams()); err != nil {
			return err
		}
		return validateTypeSchemaEvolution(fieldName, oldKind.ArrayElement, newKind.ArrayElement)
	case *schemapb.TypeSchema_LeafType:
		newKind, ok := newTypeSchema.GetKind().(*schemapb.TypeSchema_LeafType)
		if !ok || oldKind.LeafType != newKind.LeafType {
			return merr.WrapErrParameterInvalidMsg("cannot change the type schema of field %q in place", fieldName)
		}
		return validateNumericBoundsEvolution(fieldName, oldTypeSchema.GetTypeParams(), newTypeSchema.GetTypeParams())
	default:
		return merr.WrapErrParameterInvalidMsg("cannot change the type schema of field %q in place", fieldName)
	}
}

func validateAddedEvolutionFields(oldFields, newFields *evolutionFieldMaps, newSchema *schemapb.CollectionSchema) error {
	for id, field := range newFields.fields {
		if _, existed := oldFields.allIDs[id]; existed {
			continue
		}
		if _, isSubField := newFields.structSubFields[id]; isSubField {
			parentID := newFields.structParents[id]
			parent := newFields.structFields[parentID]
			parentExt := parent.GetExternalField()
			if parentExt == "" {
				parentExt = parent.GetName()
			}
			shortName, err := typeutil.ExtractStructFieldName(field.GetName())
			expectedExt := field.GetName()
			if err == nil {
				expectedExt = typeutil.ConcatStructFieldName(parentExt, shortName)
			}
			oldParent, parentExisted := oldFields.structFields[parentID]
			mappingAllowed := oldParent.GetExternalField() != "" || typeutil.NewStorageColumnResolver(newSchema).IsMilvusTable()
			mappedStructChild := mappingAllowed && field.GetExternalField() == expectedExt
			if field.GetIsPrimaryKey() || field.GetAutoID() || field.GetIsPartitionKey() || field.GetIsClusteringKey() || field.GetIsFunctionOutput() || field.GetIsDynamic() || (field.GetExternalField() != "" && !mappedStructChild) {
				return merr.WrapErrParameterInvalidMsg("cannot add struct sub-field %q with a protected role", field.GetName())
			}
			if parentExisted {
				if err := validateAddedEvolutionStructSubField(field, parent); err != nil {
					return err
				}
			} else if !field.GetNullable() {
				return merr.WrapErrParameterInvalidMsg("cannot add non-nullable sub-field %q in a new struct field", field.GetName())
			}
			continue
		}
		if err := validateAddedEvolutionField(field, newSchema); err != nil {
			return err
		}
	}
	for id, structField := range newFields.structFields {
		if _, existed := oldFields.allIDs[id]; existed {
			continue
		}
		if structField.GetFieldID() < common.StartOfUserFieldID || isReservedEvolutionFieldName(structField.GetName()) {
			return merr.WrapErrParameterInvalidMsg("cannot add system struct field %q online", structField.GetName())
		}
		if !structField.GetNullable() {
			return merr.WrapErrParameterInvalidMsg("cannot add non-nullable struct field %q online", structField.GetName())
		}
		if len(structField.GetFields()) == 0 {
			return merr.WrapErrParameterInvalidMsg("new struct field %q must contain at least one sub-field", structField.GetName())
		}
	}
	return nil
}

func validateAddedEvolutionStructSubField(field *schemapb.FieldSchema, parent *schemapb.StructArrayFieldSchema) error {
	// Rootcoord marks every sub-field added to an existing struct, so that the
	// drop rule can tell it from the original sub-fields.
	if !IsAddedStructSubField(field) {
		return merr.WrapErrServiceInternalMsg("added sub-field %q of struct field %q has no origin marker", field.GetName(), parent.GetName())
	}
	if !field.GetElementNullable() {
		return merr.WrapErrParameterInvalidMsg("added sub-field %q of struct field %q must set element_nullable=true", field.GetName(), parent.GetName())
	}
	if field.GetDefaultValue() != nil {
		return merr.WrapErrParameterInvalidMsg("default value is not supported for struct field, field name = %s", field.GetName())
	}
	if field.GetNullable() != parent.GetNullable() {
		return merr.WrapErrParameterInvalidMsg("sub-field %q nullable=%t must match struct field %q nullable=%t", field.GetName(), field.GetNullable(), parent.GetName(), parent.GetNullable())
	}
	if field.GetDataType() != schemapb.DataType_Array && field.GetDataType() != schemapb.DataType_ArrayOfVector {
		return merr.WrapErrParameterInvalidMsg("fields in StructArrayField can only be array or array of vector, but field %s is %s", field.GetName(), field.GetDataType())
	}
	if err := typeutil.ValidateFieldTypeSchema(field); err != nil {
		return err
	}
	if typeutil.IsNestedArrayTypeSchema(field.GetTypeSchema()) {
		inner := field.GetTypeSchema().GetArrayElement()
		if _, ok := inner.GetArrayElement().GetKind().(*schemapb.TypeSchema_LeafType); !ok {
			return merr.WrapErrParameterInvalidMsg("nested array field %s supports exactly one nested array level", field.GetName())
		}
		if field.GetTypeSchema().GetNullable() != parent.GetNullable() || inner.GetNullable() != field.GetElementNullable() {
			return merr.WrapErrParameterInvalidMsg("nested array field %q nullability must match struct nullable and element_nullable", field.GetName())
		}
	} else if field.GetDataType() == schemapb.DataType_Array {
		if err := typeutil.ValidateArrayElementType(field.GetElementType()); err != nil {
			return err
		}
	} else if !typeutil.IsFixDimVectorType(field.GetElementType()) {
		return merr.WrapErrParameterInvalidMsg("unsupported element type %s of ArrayOfVector field %s", field.GetElementType(), field.GetName())
	}
	return nil
}

func validateAddedEvolutionField(field *schemapb.FieldSchema, newSchema *schemapb.CollectionSchema) error {
	name := field.GetName()
	dynamicEnabled := newSchema.GetEnableDynamicField()
	if field.GetIsPrimaryKey() {
		return merr.WrapErrParameterInvalidMsg("cannot add primary key field %q online", name)
	}
	if field.GetAutoID() {
		return merr.WrapErrParameterInvalidMsg("cannot add auto-ID field %q online", name)
	}
	if field.GetIsPartitionKey() {
		return merr.WrapErrParameterInvalidMsg("cannot add partition key field %q online", name)
	}
	if field.GetFieldID() < common.StartOfUserFieldID {
		return merr.WrapErrParameterInvalidMsg("cannot add system field %q online", name)
	}
	if isReservedEvolutionFieldName(name) && (!dynamicEnabled || !field.GetIsDynamic() || name != common.MetaFieldName) {
		return merr.WrapErrParameterInvalidMsg("cannot add system field %q online", name)
	}
	if field.GetIsFunctionOutput() {
		// A function-output field is only legitimate when a function in the new
		// schema actually produces it. Ordinary AddField does not run the function
		// graph validator, so without this check a request could persist an orphan
		// output field with no owning function (later index creation then fails).
		if !evolutionFieldHasFunctionProducer(newSchema, field) {
			return merr.WrapErrParameterInvalidMsg("cannot add field %q marked as a function output with no producing function", name)
		}
		return nil
	}
	if field.GetIsDynamic() {
		return nil
	}
	if field.GetExternalField() == "" && typeutil.IsExternalCollection(newSchema) {
		return merr.WrapErrParameterInvalidMsg("add field operation on external collection requires external_field mapping, field name = %s", name)
	}
	if !field.GetNullable() && field.GetDefaultValue() == nil {
		return merr.WrapErrParameterInvalidMsg("cannot add non-nullable field %q without a default value", name)
	}
	return nil
}

func validateDroppedEvolutionFields(oldFields, newFields *evolutionFieldMaps, newSchema *schemapb.CollectionSchema) error {
	for id, field := range oldFields.fields {
		if _, kept := newFields.allIDs[id]; kept {
			continue
		}
		if parentID, isSubField := oldFields.structParents[id]; isSubField {
			if parent, parentKept := newFields.structFields[parentID]; parentKept {
				if len(parent.GetFields()) == 0 {
					return merr.WrapErrParameterInvalidMsg("cannot drop the last sub-field %q of struct field %q, drop the struct field instead", field.GetName(), parent.GetName())
				}
				// The struct stays: it must keep an original sub-field so that
				// readers of old segments still have a stored sibling.
				if err := CheckStructKeepsOriginalSubField(parent.GetName(), field.GetName(), parent.GetFields()); err != nil {
					return err
				}
			}
		}
		if err := validateDroppedEvolutionField(field, newSchema); err != nil {
			return err
		}
	}
	return nil
}

func validateDroppedEvolutionField(field *schemapb.FieldSchema, newSchema *schemapb.CollectionSchema) error {
	name := field.GetName()
	switch {
	case field.GetIsPrimaryKey():
		return merr.WrapErrParameterInvalidMsg("cannot drop primary key field %q", name)
	case field.GetIsPartitionKey():
		return merr.WrapErrParameterInvalidMsg("cannot drop partition key field %q", name)
	case field.GetIsClusteringKey():
		return merr.WrapErrParameterInvalidMsg("cannot drop clustering key field %q", name)
	case field.GetFieldID() < common.StartOfUserFieldID:
		return merr.WrapErrParameterInvalidMsg("cannot drop system field %q", name)
	case isReservedEvolutionFieldName(name) && (!field.GetIsDynamic() || newSchema.GetEnableDynamicField()):
		return merr.WrapErrParameterInvalidMsg("cannot drop system field %q", name)
	}
	if function := evolutionFunctionReferencing(newSchema, field.GetFieldID()); function != "" {
		return merr.WrapErrParameterInvalidMsg("cannot drop field %q while function %q still references it", name, function)
	}
	// Dropping the last vector field turns the collection into one without a
	// vector field, which is allowed only while such collections may be created.
	if typeutil.IsVectorType(field.GetDataType()) && !evolutionHasVectorField(newSchema) &&
		!paramtable.Get().CommonCfg.EnableCollectionWithoutVector.GetAsBool() {
		return merr.WrapErrParameterInvalidMsg("cannot drop the last vector field %q", name)
	}
	return nil
}

// validateEvolutionClusteringKey allows a clustering-key field to be added or
// enabled online on an unclustered collection, while enforcing that a collection
// is clustered on at most one field.
func validateEvolutionClusteringKey(schema *schemapb.CollectionSchema) error {
	clusteringKey := ""
	for _, field := range schema.GetFields() {
		if !field.GetIsClusteringKey() {
			continue
		}
		if clusteringKey != "" {
			return merr.WrapErrParameterInvalidMsg("collection can only have one clustering key, but got both %q and %q", clusteringKey, field.GetName())
		}
		clusteringKey = field.GetName()
	}
	return nil
}

// ValidateEnableClusteringKey validates an AlterCollectionField property mutation
// that binds is_clustering_key=true on an existing top-level field. It returns
// alreadySet=true when the target field is already the collection's clustering key.
func ValidateEnableClusteringKey(schema *schemapb.CollectionSchema, fieldName string, rawValue string) (bool, error) {
	val, err := strconv.ParseBool(strings.TrimSpace(rawValue))
	if err != nil {
		return false, merr.WrapErrParameterInvalidMsg("%s should be a boolean, but got %s", common.IsClusteringKey, rawValue)
	}
	if !val {
		return false, merr.WrapErrParameterInvalidMsg("cannot disable or unset %s on field %q", common.IsClusteringKey, fieldName)
	}
	var targetField *schemapb.FieldSchema
	for _, field := range schema.GetFields() {
		if field.GetName() == fieldName {
			targetField = field
			break
		}
	}
	if targetField == nil {
		return false, merr.WrapErrParameterInvalidMsg("field %s does not exist in collection", fieldName)
	}
	if err := validateEnableClusteringKeyField(schema, targetField); err != nil {
		return false, err
	}
	return targetField.GetIsClusteringKey(), nil
}

func validateEnableClusteringKeyField(schema *schemapb.CollectionSchema, targetField *schemapb.FieldSchema) error {
	name := targetField.GetName()
	if typeutil.IsExternalCollection(schema) {
		return merr.WrapErrParameterInvalidMsg("clustering key is not supported for external collection")
	}
	if targetField.GetFieldID() > 0 && targetField.GetFieldID() < common.StartOfUserFieldID {
		return merr.WrapErrParameterInvalidMsg("system field %q cannot be clustering key", name)
	}
	if isReservedEvolutionFieldName(name) {
		return merr.WrapErrParameterInvalidMsg("system field %q cannot be clustering key", name)
	}
	if targetField.GetIsPrimaryKey() {
		return merr.WrapErrParameterInvalidMsg("primary key field %q cannot be clustering key", name)
	}
	if targetField.GetIsDynamic() {
		return merr.WrapErrParameterInvalidMsg("dynamic field %q cannot be clustering key", name)
	}
	if targetField.GetIsFunctionOutput() {
		return merr.WrapErrParameterInvalidMsg("function output field %q cannot be clustering key", name)
	}
	if !typeutil.IsClusteringKeyType(targetField.GetDataType()) {
		return merr.WrapErrParameterInvalidMsg("clustering key field %s has unsupported data type %s", name, targetField.GetDataType().String())
	}
	shouldLoad, err := common.ShouldFieldBeLoaded(targetField.GetTypeParams())
	if err != nil || !shouldLoad {
		return merr.WrapErrParameterInvalidMsg("Clustering Key field %s cannot skip loading", name)
	}
	for _, field := range schema.GetFields() {
		if field.GetIsClusteringKey() && field.GetName() != name {
			return merr.WrapErrParameterInvalidMsg("collection can only have one clustering key, already has %q", field.GetName())
		}
	}
	for _, structField := range schema.GetStructArrayFields() {
		for _, sub := range structField.GetFields() {
			if sub.GetIsClusteringKey() {
				return merr.WrapErrParameterInvalidMsg("collection can only have one clustering key, already has %q", sub.GetName())
			}
		}
	}
	return nil
}

func validateEvolutionDynamicGraph(schema *schemapb.CollectionSchema) error {
	var dynamicField *schemapb.FieldSchema
	for _, field := range schema.GetFields() {
		if !field.GetIsDynamic() {
			continue
		}
		if dynamicField != nil {
			return merr.WrapErrParameterInvalidMsg("collection schema contains more than one dynamic field")
		}
		dynamicField = field
	}
	if !schema.GetEnableDynamicField() {
		if dynamicField != nil {
			return merr.WrapErrParameterInvalidMsg("dynamic field %q exists while dynamic fields are disabled", dynamicField.GetName())
		}
		return nil
	}
	if dynamicField == nil {
		return merr.WrapErrParameterInvalidMsg("dynamic fields are enabled but the dynamic field is missing")
	}
	if dynamicField.GetName() != common.MetaFieldName || dynamicField.GetDataType() != schemapb.DataType_JSON {
		return merr.WrapErrParameterInvalidMsg("dynamic field must be the JSON field %q", common.MetaFieldName)
	}
	if dynamicField.GetIsFunctionOutput() {
		return merr.WrapErrParameterInvalidMsg("dynamic field %q cannot be a function output", dynamicField.GetName())
	}
	return nil
}

// validateNumericBoundsEvolution rejects field-param changes that would
// reinterpret already-written data. A vector dimension is immutable: reading
// existing vectors under a new dim yields garbage. max_length / max_capacity
// are write-time bounds only — existing rows stay readable and new inserts are
// validated against the new bound — so they may grow or shrink freely; they may
// not be removed or invalidated (that would drop the bound entirely).
func validateNumericBoundsEvolution(fieldName string, oldParams, newParams []*commonpb.KeyValuePair) error {
	for _, key := range []string{common.MaxLengthKey, common.MaxCapacityKey} {
		_, existed, err := evolutionNumericValue(oldParams, key)
		if err != nil {
			return merr.WrapErrParameterInvalidMsg("field %q has an invalid old %s bound", fieldName, key)
		}
		if !existed {
			continue
		}
		newValue, kept, err := evolutionNumericValue(newParams, key)
		if err != nil || !kept {
			return merr.WrapErrParameterInvalidMsg("cannot remove or invalidate %s of field %q", key, fieldName)
		}
		if newValue <= 0 {
			return merr.WrapErrParameterInvalidMsg("%s of field %q must be a positive integer, got %d", key, fieldName, newValue)
		}
	}

	oldDim, existed, err := evolutionNumericValue(oldParams, common.DimKey)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg("field %q has an invalid old dimension", fieldName)
	}
	if !existed {
		return nil
	}
	newDim, kept, err := evolutionNumericValue(newParams, common.DimKey)
	if err != nil || !kept || oldDim != newDim {
		return merr.WrapErrParameterInvalidMsg("cannot change or remove the dimension of field %q", fieldName)
	}
	return nil
}

func evolutionNumericValue(params []*commonpb.KeyValuePair, key string) (int64, bool, error) {
	for _, param := range params {
		if param.GetKey() != key {
			continue
		}
		value, err := strconv.ParseInt(param.GetValue(), 10, 64)
		return value, true, err
	}
	return 0, false, nil
}

func validateMaxFieldIDEvolution(oldSchema, newSchema *schemapb.CollectionSchema, oldFields, newFields *evolutionFieldMaps) error {
	oldProperty, err := evolutionSchemaIntProperty(oldSchema, common.MaxFieldIDKey)
	if err != nil {
		return err
	}
	newProperty, err := evolutionSchemaIntProperty(newSchema, common.MaxFieldIDKey)
	if err != nil {
		return err
	}
	if proto.Equal(oldSchema, newSchema) {
		return nil
	}

	oldFloor := maxEvolutionFieldID(oldFields)
	if oldProperty.valid && oldProperty.value > oldFloor {
		oldFloor = oldProperty.value
	}
	expectedMax := oldFloor
	if newLiveMax := maxEvolutionFieldID(newFields); newLiveMax > expectedMax {
		expectedMax = newLiveMax
	}
	if !newProperty.present || !newProperty.valid {
		return merr.WrapErrParameterInvalidMsg("schema evolution must contain a valid %s property", common.MaxFieldIDKey)
	}
	if newProperty.value != expectedMax {
		return merr.WrapErrParameterInvalidMsg("%s must be %d after this evolution, got %d", common.MaxFieldIDKey, expectedMax, newProperty.value)
	}

	for id := range newFields.allIDs {
		if _, existed := oldFields.allIDs[id]; !existed && id <= oldFloor {
			return merr.WrapErrParameterInvalidMsg("new field id %d reuses an already allocated field id", id)
		}
	}
	return nil
}

type evolutionIntProperty struct {
	value   int64
	present bool
	valid   bool
}

func evolutionSchemaIntProperty(schema *schemapb.CollectionSchema, key string) (evolutionIntProperty, error) {
	result := evolutionIntProperty{}
	for _, property := range schema.GetProperties() {
		if property.GetKey() != key {
			continue
		}
		if result.present {
			return evolutionIntProperty{}, merr.WrapErrParameterInvalidMsg("schema contains duplicate property %q", key)
		}
		result.present = true
		parsed, err := strconv.ParseInt(property.GetValue(), 10, 64)
		if err != nil {
			continue
		}
		result.value = parsed
		result.valid = true
	}
	return result, nil
}

func maxEvolutionFieldID(fields *evolutionFieldMaps) int64 {
	maxID := int64(common.StartOfUserFieldID)
	for id := range fields.allIDs {
		if id > maxID {
			maxID = id
		}
	}
	return maxID
}

func isReservedEvolutionFieldName(name string) bool {
	switch name {
	case common.RowIDFieldName, common.TimeStampFieldName, common.MetaFieldName, common.VirtualPKFieldName:
		return true
	default:
		return false
	}
}

func evolutionFunctionReferencing(schema *schemapb.CollectionSchema, fieldID int64) string {
	for _, function := range schema.GetFunctions() {
		for _, inputID := range function.GetInputFieldIds() {
			if inputID == fieldID {
				return function.GetName()
			}
		}
		for _, outputID := range function.GetOutputFieldIds() {
			if outputID == fieldID {
				return function.GetName()
			}
		}
	}
	return ""
}

// evolutionFieldHasFunctionProducer reports whether some function in the schema
// produces the given field as an output. Field id and name are matched because
// they are populated at different stages of the add-function-field flow.
func evolutionFieldHasFunctionProducer(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema) bool {
	for _, function := range schema.GetFunctions() {
		for _, outputID := range function.GetOutputFieldIds() {
			if outputID == field.GetFieldID() {
				return true
			}
		}
		for _, outputName := range function.GetOutputFieldNames() {
			if outputName == field.GetName() {
				return true
			}
		}
	}
	return false
}

func evolutionHasVectorField(schema *schemapb.CollectionSchema) bool {
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		if typeutil.IsVectorType(field.GetDataType()) {
			return true
		}
	}
	return false
}
