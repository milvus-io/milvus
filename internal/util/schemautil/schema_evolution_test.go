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
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestValidateSchemaEvolutionAllowed(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*schemapb.CollectionSchema)
	}{
		{name: "unchanged", mutate: func(*schemapb.CollectionSchema) {}},
		{name: "add nullable field", mutate: func(schema *schemapb.CollectionSchema) {
			schema.Fields = append(schema.Fields, evolutionField(106, "nullable", schemapb.DataType_Int64, true))
			setMaxFieldID(schema, 106)
		}},
		{name: "add field with default", mutate: func(schema *schemapb.CollectionSchema) {
			field := evolutionField(106, "with_default", schemapb.DataType_Int64, false)
			field.DefaultValue = &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 7}}
			schema.Fields = append(schema.Fields, field)
			setMaxFieldID(schema, 106)
		}},
		{name: "add nullable struct container", mutate: func(schema *schemapb.CollectionSchema) {
			child := evolutionField(107, "profile[values]", schemapb.DataType_Array, true)
			child.ElementType = schemapb.DataType_Int64
			child.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "32"}}
			schema.StructArrayFields = append(schema.StructArrayFields, &schemapb.StructArrayFieldSchema{
				FieldID:  106,
				Name:     "profile",
				Nullable: true,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxCapacityKey, Value: "32"},
				},
				Fields: []*schemapb.FieldSchema{child},
			})
			setMaxFieldID(schema, 107)
		}},
		{name: "drop ordinary field", mutate: func(schema *schemapb.CollectionSchema) {
			schema.Fields = removeEvolutionField(schema.Fields, 105)
		}},
		{name: "grow max length", mutate: func(schema *schemapb.CollectionSchema) {
			setEvolutionTypeParam(evolutionFieldByID(schema, 104), common.MaxLengthKey, "512")
		}},
		{name: "grow max capacity", mutate: func(schema *schemapb.CollectionSchema) {
			setEvolutionTypeParam(evolutionFieldByID(schema, 105), common.MaxCapacityKey, "128")
		}},
		{name: "add function output field with producer", mutate: func(schema *schemapb.CollectionSchema) {
			output := evolutionField(106, "func_output", schemapb.DataType_SparseFloatVector, false)
			output.IsFunctionOutput = true
			schema.Fields = append(schema.Fields, output)
			schema.Functions = append(schema.Functions, &schemapb.FunctionSchema{
				Name:             "bm25",
				Type:             schemapb.FunctionType_BM25,
				OutputFieldNames: []string{"func_output"},
				OutputFieldIds:   []int64{106},
			})
			setMaxFieldID(schema, 106)
		}},
		{name: "enable dynamic field", mutate: func(schema *schemapb.CollectionSchema) {
			schema.EnableDynamicField = true
			field := evolutionField(106, common.MetaFieldName, schemapb.DataType_JSON, true)
			field.IsDynamic = true
			field.DefaultValue = &schemapb.ValueField{Data: &schemapb.ValueField_BytesData{BytesData: []byte("{}")}}
			schema.Fields = append(schema.Fields, field)
			setMaxFieldID(schema, 106)
		}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			oldSchema := evolutionBaseSchema()
			newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
			test.mutate(newSchema)
			require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
		})
	}

	t.Run("disable dynamic field", func(t *testing.T) {
		oldSchema := evolutionBaseSchema()
		oldSchema.EnableDynamicField = true
		field := evolutionField(106, common.MetaFieldName, schemapb.DataType_JSON, true)
		field.IsDynamic = true
		oldSchema.Fields = append(oldSchema.Fields, field)
		setMaxFieldID(oldSchema, 106)
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.EnableDynamicField = false
		newSchema.Fields = removeEvolutionField(newSchema.Fields, 106)
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("drop function and clear former output role", func(t *testing.T) {
		oldSchema := evolutionSchemaWithFunction()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.Functions = nil
		evolutionFieldByID(newSchema, 106).IsFunctionOutput = false
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("drop whole struct container", func(t *testing.T) {
		oldSchema := evolutionSchemaWithStruct()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.StructArrayFields = nil
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	for _, test := range []struct {
		name     string
		oldValue string
	}{
		{name: "repair missing max field id", oldValue: ""},
		{name: "repair malformed max field id", oldValue: "not-a-number"},
		{name: "repair stale low max field id", oldValue: "102"},
	} {
		t.Run(test.name, func(t *testing.T) {
			oldSchema := evolutionBaseSchema()
			if test.oldValue == "" {
				removeEvolutionProperty(oldSchema, common.MaxFieldIDKey)
			} else {
				setEvolutionProperty(oldSchema, common.MaxFieldIDKey, test.oldValue)
			}
			newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
			setMaxFieldID(newSchema, 105)
			require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
		})
	}

	t.Run("repair stale low max field id using struct child floor", func(t *testing.T) {
		oldSchema := evolutionSchemaWithStruct()
		setMaxFieldID(oldSchema, 102)
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		setMaxFieldID(newSchema, 107)
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("preserve stale high max field id", func(t *testing.T) {
		oldSchema := evolutionBaseSchema()
		setMaxFieldID(oldSchema, 120)
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.Fields = removeEvolutionField(newSchema.Fields, 105)
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	for _, test := range []struct {
		name  string
		value string
	}{
		{name: "unchanged malformed max field id", value: "not-a-number"},
		{name: "unchanged stale low max field id", value: "102"},
	} {
		t.Run(test.name, func(t *testing.T) {
			oldSchema := evolutionBaseSchema()
			setEvolutionProperty(oldSchema, common.MaxFieldIDKey, test.value)
			newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
			require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
		})
	}
}

func TestValidateSchemaEvolutionExternalStructAddition(t *testing.T) {
	for _, wholeStruct := range []bool{true, false} {
		for _, format := range []string{"milvus-table", "parquet", ""} {
			t.Run(strconv.FormatBool(wholeStruct)+"/"+format, func(t *testing.T) {
				oldSchema := evolutionSchemaWithStruct()
				if format != "" {
					oldSchema.StructArrayFields[0].ExternalField = "profile"
					oldSchema.ExternalSource = "s3://bucket/snapshot"
					oldSchema.ExternalSpec = `{"format":"` + format + `"}`
				}
				newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
				child := evolutionField(109, "profile[note]", schemapb.DataType_Array, true)
				child.ElementType = schemapb.DataType_Int64
				child.ElementNullable = true
				child.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "64"}}
				if wholeStruct {
					child.Name = "extra[note]"
					newSchema.StructArrayFields = append(newSchema.StructArrayFields, &schemapb.StructArrayFieldSchema{
						FieldID: 108, Name: "extra", Nullable: true,
						TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "64"}},
						Fields:     []*schemapb.FieldSchema{child},
					})
				} else {
					child.TypeParams = append(child.TypeParams, &commonpb.KeyValuePair{Key: common.StructSubFieldAddedKey, Value: "true"})
					newSchema.StructArrayFields[0].Fields = append(newSchema.StructArrayFields[0].Fields, child)
				}
				child.ExternalField = child.Name
				setMaxFieldID(newSchema, 109)
				err := ValidateSchemaEvolution(oldSchema, newSchema)
				if format == "milvus-table" || (format == "parquet" && !wholeStruct) {
					require.NoError(t, err)
					child.ExternalField = "other[note]"
					require.ErrorIs(t, ValidateSchemaEvolution(oldSchema, newSchema), merr.ErrParameterInvalid)
				} else {
					require.ErrorIs(t, err, merr.ErrParameterInvalid)
				}
			})
		}
	}
}

func TestValidateSchemaEvolutionRejectsKeptFieldReinterpretation(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*schemapb.FieldSchema)
	}{
		{name: "data type", mutate: func(field *schemapb.FieldSchema) { field.DataType = schemapb.DataType_Int32 }},
		{name: "element type", mutate: func(field *schemapb.FieldSchema) { field.ElementType = schemapb.DataType_Int32 }},
		{name: "element nullability", mutate: func(field *schemapb.FieldSchema) { field.ElementNullable = true }},
		{name: "nullability", mutate: func(field *schemapb.FieldSchema) { field.Nullable = false }},
		{name: "dimension", mutate: func(field *schemapb.FieldSchema) { setEvolutionTypeParam(field, common.DimKey, "256") }},
		{name: "function output role", mutate: func(field *schemapb.FieldSchema) { field.IsFunctionOutput = true }},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			oldSchema := evolutionBaseSchema()
			newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
			var field *schemapb.FieldSchema
			switch test.name {
			case "element type", "element nullability", "nullability":
				field = evolutionFieldByID(newSchema, 105)
			case "dimension":
				field = evolutionFieldByID(newSchema, 103)
			default:
				field = evolutionFieldByID(newSchema, 102)
			}
			test.mutate(field)
			require.Error(t, ValidateSchemaEvolution(oldSchema, newSchema))
		})
	}
}

func TestValidateSchemaEvolutionNestedArrayTypeSchema(t *testing.T) {
	nestedArray := func(leafType schemapb.DataType) *schemapb.FieldSchema {
		leafSchema := &schemapb.TypeSchema{
			Kind: &schemapb.TypeSchema_LeafType{LeafType: leafType},
		}
		if leafType == schemapb.DataType_VarChar {
			leafSchema.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "32"}}
		}
		return &schemapb.FieldSchema{
			FieldID:     106,
			Name:        "nested_array",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Array,
			Nullable:    true,
			TypeParams:  []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "32"}},
			TypeSchema: &schemapb.TypeSchema{
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "32"}},
				Kind: &schemapb.TypeSchema_ArrayElement{
					ArrayElement: &schemapb.TypeSchema{
						TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
						Kind: &schemapb.TypeSchema_ArrayElement{
							ArrayElement: leafSchema,
						},
					},
				},
			},
		}
	}

	newNestedArraySchema := func(leafType schemapb.DataType) (*schemapb.CollectionSchema, *schemapb.CollectionSchema) {
		oldSchema := evolutionBaseSchema()
		oldSchema.Fields = append(oldSchema.Fields, nestedArray(leafType))
		setMaxFieldID(oldSchema, 106)
		return oldSchema, proto.Clone(oldSchema).(*schemapb.CollectionSchema)
	}

	t.Run("allow root capacity change", func(t *testing.T) {
		oldSchema, newSchema := newNestedArraySchema(schemapb.DataType_Int64)
		field := evolutionFieldByID(newSchema, 106)
		field.TypeParams[0].Value = "64"
		field.TypeSchema.TypeParams[0].Value = "64"

		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("allow root capacity change without field mirror", func(t *testing.T) {
		oldSchema, newSchema := newNestedArraySchema(schemapb.DataType_Int64)
		evolutionFieldByID(oldSchema, 106).TypeParams = nil
		field := evolutionFieldByID(newSchema, 106)
		field.TypeParams = nil
		field.TypeSchema.TypeParams[0].Value = "64"

		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("reject unsynchronized root capacity mirror", func(t *testing.T) {
		oldSchema, newSchema := newNestedArraySchema(schemapb.DataType_Int64)
		evolutionFieldByID(newSchema, 106).TypeParams[0].Value = "64"

		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "must match type_schema root capacity")
	})

	t.Run("allow leaf max length change", func(t *testing.T) {
		oldSchema, newSchema := newNestedArraySchema(schemapb.DataType_VarChar)
		leafSchema := evolutionFieldByID(newSchema, 106).TypeSchema.GetArrayElement().GetArrayElement()
		leafSchema.TypeParams[0].Value = "64"

		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("allow nested capacity change", func(t *testing.T) {
		oldSchema, newSchema := newNestedArraySchema(schemapb.DataType_Int64)
		evolutionFieldByID(newSchema, 106).TypeSchema.GetArrayElement().TypeParams[0].Value = "24"

		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("reject leaf type change", func(t *testing.T) {
		oldSchema, newSchema := newNestedArraySchema(schemapb.DataType_Int64)
		evolutionFieldByID(newSchema, 106).TypeSchema = nestedArray(schemapb.DataType_VarChar).GetTypeSchema()

		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "cannot change the type schema")
	})

	t.Run("reject nesting change", func(t *testing.T) {
		oldSchema, newSchema := newNestedArraySchema(schemapb.DataType_Int64)
		evolutionFieldByID(newSchema, 106).TypeSchema.GetArrayElement().Kind = &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64}

		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "cannot change the type schema")
	})

	t.Run("reject element nullability change", func(t *testing.T) {
		oldSchema, newSchema := newNestedArraySchema(schemapb.DataType_Int64)
		evolutionFieldByID(newSchema, 106).TypeSchema.GetArrayElement().Nullable = true

		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "cannot change the type schema")
	})

	t.Run("reject leaf nullability change", func(t *testing.T) {
		oldSchema, newSchema := newNestedArraySchema(schemapb.DataType_Int64)
		evolutionFieldByID(newSchema, 106).TypeSchema.GetArrayElement().GetArrayElement().Nullable = true
		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "cannot change the type schema")
	})

	t.Run("reject removing nested capacity", func(t *testing.T) {
		oldSchema, newSchema := newNestedArraySchema(schemapb.DataType_Int64)
		evolutionFieldByID(newSchema, 106).TypeSchema.GetArrayElement().TypeParams = nil

		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "cannot remove or invalidate max_capacity")
	})
}

func TestValidateSchemaEvolutionRejectsNonMonotonicBounds(t *testing.T) {
	tests := []struct {
		name   string
		field  int64
		key    string
		value  string
		remove bool
	}{
		{name: "remove max length", field: 104, key: common.MaxLengthKey, remove: true},
		{name: "remove max capacity", field: 105, key: common.MaxCapacityKey, remove: true},
		{name: "zero max length", field: 104, key: common.MaxLengthKey, value: "0"},
		{name: "negative max length", field: 104, key: common.MaxLengthKey, value: "-8"},
		{name: "zero max capacity", field: 105, key: common.MaxCapacityKey, value: "0"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			oldSchema := evolutionBaseSchema()
			newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
			field := evolutionFieldByID(newSchema, test.field)
			if test.remove {
				removeEvolutionTypeParam(field, test.key)
			} else {
				setEvolutionTypeParam(field, test.key, test.value)
			}
			require.Error(t, ValidateSchemaEvolution(oldSchema, newSchema))
		})
	}

	t.Run("shrink max field id", func(t *testing.T) {
		oldSchema := evolutionBaseSchema()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		setMaxFieldID(newSchema, 104)
		require.Error(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("remove max field id", func(t *testing.T) {
		oldSchema := evolutionBaseSchema()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		removeEvolutionProperty(newSchema, common.MaxFieldIDKey)
		require.Error(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("alter max field id without allocating a field", func(t *testing.T) {
		oldSchema := evolutionBaseSchema()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		setMaxFieldID(newSchema, 110)
		require.Error(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})
}

func TestValidateSchemaEvolutionAllowsResizingFieldBounds(t *testing.T) {
	// max_length / max_capacity are write-time bounds, not a reinterpretation of
	// already-written data, so they may grow or shrink freely.
	tests := []struct {
		name  string
		field int64
		key   string
		value string
	}{
		{name: "shrink max length", field: 104, key: common.MaxLengthKey, value: "64"},
		{name: "grow max length", field: 104, key: common.MaxLengthKey, value: "1024"},
		{name: "shrink max capacity", field: 105, key: common.MaxCapacityKey, value: "16"},
		{name: "grow max capacity", field: 105, key: common.MaxCapacityKey, value: "256"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			oldSchema := evolutionBaseSchema()
			newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
			setEvolutionTypeParam(evolutionFieldByID(newSchema, test.field), test.key, test.value)
			require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
		})
	}
}

func TestValidateSchemaEvolutionRejectsUnsafeAddedFields(t *testing.T) {
	tests := []struct {
		name  string
		field *schemapb.FieldSchema
	}{
		{name: "non-nullable field without default", field: evolutionField(106, "required", schemapb.DataType_Int64, false)},
		{name: "orphan function output", field: func() *schemapb.FieldSchema {
			field := evolutionField(106, "orphan_output", schemapb.DataType_SparseFloatVector, false)
			field.IsFunctionOutput = true
			return field
		}()},
		{name: "primary key", field: func() *schemapb.FieldSchema {
			field := evolutionField(106, "new_pk", schemapb.DataType_Int64, true)
			field.IsPrimaryKey = true
			return field
		}()},
		{name: "auto id", field: func() *schemapb.FieldSchema {
			field := evolutionField(106, "auto_id", schemapb.DataType_Int64, true)
			field.AutoID = true
			return field
		}()},
		{name: "partition key", field: func() *schemapb.FieldSchema {
			field := evolutionField(106, "partition_key", schemapb.DataType_Int64, true)
			field.IsPartitionKey = true
			return field
		}()},
		{name: "system field id", field: evolutionField(int64(common.RowIDField), "fake_system", schemapb.DataType_Int64, true)},
		{name: "system field name", field: evolutionField(106, common.TimeStampFieldName, schemapb.DataType_Int64, true)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			oldSchema := evolutionBaseSchema()
			newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
			newSchema.Fields = append(newSchema.Fields, test.field)
			setMaxFieldID(newSchema, 106)
			require.Error(t, ValidateSchemaEvolution(oldSchema, newSchema))
		})
	}

	t.Run("reused dropped field id", func(t *testing.T) {
		oldSchema := evolutionBaseSchema()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.Fields = removeEvolutionField(newSchema.Fields, 105)
		newSchema.Fields = append(newSchema.Fields, evolutionField(105, "replacement", schemapb.DataType_Int64, true))
		require.Error(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("legacy schema must establish max field id before adding", func(t *testing.T) {
		oldSchema := evolutionBaseSchema()
		removeEvolutionProperty(oldSchema, common.MaxFieldIDKey)
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.Fields = append(newSchema.Fields, evolutionField(106, "nullable", schemapb.DataType_Int64, true))
		require.Error(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})
}

func TestValidateSchemaEvolutionRejectsStructSubFieldReparenting(t *testing.T) {
	oldSchema := evolutionBaseSchema()
	oldSchema.StructArrayFields = []*schemapb.StructArrayFieldSchema{
		{
			FieldID:  106,
			Name:     "left",
			Nullable: true,
			Fields: []*schemapb.FieldSchema{
				evolutionField(107, "left[value]", schemapb.DataType_Int64, true),
			},
		},
		{FieldID: 108, Name: "right", Nullable: true},
	}
	setMaxFieldID(oldSchema, 108)
	newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
	moved := newSchema.StructArrayFields[0].Fields[0]
	newSchema.StructArrayFields[0].Fields = nil
	newSchema.StructArrayFields[1].Fields = []*schemapb.FieldSchema{moved}

	require.Error(t, ValidateSchemaEvolution(oldSchema, newSchema))
}

func TestValidateSchemaEvolutionStructSubFieldMutation(t *testing.T) {
	t.Run("add child to kept container", func(t *testing.T) {
		oldSchema := evolutionSchemaWithStruct()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		child := evolutionStructChild(108, "profile[extra]", true)
		newSchema.StructArrayFields[0].Fields = append(newSchema.StructArrayFields[0].Fields, child)
		setMaxFieldID(newSchema, 108)
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("drop child from kept container", func(t *testing.T) {
		oldSchema := evolutionSchemaWithStruct()
		oldSchema.StructArrayFields[0].Fields = append(oldSchema.StructArrayFields[0].Fields, evolutionStructChild(108, "profile[extra]", true))
		setMaxFieldID(oldSchema, 108)
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.StructArrayFields[0].Fields = newSchema.StructArrayFields[0].Fields[:1]
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	for _, test := range []struct {
		name    string
		mutate  func(*schemapb.FieldSchema)
		message string
	}{
		{"non element nullable", func(f *schemapb.FieldSchema) { f.ElementNullable = false }, "must set element_nullable=true"},
		{"default value", func(f *schemapb.FieldSchema) {
			f.DefaultValue = &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 1}}
		}, "default value is not supported"},
		{"nullable differs", func(f *schemapb.FieldSchema) { f.Nullable = false }, "must match struct field"},
		{"protected role", func(f *schemapb.FieldSchema) { f.IsPartitionKey = true }, "protected role"},
		{"invalid type", func(f *schemapb.FieldSchema) { f.DataType = schemapb.DataType_Int64 }, "can only be array"},
	} {
		t.Run(test.name, func(t *testing.T) {
			oldSchema := evolutionSchemaWithStruct()
			newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
			child := evolutionStructChild(108, "profile[extra]", true)
			test.mutate(child)
			newSchema.StructArrayFields[0].Fields = append(newSchema.StructArrayFields[0].Fields, child)
			setMaxFieldID(newSchema, 108)
			require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), test.message)
		})
	}

	t.Run("non nullable parent accepts non nullable child", func(t *testing.T) {
		oldSchema := evolutionSchemaWithStruct()
		oldSchema.StructArrayFields[0].Nullable = false
		oldSchema.StructArrayFields[0].Fields[0].Nullable = false
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.StructArrayFields[0].Fields = append(newSchema.StructArrayFields[0].Fields, evolutionStructChild(108, "profile[extra]", false))
		setMaxFieldID(newSchema, 108)
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})
	t.Run("nested child nullability", func(t *testing.T) {
		oldSchema := evolutionSchemaWithStruct()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		child := evolutionStructChild(108, "profile[nested]", true)
		child.ElementType = schemapb.DataType_Array
		child.TypeSchema = &schemapb.TypeSchema{
			Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "32"}},
			Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
				Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
				Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
					Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64},
				}},
			}},
		}
		newSchema.StructArrayFields[0].Fields = append(newSchema.StructArrayFields[0].Fields, child)
		setMaxFieldID(newSchema, 108)
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
		child.TypeSchema.GetArrayElement().Nullable = false
		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "nullability must match")
		child.TypeSchema.GetArrayElement().Nullable = true
		child.TypeSchema.Nullable = false
		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "nullability must match")
	})
	t.Run("child id must exceed allocated maximum", func(t *testing.T) {
		oldSchema := evolutionSchemaWithStruct()
		setMaxFieldID(oldSchema, 110)
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.StructArrayFields[0].Fields = append(newSchema.StructArrayFields[0].Fields, evolutionStructChild(108, "profile[extra]", true))
		setMaxFieldID(newSchema, 110)
		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "reuses an already allocated field id")
	})

	t.Run("drop last child", func(t *testing.T) {
		oldSchema := evolutionSchemaWithStruct()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.StructArrayFields[0].Fields = nil
		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "cannot drop the last sub-field")
	})

	t.Run("drop last vector child", func(t *testing.T) {
		oldSchema := evolutionSchemaWithStruct()
		oldSchema.Fields = removeEvolutionField(oldSchema.Fields, 103)
		vector := evolutionStructChild(108, "profile[vector]", true)
		vector.DataType = schemapb.DataType_ArrayOfVector
		vector.ElementType = schemapb.DataType_FloatVector
		oldSchema.StructArrayFields[0].Fields = append(oldSchema.StructArrayFields[0].Fields, vector)
		setMaxFieldID(oldSchema, 108)
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.StructArrayFields[0].Fields = newSchema.StructArrayFields[0].Fields[:1]
		// The last vector may go: the collection becomes one without a vector field.
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
		withCollectionWithoutVectorDisabled(t, func() {
			require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "cannot drop the last vector field")
		})
	})

	t.Run("drop function input child", func(t *testing.T) {
		oldSchema := evolutionSchemaWithStruct()
		oldSchema.StructArrayFields[0].Fields = append(oldSchema.StructArrayFields[0].Fields, evolutionStructChild(108, "profile[extra]", true))
		oldSchema.Functions = []*schemapb.FunctionSchema{{Name: "f", InputFieldIds: []int64{108}}}
		setMaxFieldID(oldSchema, 108)
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.StructArrayFields[0].Fields = newSchema.StructArrayFields[0].Fields[:1]
		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "still references it")
	})

	t.Run("add whole container with non-nullable child", func(t *testing.T) {
		oldSchema := evolutionBaseSchema()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		child := evolutionField(107, "profile[values]", schemapb.DataType_Array, false)
		child.ElementType = schemapb.DataType_Int64
		child.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}}
		newSchema.StructArrayFields = []*schemapb.StructArrayFieldSchema{
			{FieldID: 106, Name: "profile", Nullable: true, Fields: []*schemapb.FieldSchema{child}},
		}
		setMaxFieldID(newSchema, 107)
		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "non-nullable sub-field")
	})

	t.Run("add empty whole container", func(t *testing.T) {
		oldSchema := evolutionBaseSchema()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.StructArrayFields = []*schemapb.StructArrayFieldSchema{
			{FieldID: 106, Name: "profile", Nullable: true},
		}
		setMaxFieldID(newSchema, 106)
		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "must contain at least one sub-field")
	})
}

func evolutionStructChild(id int64, name string, nullable bool) *schemapb.FieldSchema {
	child := evolutionField(id, name, schemapb.DataType_Array, nullable)
	child.ElementType = schemapb.DataType_Int64
	child.ElementNullable = true
	child.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "32"}}
	// The helper builds sub-fields added to an existing struct, which rootcoord
	// marks as added.
	MarkAddedStructSubField(child)
	return child
}

// The drop rule keeps an original sub-field in every kept struct. Segments
// written before a sub-field was added only store the original sub-fields, so
// dropping the last of them would leave those segments without a stored
// sibling for the added ones.
func TestValidateSchemaEvolutionKeepsOriginalStructSubField(t *testing.T) {
	withAdded := func() *schemapb.CollectionSchema {
		schema := evolutionSchemaWithStruct()
		schema.StructArrayFields[0].Fields = append(schema.StructArrayFields[0].Fields, evolutionStructChild(108, "profile[added]", true))
		setMaxFieldID(schema, 108)
		return schema
	}

	t.Run("drop the last original sub-field", func(t *testing.T) {
		oldSchema := withAdded()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.StructArrayFields[0].Fields = newSchema.StructArrayFields[0].Fields[1:]
		err := ValidateSchemaEvolution(oldSchema, newSchema)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "every remaining sub-field was added after the struct was created")
	})

	t.Run("drop an added sub-field", func(t *testing.T) {
		oldSchema := withAdded()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.StructArrayFields[0].Fields = newSchema.StructArrayFields[0].Fields[:1]
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("drop an original sub-field while another original remains", func(t *testing.T) {
		oldSchema := withAdded()
		second := evolutionField(109, "profile[second]", schemapb.DataType_Array, true)
		second.ElementType = schemapb.DataType_Int64
		second.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "32"}}
		oldSchema.StructArrayFields[0].Fields = append(oldSchema.StructArrayFields[0].Fields, second)
		setMaxFieldID(oldSchema, 109)
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.StructArrayFields[0].Fields = newSchema.StructArrayFields[0].Fields[1:]
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("drop the whole struct", func(t *testing.T) {
		oldSchema := withAdded()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.StructArrayFields = nil
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("unmarked sub-fields are original", func(t *testing.T) {
		oldSchema := evolutionSchemaWithStruct()
		second := evolutionField(108, "profile[second]", schemapb.DataType_Array, true)
		second.ElementType = schemapb.DataType_Int64
		second.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "32"}}
		oldSchema.StructArrayFields[0].Fields = append(oldSchema.StructArrayFields[0].Fields, second)
		setMaxFieldID(oldSchema, 108)
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.StructArrayFields[0].Fields = newSchema.StructArrayFields[0].Fields[1:]
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("added sub-field without the marker", func(t *testing.T) {
		oldSchema := evolutionSchemaWithStruct()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		child := evolutionStructChild(108, "profile[extra]", true)
		child.TypeParams = StripInternalStructSubFieldParams(child.TypeParams)
		newSchema.StructArrayFields[0].Fields = append(newSchema.StructArrayFields[0].Fields, child)
		setMaxFieldID(newSchema, 108)
		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "has no origin marker")
	})

	t.Run("marker cannot change in place", func(t *testing.T) {
		oldSchema := withAdded()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		added := newSchema.StructArrayFields[0].Fields[1]
		added.TypeParams = StripInternalStructSubFieldParams(added.TypeParams)
		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "origin marker")
		MarkAddedStructSubField(newSchema.StructArrayFields[0].Fields[0])
		added.TypeParams = oldSchema.StructArrayFields[0].Fields[1].TypeParams
		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "origin marker")
	})
}

func TestValidateSchemaEvolutionRejectsProtectedDrops(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*schemapb.CollectionSchema)
	}{
		{name: "primary key", mutate: func(schema *schemapb.CollectionSchema) { schema.Fields = removeEvolutionField(schema.Fields, 100) }},
		{name: "system field", mutate: func(schema *schemapb.CollectionSchema) {
			schema.Fields = removeEvolutionField(schema.Fields, int64(common.RowIDField))
		}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			oldSchema := evolutionBaseSchema()
			newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
			test.mutate(newSchema)
			require.Error(t, ValidateSchemaEvolution(oldSchema, newSchema))
		})
	}

	for _, test := range []struct {
		name string
		mark func(*schemapb.FieldSchema)
	}{
		{name: "partition key", mark: func(field *schemapb.FieldSchema) { field.IsPartitionKey = true }},
		{name: "clustering key", mark: func(field *schemapb.FieldSchema) { field.IsClusteringKey = true }},
	} {
		t.Run(test.name, func(t *testing.T) {
			oldSchema := evolutionBaseSchema()
			test.mark(evolutionFieldByID(oldSchema, 104))
			newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
			newSchema.Fields = removeEvolutionField(newSchema.Fields, 104)
			require.Error(t, ValidateSchemaEvolution(oldSchema, newSchema))
		})
	}

	t.Run("surviving function input", func(t *testing.T) {
		oldSchema := evolutionSchemaWithFunction()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.Fields = removeEvolutionField(newSchema.Fields, 102)
		require.Error(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("surviving function output", func(t *testing.T) {
		oldSchema := evolutionSchemaWithFunction()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.Fields = removeEvolutionField(newSchema.Fields, 106)
		require.Error(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})
}

func TestValidateSchemaEvolutionRejectsMalformedDynamicGraphs(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*schemapb.CollectionSchema)
	}{
		{name: "enabled without dynamic field", mutate: func(schema *schemapb.CollectionSchema) { schema.EnableDynamicField = true }},
		{name: "disabled with dynamic field", mutate: func(schema *schemapb.CollectionSchema) {
			field := evolutionField(106, common.MetaFieldName, schemapb.DataType_JSON, true)
			field.IsDynamic = true
			schema.Fields = append(schema.Fields, field)
			setMaxFieldID(schema, 106)
		}},
		{name: "multiple dynamic fields", mutate: func(schema *schemapb.CollectionSchema) {
			schema.EnableDynamicField = true
			for id := int64(106); id <= 107; id++ {
				field := evolutionField(id, common.MetaFieldName+strconv.FormatInt(id, 10), schemapb.DataType_JSON, true)
				field.IsDynamic = true
				schema.Fields = append(schema.Fields, field)
			}
			setMaxFieldID(schema, 107)
		}},
		{name: "dynamic field has wrong type", mutate: func(schema *schemapb.CollectionSchema) {
			schema.EnableDynamicField = true
			field := evolutionField(106, common.MetaFieldName, schemapb.DataType_Int64, true)
			field.IsDynamic = true
			schema.Fields = append(schema.Fields, field)
			setMaxFieldID(schema, 106)
		}},
		{name: "dynamic field has wrong name", mutate: func(schema *schemapb.CollectionSchema) {
			schema.EnableDynamicField = true
			field := evolutionField(106, "dynamic", schemapb.DataType_JSON, true)
			field.IsDynamic = true
			schema.Fields = append(schema.Fields, field)
			setMaxFieldID(schema, 106)
		}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			oldSchema := evolutionBaseSchema()
			newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
			test.mutate(newSchema)
			require.Error(t, ValidateSchemaEvolution(oldSchema, newSchema))
		})
	}
}

func TestValidateSchemaEvolutionClusteringKey(t *testing.T) {
	longDefault := func() *schemapb.ValueField {
		return &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 0}}
	}

	t.Run("add clustering key allowed", func(t *testing.T) {
		oldSchema := evolutionBaseSchema()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		ck := evolutionField(106, "ck", schemapb.DataType_Int64, false)
		ck.IsClusteringKey = true
		ck.DefaultValue = longDefault()
		newSchema.Fields = append(newSchema.Fields, ck)
		setMaxFieldID(newSchema, 106)
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("second clustering key rejected", func(t *testing.T) {
		oldSchema := evolutionBaseSchema()
		evolutionFieldByID(oldSchema, 104).IsClusteringKey = true
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		ck := evolutionField(106, "ck2", schemapb.DataType_Int64, false)
		ck.IsClusteringKey = true
		ck.DefaultValue = longDefault()
		newSchema.Fields = append(newSchema.Fields, ck)
		setMaxFieldID(newSchema, 106)
		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "one clustering key")
	})

	t.Run("enable clustering key in place on unclustered schema allowed", func(t *testing.T) {
		oldSchema := evolutionBaseSchema()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		evolutionFieldByID(newSchema, 103).IsClusteringKey = true
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("unset clustering key in place rejected", func(t *testing.T) {
		oldSchema := evolutionBaseSchema()
		evolutionFieldByID(oldSchema, 103).IsClusteringKey = true
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		evolutionFieldByID(newSchema, 103).IsClusteringKey = false
		require.ErrorIs(t, ValidateSchemaEvolution(oldSchema, newSchema), merr.ErrParameterInvalid)
	})

	t.Run("switch clustering key to another field rejected", func(t *testing.T) {
		oldSchema := evolutionBaseSchema()
		evolutionFieldByID(oldSchema, 103).IsClusteringKey = true
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		evolutionFieldByID(newSchema, 104).IsClusteringKey = true
		require.ErrorIs(t, ValidateSchemaEvolution(oldSchema, newSchema), merr.ErrParameterInvalid)
	})

	t.Run("enable clustering key on primary key or unsupported type rejected", func(t *testing.T) {
		oldSchema := evolutionBaseSchema()
		pkSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		evolutionFieldByID(pkSchema, 100).IsClusteringKey = true
		require.ErrorIs(t, ValidateSchemaEvolution(oldSchema, pkSchema), merr.ErrParameterInvalid)

		arrSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		evolutionFieldByID(arrSchema, 105).IsClusteringKey = true
		require.ErrorIs(t, ValidateSchemaEvolution(oldSchema, arrSchema), merr.ErrParameterInvalid)
	})
}

func evolutionBaseSchema() *schemapb.CollectionSchema {
	rowID := evolutionField(int64(common.RowIDField), common.RowIDFieldName, schemapb.DataType_Int64, false)
	rowID.AutoID = true
	timestamp := evolutionField(int64(common.TimeStampField), common.TimeStampFieldName, schemapb.DataType_Int64, false)
	pk := evolutionField(100, "pk", schemapb.DataType_Int64, false)
	pk.IsPrimaryKey = true
	body := evolutionField(102, "body", schemapb.DataType_Text, true)
	body.TypeParams = []*commonpb.KeyValuePair{{Key: common.EnableAnalyzerKey, Value: "true"}}
	vector := evolutionField(103, "embedding", schemapb.DataType_FloatVector, false)
	vector.TypeParams = []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}}
	title := evolutionField(104, "title", schemapb.DataType_VarChar, true)
	title.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "128"}}
	tags := evolutionField(105, "tags", schemapb.DataType_Array, true)
	tags.ElementType = schemapb.DataType_VarChar
	tags.TypeParams = []*commonpb.KeyValuePair{
		{Key: common.MaxCapacityKey, Value: "64"},
		{Key: common.MaxLengthKey, Value: "32"},
	}
	return &schemapb.CollectionSchema{
		Name:       "evolution",
		Fields:     []*schemapb.FieldSchema{rowID, timestamp, pk, body, vector, title, tags},
		Properties: []*commonpb.KeyValuePair{{Key: common.MaxFieldIDKey, Value: "105"}},
	}
}

func evolutionSchemaWithFunction() *schemapb.CollectionSchema {
	schema := evolutionBaseSchema()
	output := evolutionField(106, "sparse", schemapb.DataType_SparseFloatVector, false)
	output.IsFunctionOutput = true
	schema.Fields = append(schema.Fields, output)
	schema.Functions = []*schemapb.FunctionSchema{evolutionFunction(200, 102, 106)}
	setMaxFieldID(schema, 106)
	return schema
}

func evolutionSchemaWithStruct() *schemapb.CollectionSchema {
	schema := evolutionBaseSchema()
	child := evolutionField(107, "profile[values]", schemapb.DataType_Array, true)
	child.ElementType = schemapb.DataType_Int64
	child.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "32"}}
	schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{
		{
			FieldID:  106,
			Name:     "profile",
			Nullable: true,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.MaxCapacityKey, Value: "64"},
			},
			Fields: []*schemapb.FieldSchema{child},
		},
	}
	setMaxFieldID(schema, 107)
	return schema
}

func evolutionFunction(id, inputID, outputID int64) *schemapb.FunctionSchema {
	return &schemapb.FunctionSchema{
		Id:               id,
		Name:             "bm25",
		Type:             schemapb.FunctionType_BM25,
		InputFieldIds:    []int64{inputID},
		InputFieldNames:  []string{"body"},
		OutputFieldIds:   []int64{outputID},
		OutputFieldNames: []string{"sparse"},
	}
}

func evolutionField(id int64, name string, dataType schemapb.DataType, nullable bool) *schemapb.FieldSchema {
	return &schemapb.FieldSchema{FieldID: id, Name: name, DataType: dataType, Nullable: nullable}
}

func evolutionFieldByID(schema *schemapb.CollectionSchema, fieldID int64) *schemapb.FieldSchema {
	for _, field := range schema.GetFields() {
		if field.GetFieldID() == fieldID {
			return field
		}
	}
	return nil
}

func removeEvolutionField(fields []*schemapb.FieldSchema, fieldID int64) []*schemapb.FieldSchema {
	result := make([]*schemapb.FieldSchema, 0, len(fields))
	for _, field := range fields {
		if field.GetFieldID() != fieldID {
			result = append(result, field)
		}
	}
	return result
}

func setEvolutionTypeParam(field *schemapb.FieldSchema, key, value string) {
	for _, param := range field.GetTypeParams() {
		if param.GetKey() == key {
			param.Value = value
			return
		}
	}
	field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: key, Value: value})
}

func removeEvolutionTypeParam(field *schemapb.FieldSchema, key string) {
	params := make([]*commonpb.KeyValuePair, 0, len(field.GetTypeParams()))
	for _, param := range field.GetTypeParams() {
		if param.GetKey() != key {
			params = append(params, param)
		}
	}
	field.TypeParams = params
}

func setMaxFieldID(schema *schemapb.CollectionSchema, value int64) {
	for _, property := range schema.GetProperties() {
		if property.GetKey() == common.MaxFieldIDKey {
			property.Value = strconv.FormatInt(value, 10)
			return
		}
	}
	schema.Properties = append(schema.Properties, &commonpb.KeyValuePair{
		Key:   common.MaxFieldIDKey,
		Value: strconv.FormatInt(value, 10),
	})
}

func removeEvolutionProperty(schema *schemapb.CollectionSchema, key string) {
	properties := make([]*commonpb.KeyValuePair, 0, len(schema.GetProperties()))
	for _, property := range schema.GetProperties() {
		if property.GetKey() != key {
			properties = append(properties, property)
		}
	}
	schema.Properties = properties
}

func setEvolutionProperty(schema *schemapb.CollectionSchema, key, value string) {
	for _, property := range schema.GetProperties() {
		if property.GetKey() == key {
			property.Value = value
			return
		}
	}
	schema.Properties = append(schema.Properties, &commonpb.KeyValuePair{Key: key, Value: value})
}

// A collection created without a vector field may gain one later, through a
// top-level field, a struct array sub-field or a function output. Scalar
// changes on such a collection are allowed as before.
func TestValidateSchemaEvolutionVectorIntroduction(t *testing.T) {
	withoutVector := func() *schemapb.CollectionSchema {
		schema := evolutionBaseSchema()
		schema.Fields = removeEvolutionField(schema.Fields, 103)
		return schema
	}

	t.Run("scalar field added to a collection without vector", func(t *testing.T) {
		oldSchema := withoutVector()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.Fields = append(newSchema.Fields, evolutionField(106, "score", schemapb.DataType_Int64, true))
		setMaxFieldID(newSchema, 106)
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("scalar field dropped from a collection without vector", func(t *testing.T) {
		oldSchema := withoutVector()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		newSchema.Fields = removeEvolutionField(newSchema.Fields, 105)
		require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	})

	t.Run("vector field added to a collection with vector is not this rule", func(t *testing.T) {
		oldSchema := evolutionBaseSchema()
		newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		second := evolutionField(106, "embedding2", schemapb.DataType_FloatVector, false)
		second.TypeParams = []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}
		newSchema.Fields = append(newSchema.Fields, second)
		setMaxFieldID(newSchema, 106)
		if err := ValidateSchemaEvolution(oldSchema, newSchema); err != nil {
			require.NotContains(t, err.Error(), "has no vector field")
		}
	})

	introduced := []struct {
		name   string
		mutate func(*schemapb.CollectionSchema)
	}{
		{name: "vector field", mutate: func(schema *schemapb.CollectionSchema) {
			vector := evolutionField(106, "embedding", schemapb.DataType_FloatVector, true)
			vector.TypeParams = []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}
			schema.Fields = append(schema.Fields, vector)
			setMaxFieldID(schema, 106)
		}},
		{name: "function output vector", mutate: func(schema *schemapb.CollectionSchema) {
			output := evolutionField(106, "sparse", schemapb.DataType_SparseFloatVector, false)
			output.IsFunctionOutput = true
			schema.Fields = append(schema.Fields, output)
			schema.Functions = []*schemapb.FunctionSchema{evolutionFunction(200, 102, 106)}
			setMaxFieldID(schema, 106)
		}},
		{name: "struct sub-field vector", mutate: func(schema *schemapb.CollectionSchema) {
			child := evolutionField(107, "profile[vec]", schemapb.DataType_FloatVector, true)
			child.TypeParams = []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}
			schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{
				FieldID:    106,
				Name:       "profile",
				Nullable:   true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "64"}},
				Fields:     []*schemapb.FieldSchema{child},
			}}
			setMaxFieldID(schema, 107)
		}},
	}
	for _, test := range introduced {
		t.Run(test.name, func(t *testing.T) {
			oldSchema := withoutVector()
			newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
			test.mutate(newSchema)
			// A collection without a vector field may gain one. Other rules of
			// schema evolution still apply to the mutation, but none of them is
			// about the collection having had no vector.
			if err := ValidateSchemaEvolution(oldSchema, newSchema); err != nil {
				require.NotContains(t, err.Error(), "has no vector field")
			}
		})
	}
}

// TestValidateSchemaEvolutionLastVectorDrop: dropping the last vector field
// turns the collection into one without a vector field, which is allowed
// exactly while such collections may be created.
func TestValidateSchemaEvolutionLastVectorDrop(t *testing.T) {
	oldSchema := evolutionBaseSchema()
	newSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
	newSchema.Fields = removeEvolutionField(newSchema.Fields, 103)

	require.NoError(t, ValidateSchemaEvolution(oldSchema, newSchema))
	withCollectionWithoutVectorDisabled(t, func() {
		require.ErrorContains(t, ValidateSchemaEvolution(oldSchema, newSchema), "cannot drop the last vector field")
	})

	// With the switch off a collection that already has no vector field may
	// still gain one.
	withCollectionWithoutVectorDisabled(t, func() {
		grown := proto.Clone(newSchema).(*schemapb.CollectionSchema)
		vector := evolutionField(106, "embedding", schemapb.DataType_FloatVector, true)
		vector.TypeParams = []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}
		grown.Fields = append(grown.Fields, vector)
		setMaxFieldID(grown, 106)
		require.NoError(t, ValidateSchemaEvolution(newSchema, grown))
	})
}

func withCollectionWithoutVectorDisabled(t *testing.T, fn func()) {
	t.Helper()
	key := paramtable.Get().CommonCfg.EnableCollectionWithoutVector.Key
	paramtable.Get().Save(key, "false")
	defer paramtable.Get().Reset(key)
	fn()
}
