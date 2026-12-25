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
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestIsTextMatchEnabled(t *testing.T) {
	for _, tc := range []struct {
		name     string
		dataType schemapb.DataType
		values   []string
		want     bool
	}{
		{name: "missing", dataType: schemapb.DataType_VarChar},
		{name: "invalid", dataType: schemapb.DataType_VarChar, values: []string{"true", "invalid"}},
		{name: "last disables", dataType: schemapb.DataType_VarChar, values: []string{"true", "false"}},
		{name: "last enables", dataType: schemapb.DataType_Text, values: []string{"false", "1"}, want: true},
		{name: "legacy string", dataType: schemapb.DataType_String, values: []string{"true"}, want: true},
		{name: "non-string", dataType: schemapb.DataType_JSON, values: []string{"true"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			field := &schemapb.FieldSchema{DataType: tc.dataType}
			for _, value := range tc.values {
				field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: value})
			}
			require.Equal(t, tc.want, IsTextMatchEnabled(field))
		})
	}
}

func TestTextBooleanTypeParams(t *testing.T) {
	for _, dt := range []schemapb.DataType{schemapb.DataType_VarChar, schemapb.DataType_Text, schemapb.DataType_Array} {
		field := &schemapb.FieldSchema{DataType: dt}
		if dt == schemapb.DataType_Array {
			field.ElementType = schemapb.DataType_VarChar
			field.TypeParams = []*commonpb.KeyValuePair{{Key: common.ArrayTextMatchKey, Value: "true"}}
		}
		require.False(t, CreateFieldSchemaHelper(field).EnableAnalyzer())
		require.False(t, IsTextMatchEnabled(field))
		analyzer := &commonpb.KeyValuePair{Key: common.EnableAnalyzerKey}
		match := &commonpb.KeyValuePair{Key: common.EnableMatchKey}
		field.TypeParams = append(field.TypeParams, analyzer, match)
		for _, value := range []string{
			"true", "True", "TRUE", "1", "t", "T", "TrUe", "TrueXXXX", " true", "true ",
			"false", "False", "FALSE", "0", "f", "F", "",
		} {
			enabled, err := strconv.ParseBool(value)
			want := err == nil && enabled
			analyzer.Value, match.Value = value, value
			require.Equal(t, want, CreateFieldSchemaHelper(field).EnableAnalyzer(), "%s %q", dt, value)
			analyzer.Value = "true"
			require.Equal(t, want, IsTextMatchEnabled(field), "%s %q", dt, value)
		}
	}
}

func TestStructTextAnalysisRequiresAdmissionMarker(t *testing.T) {
	for _, name := range []string{"body", "reviews[body]"} {
		for _, marker := range []string{"", "false", "invalid", "true"} {
			t.Run(name+"/"+marker, func(t *testing.T) {
				field := &schemapb.FieldSchema{
					Name: name, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.EnableAnalyzerKey, Value: "true"},
						{Key: common.EnableMatchKey, Value: "true"},
						{Key: common.AnalyzerParamKey, Value: "invalid legacy analyzer"},
						{Key: "multi_analyzer_params", Value: "invalid legacy multi analyzer"},
					},
				}
				if marker != "" {
					field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.ArrayTextMatchKey, Value: marker})
				}
				h := CreateFieldSchemaHelper(field)
				require.Equal(t, marker == "true", h.EnableAnalyzer())
				require.Equal(t, marker == "true", IsTextMatchEnabled(field))
				_, multi := h.GetMultiAnalyzerParams()
				require.Equal(t, marker == "true", multi)
			})
		}
	}
	for _, tc := range []struct {
		name   string
		values []string
		want   bool
	}{
		{name: "last marker enables", values: []string{"false", "true"}, want: true},
		{name: "last marker disables", values: []string{"true", "false"}, want: false},
	} {
		t.Run("duplicate/"+tc.name, func(t *testing.T) {
			field := &schemapb.FieldSchema{
				Name: "reviews[body]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.EnableAnalyzerKey, Value: "true"},
					{Key: common.EnableMatchKey, Value: "true"},
				},
			}
			for _, value := range tc.values {
				field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.ArrayTextMatchKey, Value: value})
			}
			require.Equal(t, tc.want, IsTextMatchEnabled(field))
		})
	}
}

func TestValidateArrayElementType(t *testing.T) {
	for _, dataType := range []schemapb.DataType{
		schemapb.DataType_Bool,
		schemapb.DataType_Int8,
		schemapb.DataType_Int16,
		schemapb.DataType_Int32,
		schemapb.DataType_Int64,
		schemapb.DataType_Float,
		schemapb.DataType_Double,
		schemapb.DataType_VarChar,
	} {
		require.NoError(t, ValidateArrayElementType(dataType))
	}

	for _, dataType := range []schemapb.DataType{
		schemapb.DataType_String,
		schemapb.DataType_Text,
		schemapb.DataType_Timestamptz,
		schemapb.DataType_JSON,
		schemapb.DataType_FloatVector,
	} {
		require.Error(t, ValidateArrayElementType(dataType))
	}
}

func TestValidateFieldTypeSchema(t *testing.T) {
	leaf := func(dataType schemapb.DataType) *schemapb.TypeSchema {
		return &schemapb.TypeSchema{
			Kind: &schemapb.TypeSchema_LeafType{LeafType: dataType},
		}
	}
	array := func(element *schemapb.TypeSchema) *schemapb.TypeSchema {
		return &schemapb.TypeSchema{
			Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: element},
		}
	}

	t.Run("legacy scalar", func(t *testing.T) {
		err := ValidateFieldTypeSchema(&schemapb.FieldSchema{
			DataType: schemapb.DataType_Int64,
		})
		require.NoError(t, err)
	})

	t.Run("legacy array", func(t *testing.T) {
		err := ValidateFieldTypeSchema(&schemapb.FieldSchema{
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Int32,
		})
		require.NoError(t, err)
	})

	t.Run("legacy validation is delegated", func(t *testing.T) {
		require.NoError(t, ValidateFieldTypeSchema(&schemapb.FieldSchema{}))
	})

	t.Run("nested array", func(t *testing.T) {
		err := ValidateFieldTypeSchema(&schemapb.FieldSchema{
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Array,
			TypeSchema:  array(array(leaf(schemapb.DataType_Int32))),
		})
		require.NoError(t, err)
	})

	t.Run("scalar type schema is rejected", func(t *testing.T) {
		err := ValidateFieldTypeSchema(&schemapb.FieldSchema{
			Name:       "field",
			DataType:   schemapb.DataType_Int64,
			TypeSchema: leaf(schemapb.DataType_Int64),
		})
		require.ErrorContains(t, err, "only supported for nested array")
	})

	t.Run("single-level array type schema is rejected", func(t *testing.T) {
		err := ValidateFieldTypeSchema(&schemapb.FieldSchema{
			Name:        "field",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Int32,
			TypeSchema:  array(leaf(schemapb.DataType_Int32)),
		})
		require.ErrorContains(t, err, "only supported for nested array")
	})

	t.Run("nested array requires type schema", func(t *testing.T) {
		err := ValidateFieldTypeSchema(&schemapb.FieldSchema{
			Name:        "field",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Array,
		})
		require.ErrorContains(t, err, "element type Array is not supported")
		require.ErrorContains(t, err, "must specify type_schema")
	})

	t.Run("nested array requires array compatibility fields", func(t *testing.T) {
		err := ValidateFieldTypeSchema(&schemapb.FieldSchema{
			Name:       "field",
			TypeSchema: array(array(leaf(schemapb.DataType_Int32))),
		})
		require.ErrorContains(t, err, "must specify data_type Array and element_type Array")
	})

	t.Run("array leaf must use array element", func(t *testing.T) {
		err := ValidateFieldTypeSchema(&schemapb.FieldSchema{
			Name:       "field",
			TypeSchema: array(array(leaf(schemapb.DataType_Array))),
		})
		require.ErrorContains(t, err, "must use array_element")
	})

	t.Run("deeply nested kind is required", func(t *testing.T) {
		err := ValidateFieldTypeSchema(&schemapb.FieldSchema{
			Name:       "field",
			TypeSchema: array(array(&schemapb.TypeSchema{})),
		})
		require.ErrorContains(t, err, "kind should be specified")
	})

	t.Run("missing kind", func(t *testing.T) {
		err := ValidateFieldTypeSchema(&schemapb.FieldSchema{
			Name:       "field",
			TypeSchema: &schemapb.TypeSchema{},
		})
		require.ErrorContains(t, err, "kind should be specified")
	})

	t.Run("missing array element", func(t *testing.T) {
		err := ValidateFieldTypeSchema(&schemapb.FieldSchema{
			Name: "field",
			TypeSchema: &schemapb.TypeSchema{
				Kind: &schemapb.TypeSchema_ArrayElement{},
			},
		})
		require.ErrorContains(t, err, "array_element should be specified")
	})

	t.Run("invalid leaf type", func(t *testing.T) {
		err := ValidateFieldTypeSchema(&schemapb.FieldSchema{
			Name:       "field",
			TypeSchema: array(array(leaf(schemapb.DataType(999)))),
		})
		require.ErrorContains(t, err, "leaf_type 999 is not valid")
	})

	t.Run("unsupported array leaf type", func(t *testing.T) {
		err := ValidateFieldTypeSchema(&schemapb.FieldSchema{
			Name:        "field",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Array,
			TypeSchema:  array(array(leaf(schemapb.DataType_FloatVector))),
		})
		require.ErrorContains(t, err, "element type FloatVector is not supported")
	})

	t.Run("duplicate type schema params are rejected at every level", func(t *testing.T) {
		for _, duplicateAt := range []func(*schemapb.TypeSchema){
			func(typeSchema *schemapb.TypeSchema) {
				typeSchema.TypeParams = []*commonpb.KeyValuePair{
					{Key: "max_capacity", Value: "10"},
					{Key: "max_capacity", Value: "20"},
				}
			},
			func(typeSchema *schemapb.TypeSchema) {
				typeSchema.GetArrayElement().TypeParams = []*commonpb.KeyValuePair{
					{Key: "max_capacity", Value: "10"},
					{Key: "max_capacity", Value: "20"},
				}
			},
		} {
			root := array(array(leaf(schemapb.DataType_Int32)))
			duplicateAt(root)
			err := ValidateFieldTypeSchema(&schemapb.FieldSchema{
				Name:        "field",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_Array,
				TypeSchema:  root,
			})
			require.ErrorContains(t, err, "duplicated type_schema param key")
		}
	})
}

func TestIsNestedArrayTypeSchema(t *testing.T) {
	leaf := func(dataType schemapb.DataType) *schemapb.TypeSchema {
		return &schemapb.TypeSchema{
			Kind: &schemapb.TypeSchema_LeafType{LeafType: dataType},
		}
	}
	array := func(element *schemapb.TypeSchema) *schemapb.TypeSchema {
		return &schemapb.TypeSchema{
			Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: element},
		}
	}

	require.False(t, IsNestedArrayTypeSchema(nil))
	require.False(t, IsNestedArrayTypeSchema(leaf(schemapb.DataType_Int64)))
	require.False(t, IsNestedArrayTypeSchema(array(leaf(schemapb.DataType_Int64))))
	require.True(t, IsNestedArrayTypeSchema(array(array(leaf(schemapb.DataType_Int64)))))
	require.True(t, IsNestedArrayTypeSchema(array(array(array(leaf(schemapb.DataType_Int64))))))
}

func TestNativeListArrayFieldAndNestedLeaf(t *testing.T) {
	nested := &schemapb.TypeSchema{Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
		Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
			Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int16}, Nullable: true,
		}},
	}}}
	tests := []struct {
		name  string
		field *schemapb.FieldSchema
		want  bool
	}{
		{"scalar", &schemapb.FieldSchema{DataType: schemapb.DataType_Int64}, false},
		{"legacy scalar array", &schemapb.FieldSchema{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}, false},
		{"nullable scalar array", &schemapb.FieldSchema{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ElementNullable: true}, true},
		{"nested scalar array", &schemapb.FieldSchema{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array, TypeSchema: nested}, true},
		{"legacy vector array", &schemapb.FieldSchema{DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector}, false},
		{"nullable vector array", &schemapb.FieldSchema{DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, ElementNullable: true}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, IsNativeListArrayField(tt.field))
		})
	}
}

func TestGetArrayLeaf(t *testing.T) {
	leaf := func(dt schemapb.DataType, nullable bool) *schemapb.TypeSchema {
		return &schemapb.TypeSchema{Kind: &schemapb.TypeSchema_LeafType{LeafType: dt}, Nullable: nullable}
	}
	array := func(element *schemapb.TypeSchema) *schemapb.TypeSchema {
		return &schemapb.TypeSchema{Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: element}}
	}

	t.Run("type chains", func(t *testing.T) {
		tests := []struct {
			name         string
			typeSchema   *schemapb.TypeSchema
			wantLeaf     schemapb.DataType
			wantNullable bool
			wantDepth    int
		}{
			{"one level", array(leaf(schemapb.DataType_VarChar, true)), schemapb.DataType_VarChar, true, 1},
			{"two levels", array(array(leaf(schemapb.DataType_Int16, true))), schemapb.DataType_Int16, true, 2},
			{"two levels non-nullable leaf", array(array(leaf(schemapb.DataType_Int64, false))), schemapb.DataType_Int64, false, 2},
			{"three levels", array(array(array(leaf(schemapb.DataType_Double, false)))), schemapb.DataType_Double, false, 3},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				gotLeaf, gotNullable, gotDepth, err := GetArrayLeaf(tt.typeSchema)
				require.NoError(t, err)
				require.Equal(t, tt.wantLeaf, gotLeaf)
				require.Equal(t, tt.wantNullable, gotNullable)
				require.Equal(t, tt.wantDepth, gotDepth)
			})
		}
	})

	t.Run("not an Array chain", func(t *testing.T) {
		for name, typeSchema := range map[string]*schemapb.TypeSchema{
			"nil":                nil,
			"leaf at root":       leaf(schemapb.DataType_Int64, false),
			"kind unset":         {},
			"nil array element":  {Kind: &schemapb.TypeSchema_ArrayElement{}},
			"element kind unset": array(&schemapb.TypeSchema{}),
		} {
			t.Run(name, func(t *testing.T) {
				_, _, _, err := GetArrayLeaf(typeSchema)
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
			})
		}
	})

	t.Run("fields", func(t *testing.T) {
		nested := array(array(leaf(schemapb.DataType_Int16, true)))
		tests := []struct {
			name         string
			field        *schemapb.FieldSchema
			wantLeaf     schemapb.DataType
			wantNullable bool
			wantDepth    int
		}{
			{"legacy scalar array", &schemapb.FieldSchema{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}, schemapb.DataType_Int64, false, 1},
			{"element-nullable scalar array", &schemapb.FieldSchema{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar, ElementNullable: true}, schemapb.DataType_VarChar, true, 1},
			{"nested scalar array", &schemapb.FieldSchema{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array, TypeSchema: nested}, schemapb.DataType_Int16, true, 2},
			{"legacy vector array", &schemapb.FieldSchema{DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector}, schemapb.DataType_FloatVector, false, 1},
			{"element-nullable vector array", &schemapb.FieldSchema{DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_Float16Vector, ElementNullable: true}, schemapb.DataType_Float16Vector, true, 1},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				gotLeaf, gotNullable, gotDepth, err := GetFieldArrayLeaf(tt.field)
				require.NoError(t, err)
				require.Equal(t, tt.wantLeaf, gotLeaf)
				require.Equal(t, tt.wantNullable, gotNullable)
				require.Equal(t, tt.wantDepth, gotDepth)
			})
		}

		for name, field := range map[string]*schemapb.FieldSchema{
			"scalar field":                 {Name: "f", DataType: schemapb.DataType_Int64},
			"nested array without schema":  {Name: "f", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array},
			"type_schema with a leaf root": {Name: "f", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array, TypeSchema: leaf(schemapb.DataType_Int64, false)},
		} {
			t.Run(name, func(t *testing.T) {
				_, _, _, err := GetFieldArrayLeaf(field)
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
			})
		}
	})
}
