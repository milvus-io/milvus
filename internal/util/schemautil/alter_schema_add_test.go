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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestParseAlterSchemaAddStructSubField(t *testing.T) {
	request := func(name string) *milvuspb.AlterCollectionSchemaRequest_AddRequest {
		return &milvuspb.AlterCollectionSchemaRequest_AddRequest{FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{{
			FieldSchema: &schemapb.FieldSchema{Name: name, DataType: schemapb.DataType_Array},
		}}}
	}

	plan, err := ParseAlterSchemaAddRequest(request("s[b]"))
	require.NoError(t, err)
	assert.Equal(t, AlterSchemaAddStructSubField, plan.Kind)
	assert.Equal(t, "s", plan.StructPath)
	assert.Equal(t, "s[b]", plan.Field.GetName())
	assert.Equal(t, "b", plan.SubFieldName())
	assert.NoError(t, ValidateAlterSchemaAddFunctionPlan(plan))
	assert.NoError(t, CheckNoFunctionCascade(nil, plan.Function))

	// A name without brackets is a top-level add.
	plan, err = ParseAlterSchemaAddRequest(request("b"))
	require.NoError(t, err)
	assert.Equal(t, AlterSchemaAddField, plan.Kind)
	assert.Empty(t, plan.StructPath)

	for _, name := range []string{"a[b][c]", "s[b][c][d]"} {
		_, err := ParseAlterSchemaAddRequest(request(name))
		assert.ErrorIs(t, err, merr.ErrParameterInvalid, name)
		assert.ErrorContains(t, err, "nested struct is not supported", name)
	}
	for _, name := range []string{"s[]", "[b]", "s[", "s]", "b]", "s[b", "s[b]]", "s[b]c", "s[[b]]", "s[b]["} {
		_, err := ParseAlterSchemaAddRequest(request(name))
		assert.ErrorIs(t, err, merr.ErrParameterInvalid, name)
		assert.ErrorContains(t, err, "invalid struct sub-field name", name)
	}

	withFunction := request("s[b]")
	withFunction.FuncSchema = []*schemapb.FunctionSchema{{Name: "f"}}
	_, err = ParseAlterSchemaAddRequest(withFunction)
	assert.ErrorContains(t, err, "adding a struct sub-field cannot be combined with a function")

	withIndex := request("s[b]")
	withIndex.FieldInfos[0].IndexName = "idx"
	_, err = ParseAlterSchemaAddRequest(withIndex)
	assert.ErrorContains(t, err, "binding an index while adding a struct sub-field is not supported yet")

	withParams := request("s[b]")
	withParams.FieldInfos[0].ExtraParams = []*commonpb.KeyValuePair{{Key: "index_type", Value: "AUTOINDEX"}}
	_, err = ParseAlterSchemaAddRequest(withParams)
	assert.ErrorContains(t, err, "binding an index while adding a struct sub-field is not supported yet")
}

func TestValidateAlterSchemaAddFunctionPlan_StandaloneAddRejected(t *testing.T) {
	plan := &AlterSchemaAddPlan{
		Kind:     AlterSchemaAddFunction,
		Function: &schemapb.FunctionSchema{Name: "f", Type: schemapb.FunctionType_TextEmbedding},
	}
	err := ValidateAlterSchemaAddFunctionPlan(plan)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "adding a function over existing fields is not supported")
}

// Empty index params on a vector output field are accepted at the plan level:
// the bound index is still always materialized, resolved via AutoIndex at prepare.
func TestValidateAlterSchemaAddFunctionPlan_EmptyIndexParamsAllowed(t *testing.T) {
	plan := &AlterSchemaAddPlan{
		Kind: AlterSchemaAddFunctionField,
		Field: &schemapb.FieldSchema{
			Name:     "sparse",
			DataType: schemapb.DataType_SparseFloatVector,
		},
		Function: &schemapb.FunctionSchema{
			Name:             "bm25_fn",
			Type:             schemapb.FunctionType_BM25,
			InputFieldNames:  []string{"text"},
			OutputFieldNames: []string{"sparse"},
		},
	}
	assert.NoError(t, ValidateAlterSchemaAddFunctionPlan(plan))
}

func TestCheckNoFunctionCascade(t *testing.T) {
	existing := []*schemapb.FunctionSchema{
		{Name: "bm25", OutputFieldNames: []string{"sparse"}},
	}

	t.Run("input is another function's output -> rejected", func(t *testing.T) {
		newFn := &schemapb.FunctionSchema{Name: "f2", InputFieldNames: []string{"sparse"}, OutputFieldNames: []string{"vec"}}
		err := CheckNoFunctionCascade(existing, newFn)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "cascade is not supported")
	})

	t.Run("input is a free field -> ok", func(t *testing.T) {
		newFn := &schemapb.FunctionSchema{Name: "f2", InputFieldNames: []string{"text"}, OutputFieldNames: []string{"vec"}}
		assert.NoError(t, CheckNoFunctionCascade(existing, newFn))
	})

	t.Run("nil function -> ok", func(t *testing.T) {
		assert.NoError(t, CheckNoFunctionCascade(existing, nil))
	})
}

func TestFillAddedStructSubFieldMaxCapacity(t *testing.T) {
	parent := &schemapb.StructArrayFieldSchema{Name: "s", Fields: []*schemapb.FieldSchema{{
		Name: "s[a]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
	}}}
	newField := func(params ...*commonpb.KeyValuePair) *schemapb.FieldSchema {
		return &schemapb.FieldSchema{Name: "b", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, TypeParams: params}
	}

	field := newField()
	require.NoError(t, FillAddedStructSubFieldMaxCapacity(parent, field))
	value, ok := common.GetStringValue(field.GetTypeParams(), common.MaxCapacityKey)
	require.True(t, ok)
	require.Equal(t, "16", value)

	field = newField(&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "016"})
	require.NoError(t, FillAddedStructSubFieldMaxCapacity(parent, field))
	require.Len(t, field.GetTypeParams(), 1)

	field = newField(&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "8"})
	require.ErrorContains(t, FillAddedStructSubFieldMaxCapacity(parent, field), "max_capacity of added sub-field b is 8, but struct field s uses 16")
}

func TestStructFieldAlterKeys(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields:            []*schemapb.FieldSchema{{Name: "pk"}},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{Name: "s", Fields: []*schemapb.FieldSchema{{Name: "s[a]"}}}},
	}
	assert.Equal(t, "struct field", StructAlterTarget(schema, "s"))
	assert.Equal(t, "struct sub-field", StructAlterTarget(schema, "s[a]"))
	assert.Equal(t, "", StructAlterTarget(schema, "pk"))
	assert.Equal(t, "", StructAlterTarget(schema, "missing"))

	require.NoError(t, ValidateStructFieldAlterKeys("struct field", "s", []string{common.MmapEnabledKey, common.FieldDescriptionKey, common.WarmupKey, common.EvictableKey}))
	require.ErrorContains(t, ValidateStructFieldAlterKeys("struct sub-field", "s[a]", []string{common.MaxLengthKey}),
		"max_length can not be altered on struct sub-field s[a]")
	require.ErrorContains(t, ValidateStructFieldAlterKeys("struct field", "s", []string{common.WarmupVectorIndexKey}),
		"warmup.vectorIndex can not be altered on struct field s")
}

func TestNormalizeExternalStructSubFieldMapping(t *testing.T) {
	parent := &schemapb.StructArrayFieldSchema{Name: "items", ExternalField: "source"}
	for _, input := range []string{"", "label", "source[label]"} {
		got, err := NormalizeExternalStructSubFieldMapping(parent, "label", input, true)
		require.NoError(t, err)
		require.Equal(t, "source[label]", got)
	}
	for _, input := range []string{"", "source[label]"} {
		got, err := NormalizeExternalStructSubFieldMapping(parent, "label", input, false)
		require.NoError(t, err)
		require.Equal(t, "source[label]", got)
	}
	_, err := NormalizeExternalStructSubFieldMapping(parent, "label", "label", false)
	require.ErrorContains(t, err, "must map to")
	for _, input := range []string{"renamed", "items[label]", "source[other]"} {
		_, err := NormalizeExternalStructSubFieldMapping(parent, "label", input, true)
		require.ErrorContains(t, err, "must map to")
	}
	parent.ExternalField = ""
	got, err := NormalizeExternalStructSubFieldMapping(parent, "label", "", true)
	require.NoError(t, err)
	require.Equal(t, "items[label]", got)
}
