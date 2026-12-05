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

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestValidateStructSubFieldsTextMatch(t *testing.T) {
	newStruct := func(field *schemapb.FieldSchema) []*schemapb.StructArrayFieldSchema {
		return []*schemapb.StructArrayFieldSchema{{Name: "s", Fields: []*schemapb.FieldSchema{field}}}
	}
	varcharArray := func(params ...*commonpb.KeyValuePair) *schemapb.FieldSchema {
		return &schemapb.FieldSchema{
			Name: "s[tag]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
			TypeParams: append([]*commonpb.KeyValuePair{
				{Key: common.MaxCapacityKey, Value: "4"},
				{Key: common.MaxLengthKey, Value: "16"},
			}, params...),
		}
	}

	match := &commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"}
	analyzer := &commonpb.KeyValuePair{Key: common.EnableAnalyzerKey, Value: "true"}
	tags := varcharArray(match, analyzer)
	tags.Name = "tags"
	require.NoError(t, ValidateVarCharArrayTextMatch(tags))
	require.False(t, typeutil.IsTextMatchEnabled(tags), "top-level VarChar array requires DDL admission marker")
	require.NoError(t, ValidateStructSubFieldTextMatchMarker(tags))
	MarkStructSubFieldTextMatch(tags)
	require.True(t, typeutil.IsTextMatchEnabled(tags))
	tagsNoAnalyzer := varcharArray(match)
	tagsNoAnalyzer.Name = "tags"
	require.ErrorContains(t, ValidateVarCharArrayTextMatch(tagsNoAnalyzer), "requires enable_analyzer")
	require.False(t, typeutil.IsTextMatchEnabled(tagsNoAnalyzer)) // Old schemas may contain only enable_match.
	enabled := varcharArray(match, analyzer)
	require.NoError(t, ValidateStructSubFieldsTextMatch(newStruct(enabled)))
	require.False(t, typeutil.IsTextMatchEnabled(enabled), "legacy flags are inactive without DDL admission")
	MarkStructSubFieldTextMatch(enabled)
	MarkStructSubFieldTextMatch(enabled)
	require.True(t, typeutil.IsTextMatchEnabled(enabled))
	MarkAddedStructSubField(enabled)
	require.True(t, typeutil.IsTextMatchEnabled(enabled), "added children also need per-segment text statistics")

	plain := varcharArray()
	MarkStructSubFieldTextMatch(plain)
	require.Empty(t, plain.GetTypeParams()[2:], "plain VarChar struct children without enable_analyzer are not marked")

	disabledAnalyzer := varcharArray(&commonpb.KeyValuePair{Key: common.EnableAnalyzerKey, Value: "false"})
	MarkStructSubFieldTextMatch(disabledAnalyzer)
	require.Len(t, disabledAnalyzer.GetTypeParams(), 3, "enable_analyzer=false children are not marked")

	analyzerOnly := varcharArray(analyzer)
	require.NoError(t, ValidateStructSubFieldsTextMatch(newStruct(analyzerOnly)))
	MarkStructSubFieldTextMatch(analyzerOnly)
	require.Len(t, analyzerOnly.GetTypeParams(), 4, "enable_analyzer=true child receives admission marker")

	err := ValidateStructSubFieldsTextMatch(newStruct(varcharArray(match)))
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "requires enable_analyzer")

	nested := &schemapb.FieldSchema{
		Name: "s[tags]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array,
		TypeSchema: &schemapb.TypeSchema{
			TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "4"}},
			Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "8"}},
				Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.MaxLengthKey, Value: "16"},
						{Key: common.EnableAnalyzerKey, Value: "true"},
					},
					Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_VarChar},
				}},
			}},
		},
	}
	require.ErrorContains(t, ValidateStructSubFieldsTextMatch(newStruct(nested)), "enable_analyzer is not supported on struct sub-field s[tags]")
}

func TestStructTextMatchMarkerBoundary(t *testing.T) {
	for _, dataType := range []schemapb.DataType{schemapb.DataType_VarChar, schemapb.DataType_Int64} {
		for _, value := range []string{"true", "false", "invalid"} {
			markerOnly := []*commonpb.KeyValuePair{{Key: common.ArrayTextMatchKey, Value: value}}
			field := &schemapb.FieldSchema{
				Name: "body", DataType: schemapb.DataType_Array, ElementType: dataType,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.EnableAnalyzerKey, Value: "true"},
					{Key: common.ArrayTextMatchKey, Value: value},
				},
			}
			require.ErrorIs(t, RejectInternalFieldTypeParams(field), merr.ErrParameterInvalid)
			require.NoError(t, RejectStructSubFieldOriginParams(field))
			require.ErrorIs(t, RejectInternalFieldTypeParamKeys(field.GetName(), common.ArrayTextMatchKey), merr.ErrParameterInvalid)
			require.Equal(t, field.GetTypeParams(), StripInternalStructSubFieldParams(field.GetTypeParams()),
				"DescribeCollection stripping must keep ArrayTextMatchKey")
			require.Empty(t, StripStructSubFieldComparisonParams(markerOnly))
			parents := []*schemapb.StructArrayFieldSchema{{Name: "reviews", Fields: []*schemapb.FieldSchema{field}}}
			err := ValidateStructSubFieldsTextMatchMarker(parents)
			if dataType == schemapb.DataType_VarChar && value == "true" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
			}
		}
	}
	for _, tc := range []struct {
		name   string
		params []*commonpb.KeyValuePair
	}{
		{
			name: "missing enable_analyzer",
			params: []*commonpb.KeyValuePair{
				{Key: common.ArrayTextMatchKey, Value: "true"},
			},
		},
		{
			name: "enable_analyzer=false",
			params: []*commonpb.KeyValuePair{
				{Key: common.EnableAnalyzerKey, Value: "false"},
				{Key: common.ArrayTextMatchKey, Value: "true"},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			field := &schemapb.FieldSchema{
				Name: "body", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
				TypeParams: tc.params,
			}
			err := ValidateStructSubFieldTextMatchMarker(field)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, "requires enable_analyzer=true")
		})
	}
	markedBadMatch := &schemapb.FieldSchema{
		Name: "body", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.ArrayTextMatchKey, Value: "true"},
			{Key: common.EnableMatchKey, Value: "true"},
		},
	}
	require.ErrorContains(t, ValidateStructSubFieldTextMatchMarker(markedBadMatch), "requires enable_analyzer")
	legacy := &schemapb.FieldSchema{
		Name: "body", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.EnableMatchKey, Value: "invalid"}, {Key: common.EnableAnalyzerKey, Value: "invalid"}, {Key: common.AnalyzerParamKey, Value: "invalid"}},
	}
	require.NoError(t, ValidateStructSubFieldsTextMatchMarker([]*schemapb.StructArrayFieldSchema{{Fields: []*schemapb.FieldSchema{legacy}}}))
	require.False(t, typeutil.IsTextMatchEnabled(legacy))
	nested := &schemapb.FieldSchema{Name: "nested", TypeSchema: &schemapb.TypeSchema{TypeParams: []*commonpb.KeyValuePair{{Key: common.ArrayTextMatchKey, Value: "true"}}}}
	require.ErrorIs(t, RejectInternalFieldTypeParams(nested), merr.ErrParameterInvalid)
	require.ErrorIs(t, ValidateStructSubFieldTextMatchMarker(nested), merr.ErrParameterInvalid)

	originField := &schemapb.FieldSchema{
		Name: "body", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.StructSubFieldAddedKey, Value: "true"}},
	}
	require.ErrorIs(t, RejectStructSubFieldOriginParams(originField), merr.ErrParameterInvalid)
	require.Empty(t, StripInternalStructSubFieldParams(originField.GetTypeParams()))
}
