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
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
)

func TestGeometryDefaultsForNative(t *testing.T) {
	geometry := func(wkt string) *schemapb.FieldSchema {
		return &schemapb.FieldSchema{
			Name: "geo", DataType: schemapb.DataType_Geometry, Nullable: true,
			DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: wkt}},
		}
	}
	text := &schemapb.FieldSchema{
		Name: "label", DataType: schemapb.DataType_VarChar,
		DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: "label"}},
	}
	empty := geometry("MULTIPOINT Z EMPTY")
	point := geometry("POINT ZM (1 2 3 4)")
	point.Name = "point"
	nullable := &schemapb.FieldSchema{Name: "optional", DataType: schemapb.DataType_Geometry, Nullable: true}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{text, empty, point, nullable}}
	original := proto.CloneOf(schema)
	encoded, err := MarshalCollectionSchemaForNative(schema)
	require.NoError(t, err)
	var native schemapb.CollectionSchema
	require.NoError(t, proto.Unmarshal(encoded, &native))
	require.True(t, proto.Equal(text, native.Fields[0]))
	require.True(t, proto.Equal(nullable, native.Fields[3]))
	// ISO WKB retains the Z layout even when there are no coordinates.
	require.Equal(t, "01ec03000000000000", hex.EncodeToString(native.Fields[1].GetDefaultValue().GetBytesData()))

	for i, field := range schema.Fields {
		info := &indexcgopb.BuildIndexInfo{FieldSchema: field, CollectionID: 42}
		originalInfo := proto.CloneOf(info)
		encoded, err := MarshalBuildIndexInfoForNative(info)
		require.NoError(t, err)
		var build indexcgopb.BuildIndexInfo
		require.NoError(t, proto.Unmarshal(encoded, &build))
		require.Equal(t, info.CollectionID, build.CollectionID)
		require.True(t, proto.Equal(native.Fields[i], build.FieldSchema))
		require.True(t, proto.Equal(originalInfo, info))
		if field == empty || field == point {
			wkt := field.GetDefaultValue().GetStringData()
			insertWKB, err := common.ConvertWKTToWKB(wkt)
			require.NoError(t, err)
			backfillWKB := native.Fields[i].GetDefaultValue().GetBytesData()
			require.Equal(t, insertWKB, backfillWKB)
			result, err := common.ConvertWKBToWKT(backfillWKB)
			require.NoError(t, err)
			require.Equal(t, wkt, result)
		}
	}
	require.True(t, proto.Equal(original, schema))

	// Old RootCoord versions could persist a malformed second GEOMETRY default.
	invalid := geometry("invalid WKT")
	schema.Fields = append(schema.Fields, invalid)
	encoded, err = MarshalCollectionSchemaForNative(schema)
	require.NoError(t, err)
	require.NoError(t, proto.Unmarshal(encoded, &native))
	require.True(t, proto.Equal(invalid, native.Fields[len(native.Fields)-1]))

	encoded, err = MarshalBuildIndexInfoForNative(&indexcgopb.BuildIndexInfo{FieldSchema: invalid})
	require.NoError(t, err)
	var build indexcgopb.BuildIndexInfo
	require.NoError(t, proto.Unmarshal(encoded, &build))
	require.True(t, proto.Equal(invalid, build.FieldSchema))
}

func TestNativeAnalyzerBindingIsLocalToTheNativeSchema(t *testing.T) {
	field := &schemapb.FieldSchema{
		Name: "txt", DataType: schemapb.DataType_VarChar,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: analyzerExtraInfoKey, Value: "untrusted"},
			{Key: common.EnableMatchKey, Value: "true"},
			{Key: analyzerExtraInfoKey, Value: "shadow"},
		},
	}
	plain := &schemapb.FieldSchema{Name: "tag", DataType: schemapb.DataType_VarChar}
	schema := &schemapb.CollectionSchema{
		Fields:            []*schemapb.FieldSchema{field, plain},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{Fields: []*schemapb.FieldSchema{proto.CloneOf(field)}}},
	}
	original := proto.CloneOf(schema)
	require.Error(t, RejectInternalFieldTypeParams(field))
	require.Error(t, RejectInternalFieldTypeParamKeys(field.Name, analyzerExtraInfoKey))
	require.ErrorContains(t, RejectStructSubFieldOriginParams(field), analyzerExtraInfoKey)
	require.Equal(t, field.TypeParams[1:2], StripInternalStructSubFieldParams(field.TypeParams))
	nested := &schemapb.FieldSchema{Name: "s[tags]", TypeSchema: &schemapb.TypeSchema{
		Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{TypeParams: field.TypeParams}},
	}}
	require.ErrorContains(t, RejectStructSubFieldOriginParams(nested), analyzerExtraInfoKey)
	for _, extra := range []string{"", `{"resource_map":{"ja_core":42}}`} {
		encoded, err := MarshalCollectionSchemaWithAnalyzers(schema, extra)
		require.NoError(t, err)
		var result schemapb.CollectionSchema
		require.NoError(t, proto.Unmarshal(encoded, &result))
		require.True(t, proto.Equal(schema, original))
		require.True(t, proto.Equal(plain, result.Fields[1]))
		for _, f := range []*schemapb.FieldSchema{result.Fields[0], result.StructArrayFields[0].Fields[0]} {
			expected := []*commonpb.KeyValuePair{field.TypeParams[1]}
			if extra != "" {
				expected = append(expected, &commonpb.KeyValuePair{Key: analyzerExtraInfoKey, Value: extra})
			}
			require.Len(t, f.TypeParams, len(expected))
			for i, param := range expected {
				require.True(t, proto.Equal(param, f.TypeParams[i]))
			}
		}
	}
}
