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
