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
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
)

// geometryDefaultForNative uses the same WKB encoding as a default supplied by the proxy on insert.
// Public and persisted schemas keep their WKT representation.
func geometryDefaultForNative(field *schemapb.FieldSchema) *schemapb.ValueField {
	if field.GetDataType() != schemapb.DataType_Geometry || field.GetDefaultValue() == nil {
		return nil
	}
	wkt := field.GetDefaultValue().GetStringData()
	wkb, err := common.ConvertWKTToWKB(wkt)
	if err != nil {
		// A historical schema may contain invalid WKT. Leave it in string_data so
		// native readers can report it if they need this default for a missing row.
		return &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: wkt}}
	}
	return &schemapb.ValueField{Data: &schemapb.ValueField_BytesData{BytesData: wkb}}
}

// MarshalCollectionSchemaForNative prepares schema defaults for native segment readers.
func MarshalCollectionSchemaForNative(schema *schemapb.CollectionSchema) ([]byte, error) {
	native := schema
	for i, field := range schema.GetFields() {
		if value := geometryDefaultForNative(field); value != nil {
			if native == schema {
				native = proto.CloneOf(schema)
			}
			native.Fields[i].DefaultValue = value
		}
	}
	return externalspec.MarshalCollectionSchema(native)
}

// MarshalBuildIndexInfoForNative prepares defaults for index builds over missing field data.
func MarshalBuildIndexInfoForNative(info *indexcgopb.BuildIndexInfo) ([]byte, error) {
	value := geometryDefaultForNative(info.GetFieldSchema())
	normalized, err := specutil.NormalizeExternalSpec(info.GetExternalSpec())
	if err != nil {
		return nil, err
	}
	if normalized != info.GetExternalSpec() || value != nil {
		info = proto.CloneOf(info)
		info.ExternalSpec = normalized
		if value != nil {
			info.FieldSchema.DefaultValue = value
		}
	}
	return proto.Marshal(info)
}
