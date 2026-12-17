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

package nodes

import (
	"context"
	"slices"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// SearchProjectNode strips intermediate columns and restores schema metadata.
// SearchWireFinalizeNode encodes iterator bounds before rounding the page.
func SearchProjectNode(id dag.NodeID, input dag.Ref[*frame.SearchFrame], spec frame.SearchProjectSpec) dag.Node[*frame.SearchFrame] {
	schemas := make(map[int64]*schemapb.FieldSchema)
	for _, field := range typeutil.GetAllFieldSchemas(spec.Schema) {
		schemas[field.GetFieldID()] = field
	}
	names := typeutil.NewSet(spec.TranslatedOutputFields...)
	return searchNode(id, frame.KindShape, input, func(ctx context.Context, f *frame.SearchFrame) (*frame.SearchFrame, error) {
		data := frame.CopySearchData(f.Results[0])
		fields := typeutil.CopyFieldDataMetadata(data.GetFieldsData())
		data.FieldsData = fields[:0]
		for _, field := range fields {
			if field == nil {
				continue
			}
			if def := schemas[field.FieldId]; def != nil {
				field.FieldName = def.GetName()
				field.Type = def.GetDataType()
				field.IsDynamic = def.GetIsDynamic()
			}
			if names.Contain(field.FieldName) {
				data.FieldsData = append(data.FieldsData, field)
			}
		}
		clear(fields[len(data.FieldsData):])
		data.AllSearchCount = f.AllSearchCount
		out := withResults(f, data)
		out.ResultSizeInsufficient = frame.InsufficientSearchHits(data.Topks, f.TopK-f.Offset)
		if spec.Output != nil {
			SetSearchOutputFields(ctx, data, spec.Schema, *spec.Output)
			out.CollectionName = spec.Output.CollectionName
		}
		return out, nil
	})
}

// SetSearchOutputFields restores user-visible names and explicit primary keys
// on owned field metadata. SearchWireFinalizeNode also uses it for aggregate output.
func SetSearchOutputFields(ctx context.Context, data *schemapb.SearchResultData, schema *schemapb.CollectionSchema, spec frame.SearchOutputSpec) {
	data.FieldsData, data.OutputFields = ReconstructStructFieldData(ctx, data.FieldsData, slices.Clone(spec.UserOutputFields), schema)
	pk := spec.PrimaryField
	data.PrimaryFieldName = pk.GetName()
	if !spec.IncludePrimaryKey {
		return
	}

	scalars := &schemapb.ScalarField{}
	if pk.GetDataType() == schemapb.DataType_Int64 {
		scalars.Data = &schemapb.ScalarField_LongData{LongData: data.GetIds().GetIntId()}
	} else {
		scalars.Data = &schemapb.ScalarField_StringData{StringData: data.GetIds().GetStrId()}
	}
	data.OutputFields = append(data.OutputFields, pk.GetName())
	data.FieldsData = append(data.FieldsData, &schemapb.FieldData{
		FieldName: pk.GetName(), FieldId: pk.GetFieldID(), Type: pk.GetDataType(),
		Field: &schemapb.FieldData_Scalars{Scalars: scalars},
	})
}

// ReconstructStructFieldData groups only the requested child columns. Query
// and Search pass owned field metadata, so restoring child names is safe.
func ReconstructStructFieldData(ctx context.Context, fields []*schemapb.FieldData, output []string, schema *schemapb.CollectionSchema) ([]*schemapb.FieldData, []string) {
	if len(schema.GetStructArrayFields()) == 0 || (len(output) == 1 && output[0] == "count(*)") {
		return fields, output
	}
	parents := make(map[int64]int64)
	for _, parent := range schema.GetStructArrayFields() {
		for _, child := range parent.GetFields() {
			parents[child.GetFieldID()] = parent.GetFieldID()
		}
	}
	grouped := make(map[int64][]*schemapb.FieldData)
	result := make([]*schemapb.FieldData, 0, len(fields))
	names := make([]string, 0, len(fields))
	for _, field := range fields {
		parent, ok := parents[field.GetFieldId()]
		if !ok {
			result = append(result, field)
			names = append(names, field.GetFieldName())
			continue
		}
		name, err := extractOriginalFieldName(field.GetFieldName())
		if err != nil {
			mlog.Error(ctx, "failed to extract original field name from struct field", mlog.String("fieldName", field.GetFieldName()), mlog.Err(err))
		} else {
			field.FieldName = name
		}
		grouped[parent] = append(grouped[parent], field)
	}

	for _, parent := range schema.GetStructArrayFields() {
		children := grouped[parent.GetFieldID()]
		if len(children) == 0 {
			continue
		}
		result = append(result, &schemapb.FieldData{
			FieldName: parent.GetName(), FieldId: parent.GetFieldID(), Type: schemapb.DataType_ArrayOfStruct,
			Field: &schemapb.FieldData_StructArrays{StructArrays: &schemapb.StructArrayField{Fields: children}},
		})
		names = append(names, parent.GetName())
	}
	return result, names
}

func extractOriginalFieldName(transformedName string) (string, error) {
	idx := strings.Index(transformedName, "[")
	if idx == -1 {
		return "", merr.WrapErrParameterInvalidMsg("not a transformed struct field name: %s", transformedName)
	}

	if !strings.HasSuffix(transformedName, "]") {
		return "", merr.WrapErrParameterInvalidMsg("invalid struct field format: %s, missing closing bracket", transformedName)
	}

	if idx == 0 {
		return "", merr.WrapErrParameterInvalidMsg("invalid struct field format: %s, missing struct name", transformedName)
	}

	fieldName := transformedName[idx+1 : len(transformedName)-1]
	if fieldName == "" {
		return "", merr.WrapErrParameterInvalidMsg("invalid struct field format: %s, empty field name", transformedName)
	}

	return fieldName, nil
}
