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

package dql

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
)

func elementOffsetProjection(column, name string) *outputProjection {
	return &outputProjection{virtualItems: []*virtualItem{{
		id:       requestLocalOutputIDStart,
		column:   column,
		name:     name,
		dataType: virtualColumnDataType(column),
	}}}
}

func TestElementOffsetRequestKind(t *testing.T) {
	item := func(text string) planparserv2.SelectItem {
		parsed, err := planparserv2.ParseSelectItem(text)
		require.NoError(t, err)
		return parsed
	}
	require.NoError(t, checkVirtualColumnRequestKind(item("$element_offset"), true))
	require.NoError(t, checkVirtualColumnRequestKind(item("$element_offsets AS o"), false))
	require.ErrorContains(t, checkVirtualColumnRequestKind(item("$element_offset"), false), "use $element_offsets")
	require.ErrorContains(t, checkVirtualColumnRequestKind(item("$element_offsets"), true), "use $element_offset")
	require.True(t, virtualColumnImplemented(item("$element_offset"), true))
	require.True(t, virtualColumnImplemented(item("$element_offsets"), false))
}

func TestElementOffsetItemsStayAtProxy(t *testing.T) {
	for _, column := range []string{planparserv2.VirtualColumnElementOffset, planparserv2.VirtualColumnElementOffsets} {
		p := elementOffsetProjection(column, column)
		p.configureSearch(true, false)
		require.True(t, p.hasElementOffset())
		require.Empty(t, p.planItems(true), column)
		require.Empty(t, p.planItems(false), column)
		require.Empty(t, p.queryNodeItemIDs(true), column)
		require.Empty(t, p.queryNodeItemIDs(false), column)
		require.Empty(t, p.searchRowItemIDs(), column)
		require.Empty(t, p.requeryOutputFields(), column)
	}
	require.False(t, (*outputProjection)(nil).hasElementOffset())
	require.False(t, elementOffsetProjection(planparserv2.VirtualColumnSegOffset, "x").hasElementOffset())
}

func TestAppendSearchElementOffsets(t *testing.T) {
	result := func(offsets []int64, ids ...int64) *schemapb.SearchResultData {
		data := &schemapb.SearchResultData{
			Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
		}
		if offsets != nil {
			data.ElementIndices = &schemapb.LongArray{Data: offsets}
		}
		return data
	}
	p := elementOffsetProjection(planparserv2.VirtualColumnElementOffset, "chunk_no")

	data := result([]int64{2, 0, 5}, 37, 37, 4)
	require.NoError(t, p.appendSearchElementOffsets(data))
	require.Len(t, data.GetFieldsData(), 1)
	column := data.GetFieldsData()[0]
	require.Equal(t, "chunk_no", column.GetFieldName())
	require.Equal(t, schemapb.DataType_Int64, column.GetType())
	require.Equal(t, requestLocalOutputIDStart, column.GetFieldId())
	require.Equal(t, []int64{2, 0, 5}, column.GetScalars().GetLongData().GetData())
	// The column is a copy: the element indices stay until the caller clears them.
	require.Equal(t, []int64{2, 0, 5}, data.GetElementIndices().GetData())
	p.clearSearchElementIndices(data)
	require.Nil(t, data.GetElementIndices())
	require.Equal(t, []int64{2, 0, 5}, column.GetScalars().GetLongData().GetData())

	// A result without hits gets an empty column.
	empty := result(nil)
	require.NoError(t, p.appendSearchElementOffsets(empty))
	require.Len(t, empty.GetFieldsData(), 1)
	require.Empty(t, empty.GetFieldsData()[0].GetScalars().GetLongData().GetData())

	// Hits without an element index for each of them fail the request.
	require.ErrorContains(t, p.appendSearchElementOffsets(result(nil, 1, 2)), "0 element indices for 2 hits")
	require.ErrorContains(t, p.appendSearchElementOffsets(result([]int64{1}, 1, 2)), "1 element indices for 2 hits")

	// A request that does not name the column keeps the element indices.
	other := elementOffsetProjection(planparserv2.VirtualColumnSegOffset, "$seg_offset")
	data = result([]int64{1}, 9)
	require.NoError(t, other.appendSearchElementOffsets(data))
	other.clearSearchElementIndices(data)
	require.Empty(t, data.GetFieldsData())
	require.Equal(t, []int64{1}, data.GetElementIndices().GetData())
}

func TestMoveQueryElementOffsets(t *testing.T) {
	indices := func(lists ...[]int64) []*milvuspb.ElementIndices {
		out := make([]*milvuspb.ElementIndices, len(lists))
		for i, list := range lists {
			out[i] = &milvuspb.ElementIndices{Indices: &schemapb.LongArray{Data: list}}
		}
		return out
	}
	titles := func(values ...string) *schemapb.FieldData {
		return &schemapb.FieldData{Type: schemapb.DataType_VarChar, FieldName: "title", Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: values}}},
		}}
	}
	p := elementOffsetProjection(planparserv2.VirtualColumnElementOffsets, "$element_offsets")

	result := &milvuspb.QueryResults{FieldsData: []*schemapb.FieldData{titles("a", "b")}, ElementIndices: indices([]int64{2, 5}, []int64{0})}
	require.NoError(t, p.moveQueryElementOffsets(result))
	require.Nil(t, result.GetElementIndices())
	require.Len(t, result.GetFieldsData(), 2)
	column := result.GetFieldsData()[1]
	require.Equal(t, "$element_offsets", column.GetFieldName())
	require.Equal(t, schemapb.DataType_Array, column.GetType())
	array := column.GetScalars().GetArrayData()
	require.Equal(t, schemapb.DataType_Int64, array.GetElementType())
	require.Len(t, array.GetData(), 2)
	require.Equal(t, []int64{2, 5}, array.GetData()[0].GetLongData().GetData())
	require.Equal(t, []int64{0}, array.GetData()[1].GetLongData().GetData())

	// No rows: an empty array column.
	empty := &milvuspb.QueryResults{FieldsData: []*schemapb.FieldData{titles()}}
	require.NoError(t, p.moveQueryElementOffsets(empty))
	require.Len(t, empty.GetFieldsData(), 2)
	require.Empty(t, empty.GetFieldsData()[1].GetScalars().GetArrayData().GetData())

	// Rows without a list of element indices for each of them fail the request.
	broken := &milvuspb.QueryResults{FieldsData: []*schemapb.FieldData{titles("a", "b")}, ElementIndices: indices([]int64{1})}
	require.ErrorContains(t, p.moveQueryElementOffsets(broken), "1 element index lists for 2 rows")

	// A request that does not name the column keeps the element indices.
	other := elementOffsetProjection(planparserv2.VirtualColumnSegOffset, "$seg_offset")
	kept := &milvuspb.QueryResults{FieldsData: []*schemapb.FieldData{titles("a")}, ElementIndices: indices([]int64{1})}
	require.NoError(t, other.moveQueryElementOffsets(kept))
	require.Len(t, kept.GetFieldsData(), 1)
	require.Len(t, kept.GetElementIndices(), 1)
}
