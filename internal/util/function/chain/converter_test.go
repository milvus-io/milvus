/*
 * # Licensed to the LF AI & Data foundation under one
 * # or more contributor license agreements. See the NOTICE file
 * # distributed with this work for additional information
 * # regarding copyright ownership. The ASF licenses this file
 * # to you under the Apache License, Version 2.0 (the
 * # "License"); you may not use this file except in compliance
 * # with the License. You may obtain a copy of the License at
 * #
 * #     http://www.apache.org/licenses/LICENSE-2.0
 * #
 * # Unless required by applicable law or agreed to in writing, software
 * # distributed under the License is distributed on an "AS IS" BASIS,
 * # WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * # See the License for the specific language governing permissions and
 * # limitations under the License.
 */

package chain

import (
	"context"
	"math"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/arrowconv"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// =============================================================================
// Converter Test Suite
// =============================================================================

type ConverterSuite struct {
	suite.Suite
	pool    *memory.CheckedAllocator
	rawPool *memory.GoAllocator
}

func (s *ConverterSuite) SetupTest() {
	s.rawPool = memory.NewGoAllocator()
	s.pool = memory.NewCheckedAllocator(s.rawPool)
}

func (s *ConverterSuite) TearDownTest() {
	s.pool.AssertSize(s.T(), 0)
}

// =============================================================================
// Type Mapping Tests
// =============================================================================

func (s *ConverterSuite) TestToArrowType() {
	testCases := []struct {
		milvusType schemapb.DataType
		arrowType  arrow.DataType
		expectErr  bool
	}{
		{schemapb.DataType_Bool, arrow.FixedWidthTypes.Boolean, false},
		{schemapb.DataType_Int8, arrow.PrimitiveTypes.Int8, false},
		{schemapb.DataType_Int16, arrow.PrimitiveTypes.Int16, false},
		{schemapb.DataType_Int32, arrow.PrimitiveTypes.Int32, false},
		{schemapb.DataType_Int64, arrow.PrimitiveTypes.Int64, false},
		{schemapb.DataType_Timestamptz, arrow.PrimitiveTypes.Int64, false},
		{schemapb.DataType_Float, arrow.PrimitiveTypes.Float32, false},
		{schemapb.DataType_Double, arrow.PrimitiveTypes.Float64, false},
		{schemapb.DataType_String, arrow.BinaryTypes.String, false},
		{schemapb.DataType_VarChar, arrow.BinaryTypes.String, false},
		{schemapb.DataType_Text, arrow.BinaryTypes.String, false},
		{schemapb.DataType_JSON, arrow.BinaryTypes.Binary, false},
		{schemapb.DataType_FloatVector, nil, true}, // Unsupported
	}

	for _, tc := range testCases {
		result, err := ToArrowType(tc.milvusType)
		if tc.expectErr {
			s.Error(err)
		} else {
			s.NoError(err)
			s.Equal(tc.arrowType.ID(), result.ID())
		}
	}
}

func (s *ConverterSuite) TestToMilvusType() {
	testCases := []struct {
		arrowType  arrow.DataType
		milvusType schemapb.DataType
		expectErr  bool
	}{
		{arrow.FixedWidthTypes.Boolean, schemapb.DataType_Bool, false},
		{arrow.PrimitiveTypes.Int8, schemapb.DataType_Int8, false},
		{arrow.PrimitiveTypes.Int16, schemapb.DataType_Int16, false},
		{arrow.PrimitiveTypes.Int32, schemapb.DataType_Int32, false},
		{arrow.PrimitiveTypes.Int64, schemapb.DataType_Int64, false},
		{arrow.PrimitiveTypes.Float32, schemapb.DataType_Float, false},
		{arrow.PrimitiveTypes.Float64, schemapb.DataType_Double, false},
		{arrow.BinaryTypes.String, schemapb.DataType_VarChar, false},
		{arrow.BinaryTypes.Binary, schemapb.DataType_None, true}, // Unsupported
	}

	for _, tc := range testCases {
		result, err := ToMilvusType(tc.arrowType)
		if tc.expectErr {
			s.Error(err)
		} else {
			s.NoError(err)
			s.Equal(tc.milvusType, result)
		}
	}
}

// =============================================================================
// Import Tests
// =============================================================================

func (s *ConverterSuite) TestFromSearchResultData_Basic() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 2,
		TopK:       3,
		Topks:      []int64{3, 2},
		Scores:     []float32{0.9, 0.8, 0.7, 0.6, 0.5},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: []int64{1, 2, 3, 4, 5},
				},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: "name",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{
								Data: []string{"a", "b", "c", "d", "e"},
							},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "age",
				FieldId:   101,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{
								Data: []int64{20, 30, 40, 50, 60},
							},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "name", "age"))
	s.Require().NoError(err)
	defer df.Release()

	s.Equal(2, df.NumChunks())
	s.Equal(int64(5), df.NumRows())
	s.Equal([]int64{3, 2}, df.ChunkSizes())

	s.True(df.HasColumn(types.IDFieldName))
	s.True(df.HasColumn(types.ScoreFieldName))
	s.True(df.HasColumn("name"))
	s.True(df.HasColumn("age"))

	idCol := df.Column(types.IDFieldName)
	s.NotNil(idCol)
	s.Equal(3, idCol.Chunk(0).Len())
	s.Equal(2, idCol.Chunk(1).Len())

	scoreCol := df.Column(types.ScoreFieldName)
	s.NotNil(scoreCol)
	s.Equal(3, scoreCol.Chunk(0).Len())
	s.Equal(2, scoreCol.Chunk(1).Len())
}

func (s *ConverterSuite) TestFromSearchResultData_NeededFieldsFilter() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type: schemapb.DataType_VarChar, FieldName: "name", FieldId: 100,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"a", "b", "c"}}},
				}},
			},
			{
				Type: schemapb.DataType_Int64, FieldName: "age", FieldId: 101,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{20, 30, 40}}},
				}},
			},
		},
	}

	// A nil plan skips all field columns.
	df, err := FromSearchResultData(resultData, s.pool, nil)
	s.Require().NoError(err)
	s.True(df.HasColumn(types.IDFieldName))
	s.True(df.HasColumn(types.ScoreFieldName))
	s.False(df.HasColumn("name"))
	s.False(df.HasColumn("age"))
	df.Release()

	// An empty plan skips all fields, leaving only $id and $score.
	df, err = FromSearchResultData(resultData, s.pool, nil)
	s.Require().NoError(err)
	s.True(df.HasColumn(types.IDFieldName))
	s.True(df.HasColumn(types.ScoreFieldName))
	s.False(df.HasColumn("name"))
	s.False(df.HasColumn("age"))
	df.Release()

	// A plan containing only "name" imports only that field.
	df, err = FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "name"))
	s.Require().NoError(err)
	s.True(df.HasColumn("name"))
	s.False(df.HasColumn("age"))
	df.Release()
}

func (s *ConverterSuite) TestElementIndicesRoundTrip() {
	resultData := &schemapb.SearchResultData{
		NumQueries:     2,
		TopK:           3,
		Topks:          []int64{3, 2},
		Scores:         []float32{0.9, 0.8, 0.7, 0.6, 0.5},
		Ids:            &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 1, 2, 3, 3}}}},
		ElementIndices: &schemapb.LongArray{Data: []int64{0, 2, 1, 3, 4}},
	}

	df, err := FromSearchResultData(resultData, s.pool, nil)
	s.Require().NoError(err)
	defer df.Release()

	s.True(df.HasColumn(types.ElementIndicesFieldName))
	elementColumn := df.Column(types.ElementIndicesFieldName)
	s.Equal(arrow.INT32, elementColumn.DataType().ID())
	s.Equal(3, elementColumn.Chunk(0).Len())
	s.Equal(2, elementColumn.Chunk(1).Len())

	exported, err := ToSearchResultData(df)
	s.Require().NoError(err)
	s.Equal(resultData.GetElementIndices().GetData(), exported.GetElementIndices().GetData())
	for _, field := range exported.GetFieldsData() {
		s.NotEqual(types.ElementIndicesFieldName, field.GetFieldName())
	}
}

func (s *ConverterSuite) TestElementIndicesValidation() {
	base := func(indices []int64) *schemapb.SearchResultData {
		return &schemapb.SearchResultData{
			NumQueries:     1,
			TopK:           2,
			Topks:          []int64{2},
			Scores:         []float32{0.9, 0.8},
			Ids:            &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
			ElementIndices: &schemapb.LongArray{Data: indices},
		}
	}

	_, err := FromSearchResultData(base([]int64{0}), s.pool, nil)
	s.ErrorContains(err, "element_indices length")

	_, err = FromSearchResultData(base([]int64{0, math.MaxInt32 + 1}), s.pool, nil)
	s.ErrorContains(err, "out of Int32 range")
}

func (s *ConverterSuite) TestExportElementIndicesValidation() {
	s.Run("missing column", func() {
		df := NewDataFrameBuilder().SetChunkSizes([]int64{0}).Build()
		defer df.Release()

		_, err := exportElementIndices(df)
		s.ErrorContains(err, "column $element_indices not found")
	})

	s.Run("wrong arrow type", func() {
		builder := NewDataFrameBuilder().SetChunkSizes([]int64{1})
		elementBuilder := array.NewInt64Builder(s.pool)
		elementBuilder.Append(0)
		s.Require().NoError(builder.AddColumnFromChunks(
			types.ElementIndicesFieldName,
			[]arrow.Array{elementBuilder.NewArray()},
		))
		elementBuilder.Release()
		df := builder.Build()
		defer df.Release()

		_, err := ToSearchResultData(df)
		s.ErrorContains(err, "exportElementIndices")
	})
}

func (s *ConverterSuite) TestFromSearchResultData_EmptyResult() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       0,
		Topks:      []int64{0},
		Ids:        &schemapb.IDs{},
	}

	df, err := FromSearchResultData(resultData, s.pool, nil)
	s.Require().NoError(err)
	defer df.Release()

	s.Equal(1, df.NumChunks())
	s.Equal(int64(0), df.NumRows())
	s.True(df.HasColumn(types.IDFieldName))
	s.Equal(arrow.INT64, df.Column(types.IDFieldName).DataType().ID())
}

func (s *ConverterSuite) TestFromSearchResultData_UnsetIDsWithRows() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       1,
		Topks:      []int64{1},
		Ids:        &schemapb.IDs{},
		Scores:     []float32{0.9},
	}

	df, err := FromSearchResultData(resultData, s.pool, nil)
	s.ErrorContains(err, "unsupported ID type")
	s.Nil(df)
}

func (s *ConverterSuite) TestFromSearchResultData_NilResult() {
	df, err := FromSearchResultData(nil, s.pool, nil)
	s.Error(err)
	s.Nil(df)
	s.Contains(err.Error(), "resultData is nil")
}

func (s *ConverterSuite) TestFromSearchResultData_NilAllocator() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       1,
		Topks:      []int64{1},
	}
	df, err := FromSearchResultData(resultData, nil, nil)
	s.Error(err)
	s.Nil(df)
	s.Contains(err.Error(), "alloc is nil")
}

func (s *ConverterSuite) TestFromSearchResultData_StringIDs() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       2,
		Topks:      []int64{2},
		Scores:     []float32{0.9, 0.8},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_StrId{
				StrId: &schemapb.StringArray{
					Data: []string{"id1", "id2"},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, nil)
	s.Require().NoError(err)
	defer df.Release()

	s.True(df.HasColumn(types.IDFieldName))
	idType, ok := df.FieldType(types.IDFieldName)
	s.True(ok)
	s.Equal(schemapb.DataType_VarChar, idType)
}

// =============================================================================
// Export Tests
// =============================================================================

func (s *ConverterSuite) TestToSearchResultData() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 2,
		TopK:       3,
		Topks:      []int64{3, 2},
		Scores:     []float32{0.9, 0.8, 0.7, 0.6, 0.5},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: []int64{1, 2, 3, 4, 5},
				},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: "name",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{
								Data: []string{"a", "b", "c", "d", "e"},
							},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "name"))
	s.Require().NoError(err)
	defer df.Release()

	exported, err := ToSearchResultData(df)
	s.Require().NoError(err)

	s.Equal(int64(2), exported.NumQueries)
	s.Equal(int64(3), exported.TopK)
	s.Equal([]int64{3, 2}, exported.Topks)
	s.Equal([]float32{0.9, 0.8, 0.7, 0.6, 0.5}, exported.Scores)
	s.Equal([]int64{1, 2, 3, 4, 5}, exported.Ids.GetIntId().GetData())
	s.Len(exported.FieldsData, 1)
	s.Equal("name", exported.FieldsData[0].FieldName)
	s.Equal([]string{"a", "b", "c", "d", "e"}, exported.FieldsData[0].GetScalars().GetStringData().GetData())
}

// =============================================================================
// GroupByFieldValue Tests
// =============================================================================

func (s *ConverterSuite) TestFromSearchResultData_GroupByFieldValue_Int64() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 2,
		TopK:       3,
		Topks:      []int64{3, 2},
		Scores:     []float32{0.9, 0.8, 0.7, 0.6, 0.5},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5}},
			},
		},
		GroupByFieldValue: &schemapb.FieldData{
			Type:      schemapb.DataType_Int64,
			FieldName: "category_id",
			FieldId:   200,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{Data: []int64{10, 10, 20, 10, 20}},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, nil)
	s.Require().NoError(err)
	defer df.Release()

	// GroupByFieldValue should be imported as a regular column
	s.True(df.HasColumn("category_id"))
	col := df.Column("category_id")
	s.Require().NotNil(col)
	s.Equal(3, col.Chunk(0).Len())
	s.Equal(2, col.Chunk(1).Len())
}

func (s *ConverterSuite) TestFromSearchResultData_GroupByFieldValue_VarChar() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		GroupByFieldValue: &schemapb.FieldData{
			Type:      schemapb.DataType_VarChar,
			FieldName: "category",
			FieldId:   200,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{Data: []string{"electronics", "clothing", "electronics"}},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, nil)
	s.Require().NoError(err)
	defer df.Release()

	s.True(df.HasColumn("category"))
	col := df.Column("category")
	chunk := col.Chunk(0).(*array.String)
	s.Equal("electronics", chunk.Value(0))
	s.Equal("clothing", chunk.Value(1))
	s.Equal("electronics", chunk.Value(2))
}

func (s *ConverterSuite) TestFromSearchResultData_PluralGroupByFieldValuesEmptyNamesUseFieldIDs() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       2,
		Topks:      []int64{2},
		Scores:     []float32{0.9, 0.8},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2}},
			},
		},
		GroupByFieldValues: []*schemapb.FieldData{
			{
				Type:    schemapb.DataType_VarChar,
				FieldId: 200,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"A", "B"}}},
				}},
			},
			{
				Type:    schemapb.DataType_VarChar,
				FieldId: 201,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"X", "Y"}}},
				}},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, nil)
	s.Require().NoError(err)
	defer df.Release()

	s.True(df.HasColumn("$group_by_200"))
	s.True(df.HasColumn("$group_by_201"))
}

func (s *ConverterSuite) TestGroupByFieldValue_RoundTrip() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 2,
		TopK:       3,
		Topks:      []int64{3, 2},
		Scores:     []float32{0.9, 0.8, 0.7, 0.6, 0.5},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: "name",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: []string{"a", "b", "c", "d", "e"}},
						},
					},
				},
			},
		},
		GroupByFieldValue: &schemapb.FieldData{
			Type:      schemapb.DataType_Int64,
			FieldName: "category_id",
			FieldId:   200,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{Data: []int64{10, 10, 20, 10, 20}},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "name"))
	s.Require().NoError(err)
	defer df.Release()

	// Export with GroupByField option
	exported, err := ToSearchResultDataWithOptions(df, &ExportOptions{
		GroupByField: "category_id",
	})
	s.Require().NoError(err)

	// Unified channel: chain writes the group-by column to the plural slot.
	// The task output stage downgrades to singular for legacy-wire requests.
	s.Require().Len(exported.GroupByFieldValues, 1)
	gbv := exported.GroupByFieldValues[0]
	s.Equal("category_id", gbv.FieldName)
	s.Equal(schemapb.DataType_Int64, gbv.Type)
	s.Equal([]int64{10, 10, 20, 10, 20}, gbv.GetScalars().GetLongData().GetData())

	// Verify GroupByField is NOT in FieldsData
	for _, fd := range exported.FieldsData {
		s.NotEqual("category_id", fd.FieldName)
	}

	// Verify regular fields are still in FieldsData
	s.Len(exported.FieldsData, 1)
	s.Equal("name", exported.FieldsData[0].FieldName)
}

func (s *ConverterSuite) TestGroupByFields_RoundTripMultipleFields() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		GroupByFieldValues: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "$group_by_200",
				FieldId:   200,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{10, 10, 20}},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: "$group_by_201",
				FieldId:   201,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: []string{"a", "b", "a"}},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, nil)
	s.Require().NoError(err)
	defer df.Release()

	exported, err := ToSearchResultDataWithOptions(df, &ExportOptions{
		GroupByFields: []string{"$group_by_200", "$group_by_201"},
	})
	s.Require().NoError(err)
	s.Require().Len(exported.GroupByFieldValues, 2)
	s.Equal(int64(200), exported.GroupByFieldValues[0].GetFieldId())
	s.Equal([]int64{10, 10, 20}, exported.GroupByFieldValues[0].GetScalars().GetLongData().GetData())
	s.Equal(int64(201), exported.GroupByFieldValues[1].GetFieldId())
	s.Equal([]string{"a", "b", "a"}, exported.GroupByFieldValues[1].GetScalars().GetStringData().GetData())
	s.Empty(exported.FieldsData)
}

func (s *ConverterSuite) TestGroupByFieldValue_RoundTrip_VarChar() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		GroupByFieldValue: &schemapb.FieldData{
			Type:      schemapb.DataType_VarChar,
			FieldName: "category",
			FieldId:   200,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{Data: []string{"electronics", "clothing", "food"}},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, nil)
	s.Require().NoError(err)
	defer df.Release()

	exported, err := ToSearchResultDataWithOptions(df, &ExportOptions{
		GroupByField: "category",
	})
	s.Require().NoError(err)

	s.Require().Len(exported.GroupByFieldValues, 1)
	s.Equal([]string{"electronics", "clothing", "food"},
		exported.GroupByFieldValues[0].GetScalars().GetStringData().GetData())
	s.Len(exported.FieldsData, 0)
}

func (s *ConverterSuite) TestGroupByFieldValue_ExportWithoutOption() {
	// When no ExportOptions are provided, GroupByFieldValue column
	// should be exported as a regular field in FieldsData
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       2,
		Topks:      []int64{2},
		Scores:     []float32{0.9, 0.8},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2}},
			},
		},
		GroupByFieldValue: &schemapb.FieldData{
			Type:      schemapb.DataType_Int64,
			FieldName: "category_id",
			FieldId:   200,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{Data: []int64{10, 20}},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, nil)
	s.Require().NoError(err)
	defer df.Release()

	// Export without options - GroupByField goes to FieldsData
	exported, err := ToSearchResultData(df)
	s.Require().NoError(err)

	s.Nil(exported.GroupByFieldValue)
	found := false
	for _, fd := range exported.FieldsData {
		if fd.FieldName == "category_id" {
			found = true
			s.Equal([]int64{10, 20}, fd.GetScalars().GetLongData().GetData())
		}
	}
	s.True(found, "category_id should be in FieldsData when no ExportOptions")
}

func (s *ConverterSuite) TestGroupByFieldValue_NilGroupByFieldValue() {
	// No GroupByFieldValue in input - should work normally
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       2,
		Topks:      []int64{2},
		Scores:     []float32{0.9, 0.8},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2}},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, nil)
	s.Require().NoError(err)
	defer df.Release()

	exported, err := ToSearchResultDataWithOptions(df, &ExportOptions{GroupByField: "nonexistent"})
	s.Require().NoError(err)
	s.Nil(exported.GroupByFieldValue)
}

func (s *ConverterSuite) TestImportExport_AllDataTypes() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Bool,
				FieldName: "bool_col",
				FieldId:   1,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_BoolData{
							BoolData: &schemapb.BoolArray{Data: []bool{true, false, true}},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_Int8,
				FieldName: "int8_col",
				FieldId:   2,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_IntData{
							IntData: &schemapb.IntArray{Data: []int32{1, 2, 3}},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_Int16,
				FieldName: "int16_col",
				FieldId:   3,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_IntData{
							IntData: &schemapb.IntArray{Data: []int32{100, 200, 300}},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_Int32,
				FieldName: "int32_col",
				FieldId:   4,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_IntData{
							IntData: &schemapb.IntArray{Data: []int32{1000, 2000, 3000}},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "int64_col",
				FieldId:   5,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{10000, 20000, 30000}},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_Float,
				FieldName: "float_col",
				FieldId:   6,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_FloatData{
							FloatData: &schemapb.FloatArray{Data: []float32{1.1, 2.2, 3.3}},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_Double,
				FieldName: "double_col",
				FieldId:   7,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_DoubleData{
							DoubleData: &schemapb.DoubleArray{Data: []float64{1.11, 2.22, 3.33}},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: "varchar_col",
				FieldId:   8,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: []string{"a", "b", "c"}},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(
		resultData, "bool_col", "int8_col", "int16_col", "int32_col", "int64_col", "float_col", "double_col", "varchar_col",
	))
	s.Require().NoError(err)
	defer df.Release()

	s.True(df.HasColumn("bool_col"))
	s.True(df.HasColumn("int8_col"))
	s.True(df.HasColumn("int16_col"))
	s.True(df.HasColumn("int32_col"))
	s.True(df.HasColumn("int64_col"))
	s.True(df.HasColumn("float_col"))
	s.True(df.HasColumn("double_col"))
	s.True(df.HasColumn("varchar_col"))

	exported, err := ToSearchResultData(df)
	s.Require().NoError(err)

	s.Require().Len(exported.FieldsData, len(resultData.FieldsData))
	byName := make(map[string]*schemapb.FieldData, len(exported.FieldsData))
	for _, field := range exported.FieldsData {
		s.NotContains(byName, field.FieldName)
		byName[field.FieldName] = field
	}
	for _, expected := range resultData.FieldsData {
		actual := byName[expected.FieldName]
		s.Require().NotNil(actual)
		s.Equal(expected.FieldId, actual.FieldId)
		s.Equal(expected.Type, actual.Type)
		s.True(proto.Equal(expected.GetScalars(), actual.GetScalars()), expected.FieldName)
	}
	s.Equal([]float32{0.9, 0.8, 0.7}, exported.Scores)
	s.Equal([]int64{1, 2, 3}, exported.Ids.GetIntId().GetData())
}

func (s *ConverterSuite) TestImportExport_StringIDs() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       2,
		Topks:      []int64{2},
		Scores:     []float32{0.9, 0.8},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_StrId{
				StrId: &schemapb.StringArray{Data: []string{"id1", "id2"}},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, nil)
	s.Require().NoError(err)
	defer df.Release()

	exported, err := ToSearchResultData(df)
	s.Require().NoError(err)

	s.Equal([]string{"id1", "id2"}, exported.Ids.GetStrId().GetData())
}

// =============================================================================
// Memory Leak Tests
// =============================================================================

func (s *ConverterSuite) TestMemoryLeak_ImportExport() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 2,
		TopK:       3,
		Topks:      []int64{3, 2},
		Scores:     []float32{0.9, 0.8, 0.7, 0.6, 0.5},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: []int64{1, 2, 3, 4, 5},
				},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: "name",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{
								Data: []string{"a", "b", "c", "d", "e"},
							},
						},
					},
				},
			},
		},
	}

	for range 10 {
		df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "name"))
		s.Require().NoError(err)

		_, err = ToSearchResultData(df)
		s.Require().NoError(err)

		df.Release()
	}
}

// =============================================================================
// Nullable Field Tests
// =============================================================================

func (s *ConverterSuite) TestFromSearchResultData_NullableField_Int64() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       5,
		Topks:      []int64{5},
		Scores:     []float32{0.9, 0.8, 0.7, 0.6, 0.5},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "nullable_col",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						ValidData: []bool{true, false, true, false, true},
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{10, 0, 30, 0, 50}},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "nullable_col"))
	s.Require().NoError(err)
	defer df.Release()

	s.True(df.FieldNullable("nullable_col"))
	s.False(df.FieldNullable(types.IDFieldName))
	s.False(df.FieldNullable(types.ScoreFieldName))

	col := df.Column("nullable_col")
	s.Require().NotNil(col)
	chunk := col.Chunk(0).(*array.Int64)

	s.True(chunk.IsValid(0))
	s.False(chunk.IsValid(1))
	s.True(chunk.IsValid(2))
	s.False(chunk.IsValid(3))
	s.True(chunk.IsValid(4))

	s.Equal(int64(10), chunk.Value(0))
	s.Equal(int64(30), chunk.Value(2))
	s.Equal(int64(50), chunk.Value(4))
}

func (s *ConverterSuite) TestFromSearchResultData_NullableField_String() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       4,
		Topks:      []int64{4},
		Scores:     []float32{0.9, 0.8, 0.7, 0.6},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: "nullable_str",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						ValidData: []bool{true, true, false, true},
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: []string{"a", "b", "", "d"}},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "nullable_str"))
	s.Require().NoError(err)
	defer df.Release()

	col := df.Column("nullable_str")
	chunk := col.Chunk(0).(*array.String)

	s.True(chunk.IsValid(0))
	s.True(chunk.IsValid(1))
	s.False(chunk.IsValid(2))
	s.True(chunk.IsValid(3))

	s.Equal("a", chunk.Value(0))
	s.Equal("b", chunk.Value(1))
	s.Equal("d", chunk.Value(3))
}

func (s *ConverterSuite) TestFromSearchResultData_NullableField_Int8() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int8,
				FieldName: "nullable_int8",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						ValidData: []bool{false, true, false},
						Data: &schemapb.ScalarField_IntData{
							IntData: &schemapb.IntArray{Data: []int32{0, 20, 0}},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "nullable_int8"))
	s.Require().NoError(err)
	defer df.Release()

	col := df.Column("nullable_int8")
	chunk := col.Chunk(0).(*array.Int8)

	s.False(chunk.IsValid(0))
	s.True(chunk.IsValid(1))
	s.False(chunk.IsValid(2))

	s.Equal(int8(20), chunk.Value(1))
}

func (s *ConverterSuite) TestFromSearchResultData_NullableField_Int16() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int16,
				FieldName: "nullable_int16",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						ValidData: []bool{true, false, true},
						Data: &schemapb.ScalarField_IntData{
							IntData: &schemapb.IntArray{Data: []int32{100, 0, 300}},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "nullable_int16"))
	s.Require().NoError(err)
	defer df.Release()

	col := df.Column("nullable_int16")
	chunk := col.Chunk(0).(*array.Int16)

	s.True(chunk.IsValid(0))
	s.False(chunk.IsValid(1))
	s.True(chunk.IsValid(2))

	s.Equal(int16(100), chunk.Value(0))
	s.Equal(int16(300), chunk.Value(2))
}

func (s *ConverterSuite) TestFromSearchResultData_NullableField_MultipleChunks() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 2,
		TopK:       3,
		Topks:      []int64{3, 2},
		Scores:     []float32{0.9, 0.8, 0.7, 0.6, 0.5},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3, 4, 5}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Float,
				FieldName: "nullable_float",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						ValidData: []bool{true, false, true, false, true},
						Data: &schemapb.ScalarField_FloatData{
							FloatData: &schemapb.FloatArray{Data: []float32{1.1, 0, 3.3, 0, 5.5}},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "nullable_float"))
	s.Require().NoError(err)
	defer df.Release()

	col := df.Column("nullable_float")

	chunk0 := col.Chunk(0).(*array.Float32)
	s.Equal(3, chunk0.Len())
	s.True(chunk0.IsValid(0))
	s.False(chunk0.IsValid(1))
	s.True(chunk0.IsValid(2))
	s.InDelta(float32(1.1), chunk0.Value(0), 0.01)
	s.InDelta(float32(3.3), chunk0.Value(2), 0.01)

	chunk1 := col.Chunk(1).(*array.Float32)
	s.Equal(2, chunk1.Len())
	s.False(chunk1.IsValid(0))
	s.True(chunk1.IsValid(1))
	s.InDelta(float32(5.5), chunk1.Value(1), 0.01)
}

func (s *ConverterSuite) TestFromSearchResultData_NullableField_AllTypes() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Bool,
				FieldName: "nullable_bool",
				FieldId:   1,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						ValidData: []bool{true, false, true},
						Data: &schemapb.ScalarField_BoolData{
							BoolData: &schemapb.BoolArray{Data: []bool{true, false, false}},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_Int32,
				FieldName: "nullable_int32",
				FieldId:   2,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						ValidData: []bool{false, true, true},
						Data: &schemapb.ScalarField_IntData{
							IntData: &schemapb.IntArray{Data: []int32{0, 200, 300}},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_Double,
				FieldName: "nullable_double",
				FieldId:   3,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						ValidData: []bool{true, true, false},
						Data: &schemapb.ScalarField_DoubleData{
							DoubleData: &schemapb.DoubleArray{Data: []float64{1.11, 2.22, 0}},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(
		resultData, "nullable_bool", "nullable_int32", "nullable_double",
	))
	s.Require().NoError(err)
	defer df.Release()

	s.True(df.FieldNullable("nullable_bool"))
	s.True(df.FieldNullable("nullable_int32"))
	s.True(df.FieldNullable("nullable_double"))

	boolCol := df.Column("nullable_bool").Chunk(0).(*array.Boolean)
	s.True(boolCol.IsValid(0))
	s.False(boolCol.IsValid(1))
	s.True(boolCol.IsValid(2))

	int32Col := df.Column("nullable_int32").Chunk(0).(*array.Int32)
	s.False(int32Col.IsValid(0))
	s.True(int32Col.IsValid(1))
	s.True(int32Col.IsValid(2))
	s.Equal(int32(200), int32Col.Value(1))
	s.Equal(int32(300), int32Col.Value(2))

	doubleCol := df.Column("nullable_double").Chunk(0).(*array.Float64)
	s.True(doubleCol.IsValid(0))
	s.True(doubleCol.IsValid(1))
	s.False(doubleCol.IsValid(2))
	s.InDelta(1.11, doubleCol.Value(0), 0.001)
	s.InDelta(2.22, doubleCol.Value(1), 0.001)
}

func (s *ConverterSuite) TestFromSearchResultData_NonNullableField() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "non_nullable_col",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{10, 20, 30}},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "non_nullable_col"))
	s.Require().NoError(err)
	defer df.Release()

	s.False(df.FieldNullable("non_nullable_col"))

	col := df.Column("non_nullable_col")
	chunk := col.Chunk(0).(*array.Int64)
	for i := 0; i < chunk.Len(); i++ {
		s.True(chunk.IsValid(i))
	}
}

func TestConverterSuite(t *testing.T) {
	suite.Run(t, new(ConverterSuite))
}

// =============================================================================
// Standalone Tests (non-suite based)
// =============================================================================

func TestFromSearchResultData_MemoryLeakOnError(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	resultData := &schemapb.SearchResultData{
		NumQueries: 2,
		TopK:       3,
		Topks:      []int64{3, 2},
		Scores:     []float32{0.9, 0.8, 0.7, 0.6, 0.5},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: []int64{1, 2, 3, 4, 5},
				},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: "name",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{
								Data: []string{"a", "b", "c", "d", "e"},
							},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_FloatVector, // Unsupported!
				FieldName: "vector",
				FieldId:   101,
				Field: &schemapb.FieldData_Vectors{
					Vectors: &schemapb.VectorField{
						Dim: 4,
						Data: &schemapb.VectorField_FloatVector{
							FloatVector: &schemapb.FloatArray{
								Data: make([]float32, 20),
							},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, pool, testDataFrameInputPlan(resultData, "name", "vector"))
	assert.Error(t, err)
	assert.Nil(t, df)
	assert.Contains(t, err.Error(), "unsupported")
}

func TestFromSearchResultData_MemoryLeakOnError_WithCheckedAllocator(t *testing.T) {
	rawPool := memory.NewGoAllocator()
	checkedPool := memory.NewCheckedAllocator(rawPool)

	resultData := &schemapb.SearchResultData{
		NumQueries: 2,
		TopK:       3,
		Topks:      []int64{3, 2},
		Scores:     []float32{0.9, 0.8, 0.7, 0.6, 0.5},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: []int64{1, 2, 3, 4, 5},
				},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "col1",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{
								Data: []int64{10, 20, 30, 40, 50},
							},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_JSON,
				FieldName: "json_col",
				FieldId:   101,
				Field:     nil,
			},
		},
	}

	df, err := FromSearchResultData(resultData, checkedPool, testDataFrameInputPlan(resultData, "col1", "json_col"))
	assert.Error(t, err)
	assert.Nil(t, df)

	runtime.GC()
	checkedPool.AssertSize(t, 0)
}

func TestFromSearchResultData_NoLeakOnSuccess(t *testing.T) {
	rawPool := memory.NewGoAllocator()
	checkedPool := memory.NewCheckedAllocator(rawPool)

	resultData := &schemapb.SearchResultData{
		NumQueries: 2,
		TopK:       3,
		Topks:      []int64{3, 2},
		Scores:     []float32{0.9, 0.8, 0.7, 0.6, 0.5},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: []int64{1, 2, 3, 4, 5},
				},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: "name",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{
								Data: []string{"a", "b", "c", "d", "e"},
							},
						},
					},
				},
			},
		},
	}

	for i := 0; i < 10; i++ {
		df, err := FromSearchResultData(resultData, checkedPool, testDataFrameInputPlan(resultData, "name"))
		require.NoError(t, err)
		require.NotNil(t, df)
		df.Release()
	}

	runtime.GC()
	checkedPool.AssertSize(t, 0)
}

func TestFromSearchResultData_MemoryLeakQuantification(t *testing.T) {
	rawPool := memory.NewGoAllocator()
	checkedPool := memory.NewCheckedAllocator(rawPool)

	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       100,
		Topks:      []int64{100},
		Scores:     make([]float32, 100),
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: make([]int64, 100),
				},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Double,
				FieldName: "large_col",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_DoubleData{
							DoubleData: &schemapb.DoubleArray{
								Data: make([]float64, 100),
							},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_FloatVector,
				FieldName: "vector",
				FieldId:   101,
				Field:     nil,
			},
		},
	}

	for i := 0; i < 100; i++ {
		resultData.Scores[i] = float32(i)
		resultData.Ids.GetIntId().Data[i] = int64(i)
	}

	iterations := 100
	for i := 0; i < iterations; i++ {
		df, err := FromSearchResultData(resultData, checkedPool, testDataFrameInputPlan(resultData, "large_col", "vector"))
		assert.Error(t, err)
		assert.Nil(t, df)
	}

	runtime.GC()
	checkedPool.AssertSize(t, 0)
}

func TestFromSearchResultData_DuplicateFieldNames(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	// Two fields with different FieldId but same FieldName — should return
	// a clear error instead of panicking.
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: []int64{1, 2, 3},
				},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "dup_field",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{
								Data: []int64{10, 20, 30},
							},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "dup_field", // same name, different ID
				FieldId:   200,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{
								Data: []int64{40, 50, 60},
							},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, pool, testDataFrameInputPlan(resultData, "dup_field"))
	assert.Error(t, err)
	assert.Nil(t, df)
	assert.Contains(t, err.Error(), "appears more than once")
	assert.Contains(t, err.Error(), "dup_field")
}

func TestFromSearchResultData_DuplicateFieldIDs(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	// Two fields with same FieldId but different FieldName — should return
	// a clear error instead of silently skipping.
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: []int64{1, 2, 3},
				},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "field_a",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{
								Data: []int64{10, 20, 30},
							},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "field_b", // different name, same ID
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{
								Data: []int64{40, 50, 60},
							},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, pool, &DataFrameInputPlan{Inputs: []ResolvedChainInput{{
		LogicalName: "field_a", SourceFieldID: 100, FieldName: "field_a", DataType: schemapb.DataType_Int64,
	}}})
	assert.Error(t, err)
	assert.Nil(t, df)
	assert.Contains(t, err.Error(), "duplicate field id")
	assert.Contains(t, err.Error(), "100")
}

func TestMemoryLeakStress(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	resultData := &schemapb.SearchResultData{
		NumQueries: 5,
		TopK:       10,
		Topks:      []int64{10, 10, 10, 10, 10},
		Scores:     make([]float32, 50),
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: make([]int64, 50),
				},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "col1",
				FieldId:   1,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{
								Data: make([]int64, 50),
							},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_Double,
				FieldName: "col2",
				FieldId:   2,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_DoubleData{
							DoubleData: &schemapb.DoubleArray{
								Data: make([]float64, 50),
							},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: "col3",
				FieldId:   3,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{
								Data: make([]string, 50),
							},
						},
					},
				},
			},
		},
	}

	for i := range resultData.Scores {
		resultData.Scores[i] = float32(i) * 0.1
	}
	for i := range resultData.Ids.GetIntId().Data {
		resultData.Ids.GetIntId().Data[i] = int64(i)
	}

	for range 100 {
		df, err := FromSearchResultData(resultData, pool, testDataFrameInputPlan(resultData, "col1", "col2", "col3"))
		assert.NoError(t, err)

		_ = df.Column(types.IDFieldName)
		_ = df.Column(types.ScoreFieldName)

		_, err = ToSearchResultData(df)
		assert.NoError(t, err)

		df.Release()
	}
}

func TestSchema(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       2,
		Topks:      []int64{2},
		Scores:     []float32{0.9, 0.8},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: []int64{1, 2},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, pool, nil)
	assert.NoError(t, err)
	defer df.Release()

	schema := df.Schema()
	assert.NotNil(t, schema)
	assert.Equal(t, 2, schema.NumFields()) // $id and $score
}

func (s *ConverterSuite) TestFromSearchResultData_EmptyWithNilIDs() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 2,
		TopK:       0,
		Topks:      []int64{0, 0},
		Ids:        nil,
	}

	df, err := FromSearchResultData(resultData, s.pool, nil)
	s.Require().NoError(err)
	defer df.Release()

	// 2 chunks (one per query), 0 rows total
	s.Equal(2, df.NumChunks())
	s.Equal(int64(0), df.NumRows())
	s.True(df.HasColumn(types.IDFieldName))
	s.True(df.HasColumn(types.ScoreFieldName))
}

func (s *ConverterSuite) TestExportValidData_AllValid() {
	// Create SearchResultData with a nullable Int64 field where all values are valid
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "nullable_col",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						ValidData: []bool{true, true, true},
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{10, 20, 30}},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "nullable_col"))
	s.Require().NoError(err)
	defer df.Release()

	// Export back
	exported, err := ToSearchResultData(df)
	s.Require().NoError(err)

	// Search omits the all-valid bitmap after Arrow conversion.
	s.Require().Len(exported.FieldsData, 1)
	s.Nil(typeutil.GetFieldDataValidData(exported.FieldsData[0]))
}

func (s *ConverterSuite) TestFromSearchResultData_NilScalars() {
	testCases := []struct {
		name     string
		dataType schemapb.DataType
	}{
		{"Bool", schemapb.DataType_Bool},
		{"Int8", schemapb.DataType_Int8},
		{"Int64", schemapb.DataType_Int64},
		{"Float", schemapb.DataType_Float},
		{"Double", schemapb.DataType_Double},
		{"VarChar", schemapb.DataType_VarChar},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			resultData := &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       1,
				Topks:      []int64{1},
				Scores:     []float32{0.9},
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{Data: []int64{1}},
					},
				},
				FieldsData: []*schemapb.FieldData{
					{
						Type:      tc.dataType,
						FieldName: "test_field",
						FieldId:   100,
						Field:     &schemapb.FieldData_Scalars{Scalars: nil},
					},
				},
			}

			_, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "test_field"))
			s.Require().Error(err)
			s.Contains(err.Error(), "scalars is nil")
		})
	}
}

func (s *ConverterSuite) TestFromSearchResultData_RejectsCompleteJSONRoot() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       1,
		Topks:      []int64{1},
		Scores:     []float32{0.9},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_JSON,
				FieldName: "json_field",
				FieldId:   100,
				Field:     nil,
			},
		},
	}

	_, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "json_field"))
	s.Require().Error(err)
	s.Contains(err.Error(), "unsupported complete JSON root")
}

// =============================================================================
// Data Length Validation Tests
// =============================================================================

func (s *ConverterSuite) TestFromSearchResultData_IntIDDataTooShort() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2}}, // Only 2, need 3
			},
		},
	}

	_, err := FromSearchResultData(resultData, s.pool, nil)
	s.Error(err)
	s.Contains(err.Error(), "ID data length")
	s.Contains(err.Error(), "less than totalRows")
}

func (s *ConverterSuite) TestFromSearchResultData_StringIDDataTooShort() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_StrId{
				StrId: &schemapb.StringArray{Data: []string{"a"}}, // Only 1, need 3
			},
		},
	}

	_, err := FromSearchResultData(resultData, s.pool, nil)
	s.Error(err)
	s.Contains(err.Error(), "ID data length")
	s.Contains(err.Error(), "less than totalRows")
}

func (s *ConverterSuite) TestFromSearchResultData_ScoresTooShort() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9}, // Only 1, need 3
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
	}

	_, err := FromSearchResultData(resultData, s.pool, nil)
	s.Error(err)
	s.Contains(err.Error(), "scores length")
	s.Contains(err.Error(), "less than totalRows")
}

// =============================================================================
// importFieldData Error Path Tests
// =============================================================================

func (s *ConverterSuite) TestFromSearchResultData_EmptyFieldName() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       1,
		Topks:      []int64{1},
		Scores:     []float32{0.9},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "", // empty
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{10}},
						},
					},
				},
			},
		},
	}

	_, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, ""))
	s.Error(err)
	s.Contains(err.Error(), "empty logical name")
}

func (s *ConverterSuite) TestFromSearchResultData_ValidDataTooShort() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "col",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						ValidData: []bool{true}, // Only 1, need 3
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{10, 20, 30}},
						},
					},
				},
			},
		},
	}

	_, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "col"))
	s.Error(err)
	s.Contains(err.Error(), "validData length")
	s.Contains(err.Error(), "less than totalRows")
}

func (s *ConverterSuite) TestFromSearchResultData_FieldDataTooShort() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "col",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{10}}, // Only 1, need 3
						},
					},
				},
			},
		},
	}

	_, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "col"))
	s.Error(err)
	s.Contains(err.Error(), "data length")
	s.Contains(err.Error(), "less than totalRows")
}

// =============================================================================
// Nil Inner Data Tests (distinct from nil Scalars)
// =============================================================================

func (s *ConverterSuite) TestFromSearchResultData_NilBoolData() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       1,
		Topks:      []int64{1},
		Scores:     []float32{0.9},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Bool,
				FieldName: "test_field",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_BoolData{BoolData: nil},
					},
				},
			},
		},
	}

	_, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "test_field"))
	s.Error(err)
	s.Contains(err.Error(), "bool data is nil")
}

func (s *ConverterSuite) TestFromSearchResultData_NilIntData() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       1,
		Topks:      []int64{1},
		Scores:     []float32{0.9},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int32,
				FieldName: "test_field",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_IntData{IntData: nil},
					},
				},
			},
		},
	}

	_, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "test_field"))
	s.Error(err)
	s.Contains(err.Error(), "int data is nil")
}

func (s *ConverterSuite) TestFromSearchResultData_NilLongData() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       1,
		Topks:      []int64{1},
		Scores:     []float32{0.9},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "test_field",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{LongData: nil},
					},
				},
			},
		},
	}

	_, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "test_field"))
	s.Error(err)
	s.Contains(err.Error(), "long data is nil")
}

func (s *ConverterSuite) TestFromSearchResultData_NilFloatData() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       1,
		Topks:      []int64{1},
		Scores:     []float32{0.9},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Float,
				FieldName: "test_field",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_FloatData{FloatData: nil},
					},
				},
			},
		},
	}

	_, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "test_field"))
	s.Error(err)
	s.Contains(err.Error(), "float data is nil")
}

func (s *ConverterSuite) TestFromSearchResultData_NilDoubleData() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       1,
		Topks:      []int64{1},
		Scores:     []float32{0.9},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Double,
				FieldName: "test_field",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_DoubleData{DoubleData: nil},
					},
				},
			},
		},
	}

	_, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "test_field"))
	s.Error(err)
	s.Contains(err.Error(), "double data is nil")
}

func (s *ConverterSuite) TestFromSearchResultData_NilStringData() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       1,
		Topks:      []int64{1},
		Scores:     []float32{0.9},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: "test_field",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{StringData: nil},
					},
				},
			},
		},
	}

	_, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "test_field"))
	s.Error(err)
	s.Contains(err.Error(), "string data is nil")
}

// =============================================================================
// Export Error Path Tests
// =============================================================================

func (s *ConverterSuite) TestExportIDs_UnsupportedType() {
	// Create a DataFrame with $id column typed as Int32 (unsupported for export)
	builder := NewDataFrameBuilder()
	defer builder.Release()

	b := array.NewInt32Builder(s.pool)
	b.AppendValues([]int32{1, 2}, nil)
	arr := b.NewArray()
	b.Release()

	builder.SetChunkSizes([]int64{2})
	builder.SetFieldType(types.IDFieldName, schemapb.DataType_Int32) // unsupported ID type
	err := builder.AddColumnFromChunks(types.IDFieldName, []arrow.Array{arr})
	s.Require().NoError(err)

	df := builder.Build()
	defer df.Release()

	_, exportErr := ToSearchResultData(df)
	s.Error(exportErr)
	s.Contains(exportErr.Error(), "unsupported ID type")
}

func (s *ConverterSuite) TestExportFieldData_UnsupportedIntegerLayout() {
	// Create a DataFrame with a field typed as Int8 but with Float64 Arrow column
	builder := NewDataFrameBuilder()
	defer builder.Release()

	// Add required $id and $score columns
	idB := array.NewInt64Builder(s.pool)
	idB.AppendValues([]int64{1, 2}, nil)
	idArr := idB.NewArray()
	idB.Release()

	scoreB := array.NewFloat32Builder(s.pool)
	scoreB.AppendValues([]float32{0.9, 0.8}, nil)
	scoreArr := scoreB.NewArray()
	scoreB.Release()

	// Create a Float64 array but declare the field type as Int8
	fB := array.NewFloat64Builder(s.pool)
	fB.AppendValues([]float64{1.1, 2.2}, nil)
	fArr := fB.NewArray()
	fB.Release()

	builder.SetChunkSizes([]int64{2})
	builder.SetFieldType(types.IDFieldName, schemapb.DataType_Int64)
	builder.SetFieldType(types.ScoreFieldName, schemapb.DataType_Float)
	builder.SetFieldType("bad_int_col", schemapb.DataType_Int8) // mismatch!
	s.Require().NoError(builder.AddColumnFromChunks(types.IDFieldName, []arrow.Array{idArr}))
	s.Require().NoError(builder.AddColumnFromChunks(types.ScoreFieldName, []arrow.Array{scoreArr}))
	s.Require().NoError(builder.AddColumnFromChunks("bad_int_col", []arrow.Array{fArr}))

	df := builder.Build()
	defer df.Release()

	_, exportErr := ToSearchResultData(df)
	s.ErrorIs(exportErr, merr.ErrServiceInternal)
	s.Equal(merr.SystemError, merr.GetErrorType(exportErr))
}

func (s *ConverterSuite) TestExportScores_TypeMismatch() {
	// Create a DataFrame with $score column typed as Float but with Int64 Arrow data
	builder := NewDataFrameBuilder()
	defer builder.Release()

	idB := array.NewInt64Builder(s.pool)
	idB.AppendValues([]int64{1}, nil)
	idArr := idB.NewArray()
	idB.Release()

	// Use Int64 array for score column (should be Float32)
	scoreB := array.NewInt64Builder(s.pool)
	scoreB.AppendValues([]int64{100}, nil)
	scoreArr := scoreB.NewArray()
	scoreB.Release()

	builder.SetChunkSizes([]int64{1})
	builder.SetFieldType(types.IDFieldName, schemapb.DataType_Int64)
	builder.SetFieldType(types.ScoreFieldName, schemapb.DataType_Float)
	s.Require().NoError(builder.AddColumnFromChunks(types.IDFieldName, []arrow.Array{idArr}))
	s.Require().NoError(builder.AddColumnFromChunks(types.ScoreFieldName, []arrow.Array{scoreArr}))

	df := builder.Build()
	defer df.Release()

	_, exportErr := ToSearchResultData(df)
	s.Error(exportErr)
	s.Contains(exportErr.Error(), "type mismatch")
}

// =============================================================================
// Nullable Round-Trip with Actual Nulls
// =============================================================================

func (s *ConverterSuite) TestNullableRoundTrip_WithNulls() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "nullable_col",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						ValidData: []bool{true, false, true}, // second value is null
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{10, 0, 30}},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "nullable_col"))
	s.Require().NoError(err)
	defer df.Release()

	exported, err := ToSearchResultDataWithOptions(df, nil)
	s.Require().NoError(err)

	// ValidData should be exported since there are actual null values
	s.Require().Len(exported.FieldsData, 1)
	s.Require().NotNil(typeutil.GetFieldDataValidData(exported.FieldsData[0]))
	s.Equal([]bool{true, false, true}, typeutil.GetFieldDataValidData(exported.FieldsData[0]))
	s.Equal([]bool{true, false, true}, exported.FieldsData[0].GetValidData())

	// Verify data values
	longData := exported.FieldsData[0].GetScalars().GetLongData().GetData()
	s.Equal(int64(10), longData[0])
	s.Equal(int64(30), longData[2])
}

func (s *ConverterSuite) TestNullableRoundTrip_TimestamptzWithNulls() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Timestamptz,
				FieldName: "ts",
				FieldId:   101,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						ValidData: []bool{true, false, true},
						Data: &schemapb.ScalarField_TimestamptzData{
							TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{1000, 0, 3000}},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "ts"))
	s.Require().NoError(err)
	defer df.Release()

	exported, err := ToSearchResultDataWithOptions(df, nil)
	s.Require().NoError(err)

	s.Require().Len(exported.FieldsData, 1)
	fieldData := exported.FieldsData[0]
	s.Equal(schemapb.DataType_Timestamptz, fieldData.GetType())
	s.Equal([]int64{1000, 0, 3000}, fieldData.GetScalars().GetTimestamptzData().GetData())
	s.Equal([]bool{true, false, true}, typeutil.GetFieldDataValidData(fieldData))
}

func (s *ConverterSuite) TestNullableRoundTrip_BoolWithNulls() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       2,
		Topks:      []int64{2},
		Scores:     []float32{0.9, 0.8},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Bool,
				FieldName: "nullable_bool",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						ValidData: []bool{false, true}, // first is null
						Data: &schemapb.ScalarField_BoolData{
							BoolData: &schemapb.BoolArray{Data: []bool{false, true}},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "nullable_bool"))
	s.Require().NoError(err)
	defer df.Release()

	exported, err := ToSearchResultData(df)
	s.Require().NoError(err)
	s.Require().Len(exported.FieldsData, 1)
	s.NotNil(typeutil.GetFieldDataValidData(exported.FieldsData[0]))
	s.Equal([]bool{false, true}, typeutil.GetFieldDataValidData(exported.FieldsData[0]))
}

func (s *ConverterSuite) TestNullableRoundTrip_StringWithNulls() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       2,
		Topks:      []int64{2},
		Scores:     []float32{0.9, 0.8},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: "nullable_str",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						ValidData: []bool{true, false}, // second is null
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: []string{"hello", ""}},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "nullable_str"))
	s.Require().NoError(err)
	defer df.Release()

	exported, err := ToSearchResultData(df)
	s.Require().NoError(err)
	s.Require().Len(exported.FieldsData, 1)
	s.NotNil(typeutil.GetFieldDataValidData(exported.FieldsData[0]))
	s.Equal([]bool{true, false}, typeutil.GetFieldDataValidData(exported.FieldsData[0]))
}

func (s *ConverterSuite) TestExportGoStringsSurviveRelease() {
	pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       2,
		Topks:      []int64{2},
		Scores:     []float32{0.9, 0.8},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_StrId{
				StrId: &schemapb.StringArray{Data: []string{"pk-1", "pk-2"}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: "label",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: []string{"red", "blue"}},
						},
					},
				},
			},
		},
	}

	// Limit the DataFrame lifetime to this scope so the exported strings are
	// the remaining references to its Go-managed value buffers after release.
	exported := func() *schemapb.SearchResultData {
		df, err := FromSearchResultData(resultData, pool, testDataFrameInputPlan(resultData, "label"))
		s.Require().NoError(err)
		defer df.Release()

		exported, err := ToSearchResultData(df)
		s.Require().NoError(err)
		return exported
	}()
	pool.AssertSize(s.T(), 0)
	runtime.GC()

	s.Equal([]string{"pk-1", "pk-2"}, exported.GetIds().GetStrId().GetData())
	s.Require().Len(exported.GetFieldsData(), 1)
	s.Equal([]string{"red", "blue"}, exported.GetFieldsData()[0].GetScalars().GetStringData().GetData())
}

// =============================================================================
// importIDs unsupported type
// =============================================================================

func (s *ConverterSuite) TestFromSearchResultData_UnsupportedIDType() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       1,
		Topks:      []int64{1},
		Scores:     []float32{0.9},
		Ids:        &schemapb.IDs{}, // IDs with no IdField set
	}

	_, err := FromSearchResultData(resultData, s.pool, nil)
	s.Error(err)
	s.Contains(err.Error(), "unsupported ID type")
}

// Zero-hit results reach the proxy as Ids=&schemapb.IDs{} with the IdField
// oneof unset (e.g. querynode emptySearchResultData, single-channel reduce
// passthrough). Such a shell carries no IDs and must take the same empty
// path as Ids == nil instead of failing with "unsupported ID type" (#50969).
func (s *ConverterSuite) TestFromSearchResultData_EmptyIDsZeroRows() {
	for name, ids := range map[string]*schemapb.IDs{
		"nil ids":             nil,
		"shell without oneof": {}, // IDs with no IdField set
	} {
		for _, topks := range [][]int64{{0}, {0, 0}} {
			resultData := &schemapb.SearchResultData{
				NumQueries: int64(len(topks)),
				TopK:       10,
				Topks:      topks,
				Scores:     []float32{},
				Ids:        ids,
				FieldsData: []*schemapb.FieldData{},
			}

			df, err := FromSearchResultData(resultData, s.pool, nil)
			s.Require().NoError(err, name)
			s.Equal(int64(0), df.NumRows(), name)
			s.True(df.HasColumn(types.IDFieldName), name)
			idType, ok := df.FieldType(types.IDFieldName)
			s.True(ok, name)
			// Int64 is the converter's schema-less empty-ID fallback, not necessarily the collection PK type.
			s.Equal(schemapb.DataType_Int64, idType, name)
			s.True(df.HasColumn(types.ScoreFieldName), name)
			df.Release()
		}
	}
}

func (s *ConverterSuite) TestFromSearchResultData_EmptyIDsNoTopks() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 0,
		TopK:       10,
		Topks:      []int64{},
		Scores:     []float32{},
		Ids:        &schemapb.IDs{},
		FieldsData: []*schemapb.FieldData{},
	}

	df, err := FromSearchResultData(resultData, s.pool, nil)
	s.Require().NoError(err)
	defer df.Release()
	s.Equal(int64(0), df.NumRows())
	s.False(df.HasColumn(types.IDFieldName))
	s.False(df.HasColumn(types.ScoreFieldName))
}

// Ids == nil with rows present is tolerated: the DataFrame is built without
// an $id column (aggregation-style results carry no IDs). Pins the
// pre-existing passthrough so it is not accidentally turned into an error.
func (s *ConverterSuite) TestFromSearchResultData_NilIDsWithRows() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       2,
		Topks:      []int64{2},
		Scores:     []float32{0.9, 0.8},
	}

	df, err := FromSearchResultData(resultData, s.pool, nil)
	s.Require().NoError(err)
	defer df.Release()
	s.Equal(int64(2), df.NumRows())
	s.False(df.HasColumn(types.IDFieldName))
	s.True(df.HasColumn(types.ScoreFieldName))
}

// =============================================================================
// exportFieldData unsupported type
// =============================================================================

func (s *ConverterSuite) TestExportFieldData_UnsupportedType() {
	builder := NewDataFrameBuilder()
	defer builder.Release()

	idB := array.NewInt64Builder(s.pool)
	idB.AppendValues([]int64{1}, nil)
	idArr := idB.NewArray()
	idB.Release()

	scoreB := array.NewFloat32Builder(s.pool)
	scoreB.AppendValues([]float32{0.9}, nil)
	scoreArr := scoreB.NewArray()
	scoreB.Release()

	// Create a column with unsupported Milvus type (JSON)
	strB := array.NewStringBuilder(s.pool)
	strB.AppendValues([]string{"{}"}, nil)
	strArr := strB.NewArray()
	strB.Release()

	builder.SetChunkSizes([]int64{1})
	builder.SetFieldType(types.IDFieldName, schemapb.DataType_Int64)
	builder.SetFieldType(types.ScoreFieldName, schemapb.DataType_Float)
	builder.SetFieldType("json_col", schemapb.DataType_JSON) // unsupported for export
	s.Require().NoError(builder.AddColumnFromChunks(types.IDFieldName, []arrow.Array{idArr}))
	s.Require().NoError(builder.AddColumnFromChunks(types.ScoreFieldName, []arrow.Array{scoreArr}))
	s.Require().NoError(builder.AddColumnFromChunks("json_col", []arrow.Array{strArr}))

	df := builder.Build()
	defer df.Release()

	_, err := ToSearchResultData(df)
	s.Error(err)
	s.Contains(err.Error(), "unsupported type")
}

// =============================================================================
// Int8/Int16 nullable import via importChunkedConvert
// =============================================================================

func (s *ConverterSuite) TestFromSearchResultData_NullableInt8() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int8,
				FieldName: "int8_col",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						ValidData: []bool{true, false, true}, // second is null
						Data: &schemapb.ScalarField_IntData{
							IntData: &schemapb.IntArray{Data: []int32{10, 0, 30}},
						},
					},
				},
			},
		},
	}

	df, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "int8_col"))
	s.Require().NoError(err)
	defer df.Release()

	col := df.Column("int8_col")
	chunk := col.Chunk(0).(*array.Int8)
	s.True(chunk.IsValid(0))
	s.Equal(int8(10), chunk.Value(0))
	s.True(chunk.IsNull(1))
	s.True(chunk.IsValid(2))
	s.Equal(int8(30), chunk.Value(2))

	// Verify round-trip
	exported, err := ToSearchResultData(df)
	s.Require().NoError(err)
	s.Require().Len(exported.FieldsData, 1)
	s.NotNil(typeutil.GetFieldDataValidData(exported.FieldsData[0]))
	s.Equal([]bool{true, false, true}, typeutil.GetFieldDataValidData(exported.FieldsData[0]))
}

// =============================================================================
// Float/Double field data too short
// =============================================================================

func (s *ConverterSuite) TestFromSearchResultData_FloatFieldDataTooShort() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Float,
				FieldName: "float_col",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_FloatData{
							FloatData: &schemapb.FloatArray{Data: []float32{1.0}}, // Only 1, need 3
						},
					},
				},
			},
		},
	}

	_, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "float_col"))
	s.Error(err)
	s.Contains(err.Error(), "data length")
	s.Contains(err.Error(), "less than totalRows")
}

func (s *ConverterSuite) TestFromSearchResultData_BoolFieldDataTooShort() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Bool,
				FieldName: "bool_col",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_BoolData{
							BoolData: &schemapb.BoolArray{Data: []bool{true}}, // Only 1, need 3
						},
					},
				},
			},
		},
	}

	_, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "bool_col"))
	s.Error(err)
	s.Contains(err.Error(), "data length")
	s.Contains(err.Error(), "less than totalRows")
}

func (s *ConverterSuite) TestFromSearchResultData_StringFieldDataTooShort() {
	resultData := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       3,
		Topks:      []int64{3},
		Scores:     []float32{0.9, 0.8, 0.7},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_VarChar,
				FieldName: "str_col",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: []string{"a"}}, // Only 1, need 3
						},
					},
				},
			},
		},
	}

	_, err := FromSearchResultData(resultData, s.pool, testDataFrameInputPlan(resultData, "str_col"))
	s.Error(err)
	s.Contains(err.Error(), "data length")
	s.Contains(err.Error(), "less than totalRows")
}

// =============================================================================
// Benchmark
// =============================================================================

func BenchmarkFromSearchResultData_ErrorPath(b *testing.B) {
	pool := memory.NewGoAllocator()
	resultData := &schemapb.SearchResultData{
		NumQueries: 2,
		TopK:       10,
		Topks:      []int64{10, 10},
		Scores:     make([]float32, 20),
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: make([]int64, 20),
				},
			},
		},
		FieldsData: []*schemapb.FieldData{
			{
				Type:      schemapb.DataType_Int64,
				FieldName: "col1",
				FieldId:   100,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{
								Data: make([]int64, 20),
							},
						},
					},
				},
			},
			{
				Type:      schemapb.DataType_FloatVector,
				FieldName: "vector",
				FieldId:   101,
				Field:     nil,
			},
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		df, _ := FromSearchResultData(resultData, pool, testDataFrameInputPlan(resultData, "col1", "vector"))
		if df != nil {
			df.Release()
		}
	}
}

func TestToRetrieveResults(t *testing.T) {
	for _, empty := range []bool{false, true} {
		t.Run(map[bool]string{false: "rows", true: "empty"}[empty], func(t *testing.T) {
			pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer pool.AssertSize(t, 0)
			rows := int64(2)
			if empty {
				rows = 0
			}
			builder := NewDataFrameBuilder().SetChunkSizes([]int64{rows})
			defer builder.Release()
			add := func(name string, dtype arrow.DataType, input string) {
				if empty {
					input = "[]"
				}
				values, _, err := array.FromJSON(pool, dtype, strings.NewReader(input))
				require.NoError(t, err)
				require.NoError(t, builder.AddColumnFromChunks(name, []arrow.Array{values}))
			}
			add(types.IDFieldName, arrow.BinaryTypes.String, `["pk-a","pk-b"]`)
			add("text", arrow.BinaryTypes.String, `["ordinary",null]`)
			vectors := array.NewFixedSizeBinaryBuilder(pool, &arrow.FixedSizeBinaryType{ByteWidth: 8})
			if !empty {
				vectors.Append(arrow.Float32Traits.CastToBytes([]float32{1, 2}))
				vectors.Append(arrow.Float32Traits.CastToBytes([]float32{3, 4}))
			}
			require.NoError(t, builder.AddColumnFromChunks("vector", []arrow.Array{vectors.NewArray()}))
			vectors.Release()
			// Ordinary and computed outputs use their actual DataFrame column names.
			matches := array.NewBinaryBuilder(pool, arrow.BinaryTypes.Binary)
			if !empty {
				matches.Append([]byte(`[10,20]`))
				matches.Append([]byte(`[]`))
			}
			require.NoError(t, builder.SetComputedField(grepOutputField("matches")))
			require.NoError(t, builder.AddColumnFromChunks("matches", []arrow.Array{matches.NewArray()}))
			matches.Release()
			add(types.TimestampFieldName, arrow.PrimitiveTypes.Int64, `[7,8]`)
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "text", DataType: schemapb.DataType_VarChar, Nullable: true},
				{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}}},
			}}
			for _, field := range schema.Fields {
				builder.SetFieldSchema(field.Name, field)
			}
			frame := builder.Build()
			defer func() {
				if frame != nil {
					frame.Release()
				}
			}()

			result, err := ToRetrieveResults(frame)
			frame.Release()
			frame = nil
			require.NoError(t, err)
			require.Len(t, result.FieldsData, 3)
			require.Len(t, result.ComputedResults, 1)
			require.Equal(t, "matches", result.ComputedResults[0].FieldName)
			require.Equal(t, int64(common.TimeStampField), result.FieldsData[2].FieldId)
			if empty {
				require.NotNil(t, result.Ids.GetStrId())
				require.Empty(t, result.FieldsData[2].GetScalars().GetLongData().Data)
				require.Empty(t, result.GetIds().GetStrId().GetData())
				require.Empty(t, result.ComputedResults[0].GetScalars().GetJsonData().Data)
			} else {
				require.Equal(t, []string{"pk-a", "pk-b"}, result.Ids.GetStrId().Data)
				require.Equal(t, []int64{7, 8}, result.FieldsData[2].GetScalars().GetLongData().Data)
				require.Equal(t, "ordinary", result.FieldsData[0].GetScalars().GetStringData().Data[0])
				require.Equal(t, []float32{1, 2, 3, 4}, result.FieldsData[1].GetVectors().GetFloatVector().Data)
				require.JSONEq(t, `[10,20]`, string(result.ComputedResults[0].GetScalars().GetJsonData().Data[0]))
			}
		})
	}
}

func TestToRetrieveResultsMissingFrameOrIdentity(t *testing.T) {
	builder := NewDataFrameBuilder().SetChunkSizes([]int64{0})
	frame := builder.Build()
	defer frame.Release()
	_, err := ToRetrieveResults(nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	result, err := ToRetrieveResults(frame)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Nil(t, result)
}

func TestSharedFieldExportMultipleChunks(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer pool.AssertSize(t, 0)
	builder := NewDataFrameBuilder().SetChunkSizes([]int64{1, 1})
	defer builder.Release()
	add := func(name string, dtype arrow.DataType, values ...string) {
		chunks := make([]arrow.Array, 0, len(values))
		for _, value := range values {
			chunk, _, err := array.FromJSON(pool, dtype, strings.NewReader(value))
			require.NoError(t, err)
			chunks = append(chunks, chunk)
		}
		require.NoError(t, builder.AddColumnFromChunks(name, chunks))
	}
	add(types.IDFieldName, arrow.PrimitiveTypes.Int64, `[10]`, `[20]`)
	add(types.ScoreFieldName, arrow.PrimitiveTypes.Float32, `[0.8]`, `[0.6]`)
	add(types.TimestampFieldName, arrow.PrimitiveTypes.Int64, `[1]`, `[2]`)
	add("text", arrow.BinaryTypes.String, `["first"]`, `[null]`)
	builder.SetFieldNullable("text", true)
	var matches []arrow.Array
	for _, payload := range []string{`[{"content":"a","starts":[0],"ends":[1]}]`, `[{"content":"b","starts":[0],"ends":[1]}]`} {
		b := array.NewBinaryBuilder(pool, arrow.BinaryTypes.Binary)
		b.Append([]byte(payload))
		matches = append(matches, b.NewArray())
		b.Release()
	}
	require.NoError(t, builder.SetComputedField(grepOutputField("matches")))
	require.NoError(t, builder.AddColumnFromChunks("matches", matches))
	var vectors []arrow.Array
	for _, values := range [][]float32{{1, 2}, {3, 4}} {
		b := array.NewFixedSizeBinaryBuilder(pool, &arrow.FixedSizeBinaryType{ByteWidth: 8})
		b.Append(arrow.Float32Traits.CastToBytes(values))
		vectors = append(vectors, b.NewArray())
		b.Release()
	}
	require.NoError(t, builder.AddColumnFromChunks("vector", vectors))
	builder.SetFieldType("vector", schemapb.DataType_FloatVector)
	collection := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{Name: "text", FieldID: 100, DataType: schemapb.DataType_VarChar, Nullable: true},
			{Name: "vector", FieldID: 101, DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}}},
		},
	}
	for _, field := range collection.Fields {
		builder.SetFieldSchema(field.Name, field)
	}
	frame := builder.Build()
	defer frame.Release()
	search, err := ToSearchResultDataWithOptions(frame, &ExportOptions{SkipColumns: []string{types.TimestampFieldName}})
	require.NoError(t, err)
	query, err := ToRetrieveResults(frame)
	require.NoError(t, err)
	require.Equal(t, search.Ids, query.Ids)
	byName := make(map[string]*schemapb.FieldData)
	for _, field := range search.FieldsData {
		byName[field.FieldName] = field
	}
	require.Equal(t, byName["text"].GetScalars(), query.FieldsData[0].GetScalars())
	require.Equal(t, []bool{true, false}, typeutil.GetFieldDataValidData(query.FieldsData[0]))
	require.Equal(t, byName["vector"].GetVectors(), query.FieldsData[1].GetVectors())
	require.Equal(t, []float32{1, 2, 3, 4}, query.FieldsData[1].GetVectors().GetFloatVector().Data)
	require.Equal(t, byName["matches"], query.ComputedResults[0])
}

// Equal Arrow types are routed by saved declarations, not by a field ID alone.
func TestToRetrieveResultsClassifiesColumnsByMetadata(t *testing.T) {
	for _, rows := range []int64{0, 2} {
		t.Run(strconv.FormatInt(rows, 10), func(t *testing.T) {
			pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer pool.AssertSize(t, 0)
			builder := NewDataFrameBuilder().SetChunkSizes([]int64{rows})
			defer builder.Release()
			for _, name := range []string{types.IDFieldName, "computed", "ordinary", types.TimestampFieldName, types.SegOffsetFieldName, types.ScoreFieldName, types.ElementIndicesFieldName} {
				b := array.NewInt64Builder(pool)
				for i := int64(0); i < rows; i++ {
					b.Append(i + 1)
				}
				require.NoError(t, builder.AddColumnFromChunks(name, []arrow.Array{b.NewArray()}))
				b.Release()
			}
			// An ID without a declaration must not turn a computed column into a collection field.
			builder.SetFieldID("computed", 100)
			builder.SetFieldID("ordinary", 999)
			builder.SetFieldSchema("ordinary", &schemapb.FieldSchema{Name: "ordinary", FieldID: 100, DataType: schemapb.DataType_Int64, Nullable: true})
			frame := builder.Build()
			defer frame.Release()
			result, err := ToRetrieveResults(frame)
			require.NoError(t, err)
			require.Len(t, result.FieldsData, 2)
			require.Equal(t, int64(100), result.FieldsData[0].FieldId)
			require.Equal(t, int64(common.TimeStampField), result.FieldsData[1].FieldId)
			require.Len(t, result.FieldsData[1].GetScalars().GetLongData().Data, int(rows))
			require.Len(t, result.ComputedResults, 1)
			require.Equal(t, "computed", result.ComputedResults[0].FieldName)
			require.Zero(t, result.ComputedResults[0].FieldId)
			require.Len(t, result.ComputedResults[0].GetScalars().GetLongData().Data, int(rows))
			if rows > 0 {
				require.Equal(t, []bool{true, true}, typeutil.GetFieldDataValidData(result.FieldsData[0]))
			}
		})
	}
}

func TestToRetrieveResultsRejectsInvalidComputedValues(t *testing.T) {
	for _, input := range []string{`[null]`} {
		pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
		builder := NewDataFrameBuilder().SetChunkSizes([]int64{1})
		ids := array.NewInt64Builder(pool)
		ids.Append(1)
		idColumn := ids.NewArray()
		idColumn.Retain()
		require.NoError(t, builder.AddColumnFromChunks(types.IDFieldName, []arrow.Array{idColumn}))
		require.NoError(t, builder.AddColumnFromChunks(types.TimestampFieldName, []arrow.Array{idColumn}))
		ids.Release()
		values, _, err := array.FromJSON(pool, arrow.PrimitiveTypes.Int64, strings.NewReader(input))
		require.NoError(t, err)
		require.NoError(t, builder.AddColumnFromChunks("computed", []arrow.Array{values}))
		frame := builder.Build()
		_, err = ToRetrieveResults(frame)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.Equal(t, merr.SystemError, merr.GetErrorType(err))
		frame.Release()
		builder.Release()
		pool.AssertSize(t, 0)
	}
}

func TestToRetrieveResultsRejectsMalformedTimestamp(t *testing.T) {
	for _, tc := range []struct {
		name  string
		typ   arrow.DataType
		value string
	}{
		{"null", arrow.PrimitiveTypes.Int64, `[null]`},
		{"wrong_type", arrow.BinaryTypes.String, `["1"]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer pool.AssertSize(t, 0)
			builder := NewDataFrameBuilder().SetChunkSizes([]int64{1})
			defer builder.Release()
			ids, _, err := array.FromJSON(pool, arrow.PrimitiveTypes.Int64, strings.NewReader(`[1]`))
			require.NoError(t, err)
			require.NoError(t, builder.AddColumnFromChunks(types.IDFieldName, []arrow.Array{ids}))
			ts, _, err := array.FromJSON(pool, tc.typ, strings.NewReader(tc.value))
			require.NoError(t, err)
			require.NoError(t, builder.AddColumnFromChunks(types.TimestampFieldName, []arrow.Array{ts}))
			frame := builder.Build()
			defer frame.Release()
			result, err := ToRetrieveResults(frame)
			require.Nil(t, result)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.Equal(t, merr.SystemError, merr.GetErrorType(err))
		})
	}
}

func TestToRetrieveResultsRequiresTimestampForEmptyFrame(t *testing.T) {
	builder := NewDataFrameBuilder().SetChunkSizes([]int64{0})
	defer builder.Release()
	ids := array.NewInt64Builder(memory.DefaultAllocator)
	require.NoError(t, builder.AddColumnFromChunks(types.IDFieldName, []arrow.Array{ids.NewArray()}))
	ids.Release()
	frame := builder.Build()
	defer frame.Release()
	result, err := ToRetrieveResults(frame)
	require.Nil(t, result)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func retrieveConverterIDs() *schemapb.IDs {
	return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7, 3, 9}}}}
}

func retrieveConverterField(t *testing.T, dt schemapb.DataType, values string, alloc memory.Allocator) (*schemapb.FieldData, arrow.Array) {
	t.Helper()
	dtype, err := ToArrowType(dt)
	require.NoError(t, err)
	expected, _, err := array.FromJSON(alloc, dtype, strings.NewReader(values))
	require.NoError(t, err)
	col := arrow.NewChunked(dtype, []arrow.Array{expected})
	defer col.Release()
	fd, err := arrowconv.ArrowChunkedColumnToFieldData(col, &schemapb.FieldSchema{Name: "value", FieldID: 101, DataType: dt, Nullable: true})
	require.NoError(t, err)
	return fd, expected
}

func retrieveTestRepr(names ...string) *ChainRepr {
	return &ChainRepr{Info: ChainReprInfo{RequiredInputs: names}}
}

func TestFromRetrieveResultsScalarInputs(t *testing.T) {
	for _, tc := range []struct {
		dt     schemapb.DataType
		values string
	}{
		{schemapb.DataType_Bool, `[true,null,false]`},
		{schemapb.DataType_Int8, `[-128,null,127]`},
		{schemapb.DataType_Int16, `[-32768,null,32767]`},
		{schemapb.DataType_Int32, `[-123,null,456]`},
		{schemapb.DataType_Int64, `[-123,null,456]`},
		{schemapb.DataType_Float, `[1.25,null,2.5]`},
		{schemapb.DataType_Double, `[1.25,null,2.5]`},
		{schemapb.DataType_String, `["a",null,"b"]`},
		{schemapb.DataType_VarChar, `["a",null,"b"]`},
		{schemapb.DataType_Text, `["a",null,"b"]`},
		{schemapb.DataType_Timestamptz, `[1700000000000000,null,1700000000000001]`},
	} {
		t.Run(tc.dt.String(), func(t *testing.T) {
			alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer alloc.AssertSize(t, 0)
			fd, expected := retrieveConverterField(t, tc.dt, tc.values, alloc)
			defer expected.Release()
			plan := retrieveTestRepr(fd.GetFieldName())
			for _, legacy := range []bool{false, true} {
				field := proto.Clone(fd).(*schemapb.FieldData)
				if legacy {
					field.GetScalars().ValidData = nil
				} else {
					field.ValidData = nil
				}
				result := &internalpb.RetrieveResults{Ids: retrieveConverterIDs(), FieldsData: []*schemapb.FieldData{field, {FieldId: 999, Type: schemapb.DataType_FloatVector}}, ElementLevel: true, ElementIndices: []*internalpb.ElementIndices{{Indices: []int32{1}}, {Indices: []int32{2}}, {Indices: []int32{3}}}}
				before := proto.Clone(result)
				df, err := FromRetrieveResults(result, alloc, plan, RetrieveProjection{})
				require.NoError(t, err)
				require.Equal(t, []int64{3}, df.ChunkSizes())
				require.ElementsMatch(t, []string{"$id", "$source_row", "value"}, df.ColumnNames())
				require.True(t, array.Equal(expected, df.Column("value").Chunk(0)))
				require.Equal(t, []int64{7, 3, 9}, df.Column("$id").Chunk(0).(*array.Int64).Int64Values())
				require.Equal(t, tc.dt, mustFieldType(t, df, "value"))
				require.EqualValues(t, 101, mustFieldID(t, df, "value"))
				require.True(t, proto.Equal(before, result))
				df.Release()
			}
		})
	}
}

func TestFromRetrieveResultsPrimaryKeys(t *testing.T) {
	for _, stringPK := range []bool{false, true} {
		alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
		ids := retrieveConverterIDs()
		fd := &schemapb.FieldData{FieldId: 100, FieldName: "id", Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: ids.GetIntId()}}}}
		if stringPK {
			ids = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"z", "a", "x"}}}}
			fd.Type = schemapb.DataType_VarChar
			fd.GetScalars().Data = &schemapb.ScalarField_StringData{StringData: ids.GetStrId()}
		}
		result := &internalpb.RetrieveResults{Ids: ids, FieldsData: []*schemapb.FieldData{fd}}
		df, err := FromRetrieveResults(result, alloc, retrieveTestRepr(fd.GetFieldName()), RetrieveProjection{})
		require.NoError(t, err)
		if stringPK {
			for i, value := range []string{"z", "a", "x"} {
				require.Equal(t, value, df.Column("$id").Chunk(0).(*array.String).Value(i))
			}
		} else {
			require.Equal(t, []int64{7, 3, 9}, df.Column("$id").Chunk(0).(*array.Int64).Int64Values())
		}
		require.False(t, df.FieldNullable("$id"))
		require.False(t, df.IsComputedColumn("id"))
		df.Release()
		alloc.AssertSize(t, 0)
	}
}

func TestFromRetrieveResultsEmptyAndSystemOnly(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	for _, ids := range []*schemapb.IDs{nil, {}, {IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{}}}} {
		df, err := FromRetrieveResults(&internalpb.RetrieveResults{Ids: ids}, alloc, retrieveTestRepr("missing"), RetrieveProjection{})
		require.NoError(t, err)
		require.Equal(t, []int64{0}, df.ChunkSizes())
		require.Empty(t, df.ColumnNames())
		df.Release()
	}
	df, err := FromRetrieveResults(&internalpb.RetrieveResults{Ids: retrieveConverterIDs()}, alloc, nil, RetrieveProjection{})
	require.NoError(t, err)
	require.Equal(t, []string{"$id", "$source_row"}, df.ColumnNames())
	df.Release()
}

func TestFromRetrieveResultsJSONPaths(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	repr := &ChainRepr{Stage: types.StagePostProcess, Operators: []OperatorRepr{{Type: "map", Inputs: []string{`metadata["n"]`, `metadata["s"]`, `$meta["flag"]`}, InputDataTypes: []schemapb.DataType{schemapb.DataType_Double, schemapb.DataType_VarChar, schemapb.DataType_Bool}}}}
	require.NoError(t, repr.RefreshInfo())
	result := &internalpb.RetrieveResults{Ids: retrieveConverterIDs(), FieldsData: []*schemapb.FieldData{
		jsonProjectorTestJSONField(103, "metadata", []string{`{"n":1.5,"s":"hello"}`, `{"n":"wrong"}`, `invalid ignored null row`}, []bool{true, true, false}),
		jsonProjectorTestJSONField(104, "$meta", []string{`{"flag":true}`, `{}`, `{"flag":null}`}, nil),
	}}
	before := proto.Clone(result)
	df, err := FromRetrieveResults(result, alloc, repr, RetrieveProjection{HasDynamic: true})
	require.NoError(t, err)
	number := df.Column(`metadata["n"]`).Chunk(0).(*array.Float64)
	require.Equal(t, 1.5, number.Value(0))
	require.True(t, number.IsNull(1))
	require.True(t, number.IsNull(2))
	str := df.Column(`metadata["s"]`).Chunk(0).(*array.String)
	require.Equal(t, "hello", str.Value(0))
	require.Equal(t, 2, str.NullN())
	flag := df.Column(`$meta["flag"]`).Chunk(0).(*array.Boolean)
	require.True(t, flag.Value(0))
	require.Equal(t, 2, flag.NullN())
	require.True(t, proto.Equal(before, result))
	df.Release()
	// A stored JSON root is available only through a typed path.
	_, err = FromRetrieveResults(result, alloc, retrieveTestRepr("metadata"), RetrieveProjection{})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	// Fail after importing $id and projecting a prior valid row; no Arrow leak.
	result.FieldsData[0].GetScalars().GetJsonData().Data[1] = []byte(`{bad`)
	df, err = FromRetrieveResults(result, alloc, repr, RetrieveProjection{HasDynamic: true})
	require.Nil(t, df)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestFromRetrieveResultsRejectsMalformedInputs(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	fd, expected := retrieveConverterField(t, schemapb.DataType_Double, `[1,null,3]`, alloc)
	expected.Release()
	plan := retrieveTestRepr(fd.GetFieldName())
	for _, tc := range []struct {
		name   string
		change func(*internalpb.RetrieveResults)
	}{
		{"missing source", func(r *internalpb.RetrieveResults) { r.FieldsData = nil }},
		{"duplicate source", func(r *internalpb.RetrieveResults) { r.FieldsData = append(r.FieldsData, r.FieldsData[0]) }},
		{"short payload", func(r *internalpb.RetrieveResults) { r.FieldsData[0].GetScalars().GetDoubleData().Data = []float64{1} }},
		{"short validity", func(r *internalpb.RetrieveResults) { typeutil.SetFieldDataValidData(r.FieldsData[0], []bool{true}) }},
		{"wrong type", func(r *internalpb.RetrieveResults) { r.FieldsData[0].Type = schemapb.DataType_Float }},
		{"wrong name", func(r *internalpb.RetrieveResults) { r.FieldsData[0].FieldName = "wrong" }},
		{"nil payload", func(r *internalpb.RetrieveResults) { r.FieldsData[0].Field = nil }},
		{"missing IDs", func(r *internalpb.RetrieveResults) { r.Ids = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := &internalpb.RetrieveResults{Ids: retrieveConverterIDs(), FieldsData: []*schemapb.FieldData{proto.Clone(fd).(*schemapb.FieldData)}}
			tc.change(result)
			df, err := FromRetrieveResults(result, alloc, plan, RetrieveProjection{})
			require.Nil(t, df)
			if tc.name == "missing source" || tc.name == "wrong name" {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
			} else {
				require.ErrorIs(t, err, merr.ErrServiceInternal)
			}
			alloc.AssertSize(t, 0)
		})
	}
	for _, tc := range []struct {
		result *internalpb.RetrieveResults
		alloc  memory.Allocator
	}{{nil, alloc}, {&internalpb.RetrieveResults{}, nil}} {
		df, err := FromRetrieveResults(tc.result, tc.alloc, nil, RetrieveProjection{})
		require.Nil(t, df)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
}

// Poison freed Arrow buffers so borrowed strings cannot accidentally pass an
// ownership test merely because the allocator has not reused their storage yet.
type retrievePoisonAllocator struct{ memory.Allocator }

func (a *retrievePoisonAllocator) Free(buf []byte) {
	for i := range buf {
		buf[i] = 0xee
	}
	a.Allocator.Free(buf)
}

func TestExportComputedColumnsOwnership(t *testing.T) {
	for _, dt := range []schemapb.DataType{schemapb.DataType_Bool, schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Float, schemapb.DataType_Double, schemapb.DataType_VarChar} {
		t.Run(dt.String(), func(t *testing.T) {
			alloc := memory.NewCheckedAllocator(&retrievePoisonAllocator{memory.NewGoAllocator()})
			defer alloc.AssertSize(t, 0)
			values := `[1,null,3]`
			if dt == schemapb.DataType_Bool {
				values = `[true,null,false]`
			}
			if dt == schemapb.DataType_VarChar {
				values = `["first",null,"last"]`
			}
			_, expected := retrieveConverterField(t, dt, values, alloc)
			builder := NewDataFrameBuilder().SetChunkSizes([]int64{1, 2})
			for _, name := range []string{"intermediate", "a", "b"} {
				require.NoError(t, builder.SetComputedField(arrow.Field{Name: name, Type: expected.DataType(), Nullable: true}))
				require.NoError(t, builder.AddColumnFromChunks(name, []arrow.Array{array.NewSlice(expected, 0, 1), array.NewSlice(expected, 1, 3)}))
			}
			df := builder.Build()
			builder.Release()
			expected.Release()
			fields, err := ExportComputedColumns(df, []string{"b", "a"})
			require.NoError(t, err)
			require.Len(t, fields, 2)
			require.Equal(t, "b", fields[0].FieldName)
			require.Equal(t, "a", fields[1].FieldName)
			snapshot := proto.Clone(fields[0])
			df.Release()
			alloc.AssertSize(t, 0)
			require.True(t, proto.Equal(snapshot, fields[0]))
			for _, field := range fields {
				if dt == schemapb.DataType_VarChar {
					// proto.Clone does not copy string backing bytes; compare to
					// independent literals after poisoning the Arrow allocation.
					require.Equal(t, "first", field.GetScalars().GetStringData().GetData()[0])
					require.Equal(t, "last", field.GetScalars().GetStringData().GetData()[2])
				}
				require.Zero(t, field.FieldId)
				require.Equal(t, dt, field.Type)
				require.Equal(t, []bool{true, false, true}, typeutil.GetFieldDataValidData(field))
			}
		})
	}
}

func TestRetrievePostProcessRoundTrip(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	fd, expected := retrieveConverterField(t, schemapb.DataType_Float, `[1.234,null,5.678]`, alloc)
	defer expected.Release()
	schema := functionChainInputPlanTestSchema(false)
	schema.Fields[1] = &schemapb.FieldSchema{Name: "value", FieldID: 101, DataType: schemapb.DataType_Float, Nullable: true}
	pb := postProcessTestChain()
	pb.Ops[0].Expr.Args = []*schemapb.FunctionChainExprArg{columnArg("value")}
	plan, err := PrepareQueryPostProcessChain(pb, schema, RetrieveProjection{})
	require.NoError(t, err)
	input, err := FromRetrieveResults(&internalpb.RetrieveResults{Ids: retrieveConverterIDs(), FieldsData: []*schemapb.FieldData{fd}}, alloc, plan.Repr, RetrieveProjection{})
	require.NoError(t, err)
	defer input.Release()
	chain, err := FuncChainFromRepr(plan.Repr, alloc)
	require.NoError(t, err)
	output, err := chain.ExecuteWithOptions(context.Background(), ExecuteOptions{EnableColumnPruning: true, Downstream: DownstreamSpec{RequiredColumns: plan.OutputColumns}}, input)
	require.NoError(t, err)
	defer output.Release()
	fields, err := ExportComputedColumns(output, plan.OutputColumns)
	require.NoError(t, err)
	require.Equal(t, []float32{1.23, 0, 5.68}, fields[0].GetScalars().GetFloatData().GetData())
	require.Equal(t, []bool{true, false, true}, typeutil.GetFieldDataValidData(fields[0]))
	for _, name := range []string{"$id", "$source_row", "value", "missing"} {
		_, err := ExportComputedColumns(input, []string{name})
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
	_, err = ExportComputedColumns(nil, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	fields, err = ExportComputedColumns(input, nil)
	require.NoError(t, err)
	require.Empty(t, fields)
}

func TestFromRetrieveResultsDoesNotRecoverIDsFromFields(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	result := &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{{FieldId: 100, FieldName: "id", Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: retrieveConverterIDs().GetIntId()}}}}}}
	df, err := FromRetrieveResults(result, alloc, nil, RetrieveProjection{})
	require.Nil(t, df)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestRetrieveConverterValidityAndEmptyExports(t *testing.T) {
	for _, values := range []string{`[1,2,3]`, `[null,null,null]`, `[]`} {
		t.Run(values, func(t *testing.T) {
			alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer alloc.AssertSize(t, 0)
			fd, expected := retrieveConverterField(t, schemapb.DataType_Double, values, alloc)
			defer expected.Release()
			if expected.Len() != 0 {
				df, err := FromRetrieveResults(&internalpb.RetrieveResults{Ids: retrieveConverterIDs(), FieldsData: []*schemapb.FieldData{fd}}, alloc, retrieveTestRepr(fd.GetFieldName()), RetrieveProjection{})
				require.NoError(t, err)
				require.True(t, array.Equal(expected, df.Column("value").Chunk(0)))
				df.Release()
			}
			builder := NewDataFrameBuilder().SetChunkSizes([]int64{int64(expected.Len())})
			require.NoError(t, builder.SetComputedField(arrow.Field{Name: "out", Type: expected.DataType(), Nullable: true}))
			expected.Retain()
			require.NoError(t, builder.AddColumnFromChunks("out", []arrow.Array{expected}))
			df := builder.Build()
			builder.Release()
			fields, err := ExportComputedColumns(df, []string{"out"})
			require.NoError(t, err)
			require.Equal(t, fd.GetScalars().GetDoubleData().GetData(), fields[0].GetScalars().GetDoubleData().GetData())
			require.Equal(t, typeutil.GetFieldDataValidData(fd), typeutil.GetFieldDataValidData(fields[0]))
			if expected.Len() > 0 {
				df.chunkSizes = []int64{int64(expected.Len() + 1)}
				_, err = ExportComputedColumns(df, []string{"out"})
				require.ErrorIs(t, err, merr.ErrServiceInternal)
			}
			df.Release()
		})
	}
}

func TestFromRetrieveResultsOwnsInputBuffers(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	fd, expected := retrieveConverterField(t, schemapb.DataType_VarChar, `["first",null,"last"]`, alloc)
	defer expected.Release()
	r := &internalpb.RetrieveResults{Ids: retrieveConverterIDs(), FieldsData: []*schemapb.FieldData{fd}}
	df, err := FromRetrieveResults(r, alloc, retrieveTestRepr(fd.GetFieldName()), RetrieveProjection{})
	require.NoError(t, err)
	defer df.Release()
	r.Ids.GetIntId().Data[0] = 999
	fd.GetScalars().GetStringData().Data[0] = "changed"
	typeutil.GetFieldDataValidData(fd)[0] = false
	require.EqualValues(t, 7, df.Column("$id").Chunk(0).(*array.Int64).Value(0))
	require.True(t, array.Equal(expected, df.Column("value").Chunk(0)))
}

func TestFromRetrieveResultsComputedResults(t *testing.T) {
	for _, tc := range []struct {
		dt     schemapb.DataType
		values string
	}{
		{schemapb.DataType_Bool, `[true,null,false]`},
		{schemapb.DataType_Int8, `[-1,null,3]`},
		{schemapb.DataType_Int16, `[-1,null,3]`},
		{schemapb.DataType_Int32, `[-1,null,3]`},
		{schemapb.DataType_Int64, `[-1,null,3]`},
		{schemapb.DataType_Float, `[1.25,null,2.5]`},
		{schemapb.DataType_Double, `[1.25,null,2.5]`},
		{schemapb.DataType_VarChar, `["a",null,"b"]`},
		{schemapb.DataType_Text, `["a",null,"b"]`},
		{schemapb.DataType_Timestamptz, `[100,null,200]`},
	} {
		t.Run(tc.dt.String(), func(t *testing.T) {
			alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer alloc.AssertSize(t, 0)
			stored, expected := retrieveConverterField(t, tc.dt, tc.values, alloc)
			defer expected.Release()
			computed := proto.Clone(stored).(*schemapb.FieldData)
			computed.FieldId = 0
			computed.FieldName = "computed"
			result := &internalpb.RetrieveResults{Ids: retrieveConverterIDs(), FieldsData: []*schemapb.FieldData{stored}, ComputedResults: []*schemapb.FieldData{computed}}
			before := proto.Clone(result)
			plan := retrieveTestRepr(stored.GetFieldName(), computed.GetFieldName())
			df, err := FromRetrieveResults(result, alloc, plan, RetrieveProjection{})
			require.NoError(t, err)
			defer df.Release()
			require.ElementsMatch(t, []string{"$id", "$source_row", "value", "computed"}, df.ColumnNames())
			require.True(t, array.Equal(expected, df.Column("computed").Chunk(0)))
			require.True(t, df.IsComputedColumn("computed"))
			require.False(t, df.IsComputedColumn("value"))
			_, hasID := df.FieldID("computed")
			require.False(t, hasID)
			require.Equal(t, tc.dt, mustFieldType(t, df, "computed"))
			fields, err := ExportComputedColumns(df, []string{"computed"})
			require.NoError(t, err)
			require.True(t, proto.Equal(computed, fields[0]))
			require.True(t, proto.Equal(before, result))
		})
	}
}

func TestFromRetrieveResultsComputedJSON(t *testing.T) {
	for _, empty := range []bool{false, true} {
		alloc := memory.NewCheckedAllocator(&retrievePoisonAllocator{memory.NewGoAllocator()})
		payloads := []string{`[{"content":"one"}]`, `[]`, `[{"content":"three"}]`}
		valid := []bool{true, false, true}
		ids := retrieveConverterIDs()
		if empty {
			payloads = nil
			valid = nil
			ids = nil
		}
		computed := jsonProjectorTestJSONField(0, "matches", payloads, valid)
		result := &internalpb.RetrieveResults{Ids: ids, ComputedResults: []*schemapb.FieldData{computed}}
		repr := retrieveTestRepr(computed.GetFieldName())
		repr.Info.InputHints = map[string]schemapb.DataType{"matches": schemapb.DataType_JSON}
		df, err := FromRetrieveResults(result, alloc, repr, RetrieveProjection{})
		require.NoError(t, err)
		require.True(t, df.IsComputedColumn("matches"))
		require.Equal(t, schemapb.DataType_JSON, mustFieldType(t, df, "matches"))
		_, hasID := df.FieldID("matches")
		require.False(t, hasID)
		binary := df.Column("matches").Chunk(0).(*array.Binary)
		require.Equal(t, len(payloads), binary.Len())
		if !empty {
			require.Equal(t, []byte(payloads[0]), binary.Value(0))
			require.True(t, binary.IsNull(1))
			computed.GetScalars().GetJsonData().Data[0][0] = 'X'
			require.Equal(t, []byte(payloads[0]), binary.Value(0))
		}
		fields, err := ExportComputedColumns(df, []string{"matches"})
		require.NoError(t, err)
		df.Release()
		alloc.AssertSize(t, 0)
		require.Equal(t, schemapb.DataType_JSON, fields[0].Type)
		require.Zero(t, fields[0].FieldId)
		if !empty {
			require.Equal(t, []byte(payloads[0]), fields[0].GetScalars().GetJsonData().Data[0])
			require.Equal(t, valid, typeutil.GetFieldDataValidData(fields[0]))
		} else {
			require.Empty(t, fields[0].GetScalars().GetJsonData().GetData())
		}
	}
}

func TestFromRetrieveResultsComputedInputExecution(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	computed, expected := retrieveConverterField(t, schemapb.DataType_Float, `[1.234,null,5.678]`, alloc)
	defer expected.Release()
	computed.FieldId = 0
	pb := postProcessTestChain()
	pb.Ops[0].Expr.Args = []*schemapb.FunctionChainExprArg{columnArg("value")}
	plan, err := PrepareQueryPostProcessChain(pb, functionChainInputPlanTestSchema(true), RetrieveProjection{})
	require.NoError(t, err)
	require.Equal(t, []string{"value"}, plan.Repr.Info.RequiredInputs)
	input, err := FromRetrieveResults(&internalpb.RetrieveResults{Ids: retrieveConverterIDs(), ComputedResults: []*schemapb.FieldData{computed}}, alloc, plan.Repr, RetrieveProjection{})
	require.NoError(t, err)
	defer input.Release()
	fc, err := FuncChainFromRepr(plan.Repr, alloc)
	require.NoError(t, err)
	output, err := fc.ExecuteWithContext(context.Background(), input)
	require.NoError(t, err)
	defer output.Release()
	fields, err := ExportComputedColumns(output, pb.OutputColumns)
	require.NoError(t, err)
	require.Equal(t, []float32{1.23, 0, 5.68}, fields[0].GetScalars().GetFloatData().GetData())
	require.Equal(t, []bool{true, false, true}, typeutil.GetFieldDataValidData(fields[0]))
}

func TestFromRetrieveResultsComputedImportErrors(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	field, expected := retrieveConverterField(t, schemapb.DataType_Double, `[1,null,3]`, alloc)
	expected.Release()
	field.FieldId = 0
	for _, tc := range []struct {
		name   string
		change func(*internalpb.RetrieveResults)
	}{
		{"nil field", func(r *internalpb.RetrieveResults) { r.ComputedResults = []*schemapb.FieldData{nil} }},
		{"duplicate name", func(r *internalpb.RetrieveResults) {
			r.ComputedResults = append(r.ComputedResults, r.ComputedResults[0])
		}},
		{"system collision", func(r *internalpb.RetrieveResults) { r.ComputedResults[0].FieldName = "$id" }},
		{"stored collision", func(r *internalpb.RetrieveResults) {
			r.FieldsData = []*schemapb.FieldData{proto.Clone(r.ComputedResults[0]).(*schemapb.FieldData)}
			r.FieldsData[0].FieldId = 101
		}},
		{"short data", func(r *internalpb.RetrieveResults) {
			r.ComputedResults[0].GetScalars().GetDoubleData().Data = []float64{1}
		}},
		{"short validity", func(r *internalpb.RetrieveResults) {
			typeutil.SetFieldDataValidData(r.ComputedResults[0], []bool{true})
		}},
		{"short JSON", func(r *internalpb.RetrieveResults) {
			r.ComputedResults = []*schemapb.FieldData{jsonProjectorTestJSONField(0, "matches", []string{`[]`}, nil)}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := &internalpb.RetrieveResults{Ids: retrieveConverterIDs(), ComputedResults: []*schemapb.FieldData{proto.Clone(field).(*schemapb.FieldData)}}
			tc.change(result)
			plan := retrieveTestRepr(field.GetFieldName())
			if tc.name == "short JSON" {
				plan = retrieveTestRepr(result.ComputedResults[0].GetFieldName())
			}
			if len(result.FieldsData) > 0 {
				plan = retrieveTestRepr(result.FieldsData[0].GetFieldName())
			}
			df, err := FromRetrieveResults(result, alloc, plan, RetrieveProjection{})
			require.Nil(t, df)
			if tc.name != "stored collision" {
				require.ErrorIs(t, err, merr.ErrServiceInternal)
			} else {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
			}
			alloc.AssertSize(t, 0)
		})
	}
}

func TestRetrieveBindsComputedJSONByName(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)
	schema := functionChainInputPlanTestSchema(true)
	pb := postProcessTestChain()
	op := pb.Ops[0]
	op.Expr.Args = []*schemapb.FunctionChainExprArg{columnArg(`details["value"]`)}
	op.Params = map[string]*schemapb.FunctionParamValue{types.InputDataTypesParam: arrayParam(intParam(int64(schemapb.DataType_Double)))}
	plan, err := PrepareQueryPostProcessChain(pb, schema, RetrieveProjection{})
	require.NoError(t, err)
	result := &internalpb.RetrieveResults{Ids: retrieveConverterIDs(), ComputedResults: []*schemapb.FieldData{
		jsonProjectorTestJSONField(0, "unused", []string{"invalid"}, nil),
		jsonProjectorTestJSONField(0, "details", []string{`{"value":3}`, "{}", "null"}, nil),
	}}
	df, err := FromRetrieveResults(result, alloc, plan.Repr, RetrieveProjection{})
	require.NoError(t, err)
	defer df.Release()
	require.ElementsMatch(t, []string{"$id", "$source_row", `details["value"]`}, df.ColumnNames())
	values := df.Column(`details["value"]`).Chunk(0).(*array.Float64)
	require.Equal(t, 3.0, values.Value(0))
	require.Equal(t, 2, values.NullN())

	op.Expr.Args = []*schemapb.FunctionChainExprArg{columnArg(`$meta["value"]`)}
	_, err = PrepareQueryPostProcessChain(pb, schema, RetrieveProjection{HasDynamic: true, DynamicFields: []string{"other"}})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	_, err = PrepareQueryPostProcessChain(pb, schema, RetrieveProjection{HasDynamic: true, DynamicFields: []string{"value"}})
	require.NoError(t, err)
	op.Expr.Args = []*schemapb.FunctionChainExprArg{columnArg("value")}
	plan, err = PrepareQueryPostProcessChain(pb, schema, RetrieveProjection{HasDynamic: true, DynamicFields: []string{"value"}})
	require.NoError(t, err)
	result.FieldsData = []*schemapb.FieldData{jsonProjectorTestJSONField(104, "$meta", []string{`{"value":1}`, "{}", "{}"}, nil)}
	bound, err := FromRetrieveResults(result, alloc, plan.Repr, RetrieveProjection{HasDynamic: true, DynamicFields: []string{"value"}})
	require.NoError(t, err)
	defer bound.Release()
	values = bound.Column("value").Chunk(0).(*array.Float64)
	require.Equal(t, 1.0, values.Value(0))
	require.Equal(t, 2, values.NullN())
}

func TestRetrieveSourceRowIndicesFollowSortAndFilter(t *testing.T) {
	alloc := memory.NewCheckedAllocator(&retrievePoisonAllocator{memory.NewGoAllocator()})
	defer alloc.AssertSize(t, 0)
	input, err := FromRetrieveResults(&internalpb.RetrieveResults{Ids: retrieveConverterIDs()}, alloc, nil, RetrieveProjection{})
	require.NoError(t, err)
	defer input.Release()

	require.Equal(t, schemapb.DataType_Int64, mustFieldType(t, input, types.SourceRowFieldName))
	require.False(t, input.FieldNullable(types.SourceRowFieldName))
	indices, identity, err := ExtractSourceRowIndices(input, 3)
	require.NoError(t, err)
	require.True(t, identity)
	require.Equal(t, []int{0, 1, 2}, indices)

	fc := NewFuncChainWithAllocator(alloc).SetStage(types.StagePostProcess).Sort(types.IDFieldName, false, "")
	sorted, err := fc.ExecuteWithOptions(context.Background(), ExecuteOptions{EnableColumnPruning: true}, input)
	require.NoError(t, err)
	defer sorted.Release()
	indices, identity, err = ExtractSourceRowIndices(sorted, 3)
	require.NoError(t, err)
	require.False(t, identity)
	require.Equal(t, []int{1, 0, 2}, indices)
	_, _, err = ExtractSourceRowIndices(sorted, 2)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	filter, err := NewFilterOp(&alwaysFalseExpr{}, []string{types.IDFieldName})
	require.NoError(t, err)
	// Exercise the shared selection path used by FilterOp independently of
	// the PostProcess stage's operator allowlist.
	filtered, err := ExecuteOperator(types.NewFuncContextFull(context.Background(), alloc, types.StageL2Rerank), sorted, filter)
	require.NoError(t, err)
	defer filtered.Release()
	indices, identity, err = ExtractSourceRowIndices(filtered, 3)
	require.NoError(t, err)
	require.False(t, identity)
	require.Empty(t, indices)

	for _, tc := range []struct {
		name string
		dt   arrow.DataType
		data string
	}{
		{"nullable", arrow.PrimitiveTypes.Int64, "[null]"},
		{"negative", arrow.PrimitiveTypes.Int64, "[-1]"},
		{"wrong type", arrow.PrimitiveTypes.Int32, "[0]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values, _, err := array.FromJSON(alloc, tc.dt, strings.NewReader(tc.data))
			require.NoError(t, err)
			b := NewDataFrameBuilder().SetChunkSizes([]int64{1})
			defer b.Release()
			require.NoError(t, b.AddColumnFromChunks(types.SourceRowFieldName, []arrow.Array{values}))
			df := b.Build()
			defer df.Release()
			_, _, err = ExtractSourceRowIndices(df, 1)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
		})
	}
	empty := NewDataFrameBuilder().SetChunkSizes([]int64{0}).Build()
	defer empty.Release()
	_, _, err = ExtractSourceRowIndices(empty, 0)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestRetrieveBareDynamicAliases(t *testing.T) {
	full := RetrieveProjection{HasDynamic: true}
	projected := RetrieveProjection{HasDynamic: true, DynamicFields: []string{"views"}}
	for _, tc := range []struct {
		name      string
		proj      RetrieveProjection
		input     string
		hint      schemapb.DataType
		collision string
		wantErr   string
		want      []any
	}{
		{name: "explicit key", proj: projected, input: "views", hint: schemapb.DataType_Int64, want: []any{int64(42), nil, nil}},
		{name: "full projection", proj: full, input: "views", hint: schemapb.DataType_Int64, want: []any{int64(42), nil, nil}},
		{name: "observed null key", proj: full, input: "present_null", hint: schemapb.DataType_Int64, want: []any{nil, nil, nil}},
		{name: "explicit key missing on all rows", proj: RetrieveProjection{HasDynamic: true, DynamicFields: []string{"missing"}}, input: "missing", hint: schemapb.DataType_Int64, want: []any{nil, nil, nil}},
		{name: "unknown full projection alias", proj: full, input: "typo", hint: schemapb.DataType_Int64, want: []any{nil, nil, nil}},
		{name: "unknown full projection alias without hint", proj: full, input: "typo", wantErr: "requires an explicit data_type"},
		{name: "key only present in invalid row", proj: full, input: "hidden", hint: schemapb.DataType_Int64, want: []any{nil, nil, nil}},
		{name: "excluded explicit key", proj: projected, input: "present_null", hint: schemapb.DataType_Int64, wantErr: "absent from query results"},
		{name: "dynamic disabled", input: "views", hint: schemapb.DataType_Int64, wantErr: "absent from query results"},
		{name: "missing hint", proj: full, input: "views", wantErr: "requires an explicit data_type"},
		{name: "invalid hint", proj: projected, input: "views", hint: schemapb.DataType_Float, wantErr: "unsupported JSON path data type"},
		{name: "stored full projection", proj: full, input: "views", collision: "stored", want: []any{int64(7), int64(8), int64(9)}},
		{name: "stored collision", proj: projected, input: "views", collision: "stored", wantErr: "ambiguous"},
		{name: "computed full projection", proj: full, input: "views", collision: "computed", want: []any{int64(7), int64(8), int64(9)}},
		{name: "computed collision", proj: projected, input: "views", collision: "computed", wantErr: "ambiguous"},
		{name: "explicit path disambiguates", proj: full, input: `$meta["views"]`, collision: "computed", hint: schemapb.DataType_Int64, want: []any{int64(42), nil, nil}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			alloc := memory.NewCheckedAllocator(&retrievePoisonAllocator{memory.NewGoAllocator()})
			defer alloc.AssertSize(t, 0)
			result := &internalpb.RetrieveResults{Ids: retrieveConverterIDs(), FieldsData: []*schemapb.FieldData{
				jsonProjectorTestJSONField(104, "$meta", []string{`{"views":42}`, `{"present_null":null}`, `{"hidden":1}`}, []bool{true, true, false}),
			}}
			if tc.collision != "" {
				field, values := retrieveConverterField(t, schemapb.DataType_Int64, "[7,8,9]", alloc)
				values.Release()
				field.FieldName = "views"
				if tc.collision == "stored" {
					result.FieldsData[0].GetScalars().GetJsonData().Data[0] = []byte("{")
					result.FieldsData = append(result.FieldsData, field)
				} else {
					field.FieldId = 0
					result.ComputedResults = []*schemapb.FieldData{field}
				}
			}
			repr := retrieveTestRepr(tc.input)
			repr.Info.InputHints = map[string]schemapb.DataType{tc.input: tc.hint}
			df, err := FromRetrieveResults(result, alloc, repr, tc.proj)
			if tc.wantErr != "" {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, tc.wantErr)
				require.Nil(t, df)
				return
			}
			require.NoError(t, err)
			defer df.Release()
			values := df.Column(tc.input).Chunk(0).(*array.Int64)
			require.True(t, df.FieldNullable(tc.input))
			for i, want := range tc.want {
				if want == nil {
					require.True(t, values.IsNull(i))
				} else {
					require.True(t, values.IsValid(i))
					require.Equal(t, want, values.Value(i))
				}
			}
		})
	}
}

func TestRetrieveBindingErrorClasses(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)
	for _, dt := range []schemapb.DataType{schemapb.DataType_FloatVector, schemapb.DataType_Array, schemapb.DataType_Geometry} {
		result := &internalpb.RetrieveResults{Ids: retrieveConverterIDs(), FieldsData: []*schemapb.FieldData{{FieldName: "value", Type: dt}}}
		df, err := FromRetrieveResults(result, alloc, retrieveTestRepr("value"), RetrieveProjection{})
		require.Nil(t, df)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, dt.String())
	}

	field := jsonProjectorTestJSONField(0, "$meta", []string{"{}", "{}", "{}"}, nil)
	result := &internalpb.RetrieveResults{Ids: retrieveConverterIDs(), ComputedResults: []*schemapb.FieldData{field}}
	_, err := FromRetrieveResults(result, alloc, nil, RetrieveProjection{})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestRetrieveRejectsTrailingDynamicJSON(t *testing.T) {
	alloc := memory.NewCheckedAllocator(&retrievePoisonAllocator{memory.NewGoAllocator()})
	defer alloc.AssertSize(t, 0)
	for _, doc := range []string{`{"views":1} {}`, `{"views":1} junk`, `{"views":1} ]`} {
		field := jsonProjectorTestJSONField(10, "$meta", []string{doc, "{}", "{}"}, nil)
		repr := retrieveTestRepr("views")
		repr.Info.InputHints = map[string]schemapb.DataType{"views": schemapb.DataType_Int64}
		df, err := FromRetrieveResults(&internalpb.RetrieveResults{Ids: retrieveConverterIDs(), FieldsData: []*schemapb.FieldData{field}}, alloc, repr, RetrieveProjection{HasDynamic: true})
		if df != nil {
			df.Release()
		}
		require.ErrorIs(t, err, merr.ErrDataIntegrity, doc)
	}
}
