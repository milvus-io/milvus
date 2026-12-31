package segments

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type SearchReduceSuite struct {
	suite.Suite
}

func (suite *SearchReduceSuite) TestResult_ReduceSearchResultData() {
	const (
		nq   = 1
		topk = 4
	)
	suite.Run("case1", func() {
		ids := []int64{1, 2, 3, 4}
		scores := []float32{-1.0, -2.0, -3.0, -4.0}
		topks := []int64{int64(len(ids))}
		data1 := mock_segcore.GenSearchResultData(nq, topk, ids, scores, topks)
		data2 := mock_segcore.GenSearchResultData(nq, topk, ids, scores, topks)
		dataArray := make([]*schemapb.SearchResultData, 0)
		dataArray = append(dataArray, data1)
		dataArray = append(dataArray, data2)
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1)
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), dataArray, reduceInfo)
		suite.Nil(err)
		suite.Equal(ids, res.Ids.GetIntId().Data)
		suite.Equal(scores, res.Scores)
	})
	suite.Run("case2", func() {
		ids1 := []int64{1, 2, 3, 4}
		scores1 := []float32{-1.0, -2.0, -3.0, -4.0}
		topks1 := []int64{int64(len(ids1))}
		ids2 := []int64{5, 1, 3, 4}
		scores2 := []float32{-1.0, -1.0, -3.0, -4.0}
		topks2 := []int64{int64(len(ids2))}
		data1 := mock_segcore.GenSearchResultData(nq, topk, ids1, scores1, topks1)
		data2 := mock_segcore.GenSearchResultData(nq, topk, ids2, scores2, topks2)
		dataArray := make([]*schemapb.SearchResultData, 0)
		dataArray = append(dataArray, data1)
		dataArray = append(dataArray, data2)
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1)
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), dataArray, reduceInfo)
		suite.Nil(err)
		suite.ElementsMatch([]int64{1, 5, 2, 3}, res.Ids.GetIntId().Data)
	})
}

func (suite *SearchReduceSuite) TestCommonReduceEmptySearchResultDataPreservesNQ() {
	const (
		nq   = 2
		topk = 4
	)

	reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1)
	res, err := (&SearchCommonReduce{}).ReduceSearchResultData(context.TODO(), nil, reduceInfo)
	suite.NoError(err)
	suite.Equal(int64(nq), res.GetNumQueries())
	suite.Equal(int64(topk), res.GetTopK())
	suite.Equal([]int64{0, 0}, res.GetTopks())
	suite.Empty(res.GetScores())
	suite.Zero(res.GetIds().GetIntId().GetData())
	suite.Empty(res.GetFieldsData())
}

func (suite *SearchReduceSuite) TestReduceSearchResultsEmptyInputPreservesNQ() {
	const (
		nq   = 2
		topk = 4
	)

	reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1)
	result, err := ReduceSearchResults(context.TODO(), nil, reduceInfo)
	suite.NoError(err)

	decoded, err := DecodeSearchResults(context.TODO(), []*internalpb.SearchResults{result})
	suite.NoError(err)
	suite.Require().Len(decoded, 1)
	suite.Equal(int64(nq), decoded[0].GetNumQueries())
	suite.Equal(int64(topk), decoded[0].GetTopK())
	suite.Equal([]int64{0, 0}, decoded[0].GetTopks())
	suite.Empty(decoded[0].GetScores())
}

func (suite *SearchReduceSuite) TestGroupByFilterWarningRateLimit() {
	a := mock_segcore.GenSearchResultData(1, 2, []int64{1, 3}, []float32{3, 1}, []int64{2})
	b := mock_segcore.GenSearchResultData(1, 2, []int64{2}, []float32{2}, []int64{1})
	a.GroupByFieldValues = []*schemapb.FieldData{makeInt64Field(101, "group", []int64{10, 20})}
	b.GroupByFieldValues = []*schemapb.FieldData{makeInt64Field(101, "group", []int64{10})}
	info := reduce.NewReduceSearchResultInfo(1, 2).WithGroupSize(1).WithGroupByFieldIds([]int64{101})
	reducer := InitSearchReducer(info)

	synctest.Test(suite.T(), func(t *testing.T) {
		const warning = "GroupBy reduce filtered too many results"
		logs := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn"})
		reduceOnce := func() {
			result, err := reducer.ReduceSearchResultData(t.Context(), []*schemapb.SearchResultData{a, b}, info)
			require.NoError(t, err)
			require.Equal(t, []int64{1, 3}, result.GetIds().GetIntId().GetData())
		}

		// Prime the shared call site and let it refill on the test clock.
		reduceOnce()
		time.Sleep(5 * time.Second)
		before := strings.Count(logs.String(), warning)

		reduceOnce()
		reduceOnce()
		time.Sleep(4 * time.Second)
		reduceOnce()
		require.Equal(t, before+1, strings.Count(logs.String(), warning))

		time.Sleep(time.Second)
		reduceOnce()
		output := logs.String()
		require.Equal(t, before+2, strings.Count(output, warning))
		require.Contains(t, output, "filteredCount=1")
		require.Contains(t, output, "groupBound=2")
		require.Contains(t, output, "_suppressed=2")
	})
}

func (suite *SearchReduceSuite) TestGroupByWinningLocations() {
	for _, composite := range []bool{false, true} {
		suite.Run(map[bool]string{false: "single", true: "composite"}[composite], func() {
			// Worker B's first row loses by PK, its second by group size.
			// Its third row must keep its original offset after both skips.
			a := mock_segcore.GenSearchResultData(1, 3, []int64{1, 2}, []float32{9, 6}, []int64{2})
			b := mock_segcore.GenSearchResultData(1, 3, []int64{1, 3, 4}, []float32{8, 7, 5}, []int64{3})
			a.GroupByFieldValues = []*schemapb.FieldData{makeInt64Field(101, "group", []int64{10, 20})}
			b.GroupByFieldValues = []*schemapb.FieldData{makeInt64Field(101, "group", []int64{20, 10, 30})}
			fields := []int64{101}
			if composite {
				fields = []int64{102, 101}
				a.GroupByFieldValues = append(a.GroupByFieldValues, makeInt64Field(102, "tenant", []int64{1, 1}))
				b.GroupByFieldValues = append(b.GroupByFieldValues, makeInt64Field(102, "tenant", []int64{1, 1, 1}))
			}
			inputs := []*internalpb.SearchResults{
				{ResultData: a, HitLocations: &internalpb.SearchHitLocations{
					SegmentIds: []int64{11, 11}, SegmentOffsets: []int64{12, 19}, SourceIndices: []uint32{0, 0},
				}},
				{ResultData: b, HitLocations: &internalpb.SearchHitLocations{
					SegmentIds: []int64{22, 22, 22}, SegmentOffsets: []int64{31, 32, 37}, SourceIndices: []uint32{1, 1, 1},
				}},
			}
			info := reduce.NewReduceSearchResultInfo(1, 3).WithGroupSize(1).WithGroupByFieldIds(fields)
			ctx := suite.T().Context()
			result, err := ReduceSearchResults(ctx, inputs, info)
			suite.Require().NoError(err)
			data, err := DecodeSearchResults(ctx, []*internalpb.SearchResults{result})
			suite.Require().NoError(err)
			suite.Require().Len(data, 1)
			suite.Equal([]int64{1, 2, 4}, data[0].Ids.GetIntId().Data)
			suite.Equal([]float32{9, 6, 5}, data[0].Scores)
			suite.Require().NotNil(result.HitLocations)
			suite.Equal([]int64{11, 11, 22}, result.HitLocations.SegmentIds)
			suite.Equal([]int64{12, 19, 37}, result.HitLocations.SegmentOffsets)
			suite.Equal([]uint32{0, 0, 1}, result.HitLocations.SourceIndices)
		})
	}
}

func (suite *SearchReduceSuite) TestOnlyWinningRowsRequireLocations() {
	loc := &internalpb.SearchHitLocations{SegmentIds: []int64{11}, SegmentOffsets: []int64{42}}
	current := &internalpb.SearchResults{ResultData: mock_segcore.GenSearchResultData(1, 1, []int64{1}, []float32{2}, []int64{1}), HitLocations: loc}
	legacy := &internalpb.SearchResults{ResultData: mock_segcore.GenSearchResultData(1, 1, []int64{1}, []float32{1}, []int64{1})}
	inputs := []*internalpb.SearchResults{legacy, current}
	info := reduce.NewReduceSearchResultInfo(1, 1)
	result, err := ReduceSearchResults(suite.T().Context(), inputs, info)
	suite.Require().NoError(err)
	suite.True(proto.Equal(loc, result.HitLocations))

	legacy.ResultData.Scores[0] = 3
	result, err = ReduceSearchResults(suite.T().Context(), inputs, info)
	suite.Require().NoError(err)
	suite.Nil(result.HitLocations)
}

func (suite *SearchReduceSuite) TestResult_SearchGroupByResult() {
	const (
		nq   = 1
		topk = 4
	)
	suite.Run("reduce_group_by_int", func() {
		ids1 := []int64{1, 2, 3, 4}
		scores1 := []float32{-1.0, -2.0, -3.0, -4.0}
		topks1 := []int64{int64(len(ids1))}
		ids2 := []int64{5, 1, 3, 4}
		scores2 := []float32{-1.0, -1.0, -3.0, -4.0}
		topks2 := []int64{int64(len(ids2))}
		data1 := mock_segcore.GenSearchResultData(nq, topk, ids1, scores1, topks1)
		data2 := mock_segcore.GenSearchResultData(nq, topk, ids2, scores2, topks2)
		data1.GroupByFieldValue = &schemapb.FieldData{
			Type: schemapb.DataType_Int8,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_IntData{
						IntData: &schemapb.IntArray{
							Data: []int32{2, 3, 4, 5},
						},
					},
				},
			},
		}
		data2.GroupByFieldValue = &schemapb.FieldData{
			Type: schemapb.DataType_Int8,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_IntData{
						IntData: &schemapb.IntArray{
							Data: []int32{2, 3, 4, 5},
						},
					},
				},
			},
		}
		dataArray := make([]*schemapb.SearchResultData, 0)
		dataArray = append(dataArray, data1)
		dataArray = append(dataArray, data2)
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1).WithGroupByFieldIdsFromProto(101, nil)
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), dataArray, reduceInfo)
		suite.Nil(err)
		suite.ElementsMatch([]int64{1, 2, 3, 4}, res.Ids.GetIntId().Data)
		suite.ElementsMatch([]float32{-1.0, -2.0, -3.0, -4.0}, res.Scores)
		suite.Require().Len(res.GroupByFieldValues, 1)
		suite.ElementsMatch([]int32{2, 3, 4, 5}, res.GroupByFieldValues[0].GetScalars().GetIntData().Data)
	})
	suite.Run("reduce_group_by_bool", func() {
		ids1 := []int64{1, 2}
		scores1 := []float32{-1.0, -2.0}
		topks1 := []int64{int64(len(ids1))}
		ids2 := []int64{3, 4}
		scores2 := []float32{-1.0, -1.0}
		topks2 := []int64{int64(len(ids2))}
		data1 := mock_segcore.GenSearchResultData(nq, topk, ids1, scores1, topks1)
		data2 := mock_segcore.GenSearchResultData(nq, topk, ids2, scores2, topks2)
		data1.GroupByFieldValue = &schemapb.FieldData{
			Type: schemapb.DataType_Bool,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_BoolData{
						BoolData: &schemapb.BoolArray{
							Data: []bool{true, false},
						},
					},
				},
			},
		}
		data2.GroupByFieldValue = &schemapb.FieldData{
			Type: schemapb.DataType_Bool,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_BoolData{
						BoolData: &schemapb.BoolArray{
							Data: []bool{true, false},
						},
					},
				},
			},
		}
		dataArray := make([]*schemapb.SearchResultData, 0)
		dataArray = append(dataArray, data1)
		dataArray = append(dataArray, data2)
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1).WithGroupByFieldIdsFromProto(101, nil)
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), dataArray, reduceInfo)
		suite.Nil(err)
		suite.ElementsMatch([]int64{1, 4}, res.Ids.GetIntId().Data)
		suite.ElementsMatch([]float32{-1.0, -1.0}, res.Scores)
		suite.Require().Len(res.GroupByFieldValues, 1)
		suite.ElementsMatch([]bool{true, false}, res.GroupByFieldValues[0].GetScalars().GetBoolData().Data)
	})
	suite.Run("reduce_group_by_string", func() {
		ids1 := []int64{1, 2, 3, 4}
		scores1 := []float32{-1.0, -2.0, -3.0, -4.0}
		topks1 := []int64{int64(len(ids1))}
		ids2 := []int64{5, 1, 3, 4}
		scores2 := []float32{-1.0, -1.0, -3.0, -4.0}
		topks2 := []int64{int64(len(ids2))}
		data1 := mock_segcore.GenSearchResultData(nq, topk, ids1, scores1, topks1)
		data2 := mock_segcore.GenSearchResultData(nq, topk, ids2, scores2, topks2)
		data1.GroupByFieldValue = &schemapb.FieldData{
			Type: schemapb.DataType_VarChar,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{
							Data: []string{"1", "2", "3", "4"},
						},
					},
				},
			},
		}
		data2.GroupByFieldValue = &schemapb.FieldData{
			Type: schemapb.DataType_VarChar,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{
							Data: []string{"1", "2", "3", "4"},
						},
					},
				},
			},
		}
		dataArray := make([]*schemapb.SearchResultData, 0)
		dataArray = append(dataArray, data1)
		dataArray = append(dataArray, data2)
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1).WithGroupByFieldIdsFromProto(101, nil)
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), dataArray, reduceInfo)
		suite.Nil(err)
		suite.ElementsMatch([]int64{1, 2, 3, 4}, res.Ids.GetIntId().Data)
		suite.ElementsMatch([]float32{-1.0, -2.0, -3.0, -4.0}, res.Scores)
		suite.Require().Len(res.GroupByFieldValues, 1)
		suite.ElementsMatch([]string{"1", "2", "3", "4"}, res.GroupByFieldValues[0].GetScalars().GetStringData().Data)
	})
	suite.Run("reduce_group_by_string_with_group_size", func() {
		ids1 := []int64{1, 2, 3, 4}
		scores1 := []float32{-1.0, -2.0, -3.0, -4.0}
		topks1 := []int64{int64(len(ids1))}
		ids2 := []int64{4, 5, 6, 7}
		scores2 := []float32{-1.0, -1.0, -3.0, -4.0}
		topks2 := []int64{int64(len(ids2))}
		data1 := mock_segcore.GenSearchResultData(nq, topk, ids1, scores1, topks1)
		data2 := mock_segcore.GenSearchResultData(nq, topk, ids2, scores2, topks2)
		data1.GroupByFieldValue = &schemapb.FieldData{
			Type: schemapb.DataType_VarChar,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{
							Data: []string{"1", "2", "3", "4"},
						},
					},
				},
			},
		}
		data2.GroupByFieldValue = &schemapb.FieldData{
			Type: schemapb.DataType_VarChar,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{
							Data: []string{"1", "2", "3", "4"},
						},
					},
				},
			},
		}
		dataArray := make([]*schemapb.SearchResultData, 0)
		dataArray = append(dataArray, data1)
		dataArray = append(dataArray, data2)
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(3).WithGroupByFieldIdsFromProto(101, nil)
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), dataArray, reduceInfo)
		suite.Nil(err)
		suite.ElementsMatch([]int64{1, 4, 2, 5, 3, 6, 7}, res.Ids.GetIntId().Data)
		suite.ElementsMatch([]float32{-1.0, -1.0, -1.0, -2.0, -3.0, -3.0, -4.0}, res.Scores)
		suite.Require().Len(res.GroupByFieldValues, 1)
		suite.ElementsMatch([]string{"1", "1", "2", "2", "3", "3", "4"}, res.GroupByFieldValues[0].GetScalars().GetStringData().Data)
	})

	suite.Run("reduce_agg_single_field", func() {
		ids1 := []int64{1, 2, 3}
		scores1 := []float32{-1.0, -2.0, -3.0}
		topks1 := []int64{int64(len(ids1))}
		ids2 := []int64{4, 5, 6}
		scores2 := []float32{-1.5, -2.5, -3.5}
		topks2 := []int64{int64(len(ids2))}
		data1 := mock_segcore.GenSearchResultData(nq, 3, ids1, scores1, topks1)
		data2 := mock_segcore.GenSearchResultData(nq, 3, ids2, scores2, topks2)
		data1.GroupByFieldValues = []*schemapb.FieldData{
			{
				FieldId: 101,
				Type:    schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10, 20, 30}}},
					},
				},
			},
		}
		data2.GroupByFieldValues = []*schemapb.FieldData{
			{
				FieldId: 101,
				Type:    schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10, 40, 50}}},
					},
				},
			},
		}
		dataArray := []*schemapb.SearchResultData{data1, data2}
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, 3).WithGroupSize(1).WithGroupByFieldIds([]int64{101})
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), dataArray, reduceInfo)
		suite.Nil(err)
		suite.Equal([]int64{1, 2, 5}, res.Ids.GetIntId().GetData())
		suite.Equal([]float32{-1.0, -2.0, -2.5}, res.Scores)
		suite.Nil(res.GroupByFieldValue)
		suite.Len(res.GroupByFieldValues, 1)
		suite.Equal(int64(101), res.GroupByFieldValues[0].GetFieldId())
		suite.Equal([]int64{10, 20, 40}, res.GroupByFieldValues[0].GetScalars().GetLongData().GetData())
	})

	suite.Run("reduce_agg_multi_field_no_collision", func() {
		ids1 := []int64{1, 2}
		scores1 := []float32{-1.0, -2.0}
		topks1 := []int64{int64(len(ids1))}
		ids2 := []int64{3, 4}
		scores2 := []float32{-1.5, -2.5}
		topks2 := []int64{int64(len(ids2))}
		data1 := mock_segcore.GenSearchResultData(nq, 2, ids1, scores1, topks1)
		data2 := mock_segcore.GenSearchResultData(nq, 2, ids2, scores2, topks2)
		data1.GroupByFieldValues = []*schemapb.FieldData{
			{
				FieldId: 101,
				Type:    schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 12}}},
					},
				},
			},
			{
				FieldId: 102,
				Type:    schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"23", "3"}}},
					},
				},
			},
		}
		data2.GroupByFieldValues = []*schemapb.FieldData{
			{
				FieldId: 101,
				Type:    schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 12}}},
					},
				},
			},
			{
				FieldId: 102,
				Type:    schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"23", "3"}}},
					},
				},
			},
		}
		dataArray := []*schemapb.SearchResultData{data1, data2}
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, 2).WithGroupSize(1).WithGroupByFieldIds([]int64{101, 102})
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), dataArray, reduceInfo)
		suite.Nil(err)
		suite.Equal([]int64{1, 2}, res.Ids.GetIntId().GetData())
		suite.Equal([]float32{-1.0, -2.0}, res.Scores)
		suite.Nil(res.GroupByFieldValue)
		suite.Len(res.GroupByFieldValues, 2)
		byID := map[int64]*schemapb.FieldData{}
		for _, fd := range res.GroupByFieldValues {
			byID[fd.GetFieldId()] = fd
		}
		suite.Equal([]int64{1, 12}, byID[101].GetScalars().GetLongData().GetData())
		suite.Equal([]string{"23", "3"}, byID[102].GetScalars().GetStringData().GetData())
	})

	suite.Run("reduce_agg_multi_missing_column_returns_error", func() {
		ids1 := []int64{1, 2}
		scores1 := []float32{-1.0, -2.0}
		topks1 := []int64{int64(len(ids1))}
		ids2 := []int64{3}
		scores2 := []float32{-1.5}
		topks2 := []int64{int64(len(ids2))}
		data1 := mock_segcore.GenSearchResultData(nq, 2, ids1, scores1, topks1)
		data2 := mock_segcore.GenSearchResultData(nq, 2, ids2, scores2, topks2)
		data1.GroupByFieldValues = []*schemapb.FieldData{
			{
				FieldId: 101,
				Type:    schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2}}},
				}},
			},
			{
				FieldId: 102,
				Type:    schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"A", "B"}}},
				}},
			},
		}
		data2.GroupByFieldValues = []*schemapb.FieldData{
			{
				FieldId: 101,
				Type:    schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{3}}},
				}},
			},
		}
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, 2).WithGroupSize(1).WithGroupByFieldIds([]int64{101, 102})
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{data1, data2}, reduceInfo)
		suite.Error(err)
		suite.Nil(res)
		suite.Contains(err.Error(), "group-by field 102 missing")
	})

	suite.Run("reduce_agg_multi_null_merges", func() {
		// Two rows with null composite keys must merge into the same bucket
		// (null == null for grouping). groupSize=1 keeps only the highest-scored.
		ids := []int64{1, 2}
		scores := []float32{-1.0, -2.0}
		topks := []int64{int64(len(ids))}
		data := mock_segcore.GenSearchResultData(nq, 2, ids, scores, topks)
		data.GroupByFieldValues = []*schemapb.FieldData{
			{
				FieldId: 101,
				Type:    schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					ValidData: []bool{false, false},
					Data:      &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{0, 0}}},
				}},
			},
		}
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, 5).WithGroupSize(1).WithGroupByFieldIds([]int64{101})
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{data}, reduceInfo)
		suite.Nil(err)
		suite.Equal([]int64{1}, res.Ids.GetIntId().GetData(), "null-keyed rows merge; groupSize=1 keeps only best-score")
	})

	suite.Run("reduce_agg_multi_type_normalization", func() {
		// int32 column values surface through the iterator as int32; after
		// reduce.NormalizeScalar both rows hash identically, so two rows
		// carrying the same int32=42 value land in one bucket.
		ids := []int64{1, 2}
		scores := []float32{-1.0, -2.0}
		topks := []int64{int64(len(ids))}
		data := mock_segcore.GenSearchResultData(nq, 2, ids, scores, topks)
		data.GroupByFieldValues = []*schemapb.FieldData{
			{
				FieldId: 101,
				Type:    schemapb.DataType_Int32,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{42, 42}}},
				}},
			},
		}
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, 5).WithGroupSize(2).WithGroupByFieldIds([]int64{101})
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{data}, reduceInfo)
		suite.Nil(err)
		suite.Equal([]int64{1, 2}, res.Ids.GetIntId().GetData(), "same int32 value merges via normalization; both rows kept (groupSize=2)")
	})

	suite.Run("reduce_group_by_empty_input", func() {
		dataArray := make([]*schemapb.SearchResultData, 0)
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(3).WithGroupByFieldIdsFromProto(101, nil)
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), dataArray, reduceInfo)
		suite.Nil(err)
		suite.Nil(res.GetIds().GetIdField())
		suite.Equal(make([]int64, nq), res.GetTopks())
		suite.Equal(0, len(res.GetScores()))
		suite.Equal(int64(nq), res.GetNumQueries())
		suite.Equal(int64(topk), res.GetTopK())
		suite.Equal(0, len(res.GetFieldsData()))
	})
}

// presizeReduceInput is one shard result with an int64 column, a dense
// vector column and a nullable vector column whose rows are all null.
func presizeReduceInput(ids []int64, scores []float32, groups []int32) *schemapb.SearchResultData {
	const dim = 4
	data := mock_segcore.GenSearchResultData(1, int64(len(ids)), ids, scores, []int64{int64(len(ids))})
	vectors := make([]float32, 0, len(ids)*dim)
	for _, id := range ids {
		for d := 0; d < dim; d++ {
			vectors = append(vectors, float32(id))
		}
	}
	data.FieldsData = []*schemapb.FieldData{
		{
			Type: schemapb.DataType_Int64, FieldId: 100, FieldName: "pk",
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ids}},
			}},
		},
		{
			Type: schemapb.DataType_FloatVector, FieldId: 102, FieldName: "vec",
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:  dim,
				Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: vectors}},
			}},
		},
		{
			Type: schemapb.DataType_FloatVector, FieldId: 103, FieldName: "null_vec",
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim:       dim,
				ValidData: make([]bool, len(ids)),
				Data:      &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{}},
			}},
		},
	}
	data.GroupByFieldValue = &schemapb.FieldData{
		Type: schemapb.DataType_Int32, FieldId: 101,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
			Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: groups}},
		}},
	}
	return data
}

func (suite *SearchReduceSuite) TestReduceSizesOutputByInputRows() {
	const (
		nq   = 1
		topk = 16384
		dim  = 4
	)
	cases := []struct {
		name      string
		groupSize int64
	}{
		{"common", 1},
		{"group_by", 3},
	}
	for _, tc := range cases {
		suite.Run(tc.name, func() {
			reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(tc.groupSize)
			if tc.groupSize > 1 {
				reduceInfo = reduceInfo.WithGroupByFieldIdsFromProto(101, nil)
			}
			inputs := []*schemapb.SearchResultData{
				presizeReduceInput([]int64{1, 2, 3}, []float32{9, 7, 5}, []int32{1, 2, 3}),
				presizeReduceInput([]int64{4, 5}, []float32{8, 6}, []int32{4, 5}),
			}
			res, err := InitSearchReducer(reduceInfo).ReduceSearchResultData(context.TODO(), inputs, reduceInfo)
			suite.Require().NoError(err)
			suite.Equal([]int64{1, 4, 2, 5, 3}, res.GetIds().GetIntId().GetData())

			// Sized by the 5 input rows, not by topK.
			suite.Equal(5, cap(res.GetScores()))
			suite.Equal(5, cap(res.GetFieldsData()[0].GetScalars().GetLongData().GetData()))
			vectors := res.GetFieldsData()[1].GetVectors().GetFloatVector().GetData()
			suite.Len(vectors, 5*dim)
			suite.Equal(5*dim, cap(vectors))

			// A nullable vector column of only null rows keeps no payload,
			// as when the reduce built it from nil.
			nullVec := res.GetFieldsData()[2]
			suite.Equal([]bool{false, false, false, false, false}, typeutil.GetFieldDataValidData(nullVec))
			suite.Nil(nullVec.GetVectors().GetData())
		})

		for _, emptyCase := range []struct {
			name            string
			pkType          schemapb.DataType
			firstFieldsData bool
		}{
			{"Int64", schemapb.DataType_Int64, true},
			{"VarChar", schemapb.DataType_VarChar, true},
			{"Int64_first_without_fields", schemapb.DataType_Int64, false},
			{"VarChar_first_without_fields", schemapb.DataType_VarChar, false},
		} {
			suite.Run(tc.name+"_no_rows_"+emptyCase.name, func() {
				pkType := emptyCase.pkType
				reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(tc.groupSize)
				if tc.groupSize > 1 {
					reduceInfo = reduceInfo.WithGroupByFieldIdsFromProto(101, nil)
				}
				inputs := []*schemapb.SearchResultData{
					presizeReduceInput(nil, nil, nil),
					presizeReduceInput(nil, nil, nil),
				}
				for _, input := range inputs {
					if pkType == schemapb.DataType_VarChar {
						input.FieldsData[0].Type = pkType
						input.FieldsData[0].GetScalars().Data = &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{},
						}
					}
				}
				if !emptyCase.firstFieldsData {
					// The column template must come from the later shard result.
					inputs[0].FieldsData = nil
				}
				res, err := InitSearchReducer(reduceInfo).ReduceSearchResultData(suite.T().Context(), inputs, reduceInfo)
				suite.Require().NoError(err)

				// Check the wire representation consumed by Proxy, where nil columns
				// otherwise become FieldData messages without IDs, names or types.
				blob, err := proto.Marshal(res)
				suite.Require().NoError(err)
				decoded := &schemapb.SearchResultData{}
				suite.Require().NoError(proto.Unmarshal(blob, decoded))
				suite.Equal([]int64{0}, decoded.GetTopks())
				suite.Empty(decoded.GetScores())
				suite.Zero(typeutil.GetSizeOfIDs(decoded.GetIds()))
				suite.Require().Len(decoded.GetFieldsData(), 3)
				for i, fd := range decoded.GetFieldsData() {
					sample := inputs[1].GetFieldsData()[i]
					suite.Equal(sample.GetFieldId(), fd.GetFieldId())
					suite.Equal(sample.GetFieldName(), fd.GetFieldName())
					suite.Equal(sample.GetType(), fd.GetType())
				}
				pk, err := typeutil.GetPrimaryFieldData(decoded.GetFieldsData(), &schemapb.FieldSchema{
					FieldID: 100, Name: "pk", DataType: pkType, IsPrimaryKey: true,
				})
				suite.Require().NoError(err)
				suite.Require().NotNil(pk.GetScalars().GetData())
				suite.Zero(typeutil.GetPKSize(pk))
				for _, fd := range decoded.GetFieldsData()[1:] {
					suite.EqualValues(dim, fd.GetVectors().GetDim())
					suite.Empty(fd.GetVectors().GetFloatVector().GetData())
				}
			})
		}
	}
}

func (suite *SearchReduceSuite) TestElementIndices_BackfillNilForEmptyResult() {
	// Reproduces the bug in issue #48602: when one segment returns 0 hits for an
	// element_filter search, C++ reduce creates an empty LongArray for ElementIndices
	// which proto3 serializes as absent (nil). The other segment returns hits with
	// ElementIndices set. The reduce should back-fill nil with empty LongArray.
	const (
		nq   = 1
		topk = 4
	)

	suite.Run("common_reduce", func() {
		// data1: has hits with ElementIndices
		data1 := mock_segcore.GenSearchResultData(nq, topk,
			[]int64{1, 2, 3, 4},
			[]float32{-1.0, -2.0, -3.0, -4.0},
			[]int64{4},
		)
		data1.ElementIndices = &schemapb.LongArray{Data: []int64{0, 1, 2, 3}}

		// data2: 0 hits, ElementIndices nil (proto3 lost the empty LongArray)
		data2 := mock_segcore.GenSearchResultData(nq, topk,
			[]int64{},
			[]float32{},
			[]int64{0},
		)
		data2.Ids = nil
		data2.ElementIndices = nil // simulates proto3 deserialization of empty LongArray

		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1)
		searchReduce := &SearchCommonReduce{}
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{data1, data2}, reduceInfo)
		suite.NoError(err)
		suite.NotNil(res.ElementIndices)
		suite.Equal([]int64{0, 1, 2, 3}, res.ElementIndices.Data)
		suite.Equal([]int64{1, 2, 3, 4}, res.Ids.GetIntId().Data)
	})

	suite.Run("common_reduce_reversed_order", func() {
		// Empty result first, then result with hits — order should not matter
		data1 := mock_segcore.GenSearchResultData(nq, topk,
			[]int64{},
			[]float32{},
			[]int64{0},
		)
		data1.Ids = nil
		data1.ElementIndices = nil

		data2 := mock_segcore.GenSearchResultData(nq, topk,
			[]int64{1, 2},
			[]float32{-1.0, -2.0},
			[]int64{2},
		)
		data2.ElementIndices = &schemapb.LongArray{Data: []int64{5, 6}}

		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1)
		searchReduce := &SearchCommonReduce{}
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{data1, data2}, reduceInfo)
		suite.NoError(err)
		suite.NotNil(res.ElementIndices)
		suite.Equal([]int64{5, 6}, res.ElementIndices.Data)
	})

	suite.Run("group_by_reduce", func() {
		data1 := mock_segcore.GenSearchResultData(nq, topk,
			[]int64{1, 2},
			[]float32{-1.0, -2.0},
			[]int64{2},
		)
		data1.ElementIndices = &schemapb.LongArray{Data: []int64{10, 11}}
		data1.GroupByFieldValue = &schemapb.FieldData{
			Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{100, 200}}},
				},
			},
		}

		data2 := mock_segcore.GenSearchResultData(nq, topk,
			[]int64{},
			[]float32{},
			[]int64{0},
		)
		data2.Ids = nil
		data2.ElementIndices = nil
		data2.GroupByFieldValue = &schemapb.FieldData{
			Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{}}},
				},
			},
		}

		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1).WithGroupByFieldIdsFromProto(101, nil)
		searchReduce := &SearchGroupByReduce{}
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{data1, data2}, reduceInfo)
		suite.NoError(err)
		suite.NotNil(res.ElementIndices)
		suite.Equal([]int64{10, 11}, res.ElementIndices.Data)
	})
}

func (suite *SearchReduceSuite) TestElementLevelDedupUsesPKAndElementIndex() {
	const (
		nq   = 1
		topk = 4
	)

	makeData := func() *schemapb.SearchResultData {
		data := mock_segcore.GenSearchResultData(nq, topk,
			[]int64{5, 5, 5, 6},
			[]float32{0.99, 0.98, 0.97, 0.96},
			[]int64{4},
		)
		data.ElementIndices = &schemapb.LongArray{Data: []int64{0, 1, 1, 0}}
		return data
	}

	suite.Run("common_reduce", func() {
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1)
		searchReduce := &SearchCommonReduce{}
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{makeData()}, reduceInfo)
		suite.NoError(err)

		suite.Equal([]int64{5, 5, 6}, res.Ids.GetIntId().Data)
		suite.Equal([]float32{0.99, 0.98, 0.96}, res.Scores)
		suite.Equal([]int64{0, 1, 0}, res.ElementIndices.GetData())
		suite.Equal([]int64{3}, res.Topks)
	})

	suite.Run("group_by_reduce", func() {
		data := makeData()
		data.GroupByFieldValue = &schemapb.FieldData{
			Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{Data: []int64{5, 5, 5, 6}},
					},
				},
			},
		}

		reduceInfo := reduce.NewReduceSearchResultInfo(nq, 2).WithGroupSize(2).WithGroupByFieldIdsFromProto(101, nil)
		searchReduce := &SearchGroupByReduce{}
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{data}, reduceInfo)
		suite.NoError(err)

		suite.Equal([]int64{5, 5, 6}, res.Ids.GetIntId().Data)
		suite.Equal([]float32{0.99, 0.98, 0.96}, res.Scores)
		suite.Equal([]int64{0, 1, 0}, res.ElementIndices.GetData())
		suite.Equal([]int64{3}, res.Topks)
	})
}

func (suite *SearchReduceSuite) TestElementIndices_NoElementLevel() {
	// When no result has ElementIndices, ret.ElementIndices should remain nil.
	const (
		nq   = 1
		topk = 4
	)
	data1 := mock_segcore.GenSearchResultData(nq, topk,
		[]int64{1, 2}, []float32{-1.0, -2.0}, []int64{2})
	data2 := mock_segcore.GenSearchResultData(nq, topk,
		[]int64{3, 4}, []float32{-3.0, -4.0}, []int64{2})

	reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1)
	searchReduce := &SearchCommonReduce{}
	res, err := searchReduce.ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{data1, data2}, reduceInfo)
	suite.NoError(err)
	suite.Nil(res.ElementIndices)
}

func (suite *SearchReduceSuite) TestElementIndices_InconsistentWithData() {
	// If a result has IDs (actual hits) but missing ElementIndices while others have it,
	// this is a real inconsistency and should return error.
	const (
		nq   = 1
		topk = 4
	)
	data1 := mock_segcore.GenSearchResultData(nq, topk,
		[]int64{1, 2}, []float32{-1.0, -2.0}, []int64{2})
	data1.ElementIndices = &schemapb.LongArray{Data: []int64{0, 1}}

	data2 := mock_segcore.GenSearchResultData(nq, topk,
		[]int64{3, 4}, []float32{-3.0, -4.0}, []int64{2})
	data2.ElementIndices = nil // has data but no ElementIndices — inconsistent

	reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1)
	searchReduce := &SearchCommonReduce{}
	_, err := searchReduce.ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{data1, data2}, reduceInfo)
	suite.Error(err)
	suite.Contains(err.Error(), "inconsistent element-level flag")
}

func (suite *SearchReduceSuite) TestMaxOutputSizeEnforcement() {
	item := &paramtable.Get().QuotaConfig.MaxOutputSize
	old := item.GetValue()
	paramtable.Get().Save(item.Key, strconv.FormatInt(2500, 10))
	defer paramtable.Get().Save(item.Key, old)

	makeWideResult := func(ids []int64, scores []float32) *schemapb.SearchResultData {
		vals := make([]string, len(ids))
		for i := range vals {
			vals[i] = strings.Repeat("w", 1000)
		}
		res := mock_segcore.GenSearchResultData(1, int64(len(ids)), ids, scores, []int64{int64(len(ids))})
		res.FieldsData = []*schemapb.FieldData{
			{
				FieldId: 101,
				Type:    schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_StringData{
							StringData: &schemapb.StringArray{Data: vals},
						},
					},
				},
			},
		}
		return res
	}

	suite.Run("common_reduce_stops_inside_topk_loop", func() {
		d1 := makeWideResult([]int64{1, 2, 3}, []float32{9, 7, 5})
		d2 := makeWideResult([]int64{4, 5, 6}, []float32{8, 6, 4})
		selectedRows := 0
		reducer := &SearchCommonReduce{selectRow: func(int, int64) { selectedRows++ }}
		info := reduce.NewReduceSearchResultInfo(1, 6).WithGroupSize(1)
		_, err := reducer.ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{d1, d2}, info)
		suite.Require().Error(err)
		suite.ErrorIs(err, merr.ErrParameterInvalid)
		suite.Equal(2, selectedRows, "should fail on row 3 before processing remaining topK rows")
	})

	suite.Run("groupby_single_and_multi_field", func() {
		for _, multi := range []bool{false, true} {
			d1 := makeWideResult([]int64{1, 2}, []float32{9, 7})
			d2 := makeWideResult([]int64{3, 4}, []float32{8, 6})
			d1.GroupByFieldValues = []*schemapb.FieldData{makeInt64Field(201, "g1", []int64{10, 20})}
			d2.GroupByFieldValues = []*schemapb.FieldData{makeInt64Field(201, "g1", []int64{30, 40})}
			gbIDs := []int64{201}
			if multi {
				d1.GroupByFieldValues = append(d1.GroupByFieldValues, makeInt64Field(202, "g2", []int64{1, 1}))
				d2.GroupByFieldValues = append(d2.GroupByFieldValues, makeInt64Field(202, "g2", []int64{1, 1}))
				gbIDs = []int64{201, 202}
			}
			info := reduce.NewReduceSearchResultInfo(1, 4).WithGroupSize(1).WithGroupByFieldIds(gbIDs)
			_, err := (&SearchGroupByReduce{}).ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{d1, d2}, info)
			suite.Require().Error(err)
			suite.ErrorIs(err, merr.ErrParameterInvalid)
		}
	})

	suite.Run("single_result_shortcut_checks_result_data", func() {
		d1 := makeWideResult([]int64{1, 2, 3}, []float32{9, 7, 5})
		info := reduce.NewReduceSearchResultInfo(1, 3).WithGroupSize(1)
		_, err := ReduceSearchResults(context.TODO(), []*internalpb.SearchResults{{ResultData: d1}}, info)
		suite.Require().Error(err)
		suite.ErrorIs(err, merr.ErrParameterInvalid)
	})
}

func TestSearchReduce(t *testing.T) {
	paramtable.Init()
	suite.Run(t, new(SearchReduceSuite))
}
