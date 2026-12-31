package segments

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v2/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/pkg/v2/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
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
	suite.Run("element_level_dedup_by_pk_and_element_index", func() {
		ids1 := []int64{1, 1, 2}
		scores1 := []float32{-1.0, -2.0, -3.0}
		topks1 := []int64{int64(len(ids1))}
		data1 := mock_segcore.GenSearchResultData(nq, topk, ids1, scores1, topks1)
		data1.ElementIndices = &schemapb.LongArray{Data: []int64{0, 1, 0}}

		ids2 := []int64{1, 3}
		scores2 := []float32{-0.5, -4.0}
		topks2 := []int64{int64(len(ids2))}
		data2 := mock_segcore.GenSearchResultData(nq, topk, ids2, scores2, topks2)
		data2.ElementIndices = &schemapb.LongArray{Data: []int64{0, 0}}

		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1)
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(
			context.TODO(), []*schemapb.SearchResultData{data1, data2}, reduceInfo)
		suite.Nil(err)
		suite.Equal([]int64{1, 1, 2, 3}, res.Ids.GetIntId().Data)
		suite.Equal([]int64{0, 1, 0, 0}, res.GetElementIndices().GetData())
	})
	suite.Run("element_indices_length_mismatch", func() {
		ids := []int64{1, 2}
		scores := []float32{-1.0, -2.0}
		topks := []int64{int64(len(ids))}
		data := mock_segcore.GenSearchResultData(nq, topk, ids, scores, topks)
		data.ElementIndices = &schemapb.LongArray{Data: []int64{0}}

		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1)
		searchReduce := InitSearchReducer(reduceInfo)
		_, err := searchReduce.ReduceSearchResultData(
			context.TODO(), []*schemapb.SearchResultData{data}, reduceInfo)
		suite.Error(err)
	})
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
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1).WithGroupByField(101)
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), dataArray, reduceInfo)
		suite.Nil(err)
		suite.ElementsMatch([]int64{1, 2, 3, 4}, res.Ids.GetIntId().Data)
		suite.ElementsMatch([]float32{-1.0, -2.0, -3.0, -4.0}, res.Scores)
		suite.ElementsMatch([]int32{2, 3, 4, 5}, res.GroupByFieldValue.GetScalars().GetIntData().Data)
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
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1).WithGroupByField(101)
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), dataArray, reduceInfo)
		suite.Nil(err)
		suite.ElementsMatch([]int64{1, 4}, res.Ids.GetIntId().Data)
		suite.ElementsMatch([]float32{-1.0, -1.0}, res.Scores)
		suite.ElementsMatch([]bool{true, false}, res.GroupByFieldValue.GetScalars().GetBoolData().Data)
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
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1).WithGroupByField(101)
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), dataArray, reduceInfo)
		suite.Nil(err)
		suite.ElementsMatch([]int64{1, 2, 3, 4}, res.Ids.GetIntId().Data)
		suite.ElementsMatch([]float32{-1.0, -2.0, -3.0, -4.0}, res.Scores)
		suite.ElementsMatch([]string{"1", "2", "3", "4"}, res.GroupByFieldValue.GetScalars().GetStringData().Data)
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
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(3).WithGroupByField(101)
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), dataArray, reduceInfo)
		suite.Nil(err)
		suite.ElementsMatch([]int64{1, 4, 2, 5, 3, 6, 7}, res.Ids.GetIntId().Data)
		suite.ElementsMatch([]float32{-1.0, -1.0, -1.0, -2.0, -3.0, -3.0, -4.0}, res.Scores)
		suite.ElementsMatch([]string{"1", "1", "2", "2", "3", "3", "4"}, res.GroupByFieldValue.GetScalars().GetStringData().Data)
	})

	suite.Run("reduce_group_by_empty_input", func() {
		dataArray := make([]*schemapb.SearchResultData, 0)
		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(3).WithGroupByField(101)
		searchReduce := InitSearchReducer(reduceInfo)
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), dataArray, reduceInfo)
		suite.Nil(err)
		suite.Nil(res.GetIds().GetIdField())
		suite.Equal(0, len(res.GetTopks()))
		suite.Equal(0, len(res.GetScores()))
		suite.Equal(int64(nq), res.GetNumQueries())
		suite.Equal(int64(topk), res.GetTopK())
		suite.Equal(0, len(res.GetFieldsData()))
	})
}

func (suite *SearchReduceSuite) TestElementIndices_BackfillNilForEmptyResult() {
	const (
		nq   = 1
		topk = 4
	)

	suite.Run("common_reduce", func() {
		data1 := mock_segcore.GenSearchResultData(nq, topk,
			[]int64{1, 2, 3, 4},
			[]float32{-1.0, -2.0, -3.0, -4.0},
			[]int64{4},
		)
		data1.ElementIndices = &schemapb.LongArray{Data: []int64{0, 1, 2, 3}}

		data2 := mock_segcore.GenSearchResultData(nq, topk,
			[]int64{},
			[]float32{},
			[]int64{0},
		)
		data2.Ids = nil
		data2.ElementIndices = nil

		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1)
		searchReduce := &SearchCommonReduce{}
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{data1, data2}, reduceInfo)
		suite.NoError(err)
		suite.NotNil(res.GetElementIndices())
		suite.Equal([]int64{0, 1, 2, 3}, res.GetElementIndices().GetData())
		suite.Equal([]int64{1, 2, 3, 4}, res.GetIds().GetIntId().GetData())
	})

	suite.Run("common_reduce_empty_first", func() {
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
		suite.NotNil(res.GetElementIndices())
		suite.Equal([]int64{5, 6}, res.GetElementIndices().GetData())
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

		reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1).WithGroupByField(101)
		searchReduce := &SearchGroupByReduce{}
		res, err := searchReduce.ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{data1, data2}, reduceInfo)
		suite.NoError(err)
		suite.NotNil(res.GetElementIndices())
		suite.Equal([]int64{10, 11}, res.GetElementIndices().GetData())
	})
}

func (suite *SearchReduceSuite) TestElementIndices_NoElementLevel() {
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
	suite.Nil(res.GetElementIndices())
}

func (suite *SearchReduceSuite) TestElementIndices_InconsistentWithData() {
	const (
		nq   = 1
		topk = 4
	)
	data1 := mock_segcore.GenSearchResultData(nq, topk,
		[]int64{1, 2}, []float32{-1.0, -2.0}, []int64{2})
	data1.ElementIndices = &schemapb.LongArray{Data: []int64{0, 1}}

	data2 := mock_segcore.GenSearchResultData(nq, topk,
		[]int64{3, 4}, []float32{-3.0, -4.0}, []int64{2})
	data2.ElementIndices = nil

	reduceInfo := reduce.NewReduceSearchResultInfo(nq, topk).WithGroupSize(1)
	searchReduce := &SearchCommonReduce{}
	_, err := searchReduce.ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{data1, data2}, reduceInfo)
	suite.Error(err)
	suite.Contains(err.Error(), "misses element indices")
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

	suite.Run("common_reduce_enforces_limit", func() {
		d1 := makeWideResult([]int64{1, 2, 3}, []float32{9, 7, 5})
		d2 := makeWideResult([]int64{4, 5, 6}, []float32{8, 6, 4})
		info := reduce.NewReduceSearchResultInfo(1, 6).WithGroupSize(1)
		_, err := (&SearchCommonReduce{}).ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{d1, d2}, info)
		suite.Require().Error(err)
		suite.ErrorIs(err, merr.ErrParameterInvalid)
	})

	suite.Run("groupby_enforces_limit", func() {
		d1 := makeWideResult([]int64{1, 2}, []float32{9, 7})
		d2 := makeWideResult([]int64{3, 4}, []float32{8, 6})
		d1.GroupByFieldValue = &schemapb.FieldData{FieldId: 201, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10, 20}}}}}}
		d2.GroupByFieldValue = &schemapb.FieldData{FieldId: 201, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{30, 40}}}}}}
		info := reduce.NewReduceSearchResultInfo(1, 4).WithGroupSize(1).WithGroupByField(201)
		_, err := (&SearchGroupByReduce{}).ReduceSearchResultData(context.TODO(), []*schemapb.SearchResultData{d1, d2}, info)
		suite.Require().Error(err)
		suite.ErrorIs(err, merr.ErrParameterInvalid)
	})

	suite.Run("single_result_shortcut_checks_result_data", func() {
		d1 := makeWideResult([]int64{1, 2, 3}, []float32{9, 7, 5})
		info := reduce.NewReduceSearchResultInfo(1, 3).WithGroupSize(1)
		_, err := ReduceSearchResults(context.TODO(), []*internalpb.SearchResults{{ResultData: d1}}, info)
		suite.Require().Error(err)
		suite.ErrorIs(err, merr.ErrParameterInvalid)
	})

	suite.Run("merge_internal_retrieve_returns_input_error", func() {
		makeRetrieve := func(ids []int64) *internalpb.RetrieveResults {
			vals := make([]string, len(ids))
			for i := range vals {
				vals[i] = strings.Repeat("w", 1000)
			}
			ts := make([]int64, len(ids))
			for i := range ts {
				ts[i] = int64(i + 1)
			}
			return &internalpb.RetrieveResults{
				Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
				FieldsData: []*schemapb.FieldData{
					{
						FieldId: 1, // common.TimeStampField
						Type:    schemapb.DataType_Int64,
						Field: &schemapb.FieldData_Scalars{
							Scalars: &schemapb.ScalarField{
								Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ts}},
							},
						},
					},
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
				},
			}
		}
		_, err := MergeInternalRetrieveResult(context.TODO(), []*internalpb.RetrieveResults{makeRetrieve([]int64{1, 2}), makeRetrieve([]int64{3, 4})}, NewMergeParam(4, nil, nil, reduce.IReduceNoOrder))
		suite.Require().Error(err)
		suite.ErrorIs(err, merr.ErrParameterInvalid)
		suite.Equal(merr.InputError, merr.GetErrorType(err))
	})
}

func TestSearchReduce(t *testing.T) {
	paramtable.Init()
	suite.Run(t, new(SearchReduceSuite))
}
