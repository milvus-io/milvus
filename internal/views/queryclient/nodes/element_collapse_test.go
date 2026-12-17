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
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (s *SearchNodeSuite) collapse(r *milvuspb.SearchResults, metric string, config frame.ElementCollapseSpec) ([]*schemapb.SearchResultData, error) {
	var b dag.Builder
	input := dag.AddInput[*frame.SearchFrame](&b, "candidates")
	output := dag.Add(&b, ElementCollapseNode("collapse", input, []frame.HybridSubSearchInfo{{Collapse: config}}))
	f := &frame.SearchFrame{Results: []*schemapb.SearchResultData{r.GetResults()}, SearchLayout: frame.SearchLayout{Scores: []frame.ScoreInfo{{MetricType: metric}}}}
	out, err := run(s.T(), &b, input.Bind(f), output)
	if err != nil {
		return nil, err
	}
	return out.Results, nil
}

func (s *SearchNodeSuite) TestElementBestCollapseOp_CollapsesElementLevelResultsByRowID() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       4,
			Topks:      []int64{4},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 1, 2, 3}},
				},
			},
			Scores:         []float32{0.72, 0.85, 0.60, 0.95},
			Distances:      []float32{7.2, 8.5, 6.0, 9.5},
			ElementIndices: &schemapb.LongArray{Data: []int64{0, 3, 1, 0}},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "value",
					FieldId:   101,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{10, 30, 20, 90}},
							},
						},
					},
				},
			},
			AllSearchCount: 4,
		},
	}

	var config frame.ElementCollapseSpec
	out, err := s.collapse(input, "IP", config)
	s.Require().NoError(err)

	results := out
	s.Require().Len(results, 1)
	result := results[0]

	s.Nil(result.GetElementIndices())
	s.Equal(int64(1), result.GetNumQueries())
	s.Equal(int64(3), result.GetTopK())
	s.Equal([]int64{3}, result.GetTopks())
	s.Equal([]int64{3, 1, 2}, result.GetIds().GetIntId().GetData())
	s.Equal([]float32{0.95, 0.85, 0.60}, result.GetScores())
	s.Equal([]float32{9.5, 8.5, 6.0}, result.GetDistances())
	s.Equal([]int64{90, 30, 20}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	s.Equal(int64(4), result.GetAllSearchCount())
}

func (s *SearchNodeSuite) TestElementBestCollapseOp_CollapsesEachQueryChunkIndependently() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 2,
			TopK:       3,
			Topks:      []int64{3, 3},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 1, 2, 1, 2, 2}},
				},
			},
			Scores:         []float32{0.30, 0.90, 0.70, 0.80, 0.20, 0.60},
			ElementIndices: &schemapb.LongArray{Data: []int64{0, 2, 0, 1, 0, 3}},
			FieldsData: []*schemapb.FieldData{
				{
					Type:      schemapb.DataType_Int64,
					FieldName: "value",
					FieldId:   101,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{10, 11, 20, 30, 40, 41}},
							},
						},
					},
				},
			},
		},
	}

	var config frame.ElementCollapseSpec
	out, err := s.collapse(input, "IP", config)
	s.Require().NoError(err)

	results := out
	result := results[0]

	s.Nil(result.GetElementIndices())
	s.Equal(int64(2), result.GetNumQueries())
	s.Equal(int64(2), result.GetTopK())
	s.Equal([]int64{2, 2}, result.GetTopks())
	s.Equal([]int64{1, 2, 1, 2}, result.GetIds().GetIntId().GetData())
	s.Equal([]float32{0.90, 0.70, 0.80, 0.60}, result.GetScores())
	s.Equal([]int64{11, 20, 30, 41}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
}

func (s *SearchNodeSuite) TestElementBestCollapseOp_CollapsesStringPrimaryKeys() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       3,
			Topks:      []int64{3},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_StrId{
					StrId: &schemapb.StringArray{Data: []string{"row-a", "row-a", "row-b"}},
				},
			},
			Scores:         []float32{0.10, 0.60, 0.40},
			ElementIndices: &schemapb.LongArray{Data: []int64{0, 2, 1}},
		},
	}

	var config frame.ElementCollapseSpec
	out, err := s.collapse(input, "IP", config)
	s.Require().NoError(err)

	results := out
	result := results[0]

	s.Nil(result.GetElementIndices())
	s.Equal([]string{"row-a", "row-b"}, result.GetIds().GetStrId().GetData())
	s.Equal([]float32{0.60, 0.40}, result.GetScores())
}

func (s *SearchNodeSuite) TestElementBestCollapseOp_PassesRowLevelResultsThrough() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       2,
			Topks:      []int64{2},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{10, 20}},
				},
			},
			Scores: []float32{0.90, 0.80},
		},
	}

	var config frame.ElementCollapseSpec
	out, err := s.collapse(input, "", config)
	s.Require().NoError(err)

	results := out
	s.Require().Len(results, 1)
	s.Same(input.Results, results[0])
}

func (s *SearchNodeSuite) TestElementBestCollapseOp_AllowsEmptyElementLevelResultWithoutMetric() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries:     1,
			TopK:           0,
			Topks:          []int64{0},
			ElementIndices: &schemapb.LongArray{},
			AllSearchCount: 10,
		},
	}

	tests := []struct {
		name   string
		config frame.ElementCollapseSpec
	}{
		{name: "default max"},
		{name: "topk sum", config: frame.ElementCollapseSpec{Strategy: frame.ElementCollapseTopKSum, TopK: 2}},
	}
	for _, test := range tests {
		s.Run(test.name, func() {
			var config frame.ElementCollapseSpec
			if test.config.Strategy != "" {
				config = test.config
			}
			out, err := s.collapse(input, "", config)
			s.Require().NoError(err)

			results := out
			result := results[0]

			s.Nil(result.GetElementIndices())
			s.Equal(int64(1), result.GetNumQueries())
			s.Equal(int64(0), result.GetTopK())
			s.Equal([]int64{0}, result.GetTopks())
			s.Empty(result.GetScores())
			s.Equal(int64(10), result.GetAllSearchCount())
		})
	}
}

func (s *SearchNodeSuite) TestElementBestCollapseOp_DeduplicatesEqualScoreElementsByRowID() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       3,
			Topks:      []int64{3},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 1, 2}},
				},
			},
			Scores:         []float32{0.50, 0.50, 0.40},
			ElementIndices: &schemapb.LongArray{Data: []int64{0, 1, 0}},
		},
	}

	var config frame.ElementCollapseSpec
	out, err := s.collapse(input, "IP", config)
	s.Require().NoError(err)

	results := out
	result := results[0]

	s.Nil(result.GetElementIndices())
	s.Equal([]int64{1, 2}, result.GetIds().GetIntId().GetData())
	s.Equal([]float32{0.50, 0.40}, result.GetScores())
}

func (s *SearchNodeSuite) TestElementBestCollapseOp_UsesMetricDirection() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       3,
			Topks:      []int64{3},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 1, 2}},
				},
			},
			Scores:         []float32{0.8, 0.2, 0.5},
			ElementIndices: &schemapb.LongArray{Data: []int64{0, 3, 1}},
		},
	}

	var config frame.ElementCollapseSpec
	out, err := s.collapse(input, "L2", config)
	s.Require().NoError(err)

	results := out
	result := results[0]

	s.Nil(result.GetElementIndices())
	s.Equal([]int64{1, 2}, result.GetIds().GetIntId().GetData())
	s.Equal([]float32{0.2, 0.5}, result.GetScores())
}

func (s *SearchNodeSuite) TestElementBestCollapseOp_UsesConfiguredCollapseStrategies() {
	makeInput := func() *milvuspb.SearchResults {
		return &milvuspb.SearchResults{
			Status: merr.Success(),
			Results: &schemapb.SearchResultData{
				NumQueries: 1,
				TopK:       6,
				Topks:      []int64{6},
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{Data: []int64{1, 1, 1, 2, 2, 3}},
					},
				},
				Scores:         []float32{0.9, 0.6, 0.3, 0.5, 0.1, 0.55},
				Distances:      []float32{0.9, 0.6, 0.3, 0.5, 0.1, 0.55},
				ElementIndices: &schemapb.LongArray{Data: []int64{0, 1, 2, 0, 1, 0}},
			},
		}
	}

	tests := []struct {
		name           string
		config         frame.ElementCollapseSpec
		expectedIDs    []int64
		expectedScores []float32
		expectedDists  []float32
	}{
		{
			name:           "sum",
			config:         frame.ElementCollapseSpec{Strategy: frame.ElementCollapseSum},
			expectedIDs:    []int64{1, 2, 3},
			expectedScores: []float32{1.8, 0.6, 0.55},
			expectedDists:  []float32{0.9, 0.5, 0.55},
		},
		{
			name:           "avg",
			config:         frame.ElementCollapseSpec{Strategy: frame.ElementCollapseAvg},
			expectedIDs:    []int64{1, 3, 2},
			expectedScores: []float32{0.6, 0.55, 0.3},
			expectedDists:  []float32{0.9, 0.55, 0.5},
		},
		{
			name:           "topk_sum",
			config:         frame.ElementCollapseSpec{Strategy: frame.ElementCollapseTopKSum, TopK: 2},
			expectedIDs:    []int64{1, 2, 3},
			expectedScores: []float32{1.5, 0.6, 0.55},
			expectedDists:  []float32{0.9, 0.5, 0.55},
		},
		{
			name:           "topk_avg",
			config:         frame.ElementCollapseSpec{Strategy: frame.ElementCollapseTopKAvg, TopK: 2},
			expectedIDs:    []int64{1, 3, 2},
			expectedScores: []float32{0.75, 0.55, 0.3},
			expectedDists:  []float32{0.9, 0.55, 0.5},
		},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			config := test.config
			out, err := s.collapse(makeInput(), "IP", config)
			s.Require().NoError(err)

			result := out[0]
			s.Nil(result.GetElementIndices())
			s.Equal(test.expectedIDs, result.GetIds().GetIntId().GetData())
			s.InDeltaSlice(test.expectedScores, result.GetScores(), 0.00001)
			s.InDeltaSlice(test.expectedDists, result.GetDistances(), 0.00001)
		})
	}
}

func (s *SearchNodeSuite) TestElementBestCollapseOp_RejectsSumCollapseForNegativeMetrics() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       2,
			Topks:      []int64{2},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1, 1}},
				},
			},
			Scores:         []float32{0.8, 0.2},
			ElementIndices: &schemapb.LongArray{Data: []int64{0, 1}},
		},
	}
	config := frame.ElementCollapseSpec{Strategy: frame.ElementCollapseTopKSum, TopK: 2}

	_, err := s.collapse(input, "L2", config)

	s.Require().Error(err)
	s.ErrorIs(err, merr.ErrParameterInvalid)
	s.Contains(err.Error(), "only supported for positively related metrics")
}

func (s *SearchNodeSuite) TestElementBestCollapseOp_RejectsSumCollapseForNegativeMetricsWithEmptyResult() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries:     1,
			TopK:           0,
			Topks:          []int64{0},
			ElementIndices: &schemapb.LongArray{},
		},
	}
	config := frame.ElementCollapseSpec{Strategy: frame.ElementCollapseTopKSum, TopK: 2}

	_, err := s.collapse(input, "L2", config)

	s.Require().Error(err)
	s.ErrorIs(err, merr.ErrParameterInvalid)
	s.Contains(err.Error(), "only supported for positively related metrics")
}

func (s *SearchNodeSuite) TestElementLevelHybridPreservesNativeKeys() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       3,
			Topks:      []int64{3},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{10, 10, 20}},
				},
			},
			Scores:         []float32{0.8, 0.9, 0.7},
			ElementIndices: &schemapb.LongArray{Data: []int64{0, 2, 1}},
			GroupByFieldValues: []*schemapb.FieldData{{
				FieldId:   100,
				FieldName: "pk",
				Type:      schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10, 10, 20}}},
				}},
			}},
		},
	}

	prepared, err := normalizeElementLevelHybridResult(input.Results)
	s.Require().NoError(err)
	s.Same(input.Results, prepared)
	s.Equal([]int64{10, 10, 20}, prepared.GetIds().GetIntId().GetData())
	s.Equal([]int64{0, 2, 1}, prepared.GetElementIndices().GetData())
	s.Require().Len(prepared.GetGroupByFieldValues(), 1)
	s.Equal([]int64{10, 10, 20}, prepared.GetGroupByFieldValues()[0].GetScalars().GetLongData().GetData())

	empty := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       0,
			Topks:      []int64{0},
		},
	}
	normalizedEmpty, err := normalizeElementLevelHybridResult(empty.Results)
	s.Require().NoError(err)
	s.NotSame(empty.Results, normalizedEmpty)
	s.NotNil(normalizedEmpty.GetElementIndices())
	s.Empty(normalizedEmpty.GetElementIndices().GetData())

	emptyWithIdentity := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries:     1,
			Topks:          []int64{0},
			ElementIndices: &schemapb.LongArray{},
		},
	}
	normalizedEmpty, err = normalizeElementLevelHybridResult(emptyWithIdentity.Results)
	s.Require().NoError(err)
	s.Same(emptyWithIdentity.Results, normalizedEmpty)

	_, err = normalizeElementLevelHybridResult(&schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       1,
		Topks:      []int64{1},
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{10}},
			},
		},
		Scores: []float32{0.8},
	})
	s.Require().Error(err)
	s.Contains(err.Error(), "missing element_indices")
}

func (s *SearchNodeSuite) TestElementBestCollapseOp_RejectsEmptyMetricForElementLevelResult() {
	input := &milvuspb.SearchResults{
		Status: merr.Success(),
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       1,
			Topks:      []int64{1},
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{Data: []int64{1}},
				},
			},
			Scores:         []float32{0.8},
			ElementIndices: &schemapb.LongArray{Data: []int64{0}},
		},
	}

	var config frame.ElementCollapseSpec
	_, err := s.collapse(input, "", config)
	s.Error(err)
	s.Contains(err.Error(), "missing metric type")
}
