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

package frontend

import (
	"context"
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/highlight"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

type HighlightSuite struct{ suite.Suite }

func TestSearchHighlights(t *testing.T) { suite.Run(t, new(HighlightSuite)) }
func mockTest(t *testing.T, target any, rets ...any) *mockey.Mocker {
	m := mockey.Mock(target).Return(rets...).Build()
	t.Cleanup(func() { m.UnPatch() })
	return m
}

func mockTestTo(t *testing.T, target any, fn any) *mockey.Mocker {
	m := mockey.Mock(target).To(fn).Build()
	t.Cleanup(func() { m.UnPatch() })
	return m
}

func (s *HighlightSuite) TestLexicalHighlightOpZeroHitWithNonEmptyFieldsData() {
	op := &LexicalHighlighter{
		tasks: map[int64]*highlightTask{
			100: {
				HighlightTask: &querypb.HighlightTask{
					Texts:     []string{"target text"},
					FieldName: testVarCharField,
					FieldId:   100,
				},
				preTags:  [][]byte{[]byte(DefaultPreTag)},
				postTags: [][]byte{[]byte(DefaultPostTag)},
			},
		},
	}

	results, err := op.Apply(context.Background(), nil, &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       5,
			Topks:      []int64{0},
			FieldsData: []*schemapb.FieldData{
				{
					FieldId:   101,
					FieldName: "unrelated_field",
					Type:      schemapb.DataType_Int64,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{}},
							},
						},
					},
				},
			},
		},
	})
	s.NoError(err)
	s.Require().NotNil(results)

	result := results
	s.Empty(result.GetResults().GetHighlightResults())
}

func (s *HighlightSuite) TestLexicalHighlightOpNonZeroHitWithEmptyFieldsData() {
	op := &LexicalHighlighter{}
	_, err := op.Apply(context.Background(), nil, &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       1,
			Topks:      []int64{1},
			Ids:        testSearchResultIDs(1),
		},
	})
	s.Error(err)
	s.Contains(err.Error(), "field data is empty for non-empty search result")
}

func (s *HighlightSuite) TestSemanticHighlightOp() {
	ctx := context.Background()

	// Mock SemanticHighlight methods
	mockProcess := mockey.Mock((*highlight.SemanticHighlight).Process).To(
		func(h *highlight.SemanticHighlight, ctx context.Context, topks []int64, texts []string) ([][]string, [][]float32, error) {
			return [][]string{
					{"<em>highlighted</em> text 1"},
					{"<em>highlighted</em> text 2"},
					{"<em>highlighted</em> text 3"},
				}, [][]float32{
					{0.9},
					{0.8},
					{0.7},
				}, nil
		}).Build()
	defer mockProcess.UnPatch()

	mockFieldIDs := mockTestTo(s.T(), (*highlight.SemanticHighlight).FieldIDs, func(h *highlight.SemanticHighlight) []int64 {
		return []int64{101}
	})
	defer mockFieldIDs.UnPatch()

	mockGetFieldName := mockTestTo(s.T(), (*highlight.SemanticHighlight).GetFieldName, func(h *highlight.SemanticHighlight, id int64) string {
		return testVarCharField
	})
	defer mockGetFieldName.UnPatch()

	// Create operator
	op := &SemanticHighlighter{
		highlight: &highlight.SemanticHighlight{},
	}

	// Create search results with text data
	searchResults := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       3,
			Topks:      []int64{3},
			Ids:        testSearchResultIDs(1, 2, 3),
			FieldsData: []*schemapb.FieldData{
				{
					FieldId:   101,
					FieldName: testVarCharField,
					Type:      schemapb.DataType_VarChar,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_StringData{
								StringData: &schemapb.StringArray{
									Data: []string{"text 1", "text 2", "text 3"},
								},
							},
						},
					},
				},
			},
		},
	}

	// Run the operator
	results, err := op.Apply(ctx, nil, searchResults)
	s.NoError(err)
	s.NotNil(results)
	s.NotNil(results)

	// Verify results
	result := results
	s.NotNil(result.Results.HighlightResults)
	s.Len(result.Results.HighlightResults, 1)

	highlightResult := result.Results.HighlightResults[0]
	s.Equal(testVarCharField, highlightResult.FieldName)
	s.Len(highlightResult.Datas, 3)
	s.Equal([]string{"<em>highlighted</em> text 1"}, highlightResult.Datas[0].Fragments)
	s.Equal([]string{"<em>highlighted</em> text 2"}, highlightResult.Datas[1].Fragments)
	s.Equal([]string{"<em>highlighted</em> text 3"}, highlightResult.Datas[2].Fragments)
}

func (s *HighlightSuite) TestSemanticHighlightOpNullableStringAlignsRows() {
	ctx := context.Background()

	mockProcess := mockey.Mock((*highlight.SemanticHighlight).Process).To(
		func(h *highlight.SemanticHighlight, ctx context.Context, topks []int64, texts []string) ([][]string, [][]float32, error) {
			s.Equal([]int64{3}, topks)
			s.Equal([]string{"text 1", "", "text 3"}, texts)
			return [][]string{
					{"highlighted text 1"},
					{},
					{"highlighted text 3"},
				}, [][]float32{
					{0.9},
					{},
					{0.7},
				}, nil
		}).Build()
	defer mockProcess.UnPatch()

	mockFieldIDs := mockTest(s.T(), (*highlight.SemanticHighlight).FieldIDs, []int64{101})
	defer mockFieldIDs.UnPatch()

	mockGetFieldName := mockTest(s.T(), (*highlight.SemanticHighlight).GetFieldName, testVarCharField)
	defer mockGetFieldName.UnPatch()

	op := &SemanticHighlighter{
		highlight: &highlight.SemanticHighlight{},
	}

	searchResults := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       3,
			Topks:      []int64{3},
			Ids:        testSearchResultIDs(1, 2, 3),
			FieldsData: []*schemapb.FieldData{
				{
					FieldId:   101,
					FieldName: testVarCharField,
					Type:      schemapb.DataType_VarChar,
					ValidData: []bool{true, false, true},
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_StringData{
								StringData: &schemapb.StringArray{
									Data: []string{"text 1", "text 3"},
								},
							},
						},
					},
				},
			},
		},
	}

	results, err := op.Apply(ctx, nil, searchResults)
	s.NoError(err)
	s.Require().NotNil(results)

	result := results
	s.Require().Len(result.GetResults().GetHighlightResults(), 1)
	highlightResult := result.GetResults().GetHighlightResults()[0]
	// The fix under test is the row alignment feeding Process: the NULL row
	// materializes as "" at its own index, asserted on `texts` inside the mock
	// above. Here we only verify the per-row results survive alignment 1:1 —
	// the row-1 payload is whatever the mock returned, not a NULL-semantics
	// guarantee, so we assert positional pass-through across all three rows.
	s.Require().Len(highlightResult.GetDatas(), 3)
	s.Equal([]string{"highlighted text 1"}, highlightResult.GetDatas()[0].GetFragments())
	s.Equal([]string{}, highlightResult.GetDatas()[1].GetFragments())
	s.Equal([]string{"highlighted text 3"}, highlightResult.GetDatas()[2].GetFragments())
}

func (s *HighlightSuite) TestSemanticHighlightOpMissingField() {
	ctx := context.Background()

	// Mock FieldIDs to return field 999 (not in results)
	mockFieldIDs := mockTest(s.T(), (*highlight.SemanticHighlight).FieldIDs, []int64{999})
	defer mockFieldIDs.UnPatch()

	op := &SemanticHighlighter{
		highlight: &highlight.SemanticHighlight{},
	}

	// Create search results without the expected field
	searchResults := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       1,
			Topks:      []int64{1},
			Ids:        testSearchResultIDs(1),
			FieldsData: []*schemapb.FieldData{
				{
					FieldId:   101,
					FieldName: testVarCharField,
					Type:      schemapb.DataType_VarChar,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_StringData{
								StringData: &schemapb.StringArray{
									Data: []string{"text 1"},
								},
							},
						},
					},
				},
			},
		},
	}

	// Run the operator and expect error
	_, err := op.Apply(ctx, nil, searchResults)
	s.Error(err)
	s.Contains(err.Error(), "text field not in output field")
}

func (s *HighlightSuite) TestSemanticHighlightOpMultipleFields() {
	ctx := context.Background()

	// Use a counter to return different results for different calls
	callCount := 0
	mockProcess := mockey.Mock((*highlight.SemanticHighlight).Process).To(
		func(h *highlight.SemanticHighlight, ctx context.Context, topks []int64, texts []string) ([][]string, [][]float32, error) {
			callCount++
			return [][]string{
					{fmt.Sprintf("<em>highlighted</em> text field%d-1", callCount)},
					{fmt.Sprintf("<em>highlighted</em> text field%d-2", callCount)},
				}, [][]float32{
					{0.9},
					{0.8},
				}, nil
		}).Build()
	defer mockProcess.UnPatch()

	mockFieldIDs := mockTest(s.T(), (*highlight.SemanticHighlight).FieldIDs, []int64{101, 102})
	defer mockFieldIDs.UnPatch()

	mockGetFieldName := mockTestTo(s.T(), (*highlight.SemanticHighlight).GetFieldName, func(h *highlight.SemanticHighlight, id int64) string {
		if id == 101 {
			return "field1"
		}
		return "field2"
	})
	defer mockGetFieldName.UnPatch()

	op := &SemanticHighlighter{
		highlight: &highlight.SemanticHighlight{},
	}

	// Create search results with multiple text fields
	searchResults := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       2,
			Topks:      []int64{2},
			Ids:        testSearchResultIDs(1, 2),
			FieldsData: []*schemapb.FieldData{
				{
					FieldId:   101,
					FieldName: "field1",
					Type:      schemapb.DataType_VarChar,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_StringData{
								StringData: &schemapb.StringArray{
									Data: []string{"text 1", "text 2"},
								},
							},
						},
					},
				},
				{
					FieldId:   102,
					FieldName: "field2",
					Type:      schemapb.DataType_VarChar,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_StringData{
								StringData: &schemapb.StringArray{
									Data: []string{"another text 1", "another text 2"},
								},
							},
						},
					},
				},
			},
		},
	}

	// Run the operator
	results, err := op.Apply(ctx, nil, searchResults)
	s.NoError(err)
	s.NotNil(results)

	// Verify results
	result := results
	s.NotNil(result.Results.HighlightResults)
	s.Len(result.Results.HighlightResults, 2)

	// Verify first field
	s.Equal("field1", result.Results.HighlightResults[0].FieldName)
	s.Len(result.Results.HighlightResults[0].Datas, 2)

	// Verify second field
	s.Equal("field2", result.Results.HighlightResults[1].FieldName)
	s.Len(result.Results.HighlightResults[1].Datas, 2)
}

func (s *HighlightSuite) TestSemanticHighlightOpEmptyResults() {
	ctx := context.Background()

	// Mock Process to return empty results
	mockProcess := mockey.Mock((*highlight.SemanticHighlight).Process).To(
		func(h *highlight.SemanticHighlight, ctx context.Context, topks []int64, texts []string) ([][]string, [][]float32, error) {
			return [][]string{}, [][]float32{}, nil
		}).Build()
	defer mockProcess.UnPatch()

	mockFieldIDs := mockTest(s.T(), (*highlight.SemanticHighlight).FieldIDs, []int64{101})
	defer mockFieldIDs.UnPatch()

	mockGetFieldName := mockTestTo(s.T(), (*highlight.SemanticHighlight).GetFieldName, func(h *highlight.SemanticHighlight, id int64) string {
		return testVarCharField
	})
	defer mockGetFieldName.UnPatch()

	op := &SemanticHighlighter{
		highlight: &highlight.SemanticHighlight{},
	}

	// Create empty search results
	searchResults := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       0,
			Topks:      []int64{0},
			FieldsData: []*schemapb.FieldData{
				{
					FieldId:   101,
					FieldName: testVarCharField,
					Type:      schemapb.DataType_VarChar,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_StringData{
								StringData: &schemapb.StringArray{
									Data: []string{},
								},
							},
						},
					},
				},
			},
		},
	}

	// Run the operator
	results, err := op.Apply(ctx, nil, searchResults)
	s.NoError(err)
	s.NotNil(results)

	// Verify results
	result := results
	s.Empty(result.Results.HighlightResults)
}

func (s *HighlightSuite) TestSemanticHighlightOpZeroHitWithNonEmptyFieldsData() {
	ctx := context.Background()

	mockFieldIDs := mockTest(s.T(), (*highlight.SemanticHighlight).FieldIDs, []int64{999})
	defer mockFieldIDs.UnPatch()

	op := &SemanticHighlighter{
		highlight: &highlight.SemanticHighlight{},
	}

	searchResults := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       5,
			Topks:      []int64{0},
			FieldsData: []*schemapb.FieldData{
				{
					FieldId:   101,
					FieldName: testVarCharField,
					Type:      schemapb.DataType_VarChar,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_StringData{
								StringData: &schemapb.StringArray{Data: []string{}},
							},
						},
					},
				},
			},
		},
	}

	results, err := op.Apply(ctx, nil, searchResults)
	s.NoError(err)
	s.Require().NotNil(results)

	result := results
	s.Empty(result.GetResults().GetHighlightResults())
}

func (s *HighlightSuite) TestSemanticHighlightOpNonZeroHitWithEmptyFieldsData() {
	op := &SemanticHighlighter{
		highlight: &highlight.SemanticHighlight{},
	}

	_, err := op.Apply(context.Background(), nil, &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       1,
			Topks:      []int64{1},
			Ids:        testSearchResultIDs(1),
		},
	})
	s.Error(err)
	s.Contains(err.Error(), "field data is empty for non-empty search result")
}

func (s *HighlightSuite) TestSemanticHighlightOpDynamicField() {
	ctx := context.Background()

	// Mock SemanticHighlight methods for schema fields
	mockProcess := mockey.Mock((*highlight.SemanticHighlight).Process).To(
		func(h *highlight.SemanticHighlight, ctx context.Context, topks []int64, texts []string) ([][]string, [][]float32, error) {
			return [][]string{
					{"<em>dynamic</em> content 1"},
					{"<em>dynamic</em> content 2"},
				}, [][]float32{
					{0.95},
					{0.85},
				}, nil
		}).Build()
	defer mockProcess.UnPatch()

	mockFieldIDs := mockTest(s.T(), (*highlight.SemanticHighlight).FieldIDs, []int64{})
	defer mockFieldIDs.UnPatch()

	mockHasDynamicFields := mockTest(s.T(), (*highlight.SemanticHighlight).HasDynamicFields, true)
	defer mockHasDynamicFields.UnPatch()

	mockDynamicFieldNames := mockTest(s.T(), (*highlight.SemanticHighlight).DynamicFieldNames, []string{"dyn_content"})
	defer mockDynamicFieldNames.UnPatch()

	mockDynamicFieldID := mockTest(s.T(), (*highlight.SemanticHighlight).DynamicFieldID, int64(102))
	defer mockDynamicFieldID.UnPatch()

	// Create operator
	op := &SemanticHighlighter{
		highlight: &highlight.SemanticHighlight{},
	}

	// Create search results with $meta JSON field data
	searchResults := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       2,
			Topks:      []int64{2},
			Ids:        testSearchResultIDs(1, 2),
			Scores:     []float32{0.9, 0.8},
			FieldsData: []*schemapb.FieldData{
				{
					FieldId:   102,
					FieldName: "$meta",
					Type:      schemapb.DataType_JSON,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_JsonData{
								JsonData: &schemapb.JSONArray{
									Data: [][]byte{
										[]byte(`{"dyn_content": "dynamic content 1"}`),
										[]byte(`{"dyn_content": "dynamic content 2"}`),
									},
								},
							},
						},
					},
				},
			},
		},
	}

	// Run the operator
	results, err := op.Apply(ctx, nil, searchResults)
	s.NoError(err)
	s.NotNil(results)

	// Verify results
	result := results
	s.NotNil(result.Results.HighlightResults)
	s.Len(result.Results.HighlightResults, 1)

	highlightResult := result.Results.HighlightResults[0]
	s.Equal("dyn_content", highlightResult.FieldName)
	s.Len(highlightResult.Datas, 2)
	s.Equal([]string{"<em>dynamic</em> content 1"}, highlightResult.Datas[0].Fragments)
	s.Equal([]string{"<em>dynamic</em> content 2"}, highlightResult.Datas[1].Fragments)
}

func (s *HighlightSuite) TestSemanticHighlightOpMixedFields() {
	ctx := context.Background()

	// Track calls to distinguish schema field vs dynamic field processing
	callCount := 0
	mockProcess := mockey.Mock((*highlight.SemanticHighlight).Process).To(
		func(h *highlight.SemanticHighlight, ctx context.Context, topks []int64, texts []string) ([][]string, [][]float32, error) {
			callCount++
			if callCount == 1 {
				// Schema field
				return [][]string{{"<em>schema</em> text"}}, [][]float32{{0.95}}, nil
			}
			// Dynamic field
			return [][]string{{"<em>dynamic</em> text"}}, [][]float32{{0.90}}, nil
		}).Build()
	defer mockProcess.UnPatch()

	mockFieldIDs := mockTest(s.T(), (*highlight.SemanticHighlight).FieldIDs, []int64{101})
	defer mockFieldIDs.UnPatch()

	mockGetFieldName := mockTest(s.T(), (*highlight.SemanticHighlight).GetFieldName, testVarCharField)
	defer mockGetFieldName.UnPatch()

	mockHasDynamicFields := mockTest(s.T(), (*highlight.SemanticHighlight).HasDynamicFields, true)
	defer mockHasDynamicFields.UnPatch()

	mockDynamicFieldNames := mockTest(s.T(), (*highlight.SemanticHighlight).DynamicFieldNames, []string{"dyn_content"})
	defer mockDynamicFieldNames.UnPatch()

	mockDynamicFieldID := mockTest(s.T(), (*highlight.SemanticHighlight).DynamicFieldID, int64(102))
	defer mockDynamicFieldID.UnPatch()

	// Create operator
	op := &SemanticHighlighter{
		highlight: &highlight.SemanticHighlight{},
	}

	// Create search results with both schema field and $meta JSON field
	searchResults := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       1,
			Topks:      []int64{1},
			Ids:        testSearchResultIDs(1),
			Scores:     []float32{0.9},
			FieldsData: []*schemapb.FieldData{
				{
					FieldId:   101,
					FieldName: testVarCharField,
					Type:      schemapb.DataType_VarChar,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_StringData{
								StringData: &schemapb.StringArray{
									Data: []string{"schema text"},
								},
							},
						},
					},
				},
				{
					FieldId:   102,
					FieldName: "$meta",
					Type:      schemapb.DataType_JSON,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_JsonData{
								JsonData: &schemapb.JSONArray{
									Data: [][]byte{
										[]byte(`{"dyn_content": "dynamic text"}`),
									},
								},
							},
						},
					},
				},
			},
		},
	}

	// Run the operator
	results, err := op.Apply(ctx, nil, searchResults)
	s.NoError(err)
	s.NotNil(results)

	// Verify results
	result := results
	s.NotNil(result.Results.HighlightResults)
	s.Len(result.Results.HighlightResults, 2)

	// Schema field result
	s.Equal(testVarCharField, result.Results.HighlightResults[0].FieldName)
	s.Equal([]string{"<em>schema</em> text"}, result.Results.HighlightResults[0].Datas[0].Fragments)

	// Dynamic field result
	s.Equal("dyn_content", result.Results.HighlightResults[1].FieldName)
	s.Equal([]string{"<em>dynamic</em> text"}, result.Results.HighlightResults[1].Datas[0].Fragments)
}

func (s *HighlightSuite) TestSemanticHighlightOpDynamicFieldRowCountMismatch() {
	ctx := context.Background()

	mockProcess := mockey.Mock((*highlight.SemanticHighlight).Process).To(
		func(h *highlight.SemanticHighlight, ctx context.Context, topks []int64, texts []string) ([][]string, [][]float32, error) {
			s.Fail("Process must not be called with a row-count mismatch")
			return nil, nil, nil
		}).Build()
	defer mockProcess.UnPatch()

	mockFieldIDs := mockTest(s.T(), (*highlight.SemanticHighlight).FieldIDs, []int64{})
	defer mockFieldIDs.UnPatch()

	mockHasDynamicFields := mockTest(s.T(), (*highlight.SemanticHighlight).HasDynamicFields, true)
	defer mockHasDynamicFields.UnPatch()

	mockDynamicFieldNames := mockTest(s.T(), (*highlight.SemanticHighlight).DynamicFieldNames, []string{"dyn_content"})
	defer mockDynamicFieldNames.UnPatch()

	mockDynamicFieldID := mockTest(s.T(), (*highlight.SemanticHighlight).DynamicFieldID, int64(102))
	defer mockDynamicFieldID.UnPatch()

	op := &SemanticHighlighter{
		highlight: &highlight.SemanticHighlight{},
	}

	// Topks says 3 hits, $meta carries only 2 rows.
	searchResults := &milvuspb.SearchResults{
		Results: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       3,
			Topks:      []int64{3},
			Ids:        testSearchResultIDs(1, 2, 3),
			Scores:     []float32{0.9, 0.8, 0.7},
			FieldsData: []*schemapb.FieldData{
				{
					FieldId:   102,
					FieldName: "$meta",
					Type:      schemapb.DataType_JSON,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_JsonData{
								JsonData: &schemapb.JSONArray{
									Data: [][]byte{
										[]byte(`{"dyn_content": "dynamic content 1"}`),
										[]byte(`{"dyn_content": "dynamic content 2"}`),
									},
								},
							},
						},
					},
				},
			},
		},
	}

	results, err := op.Apply(ctx, nil, searchResults)
	s.Error(err)
	s.Nil(results)
	s.Contains(err.Error(), "dynamic field dyn_content has 2 rows, expected 3")
}
