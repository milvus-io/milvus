// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package queryclient

import (
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type queryPage struct {
	limit, offset int64
	reduceType    reduce.IReduceType
}

func reduceQueryPage(ctx context.Context, results []*internalpb.RetrieveResults, page *queryPage) (*milvuspb.QueryResults, error) {
	p, err := NewQueryPipeline(scanFixtureSchema(), page.limit, page.offset, page.reduceType, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		return nil, err
	}
	return p.Execute(ctx, results)
}

func TestQueryPageReduction(t *testing.T) {
	t.Run("test reduceQueryPage", func(t *testing.T) {
		const (
			Dim                  = 8
			Int64FieldName       = "Int64Field"
			FloatVectorFieldName = "FloatVectorField"
			Int64FieldID         = common.StartOfUserFieldID + 1
			FloatVectorFieldID   = common.StartOfUserFieldID + 2
		)
		Int64Array := []int64{11, 22}
		FloatVector := []float32{1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 11.0, 22.0, 33.0, 44.0, 55.0, 66.0, 77.0, 88.0}

		vectorField := func(values []float32) *schemapb.FieldData {
			return &schemapb.FieldData{
				FieldName: FloatVectorFieldName, FieldId: FloatVectorFieldID, Type: schemapb.DataType_FloatVector,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
					Dim: Dim, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: values}},
				}},
			}
		}
		fields := func() []*schemapb.FieldData {
			return []*schemapb.FieldData{makeTestInt64Field(Int64FieldID, Int64FieldName, Int64Array), vectorField(FloatVector)}
		}
		fieldDataArray1, fieldDataArray2 := fields(), fields()

		t.Run("test nil results", func(t *testing.T) {
			ret, err := reduceQueryPage(t.Context(), nil, &queryPage{})
			assert.NoError(t, err)
			assert.Empty(t, ret.GetFieldsData())
		})

		t.Run("test merge", func(t *testing.T) {
			r1 := &internalpb.RetrieveResults{
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{1, 3},
						},
					},
				},
				FieldsData: fieldDataArray1,
			}
			r2 := &internalpb.RetrieveResults{
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{2, 4},
						},
					},
				},
				FieldsData: fieldDataArray2,
			}

			resultFloat := []float32{
				1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0,
				1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0,
				11.0, 22.0, 33.0, 44.0, 55.0, 66.0, 77.0, 88.0,
				11.0, 22.0, 33.0, 44.0, 55.0, 66.0, 77.0, 88.0,
			}

			t.Run("test limited", func(t *testing.T) {
				tests := []struct {
					description string
					limit       int64
				}{
					{"limit 1", 1},
					{"limit 2", 2},
					{"limit 3", 3},
					{"limit 4", 4},
				}
				resultField0 := []int64{11, 11, 22, 22}
				for _, test := range tests {
					t.Run(test.description, func(t *testing.T) {
						result, err := reduceQueryPage(t.Context(), []*internalpb.RetrieveResults{r1, r2}, &queryPage{limit: test.limit})
						assert.Equal(t, 2, len(result.GetFieldsData()))
						assert.Equal(t, resultField0[0:test.limit], result.GetFieldsData()[0].GetScalars().GetLongData().Data)
						assert.InDeltaSlice(t, resultFloat[0:test.limit*Dim], result.FieldsData[1].GetVectors().GetFloatVector().Data, 10e-10)
						assert.NoError(t, err)
					})
				}
			})

			t.Run("unlimited plain pages do not apply the post-process wire check", func(t *testing.T) {
				ids := []int64{1, 2, 3}
				input := &internalpb.RetrieveResults{Ids: makeTestIntIDs(ids), FieldsData: []*schemapb.FieldData{makeTestInt64Field(Int64FieldID, Int64FieldName, ids)}}
				result, err := reduceQueryPage(t.Context(), []*internalpb.RetrieveResults{input}, &queryPage{limit: typeutil.Unlimited})
				require.NoError(t, err)
				require.Equal(t, ids, result.FieldsData[0].GetScalars().GetLongData().Data)
			})
			t.Run("test offset", func(t *testing.T) {
				tests := []struct {
					description string
					offset      int64
				}{
					{"offset 0", 0},
					{"offset 1", 1},
					{"offset 2", 2},
					{"offset 3", 3},
				}
				resultField0 := []int64{11, 11, 22, 22}
				for _, test := range tests {
					t.Run(test.description, func(t *testing.T) {
						result, err := reduceQueryPage(t.Context(), []*internalpb.RetrieveResults{r1, r2}, &queryPage{limit: 1, offset: test.offset})
						assert.NoError(t, err)
						assert.Equal(t, 2, len(result.GetFieldsData()))
						assert.Equal(t, resultField0[test.offset:test.offset+1], result.GetFieldsData()[0].GetScalars().GetLongData().Data)
						assert.InDeltaSlice(t, resultFloat[test.offset*Dim:(test.offset+1)*Dim], result.FieldsData[1].GetVectors().GetFloatVector().Data, 10e-10)
					})
				}
			})

			t.Run("test stop reduce for best for limit", func(t *testing.T) {
				r1.HasMoreResult = true
				r2.HasMoreResult = false
				result, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryPage{limit: 2, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))
				assert.Equal(t, []int64{11, 11}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
				len := len(result.GetFieldsData()[0].GetScalars().GetLongData().Data)
				assert.InDeltaSlice(t, resultFloat[0:(len)*Dim], result.FieldsData[1].GetVectors().GetFloatVector().Data, 10e-10)
			})

			t.Run("test stop reduce for best for limit and offset", func(t *testing.T) {
				r1.HasMoreResult = true
				r2.HasMoreResult = true
				result, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryPage{limit: 1, offset: 1, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))
				assert.Equal(t, []int64{11}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
			})

			t.Run("test stop reduce for best for limit and offset", func(t *testing.T) {
				r1.HasMoreResult = false
				r2.HasMoreResult = true
				result, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryPage{limit: 2, offset: 1, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))

				// A drain can supply more rows than the final page.
				assert.Equal(t, []int64{11, 22}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
			})

			t.Run("test stop reduce for best for unlimited set", func(t *testing.T) {
				r1.HasMoreResult = false
				r2.HasMoreResult = false
				result, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryPage{limit: typeutil.Unlimited, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))
				assert.Equal(t, []int64{11, 11, 22, 22}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
				len := len(result.GetFieldsData()[0].GetScalars().GetLongData().Data)
				assert.InDeltaSlice(t, resultFloat[0:(len)*Dim], result.FieldsData[1].GetVectors().GetFloatVector().Data, 10e-10)
			})

			t.Run("test stop reduce for best for unlimited set amd offset", func(t *testing.T) {
				result, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryPage{limit: typeutil.Unlimited, offset: 3, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))
				assert.Equal(t, []int64{22}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
			})
			t.Run("test iterator without setting reduce stop for best", func(t *testing.T) {
				r1.HasMoreResult = true
				r2.HasMoreResult = true
				result, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryPage{limit: 1, reduceType: reduce.IReduceInOrder})
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()))
				assert.Equal(t, []int64{11}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
			})
		})

		t.Run("test SelectMinPK with pk equals MaxInt64 and firstInt true", func(t *testing.T) {
			maxInt64PK := int64(math.MaxInt64)
			fieldDataMaxPK := makeTestInt64Field(Int64FieldID, Int64FieldName, []int64{maxInt64PK})
			vectorDataMaxPK := vectorField(FloatVector[:Dim])

			// Create result with MaxInt64 as the first PK to trigger pk == minIntPK && firstInt condition
			// Only the first result has data with pk = maxInt64PK
			rMaxPK := &internalpb.RetrieveResults{
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{maxInt64PK},
						},
					},
				},
				FieldsData:    []*schemapb.FieldData{fieldDataMaxPK, vectorDataMaxPK},
				HasMoreResult: false,
			}

			// Create a second result with no data (empty result)
			rEmpty := &internalpb.RetrieveResults{
				Ids: &schemapb.IDs{
					IdField: &schemapb.IDs_IntId{
						IntId: &schemapb.LongArray{
							Data: []int64{},
						},
					},
				},
				FieldsData:    []*schemapb.FieldData{},
				HasMoreResult: false,
			}

			// Test with MaxInt64 first to ensure it's handled correctly when pk == minIntPK && firstInt
			// The reduced result should include the maxInt64PK result
			result, err := reduceQueryPage(t.Context(),
				[]*internalpb.RetrieveResults{rMaxPK, rEmpty},
				&queryPage{limit: typeutil.Unlimited})
			assert.NoError(t, err)
			assert.Equal(t, 2, len(result.GetFieldsData()))
			// Should include the maxInt64PK result
			assert.Equal(t, []int64{maxInt64PK}, result.GetFieldsData()[0].GetScalars().GetLongData().Data)
		})

		t.Run("test element-level reduce", func(t *testing.T) {
			// Helper to create element-level retrieve result
			makeElementLevelResult := func(pks []int64, elemIndices [][]int32) *internalpb.RetrieveResults {
				elemIdxList := make([]*internalpb.ElementIndices, len(elemIndices))
				for i, indices := range elemIndices {
					elemIdxList[i] = &internalpb.ElementIndices{Indices: indices}
				}
				return &internalpb.RetrieveResults{
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{Data: pks},
						},
					},
					FieldsData: []*schemapb.FieldData{
						makeTestInt64Field(Int64FieldID, Int64FieldName, pks),
					},
					ElementLevel:   true,
					ElementIndices: elemIdxList,
				}
			}

			t.Run("basic element-level merge", func(t *testing.T) {
				r1 := makeElementLevelResult([]int64{1, 3}, [][]int32{{0, 1}, {2}})
				r2 := makeElementLevelResult([]int64{2, 4}, [][]int32{{0}, {1, 2}})
				result, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryPage{limit: typeutil.Unlimited})
				assert.NoError(t, err)
				assert.Equal(t, 4, len(result.GetElementIndices()))
				// Verify element_indices are converted to int64
				assert.Equal(t, []int64{0, 1}, result.GetElementIndices()[0].GetIndices().GetData())
				assert.Equal(t, []int64{0}, result.GetElementIndices()[1].GetIndices().GetData())
				assert.Equal(t, []int64{2}, result.GetElementIndices()[2].GetIndices().GetData())
				assert.Equal(t, []int64{1, 2}, result.GetElementIndices()[3].GetIndices().GetData())
			})

			t.Run("element-level limit counts elements not docs", func(t *testing.T) {
				// doc1 has 3 elements, doc2 has 2 elements
				r := makeElementLevelResult([]int64{1, 2}, [][]int32{{0, 1, 2}, {0, 1}})
				result, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r},
					&queryPage{limit: 3}) // limit=3 elements
				assert.NoError(t, err)
				// Should get doc1 (3 elements) only
				assert.Equal(t, 1, len(result.GetFieldsData()[0].GetScalars().GetLongData().GetData()))
				assert.Equal(t, int64(1), result.GetFieldsData()[0].GetScalars().GetLongData().GetData()[0])
				assert.Equal(t, 1, len(result.GetElementIndices()))
			})

			t.Run("element-level limit allows partial fill", func(t *testing.T) {
				// doc1 has 2 elements, doc2 has 2 elements
				r := makeElementLevelResult([]int64{1, 2}, [][]int32{{0, 1}, {0, 1}})
				result, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r},
					&queryPage{limit: 3}) // limit=3 elements
				assert.NoError(t, err)
				// Behavior: process docs while availableCount < limit
				// doc1 (2 elements): 0 < 3, process, count=2
				// doc2 (2 elements): 2 < 3, process, count=4
				// Both docs are included because the check is done before processing each doc
				assert.Equal(t, 2, len(result.GetFieldsData()[0].GetScalars().GetLongData().GetData()))
			})

			t.Run("element-level with offset", func(t *testing.T) {
				r := makeElementLevelResult([]int64{1, 2, 3}, [][]int32{{0}, {1}, {2}})
				result, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r},
					&queryPage{limit: 2, offset: 1}) // skip 1 doc, get 2 docs
				assert.NoError(t, err)
				assert.Equal(t, 2, len(result.GetFieldsData()[0].GetScalars().GetLongData().GetData()))
				assert.Equal(t, []int64{2, 3}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
			})

			t.Run("element-level offset should skip by element count not doc count", func(t *testing.T) {
				// Doc layout:
				//   pk=1: 3 elements [0,1,2]
				//   pk=2: 2 elements [0,1]
				//   pk=3: 1 element  [0]
				// Total: 6 elements
				//
				// Query: offset=3, limit=3
				// Correct (element-level offset):
				//   Skip 3 elements (all from pk=1) → return pk=2 (2 elem) + pk=3 (1 elem) = 3 elements
				// Bug (doc-level offset):
				//   Skip 3 docs (pk=1, pk=2, pk=3) → nothing left → empty result
				r := makeElementLevelResult([]int64{1, 2, 3}, [][]int32{{0, 1, 2}, {0, 1}, {0}})
				result, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r},
					&queryPage{limit: 3, offset: 3})
				assert.NoError(t, err)
				pks := result.GetFieldsData()[0].GetScalars().GetLongData().GetData()
				assert.Equal(t, []int64{2, 3}, pks, "offset=3 should skip 3 elements (all of pk=1), returning pk=2 and pk=3")
				assert.Equal(t, 2, len(result.GetElementIndices()))
				assert.Equal(t, []int64{0, 1}, result.GetElementIndices()[0].GetIndices().GetData())
				assert.Equal(t, []int64{0}, result.GetElementIndices()[1].GetIndices().GetData())
			})

			t.Run("element-level offset falls mid-document trims elements", func(t *testing.T) {
				// Doc layout:
				//   pk=1: 3 elements [0,1,2]
				//   pk=2: 2 elements [3,4]
				// Total: 5 elements
				//
				// Query: offset=2, limit=10
				// offset=2 falls in the middle of pk=1 (which has 3 elements).
				// Should skip elements [0,1] of pk=1, keep element [2].
				// Result: pk=1 with trimmed indices [2], pk=2 with [3,4] → 3 elements total
				r := makeElementLevelResult([]int64{1, 2}, [][]int32{{0, 1, 2}, {3, 4}})
				result, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r},
					&queryPage{limit: 10, offset: 2})
				assert.NoError(t, err)
				pks := result.GetFieldsData()[0].GetScalars().GetLongData().GetData()
				assert.Equal(t, []int64{1, 2}, pks, "both docs should be present since offset lands mid-doc on pk=1")
				assert.Equal(t, 2, len(result.GetElementIndices()))
				// pk=1: original [0,1,2], trimmed first 2 → [2]
				assert.Equal(t, []int64{2}, result.GetElementIndices()[0].GetIndices().GetData())
				// pk=2: unchanged [3,4]
				assert.Equal(t, []int64{3, 4}, result.GetElementIndices()[1].GetIndices().GetData())
			})

			t.Run("element-level offset+limit pagination consistency", func(t *testing.T) {
				// Verify that two consecutive pages cover all elements without gap or overlap.
				// Doc layout (across 2 shards):
				//   shard0: pk=1 (2 elements [0,1]), pk=3 (1 element [0])
				//   shard1: pk=2 (3 elements [0,1,2]), pk=4 (2 elements [0,1])
				// Merged by PK: pk=1(2), pk=2(3), pk=3(1), pk=4(2) → total 8 elements
				r1 := makeElementLevelResult([]int64{1, 3}, [][]int32{{0, 1}, {0}})
				r2 := makeElementLevelResult([]int64{2, 4}, [][]int32{{0, 1, 2}, {0, 1}})

				// Page 1: offset=0, limit=5 → first 5 elements
				page1, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryPage{limit: 5, offset: 0})
				assert.NoError(t, err)
				page1PKs := page1.GetFieldsData()[0].GetScalars().GetLongData().GetData()

				// Page 2: offset=5, limit=5 → next 3 elements (only 8 total)
				// Recreate results since cursors are consumed
				r1 = makeElementLevelResult([]int64{1, 3}, [][]int32{{0, 1}, {0}})
				r2 = makeElementLevelResult([]int64{2, 4}, [][]int32{{0, 1, 2}, {0, 1}})
				page2, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryPage{limit: 5, offset: 5})
				assert.NoError(t, err)
				page2PKs := page2.GetFieldsData()[0].GetScalars().GetLongData().GetData()

				// Count total elements across both pages
				page1ElemCount := 0
				for _, ei := range page1.GetElementIndices() {
					page1ElemCount += len(ei.GetIndices().GetData())
				}
				page2ElemCount := 0
				for _, ei := range page2.GetElementIndices() {
					page2ElemCount += len(ei.GetIndices().GetData())
				}

				// The two pages together should cover exactly 8 elements total
				assert.Equal(t, 8, page1ElemCount+page2ElemCount,
					"page1 (%v, %d elems) + page2 (%v, %d elems) should cover all 8 elements",
					page1PKs, page1ElemCount, page2PKs, page2ElemCount)
			})

			t.Run("element-level validation: inconsistent flag", func(t *testing.T) {
				r1 := makeElementLevelResult([]int64{1}, [][]int32{{0, 1}})
				r2 := &internalpb.RetrieveResults{
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{Data: []int64{2}},
						},
					},
					FieldsData: []*schemapb.FieldData{
						makeTestInt64Field(Int64FieldID, Int64FieldName, []int64{2}),
					},
					ElementLevel: false, // inconsistent
				}
				_, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryPage{limit: typeutil.Unlimited})
				assert.Error(t, err)
				assert.Contains(t, err.Error(), "inconsistent element-level flag")
			})

			t.Run("element-level validation: mismatched element_indices length", func(t *testing.T) {
				r := &internalpb.RetrieveResults{
					Ids: &schemapb.IDs{
						IdField: &schemapb.IDs_IntId{
							IntId: &schemapb.LongArray{Data: []int64{1, 2}}, // 2 ids
						},
					},
					FieldsData: []*schemapb.FieldData{
						makeTestInt64Field(Int64FieldID, Int64FieldName, []int64{1, 2}),
					},
					ElementLevel: true,
					ElementIndices: []*internalpb.ElementIndices{
						{Indices: []int32{0}}, // only 1 element_indices, should be 2
					},
				}
				_, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r, makeElementLevelResult([]int64{3}, [][]int32{{1}})},
					&queryPage{limit: typeutil.Unlimited})
				assert.Error(t, err)
				assert.Contains(t, err.Error(), "element_indices length")
			})

			t.Run("element-level type conversion", func(t *testing.T) {
				r := makeElementLevelResult([]int64{1}, [][]int32{{0, 100, 200}})
				result, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r},
					&queryPage{limit: typeutil.Unlimited})
				assert.NoError(t, err)
				assert.Equal(t, 1, len(result.GetElementIndices()))
				// Verify int32 -> int64 conversion
				indices := result.GetElementIndices()[0].GetIndices().GetData()
				assert.Equal(t, []int64{0, 100, 200}, indices)
			})

			t.Run("element-level with IReduceInOrderForBest", func(t *testing.T) {
				// 2 results from different segments, both have HasMoreResult=true
				// r1: PK=1 (2 elems), PK=3 (1 elem)
				// r2: PK=2 (3 elems), PK=4 (1 elem)
				// Merged order by PK: 1,2,3,4
				r1 := makeElementLevelResult([]int64{1, 3}, [][]int32{{0, 1}, {2}})
				r1.HasMoreResult = true
				r2 := makeElementLevelResult([]int64{2, 4}, [][]int32{{0, 1, 2}, {1}})
				r2.HasMoreResult = true
				result, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryPage{limit: 4, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				// The final page is sliced to four elements after the PK merge.
				pks := result.GetFieldsData()[0].GetScalars().GetLongData().GetData()
				assert.Equal(t, []int64{1, 2}, pks)
				require.Len(t, result.GetElementIndices(), 2)
				assert.Equal(t, []int64{0, 1}, result.ElementIndices[1].GetIndices().GetData())
			})

			t.Run("element-level with IReduceInOrderForBest drains one result", func(t *testing.T) {
				// r1 has no more (HasMoreResult=false), r2 has more (HasMoreResult=true)
				// drainResult only triggers when HasMoreResult=true, so r1 draining
				// does not stop the loop — it's safe to continue with r2's remaining PKs
				r1 := makeElementLevelResult([]int64{1}, [][]int32{{0, 1}})
				r1.HasMoreResult = false
				r2 := makeElementLevelResult([]int64{2, 4}, [][]int32{{0}, {1, 2}})
				r2.HasMoreResult = true
				result, err := reduceQueryPage(t.Context(),
					[]*internalpb.RetrieveResults{r1, r2},
					&queryPage{limit: 10, reduceType: reduce.IReduceInOrderForBest})
				assert.NoError(t, err)
				// r1 HasMoreResult=false, so drain does not trigger stop
				// All PKs are returned: 1, 2, 4
				pks := result.GetFieldsData()[0].GetScalars().GetLongData().GetData()
				assert.Equal(t, []int64{1, 2, 4}, pks)
				assert.Equal(t, 3, len(result.GetElementIndices()))
			})
		})
	})
}
