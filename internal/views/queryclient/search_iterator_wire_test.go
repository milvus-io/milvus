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
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestSearchIteratorWire(t *testing.T) {
	var err error
	ctx := t.Context()
	t.Run("test search iterator v2", func(t *testing.T) {
		const (
			kRows  = 10
			kToken = "test-token"
		)

		collName := "test_collection_search_iterator_v2" + funcutil.GenRandomStr()
		collSchema := constructCollectionSchemaByDataType(collName, map[string]schemapb.DataType{testInt64Field: schemapb.DataType_Int64, testFloatVecField: schemapb.DataType_FloatVector}, testInt64Field, false)

		createIteratorSearchTask := func(t *testing.T, metricType string, rows int) *searchFixture {
			ids := make([]int64, rows)
			for i := range ids {
				ids[i] = int64(i)
			}
			resultIDs := &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{
					IntId: &schemapb.LongArray{
						Data: ids,
					},
				},
			}
			scores := make([]float32, rows)
			// proxy needs to reverse the score for negatively related metrics
			for i := range scores {
				if metric.PositivelyRelated(metricType) {
					scores[i] = float32(len(scores) - i)
				} else {
					scores[i] = -float32(i + 1)
				}
			}
			resultData := &schemapb.SearchResultData{
				Ids:        resultIDs,
				Scores:     scores,
				NumQueries: 1,
				Topks:      []int64{int64(rows)},
			}

			qt := &searchFixture{
				searchCompiler: searchCompiler{
					ctx: ctx,
					SearchRequest: &internalpb.SearchRequest{
						Base: &commonpb.MsgBase{
							MsgType:  commonpb.MsgType_Search,
							SourceID: paramtable.GetNodeID(),
						},
						Nq: 1,
					},
					schema: mustNewSchemaInfo(collSchema),
					queryInfos: []*planpb.QueryInfo{{
						SearchIteratorV2Info: &planpb.SearchIteratorV2Info{
							Token:     kToken,
							BatchSize: 1,
						},
					}},
					isIterator: true,
				},
				request: &milvuspb.SearchRequest{
					CollectionName: collName,
				},
				result: &milvuspb.SearchResults{
					Results: resultData,
				},
				resultBuf: typeutil.NewConcurrentSet[*internalpb.SearchResults](),
			}
			bytes, err := proto.Marshal(resultData)
			assert.NoError(t, err)
			qt.resultBuf.Insert(&internalpb.SearchResults{
				MetricType: metricType,
				SlicedBlob: bytes,
			})
			return qt
		}

		t.Run("test search iterator v2", func(t *testing.T) {
			metrics := []string{metric.L2, metric.IP, metric.COSINE, metric.BM25}
			for _, metricType := range metrics {
				qt := createIteratorSearchTask(t, metricType, kRows)
				err = qt.PostExecute(ctx)
				assert.NoError(t, err)
				assert.Equal(t, kToken, qt.result.Results.SearchIteratorV2Results.Token)
				bound, pkType, hasPK, pkBytes, elemIdx, ok := frame.DecodeSearchIterCursor(qt.result.Results.SearchIteratorV2Results.Cursor)
				assert.True(t, ok)
				assert.True(t, hasPK)
				assert.Equal(t, schemapb.DataType_Int64, pkType)
				assert.Equal(t, frame.Int64ToBigEndianBytes(int64(kRows-1)), pkBytes)
				assert.Nil(t, elemIdx)
				if metric.PositivelyRelated(metricType) {
					assert.Equal(t, float32(1), qt.result.Results.SearchIteratorV2Results.LastBound)
					assert.Equal(t, float32(1), bound)
				} else {
					assert.Equal(t, float32(kRows), qt.result.Results.SearchIteratorV2Results.LastBound)
					assert.Equal(t, float32(kRows), bound)
				}
			}
		})

		t.Run("test search iterator v2 with empty result", func(t *testing.T) {
			metrics := []string{metric.L2, metric.IP, metric.COSINE, metric.BM25}
			for _, metricType := range metrics {
				qt := createIteratorSearchTask(t, metricType, 0)
				err = qt.PostExecute(ctx)
				assert.NoError(t, err)
				assert.Equal(t, kToken, qt.result.Results.SearchIteratorV2Results.Token)
				bound, _, hasPK, pkBytes, elemIdx, ok := frame.DecodeSearchIterCursor(qt.result.Results.SearchIteratorV2Results.Cursor)
				assert.True(t, ok)
				assert.False(t, hasPK)
				assert.Nil(t, pkBytes)
				assert.Nil(t, elemIdx)
				if metric.PositivelyRelated(metricType) {
					assert.Equal(t, float32(math.MaxFloat32), qt.result.Results.SearchIteratorV2Results.LastBound)
					assert.Equal(t, float32(math.MaxFloat32), bound)
				} else {
					assert.Equal(t, float32(-math.MaxFloat32), qt.result.Results.SearchIteratorV2Results.LastBound)
					assert.Equal(t, float32(-math.MaxFloat32), bound)
				}
			}
		})

		t.Run("test search iterator v2 with empty result and incoming last bound", func(t *testing.T) {
			metrics := []string{metric.L2, metric.IP, metric.COSINE, metric.BM25}
			kLastBound := float32(10)
			for _, metricType := range metrics {
				qt := createIteratorSearchTask(t, metricType, 0)
				qt.queryInfos[0].SearchIteratorV2Info.LastBound = &kLastBound
				err = qt.PostExecute(ctx)
				assert.NoError(t, err)
				assert.Equal(t, kToken, qt.result.Results.SearchIteratorV2Results.Token)
				bound, _, hasPK, pkBytes, elemIdx, ok := frame.DecodeSearchIterCursor(qt.result.Results.SearchIteratorV2Results.Cursor)
				assert.True(t, ok)
				assert.False(t, hasPK)
				assert.Nil(t, pkBytes)
				assert.Nil(t, elemIdx)
				assert.Equal(t, kLastBound, qt.result.Results.SearchIteratorV2Results.LastBound)
				assert.Equal(t, kLastBound, bound)
			}
		})

		t.Run("test search iterator v2 preserves unrounded boundary score with round_decimal", func(t *testing.T) {
			for _, metricType := range []string{metric.L2, metric.COSINE} {
				qt := createIteratorSearchTask(t, metricType, 2)
				qt.queryInfos[0].RoundDecimal = 0
				rawScores := []float32{-1.15, -1.25}
				expectedRounded := []float32{1, 1}
				if metric.PositivelyRelated(metricType) {
					rawScores = []float32{2.35, 1.25}
					expectedRounded = []float32{2, 1}
				}
				resultData := &schemapb.SearchResultData{
					Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10, 20}}}},
					Scores:     rawScores,
					NumQueries: 1,
					Topks:      []int64{2},
				}
				blob, err := proto.Marshal(resultData)
				assert.NoError(t, err)
				qt.resultBuf = typeutil.NewConcurrentSet[*internalpb.SearchResults]()
				qt.resultBuf.Insert(&internalpb.SearchResults{MetricType: metricType, SlicedBlob: blob})

				err = qt.PostExecute(ctx)
				assert.NoError(t, err)
				assert.Equal(t, expectedRounded, qt.result.GetResults().GetScores())
				iterRes := qt.result.GetResults().GetSearchIteratorV2Results()
				assert.Equal(t, float32(1.25), iterRes.GetLastBound())
				bound, _, hasPK, pkBytes, _, ok := frame.DecodeSearchIterCursor(iterRes.GetCursor())
				assert.True(t, ok)
				assert.True(t, hasPK)
				assert.Equal(t, float32(1.25), bound)
				assert.Equal(t, frame.Int64ToBigEndianBytes(20), pkBytes)
			}
		})
	})
}
