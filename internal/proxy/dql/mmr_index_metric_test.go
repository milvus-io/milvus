// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dql

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type mmrIndexMetricNode struct {
	taskmodel.TaskNode
	mixCoord types.MixCoordClient
}

func (n mmrIndexMetricNode) MixCoord() types.MixCoordClient { return n.mixCoord }

func TestMMRDefaultIndexMetric(t *testing.T) {
	paramtable.Init()
	const collectionID, denseFieldID, sparseFieldID = 1, 101, 103
	cases := []struct {
		name       string
		queryField int64
		annMetric  string
		similarity string
		hits       int
		lookup     bool
	}{
		{name: "BM25 search and dense MMR", queryField: sparseFieldID, annMetric: metric.BM25, hits: 2, lookup: true},
		{name: "empty search without result metric", queryField: denseFieldID, lookup: true},
		{name: "explicit similarity avoids lookup", queryField: sparseFieldID, annMetric: metric.BM25, similarity: metric.L2, hits: 2},
		{name: "same field ANN metric avoids lookup", queryField: denseFieldID, annMetric: metric.COSINE, hits: 2},
	}
	for _, tc := range cases {
		for _, useChain := range []bool{false, true} {
			t.Run(tc.name+"/chain="+strconv.FormatBool(useChain), func(t *testing.T) {
				schema := mmrTestSchema()
				schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
					FieldID: sparseFieldID, Name: "text_sparse", DataType: schemapb.DataType_SparseFloatVector,
				})
				var meta rerankMeta
				var err error
				if useChain {
					op := &schemapb.FunctionChainOp{Op: "mmr", Inputs: []string{"vec"}}
					if tc.similarity != "" {
						op.Params = map[string]*schemapb.FunctionParamValue{"similarity": chainStringParam(tc.similarity)}
					}
					meta, err = newFunctionChainRerankMeta([]*schemapb.FunctionChain{l2FunctionChain(op)}, mustNewSchemaInfo(schema))
				} else {
					score := mmrFunctionScore()
					score.Functions[0].InputFieldNames = []string{"vec"}
					if tc.similarity != "" {
						score.Functions[0].Params = append(score.Functions[0].Params,
							&commonpb.KeyValuePair{Key: "similarity", Value: tc.similarity})
					}
					meta, err = newRerankMeta(mustNewSchemaInfo(schema), score)
				}
				require.NoError(t, err)

				coord := mocks.NewMockMixCoordClient(t)
				if tc.lookup {
					coord.EXPECT().ListIndexes(mock.Anything, &indexpb.ListIndexesRequest{CollectionID: collectionID}).
						Return(&indexpb.ListIndexesResponse{
							Status: merr.Success(),
							IndexInfos: []*indexpb.IndexInfo{
								{FieldID: sparseFieldID, IndexParams: []*commonpb.KeyValuePair{{Key: common.MetricTypeKey, Value: metric.BM25}}},
								{FieldID: denseFieldID, IndexParams: []*commonpb.KeyValuePair{{Key: common.MetricTypeKey, Value: metric.L2}}},
							},
						}, nil).Once()
				}
				task := &SearchTask{
					node:       mmrIndexMetricNode{mixCoord: coord},
					request:    &milvuspb.SearchRequest{},
					schema:     mustNewSchemaInfo(schema),
					queryInfos: []*planpb.QueryInfo{{RoundDecimal: -1}},
					rerankMeta: meta,
					mmrPage:    &mmrPage{window: 100, limit: 2},
					SearchRequest: &internalpb.SearchRequest{
						CollectionID: collectionID,
						FieldId:      tc.queryField,
						Topk:         2,
						Nq:           1,
					},
				}
				op, err := newRerankOperator(task, nil)
				require.NoError(t, err)

				data := new(schemapb.SearchResultData)
				require.NoError(t, proto.Unmarshal(mmrSearchResult(tc.hits).GetSlicedBlob(), data))
				if tc.hits > 0 {
					data.FieldsData = mmrRequeryFields(tc.hits)
				}
				ctx, span := noop.NewTracerProvider().Tracer("test").Start(context.Background(), "test")
				defer span.End()

				result, err := op.run(ctx, span, []*milvuspb.SearchResults{{Results: data}},
					[]searchScoreInfo{newSearchScoreInfo(tc.annMetric, false)})
				require.NoError(t, err)
				require.Equal(t, []int64{int64(tc.hits)}, result[0].(*milvuspb.SearchResults).GetResults().GetTopks())
			})
		}
	}
}

func TestMMRMultiFieldIndexMetrics(t *testing.T) {
	paramtable.Init()
	const collectionID = 42
	fallback := []*indexpb.IndexInfo{
		{FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: common.MetricTypeKey, Value: metric.L2}}},
		{FieldID: 103, IndexParams: []*commonpb.KeyValuePair{{Key: common.MetricTypeKey, Value: metric.IP}}},
	}
	for _, tc := range []struct {
		name     string
		indexes  []*indexpb.IndexInfo
		explicit bool
		rpcErr   error
		wantErr  error
	}{
		{name: "one lookup for both fields", indexes: fallback},
		{name: "explicit metrics avoid lookup", explicit: true},
		{name: "only second field missing", indexes: fallback[:1], wantErr: merr.ErrParameterMissing},
		{name: "lookup failed", rpcErr: merr.ErrServiceUnavailable, wantErr: merr.ErrServiceUnavailable},
	} {
		for _, useChain := range []bool{false, true} {
			t.Run(tc.name+"/chain="+strconv.FormatBool(useChain), func(t *testing.T) {
				schema := mustNewSchemaInfo(mmrMultiFieldSchema())
				names := []string{"vec", "sparse"}
				var meta rerankMeta
				var err error
				if useChain {
					op := &schemapb.FunctionChainOp{Op: "mmr", Inputs: names}
					if tc.explicit {
						op.Params = map[string]*schemapb.FunctionParamValue{
							"similarity": chainArrayParam(chainStringParam(metric.L2), chainStringParam(metric.IP)),
						}
					}
					meta, err = newFunctionChainRerankMeta([]*schemapb.FunctionChain{l2FunctionChain(op)}, schema)
				} else {
					fs := mmrFunctionScore()
					f := fs.Functions[0]
					f.InputFieldNames = names
					if tc.explicit {
						f.Params = append(f.Params, &commonpb.KeyValuePair{Key: "similarity", Value: `["L2","IP"]`})
					}
					meta, err = newRerankMeta(schema, fs)
				}
				require.NoError(t, err)
				coord := mocks.NewMockMixCoordClient(t)
				if !tc.explicit {
					coord.EXPECT().ListIndexes(mock.Anything, &indexpb.ListIndexesRequest{CollectionID: collectionID}).
						Return(&indexpb.ListIndexesResponse{Status: merr.Success(), IndexInfos: tc.indexes}, tc.rpcErr).Once()
				}
				// Empty results have no ANN metric. Both inputs must still
				// resolve before the empty-result shortcut.
				op := &rerankOperator{
					rerankMeta: meta, collSchema: schema.CollectionSchema, annsFields: []string{"vec"},
					node: mmrIndexMetricNode{mixCoord: coord}, collectionID: collectionID,
					nq: 1, topK: 2, roundDecimal: -1,
				}
				empty := &milvuspb.SearchResults{Results: &schemapb.SearchResultData{NumQueries: 1, Topks: []int64{0}}}
				out, err := op.run(t.Context(), noop.Span{}, []*milvuspb.SearchResults{empty}, []searchScoreInfo{{}})
				if tc.wantErr != nil {
					require.ErrorIs(t, err, tc.wantErr)
					if tc.rpcErr == nil {
						require.ErrorContains(t, err, "sparse")
					}
					return
				}
				require.NoError(t, err)
				require.Equal(t, []int64{0}, out[0].(*milvuspb.SearchResults).Results.Topks)
			})
		}
	}
}
