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

package hellomilvus

import (
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/bm25"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	"github.com/milvus-io/milvus/tests/integration"
)

const (
	mmrDense  = integration.FloatVecField
	mmrSparse = "sparse"
	mmrAux    = "aux"
)

func (s *HelloMilvusSuite) loadMMRCollection(name string) {
	ctx := s.Cluster.GetContext()
	client := s.Cluster.MilvusClient
	const dim = 2
	sparse := &schemapb.FieldSchema{Name: mmrSparse, DataType: schemapb.DataType_SparseFloatVector}
	schema := integration.ConstructSchema(name, dim, false)
	schema.Fields = append(schema.Fields,
		&schemapb.FieldSchema{Name: "tag", DataType: schemapb.DataType_Int64},
		sparse,
		&schemapb.FieldSchema{
			Name:       mmrAux,
			DataType:   schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
		},
	)
	data, err := proto.Marshal(schema)
	s.Require().NoError(err)
	s.Require().NoError(merr.CheckRPCCall(client.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: name,
		Schema:         data,
		ShardsNum:      2,
	})))
	s.T().Cleanup(func() {
		s.NoError(merr.CheckRPCCall(client.DropCollection(ctx, &milvuspb.DropCollectionRequest{CollectionName: name})))
	})
	for _, idx := range []struct{ field, kind, metric string }{
		{mmrDense, integration.IndexFaissIDMap, metric.COSINE},
		{mmrAux, integration.IndexFaissIDMap, metric.COSINE},
		{mmrSparse, integration.IndexSparseInvertedIndex, metric.IP},
	} {
		s.Require().NoError(merr.CheckRPCCall(client.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
			CollectionName: name,
			FieldName:      idx.field,
			IndexName:      idx.field + "_idx",
			ExtraParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: idx.kind},
				{Key: common.MetricTypeKey, Value: idx.metric},
			},
		})))
	}
	s.Require().NoError(merr.CheckRPCCall(client.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
		CollectionName: name,
	})))
	s.WaitForLoad(ctx, name)

	// ID 5 ranks first on both the dense and sparse routes before filtering.
	// Write the sparse vector explicitly so MMR can read it back.
	sparseRow := func(index uint32, value float32) []byte {
		return typeutil.CreateSparseFloatRow([]uint32{index}, []float32{value})
	}
	s.Require().NoError(merr.CheckRPCCall(client.Insert(ctx, &milvuspb.InsertRequest{
		CollectionName: name,
		NumRows:        5,
		FieldsData: []*schemapb.FieldData{
			integration.NewInt64FieldDataWithStart(integration.Int64Field, 5, 1),
			testutils.NewInt64FieldDataWithValue("tag", []int64{70, 20, 90, 30, 100}),
			testutils.NewFloatVectorFieldDataWithValue(mmrDense, []float32{.99, .1, .9, .4, 0, 1, -1, 0, 1, 0}, dim),
			testutils.NewFloatVectorFieldDataWithValue(mmrAux, []float32{1, 0, 0, 1, -1, 0, .9, .4, 0, -1}, dim),
			bm25.BuildSparseFieldData(sparse, &schemapb.SparseFloatArray{
				Dim:      3,
				Contents: [][]byte{sparseRow(1, 3), sparseRow(1, 1.8), sparseRow(2, 1), sparseRow(1, 2.5), sparseRow(1, 5)},
			}),
		},
	})))
}

type mmrPaginationCase struct {
	name      string
	fields    []string
	weights   string
	ids, tags []int64
}

func (tc mmrPaginationCase) mmr() *schemapb.FunctionSchema {
	params := []*commonpb.KeyValuePair{
		{Key: "reranker", Value: "mmr"},
		{Key: "lambda", Value: "0.2"},
		{Key: "candidate_size", Value: "4"},
	}
	if tc.weights != "" {
		params = append(params, &commonpb.KeyValuePair{Key: "weights", Value: tc.weights})
	}
	return &schemapb.FunctionSchema{
		Type:            schemapb.FunctionType_Rerank,
		Name:            "diversify",
		InputFieldNames: tc.fields,
		Params:          params,
	}
}

func (tc mmrPaginationCase) checkPage(
	s *HelloMilvusSuite, api string, offset int, result *milvuspb.SearchResults, err error,
) {
	s.T().Helper()
	s.Require().NoError(merr.CheckRPCCall(result, err), "%s offset=%d", api, offset)
	var tags []int64
	for _, field := range result.GetResults().GetFieldsData() {
		if field.GetFieldName() == "tag" {
			tags = field.GetScalars().GetLongData().GetData()
		}
	}
	s.Equal(tc.ids[offset:offset+2], result.GetResults().GetIds().GetIntId().GetData(), "%s offset=%d", api, offset)
	s.Equal(tc.tags[offset:offset+2], tags, "%s offset=%d", api, offset)
}

func (s *HelloMilvusSuite) TestMMRPagination() {
	ctx := s.Cluster.GetContext()
	client := s.Cluster.MilvusClient
	name := "TestMMRPagination" + funcutil.GenRandomStr()
	s.loadMMRCollection(name)

	route := func(field string, y float32) *milvuspb.SearchRequest {
		var query []byte
		if field == mmrSparse {
			query = funcutil.SparseVectorDataToPlaceholderGroupBytes([][]byte{
				typeutil.CreateSparseFloatRow([]uint32{1, 2}, []float32{1, 1}),
			})
		} else {
			var err error
			query, err = proto.Marshal(funcutil.Float32VectorsToPlaceholderGroup([][]float32{{1, y}}))
			s.Require().NoError(err)
		}
		return &milvuspb.SearchRequest{
			CollectionName:   name,
			Nq:               1,
			Dsl:              "tag < 100",
			DslType:          commonpb.DslType_BoolExprV1,
			ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
			SearchInput:      &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: query},
			SearchParams: []*commonpb.KeyValuePair{
				{Key: proxy.AnnsFieldKey, Value: field},
				{Key: proxy.ParamsKey, Value: "{}"},
			},
		}
	}

	// The first route ranks 1,2,3,4. The other fields rank 1,4,2,3.
	// Combining similarities per pair selects 4 before 2 after picking 1,3.
	// Taking independent maxima per field would instead pick 2 on Search.
	for _, tc := range []mmrPaginationCase{
		{"single", []string{mmrDense}, "", []int64{1, 4, 3, 2}, []int64{70, 30, 90, 20}},
		{"dense_sparse", []string{mmrDense, mmrSparse}, "[0.3,0.7]", []int64{1, 3, 4, 2}, []int64{70, 90, 30, 20}},
		{"two_dense", []string{mmrDense, mmrAux}, "", []int64{1, 3, 4, 2}, []int64{70, 90, 30, 20}},
	} {
		s.Run(tc.name, func() {
			second := func() *milvuspb.SearchRequest {
				if len(tc.fields) == 1 {
					return route(mmrDense, .25)
				}
				return route(tc.fields[1], 0)
			}
			for _, offset := range []int{0, 2} {
				req := route(mmrDense, 0)
				req.OutputFields = []string{"tag"}
				req.SearchParams = append(req.SearchParams,
					&commonpb.KeyValuePair{Key: common.TopKKey, Value: "2"},
					&commonpb.KeyValuePair{Key: proxy.OffsetKey, Value: strconv.Itoa(offset)},
				)
				req.FunctionScore = &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{tc.mmr()}}
				result, err := client.Search(ctx, req)
				tc.checkPage(s, "Search", offset, result, err)

				// Deliberately omit topk on both routes. It must not grow with offset.
				result, err = client.HybridSearch(ctx, &milvuspb.HybridSearchRequest{
					CollectionName:   name,
					ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
					Requests:         []*milvuspb.SearchRequest{route(mmrDense, 0), second()},
					OutputFields:     []string{"tag"},
					RankParams: []*commonpb.KeyValuePair{
						{Key: proxy.LimitKey, Value: "2"},
						{Key: proxy.OffsetKey, Value: strconv.Itoa(offset)},
					},
					FunctionScore: &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{
						{
							Type:   schemapb.FunctionType_Rerank,
							Name:   "fuse",
							Params: []*commonpb.KeyValuePair{{Key: "reranker", Value: "rrf"}},
						},
						tc.mmr(),
					}},
				})
				tc.checkPage(s, "HybridSearch", offset, result, err)
			}
		})
	}
}
