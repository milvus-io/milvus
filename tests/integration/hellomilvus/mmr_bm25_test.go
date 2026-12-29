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
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/tests/integration"
)

func (s *HelloMilvusSuite) TestMMRBM25() {
	ctx := s.Cluster.GetContext()
	client := s.Cluster.MilvusClient
	name := "TestMMRBM25" + funcutil.GenRandomStr()
	schema := &schemapb.CollectionSchema{
		Name: name,
		Fields: []*schemapb.FieldSchema{
			{Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "128"},
				{Key: "enable_analyzer", Value: "true"},
			}},
			{Name: "tf", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
		Functions: []*schemapb.FunctionSchema{{
			Name:             "lexical",
			Type:             schemapb.FunctionType_BM25,
			InputFieldNames:  []string{"text"},
			OutputFieldNames: []string{"tf"},
		}},
	}
	data, err := proto.Marshal(schema)
	s.Require().NoError(err)
	s.Require().NoError(merr.CheckRPCCall(client.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: name,
		Schema:         data,
		ShardsNum:      1,
	})))
	s.T().Cleanup(func() {
		s.NoError(merr.CheckRPCCall(client.DropCollection(ctx, &milvuspb.DropCollectionRequest{CollectionName: name})))
	})
	s.Require().NoError(merr.CheckRPCCall(client.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: name,
		FieldName:      "tf",
		IndexName:      "lexical_idx",
		ExtraParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: integration.IndexSparseInvertedIndex},
			{Key: common.MetricTypeKey, Value: metric.BM25},
		},
	})))
	load := func() {
		s.Require().NoError(merr.CheckRPCCall(client.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
			CollectionName: name,
		})))
		s.WaitForLoad(ctx, name)
	}
	load()

	// Equal lengths give BM25 order 1,2,3,4 after filtering out the strongest hit.
	// Pad the segment above the index threshold with non-matching documents.
	const rows = 2048
	texts := make([]string, rows)
	copy(texts, []string{
		"quartz quartz quartz quartz ruby ruby ruby ruby",
		"quartz quartz quartz ruby ruby ruby ruby ruby",
		"quartz quartz jade jade jade jade jade jade",
		"quartz birch cedar teak maple oak pine elm",
		"quartz quartz quartz quartz quartz quartz quartz quartz",
	})
	for i := 5; i < rows; i++ {
		texts[i] = "ocean"
	}
	s.Require().NoError(merr.CheckRPCCall(client.Insert(ctx, &milvuspb.InsertRequest{
		CollectionName: name,
		NumRows:        rows,
		FieldsData: []*schemapb.FieldData{
			integration.NewInt64FieldDataWithStart("id", rows, 1),
			testutils.NewVarCharFieldDataWithValue("text", texts),
		},
	})))
	placeholder, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{
		Type:   commonpb.PlaceholderType_VarChar,
		Tag:    "$0",
		Values: [][]byte{[]byte("quartz")},
	}}})
	s.Require().NoError(err)
	search := func(k, offset int, mmr *schemapb.FunctionSchema) *schemapb.SearchResultData {
		req := &milvuspb.SearchRequest{
			CollectionName:   name,
			Nq:               1,
			Dsl:              "id < 5",
			DslType:          commonpb.DslType_BoolExprV1,
			ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
			SearchInput:      &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: placeholder},
			SearchParams: []*commonpb.KeyValuePair{
				{Key: proxy.AnnsFieldKey, Value: "tf"},
				{Key: proxy.ParamsKey, Value: "{}"},
				{Key: common.TopKKey, Value: strconv.Itoa(k)},
				{Key: proxy.OffsetKey, Value: strconv.Itoa(offset)},
			},
		}
		if mmr != nil {
			req.FunctionScore = &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{mmr}}
		}
		result, err := client.Search(ctx, req)
		s.Require().NoError(merr.CheckRPCCall(result, err))
		return result.GetResults()
	}
	verify := func() {
		raw := search(4, 0, nil)
		s.Require().Equal([]int64{1, 2, 3, 4}, raw.GetIds().GetIntId().GetData())
		mmr := &schemapb.FunctionSchema{
			Name: "diversify",
			Type: schemapb.FunctionType_Rerank,
			Params: []*commonpb.KeyValuePair{
				{Key: "reranker", Value: "mmr"},
				{Key: "lambda", Value: "0"},
				{Key: "candidate_size", Value: "4"},
			},
		}
		// Against row 1, TF cosine is 0.224 for row 3 and 0.25 for row 4.
		// Their dot products are 8 and 4, so IP reverses the second choice.
		for i, want := range [][]int64{{1, 3}, {4, 2}} {
			page := search(2, 2*i, mmr)
			s.Require().Equal(want, page.GetIds().GetIntId().GetData())
			for j, id := range want {
				s.Equal(raw.GetScores()[id-1], page.GetScores()[j])
			}
		}
		mmr.InputFieldNames = []string{"tf"}
		mmr.Params = append(mmr.Params, &commonpb.KeyValuePair{Key: "similarity", Value: metric.IP})
		s.Equal([]int64{1, 4, 3, 2}, search(4, 0, mmr).GetIds().GetIntId().GetData())
	}

	s.Run("growing", verify)
	flush, err := client.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
	s.Require().NoError(merr.CheckRPCCall(flush, err))
	s.WaitForFlush(ctx, flush.GetFlushCollSegIDs()[name].GetData(), flush.GetCollFlushTs()[name], "", name)
	s.Require().Eventually(func() bool {
		info, err := client.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{CollectionName: name, FieldName: "tf"})
		if merr.CheckRPCCall(info, err) != nil || len(info.GetIndexDescriptions()) != 1 {
			return false
		}
		index := info.GetIndexDescriptions()[0]
		return index.GetState() == commonpb.IndexState_Finished && index.GetIndexedRows() == rows
	}, time.Minute, 200*time.Millisecond)
	s.Require().NoError(merr.CheckRPCCall(client.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{
		CollectionName: name,
	})))
	load()
	s.Run("indexed", verify)

	// The reranker's internal read does not expose BM25 output through Query.
	output, err := client.Query(ctx, &milvuspb.QueryRequest{
		CollectionName: name,
		Expr:           "id == 1",
		OutputFields:   []string{"tf"},
	})
	s.Require().NoError(err)
	s.ErrorContains(merr.Error(output.GetStatus()), "not allowed to retrieve raw data")
}
