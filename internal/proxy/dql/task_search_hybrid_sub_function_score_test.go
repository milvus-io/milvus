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

package dql

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const subBoostTestCollection = "hybrid_sub_boost"

func subBoostTestSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: subBoostTestCollection,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "tag", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "8"}}},
			{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
		},
	}
}

// boostFunctionScore is the per-sub-request ranker from the #52956 repro:
// rows with tag == "vip" get their sub-search score multiplied by 100.
func boostFunctionScore() *schemapb.FunctionScore {
	return &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{
		rerankFunction("boost", map[string]string{"filter": `tag == "vip"`, "weight": "100"}),
	}}
}

func weightedFunctionScore() *schemapb.FunctionScore {
	return &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{
		rerankFunction("weighted", map[string]string{"weights": "[0.5, 0.5]", "norm_score": "true"}),
	}}
}

func rerankFunction(name string, params map[string]string) *schemapb.FunctionSchema {
	function := &schemapb.FunctionSchema{
		Type:   schemapb.FunctionType_Rerank,
		Params: []*commonpb.KeyValuePair{{Key: "reranker", Value: name}},
	}
	for key, value := range params {
		function.Params = append(function.Params, &commonpb.KeyValuePair{Key: key, Value: value})
	}
	return function
}

// newSubBoostHybridRequest returns a two-leg hybrid search fused by a top-level
// weighted ranker. Callers attach sub-request function scores.
func newSubBoostHybridRequest(t *testing.T) *milvuspb.HybridSearchRequest {
	t.Helper()
	placeholder, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{
		Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{make([]byte, 16)},
	}}})
	require.NoError(t, err)
	request := &milvuspb.HybridSearchRequest{
		CollectionName: subBoostTestCollection,
		RankParams:     []*commonpb.KeyValuePair{{Key: LimitKey, Value: "5"}},
		FunctionScore:  weightedFunctionScore(),
	}
	for range 2 {
		request.Requests = append(request.Requests, &milvuspb.SearchRequest{
			Nq:          1,
			SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: placeholder},
			SearchParams: []*commonpb.KeyValuePair{
				{Key: AnnsFieldKey, Value: "vec"},
				{Key: TopKKey, Value: "5"},
				{Key: common.MetricTypeKey, Value: metric.IP},
				{Key: ParamsKey, Value: `{}`},
			},
		})
	}
	return request
}

func TestHybridSearchRejectsMalformedPathBeforeAdmission(t *testing.T) {
	for _, tc := range []struct {
		name string
		key  string
	}{
		{"nil sub-search request", ""},
		{"ignore growing", IgnoreGrowingKey},
		{"round_decimal", RoundDecimalKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := newSubBoostHybridRequest(t)
			if tc.key == "" {
				req.Requests[1] = nil
			} else {
				path := req.Requests[1]
				path.SearchParams = append(path.SearchParams, &commonpb.KeyValuePair{Key: tc.key, Value: "bad"})
			}
			task, _ := NewHybridSearchTask(t.Context(), &explainTestNode{}, nil, req, true, nil)
			err := task.Run(t.Context(), func(context.Context, *SearchTask) error {
				t.Fatal("invalid request reached dqQueue")
				return nil
			})
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, tc.name)
		})
	}
}

func TestConvertHybridSearchPairsSubFunctionScore(t *testing.T) {
	request := newSubBoostHybridRequest(t)
	request.Requests[1].FunctionScore = boostFunctionScore()

	searchRequest, subSearches := convertHybridSearch(request)
	require.Len(t, subSearches, 2)
	for i, subSearch := range subSearches {
		assert.Same(t, searchRequest.GetSubReqs()[i], subSearch.request)
	}
	assert.Nil(t, subSearches[0].functionScore)
	assert.Same(t, request.Requests[1].FunctionScore, subSearches[1].functionScore)
	assert.Same(t, request.FunctionScore, searchRequest.GetFunctionScore())
}

func TestHybridSubFunctionScoreUnpaired(t *testing.T) {
	paramtable.Init()
	request := newSubBoostHybridRequest(t)
	request.Requests[1].FunctionScore = boostFunctionScore()
	searchRequest, subSearches := convertHybridSearch(request)
	// Something rebuilt SubReqs after conversion: the pairing no longer holds.
	searchRequest.SubReqs[1] = proto.Clone(searchRequest.SubReqs[1]).(*milvuspb.SubSearchRequest)
	task := &SearchTask{
		ctx:               context.Background(),
		SearchRequest:     &internalpb.SearchRequest{Base: &commonpb.MsgBase{Timestamp: 1}, CollectionID: 1, PartitionIDs: []int64{1}, IsAdvanced: true, Nq: 1},
		request:           searchRequest,
		hybridSubSearches: subSearches,
	}
	err := task.PreExecute(task.ctx)
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrServiceInternal)
	assert.ErrorContains(t, err, "sub-search[1] is not paired")
}
