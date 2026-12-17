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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestNormalizeExecuteDQLNQ(t *testing.T) {
	limit := &paramtable.Get().QuotaConfig.NQLimit
	previous := limit.SwapTempValue("2")
	t.Cleanup(func() { limit.SwapTempValue(previous) })

	placeholderInput := func(values ...[]byte) *milvuspb.SearchRequest_PlaceholderGroup {
		group, err := proto.Marshal(&commonpb.PlaceholderGroup{
			Placeholders: []*commonpb.PlaceholderValue{
				{Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: values},
			},
		})
		require.NoError(t, err)
		return &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: group}
	}
	idInput := func(ids ...int64) *milvuspb.SearchRequest_Ids {
		return &milvuspb.SearchRequest_Ids{Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}},
		}}
	}

	row := []byte{0, 0, 0, 0}
	twoRows := placeholderInput(row, row)
	malformed := &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: []byte{0xff}}
	for _, tc := range []struct {
		name      string
		request   *milvuspb.SearchRequest
		wantNq    int64
		wantError string
		wantCause error
	}{
		{name: "infer nq", request: &milvuspb.SearchRequest{SearchInput: twoRows}, wantNq: 2},
		{name: "matching nq", request: &milvuspb.SearchRequest{Nq: 2, SearchInput: twoRows}, wantNq: 2},
		{
			name: "mismatched nq", request: &milvuspb.SearchRequest{Nq: 1, SearchInput: twoRows},
			wantError: "nq 1 does not match the 2 query rows in the placeholder group",
		},
		{name: "negative nq", request: &milvuspb.SearchRequest{Nq: -1, SearchInput: twoRows}, wantError: "nq must be nonnegative"},
		{name: "hybrid", request: &milvuspb.SearchRequest{
			SearchInput: twoRows, SubReqs: []*milvuspb.SubSearchRequest{{PlaceholderGroup: twoRows.PlaceholderGroup}},
		}, wantError: "ExecuteDQL supports only ordinary Search requests"},
		{name: "empty input", request: &milvuspb.SearchRequest{}, wantError: "should be in range [1, 2], but got 0"},
		{name: "empty group with declared nq", request: &milvuspb.SearchRequest{
			Nq: 1, SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{},
		}, wantError: "should be in range [1, 2], but got 0"},
		{
			name: "placeholder without rows", request: &milvuspb.SearchRequest{Nq: 1, SearchInput: placeholderInput()},
			wantError: "should be in range [1, 2], but got 0",
		},
		{
			name: "malformed group", request: &milvuspb.SearchRequest{SearchInput: malformed},
			wantError: "failed to unmarshal placeholder group", wantCause: proto.Error,
		},
		{
			name: "malformed group with declared nq", request: &milvuspb.SearchRequest{Nq: 1, SearchInput: malformed},
			wantError: "failed to unmarshal placeholder group", wantCause: proto.Error,
		},
		{
			name: "too many rows", request: &milvuspb.SearchRequest{SearchInput: placeholderInput(row, row, row)},
			wantError: "should be in range [1, 2], but got 3",
		},
		{name: "charge by integer ID count", request: &milvuspb.SearchRequest{Nq: 1, SearchInput: idInput(10, 20)}, wantNq: 2},
		{name: "charge by string ID count", request: &milvuspb.SearchRequest{SearchInput: &milvuspb.SearchRequest_Ids{
			Ids: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"a", "b"}}}},
		}}, wantNq: 2},
		{
			name: "empty IDs", request: &milvuspb.SearchRequest{Nq: 1, SearchInput: idInput()},
			wantError: "search by primary key requires at least one ID",
		},
		{
			name: "too many IDs", request: &milvuspb.SearchRequest{Nq: 1, SearchInput: idInput(10, 20, 30)},
			wantError: "should be in range [1, 2], but got 3",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			declared := tc.request.GetNq()
			err := NormalizeExecuteDQLNQ(tc.request)
			if tc.wantError == "" {
				require.NoError(t, err)
				require.Equal(t, tc.wantNq, tc.request.GetNq())
				return
			}
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, tc.wantError)
			if tc.wantCause != nil {
				require.ErrorIs(t, err, tc.wantCause)
			}
			require.Equal(t, declared, tc.request.GetNq())
		})
	}
}

func TestConvertHybridSearchToSearchKeepsNamespace(t *testing.T) {
	namespace := "tenant_a"

	searchReq := ConvertHybridSearchToSearch(&milvuspb.HybridSearchRequest{
		CollectionName: "coll",
		Namespace:      &namespace,
		Requests: []*milvuspb.SearchRequest{
			{Nq: 1},
		},
	})

	assert.Equal(t, namespace, searchReq.GetNamespace())
}

func TestConvertHybridSearchToSearchKeepsFunctionChains(t *testing.T) {
	functionChains := []*schemapb.FunctionChain{
		{
			Name:  "hybrid_rerank",
			Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank,
			Ops: []*schemapb.FunctionChainOp{
				{Op: "merge"},
				{Op: "limit"},
			},
		},
	}

	searchReq := ConvertHybridSearchToSearch(&milvuspb.HybridSearchRequest{
		CollectionName: "coll",
		FunctionChains: functionChains,
		Requests: []*milvuspb.SearchRequest{
			{Nq: 1},
		},
	})

	assert.Equal(t, functionChains, searchReq.GetFunctionChains())
}

func TestConvertHybridSearchToSearchKeepsSubSearchFunctionChainsByIndex(t *testing.T) {
	l0Chain := &schemapb.FunctionChain{
		Stage: schemapb.FunctionChainStage_FunctionChainStageL0Rerank,
		Ops:   []*schemapb.FunctionChainOp{{Op: "map"}},
	}
	l1Chain := &schemapb.FunctionChain{
		Stage: schemapb.FunctionChainStage_FunctionChainStageL1Rerank,
		Ops:   []*schemapb.FunctionChainOp{{Op: "limit"}},
	}

	searchReq := ConvertHybridSearchToSearch(&milvuspb.HybridSearchRequest{
		CollectionName: "coll",
		Requests: []*milvuspb.SearchRequest{
			{Nq: 1, FunctionChains: []*schemapb.FunctionChain{l0Chain}},
			{Nq: 1},
			{Nq: 1, FunctionChains: []*schemapb.FunctionChain{l1Chain}},
		},
	})

	require.Len(t, searchReq.GetSubReqs(), 3)
	assert.Equal(t, []*schemapb.FunctionChain{l0Chain}, searchReq.GetSubReqs()[0].GetFunctionChains())
	assert.Empty(t, searchReq.GetSubReqs()[1].GetFunctionChains())
	assert.Equal(t, []*schemapb.FunctionChain{l1Chain}, searchReq.GetSubReqs()[2].GetFunctionChains())
}

func TestSubSearchRequestFunctionChainsWireRoundTrip(t *testing.T) {
	chain := &schemapb.FunctionChain{
		Name:  "sub_rerank",
		Stage: schemapb.FunctionChainStage_FunctionChainStageL1Rerank,
		Ops: []*schemapb.FunctionChainOp{
			{
				Op: "limit",
				Params: map[string]*schemapb.FunctionParamValue{
					"limit": {Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: 5}},
				},
			},
		},
	}
	original := &milvuspb.SubSearchRequest{
		Nq:             1,
		FunctionChains: []*schemapb.FunctionChain{chain},
	}

	field := original.ProtoReflect().Descriptor().Fields().ByName("function_chains")
	require.NotNil(t, field)
	assert.Equal(t, int32(8), int32(field.Number()))

	wire, err := proto.Marshal(original)
	require.NoError(t, err)

	roundTrip := &milvuspb.SubSearchRequest{}
	require.NoError(t, proto.Unmarshal(wire, roundTrip))
	require.Len(t, roundTrip.GetFunctionChains(), 1)
	assert.True(t, proto.Equal(chain, roundTrip.GetFunctionChains()[0]))
}

// A group-by field name used to resolve to a field id with no look at the
// type: grouping by a vector field was accepted here and silently degenerated
// or failed deep in the query. The supported list mirrors the switch in
// SearchGroupByOperator.cpp.
