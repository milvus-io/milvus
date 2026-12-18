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
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/embedding"
	"github.com/milvus-io/milvus/internal/util/function/models"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func embeddingBinding() *frame.ReadBinding {
	return &frame.ReadBinding{
		DBName: "db", CollectionID: 42,
		ReadSchema: &schemapb.CollectionSchema{
			Version: 3,
			Fields: []*schemapb.FieldSchema{{
				FieldID: 103, Name: "embedding", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "1"}},
			}},
			Functions: []*schemapb.FunctionSchema{
				{Type: schemapb.FunctionType_BM25, OutputFieldIds: []int64{101}},
				{Type: schemapb.FunctionType_MinHash, OutputFieldIds: []int64{102}},
				{Type: schemapb.FunctionType_TextEmbedding, OutputFieldIds: []int64{103}},
			},
		},
	}
}

func TestEmbeddingBypassesUnsearchedFunctions(t *testing.T) {
	paramtable.Init()
	constructor := mockey.Mock(embedding.NewFunctionExecutor).Return(nil, merr.ErrFunctionFailed).Build()
	defer constructor.UnPatch()
	node := EmbeddingNode{Binding: embeddingBinding()}
	for _, ids := range [][]int64{nil, {101}, {102}, {101, 102, 104}} {
		node.QueryFieldIDs = ids
		result, err := node.Embed(t.Context(), &internalpb.SearchRequest{})
		require.NoError(t, err)
		require.Equal(t, dag.ActionSkip, result.Action)
		require.Nil(t, result.Output)
	}
	require.Zero(t, constructor.Times())
	node.QueryFieldIDs = []int64{101, 103}
	_, err := node.Embed(t.Context(), &internalpb.SearchRequest{})
	require.ErrorIs(t, err, merr.ErrFunctionFailed)
	require.Equal(t, 1, constructor.Times())
}

func TestEmbeddingCopiesSearchAndHybrid(t *testing.T) {
	paramtable.Init()
	recorder := tracetest.NewSpanRecorder()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(trace.NewTracerProvider(trace.WithSpanProcessor(recorder)))
	defer otel.SetTracerProvider(prev)

	vector := func(last byte) []byte {
		raw, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{
			Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{{0, 0, 0, last}},
		}}})
		require.NoError(t, err)
		return raw
	}
	var db, cluster string
	defer mockey.Mock(embedding.NewFunctionExecutor).To(func(_ *schemapb.CollectionSchema, _ []*schemapb.FunctionSchema, extra *models.ModelExtraInfo) (*embedding.FunctionExecutor, error) {
		db, cluster = extra.DBName, extra.ClusterID
		return &embedding.FunctionExecutor{}, nil
	}).Build().UnPatch()
	defer mockey.Mock((*embedding.FunctionExecutor).ProcessSearch).To(func(_ *embedding.FunctionExecutor, _ context.Context, work *internalpb.SearchRequest) error {
		// Exercise both replacement and an in-place write, including a
		// non-embedded branch whose bytes must pass through unchanged.
		work.Nq = 7
		if !work.IsAdvanced {
			work.PlaceholderGroup[len(work.PlaceholderGroup)-1] = 'S'
			return nil
		}
		work.SubReqs[0].PlaceholderGroup[len(work.SubReqs[0].PlaceholderGroup)-1] = 'H'
		work.SubReqs[0].Nq = 5
		work.SubReqs[0].Offset = 100
		return nil
	}).Build().UnPatch()

	for _, tc := range []struct {
		name string
		ids  []int64
		subs []*internalpb.SubSearchRequest
	}{
		{"Proxy-Search-call-function-udf", []int64{103}, nil},
		{"Proxy-AdvancedSearch-call-function-udf", []int64{103, 101}, []*internalpb.SubSearchRequest{
			{FieldId: 103, Nq: 1, PlaceholderGroup: vector('h'), Offset: 2},
			{FieldId: 101, Nq: 2, PlaceholderGroup: []byte("raw")},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder.Reset()
			req := &internalpb.SearchRequest{
				CollectionID: 42, SchemaVersion: 3, FieldId: 103, Nq: 1,
				PlaceholderGroup: vector('s'), SubReqs: tc.subs, IsAdvanced: len(tc.subs) != 0,
			}
			before := proto.CloneOf(req)
			var b dag.Builder
			input := dag.AddInput[*internalpb.SearchRequest](&b, "request")
			node := EmbeddingNode{ID: "embed", Input: input, Binding: embeddingBinding(), QueryFieldIDs: tc.ids}
			require.Equal(t, frame.KindModel, node.Spec().Kind)
			packed, err := run(t, &b, input.Bind(req), dag.Add(&b, node))
			require.NoError(t, err)
			require.Equal(t, "db", db)
			require.Equal(t, paramtable.Get().CommonCfg.ClusterPrefix.GetValue(), cluster)
			require.True(t, proto.Equal(before, req))
			require.Equal(t, frame.PlaceholderFromEmbedding, packed.Source)
			require.EqualValues(t, 1, packed.OrigNQ)
			require.EqualValues(t, 7, packed.ValidNQ)
			require.EqualValues(t, 7, packed.Nq)
			require.Empty(t, packed.ValidData)
			applied, err := packed.ApplyToSearchRequest(req)
			require.NoError(t, err)
			if len(tc.subs) == 0 {
				require.Equal(t, vector('S'), applied.PlaceholderGroup)
				require.Empty(t, packed.SubPlaceholders)
			} else {
				require.Equal(t, []frame.PackedPath{
					{PlaceholderGroup: vector('H'), Nq: 5},
					{PlaceholderGroup: []byte("raw"), Nq: 2},
				}, packed.SubPlaceholders)
				require.EqualValues(t, 2, applied.SubReqs[0].Offset)
				require.NotSame(t, &req.SubReqs[1].PlaceholderGroup[0], &applied.SubReqs[1].PlaceholderGroup[0])
			}
			spans := recorder.Ended()
			require.Len(t, spans, 1)
			require.Equal(t, tc.name, spans[0].Name())
			events := spans[0].Events()
			require.Len(t, events, 2)
			require.Equal(t, "Create-function-udf", events[0].Name)
			require.Equal(t, "Call-function-udf", events[1].Name)
		})
	}
}

func TestEmbeddingFailureLeavesOriginalIntact(t *testing.T) {
	paramtable.Init()
	defer mockey.Mock(embedding.NewFunctionExecutor).Return(&embedding.FunctionExecutor{}, nil).Build().UnPatch()
	defer mockey.Mock((*embedding.FunctionExecutor).ProcessSearch).To(func(_ *embedding.FunctionExecutor, _ context.Context, work *internalpb.SearchRequest) error {
		work.SubReqs[0].PlaceholderGroup[0] = 'X'
		return merr.ErrFunctionFailed
	}).Build().UnPatch()
	req := &internalpb.SearchRequest{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{PlaceholderGroup: []byte("text")}}}
	node := EmbeddingNode{Binding: embeddingBinding(), QueryFieldIDs: []int64{103}}
	out, err := node.Embed(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrFunctionFailed)
	require.Nil(t, out.Output)
	require.Equal(t, []byte("text"), req.SubReqs[0].PlaceholderGroup)
}
