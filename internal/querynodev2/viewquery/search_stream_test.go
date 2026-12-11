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

//go:build test && dynamic

package viewquery

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func mustMarshalPlanNode(t *testing.T, node *planpb.PlanNode) []byte {
	t.Helper()
	b, err := proto.Marshal(node)
	require.NoError(t, err)
	return b
}

func TestIsEligiblePlainANNSegmentIteratorRequest(t *testing.T) {
	plainPlan := mustMarshalPlanNode(t, &planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				FieldId: 101,
				QueryInfo: &planpb.QueryInfo{
					Topk:         10,
					MetricType:   "L2",
					RoundDecimal: -1,
				},
			},
		},
	})
	baseReq := func() *internalpb.SearchRequest {
		return &internalpb.SearchRequest{
			Nq:                 1,
			Topk:               10,
			PlaceholderGroup:   []byte("ph"),
			SerializedExprPlan: plainPlan,
		}
	}

	assert.True(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: baseReq()}))
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{
		Request: baseReq(),
		Options: &viewpb.SearchExecutionOptions{FilterOnly: true},
	}))

	multiQuery := baseReq()
	multiQuery.Nq = 2
	assert.True(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: multiQuery}))

	zeroQuery := baseReq()
	zeroQuery.Nq = 0
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: zeroQuery}))

	offsetReq := baseReq()
	offsetReq.Offset = 5
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: offsetReq}))

	groupBy := baseReq()
	groupBy.GroupByFieldId = 102
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: groupBy}))

	iterReq := baseReq()
	iterReq.IsIterator = true
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: iterReq}))

	recallReq := baseReq()
	recallReq.IsRecallEvaluation = true
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: recallReq}))

	scorerReq := baseReq()
	scorerReq.SerializedExprPlan = mustMarshalPlanNode(t, &planpb.PlanNode{
		Scorers: []*planpb.ScoreFunction{{Weight: 1.0}},
	})
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: scorerReq}))

	chainReq := baseReq()
	chainReq.SerializedExprPlan = mustMarshalPlanNode(t, &planpb.PlanNode{
		QuerynodeFunctionChains: []*schemapb.FunctionChain{{}},
	})
	assert.False(t, isEligiblePlainANNSegmentIteratorRequest(qnview.QNSearchSegmentTask{Request: chainReq}))
}

func TestResolveSegmentIteratorBatchSize(t *testing.T) {
	assert.Equal(t, int64(2400), resolveSegmentIteratorBatchSize(10000, 2400, 0))
	assert.Equal(t, int64(2400), resolveSegmentIteratorBatchSize(10000, 2400, 100))
	assert.Equal(t, int64(0), resolveSegmentIteratorBatchSize(10000, 2400, -1))
	assert.Equal(t, int64(0), resolveSegmentIteratorBatchSize(10000, 10000, 0))
	assert.Equal(t, int64(64), resolveSegmentIteratorBatchSize(10000, 10000, 64))
	assert.Equal(t, int64(100), resolveSegmentIteratorBatchSize(100, 100, 500))
}

func TestOpenSearchStreamDisabledByDefault(t *testing.T) {
	paramtable.Init()
	cfg := paramtable.Get()
	assert.Equal(t, int64(0), cfg.QueryNodeCfg.SearchSegmentIteratorBatchSize.GetAsInt64())
	assert.Equal(t, 5.0, cfg.QueryNodeCfg.SearchSegmentIteratorScaleFactor.GetAsFloat())

	handle := &releaseCountingHandle{
		fakeSealedSegmentHandle: fakeSealedSegmentHandle{
			id:      1,
			segment: fakeReadableSegment{id: 1, vchannel: "v1"},
		},
	}
	executor := NewDirectSegmentTaskExecutor(1, nil)
	stream, ok, err := executor.OpenSearchStream(context.Background(), []qnview.QNSearchSegmentTask{
		{
			Handle:  handle,
			Request: &internalpb.SearchRequest{Nq: 1, Topk: 10},
		},
	}, 1024)
	require.NoError(t, err)
	assert.False(t, ok)
	assert.Nil(t, stream)
	assert.Equal(t, 0, handle.releases)
}
