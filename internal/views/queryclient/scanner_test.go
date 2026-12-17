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

package queryclient

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestShardScannerKeepsBindingAndAttemptOptions(t *testing.T) {
	scanner := testViewClient(t, ViewQueryClientConfig{MaxRetries: 5}).scanner
	require.Equal(t, 5, scanner.MaxRetries())
	retry := viewerror.NewViewInvalidated("failed worker")
	binding := &frame.ReadBinding{ReadSchema: &schemapb.CollectionSchema{Version: 17}, MVCC: &viewpb.QueryPlanMVCC{GrowingTimetick: 13, TransformingTimetick: 11}}
	search := frame.CompiledSearchPlan{Request: &internalpb.SearchRequest{Nq: 1}, Binding: binding, ReduceStreamChunkBytes: 52}
	defer mockey.Mock((*shardScanner).scanSearch).To(func(_ *shardScanner, _ context.Context, r *searchScanRequest) (*searchScanResult, error) {
		require.Same(t, binding.MVCC, r.MVCC)
		require.Zero(t, r.BarrierMVCC)
		require.Same(t, search.Request, r.Req)
		require.Equal(t, 52, r.ReduceStreamChunkBytes)
		if r.AllowStreaming {
			require.Same(t, retry, r.RetryErrors[0])
			return &searchScanResult{Plans: []frame.ShardPlan{}}, nil
		}
		return nil, nil
	}).Build().UnPatch()
	_, _, err := scanner.SearchBatch(t.Context(), search)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	stream, err := scanner.openSearchStream(t.Context(), search, []error{retry})
	require.NoError(t, err)
	require.NotNil(t, stream.Batch.Plans)
	query := frame.CompiledQueryPlan{Request: &internalpb.RetrieveRequest{SchemaVersion: 17}, Binding: &frame.ReadBinding{
		BarrierMVCC: 45, ReadSchema: binding.ReadSchema, RetainedPlans: []frame.ShardPlan{},
	}, Purpose: frame.QueryRetained, ReduceStreamChunkBytes: 1024}
	defer mockey.Mock((*shardScanner).scanQuery).To(func(_ *shardScanner, _ context.Context, r *queryScanRequest) (*queryScanResult, error) {
		require.Same(t, query.Request, r.Req)
		require.Nil(t, r.MVCC)
		require.EqualValues(t, 45, r.BarrierMVCC)
		require.Equal(t, 1024, r.ReduceStreamChunkBytes)
		require.Same(t, binding.ReadSchema, r.Schema)
		if r.AllowStreaming {
			require.Same(t, retry, r.RetryErrors[0])
			return nil, nil
		}
		require.NotNil(t, r.Plans)
		require.Empty(t, r.Plans)
		return &queryScanResult{Plans: r.Plans}, nil
	}).Build().UnPatch()
	_, plans, err := scanner.QueryBatch(t.Context(), query)
	require.NoError(t, err)
	require.NotNil(t, plans)
	query.Binding.RetainedPlans = nil
	query.Purpose = frame.QueryOrdinary
	_, err = scanner.openQueryStream(t.Context(), query, []error{retry})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestScanRetainedSelectionAndTerminalError(t *testing.T) {
	probes := 0
	scanner := streamScanner(t, 5, func() error {
		probes++
		return merr.ErrCollectionNotLoaded
	})
	req := frame.RetainedScanRequest{
		Binding: &frame.ReadBinding{CollectionID: 7}, Purpose: frame.QueryRetained,
		Req: &internalpb.RetrieveRequest{CollectQueryReadUsage: true},
	}
	dispatch := mockey.Mock((*shardScanner).queryRetainedPlans).Return(nil, viewerror.NewViewNotFound("retired")).Build()
	defer dispatch.UnPatch()
	_, err := scanner.ScanRetained(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	req.Plans = []frame.ShardPlan{}
	empty, err := scanner.ScanRetained(t.Context(), req)
	require.NoError(t, err)
	require.Same(t, req.Binding, empty.Binding)
	require.NotNil(t, empty.Plans)
	require.Empty(t, empty.Plans)
	require.Empty(t, empty.Results)
	require.Equal(t, frame.QueryRetained, empty.Purpose)
	require.NotNil(t, empty.ReadUsage)
	require.Zero(t, empty.ReadUsage.GetDataBytes())
	require.Zero(t, dispatch.Times())
	require.Zero(t, probes)

	req.Plans = winningPlans()
	req.SkipLoadClassify = true
	_, err = scanner.ScanRetained(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrQueryViewNotReady)
	require.Equal(t, 1, dispatch.Times())
	require.Zero(t, probes)
	req.SkipLoadClassify = false
	_, err = scanner.ScanRetained(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)
	require.Equal(t, 2, dispatch.Times())
	require.Equal(t, 1, probes)
}

func TestScanRetainedWorkerAccounting(t *testing.T) {
	// Two workers share the active shard. The cost shard only reports
	// related bytes. The empty shard contributes a frontier without an RPC.
	plans := winningPlans()
	plans[0].WorkNodes = []qviews.WorkNode{qviews.NewQueryNode(1), qviews.NewQueryNode(2)}
	plans = append(plans, frame.ShardPlan{ShardID: qviews.ShardID{VChannel: "cost"}, WorkNodes: []qviews.WorkNode{qviews.NewQueryNode(3)}})
	req := frame.RetainedScanRequest{
		Binding: &frame.ReadBinding{ReadSchema: scanFixtureSchema()}, Plans: plans, Purpose: frame.QueryRetained,
		Req: &internalpb.RetrieveRequest{Limit: -1, CollectQueryReadUsage: true},
	}
	scanner := newShardScanner(ViewQueryClientConfig{}, nil, &fakeViewQueryServiceClient{}, nil)
	var calls atomic.Int32
	defer mockey.Mock((*fakeViewQueryServiceClient).QueryOnView).To(func(_ context.Context, worker qviews.WorkNode, r *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
		calls.Add(1)
		id := worker.(qviews.QueryNode).ID
		assert.NotSame(t, req.Req, r.GetLegacyReq())
		row := &internalpb.RetrieveResults{Status: merr.Success()}
		if id != 3 {
			row = queryChunk(id)
		}
		row.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: id * 10}
		if r.GetLegacyReq().GetCollectQueryReadUsage() {
			row.CostAggregation.QueryReadUsage = &internalpb.QueryReadUsage{DataBytes: uint64(id), ValidityBits: map[int64]uint64{101: uint64(id)}}
		}
		return &viewpb.QueryOnViewResponse{LegacyResults: row}, nil
	}).Build().UnPatch()
	for _, meter := range []bool{true, false} {
		req.Req.CollectQueryReadUsage = meter
		batch, err := scanner.ScanRetained(t.Context(), req)
		require.NoError(t, err)
		require.Len(t, batch.Results, 3)
		require.EqualValues(t, 3, calls.Swap(0))
		require.Equal(t, []int64{1, 2}, batch.Results[0].GetIds().GetIntId().GetData())
		require.EqualValues(t, 60, batch.RelatedDataSize)
		require.EqualValues(t, 4, batch.ScanCost.ScannedRemoteBytes)
		require.EqualValues(t, 14, batch.ScanCost.ScannedTotalBytes)
		require.Equal(t, map[string]uint64{"active": 8, "empty": 9, "cost": 0}, batch.ChannelSnapshots)
		if meter {
			require.EqualValues(t, 6, batch.ReadUsage.GetDataBytes())
			require.EqualValues(t, 6, batch.ReadUsage.GetValidityBits()[101])
		} else {
			require.Nil(t, batch.ReadUsage)
		}
	}
}
