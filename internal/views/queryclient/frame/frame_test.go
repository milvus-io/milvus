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

package frame

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRetainedPlansAndEmptyShards(t *testing.T) {
	ordinary := NewQueryBatch(nil, nil, nil, QueryOrdinary)
	require.Nil(t, ordinary.Plans)
	require.Nil(t, ordinary.ChannelSnapshots)
	empty := NewQueryBatch(nil, nil, []ShardPlan{}, QueryRetained)
	require.NotNil(t, empty.Plans)
	require.Empty(t, empty.Plans)
	require.NotNil(t, empty.ChannelSnapshots)

	plans := []ShardPlan{
		{ShardID: qviews.ShardID{VChannel: "a"}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 80}},
		{ShardID: qviews.ShardID{VChannel: "b"}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 120, TransformingTimetick: 150}},
	}
	binding := &ReadBinding{ReadSchema: &schemapb.CollectionSchema{Version: 0}, RetainedPlans: plans}
	results := []*internalpb.RetrieveResults{
		{FeatureBits: 4, ComputedResults: []*schemapb.FieldData{{FieldName: "computed"}}},
		{FeatureBits: 8, HasMoreResult: true},
	}
	batch := NewQueryBatch(results, binding, plans, QueryPercentile)
	require.Same(t, binding, batch.Binding)
	require.Equal(t, map[string]uint64{"a": 100, "b": 150}, batch.ChannelSnapshots)
	require.EqualValues(t, 12, batch.FeatureBits)
	require.True(t, batch.Results[1].GetHasMoreResult())
	require.Equal(t, "computed", batch.Results[0].GetComputedResults()[0].GetFieldName())
	require.Equal(t, QueryPercentile, batch.Purpose)
}

func TestNestedStorageCost(t *testing.T) {
	e := dag.NewExecutor(dag.ExecConfig{CostMerger: StorageCostMerger})
	cost := segcore.StorageCost{ScannedRemoteBytes: 3, ScannedTotalBytes: 7}
	var b dag.Builder
	output := dag.Add(&b, dag.NewFuncNode(dag.NodeSpec{ID: "scan", Kind: KindScan}, func(context.Context, *dag.ExecContext, dag.Inputs) (dag.Result[int], error) {
		return dag.Continue(1, cost), nil
	}))
	inner, err := b.Build(output.NodeID())
	require.NoError(t, err)
	for _, id := range []dag.NodeID{"a", "b"} {
		dag.Add(&b, dag.NestedQueryNode(dag.NodeSpec{ID: id, Kind: KindControl}, e, func(context.Context, dag.Inputs) (*dag.Graph, dag.Ref[int], error) {
			return inner, output, nil
		}))
	}
	g, err := b.Build("a", "b")
	require.NoError(t, err)
	r, err := e.Run(t.Context(), g)
	require.NoError(t, err)
	require.Equal(t, segcore.StorageCost{ScannedRemoteBytes: 6, ScannedTotalBytes: 14}, r.Cost)
	require.EqualValues(t, 3, cost.ScannedRemoteBytes)
	_, err = StorageCostMerger(42, cost)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	_, err = StorageCostMerger(cost, "invalid")
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}
