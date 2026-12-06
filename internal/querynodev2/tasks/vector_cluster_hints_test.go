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

package tasks

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	mock_segcore "github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

func clusterMember(t *testing.T, ctx context.Context, queries ...*clusteringpb.VectorQueryClusterHint) *SearchTask {
	task := newGroupMember(ctx, int64(len(queries)))
	task.req.Req.Nq = int64(len(queries))
	task.req.Req.FieldId = 100
	task.req.Req.MetricType = "L2"
	values := make([][]byte, len(queries))
	for i := range values {
		values[i] = []byte{0, 0, 0, 0}
	}
	task.placeholderGroup, _ = proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: values}}})
	task.req.VectorClusterHints = map[int64]*clusteringpb.VectorSegmentSearchHints{1: {SnapshotVersion: 7, ClusterGroupId: 19, FieldId: 100, NumRows: 80, Queries: queries}}
	return task
}

func TestClusterHintsSurviveCanceledOwnerRegroup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	owner := clusterMember(t, ctx, &clusteringpb.VectorQueryClusterHint{Present: true, ClusterIds: []int64{17}})
	empty := clusterMember(t, context.Background(), &clusteringpb.VectorQueryClusterHint{Present: true})
	normal := clusterMember(t, context.Background(), nil, &clusteringpb.VectorQueryClusterHint{Present: true, ClusterIds: []int64{99}})
	require.True(t, owner.Merge(empty))
	require.True(t, owner.Merge(normal))
	require.Len(t, owner.combinedClusterHints()[1].Queries, 4)
	cancel()
	next, dropped, _ := owner.PruneCanceled()
	require.Equal(t, 1, dropped)
	surviving := next.(*SearchTask)
	require.Same(t, empty, surviving)
	hints := surviving.combinedClusterHints()[1]
	require.Len(t, hints.Queries, 3)
	require.True(t, hints.Queries[0].Present)
	require.Empty(t, hints.Queries[0].ClusterIds)
	require.Nil(t, hints.Queries[1])
	require.Equal(t, []int64{99}, hints.Queries[2].ClusterIds)
	require.Equal(t, []int64{1, 2}, surviving.originNqs)
	require.NoError(t, surviving.combinePlaceHolderGroups())
	var ph commonpb.PlaceholderGroup
	require.NoError(t, proto.Unmarshal(surviving.placeholderGroup, &ph))
	require.Len(t, ph.Placeholders[0].Values, 3)
}

func TestClusterHintsRejectDifferentViewAndMalformedMissing(t *testing.T) {
	a := clusterMember(t, context.Background(), &clusteringpb.VectorQueryClusterHint{Present: true})
	b := clusterMember(t, context.Background(), &clusteringpb.VectorQueryClusterHint{Present: true})
	b.req.VectorClusterHints[1].SnapshotVersion++
	require.False(t, a.Merge(b))
	b.req.VectorClusterHints[1].SnapshotVersion--
	b.req.VectorClusterHints[1].Queries[0] = &clusteringpb.VectorQueryClusterHint{ClusterIds: []int64{7}}
	require.False(t, a.Merge(b))
}

// Ordinary leaves preserve all query rows across a CGo call and a canceled
// merged owner, including explicit empties produced by a pinned head.
func TestExecuteClusterMergedOriginalQueriesAndCancellation(t *testing.T) {
	const rows, topk, group = 32, 5, 19
	ts := setupTestSegments(t, 2, rows, setupOpts{SkipSearchReq: true})
	defer ts.cleanup()
	decode := func(task *SearchTask) *schemapb.SearchResultData {
		result := task.SearchResult()
		require.NotNil(t, result)
		if result.GetResultData() != nil {
			return result.GetResultData()
		}
		data := &schemapb.SearchResultData{}
		require.NoError(t, proto.Unmarshal(result.GetSlicedBlob(), data))
		return data
	}
	requests := make([]*querypb.SearchRequest, 2)
	want := make([]*schemapb.SearchResultData, 2)
	for i, nq := range []int64{1, 2} {
		req, err := mock_segcore.GenQueryRequest(ts.collection.GetCCollection(), ts.segIDs, nq, topk, testCollectionID)
		require.NoError(t, err)
		var plan planpb.PlanNode
		require.NoError(t, proto.Unmarshal(req.GetReq().GetSerializedExprPlan(), &plan))
		req.Req.FieldId = plan.GetVectorAnns().GetFieldId()
		req.VectorClusterHints = make(map[int64]*clusteringpb.VectorSegmentSearchHints)
		for j, segmentID := range ts.segIDs {
			loadInfo := ts.segs[j].LoadInfo()
			loadInfo.ClusterGroupId = group
			require.Equal(t, int64(rows), loadInfo.GetNumOfRows())
			queries := make([]*clusteringpb.VectorQueryClusterHint, nq)
			for q := range queries {
				queries[q] = &clusteringpb.VectorQueryClusterHint{Present: true}
			}
			if i == j {
				queries[0].ClusterIds = []int64{111}
			}
			req.VectorClusterHints[segmentID] = &clusteringpb.VectorSegmentSearchHints{SnapshotVersion: 7, ClusterGroupId: group, FieldId: req.Req.FieldId, NumRows: rows, Queries: queries}
		}
		requests[i] = proto.Clone(req).(*querypb.SearchRequest)
		standalone := NewSearchTask(context.Background(), ts.collection, ts.manager, req, 1)
		require.NoError(t, standalone.Execute())
		want[i] = decode(standalone)
	}
	require.Equal(t, []int64{topk}, want[0].GetTopks())
	require.Equal(t, []int64{topk, topk}, want[1].GetTopks())

	ctx, cancel := context.WithCancel(context.Background())
	owner := NewSearchTask(ctx, ts.collection, ts.manager, proto.Clone(requests[0]).(*querypb.SearchRequest), 1)
	first := NewSearchTask(context.Background(), ts.collection, ts.manager, requests[0], 1)
	second := NewSearchTask(context.Background(), ts.collection, ts.manager, requests[1], 1)
	require.True(t, owner.Merge(first))
	require.True(t, owner.Merge(second))
	cancel()
	next, dropped, err := owner.PruneCanceled()
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, dropped)
	require.Same(t, first, next)
	require.NoError(t, first.Execute())
	for i, task := range []*SearchTask{first, second} {
		got := decode(task)
		require.Equal(t, want[i].GetNumQueries(), got.GetNumQueries())
		require.Equal(t, want[i].GetTopks(), got.GetTopks())
		require.True(t, proto.Equal(want[i].GetIds(), got.GetIds()))
		require.Equal(t, want[i].GetScores(), got.GetScores())
	}
}
