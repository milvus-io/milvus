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

package execution

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/cgo"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func buildHintedSearchRequest(t *testing.T, segID int64, topk int64, queries ...*clusteringpb.VectorQueryClusterHint) *querypb.SearchRequest {
	t.Helper()
	nq := int64(len(queries))
	values := make([][]byte, nq)
	for i := range values {
		values[i] = []byte{0, 0, 0, 0}
	}
	ph, err := proto.Marshal(&commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{{
			Tag:    "$0",
			Type:   commonpb.PlaceholderType_FloatVector,
			Values: values,
		}},
	})
	require.NoError(t, err)
	req := &querypb.SearchRequest{
		Scope:      querypb.DataScope_Historical,
		SegmentIDs: []int64{segID},
		Req: &internalpb.SearchRequest{
			Nq:                      nq,
			Topk:                    topk,
			FieldId:                 100,
			MetricType:              "L2",
			PlaceholderGroup:        ph,
			CollectionTtlTimestamps: 1000,
			EntityTtlPhysicalTime:   5000,
			ConsistencyLevel:        commonpb.ConsistencyLevel_Strong,
		},
		VectorClusterHints: map[int64]*clusteringpb.VectorSegmentSearchHints{
			segID: {
				SnapshotVersion: 7,
				ClusterGroupId:  19,
				FieldId:         100,
				NumRows:         80,
				Queries:         queries,
			},
		},
	}
	return req
}

func TestCompatibleSegmentClusterHintsAndConcatenation(t *testing.T) {
	const segID = int64(1)
	r1 := buildHintedSearchRequest(t, segID, 10,
		&clusteringpb.VectorQueryClusterHint{
			Mode:       clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST,
			ClusterIds: []int32{17},
		},
	)
	r2 := buildHintedSearchRequest(t, segID, 10,
		&clusteringpb.VectorQueryClusterHint{Mode: clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY},
	)
	r3 := buildHintedSearchRequest(t, segID, 10,
		&clusteringpb.VectorQueryClusterHint{Mode: clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK},
		&clusteringpb.VectorQueryClusterHint{Mode: clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST, ClusterIds: []int32{99, 12}},
	)

	require.True(t, CompatibleSegmentClusterHints(segID, []*querypb.SearchRequest{r1}, r2))
	require.True(t, CompatibleSegmentClusterHints(segID, []*querypb.SearchRequest{r1, r2}, r3))

	merged := NewSearch(context.Background(), nil, r1, 1)
	merged.AddMember(NewSearch(context.Background(), nil, r2, 1))
	merged.AddMember(NewSearch(context.Background(), nil, r3, 1))
	require.NoError(t, merged.combinePlaceHolderGroups())

	hints := merged.combinedSegmentClusterHints(segID)[segID]
	require.NotNil(t, hints)
	require.Len(t, hints.GetQueries(), 4)
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST, hints.Queries[0].GetMode())
	require.Equal(t, []int32{17}, hints.Queries[0].GetClusterIds())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY, hints.Queries[1].GetMode())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_UNCONSTRAINED_FALLBACK, hints.Queries[2].GetMode())
	require.Equal(t, clusteringpb.VectorQueryClusterHint_HINT_MODE_CLUSTER_LIST, hints.Queries[3].GetMode())
	require.Equal(t, []int32{99, 12}, hints.Queries[3].GetClusterIds())

	// Reject SnapshotVersion mismatch
	diffVer := proto.Clone(r2).(*querypb.SearchRequest)
	diffVer.VectorClusterHints[segID].SnapshotVersion++
	require.False(t, CompatibleSegmentClusterHints(segID, []*querypb.SearchRequest{r1}, diffVer))

	// Reject strict Topk mismatch when hints are present
	diffTopK := buildHintedSearchRequest(t, segID, 20,
		&clusteringpb.VectorQueryClusterHint{Mode: clusteringpb.VectorQueryClusterHint_HINT_MODE_PRUNED_EMPTY},
	)
	require.False(t, CompatibleSegmentClusterHints(segID, []*querypb.SearchRequest{r1}, diffTopK))

	// Reject TTL / Consistency mismatch
	diffTTL := proto.Clone(r2).(*querypb.SearchRequest)
	diffTTL.Req.CollectionTtlTimestamps = 2000
	require.False(t, CompatibleSegmentClusterHints(segID, []*querypb.SearchRequest{r1}, diffTTL))
}

func TestCGOAsyncNilCFutureFailsSafelyWithoutSIGSEGV(t *testing.T) {
	fut := cgo.Async(context.Background(), func() cgo.CFuturePtr {
		return nil
	})
	defer fut.Release()

	fut.BlockUntilReady()
	ptr, err := fut.BlockAndLeakyGet()
	require.Nil(t, ptr)
	require.Error(t, err)
	require.True(t, merr.IsSegcoreAllocationFailure(err))
	require.Contains(t, err.Error(), "nil CFuture returned by CGO")

	_, secondErr := fut.BlockAndLeakyGet()
	require.ErrorIs(t, secondErr, merr.ErrServiceInternal)
}
