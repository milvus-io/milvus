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

package dataview

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestGlobalClusterPublicationScopeCAS(t *testing.T) {
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 100}
	target := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 3, Path: "files/cluster_snapshot/1/2/ch/100/3"}
	other := proto.Clone(target).(*clusteringpb.ClusterSnapshotRef)
	other.Scope.FieldId, other.Path = 101, "files/cluster_snapshot/1/2/ch/101/3"
	part := &viewpb.DataViewOfPartition{PartitionId: 2, SegmentIds: []int64{8, 9}, ClusterStats: []*clusteringpb.ClusterSnapshotRef{other}}
	view := &viewpb.DataViewOfCollection{CollectionId: 1, Shards: []*viewpb.DataViewOfShard{{Vchannel: "ch", Partitions: []*viewpb.DataViewOfPartition{part}}}}
	require.NoError(t, bindClusterSnapshot(view, 5, nil, target, []int64{8}))
	require.Equal(t, []int64{8, 9}, part.SegmentIds, "a flush since input freeze is unrelated")
	require.Len(t, part.ClusterStats, 2)
	require.True(t, proto.Equal(target, part.ClusterStats[0]))
	require.True(t, proto.Equal(other, part.ClusterStats[1]))
	require.ErrorIs(t, bindClusterSnapshot(view, 5, nil, target, []int64{8}), merr.ErrDataIntegrity, "only a durable group receipt authorizes idempotence")
	require.NoError(t, bindClusterSnapshot(view, 5, target, target, []int64{8}))
	require.ErrorIs(t, bindClusterSnapshot(view, 5, target, target, []int64{123}), merr.ErrDataIntegrity)
	require.ErrorIs(t, bindClusterSnapshot(&viewpb.DataViewOfCollection{}, 5, target, target, []int64{8}), merr.ErrDataIntegrity)
}

func TestGlobalClusterPublicationPreparedAndRecoveredView(t *testing.T) {
	ctx := t.Context()
	m, catalog := newTestManager()
	_, err := m.OnCreateCollection(ctx, CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"ch"}})
	require.NoError(t, err)
	flushAndCommit(t, m, FlushDataViewEvent{CollectionID: 1, Segments: []LoadableSegment{segment(8, "ch", 2)}})
	pinned, err := m.Latest(ctx, 1)
	require.NoError(t, err)
	defer pinned.Deref()
	flushAndCommit(t, m, FlushDataViewEvent{CollectionID: 1, Segments: []LoadableSegment{segment(9, "ch", 2)}})
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 100}
	target := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 3, Path: "files/cluster_snapshot/1/2/ch/100/3"}
	event := ChangeGroupDataViewEvent{
		CollectionID:             1,
		NewSegments:              []LoadableSegment{segment(10, "ch", 2)},
		SupersededSegmentIDs:     []int64{8},
		ClusterSourceIDs:         []int64{8},
		ClusterPlanID:            5,
		PublishedClusterSnapshot: target,
	}
	prepared, _, abort, err := m.PublishChange(ctx, event)
	require.NoError(t, err)
	abort()
	require.Empty(t, ClusterPartition(pinned.DataView(), scope).ClusterStats)
	views, err := catalog.ListAllDataViews(ctx)
	require.NoError(t, err)
	recovered, err := RecoverClusterChange(ctx, views, event)
	require.NoError(t, err)
	require.True(t, proto.Equal(prepared, recovered))
	require.Equal(t, []int64{9, 10}, ClusterPartition(recovered, scope).SegmentIds)
	publishAndCommit(t, m, event)
	latest, err := m.Latest(ctx, 1)
	require.NoError(t, err)
	defer latest.Deref()
	require.True(t, proto.Equal(recovered, latest.DataView()))
	_, _, _, err = m.PublishChange(ctx, event)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}
