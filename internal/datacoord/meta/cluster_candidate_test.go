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

package meta

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

type clusterDescriptorStore struct {
	objects map[string][]byte
	reads   map[string]int
}

func (*clusterDescriptorStore) RootPath() string { return "files" }
func (s *clusterDescriptorStore) Read(_ context.Context, key string) ([]byte, error) {
	s.reads[key]++
	if data, ok := s.objects[key]; ok {
		return data, nil
	}
	return nil, os.ErrNotExist
}
func (s *clusterDescriptorStore) Size(_ context.Context, key string) (int64, error) {
	if data, ok := s.objects[key]; ok {
		return int64(len(data)), nil
	}
	return 0, os.ErrNotExist
}

func TestClusterCandidateChecksOneDescriptorPerVersion(t *testing.T) {
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch", FieldId: 100}
	ref := func(version int64) *clusteringpb.ClusterSnapshotRef {
		return &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: version, Path: metautil.BuildClusterStatsSnapshotPath("files", 10, 20, "ch", 100, version)}
	}
	c := &model.ClusterChangeState{Kind: model.ClusterChangeKindTopologyReplace, ExpectedSnapshot: ref(1), PublishedSnapshot: ref(2)}
	g := &model.SegmentChangeGroup{GroupID: 3, SourceJobID: 55, Cluster: c}
	prefix := metautil.ClusterAttemptPrefix("files", 55, 1)
	s := &clusteringpb.ClusterStatsSnapshot{
		Scope:           scope,
		Version:         1,
		TopologyVersion: 1,
		FormatVersion:   clusterutil.SnapshotFormatVersion,
		DataType:        schemapb.DataType_FloatVector,
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        "L2",
				Dim:               1,
				ClusterIds:        []int64{10},
				ClusterGroupIds:   []int64{1},
				CentroidsFile:     prefix + "c",
				CentroidsFileSize: 4,
				HeadIndexFiles:    []string{prefix + "h"},
				HeadIndexVersion:  1,
				HeadIndexParams:   map[string]string{"index_type": "FLAT"},
				ClusterCountFile:  prefix + "cluster_counts",
			},
		},
	}
	validCounts, err := clusterutil.MarshalClusterCounts([]int64{5})
	require.NoError(t, err)
	store := &clusterDescriptorStore{objects: map[string][]byte{prefix + "c": make([]byte, 4), prefix + "c2": make([]byte, 4), prefix + "h": {1}, prefix + "h2": {1}, prefix + "cluster_counts": validCounts}, reads: map[string]int{}}
	put := func(key string) { data, err := proto.Marshal(s); require.NoError(t, err); store.objects[key] = data }
	check := func() error { _, _, err := loadClusterPublicationGroups(t.Context(), g, store, false); return err }
	put(c.ExpectedSnapshot.Path)
	s.Version = 2
	s.TopologyVersion = 2
	s.GetVector().CentroidsFile = prefix + "c2"
	s.GetVector().HeadIndexFiles = []string{prefix + "h2"}
	s.GetVector().Dim = 2 // invalid dim change on retrain
	put(c.PublishedSnapshot.Path)
	require.ErrorIs(t, check(), merr.ErrDataIntegrity)
	require.Equal(t, map[string]int{c.ExpectedSnapshot.Path: 1, c.PublishedSnapshot.Path: 1}, store.reads)

	s.GetVector().Dim = 1
	s.GetVector().ClusterGroupIds[0] = 2 // topology replacement may assign new groups
	put(c.PublishedSnapshot.Path)
	clear(store.reads)
	require.NoError(t, check())
	require.Equal(t, map[string]int{c.ExpectedSnapshot.Path: 1, c.PublishedSnapshot.Path: 1, prefix + "cluster_counts": 1}, store.reads)

	delete(store.objects, c.ExpectedSnapshot.Path)
	require.Error(t, check())
	put(c.PublishedSnapshot.Path)
	put(c.ExpectedSnapshot.Path) // wrong descriptor version at the frozen key
	require.ErrorIs(t, check(), merr.ErrDataIntegrity)
	clear(store.reads)
	c.ExpectedSnapshot = c.PublishedSnapshot
	require.NoError(t, check())
	require.Empty(t, store.reads)
	c.ExpectedSnapshot = nil
	require.NoError(t, check())
	require.Equal(t, map[string]int{c.PublishedSnapshot.Path: 1, prefix + "cluster_counts": 1}, store.reads)
}

func TestClusterCandidateWrongVersionIsPermanent(t *testing.T) {
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch", FieldId: 100}
	ref := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: metautil.BuildClusterStatsSnapshotPath("files", 10, 20, "ch", 100, 1)}
	g := &model.SegmentChangeGroup{GroupID: 3, SourceJobID: 55, Cluster: &model.ClusterChangeState{Kind: model.ClusterChangeKindTopologyReplace, PublishedSnapshot: ref}}
	prefix := metautil.ClusterAttemptPrefix("files", 55, 1)
	s := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:   clusterutil.SnapshotFormatVersion,
		Scope:           scope,
		Version:         2,
		TopologyVersion: 2,
		DataType:        schemapb.DataType_FloatVector,
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        "L2",
				Dim:               1,
				ClusterIds:        []int64{1},
				ClusterGroupIds:   []int64{1},
				CentroidsFile:     prefix + "c",
				CentroidsFileSize: 4,
				HeadIndexFiles:    []string{prefix + "h"},
				HeadIndexVersion:  1,
				HeadIndexParams:   map[string]string{"index_type": "FLAT"},
				ClusterCountFile:  prefix + "cluster_counts",
			},
		},
	}
	store := &clusterDescriptorStore{objects: map[string][]byte{}, reads: map[string]int{}}
	_, _, err := loadClusterPublicationGroups(t.Context(), g, store, true)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NotErrorIs(t, err, merr.ErrDataIntegrity)
	payload, err := proto.Marshal(s)
	require.NoError(t, err)
	store.objects[ref.Path] = payload
	_, _, err = loadClusterPublicationGroups(t.Context(), g, store, true)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}
