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
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestClusterInputRevisionsSameSnapshot(t *testing.T) {
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 3}
	expected := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: "files/cluster_stats/1/2/ch/3/1"}
	group := &model.SegmentChangeGroup{
		Source:               model.SegmentChangeSourceClustering,
		SourceJobID:          5,
		CollectionID:         1,
		PartitionID:          2,
		VChannel:             "ch",
		SupersededSegmentIDs: []int64{8},
		Cluster: &model.ClusterChangeState{
			ExpectedSnapshot:  expected,
			PublishedSnapshot: &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 2, Path: "files/cluster_stats/1/2/ch/3/2"},
		},
	}
	source := &datapb.SegmentInfo{
		ID: 8, CollectionID: 1, PartitionID: 2, InsertChannel: "ch", Level: datapb.SegmentLevel_L2, State: commonpb.SegmentState_Flushed, NumOfRows: 2,
		Binlogs:                []*datapb.FieldBinlog{{FieldID: 20, Binlogs: []*datapb.Binlog{{LogID: 15, LogSize: 30}}}, {FieldID: 3, Binlogs: []*datapb.Binlog{{LogID: 45}}}},
		ClusterFieldId:         3,
		ClusterGroupId:         7,
		ClusterSnapshotVersion: 1,
		ClusterStatsLogs:       []*datapb.FieldBinlog{{FieldID: 3, Binlogs: []*datapb.Binlog{{LogID: 99, EntriesNum: 2}}}},
	}
	other := proto.Clone(source).(*datapb.SegmentInfo)
	other.ID, other.ClusterGroupId = 9, 11
	segments := map[int64]*datapb.SegmentInfo{8: source, 9: other}
	revisions := func() (string, error) {
		return clusterInputRevisions(group, []int64{8, 9}, func(id int64) *datapb.SegmentInfo { return segments[id] }, false)
	}
	base, err := revisions()
	require.NoError(t, err)
	// The catalog keys fields independently and fills old memory_size from log_size.
	source.Binlogs[0].Binlogs[0].MemorySize = 30
	source.Binlogs[0], source.Binlogs[1] = source.Binlogs[1], source.Binlogs[0]
	current, err := revisions()
	require.NoError(t, err)
	require.Equal(t, base, current)

	// Ordinary Mix on an unrelated L2 group does NOT perturb shuffle input revisions,
	// because historical counts live in scope-level cluster_count_file (pinned by ExpectedSnapshot).
	other.ClusterStatsLogs = []*datapb.FieldBinlog{{FieldID: 3, Binlogs: []*datapb.Binlog{{LogID: 1000, EntriesNum: 2}}}}
	current, err = revisions()
	require.NoError(t, err)
	require.Equal(t, base, current)

	// Changing ExpectedSnapshot changes the revision digest.
	group.Cluster.ExpectedSnapshot = &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 2, Path: "files/cluster_stats/1/2/ch/3/2"}
	current, err = revisions()
	require.NoError(t, err)
	require.NotEqual(t, base, current)
	group.Cluster.ExpectedSnapshot = expected

	other.ClusterGroupId = 7
	_, err = revisions()
	require.ErrorIs(t, err, merr.ErrDataIntegrity, "shuffle sources must include an entire visible group")
	other.ClusterFieldId = 111
	_, err = revisions()
	require.NoError(t, err, "an untouched L2 belonging only to another field is outside this scope")
	source.ClusterFieldId = 111
	_, err = revisions()
	require.ErrorIs(t, err, merr.ErrDataIntegrity, "a single-field commit cannot replace another field's assigned rows")
	source.ClusterFieldId = 3
	other.Level = datapb.SegmentLevel_L1
	current, err = revisions()
	require.NoError(t, err)
	require.Len(t, current, 64, "one SHA-256 hex digest for any number of L2 members")
	beforeChange := current
	source.Binlogs[0].Binlogs[0].LogID++
	current, err = revisions()
	require.NoError(t, err)
	require.NotEqual(t, beforeChange, current)
}

func TestClusterMaterializationIntentBindsEntireResult(t *testing.T) {
	a := &datapb.SegmentInfo{ID: 17, NumOfRows: 5, IsSorted: true, ManifestPath: "a", TextStatsLogs: map[int64]*datapb.TextIndexStats{3: {}, 4: {}}}
	b := &datapb.SegmentInfo{ID: 18, NumOfRows: 7, ManifestPath: "b"}
	intent, err := clusterMaterializationDigest([]*datapb.SegmentInfo{a, b})
	require.NoError(t, err)
	reordered, err := clusterMaterializationDigest([]*datapb.SegmentInfo{b, a})
	require.NoError(t, err)
	require.Equal(t, intent, reordered)
	for _, outputs := range [][]*datapb.SegmentInfo{nil, {a}, {b}} {
		digest, err := clusterMaterializationDigest(outputs)
		require.NoError(t, err)
		require.NotEqual(t, intent, digest)
	}
	b.IsSorted = true
	changed, err := clusterMaterializationDigest([]*datapb.SegmentInfo{a, b})
	require.NoError(t, err)
	require.NotEqual(t, intent, changed)
	_, err = clusterMaterializationDigest([]*datapb.SegmentInfo{a, a})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}
