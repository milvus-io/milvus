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

package metautil

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

func TestClusterStatsProducerPaths(t *testing.T) {
	require.Equal(t, "cluster_stats/1/2/3/100/4", BuildClusterStatsLogPath("", 1, 2, 3, 100, 4))
	require.Equal(t, "/tmp/data/cluster_stats/1/2/3/100/4", BuildClusterStatsLogPath("/tmp/data", 1, 2, 3, 100, 4))
	require.Equal(t, "files//root/cluster_snapshot/1/2/a%2Fb/100/5", BuildClusterStatsSnapshotPath("files//root", 1, 2, "a/b", 100, 5))
	require.Equal(t, "/legacy//segment/_stats/cluster.100/9", BuildClusterStatsLogPathV3("/legacy//segment", 100, 9))
}

func TestClusterSnapshotKeyRoundTrip(t *testing.T) {
	for _, root := range []string{"", "/", "/tmp/store", "remote//./prefix/../bucket/"} {
		for _, channel := range []string{"ch", "p/a%2Fb", ".", ".."} {
			key := BuildClusterStatsSnapshotPath(root, 1, 2, channel, 100, 5)
			require.NotContains(t, key[len(root):], "/../")
			scope, version, ok := ParseClusterStatsSnapshotPath(root, key)
			require.True(t, ok)
			require.Equal(t, channel, scope.GetChannel())
			require.Equal(t, int64(1), scope.GetCollectionId())
			require.Equal(t, int64(2), scope.GetPartitionId())
			require.Equal(t, int64(100), scope.GetFieldId())
			require.Equal(t, int64(5), version)
			require.True(t, MatchesClusterStatsSnapshotPath(&clusteringpb.ClusterSnapshotRef{Scope: scope, Version: version, Path: key}))
			_, _, ok = ParseClusterStatsSnapshotPath(root+"another-root", key)
			require.False(t, ok)
		}
	}
	for _, key := range []string{"other/cluster_snapshot/1/2/ch/3/4", "files/cluster_snapshot/1/2/%zz/3/4", "files/cluster_snapshot/1/2/ch/3/0", "files/cluster_snapshot/1/2/../3/4"} {
		_, _, ok := ParseClusterStatsSnapshotPath("files", key)
		require.False(t, ok, key)
	}
}

func TestClusterPublishedSegmentArtifactOwnership(t *testing.T) {
	require.True(t, MatchesClusterRowStatsPaths("files", "", 1, 2, 3, 4, []string{"files/cluster_stats/1/2/3/4/7"}))
	require.False(t, MatchesClusterRowStatsPaths("files", "", 1, 2, 3, 4, []string{"files/analyze_stats/1/rows"}))
	v3Path := BuildClusterStatsLogPathV3("legacy/insert_log/1/2/3", 4, 7)
	require.True(t, MatchesClusterRowStatsPaths("files", "legacy/insert_log/1/2/3", 1, 2, 3, 4, []string{v3Path}))
}

func TestClusterDeltaKeyRoundTrip(t *testing.T) {
	for _, root := range []string{"", "/", "/tmp/store", "remote//./prefix/../bucket/"} {
		for _, channel := range []string{"ch", "p/a%2Fb", ".", ".."} {
			key := BuildClusterDeltaPath(root, 1, 2, channel, 100, 55, 2)
			require.NotContains(t, key[len(root):], "/../")
			scope, deltaID, attempt, ok := ParseClusterDeltaPath(root, key)
			require.True(t, ok)
			require.Equal(t, channel, scope.GetChannel())
			require.Equal(t, int64(1), scope.GetCollectionId())
			require.Equal(t, int64(2), scope.GetPartitionId())
			require.Equal(t, int64(100), scope.GetFieldId())
			require.Equal(t, int64(55), deltaID)
			require.Equal(t, int64(2), attempt)
			require.True(t, MatchesClusterDeltaPath(&clusteringpb.ClusterDeltaRef{Scope: scope, DeltaId: deltaID, Path: key}))
			_, _, _, ok = ParseClusterDeltaPath(root+"another-root", key)
			require.False(t, ok)
		}
	}
	for _, key := range []string{"other/cluster_delta/1/2/ch/3/4/1", "files/cluster_delta/1/2/ch/3/4/0", "files/cluster_delta/1/2/ch/3/4", "files/cluster_delta/1/2/../3/4/1"} {
		_, _, _, ok := ParseClusterDeltaPath("files", key)
		require.False(t, ok, key)
	}
}
