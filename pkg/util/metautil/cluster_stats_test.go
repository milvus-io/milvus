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

func TestClusterStatsSnapshotPathRoundTrip(t *testing.T) {
	for _, root := range []string{"files", "/tmp//milvus/../files/", ""} {
		for _, channel := range []string{"by-dev-rootcoord-dml_0_1v0", "channel/with/slash", "..", "."} {
			for _, attempt := range []string{"", NewClusterSnapshotAttemptID()} {
				key := BuildClusterStatsSnapshotAttemptPath(root, 1, 2, channel, 100, 3, 5, attempt)
				scope, analyzeVer, version, parsedAttempt, ok := ParseClusterStatsSnapshotPathAttempt(root, key)
				require.True(t, ok, "key=%s", key)
				require.Equal(t, int64(1), scope.GetCollectionId())
				require.Equal(t, int64(2), scope.GetPartitionId())
				require.Equal(t, channel, scope.GetChannel())
				require.Equal(t, int64(100), scope.GetFieldId())
				require.Equal(t, int64(3), analyzeVer)
				require.Equal(t, int64(5), version)
				require.Equal(t, attempt, parsedAttempt)

				ref := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: version, Path: key}
				require.True(t, MatchesClusterStatsSnapshotPath(ref))
				gotAnalyzeVer, ok := ParseClusterSnapshotRefAnalyzeVersion(ref)
				require.True(t, ok)
				require.Equal(t, int64(3), gotAnalyzeVer)

				rotated, ok := RotateClusterStatsSnapshotAttemptPath(ref)
				require.True(t, ok)
				require.NotEqual(t, key, rotated)
				rotScope, rotAnalyzeVer, rotVer, rotAtt, ok := ParseClusterStatsSnapshotPathAttempt(root, rotated)
				require.True(t, ok)
				require.Equal(t, channel, rotScope.GetChannel())
				require.Equal(t, int64(3), rotAnalyzeVer)
				require.Equal(t, int64(5), rotVer)
				require.NotEmpty(t, rotAtt)

				dir := BuildClusterStatsSnapshotAttemptDir(root, 1, 2, channel, 100, 3, 5, attempt)
				gotDir, ok := ClusterSnapshotDirFromPath(key)
				require.True(t, ok)
				require.Equal(t, dir, gotDir)
				require.True(t, IsClusterSnapshotAttemptArtifact(root, scope, 3, version, attempt, dir+"centroids.parquet"))
				require.True(t, IsClusterSnapshotAttemptArtifact(root, scope, 3, version, attempt, dir+"head/index"))
				require.False(t, IsClusterSnapshotAttemptArtifact(root, scope, 3, version, attempt, key))
				require.False(t, IsClusterSnapshotAttemptArtifact(root, scope, 2, version, attempt, dir+"centroids.parquet"))
				parsedScope, parsedAnalyzeVer, parsedVer, parsedAttemptObj, rel, objOK := ParseClusterSnapshotObjectAttempt(root, dir+"head/index")
				require.True(t, objOK)
				require.Equal(t, channel, parsedScope.GetChannel())
				require.Equal(t, int64(3), parsedAnalyzeVer)
				require.Equal(t, int64(5), parsedVer)
				require.Equal(t, attempt, parsedAttemptObj)
				require.Equal(t, "head/index", rel)
				_, _, _, ok = ParseClusterStatsSnapshotPath(root, dir+"centroids.parquet")
				require.False(t, ok)
				_, _, _, ok = ParseClusterStatsSnapshotPath(root+"another-root", key)
				require.False(t, ok)
			}
		}
	}
	for _, key := range []string{
		"other/cluster_snapshot/1/2/ch/3/1/4/snapshot",
		"files/cluster_snapshot/1/2/ch/3/4/snapshot", // missing <analyze_version>
		"files/cluster_snapshot/1/2/ch/3/0/4/snapshot",
		"files/cluster_snapshot/1/2/%zz/3/1/4/snapshot",
		"files/cluster_snapshot/1/2/ch/3/1/0/snapshot",
		"files/cluster_snapshot/1/2/ch/3/1/4-/snapshot",
		"files/cluster_snapshot/1/2/ch/3/1/4-bad-dash/snapshot",
		"files/cluster_snapshot/1/2/../3/1/4/snapshot",
	} {
		_, _, _, ok := ParseClusterStatsSnapshotPath("files", key)
		require.False(t, ok, key)
	}
}

func TestClusterPublishedSegmentArtifactOwnership(t *testing.T) {
	require.True(t, MatchesVectorClusterLogPaths("files", "", 1, 2, 3, 4, []string{"files/cluster_stats/1/2/3/4/7"}))
	require.False(t, MatchesVectorClusterLogPaths("files", "", 1, 2, 3, 4, []string{"files/cluster_stats/1/2/3/4/7.parquet"}))
	require.False(t, MatchesVectorClusterLogPaths("files", "", 1, 2, 3, 4, []string{"files/analyze_stats/1/rows"}))
	v3Path := BuildVectorClusterLogPathV3("legacy/insert_log/1/2/3", 4, 7)
	require.True(t, MatchesVectorClusterLogPaths("files", "legacy/insert_log/1/2/3", 4, 7, 3, 4, []string{v3Path}))

	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch/0", FieldId: 100}
	dp := BuildClusterDeltaPath("files", scope, 42)
	require.Equal(t, "files/cluster_delta/1/2/ch%2F0/100/42.parquet", dp)
	gotScope, logID, ok := ParseClusterDeltaPath("files", dp)
	require.True(t, ok)
	require.Equal(t, int64(42), logID)
	require.Equal(t, "ch/0", gotScope.GetChannel())
}
