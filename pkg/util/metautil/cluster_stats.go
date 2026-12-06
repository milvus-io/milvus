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
	"io/fs"
	"net/url"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

// A remote complete key can contain literal ".", ".." and duplicate slashes.
// Only the boundary separator between root and newly owned path is added.
func appendClusterStoragePath(root, suffix string) string {
	if root == "" || strings.HasSuffix(root, "/") {
		return root + suffix
	}
	return root + "/" + suffix
}

func BuildVectorClusterLogPath(root string, collectionID, partitionID, segmentID, fieldID, logID int64) string {
	return appendClusterStoragePath(root, common.SegmentClusterStatsLogPath+"/"+JoinIDPath(collectionID, partitionID, segmentID, fieldID, logID))
}

// V3 writes append to the actual manifest base, including a legacy local root.
func BuildVectorClusterLogPathV3(manifestBase string, fieldID, logID int64) string {
	return appendClusterStoragePath(manifestBase, "_stats/cluster."+JoinIDPath(fieldID, logID))
}

func BuildClusterAnalyzeResultPath(root string, analyzeTaskID, analyzeVersion int64) string {
	return appendClusterStoragePath(root, common.AnalyzeStatsPath+"/"+JoinIDPath(analyzeTaskID, analyzeVersion))
}

func BuildVectorCentroidsPath(analyzeResultPath string, collectionID, partitionID, fieldID int64) string {
	return appendClusterStoragePath(analyzeResultPath, JoinIDPath(collectionID, partitionID, fieldID)+"/"+common.Centroids)
}

func escapeClusterChannel(channel string) string {
	ch := url.PathEscape(channel)
	// PathEscape leaves dot segments unchanged. These must remain distinct
	// channel names on both local filesystems and object stores.
	if ch == "." || ch == ".." {
		ch = strings.ReplaceAll(ch, ".", "%2E")
	}
	return ch
}

// ClusterSnapshotFile is the descriptor file name inside each snapshot version directory:
// <root>/cluster_snapshot/<collection>/<partition>/<escaped-channel>/<field>/<version>/snapshot
const ClusterSnapshotFile = "snapshot"

// BuildClusterStatsSnapshotDir returns the version directory prefix (with trailing slash)
// that owns both the snapshot descriptor and any newly written vector artifacts
// (centroids.bin, cluster_counts.bin, head/*) for a single snapshot version.
func BuildClusterStatsSnapshotDir(root string, collectionID, partitionID int64, channel string, fieldID, version int64) string {
	return appendClusterStoragePath(root, common.ClusterStatsSnapshotPath+"/"+JoinIDPath(collectionID, partitionID)+"/"+escapeClusterChannel(channel)+"/"+JoinIDPath(fieldID, version)+"/")
}

func BuildClusterStatsSnapshotPath(root string, collectionID, partitionID int64, channel string, fieldID, version int64) string {
	return BuildClusterStatsSnapshotDir(root, collectionID, partitionID, channel, fieldID, version) + ClusterSnapshotFile
}

// MatchesClusterStatsSnapshotPath checks the identity encoded in a complete
// key when the catalog only knows the scope and version. Callers that also
// own a configured root can check that boundary with ParseClusterStatsSnapshotPath.
func MatchesClusterStatsSnapshotPath(ref *clusteringpb.ClusterSnapshotRef) bool {
	scope := ref.GetScope()
	if scope.GetCollectionId() <= 0 || scope.GetPartitionId() <= 0 || scope.GetChannel() == "" || scope.GetFieldId() <= 0 || ref.GetVersion() <= 0 {
		return false
	}
	suffix := BuildClusterStatsSnapshotPath("", scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), ref.GetVersion())
	key := ref.GetPath()
	return key == suffix || strings.HasSuffix(key, "/"+suffix)
}

// ParseClusterSnapshotObject verifies the exact owning root and canonical
// scope/version directory encoding for any object under <root>/cluster_snapshot/,
// returning its scope, version, and relative object path within that version directory.
func ParseClusterSnapshotObject(root, key string) (*clusteringpb.ClusterScope, int64, string, bool) {
	suffix, ok := strings.CutPrefix(key, ClusterSnapshotsPrefix(root))
	if !ok {
		return nil, 0, "", false
	}
	parts := strings.SplitN(suffix, "/", 6)
	if len(parts) != 6 {
		return nil, 0, "", false
	}
	ids := [4]int64{}
	for i, part := range []string{parts[0], parts[1], parts[3], parts[4]} {
		v, err := strconv.ParseInt(part, 10, 64)
		if err != nil || v <= 0 {
			return nil, 0, "", false
		}
		ids[i] = v
	}
	channel, err := url.PathUnescape(parts[2])
	rel := parts[5]
	if err != nil || channel == "" || rel == "" || rel == "." || strings.Contains(rel, `\`) || !fs.ValidPath(rel) {
		return nil, 0, "", false
	}
	if BuildClusterStatsSnapshotDir(root, ids[0], ids[1], channel, ids[2], ids[3])+rel != key {
		return nil, 0, "", false
	}
	return &clusteringpb.ClusterScope{CollectionId: ids[0], PartitionId: ids[1], Channel: channel, FieldId: ids[2]}, ids[3], rel, true
}

// ParseClusterStatsSnapshotPath verifies the exact owning root and canonical
// descriptor key (.../<version>/snapshot). A near-matching key or sibling
// artifact object must never identify a snapshot descriptor.
func ParseClusterStatsSnapshotPath(root, key string) (*clusteringpb.ClusterScope, int64, bool) {
	scope, version, rel, ok := ParseClusterSnapshotObject(root, key)
	if !ok || rel != ClusterSnapshotFile {
		return nil, 0, false
	}
	return scope, version, true
}

func ClusterSnapshotsPrefix(root string) string {
	return appendClusterStoragePath(root, common.ClusterStatsSnapshotPath+"/")
}

// IsClusterSnapshotArtifact verifies that key is a non-descriptor artifact object
// (e.g. centroids.bin, cluster_counts.bin, head/*) inside the snapshot version directory.
func IsClusterSnapshotArtifact(root string, scope *clusteringpb.ClusterScope, version int64, key string) bool {
	if scope == nil || scope.GetCollectionId() <= 0 || scope.GetPartitionId() <= 0 || scope.GetChannel() == "" || scope.GetFieldId() <= 0 || version <= 0 {
		return false
	}
	dir := BuildClusterStatsSnapshotDir(root, scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), version)
	name, ok := strings.CutPrefix(key, dir)
	return ok && name != "" && name != "." && name != ClusterSnapshotFile && !strings.Contains(name, `\`) && fs.ValidPath(name)
}

// MatchesVectorClusterLogPaths verifies the concrete owning segment and column.
func MatchesVectorClusterLogPaths(root, manifestBase string, collection, partition, segment, field int64, paths []string) bool {
	if field <= 0 {
		return false
	}
	for _, key := range paths {
		idx := strings.LastIndexByte(key, '/')
		if idx < 0 {
			return false
		}
		id, err := strconv.ParseInt(key[idx+1:], 10, 64)
		if err != nil || id <= 0 {
			return false
		}
		if manifestBase != "" {
			if key != BuildVectorClusterLogPathV3(manifestBase, field, id) {
				return false
			}
		} else if key != BuildVectorClusterLogPath(root, collection, partition, segment, field, id) {
			return false
		}
	}
	return true
}
