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

func BuildClusterStatsLogPath(root string, collectionID, partitionID, segmentID, fieldID, logID int64) string {
	return appendClusterStoragePath(root, common.SegmentClusterStatsLogPath+"/"+JoinIDPath(collectionID, partitionID, segmentID, fieldID, logID))
}

// V3 writes append to the actual manifest base, including a legacy local root.
func BuildClusterStatsLogPathV3(manifestBase string, fieldID, logID int64) string {
	return appendClusterStoragePath(manifestBase, "_stats/cluster."+JoinIDPath(fieldID, logID))
}

func BuildClusterAnalyzeResultPath(root string, analyzeTaskID, analyzeVersion int64) string {
	return appendClusterStoragePath(root, common.AnalyzeStatsPath+"/"+JoinIDPath(analyzeTaskID, analyzeVersion))
}

func BuildClusterCentroidsPath(analyzeResultPath string, collectionID, partitionID, fieldID int64) string {
	return appendClusterStoragePath(analyzeResultPath, JoinIDPath(collectionID, partitionID, fieldID)+"/"+common.Centroids)
}

func BuildClusterAssignmentPath(analyzeResultPath string, collectionID, partitionID, fieldID, segmentID int64) string {
	return appendClusterStoragePath(analyzeResultPath, JoinIDPath(collectionID, partitionID, fieldID, segmentID)+"/assignments.parquet")
}

func BuildClusterDriftPartialPath(root string, planID, attempt int64) string {
	return ClusterAttemptPrefix(root, planID, attempt) + "drift_partial"
}

func ParseClusterDriftPartialPath(root, key string) (int64, int64, bool) {
	suffix, ok := strings.CutPrefix(key, ClusterAttemptsPrefix(root))
	if !ok {
		return 0, 0, false
	}
	parts := strings.SplitN(suffix, "/", 4)
	if len(parts) != 3 || parts[2] != "drift_partial" {
		return 0, 0, false
	}
	planID, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || planID <= 0 {
		return 0, 0, false
	}
	attempt, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || attempt <= 0 || BuildClusterDriftPartialPath(root, planID, attempt) != key {
		return 0, 0, false
	}
	return planID, attempt, true
}

func ClusterDeltasPrefix(root string) string {
	return appendClusterStoragePath(root, common.ClusterDeltaPath+"/")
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

// BuildClusterDeltaPath builds the canonical object-storage path for one MCDP delta file:
// <root>/cluster_delta/<collectionID>/<partitionID>/<escapedChannel>/<fieldID>/<deltaID>/<attempt>
func BuildClusterDeltaPath(root string, collectionID, partitionID int64, channel string, fieldID, deltaID, attempt int64) string {
	return appendClusterStoragePath(root, common.ClusterDeltaPath+"/"+JoinIDPath(collectionID, partitionID)+"/"+escapeClusterChannel(channel)+"/"+JoinIDPath(fieldID, deltaID, attempt))
}

// MatchesClusterDeltaPath verifies that ref.Path matches ref's scope and delta_id (any positive attempt).
func MatchesClusterDeltaPath(ref *clusteringpb.ClusterDeltaRef) bool {
	scope := ref.GetScope()
	if scope.GetCollectionId() <= 0 || scope.GetPartitionId() <= 0 || scope.GetChannel() == "" || scope.GetFieldId() <= 0 || ref.GetDeltaId() <= 0 {
		return false
	}
	prefix := common.ClusterDeltaPath + "/" + JoinIDPath(scope.GetCollectionId(), scope.GetPartitionId()) + "/" + escapeClusterChannel(scope.GetChannel()) + "/" + JoinIDPath(scope.GetFieldId(), ref.GetDeltaId()) + "/"
	key := ref.GetPath()
	var suffix string
	if after, ok := strings.CutPrefix(key, prefix); ok {
		suffix = after
	} else if idx := strings.LastIndex(key, "/"+prefix); idx >= 0 {
		suffix = key[idx+1+len(prefix):]
	} else {
		return false
	}
	attempt, err := strconv.ParseInt(suffix, 10, 64)
	return err == nil && attempt > 0 && strconv.FormatInt(attempt, 10) == suffix
}

// ParseClusterDeltaPath verifies the exact owning root and canonical scope/delta/attempt encoding.
func ParseClusterDeltaPath(root, key string) (*clusteringpb.ClusterScope, int64, int64, bool) {
	suffix, ok := strings.CutPrefix(key, ClusterDeltasPrefix(root))
	parts := strings.SplitN(suffix, "/", 7)
	if !ok || len(parts) != 6 {
		return nil, 0, 0, false
	}
	ids := [5]int64{}
	for i, part := range []string{parts[0], parts[1], parts[3], parts[4], parts[5]} {
		v, err := strconv.ParseInt(part, 10, 64)
		if err != nil || v <= 0 {
			return nil, 0, 0, false
		}
		ids[i] = v
	}
	channel, err := url.PathUnescape(parts[2])
	if err != nil || channel == "" || BuildClusterDeltaPath(root, ids[0], ids[1], channel, ids[2], ids[3], ids[4]) != key {
		return nil, 0, 0, false
	}
	return &clusteringpb.ClusterScope{CollectionId: ids[0], PartitionId: ids[1], Channel: channel, FieldId: ids[2]}, ids[3], ids[4], true
}

func BuildClusterStatsSnapshotPath(root string, collectionID, partitionID int64, channel string, fieldID, version int64) string {
	return appendClusterStoragePath(root, common.ClusterStatsSnapshotPath+"/"+JoinIDPath(collectionID, partitionID)+"/"+escapeClusterChannel(channel)+"/"+JoinIDPath(fieldID, version))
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

// ParseClusterStatsSnapshotPath verifies the exact owning root and canonical
// scope encoding. A near-matching key must never identify a snapshot for GC.
func ParseClusterStatsSnapshotPath(root, key string) (*clusteringpb.ClusterScope, int64, bool) {
	suffix, ok := strings.CutPrefix(key, appendClusterStoragePath(root, common.ClusterStatsSnapshotPath+"/"))
	parts := strings.SplitN(suffix, "/", 6)
	if !ok || len(parts) != 5 {
		return nil, 0, false
	}
	ids := [4]int64{}
	for i, part := range []string{parts[0], parts[1], parts[3], parts[4]} {
		v, err := strconv.ParseInt(part, 10, 64)
		if err != nil || v <= 0 {
			return nil, 0, false
		}
		ids[i] = v
	}
	channel, err := url.PathUnescape(parts[2])
	if err != nil || channel == "" || BuildClusterStatsSnapshotPath(root, ids[0], ids[1], channel, ids[2], ids[3]) != key {
		return nil, 0, false
	}
	return &clusteringpb.ClusterScope{CollectionId: ids[0], PartitionId: ids[1], Channel: channel, FieldId: ids[2]}, ids[3], true
}

func ClusterAttemptsPrefix(root string) string {
	return appendClusterStoragePath(root, common.ClusterAttemptPath+"/")
}

// ClusterAttemptPrefix owns the centroid, head, and cluster_count objects for one upload.
// The trailing slash is part of the prefix, so attempts 1 and 10 are disjoint.
func ClusterAttemptPrefix(root string, planID, attempt int64) string {
	return ClusterAttemptsPrefix(root) + JoinIDPath(planID, attempt) + "/"
}

func IsClusterAttemptObject(root string, planID, attempt int64, key string) bool {
	name, ok := strings.CutPrefix(key, ClusterAttemptPrefix(root, planID, attempt))
	return ok && planID > 0 && attempt > 0 && name != "." && name != "drift_partial" && !strings.Contains(name, `\`) && fs.ValidPath(name)
}

// MatchesClusterRowStatsPaths verifies the concrete owning segment and column.
func MatchesClusterRowStatsPaths(root, manifestBase string, collection, partition, segment, field int64, paths []string) bool {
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
			if key != BuildClusterStatsLogPathV3(manifestBase, field, id) {
				return false
			}
		} else if key != BuildClusterStatsLogPath(root, collection, partition, segment, field, id) {
			return false
		}
	}
	return true
}
