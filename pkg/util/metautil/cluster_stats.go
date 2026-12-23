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
	"crypto/rand"
	"encoding/hex"
	"io/fs"
	"net/url"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

func appendClusterStoragePath(root, suffix string) string {
	if root == "" || strings.HasSuffix(root, "/") {
		return root + suffix
	}
	return root + "/" + suffix
}

func BuildVectorClusterLogPath(root string, collectionID, partitionID, segmentID, fieldID, logID int64) string {
	return appendClusterStoragePath(root, common.SegmentClusterStatsLogPath+"/"+JoinIDPath(collectionID, partitionID, segmentID, fieldID, logID))
}

// BuildVectorClusterLogPathV3 appends the per-segment MCLV file under a StorageV3 manifest base directory.
func BuildVectorClusterLogPathV3(manifestBase string, fieldID, logID int64) string {
	return appendClusterStoragePath(manifestBase, "_stats/cluster."+JoinIDPath(fieldID, logID)+".parquet")
}

func escapeClusterChannel(channel string) string {
	ch := url.PathEscape(channel)
	if ch == "." || ch == ".." {
		ch = strings.ReplaceAll(ch, ".", "%2E")
	}
	return ch
}

// ClusterSnapshotFile is the descriptor file name inside each immutable snapshot attempt directory:
// <root>/cluster_snapshot/<collection>/<partition>/<escaped-channel>/<field>/<analyze_version>/<version>-<attemptUUID>/snapshot
const (
	ClusterSnapshotFile     = "snapshot"
	ClusterCentroidsFile    = "centroids.parquet"
	ClusterScalarSampleFile = "scalar_sample.binpb.zst"
)

// NewClusterSnapshotAttemptID returns a 16-byte (32-hex-char) random attempt token
// used to isolate concurrent retries or preempted writes targeting the same version.
func NewClusterSnapshotAttemptID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func validClusterAttemptID(attemptID string) bool {
	if attemptID == "" {
		return true
	}
	for i := 0; i < len(attemptID); i++ {
		c := attemptID[i]
		isHexOrAlnum := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		if !isHexOrAlnum {
			return false
		}
	}
	return true
}

func formatClusterVersionSegment(version int64, attemptID string) string {
	seg := strconv.FormatInt(version, 10)
	if attemptID != "" {
		return seg + "-" + attemptID
	}
	return seg
}

func parseClusterVersionSegment(seg string) (int64, string, bool) {
	if seg == "" {
		return 0, "", false
	}
	verStr, attemptID, hasDash := strings.Cut(seg, "-")
	if hasDash && (attemptID == "" || !validClusterAttemptID(attemptID)) {
		return 0, "", false
	}
	v, err := strconv.ParseInt(verStr, 10, 64)
	if err != nil || v <= 0 {
		return 0, "", false
	}
	if formatClusterVersionSegment(v, attemptID) != seg {
		return 0, "", false
	}
	return v, attemptID, true
}

// BuildClusterStatsSnapshotScopePrefix returns:
// <root>/cluster_snapshot/<collection>/<partition>/<escaped-channel>/<field>/
func BuildClusterStatsSnapshotScopePrefix(root string, scope *clusteringpb.ClusterScope) string {
	return appendClusterStoragePath(
		root,
		common.ClusterStatsSnapshotPath+"/"+JoinIDPath(scope.GetCollectionId(), scope.GetPartitionId())+"/"+escapeClusterChannel(scope.GetChannel())+"/"+strconv.FormatInt(scope.GetFieldId(), 10)+"/",
	)
}

// BuildClusterStatsSnapshotAttemptDir returns the 7-level immutable attempt directory prefix (with trailing slash):
// <root>/cluster_snapshot/<collection>/<partition>/<escaped-channel>/<field>/<analyze_version>/<version>[-<attemptID>]/
func BuildClusterStatsSnapshotAttemptDir(root string, collectionID, partitionID int64, channel string, fieldID, analyzeVersion, version int64, attemptID string) string {
	return appendClusterStoragePath(
		root,
		common.ClusterStatsSnapshotPath+"/"+JoinIDPath(collectionID, partitionID)+"/"+escapeClusterChannel(channel)+"/"+strconv.FormatInt(fieldID, 10)+"/"+strconv.FormatInt(analyzeVersion, 10)+"/"+formatClusterVersionSegment(version, attemptID)+"/",
	)
}

func BuildClusterStatsSnapshotAttemptPath(root string, collectionID, partitionID int64, channel string, fieldID, analyzeVersion, version int64, attemptID string) string {
	return BuildClusterStatsSnapshotAttemptDir(root, collectionID, partitionID, channel, fieldID, analyzeVersion, version, attemptID) + ClusterSnapshotFile
}

func BuildClusterStatsSnapshotDir(root string, collectionID, partitionID int64, channel string, fieldID, analyzeVersion, version int64) string {
	return BuildClusterStatsSnapshotAttemptDir(root, collectionID, partitionID, channel, fieldID, analyzeVersion, version, "")
}

func BuildClusterStatsSnapshotPath(root string, collectionID, partitionID int64, channel string, fieldID, analyzeVersion, version int64) string {
	return BuildClusterStatsSnapshotAttemptPath(root, collectionID, partitionID, channel, fieldID, analyzeVersion, version, "")
}

// ClusterSnapshotDirFromPath returns the owning directory prefix (including trailing slash)
// for a canonical snapshot descriptor path (.../<analyze_version>/<version>[-<attemptID>]/snapshot).
func ClusterSnapshotDirFromPath(snapshotPath string) (string, bool) {
	dir, ok := strings.CutSuffix(snapshotPath, "/"+ClusterSnapshotFile)
	if !ok || dir == "" {
		return "", false
	}
	return dir + "/", true
}

// ParseClusterSnapshotRefAnalyzeVersion extracts analyze_version (>= 1) from a valid ClusterSnapshotRef path.
func ParseClusterSnapshotRefAnalyzeVersion(ref *clusteringpb.ClusterSnapshotRef) (int64, bool) {
	scope := ref.GetScope()
	if scope.GetCollectionId() <= 0 || scope.GetPartitionId() <= 0 || scope.GetChannel() == "" || scope.GetFieldId() <= 0 || ref.GetVersion() <= 0 {
		return 0, false
	}
	key := ref.GetPath()
	marker := common.ClusterStatsSnapshotPath + "/" + JoinIDPath(scope.GetCollectionId(), scope.GetPartitionId()) + "/" + escapeClusterChannel(scope.GetChannel()) + "/" + strconv.FormatInt(scope.GetFieldId(), 10) + "/"
	idx := strings.LastIndex(key, marker)
	if idx < 0 || (idx > 0 && key[idx-1] != '/') {
		return 0, false
	}
	tail := key[idx+len(marker):]
	analyzeSeg, rest, ok := strings.Cut(tail, "/")
	if !ok {
		return 0, false
	}
	analyzeVer, err := strconv.ParseInt(analyzeSeg, 10, 64)
	if err != nil || analyzeVer <= 0 || strconv.FormatInt(analyzeVer, 10) != analyzeSeg {
		return 0, false
	}
	verSeg, rel, ok := strings.Cut(rest, "/")
	if !ok || rel != ClusterSnapshotFile {
		return 0, false
	}
	ver, _, ok := parseClusterVersionSegment(verSeg)
	if !ok || ver != ref.GetVersion() {
		return 0, false
	}
	return analyzeVer, true
}

// MatchesClusterStatsSnapshotPath checks the identity encoded in a 7-level snapshot descriptor key.
func MatchesClusterStatsSnapshotPath(ref *clusteringpb.ClusterSnapshotRef) bool {
	_, ok := ParseClusterSnapshotRefAnalyzeVersion(ref)
	return ok
}

// RotateClusterStatsSnapshotAttemptPath returns a new immutable attempt descriptor path
// for the same (scope, analyze_version, version) with a freshly minted attempt ID, preserving the storage root prefix.
func RotateClusterStatsSnapshotAttemptPath(ref *clusteringpb.ClusterSnapshotRef) (string, bool) {
	analyzeVer, ok := ParseClusterSnapshotRefAnalyzeVersion(ref)
	if !ok {
		return "", false
	}
	scope := ref.GetScope()
	key := ref.GetPath()
	marker := common.ClusterStatsSnapshotPath + "/" + JoinIDPath(scope.GetCollectionId(), scope.GetPartitionId()) + "/" + escapeClusterChannel(scope.GetChannel()) + "/" + strconv.FormatInt(scope.GetFieldId(), 10) + "/" + strconv.FormatInt(analyzeVer, 10) + "/"
	idx := strings.LastIndex(key, marker)
	if idx < 0 {
		return "", false
	}
	prefix := key[:idx+len(marker)]
	return prefix + formatClusterVersionSegment(ref.GetVersion(), NewClusterSnapshotAttemptID()) + "/" + ClusterSnapshotFile, true
}

// ParseClusterSnapshotObjectAttempt verifies the exact owning root and canonical 7-level
// <coll>/<part>/<escaped_ch>/<field>/<analyze_version>/<version>[-<attemptID>]/<rel> encoding
// for any object under <root>/cluster_snapshot/.
func ParseClusterSnapshotObjectAttempt(root, key string) (*clusteringpb.ClusterScope, int64, int64, string, string, bool) {
	suffix, ok := strings.CutPrefix(key, ClusterSnapshotsPrefix(root))
	if !ok {
		return nil, 0, 0, "", "", false
	}
	parts := strings.SplitN(suffix, "/", 7)
	if len(parts) != 7 {
		return nil, 0, 0, "", "", false
	}
	ids := [4]int64{}
	for i, part := range []string{parts[0], parts[1], parts[3], parts[4]} {
		v, err := strconv.ParseInt(part, 10, 64)
		if err != nil || v <= 0 {
			return nil, 0, 0, "", "", false
		}
		ids[i] = v
	}
	version, attemptID, ok := parseClusterVersionSegment(parts[5])
	if !ok {
		return nil, 0, 0, "", "", false
	}
	channel, err := url.PathUnescape(parts[2])
	rel := parts[6]
	if err != nil || channel == "" || rel == "" || rel == "." || strings.Contains(rel, `\`) || !fs.ValidPath(rel) {
		return nil, 0, 0, "", "", false
	}
	if BuildClusterStatsSnapshotAttemptDir(root, ids[0], ids[1], channel, ids[2], ids[3], version, attemptID)+rel != key {
		return nil, 0, 0, "", "", false
	}
	return &clusteringpb.ClusterScope{
		CollectionId: ids[0],
		PartitionId:  ids[1],
		Channel:      channel,
		FieldId:      ids[2],
	}, ids[3], version, attemptID, rel, true
}

func ParseClusterSnapshotObject(root, key string) (*clusteringpb.ClusterScope, int64, int64, string, bool) {
	scope, analyzeVer, version, _, rel, ok := ParseClusterSnapshotObjectAttempt(root, key)
	return scope, analyzeVer, version, rel, ok
}

func ParseClusterStatsSnapshotPath(root, key string) (*clusteringpb.ClusterScope, int64, int64, bool) {
	scope, analyzeVer, version, _, rel, ok := ParseClusterSnapshotObjectAttempt(root, key)
	if !ok || rel != ClusterSnapshotFile {
		return nil, 0, 0, false
	}
	return scope, analyzeVer, version, true
}

func ParseClusterStatsSnapshotPathAttempt(root, key string) (*clusteringpb.ClusterScope, int64, int64, string, bool) {
	scope, analyzeVer, version, attemptID, rel, ok := ParseClusterSnapshotObjectAttempt(root, key)
	if !ok || rel != ClusterSnapshotFile {
		return nil, 0, 0, "", false
	}
	return scope, analyzeVer, version, attemptID, true
}

func ClusterSnapshotsPrefix(root string) string {
	return appendClusterStoragePath(root, common.ClusterStatsSnapshotPath+"/")
}

func ClusterDeltasPrefix(root string) string {
	return appendClusterStoragePath(root, common.ClusterDeltaPath+"/")
}

// BuildClusterDeltaScopePrefix returns the deterministic directory prefix for a scope's
// CompactionDelta objects:
// <root>/cluster_delta/<collection>/<partition>/<escaped-channel>/<field>/
func BuildClusterDeltaScopePrefix(root string, scope *clusteringpb.ClusterScope) string {
	return appendClusterStoragePath(
		root,
		common.ClusterDeltaPath+"/"+JoinIDPath(scope.GetCollectionId(), scope.GetPartitionId())+"/"+escapeClusterChannel(scope.GetChannel())+"/"+strconv.FormatInt(scope.GetFieldId(), 10)+"/",
	)
}

// BuildClusterDeltaPath returns the deterministic object key for a single CompactionDelta Parquet log ID.
func BuildClusterDeltaPath(root string, scope *clusteringpb.ClusterScope, deltaLogID int64) string {
	return BuildClusterDeltaScopePrefix(root, scope) + strconv.FormatInt(deltaLogID, 10) + ".parquet"
}

// ParseClusterDeltaPath parses a deterministic CompactionDelta object path (<delta_log_id>.parquet) into (scope, deltaLogID, ok).
func ParseClusterDeltaPath(root, key string) (*clusteringpb.ClusterScope, int64, bool) {
	prefix := ClusterDeltasPrefix(root)
	rel, ok := strings.CutPrefix(key, prefix)
	if !ok || rel == "" {
		return nil, 0, false
	}
	parts := strings.Split(rel, "/")
	if len(parts) != 5 {
		return nil, 0, false
	}
	collID, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || collID <= 0 {
		return nil, 0, false
	}
	partID, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || partID <= 0 {
		return nil, 0, false
	}
	ch, err := url.PathUnescape(parts[2])
	if err != nil || ch == "" {
		return nil, 0, false
	}
	fieldID, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil || fieldID <= 0 {
		return nil, 0, false
	}
	base, ok := strings.CutSuffix(parts[4], ".parquet")
	if !ok || base == "" {
		return nil, 0, false
	}
	logID, err := strconv.ParseInt(base, 10, 64)
	if err != nil || logID <= 0 {
		return nil, 0, false
	}
	scope := &clusteringpb.ClusterScope{
		CollectionId: collID,
		PartitionId:  partID,
		Channel:      ch,
		FieldId:      fieldID,
	}
	if BuildClusterDeltaPath(root, scope, logID) != key {
		return nil, 0, false
	}
	return scope, logID, true
}

func IsClusterSnapshotArtifact(root string, scope *clusteringpb.ClusterScope, analyzeVersion, version int64, key string) bool {
	return IsClusterSnapshotAttemptArtifact(root, scope, analyzeVersion, version, "", key)
}

// IsClusterSnapshotAttemptArtifact verifies that key is a non-descriptor artifact object
// (e.g. centroids.parquet, head/*) inside the exact 7-level snapshot attempt directory.
func IsClusterSnapshotAttemptArtifact(root string, scope *clusteringpb.ClusterScope, analyzeVersion, version int64, attemptID, key string) bool {
	if scope == nil || scope.GetCollectionId() <= 0 || scope.GetPartitionId() <= 0 || scope.GetChannel() == "" ||
		scope.GetFieldId() <= 0 || analyzeVersion <= 0 || version <= 0 || !validClusterAttemptID(attemptID) {
		return false
	}
	dir := BuildClusterStatsSnapshotAttemptDir(root, scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), analyzeVersion, version, attemptID)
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
		if manifestBase != "" {
			base, ok := strings.CutSuffix(key[idx+1:], ".parquet")
			if !ok || base == "" {
				return false
			}
			lastDot := strings.LastIndexByte(base, '.')
			if lastDot >= 0 {
				base = base[lastDot+1:]
			}
			id, err := strconv.ParseInt(base, 10, 64)
			if err != nil || id <= 0 || key != BuildVectorClusterLogPathV3(manifestBase, field, id) {
				return false
			}
		} else {
			id, err := strconv.ParseInt(key[idx+1:], 10, 64)
			if err != nil || id <= 0 || key != BuildVectorClusterLogPath(root, collection, partition, segment, field, id) {
				return false
			}
		}
	}
	return true
}
