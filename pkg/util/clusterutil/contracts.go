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

package clusterutil

import (
	"maps"
	"math"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

const SnapshotFormatVersion = 1

func IsVectorSnapshot(snapshot *clusteringpb.ClusterStatsSnapshot) bool {
	return snapshot != nil && snapshot.GetVector() != nil
}

func IsScalarSnapshot(snapshot *clusteringpb.ClusterStatsSnapshot) bool {
	return snapshot != nil && snapshot.GetScalar() != nil
}

// EffectiveCentroidsVersion returns the snapshot version that published
// centroids_file for a vector snapshot, defaulting zero to the snapshot's own version.
func EffectiveCentroidsVersion(snapshot *clusteringpb.ClusterStatsSnapshot) int64 {
	if snapshot == nil {
		return 0
	}
	if v := snapshot.GetVector(); v != nil && v.GetCentroidsVersion() > 0 {
		return v.GetCentroidsVersion()
	}
	return snapshot.GetVersion()
}

// EffectiveTopologyVersion returns the coordinate topology epoch for a snapshot,
// defaulting zero to the snapshot's own version.
func EffectiveTopologyVersion(snapshot *clusteringpb.ClusterStatsSnapshot) int64 {
	if snapshot == nil {
		return 0
	}
	if snapshot.GetTopologyVersion() > 0 {
		return snapshot.GetTopologyVersion()
	}
	return snapshot.GetVersion()
}

// EffectiveRefTopologyVersion returns the topology epoch carried on a snapshot ref,
// defaulting zero to the ref's version.
func EffectiveRefTopologyVersion(ref *clusteringpb.ClusterSnapshotRef) int64 {
	if ref == nil {
		return 0
	}
	if ref.GetTopologyVersion() > 0 {
		return ref.GetTopologyVersion()
	}
	return ref.GetVersion()
}

// SnapshotGroupDomain returns the set of valid group IDs declared by a Vector or Scalar snapshot.
func SnapshotGroupDomain(snapshot *clusteringpb.ClusterStatsSnapshot) map[int64]struct{} {
	if snapshot == nil {
		return nil
	}
	if vec := snapshot.GetVector(); vec != nil {
		out := make(map[int64]struct{})
		for _, gid := range vec.GetClusterGroupIds() {
			out[gid] = struct{}{}
		}
		return out
	}
	if sc := snapshot.GetScalar(); sc != nil {
		out := make(map[int64]struct{}, len(sc.GetRanges()))
		for _, r := range sc.GetRanges() {
			out[r.GetGroupId()] = struct{}{}
		}
		return out
	}
	return nil
}

// Contract violations in a coordinator request are internal errors. At an
// object-storage boundary the same malformed values identify corrupted data.
type contractError func(string, ...any) error

func ValidateScope(scope *clusteringpb.ClusterScope) error {
	return validateScope(scope, merr.WrapErrServiceInternalMsg)
}

func validateScope(scope *clusteringpb.ClusterScope, invalid contractError) error {
	if scope == nil || scope.GetCollectionId() <= 0 || scope.GetPartitionId() <= 0 || scope.GetFieldId() <= 0 || scope.GetChannel() == "" {
		return invalid("incomplete cluster scope")
	}
	return nil
}

func ValidateSnapshot(snapshot *clusteringpb.ClusterStatsSnapshot) error {
	return validateSnapshot(snapshot, merr.WrapErrServiceInternalMsg)
}

func validateSnapshot(snapshot *clusteringpb.ClusterStatsSnapshot, invalid contractError) error {
	if snapshot == nil {
		return invalid("missing cluster snapshot")
	}
	if err := validateScope(snapshot.GetScope(), invalid); err != nil {
		return err
	}
	if snapshot.GetFormatVersion() != SnapshotFormatVersion || snapshot.GetVersion() <= 0 {
		return invalid("invalid cluster snapshot format/version")
	}
	if snapshot.GetTopologyVersion() < 0 || snapshot.GetTopologyVersion() > snapshot.GetVersion() {
		return invalid("invalid cluster snapshot topology version %d for version %d", snapshot.GetTopologyVersion(), snapshot.GetVersion())
	}

	var validGroups map[int64]struct{}
	switch spec := snapshot.GetSpec().(type) {
	case *clusteringpb.ClusterStatsSnapshot_Vector:
		vec := spec.Vector
		if vec == nil {
			return invalid("nil vector cluster spec")
		}
		if !IsVectorClusterDataType(snapshot.GetDataType()) {
			return invalid("unsupported cluster vector type %s", snapshot.GetDataType())
		}
		if vec.GetCentroidsVersion() < 0 || vec.GetCentroidsVersion() > snapshot.GetVersion() {
			return invalid("invalid cluster snapshot centroids version %d for version %d", vec.GetCentroidsVersion(), snapshot.GetVersion())
		}
		if vec.GetMetricType() == "" {
			return invalid("missing cluster metric %q", vec.GetMetricType())
		}
		if vec.GetDim() <= 0 || vec.GetCentroidsFile() == "" || vec.GetCentroidsFileSize() <= 0 || len(vec.GetHeadIndexFiles()) == 0 || vec.GetClusterCountFile() == "" {
			return invalid("incomplete vector cluster snapshot artifacts")
		}
		seen := map[string]struct{}{vec.GetCentroidsFile(): {}, vec.GetClusterCountFile(): {}}
		if vec.GetCentroidsFile() == vec.GetClusterCountFile() {
			return invalid("cluster count file overlaps centroid file")
		}
		for _, file := range vec.GetHeadIndexFiles() {
			if file == "" {
				return invalid("empty cluster head artifact path")
			}
			if _, dup := seen[file]; dup {
				return invalid("duplicate cluster snapshot artifact %q", file)
			}
			seen[file] = struct{}{}
		}
		if vec.GetHeadIndexVersion() <= 0 {
			return invalid("missing cluster head index version")
		}
		headType := vec.GetHeadIndexParams()["index_type"]
		if headType == "" {
			return invalid("missing cluster head index type %q", headType)
		}
		if metric := vec.GetHeadIndexParams()["metric_type"]; metric != "" && metric != vec.GetMetricType() {
			return invalid("cluster head metric does not match snapshot")
		}
		if err := validateIdentities(vec.GetClusterIds(), vec.GetClusterGroupIds(), invalid); err != nil {
			return err
		}
		validGroups = make(map[int64]struct{}, len(vec.GetClusterGroupIds()))
		for _, gid := range vec.GetClusterGroupIds() {
			validGroups[gid] = struct{}{}
		}
		for gid, drift := range vec.GetGroupCumulativeDrift() {
			if _, ok := validGroups[gid]; !ok || math.IsNaN(drift) || math.IsInf(drift, 0) || drift < 0 {
				return invalid("invalid cluster group cumulative drift for group %d", gid)
			}
		}

	case *clusteringpb.ClusterStatsSnapshot_Scalar:
		sc := spec.Scalar
		if sc == nil {
			return invalid("nil scalar cluster spec")
		}
		if err := ValidateScalarRanges(snapshot.GetDataType(), sc.GetRanges(), invalid); err != nil {
			return err
		}
		validGroups = make(map[int64]struct{}, len(sc.GetRanges()))
		for _, r := range sc.GetRanges() {
			validGroups[r.GetGroupId()] = struct{}{}
		}

	default:
		return invalid("cluster snapshot missing spec (vector or scalar)")
	}

	for gid, rows := range snapshot.GetGroupLiveRows() {
		if _, ok := validGroups[gid]; !ok || rows < 0 {
			return invalid("invalid group_live_rows entry group=%d rows=%d", gid, rows)
		}
	}
	return nil
}

// validateIdentities checks the parallel offset->stable-ID and offset->group arrays.
func validateIdentities(ids, groups []int64, invalid contractError) error {
	if len(ids) == 0 || len(ids) != len(groups) {
		return invalid("cluster key/group arrays are empty or unaligned")
	}
	seen := make(map[int64]struct{}, len(ids))
	for i, id := range ids {
		if id <= 0 || groups[i] <= 0 {
			return invalid("nonpositive cluster identity at offset %d", i)
		}
		if _, found := seen[id]; found {
			return invalid("duplicate cluster identity %d", id)
		}
		seen[id] = struct{}{}
	}
	return nil
}

// ValidateSnapshotBinding verifies an exact immutable resource reference.
func ValidateSnapshotBinding(snapshot *clusteringpb.ClusterStatsSnapshot, ref *clusteringpb.ClusterSnapshotRef) error {
	if err := ValidateSnapshot(snapshot); err != nil {
		return err
	}
	if !metautil.MatchesClusterStatsSnapshotPath(ref) || snapshot.GetVersion() != ref.GetVersion() || !proto.Equal(snapshot.GetScope(), ref.GetScope()) {
		return merr.WrapErrServiceInternalMsg("cluster snapshot reference does not match scope/version")
	}
	if ref.GetTopologyVersion() > 0 && EffectiveTopologyVersion(snapshot) != ref.GetTopologyVersion() {
		return merr.WrapErrServiceInternalMsg("cluster snapshot reference topology version %d does not match snapshot %d", ref.GetTopologyVersion(), EffectiveTopologyVersion(snapshot))
	}
	return nil
}

// SegmentClusterMetadata is the common flat metadata on segment catalog records and compaction messages.
type SegmentClusterMetadata interface {
	GetClusterGroupId() int64
	GetClusterFieldId() int64
	GetClusterStatsLogs() []*datapb.FieldBinlog
	GetClusterSnapshotVersion() int64
}

func HasClusterOwnership(seg SegmentClusterMetadata) bool {
	return seg != nil && (seg.GetClusterGroupId() != 0 || seg.GetClusterFieldId() != 0 || len(seg.GetClusterStatsLogs()) != 0 || seg.GetClusterSnapshotVersion() != 0)
}

func SameClusterGroup(a, b SegmentClusterMetadata) bool {
	aHas, bHas := HasClusterOwnership(a), HasClusterOwnership(b)
	if !aHas && !bHas {
		return true
	}
	if !aHas || !bHas {
		return false
	}
	return a.GetClusterFieldId() > 0 && a.GetClusterGroupId() > 0 &&
		a.GetClusterFieldId() == b.GetClusterFieldId() &&
		a.GetClusterGroupId() == b.GetClusterGroupId()
}

// Mix inputs and outputs share one physical ownership domain.
type mixInput interface {
	GetCollectionID() int64
	GetPartitionID() int64
	GetInsertChannel() string
	GetLevel() datapb.SegmentLevel
	SegmentClusterMetadata
}

func MixLevel(level datapb.SegmentLevel) datapb.SegmentLevel {
	if level == datapb.SegmentLevel_Legacy {
		return datapb.SegmentLevel_L1
	}
	return level
}

func MixOutputLevel[T mixInput](inputs []T) (datapb.SegmentLevel, error) {
	if len(inputs) == 0 {
		return 0, merr.WrapErrDataIntegrityMsg("Mix requires at least one input")
	}
	first := inputs[0]
	level := MixLevel(first.GetLevel())
	for _, input := range inputs {
		actual := MixLevel(input.GetLevel())
		if actual != level || (actual != datapb.SegmentLevel_L1 && actual != datapb.SegmentLevel_L2) ||
			input.GetCollectionID() != first.GetCollectionID() || input.GetPartitionID() != first.GetPartitionID() || input.GetInsertChannel() != first.GetInsertChannel() {
			return 0, merr.WrapErrDataIntegrityMsg("Mix inputs have different scopes or incompatible levels")
		}
		if (actual != datapb.SegmentLevel_L2 && HasClusterOwnership(input)) || !SameClusterGroup(first, input) {
			return 0, merr.WrapErrDataIntegrityMsg("Mix inputs have incompatible cluster ownership")
		}
	}
	return level, nil
}

func MinClusterSnapshotVersion[T SegmentClusterMetadata](inputs []T) int64 {
	if len(inputs) == 0 {
		return 0
	}
	var minVer int64
	for _, in := range inputs {
		v := in.GetClusterSnapshotVersion()
		if v <= 0 {
			return 0
		}
		if minVer == 0 || v < minVer {
			minVer = v
		}
	}
	return minVer
}

func ValidateMixOutputCluster(exemplar, output SegmentClusterMetadata, rows int64, isV3 bool) error {
	if rows < 0 {
		return merr.WrapErrDataIntegrityMsg("negative Mix output row count")
	}
	if output != nil && output.GetClusterSnapshotVersion() < 0 {
		return merr.WrapErrDataIntegrityMsg("negative Mix output cluster snapshot version %d", output.GetClusterSnapshotVersion())
	}
	if isV3 && output != nil && len(output.GetClusterStatsLogs()) > 0 {
		return merr.WrapErrDataIntegrityMsg("StorageV3 Mix output must not carry V1 cluster stats logs")
	}
	if rows == 0 && !HasClusterOwnership(output) {
		return nil
	}
	if !SameClusterGroup(exemplar, output) {
		return merr.WrapErrDataIntegrityMsg("Mix output lost or changed its cluster ownership")
	}
	// Scalar clustered segments carry cluster_group_id + cluster_field_id without MCLV cluster_stats_logs.
	// Validate MCLV logs only when the exemplar carries them (vector cluster index on V1/V2).
	if HasClusterOwnership(output) && !isV3 && len(exemplar.GetClusterStatsLogs()) > 0 {
		if err := ValidateClusterStatsLogs(output.GetClusterFieldId(), output.GetClusterStatsLogs(), rows); err != nil {
			return merr.WrapErrDataIntegrity(err, "invalid Mix output cluster stats logs")
		}
	}
	return nil
}

func ValidateClusterStatsLogs(fieldID int64, logs []*datapb.FieldBinlog, expectedRows int64) error {
	if fieldID <= 0 || expectedRows < 0 {
		return merr.WrapErrServiceInternalMsg("invalid segment cluster stats log metadata")
	}
	if expectedRows == 0 {
		if len(logs) != 0 {
			return merr.WrapErrServiceInternalMsg("zero-row segment has cluster stats logs")
		}
		return nil
	}
	if len(logs) != 1 || logs[0].GetFieldID() != fieldID || len(logs[0].GetBinlogs()) == 0 {
		return merr.WrapErrServiceInternalMsg("missing or mismatched cluster stats FieldBinlog")
	}
	seenIDs := make(map[int64]struct{}, len(logs[0].GetBinlogs()))
	seenPaths := make(map[string]struct{}, len(logs[0].GetBinlogs()))
	remaining := expectedRows
	for _, b := range logs[0].GetBinlogs() {
		n := b.GetEntriesNum()
		if n <= 0 || n > remaining || (b.GetLogID() <= 0 && b.GetLogPath() == "") {
			return merr.WrapErrServiceInternalMsg("invalid cluster stats binlog chunk")
		}
		if b.GetLogID() > 0 {
			if _, dup := seenIDs[b.GetLogID()]; dup {
				return merr.WrapErrServiceInternalMsg("duplicate cluster stats logID %d", b.GetLogID())
			}
			seenIDs[b.GetLogID()] = struct{}{}
		}
		if b.GetLogPath() != "" {
			if _, dup := seenPaths[b.GetLogPath()]; dup {
				return merr.WrapErrServiceInternalMsg("duplicate cluster stats log path %q", b.GetLogPath())
			}
			seenPaths[b.GetLogPath()] = struct{}{}
		}
		remaining -= n
	}
	if remaining != 0 {
		return merr.WrapErrServiceInternalMsg("cluster stats binlogs do not cover %d segment rows", remaining)
	}
	return nil
}

func ValidateRowStatsChunks(paths []string, rows []int64, expectedRows int64) error {
	if expectedRows < 0 || len(paths) != len(rows) {
		return merr.WrapErrServiceInternalMsg("unaligned cluster row stats chunks")
	}
	seen := make(map[string]struct{}, len(paths))
	remaining := expectedRows
	for i, p := range paths {
		n := rows[i]
		if p == "" || n <= 0 || n > remaining {
			return merr.WrapErrServiceInternalMsg("invalid cluster row stats chunk")
		}
		if _, dup := seen[p]; dup {
			return merr.WrapErrServiceInternalMsg("duplicate cluster row stats chunk %q", p)
		}
		seen[p] = struct{}{}
		remaining -= n
	}
	if remaining != 0 {
		return merr.WrapErrServiceInternalMsg("cluster row stats chunks do not cover %d segment rows", remaining)
	}
	return nil
}

// ValidatePublicationArtifacts checks complete keys against the actual store's
// root and task attempt, allowing partial updates (RefreshStats) to reuse
// unchanged artifacts from prev.
func ValidatePublicationArtifacts(snapshot, prev *clusteringpb.ClusterStatsSnapshot, ref *clusteringpb.ClusterSnapshotRef, root string, ownerID, attempt int64) error {
	if err := ValidateSnapshotBinding(snapshot, ref); err != nil {
		return err
	}
	if _, _, ok := metautil.ParseClusterStatsSnapshotPath(root, ref.GetPath()); !ok {
		return merr.WrapErrDataIntegrityMsg("cluster snapshot outside its storage root")
	}
	// Scalar snapshots store ranges inline and own no external binary artifacts.
	if IsScalarSnapshot(snapshot) {
		return nil
	}
	vec := snapshot.GetVector()
	prevVec := prev.GetVector()
	reusedCentroids := prevVec != nil && vec.GetCentroidsFile() == prevVec.GetCentroidsFile() && vec.GetCentroidsFileSize() == prevVec.GetCentroidsFileSize()
	if !reusedCentroids && !metautil.IsClusterAttemptObject(root, ownerID, attempt, vec.GetCentroidsFile()) {
		return merr.WrapErrDataIntegrityMsg("centroid object outside its registered cluster attempt")
	}
	reusedHead := prevVec != nil && slices.Equal(vec.GetHeadIndexFiles(), prevVec.GetHeadIndexFiles())
	if !reusedHead {
		for _, key := range vec.GetHeadIndexFiles() {
			if !metautil.IsClusterAttemptObject(root, ownerID, attempt, key) {
				return merr.WrapErrDataIntegrityMsg("head object outside its registered cluster attempt")
			}
		}
	}
	reusedCount := prevVec != nil && vec.GetClusterCountFile() == prevVec.GetClusterCountFile()
	if !reusedCount && !metautil.IsClusterAttemptObject(root, ownerID, attempt, vec.GetClusterCountFile()) {
		return merr.WrapErrDataIntegrityMsg("cluster count object outside its registered cluster attempt")
	}
	if reusedCentroids || reusedHead || reusedCount {
		if !slices.Equal(vec.GetClusterIds(), prevVec.GetClusterIds()) || !slices.Equal(vec.GetClusterGroupIds(), prevVec.GetClusterGroupIds()) {
			return merr.WrapErrDataIntegrityMsg("partial cluster snapshot changed offset order while reusing positional artifacts")
		}
	}
	if reusedHead {
		if !reusedCentroids || vec.GetHeadIndexVersion() != prevVec.GetHeadIndexVersion() || !maps.Equal(vec.GetHeadIndexParams(), prevVec.GetHeadIndexParams()) {
			return merr.WrapErrDataIntegrityMsg("reused cluster head index does not match centroids or head params")
		}
	}
	if prev != nil {
		wantCentroidsVersion := snapshot.GetVersion()
		if reusedCentroids {
			wantCentroidsVersion = EffectiveCentroidsVersion(prev)
		}
		if EffectiveCentroidsVersion(snapshot) != wantCentroidsVersion {
			return merr.WrapErrDataIntegrityMsg("cluster snapshot centroids version %d does not match expected %d", EffectiveCentroidsVersion(snapshot), wantCentroidsVersion)
		}
	} else if EffectiveCentroidsVersion(snapshot) != snapshot.GetVersion() {
		return merr.WrapErrDataIntegrityMsg("initial cluster snapshot centroids version %d does not match version %d", EffectiveCentroidsVersion(snapshot), snapshot.GetVersion())
	}
	return nil
}
