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
	"math"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

const SnapshotFormatVersion = 1

// ClusterKey uniquely identifies a vector centroid within a scope.
type ClusterKey struct {
	GroupID   int64
	ClusterID int32
}

func IsVectorSnapshot(snapshot *clusteringpb.ClusterStatsSnapshot) bool {
	return snapshot != nil && snapshot.GetVector() != nil
}

func IsScalarSnapshot(snapshot *clusteringpb.ClusterStatsSnapshot) bool {
	return snapshot != nil && snapshot.GetScalar() != nil
}

// FindGroupState returns the inline GroupState entry for groupID if present.
func FindGroupState(snapshot *clusteringpb.ClusterStatsSnapshot, groupID int64) *clusteringpb.GroupState {
	if snapshot == nil || groupID <= 0 {
		return nil
	}
	groups := snapshot.GetGroups()
	idx, found := slices.BinarySearchFunc(groups, groupID, func(g *clusteringpb.GroupState, target int64) int {
		if g.GetGroupId() < target {
			return -1
		}
		if g.GetGroupId() > target {
			return 1
		}
		return 0
	})
	if found {
		return groups[idx]
	}
	for _, g := range groups {
		if g.GetGroupId() == groupID {
			return g
		}
	}
	return nil
}

// FindUniqueSpecialGroup returns the dedicated pure-NULL special group (is_special_group == true) for nullable Vector snapshots, or nil.
func FindUniqueSpecialGroup(snapshot *clusteringpb.ClusterStatsSnapshot) *clusteringpb.GroupState {
	if snapshot == nil {
		return nil
	}
	for _, g := range snapshot.GetGroups() {
		if g.GetIsSpecialGroup() {
			return g
		}
	}
	return nil
}

// FindUniqueSpecialGroupID returns the group_id of the pure-NULL special group, or 0 if absent.
func FindUniqueSpecialGroupID(snapshot *clusteringpb.ClusterStatsSnapshot) int64 {
	if g := FindUniqueSpecialGroup(snapshot); g != nil {
		return g.GetGroupId()
	}
	return 0
}

// FindUniqueActiveContainsNullGroupID returns the group_id of the unique active group (disable_version == 0)
// marked contains_null == true, or 0 if none exists.
func FindUniqueActiveContainsNullGroupID(snapshot *clusteringpb.ClusterStatsSnapshot) int64 {
	if snapshot == nil {
		return 0
	}
	for _, g := range snapshot.GetGroups() {
		if g.GetDisableVersion() == 0 && g.GetContainsNull() {
			return g.GetGroupId()
		}
	}
	return 0
}

// GroupStateMap indexes snapshot.Groups by group_id.
func GroupStateMap(snapshot *clusteringpb.ClusterStatsSnapshot) map[int64]*clusteringpb.GroupState {
	if snapshot == nil || len(snapshot.GetGroups()) == 0 {
		return nil
	}
	out := make(map[int64]*clusteringpb.GroupState, len(snapshot.GetGroups()))
	for _, g := range snapshot.GetGroups() {
		out[g.GetGroupId()] = g
	}
	return out
}

// AllocateLocalClusterID returns the lowest unused 1-based local cluster_local_id in [1, MaxInt32),
// recycling IDs freed in Step 2 without renumbering surviving centroids.
func AllocateLocalClusterID(used map[int32]struct{}) (int32, bool) {
	for id := int32(1); id < math.MaxInt32; id++ {
		if _, exists := used[id]; !exists {
			return id, true
		}
	}
	return 0, false
}

// IsGroupWritable returns true if groupID exists in snapshot and has disable_version == 0.
func IsGroupWritable(snapshot *clusteringpb.ClusterStatsSnapshot, groupID int64) bool {
	if snapshot == nil || groupID <= 0 {
		return false
	}
	g := FindGroupState(snapshot, groupID)
	return g != nil && g.GetDisableVersion() == 0
}

// HasDrainingEntries reports whether snapshot has any write-frozen group or disabled centroid awaiting reclamation.
func HasDrainingEntries(snapshot *clusteringpb.ClusterStatsSnapshot) bool {
	if snapshot == nil {
		return false
	}
	for _, g := range snapshot.GetGroups() {
		if g.GetDisableVersion() > 0 || g.GetDisabledCentroids() > 0 {
			return true
		}
	}
	return false
}

// SnapshotGroupDomain returns the set of valid group IDs declared by a Vector or Scalar snapshot.
func SnapshotGroupDomain(snapshot *clusteringpb.ClusterStatsSnapshot) map[int64]struct{} {
	if snapshot == nil || len(snapshot.GetGroups()) == 0 {
		return nil
	}
	out := make(map[int64]struct{}, len(snapshot.GetGroups()))
	for _, g := range snapshot.GetGroups() {
		out[g.GetGroupId()] = struct{}{}
	}
	return out
}

// WritableGroupCount returns the number of groups (including pure-NULL is_special_group if present) with disable_version == 0.
func WritableGroupCount(snapshot *clusteringpb.ClusterStatsSnapshot) int {
	if snapshot == nil {
		return 0
	}
	n := 0
	for _, g := range snapshot.GetGroups() {
		if g.GetDisableVersion() == 0 {
			n++
		}
	}
	return n
}

// NormalWritableGroupCount returns the number of non-special writable groups (!is_special_group && disable_version == 0).
func NormalWritableGroupCount(snapshot *clusteringpb.ClusterStatsSnapshot) int {
	if snapshot == nil {
		return 0
	}
	n := 0
	for _, g := range snapshot.GetGroups() {
		if !g.GetIsSpecialGroup() && g.GetDisableVersion() == 0 {
			n++
		}
	}
	return n
}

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
	if snapshot.GetFormatVersion() != SnapshotFormatVersion || snapshot.GetVersion() <= 0 || snapshot.GetAnalyzeVersion() <= 0 {
		return invalid("invalid cluster snapshot format/version/analyze_version")
	}
	groups := snapshot.GetGroups()
	if len(groups) == 0 || len(groups) > MaxTotalClusterGroups {
		return invalid("cluster snapshot total group count %d violates 1..%d invariant", len(groups), MaxTotalClusterGroups)
	}

	survivingDisabledGroups := make(map[int64]struct{})
	var prevGroupID int64
	activeWritableCount := 0
	activeContainsNullCount := 0
	drainingContainsNullCount := 0
	specialGroupCount := 0
	for i, g := range groups {
		if g == nil || g.GetGroupId() <= 0 {
			return invalid("invalid group_state at index %d", i)
		}
		gid := g.GetGroupId()
		if gid <= prevGroupID {
			return invalid("snapshot groups must be strictly ascending by group_id (got %d after %d)", gid, prevGroupID)
		}
		prevGroupID = gid
		if g.GetDisableVersion() < 0 || int64(g.GetDisableVersion()) > snapshot.GetVersion() {
			return invalid("invalid group_state disable_version %d for group %d (snapshot.version=%d)", g.GetDisableVersion(), gid, snapshot.GetVersion())
		}
		if g.GetDisableVersion() > 0 {
			survivingDisabledGroups[gid] = struct{}{}
			if g.GetContainsNull() {
				drainingContainsNullCount++
			}
		} else {
			activeWritableCount++
			if g.GetContainsNull() {
				activeContainsNullCount++
			}
		}
		if g.GetIsSpecialGroup() {
			specialGroupCount++
		}
		if g.GetGroupTotalRows() < 0 || g.GetNullRows() < 0 || g.GetNullRows() > g.GetGroupTotalRows() {
			return invalid("invalid group_state row counters (total=%d, null=%d) for group %d", g.GetGroupTotalRows(), g.GetNullRows(), gid)
		}
		crossG, crossC := g.GetCrossGroupRatio(), g.GetCrossClusterRatio()
		if math.IsNaN(crossG) || math.IsInf(crossG, 0) || math.IsNaN(crossC) || math.IsInf(crossC, 0) ||
			crossG < 0.0 || crossG > 1.0 || crossC < crossG || crossC > 1.0 {
			return invalid("invalid group_state migration ratios (cross_group=%v, cross_cluster=%v) for group %d", crossG, crossC, gid)
		}
		// All disabled groups (even 0-row drained groups awaiting Step 2 reclamation) must carry (1.0, 1.0);
		// all 0-row active groups (disable_version == 0 && group_total_rows == 0) must carry (0.0, 0.0).
		if g.GetDisableVersion() > 0 {
			if crossG != 1.0 || crossC != 1.0 {
				return invalid("disabled group %d must have cross_group_ratio=cross_cluster_ratio=1.0, got (%v, %v)", gid, crossG, crossC)
			}
		} else if g.GetGroupTotalRows() == 0 {
			if crossG != 0.0 || crossC != 0.0 {
				return invalid("zero-row active group %d must have cross_group_ratio=cross_cluster_ratio=0.0, got (%v, %v)", gid, crossG, crossC)
			}
		}
	}
	if activeWritableCount == 0 || activeWritableCount > MaxActiveClusterGroups {
		return invalid("active writable group count %d violates 1..%d invariant", activeWritableCount, MaxActiveClusterGroups)
	}
	if activeContainsNullCount > 1 {
		return invalid("multiple active groups (%d) claim contains_null=true", activeContainsNullCount)
	}

	// Validate lineage references: from_group_ids must point to surviving disabled groups (disable_version > 0).
	for _, g := range groups {
		seenParents := make(map[int64]struct{}, len(g.GetFromGroupIds()))
		for _, pid := range g.GetFromGroupIds() {
			if pid <= 0 || pid == g.GetGroupId() {
				return invalid("invalid self or non-positive from_group_id %d on group %d", pid, g.GetGroupId())
			}
			if _, dup := seenParents[pid]; dup {
				return invalid("duplicate from_group_id %d on group %d", pid, g.GetGroupId())
			}
			seenParents[pid] = struct{}{}
			if _, alive := survivingDisabledGroups[pid]; !alive {
				return invalid("group %d from_group_id %d does not point to a surviving disabled group", g.GetGroupId(), pid)
			}
		}
	}

	switch spec := snapshot.GetSpec().(type) {
	case *clusteringpb.ClusterStatsSnapshot_Vector:
		vec := spec.Vector
		if vec == nil {
			return invalid("nil vector cluster spec")
		}
		if !IsVectorClusterDataType(snapshot.GetDataType()) {
			return invalid("unsupported cluster vector type %s", snapshot.GetDataType())
		}
		metric, mErr := NormalizeMetricType(vec.GetMetricType())
		if mErr != nil || metric != vec.GetMetricType() {
			return invalid("invalid canonical cluster metric %q", vec.GetMetricType())
		}
		if vec.GetDim() <= 0 || vec.GetNumCentroids() <= 0 || vec.GetCentroidsFile() == "" || vec.GetCentroidsFileSize() <= 0 || len(vec.GetHeadIndexFiles()) == 0 {
			return invalid("incomplete vector cluster snapshot artifacts")
		}
		seen := map[string]struct{}{vec.GetCentroidsFile(): {}}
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
			return invalid("missing cluster head_index_version")
		}
		headType := vec.GetHeadIndexParams()["index_type"]
		if headType == "" {
			return invalid("missing cluster head index_type")
		}
		if headMetric := vec.GetHeadIndexParams()["metric_type"]; headMetric != "" && headMetric != vec.GetMetricType() {
			return invalid("cluster head metric %q does not match snapshot metric %q", headMetric, vec.GetMetricType())
		}
		if specialGroupCount > 1 {
			return invalid("vector snapshot has %d special groups (at most 1 allowed)", specialGroupCount)
		}
		if activeContainsNullCount > 0 && specialGroupCount != 1 {
			return invalid("vector snapshot with contains_null=true requires exactly 1 pure-NULL is_special_group")
		}

		var sumCentroids int64
		hasNormalWritableGroup := false
		for _, g := range groups {
			gid := g.GetGroupId()
			if g.GetScalarRange() != nil {
				return invalid("vector group %d must not carry scalar_range", gid)
			}
			if g.GetIsSpecialGroup() {
				if g.GetDisableVersion() != 0 || len(g.GetFromGroupIds()) != 0 || g.GetUnsplittableHotkey() ||
					!g.GetContainsNull() || g.GetGroupTotalRows() != g.GetNullRows() ||
					g.GetTotalCentroids() != 0 || g.GetDisabledCentroids() != 0 ||
					g.GetCrossGroupRatio() != 0.0 || g.GetCrossClusterRatio() != 0.0 {
					return invalid("special vector group %d violates pure-NULL is_special_group invariant", gid)
				}
				continue
			}
			if g.GetContainsNull() || g.GetNullRows() != 0 {
				return invalid("normal vector group %d must have contains_null=false and null_rows=0", gid)
			}
			if g.GetTotalCentroids() < 0 || g.GetDisabledCentroids() < 0 || g.GetDisabledCentroids() > g.GetTotalCentroids() {
				return invalid("invalid centroid counters (total=%d, disabled=%d) on vector group %d", g.GetTotalCentroids(), g.GetDisabledCentroids(), gid)
			}
			if g.GetDisableVersion() == 0 {
				if g.GetTotalCentroids() < 1 || g.GetDisabledCentroids() >= g.GetTotalCentroids() {
					return invalid("active normal vector group %d must own at least 1 writable centroid", gid)
				}
				hasNormalWritableGroup = true
			}
			sumCentroids += int64(g.GetTotalCentroids())
		}
		if sumCentroids != int64(vec.GetNumCentroids()) {
			return invalid("sum(groups.total_centroids)=%d does not match num_centroids=%d", sumCentroids, vec.GetNumCentroids())
		}
		if !hasNormalWritableGroup {
			return invalid("vector snapshot violates minimum writable floor: no normal writable group")
		}

	case *clusteringpb.ClusterStatsSnapshot_Scalar:
		sc := spec.Scalar
		if sc == nil {
			return invalid("nil scalar cluster spec")
		}
		if specialGroupCount > 0 {
			return invalid("scalar snapshot must not contain is_special_group")
		}
		if drainingContainsNullCount > 0 && activeContainsNullCount == 0 {
			return invalid("scalar snapshot has %d draining contains_null group(s) without an active contains_null target group", drainingContainsNullCount)
		}
		if err := ValidateScalarRanges(snapshot.GetDataType(), sc.GetRanges(), invalid); err != nil {
			return err
		}
		activeRangeMap := make(map[int64]*clusteringpb.ScalarGroupRange, len(sc.GetRanges()))
		for _, r := range sc.GetRanges() {
			activeRangeMap[r.GetGroupId()] = r
		}
		activeGroupsCount := 0
		for _, g := range groups {
			gid := g.GetGroupId()
			if !g.GetContainsNull() && g.GetNullRows() != 0 {
				return invalid("scalar group %d has null_rows=%d with contains_null=false", gid, g.GetNullRows())
			}
			if g.GetTotalCentroids() != 0 || g.GetDisabledCentroids() != 0 {
				return invalid("scalar group %d must have 0 centroid counters", gid)
			}
			if err := ValidateSingleScalarRange(snapshot.GetDataType(), gid, g.GetScalarRange(), invalid); err != nil {
				return err
			}
			if g.GetDisableVersion() == 0 {
				activeGroupsCount++
				if g.GetCrossGroupRatio() != 0.0 || g.GetCrossClusterRatio() != 0.0 {
					return invalid("active scalar group %d must have cross_group_ratio=cross_cluster_ratio=0", gid)
				}
				specRange, ok := activeRangeMap[gid]
				if !ok || !proto.Equal(specRange, g.GetScalarRange()) {
					return invalid("active scalar group %d scalar_range does not match ScalarClusterSpec.ranges", gid)
				}
			} else if _, inActive := activeRangeMap[gid]; inActive {
				return invalid("draining scalar group %d must not appear in active ScalarClusterSpec.ranges", gid)
			}
		}
		if activeGroupsCount != len(sc.GetRanges()) {
			return invalid("active scalar group count %d != ScalarClusterSpec.ranges count %d", activeGroupsCount, len(sc.GetRanges()))
		}

	default:
		return invalid("cluster snapshot missing spec (vector or scalar)")
	}

	return nil
}

func validateIdentities(ids []int32, groups []int64, invalid contractError) error {
	if len(ids) == 0 || len(ids) != len(groups) {
		return invalid("cluster key/group arrays are empty or unaligned")
	}
	var prevGroup int64
	var prevID int32
	for i, id := range ids {
		gid := groups[i]
		if id <= 0 || id == math.MaxInt32 || gid <= 0 {
			return invalid("invalid cluster identity at offset %d (id=%d, gid=%d)", i, id, gid)
		}
		if i > 0 && (gid < prevGroup || (gid == prevGroup && id <= prevID)) {
			return invalid(
				"centroid identities must be strictly ascending by (group_id, cluster_local_id): got (%d, %d) after (%d, %d) at offset %d",
				gid, id, prevGroup, prevID, i,
			)
		}
		prevGroup = gid
		prevID = id
	}
	return nil
}

// ValidateSnapshotBinding verifies an exact immutable 7-level resource reference.
func ValidateSnapshotBinding(snapshot *clusteringpb.ClusterStatsSnapshot, ref *clusteringpb.ClusterSnapshotRef) error {
	if err := ValidateSnapshot(snapshot); err != nil {
		return err
	}
	analyzeVer, ok := metautil.ParseClusterSnapshotRefAnalyzeVersion(ref)
	if !ok || analyzeVer != snapshot.GetAnalyzeVersion() || snapshot.GetVersion() != ref.GetVersion() || !proto.Equal(snapshot.GetScope(), ref.GetScope()) {
		return merr.WrapErrServiceInternalMsg("cluster snapshot reference does not match scope/analyze_version/version")
	}
	return nil
}

type SegmentClusterMetadata interface {
	GetClusterGroupId() int64
	GetVectorClusterLogs() []*datapb.FieldBinlog
	GetClusterSnapshotVersion() int64
}

func HasClusterOwnership(seg SegmentClusterMetadata) bool {
	return seg != nil && (seg.GetClusterGroupId() != 0 || len(seg.GetVectorClusterLogs()) != 0 || seg.GetClusterSnapshotVersion() != 0)
}

func SameClusterGroup(a, b SegmentClusterMetadata) bool {
	aHas, bHas := HasClusterOwnership(a), HasClusterOwnership(b)
	if !aHas && !bHas {
		return true
	}
	if !aHas || !bHas {
		return false
	}
	return a.GetClusterGroupId() > 0 && a.GetClusterGroupId() == b.GetClusterGroupId()
}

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

func ValidateMixOutputCluster(exemplar, output SegmentClusterMetadata, rows int64, isV3 bool, expectedMinVersion int64) error {
	if rows < 0 {
		return merr.WrapErrDataIntegrityMsg("negative Mix output row count")
	}
	if output != nil && output.GetClusterSnapshotVersion() < 0 {
		return merr.WrapErrDataIntegrityMsg("negative Mix output cluster snapshot version %d", output.GetClusterSnapshotVersion())
	}
	if isV3 && output != nil && len(output.GetVectorClusterLogs()) > 0 {
		return merr.WrapErrDataIntegrityMsg("StorageV3 Mix output must not carry V1 cluster stats logs")
	}
	if rows == 0 && !HasClusterOwnership(output) {
		return nil
	}
	if !SameClusterGroup(exemplar, output) {
		return merr.WrapErrDataIntegrityMsg("Mix output lost or changed its cluster ownership")
	}
	if HasClusterOwnership(output) {
		outVer := output.GetClusterSnapshotVersion()
		if expectedMinVersion <= 0 || outVer != expectedMinVersion {
			return merr.WrapErrDataIntegrityMsg("Mix output cluster_snapshot_version %d != expected min input version %d", outVer, expectedMinVersion)
		}
		if !isV3 && len(exemplar.GetVectorClusterLogs()) > 0 {
			if err := ValidateVectorClusterLogs(exemplar.GetVectorClusterLogs()[0].GetFieldID(), output.GetVectorClusterLogs(), rows); err != nil {
				return merr.WrapErrDataIntegrity(err, "invalid Mix output cluster stats logs")
			}
		}
	}
	return nil
}

func ValidateVectorClusterLogs(fieldID int64, logs []*datapb.FieldBinlog, expectedRows int64) error {
	if fieldID <= 0 || expectedRows < 0 {
		return merr.WrapErrServiceInternalMsg("invalid segment cluster stats log metadata")
	}
	if expectedRows == 0 {
		if len(logs) != 0 {
			return merr.WrapErrServiceInternalMsg("zero-row segment has cluster stats logs")
		}
		return nil
	}
	if len(logs) != 1 || logs[0].GetFieldID() != fieldID || len(logs[0].GetBinlogs()) != 1 {
		return merr.WrapErrServiceInternalMsg("normal Vector L2 segment requires exactly 1 single-file MCLV binlog")
	}
	b := logs[0].GetBinlogs()[0]
	if b.GetEntriesNum() != expectedRows || (b.GetLogID() <= 0 && b.GetLogPath() == "") {
		return merr.WrapErrServiceInternalMsg("invalid MCLV binlog entry (entries=%d, expected=%d, logID=%d)", b.GetEntriesNum(), expectedRows, b.GetLogID())
	}
	return nil
}

func ValidateVectorRowStatsChunks(paths []string, rows []int64, expectedRows int64) error {
	if expectedRows < 0 || len(paths) != len(rows) {
		return merr.WrapErrServiceInternalMsg("unaligned cluster row stats chunks")
	}
	if expectedRows == 0 {
		if len(paths) != 0 {
			return merr.WrapErrServiceInternalMsg("zero-row segment must not carry MCLV files")
		}
		return nil
	}
	if len(paths) != 1 || paths[0] == "" || rows[0] != expectedRows {
		return merr.WrapErrServiceInternalMsg("normal Vector L2 segment requires exactly 1 MCLV file covering %d rows", expectedRows)
	}
	return nil
}

// ValidatePublicationArtifacts checks complete keys against the actual store's
// root and 7-level snapshot attempt directory (<analyze_version>/<version>-<attemptUUID>/):
// both centroids.parquet and head/* are always newly written inside the current attempt directory.
func ValidatePublicationArtifacts(snapshot, _ *clusteringpb.ClusterStatsSnapshot, ref *clusteringpb.ClusterSnapshotRef, root string) error {
	if err := ValidateSnapshotBinding(snapshot, ref); err != nil {
		return err
	}
	scope, analyzeVer, version, attemptID, ok := metautil.ParseClusterStatsSnapshotPathAttempt(root, ref.GetPath())
	if !ok || attemptID == "" || analyzeVer != snapshot.GetAnalyzeVersion() {
		return merr.WrapErrDataIntegrityMsg("cluster snapshot outside its immutable attempt directory or mismatched analyze_version")
	}
	if IsScalarSnapshot(snapshot) {
		return nil
	}
	vec := snapshot.GetVector()
	if !metautil.IsClusterSnapshotAttemptArtifact(root, scope, analyzeVer, version, attemptID, vec.GetCentroidsFile()) {
		return merr.WrapErrDataIntegrityMsg("centroids.parquet %q outside its cluster snapshot directory", vec.GetCentroidsFile())
	}
	for _, key := range vec.GetHeadIndexFiles() {
		if !metautil.IsClusterSnapshotAttemptArtifact(root, scope, analyzeVer, version, attemptID, key) {
			return merr.WrapErrDataIntegrityMsg("head object %q outside its cluster snapshot directory", key)
		}
	}
	return nil
}
