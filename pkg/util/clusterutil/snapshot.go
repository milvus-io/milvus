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
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type groupOffsetSpan struct {
	// Contiguous [start, end) range when group_id in centroids.parquet is sorted by (group_id, cluster_local_id).
	start, end int
	// Fallback non-contiguous offsets when a topology is not contiguously grouped.
	offsets []int
}

// Snapshot owns a private copy. A pinned view can safely share this immutable
// resource while later publications replace the current snapshot reference.
type Snapshot struct {
	metadata   *clusteringpb.ClusterStatsSnapshot
	topology   *VectorTopology
	groupSpans map[int64]groupOffsetSpan
}

// GroupOffsetTable maps group-local cluster_local_id -> head_offset in [0, K) for one group.
// Dense 1..m_g assignment uses a compact flat slice; sparse (post-deletion) groups use a map.
type GroupOffsetTable struct {
	dense  []int
	sparse map[int32]int
}

func (t *GroupOffsetTable) HeadOffset(localClusterID int32) (int, bool) {
	if t == nil || localClusterID <= 0 {
		return 0, false
	}
	if t.sparse == nil {
		idx := int(localClusterID - 1)
		if idx < 0 || idx >= len(t.dense) {
			return 0, false
		}
		return t.dense[idx], true
	}
	off, ok := t.sparse[localClusterID]
	return off, ok
}

func NewSnapshot(metadata *clusteringpb.ClusterStatsSnapshot) (*Snapshot, error) {
	if err := ValidateSnapshot(metadata); err != nil {
		return nil, err
	}
	return ownSnapshot(proto.Clone(metadata).(*clusteringpb.ClusterStatsSnapshot), nil), nil
}

func NewSnapshotWithTopology(metadata *clusteringpb.ClusterStatsSnapshot, topo *VectorTopology) (*Snapshot, error) {
	if err := ValidateSnapshot(metadata); err != nil {
		return nil, err
	}
	if topo != nil {
		vec := metadata.GetVector()
		if vec == nil {
			return nil, merr.WrapErrServiceInternalMsg("non-vector cluster snapshot must not bind a VectorTopology")
		}
		if err := validateIdentities(topo.ClusterIDs, topo.GroupIDs, merr.WrapErrServiceInternalMsg); err != nil {
			return nil, err
		}
		if len(topo.GroupIDs) != int(vec.GetNumCentroids()) {
			return nil, merr.WrapErrServiceInternalMsg("topology length %d does not match num_centroids %d", len(topo.GroupIDs), vec.GetNumCentroids())
		}
		if len(topo.DisableVersions) != 0 && len(topo.DisableVersions) != len(topo.ClusterIDs) {
			return nil, merr.WrapErrServiceInternalMsg("topology disable_version length %d != %d", len(topo.DisableVersions), len(topo.ClusterIDs))
		}
		for i, dis := range topo.DisableVersions {
			if dis < 0 || int64(dis) > metadata.GetVersion() {
				return nil, merr.WrapErrServiceInternalMsg("invalid topology centroid disable_version %d at offset %d (snapshot.version=%d)", dis, i, metadata.GetVersion())
			}
		}
		expectedTotal := make(map[int64]int32, len(metadata.GetGroups()))
		for _, g := range metadata.GetGroups() {
			if g.GetIsNullGroup() {
				continue
			}
			expectedTotal[g.GetGroupId()] = g.GetTotalCentroids()
		}
		actualTotal := make(map[int64]int32, len(expectedTotal))
		actualDisabled := make(map[int64]int32, len(expectedTotal))
		for i, gid := range topo.GroupIDs {
			if _, ok := expectedTotal[gid]; !ok {
				return nil, merr.WrapErrServiceInternalMsg("topology offset %d references unknown or special group_id %d", i, gid)
			}
			actualTotal[gid]++
			if i < len(topo.DisableVersions) && topo.DisableVersions[i] > 0 {
				actualDisabled[gid]++
			}
		}
		for _, g := range metadata.GetGroups() {
			if g.GetIsNullGroup() {
				continue
			}
			gid := g.GetGroupId()
			if actualTotal[gid] != g.GetTotalCentroids() {
				return nil, merr.WrapErrServiceInternalMsg("topology centroid count %d for group %d != group_state.total_centroids %d", actualTotal[gid], gid, g.GetTotalCentroids())
			}
			if len(topo.DisableVersions) > 0 && actualDisabled[gid] < g.GetDisabledCentroids() {
				return nil, merr.WrapErrServiceInternalMsg("topology disabled centroid slots %d for group %d < group_state.disabled_centroids %d", actualDisabled[gid], gid, g.GetDisabledCentroids())
			}
			if len(topo.DisableVersions) > 0 && g.GetDisableVersion() == 0 && actualDisabled[gid] >= g.GetTotalCentroids() {
				return nil, merr.WrapErrServiceInternalMsg("active normal group %d has all %d topology centroid slots disabled (0 writable slots)", gid, g.GetTotalCentroids())
			}
		}
	}
	return ownSnapshot(proto.Clone(metadata).(*clusteringpb.ClusterStatsSnapshot), topo.Clone()), nil
}

func ownSnapshot(copy *clusteringpb.ClusterStatsSnapshot, topo *VectorTopology) *Snapshot {
	s := &Snapshot{metadata: copy, topology: topo}
	if topo != nil && len(topo.GroupIDs) > 0 {
		s.groupSpans = buildGroupOffsetSpans(topo.GroupIDs)
	}
	return s
}

func (s *Snapshot) Topology() *VectorTopology {
	if s == nil {
		return nil
	}
	return s.topology.Clone()
}

func buildGroupOffsetSpans(groups []int64) map[int64]groupOffsetSpan {
	spans := make(map[int64]groupOffsetSpan, 64)
	for off, gid := range groups {
		span, exists := spans[gid]
		if !exists {
			spans[gid] = groupOffsetSpan{start: off, end: off + 1}
			continue
		}
		if span.offsets == nil && span.end == off {
			span.end = off + 1
			spans[gid] = span
			continue
		}
		if span.offsets == nil {
			span.offsets = make([]int, 0, span.end-span.start+1)
			for i := span.start; i < span.end; i++ {
				span.offsets = append(span.offsets, i)
			}
			span.start, span.end = 0, 0
		}
		span.offsets = append(span.offsets, off)
		spans[gid] = span
	}
	return spans
}

func (s *Snapshot) Metadata() *clusteringpb.ClusterStatsSnapshot {
	if s == nil {
		return nil
	}
	return proto.Clone(s.metadata).(*clusteringpb.ClusterStatsSnapshot)
}

// ClusterID translates a centroid or head offset to its group-local cluster_local_id (vector only).
func (s *Snapshot) ClusterID(offset int) (int32, bool) {
	cid, _, ok := s.ClusterIdentity(offset)
	return cid, ok
}

// ClusterIdentity translates a centroid or head offset to its (group-local cluster_local_id, group_id) pair.
func (s *Snapshot) ClusterIdentity(offset int) (int32, int64, bool) {
	if s == nil || s.metadata.GetVector() == nil || s.topology == nil {
		return 0, 0, false
	}
	ids := s.topology.ClusterIDs
	groups := s.topology.GroupIDs
	if offset < 0 || offset >= len(ids) || offset >= len(groups) {
		return 0, 0, false
	}
	return ids[offset], groups[offset], true
}

// GroupOffsetIndex builds an on-demand reverse lookup table (group-local cluster_local_id -> head_offset)
// for a single group in O(m_g) time and O(m_g) memory using pre-indexed group spans.
func (s *Snapshot) GroupOffsetIndex(groupID int64) (*GroupOffsetTable, bool) {
	if s == nil || s.metadata.GetVector() == nil || s.topology == nil || groupID <= 0 {
		return nil, false
	}
	span, ok := s.groupSpans[groupID]
	if !ok {
		return nil, false
	}
	ids := s.topology.ClusterIDs
	var dense []int
	var sparse map[int32]int
	visit := func(off int) {
		cid := ids[off]
		if sparse == nil {
			if int(cid) == len(dense)+1 {
				dense = append(dense, off)
				return
			}
			sparse = make(map[int32]int, len(dense)+1)
			for i, prevOff := range dense {
				sparse[int32(i+1)] = prevOff
			}
			dense = nil
		}
		sparse[cid] = off
	}
	if span.offsets == nil {
		dense = make([]int, 0, span.end-span.start)
		for off := span.start; off < span.end; off++ {
			visit(off)
		}
	} else {
		dense = make([]int, 0, len(span.offsets))
		for _, off := range span.offsets {
			visit(off)
		}
	}
	if len(dense) == 0 && len(sparse) == 0 {
		return nil, false
	}
	return &GroupOffsetTable{dense: dense, sparse: sparse}, true
}

// ValidateSuccessor enforces the single-writer Refresh evolution contract:
//   - Same scope, data_type, metric_type, dim, analyze_version, analyze_time, and consecutive version (prev + 1);
//   - Special group identity is immutable once created;
//   - centroids.parquet and head/* are always newly written per version (self-contained snapshot).
func (s *Snapshot) ValidateSuccessor(next *clusteringpb.ClusterStatsSnapshot) error {
	if err := ValidateSnapshot(next); err != nil {
		return err
	}
	if s == nil {
		return merr.WrapErrServiceInternalMsg("missing previous cluster snapshot")
	}
	prev := s.metadata
	if !proto.Equal(prev.GetScope(), next.GetScope()) ||
		next.GetVersion() != prev.GetVersion()+1 ||
		next.GetAnalyzeVersion() != prev.GetAnalyzeVersion() ||
		next.GetAnalyzeTime() != prev.GetAnalyzeTime() {
		return merr.WrapErrServiceInternalMsg("invalid successor cluster scope, version, analyze_version, or analyze_time")
	}
	if prev.GetDataType() != next.GetDataType() {
		return merr.WrapErrServiceInternalMsg("changed cluster data type")
	}
	if FindUniqueNullGroupID(prev) != FindUniqueNullGroupID(next) {
		return merr.WrapErrServiceInternalMsg("changed special group_id across successor snapshot")
	}
	prevGroups := make(map[int64]*clusteringpb.GroupState, len(prev.GetGroups()))
	for _, g := range prev.GetGroups() {
		prevGroups[g.GetGroupId()] = g
	}
	isScalar := prev.GetScalar() != nil || next.GetScalar() != nil
	for _, ng := range next.GetGroups() {
		pg, ok := prevGroups[ng.GetGroupId()]
		if !ok {
			continue
		}
		if pg.GetDisableVersion() > 0 && ng.GetDisableVersion() != pg.GetDisableVersion() {
			return merr.WrapErrServiceInternalMsg(
				"surviving group %d changed disable_version from %d to %d",
				ng.GetGroupId(), pg.GetDisableVersion(), ng.GetDisableVersion(),
			)
		}
		if isScalar && !ng.GetIsNullGroup() && !proto.Equal(pg.GetScalarRange(), ng.GetScalarRange()) {
			return merr.WrapErrServiceInternalMsg(
				"surviving scalar group %d mutated scalar_range in place",
				ng.GetGroupId(),
			)
		}
	}
	prevVec := prev.GetVector()
	nextVec := next.GetVector()
	if prevVec == nil || nextVec == nil {
		if prev.GetScalar() == nil || next.GetScalar() == nil {
			return merr.WrapErrServiceInternalMsg("successor snapshot changed cluster spec kind")
		}
		return nil
	}
	if nextVec.GetMetricType() != prevVec.GetMetricType() || nextVec.GetDim() != prevVec.GetDim() {
		return merr.WrapErrServiceInternalMsg("changed cluster geometry or metric")
	}
	if nextVec.GetCentroidsFile() == prevVec.GetCentroidsFile() {
		return merr.WrapErrServiceInternalMsg("successor snapshot must not reuse previous centroids.parquet")
	}
	if file := nextVec.GetScalarSampleFile(); file != "" && file == prevVec.GetScalarSampleFile() {
		return merr.WrapErrServiceInternalMsg("successor snapshot must not reuse previous scalar sample")
	}
	if slices.Equal(nextVec.GetHeadIndexFiles(), prevVec.GetHeadIndexFiles()) {
		return merr.WrapErrServiceInternalMsg("successor snapshot must not reuse previous head_index_files")
	}
	return nil
}

func (s *Snapshot) MarshalBinary() ([]byte, error) {
	if s == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing cluster snapshot")
	}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(s.metadata)
	if err != nil {
		return nil, merr.Wrap(err, "serialize cluster snapshot")
	}
	return data, nil
}

// UnmarshalSnapshot is a persisted-data boundary; malformed bytes and invalid
// persisted contracts are corruption, not bad parameters from a user request.
func UnmarshalSnapshot(data []byte) (*Snapshot, error) {
	metadata := &clusteringpb.ClusterStatsSnapshot{}
	if err := proto.Unmarshal(data, metadata); err != nil {
		return nil, merr.WrapErrDataIntegrity(err, "decode cluster snapshot")
	}
	if err := validateSnapshot(metadata, merr.WrapErrDataIntegrityMsg); err != nil {
		return nil, err
	}
	return ownSnapshot(metadata, nil), nil
}

const (
	DefaultRepairCrossGroupThreshold   = 0.05
	DefaultRepairCrossClusterThreshold = 0.15
)

func NormalizeRepairThresholds(crossGroupThr, crossClusterThr float64) (float64, float64) {
	if crossGroupThr <= 0 || math.IsNaN(crossGroupThr) {
		crossGroupThr = DefaultRepairCrossGroupThreshold
	}
	if crossClusterThr <= 0 || math.IsNaN(crossClusterThr) {
		crossClusterThr = DefaultRepairCrossClusterThreshold
	}
	return crossGroupThr, crossClusterThr
}

func GroupQualifiesForRepair(disableVersion int32, crossGroupRatio, crossClusterRatio, crossGroupThr, crossClusterThr float64) bool {
	crossGroupThr, crossClusterThr = NormalizeRepairThresholds(crossGroupThr, crossClusterThr)
	return disableVersion > 0 || crossGroupRatio >= crossGroupThr || crossClusterRatio >= crossClusterThr
}

// CollectSnapshotRepairGroups returns the set of non-special L2 group IDs in snapshot md
// that qualify for L2 Shuffle repair (draining or exceeding cross-group / cross-cluster thresholds).
func CollectSnapshotRepairGroups(md *clusteringpb.ClusterStatsSnapshot, crossGroupThr, crossClusterThr float64) map[int64]bool {
	out := make(map[int64]bool)
	if md == nil {
		return out
	}
	crossGroupThr, crossClusterThr = NormalizeRepairThresholds(crossGroupThr, crossClusterThr)
	for _, gs := range md.GetGroups() {
		if gs != nil && gs.GetGroupId() > 0 && !gs.GetIsNullGroup() &&
			GroupQualifiesForRepair(gs.GetDisableVersion(), gs.GetCrossGroupRatio(), gs.GetCrossClusterRatio(), crossGroupThr, crossClusterThr) {
			out[gs.GetGroupId()] = true
		}
	}
	return out
}
