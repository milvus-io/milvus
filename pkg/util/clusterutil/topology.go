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
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// VectorTopology holds the O(K) positional mapping and per-centroid disable_version arrays
// projected from columns 0..2 (group_id, cluster_local_id, disable_version) of centroids.parquet.
// Rows 0..K-1 align 1:1 with Knowhere HeadIndex slots.
type VectorTopology struct {
	GroupIDs        []int64
	ClusterIDs      []int32
	DisableVersions []int32
}

// NewVectorTopology validates and constructs an in-memory VectorTopology from projected columns.
func NewVectorTopology(groupIDs []int64, clusterIDs []int32, disableVersions []int32) (*VectorTopology, error) {
	if err := validateIdentities(clusterIDs, groupIDs, merr.WrapErrDataIntegrityMsg); err != nil {
		return nil, err
	}
	if len(disableVersions) != 0 && len(disableVersions) != len(clusterIDs) {
		return nil, merr.WrapErrDataIntegrityMsg("centroid disable_version length %d != %d", len(disableVersions), len(clusterIDs))
	}
	for i, dis := range disableVersions {
		if dis < 0 {
			return nil, merr.WrapErrDataIntegrityMsg("negative centroid disable_version %d at slot %d", dis, i)
		}
	}
	return &VectorTopology{
		GroupIDs:        groupIDs,
		ClusterIDs:      clusterIDs,
		DisableVersions: disableVersions,
	}, nil
}

// NewVectorTopologyFromCentroidRows extracts VectorTopology from a slice of 8-column CentroidRows.
func NewVectorTopologyFromCentroidRows(rows []CentroidRow) (*VectorTopology, error) {
	gids := make([]int64, len(rows))
	cids := make([]int32, len(rows))
	dis := make([]int32, len(rows))
	for i, r := range rows {
		gids[i] = r.GroupID
		cids[i] = r.ClusterLocalID
		dis[i] = r.DisableVersion
	}
	return NewVectorTopology(gids, cids, dis)
}

func (t *VectorTopology) Len() int {
	if t == nil {
		return 0
	}
	return len(t.ClusterIDs)
}

func (t *VectorTopology) IsCentroidWritable(offset int) bool {
	if t == nil || offset < 0 || offset >= len(t.ClusterIDs) {
		return false
	}
	if len(t.DisableVersions) == 0 {
		return true
	}
	if offset >= len(t.DisableVersions) {
		return false
	}
	return t.DisableVersions[offset] == 0
}

func (t *VectorTopology) IsEffectiveCentroidWritable(snapshot *clusteringpb.ClusterStatsSnapshot, offset int) bool {
	if t == nil || offset < 0 || offset >= len(t.GroupIDs) {
		return false
	}
	return IsGroupWritable(snapshot, t.GroupIDs[offset]) && t.IsCentroidWritable(offset)
}

// BuildDisableBitset constructs a Knowhere-compatible BitsetView byte slice of length ceil(K/8)
// where bit i == 1 masks (filters out) slot i whenever centroid disable_version > 0 or its
// owning group has disable_version > 0 (or is_special_group).
// Returns (nil, K) when all K slots are writable, or (bitset, writableCount) when >= 1 slot is masked.
func (t *VectorTopology) BuildDisableBitset(snapshot *clusteringpb.ClusterStatsSnapshot) ([]byte, int) {
	k := t.Len()
	if k == 0 {
		return nil, 0
	}
	disabledGroups := make(map[int64]struct{})
	if snapshot != nil {
		for _, g := range snapshot.GetGroups() {
			if g.GetDisableVersion() > 0 || g.GetIsSpecialGroup() {
				disabledGroups[g.GetGroupId()] = struct{}{}
			}
		}
	}
	var bitset []byte
	writable := k
	for i := 0; i < k; i++ {
		_, groupDisabled := disabledGroups[t.GroupIDs[i]]
		centroidDisabled := i < len(t.DisableVersions) && t.DisableVersions[i] > 0
		if groupDisabled || centroidDisabled {
			if bitset == nil {
				bitset = make([]byte, (k+7)/8)
			}
			bitset[i>>3] |= byte(1 << uint(i&7))
			writable--
		}
	}
	return bitset, writable
}

func (t *VectorTopology) Clone() *VectorTopology {
	if t == nil {
		return nil
	}
	return &VectorTopology{
		GroupIDs:        append([]int64(nil), t.GroupIDs...),
		ClusterIDs:      append([]int32(nil), t.ClusterIDs...),
		DisableVersions: append([]int32(nil), t.DisableVersions...),
	}
}
