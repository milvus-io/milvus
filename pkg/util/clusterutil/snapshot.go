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
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Snapshot owns a private copy. A pinned view can safely share this immutable
// resource while later publications replace the current snapshot reference.
type Snapshot struct {
	metadata *clusteringpb.ClusterStatsSnapshot
	offsets  map[int64]int
}

func NewSnapshot(metadata *clusteringpb.ClusterStatsSnapshot) (*Snapshot, error) {
	if err := ValidateSnapshot(metadata); err != nil {
		return nil, err
	}
	return ownSnapshot(proto.Clone(metadata).(*clusteringpb.ClusterStatsSnapshot)), nil
}

func ownSnapshot(copy *clusteringpb.ClusterStatsSnapshot) *Snapshot {
	var offsets map[int64]int
	if vec := copy.GetVector(); vec != nil {
		offsets = make(map[int64]int, len(vec.GetClusterIds()))
		for i, id := range vec.GetClusterIds() {
			offsets[id] = i
		}
	}
	return &Snapshot{metadata: copy, offsets: offsets}
}

func (s *Snapshot) Metadata() *clusteringpb.ClusterStatsSnapshot {
	if s == nil {
		return nil
	}
	return proto.Clone(s.metadata).(*clusteringpb.ClusterStatsSnapshot)
}

// ClusterID translates a centroid or head offset to its persisted identity (vector only).
func (s *Snapshot) ClusterID(offset int) (int64, bool) {
	if s == nil || s.metadata.GetVector() == nil {
		return 0, false
	}
	ids := s.metadata.GetVector().GetClusterIds()
	if offset < 0 || offset >= len(ids) {
		return 0, false
	}
	return ids[offset], true
}

func (s *Snapshot) Offset(clusterID int64) (int, bool) {
	if s == nil {
		return 0, false
	}
	offset, ok := s.offsets[clusterID]
	return offset, ok
}

func (s *Snapshot) Group(clusterID int64) (int64, bool) {
	offset, ok := s.Offset(clusterID)
	if !ok {
		return 0, false
	}
	return s.metadata.GetVector().GetClusterGroupIds()[offset], true
}

// ValidateSuccessor enforces the fixed identity/geometry contract for same-topology updates (RefreshStats).
func (s *Snapshot) ValidateSuccessor(next *clusteringpb.ClusterStatsSnapshot) error {
	if err := ValidateSnapshot(next); err != nil {
		return err
	}
	if s == nil {
		return merr.WrapErrServiceInternalMsg("missing previous cluster snapshot")
	}
	prev := s.metadata
	if !proto.Equal(prev.GetScope(), next.GetScope()) || next.GetVersion() <= prev.GetVersion() {
		return merr.WrapErrServiceInternalMsg("invalid successor cluster scope or version")
	}
	if prev.GetDataType() != next.GetDataType() {
		return merr.WrapErrServiceInternalMsg("changed cluster data type")
	}
	prevVec := prev.GetVector()
	nextVec := next.GetVector()
	if prevVec == nil || nextVec == nil {
		return merr.WrapErrServiceInternalMsg("same-topology successor validation requires vector snapshots")
	}
	if EffectiveTopologyVersion(prev) != EffectiveTopologyVersion(next) {
		return merr.WrapErrServiceInternalMsg("successor snapshot changed topology version")
	}
	if nextVec.GetMetricType() != prevVec.GetMetricType() || nextVec.GetDim() != prevVec.GetDim() || len(nextVec.GetClusterIds()) != len(s.offsets) {
		return merr.WrapErrServiceInternalMsg("changed cluster geometry or centroid count")
	}
	for i, id := range nextVec.GetClusterIds() {
		if group, ok := s.Group(id); !ok || group != nextVec.GetClusterGroupIds()[i] {
			return merr.WrapErrServiceInternalMsg("changed stable identity or group for cluster %d", id)
		}
	}
	reusedCentroids := nextVec.GetCentroidsFile() == prevVec.GetCentroidsFile() && nextVec.GetCentroidsFileSize() == prevVec.GetCentroidsFileSize()
	wantCentroidsVersion := next.GetVersion()
	if reusedCentroids {
		wantCentroidsVersion = EffectiveCentroidsVersion(prev)
	}
	if EffectiveCentroidsVersion(next) != wantCentroidsVersion {
		return merr.WrapErrServiceInternalMsg("invalid successor centroids version %d (expected %d)", EffectiveCentroidsVersion(next), wantCentroidsVersion)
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
	return ownSnapshot(metadata), nil
}
