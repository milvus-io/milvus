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

package meta

import (
	"sync"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
)

// ClusterScopeKey uniquely identifies one (collection, partition, channel, field) cluster scope in memory.
type ClusterScopeKey struct {
	CollectionID int64
	PartitionID  int64
	Channel      string
	FieldID      int64
}

func MakeClusterScopeKey(scope *clusteringpb.ClusterScope) ClusterScopeKey {
	if scope == nil {
		return ClusterScopeKey{}
	}
	return ClusterScopeKey{
		CollectionID: scope.GetCollectionId(),
		PartitionID:  scope.GetPartitionId(),
		Channel:      scope.GetChannel(),
		FieldID:      scope.GetFieldId(),
	}
}

// VectorGroupScoreEntry holds the ephemeral, per-group clusterScore measured by MeasureClusterScore
// against a specific (TopologyVersion, CentroidsVersion). Storing versions per group prevents
// a partial measurement on one group from masking unmeasured stale groups in the same scope.
type VectorGroupScoreEntry struct {
	Score            float64
	TopologyVersion  int64
	CentroidsVersion int64
	MeasuredAt       int64
}

// VectorClusterScoreCache is a pure in-memory cache of derived group quality scores (never persisted to etcd).
// On coordinator restart the cache starts empty, and any group still containing segments with
// ClusterSnapshotVersion < snapshot.CentroidsVersion is naturally re-probed by the maintenance loop.
type VectorClusterScoreCache struct {
	mu     sync.RWMutex
	scores map[ClusterScopeKey]map[int64]VectorGroupScoreEntry
}

func NewVectorClusterScoreCache() *VectorClusterScoreCache {
	return &VectorClusterScoreCache{
		scores: make(map[ClusterScopeKey]map[int64]VectorGroupScoreEntry),
	}
}

func (c *VectorClusterScoreCache) Get(scope *clusteringpb.ClusterScope, groupID, topologyVersion, centroidsVersion int64) (float64, bool) {
	if c == nil || scope == nil || groupID <= 0 {
		return 0, false
	}
	key := MakeClusterScopeKey(scope)
	c.mu.RLock()
	defer c.mu.RUnlock()
	byGroup := c.scores[key]
	if byGroup == nil {
		return 0, false
	}
	entry, ok := byGroup[groupID]
	if !ok || entry.TopologyVersion != topologyVersion || entry.CentroidsVersion != centroidsVersion {
		return 0, false
	}
	return entry.Score, true
}

func (c *VectorClusterScoreCache) GetAll(scope *clusteringpb.ClusterScope, topologyVersion, centroidsVersion int64) map[int64]float64 {
	if c == nil || scope == nil {
		return nil
	}
	key := MakeClusterScopeKey(scope)
	c.mu.RLock()
	defer c.mu.RUnlock()
	byGroup := c.scores[key]
	if len(byGroup) == 0 {
		return nil
	}
	out := make(map[int64]float64, len(byGroup))
	for gid, entry := range byGroup {
		if entry.TopologyVersion == topologyVersion && entry.CentroidsVersion == centroidsVersion {
			out[gid] = entry.Score
		}
	}
	return out
}

func (c *VectorClusterScoreCache) Update(scope *clusteringpb.ClusterScope, topologyVersion, centroidsVersion int64, scores map[int64]float64) {
	if c == nil || scope == nil || len(scores) == 0 {
		return
	}
	key := MakeClusterScopeKey(scope)
	now := time.Now().Unix()
	c.mu.Lock()
	defer c.mu.Unlock()
	byGroup := c.scores[key]
	if byGroup == nil {
		byGroup = make(map[int64]VectorGroupScoreEntry, len(scores))
		c.scores[key] = byGroup
	} else {
		// Drop stale entries from older topologies automatically.
		for gid, entry := range byGroup {
			if entry.TopologyVersion != topologyVersion {
				delete(byGroup, gid)
			}
		}
	}
	for gid, score := range scores {
		if gid <= 0 {
			continue
		}
		byGroup[gid] = VectorGroupScoreEntry{
			Score:            score,
			TopologyVersion:  topologyVersion,
			CentroidsVersion: centroidsVersion,
			MeasuredAt:       now,
		}
	}
}

func (c *VectorClusterScoreCache) Clear(scope *clusteringpb.ClusterScope) {
	if c == nil || scope == nil {
		return
	}
	c.mu.Lock()
	delete(c.scores, MakeClusterScopeKey(scope))
	c.mu.Unlock()
}

func (m *Meta) initClusterScores() {
	m.clusterScores = NewVectorClusterScoreCache()
}

func (m *Meta) GetClusterGroupScore(scope *clusteringpb.ClusterScope, groupID, topologyVersion, centroidsVersion int64) (float64, bool) {
	if m == nil {
		return 0, false
	}
	return m.clusterScores.Get(scope, groupID, topologyVersion, centroidsVersion)
}

func (m *Meta) GetClusterGroupScores(scope *clusteringpb.ClusterScope, topologyVersion, centroidsVersion int64) map[int64]float64 {
	if m == nil {
		return nil
	}
	return m.clusterScores.GetAll(scope, topologyVersion, centroidsVersion)
}

func (m *Meta) UpdateClusterGroupScores(scope *clusteringpb.ClusterScope, topologyVersion, centroidsVersion int64, scores map[int64]float64) {
	if m == nil {
		return
	}
	if m.clusterScores == nil {
		m.clusterScores = NewVectorClusterScoreCache()
	}
	m.clusterScores.Update(scope, topologyVersion, centroidsVersion, scores)
}

func (m *Meta) ClearClusterGroupScores(scope *clusteringpb.ClusterScope) {
	if m == nil {
		return
	}
	m.clusterScores.Clear(scope)
}

// SegmentDeltalogRows returns the total logical deleted rows attached to seg via L0 deltalogs.
func SegmentDeltalogRows(seg *SegmentInfo) int64 {
	if seg == nil {
		return 0
	}
	var rows int64
	for _, fb := range seg.GetDeltalogs() {
		for _, bl := range fb.GetBinlogs() {
			rows += bl.GetEntriesNum()
		}
	}
	return rows
}
