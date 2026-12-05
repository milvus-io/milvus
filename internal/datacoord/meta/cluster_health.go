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
	"context"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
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

type clusterGroupHealthCatalog interface {
	SaveClusterGroupHealth(ctx context.Context, health *clusteringpb.ClusterGroupHealth) error
	ListClusterGroupHealth(ctx context.Context) ([]*clusteringpb.ClusterGroupHealth, error)
	DropClusterGroupHealth(ctx context.Context, scope *clusteringpb.ClusterScope) error
}

// GroupTurnover holds pure in-memory row turnover counters for one cluster group
// since the last RefreshStats run (catches equal-volume Upsert turnover; safely reset on failover).
type GroupTurnover struct {
	InRows  int64
	DelRows int64
}

// ScopeTurnoverTracker tracks in-memory group row turnover and dirty wakeup signals for RefreshStats.
type ScopeTurnoverTracker struct {
	mu       sync.Mutex
	turnover map[ClusterScopeKey]map[int64]GroupTurnover
	dirty    map[ClusterScopeKey]*clusteringpb.ClusterScope
	notifyCh chan struct{}
}

func NewScopeTurnoverTracker() *ScopeTurnoverTracker {
	return &ScopeTurnoverTracker{
		turnover: make(map[ClusterScopeKey]map[int64]GroupTurnover),
		dirty:    make(map[ClusterScopeKey]*clusteringpb.ClusterScope),
		notifyCh: make(chan struct{}, 1),
	}
}

func (t *ScopeTurnoverTracker) NotifyCh() <-chan struct{} {
	if t == nil {
		return nil
	}
	return t.notifyCh
}

func (t *ScopeTurnoverTracker) signalLocked() {
	select {
	case t.notifyCh <- struct{}{}:
	default:
	}
}

// RecordTurnover accumulates positive write/shuffle-in and delete turnover for (scope, groupID) and wakes RefreshStats.
func (t *ScopeTurnoverTracker) RecordTurnover(scope *clusteringpb.ClusterScope, groupID, inRows, delRows int64) {
	if t == nil || scope == nil || groupID <= 0 || (inRows <= 0 && delRows <= 0) {
		return
	}
	key := MakeClusterScopeKey(scope)
	t.mu.Lock()
	defer t.mu.Unlock()
	byGroup := t.turnover[key]
	if byGroup == nil {
		byGroup = make(map[int64]GroupTurnover)
		t.turnover[key] = byGroup
	}
	cur := byGroup[groupID]
	if inRows > 0 {
		cur.InRows += inRows
	}
	if delRows > 0 {
		cur.DelRows += delRows
	}
	byGroup[groupID] = cur
	t.dirty[key] = proto.Clone(scope).(*clusteringpb.ClusterScope)
	t.signalLocked()
}

// MarkDirty wakes the active RefreshStats/MeasureClusterScore patrol for scope without altering counters.
func (t *ScopeTurnoverTracker) MarkDirty(scope *clusteringpb.ClusterScope) {
	if t == nil || scope == nil {
		return
	}
	key := MakeClusterScopeKey(scope)
	t.mu.Lock()
	defer t.mu.Unlock()
	t.dirty[key] = proto.Clone(scope).(*clusteringpb.ClusterScope)
	t.signalLocked()
}

// PeekTurnover returns a snapshot copy of per-group turnover counters for scope.
func (t *ScopeTurnoverTracker) PeekTurnover(scope *clusteringpb.ClusterScope) map[int64]GroupTurnover {
	if t == nil || scope == nil {
		return nil
	}
	key := MakeClusterScopeKey(scope)
	t.mu.Lock()
	defer t.mu.Unlock()
	src := t.turnover[key]
	if len(src) == 0 {
		return nil
	}
	out := make(map[int64]GroupTurnover, len(src))
	for gid, gt := range src {
		out[gid] = gt
	}
	return out
}

// ClearTurnover clears in-memory turnover counters for the specified groups (or all groups if groupIDs is empty)
// after RefreshStats commits a fresh snapshot.
func (t *ScopeTurnoverTracker) ClearTurnover(scope *clusteringpb.ClusterScope, groupIDs []int64) {
	if t == nil || scope == nil {
		return
	}
	key := MakeClusterScopeKey(scope)
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(groupIDs) == 0 {
		delete(t.turnover, key)
		return
	}
	byGroup := t.turnover[key]
	if byGroup == nil {
		return
	}
	for _, gid := range groupIDs {
		delete(byGroup, gid)
	}
	if len(byGroup) == 0 {
		delete(t.turnover, key)
	}
}

// DrainDirtyScopes returns and clears all currently dirty scopes.
func (t *ScopeTurnoverTracker) DrainDirtyScopes() []*clusteringpb.ClusterScope {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.dirty) == 0 {
		return nil
	}
	out := make([]*clusteringpb.ClusterScope, 0, len(t.dirty))
	for k, sc := range t.dirty {
		out = append(out, sc)
		delete(t.dirty, k)
	}
	return out
}

func (m *Meta) initClusterHealth(ctx context.Context) error {
	m.clusterHealth = make(map[ClusterScopeKey]*clusteringpb.ClusterGroupHealth)
	m.clusterTurnover = NewScopeTurnoverTracker()
	if hc, ok := m.Catalog.(clusterGroupHealthCatalog); ok {
		list, err := hc.ListClusterGroupHealth(ctx)
		if err != nil {
			return err
		}
		for _, h := range list {
			if h != nil && h.GetScope() != nil {
				m.clusterHealth[MakeClusterScopeKey(h.GetScope())] = h
			}
		}
	}
	return nil
}

func (m *Meta) ClusterTurnover() *ScopeTurnoverTracker {
	if m == nil {
		return nil
	}
	return m.clusterTurnover
}

func segmentDeltalogRows(seg *SegmentInfo) int64 {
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

func (m *Meta) recordDeltalogTurnover(updates []*SegmentInfo) {
	if m == nil || m.clusterTurnover == nil || len(updates) == 0 {
		return
	}
	for _, seg := range updates {
		if seg == nil || seg.GetLevel() != datapb.SegmentLevel_L2 || seg.GetClusterGroupId() <= 0 || seg.GetClusterFieldId() <= 0 {
			continue
		}
		prev := m.Segments.GetSegment(seg.GetID())
		inc := segmentDeltalogRows(seg) - segmentDeltalogRows(prev)
		if inc <= 0 {
			continue
		}
		scope := &clusteringpb.ClusterScope{
			CollectionId: seg.GetCollectionID(),
			PartitionId:  seg.GetPartitionID(),
			Channel:      seg.GetInsertChannel(),
			FieldId:      seg.GetClusterFieldId(),
		}
		m.clusterTurnover.RecordTurnover(scope, seg.GetClusterGroupId(), 0, inc)
	}
}

func (m *Meta) recordPublishedGroupTurnover(ctx context.Context, g *model.SegmentChangeGroup) {
	if m == nil || m.clusterTurnover == nil || g == nil {
		return
	}
	switch g.Source {
	case model.SegmentChangeSourceClustering:
		if g.HasCluster() && g.Cluster.Scope() != nil {
			m.clusterTurnover.ClearTurnover(g.Cluster.Scope(), nil)
		}
	case model.SegmentChangeSourceClusterShuffle:
		if !g.HasCluster() || g.Cluster.Scope() == nil {
			return
		}
		scope := g.Cluster.Scope()
		for _, segID := range g.NewSegmentIDs {
			seg := m.GetSegment(ctx, segID)
			if seg != nil && seg.GetClusterGroupId() > 0 && seg.GetNumOfRows() > 0 {
				m.clusterTurnover.RecordTurnover(scope, seg.GetClusterGroupId(), seg.GetNumOfRows(), 0)
			}
		}
	case model.SegmentChangeSourceMixCompaction:
		var oldRows, newRows int64
		var scope *clusteringpb.ClusterScope
		var groupID int64
		for _, segID := range g.SupersededSegmentIDs {
			seg := m.GetSegment(ctx, segID)
			if seg == nil || seg.GetLevel() != datapb.SegmentLevel_L2 || seg.GetClusterGroupId() <= 0 || seg.GetClusterFieldId() <= 0 {
				continue
			}
			oldRows += seg.GetNumOfRows()
			if scope == nil {
				groupID = seg.GetClusterGroupId()
				scope = &clusteringpb.ClusterScope{
					CollectionId: seg.GetCollectionID(),
					PartitionId:  seg.GetPartitionID(),
					Channel:      seg.GetInsertChannel(),
					FieldId:      seg.GetClusterFieldId(),
				}
			}
		}
		if scope == nil || groupID <= 0 {
			return
		}
		for _, segID := range g.NewSegmentIDs {
			seg := m.GetSegment(ctx, segID)
			if seg != nil && seg.GetNumOfRows() > 0 {
				newRows += seg.GetNumOfRows()
			}
		}
		if dropped := oldRows - newRows; dropped > 0 {
			m.clusterTurnover.RecordTurnover(scope, groupID, 0, dropped)
		}
	}
}

// GetClusterGroupHealth returns a deep copy of the scope's persisted clusterScore health record (nil if absent).
func (m *Meta) GetClusterGroupHealth(scope *clusteringpb.ClusterScope) *clusteringpb.ClusterGroupHealth {
	if m == nil || scope == nil {
		return nil
	}
	m.clusterHealthMu.RLock()
	defer m.clusterHealthMu.RUnlock()
	h := m.clusterHealth[MakeClusterScopeKey(scope)]
	if h == nil {
		return nil
	}
	return proto.Clone(h).(*clusteringpb.ClusterGroupHealth)
}

// UpdateClusterGroupHealth persists updated group clusterScores in etcd and memory WITHOUT touching DataView.
func (m *Meta) UpdateClusterGroupHealth(ctx context.Context, health *clusteringpb.ClusterGroupHealth) error {
	if m == nil || health == nil || health.GetScope() == nil {
		return nil
	}
	cloned := proto.Clone(health).(*clusteringpb.ClusterGroupHealth)
	if hc, ok := m.Catalog.(clusterGroupHealthCatalog); ok {
		if err := hc.SaveClusterGroupHealth(ctx, cloned); err != nil {
			return err
		}
	}
	m.clusterHealthMu.Lock()
	if m.clusterHealth == nil {
		m.clusterHealth = make(map[ClusterScopeKey]*clusteringpb.ClusterGroupHealth)
	}
	m.clusterHealth[MakeClusterScopeKey(cloned.GetScope())] = cloned
	m.clusterHealthMu.Unlock()
	return nil
}

// DropClusterGroupHealth deletes a scope's persisted health record.
func (m *Meta) DropClusterGroupHealth(ctx context.Context, scope *clusteringpb.ClusterScope) error {
	if m == nil || scope == nil {
		return nil
	}
	if hc, ok := m.Catalog.(clusterGroupHealthCatalog); ok {
		if err := hc.DropClusterGroupHealth(ctx, scope); err != nil {
			return err
		}
	}
	m.clusterHealthMu.Lock()
	delete(m.clusterHealth, MakeClusterScopeKey(scope))
	m.clusterHealthMu.Unlock()
	return nil
}
