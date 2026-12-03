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

package policy

import (
	"context"
	"fmt"
	"sort"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
)

var _ CompactionPolicy = (*ClusterMaintenancePolicy)(nil)

// ClusterMaintenancePolicy scans DataViewOfPartition.cluster_deltas and schedules
// asynchronous ClusterMaintenanceCompaction tasks to merge committed MCDP deltas
// into each scope's ClusterStatsSnapshot and rebuild its head index.
type ClusterMaintenancePolicy struct {
	Meta               *meta.Meta
	CompactionTaskMeta *ctask.CompactionTaskMeta
	allocator          allocator.Allocator
	handler            meta.Handler
}

func NewClusterMaintenancePolicy(
	mt *meta.Meta,
	compactionTaskMeta *ctask.CompactionTaskMeta,
	alloc allocator.Allocator,
	handler meta.Handler,
) *ClusterMaintenancePolicy {
	return &ClusterMaintenancePolicy{
		Meta:               mt,
		CompactionTaskMeta: compactionTaskMeta,
		allocator:          alloc,
		handler:            handler,
	}
}

func (p *ClusterMaintenancePolicy) Enable() bool {
	return Params.DataCoordCfg.EnableAutoCompaction.GetAsBool() &&
		Params.DataCoordCfg.ClusteringCompactionEnable.GetAsBool()
}

func (p *ClusterMaintenancePolicy) Name() string {
	return "ClusterMaintenancePolicy"
}

func (p *ClusterMaintenancePolicy) Trigger(ctx context.Context) (map[CompactionTriggerType][]view.CompactionView, error) {
	if p.Meta == nil || p.Meta.DataViewManager == nil {
		return nil, nil
	}
	collections := p.Meta.CollectionsForPreparation(ctx)
	var views []view.CompactionView
	for _, coll := range collections {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if coll == nil || coll.IsExternal() {
			continue
		}
		collViews, _, err := p.TriggerOneCollection(ctx, coll.ID, false)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			mlog.Warn(ctx, "failed to trigger cluster maintenance compaction", mlog.FieldCollectionID(coll.ID), mlog.Err(err))
			continue
		}
		views = append(views, collViews...)
	}
	if len(views) == 0 {
		return nil, nil
	}
	return map[CompactionTriggerType][]view.CompactionView{
		TriggerTypeClusterMaintenance: views,
	}, nil
}

func (p *ClusterMaintenancePolicy) TriggerOneCollection(ctx context.Context, collectionID int64, manual bool) ([]view.CompactionView, int64, error) {
	if p.Meta == nil || p.Meta.DataViewManager == nil {
		return nil, 0, nil
	}
	lease, err := p.Meta.DataViewManager.Latest(ctx, collectionID)
	if err != nil || lease == nil {
		return nil, 0, err
	}
	defer lease.Deref()

	dv := lease.DataView()
	if dv == nil {
		return nil, 0, nil
	}

	cfg := &Params.DataCoordCfg
	maxDeltas := max(1, cfg.GlobalIndexMaintenanceMaxDeltas.GetAsInt())
	minDeltaRatio := cfg.GlobalIndexMaintenanceMinDeltaRatio.GetAsFloat()
	maxDelaySec := cfg.GlobalIndexMaintenanceMaxDelay.GetAsInt64()
	maxBatchBytes := cfg.GlobalIndexMaintenanceMaxBatchBytes.GetAsInt64()
	now := time.Now().Unix()

	var views []view.CompactionView
	var triggerID int64

	for _, shard := range dv.GetShards() {
		for _, part := range shard.GetPartitions() {
			if len(part.GetClusterStats()) == 0 || len(part.GetClusterDeltas()) == 0 {
				continue
			}
			var scopeVisibleRows int64
			for _, segID := range part.GetSegmentIds() {
				if st, ok := lease.Stats(segID); ok && st.RowNum > 0 {
					scopeVisibleRows += st.RowNum
				}
			}
			for _, baseRef := range part.GetClusterStats() {
				scope := baseRef.GetScope()
				if scope == nil || !p.Meta.ClusterScopeLive(scope) {
					continue
				}
				if p.Meta.HasActiveClusterMaintenance(scope) {
					continue
				}
				if p.CompactionTaskMeta != nil &&
					(p.CompactionTaskMeta.HasClusterProducer(scope.GetPartitionId(), scope.GetChannel()) ||
						p.CompactionTaskMeta.HasClusterMaintenance(scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId())) {
					continue
				}
				topoVer := clusterutil.EffectiveRefTopologyVersion(baseRef)
				var scopeDeltas []*clusteringpb.ClusterDeltaRef
				for _, d := range part.GetClusterDeltas() {
					if proto.Equal(d.GetScope(), scope) && d.GetTopologyVersion() == topoVer {
						scopeDeltas = append(scopeDeltas, proto.Clone(d).(*clusteringpb.ClusterDeltaRef))
					}
				}
				if len(scopeDeltas) == 0 {
					continue
				}
				sort.Slice(scopeDeltas, func(i, j int) bool {
					return scopeDeltas[i].GetDeltaId() < scopeDeltas[j].GetDeltaId()
				})

				// Select prefix batch bounded by maxBatchBytes (always taking at least 1 delta).
				var batch []*clusteringpb.ClusterDeltaRef
				var batchBytes int64
				var changedRows uint64
				var oldestTs int64
				for _, d := range scopeDeltas {
					if len(batch) > 0 && maxBatchBytes > 0 && batchBytes+d.GetFileSize() > maxBatchBytes {
						break
					}
					batch = append(batch, d)
					batchBytes += d.GetFileSize()
					changedRows += d.GetPositiveRows() + d.GetNegativeRows()
					if d.GetCreateTs() > 0 && (oldestTs == 0 || d.GetCreateTs() < oldestTs) {
						oldestTs = d.GetCreateTs()
					}
				}

				shouldTrigger := manual || len(scopeDeltas) >= maxDeltas
				if !shouldTrigger && minDeltaRatio >= 0 {
					if scopeVisibleRows == 0 && changedRows > 0 {
						shouldTrigger = true
					} else if scopeVisibleRows > 0 && float64(changedRows)/float64(scopeVisibleRows) >= minDeltaRatio {
						shouldTrigger = true
					}
				}
				if !shouldTrigger && maxDelaySec > 0 && oldestTs > 0 && now-oldestTs >= maxDelaySec {
					shouldTrigger = true
				}
				if !shouldTrigger {
					continue
				}

				if triggerID == 0 {
					triggerID, err = p.allocator.AllocID(ctx)
					if err != nil {
						return nil, 0, err
					}
				}
				views = append(views, &ClusterMaintenanceView{
					Label: &view.CompactionGroupLabel{
						CollectionID: scope.GetCollectionId(),
						PartitionID:  scope.GetPartitionId(),
						Channel:      scope.GetChannel(),
					},
					Scope:            proto.Clone(scope).(*clusteringpb.ClusterScope),
					ExpectedSnapshot: proto.Clone(baseRef).(*clusteringpb.ClusterSnapshotRef),
					Deltas:           batch,
					TotalDeltaBytes:  batchBytes,
					TriggerID:        triggerID,
				})
			}
		}
	}
	return views, triggerID, nil
}

var _ view.CompactionView = (*ClusterMaintenanceView)(nil)

type ClusterMaintenanceView struct {
	Label            *view.CompactionGroupLabel
	Scope            *clusteringpb.ClusterScope
	ExpectedSnapshot *clusteringpb.ClusterSnapshotRef
	Deltas           []*clusteringpb.ClusterDeltaRef
	TotalDeltaBytes  int64
	TriggerID        int64
}

func (v *ClusterMaintenanceView) GetGroupLabel() *view.CompactionGroupLabel {
	if v == nil {
		return &view.CompactionGroupLabel{}
	}
	return v.Label
}

func (v *ClusterMaintenanceView) GetSegmentsView() []*view.SegmentView { return nil }
func (v *ClusterMaintenanceView) GetTotalSize() float64                { return float64(v.TotalDeltaBytes) }
func (v *ClusterMaintenanceView) GetCollectionTTL() time.Duration      { return 0 }
func (v *ClusterMaintenanceView) Append(segments ...*view.SegmentView) {}
func (v *ClusterMaintenanceView) GetTriggerID() int64                  { return v.TriggerID }
func (v *ClusterMaintenanceView) Trigger() (view.CompactionView, string) {
	return v, ""
}
func (v *ClusterMaintenanceView) ForceTrigger() (view.CompactionView, string) {
	return v, ""
}
func (v *ClusterMaintenanceView) ForceTriggerAll() ([]view.CompactionView, string) {
	return []view.CompactionView{v}, ""
}
func (v *ClusterMaintenanceView) String() string {
	if v == nil {
		return "<nil>"
	}
	return fmt.Sprintf("cluster-maintenance<label=%s, field=%d, base=%d, deltas=%d>",
		v.Label.String(), v.Scope.GetFieldId(), v.ExpectedSnapshot.GetVersion(), len(v.Deltas))
}
