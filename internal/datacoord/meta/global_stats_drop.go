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
	"math"
	"slices"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// CommitPartitionDrop joins the RootCoord marker with every affected Global.
// Install both domains under the same collection publication lock.
func (m *Meta) CommitPartitionDrop(ctx context.Context, partition *model.Partition, publish func()) error {
	if partition == nil || partition.State != etcdpb.PartitionState_PartitionDropping {
		return merr.WrapErrServiceInternalMsg("global partition drop requires a Dropping partition")
	}
	defer m.globalStats.lockWriters(partition.CollectionID)()
	var actions []metastore.UpdateAction
	var infos []*model.GlobalStatsInfo
	if m.globalStats != nil {
		for current := range m.globalStats.fields(partition.CollectionID).all() {
			if slices.Contains(current.DroppedPartitions, partition.PartitionID) {
				continue
			}
			droppedPartitions := slices.Clone(current.DroppedPartitions)
			if slices.ContainsFunc(current.Partitions, func(p model.GlobalStatsPartition) bool { return p.PartitionID == partition.PartitionID }) {
				droppedPartitions = append(droppedPartitions, partition.PartitionID)
			}
			next, edits, err := m.prunePartitionCoverage(current, droppedPartitions, func(id int64) bool { return id == partition.PartitionID })
			if err != nil {
				return err
			}
			if next == nil {
				continue
			}
			actions = append(actions, edits...)
			infos = append(infos, next)
		}
	}
	actions = append(actions, metastore.SavePartition(partition))
	if err := m.Catalog.Update(ctx, actions...); err != nil {
		return err
	}
	defer m.globalStats.lockPublication(partition.CollectionID)()
	if len(infos) > 0 {
		m.globalStats.publish(infos, actions)
	}
	if publish != nil {
		publish()
	}
	return nil
}

func withGlobalStatsDroppedPartitions(current *model.GlobalStatsInfo, droppedPartitions []int64) (*model.GlobalStatsInfo, error) {
	if current.Version == math.MaxInt64 {
		return nil, merr.WrapErrServiceInternalMsg("global stats version exhausted")
	}
	next := *current
	slices.Sort(droppedPartitions)
	next.DroppedPartitions = droppedPartitions
	next.Version++
	return &next, next.Validate()
}

// RootCoord's CollectionSource is recovered before DataCoord. Calibration uses
// all Created partitions, never QueryCoord's selectively loaded partitions.
func (m *Meta) reconcileGlobalStatsDroppedPartitions(ctx context.Context) error {
	var actions []metastore.UpdateAction
	var infos []*model.GlobalStatsInfo
	for current := range m.globalStats.all() {
		collection := m.GetCollection(current.Key.CollectionID)
		if !collection.IsCreated() {
			// Whole-collection deletion follows the existing collection GC path.
			continue
		}
		partitions := typeutil.NewSet(collection.Partitions...)
		var droppedPartitions []int64
		for _, partition := range current.Partitions {
			if !partitions.Contain(partition.PartitionID) {
				droppedPartitions = append(droppedPartitions, partition.PartitionID)
			}
		}
		slices.Sort(droppedPartitions)
		next, edits, err := m.prunePartitionCoverage(current, droppedPartitions, func(id int64) bool { return !partitions.Contain(id) })
		if err != nil {
			return err
		}
		if next == nil {
			continue
		}
		actions = append(actions, edits...)
		infos = append(infos, next)
	}
	if len(infos) == 0 {
		return nil
	}
	if err := m.Catalog.Update(ctx, actions...); err != nil {
		return err
	}
	m.globalStats.publish(infos, actions)
	return nil
}

func (m *Meta) prunePartitionCoverage(current *model.GlobalStatsInfo, droppedPartitions []int64, dropped func(int64) bool) (*model.GlobalStatsInfo, []metastore.UpdateAction, error) {
	var edits []metastore.UpdateAction
	// Complete coverage is immutable until GC removes the entire index.
	if current.CompleteVersion == 0 {
		for id := range m.globalStats.coverage(current.Key) {
			segment := m.Segments.GetSegment(id)
			if segment == nil || dropped(segment.GetPartitionID()) {
				edits = append(edits, metastore.DropGlobalStatsMerged(current.Key, id))
			}
		}
	}
	if len(edits) == 0 && slices.Equal(droppedPartitions, current.DroppedPartitions) {
		return nil, nil, nil
	}
	next, err := withGlobalStatsDroppedPartitions(current, droppedPartitions)
	if err != nil {
		return nil, nil, err
	}
	if !slices.Equal(current.DroppedPartitions, droppedPartitions) {
		edits = append(edits, metastore.SaveGlobalStatsDroppedPartitions(next.Key, droppedPartitions))
	}
	edits = append(edits, metastore.SaveGlobalStatsVersion(model.GlobalStatsRef{Key: next.Key, Version: next.Version}))
	return next, edits, nil
}
