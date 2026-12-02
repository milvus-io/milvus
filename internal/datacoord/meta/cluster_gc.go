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
	"time"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ClusterGCReceipts snapshots only global publication groups for one sweep.
func (m *Meta) ClusterGCReceipts() []*model.SegmentChangeGroup {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	var groups []*model.SegmentChangeGroup
	for _, g := range m.segmentChangeGroups {
		if g.HasCluster() {
			groups = append(groups, g.Clone())
		}
	}
	return groups
}

// CheckpointClusterGC merges into the current terminal marker under the same
// lock as collection drop. A lost acknowledgement can repeat an idempotent
// delete, but a later successful checkpoint never regresses.
func (m *Meta) CheckpointClusterGC(ctx context.Context, owned *model.SegmentChangeGroup, done model.ClusterGCProgress) error {
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	g := m.segmentChangeGroups[owned.GroupID]
	if g == nil {
		return nil
	}
	if !g.IsTerminal() || !g.HasCluster() || !owned.HasCluster() || g.Cluster.Attempt != owned.Cluster.Attempt || g.SourceJobID != owned.SourceJobID {
		return merr.WrapErrDataIntegrityMsg("changed cluster GC owner for group %d", owned.GroupID)
	}
	if g.Cluster.GC&done == done {
		return nil
	}
	next := g.Clone()
	next.Cluster.GC |= done
	if done == model.ClusterDropQuarantined {
		// A disconnected worker may have written again since the pre-drop sweep.
		next.Cluster.GC &^= model.ClusterAttemptRemoved | model.ClusterDescriptorRemoved
		next.Cluster.GCQuarantinedAt = time.Now().UnixMilli()
	}
	if err := next.Validate(); err != nil {
		return err
	}
	if err := m.Catalog.Update(ctx, metastore.SaveSegmentChangeGroup(next)); err != nil {
		return err
	}
	m.segmentChangeGroups[g.GroupID] = next
	return nil
}

// DeleteRetiredClusterReceipt releases the ID fences after object retirement
// and worker quiescence. The normal group deletion API cannot bypass GC.
func (m *Meta) DeleteRetiredClusterReceipt(ctx context.Context, owned *model.SegmentChangeGroup) error {
	defer m.LockSegments(segmentChangeGroupSegmentIDs(owned)...)()
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	g := m.segmentChangeGroups[owned.GroupID]
	if g == nil {
		return nil
	}
	const complete = model.ClusterAttemptRemoved | model.ClusterDescriptorRemoved
	if !g.IsTerminal() || !g.HasCluster() || !owned.HasCluster() || g.Cluster.GC&complete != complete || owned.Cluster.Attempt != g.Cluster.Attempt || owned.SourceJobID != g.SourceJobID {
		return merr.WrapErrDataIntegrityMsg("cluster group %d is not retired", owned.GroupID)
	}
	if err := m.validateSegmentChangeMembersRetiredLocked(g, nil); err != nil {
		return err
	}
	action := metastore.DeleteSegmentChangeGroup(g.CollectionID, g.GroupID)
	if err := m.Catalog.Update(ctx, action); err != nil {
		return err
	}
	for _, id := range g.ClusterOwnedOutputIDs() {
		if m.clusterOutputOwners[id] == g.GroupID {
			delete(m.clusterOutputOwners, id)
		}
	}
	m.applySegmentChangeGroupActionMemoryLocked(action)
	return nil
}

func (m *Meta) ClusterPlanRegistered(planID int64) bool {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	for _, g := range m.segmentChangeGroups {
		if g.HasCluster() && g.SourceJobID == planID {
			return true
		}
	}
	return false
}
