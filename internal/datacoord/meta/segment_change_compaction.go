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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// SegmentChangeL0Channels returns channels protected by nonterminal groups.
func (m *Meta) SegmentChangeL0Channels(copyCollectionIDs []int64) typeutil.Set[string] {
	channels := typeutil.NewSet[string]()
	for _, id := range copyCollectionIDs {
		if coll := m.GetCollection(id); coll != nil {
			channels.Insert(coll.VChannelNames...)
		}
	}
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	for _, g := range m.segmentChangeGroups {
		if g.IsTerminal() {
			continue
		}
		// Zero-segment ClusterMaintenanceCompaction does not touch any segment membership,
		// so it must never block L0 compaction on the channel.
		if g.HasCluster() && g.Cluster.EffectiveKind() == model.ClusterChangeKindMaintenance {
			continue
		}
		if g.VChannel != "" {
			channels.Insert(g.VChannel)
		}
		for _, id := range append(append([]int64(nil), g.NewSegmentIDs...), g.SupersededSegmentIDs...) {
			if seg := m.Segments.GetSegment(id); seg != nil {
				channels.Insert(seg.GetInsertChannel())
			}
		}
	}
	return channels
}

// ClusterCompactionOwner holds the scheduler exclusion while its publication
// is waiting for materialization, a private Sort, indexing, or commit.
type ClusterCompactionOwner struct {
	PlanID, PartitionID int64
	Channel             string
}

// ActiveClusterCompactionOwners returns partition-channel exclusive topology
// replacement owners (R0 / FullRetrain). Concurrent AssignOnly DeltaAppend and
// zero-segment Maintenance groups do NOT hold partition-channel exclusivity.
func (m *Meta) ActiveClusterCompactionOwners() []ClusterCompactionOwner {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	var owners []ClusterCompactionOwner
	for _, g := range m.segmentChangeGroups {
		if g.HasCluster() && !g.IsTerminal() && g.Cluster.EffectiveKind() == model.ClusterChangeKindTopologyReplace {
			owners = append(owners, ClusterCompactionOwner{PlanID: g.SourceJobID, PartitionID: g.PartitionID, Channel: g.VChannel})
		}
	}
	return owners
}

// ActiveClusterShuffleOwners returns active non-terminal concurrent AssignOnly
// shuffle groups. Used by the scheduler to defer exclusive TopologyReplace and
// keep queued L0 tasks waiting (rather than failing) while in-flight shuffles drain.
func (m *Meta) ActiveClusterShuffleOwners() []ClusterCompactionOwner {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	var owners []ClusterCompactionOwner
	for _, g := range m.segmentChangeGroups {
		if g.HasCluster() && !g.IsTerminal() && g.Source == model.SegmentChangeSourceClustering &&
			g.Cluster.EffectiveKind() == model.ClusterChangeKindDeltaAppend {
			owners = append(owners, ClusterCompactionOwner{PlanID: g.SourceJobID, PartitionID: g.PartitionID, Channel: g.VChannel})
		}
	}
	return owners
}

// ActiveClusterShuffleCount returns the number of active concurrent AssignOnly
// shuffle groups on the given scope.
func (m *Meta) ActiveClusterShuffleCount(scope *clusteringpb.ClusterScope) int {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	count := 0
	for _, g := range m.segmentChangeGroups {
		if g.HasCluster() && !g.IsTerminal() && g.Source == model.SegmentChangeSourceClustering &&
			g.Cluster.EffectiveKind() == model.ClusterChangeKindDeltaAppend &&
			proto.Equal(g.Cluster.Scope(), scope) {
			count++
		}
	}
	return count
}

// ActiveClusterRepairGroups returns L2 group IDs currently owned by an active
// DeltaAppend repair shuffle on the given scope.
func (m *Meta) ActiveClusterRepairGroups(scope *clusteringpb.ClusterScope) map[int64]bool {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	groups := make(map[int64]bool)
	for _, g := range m.segmentChangeGroups {
		if g.HasCluster() && !g.IsTerminal() && g.Cluster.EffectiveKind() == model.ClusterChangeKindDeltaAppend &&
			proto.Equal(g.Cluster.Scope(), scope) {
			for _, gid := range g.Cluster.RepairGroupIDs {
				groups[gid] = true
			}
		}
	}
	return groups
}

// HasActiveClusterMaintenance reports whether a Maintenance or TopologyReplace
// group is currently non-terminal for the given scope.
func (m *Meta) HasActiveClusterMaintenance(scope *clusteringpb.ClusterScope) bool {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	for _, g := range m.segmentChangeGroups {
		if !g.HasCluster() || g.IsTerminal() {
			continue
		}
		kind := g.Cluster.EffectiveKind()
		if kind == model.ClusterChangeKindMaintenance && proto.Equal(g.Cluster.Scope(), scope) {
			return true
		}
		if kind == model.ClusterChangeKindTopologyReplace && g.PartitionID == scope.GetPartitionId() && g.VChannel == scope.GetChannel() {
			return true
		}
	}
	return false
}

func clusterSortMatches(g *model.SegmentChangeGroup, t *datapb.CompactionTask, job model.SegmentChangeSortJob) bool {
	return g != nil && g.HasCluster() && g.Source == model.SegmentChangeSourceClustering &&
		t.GetType() == datapb.CompactionType_SortCompaction && g.CollectionID == t.GetCollectionID() &&
		g.PartitionID == t.GetPartitionID() && g.VChannel == t.GetChannel() && len(t.GetInputSegments()) == 1 && t.GetInputSegments()[0] == job.InputSegmentID &&
		t.GetPreAllocatedSegmentIDs().GetBegin() == job.OutputSegmentID && job.OutputSegmentID > 0 && job.OutputSegmentID < t.GetPreAllocatedSegmentIDs().GetEnd() &&
		t.GetClusterOwnerPlanId() == g.SourceJobID && t.GetClusterAttempt() == g.Cluster.Attempt
}

// PendingClusterSort verifies the precise reservation, including the generation
// and destination. A task that merely names the owner cannot bypass its lock.
func PendingClusterSort(g *model.SegmentChangeGroup, t *datapb.CompactionTask) bool {
	if g == nil || !g.HasCluster() || g.State != model.SegmentChangeStateStaged || g.Cluster.AwaitingOutputs || g.Cluster.Finalized {
		return false
	}
	job, ok := g.Cluster.PendingSorts[t.GetPlanID()]
	return ok && clusterSortMatches(g, t, job)
}

// Compaction plan IDs come from the global allocator, so reusing the plan ID
// as group ID gives retries a durable identity, including empty-output tasks.
// Inspect this identity before consulting the opt-in flag or parent health.
func (m *Meta) compactionChangeGroupLocked(task *datapb.CompactionTask) (*model.SegmentChangeGroup, error) {
	if task.GetType() == datapb.CompactionType_ClusterMaintenanceCompaction {
		g := m.producerChangeGroupLocked(model.SegmentChangeSourceClusterMaintenance, task.GetPlanID(), task.GetChannel())
		if g != nil {
			if !g.HasCluster() || g.Cluster.EffectiveKind() != model.ClusterChangeKindMaintenance ||
				g.CollectionID != task.GetCollectionID() || g.PartitionID != task.GetPartitionID() ||
				g.Cluster.Attempt != task.GetClusterAttempt() ||
				!proto.Equal(g.Cluster.ExpectedSnapshot, task.GetExpectedSnapshot()) {
				return nil, merr.WrapErrDataIntegrityMsg("cluster maintenance plan %d conflicts with its durable group", task.GetPlanID())
			}
		}
		return g, nil
	}
	if task.GetType() == datapb.CompactionType_ClusteringCompaction && task.GetAnalyzeMode() != clusteringpb.AnalyzeMode_AnalyzeModeUnspecified {
		g := m.producerChangeGroupLocked(model.SegmentChangeSourceClustering, task.GetPlanID(), task.GetChannel())
		if g != nil {
			expectedScope := &clusteringpb.ClusterScope{
				CollectionId: task.GetCollectionID(),
				PartitionId:  task.GetPartitionID(),
				Channel:      task.GetChannel(),
				FieldId:      task.GetClusteringKeyField().GetFieldID(),
			}
			if !g.HasCluster() || g.CollectionID != task.GetCollectionID() || g.PartitionID != task.GetPartitionID() ||
				g.Cluster.Attempt != task.GetClusterAttempt() ||
				!proto.Equal(g.Cluster.Scope(), expectedScope) ||
				(!g.ClusterDropped() && !segmentIDSetEqual(g.SupersededSegmentIDs, task.GetInputSegments())) {
				return nil, merr.WrapErrDataIntegrityMsg("cluster plan %d conflicts with its durable group", task.GetPlanID())
			}
			if g.Cluster.EffectiveKind() == model.ClusterChangeKindTopologyReplace && !proto.Equal(g.Cluster.ExpectedSnapshot, task.GetExpectedSnapshot()) {
				return nil, merr.WrapErrDataIntegrityMsg("cluster plan %d conflicts with its durable expected snapshot", task.GetPlanID())
			}
		}
		return g, nil
	}
	if task.GetType() != datapb.CompactionType_MixCompaction && task.GetType() != datapb.CompactionType_SortCompaction && task.GetType() != datapb.CompactionType_ClusteringCompaction && task.GetType() != datapb.CompactionType_BumpSchemaVersionCompaction {
		return nil, nil
	}
	g := m.segmentChangeGroups[task.GetPlanID()]
	if g == nil {
		if task.GetType() == datapb.CompactionType_SortCompaction {
			for _, candidate := range m.segmentChangeGroups {
				if job, ok := candidate.SortJobs[task.GetPlanID()]; ok {
					if (candidate.HasCluster() && candidate.Source == model.SegmentChangeSourceClustering && !clusterSortMatches(candidate, task, job)) || candidate.CollectionID != task.GetCollectionID() || !segmentIDSetEqual(task.GetInputSegments(), []int64{job.InputSegmentID}) {
						return nil, merr.WrapErrDataIntegrityMsg("sort plan %d conflicts with its group lineage", task.GetPlanID())
					}
					return candidate, nil
				}
			}
		}
		return nil, nil
	}
	source := model.SegmentChangeSourceMixCompaction
	if task.GetType() == datapb.CompactionType_SortCompaction {
		source = model.SegmentChangeSourceSortCompaction
	}
	if task.GetType() == datapb.CompactionType_BumpSchemaVersionCompaction {
		source = model.SegmentChangeSourceBumpSchema
	}
	parents := task.GetInputSegments()
	if task.GetType() == datapb.CompactionType_ClusteringCompaction {
		source = model.SegmentChangeSourceClustering
		parents = ClusteringPublicationGroup(task).SupersededSegmentIDs
	}
	if g.Source != source || g.SourceJobID != task.GetPlanID() || g.CollectionID != task.GetCollectionID() ||
		!segmentIDSetEqual(g.SupersededSegmentIDs, parents) {
		return nil, merr.WrapErrDataIntegrityMsg("compaction plan %d conflicts with an existing segment change group", task.GetPlanID())
	}
	return g, nil
}

func (m *Meta) GetCompactionChangeGroup(task *datapb.CompactionTask) (*model.SegmentChangeGroup, error) {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	g, err := m.compactionChangeGroupLocked(task)
	if g == nil || err != nil {
		return nil, err
	}
	return g.Clone(), nil
}

func CompactionGroupResultIDs(g *model.SegmentChangeGroup, task *datapb.CompactionTask) []int64 {
	if job, ok := g.SortJobs[task.GetPlanID()]; ok {
		return []int64{job.OutputSegmentID}
	}
	return append([]int64(nil), g.NewSegmentIDs...)
}

func (m *Meta) stagedCompactionResultLocked(task *datapb.CompactionTask, result *datapb.CompactionPlanResult) ([]*SegmentInfo, bool, error) {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	g, err := m.compactionChangeGroupLocked(task)
	if err != nil {
		return nil, false, err
	}
	if g == nil {
		if task.GetType() == datapb.CompactionType_SortCompaction && task.GetClusterOwnerPlanId() > 0 {
			inputs := task.GetInputSegments()
			if len(inputs) != 1 || !PendingClusterSort(m.segmentChangeGroups[m.stagedSegmentToGroup[inputs[0]]], task) ||
				len(result.GetSegments()) != 1 || result.GetSegments()[0].GetSegmentID() != task.GetPreAllocatedSegmentIDs().GetBegin() {
				return nil, true, merr.WrapErrDataIntegrityMsg("private Sort %d result conflicts with its reservation", task.GetPlanID())
			}
		}
		return nil, false, nil
	}
	ids := make([]int64, 0, len(result.GetSegments()))
	for _, output := range result.GetSegments() {
		ids = append(ids, output.GetSegmentID())
	}
	expected := g.InitialSegmentIDs
	if expected == nil {
		expected = g.NewSegmentIDs
	}
	if job, ok := g.SortJobs[task.GetPlanID()]; ok {
		expected = []int64{job.OutputSegmentID}
	}
	if !segmentIDSetEqual(ids, expected) {
		return nil, true, merr.WrapErrDataIntegrityMsg("compaction plan %d replay changed its registered outputs", task.GetPlanID())
	}
	for _, output := range result.GetSegments() {
		if stored := m.Segments.GetSegment(output.GetSegmentID()); stored != nil {
			if err := checkCompactionFieldSizeReplay(stored.SegmentInfo, output); err != nil {
				return nil, true, err
			}
		}
	}
	segments := make([]*SegmentInfo, 0, len(ids))
	for _, id := range CompactionGroupResultIDs(g, task) {
		if seg := m.Segments.GetSegment(id); seg != nil {
			segments = append(segments, seg)
		} else if g.State != model.SegmentChangeStateCommitted {
			return nil, true, merr.WrapErrDataIntegrityMsg("compaction plan %d has a missing staged output %d", task.GetPlanID(), id)
		}
	}
	return segments, true, nil
}

// Sorting incomplete outputs remain private members of this group until their
// sort results replace them through completeGroupSortLocked.
func (m *Meta) canStageCompactionOutputs(task *datapb.CompactionTask, outputs []*SegmentInfo) bool {
	return Params.DataCoordCfg.SegmentChangeEnabled.GetAsBool() && task.GetType() == datapb.CompactionType_MixCompaction
}

func (m *Meta) stageCompactionOutputsLocked(ctx context.Context, task *datapb.CompactionTask, outputs []*SegmentInfo, producedDelta *clusteringpb.ClusterDeltaRef) error {
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	g := &model.SegmentChangeGroup{
		GroupID: task.GetPlanID(), SourceJobID: task.GetPlanID(), Source: model.SegmentChangeSourceMixCompaction,
		CollectionID: task.GetCollectionID(), PartitionID: task.GetPartitionID(), VChannel: task.GetChannel(),
		State: model.SegmentChangeStateStaged, SupersededSegmentIDs: append([]int64(nil), task.GetInputSegments()...),
		CreateTS: time.Now().Unix(),
	}
	if task.GetType() == datapb.CompactionType_SortCompaction {
		g.Source = model.SegmentChangeSourceSortCompaction
	}
	if task.GetType() == datapb.CompactionType_BumpSchemaVersionCompaction {
		g.Source = model.SegmentChangeSourceBumpSchema
	}
	if producedDelta != nil && task.GetType() == datapb.CompactionType_MixCompaction {
		var pinnedSnap *clusteringpb.ClusterSnapshotRef
		if task.GetMappingSnapshot() != nil {
			pinnedSnap = proto.Clone(task.GetMappingSnapshot()).(*clusteringpb.ClusterSnapshotRef)
		}
		g.Cluster = &model.ClusterChangeState{
			Kind:             model.ClusterChangeKindDeltaAppend,
			Attempt:          1,
			TopologyVersion:  producedDelta.GetTopologyVersion(),
			ExpectedSnapshot: pinnedSnap,
			ProducedDelta:    proto.Clone(producedDelta).(*clusteringpb.ClusterDeltaRef),
			Finalized:        true,
		}
		digest, err := m.clusterInputRevisions(g, append([]int64(nil), task.GetInputSegments()...), false)
		if err != nil {
			return err
		}
		g.Cluster.InputDigest = digest
	}
	for _, output := range outputs {
		g.NewSegmentIDs = append(g.NewSegmentIDs, output.GetID())
		output.IsInvisible = true
	}
	g.InitialSegmentIDs = append([]int64(nil), g.NewSegmentIDs...)
	if err := m.updateSegmentsInfoAndChangeGroupsLocked(ctx, nil, []metastore.UpdateAction{metastore.SaveSegmentChangeGroup(g)}, func(pack *UpdateSegmentPack) bool {
		for _, output := range outputs {
			pack.Segments[output.GetID()] = output.Clone()
			pack.Increments[output.GetID()] = metastore.BinlogsIncrement{Segment: output.SegmentInfo}
		}
		return true
	}); err != nil {
		return err
	}
	for _, id := range task.GetInputSegments() {
		m.Segments.SetIsCompacting(id, true)
	}
	return nil
}

// Only unsorted STAGED members may enter a sort task. Other compactions still
// exclude both unpublished outputs and superseded parents.
func (m *Meta) canSortGroupMemberLocked(id int64) bool {
	g := m.segmentChangeGroups[m.stagedSegmentToGroup[id]]
	seg := m.Segments.GetSegment(id)
	clusterBusy := g != nil && g.HasCluster() && (g.Cluster.AwaitingOutputs || g.Cluster.Finalized)
	return g != nil && g.RequiresSort(true) && !clusterBusy && g.State == model.SegmentChangeStateStaged && seg != nil && IsFlushState(seg.GetState()) &&
		seg.GetIsInvisible() && !seg.GetIsImporting() && !seg.GetIsSorted() && !seg.GetIsSortedByNamespace() && !isEmptySegmentChangeOutput(seg)
}

// SegmentRequiresSort reads the admission policy for a staged cluster member.
func (m *Meta) SegmentRequiresSort(id int64, defaultEnabled bool) bool {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	return m.segmentChangeGroups[m.stagedSegmentToGroup[id]].RequiresSort(defaultEnabled)
}

func (m *Meta) GroupSortCandidates(collectionID int64) map[int64]bool {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	ids := make(map[int64]bool)
	for id := range m.stagedSegmentToGroup {
		if g := m.segmentChangeGroups[m.stagedSegmentToGroup[id]]; (collectionID <= 0 || g.CollectionID == collectionID) && m.canSortGroupMemberLocked(id) {
			ids[id] = true
		}
	}
	return ids
}

func (m *Meta) ReserveGroupSort(task *datapb.CompactionTask) bool {
	if task.GetType() != datapb.CompactionType_SortCompaction || len(task.GetInputSegments()) != 1 {
		return false
	}
	id := task.GetInputSegments()[0]
	dest := task.GetPreAllocatedSegmentIDs().GetBegin()
	defer m.LockSegments(id, dest)()
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	seg := m.Segments.GetSegment(id)
	if !m.canSortGroupMemberLocked(id) || seg.IsCompacting || seg.GetCollectionID() != task.GetCollectionID() {
		return false
	}
	g := m.segmentChangeGroups[m.stagedSegmentToGroup[id]]
	if g.HasCluster() && g.Source == model.SegmentChangeSourceClustering {
		if task.GetPartitionID() != g.PartitionID || task.GetChannel() != g.VChannel ||
			(task.GetClusterOwnerPlanId() != 0 && (task.GetClusterOwnerPlanId() != g.SourceJobID || task.GetClusterAttempt() != g.Cluster.Attempt)) {
			return false
		}
		job := model.SegmentChangeSortJob{InputSegmentID: id, OutputSegmentID: dest}
		if old, ok := g.Cluster.PendingSorts[task.GetPlanID()]; ok {
			if old != job {
				return false
			}
		} else {
			// A persisted child must replay its own pending reservation. Only
			// fresh work may register a new destination and fence a released job.
			if task.GetClusterOwnerPlanId() != 0 || task.GetClusterAttempt() != 0 || task.GetPlanID() <= 0 || dest <= 0 || dest >= task.GetPreAllocatedSegmentIDs().GetEnd() ||
				m.Segments.GetSegment(dest) != nil || m.stagedSegmentToGroup[dest] != 0 || m.supersededSegmentToGroup[dest] != 0 ||
				m.checkClusterOutputIDsLocked([]int64{dest}) != nil {
				return false
			}
			next := g.Clone()
			if next.Cluster.PendingSorts == nil {
				next.Cluster.PendingSorts = make(map[int64]model.SegmentChangeSortJob)
			}
			// A released Sort may be retried with a new plan and destination.
			// Keep the abandoned destination fenced against late uploads.
			for plan, abandoned := range next.Cluster.PendingSorts {
				if abandoned.InputSegmentID == id {
					next.Cluster.UnusedOutputIDs = append(next.Cluster.UnusedOutputIDs, abandoned.OutputSegmentID)
					delete(next.Cluster.PendingSorts, plan)
				}
			}
			next.Cluster.PendingSorts[task.GetPlanID()] = job
			if err := m.updateSegmentsInfoAndChangeGroupsMaterializedLocked(m.Ctx, nil, []metastore.UpdateAction{metastore.SaveSegmentChangeGroup(next)}, next); err != nil {
				return false
			}
		}
		task.ClusterOwnerPlanId = g.SourceJobID
		task.ClusterAttempt = g.Cluster.Attempt
	} else if task.GetClusterOwnerPlanId() != 0 || task.GetClusterAttempt() != 0 {
		return false
	}
	m.Segments.SetIsCompacting(id, true)
	return true
}

// ReleaseClusterSortClaim cannot clear a replacement child's in-memory claim
// when the old Sort finishes cleanup after a retry or coordinator restart.
func (m *Meta) ReleaseClusterSortClaim(t *datapb.CompactionTask) error {
	if len(t.GetInputSegments()) != 1 {
		return nil
	}
	id := t.GetInputSegments()[0]
	defer m.LockSegments(id, t.GetPreAllocatedSegmentIDs().GetBegin())()
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	current := m.segmentChangeGroups[m.stagedSegmentToGroup[id]]
	if !PendingClusterSort(current, t) {
		return nil
	}
	next := current.Clone()
	job := next.Cluster.PendingSorts[t.GetPlanID()]
	delete(next.Cluster.PendingSorts, t.GetPlanID())
	next.Cluster.UnusedOutputIDs = append(next.Cluster.UnusedOutputIDs, job.OutputSegmentID)
	if err := m.updateSegmentsInfoAndChangeGroupsMaterializedLocked(m.Ctx, nil, []metastore.UpdateAction{metastore.SaveSegmentChangeGroup(next)}, next); err != nil {
		return err
	}
	m.Segments.SetIsCompacting(id, false)
	return nil
}

func (m *Meta) completeGroupSortLocked(task *datapb.CompactionTask, output *SegmentInfo, result *datapb.CompactionSegment) (bool, error) {
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	id := task.GetInputSegments()[0]
	current := m.segmentChangeGroups[m.stagedSegmentToGroup[id]]
	if current == nil {
		if task.GetClusterOwnerPlanId() > 0 {
			return true, merr.WrapErrDataIntegrityMsg("private Sort %d no longer owns group member %d", task.GetPlanID(), id)
		}
		if input := m.Segments.GetSegment(id); input != nil && input.GetIsInvisible() {
			if err := m.checkClusterOutputIDsLocked([]int64{output.GetID()}); err != nil {
				return true, err
			}
		}
		return false, nil
	}
	if !m.canSortGroupMemberLocked(id) || task.GetCollectionID() != current.CollectionID || output.GetCollectionID() != current.CollectionID ||
		m.Segments.GetSegment(output.GetID()) != nil || m.stagedSegmentToGroup[output.GetID()] != 0 || m.supersededSegmentToGroup[output.GetID()] != 0 {
		return true, merr.WrapErrDataIntegrityMsg("sort plan %d cannot replace group member %d", task.GetPlanID(), id)
	}
	if current.HasCluster() && current.Source == model.SegmentChangeSourceClustering {
		if !PendingClusterSort(current, task) || task.GetPreAllocatedSegmentIDs().GetBegin() != output.GetID() {
			return true, merr.WrapErrDataIntegrityMsg("cluster Sort %d did not reserve output %d", task.GetPlanID(), output.GetID())
		}
		if !isEmptySegmentChangeOutput(output) && !output.GetIsSorted() && !output.GetIsSortedByNamespace() {
			return true, merr.WrapErrDataIntegrityMsg("private Sort %d returned an unsorted segment", task.GetPlanID())
		}
		output.ClusterGroupId = result.GetClusterGroupId()
		output.ClusterFieldId = result.GetClusterFieldId()
		output.ClusterStatsLogs = compactResultClusterStatsLogs(result)
		output.ClusterSnapshotVersion = result.GetClusterSnapshotVersion()
	}
	next := current.Clone()
	if next.HasCluster() {
		delete(next.Cluster.PendingSorts, task.GetPlanID())
	}
	if next.InitialSegmentIDs == nil {
		next.InitialSegmentIDs = append([]int64(nil), current.NewSegmentIDs...)
	}
	for i, member := range next.NewSegmentIDs {
		if member == id {
			next.NewSegmentIDs[i] = output.GetID()
		}
	}
	if next.SortJobs == nil {
		next.SortJobs = make(map[int64]model.SegmentChangeSortJob)
	}
	next.SortJobs[task.GetPlanID()] = model.SegmentChangeSortJob{InputSegmentID: id, OutputSegmentID: output.GetID()}
	output.IsInvisible = true
	err := m.updateSegmentsInfoAndChangeGroupsMaterializedLocked(m.Ctx, nil, []metastore.UpdateAction{metastore.SaveSegmentChangeGroup(next)}, next,
		func(pack *UpdateSegmentPack) bool {
			pack.Segments[output.GetID()] = output.Clone()
			pack.Increments[output.GetID()] = metastore.BinlogsIncrement{Segment: output.SegmentInfo}
			return true
		}, UpdateStatusOperator(id, commonpb.SegmentState_Dropped), UpdateCompactedOperator(id))
	return true, err
}

func ClusteringPublicationGroup(task *datapb.CompactionTask) *model.SegmentChangeGroup {
	parents := append([]int64(nil), task.GetInputSegments()...)
	for _, id := range task.GetTmpSegments() {
		if !containsInt64(task.GetResultSegments(), id) && !containsInt64(parents, id) {
			parents = append(parents, id)
		}
	}
	return &model.SegmentChangeGroup{
		GroupID: task.GetPlanID(), SourceJobID: task.GetPlanID(), Source: model.SegmentChangeSourceClustering,
		CollectionID: task.GetCollectionID(), PartitionID: task.GetPartitionID(), VChannel: task.GetChannel(),
		NewSegmentIDs: append([]int64(nil), task.GetResultSegments()...), SupersededSegmentIDs: parents,
		PartitionStats: &datapb.PartitionStatsInfo{
			CollectionID: task.GetCollectionID(), PartitionID: task.GetPartitionID(),
			VChannel: task.GetChannel(), Version: task.GetPlanID(), SegmentIDs: append([]int64(nil), task.GetResultSegments()...), CommitTime: time.Now().Unix(),
		},
	}
}
