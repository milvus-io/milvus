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
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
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
	Scope       *clusteringpb.ClusterScope
	PlanID      int64
	PartitionID int64
	Channel     string
	Target      int64 // TargetGroupID (0 for L1, >0 for L2)
}

func (m *Meta) activeClusterOwners(kind model.ClusterChangeKind) []ClusterCompactionOwner {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	var owners []ClusterCompactionOwner
	for _, g := range m.segmentChangeGroups {
		if g.HasCluster() && !g.IsTerminal() && g.Cluster.EffectiveKind() == kind {
			var target int64
			if len(g.Cluster.RepairGroupIDs) > 0 {
				target = g.Cluster.RepairGroupIDs[0]
			}
			var scope *clusteringpb.ClusterScope
			if s := g.Cluster.Scope(); s != nil {
				scope = proto.Clone(s).(*clusteringpb.ClusterScope)
			}
			owners = append(owners, ClusterCompactionOwner{
				Scope:       scope,
				PlanID:      g.SourceJobID,
				PartitionID: g.PartitionID,
				Channel:     g.VChannel,
				Target:      target,
			})
		}
	}
	return owners
}

// ActiveClusterCompactionOwners returns exclusive TopologyReplace owners.
func (m *Meta) ActiveClusterCompactionOwners() []ClusterCompactionOwner {
	return m.activeClusterOwners(model.ClusterChangeKindTopologyReplace)
}

// ActiveClusterShuffleOwners returns active concurrent ClusterShuffleCompaction owners.
func (m *Meta) ActiveClusterShuffleOwners() []ClusterCompactionOwner {
	return m.activeClusterOwners(model.ClusterChangeKindShuffle)
}

// ActiveClusterShuffleCount returns active concurrent ClusterShuffleCompaction count on scope.
func (m *Meta) ActiveClusterShuffleCount(scope *clusteringpb.ClusterScope) int {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	count := 0
	for _, g := range m.segmentChangeGroups {
		if g.HasCluster() && !g.IsTerminal() && g.Cluster.EffectiveKind() == model.ClusterChangeKindShuffle &&
			proto.Equal(g.Cluster.Scope(), scope) {
			count++
		}
	}
	return count
}

// ActiveL1ClusterShufflePlanIDs returns source plan IDs of non-terminal L1 ClusterShuffle SegmentChangeGroups on scope.
func (m *Meta) ActiveL1ClusterShufflePlanIDs(scope *clusteringpb.ClusterScope) map[int64]struct{} {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	plans := make(map[int64]struct{})
	for _, g := range m.segmentChangeGroups {
		if g.HasCluster() && !g.IsTerminal() && g.Cluster.EffectiveKind() == model.ClusterChangeKindShuffle &&
			proto.Equal(g.Cluster.Scope(), scope) && len(g.Cluster.RepairGroupIDs) == 0 {
			plans[g.SourceJobID] = struct{}{}
		}
	}
	return plans
}

// ActiveClusterRepairGroupPlans maps L2 group IDs -> owning planID for non-terminal L2 ClusterShuffle groups on scope.
func (m *Meta) ActiveClusterRepairGroupPlans(scope *clusteringpb.ClusterScope) map[int64]int64 {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	groups := make(map[int64]int64)
	for _, g := range m.segmentChangeGroups {
		if g.HasCluster() && !g.IsTerminal() && g.Cluster.EffectiveKind() == model.ClusterChangeKindShuffle &&
			proto.Equal(g.Cluster.Scope(), scope) {
			for _, gid := range g.Cluster.RepairGroupIDs {
				groups[gid] = g.SourceJobID
			}
		}
	}
	return groups
}

// ActiveClusterRepairGroups returns L2 group IDs currently owned by an active ClusterShuffle repair on scope.
func (m *Meta) ActiveClusterRepairGroups(scope *clusteringpb.ClusterScope) map[int64]bool {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	groups := make(map[int64]bool)
	for _, g := range m.segmentChangeGroups {
		if g.HasCluster() && !g.IsTerminal() && g.Cluster.EffectiveKind() == model.ClusterChangeKindShuffle &&
			proto.Equal(g.Cluster.Scope(), scope) {
			for _, gid := range g.Cluster.RepairGroupIDs {
				groups[gid] = true
			}
		}
	}
	return groups
}

// ActiveClusterRepairSupersededSegments returns input L2 segment IDs superseded by non-terminal
// L2 ClusterShuffle SegmentChangeGroups on scope (awaiting sort, index build, or QueryNode handoff).
func (m *Meta) ActiveClusterRepairSupersededSegments(scope *clusteringpb.ClusterScope) map[int64]struct{} {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	segs := make(map[int64]struct{})
	for _, g := range m.segmentChangeGroups {
		if g.HasCluster() && !g.IsTerminal() && g.Cluster.EffectiveKind() == model.ClusterChangeKindShuffle &&
			len(g.Cluster.RepairGroupIDs) > 0 && proto.Equal(g.Cluster.Scope(), scope) {
			for _, segID := range g.SupersededSegmentIDs {
				if segID > 0 {
					segs[segID] = struct{}{}
				}
			}
		}
	}
	return segs
}

// Compaction plan IDs come from the global allocator, so reusing the plan ID
// as group ID gives retries a durable identity, including empty-output tasks.
// Inspect this identity before consulting the opt-in flag or parent health.
func (m *Meta) compactionChangeGroupLocked(task *datapb.CompactionTask) (*model.SegmentChangeGroup, error) {
	if task.GetType() != datapb.CompactionType_MixCompaction && task.GetType() != datapb.CompactionType_SortCompaction &&
		task.GetType() != datapb.CompactionType_ClusteringCompaction && task.GetType() != datapb.CompactionType_ClusterShuffleCompaction &&
		task.GetType() != datapb.CompactionType_BumpSchemaVersionCompaction {
		return nil, nil
	}
	g := m.segmentChangeGroups[task.GetPlanID()]
	if g == nil {
		if task.GetType() == datapb.CompactionType_SortCompaction {
			for _, candidate := range m.segmentChangeGroups {
				if job, ok := candidate.SortJobs[task.GetPlanID()]; ok {
					if candidate.CollectionID != task.GetCollectionID() || !segmentIDSetEqual(task.GetInputSegments(), []int64{job.InputSegmentID}) {
						return nil, merr.WrapErrDataIntegrityMsg("sort plan %d conflicts with its group lineage", task.GetPlanID())
					}
					return candidate, nil
				}
			}
		}
		return nil, nil
	}
	source := model.SegmentChangeSourceMixCompaction
	switch task.GetType() {
	case datapb.CompactionType_SortCompaction:
		source = model.SegmentChangeSourceSortCompaction
	case datapb.CompactionType_BumpSchemaVersionCompaction:
		source = model.SegmentChangeSourceBumpSchema
	case datapb.CompactionType_ClusteringCompaction:
		source = model.SegmentChangeSourceClustering
	case datapb.CompactionType_ClusterShuffleCompaction:
		source = model.SegmentChangeSourceClusterShuffle
	}
	parents := task.GetInputSegments()
	if task.GetType() == datapb.CompactionType_ClusteringCompaction && !g.HasCluster() {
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
	if err != nil || g == nil {
		return nil, false, err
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

func buildClusterDeltaCommit(scope *clusteringpb.ClusterScope, baseSnapshotVer int64, result *datapb.CompactionPlanResult) *model.ClusterDeltaCommit {
	if scope == nil || result == nil {
		return nil
	}
	if result.GetClusterDeltaLogId() <= 0 && len(result.GetGroupRowDeltas()) == 0 && len(result.GetNullRowDeltas()) == 0 && result.GetChangedRows() <= 0 {
		return nil
	}
	out := &model.ClusterDeltaCommit{
		Scope:               proto.Clone(scope).(*clusteringpb.ClusterScope),
		BaseSnapshotVersion: baseSnapshotVer,
		DeltaLogID:          result.GetClusterDeltaLogId(),
		ChangedRows:         result.GetChangedRows(),
	}
	if len(result.GetGroupRowDeltas()) > 0 {
		out.GroupRowDeltas = make(map[int64]int64, len(result.GetGroupRowDeltas()))
		for k, v := range result.GetGroupRowDeltas() {
			if k > 0 && v != 0 {
				out.GroupRowDeltas[k] = v
			}
		}
	}
	if len(result.GetNullRowDeltas()) > 0 {
		out.NullRowDeltas = make(map[int64]int64, len(result.GetNullRowDeltas()))
		for k, v := range result.GetNullRowDeltas() {
			if k > 0 && v != 0 {
				out.NullRowDeltas[k] = v
			}
		}
	}
	return out
}

func (m *Meta) stageCompactionOutputsLocked(ctx context.Context, task *datapb.CompactionTask, outputs []*SegmentInfo, deltaCommit *model.ClusterDeltaCommit) error {
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	partID := task.GetPartitionID()
	vchannel := task.GetChannel()
	if len(outputs) > 0 && outputs[0] != nil {
		if partID <= 0 {
			partID = outputs[0].GetPartitionID()
		}
		if vchannel == "" {
			vchannel = outputs[0].GetInsertChannel()
		}
	}
	g := &model.SegmentChangeGroup{
		GroupID: task.GetPlanID(), SourceJobID: task.GetPlanID(), Source: model.SegmentChangeSourceMixCompaction,
		CollectionID: task.GetCollectionID(), PartitionID: partID, VChannel: vchannel,
		State: model.SegmentChangeStateStaged, SupersededSegmentIDs: append([]int64(nil), task.GetInputSegments()...),
		ClusterDelta: deltaCommit.Clone(),
		CreateTS:     time.Now().Unix(),
	}
	if task.GetType() == datapb.CompactionType_SortCompaction {
		g.Source = model.SegmentChangeSourceSortCompaction
	}
	if task.GetType() == datapb.CompactionType_BumpSchemaVersionCompaction {
		g.Source = model.SegmentChangeSourceBumpSchema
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
	return g != nil && g.State == model.SegmentChangeStateStaged && seg != nil && IsFlushState(seg.GetState()) &&
		seg.GetIsInvisible() && !seg.GetIsImporting() && !seg.GetIsSorted() && !isEmptySegmentChangeOutput(seg)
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
	m.Segments.SetIsCompacting(id, true)
	return true
}

func foldGroupSortClusterDelta(
	dst *model.ClusterDeltaCommit,
	src *model.ClusterDeltaCommit,
	isL1Shuffle bool,
) *model.ClusterDeltaCommit {
	if src == nil {
		return dst
	}
	if dst == nil {
		return src.Clone()
	}
	out := dst.Clone()
	for _, logID := range src.AllDeltaLogIDs() {
		if logID <= 0 {
			continue
		}
		if out.DeltaLogID <= 0 {
			out.DeltaLogID = logID
		} else if out.DeltaLogID != logID && !slices.Contains(out.ExtraDeltaLogIDs, logID) {
			out.ExtraDeltaLogIDs = append(out.ExtraDeltaLogIDs, logID)
		}
	}
	if len(src.GroupRowDeltas) > 0 {
		if out.GroupRowDeltas == nil {
			out.GroupRowDeltas = make(map[int64]int64, len(src.GroupRowDeltas))
		}
		foldSignedDeltaMap(out.GroupRowDeltas, src.GroupRowDeltas)
	}
	if len(src.NullRowDeltas) > 0 {
		if out.NullRowDeltas == nil {
			out.NullRowDeltas = make(map[int64]int64, len(src.NullRowDeltas))
		}
		foldSignedDeltaMap(out.NullRowDeltas, src.NullRowDeltas)
	}
	if src.ChangedRows > 0 {
		if isL1Shuffle {
			out.ChangedRows = max(int64(0), out.ChangedRows-src.ChangedRows)
		} else {
			out.ChangedRows += src.ChangedRows
		}
	}
	return out
}

func (m *Meta) extractPrivateSortClusterDelta(
	task *datapb.CompactionTask,
	current *model.SegmentChangeGroup,
	oldSegment *SegmentInfo,
	output *SegmentInfo,
	fullResult *datapb.CompactionPlanResult,
) *model.ClusterDeltaCommit {
	if current == nil || oldSegment == nil || oldSegment.GetClusterGroupId() <= 0 {
		return nil
	}
	var scope *clusteringpb.ClusterScope
	var baseVer int64
	var analyzeVer int64
	if current.HasCluster() {
		scope = current.Cluster.Scope()
		baseVer = current.Cluster.BaseSnapshotVersion
		if current.ClusterDelta != nil && current.ClusterDelta.AnalyzeVersion > 0 {
			analyzeVer = current.ClusterDelta.AnalyzeVersion
		}
	} else if current.ClusterDelta != nil && current.ClusterDelta.Scope != nil {
		scope = current.ClusterDelta.Scope
		baseVer = current.ClusterDelta.BaseSnapshotVersion
		analyzeVer = current.ClusterDelta.AnalyzeVersion
	} else {
		f := m.ResolveScopeClusteringKeyField(oldSegment.GetCollectionID(), oldSegment.GetPartitionID(), oldSegment.GetInsertChannel(), task.GetSchema(), oldSegment)
		if f != nil {
			scope = &clusteringpb.ClusterScope{
				CollectionId: oldSegment.GetCollectionID(),
				PartitionId:  oldSegment.GetPartitionID(),
				Channel:      oldSegment.GetInsertChannel(),
				FieldId:      f.GetFieldID(),
			}
			baseVer = oldSegment.GetClusterSnapshotVersion()
		}
	}
	if scope == nil || baseVer <= 0 {
		return nil
	}
	delta := buildClusterDeltaCommit(scope, baseVer, fullResult)
	if delta != nil {
		delta.AnalyzeVersion = analyzeVer
		return delta
	}
	// Fallback when rows were dropped during private Sort on a non-MCLV group (G_special or non-nullable scalar)
	// without explicit CompactionPlanResult delta maps (e.g. unit tests or synthetic sort outputs).
	droppedRows := oldSegment.GetNumOfRows() - output.GetNumOfRows()
	if droppedRows <= 0 {
		return nil
	}
	gid := oldSegment.GetClusterGroupId()
	specialGID := m.GetClusterSpecialGroupID(scope)
	if current.HasCluster() && current.Cluster.SpecialGroupID > 0 {
		specialGID = current.Cluster.SpecialGroupID
	}
	if specialGID > 0 && gid == specialGID {
		return &model.ClusterDeltaCommit{
			Scope:               proto.Clone(scope).(*clusteringpb.ClusterScope),
			BaseSnapshotVersion: baseVer,
			AnalyzeVersion:      analyzeVer,
			GroupRowDeltas:      map[int64]int64{gid: -droppedRows},
			NullRowDeltas:       map[int64]int64{gid: -droppedRows},
			ChangedRows:         droppedRows,
		}
	}
	if f := typeutil.GetFieldByID(task.GetSchema(), scope.GetFieldId()); f != nil &&
		clusterutil.IsScalarClusterDataType(f.GetDataType()) && !f.GetNullable() {
		return &model.ClusterDeltaCommit{
			Scope:               proto.Clone(scope).(*clusteringpb.ClusterScope),
			BaseSnapshotVersion: baseVer,
			AnalyzeVersion:      analyzeVer,
			GroupRowDeltas:      map[int64]int64{gid: -droppedRows},
			ChangedRows:         droppedRows,
		}
	}
	return nil
}

func (m *Meta) completeGroupSortLocked(
	task *datapb.CompactionTask,
	oldSegment *SegmentInfo,
	output *SegmentInfo,
	result *datapb.CompactionSegment,
	fullResult *datapb.CompactionPlanResult,
) (bool, error) {
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	id := task.GetInputSegments()[0]
	current := m.segmentChangeGroups[m.stagedSegmentToGroup[id]]
	if current == nil {
		return false, nil
	}
	if !m.canSortGroupMemberLocked(id) || task.GetCollectionID() != current.CollectionID || output.GetCollectionID() != current.CollectionID ||
		m.Segments.GetSegment(output.GetID()) != nil || m.stagedSegmentToGroup[output.GetID()] != 0 || m.supersededSegmentToGroup[output.GetID()] != 0 {
		return true, merr.WrapErrDataIntegrityMsg("sort plan %d cannot replace group member %d", task.GetPlanID(), id)
	}
	if current.HasCluster() {
		if !isEmptySegmentChangeOutput(output) && !output.GetIsSorted() && !output.GetIsSortedByNamespace() {
			return true, merr.WrapErrDataIntegrityMsg("private Sort %d returned an unsorted segment", task.GetPlanID())
		}
		output.ClusterGroupId = result.GetClusterGroupId()
		output.VectorClusterLogs = compactResultClusterStatsLogs(result)
		output.ClusterSnapshotVersion = result.GetClusterSnapshotVersion()
	}
	next := current.Clone()
	if sortDelta := m.extractPrivateSortClusterDelta(task, current, oldSegment, output, fullResult); sortDelta != nil {
		isL1Shuffle := current.HasCluster() && len(current.Cluster.RepairGroupIDs) == 0
		next.ClusterDelta = foldGroupSortClusterDelta(next.ClusterDelta, sortDelta, isL1Shuffle)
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
