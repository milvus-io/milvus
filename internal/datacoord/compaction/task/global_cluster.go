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

package task

import (
	"context"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func isGlobalClusterTask(task *datapb.CompactionTask) bool {
	return task != nil && task.GetAnalyzeMode() != clusteringpb.AnalyzeMode_AnalyzeModeUnspecified
}

func isExclusiveTopologyTask(task *datapb.CompactionTask) bool {
	return task != nil && task.GetType() == datapb.CompactionType_ClusteringCompaction && task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_TrainAndAssign
}

func globalTaskScope(task *datapb.CompactionTask) *clusteringpb.ClusterScope {
	return &clusteringpb.ClusterScope{
		CollectionId: task.GetCollectionID(),
		PartitionId:  task.GetPartitionID(),
		Channel:      task.GetChannel(),
		FieldId:      task.GetClusteringKeyField().GetFieldID(),
	}
}

func validateGlobalSources(ctx context.Context, m *meta.Meta, task *datapb.CompactionTask) ([]int64, error) {
	fieldID := task.GetClusteringKeyField().GetFieldID()
	ref := task.GetExpectedSnapshot()
	fullRetrain := task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_TrainAndAssign && ref != nil
	var hasL1, hasStaleL2 bool
	repairGroupsSet := make(map[int64]struct{})
	for _, id := range task.GetInputSegments() {
		s := m.GetHealthySegment(ctx, id)
		if s == nil {
			return nil, merr.WrapErrSegmentNotFound(id)
		}
		if s.GetLevel() == datapb.SegmentLevel_L2 {
			if s.GetClusterGroupId() <= 0 || s.GetClusterFieldId() != fieldID {
				return nil, merr.WrapErrDataIntegrityMsg("Shuffle input %d lacks source group", id)
			}
			if task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_TrainAndAssign && !fullRetrain {
				return nil, merr.WrapErrDataIntegrityMsg("initial TrainAndAssign plan %d cannot consume L2 segment %d", task.GetPlanID(), id)
			}
			repairGroupsSet[s.GetClusterGroupId()] = struct{}{}
			if ref != nil && s.GetClusterSnapshotVersion() < ref.GetVersion() {
				hasStaleL2 = true
			}
		} else {
			hasL1 = true
		}
	}
	if task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_AssignOnly && !hasL1 && !hasStaleL2 {
		return nil, merr.WrapErrDataIntegrityMsg("pure L2 repair plan %d has no stale L2 source segments", task.GetPlanID())
	}
	repairGroups := make([]int64, 0, len(repairGroupsSet))
	for gid := range repairGroupsSet {
		repairGroups = append(repairGroups, gid)
	}
	slices.Sort(repairGroups)
	return repairGroups, nil
}

func (t *ClusteringCompactionTask) reserveGlobalAttempt(ctx context.Context) error {
	task := t.GetTaskProto()
	m := t.meta.(*meta.Meta)
	isTrain := task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_TrainAndAssign
	g := m.GetProducerChangeGroup(model.SegmentChangeSourceClustering, task.GetPlanID(), task.GetChannel())
	if g != nil {
		if !g.HasCluster() || g.SourceJobID != task.GetPlanID() || (isTrain && !proto.Equal(g.Cluster.ExpectedSnapshot, task.GetExpectedSnapshot())) {
			return merr.WrapErrDataIntegrityMsg("global plan lost its publication reservation")
		}
		if !g.IsTerminal() {
			if g.Cluster.Attempt != task.GetClusterAttempt() {
				return merr.WrapErrDataIntegrityMsg("global plan attempt %d conflicts with active reservation %d", task.GetClusterAttempt(), g.Cluster.Attempt)
			}
			return nil
		}
		if g.State == model.SegmentChangeStateCommitted || g.ClusterDropped() {
			return merr.WrapErrDataIntegrityMsg("global plan reservation already reached terminal state %s", g.State)
		}
		// Previous attempt ended in Aborted/Failed: allocate a fresh attempt and output range on retry.
		if task.GetClusterAttempt() <= g.Cluster.Attempt {
			if t.allocator == nil {
				return merr.WrapErrServiceInternalMsg("missing allocator to retry cluster reservation for plan %d", task.GetPlanID())
			}
			limit := task.GetPreAllocatedSegmentIDs().GetEnd() - task.GetPreAllocatedSegmentIDs().GetBegin()
			if limit <= 0 {
				limit = Params.DataCoordCfg.SegmentChangeGroupMaxMembers.GetAsInt64()
			}
			if limit <= 0 {
				return merr.WrapErrDataIntegrityMsg("invalid cluster output ID reservation limit")
			}
			start, end, allocErr := t.allocator.AllocN(limit + 1)
			if allocErr != nil {
				return allocErr
			}
			if start <= 0 || end-start != limit+1 {
				return merr.WrapErrDataIntegrityMsg("invalid retry cluster publication allocation")
			}
			nextAttempt := g.Cluster.Attempt + 1
			if err := t.UpdateAndSaveTaskMeta(func(p *datapb.CompactionTask) {
				p.ClusterAttempt = nextAttempt
				p.PreAllocatedSegmentIDs = &datapb.IDRange{Begin: start, End: start + limit}
			}); err != nil {
				return err
			}
			task = t.GetTaskProto()
		}
	}
	if task.GetClusterAttempt() <= 0 {
		return merr.WrapErrDataIntegrityMsg("invalid cluster attempt")
	}
	repairGroups, err := validateGlobalSources(ctx, m, task)
	if err != nil {
		return err
	}
	r := task.GetPreAllocatedSegmentIDs()
	if r.GetBegin() <= 0 || r.GetEnd() <= r.GetBegin() {
		return merr.WrapErrDataIntegrityMsg("missing cluster output ID reservation")
	}
	groupID := task.GetPlanID()
	if task.GetClusterAttempt() > 1 {
		groupID = r.GetEnd()
	}
	scope := globalTaskScope(task)
	g = meta.ClusteringPublicationGroup(task)
	g.GroupID = groupID
	g.Source = model.SegmentChangeSourceClustering
	g.PartitionStats = nil
	g.NewSegmentIDs = nil
	for id := r.Begin; id < r.End; id++ {
		g.NewSegmentIDs = append(g.NewSegmentIDs, id)
	}

	if isTrain {
		nextVersion := groupID
		if exp := task.GetExpectedSnapshot(); exp != nil && nextVersion <= exp.GetVersion() {
			nextVersion = exp.GetVersion() + 1
		}
		candidate := &clusteringpb.ClusterSnapshotRef{
			Scope:           scope,
			Version:         nextVersion,
			Path:            metautil.BuildClusterStatsSnapshotPath(m.ChunkManager.RootPath(), scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), nextVersion),
			TopologyVersion: nextVersion,
		}
		g.Cluster = &model.ClusterChangeState{
			Kind:              model.ClusterChangeKindTopologyReplace,
			Attempt:           task.GetClusterAttempt(),
			TopologyVersion:   nextVersion,
			ExpectedSnapshot:  task.GetExpectedSnapshot(),
			CandidateSnapshot: candidate,
			PublishedSnapshot: candidate,
			AwaitingOutputs:   true,
			FullRetrain:       task.GetExpectedSnapshot() != nil,
		}
	} else {
		pinned := task.GetExpectedSnapshot()
		if pinned == nil {
			pinned = task.GetMappingSnapshot()
		}
		if pinned == nil {
			return merr.WrapErrDataIntegrityMsg("AssignOnly shuffle plan %d requires a pinned snapshot", task.GetPlanID())
		}
		topoVer := clusterutil.EffectiveRefTopologyVersion(pinned)
		g.Cluster = &model.ClusterChangeState{
			Kind:             model.ClusterChangeKindDeltaAppend,
			Attempt:          task.GetClusterAttempt(),
			TopologyVersion:  topoVer,
			ExpectedSnapshot: proto.Clone(pinned).(*clusteringpb.ClusterSnapshotRef),
			RepairGroupIDs:   repairGroups,
			AwaitingOutputs:  true,
		}
	}

	g.Cluster.InputDigest, err = m.FreezeClusterInputs(ctx, g)
	if err != nil {
		return err
	}
	staged, _, err := m.StageAdmittedChange(ctx, g, true)
	if err != nil {
		return err
	}
	if isTrain && task.GetMappingSnapshot() != nil &&
		!proto.Equal(task.GetMappingSnapshot(), staged.Cluster.CandidateSnapshot) {
		return t.UpdateAndSaveTaskMeta(func(p *datapb.CompactionTask) {
			p.MappingSnapshot = proto.Clone(staged.Cluster.CandidateSnapshot).(*clusteringpb.ClusterSnapshotRef)
		})
	}
	return nil
}

func (t *ClusteringCompactionTask) prepareGlobalMapping(ctx context.Context, a *indexpb.AnalyzeTask) error {
	task := t.GetTaskProto()
	m := t.meta.(*meta.Meta)
	g, err := m.GetCompactionChangeGroup(task)
	if err != nil {
		return err
	}
	if g == nil || !g.HasCluster() || g.IsTerminal() || !g.Cluster.AwaitingOutputs {
		return merr.WrapErrDataIntegrityMsg("global mapping requires its active reservation")
	}
	if task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_TrainAndAssign && g.Cluster.CandidateSnapshot == nil {
		return merr.WrapErrDataIntegrityMsg("TrainAndAssign mapping requires its reserved candidate snapshot")
	}
	if a.GetVersion() <= 0 {
		return merr.WrapErrDataIntegrityMsg("invalid completed Analyze version")
	}
	mapping := task.GetExpectedSnapshot()
	stableBegin := task.GetClusterStableIdBegin()
	centroidsFile := task.GetAnalyzeCentroidsFile()
	if task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_TrainAndAssign {
		if a.GetCentroidsFile() == "" {
			return merr.WrapErrDataIntegrityMsg("missing trained centroids file")
		}
		if stableBegin <= 0 {
			if t.allocator == nil {
				return merr.WrapErrServiceInternalMsg("missing allocator for initial cluster identities")
			}
			stableBegin, _, err = t.allocator.AllocN(2 * task.GetNumClusters())
			if err != nil {
				return err
			}
		}
		centroidsFile = a.GetCentroidsFile()
		mapping = g.Cluster.CandidateSnapshot
	}
	return t.UpdateAndSaveTaskMeta(
		SetState(datapb.CompactionTaskState_pipelining),
		func(p *datapb.CompactionTask) {
			p.AnalyzeVersion = a.GetVersion()
			p.ClusterStableIdBegin = stableBegin
			p.AnalyzeCentroidsFile = centroidsFile
			if mapping != nil {
				p.MappingSnapshot = proto.Clone(mapping).(*clusteringpb.ClusterSnapshotRef)
			} else {
				p.MappingSnapshot = nil
			}
		},
	)
}

func (t *ClusteringCompactionTask) finalizeGlobalOutputs(ctx context.Context) error {
	task := t.GetTaskProto()
	m := t.meta.(*meta.Meta)
	g, err := m.GetCompactionChangeGroup(task)
	if err != nil {
		return err
	}
	if g == nil || !g.HasCluster() || g.Cluster.AwaitingOutputs {
		return merr.WrapErrDataIntegrityMsg("missing materialized global cluster group")
	}
	if g.IsTerminal() {
		return t.pollGlobalPublication()
	}
	if !g.Cluster.Finalized {
		var nonempty bool
		for _, id := range g.NewSegmentIDs {
			s := m.GetSegment(ctx, id)
			if s == nil {
				return merr.WrapErrSegmentNotFound(id)
			}
			if meta.IsEmptySegmentChangeOutput(s) {
				continue
			}
			nonempty = true
			if g.RequiresSort(meta.EnableSortCompaction()) && !s.GetIsSorted() && !s.GetIsSortedByNamespace() {
				select {
				case meta.GetStatsTaskChSingleton() <- id:
				default:
				}
				return nil
			}
		}
		if len(g.Cluster.PendingSorts) != 0 {
			return nil
		}
		digest, err := m.FreezeClusterInputs(ctx, g)
		if err != nil {
			return err
		}
		if digest != g.Cluster.InputDigest {
			return merr.WrapErrDataIntegrityMsg("cluster input digest changed before finalizing plan %d", task.GetPlanID())
		}
		var chosen *clusteringpb.ClusterSnapshotRef
		if g.Cluster.EffectiveKind() == model.ClusterChangeKindTopologyReplace {
			chosen = g.Cluster.CandidateSnapshot
			if g.Cluster.SnapshotDecided {
				chosen = g.Cluster.DecidedSnapshot
			}
			if len(g.SupersededSegmentIDs) > 0 && !nonempty {
				chosen = g.Cluster.ExpectedSnapshot
			}
		}
		g, err = m.FinalizeClusterAttempt(ctx, g, chosen)
		if err != nil {
			return err
		}
	}
	if err := t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_indexing), setResultSegments(slices.Clone(g.NewSegmentIDs))); err != nil {
		return err
	}
	meta.NotifySegmentIndexBuild(g.NewSegmentIDs...)
	return nil
}

func (t *ClusteringCompactionTask) pollGlobalPublication() error {
	task := t.GetTaskProto()
	g, err := t.meta.GetCompactionChangeGroup(task)
	if err != nil {
		return err
	}
	if g == nil {
		return merr.WrapErrDataIntegrityMsg("missing global cluster publication")
	}
	switch g.State {
	case model.SegmentChangeStateCommitted:
		return t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_completed))
	case model.SegmentChangeStateAborted, model.SegmentChangeStateFailed:
		return t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(g.FailReason))
	}
	return nil
}
