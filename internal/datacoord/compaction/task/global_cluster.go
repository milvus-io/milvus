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
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func isGlobalClusterTask(task *datapb.CompactionTask) bool {
	return task != nil && task.GetAnalyzeMode() != clusteringpb.AnalyzeMode_AnalyzeModeUnspecified
}

func globalTaskScope(task *datapb.CompactionTask) *clusteringpb.ClusterScope {
	return &clusteringpb.ClusterScope{
		CollectionId: task.GetCollectionID(),
		PartitionId:  task.GetPartitionID(),
		Channel:      task.GetChannel(),
		FieldId:      task.GetClusteringKeyField().GetFieldID(),
	}
}

func validateGlobalSources(ctx context.Context, m *meta.Meta, task *datapb.CompactionTask) error {
	fieldID := task.GetClusteringKeyField().GetFieldID()
	ref := task.GetExpectedSnapshot()
	fullRetrain := task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_TrainAndAssign && ref != nil
	var hasL1, hasStaleL2 bool
	for _, id := range task.GetInputSegments() {
		s := m.GetHealthySegment(ctx, id)
		if s == nil {
			return merr.WrapErrSegmentNotFound(id)
		}
		if s.GetLevel() == datapb.SegmentLevel_L2 {
			if s.GetClusterGroupId() <= 0 || s.GetClusterFieldId() != fieldID {
				return merr.WrapErrDataIntegrityMsg("Shuffle input %d lacks source group", id)
			}
			if task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_TrainAndAssign && !fullRetrain {
				return merr.WrapErrDataIntegrityMsg("initial TrainAndAssign plan %d cannot consume L2 segment %d", task.GetPlanID(), id)
			}
			if ref != nil && s.GetClusterSnapshotVersion() < ref.GetVersion() {
				hasStaleL2 = true
			}
		} else {
			hasL1 = true
		}
	}
	if task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_AssignOnly && !hasL1 && !hasStaleL2 {
		return merr.WrapErrDataIntegrityMsg("pure L2 repair plan %d has no stale L2 source segments", task.GetPlanID())
	}
	return nil
}

func (t *ClusteringCompactionTask) reserveGlobalAttempt(ctx context.Context) error {
	task := t.GetTaskProto()
	m := t.meta.(*meta.Meta)
	g := m.GetProducerChangeGroup(model.SegmentChangeSourceClustering, task.GetPlanID(), task.GetChannel())
	if g != nil {
		if !g.HasCluster() || g.SourceJobID != task.GetPlanID() || !proto.Equal(g.Cluster.ExpectedSnapshot, task.GetExpectedSnapshot()) {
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
		return merr.WrapErrDataIntegrityMsg("invalid exclusive cluster attempt")
	}
	if err := validateGlobalSources(ctx, m, task); err != nil {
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
	nextVersion := groupID
	if exp := task.GetExpectedSnapshot(); exp != nil && nextVersion <= exp.GetVersion() {
		nextVersion = exp.GetVersion() + 1
	}
	candidate := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: nextVersion,
		Path:    metautil.BuildClusterStatsSnapshotPath(m.ChunkManager.RootPath(), scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), nextVersion),
	}
	g = meta.ClusteringPublicationGroup(task)
	g.GroupID = groupID
	g.Source = model.SegmentChangeSourceClustering
	g.PartitionStats = nil
	g.Cluster = &model.ClusterChangeState{
		Attempt:           task.GetClusterAttempt(),
		ExpectedSnapshot:  task.GetExpectedSnapshot(),
		CandidateSnapshot: candidate,
		PublishedSnapshot: candidate,
		AwaitingOutputs:   true,
		FullRetrain:       task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_TrainAndAssign && task.GetExpectedSnapshot() != nil,
	}
	g.NewSegmentIDs = nil
	for id := r.Begin; id < r.End; id++ {
		g.NewSegmentIDs = append(g.NewSegmentIDs, id)
	}
	var err error
	g.Cluster.InputDigest, err = m.FreezeClusterInputs(ctx, g)
	if err != nil {
		return err
	}
	staged, _, err := m.StageAdmittedChange(ctx, g, true)
	if err != nil {
		return err
	}
	if task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_TrainAndAssign && task.GetMappingSnapshot() != nil &&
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
	if g == nil || !g.HasCluster() || g.Cluster.CandidateSnapshot == nil || g.IsTerminal() || !g.Cluster.AwaitingOutputs {
		return merr.WrapErrDataIntegrityMsg("global mapping requires its active reservation")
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
	if g == nil || !g.HasCluster() || g.Cluster.CandidateSnapshot == nil || g.Cluster.AwaitingOutputs {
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
				// One wake-up reconciles all missing children. The periodic
				// sweep also runs when this bounded channel is full.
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
		chosen := g.Cluster.CandidateSnapshot
		if g.Cluster.SnapshotDecided {
			chosen = g.Cluster.DecidedSnapshot
		}
		if len(g.SupersededSegmentIDs) > 0 && !nonempty {
			chosen = g.Cluster.ExpectedSnapshot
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
