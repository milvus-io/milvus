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

// isClusterIndexTask identifies any task managed by the converged Cluster Index
// pipeline (Vector or Scalar ClusterCompaction R0/FullRetrain, or single-stage ClusterShuffleCompaction).
func isClusterIndexTask(task *datapb.CompactionTask) bool {
	if task == nil {
		return false
	}
	if task.GetType() == datapb.CompactionType_ClusterShuffleCompaction {
		return true
	}
	return task.GetType() == datapb.CompactionType_ClusteringCompaction &&
		(task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_TrainAndAssign || task.GetCandidateSnapshot() != nil)
}

func isClusterShuffleTask(task *datapb.CompactionTask) bool {
	return task != nil && task.GetType() == datapb.CompactionType_ClusterShuffleCompaction
}

func needsVectorAnalyze(task *datapb.CompactionTask) bool {
	return task != nil &&
		task.GetType() == datapb.CompactionType_ClusteringCompaction &&
		task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_TrainAndAssign &&
		task.GetAnalyzeVersion() == 0
}

func clusterTaskScope(task *datapb.CompactionTask) *clusteringpb.ClusterScope {
	return &clusteringpb.ClusterScope{
		CollectionId: task.GetCollectionID(),
		PartitionId:  task.GetPartitionID(),
		Channel:      task.GetChannel(),
		FieldId:      task.GetClusteringKeyField().GetFieldID(),
	}
}

func clusterChangeSource(task *datapb.CompactionTask) model.SegmentChangeSource {
	if isClusterShuffleTask(task) {
		return model.SegmentChangeSourceClusterShuffle
	}
	return model.SegmentChangeSourceClustering
}

// ensureCandidateSnapshot allocates the deterministic CandidateSnapshot ref (and stable/group IDs)
// on the task proto for ClusterCompaction (R0 / FullRetrain) before dispatching to a worker.
func (t *ClusteringCompactionTask) ensureCandidateSnapshot(ctx context.Context) error {
	tp := t.GetTaskProto()
	if isClusterShuffleTask(tp) {
		return nil
	}
	if tp.GetCandidateSnapshot() != nil &&
		(tp.GetAnalyzeMode() != clusteringpb.AnalyzeMode_TrainAndAssign || tp.GetClusterStableIdBegin() > 0) &&
		(!clusterutil.IsScalarClusterDataType(tp.GetClusteringKeyField().GetDataType()) || tp.GetClusterGroupIdBegin() > 0) {
		return nil
	}
	scope := clusterTaskScope(tp)
	nextVersion := tp.GetPlanID()
	if exp := tp.GetExpectedSnapshot(); exp != nil && nextVersion <= exp.GetVersion() {
		nextVersion = exp.GetVersion() + 1
	}
	candidate := tp.GetCandidateSnapshot()
	if candidate == nil {
		candidate = &clusteringpb.ClusterSnapshotRef{
			Scope:           scope,
			Version:         nextVersion,
			Path:            metautil.BuildClusterStatsSnapshotPath(t.meta.CompactionStorageRoot(), scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), nextVersion),
			TopologyVersion: nextVersion,
		}
	}
	stableBegin := tp.GetClusterStableIdBegin()
	if tp.GetAnalyzeMode() == clusteringpb.AnalyzeMode_TrainAndAssign && stableBegin <= 0 {
		if t.allocator == nil {
			return merr.WrapErrServiceInternalMsg("missing allocator for initial cluster identities")
		}
		var err error
		stableBegin, _, err = t.allocator.AllocN(2 * max(int64(1), tp.GetNumClusters()))
		if err != nil {
			return err
		}
	}
	groupBegin := tp.GetClusterGroupIdBegin()
	if clusterutil.IsScalarClusterDataType(tp.GetClusteringKeyField().GetDataType()) && groupBegin <= 0 {
		if t.allocator == nil {
			return merr.WrapErrServiceInternalMsg("missing allocator for scalar cluster group IDs")
		}
		// Reserve a generous range of unique group IDs for equal-depth scalar buckets.
		maxGroups := max(int64(64), Params.DataCoordCfg.SegmentChangeGroupMaxMembers.GetAsInt64())
		var err error
		groupBegin, _, err = t.allocator.AllocN(maxGroups)
		if err != nil {
			return err
		}
	}
	return t.UpdateAndSaveTaskMeta(func(p *datapb.CompactionTask) {
		p.CandidateSnapshot = proto.Clone(candidate).(*clusteringpb.ClusterSnapshotRef)
		p.ClusterStableIdBegin = stableBegin
		p.ClusterGroupIdBegin = groupBegin
	})
}

func (t *ClusteringCompactionTask) prepareVectorMapping(ctx context.Context, a *indexpb.AnalyzeTask) error {
	if a.GetVersion() <= 0 {
		return merr.WrapErrDataIntegrityMsg("invalid completed Analyze version")
	}
	if a.GetCentroidsFile() == "" {
		return merr.WrapErrDataIntegrityMsg("missing trained centroids file")
	}
	if err := t.ensureCandidateSnapshot(ctx); err != nil {
		return err
	}
	return t.UpdateAndSaveTaskMeta(
		SetState(datapb.CompactionTaskState_pipelining),
		func(p *datapb.CompactionTask) {
			p.AnalyzeVersion = a.GetVersion()
			p.AnalyzeCentroidsFile = a.GetCentroidsFile()
		},
	)
}

func (t *ClusteringCompactionTask) pollClusterPublication() error {
	task := t.GetTaskProto()
	g, err := t.meta.GetCompactionChangeGroup(task)
	if err != nil {
		return err
	}
	if g == nil {
		return merr.WrapErrDataIntegrityMsg("missing cluster publication group for plan %d", task.GetPlanID())
	}
	switch g.State {
	case model.SegmentChangeStateCommitted:
		t.recordClusterTurnoverOnCommit(task, g)
		return t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_completed))
	case model.SegmentChangeStateAborted, model.SegmentChangeStateFailed:
		return t.UpdateAndSaveTaskMeta(SetState(datapb.CompactionTaskState_failed), setFailReason(g.FailReason))
	}
	return nil
}

// recordClusterTurnoverOnCommit updates the pure in-memory scopeTurnoverTracker for Vector scopes
// so RefreshStats receives immediate dirty wakeup notifications on Shuffle commits (and clears on R0/FullRetrain).
func (t *ClusteringCompactionTask) recordClusterTurnoverOnCommit(task *datapb.CompactionTask, g *model.SegmentChangeGroup) {
	m, ok := t.meta.(*meta.Meta)
	if !ok || m.ClusterTurnover() == nil {
		return
	}
	if !clusterutil.IsVectorClusterDataType(task.GetClusteringKeyField().GetDataType()) {
		return
	}
	scope := clusterTaskScope(task)
	if !isClusterShuffleTask(task) {
		m.ClusterTurnover().ClearTurnover(scope, nil)
		return
	}
	for _, segID := range g.NewSegmentIDs {
		seg := m.GetSegment(m.CompactionContext(), segID)
		if seg != nil && seg.GetClusterGroupId() > 0 && seg.GetNumOfRows() > 0 {
			m.ClusterTurnover().RecordTurnover(scope, seg.GetClusterGroupId(), seg.GetNumOfRows(), 0)
		}
	}
}
