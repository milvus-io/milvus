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
	"maps"
	"math"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/internal/util/clusteringindex"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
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
	g, err := m.GetCompactionChangeGroup(task)
	if err != nil {
		return err
	}
	if g != nil {
		if !g.HasCluster() || g.SourceJobID != task.GetPlanID() || g.Cluster.Attempt != task.GetClusterAttempt() ||
			!proto.Equal(g.Cluster.ExpectedSnapshot, task.GetExpectedSnapshot()) || g.IsTerminal() {
			return merr.WrapErrDataIntegrityMsg("global plan lost its publication reservation")
		}
		return nil
	}
	if task.GetClusterAttempt() <= 0 {
		return merr.WrapErrDataIntegrityMsg("invalid exclusive cluster attempt")
	}
	if err := validateGlobalSources(ctx, m, task); err != nil {
		return err
	}
	scope := globalTaskScope(task)
	nextVersion := task.GetPlanID()
	if exp := task.GetExpectedSnapshot(); exp != nil && nextVersion <= exp.GetVersion() {
		nextVersion = exp.GetVersion() + 1
	}
	candidate := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: nextVersion,
		Path:    metautil.BuildClusterStatsSnapshotPath(m.ChunkManager.RootPath(), scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), nextVersion),
	}
	g = meta.ClusteringPublicationGroup(task)
	g.Source = model.SegmentChangeSourceClustering
	g.PartitionStats = nil
	g.Cluster = &model.ClusterChangeState{
		Attempt:           task.GetClusterAttempt(),
		ExpectedSnapshot:  task.GetExpectedSnapshot(),
		CandidateSnapshot: candidate,
		PublishedSnapshot: candidate,
		AwaitingOutputs:   true,
	}
	r := task.GetPreAllocatedSegmentIDs()
	if r.GetBegin() <= 0 || r.GetEnd() <= r.GetBegin() {
		return merr.WrapErrDataIntegrityMsg("missing cluster output ID reservation")
	}
	for id := r.Begin; id < r.End; id++ {
		g.NewSegmentIDs = append(g.NewSegmentIDs, id)
	}
	g.Cluster.InputDigest, err = m.FreezeClusterInputs(ctx, g)
	if err != nil {
		return err
	}
	_, _, err = m.StageAdmittedChange(ctx, g, true)
	return err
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
	if task.GetAnalyzeMode() == clusteringpb.AnalyzeMode_TrainAndAssign {
		if a.GetCentroidsFile() == "" {
			return merr.WrapErrDataIntegrityMsg("missing trained centroids file")
		}
		b, err := m.ChunkManager.Read(ctx, a.GetCentroidsFile())
		if err != nil {
			return err
		}
		keys := new(clusteringpb.ClusteringCentroidsStats)
		if err = proto.Unmarshal(b, keys); err != nil {
			return merr.WrapErrDataIntegrity(err, "decode trained centroids")
		}
		counts := keys.GetNumInCentroid()
		if int64(len(keys.GetCentroids())) != task.GetNumClusters() || len(counts) != len(keys.GetCentroids()) {
			return merr.WrapErrDataIntegrityMsg("unexpected first training geometry")
		}
		cfg := &paramtable.Get().KnowhereConfig
		planParams := maps.Clone(cfg.GetCompactionPlanParams())
		if planParams == nil {
			planParams = make(map[string]string, 1)
		}
		planParams["metric_type"] = task.GetClusterMetricType()
		groups, err := analyzecgowrapper.BuildCompactionPlan(ctx, keys, task.GetClusteringKeyField().GetDataType(), counts, cfg.ClusterType.GetValue(), planParams, task.GetPreferSegmentRows())
		if err != nil {
			return err
		}
		stableBegin, _, err := t.allocator.AllocN(2 * task.GetNumClusters())
		if err != nil {
			return err
		}
		ids, groupIDs, err := initialClusterIdentities(stableBegin, groups, counts)
		if err != nil {
			return err
		}
		dim, err := typeutil.GetDim(task.GetClusteringKeyField())
		if err != nil {
			return err
		}
		md := &clusteringpb.ClusterStatsSnapshot{
			FormatVersion:    clusterutil.SnapshotFormatVersion,
			Scope:            globalTaskScope(task),
			Version:          g.Cluster.CandidateSnapshot.GetVersion(),
			DataType:         task.GetClusteringKeyField().GetDataType(),
			Dim:              dim,
			MetricType:       task.GetClusterMetricType(),
			ClusterIds:       ids,
			ClusterGroupIds:  groupIDs,
			HeadIndexVersion: clusteringindex.DefaultHeadVersion(),
			HeadIndexParams:  maps.Clone(cfg.GetClusterIndexParams()),
		}
		if err := writeClusterCandidate(ctx, m, g, md, keys, counts); err != nil {
			return err
		}
		mapping = g.Cluster.CandidateSnapshot
	}
	return t.UpdateAndSaveTaskMeta(
		SetState(datapb.CompactionTaskState_pipelining),
		func(p *datapb.CompactionTask) {
			p.AnalyzeVersion = a.GetVersion()
			p.MappingSnapshot = proto.Clone(mapping).(*clusteringpb.ClusterSnapshotRef)
		},
	)
}

// Unpopulated centroid buckets retain stable identity. Until those buckets receive
// rows, the smallest live group owns them deterministically across retries.
func initialClusterIdentities(first int64, groups []int32, counts []int64) ([]int64, []int64, error) {
	k := int64(len(groups))
	if k <= 0 || len(groups) != len(counts) || first <= 0 || k > (math.MaxInt64-first)/2 {
		return nil, nil, merr.WrapErrDataIntegrityMsg("invalid stable cluster ID allocation")
	}
	fallback := int32(math.MaxInt32)
	for i, g := range groups {
		if int64(g) >= k || g < -1 || counts[i] < 0 || (counts[i] > 0 && g < 0) {
			return nil, nil, merr.WrapErrDataIntegrityMsg("invalid first training group")
		}
		if g >= 0 && counts[i] > 0 && g < fallback {
			fallback = g
		}
	}
	if fallback == math.MaxInt32 {
		return nil, nil, merr.WrapErrDataIntegrityMsg("no occupied cluster after first training")
	}
	ids := make([]int64, k)
	owners := make([]int64, k)
	for i, g := range groups {
		if g < 0 {
			g = fallback
		}
		ids[i] = first + int64(i)
		owners[i] = first + k + int64(g)
	}
	return ids, owners, nil
}

func writeClusterCandidate(ctx context.Context, m *meta.Meta, g *model.SegmentChangeGroup, md *clusteringpb.ClusterStatsSnapshot, keys *clusteringpb.ClusteringCentroidsStats, counts []int64) error {
	prefix := metautil.ClusterAttemptPrefix(m.ChunkManager.RootPath(), g.SourceJobID, g.Cluster.Attempt)
	storedKeys := proto.Clone(keys).(*clusteringpb.ClusteringCentroidsStats)
	storedKeys.NumInCentroid = nil
	b, err := proto.Marshal(storedKeys)
	if err != nil {
		return err
	}
	md.Version = g.Cluster.CandidateSnapshot.GetVersion()
	md.CentroidsVersion = md.Version
	md.CentroidsFile = prefix + "centroids.pb"
	md.CentroidsFileSize = int64(len(b))
	md.HeadIndexVersion = clusteringindex.DefaultHeadVersion()
	md.HeadIndexParams = maps.Clone(paramtable.Get().KnowhereConfig.GetClusterIndexParams())
	md.HeadIndexFiles = nil
	md.ClusterCountFile = prefix + "cluster_counts"
	if err = m.ChunkManager.Write(ctx, md.CentroidsFile, b); err != nil {
		return err
	}
	rawCounts, err := clusterutil.MarshalClusterCounts(counts)
	if err != nil {
		return err
	}
	if err = m.ChunkManager.Write(ctx, md.ClusterCountFile, rawCounts); err != nil {
		return err
	}
	md.HeadIndexFiles, err = clusteringindex.Build(ctx, m.ChunkManager, md, storedKeys, prefix)
	if err != nil {
		return err
	}
	if err = clusterutil.ValidatePublicationArtifacts(md, nil, g.Cluster.CandidateSnapshot, m.ChunkManager.RootPath(), g.SourceJobID, g.Cluster.Attempt); err != nil {
		return err
	}
	snapshot, err := clusterutil.NewSnapshot(md)
	if err != nil {
		return err
	}
	b, err = snapshot.MarshalBinary()
	if err != nil {
		return err
	}
	return m.ChunkManager.Write(ctx, g.Cluster.CandidateSnapshot.GetPath(), b)
}

func writePartialCountCandidate(ctx context.Context, m *meta.Meta, g *model.SegmentChangeGroup, prevMeta *clusteringpb.ClusterStatsSnapshot, counts []int64) error {
	prefix := metautil.ClusterAttemptPrefix(m.ChunkManager.RootPath(), g.SourceJobID, g.Cluster.Attempt)
	rawCounts, err := clusterutil.MarshalClusterCounts(counts)
	if err != nil {
		return err
	}
	md := proto.Clone(prevMeta).(*clusteringpb.ClusterStatsSnapshot)
	md.Version = g.Cluster.CandidateSnapshot.GetVersion()
	md.CentroidsVersion = clusterutil.EffectiveCentroidsVersion(prevMeta)
	md.ClusterCountFile = prefix + "cluster_counts"
	if err := m.ChunkManager.Write(ctx, md.ClusterCountFile, rawCounts); err != nil {
		return err
	}
	if err := clusterutil.ValidatePublicationArtifacts(md, prevMeta, g.Cluster.CandidateSnapshot, m.ChunkManager.RootPath(), g.SourceJobID, g.Cluster.Attempt); err != nil {
		return err
	}
	snapshot, err := clusterutil.NewSnapshot(md)
	if err != nil {
		return err
	}
	b, err := snapshot.MarshalBinary()
	if err != nil {
		return err
	}
	return m.ChunkManager.Write(ctx, g.Cluster.CandidateSnapshot.GetPath(), b)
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
		if g.RequiresSort(meta.EnableSortCompaction()) {
			for _, id := range g.NewSegmentIDs {
				s := m.GetSegment(ctx, id)
				if s == nil {
					return merr.WrapErrSegmentNotFound(id)
				}
				if !meta.IsEmptySegmentChangeOutput(s) && !s.GetIsSorted() && !s.GetIsSortedByNamespace() {
					// One wake-up reconciles all missing children. The periodic
					// sweep also runs when this bounded channel is full.
					select {
					case meta.GetStatsTaskChSingleton() <- id:
					default:
					}
					return nil
				}
			}
		}
		if len(g.Cluster.PendingSorts) != 0 {
			return nil
		}
		chosen := g.Cluster.CandidateSnapshot
		if expected := g.Cluster.ExpectedSnapshot; expected != nil {
			md, keys, nextCounts, centroidsChanged, countsChanged, err := computeClusterSuccessor(ctx, m, task, g)
			if err != nil {
				return err
			}
			if centroidsChanged {
				if err := writeClusterCandidate(ctx, m, g, md, keys, nextCounts); err != nil {
					return err
				}
			} else if countsChanged {
				if err := writePartialCountCandidate(ctx, m, g, md, nextCounts); err != nil {
					return err
				}
			} else {
				chosen = expected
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
