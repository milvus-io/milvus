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

package compactor

import (
	"context"
	"fmt"
	"slices"

	"go.opentelemetry.io/otel"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ Compactor = (*clusterMaintenanceCompactionTask)(nil)

type clusterMaintenanceCompactionTask struct {
	ctx              context.Context
	cancel           context.CancelFunc
	done             chan struct{}
	tr               *timerecord.TimeRecorder
	binlogIO         io.BinlogIO
	plan             *datapb.CompactionPlan
	compactionParams compaction.Params
}

func NewClusterMaintenanceCompactionTask(
	ctx context.Context,
	binlogIO io.BinlogIO,
	plan *datapb.CompactionPlan,
	compactionParams compaction.Params,
) *clusterMaintenanceCompactionTask {
	ctx, cancel := context.WithCancel(ctx)
	return &clusterMaintenanceCompactionTask{
		ctx:              ctx,
		cancel:           cancel,
		done:             make(chan struct{}, 1),
		tr:               timerecord.NewTimeRecorder("cluster_maintenance_compaction"),
		binlogIO:         binlogIO,
		plan:             plan,
		compactionParams: compactionParams,
	}
}

func (t *clusterMaintenanceCompactionTask) Complete() {
	t.done <- struct{}{}
}

func (t *clusterMaintenanceCompactionTask) Stop() {
	t.cancel()
	<-t.done
}

func (t *clusterMaintenanceCompactionTask) GetPlanID() typeutil.UniqueID {
	return t.plan.GetPlanID()
}

func (t *clusterMaintenanceCompactionTask) GetCollection() typeutil.UniqueID {
	if exp := t.plan.GetClusterExpectedSnapshot(); exp != nil {
		return exp.GetScope().GetCollectionId()
	}
	if cand := t.plan.GetClusterCandidateSnapshot(); cand != nil {
		return cand.GetScope().GetCollectionId()
	}
	return 0
}

func (t *clusterMaintenanceCompactionTask) GetChannelName() string {
	return t.plan.GetChannel()
}

func (t *clusterMaintenanceCompactionTask) GetCompactionType() datapb.CompactionType {
	return t.plan.GetType()
}

func (t *clusterMaintenanceCompactionTask) GetSlotUsage() int64 {
	if s := t.plan.GetSlotUsage(); s > 0 {
		return s
	}
	return 1
}

func (t *clusterMaintenanceCompactionTask) GetStorageConfig() *indexpb.StorageConfig {
	return t.compactionParams.StorageConfig
}

func (t *clusterMaintenanceCompactionTask) Compact() (*datapb.CompactionPlanResult, error) {
	ctx, span := otel.Tracer(typeutil.DataNodeRole).Start(t.ctx, fmt.Sprintf("clusterMaintenance-%d", t.GetPlanID()))
	defer span.End()

	if t.plan.GetType() != datapb.CompactionType_ClusterMaintenanceCompaction {
		return nil, merr.WrapErrIllegalCompactionPlan("illegal compaction type for cluster maintenance")
	}
	expected := t.plan.GetClusterExpectedSnapshot()
	candidate := t.plan.GetClusterCandidateSnapshot()
	deltas := t.plan.GetClusterDeltas()
	if expected == nil || candidate == nil || len(deltas) == 0 || t.plan.GetClusterAttempt() <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("incomplete ClusterMaintenanceCompaction plan %d", t.plan.GetPlanID())
	}
	scope := expected.GetScope()
	root := t.compactionParams.StorageConfig.GetRootPath()
	if !validateSnapshotRefPath(root, scope, expected) || !validateSnapshotRefPath(root, scope, candidate) || candidate.GetVersion() <= expected.GetVersion() {
		return nil, merr.WrapErrDataIntegrityMsg("invalid ClusterMaintenanceCompaction expected/candidate snapshot pair on plan %d", t.plan.GetPlanID())
	}

	// 1. Load pinned base ClusterStatsSnapshot, centroids, and cluster_counts.
	snapBlobs, err := t.binlogIO.Download(ctx, []string{expected.GetPath()})
	if err != nil {
		return nil, err
	}
	if len(snapBlobs) != 1 {
		return nil, merr.WrapErrDataIntegrityMsg("missing expected cluster snapshot %q", expected.GetPath())
	}
	snapshot, err := clusterutil.UnmarshalSnapshot(snapBlobs[0])
	if err != nil {
		return nil, err
	}
	expectedMeta := snapshot.Metadata()
	if err := clusterutil.ValidateSnapshotBinding(expectedMeta, expected); err != nil {
		return nil, err
	}
	k := len(expectedMeta.GetClusterIds())
	topoVer := clusterutil.EffectiveTopologyVersion(expectedMeta)
	if candidate.GetTopologyVersion() > 0 && candidate.GetTopologyVersion() != topoVer {
		return nil, merr.WrapErrDataIntegrityMsg("candidate topology version %d differs from expected %d", candidate.GetTopologyVersion(), topoVer)
	}

	baseBlobs, err := t.binlogIO.Download(ctx, []string{expectedMeta.GetCentroidsFile(), expectedMeta.GetClusterCountFile()})
	if err != nil {
		return nil, err
	}
	if len(baseBlobs) != 2 || int64(len(baseBlobs[0])) != expectedMeta.GetCentroidsFileSize() {
		return nil, merr.WrapErrDataIntegrityMsg("missing or mismatched base cluster artifacts on plan %d", t.plan.GetPlanID())
	}
	prevKeys := new(clusteringpb.ClusteringCentroidsStats)
	if err := proto.Unmarshal(baseBlobs[0], prevKeys); err != nil || len(prevKeys.GetCentroids()) != k {
		return nil, merr.WrapErrDataIntegrityMsg("invalid frozen centroid file on plan %d", t.plan.GetPlanID())
	}
	baseCounts, err := clusterutil.UnmarshalClusterCounts(baseBlobs[1], k)
	if err != nil {
		return nil, err
	}

	// 2. Open native dual-track drift handle and stream-merge every selected MCDP delta.
	drift, err := analyzecgowrapper.OpenClusterDrift(
		baseBlobs[0],
		expectedMeta.GetDataType(),
		expectedMeta.GetMetricType(),
		paramtable.Get().KnowhereConfig.ClusterType.GetValue(),
		0,
		uint32(k),
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = drift.Close() }()

	seenDeltas := make(map[int64]struct{}, len(deltas))
	for _, deltaRef := range deltas {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := clusterutil.ValidateDeltaRef(deltaRef); err != nil {
			return nil, err
		}
		if !proto.Equal(deltaRef.GetScope(), scope) || deltaRef.GetTopologyVersion() != topoVer {
			return nil, merr.WrapErrDataIntegrityMsg("cluster delta %d scope or topology version mismatch", deltaRef.GetDeltaId())
		}
		if _, dup := seenDeltas[deltaRef.GetDeltaId()]; dup {
			return nil, merr.WrapErrDataIntegrityMsg("duplicate cluster delta %d in maintenance plan %d", deltaRef.GetDeltaId(), t.plan.GetPlanID())
		}
		seenDeltas[deltaRef.GetDeltaId()] = struct{}{}

		dBlobs, err := t.binlogIO.Download(ctx, []string{deltaRef.GetPath()})
		if err != nil {
			return nil, err
		}
		if len(dBlobs) != 1 {
			return nil, merr.WrapErrDataIntegrityMsg("missing cluster delta blob %q", deltaRef.GetPath())
		}
		partial, err := clusterutil.UnmarshalDriftPartial(
			dBlobs[0],
			topoVer,
			k,
			expectedMeta.GetDim(),
			expectedMeta.GetDataType(),
			expectedMeta.GetMetricType(),
		)
		if err != nil {
			return nil, err
		}
		if err := drift.MergePartial(partial); err != nil {
			return nil, err
		}
	}

	// 3. Finalize centroids, counts, and degraded bucket flags.
	minSurvive := t.plan.GetMinSurviveRatio()
	if minSurvive <= 0 {
		minSurvive = paramtable.Get().DataCoordCfg.GlobalIndexMaintenanceMinSurviveRatio.GetAsFloat()
	}
	fin, err := drift.Finalize(ctx, baseCounts, minSurvive)
	if err != nil {
		return nil, err
	}

	groupIDs := expectedMeta.GetClusterGroupIds()
	degradedGroups := make(map[int64]bool)
	for i, degraded := range fin.DegradedFlags {
		if degraded && i < len(groupIDs) && groupIDs[i] > 0 {
			degradedGroups[groupIDs[i]] = true
		}
	}

	countsChanged := !slices.Equal(fin.NextCounts, baseCounts)
	var published *clusteringpb.ClusterSnapshotRef

	if fin.CentroidsMoved {
		stepDrift, err := analyzecgowrapper.ComputeGroupCentroidDrift(
			prevKeys,
			fin.Centroids,
			expectedMeta.GetDataType(),
			expectedMeta.GetDim(),
			groupIDs,
		)
		if err != nil {
			return nil, err
		}
		cumDrift, scoreVers := analyzecgowrapper.AdvanceGroupScoreVersionsWithDegraded(
			expectedMeta,
			candidate.GetVersion(),
			stepDrift,
			groupIDs,
			t.plan.GetScoreDriftTolerance(),
			degradedGroups,
		)
		md := proto.Clone(expectedMeta).(*clusteringpb.ClusterStatsSnapshot)
		md.Version = candidate.GetVersion()
		md.CentroidsVersion = candidate.GetVersion()
		md.TopologyVersion = topoVer
		md.GroupCumulativeDrift = cumDrift
		md.GroupScoreVersions = scoreVers
		if err := writeClusterSnapshotCandidate(
			ctx,
			t.binlogIO,
			root,
			t.plan.GetPlanID(),
			t.plan.GetClusterAttempt(),
			candidate,
			expectedMeta,
			md,
			fin.Centroids,
			fin.NextCounts,
		); err != nil {
			return nil, err
		}
		published = proto.Clone(candidate).(*clusteringpb.ClusterSnapshotRef)
		published.TopologyVersion = topoVer
	} else if countsChanged || len(degradedGroups) > 0 {
		var cumDrift map[int64]float64
		var scoreVers map[int64]int64
		if len(degradedGroups) > 0 {
			cumDrift, scoreVers = analyzecgowrapper.AdvanceGroupScoreVersionsWithDegraded(
				expectedMeta,
				candidate.GetVersion(),
				nil,
				groupIDs,
				t.plan.GetScoreDriftTolerance(),
				degradedGroups,
			)
		}
		if err := writeClusterPartialCountCandidate(
			ctx,
			t.binlogIO,
			root,
			t.plan.GetPlanID(),
			t.plan.GetClusterAttempt(),
			candidate,
			expectedMeta,
			fin.NextCounts,
			cumDrift,
			scoreVers,
		); err != nil {
			return nil, err
		}
		published = proto.Clone(candidate).(*clusteringpb.ClusterSnapshotRef)
		published.TopologyVersion = topoVer
	} else {
		published = proto.Clone(expected).(*clusteringpb.ClusterSnapshotRef)
		published.TopologyVersion = topoVer
	}

	mlog.Info(ctx, "cluster maintenance compaction finished",
		mlog.Int64("planID", t.GetPlanID()),
		mlog.Int("deltas", len(deltas)),
		mlog.Bool("centroidsMoved", fin.CentroidsMoved),
		mlog.Bool("countsChanged", countsChanged),
		mlog.Int("degradedGroups", len(degradedGroups)),
		mlog.Duration("elapse", t.tr.ElapseSpan()),
	)

	return &datapb.CompactionPlanResult{
		State:                    datapb.CompactionTaskState_completed,
		PlanID:                   t.GetPlanID(),
		Type:                     t.plan.GetType(),
		Channel:                  t.plan.GetChannel(),
		PublishedClusterSnapshot: published,
		ClusterSnapshotDecided:   true,
	}, nil
}
