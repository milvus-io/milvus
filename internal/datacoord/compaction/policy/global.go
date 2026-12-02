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
	"math"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/clusterplan"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const clusterCountCalibrationDivergenceRatio = 0.25

type GlobalClusterPlan struct {
	Mode             clusteringpb.AnalyzeMode
	ExpectedSnapshot *clusteringpb.ClusterSnapshotRef
	NumClusters      int64
	MetricType       string
}

type NPATracker interface {
	SegmentNPA(ctx context.Context, seg *meta.SegmentInfo, ref *clusteringpb.ClusterSnapshotRef, md *clusteringpb.ClusterStatsSnapshot, sampleRatio float64) (float64, bool)
}

func (p *ClusteringCompactionPolicy) SetGlobalIndexCatalogs(indexes *index.IndexMeta, npa NPATracker) {
	p.indexMeta = indexes
	p.npa = npa
}

// Vector clustering uses the scope snapshot for every round after initial training.
func (p *ClusteringCompactionPolicy) selectGlobalInputs(ctx context.Context, collection *meta.CollectionInfo, field *schemapb.FieldSchema, scope *clusteringpb.ClusterScope, available []*meta.SegmentInfo, manual bool) ([]*meta.SegmentInfo, *GlobalClusterPlan, bool, error) {
	switch field.GetDataType() {
	case schemapb.DataType_FloatVector, schemapb.DataType_BFloat16Vector, schemapb.DataType_Float16Vector:
	default:
		if typeutil.IsVectorType(field.GetDataType()) {
			return nil, nil, true, nil
		}
		return available, nil, false, nil
	}
	cfg := &Params.DataCoordCfg
	if field.GetNullable() || collection.Schema.GetEnableNamespace() || p.Meta.DataViewManager == nil || !cfg.ClusteringCompactionEnable.GetAsBool() {
		return nil, nil, true, nil
	}
	lease, err := p.Meta.DataViewManager.Latest(ctx, collection.ID)
	if err != nil {
		return nil, nil, true, err
	}
	if lease == nil {
		return nil, nil, true, nil
	}
	defer lease.Deref()
	part := dataview.ClusterPartition(lease.DataView(), scope)
	var ref *clusteringpb.ClusterSnapshotRef
	for _, r := range part.GetClusterStats() {
		if proto.Equal(r.GetScope(), scope) {
			ref = r
			break
		}
	}
	if p.CompactionTaskMeta != nil && p.CompactionTaskMeta.HasClusterProducer(scope.PartitionId, scope.Channel) {
		return nil, nil, true, nil
	}
	for _, owner := range p.Meta.ActiveClusterCompactionOwners() {
		if owner.PartitionID == scope.PartitionId && owner.Channel == scope.Channel {
			return nil, nil, true, nil
		}
	}
	if part == nil {
		return nil, nil, true, nil
	}
	byID := make(map[int64]*meta.SegmentInfo, len(available))
	for _, s := range available {
		byID[s.GetID()] = s
	}
	var l1 []clusterplan.Segment
	var selected []*meta.SegmentInfo
	var rows, totalBytes int64
	for _, id := range part.GetSegmentIds() {
		s := byID[id]
		if s == nil || s.GetLevel() != datapb.SegmentLevel_L1 || s.GetNumOfRows() <= 0 {
			continue
		}
		if s.GetNumOfRows() > math.MaxInt64-rows {
			return nil, nil, true, merr.WrapErrDataIntegrityMsg("global cluster row count overflow")
		}
		b, e := shuffleInputBytes(s)
		if e != nil {
			return nil, nil, true, e
		}
		l1 = append(l1, clusterplan.Segment{ID: id, Rows: s.GetNumOfRows(), Bytes: b})
		rows += s.GetNumOfRows()
		if b <= math.MaxInt64-totalBytes {
			totalBytes += b
		} else {
			totalBytes = math.MaxInt64
		}
		selected = append(selected, s)
	}
	c := &GlobalClusterPlan{ExpectedSnapshot: ref}
	if ref == nil {
		if len(selected) == 0 || p.indexMeta == nil || (!manual && totalBytes < cfg.ClusteringCompactionNewDataSizeThreshold.GetAsSize()) {
			return nil, nil, true, nil
		}
		for _, idx := range p.indexMeta.GetIndexesForCollection(collection.ID, "") {
			if idx.FieldID != scope.FieldId || idx.IsDeleted {
				continue
			}
			for _, kv := range idx.IndexParams {
				if kv.GetKey() == "metric_type" {
					metric := strings.ToUpper(kv.GetValue())
					if c.MetricType != "" && c.MetricType != metric {
						return nil, nil, true, merr.WrapErrDataIntegrityMsg("conflicting vector metrics")
					}
					c.MetricType = metric
				}
			}
		}
		if c.MetricType == "" {
			return nil, nil, true, nil
		}
		// Bound initial TrainAndAssign inputs so estimated output segments fit within SegmentChangeGroupMaxMembers.
		maxMembers := cfg.SegmentChangeGroupMaxMembers.GetAsInt64()
		expectedBytes := GetExpectedSegmentSize(p.indexMeta, collection.ID, collection.Schema)
		prefer := cfg.ClusteringCompactionPreferSegmentSizeRatio.GetAsFloat()
		preferSegBytes := max(int64(1), int64(float64(expectedBytes)*min(1.0, prefer)))
		if maxMembers > 0 && int64(math.Ceil(float64(totalBytes)/float64(preferSegBytes))) > maxMembers {
			var capped []*meta.SegmentInfo
			var cappedRows, cappedBytes int64
			for i, s := range selected {
				segBytes := l1[i].Bytes
				nextBytes := cappedBytes + segBytes
				if segBytes > math.MaxInt64-cappedBytes {
					nextBytes = math.MaxInt64
				}
				if len(capped) > 0 && int64(math.Ceil(float64(nextBytes)/float64(preferSegBytes))) > maxMembers {
					break
				}
				capped = append(capped, s)
				cappedRows += s.GetNumOfRows()
				cappedBytes = nextBytes
			}
			if !manual && cappedBytes < cfg.ClusteringCompactionNewDataSizeThreshold.GetAsSize() {
				return nil, nil, true, nil
			}
			selected = capped
			rows = cappedRows
		}
		c.NumClusters, err = clusterplan.ProportionalRows(rows, cfg.GlobalIndexClusterRatio.GetAsFloat())
		if err != nil {
			return nil, nil, true, err
		}
		if c.NumClusters > math.MaxInt32/2 {
			return nil, nil, true, merr.WrapErrParameterInvalidMsg("cluster count exceeds stable ID allocation limit")
		}
		c.Mode = clusteringpb.AnalyzeMode_TrainAndAssign
		return selected, c, true, nil
	}
	snapshot, err := p.loadCachedSnapshot(ctx, ref)
	if err != nil {
		return nil, nil, true, err
	}
	metadata := snapshot.Metadata()
	c.Mode = clusteringpb.AnalyzeMode_AssignOnly
	c.NumClusters = int64(len(metadata.GetClusterIds()))
	c.MetricType = metadata.GetMetricType()

	l2ByGroup := make(map[int64][]*meta.SegmentInfo)
	for _, id := range part.GetSegmentIds() {
		seg := byID[id]
		if seg == nil {
			seg = p.Meta.GetSegment(ctx, id)
		}
		if seg == nil || seg.GetLevel() != datapb.SegmentLevel_L2 || seg.GetNumOfRows() <= 0 ||
			seg.GetClusterFieldId() != scope.FieldId || seg.GetClusterGroupId() <= 0 {
			continue
		}
		l2ByGroup[seg.GetClusterGroupId()] = append(l2ByGroup[seg.GetClusterGroupId()], seg)
	}

	var groups []clusterplan.Group
	if p.npa != nil && len(l2ByGroup) > 0 {
		sampleRatio := cfg.NPASegmentSampleRatio.GetAsFloat()
		groupIDs := make([]int64, 0, len(l2ByGroup))
		for gid := range l2ByGroup {
			groupIDs = append(groupIDs, gid)
		}
		slices.Sort(groupIDs)
		collectGroups := func() ([]clusterplan.Group, bool, error) {
			var collected []clusterplan.Group
			var pending bool
			for _, gid := range groupIDs {
				members := l2ByGroup[gid]
				var weightedSum float64
				var groupRows int64
				ready := true
				segs := make([]clusterplan.Segment, 0, len(members))
				for _, seg := range members {
					score, ok := p.npa.SegmentNPA(ctx, seg, ref, metadata, sampleRatio)
					if !ok {
						ready = false
						pending = true
						continue
					}
					b, e := shuffleInputBytes(seg)
					if e != nil {
						return nil, false, e
					}
					weightedSum += score * float64(seg.GetNumOfRows())
					groupRows += seg.GetNumOfRows()
					segs = append(segs, clusterplan.Segment{
						ID:    seg.GetID(),
						Rows:  seg.GetNumOfRows(),
						Bytes: b,
						Busy:  byID[seg.GetID()] == nil,
					})
				}
				if !ready || groupRows <= 0 {
					continue
				}
				collected = append(collected, clusterplan.Group{
					ID:       gid,
					NPA:      min(1.0, max(0.0, weightedSum/float64(groupRows))),
					Segments: segs,
				})
			}
			return collected, pending, nil
		}
		var pending bool
		groups, pending, err = collectGroups()
		if err != nil {
			return nil, nil, true, err
		}
		if manual && pending {
			segIDs := make(map[int64]struct{})
			for _, members := range l2ByGroup {
				for _, seg := range members {
					segIDs[seg.GetID()] = struct{}{}
				}
			}
			if scopedWaiter, ok := p.npa.(interface {
				WaitPendingForSegments(context.Context, map[int64]struct{}, time.Duration)
			}); ok {
				scopedWaiter.WaitPendingForSegments(ctx, segIDs, 15*time.Second)
			} else if waiter, ok := p.npa.(interface {
				WaitPending(context.Context, time.Duration)
			}); ok {
				waiter.WaitPending(ctx, 15*time.Second)
			}
			groups, _, err = collectGroups()
			if err != nil {
				return nil, nil, true, err
			}
		}
	}

	if p.indexMeta == nil {
		return nil, nil, true, merr.WrapErrServiceNotReadyMsg("Shuffle requires index metadata to size output segments")
	}
	stableGroups := map[int64]struct{}{}
	for _, id := range metadata.GetClusterGroupIds() {
		stableGroups[id] = struct{}{}
	}
	maxOutputs := cfg.SegmentChangeGroupMaxMembers.GetAsInt()
	expectedBytes := GetExpectedSegmentSize(p.indexMeta, collection.ID, collection.Schema)
	prefer := cfg.ClusteringCompactionPreferSegmentSizeRatio.GetAsFloat()
	maxRows := GetSegmentMaxRows()
	if maxRows > 0 {
		maxRows = max(1, int64(float64(maxRows)*min(1, prefer)))
	}
	budget, err := shuffleRowBudget(lease, part.GetSegmentIds(), collection.Schema, expectedBytes, GetSegmentMaxRows(), prefer, cfg.GlobalIndexShuffleBudgetRatio.GetAsFloat())
	if err != nil || budget == 0 {
		return nil, nil, true, err
	}
	output := clusterplan.OutputLimit{Groups: int64(len(stableGroups)), MaxSegments: int64(maxOutputs), RowsPerSegment: maxRows, BytesPerSegment: int64(float64(expectedBytes) * min(1, prefer))}
	plan, err := clusterplan.SelectShuffleWithOutputLimit(l1, groups, budget, cfg.GlobalIndexNPAThreshold.GetAsFloat(), maxOutputs, output)
	if err != nil {
		return nil, nil, true, err
	}
	if plan.RequiredOutputs > 0 {
		mlog.RatedWarn(ctx, 60, "whole Shuffle input exceeds logical output capacity", mlog.Int64("minimumOutputs", plan.RequiredOutputs), mlog.Int("maxOutputs", maxOutputs))
	}
	if plan.RequiredBudget > 0 {
		mlog.RatedWarn(ctx, 60, "global shuffle input exceeds its hard row budget", mlog.Int64("minimumRows", plan.RequiredBudget), mlog.Int64("budget", budget))
	}
	selected = nil
	for _, id := range plan.Segments {
		selected = append(selected, byID[id])
	}
	if len(selected) == 0 && !manual {
		calibCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := p.maybeCalibrateClusterCounts(calibCtx, scope, ref, snapshot, l2ByGroup, byID)
		cancel()
		if err != nil {
			mlog.RatedWarn(ctx, 60, "lazy cluster count file calibration skipped", mlog.Err(err))
		}
	}
	return selected, c, true, nil
}

func (p *ClusteringCompactionPolicy) loadCachedSnapshot(ctx context.Context, ref *clusteringpb.ClusterSnapshotRef) (*clusterutil.Snapshot, error) {
	p.cacheMu.Lock()
	if p.cachedSnapshotPath == ref.GetPath() && p.cachedSnapshot != nil {
		s := p.cachedSnapshot
		p.cacheMu.Unlock()
		return s, nil
	}
	p.cacheMu.Unlock()

	data, err := p.Meta.ChunkManager.Read(ctx, ref.GetPath())
	if err != nil {
		return nil, err
	}
	snapshot, err := clusterutil.UnmarshalSnapshot(data)
	if err != nil {
		return nil, err
	}
	if err := clusterutil.ValidateSnapshotBinding(snapshot.Metadata(), ref); err != nil {
		return nil, err
	}
	p.cacheMu.Lock()
	p.cachedSnapshotPath = ref.GetPath()
	p.cachedSnapshot = snapshot
	p.cacheMu.Unlock()
	return snapshot, nil
}

func (p *ClusteringCompactionPolicy) loadCachedClusterCounts(ctx context.Context, path string, expectedK int) ([]int64, error) {
	p.cacheMu.Lock()
	if p.cachedCountPath == path && len(p.cachedCounts) == expectedK {
		out := slices.Clone(p.cachedCounts)
		p.cacheMu.Unlock()
		return out, nil
	}
	p.cacheMu.Unlock()

	raw, err := p.Meta.ChunkManager.Read(ctx, path)
	if err != nil {
		return nil, err
	}
	counts, err := clusterutil.UnmarshalClusterCounts(raw, expectedK)
	if err != nil {
		return nil, err
	}
	p.cacheMu.Lock()
	p.cachedCountPath = path
	p.cachedCounts = slices.Clone(counts)
	p.cacheMu.Unlock()
	return counts, nil
}

// maybeCalibrateClusterCounts lazily refreshes cluster_count_file via a
// zero-segment partial manifest update when ordinary Mix/Drop/TTL has caused
// any group's recorded row sum to diverge from live L2 RowStats beyond 25%.
func (p *ClusteringCompactionPolicy) maybeCalibrateClusterCounts(
	ctx context.Context,
	scope *clusteringpb.ClusterScope,
	ref *clusteringpb.ClusterSnapshotRef,
	snapshot *clusterutil.Snapshot,
	l2ByGroup map[int64][]*meta.SegmentInfo,
	available map[int64]*meta.SegmentInfo,
) error {
	md := snapshot.Metadata()
	if md.GetClusterCountFile() == "" || p.allocator == nil || p.Meta.ChunkManager == nil {
		return nil
	}
	counts, err := p.loadCachedClusterCounts(ctx, md.GetClusterCountFile(), len(md.GetClusterIds()))
	if err != nil {
		return err
	}
	recordedByGroup := make(map[int64]int64)
	for offset, gid := range md.GetClusterGroupIds() {
		recordedByGroup[gid] += counts[offset]
	}
	driftedGroups := make(map[int64]bool)
	for gid, recorded := range recordedByGroup {
		var live int64
		busy := false
		for _, seg := range l2ByGroup[gid] {
			if available[seg.GetID()] == nil {
				busy = true
				break
			}
			live += seg.GetNumOfRows()
		}
		if busy {
			continue
		}
		diff := recorded - live
		if diff < 0 {
			diff = -diff
		}
		if (live == 0 && recorded > 0) || (live > 0 && float64(diff) > float64(live)*clusterCountCalibrationDivergenceRatio) {
			driftedGroups[gid] = true
		}
	}
	if len(driftedGroups) == 0 {
		return nil
	}

	nextCounts := slices.Clone(counts)
	for offset, gid := range md.GetClusterGroupIds() {
		if driftedGroups[gid] {
			nextCounts[offset] = 0
		}
	}
	storageCfg := meta.CreateStorageConfig()
	root := p.Meta.ChunkManager.RootPath()
	for gid := range driftedGroups {
		for _, seg := range l2ByGroup[gid] {
			paths, rows, err := packed.NewStatsResolver(seg.GetManifestPath(), storageCfg).
				WithClusterStatsLogs(seg.GetClusterStatsLogs()).
				ClusterRowStats(scope.GetFieldId(), root, seg.GetCollectionID(), seg.GetPartitionID(), seg.GetID())
			if err != nil {
				return err
			}
			if err := clusterutil.ValidateRowStatsChunks(paths, rows, seg.GetNumOfRows()); err != nil {
				return err
			}
			if seg.GetManifestPath() == "" && !metautil.MatchesClusterRowStatsPaths(root, "", seg.GetCollectionID(), seg.GetPartitionID(), seg.GetID(), scope.GetFieldId(), paths) {
				return merr.WrapErrDataIntegrityMsg("segment %d has foreign row stats path during count calibration", seg.GetID())
			}
			for i, pth := range paths {
				raw, err := p.Meta.ChunkManager.Read(ctx, pth)
				if err != nil {
					return err
				}
				chunk, err := clusterutil.UnmarshalRowStats(raw, rows[i])
				if err != nil {
					return err
				}
				for _, cid := range chunk.ClusterIDs {
					offset, ok := snapshot.Offset(cid)
					if !ok || md.GetClusterGroupIds()[offset] != gid {
						return merr.WrapErrDataIntegrityMsg("foreign cluster bucket %d during count calibration", cid)
					}
					nextCounts[offset]++
				}
			}
		}
	}

	planID, err := p.allocator.AllocID(ctx)
	if err != nil {
		return err
	}
	prefix := metautil.ClusterAttemptPrefix(root, planID, 1)
	countPath := prefix + "cluster_counts"
	encodedCounts, err := clusterutil.MarshalClusterCounts(nextCounts)
	if err != nil {
		return err
	}
	if err := p.Meta.ChunkManager.Write(ctx, countPath, encodedCounts); err != nil {
		return err
	}
	nextVersion := max(planID, ref.GetVersion()+1)
	nextRef := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: nextVersion,
		Path:    metautil.BuildClusterStatsSnapshotPath(root, scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), nextVersion),
	}
	nextMeta := proto.Clone(md).(*clusteringpb.ClusterStatsSnapshot)
	nextMeta.Version = nextVersion
	nextMeta.CentroidsVersion = clusterutil.EffectiveCentroidsVersion(md)
	nextMeta.ClusterCountFile = countPath
	nextSnap, err := clusterutil.NewSnapshot(nextMeta)
	if err != nil {
		return err
	}
	rawSnap, err := nextSnap.MarshalBinary()
	if err != nil {
		return err
	}
	if err := p.Meta.ChunkManager.Write(ctx, nextRef.Path, rawSnap); err != nil {
		return err
	}

	g := &model.SegmentChangeGroup{
		GroupID:      planID,
		SourceJobID:  planID,
		Source:       model.SegmentChangeSourceClustering,
		CollectionID: scope.GetCollectionId(),
		PartitionID:  scope.GetPartitionId(),
		VChannel:     scope.GetChannel(),
		Cluster: &model.ClusterChangeState{
			Attempt:           1,
			ExpectedSnapshot:  ref,
			CandidateSnapshot: nextRef,
			PublishedSnapshot: nextRef,
			Finalized:         true,
		},
	}
	g.Cluster.InputDigest, err = p.Meta.FreezeClusterInputs(ctx, g)
	if err != nil {
		return err
	}
	staged, _, err := p.Meta.StageAdmittedChange(ctx, g, true)
	if err != nil {
		return err
	}
	ready := staged.Clone()
	ready.State = model.SegmentChangeStateReady
	ready.ReadyTS = time.Now().Unix()
	if err := p.Meta.UpdateSegmentChangeGroup(ctx, ready); err != nil {
		return err
	}
	return p.Meta.PublishGroup(ctx, ready, p.allocator)
}

func shuffleRowBudget(lease dataview.DataViewRef, segmentIDs []int64, schema *schemapb.CollectionSchema, expectedBytes, maxRows int64, prefer, ratio float64) (int64, error) {
	var visibleRows, measuredRows int64
	var measuredBytes float64
	for _, id := range segmentIDs {
		stats, ok := lease.Stats(id)
		if !ok {
			return 0, merr.WrapErrServiceNotReadyMsg("missing published row count for segment %d", id)
		}
		if stats.RowNum < 0 || stats.RowNum > math.MaxInt64-visibleRows {
			return 0, merr.WrapErrDataIntegrityMsg("invalid scope row count at segment %d", id)
		}
		visibleRows += stats.RowNum
		if stats.Size > 0 && stats.RowNum > 0 {
			measuredRows += stats.RowNum
			measuredBytes += float64(stats.Size)
		}
	}
	// Use the complete pinned membership, including segments busy in another task.
	if visibleRows == 0 {
		return 0, nil
	}
	if measuredRows == 0 {
		// Recovered views can contain row counts without a byte footprint.
		width, err := typeutil.EstimateSizePerRecord(schema)
		if err != nil {
			return 0, err
		}
		measuredRows, measuredBytes = 1, float64(width)
	}
	segmentRows, err := estimateRowsFromFootprint(measuredRows, measuredBytes, expectedBytes)
	if err != nil {
		return 0, err
	}
	if maxRows > 0 {
		segmentRows = min(segmentRows, maxRows)
	}
	preferRows := max(1, int64(float64(segmentRows)*prefer))
	budget, err := clusterplan.ProportionalRows(visibleRows, ratio)
	if err != nil {
		return 0, err
	}
	return max(preferRows, budget), nil
}
