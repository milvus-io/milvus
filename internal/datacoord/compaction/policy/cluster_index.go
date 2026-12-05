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
	"cmp"
	"container/list"
	"context"
	"math"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	clusterPolicyCacheCapacity = 128
	maxClusterCount            = int64(1_000_000)
)

// ClusterIndexPlan describes a ClusterCompaction (manual R0 / FullRetrain) or
// single-stage ClusterShuffleCompaction plan for Vector or Scalar clustering keys.
type ClusterIndexPlan struct {
	IsShuffle        bool
	IsScalar         bool
	Mode             clusteringpb.AnalyzeMode
	ExpectedSnapshot *clusteringpb.ClusterSnapshotRef
	NumClusters      int64
	MetricType       string
	RepairGroupIDs   []int64
}

func (p *ClusteringCompactionPolicy) SetClusterIndexCatalogs(indexes *index.IndexMeta) {
	p.indexMeta = indexes
}

// selectClusterIndexInputs plans ClusterCompaction (manual R0 / FullRetrain) or
// single-stage ClusterShuffleCompaction (auto/manual incremental L1 + degraded L2 repair)
// for both Vector and Scalar clustering keys.
func (p *ClusteringCompactionPolicy) selectClusterIndexInputs(
	ctx context.Context,
	collection *meta.CollectionInfo,
	field *schemapb.FieldSchema,
	scope *clusteringpb.ClusterScope,
	available []*meta.SegmentInfo,
	manual bool,
) ([][]*meta.SegmentInfo, []*ClusterIndexPlan, bool, error) {
	isVector := clusterutil.IsVectorClusterDataType(field.GetDataType())
	isScalar := clusterutil.IsScalarClusterDataType(field.GetDataType())
	if !isVector && !isScalar {
		if typeutil.IsVectorType(field.GetDataType()) {
			return nil, nil, true, nil
		}
		return [][]*meta.SegmentInfo{available}, nil, false, nil
	}

	cfg := &Params.DataCoordCfg
	if collection.Schema.GetEnableNamespace() || p.Meta.DataViewManager == nil || !cfg.ClusteringCompactionEnable.GetAsBool() {
		if isVector {
			return nil, nil, true, nil
		}
		return [][]*meta.SegmentInfo{available}, nil, false, nil
	}
	if isVector && field.GetNullable() {
		return nil, nil, true, nil
	}
	if isScalar && !cfg.SegmentChangeEnabled.GetAsBool() {
		return [][]*meta.SegmentInfo{available}, nil, false, nil
	}

	lease, err := p.Meta.DataViewManager.Latest(ctx, collection.ID)
	if err != nil || lease == nil {
		return nil, nil, true, err
	}
	defer lease.Deref()

	part := dataview.ClusterPartition(lease.DataView(), scope)
	if part == nil {
		return nil, nil, true, nil
	}
	// Exclusive TopologyReplace (R0 / FullRetrain) blocks new shuffles on this partition+channel.
	if p.hasExclusiveClusterOwner(scope) {
		return nil, nil, true, nil
	}

	var ref *clusteringpb.ClusterSnapshotRef
	for _, r := range part.GetClusterStats() {
		if proto.Equal(r.GetScope(), scope) {
			ref = r
			break
		}
	}

	byID := make(map[int64]*meta.SegmentInfo, len(available))
	for _, s := range available {
		byID[s.GetID()] = s
	}

	var activeMetric string
	var hasActiveIndex, indexSupported bool
	if isVector {
		activeMetric, hasActiveIndex, indexSupported, err = resolveScopeVectorIndex(p.indexMeta, collection.ID, scope.FieldId)
		if err != nil {
			return nil, nil, true, err
		}
	}

	// Case 1: Initial R0 creation (strictly manual only).
	if ref == nil {
		if !manual || (isVector && (!hasActiveIndex || !indexSupported)) {
			return nil, nil, true, nil
		}
		batches, plans, planErr := p.planInitialR0(collection, part, byID, isVector, isScalar, activeMetric)
		return batches, plans, true, planErr
	}

	if isVector && hasActiveIndex && !indexSupported {
		return nil, nil, true, nil
	}

	snapshot, err := p.loadCachedSnapshot(ctx, ref)
	if err != nil {
		return nil, nil, true, err
	}
	metadata := snapshot.Metadata()

	// Case 2: Vector metric change FullRetrain (strictly manual only).
	if isVector && hasActiveIndex && activeMetric != "" && activeMetric != strings.ToUpper(metadata.GetVector().GetMetricType()) {
		if !manual {
			return nil, nil, true, nil
		}
		batches, plans, planErr := p.planVectorMetricRetrain(ctx, collection, scope, part, byID, ref, activeMetric)
		return batches, plans, true, planErr
	}

	// Case 3: Steady-state single-stage ClusterShuffleCompaction (Vector & Scalar).
	batches, plans, planErr := p.planClusterShuffle(ctx, collection, scope, lease, part, byID, ref, metadata, isVector, isScalar, manual)
	return batches, plans, true, planErr
}

func (p *ClusteringCompactionPolicy) hasExclusiveClusterOwner(scope *clusteringpb.ClusterScope) bool {
	if p.CompactionTaskMeta != nil && p.CompactionTaskMeta.HasClusterProducer(scope.PartitionId, scope.Channel) {
		return true
	}
	for _, owner := range p.Meta.ActiveClusterCompactionOwners() {
		if owner.PartitionID == scope.PartitionId && owner.Channel == scope.Channel {
			return true
		}
	}
	return false
}

func (p *ClusteringCompactionPolicy) activeShuffleCount(scope *clusteringpb.ClusterScope) int {
	n := p.Meta.ActiveClusterShuffleCount(scope)
	if p.CompactionTaskMeta != nil {
		n = max(n, p.CompactionTaskMeta.ActiveClusterShuffleCount(scope.CollectionId, scope.PartitionId, scope.Channel, scope.FieldId))
	}
	return n
}

func (p *ClusteringCompactionPolicy) planInitialR0(
	collection *meta.CollectionInfo,
	part *viewpb.DataViewOfPartition,
	byID map[int64]*meta.SegmentInfo,
	isVector, isScalar bool,
	activeMetric string,
) ([][]*meta.SegmentInfo, []*ClusterIndexPlan, error) {
	cfg := &Params.DataCoordCfg
	maxMembers := cfg.SegmentChangeGroupMaxMembers.GetAsInt64()
	expectedBytes := GetExpectedSegmentSize(p.indexMeta, collection.ID, collection.Schema)
	prefer := cfg.ClusteringCompactionPreferSegmentSizeRatio.GetAsFloat()
	preferSegBytes := max(int64(1), int64(float64(expectedBytes)*min(1.0, prefer)))

	var selected []*meta.SegmentInfo
	var rows, totalBytes int64
	for _, id := range part.GetSegmentIds() {
		s := byID[id]
		if s == nil || clusterutil.MixLevel(s.GetLevel()) != datapb.SegmentLevel_L1 || s.GetNumOfRows() <= 0 {
			continue
		}
		segBytes, err := shuffleInputBytes(s)
		if err != nil {
			return nil, nil, err
		}
		nextBytes := addCappedInt64(totalBytes, segBytes)
		if maxMembers > 0 && len(selected) > 0 && int64(math.Ceil(float64(nextBytes)/float64(preferSegBytes))) > maxMembers {
			break
		}
		if s.GetNumOfRows() > math.MaxInt64-rows {
			return nil, nil, merr.WrapErrDataIntegrityMsg("cluster index row count overflow")
		}
		selected = append(selected, s)
		rows += s.GetNumOfRows()
		totalBytes = nextBytes
	}
	if len(selected) == 0 {
		return nil, nil, nil
	}
	plan := &ClusterIndexPlan{IsShuffle: false, IsScalar: isScalar}
	if isVector {
		numClusters, err := proportionalRows(rows, cfg.ClusterIndexClusterRatio.GetAsFloat())
		if err != nil {
			return nil, nil, err
		}
		plan.Mode = clusteringpb.AnalyzeMode_TrainAndAssign
		plan.MetricType = activeMetric
		plan.NumClusters = min(numClusters, maxClusterCount)
	}
	return [][]*meta.SegmentInfo{selected}, []*ClusterIndexPlan{plan}, nil
}

func (p *ClusteringCompactionPolicy) planVectorMetricRetrain(
	ctx context.Context,
	collection *meta.CollectionInfo,
	scope *clusteringpb.ClusterScope,
	part *viewpb.DataViewOfPartition,
	byID map[int64]*meta.SegmentInfo,
	ref *clusteringpb.ClusterSnapshotRef,
	activeMetric string,
) ([][]*meta.SegmentInfo, []*ClusterIndexPlan, error) {
	if p.activeShuffleCount(scope) > 0 {
		return nil, nil, nil
	}
	var segs []*meta.SegmentInfo
	var rows, totalBytes int64
	for _, id := range part.GetSegmentIds() {
		seg := byID[id]
		if seg == nil {
			if full := p.Meta.GetSegment(ctx, id); full != nil && full.GetNumOfRows() > 0 {
				return nil, nil, nil
			}
			continue
		}
		if seg.GetNumOfRows() <= 0 {
			continue
		}
		if seg.GetLevel() == datapb.SegmentLevel_L2 && (seg.GetClusterFieldId() != scope.FieldId || seg.GetClusterGroupId() <= 0) {
			return nil, nil, nil
		}
		b, err := shuffleInputBytes(seg)
		if err != nil {
			return nil, nil, err
		}
		if seg.GetNumOfRows() > math.MaxInt64-rows {
			return nil, nil, merr.WrapErrDataIntegrityMsg("cluster index full-retrain row count overflow")
		}
		rows += seg.GetNumOfRows()
		totalBytes = addCappedInt64(totalBytes, b)
		segs = append(segs, seg)
	}
	if len(segs) == 0 {
		return nil, nil, nil
	}
	cfg := &Params.DataCoordCfg
	maxMembers := cfg.SegmentChangeGroupMaxMembers.GetAsInt64()
	expectedBytes := GetExpectedSegmentSize(p.indexMeta, collection.ID, collection.Schema)
	prefer := cfg.ClusteringCompactionPreferSegmentSizeRatio.GetAsFloat()
	preferSegBytes := max(int64(1), int64(float64(expectedBytes)*min(1.0, prefer)))
	if maxMembers > 0 && (int64(len(segs)) > maxMembers || int64(math.Ceil(float64(totalBytes)/float64(preferSegBytes))) > maxMembers) {
		mlog.RatedWarn(ctx, 60, "metric-change full retrain exceeds publication member limit",
			mlog.Int("segments", len(segs)), mlog.Int64("maxMembers", maxMembers))
		return nil, nil, nil
	}
	numClusters, err := proportionalRows(rows, cfg.ClusterIndexClusterRatio.GetAsFloat())
	if err != nil {
		return nil, nil, err
	}
	plan := &ClusterIndexPlan{
		IsShuffle:        false,
		IsScalar:         false,
		Mode:             clusteringpb.AnalyzeMode_TrainAndAssign,
		ExpectedSnapshot: ref,
		MetricType:       activeMetric,
		NumClusters:      min(numClusters, maxClusterCount),
	}
	return [][]*meta.SegmentInfo{segs}, []*ClusterIndexPlan{plan}, nil
}

func (p *ClusteringCompactionPolicy) planClusterShuffle(
	ctx context.Context,
	collection *meta.CollectionInfo,
	scope *clusteringpb.ClusterScope,
	lease dataview.DataViewRef,
	part *viewpb.DataViewOfPartition,
	byID map[int64]*meta.SegmentInfo,
	ref *clusteringpb.ClusterSnapshotRef,
	metadata *clusteringpb.ClusterStatsSnapshot,
	isVector, isScalar, manual bool,
) ([][]*meta.SegmentInfo, []*ClusterIndexPlan, error) {
	cfg := &Params.DataCoordCfg
	remainingSlots := max(1, cfg.ClusterIndexMaxConcurrentShufflesPerScope.GetAsInt()) - p.activeShuffleCount(scope)
	if remainingSlots <= 0 {
		return nil, nil, nil
	}

	var l1 []shuffleSegment
	var l1Rows, l2Rows int64
	l2ByGroup := make(map[int64][]*meta.SegmentInfo)
	for _, id := range part.GetSegmentIds() {
		seg := byID[id]
		if seg != nil && clusterutil.MixLevel(seg.GetLevel()) == datapb.SegmentLevel_L1 && seg.GetNumOfRows() > 0 {
			b, err := shuffleInputBytes(seg)
			if err != nil {
				return nil, nil, err
			}
			l1 = append(l1, shuffleSegment{ID: id, Rows: seg.GetNumOfRows(), Bytes: b})
			l1Rows = addCappedInt64(l1Rows, seg.GetNumOfRows())
			continue
		}
		if seg == nil {
			seg = p.Meta.GetSegment(ctx, id)
		}
		if seg != nil && seg.GetLevel() == datapb.SegmentLevel_L2 && seg.GetNumOfRows() > 0 &&
			seg.GetClusterFieldId() == scope.FieldId && seg.GetClusterGroupId() > 0 {
			l2ByGroup[seg.GetClusterGroupId()] = append(l2ByGroup[seg.GetClusterGroupId()], seg)
			l2Rows = addCappedInt64(l2Rows, seg.GetNumOfRows())
		}
	}

	// Suppress small L1 tail shuffles until L1 / (L1 + L2) >= minShuffleL1Ratio.
	if !manual && l1Rows > 0 && l2Rows > 0 &&
		float64(l1Rows)/(float64(l1Rows)+float64(l2Rows)) < cfg.ClusterIndexMinShuffleL1Ratio.GetAsFloat() {
		l1 = nil
	}

	// Vector scopes consult persisted ClusterGroupHealth (O(1) memory lookup) for repair candidates;
	// Scalar scopes have exact range boundaries and never need score-based repair.
	scoreThreshold := cfg.ClusterIndexScoreThreshold.GetAsFloat()
	groups, err := p.collectVectorRepairGroups(scope, metadata, l2ByGroup, byID, isVector)
	if err != nil {
		return nil, nil, err
	}
	if len(l1) == 0 && len(groups) == 0 {
		return nil, nil, nil
	}
	if p.indexMeta == nil {
		return nil, nil, merr.WrapErrServiceNotReadyMsg("ClusterShuffleCompaction requires index metadata to size output segments")
	}

	maxOutputs := cfg.SegmentChangeGroupMaxMembers.GetAsInt()
	expectedBytes := GetExpectedSegmentSize(p.indexMeta, collection.ID, collection.Schema)
	prefer := cfg.ClusteringCompactionPreferSegmentSizeRatio.GetAsFloat()
	maxRows := GetSegmentMaxRows()
	if maxRows > 0 {
		maxRows = max(1, int64(float64(maxRows)*min(1, prefer)))
	}
	budget, err := shuffleRowBudget(lease, part.GetSegmentIds(), collection.Schema, expectedBytes, GetSegmentMaxRows(), prefer, cfg.ClusterIndexShuffleBudgetRatio.GetAsFloat())
	if err != nil || budget == 0 {
		return nil, nil, err
	}
	if manual {
		for _, g := range groups {
			if g.Score >= scoreThreshold {
				continue
			}
			var gRows int64
			for _, seg := range g.Segments {
				gRows += seg.Rows
			}
			budget = max(budget, gRows)
		}
	}

	limit := shuffleOutputLimit{
		Groups:          int64(len(clusterutil.SnapshotGroupDomain(metadata))),
		MaxSegments:     int64(maxOutputs),
		RowsPerSegment:  maxRows,
		BytesPerSegment: max(int64(1), int64(float64(expectedBytes)*min(1, prefer))),
	}

	var batches [][]*meta.SegmentInfo
	var plans []*ClusterIndexPlan
	remL1, remGroups := l1, groups
	for len(batches) < remainingSlots && (len(remL1) > 0 || len(remGroups) > 0) {
		picked, err := selectShuffleBatch(remL1, remGroups, budget, scoreThreshold, maxOutputs, &limit)
		if err != nil {
			return nil, nil, err
		}
		if len(picked.Segments) == 0 {
			if len(batches) == 0 {
				if picked.RequiredOutputs > 0 {
					mlog.RatedWarn(ctx, 60, "whole ClusterShuffle input exceeds logical output capacity",
						mlog.Int64("minimumOutputs", picked.RequiredOutputs), mlog.Int("maxOutputs", maxOutputs))
				}
				if picked.RequiredBudget > 0 {
					mlog.RatedWarn(ctx, 60, "ClusterShuffle input exceeds row budget",
						mlog.Int64("minimumRows", picked.RequiredBudget), mlog.Int64("budget", budget))
				}
			}
			break
		}
		used := make(map[int64]bool, len(picked.Segments))
		batch := make([]*meta.SegmentInfo, 0, len(picked.Segments))
		repairSet := make(map[int64]struct{})
		for _, id := range picked.Segments {
			used[id] = true
			seg := byID[id]
			batch = append(batch, seg)
			if seg != nil && seg.GetLevel() == datapb.SegmentLevel_L2 && seg.GetClusterGroupId() > 0 {
				repairSet[seg.GetClusterGroupId()] = struct{}{}
			}
		}
		repairIDs := make([]int64, 0, len(repairSet))
		for gid := range repairSet {
			repairIDs = append(repairIDs, gid)
		}
		slices.Sort(repairIDs)

		cp := &ClusterIndexPlan{
			IsShuffle:        true,
			IsScalar:         isScalar,
			ExpectedSnapshot: ref,
			RepairGroupIDs:   repairIDs,
		}
		if vec := metadata.GetVector(); vec != nil {
			cp.NumClusters = int64(len(vec.GetClusterIds()))
			cp.MetricType = vec.GetMetricType()
		}
		batches = append(batches, batch)
		plans = append(plans, cp)

		remL1 = slices.DeleteFunc(remL1, func(s shuffleSegment) bool { return used[s.ID] })
		remGroups = slices.DeleteFunc(remGroups, func(g shuffleGroup) bool {
			return slices.ContainsFunc(g.Segments, func(s shuffleSegment) bool { return used[s.ID] })
		})
	}
	return batches, plans, nil
}

func (p *ClusteringCompactionPolicy) collectVectorRepairGroups(
	scope *clusteringpb.ClusterScope,
	metadata *clusteringpb.ClusterStatsSnapshot,
	l2ByGroup map[int64][]*meta.SegmentInfo,
	byID map[int64]*meta.SegmentInfo,
	isVector bool,
) ([]shuffleGroup, error) {
	if !isVector || len(l2ByGroup) == 0 {
		return nil, nil
	}
	health := p.Meta.GetClusterGroupHealth(scope)
	if health == nil || len(health.GetGroupScores()) == 0 ||
		health.GetTopologyVersion() != clusterutil.EffectiveTopologyVersion(metadata) {
		return nil, nil
	}
	activeRepair := p.Meta.ActiveClusterRepairGroups(scope)
	groupIDs := make([]int64, 0, len(l2ByGroup))
	for gid := range l2ByGroup {
		if !activeRepair[gid] {
			groupIDs = append(groupIDs, gid)
		}
	}
	slices.Sort(groupIDs)

	var groups []shuffleGroup
	for _, gid := range groupIDs {
		score, ok := health.GetGroupScores()[gid]
		if !ok {
			continue
		}
		members := l2ByGroup[gid]
		segs := make([]shuffleSegment, 0, len(members))
		hasStale := false
		for _, seg := range members {
			b, err := shuffleInputBytes(seg)
			if err != nil {
				return nil, err
			}
			if seg.GetClusterSnapshotVersion() < health.GetCentroidsVersion() {
				hasStale = true
			}
			segs = append(segs, shuffleSegment{
				ID:    seg.GetID(),
				Rows:  seg.GetNumOfRows(),
				Bytes: b,
				Busy:  byID[seg.GetID()] == nil,
			})
		}
		if hasStale && len(segs) > 0 {
			groups = append(groups, shuffleGroup{
				ID:       gid,
				Score:    min(1.0, max(0.0, score)),
				Segments: segs,
			})
		}
	}
	return groups, nil
}

// --- Shuffle batch selection & sizing helpers ---

type shuffleSegment struct {
	ID, Rows, Bytes int64
	Busy            bool
}

type shuffleGroup struct {
	ID       int64
	Score    float64
	Segments []shuffleSegment
}

type shuffleBatch struct {
	Segments, Groups                      []int64
	Rows, RequiredBudget, RequiredOutputs int64
}

type shuffleOutputLimit struct{ Groups, BytesPerSegment, RowsPerSegment, MaxSegments int64 }

func (l shuffleOutputLimit) estimate(rows, bytes int64) int64 {
	if rows <= 0 {
		return 0
	}
	n := min(rows, l.Groups)
	if l.RowsPerSegment > 0 {
		n += (rows - n) / l.RowsPerSegment
	}
	if bytes > 0 {
		n += min(rows-n, (bytes-1)/l.BytesPerSegment)
	}
	return n
}

func proportionalRows(rows int64, ratio float64) (int64, error) {
	if rows < 0 || !(ratio > 0 && ratio <= 1) {
		return 0, merr.WrapErrParameterInvalidMsg("invalid cluster ratio %g or row count %d", ratio, rows)
	}
	if ratio == 1 {
		return max(1, rows), nil
	}
	return max(1, int64(math.Ceil(float64(rows)*ratio))), nil
}

// selectShuffleBatch admits complete L1 segments by age (ID), then complete
// degraded groups by ascending clusterScore without ever splitting a group.
func selectShuffleBatch(l1 []shuffleSegment, groups []shuffleGroup, budget int64, threshold float64, maxInputs int, limit *shuffleOutputLimit) (shuffleBatch, error) {
	var plan shuffleBatch
	if budget <= 0 || maxInputs <= 0 || !(threshold >= 0 && threshold <= 1) {
		return plan, merr.WrapErrParameterInvalidMsg("invalid shuffle budget or score threshold")
	}
	if limit != nil && (limit.Groups <= 0 || limit.BytesPerSegment <= 0 || limit.RowsPerSegment < 0 || limit.MaxSegments <= 0) {
		return plan, merr.WrapErrParameterInvalidMsg("invalid Shuffle output capacity")
	}
	l1 = slices.Clone(l1)
	slices.SortFunc(l1, func(a, b shuffleSegment) int { return cmp.Compare(a.ID, b.ID) })
	groups = slices.Clone(groups)
	slices.SortFunc(groups, func(a, b shuffleGroup) int {
		if c := cmp.Compare(a.Score, b.Score); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})

	var bytes int64
	seen := make(map[int64]bool)
	admit := func(members []shuffleSegment) (bool, error) {
		var total, batchBytes int64
		var busy bool
		for _, s := range members {
			if s.ID <= 0 || s.Rows < 0 || s.Rows > math.MaxInt64-total || s.Bytes < 0 || s.Bytes > math.MaxInt64-batchBytes || seen[s.ID] {
				return false, merr.WrapErrDataIntegrityMsg("invalid shuffle segment %d", s.ID)
			}
			seen[s.ID] = true
			total += s.Rows
			batchBytes += s.Bytes
			busy = busy || s.Busy
		}
		if busy || len(members) == 0 {
			return false, nil
		}
		if total > budget && (plan.RequiredBudget == 0 || total < plan.RequiredBudget) {
			plan.RequiredBudget = total
		}
		if total > budget-plan.Rows || len(members) > maxInputs-len(plan.Segments) {
			return false, nil
		}
		if batchBytes > math.MaxInt64-bytes {
			return false, merr.WrapErrDataIntegrityMsg("Shuffle byte count overflow")
		}
		if limit != nil && limit.estimate(plan.Rows+total, bytes+batchBytes) > limit.MaxSegments {
			if single := limit.estimate(total, batchBytes); single > limit.MaxSegments && (plan.RequiredOutputs == 0 || single < plan.RequiredOutputs) {
				plan.RequiredOutputs = single
			}
			return false, nil
		}
		bytes += batchBytes
		plan.Rows += total
		for _, s := range members {
			plan.Segments = append(plan.Segments, s.ID)
		}
		return true, nil
	}

	for i := range l1 {
		if _, err := admit(l1[i : i+1]); err != nil {
			return shuffleBatch{}, err
		}
	}
	for _, g := range groups {
		if !(g.Score >= 0 && g.Score <= 1) {
			return shuffleBatch{}, merr.WrapErrDataIntegrityMsg("invalid score for group %d", g.ID)
		}
		if g.Score >= threshold {
			continue
		}
		ok, err := admit(g.Segments)
		if err != nil {
			return shuffleBatch{}, err
		}
		if ok {
			plan.Groups = append(plan.Groups, g.ID)
		}
	}
	return plan, nil
}

func shuffleInputBytes(s *meta.SegmentInfo) (int64, error) {
	if s == nil {
		return 0, nil
	}
	var logical, binlog, colGroup uint64
	addChecked := func(acc *uint64, n uint64) error {
		if n > math.MaxInt64-*acc {
			return merr.WrapErrDataIntegrityMsg("Shuffle input size overflow")
		}
		*acc += n
		return nil
	}
	for _, f := range meta.SegmentFieldLogicalSizes(s.SegmentInfo).GetFields() {
		if err := addChecked(&logical, f.GetPayloadBytes()+f.GetValidityBits()/8); err != nil {
			return 0, err
		}
	}
	for _, f := range s.GetBinlogs() {
		for _, b := range f.GetBinlogs() {
			n := max(b.GetLogSize(), b.GetMemorySize())
			if n < 0 {
				return 0, merr.WrapErrDataIntegrityMsg("negative Shuffle binlog size")
			}
			if err := addChecked(&binlog, uint64(n)); err != nil {
				return 0, err
			}
		}
	}
	for _, g := range s.EnsureStats().GetLoadResource().GetColumnGroups() {
		if g.GetMemorySize() < 0 {
			return 0, merr.WrapErrDataIntegrityMsg("negative Shuffle column size")
		}
		if err := addChecked(&colGroup, uint64(g.GetMemorySize())); err != nil {
			return 0, err
		}
	}
	return max(int64(logical), int64(binlog), int64(colGroup), s.EnsureStats().GetInsertBinlogSize()), nil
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
	if visibleRows == 0 {
		return 0, nil
	}
	if measuredRows == 0 {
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
	budget, err := proportionalRows(visibleRows, ratio)
	if err != nil {
		return 0, err
	}
	return max(preferRows, budget), nil
}

func addCappedInt64(a, b int64) int64 {
	if b > math.MaxInt64-a {
		return math.MaxInt64
	}
	return a + b
}

func isSupportedClusterMetric(metric string) bool {
	return metric == "L2" || metric == "COSINE"
}

func resolveScopeVectorIndex(indexes *index.IndexMeta, collectionID, fieldID int64) (metric string, hasIndex bool, supported bool, err error) {
	if indexes == nil {
		return "", false, false, nil
	}
	var indexType string
	for _, idx := range indexes.GetIndexesForCollection(collectionID, "") {
		if idx.FieldID != fieldID || idx.IsDeleted {
			continue
		}
		hasIndex = true
		for _, kv := range append(slices.Clone(idx.TypeParams), idx.IndexParams...) {
			switch strings.ToLower(kv.GetKey()) {
			case "index_type":
				indexType = strings.ToUpper(strings.TrimSpace(kv.GetValue()))
			case "metric_type":
				m := strings.ToUpper(strings.TrimSpace(kv.GetValue()))
				if m != "" {
					if metric != "" && metric != m {
						return "", true, false, merr.WrapErrDataIntegrityMsg("conflicting vector metrics")
					}
					metric = m
				}
			}
		}
	}
	if !hasIndex {
		return "", false, false, nil
	}
	return metric, true, !strings.EqualFold(indexType, "FLAT") && isSupportedClusterMetric(metric), nil
}

// --- Snapshot descriptor LRU cache ---

type lruItem[V any] struct {
	key string
	val V
}

type pathLRUCache[V any] struct {
	cap   int
	order *list.List
	items map[string]*list.Element
}

func newPathLRUCache[V any](capacity int) *pathLRUCache[V] {
	c := max(1, capacity)
	return &pathLRUCache[V]{cap: c, order: list.New(), items: make(map[string]*list.Element, c)}
}

func (c *pathLRUCache[V]) get(key string) (V, bool) {
	if elem, ok := c.items[key]; ok {
		c.order.MoveToFront(elem)
		return elem.Value.(lruItem[V]).val, true
	}
	var zero V
	return zero, false
}

func (c *pathLRUCache[V]) put(key string, val V) {
	if elem, ok := c.items[key]; ok {
		elem.Value = lruItem[V]{key: key, val: val}
		c.order.MoveToFront(elem)
		return
	}
	if c.order.Len() >= c.cap {
		if tail := c.order.Back(); tail != nil {
			delete(c.items, tail.Value.(lruItem[V]).key)
			c.order.Remove(tail)
		}
	}
	c.items[key] = c.order.PushFront(lruItem[V]{key: key, val: val})
}

func (p *ClusteringCompactionPolicy) loadCachedSnapshot(ctx context.Context, ref *clusteringpb.ClusterSnapshotRef) (*clusterutil.Snapshot, error) {
	p.cacheMu.Lock()
	if p.snapshotCache == nil {
		p.snapshotCache = newPathLRUCache[*clusterutil.Snapshot](clusterPolicyCacheCapacity)
	}
	if s, ok := p.snapshotCache.get(ref.GetPath()); ok && s != nil {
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
	p.snapshotCache.put(ref.GetPath(), snapshot)
	p.cacheMu.Unlock()
	return snapshot, nil
}
