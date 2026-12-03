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
	"container/list"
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
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	clusterPolicyCacheCapacity = 128
	maxSafeCentroidBlobBytes   = 512 << 20 // 512 MiB, safely under 2 GiB protobuf limit
)

type GlobalClusterPlan struct {
	Mode             clusteringpb.AnalyzeMode
	ExpectedSnapshot *clusteringpb.ClusterSnapshotRef
	NumClusters      int64
	MetricType       string
}

type ScoreTracker interface {
	SegmentScore(ctx context.Context, seg *meta.SegmentInfo, ref *clusteringpb.ClusterSnapshotRef, md *clusteringpb.ClusterStatsSnapshot, sampleRatio float64) (float64, bool)
}

func (p *ClusteringCompactionPolicy) SetGlobalIndexCatalogs(indexes *index.IndexMeta, score ScoreTracker) {
	p.indexMeta = indexes
	p.score = score
}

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
	return &pathLRUCache[V]{
		cap:   max(1, capacity),
		order: list.New(),
		items: make(map[string]*list.Element, max(1, capacity)),
	}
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

func maxSafeClusterCount(dim int64, dt schemapb.DataType) int64 {
	elemBytes := int64(4)
	if dt == schemapb.DataType_Float16Vector || dt == schemapb.DataType_BFloat16Vector {
		elemBytes = 2
	}
	if dim <= 0 {
		return math.MaxInt32 / 2
	}
	perCentroid := dim*elemBytes + 24
	return min(int64(math.MaxInt32/2), max(int64(1), maxSafeCentroidBlobBytes/perCentroid))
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
	if strings.EqualFold(indexType, "FLAT") || !isSupportedClusterMetric(metric) {
		return metric, true, false, nil
	}
	return metric, true, true, nil
}

// Vector clustering uses the scope snapshot for every round after initial training.
// For AssignOnly it may emit multiple disjoint segment batches to run concurrently
// up to GlobalIndexMaxConcurrentShufflesPerScope.
func (p *ClusteringCompactionPolicy) selectGlobalInputs(ctx context.Context, collection *meta.CollectionInfo, field *schemapb.FieldSchema, scope *clusteringpb.ClusterScope, available []*meta.SegmentInfo, manual bool) ([][]*meta.SegmentInfo, *GlobalClusterPlan, bool, error) {
	switch field.GetDataType() {
	case schemapb.DataType_FloatVector, schemapb.DataType_BFloat16Vector, schemapb.DataType_Float16Vector:
	default:
		if typeutil.IsVectorType(field.GetDataType()) {
			return nil, nil, true, nil
		}
		return [][]*meta.SegmentInfo{available}, nil, false, nil
	}
	cfg := &Params.DataCoordCfg
	if field.GetNullable() || collection.Schema.GetEnableNamespace() || p.Meta.DataViewManager == nil || !cfg.ClusteringCompactionEnable.GetAsBool() {
		return nil, nil, true, nil
	}
	dim, _ := typeutil.GetDim(field)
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
	// Exclusive TopologyReplace (R0 / FullRetrain) blocks all new shuffles on this partition+channel.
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
		if s == nil || clusterutil.MixLevel(s.GetLevel()) != datapb.SegmentLevel_L1 || s.GetNumOfRows() <= 0 {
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

	activeMetric, hasActiveIndex, indexSupported, err := resolveScopeVectorIndex(p.indexMeta, collection.ID, scope.FieldId)
	if err != nil {
		return nil, nil, true, err
	}

	c := &GlobalClusterPlan{ExpectedSnapshot: ref}
	if ref == nil {
		if len(selected) == 0 || !hasActiveIndex || !indexSupported || (!manual && totalBytes < cfg.ClusteringCompactionNewDataSizeThreshold.GetAsSize()) {
			return nil, nil, true, nil
		}
		c.MetricType = activeMetric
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
		c.NumClusters = min(c.NumClusters, maxSafeClusterCount(dim, field.GetDataType()))
		c.Mode = clusteringpb.AnalyzeMode_TrainAndAssign
		return [][]*meta.SegmentInfo{selected}, c, true, nil
	}

	if hasActiveIndex && !indexSupported {
		return nil, nil, true, nil
	}

	snapshot, err := p.loadCachedSnapshot(ctx, ref)
	if err != nil {
		return nil, nil, true, err
	}
	metadata := snapshot.Metadata()

	// B5: If the user dropped and recreated the vector index with a new supported metric,
	// run an atomic full retrain over all live segments in the scope so no stale-metric L2 remains.
	if hasActiveIndex && activeMetric != "" && activeMetric != strings.ToUpper(metadata.GetMetricType()) {
		// FullRetrain requires no active concurrent shuffles or maintenance on the scope.
		if p.Meta.ActiveClusterShuffleCount(scope) > 0 || p.Meta.HasActiveClusterMaintenance(scope) {
			return nil, nil, true, nil
		}
		if p.CompactionTaskMeta != nil &&
			(p.CompactionTaskMeta.ActiveClusterShuffleCount(scope.CollectionId, scope.PartitionId, scope.Channel, scope.FieldId) > 0 ||
				p.CompactionTaskMeta.HasClusterMaintenance(scope.CollectionId, scope.PartitionId, scope.Channel, scope.FieldId)) {
			return nil, nil, true, nil
		}
		var retrainSegs []*meta.SegmentInfo
		var retrainRows, retrainBytes int64
		for _, id := range part.GetSegmentIds() {
			seg := byID[id]
			if seg == nil {
				full := p.Meta.GetSegment(ctx, id)
				if full != nil && full.GetNumOfRows() > 0 {
					return nil, nil, true, nil
				}
				continue
			}
			if seg.GetNumOfRows() <= 0 {
				continue
			}
			if seg.GetLevel() == datapb.SegmentLevel_L2 && (seg.GetClusterFieldId() != scope.FieldId || seg.GetClusterGroupId() <= 0) {
				return nil, nil, true, nil
			}
			b, e := shuffleInputBytes(seg)
			if e != nil {
				return nil, nil, true, e
			}
			if seg.GetNumOfRows() > math.MaxInt64-retrainRows {
				return nil, nil, true, merr.WrapErrDataIntegrityMsg("global cluster full-retrain row count overflow")
			}
			retrainRows += seg.GetNumOfRows()
			if b <= math.MaxInt64-retrainBytes {
				retrainBytes += b
			} else {
				retrainBytes = math.MaxInt64
			}
			retrainSegs = append(retrainSegs, seg)
		}
		if len(retrainSegs) == 0 {
			return nil, nil, true, nil
		}
		maxMembers := cfg.SegmentChangeGroupMaxMembers.GetAsInt64()
		expectedBytes := GetExpectedSegmentSize(p.indexMeta, collection.ID, collection.Schema)
		prefer := cfg.ClusteringCompactionPreferSegmentSizeRatio.GetAsFloat()
		preferSegBytes := max(int64(1), int64(float64(expectedBytes)*min(1.0, prefer)))
		if maxMembers > 0 && (int64(len(retrainSegs)) > maxMembers || int64(math.Ceil(float64(retrainBytes)/float64(preferSegBytes))) > maxMembers) {
			mlog.RatedWarn(ctx, 60, "metric-change full retrain exceeds publication member limit",
				mlog.Int("segments", len(retrainSegs)), mlog.Int64("maxMembers", maxMembers))
			return nil, nil, true, nil
		}
		c.Mode = clusteringpb.AnalyzeMode_TrainAndAssign
		c.MetricType = activeMetric
		c.NumClusters, err = clusterplan.ProportionalRows(retrainRows, cfg.GlobalIndexClusterRatio.GetAsFloat())
		if err != nil {
			return nil, nil, true, err
		}
		effectiveDim := dim
		if effectiveDim <= 0 {
			effectiveDim = metadata.GetDim()
		}
		c.NumClusters = min(c.NumClusters, maxSafeClusterCount(effectiveDim, field.GetDataType()))
		return [][]*meta.SegmentInfo{retrainSegs}, c, true, nil
	}

	maxConcurrent := max(1, cfg.GlobalIndexMaxConcurrentShufflesPerScope.GetAsInt())
	activeShuffles := p.Meta.ActiveClusterShuffleCount(scope)
	if p.CompactionTaskMeta != nil {
		activeShuffles = max(activeShuffles, p.CompactionTaskMeta.ActiveClusterShuffleCount(scope.CollectionId, scope.PartitionId, scope.Channel, scope.FieldId))
	}
	remainingSlots := maxConcurrent - activeShuffles
	if remainingSlots <= 0 {
		return nil, nil, true, nil
	}

	c.Mode = clusteringpb.AnalyzeMode_AssignOnly
	c.NumClusters = int64(len(metadata.GetClusterIds()))
	c.MetricType = metadata.GetMetricType()

	activeRepairGroups := p.Meta.ActiveClusterRepairGroups(scope)
	l2ByGroup := make(map[int64][]*meta.SegmentInfo)
	var l2Rows int64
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
		if seg.GetNumOfRows() <= math.MaxInt64-l2Rows {
			l2Rows += seg.GetNumOfRows()
		} else {
			l2Rows = math.MaxInt64
		}
	}

	// D4: Suppress small L1 tail shuffles until L1 / (L1 + L2) reaches GlobalIndexMinShuffleL1Ratio;
	// degraded L2 groups can still run pure repair while small L1s merge via MixCompaction.
	minL1Ratio := cfg.GlobalIndexMinShuffleL1Ratio.GetAsFloat()
	if !manual && rows > 0 && l2Rows > 0 {
		totalScopeRows := float64(rows) + float64(l2Rows)
		if float64(rows)/totalScopeRows < minL1Ratio {
			l1 = nil
		}
	}

	var groups []clusterplan.Group
	if p.score != nil && len(l2ByGroup) > 0 {
		sampleRatio := cfg.GlobalIndexScoreSampleRatio.GetAsFloat()
		groupIDs := make([]int64, 0, len(l2ByGroup))
		for gid := range l2ByGroup {
			if activeRepairGroups[gid] {
				continue
			}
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
					score, ok := p.score.SegmentScore(ctx, seg, ref, metadata, sampleRatio)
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
					Score:    min(1.0, max(0.0, weightedSum/float64(groupRows))),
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
			if scopedWaiter, ok := p.score.(interface {
				WaitPendingForSegments(context.Context, map[int64]struct{}, time.Duration)
			}); ok {
				scopedWaiter.WaitPendingForSegments(ctx, segIDs, 15*time.Second)
			} else if waiter, ok := p.score.(interface {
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
	scoreThreshold := cfg.GlobalIndexScoreThreshold.GetAsFloat()
	if manual {
		for _, g := range groups {
			if g.Score >= scoreThreshold {
				continue
			}
			var groupRows int64
			for _, seg := range g.Segments {
				groupRows += seg.Rows
			}
			if groupRows > budget {
				budget = groupRows
			}
		}
	}
	output := clusterplan.OutputLimit{Groups: int64(len(stableGroups)), MaxSegments: int64(maxOutputs), RowsPerSegment: maxRows, BytesPerSegment: int64(float64(expectedBytes) * min(1, prefer))}

	// Carve up to remainingSlots disjoint concurrent shuffle batches.
	var batches [][]*meta.SegmentInfo
	remL1 := l1
	remGroups := groups
	for len(batches) < remainingSlots && (len(remL1) > 0 || len(remGroups) > 0) {
		plan, err := clusterplan.SelectShuffleWithOutputLimit(remL1, remGroups, budget, scoreThreshold, maxOutputs, output)
		if err != nil {
			return nil, nil, true, err
		}
		if len(plan.Segments) == 0 {
			if len(batches) == 0 {
				if plan.RequiredOutputs > 0 {
					mlog.RatedWarn(ctx, 60, "whole Shuffle input exceeds logical output capacity", mlog.Int64("minimumOutputs", plan.RequiredOutputs), mlog.Int("maxOutputs", maxOutputs))
				}
				if plan.RequiredBudget > 0 {
					mlog.RatedWarn(ctx, 60, "global shuffle input exceeds its hard row budget", mlog.Int64("minimumRows", plan.RequiredBudget), mlog.Int64("budget", budget))
				}
			}
			break
		}
		used := make(map[int64]bool, len(plan.Segments))
		batch := make([]*meta.SegmentInfo, 0, len(plan.Segments))
		for _, id := range plan.Segments {
			used[id] = true
			batch = append(batch, byID[id])
		}
		batches = append(batches, batch)

		nextL1 := remL1[:0]
		for _, seg := range remL1 {
			if !used[seg.ID] {
				nextL1 = append(nextL1, seg)
			}
		}
		remL1 = nextL1

		nextGroups := remGroups[:0]
		for _, g := range remGroups {
			picked := false
			for _, seg := range g.Segments {
				if used[seg.ID] {
					picked = true
					break
				}
			}
			if !picked {
				nextGroups = append(nextGroups, g)
			}
		}
		remGroups = nextGroups
	}
	return batches, c, true, nil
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
	if p.snapshotCache == nil {
		p.snapshotCache = newPathLRUCache[*clusterutil.Snapshot](clusterPolicyCacheCapacity)
	}
	p.snapshotCache.put(ref.GetPath(), snapshot)
	p.cacheMu.Unlock()
	return snapshot, nil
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
