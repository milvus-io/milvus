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
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/util/clusterquery"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// CollectSnapshotRepairGroups returns the set of non-special L2 group IDs in snapshot md
// that qualify for L2 Shuffle repair (draining or exceeding cross-group / cross-cluster thresholds).
func CollectSnapshotRepairGroups(md *clusteringpb.ClusterStatsSnapshot, crossGroupThr, crossClusterThr float64) map[int64]bool {
	out := make(map[int64]bool)
	if md == nil {
		return out
	}
	if crossGroupThr <= 0 || math.IsNaN(crossGroupThr) {
		crossGroupThr = 0.05
	}
	if crossClusterThr <= 0 || math.IsNaN(crossClusterThr) {
		crossClusterThr = 0.15
	}
	for _, gs := range md.GetGroups() {
		if gs == nil || gs.GetGroupId() <= 0 || gs.GetIsNullGroup() {
			continue
		}
		if gs.GetDisableVersion() > 0 || gs.GetCrossGroupRatio() >= crossGroupThr || gs.GetCrossClusterRatio() >= crossClusterThr {
			out[gs.GetGroupId()] = true
		}
	}
	return out
}

func firstTargetGroupID(ids []int64) int64 {
	if len(ids) == 0 {
		return 0
	}
	return ids[0]
}

// ClusterIndexPolicy schedules dual-channel ClusterShuffleCompaction tasks
// (L1 Shuffle for sorted unclustered L1 segments and Score-ordered L2 Shuffle
// for degraded/disabled L2 groups) strictly from Params.DataCoordCfg.ClusterIndex*.
type ClusterIndexPolicy struct {
	Meta               *meta.Meta
	IndexMeta          *index.IndexMeta
	CompactionTaskMeta *ctask.CompactionTaskMeta
	allocator          allocator.Allocator
	handler            meta.Handler
	nowFunc            func() time.Time
}

var _ CompactionPolicy = (*ClusterIndexPolicy)(nil)

func NewClusterIndexPolicy(
	mt *meta.Meta,
	indexMeta *index.IndexMeta,
	compactionTaskMeta *ctask.CompactionTaskMeta,
	alloc allocator.Allocator,
	handler meta.Handler,
) *ClusterIndexPolicy {
	return &ClusterIndexPolicy{
		Meta:               mt,
		IndexMeta:          indexMeta,
		CompactionTaskMeta: compactionTaskMeta,
		allocator:          alloc,
		handler:            handler,
		nowFunc:            time.Now,
	}
}

func (p *ClusterIndexPolicy) now() time.Time {
	if p != nil && p.nowFunc != nil {
		return p.nowFunc()
	}
	return time.Now()
}

// Enable enforces the standard automatic compaction gate:
// EnableCompaction && EnableAutoCompaction.
func (p *ClusterIndexPolicy) Enable() bool {
	cfg := &Params.DataCoordCfg
	return cfg.EnableCompaction.GetAsBool() &&
		cfg.EnableAutoCompaction.GetAsBool()
}

func (p *ClusterIndexPolicy) Name() string {
	return "ClusterIndexPolicy"
}

func (p *ClusterIndexPolicy) Trigger(ctx context.Context) (map[CompactionTriggerType][]view.CompactionView, error) {
	events := map[CompactionTriggerType][]view.CompactionView{
		TriggerTypeClusterShuffle: {},
	}
	if p == nil || p.Meta == nil || !p.Enable() {
		return events, nil
	}

	collections := p.Meta.CollectionsForPreparation(ctx)
	var views []view.CompactionView
	for _, collection := range collections {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if collection == nil || collection.IsExternal() {
			continue
		}
		// TODO(cluster-index): support CMEK-encrypted collections.
		if collection.Schema != nil && hookutil.ContainsCipherProperties(collection.Schema.GetProperties(), nil) {
			continue
		}
		if p.Meta.IsCollectionCompactionBlocked(collection.ID) || !IsCollectionAutoCompactionEnabled(collection) {
			continue
		}
		collViews, _, err := p.TriggerOneCollection(ctx, collection.ID, false)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			mlog.Warn(ctx, "fail to trigger collection cluster shuffle compaction",
				mlog.FieldCollectionID(collection.ID), mlog.Err(err))
			continue
		}
		views = append(views, collViews...)
	}
	events[TriggerTypeClusterShuffle] = views
	return events, nil
}

// TriggerOneCollection plans L1 Shuffle and Score-ordered L2 Shuffle views for collectionID.
// Automatic triggers require EnableCompaction && EnableAutoCompaction;
// direct programmatic triggers require EnableCompaction.
func (p *ClusterIndexPolicy) TriggerOneCollection(ctx context.Context, collectionID int64, manual bool) ([]view.CompactionView, int64, error) {
	if p == nil || p.Meta == nil || p.Meta.DataViewManager == nil || p.Meta.ChunkManager == nil {
		return nil, 0, nil
	}
	cfg := &Params.DataCoordCfg
	if manual {
		if !cfg.EnableCompaction.GetAsBool() {
			return nil, 0, nil
		}
	} else if !p.Enable() {
		return nil, 0, nil
	}
	if p.Meta.IsCollectionCompactionBlocked(collectionID) {
		return nil, 0, nil
	}

	collection, err := p.handler.GetCollection(ctx, collectionID)
	if err != nil {
		return nil, 0, err
	}
	if collection == nil || collection.IsExternal() {
		return nil, 0, nil
	}
	// TODO(cluster-index): support CMEK-encrypted collections.
	if collection.Schema != nil && hookutil.ContainsCipherProperties(collection.Schema.GetProperties(), nil) {
		return nil, 0, nil
	}
	if !manual && !IsCollectionAutoCompactionEnabled(collection) {
		return nil, 0, nil
	}

	collectionTTL, err := common.GetCollectionTTL(collection.Properties)
	if err != nil {
		return nil, 0, err
	}

	lease, err := p.Meta.DataViewManager.Latest(ctx, collectionID)
	if err != nil || lease == nil {
		if lease != nil {
			lease.Deref()
		}
		return nil, 0, err
	}
	defer lease.Deref()
	dv := lease.DataView()
	if dv == nil {
		return nil, 0, nil
	}

	expectedSegSize := GetExpectedSegmentSize(p.IndexMeta, collection.ID, collection.Schema)
	preferRatio := cfg.ClusterIndexPreferSegmentSizeRatio.GetAsFloat()
	if preferRatio <= 0 || preferRatio > 1 || math.IsNaN(preferRatio) {
		preferRatio = 0.8
	}
	preferSegBytes := max(int64(1), int64(float64(expectedSegSize)*preferRatio))

	l1RatioThr := cfg.ClusterIndexShuffleL1Ratio.GetAsFloat()
	if l1RatioThr < 0 || math.IsNaN(l1RatioThr) {
		l1RatioThr = 0.10
	}
	l1MaxWait := cfg.ClusterIndexShuffleL1MaxWait.GetAsDuration(time.Second)
	crossGroupThr := cfg.ClusterIndexShuffleCrossGroupThreshold.GetAsFloat()
	if crossGroupThr <= 0 || math.IsNaN(crossGroupThr) {
		crossGroupThr = 0.05
	}
	crossClusterThr := cfg.ClusterIndexShuffleCrossClusterThreshold.GetAsFloat()
	if crossClusterThr <= 0 || math.IsNaN(crossClusterThr) {
		crossClusterThr = 0.15
	}

	exclusions := p.Meta.SegmentChangeCompactionExclusions(collection.ID)
	now := p.now()

	var l1Candidates []*ClusterShuffleSegmentsView
	var l2Candidates []*ClusterShuffleSegmentsView

	for _, shard := range dv.GetShards() {
		channel := shard.GetVchannel()
		if channel == "" || (len(collection.VChannelNames) > 0 && !slices.Contains(collection.VChannelNames, channel)) {
			continue
		}
		for _, dvPart := range shard.GetPartitions() {
			partID := dvPart.GetPartitionId()
			if partID <= 0 || (len(collection.Partitions) > 0 && !slices.Contains(collection.Partitions, partID)) {
				continue
			}

			for _, activeRef := range dvPart.GetClusterStats() {
				if activeRef == nil || activeRef.GetVersion() <= 0 || activeRef.GetPath() == "" {
					continue
				}
				scope := activeRef.GetScope()
				if scope == nil || scope.GetFieldId() <= 0 {
					continue
				}
				keyField := typeutil.GetFieldByID(collection.Schema, scope.GetFieldId())
				if keyField == nil {
					continue
				}
				if scope.GetCollectionId() == 0 || scope.GetPartitionId() == 0 || scope.GetChannel() == "" {
					scope = &clusteringpb.ClusterScope{
						CollectionId: collection.ID,
						PartitionId:  partID,
						Channel:      channel,
						FieldId:      keyField.GetFieldID(),
					}
				}

				snap, err := p.Meta.LoadClusterStatsSnapshot(ctx, activeRef.GetPath(), activeRef)
				if err != nil {
					mlog.Warn(ctx, "failed to load active cluster snapshot in ClusterIndexPolicy",
						mlog.String("path", activeRef.GetPath()), mlog.Err(err))
					continue
				}
				md := snap.Metadata()

				vectorMetric, ok := p.resolveScopeVectorMetric(collection.ID, keyField, md)
				if !ok {
					continue
				}

				var specialGID int64
				activeWritableGroups := 0
				for _, gs := range md.GetGroups() {
					if gs.GetIsNullGroup() {
						specialGID = gs.GetGroupId()
					}
					if gs.GetDisableVersion() == 0 {
						activeWritableGroups++
					}
				}
				p.Meta.UpdateClusterSpecialGroupID(scope, specialGID)

				label := &view.CompactionGroupLabel{
					CollectionID: collection.ID,
					PartitionID:  partID,
					Channel:      channel,
				}

				l1Views, l2Views := p.planScopeShuffles(
					scope,
					collection.Schema,
					label,
					keyField,
					collectionTTL,
					activeRef,
					md,
					dvPart.GetSegmentIds(),
					vectorMetric,
					activeWritableGroups,
					preferSegBytes,
					l1RatioThr,
					l1MaxWait,
					crossGroupThr,
					crossClusterThr,
					exclusions,
					manual,
					now,
				)
				l1Candidates = append(l1Candidates, l1Views...)
				l2Candidates = append(l2Candidates, l2Views...)
			}
		}
	}

	if len(l1Candidates) == 0 && len(l2Candidates) == 0 {
		return nil, 0, nil
	}

	// Sort L2 Shuffle candidates globally within the collection by Score DESC, tie-break first GroupID ASC.
	slices.SortFunc(l2Candidates, func(a, b *ClusterShuffleSegmentsView) int {
		if a.Score != b.Score {
			if a.Score > b.Score {
				return -1
			}
			return 1
		}
		if c := cmp.Compare(firstTargetGroupID(a.TargetClusterGroupIDs), firstTargetGroupID(b.TargetClusterGroupIDs)); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Label.PartitionID, b.Label.PartitionID); c != 0 {
			return c
		}
		return cmp.Compare(a.Label.Channel, b.Label.Channel)
	})

	triggerID, err := p.allocator.AllocID(ctx)
	if err != nil {
		return nil, 0, err
	}

	views := make([]view.CompactionView, 0, len(l1Candidates)+len(l2Candidates))
	for _, v := range l1Candidates {
		v.TriggerID = triggerID
		views = append(views, v)
	}
	for _, v := range l2Candidates {
		v.TriggerID = triggerID
		views = append(views, v)
	}
	return views, triggerID, nil
}

// ResolveScopeVectorIndex inspects live vector indexes on (collectionID, fieldID).
// Returns (metricType, hasIndex, supported, err) where supported == false for
// exact KNN indexes (per clusterquery.IsClusterSupportedVectorIndexType).
func ResolveScopeVectorIndex(indexMeta *index.IndexMeta, collectionID, fieldID int64) (string, bool, bool, error) {
	if indexMeta == nil {
		return "", false, false, nil
	}
	for _, idx := range indexMeta.GetIndexesForCollection(collectionID, "") {
		if idx == nil || idx.FieldID != fieldID || idx.IsDeleted {
			continue
		}
		params := append(slices.Clone(idx.TypeParams), idx.IndexParams...)
		if idxType := meta.GetIndexType(params); !clusterquery.IsClusterSupportedVectorIndexType(idxType) {
			return "", true, false, nil
		}
		m, mErr := funcutil.GetAttrByKeyFromRepeatedKV(common.MetricTypeKey, params)
		if mErr != nil || m == "" {
			return "", true, false, merr.WrapErrParameterInvalidMsg("missing metric_type on vector clustering index %s", idx.IndexName)
		}
		normMetric, nErr := clusterutil.NormalizeMetricType(m)
		if nErr != nil {
			return "", true, false, nErr
		}
		return normMetric, true, true, nil
	}
	return "", false, false, nil
}

func (p *ClusterIndexPolicy) resolveScopeVectorMetric(
	collectionID int64,
	keyField *schemapb.FieldSchema,
	md *clusteringpb.ClusterStatsSnapshot,
) (string, bool) {
	if !clusterutil.IsVectorClusterDataType(keyField.GetDataType()) {
		return "", true
	}
	snapMetric := md.GetVector().GetMetricType()
	if snapMetric == "" {
		return "", false
	}
	normSnapMetric, err := clusterutil.NormalizeMetricType(snapMetric)
	if err != nil {
		return "", false
	}
	if p.IndexMeta == nil {
		return normSnapMetric, true
	}
	idxMetric, hasIdx, supported, idxErr := ResolveScopeVectorIndex(p.IndexMeta, collectionID, keyField.GetFieldID())
	if idxErr != nil {
		return "", false
	}
	if !hasIdx || !supported || idxMetric != normSnapMetric {
		return "", false
	}
	return normSnapMetric, true
}

func (p *ClusterIndexPolicy) planScopeShuffles(
	scope *clusteringpb.ClusterScope,
	schema *schemapb.CollectionSchema,
	label *view.CompactionGroupLabel,
	keyField *schemapb.FieldSchema,
	collectionTTL time.Duration,
	activeRef *clusteringpb.ClusterSnapshotRef,
	md *clusteringpb.ClusterStatsSnapshot,
	partSegIDs []int64,
	vectorMetric string,
	activeWritableGroups int,
	preferSegBytes int64,
	l1RatioThr float64,
	l1MaxWait time.Duration,
	crossGroupThr float64,
	crossClusterThr float64,
	exclusions typeutil.UniqueSet,
	manual bool,
	now time.Time,
) ([]*ClusterShuffleSegmentsView, []*ClusterShuffleSegmentsView) {
	snapVer := md.GetVersion()
	analyzeTime := md.GetAnalyzeTime()

	var totalL2Rows int64
	var pendingL1 []*meta.SegmentInfo
	var pendingL1Rows int64
	hasPreAnalyzeL1 := false
	var oldestL1Ready time.Time
	staleL2ByGroup := make(map[int64][]*meta.SegmentInfo)

	for _, segID := range partSegIDs {
		seg := p.Meta.Segments.GetSegment(segID)
		if !meta.IsSegmentHealthy(seg) || !meta.IsFlushed(seg) || seg.GetIsInvisible() || seg.GetNumOfRows() <= 0 {
			continue
		}
		lvl := clusterutil.MixLevel(seg.GetLevel())
		if lvl == datapb.SegmentLevel_L0 {
			continue
		}
		liveRows := max(int64(0), seg.GetNumOfRows()-meta.SegmentDeltalogRows(seg))
		if lvl == datapb.SegmentLevel_L2 && seg.GetClusterGroupId() > 0 {
			totalL2Rows += liveRows
		}

		// Selectability gates for idle Shuffle input segments (Shuffle does not require sorted/PK-ready inputs).
		if seg.IsCompacting || seg.GetIsImporting() || p.Meta.IsSegmentCompactionProtected(segID) {
			continue
		}
		if len(exclusions) > 0 && exclusions.Contain(segID) {
			continue
		}

		switch {
		case !clusterutil.HasClusterOwnership(seg):
			pendingL1 = append(pendingL1, seg)
			pendingL1Rows += liveRows
			if analyzeTime > 0 {
				if gateTS := clusterSegmentGateTS(seg); gateTS > 0 && gateTS < analyzeTime {
					hasPreAnalyzeL1 = true
				}
			}
			if readyAt := clusterSegmentReadyTime(seg); !readyAt.IsZero() {
				if oldestL1Ready.IsZero() || readyAt.Before(oldestL1Ready) {
					oldestL1Ready = readyAt
				}
			}
		case lvl == datapb.SegmentLevel_L2 && seg.GetClusterGroupId() > 0:
			if seg.GetClusterSnapshotVersion() < snapVer {
				gid := seg.GetClusterGroupId()
				staleL2ByGroup[gid] = append(staleL2ByGroup[gid], seg)
			}
		}
	}

	var l1Views []*ClusterShuffleSegmentsView
	if len(pendingL1) > 0 {
		l1Ratio := float64(pendingL1Rows) / float64(max(int64(1), pendingL1Rows+totalL2Rows))
		waitTriggered := l1MaxWait > 0 && !oldestL1Ready.IsZero() && now.Sub(oldestL1Ready) >= l1MaxWait
		if manual || hasPreAnalyzeL1 || totalL2Rows == 0 || l1Ratio >= l1RatioThr || waitTriggered {
			l1Views = buildL1ShuffleBatches(
				pendingL1,
				schema,
				analyzeTime,
				preferSegBytes,
				activeWritableGroups,
				label,
				keyField,
				collectionTTL,
				activeRef,
				vectorMetric,
			)
		}
	}

	busyL2Groups := make(map[int64]bool)
	for gid := range p.Meta.ActiveClusterRepairGroupPlans(scope) {
		busyL2Groups[gid] = true
	}
	if p.CompactionTaskMeta != nil {
		for gid := range p.CompactionTaskMeta.ActiveL2ClusterShuffleGroupPlans(scope) {
			busyL2Groups[gid] = true
		}
	}

	inflightSegIDs := p.Meta.ActiveClusterRepairSupersededSegments(scope)
	if p.CompactionTaskMeta != nil {
		for segID := range p.CompactionTaskMeta.ActiveL2ClusterShuffleInputSegments(scope) {
			inflightSegIDs[segID] = struct{}{}
		}
	}
	var inflightL2Rows int64
	for segID := range inflightSegIDs {
		if seg := p.Meta.Segments.GetSegment(segID); seg != nil && seg.GetNumOfRows() > 0 {
			inflightL2Rows += max(int64(1), seg.GetNumOfRows()-meta.SegmentDeltalogRows(seg))
		}
	}

	l2Views := buildL2ShuffleBatches(
		md,
		staleL2ByGroup,
		busyL2Groups,
		totalL2Rows,
		inflightL2Rows,
		schema,
		preferSegBytes,
		activeWritableGroups,
		crossGroupThr,
		crossClusterThr,
		label,
		keyField,
		collectionTTL,
		activeRef,
		vectorMetric,
	)

	return l1Views, l2Views
}

type l2CandidateGroup struct {
	gid   int64
	segs  []*meta.SegmentInfo
	score float64
}

type l2PlannedBatch struct {
	segs     []*meta.SegmentInfo
	groupIDs []int64
	rows     int64
	topScore float64
}

func segmentLiveRowsForBatch(seg *meta.SegmentInfo) int64 {
	if seg == nil || seg.GetNumOfRows() <= 0 {
		return 0
	}
	return max(int64(1), seg.GetNumOfRows()-meta.SegmentDeltalogRows(seg))
}

func buildL2ShuffleBatches(
	md *clusteringpb.ClusterStatsSnapshot,
	staleL2ByGroup map[int64][]*meta.SegmentInfo,
	busyL2Groups map[int64]bool,
	totalL2Rows int64,
	inflightL2Rows int64,
	schema *schemapb.CollectionSchema,
	preferSegBytes int64,
	activeWritableGroups int,
	crossGroupThr float64,
	crossClusterThr float64,
	label *view.CompactionGroupLabel,
	keyField *schemapb.FieldSchema,
	collectionTTL time.Duration,
	activeRef *clusteringpb.ClusterSnapshotRef,
	vectorMetric string,
) []*ClusterShuffleSegmentsView {
	var candGroups []l2CandidateGroup
	for _, gs := range md.GetGroups() {
		if gs == nil || gs.GetGroupId() <= 0 || gs.GetIsNullGroup() {
			continue
		}
		gid := gs.GetGroupId()
		if busyL2Groups[gid] {
			continue
		}
		segs := staleL2ByGroup[gid]
		if len(segs) == 0 {
			continue
		}
		crossGroup := gs.GetCrossGroupRatio()
		crossCluster := gs.GetCrossClusterRatio()
		if gs.GetDisableVersion() > 0 {
			crossGroup = max(crossGroup, 1.0)
			crossCluster = max(crossCluster, 1.0)
		}
		if crossGroup < crossGroupThr && crossCluster < crossClusterThr {
			continue
		}
		orderedSegs := slices.Clone(segs)
		slices.SortFunc(orderedSegs, func(a, b *meta.SegmentInfo) int {
			return cmp.Compare(a.GetID(), b.GetID())
		})
		rowsForScore := max(int64(0), gs.GetGroupTotalRows())
		score := float64(rowsForScore) * (2.0*crossGroup + crossCluster)
		candGroups = append(candGroups, l2CandidateGroup{
			gid:   gid,
			segs:  orderedSegs,
			score: score,
		})
	}
	if len(candGroups) == 0 {
		return nil
	}

	// Strict priority order: Score DESC (draining groups naturally rank first), tie-break GroupID ASC.
	slices.SortFunc(candGroups, func(a, b l2CandidateGroup) int {
		if a.score != b.score {
			if a.score > b.score {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.gid, b.gid)
	})

	cfg := &Params.DataCoordCfg
	batchRatio := cfg.ClusterIndexShuffleL2BatchRatio.GetAsFloat()
	if batchRatio <= 0 || batchRatio > 1 || math.IsNaN(batchRatio) {
		batchRatio = 0.05
	}
	inflightRatio := cfg.ClusterIndexShuffleL2MaxInflightRatio.GetAsFloat()
	if inflightRatio <= 0 || inflightRatio > 1 || math.IsNaN(inflightRatio) {
		inflightRatio = 0.10
	}
	maxBatchSegs := max(1, cfg.ClusterIndexShuffleL2MaxBatchSegments.GetAsInt())
	maxGroupMembers := max(2, cfg.SegmentChangeGroupMaxMembers.GetAsInt())

	// batchRatio is strictly a per-batch slicing ceiling (NOT an accumulation threshold):
	// if only 1% of L2 needs repair it dispatches immediately; if 30% needs repair it slices into <= 5% batches.
	effTotalL2 := max(int64(1), totalL2Rows)
	maxBatchRows := max(int64(1), int64(math.Ceil(batchRatio*float64(effTotalL2))))
	maxInflightRows := max(int64(1), int64(math.Ceil(inflightRatio*float64(effTotalL2))))

	var rawBatches []l2PlannedBatch
	var curSegs []*meta.SegmentInfo
	var curGroupIDs []int64
	var curRows, curBytes int64
	var curTopScore float64

	flushCurrent := func() {
		if len(curSegs) == 0 {
			return
		}
		gids := slices.Clone(curGroupIDs)
		slices.Sort(gids)
		gids = slices.Compact(gids)
		rawBatches = append(rawBatches, l2PlannedBatch{
			segs:     curSegs,
			groupIDs: gids,
			rows:     curRows,
			topScore: curTopScore,
		})
		curSegs = nil
		curGroupIDs = nil
		curRows = 0
		curBytes = 0
		curTopScore = 0
	}

	canFitWholeGroup := func(addSegs []*meta.SegmentInfo) (int64, int64, bool) {
		nextCount := len(curSegs) + len(addSegs)
		if nextCount > maxBatchSegs {
			return 0, 0, false
		}
		nextRows := curRows
		nextBytes := curBytes
		for _, s := range addSegs {
			nextRows += segmentLiveRowsForBatch(s)
			nextBytes += max(int64(1), analyze.ClusterSegmentBytes(s, schema))
		}
		if nextRows > maxBatchRows {
			return 0, 0, false
		}
		estOut := estimateShuffleOutputSegments(nextBytes, preferSegBytes, activeWritableGroups, maxGroupMembers)
		if nextCount+1+estOut > maxGroupMembers {
			return 0, 0, false
		}
		return nextRows, nextBytes, true
	}

	for _, cg := range candGroups {
		if len(curSegs) > 0 {
			if nextRows, nextBytes, ok := canFitWholeGroup(cg.segs); ok {
				curSegs = append(curSegs, cg.segs...)
				curGroupIDs = append(curGroupIDs, cg.gid)
				curRows = nextRows
				curBytes = nextBytes
				continue
			}
			flushCurrent()
		}

		// curSegs is empty: pack prefix of cg.segs (at least 1 segment even if oversized so large segments never starve).
		curTopScore = cg.score
		curGroupIDs = append(curGroupIDs, cg.gid)
		packedAll := true
		for _, seg := range cg.segs {
			if len(curSegs) >= maxBatchSegs {
				packedAll = false
				break
			}
			segRows := segmentLiveRowsForBatch(seg)
			segBytes := max(int64(1), analyze.ClusterSegmentBytes(seg, schema))
			nextRows := curRows + segRows
			nextBytes := curBytes + segBytes
			estOut := estimateShuffleOutputSegments(nextBytes, preferSegBytes, activeWritableGroups, maxGroupMembers)
			if len(curSegs) > 0 && (nextRows > maxBatchRows || len(curSegs)+1+estOut > maxGroupMembers) {
				packedAll = false
				break
			}
			curSegs = append(curSegs, seg)
			curRows = nextRows
			curBytes = nextBytes
		}
		// If cg only fit partially (oversized group), seal this batch immediately so cg remains single-flight.
		if !packedAll || curRows >= maxBatchRows || len(curSegs) >= maxBatchSegs {
			flushCurrent()
		}
	}
	flushCurrent()

	// Enforce per-scope 10% handoff inflight budget (admitting 1 top-priority batch unconditionally when inflight == 0).
	curInflight := inflightL2Rows
	var l2Views []*ClusterShuffleSegmentsView
	for _, b := range rawBatches {
		if curInflight > 0 && curInflight+b.rows > maxInflightRows {
			break
		}
		curInflight += b.rows
		segViews := view.GetViewsByInfo(b.segs...)
		l2Views = append(l2Views, &ClusterShuffleSegmentsView{
			Label:                   label,
			Segments:                segViews,
			ClusteringKeyField:      keyField,
			CollectionTTL:           collectionTTL,
			RouteSnapshot:           proto.Clone(activeRef).(*clusteringpb.ClusterSnapshotRef),
			TargetClusterGroupIDs:   b.groupIDs,
			VectorClusterMetricType: vectorMetric,
			ActiveWritableGroups:    activeWritableGroups,
			Score:                   b.topScore,
		})
	}
	return l2Views
}

func buildL1ShuffleBatches(
	pendingL1 []*meta.SegmentInfo,
	schema *schemapb.CollectionSchema,
	analyzeTime uint64,
	preferSegBytes int64,
	activeWritableGroups int,
	label *view.CompactionGroupLabel,
	keyField *schemapb.FieldSchema,
	collectionTTL time.Duration,
	activeRef *clusteringpb.ClusterSnapshotRef,
	vectorMetric string,
) []*ClusterShuffleSegmentsView {
	ordered := slices.Clone(pendingL1)
	slices.SortFunc(ordered, func(a, b *meta.SegmentInfo) int {
		aPre := analyzeTime > 0 && clusterSegmentGateTS(a) > 0 && clusterSegmentGateTS(a) < analyzeTime
		bPre := analyzeTime > 0 && clusterSegmentGateTS(b) > 0 && clusterSegmentGateTS(b) < analyzeTime
		if aPre != bPre {
			if aPre {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.GetID(), b.GetID())
	})

	maxGroupMembers := max(2, Params.DataCoordCfg.SegmentChangeGroupMaxMembers.GetAsInt())
	maxBatchSegs := max(1, Params.DataCoordCfg.ClusterIndexShuffleL1MaxBatchSegments.GetAsInt())
	maxBatchBytes := max(preferSegBytes, 8*preferSegBytes)
	var out []*ClusterShuffleSegmentsView
	for i := 0; i < len(ordered); {
		var batch []*meta.SegmentInfo
		var batchBytes int64
		for i < len(ordered) && len(batch) < maxBatchSegs {
			seg := ordered[i]
			segBytes := max(int64(1), analyze.ClusterSegmentBytes(seg, schema))
			nextBytes := batchBytes + segBytes
			estOut := estimateShuffleOutputSegments(nextBytes, preferSegBytes, activeWritableGroups, maxGroupMembers)
			if len(batch) > 0 {
				if nextBytes > maxBatchBytes || len(batch)+1+estOut > maxGroupMembers {
					break
				}
			}
			batch = append(batch, seg)
			batchBytes = nextBytes
			i++
		}
		if len(batch) == 0 {
			break
		}
		segViews := view.GetViewsByInfo(batch...)
		out = append(out, &ClusterShuffleSegmentsView{
			Label:                   label,
			Segments:                segViews,
			ClusteringKeyField:      keyField,
			CollectionTTL:           collectionTTL,
			RouteSnapshot:           proto.Clone(activeRef).(*clusteringpb.ClusterSnapshotRef),
			TargetClusterGroupIDs:   nil,
			VectorClusterMetricType: vectorMetric,
			ActiveWritableGroups:    activeWritableGroups,
		})
	}
	return out
}

func sliceShuffleBatchWithinMemberCap(
	segs []*meta.SegmentInfo,
	schema *schemapb.CollectionSchema,
	preferSegBytes int64,
	activeWritableGroups int,
	maxSegs int,
) []*meta.SegmentInfo {
	maxGroupMembers := max(2, Params.DataCoordCfg.SegmentChangeGroupMaxMembers.GetAsInt())
	var batch []*meta.SegmentInfo
	var batchBytes int64
	for _, seg := range segs {
		if maxSegs > 0 && len(batch) >= maxSegs {
			break
		}
		segBytes := max(int64(1), analyze.ClusterSegmentBytes(seg, schema))
		nextBytes := batchBytes + segBytes
		estOut := estimateShuffleOutputSegments(nextBytes, preferSegBytes, activeWritableGroups, maxGroupMembers)
		if len(batch) > 0 && len(batch)+1+estOut > maxGroupMembers {
			break
		}
		batch = append(batch, seg)
		batchBytes = nextBytes
	}
	return batch
}

func estimateShuffleOutputSegments(batchBytes, preferSegBytes int64, activeWritableGroups int, maxGroupMembers int) int {
	if preferSegBytes <= 0 {
		preferSegBytes = 1
	}
	bySize := int((batchBytes + preferSegBytes - 1) / preferSegBytes)
	base := max(1, activeWritableGroups)
	if base > clusterutil.MaxActiveClusterGroups+1 {
		base = clusterutil.MaxActiveClusterGroups + 1
	}
	return min(maxGroupMembers-1, max(base, bySize))
}

func clusterSegmentGateTS(seg *meta.SegmentInfo) uint64 {
	if seg == nil {
		return 0
	}
	if ts := meta.SegmentEffectiveTs(seg.SegmentInfo); ts > 0 {
		return ts
	}
	if ts := meta.SegmentEffectiveDmlTs(seg.SegmentInfo); ts > 0 {
		return ts
	}
	if ts := seg.GetCreateTs(); ts > 0 {
		return ts
	}
	return seg.GetLastExpireTime()
}

func clusterSegmentReadyTime(seg *meta.SegmentInfo) time.Time {
	if seg == nil {
		return time.Time{}
	}
	candidates := []uint64{
		seg.GetCommitTimestamp(),
		meta.SegmentEffectiveDmlTs(seg.SegmentInfo),
		meta.SegmentEffectiveTs(seg.SegmentInfo),
		seg.GetCreateTs(),
		seg.GetLastExpireTime(),
	}
	for _, ts := range candidates {
		if t := decodeMilvusOrUnixTS(ts); !t.IsZero() {
			return t
		}
	}
	for _, fb := range seg.GetBinlogs() {
		for _, bl := range fb.GetBinlogs() {
			if t := decodeMilvusOrUnixTS(bl.GetTimestampTo()); !t.IsZero() {
				return t
			}
		}
	}
	return time.Time{}
}

func decodeMilvusOrUnixTS(ts uint64) time.Time {
	if ts == 0 {
		return time.Time{}
	}
	switch {
	case ts >= (uint64(1) << 40):
		return tsoutil.PhysicalTime(ts)
	case ts >= 1_000_000_000_000:
		return time.UnixMilli(int64(ts))
	default:
		return time.Unix(int64(ts), 0)
	}
}

// CalculateClusterIndexCompactionConfig computes totalRows, maxSegmentRows (1.0 * expectedSegmentSize),
// and preferSegmentRows (ClusterIndexPreferSegmentSizeRatio * expectedSegmentSize) strictly from ClusterIndex* config.
func CalculateClusterIndexCompactionConfig(
	_ *meta.CollectionInfo,
	cv view.CompactionView,
	expectedSegmentSize int64,
	maxRows int64,
) (totalRows, maxSegmentRows, preferSegmentRows int64, err error) {
	segments := cv.GetSegmentsView()
	for _, s := range segments {
		if s != nil {
			totalRows += s.NumOfRows
		}
	}
	preferRatio := Params.DataCoordCfg.ClusterIndexPreferSegmentSizeRatio.GetAsFloat()
	if preferRatio <= 0 || preferRatio > 1 || math.IsNaN(preferRatio) {
		preferRatio = 0.8
	}
	segmentRows, err := estimateRowsBySegmentSize(segments, expectedSegmentSize)
	if err != nil {
		if totalRows <= 0 {
			return 0, 0, 0, err
		}
		segmentRows = totalRows
	}
	if maxRows > 0 {
		segmentRows = min(segmentRows, maxRows)
	}
	maxSegmentRows = max(int64(1), segmentRows)
	preferSegmentRows = max(int64(1), int64(float64(segmentRows)*preferRatio))
	return totalRows, maxSegmentRows, preferSegmentRows, nil
}

func estimateRowsBySegmentSize(segments []*view.SegmentView, expectedSegmentSize int64) (int64, error) {
	if expectedSegmentSize <= 0 {
		return 0, merr.WrapErrServiceInternalMsg("invalid expected segment size %d", expectedSegmentSize)
	}

	var totalSize float64
	var totalRows int64
	for _, segment := range segments {
		if segment == nil {
			continue
		}
		if segment.NumOfRows <= 0 || segment.Size <= 0 {
			continue
		}
		totalSize += segment.Size
		totalRows += segment.NumOfRows
	}

	if totalRows == 0 || totalSize == 0 {
		return 0, merr.WrapErrServiceInternalMsg("segment view does not contain size info to estimate row count")
	}

	rowSize := totalSize / float64(totalRows)
	if rowSize <= 0 {
		return 0, merr.WrapErrServiceInternalMsg("invalid row size calculated from segment view")
	}

	rows := float64(expectedSegmentSize) / rowSize
	if rows <= 0 {
		return 0, merr.WrapErrServiceInternalMsg("estimated max row count is not positive")
	}

	return int64(rows), nil
}

var _ view.CompactionView = (*ClusterShuffleSegmentsView)(nil)

type ClusterShuffleSegmentsView struct {
	Label                   *view.CompactionGroupLabel
	Segments                []*view.SegmentView
	ClusteringKeyField      *schemapb.FieldSchema
	CollectionTTL           time.Duration
	TriggerID               int64
	RouteSnapshot           *clusteringpb.ClusterSnapshotRef
	TargetClusterGroupIDs   []int64
	VectorClusterMetricType string
	ActiveWritableGroups    int
	Score                   float64
}

func (v *ClusterShuffleSegmentsView) GetGroupLabel() *view.CompactionGroupLabel {
	if v == nil || v.Label == nil {
		return &view.CompactionGroupLabel{}
	}
	return v.Label
}

func (v *ClusterShuffleSegmentsView) GetSegmentsView() []*view.SegmentView {
	if v == nil {
		return nil
	}
	return v.Segments
}

func (v *ClusterShuffleSegmentsView) GetTotalSize() float64 {
	if v == nil {
		return 0
	}
	return view.SumSegmentSize(v.Segments)
}

func (v *ClusterShuffleSegmentsView) GetCollectionTTL() time.Duration {
	if v == nil {
		return 0
	}
	return v.CollectionTTL
}

func (v *ClusterShuffleSegmentsView) Append(segments ...*view.SegmentView) {
	if v.Segments == nil {
		v.Segments = segments
		return
	}
	v.Segments = append(v.Segments, segments...)
}

func (v *ClusterShuffleSegmentsView) String() string {
	strs := lo.Map(v.Segments, func(segView *view.SegmentView, _ int) string {
		return segView.String()
	})
	return fmt.Sprintf("label=<%s>, targetGroups=%v, score=%.2f, segments=%v",
		v.GetGroupLabel().String(), v.TargetClusterGroupIDs, v.Score, strs)
}

func (v *ClusterShuffleSegmentsView) Trigger() (view.CompactionView, string) {
	return v, "cluster_shuffle"
}

func (v *ClusterShuffleSegmentsView) GetTriggerID() int64 {
	if v == nil {
		return 0
	}
	return v.TriggerID
}

func (v *ClusterShuffleSegmentsView) ForceTrigger() (view.CompactionView, string) {
	return v, "cluster_shuffle_force"
}

func (v *ClusterShuffleSegmentsView) ForceTriggerAll() ([]view.CompactionView, string) {
	return []view.CompactionView{v}, "cluster_shuffle_force_all"
}
