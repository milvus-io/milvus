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

package analyze

import (
	"context"
	"math"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const maxPatrolSnapshotCache = 256

func (ai *AnalyzeInspector) runClusterStatsPatrol() {
	defer ai.wg.Done()
	interval := Params.DataCoordCfg.ClusterIndexRefreshPatrolInterval.GetAsDuration(time.Second)
	if interval <= 0 {
		interval = 60 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var turnoverCh <-chan struct{}
	if ai.mt != nil && ai.mt.ClusterTurnover() != nil {
		turnoverCh = ai.mt.ClusterTurnover().NotifyCh()
	}

	mlog.Info(ai.ctx, "cluster stats patrol started", mlog.Duration("interval", interval))
	for {
		select {
		case <-ai.ctx.Done():
			mlog.Info(ai.ctx, "cluster stats patrol stopped")
			return
		case <-ticker.C:
			ai.patrolOnce(ai.ctx)
		case <-turnoverCh:
			ai.patrolOnce(ai.ctx)
		case <-ai.wakeCh:
			ai.patrolOnce(ai.ctx)
		}
	}
}

func (ai *AnalyzeInspector) patrolOnce(ctx context.Context) {
	if ai.mt == nil || ai.mt.DataViewManager == nil || ai.allocator == nil || ai.analyzeMeta == nil {
		return
	}
	// Step 1: Reconcile any finished or failed RefreshStats / MeasureClusterScore tasks first.
	ai.reconcileCompletedStatsTasks(ctx)

	// Step 2: Drain dirty notification set (watermark itself is inspected per scope below).
	if tracker := ai.mt.ClusterTurnover(); tracker != nil {
		_ = tracker.DrainDirtyScopes()
	}

	// Step 3: Patrol every collection's DataView for Vector Cluster Index scopes.
	collections := ai.mt.CollectionsForPreparation(ctx)
	for _, coll := range collections {
		if ctx.Err() != nil {
			return
		}
		if coll == nil || coll.IsExternal() || coll.Schema == nil {
			continue
		}
		lease, err := ai.mt.DataViewManager.Latest(ctx, coll.ID)
		if err != nil || lease == nil {
			continue
		}
		dv := lease.DataView()
		if dv != nil {
			for _, shard := range dv.GetShards() {
				for _, part := range shard.GetPartitions() {
					for _, ref := range part.GetClusterStats() {
						if ctx.Err() != nil {
							lease.Deref()
							return
						}
						ai.evaluateScope(ctx, coll, part.GetSegmentIds(), ref)
					}
				}
			}
		}
		lease.Deref()
	}
}

func (ai *AnalyzeInspector) reconcileCompletedStatsTasks(ctx context.Context) {
	tasks := ai.analyzeMeta.GetAllTasks()
	for _, t := range tasks {
		mode := t.GetMode()
		if mode != clusteringpb.AnalyzeMode_RefreshStats && mode != clusteringpb.AnalyzeMode_MeasureClusterScore {
			continue
		}
		if t.GetState() != indexpb.JobState_JobStateFinished && t.GetState() != indexpb.JobState_JobStateFailed {
			continue
		}
		ai.reconcileOneStatsTask(ctx, t)
	}
}

func (ai *AnalyzeInspector) reconcileOneStatsTask(ctx context.Context, t *indexpb.AnalyzeTask) {
	scope := t.GetExpectedSnapshot().GetScope()
	if scope == nil {
		scope = &clusteringpb.ClusterScope{
			CollectionId: t.GetCollectionID(),
			PartitionId:  t.GetPartitionID(),
			Channel:      t.GetChannel(),
			FieldId:      t.GetFieldID(),
		}
	}
	scopeKey := meta.MakeClusterScopeKey(scope)

	if t.GetState() == indexpb.JobState_JobStateFinished {
		switch t.GetMode() {
		case clusteringpb.AnalyzeMode_RefreshStats:
			if pub := t.GetPublishedSnapshot(); pub != nil {
				if err := ai.mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, t.GetExpectedSnapshot(), pub); err != nil {
					mlog.Info(ctx, "RefreshStats CAS publish skipped (concurrent snapshot change)",
						mlog.Int64("taskID", t.GetTaskID()),
						mlog.Int64("expectedVer", t.GetExpectedSnapshot().GetVersion()),
						mlog.Int64("publishedVer", pub.GetVersion()),
						mlog.Err(err))
				} else {
					mlog.Info(ctx, "RefreshStats CAS published new snapshot",
						mlog.Int64("taskID", t.GetTaskID()),
						mlog.Int64("version", pub.GetVersion()),
						mlog.Bool("centroidsUpdated", t.GetCentroidsUpdated()),
						mlog.Int64s("driftedGroupIDs", t.GetDriftedGroupIds()))
				}
			}
			if tracker := ai.mt.ClusterTurnover(); tracker != nil {
				tracker.ClearTurnover(scope, t.GetChangedGroupIds())
			}
			ai.patrolMu.Lock()
			ai.lastRefreshAt[scopeKey] = time.Now()
			if t.GetCentroidsUpdated() && len(t.GetDriftedGroupIds()) > 0 {
				pending := ai.pendingDriftGroups[scopeKey]
				if pending == nil {
					pending = make(map[int64]struct{}, len(t.GetDriftedGroupIds()))
					ai.pendingDriftGroups[scopeKey] = pending
				}
				for _, gid := range t.GetDriftedGroupIds() {
					pending[gid] = struct{}{}
				}
			}
			ai.patrolMu.Unlock()

		case clusteringpb.AnalyzeMode_MeasureClusterScore:
			if len(t.GetGroupScores()) > 0 {
				health := ai.mt.GetClusterGroupHealth(scope)
				if health == nil {
					health = &clusteringpb.ClusterGroupHealth{
						Scope:       proto.Clone(scope).(*clusteringpb.ClusterScope),
						GroupScores: make(map[int64]float64, len(t.GetGroupScores())),
					}
				}
				if health.GroupScores == nil {
					health.GroupScores = make(map[int64]float64, len(t.GetGroupScores()))
				}
				for gid, score := range t.GetGroupScores() {
					health.GroupScores[gid] = score
				}
				centroidsVer := t.GetExpectedSnapshot().GetVersion()
				topoVer := clusterutil.EffectiveRefTopologyVersion(t.GetExpectedSnapshot())
				if snap, err := ai.loadSnapshot(ctx, t.GetExpectedSnapshot()); err == nil && snap != nil {
					centroidsVer = clusterutil.EffectiveCentroidsVersion(snap.Metadata())
					topoVer = clusterutil.EffectiveTopologyVersion(snap.Metadata())
				}
				health.TopologyVersion = topoVer
				health.CentroidsVersion = centroidsVer
				health.LastScoreTs = time.Now().Unix()
				if err := ai.mt.UpdateClusterGroupHealth(ctx, health); err != nil {
					mlog.Warn(ctx, "failed to persist ClusterGroupHealth", mlog.Int64("taskID", t.GetTaskID()), mlog.Err(err))
					return // retry next patrol tick
				}
				mlog.Info(ctx, "MeasureClusterScore updated ClusterGroupHealth",
					mlog.Int64("taskID", t.GetTaskID()),
					mlog.Int64("centroidsVersion", centroidsVer),
					mlog.Int("measuredGroups", len(t.GetGroupScores())))
			}
			ai.patrolMu.Lock()
			ai.lastScoreAt[scopeKey] = time.Now()
			if pending := ai.pendingDriftGroups[scopeKey]; pending != nil {
				for _, gid := range t.GetChangedGroupIds() {
					delete(pending, gid)
				}
				for gid := range t.GetGroupScores() {
					delete(pending, gid)
				}
				if len(pending) == 0 {
					delete(ai.pendingDriftGroups, scopeKey)
				}
			}
			ai.patrolMu.Unlock()
		}
	} else {
		mlog.Warn(ctx, "background cluster stats task failed; releasing pin",
			mlog.Int64("taskID", t.GetTaskID()),
			mlog.String("mode", t.GetMode().String()),
			mlog.String("reason", t.GetFailReason()))
	}

	if err := ai.analyzeMeta.DropTerminalClusterTask(ctx, t.GetTaskID(), t.GetMode(), scope); err != nil {
		mlog.Warn(ctx, "failed to drop terminal cluster stats task", mlog.Int64("taskID", t.GetTaskID()), mlog.Err(err))
	}
}

func (ai *AnalyzeInspector) hasExclusiveCompactionOwner(scope *clusteringpb.ClusterScope) bool {
	for _, owner := range ai.mt.ActiveClusterCompactionOwners() {
		if owner.PartitionID == scope.GetPartitionId() && owner.Channel == scope.GetChannel() {
			return true
		}
	}
	return false
}

func (ai *AnalyzeInspector) hasActiveStatsTask(scope *clusteringpb.ClusterScope, mode clusteringpb.AnalyzeMode) bool {
	for _, t := range ai.analyzeMeta.GetAllTasks() {
		if t.GetMode() != mode {
			continue
		}
		if t.GetCollectionID() == scope.GetCollectionId() &&
			t.GetPartitionID() == scope.GetPartitionId() &&
			t.GetFieldID() == scope.GetFieldId() &&
			(t.GetChannel() == "" || t.GetChannel() == scope.GetChannel()) {
			return true
		}
	}
	return false
}

func (ai *AnalyzeInspector) loadSnapshot(ctx context.Context, ref *clusteringpb.ClusterSnapshotRef) (*clusterutil.Snapshot, error) {
	if ref == nil || ref.GetPath() == "" {
		return nil, nil
	}
	ai.patrolMu.Lock()
	if snap, ok := ai.snapshotCache[ref.GetPath()]; ok {
		ai.patrolMu.Unlock()
		return snap, nil
	}
	ai.patrolMu.Unlock()

	if ai.mt.ChunkManager == nil {
		return nil, nil
	}
	raw, err := ai.mt.ChunkManager.Read(ctx, ref.GetPath())
	if err != nil {
		return nil, err
	}
	snap, err := clusterutil.UnmarshalSnapshot(raw)
	if err != nil {
		return nil, err
	}
	ai.patrolMu.Lock()
	if len(ai.snapshotCache) >= maxPatrolSnapshotCache {
		clear(ai.snapshotCache)
	}
	ai.snapshotCache[ref.GetPath()] = snap
	ai.patrolMu.Unlock()
	return snap, nil
}

func deltalogRowsOf(seg *meta.SegmentInfo) int64 {
	if seg == nil {
		return 0
	}
	var rows int64
	for _, fb := range seg.GetDeltalogs() {
		for _, bl := range fb.GetBinlogs() {
			rows += bl.GetEntriesNum()
		}
	}
	return rows
}

func (ai *AnalyzeInspector) evaluateScope(
	ctx context.Context,
	coll *meta.CollectionInfo,
	partSegIDs []int64,
	ref *clusteringpb.ClusterSnapshotRef,
) {
	scope := ref.GetScope()
	if scope == nil || ai.hasExclusiveCompactionOwner(scope) {
		return
	}
	snap, err := ai.loadSnapshot(ctx, ref)
	if err != nil || snap == nil {
		return
	}
	md := snap.Metadata()
	// Scalar Cluster Index does NOT run RefreshStats or MeasureClusterScore.
	if !clusterutil.IsVectorSnapshot(md) {
		return
	}
	vec := md.GetVector()
	field := typeutil.GetFieldByID(coll.Schema, scope.GetFieldId())
	if field == nil || !clusterutil.IsVectorClusterDataType(field.GetDataType()) {
		return
	}

	// Partition live L2 segments belonging to this scope by group_id.
	l2ByGroup := make(map[int64][]*meta.SegmentInfo)
	estLiveByGroup := make(map[int64]int64)
	for _, segID := range partSegIDs {
		seg := ai.mt.GetHealthySegment(ctx, segID)
		if seg == nil || seg.GetLevel() != datapb.SegmentLevel_L2 || seg.GetClusterFieldId() != scope.GetFieldId() || seg.GetClusterGroupId() <= 0 {
			continue
		}
		gid := seg.GetClusterGroupId()
		l2ByGroup[gid] = append(l2ByGroup[gid], seg)
		estLive := seg.GetNumOfRows() - deltalogRowsOf(seg)
		if estLive < 0 {
			estLive = 0
		}
		estLiveByGroup[gid] += estLive
	}

	// 1. Evaluate RefreshStats trigger (independent single-flight).
	if !ai.hasActiveStatsTask(scope, clusteringpb.AnalyzeMode_RefreshStats) {
		ai.maybeScheduleRefreshStats(ctx, coll, field, scope, ref, md, vec, l2ByGroup, estLiveByGroup)
	}

	// 2. Evaluate MeasureClusterScore trigger (independent single-flight).
	if !ai.hasActiveStatsTask(scope, clusteringpb.AnalyzeMode_MeasureClusterScore) {
		ai.maybeScheduleMeasureClusterScore(ctx, coll, field, scope, ref, md, vec, l2ByGroup)
	}
}

func (ai *AnalyzeInspector) maybeScheduleRefreshStats(
	ctx context.Context,
	coll *meta.CollectionInfo,
	field *schemapb.FieldSchema,
	scope *clusteringpb.ClusterScope,
	ref *clusteringpb.ClusterSnapshotRef,
	md *clusteringpb.ClusterStatsSnapshot,
	vec *clusteringpb.VectorClusterSpec,
	l2ByGroup map[int64][]*meta.SegmentInfo,
	estLiveByGroup map[int64]int64,
) {
	scopeKey := meta.MakeClusterScopeKey(scope)
	minCooldown := Params.DataCoordCfg.ClusterIndexRefreshMinCooldown.GetAsDuration(time.Second)
	periodicInterval := Params.DataCoordCfg.ClusterIndexRefreshPeriodicInterval.GetAsDuration(time.Second)
	globalRatio := Params.DataCoordCfg.ClusterIndexRefreshGlobalRatio.GetAsFloat()
	groupRatio := Params.DataCoordCfg.ClusterIndexRefreshGroupRatio.GetAsFloat()

	ai.patrolMu.Lock()
	lastRefresh := ai.lastRefreshAt[scopeKey]
	ai.patrolMu.Unlock()
	if !lastRefresh.IsZero() && minCooldown > 0 && time.Since(lastRefresh) < minCooldown {
		return
	}

	turnover := ai.mt.ClusterTurnover().PeekTurnover(scope)
	prevLiveMap := md.GetGroupLiveRows()

	// Collect all distinct groups known to the snapshot or live L2 segments.
	groupSet := make(map[int64]struct{}, len(prevLiveMap)+len(l2ByGroup))
	for _, gid := range vec.GetClusterGroupIds() {
		groupSet[gid] = struct{}{}
	}
	for gid := range prevLiveMap {
		groupSet[gid] = struct{}{}
	}
	for gid := range l2ByGroup {
		groupSet[gid] = struct{}{}
	}

	var changedGroups []int64
	var totalDelta, totalPrev int64
	hotspotTriggered := false

	for gid := range groupSet {
		prevLive := prevLiveMap[gid]
		nowEst := estLiveByGroup[gid]
		gt := turnover[gid]
		absDiff := nowEst - prevLive
		if absDiff < 0 {
			absDiff = -absDiff
		}
		delta := max(absDiff, gt.InRows+gt.DelRows)
		totalPrev += prevLive
		if delta > 0 {
			changedGroups = append(changedGroups, gid)
			totalDelta += delta
			denom := max(prevLive, int64(1))
			if groupRatio > 0 && float64(delta)/float64(denom) >= groupRatio {
				hotspotTriggered = true
			}
		}
	}
	if len(changedGroups) == 0 {
		return
	}
	slices.Sort(changedGroups)

	globalTriggered := (totalPrev == 0 && totalDelta > 0) ||
		(totalPrev > 0 && globalRatio > 0 && float64(totalDelta)/float64(totalPrev) >= globalRatio)
	periodicTriggered := !lastRefresh.IsZero() && periodicInterval > 0 && time.Since(lastRefresh) >= periodicInterval
	if !hotspotTriggered && !globalTriggered && !periodicTriggered {
		return
	}

	// Collect all live L2 segments belonging to changedGroups (GC Read Pin).
	segIDs := make([]int64, 0)
	for _, gid := range changedGroups {
		for _, seg := range l2ByGroup[gid] {
			segIDs = append(segIDs, seg.GetID())
		}
	}
	if len(segIDs) == 0 && totalPrev == 0 {
		return
	}
	slices.Sort(segIDs)

	taskID, err := ai.allocator.AllocID(ctx)
	if err != nil {
		mlog.Warn(ctx, "RefreshStats alloc taskID failed", mlog.Err(err))
		return
	}
	nextVer := taskID
	if nextVer <= ref.GetVersion() {
		nextVer = ref.GetVersion() + 1
	}
	candidate := &clusteringpb.ClusterSnapshotRef{
		Scope:           proto.Clone(scope).(*clusteringpb.ClusterScope),
		Version:         nextVer,
		Path:            metautil.BuildClusterStatsSnapshotPath(ai.mt.CompactionStorageRoot(), scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), nextVer),
		TopologyVersion: clusterutil.EffectiveTopologyVersion(md),
	}

	ttlDur, _ := common.GetCollectionTTL(coll.Properties)
	ttlFieldName := ""
	for _, pair := range coll.Schema.GetProperties() {
		if pair.GetKey() == common.CollectionTTLFieldKey {
			ttlFieldName = pair.GetValue()
			break
		}
	}
	ttlFieldID := int64(0)
	if ttlFieldName != "" {
		for _, f := range coll.Schema.GetFields() {
			if f.GetName() == ttlFieldName {
				ttlFieldID = f.GetFieldID()
				break
			}
		}
	}

	task := &indexpb.AnalyzeTask{
		CollectionID:         scope.GetCollectionId(),
		PartitionID:          scope.GetPartitionId(),
		FieldID:              scope.GetFieldId(),
		FieldName:            field.GetName(),
		FieldType:            field.GetDataType(),
		SegmentIDs:           segIDs,
		TaskID:               taskID,
		State:                indexpb.JobState_JobStateInit,
		Dim:                  vec.GetDim(),
		Mode:                 clusteringpb.AnalyzeMode_RefreshStats,
		ExpectedSnapshot:     proto.Clone(ref).(*clusteringpb.ClusterSnapshotRef),
		CandidateSnapshot:    candidate,
		NumClusters:          int64(len(vec.GetClusterIds())),
		MetricType:           vec.GetMetricType(),
		Channel:              scope.GetChannel(),
		ChangedGroupIds:      changedGroups,
		CollectionTtlSeconds: int64(ttlDur / time.Second),
		TtlFieldId:           ttlFieldID,
	}
	if err := ai.analyzeMeta.AddAnalyzeTask(task); err != nil {
		mlog.Warn(ctx, "failed to persist RefreshStats task", mlog.Int64("taskID", taskID), mlog.Err(err))
		return
	}
	at := NewAnalyzeTask(task, ai.mt, ai.analyzeMeta)
	at.SetOnComplete(func(_ *indexpb.AnalyzeTask) { ai.signalWake() })
	ai.scheduler.Enqueue(at)
	mlog.Info(ctx, "scheduled active RefreshStats task",
		mlog.Int64("taskID", taskID),
		mlog.FieldCollectionID(scope.GetCollectionId()),
		mlog.FieldPartitionID(scope.GetPartitionId()),
		mlog.Int("changedGroups", len(changedGroups)),
		mlog.Int("segments", len(segIDs)),
		mlog.Bool("hotspot", hotspotTriggered),
		mlog.Bool("global", globalTriggered),
		mlog.Bool("periodic", periodicTriggered))
}

func (ai *AnalyzeInspector) maybeScheduleMeasureClusterScore(
	ctx context.Context,
	coll *meta.CollectionInfo,
	field *schemapb.FieldSchema,
	scope *clusteringpb.ClusterScope,
	ref *clusteringpb.ClusterSnapshotRef,
	md *clusteringpb.ClusterStatsSnapshot,
	vec *clusteringpb.VectorClusterSpec,
	l2ByGroup map[int64][]*meta.SegmentInfo,
) {
	scopeKey := meta.MakeClusterScopeKey(scope)
	minCooldown := Params.DataCoordCfg.ClusterIndexScoreMinCooldown.GetAsDuration(time.Second)
	periodicInterval := Params.DataCoordCfg.ClusterIndexScorePeriodicInterval.GetAsDuration(time.Second)
	centroidsVer := clusterutil.EffectiveCentroidsVersion(md)

	ai.patrolMu.Lock()
	lastScore := ai.lastScoreAt[scopeKey]
	var pendingGroups []int64
	if pending := ai.pendingDriftGroups[scopeKey]; len(pending) > 0 {
		for gid := range pending {
			pendingGroups = append(pendingGroups, gid)
		}
	}
	ai.patrolMu.Unlock()

	if !lastScore.IsZero() && minCooldown > 0 && time.Since(lastScore) < minCooldown {
		return
	}

	var targetGroups []int64
	eventDriven := len(pendingGroups) > 0
	if eventDriven {
		targetGroups = pendingGroups
	} else {
		// Periodic fallback (e.g., 24h) or first-time score when centroids moved past health's measured version.
		health := ai.mt.GetClusterGroupHealth(scope)
		periodicDue := (lastScore.IsZero() && health != nil && health.GetCentroidsVersion() < centroidsVer) ||
			(!lastScore.IsZero() && periodicInterval > 0 && time.Since(lastScore) >= periodicInterval) ||
			(health == nil && centroidsVer > md.GetTopologyVersion())
		if !periodicDue {
			return
		}
		for gid := range l2ByGroup {
			targetGroups = append(targetGroups, gid)
		}
	}
	if len(targetGroups) == 0 {
		return
	}
	slices.Sort(targetGroups)

	// Filter out fresh segments (ClusterSnapshotVersion >= centroidsVer).
	var staleSegIDs []int64
	var measuredGroups []int64
	freshGroupScores := make(map[int64]float64)
	for _, gid := range targetGroups {
		segs := l2ByGroup[gid]
		if len(segs) == 0 {
			continue
		}
		var groupStale []int64
		for _, seg := range segs {
			if seg.GetClusterSnapshotVersion() < centroidsVer {
				groupStale = append(groupStale, seg.GetID())
			}
		}
		if len(groupStale) == 0 {
			// Every segment in this group was already assigned against >= centroidsVer!
			freshGroupScores[gid] = 1.0
			continue
		}
		measuredGroups = append(measuredGroups, gid)
		staleSegIDs = append(staleSegIDs, groupStale...)
	}

	// Fast-path: record 1.0 for groups whose segments are all already fresh.
	if len(freshGroupScores) > 0 {
		health := ai.mt.GetClusterGroupHealth(scope)
		if health == nil {
			health = &clusteringpb.ClusterGroupHealth{
				Scope:       proto.Clone(scope).(*clusteringpb.ClusterScope),
				GroupScores: make(map[int64]float64),
			}
		}
		if health.GroupScores == nil {
			health.GroupScores = make(map[int64]float64)
		}
		for gid, score := range freshGroupScores {
			health.GroupScores[gid] = score
		}
		health.TopologyVersion = clusterutil.EffectiveTopologyVersion(md)
		health.CentroidsVersion = centroidsVer
		health.LastScoreTs = time.Now().Unix()
		_ = ai.mt.UpdateClusterGroupHealth(ctx, health)
		ai.patrolMu.Lock()
		if pending := ai.pendingDriftGroups[scopeKey]; pending != nil {
			for gid := range freshGroupScores {
				delete(pending, gid)
			}
			if len(pending) == 0 {
				delete(ai.pendingDriftGroups, scopeKey)
			}
		}
		ai.patrolMu.Unlock()
	}

	if len(staleSegIDs) == 0 {
		ai.patrolMu.Lock()
		ai.lastScoreAt[scopeKey] = time.Now()
		ai.patrolMu.Unlock()
		return
	}
	slices.Sort(staleSegIDs)

	taskID, err := ai.allocator.AllocID(ctx)
	if err != nil {
		mlog.Warn(ctx, "MeasureClusterScore alloc taskID failed", mlog.Err(err))
		return
	}
	sampleRatio := Params.DataCoordCfg.ClusterIndexScoreSampleRatio.GetAsFloat()
	if sampleRatio <= 0 || math.IsNaN(sampleRatio) {
		sampleRatio = 0.01
	}

	task := &indexpb.AnalyzeTask{
		CollectionID:     scope.GetCollectionId(),
		PartitionID:      scope.GetPartitionId(),
		FieldID:          scope.GetFieldId(),
		FieldName:        field.GetName(),
		FieldType:        field.GetDataType(),
		SegmentIDs:       staleSegIDs,
		TaskID:           taskID,
		State:            indexpb.JobState_JobStateInit,
		Dim:              vec.GetDim(),
		Mode:             clusteringpb.AnalyzeMode_MeasureClusterScore,
		ExpectedSnapshot: proto.Clone(ref).(*clusteringpb.ClusterSnapshotRef),
		NumClusters:      int64(len(vec.GetClusterIds())),
		MetricType:       vec.GetMetricType(),
		Channel:          scope.GetChannel(),
		ChangedGroupIds:  measuredGroups,
		SampleRatio:      sampleRatio,
	}
	if err := ai.analyzeMeta.AddAnalyzeTask(task); err != nil {
		mlog.Warn(ctx, "failed to persist MeasureClusterScore task", mlog.Int64("taskID", taskID), mlog.Err(err))
		return
	}
	at := NewAnalyzeTask(task, ai.mt, ai.analyzeMeta)
	at.SetOnComplete(func(_ *indexpb.AnalyzeTask) { ai.signalWake() })
	ai.scheduler.Enqueue(at)
	mlog.Info(ctx, "scheduled MeasureClusterScore task",
		mlog.Int64("taskID", taskID),
		mlog.FieldCollectionID(scope.GetCollectionId()),
		mlog.FieldPartitionID(scope.GetPartitionId()),
		mlog.Int("groups", len(measuredGroups)),
		mlog.Int("segments", len(staleSegIDs)),
		mlog.Bool("eventDriven", eventDriven))
}
