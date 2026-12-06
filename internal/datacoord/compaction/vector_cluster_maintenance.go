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

package compaction

import (
	"cmp"
	"context"
	"encoding/binary"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	maxMaintenanceSnapshotCache = 256
	maxScoreGroupsPerTask       = 64
	defaultSpatialNeighborTopM  = 4
)

type observedSegStats struct {
	numRows   int64
	deltaRows int64
}

type scopeMaintenanceState struct {
	topologyVersion int64
	// Private two-frame segment observation (never persisted, never stored in
	// ClusterStatsSnapshot, zero cross-package callbacks) to detect balanced
	// insert==delete churn even after MixCompaction compacts away deltalogs.
	prevSegs     map[int64]map[int64]observedSegStats // groupID -> segID -> stats
	privateChurn map[int64]int64                      // groupID -> accumulated churn rows since last Refresh

	lastRefreshAt   time.Time
	lastScoreAt     time.Time
	movedCentroidsV int64              // CentroidsVersion that produced movedGroups
	movedGroups     map[int64]struct{} // priority hint for Tier-1 spatial neighbor scoring
}

type cachedGroupCentroids struct {
	dim       int
	metric    string
	groupIDs  []int64
	centroids [][]float32 // one normalized/raw mean vector per unique groupID
}

// vectorClusterMaintenanceController orchestrates the closed-loop Cluster Index maintenance
// inside CompactionTriggerManager:
//
//	Data change (DataView + SegmentMeta)
//	  -> RefreshStats (M-step: single steady-state writer to ClusterStatsSnapshot)
//	  -> MeasureClusterScore (read-only sensor: writes pure in-memory VectorClusterScoreCache)
//	  -> ClusterShuffleCompaction (E-step: L1 ingest + degraded L2 repair)
//
// Strict per-scope arbitration order:
//   - P0: Manual FullRebuild (exclusive; freezes Refresh / Score / Shuffle).
//   - P1: ClusterShuffle (up to N concurrent per scope; disjoint groups).
//   - P2: RefreshStats (single-flight; blocks Score while active so Score never probes stale centroids).
//   - P3: MeasureClusterScore (single-flight; runs only on unmeasured stale groups, prioritizing
//     moved groups and their spatial neighbors).
type vectorClusterMaintenanceController struct {
	mt               *meta.Meta
	allocator        allocator.Allocator
	analyzeMeta      *analyze.AnalyzeMeta
	analyzeScheduler globalTask.GlobalScheduler
	triggerShuffle   func(ctx context.Context, collectionID int64)

	mu              sync.Mutex
	scopes          map[meta.ClusterScopeKey]*scopeMaintenanceState
	snapshotCache   map[string]*clusterutil.Snapshot
	centroidCache   map[string]*cachedGroupCentroids
	wakeCh          chan struct{}
}

func newVectorClusterMaintenanceController(
	mt *meta.Meta,
	alloc allocator.Allocator,
	analyzeMeta *analyze.AnalyzeMeta,
	analyzeScheduler globalTask.GlobalScheduler,
	triggerShuffle func(ctx context.Context, collectionID int64),
) *vectorClusterMaintenanceController {
	return &vectorClusterMaintenanceController{
		mt:               mt,
		allocator:        alloc,
		analyzeMeta:      analyzeMeta,
		analyzeScheduler: analyzeScheduler,
		triggerShuffle:   triggerShuffle,
		scopes:           make(map[meta.ClusterScopeKey]*scopeMaintenanceState),
		snapshotCache:    make(map[string]*clusterutil.Snapshot),
		centroidCache:    make(map[string]*cachedGroupCentroids),
		wakeCh:           make(chan struct{}, 1),
	}
}

func (c *vectorClusterMaintenanceController) signalWake() {
	if c == nil {
		return
	}
	select {
	case c.wakeCh <- struct{}{}:
	default:
	}
}

func (c *vectorClusterMaintenanceController) wakeChan() <-chan struct{} {
	if c == nil {
		return nil
	}
	return c.wakeCh
}

func (c *vectorClusterMaintenanceController) stateLocked(key meta.ClusterScopeKey) *scopeMaintenanceState {
	st := c.scopes[key]
	if st == nil {
		st = &scopeMaintenanceState{
			prevSegs:     make(map[int64]map[int64]observedSegStats),
			privateChurn: make(map[int64]int64),
		}
		c.scopes[key] = st
	}
	return st
}

// runOnce reconciles finished RefreshStats/MeasureClusterScore tasks and evaluates
// every active Cluster Index scope in a single lightweight pass over DataView + SegmentMeta.
func (c *vectorClusterMaintenanceController) runOnce(ctx context.Context) {
	if c == nil || c.mt == nil || c.mt.DataViewManager == nil || c.allocator == nil || c.analyzeMeta == nil || c.analyzeScheduler == nil {
		return
	}

	// Step 1: Always reconcile finished/failed background stats tasks first so pins are
	// never leaked even if auto compaction is dynamically toggled off.
	collectionsToShuffle := c.reconcileCompletedStatsTasks(ctx)

	autoEnabled := Params.DataCoordCfg.EnableAutoCompaction.GetAsBool() &&
		Params.DataCoordCfg.ClusteringCompactionEnable.GetAsBool() &&
		Params.DataCoordCfg.ClusteringCompactionAutoEnable.GetAsBool()
	if !autoEnabled {
		return
	}

	// Step 2: Single pass over collections that hold a published ClusterStatsSnapshot.
	collections := c.mt.CollectionsForPreparation(ctx)
	for _, coll := range collections {
		if ctx.Err() != nil {
			return
		}
		if coll == nil || coll.IsExternal() || coll.Schema == nil {
			continue
		}
		lease, err := c.mt.DataViewManager.Latest(ctx, coll.ID)
		if err != nil || lease == nil {
			continue
		}
		dv := lease.DataView()
		hasClusterScope := false
		if dv != nil {
			for _, shard := range dv.GetShards() {
				for _, part := range shard.GetPartitions() {
					for _, ref := range part.GetClusterStats() {
						if ctx.Err() != nil {
							lease.Deref()
							return
						}
						hasClusterScope = true
						c.evaluateScope(ctx, coll, part.GetSegmentIds(), ref)
					}
				}
			}
		}
		lease.Deref()

		if hasClusterScope {
			collectionsToShuffle[coll.ID] = struct{}{}
		}
	}

	// Step 3: Trigger steady-state ClusterShuffle (L1 ingest + degraded L2 repair) immediately
	// at maintenance cadence without waiting for the 600s legacy scalar clustering ticker.
	if c.triggerShuffle != nil && len(collectionsToShuffle) > 0 {
		ids := make([]int64, 0, len(collectionsToShuffle))
		for cid := range collectionsToShuffle {
			ids = append(ids, cid)
		}
		slices.Sort(ids)
		for _, cid := range ids {
			if ctx.Err() != nil {
				return
			}
			c.triggerShuffle(ctx, cid)
		}
	}
}

func (c *vectorClusterMaintenanceController) reconcileCompletedStatsTasks(ctx context.Context) map[int64]struct{} {
	collectionsToShuffle := make(map[int64]struct{})
	tasks := c.analyzeMeta.GetAllTasks()
	for _, t := range tasks {
		mode := t.GetMode()
		if mode != clusteringpb.AnalyzeMode_VectorClusterRefresh && mode != clusteringpb.AnalyzeMode_VectorClusterScore {
			continue
		}
		if t.GetState() != indexpb.JobState_JobStateFinished && t.GetState() != indexpb.JobState_JobStateFailed {
			continue
		}
		if needShuffle := c.reconcileOneStatsTask(ctx, t); needShuffle {
			collectionsToShuffle[t.GetCollectionID()] = struct{}{}
		}
	}
	return collectionsToShuffle
}

func (c *vectorClusterMaintenanceController) reconcileOneStatsTask(ctx context.Context, t *indexpb.AnalyzeTask) bool {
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
	needImmediateShuffle := false

	if t.GetState() == indexpb.JobState_JobStateFinished {
		switch t.GetMode() {
		case clusteringpb.AnalyzeMode_VectorClusterRefresh:
			publishedOK := false
			if pub := t.GetPublishedSnapshot(); pub != nil {
				if err := c.mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, t.GetExpectedSnapshot(), pub); err != nil {
					mlog.Info(ctx, "RefreshStats CAS publish skipped (concurrent snapshot change)",
						mlog.Int64("taskID", t.GetTaskID()),
						mlog.Int64("expectedVer", t.GetExpectedSnapshot().GetVersion()),
						mlog.Int64("publishedVer", pub.GetVersion()),
						mlog.Err(err))
				} else {
					publishedOK = true
					mlog.Info(ctx, "RefreshStats CAS published new snapshot",
						mlog.Int64("taskID", t.GetTaskID()),
						mlog.Int64("version", pub.GetVersion()),
						mlog.Bool("centroidsUpdated", t.GetCentroidsUpdated()),
						mlog.Int64s("driftedGroupIDs", t.GetDriftedGroupIds()))
				}
			}
			c.mu.Lock()
			st := c.stateLocked(scopeKey)
			st.lastRefreshAt = time.Now()
			for _, gid := range t.GetChangedGroupIds() {
				delete(st.privateChurn, gid)
			}
			if publishedOK && t.GetCentroidsUpdated() && t.GetPublishedSnapshot() != nil {
				st.movedCentroidsV = t.GetPublishedSnapshot().GetVersion()
				if len(t.GetDriftedGroupIds()) > 0 {
					st.movedGroups = make(map[int64]struct{}, len(t.GetDriftedGroupIds()))
					for _, gid := range t.GetDriftedGroupIds() {
						st.movedGroups[gid] = struct{}{}
					}
				} else {
					// Centroids moved across changedGroups; prioritize them + their neighbors.
					st.movedGroups = make(map[int64]struct{}, len(t.GetChangedGroupIds()))
					for _, gid := range t.GetChangedGroupIds() {
						st.movedGroups[gid] = struct{}{}
					}
				}
			}
			c.mu.Unlock()
			if publishedOK && t.GetCentroidsUpdated() {
				c.signalWake()
			}

		case clusteringpb.AnalyzeMode_VectorClusterScore:
			if len(t.GetGroupScores()) > 0 {
				centroidsVer := t.GetExpectedSnapshot().GetVersion()
				topoVer := clusterutil.EffectiveRefTopologyVersion(t.GetExpectedSnapshot())
				if snap, err := c.loadSnapshot(ctx, t.GetExpectedSnapshot()); err == nil && snap != nil {
					centroidsVer = clusterutil.EffectiveCentroidsVersion(snap.Metadata())
					topoVer = clusterutil.EffectiveTopologyVersion(snap.Metadata())
				}
				c.mt.UpdateClusterGroupScores(scope, topoVer, centroidsVer, t.GetGroupScores())

				threshold := Params.DataCoordCfg.ClusterIndexVectorScoreThreshold.GetAsFloat()
				degraded := 0
				for _, score := range t.GetGroupScores() {
					if score < threshold {
						degraded++
					}
				}
				if degraded > 0 {
					needImmediateShuffle = true
				}
				mlog.Info(ctx, "MeasureClusterScore updated in-memory score cache",
					mlog.Int64("taskID", t.GetTaskID()),
					mlog.Int64("centroidsVersion", centroidsVer),
					mlog.Int("measuredGroups", len(t.GetGroupScores())),
					mlog.Int("degradedGroups", degraded))
			}
			c.mu.Lock()
			st := c.stateLocked(scopeKey)
			st.lastScoreAt = time.Now()
			c.mu.Unlock()
		}
	} else {
		mlog.Warn(ctx, "background cluster stats task failed; releasing pin",
			mlog.Int64("taskID", t.GetTaskID()),
			mlog.String("mode", t.GetMode().String()),
			mlog.String("reason", t.GetFailReason()))
	}

	if err := c.analyzeMeta.DropTerminalClusterTask(ctx, t.GetTaskID(), t.GetMode(), scope); err != nil {
		mlog.Warn(ctx, "failed to drop terminal cluster stats task", mlog.Int64("taskID", t.GetTaskID()), mlog.Err(err))
	}
	return needImmediateShuffle
}

func (c *vectorClusterMaintenanceController) hasExclusiveCompactionOwner(scope *clusteringpb.ClusterScope) bool {
	for _, owner := range c.mt.ActiveClusterCompactionOwners() {
		if owner.PartitionID == scope.GetPartitionId() && owner.Channel == scope.GetChannel() {
			return true
		}
	}
	return false
}

func (c *vectorClusterMaintenanceController) hasActiveStatsTask(scope *clusteringpb.ClusterScope, mode clusteringpb.AnalyzeMode) bool {
	for _, t := range c.analyzeMeta.GetAllTasks() {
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

func (c *vectorClusterMaintenanceController) loadSnapshot(ctx context.Context, ref *clusteringpb.ClusterSnapshotRef) (*clusterutil.Snapshot, error) {
	if ref == nil || ref.GetPath() == "" {
		return nil, nil
	}
	c.mu.Lock()
	if snap, ok := c.snapshotCache[ref.GetPath()]; ok {
		c.mu.Unlock()
		return snap, nil
	}
	c.mu.Unlock()

	if c.mt.ChunkManager == nil {
		return nil, nil
	}
	raw, err := c.mt.ChunkManager.Read(ctx, ref.GetPath())
	if err != nil {
		return nil, err
	}
	snap, err := clusterutil.UnmarshalSnapshot(raw)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if len(c.snapshotCache) >= maxMaintenanceSnapshotCache {
		clear(c.snapshotCache)
	}
	c.snapshotCache[ref.GetPath()] = snap
	c.mu.Unlock()
	return snap, nil
}

// updatePrivateChurn diffs current L2 segment membership against the controller's
// private previous observation to capture balanced insert==delete churn without
// storing segment IDs in ClusterStatsSnapshot or injecting cross-package callbacks.
//
// Invariant: pure intra-group MixCompaction (replacing segments with identical total
// estLive) adds zero churn, and L0 deltalog increments are counted once (not again
// when MixCompaction physically strips the deltalogs).
func (c *vectorClusterMaintenanceController) updatePrivateChurn(
	scopeKey meta.ClusterScopeKey,
	topoVer int64,
	l2ByGroup map[int64][]*meta.SegmentInfo,
) map[int64]int64 {
	c.mu.Lock()
	defer c.mu.Unlock()

	st := c.stateLocked(scopeKey)
	if st.topologyVersion != topoVer {
		st.topologyVersion = topoVer
		st.prevSegs = make(map[int64]map[int64]observedSegStats, len(l2ByGroup))
		st.privateChurn = make(map[int64]int64)
		st.movedGroups = nil
		st.movedCentroidsV = 0
		for gid, segs := range l2ByGroup {
			cur := make(map[int64]observedSegStats, len(segs))
			for _, s := range segs {
				cur[s.GetID()] = observedSegStats{
					numRows:   s.GetNumOfRows(),
					deltaRows: meta.SegmentDeltalogRows(s),
				}
			}
			st.prevSegs[gid] = cur
		}
		return nil
	}

	// Collect all groups present in either previous or current frame.
	seenGroups := make(map[int64]struct{}, len(st.prevSegs)+len(l2ByGroup))
	for gid := range st.prevSegs {
		seenGroups[gid] = struct{}{}
	}
	for gid := range l2ByGroup {
		seenGroups[gid] = struct{}{}
	}

	for gid := range seenGroups {
		prevMap := st.prevSegs[gid]
		segs := l2ByGroup[gid]
		curMap := make(map[int64]observedSegStats, len(segs))
		for _, s := range segs {
			curMap[s.GetID()] = observedSegStats{
				numRows:   s.GetNumOfRows(),
				deltaRows: meta.SegmentDeltalogRows(s),
			}
		}

		var addedCount, retiredCount int
		var addedRows, addedEstLive, retiredEstLive int64
		for segID, cur := range curMap {
			if prev, existed := prevMap[segID]; existed {
				if cur.deltaRows > prev.deltaRows {
					st.privateChurn[gid] += cur.deltaRows - prev.deltaRows
				}
			} else {
				addedCount++
				addedRows += cur.numRows
				addedEstLive += max(int64(0), cur.numRows-cur.deltaRows)
			}
		}
		for segID, prev := range prevMap {
			if _, stillPresent := curMap[segID]; !stillPresent {
				retiredCount++
				retiredEstLive += max(int64(0), prev.numRows-prev.deltaRows)
			}
		}

		if addedCount > 0 && retiredCount == 0 {
			// Pure inflow (L1->L2 or Repair Shuffle adding new segments to this group).
			st.privateChurn[gid] += addedRows
		} else if addedCount == 0 && retiredCount > 0 {
			// Pure outflow (segments dropped or repaired out of this group).
			st.privateChurn[gid] += retiredEstLive
		} else if addedCount > 0 && retiredCount > 0 {
			// Replacement: pure intra-group MixCompaction preserves estLive (diff == 0),
			// while TTL physical purge or Repair Shuffle changes estLive.
			diff := addedEstLive - retiredEstLive
			if diff < 0 {
				diff = -diff
			}
			if diff > 0 {
				st.privateChurn[gid] += diff
			}
		}

		if len(curMap) == 0 {
			delete(st.prevSegs, gid)
		} else {
			st.prevSegs[gid] = curMap
		}
	}

	if len(st.privateChurn) == 0 {
		return nil
	}
	out := make(map[int64]int64, len(st.privateChurn))
	for gid, v := range st.privateChurn {
		out[gid] = v
	}
	return out
}

func (c *vectorClusterMaintenanceController) evaluateScope(
	ctx context.Context,
	coll *meta.CollectionInfo,
	partSegIDs []int64,
	ref *clusteringpb.ClusterSnapshotRef,
) {
	scope := ref.GetScope()
	// P0 gate: exclusive FullRebuild freezes Refresh and Score on this scope.
	if scope == nil || c.hasExclusiveCompactionOwner(scope) {
		return
	}
	snap, err := c.loadSnapshot(ctx, ref)
	if err != nil || snap == nil {
		return
	}
	md := snap.Metadata()
	// Scalar Cluster Index uses exact range boundaries and does not run RefreshStats or Score.
	if !clusterutil.IsVectorSnapshot(md) {
		return
	}
	vec := md.GetVector()
	field := typeutil.GetFieldByID(coll.Schema, scope.GetFieldId())
	if field == nil || !clusterutil.IsVectorClusterDataType(field.GetDataType()) {
		return
	}

	topoVer := clusterutil.EffectiveTopologyVersion(md)
	l2ByGroup := make(map[int64][]*meta.SegmentInfo)
	estLiveByGroup := make(map[int64]int64)
	deltalogByGroup := make(map[int64]int64)
	for _, segID := range partSegIDs {
		seg := c.mt.GetHealthySegment(ctx, segID)
		if seg == nil || seg.GetLevel() != datapb.SegmentLevel_L2 || seg.GetClusterGroupId() <= 0 {
			continue
		}
		gid := seg.GetClusterGroupId()
		l2ByGroup[gid] = append(l2ByGroup[gid], seg)
		deltaRows := meta.SegmentDeltalogRows(seg)
		deltalogByGroup[gid] += deltaRows
		estLiveByGroup[gid] += max(int64(0), seg.GetNumOfRows()-deltaRows)
	}

	scopeKey := meta.MakeClusterScopeKey(scope)
	privateChurn := c.updatePrivateChurn(scopeKey, topoVer, l2ByGroup)

	// P2 gate: RefreshStats takes strict precedence over MeasureClusterScore.
	// Never start Score while RefreshStats is active (centroids are about to change).
	if c.hasActiveStatsTask(scope, clusteringpb.AnalyzeMode_VectorClusterRefresh) {
		return
	}
	if c.maybeScheduleRefreshStats(ctx, coll, field, scope, ref, md, vec, l2ByGroup, estLiveByGroup, deltalogByGroup, privateChurn) {
		return
	}

	// P3 gate: MeasureClusterScore runs only when no Rebuild/Refresh is active and
	// at least one group has stale segments unmeasured at the current CentroidsVersion.
	if !c.hasActiveStatsTask(scope, clusteringpb.AnalyzeMode_VectorClusterScore) {
		c.maybeScheduleMeasureClusterScore(ctx, field, scope, ref, md, vec, l2ByGroup)
	}
}

func (c *vectorClusterMaintenanceController) maybeScheduleRefreshStats(
	ctx context.Context,
	coll *meta.CollectionInfo,
	field *schemapb.FieldSchema,
	scope *clusteringpb.ClusterScope,
	ref *clusteringpb.ClusterSnapshotRef,
	md *clusteringpb.ClusterStatsSnapshot,
	vec *clusteringpb.VectorClusterSpec,
	l2ByGroup map[int64][]*meta.SegmentInfo,
	estLiveByGroup map[int64]int64,
	deltalogByGroup map[int64]int64,
	privateChurn map[int64]int64,
) bool {
	scopeKey := meta.MakeClusterScopeKey(scope)
	minCooldown := Params.DataCoordCfg.ClusterIndexVectorRefreshMinCooldown.GetAsDuration(time.Second)
	periodicInterval := Params.DataCoordCfg.ClusterIndexVectorRefreshPeriodicInterval.GetAsDuration(time.Second)
	globalRatio := Params.DataCoordCfg.ClusterIndexVectorRefreshGlobalRatio.GetAsFloat()
	groupRatio := Params.DataCoordCfg.ClusterIndexVectorRefreshGroupRatio.GetAsFloat()

	c.mu.Lock()
	lastRefresh := c.stateLocked(scopeKey).lastRefreshAt
	c.mu.Unlock()
	if !lastRefresh.IsZero() && minCooldown > 0 && time.Since(lastRefresh) < minCooldown {
		return false
	}

	ttlDur, _ := common.GetCollectionTTL(coll.Properties)
	ttlFieldID := resolveTTLFieldID(coll.Schema)
	hasTTL := ttlDur > 0 || ttlFieldID > 0

	prevLiveMap := md.GetGroupLiveRows()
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
		absDiff := nowEst - prevLive
		if absDiff < 0 {
			absDiff = -absDiff
		}
		// Stateless core: max(|estLive - baseLive|, deltalogRows) + patrol-private churn diff.
		delta := max(absDiff, max(deltalogByGroup[gid], privateChurn[gid]))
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

	globalTriggered := (totalPrev == 0 && totalDelta > 0) ||
		(totalPrev > 0 && globalRatio > 0 && float64(totalDelta)/float64(totalPrev) >= globalRatio)
	ttlPeriodicTriggered := hasTTL && !lastRefresh.IsZero() && periodicInterval > 0 && time.Since(lastRefresh) >= periodicInterval
	if ttlPeriodicTriggered && len(changedGroups) == 0 {
		for gid := range l2ByGroup {
			changedGroups = append(changedGroups, gid)
		}
	}
	if len(changedGroups) == 0 || (!hotspotTriggered && !globalTriggered && !ttlPeriodicTriggered) {
		return false
	}
	slices.Sort(changedGroups)

	segIDs := make([]int64, 0)
	for _, gid := range changedGroups {
		for _, seg := range l2ByGroup[gid] {
			segIDs = append(segIDs, seg.GetID())
		}
	}
	if len(segIDs) == 0 && totalPrev == 0 {
		return false
	}
	slices.Sort(segIDs)

	taskID, err := c.allocator.AllocID(ctx)
	if err != nil {
		mlog.Warn(ctx, "RefreshStats alloc taskID failed", mlog.Err(err))
		return false
	}
	nextVer := taskID
	if nextVer <= ref.GetVersion() {
		nextVer = ref.GetVersion() + 1
	}
	candidate := &clusteringpb.ClusterSnapshotRef{
		Scope:           proto.Clone(scope).(*clusteringpb.ClusterScope),
		Version:         nextVer,
		Path:            metautil.BuildClusterStatsSnapshotPath(c.mt.CompactionStorageRoot(), scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), nextVer),
		TopologyVersion: clusterutil.EffectiveTopologyVersion(md),
	}

	task := &indexpb.AnalyzeTask{
		CollectionID:      scope.GetCollectionId(),
		PartitionID:       scope.GetPartitionId(),
		FieldID:           scope.GetFieldId(),
		FieldName:         field.GetName(),
		FieldType:         field.GetDataType(),
		SegmentIDs:        segIDs,
		TaskID:            taskID,
		State:             indexpb.JobState_JobStateInit,
		Dim:               vec.GetDim(),
		Mode:              clusteringpb.AnalyzeMode_VectorClusterRefresh,
		ExpectedSnapshot:  proto.Clone(ref).(*clusteringpb.ClusterSnapshotRef),
		CandidateSnapshot: candidate,
		NumClusters:       int64(len(vec.GetClusterIds())),
		MetricType:        vec.GetMetricType(),
		Channel:           scope.GetChannel(),
		ChangedGroupIds:   changedGroups,
	}
	if err := c.analyzeMeta.AddAnalyzeTask(task); err != nil {
		mlog.Warn(ctx, "failed to persist RefreshStats task", mlog.Int64("taskID", taskID), mlog.Err(err))
		return false
	}
	at := analyze.NewAnalyzeTask(task, c.mt, c.analyzeMeta)
	at.SetOnComplete(func(_ *indexpb.AnalyzeTask) { c.signalWake() })
	c.analyzeScheduler.Enqueue(at)
	mlog.Info(ctx, "scheduled active RefreshStats task",
		mlog.Int64("taskID", taskID),
		mlog.FieldCollectionID(scope.GetCollectionId()),
		mlog.FieldPartitionID(scope.GetPartitionId()),
		mlog.Int("changedGroups", len(changedGroups)),
		mlog.Int("segments", len(segIDs)),
		mlog.Bool("hotspot", hotspotTriggered),
		mlog.Bool("global", globalTriggered),
		mlog.Bool("ttlPeriodic", ttlPeriodicTriggered))
	return true
}

func (c *vectorClusterMaintenanceController) maybeScheduleMeasureClusterScore(
	ctx context.Context,
	field *schemapb.FieldSchema,
	scope *clusteringpb.ClusterScope,
	ref *clusteringpb.ClusterSnapshotRef,
	md *clusteringpb.ClusterStatsSnapshot,
	vec *clusteringpb.VectorClusterSpec,
	l2ByGroup map[int64][]*meta.SegmentInfo,
) {
	scopeKey := meta.MakeClusterScopeKey(scope)
	minCooldown := Params.DataCoordCfg.ClusterIndexVectorScoreMinCooldown.GetAsDuration(time.Second)
	topoVer := clusterutil.EffectiveTopologyVersion(md)
	centroidsVer := clusterutil.EffectiveCentroidsVersion(md)

	// Pure version-driven candidate set U: groups with >=1 stale segment
	// (ClusterSnapshotVersion < centroidsVer) that have NOT yet been measured at
	// (topoVer, centroidsVer) in the in-memory VectorClusterScoreCache.
	staleByGroup := make(map[int64][]int64)
	for gid, segs := range l2ByGroup {
		if _, alreadyMeasured := c.mt.GetClusterGroupScore(scope, gid, topoVer, centroidsVer); alreadyMeasured {
			continue
		}
		var stale []int64
		for _, seg := range segs {
			if seg.GetClusterSnapshotVersion() < centroidsVer {
				stale = append(stale, seg.GetID())
			}
		}
		if len(stale) > 0 {
			staleByGroup[gid] = stale
		}
	}
	if len(staleByGroup) == 0 {
		return
	}

	c.mu.Lock()
	st := c.stateLocked(scopeKey)
	lastScore := st.lastScoreAt
	var movedHint map[int64]struct{}
	if st.movedCentroidsV == centroidsVer && len(st.movedGroups) > 0 {
		movedHint = make(map[int64]struct{}, len(st.movedGroups))
		for gid := range st.movedGroups {
			movedHint[gid] = struct{}{}
		}
	}
	c.mu.Unlock()
	if !lastScore.IsZero() && minCooldown > 0 && time.Since(lastScore) < minCooldown {
		return
	}

	// Tier-1 spatial neighbor prioritization: probe moved groups AND their top-M
	// nearest spatial neighbor groups first (catching cross-boundary drift on cold
	// neighbor groups whose own centroid did not move), then remaining stale groups.
	var tier1, tier2 []int64
	if len(movedHint) > 0 {
		prioritySet := c.expandSpatialNeighbors(ctx, md, movedHint, defaultSpatialNeighborTopM)
		for gid := range staleByGroup {
			if _, ok := prioritySet[gid]; ok {
				tier1 = append(tier1, gid)
			} else {
				tier2 = append(tier2, gid)
			}
		}
	} else {
		for gid := range staleByGroup {
			tier2 = append(tier2, gid)
		}
	}
	slices.Sort(tier1)
	slices.Sort(tier2)

	var targetGroups []int64
	if len(tier1) > 0 {
		targetGroups = tier1
	} else {
		targetGroups = tier2
	}
	if len(targetGroups) > maxScoreGroupsPerTask {
		targetGroups = targetGroups[:maxScoreGroupsPerTask]
	}

	staleSegIDs := make([]int64, 0)
	for _, gid := range targetGroups {
		staleSegIDs = append(staleSegIDs, staleByGroup[gid]...)
	}
	slices.Sort(staleSegIDs)

	taskID, err := c.allocator.AllocID(ctx)
	if err != nil {
		mlog.Warn(ctx, "MeasureClusterScore alloc taskID failed", mlog.Err(err))
		return
	}
	sampleRatio := Params.DataCoordCfg.ClusterIndexVectorScoreSampleRatio.GetAsFloat()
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
		Mode:             clusteringpb.AnalyzeMode_VectorClusterScore,
		ExpectedSnapshot: proto.Clone(ref).(*clusteringpb.ClusterSnapshotRef),
		NumClusters:      int64(len(vec.GetClusterIds())),
		MetricType:       vec.GetMetricType(),
		Channel:          scope.GetChannel(),
		ChangedGroupIds:  targetGroups,
		SampleRatio:      sampleRatio,
	}
	if err := c.analyzeMeta.AddAnalyzeTask(task); err != nil {
		mlog.Warn(ctx, "failed to persist MeasureClusterScore task", mlog.Int64("taskID", taskID), mlog.Err(err))
		return
	}
	at := analyze.NewAnalyzeTask(task, c.mt, c.analyzeMeta)
	at.SetOnComplete(func(_ *indexpb.AnalyzeTask) { c.signalWake() })
	c.analyzeScheduler.Enqueue(at)
	mlog.Info(ctx, "scheduled MeasureClusterScore task",
		mlog.Int64("taskID", taskID),
		mlog.FieldCollectionID(scope.GetCollectionId()),
		mlog.FieldPartitionID(scope.GetPartitionId()),
		mlog.Int("groups", len(targetGroups)),
		mlog.Int("segments", len(staleSegIDs)),
		mlog.Bool("tier1Priority", len(tier1) > 0))
}

// expandSpatialNeighbors returns movedGroups unioned with up to topM spatially nearest
// neighbor groups for each moved group, computed from the cached MCCN group centroids.
func (c *vectorClusterMaintenanceController) expandSpatialNeighbors(
	ctx context.Context,
	md *clusteringpb.ClusterStatsSnapshot,
	movedGroups map[int64]struct{},
	topM int,
) map[int64]struct{} {
	out := make(map[int64]struct{}, len(movedGroups)*(topM+1))
	for gid := range movedGroups {
		out[gid] = struct{}{}
	}
	if topM <= 0 || md == nil || md.GetVector() == nil {
		return out
	}
	gc := c.loadGroupCentroids(ctx, md)
	if gc == nil || len(gc.groupIDs) <= 1 {
		return out
	}
	for gid := range findSpatialNeighborGroups(gc, movedGroups, topM) {
		out[gid] = struct{}{}
	}
	return out
}

func (c *vectorClusterMaintenanceController) loadGroupCentroids(ctx context.Context, md *clusteringpb.ClusterStatsSnapshot) *cachedGroupCentroids {
	vec := md.GetVector()
	if vec == nil || vec.GetCentroidsFile() == "" || c.mt.ChunkManager == nil {
		return nil
	}
	path := vec.GetCentroidsFile()
	c.mu.Lock()
	if cached, ok := c.centroidCache[path]; ok {
		c.mu.Unlock()
		return cached
	}
	c.mu.Unlock()

	raw, err := c.mt.ChunkManager.Read(ctx, path)
	if err != nil {
		return nil
	}
	gc := decodeGroupCentroidsFromMCCN(raw, vec.GetClusterGroupIds(), vec.GetMetricType())
	if gc == nil {
		return nil
	}
	c.mu.Lock()
	if len(c.centroidCache) >= maxMaintenanceSnapshotCache {
		clear(c.centroidCache)
	}
	c.centroidCache[path] = gc
	c.mu.Unlock()
	return gc
}

// decodeGroupCentroidsFromMCCN decodes an MCCN centroids file and aggregates per-group
// representative mean centroids for lightweight spatial neighbor lookup in Go.
func decodeGroupCentroidsFromMCCN(raw []byte, clusterGroupIDs []int64, metricType string) *cachedGroupCentroids {
	hdr, payload, err := clusterutil.UnmarshalCentroidsMCCN(raw)
	if err != nil || hdr.Count <= 0 || hdr.Dim <= 0 || int(hdr.Count) > len(clusterGroupIDs) {
		return nil
	}
	dim := int(hdr.Dim)
	elemBytes := clusterutil.MCCNElementBytes(hdr.DataType)
	if elemBytes <= 0 {
		return nil
	}
	rowBytes := dim * elemBytes

	groupIdx := make(map[int64]int)
	var groupIDs []int64
	var sums [][]float32
	var counts []int

	for i := 0; i < int(hdr.Count); i++ {
		gid := clusterGroupIDs[i]
		if gid <= 0 {
			continue
		}
		idx, ok := groupIdx[gid]
		if !ok {
			idx = len(groupIDs)
			groupIdx[gid] = idx
			groupIDs = append(groupIDs, gid)
			sums = append(sums, make([]float32, dim))
			counts = append(counts, 0)
		}
		row := payload[i*rowBytes : (i+1)*rowBytes]
		acc := sums[idx]
		switch hdr.DataType {
		case schemapb.DataType_FloatVector:
			for d := 0; d < dim; d++ {
				acc[d] += math.Float32frombits(binary.LittleEndian.Uint32(row[d*4 : d*4+4]))
			}
		case schemapb.DataType_BFloat16Vector:
			for d := 0; d < dim; d++ {
				bits := uint32(binary.LittleEndian.Uint16(row[d*2:d*2+2])) << 16
				acc[d] += math.Float32frombits(bits)
			}
		case schemapb.DataType_Float16Vector:
			for d := 0; d < dim; d++ {
				acc[d] += float16ToFloat32(binary.LittleEndian.Uint16(row[d*2 : d*2+2]))
			}
		default:
			return nil
		}
		counts[idx]++
	}

	metric := strings.ToUpper(metricType)
	for i := range sums {
		if counts[i] > 1 {
			inv := float32(1.0 / float64(counts[i]))
			for d := range sums[i] {
				sums[i][d] *= inv
			}
		}
		if metric == "COSINE" {
			var norm float64
			for _, v := range sums[i] {
				norm += float64(v) * float64(v)
			}
			if norm > 0 {
				inv := float32(1.0 / math.Sqrt(norm))
				for d := range sums[i] {
					sums[i][d] *= inv
				}
			}
		}
	}

	return &cachedGroupCentroids{
		dim:       dim,
		metric:    metric,
		groupIDs:  groupIDs,
		centroids: sums,
	}
}

func findSpatialNeighborGroups(gc *cachedGroupCentroids, movedGroups map[int64]struct{}, topM int) map[int64]struct{} {
	neighbors := make(map[int64]struct{})
	if gc == nil || len(gc.groupIDs) <= 1 || topM <= 0 {
		return neighbors
	}
	type cand struct {
		gid  int64
		dist float64
	}
	for i, srcGID := range gc.groupIDs {
		if _, isMoved := movedGroups[srcGID]; !isMoved {
			continue
		}
		src := gc.centroids[i]
		cands := make([]cand, 0, len(gc.groupIDs)-1)
		for j, dstGID := range gc.groupIDs {
			if j == i {
				continue
			}
			dst := gc.centroids[j]
			var dist float64
			if gc.metric == "COSINE" {
				var dot float64
				for d := 0; d < gc.dim; d++ {
					dot += float64(src[d]) * float64(dst[d])
				}
				dist = 1.0 - dot
			} else {
				for d := 0; d < gc.dim; d++ {
					diff := float64(src[d]) - float64(dst[d])
					dist += diff * diff
				}
			}
			cands = append(cands, cand{gid: dstGID, dist: dist})
		}
		slices.SortFunc(cands, func(a, b cand) int {
			if c := cmp.Compare(a.dist, b.dist); c != 0 {
				return c
			}
			return cmp.Compare(a.gid, b.gid)
		})
		limit := min(topM, len(cands))
		for k := 0; k < limit; k++ {
			neighbors[cands[k].gid] = struct{}{}
		}
	}
	return neighbors
}

func float16ToFloat32(h uint16) float32 {
	sign := uint32(h>>15) << 31
	exp := uint32((h >> 10) & 0x1f)
	frac := uint32(h & 0x03ff)
	switch exp {
	case 0:
		if frac == 0 {
			return math.Float32frombits(sign)
		}
		// subnormal
		for (frac & 0x0400) == 0 {
			frac <<= 1
			exp--
		}
		exp++
		frac &= ^uint32(0x0400)
		return math.Float32frombits(sign | ((exp + 112) << 23) | (frac << 13))
	case 31:
		return math.Float32frombits(sign | 0x7f800000 | (frac << 13))
	default:
		return math.Float32frombits(sign | ((exp + 112) << 23) | (frac << 13))
	}
}

func resolveTTLFieldID(schema *schemapb.CollectionSchema) int64 {
	if schema == nil {
		return 0
	}
	ttlFieldName := ""
	for _, pair := range schema.GetProperties() {
		if pair.GetKey() == common.CollectionTTLFieldKey {
			ttlFieldName = pair.GetValue()
			break
		}
	}
	if ttlFieldName == "" {
		return 0
	}
	for _, f := range schema.GetFields() {
		if f.GetName() == ttlFieldName {
			return f.GetFieldID()
		}
	}
	return 0
}
