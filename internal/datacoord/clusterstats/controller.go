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

package clusterstats

import (
	"context"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/clustering"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/logutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	baseFailureBackoff = 5 * time.Second
	maxFailureBackoff  = 300 * time.Second
)

type scopeMaintenanceState struct {
	consecutiveFailures int
	backoffUntil        time.Time
	drainingGroups      int
	protectedItems      int
}

// ClusterMaintenance manages independent ClusterStatsInit and ClusterStatsRefresh
// background patrol, wakeups, GC snapshot pinning, and DDL task aborts.
type ClusterMaintenance interface {
	Start()
	Stop()
	SignalWakeAll()
	NotifyCollection(collectionID int64)
	ActiveRefreshSnapshots() (expected, candidates []*clusteringpb.ClusterSnapshotRef)
	HasActiveRefreshTask(taskID int64) bool
	AbortCollectionTasks(ctx context.Context, collectionID int64)
	AbortPartitionTasks(ctx context.Context, collectionID int64, partitionIDs ...int64)
	ClearCollectionState(collectionID int64)
}

var _ ClusterMaintenance = (*Controller)(nil)

// Controller orchestrates ClusterStatsInit (pure AnalyzeTask) and
// ClusterStatsRefresh (standalone GlobalScheduler task holding a DataViewRef lease)
// for both Vector and Scalar clustering keys without importing compaction packages.
type Controller struct {
	mt               *meta.Meta
	indexMeta        *index.IndexMeta
	allocator        allocator.Allocator
	analyzeMeta      *analyze.AnalyzeMeta
	analyzeScheduler globalTask.GlobalScheduler
	triggerShuffle   func(ctx context.Context, collectionID int64) bool

	startOnce sync.Once
	closeWg   sync.WaitGroup
	cancel    context.CancelFunc

	mu                  sync.Mutex
	scopes              map[meta.ClusterScopeKey]*scopeMaintenanceState
	inFlightInitScopes  map[meta.ClusterScopeKey]bool
	inFlightRefreshes   map[meta.ClusterScopeKey]*clusterRefreshTask
	pendingPostInitShuf map[int64]struct{}
	dirtyCollections    map[int64]struct{}
	wakeAll             bool
	wakeCh              chan struct{}
}

func NewController(
	mt *meta.Meta, indexMeta *index.IndexMeta, alloc allocator.Allocator,
	analyzeMeta *analyze.AnalyzeMeta, analyzeScheduler globalTask.GlobalScheduler,
	triggerShuffle func(ctx context.Context, collectionID int64) bool,
) *Controller {
	return &Controller{
		mt: mt, indexMeta: indexMeta, allocator: alloc,
		analyzeMeta: analyzeMeta, analyzeScheduler: analyzeScheduler, triggerShuffle: triggerShuffle,
		scopes:              make(map[meta.ClusterScopeKey]*scopeMaintenanceState),
		inFlightInitScopes:  make(map[meta.ClusterScopeKey]bool),
		inFlightRefreshes:   make(map[meta.ClusterScopeKey]*clusterRefreshTask),
		pendingPostInitShuf: make(map[int64]struct{}),
		dirtyCollections:    make(map[int64]struct{}),
		wakeCh:              make(chan struct{}, 1),
	}
}

func (c *Controller) HasActiveRefreshTask(taskID int64) bool {
	if c == nil || taskID <= 0 {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, rt := range c.inFlightRefreshes {
		if rt != nil && rt.GetTaskID() == taskID {
			return true
		}
	}
	return false
}

func (c *Controller) signalWake() {
	if c == nil {
		return
	}
	select {
	case c.wakeCh <- struct{}{}:
	default:
	}
}

func (c *Controller) Start() {
	if c == nil {
		return
	}
	c.startOnce.Do(func() {
		parentCtx := context.Background()
		if c.mt != nil && c.mt.Ctx != nil {
			parentCtx = c.mt.Ctx
		}
		ctx, cancel := context.WithCancel(parentCtx)
		c.mu.Lock()
		c.cancel = cancel
		c.mu.Unlock()
		c.closeWg.Add(1)
		go func() {
			defer c.closeWg.Done()
			c.loop(ctx)
		}()
	})
}

// Stop stops the background patrol loop while preserving ActiveRefreshSnapshots()
// readability until garbageCollector.Close() and globalScheduler.Stop() complete.
func (c *Controller) Stop() {
	if c == nil {
		return
	}
	c.mu.Lock()
	cancel := c.cancel
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	c.closeWg.Wait()
}

func (c *Controller) loop(ctx context.Context) {
	defer logutil.LogPanic()

	currentPatrolInterval := func() time.Duration {
		return max(100*time.Millisecond, Params.DataCoordCfg.ClusterIndexRefreshPatrolInterval.GetAsDuration(time.Second))
	}
	patrolInterval := currentPatrolInterval()
	ticker := time.NewTicker(patrolInterval)
	defer ticker.Stop()
	maybeResetTicker := func() {
		if next := currentPatrolInterval(); next != patrolInterval {
			patrolInterval = next
			ticker.Reset(patrolInterval)
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			maybeResetTicker()
			c.runOnce(ctx, maintenancePatrol)
		case <-c.wakeCh:
			maybeResetTicker()
			c.runOnce(ctx, maintenanceWake)
		}
	}
}

func (c *Controller) SignalWakeAll() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.wakeAll = true
	c.mu.Unlock()
	c.signalWake()
}

func (c *Controller) NotifyCollection(collectionID int64) {
	if c == nil || collectionID <= 0 {
		return
	}
	c.mu.Lock()
	c.dirtyCollections[collectionID] = struct{}{}
	c.mu.Unlock()
	c.signalWake()
}

func (c *Controller) ActiveRefreshSnapshots() (expected, candidates []*clusteringpb.ClusterSnapshotRef) {
	if c == nil {
		return nil, nil
	}
	c.mu.Lock()
	tasks := make([]*clusterRefreshTask, 0, len(c.inFlightRefreshes))
	for _, rt := range c.inFlightRefreshes {
		if rt != nil {
			tasks = append(tasks, rt)
		}
	}
	c.mu.Unlock()

	for _, rt := range tasks {
		exp, cand := rt.snapshotRefs()
		if exp != nil {
			expected = append(expected, exp)
		}
		if cand != nil {
			candidates = append(candidates, cand)
		}
	}
	return expected, candidates
}

func (c *Controller) stateLocked(key meta.ClusterScopeKey) *scopeMaintenanceState {
	st := c.scopes[key]
	if st == nil {
		st = &scopeMaintenanceState{}
		c.scopes[key] = st
	}
	return st
}

func (c *Controller) recordScopeSuccess(key meta.ClusterScopeKey) {
	c.mu.Lock()
	st := c.stateLocked(key)
	st.consecutiveFailures = 0
	st.backoffUntil = time.Time{}
	c.mu.Unlock()
}

func (c *Controller) recordScopeFailure(key meta.ClusterScopeKey) {
	c.mu.Lock()
	st := c.stateLocked(key)
	st.consecutiveFailures++
	shift := min(st.consecutiveFailures-1, 8)
	backoff := baseFailureBackoff << shift
	if backoff > maxFailureBackoff {
		backoff = maxFailureBackoff
	}
	st.backoffUntil = time.Now().Add(backoff)
	c.mu.Unlock()
}

func (c *Controller) inFailureBackoff(key meta.ClusterScopeKey) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.scopes[key]
	return st != nil && !st.backoffUntil.IsZero() && time.Now().Before(st.backoffUntil)
}

func (c *Controller) refreshClusterMetricsLocked() {
	var totalDraining, totalProtected int
	for _, st := range c.scopes {
		if st == nil {
			continue
		}
		totalDraining += st.drainingGroups
		totalProtected += st.protectedItems
	}
	metrics.ClusterDrainingGroupsCount.WithLabelValues().Set(float64(totalDraining))
	metrics.ClusterProtectedLineageItemsCount.WithLabelValues().Set(float64(totalProtected))
}

func (c *Controller) reconcileAbortedRefreshes() {
	if c == nil {
		return
	}
	c.mu.Lock()
	var pending []*clusterRefreshTask
	for k, rt := range c.inFlightRefreshes {
		if rt == nil {
			delete(c.inFlightRefreshes, k)
			continue
		}
		if rt.isAborted() {
			pending = append(pending, rt)
		}
	}
	c.mu.Unlock()
	for _, rt := range pending {
		rt.retryAbortedDropAndFinalize()
	}
}

func (c *Controller) ClearCollectionState(collectionID int64) {
	if c == nil || collectionID <= 0 {
		return
	}
	c.mu.Lock()
	for k := range c.scopes {
		if k.CollectionID == collectionID {
			delete(c.scopes, k)
		}
	}
	delete(c.pendingPostInitShuf, collectionID)
	delete(c.dirtyCollections, collectionID)
	c.refreshClusterMetricsLocked()
	c.mu.Unlock()
}

func (c *Controller) abortScopesWhere(ctx context.Context, matchKey func(meta.ClusterScopeKey) bool, matchTask func(*indexpb.AnalyzeTask) bool) {
	c.mu.Lock()
	for k := range c.scopes {
		if matchKey(k) {
			delete(c.scopes, k)
		}
	}
	c.refreshClusterMetricsLocked()
	var toAbort []*clusterRefreshTask
	for k, rt := range c.inFlightRefreshes {
		if matchKey(k) {
			if rt != nil {
				toAbort = append(toAbort, rt)
			} else {
				delete(c.inFlightRefreshes, k)
			}
		}
	}
	c.mu.Unlock()

	for _, rt := range toAbort {
		rt.markAborted()
		if c.analyzeScheduler != nil {
			c.analyzeScheduler.AbortAndRemoveTask(rt.GetTaskID())
		}
		rt.retryAbortedDropAndFinalize()
	}

	if c.analyzeMeta != nil {
		for _, t := range c.analyzeMeta.GetAllTasks() {
			if !analyze.IsClusterInitAnalyzeTask(t) || !matchTask(t) {
				continue
			}
			scope := analyze.ResolveClusterTaskScope(t)
			_ = c.analyzeMeta.AbortClusterTask(ctx, t.GetTaskID(), scope, func(id int64) {
				if c.analyzeScheduler != nil {
					c.analyzeScheduler.AbortAndRemoveTask(id)
				}
			})
		}
	}
}

func (c *Controller) AbortCollectionTasks(ctx context.Context, collectionID int64) {
	if c == nil || collectionID <= 0 {
		return
	}
	c.ClearCollectionState(collectionID)
	c.abortScopesWhere(ctx,
		func(k meta.ClusterScopeKey) bool { return k.CollectionID == collectionID },
		func(t *indexpb.AnalyzeTask) bool { return t.GetCollectionID() == collectionID })
	if c.mt != nil {
		c.mt.AbortClusterSnapshotGroups(ctx, collectionID)
	}
}

func (c *Controller) AbortPartitionTasks(ctx context.Context, collectionID int64, partitionIDs ...int64) {
	if c == nil || collectionID <= 0 || len(partitionIDs) == 0 {
		return
	}
	partSet := make(map[int64]struct{}, len(partitionIDs))
	for _, pid := range partitionIDs {
		partSet[pid] = struct{}{}
	}
	c.abortScopesWhere(ctx,
		func(k meta.ClusterScopeKey) bool {
			_, ok := partSet[k.PartitionID]
			return k.CollectionID == collectionID && ok
		},
		func(t *indexpb.AnalyzeTask) bool {
			_, ok := partSet[t.GetPartitionID()]
			return t.GetCollectionID() == collectionID && ok
		})
	if c.mt != nil {
		c.mt.AbortClusterSnapshotGroups(ctx, collectionID, partitionIDs...)
	}
}

type maintenanceEvent uint8

const (
	maintenancePatrol maintenanceEvent = iota
	maintenanceWake
)

func autoClusterShuffleEnabled() bool {
	cfg := &Params.DataCoordCfg
	return cfg.EnableCompaction.GetAsBool() &&
		cfg.EnableAutoCompaction.GetAsBool()
}

func (c *Controller) RunPatrolOnce(ctx context.Context) { c.runOnce(ctx, maintenancePatrol) }

func (c *Controller) runOnce(ctx context.Context, event maintenanceEvent) {
	if c == nil || c.mt == nil || c.mt.DataViewManager == nil || c.analyzeMeta == nil || c.analyzeScheduler == nil {
		return
	}
	if ctx.Err() != nil {
		return
	}
	c.reconcileAbortedRefreshes()

	// Step 1: Reconcile completed ClusterStatsInit AnalyzeTasks regardless of auto toggles
	// so finished Init tasks always publish V=1 and retire deterministically.
	collectionsToShuffle, published := c.reconcileCompletedInitTasks(ctx)
	c.mu.Lock()
	for cid := range c.pendingPostInitShuf {
		collectionsToShuffle[cid] = struct{}{}
	}
	fullScan := event == maintenancePatrol || c.wakeAll
	var dirtyIDs []int64
	if fullScan {
		c.wakeAll = false
		clear(c.dirtyCollections)
	} else if len(c.dirtyCollections) > 0 {
		dirtyIDs = make([]int64, 0, len(c.dirtyCollections))
		for cid := range c.dirtyCollections {
			dirtyIDs = append(dirtyIDs, cid)
		}
		clear(c.dirtyCollections)
		slices.Sort(dirtyIDs)
	}
	c.mu.Unlock()

	var collections []*meta.CollectionInfo
	if fullScan {
		collections = c.mt.CollectionsForPreparation(ctx)
	} else {
		if len(dirtyIDs) == 0 {
			c.dispatchShuffles(ctx, collectionsToShuffle)
			return
		}
		collections = make([]*meta.CollectionInfo, 0, len(dirtyIDs))
		for _, cid := range dirtyIDs {
			rawColl := c.mt.GetCollection(cid)
			if rawColl == nil {
				continue
			}
			prepared, err := c.mt.CollectionForPreparation(ctx, rawColl)
			if err != nil || prepared == nil {
				continue
			}
			collections = append(collections, prepared)
		}
	}

	root := c.mt.CompactionStorageRoot()
	for _, coll := range collections {
		if ctx.Err() != nil {
			return
		}
		if !IsCollectionClusterEligible(c.mt, coll) {
			continue
		}
		newField := clustering.GetClusteringKeyField(coll.Schema)
		newIsVector := false
		newIsScalar := false
		vectorReadyForInit := false
		if newField != nil {
			newIsVector = clusterutil.IsVectorClusterDataType(newField.GetDataType())
			newIsScalar = clusterutil.IsScalarClusterDataType(newField.GetDataType())
			if newIsVector {
				_, hasIdx, supported, idxErr := ResolveScopeVectorIndex(c.indexMeta, coll.ID, newField.GetFieldID())
				if idxErr == nil && hasIdx && supported {
					vectorReadyForInit = true
				}
			}
		}
		allowNewInit := newField != nil && (newIsScalar || (newIsVector && vectorReadyForInit))

		lease, err := c.mt.DataViewManager.Latest(ctx, coll.ID)
		if err != nil || lease == nil {
			if lease != nil {
				lease.Deref()
			}
			continue
		}
		dv := lease.DataView()
		hasClusterScope := false
		abortedByCtx := false
		ForEachLiveDataViewPartition(coll, dv, func(channel string, part *viewpb.DataViewOfPartition) bool {
			if ctx.Err() != nil {
				abortedByCtx = true
				return false
			}
			hasPublishedScope := false
			for _, cs := range part.GetClusterStats() {
				scope, _, ref, ok := ResolvePublishedScope(root, coll, part.GetPartitionId(), channel, cs)
				if !ok {
					continue
				}
				hasPublishedScope = true
				hasClusterScope = true
				if _, justPublished := published[meta.MakeClusterScopeKey(scope)]; !justPublished {
					c.evaluateScope(ctx, coll, ref)
				}
			}
			if allowNewInit && !hasPublishedScope {
				scope := &clusteringpb.ClusterScope{CollectionId: coll.ID, PartitionId: part.GetPartitionId(), Channel: channel, FieldId: newField.GetFieldID()}
				c.maybeScheduleInitialAnalyze(ctx, coll, newField, scope, part.GetSegmentIds(), newIsVector, false, 0)
			}
			return true
		})
		lease.Deref()
		if abortedByCtx {
			return
		}

		if hasClusterScope {
			collectionsToShuffle[coll.ID] = struct{}{}
		}
	}

	c.dispatchShuffles(ctx, collectionsToShuffle)
}

func (c *Controller) dispatchShuffles(ctx context.Context, collectionsToShuffle map[int64]struct{}) {
	if c.triggerShuffle == nil || len(collectionsToShuffle) == 0 || !autoClusterShuffleEnabled() {
		return
	}
	ids := make([]int64, 0, len(collectionsToShuffle))
	for cid := range collectionsToShuffle {
		ids = append(ids, cid)
	}
	slices.Sort(ids)
	for _, cid := range ids {
		if ctx.Err() != nil {
			return
		}
		if c.triggerShuffle(ctx, cid) {
			c.mu.Lock()
			delete(c.pendingPostInitShuf, cid)
			c.mu.Unlock()
		}
	}
}

func (c *Controller) hasActiveInitTask(scope *clusteringpb.ClusterScope) bool {
	if c == nil || c.analyzeMeta == nil || scope == nil {
		return false
	}
	for _, t := range c.analyzeMeta.GetAllTasks() {
		if t == nil || t.GetReconciled() || !analyze.IsClusterInitAnalyzeTask(t) {
			continue
		}
		ts := analyze.ResolveClusterTaskScope(t)
		if proto.Equal(ts, scope) {
			return true
		}
	}
	return false
}

func (c *Controller) hasActiveRefreshTask(scopeKey meta.ClusterScopeKey) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.inFlightRefreshes[scopeKey] != nil
}

func (c *Controller) maybeScheduleInitialAnalyze(
	ctx context.Context, coll *meta.CollectionInfo, field *schemapb.FieldSchema, scope *clusteringpb.ClusterScope,
	partSegIDs []int64, isVector, manual bool, analyzeTimeOverride uint64,
) (int64, bool) {
	scopeKey := meta.MakeClusterScopeKey(scope)
	c.mu.Lock()
	if c.inFlightInitScopes[scopeKey] || c.inFlightRefreshes[scopeKey] != nil {
		c.mu.Unlock()
		return 0, false
	}
	c.inFlightInitScopes[scopeKey] = true
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.inFlightInitScopes, scopeKey)
		c.mu.Unlock()
	}()

	if c.hasActiveInitTask(scope) || c.mt.HasAliveClusterSnapshotGroup(scope) {
		return 0, false
	}
	if !manual && c.inFailureBackoff(scopeKey) {
		return 0, false
	}

	var segs []*meta.SegmentInfo
	var totalRows, totalBytes int64
	for _, segID := range partSegIDs {
		seg := c.mt.GetHealthySegment(ctx, segID)
		if seg == nil || seg.GetNumOfRows() <= 0 || seg.GetCompacted() || seg.GetIsImporting() || seg.GetIsInvisible() {
			continue
		}
		if seg.GetLevel() == datapb.SegmentLevel_L0 || clusterutil.HasClusterOwnership(seg) {
			continue
		}
		segs = append(segs, seg)
		totalRows += seg.GetNumOfRows()
		totalBytes = meta.SaturatingAdd(totalBytes, analyze.ClusterSegmentBytes(seg, coll.Schema))
	}
	if len(segs) == 0 || totalRows <= 0 {
		return 0, false
	}

	// Strictly enforce total_sorted_l1_bytes >= initDataSizeMultiplier(10) * max_segment_size
	// for BOTH automatic AND manual triggers (zero manual exemption!).
	expectedSegSize := analyze.ResolveExpectedSegmentSize(c.mt, coll.ID, coll.Schema)
	minInitBytes := analyze.RequiredClusterInitBytes(expectedSegSize)
	if minInitBytes > 0 && totalBytes < minInitBytes {
		return 0, false
	}

	// Pre-allocate protocol ceiling MaxActiveClusterGroups + 1 (385) IDs:
	// taskID = startID, groupIDBegin = startID + 1.
	const allocGroupSpan = int64(clusterutil.MaxActiveClusterGroups) + 1
	startID, endID, err := c.allocator.AllocN(allocGroupSpan)
	if err != nil || startID <= 0 || endID-startID != allocGroupSpan {
		mlog.Warn(ctx, "ClusterStatsInit AllocN failed", mlog.Err(err))
		return 0, false
	}
	taskID, groupIDBegin := startID, startID+1
	segIDs := make([]int64, 0, len(segs))
	for _, s := range segs {
		segIDs = append(segIDs, s.GetID())
	}
	slices.Sort(segIDs)
	var dim int64
	if isVector {
		if d, dErr := typeutil.GetDim(field); dErr == nil {
			dim = d
		}
	}
	analyzeTime := analyzeTimeOverride
	if analyzeTime == 0 {
		analyzeTime = tsoutil.ComposeTSByTime(time.Now())
	}
	candidate := &clusteringpb.ClusterSnapshotRef{
		Scope: proto.Clone(scope).(*clusteringpb.ClusterScope), Version: 1,
		Path: metautil.BuildClusterStatsSnapshotAttemptPath(
			c.mt.CompactionStorageRoot(), scope.GetCollectionId(), scope.GetPartitionId(),
			scope.GetChannel(), scope.GetFieldId(), taskID, 1, metautil.NewClusterSnapshotAttemptID()),
	}

	task := &indexpb.AnalyzeTask{
		CollectionID: scope.GetCollectionId(), PartitionID: scope.GetPartitionId(),
		FieldID: scope.GetFieldId(), FieldName: field.GetName(), FieldType: field.GetDataType(),
		TaskID: taskID, SegmentIDs: segIDs, State: indexpb.JobState_JobStateInit,
		Dim: dim, Scope: proto.Clone(scope).(*clusteringpb.ClusterScope),
		CandidateSnapshot: candidate, AnalyzeTime: analyzeTime,
		ClusterGroupIdBegin: groupIDBegin, IsManual: manual,
	}
	if err := c.analyzeMeta.AddAnalyzeTask(task); err != nil {
		mlog.Warn(ctx, "failed to persist ClusterStatsInit AnalyzeTask", mlog.Int64("taskID", taskID), mlog.Err(err))
		return 0, false
	}
	at := analyze.NewAnalyzeTask(task, c.mt, c.analyzeMeta)
	at.SetOnComplete(func(done *indexpb.AnalyzeTask) {
		if done != nil && done.GetCollectionID() > 0 {
			c.NotifyCollection(done.GetCollectionID())
			return
		}
		c.SignalWakeAll()
	})
	c.analyzeScheduler.Enqueue(at)
	mlog.Info(ctx, "scheduled ClusterStatsInit AnalyzeTask",
		mlog.Int64("taskID", taskID), mlog.FieldCollectionID(scope.GetCollectionId()), mlog.FieldPartitionID(scope.GetPartitionId()),
		mlog.String("channel", scope.GetChannel()), mlog.Int("segments", len(segIDs)),
		mlog.Int64("totalRows", totalRows), mlog.Int64("totalBytes", totalBytes), mlog.Bool("manual", manual))
	return taskID, true
}

func isPermanentClusterPublishError(err error) bool {
	return errors.Is(err, merr.ErrDataIntegrity) ||
		errors.Is(err, merr.ErrCollectionNotFound) ||
		errors.Is(err, merr.ErrParameterInvalid) ||
		errors.Is(err, meta.ErrSegmentChangeGroupCollectionDropped)
}

func (c *Controller) reconcileCompletedInitTasks(ctx context.Context) (map[int64]struct{}, map[meta.ClusterScopeKey]struct{}) {
	published := make(map[meta.ClusterScopeKey]struct{})
	collectionsToShuffle := make(map[int64]struct{})
	for _, t := range c.analyzeMeta.GetAllTasks() {
		if !analyze.IsClusterInitAnalyzeTask(t) || t.GetReconciled() {
			continue
		}
		if t.GetState() != indexpb.JobState_JobStateFinished && t.GetState() != indexpb.JobState_JobStateFailed {
			continue
		}
		if needShuffle := c.reconcileOneInitTask(ctx, t); needShuffle {
			collectionsToShuffle[t.GetCollectionID()] = struct{}{}
			published[meta.MakeClusterScopeKey(analyze.ResolveClusterTaskScope(t))] = struct{}{}
		}
	}
	return collectionsToShuffle, published
}

func (c *Controller) stageInitSnapshotGroup(ctx context.Context, t *indexpb.AnalyzeTask, scope *clusteringpb.ClusterScope, pub *clusteringpb.ClusterSnapshotRef) (*model.SegmentChangeGroup, error) {
	unlockTrunc := c.mt.RLockCollectionTruncate(t.GetCollectionID())
	defer unlockTrunc()

	if liveTask := c.analyzeMeta.GetTask(t.GetTaskID()); liveTask == nil || liveTask.GetReconciled() || liveTask.GetState() != indexpb.JobState_JobStateFinished {
		return nil, merr.WrapErrDataIntegrityMsg("ClusterStatsInit task %d was concurrently aborted or reconciled", t.GetTaskID())
	}
	coll := c.mt.GetCollection(t.GetCollectionID())
	if coll == nil || IsCollectionTruncating(coll) || !c.mt.ClusterScopeLive(scope) ||
		!c.mt.ClusterInitInputsNotTruncated(ctx, t.GetCollectionID(), t.GetPartitionID(), t.GetSegmentIDs()) {
		return nil, merr.WrapErrDataIntegrityMsg("ClusterStatsInit task %d inputs truncated or scope invalid", t.GetTaskID())
	}

	now := time.Now().Unix()
	pubClone := proto.Clone(pub).(*clusteringpb.ClusterSnapshotRef)
	pubClone.Scope = proto.Clone(scope).(*clusteringpb.ClusterScope)
	g := &model.SegmentChangeGroup{
		GroupID:      t.GetTaskID(),
		SourceJobID:  t.GetTaskID(),
		Source:       model.SegmentChangeSourceClusterStatsInit,
		CollectionID: scope.GetCollectionId(),
		PartitionID:  scope.GetPartitionId(),
		VChannel:     scope.GetChannel(),
		State:        model.SegmentChangeStateReady,
		CreateTS:     now,
		ReadyTS:      now,
		Cluster: &model.ClusterChangeState{
			ClusterScope:      proto.Clone(scope).(*clusteringpb.ClusterScope),
			AnalyzeVersion:    t.GetTaskID(),
			PublishedSnapshot: pubClone,
			InitSegmentIDs:    slices.Clone(t.GetSegmentIDs()),
		},
	}
	return c.mt.StageClusterSnapshotGroup(ctx, g)
}

func (c *Controller) reconcileOneInitTask(ctx context.Context, t *indexpb.AnalyzeTask) bool {
	scope := analyze.ResolveClusterTaskScope(t)
	scopeKey := meta.MakeClusterScopeKey(scope)
	needImmediateShuffle := false

	if t.GetState() == indexpb.JobState_JobStateFinished {
		c.recordScopeSuccess(scopeKey)
		pub := t.GetPublishedSnapshot()
		if pub != nil && scope != nil {
			candPath := t.GetCandidateSnapshot().GetPath()
			if candPath != "" && pub.GetPath() != candPath {
				mlog.Warn(ctx, "ClusterStatsInit publish rejected due to candidate attempt path mismatch",
					mlog.Int64("taskID", t.GetTaskID()),
					mlog.String("expectedPath", candPath),
					mlog.String("publishedPath", pub.GetPath()))
			} else {
				group := c.mt.GetSegmentChangeGroup(ctx, t.GetCollectionID(), t.GetTaskID())
				if group == nil {
					staged, stageErr := c.stageInitSnapshotGroup(ctx, t, scope, pub)
					if stageErr != nil {
						if !isPermanentClusterPublishError(stageErr) {
							mlog.Warn(ctx, "ClusterStatsInit staging READY group transient error; will retry",
								mlog.Int64("taskID", t.GetTaskID()), mlog.Err(stageErr))
							return false
						}
						mlog.Info(ctx, "ClusterStatsInit staging skipped (conflict or truncated)",
							mlog.Int64("taskID", t.GetTaskID()), mlog.Err(stageErr))
					} else {
						group = staged
					}
				}
				if group != nil {
					if !group.IsTerminal() {
						// segmentChangeInspector is the sole publisher; wait for COMMITTED/ABORTED wakeup.
						return false
					}
					if group.State == model.SegmentChangeStateCommitted {
						needImmediateShuffle = true
						c.mu.Lock()
						c.pendingPostInitShuf[t.GetCollectionID()] = struct{}{}
						c.mu.Unlock()
						if snap, err := c.loadSnapshot(ctx, pub); err == nil && snap != nil {
							c.updateScopeMetricsOnly(scope, snap.Metadata())
						}
						mlog.Info(ctx, "ClusterStatsInit published V=1 snapshot via SegmentChangeGroup",
							mlog.Int64("taskID", t.GetTaskID()),
							mlog.Int64("version", pub.GetVersion()))
					}
				}
			}
		}
	} else if t.GetState() == indexpb.JobState_JobStateFailed {
		c.recordScopeFailure(scopeKey)
	}

	if err := c.analyzeMeta.MarkReconciled(t.GetTaskID()); err != nil {
		mlog.Warn(ctx, "failed to mark ClusterStatsInit task reconciled; will retry",
			mlog.Int64("taskID", t.GetTaskID()), mlog.Err(err))
		return needImmediateShuffle
	}
	if !t.GetIsManual() {
		_ = c.analyzeMeta.DropTerminalClusterTask(ctx, t.GetTaskID(), scope)
	}
	return needImmediateShuffle
}

func (c *Controller) updateScopeMetricsOnly(scope *clusteringpb.ClusterScope, md *clusteringpb.ClusterStatsSnapshot) {
	var drainingGroups, protectedItems int
	for _, gs := range md.GetGroups() {
		if gs == nil {
			continue
		}
		if len(gs.GetFromGroupIds()) > 0 {
			protectedItems++
		}
		if !gs.GetIsNullGroup() && gs.GetDisableVersion() > 0 {
			drainingGroups++
		}
	}
	scopeKey := meta.MakeClusterScopeKey(scope)
	c.mu.Lock()
	st := c.stateLocked(scopeKey)
	st.drainingGroups = drainingGroups
	st.protectedItems = protectedItems
	c.refreshClusterMetricsLocked()
	c.mu.Unlock()
}

func (c *Controller) loadSnapshot(ctx context.Context, ref *clusteringpb.ClusterSnapshotRef) (*clusterutil.Snapshot, error) {
	if ref == nil || ref.GetPath() == "" || c.mt == nil || c.mt.ChunkManager == nil {
		return nil, nil
	}
	return c.mt.LoadClusterStatsSnapshot(ctx, ref.GetPath(), ref)
}

func (c *Controller) confirmPublishedScopeSegments(ctx context.Context, scope *clusteringpb.ClusterScope, ref *clusteringpb.ClusterSnapshotRef) ([]int64, bool) {
	freshLease, err := c.mt.DataViewManager.Latest(ctx, scope.GetCollectionId())
	if err != nil || freshLease == nil {
		if freshLease != nil {
			freshLease.Deref()
		}
		return nil, false
	}
	defer freshLease.Deref()
	cur := dataview.FindPartitionClusterSnapshotRef(c.mt.CompactionStorageRoot(), freshLease.DataView(), scope)
	if !proto.Equal(cur, ref) {
		return nil, false
	}
	freshPart := dataview.ClusterPartition(freshLease.DataView(), scope)
	return slices.Clone(freshPart.GetSegmentIds()), true
}

func (c *Controller) evaluateScope(ctx context.Context, _ *meta.CollectionInfo, ref *clusteringpb.ClusterSnapshotRef) {
	scope := ref.GetScope()
	if scope == nil {
		return
	}
	scopeKey := meta.MakeClusterScopeKey(scope)
	c.mu.Lock()
	_, hasMetrics := c.scopes[scopeKey]
	c.mu.Unlock()
	blocked := c.inFailureBackoff(scopeKey) ||
		c.hasActiveRefreshTask(scopeKey) ||
		c.hasActiveInitTask(scope) ||
		c.mt.HasAliveClusterSnapshotGroup(scope)
	if blocked && hasMetrics {
		return
	}

	snap, err := c.loadSnapshot(ctx, ref)
	if err != nil || snap == nil {
		return
	}
	md := snap.Metadata()
	partSegIDs, stillLive := c.confirmPublishedScopeSegments(ctx, scope, ref)
	if !stillLive {
		return
	}

	c.updateScopeMetricsOnly(scope, md)
	if blocked {
		return
	}

	analyzeTime := md.GetAnalyzeTime()
	snapVer := md.GetVersion()

	cfg := &Params.DataCoordCfg
	repairGroups := clusterutil.CollectSnapshotRepairGroups(
		md,
		cfg.ClusterIndexShuffleCrossGroupThreshold.GetAsFloat(),
		cfg.ClusterIndexShuffleCrossClusterThreshold.GetAsFloat(),
	)

	var currentL2Rows int64
	hasUnconvergedL2Group := false
	for _, segID := range partSegIDs {
		seg := c.mt.GetHealthySegment(ctx, segID)
		if seg == nil || seg.GetNumOfRows() <= 0 || seg.GetIsInvisible() {
			continue
		}
		lvl := clusterutil.MixLevel(seg.GetLevel())
		if lvl != datapb.SegmentLevel_L0 && !clusterutil.HasClusterOwnership(seg) {
			// Hard Gate: visible flushed unclustered segments (including historical L2 with ClusterGroupId == 0)
			// predating analyze_time block Refresh until shuffled into grouped L2.
			if meta.IsFlushed(seg) && analyzeTime > 0 {
				if segTs := SegmentGateTimestamp(seg); segTs > 0 && segTs < analyzeTime {
					return
				}
			}
			continue
		}
		if lvl == datapb.SegmentLevel_L2 && seg.GetClusterGroupId() > 0 && !seg.GetIsInvisible() && meta.IsFlushed(seg) {
			currentL2Rows += seg.GetNumOfRows()
			if repairGroups[seg.GetClusterGroupId()] && seg.GetClusterSnapshotVersion() < snapVer {
				hasUnconvergedL2Group = true
			}
		}
	}

	// Lock-external stateless Pull across CompactionTaskMeta -> Meta.segmentChangeGroups.
	inflight := c.mt.PullClusterScopeInflight(scope, snapVer)
	if !hasUnconvergedL2Group && inflight.HasActiveL2Shuffle {
		hasUnconvergedL2Group = true
	}
	hasOlderGenerationInflight := inflight.MinInflightVersion > 0 && inflight.MinInflightVersion < snapVer

	openSnap := c.mt.DeltaLedger().PeekOpenBatch(scope, snapVer)
	openBatchEmpty := openSnap.OpenFileCount == 0 &&
		openSnap.OpenChangedRows == 0 &&
		len(openSnap.OpenGroupDeltas) == 0

	sealedExisting := c.mt.DeltaLedger().GetSealedBatch(scope)
	hasPendingSealed := sealedExisting != nil &&
		(sealedExisting.GetClusterStatsVersion() == 0 || sealedExisting.GetClusterStatsVersion() == snapVer)

	deltaRatioThr := cfg.ClusterIndexRefreshDeltaRatio.GetAsFloat()
	if deltaRatioThr <= 0 || math.IsNaN(deltaRatioThr) {
		deltaRatioThr = 0.15
	}
	minDeltaRows := max(int64(1), cfg.ClusterIndexRefreshMinDeltaRows.GetAsInt64())
	maxPendingFiles := max(1, cfg.ClusterIndexMaxPendingDeltaFiles.GetAsInt())

	// Strictly pure data-driven Refresh triggers (never fires on an empty open delta batch):
	//   (a) sealed_retry: GetSealedBatch(scope) != nil and no in-flight Refresh (ungated by L2 convergence)
	//   (b) first_calibration: V == 1, pre-analyze_time sorted L1 drained, open batch non-empty (ungated by L2 convergence)
	//   (c) delta_file_cap: OpenFileCount >= maxPendingFiles (512) ledger escape valve (ungated by L2 convergence)
	//   (d) delta_threshold: !hasUnconvergedL2Group && !hasOlderGenerationInflight && OpenChangedRows >= 10000 && ratio >= 0.15
	triggerReason := ""
	switch {
	case hasPendingSealed:
		triggerReason = "sealed_retry"
	case snapVer == 1 && !openBatchEmpty:
		triggerReason = "first_calibration"
	case openSnap.OpenFileCount >= maxPendingFiles:
		triggerReason = "delta_file_cap"
	case !hasUnconvergedL2Group &&
		!hasOlderGenerationInflight &&
		openSnap.OpenChangedRows >= minDeltaRows &&
		float64(openSnap.OpenChangedRows)/float64(max(int64(1), currentL2Rows)) >= deltaRatioThr:
		triggerReason = "delta_threshold"
	}
	if triggerReason == "" {
		return
	}

	// Re-pull right before SealForRefresh so any task admitted during trigger evaluation is captured.
	inflight = c.mt.PullClusterScopeInflight(scope, snapVer)
	sealed, err := c.mt.DeltaLedger().SealForRefresh(ctx, c.mt.Catalog, scope, snapVer, inflight.MinInflightVersion)
	if err != nil || sealed == nil {
		if err != nil {
			mlog.Warn(ctx, "SealForRefresh failed", mlog.Err(err))
		}
		return
	}

	// Acquire and hold DataViewRef lease for the entire lifetime of clusterRefreshTask.
	refreshLease, err := c.mt.DataViewManager.Latest(ctx, scope.GetCollectionId())
	if err != nil || refreshLease == nil {
		if refreshLease != nil {
			refreshLease.Deref()
		}
		return
	}
	leasedRef := dataview.FindPartitionClusterSnapshotRef(c.mt.CompactionStorageRoot(), refreshLease.DataView(), scope)
	if !proto.Equal(leasedRef, ref) {
		refreshLease.Deref()
		return
	}

	// Pre-allocate MaxTotalClusterGroups + 1 (400 + 1 = 401) IDs for taskID and splitGroupIDBegin.
	const allocCount = int64(clusterutil.MaxTotalClusterGroups) + 1
	startID, endID, err := c.allocator.AllocN(allocCount)
	if err != nil || startID <= 0 || endID-startID != allocCount {
		refreshLease.Deref()
		mlog.Warn(ctx, "ClusterStatsRefresh AllocN failed", mlog.Err(err))
		return
	}
	taskID := startID
	splitGroupIDBegin := startID + 1

	analyzeVer, ok := metautil.ParseClusterSnapshotRefAnalyzeVersion(ref)
	if !ok || analyzeVer <= 0 {
		analyzeVer = max(int64(1), md.GetAnalyzeVersion())
	}
	nextVer := snapVer + 1
	attemptID := metautil.NewClusterSnapshotAttemptID()
	candidate := &clusteringpb.ClusterSnapshotRef{
		Scope:   proto.Clone(scope).(*clusteringpb.ClusterScope),
		Version: nextVer,
		Path: metautil.BuildClusterStatsSnapshotAttemptPath(
			c.mt.CompactionStorageRoot(), scope.GetCollectionId(), scope.GetPartitionId(),
			scope.GetChannel(), scope.GetFieldId(), analyzeVer, nextVer, attemptID,
		),
	}

	rt := newClusterRefreshTask(
		taskID, splitGroupIDBegin, scope, ref, candidate, sealed, refreshLease, c.mt,
		func(doneTask *clusterRefreshTask, published *clusteringpb.ClusterSnapshotRef, succeeded bool) {
			c.onRefreshTerminal(doneTask, scope, scopeKey, published, succeeded)
		},
	)

	c.mu.Lock()
	if c.inFlightRefreshes[scopeKey] != nil {
		c.mu.Unlock()
		refreshLease.Deref()
		return
	}
	c.inFlightRefreshes[scopeKey] = rt
	c.mu.Unlock()

	metrics.ClusterRefreshTriggerTotal.WithLabelValues(triggerReason).Inc()
	c.analyzeScheduler.Enqueue(rt)
	mlog.Info(ctx, "scheduled standalone ClusterStatsRefresh task",
		mlog.Int64("taskID", taskID), mlog.String("reason", triggerReason),
		mlog.FieldCollectionID(scope.GetCollectionId()), mlog.FieldPartitionID(scope.GetPartitionId()),
		mlog.String("channel", scope.GetChannel()), mlog.Int64("analyzeVer", analyzeVer),
		mlog.Int64("fromVer", snapVer), mlog.Int64("toVer", nextVer),
		mlog.Int64("minInflightVer", sealed.GetMinInflightVersion()), mlog.Int("deltaLogs", len(sealed.GetDeltaLogIds())))
}

func (c *Controller) onRefreshTerminal(
	doneTask *clusterRefreshTask, scope *clusteringpb.ClusterScope, scopeKey meta.ClusterScopeKey,
	published *clusteringpb.ClusterSnapshotRef, succeeded bool,
) {
	c.mu.Lock()
	if c.inFlightRefreshes[scopeKey] == doneTask {
		delete(c.inFlightRefreshes, scopeKey)
	}
	c.mu.Unlock()

	if doneTask.GetTaskState() == indexpb.JobState_JobStateFailed {
		if c.mt.ClusterScopeLive(scope) {
			c.recordScopeFailure(scopeKey)
		}
		return
	}
	if succeeded && published != nil && c.mt.ClusterScopeLive(scope) {
		c.recordScopeSuccess(scopeKey)
		loadCtx := context.Background()
		if c.mt != nil && c.mt.Ctx != nil {
			loadCtx = c.mt.Ctx
		}
		if snap, err := c.loadSnapshot(loadCtx, published); err == nil && snap != nil {
			c.updateScopeMetricsOnly(scope, snap.Metadata())
		}
		c.mu.Lock()
		c.pendingPostInitShuf[scope.GetCollectionId()] = struct{}{}
		c.mu.Unlock()
		c.NotifyCollection(scope.GetCollectionId())
	}
}
