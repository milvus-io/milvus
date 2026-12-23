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
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/util/clustering"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/logutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	maxMaintenanceSnapshotCache = 256
	baseFailureBackoff          = 5 * time.Second
	maxFailureBackoff           = 300 * time.Second
)

type scopeMaintenanceState struct {
	consecutiveFailures int
	backoffUntil        time.Time
}

// ClusterMaintenance manages independent ClusterStatsInit and ClusterStatsRefresh
// background patrol, wakeups, GC snapshot pinning, and DDL task aborts.
type ClusterMaintenance interface {
	Start()
	Stop()
	SignalWakeAll()
	NotifyCollection(collectionID int64)
	ActiveRefreshSnapshots() (expected, candidates []*clusteringpb.ClusterSnapshotRef)
	AbortCollectionTasks(ctx context.Context, collectionID int64)
	AbortPartitionTasks(ctx context.Context, collectionID int64, partitionIDs ...int64)
	ClearCollectionState(collectionID int64)
}

var _ ClusterMaintenance = (*clusterMaintenanceController)(nil)

// clusterMaintenanceController orchestrates ClusterStatsInit (pure AnalyzeTask) and
// ClusterStatsRefresh (standalone GlobalScheduler task holding a DataViewRef lease)
// for both Vector and Scalar clustering keys.
type clusterMaintenanceController struct {
	mt                 *meta.Meta
	indexMeta          *index.IndexMeta
	compactionTaskMeta *ctask.CompactionTaskMeta
	allocator          allocator.Allocator
	analyzeMeta        *analyze.AnalyzeMeta
	analyzeScheduler   globalTask.GlobalScheduler
	triggerShuffle     func(ctx context.Context, collectionID int64) bool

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

func newClusterMaintenanceController(
	mt *meta.Meta,
	alloc allocator.Allocator,
	analyzeMeta *analyze.AnalyzeMeta,
	analyzeScheduler globalTask.GlobalScheduler,
	triggerShuffle func(ctx context.Context, collectionID int64) bool,
) *clusterMaintenanceController {
	return &clusterMaintenanceController{
		mt:                  mt,
		allocator:           alloc,
		analyzeMeta:         analyzeMeta,
		analyzeScheduler:    analyzeScheduler,
		triggerShuffle:      triggerShuffle,
		scopes:              make(map[meta.ClusterScopeKey]*scopeMaintenanceState),
		inFlightInitScopes:  make(map[meta.ClusterScopeKey]bool),
		inFlightRefreshes:   make(map[meta.ClusterScopeKey]*clusterRefreshTask),
		pendingPostInitShuf: make(map[int64]struct{}),
		dirtyCollections:    make(map[int64]struct{}),
		wakeCh:              make(chan struct{}, 1),
	}
}

func (c *clusterMaintenanceController) setCatalogs(indexMeta *index.IndexMeta, compactionTaskMeta *ctask.CompactionTaskMeta) {
	if c == nil {
		return
	}
	c.indexMeta = indexMeta
	c.compactionTaskMeta = compactionTaskMeta
}

func (c *clusterMaintenanceController) signalWake() {
	if c == nil {
		return
	}
	select {
	case c.wakeCh <- struct{}{}:
	default:
	}
}

func (c *clusterMaintenanceController) Start() {
	if c == nil {
		return
	}
	c.startOnce.Do(func() {
		ctx, cancel := context.WithCancel(context.Background())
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

func (c *clusterMaintenanceController) Stop() {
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

func (c *clusterMaintenanceController) loop(ctx context.Context) {
	defer logutil.LogPanic()

	patrolInterval := max(100*time.Millisecond, Params.DataCoordCfg.ClusterIndexRefreshPatrolInterval.GetAsDuration(time.Second))
	ticker := time.NewTicker(patrolInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.runOnce(ctx, maintenancePatrol)
		case <-c.wakeCh:
			c.runOnce(ctx, maintenanceWake)
		}
	}
}

func (c *clusterMaintenanceController) SignalWakeAll() {
	c.signalWakeAll()
}

func (c *clusterMaintenanceController) NotifyCollection(collectionID int64) {
	c.notifyCollection(collectionID)
}

func (c *clusterMaintenanceController) ActiveRefreshSnapshots() (expected, candidates []*clusteringpb.ClusterSnapshotRef) {
	return c.activeRefreshSnapshots()
}

func (c *clusterMaintenanceController) AbortCollectionTasks(ctx context.Context, collectionID int64) {
	c.abortCollectionTasks(ctx, collectionID)
}

func (c *clusterMaintenanceController) AbortPartitionTasks(ctx context.Context, collectionID int64, partitionIDs ...int64) {
	c.abortPartitionTasks(ctx, collectionID, partitionIDs...)
}

func (c *clusterMaintenanceController) ClearCollectionState(collectionID int64) {
	c.clearCollectionState(collectionID)
}

func (c *clusterMaintenanceController) signalWakeAll() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.wakeAll = true
	c.mu.Unlock()
	c.signalWake()
}

func (c *clusterMaintenanceController) notifyCollection(collectionID int64) {
	if c == nil || collectionID <= 0 {
		return
	}
	c.mu.Lock()
	c.dirtyCollections[collectionID] = struct{}{}
	c.mu.Unlock()
	c.signalWake()
}

func (c *clusterMaintenanceController) stateLocked(key meta.ClusterScopeKey) *scopeMaintenanceState {
	st := c.scopes[key]
	if st == nil {
		st = &scopeMaintenanceState{}
		c.scopes[key] = st
	}
	return st
}

func (c *clusterMaintenanceController) recordScopeSuccess(key meta.ClusterScopeKey) {
	c.mu.Lock()
	st := c.stateLocked(key)
	st.consecutiveFailures = 0
	st.backoffUntil = time.Time{}
	c.mu.Unlock()
}

func (c *clusterMaintenanceController) recordScopeFailure(key meta.ClusterScopeKey) {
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

func (c *clusterMaintenanceController) inFailureBackoff(key meta.ClusterScopeKey) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.scopes[key]
	return st != nil && !st.backoffUntil.IsZero() && time.Now().Before(st.backoffUntil)
}

func (c *clusterMaintenanceController) activeRefreshSnapshots() (expected, candidates []*clusteringpb.ClusterSnapshotRef) {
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

func (c *clusterMaintenanceController) clearCollectionState(collectionID int64) {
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
	c.mu.Unlock()
}

func (c *clusterMaintenanceController) abortCollectionTasks(ctx context.Context, collectionID int64) {
	if c == nil || collectionID <= 0 {
		return
	}
	c.clearCollectionState(collectionID)

	// 1. Abort standalone in-flight clusterRefreshTasks for collectionID.
	c.mu.Lock()
	var toAbort []*clusterRefreshTask
	for k, rt := range c.inFlightRefreshes {
		if k.CollectionID == collectionID {
			delete(c.inFlightRefreshes, k)
			if rt != nil {
				toAbort = append(toAbort, rt)
			}
		}
	}
	c.mu.Unlock()
	for _, rt := range toAbort {
		rt.markAborted()
		if c.analyzeScheduler != nil {
			c.analyzeScheduler.AbortAndRemoveTask(rt.GetTaskID())
		}
		rt.releaseLeaseIfNotCreating()
	}

	// 2. Abort persisted ClusterStatsInit AnalyzeTasks for collectionID.
	if c.analyzeMeta != nil {
		for _, t := range c.analyzeMeta.GetAllTasks() {
			if t.GetCollectionID() != collectionID || !analyze.IsClusterInitAnalyzeTask(t) {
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

func (c *clusterMaintenanceController) abortPartitionTasks(ctx context.Context, collectionID int64, partitionIDs ...int64) {
	if c == nil || collectionID <= 0 || len(partitionIDs) == 0 {
		return
	}
	partSet := make(map[int64]struct{}, len(partitionIDs))
	for _, pid := range partitionIDs {
		partSet[pid] = struct{}{}
	}

	c.mu.Lock()
	for k := range c.scopes {
		if k.CollectionID == collectionID {
			if _, ok := partSet[k.PartitionID]; ok {
				delete(c.scopes, k)
			}
		}
	}
	var toAbort []*clusterRefreshTask
	for k, rt := range c.inFlightRefreshes {
		if k.CollectionID == collectionID {
			if _, ok := partSet[k.PartitionID]; ok {
				delete(c.inFlightRefreshes, k)
				if rt != nil {
					toAbort = append(toAbort, rt)
				}
			}
		}
	}
	c.mu.Unlock()

	for _, rt := range toAbort {
		rt.markAborted()
		if c.analyzeScheduler != nil {
			c.analyzeScheduler.AbortAndRemoveTask(rt.GetTaskID())
		}
		rt.releaseLeaseIfNotCreating()
	}

	if c.analyzeMeta != nil {
		for _, t := range c.analyzeMeta.GetAllTasks() {
			if t.GetCollectionID() != collectionID || !analyze.IsClusterInitAnalyzeTask(t) {
				continue
			}
			if _, ok := partSet[t.GetPartitionID()]; !ok {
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

func (c *clusterMaintenanceController) runOnce(ctx context.Context, event maintenanceEvent) {
	if c == nil || c.mt == nil || c.mt.DataViewManager == nil || c.analyzeMeta == nil || c.analyzeScheduler == nil {
		return
	}
	if ctx.Err() != nil {
		return
	}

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

	for _, coll := range collections {
		if ctx.Err() != nil {
			return
		}
		if coll == nil || coll.IsExternal() || coll.Schema == nil {
			continue
		}
		// TODO(cluster-index): support CMEK-encrypted collections.
		if hookutil.ContainsCipherProperties(coll.Schema.GetProperties(), nil) {
			continue
		}
		if c.mt.IsCollectionCompactionBlocked(coll.ID) {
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
				_, hasIdx, supported, idxErr := policy.ResolveScopeVectorIndex(c.indexMeta, coll.ID, newField.GetFieldID())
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
		if dv != nil {
			for _, shard := range dv.GetShards() {
				for _, part := range shard.GetPartitions() {
					if ctx.Err() != nil {
						lease.Deref()
						return
					}
					hasPublishedScope := false
					for _, ref := range part.GetClusterStats() {
						if ref == nil || ref.GetScope() == nil {
							continue
						}
						if typeutil.GetFieldByID(coll.Schema, ref.GetScope().GetFieldId()) == nil {
							continue
						}
						hasPublishedScope = true
						hasClusterScope = true
						if _, justPublished := published[meta.MakeClusterScopeKey(ref.GetScope())]; !justPublished {
							c.evaluateScope(ctx, coll, ref)
						}
					}
					if allowNewInit && !hasPublishedScope {
						scope := &clusteringpb.ClusterScope{
							CollectionId: coll.ID,
							PartitionId:  part.GetPartitionId(),
							Channel:      shard.GetVchannel(),
							FieldId:      newField.GetFieldID(),
						}
						c.maybeScheduleInitialAnalyze(ctx, coll, newField, scope, part.GetSegmentIds(), newIsVector, false, 0)
					}
				}
			}
		}
		lease.Deref()

		if hasClusterScope {
			collectionsToShuffle[coll.ID] = struct{}{}
		}
	}

	c.dispatchShuffles(ctx, collectionsToShuffle)
}

func (c *clusterMaintenanceController) dispatchShuffles(ctx context.Context, collectionsToShuffle map[int64]struct{}) {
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

func (c *clusterMaintenanceController) hasActiveInitTask(scope *clusteringpb.ClusterScope) bool {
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

func (c *clusterMaintenanceController) hasActiveRefreshTask(scopeKey meta.ClusterScopeKey) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.inFlightRefreshes[scopeKey] != nil
}

func (c *clusterMaintenanceController) maybeScheduleInitialAnalyze(
	ctx context.Context,
	coll *meta.CollectionInfo,
	field *schemapb.FieldSchema,
	scope *clusteringpb.ClusterScope,
	partSegIDs []int64,
	isVector bool,
	manual bool,
	analyzeTimeOverride uint64,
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

	if c.hasActiveInitTask(scope) {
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

	// Pre-allocate maxActiveGroups + 1 (385) IDs: taskID = startID, groupIDBegin = startID + 1.
	maxActiveGroups := int64(analyze.ClampMaxActiveGroups())
	startID, endID, err := c.allocator.AllocN(maxActiveGroups + 1)
	if err != nil || startID <= 0 || endID-startID != maxActiveGroups+1 {
		mlog.Warn(ctx, "ClusterStatsInit AllocN failed", mlog.Err(err))
		return 0, false
	}
	taskID := startID
	groupIDBegin := startID + 1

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

	const initVer = int64(1)
	analyzeVer := taskID
	analyzeTime := analyzeTimeOverride
	if analyzeTime == 0 {
		analyzeTime = tsoutil.ComposeTSByTime(time.Now())
	}
	attemptID := metautil.NewClusterSnapshotAttemptID()
	candidate := &clusteringpb.ClusterSnapshotRef{
		Scope:   proto.Clone(scope).(*clusteringpb.ClusterScope),
		Version: initVer,
		Path: metautil.BuildClusterStatsSnapshotAttemptPath(
			c.mt.CompactionStorageRoot(),
			scope.GetCollectionId(),
			scope.GetPartitionId(),
			scope.GetChannel(),
			scope.GetFieldId(),
			analyzeVer,
			initVer,
			attemptID,
		),
	}

	task := &indexpb.AnalyzeTask{
		CollectionID:        scope.GetCollectionId(),
		PartitionID:         scope.GetPartitionId(),
		FieldID:             scope.GetFieldId(),
		FieldName:           field.GetName(),
		FieldType:           field.GetDataType(),
		TaskID:              taskID,
		SegmentIDs:          segIDs,
		State:               indexpb.JobState_JobStateInit,
		Dim:                 dim,
		Scope:               proto.Clone(scope).(*clusteringpb.ClusterScope),
		CandidateSnapshot:   candidate,
		AnalyzeTime:         analyzeTime,
		ClusterGroupIdBegin: groupIDBegin,
		IsManual:            manual,
	}
	if err := c.analyzeMeta.AddAnalyzeTask(task); err != nil {
		mlog.Warn(ctx, "failed to persist ClusterStatsInit AnalyzeTask", mlog.Int64("taskID", taskID), mlog.Err(err))
		return 0, false
	}
	at := analyze.NewAnalyzeTask(task, c.mt, c.analyzeMeta)
	at.SetOnComplete(func(done *indexpb.AnalyzeTask) {
		if done != nil && done.GetCollectionID() > 0 {
			c.notifyCollection(done.GetCollectionID())
			return
		}
		c.signalWakeAll()
	})
	c.analyzeScheduler.Enqueue(at)
	mlog.Info(ctx, "scheduled ClusterStatsInit AnalyzeTask",
		mlog.Int64("taskID", taskID),
		mlog.FieldCollectionID(scope.GetCollectionId()),
		mlog.FieldPartitionID(scope.GetPartitionId()),
		mlog.String("channel", scope.GetChannel()),
		mlog.Int("segments", len(segIDs)),
		mlog.Int64("totalRows", totalRows),
		mlog.Int64("totalBytes", totalBytes),
		mlog.Bool("manual", manual))
	return taskID, true
}

func isPermanentClusterPublishError(err error) bool {
	return errors.Is(err, predicates.ErrNotMet) ||
		errors.Is(err, merr.ErrDataIntegrity) ||
		errors.Is(err, merr.ErrCollectionNotFound) ||
		errors.Is(err, merr.ErrParameterInvalid)
}

func (c *clusterMaintenanceController) reconcileCompletedInitTasks(ctx context.Context) (map[int64]struct{}, map[meta.ClusterScopeKey]struct{}) {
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

func (c *clusterMaintenanceController) reconcileOneInitTask(ctx context.Context, t *indexpb.AnalyzeTask) bool {
	scope := analyze.ResolveClusterTaskScope(t)
	scopeKey := meta.MakeClusterScopeKey(scope)
	needImmediateShuffle := false
	atomicReconciled := false

	if t.GetState() == indexpb.JobState_JobStateFinished {
		c.recordScopeSuccess(scopeKey)
		if pub := t.GetPublishedSnapshot(); pub != nil {
			candPath := t.GetCandidateSnapshot().GetPath()
			if candPath != "" && pub.GetPath() != candPath {
				mlog.Warn(ctx, "ClusterStatsInit publish rejected due to candidate attempt path mismatch",
					mlog.Int64("taskID", t.GetTaskID()),
					mlog.String("expectedPath", candPath),
					mlog.String("publishedPath", pub.GetPath()))
			} else if c.mt.ClusterScopeLive(scope) && c.initInputsNotTruncated(ctx, t) {
				view, commitView, abortView, prepErr := c.mt.DataViewManager.PrepareClusterStatsSnapshot(ctx, nil, pub)
				if prepErr != nil {
					if !isPermanentClusterPublishError(prepErr) {
						mlog.Warn(ctx, "ClusterStatsInit CAS prepare transient error; will retry reconciliation",
							mlog.Int64("taskID", t.GetTaskID()), mlog.Err(prepErr))
						return false
					}
					mlog.Info(ctx, "ClusterStatsInit CAS publish skipped (conflict)",
						mlog.Int64("taskID", t.GetTaskID()), mlog.Err(prepErr))
				} else if view != nil {
					if !c.mt.ClusterScopeLive(scope) || !c.initInputsNotTruncated(ctx, t) {
						abortView()
					} else {
						unlockLedger := c.mt.DeltaLedger().LockScope(scope)
						if syncErr := c.mt.DeltaLedger().EnsureScopeSyncedLocked(ctx, c.mt.Catalog, scope); syncErr != nil {
							unlockLedger()
							abortView()
							mlog.Warn(ctx, "ClusterStatsInit ledger dirty sync failed before publish; will retry",
								mlog.Int64("taskID", t.GetTaskID()), mlog.Err(syncErr))
							return false
						}
						liveTask, preReadErr, updErr := c.analyzeMeta.WithLiveFinishedTaskForPublish(
							ctx,
							t.GetTaskID(),
							func(analyzeAction metastore.UpdateAction, applyAnalyze func()) error {
								if !c.mt.ClusterScopeLive(scope) || !c.initInputsNotTruncated(ctx, t) {
									return merr.WrapErrDataIntegrityMsg("ClusterStatsInit task %d inputs truncated before commit", t.GetTaskID())
								}
								ledgerAction, applyLedger := c.mt.DeltaLedger().PrepareInitAction(scope, pub.GetVersion())
								actions := []metastore.UpdateAction{metastore.SaveDataView(view), ledgerAction, analyzeAction}
								if c.mt.Catalog != nil {
									if err := c.mt.Catalog.Update(ctx, actions...); err != nil {
										return err
									}
								}
								applyLedger()
								applyAnalyze()
								return nil
							},
						)
						if preReadErr != nil {
							unlockLedger()
							abortView()
							mlog.Warn(ctx, "ClusterStatsInit AnalyzeTask verification read failed; will retry",
								mlog.Int64("taskID", t.GetTaskID()), mlog.Err(preReadErr))
							return false
						}
						if !liveTask {
							unlockLedger()
							abortView()
							mlog.Info(ctx, "ClusterStatsInit task was concurrently aborted or reconciled; skipping V=1 publish",
								mlog.Int64("taskID", t.GetTaskID()))
							return false
						}
						if updErr != nil {
							unlockLedger()
							abortView()
							alreadyLanded, conflicted := c.mt.ReconcilePersistedClusterPublish(ctx, scope, nil, pub, updErr)
							if alreadyLanded {
								needImmediateShuffle = true
								c.mu.Lock()
								c.pendingPostInitShuf[t.GetCollectionID()] = struct{}{}
								c.mu.Unlock()
								if snap, err := c.loadSnapshot(ctx, pub); err == nil && snap != nil {
									c.syncScopeClusterStateAndMetrics(scope, snap)
								}
								mlog.Info(ctx, "ClusterStatsInit reconciled already-landed V=1 snapshot after ambiguous Catalog.Update",
									mlog.Int64("taskID", t.GetTaskID()),
									mlog.Int64("version", pub.GetVersion()))
							} else if !conflicted && !isPermanentClusterPublishError(updErr) {
								mlog.Warn(ctx, "ClusterStatsInit atomic Catalog.Update transient error; will retry",
									mlog.Int64("taskID", t.GetTaskID()), mlog.Err(updErr))
								return false
							} else {
								mlog.Info(ctx, "ClusterStatsInit atomic publish conflicted or superseded; retiring task",
									mlog.Int64("taskID", t.GetTaskID()), mlog.Err(updErr))
							}
						} else {
							unlockLedger()
							commitView()
							atomicReconciled = true
							needImmediateShuffle = true
							c.mu.Lock()
							c.pendingPostInitShuf[t.GetCollectionID()] = struct{}{}
							c.mu.Unlock()
							if snap, err := c.loadSnapshot(ctx, pub); err == nil && snap != nil {
								c.syncScopeClusterStateAndMetrics(scope, snap)
							}
							mlog.Info(ctx, "ClusterStatsInit atomically published V=1 snapshot",
								mlog.Int64("taskID", t.GetTaskID()),
								mlog.Int64("version", pub.GetVersion()))
						}
					}
				}
			}
		}
	} else if t.GetState() == indexpb.JobState_JobStateFailed {
		c.recordScopeFailure(scopeKey)
	}

	if !atomicReconciled {
		if err := c.analyzeMeta.MarkReconciled(t.GetTaskID()); err != nil {
			mlog.Warn(ctx, "failed to mark ClusterStatsInit task reconciled; will retry",
				mlog.Int64("taskID", t.GetTaskID()), mlog.Err(err))
			return needImmediateShuffle
		}
	}
	if !t.GetIsManual() {
		_ = c.analyzeMeta.DropTerminalClusterTask(ctx, t.GetTaskID(), scope)
	}
	return needImmediateShuffle
}

// initInputsNotTruncated verifies that at least one input segment of Init is still healthy
// or has a healthy transitive compaction descendant in the target collection/partition.
// Never treats seg.GetCompacted() == true on a Dropped segment as live by itself, because
// TruncateChannelByTime only drops healthy descendants while compacted ancestors remain Dropped+Compacted=true.
func (c *clusterMaintenanceController) initInputsNotTruncated(ctx context.Context, t *indexpb.AnalyzeTask) bool {
	if len(t.GetSegmentIDs()) == 0 {
		return true
	}
	const maxTransitiveDescendants = 4096
	targetCollID := t.GetCollectionID()
	targetPartID := t.GetPartitionID()
	matchesTargetScope := func(seg *meta.SegmentInfo) bool {
		if !meta.IsSegmentHealthy(seg) {
			return false
		}
		if targetCollID > 0 && seg.GetCollectionID() != targetCollID {
			return false
		}
		if targetPartID > 0 && seg.GetPartitionID() != targetPartID {
			return false
		}
		return true
	}

	visited := make(map[int64]struct{}, len(t.GetSegmentIDs()))
	queue := make([]int64, 0, len(t.GetSegmentIDs()))
	for _, segID := range t.GetSegmentIDs() {
		if segID <= 0 {
			continue
		}
		if _, seen := visited[segID]; seen {
			continue
		}
		visited[segID] = struct{}{}
		queue = append(queue, segID)
	}

	for len(queue) > 0 && len(visited) <= maxTransitiveDescendants {
		curID := queue[0]
		queue = queue[1:]

		if seg := c.mt.GetHealthySegment(ctx, curID); matchesTargetScope(seg) {
			return true
		}
		children, _ := c.mt.GetCompactionTo(curID)
		for _, child := range children {
			if child == nil {
				continue
			}
			if matchesTargetScope(child) {
				return true
			}
			cid := child.GetID()
			if _, seen := visited[cid]; !seen && len(visited) < maxTransitiveDescendants {
				visited[cid] = struct{}{}
				queue = append(queue, cid)
			}
		}
	}
	return false
}

func (c *clusterMaintenanceController) syncScopeClusterStateAndMetrics(scope *clusteringpb.ClusterScope, snap *clusterutil.Snapshot) {
	if c == nil || c.mt == nil || scope == nil || snap == nil || snap.Metadata() == nil {
		return
	}
	md := snap.Metadata()
	var specialGroupID int64
	var drainingGroups, protectedItems int

	for _, gs := range md.GetGroups() {
		if gs == nil {
			continue
		}
		if len(gs.GetFromGroupIds()) > 0 {
			protectedItems++
		}
		if gs.GetIsNullGroup() {
			specialGroupID = gs.GetGroupId()
			continue
		}
		if gs.GetDisableVersion() > 0 {
			drainingGroups++
		}
	}
	c.mt.UpdateClusterSpecialGroupID(scope, specialGroupID)
	metrics.ClusterDrainingGroupsCount.WithLabelValues().Set(float64(drainingGroups))
	metrics.ClusterProtectedLineageItemsCount.WithLabelValues().Set(float64(protectedItems))
}

func (c *clusterMaintenanceController) loadSnapshot(ctx context.Context, ref *clusteringpb.ClusterSnapshotRef) (*clusterutil.Snapshot, error) {
	if ref == nil || ref.GetPath() == "" || c.mt == nil || c.mt.ChunkManager == nil {
		return nil, nil
	}
	return c.mt.LoadClusterStatsSnapshot(ctx, ref.GetPath(), ref)
}

func segmentGateTimestamp(seg *meta.SegmentInfo) uint64 {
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

func (c *clusterMaintenanceController) evaluateScope(
	ctx context.Context,
	coll *meta.CollectionInfo,
	ref *clusteringpb.ClusterSnapshotRef,
) {
	scope := ref.GetScope()
	if scope == nil {
		return
	}
	scopeKey := meta.MakeClusterScopeKey(scope)
	if c.inFailureBackoff(scopeKey) || c.hasActiveRefreshTask(scopeKey) || c.hasActiveInitTask(scope) {
		return
	}

	snap, err := c.loadSnapshot(ctx, ref)
	if err != nil || snap == nil {
		return
	}
	md := snap.Metadata()

	freshLease, err := c.mt.DataViewManager.Latest(ctx, scope.GetCollectionId())
	if err != nil || freshLease == nil {
		return
	}
	freshPart := dataview.ClusterPartition(freshLease.DataView(), scope)
	if !slices.ContainsFunc(freshPart.GetClusterStats(), func(current *clusteringpb.ClusterSnapshotRef) bool {
		return proto.Equal(current, ref)
	}) {
		freshLease.Deref()
		return
	}
	partSegIDs := slices.Clone(freshPart.GetSegmentIds())
	freshLease.Deref()

	c.syncScopeClusterStateAndMetrics(scope, snap)

	analyzeTime := md.GetAnalyzeTime()
	snapVer := md.GetVersion()

	cfg := &Params.DataCoordCfg
	repairGroups := policy.CollectSnapshotRepairGroups(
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
				segTs := segmentGateTimestamp(seg)
				if segTs > 0 && segTs < analyzeTime {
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
	if !hasUnconvergedL2Group {
		if len(c.mt.ActiveClusterRepairGroupPlans(scope)) > 0 {
			hasUnconvergedL2Group = true
		} else if c.compactionTaskMeta != nil && len(c.compactionTaskMeta.ActiveL2ClusterShuffleGroupPlans(scope)) > 0 {
			hasUnconvergedL2Group = true
		}
	}

	openSnap := c.mt.DeltaLedger().PeekOpenBatch(scope, snapVer)
	metrics.ClusterOpenBatchDeltaFiles.WithLabelValues().Set(float64(openSnap.OpenFileCount))
	metrics.ClusterOpenBatchChangedRows.WithLabelValues().Set(float64(openSnap.OpenChangedRows))
	metrics.ClusterInflightMinVersion.WithLabelValues().Set(float64(openSnap.MinInflightVer))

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
	//   (d) delta_threshold: !hasUnconvergedL2Group && OpenChangedRows >= 10000 && OpenChangedRows / max(1, currentL2Rows) >= 0.15
	triggerReason := ""
	switch {
	case hasPendingSealed:
		triggerReason = "sealed_retry"
	case snapVer == 1 && !openBatchEmpty:
		triggerReason = "first_calibration"
	case openSnap.OpenFileCount >= maxPendingFiles:
		triggerReason = "delta_file_cap"
	case !hasUnconvergedL2Group &&
		openSnap.OpenChangedRows >= minDeltaRows &&
		float64(openSnap.OpenChangedRows)/float64(max(int64(1), currentL2Rows)) >= deltaRatioThr:
		triggerReason = "delta_threshold"
	}
	if triggerReason == "" {
		return
	}

	sealed, err := c.mt.DeltaLedger().SealForRefresh(ctx, c.mt.Catalog, scope, snapVer)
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
	leasedPart := dataview.ClusterPartition(refreshLease.DataView(), scope)
	if !slices.ContainsFunc(leasedPart.GetClusterStats(), func(current *clusteringpb.ClusterSnapshotRef) bool {
		return proto.Equal(current, ref)
	}) {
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
			c.mt.CompactionStorageRoot(),
			scope.GetCollectionId(),
			scope.GetPartitionId(),
			scope.GetChannel(),
			scope.GetFieldId(),
			analyzeVer,
			nextVer,
			attemptID,
		),
	}

	rt := newClusterRefreshTask(
		taskID,
		splitGroupIDBegin,
		scope,
		ref,
		candidate,
		sealed,
		refreshLease,
		c.mt,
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
		mlog.Int64("taskID", taskID),
		mlog.String("reason", triggerReason),
		mlog.FieldCollectionID(scope.GetCollectionId()),
		mlog.FieldPartitionID(scope.GetPartitionId()),
		mlog.String("channel", scope.GetChannel()),
		mlog.Int64("analyzeVer", analyzeVer),
		mlog.Int64("fromVer", snapVer),
		mlog.Int64("toVer", nextVer),
		mlog.Int64("minInflightVer", sealed.GetMinInflightVersion()),
		mlog.Int("deltaLogs", len(sealed.GetDeltaLogIds())))
}

func (c *clusterMaintenanceController) onRefreshTerminal(
	doneTask *clusterRefreshTask,
	scope *clusteringpb.ClusterScope,
	scopeKey meta.ClusterScopeKey,
	published *clusteringpb.ClusterSnapshotRef,
	succeeded bool,
) {
	c.mu.Lock()
	if c.inFlightRefreshes[scopeKey] == doneTask {
		delete(c.inFlightRefreshes, scopeKey)
	}
	c.mu.Unlock()

	if doneTask.GetTaskState() == indexpb.JobState_JobStateFailed {
		c.recordScopeFailure(scopeKey)
		return
	}
	if succeeded && published != nil {
		c.recordScopeSuccess(scopeKey)
		if snap, err := c.loadSnapshot(context.Background(), published); err == nil && snap != nil {
			c.syncScopeClusterStateAndMetrics(scope, snap)
		}
		c.mu.Lock()
		c.pendingPostInitShuf[scope.GetCollectionId()] = struct{}{}
		c.mu.Unlock()
		c.notifyCollection(scope.GetCollectionId())
	}
}
