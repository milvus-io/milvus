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
	"fmt"
	"math"
	"reflect"
	"sync"
	"time"

	"github.com/samber/lo"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/targets"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/logutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type TickerType int8

const (
	L0Ticker TickerType = iota + 1
	ClusteringTicker
	SingleTicker
	BumpSchemaVersionTicker
	StorageVersionTicker
	TargetTicker
)

type TriggerManager interface {
	Start()
	Stop()
	OnCollectionUpdate(collectionID int64)
	ManualTrigger(ctx context.Context, req *milvuspb.ManualCompactionRequest) (UniqueID, error)
	InitForceMergeMemoryQuerier(nodeManager session.NodeManager, mixCoord types.MixCoord, session sessionutil.SessionInterface)
}

var _ TriggerManager = (*CompactionTriggerManager)(nil)

// CompactionTriggerManager registers Triggers to TriggerType
// so that when the certain TriggerType happens, the corresponding triggers can
// trigger the correct compaction plans.
type CompactionTriggerManager struct {
	inspector CompactionInspector
	handler   meta.Handler
	allocator allocator.Allocator

	meta                 *meta.Meta
	indexMeta            *index.IndexMeta
	compactionTaskMeta   *ctask.CompactionTaskMeta
	compactionTargetMeta *targets.CompactionTargetMeta
	policies             map[TickerType]policy.CompactionPolicy

	l0Policy                    *policy.L0CompactionPolicy
	clusteringPolicy            *policy.ClusteringCompactionPolicy
	clusterIndexPolicy          *policy.ClusterIndexPolicy
	clusterMaintenance          *clusterMaintenanceController
	singlePolicy                *policy.SingleCompactionPolicy
	forceMergePolicy            *policy.ForceMergeCompactionPolicy
	upgradeStorageVersionPolicy *policy.StorageVersionUpgradePolicy
	bumpSchemaVersionPolicy     *policy.BumpSchemaVersionPolicy
	targetReconciler            *targets.CompactionTargetReconciler

	ctxOnce sync.Once
	ctx     context.Context
	cancel  context.CancelFunc
	closeWg sync.WaitGroup
}

func NewCompactionTriggerManager(alloc allocator.Allocator, handler meta.Handler, inspector CompactionInspector, mt *meta.Meta,
	indexMeta *index.IndexMeta, compactionTaskMeta *ctask.CompactionTaskMeta, partitionStatsMeta *partitionstats.PartitionStatsMeta, compactionTargetMeta *targets.CompactionTargetMeta,
	versionManager index.IndexEngineVersionManager,
) *CompactionTriggerManager {
	m := &CompactionTriggerManager{
		allocator:            alloc,
		handler:              handler,
		inspector:            inspector,
		meta:                 mt,
		indexMeta:            indexMeta,
		compactionTaskMeta:   compactionTaskMeta,
		compactionTargetMeta: compactionTargetMeta,
		policies:             make(map[TickerType]policy.CompactionPolicy),
	}
	// Initialize policies and keep separate pointers for frequently accessed ones

	m.l0Policy = policy.NewL0CompactionPolicy(mt, alloc)
	m.clusteringPolicy = policy.NewClusteringCompactionPolicy(mt, compactionTaskMeta, partitionStatsMeta, m.allocator, m.handler)
	m.clusterIndexPolicy = policy.NewClusterIndexPolicy(mt, indexMeta, compactionTaskMeta, m.allocator, m.handler)
	m.singlePolicy = policy.NewSingleCompactionPolicy(mt, indexMeta, m.allocator, m.handler)

	m.forceMergePolicy = policy.NewForceMergeCompactionPolicy(mt, indexMeta, m.allocator, m.handler)
	m.upgradeStorageVersionPolicy = policy.NewStorageVersionUpgradePolicy(mt, m.allocator, m.handler, versionManager)
	m.bumpSchemaVersionPolicy = policy.NewBumpSchemaVersionPolicy(mt, m.allocator, m.handler)
	if Params.DataCoordCfg.EnableTargetBasedCompaction.GetAsBool() {
		m.targetReconciler = targets.NewCompactionTargetReconciler(mt, indexMeta, compactionTargetMeta, handler)
	}

	// Initialize policies map for ticker handling (ClusterIndexPolicy permanently replaces legacy ClusteringPolicy).
	m.policies[L0Ticker] = m.l0Policy
	m.policies[ClusteringTicker] = m.clusterIndexPolicy
	m.policies[SingleTicker] = m.singlePolicy
	m.policies[BumpSchemaVersionTicker] = m.bumpSchemaVersionPolicy
	m.policies[StorageVersionTicker] = m.upgradeStorageVersionPolicy
	if m.targetReconciler != nil {
		m.policies[TargetTicker] = m.targetReconciler
	}
	return m
}

// InitClusterMaintenance wires the ClusterStatsInit / ClusterStatsRefresh maintenance controller
// onto GlobalScheduler and AnalyzeInspector completion wakeups.
func (m *CompactionTriggerManager) InitClusterMaintenance(
	analyzeMeta *analyze.AnalyzeMeta,
	analyzeScheduler globalTask.GlobalScheduler,
	analyzeInspector interface{ SetOnStatsTaskComplete(func()) },
) {
	if m == nil {
		return
	}
	m.clusterMaintenance = newClusterMaintenanceController(
		m.meta,
		m.allocator,
		analyzeMeta,
		analyzeScheduler,
		func(ctx context.Context, collectionID int64) bool {
			if m.clusterIndexPolicy == nil || m.inspector == nil || m.inspector.isFull() {
				return false
			}
			views, _, err := m.clusterIndexPolicy.TriggerOneCollection(ctx, collectionID, false)
			if err != nil || len(views) == 0 {
				return false
			}
			return m.notify(ctx, policy.TriggerTypeClusterShuffle, views, true)
		},
	)
	m.clusterMaintenance.setCatalogs(m.indexMeta, m.compactionTaskMeta)
	if !isNilAnalyzeInspector(analyzeInspector) {
		analyzeInspector.SetOnStatsTaskComplete(m.clusterMaintenance.signalWake)
	}
}

func isNilAnalyzeInspector(v interface{ SetOnStatsTaskComplete(func()) }) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

// ActiveClusterRefreshSnapshots returns in-flight standalone clusterRefreshTask expected and candidate snapshot refs for GC pinning.
func (m *CompactionTriggerManager) ActiveClusterRefreshSnapshots() (expected, candidates []*clusteringpb.ClusterSnapshotRef) {
	if m == nil || m.clusterMaintenance == nil {
		return nil, nil
	}
	return m.clusterMaintenance.activeRefreshSnapshots()
}

// AbortClusterCollectionTasks aborts in-flight ClusterStatsInit and standalone ClusterStatsRefresh tasks for collectionID.
func (m *CompactionTriggerManager) AbortClusterCollectionTasks(ctx context.Context, collectionID int64) {
	if m == nil || m.clusterMaintenance == nil {
		return
	}
	m.clusterMaintenance.abortCollectionTasks(ctx, collectionID)
}

// AbortClusterPartitionTasks aborts in-flight ClusterStatsInit and standalone ClusterStatsRefresh tasks for dropped partitions.
func (m *CompactionTriggerManager) AbortClusterPartitionTasks(ctx context.Context, collectionID int64, partitionIDs ...int64) {
	if m == nil || m.clusterMaintenance == nil {
		return
	}
	m.clusterMaintenance.abortPartitionTasks(ctx, collectionID, partitionIDs...)
}

// ClearClusterCollectionMaintenance clears in-memory per-scope maintenance backoff state on collection drop.
func (m *CompactionTriggerManager) ClearClusterCollectionMaintenance(collectionID int64) {
	if m == nil || m.clusterMaintenance == nil {
		return
	}
	m.clusterMaintenance.clearCollectionState(collectionID)
}

// PatrolClusterMaintenance executes one synchronous ClusterStatsInit / ClusterStatsRefresh patrol cycle.
func (m *CompactionTriggerManager) PatrolClusterMaintenance(ctx context.Context) {
	if m == nil || m.clusterMaintenance == nil {
		return
	}
	m.clusterMaintenance.runOnce(ctx, maintenancePatrol)
}

// SignalClusterMaintenance wakes the maintenance controller when a ClusterStatsInit task finishes.
func (m *CompactionTriggerManager) SignalClusterMaintenance() {
	if m == nil || m.clusterMaintenance == nil {
		return
	}
	m.clusterMaintenance.signalWake()
}

// InitForceMergeMemoryQuerier initializes the topology querier for force merge auto calculation
func (m *CompactionTriggerManager) InitForceMergeMemoryQuerier(nodeManager session.NodeManager, mixCoord types.MixCoord, session sessionutil.SessionInterface) {
	if m.forceMergePolicy != nil {
		querier := view.NewMetricsNodeMemoryQuerier(nodeManager, mixCoord, session)
		m.forceMergePolicy.SetTopologyQuerier(querier)
	}
}

// OnCollectionUpdate notifies L0Policy about latest collection's L0 segment changes
// This tells the l0 triggers about which collections are active
func (m *CompactionTriggerManager) OnCollectionUpdate(collectionID int64) {
	m.l0Policy.OnCollectionUpdate(collectionID)
}

func (m *CompactionTriggerManager) lifecycleCtx() context.Context {
	m.ctxOnce.Do(func() {
		m.ctx, m.cancel = context.WithCancel(context.Background())
	})
	return m.ctx
}

func (m *CompactionTriggerManager) Start() {
	ctx := m.lifecycleCtx()
	m.closeWg.Add(1)
	go func() {
		defer m.closeWg.Done()
		m.loop(ctx)
	}()
}

func (m *CompactionTriggerManager) Stop() {
	_ = m.lifecycleCtx()
	if m.cancel != nil {
		m.cancel()
	}
	m.closeWg.Wait()
}

func (m *CompactionTriggerManager) loop(ctx context.Context) {
	defer logutil.LogPanic()

	log := mlog.With()
	l0Ticker := time.NewTicker(Params.DataCoordCfg.L0CompactionTriggerInterval.GetAsDuration(time.Second))
	defer l0Ticker.Stop()
	patrolInterval := max(100*time.Millisecond, Params.DataCoordCfg.ClusterIndexRefreshPatrolInterval.GetAsDuration(time.Second))
	clusteringTicker := time.NewTicker(patrolInterval)
	defer clusteringTicker.Stop()
	wakeCh := m.clusterMaintenance.wakeChan()
	singleTicker := time.NewTicker(Params.DataCoordCfg.MixCompactionTriggerInterval.GetAsDuration(time.Second))
	defer singleTicker.Stop()
	storageVersionTicker := time.NewTicker(Params.DataCoordCfg.MixCompactionTriggerInterval.GetAsDuration(time.Second))
	defer storageVersionTicker.Stop()
	bumpSchemaVersionTicker := time.NewTicker(Params.DataCoordCfg.BumpSchemaVersionCompactionTriggerInterval.GetAsDuration(time.Second))
	defer bumpSchemaVersionTicker.Stop()
	targetTicker := time.NewTicker(Params.DataCoordCfg.MixCompactionTriggerInterval.GetAsDuration(time.Second))
	defer targetTicker.Stop()
	log.Info(ctx, "Compaction trigger manager start")
	for {
		select {
		case <-ctx.Done():
			log.Info(ctx, "Compaction trigger manager checkLoop quit")
			return
		case <-l0Ticker.C:
			m.handleTicker(ctx, L0Ticker)
		case <-clusteringTicker.C:
			if m.clusterMaintenance != nil {
				m.clusterMaintenance.runOnce(ctx, maintenancePatrol)
			} else {
				m.handleTicker(ctx, ClusteringTicker)
			}
		case <-wakeCh:
			if m.clusterMaintenance != nil {
				m.clusterMaintenance.runOnce(ctx, maintenanceWake)
			}
		case <-singleTicker.C:
			m.handleTicker(ctx, SingleTicker)
		case <-storageVersionTicker.C:
			m.handleTicker(ctx, StorageVersionTicker)
		case <-bumpSchemaVersionTicker.C:
			m.handleTicker(ctx, BumpSchemaVersionTicker)
		case <-targetTicker.C:
			if _, exists := m.policies[TargetTicker]; exists {
				m.handleTicker(ctx, TargetTicker)
			}
		case segID := <-meta.GetStatsTaskChSingleton():
			m.handleSortSignal(ctx, segID)
		}
	}
}

// handleSortSignal submits the sort compaction of a segment sent to the stats
// task channel after its flush, or by the clustering compaction that wrote it.
func (m *CompactionTriggerManager) handleSortSignal(ctx context.Context, segID int64) {
	mlog.Info(ctx, "receive new segment to trigger sort compaction", mlog.Int64("segmentID", segID))
	cv := m.singlePolicy.TriggerSegmentSortCompaction(ctx, segID)
	if cv == nil {
		mlog.Warn(ctx, "segment no need to do sort compaction", mlog.Int64("segmentID", segID))
		return
	}
	segment := m.meta.GetSegment(ctx, segID)
	if segment == nil {
		mlog.Warn(ctx, "segment not found", mlog.Int64("segmentID", segID))
		return
	}
	// A clustering compaction writes its outputs invisible and holds its task
	// until they are sorted, so capping their sorts could deadlock it. A capped
	// sort of a flushed segment is left to the sort sweep, so it is capped only
	// while the sweep runs.
	clusteringOutput := segment.GetIsInvisible() && segment.GetCreatedByCompaction()
	groupOutput := m.meta.GroupSortCandidates(segment.GetCollectionID())[segID]
	m.notify(ctx, policy.TriggerTypeSort, []view.CompactionView{cv}, !clusteringOutput && !groupOutput && m.singlePolicy.Enable())
}

func (m *CompactionTriggerManager) handleTicker(ctx context.Context, tickerType TickerType) {
	if ctx.Err() != nil {
		return
	}
	if tickerType == SingleTicker && m.meta != nil && m.singlePolicy != nil {
		m.scheduleRequiredGroupSort(ctx)
		if ctx.Err() != nil {
			return
		}
	}
	pol, exists := m.policies[tickerType]
	if tickerType == ClusteringTicker && !Params.DataCoordCfg.ClusterIndexEnable.GetAsBool() && m.clusteringPolicy != nil {
		pol, exists = m.clusteringPolicy, true
	}
	if !exists {
		mlog.Warn(ctx, "Policy not found for ticker type", mlog.Any("tickerType", tickerType))
		return
	}

	trigger := pol.Trigger
	if !pol.Enable() {
		bump, ok := pol.(*policy.BumpSchemaVersionPolicy)
		if !ok {
			return
		}
		// Materializing DDL must make progress even when optional cleanup is off.
		trigger = bump.TriggerRequired
	}

	if m.inspector.isFull() {
		mlog.RatedInfo(ctx, rate.Limit(10), "Skip dispatching compaction events since inspector is full",
			mlog.String("policy", pol.Name()))
		return
	}

	events, err := trigger(ctx)
	if err != nil {
		mlog.Warn(ctx, "Fail to trigger policy", mlog.String("policy", pol.Name()), mlog.Err(err))
		return
	}
	if ctx.Err() != nil {
		return
	}
	// Submit sorts first: mix compaction and index builds only take sorted segments.
	m.notify(ctx, policy.TriggerTypeSort, events[policy.TriggerTypeSort], true)
	for triggerType, views := range events {
		if ctx.Err() != nil {
			return
		}
		if triggerType == policy.TriggerTypeSort || len(views) == 0 {
			continue
		}
		m.notify(ctx, triggerType, views, true)
	}
}

// A staged group can hold a root task until its output is sorted. Schedule one
// required sort independently of the automatic-compaction switch and task cap;
// repeating the sweep also restores the dependency after coordinator restart.
func (m *CompactionTriggerManager) scheduleRequiredGroupSort(ctx context.Context) {
	const maxRequiredGroupSortBatch = 16
	candidates := m.meta.GroupSortCandidates(0)
	if len(candidates) == 0 {
		return
	}
	running := m.inspector.getCompactionTasksNum(func(task ctask.CompactionTask) bool {
		return task.GetTaskProto().GetType() == datapb.CompactionType_SortCompaction
	})
	if running >= maxRequiredGroupSortBatch {
		return
	}
	budget := maxRequiredGroupSortBatch - running
	var views []view.CompactionView
	for id := range candidates {
		if ctx.Err() != nil {
			return
		}
		cv := m.singlePolicy.TriggerSegmentSortCompaction(ctx, id)
		if cv != nil {
			views = append(views, cv)
			if len(views) >= budget {
				break
			}
		}
	}
	if len(views) > 0 {
		m.notify(ctx, policy.TriggerTypeSort, views, false)
	}
}

func (m *CompactionTriggerManager) ManualTrigger(ctx context.Context, req *milvuspb.ManualCompactionRequest) (UniqueID, error) {
	lifecycleCtx := m.lifecycleCtx()
	if lifecycleCtx.Err() != nil {
		return 0, merr.WrapErrServiceUnavailable("compaction trigger manager is stopped")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	ctx, cancel := contextutil.MergeContext(ctx, lifecycleCtx)
	defer cancel()

	collectionID := req.GetCollectionID()
	isClustering := req.GetMajorCompaction()
	isL0 := req.GetL0Compaction()
	targetSize := req.GetTargetSize()
	mlog.Info(ctx, "receive manual trigger",
		mlog.FieldCollectionID(collectionID),
		mlog.Bool("is clustering", isClustering),
		mlog.Bool("is l0", isL0),
		mlog.Int64("targetSize", targetSize))

	collection, err := m.handler.GetCollection(ctx, collectionID)
	if err != nil {
		if lifecycleCtx.Err() != nil {
			return 0, merr.WrapErrServiceUnavailable("compaction trigger manager is stopped")
		}
		return 0, err
	}
	if collection == nil {
		return 0, merr.WrapErrCollectionNotFound(collectionID)
	}
	if collection.IsExternal() {
		return 0, merr.WrapErrParameterInvalidMsg(
			"compaction is not supported for external collection")
	}
	if IsTargetBasedManualRewriteCompactionRequest(req) {
		id, err := m.saveManualRewriteCompactionTarget(ctx, req)
		if err != nil && lifecycleCtx.Err() != nil {
			return 0, merr.WrapErrServiceUnavailable("compaction trigger manager is stopped")
		}
		return id, err
	}

	var triggerID UniqueID
	var views []view.CompactionView

	events := make(map[policy.CompactionTriggerType][]view.CompactionView, 0)
	if targetSize != 0 {
		views, triggerID, err = m.forceMergePolicy.TriggerOneCollection(ctx, collectionID, targetSize)
		events[policy.TriggerTypeForceMerge] = views
	} else if isL0 {
		views, triggerID, err = m.l0Policy.TriggerOneCollection(ctx, collectionID)
		events[policy.TriggerTypeLevelZeroViewManual] = views
	} else if isClustering {
		if Params.DataCoordCfg.ClusterIndexEnable.GetAsBool() {
			if !Params.DataCoordCfg.EnableCompaction.GetAsBool() {
				return 0, nil
			}
			views, triggerID, err = m.clusterIndexPolicy.TriggerOneCollection(ctx, collectionID, true)
			if err == nil && len(views) == 0 && m.clusterMaintenance != nil {
				var scheduled bool
				triggerID, scheduled, err = m.clusterMaintenance.triggerInitialAnalyzeForCollection(ctx, collection)
				if err == nil && scheduled {
					return triggerID, nil
				}
			}
			if len(views) > 0 {
				events[policy.TriggerTypeClusterShuffle] = views
			}
		} else if m.clusteringPolicy != nil {
			views, triggerID, err = m.clusteringPolicy.TriggerOneCollection(ctx, collectionID, true)
			events[policy.TriggerTypeClustering] = views
		}
	}
	if err != nil {
		if lifecycleCtx.Err() != nil {
			return 0, merr.WrapErrServiceUnavailable("compaction trigger manager is stopped")
		}
		return 0, err
	}
	enqueued := false
	if len(events) > 0 {
		for triggerType, views := range events {
			if m.notify(ctx, triggerType, views, false) {
				enqueued = true
			}
		}
	}
	if enqueued {
		if lifecycleCtx.Err() != nil || ctx.Err() != nil {
			mlog.Warn(ctx, "manual compaction tasks already enqueued before cancellation; returning triggerID",
				mlog.Int64("triggerID", triggerID),
				mlog.FieldCollectionID(collectionID))
		}
		return triggerID, nil
	}
	if lifecycleCtx.Err() != nil {
		return 0, merr.WrapErrServiceUnavailable("compaction trigger manager is stopped")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return triggerID, nil
}

func isManualRewriteCompactionRequest(req *milvuspb.ManualCompactionRequest) bool {
	return req != nil &&
		!req.GetMajorCompaction() &&
		!req.GetL0Compaction() &&
		req.GetTargetSize() == 0
}

func IsTargetBasedManualRewriteCompactionRequest(req *milvuspb.ManualCompactionRequest) bool {
	return Params.DataCoordCfg.EnableTargetBasedCompaction.GetAsBool() &&
		isManualRewriteCompactionRequest(req)
}

func (m *CompactionTriggerManager) saveManualRewriteCompactionTarget(ctx context.Context, req *milvuspb.ManualCompactionRequest) (UniqueID, error) {
	if req.GetPartitionId() > 0 || req.GetChannel() != "" {
		return 0, merr.WrapErrParameterInvalidMsg(
			"target-based manual rewrite compaction does not support partition or channel filters")
	}
	if m.meta == nil {
		return 0, merr.WrapErrServiceInternal("data coord meta is not initialized")
	}
	if m.meta.IsCollectionCompactionBlocked(req.GetCollectionID()) {
		return 0, merr.WrapErrCompactionBlocked(fmt.Sprintf(
			"collection %d has pending snapshot or unloaded snapshot RefIndex",
			req.GetCollectionID()))
	}
	targetMeta := m.compactionTargetMeta
	if targetMeta == nil {
		return 0, merr.WrapErrServiceInternal("compaction target meta is not initialized")
	}
	record, err := targets.NewManualRewriteCompactionTarget(req.GetCollectionID(), req.GetSegmentIds()).Create(ctx, m.allocator)
	if err != nil {
		return 0, err
	}
	if err := targetMeta.SaveCompactionTarget(ctx, record); err != nil {
		return 0, err
	}
	return record.GetTargetID(), nil
}

func (m *CompactionTriggerManager) triggerViewForCompaction(ctx context.Context, eventType policy.CompactionTriggerType,
	cv view.CompactionView,
) ([]view.CompactionView, string) {
	switch eventType {
	case policy.TriggerTypeLevelZeroViewIDLE:
		cv, reason := cv.ForceTrigger()
		return []view.CompactionView{cv}, reason

	case policy.TriggerTypeLevelZeroViewManual, policy.TriggerTypeForceMerge:
		return cv.ForceTriggerAll()

	default:
		outView, reason := cv.Trigger()
		return []view.CompactionView{outView}, reason
	}
}

// notify submits the views of one trigger type. When capped, it stops once the
// inspector is full and leaves the rest to later runs.
func (m *CompactionTriggerManager) notify(ctx context.Context, eventType policy.CompactionTriggerType, views []view.CompactionView, capped bool) (enqueued bool) {
	log := mlog.With()
	log.Debug(ctx, "Start to trigger compactions", mlog.String("eventType", eventType.String()))
	for _, cv := range views {
		if ctx.Err() != nil {
			return
		}
		outViews, reason := m.triggerViewForCompaction(ctx, eventType, cv)
		for _, outView := range outViews {
			if ctx.Err() != nil {
				return
			}
			if outView != nil {
				if capped && m.inspector.isFull() {
					log.RatedInfo(ctx, rate.Limit(1), "Stop submitting compactions since inspector is full",
						mlog.String("eventType", eventType.String()))
					return
				}
				log.Info(ctx, "Success to trigger a compaction, try to submit",
					mlog.String("eventType", eventType.String()),
					mlog.String("reason", reason),
					mlog.String("output view", outView.String()),
					mlog.Int64("triggerID", outView.GetTriggerID()))

				switch eventType {
				case policy.TriggerTypeLevelZeroViewChange, policy.TriggerTypeLevelZeroViewIDLE, policy.TriggerTypeLevelZeroViewManual:
					if m.SubmitL0ViewToScheduler(ctx, outView) {
						enqueued = true
					}
				case policy.TriggerTypeClustering:
					if m.SubmitClusteringViewToScheduler(ctx, outView) {
						enqueued = true
					}
				case policy.TriggerTypeClusterShuffle:
					if m.SubmitClusterShuffleViewToScheduler(ctx, outView) {
						enqueued = true
					}
				case policy.TriggerTypeSingle, policy.TriggerTypeSort, policy.TriggerTypeStorageVersionUpgrade:
					if m.SubmitSingleViewToScheduler(ctx, outView, eventType) {
						enqueued = true
					}
				case policy.TriggerTypeForceMerge:
					if m.SubmitForceMergeViewToScheduler(ctx, outView) {
						enqueued = true
					}
				case policy.TriggerTypeBumpSchemaVersion:
					if m.SubmitBumpSchemaVersionViewToScheduler(ctx, outView) {
						enqueued = true
					}
				}
			}
		}
	}
	return enqueued
}

func (m *CompactionTriggerManager) SubmitL0ViewToScheduler(ctx context.Context, cv view.CompactionView) (enqueued bool) {
	log := mlog.With(mlog.String("view", cv.String()))
	taskID, err := m.allocator.AllocID(ctx)
	if err != nil {
		log.Warn(ctx, "Failed to submit compaction view to scheduler because allocate id fail", mlog.Err(err))
		return
	}

	levelZeroSegs := lo.Map(cv.GetSegmentsView(), func(segView *view.SegmentView, _ int) int64 {
		return segView.ID
	})

	collection, err := m.handler.GetCollection(ctx, cv.GetGroupLabel().CollectionID)
	if err != nil {
		log.Warn(ctx, "Failed to submit compaction view to scheduler because get collection fail", mlog.Err(err))
		return
	}
	if collection == nil {
		log.Warn(ctx, "collection not found when submitting l0 compaction view", mlog.Int64("collectionID", cv.GetGroupLabel().CollectionID))
		return
	}
	if collection.IsExternal() {
		log.Info(ctx, "skip submitting l0 compaction for external collection", mlog.Int64("collectionID", collection.ID))
		return
	}

	totalRows := lo.SumBy(cv.GetSegmentsView(), func(segView *view.SegmentView) int64 {
		return segView.NumOfRows
	})

	task := &datapb.CompactionTask{
		TriggerID:     cv.GetTriggerID(),
		PlanID:        taskID,
		Type:          datapb.CompactionType_Level0DeleteCompaction,
		StartTime:     time.Now().Unix(),
		TotalRows:     totalRows,
		InputSegments: levelZeroSegs,
		State:         datapb.CompactionTaskState_pipelining,
		Channel:       cv.GetGroupLabel().Channel,
		CollectionID:  cv.GetGroupLabel().CollectionID,
		PartitionID:   cv.GetGroupLabel().PartitionID,
		Pos:           cv.(*view.LevelZeroCompactionView).LatestDeletePos,
		Schema:        collection.Schema,
	}

	if ctx.Err() != nil {
		return
	}
	err = enqueueCompaction(ctx, m.inspector, task)
	if err != nil {
		log.Warn(ctx, "Failed to execute compaction task",
			mlog.Int64("triggerID", task.GetTriggerID()),
			mlog.Int64("planID", task.GetPlanID()),
			mlog.Int64s("segmentIDs", task.GetInputSegments()),
			mlog.Err(err))
		return
	}
	enqueued = true
	log.Info(ctx, "Finish to submit a LevelZeroCompaction plan",
		mlog.Int64("triggerID", task.GetTriggerID()),
		mlog.Int64("planID", task.GetPlanID()),
		mlog.String("type", task.GetType().String()),
		mlog.Int64s("L0 segments", levelZeroSegs),
	)
	return enqueued
}

func (m *CompactionTriggerManager) SubmitClusteringViewToScheduler(ctx context.Context, cv view.CompactionView) (enqueued bool) {
	log := mlog.With(mlog.String("view", cv.String()))
	collection, err := m.handler.GetCollection(ctx, cv.GetGroupLabel().CollectionID)
	if err != nil {
		log.Warn(ctx, "Failed to submit compaction view to scheduler because get collection fail", mlog.Err(err))
		return
	}
	if collection == nil {
		log.Warn(ctx, "collection not found when submitting clustering compaction", mlog.Int64("collectionID", cv.GetGroupLabel().CollectionID))
		return
	}
	if collection.IsExternal() {
		log.Info(ctx, "skip submitting clustering compaction for external collection", mlog.Int64("collectionID", collection.ID))
		return
	}

	expectedSegmentSize := policy.GetExpectedSegmentSize(m.indexMeta, collection.ID, collection.Schema)
	maxRows := policy.GetSegmentMaxRows()
	totalRows, maxSegmentRows, preferSegmentRows, err := policy.CalculateClusteringCompactionConfig(collection, cv, expectedSegmentSize, maxRows)
	if err != nil {
		log.Warn(ctx, "Failed to calculate cluster compaction config fail", mlog.Err(err))
		return
	}

	totalSize := policy.RowCappedSize(cv.GetTotalSize(), totalRows, expectedSegmentSize, maxRows)
	preferSegmentSize := float64(expectedSegmentSize) * paramtable.Get().DataCoordCfg.ClusteringCompactionPreferSegmentSizeRatio.GetAsFloat()
	planID, analyzeTaskID, preAllocatedSegmentIDs, err := allocClusteringCompactionPlanIDs(ctx, m.allocator, totalSize, preferSegmentSize)
	if err != nil {
		log.Warn(ctx, "failed to pre-allocate result segment IDs", mlog.Err(err))
		return
	}
	now := time.Now().Unix()
	task := &datapb.CompactionTask{
		PlanID:                 planID,
		TriggerID:              cv.(*policy.ClusteringSegmentsView).TriggerID,
		State:                  datapb.CompactionTaskState_pipelining,
		StartTime:              now,
		CollectionTtl:          cv.GetCollectionTTL().Nanoseconds(),
		Type:                   datapb.CompactionType_ClusteringCompaction,
		CollectionID:           cv.GetGroupLabel().CollectionID,
		PartitionID:            cv.GetGroupLabel().PartitionID,
		Channel:                cv.GetGroupLabel().Channel,
		Schema:                 collection.Schema,
		ClusteringKeyField:     cv.(*policy.ClusteringSegmentsView).ClusteringKeyField,
		InputSegments:          lo.Map(cv.GetSegmentsView(), func(segmentView *view.SegmentView, _ int) int64 { return segmentView.ID }),
		ResultSegments:         []int64{},
		MaxSegmentRows:         maxSegmentRows,
		PreferSegmentRows:      preferSegmentRows,
		TotalRows:              totalRows,
		AnalyzeTaskID:          analyzeTaskID,
		LastStateStartTime:     now,
		PreAllocatedSegmentIDs: preAllocatedSegmentIDs,
		MaxSize:                expectedSegmentSize,
	}
	if ctx.Err() != nil {
		return
	}
	err = enqueueCompaction(ctx, m.inspector, task)
	if err != nil {
		log.Warn(ctx, "Failed to execute compaction task",
			mlog.Int64("planID", task.GetPlanID()),
			mlog.Err(err))
		return
	}
	enqueued = true
	log.Info(ctx, "Finish to submit a clustering compaction task",
		mlog.Int64("triggerID", task.GetTriggerID()),
		mlog.Int64("planID", task.GetPlanID()),
		mlog.Int64("MaxSegmentRows", task.MaxSegmentRows),
		mlog.Int64("PreferSegmentRows", task.PreferSegmentRows),
	)
	return enqueued
}

func (m *CompactionTriggerManager) SubmitClusterShuffleViewToScheduler(ctx context.Context, cv view.CompactionView) (enqueued bool) {
	log := mlog.With(mlog.String("view", cv.String()))
	shuffleView, ok := cv.(*policy.ClusterShuffleSegmentsView)
	if !ok || shuffleView == nil {
		log.Warn(ctx, "unexpected view type for cluster shuffle trigger", mlog.String("actualType", fmt.Sprintf("%T", cv)))
		return false
	}
	collection, err := m.handler.GetCollection(ctx, cv.GetGroupLabel().CollectionID)
	if err != nil {
		log.Warn(ctx, "Failed to submit cluster shuffle view because get collection fail", mlog.Err(err))
		return false
	}
	if collection == nil || collection.IsExternal() {
		return false
	}

	expectedSegmentSize := policy.GetExpectedSegmentSize(m.indexMeta, collection.ID, collection.Schema)
	maxRows := policy.GetSegmentMaxRows()
	totalRows, maxSegmentRows, preferSegmentRows, err := policy.CalculateClusterIndexCompactionConfig(collection, cv, expectedSegmentSize, maxRows)
	if err != nil {
		log.Warn(ctx, "Failed to calculate cluster shuffle compaction config", mlog.Err(err))
		return false
	}

	preferRatio := paramtable.Get().DataCoordCfg.ClusterIndexPreferSegmentSizeRatio.GetAsFloat()
	if preferRatio <= 0 || preferRatio > 1 || math.IsNaN(preferRatio) {
		preferRatio = 0.8
	}
	totalSize := policy.RowCappedSize(cv.GetTotalSize(), totalRows, expectedSegmentSize, maxRows)
	preferSegmentSize := max(1.0, float64(expectedSegmentSize)*preferRatio)

	segmentIDCount := max(estimateResultSegmentCount(totalSize, preferSegmentSize), int64(max(1, shuffleView.ActiveWritableGroups)))
	block, err := createCompactionIDBlock(ctx, m.allocator, segmentIDCount, 1)
	if err != nil {
		log.Warn(ctx, "failed to pre-allocate cluster shuffle segment IDs", mlog.Err(err))
		return false
	}
	planID, err := block.take()
	if err != nil {
		log.Warn(ctx, "failed to take cluster shuffle plan ID", mlog.Err(err))
		return false
	}

	var routeSnap *clusteringpb.ClusterSnapshotRef
	if shuffleView.RouteSnapshot != nil {
		routeSnap = proto.Clone(shuffleView.RouteSnapshot).(*clusteringpb.ClusterSnapshotRef)
	}
	now := time.Now().Unix()
	task := &datapb.CompactionTask{
		PlanID:                  planID,
		TriggerID:               shuffleView.TriggerID,
		State:                   datapb.CompactionTaskState_pipelining,
		StartTime:               now,
		CollectionTtl:           cv.GetCollectionTTL().Nanoseconds(),
		Type:                    datapb.CompactionType_ClusterShuffleCompaction,
		CollectionID:            cv.GetGroupLabel().CollectionID,
		PartitionID:             cv.GetGroupLabel().PartitionID,
		Channel:                 cv.GetGroupLabel().Channel,
		Schema:                  collection.Schema,
		ClusteringKeyField:      shuffleView.ClusteringKeyField,
		InputSegments:           lo.Map(cv.GetSegmentsView(), func(segmentView *view.SegmentView, _ int) int64 { return segmentView.ID }),
		ResultSegments:          []int64{},
		MaxSegmentRows:          maxSegmentRows,
		PreferSegmentRows:       preferSegmentRows,
		TotalRows:               totalRows,
		LastStateStartTime:      now,
		PreAllocatedSegmentIDs:  block.segmentIDRange(),
		MaxSize:                 expectedSegmentSize,
		RouteSnapshot:           routeSnap,
		TargetClusterGroupIds:   append([]int64(nil), shuffleView.TargetClusterGroupIDs...),
		VectorClusterMetricType: shuffleView.VectorClusterMetricType,
	}
	if ctx.Err() != nil {
		return false
	}
	if err = enqueueCompaction(ctx, m.inspector, task); err != nil {
		log.Warn(ctx, "Failed to enqueue cluster shuffle compaction task",
			mlog.Int64("planID", task.GetPlanID()),
			mlog.Err(err))
		return false
	}
	log.Info(ctx, "Submitted ClusterShuffleCompaction task",
		mlog.Int64("triggerID", task.GetTriggerID()),
		mlog.Int64("planID", task.GetPlanID()),
		mlog.Int64s("targetGroupIDs", task.GetTargetClusterGroupIds()),
		mlog.Float64("score", shuffleView.Score))
	return true
}

func (m *CompactionTriggerManager) SubmitSingleViewToScheduler(ctx context.Context, cv view.CompactionView, triggerType policy.CompactionTriggerType) (enqueued bool) {
	log := mlog.With(mlog.String("trigger type", triggerType.String()), mlog.String("view", cv.String()))

	collection, err := m.handler.GetCollection(ctx, cv.GetGroupLabel().CollectionID)
	if err != nil {
		log.Warn(ctx, "Failed to submit compaction view to scheduler because get collection fail", mlog.Err(err))
		return
	}
	if collection == nil {
		log.Warn(ctx, "collection not found when submitting single compaction", mlog.Int64("collectionID", cv.GetGroupLabel().CollectionID))
		return
	}
	if collection.IsExternal() {
		log.Info(ctx, "skip submitting single compaction for external collection", mlog.Int64("collectionID", collection.ID))
		return
	}

	var totalRows int64 = 0
	for _, s := range cv.GetSegmentsView() {
		totalRows += s.NumOfRows
	}

	expectedSize := policy.GetExpectedSegmentSize(m.indexMeta, collection.ID, collection.Schema)
	maxRows := policy.GetSegmentMaxRows()
	if triggerType.GetCompactionType() == datapb.CompactionType_SortCompaction {
		// A sort compaction rewrites one segment into one segment; its
		// writer does not split, so the plan carries no row limit.
		maxRows = 0
	}
	totalSize := policy.RowCappedSize(cv.GetTotalSize(), totalRows, expectedSize, maxRows)
	planID, preAllocatedSegmentIDs, err := allocCompactionPlanIDs(ctx, m.allocator, totalSize, float64(expectedSize))
	if err != nil {
		log.Warn(ctx, "Failed to submit compaction view to scheduler because allocate id fail", mlog.Err(err))
		return
	}

	now := time.Now().Unix()
	task := &datapb.CompactionTask{
		PlanID:                 planID,
		TriggerID:              cv.(*policy.MixSegmentView).TriggerID,
		State:                  datapb.CompactionTaskState_pipelining,
		StartTime:              now,
		CollectionTtl:          cv.GetCollectionTTL().Nanoseconds(),
		Type:                   triggerType.GetCompactionType(),
		CollectionID:           cv.GetGroupLabel().CollectionID,
		PartitionID:            cv.GetGroupLabel().PartitionID,
		Channel:                cv.GetGroupLabel().Channel,
		Schema:                 collection.Schema,
		InputSegments:          lo.Map(cv.GetSegmentsView(), func(segmentView *view.SegmentView, _ int) int64 { return segmentView.ID }),
		ResultSegments:         []int64{},
		TotalRows:              totalRows,
		LastStateStartTime:     now,
		MaxSize:                expectedSize,
		MaxSegmentRows:         maxRows,
		PreAllocatedSegmentIDs: preAllocatedSegmentIDs,
	}
	if ctx.Err() != nil {
		return
	}
	err = enqueueCompaction(ctx, m.inspector, task)
	if err != nil {
		log.Warn(ctx, "Failed to execute compaction task",
			mlog.Int64("triggerID", task.GetTriggerID()),
			mlog.Int64("planID", task.GetPlanID()),
			mlog.Int64s("segmentIDs", task.GetInputSegments()),
			mlog.Err(err))
		return
	}
	enqueued = true
	log.Info(ctx, "Finish to submit a single compaction task",
		mlog.Int64("triggerID", task.GetTriggerID()),
		mlog.Int64("planID", task.GetPlanID()),
		mlog.String("type", task.GetType().String()),
		mlog.Int64("targetSize", task.GetMaxSize()),
	)
	return enqueued
}

func allocCompactionPlanIDs(ctx context.Context, alloc allocator.Allocator, totalSize float64, preferredSize float64) (int64, *datapb.IDRange, error) {
	segmentIDCount := estimateResultSegmentCount(totalSize, preferredSize)
	// Reserve one metadata ID because this helper returns one task ID: PlanID.
	block, err := createCompactionIDBlock(ctx, alloc, segmentIDCount, 1)
	if err != nil {
		return 0, nil, err
	}
	planID, err := block.take()
	if err != nil {
		return 0, nil, err
	}
	return planID, block.segmentIDRange(), nil
}

func allocClusteringCompactionPlanIDs(ctx context.Context, alloc allocator.Allocator, totalSize float64, preferredSize float64) (int64, int64, *datapb.IDRange, error) {
	segmentIDCount := estimateResultSegmentCount(totalSize, preferredSize)
	// Reserve two metadata IDs because this helper returns PlanID and AnalyzeTaskID.
	block, err := createCompactionIDBlock(ctx, alloc, segmentIDCount, 2)
	if err != nil {
		return 0, 0, nil, err
	}
	planID, err := block.take()
	if err != nil {
		return 0, 0, nil, err
	}
	analyzeTaskID, err := block.take()
	if err != nil {
		return 0, 0, nil, err
	}
	return planID, analyzeTaskID, block.segmentIDRange(), nil
}

// createCompactionIDBlock allocates one contiguous block where the
// first segmentIDCount IDs are result segment IDs and the rest are task metadata IDs.
func createCompactionIDBlock(ctx context.Context, alloc allocator.Allocator, segmentIDCount int64, metaIDCount int64) (*compactionIDBlock, error) {
	segmentIDCount = max(segmentIDCount, 1)
	expansionFactor := paramtable.Get().DataCoordCfg.CompactionPreAllocateIDExpansionFactor.GetAsInt64()
	if expansionFactor <= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("compaction pre-allocate ID expansion factor must be positive: %d", expansionFactor)
	}
	maxBatchSize := int64(math.MaxUint32)
	if metaIDCount < 0 || metaIDCount > maxBatchSize || segmentIDCount > (maxBatchSize-metaIDCount)/expansionFactor {
		return nil, merr.WrapErrServiceInternal(
			fmt.Sprintf(
				"compaction too large to allocate IDs in a single batch: segment ID count %d with expansion factor %d and %d metadata IDs exceeds max batch size %d",
				segmentIDCount, expansionFactor, metaIDCount, maxBatchSize,
			),
		)
	}
	segmentIDCount = segmentIDCount * expansionFactor
	n := metaIDCount + segmentIDCount
	startID, endID, err := allocator.AllocNWithContext(ctx, alloc, n)
	if err != nil {
		return nil, err
	}
	if endID-startID != n {
		return nil, merr.WrapErrServiceInternal(
			fmt.Sprintf("compaction ID allocation range mismatch: expected %d IDs, got %d IDs", n, endID-startID),
		)
	}
	segmentIDEnd := startID + segmentIDCount
	return &compactionIDBlock{
		segments: &datapb.IDRange{Begin: startID, End: segmentIDEnd},
		next:     segmentIDEnd,
		end:      endID,
	}, nil
}

// compactionIDBlock splits one contiguous RootCoord ID allocation into a fixed
// result segment ID range followed by metadata IDs consumed by take().
type compactionIDBlock struct {
	segments *datapb.IDRange
	next     int64
	end      int64
}

func (b *compactionIDBlock) take() (int64, error) {
	if b.next >= b.end {
		return 0, merr.WrapErrServiceInternal("compaction metadata ID range exhausted")
	}
	id := b.next
	b.next++
	return id, nil
}

func (b *compactionIDBlock) segmentIDRange() *datapb.IDRange {
	return b.segments
}

func estimateResultSegmentCount(totalSize float64, targetSize float64) int64 {
	if targetSize <= 0 {
		return 1
	}
	if totalSize <= 0 {
		return 1
	}
	return max(int64(math.Ceil(totalSize/targetSize)), 1)
}

func (m *CompactionTriggerManager) SubmitForceMergeViewToScheduler(ctx context.Context, cv view.CompactionView) (enqueued bool) {
	log := mlog.With(mlog.String("view", cv.String()))

	collection, err := m.handler.GetCollection(ctx, cv.GetGroupLabel().CollectionID)
	if err != nil {
		log.Warn(ctx, "Failed to get collection", mlog.Err(err))
		return
	}
	if collection == nil {
		log.Warn(ctx, "collection not found when submitting force merge compaction", mlog.Int64("collectionID", cv.GetGroupLabel().CollectionID))
		return
	}
	if collection.IsExternal() {
		log.Info(ctx, "skip submitting force merge compaction for external collection", mlog.Int64("collectionID", collection.ID))
		return
	}

	segmentViews := cv.GetSegmentsView()
	totalRows := lo.SumBy(segmentViews, func(v *view.SegmentView) int64 { return v.NumOfRows })

	// A force merge is sized by the target the caller asked for, which may be
	// several times the configured segment size; the row cap of the collection
	// is not applied to it.
	forceMergeView := cv.(*view.ForceMergeSegmentView)
	totalSize := view.SumSegmentSize(segmentViews)
	planID, preAllocatedSegmentIDs, err := allocCompactionPlanIDs(ctx, m.allocator, totalSize, float64(forceMergeView.GetTargetSegmentSize()))
	if err != nil {
		log.Warn(ctx, "Failed to submit compaction view to scheduler because allocate id fail", mlog.Err(err))
		return
	}

	now := time.Now().Unix()
	task := &datapb.CompactionTask{
		PlanID:                 planID,
		TriggerID:              cv.GetTriggerID(),
		State:                  datapb.CompactionTaskState_pipelining,
		StartTime:              now,
		CollectionTtl:          cv.GetCollectionTTL().Nanoseconds(),
		Type:                   datapb.CompactionType_MixCompaction,
		CollectionID:           cv.GetGroupLabel().CollectionID,
		PartitionID:            cv.GetGroupLabel().PartitionID,
		Channel:                cv.GetGroupLabel().Channel,
		Schema:                 collection.Schema,
		InputSegments:          lo.Map(segmentViews, func(segmentView *view.SegmentView, _ int) int64 { return segmentView.ID }),
		ResultSegments:         []int64{},
		TotalRows:              totalRows,
		LastStateStartTime:     now,
		MaxSize:                forceMergeView.GetTargetSegmentSize(),
		PreAllocatedSegmentIDs: preAllocatedSegmentIDs,
	}

	if ctx.Err() != nil {
		return
	}
	err = enqueueCompaction(ctx, m.inspector, task)
	if err != nil {
		log.Warn(ctx, "Failed to enqueue task", mlog.Err(err))
		return
	}
	enqueued = true

	log.Info(ctx, "Finish to submit force merge task",
		mlog.Int64("planID", task.GetPlanID()),
		mlog.Int64("triggerID", task.GetTriggerID()),
		mlog.Int64("collectionID", task.GetCollectionID()),
		mlog.Int64("targetSize", task.GetMaxSize()),
	)
	return enqueued
}

func (m *CompactionTriggerManager) SubmitBumpSchemaVersionViewToScheduler(ctx context.Context, cv view.CompactionView) (enqueued bool) {
	log := mlog.With(mlog.String("view", cv.String()))
	bumpView, ok := cv.(*policy.BumpSchemaVersionView)
	if !ok {
		log.Warn(ctx, "unexpected view type for schema bump trigger, expected *BumpSchemaVersionView",
			mlog.String("actualType", fmt.Sprintf("%T", cv)))
		return
	}
	collection, err := m.handler.GetCollection(ctx, cv.GetGroupLabel().CollectionID)
	if err != nil {
		log.Warn(ctx, "Failed to submit compaction view to scheduler because get collection fail", mlog.Err(err))
		return
	}
	if collection == nil {
		log.Warn(ctx, "Failed to submit compaction view to scheduler because collection is nil")
		return
	}
	if collection.IsExternal() {
		log.Info(ctx, "skip submitting schema bump compaction for external collection", mlog.Int64("collectionID", collection.ID))
		return
	}
	collectionTTL, err := common.GetCollectionTTL(collection.Properties)
	if err != nil {
		log.Warn(ctx, "Failed to submit schema bump compaction because get collection ttl failed", mlog.Err(err))
		return
	}
	var totalRows int64 = 0
	for _, s := range cv.GetSegmentsView() {
		totalRows += s.NumOfRows
	}
	expectedSize := policy.GetExpectedSegmentSize(m.indexMeta, collection.ID, collection.Schema)
	planID, preAllocatedSegmentIDs, err := allocCompactionPlanIDs(ctx, m.allocator, cv.GetTotalSize(), float64(expectedSize))
	if err != nil {
		log.Warn(ctx, "Failed to submit compaction view to scheduler because allocate id fail", mlog.Err(err))
		return
	}
	now := time.Now().Unix()
	task := &datapb.CompactionTask{
		PlanID:                 planID,
		TriggerID:              bumpView.TriggerID,
		State:                  datapb.CompactionTaskState_pipelining,
		StartTime:              now,
		CollectionTtl:          collectionTTL.Nanoseconds(),
		Type:                   datapb.CompactionType_BumpSchemaVersionCompaction,
		CollectionID:           cv.GetGroupLabel().CollectionID,
		PartitionID:            cv.GetGroupLabel().PartitionID,
		Channel:                cv.GetGroupLabel().Channel,
		Schema:                 bumpView.Schema,
		InputSegments:          lo.Map(cv.GetSegmentsView(), func(segmentView *view.SegmentView, _ int) int64 { return segmentView.ID }),
		ResultSegments:         []int64{},
		TotalRows:              totalRows,
		LastStateStartTime:     now,
		MaxSize:                expectedSize,
		PreAllocatedSegmentIDs: preAllocatedSegmentIDs,
	}
	if ctx.Err() != nil {
		return
	}
	err = enqueueCompaction(ctx, m.inspector, task)
	if err != nil {
		log.Warn(ctx, "Failed to execute compaction task",
			mlog.Int64("triggerID", task.GetTriggerID()),
			mlog.Int64("planID", task.GetPlanID()),
			mlog.Int64s("segmentIDs", task.GetInputSegments()),
			mlog.Err(err))
		return
	}
	enqueued = true
	log.Info(ctx, "Finish to submit a schema bump compaction task",
		mlog.Int64("triggerID", task.GetTriggerID()),
		mlog.Int64("planID", task.GetPlanID()),
		mlog.String("type", task.GetType().String()),
	)
	return enqueued
}
