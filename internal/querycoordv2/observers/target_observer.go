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

package observers

import (
	"context"
	"sync"
	"time"

	"github.com/samber/lo"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/querycoordv2/utils"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type targetOp int

func (op *targetOp) String() string {
	switch *op {
	case UpdateCollection:
		return "UpdateCollection"
	case ReleaseCollection:
		return "ReleaseCollection"
	case ReleasePartition:
		return "ReleasePartition"
	default:
		return "Unknown"
	}
}

const (
	UpdateCollection targetOp = iota + 1
	ReleaseCollection
	ReleasePartition
	UpdatePartition
)

type targetUpdateRequest struct {
	CollectionID  int64
	PartitionIDs  []int64
	Notifier      chan error
	ReadyNotifier chan struct{}
	opType        targetOp
}

type initRequest struct{}

type refreshWaiter struct {
	version  int64
	segments map[string]map[int64]*datapb.SegmentInfo
	done     chan struct{}
}

type TargetObserver struct {
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	meta      *meta.Meta
	targetMgr meta.TargetManagerInterface
	distMgr   *meta.DistributionManager
	broker    meta.Broker
	cluster   session.Cluster
	nodeMgr   *session.NodeManager

	initChan chan initRequest
	// Refresh waiters are independent of ordinary load and partition notifications.
	refreshes            *typeutil.ConcurrentMap[int64, refreshWaiter]
	pendingIndexUpdates  sync.Map // collection IDs whose index DDL needs publication
	nextTargetLastUpdate *typeutil.ConcurrentMap[int64, time.Time]
	updateChan           chan targetUpdateRequest
	mut                  sync.Mutex                // Guard readyNotifiers
	readyNotifiers       map[int64][]chan struct{} // CollectionID -> Notifiers

	// loadingDispatcher updates targets for collections that are loading (also collections without a current target).
	loadingDispatcher *taskDispatcher[int64]
	// loadedDispatcher updates targets for loaded collections.
	loadedDispatcher *taskDispatcher[int64]

	keylocks *lock.KeyLock[int64]

	startOnce sync.Once
	stopOnce  sync.Once
}

func NewTargetObserver(
	meta *meta.Meta,
	targetMgr meta.TargetManagerInterface,
	distMgr *meta.DistributionManager,
	broker meta.Broker,
	cluster session.Cluster,
	nodeMgr *session.NodeManager,
) *TargetObserver {
	result := &TargetObserver{
		meta:                 meta,
		targetMgr:            targetMgr,
		distMgr:              distMgr,
		broker:               broker,
		cluster:              cluster,
		nodeMgr:              nodeMgr,
		refreshes:            typeutil.NewConcurrentMap[int64, refreshWaiter](),
		nextTargetLastUpdate: typeutil.NewConcurrentMap[int64, time.Time](),
		updateChan:           make(chan targetUpdateRequest, 10),
		readyNotifiers:       make(map[int64][]chan struct{}),
		initChan:             make(chan initRequest),
		keylocks:             lock.NewKeyLock[int64](),
	}

	result.loadingDispatcher = newTaskDispatcher(result.check)
	result.loadedDispatcher = newTaskDispatcher(result.check)
	return result
}

func (ob *TargetObserver) Start() {
	ob.startOnce.Do(func() {
		ctx, cancel := context.WithCancel(context.Background())
		ob.cancel = cancel

		ob.loadingDispatcher.Start()
		ob.loadedDispatcher.Start()

		ob.wg.Add(1)
		go func() {
			defer ob.wg.Done()
			ob.schedule(ctx)
		}()

		// after target observer start, update target for all collection
		ob.initChan <- initRequest{}
	})
}

func (ob *TargetObserver) Stop() {
	ob.stopOnce.Do(func() {
		if ob.cancel != nil {
			ob.cancel()
		}
		ob.wg.Wait()

		ob.loadingDispatcher.Stop()
		ob.loadedDispatcher.Stop()
	})
}

func (ob *TargetObserver) schedule(ctx context.Context) {
	mlog.Info(ctx, "Start update next target loop")

	interval := params.Params.QueryCoordCfg.UpdateNextTargetInterval.GetAsDuration(time.Second)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			mlog.Info(ctx, "Close target observer")
			return

		case <-ob.initChan:
			for _, collectionID := range ob.meta.GetAll(ctx) {
				ob.init(ctx, collectionID)
			}
			mlog.Info(ctx, "target observer init done")

		case <-ticker.C:
			ob.clean()

			collections := ob.meta.GetAllCollections(ctx)
			var loadedIDs, loadingIDs []int64
			for _, c := range collections {
				if c.GetStatus() == querypb.LoadStatus_Loaded {
					loadedIDs = append(loadedIDs, c.GetCollectionID())
				} else {
					loadingIDs = append(loadingIDs, c.GetCollectionID())
				}
			}

			ob.loadedDispatcher.AddTask(loadedIDs...)
			ob.loadingDispatcher.AddTask(loadingIDs...)

			// apply dynamic update only when changed
			newInterval := params.Params.QueryCoordCfg.UpdateNextTargetInterval.GetAsDuration(time.Second)
			if newInterval != interval {
				interval = newInterval
				select {
				case <-ticker.C:
				default:
				}
				ticker.Reset(interval)
			}

		case req := <-ob.updateChan:
			mlog.Info(ctx, "manually trigger update target",
				mlog.FieldCollectionID(req.CollectionID),
				mlog.String("opType", req.opType.String()),
			)
			switch req.opType {
			case UpdateCollection:
				ob.keylocks.Lock(req.CollectionID)
				err := ob.updateNextTarget(ctx, req.CollectionID)
				ob.keylocks.Unlock(req.CollectionID)
				if err != nil {
					mlog.Warn(ctx, "failed to manually update next target",
						mlog.FieldCollectionID(req.CollectionID),
						mlog.String("opType", req.opType.String()),
						mlog.Err(err))
					close(req.ReadyNotifier)
				} else {
					ob.mut.Lock()
					ob.readyNotifiers[req.CollectionID] = append(ob.readyNotifiers[req.CollectionID], req.ReadyNotifier)
					ob.mut.Unlock()
				}
				req.Notifier <- err
			case ReleaseCollection:
				ob.pendingIndexUpdates.Delete(req.CollectionID)
				ob.mut.Lock()
				for _, notifier := range ob.readyNotifiers[req.CollectionID] {
					close(notifier)
				}
				delete(ob.readyNotifiers, req.CollectionID)
				ob.mut.Unlock()

				ob.keylocks.Lock(req.CollectionID)
				ob.finishRefresh(req.CollectionID)
				ob.targetMgr.RemoveCollection(ctx, req.CollectionID)
				ob.keylocks.Unlock(req.CollectionID)
				req.Notifier <- nil
			case ReleasePartition:
				ob.keylocks.Lock(req.CollectionID)
				ob.targetMgr.RemovePartitionFromNextTarget(ctx, req.CollectionID, req.PartitionIDs...)
				ob.keylocks.Unlock(req.CollectionID)
				req.Notifier <- nil
			case UpdatePartition:
				// Fast path: check with read lock first
				ob.keylocks.RLock(req.CollectionID)
				exists := ob.targetMgr.IsCurrentTargetExist(ctx, req.CollectionID, req.PartitionIDs[0])
				ob.keylocks.RUnlock(req.CollectionID)

				if exists {
					close(req.ReadyNotifier)
					req.Notifier <- nil
				} else {
					// Slow path: need to update next target
					ob.keylocks.Lock(req.CollectionID)
					// Double check after acquiring write lock
					if ob.targetMgr.IsCurrentTargetExist(ctx, req.CollectionID, req.PartitionIDs[0]) {
						close(req.ReadyNotifier)
						req.Notifier <- nil
					} else {
						err := ob.updateNextTarget(ctx, req.CollectionID)
						if err != nil {
							mlog.Warn(ctx, "failed to manually update next target",
								mlog.FieldCollectionID(req.CollectionID),
								mlog.String("opType", req.opType.String()),
								mlog.Err(err))
							close(req.ReadyNotifier)
						} else {
							ob.mut.Lock()
							ob.readyNotifiers[req.CollectionID] = append(ob.readyNotifiers[req.CollectionID], req.ReadyNotifier)
							ob.mut.Unlock()
						}
						req.Notifier <- err
					}
					ob.keylocks.Unlock(req.CollectionID)
				}
			}
			mlog.Info(ctx, "manually trigger update target done",
				mlog.FieldCollectionID(req.CollectionID),
				mlog.String("opType", req.opType.String()))
		}
	}
}

// Check whether provided collection is has current target.
// If not, submit an async task into dispatcher.
func (ob *TargetObserver) Check(ctx context.Context, collectionID int64, partitionID int64) bool {
	result := ob.targetMgr.IsCurrentTargetExist(ctx, collectionID, partitionID)
	if !result {
		ob.loadingDispatcher.AddTask(collectionID)
	}
	return result
}

func (ob *TargetObserver) TriggerUpdateCurrentTarget(collectionID int64) {
	ob.loadingDispatcher.AddTask(collectionID)
}

// IndexDefinitionsChanged queues a push without delaying the DDL acknowledgement.
func (ob *TargetObserver) IndexDefinitionsChanged(collectionID int64) {
	ob.pendingIndexUpdates.Store(collectionID, struct{}{})
	ob.loadedDispatcher.AddTask(collectionID)
}

func (ob *TargetObserver) publishIndexDefinitions(ctx context.Context, collectionID int64) bool {
	channels := ob.distMgr.ChannelDistManager.GetByFilter(meta.WithCollectionID2Channel(collectionID))
	if len(channels) == 0 {
		return false
	}
	infos, version, err := ob.broker.ListIndexesWithVersion(ctx, collectionID)
	if err != nil {
		mlog.Warn(ctx, "failed to read index definitions for publication", mlog.FieldCollectionID(collectionID), mlog.Err(err))
		return false
	}
	if version == 0 {
		return false
	}

	complete := true
	for _, channel := range channels {
		replica := ob.meta.GetByCollectionAndNode(ctx, collectionID, channel.Node)
		if replica == nil || channel.View == nil {
			complete = false
			continue
		}
		action := &querypb.SyncAction{Type: querypb.SyncType_UpdateIndexMeta}
		if !ob.syncToDelegator(ctx, replica, channel.View, action, nil, 0, nil, infos, version) {
			complete = false
		}
	}
	return complete
}

func (ob *TargetObserver) check(ctx context.Context, collectionID int64) {
	ob.keylocks.Lock(collectionID)
	defer ob.keylocks.Unlock(collectionID)

	_, publish := ob.pendingIndexUpdates.LoadAndDelete(collectionID)
	// if collection release, skip check
	if ob.meta.GetCollection(ctx, collectionID) == nil {
		return
	}

	if publish && !ob.publishIndexDefinitions(ctx, collectionID) {
		ob.pendingIndexUpdates.Store(collectionID, struct{}{})
	}

	checker := utils.NewSegmentDataChecker(ob.distMgr)
	// Check reports against the last promotion before publishing another version.
	if refresh, ok := ob.refreshes.Get(collectionID); ok && ob.refreshReady(ctx, collectionID, refresh, checker) {
		ob.finishRefresh(collectionID)
	}
	if ob.shouldUpdateCurrentTarget(ctx, collectionID, checker) {
		ob.updateCurrentTarget(ctx, collectionID)
	}

	if ob.shouldUpdateNextTarget(ctx, collectionID) {
		// update next target in collection level
		err := ob.updateNextTarget(ctx, collectionID)

		// sync next target to delegator if current target not exist, to support partial search
		if err == nil && !ob.targetMgr.IsCurrentTargetExist(ctx, collectionID, -1) {
			newVersion := ob.targetMgr.GetCollectionTargetVersion(ctx, collectionID, meta.NextTarget)
			channels := ob.distMgr.ChannelDistManager.GetByFilter(meta.WithCollectionID2Channel(collectionID))
			if paramtable.Get().QueryCoordCfg.UpdateTargetNeedSegmentDataReady.GetAsBool() {
				channels = lo.Filter(channels, func(ch *meta.DmChannel, _ int) bool {
					return ch.View != nil && checker.CheckDelegatorSegmentDataReady(ctx, ob.targetMgr, ch.View, meta.NextTarget, true) == nil
				})
			}
			ob.syncNextTargetToDelegator(ctx, collectionID, channels, newVersion)
		}
	}

	// Update the all-replicas checkpoint metric
	ob.updateAllReplicasCheckpointMetric(ctx, collectionID)
}

func (ob *TargetObserver) init(ctx context.Context, collectionID int64) {
	// pull next target first if not exist, holding the collection lock as check() does: the
	// dispatchers are already running, and a check() queued before the observer started updates
	// the same targets.
	ob.keylocks.Lock(collectionID)
	if !ob.targetMgr.IsNextTargetExist(ctx, collectionID) {
		ob.updateNextTarget(ctx, collectionID)
	}
	ob.keylocks.Unlock(collectionID)

	// check() takes the lock itself. It updates the current target if all segments/channels are
	// ready, and refreshes the collection loading status upon restart.
	ob.check(ctx, collectionID)
}

// RefreshCollection coalesces overlapping refreshes under the target lock.
// Install the notifier before pulling so import segments get refresh priority.
func (ob *TargetObserver) RefreshCollection(ctx context.Context, collectionID int64) error {
	ob.keylocks.Lock(collectionID)
	defer ob.keylocks.Unlock(collectionID)

	waiter, pending := ob.refreshes.Get(collectionID)
	if !pending {
		waiter.done = make(chan struct{})
		if err := ob.meta.UpdateCollection(ctx, collectionID, meta.SetNotifierCollectionOp(waiter.done)); err != nil {
			return err
		}
	}
	if err := ob.updateNextTarget(ctx, collectionID); err != nil {
		if !pending {
			close(waiter.done)
		}
		return err
	}
	waiter.version = 0 // Pin the first promotion following this request.
	waiter.segments = nil
	ob.refreshes.Insert(collectionID, waiter)
	return nil
}

// Called under the collection lock on completion or release.
func (ob *TargetObserver) finishRefresh(collectionID int64) {
	if refresh, ok := ob.refreshes.GetAndRemove(collectionID); ok {
		close(refresh.done)
	}
}

// Proxy may retry on a cached leader, including one marked unserviceable.
// Require acknowledgement from every potential route, independently of the
// channel coverage used to promote targets.
func (ob *TargetObserver) refreshReady(ctx context.Context, collectionID int64, refresh refreshWaiter, checker *utils.SegmentDataChecker) bool {
	if refresh.version == 0 {
		return false
	}
	// Include previous leaders during handoff. A removed replica may still have
	// a live delegator in the proxy cache until its channel is released.
	covered := make(map[int64]typeutil.Set[string])
	for _, replica := range ob.meta.GetByCollection(ctx, collectionID) {
		if replica.IsQueryVisible() {
			covered[replica.GetID()] = typeutil.NewSet[string]()
		}
	}
	if len(covered) == 0 || len(refresh.segments) == 0 {
		return false
	}
	for _, leader := range ob.distMgr.ChannelDistManager.GetByFilter(meta.WithCollectionID2Channel(collectionID)) {
		name := leader.GetChannelName()
		segments, tracked := refresh.segments[name]
		if !tracked {
			continue
		}
		replica := ob.meta.GetByCollectionAndNode(ctx, collectionID, leader.Node)
		if replica == nil {
			return false
		}
		names, visible := covered[replica.GetID()]
		if !visible {
			continue
		}
		if !leader.IsServiceable() || leader.View.TargetVersion < refresh.version {
			return false
		}
		// A later acknowledgement alone cannot excuse a missing route. Only
		// retire pinned IDs that have actually left the current target.
		retired := func(id int64) bool {
			return leader.View.TargetVersion > refresh.version &&
				ob.targetMgr.GetSealedSegment(ctx, collectionID, id, meta.CurrentTarget) == nil
		}
		if checker.CheckRoutedSegments(leader.View, segments, retired) != nil {
			return false
		}
		names.Insert(name)
	}
	for _, names := range covered {
		if len(names) != len(refresh.segments) {
			return false
		}
	}
	return true
}

// UpdateNextTarget updates the next target,
// returns a channel which will be closed when the next target is ready,
// or returns error if failed to pull target
func (ob *TargetObserver) UpdateNextTarget(collectionID int64) (chan struct{}, error) {
	notifier := make(chan error)
	readyCh := make(chan struct{})
	defer close(notifier)

	ob.updateChan <- targetUpdateRequest{
		CollectionID:  collectionID,
		opType:        UpdateCollection,
		Notifier:      notifier,
		ReadyNotifier: readyCh,
	}
	return readyCh, <-notifier
}

func (ob *TargetObserver) UpdatePartition(ctx context.Context, collectionID int64, partitionID int64) (chan struct{}, error) {
	// Buffered and never closed: the schedule loop can reply after this
	// function returned on ctx, and that reply must not block or panic.
	notifier := make(chan error, 1)
	readyCh := make(chan struct{})
	req := targetUpdateRequest{
		CollectionID:  collectionID,
		PartitionIDs:  []int64{partitionID},
		opType:        UpdatePartition,
		Notifier:      notifier,
		ReadyNotifier: readyCh,
	}
	select {
	case ob.updateChan <- req:
	case <-ctx.Done():
		return nil, merr.Wrap(ctx.Err(), "send update partition request")
	}
	select {
	case err := <-notifier:
		return readyCh, err
	case <-ctx.Done():
		return nil, merr.Wrap(ctx.Err(), "wait update partition reply")
	}
}

func (ob *TargetObserver) ReleaseCollection(collectionID int64) {
	notifier := make(chan error)
	defer close(notifier)
	ob.updateChan <- targetUpdateRequest{
		CollectionID: collectionID,
		opType:       ReleaseCollection,
		Notifier:     notifier,
	}
	<-notifier
}

func (ob *TargetObserver) ReleasePartition(collectionID int64, partitionID ...int64) {
	notifier := make(chan error)
	defer close(notifier)
	ob.updateChan <- targetUpdateRequest{
		CollectionID: collectionID,
		PartitionIDs: partitionID,
		opType:       ReleasePartition,
		Notifier:     notifier,
	}
	<-notifier
}

func (ob *TargetObserver) clean() {
	collectionSet := typeutil.NewUniqueSet(ob.meta.GetAll(context.TODO())...)
	// for collection which has been removed from target, try to clear nextTargetLastUpdate
	ob.nextTargetLastUpdate.Range(func(collectionID int64, _ time.Time) bool {
		if !collectionSet.Contain(collectionID) {
			ob.nextTargetLastUpdate.Remove(collectionID)
			ob.keylocks.Lock(collectionID)
			if ob.meta.GetCollection(context.TODO(), collectionID) == nil {
				ob.finishRefresh(collectionID)
			}
			ob.keylocks.Unlock(collectionID)
		}
		return true
	})

	ob.mut.Lock()
	defer ob.mut.Unlock()
	for collectionID, notifiers := range ob.readyNotifiers {
		if !collectionSet.Contain(collectionID) {
			for i := range notifiers {
				close(notifiers[i])
			}
			delete(ob.readyNotifiers, collectionID)
		}
	}
}

func (ob *TargetObserver) shouldUpdateNextTarget(ctx context.Context, collectionID int64) bool {
	return !ob.targetMgr.IsNextTargetExist(ctx, collectionID) || ob.isNextTargetExpired(collectionID)
}

func (ob *TargetObserver) isNextTargetExpired(collectionID int64) bool {
	lastUpdated, has := ob.nextTargetLastUpdate.Get(collectionID)
	if !has {
		return true
	}
	return time.Since(lastUpdated) > params.Params.QueryCoordCfg.NextTargetSurviveTime.GetAsDuration(time.Second)
}

func (ob *TargetObserver) updateNextTarget(ctx context.Context, collectionID int64) error {
	log := mlog.With(mlog.FieldCollectionID(collectionID))

	log.RatedInfo(ctx, rate.Limit(10), "observer trigger update next target")
	err := ob.targetMgr.UpdateCollectionNextTarget(ctx, collectionID)
	if err != nil {
		log.Warn(ctx, "failed to update next target for collection",
			mlog.Err(err))
		return err
	}
	ob.updateNextTargetTimestamp(collectionID)
	return nil
}

func (ob *TargetObserver) updateNextTargetTimestamp(collectionID int64) {
	ob.nextTargetLastUpdate.Insert(collectionID, time.Now())
}

func (ob *TargetObserver) shouldUpdateCurrentTarget(ctx context.Context, collectionID int64, checker *utils.SegmentDataChecker) bool {
	replicaNum := ob.meta.GetReplicaNumber(ctx, collectionID)
	log := mlog.With(
		mlog.FieldCollectionID(collectionID),
		mlog.Int32("replicaNum", replicaNum),
	)

	// check channel first
	channelNames := ob.targetMgr.GetDmChannelsByCollection(ctx, collectionID, meta.NextTarget)
	if len(channelNames) == 0 {
		// next target is empty, no need to update
		log.RatedInfo(ctx, rate.Limit(10), "next target is empty, no need to update")
		return false
	}

	newVersion := ob.targetMgr.GetCollectionTargetVersion(ctx, collectionID, meta.NextTarget)

	needSegmentDataReady := paramtable.Get().QueryCoordCfg.UpdateTargetNeedSegmentDataReady.GetAsBool()
	checkDelegatorDataReady := func(replica *meta.Replica, channel *meta.DmChannel) bool {
		err := utils.CheckDelegatorDataReady(ob.nodeMgr, ob.targetMgr, channel.View, meta.NextTarget)
		if err != nil && newVersion == channel.View.TargetVersion && channel.IsServiceable() {
			err = nil
		}
		if err == nil && needSegmentDataReady {
			err = checker.CheckDelegatorSegmentDataReady(ctx, ob.targetMgr, channel.View, meta.NextTarget, false)
		}
		if err != nil {
			log.RatedInfo(ctx, rate.Limit(10), "delegator not ready for next target",
				mlog.Int64("replicaID", replica.GetID()), mlog.FieldNodeID(channel.Node),
				mlog.FieldVChannel(channel.GetChannelName()), mlog.Int64("targetVersion", channel.View.TargetVersion),
				mlog.Int64("newTargetVersion", newVersion), mlog.Err(err))
		}
		return err == nil
	}

	var ready []*meta.DmChannel
	for _, replica := range ob.meta.GetByCollection(ctx, collectionID) {
		for channel := range channelNames {
			delegators := ob.distMgr.ChannelDistManager.GetByFilter(meta.WithReplica2Channel(replica), meta.WithChannelName2Channel(channel))
			for _, d := range delegators {
				if checkDelegatorDataReady(replica, d) {
					ready = append(ready, d)
				}
			}
		}
	}

	synced := ob.syncNextTargetToDelegator(ctx, collectionID, ready, newVersion)
	syncedChannelNames := lo.Map(synced, func(ch *meta.DmChannel, _ int) string { return ch.GetChannelName() })
	return lo.Every(syncedChannelNames, lo.Keys(channelNames))
}

// sync next target info to delegator as readable snapshot
// 1. if next target is changed before delegator becomes serviceable, we need to sync the new next target to delegator to support partial search
// 2. if next target is ready to read, we need to sync the next target to delegator to support full search
func (ob *TargetObserver) syncNextTargetToDelegator(ctx context.Context, collectionID int64, collReadyDelegatorList []*meta.DmChannel, newVersion int64) []*meta.DmChannel {
	if len(collReadyDelegatorList) == 0 {
		return nil
	}

	collectionInfo, err := ob.broker.DescribeCollection(ctx, collectionID)
	if err != nil {
		mlog.Warn(ctx, "failed to describe collection", mlog.Err(err))
		return nil
	}
	schema := collectionInfo.GetSchema()
	schemaBarrierTs := collectionInfo.GetUpdateTimestamp()

	partitions, err := utils.GetPartitions(ctx, ob.targetMgr, collectionID)
	if err != nil {
		mlog.Warn(ctx, "failed to get partitions", mlog.Err(err))
		return nil
	}

	indexInfo, indexInfoVersion, err := ob.broker.ListIndexesWithVersion(ctx, collectionID)
	if err != nil {
		mlog.Warn(ctx, "fail to get index info of collection", mlog.Err(err))
		return nil
	}

	synced := make([]*meta.DmChannel, 0, len(collReadyDelegatorList))
	for _, d := range collReadyDelegatorList {
		replica := ob.meta.GetByCollectionAndNode(ctx, collectionID, d.Node)
		if replica == nil {
			mlog.Warn(ctx, "replica not found", mlog.FieldNodeID(d.Node), mlog.FieldCollectionID(collectionID))
			continue
		}
		action := ob.genSyncAction(ctx, d.View, newVersion)
		if ob.syncToDelegator(ctx, replica, d.View, action, schema, schemaBarrierTs, partitions, indexInfo, indexInfoVersion) {
			synced = append(synced, d)
		}
	}
	return synced
}

func (ob *TargetObserver) syncToDelegator(ctx context.Context, replica *meta.Replica, LeaderView *meta.LeaderView, action *querypb.SyncAction,
	schema *schemapb.CollectionSchema, schemaBarrierTs uint64, partitions []int64, indexInfo []*indexpb.IndexInfo, indexInfoVersion int64,
) bool {
	replicaID := replica.GetID()

	log := mlog.With(
		mlog.Int64("leaderID", LeaderView.ID),
		mlog.FieldCollectionID(LeaderView.CollectionID),
		mlog.String("channel", LeaderView.Channel),
	)

	req := &querypb.SyncDistributionRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_SyncDistribution),
		),
		CollectionID: LeaderView.CollectionID,
		ReplicaID:    replicaID,
		Channel:      LeaderView.Channel,
		Actions:      []*querypb.SyncAction{action},
		Schema:       schema,
		LoadMeta: &querypb.LoadMetaInfo{
			LoadType:         ob.meta.GetLoadType(ctx, LeaderView.CollectionID),
			CollectionID:     LeaderView.CollectionID,
			PartitionIDs:     partitions,
			ResourceGroup:    replica.GetResourceGroup(),
			SchemaBarrierTs:  schemaBarrierTs,
			IndexInfoVersion: indexInfoVersion,
		},
		Version:       time.Now().UnixNano(),
		IndexInfoList: indexInfo,
	}
	ctx, cancel := context.WithTimeout(ctx, paramtable.Get().QueryCoordCfg.BrokerTimeout.GetAsDuration(time.Millisecond))
	defer cancel()

	resp, err := ob.cluster.SyncDistribution(ctx, LeaderView.ID, req)
	if err := merr.CheckRPCCall(resp, err); err != nil {
		log.Warn(ctx, "failed to sync distribution", mlog.Err(err))
		return false
	}

	return true
}

// sync next target info to delegator
// 1. if next target is changed before delegator becomes serviceable, we need to sync the new next target to delegator to support partial search
// 2. if next target is ready to read, we need to sync the next target to delegator to support full search
func (ob *TargetObserver) genSyncAction(ctx context.Context, leaderView *meta.LeaderView, targetVersion int64) *querypb.SyncAction {
	mlog.RatedInfo(ctx, rate.Limit(10), "Update readable segment version",
		mlog.FieldCollectionID(leaderView.CollectionID),
		mlog.String("channelName", leaderView.Channel),
		mlog.FieldNodeID(leaderView.ID),
		mlog.Int64("oldVersion", leaderView.TargetVersion),
		mlog.Int64("newVersion", targetVersion),
	)

	sealedSegments := ob.targetMgr.GetSealedSegmentsByChannel(ctx, leaderView.CollectionID, leaderView.Channel, meta.NextTarget)
	growingSegments := ob.targetMgr.GetGrowingSegmentsByChannel(ctx, leaderView.CollectionID, leaderView.Channel, meta.NextTarget)
	droppedSegments := ob.targetMgr.GetDroppedSegmentsByChannel(ctx, leaderView.CollectionID, leaderView.Channel, meta.NextTarget)
	channel := ob.targetMgr.GetDmChannel(ctx, leaderView.CollectionID, leaderView.Channel, meta.NextTargetFirst)
	sealedSegmentRowCount := lo.MapValues(sealedSegments, func(segment *datapb.SegmentInfo, _ int64) int64 {
		return segment.GetNumOfRows()
	})

	action := &querypb.SyncAction{
		Type:                  querypb.SyncType_UpdateVersion,
		GrowingInTarget:       growingSegments.Collect(),
		SealedInTarget:        lo.Keys(sealedSegmentRowCount),
		DroppedInTarget:       droppedSegments,
		TargetVersion:         targetVersion,
		SealedSegmentRowCount: sealedSegmentRowCount,
	}

	if channel != nil {
		action.Checkpoint = channel.GetSeekPosition()
		// used to clean delete buffer in delegator, cause delete record before this ts already be dispatch to sealed segments
		action.DeleteCP = channel.GetDeleteCheckpoint()
	}

	return action
}

func (ob *TargetObserver) updateAllReplicasCheckpointMetric(ctx context.Context, collectionID int64) {
	channels := ob.targetMgr.GetDmChannelsByCollection(ctx, collectionID, meta.CurrentTarget)
	if len(channels) == 0 {
		return
	}
	currentVersion := ob.targetMgr.GetCollectionTargetVersion(ctx, collectionID, meta.CurrentTarget)
	if currentVersion == 0 {
		return
	}
	replicas := ob.meta.GetByCollection(ctx, collectionID)
	if len(replicas) == 0 {
		return
	}

	for channelName, dmlChannel := range channels {
		allReady := true
		for _, replica := range replicas {
			delegators := ob.distMgr.ChannelDistManager.GetByFilter(
				meta.WithReplica2Channel(replica),
				meta.WithChannelName2Channel(channelName),
			)
			hasReady := lo.ContainsBy(delegators, func(ch *meta.DmChannel) bool {
				return ch.View != nil &&
					ch.View.TargetVersion >= currentVersion &&
					ch.IsServiceable()
			})
			if !hasReady {
				allReady = false
				break
			}
		}
		if allReady {
			ts, _ := tsoutil.ParseTS(dmlChannel.GetSeekPosition().GetTimestamp())
			metrics.QueryCoordCurrentTargetAllReplicasCheckpointUnixSeconds.WithLabelValues(
				paramtable.GetStringNodeID(),
				channelName,
			).Set(float64(ts.Unix()))
		}
	}
}

func (ob *TargetObserver) updateCurrentTarget(ctx context.Context, collectionID int64) {
	mlog.RatedInfo(ctx, rate.Limit(10), "observer trigger update current target", mlog.FieldCollectionID(collectionID))
	if ob.targetMgr.UpdateCollectionCurrentTarget(ctx, collectionID) {
		if refresh, ok := ob.refreshes.Get(collectionID); ok {
			if !paramtable.Get().QueryCoordCfg.UpdateTargetNeedSegmentDataReady.GetAsBool() {
				ob.finishRefresh(collectionID)
			} else if refresh.version == 0 {
				refresh.version = ob.targetMgr.GetCollectionTargetVersion(ctx, collectionID, meta.CurrentTarget)
				refresh.segments = make(map[string]map[int64]*datapb.SegmentInfo)
				for name := range ob.targetMgr.GetDmChannelsByCollection(ctx, collectionID, meta.CurrentTarget) {
					refresh.segments[name] = ob.targetMgr.GetSealedSegmentsByChannel(ctx, collectionID, name, meta.CurrentTarget)
				}
				ob.refreshes.Insert(collectionID, refresh)
			}
		}
		ob.mut.Lock()
		defer ob.mut.Unlock()
		notifiers := ob.readyNotifiers[collectionID]
		for _, notifier := range notifiers {
			close(notifier)
		}
		// Reuse the capacity of notifiers slice
		if notifiers != nil {
			ob.readyNotifiers[collectionID] = notifiers[:0]
		}
	}
}
