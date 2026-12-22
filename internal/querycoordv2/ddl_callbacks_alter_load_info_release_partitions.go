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

package querycoordv2

import (
	"context"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/querycoordv2/job"
	"github.com/milvus-io/milvus/internal/views/coord/loadstatus"
	"github.com/milvus-io/milvus/internal/views/coord/readiness"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (s *Server) broadcastAlterLoadConfigCollectionV2ForReleasePartitions(ctx context.Context, req *querypb.ReleasePartitionsRequest) (collectionReleased bool, err error) {
	broadcaster, coll, err := s.startBroadcastWithCollectionIDLock(ctx, req.GetCollectionID())
	if err != nil {
		return false, err
	}
	var broadcasterClosed bool
	closeBroadcaster := func() {
		if !broadcasterClosed && broadcaster != nil {
			broadcasterClosed = true
			broadcaster.Close()
		}
	}
	defer closeBroadcaster()

	currentLoadConfig := s.getCurrentLoadConfig(ctx, req.GetCollectionID())
	if currentLoadConfig.Collection == nil {
		// A previous full release may still be cleaning up its views.
		return true, s.waitQueryViewsReleased(ctx, req.GetCollectionID())
	}
	// Subscribe while still holding the exclusive collection broadcast lock so
	// any concurrent full ReleaseCollection (even if immediately followed by a
	// LoadCollection reload!) after Broadcast permanently invalidates this
	// subscription across both loadstatus.Wait and waitReleasedPartitionsStopped.
	var handoffSub *readiness.Subscription
	if s.qviewsRuntime != nil && s.qviewsRuntime.readyChanges != nil {
		handoffSub = s.qviewsRuntime.readyChanges.Subscribe(req.GetCollectionID())
		defer handoffSub.Close()
	}
	waitHandoff := func(releaseLockBeforeStage2 bool) error {
		// Wait until the current configuration is serving on every expected
		// shard/replica, then ensure older views covering the released partitions
		// confirm Down/Dropped on StreamingNode so a subsequent DropPartition can
		// proceed immediately. Reuse handoffSub across BOTH stages so a concurrent
		// full release + immediate unready reload fails promptly with
		// ErrCollectionNotLoaded rather than hanging until context timeout.
		if err := loadstatus.WaitWithSubscription(ctx, s.qviewsRuntime.loadConfigStore,
			s.qviewsRuntime.shardViewRegistry, s.qviewsRuntime.readyChanges, handoffSub,
			req.GetCollectionID(), coll.VChannelNames, 0, qviews.DataVersion{}); err != nil {
			return err
		}
		// On non-broadcast paths (repeat / unchanged message), release the
		// exclusive collection broadcast lock BEFORE Stage 2 so a delayed SN
		// Down confirmation cannot block concurrent ReleaseCollection from
		// acquiring the lock and waking handoffSub.
		if releaseLockBeforeStage2 {
			closeBroadcaster()
		}
		return s.waitReleasedPartitionsStopped(ctx, req.GetCollectionID(), req.GetPartitionIDs(), handoffSub)
	}

	// remove the partitions that should be released.
	partitionIDsSet := typeutil.NewSet(currentLoadConfig.GetPartitionIDs()...)
	previousLength := len(partitionIDsSet)
	for _, partitionID := range req.PartitionIDs {
		partitionIDsSet.Remove(partitionID)
	}

	// Desired state may already exclude these partitions while handoff is pending.
	if len(partitionIDsSet) == previousLength {
		return false, waitHandoff(true)
	}

	var msg message.BroadcastMutableMessage
	if len(partitionIDsSet) == 0 {
		// all partitions are released, release the collection directly.
		msg = message.NewDropLoadConfigMessageBuilderV2().
			WithHeader(&message.DropLoadConfigMessageHeader{
				DbId:         coll.DatabaseID,
				CollectionId: coll.ID,
			}).
			WithBody(&message.DropLoadConfigMessageBody{}).
			WithControlChannelBroadcast().
			MustBuildBroadcast()
		collectionReleased = true
	} else {
		// only some partitions are released, alter the load config.
		alterLoadConfigReq := &job.AlterLoadConfigRequest{
			IDAllocator:    s.idAllocator,
			CollectionInfo: coll,
			Current:        s.getCurrentLoadConfig(ctx, req.GetCollectionID()),
			Expected: job.ExpectedLoadConfig{
				ExpectedPartitionIDs:             partitionIDsSet.Collect(),
				ExpectedReplicaNumber:            currentLoadConfig.GetReplicaNumber(),
				ExpectedFieldIndexID:             currentLoadConfig.GetFieldIndexID(),
				ExpectedLoadFields:               currentLoadConfig.GetLoadFields(),
				ExpectedRequiredFields:           currentLoadConfig.Collection.GetRequiredFields(),
				ExpectedPriority:                 commonpb.LoadPriority_HIGH,
				ExpectedUserSpecifiedReplicaMode: currentLoadConfig.GetUserSpecifiedReplicaMode(),
				ExpectedAutoLoad:                 currentLoadConfig.AutoLoad,
			},
		}
		if msg, err = job.GenerateAlterLoadConfigMessage(ctx, alterLoadConfigReq); err != nil {
			return false, err
		}
		if msg == nil {
			return false, waitHandoff(true)
		}
		collectionReleased = false
	}
	_, err = broadcaster.Broadcast(ctx, msg)
	if err == nil && !collectionReleased {
		err = waitHandoff(false)
	}
	// Full release already waits for final cleanup in the DropLoadConfig callback.
	return collectionReleased, err
}

// waitReleasedPartitionsStopped waits until all older QueryViews (< targetVersion)
// covering any still-released partition in releasedPartitionIDs have confirmed
// Down/Dropped on StreamingNode, strengthening already-Down older views with
// PreemptServingLease so timed LeaseDuration retention does not delay handoff.
func (s *Server) waitReleasedPartitionsStopped(ctx context.Context, collectionID int64, releasedPartitionIDs []int64, subscription *readiness.Subscription) error {
	runtime := s.qviewsRuntime
	if runtime == nil || runtime.shardViewRegistry == nil || runtime.loadConfigStore == nil || runtime.readyChanges == nil || len(releasedPartitionIDs) == 0 {
		return nil
	}
	if subscription == nil {
		subscription = runtime.readyChanges.Subscribe(collectionID)
		defer subscription.Close()
	}
	// Observe release BEFORE and AFTER reading config so a concurrent full
	// ReleaseCollection (even if immediately followed by a reload) is never lost.
	if _, released := subscription.Observe(); released {
		return merr.WrapErrCollectionNotLoaded(collectionID)
	}
	cfg, targetVersion := runtime.loadConfigStore.GetConfigWithVersion(collectionID)
	if cfg == nil {
		return merr.WrapErrCollectionNotLoaded(collectionID)
	}
	if _, released := subscription.Observe(); released {
		return merr.WrapErrCollectionNotLoaded(collectionID)
	}
	pending := make([]int64, 0, len(releasedPartitionIDs))
	for _, pid := range releasedPartitionIDs {
		if !slices.Contains(cfg.PartitionIDs, pid) && !slices.Contains(pending, pid) {
			pending = append(pending, pid)
		}
	}
	if len(pending) == 0 {
		return nil
	}
	versionMatches := func(version uint64) bool {
		return runtime.loadConfigStore.VersionContainsAnyPartition(collectionID, version, pending)
	}
	for {
		if err := ctx.Err(); err != nil {
			return context.Cause(ctx)
		}
		select {
		case <-runtime.readyChanges.Done():
			return merr.WrapErrServiceUnavailableMsg("querycoord stopped while waiting for released partitions to stop serving, collection=%d", collectionID)
		default:
		}
		changed, released := subscription.Observe()
		if released || runtime.loadConfigStore.GetConfig(collectionID) == nil {
			return merr.WrapErrCollectionNotLoaded(collectionID)
		}
		runtime.shardViewRegistry.PreemptDownViewsForPartitionsBeforeVersion(ctx, collectionID, targetVersion, pending, versionMatches)
		hasActive := runtime.shardViewRegistry.HasActiveViewForPartitionsBeforeVersion(collectionID, targetVersion, pending, versionMatches)
		// Re-observe release after checking active views so a coalesced full
		// ReleaseCollection (+ optional reload) returns ErrCollectionNotLoaded
		// rather than nil.
		if _, released := subscription.Observe(); released || runtime.loadConfigStore.GetConfig(collectionID) == nil {
			return merr.WrapErrCollectionNotLoaded(collectionID)
		}
		if !hasActive {
			return nil
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-runtime.readyChanges.Done():
			return merr.WrapErrServiceUnavailableMsg("querycoord stopped while waiting for released partitions to stop serving, collection=%d", collectionID)
		case <-changed:
		}
	}
}
