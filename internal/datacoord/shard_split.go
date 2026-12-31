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

package datacoord

import (
	"context"
	"strconv"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	pkindexmanifest "github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/metacache"
	dckv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var splitWaitPollInterval = 250 * time.Millisecond

func (s *Server) splitWakeChan() chan struct{} {
	s.splitWakeOnce.Do(func() {
		s.splitWakeCh = make(chan struct{}, 1)
	})
	return s.splitWakeCh
}

func (s *Server) wakeSplitLoop() {
	select {
	case s.splitWakeChan() <- struct{}{}:
	default:
	}
}

func splitActionable(t *datapb.ShardSplitTaskInfo) bool {
	return t != nil && t.GetState() == datapb.ShardSplitTaskState_ShardSplitPreparing
}

func (s *Server) enqueueDroppedShardSplitCleanup(collectionID int64) {
	s.splitDropMu.Lock()
	if s.droppedSplitColls == nil {
		s.droppedSplitColls = make(map[int64]struct{})
	}
	s.droppedSplitColls[collectionID] = struct{}{}
	s.splitDropMu.Unlock()
	s.wakeSplitLoop()
}

func (s *Server) registerDroppedSplitHooks() {
	if s.metaStore == nil {
		return
	}
	s.splitDropHookOnce.Do(func() {
		s.metaStore.OnCollectionDropping(s.enqueueDroppedShardSplitCleanup)
		s.metaStore.OnCollectionRemoved(s.enqueueDroppedShardSplitCleanup)
	})
}

func (s *Server) isCollectionDroppedForSplit(ctx context.Context, collectionID int64) (bool, error) {
	if s.collectionDropped != nil {
		return s.collectionDropped(ctx, collectionID)
	}
	c := s.meta.GetCollection(collectionID)
	return c == nil ||
		c.State == etcdpb.CollectionState_CollectionDropping ||
		c.State == etcdpb.CollectionState_CollectionDropped, nil
}

func (s *Server) cleanupDroppedShardSplits(ctx context.Context) {
	s.splitDropMu.Lock()
	candidates := make([]int64, 0, len(s.droppedSplitColls))
	for collID := range s.droppedSplitColls {
		candidates = append(candidates, collID)
	}
	s.splitDropMu.Unlock()

	seen := make(map[int64]struct{}, len(candidates))
	for _, collID := range candidates {
		seen[collID] = struct{}{}
	}
	for _, t := range s.meta.ActiveShardSplits() {
		collID := t.GetCollectionId()
		if _, ok := seen[collID]; ok {
			continue
		}
		if c := s.meta.GetCollection(collID); c == nil || !c.IsCreated() {
			candidates = append(candidates, collID)
			seen[collID] = struct{}{}
		}
	}

	for _, collID := range candidates {
		if ctx.Err() != nil {
			return
		}
		dropped, err := s.isCollectionDroppedForSplit(ctx, collID)
		if err != nil {
			mlog.RatedWarn(ctx, rate.Every(5*time.Second), "check dropped collection for shard split cleanup failed",
				mlog.FieldCollectionID(collID), mlog.Err(err))
			continue
		}
		if dropped {
			if err := s.meta.CleanupDroppedShardSplit(ctx, collID); err != nil {
				mlog.RatedWarn(ctx, rate.Every(5*time.Second), "cleanup dropped collection shard split failed",
					mlog.FieldCollectionID(collID), mlog.Err(err))
				continue
			}
		}
		s.splitDropMu.Lock()
		delete(s.droppedSplitColls, collID)
		s.splitDropMu.Unlock()
	}
}

func (s *Server) startShardSplitLoop(ctx context.Context) {
	s.registerDroppedSplitHooks()
	wakeCh := s.splitWakeChan()
	s.serverLoopWg.Add(2)
	go func() {
		defer s.serverLoopWg.Done()
		ticker := time.NewTicker(splitWaitPollInterval)
		defer ticker.Stop()

		type retryState struct {
			nextAttempt time.Time
			delay       time.Duration
		}
		var mu sync.Mutex
		running := make(map[int64]bool)
		backoff := make(map[int64]retryState)
		var workers sync.WaitGroup
		defer workers.Wait()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			case <-wakeCh:
			}
			for _, collID := range s.meta.QuarantinedShardSplits() {
				if _, err := s.meta.ActiveShardSplit(ctx, collID); err != nil && ctx.Err() == nil {
					mlog.RatedWarn(ctx, rate.Every(5*time.Second), "reconcile quarantined shard split failed",
						mlog.FieldCollectionID(collID), mlog.Err(err))
				}
			}
			s.cleanupDroppedShardSplits(ctx)
			active := s.meta.ActionableShardSplits(splitActionable)
			actionableSet := make(map[int64]struct{}, len(active))
			now := time.Now()
			for _, t := range active {
				collID := t.GetCollectionId()
				actionableSet[collID] = struct{}{}
				mu.Lock()
				if running[collID] {
					mu.Unlock()
					continue
				}
				if b, ok := backoff[collID]; ok && now.Before(b.nextAttempt) {
					mu.Unlock()
					continue
				}
				running[collID] = true
				mu.Unlock()

				workers.Add(1)
				go func(task *datapb.ShardSplitTaskInfo) {
					defer workers.Done()
					role, _, err := ddl.GetReplicationRole(ctx)
					if err == nil {
						err = s.stepShardSplit(ctx, task, role == replicateutil.RolePrimary)
					}
					if err != nil {
						if ctx.Err() == nil {
							mlog.Warn(ctx, "retry shard split", mlog.FieldTaskID(task.GetTaskId()), mlog.String("state", task.GetState().String()), mlog.Err(err))
						}
						mu.Lock()
						delete(running, collID)
						delay := min(max(backoff[collID].delay*2, splitWaitPollInterval), 2*time.Second)
						backoff[collID] = retryState{nextAttempt: time.Now().Add(delay), delay: delay}
						mu.Unlock()
						return
					}
					next, curErr := s.meta.ActiveShardSplit(ctx, collID)
					mu.Lock()
					delete(running, collID)
					if curErr == nil && splitActionable(next) {
						backoff[collID] = retryState{nextAttempt: time.Now().Add(splitWaitPollInterval)}
					} else {
						delete(backoff, collID)
					}
					mu.Unlock()
				}(t)
			}
			mu.Lock()
			for collID := range backoff {
				if _, ok := actionableSet[collID]; !ok {
					delete(backoff, collID)
				}
			}
			mu.Unlock()
		}
	}()
	go func() {
		defer s.serverLoopWg.Done()
		for {
			timer := time.NewTimer(max(time.Second, Params.DataCoordCfg.ShardSplitCheckInterval.GetAsDuration(time.Second)))
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			if !Params.DataCoordCfg.ShardSplitEnable.GetAsBool() || !Params.DataCoordCfg.EnableCompaction.GetAsBool() {
				continue
			}
			if err := s.checkSplitClusterReady(ctx); err != nil {
				mlog.Warn(ctx, "shard split deferred", mlog.Err(err))
				continue
			}
			for _, c := range s.meta.GetAllCollections() {
				if availableSplitDMLPChannels(c) < 2 || s.checkSplitCollectionReady(ctx, c) != nil {
					continue
				}
				if task, err := s.meta.ActiveShardSplit(ctx, c.ID); err != nil || task != nil {
					continue
				}
				if source := s.hotShard(ctx, c); source != "" {
					if _, err := s.SplitShard(ctx, c.ID, source); err != nil {
						mlog.RatedWarn(ctx, rate.Every(5*time.Minute), "shard split admission deferred",
							mlog.FieldCollectionID(c.ID),
							mlog.String("source", source),
							mlog.Err(err))
					}
				}
			}
		}
	}()
}

func splitTerminal(st datapb.ShardSplitTaskState) bool {
	return st == datapb.ShardSplitTaskState_ShardSplitDone
}

func (s *Server) checkSplitClusterCapabilities(ctx context.Context) error {
	if s.session == nil {
		return merr.WrapErrServiceNotReadyMsg("session manager is not initialized for shard split capability check")
	}
	for _, role := range []string{typeutil.ProxyRole, typeutil.StreamingNodeRole, typeutil.DataNodeRole, typeutil.QueryNodeRole} {
		sessions, _, err := s.session.GetSessions(ctx, role)
		if err != nil {
			return err
		}
		for _, sess := range sessions {
			if sess != nil && !sess.ShardSplitCapable {
				return merr.WrapErrServiceNotReadyMsg("node %s (%d) does not advertise shard split capability", role, sess.ServerID)
			}
		}
	}
	return nil
}

func (s *Server) collectionHasPKIndex(ctx context.Context, collectionID int64) (bool, error) {
	if index.HasLivePKIndex(s.indexMeta, collectionID) {
		return true, nil
	}
	return s.collectionHasPKIndexManifest(ctx, collectionID)
}

func (s *Server) collectionHasPKIndexManifest(ctx context.Context, collectionID int64) (bool, error) {
	kvStore := s.kv
	if kvStore == nil && s.meta != nil {
		if cat, ok := s.meta.Catalog.(*dckv.Catalog); ok {
			kvStore = cat.MetaKv
		}
	}
	if kvStore == nil {
		return false, nil
	}
	return kvStore.HasPrefix(ctx, pkindexmanifest.PointerPrefix+strconv.FormatInt(collectionID, 10)+"/")
}

func availableSplitDMLPChannels(c *metacache.CollectionInfo) int {
	if c == nil {
		return 0
	}
	if Params.CommonCfg.PreCreatedTopicEnabled.GetAsBool() {
		topics := typeutil.NewSet(Params.CommonCfg.TopicNames.GetAsStrings()...)
		for _, pch := range c.PChannelNames {
			topics.Remove(pch)
		}
		return topics.Len()
	}
	total := Params.RootCoordCfg.DmlChannelNum.GetAsInt()
	used := typeutil.NewSet(c.PChannelNames...).Len()
	return total - used
}

func checkSplitCollectionEligible(c *metacache.CollectionInfo) error {
	if c == nil || c.State != etcdpb.CollectionState_CollectionCreated {
		return merr.WrapErrParameterInvalidMsg("collection is not created and is ineligible for online shard split")
	}
	if Params.ProxyCfg.PKUpdateEnabled.GetAsBool() {
		return merr.WrapErrParameterInvalidMsg("collection %d is ineligible for online shard split: proxy.pkUpdate.enabled is true", c.ID)
	}
	if maxShards := Params.ProxyCfg.MaxShardNum.GetAsInt(); len(c.PublishedReadVChannels())+1 > maxShards {
		return merr.WrapErrParameterInvalidMsg("collection %d is ineligible for online shard split: shard count %d would exceed proxy.maxShardNum (%d)", c.ID, len(c.PublishedReadVChannels())+1, maxShards)
	}
	if len(c.DroppingPartitions) > 0 ||
		typeutil.IsExternalCollection(c.Schema) {
		return merr.WrapErrParameterInvalidMsg("collection %d is ineligible for online shard split", c.ID)
	}
	return nil
}

func (s *Server) hotShard(ctx context.Context, c *metacache.CollectionInfo) string {
	type stats struct{ rows, bytes int64 }
	sums := map[string]stats{}
	excluded := s.meta.UnpublishedSegmentMembers(ctx, c.ID)
	for _, seg := range s.meta.SelectSegments(ctx, meta.WithCollection(c.ID)) {
		if !meta.IsSegmentHealthy(seg) || seg.GetLevel() == datapb.SegmentLevel_L0 || excluded.Contain(seg.GetID()) {
			continue
		}
		st := sums[seg.GetInsertChannel()]
		st.rows += seg.GetNumOfRows()
		st.bytes += seg.GetSegmentSize()
		sums[seg.GetInsertChannel()] = st
	}
	maxRows := Params.DataCoordCfg.ShardSplitMaxShardRows.GetAsInt64()
	maxSize := Params.DataCoordCfg.ShardSplitMaxShardSize.GetAsInt64()
	if maxRows <= 0 && maxSize <= 0 {
		return ""
	}
	bestCh := ""
	bestRatio := 0.0
	for i, ch := range c.VChannelNames {
		if len(c.ShardInfos) > 0 && c.ShardInfos[i].GetState() != etcdpb.ShardState_ShardNormal {
			continue
		}
		st := sums[ch]
		over := false
		ratio := 0.0
		if maxRows > 0 && st.rows >= maxRows {
			over = true
			if r := float64(st.rows) / float64(maxRows); r > ratio {
				ratio = r
			}
		}
		if maxSize > 0 && st.bytes >= maxSize {
			over = true
			if r := float64(st.bytes) / float64(maxSize); r > ratio {
				ratio = r
			}
		}
		if over && (bestCh == "" || ratio > bestRatio) {
			bestCh = ch
			bestRatio = ratio
		}
	}
	return bestCh
}

func (s *Server) checkSplitReplicationRole(ctx context.Context) error {
	role, repl, err := ddl.GetReplicationRole(ctx)
	if err != nil {
		return err
	}
	if role != replicateutil.RolePrimary {
		return merr.WrapErrServiceNotReadyMsg("only the primary may start a shard split")
	}
	if repl {
		return merr.WrapErrServiceNotReadyMsg("online shard split with CDC replication is not supported yet")
	}
	return nil
}

func (s *Server) checkSplitClusterReady(ctx context.Context) error {
	if err := s.checkSplitReplicationRole(ctx); err != nil {
		return err
	}
	if !Params.DataCoordCfg.EnableCompaction.GetAsBool() {
		return merr.WrapErrParameterInvalidMsg("cluster is ineligible for online shard split: compaction is disabled")
	}
	return s.checkSplitClusterCapabilities(ctx)
}

func (s *Server) checkSplitNoPKIndex(ctx context.Context, collectionID int64) error {
	hasPKIndex, err := s.collectionHasPKIndex(ctx, collectionID)
	if err != nil {
		return err
	}
	if hasPKIndex {
		return merr.WrapErrParameterInvalidMsg("collection %d has a primary key index and is ineligible for online shard split", collectionID)
	}
	return nil
}

func (s *Server) checkSplitCollectionReady(ctx context.Context, c *metacache.CollectionInfo) error {
	if err := checkSplitCollectionEligible(c); err != nil {
		return err
	}
	return s.checkSplitNoPKIndex(ctx, c.ID)
}

func (s *Server) checkSplitSourceReady(ctx context.Context, collection int64, source string) error {
	// A compacted legacy base with no replay cursor cannot certify its
	// transform prefix at cutover. Wait for normal repair.
	for _, seg := range s.meta.SelectSegments(ctx, meta.WithCollection(collection), meta.WithChannel(source), meta.SegmentFilterFunc(meta.IsSegmentHealthy)) {
		if seg.GetLevel() != datapb.SegmentLevel_L0 && meta.IsFlushState(seg.GetState()) && meta.SegmentTransformStart(seg) == 0 {
			return merr.WrapErrServiceNotReadyMsg("source segment %d has no certified transform start", seg.GetID())
		}
	}
	current, err := s.meta.ActiveShardSplit(ctx, collection)
	if err != nil {
		return err
	}
	if current != nil {
		return merr.WrapErrServiceNotReadyMsg("collection %d is already splitting", collection)
	}
	return nil
}

func (s *Server) allocSplitTask(ctx context.Context, c *metacache.CollectionInfo, source string) (*datapb.ShardSplitTaskInfo, error) {
	first, err := routing.NextVChannelIndex(c.VChannelNames)
	if err != nil {
		return nil, err
	}
	targets, err := snmanager.StaticStreamingNodeManager.AllocVirtualChannels(ctx, balancer.AllocVChannelParam{
		CollectionID:     c.ID,
		Num:              2,
		FirstIndex:       first,
		ExcludePChannels: c.PChannelNames,
		RequireReadyRW:   true,
	})
	if err != nil {
		return nil, err
	}
	id, _, err := allocator.AllocNWithContext(ctx, s.allocator, 1)
	if err != nil {
		return nil, err
	}
	return newSplitTask(id, c.ID, source, targets, c)
}

func (s *Server) SplitShard(ctx context.Context, collection int64, source string) (*datapb.ShardSplitTaskInfo, error) {
	bc, err := s.ddl.StartBroadcastWithCollectionID(ctx, collection)
	if err != nil {
		return nil, err
	}
	defer bc.Close()

	if err := s.checkSplitClusterReady(ctx); err != nil {
		return nil, err
	}
	c, err := s.meta.GetCollectionOrNotFound(collection)
	if err != nil {
		return nil, err
	}
	if err := s.checkSplitCollectionReady(ctx, c); err != nil {
		return nil, err
	}
	if err := s.checkSplitSourceReady(ctx, collection, source); err != nil {
		return nil, err
	}
	t, err := s.allocSplitTask(ctx, c, source)
	if err != nil {
		return nil, err
	}
	if err := s.meta.SaveShardSplitTask(ctx, nil, t); err != nil {
		return nil, err
	}
	s.wakeSplitLoop()
	return t, nil
}

func (s *Server) CheckShardSplitOperation(ctx context.Context, collection int64, op string) error {
	return s.meta.CheckShardSplitOperation(ctx, collection, op)
}

// stepShardSplit drives the Preparing stage of online shard split and parks
// cleanly once PrepareShardSplit has been acknowledged into ShardSplitCompacting.
func (s *Server) stepShardSplit(ctx context.Context, t *datapb.ShardSplitTaskInfo, primary bool) error {
	switch t.GetState() {
	case datapb.ShardSplitTaskState_ShardSplitPreparing:
		if !primary {
			return s.dropUnbroadcastPreparingTask(ctx, t, "", nil)
		}
		return s.broadcastShardSplit(ctx, t)
	case datapb.ShardSplitTaskState_ShardSplitCompacting:
		// Compacting, Prewarming, Switching, Draining, and RetiringSource land
		// in follow-up PRs; park cleanly here after PrepareShardSplit ACKs.
		return nil
	default:
		return nil
	}
}
