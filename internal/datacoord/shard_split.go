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
	"slices"
	"strconv"
	"time"

	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	pkindexmanifest "github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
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

func (s *Server) enqueueDroppedShardSplitCleanup(collectionID int64) {
	if s.meta == nil || !s.meta.HasKnownShardSplitRecords(collectionID) {
		return
	}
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
	candidates := typeutil.NewUniqueSet()
	s.splitDropMu.Lock()
	for collID := range s.droppedSplitColls {
		candidates.Insert(collID)
	}
	s.splitDropMu.Unlock()

	for _, t := range s.meta.ActiveShardSplits() {
		collID := t.GetCollectionId()
		if c := s.meta.GetCollection(collID); c == nil || !c.IsCreated() {
			candidates.Insert(collID)
		}
	}

	for collID := range candidates {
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
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			case <-wakeCh:
			}
			s.cleanupDroppedShardSplits(ctx)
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
				if availableSplitDMLPChannels(c) < 2 || s.meta.HasActiveShardSplit(c.ID) || s.checkSplitCollectionReady(ctx, c) != nil {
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
	if s.kv == nil {
		return false, merr.WrapErrServiceNotReadyMsg("meta kv is not initialized for shard split pkindex check")
	}
	return s.kv.HasPrefix(ctx, pkindexmanifest.PointerPrefix+strconv.FormatInt(collectionID, 10)+"/")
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
	if len(c.DroppingPartitions) > 0 {
		return merr.WrapErrServiceNotReadyMsg("collection %d has dropping partitions: retry shard split after partition drop completes", c.ID)
	}
	if typeutil.IsExternalCollection(c.Schema) {
		return merr.WrapErrParameterInvalidMsg("collection %d is ineligible for online shard split", c.ID)
	}
	return nil
}

func exceedRatio(val, limit int64) float64 {
	if limit <= 0 || val < limit {
		return -1
	}
	return float64(val) / float64(limit)
}

func (s *Server) hotShard(ctx context.Context, c *metacache.CollectionInfo) string {
	maxRows := Params.DataCoordCfg.ShardSplitMaxShardRows.GetAsInt64()
	maxSize := Params.DataCoordCfg.ShardSplitMaxShardSize.GetAsInt64()
	if (maxRows <= 0 && maxSize <= 0) || s.meta.IsCollectionCompactionBlocked(c.ID) {
		return ""
	}
	type stats struct {
		rows, bytes int64
		blocked     bool
	}
	sums := map[string]stats{}
	excluded := s.meta.UnpublishedSegmentMembers(ctx, c.ID)
	for _, seg := range s.meta.SelectSegments(ctx, meta.WithCollection(c.ID)) {
		if !meta.IsSegmentHealthy(seg) || seg.GetLevel() == datapb.SegmentLevel_L0 || excluded.Contain(seg.GetID()) {
			continue
		}
		st := sums[seg.GetInsertChannel()]
		if meta.IsFlushState(seg.GetState()) && (meta.SegmentTransformStart(seg) == 0 || s.meta.IsSegmentCompactionProtected(seg.GetID())) {
			st.blocked = true
		}
		st.rows += seg.GetNumOfRows()
		st.bytes += seg.GetSegmentSize()
		sums[seg.GetInsertChannel()] = st
	}
	bestCh := ""
	bestRatio := 0.0
	for i, ch := range c.VChannelNames {
		if len(c.ShardInfos) > 0 && c.ShardInfos[i].GetState() != etcdpb.ShardState_ShardNormal {
			continue
		}
		st := sums[ch]
		if st.blocked {
			continue
		}
		if r := max(exceedRatio(st.rows, maxRows), exceedRatio(st.bytes, maxSize)); r >= 1 && r > bestRatio {
			bestCh, bestRatio = ch, r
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
	if s.meta.HasActiveShardSplit(collection) {
		return merr.WrapErrServiceNotReadyMsg("collection %d is already splitting", collection)
	}
	if s.meta.IsCollectionCompactionBlocked(collection) {
		return merr.WrapErrServiceNotReadyMsg("collection %d compaction is blocked by snapshot protection", collection)
	}
	for _, seg := range s.meta.SelectSegments(ctx, meta.WithCollection(collection), meta.WithChannel(source), meta.SegmentFilterFunc(meta.IsSegmentHealthy)) {
		if seg.GetLevel() == datapb.SegmentLevel_L0 || !meta.IsFlushState(seg.GetState()) {
			continue
		}
		// A compacted legacy base with no replay cursor cannot certify its
		// transform prefix at cutover. Wait for normal repair.
		if meta.SegmentTransformStart(seg) == 0 {
			return merr.WrapErrServiceNotReadyMsg("source segment %d has no certified transform start", seg.GetID())
		}
		if s.meta.IsSegmentCompactionProtected(seg.GetID()) {
			return merr.WrapErrServiceNotReadyMsg("source segment %d is protected from compaction by snapshot", seg.GetID())
		}
	}
	return nil
}

func (s *Server) allocPrepareTargets(ctx context.Context, c *metacache.CollectionInfo, source string) ([]string, int64, error) {
	first, err := routing.NextVChannelIndex(c.VChannelNames)
	if err != nil {
		return nil, 0, err
	}
	targets, err := snmanager.StaticStreamingNodeManager.AllocVirtualChannels(ctx, balancer.AllocVChannelParam{
		CollectionID:     c.ID,
		Num:              2,
		FirstIndex:       first,
		ExcludePChannels: c.PChannelNames,
		RequireReadyRW:   true,
	})
	if err != nil {
		return nil, 0, err
	}
	if len(targets) != 2 {
		return nil, 0, merr.WrapErrDataIntegrityMsg("allocated %d target vchannels for collection %d, want 2", len(targets), c.ID)
	}
	_, _, _, _, changed, err := routing.ApplyPrepare(
		c.VChannelNames, c.PChannelNames, c.ShardInfos, c.ShardModulus,
		source, [2]string{targets[0], targets[1]},
	)
	if err != nil {
		return nil, 0, err
	}
	if !changed {
		return nil, 0, merr.WrapErrServiceNotReadyMsg("collection %d already prepared targets %v", c.ID, targets)
	}
	id, _, err := allocator.AllocNWithContext(ctx, s.allocator, 1)
	if err != nil {
		return nil, 0, err
	}
	return targets, id, nil
}

// SplitShard validates admission under the collection broadcast lock, allocates
// target VChannels, and broadcasts PrepareShardSplitMessageV2 in one step using
// FastAck. ObserveShardSplitAck persists the task at ShardSplitCompacting.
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
	targets, id, err := s.allocPrepareTargets(ctx, c, source)
	if err != nil {
		return nil, err
	}

	channels := []string{source, targets[0], targets[1]}
	msg := message.NewPrepareShardSplitMessageBuilderV2().
		WithIdempotencyKey(message.NewCollectionScopedIdempotencyKey(collection, strconv.FormatInt(id, 10))).
		WithHeader(&message.PrepareShardSplitMessageHeader{
			CollectionId:    collection,
			SplitTaskId:     id,
			SourceVchannel:  source,
			TargetVchannels: slices.Clone(targets),
		}).
		WithBody(&message.PrepareShardSplitMessageBody{
			Schema:       c.Schema,
			PartitionIds: c.Partitions,
		}).
		WithBroadcast(channels).
		MustBuildBroadcast()
	res, err := bc.Broadcast(ctx, msg)
	if err != nil {
		return nil, err
	}
	var prepareTT uint64
	if res != nil && res.AppendResults[source] != nil {
		prepareTT = res.AppendResults[source].TimeTick
	}
	return &datapb.ShardSplitTaskInfo{
		TaskId:          id,
		CollectionId:    collection,
		SourceVchannel:  source,
		TargetVchannels: slices.Clone(targets),
		State:           datapb.ShardSplitTaskState_ShardSplitCompacting,
		PrepareTimeTick: prepareTT,
	}, nil
}

func (s *Server) CheckShardSplitOperation(ctx context.Context, collection int64, op string) error {
	return s.meta.CheckShardSplitOperation(ctx, collection, op)
}
