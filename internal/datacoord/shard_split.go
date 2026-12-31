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

	"github.com/cockroachdb/errors"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	pkindexmanifest "github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (s *Server) startShardSplitLoop(ctx context.Context) {
	s.serverLoopWg.Add(1)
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
				if ctx.Err() != nil || !Params.DataCoordCfg.ShardSplitEnable.GetAsBool() || !Params.DataCoordCfg.EnableCompaction.GetAsBool() {
					break
				}
				if availableSplitDMLPChannels(c) < 2 ||
					s.meta.HasActiveShardSplit(c.ID) ||
					checkSplitCollectionEligible(c) != nil ||
					index.HasLivePKIndex(s.indexMeta, c.ID) {
					continue
				}
				source := s.hotShard(ctx, c)
				if source == "" {
					continue
				}
				if err := s.checkSplitNoPKIndex(ctx, c.ID); err != nil {
					continue
				}
				if _, _, err := s.trySplitShard(ctx, c.ID, source); err != nil {
					mlog.RatedWarn(ctx, rate.Every(5*time.Minute), "shard split admission deferred",
						mlog.FieldCollectionID(c.ID),
						mlog.String("source", source),
						mlog.Err(err))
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
		return merr.WrapErrCollectionNotFound(0, "collection is not created and is ineligible for online shard split")
	}
	if Params.ProxyCfg.PKUpdateEnabled.GetAsBool() {
		return merr.WrapErrOperationNotSupportedMsg("collection %d is ineligible for online shard split: proxy.pkUpdate.enabled is true", c.ID)
	}
	if len(c.DroppingPartitions) > 0 {
		return merr.WrapErrServiceNotReadyMsg("collection %d has dropping partitions: retry shard split after partition drop completes", c.ID)
	}
	if typeutil.IsExternalCollection(c.Schema) {
		return merr.WrapErrOperationNotSupportedMsg("collection %d is ineligible for online shard split", c.ID)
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
		return merr.WrapErrOperationNotSupportedMsg("cluster is ineligible for online shard split: compaction is disabled")
	}
	return s.checkSplitClusterCapabilities(ctx)
}

func (s *Server) checkSplitNoPKIndex(ctx context.Context, collectionID int64) error {
	hasPKIndex, err := s.collectionHasPKIndex(ctx, collectionID)
	if err != nil {
		return err
	}
	if hasPKIndex {
		return merr.WrapErrOperationNotSupportedMsg("collection %d has a primary key index and is ineligible for online shard split", collectionID)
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

type preparedSplitRouting struct {
	targets        []string
	taskID         int64
	shardModulus   uint32
	firstResidues  []uint32
	secondResidues []uint32
}

func (s *Server) allocPrepareTargets(ctx context.Context, c *metacache.CollectionInfo, source string) (preparedSplitRouting, error) {
	first, err := routing.NextVChannelIndex(c.VChannelNames)
	if err != nil {
		return preparedSplitRouting{}, err
	}
	targets, err := snmanager.StaticStreamingNodeManager.AllocVirtualChannels(ctx, balancer.AllocVChannelParam{
		CollectionID:     c.ID,
		Num:              2,
		FirstIndex:       first,
		ExcludePChannels: c.PChannelNames,
		RequireReadyRW:   true,
	})
	if err != nil {
		return preparedSplitRouting{}, err
	}
	if len(targets) != 2 {
		return preparedSplitRouting{}, merr.WrapErrDataIntegrityMsg("allocated %d target vchannels for collection %d, want 2", len(targets), c.ID)
	}
	_, _, nextInfos, nextModulus, changed, err := routing.ApplyPrepare(
		c.VChannelNames, c.PChannelNames, c.ShardInfos, c.ShardModulus,
		source, [2]string{targets[0], targets[1]},
	)
	if err != nil {
		return preparedSplitRouting{}, err
	}
	if !changed {
		return preparedSplitRouting{}, merr.WrapErrServiceNotReadyMsg("collection %d already prepared targets %v", c.ID, targets)
	}
	id, _, err := allocator.AllocNWithContext(ctx, s.allocator, 1)
	if err != nil {
		return preparedSplitRouting{}, err
	}
	return preparedSplitRouting{
		targets:        targets,
		taskID:         id,
		shardModulus:   nextModulus,
		firstResidues:  slices.Clone(nextInfos[len(nextInfos)-2].GetResidues()),
		secondResidues: slices.Clone(nextInfos[len(nextInfos)-1].GetResidues()),
	}, nil
}

func (s *Server) trySplitShard(ctx context.Context, collection int64, source string) (*datapb.ShardSplitTaskInfo, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	bc, acquired, err := s.ddl.TryStartBroadcastWithCollectionID(ctx, collection)
	if err != nil || !acquired {
		return nil, false, err
	}
	defer bc.Close()
	if !Params.DataCoordCfg.ShardSplitEnable.GetAsBool() {
		return nil, false, nil
	}
	task, err := s.splitShardLocked(ctx, bc, collection, source)
	if err != nil {
		return nil, false, err
	}
	return task, true, nil
}

// SplitShard validates admission under the collection broadcast lock, allocates
// target VChannels, and broadcasts PrepareShardSplitMessageV2 with AckSyncUp so
// pre-split growing segments finish L1 publication before ObserveShardSplitAck
// persists the task at ShardSplitCompacting.
func (s *Server) SplitShard(ctx context.Context, collection int64, source string) (*datapb.ShardSplitTaskInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	bc, err := s.ddl.StartBroadcastWithCollectionID(ctx, collection)
	if err != nil {
		return nil, err
	}
	defer bc.Close()
	return s.splitShardLocked(ctx, bc, collection, source)
}

func (s *Server) splitShardLocked(ctx context.Context, bc broadcaster.BroadcastAPI, collection int64, source string) (*datapb.ShardSplitTaskInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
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
	prep, err := s.allocPrepareTargets(ctx, c, source)
	if err != nil {
		return nil, err
	}

	channels := []string{source, prep.targets[0], prep.targets[1]}
	msg := message.NewPrepareShardSplitMessageBuilderV2().
		WithIdempotencyKey(message.NewCollectionScopedIdempotencyKey(collection, strconv.FormatInt(prep.taskID, 10))).
		WithHeader(&message.PrepareShardSplitMessageHeader{
			CollectionId:         collection,
			SplitTaskId:          prep.taskID,
			SourceVchannel:       source,
			TargetVchannels:      slices.Clone(prep.targets),
			ShardModulus:         prep.shardModulus,
			FirstTargetResidues:  prep.firstResidues,
			SecondTargetResidues: prep.secondResidues,
		}).
		WithBody(&message.PrepareShardSplitMessageBody{
			Schema:       c.Schema,
			PartitionIds: c.Partitions,
		}).
		WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).
		MustBuildBroadcast()
	if _, err := bc.Broadcast(ctx, msg); err != nil {
		return nil, err
	}
	return &datapb.ShardSplitTaskInfo{
		TaskId:          prep.taskID,
		CollectionId:    collection,
		SourceVchannel:  source,
		TargetVchannels: slices.Clone(prep.targets),
		State:           datapb.ShardSplitTaskState_ShardSplitCompacting,
	}, nil
}

// ObserveShardSplitAck persists the DataCoord shard split task directly at
// ShardSplitCompacting once PrepareShardSplitMessageV2 has synced up across the
// source and target VChannels.
func (s *Server) ObserveShardSplitAck(ctx context.Context, r message.BroadcastResultPrepareShardSplitMessageV2) error {
	if r.Message == nil {
		return merr.WrapErrDataIntegrityMsg("nil PrepareShardSplit acknowledgement message")
	}
	h := r.Message.Header()
	c, err := s.meta.GetCollectionOrNotFound(h.GetCollectionId())
	if err != nil {
		if errors.Is(err, merr.ErrCollectionNotFound) {
			return nil
		}
		return err
	}
	if !c.IsCreated() {
		return nil
	}
	targets := h.GetTargetVchannels()
	if len(targets) != 2 || funcutil.ToPhysicalChannel(targets[0]) == funcutil.ToPhysicalChannel(targets[1]) {
		return merr.WrapErrDataIntegrityMsg("prepare split %d has invalid target channels", h.GetSplitTaskId())
	}
	srcRes := r.Results[h.GetSourceVchannel()]
	if srcRes == nil || srcRes.TimeTick == 0 {
		return merr.WrapErrDataIntegrityMsg(
			"prepare split %d missing source vchannel %s acknowledgement timetick",
			h.GetSplitTaskId(), h.GetSourceVchannel(),
		)
	}
	return s.meta.EnsurePreparedShardSplitTask(ctx, &datapb.ShardSplitTaskInfo{
		TaskId:          h.GetSplitTaskId(),
		CollectionId:    h.GetCollectionId(),
		SourceVchannel:  h.GetSourceVchannel(),
		TargetVchannels: slices.Clone(targets),
		State:           datapb.ShardSplitTaskState_ShardSplitCompacting,
	})
}

// DropCollectionShardSplit cleans up persisted and in-memory shard split records
// synchronously during the DropCollection ACK callback.
func (s *Server) DropCollectionShardSplit(ctx context.Context, collectionID int64) error {
	if s.meta == nil {
		return nil
	}
	return s.meta.CleanupDroppedShardSplit(ctx, collectionID)
}

func (s *Server) CheckShardSplitOperation(ctx context.Context, collection int64, op string) error {
	return s.meta.CheckShardSplitOperation(ctx, collection, op)
}
