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
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type SplitQueryViews interface {
	SplitCollectionLoaded(collectionID int64) bool
	SplitViewsReady(collectionID int64, targets []string, version qviews.DataVersion, prewarm bool) bool
	ReleaseSplitShard(ctx context.Context, collectionID int64, channel string) error
}

type SplitSecondaries interface {
	ShardSplitTopology(context.Context) (uint64, error)
	CheckShardSplitPeersReachable(context.Context, uint64) error
	CheckShardSplitSecondaries(context.Context, *datapb.ShardSplitTaskInfo) (bool, error)
}

var splitDeferredLogInterval = 5 * time.Minute

type splitDeferredLogKey struct {
	collectionID int64
	source       string
	reason       string
}

func classifySplitDeferredReason(err error) string {
	if err == nil {
		return "none"
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "pchannel") || strings.Contains(msg, "channel") && (strings.Contains(msg, "not enough") || strings.Contains(msg, "no available") || strings.Contains(msg, "insufficient")):
		return "pchannel_exhausted"
	case strings.Contains(msg, "standby") || strings.Contains(msg, "peer"):
		return "peer_unreachable"
	case strings.Contains(msg, "ineligible"):
		return "ineligible"
	default:
		return "other"
	}
}

func (s *Server) recordSplitAdmissionDeferred(ctx context.Context, collectionID int64, source, reason string, err error) {
	metrics.DataCoordShardSplitAdmissionDeferredTotal.WithLabelValues(paramtable.GetStringNodeID(), reason).Inc()
	key := splitDeferredLogKey{collectionID: collectionID, source: source, reason: reason}
	now := time.Now()
	if prev, ok := s.splitDeferredLog.Load(key); ok && now.Sub(prev.(time.Time)) < splitDeferredLogInterval {
		return
	}
	s.splitDeferredLog.Store(key, now)
	mlog.Warn(ctx, "shard split admission deferred",
		mlog.FieldCollectionID(collectionID),
		mlog.String("source", source),
		mlog.String("reason", reason),
		mlog.Err(err))
}

func (s *Server) SetSplitQueryViews(views SplitQueryViews) { s.splitQueryViews = views }
func (s *Server) SetSplitRetirePublisher(publish func(context.Context, *datapb.ShardSplitTaskInfo) error) {
	s.splitRetirePublisher = publish
}

func (s *Server) SetSplitSecondaries(peers SplitSecondaries) { s.splitSecondaries = peers }

func (s *Server) startShardSplitLoop(ctx context.Context) {
	s.serverLoopWg.Add(2)
	go func() {
		defer s.serverLoopWg.Done()
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		var running sync.Map
		var workers sync.WaitGroup
		defer workers.Wait()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			for _, t := range s.meta.ActiveShardSplits() {
				if t.GetCollectionDropping() {
					continue
				}
				if _, already := running.LoadOrStore(t.GetCollectionId(), struct{}{}); already {
					continue
				}
				workers.Add(1)
				go func() {
					defer workers.Done()
					defer running.Delete(t.GetCollectionId())
					role, repl, err := ddl.GetReplicationRole(ctx)
					if err == nil {
						err = s.stepShardSplit(ctx, t, role == replicateutil.RolePrimary, repl)
					}
					if err != nil && ctx.Err() == nil {
						mlog.Warn(ctx, "retry shard split", mlog.Int64("taskID", t.GetTaskId()), mlog.String("state", t.GetState().String()), mlog.Err(err))
					}
				}()
			}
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
			role, _, err := ddl.GetReplicationRole(ctx)
			if err != nil {
				mlog.Warn(ctx, "could not determine shard split issuer role", mlog.Err(err))
				continue
			}
			if role != replicateutil.RolePrimary {
				continue
			}
			for _, c := range s.meta.GetAllCollections() {
				if !splitCollectionEligible(c) {
					continue
				}
				task, err := s.meta.ActiveShardSplit(ctx, c.ID)
				if err != nil || task != nil {
					continue
				}
				if source := s.hotShard(ctx, c); source != "" {
					if _, err := s.SplitShard(ctx, c.ID, source); err != nil {
						s.recordSplitAdmissionDeferred(ctx, c.ID, source, classifySplitDeferredReason(err), err)
					}
				}
			}
		}
	}()
}

func splitTerminal(st datapb.ShardSplitTaskState) bool {
	return st == datapb.ShardSplitTaskState_ShardSplitDone
}

func splitCollectionEligible(c *metacache.CollectionInfo) bool {
	return c.State == etcdpb.CollectionState_CollectionCreated && len(c.Partitions) <= Params.DataCoordCfg.ShardSplitMaxPartitions.GetAsInt() && len(c.DroppingPartitions) == 0 && !typeutil.IsExternalCollection(c.Schema)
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
	for i, ch := range c.VChannelNames {
		if len(c.ShardInfos) > 0 && c.ShardInfos[i].GetState() != etcdpb.ShardState_ShardNormal {
			continue
		}
		st := sums[ch]
		if (maxRows > 0 && st.rows >= maxRows) || (maxSize > 0 && st.bytes >= maxSize) {
			return ch
		}
	}
	return ""
}

func (s *Server) SplitShard(ctx context.Context, collection int64, source string) (*datapb.ShardSplitTaskInfo, error) {
	bc, err := s.ddl.StartBroadcastWithCollectionID(ctx, collection)
	if err != nil {
		return nil, err
	}
	defer bc.Close()
	role, repl, err := ddl.GetReplicationRole(ctx)
	if err != nil {
		return nil, err
	}
	if role != replicateutil.RolePrimary {
		return nil, merr.WrapErrServiceNotReadyMsg("only the primary may start a shard split")
	}
	c, err := s.meta.GetCollectionOrNotFound(collection)
	if err != nil {
		return nil, err
	}
	if !splitCollectionEligible(c) || !Params.DataCoordCfg.EnableCompaction.GetAsBool() {
		return nil, merr.WrapErrParameterInvalidMsg("collection %d is ineligible for online shard split", collection)
	}
	// A compacted legacy base with no replay cursor cannot certify its
	// transform prefix at cutover. Wait for normal repair.
	for _, seg := range s.meta.SelectSegments(ctx, meta.WithCollection(collection), meta.WithChannel(source), meta.SegmentFilterFunc(meta.IsSegmentHealthy)) {
		if seg.GetLevel() != datapb.SegmentLevel_L0 && meta.IsFlushState(seg.GetState()) && meta.SegmentTransformStart(seg) == 0 {
			return nil, merr.WrapErrServiceNotReadyMsg("source segment %d has no certified transform start", seg.GetID())
		}
	}
	current, err := s.meta.ActiveShardSplit(ctx, collection)
	if err != nil {
		return nil, err
	}
	if current != nil {
		return nil, merr.WrapErrServiceNotReadyMsg("collection %d is already splitting", collection)
	}
	version, err := s.splitTopology(ctx, repl)
	if err != nil {
		return nil, err
	}
	if repl {
		if err := s.splitSecondaries.CheckShardSplitPeersReachable(ctx, version); err != nil {
			return nil, err
		}
	}
	base := splitBaseImage(c)
	first, err := nextSplitChannelIndex(base)
	if err != nil {
		return nil, err
	}
	targets, err := snmanager.StaticStreamingNodeManager.AllocVirtualChannels(ctx, balancer.AllocVChannelParam{CollectionID: collection, Num: 2, FirstIndex: first, ExcludePChannels: c.PChannelNames})
	if err != nil {
		return nil, err
	}
	id, _, err := allocator.AllocNWithContext(ctx, s.allocator, 1)
	if err != nil {
		return nil, err
	}
	t, err := newSplitTask(id, collection, source, targets, base)
	if err != nil {
		return nil, err
	}
	t.ReplicateTopologyVersion = version
	if err = s.meta.SaveShardSplitTask(ctx, nil, t); err != nil {
		return nil, err
	}
	return t, nil
}

func (s *Server) splitTopology(ctx context.Context, repl bool) (uint64, error) {
	if !repl {
		return 0, nil
	}
	if s.splitSecondaries == nil {
		return 0, merr.WrapErrServiceNotReadyMsg("split peer precondition transport is not ready")
	}
	v, err := s.splitSecondaries.ShardSplitTopology(ctx)
	if err == nil && v == 0 {
		return 0, merr.WrapErrServiceNotReadyMsg("split replication topology has no version")
	}
	return v, err
}

func (s *Server) saveSplitState(ctx context.Context, t *datapb.ShardSplitTaskInfo, state datapb.ShardSplitTaskState) error {
	n := proto.Clone(t).(*datapb.ShardSplitTaskInfo)
	n.State = state
	return s.meta.SaveShardSplitTask(ctx, t, n)
}

func (s *Server) CheckShardSplitOperation(ctx context.Context, collection int64, op string) error {
	return s.meta.CheckShardSplitOperation(ctx, collection, op)
}

func (s *Server) BeginDroppedShardSplit(ctx context.Context, collection int64) error {
	return s.meta.BeginDroppedShardSplit(ctx, collection)
}

func (s *Server) CompleteDroppedShardSplit(ctx context.Context, collection int64, dropTicks map[string]uint64) error {
	return s.meta.CompleteDroppedShardSplit(ctx, collection, dropTicks)
}

// stepShardSplit drives the forward-only 8-state shard split lifecycle:
// Planning -> Preparing -> PreSplitCompacting -> Prewarming -> Activating ->
// Draining -> RetiringSource -> Done.
func (s *Server) stepShardSplit(ctx context.Context, t *datapb.ShardSplitTaskInfo, primary, repl bool) error {
	switch t.GetState() {
	case datapb.ShardSplitTaskState_ShardSplitPlanning:
		if primary {
			return s.saveSplitState(ctx, t, datapb.ShardSplitTaskState_ShardSplitPreparing)
		}
	case datapb.ShardSplitTaskState_ShardSplitPreparing:
		if primary {
			return s.broadcastShardSplit(ctx, t)
		}
	case datapb.ShardSplitTaskState_ShardSplitCompacting:
		done, err := s.compactMixedSourceSegments(ctx, t)
		if err != nil || !done {
			return err
		}
		return s.saveSplitState(ctx, t, datapb.ShardSplitTaskState_ShardSplitPrewarming)
	case datapb.ShardSplitTaskState_ShardSplitPrewarming:
		// An import admitted before Prepare may publish mixed segments while
		// Prewarming is active. Rewrite those before cutover.
		for _, seg := range s.sourceSegments(ctx, t) {
			if seg.GetLevel() != datapb.SegmentLevel_L0 && seg.GetSplitTargetVchannel() == "" {
				return s.saveSplitState(ctx, t, datapb.ShardSplitTaskState_ShardSplitCompacting)
			}
		}
		if s.splitQueryViews.SplitCollectionLoaded(t.GetCollectionId()) {
			ready, err := s.refreshSplitPrewarm(ctx, t)
			if err != nil || !ready {
				return err
			}
		}
		if !primary {
			return nil
		}
		if repl {
			version, err := s.splitTopology(ctx, repl)
			if err != nil {
				return err
			}
			if version != t.GetReplicateTopologyVersion() {
				return merr.WrapErrServiceNotReadyMsg("split %d waiting on replication topology match (%d != %d)", t.GetTaskId(), version, t.GetReplicateTopologyVersion())
			}
			ready, err := s.splitSecondaries.CheckShardSplitSecondaries(ctx, t)
			if !ready || err != nil {
				return err
			}
		}
		if s.hasSplitImports(ctx, t) {
			return nil
		}
		// Serialize admission of the last import with entering Activating.
		guard, err := s.ddl.StartBroadcastWithCollectionID(ctx, t.GetCollectionId())
		if err != nil {
			return err
		}
		defer guard.Close()
		if s.hasSplitImports(ctx, t) {
			return nil
		}
		return s.saveSplitState(ctx, t, datapb.ShardSplitTaskState_ShardSplitSwitching)
	case datapb.ShardSplitTaskState_ShardSplitSwitching:
		if primary {
			return s.broadcastShardSplit(ctx, t)
		}
	case datapb.ShardSplitTaskState_ShardSplitDraining:
		if err := s.splitQueryViews.ReleaseSplitShard(ctx, t.GetCollectionId(), t.GetSourceVchannel()); err != nil {
			return err
		}
		ready, err := s.drainSplitSource(ctx, t)
		if err != nil || !ready {
			return err
		}
		return s.meta.FinishShardSplitDrain(ctx, t)
	case datapb.ShardSplitTaskState_ShardSplitRetiringSource:
		return s.retireSplitSource(ctx, t)
	}
	return nil
}

func (s *Server) splitTargetsReady(t *datapb.ShardSplitTaskInfo, prewarm bool) bool {
	return !s.splitQueryViews.SplitCollectionLoaded(t.GetCollectionId()) || t.GetTargetDataviewVersion() != nil && s.splitQueryViews.SplitViewsReady(t.GetCollectionId(), slices.Clone(t.GetTargetVchannels()), qviews.FromProtoDataVersion(t.GetTargetDataviewVersion()), prewarm)
}

func (s *Server) refreshSplitPrewarm(ctx context.Context, t *datapb.ShardSplitTaskInfo) (bool, error) {
	version, err := s.meta.PublishShardSplitPrewarm(ctx, t)
	if err != nil {
		return false, err
	}
	if t.GetTargetDataviewVersion() == nil || !version.EQ(qviews.FromProtoDataVersion(t.GetTargetDataviewVersion())) {
		n := proto.Clone(t).(*datapb.ShardSplitTaskInfo)
		n.TargetDataviewVersion = version.IntoProto()
		return false, s.meta.SaveShardSplitTask(ctx, t, n)
	}
	return s.splitTargetsReady(t, true), nil
}

func (s *Server) CheckSplitActivation(ctx context.Context, collectionID, taskID int64) error {
	t, err := s.meta.ActiveShardSplit(ctx, collectionID)
	if err != nil {
		return err
	}
	if t == nil {
		history, err := s.meta.ListShardSplitTasks(ctx)
		if err != nil {
			return err
		}
		for _, past := range history {
			if past.GetTaskId() == taskID && past.GetCollectionId() == collectionID && past.GetState() == datapb.ShardSplitTaskState_ShardSplitDone {
				return nil
			}
		}
	}
	if t.GetTaskId() == taskID && !t.GetCollectionDropping() {
		switch t.GetState() {
		case datapb.ShardSplitTaskState_ShardSplitDraining, datapb.ShardSplitTaskState_ShardSplitRetiringSource:
			return nil
		case datapb.ShardSplitTaskState_ShardSplitPrewarming, datapb.ShardSplitTaskState_ShardSplitSwitching:
			if s.splitTargetsReady(t, true) {
				return nil
			}
		}
	}
	return merr.WrapErrServiceNotReadyMsg("local shard split %d has not completed target prewarm", taskID)
}
