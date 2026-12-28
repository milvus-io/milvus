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
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	pkindexmanifest "github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/metacache"
	dckv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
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

var (
	splitDeferredLogInterval = 5 * time.Minute
	splitWaitPollInterval    = 250 * time.Millisecond
)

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
	case strings.Contains(msg, "capability") || strings.Contains(msg, "advertise shard split") || strings.Contains(msg, "compaction disabled") || strings.Contains(msg, "hooks are not initialized"):
		return "capability_missing"
	case errors.Is(err, merr.ErrPrivilegeNotAuthenticated) || errors.Is(err, merr.ErrPrivilegeNotPermitted) ||
		strings.Contains(msg, "unauthenticated") || strings.Contains(msg, "permission") || strings.Contains(msg, "privilege") || strings.Contains(msg, "forbidden") || strings.Contains(msg, "unauthorized"):
		return "permission_denied"
	case strings.Contains(msg, "standby") || strings.Contains(msg, "peer"):
		return "peer_unreachable"
	case strings.Contains(msg, "ineligible"):
		return "ineligible"
	default:
		return "other"
	}
}

func (s *Server) clearSplitDeferredLog(collectionID int64) {
	s.splitDeferredLog.Range(func(k, _ any) bool {
		if key, ok := k.(splitDeferredLogKey); ok && key.collectionID == collectionID {
			s.splitDeferredLog.Delete(k)
		}
		return true
	})
}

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
	wakeCh := s.splitWakeChan()
	s.serverLoopWg.Add(2)
	go func() {
		defer s.serverLoopWg.Done()
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		var running sync.Map
		var backoffMu sync.Mutex
		type retryState struct {
			nextAttempt time.Time
			delay       time.Duration
		}
		retryBackoff := make(map[int64]retryState)
		waitUntil := make(map[int64]time.Time)
		var wakeEpoch uint64
		var workers sync.WaitGroup
		defer workers.Wait()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			case <-wakeCh:
				backoffMu.Lock()
				wakeEpoch++
				clear(waitUntil)
				backoffMu.Unlock()
			}
			active := s.meta.ActiveShardSplits()
			s.updateShardSplitActiveMetrics()
			activeSet := make(map[int64]struct{}, len(active))
			now := time.Now()
			for _, t := range active {
				collID := t.GetCollectionId()
				activeSet[collID] = struct{}{}
				if t.GetCollectionDropping() {
					continue
				}
				backoffMu.Lock()
				rs, hasBackoff := retryBackoff[collID]
				waitDeadline, hasWait := waitUntil[collID]
				startEpoch := wakeEpoch
				backoffMu.Unlock()
				if (hasBackoff && now.Before(rs.nextAttempt)) || (hasWait && now.Before(waitDeadline)) {
					continue
				}
				if _, already := running.LoadOrStore(collID, struct{}{}); already {
					continue
				}
				workers.Add(1)
				go func(task *datapb.ShardSplitTaskInfo, epoch uint64) {
					defer workers.Done()
					defer running.Delete(collID)
					role, repl, err := ddl.GetReplicationRole(ctx)
					if err == nil {
						err = s.stepShardSplit(ctx, task, role == replicateutil.RolePrimary, repl)
					}
					if err != nil {
						if ctx.Err() == nil {
							mlog.Warn(ctx, "retry shard split", mlog.Int64("taskID", task.GetTaskId()), mlog.String("state", task.GetState().String()), mlog.Err(err))
						}
						backoffMu.Lock()
						delete(waitUntil, collID)
						delay := retryBackoff[collID].delay * 2
						if delay < 250*time.Millisecond {
							delay = 250 * time.Millisecond
						}
						if delay > 2*time.Second {
							delay = 2 * time.Second
						}
						retryBackoff[collID] = retryState{nextAttempt: time.Now().Add(delay), delay: delay}
						backoffMu.Unlock()
						return
					}
					next, curErr := s.meta.ActiveShardSplit(ctx, collID)
					backoffMu.Lock()
					delete(retryBackoff, collID)
					if curErr == nil && next != nil && !splitTerminal(next.GetState()) {
						if next.GetState() != task.GetState() {
							delete(waitUntil, collID)
							backoffMu.Unlock()
							s.wakeSplitLoop()
							return
						}
						if wakeEpoch == epoch {
							waitUntil[collID] = time.Now().Add(splitWaitPollInterval)
							backoffMu.Unlock()
							return
						}
						delete(waitUntil, collID)
						backoffMu.Unlock()
						s.wakeSplitLoop()
						return
					}
					delete(waitUntil, collID)
					backoffMu.Unlock()
				}(t, startEpoch)
			}
			backoffMu.Lock()
			for collID := range retryBackoff {
				if _, ok := activeSet[collID]; !ok {
					delete(retryBackoff, collID)
				}
			}
			for collID := range waitUntil {
				if _, ok := activeSet[collID]; !ok {
					delete(waitUntil, collID)
				}
			}
			backoffMu.Unlock()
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
			if !Params.DataCoordCfg.ShardSplitEnable.GetAsBool() || !Params.DataCoordCfg.EnableCompaction.GetAsBool() || !s.splitRuntimeHooksReady() {
				continue
			}
			maxConcurrent := Params.DataCoordCfg.ShardSplitMaxConcurrentTasks.GetAsInt()
			if maxConcurrent <= 0 {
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
			if err := s.checkSplitClusterCapabilities(ctx); err != nil {
				mlog.Warn(ctx, "shard split deferred until cluster sessions advertise split capability", mlog.Err(err))
				continue
			}
			activeCount := 0
			for _, t := range s.meta.ActiveShardSplits() {
				if t != nil && !splitTerminal(t.GetState()) {
					activeCount++
				}
			}
			if activeCount >= maxConcurrent {
				continue
			}
			for _, c := range s.meta.GetAllCollections() {
				if !splitCollectionEligible(c) || availableSplitDMLPChannels(c) < 2 {
					continue
				}
				hasPKIndex, err := s.collectionHasPKIndex(ctx, c.ID)
				if err != nil || hasPKIndex {
					continue
				}
				task, err := s.meta.ActiveShardSplit(ctx, c.ID)
				if err != nil || task != nil {
					continue
				}
				if source := s.hotShard(ctx, c); source != "" {
					if _, err := s.SplitShard(ctx, c.ID, source); err != nil {
						s.recordSplitAdmissionDeferred(ctx, c.ID, source, classifySplitDeferredReason(err), err)
					} else {
						activeCount++
						if activeCount >= maxConcurrent {
							break
						}
					}
				}
			}
		}
	}()
}

func splitTerminal(st datapb.ShardSplitTaskState) bool {
	return st == datapb.ShardSplitTaskState_ShardSplitDone
}

func (s *Server) splitRuntimeHooksReady() bool {
	return s.splitQueryViews != nil && s.splitRetirePublisher != nil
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
			if sess != nil && !sess.Stopping && !sess.ShardSplitCapable {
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

func splitCollectionEligible(c *metacache.CollectionInfo) bool {
	return c != nil &&
		c.State == etcdpb.CollectionState_CollectionCreated &&
		!Params.ProxyCfg.PKUpdateEnabled.GetAsBool() &&
		len(c.PublishedReadVChannels())+1 <= Params.ProxyCfg.MaxShardNum.GetAsInt() &&
		len(c.Partitions) <= Params.DataCoordCfg.ShardSplitMaxPartitions.GetAsInt() &&
		len(c.DroppingPartitions) == 0 &&
		!typeutil.IsExternalCollection(c.Schema)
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

func (s *Server) SplitShard(ctx context.Context, collection int64, source string) (*datapb.ShardSplitTaskInfo, error) {
	if !s.splitRuntimeHooksReady() {
		return nil, merr.WrapErrServiceNotReadyMsg("shard split query/retire hooks are not initialized")
	}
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
	if err := s.checkSplitClusterCapabilities(ctx); err != nil {
		return nil, err
	}
	c, err := s.meta.GetCollectionOrNotFound(collection)
	if err != nil {
		return nil, err
	}
	if Params.ProxyCfg.PKUpdateEnabled.GetAsBool() {
		return nil, merr.WrapErrParameterInvalidMsg("collection %d is ineligible for online shard split: proxy.pkUpdate.enabled is true", collection)
	}
	if maxShards := Params.ProxyCfg.MaxShardNum.GetAsInt(); len(c.PublishedReadVChannels())+1 > maxShards {
		return nil, merr.WrapErrParameterInvalidMsg("collection %d is ineligible for online shard split: shard count %d would exceed proxy.maxShardNum (%d)", collection, len(c.PublishedReadVChannels())+1, maxShards)
	}
	if !splitCollectionEligible(c) || !Params.DataCoordCfg.EnableCompaction.GetAsBool() {
		return nil, merr.WrapErrParameterInvalidMsg("collection %d is ineligible for online shard split", collection)
	}
	hasPKIndex, err := s.collectionHasPKIndex(ctx, collection)
	if err != nil {
		return nil, err
	}
	if hasPKIndex {
		return nil, merr.WrapErrParameterInvalidMsg("collection %d has a primary key index and is ineligible for online shard split", collection)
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
	changed, err := s.meta.TrySaveShardSplitTask(ctx, nil, t)
	if err != nil {
		return nil, err
	}
	if changed {
		s.splitMetrics.recordTaskStarted(t.GetTaskId(), t.GetState())
	}
	s.updateShardSplitActiveMetrics()
	s.wakeSplitLoop()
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

func (s *Server) getSplitPrewarmVersion(taskID int64) (qviews.DataVersion, bool) {
	s.splitPrewarmVersionsMu.Lock()
	defer s.splitPrewarmVersionsMu.Unlock()
	ver, ok := s.splitPrewarmVersions[taskID]
	return ver, ok
}

func (s *Server) setSplitPrewarmVersion(taskID int64, ver qviews.DataVersion) {
	s.splitPrewarmVersionsMu.Lock()
	if s.splitPrewarmVersions == nil {
		s.splitPrewarmVersions = make(map[int64]qviews.DataVersion)
	}
	s.splitPrewarmVersions[taskID] = ver
	s.splitPrewarmVersionsMu.Unlock()
}

func (s *Server) clearSplitPrewarmVersion(taskID int64) {
	s.splitPrewarmVersionsMu.Lock()
	delete(s.splitPrewarmVersions, taskID)
	s.splitPrewarmVersionsMu.Unlock()
}

func (s *Server) saveSplitState(ctx context.Context, t *datapb.ShardSplitTaskInfo, state datapb.ShardSplitTaskState) error {
	n := proto.Clone(t).(*datapb.ShardSplitTaskInfo)
	n.State = state
	changed, err := s.meta.TrySaveShardSplitTask(ctx, t, n)
	if err != nil {
		return err
	}
	if state != datapb.ShardSplitTaskState_ShardSplitPrewarming && state != datapb.ShardSplitTaskState_ShardSplitSwitching {
		s.clearSplitPrewarmVersion(t.GetTaskId())
	}
	if changed {
		s.splitMetrics.recordStateTransition(t.GetTaskId(), t.GetState(), state)
	}
	s.updateShardSplitActiveMetrics()
	return nil
}

func (s *Server) CheckShardSplitOperation(ctx context.Context, collection int64, op string) error {
	return s.meta.CheckShardSplitOperation(ctx, collection, op)
}

func (s *Server) BeginDroppedShardSplit(ctx context.Context, collection int64) error {
	return s.meta.BeginDroppedShardSplit(ctx, collection)
}

func (s *Server) CompleteDroppedShardSplit(ctx context.Context, collection int64) error {
	active, _ := s.meta.ActiveShardSplit(ctx, collection)
	s.clearSplitDeferredLog(collection)
	if err := s.meta.CompleteDroppedShardSplit(ctx, collection); err != nil {
		return err
	}
	if active != nil {
		s.clearSplitPrewarmVersion(active.GetTaskId())
		s.splitMetrics.recordTaskDropped(active.GetTaskId())
	}
	s.updateShardSplitActiveMetrics()
	return nil
}

// stepShardSplit drives the forward-only 8-state shard split lifecycle:
// Planning -> Preparing -> Compacting -> Prewarming -> Switching ->
// Draining -> RetiringSource -> Done.
func (s *Server) stepShardSplit(ctx context.Context, t *datapb.ShardSplitTaskInfo, primary, repl bool) error {
	switch t.GetState() {
	case datapb.ShardSplitTaskState_ShardSplitPlanning:
		if !primary {
			dropped, err := s.meta.TryDropUnbroadcastShardSplit(ctx, t)
			if err != nil {
				return err
			}
			s.clearSplitPrewarmVersion(t.GetTaskId())
			if dropped {
				s.splitMetrics.recordTaskDropped(t.GetTaskId())
			}
			s.updateShardSplitActiveMetrics()
			return nil
		}
		return s.saveSplitState(ctx, t, datapb.ShardSplitTaskState_ShardSplitPreparing)
	case datapb.ShardSplitTaskState_ShardSplitPreparing:
		if !primary {
			dropped, err := s.meta.TryDropUnbroadcastShardSplit(ctx, t)
			if err != nil {
				return err
			}
			s.clearSplitPrewarmVersion(t.GetTaskId())
			if dropped {
				s.splitMetrics.recordTaskDropped(t.GetTaskId())
			}
			s.updateShardSplitActiveMetrics()
			return nil
		}
		return s.broadcastShardSplit(ctx, t)
	case datapb.ShardSplitTaskState_ShardSplitCompacting:
		s.clearSplitPrewarmVersion(t.GetTaskId())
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
		if s.splitQueryViews != nil && s.splitQueryViews.SplitCollectionLoaded(t.GetCollectionId()) {
			ready, err := s.ensureSplitPrewarm(ctx, t)
			if err != nil || !ready {
				return err
			}
		}
		if !primary {
			return nil
		}
		if err := s.checkSplitClusterCapabilities(ctx); err != nil {
			return err
		}
		if repl {
			if _, err := s.splitTopology(ctx, repl); err != nil {
				return err
			}
			ready, err := s.splitSecondaries.CheckShardSplitSecondaries(ctx, t)
			if !ready || err != nil {
				return err
			}
		}
		if s.hasSplitImports(ctx, t) {
			return nil
		}
		// Serialize admission of the last import and late mixed-segment publication
		// with entering Switching under the collection DDL broadcast guard.
		guard, err := s.ddl.StartBroadcastWithCollectionID(ctx, t.GetCollectionId())
		if err != nil {
			return err
		}
		defer guard.Close()
		current, err := s.meta.ActiveShardSplit(ctx, t.GetCollectionId())
		if err != nil || current == nil || current.GetTaskId() != t.GetTaskId() ||
			current.GetState() != datapb.ShardSplitTaskState_ShardSplitPrewarming || current.GetCollectionDropping() {
			return err
		}
		if s.hasSplitImports(ctx, current) {
			return nil
		}
		for _, seg := range s.sourceSegments(ctx, current) {
			if seg.GetLevel() != datapb.SegmentLevel_L0 && seg.GetSplitTargetVchannel() == "" {
				return s.saveSplitState(ctx, current, datapb.ShardSplitTaskState_ShardSplitCompacting)
			}
		}
		if s.splitQueryViews != nil && s.splitQueryViews.SplitCollectionLoaded(current.GetCollectionId()) {
			ready, err := s.ensureSplitPrewarm(ctx, current)
			if err != nil || !ready {
				return err
			}
		}
		return s.saveSplitState(ctx, current, datapb.ShardSplitTaskState_ShardSplitSwitching)
	case datapb.ShardSplitTaskState_ShardSplitSwitching:
		if primary {
			return s.broadcastShardSplit(ctx, t)
		}
		// Keep prewarm views published/refreshed on a former primary demoted by CDC
		// SwitchOver after persisting Switching locally (before SwitchShardSplit
		// committed on the WAL), so shardSplitPeerReadiness can verify readiness for
		// the newly promoted primary without breaking forward-only state progression.
		if s.splitQueryViews != nil && s.splitQueryViews.SplitCollectionLoaded(t.GetCollectionId()) {
			_, err := s.ensureSplitPrewarm(ctx, t)
			return err
		}
		return nil
	case datapb.ShardSplitTaskState_ShardSplitDraining:
		s.clearSplitPrewarmVersion(t.GetTaskId())
		if s.splitQueryViews == nil {
			return merr.WrapErrServiceNotReadyMsg("shard split query views are not initialized")
		}
		if err := s.splitQueryViews.ReleaseSplitShard(ctx, t.GetCollectionId(), t.GetSourceVchannel()); err != nil {
			return err
		}
		if s.splitQueryViews.SplitCollectionLoaded(t.GetCollectionId()) &&
			!s.splitQueryViews.SplitViewsReady(t.GetCollectionId(), slices.Clone(t.GetTargetVchannels()), qviews.DataVersion{}, false) {
			return nil
		}
		ready, err := s.drainSplitSource(ctx, t)
		if err != nil || !ready {
			return err
		}
		changed, err := s.meta.TryFinishShardSplitDrain(ctx, t)
		if err != nil {
			return err
		}
		if changed {
			s.splitMetrics.recordStateTransition(t.GetTaskId(), t.GetState(), datapb.ShardSplitTaskState_ShardSplitRetiringSource)
		}
		s.updateShardSplitActiveMetrics()
		return nil
	case datapb.ShardSplitTaskState_ShardSplitRetiringSource:
		s.clearSplitPrewarmVersion(t.GetTaskId())
		if s.splitRetirePublisher == nil {
			return merr.WrapErrServiceNotReadyMsg("shard split retire publisher is not initialized")
		}
		return s.retireSplitSource(ctx, t)
	}
	return nil
}

func (s *Server) splitTargetsReady(ctx context.Context, t *datapb.ShardSplitTaskInfo) (bool, error) {
	if s.splitQueryViews == nil {
		return false, merr.WrapErrServiceNotReadyMsg("shard split query views are not initialized")
	}
	if !s.splitQueryViews.SplitCollectionLoaded(t.GetCollectionId()) {
		return true, nil
	}
	pinnedVer, hasPinned := s.getSplitPrewarmVersion(t.GetTaskId())
	if !hasPinned {
		return false, nil
	}
	ref, err := s.meta.DataViewManager.Latest(ctx, t.GetCollectionId())
	if err != nil || ref == nil {
		return false, err
	}
	defer ref.Deref()
	view := ref.DataView()
	found := 0
	for _, sh := range view.GetShards() {
		if slices.Contains(t.GetTargetVchannels(), sh.GetVchannel()) {
			found++
		}
	}
	if found != len(t.GetTargetVchannels()) {
		return false, nil
	}
	return s.splitQueryViews.SplitViewsReady(t.GetCollectionId(), slices.Clone(t.GetTargetVchannels()), pinnedVer, true), nil
}

func (s *Server) ensureSplitPrewarm(ctx context.Context, t *datapb.ShardSplitTaskInfo) (bool, error) {
	if s.splitQueryViews == nil {
		return false, merr.WrapErrServiceNotReadyMsg("shard split query views are not initialized")
	}
	ref, err := s.meta.DataViewManager.Latest(ctx, t.GetCollectionId())
	if err != nil {
		return false, err
	}
	hasAllTargets := false
	if ref != nil {
		found := 0
		for _, sh := range ref.DataView().GetShards() {
			if slices.Contains(t.GetTargetVchannels(), sh.GetVchannel()) {
				found++
			}
		}
		ref.Deref()
		hasAllTargets = len(t.GetTargetVchannels()) > 0 && found == len(t.GetTargetVchannels())
	}
	pinnedVer, hasPinned := s.getSplitPrewarmVersion(t.GetTaskId())
	if !hasPinned || !hasAllTargets {
		pinnedVer, err = s.meta.PublishShardSplitPrewarm(ctx, t)
		if err != nil {
			return false, err
		}
		s.setSplitPrewarmVersion(t.GetTaskId(), pinnedVer)
	}
	return s.splitQueryViews.SplitViewsReady(t.GetCollectionId(), slices.Clone(t.GetTargetVchannels()), pinnedVer, true), nil
}
