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
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// This file implements the segment change groupInspector: the notification-driven driver
// of the group state machine (design §4.1):
//
//   - STAGED: re-evaluate readiness per member via the shared segmentReadiness
//     predicate; when every member is ready, transition to READY (persisted,
//     independent catalog txn). Unconvergeable groups (member externally
//     dropped, C23 schema fence behind) FAIL immediately instead of burning the
//     staging timeout; a group past SegmentChangeStagingTimeout ABORTS.
//   - READY: trigger publishGroup. On failure, only an unconvergeable condition
//     (member gone) FAILs the group; every transient failure (manifest-lock
//     contention, monotonicity conflict, catalog retry exhaustion) leaves the
//     group READY for the next round.
//
// FAILED/ABORTED members are reclaimed here and during startup recovery.
//
// The inspector is nil-safe by construction: with no persisted groups the loop
// is a no-op, and every meta access guards nil (a dataview-less DataCoord runs
// the same code — publishGroup already branches on dataViewManager == nil).
type segmentChangeInspector struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mt      *meta.Meta
	alloc   allocator.Allocator
	cleaner *segmentChangeCleaner
	pending map[int64]int64 // group -> collection, owned by the loop; only alive groups
}

func newSegmentChangeInspector(ctx context.Context, mt *meta.Meta, alloc allocator.Allocator) *segmentChangeInspector {
	ctx, cancel := context.WithCancel(ctx)
	return &segmentChangeInspector{
		ctx:     ctx,
		cancel:  cancel,
		mt:      mt,
		alloc:   alloc,
		pending: make(map[int64]int64),
	}
}

// Start launches notifications and periodic reconciliation. It is safe with a
// nil meta (no groups can exist, the loop no-ops) and on a dataview-less
// DataCoord (publishGroup branches internally).
func (i *segmentChangeInspector) Start() {
	if i.mt == nil {
		mlog.Warn(context.TODO(), "segment change inspector started without meta; disabling", mlog.Int("goroutines", 0))
		return
	}
	i.wg.Add(1)
	go i.loop()
}

func (i *segmentChangeInspector) Stop() {
	i.cancel()
	i.wg.Wait()
}

func (i *segmentChangeInspector) loop() {
	defer i.wg.Done()
	retryInterval := Params.DataCoordCfg.SegmentChangeCheckInterval.GetAsDuration(time.Second)
	reconcileInterval := Params.DataCoordCfg.TaskCheckInterval.GetAsDuration(time.Second)
	mlog.Info(i.ctx, "start segment change inspector loop",
		mlog.Duration("retryInterval", retryInterval), mlog.Duration("reconcileInterval", reconcileInterval))
	retryTicker := time.NewTicker(retryInterval)
	defer retryTicker.Stop()
	reconcileTicker := time.NewTicker(reconcileInterval)
	defer reconcileTicker.Stop()
	wake := i.mt.SegmentChangeNotifications()
	// Recovery must not wait for the first reconciliation tick. Notifications
	// already recorded during startup remain queued across this scan.
	i.checkAllGroups(i.ctx)
	for {
		select {
		case <-i.ctx.Done():
			return
		case <-wake:
			i.checkNotifiedGroups(i.ctx)
		case <-retryTicker.C:
			for id := range i.pending {
				i.checkGroup(i.ctx, id)
			}
		case <-reconcileTicker.C:
			i.checkAllGroups(i.ctx)
		}
	}
}

// Collection completion notifications inspect only already-pending groups.
// Registrations carry their own IDs, including groups created during a pass.
func (i *segmentChangeInspector) checkNotifiedGroups(ctx context.Context) {
	notice := i.mt.TakeSegmentChangeNotifications()
	ids := make(map[int64]struct{}, len(notice.GroupIDs))
	for _, id := range notice.GroupIDs {
		ids[id] = struct{}{}
	}
	if len(notice.CollectionIDs) > 0 {
		collections := make(map[int64]struct{}, len(notice.CollectionIDs))
		for _, id := range notice.CollectionIDs {
			collections[id] = struct{}{}
		}
		for id, collectionID := range i.pending {
			if _, changed := collections[collectionID]; changed {
				ids[id] = struct{}{}
			}
		}
	}
	for id := range ids {
		i.checkGroup(ctx, id)
	}
}

// Full reconciliation and terminal cleanup retain the long scan interval.
func (i *segmentChangeInspector) checkAllGroups(ctx context.Context) {
	groups := i.mt.GetSegmentChangeGroupsByCollection(ctx, 0)
	for _, g := range groups {
		switch g.State {
		case model.SegmentChangeStateStaged, model.SegmentChangeStateReady:
			i.checkGroup(ctx, g.GroupID)
		case model.SegmentChangeStateFailed, model.SegmentChangeStateAborted:
			i.reclaimGroup(ctx, g)
		}
	}
	i.cleaner.clean(ctx, groups)
}

func (i *segmentChangeInspector) checkGroup(ctx context.Context, id int64) {
	g := i.mt.GetSegmentChangeGroup(ctx, 0, id)
	if g != nil && g.State == model.SegmentChangeStateStaged {
		i.evaluateStaged(ctx, g)
		// READY must have been persisted successfully. A failed write or a
		// concurrent retirement cannot be replaced with our speculative clone.
		g = i.mt.GetSegmentChangeGroup(ctx, 0, id)
	}
	if g != nil && g.State == model.SegmentChangeStateReady {
		i.tryPublish(ctx, g)
	}
	g = i.mt.GetSegmentChangeGroup(ctx, 0, id)
	if g != nil && !g.IsTerminal() {
		i.pending[id] = g.CollectionID
	} else {
		delete(i.pending, id)
	}
}

// evaluateStaged re-evaluates a STAGED group's members with the shared
// readiness predicate. All members ready -> READY; any unconvergeable member
// (missing, Dropped, schema version behind while staged — C23) -> FAILED; a
// group older than SegmentChangeStagingTimeout -> ABORTED; otherwise wait for
// the next round.
//
// The unconvergeable scan runs BEFORE the wait scan: if the first not-ready
// member is merely converging (index/stats in flight) while a later member is
// schema-behind, the C23 fail-fast must still fire this round instead of
// waiting out the batch until the first member converges (design C23).
func (i *segmentChangeInspector) evaluateStaged(ctx context.Context, g *model.SegmentChangeGroup) {
	coll := i.mt.GetCollection(g.CollectionID)
	if coll == nil || coll.Schema == nil {
		i.failGroup(ctx, g, "collection dropped or schema-less while staged")
		return
	}
	if g.PartitionID > 0 && coll.Partitions != nil && !slices.Contains(coll.Partitions, g.PartitionID) {
		i.abortGroup(ctx, g, "partition dropped while staged")
		return
	}
	readiness := i.mt.PrepareReadiness(coll)
	if readiness == nil {
		i.failGroup(ctx, g, "cannot prepare readiness for collection")
		return
	}
	// First pass: unconvergeable conditions (fail-fast, never a wait).
	for _, id := range g.NewSegmentIDs {
		seg := i.mt.GetSegment(ctx, id)
		if seg == nil || (seg.GetState() == commonpb.SegmentState_Dropped && !meta.IsEmptySegmentChangeOutput(seg)) {
			if g.AwaitCommitFence && g.CommitTS == 0 {
				return // WAL may already be durable; the job owns pre-fence failure.
			}
			i.failGroup(ctx, g, fmt.Sprintf("member %d externally dropped", id))
			return
		}
		if meta.IsEmptySegmentChangeOutput(seg) {
			continue
		}
		// Mix, BumpSchema, and ClusterShuffle outputs are owned here. Import and
		// legacy clustering jobs have their own recovery and publication fences.
		if (g.Source == model.SegmentChangeSourceMixCompaction ||
			g.Source == model.SegmentChangeSourceBumpSchema ||
			g.Source == model.SegmentChangeSourceClusterShuffle) && !g.AwaitCommitFence {
			if reason, failed := readiness.PKLookupFailure(seg); failed {
				i.failGroup(ctx, g, fmt.Sprintf("member %d PK lookup failed: %s", id, reason))
				return
			}
		}
		// C23: a schema bump landing while a group is staged is UNCONVERGEABLE —
		// the bump materialization only targets visible segments, so nothing can
		// advance a staged member's SchemaVersion. Fail immediately instead of
		// waiting out the staging timeout.
		if !readiness.SchemaReady(seg) {
			if g.AwaitCommitFence && g.CommitTS == 0 {
				return
			}
			i.failGroup(ctx, g, fmt.Sprintf("member %d schema version behind collection while staged (C23)", id))
			return
		}
	}
	// Second pass: wait on the still-converging members, bounded by the staging
	// timeout.
	for _, id := range g.NewSegmentIDs {
		seg := i.mt.GetSegment(ctx, id)
		if seg == nil {
			// Member vanished between the two scans: treat as not ready and let
			// the next round's unconvergeable scan fail-fast (FAILED).
			return
		}
		if !meta.IsEmptySegmentChangeOutput(seg) && !readiness.Ready(seg) {
			if !g.AwaitCommitFence && i.stagingTimedOut(g) {
				i.abortGroup(ctx, g, "staging timeout")
				return
			}
			return
		}
	}

	ready := g.Clone()
	ready.State = model.SegmentChangeStateReady
	ready.ReadyTS = time.Now().Unix()
	if err := i.mt.UpdateSegmentChangeGroup(ctx, ready); err != nil {
		mlog.Warn(ctx, "segment change inspector failed to mark group ready, will retry",
			mlog.Int64("groupID", g.GroupID),
			mlog.Int64("collectionID", g.CollectionID),
			mlog.Err(err))
		return
	}
	mlog.Info(ctx, "segment change group marked ready",
		mlog.Int64("groupID", g.GroupID),
		mlog.Int64("collectionID", g.CollectionID),
		mlog.Int64("readyTS", ready.ReadyTS))
}

// tryPublish drives a READY group through publishGroup. Success (or an
// idempotent replay) converges the group to COMMITTED inside publishGroup's
// composite write. Failures:
//   - errSegmentChangeGroupCollectionDropped -> ABORTED;
//   - a member gone from meta or Dropped -> FAILED (unconvergeable);
//   - every other error is transient -> keep READY, retry next round.
func (i *segmentChangeInspector) tryPublish(ctx context.Context, g *model.SegmentChangeGroup) {
	if g.AwaitCommitFence && g.CommitTS == 0 {
		return // Only the WAL ack callback can bind the channel's commit TS.
	}
	err := i.mt.PublishGroup(ctx, g, i.alloc)
	if err == nil {
		return
	}
	if errors.Is(err, meta.ErrSegmentChangeGroupCollectionDropped) {
		i.abortGroup(ctx, g, "collection data views dropped at publish")
		return
	}
	if g.IsClusterSnapshotPublish() {
		if errors.Is(err, merr.ErrDataIntegrity) {
			i.abortGroup(ctx, g, fmt.Sprintf("snapshot publish aborted: %v", err))
			return
		}
		mlog.Warn(ctx, "segment change inspector cluster snapshot publish failed, will retry",
			mlog.Int64("groupID", g.GroupID),
			mlog.Int64("collectionID", g.CollectionID),
			mlog.Err(err))
		return
	}
	if (g.HasCluster() && errors.Is(err, merr.ErrDataIntegrity)) || i.groupUnconvergeable(ctx, g) {
		i.failGroup(ctx, g, fmt.Sprintf("publish failed: %v", err))
		return
	}
	// R5: a publish rejected because a member's readiness regressed after READY
	// (index rebuild retry / index DDL / schema fence) must go back to STAGED
	// for re-evaluation, not retry READY forever.
	if i.groupNoLongerReady(ctx, g) {
		i.regressToStaged(ctx, g)
		return
	}
	mlog.Warn(ctx, "segment change inspector publish failed, will retry",
		mlog.Int64("groupID", g.GroupID),
		mlog.Int64("collectionID", g.CollectionID),
		mlog.Err(err))
}

// groupNoLongerReady reports whether any member's readiness regressed after the
// group was marked READY. This is the R5 signal: the publish was rejected by
// the Phase-2 index / schema re-check, so the group must be re-evaluated from
// STAGED instead of retrying an impossible publish.
func (i *segmentChangeInspector) groupNoLongerReady(ctx context.Context, g *model.SegmentChangeGroup) bool {
	coll := i.mt.GetCollection(g.CollectionID)
	if coll == nil || coll.Schema == nil {
		return true
	}
	readiness := i.mt.PrepareReadiness(coll)
	if readiness == nil {
		return true
	}
	for _, id := range g.NewSegmentIDs {
		seg := i.mt.GetSegment(ctx, id)
		if seg != nil && !meta.IsEmptySegmentChangeOutput(seg) && !readiness.Ready(seg) {
			return true
		}
	}
	return false
}

// regressToStaged moves a READY group back to STAGED (design R5 "abort back to
// STAGED"): a readiness regression between READY and publish means the READY
// decision no longer holds and the members must be re-evaluated from scratch.
func (i *segmentChangeInspector) regressToStaged(ctx context.Context, g *model.SegmentChangeGroup) {
	clone := g.Clone()
	clone.State = model.SegmentChangeStateStaged
	clone.ReadyTS = 0
	if err := i.mt.UpdateSegmentChangeGroup(ctx, clone); err != nil {
		mlog.Warn(ctx, "segment change inspector failed to regress ready group to staged",
			mlog.Int64("groupID", g.GroupID),
			mlog.Int64("collectionID", g.CollectionID),
			mlog.Err(err))
		return
	}
	mlog.Info(ctx, "segment change group regressed to staged for re-evaluation",
		mlog.Int64("groupID", g.GroupID),
		mlog.Int64("collectionID", g.CollectionID))
}

// groupUnconvergeable reports whether the group can no longer be published,
// aligned with the design's publish failure matrix: a member externally dropped
// (Dropped / removed from meta), a member with no data footprint, or a member
// no longer staged by this group (ownership mismatch). Such a group can never
// reach COMMITTED, so retrying is pointless.
func (i *segmentChangeInspector) groupUnconvergeable(ctx context.Context, g *model.SegmentChangeGroup) bool {
	for _, id := range g.NewSegmentIDs {
		seg := i.mt.GetSegment(ctx, id)
		if meta.IsEmptySegmentChangeOutput(seg) {
			continue
		}
		if seg == nil || seg.GetState() == commonpb.SegmentState_Dropped {
			return true
		}
		if len(seg.GetBinlogs()) == 0 && seg.GetManifestPath() == "" {
			return true
		}
		// Ownership mismatch: the member must still be staged by THIS group
		// (e.g. a DDL re-staged or dropped it while the group was alive).
		if owner := i.mt.GetSegmentChangeGroupBySegmentID(ctx, id); owner == nil || owner.GroupID != g.GroupID {
			return true
		}
	}
	return false
}

// stagingTimedOut reports whether the group exceeded SegmentChangeStagingTimeout
// since CreateTS (Unix seconds). A zero CreateTS (legacy record) never times out.
func (i *segmentChangeInspector) stagingTimedOut(g *model.SegmentChangeGroup) bool {
	// The WAL can be durable before the ack callback binds its timetick to
	// every group. Only the import job's explicit failure path may abandon a
	// group waiting for that fence.
	if g.AwaitCommitFence {
		return false
	}
	// These producers already own their job lifecycle. Slow index builds do
	// not make their outputs invalid and must not introduce a new one-hour
	// failure where the producer previously waited for completion.
	switch g.Source {
	case model.SegmentChangeSourceClustering, model.SegmentChangeSourceClusterShuffle,
		model.SegmentChangeSourceClusterStatsInit, model.SegmentChangeSourceClusterStatsRefresh,
		model.SegmentChangeSourceCopySegment, model.SegmentChangeSourceExternalRefresh:
		return false
	}
	if g.CreateTS <= 0 {
		return false
	}
	timeout := Params.DataCoordCfg.SegmentChangeStagingTimeout.GetAsDuration(time.Second)
	return time.Now().Unix()-g.CreateTS > int64(timeout.Seconds())
}

func (i *segmentChangeInspector) failGroup(ctx context.Context, g *model.SegmentChangeGroup, reason string) {
	i.applyTerminalTransition(ctx, g, model.SegmentChangeStateFailed, reason)
}

func (i *segmentChangeInspector) abortGroup(ctx context.Context, g *model.SegmentChangeGroup, reason string) {
	i.applyTerminalTransition(ctx, g, model.SegmentChangeStateAborted, reason)
}

func (i *segmentChangeInspector) applyTerminalTransition(ctx context.Context, g *model.SegmentChangeGroup, state model.SegmentChangeState, reason string) {
	if g.IsTerminal() {
		return
	}
	terminal := g.Clone()
	terminal.State = state
	terminal.FailReason = reason
	if err := i.mt.UpdateSegmentChangeGroup(ctx, terminal); err != nil {
		mlog.Warn(ctx, "segment change inspector failed to apply terminal state",
			mlog.Int64("groupID", g.GroupID),
			mlog.String("state", state.String()),
			mlog.String("reason", reason),
			mlog.Err(err))
		return
	}
	i.reclaimGroup(ctx, terminal)
	if terminal.IsClusterSnapshotPublish() && terminal.CollectionID > 0 {
		i.mt.NotifyClusterMaintenance(terminal.CollectionID)
	}
	mlog.Info(ctx, "segment change group reached terminal state",
		mlog.Int64("groupID", g.GroupID),
		mlog.Int64("collectionID", g.CollectionID),
		mlog.String("state", state.String()),
		mlog.String("reason", reason))
}

func (i *segmentChangeInspector) reclaimGroup(ctx context.Context, g *model.SegmentChangeGroup) {
	if err := i.mt.ReclaimSegmentChangeGroup(ctx, g); err != nil {
		mlog.Warn(ctx, "segment change member reclamation failed, will retry",
			mlog.Int64("groupID", g.GroupID), mlog.Err(err))
	}
}
