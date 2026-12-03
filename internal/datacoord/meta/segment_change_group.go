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

package meta

import (
	"context"
	"sort"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// This file implements the group lifecycle layer of segment change staging:
// the READY -> COMMITTED atomic publication (publishGroup). It is dual-mode —
// the same code publishes on a dataview-enabled DataCoord (members visible +
// superseded retired + group COMMITTED + a new DataView snapshot in ONE catalog
// txn) and on a dataview-less DataCoord (the SegmentMeta-only composite write;
// the legacy view then reads the committed members directly). The state machine
// (STAGED->READY evaluation, FAILED/ABORTED transitions, recovery replay) lives
// in the inspector / reconciler; publishGroup never transitions the group on
// failure, it only reports it.

// errSegmentChangeGroupCollectionDropped reports a publish aborted because the
// collection's DataViews were dropped in the window (PublishChange returns nil):
// there is no consumer to publish into, so the caller should ABORT the group and
// reclaim its members.
var ErrSegmentChangeGroupCollectionDropped = errors.New("segment change group publish: collection data views dropped")

// Finalized zero-row outputs represent absence, including the Dropped
// tombstones produced by mix/sort compaction. Growing/Flushing/Importing row
// counts can still be provisional. L0 carries deletes, not rows.
func isEmptySegmentChangeOutput(seg *SegmentInfo) bool {
	return seg != nil && seg.GetNumOfRows() == 0 && seg.GetLevel() != datapb.SegmentLevel_L0 &&
		(seg.GetState() == commonpb.SegmentState_Flushed || seg.GetState() == commonpb.SegmentState_Dropped)
}

func IsEmptySegmentChangeOutput(seg *SegmentInfo) bool {
	return isEmptySegmentChangeOutput(seg)
}

// groupUsesPublishCommitTS reports whether the group's source allocates a
// publish commit timestamp (design §5.4, C5): import / CDC / copy rows carry a
// data timestamp allocated at creation and become "officially present" at
// commit_ts. Compaction outputs (mix/sort/clustering/forcemerge) MUST keep
// CommitTimestamp=0 — their rows keep per-input normalized timestamps, and a
// non-zero commit_ts makes segcore treat every row as inserted at commit_ts,
// dropping any delete with a timestamp <= commit_ts (MVCC/TTL shift).
func GroupUsesPublishCommitTS(source model.SegmentChangeSource) bool {
	switch source {
	case model.SegmentChangeSourceImportJob,
		model.SegmentChangeSourceCopySegment,
		model.SegmentChangeSourceCDCReplicated:
		return true
	default:
		return false
	}
}

func populateClusterDataViewEvent(ev *dataview.ChangeGroupDataViewEvent, g *model.SegmentChangeGroup) {
	if !g.HasCluster() {
		return
	}
	c := g.Cluster
	ev.ClusterPlanID = g.SourceJobID
	ev.ClusterSourceIDs = g.SupersededSegmentIDs
	ev.ClusterDeltaScope = c.Scope()
	switch c.EffectiveKind() {
	case model.ClusterChangeKindDeltaAppend:
		ev.ExpectedClusterSnapshot = c.ExpectedSnapshot
		ev.ClusterTopologyVersion = c.TopologyVersion
		ev.ProducedClusterDelta = c.ProducedDelta
		ev.ClusterDeltaAppendOptional = g.Source == model.SegmentChangeSourceMixCompaction
	case model.ClusterChangeKindMaintenance:
		ev.ExpectedClusterSnapshot = c.ExpectedSnapshot
		ev.PublishedClusterSnapshot = c.PublishedSnapshot
		ev.ConsumedClusterDeltaIDs = c.ConsumedDeltaIDs
	default:
		ev.ExpectedClusterSnapshot = c.ExpectedSnapshot
		ev.PublishedClusterSnapshot = c.PublishedSnapshot
		ev.ClusterClearDeltas = true
	}
}

func groupWritesMemberCommitTS(g *model.SegmentChangeGroup) bool {
	return GroupUsesPublishCommitTS(g.Source) && !g.PreserveMemberTimestamps
}

// publishGroup atomically publishes a READY group (design §5.4): one catalog
// txn commits the members visible, retires the superseded parents (Dropped),
// advances the group to COMMITTED, and — on dataview-enabled DataCoords —
// publishes a new DataView snapshot (compact_version +1) with the members in
// and the parents out.
//
// Lock order: segmentManifestLocks -> DataView collection lock -> segment
// writer locks -> groupMu. The groupMu.RLock validation in phase 2 is brief and
// released before the DataView lock is acquired, so no path holds groupMu
// while waiting on the DataView lock.
// Once the manifest locks are held, the DataView-lock holders (flush /
// Recompute) hold the collection lock only briefly and never request a manifest
// lock, so the publish wait is bounded (design §5.4.2).
//
// The write is idempotent for the READY-replay path after recovery: a replayed
// publish whose members are already visible and whose parents already retired
// converges (member flips and parent retirements are no-ops, and PublishChange
// returns the current snapshot without burning a version).
//
// The caller (groupInspector / reconciler) owns the state machine: on failure
// publishGroup leaves the group READY and returns an error so the inspector can
// re-evaluate and retry, or FAIL an unconvergeable group (member externally
// dropped), or ABORT on errSegmentChangeGroupCollectionDropped.
func (m *Meta) PublishGroup(ctx context.Context, g *model.SegmentChangeGroup, alloc allocator.Allocator, extraOperators ...UpdateOperator) (publishErr error) {
	if g == nil {
		return merr.WrapErrServiceInternalMsg("cannot publish a nil segment change group")
	}
	current := m.GetSegmentChangeGroup(ctx, g.CollectionID, g.GroupID)
	if g.HasCluster() || (current != nil && current.HasCluster()) {
		if !sameClusterAttempt(current, g) {
			return merr.WrapErrDataIntegrityMsg("cluster group %d no longer owns this attempt", g.GroupID)
		}
		if current.State == model.SegmentChangeStateCommitted {
			return nil
		}
		if current.State != model.SegmentChangeStateReady {
			return merr.WrapErrDataIntegrityMsg("cluster group %d is no longer ready", g.GroupID)
		}
		if m.DataViewManager == nil {
			return merr.WrapErrServiceNotReadyMsg("cluster publication requires a DataView")
		}
		if !m.ClusterScopeLive(current.Cluster.Scope()) {
			return ErrSegmentChangeGroupCollectionDropped
		}
		g = current
		check, err := m.prepareClusterPublication(ctx, g)
		if err != nil {
			return err
		}
		extraOperators = append(extraOperators, check)
		// Two READY retries can both reach preflight before the first commits.
		// Only the matching durable group can acknowledge the losing retry.
		defer func() {
			if publishErr != nil {
				winner := m.GetSegmentChangeGroup(ctx, g.CollectionID, g.GroupID)
				if winner != nil && winner.State == model.SegmentChangeStateCommitted && sameClusterAttempt(winner, g) {
					publishErr = nil
				}
			}
		}()
	}
	if g.State != model.SegmentChangeStateReady {
		return merr.WrapErrServiceInternalMsg(
			"segment change group %d cannot be published in state %s (requires READY)", g.GroupID, g.State)
	}
	if g.AwaitCommitFence && g.CommitTS == 0 {
		return merr.WrapErrServiceUnavailableMsg("segment change group %d is waiting for its WAL commit fence", g.GroupID)
	}
	if g.PreviousGroupID != 0 {
		previous := m.GetSegmentChangeGroup(ctx, g.CollectionID, g.PreviousGroupID)
		if previous == nil || previous.State != model.SegmentChangeStateCommitted {
			return merr.WrapErrServiceUnavailableMsg("segment change group %d is waiting for subgroup %d", g.GroupID, g.PreviousGroupID)
		}
	}
	if g.Source == model.SegmentChangeSourceMixCompaction || g.Source == model.SegmentChangeSourceSortCompaction || g.Source == model.SegmentChangeSourceClustering || g.Source == model.SegmentChangeSourceBumpSchema {
		if m.IsCollectionCompactionBlocked(g.CollectionID) {
			return merr.WrapErrServiceUnavailableMsg("segment change group %d is waiting for collection snapshot protection", g.GroupID)
		}
		for _, id := range g.SupersededSegmentIDs {
			if m.IsSegmentCompactionProtected(id) {
				return merr.WrapErrServiceUnavailableMsg("segment change group %d is waiting for parent %d snapshot protection", g.GroupID, id)
			}
		}
	}

	// Phase -1: allocate commit_ts before holding any lock, so the rootcoord TSO
	// RTT never sits on a lock. TSO only increases; a failure may retry with a
	// fresh value.
	commitTs := g.CommitTS
	var err error
	if !groupWritesMemberCommitTS(g) || commitTs == 0 {
		commitTs, err = alloc.AllocTimestamp(ctx)
		if err != nil {
			return err
		}
	}

	// Phase 0: acquire the members' manifest locks as one atomic operation, so
	// the ManifestPath versions read below cannot be advanced by a concurrent
	// L0 materialization (design R6 / §5.4.2). Superseded parents are only
	// marked Dropped and need no lock.
	segmentIDs := sortedUniqueIDs(g.NewSegmentIDs)
	locks := m.GetSegmentManifestLocks()
	if err := AcquireSegmentManifestLocks(ctx, locks, segmentIDs); err != nil {
		return err
	}
	defer locks.UnlockMany(segmentIDs)

	// R5: re-validate readiness at publish time (design §5.4.1 / §5.5). The
	// inspector may have marked the group READY up to a tick ago; in the window
	// a member's index state can regress (rebuild retry / index DDL) or a
	// schema bump can land, and publishing would expose an indexed-out or
	// schema-behind member while its superseded parents are retired — data
	// temporarily vanishing from queries. A failed re-check returns an error
	// and the caller regresses the group to STAGED for re-evaluation.
	coll := m.GetCollection(g.CollectionID)
	readiness := m.PrepareGroupReadiness(coll, g)
	if readiness == nil {
		return merr.WrapErrServiceInternalMsg("segment change group %d collection or schema is unavailable at publish", g.GroupID)
	}

	// Phase 2: read and validate the members under groupMu.RLock and build the
	// loadable projection. The read lock is released before the DataView lock is
	// acquired, keeping the acquisition order acyclic. Ownership is enforced via
	// the stagedSegmentToGroup reverse index (F4: the change_group_id field is
	// not yet on SegmentInfo).
	m.groupMu.RLock()
	loadable := make([]dataview.LoadableSegment, 0, len(g.NewSegmentIDs))
	retired := append([]int64(nil), g.SupersededSegmentIDs...)
	for _, id := range g.NewSegmentIDs {
		seg := m.Segments.GetSegment(id)
		if seg == nil {
			m.groupMu.RUnlock()
			return merr.WrapErrDataIntegrityMsg(
				"segment change group %d publish: member %d is missing from meta (externally dropped?)", g.GroupID, id)
		}
		if seg.GetState() == commonpb.SegmentState_Dropped && !isEmptySegmentChangeOutput(seg) {
			m.groupMu.RUnlock()
			return merr.WrapErrDataIntegrityMsg(
				"segment change group %d publish: member %d was externally dropped", g.GroupID, id)
		}
		if owner, ok := m.stagedSegmentToGroup[id]; !ok || owner != g.GroupID {
			m.groupMu.RUnlock()
			return merr.WrapErrDataIntegrityMsg(
				"segment change group %d publish: member %d is not staged by this group", g.GroupID, id)
		}
		if isEmptySegmentChangeOutput(seg) {
			retired = append(retired, id)
			continue // No logical output; retired in the same publish write.
		}
		if len(seg.GetBinlogs()) == 0 && seg.GetManifestPath() == "" {
			m.groupMu.RUnlock()
			return merr.WrapErrDataIntegrityMsg(
				"segment change group %d publish: member %d has no data footprint", g.GroupID, id)
		}
		if !readiness.SchemaReady(seg) {
			m.groupMu.RUnlock()
			return merr.WrapErrServiceUnavailableMsg("segment change group %d publish: member %d schema version behind collection", g.GroupID, id)
		}
		if !readiness.IndexReady(seg) {
			m.groupMu.RUnlock()
			return merr.WrapErrServiceUnavailableMsg("segment change group %d publish: member %d index state regressed after READY", g.GroupID, id)
		}
		if !readiness.Ready(seg) {
			m.groupMu.RUnlock()
			return merr.WrapErrServiceUnavailableMsg("segment change group %d publish: member %d readiness regressed after READY", g.GroupID, id)
		}
		l, err := loadableSegmentOf(seg)
		if err != nil {
			m.groupMu.RUnlock()
			return err
		}
		loadable = append(loadable, l)
	}
	m.groupMu.RUnlock()

	// Phase 3a: build the post-publish DataView snapshot (acquires the DataView
	// collection lock; a nil view with no-op callbacks means the collection's
	// DataViews were dropped in the window).
	var (
		view       *viewpb.DataViewOfCollection
		commitView func()
		abortView  func()
	)
	if m.DataViewManager != nil {
		ev := dataview.ChangeGroupDataViewEvent{
			CollectionID:         g.CollectionID,
			NewSegments:          loadable,
			SupersededSegmentIDs: retired,
		}
		if g.HasCluster() {
			populateClusterDataViewEvent(&ev, g)
		}
		view, commitView, abortView, err = m.DataViewManager.PublishChange(ctx, ev)
		if err != nil {
			// Monotonicity conflict: the manifest version was pushed higher by a
			// concurrent L0 and re-read lower. Back to the caller; the inspector
			// re-reads and retries.
			return err
		}
		if view == nil {
			// No consumer to publish into; the caller marks the group ABORTED
			// and reclaims the members.
			return ErrSegmentChangeGroupCollectionDropped
		}
	}

	// Phase 4: the composite write (SegmentMeta operators + DataView snapshot,
	// then the terminal group in a second Update). It owns ordering (members
	// before superseded, the terminal group last) and the C3 checks (every
	// member flipped visible, every superseded retired).
	if err := m.commitSegmentChangeGroup(ctx, g, commitTs, view, extraOperators...); err != nil {
		if abortView != nil {
			abortView()
		}
		return err
	}
	if commitView != nil {
		commitView()
	}
	mlog.Info(ctx, "segment change group published",
		mlog.Int64("groupID", g.GroupID),
		mlog.FieldCollectionID(g.CollectionID),
		mlog.String("source", g.Source.String()),
		mlog.Int64s("members", g.NewSegmentIDs),
		mlog.Uint64("commitTS", commitTs))
	return nil
}

// commitSegmentChangeGroup also finishes interrupted publishes behind the
// startup barrier, before DataView reconstruction. An already-started publish
// must finish even when readiness has regressed: its parents may be retired.
func (m *Meta) commitSegmentChangeGroup(ctx context.Context, g *model.SegmentChangeGroup, commitTs uint64, view *viewpb.DataViewOfCollection, extraOperators ...UpdateOperator) error {
	return m.commitSegmentChangeGroupInternal(ctx, g, commitTs, view, false, extraOperators...)
}

func (m *Meta) commitSegmentChangeGroupInternal(ctx context.Context, g *model.SegmentChangeGroup, commitTs uint64, view *viewpb.DataViewOfCollection, recovery bool, extraOperators ...UpdateOperator) error {
	operators := make([]UpdateOperator, 0, len(g.NewSegmentIDs)*2+len(g.SupersededSegmentIDs)+len(extraOperators))
	for _, id := range g.NewSegmentIDs {
		if isEmptySegmentChangeOutput(m.GetSegment(ctx, id)) {
			operators = append(operators, UpdateStatusOperator(id, commonpb.SegmentState_Dropped))
			continue
		}
		operators = append(operators, SetSegmentIsInvisible(id, false))
		operators = append(operators, UpdateIsImporting(id, false))
		if g.PartitionStats != nil {
			operators = append(operators, UpdateSegmentPartitionStatsVersionOperator(id, g.PartitionStats.GetVersion()))
		}
		if groupWritesMemberCommitTS(g) {
			operators = append(operators, UpdateCommitTimestamp(id, commitTs))
		}
	}
	for _, id := range g.SupersededSegmentIDs {
		operators = append(operators, UpdateStatusOperator(id, commonpb.SegmentState_Dropped))
		if g.Source == model.SegmentChangeSourceMixCompaction || g.Source == model.SegmentChangeSourceSortCompaction || g.Source == model.SegmentChangeSourceClustering || g.Source == model.SegmentChangeSourceBumpSchema {
			operators = append(operators, UpdateCompactedOperator(id))
		}
	}
	operators = append(operators, extraOperators...)
	if g.HasCluster() {
		operators = append(operators, func(pack *UpdateSegmentPack) bool {
			// Peek holds writer locks for the untouched L2 group members through
			// the catalog write. The collection lock already pins view membership.
			part := dataview.ClusterPartition(view, g.Cluster.Scope())
			for _, id := range part.GetSegmentIds() {
				if seg := m.Segments.GetSegment(id); seg != nil && seg.GetLevel() == datapb.SegmentLevel_L2 {
					pack.Peek(id)
				}
			}
			pack.clusterState = g.Cluster.Clone()
			return true
		})
	}

	committed := g.Clone()
	if committed.PartitionStats != nil {
		committed.PartitionStats.SegmentIDs = nil
		for _, id := range g.NewSegmentIDs {
			if !isEmptySegmentChangeOutput(m.GetSegment(ctx, id)) {
				committed.PartitionStats.SegmentIDs = append(committed.PartitionStats.SegmentIDs, id)
			}
		}
	}
	committed.State = model.SegmentChangeStateCommitted
	committed.CommitTS = commitTs
	committed.CommitTime = time.Now().Unix()
	groupActions := []metastore.UpdateAction{metastore.SaveSegmentChangeGroup(committed)}

	return m.updateSegmentChanges(ctx, view, groupActions, recovery, operators...)
}

// loadableSegmentOf converts a segment into the DataView loadable projection,
// parsing the latest Manifest version from its ManifestPath (0 for non-V3
// segments). The caller supplies an immutable SegmentMeta snapshot. Group
// publication additionally holds the member manifest lock through its commit.
func loadableSegmentOf(seg *SegmentInfo) (dataview.LoadableSegment, error) {
	manifestVersion := int64(0)
	if seg.GetManifestPath() != "" {
		_, mv, err := packed.UnmarshalManifestPath(seg.GetManifestPath())
		if err != nil {
			return dataview.LoadableSegment{}, merr.WrapErrStorage(err, "failed to parse Manifest path for Segment %d", seg.GetID())
		}
		manifestVersion = mv
	}
	var binding *viewpb.ClusterSegmentBinding
	if seg.GetLevel() == datapb.SegmentLevel_L2 && seg.GetNumOfRows() > 0 && seg.GetClusterGroupId() > 0 && seg.GetClusterFieldId() > 0 {
		binding = proto.CloneOf(&viewpb.ClusterSegmentBinding{
			NumRows: seg.GetNumOfRows(), ClusterFieldId: seg.GetClusterFieldId(), ClusterGroupId: seg.GetClusterGroupId(),
		})
	}
	return dataview.LoadableSegment{
		ClusterBinding:              binding,
		PartitionStatsVersion:       seg.GetPartitionStatsVersion(),
		SchemaVersion:               seg.GetSchemaVersion(),
		TransformStartAfterTimetick: SegmentTransformStart(seg),
		SegmentID:                   seg.GetID(),
		VChannel:                    seg.GetInsertChannel(),
		PartitionID:                 seg.GetPartitionID(),
		ManifestVersion:             manifestVersion,
		RowNum:                      seg.GetNumOfRows(),
		Size:                        seg.GetStats().GetInsertBinlogSize(),
	}, nil
}

// sortedUniqueIDs returns ids sorted ascending and deduplicated, the shape
// acquireSegmentManifestLocks requires.
func sortedUniqueIDs(ids []int64) []int64 {
	if len(ids) <= 1 {
		return ids
	}
	set := make(map[int64]struct{}, len(ids))
	unique := make([]int64, 0, len(ids))
	for _, id := range ids {
		if _, ok := set[id]; ok {
			continue
		}
		set[id] = struct{}{}
		unique = append(unique, id)
	}
	sort.Slice(unique, func(i, j int) bool { return unique[i] < unique[j] })
	return unique
}
