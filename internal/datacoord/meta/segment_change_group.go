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

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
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
func (m *Meta) PublishGroup(ctx context.Context, g *model.SegmentChangeGroup, alloc allocator.Allocator, extraOperators ...UpdateOperator) error {
	if g == nil {
		return merr.WrapErrServiceInternalMsg("cannot publish a nil segment change group")
	}
	if (g.HasCluster() || g.IsClusterSnapshotPublish()) && m.DataViewManager == nil {
		return merr.WrapErrServiceNotReadyMsg("cluster publication requires a DataView")
	}
	if g.State != model.SegmentChangeStateReady {
		return merr.WrapErrServiceInternalMsg(
			"segment change group %d cannot be published in state %s (requires READY)", g.GroupID, g.State)
	}
	if g.IsClusterSnapshotPublish() {
		return m.publishClusterSnapshotGroup(ctx, g, alloc)
	}
	// Resolve SpecialGroupID pre-lock so validateClusterCommitLocked never performs object-storage I/O under locks.
	if g.HasCluster() && g.Cluster.SpecialGroupID <= 0 && g.Cluster.ExpectedSnapshot != nil &&
		m.ChunkManager != nil && g.Cluster.ExpectedSnapshot.GetPath() != "" {
		snap, sErr := m.LoadClusterStatsSnapshot(ctx, g.Cluster.ExpectedSnapshot.GetPath(), g.Cluster.ExpectedSnapshot)
		if sErr != nil {
			return sErr
		}
		if sgid := ResolveSnapshotSpecialGroupID(snap.Metadata()); sgid > 0 {
			g = g.Clone()
			g.Cluster.SpecialGroupID = sgid
		}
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
	if g.Source == model.SegmentChangeSourceMixCompaction || g.Source == model.SegmentChangeSourceSortCompaction || g.Source == model.SegmentChangeSourceClustering || g.Source == model.SegmentChangeSourceClusterShuffle || g.Source == model.SegmentChangeSourceBumpSchema {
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

	// R5: re-validate readiness at publish time (design §5.4.1 / §5.5). Capture
	// the collection schema and index completion AFTER acquiring the manifest
	// locks so neither can go stale while PublishGroup waits for them, and
	// BEFORE taking groupMu or any segment writer lock so PublishGroup never
	// calls into IndexMeta while holding lower-tier locks (global lock order is
	// segment manifest locks -> IndexMeta.RWMutex -> segment writer locks ->
	// groupMu; see CommitSegmentManifest and segment_locks.go).
	coll := m.GetCollection(g.CollectionID)
	readiness := m.PrepareReadiness(coll)
	if readiness == nil {
		return merr.WrapErrServiceInternalMsg("segment change group %d collection or schema is unavailable at publish", g.GroupID)
	}
	readiness.SnapshotIndexedSegments(segmentIDs)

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
		if groupWritesMemberCommitTS(g) {
			// Project the cursor installed by UpdateCommitTimestamp in this same
			// publication transaction. The private metadata has no commit cursor
			// yet; exposing it would leave import/copy publication waiting forever.
			l.TransformStartAfterTimetick = commitTs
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
		view, commitView, abortView, err = m.DataViewManager.PublishChange(ctx, dataview.ChangeGroupDataViewEvent{
			CollectionID:         g.CollectionID,
			NewSegments:          loadable,
			PreserveHandoffBase:  g.Source.PreservesLogicalData(),
			SupersededSegmentIDs: retired,
		})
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

	// Phase 4: the composite write (SegmentMeta operators, then the DataView
	// snapshot, then the terminal group, each in its own Update). It owns ordering (members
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
		if g.Source == model.SegmentChangeSourceMixCompaction || g.Source == model.SegmentChangeSourceSortCompaction || g.Source == model.SegmentChangeSourceClustering || g.Source == model.SegmentChangeSourceClusterShuffle || g.Source == model.SegmentChangeSourceBumpSchema {
			operators = append(operators, UpdateCompactedOperator(id))
		}
	}
	operators = append(operators, extraOperators...)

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

func (m *Meta) tryActiveVectorFieldMetricForPublish(coll *CollectionInfo, fieldID int64) (metric string, check bool, hasIndex bool, acquired bool) {
	if coll == nil || coll.Schema == nil {
		return "", false, false, true
	}
	field := typeutil.GetFieldByID(coll.Schema, fieldID)
	if field == nil || !clusterutil.IsVectorClusterDataType(field.GetDataType()) {
		return "", false, false, true
	}
	if tryGetter, ok := m.IndexCatalog.(interface {
		TryGetActiveFieldMetricType(collID, fieldID UniqueID) (string, bool, bool)
	}); ok {
		norm, has, acq := tryGetter.TryGetActiveFieldMetricType(coll.ID, fieldID)
		return norm, true, has, acq
	}
	return "", false, true, true
}

func (m *Meta) publishClusterSnapshotGroup(ctx context.Context, g *model.SegmentChangeGroup, alloc allocator.Allocator) error {
	scope := g.Cluster.Scope()
	if !m.ClusterScopeLive(scope) {
		return ErrSegmentChangeGroupCollectionDropped
	}
	if m.IsCollectionCompactionBlocked(g.CollectionID) {
		return merr.WrapErrServiceUnavailableMsg("cluster snapshot group %d is waiting for collection snapshot protection", g.GroupID)
	}

	if g.Source == model.SegmentChangeSourceClusterStatsInit {
		unlockTrunc := m.RLockCollectionTruncate(g.CollectionID)
		defer unlockTrunc()
	}

	// Pre-read immutable S3 snapshot metric_type (if vector Init) BEFORE taking DataView state.mu
	// so state.mu hold time remains purely in-memory.
	var expectedVecMetric string
	checkVecMetric := false
	if g.Source == model.SegmentChangeSourceClusterStatsInit {
		coll := m.GetCollection(g.CollectionID)
		if coll == nil || coll.Schema == nil {
			return ErrSegmentChangeGroupCollectionDropped
		}
		if field := typeutil.GetFieldByID(coll.Schema, scope.GetFieldId()); field != nil && clusterutil.IsVectorClusterDataType(field.GetDataType()) {
			pub := g.Cluster.PublishedSnapshot
			if m.ChunkManager != nil && pub.GetPath() != "" {
				snap, sErr := m.LoadClusterStatsSnapshot(ctx, pub.GetPath(), pub)
				if sErr != nil {
					return sErr
				}
				norm, nErr := clusterutil.NormalizeMetricType(snap.Metadata().GetVector().GetMetricType())
				if nErr != nil || norm == "" {
					return merr.WrapErrDataIntegrityMsg("ClusterStatsInit snapshot %s has invalid vector metric_type", pub.GetPath())
				}
				expectedVecMetric = norm
				checkVecMetric = true
			}
		}
	}

	commitTs := g.CommitTS
	if commitTs == 0 {
		if alloc != nil {
			var err error
			commitTs, err = alloc.AllocTimestamp(ctx)
			if err != nil {
				return err
			}
		} else {
			commitTs = tsoutil.ComposeTSByTime(time.Now())
		}
	}

	cutoverStart := time.Now()
	view, commitView, abortView, prepErr := m.DataViewManager.PrepareClusterStatsSnapshot(
		ctx,
		g.Cluster.ExpectedSnapshot,
		g.Cluster.PublishedSnapshot,
	)
	if prepErr != nil {
		if errors.Is(prepErr, merr.ErrCollectionNotFound) {
			return ErrSegmentChangeGroupCollectionDropped
		}
		return prepErr
	}
	if view == nil {
		return ErrSegmentChangeGroupCollectionDropped
	}

	if !m.ClusterScopeLive(scope) {
		abortView()
		return ErrSegmentChangeGroupCollectionDropped
	}
	if g.Source == model.SegmentChangeSourceClusterStatsInit {
		coll := m.GetCollection(g.CollectionID)
		if coll == nil {
			abortView()
			return ErrSegmentChangeGroupCollectionDropped
		}
		_, hasTruncProp := common.GetStringValue(coll.Properties, common.CollectionOnTruncatingKey)
		if hasTruncProp || broadcast.HasPendingBroadcast(coll.ID, message.MessageTypeTruncateCollection) ||
			!m.ClusterInitInputsNotTruncated(ctx, g.CollectionID, g.PartitionID, g.Cluster.InitSegmentIDs) {
			abortView()
			return merr.WrapErrDataIntegrityMsg("ClusterStatsInit group %d inputs were truncated before publish", g.GroupID)
		}
		if checkVecMetric {
			activeMetric, checkActive, hasIdx, acquired := m.tryActiveVectorFieldMetricForPublish(coll, scope.GetFieldId())
			if !acquired {
				abortView()
				return merr.WrapErrServiceUnavailableMsg("index metadata lock busy during ClusterStatsInit group %d publish", g.GroupID)
			}
			if checkActive && (!hasIdx || activeMetric == "" || activeMetric != expectedVecMetric) {
				abortView()
				return merr.WrapErrDataIntegrityMsg(
					"ClusterStatsInit group %d active vector metric %q (hasIndex=%v) mismatches snapshot metric %q",
					g.GroupID, activeMetric, hasIdx, expectedVecMetric)
			}
		}
	}

	committed := g.Clone()
	committed.State = model.SegmentChangeStateCommitted
	committed.CommitTS = commitTs
	committed.CommitTime = time.Now().Unix()
	groupActions := []metastore.UpdateAction{metastore.SaveSegmentChangeGroup(committed)}

	var reclaimIDs []int64
	if err := m.updateClusterSnapshotChanges(ctx, view, groupActions, &reclaimIDs); err != nil {
		abortView()
		return err
	}
	commitView()
	if g.Source == model.SegmentChangeSourceClusterStatsRefresh {
		metrics.ClusterRefreshCutoverLockDurationUs.WithLabelValues().Observe(float64(time.Since(cutoverStart).Microseconds()))
	}
	if len(reclaimIDs) > 0 {
		m.DeleteConsumedClusterDeltaFiles(ctx, scope, reclaimIDs)
	}
	mlog.Info(ctx, "cluster snapshot segment change group published",
		mlog.Int64("groupID", g.GroupID),
		mlog.FieldCollectionID(g.CollectionID),
		mlog.String("source", g.Source.String()),
		mlog.Int64("version", g.Cluster.PublishedSnapshot.GetVersion()),
		mlog.Uint64("commitTS", commitTs))
	return nil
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
	return dataview.LoadableSegment{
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
