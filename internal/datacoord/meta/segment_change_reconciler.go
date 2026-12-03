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
	"slices"
	"sort"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

// Retry transient recovery failures, but fail fast on a durable integrity
// violation instead of retrying it or projecting potentially partial data.
func RetrySegmentChangeRecovery(ctx context.Context, reconcile func() error) error {
	return retry.Do(ctx, reconcile, retry.Attempts(100), retry.RetryErr(func(err error) bool {
		return !errors.Is(err, merr.ErrDataIntegrity)
	}))
}

// reconcileSegmentChangeGroups runs with no RPCs, task workers, GC, or DataView
// manager active. It must finish before RecoverManager projects SegmentMeta:
// an interrupted publish can leave visible members, retired parents and the
// DataView without the terminal group record, which lands in a later Update.
// Projecting that intermediate state would make a partial batch a new
// committed snapshot.
func (m *Meta) ReconcileSegmentChangeGroups(ctx context.Context, alloc allocator.Allocator, live dataview.CollectionRecoveryValidator, options ...dataview.Option) error {
	if m.DataViewManager != nil {
		return merr.WrapErrServiceInternalMsg("segment change recovery must precede DataView recovery")
	}
	groups := m.GetSegmentChangeGroupsByCollection(ctx, 0)
	if slices.ContainsFunc(groups, func(g *model.SegmentChangeGroup) bool { return !g.ClusterDropped() }) && live == nil {
		return merr.WrapErrServiceInternalMsg("segment change recovery requires a collection recovery validator")
	}
	sort.Slice(groups, func(i, j int) bool { return groups[i].GroupID < groups[j].GroupID })
	// One drop removes every group of a collection: skip its other groups.
	dropped := make(map[int64]bool)
	for _, g := range groups {
		if g.ClusterDropped() || dropped[g.CollectionID] {
			continue
		}
		keep, err := live(ctx, g.CollectionID)
		if err != nil {
			return err
		}
		if !keep {
			dropped[g.CollectionID] = true
			if err := m.DropSegmentChangeGroupsOfCollection(ctx, g.CollectionID); err != nil {
				return err
			}
			continue
		}
		switch g.State {
		case model.SegmentChangeStateCommitted:
			continue
		case model.SegmentChangeStateFailed, model.SegmentChangeStateAborted:
			if err := m.ReclaimSegmentChangeGroup(ctx, g); err != nil {
				return err
			}
		default:
			if err := m.reconcileAliveSegmentChangeGroup(ctx, g, alloc, options...); err != nil {
				return err
			}
		}
	}
	return nil
}

// RecoverManager logs projection/persistence failures and can return a manager
// with the old snapshot. Collections with group records require a synchronous
// successful rebuild before RPCs or task workers may observe recovered meta.
func (m *Meta) ReconcileSegmentChangeDataViews(ctx context.Context, manager dataview.Manager) error {
	collections := make(map[int64]struct{})
	for _, g := range m.GetSegmentChangeGroupsByCollection(ctx, 0) {
		if !g.ClusterDropped() {
			collections[g.CollectionID] = struct{}{}
		}
	}
	for collectionID := range collections {
		ref, err := manager.Latest(ctx, collectionID)
		if err != nil {
			return err
		}
		if ref == nil {
			// Retry RecoverManager's declared-channel bootstrap rather than
			// creating a projection-only snapshot that omits empty channels.
			return merr.WrapErrServiceUnavailableMsg("segment change recovery requires an initialized DataView for collection %d", collectionID)
		}
		ref.Deref()
		version, err := manager.RecomputeNow(ctx, collectionID, m.LoadableProjection)
		if err != nil {
			return merr.Wrap(err, "rebuild DataView after segment change recovery")
		}
		if version == nil {
			return merr.WrapErrServiceUnavailableMsg("DataView disappeared during segment change recovery for collection %d", collectionID)
		}
	}
	return nil
}

func (m *Meta) reconcileAliveSegmentChangeGroup(ctx context.Context, g *model.SegmentChangeGroup, alloc allocator.Allocator, options ...dataview.Option) error {
	if g.HasCluster() && g.Cluster.AwaitingOutputs {
		if !m.ClusterScopeLive(g.Cluster.CandidateSnapshot.GetScope()) {
			return m.AbortProducerChange(ctx, g, "cluster scope dropped during upload")
		}
		return nil
	}
	visible, incomplete, allEmpty := false, false, true
	commitTS := g.CommitTS
	var registrationOps []UpdateOperator
	for _, id := range g.NewSegmentIDs {
		seg := m.GetSegment(ctx, id)
		if seg == nil {
			incomplete = true
			allEmpty = false
			continue
		}
		if seg.GetCollectionID() != g.CollectionID || seg.GetLevel() == datapb.SegmentLevel_L0 {
			return merr.WrapErrDataIntegrityMsg("segment change group %d has invalid member %d during recovery", g.GroupID, id)
		}
		// A chunked registration persists the STAGED group first. Import and
		// copy members not yet updated remain private through IsImporting.
		// Complete those flips before exposing any recovered metadata.
		if seg.GetIsImporting() && g.State == model.SegmentChangeStateStaged &&
			(g.Source == model.SegmentChangeSourceImportJob || g.Source == model.SegmentChangeSourceCDCReplicated || g.Source == model.SegmentChangeSourceCopySegment) {
			registrationOps = append(registrationOps, SetSegmentIsInvisible(id, true), UpdateIsImporting(id, false))
			if !isEmptySegmentChangeOutput(seg) {
				allEmpty = false
			}
			if seg.GetState() == commonpb.SegmentState_Dropped && !isEmptySegmentChangeOutput(seg) {
				incomplete = true
			}
			continue
		}
		if isEmptySegmentChangeOutput(seg) {
			continue
		}
		allEmpty = false
		if seg.GetState() == commonpb.SegmentState_Dropped {
			incomplete = true
			continue
		}
		if seg.GetIsInvisible() {
			continue
		}
		visible = true
		if !IsFlushState(seg.GetState()) || seg.GetIsImporting() || (len(seg.GetBinlogs()) == 0 && seg.GetManifestPath() == "") {
			return merr.WrapErrDataIntegrityMsg("segment change group %d has invalid visible member %d during recovery", g.GroupID, id)
		}
		if groupWritesMemberCommitTS(g) {
			// Never allocate a new temporal boundary for already-published rows.
			// Every visible chunk must agree on the original publish timestamp.
			if seg.GetCommitTimestamp() == 0 || (commitTS != 0 && commitTS != seg.GetCommitTimestamp()) {
				return merr.WrapErrDataIntegrityMsg("segment change group %d has inconsistent publish timestamps during recovery", g.GroupID)
			}
			commitTS = seg.GetCommitTimestamp()
		}
	}
	if len(registrationOps) > 0 {
		if visible {
			return merr.WrapErrDataIntegrityMsg("segment change group %d has both visible and incompletely registered members", g.GroupID)
		}
		if err := m.UpdateSegmentsInfo(ctx, registrationOps...); err != nil {
			return err
		}
	}
	if visible && g.AwaitCommitFence && g.CommitTS == 0 {
		return merr.WrapErrDataIntegrityMsg("import group %d became visible before its WAL commit fence", g.GroupID)
	}
	started := visible
	if g.HasCluster() {
		for _, id := range g.SupersededSegmentIDs {
			p := m.GetSegment(ctx, id)
			if p != nil && p.GetState() == commonpb.SegmentState_Dropped && p.GetCompacted() {
				started = true
			}
		}
		if !m.ClusterScopeLive(g.Cluster.PublishedSnapshot.GetScope()) {
			if started {
				return m.abortInterruptedClusterChange(ctx, g)
			}
			return m.AbortProducerChange(ctx, g, "cluster scope dropped")
		}
		if !started && !incomplete {
			// An empty READY group with no retired parent can still be aborted.
			// Let the ordinary inspector validate it against the current scope.
			return nil
		}
	}
	emptyPublishAllowed := !g.AwaitCommitFence || g.CommitTS != 0
	if g.PreviousGroupID != 0 {
		previous := m.GetSegmentChangeGroup(ctx, g.CollectionID, g.PreviousGroupID)
		emptyPublishAllowed = emptyPublishAllowed && previous != nil && previous.State == model.SegmentChangeStateCommitted
	}
	if started || (allEmpty && g.State == model.SegmentChangeStateReady && emptyPublishAllowed) {
		if incomplete || g.State != model.SegmentChangeStateReady {
			return merr.WrapErrDataIntegrityMsg("segment change group %d has visible members without a recoverable READY publish", g.GroupID)
		}
		for _, id := range g.NewSegmentIDs {
			seg := m.GetSegment(ctx, id)
			if isEmptySegmentChangeOutput(seg) {
				continue
			}
			if !IsFlushState(seg.GetState()) || seg.GetIsImporting() || (len(seg.GetBinlogs()) == 0 && seg.GetManifestPath() == "") {
				return merr.WrapErrDataIntegrityMsg("segment change group %d has incomplete member %d in interrupted publish", g.GroupID, id)
			}
			if _, err := loadableSegmentOf(seg); err != nil {
				return err
			}
		}
		if commitTS == 0 && !allEmpty {
			if alloc == nil {
				return merr.WrapErrServiceInternalMsg("segment change group %d recovery requires a timestamp allocator", g.GroupID)
			}
			var err error
			commitTS, err = alloc.AllocTimestamp(ctx)
			if err != nil {
				return err
			}
		}
		// An empty READY compaction can have no evidence that publication has
		// started. Preserve snapshot protection in that case; the inspector
		// will retry once workers start. A retired parent proves the write began
		// and must instead be completed before projecting recovered metadata.
		if allEmpty && !visible && m.IsCollectionCompactionBlocked(g.CollectionID) &&
			(g.Source == model.SegmentChangeSourceMixCompaction || g.Source == model.SegmentChangeSourceSortCompaction ||
				g.Source == model.SegmentChangeSourceClustering || g.Source == model.SegmentChangeSourceBumpSchema) {
			started := false
			for _, id := range g.SupersededSegmentIDs {
				if parent := m.GetSegment(ctx, id); parent == nil || parent.GetState() == commonpb.SegmentState_Dropped {
					started = true
					break
				}
			}
			if !started {
				return nil
			}
		}
		// No readiness re-evaluation here: this is completion of a persisted
		// READY intent, not a new publication. Incomplete/corrupt batches fail
		// startup above; they must never be reclaimed as though unpublished.
		var view *viewpb.DataViewOfCollection
		var checks []UpdateOperator
		if g.HasCluster() {
			check, err := m.prepareClusterPublication(ctx, g)
			if err != nil {
				return err
			}
			checks = append(checks, check)
			views, err := m.clusterRecoveryViews(ctx, g.CollectionID)
			if err != nil {
				return err
			}
			event := dataview.ChangeGroupDataViewEvent{
				CollectionID:             g.CollectionID,
				ClusterPlanID:            g.SourceJobID,
				ExpectedClusterSnapshot:  g.Cluster.ExpectedSnapshot,
				PublishedClusterSnapshot: g.Cluster.PublishedSnapshot,
				ClusterSourceIDs:         g.SupersededSegmentIDs,
				SupersededSegmentIDs:     append([]int64(nil), g.SupersededSegmentIDs...),
			}
			for _, id := range g.NewSegmentIDs {
				seg := m.GetSegment(ctx, id)
				if isEmptySegmentChangeOutput(seg) {
					event.SupersededSegmentIDs = append(event.SupersededSegmentIDs, id)
					continue
				}
				loadable, err := loadableSegmentOf(seg)
				if err != nil {
					return err
				}
				event.NewSegments = append(event.NewSegments, loadable)
			}
			view, err = dataview.RecoverClusterChange(ctx, views, event, options...)
			if err != nil {
				return err
			}
		}
		return m.commitSegmentChangeGroupInternal(ctx, g, commitTS, view, true, checks...)
	}
	if incomplete {
		if groupHasCommittedImportFence(g) {
			return merr.WrapErrDataIntegrityMsg("WAL-committed import group %d has missing outputs during recovery", g.GroupID)
		}
		failed := g.Clone()
		failed.State = model.SegmentChangeStateFailed
		failed.FailReason = "member missing or dropped during recovery"
		if err := m.UpdateSegmentChangeGroup(ctx, failed); err != nil {
			return err
		}
		return m.ReclaimSegmentChangeGroup(ctx, failed)
	}
	// Fully unpublished STAGED/READY groups are resumed by the inspector after
	// all async workers start. Waiting for readiness during startup could wait
	// on index/stats tasks that cannot run until startup completes.
	return nil
}

// reclaimSegmentChangeGroup validates the entire batch before dropping any
// member. A terminal record alone is never permission to delete visible rows.
// The operation is retried by the inspector and by startup recovery; already
// Dropped or GC'd members are harmless no-ops. Parents are never touched.
func (m *Meta) ReclaimSegmentChangeGroup(ctx context.Context, g *model.SegmentChangeGroup) error {
	// Terminal membership cannot change. Acquire its writer locks before
	// revalidating the terminal state and ownership under groupMu.
	current := m.GetSegmentChangeGroup(ctx, g.CollectionID, g.GroupID)
	if current == nil || (current.State != model.SegmentChangeStateFailed && current.State != model.SegmentChangeStateAborted) {
		return merr.WrapErrDataIntegrityMsg("segment change group %d is not reclaimable", g.GroupID)
	}
	defer m.LockSegments(current.UnpublishedSegmentIDs()...)()
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	return m.updateSegmentsInfoAndChangeGroupsLocked(ctx, nil, nil, func(pack *UpdateSegmentPack) bool {
		current := m.segmentChangeGroups[g.GroupID]
		if current == nil || (current.State != model.SegmentChangeStateFailed && current.State != model.SegmentChangeStateAborted) {
			return pack.Fail(merr.WrapErrDataIntegrityMsg("segment change group %d is not reclaimable", g.GroupID))
		}
		if groupHasCommittedImportFence(current) {
			return pack.Fail(merr.WrapErrDataIntegrityMsg("refusing to reclaim WAL-committed import group %d", current.GroupID))
		}
		for _, id := range current.UnpublishedSegmentIDs() {
			seg := m.Segments.GetSegment(id)
			if seg == nil || seg.GetState() == commonpb.SegmentState_Dropped {
				continue
			}
			if !seg.GetIsInvisible() || seg.GetCollectionID() != current.CollectionID {
				return pack.Fail(merr.WrapErrDataIntegrityMsg("refusing to reclaim visible or foreign member %d of segment change group %d", id, g.GroupID))
			}
			if owner := m.stagedSegmentToGroup[id]; owner != 0 {
				return pack.Fail(merr.WrapErrDataIntegrityMsg("member %d of terminal segment change group %d is owned by group %d", id, g.GroupID, owner))
			}
		}
		for _, id := range current.UnpublishedSegmentIDs() {
			if seg := m.Segments.GetSegment(id); seg != nil && seg.GetState() != commonpb.SegmentState_Dropped {
				UpdateStatusOperator(id, commonpb.SegmentState_Dropped)(pack)
			}
		}
		return true
	})
}

// validateSegmentChangeVisibility checks the resulting records, not just
// SetSegmentIsInvisible calls: custom operators and manifest writes must obey
// the same ownership boundary. Only the owning COMMITTED composite may expose
// an ALIVE member. The caller holds the segment writer locks.
func (m *Meta) validateSegmentChangeVisibility(segments map[int64]*SegmentInfo) error {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	return m.validateSegmentChangeVisibilityLocked(segments, nil)
}

func (m *Meta) validateSegmentChangeVisibilityLocked(segments map[int64]*SegmentInfo, actions []metastore.UpdateAction) error {
	for id, segment := range segments {
		owner := m.stagedSegmentToGroup[id]
		if owner == 0 && !segment.GetIsInvisible() {
			// Terminal groups release their ALIVE claims before cleanup. Only
			// scan them on a visibility transition, not on normal stats/index
			// writes to unrelated already-visible segments.
			if current := m.Segments.GetSegment(id); current == nil || current.GetIsInvisible() {
				for _, g := range m.segmentChangeGroups {
					if (g.State == model.SegmentChangeStateFailed || g.State == model.SegmentChangeStateAborted) && containsInt64(g.UnpublishedSegmentIDs(), id) {
						return merr.WrapErrDataIntegrityMsg("member %d belongs to unpublished terminal segment change group %d", id, g.GroupID)
					}
				}
			}
		}
		if owner == 0 || segment.GetIsInvisible() || segment.GetState() == commonpb.SegmentState_Dropped {
			continue
		}
		allowed := false
		for _, action := range actions {
			entry, ok := action.Entry.(*model.SegmentChangeGroup)
			if ok && action.Type == metastore.ActionUpdate && entry != nil &&
				entry.GroupID == owner && entry.State == model.SegmentChangeStateCommitted {
				allowed = true
				break
			}
		}
		if !allowed {
			return merr.WrapErrDataIntegrityMsg("member %d may only become visible through segment change group %d publication", id, owner)
		}
	}
	return nil
}

// Keep the recovery anchor and read-side exclusion until failed outputs have
// actually been retired. A metadata-only delete must not orphan invisible rows.
func (m *Meta) validateSegmentChangeGroupDeletionLocked(g *model.SegmentChangeGroup, updates map[int64]*SegmentInfo) error {
	if g == nil {
		return nil
	}
	if g.HasCluster() {
		return merr.WrapErrDataIntegrityMsg("cluster group %d retains its object-prefix ownership fence", g.GroupID)
	}
	return m.validateSegmentChangeMembersRetiredLocked(g, updates)
}

func (m *Meta) validateSegmentChangeMembersRetiredLocked(g *model.SegmentChangeGroup, updates map[int64]*SegmentInfo) error {
	if successors := m.segmentChangeSuccessors[g.GroupID]; successors != 0 {
		return merr.WrapErrDataIntegrityMsg("segment change group %d cannot be deleted while %d successor groups still reference it", g.GroupID, successors)
	}
	if g.State == model.SegmentChangeStateCommitted {
		return nil
	}
	for _, id := range g.UnpublishedSegmentIDs() {
		seg := updates[id]
		if seg == nil {
			seg = m.Segments.GetSegment(id)
		}
		if seg != nil && seg.GetState() != commonpb.SegmentState_Dropped {
			return merr.WrapErrDataIntegrityMsg("segment change group %d cannot be deleted before member %d is reclaimed", g.GroupID, id)
		}
	}
	return nil
}

func (m *Meta) clusterRecoveryViews(ctx context.Context, collectionID int64) ([]*viewpb.DataViewOfCollection, error) {
	catalog, ok := m.Catalog.(interface {
		ListClusterRecoveryDataViews(context.Context, int64) ([]*viewpb.DataViewOfCollection, error)
	})
	if !ok {
		return nil, merr.WrapErrServiceInternalMsg("cluster publication recovery requires a DataView catalog")
	}
	return catalog.ListClusterRecoveryDataViews(ctx, collectionID)
}

// A transaction interrupted before its final marker did not commit. Retire
// private outputs after DDL. For a surviving partition, restore only the
// original sealed parents that the last durable view still admits, whose
// physical revision and exclusive claim match the abandoned attempt.
func (m *Meta) abortInterruptedClusterChange(ctx context.Context, g *model.SegmentChangeGroup) error {
	scope := g.Cluster.PublishedSnapshot.GetScope()
	livePartition := clusterPartitionLive(m.GetCollection(g.CollectionID), scope)
	if livePartition {
		views, err := m.clusterRecoveryViews(ctx, g.CollectionID)
		if err != nil {
			return err
		}
		base, err := dataview.ClusterRecoveryBase(views, g.CollectionID)
		if err != nil {
			return err
		}
		part := dataview.ClusterPartition(base, scope)
		if part == nil {
			return merr.WrapErrDataIntegrityMsg("missing cluster rollback source partition")
		}
		for _, binding := range part.GetClusterStats() {
			if binding.GetScope().GetFieldId() == scope.GetFieldId() && !proto.Equal(binding, g.Cluster.ExpectedSnapshot) {
				return merr.WrapErrDataIntegrityMsg("cluster rollback snapshot changed for group %d", g.GroupID)
			}
		}
		digest, err := m.clusterInputRevisions(g, part.GetSegmentIds(), true)
		if err != nil {
			return err
		}
		if digest != g.Cluster.InputDigest {
			return merr.WrapErrDataIntegrityMsg("cluster rollback sources changed for group %d", g.GroupID)
		}
	}
	var ops []UpdateOperator
	for _, id := range append(append([]int64(nil), g.NewSegmentIDs...), g.SupersededSegmentIDs...) {
		seg := m.Segments.GetSegment(id)
		if seg == nil || seg.GetCollectionID() != g.CollectionID || seg.GetPartitionID() != g.PartitionID || seg.GetInsertChannel() != g.VChannel {
			return merr.WrapErrDataIntegrityMsg("missing or foreign segment %d in cluster recovery", id)
		}
	}
	for _, id := range g.SupersededSegmentIDs {
		if !livePartition {
			ops = append(ops, UpdateStatusOperator(id, commonpb.SegmentState_Dropped))
			continue
		}
		ops = append(ops, func(pack *UpdateSegmentPack) bool {
			p := pack.Get(id)
			if p.GetState() != commonpb.SegmentState_Dropped {
				return true
			}
			if !p.GetCompacted() || m.supersededSegmentToGroup[id] != g.GroupID {
				return pack.Fail(merr.WrapErrDataIntegrityMsg("cannot undo external retirement of segment %d", id))
			}
			p.State, p.Compacted, p.DroppedAt = commonpb.SegmentState_Flushed, false, 0
			return true
		})
	}
	// Restore the previously published source set first. If recovery crashes
	// here, its next pass sees the same READY group and repeats the repair.
	if err := m.UpdateSegmentsInfo(ctx, ops...); err != nil {
		return err
	}
	ops = nil
	for _, id := range g.NewSegmentIDs {
		ops = append(ops, UpdateStatusOperator(id, commonpb.SegmentState_Dropped))
	}
	if err := m.UpdateSegmentsInfo(ctx, ops...); err != nil {
		return err
	}
	return m.AbortProducerChange(ctx, g, "cluster scope dropped before publication marker")
}
