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
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// This file implements the meta-layer of SegmentChangeGroup, the atomic
// publication unit of batch segment changes. The in-memory table lives on
// `meta` and is guarded by meta.groupMu: the group record composes into the
// same composite write as segment writes (see UpdateSegmentsInfoAndChangeGroups),
// which take it after the writer locks of their segments. This is the layer that later batch pipelines
// (import, compaction, copy, ...) call to stage and publish their outputs, and
// that the DataView integration (PR #52537) extends by composing a DataView
// snapshot action into the same txn.

// WrapErrSegmentChangeGroupNotFound reports a missing segment change group.
func WrapErrSegmentChangeGroupNotFound(groupID int64) error {
	return merr.WrapErrServiceInternalMsg("segment change group %d not found", groupID)
}

// loadSegmentChangeGroups loads every persisted group and builds the staged-
// member and superseded-parent reverse indexes. Only ALIVE groups
// (STAGED/READY) contribute to the indexes; terminal groups do not (their
// members are visible or reclaimed, their superseded parents are retired or
// released). A persisted conflict — one segment referenced by two alive groups
// — is a data-integrity violation and is reported as an error so recovery can
// fail closed instead of silently picking a winner.
func (m *Meta) loadSegmentChangeGroups(ctx context.Context) (map[int64]*model.SegmentChangeGroup, map[int64]int64, map[int64]int64, error) {
	if isNilInterface(m.Catalog) {
		return make(map[int64]*model.SegmentChangeGroup), make(map[int64]int64), make(map[int64]int64), nil
	}
	// The catalog fails closed on a malformed record and names its key: a
	// group record is the sole owner of its staged members' visibility
	// (SegmentInfo has no change_group_id field), so skipping a bad key would
	// orphan its members.
	listed, err := m.Catalog.List(ctx, metastore.SegmentGroupType, nil, metastore.ListOptions{})
	if err != nil {
		return nil, nil, nil, err
	}
	groups := make([]*model.SegmentChangeGroup, 0, len(listed.Values))
	// List returns values of the type's Go type only.
	for _, v := range listed.Values {
		groups = append(groups, v.(*model.SegmentChangeGroup))
	}
	byID := make(map[int64]*model.SegmentChangeGroup, len(groups))
	staged := make(map[int64]int64)
	superseded := make(map[int64]int64)
	for _, group := range groups {
		if group == nil || group.GroupID == 0 {
			// C14: a record that decodes to a zero-valued group (e.g. persisted
			// "null" or "{}") is a data-integrity violation, not a skip: silently
			// dropping it orphans its staged members (IsInvisible=true with no
			// owner, never published or reclaimed). This matches the kv-catalog
			// contract that a malformed record fails the walk.
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg(
				"persisted segment change group with missing or invalid group ID")
		}
		// C9: a duplicate groupID (across collections) is a data-integrity
		// violation, not a "keep the first" case — keep-first can resurrect a
		// stale ALIVE group whose collectionID no longer matches.
		if _, dup := byID[group.GroupID]; dup {
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg(
				"duplicate segment change group %d during recovery", group.GroupID)
		}
		byID[group.GroupID] = group
		if group.State != model.SegmentChangeStateStaged && group.State != model.SegmentChangeStateReady {
			continue
		}
		for _, id := range group.NewSegmentIDs {
			// C10: bidirectional, mirroring registration — a member must not be
			// another group's member OR another group's superseded parent.
			if owner, ok := staged[id]; ok {
				return nil, nil, nil, merr.WrapErrDataIntegrityMsg(
					"segment %d is staged by multiple alive segment change groups during recovery (group %d)", id, owner)
			}
			if owner, ok := superseded[id]; ok {
				return nil, nil, nil, merr.WrapErrDataIntegrityMsg(
					"segment %d is staged by one group and superseded by group %d during recovery", id, owner)
			}
			staged[id] = group.GroupID
		}
		for _, id := range group.SupersededSegmentIDs {
			// C11: the L0-exemption is taken from the PERSISTED decision, not
			// live SegmentMeta, so GC of an L0 parent cannot flip identical
			// bytes into a startup conflict.
			if containsInt64(group.SupersededL0SegmentIDs, id) {
				continue
			}
			if owner, ok := superseded[id]; ok {
				return nil, nil, nil, merr.WrapErrDataIntegrityMsg(
					"segment %d is superseded by multiple alive segment change groups during recovery (group %d)", id, owner)
			}
			if owner, ok := staged[id]; ok {
				return nil, nil, nil, merr.WrapErrDataIntegrityMsg(
					"segment %d is staged by group %d and superseded by another group during recovery", id, owner)
			}
			superseded[id] = group.GroupID
		}
	}
	for _, g := range byID {
		if g.PreviousGroupID == 0 {
			continue
		}
		previous := byID[g.PreviousGroupID]
		if previous == nil || previous.CollectionID != g.CollectionID || previous.Source != g.Source || previous.SourceJobID != g.SourceJobID || previous.VChannel != g.VChannel || previous.SubgroupOrdinal+1 != g.SubgroupOrdinal {
			return nil, nil, nil, merr.WrapErrDataIntegrityMsg("invalid predecessor of segment change subgroup %d", g.GroupID)
		}
	}
	return byID, staged, superseded, nil
}

// AddSegmentChangeGroup creates a new group (STAGED by convention) and registers
// its members as staged. It rejects duplicate group IDs and members already
// staged by another group (the at-most-one-STAGED/READY-group-per-segment
// invariant). The record is written standalone; callers that create the staged
// members in the same txn should use UpdateSegmentsInfoAndChangeGroups instead.
func (m *Meta) AddSegmentChangeGroup(ctx context.Context, group *model.SegmentChangeGroup) error {
	if group == nil {
		return merr.WrapErrServiceInternalMsg("cannot add a nil segment change group")
	}
	if err := group.Validate(); err != nil {
		return err
	}
	defer m.LockSegments(segmentChangeGroupSegmentIDs(group)...)()
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	return m.addSegmentChangeGroupLocked(ctx, group)
}

func (m *Meta) addSegmentChangeGroupLocked(ctx context.Context, group *model.SegmentChangeGroup) error {
	m.ensureSegmentChangeGroupStoreLocked()
	if existing := m.segmentChangeGroups[group.GroupID]; existing != nil {
		return merr.WrapErrDataIntegrityMsg(
			"segment change group %d already exists in collection %d", group.GroupID, group.CollectionID)
	}
	if err := validateSegmentChangePredecessor(group, m.segmentChangeGroups[group.PreviousGroupID]); err != nil {
		return err
	}
	if err := m.validateSegmentChangeGroupOwnershipLocked(group); err != nil {
		return err
	}
	// Persist the L0-exemption decision so recovery does not re-derive it from
	// live SegmentMeta (C11).
	m.stampSupersededL0ExemptionsLocked(group)
	if err := m.Catalog.Update(ctx, metastore.SaveSegmentChangeGroup(group)); err != nil {
		return err
	}
	m.segmentChangeGroups[group.GroupID] = group.Clone()
	if !group.IsTerminal() {
		m.groupNotifications.add(group.GroupID)
	}
	m.changeGroupPredecessorReferenceLocked(group.PreviousGroupID, 1)
	if group.State != model.SegmentChangeStateCommitted {
		for _, id := range group.UnpublishedSegmentIDs() {
			m.unpublishedSegmentToGroup[id] = group.GroupID
		}
	}
	if group.State == model.SegmentChangeStateStaged || group.State == model.SegmentChangeStateReady {
		for _, id := range group.NewSegmentIDs {
			m.stagedSegmentToGroup[id] = group.GroupID
		}
		for _, id := range group.SupersededSegmentIDs {
			// L0-exempt superseded parents (persisted decision) are never
			// indexed.
			if containsInt64(group.SupersededL0SegmentIDs, id) {
				continue
			}
			m.supersededSegmentToGroup[id] = group.GroupID
		}
	}
	return nil
}

func containsInt64(list []int64, id int64) bool {
	for _, v := range list {
		if v == id {
			return true
		}
	}
	return false
}

// validateSegmentChangeGroupOwnershipLocked enforces the anti-duplication
// invariant (§1.1 of the design) for a group being REGISTERED: an L1/L2
// segment may be referenced — as a new_segment or a superseded parent — by at
// most one ALIVE group per collection. Two alive groups replacing the same
// parent would, on double publish, expose two visible outputs covering the
// same logical rows. L0 is the explicit exception (monotonic delta
// application, absorbed by the DataView delta watermark), and groups never
// stage L0. The caller holds groupMu; it must be invoked for every group
// creation entry point — both the standalone AddSegmentChangeGroup and the
// composite UpdateSegmentsInfoAndChangeGroups — so there is no defensive gap.
func (m *Meta) validateSegmentChangeGroupOwnershipLocked(group *model.SegmentChangeGroup) error {
	return m.validateSegmentChangeGroupOwnershipAgainstLocked(group, m.stagedSegmentToGroup, m.supersededSegmentToGroup)
}

// validateSegmentChangeGroupOwnershipAgainstLocked is the parameterized form of
// validateSegmentChangeGroupOwnershipLocked: it validates against the supplied
// claim maps instead of the in-memory indexes, so a composite write can also
// see claims staged by sibling group actions within the SAME txn (review N1) —
// the in-memory indexes are only updated after the catalog write, so without
// this a single txn carrying two conflicting new groups would both pass and
// break the invariant at the persistence layer. The caller holds groupMu.
func (m *Meta) validateSegmentChangeGroupOwnershipAgainstLocked(group *model.SegmentChangeGroup, staged, superseded map[int64]int64) error {
	for _, id := range group.NewSegmentIDs {
		if seg := m.Segments.GetSegment(id); seg != nil && ((!seg.GetIsInvisible() && !seg.GetIsImporting() && !isEmptySegmentChangeOutput(seg)) || seg.GetCollectionID() != group.CollectionID || seg.GetLevel() == datapb.SegmentLevel_L0) {
			return merr.WrapErrDataIntegrityMsg("segment change group %d cannot stage visible, foreign, or L0 member %d", group.GroupID, id)
		}
		if owner, ok := staged[id]; ok {
			return merr.WrapErrDataIntegrityMsg(
				"segment %d is already staged by segment change group %d", id, owner)
		}
		if owner, ok := superseded[id]; ok {
			return merr.WrapErrDataIntegrityMsg(
				"segment %d is superseded by segment change group %d, cannot also be a new member", id, owner)
		}
	}
	for _, id := range group.SupersededSegmentIDs {
		// L0 exemption (C11): a superseded parent is exempt if it is L0 now or
		// another alive group already persisted it as L0-exempt. Segments whose
		// level is unknown (not in meta) are treated conservatively as
		// non-exempt unless previously recorded.
		if m.isSupersededExemptLocked(id) {
			continue
		}
		if owner, ok := superseded[id]; ok {
			return merr.WrapErrDataIntegrityMsg(
				"segment %d is already superseded by segment change group %d (duplicate data replacement)", id, owner)
		}
		if owner, ok := staged[id]; ok {
			return merr.WrapErrDataIntegrityMsg(
				"segment %d is a staged member of segment change group %d, cannot be superseded", id, owner)
		}
	}
	return nil
}

// validateSegmentChangeGroupTransitionLocked validates a state transition of an
// ALREADY-REGISTERED group: the transition must be legal AND the member set
// (NewSegmentIDs / SupersededSegmentIDs) must be unchanged — members are fixed
// at registration, so a transition that smuggles in new references would
// bypass the anti-duplication check. The caller holds groupMu.
func (m *Meta) validateSegmentChangeGroupTransitionLocked(group *model.SegmentChangeGroup) error {
	current := m.segmentChangeGroups[group.GroupID]
	if current == nil {
		return WrapErrSegmentChangeGroupNotFound(group.GroupID)
	}
	// C9: the caller-supplied collectionID must match the record, or a
	// transition would write a second key under another collection prefix and
	// strand the original.
	if group.CollectionID != current.CollectionID {
		return merr.WrapErrDataIntegrityMsg(
			"segment change group %d collection mismatch during transition %s -> %s: current=%d supplied=%d",
			group.GroupID, current.State, group.State, current.CollectionID, group.CollectionID)
	}
	if groupHasCommittedImportFence(current) && group.CommitTS != 0 && group.CommitTS != current.CommitTS {
		return merr.WrapErrDataIntegrityMsg("import group %d has WAL commit timestamp %d, received %d", group.GroupID, current.CommitTS, group.CommitTS)
	}
	if (current.HasCluster() || group.HasCluster()) && !sameClusterGroup(current, group) {
		return merr.WrapErrDataIntegrityMsg("cluster group %d attempt changed", group.GroupID)
	}
	if !current.CanTransitionTo(group.State) {
		return merr.WrapErrDataIntegrityMsg(
			"illegal segment change group %d transition %s -> %s",
			group.GroupID, current.State, group.State)
	}
	// C17: only the caller-owned member sets are compared. SupersededL0SegmentIDs
	// is meta-computed at registration (stampSupersededL0ExemptionsLocked) and a
	// caller rebuilding the group from its own job/plan state cannot reproduce
	// it; comparing it would block every transition. The stored decision is
	// preserved onto the saved record instead.
	if !segmentIDSetEqual(current.NewSegmentIDs, group.NewSegmentIDs) ||
		!segmentIDSetEqual(current.SupersededSegmentIDs, group.SupersededSegmentIDs) {
		return merr.WrapErrDataIntegrityMsg(
			"segment change group %d member set changed during transition %s -> %s; members are fixed at registration",
			group.GroupID, current.State, group.State)
	}
	if group.State == model.SegmentChangeStateFailed || group.State == model.SegmentChangeStateAborted {
		if groupHasCommittedImportFence(current) {
			return merr.WrapErrDataIntegrityMsg("cannot abandon WAL-committed import group %d", group.GroupID)
		}
		for _, id := range current.NewSegmentIDs {
			if seg := m.Segments.GetSegment(id); seg != nil && seg.GetState() != commonpb.SegmentState_Dropped && !seg.GetIsInvisible() {
				return merr.WrapErrDataIntegrityMsg("segment change group %d cannot fail or abort after member %d became visible", group.GroupID, id)
			}
		}
	}
	return nil
}

// segmentIDSetEqual reports whether two segment ID lists contain the same set
// (order-insensitive, duplicates not expected after Validate).
func segmentIDSetEqual(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	set := make(map[int64]struct{}, len(a))
	for _, id := range a {
		set[id] = struct{}{}
	}
	for _, id := range b {
		if _, ok := set[id]; !ok {
			return false
		}
	}
	return true
}

// UpdateSegmentChangeGroup persists a group state change (STAGED→READY,
// STAGED/READY→FAILED/ABORTED, READY→COMMITTED, or an idempotent replay of the
// same state). The transition is validated against the current in-memory state.
//
// The READY→COMMITTED publish is normally performed atomically together with
// member flips, superseded retirement, and (later) a DataView snapshot via
// UpdateSegmentsInfoAndChangeGroups; this standalone form exists for terminal
// transitions that do not touch segments.
func (m *Meta) UpdateSegmentChangeGroup(ctx context.Context, group *model.SegmentChangeGroup) error {
	if group == nil {
		return merr.WrapErrServiceInternalMsg("cannot update a nil segment change group")
	}
	if err := group.Validate(); err != nil {
		return err
	}
	defer m.LockSegments(segmentChangeGroupSegmentIDs(group)...)()
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	m.ensureSegmentChangeGroupStoreLocked()
	current := m.segmentChangeGroups[group.GroupID]
	// chyezh#2a: COMMITTED is reachable ONLY through the composite publish path
	// (UpdateSegmentsInfoAndChangeGroups), which flips members visible and
	// retires superseded parents atomically with the terminal marker. Accepting
	// it here would let a group reach terminal (releasing its reverse-index
	// claims) while nothing was actually published — members stay invisible,
	// parents stay live.
	if group.State == model.SegmentChangeStateCommitted {
		return merr.WrapErrDataIntegrityMsg(
			"segment change group %d may not reach COMMITTED via UpdateSegmentChangeGroup; publish through UpdateSegmentsInfoAndChangeGroups",
			group.GroupID)
	}
	if err := m.validateSegmentChangeGroupTransitionLocked(group); err != nil {
		return err
	}
	// C25: the caller-rebuild pattern supplies only State and transition
	// metadata; record-owned immutable fields (CollectionID, PartitionID,
	// SourceJobID, CreateTS, member sets, SupersededL0SegmentIDs) that a
	// caller cannot reproduce must come from the stored record. Saving the
	// caller's object wholesale would zero them, breaking CreateTS-based
	// staging-timeout sweeps and job-to-group attribution.
	updated := mergeTransitionOntoRecord(current, group)
	action := metastore.SaveSegmentChangeGroup(updated)
	if err := m.Catalog.Update(ctx, action); err != nil {
		return err
	}
	m.applySegmentChangeGroupActionMemoryLocked(action)
	return nil
}

// mergeTransitionOntoRecord applies a state transition onto the stored record:
// the caller may change State and transition metadata, everything else (the
// immutable record-owned fields) is preserved from current.
func mergeTransitionOntoRecord(current, group *model.SegmentChangeGroup) *model.SegmentChangeGroup {
	updated := current.Clone()
	updated.State = group.State
	updated.ReadyTS = group.ReadyTS
	// A readiness snapshot can predate the WAL callback that bound the fence.
	if group.CommitTS != 0 {
		updated.CommitTS = group.CommitTS
	}
	updated.PublishEpoch = group.PublishEpoch
	updated.CommitTime = group.CommitTime
	updated.FailReason = group.FailReason
	return updated
}

// GetSegmentChangeGroup returns a clone of the group, or nil when unknown.
func (m *Meta) GetSegmentChangeGroup(ctx context.Context, collectionID, groupID int64) *model.SegmentChangeGroup {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	group := m.segmentChangeGroups[groupID]
	if group == nil || (collectionID > 0 && group.CollectionID != collectionID) {
		return nil
	}
	return group.Clone()
}

// RetainsGrowingSource protects source files still readable through a pre-seal view.
func (m *Meta) RetainsGrowingSource(collectionID int64, seal *viewpb.DataVersion) bool {
	if seal == nil {
		return false
	}
	retention, ok := m.DataViewManager.(interface {
		RetainsBefore(int64, *viewpb.DataVersion) bool
	})
	return !ok || retention.RetainsBefore(collectionID, seal)
}

// SelectSegmentsWithUnpublishedGroups snapshots segments and their change groups
// together, including failed or aborted groups still awaiting reclamation.
func (m *Meta) SelectSegmentsWithUnpublishedGroups(ctx context.Context, collectionID int64, filters ...SegmentFilter) ([]*SegmentInfo, []*model.SegmentChangeGroup) {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	segments := m.SelectSegments(ctx, append([]SegmentFilter{WithCollection(collectionID)}, filters...)...)
	groups := make([]*model.SegmentChangeGroup, 0)
	for _, g := range m.segmentChangeGroups {
		if g.CollectionID == collectionID && g.State != model.SegmentChangeStateCommitted {
			groups = append(groups, g.Clone())
		}
	}
	return segments, groups
}

// GetSegmentChangeGroupsByCollection returns clones of all groups of a
// collection, in unspecified order. collectionID <= 0 returns every group.
func (m *Meta) GetSegmentChangeGroupsByCollection(ctx context.Context, collectionID int64) []*model.SegmentChangeGroup {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	groups := make([]*model.SegmentChangeGroup, 0, len(m.segmentChangeGroups))
	for _, group := range m.segmentChangeGroups {
		if collectionID > 0 && group.CollectionID != collectionID {
			continue
		}
		groups = append(groups, group.Clone())
	}
	return groups
}

// GetSegmentChangeGroupBySegmentID returns the group that currently stages
// segmentID (STAGED/READY), or nil when the segment is not staged.
func (m *Meta) GetSegmentChangeGroupBySegmentID(ctx context.Context, segmentID int64) *model.SegmentChangeGroup {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	groupID, ok := m.stagedSegmentToGroup[segmentID]
	if !ok {
		return nil
	}
	group := m.segmentChangeGroups[groupID]
	if group == nil {
		return nil
	}
	return group.Clone()
}

// HasStagedSegment reports whether segmentID is currently a STAGED/READY member
// of a group in collectionID.
func (m *Meta) HasStagedSegment(ctx context.Context, collectionID, segmentID int64) bool {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	return m.hasStagedSegmentLocked(collectionID, segmentID)
}

func (m *Meta) hasStagedSegmentLocked(collectionID, segmentID int64) bool {
	groupID, ok := m.stagedSegmentToGroup[segmentID]
	if !ok {
		return false
	}
	group := m.segmentChangeGroups[groupID]
	return group != nil && (collectionID <= 0 || group.CollectionID == collectionID)
}

// unpublishedSegmentMembers covers ALIVE and FAILED/ABORTED members awaiting
// reclamation. Releasing ALIVE ownership must not expose such members as
// growing segments in the legacy view during a cleanup retry.
func (m *Meta) UnpublishedSegmentMembers(ctx context.Context, collectionID int64) typeutil.UniqueSet {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	return m.segmentChangeExclusionsLocked(collectionID, false)
}

// snapshotCandidateSegments reads the change-group exclusions and SegmentMeta
// from one version. Otherwise a publish between two reads can retire parents
// while the snapshot still excludes their newly committed replacements.
func (m *Meta) SnapshotCandidateSegments(collectionID int64) []*SegmentInfo {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	unpublished := m.segmentChangeExclusionsLocked(collectionID, false)
	return m.Segments.GetSegmentsBySelector(WithCollection(collectionID), SegmentFilterFunc(func(info *SegmentInfo) bool {
		return info.GetState() != commonpb.SegmentState_Dropped && !info.GetIsImporting() && !unpublished.Contain(info.GetID())
	}))
}

// stagedSegmentMembers is the async-work set: terminal groups remain excluded
// from queries, but must not acquire new stats work while awaiting reclamation.
func (m *Meta) StagedSegmentMembers(collectionID int64) typeutil.UniqueSet {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	ids := typeutil.NewUniqueSet()
	for id, groupID := range m.stagedSegmentToGroup {
		if g := m.segmentChangeGroups[groupID]; g != nil && (collectionID <= 0 || g.CollectionID == collectionID) {
			ids.Insert(id)
		}
	}
	return ids
}

// segmentChangeExclusionsLocked optionally protects the still-visible parents
// from a second compaction while their replacement is staged. The reservation
// check under the segment writer locks and groupMu remains authoritative if
// registration races selection.
func (m *Meta) segmentChangeExclusionsLocked(collectionID int64, includeParents bool) typeutil.UniqueSet {
	ids := typeutil.NewUniqueSet()
	for _, g := range m.segmentChangeGroups {
		if (collectionID > 0 && g.CollectionID != collectionID) || g.State == model.SegmentChangeStateCommitted {
			continue
		}
		ids.Insert(g.UnpublishedSegmentIDs()...)
		if includeParents && !g.IsTerminal() {
			for _, id := range g.SupersededSegmentIDs {
				if !containsInt64(g.SupersededL0SegmentIDs, id) {
					ids.Insert(id)
				}
			}
		}
	}
	return ids
}

func (m *Meta) SegmentChangeCompactionExclusions(collectionID int64) typeutil.UniqueSet {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	return m.segmentChangeExclusionsLocked(collectionID, true)
}

// IsSegmentChangeCompactionExcluded performs an O(1), zero-allocation membership lookup
// equivalent to m.SegmentChangeCompactionExclusions(collectionID).Contain(segmentID).
func (m *Meta) IsSegmentChangeCompactionExcluded(collectionID, segmentID int64) bool {
	if m == nil || segmentID <= 0 {
		return false
	}
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	groupID, ok := m.stagedSegmentToGroup[segmentID]
	if !ok {
		groupID, ok = m.supersededSegmentToGroup[segmentID]
	}
	if !ok && m.unpublishedSegmentToGroup != nil {
		groupID, ok = m.unpublishedSegmentToGroup[segmentID]
	}
	if !ok {
		return false
	}
	group := m.segmentChangeGroups[groupID]
	return group != nil && group.State != model.SegmentChangeStateCommitted && (collectionID <= 0 || group.CollectionID == collectionID)
}

// GetSegmentChangeGroupByReferencedSegment returns the ALIVE group that
// references segmentID — as a staged member OR as a superseded parent — or nil
// when the segment is claimed by no alive group. This is the "is this segment
// part of an in-flight change" query that planners (R8 exclusion of staged
// members) and DDL handlers (truncate/drop-partition triggering group
// convergence) use; unlike GetSegmentChangeGroupBySegmentID it also covers
// superseded-parent claims.
func (m *Meta) GetSegmentChangeGroupByReferencedSegment(ctx context.Context, segmentID int64) *model.SegmentChangeGroup {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	groupID, ok := m.stagedSegmentToGroup[segmentID]
	if !ok {
		groupID, ok = m.supersededSegmentToGroup[segmentID]
	}
	if !ok {
		return nil
	}
	group := m.segmentChangeGroups[groupID]
	if group == nil {
		return nil
	}
	return group.Clone()
}

// HasReferencedSegment reports whether segmentID is claimed by an ALIVE group
// in collectionID, as a staged member or a superseded parent.
func (m *Meta) HasReferencedSegment(ctx context.Context, collectionID, segmentID int64) bool {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	groupID, ok := m.stagedSegmentToGroup[segmentID]
	if !ok {
		groupID, ok = m.supersededSegmentToGroup[segmentID]
	}
	if !ok {
		return false
	}
	group := m.segmentChangeGroups[groupID]
	return group != nil && (collectionID <= 0 || group.CollectionID == collectionID)
}

// DeleteSegmentChangeGroup removes a group record. Only TERMINAL groups
// (COMMITTED/FAILED/ABORTED) may be deleted: deleting a STAGED/READY group
// would leave its members `IsInvisible=true` with no owner, so they could
// never be published or reclaimed. A missing group is an idempotent no-op.
// Callers must ensure the group's superseded segments are fully retired before
// deleting it.
func (m *Meta) DeleteSegmentChangeGroup(ctx context.Context, collectionID, groupID int64) error {
	if current := m.GetSegmentChangeGroup(ctx, 0, groupID); current != nil {
		defer m.LockSegments(segmentChangeGroupSegmentIDs(current)...)()
	}
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	m.ensureSegmentChangeGroupStoreLocked()
	current := m.segmentChangeGroups[groupID]
	if current == nil {
		// Idempotent cleanup of a missing group.
		return nil
	}
	if !current.IsTerminal() {
		return merr.WrapErrDataIntegrityMsg(
			"cannot delete non-terminal segment change group %d (state %s); abort or fail it first",
			groupID, current.State)
	}
	if err := m.validateSegmentChangeGroupDeletionLocked(current, nil); err != nil {
		return err
	}
	// C9: the delete key is derived from the RECORD's collectionID, not the
	// caller's parameter, so a mismatched collectionID cannot strand the etcd
	// key while the in-memory record is dropped.
	recordCollectionID := current.CollectionID
	if collectionID > 0 && collectionID != recordCollectionID {
		return merr.WrapErrDataIntegrityMsg(
			"segment change group %d collection mismatch on delete: record=%d supplied=%d",
			groupID, recordCollectionID, collectionID)
	}
	action := metastore.DeleteSegmentChangeGroup(recordCollectionID, groupID)
	if err := m.Catalog.Update(ctx, action); err != nil {
		return err
	}
	m.applySegmentChangeGroupActionMemoryLocked(action)
	return nil
}

// DropSegmentChangeGroupsOfCollection removes every group of one collection.
// GC calls it once RootCoord has dropped the collection and all its segments
// are recycled. It deletes the collection's subtree in the catalog, not the
// groups in memory: a write that timed out but landed leaves a group only in
// the catalog, and a corrupt record must not block the cleanup.
func (m *Meta) DropSegmentChangeGroupsOfCollection(ctx context.Context, collectionID int64) error {
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	if err := m.Catalog.Update(ctx, metastore.DeleteSegmentChangeGroupsOfCollection(collectionID)); err != nil {
		return err
	}
	for groupID, group := range m.segmentChangeGroups {
		if group.CollectionID != collectionID {
			continue
		}
		m.dropGroupReferencesLocked(groupID)
		m.unregisterGroupInflight(group)
		delete(m.segmentChangeGroups, groupID)
	}
	m.rebuildSegmentChangeSuccessorsLocked()
	return nil
}

// UpdateSegmentsInfoAndChangeGroups applies segment operators and composes the
// given group actions into the same write (terminal groups and group deletes
// in a second Update after the rest), applying the memory effects of each
// Update as it lands. This is the composite write of the batch publication
// protocol (without a DataView snapshot):
//
//   - STAGED creation: create the staged members (IsInvisible=true,
//     change_group_id) and SaveSegmentChangeGroup(STAGED) atomically;
//   - READY→COMMITTED publish: flip members visible, retire superseded,
//     SaveSegmentChangeGroup(COMMITTED).
//
// groupActions must only contain metastore.SaveSegmentChangeGroup /
// DeleteSegmentChangeGroup actions; any other entry type is rejected. A stale
// segment update (errIgnoredSegmentMetaOperation) skips the segment part but
// still persists the group actions, keeping an idempotent replay convergent.
//
// This is the dataview-less form: UpdateSegmentsInfoAndChangeGroupsAndDataView
// is the same write with an additional DataView snapshot action, used by the
// batch atomic publication on dataview-enabled DataCoords.
func (m *Meta) UpdateSegmentsInfoAndChangeGroups(ctx context.Context, groupActions []metastore.UpdateAction, operators ...UpdateOperator) error {
	return m.updateSegmentsInfoAndChangeGroups(ctx, nil, groupActions, operators...)
}

// UpdateSegmentsInfoAndChangeGroupsAndDataView is the batch publication
// write: SegmentMeta operators, the DataView snapshot (compact_version +1)
// and alive group actions land in one Update, so a group's members flip
// visible and its superseded parents retire together with the new snapshot;
// the terminal group record, the visibility marker of the publication, lands
// in a second Update after it. A crash or failure between the two leaves an
// interrupted publish that recovery completes. dataView may
// be nil to commit SegmentMeta + groups alone (the dataview-less form).
func (m *Meta) UpdateSegmentsInfoAndChangeGroupsAndDataView(ctx context.Context, dataView *viewpb.DataViewOfCollection, groupActions []metastore.UpdateAction, operators ...UpdateOperator) error {
	return m.updateSegmentsInfoAndChangeGroups(ctx, dataView, groupActions, operators...)
}

func (m *Meta) updateSegmentsInfoAndChangeGroups(ctx context.Context, dataView *viewpb.DataViewOfCollection, groupActions []metastore.UpdateAction, operators ...UpdateOperator) error {
	return m.updateSegmentChanges(ctx, dataView, groupActions, false, operators...)
}

// updateSegmentsInfoAndChangeGroupsLocked is shared with compaction completion,
// whose input validation and output registration already hold the segment
// writer locks and groupMu.
func (m *Meta) updateSegmentsInfoAndChangeGroupsLocked(ctx context.Context, dataView *viewpb.DataViewOfCollection, groupActions []metastore.UpdateAction, operators ...UpdateOperator) error {
	return m.updateSegmentsInfoAndChangeGroupsMaterializedLocked(ctx, dataView, groupActions, nil, operators...)
}

// replacement is constructed only by completeGroupSortLocked after validating
// the input claim and new output ownership. Public transitions cannot change
// membership or the durable producer identity.
func (m *Meta) updateSegmentsInfoAndChangeGroupsMaterializedLocked(ctx context.Context, dataView *viewpb.DataViewOfCollection, groupActions []metastore.UpdateAction, replacement *model.SegmentChangeGroup, operators ...UpdateOperator) error {
	return m.updateSegmentChangesLocked(ctx, dataView, groupActions, replacement, false, operators...)
}

// segmentChangeGroupSegmentIDs includes private sort inputs retained for replay.
func segmentChangeGroupSegmentIDs(g *model.SegmentChangeGroup) []int64 {
	ids := append([]int64(nil), g.NewSegmentIDs...)
	ids = append(ids, g.SupersededSegmentIDs...)
	ids = append(ids, g.InitialSegmentIDs...)
	for _, job := range g.SortJobs {
		ids = append(ids, job.InputSegmentID, job.OutputSegmentID)
	}
	return ids
}

// updateSegmentChanges takes segment writer locks before groupMu. Group-only
// actions also lock their referenced segments, so registration cannot race an
// ordinary segment write that has already checked its visibility.
// recovery completes a publication before DataView recovery or workers start.
func (m *Meta) updateSegmentChanges(ctx context.Context, dataView *viewpb.DataViewOfCollection, groupActions []metastore.UpdateAction, recovery bool, operators ...UpdateOperator) error {
	locks, pack, err := m.runOperators(append([]UpdateOperator{m.segmentChangeReferences(ctx, groupActions)}, operators...))
	defer locks.release()
	if err != nil {
		return err
	}
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	return m.applySegmentChangesLocked(ctx, dataView, groupActions, nil, recovery, pack)
}

func (m *Meta) segmentChangeReferences(ctx context.Context, groupActions []metastore.UpdateAction) UpdateOperator {
	return func(pack *UpdateSegmentPack) bool {
		for _, action := range groupActions {
			entry, ok := action.Entry.(*model.SegmentChangeGroup)
			if !ok {
				continue // The common validator rejects foreign entries.
			}
			g := entry
			if action.Type == metastore.ActionDelete {
				g = m.GetSegmentChangeGroup(ctx, 0, entry.GroupID)
			}
			if g != nil {
				for _, id := range sortedUniqueIDs(segmentChangeGroupSegmentIDs(g)) {
					pack.Peek(id)
				}
			}
		}
		return true
	}
}

// The caller already holds the segment writer locks and groupMu. Running the
// operators without acquiring their locks again avoids reentering KeyLock.
func (m *Meta) updateSegmentChangesLocked(ctx context.Context, dataView *viewpb.DataViewOfCollection, groupActions []metastore.UpdateAction, replacement *model.SegmentChangeGroup, recovery bool, operators ...UpdateOperator) error {
	pack := &UpdateSegmentPack{
		Meta: m, Segments: make(map[int64]*SegmentInfo), Increments: make(map[int64]metastore.BinlogsIncrement),
	}
	for _, operator := range operators {
		operator(pack)
		if pack.err != nil {
			return pack.err
		}
	}
	return m.applySegmentChangesLocked(ctx, dataView, groupActions, replacement, recovery, pack)
}

func (m *Meta) applySegmentChangesLocked(ctx context.Context, dataView *viewpb.DataViewOfCollection, groupActions []metastore.UpdateAction, replacement *model.SegmentChangeGroup, recovery bool, updatePack *UpdateSegmentPack) error {
	for _, action := range groupActions {
		if g, ok := action.Entry.(*model.SegmentChangeGroup); !ok || g == nil {
			return merr.WrapErrServiceInternalMsg(
				"UpdateSegmentsInfoAndChangeGroups only accepts non-nil segment change group actions, got %T",
				action.Entry)
		}
	}
	m.ensureSegmentChangeGroupStoreLocked()

	// Semantic validation of every group action, under groupMu, before any write.
	// A Save of an UNREGISTERED group is a creation and must pass the same
	// anti-duplication checks as AddSegmentChangeGroup (F1: no defensive gap on
	// the composite creation path). A Save of a REGISTERED group is a state
	// transition and must be legal with an unchanged member set (M2). A Delete
	// must target a terminal group (M3).
	//
	// The checks run against a claim set seeded from the in-memory indexes AND
	// folded with each sibling group's claims, so two conflicting new groups in
	// ONE txn are rejected too (review N1): the in-memory indexes are only
	// updated after the catalog write, so validating against them alone would
	// let both pass and break the invariant at the persistence layer.
	claimedStaged := make(map[int64]int64, len(m.stagedSegmentToGroup))
	for id, owner := range m.stagedSegmentToGroup {
		claimedStaged[id] = owner
	}
	claimedSuperseded := make(map[int64]int64, len(m.supersededSegmentToGroup))
	for id, owner := range m.supersededSegmentToGroup {
		claimedSuperseded[id] = owner
	}
	// C18: m.segmentChangeGroups is only updated after the catalog write, so a
	// SECOND action for the same groupID in one call would be validated as if
	// the first did not exist — with differing collectionIDs/members both would
	// persist under two keys and brick recovery on duplicate group IDs. Track
	// groupIDs seen within this call and reject duplicates, mirroring
	// addSegmentChangeGroupLocked and loadSegmentChangeGroups.
	seenGroupIDs := make(map[int64]struct{})
	// A (chyezh): build a normalized action list instead of writing back into
	// the caller's slice by index. The validation below merges caller-rebuilt
	// transition records onto the stored group, so the actions that persistence
	// and the memory apply consume must carry the merged (or mutation-stamped)
	// group — not the original caller record.
	normalized := make([]metastore.UpdateAction, 0, len(groupActions))
	for _, action := range groupActions {
		entry := action.Entry.(*model.SegmentChangeGroup)
		switch action.Type {
		case metastore.ActionUpdate:
			if entry == nil {
				return merr.WrapErrServiceInternalMsg("segment change group action carries a nil group")
			}
			if err := entry.Validate(); err != nil {
				return err
			}
			if entry.HasCluster() && len(groupActions) != 1 {
				return merr.WrapErrDataIntegrityMsg("cluster plan %d must publish through one group", entry.SourceJobID)
			}
			if _, dup := seenGroupIDs[entry.GroupID]; dup {
				return merr.WrapErrDataIntegrityMsg(
					"duplicate segment change group %d in one composite write", entry.GroupID)
			}
			seenGroupIDs[entry.GroupID] = struct{}{}
			if m.segmentChangeGroups[entry.GroupID] == nil {
				if err := m.validateSegmentChangeGroupOwnershipAgainstLocked(entry, claimedStaged, claimedSuperseded); err != nil {
					return err
				}
				// Persist the L0-exemption decision (C11) and fold this group's
				// claims so a sibling action in the same txn sees them.
				m.stampSupersededL0ExemptionsLocked(entry)
				for _, id := range entry.NewSegmentIDs {
					claimedStaged[id] = entry.GroupID
				}
				for _, id := range entry.SupersededSegmentIDs {
					if containsInt64(entry.SupersededL0SegmentIDs, id) {
						continue
					}
					claimedSuperseded[id] = entry.GroupID
				}
			} else if replacement != nil && replacement == entry {
				// Validated by the sort materialization caller under groupMu
				// and the input/output writer locks.
			} else if err := m.validateSegmentChangeGroupTransitionLocked(entry); err != nil {
				return err
			} else {
				// C25: merge the transition onto the stored record so a
				// caller-rebuilt group cannot zero the record-owned immutable
				// fields (PartitionID/SourceJobID/CreateTS/...).
				entry = mergeTransitionOntoRecord(m.segmentChangeGroups[entry.GroupID], entry)
			}
			action.Entry = entry
			normalized = append(normalized, action)
		case metastore.ActionDelete:
			if current := m.segmentChangeGroups[entry.GroupID]; current != nil && !current.IsTerminal() {
				return merr.WrapErrDataIntegrityMsg(
					"cannot delete non-terminal segment change group %d (state %s) in a composite write; abort or fail it first",
					entry.GroupID, current.State)
			}
			normalized = append(normalized, action)
		default:
			return merr.WrapErrServiceInternalMsg(
				"unsupported segment change group action type %v", action.Type)
		}
	}
	groupActions = normalized
	// Validate the complete post-write chain. A predecessor may be saved in the
	// same transaction, but must not be deleted there or already be missing.
	savedGroups := make(map[int64]*model.SegmentChangeGroup)
	deletedGroups := make(map[int64]struct{})
	newPredecessors := make(map[int64]struct{})
	for _, action := range groupActions {
		entry := action.Entry.(*model.SegmentChangeGroup)
		if action.Type == metastore.ActionUpdate {
			savedGroups[entry.GroupID] = entry
			if entry.PreviousGroupID != 0 {
				newPredecessors[entry.PreviousGroupID] = struct{}{}
			}
		} else {
			deletedGroups[entry.GroupID] = struct{}{}
		}
	}
	for _, group := range savedGroups {
		if group.PreviousGroupID == 0 {
			continue
		}
		previous := savedGroups[group.PreviousGroupID]
		if previous == nil {
			previous = m.segmentChangeGroups[group.PreviousGroupID]
		}
		if _, deleted := deletedGroups[group.PreviousGroupID]; deleted {
			previous = nil
		}
		if err := validateSegmentChangePredecessor(group, previous); err != nil {
			return err
		}
	}
	// Hold the segment writer locks and groupMu through the final catalog write.
	// A snapshot that already set
	// its pending marker wins; one that starts after this check waits for the
	// write and selects the committed SegmentMeta state.
	for _, action := range groupActions {
		entry := action.Entry.(*model.SegmentChangeGroup)
		if action.Type != metastore.ActionUpdate || entry == nil ||
			entry.State != model.SegmentChangeStateCommitted {
			continue
		}
		if entry.HasCluster() {
			if err := m.validateClusterCommitLocked(entry, dataView, updatePack, recovery); err != nil {
				return err
			}
		}
		if !recovery && (entry.Source == model.SegmentChangeSourceMixCompaction ||
			entry.Source == model.SegmentChangeSourceSortCompaction ||
			entry.Source == model.SegmentChangeSourceClustering ||
			entry.Source == model.SegmentChangeSourceClusterShuffle ||
			entry.Source == model.SegmentChangeSourceBumpSchema) &&
			m.IsCollectionCompactionBlocked(entry.CollectionID) {
			return merr.WrapErrServiceUnavailableMsg("segment change group %d publish is waiting for collection snapshot protection", entry.GroupID)
		}
	}

	if err := m.validateSegmentChangeVisibilityLocked(updatePack.Segments, groupActions); err != nil {
		return err
	}
	for _, action := range groupActions {
		entry := action.Entry.(*model.SegmentChangeGroup)
		if action.Type == metastore.ActionDelete {
			if _, referenced := newPredecessors[entry.GroupID]; referenced {
				return merr.WrapErrDataIntegrityMsg("segment change group %d cannot be deleted while a successor is saved in the same write", entry.GroupID)
			}
			if err := m.validateSegmentChangeGroupDeletionLocked(m.segmentChangeGroups[entry.GroupID], updatePack.Segments); err != nil {
				return err
			}
		} else if m.segmentChangeGroups[entry.GroupID] == nil {
			for _, id := range entry.NewSegmentIDs {
				if seg := updatePack.Segments[id]; seg != nil && ((!seg.GetIsInvisible() && !isEmptySegmentChangeOutput(seg)) || seg.GetCollectionID() != entry.CollectionID || seg.GetLevel() == datapb.SegmentLevel_L0) {
					return merr.WrapErrDataIntegrityMsg("segment change group %d registration must keep member %d invisible in its own collection", entry.GroupID, id)
				}
			}
		}
	}
	if err := CommitL0ManifestUpdates(ctx, m.ManifestCommitExecutor, updatePack.l0ManifestUpdates); err != nil {
		return err
	}
	for _, update := range updatePack.l0ManifestUpdates {
		if !update.apply(updatePack) {
			return updatePack.err
		}
	}

	if len(updatePack.Segments) == 0 && len(groupActions) == 0 && dataView == nil {
		return nil
	}

	// C15: `updateSegmentPack.Validate` panics when fromSaveBinlogPathSegmentID
	// is set but the target segment is absent from the pack (a save-binlog-paths
	// target concurrently dropped/GC'd). UpdateSegmentsInfo never reaches that
	// path because its empty-pack guard short-circuits first; here groupActions
	// can keep the write alive, so neutralize the stale marker before
	// validation — a dropped target is a benign stale update, not a panic.
	if updatePack.fromSaveBinlogPathSegmentID != 0 {
		if _, ok := updatePack.Segments[updatePack.fromSaveBinlogPathSegmentID]; !ok {
			updatePack.fromSaveBinlogPathSegmentID = 0
		}
	}

	if err := updatePack.Validate(); err != nil {
		// C16: errIgnoredSegmentMetaOperation must not fail the composite write
		// nor loop a retrying RPC. UpdateSegmentsInfo maps it to nil (a stale
		// save-binlog-paths update is a benign no-op); here the group actions
		// must still be persisted so the group record converges, so drop only
		// the stale segment from the pack and continue.
		if errors.Is(err, errIgnoredSegmentMetaOperation) {
			mlog.Info(ctx, "meta update: ignored stale segment meta operation, dropping it and persisting the rest",
				mlog.Err(err))
			delete(updatePack.Segments, updatePack.fromSaveBinlogPathSegmentID)
			updatePack.fromSaveBinlogPathSegmentID = 0
			if len(updatePack.Segments) == 0 && len(groupActions) == 0 && dataView == nil {
				return nil
			}
		} else {
			return err
		}
	}

	// C3 (re-checked AFTER the stale-segment deletion above): for a COMMITTED
	// (publish) transition, every member must be present in the pack AND
	// actually flipped visible (IsInvisible=false). The operator return value
	// alone is ambiguous — UpdateStatusOperator returns false both for an
	// absent segment and for an already-reached target state (the idempotent
	// superseded-already-Dropped skip) — so verify member presence AND
	// visibility explicitly against the pack. An externally dropped member, or
	// a member whose IsInvisible flip was discarded because a stale
	// save-binlog-paths operation removed it, would otherwise let the publish
	// write only SaveSegmentChangeGroup(COMMITTED): the group reaches a
	// terminal state with no visible replacement. The design's failure matrix
	// requires the caller to mark the group FAILED here.
	viewMembers := make(map[int64]struct{})
	if dataView != nil {
		for _, shard := range dataView.GetShards() {
			for _, partition := range shard.GetPartitions() {
				for _, id := range partition.GetSegmentIds() {
					viewMembers[id] = struct{}{}
				}
			}
		}
	}
	for _, action := range groupActions {
		entry, ok := action.Entry.(*model.SegmentChangeGroup)
		if !ok || action.Type != metastore.ActionUpdate || entry == nil ||
			entry.State != model.SegmentChangeStateCommitted {
			continue
		}
		if dataView != nil && dataView.GetCollectionId() != entry.CollectionID {
			return merr.WrapErrDataIntegrityMsg("segment change group %d publish: DataView belongs to another collection", entry.GroupID)
		}
		for _, id := range entry.NewSegmentIDs {
			segment, ok := updatePack.Segments[id]
			if !ok {
				return merr.WrapErrDataIntegrityMsg(
					"segment change group %d publish: member %d is absent from meta or was dropped by a stale operation (externally dropped?)",
					entry.GroupID, id)
			}
			if segment.GetCollectionID() != entry.CollectionID || segment.GetLevel() == datapb.SegmentLevel_L0 {
				return merr.WrapErrDataIntegrityMsg("segment change group %d publish: member %d is not a loadable member of this collection", entry.GroupID, id)
			}
			if isEmptySegmentChangeOutput(segment) {
				if segment.GetState() != commonpb.SegmentState_Dropped {
					return merr.WrapErrDataIntegrityMsg("segment change group %d publish: zero-row output %d must be retired", entry.GroupID, id)
				}
				if _, present := viewMembers[id]; present {
					return merr.WrapErrDataIntegrityMsg("segment change group %d publish: zero-row output %d must be absent from DataView", entry.GroupID, id)
				}
				continue
			}
			if segment.GetNumOfRows() <= 0 || segment.GetState() == commonpb.SegmentState_Dropped || segment.GetIsImporting() {
				return merr.WrapErrDataIntegrityMsg("segment change group %d publish: member %d is not a nonempty loadable output", entry.GroupID, id)
			}
			if segment.GetIsInvisible() {
				return merr.WrapErrDataIntegrityMsg(
					"segment change group %d publish: member %d is still invisible (no visibility flip in this write)",
					entry.GroupID, id)
			}
			if dataView != nil {
				if _, present := viewMembers[id]; !present || dataView.GetCollectionId() != entry.CollectionID {
					return merr.WrapErrDataIntegrityMsg("segment change group %d publish: nonempty output %d must be present in its collection DataView", entry.GroupID, id)
				}
			}
		}
		// C (chyezh): a COMMITTED publish must also retire every superseded
		// parent — otherwise the parent and the now-visible member both cover
		// the same rows, duplicating query results, and the terminal group can
		// never repair it. Each parent must either already be Dropped in meta
		// (the idempotent skip) or be dropped by this write's operators.
		for _, id := range entry.SupersededSegmentIDs {
			if inMeta := m.Segments.GetSegment(id); inMeta != nil && inMeta.GetCollectionID() != entry.CollectionID {
				return merr.WrapErrDataIntegrityMsg("segment change group %d publish: superseded parent %d belongs to another collection", entry.GroupID, id)
			}
			// tedxu: a superseded parent that is gone from meta entirely — the
			// drop/truncate + GC cycle ran while the group was STAGED/READY —
			// is already retired; nil (GC'd) and Dropped are both idempotent
			// skips. Treating a GC'd parent as "not retired" would spuriously
			// fail the publish.
			if inMeta := m.Segments.GetSegment(id); inMeta == nil || inMeta.GetState() == commonpb.SegmentState_Dropped {
				continue // already retired or GC'd
			}
			segment, ok := updatePack.Segments[id]
			if !ok || segment.GetState() != commonpb.SegmentState_Dropped {
				return merr.WrapErrDataIntegrityMsg(
					"segment change group %d publish: superseded parent %d must be retired (Dropped) by this write",
					entry.GroupID, id)
			}
		}
	}

	// C2: deterministic action order. updatePack.Segments is a Go map, so a
	// direct iteration interleaves member flips and superseded retirements
	// arbitrarily. Above MaxTxnOps, txn.Commit falls back to an ORDERED chunked
	// flush, and a crash mid-flush with parents retired before replacements are
	// visible would silently drop rows from queries. Pin members-first,
	// superseded-second (the same order the existing compaction path enforces:
	// compactTo published before compactFrom retired) so any fallback
	// intermediate state is transient duplication, never data loss.
	memberIDs := make(map[int64]struct{})
	supersededIDs := make(map[int64]struct{})
	for _, action := range groupActions {
		entry, ok := action.Entry.(*model.SegmentChangeGroup)
		if !ok || action.Type != metastore.ActionUpdate || entry == nil {
			continue
		}
		for _, id := range entry.NewSegmentIDs {
			memberIDs[id] = struct{}{}
		}
		for _, id := range entry.SupersededSegmentIDs {
			supersededIDs[id] = struct{}{}
		}
	}
	orderedSegments := make([]*SegmentInfo, 0, len(updatePack.Segments))
	appendByClass := func(filter func(id int64) bool) {
		for _, segment := range updatePack.Segments {
			if filter(segment.GetID()) {
				orderedSegments = append(orderedSegments, segment)
			}
		}
	}
	appendByClass(func(id int64) bool {
		_, ok := memberIDs[id]
		return ok
	})
	appendByClass(func(id int64) bool {
		_, ok := supersededIDs[id]
		return ok
	})
	appendByClass(func(id int64) bool {
		_, member := memberIDs[id]
		_, superseded := supersededIDs[id]
		return !member && !superseded
	})

	actions := make([]metastore.UpdateAction, 0, len(updatePack.Segments)+len(groupActions))
	// C13: ALIVE group actions (STAGED creation / READY transition) come FIRST,
	// before the member actions. In the chunked-fallback flush the group record
	// must land before its staged members, so a crash can leave at worst an
	// orphan group (recoverable as FAILED), never invisible members with no
	// owner.
	for _, action := range groupActions {
		entry, ok := action.Entry.(*model.SegmentChangeGroup)
		if !ok || action.Type != metastore.ActionUpdate || entry == nil || entry.IsTerminal() {
			continue
		}
		actions = append(actions, action)
	}
	for _, segment := range orderedSegments {
		var binlogs []metastore.BinlogsIncrement
		if inc, ok := updatePack.Increments[segment.GetID()]; ok {
			binlogs = []metastore.BinlogsIncrement{inc}
		}
		actions = append(actions, metastore.UpdateAction{
			Type:  metastore.ActionUpdate,
			Entry: metastore.SegmentEntry{Segment: segment.SegmentInfo, Binlogs: binlogs, AlterEncoding: true},
		})
	}
	var publishedStats []*datapb.PartitionStatsInfo
	for _, action := range groupActions {
		entry, ok := action.Entry.(*model.SegmentChangeGroup)
		if ok && entry != nil && entry.State == model.SegmentChangeStateCommitted && entry.PartitionStats != nil {
			info := entry.Clone().PartitionStats
			info.SegmentIDs = nil
			for _, id := range entry.NewSegmentIDs {
				if seg := updatePack.Segments[id]; seg != nil && !isEmptySegmentChangeOutput(seg) {
					info.SegmentIDs = append(info.SegmentIDs, id)
				}
			}
			publishedStats = append(publishedStats, info)
		}
	}
	if len(publishedStats) > 0 {
		if m.PartitionStats == nil {
			return merr.WrapErrServiceInternalMsg("partition stats metadata is unavailable for segment change publication")
		}
		m.PartitionStats.Lock()
		defer m.PartitionStats.Unlock()
		for _, info := range publishedStats {
			actions = append(actions, metastore.AddPartitionStats(info), metastore.SavePartitionStatsVersion(info.GetCollectionID(), info.GetPartitionID(), info.GetVChannel(), info.GetVersion()))
		}
	}
	// The DataView snapshot action is commit-marked (see kv_catalog.update.go):
	// on the over-limit fallback it lands in the last txn of this Update,
	// after every member/superseded op.
	if dataView != nil {
		actions = append(actions, metastore.SaveDataView(dataView))
	}
	var applyLedgerFns []func()
	var lockedDeltaScopes []*clusteringpb.ClusterScope
	var committedGroups []*model.SegmentChangeGroup
	for _, action := range groupActions {
		entry, ok := action.Entry.(*model.SegmentChangeGroup)
		if !ok || action.Type != metastore.ActionUpdate || entry == nil || entry.State != model.SegmentChangeStateCommitted {
			continue
		}
		if entry.SourceJobID > 0 {
			committedGroups = append(committedGroups, entry)
		}
		if entry.ClusterDelta != nil && entry.ClusterDelta.Scope != nil {
			unlockLedger := m.DeltaLedger().LockScope(entry.ClusterDelta.Scope)
			defer unlockLedger()
			if syncErr := m.DeltaLedger().EnsureScopeSyncedLocked(ctx, m.Catalog, entry.ClusterDelta.Scope); syncErr != nil {
				return syncErr
			}
			alreadyInView, recErr := m.recoveryGroupAlreadyInPersistedDataView(ctx, recovery, entry)
			if recErr != nil {
				return recErr
			}
			if !alreadyInView {
				activeFloorVer, floorErr := m.resolveGroupClusterLedgerFloor(ctx, dataView, recovery, entry)
				if floorErr != nil {
					return floorErr
				}
				ledgerAction, hasAction, applyFn := m.DeltaLedger().PrepareCommit(
					entry.ClusterDelta.Scope,
					activeFloorVer,
					entry.GroupID,
					entry.ClusterDelta,
				)
				if hasAction {
					actions = append(actions, ledgerAction)
					applyLedgerFns = append(applyLedgerFns, applyFn)
					lockedDeltaScopes = append(lockedDeltaScopes, entry.ClusterDelta.Scope)
				}
			}
		}
	}
	// TERMINAL group actions (COMMITTED publish / FAILED / ABORTED) and group
	// deletes are the visibility marker of the whole write: they go in a
	// second Update, after the first one landed. A crash between the two
	// leaves an alive group whose members and DataView already landed; the
	// reconciler completes it (a READY group with visible members is an
	// interrupted publish).
	var final []metastore.UpdateAction
	for _, action := range groupActions {
		entry, ok := action.Entry.(*model.SegmentChangeGroup)
		if ok && action.Type == metastore.ActionUpdate && entry != nil && entry.IsTerminal() {
			final = append(final, action)
		}
	}
	for _, action := range groupActions {
		if _, ok := action.Entry.(*model.SegmentChangeGroup); ok && action.Type == metastore.ActionDelete {
			final = append(final, action)
		}
	}

	// The composite write must keep retrying: catalog.Update is an idempotent
	// overwrite of the same actions, so an in-function retry converges to a
	// durable COMMITTED group + visible members without replaying caller-side
	// effects — same as the flush semantics (UpdateSegmentsInfoAndDataView).
	// retry.Do short-circuits InputError-typed errors unless an explicit
	// RetryErr predicate is supplied, so AttemptAlways alone is not enough.
	update := func(batch []metastore.UpdateAction) error {
		if len(batch) == 0 {
			return nil
		}
		err := retry.Do(ctx, func() error {
			return m.Catalog.Update(ctx, batch...)
		}, retry.AttemptAlways(), retry.MaxSleepTime(10*time.Second),
			retry.RetryErr(func(error) bool { return true }))
		if err != nil {
			mlog.Error(ctx, "meta update: update segments info and segment change groups failed",
				mlog.Int("segments", len(updatePack.Segments)),
				mlog.Int("groupActions", len(groupActions)),
				mlog.Err(err))
		}
		return err
	}
	// Memory follows each Update as it lands, so a failure of the second one
	// leaves memory where the catalog is: an interrupted publish, as recovery
	// would load it. The MetaStore emits segment metrics as segments are
	// installed.
	if err := update(actions); err != nil {
		for _, sc := range lockedDeltaScopes {
			_ = m.DeltaLedger().ReconcileScopeFromCatalogLocked(ctx, m.Catalog, sc)
		}
		return err
	}
	for _, applyFn := range applyLedgerFns {
		applyFn()
	}
	for _, cg := range committedGroups {
		m.unregisterGroupInflight(cg)
	}
	m.publishUpdatedSegments(lo.Values(updatePack.Segments))
	for _, info := range publishedStats {
		m.PartitionStats.ApplySavedPartitionStatsLocked(info, info.GetVersion())
	}
	for _, action := range actions {
		m.applySegmentChangeGroupActionMemoryLocked(action)
	}
	if err := update(final); err != nil {
		return err
	}
	for _, action := range final {
		m.applySegmentChangeGroupActionMemoryLocked(action)
	}
	return nil
}

// applySegmentChangeGroupActionMemoryLocked folds one group action into the
// in-memory table and the staged-member reverse index. The caller holds groupMu.
func (m *Meta) applySegmentChangeGroupActionMemoryLocked(action metastore.UpdateAction) {
	entry, ok := action.Entry.(*model.SegmentChangeGroup)
	if !ok {
		return
	}
	m.ensureSegmentChangeGroupStoreLocked()
	switch action.Type {
	case metastore.ActionUpdate:
		if entry == nil {
			return
		}
		previous := m.segmentChangeGroups[entry.GroupID]
		if previous == nil || previous.PreviousGroupID != entry.PreviousGroupID {
			if previous != nil {
				m.changeGroupPredecessorReferenceLocked(previous.PreviousGroupID, -1)
			}
			m.changeGroupPredecessorReferenceLocked(entry.PreviousGroupID, 1)
		}
		m.dropGroupReferencesLocked(entry.GroupID)
		m.segmentChangeGroups[entry.GroupID] = entry.Clone()
		if !entry.IsTerminal() {
			m.groupNotifications.add(entry.GroupID)
		}
		if entry.State == model.SegmentChangeStateCommitted && m.segmentChangeSuccessors[entry.GroupID] > 0 {
			// A successor can already be READY but waiting for this commit.
			for id, successor := range m.segmentChangeGroups {
				if successor.PreviousGroupID == entry.GroupID && !successor.IsTerminal() {
					m.groupNotifications.add(id)
				}
			}
		}
		if entry.State != model.SegmentChangeStateCommitted {
			for _, id := range entry.UnpublishedSegmentIDs() {
				m.unpublishedSegmentToGroup[id] = entry.GroupID
			}
		}
		if entry.State == model.SegmentChangeStateStaged || entry.State == model.SegmentChangeStateReady {
			for _, id := range entry.NewSegmentIDs {
				m.stagedSegmentToGroup[id] = entry.GroupID
			}
			for _, id := range entry.SupersededSegmentIDs {
				// C11: skip L0-exempt superseded parents using the PERSISTED
				// decision, not a live segment-level lookup (the segment may
				// already be GC'd).
				if containsInt64(entry.SupersededL0SegmentIDs, id) {
					continue
				}
				m.supersededSegmentToGroup[id] = entry.GroupID
			}
		} else if entry.IsTerminal() {
			m.unregisterGroupInflight(entry)
		}
	case metastore.ActionDelete:
		if previous := m.segmentChangeGroups[entry.GroupID]; previous != nil {
			m.changeGroupPredecessorReferenceLocked(previous.PreviousGroupID, -1)
		}
		m.dropGroupReferencesLocked(entry.GroupID)
		delete(m.segmentChangeGroups, entry.GroupID)
	}
}

// dropGroupReferencesLocked removes every referenced segment (staged members
// and superseded parents) of a group from the reverse indexes. The caller
// holds groupMu.
func (m *Meta) dropGroupReferencesLocked(groupID int64) {
	group := m.segmentChangeGroups[groupID]
	if group == nil {
		return
	}
	for _, id := range group.NewSegmentIDs {
		if m.stagedSegmentToGroup[id] == groupID {
			delete(m.stagedSegmentToGroup, id)
		}
	}
	for _, id := range group.SupersededSegmentIDs {
		if m.supersededSegmentToGroup[id] == groupID {
			delete(m.supersededSegmentToGroup, id)
		}
	}
	for _, id := range group.UnpublishedSegmentIDs() {
		if m.unpublishedSegmentToGroup[id] == groupID {
			delete(m.unpublishedSegmentToGroup, id)
		}
	}
}

// isL0SegmentLocked reports whether segmentID exists in meta and is an L0 delta
// segment. The caller holds groupMu; the segment is read without a lock.
func (m *Meta) isL0SegmentLocked(segmentID int64) bool {
	segment := m.Segments.GetSegment(segmentID)
	return segment != nil && segment.GetLevel() == datapb.SegmentLevel_L0
}

// isSupersededExemptLocked reports whether a superseded parent is exempt from
// the anti-duplication invariant: it is either an L0 delta segment in live meta
// NOW, or another ALIVE group already persisted it as L0-exempt (so the
// decision is monotonic once any owner recorded it, independent of later GC of
// the segment). The caller holds groupMu.
func (m *Meta) isSupersededExemptLocked(segmentID int64) bool {
	if m.isL0SegmentLocked(segmentID) {
		return true
	}
	for _, group := range m.segmentChangeGroups {
		if group.State != model.SegmentChangeStateStaged && group.State != model.SegmentChangeStateReady {
			continue
		}
		for _, exemptID := range group.SupersededL0SegmentIDs {
			if exemptID == segmentID {
				return true
			}
		}
	}
	return false
}

// stampSupersededL0ExemptionsLocked computes and records which superseded
// parents are exempt from the anti-duplication invariant, persisting the
// decision on the group (C11): recovery must not re-derive the exemption from
// live SegmentMeta, or a GC'd L0 parent would flip identical persisted bytes
// into a startup conflict. The caller holds groupMu; group is mutated in place.
func (m *Meta) stampSupersededL0ExemptionsLocked(group *model.SegmentChangeGroup) {
	group.SupersededL0SegmentIDs = group.SupersededL0SegmentIDs[:0]
	for _, id := range group.SupersededSegmentIDs {
		if m.isSupersededExemptLocked(id) {
			group.SupersededL0SegmentIDs = append(group.SupersededL0SegmentIDs, id)
		}
	}
}

// ensureSegmentChangeGroupStoreLocked lazily initializes the group table for a
// `meta` constructed directly (unit tests) rather than via newMeta. The caller
// holds groupMu.
func (m *Meta) ensureSegmentChangeGroupStoreLocked() {
	if m.segmentChangeGroups == nil {
		m.segmentChangeGroups = make(map[int64]*model.SegmentChangeGroup)
	}
	if m.stagedSegmentToGroup == nil {
		m.stagedSegmentToGroup = make(map[int64]int64)
	}
	if m.supersededSegmentToGroup == nil {
		m.supersededSegmentToGroup = make(map[int64]int64)
	}
	if m.unpublishedSegmentToGroup == nil {
		m.unpublishedSegmentToGroup = make(map[int64]int64)
		for _, g := range m.segmentChangeGroups {
			if g != nil && g.State != model.SegmentChangeStateCommitted {
				for _, id := range g.UnpublishedSegmentIDs() {
					m.unpublishedSegmentToGroup[id] = g.GroupID
				}
			}
		}
	}
	if m.segmentChangeSuccessors == nil {
		m.rebuildSegmentChangeSuccessorsLocked()
	}
}

func validateSegmentChangePredecessor(group, previous *model.SegmentChangeGroup) error {
	if group.PreviousGroupID == 0 {
		return nil
	}
	if previous == nil || previous.CollectionID != group.CollectionID || previous.Source != group.Source ||
		previous.SourceJobID != group.SourceJobID || previous.VChannel != group.VChannel ||
		previous.SubgroupOrdinal+1 != group.SubgroupOrdinal {
		return merr.WrapErrDataIntegrityMsg("segment change subgroup %d has missing or invalid predecessor %d", group.GroupID, group.PreviousGroupID)
	}
	return nil
}

// The predecessor index includes terminal successors: deleting a predecessor
// while even a COMMITTED successor remains makes startup's chain validation
// reject the persisted group table.
func (m *Meta) rebuildSegmentChangeSuccessorsLocked() {
	m.segmentChangeSuccessors = make(map[int64]int)
	m.unpublishedSegmentToGroup = make(map[int64]int64)
	for _, group := range m.segmentChangeGroups {
		if group == nil {
			continue
		}
		m.changeGroupPredecessorReferenceLocked(group.PreviousGroupID, 1)
		if group.State != model.SegmentChangeStateCommitted {
			for _, id := range group.UnpublishedSegmentIDs() {
				m.unpublishedSegmentToGroup[id] = group.GroupID
			}
		}
	}
}

func (m *Meta) changeGroupPredecessorReferenceLocked(previousGroupID int64, delta int) {
	if previousGroupID == 0 {
		return
	}
	count := m.segmentChangeSuccessors[previousGroupID] + delta
	if count == 0 {
		delete(m.segmentChangeSuccessors, previousGroupID)
	} else {
		m.segmentChangeSuccessors[previousGroupID] = count
	}
}

func (m *Meta) unregisterGroupInflight(g *model.SegmentChangeGroup) {
	if m == nil || g == nil || g.SourceJobID <= 0 {
		return
	}
	if g.HasCluster() && g.Cluster.Scope() != nil {
		m.DeltaLedger().UnregisterInflight(g.Cluster.Scope(), g.SourceJobID)
	}
	if g.ClusterDelta != nil && g.ClusterDelta.Scope != nil {
		m.DeltaLedger().UnregisterInflight(g.ClusterDelta.Scope, g.SourceJobID)
	}
	m.DeltaLedger().UnregisterTaskEverywhere(g.SourceJobID)
}

func (m *Meta) resolveGroupClusterLedgerFloor(ctx context.Context, dataView *viewpb.DataViewOfCollection, recovery bool, g *model.SegmentChangeGroup) (int64, error) {
	if g == nil || g.ClusterDelta == nil || g.ClusterDelta.Scope == nil {
		return 0, nil
	}
	scope := g.ClusterDelta.Scope
	baseVer := g.ClusterDelta.BaseSnapshotVersion
	expectedAnalyzeVer := g.ClusterDelta.AnalyzeVersion
	if expectedAnalyzeVer <= 0 && g.HasCluster() && g.Cluster.ExpectedSnapshot != nil {
		if av, ok := metautil.ParseClusterSnapshotRefAnalyzeVersion(g.Cluster.ExpectedSnapshot); ok {
			expectedAnalyzeVer = av
		}
	}
	if dataView != nil {
		return clusterLedgerFloorFromViewWithAnalyze(dataView, scope, baseVer, expectedAnalyzeVer), nil
	}
	if recovery {
		latest, hasViewCatalog, err := m.latestPersistedRecoveryDataView(ctx, g.CollectionID)
		if err != nil {
			return 0, err
		}
		if latest != nil {
			return clusterLedgerFloorFromViewWithAnalyze(latest, scope, baseVer, expectedAnalyzeVer), nil
		}
		if hasViewCatalog {
			return 0, nil
		}
		return 1, nil
	}
	if m.DataViewManager != nil {
		// PublishGroup returns ErrSegmentChangeGroupCollectionDropped before here if DataViews were dropped.
		return 0, nil
	}
	return 1, nil
}

func (m *Meta) latestPersistedRecoveryDataView(ctx context.Context, collectionID int64) (*viewpb.DataViewOfCollection, bool, error) {
	if isNilInterface(m.Catalog) {
		return nil, false, nil
	}
	catalog, ok := m.Catalog.(interface {
		ListClusterRecoveryDataViews(context.Context, int64) ([]*viewpb.DataViewOfCollection, error)
	})
	if !ok {
		return nil, false, nil
	}
	views, err := catalog.ListClusterRecoveryDataViews(ctx, collectionID)
	if err != nil {
		return nil, true, err
	}
	if len(views) == 0 {
		return nil, true, nil
	}
	var latest *viewpb.DataViewOfCollection
	for _, v := range views {
		if v == nil || v.GetDataVersion() == nil {
			continue
		}
		if latest == nil {
			latest = v
			continue
		}
		a, b := v.GetDataVersion(), latest.GetDataVersion()
		if a.GetStreamingVersion() > b.GetStreamingVersion() ||
			(a.GetStreamingVersion() == b.GetStreamingVersion() && a.GetCompactVersion() > b.GetCompactVersion()) {
			latest = v
		}
	}
	return latest, true, nil
}

func (m *Meta) recoveryGroupAlreadyInPersistedDataView(ctx context.Context, recovery bool, g *model.SegmentChangeGroup) (bool, error) {
	if !recovery || g == nil {
		return false, nil
	}
	latest, _, err := m.latestPersistedRecoveryDataView(ctx, g.CollectionID)
	if err != nil {
		return false, err
	}
	if latest == nil {
		return false, nil
	}
	present := make(map[int64]struct{})
	for _, shard := range latest.GetShards() {
		for _, part := range shard.GetPartitions() {
			for _, sid := range part.GetSegmentIds() {
				present[sid] = struct{}{}
			}
		}
	}
	checked := 0
	for _, id := range g.NewSegmentIDs {
		seg := m.Segments.GetSegment(id)
		if isEmptySegmentChangeOutput(seg) {
			continue
		}
		checked++
		if _, ok := present[id]; !ok {
			return false, nil
		}
	}
	for _, id := range g.SupersededSegmentIDs {
		if m.isL0SegmentLocked(id) || containsInt64(g.SupersededL0SegmentIDs, id) {
			continue
		}
		checked++
		if _, ok := present[id]; ok {
			return false, nil
		}
	}
	return checked > 0, nil
}
