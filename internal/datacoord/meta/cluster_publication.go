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
	"maps"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (m *Meta) ClusterScopeLive(scope *clusteringpb.ClusterScope) bool {
	coll := m.GetCollection(scope.GetCollectionId())
	if !clusterPartitionLive(coll, scope) {
		return false
	}
	for _, field := range coll.Schema.GetFields() {
		if field.GetFieldID() == scope.GetFieldId() && typeutil.IsVectorType(field.GetDataType()) {
			return true
		}
	}
	return false
}

// FreezeClusterInputs records selected inputs and scope L2 group boundaries
// from one pinned DataView. The coordinator persists the result with
// the attempt. Publication repeats the same check under the segment writer locks.
func (m *Meta) FreezeClusterInputs(ctx context.Context, g *model.SegmentChangeGroup) (string, error) {
	if m.DataViewManager == nil || g == nil || !g.HasCluster() {
		return "", merr.WrapErrServiceNotReadyMsg("cluster input freeze requires a group and DataView")
	}
	ref, err := m.DataViewManager.Latest(ctx, g.CollectionID)
	if err != nil {
		return "", err
	}
	if ref == nil {
		return "", ErrSegmentChangeGroupCollectionDropped
	}
	defer ref.Deref()
	scope := g.Cluster.Scope()
	part := dataview.ClusterPartition(ref.DataView(), scope)
	if part == nil || !m.ClusterScopeLive(scope) {
		return "", ErrSegmentChangeGroupCollectionDropped
	}
	var bound *clusteringpb.ClusterSnapshotRef
	for _, r := range part.GetClusterStats() {
		if proto.Equal(r.GetScope(), scope) {
			bound = r
			break
		}
	}
	if !proto.Equal(bound, g.Cluster.ExpectedSnapshot) {
		return "", merr.WrapErrDataIntegrityMsg("cluster predecessor changed before input freeze")
	}
	return m.clusterInputRevisions(g, part.GetSegmentIds(), false)
}

func (m *Meta) clusterInputRevisions(g *model.SegmentChangeGroup, ids []int64, recovery bool) (string, error) {
	return clusterInputRevisions(g, ids, func(id int64) *datapb.SegmentInfo {
		if seg := m.Segments.GetSegment(id); seg != nil {
			return seg.SegmentInfo
		}
		return nil
	}, recovery)
}

func sameClusterAttempt(current, supplied *model.SegmentChangeGroup) bool {
	if current == nil || !current.HasCluster() || !supplied.HasCluster() {
		return false
	}
	cc, sc := current.Cluster, supplied.Cluster
	return current.GroupID == supplied.GroupID && current.SourceJobID == supplied.SourceJobID && current.Source == supplied.Source &&
		cc.Attempt == sc.Attempt && cc.InputDigest == sc.InputDigest && cc.FullRetrain == sc.FullRetrain &&
		cc.Finalized == sc.Finalized && proto.Equal(cc.ExpectedSnapshot, sc.ExpectedSnapshot) &&
		proto.Equal(cc.CandidateSnapshot, sc.CandidateSnapshot) && proto.Equal(cc.PublishedSnapshot, sc.PublishedSnapshot)
}

func matchesProducerClusterReservation(current, supplied *model.SegmentChangeGroup) bool {
	if !current.HasCluster() && !supplied.HasCluster() {
		return true
	}
	if sameClusterAttempt(current, supplied) {
		return true
	}
	if !current.HasCluster() || !supplied.HasCluster() {
		return false
	}
	cc, sc := current.Cluster, supplied.Cluster
	// Recover a reservation after its worker chose R0 instead of the reserved R1.
	return sc.AwaitingOutputs && cc.CandidateSnapshot != nil && sc.CandidateSnapshot != nil &&
		current.GroupID == supplied.GroupID && current.SourceJobID == supplied.SourceJobID &&
		cc.Attempt == sc.Attempt && cc.InputDigest == sc.InputDigest &&
		proto.Equal(cc.CandidateSnapshot, sc.CandidateSnapshot) &&
		proto.Equal(cc.ExpectedSnapshot, sc.ExpectedSnapshot)
}

// Decode the chosen descriptor once outside the segment writer locks. The
// commit operator checks the actual post-write physical outputs against it.
func (m *Meta) prepareClusterPublication(ctx context.Context, g *model.SegmentChangeGroup) (UpdateOperator, error) {
	hasRows := slices.ContainsFunc(g.NewSegmentIDs, func(id int64) bool { return !isEmptySegmentChangeOutput(m.GetSegment(ctx, id)) })
	groups, err := loadClusterPublicationGroups(ctx, g, m.ChunkManager, hasRows)
	if err != nil {
		return nil, err
	}
	return func(pack *UpdateSegmentPack) bool { pack.clusterOutputGroups = groups; return true }, nil
}

func (m *Meta) validateClusterCommitLocked(g *model.SegmentChangeGroup, view *viewpb.DataViewOfCollection, pack *UpdateSegmentPack, recovery bool) error {
	if !g.HasCluster() || pack.clusterState == nil {
		return merr.WrapErrDataIntegrityMsg("cluster group %d lacks its registered attempt or prepared DataView", g.GroupID)
	}
	c := g.Cluster
	target := c.PublishedSnapshot
	scope := c.Scope()
	if !proto.Equal(c.ExpectedSnapshot, pack.clusterState.ExpectedSnapshot) || !proto.Equal(target, pack.clusterState.PublishedSnapshot) || c.Attempt <= 0 || c.InputDigest == "" {
		return merr.WrapErrDataIntegrityMsg("cluster group %d lacks its registered attempt or prepared DataView", g.GroupID)
	}
	if !m.ClusterScopeLive(scope) {
		return ErrSegmentChangeGroupCollectionDropped
	}
	if err := m.validateClusterReservationLocked(g); err != nil {
		return err
	}
	part := dataview.ClusterPartition(view, scope)
	if part == nil {
		return merr.WrapErrDataIntegrityMsg("cluster group %d target partition is absent from commit marker", g.GroupID)
	}
	if target == nil {
		if c.ExpectedSnapshot != nil || slices.ContainsFunc(part.GetClusterStats(), func(ref *clusteringpb.ClusterSnapshotRef) bool { return proto.Equal(ref.GetScope(), scope) }) {
			return merr.WrapErrDataIntegrityMsg("empty R0 cluster group %d has unexpected snapshot binding in commit marker", g.GroupID)
		}
	} else if !slices.ContainsFunc(part.GetClusterStats(), func(ref *clusteringpb.ClusterSnapshotRef) bool { return proto.Equal(ref, target) }) {
		return merr.WrapErrDataIntegrityMsg("cluster group %d target snapshot is absent from commit marker", g.GroupID)
	}
	outputs := typeutil.NewUniqueSet(g.NewSegmentIDs...)
	before := slices.Clone(g.SupersededSegmentIDs)
	var nonempty bool
	fieldID := scope.GetFieldId()
	for _, id := range g.NewSegmentIDs {
		seg := pack.Segments[id]
		if seg == nil || seg.GetCollectionID() != g.CollectionID || seg.GetPartitionID() != g.PartitionID || seg.GetInsertChannel() != g.VChannel {
			return merr.WrapErrDataIntegrityMsg("cluster group %d has missing or foreign output %d", g.GroupID, id)
		}
		if isEmptySegmentChangeOutput(seg) {
			continue
		}
		if seg.GetClusterGroupId() <= 0 || seg.GetClusterFieldId() != fieldID {
			return merr.WrapErrDataIntegrityMsg("cluster output %d must carry stats for exactly its published field", id)
		}
		if seg.GetLevel() != datapb.SegmentLevel_L2 || seg.GetClusterSnapshotVersion() <= 0 {
			return merr.WrapErrDataIntegrityMsg("cluster output %d lacks complete L2 cluster metadata", id)
		}
		if _, ok := pack.clusterOutputGroups[seg.GetClusterGroupId()]; !ok {
			return merr.WrapErrDataIntegrityMsg("cluster output %d uses group %d outside its chosen snapshot", id, seg.GetClusterGroupId())
		}
		if m.ChunkManager == nil {
			return merr.WrapErrServiceNotReadyMsg("cluster output validation requires a storage root")
		}
		if seg.GetStorageVersion() == storage.StorageV3 && seg.GetManifestPath() == "" {
			return merr.WrapErrDataIntegrityMsg("cluster output %d lacks its V3 manifest", id)
		}
		if seg.GetManifestPath() != "" {
			base, _, err := packed.UnmarshalManifestPath(seg.GetManifestPath())
			if err != nil || !SegmentBaseMatches(base, g.CollectionID, g.PartitionID, id) {
				return merr.WrapErrDataIntegrityMsg("invalid cluster output manifest for segment %d", id)
			}
			if len(seg.GetClusterStatsLogs()) > 0 {
				return merr.WrapErrDataIntegrityMsg("V3 cluster output %d must not carry catalog cluster_stats_logs", id)
			}
		} else {
			if err := clusterutil.ValidateClusterStatsLogs(fieldID, seg.GetClusterStatsLogs(), seg.GetNumOfRows()); err != nil {
				return merr.WrapErrDataIntegrity(err, "cluster output %d lacks complete L2 row stats", id)
			}
			for _, b := range seg.GetClusterStatsLogs()[0].GetBinlogs() {
				if b.GetLogPath() != "" && !metautil.MatchesClusterRowStatsPaths(m.ChunkManager.RootPath(), "", g.CollectionID, g.PartitionID, id, fieldID, []string{b.GetLogPath()}) {
					return merr.WrapErrDataIntegrityMsg("cluster output %d references foreign statistics", id)
				}
			}
		}
		nonempty = true
	}
	if nonempty && target == nil {
		return merr.WrapErrDataIntegrityMsg("nonempty cluster group %d lacks its published snapshot", g.GroupID)
	}
	if len(g.SupersededSegmentIDs) > 0 && !nonempty && !proto.Equal(c.ExpectedSnapshot, target) {
		return merr.WrapErrDataIntegrityMsg("empty cluster group %d changed its immutable snapshot", g.GroupID)
	}
	for _, id := range part.GetSegmentIds() {
		if !outputs.Contain(id) {
			if seg := pack.Segments[id]; seg != nil && seg.GetLevel() == datapb.SegmentLevel_L2 && seg.GetClusterFieldId() == fieldID && len(pack.clusterOutputGroups) > 0 {
				if _, ok := pack.clusterOutputGroups[seg.GetClusterGroupId()]; !ok {
					return merr.WrapErrDataIntegrityMsg("cluster group %d left segment %d with group %d outside target snapshot", g.GroupID, id, seg.GetClusterGroupId())
				}
			}
			before = append(before, id)
		}
	}
	revisions, err := m.clusterInputRevisions(g, before, recovery)
	if err != nil {
		return err
	}
	if c.InputDigest != revisions {
		return merr.WrapErrDataIntegrityMsg("cluster plan %d frozen inputs or L2 group boundaries changed", g.SourceJobID)
	}
	return nil
}

// ProtectClusterPublicationSegments adds the active attempts' private sort
// inputs, registered outputs and superseded parents to the GC sweep's retained IDs.
func (m *Meta) ProtectClusterPublicationSegments(protected map[int64]struct{}) {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	for _, g := range m.segmentChangeGroups {
		if !g.HasCluster() || g.IsTerminal() {
			continue
		}
		for _, id := range append(segmentChangeGroupSegmentIDs(g), g.ClusterOwnedOutputIDs()...) {
			protected[id] = struct{}{}
		}
	}
}

// ClusterOutputReserved is also true between registering the attempt and
// receiving its final SegmentInfo. The orphan scanner must check this claim
// again when a queued object deletion starts.
func (m *Meta) ClusterOutputReserved(id int64) bool {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	g := m.segmentChangeGroups[m.stagedSegmentToGroup[id]]
	if g != nil && g.HasCluster() {
		return true
	}
	_, pending := m.clusterPendingSortOutputs[id]
	return pending
}

func (m *Meta) indexPendingClusterSortsLocked(g *model.SegmentChangeGroup) {
	if g.IsTerminal() || !g.HasCluster() || len(g.Cluster.PendingSorts) == 0 {
		return
	}
	if m.clusterPendingSortOutputs == nil {
		m.clusterPendingSortOutputs = make(map[int64]struct{})
	}
	for _, job := range g.Cluster.PendingSorts {
		m.clusterPendingSortOutputs[job.OutputSegmentID] = struct{}{}
	}
}

// A version proposed by a failed attempt remains owned by that attempt.
// Keeping the reservation prevents a delayed upload from replacing a winning head.
func clusterCandidate(g *model.SegmentChangeGroup) *clusteringpb.ClusterSnapshotRef {
	if !g.HasCluster() {
		return nil
	}
	if g.Cluster.CandidateSnapshot != nil {
		return g.Cluster.CandidateSnapshot
	}
	return g.Cluster.PublishedSnapshot
}

// A terminal receipt still fences every segment path its workers could write.
func (m *Meta) checkClusterOutputIDsLocked(ids []int64) error {
	for _, id := range ids {
		if _, owned := m.clusterOutputOwners[id]; owned {
			return merr.WrapErrDataIntegrityMsg("cluster output %d was already allocated", id)
		}
	}
	return nil
}

func (m *Meta) indexClusterOutputsLocked(groupID int64, ids []int64) {
	if len(ids) == 0 {
		return
	}
	if m.clusterOutputOwners == nil {
		m.clusterOutputOwners = make(map[int64]int64)
	}
	for _, id := range ids {
		if owner, exists := m.clusterOutputOwners[id]; exists && owner != groupID {
			m.clusterOutputOwners[id] = -1 // Ambiguous historical ID remains fenced.
		} else {
			m.clusterOutputOwners[id] = groupID
		}
	}
}

func (m *Meta) validateClusterReservationLocked(g *model.SegmentChangeGroup) error {
	if m.segmentChangeGroups[g.GroupID] == nil {
		for _, id := range g.NewSegmentIDs {
			if m.Segments.GetSegment(id) != nil {
				return merr.WrapErrDataIntegrityMsg("cluster reservation must precede segment %d", id)
			}
		}
		if err := m.checkClusterOutputIDsLocked(g.NewSegmentIDs); err != nil {
			return err
		}
	}
	candidate := clusterCandidate(g)
	reserveVersion := !proto.Equal(candidate, g.Cluster.ExpectedSnapshot)
	for _, other := range m.segmentChangeGroups {
		if other.GroupID == g.GroupID || !other.HasCluster() {
			continue
		}
		if other.SourceJobID == g.SourceJobID && (other.State == model.SegmentChangeStateCommitted || !other.IsTerminal() || other.Cluster.Attempt >= g.Cluster.Attempt) {
			return merr.WrapErrDataIntegrityMsg("cluster plan %d is already owned by group %d", g.SourceJobID, other.GroupID)
		}
		if !other.IsTerminal() && other.PartitionID == g.PartitionID && other.VChannel == g.VChannel {
			return merr.WrapErrCompactionPlanConflict("another cluster producer owns this partition and channel")
		}
		used := clusterCandidate(other)
		if reserveVersion && used.GetVersion() == candidate.GetVersion() && proto.Equal(used.GetScope(), candidate.GetScope()) {
			return merr.WrapErrDataIntegrityMsg("cluster candidate version %d was already reserved", candidate.GetVersion())
		}
	}
	return nil
}

// MaterializeClusterAttempt stages the producer outputs once. Sort can now rewrite them.
// The complete result is sealed before its first catalog chunk, then replayed
// idempotently until every private segment and the materialized group are durable.
func (m *Meta) MaterializeClusterAttempt(ctx context.Context, reservation *model.SegmentChangeGroup, outputs []*SegmentInfo) (*model.SegmentChangeGroup, error) {
	return m.MaterializeClusterAttemptWithWorkerDecision(ctx, reservation, outputs, "", false, nil)
}

func (m *Meta) MaterializeClusterAttemptWithDrift(ctx context.Context, reservation *model.SegmentChangeGroup, outputs []*SegmentInfo, driftPartialPath string) (*model.SegmentChangeGroup, error) {
	return m.MaterializeClusterAttemptWithWorkerDecision(ctx, reservation, outputs, driftPartialPath, false, nil)
}

func (m *Meta) MaterializeClusterAttemptWithWorkerDecision(
	ctx context.Context,
	reservation *model.SegmentChangeGroup,
	outputs []*SegmentInfo,
	driftPartialPath string,
	snapshotDecided bool,
	decidedSnapshot *clusteringpb.ClusterSnapshotRef,
) (*model.SegmentChangeGroup, error) {
	if reservation == nil || !reservation.HasCluster() || reservation.Cluster.CandidateSnapshot == nil {
		return nil, merr.WrapErrDataIntegrityMsg("missing cluster reservation")
	}
	if snapshotDecided && !proto.Equal(decidedSnapshot, reservation.Cluster.CandidateSnapshot) && !proto.Equal(decidedSnapshot, reservation.Cluster.ExpectedSnapshot) {
		return nil, merr.WrapErrDataIntegrityMsg("worker selected an unreserved cluster snapshot for plan %d", reservation.SourceJobID)
	}
	if !snapshotDecided && decidedSnapshot != nil {
		return nil, merr.WrapErrDataIntegrityMsg("worker passed undecided cluster snapshot for plan %d", reservation.SourceJobID)
	}
	records := make([]*datapb.SegmentInfo, 0, len(outputs))
	ids := make([]int64, 0, len(outputs))
	for _, output := range outputs {
		if output == nil {
			return nil, merr.WrapErrDataIntegrityMsg("nil output in cluster plan %d", reservation.SourceJobID)
		}
		records = append(records, output.SegmentInfo)
		ids = append(ids, output.GetID())
	}
	digest, err := clusterMaterializationDigest(records)
	if err != nil {
		return nil, err
	}
	slices.Sort(ids)
	defer m.LockSegments(append(segmentChangeGroupSegmentIDs(reservation), ids...)...)()
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	current := m.segmentChangeGroups[reservation.GroupID]
	if !ownsClusterReservation(current, reservation) {
		return nil, merr.WrapErrDataIntegrityMsg("cluster attempt does not own group %d", reservation.GroupID)
	}
	if current.Cluster.OutputDigest != "" && current.Cluster.OutputDigest != digest {
		return nil, merr.WrapErrDataIntegrityMsg("cluster group %d already registered a different output result", current.GroupID)
	}
	if !current.Cluster.AwaitingOutputs {
		if (current.State == model.SegmentChangeStateStaged || current.State == model.SegmentChangeStateReady || current.State == model.SegmentChangeStateCommitted) &&
			current.Cluster.OutputDigest == digest &&
			(!snapshotDecided || (current.Cluster.SnapshotDecided && proto.Equal(current.Cluster.DecidedSnapshot, decidedSnapshot))) {
			return current.Clone(), nil
		}
		return nil, merr.WrapErrDataIntegrityMsg("cluster attempt %d was already materialized or retired", current.Cluster.Attempt)
	}
	if current.State != model.SegmentChangeStateStaged || !m.ClusterScopeLive(current.Cluster.CandidateSnapshot.GetScope()) {
		return nil, merr.WrapErrDataIntegrityMsg("cluster attempt cannot materialize dropped scope")
	}
	reserved := typeutil.NewUniqueSet(current.NewSegmentIDs...)
	for _, output := range outputs {
		id := output.GetID()
		if !reserved.Contain(id) || m.stagedSegmentToGroup[id] != current.GroupID || output.GetCollectionID() != current.CollectionID ||
			output.GetPartitionID() != current.PartitionID || output.GetInsertChannel() != current.VChannel || output.GetLevel() != datapb.SegmentLevel_L2 {
			return nil, merr.WrapErrDataIntegrityMsg("cluster attempt supplied foreign or unreserved output %d", id)
		}
		if stored := m.Segments.GetSegment(id); stored != nil && (!stored.GetIsInvisible() || stored.GetCollectionID() != current.CollectionID ||
			stored.GetPartitionID() != current.PartitionID || stored.GetInsertChannel() != current.VChannel || stored.GetLevel() != datapb.SegmentLevel_L2) {
			return nil, merr.WrapErrDataIntegrityMsg("cluster attempt cannot overwrite visible or foreign output %d", id)
		}
	}
	if current.Cluster.OutputDigest == "" {
		// Existing private metadata without a prior bound result cannot prove
		// the original member set (including not-yet-written chunks).
		for _, id := range current.NewSegmentIDs {
			if m.Segments.GetSegment(id) != nil {
				return nil, merr.WrapErrDataIntegrityMsg("cluster output %d predates its materialization intent", id)
			}
		}
		catalog, ok := m.Catalog.(interface {
			BindClusterMaterialization(context.Context, int64, int64, int64, string) error
		})
		if !ok {
			return nil, merr.Wrap(merr.ErrServiceUnimplemented, "catalog cannot bind cluster output intent")
		}
		if err := catalog.BindClusterMaterialization(ctx, current.CollectionID, current.GroupID, current.Cluster.Attempt, digest); err != nil {
			return nil, err
		}
		current = current.Clone()
		current.Cluster.OutputDigest = digest
		m.segmentChangeGroups[current.GroupID] = current
	}
	final := current.Clone()
	final.Cluster.AwaitingOutputs = false
	if driftPartialPath != "" {
		if final.Cluster.DriftPartialPath != "" && final.Cluster.DriftPartialPath != driftPartialPath {
			return nil, merr.WrapErrDataIntegrityMsg("cluster group %d replay changed its drift partial path", current.GroupID)
		}
		final.Cluster.DriftPartialPath = driftPartialPath
	}
	if snapshotDecided {
		final.Cluster.SnapshotDecided = true
		if decidedSnapshot != nil {
			final.Cluster.DecidedSnapshot = proto.Clone(decidedSnapshot).(*clusteringpb.ClusterSnapshotRef)
		} else {
			final.Cluster.DecidedSnapshot = nil
		}
	}
	actual := typeutil.NewUniqueSet(ids...)
	for _, id := range current.NewSegmentIDs {
		if !actual.Contain(id) {
			final.Cluster.UnusedOutputIDs = append(final.Cluster.UnusedOutputIDs, id)
		}
	}
	final.InitialSegmentIDs, final.NewSegmentIDs = slices.Clone(ids), ids
	if err := final.Validate(); err != nil {
		return nil, err
	}
	stage := func(pack *UpdateSegmentPack) bool {
		for _, output := range outputs {
			id := output.GetID()
			segment := output.Clone()
			segment.IsInvisible = true
			// A previous catalog chunk may have stored only the segment header
			// or a subset of its binlogs. Reissue the entire bound output.
			pack.Segments[id] = segment
			pack.Increments[id] = metastore.BinlogsIncrement{Segment: segment.SegmentInfo}
		}
		return true
	}
	if err := m.updateSegmentsInfoAndChangeGroupsLocked(ctx, nil, nil, stage); err != nil {
		return nil, err
	}
	if err := m.updateSegmentsInfoAndChangeGroupsMaterializedLocked(ctx, nil, []metastore.UpdateAction{metastore.SaveSegmentChangeGroup(final)}, final); err != nil {
		return nil, err
	}
	return final.Clone(), nil
}

func ownsClusterReservation(current, reservation *model.SegmentChangeGroup) bool {
	if current == nil || !current.HasCluster() || !reservation.HasCluster() {
		return false
	}
	cc, rc := current.Cluster, reservation.Cluster
	return cc.Attempt == rc.Attempt && current.SourceJobID == reservation.SourceJobID &&
		cc.InputDigest == rc.InputDigest && proto.Equal(cc.CandidateSnapshot, rc.CandidateSnapshot) &&
		proto.Equal(cc.ExpectedSnapshot, rc.ExpectedSnapshot) && current.CollectionID == reservation.CollectionID &&
		current.PartitionID == reservation.PartitionID && current.Source == reservation.Source && current.VChannel == reservation.VChannel
}

// FinalizeClusterAttempt seals the producer's choice against the exact physical
// members it inspected after the last filtering Sort. Replay returns that choice.
func (m *Meta) FinalizeClusterAttempt(ctx context.Context, observed *model.SegmentChangeGroup, chosen *clusteringpb.ClusterSnapshotRef) (*model.SegmentChangeGroup, error) {
	if observed == nil || !observed.HasCluster() || observed.Cluster.CandidateSnapshot == nil || (chosen == nil && observed.Cluster.ExpectedSnapshot != nil) {
		return nil, merr.WrapErrDataIntegrityMsg("missing cluster attempt or selected snapshot")
	}
	defer m.LockSegments(segmentChangeGroupSegmentIDs(observed)...)()
	m.groupMu.Lock()
	defer m.groupMu.Unlock()
	current := m.segmentChangeGroups[observed.GroupID]
	if !ownsClusterReservation(current, observed) || observed.Cluster.AwaitingOutputs || current.Cluster.AwaitingOutputs ||
		!segmentIDSetEqual(observed.NewSegmentIDs, current.NewSegmentIDs) || !maps.Equal(observed.SortJobs, current.SortJobs) {
		return nil, merr.WrapErrDataIntegrityMsg("cluster group %d physical outputs changed before finalization", observed.GroupID)
	}
	if current.State == model.SegmentChangeStateFailed || current.State == model.SegmentChangeStateAborted {
		return nil, merr.WrapErrDataIntegrityMsg("cannot finalize retired cluster group %d", observed.GroupID)
	}
	if current.Cluster.Finalized {
		if proto.Equal(chosen, current.Cluster.PublishedSnapshot) {
			return current.Clone(), nil
		}
		return nil, merr.WrapErrDataIntegrityMsg("cluster group %d already selected its snapshot", observed.GroupID)
	}
	expected := current.Cluster.ExpectedSnapshot
	if current.State != model.SegmentChangeStateStaged || !m.ClusterScopeLive(current.Cluster.CandidateSnapshot.GetScope()) ||
		(!proto.Equal(chosen, current.Cluster.CandidateSnapshot) && !proto.Equal(chosen, expected)) || len(current.Cluster.PendingSorts) != 0 {
		return nil, merr.WrapErrDataIntegrityMsg("cluster group %d cannot finalize this snapshot", observed.GroupID)
	}
	requireSorted := current.RequiresSort(EnableSortCompaction())
	nonempty := false
	for _, id := range current.NewSegmentIDs {
		seg := m.Segments.GetSegment(id)
		if isEmptySegmentChangeOutput(seg) {
			continue
		}
		if seg == nil || !seg.GetIsInvisible() || !IsFlushState(seg.GetState()) || (requireSorted && !seg.GetIsSorted() && !seg.GetIsSortedByNamespace()) {
			return nil, merr.WrapErrDataIntegrityMsg("cluster output %d has not finished sorting", id)
		}
		nonempty = true
	}
	if nonempty && chosen == nil {
		return nil, merr.WrapErrDataIntegrityMsg("nonempty cluster group %d requires a published snapshot", current.GroupID)
	}
	if len(current.SupersededSegmentIDs) > 0 && !nonempty && !proto.Equal(chosen, expected) {
		return nil, merr.WrapErrDataIntegrityMsg("empty cluster group %d must preserve the expected snapshot", current.GroupID)
	}
	final := current.Clone()
	final.Cluster.Finalized = true
	if chosen != nil {
		final.Cluster.PublishedSnapshot = proto.Clone(chosen).(*clusteringpb.ClusterSnapshotRef)
	} else {
		final.Cluster.PublishedSnapshot = nil
	}
	if err := m.updateSegmentsInfoAndChangeGroupsMaterializedLocked(ctx, nil, []metastore.UpdateAction{metastore.SaveSegmentChangeGroup(final)}, final); err != nil {
		return nil, err
	}
	return final.Clone(), nil
}

func clusterPartitionLive(coll *CollectionInfo, scope *clusteringpb.ClusterScope) bool {
	return coll.IsCreated() && slices.Contains(coll.Partitions, scope.GetPartitionId()) && slices.Contains(coll.VChannelNames, scope.GetChannel())
}
