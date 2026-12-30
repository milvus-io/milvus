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

package model

import (
	"fmt"
	"maps"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// SegmentChangeState is the lifecycle state of a SegmentChangeGroup.
//
// The group is the atomic publication unit of batch segment changes (import,
// mix/sort/clustering/forcemerge compaction, copy, external refresh, CDC): its
// members are staged in meta but invisible to every view until the whole group
// is atomically published into a DataView snapshot. See
// docs/design-docs/design_docs/20260909-datacoord-segment-change-staging-design.md.
type SegmentChangeState int32

const (
	// SegmentChangeStateStaged: members are in meta, async post-processing
	// (sort/stats/index) is running, invisible to views.
	SegmentChangeStateStaged SegmentChangeState = iota
	// SegmentChangeStateReady: all members passed the readiness predicate,
	// waiting for the atomic publish.
	SegmentChangeStateReady
	// SegmentChangeStateCommitted: members were atomically published into a
	// DataView snapshot (compact_version +1) and are visible.
	SegmentChangeStateCommitted
	// SegmentChangeStateFailed: a member's post-processing failed terminally;
	// members are reclaimed, superseded parents stay visible.
	SegmentChangeStateFailed
	// SegmentChangeStateAborted: timeout / external drop / collection drop;
	// members are reclaimed.
	SegmentChangeStateAborted
)

func (s SegmentChangeState) String() string {
	switch s {
	case SegmentChangeStateStaged:
		return "Staged"
	case SegmentChangeStateReady:
		return "Ready"
	case SegmentChangeStateCommitted:
		return "Committed"
	case SegmentChangeStateFailed:
		return "Failed"
	case SegmentChangeStateAborted:
		return "Aborted"
	default:
		return fmt.Sprintf("SegmentChangeState(%d)", int32(s))
	}
}

// SegmentChangeSource identifies which batch pipeline produced the group.
type SegmentChangeSource int32

const (
	SegmentChangeSourceImportJob SegmentChangeSource = iota + 1
	SegmentChangeSourceSortCompaction
	SegmentChangeSourceMixCompaction
	SegmentChangeSourceClustering
	SegmentChangeSourceForceMerge
	SegmentChangeSourceStorageVersion
	SegmentChangeSourceBumpSchema
	SegmentChangeSourceCopySegment
	SegmentChangeSourceExternalRefresh
	SegmentChangeSourceCDCReplicated
	SegmentChangeSourceClusterShuffle
	SegmentChangeSourceClusterStatsInit
	SegmentChangeSourceClusterStatsRefresh
)

// PreservesLogicalData reports whether publication only replaces the physical layout.
func (s SegmentChangeSource) PreservesLogicalData() bool {
	switch s {
	case SegmentChangeSourceSortCompaction,
		SegmentChangeSourceMixCompaction,
		SegmentChangeSourceClustering,
		SegmentChangeSourceForceMerge,
		SegmentChangeSourceStorageVersion,
		SegmentChangeSourceClusterShuffle:
		return true
	default:
		return false
	}
}

func (s SegmentChangeSource) String() string {
	switch s {
	case SegmentChangeSourceImportJob:
		return "ImportJob"
	case SegmentChangeSourceSortCompaction:
		return "SortCompaction"
	case SegmentChangeSourceMixCompaction:
		return "MixCompaction"
	case SegmentChangeSourceClustering:
		return "Clustering"
	case SegmentChangeSourceForceMerge:
		return "ForceMerge"
	case SegmentChangeSourceStorageVersion:
		return "StorageVersion"
	case SegmentChangeSourceBumpSchema:
		return "BumpSchema"
	case SegmentChangeSourceCopySegment:
		return "CopySegment"
	case SegmentChangeSourceExternalRefresh:
		return "ExternalRefresh"
	case SegmentChangeSourceCDCReplicated:
		return "CDCReplicated"
	case SegmentChangeSourceClusterShuffle:
		return "ClusterShuffle"
	case SegmentChangeSourceClusterStatsInit:
		return "ClusterStatsInit"
	case SegmentChangeSourceClusterStatsRefresh:
		return "ClusterStatsRefresh"
	default:
		return fmt.Sprintf("SegmentChangeSource(%d)", int32(s))
	}
}

// ClusterChangeState unifies Cluster Index snapshot publication (Init / Refresh),
// ClusterShuffle publication fence state, and inline ClusterDeltaLedger commit fields
// in a single flat persisted structure.
type ClusterChangeState struct {
	ClusterScope        *clusteringpb.ClusterScope       `json:"scope,omitempty"`
	BaseSnapshotVersion int64                            `json:"baseSnapshotVersion,omitempty"`
	AnalyzeVersion      int64                            `json:"analyzeVersion,omitempty"`
	ExpectedSnapshot    *clusteringpb.ClusterSnapshotRef `json:"expectedSnapshot,omitempty"`
	PublishedSnapshot   *clusteringpb.ClusterSnapshotRef `json:"publishedSnapshot,omitempty"`
	SpecialGroupID      int64                            `json:"specialGroupId,omitempty"`
	RepairGroupIDs      []int64                          `json:"repairGroupIds,omitempty"`
	InitSegmentIDs      []int64                          `json:"initSegmentIds,omitempty"`
	DeltaLogID          int64                            `json:"deltaLogId,omitempty"`
	GroupRowDeltas      map[int64]int64                  `json:"groupRowDeltas,omitempty"`
	ChangedRows         int64                            `json:"changedRows,omitempty"`
}

func (c *ClusterChangeState) HasDelta() bool {
	return c != nil && (c.DeltaLogID > 0 || len(c.GroupRowDeltas) > 0 || c.ChangedRows > 0)
}

func (c *ClusterChangeState) Scope() *clusteringpb.ClusterScope {
	if c == nil {
		return nil
	}
	if s := c.PublishedSnapshot.GetScope(); s != nil {
		return s
	}
	if s := c.ExpectedSnapshot.GetScope(); s != nil {
		return s
	}
	return c.ClusterScope
}

func (c *ClusterChangeState) EffectiveBaseVersion() int64 {
	if c == nil {
		return 0
	}
	return c.BaseSnapshotVersion
}

func (c *ClusterChangeState) EffectiveAnalyzeVersion() int64 {
	if c == nil {
		return 0
	}
	if c.AnalyzeVersion > 0 {
		return c.AnalyzeVersion
	}
	if c.PublishedSnapshot != nil {
		if av, ok := metautil.ParseClusterSnapshotRefAnalyzeVersion(c.PublishedSnapshot); ok {
			return av
		}
	}
	if c.ExpectedSnapshot != nil {
		if av, ok := metautil.ParseClusterSnapshotRefAnalyzeVersion(c.ExpectedSnapshot); ok {
			return av
		}
	}
	return 0
}

func (c *ClusterChangeState) Clone() *ClusterChangeState {
	if c == nil {
		return nil
	}
	out := *c
	if c.ClusterScope != nil {
		out.ClusterScope = proto.Clone(c.ClusterScope).(*clusteringpb.ClusterScope)
	}
	if c.ExpectedSnapshot != nil {
		out.ExpectedSnapshot = proto.Clone(c.ExpectedSnapshot).(*clusteringpb.ClusterSnapshotRef)
	}
	if c.PublishedSnapshot != nil {
		out.PublishedSnapshot = proto.Clone(c.PublishedSnapshot).(*clusteringpb.ClusterSnapshotRef)
	}
	out.RepairGroupIDs = slices.Clone(c.RepairGroupIDs)
	out.InitSegmentIDs = slices.Clone(c.InitSegmentIDs)
	out.GroupRowDeltas = maps.Clone(c.GroupRowDeltas)
	return &out
}

// SegmentChangeGroup is one atomic publication unit of batch segment changes.
//
// This is a self-contained Go model (JSON-serialized under
// coord/segchange/{collectionID}/{groupID}); it mirrors the fields of the
// design's proposed datapb.SegmentChangeGroup and is intended to be replaced by
// that proto message once it lands, keeping the catalog/meta API stable.
type SegmentChangeGroup struct {
	GroupID      int64               `json:"groupID"`
	Source       SegmentChangeSource `json:"source"`
	CollectionID int64               `json:"collectionID"`
	PartitionID  int64               `json:"partitionID"` // 0 = cross-partition (import usually)
	SourceJobID  int64               `json:"sourceJobID"` // import jobID / compaction planID / copy taskID
	State        SegmentChangeState  `json:"state"`
	// NewSegmentIDs are the current staged outputs. Finalized zero-row
	// outputs are retired instead of published. Empty is valid for a change
	// with no outputs, including a parent-retirement-only compaction.
	NewSegmentIDs []int64 `json:"newSegmentIds"`
	// InitialSegmentIDs preserve the producer result identity when a STAGED
	// member is materialized by sort compaction. Only the coordinator's sort
	// completion path may replace NewSegmentIDs, recording the durable lineage.
	InitialSegmentIDs []int64                        `json:"initialSegmentIds,omitempty"`
	SortJobs          map[int64]SegmentChangeSortJob `json:"sortJobs,omitempty"`
	Cluster           *ClusterChangeState            `json:"cluster,omitempty"`
	// Publication side effects belong to the group, so restart can finish them
	// without reconstructing a producer task or exposing the segments first.
	PartitionStats *datapb.PartitionStatsInfo `json:"partitionStats,omitempty"`
	VChannel       string                     `json:"vchannel,omitempty"`
	// File-copy workers preserve the source row/delete timeline. Visibility is
	// committed through the group/DataView; retimestamping those rows would
	// suppress copied historical deletes. Sort normalization still sets zero.
	PreserveMemberTimestamps bool `json:"preserveMemberTimestamps,omitempty"`
	// Import groups may be prepared before WAL commit. They cannot publish
	// until CommitTS is assigned by that channel's commit fence.
	AwaitCommitFence bool  `json:"awaitCommitFence,omitempty"`
	SubgroupOrdinal  int64 `json:"subgroupOrdinal,omitempty"`
	PreviousGroupID  int64 `json:"previousGroupID,omitempty"`
	// SupersededSegmentIDs are the parents retired (marked Dropped) at publish.
	SupersededSegmentIDs []int64 `json:"supersededSegmentIds"`
	// SupersededL0SegmentIDs are the superseded parents that were exempted from
	// the anti-duplication invariant as L0 delta segments at REGISTRATION time.
	// The exemption decision is persisted so recovery is stable: an L0 parent
	// may be GC'd from SegmentMeta later, and the persisted list (not a live
	// segment-level lookup) must drive the recovery-time exemption — otherwise
	// identical persisted bytes would flip from conflict-free to a startup
	// brick once the L0 segment disappears (review C11).
	SupersededL0SegmentIDs []int64 `json:"supersededL0SegmentIds"`
	// CommitTS is allocated at publish; 0 while staged. Members share it so a
	// batch gets one temporal commit boundary.
	CommitTS uint64 `json:"commitTS"`
	// PublishEpoch is a monotonic counter of the publish txn; used for READY
	// replay detection after a crash ("txn committed but response lost").
	PublishEpoch int64  `json:"publishEpoch"`
	CreateTS     int64  `json:"createTS"`
	ReadyTS      int64  `json:"readyTS"`
	CommitTime   int64  `json:"commitTime"`
	FailReason   string `json:"failReason"`
}

// IsClusterSnapshotPublish reports whether g is an empty-member ClusterStatsInit or
// ClusterStatsRefresh snapshot publication group.
func (g *SegmentChangeGroup) IsClusterSnapshotPublish() bool {
	return g != nil &&
		(g.Source == SegmentChangeSourceClusterStatsInit || g.Source == SegmentChangeSourceClusterStatsRefresh)
}

// HasCluster reports whether g carries a ClusterShuffle segment publication fence.
func (g *SegmentChangeGroup) HasCluster() bool {
	return g != nil && !g.IsClusterSnapshotPublish() && g.Cluster != nil && g.Cluster.ExpectedSnapshot != nil
}

// HasClusterDelta reports whether g carries an inline ClusterDeltaLedger commit payload.
func (g *SegmentChangeGroup) HasClusterDelta() bool {
	return g != nil && g.Cluster != nil && g.Cluster.HasDelta()
}

// Clone returns a deep copy of the group.
func (g *SegmentChangeGroup) Clone() *SegmentChangeGroup {
	if g == nil {
		return nil
	}
	clone := *g
	clone.Cluster = g.Cluster.Clone()
	clone.NewSegmentIDs = append([]int64(nil), g.NewSegmentIDs...)
	clone.InitialSegmentIDs = append([]int64(nil), g.InitialSegmentIDs...)
	if g.SortJobs != nil {
		clone.SortJobs = make(map[int64]SegmentChangeSortJob, len(g.SortJobs))
		for id, job := range g.SortJobs {
			clone.SortJobs[id] = job
		}
	}
	if g.PartitionStats != nil {
		clone.PartitionStats = proto.Clone(g.PartitionStats).(*datapb.PartitionStatsInfo)
	}
	clone.SupersededSegmentIDs = append([]int64(nil), g.SupersededSegmentIDs...)
	clone.SupersededL0SegmentIDs = append([]int64(nil), g.SupersededL0SegmentIDs...)
	return &clone
}

type SegmentChangeSortJob struct {
	InputSegmentID  int64 `json:"inputSegmentID"`
	OutputSegmentID int64 `json:"outputSegmentID"`
}

// UnpublishedSegmentIDs includes private sort inputs. A registration chunk may
// have committed the replacement record before retiring an intermediate input.
// Failure recovery must reclaim that input as well, never the visible parents.
func (g *SegmentChangeGroup) UnpublishedSegmentIDs() []int64 {
	ids := append([]int64(nil), g.NewSegmentIDs...)
	seen := make(map[int64]bool, len(ids))
	for _, id := range ids {
		seen[id] = true
	}
	for _, job := range g.SortJobs {
		if !seen[job.InputSegmentID] {
			ids = append(ids, job.InputSegmentID)
			seen[job.InputSegmentID] = true
		}
	}
	return ids
}

// String returns a compact single-line description of the group for logs.
func (g *SegmentChangeGroup) String() string {
	if g == nil {
		return "<nil>"
	}
	return fmt.Sprintf("group(%d, coll=%d, src=%s, state=%s, new=%v, superseded=%v)",
		g.GroupID, g.CollectionID, g.Source, g.State, g.NewSegmentIDs, g.SupersededSegmentIDs)
}

// ContainsSegment reports whether id is a member (new or superseded) of g.
func (g *SegmentChangeGroup) ContainsSegment(id int64) bool {
	if g == nil {
		return false
	}
	for _, member := range g.NewSegmentIDs {
		if member == id {
			return true
		}
	}
	for _, member := range g.SupersededSegmentIDs {
		if member == id {
			return true
		}
	}
	return false
}

// IsTerminal reports whether the group reached a state from which it can no
// longer transition (published, failed, or aborted).
func (g *SegmentChangeGroup) IsTerminal() bool {
	if g == nil {
		return true
	}
	switch g.State {
	case SegmentChangeStateCommitted, SegmentChangeStateFailed, SegmentChangeStateAborted:
		return true
	default:
		return false
	}
}

// CanTransitionTo reports whether next is a legal transition from the current
// state. A no-op (current == next) is legal so idempotent replays succeed.
func (g *SegmentChangeGroup) CanTransitionTo(next SegmentChangeState) bool {
	if g == nil {
		return false
	}
	switch g.State {
	case SegmentChangeStateStaged:
		return next == SegmentChangeStateStaged ||
			next == SegmentChangeStateReady ||
			next == SegmentChangeStateFailed ||
			next == SegmentChangeStateAborted
	case SegmentChangeStateReady:
		return next == SegmentChangeStateStaged ||
			next == SegmentChangeStateReady ||
			next == SegmentChangeStateCommitted ||
			next == SegmentChangeStateFailed ||
			next == SegmentChangeStateAborted
	case SegmentChangeStateCommitted, SegmentChangeStateFailed, SegmentChangeStateAborted:
		// Terminal states only accept themselves (idempotent replay).
		return next == g.State
	default:
		return false
	}
}

// Validate enforces the write-time invariants of the group. Violations are a
// caller programming error and must be rejected before any catalog write.
func (g *SegmentChangeGroup) Validate() error {
	if g == nil {
		return merr.WrapErrServiceInternalMsg("segment change group is nil")
	}
	// C21: bound the State range. Every alive-group predicate in the meta layer
	// is a whitelist that skips anything outside STAGED/READY, so an out-of-range
	// State would never enter the reverse indexes — its members/superseded become
	// claimable by a second group (bypassing the anti-duplication invariant) —
	// while IsTerminal/CanTransitionTo both fall through to false, leaving the
	// record neither deletable nor able to transition.
	//
	// C35: Source is deliberately NOT bounded — it has no behavioral consumer in
	// the repo (only String()), so rejecting an out-of-range Source would brick
	// recovery on a downgrade from a newer version that persisted an added
	// source, with no invariant protected in exchange.
	if g.State < SegmentChangeStateStaged || g.State > SegmentChangeStateAborted {
		return merr.WrapErrDataIntegrityMsg(
			"segment change group %d has invalid state %d", g.GroupID, int32(g.State))
	}
	if g.GroupID <= 0 {
		return merr.WrapErrServiceInternalMsg("segment change group %d requires a positive group ID", g.GroupID)
	}
	if g.CollectionID <= 0 {
		return merr.WrapErrServiceInternalMsg("segment change group %d requires a positive collection ID", g.GroupID)
	}
	if g.AwaitCommitFence && g.Source != SegmentChangeSourceImportJob && g.Source != SegmentChangeSourceCDCReplicated {
		return merr.WrapErrDataIntegrityMsg("unexpected WAL fence policy in group %d", g.GroupID)
	}
	if g.SubgroupOrdinal < 0 || g.PreviousGroupID < 0 || g.PreviousGroupID == g.GroupID || (g.SubgroupOrdinal > 0) != (g.PreviousGroupID != 0) {
		return merr.WrapErrDataIntegrityMsg("invalid subgroup ordering in group %d", g.GroupID)
	}
	if len(g.SortJobs) > 0 {
		members := make(map[int64]bool)
		for _, id := range g.InitialSegmentIDs {
			if id <= 0 || members[id] {
				return merr.WrapErrDataIntegrityMsg("invalid initial member in group %d", g.GroupID)
			}
			members[id] = true
		}
		pending := make(map[int64]SegmentChangeSortJob, len(g.SortJobs))
		allocated := make(map[int64]bool, len(members)+len(g.SortJobs))
		for id := range members {
			allocated[id] = true
		}
		for id, job := range g.SortJobs {
			if id <= 0 || job.InputSegmentID <= 0 || job.OutputSegmentID <= 0 || allocated[job.OutputSegmentID] {
				return merr.WrapErrDataIntegrityMsg("invalid sort lineage in group %d", g.GroupID)
			}
			allocated[job.OutputSegmentID] = true
			pending[id] = job
		}
		for len(pending) > 0 {
			progress := false
			for id, job := range pending {
				if members[job.InputSegmentID] && !members[job.OutputSegmentID] {
					delete(members, job.InputSegmentID)
					members[job.OutputSegmentID] = true
					delete(pending, id)
					progress = true
				}
			}
			if !progress {
				return merr.WrapErrDataIntegrityMsg("unresolved sort lineage in group %d", g.GroupID)
			}
		}
		if len(members) != len(g.NewSegmentIDs) {
			return merr.WrapErrDataIntegrityMsg("sort lineage disagrees with members of group %d", g.GroupID)
		}
		for _, id := range g.NewSegmentIDs {
			if !members[id] {
				return merr.WrapErrDataIntegrityMsg("sort lineage disagrees with member %d of group %d", id, g.GroupID)
			}
		}
	}
	if g.PreserveMemberTimestamps && g.Source != SegmentChangeSourceCopySegment {
		return merr.WrapErrDataIntegrityMsg("unexpected timestamp preservation policy in group %d", g.GroupID)
	}
	if (g.Source == SegmentChangeSourceClusterShuffle || g.IsClusterSnapshotPublish()) && g.Cluster == nil {
		return merr.WrapErrDataIntegrityMsg("cluster group %d missing cluster state", g.GroupID)
	}
	if g.Cluster != nil {
		if err := g.validateCluster(g.Cluster); err != nil {
			return err
		}
	}
	if g.PartitionStats != nil && (g.Source != SegmentChangeSourceClustering || g.PartitionStats.GetCollectionID() != g.CollectionID || g.PartitionStats.GetPartitionID() != g.PartitionID || g.PartitionStats.GetVersion() != g.SourceJobID || g.PartitionStats.GetVChannel() != g.VChannel) {
		return merr.WrapErrDataIntegrityMsg("invalid partition stats identity in group %d", g.GroupID)
	}
	for _, id := range g.NewSegmentIDs {
		if id <= 0 {
			return merr.WrapErrServiceInternalMsg("segment change group %d has invalid new segment %d", g.GroupID, id)
		}
	}
	// new_segment_ids and superseded_segment_ids must be disjoint.
	seen := make(map[int64]struct{}, len(g.NewSegmentIDs)+len(g.SupersededSegmentIDs))
	for _, id := range g.NewSegmentIDs {
		if _, dup := seen[id]; dup {
			return merr.WrapErrDataIntegrityMsg("segment change group %d duplicates new segment %d", g.GroupID, id)
		}
		seen[id] = struct{}{}
	}
	for _, id := range g.SupersededSegmentIDs {
		if id <= 0 {
			return merr.WrapErrServiceInternalMsg("segment change group %d has invalid superseded segment %d", g.GroupID, id)
		}
		if _, dup := seen[id]; dup {
			return merr.WrapErrDataIntegrityMsg("segment change group %d segment %d is both new and superseded", g.GroupID, id)
		}
		seen[id] = struct{}{}
	}
	return nil
}

func (g *SegmentChangeGroup) validateCluster(c *ClusterChangeState) error {
	validScope := func(s *clusteringpb.ClusterScope) bool {
		return s != nil &&
			s.GetCollectionId() > 0 &&
			s.GetPartitionId() > 0 &&
			s.GetChannel() != "" &&
			s.GetFieldId() > 0 &&
			s.GetCollectionId() == g.CollectionID &&
			s.GetPartitionId() == g.PartitionID &&
			s.GetChannel() == g.VChannel
	}
	if c.ClusterScope != nil && !validScope(c.ClusterScope) {
		return merr.WrapErrDataIntegrityMsg("cluster publication scope mismatches group %d", g.GroupID)
	}
	if g.IsClusterSnapshotPublish() {
		if g.SourceJobID <= 0 {
			return merr.WrapErrDataIntegrityMsg("cluster snapshot publication group %d requires positive source job ID", g.GroupID)
		}
		if len(g.NewSegmentIDs) > 0 || len(g.SupersededSegmentIDs) > 0 || len(g.SortJobs) > 0 {
			return merr.WrapErrDataIntegrityMsg("cluster snapshot publication group %d must have empty segment members", g.GroupID)
		}
		if c.HasDelta() || len(c.RepairGroupIDs) > 0 {
			return merr.WrapErrDataIntegrityMsg("cluster snapshot publication group %d cannot carry compaction delta or repair groups", g.GroupID)
		}
		if c.PublishedSnapshot == nil || !metautil.MatchesClusterStatsSnapshotPath(c.PublishedSnapshot) || !validScope(c.PublishedSnapshot.GetScope()) {
			return merr.WrapErrDataIntegrityMsg("cluster snapshot publication group %d has invalid published snapshot", g.GroupID)
		}
		if c.ClusterScope != nil && !proto.Equal(c.PublishedSnapshot.GetScope(), c.ClusterScope) {
			return merr.WrapErrDataIntegrityMsg("cluster snapshot publication group %d published snapshot scope mismatches cluster scope", g.GroupID)
		}
		switch g.Source {
		case SegmentChangeSourceClusterStatsInit:
			if c.ExpectedSnapshot != nil || c.PublishedSnapshot.GetVersion() != 1 {
				return merr.WrapErrDataIntegrityMsg("ClusterStatsInit group %d requires nil expected snapshot and published version 1", g.GroupID)
			}
		case SegmentChangeSourceClusterStatsRefresh:
			if c.ExpectedSnapshot == nil || !metautil.MatchesClusterStatsSnapshotPath(c.ExpectedSnapshot) || !validScope(c.ExpectedSnapshot.GetScope()) {
				return merr.WrapErrDataIntegrityMsg("ClusterStatsRefresh group %d has invalid expected snapshot", g.GroupID)
			}
			if !proto.Equal(c.ExpectedSnapshot.GetScope(), c.PublishedSnapshot.GetScope()) {
				return merr.WrapErrDataIntegrityMsg("ClusterStatsRefresh group %d expected and published scopes mismatch", g.GroupID)
			}
			if c.PublishedSnapshot.GetVersion() != c.ExpectedSnapshot.GetVersion()+1 {
				return merr.WrapErrDataIntegrityMsg("ClusterStatsRefresh group %d published version %d must equal expected %d + 1",
					g.GroupID, c.PublishedSnapshot.GetVersion(), c.ExpectedSnapshot.GetVersion())
			}
			if c.BaseSnapshotVersion > 0 && c.BaseSnapshotVersion != c.ExpectedSnapshot.GetVersion() {
				return merr.WrapErrDataIntegrityMsg("ClusterStatsRefresh group %d base version %d mismatches expected %d",
					g.GroupID, c.BaseSnapshotVersion, c.ExpectedSnapshot.GetVersion())
			}
		}
		return nil
	}
	if c.PublishedSnapshot != nil {
		return merr.WrapErrDataIntegrityMsg("non-snapshot group %d cannot carry publishedSnapshot", g.GroupID)
	}
	if g.Source == SegmentChangeSourceClusterShuffle || g.Source == SegmentChangeSourceClustering || c.ExpectedSnapshot != nil {
		if g.SourceJobID <= 0 {
			return merr.WrapErrDataIntegrityMsg("unexpected cluster publication source job in group %d", g.GroupID)
		}
		if g.Source != SegmentChangeSourceClusterShuffle && g.Source != SegmentChangeSourceClustering {
			return merr.WrapErrDataIntegrityMsg("unexpected shuffle cluster source in group %d", g.GroupID)
		}
		if c.ExpectedSnapshot == nil || !metautil.MatchesClusterStatsSnapshotPath(c.ExpectedSnapshot) {
			return merr.WrapErrDataIntegrityMsg("shuffle cluster group %d has invalid expected snapshot", g.GroupID)
		}
		if !validScope(c.ExpectedSnapshot.GetScope()) {
			return merr.WrapErrDataIntegrityMsg("cluster publication scope mismatches group %d", g.GroupID)
		}
		if c.ClusterScope != nil && !proto.Equal(c.ExpectedSnapshot.GetScope(), c.ClusterScope) {
			return merr.WrapErrDataIntegrityMsg("shuffle cluster group %d expected snapshot scope mismatches cluster scope", g.GroupID)
		}
		if c.BaseSnapshotVersion <= 0 || c.BaseSnapshotVersion != c.ExpectedSnapshot.GetVersion() {
			return merr.WrapErrDataIntegrityMsg("shuffle cluster group %d requires base snapshot version matching expected snapshot", g.GroupID)
		}
	} else if !c.HasDelta() {
		return merr.WrapErrDataIntegrityMsg("cluster group %d carries empty cluster state", g.GroupID)
	}
	if c.HasDelta() {
		if !validScope(c.Scope()) {
			return merr.WrapErrDataIntegrityMsg("cluster group %d delta scope mismatches group", g.GroupID)
		}
		if c.EffectiveBaseVersion() <= 0 {
			return merr.WrapErrDataIntegrityMsg("cluster group %d delta requires positive base snapshot version", g.GroupID)
		}
	}
	return nil
}

// MarshalSegmentChangeGroup serializes the group for etcd persistence.
func MarshalSegmentChangeGroup(g *SegmentChangeGroup) ([]byte, error) {
	if g == nil {
		return nil, merr.WrapErrServiceInternalMsg("cannot marshal a nil segment change group")
	}
	return json.Marshal(g)
}

// UnmarshalSegmentChangeGroup deserializes a group from etcd AND validates it.
// A malformed, zero-valued, or otherwise invalid record (e.g. an out-of-range
// State after a corrupt write or version downgrade) is returned as a
// data-integrity error so the kv catalog fails the recovery walk
// (fail-closed) instead of loading it: the alive-group whitelists in the meta
// layer silently skip an out-of-range State, orphaning its members and
// bypassing the anti-duplication invariant, while IsTerminal/CanTransitionTo
// both fall through false, leaving the record neither deletable nor able to
// transition (C34). A group is the sole owner of its members' visibility —
// SegmentInfo has no change_group_id field.
func UnmarshalSegmentChangeGroup(data []byte) (*SegmentChangeGroup, error) {
	group := &SegmentChangeGroup{}
	if err := json.Unmarshal(data, group); err != nil {
		return nil, err
	}
	if err := group.Validate(); err != nil {
		return nil, err
	}
	return group, nil
}
