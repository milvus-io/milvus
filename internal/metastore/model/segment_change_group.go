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
	"crypto/sha256"
	"encoding/hex"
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
	SegmentChangeSourceClusterMaintenance
)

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
	case SegmentChangeSourceClusterMaintenance:
		return "ClusterMaintenance"
	default:
		return fmt.Sprintf("SegmentChangeSource(%d)", int32(s))
	}
}

type ClusterGCProgress uint8

const (
	ClusterAttemptRemoved ClusterGCProgress = 1 << iota
	ClusterDescriptorRemoved
	ClusterDropQuarantined
)

// ClusterChangeKind distinguishes the three global-index publication modes:
//   - TopologyReplace: R0 / FullRetrain (exclusive on scope, replaces cluster_stats and clears deltas)
//   - DeltaAppend: concurrent AssignOnly Shuffle or L2 Mix/Single with deletes (validates topology_version and appends MCDP delta)
//   - Maintenance: zero-segment ClusterMaintenanceCompaction (CAS replaces cluster_stats and removes consumed delta IDs)
type ClusterChangeKind uint8

const (
	ClusterChangeKindUnspecified ClusterChangeKind = iota
	ClusterChangeKindTopologyReplace
	ClusterChangeKindDeltaAppend
	ClusterChangeKindMaintenance
)

// ClusterChangeState encapsulates global vector clustering publication,
// staging materialization, private Sort lineage, MCDP delta lifecycle, and attempt GC fences.
type ClusterChangeState struct {
	Kind               ClusterChangeKind                `json:"kind,omitempty"`
	Attempt            int64                            `json:"attempt,omitempty"`
	TopologyVersion    int64                            `json:"topologyVersion,omitempty"`
	ExpectedSnapshot   *clusteringpb.ClusterSnapshotRef `json:"expectedSnapshot,omitempty"`
	CandidateSnapshot  *clusteringpb.ClusterSnapshotRef `json:"candidateSnapshot,omitempty"`
	PublishedSnapshot  *clusteringpb.ClusterSnapshotRef `json:"publishedSnapshot,omitempty"`
	DecidedSnapshot    *clusteringpb.ClusterSnapshotRef `json:"decidedSnapshot,omitempty"`
	SnapshotDecided    bool                             `json:"snapshotDecided,omitempty"`
	ProducedDelta      *clusteringpb.ClusterDeltaRef    `json:"producedDelta,omitempty"`
	ConsumedDeltaIDs   []int64                          `json:"consumedDeltaIds,omitempty"`
	ConsumedDeltaPaths []string                         `json:"consumedDeltaPaths,omitempty"`
	RepairGroupIDs     []int64                          `json:"repairGroupIds,omitempty"`
	AwaitingOutputs    bool                             `json:"awaitingOutputs,omitempty"`
	FullRetrain        bool                             `json:"fullRetrain,omitempty"`
	SortRequired       *bool                            `json:"sortRequired,omitempty"`
	Finalized          bool                             `json:"finalized,omitempty"`
	InputDigest        string                           `json:"inputDigest,omitempty"`
	OutputDigest       string                           `json:"outputDigest,omitempty"`
	DriftPartialPath   string                           `json:"driftPartialPath,omitempty"`
	UnusedOutputIDs    []int64                          `json:"unusedOutputIds,omitempty"`
	PendingSorts       map[int64]SegmentChangeSortJob   `json:"pendingSorts,omitempty"`
	CollectionDropped  bool                             `json:"collectionDropped,omitempty"`
	GC                 ClusterGCProgress                `json:"gc,omitempty"`
	GCQuarantinedAt    int64                            `json:"gcQuarantinedAt,omitempty"`
}

func (c *ClusterChangeState) EffectiveKind() ClusterChangeKind {
	if c == nil {
		return ClusterChangeKindUnspecified
	}
	if c.Kind != ClusterChangeKindUnspecified {
		return c.Kind
	}
	if len(c.ConsumedDeltaIDs) > 0 {
		return ClusterChangeKindMaintenance
	}
	if c.ProducedDelta != nil || (c.CandidateSnapshot == nil && c.PublishedSnapshot == nil && c.TopologyVersion > 0) {
		return ClusterChangeKindDeltaAppend
	}
	return ClusterChangeKindTopologyReplace
}

func (c *ClusterChangeState) Scope() *clusteringpb.ClusterScope {
	if c == nil {
		return nil
	}
	if c.PublishedSnapshot != nil {
		return c.PublishedSnapshot.GetScope()
	}
	if c.CandidateSnapshot != nil {
		return c.CandidateSnapshot.GetScope()
	}
	if c.ExpectedSnapshot != nil {
		return c.ExpectedSnapshot.GetScope()
	}
	if c.ProducedDelta != nil {
		return c.ProducedDelta.GetScope()
	}
	return nil
}

func (c *ClusterChangeState) Clone() *ClusterChangeState {
	if c == nil {
		return nil
	}
	out := *c
	if c.ExpectedSnapshot != nil {
		out.ExpectedSnapshot = proto.Clone(c.ExpectedSnapshot).(*clusteringpb.ClusterSnapshotRef)
	}
	if c.CandidateSnapshot != nil {
		out.CandidateSnapshot = proto.Clone(c.CandidateSnapshot).(*clusteringpb.ClusterSnapshotRef)
	}
	if c.PublishedSnapshot != nil {
		out.PublishedSnapshot = proto.Clone(c.PublishedSnapshot).(*clusteringpb.ClusterSnapshotRef)
	}
	if c.DecidedSnapshot != nil {
		out.DecidedSnapshot = proto.Clone(c.DecidedSnapshot).(*clusteringpb.ClusterSnapshotRef)
	}
	if c.ProducedDelta != nil {
		out.ProducedDelta = proto.Clone(c.ProducedDelta).(*clusteringpb.ClusterDeltaRef)
	}
	if c.SortRequired != nil {
		out.SortRequired = proto.Bool(*c.SortRequired)
	}
	out.ConsumedDeltaIDs = slices.Clone(c.ConsumedDeltaIDs)
	out.ConsumedDeltaPaths = slices.Clone(c.ConsumedDeltaPaths)
	out.RepairGroupIDs = slices.Clone(c.RepairGroupIDs)
	out.UnusedOutputIDs = slices.Clone(c.UnusedOutputIDs)
	out.PendingSorts = maps.Clone(c.PendingSorts)
	return &out
}

// SegmentChangeGroup is one atomic publication unit of batch segment changes.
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
	PartitionStats    *datapb.PartitionStatsInfo     `json:"partitionStats,omitempty"`
	VChannel          string                         `json:"vchannel,omitempty"`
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

func (g *SegmentChangeGroup) HasCluster() bool {
	return g != nil && g.Cluster != nil
}

func (g *SegmentChangeGroup) ClusterDropped() bool {
	return g != nil && g.Cluster != nil && g.Cluster.CollectionDropped
}

// RequiresSort returns the Sort policy admitted with a global publication.
func (g *SegmentChangeGroup) RequiresSort(defaultEnabled bool) bool {
	if g == nil || g.Cluster == nil {
		return defaultEnabled
	}
	if g.Cluster.EffectiveKind() == ClusterChangeKindMaintenance {
		return false
	}
	if g.Source != SegmentChangeSourceClustering {
		return defaultEnabled
	}
	if g.Cluster.SortRequired == nil {
		return !g.Cluster.Finalized
	}
	return *g.Cluster.SortRequired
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

// ClusterOwnedOutputIDs includes every destination issued to this attempt.
func (g *SegmentChangeGroup) ClusterOwnedOutputIDs() []int64 {
	var unused []int64
	var pending map[int64]SegmentChangeSortJob
	if g != nil && g.Cluster != nil {
		unused = g.Cluster.UnusedOutputIDs
		pending = g.Cluster.PendingSorts
	}
	ids := slices.Concat(g.NewSegmentIDs, g.InitialSegmentIDs, unused)
	for _, job := range g.SortJobs {
		ids = append(ids, job.OutputSegmentID)
	}
	for _, job := range pending {
		ids = append(ids, job.OutputSegmentID)
	}
	return ids
}

// UnpublishedSegmentIDs includes private sort inputs.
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

func (g *SegmentChangeGroup) String() string {
	if g == nil {
		return "<nil>"
	}
	return fmt.Sprintf("group(%d, coll=%d, src=%s, state=%s, new=%v, superseded=%v)",
		g.GroupID, g.CollectionID, g.Source, g.State, g.NewSegmentIDs, g.SupersededSegmentIDs)
}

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
		return next == g.State
	default:
		return false
	}
}

// Validate enforces the write-time invariants of the group.
func (g *SegmentChangeGroup) Validate() error {
	if g == nil {
		return merr.WrapErrServiceInternalMsg("segment change group is nil")
	}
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
	if g.SourceJobID <= 0 {
		return merr.WrapErrDataIntegrityMsg("unexpected cluster publication source job in group %d", g.GroupID)
	}
	kind := c.EffectiveKind()
	switch kind {
	case ClusterChangeKindTopologyReplace:
		if g.Source != SegmentChangeSourceClustering {
			return merr.WrapErrDataIntegrityMsg("unexpected topology replace cluster source in group %d", g.GroupID)
		}
	case ClusterChangeKindDeltaAppend:
		if g.Source != SegmentChangeSourceClustering && g.Source != SegmentChangeSourceMixCompaction {
			return merr.WrapErrDataIntegrityMsg("unexpected delta append cluster source in group %d", g.GroupID)
		}
	case ClusterChangeKindMaintenance:
		if g.Source != SegmentChangeSourceClusterMaintenance && g.Source != SegmentChangeSourceClustering {
			return merr.WrapErrDataIntegrityMsg("unexpected maintenance cluster source in group %d", g.GroupID)
		}
	default:
		return merr.WrapErrDataIntegrityMsg("unknown cluster change kind %d in group %d", kind, g.GroupID)
	}
	if c.GC != 0 || c.GCQuarantinedAt != 0 {
		const allowed = ClusterAttemptRemoved | ClusterDescriptorRemoved | ClusterDropQuarantined
		if !g.IsTerminal() || c.GC & ^allowed != 0 ||
			(c.GC&ClusterDropQuarantined != 0) != (c.GCQuarantinedAt > 0) ||
			(c.GC&ClusterDropQuarantined != 0 && (!c.CollectionDropped || g.State == SegmentChangeStateCommitted)) {
			return merr.WrapErrDataIntegrityMsg("invalid cluster retirement checkpoint for group %d", g.GroupID)
		}
	}
	if c.CollectionDropped && !g.IsTerminal() {
		return merr.WrapErrDataIntegrityMsg("invalid dropped cluster attempt in group %d", g.GroupID)
	}
	scope := c.Scope()
	if scope == nil || scope.GetCollectionId() != g.CollectionID || scope.GetPartitionId() != g.PartitionID || scope.GetChannel() != g.VChannel {
		return merr.WrapErrDataIntegrityMsg("cluster publication scope mismatches group %d", g.GroupID)
	}

	if kind == ClusterChangeKindDeltaAppend {
		if c.CandidateSnapshot != nil || c.PublishedSnapshot != nil || c.DecidedSnapshot != nil || c.SnapshotDecided {
			return merr.WrapErrDataIntegrityMsg("delta append cluster group %d must not reserve or publish a snapshot", g.GroupID)
		}
		if c.ExpectedSnapshot != nil && (!metautil.MatchesClusterStatsSnapshotPath(c.ExpectedSnapshot) || !proto.Equal(c.ExpectedSnapshot.GetScope(), scope)) {
			return merr.WrapErrDataIntegrityMsg("delta append cluster group %d has invalid pinned snapshot", g.GroupID)
		}
		if c.TopologyVersion <= 0 {
			return merr.WrapErrDataIntegrityMsg("delta append cluster group %d requires positive topology version", g.GroupID)
		}
		if c.ProducedDelta != nil {
			if !proto.Equal(c.ProducedDelta.GetScope(), scope) || c.ProducedDelta.GetDeltaId() <= 0 || c.ProducedDelta.GetTopologyVersion() != c.TopologyVersion || !metautil.MatchesClusterDeltaPath(c.ProducedDelta) {
				return merr.WrapErrDataIntegrityMsg("delta append cluster group %d has invalid produced delta", g.GroupID)
			}
		}
		if digest := c.OutputDigest; digest != "" {
			if _, err := hex.DecodeString(digest); err != nil || len(digest) != sha256.Size*2 {
				return merr.WrapErrDataIntegrityMsg("invalid cluster output intent in group %d", g.GroupID)
			}
		}
		if g.Source == SegmentChangeSourceClustering {
			if c.Finalized && c.OutputDigest == "" {
				return merr.WrapErrDataIntegrityMsg("cluster group %d finalized without an output intent", g.GroupID)
			}
			if (len(c.PendingSorts) > 0 || len(c.UnusedOutputIDs) > 0) && c.AwaitingOutputs {
				return merr.WrapErrDataIntegrityMsg("cluster group %d contains orphaned private allocations", g.GroupID)
			}
			if c.Finalized && (c.AwaitingOutputs || len(c.PendingSorts) != 0) {
				return merr.WrapErrDataIntegrityMsg("cluster group %d finalized with unfinished work", g.GroupID)
			}
			if !c.Finalized && (g.State == SegmentChangeStateReady || g.State == SegmentChangeStateCommitted) {
				return merr.WrapErrDataIntegrityMsg("cluster group %d must finalize after sorting", g.GroupID)
			}
		}
		if c.AwaitingOutputs && (g.State == SegmentChangeStateReady || g.State == SegmentChangeStateCommitted) {
			return merr.WrapErrDataIntegrityMsg("unmaterialized cluster group %d cannot become ready", g.GroupID)
		}
		return nil
	}

	published := c.PublishedSnapshot
	emptyR0 := kind == ClusterChangeKindTopologyReplace && c.Finalized && c.ExpectedSnapshot == nil && published == nil && c.CandidateSnapshot != nil
	if !emptyR0 && !metautil.MatchesClusterStatsSnapshotPath(published) {
		return merr.WrapErrDataIntegrityMsg("invalid cluster published snapshot in group %d", g.GroupID)
	}
	if expected := c.ExpectedSnapshot; expected != nil {
		if published == nil || !metautil.MatchesClusterStatsSnapshotPath(expected) || expected.GetVersion() > published.GetVersion() || !proto.Equal(expected.GetScope(), scope) {
			return merr.WrapErrDataIntegrityMsg("invalid expected cluster snapshot in group %d", g.GroupID)
		}
		if (expected.GetVersion() == published.GetVersion()) != (expected.GetPath() == published.GetPath()) {
			return merr.WrapErrDataIntegrityMsg("inconsistent immutable cluster snapshot in group %d", g.GroupID)
		}
	}
	if c.CandidateSnapshot != nil {
		if !metautil.MatchesClusterStatsSnapshotPath(c.CandidateSnapshot) || !proto.Equal(c.CandidateSnapshot.GetScope(), scope) ||
			(!proto.Equal(c.CandidateSnapshot, published) && !proto.Equal(c.ExpectedSnapshot, published)) {
			return merr.WrapErrDataIntegrityMsg("cluster group %d selected an unreserved snapshot", g.GroupID)
		}
	}
	if c.SnapshotDecided {
		if c.CandidateSnapshot == nil || c.AwaitingOutputs ||
			(!proto.Equal(c.DecidedSnapshot, c.CandidateSnapshot) && !proto.Equal(c.DecidedSnapshot, c.ExpectedSnapshot)) {
			return merr.WrapErrDataIntegrityMsg("cluster group %d recorded an unreserved decided snapshot", g.GroupID)
		}
	} else if c.DecidedSnapshot != nil {
		return merr.WrapErrDataIntegrityMsg("cluster group %d has undecided snapshot value", g.GroupID)
	}
	if digest := c.OutputDigest; digest != "" {
		if _, err := hex.DecodeString(digest); err != nil || len(digest) != sha256.Size*2 || c.CandidateSnapshot == nil {
			return merr.WrapErrDataIntegrityMsg("invalid cluster output intent in group %d", g.GroupID)
		}
	}
	if kind == ClusterChangeKindMaintenance {
		if len(g.SupersededSegmentIDs) != 0 || len(g.NewSegmentIDs) != 0 || c.ExpectedSnapshot == nil || len(c.ConsumedDeltaIDs) == 0 {
			return merr.WrapErrDataIntegrityMsg("invalid maintenance cluster group %d", g.GroupID)
		}
		if c.Finalized && c.AwaitingOutputs {
			return merr.WrapErrDataIntegrityMsg("maintenance cluster group %d finalized while awaiting outputs", g.GroupID)
		}
		if !c.Finalized && (g.State == SegmentChangeStateReady || g.State == SegmentChangeStateCommitted) {
			return merr.WrapErrDataIntegrityMsg("maintenance cluster group %d must finalize before becoming ready", g.GroupID)
		}
		return nil
	}
	isCalibration := len(g.SupersededSegmentIDs) == 0 && len(g.NewSegmentIDs) == 0 && c.ExpectedSnapshot != nil && published.GetVersion() > c.ExpectedSnapshot.GetVersion()
	if c.Finalized && c.OutputDigest == "" && !isCalibration {
		return merr.WrapErrDataIntegrityMsg("cluster group %d finalized without an output intent", g.GroupID)
	}
	if (len(c.PendingSorts) > 0 || len(c.UnusedOutputIDs) > 0) && (c.CandidateSnapshot == nil || c.AwaitingOutputs) {
		return merr.WrapErrDataIntegrityMsg("cluster group %d contains orphaned private allocations", g.GroupID)
	}
	if c.Finalized && (c.AwaitingOutputs || c.CandidateSnapshot == nil || len(c.PendingSorts) != 0) {
		return merr.WrapErrDataIntegrityMsg("cluster group %d finalized with unfinished work", g.GroupID)
	}
	if c.CandidateSnapshot != nil && !c.Finalized && (g.State == SegmentChangeStateReady || g.State == SegmentChangeStateCommitted) {
		return merr.WrapErrDataIntegrityMsg("cluster group %d must finalize its snapshot after sorting", g.GroupID)
	}
	if c.AwaitingOutputs && (c.CandidateSnapshot == nil || g.State == SegmentChangeStateReady || g.State == SegmentChangeStateCommitted) {
		return merr.WrapErrDataIntegrityMsg("unmaterialized cluster group %d cannot become ready", g.GroupID)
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
