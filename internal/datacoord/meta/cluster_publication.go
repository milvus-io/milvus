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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/dataview"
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

// ClusterScopeLive checks the coordinator's authoritative collection/partition/channel/field metadata.
func (m *Meta) ClusterScopeLive(scope *clusteringpb.ClusterScope) bool {
	if scope == nil || scope.GetCollectionId() <= 0 || scope.GetPartitionId() <= 0 || scope.GetChannel() == "" || scope.GetFieldId() <= 0 {
		return false
	}
	coll := m.GetCollection(scope.GetCollectionId())
	if !clusterPartitionLive(coll, scope) {
		return false
	}
	for _, field := range coll.Schema.GetFields() {
		if field.GetFieldID() == scope.GetFieldId() {
			return true
		}
	}
	return false
}

func sameClusterAttempt(current, supplied *model.SegmentChangeGroup) bool {
	if current == nil || supplied == nil || !current.HasCluster() || !supplied.HasCluster() {
		return false
	}
	return current.GroupID == supplied.GroupID &&
		current.CollectionID == supplied.CollectionID &&
		current.PartitionID == supplied.PartitionID &&
		current.VChannel == supplied.VChannel &&
		current.Source == supplied.Source &&
		current.SourceJobID == supplied.SourceJobID &&
		proto.Equal(current.Cluster.Scope(), supplied.Cluster.Scope())
}

func matchesProducerClusterGroup(current, supplied *model.SegmentChangeGroup) bool {
	if current.HasCluster() != supplied.HasCluster() {
		return false
	}
	if !current.HasCluster() {
		return true
	}
	return sameClusterAttempt(current, supplied) &&
		current.Cluster.EffectiveKind() == supplied.Cluster.EffectiveKind() &&
		proto.Equal(current.Cluster.ExpectedSnapshot, supplied.Cluster.ExpectedSnapshot) &&
		proto.Equal(current.Cluster.PublishedSnapshot, supplied.Cluster.PublishedSnapshot) &&
		segmentIDSetEqual(current.SupersededSegmentIDs, supplied.SupersededSegmentIDs)
}

// prepareClusterPublication decodes the target descriptor once outside segment writer locks.
func (m *Meta) prepareClusterPublication(ctx context.Context, g *model.SegmentChangeGroup) (UpdateOperator, error) {
	hasRows := slices.ContainsFunc(g.NewSegmentIDs, func(id int64) bool { return !isEmptySegmentChangeOutput(m.GetSegment(ctx, id)) })
	groups, isScalar, err := loadClusterPublicationGroups(ctx, g, m.ChunkManager, hasRows)
	if err != nil {
		return nil, err
	}
	return func(pack *UpdateSegmentPack) bool {
		pack.clusterOutputGroups = groups
		pack.clusterOutputScalar = isScalar
		return true
	}, nil
}

func (m *Meta) validateClusterCommitLocked(g *model.SegmentChangeGroup, view *viewpb.DataViewOfCollection, pack *UpdateSegmentPack, recovery bool) error {
	if !g.HasCluster() || pack.clusterState == nil {
		return merr.WrapErrDataIntegrityMsg("cluster group %d lacks its prepared DataView", g.GroupID)
	}
	c := g.Cluster
	kind := c.EffectiveKind()
	scope := c.Scope()
	if !m.ClusterScopeLive(scope) {
		return ErrSegmentChangeGroupCollectionDropped
	}
	part := dataview.ClusterPartition(view, scope)
	if part == nil {
		return merr.WrapErrDataIntegrityMsg("cluster group %d target partition is absent from commit marker", g.GroupID)
	}

	if kind == model.ClusterChangeKindShuffle {
		var currentSnap *clusteringpb.ClusterSnapshotRef
		for _, ref := range part.GetClusterStats() {
			if proto.Equal(ref.GetScope(), scope) {
				currentSnap = ref
				break
			}
		}
		if currentSnap == nil || clusterutil.EffectiveRefTopologyVersion(currentSnap) != c.TopologyVersion {
			return merr.WrapErrDataIntegrityMsg("cluster shuffle group %d topology %d mismatched commit marker", g.GroupID, c.TopologyVersion)
		}
	} else {
		target := c.PublishedSnapshot
		if !proto.Equal(c.ExpectedSnapshot, pack.clusterState.ExpectedSnapshot) || !proto.Equal(target, pack.clusterState.PublishedSnapshot) {
			return merr.WrapErrDataIntegrityMsg("cluster group %d lacks matching prepared DataView", g.GroupID)
		}
		if target == nil {
			if c.ExpectedSnapshot != nil || slices.ContainsFunc(part.GetClusterStats(), func(ref *clusteringpb.ClusterSnapshotRef) bool { return proto.Equal(ref.GetScope(), scope) }) {
				return merr.WrapErrDataIntegrityMsg("empty R0 cluster group %d has unexpected snapshot binding in commit marker", g.GroupID)
			}
		} else if !slices.ContainsFunc(part.GetClusterStats(), func(ref *clusteringpb.ClusterSnapshotRef) bool { return proto.Equal(ref, target) }) {
			return merr.WrapErrDataIntegrityMsg("cluster group %d target snapshot is absent from commit marker", g.GroupID)
		}
	}

	outputs := typeutil.NewUniqueSet(g.NewSegmentIDs...)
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
			return merr.WrapErrDataIntegrityMsg("cluster output %d must carry cluster group/field metadata for field %d", id, fieldID)
		}
		if seg.GetLevel() != datapb.SegmentLevel_L2 || seg.GetClusterSnapshotVersion() <= 0 {
			return merr.WrapErrDataIntegrityMsg("cluster output %d lacks complete L2 cluster metadata", id)
		}
		if len(pack.clusterOutputGroups) > 0 {
			if _, ok := pack.clusterOutputGroups[seg.GetClusterGroupId()]; !ok {
				return merr.WrapErrDataIntegrityMsg("cluster output %d uses group %d outside its snapshot", id, seg.GetClusterGroupId())
			}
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
		} else if !pack.clusterOutputScalar {
			// Vector Cluster Index on V1/V2 requires per-segment MCLV cluster_stats_logs;
			// Scalar Cluster Index (Group = Range) requires zero MCLV files.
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
	if kind == model.ClusterChangeKindTopologyReplace {
		target := c.PublishedSnapshot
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
			}
		}
	}
	return nil
}

// ProtectClusterPublicationSegments adds active cluster groups' outputs and superseded parents to GC protected IDs.
func (m *Meta) ProtectClusterPublicationSegments(protected map[int64]struct{}) {
	m.groupMu.RLock()
	defer m.groupMu.RUnlock()
	for _, g := range m.segmentChangeGroups {
		if !g.HasCluster() || g.IsTerminal() {
			continue
		}
		for _, id := range g.NewSegmentIDs {
			protected[id] = struct{}{}
		}
		for _, id := range g.InitialSegmentIDs {
			protected[id] = struct{}{}
		}
		for _, job := range g.SortJobs {
			if job.OutputSegmentID > 0 {
				protected[job.OutputSegmentID] = struct{}{}
			}
		}
		for _, id := range g.SupersededSegmentIDs {
			protected[id] = struct{}{}
		}
	}
}

func scopesOverlapRepairGroups(a, b []int64) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	for _, x := range a {
		for _, y := range b {
			if x == y {
				return true
			}
		}
	}
	return false
}

func clusterPartitionLive(coll *CollectionInfo, scope *clusteringpb.ClusterScope) bool {
	return coll != nil && slices.Contains(coll.Partitions, scope.GetPartitionId()) && slices.Contains(coll.VChannelNames, scope.GetChannel())
}
