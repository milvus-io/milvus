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

package task

import (
	"context"
	"math"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// computeClusterSuccessor combines the scope-level historical cluster_count_file
// and the compact MCDP DriftPartial uploaded by DataNode during Shuffle mapping
// to produce R_{v+1} without streaming segment vectors or RowStats on DataCoord.
func computeClusterSuccessor(
	ctx context.Context,
	m *meta.Meta,
	t *datapb.CompactionTask,
	g *model.SegmentChangeGroup,
) (*clusteringpb.ClusterStatsSnapshot, *clusteringpb.ClusteringCentroidsStats, []int64, bool, bool, error) {
	ref := t.GetExpectedSnapshot()
	if m == nil || m.ChunkManager == nil || m.DataViewManager == nil || g == nil || !g.HasCluster() ||
		g.Cluster.AwaitingOutputs || g.State != model.SegmentChangeStateStaged || len(g.Cluster.PendingSorts) != 0 ||
		t.GetClusterAttempt() != g.Cluster.Attempt || t.GetPlanID() != g.SourceJobID ||
		ref == nil || !proto.Equal(ref, g.Cluster.ExpectedSnapshot) || !proto.Equal(ref.GetScope(), g.Cluster.CandidateSnapshot.GetScope()) {
		return nil, nil, nil, false, false, merr.WrapErrDataIntegrityMsg("invalid Shuffle successor checkpoint")
	}
	scope := ref.GetScope()
	root := m.ChunkManager.RootPath()
	if scope == nil || ref.GetPath() != metautil.BuildClusterStatsSnapshotPath(root, scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), ref.GetVersion()) {
		return nil, nil, nil, false, false, merr.WrapErrDataIntegrityMsg("invalid frozen Shuffle descriptor")
	}
	raw, err := m.ChunkManager.Read(ctx, ref.GetPath())
	if err != nil {
		return nil, nil, nil, false, false, err
	}
	snapshot, err := clusterutil.UnmarshalSnapshot(raw)
	if err != nil {
		return nil, nil, nil, false, false, err
	}
	metadata := snapshot.Metadata()
	if err := clusterutil.ValidateSnapshotBinding(metadata, ref); err != nil {
		return nil, nil, nil, false, false, err
	}
	pin, err := m.DataViewManager.Latest(ctx, g.CollectionID)
	if err != nil {
		return nil, nil, nil, false, false, err
	}
	if pin == nil {
		return nil, nil, nil, false, false, meta.ErrSegmentChangeGroupCollectionDropped
	}
	defer pin.Deref()
	part := dataview.ClusterPartition(pin.DataView(), scope)
	if !slices.ContainsFunc(part.GetClusterStats(), func(r *clusteringpb.ClusterSnapshotRef) bool { return proto.Equal(r, ref) }) {
		return nil, nil, nil, false, false, merr.WrapErrDataIntegrityMsg("Shuffle predecessor is no longer visible")
	}
	digest, err := m.FreezeClusterInputs(ctx, g)
	if err != nil {
		return nil, nil, nil, false, false, err
	}
	if digest != g.Cluster.InputDigest {
		return nil, nil, nil, false, false, merr.WrapErrDataIntegrityMsg("Shuffle inputs or L2 group boundaries changed")
	}

	var hasL1 bool
	for _, id := range g.SupersededSegmentIDs {
		seg := m.GetSegment(ctx, id)
		if seg == nil {
			return nil, nil, nil, false, false, merr.WrapErrDataIntegrityMsg("missing Shuffle input %d", id)
		}
		hasL1 = hasL1 || clusterutil.MixLevel(seg.GetLevel()) == datapb.SegmentLevel_L1
	}
	if !hasL1 {
		return metadata, nil, nil, false, false, nil
	}

	var hasNonEmptyOutput bool
	for _, id := range g.NewSegmentIDs {
		seg := m.GetSegment(ctx, id)
		if seg == nil || !seg.GetIsInvisible() || seg.GetCollectionID() != scope.GetCollectionId() ||
			seg.GetPartitionID() != scope.GetPartitionId() || seg.GetInsertChannel() != scope.GetChannel() {
			return nil, nil, nil, false, false, merr.WrapErrDataIntegrityMsg("foreign final Shuffle segment %d", id)
		}
		if seg.GetNumOfRows() == 0 {
			continue
		}
		if seg.GetLevel() != datapb.SegmentLevel_L2 || seg.GetClusterGroupId() <= 0 || seg.GetClusterFieldId() != scope.GetFieldId() {
			return nil, nil, nil, false, false, merr.WrapErrDataIntegrityMsg("incomplete final Shuffle segment %d", id)
		}
		hasNonEmptyOutput = true
	}
	if !hasNonEmptyOutput {
		return metadata, nil, nil, false, false, nil
	}

	k := len(metadata.GetClusterIds())
	rawCounts, err := m.ChunkManager.Read(ctx, metadata.GetClusterCountFile())
	if err != nil {
		return nil, nil, nil, false, false, err
	}
	baseCounts, err := clusterutil.UnmarshalClusterCounts(rawCounts, k)
	if err != nil {
		return nil, nil, nil, false, false, err
	}

	rawKeys, err := m.ChunkManager.Read(ctx, metadata.GetCentroidsFile())
	if err != nil {
		return nil, nil, nil, false, false, err
	}
	keys := &clusteringpb.ClusteringCentroidsStats{}
	if int64(len(rawKeys)) != metadata.GetCentroidsFileSize() || proto.Unmarshal(rawKeys, keys) != nil || len(keys.GetCentroids()) != k {
		return nil, nil, nil, false, false, merr.WrapErrDataIntegrityMsg("invalid frozen Shuffle centroid file")
	}

	partialPath := g.Cluster.DriftPartialPath
	if partialPath == "" {
		partialPath = metautil.BuildClusterDriftPartialPath(root, g.SourceJobID, g.Cluster.Attempt)
	}
	if planID, _, ok := metautil.ParseClusterDriftPartialPath(root, partialPath); !ok || planID != g.SourceJobID {
		return nil, nil, nil, false, false, merr.WrapErrDataIntegrityMsg("invalid Shuffle drift partial path %q", partialPath)
	}
	rawPartial, err := m.ChunkManager.Read(ctx, partialPath)
	if err != nil {
		return nil, nil, nil, false, false, err
	}
	partial, err := clusterutil.UnmarshalDriftPartial(rawPartial, k, metadata.GetDim())
	if err != nil {
		return nil, nil, nil, false, false, err
	}

	histCounts := make([]int64, k)
	nextCounts := make([]int64, k)
	for i := 0; i < k; i++ {
		h := baseCounts[i] + partial.L2CountDeltas[uint32(i)]
		if h < 0 {
			h = 0
		}
		histCounts[i] = h
		nextCounts[i] = h
	}
	for idx, off := range partial.Offsets {
		cnt := partial.Counts[idx]
		if cnt > uint64(math.MaxInt64-nextCounts[off]) {
			return nil, nil, nil, false, false, merr.WrapErrDataIntegrityMsg("cluster bucket count overflow")
		}
		nextCounts[off] += int64(cnt)
	}

	handle, err := analyzecgowrapper.OpenClusterDrift(rawKeys, metadata.GetDataType(), metadata.GetMetricType(), paramtable.Get().KnowhereConfig.ClusterType.GetValue(), 0, uint32(k))
	if err != nil {
		return nil, nil, nil, false, false, err
	}
	defer handle.Close()
	if err := handle.MergePartial(partial); err != nil {
		return nil, nil, nil, false, false, err
	}
	updatedKeys, changed, err := handle.Finalize(ctx, histCounts)
	if err != nil {
		return nil, nil, nil, false, false, err
	}
	countsChanged := !slices.Equal(nextCounts, baseCounts)
	if !changed {
		return metadata, nil, nextCounts, false, countsChanged, nil
	}
	metadata.Version = g.Cluster.CandidateSnapshot.GetVersion()
	metadata.CentroidsVersion = metadata.Version
	return metadata, updatedKeys, nextCounts, true, true, nil
}
