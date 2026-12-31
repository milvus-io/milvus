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

package compaction

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestCompactionTriggerGetCandidatesSkipsSplitSourceAndGroupsBySplitTarget(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)

	newSeg := func(id int64, ch, splitTarget string, level datapb.SegmentLevel) *meta.SegmentInfo {
		return meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:                  id,
			CollectionID:        100,
			PartitionID:         10,
			InsertChannel:       ch,
			SplitTargetVchannel: splitTarget,
			State:               commonpb.SegmentState_Flushed,
			Level:               level,
			IsSorted:            true,
			NumOfRows:           1000,
			Deltalogs:           []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: 500, LogSize: 1024}}}},
		})
	}
	for _, seg := range []*meta.SegmentInfo{
		newSeg(1, "p0_100v0", "", datapb.SegmentLevel_L1),
		newSeg(2, "p0_100v0", "p2_100v2", datapb.SegmentLevel_L1),
		newSeg(3, "p1_100v1", "", datapb.SegmentLevel_L1),
		newSeg(4, "p1_100v1", "p4_100v4", datapb.SegmentLevel_L1),
		newSeg(5, "p1_100v1", "p5_100v5", datapb.SegmentLevel_L1),
		newSeg(6, "p1_100v1", "p4_100v4", datapb.SegmentLevel_L1),
	} {
		mt.Segments.SetSegment(seg.GetID(), seg)
	}

	patch := mockey.Mock((*meta.Meta).IsShardSplitSource).To(func(_ *meta.Meta, collID int64, vch string) bool {
		return collID == 100 && vch == "p0_100v0"
	}).Build()
	defer patch.UnPatch()

	tr := &compactionTrigger{meta: mt}
	groups, err := tr.getCandidates(&CompactionSignal{CollectionID: 100})
	require.NoError(t, err)
	// Source "p0_100v0" is excluded; sibling "p1_100v1" splits into 3 groups by SplitTargetVchannel ("", "p4_100v4", "p5_100v5").
	require.Len(t, groups, 3)
	for _, g := range groups {
		require.Equal(t, "p1_100v1", g.ChannelName)
		firstTarget := g.Segments[0].GetSplitTargetVchannel()
		for _, seg := range g.Segments {
			require.Equal(t, firstTarget, seg.GetSplitTargetVchannel())
		}
	}

	// SingleCompactionPolicy and ClusteringCompactionPolicy also exclude active split source "p0_100v0".
	mt2, dm2, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	mt2.Segments.SetSegment(10, newSeg(10, "p0_100v0", "", datapb.SegmentLevel_L2))
	mt2.Segments.SetSegment(11, newSeg(11, "p1_100v1", "", datapb.SegmentLevel_L2))

	mockAlloc := allocator.NewMockAllocator(t)
	mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(1), nil).Maybe()
	mockHandler := meta.NewNMockHandler(t)
	coll := &meta.CollectionInfo{
		ID: 100,
		Schema: &schemapb.CollectionSchema{
			Name: "c",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, IsClusteringKey: true},
			},
		},
	}
	mockHandler.EXPECT().GetCollection(mock.Anything, int64(100)).Return(coll, nil).Maybe()

	idxKey := paramtable.Get().DataCoordCfg.IndexBasedCompaction.Key
	paramtable.Get().Save(idxKey, "false")
	defer paramtable.Get().Reset(idxKey)

	singlePol := policy.NewSingleCompactionPolicy(mt2, dm2.IndexMeta, mockAlloc, mockHandler)
	singleViews, _, _, _, err := singlePol.TriggerOneCollection(ctx, 100, false)
	require.NoError(t, err)
	require.Len(t, singleViews, 1)
	require.Equal(t, "p1_100v1", singleViews[0].GetGroupLabel().Channel)

	clusterCompactingPatch := mockey.Mock((*policy.ClusteringCompactionPolicy).CollectionIsClusteringCompacting).Return(false, int64(0)).Build()
	defer clusterCompactingPatch.UnPatch()

	clusterPol := policy.NewClusteringCompactionPolicy(mt2, nil, nil, mockAlloc, mockHandler)
	clusterViews, _, err := clusterPol.TriggerOneCollection(ctx, 100, true)
	require.NoError(t, err)
	require.Len(t, clusterViews, 1)
	require.Equal(t, "p1_100v1", clusterViews[0].GetGroupLabel().Channel)

	// SortCompaction skips untagged mixed segments on active split source "p0_100v0",
	// while keeping post-Prepare _st-tagged pure segments on "p0_100v0" eligible for SortCompaction.
	sortEnableKey := paramtable.Get().DataCoordCfg.SortCompactionEnable.Key
	paramtable.Get().Save(sortEnableKey, "true")
	defer paramtable.Get().Reset(sortEnableKey)

	unsortedMixed := newSeg(20, "p0_100v0", "", datapb.SegmentLevel_L1)
	unsortedMixed.IsSorted = false
	unsortedPure := newSeg(21, "p0_100v0", "p2_100v2", datapb.SegmentLevel_L1)
	unsortedPure.IsSorted = false
	mt2.Segments.SetSegment(20, unsortedMixed)
	mt2.Segments.SetSegment(21, unsortedPure)

	_, _, visibleSortViews, _, err := singlePol.TriggerOneCollection(ctx, 100, false)
	require.NoError(t, err)
	var sortSegIDs []int64
	for _, sv := range visibleSortViews {
		for _, segView := range sv.GetSegmentsView() {
			sortSegIDs = append(sortSegIDs, segView.ID)
		}
	}
	require.NotContains(t, sortSegIDs, int64(20))
	require.Contains(t, sortSegIDs, int64(21))
	require.Nil(t, singlePol.TriggerSegmentSortCompaction(ctx, 20))
	require.NotNil(t, singlePol.TriggerSegmentSortCompaction(ctx, 21))

	// Centralized policy.IsSharedCompactionSelectable also blocks active split sources across
	// ForceMerge, BumpSchemaVersion, StorageVersion, and CompactionTargetReconciler.
	require.False(t, policy.IsSharedCompactionSelectable(mt2, unsortedMixed))
	require.False(t, policy.IsSharedCompactionSelectable(mt2, unsortedPure))
	require.True(t, policy.IsSharedCompactionSelectable(mt2, newSeg(11, "p1_100v1", "", datapb.SegmentLevel_L2)))
}
