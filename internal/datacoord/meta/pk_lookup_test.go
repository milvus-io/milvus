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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestPKLookupWritePolicy(t *testing.T) {
	key := &Params.DataCoordCfg.SegmentPKReadyPolicy
	old := key.GetValue()
	t.Cleanup(func() { require.NoError(t, Params.Save(key.Key, old)) })
	pk := &schemapb.FieldSchema{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64}
	coll := &CollectionInfo{Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pk}}}
	seg := &SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: 3, Level: datapb.SegmentLevel_L1, NumOfRows: 1}}
	policy := NewPKLookupPolicy(coll)
	require.False(t, NeedsFlushSort(coll, seg.Level))
	require.True(t, policy.Builds(seg))
	seg.IsInvisible = true
	require.False(t, policy.Builds(seg), "finish an existing invisible flush by sorting")
	seg.CreatedByCompaction = true
	seg.CompactionFrom = []int64{1, 2}
	require.True(t, policy.Builds(seg), "staged mix output")
	seg.IsSorted = true
	require.False(t, policy.Builds(seg))
	require.NoError(t, Params.Save(key.Key, "pk_indexed"))
	require.True(t, NewPKLookupPolicy(coll).Builds(seg))
	require.NoError(t, Params.Save(key.Key, "sorted"))
	require.True(t, NeedsFlushSort(coll, seg.Level))
	seg.IsSorted = false
	require.False(t, NewPKLookupPolicy(coll).Builds(seg))
	require.NoError(t, Params.Save(key.Key, "auto"))
	coll.Schema.EnableNamespace = true
	require.True(t, NeedsFlushSort(coll, seg.Level))
	require.False(t, NewPKLookupPolicy(coll).Builds(seg))
	require.False(t, NeedsFlushSort(coll, datapb.SegmentLevel_L0))
	require.NoError(t, Params.Save(key.Key, "pk_indexed"))
	require.True(t, NeedsFlushSort(coll, seg.Level))
	require.False(t, NewPKLookupPolicy(coll).Builds(seg))
	readiness := NewEmptyTestMeta().PrepareReadiness(coll)
	require.False(t, readiness.PKLookupReady(seg))
	seg.IsSortedByNamespace = true
	require.True(t, readiness.PKLookupReady(seg))
}

func TestPKLookupClusterL2WritePolicy(t *testing.T) {
	key := &Params.DataCoordCfg.SegmentPKReadyPolicy
	old := key.GetValue()
	t.Cleanup(func() { require.NoError(t, Params.Save(key.Key, old)) })
	require.NoError(t, Params.Save(key.Key, "auto"))

	pk := &schemapb.FieldSchema{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64}
	coll := &CollectionInfo{Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pk}}}
	policy := NewPKLookupPolicy(coll)

	// Legacy ClusteringCompaction L2 output (no ClusterGroupId ownership) keeps legacy sort protocol.
	legacyL2 := &SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 10, Level: datapb.SegmentLevel_L2, NumOfRows: 100,
		IsInvisible: true, CreatedByCompaction: true, CompactionFrom: []int64{1},
	}}
	require.False(t, policy.Builds(legacyL2))
	require.True(t, policy.AllowsSort(legacyL2, nil))

	// Staged Cluster Index L2 output (ClusterShuffleCompaction or L2 MixCompaction) builds PK lookup index directly.
	stagedClusterL2 := &SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 11, Level: datapb.SegmentLevel_L2, NumOfRows: 100, ClusterGroupId: 501, ClusterSnapshotVersion: 1,
		IsInvisible: true, CreatedByCompaction: true, CompactionFrom: []int64{1},
	}}
	require.True(t, policy.Builds(stagedClusterL2))
	require.False(t, policy.AllowsSort(stagedClusterL2, nil))

	// Published visible Cluster Index L2 segment stays eligible for PK lookup readiness & L2 MixCompaction.
	visibleClusterL2 := &SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 12, Level: datapb.SegmentLevel_L2, NumOfRows: 100, ClusterGroupId: 501, ClusterSnapshotVersion: 1,
	}}
	require.True(t, policy.Builds(visibleClusterL2))

	// Under sorted mode: non-clustering collections keep physical sort (Builds == false),
	// whereas Cluster Index collections (ClusterIndexEnable == true && IsClusteringKey) still build STL_SORT
	// so unsorted Shuffle outputs never stall waiting for disabled SortCompaction.
	require.NoError(t, Params.Save(key.Key, "sorted"))
	sortedPolicy := NewPKLookupPolicy(coll)
	stagedL1 := &SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID: 13, Level: datapb.SegmentLevel_L1, NumOfRows: 100,
		IsInvisible: true, CreatedByCompaction: true, CompactionFrom: []int64{1},
	}}
	require.False(t, sortedPolicy.Builds(stagedL1))

	clusterEnableKey := &Params.DataCoordCfg.ClusterIndexEnable
	oldClusterEnable := clusterEnableKey.GetValue()
	t.Cleanup(func() { require.NoError(t, Params.Save(clusterEnableKey.Key, oldClusterEnable)) })
	require.NoError(t, Params.Save(clusterEnableKey.Key, "true"))
	clusterColl := &CollectionInfo{Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		pk,
		{FieldID: 101, IsClusteringKey: true, DataType: schemapb.DataType_Int64},
	}}}
	require.True(t, NewPKLookupPolicy(clusterColl).Builds(stagedClusterL2))

	// Under either mode, terminal PK lookup failure surfaces PKLookupFailure == true on cluster L2
	// so segmentChangeInspector aborts & rolls back the staged group rather than falling back to SortCompaction.
	require.NoError(t, Params.Save(key.Key, "auto"))
	eitherReadiness := &segmentReadiness{
		collectionID:  1,
		RequireSorted: true,
		pkPolicy:      NewPKLookupPolicy(coll),
		indexMeta:     stubFailedPKLookupCatalog{failReason: "oom"},
	}
	reason, failed := eitherReadiness.PKLookupFailure(stagedClusterL2)
	require.True(t, failed)
	require.Equal(t, "oom", reason)
	_, l1Failed := eitherReadiness.PKLookupFailure(stagedL1)
	require.False(t, l1Failed, "non-cluster L1 falls back to SortCompaction under either mode")
}

type stubFailedPKLookupCatalog struct {
	SegmentIndexCatalog
	failReason string
}

func (s stubFailedPKLookupCatalog) GetPKLookupIndexFailure(_, _, _ int64) (string, bool) {
	return s.failReason, s.failReason != ""
}
