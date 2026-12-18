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
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestCompactionCandidateAndSelectability(t *testing.T) {
	tests := []struct {
		name          string
		mutate        func(*meta.Meta, *meta.SegmentInfo)
		wantCandidate bool
		wantShared    bool
		wantMix       bool
	}{
		{
			name:          "flushed sorted L1 segment",
			wantCandidate: true,
			wantShared:    true,
			wantMix:       true,
		},
		{
			name: "flushing segment is not a normal manual candidate",
			mutate: func(_ *meta.Meta, segment *meta.SegmentInfo) {
				segment.State = commonpb.SegmentState_Flushing
			},
			wantShared: true,
			wantMix:    true,
		},
		{
			name: "growing segment is not a normal manual candidate",
			mutate: func(_ *meta.Meta, segment *meta.SegmentInfo) {
				segment.State = commonpb.SegmentState_Growing
			},
			wantShared: true,
			wantMix:    true,
		},
		{
			name: "dropped segment is not a normal manual candidate",
			mutate: func(_ *meta.Meta, segment *meta.SegmentInfo) {
				segment.State = commonpb.SegmentState_Dropped
			},
			wantShared: true,
			wantMix:    true,
		},
		{
			name: "importing segment is not a normal manual candidate",
			mutate: func(_ *meta.Meta, segment *meta.SegmentInfo) {
				segment.IsImporting = true
			},
			wantShared: true,
			wantMix:    true,
		},
		{
			name: "L0 segment is not a normal manual candidate",
			mutate: func(_ *meta.Meta, segment *meta.SegmentInfo) {
				segment.Level = datapb.SegmentLevel_L0
			},
			wantShared: true,
			wantMix:    true,
		},
		{
			name: "L2 segment is not a normal manual candidate",
			mutate: func(_ *meta.Meta, segment *meta.SegmentInfo) {
				segment.Level = datapb.SegmentLevel_L2
			},
			wantShared: true,
			wantMix:    true,
		},
		{
			name: "snapshot protection is a shared selectability blocker",
			mutate: func(mt *meta.Meta, segment *meta.SegmentInfo) {
				snapMeta := &snapshot.SnapshotMeta{
					SegmentProtectionUntil: map[int64]uint64{
						segment.GetID(): uint64(time.Now().Add(time.Hour).Unix()),
					},
				}
				mt.CompactionProtection = snapMeta
			},
			wantMix: true,
		},
		{
			name: "compacting is a shared selectability blocker",
			mutate: func(_ *meta.Meta, segment *meta.SegmentInfo) {
				segment.IsCompacting = true
			},
			wantMix: true,
		},
		{
			name: "invisible is a mix selectability blocker",
			mutate: func(_ *meta.Meta, segment *meta.SegmentInfo) {
				segment.IsInvisible = true
			},
			wantShared: true,
		},
		{
			name: "unsorted is a mix selectability blocker",
			mutate: func(_ *meta.Meta, segment *meta.SegmentInfo) {
				segment.IsSorted = false
			},
			wantShared: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mt := &meta.Meta{}
			segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID:          1,
				State:       commonpb.SegmentState_Flushed,
				Level:       datapb.SegmentLevel_L1,
				IsSorted:    true,
				IsImporting: false,
			}}
			if test.mutate != nil {
				test.mutate(mt, segment)
			}

			require.Equal(t, test.wantCandidate, policy.IsNormalManualCompactionCandidate(mt, segment))
			require.Equal(t, test.wantShared, policy.IsSharedCompactionSelectable(mt, segment))
			require.Equal(t, test.wantMix, policy.IsMixCompactionSelectable(mt, segment))
		})
	}
}

func TestPKLookupMixSelection(t *testing.T) {
	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	mt.AddCollection(&meta.CollectionInfo{ID: 1, Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
	}}})
	seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 3, CollectionID: 1, NumOfRows: 5, Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed,
	})
	require.False(t, policy.IsMixCompactionSelectable(mt, seg))
	dm.IndexMeta.UpdateSegmentIndex(&model.SegmentIndex{
		CollectionID: 1, SegmentID: 3, IndexID: -100, BuildID: 5,
		IndexType: "STL_SORT", IndexState: commonpb.IndexState_Finished, IndexFileKeys: []string{"0"},
	})
	require.True(t, policy.IsMixCompactionSelectable(mt, seg))
	seg.IsInvisible = true
	require.False(t, policy.IsMixCompactionSelectable(mt, seg))
}

func TestPKLookupSortFallback(t *testing.T) {
	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	coll := &meta.CollectionInfo{ID: 1, Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
	}}}
	mt.AddCollection(coll)
	seg := meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 3, CollectionID: 1, PartitionID: 2, InsertChannel: "ch-1", NumOfRows: 5, Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed})
	require.NoError(t, mt.AddSegment(t.Context(), seg))
	handler := meta.NewNMockHandler(t)
	handler.EXPECT().GetCollection(mock.Anything, int64(1)).Return(coll, nil)
	single := policy.NewSingleCompactionPolicy(mt, dm.IndexMeta, meta.NewMockAllocator(t), handler)
	key := &meta.Params.DataCoordCfg.SegmentPKReadyPolicy
	previous := key.SwapTempValue("either")
	t.Cleanup(func() { key.SwapTempValue(previous) })
	check := func(want bool) {
		t.Helper()
		require.Equal(t, want, single.TriggerSegmentSortCompaction(t.Context(), 3) != nil)
		_, _, visible, _, err := single.TriggerOneCollection(t.Context(), 1, false)
		require.NoError(t, err)
		require.Equal(t, want, len(visible) == 1)
	}
	check(false)
	for _, state := range []commonpb.IndexState{commonpb.IndexState_InProgress, commonpb.IndexState_Retry, commonpb.IndexState_Failed} {
		dm.IndexMeta.UpdateSegmentIndex(&model.SegmentIndex{CollectionID: 1, SegmentID: 3, IndexID: -100, BuildID: 5, IndexType: "STL_SORT", IndexState: state})
		check(state == commonpb.IndexState_Failed)
	}
	key.SwapTempValue("pk_indexed")
	check(false)
}
