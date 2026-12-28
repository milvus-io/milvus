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

package policy

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
)

func TestForceMergeSplitsTheSourceByLogicalTarget(t *testing.T) {
	var input []*meta.SegmentInfo
	for i, tag := range []string{"", "a", "b", "a"} {
		input = append(input, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: int64(i + 1), CollectionID: 31, PartitionID: 9, InsertChannel: "source", SplitTargetVchannel: tag}))
	}
	actual := map[string][]int64{}
	for label, segments := range groupByPartitionChannel(input) {
		require.Equal(t, "source", label.Channel)
		for _, seg := range segments {
			require.Equal(t, label.SplitTarget, seg.GetSplitTargetVchannel())
			actual[label.SplitTarget] = append(actual[label.SplitTarget], seg.ID)
		}
	}
	require.Equal(t, map[string][]int64{"": {1}, "a": {2, 4}, "b": {3}}, actual)
}

func TestL0PolicySkipsFencedAndRetiredSplitSourceShards(t *testing.T) {
	m := &meta.Meta{}
	p := &L0CompactionPolicy{Meta: m}
	segs := view.GetViewsByInfo(
		meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 1, CollectionID: 31, PartitionID: 9, InsertChannel: "s", Level: datapb.SegmentLevel_L0, DmlPosition: &msgpb.MsgPosition{Timestamp: 10}}),
		meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 2, CollectionID: 31, PartitionID: 9, InsertChannel: "t1", Level: datapb.SegmentLevel_L0, DmlPosition: &msgpb.MsgPosition{Timestamp: 10}}),
	)
	posPatch := mockey.Mock((*meta.Meta).GetEarliestStartPositionOfGrowingSegments).Return(&msgpb.MsgPosition{Timestamp: 100}).Build()
	defer posPatch.UnPatch()

	var activeTask *datapb.ShardSplitTaskInfo
	var collInfo *meta.CollectionInfo
	activePatch := mockey.Mock((*meta.Meta).ActiveShardSplit).To(func(*meta.Meta, context.Context, int64) (*datapb.ShardSplitTaskInfo, error) {
		return activeTask, nil
	}).Build()
	defer activePatch.UnPatch()
	collPatch := mockey.Mock((*meta.Meta).GetCollection).To(func(*meta.Meta, int64) *meta.CollectionInfo {
		return collInfo
	}).Build()
	defer collPatch.UnPatch()

	// 1. Prewarming (< Switching) still allows ordinary L0 compaction on source S and target t1.
	activeTask = &datapb.ShardSplitTaskInfo{
		CollectionId:    31,
		SourceVchannel:  "s",
		TargetVchannels: []string{"t1", "t2"},
		State:           datapb.ShardSplitTaskState_ShardSplitPrewarming,
	}
	got := p.GroupL0ViewsByPartChan(31, segs, 100)
	require.Len(t, got, 2)

	// 2. Switching / Draining skip BOTH source S and target t1 (so target L0 cannot
	// drop deletes while inherited segments still have InsertChannel == S).
	for _, st := range []datapb.ShardSplitTaskState{
		datapb.ShardSplitTaskState_ShardSplitSwitching,
		datapb.ShardSplitTaskState_ShardSplitDraining,
	} {
		activeTask = &datapb.ShardSplitTaskInfo{
			CollectionId:    31,
			SourceVchannel:  "s",
			TargetVchannels: []string{"t1", "t2"},
			State:           st,
		}
		got = p.GroupL0ViewsByPartChan(31, segs, 101)
		require.Empty(t, got)
	}

	// 3. RetiringSource (after FinishShardSplitDrain rewrote InsertChannel: S -> T_i)
	// re-enables ordinary L0 on target t1 while keeping source S blocked.
	activeTask = &datapb.ShardSplitTaskInfo{
		CollectionId:    31,
		SourceVchannel:  "s",
		TargetVchannels: []string{"t1", "t2"},
		State:           datapb.ShardSplitTaskState_ShardSplitRetiringSource,
	}
	got = p.GroupL0ViewsByPartChan(31, segs, 102)
	require.Len(t, got, 1)
	require.Equal(t, "t1", got[0].GetGroupLabel().Channel)

	// 4. After split finishes (activeTask == nil), ShardFenced / ShardRetired in CollectionInfo remain skipped.
	activeTask = nil
	for _, st := range []etcdpb.ShardState{etcdpb.ShardState_ShardFenced, etcdpb.ShardState_ShardRetired} {
		collInfo = &meta.CollectionInfo{
			ID:            31,
			VChannelNames: []string{"s", "t1"},
			ShardInfos: []*etcdpb.CollectionShardInfo{
				{State: st},
				{State: etcdpb.ShardState_ShardNormal},
			},
		}
		got = p.GroupL0ViewsByPartChan(31, segs, 102)
		require.Len(t, got, 1)
		require.Equal(t, "t1", got[0].GetGroupLabel().Channel)
	}
}
