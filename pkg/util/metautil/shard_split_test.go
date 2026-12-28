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

package metautil

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestShardSplitTaskKey(t *testing.T) {
	if got := ShardSplitTaskKey(12, 34); got != "datacoord-meta/shard-split-task/12/34" {
		t.Fatalf("unexpected key %q", got)
	}
	require.Equal(t, "datacoord-meta/shard-split-active/", ShardSplitActivePrefix)
}

func TestSplitL0MustCommitAgainstItsSwitchCut(t *testing.T) {
	draining := &datapb.ShardSplitTaskInfo{
		TaskId:         19,
		State:          datapb.ShardSplitTaskState_ShardSplitDraining,
		SwitchTimeTick: 55,
	}
	makeJob := func(tsk *datapb.ShardSplitTaskInfo, tick uint64) *datapb.CompactionTask {
		return &datapb.CompactionTask{
			SplitRouting:        HashSplitRoutingTag(tsk),
			SplitSwitchTimeTick: tsk.GetSwitchTimeTick(),
			Pos:                 &msgpb.MsgPosition{Timestamp: tick},
		}
	}
	job := makeJob(draining, 55)
	require.True(t, CanCommitSplitL0(draining, job))
	for _, change := range []func(*datapb.ShardSplitTaskInfo){
		func(t *datapb.ShardSplitTaskInfo) { t.SwitchTimeTick++ },
		func(t *datapb.ShardSplitTaskInfo) { t.TaskId++ },
		func(t *datapb.ShardSplitTaskInfo) { t.CollectionDropping = true },
		func(t *datapb.ShardSplitTaskInfo) { t.State = datapb.ShardSplitTaskState_ShardSplitSwitching },
		func(t *datapb.ShardSplitTaskInfo) { t.State = datapb.ShardSplitTaskState_ShardSplitRetiringSource },
	} {
		stale := proto.CloneOf(draining)
		change(stale)
		require.False(t, CanCommitSplitL0(stale, job))
	}
	require.False(t, CanCommitSplitL0(draining, makeJob(draining, 0)))
	require.False(t, CanCommitSplitL0(draining, makeJob(draining, 56)))
}

func TestBuildHashSplitRoutingAndIndexShardResidues(t *testing.T) {
	owners := map[string][]uint32{"t0": {0}, "t1": {2}}
	built := BuildHashSplitRouting(7, "src", []string{"t0", "t1"}, 4, owners)
	owners["t0"][0] = 9
	require.Equal(t, []*datapb.ShardResidues{
		{Vchannel: "t0", Residues: []uint32{0}},
		{Vchannel: "t1", Residues: []uint32{2}},
	}, built.GetTargets())

	byChannel, ok := IndexShardResidues(built.GetTargets())
	require.True(t, ok)
	require.Equal(t, map[string][]uint32{"t0": {0}, "t1": {2}}, byChannel)

	_, ok = IndexShardResidues([]*datapb.ShardResidues{{Vchannel: ""}})
	require.False(t, ok)
	_, ok = IndexShardResidues([]*datapb.ShardResidues{{Vchannel: "dup"}, {Vchannel: "dup"}})
	require.False(t, ok)

	require.Nil(t, HashSplitRoutingTag(nil))
	tagged := HashSplitRoutingTag(&datapb.ShardSplitTaskInfo{
		TaskId:          11,
		SourceVchannel:  "src",
		TargetVchannels: []string{"t0", "t1"},
	})
	require.Equal(t, []*datapb.ShardResidues{{Vchannel: "t0"}, {Vchannel: "t1"}}, tagged.GetTargets())
}
