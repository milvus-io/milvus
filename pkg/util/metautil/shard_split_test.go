package metautil

import (
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"testing"
)

func TestShardSplitAdoptionEvidence(t *testing.T) {
	if key := ShardSplitTaskKey(12, 34); key != "datacoord-meta/shard-split-task/12/34" {
		t.Fatal(key)
	}
	task := &datapb.ShardSplitTaskInfo{TaskId: 34, CollectionId: 12, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}, FenceTimeTick: 100, TargetDataviewVersion: &viewpb.DataVersion{CompactVersion: 3}}
	for i := datapb.ShardSplitTaskState_ShardSplitPlanning; i <= datapb.ShardSplitTaskState_ShardSplitAborted; i++ {
		task.State = i
		want := i >= datapb.ShardSplitTaskState_ShardSplitActivating && i <= datapb.ShardSplitTaskState_ShardSplitDone
		if got := HasCommittedSplitAdoption(task, 12, 34, "b"); got != want {
			t.Fatalf("%s: got %t", i, got)
		}
	}
	task.State = datapb.ShardSplitTaskState_ShardSplitActivating
	if HasCommittedSplitAdoption(task, 12, 34, "s") || HasCommittedSplitAdoption(task, 11, 34, "a") || HasCommittedSplitAdoption(task, 12, 35, "a") || HasCommittedSplitAdoption(nil, 12, 34, "b") {
		t.Fatal("accepted different split")
	}
	task.TargetDataviewVersion = nil
	if HasCommittedSplitAdoption(task, 12, 34, "b") {
		t.Fatal("missing committed view")
	}
}
