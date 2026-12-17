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

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestShardSplitAdoptionEvidence(t *testing.T) {
	if key := ShardSplitTaskKey(12, 34); key != "datacoord-meta/shard-split-task/12/34" {
		t.Fatal(key)
	}
	task := &datapb.ShardSplitTaskInfo{TaskId: 34, CollectionId: 12, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}, FenceTimeTick: 100, AdoptManifestChecksum: "adoption-checksum", TargetDataviewVersion: &viewpb.DataVersion{CompactVersion: 3}}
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
	task.AdoptManifestChecksum = ""
	if HasCommittedSplitAdoption(task, 12, 34, "b") {
		t.Fatal("missing adoption manifest checksum")
	}
	task.AdoptManifestChecksum = "adoption-checksum"
	task.TargetDataviewVersion = nil
	if HasCommittedSplitAdoption(task, 12, 34, "b") {
		t.Fatal("missing committed view")
	}
}
