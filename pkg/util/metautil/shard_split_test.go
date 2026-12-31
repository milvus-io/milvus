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

import "testing"

func TestShardSplitTaskKey(t *testing.T) {
	if got := ShardSplitTaskKey(12, 34); got != "datacoord-meta/shard-split-task/12/34" {
		t.Fatalf("unexpected key %q", got)
	}
	if ShardSplitActivePrefix != "datacoord-meta/shard-split-active/" {
		t.Fatalf("unexpected active prefix %q", ShardSplitActivePrefix)
	}
	if got := ShardSplitActiveCollectionPrefix(12); got != "datacoord-meta/shard-split-active/12/" {
		t.Fatalf("unexpected active collection prefix %q", got)
	}
	if got := ShardSplitActiveKey(12, "p0_12v0"); got != "datacoord-meta/shard-split-active/12/p0_12v0" {
		t.Fatalf("unexpected active key %q", got)
	}
}
