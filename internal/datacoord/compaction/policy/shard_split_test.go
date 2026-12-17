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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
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
