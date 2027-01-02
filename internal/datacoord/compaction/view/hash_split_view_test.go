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

package view

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestCompactionGroupLabelSplitTargetIsolation(t *testing.T) {
	mixed := &CompactionGroupLabel{
		CollectionID: 10,
		PartitionID:  20,
		Channel:      "p0_10v0",
	}
	targetA := &CompactionGroupLabel{
		CollectionID: 10,
		PartitionID:  20,
		Channel:      "p0_10v0",
		SplitTarget:  "p1_10v1",
	}
	targetACopy := &CompactionGroupLabel{
		CollectionID: 10,
		PartitionID:  20,
		Channel:      "p0_10v0",
		SplitTarget:  "p1_10v1",
	}
	targetB := &CompactionGroupLabel{
		CollectionID: 10,
		PartitionID:  20,
		Channel:      "p0_10v0",
		SplitTarget:  "p2_10v2",
	}

	require.Equal(t, "20-p0_10v0", mixed.Key())
	require.Equal(t, "20-p0_10v0/p1_10v1", targetA.Key())
	require.Equal(t, "coll=10, part=20, channel=p0_10v0", mixed.String())
	require.Equal(t, "coll=10, part=20, channel=p0_10v0, splitTarget=p1_10v1", targetA.String())
	require.True(t, targetA.Equal(targetACopy))
	require.False(t, targetA.Equal(mixed))
	require.False(t, targetA.Equal(targetB))
	require.False(t, targetA.Equal(nil))

	views := GetViewsByInfo(
		meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            1,
			CollectionID:  10,
			PartitionID:   20,
			InsertChannel: "p0_10v0",
			State:         commonpb.SegmentState_Flushed,
			Level:         datapb.SegmentLevel_L1,
		}),
		meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:                  2,
			CollectionID:        10,
			PartitionID:         20,
			InsertChannel:       "p0_10v0",
			SplitTargetVchannel: "p1_10v1",
			State:               commonpb.SegmentState_Flushed,
			Level:               datapb.SegmentLevel_L1,
		}),
	)
	require.Len(t, views, 2)
	require.Equal(t, "", views[0].Label.SplitTarget)
	require.Equal(t, "p1_10v1", views[1].Label.SplitTarget)
	require.False(t, views[0].Label.Equal(views[1].Label))
}
