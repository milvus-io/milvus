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

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
)

func TestClusterMaintenancePrivateChurnDiffNoDoubleCountAndNoMixFalsePositive(t *testing.T) {
	ctrl := newVectorClusterMaintenanceController(nil, nil, nil, nil, nil)
	key := meta.MakeClusterScopeKey(&clusteringpb.ClusterScope{
		CollectionId: 10, PartitionId: 100, Channel: "ch", FieldId: 2,
	})

	seg := func(id, rows, delta int64) *meta.SegmentInfo {
		var dls []*datapb.FieldBinlog
		if delta > 0 {
			dls = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{EntriesNum: delta}}}}
		}
		return meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:        id,
			NumOfRows: rows,
			Deltalogs: dls,
		})
	}

	// Frame 0 (baseline after R0, topo=3): seg 101 has 1000 rows, 0 delta.
	churn := ctrl.updatePrivateChurn(key, 3, map[int64][]*meta.SegmentInfo{
		1: {seg(101, 1000, 0)},
	})
	require.Empty(t, churn)

	// Frame 1: L0Compaction attaches 200 deleted rows to seg 101 -> churn += 200.
	churn = ctrl.updatePrivateChurn(key, 3, map[int64][]*meta.SegmentInfo{
		1: {seg(101, 1000, 200)},
	})
	require.EqualValues(t, 200, churn[1])

	// Frame 2: Intra-group MixCompaction compacts seg 101 -> seg 102 with 800 rows, 0 delta.
	// estLive is unchanged (800 == 800) -> MUST NOT double count the 200 deleted rows!
	churn = ctrl.updatePrivateChurn(key, 3, map[int64][]*meta.SegmentInfo{
		1: {seg(102, 800, 0)},
	})
	require.EqualValues(t, 200, churn[1])

	// Frame 3: Shuffle adds new seg 103 with 200 rows -> balanced churn (total estLive back to 1000),
	// yet privateChurn captures both the 200 deletes and 200 inserts = 400!
	churn = ctrl.updatePrivateChurn(key, 3, map[int64][]*meta.SegmentInfo{
		1: {seg(102, 800, 0), seg(103, 200, 0)},
	})
	require.EqualValues(t, 400, churn[1])

	// Frame 4: Pure intra-group MixCompaction merges seg 102 (800) + seg 103 (200) -> seg 104 (1000).
	// estLive unchanged (1000 == 1000) -> zero additional churn!
	churn = ctrl.updatePrivateChurn(key, 3, map[int64][]*meta.SegmentInfo{
		1: {seg(104, 1000, 0)},
	})
	require.EqualValues(t, 400, churn[1])

	// Frame 5: FullRebuild bumps TopologyVersion 3 -> 5 -> privateChurn resets cleanly.
	churn = ctrl.updatePrivateChurn(key, 5, map[int64][]*meta.SegmentInfo{
		1: {seg(201, 1000, 0)},
	})
	require.Empty(t, churn)
}

func TestFindSpatialNeighborGroupsMCCN(t *testing.T) {
	// 4 groups arranged along the X-axis:
	//   g10: (0, 0)
	//   g20: (1, 0)
	//   g30: (2, 0)
	//   g40: (100, 0)
	raw, err := clusterutil.MarshalFloat32CentroidsMCCN(
		[]float32{
			0, 0,
			1, 0,
			2, 0,
			100, 0,
		},
		4, 2, "L2",
	)
	require.NoError(t, err)

	gc := decodeGroupCentroidsFromMCCN(raw, []int64{10, 20, 30, 40}, "L2")
	require.NotNil(t, gc)
	require.Len(t, gc.groupIDs, 4)

	// Top-2 neighbors of g10 must be g20 and g30 (never the far outlier g40).
	neighbors := findSpatialNeighborGroups(gc, map[int64]struct{}{10: {}}, 2)
	require.Contains(t, neighbors, int64(20))
	require.Contains(t, neighbors, int64(30))
	require.NotContains(t, neighbors, int64(40))
	require.NotContains(t, neighbors, int64(10))
}
