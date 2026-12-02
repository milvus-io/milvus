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

package datacoord

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestClusterReservationsSkipMissingSegmentWarnings(t *testing.T) {
	logs := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "warn", Format: "text"})
	ids := make([]int64, 512)
	for i := range ids {
		ids[i] = 4000 + int64(i)
	}
	m, group := reserveClusterTraining(t, ids)
	require.Len(t, group.NewSegmentIDs, len(ids))
	for _, id := range ids {
		require.True(t, m.ClusterOutputReserved(id))
	}
	require.NotContains(t, logs.String(), "segment not found")
}

func TestClusterMixPublicationPreservesPruningAndNPA(t *testing.T) {
	cfg := &paramtable.Get().DataCoordCfg.SegmentChangeEnabled
	old := cfg.SwapTempValue("true")
	t.Cleanup(func() { cfg.SwapTempValue(old) })
	for _, kind := range []string{"deletions", "V3 upgrade"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			m, trained := seedClusterPublication(t)
			require.NoError(t, m.PublishGroup(ctx, trained, meta.NewMockAllocator(t)))
			ref := trained.Cluster.PublishedSnapshot
			task := &datapb.CompactionTask{Type: datapb.CompactionType_MixCompaction, PlanID: 6100, CollectionID: 10, PartitionID: 100, Channel: "ch", InputSegments: []int64{1001}, Schema: readinessVectorSchema()}
			afterDeletes := clusterTestOutput(t, m, 1001, 6101, 3)
			result := &datapb.CompactionSegment{
				SegmentID:              6101,
				NumOfRows:              3,
				ClusterFieldId:         afterDeletes.GetClusterFieldId(),
				ClusterGroupId:         afterDeletes.GetClusterGroupId(),
				ClusterSnapshotVersion: afterDeletes.GetClusterSnapshotVersion(),
				ClusterStatsLogs:       afterDeletes.GetClusterStatsLogs(),
				InsertLogs:             afterDeletes.Binlogs,
				IsSorted:               true,
			}
			if kind == "V3 upgrade" {
				base := m.ChunkManager.RootPath() + "/insert_log/10/100/6101"
				result.NumOfRows = 5
				result.StorageVersion = storage.StorageV3
				result.Manifest = packed.MarshalManifestPath(base, 1)
				result.InsertLogs = nil
				result.ClusterStatsLogs = nil
			}
			task.Channel = "foreign"
			_, err := m.CompleteCompactionMutation(ctx, task, &datapb.CompactionPlanResult{Segments: []*datapb.CompactionSegment{result}})
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			task.Channel = "ch"
			_, err = m.CompleteCompactionMutation(ctx, task, &datapb.CompactionPlanResult{Segments: []*datapb.CompactionSegment{result}})
			require.NoError(t, err)
			group, err := m.GetCompactionChangeGroup(task)
			require.NoError(t, err)
			require.NotNil(t, group)
			group.State = model.SegmentChangeStateReady
			require.NoError(t, m.UpdateSegmentChangeGroup(ctx, group))
			require.NoError(t, m.PublishGroup(ctx, group, meta.NewMockAllocator(t)))
			latest, err := m.DataViewManager.Latest(ctx, 10)
			require.NoError(t, err)
			defer latest.Deref()
			part := dataview.ClusterPartition(latest.DataView(), ref.Scope)
			require.Equal(t, []int64{6101}, part.GetSegmentIds())
			projection, err := m.LoadableProjection(ctx, 10, latest.DataView())
			require.NoError(t, err)
			require.Len(t, projection, 1)
			binding := projection[0].ClusterBinding
			require.Equal(t, int64(1), binding.GetClusterGroupId())
			require.Equal(t, result.ClusterFieldId, binding.GetClusterFieldId())
			seg := m.GetSegment(ctx, 6101)
			require.Equal(t, ref.GetVersion(), seg.GetClusterSnapshotVersion())
			if kind == "V3 upgrade" {
				require.Empty(t, seg.GetClusterStatsLogs(), "V3 cluster row stats live in the LOON manifest, not catalog binlogs")
			} else {
				require.Len(t, seg.GetClusterStatsLogs(), 1)
			}
			digest, err := m.FreezeClusterInputs(ctx, &model.SegmentChangeGroup{
				Source:               model.SegmentChangeSourceClustering,
				SourceJobID:          7200,
				CollectionID:         10,
				PartitionID:          100,
				VChannel:             "ch",
				SupersededSegmentIDs: []int64{6101},
				Cluster:              &model.ClusterChangeState{ExpectedSnapshot: ref, PublishedSnapshot: ref},
			})
			require.NoError(t, err)
			require.NotEmpty(t, digest)
		})
	}
}
