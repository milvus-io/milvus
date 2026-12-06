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
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/gc"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	kvcatalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

type clusterReceiptTestKV struct {
	kv.MetaKv
	mu sync.Mutex
}

func (s *clusterReceiptTestKV) MultiSave(ctx context.Context, values map[string]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.MetaKv.MultiSave(ctx, values)
}

func (s *clusterReceiptTestKV) MultiSaveAndRemove(ctx context.Context, saves map[string]string, removes []string, guards ...predicates.Predicate) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, guard := range guards {
		old, err := s.MetaKv.Load(ctx, guard.Key())
		if err != nil {
			return err
		}
		if guard.Target() != predicates.PredTargetValueEqual || !guard.IsTrue(old) {
			return merr.ErrDataIntegrity
		}
	}
	return s.MetaKv.MultiSaveAndRemove(ctx, saves, removes)
}

func clusterTestOutput(t *testing.T, m *meta.Meta, inputID, id, rows int64) *meta.SegmentInfo {
	t.Helper()
	out := proto.Clone(m.GetSegment(t.Context(), inputID).SegmentInfo).(*datapb.SegmentInfo)
	out.ID, out.Level, out.IsInvisible, out.IsSorted = id, datapb.SegmentLevel_L2, true, true
	out.NumOfRows = rows
	out.ClusterGroupId = 1
	out.ClusterSnapshotVersion = 3
	out.VectorClusterLogs = []*datapb.FieldBinlog{{
		FieldID: 2,
		Binlogs: []*datapb.Binlog{{
			LogID:      45,
			EntriesNum: rows,
			LogPath:    metautil.BuildVectorClusterLogPath(m.ChunkManager.RootPath(), 10, 100, id, 2, 45),
		}},
	}}
	return meta.NewSegmentInfo(out)
}

func writeClusterTestSnapshot(t *testing.T, m *meta.Meta, _ int64, ref *clusteringpb.ClusterSnapshotRef) {
	t.Helper()
	ctx := t.Context()
	scope := ref.GetScope()
	prefix := metautil.BuildClusterStatsSnapshotDir(m.ChunkManager.RootPath(), scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), ref.GetVersion())
	countsBytes, err := clusterutil.MarshalVectorClusterCounts([]int64{5})
	require.NoError(t, err)
	s := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:   clusterutil.SnapshotFormatVersion,
		Scope:           ref.GetScope(),
		Version:         ref.GetVersion(),
		TopologyVersion: clusterutil.EffectiveRefTopologyVersion(ref),
		DataType:        schemapb.DataType_FloatVector,
		GroupLiveRows:   map[int64]int64{1: 5},
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        "L2",
				Dim:               1,
				ClusterIds:        []int64{1},
				ClusterGroupIds:   []int64{1},
				CentroidsFile:     prefix + "centroids.bin",
				CentroidsFileSize: 4,
				ClusterCountFile:  prefix + "cluster_counts.bin",
				HeadIndexFiles:    []string{prefix + "head"},
				HeadIndexVersion:  1,
				HeadIndexParams:   map[string]string{"index_type": "FLAT"},
			},
		},
	}
	b, err := proto.Marshal(s)
	require.NoError(t, err)
	for key, data := range map[string][]byte{
		ref.GetPath():                    b,
		s.GetVector().CentroidsFile:      make([]byte, 4),
		s.GetVector().ClusterCountFile:   countsBytes,
		s.GetVector().HeadIndexFiles[0]:  {1},
	} {
		require.NoError(t, m.ChunkManager.Write(ctx, key, data))
	}
}

func seedClusterPublication(t *testing.T) (*meta.Meta, *model.SegmentChangeGroup) {
	t.Helper()
	ctx := t.Context()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	catalog := m.Catalog.(*kvcatalog.Catalog)
	catalog.MetaKv = &clusterReceiptTestKV{MetaKv: catalog.MetaKv}
	m.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	coll := &meta.CollectionInfo{ID: 10, Partitions: []int64{100}, VChannelNames: []string{"ch"}, Schema: readinessVectorSchema()}
	m.AddCollection(coll)
	m.DataViewManager = dataview.NewManager(m.Catalog.(dataview.Catalog), nil, dataview.WithClusterScopeValidator(m.ClusterScopeLive))
	_, err = m.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 10, VChannels: []string{"ch"}})
	require.NoError(t, err)
	parent := &datapb.SegmentInfo{
		ID: 2001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch", NumOfRows: 5,
		Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, IsSorted: true,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: 40}}}},
	}
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(parent)))
	_, err = m.DataViewManager.RecomputeNow(ctx, 10, m.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 100, FieldId: 2, Channel: "ch"}
	snap := &clusteringpb.ClusterSnapshotRef{
		Scope:           scope,
		Version:         3,
		TopologyVersion: 3,
		Path:            metautil.BuildClusterStatsSnapshotPath(m.ChunkManager.RootPath(), 10, 100, "ch", 2, 3),
	}
	writeClusterTestSnapshot(t, m, 3, snap)

	out := clusterTestOutput(t, m, 2001, 1001, 5)
	require.NoError(t, m.AddSegment(ctx, out))
	g := meta.NewTestGroup()
	g.SourceJobID = 3
	g.Source, g.VChannel = model.SegmentChangeSourceClustering, "ch"
	g.State = model.SegmentChangeStateReady
	g.NewSegmentIDs = []int64{1001}
	g.SupersededSegmentIDs = []int64{2001}
	g.Cluster = &model.ClusterChangeState{
		Kind:              model.ClusterChangeKindTopologyReplace,
		TopologyVersion:   3,
		PublishedSnapshot: snap,
	}
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g))
	return m, g
}

func TestClusterPublicationShuffleRefreshStatsCASAndRepairHealth(t *testing.T) {
	ctx := t.Context()

	t.Run("R0 publication, RefreshStats CAS, and concurrent Shuffle", func(t *testing.T) {
		m, g := seedClusterPublication(t)
		collector := &gc.GarbageCollector{Meta: m}
		require.NotNil(t, m.GetSegmentChangeGroupBySegmentID(ctx, 1001))
		require.Contains(t, collector.DataViewCompactionProtectionForTest(nil), int64(1001))

		// Publish R0 into DataView.
		require.NoError(t, m.PublishGroup(ctx, g, meta.NewMockAllocator(t)))
		require.Nil(t, m.GetSegmentChangeGroupBySegmentID(ctx, 1001))
		require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(ctx, 10, g.GroupID).State)
		r0Ref := g.Cluster.PublishedSnapshot

		// RefreshStats performs direct CAS update v3 -> v4 (TopologyVersion stays 3).
		v4Ref := &clusteringpb.ClusterSnapshotRef{
			Scope:           r0Ref.GetScope(),
			Version:         4,
			TopologyVersion: 3,
			Path:            metautil.BuildClusterStatsSnapshotPath(m.ChunkManager.RootPath(), 10, 100, "ch", 2, 4),
		}
		writeClusterTestSnapshot(t, m, 4, v4Ref)
		require.NoError(t, m.DataViewManager.UpdateClusterStatsSnapshot(ctx, r0Ref, v4Ref))

		// New L1 arrives; single-stage ClusterShuffleCompaction targets TopologyVersion=3
		// even though Snapshot.Version advanced to 4!
		l1 := proto.Clone(m.GetSegment(ctx, 2001).SegmentInfo).(*datapb.SegmentInfo)
		l1.ID, l1.State = 2002, commonpb.SegmentState_Flushed
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(l1)))
		candidate, commit, _, err := m.DataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{
			CollectionID: 10,
			Segments:     []dataview.LoadableSegment{{SegmentID: 2002, VChannel: "ch", PartitionID: 100}},
		})
		require.NoError(t, err)
		require.NoError(t, m.Catalog.(dataview.Catalog).SaveDataView(ctx, candidate))
		commit()

		outShuffle := clusterTestOutput(t, m, 2002, 1002, 5)
		outShuffle.ClusterSnapshotVersion = 3
		require.NoError(t, m.AddSegment(ctx, outShuffle))
		shuffleGroup := &model.SegmentChangeGroup{
			GroupID:              99,
			SourceJobID:          99,
			CollectionID:         10,
			PartitionID:          100,
			VChannel:             "ch",
			Source:               model.SegmentChangeSourceClusterShuffle,
			State:                model.SegmentChangeStateReady,
			NewSegmentIDs:        []int64{1002},
			SupersededSegmentIDs: []int64{2002},
			Cluster: &model.ClusterChangeState{
				Kind:             model.ClusterChangeKindShuffle,
				TopologyVersion:  3,
				ExpectedSnapshot: r0Ref,
			},
		}
		require.NoError(t, m.AddSegmentChangeGroup(ctx, shuffleGroup))
		require.NoError(t, m.PublishGroup(ctx, shuffleGroup, meta.NewMockAllocator(t)))

		latest, err := m.DataViewManager.Latest(ctx, 10)
		require.NoError(t, err)
		defer latest.Deref()
		part := dataview.ClusterPartition(latest.DataView(), r0Ref.GetScope())
		require.Equal(t, []int64{1001, 1002}, part.GetSegmentIds())
		require.True(t, proto.Equal(v4Ref, part.GetClusterStats()[0]), "shuffle must not overwrite RefreshStats snapshot v4")
	})

	t.Run("In-memory per-group VectorClusterScoreCache drives repair shuffle planning", func(t *testing.T) {
		m, g := seedClusterPublication(t)
		require.NoError(t, m.PublishGroup(ctx, g, meta.NewMockAllocator(t)))
		scope := g.Cluster.PublishedSnapshot.GetScope()

		// Record degraded score for group 1 at (topo=3, centroids=3) in pure in-memory cache.
		m.UpdateClusterGroupScores(scope, 3, 3, map[int64]float64{1: 0.10})
		score, ok := m.GetClusterGroupScore(scope, 1, 3, 3)
		require.True(t, ok)
		require.Equal(t, 0.10, score)

		// Per-group version isolation: measuring group 1 at v4 does NOT mask unmeasured group 2 at v4.
		m.UpdateClusterGroupScores(scope, 3, 4, map[int64]float64{2: 0.95})
		_, ok = m.GetClusterGroupScore(scope, 1, 3, 4)
		require.False(t, ok)
		score1v3, ok := m.GetClusterGroupScore(scope, 1, 3, 3)
		require.True(t, ok)
		require.Equal(t, 0.10, score1v3)

		// Reloading Meta starts with an empty in-memory score cache (never persisted to etcd).
		reloaded := reloadSegmentChangeMeta(t, m)
		_, ok = reloaded.GetClusterGroupScore(scope, 1, 3, 3)
		require.False(t, ok)

		// Policy plans a ClusterShuffleCompaction repair task for degraded group 1.
		setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
		setSegmentChangeTestParam(t, &Params.DataCoordCfg.ClusteringCompactionEnable, "true")
		setSegmentChangeTestParam(t, &Params.CommonCfg.EnableVectorClusteringKey, "true")
		coll := m.GetCollection(10)
		coll.Schema = proto.Clone(coll.Schema).(*schemapb.CollectionSchema)
		coll.Schema.Fields[1].IsClusteringKey = true
		handler := meta.NewNMockHandler(t)
		handler.EXPECT().GetCollection(mock.Anything, int64(10)).Return(coll, nil)
		pol := policy.NewClusteringCompactionPolicy(m, ctask.NewTestCompactionTaskMeta(t), nil, meta.NewMockAllocator(t), handler)
		// Simulate an older L2 segment (v1 < centroidsVersion=3) so repair shuffle is eligible.
		require.NoError(t, m.UpdateSegmentsInfo(ctx, func(pack *meta.UpdateSegmentPack) bool {
			pack.Get(1001).ClusterSnapshotVersion = 1
			return true
		}))
		idx, err := index.NewIndexMeta(ctx, m.Catalog, nil)
		require.NoError(t, err)
		require.NoError(t, idx.CreateIndex(ctx, &model.Index{
			CollectionID: 10,
			FieldID:      2,
			IndexID:      501,
			IndexName:    "vec_idx",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: "index_type", Value: "HNSW"},
				{Key: "metric_type", Value: "L2"},
			},
		}))
		pol.SetClusterIndexCatalogs(idx)
		// Auto trigger plans a ClusterShuffleCompaction repair task for degraded group 1.
		plans, _, err := pol.TriggerOneCollection(ctx, 10, false)
		require.NoError(t, err)
		require.NotEmpty(t, plans)
		plan := plans[0].(*policy.ClusteringSegmentsView)
		require.True(t, plan.ClusterPlan.IsShuffle)
		require.Equal(t, []int64{1}, plan.ClusterPlan.RepairGroupIDs)

		// Manual trigger always plans a full-scope Cluster Index rebuild replacing the published snapshot.
		manualPlans, _, err := pol.TriggerOneCollection(ctx, 10, true)
		require.NoError(t, err)
		require.NotEmpty(t, manualPlans)
		manualPlan := manualPlans[0].(*policy.ClusteringSegmentsView)
		require.False(t, manualPlan.ClusterPlan.IsShuffle)
		require.Equal(t, clusteringpb.AnalyzeMode_VectorClusterTrain, manualPlan.ClusterPlan.Mode)
		require.True(t, proto.Equal(g.Cluster.PublishedSnapshot, manualPlan.ClusterPlan.ExpectedSnapshot))
	})
}
