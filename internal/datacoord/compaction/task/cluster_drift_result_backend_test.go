//go:build cluster_backend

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

package task

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type driftTestView struct {
	dataview.DataViewRef
	view *viewpb.DataViewOfCollection
}

func (r driftTestView) DataView() *viewpb.DataViewOfCollection { return r.view }
func (r driftTestView) Deref()                                 {}

type driftTestManager struct {
	dataview.Manager
	ref driftTestView
}

func (m driftTestManager) Latest(context.Context, int64) (dataview.DataViewRef, error) {
	return m.ref, nil
}

func TestClusterDriftFinalOutput(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.CommonCfg.StorageType.Key, "local"))
	defer params.Reset(params.CommonCfg.StorageType.Key)
	require.NoError(t, params.Save(params.KnowhereConfig.ClusterType.Key, analyzecgowrapper.TestClusterBackend()))
	defer params.Reset(params.KnowhereConfig.ClusterType.Key)
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	m.ChunkManager = cm
	field := &schemapb.FieldSchema{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 0, Name: "row_id", DataType: schemapb.DataType_Int64},
		{FieldID: 1, Name: "ts", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		field,
	}}
	m.AddCollection(&meta.CollectionInfo{ID: 10, Schema: schema, Partitions: []int64{20}, VChannelNames: []string{"ch"}})
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch", FieldId: 102}
	ref := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 9, Path: metautil.BuildClusterStatsSnapshotPath(root, 10, 20, "ch", 102, 9)}
	candidate := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 10, Path: metautil.BuildClusterStatsSnapshotPath(root, 10, 20, "ch", 102, 10)}
	g := &model.SegmentChangeGroup{
		GroupID: 55, SourceJobID: 54, State: model.SegmentChangeStateStaged, Source: model.SegmentChangeSourceClustering,
		CollectionID: 10, PartitionID: 20, VChannel: "ch", SupersededSegmentIDs: []int64{1, 2}, NewSegmentIDs: []int64{4},
		Cluster: &model.ClusterChangeState{
			Attempt: 1, ExpectedSnapshot: ref, CandidateSnapshot: candidate, PublishedSnapshot: candidate,
		},
	}
	part := &viewpb.DataViewOfPartition{PartitionId: 20, SegmentIds: []int64{1, 2, 3}, ClusterStats: []*clusteringpb.ClusterSnapshotRef{ref}}
	shown := &viewpb.DataViewOfCollection{CollectionId: 10, Shards: []*viewpb.DataViewOfShard{{Vchannel: "ch", Partitions: []*viewpb.DataViewOfPartition{part}}}}
	m.DataViewManager = driftTestManager{ref: driftTestView{view: shown}}

	blob := func(p proto.Message) []byte { v, err := proto.Marshal(p); require.NoError(t, err); return v }
	keys := &clusteringpb.ClusteringCentroidsStats{}
	for _, x := range []float32{10, 77} {
		keys.Centroids = append(keys.Centroids, &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{x, 0}}}})
	}
	rawKeys := blob(keys)
	oldPrefix := metautil.ClusterAttemptPrefix(root, 40, 1)
	rawCounts, err := clusterutil.MarshalClusterCounts([]int64{3, 1})
	require.NoError(t, err)
	old := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion: 1, Version: 9, Scope: scope, MetricType: "L2", DataType: field.DataType, Dim: 2,
		ClusterIds: []int64{111, 222}, ClusterGroupIds: []int64{7, 8},
		CentroidsFile: oldPrefix + "keys", CentroidsFileSize: int64(len(rawKeys)),
		HeadIndexFiles: []string{oldPrefix + "head"}, HeadIndexVersion: 1, HeadIndexParams: map[string]string{"index_type": "FLAT"},
		ClusterCountFile: oldPrefix + "cluster_counts",
	}
	require.NoError(t, cm.Write(ctx, ref.Path, blob(old)))
	require.NoError(t, cm.Write(ctx, old.CentroidsFile, rawKeys))
	require.NoError(t, cm.Write(ctx, old.ClusterCountFile, rawCounts))

	for id := int64(1); id <= 3; id++ {
		n := int64(1)
		if id == 3 {
			n = 3
		}
		s := &datapb.SegmentInfo{
			ID: id, CollectionID: 10, PartitionID: 20, InsertChannel: "ch",
			State: commonpb.SegmentState_Flushed, NumOfRows: n, Level: datapb.SegmentLevel_L1, IsSorted: true,
			Binlogs: []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{LogID: id + 10}}}},
		}
		if id != 1 {
			grp := int64(7)
			if id == 2 {
				grp = 8
			}
			s.Level = datapb.SegmentLevel_L2
			s.ClusterFieldId = 102
			s.ClusterGroupId = grp
			s.ClusterSnapshotVersion = 5
			s.ClusterStatsLogs = []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{LogID: 23, EntriesNum: n}}}}
		}
		m.Segments.SetSegment(id, meta.NewSegmentInfo(s))
	}

	plan := &datapb.CompactionTask{
		PlanID: 54, Type: datapb.CompactionType_ClusteringCompaction, AnalyzeTaskID: 60,
		CollectionID: 10, PartitionID: 20, Channel: "ch", ClusteringKeyField: field,
		Schema: schema, InputSegments: g.SupersededSegmentIDs,
		AnalyzeMode: clusteringpb.AnalyzeMode_AssignOnly, ExpectedSnapshot: ref, ClusterAttempt: 1,
	}
	g.Cluster.InputDigest, err = m.FreezeClusterInputs(ctx, g)
	require.NoError(t, err)
	require.NoError(t, validateGlobalSources(ctx, m, plan))

	out := &datapb.SegmentInfo{
		ID: 4, CollectionID: 10, PartitionID: 20, InsertChannel: "ch",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, NumOfRows: 2,
		IsSorted: true, IsInvisible: true, StorageVersion: storage.StorageV2,
		Binlogs:        []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{LogID: 40}}}},
		ClusterFieldId: 102, ClusterGroupId: 7, ClusterSnapshotVersion: 9,
		ClusterStatsLogs: []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{LogID: 41, EntriesNum: 2}}}},
	}
	m.Segments.SetSegment(4, meta.NewSegmentInfo(out))

	// Segment 2's L2 row migrated from bucket 1 (222) -> bucket 0 (111), so histCounts = [3+1, 1-1] = [4, 0],
	// plus 1 surviving L1 vector [30, 0] in bucket 0 -> centroid 0 = (4*10 + 30)/5 = 14, nextCounts = [5, 0]!
	partialBytes, err := clusterutil.MarshalDriftPartial(&clusterutil.DriftPartial{
		Dim:           2,
		Offsets:       []uint32{0},
		Counts:        []uint64{1},
		Sums:          []float64{30, 0},
		L2CountDeltas: map[uint32]int64{0: 1, 1: -1},
	})
	require.NoError(t, err)
	partialPath := metautil.BuildClusterDriftPartialPath(root, 54, 1)
	require.NoError(t, cm.Write(ctx, partialPath, partialBytes))

	next, centroids, nextCounts, changed, countsChanged, err := computeClusterSuccessor(ctx, m, plan, g)
	require.NoError(t, err)
	require.True(t, changed)
	require.True(t, countsChanged)
	require.Equal(t, int64(10), next.Version)
	require.Equal(t, int64(10), next.CentroidsVersion)
	require.Equal(t, []float32{14, 0}, centroids.Centroids[0].GetFloatVector().Data)
	require.Equal(t, []float32{77, 0}, centroids.Centroids[1].GetFloatVector().Data)
	require.Equal(t, []int64{5, 0}, nextCounts)

	// Empty L1 partial with L2 count delta marks countsChanged=true while centroidsChanged=false.
	l2OnlyPartial, err := clusterutil.MarshalDriftPartial(&clusterutil.DriftPartial{
		Dim:           2,
		L2CountDeltas: map[uint32]int64{0: -1},
	})
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, partialPath, l2OnlyPartial))
	sameKeys, centroids, l2Counts, changed, countsChanged, err := computeClusterSuccessor(ctx, m, plan, g)
	require.NoError(t, err)
	require.False(t, changed)
	require.True(t, countsChanged)
	require.Nil(t, centroids)
	require.Equal(t, []int64{2, 1}, l2Counts)
	require.True(t, proto.Equal(sameKeys, old))

	// Completely empty partial (e.g. all L1 rows deleted, no L2 delta) preserves old snapshot unchanged.
	emptyPartial, err := clusterutil.MarshalDriftPartial(&clusterutil.DriftPartial{Dim: 2})
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, partialPath, emptyPartial))
	same, centroids, _, changed, countsChanged, err := computeClusterSuccessor(ctx, m, plan, g)
	require.NoError(t, err)
	require.False(t, changed)
	require.False(t, countsChanged)
	require.Nil(t, centroids)
	require.True(t, proto.Equal(same, old))

	// Corrupted partial fails closed.
	require.NoError(t, cm.Write(ctx, partialPath, []byte{1}))
	_, _, _, _, _, err = computeClusterSuccessor(ctx, m, plan, g)
	require.Error(t, err)
}
