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
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func TestVectorClusteringSnapshotImmutableMetricAndSegmentOnlyRebuild(t *testing.T) {
	initStreamingSystem(t)
	ctx := context.Background()
	const (
		collID    = UniqueID(10)
		partID    = UniqueID(20)
		fieldID   = UniqueID(101)
		origIdxID = UniqueID(5001)
	)

	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.DataViewManager = dataview.NewManager(mt.Catalog, nil)
	analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, mt.Catalog)
	require.NoError(t, err)

	var wakeCount atomic.Int64
	mt.SetClusterMaintenanceNotifier(func(notifiedCollID int64) {
		if notifiedCollID == collID {
			wakeCount.Add(1)
		}
	})

	var nextAllocID atomic.Int64
	nextAllocID.Store(6000)
	alloc := meta.NewMockAllocator(t)
	alloc.EXPECT().AllocID(mock.Anything).RunAndReturn(func(context.Context) (int64, error) {
		return nextAllocID.Add(1), nil
	}).Maybe()

	mixCoord := mocks.NewMixCoord(t)
	mixCoord.EXPECT().ShowLoadCollections(mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{
		Status:        merr.Success(),
		CollectionIDs: nil, // unloaded collection permits DropIndex -> CreateIndex segment rebuild
	}, nil).Maybe()

	s := &Server{
		meta: mt,
		domainMetas: domainMetas{
			indexMeta:   dm.IndexMeta,
			analyzeMeta: analyzeMeta,
		},
		broker:                    broker.NewMockBroker(t),
		allocator:                 alloc,
		mixCoord:                  mixCoord,
		indexEngineVersionManager: index.NewTestVersionManager(),
		notifyIndexChan:           make(chan UniqueID, 8),
	}
	RegisterDDLCallbacks(s)
	s.stateCode.Store(commonpb.StateCode_Healthy)

	schema := &schemapb.CollectionSchema{
		Name: "vec_cluster_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:         fieldID,
				Name:            "vec",
				DataType:        schemapb.DataType_FloatVector,
				IsClusteringKey: true,
				TypeParams:      []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
			},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            collID,
		DatabaseName:  "default",
		Schema:        schema,
		Partitions:    []int64{partID},
		VChannelNames: []string{"ch-1"},
	})
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: collID,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)

	// Seed an L2 group-owned segment carrying MCLV and an active COSINE HNSW index + V=1 COSINE ClusterStatsSnapshot.
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:                     901,
		CollectionID:           collID,
		PartitionID:            partID,
		InsertChannel:          "ch-1",
		State:                  commonpb.SegmentState_Flushed,
		Level:                  datapb.SegmentLevel_L2,
		NumOfRows:              1000,
		ClusterGroupId:         701,
		ClusterSnapshotVersion: 1,
		Binlogs: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{
				LogID:      10,
				EntriesNum: 1000,
				LogSize:    1024,
				MemorySize: 1024,
			}},
		}},
		VectorClusterLogs: []*datapb.FieldBinlog{{
			FieldID: fieldID,
			Binlogs: []*datapb.Binlog{{
				LogID:      1,
				LogPath:    "files/vector_cluster_log/10/20/901/101/1",
				EntriesNum: 1000,
			}},
		}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, collID, mt.LoadableProjection)
	require.NoError(t, err)
	require.NoError(t, dm.IndexMeta.CreateIndex(ctx, &model.Index{
		CollectionID: collID,
		FieldID:      fieldID,
		IndexID:      origIdxID,
		IndexName:    "vec_idx",
		TypeParams:   []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "COSINE"},
		},
	}))

	scope := &clusteringpb.ClusterScope{CollectionId: collID, PartitionId: partID, Channel: "ch-1", FieldId: fieldID}
	dir := metautil.BuildClusterStatsSnapshotAttemptDir(mt.ChunkManager.RootPath(), collID, partID, "ch-1", fieldID, 888, 1, "att0")
	snapPath := dir + metautil.ClusterSnapshotFile
	snapObj, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        1,
		AnalyzeVersion: 888,
		AnalyzeTime:    1,
		DataType:       schemapb.DataType_FloatVector,
		Groups:         []*clusteringpb.GroupState{{GroupId: 701, TotalCentroids: 2, GroupTotalRows: 1000}},
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				Dim:               4,
				MetricType:        "COSINE",
				NumCentroids:      2,
				CentroidsFile:     dir + metautil.ClusterCentroidsFile,
				CentroidsFileSize: 64,
				HeadIndexFiles:    []string{dir + "head/index"},
				HeadIndexVersion:  1,
				HeadIndexParams:   map[string]string{"index_type": "HNSW", "metric_type": "COSINE"},
			},
		},
	})
	require.NoError(t, err)
	rawSnap, err := snapObj.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, mt.ChunkManager.Write(ctx, snapPath, rawSnap))
	snapRef := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: snapPath}
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, snapRef))

	// 1. DropIndex drops ONLY the segment-level index; ClusterStatsSnapshot and L2 segment ownership/MCLV stay intact.
	dropStatus, err := s.DropIndex(ctx, &indexpb.DropIndexRequest{
		CollectionID: collID,
		IndexName:    "vec_idx",
	})
	require.NoError(t, err)
	require.True(t, merr.Ok(dropStatus), dropStatus.GetReason())
	require.Empty(t, dm.IndexMeta.GetIndexesForCollection(collID, "vec_idx"))

	lease, err := mt.DataViewManager.Latest(ctx, collID)
	require.NoError(t, err)
	part := dataview.ClusterPartition(lease.DataView(), scope)
	require.NotNil(t, part)
	require.Len(t, part.GetClusterStats(), 1)
	require.EqualValues(t, 1, part.GetClusterStats()[0].GetVersion())
	lease.Deref()
	segAfterDrop := mt.GetSegment(ctx, 901)
	require.EqualValues(t, 701, segAfterDrop.GetClusterGroupId())
	require.Len(t, segAfterDrop.GetVectorClusterLogs(), 1)

	// 2. Rebuilding with same-metric FLAT is allowed while ClusterStatsSnapshot exists (C-02),
	// then drop it so the subsequent mismatched-metric check runs cleanly.
	flatStatus, err := s.CreateIndex(ctx, &indexpb.CreateIndexRequest{
		CollectionID: collID,
		FieldID:      fieldID,
		IndexName:    "vec_flat_idx",
		TypeParams:   []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "FLAT"},
			{Key: common.MetricTypeKey, Value: "COSINE"},
		},
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(flatStatus))
	dropFlatStatus, err := s.DropIndex(ctx, &indexpb.DropIndexRequest{
		CollectionID: collID,
		IndexName:    "vec_flat_idx",
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(dropFlatStatus))

	// 3. Rebuilding with a different metric_type (L2 != COSINE) must be rejected.
	mismatchStatus, err := s.CreateIndex(ctx, &indexpb.CreateIndexRequest{
		CollectionID: collID,
		FieldID:      fieldID,
		IndexName:    "vec_l2_idx",
		TypeParams:   []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "IVF_FLAT"},
			{Key: common.MetricTypeKey, Value: "L2"},
			{Key: "nlist", Value: "16"},
		},
	})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(mismatchStatus), merr.ErrParameterInvalid)
	require.Contains(t, mismatchStatus.GetReason(), "cannot be replaced")

	// 4. Rebuilding with a different ANN index type (IVF_FLAT) and the SAME metric_type (COSINE) succeeds
	// and fires Meta.NotifyClusterMaintenance(collID) via createIndexV2AckCallback!
	beforeWake := wakeCount.Load()
	rebuildStatus, err := s.CreateIndex(ctx, &indexpb.CreateIndexRequest{
		CollectionID: collID,
		FieldID:      fieldID,
		IndexName:    "vec_ivf_idx",
		TypeParams:   []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "IVF_FLAT"},
			{Key: common.MetricTypeKey, Value: "COSINE"},
			{Key: "nlist", Value: "16"},
		},
	})
	require.NoError(t, err)
	require.True(t, merr.Ok(rebuildStatus), rebuildStatus.GetReason())
	require.Len(t, dm.IndexMeta.GetIndexesForCollection(collID, "vec_ivf_idx"), 1)
	require.Greater(t, wakeCount.Load(), beforeWake, "createIndexV2AckCallback must notify cluster maintenance controller")
}
