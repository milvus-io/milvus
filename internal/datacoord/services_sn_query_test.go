package datacoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestStreamingNodeResourcesRespectDataViewManifest(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	version := &viewpb.DataVersion{StreamingVersion: 1}
	view := &viewpb.DataViewOfCollection{CollectionId: 1, DataVersion: version, Shards: []*viewpb.DataViewOfShard{{Vchannel: "v1", Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 2, SegmentIds: []int64{3, 4, 5}, SegmentManifestVersions: []int64{7, 0, 9}}}}}}
	patch := mockey.Mock(metastore.ListDataViews).Return([]*viewpb.DataViewOfCollection{view}, nil).Build()
	defer patch.UnPatch()
	manager, err := dataview.RecoverManager(ctx, &catalogkv.Catalog{}, func(context.Context, int64) (bool, error) { return true, nil }, nil, nil, nil)
	require.NoError(t, err)
	store := metacache.NewMetaStore(nil)
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("files").Maybe()
	s := &Server{dataViewManager: manager, meta: &meta.Meta{Segments: meta.NewSegmentsInfo(store), MetaStore: store, ChunkManager: cm}}
	s.stateCode.Store(commonpb.StateCode_Healthy)
	current := packed.CommittedManifestPath("segments", 9, 4096, "remote")
	for _, id := range []int64{3, 4, 5} {
		s.meta.Segments.SetSegment(id, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: 1, PartitionID: 2, InsertChannel: "v1", ManifestPath: current}))
	}
	resp, err := s.GetStreamingNodeQueryViewResources(ctx, &datapb.GetStreamingNodeQueryViewResourcesRequest{CollectionId: 1, Vchannel: "v1", DataVersion: version})
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Len(t, resp.GetBm25Resources(), 3)
	require.Equal(t, packed.MarshalManifestPath("segments", 7), resp.Bm25Resources[0].GetManifestPath(), "historical view must not read latest manifest")
	require.Equal(t, current, resp.Bm25Resources[1].GetManifestPath(), "version zero resolves current metadata")
	require.Equal(t, current, resp.Bm25Resources[2].GetManifestPath(), "pinning the current revision keeps its recorded size")
	require.Equal(t, current, s.meta.GetSegment(ctx, 3).GetManifestPath(), "shared metadata stays immutable")
	resp, err = s.GetStreamingNodeQueryViewResources(ctx, &datapb.GetStreamingNodeQueryViewResourcesRequest{CollectionId: 1, Vchannel: "v1", DataVersion: &viewpb.DataVersion{StreamingVersion: 100}})
	require.NoError(t, err)
	require.Error(t, merr.Error(resp.GetStatus()))
}

func TestStreamingNodeResourcesExpandBM25LogIDs(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	version := &viewpb.DataVersion{StreamingVersion: 1}
	view := &viewpb.DataViewOfCollection{CollectionId: 1, DataVersion: version, Shards: []*viewpb.DataViewOfShard{{Vchannel: "v1", Partitions: []*viewpb.DataViewOfPartition{{PartitionId: 2, SegmentIds: []int64{3}, SegmentManifestVersions: []int64{0}}}}}}
	patch := mockey.Mock(metastore.ListDataViews).Return([]*viewpb.DataViewOfCollection{view}, nil).Build()
	defer patch.UnPatch()
	manager, err := dataview.RecoverManager(ctx, &catalogkv.Catalog{}, func(context.Context, int64) (bool, error) { return true, nil }, nil, nil, nil)
	require.NoError(t, err)
	logs := []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 42}, {LogID: 43, LogPath: "existing/path/43"}}}}
	store := metacache.NewMetaStore(nil)
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("files").Maybe()
	s := &Server{dataViewManager: manager, meta: &meta.Meta{Segments: meta.NewSegmentsInfo(store), MetaStore: store, ChunkManager: cm}}
	s.stateCode.Store(commonpb.StateCode_Healthy)
	s.meta.Segments.SetSegment(3, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 3, CollectionID: 1, PartitionID: 2, InsertChannel: "v1", Bm25Statslogs: logs}))
	resp, err := s.GetStreamingNodeQueryViewResources(ctx, &datapb.GetStreamingNodeQueryViewResourcesRequest{CollectionId: 1, Vchannel: "v1", DataVersion: version})
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Len(t, resp.Bm25Resources, 1)
	paths, err := packed.NewStatsResolver("", packed.CreateStorageConfig()).WithBM25Logs(resp.Bm25Resources[0].Bm25Binlogs).BM25StatsPaths()
	require.NoError(t, err)
	expected, err := binlog.BuildLogPath(storage.BM25Binlog, 1, 2, 3, 100, 42)
	require.NoError(t, err)
	require.Equal(t, []string{expected, "existing/path/43"}, paths[100])
	require.Empty(t, logs[0].Binlogs[0].LogPath, "RPC must not mutate shared metadata")
	resp.Bm25Resources[0].Bm25Binlogs[0].Binlogs[1].LogPath = "caller-owned"
	require.Equal(t, "existing/path/43", logs[0].Binlogs[1].LogPath)
	// A V3 base resolves stats from its manifest, even when legacy descriptors
	// remain in metadata. Do not expand or transmit those unused paths.
	s.meta.Segments.SetSegment(3, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 3, CollectionID: 1, PartitionID: 2, InsertChannel: "v1", StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath("segments", 9), Bm25Statslogs: logs}))
	resp, err = s.GetStreamingNodeQueryViewResources(ctx, &datapb.GetStreamingNodeQueryViewResourcesRequest{CollectionId: 1, Vchannel: "v1", DataVersion: version})
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Empty(t, resp.Bm25Resources[0].GetBm25Binlogs())
	require.Equal(t, packed.MarshalManifestPath("segments", 9), resp.Bm25Resources[0].GetManifestPath())
}

func TestQueryViewCollectionIndexInfosResolveExactIDs(t *testing.T) {
	im := &index.IndexMeta{Indexes: map[int64]map[int64]*model.Index{
		1: {
			100: {CollectionID: 1, FieldID: 10, IndexID: 100, IndexName: "old", IsDeleted: true},
			101: {CollectionID: 1, FieldID: 10, IndexID: 101, IndexName: "new"},
			102: {CollectionID: 1, FieldID: 10, IndexID: 102, IndexName: "another-path"},
		},
	}}
	s := &Server{meta: &meta.Meta{IndexCatalog: im}, domainMetas: domainMetas{indexMeta: im}}
	current := s.GetQueryViewCollectionIndexInfos(1)
	require.Len(t, current, 2)
	require.EqualValues(t, 101, current[0].GetIndexID())
	exact := s.GetQueryViewCollectionIndexInfos(1, 100, 102)
	require.Len(t, exact, 2)
	require.EqualValues(t, 100, exact[0].GetIndexID())
	require.EqualValues(t, 102, exact[1].GetIndexID())
	exact[0].IndexName = "caller-owned"
	require.Equal(t, "old", s.GetQueryViewCollectionIndexInfos(1, 100)[0].IndexName)
	require.Empty(t, s.GetQueryViewCollectionIndexInfos(1, 999))
	require.Empty(t, s.GetQueryViewCollectionIndexInfos(2, 100))
}

func mustPartitionClusterStats(t *testing.T, ref *clusteringpb.ClusterSnapshotRef) *viewpb.PartitionClusterStats {
	t.Helper()
	cs, _, err := dataview.SnapshotRefToPartitionStats(ref)
	require.NoError(t, err)
	return cs
}

func TestGetStreamingNodeQueryViewResourcesZeroSegmentsReturnsClusterStats(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	version := &viewpb.DataVersion{StreamingVersion: 3, CompactVersion: 1}
	ref2 := &clusteringpb.ClusterSnapshotRef{
		Scope:   &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "v1", FieldId: 101},
		Version: 1,
		Path:    "files/cluster_snapshot/1/2/v1/101/1/1-uuid2/snapshot",
	}
	ref3 := &clusteringpb.ClusterSnapshotRef{
		Scope:   &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 3, Channel: "v1", FieldId: 101},
		Version: 4,
		Path:    "files/cluster_snapshot/1/3/v1/101/1/4-uuid3/snapshot",
	}
	view := &viewpb.DataViewOfCollection{
		CollectionId: 1,
		DataVersion:  version,
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel: "v1",
			Partitions: []*viewpb.DataViewOfPartition{
				{PartitionId: 2, ClusterStats: []*viewpb.PartitionClusterStats{mustPartitionClusterStats(t, ref2)}},
				{PartitionId: 3, ClusterStats: []*viewpb.PartitionClusterStats{mustPartitionClusterStats(t, ref3)}},
			},
		}},
	}
	patch := mockey.Mock(metastore.ListDataViews).Return([]*viewpb.DataViewOfCollection{view}, nil).Build()
	defer patch.UnPatch()
	manager, err := dataview.RecoverManager(ctx, &catalogkv.Catalog{}, func(context.Context, int64) (bool, error) { return true, nil }, nil, nil, nil)
	require.NoError(t, err)
	store := metacache.NewMetaStore(nil)
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("files").Maybe()
	s := &Server{dataViewManager: manager, meta: &meta.Meta{Segments: meta.NewSegmentsInfo(store), MetaStore: store, ChunkManager: cm}}
	s.stateCode.Store(commonpb.StateCode_Healthy)

	// 0-segment view across all partitions still returns all partition ClusterSnapshotRefs.
	resp, err := s.GetStreamingNodeQueryViewResources(ctx, &datapb.GetStreamingNodeQueryViewResourcesRequest{
		CollectionId: 1,
		Vchannel:     "v1",
		DataVersion:  version,
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Empty(t, resp.GetBm25Resources())
	require.Empty(t, resp.GetClusterResources())
	require.Len(t, resp.GetClusterStats(), 2)
	require.EqualValues(t, 2, resp.GetClusterStats()[0].GetScope().GetPartitionId())
	require.EqualValues(t, 3, resp.GetClusterStats()[1].GetScope().GetPartitionId())

	// Caller mutation must not corrupt in-memory DataView state.
	resp.ClusterStats[0].Path = "mutated"

	// Partition-filtered 0-segment view returns only matching partition ClusterSnapshotRefs.
	filtered, err := s.GetStreamingNodeQueryViewResources(ctx, &datapb.GetStreamingNodeQueryViewResourcesRequest{
		CollectionId: 1,
		Vchannel:     "v1",
		DataVersion:  version,
		PartitionIds: []int64{2},
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(filtered.GetStatus()))
	require.Len(t, filtered.GetClusterStats(), 1)
	require.Equal(t, ref2.GetPath(), filtered.GetClusterStats()[0].GetPath())
}

func TestGetStreamingNodeQueryViewResourcesClusterResources(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	version := &viewpb.DataVersion{StreamingVersion: 5, CompactVersion: 2}
	snapRef := &clusteringpb.ClusterSnapshotRef{
		Scope:   &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "v1", FieldId: 101},
		Version: 7,
		Path:    "files/cluster_snapshot/1/2/v1/101/1/7-uuid/snapshot",
	}
	view := &viewpb.DataViewOfCollection{
		CollectionId: 1,
		DataVersion:  version,
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel: "v1",
			Partitions: []*viewpb.DataViewOfPartition{{
				PartitionId:             2,
				SegmentIds:              []int64{10, 11, 12, 13, 14},
				SegmentManifestVersions: []int64{0, 0, 0, 0, 6},
				ClusterStats:            []*viewpb.PartitionClusterStats{mustPartitionClusterStats(t, snapRef)},
			}},
		}},
	}
	patch := mockey.Mock(metastore.ListDataViews).Return([]*viewpb.DataViewOfCollection{view}, nil).Build()
	defer patch.UnPatch()
	manager, err := dataview.RecoverManager(ctx, &catalogkv.Catalog{}, func(context.Context, int64) (bool, error) { return true, nil }, nil, nil, nil)
	require.NoError(t, err)
	store := metacache.NewMetaStore(nil)
	segIndexes := typeutil.NewConcurrentMap[int64, *typeutil.ConcurrentMap[int64, *model.SegmentIndex]]()
	putSegIdx := func(si *model.SegmentIndex) {
		inner, _ := segIndexes.GetOrInsert(si.SegmentID, typeutil.NewConcurrentMap[int64, *model.SegmentIndex]())
		inner.Insert(si.IndexID, si)
	}
	putSegIdx(&model.SegmentIndex{SegmentID: 11, CollectionID: 1, PartitionID: 2, IndexID: 501, BuildID: 901, IndexState: commonpb.IndexState_Finished, IndexType: "HNSW"})
	// Empty record.IndexType falls back to definition IndexParams ("AUTOINDEX").
	putSegIdx(&model.SegmentIndex{SegmentID: 12, CollectionID: 1, PartitionID: 2, IndexID: 501, BuildID: 902, IndexState: commonpb.IndexState_Finished})
	// Unfinished index on an indexed field fails open with UnknownVectorIndexType.
	putSegIdx(&model.SegmentIndex{SegmentID: 13, CollectionID: 1, PartitionID: 2, IndexID: 501, BuildID: 903, IndexState: commonpb.IndexState_InProgress, IndexType: "DISKANN"})
	im := &index.IndexMeta{
		Indexes: map[int64]map[int64]*model.Index{
			1: {
				// Collection declares AUTOINDEX on field 101; segment tasks resolve physical index types!
				501: {
					CollectionID: 1,
					FieldID:      101,
					IndexID:      501,
					IndexName:    "vec_idx",
					IndexParams:  []*commonpb.KeyValuePair{{Key: "index_type", Value: "AUTOINDEX"}},
				},
			},
		},
		SegmentIndexes: segIndexes,
	}
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("files").Maybe()
	s := &Server{
		dataViewManager: manager,
		meta:            &meta.Meta{Segments: meta.NewSegmentsInfo(store), MetaStore: store, IndexCatalog: im, ChunkManager: cm},
		domainMetas:     domainMetas{indexMeta: im},
	}
	s.stateCode.Store(commonpb.StateCode_Healthy)

	// Seg 10: Unclustered L1 segment (cluster_group_id == 0) -> omitted from ClusterResources.
	s.meta.Segments.SetSegment(10, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 10, CollectionID: 1, PartitionID: 2, InsertChannel: "v1", NumOfRows: 500,
	}))
	// Seg 11: V2 normal Vector L2 segment with compressed LogID + LogSize.
	s.meta.Segments.SetSegment(11, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 11, CollectionID: 1, PartitionID: 2, InsertChannel: "v1", NumOfRows: 1200,
		ClusterGroupId: 21, ClusterSnapshotVersion: 7,
		VectorClusterLogs: []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{LogID: 8001, LogSize: 4096, EntriesNum: 1200}},
		}},
	}))
	// Seg 12: V2 normal Vector L2 segment with uncompressed LogPath + LogSize.
	s.meta.Segments.SetSegment(12, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 12, CollectionID: 1, PartitionID: 2, InsertChannel: "v1", NumOfRows: 800,
		ClusterGroupId: 22, ClusterSnapshotVersion: 6,
		VectorClusterLogs: []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{
				LogPath: metautil.BuildVectorClusterLogPath("files", 1, 2, 12, 101, 8002),
				LogSize: 2048,
			}},
		}},
	}))
	// Seg 13: V2 Scalar or pure-NULL is_null_group L2 segment (0 MCLV).
	s.meta.Segments.SetSegment(13, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 13, CollectionID: 1, PartitionID: 2, InsertChannel: "v1", NumOfRows: 300,
		ClusterGroupId: 99, ClusterSnapshotVersion: 7,
	}))
	// Seg 14: StorageV3 clustered L2 segment pinned to historical manifest revision 6 with IndexSummaries.
	s.meta.Segments.SetSegment(14, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 14, CollectionID: 1, PartitionID: 2, InsertChannel: "v1", NumOfRows: 2500,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.CommittedManifestPath("segments/14", 9, 8192, "remote"),
		ClusterGroupId: 23, ClusterSnapshotVersion: 7,
		IndexSummaries: []*datapb.SegmentIndexSummary{{
			IndexId:   501,
			BuildId:   904,
			IndexType: "EXTERNAL_ANN",
		}},
		VectorClusterLogs: []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{LogID: 9999, LogSize: 9999}},
		}},
	}))

	resp, err := s.GetStreamingNodeQueryViewResources(ctx, &datapb.GetStreamingNodeQueryViewResourcesRequest{
		CollectionId: 1,
		Vchannel:     "v1",
		DataVersion:  version,
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Len(t, resp.GetBm25Resources(), 5)
	require.Len(t, resp.GetClusterStats(), 1)
	require.EqualValues(t, 7, resp.GetClusterStats()[0].GetVersion())

	got := resp.GetClusterResources()
	require.Len(t, got, 4)

	require.EqualValues(t, 11, got[0].GetSegmentId())
	require.EqualValues(t, 2, got[0].GetPartitionId())
	require.EqualValues(t, 21, got[0].GetClusterGroupId())
	require.EqualValues(t, 7, got[0].GetClusterSnapshotVersion())
	require.EqualValues(t, 1200, got[0].GetNumRows())
	require.EqualValues(t, 8001, got[0].GetMclvLogId())
	require.EqualValues(t, 4096, got[0].GetMclvFileSize())
	require.Empty(t, got[0].GetManifestPath())
	require.Equal(t, "AUTOINDEX", got[0].GetIndexType())

	require.EqualValues(t, 12, got[1].GetSegmentId())
	require.EqualValues(t, 22, got[1].GetClusterGroupId())
	require.EqualValues(t, 6, got[1].GetClusterSnapshotVersion())
	require.EqualValues(t, 800, got[1].GetNumRows())
	require.EqualValues(t, 8002, got[1].GetMclvLogId())
	require.EqualValues(t, 2048, got[1].GetMclvFileSize())
	require.Empty(t, got[1].GetManifestPath())
	require.Equal(t, "AUTOINDEX", got[1].GetIndexType())

	require.EqualValues(t, 13, got[2].GetSegmentId())
	require.EqualValues(t, 99, got[2].GetClusterGroupId())
	require.EqualValues(t, 300, got[2].GetNumRows())
	require.Zero(t, got[2].GetMclvLogId())
	require.Zero(t, got[2].GetMclvFileSize())
	require.Empty(t, got[2].GetManifestPath())
	require.Equal(t, "AUTOINDEX", got[2].GetIndexType())

	require.EqualValues(t, 14, got[3].GetSegmentId())
	require.EqualValues(t, 23, got[3].GetClusterGroupId())
	require.EqualValues(t, 2500, got[3].GetNumRows())
	require.Zero(t, got[3].GetMclvLogId())
	require.Zero(t, got[3].GetMclvFileSize())
	require.Equal(t, packed.MarshalManifestPath("segments/14", 6), got[3].GetManifestPath())
	require.Equal(t, "AUTOINDEX", got[3].GetIndexType())
}

func TestGetStreamingNodeQueryViewResourcesIsolatesMalformedSegmentMCLVWithoutFailingBM25(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	version := &viewpb.DataVersion{StreamingVersion: 8, CompactVersion: 3}
	snapRef := &clusteringpb.ClusterSnapshotRef{
		Scope:   &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "v1", FieldId: 101},
		Version: 2,
		Path:    "files/cluster_snapshot/1/2/v1/101/1/2-uuid/snapshot",
	}
	view := &viewpb.DataViewOfCollection{
		CollectionId: 1,
		DataVersion:  version,
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel: "v1",
			Partitions: []*viewpb.DataViewOfPartition{{
				PartitionId:             2,
				SegmentIds:              []int64{21, 22, 23},
				SegmentManifestVersions: []int64{0, 0, 0},
				ClusterStats:            []*viewpb.PartitionClusterStats{mustPartitionClusterStats(t, snapRef)},
			}},
		}},
	}
	patch := mockey.Mock(metastore.ListDataViews).Return([]*viewpb.DataViewOfCollection{view}, nil).Build()
	defer patch.UnPatch()
	manager, err := dataview.RecoverManager(ctx, &catalogkv.Catalog{}, func(context.Context, int64) (bool, error) { return true, nil }, nil, nil, nil)
	require.NoError(t, err)
	store := metacache.NewMetaStore(nil)
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("files").Maybe()
	s := &Server{dataViewManager: manager, meta: &meta.Meta{Segments: meta.NewSegmentsInfo(store), MetaStore: store, ChunkManager: cm}}
	s.stateCode.Store(commonpb.StateCode_Healthy)

	bm25Logs := []*datapb.FieldBinlog{{FieldID: 200, Binlogs: []*datapb.Binlog{{LogID: 77}}}}
	// Seg 21: Healthy Vector L2 segment + BM25 stats.
	s.meta.Segments.SetSegment(21, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 21, CollectionID: 1, PartitionID: 2, InsertChannel: "v1", NumOfRows: 100,
		Bm25Statslogs:  bm25Logs,
		ClusterGroupId: 10, ClusterSnapshotVersion: 2,
		VectorClusterLogs: []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{LogID: 9021, LogSize: 1024}},
		}},
	}))
	// Seg 22: Malformed Vector L2 segment with 2 MCLV binlogs (violates single-file invariant).
	s.meta.Segments.SetSegment(22, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 22, CollectionID: 1, PartitionID: 2, InsertChannel: "v1", NumOfRows: 250,
		Bm25Statslogs:  bm25Logs,
		ClusterGroupId: 20, ClusterSnapshotVersion: 2,
		VectorClusterLogs: []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{LogID: 9022, LogSize: 512}, {LogID: 9023, LogSize: 512}},
		}},
	}))
	// Seg 23: Malformed Vector L2 segment with unparseable MCLV LogPath and LogID == 0.
	s.meta.Segments.SetSegment(23, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 23, CollectionID: 1, PartitionID: 2, InsertChannel: "v1", NumOfRows: 400,
		Bm25Statslogs:  bm25Logs,
		ClusterGroupId: 30, ClusterSnapshotVersion: 2,
		VectorClusterLogs: []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{LogPath: "corrupt/not-a-numeric-log-id", LogSize: 768}},
		}},
	}))

	resp, err := s.GetStreamingNodeQueryViewResources(ctx, &datapb.GetStreamingNodeQueryViewResourcesRequest{
		CollectionId: 1,
		Vchannel:     "v1",
		DataVersion:  version,
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()), "malformed single-segment MCLV must not fail shared BM25/Cluster RPC")
	require.Len(t, resp.GetBm25Resources(), 3)
	for _, bm25Res := range resp.GetBm25Resources() {
		require.Len(t, bm25Res.GetBm25Binlogs(), 1)
	}

	got := resp.GetClusterResources()
	require.Len(t, got, 3)
	// Seg 21 stays healthy.
	require.EqualValues(t, 21, got[0].GetSegmentId())
	require.EqualValues(t, 10, got[0].GetClusterGroupId())
	require.EqualValues(t, 100, got[0].GetNumRows())
	require.EqualValues(t, 9021, got[0].GetMclvLogId())
	require.EqualValues(t, 1024, got[0].GetMclvFileSize())

	// Seg 22 & Seg 23 emit zero MCLV descriptors so SN isolates ONLY groups 20 and 30 into FallbackGroups.
	require.EqualValues(t, 22, got[1].GetSegmentId())
	require.EqualValues(t, 2, got[1].GetPartitionId())
	require.EqualValues(t, 20, got[1].GetClusterGroupId())
	require.EqualValues(t, 250, got[1].GetNumRows())
	require.Zero(t, got[1].GetMclvLogId())
	require.Zero(t, got[1].GetMclvFileSize())

	require.EqualValues(t, 23, got[2].GetSegmentId())
	require.EqualValues(t, 2, got[2].GetPartitionId())
	require.EqualValues(t, 30, got[2].GetClusterGroupId())
	require.EqualValues(t, 400, got[2].GetNumRows())
	require.Zero(t, got[2].GetMclvLogId())
	require.Zero(t, got[2].GetMclvFileSize())
}

func TestGetStreamingNodeQueryViewResourcesPreservesBM25AfterFunctionDrop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	version := &viewpb.DataVersion{StreamingVersion: 4, CompactVersion: 2}
	snapRef := &clusteringpb.ClusterSnapshotRef{
		Scope:   &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "v1", FieldId: 101},
		Version: 3,
		Path:    "files/cluster_snapshot/1/2/v1/101/1/3-uuid/snapshot",
	}
	view := &viewpb.DataViewOfCollection{
		CollectionId: 1,
		DataVersion:  version,
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel: "v1",
			Partitions: []*viewpb.DataViewOfPartition{{
				PartitionId:             2,
				SegmentIds:              []int64{31, 32},
				SegmentManifestVersions: []int64{0, 5},
				ClusterStats:            []*viewpb.PartitionClusterStats{mustPartitionClusterStats(t, snapRef)},
			}},
		}},
	}
	patch := mockey.Mock(metastore.ListDataViews).Return([]*viewpb.DataViewOfCollection{view}, nil).Build()
	defer patch.UnPatch()
	manager, err := dataview.RecoverManager(ctx, &catalogkv.Catalog{}, func(context.Context, int64) (bool, error) { return true, nil }, nil, nil, nil)
	require.NoError(t, err)
	store := metacache.NewMetaStore(nil)
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("files").Maybe()
	s := &Server{dataViewManager: manager, meta: &meta.Meta{Segments: meta.NewSegmentsInfo(store), MetaStore: store, ChunkManager: cm}}
	s.stateCode.Store(commonpb.StateCode_Healthy)

	bm25Logs := []*datapb.FieldBinlog{{FieldID: 200, Binlogs: []*datapb.Binlog{{LogID: 88}}}}
	s.meta.Segments.SetSegment(31, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 31, CollectionID: 1, PartitionID: 2, InsertChannel: "v1", NumOfRows: 100,
		Bm25Statslogs:  bm25Logs,
		ClusterGroupId: 10, ClusterSnapshotVersion: 3,
		VectorClusterLogs: []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{LogID: 9031, LogSize: 512}},
		}},
	}))
	s.meta.Segments.SetSegment(32, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 32, CollectionID: 1, PartitionID: 2, InsertChannel: "v1", NumOfRows: 200,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.CommittedManifestPath("segments/32", 7, 4096, "remote"),
	}))

	// 1. After BM25 function DDL drop (latest schema has no BM25 function): historical QueryView must STILL receive
	//    persisted Bm25Resources alongside ClusterStats and ClusterResources so retained IDF oracles do not degrade.
	store.PutCollection(&metacache.CollectionInfo{
		ID: 1,
		Schema: &schemapb.CollectionSchema{
			Name: "post_bm25_drop",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
			},
		},
	})
	respNoBM25, err := s.GetStreamingNodeQueryViewResources(ctx, &datapb.GetStreamingNodeQueryViewResourcesRequest{
		CollectionId: 1,
		Vchannel:     "v1",
		DataVersion:  version,
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(respNoBM25.GetStatus()))
	require.Len(t, respNoBM25.GetBm25Resources(), 2)
	require.Len(t, respNoBM25.GetBm25Resources()[0].GetBm25Binlogs(), 1)
	require.NotEmpty(t, respNoBM25.GetBm25Resources()[0].GetBm25Binlogs()[0].GetBinlogs()[0].GetLogPath())
	require.Equal(t, packed.MarshalManifestPath("segments/32", 5), respNoBM25.GetBm25Resources()[1].GetManifestPath())
	require.Len(t, respNoBM25.GetClusterStats(), 1)
	require.Len(t, respNoBM25.GetClusterResources(), 1)
	require.EqualValues(t, 31, respNoBM25.GetClusterResources()[0].GetSegmentId())
	require.EqualValues(t, 9031, respNoBM25.GetClusterResources()[0].GetMclvLogId())

	// 2. BM25 collection: full Bm25Resources are built and expanded alongside ClusterStats and ClusterResources.
	store.PutCollection(&metacache.CollectionInfo{
		ID: 1,
		Schema: &schemapb.CollectionSchema{
			Name: "with_bm25",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
				{FieldID: 102, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 200, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
			},
			Functions: []*schemapb.FunctionSchema{{
				Name:           "bm25_fn",
				Type:           schemapb.FunctionType_BM25,
				InputFieldIds:  []int64{102},
				OutputFieldIds: []int64{200},
			}},
		},
	})
	respWithBM25, err := s.GetStreamingNodeQueryViewResources(ctx, &datapb.GetStreamingNodeQueryViewResourcesRequest{
		CollectionId: 1,
		Vchannel:     "v1",
		DataVersion:  version,
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(respWithBM25.GetStatus()))
	require.Len(t, respWithBM25.GetBm25Resources(), 2)
	require.Len(t, respWithBM25.GetBm25Resources()[0].GetBm25Binlogs(), 1)
	require.NotEmpty(t, respWithBM25.GetBm25Resources()[0].GetBm25Binlogs()[0].GetBinlogs()[0].GetLogPath())
	require.Equal(t, packed.MarshalManifestPath("segments/32", 5), respWithBM25.GetBm25Resources()[1].GetManifestPath())
	require.Len(t, respWithBM25.GetClusterStats(), 1)
	require.Len(t, respWithBM25.GetClusterResources(), 1)
}

func buildTestRoutingIndexMeta(
	defs map[int64]*model.Index,
	perSeg map[int64]map[int64]*model.SegmentIndex,
) *index.IndexMeta {
	segMap := typeutil.NewConcurrentMap[int64, *typeutil.ConcurrentMap[int64, *model.SegmentIndex]]()
	for segID, tasks := range perSeg {
		inner := typeutil.NewConcurrentMap[int64, *model.SegmentIndex]()
		for idxID, si := range tasks {
			inner.Insert(idxID, si)
		}
		segMap.Insert(segID, inner)
	}
	return &index.IndexMeta{
		Indexes:        map[int64]map[int64]*model.Index{1: defs},
		SegmentIndexes: segMap,
	}
}

func TestGetActiveFieldIndexTypeResolvesLatestLiveDefinition(t *testing.T) {
	var nilIM *index.IndexMeta
	require.Equal(t, "", nilIM.GetActiveFieldIndexType(1, 101))

	im := buildTestRoutingIndexMeta(map[int64]*model.Index{
		501: {
			CollectionID: 1,
			FieldID:      101,
			IndexID:      501,
			IndexParams:  []*commonpb.KeyValuePair{{Key: "index_type", Value: "HNSW"}},
		},
		502: {
			CollectionID: 1,
			FieldID:      101,
			IndexID:      502,
			IndexParams:  []*commonpb.KeyValuePair{{Key: "index_type", Value: "FLAT"}},
		},
		503: {
			CollectionID: 1,
			FieldID:      101,
			IndexID:      503,
			IsDeleted:    true,
			IndexParams:  []*commonpb.KeyValuePair{{Key: "index_type", Value: "DISKANN"}},
		},
		601: {
			CollectionID: 1,
			FieldID:      202,
			IndexID:      601,
			IndexParams:  []*commonpb.KeyValuePair{{Key: "index_type", Value: meta.InvalidIndexType}},
		},
	}, nil)
	require.Equal(t, "FLAT", im.GetActiveFieldIndexType(1, 101), "latest non-deleted definition must win, including FLAT")
	require.Equal(t, "", im.GetActiveFieldIndexType(1, 202), "InvalidIndexType must resolve to empty string")
	require.Equal(t, "", im.GetActiveFieldIndexType(1, 999))
}

func TestGetStreamingNodeQueryViewResourcesOmitsIndexTypeWhenOnlyDeletedDefinitionRemains(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	version := &viewpb.DataVersion{StreamingVersion: 1}
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "v1", FieldId: 101}
	ref := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 1,
		Path:    metautil.BuildClusterStatsSnapshotAttemptPath("files", 1, 2, "v1", 101, 1, 1, "att1"),
	}
	view := &viewpb.DataViewOfCollection{
		CollectionId: 1,
		DataVersion:  version,
		Shards: []*viewpb.DataViewOfShard{{
			Vchannel: "v1",
			Partitions: []*viewpb.DataViewOfPartition{{
				PartitionId:             2,
				SegmentIds:              []int64{3},
				SegmentManifestVersions: []int64{0},
				ClusterStats:            []*viewpb.PartitionClusterStats{mustPartitionClusterStats(t, ref)},
			}},
		}},
	}
	patch := mockey.Mock(metastore.ListDataViews).Return([]*viewpb.DataViewOfCollection{view}, nil).Build()
	defer patch.UnPatch()
	manager, err := dataview.RecoverManager(ctx, &catalogkv.Catalog{}, func(context.Context, int64) (bool, error) { return true, nil }, nil, nil, nil)
	require.NoError(t, err)

	segMap := typeutil.NewConcurrentMap[int64, *typeutil.ConcurrentMap[int64, *model.SegmentIndex]]()
	perSeg := typeutil.NewConcurrentMap[int64, *model.SegmentIndex]()
	perSeg.Insert(501, &model.SegmentIndex{
		SegmentID:    3,
		CollectionID: 1,
		PartitionID:  2,
		IndexID:      501,
		BuildID:      77,
		IndexState:   commonpb.IndexState_Finished,
		IndexType:    "FLAT",
	})
	segMap.Insert(3, perSeg)
	im := &index.IndexMeta{
		Indexes: map[int64]map[int64]*model.Index{
			1: {
				501: {CollectionID: 1, FieldID: 101, IndexID: 501, IsDeleted: true, IndexParams: []*commonpb.KeyValuePair{{Key: "index_type", Value: "FLAT"}}},
			},
		},
		SegmentIndexes: segMap,
	}
	store := metacache.NewMetaStore(nil)
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("files").Maybe()
	s := &Server{
		dataViewManager: manager,
		meta:            &meta.Meta{Segments: meta.NewSegmentsInfo(store), MetaStore: store, IndexCatalog: im, ChunkManager: cm},
		domainMetas:     domainMetas{indexMeta: im},
	}
	s.stateCode.Store(commonpb.StateCode_Healthy)
	s.meta.Segments.SetSegment(3, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:                     3,
		CollectionID:           1,
		PartitionID:            2,
		InsertChannel:          "v1",
		NumOfRows:              100,
		ClusterGroupId:         10,
		ClusterSnapshotVersion: 1,
		VectorClusterLogs:      []*datapb.FieldBinlog{{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 88, MemorySize: 512}}}},
	}))

	resp, err := s.GetStreamingNodeQueryViewResources(ctx, &datapb.GetStreamingNodeQueryViewResourcesRequest{
		CollectionId: 1,
		Vchannel:     "v1",
		DataVersion:  version,
	})
	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.Len(t, resp.GetClusterResources(), 1)
	require.Equal(t, "", resp.GetClusterResources()[0].GetIndexType())
}
