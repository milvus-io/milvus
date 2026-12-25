package datacoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestStreamingNodeGlobalResourcesUseRetainedDataView(t *testing.T) {
	ctx := t.Context()
	info := &model.GlobalStatsInfo{
		Key:     model.GlobalStatsKey{CollectionID: 1, VChannel: "v1", FieldID: 102, GlobalID: 1},
		Version: 1, Format: model.GlobalStatsFormatMap, Main: 101,
	}
	old := &viewpb.DataViewOfCollection{
		CollectionId: 1, DataVersion: &viewpb.DataVersion{StreamingVersion: 1},
		Shards: []*viewpb.DataViewOfShard{{Vchannel: "v1", Partitions: []*viewpb.DataViewOfPartition{
			{PartitionId: 2, SegmentIds: []int64{3, 4}, SegmentManifestVersions: []int64{7, 9}},
		}}, {Vchannel: "v2"}},
	}
	first := info.IntoProto()
	first.LegacyPartitions = []*viewpb.GlobalStatsLegacyPartition{{PartitionId: 2, SegmentIds: []int64{3}}}
	other := info.Clone()
	other.Key.VChannel, other.Main = "v2", 999
	dataview.BindGlobalStats(old, []*viewpb.GlobalStatsInfo{first, other.IntoProto()})
	current := &viewpb.DataViewOfCollection{
		CollectionId: 1, DataVersion: &viewpb.DataVersion{StreamingVersion: 2},
		Shards: []*viewpb.DataViewOfShard{{Vchannel: "v1"}, {Vchannel: "v2"}},
	}
	info.Version, info.Main = 2, 102
	empty := other.Clone()
	empty.Key.FieldID, empty.Version, empty.Main = 202, 0, 0
	pending := info.IntoProto()
	pending.Ref.Field.FieldId = 103
	pending.HasUnresolvedSegments = true
	dataview.BindGlobalStats(current, []*viewpb.GlobalStatsInfo{info.IntoProto(), other.IntoProto(), empty.IntoProto(), pending})
	manager, err := dataview.RecoverManager(ctx, &catalogkv.Catalog{}, func(context.Context, int64) (bool, error) { return true, nil },
		nil, nil, nil, dataview.WithListedDataViews([]*viewpb.DataViewOfCollection{old, current}))
	require.NoError(t, err)
	// No segment metadata is needed to resolve descriptors, including legacy manifest revisions.
	s := &Server{dataViewManager: manager}
	s.stateCode.Store(commonpb.StateCode_Healthy)
	req := &datapb.GetStreamingNodeQueryViewResourcesRequest{
		CollectionId: 1, Vchannel: "v1", DataVersion: old.DataVersion, GlobalStats: old.Shards[0].GlobalStats,
	}
	resp, err := s.GetStreamingNodeQueryViewResources(ctx, req)
	require.NoError(t, merr.CheckRPCCall(resp, err))
	require.Len(t, resp.GlobalStats, 1)
	require.EqualValues(t, 101, resp.GlobalStats[0].Main)
	require.Equal(t, map[int64]int64{3: 7}, resp.LegacyManifestVersions)
	require.Empty(t, resp.Bm25Resources)

	req.DataVersion = current.DataVersion
	resp, err = s.GetStreamingNodeQueryViewResources(ctx, req)
	require.Error(t, merr.CheckRPCCall(resp, err), "must not serve another version of the same Global")
	req.GlobalStats = []*viewpb.FieldGlobalStatsRef{pending.Ref.Field}
	resp, err = s.GetStreamingNodeQueryViewResources(ctx, req)
	require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrServiceNotReady)
	require.Empty(t, resp.GlobalStats)
	req.Vchannel, req.GlobalStats = "v2", current.Shards[1].GlobalStats[1:]
	resp, err = s.GetStreamingNodeQueryViewResources(ctx, req)
	require.NoError(t, merr.CheckRPCCall(resp, err))
	require.Len(t, resp.GlobalStats, 1)
	require.Zero(t, resp.GlobalStats[0].Ref.Field.Version)
	require.Empty(t, resp.LegacyManifestVersions)
	req.DataVersion = &viewpb.DataVersion{StreamingVersion: 100}
	resp, err = s.GetStreamingNodeQueryViewResources(ctx, req)
	require.Error(t, merr.CheckRPCCall(resp, err))
}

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
	s := &Server{dataViewManager: manager, meta: &meta.Meta{Segments: meta.NewSegmentsInfo(store), MetaStore: store}}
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
	s := &Server{dataViewManager: manager, meta: &meta.Meta{Segments: meta.NewSegmentsInfo(store), MetaStore: store}}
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

func TestLegacyGlobalResourcesResolveRetainedSegmentIDs(t *testing.T) {
	store := metacache.NewMetaStore(nil)
	s := &Server{meta: &meta.Meta{Segments: meta.NewSegmentsInfo(store), MetaStore: store}}
	s.stateCode.Store(commonpb.StateCode_Healthy)
	s.meta.Segments.SetSegment(3, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 3, CollectionID: 1, PartitionID: 2,
		InsertChannel: "v1", State: commonpb.SegmentState_Dropped, StorageVersion: storage.StorageV3,
		ManifestPath: packed.MarshalManifestPath("segments/3", 9),
	}))
	s.meta.Segments.SetSegment(4, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 4, CollectionID: 1, PartitionID: 7,
		InsertChannel: "v1", Bm25Statslogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 42}}}},
	}))
	req := &datapb.GetStreamingNodeQueryViewResourcesRequest{CollectionId: 1, Vchannel: "v1", LegacySegmentVersions: map[int64]int64{3: 7, 4: 0}}
	resp, err := s.GetStreamingNodeQueryViewResources(t.Context(), req)
	require.NoError(t, merr.CheckRPCCall(resp, err))
	require.Len(t, resp.Bm25Resources, 2)
	require.Equal(t, packed.MarshalManifestPath("segments/3", 7), resp.Bm25Resources[0].GetManifestPath())
	file, err := binlog.BuildLogPath(storage.BM25Binlog, 1, 7, 4, 100, 42)
	require.NoError(t, err)
	require.Equal(t, file, resp.Bm25Resources[1].GetBm25Binlogs()[0].GetBinlogs()[0].GetLogPath())
	req.LegacySegmentVersions = map[int64]int64{5: 0}
	resp, err = s.GetStreamingNodeQueryViewResources(t.Context(), req)
	require.ErrorIs(t, merr.CheckRPCCall(resp, err), merr.ErrSegmentNotFound)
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
