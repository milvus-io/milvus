package datacoord

import (
	"context"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	streamingcatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func anchorFixture(t *testing.T) (*ServerHandler, *datapb.SnapshotShardCapture) {
	t.Helper()
	m := compactionAdmissionMeta(t)
	m.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	s := &Server{meta: m, domainMetas: domainMetas{indexMeta: m.IndexCatalog.(*index.IndexMeta)}, dataViewManager: m.DataViewManager}
	s.UpdateStateCode(commonpb.StateCode_Healthy)
	s.SetCollectionDroppedChecker(func(context.Context, int64) (bool, error) { return false, nil })
	return &ServerHandler{s: s}, &datapb.SnapshotShardCapture{SnapshotId: 42, CollectionId: 1, Vchannel: "v1", LocalCut: &msgpb.MsgPosition{ChannelName: "v1", Timestamp: 100}}
}

func anchorL0(id int64, start, end uint64) *meta.SegmentInfo {
	return meta.NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: 1, PartitionID: 1, InsertChannel: "v1", Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Flushed, StartPosition: &msgpb.MsgPosition{Timestamp: start}, DmlPosition: &msgpb.MsgPosition{Timestamp: end}, Deltalogs: []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogID: id, LogSize: 2}}}}})
}

func TestSnapshotAnchorL0PublicationInterleavings(t *testing.T) {
	h, c := anchorFixture(t)
	m := h.s.meta
	parent := admissionSegment(1)
	parent.ManifestPath = packed.MarshalManifestPath("base", 1)
	parent.StorageVersion = storage.StorageV3
	m.Segments.PublishSegments([]*meta.SegmentInfo{parent, anchorL0(2, 60, 80), anchorL0(3, 100, 110), anchorL0(4, 20, 50)})
	v, release, err := h.s.PinLatest(t.Context(), 1)
	require.NoError(t, err)
	defer release()
	capture := proto.CloneOf(c)
	data, err := h.CaptureDataViewShard(t.Context(), capture, v)
	require.NoError(t, err)
	require.Nil(t, data)
	require.Equal(t, []int64{2}, capture.L0SegmentIds)
	result := &snapshotstorage.SnapshotData{}
	require.NoError(t, h.ReadDataViewShard(t.Context(), capture, v, result))
	require.ElementsMatch(t, []int64{1, 2}, result.SegmentIDs)
	require.Equal(t, parent.ManifestPath, result.Segments[0].ManifestPath)
	updated := parent.Clone()
	updated.ManifestPath = packed.MarshalManifestPath("base", 2)
	updated.TransformStartAfterTimetick = 80
	retired := m.GetSegment(t.Context(), 2).Clone()
	retired.State = commonpb.SegmentState_Dropped
	m.Segments.PublishSegments([]*meta.SegmentInfo{updated, retired})
	// Pin preceded the atomic SegmentMeta change, but the shard scan follows it.
	_, err = h.CaptureDataViewShard(t.Context(), proto.CloneOf(c), v)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	// The mutation is visible while the async DataView worker has not run.
	_, stale := admissionView(t, m)
	require.True(t, proto.Equal(v, stale))
	fresh, release2, err := h.s.PinLatest(t.Context(), 1)
	require.NoError(t, err)
	defer release2()
	require.False(t, proto.Equal(v, fresh))
	next := proto.CloneOf(c)
	data, err = h.CaptureDataViewShard(t.Context(), next, fresh)
	require.NoError(t, err)
	require.Nil(t, data)
	require.Empty(t, next.L0SegmentIds)
	// Reacquisition during recovery keeps the old version past the first sweep.
	exact, err := h.s.PinExact(t.Context(), 1, v)
	require.NoError(t, err)
	release()
	require.NoError(t, m.DataViewManager.GarbageCollect(t.Context(), 1, 1))
	ref, err := m.DataViewManager.Get(t.Context(), 1, v)
	require.NoError(t, err)
	require.NotNil(t, ref)
	ref.Deref()
	exact()
	require.NoError(t, m.DataViewManager.GarbageCollect(t.Context(), 1, 1))
	_, err = h.s.PinExact(t.Context(), 1, v)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	h.s.SetCollectionDroppedChecker(func(context.Context, int64) (bool, error) { return true, nil })
	exact, err = h.s.PinExact(t.Context(), 1, v)
	require.NoError(t, err)
	require.Nil(t, exact)
}

func TestSnapshotAnchorOldManifestAndDroppedInputs(t *testing.T) {
	h, c := anchorFixture(t)
	m := h.s.meta
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: m.ChunkManager.RootPath()}
	defer mockey.Mock(meta.CreateStorageConfig).Return(cfg).Build().UnPatch()
	base := filepath.Join(cfg.RootPath, "insert_log", "1", "1", "1")
	entry := packed.ManifestIndexInfo{ColumnName: "2", FieldID: 2, IndexID: 10, BuildID: 56, IndexName: "vec", IndexType: "FLAT", IndexVersion: 1, Path: "56/1", IndexFileKeys: []string{"index.bin"}, IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED}
	columns := []packed.ColumnGroupEntry{{
		Columns: []string{"2", "3", "5"}, Format: "parquet",
		Files: []packed.ColumnGroupFileEntry{{Path: filepath.Join(base, "_data/first.parquet"), EndIndex: 2000}},
	}}
	old, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), cfg, &packed.ManifestUpdates{ColumnGroups: columns, Indexes: []packed.ManifestIndexInfo{entry}})
	require.NoError(t, err)
	p := admissionSegment(1)
	p.ManifestPath = old
	p.StorageVersion = storage.StorageV3
	m.Segments.PublishSegments([]*meta.SegmentInfo{p, anchorL0(2, 60, 70)})
	v, release, err := h.s.PinLatest(t.Context(), 1)
	require.NoError(t, err)
	defer release()
	data, err := h.CaptureDataViewShard(t.Context(), c, v)
	require.NoError(t, err)
	require.Nil(t, data)
	entry.BuildID = 57
	entry.Path = "57/1"
	postCutDelete := filepath.Join(base, "delta", "post-cut")
	current, err := packed.CommitManifestUpdates(old, cfg, &packed.ManifestUpdates{
		Indexes:   []packed.ManifestIndexInfo{entry},
		DeltaLogs: []packed.DeltaLogEntry{{Path: postCutDelete, NumEntries: 1}},
	})
	require.NoError(t, err)
	updated := p.Clone()
	updated.ManifestPath = current
	sizes := &datapb.FieldLogicalSizes{Version: 1, RowCount: 2000, Fields: map[int64]*datapb.FieldLogicalSize{3: {PayloadBytes: 8000}}}
	updated.FieldLogicalSizesManifest = current
	updated.Stats = &datapb.Statistics{
		InsertBinlogSize: 8192, InsertBinlogCount: 1, StatsBinlogSize: 100, TimestampTo: 50, FieldLogicalSizes: sizes,
		NullCounts: map[int64]int64{3: 1, 5: 0}, ValidElementCounts: map[int64]int64{3: 30, 5: 20},
		DeleteNumRows: 1, DeltaBinlogCount: 1, DeltaBinlogSize: 300, DeltaTimestampFrom: 150, DeltaTimestampTo: 160,
	}
	updated.IndexSummaries = []*datapb.SegmentIndexSummary{{FieldId: 3, IndexId: 12, BuildId: 60, HasArtifact: true}}
	tasks := typeutil.NewConcurrentMap[int64, *model.SegmentIndex]()
	h.s.indexMeta.SegmentIndexes.Insert(1, tasks)
	for id, build := range map[int64]int64{10: 58, 11: 59, 12: 60} {
		tasks.Insert(id, &model.SegmentIndex{
			CollectionID: 1, PartitionID: 1, SegmentID: 1, IndexID: id, BuildID: build,
			IndexVersion: 1, IndexType: "HNSW", IndexFileKeys: []string{"index.bin"}, IndexState: commonpb.IndexState_Finished, ManifestPublished: id == 12,
		})
	}
	updated.Deltalogs = anchorL0(8, 150, 160).Deltalogs
	updated.State = commonpb.SegmentState_Dropped
	updated.Compacted = true
	l0 := m.GetSegment(t.Context(), 2).Clone()
	l0.State = commonpb.SegmentState_Dropped
	m.Segments.PublishSegments([]*meta.SegmentInfo{updated, l0, admissionSegment(7, 1), anchorL0(8, 150, 160)})
	result := &snapshotstorage.SnapshotData{}
	require.NoError(t, h.ReadDataViewShard(t.Context(), c, v, result))
	require.ElementsMatch(t, []int64{1, 2}, result.SegmentIDs)
	require.Equal(t, []int64{56}, result.BuildIDs)
	require.True(t, result.IndexFilesFromManifest)
	require.True(t, result.Segments[0].GetManifestHasIndex())
	require.True(t, packed.SameManifestPath(old, result.Segments[0].ManifestPath))
	require.Empty(t, result.Segments[0].GetDeltalogs())
	deltas, err := packed.GetDeltaLogPathsFromManifest(current, cfg)
	require.NoError(t, err)
	require.Len(t, deltas, 1)
	deltas, err = packed.GetDeltaLogPathsFromManifest(result.Segments[0].ManifestPath, cfg)
	require.NoError(t, err)
	require.Empty(t, deltas)
	require.Equal(t, datapb.SegmentLevel_L0, result.Segments[1].GetSegmentLevel())
	require.Contains(t, result.Segments[1].GetDeltalogs()[0].GetBinlogs()[0].LogPath, "/2")
	t.Run("only insert statistics survive", func(t *testing.T) {
		require.True(t, proto.Equal(&datapb.Statistics{
			InsertBinlogSize: 8192, InsertBinlogCount: 1, StatsBinlogSize: 100, TimestampTo: 50,
			NullCounts: map[int64]int64{3: 1, 5: 0}, ValidElementCounts: map[int64]int64{3: 30, 5: 20},
		}, result.Segments[0].Stats))
		require.True(t, proto.Equal(sizes, result.Segments[0].FieldLogicalSizes))
		require.EqualValues(t, 300, updated.Stats.DeltaBinlogSize)
		require.NotNil(t, updated.Stats.FieldLogicalSizes)
	})
	t.Run("historical manifest wins alongside catalog files", func(t *testing.T) {
		files := result.Segments[0].IndexFiles
		require.Len(t, files, 1)
		require.EqualValues(t, 59, files[0].BuildID)
		require.Equal(t, "HNSW", files[0].IndexType)
		require.Equal(t, []string{filepath.Join(cfg.RootPath, "index_files/59/1/1/1/index.bin")}, files[0].IndexFilePaths)
		result.SnapshotInfo = &datapb.SnapshotInfo{Id: 42, CollectionId: 1, Name: "historical"}
		require.NoError(t, h.PopulateSnapshotMetadata(t.Context(), result))
		sm, err := snapshot.NewSnapshotMeta(t.Context(), m.Catalog, m.ChunkManager)
		require.NoError(t, err)
		defer sm.LoaderCancel()
		require.NoError(t, sm.SaveSnapshot(t.Context(), result))
		require.Equal(t, []int64{56, 59}, result.BuildIDs)
		sm.SetManifestIndexReader(m.ReadManifestIndexesWithIO)
		saved, err := sm.ReadSnapshotDataByID(t.Context(), 1, "historical", true, 42)
		require.NoError(t, err)
		require.Len(t, saved.Segments[0].IndexFiles, 2)
		for _, id := range []int64{56, 57, 58, 59, 60} {
			require.Equal(t, id == 56 || id == 59, sm.IsBuildIDGCBlocked(1, id))
		}
	})
	// Now pin the revision with a delete, then replace the indexed column.
	columns[0].Columns = []string{"3", "4"}
	columns[0].Files[0].Path = filepath.Join(base, "_data/replaced.parquet")
	replaced, err := packed.CommitManifestUpdates(current, cfg, &packed.ManifestUpdates{
		DropColumns: []string{"3"}, ColumnGroups: columns,
		DeltaLogs: []packed.DeltaLogEntry{{Path: filepath.Join(base, "delta/later"), NumEntries: 2}},
	})
	require.NoError(t, err)
	newer := updated.Clone()
	newer.ManifestPath, newer.FieldLogicalSizesManifest = replaced, replaced
	newer.Stats.DeleteNumRows = 3
	newer.Stats.InsertBinlogSize, newer.Stats.InsertBinlogCount, newer.Stats.StatsBinlogSize = 12000, 2, 200
	newer.Stats.NullCounts[4], newer.Stats.ValidElementCounts[4] = 2, 40
	newer.Stats.Formats = []string{"parquet"}
	newer.Stats.LoadResource = &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{FieldIds: []int64{3, 4}}}}
	_, revision, err := packed.UnmarshalManifestPath(current)
	require.NoError(t, err)
	earlier := &snapshotstorage.SnapshotData{}
	indexes := h.s.indexMeta.GetIndexesForCollection(1, "")
	catalog, _ := tasks.Get(11)
	require.NoError(t, h.appendSnapshotBase(t.Context(), earlier, newer.SegmentInfo, revision, snapshotIndexDefinitions(indexes), map[int64]*model.SegmentIndex{11: catalog}))
	require.Empty(t, earlier.Segments[0].IndexFiles)
	require.Nil(t, earlier.Segments[0].FieldLogicalSizes)
	require.False(t, snapshotstorage.HasDeltaSegmentStats(earlier.Segments[0].Stats))
	deltas, err = packed.GetDeltaLogPathsFromManifest(earlier.Segments[0].ManifestPath, cfg)
	require.NoError(t, err)
	require.Equal(t, []string{postCutDelete}, deltas)
	want := &datapb.Statistics{TimestampTo: 50, NullCounts: map[int64]int64{5: 0}, ValidElementCounts: map[int64]int64{5: 20}}
	t.Run("replaced and new columns", func(t *testing.T) {
		require.True(t, proto.Equal(want, earlier.Segments[0].Stats), earlier.Segments[0].Stats)
	})
	t.Run("no catalog tasks or logical sizes", func(t *testing.T) {
		seg := newer.Clone()
		meta.ClearFieldLogicalSizes(seg.SegmentInfo)
		data := &snapshotstorage.SnapshotData{}
		require.NoError(t, h.appendSnapshotBase(t.Context(), data, seg.SegmentInfo, revision, nil, nil))
		require.Empty(t, data.BuildIDs)
		require.True(t, proto.Equal(want, data.Segments[0].Stats), data.Segments[0].Stats)
		require.EqualValues(t, 12000, seg.Stats.InsertBinlogSize)
		require.Contains(t, seg.Stats.NullCounts, int64(4))
	})
	// Neither an unreadable pinned revision nor a failed column comparison
	// may publish a segment with the latest statistics.
	newer.ManifestPath = packed.MarshalManifestPath(base, revision+10)
	missing := &snapshotstorage.SnapshotData{}
	require.Error(t, h.appendSnapshotBase(t.Context(), missing, newer.SegmentInfo, revision+9, nil, nil))
	require.Empty(t, missing.Segments)
	m.Segments.SetSegment(1, newer)
	require.Error(t, h.ReadDataViewShard(t.Context(), c, v, &snapshotstorage.SnapshotData{}))
}

func TestSnapshotAnchorUnversionedDeletesFrozen(t *testing.T) {
	h, c := anchorFixture(t)
	m := h.s.meta
	root := m.ChunkManager.RootPath()
	defer mockey.Mock(binlog.GetRootPath).Return(root).Build().UnPatch()
	src := admissionSegment(1)
	src.StorageVersion = storage.StorageV2
	src.ManifestPath = filepath.Join(root, "insert_log/1/1/1/_metadata/manifest.json")
	src.Binlogs[0].Binlogs[0].LogPath = filepath.Join(root, "insert_log/1/1/1/1/1")
	src.Binlogs[0].Binlogs[0].EntriesNum = src.NumOfRows
	src.Deltalogs = anchorL0(7, 60, 70).Deltalogs
	src.Deltalogs[0].Binlogs[0].EntriesNum = 1
	m.Segments.SetSegment(1, src)
	v, release, err := h.s.PinLatest(t.Context(), 1)
	require.NoError(t, err)
	defer release()
	data, err := h.CaptureDataViewShard(t.Context(), c, v)
	require.NoError(t, err)
	require.Len(t, data.Segments, 1)
	// The normal L0 commit operator appends a post-cut delete to the live base.
	require.NoError(t, m.UpdateSegmentsInfo(t.Context(), meta.AddL0DeltalogsOperator(1, anchorL0(8, 150, 160).GetDeltalogs())))
	live := m.GetSegment(t.Context(), 1).GetDeltalogs()[0].Binlogs
	require.Len(t, live, 2)
	require.EqualValues(t, 8, live[1].LogID)
	require.NoError(t, h.ReadDataViewShard(t.Context(), c, v, data))
	desc := data.Segments[0]
	require.Len(t, desc.Deltalogs, 1)
	require.Len(t, desc.Deltalogs[0].Binlogs, 1)
	delta := metautil.BuildDeltaLogPath(root, 1, 1, 1, 7)
	t.Run("frozen delta", func(t *testing.T) {
		require.Equal(t, delta, desc.Deltalogs[0].Binlogs[0].LogPath)
		require.Empty(t, src.Deltalogs[0].Binlogs[0].LogPath)
	})
	require.Equal(t, src.ManifestPath, data.Segments[0].ManifestPath)
	require.Equal(t, src.ManifestPath, data.StorageManifests[0].Manifest)
	require.Equal(t, src.Binlogs[0].Binlogs[0].LogPath, data.Segments[0].Binlogs[0].Binlogs[0].LogPath)
	t.Run("copy and expand the target delta", func(t *testing.T) {
		ctx, cm := t.Context(), m.ChunkManager
		codec := storage.NewDeleteCodec()
		blob, err := codec.Serialize(1, 1, 1, storage.NewDeleteData([]storage.PrimaryKey{storage.NewInt64PrimaryKey(42)}, []uint64{70}))
		require.NoError(t, err)
		require.NoError(t, cm.Write(ctx, delta, blob.Value))
		require.NoError(t, cm.Write(ctx, desc.ManifestPath, []byte("{}")))
		require.NoError(t, cm.Write(ctx, desc.Binlogs[0].Binlogs[0].LogPath, []byte("data")))
		cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
		result, _, err := importv2.CopySegmentAndIndexFiles(ctx, make(chan struct{}, 1), cm, cfg, cfg, storage.NewObjectStore(cm), "", "",
			&datapb.CopySegmentSource{
				CollectionId: 1, PartitionId: 1, SegmentId: 1, StorageVersion: desc.StorageVersion,
				ManifestPath: desc.ManifestPath, InsertBinlogs: desc.Binlogs, DeltaBinlogs: desc.Deltalogs,
			},
			&datapb.CopySegmentTarget{CollectionId: 1, PartitionId: 1, SegmentId: 9, TargetRootPath: root}, nil)
		require.NoError(t, err)
		target := admissionSegment(9)
		target.StorageVersion, target.ManifestPath = desc.StorageVersion, result.ManifestPath
		target.Binlogs, target.Deltalogs = result.Binlogs, result.Deltalogs
		require.Len(t, target.Deltalogs, 1)
		require.Len(t, target.Deltalogs[0].Binlogs, 1)
		require.EqualValues(t, 7, target.Deltalogs[0].Binlogs[0].LogID)
		require.Empty(t, target.Deltalogs[0].Binlogs[0].LogPath)
		m.Segments.SetSegment(9, target)
		infos, _, err := h.s.GetQueryViewSegmentLoadInfos(ctx, 1, []int64{9}, types.QueryViewIndexResolveLocally)
		require.NoError(t, err)
		require.Len(t, infos, 1)
		load := infos[0].GetLoadInfo()
		require.NotNil(t, load)
		require.EqualValues(t, storage.StorageV2, load.StorageVersion)
		require.Empty(t, load.ManifestPath)
		require.Equal(t, filepath.Join(root, "insert_log/1/1/9/_metadata/manifest.json"), m.GetSegment(ctx, 9).ManifestPath)
		require.Len(t, load.Deltalogs, 1)
		require.Len(t, load.Deltalogs[0].Binlogs, 1)
		path := load.Deltalogs[0].Binlogs[0].LogPath
		require.Equal(t, metautil.BuildDeltaLogPath(root, 1, 1, 9, 7), path)
		raw, err := cm.Read(ctx, path)
		require.NoError(t, err)
		_, _, deletes, err := codec.Deserialize([]*storage.Blob{{Value: raw}})
		require.NoError(t, err)
		require.Equal(t, []uint64{70}, deletes.DeleteTimestamps())
		require.Equal(t, storage.NewInt64PrimaryKey(42), deletes.DeletePks().Get(0))
	})
	require.ErrorIs(t, h.ReadDataViewShard(t.Context(), c, v, &snapshotstorage.SnapshotData{}), merr.ErrDataIntegrity)
	bad := src.Clone()
	bad.StorageVersion = storage.StorageV3
	m.Segments.SetSegment(1, bad)
	_, _, err = h.s.PinLatest(t.Context(), 1)
	require.Error(t, err)
}

func TestSnapshotAnchorEmptyAndImportOnlyShards(t *testing.T) {
	h, c := anchorFixture(t)
	m := h.s.meta
	_, err := m.DataViewManager.OnCreateCollection(t.Context(), dataview.CreateCollectionDataViewEvent{CollectionID: 2, VChannels: []string{"a", "b"}, TransformStarts: map[string]uint64{"a": 50, "b": 50}})
	require.NoError(t, err)
	c.CollectionId = 2
	c.Vchannel = "a"
	v1, free1, err := h.s.PinLatest(t.Context(), 2)
	require.NoError(t, err)
	defer free1()
	data, err := h.CaptureDataViewShard(t.Context(), c, v1)
	require.NoError(t, err)
	require.Nil(t, data)
	imported := admissionSegment(22)
	imported.CollectionID = 2
	imported.InsertChannel = "b"
	imported.CommitTimestamp = 80
	imported.TransformStartAfterTimetick = 80
	imported.ManifestPath = packed.MarshalManifestPath("imported", 1)
	imported.StorageVersion = storage.StorageV3
	m.Segments.SetSegment(22, imported)
	c.Vchannel = "b"
	v2, free2, err := h.s.PinLatest(t.Context(), 2)
	require.NoError(t, err)
	defer free2()
	require.False(t, proto.Equal(v1, v2))
	data, err = h.CaptureDataViewShard(t.Context(), c, v2)
	require.NoError(t, err)
	require.Nil(t, data)
	result := &snapshotstorage.SnapshotData{}
	require.NoError(t, h.ReadDataViewShard(t.Context(), c, v2, result))
	require.Equal(t, []int64{22}, result.SegmentIDs)
	c.Vchannel = "a"
	empty := &snapshotstorage.SnapshotData{}
	require.NoError(t, h.ReadDataViewShard(t.Context(), c, v1, empty))
	require.Empty(t, empty.SegmentIDs)
	c.Vchannel = "missing"
	_, err = h.CaptureDataViewShard(t.Context(), c, v2)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = h.CaptureDataViewShard(t.Context(), c, &viewpb.DataVersion{CompactVersion: 999})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestSnapshotRecoveredAnchorSurvivesFirstGC(t *testing.T) {
	h, c := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	id := rmq.NewRmqID(10)
	c.LocalCut.MsgID = adaptor.MustGetMQWrapperIDFromMessage(id).Serialize()
	c.LocalCut.WALName = commonpb.WALName(id.WALName())
	parent := admissionSegment(1)
	parent.ManifestPath = packed.MarshalManifestPath(filepath.Join(m.ChunkManager.RootPath(), "insert_log/1/1/1"), 1)
	parent.StorageVersion = storage.StorageV3
	m.Segments.SetSegment(1, parent)
	version, release, err := h.s.PinLatest(ctx, 1)
	require.NoError(t, err)
	_, err = h.CaptureDataViewShard(ctx, c, version)
	require.NoError(t, err)
	release()
	// Publish a newer view so a retention-one sweep can remove the durable ACK's version.
	m.Segments.SetSegment(2, admissionSegment(2))
	latest, release, err := h.s.PinLatest(ctx, 1)
	require.NoError(t, err)
	require.False(t, proto.Equal(version, latest))
	release()
	catalog := streamingcatalog.NewCataLog(meta.NewMetaMemoryKV())
	msg := message.NewCreateSnapshotMessageBuilderV2().
		WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 1, SnapshotId: 42, Name: "recovered"}).
		WithBody(&message.CreateSnapshotMessageBody{}).
		WithBroadcast([]string{"v1", "x_vcchan"}, message.OptBuildBroadcastAckBarrier(), message.OptBuildBroadcastDataViewAnchor(1)).
		MustBuildBroadcast().WithBroadcastID(42)
	row := &streamingpb.BroadcastTask{
		Message: msg.IntoMessageProto(), State: streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED,
		AckedCheckpoints: make([]*streamingpb.AckedCheckpoint, 2), AckedVchannelBitmap: make([]byte, 2),
	}
	i := slices.Index(msg.BroadcastHeader().VChannels, "v1")
	recipe, err := anypb.New(c)
	require.NoError(t, err)
	row.AckedCheckpoints[i] = &streamingpb.AckedCheckpoint{MessageId: id.IntoProto(), LastConfirmedMessageId: id.IntoProto(), TimeTick: 100, AckDataVersion: version, AckOnceMeta: recipe}
	row.AckedVchannelBitmap[i] = 1
	require.NoError(t, catalog.SaveBroadcastTask(ctx, 42, row))
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	resource.InitForTest(resource.OptStreamingCatalog(catalog))
	bc, err := broadcaster.RecoverBroadcaster(ctx)
	require.NoError(t, err)
	closeBC := sync.OnceFunc(bc.Close)
	t.Cleanup(closeBC)
	manager, err := dataview.RecoverManager(ctx, m.Catalog.(dataview.Catalog), func(context.Context, int64) (bool, error) { return true, nil }, m.LoadableProjection, []int64{1}, map[int64][]string{1: {"v1"}})
	require.NoError(t, err)
	h.s.dataViewManager = manager
	require.NoError(t, bc.AttachDataViewAnchor(ctx, h.s))
	require.NoError(t, manager.GarbageCollect(ctx, 1, 1))
	sm, err := snapshot.NewSnapshotMeta(ctx, m.Catalog, m.ChunkManager)
	require.NoError(t, err)
	t.Cleanup(sm.LoaderCancel)
	callbacks := &ddl.Callbacks{Deps: ddl.Deps{SnapshotManager: snapshot.NewSnapshotManager(m, sm, nil, nil, h, nil, nil, nil)}}
	callbacks.RegisterSnapshotCallbacks()
	control := msg.SplitIntoMutableMessage()[slices.Index(msg.BroadcastHeader().VChannels, "x_vcchan")]
	require.NoError(t, bc.Ack(ctx, control.WithTimeTick(101).WithLastConfirmed(id).IntoImmutableMessage(id)))
	require.Eventually(t, func() bool {
		rows, err := catalog.ListBroadcastTask(ctx)
		return err == nil && len(rows) == 1 && rows[0].GetState() == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE
	}, 5*time.Second, 10*time.Millisecond)
	published, err := sm.ReadSnapshotDataByID(ctx, 1, "recovered", true, 42)
	require.NoError(t, err)
	require.Equal(t, []int64{1}, published.SegmentIDs)
	require.NoError(t, manager.GarbageCollect(ctx, 1, 1))
	ref, err := manager.Get(ctx, 1, version)
	require.NoError(t, err)
	require.Nil(t, ref)
	closeBC()
	// Restoring the earlier incomplete row after loss of the view must fail closed.
	require.NoError(t, catalog.SaveBroadcastTask(ctx, 42, row))
	reopened, err := broadcaster.RecoverBroadcaster(ctx)
	require.NoError(t, err)
	defer reopened.Close()
	require.ErrorIs(t, reopened.AttachDataViewAnchor(ctx, h.s), merr.ErrDataIntegrity)
}

func TestSnapshotAnchorMixedShardAndIntegrityErrors(t *testing.T) {
	h, c := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	legacy, versioned := admissionSegment(1), admissionSegment(2)
	versioned.ManifestPath = packed.MarshalManifestPath("base", 2)
	versioned.StorageVersion = storage.StorageV3
	m.Segments.PublishSegments([]*meta.SegmentInfo{legacy, versioned})
	v, release, err := h.s.PinLatest(ctx, 1)
	require.NoError(t, err)
	defer release()
	frozen, err := h.CaptureDataViewShard(ctx, c, v)
	require.NoError(t, err)
	require.Equal(t, []int64{1}, frozen.SegmentIDs)
	c.L0SegmentIds = []int64{999}
	require.ErrorIs(t, h.ReadDataViewShard(ctx, c, v, frozen), merr.ErrDataIntegrity)
	require.ElementsMatch(t, []int64{1, 2}, frozen.SegmentIDs)
	c.L0SegmentIds = nil
	require.ErrorIs(t, h.ReadDataViewShard(ctx, c, v, frozen), merr.ErrDataIntegrity)
	frozen.Segments = frozen.Segments[:1]
	frozen.SegmentIDs = frozen.SegmentIDs[:1]
	older := versioned.Clone()
	older.ManifestPath = packed.MarshalManifestPath("base", 1)
	m.Segments.SetSegment(2, older)
	require.ErrorIs(t, h.ReadDataViewShard(ctx, c, v, frozen), merr.ErrDataIntegrity)
	m.Segments.DropSegment(2)
	require.ErrorIs(t, h.ReadDataViewShard(ctx, c, v, frozen), merr.ErrDataIntegrity)
}

func TestSnapshotAnchorAcceptsMixFallbackParent(t *testing.T) {
	h, c := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	parent := admissionSegment(1)
	parent.ManifestPath = packed.MarshalManifestPath("parent", 1)
	parent.StorageVersion = storage.StorageV3
	m.Segments.SetSegment(1, parent)
	_, release, err := h.s.PinLatest(ctx, 1)
	require.NoError(t, err)
	release()

	admissionRetire(m, 1)
	child := admissionSegment(3, 1)
	child.ManifestPath = packed.MarshalManifestPath("child", 2)
	child.StorageVersion = storage.StorageV3
	child.TransformStartAfterTimetick = 80
	consumed := anchorL0(2, 60, 80)
	consumed.State = commonpb.SegmentState_Dropped
	m.Segments.PublishSegments([]*meta.SegmentInfo{child, consumed})

	version, release, err := h.s.PinLatest(ctx, 1)
	require.NoError(t, err)
	defer release()
	frozen, err := h.CaptureDataViewShard(ctx, c, version)
	require.NoError(t, err)
	require.Nil(t, frozen)
	require.Empty(t, c.L0SegmentIds)
	result := &snapshotstorage.SnapshotData{}
	require.NoError(t, h.ReadDataViewShard(ctx, c, version, result))
	require.Equal(t, []int64{1}, result.SegmentIDs)
	require.Equal(t, parent.ManifestPath, result.Segments[0].ManifestPath)
}
