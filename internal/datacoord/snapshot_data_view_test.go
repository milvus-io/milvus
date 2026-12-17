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

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	streamingcatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func anchorFixture(t *testing.T) (*ServerHandler, *msgpb.MsgPosition) {
	t.Helper()
	m := compactionAdmissionMeta(t)
	m.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	s := &Server{meta: m, domainMetas: domainMetas{indexMeta: m.IndexCatalog.(*index.IndexMeta)}, dataViewManager: m.DataViewManager}
	s.UpdateStateCode(commonpb.StateCode_Healthy)
	s.SetCollectionDroppedChecker(func(context.Context, int64) (bool, error) { return false, nil })
	m.AddCollection(&meta.CollectionInfo{ID: 1, Schema: readinessVectorSchema(), VChannelNames: []string{admissionChannel}, Partitions: []int64{1}, PartitionIDsByName: map[string]int64{"p": 1}})
	return &ServerHandler{s: s}, &msgpb.MsgPosition{ChannelName: admissionChannel, Timestamp: 100}
}

func snapshotAt(t *testing.T, h *ServerHandler, cut *msgpb.MsgPosition, ref dataview.DataViewRef) (*snapshotstorage.SnapshotData, error) {
	t.Helper()
	return h.GenSnapshotFromDataViews(t.Context(), 1, []*msgpb.MsgPosition{cut}, map[string]*message.AppendResult{cut.ChannelName: {DataView: ref.DataView}})
}

func anchorL0(id int64, start, end uint64) *meta.SegmentInfo {
	return meta.NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: 1, PartitionID: 1, InsertChannel: admissionChannel, Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Flushed, StartPosition: &msgpb.MsgPosition{Timestamp: start}, DmlPosition: &msgpb.MsgPosition{Timestamp: end}, Deltalogs: []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogID: id, LogSize: 2}}}}})
}

func TestSnapshotAnchorL0PublicationInterleavings(t *testing.T) {
	h, c := anchorFixture(t)
	m := h.s.meta
	parent := admissionSegment(1)
	parent.ManifestPath = packed.MarshalManifestPath("base", 1)
	parent.StorageVersion = storage.StorageV3
	m.Segments.PublishSegments([]*meta.SegmentInfo{parent, anchorL0(2, 60, 80), anchorL0(3, 100, 110), anchorL0(4, 20, 50)})
	v, err := h.s.refreshBroadcastDataView(t.Context(), 1)
	require.NoError(t, err)
	version := v.Version()
	result, err := snapshotAt(t, h, c, v)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, result.SegmentIDs)
	require.Equal(t, parent.ManifestPath, result.Segments[0].ManifestPath)
	admissionRetire(m, 2)
	result, err = snapshotAt(t, h, c, v)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, result.SegmentIDs, "retired L0 must survive until AckAll")
	updated := parent.Clone()
	updated.ManifestPath = packed.MarshalManifestPath("base", 2)
	updated.TransformStartAfterTimetick = 80
	m.Segments.SetSegment(1, updated)
	fresh, err := h.s.refreshBroadcastDataView(t.Context(), 1)
	require.NoError(t, err)
	defer fresh.Deref()
	require.False(t, proto.Equal(version, fresh.Version()))
	result, err = snapshotAt(t, h, c, fresh)
	require.NoError(t, err)
	require.Equal(t, []int64{1}, result.SegmentIDs)
	// Reacquisition during recovery keeps the old version past the first sweep.
	exact, err := h.s.DataViewProvider().Get(t.Context(), 1, version)
	require.NoError(t, err)
	v.Deref()
	require.NoError(t, m.DataViewManager.GarbageCollect(t.Context(), 1, 1))
	ref, err := m.DataViewManager.Get(t.Context(), 1, version)
	require.NoError(t, err)
	require.NotNil(t, ref)
	ref.Deref()
	exact.Deref()
	require.NoError(t, m.DataViewManager.GarbageCollect(t.Context(), 1, 1))
	exact, err = h.s.DataViewProvider().Get(t.Context(), 1, version)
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
	sm, err := snapshot.NewSnapshotMeta(t.Context(), m.Catalog, m.ChunkManager)
	require.NoError(t, err)
	t.Cleanup(sm.Close)
	h.s.snapshotMeta = sm
	source := h.s.BroadcastDataViews()
	v, err := source.Pin(t.Context(), message.MessageTypeCreateSnapshotV2, 1, nil)
	require.NoError(t, err)
	defer v.Deref()
	version := v.Version()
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
	l0.Compacted = true
	m.Segments.PublishSegments([]*meta.SegmentInfo{updated, l0, admissionSegment(7, 1), anchorL0(8, 150, 160)})
	result, err := snapshotAt(t, h, c, v)
	require.NoError(t, err)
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

		_, admitted := sm.TryGuardIndexGC(1)
		require.False(t, admitted, "the old revision still owns build 56 before SaveSnapshot")
		require.NoError(t, sm.SaveSnapshot(t.Context(), result))
		v.Deref()
		release, admitted := sm.TryGuardIndexGC(1)
		require.True(t, admitted)
		defer release()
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
	recovered, err := source.Pin(t.Context(), message.MessageTypeCreateSnapshotV2, 1, version)
	require.NoError(t, err)
	require.NotNil(t, recovered)
	defer recovered.Deref()
	_, err = snapshotAt(t, h, c, recovered)
	require.Error(t, err)
}

func TestSnapshotAnchorL0Window(t *testing.T) {
	h, cut := anchorFixture(t)
	m := h.s.meta
	v, err := h.s.refreshBroadcastDataView(t.Context(), 1)
	require.NoError(t, err)
	defer v.Deref()
	result, err := snapshotAt(t, h, cut, v)
	require.NoError(t, err)
	require.Empty(t, result.Segments)
	for id := int64(1); id <= 12; id++ {
		seg := anchorL0(id, 40, 80)
		switch id {
		case 1:
			seg.State = commonpb.SegmentState_Dropped
		case 2:
			seg.State = commonpb.SegmentState_Importing
		case 3:
			seg.IsImporting = true
		case 4:
			seg.PartitionID = 2
			seg.State = commonpb.SegmentState_Dropped
			seg.Compacted = true
		case 5:
			seg.CommitTimestamp = 100
		case 6:
			seg.CommitTimestamp = 50
		case 7:
			seg.InsertChannel = "other"
		case 8:
			seg.Deltalogs = nil
		case 9:
			seg.PartitionID = common.AllPartitionsID
		case 10:
			seg.DmlPosition = nil
		case 11:
			seg.State = commonpb.SegmentState_Dropped
			seg.Compacted = true
		case 12:
			seg.CommitTimestamp = 90
		}
		m.Segments.SetSegment(id, seg)
	}
	require.NoError(t, h.s.validateSnapshotBases(t.Context(), 1))
	result, err = snapshotAt(t, h, cut, v)
	require.NoError(t, err)
	require.Equal(t, []int64{9, 10, 11, 12}, result.SegmentIDs)
	m.Segments.SetSegment(13, anchorL0(13, 80, 110))
	_, err = snapshotAt(t, h, cut, v)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestSnapshotAnchorEmptyAndImportOnlyShards(t *testing.T) {
	h, cut := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	_, err := m.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 2, VChannels: []string{"a", "b"}, TransformStarts: map[string]uint64{"a": 50, "b": 50}})
	require.NoError(t, err)
	coll := &meta.CollectionInfo{ID: 2, Schema: readinessVectorSchema(), VChannelNames: []string{"a", "b"}, Partitions: []int64{1}, State: etcdpb.CollectionState_CollectionRestoring}
	m.AddCollection(coll)
	_, err = h.s.refreshBroadcastDataView(ctx, 2)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	published := *coll
	published.State = etcdpb.CollectionState_CollectionCreated
	m.AddCollection(&published)
	v1, err := h.s.refreshBroadcastDataView(ctx, 2)
	require.NoError(t, err)
	defer v1.Deref()
	for id, ch := range map[int64]string{21: "a", 22: "b"} {
		imported := admissionSegment(id)
		imported.CollectionID = 2
		imported.InsertChannel = ch
		imported.CommitTimestamp = 80
		imported.TransformStartAfterTimetick = 80
		imported.ManifestPath = packed.MarshalManifestPath("imported", 1)
		imported.StorageVersion = storage.StorageV3
		m.Segments.SetSegment(id, imported)
	}
	v2, err := h.s.refreshBroadcastDataView(ctx, 2)
	require.NoError(t, err)
	defer v2.Deref()
	require.False(t, proto.Equal(v1.Version(), v2.Version()))
	positions := []*msgpb.MsgPosition{{ChannelName: "a", Timestamp: 70}, {ChannelName: "b", Timestamp: 90}}
	result, err := h.GenSnapshotFromDataViews(ctx, 2, positions, map[string]*message.AppendResult{"a": {DataView: v1.DataView}, "b": {DataView: v2.DataView}})
	require.NoError(t, err)
	require.Equal(t, []int64{22}, result.SegmentIDs)
	require.EqualValues(t, 70, result.SnapshotInfo.CreateTs)
	_, err = h.GenSnapshotFromDataViews(ctx, 2, positions[:1], nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	cut.ChannelName = "missing"
	_, err = snapshotAt(t, h, cut, v1)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = h.GenSnapshotFromDataViews(ctx, 2, positions, map[string]*message.AppendResult{"a": {}})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestSnapshotRecoveredAnchorSurvivesFirstGC(t *testing.T) {
	h, _ := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	id := rmq.NewRmqID(10)
	parent := admissionSegment(1)
	parent.ManifestPath = packed.MarshalManifestPath(filepath.Join(m.ChunkManager.RootPath(), "insert_log/1/1/1"), 1)
	parent.StorageVersion = storage.StorageV3
	m.Segments.SetSegment(1, parent)
	original, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	version := original.Version()
	original.Deref()
	// Publish a newer view so a retention-one sweep can remove the durable ACK's version.
	m.Segments.SetSegment(2, admissionSegment(2))
	latest, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	require.False(t, proto.Equal(version, latest.Version()))
	latest.Deref()
	catalog := streamingcatalog.NewCataLog(meta.NewMetaMemoryKV())
	msg := message.NewCreateSnapshotMessageBuilderV2().
		WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 1, SnapshotId: 42, Name: "recovered"}).
		WithBody(&message.CreateSnapshotMessageBody{}).
		WithBroadcast([]string{admissionChannel, "x_vcchan"}, message.OptBuildBroadcastAckBarrier()).
		MustBuildBroadcast().WithBroadcastID(42)
	row := &streamingpb.BroadcastTask{
		Message: msg.IntoMessageProto(), State: streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED,
		AckedCheckpoints: make([]*streamingpb.AckedCheckpoint, 2), AckedVchannelBitmap: make([]byte, 2),
	}
	i := slices.Index(msg.BroadcastHeader().VChannels, admissionChannel)
	row.AckedCheckpoints[i] = &streamingpb.AckedCheckpoint{MessageId: id.IntoProto(), LastConfirmedMessageId: id.IntoProto(), TimeTick: 100, AckDataVersion: version}
	row.AckedVchannelBitmap[i] = 1
	require.NoError(t, catalog.SaveBroadcastTask(ctx, 42, row))
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	resource.InitForTest(resource.OptStreamingCatalog(catalog))
	bc, err := broadcaster.RecoverBroadcaster(ctx)
	require.NoError(t, err)
	closeBC := sync.OnceFunc(bc.Close)
	t.Cleanup(closeBC)
	manager, err := dataview.RecoverManager(ctx, m.Catalog, func(context.Context, int64) (bool, error) { return true, nil }, m.LoadableProjection, []int64{1}, map[int64][]string{1: {admissionChannel}})
	require.NoError(t, err)
	h.s.dataViewManager = manager
	sm, err := snapshot.NewSnapshotMeta(ctx, m.Catalog, m.ChunkManager)
	require.NoError(t, err)
	t.Cleanup(sm.Close)
	h.s.snapshotMeta = sm
	missing := mockey.Mock(mockey.GetMethod(manager, "Get")).Return(nil, nil).Build()
	err = bc.AttachDataViews(ctx, h.s.BroadcastDataViews())
	missing.UnPatch()
	require.ErrorIs(t, err, merr.ErrDataIntegrity, "uncommitted snapshot requires its original version")
	h.s.SetCollectionDroppedChecker(func(context.Context, int64) (bool, error) { return true, nil })
	require.NoError(t, h.s.checkMissingBroadcastDataView(ctx, msg, 1, version))
	h.s.SetCollectionDroppedChecker(func(context.Context, int64) (bool, error) { return false, nil })
	require.NoError(t, bc.AttachDataViews(ctx, h.s.BroadcastDataViews()))
	_, admitted := sm.TryGuardIndexGC(1)
	require.False(t, admitted, "recovered checkpoint must protect historical files before first GC")
	require.NoError(t, manager.GarbageCollect(ctx, 1, 1))
	callbacks := &ddl.Callbacks{Deps: ddl.Deps{SnapshotManager: snapshot.NewSnapshotManager(m, sm, nil, nil, h, nil, nil, nil)}}
	callbacks.RegisterSnapshotCallbacks()
	// Fail the TOMBSTONE save after the real AckAll has committed. The original
	// checkpoint must remain replayable even if its version disappears.
	saving := make(chan struct{})
	save := mockey.Mock(mockey.GetMethod(catalog, "SaveBroadcastTask")).When(func(_ context.Context, _ uint64, task *streamingpb.BroadcastTask) bool {
		return task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE
	}).To(func(ctx context.Context, _ uint64, _ *streamingpb.BroadcastTask) error {
		close(saving)
		<-ctx.Done()
		return ctx.Err()
	}).Build()
	unpatch := sync.OnceFunc(func() { save.UnPatch() })
	defer unpatch()
	defer closeBC()
	get := mockey.Mock(mockey.GetMethod(manager, "Get")).Return(nil, merr.ErrDataIntegrity).Build()
	unpatchGet := sync.OnceFunc(func() { get.UnPatch() })
	defer unpatchGet()
	control := msg.SplitIntoMutableMessage()[slices.Index(msg.BroadcastHeader().VChannels, "x_vcchan")]
	require.NoError(t, bc.Ack(ctx, control.WithTimeTick(101).WithLastConfirmed(id).IntoImmutableMessage(id)))
	select {
	case <-saving:
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot did not reach TOMBSTONE save")
	}
	require.Zero(t, get.Times(), "AckAll must borrow the recovered ref")
	unpatchGet()
	published, err := sm.ReadSnapshotDataByID(ctx, 1, "recovered", true, 42)
	require.NoError(t, err)
	require.Equal(t, []int64{1}, published.SegmentIDs)
	// A failed TOMBSTONE save retains the version and file pin until shutdown.
	_, admitted = sm.TryGuardIndexGC(1)
	require.False(t, admitted)
	require.NoError(t, manager.GarbageCollect(ctx, 1, 1))
	pinned, err := manager.Get(ctx, 1, version)
	require.NoError(t, err)
	require.NotNil(t, pinned)
	pinned.Deref()
	closeBC()
	unpatch()
	release, admitted := sm.TryGuardIndexGC(1)
	require.True(t, admitted)
	release()
	require.True(t, sm.IsSegmentGCBlocked(1, 1))
	require.NoError(t, manager.GarbageCollect(ctx, 1, 1))
	ref, err := manager.Get(ctx, 1, version)
	require.NoError(t, err)
	require.Nil(t, ref)

	rows, err := catalog.ListBroadcastTask(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED, rows[0].State)
	require.Equal(t, []byte{1, 1}, rows[0].AckedVchannelBitmap)
	reloaded, err := snapshot.NewSnapshotMeta(ctx, m.Catalog, m.ChunkManager)
	require.NoError(t, err)
	defer reloaded.Close()
	h.s.snapshotMeta = reloaded
	registry.ResetRegistration()
	callbacks.SnapshotManager = snapshot.NewSnapshotManager(m, reloaded, nil, nil, h, nil, nil, nil)
	callbacks.RegisterSnapshotCallbacks()
	reopened, err := broadcaster.RecoverBroadcaster(ctx)
	require.NoError(t, err)
	defer reopened.Close()
	require.NoError(t, reopened.AttachDataViews(ctx, h.s.BroadcastDataViews()))
	require.Eventually(t, func() bool {
		rows, err := catalog.ListBroadcastTask(ctx)
		return err == nil && len(rows) == 1 && rows[0].GetState() == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE
	}, 5*time.Second, 10*time.Millisecond)
	// The same name with a different ID, a different name, and a mismatched
	// collection are all missing data, even though snapshot 42 is durable.
	for _, header := range []*message.CreateSnapshotMessageHeader{
		{CollectionId: 1, SnapshotId: 43, Name: "recovered"},
		{CollectionId: 1, SnapshotId: 42, Name: "other"},
		{CollectionId: 2, SnapshotId: 42, Name: "recovered"},
	} {
		other := message.NewCreateSnapshotMessageBuilderV2().WithHeader(header).
			WithBody(&message.CreateSnapshotMessageBody{}).
			WithBroadcast([]string{admissionChannel}, message.OptBuildBroadcastAckBarrier()).
			MustBuildBroadcast()
		require.ErrorIs(t, h.s.checkMissingBroadcastDataView(ctx, other, 1, version), merr.ErrDataIntegrity)
	}
}

func TestSnapshotAnchorMixedShardAndIntegrityErrors(t *testing.T) {
	h, c := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	legacy, versioned := admissionSegment(1), admissionSegment(2)
	versioned.ManifestPath = packed.MarshalManifestPath("base", 2)
	versioned.StorageVersion = storage.StorageV3
	m.Segments.PublishSegments([]*meta.SegmentInfo{legacy, versioned})
	v, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	defer v.Deref()
	require.ErrorIs(t, h.s.validateSnapshotBases(ctx, 1), merr.ErrOperationNotSupported)
	_, err = snapshotAt(t, h, c, v)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	m.Segments.DropSegment(1)
	require.NoError(t, h.s.validateSnapshotBases(ctx, 1))
	v2, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	defer v2.Deref()
	older := versioned.Clone()
	older.ManifestPath = packed.MarshalManifestPath("base", 1)
	m.Segments.SetSegment(2, older)
	_, err = snapshotAt(t, h, c, v2)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	m.Segments.DropSegment(2)
	_, err = snapshotAt(t, h, c, v2)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestSnapshotAnchorAcceptsMixFallbackParent(t *testing.T) {
	h, c := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	parent := admissionSegment(1)
	parent.ManifestPath = packed.MarshalManifestPath("parent", 1)
	parent.StorageVersion = storage.StorageV3
	m.Segments.SetSegment(1, parent)
	ref, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	ref.Deref()

	admissionRetire(m, 1)
	child := admissionSegment(3, 1)
	child.ManifestPath = packed.MarshalManifestPath("child", 2)
	child.StorageVersion = storage.StorageV3
	child.TransformStartAfterTimetick = 80
	consumed := anchorL0(2, 60, 80)
	consumed.State = commonpb.SegmentState_Dropped
	consumed.Compacted = true
	m.Segments.PublishSegments([]*meta.SegmentInfo{child, consumed})

	version, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	defer version.Deref()
	result, err := snapshotAt(t, h, c, version)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, result.SegmentIDs)
	require.Equal(t, parent.ManifestPath, result.Segments[0].ManifestPath)
}

func TestLegacyTruncateRejectsMissingDataView(t *testing.T) {
	h, _ := anchorFixture(t)
	ctx := t.Context()
	ref, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	version := ref.Version()
	ref.Deref()
	h.s.meta.Segments.SetSegment(1, admissionSegment(1))
	next, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	next.Deref()
	require.NoError(t, h.s.dataViewManager.GarbageCollect(ctx, 1, 1))
	missing, err := h.s.dataViewManager.Get(ctx, 1, version)
	require.NoError(t, err)
	require.Nil(t, missing)

	msg := message.NewTruncateCollectionMessageBuilderV2().
		WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 1}).
		WithBody(&message.TruncateCollectionMessageBody{}).
		WithBroadcast([]string{admissionChannel}, message.OptBuildBroadcastAckBarrier()).
		MustBuildBroadcast().WithBroadcastID(42)
	id := rmq.NewRmqID(10).IntoProto()
	catalog := streamingcatalog.NewCataLog(meta.NewMetaMemoryKV())
	require.NoError(t, catalog.SaveBroadcastTask(ctx, 42, &streamingpb.BroadcastTask{
		Message: msg.IntoMessageProto(), State: streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED,
		AckedVchannelBitmap: []byte{1},
		AckedCheckpoints:    []*streamingpb.AckedCheckpoint{{MessageId: id, LastConfirmedMessageId: id, TimeTick: 100, AckDataVersion: version}},
	}))
	resource.InitForTest(resource.OptStreamingCatalog(catalog))
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	bc, err := broadcaster.RecoverBroadcaster(ctx)
	require.NoError(t, err)
	defer bc.Close()
	require.ErrorIs(t, bc.AttachDataViews(ctx, h.s.BroadcastDataViews()), merr.ErrDataIntegrity)
}

func TestSnapshotBarrierRequiresLocalCheckpoint(t *testing.T) {
	for _, id := range []int64{0, 42} {
		msg := message.NewCreateSnapshotMessageBuilderV2().
			WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 1, SnapshotId: id}).
			WithBody(&message.CreateSnapshotMessageBody{}).
			WithBroadcast([]string{admissionChannel}, message.OptBuildBroadcastAckBarrier()).
			MustBuildBroadcast()
		err := (&ddl.Callbacks{}).CreateSnapshotV2AckCallback(t.Context(), message.BroadcastResultCreateSnapshotMessageV2{
			Message: message.MustAsBroadcastCreateSnapshotMessageV2(msg),
			Results: map[string]*message.AppendResult{admissionChannel: {TimeTick: 100, LastConfirmedMessageID: rmq.NewRmqID(1)}},
		})
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
}

func TestSnapshotAdmissionChecksRetiredFallback(t *testing.T) {
	h, _ := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	parent := admissionSegment(1)
	parent.StorageVersion = storage.StorageV1
	m.Segments.SetSegment(1, parent)
	ref, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	ref.Deref()
	admissionRetire(m, 1)
	child := admissionSegment(2, 1)
	child.StorageVersion = storage.StorageV3
	child.ManifestPath = packed.MarshalManifestPath("child", 1)
	m.Segments.SetSegment(2, child)
	require.ErrorIs(t, h.s.validateSnapshotBases(ctx, 1), merr.ErrOperationNotSupported)
	admissionFinishIndexes(m, 2, 10, 11, 12)
	require.NoError(t, h.s.validateSnapshotBases(ctx, 1))
	h.s.UpdateStateCode(commonpb.StateCode_Abnormal)
	require.Error(t, h.s.validateSnapshotBases(ctx, 1))
	ref, err = h.s.refreshBroadcastDataView(ctx, 1)
	require.Error(t, err)
	require.Nil(t, ref)
}

func TestSnapshotShardRetirementOrder(t *testing.T) {
	for _, op := range []string{"DropPartition", "Truncate"} {
		t.Run(op, func(t *testing.T) {
			h, cut := anchorFixture(t)
			ctx, m := t.Context(), h.s.meta
			parent := admissionSegment(1)
			parent.ManifestPath = packed.MarshalManifestPath("base", 1)
			parent.StorageVersion = storage.StorageV3
			m.Segments.SetSegment(1, parent)
			for id := int64(2); id <= 5; id++ {
				seg := anchorL0(id, 60, 80)
				switch id {
				case 3:
					seg.State, seg.Compacted = commonpb.SegmentState_Dropped, true
				case 4:
					seg.State = commonpb.SegmentState_Dropped // unrelated legacy drop
				case 5:
					seg.PartitionID = common.AllPartitionsID
				}
				require.NoError(t, m.AddSegment(ctx, seg))
			}
			before, err := h.s.refreshBroadcastDataView(ctx, 1)
			require.NoError(t, err)
			defer before.Deref()
			primary, err := snapshotAt(t, h, cut, before)
			require.NoError(t, err)
			require.Equal(t, []int64{1, 2, 3, 5}, primary.SegmentIDs)

			// Replaying retirement must preserve the earlier snapshot cut.
			for range 2 {
				if op == "Truncate" {
					require.NoError(t, h.s.DropSegmentsByTime(ctx, 1, map[string]uint64{admissionChannel: 120}))
				} else {
					raw := message.NewDropPartitionMessageBuilderV1().
						WithHeader(&message.DropPartitionMessageHeader{CollectionId: 1, PartitionId: 1}).
						WithBody(&message.DropPartitionRequest{}).
						WithBroadcast([]string{admissionChannel}, message.OptBuildBroadcastAckBarrier()).
						MustBuildBroadcast().WithBroadcastID(51)
					require.NoError(t, h.s.NotifyDropPartition(ctx, admissionChannel, 1, []int64{1}, 120))
					require.ErrorIs(t, h.s.checkMissingBroadcastDataView(ctx, raw, 1, before.Version()), merr.ErrDataIntegrity)
				}
			}
			for _, id := range []int64{2, 3} {
				require.EqualValues(t, 120, m.GetSegment(ctx, id).GetL0InvalidatedAtTimetick())
			}
			recovered, err := h.s.DataViewProvider().Get(ctx, 1, before.Version())
			require.NoError(t, err)
			defer recovered.Deref()
			replica, err := snapshotAt(t, h, cut, recovered)
			require.NoError(t, err)
			require.Equal(t, primary.SegmentIDs, replica.SegmentIDs)
			for i, segment := range primary.Segments {
				require.True(t, proto.Equal(segment, replica.Segments[i]))
			}
			after, err := h.s.refreshBroadcastDataView(ctx, 1)
			require.NoError(t, err)
			defer after.Deref()
			// Even before the partition metadata changes, the later cut
			// cannot reuse the retired deletes, including compacted L0.
			cut.Timestamp = 130
			later, err := snapshotAt(t, h, cut, after)
			require.NoError(t, err)
			if op == "Truncate" {
				require.Empty(t, later.SegmentIDs)
			} else {
				require.Equal(t, []int64{5}, later.SegmentIDs)
			}
		})
	}
}

func TestSnapshotAfterLegacyDropPartitionRepair(t *testing.T) {
	h, cut := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	base := admissionSegment(1)
	base.StorageVersion, base.ManifestPath = storage.StorageV3, packed.MarshalManifestPath("base", 1)
	m.Segments.PublishSegments([]*meta.SegmentInfo{base, anchorL0(2, 60, 80)})
	// A versionless DropPartition ACK did not retire its shard. The later
	// snapshot has already pinned this stale projection when Drop.AckAll runs.
	ref, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	defer ref.Deref()
	require.NoError(t, h.s.NotifyDropPartition(ctx, admissionChannel, 1, []int64{1}, 80))
	coll := *m.GetCollection(1)
	coll.Partitions, coll.DroppingPartitions = []int64{2}, []int64{1}
	m.AddCollection(&coll)
	result, err := snapshotAt(t, h, cut, ref)
	require.NoError(t, err)
	require.Empty(t, result.SegmentIDs)
	require.Equal(t, []int64{2}, result.SnapshotInfo.PartitionIds)
	unknown := coll
	unknown.DroppingPartitions = nil
	m.AddCollection(&unknown)
	_, err = snapshotAt(t, h, cut, ref)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestSnapshotAfterLegacyTruncateRepair(t *testing.T) {
	h, cut := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	base := admissionSegment(1)
	base.StorageVersion, base.ManifestPath = storage.StorageV3, packed.MarshalManifestPath("base", 1)
	base.DmlPosition = &msgpb.MsgPosition{Timestamp: 70}
	delta := anchorL0(2, 60, 70)
	delta.State, delta.Compacted = commonpb.SegmentState_Dropped, true
	imported := anchorL0(3, 60, 70)
	imported.CommitTimestamp = 90
	imported.State, imported.Compacted = commonpb.SegmentState_Dropped, true
	m.Segments.PublishSegments([]*meta.SegmentInfo{base, delta, imported})
	ref, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	defer ref.Deref()
	// The pre-upgrade callback retired only healthy inputs and saved no L0
	// invalidation. Its final callback published a cut after the later pin.
	base = base.Clone()
	base.State = commonpb.SegmentState_Dropped
	m.Segments.SetSegment(1, base)
	coll := *m.GetCollection(1)
	coll.LastTruncateTimeTicks = map[string]uint64{admissionChannel: 80, "other": 95}
	m.AddCollection(&coll)
	result, err := snapshotAt(t, h, cut, ref)
	require.NoError(t, err)
	require.Equal(t, []int64{3}, result.SegmentIDs)
}

func TestSnapshotDelayedShardWithReplicatedDrop(t *testing.T) {
	h, _ := anchorFixture(t)
	ctx, m := t.Context(), h.s.meta
	const fast, slow, control = "p_2v0", "q_2v1", "x_vcchan"
	channels := []string{fast, slow, control}
	_, err := m.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 2, VChannels: channels[:2], TransformStarts: map[string]uint64{fast: 50, slow: 50},
	})
	require.NoError(t, err)
	for i, ch := range channels[:2] {
		seg := anchorL0(int64(21+i), 60, 70)
		seg.CollectionID, seg.InsertChannel = 2, ch
		require.NoError(t, m.AddSegment(ctx, seg))
	}
	sm, err := snapshot.NewSnapshotMeta(ctx, m.Catalog, m.ChunkManager)
	require.NoError(t, err)
	defer sm.Close()
	h.s.snapshotMeta = sm
	h.s.snapshotManager = snapshot.NewSnapshotManager(m, sm, nil, nil, h, nil, nil, nil)
	registry.ResetRegistration()
	defer registry.ResetRegistration()
	RegisterDDLCallbacks(h.s)
	resource.InitForTest(resource.OptStreamingCatalog(streamingcatalog.NewCataLog(meta.NewMetaMemoryKV())))
	bc, err := broadcaster.RecoverBroadcaster(ctx)
	require.NoError(t, err)
	defer bc.Close()
	require.NoError(t, bc.AttachDataViews(ctx, h.s.BroadcastDataViews()))
	key := message.NewExclusiveCollectionNameResourceKey("db", "c")
	snap := message.NewCreateSnapshotMessageBuilderV2().
		WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 2, SnapshotId: 42, Name: "before"}).
		WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast(channels, message.OptBuildBroadcastAckBarrier()).
		MustBuildBroadcast().OverwriteBroadcastHeader(42, key)
	drop := message.NewDropPartitionMessageBuilderV1().
		WithHeader(&message.DropPartitionMessageHeader{CollectionId: 2, PartitionId: 1}).
		WithBody(&message.DropPartitionRequest{}).WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).
		MustBuildBroadcast().OverwriteBroadcastHeader(43, key)
	ack := func(msg message.BroadcastMutableMessage, ch string, tick uint64) error {
		id := rmq.NewRmqID(int64(tick))
		part := msg.SplitIntoMutableMessage()[slices.Index(msg.BroadcastHeader().VChannels, ch)]
		return bc.Ack(ctx, part.WithReplicateHeader(&message.ReplicateHeader{
			ClusterID: "primary", MessageID: id, LastConfirmedMessageID: id, TimeTick: tick + 1000,
		}).WithTimeTick(tick).WithLastConfirmed(id).IntoImmutableMessage(id))
	}
	require.ErrorIs(t, ack(snap, fast, 100), merr.ErrServiceNotReady)
	coll := &meta.CollectionInfo{
		ID: 2, Schema: readinessVectorSchema(), VChannelNames: channels[:2], Partitions: []int64{1},
		PartitionIDsByName: map[string]int64{"p": 1}, State: etcdpb.CollectionState_CollectionRestoring,
	}
	m.AddCollection(coll)
	require.ErrorIs(t, ack(snap, fast, 100), merr.ErrServiceNotReady)
	published := *coll
	published.State = etcdpb.CollectionState_CollectionCreated
	m.AddCollection(&published)
	release, ok := sm.TryGuardIndexGC(2)
	require.True(t, ok, "failed attempts must release file pins")
	release()
	require.NoError(t, ack(snap, fast, 100))
	_, ok = sm.TryGuardIndexGC(2)
	require.False(t, ok, "the first shard must protect files without the control ACK")
	require.NoError(t, ack(snap, control, 101))
	require.NoError(t, ack(drop, fast, 120))
	require.Zero(t, m.GetSegment(ctx, 21).GetL0InvalidatedAtTimetick(), "DropPartition must wait for AckAll")
	require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 22).GetState())
	_, err = sm.GetSnapshot(ctx, 2, "before")
	require.ErrorIs(t, err, merr.ErrSnapshotNotFound)
	require.NoError(t, ack(snap, slow, 99))
	require.Eventually(t, func() bool {
		info, err := sm.GetSnapshot(ctx, 2, "before")
		return err == nil && info.GetState() == datapb.SnapshotState_SnapshotStateCommitted
	}, 5*time.Second, 10*time.Millisecond)
	data, err := sm.ReadSnapshotDataByID(ctx, 2, "before", true, 42)
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{21, 22}, data.SegmentIDs)
}

func TestSnapshotFilesDrainBeforePin(t *testing.T) {
	h, _ := anchorFixture(t)
	sm := snapshot.CreateTestSnapshotMeta(t)
	t.Cleanup(sm.Close)
	h.s.snapshotMeta = sm
	source := h.s.BroadcastDataViews()
	local, ok := sm.TryGuardIndexGC(1)
	require.True(t, ok)
	orphan, ok := sm.TryGuardIndexGC(-1)
	require.True(t, ok)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := source.Pin(ctx, message.MessageTypeCreateSnapshotV2, 1, nil)
	require.ErrorIs(t, err, context.Canceled)
	done := make(chan struct{})
	var pin dataview.DataViewRef
	go func() {
		defer close(done)
		pin, err = source.Pin(t.Context(), message.MessageTypeCreateSnapshotV2, 1, nil)
	}()
	require.Eventually(t, func() bool {
		release, admitted := sm.TryGuardIndexGC(1)
		if admitted {
			release()
		}
		return !admitted
	}, 5*time.Second, time.Millisecond)
	local()
	select {
	case <-done:
		t.Fatal("pin published while orphan deletion was in progress")
	default:
	}
	orphan()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("pin did not resume after draining both groups")
	}
	require.NoError(t, err)
	recovered, err := source.Pin(t.Context(), message.MessageTypeCreateSnapshotV2, 1, pin.Version())
	require.NoError(t, err)
	pin.Deref()
	pin.Deref()
	_, ok = sm.TryGuardIndexGC(-1)
	require.False(t, ok)
	recovered.Deref()
	release, ok := sm.TryGuardIndexGC(-1)
	require.True(t, ok)
	release()
}

func TestSnapshotPinsBeforeCommitImportAckAll(t *testing.T) {
	ctx := t.Context()
	s, catalog, commit := newLegacyImportCommitCallbackTest(t)
	m := s.meta
	channels := []string{"v1", "v2"}
	m.AddCollection(&meta.CollectionInfo{ID: 100, Schema: readinessVectorSchema(), VChannelNames: channels, Partitions: []int64{1}, PartitionIDsByName: map[string]int64{"p": 1}})
	m.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	s.indexMeta = index.NewSegmentIndexMeta(catalog)
	m.IndexCatalog = s.indexMeta
	sm, err := snapshot.NewSnapshotMeta(ctx, catalog, m.ChunkManager)
	require.NoError(t, err)
	defer sm.Close()
	s.snapshotMeta = sm
	s.snapshotManager = snapshot.NewSnapshotManager(m, sm, nil, nil, &ServerHandler{s: s}, nil, nil, nil)
	s.ddl = newDDLCallbacks(s)
	// v1 finishes a private Sort before CommitImport. v2 commits its original segment.
	m.Segments.DropSegment(11)
	for _, id := range []int64{10, 20} {
		seg := m.GetSegment(ctx, id).Clone()
		seg.Level, seg.StorageVersion, seg.IsSorted = datapb.SegmentLevel_L1, storage.StorageV3, id == 20
		seg.ManifestPath = packed.MarshalManifestPath(filepath.Join(m.ChunkManager.RootPath(), "insert_log", metautil.JoinIDPath(100, 1, id)), 2)
		m.Segments.SetSegment(id, seg)
	}
	_, err = m.CompleteCompactionMutation(ctx, &datapb.CompactionTask{
		PlanID: 50, Type: datapb.CompactionType_SortCompaction, CollectionID: 100, Schema: readinessVectorSchema(), InputSegments: []int64{10},
	}, &datapb.CompactionPlanResult{
		PlanID: 50, Segments: []*datapb.CompactionSegment{{
			SegmentID: 11, NumOfRows: 1, IsSorted: true, InsertLogs: m.GetSegment(ctx, 10).GetBinlogs(),
			StorageVersion: storage.StorageV3, Manifest: packed.MarshalManifestPath(filepath.Join(m.ChunkManager.RootPath(), "insert_log/100/1/11"), 2),
		}},
	})
	require.NoError(t, err)
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 10).GetState())
	require.Zero(t, m.GetSegment(ctx, 11).GetCommitTimestamp())

	// One shard already has a committed import. The other has no pinned bases.
	old := admissionSegment(5)
	old.CollectionID, old.InsertChannel = 100, "v1"
	old.StorageVersion, old.ManifestPath = storage.StorageV3, packed.MarshalManifestPath(filepath.Join(m.ChunkManager.RootPath(), "insert_log/100/1/5"), 1)
	old.CommitTimestamp, old.TransformStartAfterTimetick = 140, 140
	m.Segments.SetSegment(old.ID, old)
	for i, ch := range channels {
		tick := commit.Results[ch].TimeTick
		l0 := anchorL0(int64(30+i), tick+1, tick+10)
		l0.CollectionID, l0.InsertChannel = 100, ch
		m.Segments.SetSegment(l0.ID, l0)
	}

	// Only the durable shard ACKs exist. The flush certificates would otherwise
	// advance the empty shard past its delete before CommitImport can publish.
	pending := mockey.Mock(broadcast.PendingCommitImportAckTimeTick).To(func(collectionID, jobID int64, channel string) uint64 {
		require.EqualValues(t, 100, collectionID)
		require.EqualValues(t, 1, jobID)
		return commit.Results[channel].TimeTick
	}).Build()
	defer pending.UnPatch()
	before, err := s.refreshImportDataView(ctx, 100)
	require.NoError(t, err)
	before.Deref()
	view, publish, abort, err := s.dataViewManager.PrepareFlush(ctx, dataview.FlushDataViewEvent{
		CollectionID: 100, GrowingTransformStarts: map[string]uint64{"v1": 250, "v2": 350},
	})
	require.NoError(t, err)
	defer abort()
	require.NoError(t, catalog.Update(ctx, metastore.SaveDataView(view)))
	publish()
	acks := make(map[string]*message.AppendResult)
	for _, ch := range channels {
		ref, err := s.pinBroadcastDataView(ctx, message.MessageTypeCreateSnapshotV2, 100, nil)
		require.NoError(t, err)
		defer ref.Deref()
		tick := commit.Results[ch].TimeTick
		for _, shard := range ref.DataView().GetShards() {
			if shard.Vchannel != ch {
				continue
			}
			require.Equal(t, tick, shard.GetGrowingTransformStartAfterTimetick())
			require.LessOrEqual(t, shard.GetCompactedTransformStartAfterTimetick(), tick)
			if ch == "v1" {
				require.Len(t, shard.Partitions, 1)
				require.Equal(t, []int64{5}, shard.Partitions[0].SegmentIds)
			} else {
				require.Empty(t, shard.Partitions)
				require.Equal(t, tick, shard.GetCompactedTransformStartAfterTimetick())
			}
		}
		acks[ch] = &message.AppendResult{TimeTick: tick + 50, LastConfirmedMessageID: rmq.NewRmqID(int64(tick)), AckDataVersion: ref.Version(), DataView: ref.DataView}
	}
	require.True(t, m.GetSegment(ctx, 11).GetIsImporting())
	require.True(t, m.GetSegment(ctx, 20).GetIsImporting())
	require.NoError(t, s.ddl.CommitImportV2AckCallback(ctx, commit))
	sorted := m.GetSegment(ctx, 11)
	require.Equal(t, commonpb.SegmentState_Flushed, sorted.GetState())
	require.False(t, sorted.GetIsImporting())
	require.False(t, sorted.GetIsInvisible())
	require.False(t, sorted.GetCreatedByCompaction())
	require.Equal(t, commit.Results["v1"].TimeTick, sorted.GetCommitTimestamp())
	require.Equal(t, []int64{10}, sorted.GetCompactionFrom())
	msg := message.NewCreateSnapshotMessageBuilderV2().
		WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 100, Name: "after_import", SnapshotId: 42}).
		WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast(channels, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast()
	require.NoError(t, s.ddl.CreateSnapshotV2AckCallback(ctx, message.BroadcastResultCreateSnapshotMessageV2{
		Message: message.MustAsBroadcastCreateSnapshotMessageV2(msg), Results: acks,
	}))
	data, err := sm.ReadSnapshotDataByID(ctx, 100, "after_import", true, 42)
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{5, 11, 20, 30, 31}, data.SegmentIDs)
	for _, seg := range data.Segments {
		if seg.GetSegmentLevel() == datapb.SegmentLevel_L0 {
			require.NotEmpty(t, seg.GetDeltalogs())
		} else if seg.GetSegmentId() != 5 {
			require.Equal(t, commit.Results[seg.GetChannelName()].TimeTick, seg.GetCommitTimestamp())
		}
	}
}

func TestSnapshotLateImportEligibility(t *testing.T) {
	ctx := t.Context()
	h, cut := anchorFixture(t)
	m := h.s.meta
	ref, err := h.s.refreshBroadcastDataView(ctx, 1)
	require.NoError(t, err)
	defer ref.Deref()
	add := func(id int64, edit func(*meta.SegmentInfo)) {
		seg := admissionSegment(id)
		seg.CommitTimestamp, seg.StorageVersion, seg.ManifestPath = 80, storage.StorageV3, packed.MarshalManifestPath("import", 3)
		edit(seg)
		m.Segments.SetSegment(id, seg)
	}
	add(11, func(seg *meta.SegmentInfo) { seg.Binlogs = nil })
	add(10, func(seg *meta.SegmentInfo) { seg.State = commonpb.SegmentState_Flushing })
	for i, edit := range []func(*meta.SegmentInfo){
		func(seg *meta.SegmentInfo) { seg.CommitTimestamp = cut.Timestamp },
		func(seg *meta.SegmentInfo) { seg.CommitTimestamp = cut.Timestamp + 1 },
		func(seg *meta.SegmentInfo) { seg.IsImporting = true },
		func(seg *meta.SegmentInfo) { seg.IsFake = true },
		func(seg *meta.SegmentInfo) { seg.IsInvisible = true },
		func(seg *meta.SegmentInfo) { seg.CreatedByCompaction = true },
		// Public Sort and Mix both normalize the commit fence into row timestamps.
		func(seg *meta.SegmentInfo) { seg.CommitTimestamp, seg.CompactionFrom = 0, []int64{4} },
		func(seg *meta.SegmentInfo) {
			seg.CommitTimestamp, seg.CompactionFrom, seg.CreatedByCompaction = 0, []int64{4, 5}, true
		},
		func(seg *meta.SegmentInfo) { seg.PartitionID = 2 },
		func(seg *meta.SegmentInfo) { seg.InsertChannel = "other" },
		func(seg *meta.SegmentInfo) { seg.CollectionID = 2 },
		func(seg *meta.SegmentInfo) { seg.Binlogs, seg.ManifestPath = nil, "" },
		func(seg *meta.SegmentInfo) { seg.State, seg.Compacted = commonpb.SegmentState_Dropped, true },
	} {
		add(int64(i+20), edit)
	}
	data, err := snapshotAt(t, h, cut, ref)
	require.NoError(t, err)
	require.Equal(t, []int64{10, 11}, data.SegmentIDs)
	t.Run("candidate changes before locked read", func(t *testing.T) {
		changed := m.GetSegment(ctx, 10).Clone()
		changed.CommitTimestamp = cut.Timestamp
		defer mockey.Mock((*meta.Meta).GetSegment).To(func(mt *meta.Meta, _ context.Context, id int64) *meta.SegmentInfo {
			if id == 10 {
				return changed
			}
			return mt.Segments.GetSegment(id)
		}).Build().UnPatch()
		_, err := snapshotAt(t, h, cut, ref)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	})
	for _, edit := range []func(*meta.SegmentInfo){
		func(seg *meta.SegmentInfo) { seg.StorageVersion = storage.StorageV2 },
		func(seg *meta.SegmentInfo) { seg.ManifestPath = packed.MarshalManifestPath("import", 0) },
		func(seg *meta.SegmentInfo) { seg.ManifestPath = "bad" },
	} {
		add(12, edit)
		_, err = snapshotAt(t, h, cut, ref)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
}

func TestSnapshotLateImportSkipsPinnedLineage(t *testing.T) {
	h, cut := anchorFixture(t)
	m := h.s.meta
	add := func(id int64, parents ...int64) {
		seg := admissionSegment(id)
		seg.CommitTimestamp, seg.CompactionFrom = 80, parents
		seg.StorageVersion, seg.ManifestPath = storage.StorageV3, packed.MarshalManifestPath("import", 1)
		m.Segments.SetSegment(id, seg)
	}
	add(5)
	ref, err := h.s.refreshBroadcastDataView(t.Context(), 1)
	require.NoError(t, err)
	defer ref.Deref()
	require.Equal(t, []int64{5}, ref.DataView().GetShards()[0].Partitions[0].SegmentIds)

	// The pinned revision wins over both the current ID and its replacements.
	add(6, 5)
	add(7, 5)
	admissionRetire(m, 7)
	add(8, 7)
	add(9, 4) // An unrelated import whose original segment was collected.
	data, err := snapshotAt(t, h, cut, ref)
	require.NoError(t, err)
	require.Equal(t, []int64{5, 9}, data.SegmentIDs)
}

func TestSnapshotLateImportRetirement(t *testing.T) {
	for _, operation := range []string{"DropPartition", "Truncate", "CompactedBeforePin"} {
		t.Run(operation, func(t *testing.T) {
			ctx := t.Context()
			h, cut := anchorFixture(t)
			m := h.s.meta
			seg := admissionSegment(10)
			seg.IsImporting = true
			seg.StorageVersion, seg.ManifestPath = storage.StorageV3, packed.MarshalManifestPath("import", 1)
			m.Segments.SetSegment(10, seg)
			commit := func() {
				require.NoError(t, m.UpdateSegmentsInfo(ctx, meta.UpdateCommitTimestamp(10, 70), meta.UpdateIsImporting(10, false)))
			}
			if operation == "CompactedBeforePin" {
				commit()
				admissionRetire(m, 10)
			}
			ref, err := h.s.refreshBroadcastDataView(ctx, 1)
			require.NoError(t, err)
			defer ref.Deref()
			if operation != "CompactedBeforePin" {
				commit()
				if operation == "Truncate" {
					require.NoError(t, m.TruncateChannelByTime(ctx, admissionChannel, 80))
				} else {
					require.NoError(t, m.DropPartitionSegmentsAt(ctx, admissionChannel, []int64{1}, 80))
				}
			}
			require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 10).GetState())
			data, err := snapshotAt(t, h, cut, ref)
			require.NoError(t, err)
			require.Empty(t, data.SegmentIDs)
		})
	}
}
