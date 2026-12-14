package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type captureTestHandler struct {
	meta.Handler
	data *snapshotstorage.SnapshotData
}

func (h *captureTestHandler) GenSnapshotShard(context.Context, int64, *msgpb.MsgPosition) (*snapshotstorage.SnapshotData, error) {
	return h.data, nil
}

func (h *captureTestHandler) PopulateSnapshotMetadata(_ context.Context, data *snapshotstorage.SnapshotData) error {
	data.Collection = proto.Clone(h.data.Collection).(*datapb.CollectionDescription)
	return nil
}

func captureFixture(t *testing.T) (*Manager, *datapb.SnapshotShardCapture) {
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	sm := &SnapshotMeta{chunkManager: cm, writer: snapshotstorage.NewSnapshotWriter(cm), reader: snapshotstorage.NewSnapshotReader(cm), SnapshotPendingCollections: typeutil.NewUniqueSet(), SnapshotID2Info: typeutil.NewConcurrentMap[int64, *datapb.SnapshotInfo]()}
	h := &captureTestHandler{data: &snapshotstorage.SnapshotData{SegmentIDs: []int64{10}, SnapshotInfo: &datapb.SnapshotInfo{CollectionId: 1, CreateTs: 100}, Collection: &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Name: "source"}}, Segments: []*datapb.SegmentDescription{{SegmentId: 10, ChannelName: "v1", PartitionId: 1}}}}
	patch := mockey.Mock((*meta.Meta).GetCollection).Return(&meta.CollectionInfo{ID: 1, State: etcdpb.CollectionState_CollectionCreated}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	return NewSnapshotManager(&meta.Meta{}, sm, nil, nil, h, nil, nil, nil), &datapb.SnapshotShardCapture{SnapshotId: 42, CollectionId: 1, Vchannel: "v1", LocalCut: &msgpb.MsgPosition{ChannelName: "v1", Timestamp: 100}}
}

func TestSnapshotCapturePersistedRecipeNeverRescans(t *testing.T) {
	m, capture := captureFixture(t)
	finished, err := m.CaptureSnapshotShard(t.Context(), capture, nil)
	require.NoError(t, err)
	require.NotEmpty(t, finished.GetMetadataPath())
	require.Empty(t, capture.GetMetadataPath())
	m.handler.(*captureTestHandler).data.Segments[0].SegmentId = 999
	captures := map[string]*datapb.SnapshotShardCapture{"v1": finished}
	data, err := m.assembleCaptures(t.Context(), 1, 42, []*msgpb.MsgPosition{capture.LocalCut}, captures, nil)
	require.NoError(t, err)
	require.EqualValues(t, 10, data.Segments[0].GetSegmentId())
	published := (*datapb.SnapshotInfo)(nil)
	get := mockey.Mock((*SnapshotMeta).GetSnapshot).To(func(context.Context, int64, string) (*datapb.SnapshotInfo, error) {
		if published != nil {
			return published, nil
		}
		return nil, merr.ErrSnapshotNotFound
	}).Build()
	defer get.UnPatch()
	fail := true
	save := mockey.Mock((*SnapshotMeta).SaveSnapshot).To(func(_ *SnapshotMeta, _ context.Context, data *snapshotstorage.SnapshotData) error {
		require.EqualValues(t, 10, data.Segments[0].GetSegmentId())
		if fail {
			return merr.ErrServiceUnavailable
		}
		published = proto.Clone(data.SnapshotInfo).(*datapb.SnapshotInfo)
		return nil
	}).Build()
	defer save.UnPatch()
	_, err = m.CreateSnapshotFromCaptures(t.Context(), 1, "snapshot", "description", 60, []*msgpb.MsgPosition{capture.LocalCut}, 42, captures, nil)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	fail = false
	_, err = m.CreateSnapshotFromCaptures(t.Context(), 1, "snapshot", "description", 60, []*msgpb.MsgPosition{capture.LocalCut}, 42, captures, nil)
	require.NoError(t, err)
	// Descriptors are now gone; committed-ID replay must finish without rereading them.
	_, err = m.CreateSnapshotFromCaptures(t.Context(), 1, "snapshot", "description", 60, []*msgpb.MsgPosition{capture.LocalCut}, 42, captures, nil)
	require.NoError(t, err)
}

func TestSnapshotCaptureValidationAndFailures(t *testing.T) {
	m, capture := captureFixture(t)
	failure := merr.ErrServiceUnavailable
	generate := mockey.Mock((*captureTestHandler).GenSnapshotShard).Return(nil, failure).Build()
	_, err := m.CaptureSnapshotShard(t.Context(), capture, nil)
	require.ErrorIs(t, err, failure)
	generate.UnPatch()
	write := mockey.Mock((*snapshotstorage.SnapshotWriter).SaveToRootWithSize).Return("", int64(0), failure).Build()
	_, err = m.CaptureSnapshotShard(t.Context(), capture, nil)
	require.ErrorIs(t, err, failure)
	write.UnPatch()
	finished, err := m.CaptureSnapshotShard(t.Context(), capture, nil)
	require.NoError(t, err)
	positions := []*msgpb.MsgPosition{capture.LocalCut}
	captures := map[string]*datapb.SnapshotShardCapture{"v1": finished}
	for _, tc := range []struct {
		positions []*msgpb.MsgPosition
		captures  map[string]*datapb.SnapshotShardCapture
	}{
		{positions, nil}, {nil, captures}, {append(positions, capture.LocalCut), captures}, {positions, map[string]*datapb.SnapshotShardCapture{"v1": capture}},
	} {
		_, err = m.assembleCaptures(t.Context(), 1, 42, tc.positions, tc.captures, nil)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
	_, err = m.assembleCaptures(t.Context(), 2, 42, positions, captures, nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	missing := proto.Clone(finished).(*datapb.SnapshotShardCapture)
	missing.MetadataPath += "missing"
	_, err = m.assembleCaptures(t.Context(), 1, 42, positions, map[string]*datapb.SnapshotShardCapture{"v1": missing}, nil)
	require.Error(t, err)
	second := proto.Clone(capture).(*datapb.SnapshotShardCapture)
	second.Vchannel = "v2"
	second.LocalCut = &msgpb.MsgPosition{ChannelName: "v2", Timestamp: 120}
	shardData := m.handler.(*captureTestHandler).data
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	defer mockey.Mock(meta.CreateStorageConfig).Return(cfg).Build().UnPatch()
	base := filepath.Join(cfg.RootPath, "insert_log", "1", "1", "11")
	native := packed.ManifestIndexInfo{
		ColumnName: "100", FieldID: 100, IndexID: 10, BuildID: 56, IndexName: "vec",
		IndexType: "FLAT", IndexVersion: 1, Path: "56/1", IndexFileKeys: []string{"index.bin"},
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
	}
	manifest, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), cfg, &packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{native}})
	require.NoError(t, err)
	shardData.Segments[0] = &datapb.SegmentDescription{
		SegmentId: 11, ChannelName: "v2", PartitionId: 1, StorageVersion: storage.StorageV3, ManifestPath: manifest, ManifestHasIndex: proto.Bool(true),
		IndexFiles: []*indexpb.IndexFilePathInfo{{SegmentID: 11, FieldID: 101, IndexID: 12, BuildID: 55}},
	}
	shardData.SegmentIDs = []int64{11}
	shardData.IndexFilesFromManifest = true
	shardData.BuildIDs = []int64{55, 56}
	frozen, err := m.CaptureSnapshotShard(t.Context(), second, nil)
	require.NoError(t, err)
	captures["v2"] = frozen
	merged, err := m.assembleCaptures(t.Context(), 1, 42, append(positions, second.LocalCut), captures, nil)
	require.NoError(t, err)
	require.True(t, merged.IndexFilesFromManifest)
	require.ElementsMatch(t, []int64{55, 56}, merged.BuildIDs)
	require.ElementsMatch(t, []int64{10, 11}, merged.SegmentIDs)
	require.Len(t, merged.StorageManifests, 1)
	require.EqualValues(t, 11, merged.StorageManifests[0].GetSegmentId())
	require.Equal(t, manifest, merged.StorageManifests[0].GetManifest())

	published := NewReplicaSnapshotTestMeta(t)
	merged.SnapshotInfo.Name = "merged"
	merged.Indexes = []*indexpb.IndexInfo{{IndexID: 10, FieldID: 100, IndexName: "vec"}}
	require.NoError(t, published.SaveSnapshot(t.Context(), merged))
	recovered := NewReplicaSnapshotTestMeta(t)
	recovered.catalog, recovered.reader = published.catalog, published.reader
	require.NoError(t, recovered.reload(t.Context()))
	require.True(t, recovered.loadUnloadedRefIndexes())
	recovered.RebuildAllSegmentProtection()
	ref, ok := recovered.SnapshotID2RefIndex.Get(42)
	require.True(t, ok)
	require.True(t, ref.IsLoaded())
	require.ElementsMatch(t, []int64{10, 11}, ref.GetSegmentIDs())
	require.ElementsMatch(t, []int64{55, 56}, ref.GetBuildIDs())
	require.True(t, recovered.IsBuildIDGCBlocked(1, 56))
	require.False(t, recovered.IsBuildIDGCBlocked(1, 57))
	recovered.SetManifestIndexReader((&meta.Meta{}).ReadManifestIndexesWithIO)
	persisted, err := recovered.ReadSnapshotDataByID(t.Context(), 1, "merged", true, 42)
	require.NoError(t, err)
	require.True(t, persisted.IndexFilesFromManifest)
	require.Len(t, persisted.StorageManifests, 1)
	require.True(t, proto.Equal(merged.StorageManifests[0], persisted.StorageManifests[0]))
	require.Equal(t, manifest, persisted.Segments[1].GetManifestPath())
	var builds []int64
	for _, file := range persisted.Segments[1].GetIndexFiles() {
		builds = append(builds, file.GetBuildID())
	}
	require.ElementsMatch(t, []int64{55, 56}, builds)
	m.handler.(*captureTestHandler).data.Collection.Schema.Name = "changed"
	frozen, err = m.CaptureSnapshotShard(t.Context(), second, nil)
	require.NoError(t, err)
	captures["v2"] = frozen
	_, err = m.assembleCaptures(t.Context(), 1, 42, append(positions, second.LocalCut), captures, nil)
	require.NoError(t, err, "shard descriptors do not determine the final collection recipe")
	require.NoError(t, m.snapshotMeta.releaseCaptures(t.Context(), 42))
	m.snapshotMeta.SnapshotID2Info.Insert(42, &datapb.SnapshotInfo{Id: 42, CollectionId: 1, State: datapb.SnapshotState_SnapshotStateCommitted, ChannelSeekPositions: positions})
	_, err = m.CaptureSnapshotShard(t.Context(), capture, nil)
	require.NoError(t, err)
	changed := proto.Clone(capture).(*datapb.SnapshotShardCapture)
	changed.CollectionId = 2
	_, err = m.CaptureSnapshotShard(t.Context(), changed, nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	changed.CollectionId = 1
	changed.LocalCut.Timestamp++
	_, err = m.CaptureSnapshotShard(t.Context(), changed, nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	m.snapshotMeta.SnapshotID2Info.Remove(42)
	patch := mockey.Mock((*meta.CollectionInfo).IsCreated).Return(false).Build()
	defer patch.UnPatch()
	_, err = m.CaptureSnapshotShard(t.Context(), capture, nil)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
}

type anchoredCaptureHandler struct {
	*captureTestHandler
	unversioned bool
	seen        map[string]*viewpb.DataVersion
}

func (h *anchoredCaptureHandler) CaptureDataViewShard(_ context.Context, c *datapb.SnapshotShardCapture, v *viewpb.DataVersion) (*snapshotstorage.SnapshotData, error) {
	c.L0SegmentIds = []int64{9}
	h.seen[c.Vchannel] = proto.CloneOf(v)
	if h.unversioned {
		return h.data, nil
	}
	return nil, nil
}

func (h *anchoredCaptureHandler) ReadDataViewShard(_ context.Context, c *datapb.SnapshotShardCapture, v *viewpb.DataVersion, data *snapshotstorage.SnapshotData) error {
	if !proto.Equal(h.seen[c.Vchannel], v) {
		return merr.ErrDataIntegrity
	}
	data.Segments = append(data.Segments, &datapb.SegmentDescription{SegmentId: 9, SegmentLevel: datapb.SegmentLevel_L0})
	data.SegmentIDs = append(data.SegmentIDs, 9)
	return nil
}

func TestSnapshotAnchorCleansUnacknowledgedAttempts(t *testing.T) {
	ctx := t.Context()
	m, c := captureFixture(t)
	cm := m.snapshotMeta.chunkManager
	sm, err := NewSnapshotMeta(ctx, kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), ""), cm)
	require.NoError(t, err)
	t.Cleanup(sm.LoaderCancel)
	m.snapshotMeta = sm
	h := &anchoredCaptureHandler{captureTestHandler: m.handler.(*captureTestHandler), unversioned: true, seen: make(map[string]*viewpb.DataVersion)}
	m.handler = h
	v := &viewpb.DataVersion{CompactVersion: 7}
	lost, err := m.CaptureSnapshotShard(ctx, c, v)
	require.NoError(t, err)
	neighbor := filepath.Join(sm.captureRoot(420), "keep")
	require.NoError(t, cm.Write(ctx, neighbor, nil))
	// The process lost the ACK. On replay the entire shard is now versioned.
	h.unversioned = false
	v = &viewpb.DataVersion{CompactVersion: 8}
	frozen, err := m.CaptureSnapshotShard(ctx, c, v)
	require.NoError(t, err)
	require.Empty(t, frozen.MetadataPath)
	publish := func() error {
		_, err := m.CreateSnapshotFromCaptures(ctx, 1, "snap", "", 0, []*msgpb.MsgPosition{c.LocalCut}, 42,
			map[string]*datapb.SnapshotShardCapture{"v1": frozen}, map[string]*viewpb.DataVersion{"v1": v})
		return err
	}
	v.CompactVersion++
	require.ErrorIs(t, publish(), merr.ErrDataIntegrity)
	v.CompactVersion--
	require.FileExists(t, lost.MetadataPath)
	require.NoError(t, publish())
	require.NoFileExists(t, lost.MetadataPath)
	require.NoDirExists(t, sm.captureRoot(42))
	require.NoError(t, cm.Write(ctx, lost.MetadataPath, nil))
	_, err = m.CreateSnapshotWithID(ctx, 1, "snap", "", 0, nil, 42)
	require.NoError(t, err)
	require.FileExists(t, lost.MetadataPath)
	fail := mockey.Mock((*storage.LocalChunkManager).Remove).Return(merr.ErrServiceUnavailable).Build()
	err = publish()
	fail.UnPatch()
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.FileExists(t, lost.MetadataPath)
	require.NoError(t, publish())
	require.NoFileExists(t, lost.MetadataPath)
	require.NoDirExists(t, sm.captureRoot(42))
	require.NoError(t, publish())
	require.FileExists(t, neighbor)
}

func TestSnapshotCaptureRemotePrefix(t *testing.T) {
	sm := &SnapshotMeta{chunkManager: storage.NewRemoteChunkManagerForTesting(nil, "bucket", "files")}
	defer mockey.Mock((*storage.RemoteChunkManager).RemoveWithPrefix).To(func(_ context.Context, prefix string) error {
		require.Equal(t, "files/snapshot-captures/42/", prefix)
		return merr.ErrServiceUnavailable
	}).Build().UnPatch()
	require.ErrorIs(t, sm.releaseCaptures(t.Context(), 42), merr.ErrServiceUnavailable)
}

func TestSnapshotAnchorObjectLifetime(t *testing.T) {
	for label, legacy := range map[string]bool{"pure V3": false, "mixed": true} {
		t.Run(label, func(t *testing.T) {
			m, c := captureFixture(t)
			h := &anchoredCaptureHandler{captureTestHandler: m.handler.(*captureTestHandler), unversioned: legacy, seen: make(map[string]*viewpb.DataVersion)}
			m.handler = h
			v := &viewpb.DataVersion{CompactVersion: 7}
			frozen, err := m.CaptureSnapshotShard(t.Context(), c, v)
			require.NoError(t, err)
			require.Equal(t, []int64{9}, frozen.L0SegmentIds)
			require.Equal(t, legacy, frozen.MetadataPath != "")
			metaRoot := m.snapshotMeta.captureRoot(42)
			_, err = os.Stat(metaRoot)
			if legacy {
				require.NoError(t, err)
			} else {
				require.True(t, os.IsNotExist(err))
			}
			captures := map[string]*datapb.SnapshotShardCapture{"v1": frozen}
			versions := map[string]*viewpb.DataVersion{"v1": v}
			get := mockey.Mock((*SnapshotMeta).GetSnapshot).Return(nil, merr.ErrSnapshotNotFound).Build()
			save := mockey.Mock((*SnapshotMeta).SaveSnapshot).To(func(_ *SnapshotMeta, _ context.Context, d *snapshotstorage.SnapshotData) error {
				require.Contains(t, d.SegmentIDs, int64(9))
				require.Equal(t, legacy, slices.Contains(d.SegmentIDs, int64(10)))
				require.NotNil(t, d.Collection.GetSchema())
				return nil
			}).Build()
			id, err := m.CreateSnapshotFromCaptures(t.Context(), 1, "test", "", 0, []*msgpb.MsgPosition{c.LocalCut}, 42, captures, versions)
			get.UnPatch()
			save.UnPatch()
			require.NoError(t, err)
			require.EqualValues(t, 42, id)
			if legacy {
				_, err = os.Stat(frozen.MetadataPath)
				require.True(t, os.IsNotExist(err))
			}
		})
	}
}
