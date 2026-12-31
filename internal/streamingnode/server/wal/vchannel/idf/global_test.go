package idf

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/globalstats"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/pathutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// The WAL retains sealed segments while an older DataVersion can still see them.
func setGrowingSnapshotCapture(source *walview.VChannelWALView) {
	source.CaptureQueryView = func(meta *viewpb.QueryViewMeta, capture func(walview.VChannelWALView)) bool {
		view := *source
		version := qviews.FromProtoDataVersion(meta.GetVersion().GetDataVersion())
		view.SegmentSnapshot.DataVersion = version
		view.SegmentSnapshot.Segments = nil
		for _, segment := range source.SegmentSnapshot.Segments {
			if walview.IsGrowingAt(segment.SealedAtDataVersion, version) {
				view.SegmentSnapshot.Segments = append(view.SegmentSnapshot.Segments, segment)
			}
		}
		capture(view)
		return true
	}
}

func expectGlobalDescriptors(coord *mocks.MockMixCoordClient, version qviews.DataVersion, descriptors ...*viewpb.GlobalStatsInfo) {
	coord.EXPECT().GetStreamingNodeQueryViewResources(mock.Anything, mock.MatchedBy(func(req *datapb.GetStreamingNodeQueryViewResourcesRequest) bool {
		if req.GetLoadInfoVersion() != 0 || len(req.GetPartitionIds()) != 0 ||
			!qviews.FromProtoDataVersion(req.GetDataVersion()).EQ(version) || len(req.GlobalStats) != len(descriptors) {
			return false
		}
		for i, field := range req.GlobalStats {
			if !proto.Equal(field, descriptors[i].Ref.Field) {
				return false
			}
		}
		return true
	})).Return(&datapb.GetStreamingNodeQueryViewResourcesResponse{
		Status: merr.Success(), CollectionId: 1, Vchannel: "v1", DataVersion: version.IntoProto(), GlobalStats: descriptors,
	}, nil).Once()
}

func bindGlobalTestView(manager *StatsManager, version qviews.DataVersion, refs ...*viewpb.FieldGlobalStatsRef) *viewBinding {
	return manager.BindView(&viewpb.QueryViewMeta{
		CollectionId: 1, ReplicaId: 1, Vchannel: "v1", SchemaVersion: 1, GlobalStats: refs,
		Version: &viewpb.QueryViewVersion{DataVersion: version.IntoProto()},
	}).(*viewBinding)
}

func TestGlobalDescriptorsFollowViewAndReplicaLifetime(t *testing.T) {
	coord := mocks.NewMockMixCoordClient(t)
	a := &model.GlobalStatsInfo{Key: model.GlobalStatsKey{CollectionID: 1, VChannel: "v1", FieldID: 102, GlobalID: 1}, Format: model.GlobalStatsFormatMap}
	b := a.Clone()
	b.Key.FieldID = 202
	refA, refB := a.IntoProto().Ref.Field, b.IntoProto().Ref.Field
	v1, v2 := qviews.DataVersion{StreamingVersion: 1}, qviews.DataVersion{StreamingVersion: 2}
	r := &StatsManager{provider: NewProvider(coord)}
	first := bindGlobalTestView(r, v1, refA)
	first.meta.LoadInfoVersion = 77
	expectGlobalDescriptors(coord, v1, a.IntoProto())
	require.NoError(t, first.acquireGlobals(t.Context()))
	// A later DataVersion may have different uncovered segments even for the same Global.
	next := bindGlobalTestView(r, v2, refA, refB)
	expectGlobalDescriptors(coord, v2, a.IntoProto(), b.IntoProto())
	require.NoError(t, next.acquireGlobals(t.Context()))
	require.Same(t, first.globals, next.globals)
	require.NoError(t, first.ReleaseResources())

	otherReplica := bindGlobalTestView(r, v2, refA, refB)
	otherReplica.meta.ReplicaId = 2
	otherNode := bindGlobalTestView(&StatsManager{provider: NewProvider(coord)}, v2, refA, refB)
	for _, view := range []*viewBinding{otherReplica, otherNode} {
		expectGlobalDescriptors(coord, v2, a.IntoProto(), b.IntoProto())
		require.NoError(t, view.acquireGlobals(t.Context()))
		require.NotSame(t, next.globals.Manager, view.globals.Manager)
		require.NoError(t, view.ReleaseResources())
	}
	require.Len(t, r.shards, 1)
	require.NoError(t, next.ReleaseResources())
	require.Empty(t, r.shards)

	again := bindGlobalTestView(r, v2, refA)
	expectGlobalDescriptors(coord, v2, a.IntoProto())
	require.NoError(t, again.acquireGlobals(t.Context()))
	require.NoError(t, again.ReleaseResources())
}

func TestStoppingRuntimeDiscardsLegacyWithoutSubtraction(t *testing.T) {
	paramtable.Init()
	cache := &paramtable.Get().LocalStorageCfg.Path
	old := cache.GetValue()
	require.NoError(t, paramtable.Get().Save(cache.Key, t.TempDir()))
	t.Cleanup(func() { _ = paramtable.Get().Save(cache.Key, old) })
	runtimeCtx, stop := context.WithCancel(t.Context())
	defer stop()
	versions := globalstats.NewManager("", func(context.Context, string) (storage.BM25StatsReader, error) {
		if runtimeCtx.Err() != nil {
			t.Error("closing the runtime must not reread a legacy segment")
			return nil, os.ErrNotExist
		}
		stats := storage.NewBM25Stats()
		stats.Append(map[uint32]float32{1: 1})
		return stats, nil
	}, nil)
	r := &StatsManager{provider: NewProvider(nil), shards: map[int64]*shardStats{1: {Manager: versions}}}
	require.NoError(t, r.Prepare(t.Context(), walview.VChannelWALView{RuntimeContext: runtimeCtx}))
	var bindings []*viewBinding
	for _, id := range []int64{1, 2} {
		b := bindGlobalTestView(r, qviews.DataVersion{StreamingVersion: id})
		b.fieldStats(102)
		require.NoError(t, b.bindShard(t.Context()))
		b.pendingLegacy = map[int64]map[int64][]string{102: {id: {"old"}}}
		require.NoError(t, b.acquireViewLegacy(t.Context(), nil))
		bindings = append(bindings, b)
	}
	dir := filepath.Join(pathutil.GetPath(pathutil.BM25Path, paramtable.GetNodeID()), "queryview")
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.NoError(t, os.Remove(filepath.Join(dir, entries[0].Name())))
	stop()
	for _, b := range bindings {
		require.NoError(t, b.ReleaseResources())
	}
	r.Close()
	require.Empty(t, r.shards)
	entries, err = os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestGlobalDescriptorMismatchDoesNotBindOrFallBack(t *testing.T) {
	coord := mocks.NewMockMixCoordClient(t)
	info := &model.GlobalStatsInfo{Key: model.GlobalStatsKey{CollectionID: 1, VChannel: "v1", FieldID: 102, GlobalID: 1}, Format: model.GlobalStatsFormatMap}
	v := qviews.DataVersion{StreamingVersion: 2}
	view := bindGlobalTestView(&StatsManager{provider: NewProvider(coord)}, v, info.IntoProto().Ref.Field)
	wrong := info.IntoProto()
	wrong.Ref.Field.Version++
	for _, tc := range []struct {
		infos []*viewpb.GlobalStatsInfo
		want  error
	}{
		{nil, merr.ErrServiceNotReady},
		{[]*viewpb.GlobalStatsInfo{wrong}, merr.ErrDataIntegrity},
	} {
		coord.EXPECT().GetStreamingNodeQueryViewResources(mock.Anything, mock.Anything).Return(&datapb.GetStreamingNodeQueryViewResourcesResponse{
			Status: merr.Success(), CollectionId: 1, Vchannel: "v1", DataVersion: v.IntoProto(), GlobalStats: tc.infos,
		}, nil).Once()
		require.ErrorIs(t, view.Prepare(t.Context(), nil), tc.want)
		require.Nil(t, view.byField[102].global)
	}
	expectGlobalDescriptors(coord, v, info.IntoProto())
	require.NoError(t, view.acquireGlobals(t.Context()))
	require.NoError(t, view.ReleaseResources())
}

func TestLegacyResolverSharesOnlyConcurrentManifestReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		coord := mocks.NewMockMixCoordClient(t)
		for revision, path := range map[int64]string{1: "manifest-v1", 2: "manifest-v2"} {
			coord.EXPECT().GetStreamingNodeQueryViewResources(mock.Anything, mock.MatchedBy(func(req *datapb.GetStreamingNodeQueryViewResourcesRequest) bool {
				return req.GetLegacySegmentVersions()[30] == revision
			})).Return(&datapb.GetStreamingNodeQueryViewResourcesResponse{
				Status:        merr.Success(),
				Bm25Resources: []*datapb.StreamingNodeBM25Resource{{SegmentId: 30, StorageVersion: storage.StorageV3, ManifestPath: path}},
			}, nil)
		}
		resume := make(chan struct{})
		read := mockey.Mock(sealedBM25Paths).To(func(resource *datapb.StreamingNodeBM25Resource) (map[int64][]string, error) {
			if resource.GetManifestPath() == "manifest-v1" {
				<-resume
			}
			return map[int64][]string{101: {"a"}, 102: {"b"}, 103: {resource.GetManifestPath()}}, nil
		}).Build()
		defer read.UnPatch()
		shard := new(shardStats)
		resolve := shard.legacyResolver(coord)
		load := func(field, revision int64) []string {
			key := model.GlobalStatsKey{CollectionID: 1, VChannel: "v1", FieldID: field, GlobalID: 1}
			paths, err := resolve(t.Context(), key, map[int64]int64{30: revision})
			if err != nil {
				t.Error(err)
			}
			return paths[30]
		}
		a, b := make(chan []string, 1), make(chan []string, 1)
		go func() { a <- load(101, 1) }()
		go func() { b <- load(102, 1) }()
		batch := make(chan []map[int64][]string, 1)
		go func() {
			paths, err := shard.resolveLegacyBatch(t.Context(), []*datapb.StreamingNodeBM25Resource{
				{SegmentId: 30, StorageVersion: storage.StorageV3, ManifestPath: "manifest-v1"},
				{SegmentId: 31, StorageVersion: storage.StorageV3, ManifestPath: "manifest-other"},
			})
			if err != nil {
				t.Error(err)
			}
			batch <- paths
		}()
		synctest.Wait()
		concurrentReads := read.Times()
		close(resume)
		require.Equal(t, 2, concurrentReads, "the shared first manifest must not block the second")
		paths := <-batch
		require.Equal(t, []string{"manifest-v1"}, paths[0][103])
		require.Equal(t, []string{"manifest-other"}, paths[1][103])
		require.Equal(t, []string{"a"}, <-a)
		require.Equal(t, []string{"b"}, <-b)
		require.Equal(t, []string{"b"}, load(102, 2))
		require.Equal(t, []string{"a"}, load(101, 1))
		require.Equal(t, 4, read.Times())
	})
}

func TestIDFWithWideMainDiffAndGrowing(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	one := storage.NewBM25Stats()
	one.Append(map[uint32]float32{7: 2})
	var sum storage.BM25StatsSum
	sum.Accumulate(one, false)
	main, err := sum.SerializeMain()
	require.NoError(t, err)
	const df = int64(math.MaxInt32) + 1
	common.Endian.PutUint64(main[4:], uint64(2*df))
	common.Endian.PutUint64(main[12:], uint64(4*df))
	common.Endian.PutUint64(main[24:], uint64(df))
	require.NoError(t, cm.Write(ctx, storage.GlobalBM25MainPath(root, 1, "v1", 102, 1, 11), main))
	require.NoError(t, cm.Write(ctx, storage.GlobalBM25DiffPath(root, 1, "v1", 102, 12), one.SerializeGlobalMap()))

	manager := NewProvider(nil, WithChunkManager(cm)).newShardStats()
	info := &model.GlobalStatsInfo{
		Key:     model.GlobalStatsKey{CollectionID: 1, VChannel: "v1", FieldID: 102, GlobalID: 1},
		Version: 1, Format: model.GlobalStatsFormatMap, Main: 11,
		Partitions: []model.GlobalStatsPartition{{PartitionID: 10}},
	}
	info.Partitions[0].Diffs.Add(model.GlobalStatsSegment, 1, model.GlobalStatsDiff{FileIDs: []int64{12}})
	handle, err := manager.Acquire(ctx, info.IntoProto(), nil)
	require.NoError(t, err)
	defer handle.Release(t.Context())
	require.NoError(t, handle.PreparePartitions(ctx, []int64{10}))
	store := newGrowingStatsStore(nil, []int64{102})
	store.segments[2] = &growingSegmentStats{stats: bm25Stats{102: one}}
	field := &viewFieldStats{global: handle, resource: &fieldResource{
		key: fieldKey{fieldID: 102}, growing: &growingRuntime{growingStore: store},
	}}
	snapshot := field.sealedStats([]uint32{7})
	require.NoError(t, field.addGrowing(qviews.DataVersion{StreamingVersion: 1}, snapshot))
	stats := snapshot.sum
	require.NoError(t, stats.ValidateSnapshot())
	require.Equal(t, df+2, stats.DocumentFrequency(7))
	query := typeutil.CreateSparseFloatRow([]uint32{7}, []float32{1})
	result := buildIDFResult(stats, &schemapb.SparseFloatArray{Contents: [][]byte{query}})
	require.Equal(t, 2.0, result.Avgdl)
	require.InDelta(t, math.Log(2), typeutil.SparseFloatRowValueAt(result.Vectors[0], 0), 1e-6)
}

func TestIDFWithReplayedDeletionDiff(t *testing.T) {
	// The main already excludes term 7, but recovery still sees the deletion.
	main, deleted, diff := storage.NewBM25Stats(), storage.NewBM25Stats(), storage.NewBM25Stats()
	main.Append(map[uint32]float32{8: 1}, map[uint32]float32{8: 1})
	deleted.Append(map[uint32]float32{7: 1})
	diff.Minus(deleted)
	manager := globalstats.NewManager("root", func(_ context.Context, path string) (storage.BM25StatsReader, error) {
		if path == storage.GlobalBM25MainPath("root", 1, "v1", 102, 1, 11) {
			return main, nil
		}
		return diff, nil
	}, nil)
	info := &model.GlobalStatsInfo{
		Key:     model.GlobalStatsKey{CollectionID: 1, VChannel: "v1", FieldID: 102, GlobalID: 1},
		Version: 1, Format: model.GlobalStatsFormatMap, Main: 11,
		Partitions: []model.GlobalStatsPartition{{PartitionID: 10}},
	}
	info.Partitions[0].Diffs.Add(model.GlobalStatsCompaction, 5, model.GlobalStatsDiff{FileIDs: []int64{12}})
	handle, err := manager.Acquire(t.Context(), info.IntoProto(), nil)
	require.NoError(t, err)
	defer handle.Release(t.Context())
	require.NoError(t, handle.PreparePartitions(t.Context(), nil))
	store := newGrowingStatsStore(nil, []int64{102})
	view := bindGlobalTestView(&StatsManager{}, qviews.DataVersion{StreamingVersion: 1})
	field := view.fieldStats(102)
	field.global = handle
	field.resource = &fieldResource{key: fieldKey{fieldID: 102}, growing: &growingRuntime{growingStore: store}}
	query := typeutil.CreateSparseFloatRow([]uint32{7, 8}, []float32{1, 1})
	requests := []queryresource.IDFRequest{{FieldID: 102, TFs: &schemapb.SparseFloatArray{Contents: [][]byte{query}}}}
	check := func(rows int64) {
		t.Helper()
		results, err := view.BuildIDFBatch(t.Context(), requests)
		require.NoError(t, err)
		got := results[0].Vectors[0]
		require.InDelta(t, math.Log1p((float64(rows)+0.5)/0.5), typeutil.SparseFloatRowValueAt(got, 0), 1e-6)
		require.InDelta(t, math.Log1p(0.5/(float64(rows)+0.5)), typeutil.SparseFloatRowValueAt(got, 1), 1e-6)
	}
	check(1) // DF(7) = -1 and DF(8) = 2 for one remaining document.
	// Growing offsets the deletion. Clamping the sealed counts early would overcount term 7.
	store.segments[2] = &growingSegmentStats{stats: bm25Stats{102: deleted}}
	check(2)
}

func TestGlobalViewBindingKeepsExactVersionAndGrowingHandoff(t *testing.T) {
	paramtable.Init()
	cache := &paramtable.Get().LocalStorageCfg.Path
	old := cache.GetValue()
	require.NoError(t, paramtable.Get().Save(cache.Key, t.TempDir()))
	t.Cleanup(func() { _ = paramtable.Get().Save(cache.Key, old) })
	schema := fieldTestSchema(1, 102)
	cm := storage.NewLocalChunkManager()
	legacyPath := filepath.Join(t.TempDir(), "bm25")
	coord := mocks.NewMockMixCoordClient(t)
	manager := globalstats.NewManager("/data", func(ctx context.Context, path string) (storage.BM25StatsReader, error) {
		if path == legacyPath {
			return readBM25Stats(ctx, cm, path)
		}
		stats := storage.NewBM25Stats()
		tf := float32(2)
		if path == storage.GlobalBM25DiffPath("/data", 1, "v1", 102, int64(1165086283)) {
			tf = 6
		}
		stats.Append(map[uint32]float32{7: tf})
		if path == storage.GlobalBM25DiffPath("/data", 1, "v1", 102, int64(1165086283)) {
			stats.Append(map[uint32]float32{7: tf})
		}
		return stats, nil
	}, new(shardStats).legacyResolver(coord))
	info := &model.GlobalStatsInfo{Key: model.GlobalStatsKey{CollectionID: 1, VChannel: "v1", FieldID: 102, GlobalID: 1}, Version: 1, Format: model.GlobalStatsFormatMap, Partitions: []model.GlobalStatsPartition{{PartitionID: 10, Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {1: {FileIDs: []int64{int64(3207222276)}}}}}}}
	// Segment 20 will enter Global. Segment 30 will keep its legacy file on seal.
	legacyStats := storage.NewBM25Stats()
	legacyStats.Append(map[uint32]float32{9: 3})
	data, err := legacyStats.Serialize()
	require.NoError(t, err)
	path := legacyPath
	require.NoError(t, cm.Write(t.Context(), path, data))
	legacy := &datapb.StreamingNodeBM25Resource{
		SegmentId: 30, PartitionId: 30, StorageVersion: storage.StorageV2,
		Bm25Binlogs: []*datapb.FieldBinlog{
			{FieldID: 102, Binlogs: []*datapb.Binlog{{LogPath: path}}},
			{FieldID: 202, Binlogs: []*datapb.Binlog{{LogPath: "backfilled-field/42"}}},
		},
	}
	coord.EXPECT().GetStreamingNodeQueryViewResources(mock.Anything, mock.MatchedBy(func(req *datapb.GetStreamingNodeQueryViewResourcesRequest) bool {
		revision, exists := req.GetLegacySegmentVersions()[30]
		return req.GetCollectionId() == 1 && req.GetVchannel() == "v1" && len(req.GetLegacySegmentVersions()) == 1 &&
			exists && revision == 0 && req.GetDataVersion() == nil
	})).Return(&datapb.GetStreamingNodeQueryViewResourcesResponse{
		Status:        merr.Success(),
		Bm25Resources: []*datapb.StreamingNodeBM25Resource{legacy},
	}, nil).Once()
	current := walview.VChannelWALView{
		CollectionID: 1, VChannel: "v1", Schema: schema, PartitionIDs: []int64{10, 30},
		RequiredFields: testRequiredFields(schema),
		SegmentSnapshot: walview.VisibleSegmentSnapshot{
			DataVersion: qviews.DataVersion{StreamingVersion: 10},
			Segments: []walview.VisibleSegment{
				{SegmentID: 20, PartitionID: 10, Data: walview.SegmentSnapshotData{InsertMessages: []message.ImmutableMessage{bm25Insert(t, 20, 6)}}},
				{SegmentID: 30, PartitionID: 30, Data: walview.SegmentSnapshotData{PersistedStorage: &streamingpb.L1SegmentPersistedStorage{
					Binlogs: []*streamingpb.L1SegmentBinLogs{{Bm25Binlog: legacy.Bm25Binlogs}},
				}}},
			},
		},
	}
	setGrowingSnapshotCapture(&current)
	r := &StatsManager{provider: NewProvider(coord, WithChunkManager(cm)), shards: map[int64]*shardStats{1: {Manager: manager}}}
	defer r.Close()
	require.NoError(t, r.Prepare(t.Context(), current))
	first := bindGlobalTestView(r, current.SegmentSnapshot.DataVersion, &viewpb.FieldGlobalStatsRef{FieldId: 102, GlobalId: 1, Version: 1})
	coord.EXPECT().GetStreamingNodeQueryViewResources(mock.Anything, mock.MatchedBy(func(req *datapb.GetStreamingNodeQueryViewResourcesRequest) bool {
		return len(req.GlobalStats) == 1
	})).Return(nil, merr.ErrServiceNotReady).Once()
	require.ErrorIs(t, first.Prepare(t.Context(), nil), merr.ErrServiceNotReady)
	expectGlobalDescriptors(coord, current.SegmentSnapshot.DataVersion, info.IntoProto())
	require.NoError(t, first.Prepare(t.Context(), nil))
	growing := first.fields[0].growing
	sealed := qviews.DataVersion{StreamingVersion: 12}
	require.Contains(t, growing.growingStore.segments, int64(20))
	query := []queryresource.IDFRequest{{FieldID: 102, TFs: &schemapb.SparseFloatArray{Contents: [][]byte{typeutil.CreateAndSortSparseFloatRow(map[uint32]float32{7: 1})}}}}
	check := func(b *viewBinding, avgdl, idf float64) {
		t.Helper()
		result, err := b.BuildIDFBatch(t.Context(), query)
		require.NoError(t, err)
		require.Equal(t, avgdl, result[0].Avgdl)
		require.Len(t, result[0].Vectors, 1)
		require.InDelta(t, idf, typeutil.SparseFloatRowValueAt(result[0].Vectors[0], 0), 1e-6)
	}
	check(first, 11.0/3, math.Log(8.0/5)) // 3 documents, 2 contain term 7.
	insert := bm25Insert(t, 20, 6, 11)
	require.NoError(t, r.ApplyLiveEvent(t.Context(), walview.VChannelResourceEvent{Message: insert}))
	current.SegmentSnapshot.Segments[0].Data.InsertMessages = append(current.SegmentSnapshot.Segments[0].Data.InsertMessages, insert)
	avgdl, idf := 17.0/4, math.Log(10.0/7) // 4 documents, 3 contain term 7.
	check(first, avgdl, idf)
	flush := message.NewManualFlushMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.ManualFlushMessageHeader{}).WithBody(&message.ManualFlushMessageBody{}).
		MustBuildMutable().WithTimeTick(12).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(12))
	require.NoError(t, r.ApplyLiveEvent(t.Context(), walview.VChannelResourceEvent{Message: flush}))
	require.True(t, growing.growingStore.segments[20].flushed)
	require.Nil(t, growing.growingStore.segments[20].sealedAt)
	check(first, avgdl, idf)
	legacySealed := qviews.DataVersion{StreamingVersion: 11}
	require.NoError(t, r.ApplyLiveEvent(t.Context(), walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 30, SealedAtDataVersion: legacySealed}}))
	require.NoError(t, r.ApplyLiveEvent(t.Context(), walview.VChannelResourceEvent{SegmentSealed: &walview.SegmentSealedEvent{SegmentID: 20, SealedAtDataVersion: sealed}}))
	next := info.Clone()
	next.Version = 3
	next.Partitions[0].Diffs.Add(model.GlobalStatsSegment, 2, model.GlobalStatsDiff{FileIDs: []int64{1165086283}})
	load := next.IntoProto()
	load.LegacyPartitions = []*viewpb.GlobalStatsLegacyPartition{{PartitionId: 30, SegmentIds: []int64{30}}}
	expectGlobalDescriptors(coord, sealed, load)
	current.SegmentSnapshot.DataVersion = sealed
	current.BaseGrowingTimeTick = 12
	current.SegmentSnapshot.Segments[0].SealedAtDataVersion = &sealed
	current.SegmentSnapshot.Segments[1].SealedAtDataVersion = &legacySealed
	second := bindGlobalTestView(r, sealed, &viewpb.FieldGlobalStatsRef{FieldId: 102, GlobalId: 1, Version: 3})
	require.NoError(t, second.Prepare(t.Context(), nil))
	require.Same(t, first.fields[0], second.fields[0], "same partition scope shares growing stats")
	check(first, avgdl, idf)
	check(second, avgdl, idf) // The old View uses growing 30; the new View uses its legacy fallback.

	// Releasing partition 30 changes only the View, with no new Global load.
	current.PartitionIDs = []int64{10}
	expectGlobalDescriptors(coord, sealed, load)
	partial := bindGlobalTestView(r, sealed, load.GetRef().GetField())
	require.NoError(t, partial.Prepare(t.Context(), nil))
	require.NotSame(t, second.fields[0], partial.fields[0])
	require.NotContains(t, partial.fields[0].growing.growingStore.segments, int64(30))
	check(partial, 14.0/3, math.Log(8.0/7))
	check(second, avgdl, idf)
	require.NoError(t, partial.ReleaseResources())
	require.Equal(t, 2, r.shards[1].views)
	check(first, avgdl, idf)
	require.NoError(t, first.ReleaseResources())
	require.NoError(t, r.BeforeRelease(t.Context(), sealed, 0))
	require.Empty(t, growing.growingStore.segments)
	check(second, avgdl, idf)
	require.NoError(t, second.ReleaseResources())
}

func TestGlobalGrowingRecoveryWhenNewerViewPreparesFirst(t *testing.T) {
	paramtable.Init()
	corpus := storage.NewBM25Stats()
	corpus.Append(map[uint32]float32{7: 4})
	var reads []string
	versions := globalstats.NewManager("/data", func(_ context.Context, path string) (storage.BM25StatsReader, error) {
		reads = append(reads, path)
		return corpus, nil
	}, nil)
	info := &model.GlobalStatsInfo{
		Key:    model.GlobalStatsKey{CollectionID: 1, VChannel: "v1", FieldID: 102, GlobalID: 1},
		Format: model.GlobalStatsFormatMap,
	}
	first := info.Clone()
	first.Version = 1
	first.Partitions = []model.GlobalStatsPartition{{
		PartitionID: 10, Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {20: {FileIDs: []int64{500}}}},
	}}
	coord := mocks.NewMockMixCoordClient(t)

	older := qviews.DataVersion{StreamingVersion: 10}
	registered := qviews.DataVersion{StreamingVersion: 10, CompactVersion: 1}
	sealed := qviews.DataVersion{StreamingVersion: 11}
	schema := fieldTestSchema(1, 102)
	base := walview.VChannelWALView{
		CollectionID: 1, VChannel: "v1", Schema: schema, PartitionIDs: []int64{10}, RequiredFields: testRequiredFields(schema),
		SegmentSnapshot: walview.VisibleSegmentSnapshot{DataVersion: older},
	}
	base.SegmentSnapshot.Segments = []walview.VisibleSegment{{
		SegmentID: 20, PartitionID: 10, SealedAtDataVersion: &sealed,
		Data: walview.SegmentSnapshotData{InsertMessages: []message.ImmutableMessage{bm25Insert(t, 20, 4)}},
	}}
	setGrowingSnapshotCapture(&base)
	var sealedLookups []qviews.DataVersion
	patch := mockey.Mock((*Provider).getSealedBM25Resources).To(func(_ *Provider, _ context.Context, _ int64, _ string, v qviews.DataVersion, _ []int64, _ uint64) ([]*datapb.StreamingNodeBM25Resource, error) {
		sealedLookups = append(sealedLookups, v)
		return nil, nil
	}).Build()
	defer patch.UnPatch()
	expectGlobalDescriptors(coord, registered, info.IntoProto())
	expectGlobalDescriptors(coord, sealed, first.IntoProto())
	r := &StatsManager{provider: NewProvider(coord), shards: map[int64]*shardStats{1: {Manager: versions}}}
	defer r.Close()
	require.NoError(t, r.Prepare(t.Context(), base))
	oldView := bindGlobalTestView(r, older)
	emptyView := bindGlobalTestView(r, registered, info.IntoProto().Ref.Field)
	newView := bindGlobalTestView(r, sealed, first.IntoProto().Ref.Field)
	query := []queryresource.IDFRequest{{FieldID: 102, TFs: &schemapb.SparseFloatArray{
		Contents: [][]byte{typeutil.CreateAndSortSparseFloatRow(map[uint32]float32{7: 1})},
	}}}
	// After a restart, the first diff can be ready before V0 or a legacy
	// View. All three must count segment 20 exactly once.
	for _, view := range []*viewBinding{newView, emptyView, oldView} {
		require.NoError(t, view.Prepare(t.Context(), nil))
		result, err := view.BuildIDFBatch(t.Context(), query)
		require.NoError(t, err)
		require.Equal(t, 4.0, result[0].Avgdl)
		require.Len(t, result[0].Vectors, 1)
		require.InDelta(t, math.Log(4.0/3), typeutil.SparseFloatRowValueAt(result[0].Vectors[0], 0), 1e-6)
	}
	require.Equal(t, []string{storage.GlobalBM25DiffPath("/data", 1, "v1", 102, 500)}, reads)
	growing := oldView.fields[0].growing
	recovered := growing.growingStore.segments[20]
	require.NotNil(t, recovered)
	require.Equal(t, &sealed, recovered.sealedAt)
	require.ErrorContains(t, growing.applyLiveMessage(t.Context(), bm25Insert(t, 20, 5, 12)), "already sealed")
	require.EqualValues(t, 1, recovered.stats[102].NumRow())
	require.Equal(t, []qviews.DataVersion{older}, sealedLookups, "only the View without a Global ref needs a sealed lookup")
	require.NoError(t, emptyView.ReleaseResources())
	require.NoError(t, oldView.ReleaseResources())
	require.NoError(t, newView.ReleaseResources())
}

func TestViewWithoutGlobalUsesItsSealedBM25Fields(t *testing.T) {
	paramtable.Init()
	cache := &paramtable.Get().LocalStorageCfg.Path
	old := cache.GetValue()
	require.NoError(t, paramtable.Get().Save(cache.Key, t.TempDir()))
	t.Cleanup(func() { _ = paramtable.Get().Save(cache.Key, old) })

	pinned := qviews.DataVersion{StreamingVersion: 12, CompactVersion: 3}
	coord := mocks.NewMockMixCoordClient(t)
	request := mock.MatchedBy(func(req *datapb.GetStreamingNodeQueryViewResourcesRequest) bool {
		return req.GetCollectionId() == 1 && req.GetVchannel() == "v1" &&
			len(req.GetPartitionIds()) == 1 && req.GetPartitionIds()[0] == 1 && len(req.GetLegacySegmentVersions()) == 0 &&
			qviews.FromProtoDataVersion(req.GetDataVersion()).EQ(pinned)
	})
	response := &datapb.GetStreamingNodeQueryViewResourcesResponse{
		Status: merr.Success(), CollectionId: 1, Vchannel: "v1", DataVersion: pinned.IntoProto(),
		Bm25Resources: []*datapb.StreamingNodeBM25Resource{
			{SegmentId: 10, PartitionId: 1, Bm25Binlogs: []*datapb.FieldBinlog{
				{FieldID: 102, Binlogs: []*datapb.Binlog{{LogPath: "a"}}},
				{FieldID: 202, Binlogs: []*datapb.Binlog{{LogPath: "b"}}},
			}},
		},
	}
	coord.EXPECT().GetStreamingNodeQueryViewResources(mock.Anything, request).Return(nil, merr.ErrServiceNotReady).Once()
	coord.EXPECT().GetStreamingNodeQueryViewResources(mock.Anything, request).Return(response, nil).Once()
	reads := map[string]int{}
	main := storage.GlobalBM25MainPath("/data", 1, "v1", 102, 1, 42)
	tokens := map[string]float32{"a": 2, "b": 6, main: 3}
	r := &StatsManager{provider: NewProvider(coord)}
	versions := globalstats.NewManager("/data", func(_ context.Context, path string) (storage.BM25StatsReader, error) {
		if r.prepareMu.TryLock() {
			r.prepareMu.Unlock()
		} else {
			t.Error("legacy I/O must not block other replicas releasing growing fields")
		}
		reads[path]++
		stats := storage.NewBM25Stats()
		stats.Append(map[uint32]float32{7: tokens[path]})
		return stats, nil
	}, nil)
	schema := fieldTestSchema(1, 102, 202)
	base := walview.VChannelWALView{
		CollectionID: 1, VChannel: "v1", Schema: schema, PartitionIDs: []int64{1},
		RequiredFields:  testRequiredFields(schema),
		SegmentSnapshot: walview.VisibleSegmentSnapshot{DataVersion: qviews.DataVersion{StreamingVersion: 10}},
	}
	setGrowingSnapshotCapture(&base)
	r.shards = map[int64]*shardStats{1: {Manager: versions}}
	defer r.Close()
	require.NoError(t, r.Prepare(t.Context(), base))
	b := bindGlobalTestView(r, pinned)
	require.ErrorIs(t, b.Prepare(t.Context(), nil), merr.ErrServiceNotReady)
	require.False(t, b.resolved)
	require.NoError(t, b.Prepare(t.Context(), nil))
	require.NoError(t, b.Prepare(t.Context(), nil))
	require.Same(t, versions, b.globals.Manager)
	require.Empty(t, b.meta.GetGlobalStats())
	query := &schemapb.SparseFloatArray{Contents: [][]byte{typeutil.CreateAndSortSparseFloatRow(map[uint32]float32{7: 1})}}
	requests := []queryresource.IDFRequest{{FieldID: 102, TFs: query}, {FieldID: 202, TFs: query}}
	results, err := b.BuildIDFBatch(t.Context(), requests)
	require.NoError(t, err)
	require.Equal(t, 2.0, results[0].Avgdl)
	require.InDelta(t, math.Log(4.0/3), typeutil.SparseFloatRowValueAt(results[0].Vectors[0], 0), 1e-6)
	require.Equal(t, 6.0, results[1].Avgdl)
	require.InDelta(t, math.Log(4.0/3), typeutil.SparseFloatRowValueAt(results[1].Vectors[0], 0), 1e-6)
	require.Equal(t, map[string]int{"a": 1, "b": 1}, reads)

	// Only the field without a ref needs legacy files. The complete field uses its own main.
	resolve := mockey.Mock(sealedBM25Paths).To(func(*datapb.StreamingNodeBM25Resource) (map[int64][]string, error) {
		return nil, merr.ErrServiceUnavailable
	}).Build()
	defer resolve.UnPatch()
	next := qviews.DataVersion{StreamingVersion: 13}
	info := &model.GlobalStatsInfo{
		Key:     model.GlobalStatsKey{CollectionID: 1, VChannel: "v1", FieldID: 102, GlobalID: 1},
		Version: 1, Format: model.GlobalStatsFormatMap, Main: 42,
	}
	expectGlobalDescriptors(coord, next, info.IntoProto())
	coord.EXPECT().GetStreamingNodeQueryViewResources(mock.Anything, mock.MatchedBy(func(req *datapb.GetStreamingNodeQueryViewResourcesRequest) bool {
		return len(req.GlobalStats) == 0 && qviews.FromProtoDataVersion(req.GetDataVersion()).EQ(next)
	})).Return(&datapb.GetStreamingNodeQueryViewResourcesResponse{
		Status: merr.Success(), CollectionId: 1, Vchannel: "v1", DataVersion: next.IntoProto(), Bm25Resources: response.Bm25Resources,
	}, nil).Once()
	mixed := bindGlobalTestView(r, next, info.IntoProto().GetRef().GetField())
	require.NoError(t, mixed.Prepare(t.Context(), nil))
	require.Zero(t, resolve.Times(), "the pinned legacy field should not reopen the manifest")
	require.NoError(t, b.ReleaseResources())
	results, err = mixed.BuildIDFBatch(t.Context(), requests)
	require.NoError(t, err)
	require.Equal(t, 3.0, results[0].Avgdl)
	require.Equal(t, 6.0, results[1].Avgdl)
	require.Equal(t, map[string]int{"a": 1, "b": 1, main: 1}, reads)
	require.NoError(t, mixed.ReleaseResources())

	// No partitions loaded must not be sent as an unrestricted RPC.
	base.PartitionIDs = []int64{}
	empty := bindGlobalTestView(r, next)
	require.NoError(t, empty.Prepare(t.Context(), nil))
	require.NoError(t, empty.ReleaseResources())
}
