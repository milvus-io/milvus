//go:build test && dynamic

package qvresource

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segmentload"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type testTransformSegmentWrapper struct {
	qnview.TransformSegment
}

func (s *testTransformSegmentWrapper) UnwrapTransformSegment() qnview.TransformSegment {
	return s.TransformSegment
}

func TestPhysicalSegmentLoader_PrepareLoadUsesCollection(t *testing.T) {
	schema := &schemapb.CollectionSchema{Name: "coll"}
	localCollection := segments.NewCollectionWithoutSegcoreForTest(1, schema)
	runtime := &queryViewCollectionRuntimeGuard{
		collection:   localCollection,
		collectionID: 1,
		schema:       schema,
	}

	var usedCollection *segments.Collection
	patch := mockey.Mock(segments.NewSegment).
		To(func(_ context.Context, collection *segments.Collection, _ segments.SegmentManager, _ segments.SegmentType, _ int64, _ *querypb.SegmentLoadInfo) (*segments.LocalSegment, error) {
			usedCollection = collection
			return nil, assert.AnError
		}).
		Build()
	t.Cleanup(func() {
		patch.UnPatch()
	})

	loader := physicalSegmentLoader{}
	_, err := loader.PrepareLoad(t.Context(), qnview.LoadRequest{
		Collection: runtime, LoadInfo: &querypb.SegmentLoadInfo{CollectionID: 1},
	}, &qnview.LoadResult{})
	require.ErrorIs(t, err, assert.AnError)
	assert.Same(t, localCollection, usedCollection)
}

func TestPhysicalSegmentLoaderRejectsInvalidBase(t *testing.T) {
	loader := physicalSegmentLoader{}
	for _, base := range []qnview.TransformSegment{
		&testTransformSegmentWrapper{},
		(*queryViewTransformSegment)(nil),
		&queryViewTransformSegment{},
	} {
		task, err := loader.PrepareLoad(t.Context(), qnview.LoadRequest{
			Collection: preparedQVRuntime(), LoadInfo: &querypb.SegmentLoadInfo{}, Base: base,
		}, &qnview.LoadResult{})
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.Nil(t, task)
		require.ErrorIs(t, loader.AdoptReadState(base, nil), merr.ErrServiceInternal)
	}
}

func TestPhysicalLoadPreservesManifestThroughFinalization(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.CommonCfg.BloomFilterEnabled.Key, "true"))
	t.Cleanup(func() { params.Reset(params.CommonCfg.BloomFilterEnabled.Key) })
	dir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	entries := packed.TextIndexStatEntries(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: 300, LogSize: 400, Files: []string{filepath.Join(dir, "text.v3")}},
	}, 3)
	entries = append(entries, packed.FieldBinlogStatEntry("bloom_filter", 100, &datapb.FieldBinlog{
		Binlogs: []*datapb.Binlog{{LogPath: filepath.Join(dir, "_stats", "bloom_filter.100", "1"), MemorySize: 700}},
	}))
	pointer, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(dir, packed.ManifestEarliest), config,
		&packed.ManifestUpdates{Stats: entries})
	require.NoError(t, err)
	manifest, err := packed.OpenLoadManifest(t.Context(), pointer, config)
	require.NoError(t, err)
	defer manifest.Close()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "body", DataType: schemapb.DataType_VarChar},
	}}
	collection := segments.NewCollectionWithoutSegcoreForTest(1, schema).WithLoadScope(nil, []int64{100, 101})
	runtime := &queryViewCollectionRuntimeGuard{collection: collection, collectionID: 1, schema: schema}
	input := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 7, StorageVersion: storage.StorageV3, ManifestPath: pointer}
	local := &segments.LocalSegment{}
	patch := mockey.Mock(segments.NewSegment).To(func(_ context.Context, _ *segments.Collection, _ segments.SegmentManager, _ segments.SegmentType, _ int64, info *querypb.SegmentLoadInfo) (*segments.LocalSegment, error) {
		require.Empty(t, info.GetTextStatsLogs())
		require.Empty(t, info.GetStatslogs())
		return local, nil
	}).Build()
	defer patch.UnPatch()
	prepare := mockey.Mock((*segmentload.Loader).PrepareBase).Return(&segmentload.Plan{}, nil).Build()
	defer prepare.UnPatch()
	execute := mockey.Mock((*segmentload.Plan).Execute).Return(nil).Build()
	defer execute.UnPatch()
	finalize := mockey.Mock((*segments.LocalSegment).FinalizeLoad).To(func(segment *segments.LocalSegment, ctx context.Context) error {
		require.Same(t, local, segment)
		require.NoError(t, ctx.Err())
		require.Same(t, manifest, packed.LoadManifestFromContext(ctx, pointer))
		return merr.ErrServiceResourceInsufficient
	}).Build()
	defer finalize.UnPatch()
	release := mockey.Mock((*segments.LocalSegment).Release).Return().Build()
	defer release.UnPatch()

	var result qnview.LoadResult
	task, err := physicalSegmentLoader{}.PrepareLoad(packed.WithLoadManifest(t.Context(), manifest),
		qnview.LoadRequest{Collection: runtime, LoadInfo: input}, &result)
	require.NoError(t, err)
	require.ErrorIs(t, task.Execute(t.Context()), merr.ErrServiceResourceInsufficient)
	require.Zero(t, result)
	task.Close()
	require.Equal(t, 1, release.Times())
	require.Empty(t, input.GetTextStatsLogs())
	require.Empty(t, input.GetStatslogs())
}

func TestPrepareLoadWithSharedColumnsUsesPrepareBaseFromRead(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	collection := segments.NewCollectionWithoutSegcoreForTest(1, schema).WithLoadScope(nil, []int64{100})
	runtime := &queryViewCollectionRuntimeGuard{collection: collection, collectionID: 1, schema: schema}
	input := &querypb.SegmentLoadInfo{CollectionID: 1, SegmentID: 10, PartitionID: 100, InsertChannel: "source", TransformStartAfterTimetick: 50}
	local := &segments.LocalSegment{}
	shared := &struct{ segments.ReadState }{}
	produced := &struct{ segments.ReadState }{}

	newSeg := mockey.Mock(segments.NewSegment).Return(local, nil).Build()
	defer newSeg.UnPatch()
	prepShared := mockey.Mock((*segmentload.Loader).PrepareBaseFromRead).To(func(_ *segmentload.Loader, _ context.Context, seg *segments.LocalSegment, reuse segments.ReadState, _ *querypb.SegmentLoadInfo) (*segmentload.Plan, error) {
		require.Same(t, local, seg)
		require.Same(t, shared, reuse)
		return &segmentload.Plan{}, nil
	}).Build()
	defer prepShared.UnPatch()
	prepBase := mockey.Mock((*segmentload.Loader).PrepareBase).Return(&segmentload.Plan{}, nil).Build()
	defer prepBase.UnPatch()
	exec := mockey.Mock((*segmentload.Plan).Execute).Return(nil).Build()
	defer exec.UnPatch()
	take := mockey.Mock((*segmentload.Plan).TakeReadState).Return(produced, nil).Build()
	defer take.UnPatch()
	fin := mockey.Mock((*segments.LocalSegment).FinalizeLoad).Return(nil).Build()
	defer fin.UnPatch()
	adopt := mockey.Mock((*segments.LocalSegment).AdoptReadState).To(func(seg *segments.LocalSegment, r segments.ReadState) error {
		require.Same(t, local, seg)
		require.Same(t, produced, r)
		return nil
	}).Build()
	defer adopt.UnPatch()

	var result qnview.LoadResult
	task, err := physicalSegmentLoader{}.PrepareLoad(t.Context(), qnview.LoadRequest{
		Collection: runtime, LoadInfo: input, Reuse: shared,
	}, &result)
	require.NoError(t, err)
	require.Zero(t, prepBase.Times())
	require.Equal(t, 1, prepShared.Times())
	require.NoError(t, task.Execute(t.Context()))
	require.NotNil(t, result.Base)
	require.Same(t, produced, result.Read)
	require.Equal(t, 1, adopt.Times())
	task.Close()
}
