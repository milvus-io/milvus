package growingruntime

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestGrowingTextMatchResourceLifetime(t *testing.T) {
	paramtable.Init()
	root := t.TempDir()
	ttl := &paramtable.Get().CommonCfg.FileResourceCacheTTL
	defer ttl.SwapTempValue(ttl.SwapTempValue("0s"))
	local := &paramtable.Get().LocalStorageCfg.Path
	defer local.SwapTempValue(local.SwapTempValue(root))
	cm := storage.NewLocalChunkManager()
	file := filepath.Join(root, "stop.txt")
	require.NoError(t, cm.Write(t.Context(), file, []byte("the\n")))
	const params = `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"remote","resource_name":"terms","file_name":"stop.txt"}}]}`
	schema := &schemapb.CollectionSchema{FileResourceIds: []int64{88003}, Fields: []*schemapb.FieldSchema{{
		FieldID: 101, Name: "body", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
			{Key: common.EnableAnalyzerKey, Value: "true"},
			{Key: common.EnableMatchKey, Value: "true"},
			{Key: common.AnalyzerParamKey, Value: params},
		},
	}}}
	updated := proto.CloneOf(schema)
	updated.Version++
	updated.FileResourceIds = []int64{88004}
	var fetches []int64
	fileresource.SetResourceFetcher(cm, func(_ context.Context, ids []int64, names []string) ([]*internalpb.FileResourceInfo, error) {
		require.Len(t, ids, 1)
		require.Empty(t, names)
		fetches = append(fetches, ids[0])
		return []*internalpb.FileResourceInfo{{Id: ids[0], Name: "terms", Path: file}}, nil
	})
	defer fileresource.SetResourceFetcher(nil, nil)
	inactive := proto.CloneOf(schema)
	inactive.Fields[0].TypeParams[1].Value = "false"
	unused, err := fileresource.AcquireTextMatch(t.Context(), inactive)
	require.NoError(t, err)
	unused.Close()
	require.Empty(t, fetches, "a BM25-only field must not trigger index resource downloads")

	// Keep the real FileResource manager and capture the binding at the native boundary.
	owners := make(map[*segcore.CCollection]string)
	defer mockey.Mock(segcore.PrepareTextSchema).To(func(_ *schemapb.CollectionSchema, extra string) (*segcore.CCollection, error) {
		owner := &segcore.CCollection{}
		owners[owner] = extra
		return owner, nil
	}).Build().UnPatch()
	var binding string
	defer mockey.Mock(segcore.CreateCCollection).To(func(req *segcore.CreateCCollectionRequest) (*segcore.CCollection, error) {
		binding = owners[req.PreparedSchema]
		return &segcore.CCollection{}, nil
	}).Build().UnPatch()
	defer mockey.Mock((*segcore.CCollection).UpdateSchema).Return(nil).Build().UnPatch()
	defer mockey.Mock((*segcore.CCollection).Release).Return().Build().UnPatch()
	native := mock_segcore.NewMockCSegment(t)
	native.EXPECT().Release().Return().Times(4)
	defer mockey.Mock(segcore.CreateCSegmentWithContext).Return(native, nil).Build().UnPatch()

	// The read schema is ahead of the current write schema. Prepare the latter
	// even if there are no segments yet.
	ctx := t.Context()
	view := walview.VChannelWALView{CollectionID: 1, Schema: updated, WriteSchema: schema}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, newRuntime().Prepare(canceled, view), context.Canceled)
	require.Empty(t, fetches)
	r := newRuntime()
	defer r.Close()
	require.NoError(t, r.Prepare(ctx, view))
	require.Equal(t, []int64{88003}, fetches)
	oldPath := r.writeResources.Deref().Resolved()[0].LocalPath
	require.FileExists(t, oldPath)
	old := r.getOrCreateSegment(1, 1)

	alter := message.NewAlterCollectionMessageBuilderV2().WithVChannel("p_1v0").
		WithHeader(&messagespb.AlterCollectionMessageHeader{
			CollectionId: 1, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionSchema}},
		}).
		WithBody(&messagespb.AlterCollectionMessageBody{Updates: &messagespb.AlterCollectionMessageUpdates{Schema: updated}}).
		MustBuildMutable().WithTimeTick(100).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(100))
	require.NoError(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: alter}))
	require.Equal(t, []int64{88003, 88004}, fetches)
	newPath := r.writeResources.Deref().Resolved()[0].LocalPath
	require.FileExists(t, newPath)
	require.FileExists(t, oldPath)

	// Neither segment has opened a writer before ALTER. Their first use must
	// keep the binding chosen at allocation, with no further metadata calls.
	require.NoError(t, old.ensureCSegment(ctx, 101, nil))
	require.JSONEq(t, `{"storage_name":"analyzer-demand","resource_map":{"terms":88003}}`, binding)
	current := r.getOrCreateSegment(2, 1)
	require.NoError(t, current.ensureCSegment(ctx, 102, nil))
	require.JSONEq(t, `{"storage_name":"analyzer-demand","resource_map":{"terms":88004}}`, binding)
	require.Equal(t, []int64{88003, 88004}, fetches)

	_, pinned := old.pinIfVisible(qviews.DataVersion{})
	require.True(t, pinned)
	r.Close()
	require.NoFileExists(t, newPath)
	require.FileExists(t, oldPath)
	old.unpin()
	require.NoFileExists(t, oldPath)

	// A historical snapshot can contain an old allocation without any rows.
	// It needs its own binding before the first post-recovery insert.
	// Legacy snapshots may also contain two different bodies at one version.
	view.WriteSchema = proto.CloneOf(updated)
	view.WriteSchema.Version = schema.Version
	view.SegmentSnapshot.Segments = []walview.VisibleSegment{
		{SegmentID: 1, PartitionID: 1, Schema: schema},
		{SegmentID: 2, PartitionID: 1, Schema: proto.CloneOf(schema), Data: walview.SegmentSnapshotData{
			PersistedStorage: &streamingpb.L1SegmentPersistedStorage{},
		}},
	}
	native.EXPECT().Load(ctx).Return(nil).Once()
	recovered := newRuntime()
	defer recovered.Close()
	require.NoError(t, recovered.Prepare(ctx, view))
	require.FileExists(t, newPath)
	require.FileExists(t, oldPath)
	require.Same(t, recovered.segments[1].textResources.Deref(), recovered.segments[2].textResources.Deref())
	require.Equal(t, oldPath, recovered.segments[1].textResources.Deref().Resolved()[0].LocalPath)
	require.JSONEq(t, `{"storage_name":"analyzer-demand","resource_map":{"terms":88003}}`, binding)
	recovered.Close()
	require.NoFileExists(t, oldPath)
	require.NoFileExists(t, newPath)

	// A failed persisted load releases both the historical and write bindings.
	native.EXPECT().Load(ctx).Return(context.Canceled).Once()
	require.ErrorIs(t, newRuntime().Prepare(ctx, view), context.Canceled)
	require.NoFileExists(t, oldPath)
	require.NoFileExists(t, newPath)
}
