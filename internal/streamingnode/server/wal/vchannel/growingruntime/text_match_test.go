package growingruntime

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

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
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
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
	fetches := 0
	fileresource.SetResourceFetcher(cm, func(_ context.Context, ids []int64, names []string) ([]*internalpb.FileResourceInfo, error) {
		fetches++
		require.Equal(t, schema.GetFileResourceIds(), ids)
		require.Empty(t, names)
		return []*internalpb.FileResourceInfo{{Id: 88003, Name: "terms", Path: file}}, nil
	})
	defer fileresource.SetResourceFetcher(nil, nil)
	inactive := proto.CloneOf(schema)
	inactive.Fields[0].TypeParams[1].Value = "false"
	unused, err := fileresource.AcquireTextMatch(t.Context(), inactive)
	require.NoError(t, err)
	unused.Close()
	require.Zero(t, fetches, "a BM25-only field must not trigger index resource downloads")

	// Exercise the actual download and lifetime, capturing the binding at the
	// native boundary without installing a process-wide resource map.
	create := mockey.Mock(segcore.CreateCCollection).To(func(req *segcore.CreateCCollectionRequest) (*segcore.CCollection, error) {
		require.Same(t, schema, req.Schema)
		require.JSONEq(t, `{"storage_name":"analyzer-demand","resource_map":{"terms":88003}}`, req.AnalyzerExtraInfo)
		return &segcore.CCollection{}, nil
	}).Build()
	defer create.UnPatch()
	defer mockey.Mock((*segcore.CCollection).Release).Return().Build().UnPatch()
	native := mock_segcore.NewMockCSegment(t)
	native.EXPECT().Load(t.Context()).Return(nil).Once()
	native.EXPECT().Release().Return().Times(3)
	defer mockey.Mock(segcore.CreateCSegmentWithContext).Return(native, nil).Build().UnPatch()

	visible := walview.VisibleSegment{SegmentID: 1, Schema: schema, Data: walview.SegmentSnapshotData{
		PersistedStorage: &streamingpb.L1SegmentPersistedStorage{},
	}}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = newGrowingSegmentFromVisible(canceled, &segcore.CCollection{}, visible)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, fetches)

	recovered, err := newGrowingSegmentFromVisible(t.Context(), &segcore.CCollection{}, visible)
	require.NoError(t, err)
	defer recovered.release()
	cached := recovered.textResources.Resolved()[0].LocalPath
	require.FileExists(t, cached)

	live := newGrowingSegment(&segcore.CCollection{}, 2, 1)
	live.encodingSchema = schema
	defer live.release()
	require.NoError(t, live.ensureCSegment(t.Context(), 10, nil))
	require.Equal(t, 1, fetches)
	require.Equal(t, 2, create.Times())
	recovered.release()
	require.FileExists(t, cached)
	_, pinned := live.pinIfVisible(qviews.DataVersion{})
	require.True(t, pinned)
	live.release()
	require.FileExists(t, cached)
	live.unpin()
	require.NoFileExists(t, cached)

	native.EXPECT().Load(t.Context()).Return(context.Canceled).Once()
	_, err = newGrowingSegmentFromVisible(t.Context(), &segcore.CCollection{}, visible)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 2, fetches)
	require.NoFileExists(t, cached, "a failed native load must release its resources")
}
