package queryresource

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/growingruntime"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/analyzer"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/pathutil"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func setupTextMatchFiles(t *testing.T) (storage.ChunkManager, string, string) {
	t.Helper()
	paramtable.Init()
	require.NoError(t, analyzer.InitOptions())
	// InitOptions runs once per process. Refresh the native cache root on
	// both sides of the temporary override, including repeated test runs.
	refresh := func() {
		paramtable.GetBaseTable().Manager().Dispatcher.Dispatch(&config.Event{Key: paramtable.Get().FunctionCfg.AnalyzerOnError.Key})
	}
	t.Cleanup(refresh)
	root := t.TempDir()
	local := &paramtable.Get().LocalStorageCfg.Path
	oldRoot := local.SwapTempValue(root)
	t.Cleanup(func() { local.SwapTempValue(oldRoot) })
	refresh()
	ttl := &paramtable.Get().CommonCfg.FileResourceCacheTTL
	oldTTL := ttl.SwapTempValue("0s")
	t.Cleanup(func() { ttl.SwapTempValue(oldTTL) })
	cm := storage.NewLocalChunkManager()
	source := filepath.Join(root, "stop.txt")
	require.NoError(t, cm.Write(t.Context(), source, []byte("quartz\n")))
	cached := filepath.Join(pathutil.GetPath(pathutil.FileResourcePath, paramtable.GetNodeID()), "analyzer-demand", "88003", "stop.txt")
	return cm, source, cached
}

func remoteTextField(filename string) *schemapb.FieldSchema {
	return &schemapb.FieldSchema{
		FieldID: 200, Name: "body", DataType: schemapb.DataType_VarChar, Nullable: true,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "256"},
			{Key: common.EnableAnalyzerKey, Value: "true"},
			{Key: common.EnableMatchKey, Value: "true"},
			{Key: common.AnalyzerParamKey, Value: fmt.Sprintf(`{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"remote","resource_name":"terms","file_name":%q}}]}`, filename)},
		},
	}
}

func TestGrowingTextMatchRemoteStopWords(t *testing.T) {
	cm, source, cached := setupTextMatchFiles(t)
	initcore.InitExecExpressionFunctionFactory()
	require.NoError(t, initcore.InitLocalChunkManager(t.TempDir()))
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))

	for _, kind := range []string{"varchar", "struct"} {
		schema := &schemapb.CollectionSchema{
			Name: "reviews_test", Version: 1, FileResourceIds: []int64{88003},
			Fields: []*schemapb.FieldSchema{
				{FieldID: 0, Name: "RowID", DataType: schemapb.DataType_Int64},
				{FieldID: 1, Name: "Timestamp", DataType: schemapb.DataType_Int64},
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
		}
		body := remoteTextField("stop.txt")
		body.Nullable = false
		text := &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"quartz otter"}}}}
		expr := "TEXT_MATCH(body, %q)"
		if kind == "struct" {
			body.Name = "reviews[body]"
			body.DataType, body.ElementType = schemapb.DataType_Array, schemapb.DataType_VarChar
			body.TypeParams = append(body.TypeParams, &commonpb.KeyValuePair{Key: common.ArrayTextMatchKey, Value: "true"},
				&commonpb.KeyValuePair{Key: common.MaxCapacityKey, Value: "8"})
			schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{FieldID: 150, Name: "reviews", Fields: []*schemapb.FieldSchema{body}}}
			text = &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
				ElementType: schemapb.DataType_VarChar, Data: []*schemapb.ScalarField{text},
			}}}
			expr = "MATCH_ANY(reviews, TEXT_MATCH($[body], %q))"
		} else {
			schema.Fields = append(schema.Fields, body)
		}
		insert := message.NewInsertMessageBuilderV1().WithVChannel("p_1v0").
			WithHeader(&message.InsertMessageHeader{CollectionId: 1, Partitions: []*messagespb.PartitionSegmentAssignment{{
				PartitionId: 20, Rows: 1, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 42},
			}}}).
			WithBody(&msgpb.InsertRequest{
				CollectionID: 1, PartitionID: 20, SegmentID: 42, Version: msgpb.InsertDataVersion_ColumnBased,
				NumRows: 1, RowIDs: []int64{1}, Timestamps: []uint64{10},
				FieldsData: []*schemapb.FieldData{
					{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{7}}},
					}}},
					{FieldId: body.FieldID, Type: body.DataType, Field: &schemapb.FieldData_Scalars{Scalars: text}},
				},
			}).MustBuildMutable().WithTimeTick(10).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(10))

		for _, mode := range []string{"warm_insert", "cold_replay"} {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				ctx := t.Context()
				require.NoFileExists(t, cached)
				fileresource.SetResourceFetcher(cm, func(_ context.Context, ids []int64, names []string) ([]*internalpb.FileResourceInfo, error) {
					require.Equal(t, schema.FileResourceIds, ids)
					require.Empty(t, names)
					return []*internalpb.FileResourceInfo{{Id: 88003, Name: "terms", Path: source}}, nil
				})
				defer fileresource.SetResourceFetcher(nil, nil)
				defer require.NoFileExists(t, cached)

				view := walview.VChannelWALView{CollectionID: 1, VChannel: "p_1v0", Schema: schema}
				if mode == "cold_replay" {
					view.SegmentSnapshot.Segments = []walview.VisibleSegment{{
						SegmentID: 42, PartitionID: 20, Schema: schema,
						Data: walview.SegmentSnapshotData{InsertMessages: []message.ImmutableMessage{insert}},
					}}
				} else {
					warm, err := fileresource.AcquireTextMatch(ctx, schema)
					require.NoError(t, err)
					defer warm.Close()
					require.FileExists(t, cached)
				}
				growing, err := growingruntime.SnapshotBuilder{}.NewRuntime()
				require.NoError(t, err)
				defer growing.Close()
				require.NoError(t, growing.Prepare(ctx, view))
				if mode == "warm_insert" {
					require.NoError(t, growing.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: insert}))
				}
				seg, ok := growing.Segment(42)
				require.True(t, ok)
				require.EqualValues(t, 1, seg.RowNum())
				pool := &readSchemaPool{resources: make(map[collectionSchemaKey]*readSchema)}
				read, err := pool.acquire(ctx, view, 1)
				require.NoError(t, err)
				defer pool.release(read)
				helper, err := typeutil.CreateSchemaHelper(schema)
				require.NoError(t, err)
				find := func(word string) []int64 {
					t.Helper()
					plan, err := planparserv2.CreateRetrievePlan(helper, fmt.Sprintf(expr, word), nil)
					require.NoError(t, err)
					plan.OutputFieldIds = []int64{100}
					blob, err := proto.Marshal(plan)
					require.NoError(t, err)
					rp, err := segcore.NewRetrievePlan(read.collection, blob, 10, 0, commonpb.ConsistencyLevel_Strong, 0, 0)
					require.NoError(t, err)
					defer rp.Delete()
					result, err := seg.Retrieve(ctx, rp)
					require.NoError(t, err)
					defer result.Release()
					data, err := result.GetResult()
					require.NoError(t, err)
					return data.GetIds().GetIntId().GetData()
				}
				require.Equal(t, []int64{7}, find("otter"))
				require.Empty(t, find("quartz"))
			})
		}
	}
}
