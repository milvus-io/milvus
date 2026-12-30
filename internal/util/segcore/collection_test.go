package segcore_test

import (
	"path/filepath"
	"sync"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestCollection(t *testing.T) {
	paramtable.Init()
	schema := mock_segcore.GenTestCollectionSchema("test", schemapb.DataType_Int64, false)
	indexMeta := mock_segcore.GenTestIndexMeta(1, schema)
	ccollection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{
		CollectionID: 1,
		Schema:       schema,
		IndexMeta:    indexMeta,
	})
	assert.NoError(t, err)
	assert.NotNil(t, ccollection)
	assert.NotNil(t, ccollection.Schema())
	assert.NotNil(t, ccollection.IndexMeta())
	assert.Equal(t, int64(1), ccollection.ID())
	defer ccollection.Release()
}

func TestCollectionMarshalsVersionedSchemaOnce(t *testing.T) {
	paramtable.Init()
	schema := mock_segcore.GenTestCollectionSchema("schema-marshal", schemapb.DataType_Int64, false)
	schema.Version = 2
	marshal := mockey.Mock(schemautil.MarshalCollectionSchemaWithAnalyzers).Build()
	defer marshal.UnPatch()

	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{Schema: schema})
	require.NoError(t, err)
	defer collection.Release()
	require.Equal(t, 1, marshal.Times())
}

// The WAL ordering token can differ from the logical SchemaVersion. The Go
// snapshot must follow successful native updates and reject stale completions.
func TestCollectionSchemaFollowsNativeUpdateOrder(t *testing.T) {
	paramtable.Init()
	original := mock_segcore.GenTestCollectionSchema("schema-order", schemapb.DataType_Int64, false)
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{Schema: original})
	require.NoError(t, err)
	defer collection.Release()
	updated := proto.Clone(original).(*schemapb.CollectionSchema)
	updated.Version = 3
	updated.Fields = append(updated.Fields, &schemapb.FieldSchema{FieldID: 200, Name: "added", DataType: schemapb.DataType_Int64, Nullable: true})
	require.NoError(t, collection.UpdateSchema(updated, 100))
	require.Same(t, updated, collection.Schema())
	require.NoError(t, collection.UpdateSchema(original, 99))
	require.NoError(t, collection.UpdateSchema(original, 100))
	require.Same(t, updated, collection.Schema())
	require.Error(t, collection.UpdateSchema(nil, 101))
	require.Same(t, updated, collection.Schema())

	invalid := proto.Clone(updated).(*schemapb.CollectionSchema)
	invalid.Name = string([]byte{0xff}) // protobuf rejects invalid UTF-8 before native mutation
	require.Error(t, collection.UpdateSchema(invalid, 101))
	require.Same(t, updated, collection.Schema())

	next := proto.Clone(updated).(*schemapb.CollectionSchema)
	next.Version = 4
	nativeErr := merr.WrapErrServiceNotReadyMsg("native schema update failed")
	patch := mockey.Mock(segcore.ConsumeCStatusIntoError).Return(nativeErr).Build()
	defer patch.UnPatch()
	require.ErrorIs(t, collection.UpdateSchema(next, 101), nativeErr)
	require.Same(t, updated, collection.Schema(), "a failed native update must not publish a Go snapshot")
	patch.UnPatch()
	require.NoError(t, collection.UpdateSchema(next, 101))
	require.Same(t, next, collection.Schema())

	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for range 100 {
				assert.NotNil(t, collection.Schema())
			}
		})
	}
	for tick := uint64(102); tick < 110; tick++ {
		require.NoError(t, collection.UpdateSchema(next, tick))
	}
	readers.Wait()
}

func TestLoadFieldsWithUnusedMalformedGeometryDefault(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	dir := t.TempDir()
	require.NoError(t, initcore.InitLocalArrowFileSystem(dir))
	initcore.InitLocalChunkManager(dir)
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))

	params := paramtable.Get()
	oldType := params.CommonCfg.StorageType.SwapTempValue("local")
	defer params.CommonCfg.StorageType.SwapTempValue(oldType)
	oldPath := params.LocalStorageCfg.Path.SwapTempValue(dir)
	defer params.LocalStorageCfg.Path.SwapTempValue(oldPath)

	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	base := filepath.Join(dir, "insert_log/1/2/3")
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "0", Type: arrow.PrimitiveTypes.Int64},
		{Name: "1", Type: arrow.PrimitiveTypes.Int64},
		{Name: "100", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	writer, err := packed.NewFFIPackedWriter(base, arrowSchema,
		[]storagecommon.ColumnGroup{{Columns: []int{0, 1, 2}, GroupID: storagecommon.DefaultShortColumnGroupID}}, config, nil)
	require.NoError(t, err)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer builder.Release()
	expectedPKs := []int64{101, 102, 103}
	builder.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	builder.Field(1).(*array.Int64Builder).AppendValues([]int64{10, 20, 30}, nil)
	builder.Field(2).(*array.Int64Builder).AppendValues(expectedPKs, nil)
	record := builder.NewRecord()
	defer record.Release()
	require.NoError(t, writer.WriteRecordBatch(record))
	out, err := writer.Close()
	require.NoError(t, err)
	defer out.Destroy()
	pointer, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), config,
		&packed.ManifestUpdates{NewFiles: out})
	require.NoError(t, err)

	schema := &schemapb.CollectionSchema{
		Name: "partial_load",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 0, Name: "RowID", DataType: schemapb.DataType_Int64},
			{FieldID: 1, Name: "Timestamp", DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 1000, Name: "historical_geo", DataType: schemapb.DataType_Geometry, Nullable: true,
				DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: "invalid WKT"}},
			},
		},
	}
	loaded := []int64{100}
	coll, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{
		CollectionID: 1, Schema: schema, LoadFieldList: loaded,
	})
	require.NoError(t, err)
	defer coll.Release()

	ctx := t.Context()
	info := &querypb.SegmentLoadInfo{
		CollectionID: 1, PartitionID: 2, SegmentID: 3, NumOfRows: int64(len(expectedPKs)),
		ManifestPath: pointer, StorageVersion: storage.StorageV3,
	}
	partialSeg, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{
		Collection: coll, SegmentID: 3, SegmentType: segcore.SegmentTypeSealed,
		LoadInfo: info, ExplicitLoadScope: true, LoadFields: loaded,
	})
	require.NoError(t, err)
	defer partialSeg.Release()
	require.NoError(t, partialSeg.Load(ctx))

	planBytes, err := proto.Marshal(&planpb.PlanNode{
		Node:           &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{Limit: int64(len(expectedPKs))}},
		OutputFieldIds: []int64{100},
	})
	require.NoError(t, err)
	plan, err := segcore.NewRetrievePlan(coll, planBytes, typeutil.MaxTimestamp, 1, 0, 0, 0)
	require.NoError(t, err)
	defer plan.Delete()
	retrieveResp, err := partialSeg.Retrieve(ctx, plan)
	require.NoError(t, err)
	defer retrieveResp.Release()
	result, err := retrieveResp.GetResult()
	require.NoError(t, err)
	require.Len(t, result.GetFieldsData(), 1)
	require.Equal(t, expectedPKs, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())

	fullInfo := proto.CloneOf(info)
	fullInfo.SegmentID = 4
	fullSeg, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{
		Collection: coll, SegmentID: 4, SegmentType: segcore.SegmentTypeSealed,
		LoadInfo: fullInfo, ExplicitLoadScope: true, LoadFields: []int64{100, 1000},
	})
	require.NoError(t, err)
	defer fullSeg.Release()
	err = fullSeg.Load(ctx)
	require.Error(t, err)
	require.True(t, merr.IsSegcoreDataFormatBroken(err), "expected DataFormatBroken, got %v", err)
}
