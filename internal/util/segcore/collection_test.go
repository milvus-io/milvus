package segcore_test

import (
	"path/filepath"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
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

func TestLoadFieldsWithUnusedMalformedGeometryDefault(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	dir := t.TempDir()
	require.NoError(t, initcore.InitLocalArrowFileSystem(dir))
	require.NoError(t, initcore.InitLocalChunkManager(dir))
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
	pointer, err := packed.CommitManifestUpdates(base, packed.ManifestEarliest, config,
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
		Collection: coll, SegmentID: 3, SegmentType: segcore.SegmentTypeSealed, LoadInfo: info,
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

	badPlanBytes, err := proto.Marshal(&planpb.PlanNode{
		Node:           &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{Limit: int64(len(expectedPKs))}},
		OutputFieldIds: []int64{100, 1000},
	})
	require.NoError(t, err)
	badPlan, err := segcore.NewRetrievePlan(coll, badPlanBytes, typeutil.MaxTimestamp, 2, 0, 0, 0)
	require.NoError(t, err)
	defer badPlan.Delete()
	_, err = partialSeg.Retrieve(ctx, badPlan)
	require.Error(t, err)
	require.True(t, merr.IsSegcoreDataFormatBroken(err), "expected DataFormatBroken on lazy read, got %v", err)

	fullColl, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{
		CollectionID: 1, Schema: schema, LoadFieldList: []int64{100, 1000},
	})
	require.NoError(t, err)
	defer fullColl.Release()
	fullInfo := proto.CloneOf(info)
	fullInfo.SegmentID = 4
	fullSeg, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{
		Collection: fullColl, SegmentID: 4, SegmentType: segcore.SegmentTypeSealed, LoadInfo: fullInfo,
	})
	require.NoError(t, err)
	defer fullSeg.Release()
	err = fullSeg.Load(ctx)
	require.Error(t, err)
	require.True(t, merr.IsSegcoreDataFormatBroken(err), "expected DataFormatBroken on eager load, got %v", err)
}
