package segments

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

func TestSealedRuntimeMetadataOutlivesPreparingCollection(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	collection := &Collection{dbName: "db", resourceGroup: "rg"}
	collection.setSchema(schema, 1, 0, 1)
	local := &LocalSegment{baseSegment: newTestBaseSegment(10, 1)}
	local.collection = collection
	require.Equal(t, schemapb.DataType_Int64, local.DeltaStorage().PrimaryKeyType)
	require.Error(t, local.FinalizeLoad(t.Context()))
	require.Same(t, collection, local.GetCollection(), "failed finalization must keep its owner for cleanup")
	usage := ResourceUsage{}
	local.resourceUsageCache.Store(&usage)
	require.NoError(t, local.FinalizeLoad(t.Context()))
	require.Nil(t, local.GetCollection())
	require.Equal(t, "db", local.DatabaseName())
	require.Equal(t, "rg", local.ResourceGroup())
	require.Equal(t, usage, local.ResourceUsageEstimate())
	// No collection manager or native collection is needed to consume later
	// historical deletes. Changing the old protobuf cannot affect PK decoding.
	schema.Fields[0].DataType = schemapb.DataType_VarChar
	require.Equal(t, schemapb.DataType_Int64, local.DeltaStorage().PrimaryKeyType)
}

func TestFinalizeL0RetainsDeltaUsage(t *testing.T) {
	collection := &Collection{}
	collection.setSchema(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}, 1, 0, 1)
	info := &querypb.SegmentLoadInfo{
		SegmentID:     10,
		InsertChannel: "by-dev-rootcoord-dml_0_1v0",
		Level:         datapb.SegmentLevel_L0,
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{
			{EntriesNum: 1, LogSize: 512, MemorySize: 1024},
		}}},
	}
	base, err := newBaseSegment(collection, SegmentTypeSealed, 0, info)
	require.NoError(t, err)
	segment := &LocalSegment{baseSegment: base}

	require.NoError(t, segment.FinalizeLoad(t.Context()))
	require.Nil(t, segment.GetCollection())
	require.Same(t, info, segment.LoadInfo())
	require.Equal(t, uint64(1024), segment.ResourceUsageEstimate().MemorySize)
}
