package qvresource

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestQVFinalizeCompactsPhysicalSegmentMetadata(t *testing.T) {
	paramtable.Init()
	require.NoError(t, initcore.InitLocalChunkManager(t.TempDir()))
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))
	schema := &schemapb.CollectionSchema{Name: "finalize", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
	}}
	collection, err := segments.NewCollection(1, schema, nil, &querypb.LoadMetaInfo{})
	require.NoError(t, err)
	t.Cleanup(func() { segments.DeleteCollection(collection) })
	info := &querypb.SegmentLoadInfo{
		CollectionID: 1, SegmentID: 10, PartitionID: 100, Level: datapb.SegmentLevel_L1, InsertChannel: "by-dev-rootcoord-dml_0_1v0",
		BinlogPaths: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogPath: "binlog", MemorySize: 800, LogSize: 800}}}},
		Statslogs:   []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogPath: "stats"}}}},
	}
	ctx := context.Background()
	segment, err := segments.NewSegment(ctx, collection, segments.NewSegmentManager(), segments.SegmentTypeSealed, 0, info)
	require.NoError(t, err)
	t.Cleanup(func() { segment.Release(ctx) })
	before := segment.ResourceUsageEstimate()
	require.NotEmpty(t, segment.LoadInfo().GetBinlogPaths())
	require.NoError(t, segment.FinalizeLoad(ctx))
	base := newQueryViewTransformSegment(segment, info.GetInsertChannel(), 0)
	require.Same(t, segment, base.QuerySegment())
	require.Nil(t, base.Collection())
	require.Nil(t, segment.GetCollection())
	require.Empty(t, segment.LoadInfo().GetBinlogPaths())
	require.Empty(t, segment.LoadInfo().GetStatslogs())
	require.EqualValues(t, 10, segment.ID())
	require.Equal(t, before, segment.ResourceUsageEstimate())
	require.NotEmpty(t, info.GetBinlogPaths(), "finalization must not compact the original loading metadata in place")
}
