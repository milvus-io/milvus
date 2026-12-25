package syncmgr

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestBM25FragmentUsesNumericLogPath(t *testing.T) {
	paramtable.Init()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	cache := metacache.NewMockMetaCache(t)
	cache.EXPECT().Collection().Return(int64(1))
	cache.EXPECT().UpdateSegments(mock.Anything, mock.Anything).Return()
	writer, err := NewBulkPackWriter(cache, &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}, cm, allocator.NewLocalAllocator(10, 100))
	require.NoError(t, err)
	stats := storage.NewBM25Stats()
	stats.Append(map[uint32]float32{10: 2})
	pack := new(SyncPack).WithCollectionID(1).WithPartitionID(2).WithSegmentID(3).
		WithBM25Stats(map[int64]*storage.BM25Stats{102: stats})
	// StorageV1 and V2 share this writer for BM25 fragments.
	logs, err := writer.writeBM25Stasts(context.Background(), pack)
	require.NoError(t, err)
	require.Equal(t, metautil.BuildBm25LogPath(cm.RootPath(), 1, 2, 3, 102, 10), logs[102].Binlogs[0].LogPath)
	data, err := cm.Read(context.Background(), logs[102].Binlogs[0].LogPath)
	require.NoError(t, err)
	decoded, err := storage.DecodeBM25StatsMap(data)
	require.NoError(t, err)
	require.Equal(t, stats.SerializeGlobalMap(), decoded.SerializeGlobalMap())
}
