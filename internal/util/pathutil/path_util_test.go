package pathutil

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestNodeCachePaths(t *testing.T) {
	paramtable.Init()
	root := filepath.Join(paramtable.Get().LocalStorageCfg.Path.GetValue(), CachePathPrefix)
	require.Equal(t, root, GetPath(RootCachePath, 0))
	for typ, subdir := range map[PathType]string{GrowingMMapPath: "growing_mmap", LocalChunkPath: "local_chunk", BM25Path: "bm25", FileResourcePath: "file_resource", ExprCachePath: "expr_cache", WALReadAheadPath: "wal_readahead"} {
		require.Equal(t, filepath.Join(root, "42", subdir), GetPath(typ, 42))
	}
	require.NotEqual(t, GetPath(WALReadAheadPath, 42), GetPath(WALReadAheadPath, 43))
}
