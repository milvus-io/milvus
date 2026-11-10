package gc

import (
	"context"
	"path"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func TestGCAssertionProtectsAllStatsStorageLayouts(t *testing.T) {
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	m, dm, err := newMemoryMetaWithSnapshot(t)
	require.NoError(t, err)
	m.Segments.SetSegment(3, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 3, CollectionID: 1, PartitionID: 2, State: commonpb.SegmentState_Flushed,
		TextStatsLogs: map[int64]*datapb.TextIndexStats{4: {FieldID: 4, BuildID: 10, Version: 3}},
		JsonKeyStats:  map[int64]*datapb.JsonKeyStats{5: {FieldID: 5, BuildID: 20, Version: 3, JsonKeyStatsDataFormat: 2}},
	}))
	old := []string{"text_log/10/1/1/2/3/4/file", "json_stats/2/20/1/1/2/3/5/file", "json_stats/1/20/1/1/2/3/5/file", "json_key_index_log/20/1/1/2/3/5/file"}
	current := []string{"text_log/10/3/1/2/3/4/file", "json_stats/2/20/3/1/2/3/5/file", "json_key_index_log/20/3/1/2/3/5/file"}
	for _, file := range append(append([]string{}, old...), current...) {
		require.NoError(t, cm.Write(ctx, path.Join(cm.RootPath(), file), []byte("data")))
	}
	m.MetaStore.SetCollectionSource(gcLiveCollectionMeta().MetaStore.CollectionSource())
	protected := true
	patchGCResourceKeys(t, func(context.Context, ...message.ResourceKey) (broadcaster.Guard, error) {
		if protected {
			return nil, context.DeadlineExceeded
		}
		return testResourceGuard(func() {}), nil
	})
	collector := NewGarbageCollector(m, nil, GcOption{Cli: cm, SnapshotMeta: dm.SnapshotMeta})
	defer collector.Close()
	sweep := func() {
		collector.RecycleUnusedTextIndexFiles(ctx, nil)
		collector.RecycleUnusedJSONStatsFiles(ctx, nil)
		collector.RecycleUnusedJSONIndexFiles(ctx, nil)
	}
	sweep()
	for _, file := range old {
		exists, err := cm.Exist(ctx, path.Join(cm.RootPath(), file))
		require.NoError(t, err)
		require.True(t, exists, file)
	}
	protected = false
	sweep()
	for _, file := range old {
		exists, err := cm.Exist(ctx, path.Join(cm.RootPath(), file))
		require.NoError(t, err)
		require.False(t, exists, file)
	}
	for _, file := range current {
		exists, err := cm.Exist(ctx, path.Join(cm.RootPath(), file))
		require.NoError(t, err)
		require.True(t, exists, file)
	}
}
