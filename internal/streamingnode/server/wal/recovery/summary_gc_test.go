package recovery

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/l0materializer"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestSummaryGCWorkersProgressWithoutPersistenceOrTraffic(t *testing.T) {
	ctx := context.Background()
	rs := newTestRecoveryStorage(t, &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(1), TimeTick: 10})
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	store := walsummary.NewStore(cm, "gc-worker-pchannel", 1)
	manager := walsummary.NewManager(walsummary.ManagerConfig{
		PChannel: store.PChannel(), Term: store.Term(), Store: store,
		Runtime:       moduleapi.Runtime{Scheduler: immediateTaskScheduler{}},
		FlushMaxBytes: 1, GCInterval: 10 * time.Millisecond, OrphanGCInterval: 20 * time.Millisecond,
	})
	require.NoError(t, manager.Restore(ctx))
	manager.AdvanceGCTimeTick("test-vchannel", 100)
	manager.SetDataViewRetention("test-vchannel", 100)
	manager.ObserveMessage(ctx, newRecoveryTestDeleteMessage(t, "test-vchannel", 50))
	require.Len(t, manager.Manifest().Chunks, 1)
	orphan := walsummary.NewStore(cm, store.PChannel(), 0).ChunkKey(0)
	require.NoError(t, cm.Write(ctx, orphan, []byte("unreferenced")))
	rs.summaryManager = manager
	rs.startSummaryWorkers()
	t.Cleanup(func() { rs.backgroundTaskNotifier.Cancel(); rs.summaryWG.Wait(); rs.closeRecoveryResources() })
	require.Eventually(t, func() bool {
		exists, err := cm.Exist(ctx, orphan)
		return err == nil && !exists && len(manager.Manifest().Chunks) == 0
	}, 3*time.Second, time.Millisecond, "both GC policies must progress without a checkpoint or new writes")
	rs.backgroundTaskNotifier.Cancel()
	stopped := make(chan struct{})
	go func() { rs.summaryWG.Wait(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("Summary workers did not stop")
	}
}

func TestSummaryWorkerConsumesPreCheckpointBacklogAfterRecoveryBarrier(t *testing.T) {
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	resource.InitForTest(t, resource.OptChunkManager(cm))
	defer resource.Resource().TimeTickInspector().Close()
	rs := newTestRecoveryStorage(t, &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(10), TimeTick: 100})
	rs.channel.Term = 2
	first := walsummary.NewManager(walsummary.ManagerConfig{PChannel: rs.channel.Name, Term: 1, Store: walsummary.NewStore(cm, rs.channel.Name, 1), Runtime: moduleapi.Runtime{Scheduler: immediateTaskScheduler{}}})
	first.InitLastAcked(20)
	first.ObserveMessage(ctx, newRecoveryTestDeleteMessage(t, "v1", 50))
	first.RequestFlushThrough(50)
	require.Len(t, first.Manifest().Chunks, 1)
	restored, err := rs.newSummaryManager(moduleapi.Runtime{Scheduler: rs.taskScheduler, Notifier: rs})
	require.NoError(t, err)
	require.NoError(t, restored.Restore(ctx))
	require.NoError(t, rs.initRecoveryModules(ctx, map[string]*streamingpb.VChannelMeta{"v1": legacySchemaMigrationVChannel()}, nil, restored))
	written := make(chan uint64, 1)
	defer mockey.Mock((*l0materializer.SyncMaterializer).Materialize).To(func(_ context.Context, req l0materializer.MaterializeRequest) error {
		written <- req.Entries[0].GetTimeTick()
		return nil
	}).Build().UnPatch()
	defer func() { rs.backgroundTaskNotifier.Cancel(); rs.summaryWG.Wait(); rs.closeRecoveryResources() }()
	require.NoError(t, rs.observeMessage(ctx, newAckTestRecoveryBarrier(t, 150, 11)))
	require.Empty(t, written)
	rs.startSummaryWorkers()
	select {
	case tick := <-written:
		require.EqualValues(t, 50, tick)
	case <-time.After(5 * time.Second):
		t.Fatal("idle Summary backlog did not reach the recovered VChannel")
	}
}
