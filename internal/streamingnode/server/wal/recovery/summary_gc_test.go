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
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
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
	paramtable.Init()
	cfg := &paramtable.Get().StreamingCfg
	for _, tc := range []struct {
		name  string
		item  *paramtable.ParamItem
		value string
	}{
		{"retention", nil, ""},
		{"row capacity", &cfg.FlushL0MaxRowNum, "1"},
		{"byte capacity", &cfg.FlushL0MaxSize, "1"},
		{"idle duration", &cfg.FlushL0MaxIdleTime, "1m"},
		{"idle minimum", &cfg.FlushL0MinRowNumFromIdle, "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			age := 25 * time.Hour
			if tc.item != nil {
				age = 15 * time.Minute
			}
			if tc.item == &cfg.FlushL0MaxIdleTime {
				age = 5 * time.Minute
				old := cfg.FlushL0MinRowNumFromIdle.SwapTempValue("0")
				defer cfg.FlushL0MinRowNumFromIdle.SwapTempValue(old)
			}
			testQuietRecovery(t, tsoutil.ComposeTSByTime(time.Now().Add(-age)), tc.item, tc.value)
		})
	}
}

func testQuietRecovery(t *testing.T, tick uint64, item *paramtable.ParamItem, value string) {
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	resource.InitForTest(t, resource.OptChunkManager(cm))
	defer resource.Resource().TimeTickInspector().Close()
	rs := newTestRecoveryStorage(t, &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(10), TimeTick: tick + 50})
	rs.channel.Term = 2
	first := walsummary.NewManager(walsummary.ManagerConfig{PChannel: rs.channel.Name, Term: 1, Store: walsummary.NewStore(cm, rs.channel.Name, 1), Runtime: moduleapi.Runtime{Scheduler: immediateTaskScheduler{}}})
	first.InitLastAcked(tick - 30)
	first.ObserveMessage(ctx, newRecoveryTestDeleteMessage(t, "v1", tick))
	first.RequestFlushThrough(tick)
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
	require.NoError(t, rs.observeMessage(ctx, newAckTestRecoveryBarrier(t, tick+100, 11)))
	require.Empty(t, written)
	if item != nil {
		params := paramtable.Get()
		require.NoError(t, params.Save(item.Key, value))
		defer params.Reset(item.Key)
	}
	rs.startSummaryWorkers()
	select {
	case got := <-written:
		require.Equal(t, tick, got)
	case <-time.After(5 * time.Second):
		t.Fatal("idle Summary backlog did not reach the recovered VChannel")
	}
}

func TestLiveL0NonpositiveLimits(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().StreamingCfg
	for item, value := range map[*paramtable.ParamItem]string{
		&cfg.FlushL0MaxRowNum: "-1", &cfg.FlushL0MaxSize: "-2m", &cfg.FlushL0MaxIdleTime: "0s", &cfg.FlushL0MinRowNumFromIdle: "-1",
	} {
		original := item.SwapTempValue(value)
		defer item.SwapTempValue(original)
	}
	require.Equal(t, l0materializer.Policy{}, liveL0Policy())
}
