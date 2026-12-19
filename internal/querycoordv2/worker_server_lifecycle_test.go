package querycoordv2

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	qnclient "github.com/milvus-io/milvus/internal/distributed/querynode/client"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestWorkerServerClientCollectionAndShutdown(t *testing.T) {
	interval := &paramtable.Get().QueryCoordCfg.CheckNodeSessionInterval
	prev := interval.SwapTempValue("0.02")
	defer interval.SwapTempValue(prev)
	var watchStopped, detached atomic.Int32
	batches := make(chan sessionutil.SessionBatch, 1)
	batches <- sessionutil.SessionBatch{Revision: 1, Snapshot: map[string]*sessionutil.Session{"first": createTestSession(10, "worker", false)}}
	watches := 0
	defer mockey.Mock(sessionutil.WatchServiceBatches).To(func(context.Context, *clientv3.Client, string, string) (<-chan sessionutil.SessionBatch, func(), error) {
		watches++
		if watches > 1 {
			return nil, nil, merr.ErrServiceUnavailable
		}
		return batches, func() { watchStopped.Add(1) }, nil
	}).Build().UnPatch()
	defer mockey.Mock(sessionutil.SaveServerInfo).Return().Build().UnPatch()
	defer mockey.Mock((*fakeRuntimeQueryNodeClient).RegisterQueryNodeListener).To(
		func(_ *fakeRuntimeQueryNodeClient, _ context.Context, listener func(int64, *qnmanager.NodeInfo)) (func(), error) {
			for _, id := range []int64{10, 20} {
				listener(id, &qnmanager.NodeInfo{ServerID: id, Address: "worker"})
			}
			return func() {
				assert.EqualValues(t, 1, watchStopped.Load(), "a QC producer could still deliver a batch")
				detached.Add(1)
			}, nil
		}).Build().UnPatch()

	s := newWorkerTestCatalog(t, nil)
	s.ctx, s.cancel = context.WithCancel(t.Context())
	s.session = &sessionutil.Session{}
	var created, closed atomic.Int32
	s.cluster = session.NewCluster(s.nodeMgr, func(context.Context, string, int64) (types.QueryNodeClient, error) {
		created.Add(1)
		return &qnclient.Client{}, nil
	})
	defer mockey.Mock((*qnclient.Client).Close).To(func(*qnclient.Client) error { closed.Add(1); return nil }).Build().UnPatch()
	defer mockey.Mock((*qnclient.Client).SyncFileResource).Return(merr.Success(), nil).Build().UnPatch()
	b := &fakeRuntimeBalancer{}
	r, err := newQViewsRuntime(s.ctx, qviewsRuntimeDependencies{
		loadConfigDependencies: loadmgrtest.Dependencies(t), queryViewCatalog: &readinessCatalog{},
		queryNodeClient: &fakeRuntimeQueryNodeClient{}, viewSyncClient: &fakeRuntimeViewSyncClient{},
		dataViewProvider: &fakeRuntimeDataViewProvider{}, resourceGroupManager: s.meta.ResourceManager,
		balancerFactory: func(*cache.Cache) qviewsBalancer { return b },
	})
	require.NoError(t, err)
	s.qviewsRuntime = r
	defer s.Stop()
	require.NoError(t, s.Start())
	require.NoError(t, s.Start())
	require.Equal(t, 1, watches)
	require.True(t, b.started)
	syncFiles := func(id int64) error {
		_, err := s.cluster.SyncFileResource(t.Context(), id, &internalpb.SyncFileResourceRequest{})
		return err
	}
	require.NoError(t, syncFiles(10))
	batches <- sessionutil.SessionBatch{Revision: 2, Events: []sessionutil.SessionEvent{
		{EventType: sessionutil.SessionAddEvent, Session: createTestSession(20, "worker", false)},
	}}
	// No further management RPC or explicit cluster.Start. Only the server's
	// collector can retire this idle client while its old lease is still live.
	require.Eventually(t, func() bool { return closed.Load() == 1 && s.nodeMgr.Get(20) != nil }, 3*time.Second, time.Millisecond)
	require.True(t, r.nodePublisher.Lookup(10).Session.Superseded)
	require.NoError(t, syncFiles(20))

	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer r.nodePublisher.RegisterNodeListener(func(id int64, node *api.NodeInfo) {
		if id == 20 && node != nil && node.Stopping {
			once.Do(func() { close(entered); <-release })
		}
	})()
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	batches <- sessionutil.SessionBatch{Revision: 3, Events: []sessionutil.SessionEvent{
		{EventType: sessionutil.SessionUpdateEvent, Session: createTestSession(20, "worker", true)},
	}}
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("final session update did not reach the publisher")
	}
	var stops sync.WaitGroup
	for range 3 {
		stops.Go(func() { assert.NoError(t, s.Stop()) })
	}
	<-s.ctx.Done()
	assert.Zero(t, detached.Load())
	resume()
	stops.Wait()
	require.True(t, b.stopped)
	require.EqualValues(t, 1, detached.Load())
	require.EqualValues(t, 1, watchStopped.Load())
	require.EqualValues(t, 2, closed.Load())
	require.ErrorIs(t, syncFiles(20), merr.ErrServiceUnavailable)
	require.EqualValues(t, 2, created.Load())
	require.Equal(t, commonpb.StateCode_Abnormal, s.State())
	require.ErrorIs(t, s.Start(), context.Canceled)
	require.ErrorIs(t, s.Init(), context.Canceled)
}

func TestWorkerServerStopDuringInitialList(t *testing.T) {
	s, err := NewQueryCoord(t.Context())
	require.NoError(t, err)
	entered := make(chan struct{})
	defer mockey.Mock(sessionutil.WatchServiceBatches).To(func(ctx context.Context, _ *clientv3.Client, _, _ string) (<-chan sessionutil.SessionBatch, func(), error) {
		close(entered)
		<-ctx.Done()
		return nil, nil, ctx.Err()
	}).Build().UnPatch()
	result := make(chan error, 1)
	go func() { result <- s.Start() }()
	<-entered
	require.NoError(t, s.Stop())
	require.ErrorIs(t, <-result, context.Canceled)
	require.Equal(t, commonpb.StateCode_Abnormal, s.State())
}
