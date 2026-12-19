package session

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	qnclient "github.com/milvus-io/milvus/internal/distributed/querynode/client"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestQueryClusterInvalidInterval(t *testing.T) {
	paramtable.Init()
	interval := &paramtable.Get().QueryCoordCfg.CheckNodeSessionInterval
	for _, value := range []string{"0", "-1"} {
		t.Run(value, func(t *testing.T) {
			prev := interval.SwapTempValue(value)
			defer interval.SwapTempValue(prev)
			fallback, err := time.ParseDuration(interval.DefaultValue + "s")
			require.NoError(t, err)
			require.Positive(t, fallback)
			collector := mockey.Mock((*QueryCluster).closeStale).Build()
			defer collector.UnPatch()
			synctest.Test(t, func(t *testing.T) {
				c := NewCluster(NewNodeManager(), nil)
				c.Start()
				c.Start()
				defer c.Stop()
				synctest.Wait()
				advance := func(d time.Duration, want int) {
					// Advance virtual time through actual NewTicker/Reset calls.
					time.Sleep(d)
					synctest.Wait()
					require.Equal(t, want, collector.Times())
				}
				advance(fallback-time.Millisecond, 0)
				interval.SwapTempValue("2")
				advance(time.Millisecond, 1)
				advance(2*time.Second-time.Millisecond, 1)
				interval.SwapTempValue(value)
				advance(time.Millisecond, 2)
				advance(fallback-time.Millisecond, 2)
				advance(time.Millisecond, 3)
				c.Stop()
				c.Start()
				advance(fallback, 3)
			})
		})
	}
}

func TestQueryClusterRetiresInstances(t *testing.T) {
	paramtable.Init()
	interval := &paramtable.Get().QueryCoordCfg.CheckNodeSessionInterval
	prev := interval.SwapTempValue("1")
	defer interval.SwapTempValue(prev)
	first, next, last := &qnclient.Client{}, &qnclient.Client{}, &qnclient.Client{}
	var closed sync.Map
	defer mockey.Mock((*qnclient.Client).Close).To(func(client *qnclient.Client) error {
		_, duplicate := closed.LoadOrStore(client, true)
		assert.False(t, duplicate, "client closed twice")
		return nil
	}).Build().UnPatch()
	var used atomic.Pointer[qnclient.Client]
	defer mockey.Mock((*qnclient.Client).SyncFileResource).To(func(client *qnclient.Client, _ context.Context, _ *internalpb.SyncFileResourceRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
		used.Store(client)
		return merr.Success(), nil
	}).Build().UnPatch()

	nodes := NewNodeManager()
	add := func(id int64, addr string) { nodes.Add(NewNodeInfo(ImmutableNodeInfo{NodeID: id, Address: addr})) }
	add(1, "old")
	var created atomic.Int32
	cluster := NewCluster(nodes, func(_ context.Context, addr string, id int64) (types.QueryNodeClient, error) {
		created.Add(1)
		if id == 1 && addr == "old" {
			return first, nil
		}
		if id == 1 {
			return next, nil
		}
		return last, nil
	})
	cluster.Start()
	defer cluster.Stop()
	send := func(id int64) error {
		_, err := cluster.SyncFileResource(t.Context(), id, &internalpb.SyncFileResourceRequest{})
		return err
	}
	require.NoError(t, send(1))
	require.NoError(t, send(1))
	require.Same(t, first, used.Load())
	require.EqualValues(t, 1, created.Load())
	nodes.Remove(1)
	add(1, "changed")
	require.NoError(t, send(1))
	assert.Same(t, next, used.Load(), "same ID must not reuse an obsolete connection")
	_, ok := closed.Load(first)
	assert.True(t, ok)
	nodes.Remove(1)
	add(2, "changed")
	require.NoError(t, send(2))
	require.Same(t, last, used.Load())
	require.Eventually(t, func() bool { _, ok := closed.Load(next); return ok }, 4*time.Second, 10*time.Millisecond)
	cluster.Stop()
	cluster.Stop()
	_, ok = closed.Load(last)
	require.True(t, ok)
	add(3, "after-stop")
	require.ErrorIs(t, send(2), merr.ErrServiceUnavailable)
	require.ErrorIs(t, send(3), merr.ErrServiceUnavailable)
	require.EqualValues(t, 3, created.Load())
}

func TestQueryClusterDelayedFileResource(t *testing.T) {
	nodes := NewNodeManager()
	nodes.Add(NewNodeInfo(ImmutableNodeInfo{NodeID: 3, Address: "worker"}))
	var created atomic.Int32
	cluster := NewCluster(nodes, func(context.Context, string, int64) (types.QueryNodeClient, error) {
		created.Add(1)
		return nil, merr.ErrNodeOffline
	})
	cluster.Stop()
	_, err := cluster.SyncFileResource(t.Context(), 3, &internalpb.SyncFileResourceRequest{})
	assert.ErrorIs(t, err, merr.ErrServiceUnavailable)
	assert.Zero(t, created.Load(), "a file observer holding the stopped cluster cannot create clients")
}

func TestQueryClusterCreateAcrossReplacement(t *testing.T) {
	nodes := NewNodeManager()
	add := func() { nodes.Add(NewNodeInfo(ImmutableNodeInfo{NodeID: 1, Address: "same"})) }
	add()
	old, current := &qnclient.Client{}, &qnclient.Client{}
	var created, oldClosed, currentClosed atomic.Int32
	defer mockey.Mock((*qnclient.Client).Close).To(func(cli *qnclient.Client) error {
		if cli == old {
			oldClosed.Add(1)
			return merr.ErrNodeOffline
		}
		currentClosed.Add(1)
		return nil
	}).Build().UnPatch()
	entered, release := make(chan struct{}), make(chan struct{})
	c := NewCluster(nodes, func(ctx context.Context, _ string, _ int64) (types.QueryNodeClient, error) {
		if created.Add(1) == 1 {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return old, nil
		}
		return current, nil
	})
	defer c.Stop()
	var sent atomic.Int32
	send := func() error {
		return c.send(t.Context(), 1, func(_ context.Context, cli types.QueryNodeClient) {
			assert.Same(t, current, cli)
			sent.Add(1)
		})
	}
	result := make(chan error, 1)
	go func() { result <- send() }()
	<-entered
	nodes.Remove(1)
	add()
	var requests sync.WaitGroup
	for range 8 {
		requests.Go(func() { assert.NoError(t, send()) })
	}
	requests.Wait()
	require.EqualValues(t, 8, sent.Load())
	require.EqualValues(t, 2, created.Load())
	close(release)
	require.ErrorIs(t, <-result, merr.ErrServiceUnavailable)
	require.EqualValues(t, 1, oldClosed.Load())
	require.Zero(t, currentClosed.Load())
	require.NoError(t, send())
	c.Stop()
	require.EqualValues(t, 1, currentClosed.Load())
	require.Empty(t, c.clients)
}

func TestQueryClusterStopDuringUse(t *testing.T) {
	for _, phase := range []string{"creating", "sending"} {
		t.Run(phase, func(t *testing.T) {
			nodes := NewNodeManager()
			nodes.Add(NewNodeInfo(ImmutableNodeInfo{NodeID: 1, Address: "worker"}))
			entered := make(chan struct{})
			var closed atomic.Int32
			defer mockey.Mock((*qnclient.Client).Close).To(func(*qnclient.Client) error {
				closed.Add(1)
				return nil
			}).Build().UnPatch()
			block := func(ctx context.Context) {
				close(entered)
				<-ctx.Done()
				assert.Zero(t, closed.Load())
			}
			c := NewCluster(nodes, func(ctx context.Context, _ string, _ int64) (types.QueryNodeClient, error) {
				if phase == "creating" {
					block(ctx)
				}
				return &qnclient.Client{}, nil
			})
			c.Start()
			c.Start()
			result := make(chan error, 1)
			go func() {
				result <- c.send(t.Context(), 1, func(ctx context.Context, cli types.QueryNodeClient) {
					assert.Equal(t, "sending", phase)
					block(ctx)
				})
			}()
			<-entered
			var stops sync.WaitGroup
			for range 4 {
				stops.Go(c.Stop)
			}
			stops.Wait()
			c.Start()
			err := <-result
			if phase == "creating" {
				require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			} else {
				require.NoError(t, err)
			}
			require.EqualValues(t, 1, closed.Load())
			require.Empty(t, c.clients)
		})
	}
}

func TestQueryClusterRetryAfterFailure(t *testing.T) {
	nodes := NewNodeManager()
	nodes.Add(NewNodeInfo(ImmutableNodeInfo{NodeID: 1, Address: "worker"}))
	calls := 0
	c := NewCluster(nodes, func(context.Context, string, int64) (types.QueryNodeClient, error) {
		calls++
		return nil, merr.ErrServiceUnavailable
	})
	defer c.Stop()
	_, err := c.SyncFileResource(t.Context(), 2, nil)
	require.ErrorIs(t, err, merr.ErrNodeNotFound)
	_, err = c.RunAnalyzer(t.Context(), 1, nil)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	_, err = c.GetFeatureUsage(t.Context(), 1, nil)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	_, err = c.ComputePhraseMatchSlop(t.Context(), 1, nil)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Equal(t, 3, calls)
	require.Empty(t, c.clients)
}

func TestQueryClusterStopWhileRetiring(t *testing.T) {
	nodes := NewNodeManager()
	register := func() { nodes.Add(NewNodeInfo(ImmutableNodeInfo{NodeID: 1, Address: "worker"})) }
	register()
	var creates atomic.Int32
	c := NewCluster(nodes, func(context.Context, string, int64) (types.QueryNodeClient, error) {
		creates.Add(1)
		return &qnclient.Client{}, nil
	})
	closing := make(chan struct{}, 2)
	defer mockey.Mock((*qnclient.Client).Close).To(func(*qnclient.Client) error {
		closing <- struct{}{}
		<-c.ctx.Done()
		return nil
	}).Build().UnPatch()
	defer c.Stop()
	send := func() error {
		return c.send(t.Context(), 1, func(context.Context, types.QueryNodeClient) {})
	}
	require.NoError(t, send())
	nodes.Remove(1)
	register()
	done := make(chan error, 1)
	go func() { done <- send() }()
	<-closing
	c.Stop()
	require.ErrorIs(t, <-done, merr.ErrServiceUnavailable)
	require.EqualValues(t, 1, creates.Load(), "the replacement cannot start connecting after cancellation")
	require.Empty(t, closing)
}
