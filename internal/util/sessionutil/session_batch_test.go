package sessionutil

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestWatchServiceBatchesRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	revisions := make(chan int64, 2)
	lists := []int64{5, 20}
	old := []byte(`{"ServerID":10,"ServerName":"querynode","Address":"same","Version":"2.6.3","ServerLabels":{"zone":"east"},"LeaseID":123}`)
	current := []byte(`{"ServerID":20,"ServerName":"querynode","Address":"same","Version":"2.6.5","Stopping":true}`)
	stub := &lifecycleSessionEtcd{events: make(chan clientv3.WatchResponse, 2)}
	stub.get = func(context.Context) (*clientv3.GetResponse, error) {
		revision := lists[0]
		lists = lists[1:]
		response := &clientv3.GetResponse{Header: &etcdserverpb.ResponseHeader{Revision: revision}}
		if revision == 20 {
			response.Kvs = []*mvccpb.KeyValue{{Key: []byte("root/session/querynode-20"), Value: current}}
		}
		return response, nil
	}
	watch := mockey.Mock((*lifecycleSessionEtcd).Watch).To(func(_ *lifecycleSessionEtcd, _ context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
		revisions <- clientv3.OpGet(key, opts...).Rev()
		return stub.events
	}).Build()
	defer watch.UnPatch()
	cli := clientv3.NewCtxClient(ctx)
	cli.KV, cli.Watcher = stub, stub
	defer cli.Close()
	updates, stop, err := WatchServiceBatches(ctx, cli, "root", "querynode")
	require.NoError(t, err)
	defer stop()
	checkWatch := func(expected int64) {
		select {
		case rev := <-revisions:
			require.Equal(t, expected, rev)
		case <-ctx.Done():
			t.Fatal("watch did not start")
		}
	}
	checkWatch(6)
	// Deliberately consume nothing until the second watch has opened.
	stub.events <- clientv3.WatchResponse{Header: &etcdserverpb.ResponseHeader{Revision: 80}, Events: []*clientv3.Event{
		{Type: mvccpb.PUT, Kv: &mvccpb.KeyValue{ModRevision: 6, Value: old}},
		{Type: mvccpb.PUT, Kv: &mvccpb.KeyValue{ModRevision: 6, Value: current}},
		{Type: mvccpb.DELETE, Kv: &mvccpb.KeyValue{ModRevision: 7}, PrevKv: &mvccpb.KeyValue{ModRevision: 6, Value: old}},
	}}
	stub.events <- clientv3.WatchResponse{CompactRevision: 10}
	checkWatch(21)
	stub.events <- clientv3.WatchResponse{Header: &etcdserverpb.ResponseHeader{Revision: 80}, Events: []*clientv3.Event{
		{Type: mvccpb.PUT, Kv: &mvccpb.KeyValue{ModRevision: 21, Value: current}},
	}}
	close(stub.events)
	next := func(expected int64) SessionBatch {
		t.Helper()
		select {
		case b := <-updates:
			require.Equal(t, expected, b.Revision)
			return b
		case <-ctx.Done():
			t.Fatal("session batch missing")
			return SessionBatch{}
		}
	}
	require.NotNil(t, next(5).Snapshot)
	events := next(6).Events
	require.Len(t, events, 2)
	require.Equal(t, SessionAddEvent, events[0].EventType)
	node := events[0].Session
	require.Equal(t, "querynode", node.ServerName)
	require.Equal(t, "same", node.Address)
	require.Equal(t, "east", node.ServerLabels["zone"])
	require.Equal(t, "2.6.3", node.Version.String())
	require.EqualValues(t, 123, *node.LeaseID)
	require.Equal(t, SessionUpdateEvent, events[1].EventType)
	require.Equal(t, SessionDelEvent, next(7).Events[0].EventType)
	require.True(t, next(20).Snapshot["querynode-20"].Stopping)
	require.EqualValues(t, 20, next(21).Events[0].Session.ServerID)
	select {
	case _, open := <-updates:
		require.False(t, open, "unexpected watch failure must reach the consumer")
	case <-ctx.Done():
		t.Fatal("watch channel left open")
	}
}

func TestWatchServiceBatchesStop(t *testing.T) {
	t.Run("initial list fails", func(t *testing.T) {
		stub := &recoveringSessionEtcd{getErrors: []error{context.Canceled}}
		cli := clientv3.NewCtxClient(t.Context())
		cli.KV = stub
		defer cli.Close()
		updates, stop, err := WatchServiceBatches(t.Context(), cli, "root", "querynode")
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, updates)
		require.Nil(t, stop)
	})
	for _, relist := range []bool{true, false} {
		name := "blocked change"
		if relist {
			name = "blocked relist"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			entered := make(chan struct{})
			stub := &lifecycleSessionEtcd{events: make(chan clientv3.WatchResponse, 1)}
			stub.get = func(context.Context) (*clientv3.GetResponse, error) {
				close(entered)
				return &clientv3.GetResponse{Header: &etcdserverpb.ResponseHeader{Revision: 8}}, nil
			}
			cli := clientv3.NewCtxClient(ctx)
			cli.KV, cli.Watcher = stub, stub
			defer cli.Close()
			w := &sessionWatcher{s: &Session{ctx: ctx, etcdCli: cli}, ctx: ctx, cancel: cancel, rch: stub.events, batches: make(chan SessionBatch), validate: func(s *Session) bool {
				if s.ServerID == 2 {
					close(entered)
				}
				return true
			}}
			w.start()
			if relist {
				stub.events <- clientv3.WatchResponse{CompactRevision: 5}
			} else {
				stub.events <- clientv3.WatchResponse{Events: []*clientv3.Event{
					{Type: mvccpb.PUT, Kv: &mvccpb.KeyValue{ModRevision: 6, Value: []byte(`{"ServerID":1}`)}},
					{Type: mvccpb.PUT, Kv: &mvccpb.KeyValue{ModRevision: 7, Value: []byte(`{"ServerID":2}`)}},
				}}
			}
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				t.Fatal("watcher did not begin delivery")
			}
			done := make(chan struct{})
			go func() { w.Stop(); close(done) }()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("watcher blocked after cancellation")
			}
			select {
			case _, open := <-w.batches:
				require.False(t, open)
			default:
				t.Fatal("stopped batch watcher left its consumer waiting")
			}
		})
	}
}
