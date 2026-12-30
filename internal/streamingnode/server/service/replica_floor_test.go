package service

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/streamingnode/client/manager"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/walmanager"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type replicaFloorManager struct{ walmanager.Manager }

func (*replicaFloorManager) GetAvailableWAL(types.PChannelInfo) (wal.WAL, error) { panic("mockey") }

type gcWriterWAL struct {
	wal.WAL
	publisher *replica.Publisher
}

func (w *gcWriterWAL) ReplicaTimeTick() (uint64, uint64)       { return 0, 0 }
func (w *gcWriterWAL) MergeShardAccess(qviews.ShardID, uint64) { panic("unexpected shard access") }
func (w *gcWriterWAL) ReplicaPublisher() *replica.Publisher    { return w.publisher }

func TestWatchReportsFloorAcrossWriterReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	etcd, root := kvfactory.GetEtcdAndPath()
	prefix := root + "/tests/replica-floor/" + uuid.NewString() + "/"
	prefixPatch := mockey.Mock(sessionutil.GetSessionPrefixByRole).Return(prefix).Build()
	defer prefixPatch.UnPatch()
	p := replica.NewPublisher(&streamingpb.WALCheckpoint{TimeTick: 130})
	defer p.Close()
	p.SetMembers(&streamingpb.WALReplicaTopology{Revision: 7, WriterTerm: 4, WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 1}, {WalReplicaId: 2}}}, true)
	lookup := mockey.Mock((*replicaFloorManager).GetAvailableWAL).Return(&gcWriterWAL{publisher: p}, nil).Build()
	defer lookup.UnPatch()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	streamingpb.RegisterStreamingNodeWALReplicaServiceServer(srv, NewWALReplicaService(&replicaFloorManager{}, nil))
	go func() { _ = srv.Serve(listener) }()
	defer srv.Stop()
	client := manager.NewWALReplicaClient(etcd)
	defer client.Close()
	raw, err := json.Marshal(&sessionutil.SessionRaw{Address: listener.Addr().String(), Version: "3.0.0", ServerID: 1, WALReplicas: []*streamingpb.WALAdvertisement{{Pchannel: "p", WalReplicaId: 1, WriterTerm: proto.Int64(4)}}})
	require.NoError(t, err)
	_, err = etcd.Put(ctx, prefix+"1", string(raw))
	require.NoError(t, err)
	defer etcd.Delete(context.Background(), prefix+"1")
	writer := &types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: "p", Term: 4, WALReplicaID: 1}, Node: types.StreamingNodeInfo{ServerID: 1}}
	for _, invalidID := range []int64{1, 99} {
		stream, err := client.Watch(ctx, writer, invalidID)
		require.NoError(t, err)
		_, err = stream.Recv()
		require.Error(t, err)
	}
	stream, err := client.Watch(ctx, writer, 2)
	require.NoError(t, err)
	_, err = stream.Recv()
	require.NoError(t, err)
	require.NoError(t, stream.Send(&streamingpb.WatchWALReplicaStateRequest{Request: &streamingpb.WatchWALReplicaStateRequest_ViewReport{ViewReport: &streamingpb.WALQueryViewReport{}}}))
	_, err = stream.Recv()
	require.Error(t, err)
	snapshots := make(chan uint64, 2)
	deltas := make(chan uint64, 2)
	floors := make(chan uint64, 2)
	done := make(chan struct{})
	go func() {
		defer close(done)
		client.Follow(ctx, types.PChannelInfo{Name: "p", WALReplicaID: 2}, manager.ReplicaWatchHandler{
			TimeTick:     func(int64, *streamingpb.WALReplicaTimeTick) {},
			Disconnected: func(int64) {},
			Apply: func(ctx context.Context, term int64, s *streamingpb.WALReplicaState, snapshot bool) error {
				if term == 5 {
					cancel()
					return ctx.Err()
				}
				events := deltas
				if snapshot {
					events = snapshots
				}
				select {
				case events <- s.GetCheckpoint().GetTimeTick():
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			},
			NextReport: func(ctx context.Context) (*streamingpb.WatchWALReplicaStateRequest, error) {
				select {
				case floor := <-floors:
					return &streamingpb.WatchWALReplicaStateRequest{Request: &streamingpb.WatchWALReplicaStateRequest_BufferFloor{BufferFloor: &streamingpb.WALReplicaBufferFloor{TimeTick: floor}}}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
		})
	}()
	defer func() { cancel(); <-done }()
	receive := func(ch <-chan uint64) uint64 {
		t.Helper()
		select {
		case n := <-ch:
			return n
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return 0
		}
	}
	require.EqualValues(t, 130, receive(snapshots))
	floors <- 90
	at := func(want uint64) bool { r, f := p.CleanupFloor(200); return r == 7 && f == want }
	require.Eventually(t, func() bool { return at(90) }, 5*time.Second, time.Millisecond)
	p.PublishCheckpoint(&streamingpb.WALCheckpoint{TimeTick: 135})
	require.EqualValues(t, 135, receive(deltas))
	displaced, _, err := p.Subscribe(2)
	require.NoError(t, err)
	defer displaced.Close()
	require.EqualValues(t, 135, receive(snapshots))
	r, _ := p.CleanupFloor(200)
	require.Zero(t, r, "replacement stream needs its own floor")
	floors <- 135
	require.Eventually(t, func() bool { return at(135) }, 5*time.Second, time.Millisecond)
	// The original stream stays open. Only session discovery announces the new term.
	raw, err = json.Marshal(&sessionutil.SessionRaw{Address: listener.Addr().String(), Version: "3.0.0", ServerID: 1, WALReplicas: []*streamingpb.WALAdvertisement{{Pchannel: "p", WalReplicaId: 1, WriterTerm: proto.Int64(5)}}})
	require.NoError(t, err)
	_, err = etcd.Put(ctx, prefix+"1", string(raw))
	require.NoError(t, err)
	<-done
	require.ErrorIs(t, ctx.Err(), context.Canceled)
}

type timeTickWatch struct {
	grpc.ServerStream
	ctx      context.Context
	open     *streamingpb.OpenWALReplicaWatch
	requests chan *streamingpb.WatchWALReplicaStateRequest
	failSend atomic.Bool
	sending  sync.Mutex
	sent     chan *streamingpb.WatchWALReplicaStateResponse
}

func (w *timeTickWatch) Context() context.Context { return w.ctx }

func (w *timeTickWatch) Recv() (*streamingpb.WatchWALReplicaStateRequest, error) {
	if w.open != nil {
		open := w.open
		w.open = nil
		return &streamingpb.WatchWALReplicaStateRequest{Request: &streamingpb.WatchWALReplicaStateRequest_Open{Open: open}}, nil
	}
	select {
	case req := <-w.requests:
		return req, nil
	case <-w.ctx.Done():
		return nil, w.ctx.Err()
	}
}

func (w *timeTickWatch) Send(response *streamingpb.WatchWALReplicaStateResponse) error {
	if !w.sending.TryLock() {
		panic("concurrent watch sends")
	}
	defer w.sending.Unlock()
	if w.failSend.Load() {
		return io.ErrClosedPipe
	}
	w.sent <- response
	return nil
}

func TestWatchWALReplicaTimeTicks(t *testing.T) {
	paramtable.Init()
	grace := &paramtable.Get().CommonCfg.GracefulTime
	defer grace.SwapTempValue(grace.SwapTempValue("5000"))
	resource.InitForTest(t)
	defer resource.Release()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := replica.NewPublisher(nil)
		defer p.Close()
		topology := &streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}}}
		p.SetMembers(topology, true)
		var persisted, confirmed atomic.Uint64
		persisted.Store(123)
		confirmed.Store(125)
		var accesses uint64
		defer mockey.Mock((*gcWriterWAL).ReplicaTimeTick).To(func() (uint64, uint64) { p.CleanupFloor(0); return persisted.Load(), confirmed.Load() }).Build().UnPatch()
		defer mockey.Mock((*gcWriterWAL).MergeShardAccess).To(func(_ qviews.ShardID, n uint64) { p.CleanupFloor(0); accesses += n }).Build().UnPatch()
		defer mockey.Mock((*replicaFloorManager).GetAvailableWAL).Return(&gcWriterWAL{publisher: p}, nil).Build().UnPatch()
		var triggers []types.PChannelInfo
		defer mockey.Mock(mockey.GetMethod(resource.Resource().TimeTickInspector(), "TriggerRecoveryBarrier")).To(func(ch types.PChannelInfo) {
			triggers = append(triggers, ch)
		}).Build().UnPatch()
		w := &timeTickWatch{
			ctx: ctx, requests: make(chan *streamingpb.WatchWALReplicaStateRequest),
			sent: make(chan *streamingpb.WatchWALReplicaStateResponse, 16),
			open: &streamingpb.OpenWALReplicaWatch{Pchannel: "p", WriterTerm: 4, WriterReplicaId: 1, SubscriberReplicaId: 2},
		}
		result := make(chan error, 1)
		go func() { result <- NewWALReplicaService(&replicaFloorManager{}, nil).WatchWALReplicaState(w) }()
		synctest.Wait()
		require.Equal(t, []types.PChannelInfo{{Name: "p", Term: 4, WALReplicaID: 1, AccessMode: types.AccessModeRW}}, triggers)
		require.NotNil(t, (<-w.sent).GetSnapshot())
		require.EqualValues(t, 125, (<-w.sent).GetTimeTick().ConfirmedTimeTick)
		// The already armed timer samples unchanged values, then picks up
		// the shorter grace period without reopening the watch.
		grace.SwapTempValue("150")
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		require.Empty(t, w.sent)
		confirmed.Add(1)
		start := time.Now()
		require.Equal(t, confirmed.Load(), (<-w.sent).GetTimeTick().ConfirmedTimeTick)
		require.Equal(t, 75*time.Millisecond, time.Since(start))
		grace.SwapTempValue("5000")
		w.requests <- &streamingpb.WatchWALReplicaStateRequest{Request: &streamingpb.WatchWALReplicaStateRequest_ShardAccess{ShardAccess: &streamingpb.WALReplicaShardAccessReport{ShardAccess: []*streamingpb.WALReplicaShardAccess{{RequestCount: 3}}}}}
		synctest.Wait()
		require.EqualValues(t, 3, accesses)
		w.requests <- &streamingpb.WatchWALReplicaStateRequest{Request: &streamingpb.WatchWALReplicaStateRequest_ViewReport{
			ViewReport: &streamingpb.WALQueryViewReport{
				View:       &viewpb.QueryViewKey{Shard: &viewpb.ShardID{Vchannel: "p_1v0", ReplicaId: 1}, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}}},
				LocalState: viewpb.QueryViewState_QueryViewStateUp,
			},
		}}
		time.Sleep(time.Second)
		p.PublishCheckpoint(&streamingpb.WALCheckpoint{TimeTick: 100})
		synctest.Wait()
		require.Len(t, w.sent, 1)
		require.EqualValues(t, 100, (<-w.sent).GetChanges().GetCheckpoint().GetTimeTick())
		p.SetMembers(topology, false)
		confirmed.Add(1)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.Empty(t, w.sent)
		p.SetMembers(topology, true)
		require.Equal(t, confirmed.Load(), (<-w.sent).GetTimeTick().ConfirmedTimeTick)
		synctest.Wait()
		persisted.Add(1)
		require.Equal(t, persisted.Load(), (<-w.sent).GetTimeTick().PersistedTimeTick)
		synctest.Wait()
		w.failSend.Store(true)
		confirmed.Add(1)
		require.ErrorIs(t, <-result, io.ErrClosedPipe)
		synctest.Wait()
		w.open = &streamingpb.OpenWALReplicaWatch{Pchannel: "p", WriterTerm: 4, WriterReplicaId: 1, SubscriberReplicaId: 2}
		require.ErrorIs(t, NewWALReplicaService(&replicaFloorManager{}, nil).WatchWALReplicaState(w), io.ErrClosedPipe)
	})
}

func TestReplicaTimeTickPushInterval(t *testing.T) {
	paramtable.Init()
	cfg := paramtable.Get()
	tick := &cfg.ProxyCfg.TimeTickInterval
	grace := &cfg.CommonCfg.GracefulTime
	defer tick.SwapTempValue(tick.SwapTempValue(tick.DefaultValue))
	defer grace.SwapTempValue(grace.SwapTempValue(grace.DefaultValue))
	require.Equal(t, 200*time.Millisecond, replicaTimeTickPushInterval())
	tick.SwapTempValue("1")
	grace.SwapTempValue("1")
	require.Equal(t, 50*time.Millisecond, replicaTimeTickPushInterval())
	grace.SwapTempValue("0")
	require.Equal(t, 100*time.Millisecond, replicaTimeTickPushInterval())
	tick.SwapTempValue("2000")
	grace.SwapTempValue("10000")
	require.Equal(t, time.Second, replicaTimeTickPushInterval())
}
