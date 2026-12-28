package service

import (
	"context"
	"net"
	"sync"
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
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type replicaFloorManager struct{ walmanager.Manager }

func (*replicaFloorManager) GetAvailableWAL(types.PChannelInfo) (wal.WAL, error) { panic("mockey") }

type gcWriterWAL struct {
	wal.WAL
	publisher *replica.Publisher
}

func (w *gcWriterWAL) ReplicaPublisher() *replica.Publisher { return w.publisher }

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
			PersistedTimeTick: func(int64, uint64) {},
			Disconnected:      func(int64) {},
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
					return &streamingpb.WatchWALReplicaStateRequest{Request: &streamingpb.WatchWALReplicaStateRequest_BufferFloor{BufferFloor: floor}}, nil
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

type heartbeatWatch struct {
	grpc.ServerStream
	ctx     context.Context
	open    *streamingpb.OpenWALReplicaWatch
	sending sync.Mutex
	sent    chan *streamingpb.WatchWALReplicaStateResponse
}

func (w *heartbeatWatch) Context() context.Context { return w.ctx }

func (w *heartbeatWatch) Recv() (*streamingpb.WatchWALReplicaStateRequest, error) {
	if w.open != nil {
		open := w.open
		w.open = nil
		return &streamingpb.WatchWALReplicaStateRequest{Request: &streamingpb.WatchWALReplicaStateRequest_Open{Open: open}}, nil
	}
	<-w.ctx.Done()
	return nil, w.ctx.Err()
}

func (w *heartbeatWatch) Send(response *streamingpb.WatchWALReplicaStateResponse) error {
	if !w.sending.TryLock() {
		panic("concurrent watch sends")
	}
	defer w.sending.Unlock()
	w.sent <- response
	return nil
}

func TestWatchWALReplicaHeartbeats(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(t)
	defer resource.Release()
	graceful := &paramtable.Get().CommonCfg.GracefulTime
	old := graceful.SwapTempValue("1")
	defer graceful.SwapTempValue(old)
	require.Equal(t, time.Millisecond, persistedTimeTickInterval())
	graceful.SwapTempValue("100")
	require.Equal(t, 50*time.Millisecond, persistedTimeTickInterval())
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := replica.NewPublisher(nil)
		defer p.Close()
		topology := &streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}}}
		p.SetMembers(topology, true)
		p.SetPersistedTimeTick(func() uint64 { return 123 })
		defer mockey.Mock((*replicaFloorManager).GetAvailableWAL).Return(&gcWriterWAL{publisher: p}, nil).Build().UnPatch()
		var triggers []types.PChannelInfo
		defer mockey.Mock(mockey.GetMethod(resource.Resource().TimeTickInspector(), "TriggerRecoveryBarrier")).To(func(ch types.PChannelInfo) {
			triggers = append(triggers, ch)
		}).Build().UnPatch()
		w := &heartbeatWatch{ctx: ctx, sent: make(chan *streamingpb.WatchWALReplicaStateResponse, 16), open: &streamingpb.OpenWALReplicaWatch{Pchannel: "p", WriterTerm: 4, WriterReplicaId: 1, SubscriberReplicaId: 2}}
		result := make(chan error, 1)
		go func() { result <- NewWALReplicaService(&replicaFloorManager{}, nil).WatchWALReplicaState(w) }()
		synctest.Wait()
		require.Equal(t, []types.PChannelInfo{{Name: "p", Term: 4, WALReplicaID: 1, AccessMode: types.AccessModeRW}}, triggers)
		require.Len(t, w.sent, 2)
		require.NotNil(t, (<-w.sent).GetSnapshot())
		require.EqualValues(t, 123, (<-w.sent).GetPersistedTimeTick().GetTimeTick())
		time.Sleep(49 * time.Millisecond)
		p.PublishCheckpoint(&streamingpb.WALCheckpoint{TimeTick: 100})
		synctest.Wait()
		require.Len(t, w.sent, 1)
		require.EqualValues(t, 100, (<-w.sent).GetChanges().GetCheckpoint().GetTimeTick())
		time.Sleep(time.Millisecond)
		synctest.Wait()
		require.Len(t, w.sent, 1)
		require.EqualValues(t, 123, (<-w.sent).GetPersistedTimeTick().GetTimeTick())
		p.SetMembers(topology, false)
		time.Sleep(101 * time.Millisecond)
		synctest.Wait()
		require.Empty(t, w.sent)
		p.SetMembers(topology, true)
		synctest.Wait()
		require.Len(t, w.sent, 1)
		graceful.SwapTempValue("0")
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		require.Len(t, w.sent, 1)
		graceful.SwapTempValue("200")
		time.Sleep(time.Second)
		synctest.Wait()
		require.Len(t, w.sent, 2)
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		require.Len(t, w.sent, 3)
		p.Close()
		require.NoError(t, <-result)
	})
}
