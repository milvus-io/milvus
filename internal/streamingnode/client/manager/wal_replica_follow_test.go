package manager

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	grpcresolver "google.golang.org/grpc/resolver"

	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/attributes"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/resolver"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

type fakeFollowResolverBuilder struct {
	grpcresolver.Builder
	res *fakeFollowResolver
}

func (b *fakeFollowResolverBuilder) Resolver() resolver.Resolver { return b.res }
func (b *fakeFollowResolverBuilder) Close()                      {}

type fakeFollowResolver struct {
	mu      sync.Mutex
	state   resolver.VersionedState
	changed chan struct{}
}

func newFakeFollowResolver(state resolver.VersionedState) *fakeFollowResolver {
	return &fakeFollowResolver{state: state, changed: make(chan struct{})}
}

func (r *fakeFollowResolver) Set(state resolver.VersionedState) {
	r.mu.Lock()
	r.state = state
	close(r.changed)
	r.changed = make(chan struct{})
	r.mu.Unlock()
}

func (r *fakeFollowResolver) GetLatestState(context.Context) (resolver.VersionedState, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.state, nil
}

func (r *fakeFollowResolver) Watch(ctx context.Context, cb func(resolver.VersionedState) error) error {
	for {
		r.mu.Lock()
		state := r.state
		ch := r.changed
		r.mu.Unlock()
		if err := cb(state); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

type fakeReplicaWatchStream struct {
	grpc.ClientStream
	ctx   context.Context
	recvQ chan *streamingpb.WatchWALReplicaStateResponse
	sent  chan *streamingpb.WatchWALReplicaStateRequest
}

func (s *fakeReplicaWatchStream) Recv() (*streamingpb.WatchWALReplicaStateResponse, error) {
	select {
	case resp, ok := <-s.recvQ:
		if !ok {
			return nil, io.EOF
		}
		return resp, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

func (s *fakeReplicaWatchStream) Send(req *streamingpb.WatchWALReplicaStateRequest) error {
	select {
	case s.sent <- req:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func writerVersionedState(pchannel string, nodeID, replicaID, term int64) resolver.VersionedState {
	session := &sessionutil.SessionRaw{
		ServerID: nodeID,
		WALReplicas: []*streamingpb.WALAdvertisement{
			{
				Pchannel:     pchannel,
				WalReplicaId: replicaID,
				WriterTerm:   &term,
			},
		},
	}
	return resolver.VersionedState{
		State: grpcresolver.State{
			Addresses: []grpcresolver.Address{
				{
					Addr:               "127.0.0.1:0",
					BalancerAttributes: attributes.WithSession(nil, session),
				},
			},
		},
	}
}

func TestWALReplicaClientFollowPreemptsStaleWriterTerm(t *testing.T) {
	const pchannel = "by-dev-rootcoord-dml_0"
	res := newFakeFollowResolver(writerVersionedState(pchannel, 11, 101, 1))
	client := &WALReplicaClient{resolver: &fakeFollowResolverBuilder{res: res}}

	term1Canceled := make(chan struct{})
	term2Connected := make(chan struct{})
	var watchCalls atomic.Int32
	patch := mockey.Mock((*WALReplicaClient).Watch).To(
		func(_ *WALReplicaClient, ctx context.Context, target *types.PChannelInfoAssigned, _ int64) (streamingpb.StreamingNodeWALReplicaService_WatchWALReplicaStateClient, error) {
			stream := &fakeReplicaWatchStream{
				ctx:   ctx,
				recvQ: make(chan *streamingpb.WatchWALReplicaStateResponse, 3),
				sent:  make(chan *streamingpb.WatchWALReplicaStateRequest, 2),
			}
			call := watchCalls.Add(1)
			if call == 1 {
				require.EqualValues(t, 1, target.Channel.Term)
				stream.recvQ <- &streamingpb.WatchWALReplicaStateResponse{
					Response: &streamingpb.WatchWALReplicaStateResponse_Snapshot{
						Snapshot: &streamingpb.WALReplicaState{},
					},
				}
				stream.recvQ <- &streamingpb.WatchWALReplicaStateResponse{Response: &streamingpb.WatchWALReplicaStateResponse_PersistedTimeTick{PersistedTimeTick: &streamingpb.WALReplicaPersistedTimeTick{TimeTick: 30}}}
				stream.recvQ <- &streamingpb.WatchWALReplicaStateResponse{
					Response: &streamingpb.WatchWALReplicaStateResponse_Changes{
						Changes: &streamingpb.WALReplicaState{},
					},
				}
				go func() {
					<-ctx.Done()
					close(term1Canceled)
				}()
			} else {
				require.EqualValues(t, 2, target.Channel.Term)
				stream.recvQ <- &streamingpb.WatchWALReplicaStateResponse{
					Response: &streamingpb.WatchWALReplicaStateResponse_Snapshot{
						Snapshot: &streamingpb.WALReplicaState{},
					},
				}
				close(term2Connected)
			}
			return stream, nil
		},
	).Build()
	defer patch.UnPatch()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var (
		mu       sync.Mutex
		observed []int64
		reports  atomic.Int32
	)
	var disconnected []int64
	var heartbeats []uint64
	term1ChangeSeen := make(chan struct{})
	term2SnapSeen := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		client.Follow(
			ctx,
			types.PChannelInfo{Name: pchannel, WALReplicaID: 202},
			ReplicaWatchHandler{
				Disconnected: func(term int64) { disconnected = append(disconnected, term) },
				PersistedTimeTick: func(term int64, tick *streamingpb.WALReplicaPersistedTimeTick) {
					heartbeats = append(heartbeats, uint64(term), tick.TimeTick)
				},
				Apply: func(_ context.Context, term int64, _ *streamingpb.WALReplicaState, snapshot bool) error {
					mu.Lock()
					observed = append(observed, term)
					mu.Unlock()
					if term == 1 && !snapshot {
						close(term1ChangeSeen)
					}
					if term == 2 && snapshot {
						close(term2SnapSeen)
					}
					return nil
				},
				NextReport: func(ctx context.Context) (*streamingpb.WatchWALReplicaStateRequest, error) {
					if reports.Add(1) == 1 {
						return &streamingpb.WatchWALReplicaStateRequest{}, nil
					}
					<-ctx.Done()
					return nil, ctx.Err()
				},
			},
		)
	}()

	<-term1ChangeSeen
	// Advance session discovery to writer term 2 while term 1 stays idle/open.
	res.Set(writerVersionedState(pchannel, 12, 102, 2))
	<-term1Canceled
	<-term2Connected
	<-term2SnapSeen

	cancel()
	<-done

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []int64{1, 1, 2}, observed)
	require.Equal(t, []uint64{1, 30}, heartbeats)
	require.Equal(t, []int64{1, 2}, disconnected)
}

func TestWALReplicaClientDisconnectOnStreamLoss(t *testing.T) {
	client := &WALReplicaClient{}
	writer := &types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: "p", Term: 7}}
	stream := &fakeReplicaWatchStream{ctx: t.Context(), recvQ: make(chan *streamingpb.WatchWALReplicaStateResponse, 2)}
	stream.recvQ <- &streamingpb.WatchWALReplicaStateResponse{Response: &streamingpb.WatchWALReplicaStateResponse_Snapshot{Snapshot: &streamingpb.WALReplicaState{}}}
	stream.recvQ <- &streamingpb.WatchWALReplicaStateResponse{Response: &streamingpb.WatchWALReplicaStateResponse_PersistedTimeTick{PersistedTimeTick: &streamingpb.WALReplicaPersistedTimeTick{TimeTick: 123, ProbeSeq: 12, HasUnconfirmedWrites: true}}}
	close(stream.recvQ)
	patch := mockey.Mock((*WALReplicaClient).Watch).Return(stream, nil).Build()
	var events []string
	err := client.followWriter(t.Context(), writer, 2, ReplicaWatchHandler{
		Apply: func(_ context.Context, term int64, state *streamingpb.WALReplicaState, snapshot bool) error {
			require.True(t, snapshot)
			require.NotNil(t, state)
			require.EqualValues(t, 7, term)
			events = append(events, "snapshot")
			return nil
		},
		NextReport: func(ctx context.Context) (*streamingpb.WatchWALReplicaStateRequest, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
		PersistedTimeTick: func(term int64, tick *streamingpb.WALReplicaPersistedTimeTick) {
			require.EqualValues(t, 7, term)
			require.EqualValues(t, 123, tick.TimeTick)
			require.EqualValues(t, 12, tick.ProbeSeq)
			require.True(t, tick.HasUnconfirmedWrites)
			events = append(events, "heartbeat")
		},
		Disconnected: func(term int64) {
			require.EqualValues(t, 7, term)
			events = append(events, "disconnected")
		},
	}, func() {})
	patch.UnPatch()
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, []string{"snapshot", "heartbeat", "disconnected"}, events)

	// Reject a malformed nil persisted_time_tick payload.
	nilStream := &fakeReplicaWatchStream{ctx: t.Context(), recvQ: make(chan *streamingpb.WatchWALReplicaStateResponse, 2)}
	nilStream.recvQ <- &streamingpb.WatchWALReplicaStateResponse{Response: &streamingpb.WatchWALReplicaStateResponse_Snapshot{Snapshot: &streamingpb.WALReplicaState{}}}
	nilStream.recvQ <- &streamingpb.WatchWALReplicaStateResponse{Response: &streamingpb.WatchWALReplicaStateResponse_PersistedTimeTick{PersistedTimeTick: nil}}
	defer mockey.Mock((*WALReplicaClient).Watch).Return(nilStream, nil).Build().UnPatch()
	err = client.followWriter(t.Context(), writer, 2, ReplicaWatchHandler{
		Apply: func(context.Context, int64, *streamingpb.WALReplicaState, bool) error { return nil },
		NextReport: func(ctx context.Context) (*streamingpb.WatchWALReplicaStateRequest, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
		PersistedTimeTick: func(int64, *streamingpb.WALReplicaPersistedTimeTick) { t.Fatal("unexpected heartbeat callback") },
		Disconnected:      func(int64) {},
	}, func() {})
	require.Error(t, err)
}

func TestWALReplicaClientCancelsOnWriterSessionLoss(t *testing.T) {
	const pchannel = "by-dev-rootcoord-dml_0"
	res := newFakeFollowResolver(writerVersionedState(pchannel, 11, 101, 1))
	client := &WALReplicaClient{resolver: &fakeFollowResolverBuilder{res: res}}

	stream := &fakeReplicaWatchStream{
		ctx:   nil,
		recvQ: make(chan *streamingpb.WatchWALReplicaStateResponse, 1),
	}
	stream.recvQ <- &streamingpb.WatchWALReplicaStateResponse{
		Response: &streamingpb.WatchWALReplicaStateResponse_Snapshot{Snapshot: &streamingpb.WALReplicaState{}},
	}
	defer mockey.Mock((*WALReplicaClient).Watch).To(
		func(_ *WALReplicaClient, ctx context.Context, _ *types.PChannelInfoAssigned, _ int64) (streamingpb.StreamingNodeWALReplicaService_WatchWALReplicaStateClient, error) {
			stream.ctx = ctx
			return stream, nil
		},
	).Build().UnPatch()

	writer := &types.PChannelInfoAssigned{
		Channel: types.PChannelInfo{Name: pchannel, Term: 1, WALReplicaID: 101},
		Node:    types.StreamingNodeInfo{ServerID: 11},
	}
	snapSeen := make(chan struct{})
	var disconnected int64
	done := make(chan error, 1)
	go func() {
		done <- client.followWriter(t.Context(), writer, 202, ReplicaWatchHandler{
			Apply: func(context.Context, int64, *streamingpb.WALReplicaState, bool) error {
				close(snapSeen)
				return nil
			},
			NextReport: func(ctx context.Context) (*streamingpb.WatchWALReplicaStateRequest, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
			PersistedTimeTick: func(int64, *streamingpb.WALReplicaPersistedTimeTick) {},
			Disconnected:      func(term int64) { disconnected = term },
		}, func() {})
	}()

	<-snapSeen
	// Evict Writer 1's session completely without any successor advertising term 2.
	res.Set(resolver.VersionedState{})
	require.ErrorIs(t, <-done, context.Canceled)
	require.EqualValues(t, 1, disconnected)
}

func TestWatchRejectsProbeRepliesOutsideSnapshotProtocol(t *testing.T) {
	client := &WALReplicaClient{}
	writer := &types.PChannelInfoAssigned{Channel: types.PChannelInfo{Name: "p", Term: 7}}
	snapshot := &streamingpb.WatchWALReplicaStateResponse{Response: &streamingpb.WatchWALReplicaStateResponse_Snapshot{Snapshot: &streamingpb.WALReplicaState{}}}
	reply := &streamingpb.WatchWALReplicaStateResponse{Response: &streamingpb.WatchWALReplicaStateResponse_PersistedTimeTick{PersistedTimeTick: &streamingpb.WALReplicaPersistedTimeTick{ProbeSeq: 1}}}
	for _, frames := range [][]*streamingpb.WatchWALReplicaStateResponse{nil, {reply}, {snapshot, snapshot}} {
		stream := &fakeReplicaWatchStream{ctx: t.Context(), recvQ: make(chan *streamingpb.WatchWALReplicaStateResponse, len(frames))}
		for _, frame := range frames {
			stream.recvQ <- frame
		}
		close(stream.recvQ)
		patch := mockey.Mock((*WALReplicaClient).Watch).Return(stream, nil).Build()
		disconnected := false
		err := client.followWriter(t.Context(), writer, 2, ReplicaWatchHandler{
			Apply: func(context.Context, int64, *streamingpb.WALReplicaState, bool) error { return nil },
			NextReport: func(ctx context.Context) (*streamingpb.WatchWALReplicaStateRequest, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
			Disconnected: func(int64) { disconnected = true },
		}, func() {})
		patch.UnPatch()
		require.Error(t, err)
		require.True(t, disconnected)
	}
}
