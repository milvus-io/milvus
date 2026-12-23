package manager

import (
	"context"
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
	case resp := <-s.recvQ:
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
				recvQ: make(chan *streamingpb.WatchWALReplicaStateResponse, 2),
				sent:  make(chan *streamingpb.WatchWALReplicaStateRequest, 2),
			}
			call := watchCalls.Add(1)
			if call == 1 {
				require.EqualValues(t, 1, target.Channel.Term)
				stream.recvQ <- &streamingpb.WatchWALReplicaStateResponse{
					Response: &streamingpb.WatchWALReplicaStateResponse_Snapshot{
						Snapshot: &streamingpb.WALReplicaState{EmptyAfter: 10, EmptyThrough: 20},
					},
				}
				stream.recvQ <- &streamingpb.WatchWALReplicaStateResponse{
					Response: &streamingpb.WatchWALReplicaStateResponse_Changes{
						Changes: &streamingpb.WALReplicaState{EmptyAfter: 10, EmptyThrough: 30},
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
						Snapshot: &streamingpb.WALReplicaState{MvccThrough: 40},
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
	term1ChangeSeen := make(chan struct{})
	term2SnapSeen := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		client.Follow(
			ctx,
			types.PChannelInfo{Name: pchannel, WALReplicaID: 202},
			func(_ context.Context, term int64, _ *streamingpb.WALReplicaState, snapshot bool) error {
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
			func(ctx context.Context) (*streamingpb.WatchWALReplicaStateRequest, error) {
				if reports.Add(1) == 1 {
					return &streamingpb.WatchWALReplicaStateRequest{}, nil
				}
				<-ctx.Done()
				return nil, ctx.Err()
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
}
