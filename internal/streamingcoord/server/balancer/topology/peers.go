package topology

import (
	"context"
	"maps"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

// Peers owns one Sync stream per live registration. Network I/O on one node
// never holds the balance loop or delays the other nodes.
type Peers struct {
	mu       sync.Mutex
	wg       sync.WaitGroup
	streams  map[int64]*syncPeer
	reports  map[int64]*streamingpb.SyncWALReplicasResponse
	remove   func(context.Context, types.PChannelInfoAssigned) error
	allocate func(context.Context) (uint64, error)
	open     func(context.Context, int64) (streamingpb.StreamingNodeWALReplicaService_SyncWALReplicasClient, error)
	changed  chan struct{}
}
type syncPeer struct {
	legacy bool
	cancel context.CancelFunc
	send   chan *streamingpb.SyncWALReplicasRequest
}

func NewPeers(
	open func(context.Context, int64) (streamingpb.StreamingNodeWALReplicaService_SyncWALReplicasClient, error),
	remove func(context.Context, types.PChannelInfoAssigned) error,
	allocate func(context.Context) (uint64, error),
) *Peers {
	return &Peers{
		streams:  make(map[int64]*syncPeer),
		reports:  make(map[int64]*streamingpb.SyncWALReplicasResponse),
		open:     open,
		remove:   remove,
		allocate: allocate,
		changed:  make(chan struct{}, 1),
	}
}
func (p *Peers) Changed() <-chan struct{} { return p.changed }
func (p *Peers) Reports() map[int64]*streamingpb.SyncWALReplicasResponse {
	p.mu.Lock()
	defer p.mu.Unlock()
	return maps.Clone(p.reports)
}

func (p *Peers) notifyLocked() {
	select {
	case p.changed <- struct{}{}:
	default:
	}
}

func (p *Peers) Broadcast(ctx context.Context, live map[int64]*types.StreamingNodeInfoWithResourceGroup, legacy map[int64]bool, controller *Controller) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, peer := range p.streams {
		if live[id] == nil || peer.legacy != legacy[id] {
			peer.cancel()
			delete(p.streams, id)
			delete(p.reports, id)
		}
	}
	// Membership confirmation uses only reports on the current control streams.
	req := controller.Request(live, p.reports)
	if req == nil {
		return
	}
	for id, node := range live {
		peer := p.streams[id]
		if peer == nil {
			peerCtx, cancel := context.WithCancel(ctx)
			peer = &syncPeer{legacy: legacy[id], cancel: cancel, send: make(chan *streamingpb.SyncWALReplicasRequest, 1)}
			p.streams[id] = peer
			p.wg.Add(1)
			go func() {
				defer cancel()
				p.serve(peerCtx, node.StreamingNodeInfo, peer)
			}()
		}
		select {
		case <-peer.send:
		default:
		}
		peer.send <- req
	}
}

func (p *Peers) serve(ctx context.Context, node types.StreamingNodeInfo, peer *syncPeer) {
	id := node.ServerID
	defer p.wg.Done()
	defer func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.streams[id] == peer {
			delete(p.streams, id)
			if p.reports[id] != nil {
				delete(p.reports, id)
				p.notifyLocked()
			}
		}
	}()
	if peer.legacy {
		l := legacySyncPeer{node: node, owned: make(map[string]int64), removedTerm: make(map[string]int64)}
		l.run(ctx, p, peer)
		return
	}
	stream, err := p.open(ctx, id)
	if err != nil {
		return
	}
	sendDone := make(chan struct{})
	go func() {
		defer close(sendDone)
		defer peer.cancel()
		for {
			select {
			case <-ctx.Done():
				return
			case req := <-peer.send:
				if err := stream.Send(req); err != nil {
					return
				}
			}
		}
	}()
	defer func() { peer.cancel(); <-sendDone }()
	for {
		report, err := stream.Recv()
		if err != nil {
			if ctx.Err() == nil {
				mlog.Warn(ctx, "WAL replica control stream disconnected", mlog.Int64("nodeID", id), mlog.Err(err))
			}
			return
		}
		p.publish(id, peer, report)
	}
}

func (p *Peers) Close() {
	p.mu.Lock()
	for _, s := range p.streams {
		s.cancel()
	}
	p.mu.Unlock()
	p.wg.Wait()
}

func (p *Peers) publish(id int64, peer *syncPeer, report *streamingpb.SyncWALReplicasResponse) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.streams[id] == peer && !proto.Equal(p.reports[id], report) {
		p.reports[id] = report
		p.notifyLocked()
	}
}
