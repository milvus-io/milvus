package topology

import (
	"context"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

// A legacy registration can keep a migrated writer or drain it, never open one.
// All state is private to the registration's reconciliation goroutine.
type legacySyncPeer struct {
	node        types.StreamingNodeInfo
	owned       map[string]int64
	removedTerm map[string]int64 // durable writer terms, not RPC terms
	lastAttempt int64
}

func (l *legacySyncPeer) run(ctx context.Context, p *Peers, peer *syncPeer) {
	const initial = 200 * time.Millisecond
	delay := initial
	var retry <-chan time.Time
	var req *streamingpb.SyncWALReplicasRequest
	for {
		select {
		case <-ctx.Done():
			return
		case req = <-peer.send:
			delay = initial
		case <-retry:
		}
		if report := l.reconcile(ctx, p, req); report != nil {
			p.publish(l.node.ServerID, peer, report)
			retry = nil
		} else {
			retry = time.After(delay)
			delay = min(time.Second, 2*delay)
		}
	}
}

func (l *legacySyncPeer) reconcile(ctx context.Context, p *Peers, req *streamingpb.SyncWALReplicasRequest) *streamingpb.SyncWALReplicasResponse {
	report := &streamingpb.SyncWALReplicasResponse{}
	complete := true
	for _, t := range req.Topologies {
		report.ObservedRevision = max(report.ObservedRevision, t.Revision)
		name, term := t.Pchannel, t.WriterTerm
		if writerNodeID(t) == l.node.ServerID {
			l.owned[name] = max(l.owned[name], term)
			report.Replicas = append(report.Replicas, &streamingpb.LocalWALReplica{
				Pchannel: name, WalReplicaId: t.WriterReplicaId, State: streamingpb.LocalWALReplica_RW, WriterTerm: proto.Int64(term),
			})
			continue
		}
		// An empty grant survives Coord restart, while the local ownership map does not.
		if term <= l.removedTerm[name] || (len(t.Members) > 0 && l.owned[name] == 0) {
			continue
		}
		if err := l.drain(ctx, p, name, term); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			// Even ErrNotAlive can reflect picker lag. Only a session deletion
			// removes this registration from the controller's inventory barrier.
			mlog.Warn(ctx, "failed to drain legacy WAL", mlog.Int64("nodeID", l.node.ServerID), mlog.String("pchannel", name), mlog.Err(err))
			complete = false
			continue
		}
		l.removedTerm[name] = term
		delete(l.owned, name)
	}
	if !complete {
		return nil
	}
	return report
}

func (l *legacySyncPeer) drain(ctx context.Context, p *Peers, name string, term int64) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	id, err := p.allocate(ctx)
	if err != nil {
		return err
	}
	// 3.0 can skip a repeated expected state while Close is still running.
	// A fresh allocator ID on every attempt (including after restart) makes
	// Remove wait for the serialized lifetime. Never persist this RPC term.
	l.lastAttempt = max(l.lastAttempt+1, term, int64(id))
	return p.remove(ctx, types.PChannelInfoAssigned{
		Channel: types.PChannelInfo{Name: name, Term: l.lastAttempt, AccessMode: types.AccessModeRW},
		Node:    l.node,
	})
}
