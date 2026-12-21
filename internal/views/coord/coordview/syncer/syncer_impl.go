package syncer

import (
	"context"
	"slices"
	"sync"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

var (
	_ ReliableSyncer = (*reliableSyncer)(nil)

	// ErrSyncerClosed is returned when SyncViews is called on a closed ReliableSyncer.
	ErrSyncerClosed = errors.New("reliable syncer is closed")
)

type reliableSyncer struct {
	client          ViewSyncClient
	feedbackHandler ViewFeedbackHandler

	mu               sync.Mutex
	resumableSyncers map[qviews.WorkNodeKey]*resumableSyncer
	closed           bool

	ctx    context.Context
	cancel context.CancelFunc

	closeOnce sync.Once
	drainWG   sync.WaitGroup
}

// NewReliableSyncer creates a new ReliableSyncer.
func NewReliableSyncer(client ViewSyncClient, feedbackHandler ViewFeedbackHandler, pchannels []string) ReliableSyncer {
	ctx, cancel := context.WithCancel(context.Background())
	s := &reliableSyncer{
		client:           client,
		feedbackHandler:  feedbackHandler,
		resumableSyncers: make(map[qviews.WorkNodeKey]*resumableSyncer),
		ctx:              ctx,
		cancel:           cancel,
	}
	// Seed all known PChannels, including those temporarily without an owner.
	// SyncViews adds targets introduced after this snapshot.
	for _, pchannel := range pchannels {
		node := qviews.StreamingNode{PChannel: pchannel}
		if s.resumableSyncers[node.Key()] == nil {
			s.resumableSyncers[node.Key()] = newResumableSyncer(s.ctx, node, s.client, s.feedbackHandler)
		}
	}
	changes := client.NodeChanges()
	s.drainWG.Go(func() {
		for changes.Wait(ctx) == nil {
			s.drainRemovedNodes()
		}
	})
	return s
}

func (s *reliableSyncer) SyncViews(ctx context.Context, group SyncGroup) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	for nodeKey, views := range group.ViewsByNode {
		closed, lostViews := s.syncViewsToNode(ctx, nodeKey, views)
		if closed {
			return ErrSyncerClosed
		}
		if len(lostViews) > 0 {
			// The work was registered under s.mu before Close can start waiting.
			go func() {
				defer s.drainWG.Done()
				notifyQueryNodeLostViews(lostViews)
			}()
		}
	}
	return nil
}

func notifyQueryNodeLostViews(views []SyncView) {
	for _, sv := range views {
		notifyQueryNodeLost(sv)
	}
}

func notifyQueryNodeLost(sv SyncView) {
	if sv.OnQueryNodeLost == nil {
		return
	}
	qn, ok := sv.View.WorkNode().(qviews.QueryNode)
	if !ok {
		return
	}
	sv.OnQueryNodeLost(qn)
}

// syncViewsToNode enqueues views to a pending or routable node under reliableSyncer.mu.
// The enqueue is in the same critical section as node liveness check and syncer
// lookup/creation, so node-change drain cannot miss views accepted by SyncViews.
// Returns closed=true if ReliableSyncer is closed. Returns lostViews when the
// node is confirmed lost. The caller notifies outside s.mu.
func (s *reliableSyncer) syncViewsToNode(ctx context.Context, nodeKey qviews.WorkNodeKey, views []SyncView) (closed bool, lostViews []SyncView) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return true, nil
	}
	if rs, ok := s.resumableSyncers[nodeKey]; ok {
		rs.Sync(views)
		return false, nil
	}
	if len(views) == 0 {
		return false, nil
	}
	node := views[0].View.WorkNode()

	// No I/O or upstream lock here. The stream loop can wait for a route
	// while recovery and the flush scheduler continue to accept work.
	if s.client.IsNodeLost(node) {
		s.drainWG.Add(1)
		return false, slices.Clone(views)
	}

	mlog.Info(ctx, "ReliableSyncer: node discovered on demand, creating ResumableSyncer",
		mlog.String("node", nodeKey))
	rs := newResumableSyncer(s.ctx, node, s.client, s.feedbackHandler)
	s.resumableSyncers[nodeKey] = rs
	rs.Sync(views)
	return false, nil
}

func (s *reliableSyncer) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		syncers := s.resumableSyncers
		s.resumableSyncers = nil
		s.mu.Unlock()

		s.cancel()
		s.drainWG.Wait()
		for _, rs := range syncers {
			rs.Close()
		}
	})
	return nil
}

// Check and detach in one critical section with SyncViews. The local lookup is
// constant time per active syncer. Closing streams and callbacks can re-enter
// the registry, so they run after releasing the map lock.
func (s *reliableSyncer) drainRemovedNodes() {
	s.mu.Lock()
	var removed []*resumableSyncer
	for key, rs := range s.resumableSyncers {
		if s.client.IsNodeLost(rs.node) {
			delete(s.resumableSyncers, key)
			removed = append(removed, rs)
		}
	}
	s.mu.Unlock()

	for _, rs := range removed {
		mlog.Info(s.ctx, "ReliableSyncer: closing lost QueryNode stream", mlog.String("node", rs.node.Key()))
		rs.Close()
		rs.DrainPendingIfNodeLost()
	}
}
