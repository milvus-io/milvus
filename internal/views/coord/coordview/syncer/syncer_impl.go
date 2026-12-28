package syncer

import (
	"context"
	"sync"
	"time"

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
	client             ViewSyncClient
	feedbackHandler    ViewFeedbackHandler
	resourceWatermarks ResourceWatermarksHandler

	mu               sync.Mutex
	resumableSyncers map[qviews.WorkNodeKey]*resumableSyncer
	closed           bool

	ctx    context.Context
	cancel context.CancelFunc

	nodeChanged chan struct{}
	drainWG     sync.WaitGroup
}

// NewReliableSyncer creates a new ReliableSyncer.
func NewReliableSyncer(client ViewSyncClient, feedbackHandler ViewFeedbackHandler, pchannels []string, options ...SyncerOption) ReliableSyncer {
	ctx, cancel := context.WithCancel(context.Background())
	s := &reliableSyncer{
		client:           client,
		feedbackHandler:  feedbackHandler,
		resumableSyncers: make(map[qviews.WorkNodeKey]*resumableSyncer),
		ctx:              ctx,
		cancel:           cancel,
		nodeChanged:      make(chan struct{}, 1),
	}
	for _, option := range options {
		option(s)
	}
	// Seed all known PChannels, including those temporarily without an owner.
	// SyncViews adds targets introduced after this snapshot.
	for _, pchannel := range pchannels {
		node := qviews.StreamingNode{PChannel: pchannel}
		if s.resumableSyncers[node.Key()] == nil {
			s.resumableSyncers[node.Key()] = newResumableSyncer(s.ctx, node, s.client, s.feedbackHandler, s.resourceWatermarks)
		}
	}
	// Queue removals that race with the watcher's initial QueryNodes snapshot.
	client.RegisterNodeChangedNotifier(s.notifyNodeChanged)
	s.drainWG.Add(1)
	go s.watchNodeChanged()
	return s
}

// notifyNodeChanged coalesces membership-change notifications without blocking
// the service-discovery watcher that invokes the registered callback.
func (s *reliableSyncer) notifyNodeChanged() {
	select {
	case s.nodeChanged <- struct{}{}:
	default:
	}
}

func (s *reliableSyncer) watchNodeChanged() {
	defer s.drainWG.Done()
	ticker := time.NewTicker(qviews.ViewFeedbackInterval)
	defer ticker.Stop()
	s.ensureQueryNodes()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			s.ensureQueryNodes()
		case <-s.nodeChanged:
			s.drainRemovedNodes()
			s.ensureQueryNodes()
		}
	}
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
			// Node not found — notify views immediately.
			go notifyQueryNodeLostViews(lostViews)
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

// syncViewsToNode enqueues views to a live node under reliableSyncer.mu.
// The enqueue is in the same critical section as node liveness check and syncer
// lookup/creation, so node-change drain cannot miss views accepted by SyncViews.
// Returns closed=true if ReliableSyncer is closed. Returns lostViews when the
// node is not alive; caller must notify outside s.mu.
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

	// IsNodeAlive is a service-discovery cache lookup. Keep it under s.mu so a
	// node-change drain cannot run between the alive check, syncer insertion, and
	// the initial pending enqueue.
	if !s.client.IsNodeAlive(ctx, node) {
		return false, append([]SyncView(nil), views...)
	}

	mlog.Info(ctx, "ReliableSyncer: node discovered on demand, creating ResumableSyncer",
		mlog.String("node", nodeKey))
	rs := newResumableSyncer(s.ctx, node, s.client, s.feedbackHandler, s.resourceWatermarks)
	s.resumableSyncers[nodeKey] = rs
	rs.Sync(views)
	return false, nil
}

func (s *reliableSyncer) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	s.cancel()
	s.drainWG.Wait()

	// Close all remaining ResumableSyncers (graceful shutdown, no drain).
	s.mu.Lock()
	syncers := s.resumableSyncers
	s.resumableSyncers = nil
	s.mu.Unlock()

	for _, rs := range syncers {
		rs.Close()
	}
	return nil
}

// drainRemovedNodes drains ResumableSyncers whose target nodes are no longer alive.
// SN targets remain alive across assignment gaps; only lost QNs are drained.
func (s *reliableSyncer) drainRemovedNodes() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	syncers := make(map[qviews.WorkNodeKey]*resumableSyncer, len(s.resumableSyncers))
	for nodeKey, rs := range s.resumableSyncers {
		syncers[nodeKey] = rs
	}
	s.mu.Unlock()

	// Find removed nodes — collect ResumableSyncers to close.
	var removed []removedNode
	for nodeKey, rs := range syncers {
		if !s.client.IsNodeAlive(s.ctx, rs.node) {
			removed = append(removed, removedNode{key: nodeKey, syncer: rs})
		}
	}
	if len(removed) == 0 {
		return
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	kept := removed[:0]
	for _, r := range removed {
		if s.resumableSyncers[r.key] == r.syncer {
			delete(s.resumableSyncers, r.key)
			kept = append(kept, r)
		}
	}
	removed = kept
	s.mu.Unlock()

	// Close removed ResumableSyncers and drain pending views (node lost).
	for _, r := range removed {
		mlog.Info(s.ctx, "ReliableSyncer: node removed, closing ResumableSyncer",
			mlog.String("node", r.key))
		r.syncer.Close()
		r.syncer.DrainPendingIfNodeLost()
	}
}

type removedNode struct {
	key    string
	syncer *resumableSyncer
}

// Idle QNs need a stream too, so they can advertise admission headroom before
// their first placement. Legacy/test clients may provide only on-demand sync.
func (s *reliableSyncer) ensureQueryNodes() {
	if s.resourceWatermarks == nil {
		return
	}
	lister, ok := s.client.(interface {
		QueryNodes(context.Context) ([]qviews.QueryNode, error)
	})
	if !ok {
		return
	}
	nodes, err := lister.QueryNodes(s.ctx)
	if err != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	for _, node := range nodes {
		if s.resumableSyncers[node.Key()] == nil && s.client.IsNodeAlive(s.ctx, node) {
			s.resumableSyncers[node.Key()] = newResumableSyncer(s.ctx, node, s.client, s.feedbackHandler, s.resourceWatermarks)
		}
	}
}
