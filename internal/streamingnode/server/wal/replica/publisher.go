package replica

import (
	"context"
	"io"
	"maps"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// Publisher lives for one writer term. It keeps one immutable signal per
// active View. A slow reader retains at most its preceding snapshot, including
// keys it may need to retire, without retaining the intervening event history.
type Publisher struct {
	queryMVCC      *mvcc.QueryMVCCManager
	topology       *streamingpb.WALReplicaTopology
	members        map[int64]bool
	confirmed      bool
	reportChanged  chan struct{}
	cleanupChanged chan struct{}

	// Confirm runs under the WAL append locks and must never wait for a
	// catalog commit under mu. Only mu -> emptyMu nesting is permitted.
	emptyMu        sync.Mutex
	emptyConfirmed bool
	emptyAfter     uint64
	emptyThrough   uint64
	emptyChanged   chan struct{} // nil without subscribers

	mu            sync.Mutex
	viewRevision  uint64
	checkpoint    *streamingpb.WALCheckpoint
	views         map[qviews.QueryViewKey]*viewpb.QueryViewOfShard
	subscriptions map[int64]*Subscription
	changed       chan struct{}
	closed        bool
}

func NewPublisher(checkpoint *streamingpb.WALCheckpoint) *Publisher {
	p := &Publisher{
		members:        make(map[int64]bool),
		subscriptions:  make(map[int64]*Subscription),
		views:          make(map[qviews.QueryViewKey]*viewpb.QueryViewOfShard),
		changed:        make(chan struct{}),
		reportChanged:  make(chan struct{}),
		cleanupChanged: make(chan struct{}, 1),
	}
	p.PublishCheckpoint(checkpoint)
	return p
}

// SetQueryMVCC binds the recovered writer before subscription admission.
func (p *Publisher) SetQueryMVCC(manager *mvcc.QueryMVCCManager) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.queryMVCC = manager
}

func (p *Publisher) notifyLocked() { close(p.changed); p.changed = make(chan struct{}) }

// PublishEmptyRange coalesces confirmations without refreshing the MVCC seed.
func (p *Publisher) PublishEmptyRange(after, through uint64) {
	p.emptyMu.Lock()
	defer p.emptyMu.Unlock()
	if !p.emptyConfirmed || p.emptyChanged == nil || (through <= p.emptyThrough && after <= p.emptyAfter) {
		return
	}
	p.emptyAfter, p.emptyThrough = after, through
	close(p.emptyChanged)
	p.emptyChanged = make(chan struct{})
}

func (p *Publisher) PublishCheckpoint(cp *streamingpb.WALCheckpoint) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || cp == nil || (p.checkpoint != nil && cp.TimeTick <= p.checkpoint.TimeTick) {
		return
	}
	p.checkpoint = &streamingpb.WALCheckpoint{TimeTick: cp.TimeTick, MessageId: cp.MessageId}
	p.notifyLocked()
}

func viewWithState(view *viewpb.QueryViewOfShard, state viewpb.QueryViewState) *viewpb.QueryViewOfShard {
	next := proto.CloneOf(view)
	next.Meta.State = state
	return next
}

func (p *Publisher) PublishView(view *viewpb.QueryViewOfShard, state viewpb.QueryViewState) {
	key := qviews.QueryViewKey{ShardID: qviews.NewShardIDFromQVMeta(view.Meta), QueryViewVersion: qviews.FromProtoQueryViewVersion(view.Meta.Version)}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	if state == viewpb.QueryViewState_QueryViewStateDropped {
		delete(p.views, key)
		for _, sub := range p.subscriptions {
			delete(sub.reports, key)
		}
	} else {
		// A repeated Down may strengthen preempt_serving_lease. Publish a new
		// definition even when the target state has not changed.
		p.views[key] = viewWithState(view, state)
	}
	p.viewRevision++
	p.notifyLocked()
}

// Subscribe replaces any older stream from this replica. The first response and
// registration have one linearization point under the writer's lock.
func (p *Publisher) Subscribe(id int64) (*Subscription, *streamingpb.WALReplicaState, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || !p.members[id] {
		return nil, nil, io.EOF
	}
	if old := p.subscriptions[id]; old != nil {
		p.removeSubscriptionLocked(old)
	}
	// Attach before sampling so a concurrent confirmation is either in the
	// snapshot or delivered to Next. No listener is needed without readers.
	if len(p.subscriptions) == 0 {
		p.emptyMu.Lock()
		p.emptyChanged = make(chan struct{})
		p.emptyMu.Unlock()
		if p.queryMVCC != nil {
			p.queryMVCC.SetEmptyRangeListener(p.PublishEmptyRange)
			// Merge the seed just like a notification: a newer callback may
			// already have advanced the interval since EmptyRange returned.
			p.PublishEmptyRange(p.queryMVCC.EmptyRange())
		}
	}
	s := &Subscription{publisher: p, id: id, done: make(chan struct{}), reports: make(map[qviews.QueryViewKey]viewpb.QueryViewState)}
	p.subscriptions[id] = s
	p.notifyReportsLocked()
	snapshot, _ := s.diffLocked()
	return s, snapshot, nil
}

type Subscription struct {
	publisher     *Publisher
	id            int64
	done          chan struct{}
	previous      map[qviews.QueryViewKey]*viewpb.QueryViewOfShard
	viewRevision  uint64
	checkpoint    *streamingpb.WALCheckpoint
	floor         uint64
	floorReported bool
	reports       map[qviews.QueryViewKey]viewpb.QueryViewState

	sentEmptyAfter   uint64
	sentEmptyThrough uint64
}

func (s *Subscription) diffLocked() (*streamingpb.WALReplicaState, <-chan struct{}) {
	p := s.publisher
	change := &streamingpb.WALReplicaState{}
	if p.queryMVCC != nil && (s.previous == nil || p.checkpoint != s.checkpoint) {
		change.MvccThrough, change.VchannelMvcc = p.queryMVCC.SnapshotAll()
	}
	if p.checkpoint != s.checkpoint {
		change.Checkpoint = p.checkpoint
		s.checkpoint = p.checkpoint
	}
	// Sample the revision with its interval to avoid losing a wakeup.
	p.emptyMu.Lock()
	emptyChanged := p.emptyChanged
	if p.emptyConfirmed && p.emptyThrough != 0 && (s.sentEmptyAfter != p.emptyAfter || s.sentEmptyThrough != p.emptyThrough) {
		change.EmptyAfter, change.EmptyThrough = p.emptyAfter, p.emptyThrough
		s.sentEmptyAfter, s.sentEmptyThrough = p.emptyAfter, p.emptyThrough
	}
	p.emptyMu.Unlock()
	// Heartbeats must not scan and clone every active view.
	if s.previous != nil && s.viewRevision == p.viewRevision {
		return change, emptyChanged
	}
	s.viewRevision = p.viewRevision
	for key, signal := range p.views {
		if s.previous[key] != signal {
			change.QueryViews = append(change.QueryViews, signal)
		}
	}
	for key, signal := range s.previous {
		if p.views[key] == nil {
			change.QueryViews = append(change.QueryViews, viewWithState(signal, viewpb.QueryViewState_QueryViewStateDropped))
		}
	}
	s.previous = maps.Clone(p.views)
	return change, emptyChanged
}

func (s *Subscription) Next(ctx context.Context) (*streamingpb.WALReplicaState, error) {
	p := s.publisher
	for {
		p.mu.Lock()
		if p.subscriptions[s.id] != s {
			p.mu.Unlock()
			return nil, io.EOF
		}
		changes, emptyChanged := s.diffLocked()
		changed := p.changed
		p.mu.Unlock()
		if changes.EmptyThrough != 0 || changes.Checkpoint != nil || len(changes.QueryViews) > 0 {
			return changes, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.done:
			return nil, io.EOF
		case <-changed:
		case <-emptyChanged:
		}
	}
}

func (s *Subscription) Report(report *streamingpb.WALQueryViewReport) {
	p := s.publisher
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.subscriptions[s.id] != s {
		return
	}
	key := qviews.QueryViewKey{ShardID: qviews.FromProtoShardID(report.View.Shard), QueryViewVersion: qviews.FromProtoQueryViewVersion(report.View.Version)}
	if p.views[key] != nil && s.reports[key] != report.LocalState {
		s.reports[key] = report.LocalState
		if sealSyncComplete(report.LocalState) {
			p.notifyCleanupLocked()
		}
		p.notifyReportsLocked()
	}
}

func sealSyncComplete(state viewpb.QueryViewState) bool {
	return state == viewpb.QueryViewState_QueryViewStateReady || state == viewpb.QueryViewState_QueryViewStateUp
}

// PendingSealVersion protects the entire catch-up range. Reports identify a
// ready view, but do not carry the previous covered version of a reused runtime.
func (p *Publisher) PendingSealVersion(vchannel string) (qviews.DataVersion, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.members) == 0 {
		return qviews.DataVersion{}, false
	}
	for key, view := range p.views {
		meta := view.Meta
		if key.ShardID.VChannel != vchannel || meta.RequiredStreamingVersion <= 0 ||
			(meta.State != viewpb.QueryViewState_QueryViewStatePreparing && meta.State != viewpb.QueryViewState_QueryViewStateUp) {
			continue
		}
		if !p.confirmed {
			return qviews.DataVersion{}, true
		}
		for id := range p.members {
			if sub := p.subscriptions[id]; sub == nil || !sealSyncComplete(sub.reports[key]) {
				return qviews.DataVersion{}, true
			}
		}
	}
	return qviews.DataVersion{}, false
}

func (s *Subscription) ReportFloor(floor uint64) {
	p := s.publisher
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.subscriptions[s.id] == s {
		if !s.floorReported {
			p.notifyCleanupLocked()
		}
		s.floor = max(s.floor, floor)
		s.floorReported = true
	}
}

// CleanupFloor returns the confirmed channel revision and the minimum prefix
// released by that membership. Revision zero suspends replica metadata GC.
func (p *Publisher) CleanupFloor(local uint64) (int64, uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || !p.confirmed {
		return 0, 0
	}
	for id := range p.members {
		s := p.subscriptions[id]
		if s == nil || !s.floorReported {
			return 0, 0
		}
		local = min(local, s.floor)
	}
	return p.topology.GetRevision(), local
}

func (s *Subscription) Close() {
	p := s.publisher
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.subscriptions[s.id] == s {
		p.removeSubscriptionLocked(s)
		p.notifyReportsLocked()
	}
}

func (p *Publisher) removeSubscriptionLocked(s *Subscription) {
	delete(p.subscriptions, s.id)
	close(s.done)
	if len(p.subscriptions) == 0 {
		if p.queryMVCC != nil {
			p.queryMVCC.SetEmptyRangeListener(nil)
		}
		p.emptyMu.Lock()
		p.emptyChanged = nil
		p.emptyMu.Unlock()
	}
}

func (p *Publisher) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for _, s := range p.subscriptions {
		p.removeSubscriptionLocked(s)
	}
	p.notifyReportsLocked()
	clear(p.views)
	p.checkpoint = nil
}

// SetMembers applies the current control connection's membership confirmation.
// Replacing the control connection clears confirmation until Coord rechecks it.
func (p *Publisher) SetMembers(topology *streamingpb.WALReplicaTopology, confirmed bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	clear(p.members)
	for _, member := range topology.GetMembers() {
		if member.WalReplicaId != topology.WriterReplicaId {
			p.members[member.WalReplicaId] = true
		}
	}
	for id, s := range p.subscriptions {
		if !p.members[id] {
			p.removeSubscriptionLocked(s)
		}
	}
	if confirmed && (!p.confirmed || topology.GetRevision() != p.topology.GetRevision()) {
		p.notifyCleanupLocked()
	}
	p.emptyMu.Lock()
	p.emptyConfirmed = confirmed
	if !confirmed {
		p.emptyAfter, p.emptyThrough = 0, 0
	}
	p.emptyMu.Unlock()
	if confirmed && !p.confirmed && len(p.subscriptions) > 0 && p.queryMVCC != nil {
		// Confirm drops the manager lock before calling PublishEmptyRange.
		p.PublishEmptyRange(p.queryMVCC.EmptyRange())
	}
	p.topology = topology
	p.confirmed = confirmed
	p.notifyReportsLocked()
}

func (p *Publisher) CleanupChanged() <-chan struct{} { return p.cleanupChanged }

func (p *Publisher) notifyCleanupLocked() {
	select {
	case p.cleanupChanged <- struct{}{}:
	default:
	}
}

func (p *Publisher) notifyReportsLocked() {
	close(p.reportChanged)
	p.reportChanged = make(chan struct{})
}

// WaitReports waits for acknowledgements on the current streams. Losing a
// stream withdraws its earlier report until a replacement reports again.
func (p *Publisher) WaitReports(ctx context.Context, key qviews.QueryViewKey, want viewpb.QueryViewState) error {
	return p.WithReports(ctx, key, want, nil)
}

// WithReports serializes the conditional catalog transaction with changes in
// membership and reports on the currently connected streams.
func (p *Publisher) WithReports(ctx context.Context, key qviews.QueryViewKey, want viewpb.QueryViewState, commit func(*streamingpb.WALReplicaTopology) error) error {
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return io.EOF
		}
		ready := p.confirmed
		for id := range p.members {
			s := p.subscriptions[id]
			if s == nil {
				ready = false
				break
			}
			report := s.reports[key]
			matches := report == want || (want == viewpb.QueryViewState_QueryViewStateDown && report == viewpb.QueryViewState_QueryViewStateDropped) || (want == viewpb.QueryViewState_QueryViewStateReady && report == viewpb.QueryViewState_QueryViewStateUp)
			if !matches {
				ready = false
				break
			}
		}
		changed := p.reportChanged
		if ready {
			err := ctx.Err()
			if err == nil && commit != nil {
				err = commit(p.topology)
			}
			p.mu.Unlock()
			return err
		}
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}
