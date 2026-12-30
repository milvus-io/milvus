package replica

import (
	"context"
	"io"
	"maps"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// Publisher lives for one writer term. It keeps one immutable signal per
// active View. A slow reader retains at most its preceding snapshot, including
// keys it may need to retire, without retaining the intervening event history.
type Publisher struct {
	// Serialize catalog writes without blocking membership or watch updates.
	// Never wait for commitLock while holding mu.
	commitLock chan struct{}

	selfReplicaID  int64
	sampleTimeTick func() (uint64, uint64)
	mergeAccess    func(qviews.ShardID, uint64)
	topology       *streamingpb.WALReplicaTopology
	members        map[int64]bool
	confirmed      bool
	reportChanged  chan struct{}
	cleanupChanged chan struct{}

	mu            sync.Mutex
	viewRevision  uint64
	checkpoint    *streamingpb.WALCheckpoint
	views         map[qviews.QueryViewKey]*viewpb.QueryViewOfShard
	subscriptions map[int64]*Subscription
	changed       chan struct{}
	closed        bool
}

type PublisherOption func(*Publisher)

// WithSelfReplicaID identifies the serving writer even when the topology
// already names its successor.
func WithSelfReplicaID(id int64) PublisherOption {
	return func(p *Publisher) { p.selfReplicaID = id }
}

func NewPublisher(checkpoint *streamingpb.WALCheckpoint, opts ...PublisherOption) *Publisher {
	p := &Publisher{
		commitLock:     make(chan struct{}, 1),
		members:        make(map[int64]bool),
		subscriptions:  make(map[int64]*Subscription),
		views:          make(map[qviews.QueryViewKey]*viewpb.QueryViewOfShard),
		changed:        make(chan struct{}),
		reportChanged:  make(chan struct{}),
		cleanupChanged: make(chan struct{}, 1),
	}
	for _, opt := range opts {
		opt(p)
	}
	p.PublishCheckpoint(checkpoint)
	return p
}

// SetReplicaHooks binds the recovered writer before watch admission.
func (p *Publisher) SetReplicaHooks(sample func() (uint64, uint64), merge func(qviews.ShardID, uint64)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sampleTimeTick, p.mergeAccess = sample, merge
}

// ReplicaTimeTick samples MVCC outside the publisher lock.
func (p *Publisher) ReplicaTimeTick() (persisted, confirmed uint64, ok bool) {
	p.mu.Lock()
	sample := p.sampleTimeTick
	enabled := !p.closed && p.confirmed && sample != nil
	p.mu.Unlock()
	if !enabled {
		return 0, 0, false
	}
	persisted, confirmed = sample()
	return persisted, confirmed, confirmed > 0
}

// ReportShardAccess accepts feedback only from the current subscription.
func (s *Subscription) ReportShardAccess(report *streamingpb.WALReplicaShardAccessReport) {
	p := s.publisher
	p.mu.Lock()
	active, merge := p.subscriptions[s.id] == s, p.mergeAccess
	p.mu.Unlock()
	if !active || merge == nil {
		return
	}
	for _, access := range report.GetShardAccess() {
		merge(qviews.ShardID{ReplicaID: access.GetReplicaId(), VChannel: access.GetVchannel()}, access.GetRequestCount())
	}
}

func (p *Publisher) notifyLocked() { close(p.changed); p.changed = make(chan struct{}) }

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
	s := &Subscription{publisher: p, id: id, done: make(chan struct{}), reports: make(map[qviews.QueryViewKey]viewpb.QueryViewState)}
	p.subscriptions[id] = s
	p.notifyReportsLocked()
	snapshot := s.diffLocked()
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
}

func (s *Subscription) diffLocked() *streamingpb.WALReplicaState {
	p := s.publisher
	change := &streamingpb.WALReplicaState{}
	if p.checkpoint != s.checkpoint {
		change.Checkpoint = p.checkpoint
		s.checkpoint = p.checkpoint
	}
	if s.previous != nil && s.viewRevision == p.viewRevision {
		return change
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
	return change
}

func (s *Subscription) Next(ctx context.Context) (*streamingpb.WALReplicaState, error) {
	p := s.publisher
	for {
		p.mu.Lock()
		if p.subscriptions[s.id] != s {
			p.mu.Unlock()
			return nil, io.EOF
		}
		changes := s.diffLocked()
		changed := p.changed
		p.mu.Unlock()
		if changes.Checkpoint != nil || len(changes.QueryViews) > 0 {
			return changes, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.done:
			return nil, io.EOF
		case <-changed:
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
	self := p.selfReplicaID
	if self == 0 {
		self = topology.GetWriterReplicaId()
	}
	for _, member := range topology.GetMembers() {
		if member.WalReplicaId != self {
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

// WaitReports bounds the time spent collecting acknowledgements for Coord.
func (p *Publisher) WaitReports(ctx context.Context, key qviews.QueryViewKey, want viewpb.QueryViewState, deadline time.Time) error {
	return p.WithReports(ctx, key, want, deadline, nil)
}

// WithReports can skip lagging reports but a catalog commit always needs a
// confirmed topology. The catalog compares that snapshot and the writer term.
func (p *Publisher) WithReports(ctx context.Context, key qviews.QueryViewKey, want viewpb.QueryViewState, deadline time.Time, commit func(*streamingpb.WALReplicaTopology) error) error {
	var timeout <-chan time.Time
	if remaining := time.Until(deadline); remaining > 0 {
		timer := time.NewTimer(remaining)
		defer timer.Stop()
		timeout = timer.C
	}
	checkReportsLocked := func() (lagging []int64, proceed bool) {
		expired := timeout == nil || !time.Now().Before(deadline)
		for id := range p.members {
			sub := p.subscriptions[id]
			if sub == nil || !matchesReport(sub.reports[key], want) {
				lagging = append(lagging, id)
				if !expired {
					break
				}
			}
		}
		ready := p.confirmed && len(lagging) == 0
		return lagging, ready || (expired && (commit == nil || p.confirmed))
	}
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return io.EOF
		}
		lagging, proceed := checkReportsLocked()
		changed := p.reportChanged
		p.mu.Unlock()
		if !proceed {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-changed:
			case <-timeout:
				timeout = nil
			}
			continue
		}

		var topology *streamingpb.WALReplicaTopology
		if commit != nil {
			select {
			case p.commitLock <- struct{}{}:
			case <-ctx.Done():
				return ctx.Err()
			}
			// A member may have joined or reconnected while this commit queued.
			p.mu.Lock()
			if p.closed {
				p.mu.Unlock()
				<-p.commitLock
				return io.EOF
			}
			lagging, proceed = checkReportsLocked()
			topology = p.topology
			p.mu.Unlock()
			if !proceed {
				<-p.commitLock
				continue
			}
			defer func() { <-p.commitLock }()
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(lagging) > 0 {
			mlog.RatedWarn(ctx, 1, "WAL replica QueryView sync timed out", mlog.String("view", key.String()), mlog.String("target", want.String()), mlog.Int64s("laggingReplicaIDs", lagging))
		}
		if commit == nil {
			return nil
		}
		return commit(topology)
	}
}

func matchesReport(report, want viewpb.QueryViewState) bool {
	return report == want ||
		(want == viewpb.QueryViewState_QueryViewStateDown && report == viewpb.QueryViewState_QueryViewStateDropped) ||
		(want == viewpb.QueryViewState_QueryViewStateReady && report == viewpb.QueryViewState_QueryViewStateUp)
}
