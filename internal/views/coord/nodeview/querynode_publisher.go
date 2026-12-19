package nodeview

import (
	"context"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/blang/semver/v4"

	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Both sources synchronously replay and serialize committed updates with
// registration. Callbacks never read back from a source or wait for QC.
type QueryNodeStatePublisher interface {
	RegisterQueryNodeListener(context.Context, func(int64, *qnmanager.NodeInfo)) (func(), error)
}

type ResourceGroupStatePublisher interface {
	RegisterResourceGroupListener(func(map[string][]int64, map[int64]bool)) func()
}

// Session is an immutable QueryCoord decision about one registration.
// Superseded retains evidence of a still-present lease until its actual removal.
type Session struct {
	ServerID   int64
	LeaseID    int64
	Address    string
	Hostname   string
	Role       string
	Version    semver.Version
	Labels     map[string]string
	Worker     bool
	Stopping   bool
	Superseded bool
}

// Instance separates the QC session watermark from the local generation of
// this instance. A missing session is unknown until the first list arrives.
type Instance struct {
	Revision      int64
	Generation    uint64
	Session       *Session
	Routable      bool
	Suspended     bool
	ResourceGroup string
	stream        *streamRoute
}

// A stream follows a single matching session and resolver route. Administrative
// changes can advance Generation without interrupting an existing stream.
type streamRoute struct {
	ctx    context.Context
	cancel context.CancelFunc
}

func (i Instance) Lost() bool {
	return i.Revision != 0 && i.Session == nil
}

func (i Instance) workerInfo() *api.NodeInfo {
	if !i.Routable {
		return nil
	}
	return &api.NodeInfo{NodeID: i.Session.ServerID, Generation: i.Generation, Alive: true, Stopping: i.Session.Stopping, ResourceGroup: i.ResourceGroup}
}

type route struct {
	address string
	leaseID int64
}

// QueryNodePublisher joins QC sessions, committed RM updates and resolver routes.
// Balancing consumes committed placement updates. ViewSync reads the same local
// instances and follows route invalidation and confirmed absence independently.
type QueryNodePublisher struct {
	mu           sync.Mutex
	revision     atomic.Int64
	generation   uint64
	instances    typeutil.ConcurrentMap[int64, Instance]
	changes      *syncutil.VersionedNotifier
	closed       atomic.Bool
	pending      map[int64]*Session
	routes       map[int64]route
	suspended    map[int64]bool
	groups       map[string]map[int64]struct{}
	bindings     map[int64]map[string]struct{}
	listeners    map[uint64]api.NodeListener
	nextListener uint64
	unsubscribe  []func()
}

func newQueryNodePublisher() *QueryNodePublisher {
	return &QueryNodePublisher{
		changes:   syncutil.NewVersionedNotifier(),
		routes:    make(map[int64]route),
		suspended: make(map[int64]bool),
		groups:    make(map[string]map[int64]struct{}),
		bindings:  make(map[int64]map[string]struct{}),
		listeners: make(map[uint64]api.NodeListener),
	}
}

func NewQueryNodePublisher(ctx context.Context, nodes QueryNodeStatePublisher, groups ResourceGroupStatePublisher) (*QueryNodePublisher, error) {
	p := newQueryNodePublisher()
	p.unsubscribe = append(p.unsubscribe, groups.RegisterResourceGroupListener(p.onGroups))
	stop, err := nodes.RegisterQueryNodeListener(ctx, p.onNode)
	if err != nil {
		p.Close()
		return nil, err
	}
	p.unsubscribe = append(p.unsubscribe, stop)
	return p, nil
}

func (p *QueryNodePublisher) Close() {
	p.mu.Lock()
	if p.closed.Swap(true) {
		p.mu.Unlock()
		return
	}
	p.pending = nil
	p.listeners = nil
	p.instances.Range(func(_ int64, state Instance) bool {
		if state.stream != nil {
			state.stream.cancel()
		}
		return true
	})
	p.changes.NotifyAll()
	p.mu.Unlock()
	// Source callbacks also take p.mu. Unregister only after releasing it.
	for _, unsubscribe := range p.unsubscribe {
		unsubscribe()
	}
}

func (p *QueryNodePublisher) RegisterNodeListener(listener api.NodeListener) func() {
	p.mu.Lock()
	if p.closed.Load() {
		p.mu.Unlock()
		return func() {}
	}
	p.nextListener++
	id := p.nextListener
	p.listeners[id] = listener
	p.instances.Range(func(nodeID int64, state Instance) bool {
		if node := state.workerInfo(); node != nil {
			listener(nodeID, node)
		}
		return true
	})
	p.mu.Unlock()
	return func() { p.mu.Lock(); delete(p.listeners, id); p.mu.Unlock() }
}

// Lookup returns a detached snapshot. A lost ID needs no retained tombstone:
// the complete QC list and ordered stream prove absence at Revision.
func (p *QueryNodePublisher) Lookup(id int64) Instance {
	p.mu.Lock()
	defer p.mu.Unlock()
	state := p.instance(id)
	state.Revision = p.revision.Load()
	state.stream = nil
	if state.Session != nil {
		session := *state.Session
		session.Labels = maps.Clone(session.Labels)
		session.Version.Pre = slices.Clone(session.Version.Pre)
		session.Version.Build = slices.Clone(session.Version.Build)
		state.Session = &session
	}
	return state
}

func (p *QueryNodePublisher) instance(id int64) Instance {
	state, _ := p.instances.Get(id)
	return state
}

// Lost is safe under the syncer mutex. Read the initial watermark before
// checking membership so an in-progress first list cannot report a false loss.
func (p *QueryNodePublisher) Lost(id int64) bool {
	return p.revision.Load() != 0 && !p.instances.Contain(id)
}

// Changes coalesces local session and route publications. Waiting for changes
// never starts a discovery watch or acquires the publisher's writer lock.
func (p *QueryNodePublisher) Changes() *syncutil.VersionedListener {
	return p.changes.Listen(syncutil.VersionedListenAtLatest)
}

// WaitForRoute runs in the per-node stream loop, outside the syncer mutex.
// The result is canceled on route withdrawal, supersession or lease change.
func (p *QueryNodePublisher) WaitForRoute(ctx context.Context, id int64) (context.Context, error) {
	changes := p.Changes()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if p.closed.Load() {
			return nil, merr.WrapErrServiceUnavailableMsg("query node publisher closed")
		}
		if p.revision.Load() != 0 {
			state := p.instance(id)
			if state.Session == nil {
				return nil, merr.WrapErrServiceUnavailableMsg("query node %d no longer registered", id)
			}
			if state.stream != nil {
				return state.stream.ctx, nil
			}
		}
		if err := changes.Wait(ctx); err != nil {
			return nil, err
		}
	}
}

// BeginSessions withdraws obsolete instances before any RM removal. Changed
// sessions cannot reuse an earlier label filter decision while QC updates RM.
// Only the ordered QC consumer calls BeginSessions and FinishSessions.
func (p *QueryNodePublisher) BeginSessions(revision int64, changes map[int64]*Session) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed.Load() {
		return
	}
	p.pending = changes
	// Withdraw existing routes first. Map iteration order must never expose
	// two live workers at the same address, even between listener calls.
	for id, session := range changes {
		if p.instance(id).Routable {
			p.publishLocked(id, session)
		}
	}
	for id, session := range changes {
		if p.instance(id).Session != session {
			p.publishLocked(id, session)
		}
	}
	// The first empty list and deletion of an already unroutable registration
	// must wake cleanup even when neither produces a balance-cache update.
	if p.revision.Swap(revision) == 0 || len(changes) != 0 {
		p.changes.NotifyAll()
	}
}

// FinishSessions enables placement using the committed RM publications.
// No publisher lock is held during the intervening membership writes.
func (p *QueryNodePublisher) FinishSessions() {
	p.mu.Lock()
	defer p.mu.Unlock()
	changes := p.pending
	p.pending = nil
	for id, session := range changes {
		p.publishLocked(id, session)
	}
}

func (p *QueryNodePublisher) onNode(id int64, info *qnmanager.NodeInfo) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed.Load() {
		return
	}
	if info == nil || info.ServerID != id || info.Address == "" {
		delete(p.routes, id)
	} else {
		p.routes[id] = route{info.Address, info.LeaseID}
	}
	before := p.instance(id)
	p.publishLocked(id, before.Session)
	if before.stream != p.instance(id).stream {
		p.changes.NotifyAll()
	}
}

func (p *QueryNodePublisher) onGroups(groups map[string][]int64, suspended map[int64]bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed.Load() {
		return
	}
	affected := make(map[int64]struct{})
	for name, nodes := range groups {
		p.replaceGroupLocked(name, nodes, affected)
	}
	for id, paused := range suspended {
		if paused {
			p.suspended[id] = true
		} else {
			delete(p.suspended, id)
		}
		affected[id] = struct{}{}
	}
	for id := range affected {
		p.publishLocked(id, p.instance(id).Session)
	}
}

func (p *QueryNodePublisher) replaceGroupLocked(name string, nodes []int64, affected map[int64]struct{}) {
	for nodeID := range p.groups[name] {
		affected[nodeID] = struct{}{}
		delete(p.bindings[nodeID], name)
		if len(p.bindings[nodeID]) == 0 {
			delete(p.bindings, nodeID)
		}
	}
	delete(p.groups, name)
	if len(nodes) > 0 {
		p.groups[name] = make(map[int64]struct{}, len(nodes))
	}
	for _, nodeID := range nodes {
		affected[nodeID] = struct{}{}
		p.groups[name][nodeID] = struct{}{}
		if p.bindings[nodeID] == nil {
			p.bindings[nodeID] = make(map[string]struct{})
		}
		p.bindings[nodeID][name] = struct{}{}
	}
}

func (p *QueryNodePublisher) instanceLocked(id int64, session *Session) Instance {
	if session == nil {
		return Instance{}
	}
	state := Instance{Session: session, Suspended: p.suspended[id]}
	if !session.Worker || session.Superseded {
		return state
	}
	r, found := p.routes[id]
	state.Routable = found && r.address == session.Address && r.leaseID == session.LeaseID
	if _, pending := p.pending[id]; pending || state.Suspended || session.Stopping {
		return state
	}
	label := session.Labels[sessionutil.LabelResourceGroup]
	for name := range p.bindings[id] {
		if (label == "" || label == name) && (state.ResourceGroup == "" || name < state.ResourceGroup) {
			state.ResourceGroup = name
		}
	}
	return state
}

func (p *QueryNodePublisher) publishLocked(id int64, session *Session) {
	previous := p.instance(id)
	state := p.instanceLocked(id, session)
	state.Generation, state.stream = previous.Generation, previous.stream
	if state == previous {
		return
	}
	if state.stream != nil && (!state.Routable || previous.Session.Address != session.Address || previous.Session.LeaseID != session.LeaseID) {
		state.stream.cancel()
		state.stream = nil
	}
	if state.Routable && state.stream == nil {
		ctx, cancel := context.WithCancel(context.Background()) // #nosec G118 -- Route invalidation above or publisher Close cancels the stream.
		state.stream = &streamRoute{ctx: ctx, cancel: cancel}
	}
	if session == nil {
		p.instances.Remove(id)
	} else {
		p.generation++
		state.Generation = p.generation
		p.instances.Insert(id, state)
	}
	old, next := previous.workerInfo(), state.workerInfo()
	if (old == nil && next == nil) || (old != nil && next != nil && *old == *next) {
		return
	}
	for _, listener := range p.listeners {
		listener(id, next)
	}
}
