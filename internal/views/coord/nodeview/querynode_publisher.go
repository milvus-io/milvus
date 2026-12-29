package nodeview

import (
	"context"
	"maps"
	"sync"

	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Both sources must synchronously replay and serialize committed updates with
// registration. Callbacks run at the source commit point, never as a pull worker.
// Discovery can fail or be canceled before its initial state is available.
type QueryNodeStatePublisher interface {
	RegisterQueryNodeListener(context.Context, func(*qnmanager.NodeSnapshot)) (func(), error)
}
type ResourceGroupStatePublisher interface {
	RegisterResourceGroupListener(func(map[string][]int64)) func()
}

type nodeFacts struct {
	label    string
	stopping bool
	down     bool
}

// QueryNodePublisher joins node facts with RG assignments on publication.
// A session label has precedence; overlapping RG bindings choose the smallest
// name. Cache subscribers only read results.
type QueryNodePublisher struct {
	mu                   sync.Mutex
	facts                map[int64]nodeFacts
	lastDiscoveryVersion typeutil.Version
	groupBindings        map[int64]string
	snapshot             *api.NodeSnapshot
	listeners            map[uint64]cache.NodeListener
	nextListener         uint64
	unsubscribe          []func()
}

func newQueryNodePublisher() *QueryNodePublisher {
	return &QueryNodePublisher{
		snapshot:  &api.NodeSnapshot{Nodes: make(map[int64]*api.NodeInfo)},
		listeners: make(map[uint64]cache.NodeListener),
	}
}

func NewQueryNodePublisher(ctx context.Context, nodes QueryNodeStatePublisher, groups ResourceGroupStatePublisher) (*QueryNodePublisher, error) {
	p := newQueryNodePublisher()
	p.unsubscribe = append(p.unsubscribe, groups.RegisterResourceGroupListener(p.onGroups))
	stop, err := nodes.RegisterQueryNodeListener(ctx, p.onNodes)
	if err != nil {
		p.Close()
		return nil, err
	}
	p.unsubscribe = append(p.unsubscribe, stop)
	return p, nil
}

func (p *QueryNodePublisher) Close() {
	for _, unsubscribe := range p.unsubscribe {
		unsubscribe()
	}
}

// Snapshot returns the current immutable topology.
func (p *QueryNodePublisher) Snapshot() *api.NodeSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.snapshot
}

// RegisterNodeListener synchronously replays the baseline, including an empty
// cluster. Listeners run under the publication lock and must not re-enter p.
func (p *QueryNodePublisher) RegisterNodeListener(listener cache.NodeListener) func() {
	p.mu.Lock()
	p.nextListener++
	id := p.nextListener
	p.listeners[id] = listener
	listener(nil, p.snapshot)
	p.mu.Unlock()
	return func() { p.mu.Lock(); delete(p.listeners, id); p.mu.Unlock() }
}

func (p *QueryNodePublisher) onNodes(snap *qnmanager.NodeSnapshot) {
	if snap == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lastDiscoveryVersion != nil && snap.Version != nil && p.lastDiscoveryVersion.GT(snap.Version) {
		return
	}
	p.lastDiscoveryVersion = snap.Version
	facts := make(map[int64]nodeFacts, len(snap.Nodes))
	for id, info := range snap.Nodes {
		facts[id] = nodeFacts{
			label:    info.ServerLabels[sessionutil.LabelResourceGroup],
			stopping: info.Stopping,
			down:     p.facts[id].down,
		}
	}
	p.facts = facts
	p.publishLocked()
}

// PublishNodeDown invalidates a known session before QueryCoord removes its
// resource group membership. Resolver removal clears the invalidation.
func (p *QueryNodePublisher) PublishNodeDown(id int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	facts, exists := p.facts[id]
	if !exists || facts.down {
		return
	}
	facts.down = true
	p.facts[id] = facts
	p.publishLocked()
}

func (p *QueryNodePublisher) onGroups(groups map[string][]int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	bindings := make(map[int64]string)
	for name, ids := range groups {
		for _, id := range ids {
			if old, ok := bindings[id]; !ok || name < old {
				bindings[id] = name
			}
		}
	}
	p.groupBindings = bindings
	p.publishLocked()
}

func (p *QueryNodePublisher) publishLocked() {
	prev := p.snapshot
	nodes := make(map[int64]*api.NodeInfo, len(p.facts))
	for id, facts := range p.facts {
		if facts.down {
			continue
		}
		rg := facts.label
		if rg == "" {
			rg = p.groupBindings[id]
		}
		// An unassigned worker can still serve an existing UpView.
		candidate := api.NodeInfo{NodeID: id, Alive: true, Stopping: facts.stopping, ResourceGroup: rg}
		if old := prev.Nodes[id]; old != nil && *old == candidate {
			nodes[id] = old
		} else {
			nodes[id] = &candidate
		}
	}
	// All equal entries share pointers, so pointer equality suffices here.
	if maps.Equal(prev.Nodes, nodes) {
		return
	}
	next := &api.NodeSnapshot{Version: prev.Version + 1, Nodes: nodes}
	p.snapshot = next
	for _, listener := range p.listeners {
		listener(prev, next)
	}
}
