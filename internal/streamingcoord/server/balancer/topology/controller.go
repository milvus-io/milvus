package topology

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type Catalog interface {
	List(context.Context) (map[string]*streamingpb.WALReplicaTopology, error)
	Save(context.Context, *streamingpb.WALReplicaTopology, *streamingpb.WALReplicaTopology) error
}

// Controller is owned by the serialized balance loop. Desired records and RPC
// responses are immutable after publication. Each pass gets a new session view.
type Controller struct {
	catalog       Catalog
	allocate      func(context.Context) (uint64, error)
	desired       map[string]*streamingpb.WALReplicaTopology
	stale         bool
	retryAfter    map[string]time.Time
	retryTimer    <-chan time.Time
	retryAt       time.Time
	retryDelay    time.Duration
	retryRevision int64
}

func Recover(ctx context.Context, catalog Catalog, allocate func(context.Context) (uint64, error)) (*Controller, error) {
	desired, err := catalog.List(ctx)
	if err != nil {
		return nil, err
	}
	return &Controller{catalog: catalog, allocate: allocate, desired: desired, retryAfter: make(map[string]time.Time)}, nil
}

func (c *Controller) Channels() []string {
	return slices.Sorted(maps.Keys(c.desired))
}

func writerNodeID(t *streamingpb.WALReplicaTopology) int64 {
	for _, m := range t.Members {
		if m.WalReplicaId == t.WriterReplicaId {
			return m.NodeId
		}
	}
	return 0
}

// DesiredWriters returns persisted grants, including writers still opening.
func (c *Controller) DesiredWriters() map[string]int64 {
	writers := make(map[string]int64, len(c.desired))
	for name, t := range c.desired {
		if id := writerNodeID(t); id != 0 {
			writers[name] = id
		}
	}
	return writers
}

// Writers pairs durable placement targets with writers confirmed by their live
// Sync streams. A revision change on another PChannel preserves this grant.
func (c *Controller) Writers(live map[int64]*types.StreamingNodeInfoWithResourceGroup, reports map[int64]*streamingpb.SyncWALReplicasResponse) (targets map[string]int64, confirmed map[string]types.PChannelInfoAssigned) {
	targets = make(map[string]int64, len(c.desired))
	for name, t := range c.desired {
		targets[name] = writerNodeID(t)
	}
	confirmed = make(map[string]types.PChannelInfoAssigned)
	for id, node := range live {
		report := reports[id]
		for _, r := range report.GetReplicas() {
			if targets[r.Pchannel] != id || r.State != streamingpb.LocalWALReplica_RW {
				continue
			}
			t := c.desired[r.Pchannel]
			if report.ObservedRevision < t.Revision || r.WalReplicaId != t.WriterReplicaId || r.GetWriterTerm() != t.WriterTerm {
				continue
			}
			confirmed[t.Pchannel] = types.PChannelInfoAssigned{
				Channel: types.PChannelInfo{Name: t.Pchannel, WALReplicaID: r.WalReplicaId, Term: t.WriterTerm, AccessMode: types.AccessModeRW},
				Node:    node.StreamingNodeInfo,
			}
		}
	}
	return targets, confirmed
}

// RetryTimer wakes the balance loop while the last broadcast is still converging.
func (c *Controller) RetryTimer() <-chan time.Time {
	return c.retryTimer
}

// ReloadIfStale resolves an uncertain write before using placement for a new round.
func (c *Controller) ReloadIfStale(ctx context.Context) error {
	if !c.stale {
		return nil
	}
	desired, err := c.catalog.List(ctx)
	if err != nil {
		return err
	}
	c.desired = desired
	c.stale = false
	return nil
}

// Plan persists changes one PChannel at a time. An uncertain write invalidates the cached catalog.
// Pinned channels keep their explicit transfer destination for this round.
func (c *Controller) Plan(ctx context.Context, writers map[string]int64, pinned map[string]bool,
	eligible, live map[int64]*types.StreamingNodeInfoWithResourceGroup, legacy map[int64]bool, reports map[int64]*streamingpb.SyncWALReplicasResponse,
) error {
	if err := c.ReloadIfStale(ctx); err != nil {
		return err
	}
	load := map[int64]int{}
	observed := c.observe(live, reports)
	emptyCount, unreadyV2Count := 0, 0
	countPending := func(t *streamingpb.WALReplicaTopology, delta int) {
		if t.Revision != 0 && len(t.Members) == 0 {
			emptyCount += delta
		}
		if writer := writerNodeID(t); writer != 0 && !legacy[writer] && !observed.writerReady(t) {
			unreadyV2Count += delta
		}
	}
	for _, t := range c.desired {
		countPending(t, 1)
		for _, m := range t.Members {
			load[m.NodeId]++
		}
	}
	for _, name := range slices.Sorted(maps.Keys(writers)) {
		current := c.desired[name]
		if current == nil {
			current = &streamingpb.WALReplicaTopology{Pchannel: name}
		}
		writerNode := writers[name]
		currentNode := writerNodeID(current)
		if writerNode != 0 && eligible[writerNode] == nil {
			continue
		}
		if legacy[currentNode] && live[currentNode] != nil && writerNode == 0 {
			continue
		}
		// A persisted empty topology is an explicit close. Reopening waits for
		// the complete inventories, including nodes outside the new placement.
		if writerNode != 0 && current.Revision != 0 && len(current.Members) == 0 &&
			(!observed.complete || observed.retiring[name]) {
			continue
		}
		writerResult := observed.members[current.WriterReplicaId].GetState()
		writerEnded := writerResult == streamingpb.LocalWALReplica_CLOSED || writerResult == streamingpb.LocalWALReplica_RO
		if writerNode != 0 && writerNode != currentNode && live[currentNode] != nil && !writerEnded && !observed.writerReady(current) {
			continue
		}
		retrying := writerNode != 0 && (writerEnded || observed.closed[name])
		if after := c.retryAfter[name]; retrying && time.Now().Before(after) {
			continue
		}
		// Only registration loss permits overriding the policy's cold target.
		// A live successor must finish its grant before normal placement resumes.
		if !pinned[name] && writerNode != 0 && currentNode != 0 && live[currentNode] == nil {
			writerNode = observed.failoverWriter(current, writerNode, eligible, load)
		}
		// A legacy writer cannot participate in Seal. Persist a close first
		// so every live peer must acknowledge the drain before reopening.
		if legacy[currentNode] && live[currentNode] != nil && writerNode != currentNode {
			// A missing or stale inventory would block reopening. Keep serving
			// until all peers report and prior replacements reach RW at their terms.
			if !observed.complete || emptyCount > 0 || unreadyV2Count > 0 {
				continue
			}
			writerNode = 0
		}
		next, err := Next(ctx, current, writerNode, eligible, live, load, observed.members, c.allocate)
		if err != nil {
			return err
		}
		if next == current {
			continue
		}
		if err := c.catalog.Save(ctx, current, next); err != nil {
			c.stale = true
			return err
		}
		if retrying {
			// A permanently failing open otherwise drives a tight report/replan loop.
			delay := paramtable.Get().StreamingCfg.WALBalancerBackoffMaxInterval.GetAsDurationByParse()
			c.retryAfter[name] = time.Now().Add(delay)
		} else {
			delete(c.retryAfter, name)
		}
		countPending(current, -1)
		countPending(next, 1)
		c.desired[name] = next
		for _, m := range current.Members {
			load[m.NodeId]--
		}
		for _, m := range next.Members {
			load[m.NodeId]++
		}
	}
	return nil
}

// failoverWriter keeps a ready policy target. Otherwise prefer a warm reader
// in the target group, then the least loaded node, breaking ties by node ID.
func (i inventory) failoverWriter(current *streamingpb.WALReplicaTopology, target int64, eligible map[int64]*types.StreamingNodeInfoWithResourceGroup, load map[int64]int) int64 {
	group := eligible[target].ResourceGroup
	var best int64
	var bestInGroup bool
	for _, m := range current.Members {
		id := m.NodeId
		state := i.members[m.WalReplicaId].GetState()
		if id == target && (state == streamingpb.LocalWALReplica_RO || state == streamingpb.LocalWALReplica_RW) {
			return target
		}
		if state != streamingpb.LocalWALReplica_RO || eligible[id] == nil {
			continue
		}
		inGroup := eligible[id].ResourceGroup == group
		if best == 0 || (inGroup && !bestInGroup) ||
			(inGroup == bestInGroup && (load[id] < load[best] || load[id] == load[best] && id < best)) {
			best, bestInGroup = id, inGroup
		}
	}
	if best != 0 {
		return best
	}
	return target
}

func (c *Controller) revision() int64 {
	var revision int64
	for _, t := range c.desired {
		revision = max(revision, t.Revision)
	}
	return revision
}

// inventory is a snapshot of reports from current registrations for one full Sync revision.
// WALReplicaIDs are globally allocated; match the placement before indexing by ID.
type inventory struct {
	revision int64
	complete bool
	members  map[int64]*streamingpb.LocalWALReplica
	retiring map[string]bool
	closed   map[string]bool
}

func (i inventory) writerReady(t *streamingpb.WALReplicaTopology) bool {
	r := i.members[t.WriterReplicaId]
	return r.GetState() == streamingpb.LocalWALReplica_RW && r.GetWriterTerm() == t.WriterTerm
}

func (i inventory) converged(topologies []*streamingpb.WALReplicaTopology) bool {
	if !i.complete || len(i.retiring) != 0 {
		return false
	}
	for _, t := range topologies {
		for _, m := range t.Members {
			r := i.members[m.WalReplicaId]
			if m.WalReplicaId == t.WriterReplicaId {
				if r.GetState() != streamingpb.LocalWALReplica_RW || r.GetWriterTerm() != t.WriterTerm {
					return false
				}
			} else if r.GetState() != streamingpb.LocalWALReplica_RO {
				return false
			}
		}
	}
	return true
}

func (c *Controller) observe(live map[int64]*types.StreamingNodeInfoWithResourceGroup, reports map[int64]*streamingpb.SyncWALReplicasResponse) inventory {
	observed := inventory{
		revision: c.revision(),
		complete: true,
		members:  make(map[int64]*streamingpb.LocalWALReplica),
		retiring: make(map[string]bool),
		closed:   make(map[string]bool),
	}
	for id := range live {
		response := reports[id]
		if response == nil || response.ObservedRevision != observed.revision {
			observed.complete = false
			continue
		}
		for _, local := range response.Replicas {
			topology := c.desired[local.Pchannel]
			if slices.ContainsFunc(topology.GetMembers(), func(m *streamingpb.WALReplicaPlacement) bool {
				return m.NodeId == id && m.WalReplicaId == local.WalReplicaId
			}) {
				observed.members[local.WalReplicaId] = local
				if local.State == streamingpb.LocalWALReplica_CLOSED {
					observed.closed[local.Pchannel] = true
				}
			} else {
				observed.retiring[local.Pchannel] = true
			}
		}
	}
	return observed
}

// Request confirms membership once every current registration has accepted this
// full revision and its inventory has no retiring instance of the PChannel.
func (c *Controller) Request(live map[int64]*types.StreamingNodeInfoWithResourceGroup, reports map[int64]*streamingpb.SyncWALReplicasResponse) *streamingpb.SyncWALReplicasRequest {
	if c.stale {
		return nil
	}
	req := &streamingpb.SyncWALReplicasRequest{}
	for _, name := range slices.Sorted(maps.Keys(c.desired)) {
		req.Topologies = append(req.Topologies, c.desired[name])
	}
	observed := c.observe(live, reports)
	// A retryable SN operation can finish without changing its Preparing
	// result. Resend the full topology even on an otherwise idle PChannel.
	// Preserve the deadline across other balance events so they cannot delay retries.
	if len(live) == 0 || observed.converged(req.Topologies) {
		c.retryTimer = nil
		c.retryDelay = 0
	} else {
		c.scheduleRetry(observed.revision)
	}
	for _, t := range req.Topologies {
		if len(t.Members) > 0 && observed.complete && !observed.retiring[t.Pchannel] {
			req.ConfirmedQueryMemberships = append(req.ConfirmedQueryMemberships, t.Pchannel)
		}
	}
	return req
}

func (c *Controller) scheduleRetry(revision int64) {
	if c.retryRevision != revision {
		c.retryRevision = revision
		c.retryDelay = 0
	}
	now := time.Now()
	if c.retryTimer != nil && now.Before(c.retryAt) {
		return
	}
	cfg := &paramtable.Get().StreamingCfg
	maxInterval := cfg.WALBalancerBackoffMaxInterval.GetAsDurationByParse()
	capDelay := min(time.Second, maxInterval)
	if capDelay <= 0 {
		capDelay = time.Second
	}
	if c.retryDelay == 0 {
		initial := cfg.WALBalancerBackoffInitialInterval.GetAsDurationByParse()
		c.retryDelay = min(max(100*time.Millisecond, initial), capDelay)
	} else {
		multiplier := max(cfg.WALBalancerBackoffMultiplier.GetAsFloat(), 1.0)
		c.retryDelay = time.Duration(min(float64(c.retryDelay)*multiplier, float64(capDelay)))
	}
	c.retryAt = now.Add(c.retryDelay)
	c.retryTimer = time.After(c.retryDelay)
}
