package coordview

import (
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/views/coord/coordview/syncer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// CohortKey identifies a common handoff, never an individual cancellation.
type CohortKey struct {
	VChannel        string
	SchemaVersion   int32
	LoadInfoVersion uint64
	DataVersion     qviews.DataVersion
}

// ReadyPromotion owns only the SN Up command and its original callback.
type ReadyPromotion struct {
	ManagerGen uint64
	ViewKey    qviews.QueryViewKey
	EventSeq   uint64
	SyncView   syncer.SyncView
}

type activePlacement struct {
	generation uint64
	replicas   map[int64]bool
}

// A target is registered at AddPreparing. Only overlapping preparations with
// the same handoff identity can be peers. Recovery and manual moves opt out.
type promotionTarget struct {
	manager            *ShardViewManager
	key                CohortKey
	version            qviews.QueryViewVersion
	seq                uint64
	oldNodes, newNodes []int64
	timeout            time.Duration
	readyAt            time.Time
	lost               bool
}

type promotionGroup struct {
	collection int64
	members    map[int64]*promotionTarget
	held       map[int64]ReadyPromotion
	timer      *time.Timer
}

// CohortPromotionBarrier is a leaf of both manager and placement publication.
// Lock order: manager or cache writer -> barrier -> scheduler. No call back
// into an owner under mu. Revocation and validation through enqueue share mu.
type CohortPromotionBarrier struct {
	mu        sync.Mutex
	closed    bool
	wg        sync.WaitGroup
	scheduler *DirtyViewFlushScheduler
	active    map[int64]activePlacement
	alive     map[int64]bool
	targets   map[qviews.ShardID]*promotionTarget
	groups    map[string]*promotionGroup // One active wait per VChannel.
}

func newCohortPromotionBarrier(s *DirtyViewFlushScheduler) *CohortPromotionBarrier {
	return &CohortPromotionBarrier{
		scheduler: s, active: make(map[int64]activePlacement), alive: make(map[int64]bool),
		targets: make(map[qviews.ShardID]*promotionTarget), groups: make(map[string]*promotionGroup),
	}
}

// PromotionBarrier receives committed Balancer publications. Without a layout
// the registry never delays promotion.
func (r *ShardViewRegistry) PromotionBarrier() *CohortPromotionBarrier { return r.barrier }

// PublishPlacement accepts the retained layout's selector, including false
// entries for suspended replicas. A nil selector withdraws the layout.
func (b *CohortPromotionBarrier) PublishPlacement(collection int64, generation uint64, active map[int64]bool) {
	replicas := make(map[int64]bool)
	for id, enabled := range active {
		if enabled {
			replicas[id] = true
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	old := b.active[collection]
	if old.generation == generation && maps.Equal(old.replicas, replicas) {
		return
	}
	if len(replicas) == 0 {
		delete(b.active, collection)
	} else {
		b.active[collection] = activePlacement{generation, replicas}
	}
	for channel, g := range b.groups {
		if g.collection == collection {
			b.releaseLocked(channel, g, "disrupted")
		}
	}
}

// PublishNode also covers Ready views whose QN syncs have already completed.
// Invalidate every affected target before releasing any peers, including
// when one worker was shared across multiple placements during migration.
func (b *CohortPromotionBarrier) PublishNode(id int64, healthy bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	if healthy {
		b.alive[id] = true
		return
	}
	delete(b.alive, id)
	var lost []*promotionTarget
	for _, t := range b.targets {
		if !t.lost && slices.Contains(t.newNodes, id) {
			t.lost = true
			lost = append(lost, t)
		}
	}
	for channel, g := range b.groups {
		for _, t := range g.members {
			if t.lost || slices.Contains(t.oldNodes, id) {
				b.releaseLocked(channel, g, "disrupted")
				break
			}
		}
	}
	// Publication hooks cannot re-enter managers. Tickets are already
	// invalid, even if cleanup races a replacement or shutdown.
	if len(lost) > 0 {
		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			for _, t := range lost {
				t.manager.failLostTarget(t, id)
			}
		}()
	}
}

func (m *ShardViewManager) failLostTarget(t *promotionTarget, id int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sm := m.preparingView
	if m.closed || m.promotionSeq != t.seq || sm == nil || sm.Version() != t.version {
		return
	}
	m.applyQueryNodeLostLocked(sm, qviews.NewQueryNode(id))
}

func (b *CohortPromotionBarrier) healthy(nodes []int64) bool {
	for _, id := range nodes {
		if !b.alive[id] {
			return false
		}
	}
	return true
}

func (m *ShardViewManager) trackPromotion(sm *CoordQueryViewStateMachine) {
	b := m.barrier
	if b == nil || m.upView == nil || sm.preparation != nil {
		return
	}
	meta := sm.View().GetMeta()
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	layout := b.active[meta.GetCollectionId()]
	if len(layout.replicas) < 2 || !layout.replicas[m.shardID.ReplicaID] || layout.generation != meta.GetLoadInfoVersion() {
		return
	}
	old := m.upView.View().GetMeta()
	// During schema overlap the newest Up may not serve public reads.
	// Without proof of current coverage, leave the promotion unblocked.
	if m.publishedSchema != nil && *m.publishedSchema != old.GetSchemaVersion() {
		return
	}
	minimum := qviews.EffectiveHandoffMinimum(sm.Version().DataVersion, qviews.FromProtoDataVersion(meta.GetMinimumHandoffDataVersion()))
	cfg := &paramtable.Get().QueryViewCfg
	timeout := cfg.CohortPromoteTimeout.GetAsDurationByParse()
	if old.GetSchemaVersion() != meta.GetSchemaVersion() || old.GetLoadInfoVersion() != meta.GetLoadInfoVersion() || minimum.GT(m.upView.Version().DataVersion) {
		timeout = cfg.NonEquivalentCohortPromoteTimeout.GetAsDurationByParse()
	}
	if timeout <= 0 {
		return
	}
	m.promotionSeq++
	b.targets[m.shardID] = &promotionTarget{
		manager: m, seq: m.promotionSeq, version: sm.Version(),
		key:      CohortKey{m.shardID.VChannel, meta.GetSchemaVersion(), meta.GetLoadInfoVersion(), sm.Version().DataVersion},
		oldNodes: viewNodeIDs(m.upView.View()), newNodes: viewNodeIDs(sm.View()),
		timeout: timeout,
	}
}

// revokePromotion drops an invalid target. When only old coverage changed
// (e.g. a schema publication leaving this target valid), release it now.
func (m *ShardViewManager) revokePromotion(drop bool) bool {
	b := m.barrier
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	t := b.targets[m.shardID]
	if t != nil && t.manager != m {
		return false
	}
	if drop {
		delete(b.targets, m.shardID)
	}
	if g := b.groups[m.shardID.VChannel]; g != nil && t != nil && g.members[m.shardID.ReplicaID] == t {
		b.releaseLocked(m.shardID.VChannel, g, "disrupted")
	}
	if !drop && t != nil && !t.lost {
		delete(b.targets, m.shardID)
	}
	// Only unsent Ready targets may be failed locally. Once Up is in
	// flight the existing report/placement lifecycle owns convergence.
	return t != nil && (t.lost || !t.readyAt.IsZero())
}

// submitPromotionLocked is called after the other effects have been enqueued.
// A repeated Ready during the wait neither bypasses nor resets its deadline.
func (m *ShardViewManager) submitPromotionLocked(sv syncer.SyncView) {
	b := m.barrier
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	id := m.shardID
	t := b.targets[id]
	if t != nil && t.manager == m && t.version == sv.View.Version() {
		if t.lost {
			return
		}
		collection := m.collectionIDForStateMachine(m.preparingView)
		g := b.groups[id.VChannel]
		if g == nil {
			g = b.openLocked(collection, t)
		}
		if g != nil && g.members[id.ReplicaID] == t {
			if _, held := g.held[id.ReplicaID]; held {
				return
			}
			t.readyAt = time.Now()
			g.held[id.ReplicaID] = ReadyPromotion{ManagerGen: m.managerGen, ViewKey: sv.View.QueryViewKey(), EventSeq: t.seq, SyncView: sv}
			if len(g.held) == len(g.members) {
				b.releaseLocked(id.VChannel, g, "all_ready")
			}
			return
		}
		delete(b.targets, id)
	}
	metrics.QVCohortBarrierWait.WithLabelValues("bypassed").Observe(0)
	b.scheduler.Submit(dirtyViewEvent{shardID: id, syncs: []syncer.SyncView{sv}, promotionOnly: true})
}

func (b *CohortPromotionBarrier) openLocked(collection int64, first *promotionTarget) *promotionGroup {
	layout := b.active[collection]
	key := first.key
	if layout.generation != key.LoadInfoVersion || !layout.replicas[first.manager.shardID.ReplicaID] {
		return nil
	}
	members := make(map[int64]*promotionTarget)
	timeout := first.timeout
	for replica := range layout.replicas {
		t := b.targets[qviews.ShardID{ReplicaID: replica, VChannel: key.VChannel}]
		if t == nil || t.key != key {
			continue
		}
		if t.lost || !b.healthy(t.oldNodes) || !b.healthy(t.newNodes) {
			return nil
		}
		members[replica] = t
		timeout = min(timeout, t.timeout)
	}
	if len(members) < 2 {
		return nil
	}
	g := &promotionGroup{collection: collection, members: members, held: make(map[int64]ReadyPromotion)}
	b.groups[key.VChannel] = g
	g.timer = time.AfterFunc(timeout, func() { b.expire(key.VChannel, g) })
	return g
}

func (b *CohortPromotionBarrier) expire(channel string, g *promotionGroup) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.groups[channel] == g {
		b.releaseLocked(channel, g, "timeout")
	}
}

// Begin covers only the enqueue loop. Inflight lanes, backoff, scheduler
// packing and the syncer's 16-view chunks can still split delivery.
func (b *CohortPromotionBarrier) releaseLocked(channel string, g *promotionGroup, reason string) {
	delete(b.groups, channel)
	g.timer.Stop()
	wait := metrics.QVCohortBarrierWait.WithLabelValues(reason)
	for replica, p := range g.held {
		t := g.members[replica]
		wait.Observe(float64(time.Since(t.readyAt)) / float64(time.Millisecond))
		if b.targets[p.ViewKey.ShardID] != t || t.lost || t.manager.managerGen != p.ManagerGen ||
			t.seq != p.EventSeq || t.version != p.ViewKey.QueryViewVersion {
			delete(g.held, replica)
		}
	}
	// Late reporters belong to this same window. They must not start a
	// fresh timeout after an earlier member was released.
	for _, t := range g.members {
		if !t.lost && b.targets[t.manager.shardID] == t {
			delete(b.targets, t.manager.shardID)
		}
	}
	if len(g.held) == 0 {
		return
	}
	batch := b.scheduler.Begin()
	for _, p := range g.held {
		b.scheduler.Submit(dirtyViewEvent{shardID: p.ViewKey.ShardID, syncs: []syncer.SyncView{p.SyncView}, promotionOnly: true})
	}
	batch.Commit()
}

func (b *CohortPromotionBarrier) Close() {
	b.mu.Lock()
	b.closed = true
	for _, g := range b.groups {
		g.timer.Stop()
	}
	clear(b.groups)
	clear(b.targets)
	clear(b.active)
	b.mu.Unlock()
	b.wg.Wait()
}
