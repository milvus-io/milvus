package topology

import (
	"context"
	"maps"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type PlanOptions struct {
	// Explicit transfers still warm up but bypass admission limits and backoff.
	ImmediatePacing map[string]bool
}

type gracefulMigration struct {
	targetNode    int64
	startedAt     time.Time
	warmingTarget bool
}

type gracefulRound struct {
	now            time.Time
	maxConcurrency int
	backoffMax     time.Duration
	active         map[int64]int
}

func (c *Controller) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (i inventory) writerConfirmed(t *streamingpb.WALReplicaTopology) bool {
	r := i.members[t.GetWriterReplicaId()]
	return r.GetState() == streamingpb.LocalWALReplica_RW && r.GetWriterTerm() == t.GetWriterTerm()
}

func memberOn(t *streamingpb.WALReplicaTopology, node int64) *streamingpb.WALReplicaPlacement {
	for _, m := range t.GetMembers() {
		if m.NodeId == node {
			return m
		}
	}
	return nil
}

func isROReadyForCutover(r *streamingpb.LocalWALReplica) bool {
	// Old SNs do not send the optional bit.
	return r.GetState() == streamingpb.LocalWALReplica_RO && (r.QueryViewsReady == nil || r.GetQueryViewsReady())
}

// Release slots before sorted admission so a later channel's completion
// immediately unblocks an earlier one, independent of map iteration order.
func (c *Controller) beginGracefulRound(ctx context.Context, writers map[string]int64,
	eligible, live map[int64]*types.StreamingNodeInfoWithResourceGroup, observed inventory,
) *gracefulRound {
	cfg := &paramtable.Get().StreamingCfg
	now := c.clock()
	interval := cfg.WALBalancerGracefulHandoffInterval.GetAsDurationByParse()
	timeout := cfg.WALBalancerGracefulHandoffWarmupTimeout.GetAsDurationByParse()
	round := &gracefulRound{
		now:            now,
		maxConcurrency: cfg.WALBalancerGracefulHandoffMaxConcurrencyPerNode.GetAsInt(),
		backoffMax:     cfg.WALBalancerBackoffMaxInterval.GetAsDurationByParse(),
		active:         make(map[int64]int),
	}
	if c.gracefulInFlight == nil {
		c.gracefulInFlight = make(map[string]*gracefulMigration)
		c.gracefulBackoff = make(map[string]time.Time)
		c.gracefulNextStart = make(map[int64]time.Time)
	}
	for id, until := range c.gracefulNextStart {
		if interval <= 0 || !now.Before(until) {
			delete(c.gracefulNextStart, id)
		}
	}
	for name, until := range c.gracefulBackoff {
		if writers[name] == 0 || !now.Before(until) {
			delete(c.gracefulBackoff, name)
		}
	}
	for name, mig := range c.gracefulInFlight {
		current := c.desired[name]
		source := writerNodeID(current)
		target := mig.targetNode
		switch {
		case source == target && observed.writerConfirmed(current):
			if interval > 0 {
				c.gracefulNextStart[target] = now.Add(interval)
			}
		case writers[name] != target || eligible[target] == nil:
			// The placement policy has superseded this migration.
		case source == target:
			// Also handles a successful promotion CAS whose response was lost.
			mig.warmingTarget = false
			continue
		case live[source] == nil || eligible[source] == nil ||
			(observed.members[current.WriterReplicaId] != nil && !observed.writerConfirmed(current)):
			// Evacuation or loss of the current writer bypasses warm-up.
		case mig.warmingTarget && timeout > 0 && !now.Before(mig.startedAt.Add(timeout)) &&
			!isROReadyForCutover(observed.members[memberOn(current, target).GetWalReplicaId()]):
			mlog.Warn(ctx, "graceful WAL handoff RO warmup timed out; keeping current writer and backing off",
				mlog.FieldPChannel(name), mlog.Int64("currentNode", source), mlog.Int64("targetNode", target), mlog.Duration("elapsed", now.Sub(mig.startedAt)))
			c.gracefulBackoff[name] = now.Add(max(round.backoffMax, timeout/2))
		default:
			// A Sync revision bump temporarily hides even a healthy writer's
			// report. Keep its slot and original deadline until a definitive result.
			continue
		}
		delete(c.gracefulInFlight, name)
	}
	for _, mig := range c.gracefulInFlight {
		round.active[mig.targetNode]++
	}
	for name, target := range writers {
		current := c.desired[name]
		if target != 0 && c.gracefulInFlight[name] == nil && len(current.GetMembers()) > 1 &&
			writerNodeID(current) == target && !observed.writerConfirmed(current) {
			// A Coord restart can lose the in-memory slot after granting the term.
			round.active[target]++
		}
	}
	return round
}

func (c *Controller) planGraceful(ctx context.Context, round *gracefulRound, current *streamingpb.WALReplicaTopology,
	source, target int64, eligible, live map[int64]*types.StreamingNodeInfoWithResourceGroup,
	load map[int64]int, observed inventory, immediate bool,
) (*streamingpb.WALReplicaTopology, error) {
	name := current.Pchannel
	member := memberOn(current, target)
	if c.gracefulInFlight[name] == nil {
		full := round.maxConcurrency > 0 && round.active[target] >= round.maxConcurrency
		if !immediate && (full || round.now.Before(c.gracefulBackoff[name]) || round.now.Before(c.gracefulNextStart[target])) {
			// Suppress cold RO creation on the destination, preserving existing
			// cross-group readers and allowing repairs in unrelated groups.
			if member == nil {
				eligible = maps.Clone(eligible)
				delete(eligible, target)
			}
			return Next(ctx, current, source, eligible, live, load, observed.members, c.allocate)
		}
		delete(c.gracefulBackoff, name)
		c.gracefulInFlight[name] = &gracefulMigration{targetNode: target, startedAt: round.now, warmingTarget: true}
		round.active[target]++
	}
	if member != nil && isROReadyForCutover(observed.members[member.WalReplicaId]) {
		return Next(ctx, current, target, eligible, live, load, observed.members, c.allocate)
	}
	return NextWarmup(ctx, current, source, target, eligible, live, load, observed.members, c.allocate)
}

// Keep the resend deadline independent of pacing. A converged inventory
// can still be waiting for readiness, a retry after timeout, or a free slot.
func (c *Controller) scheduleRetry(unconverged bool) {
	now := c.clock()
	cfg := &paramtable.Get().StreamingCfg
	if !unconverged {
		c.retryAt = time.Time{}
	} else if !now.Before(c.retryAt) {
		c.retryAt = now.Add(cfg.WALBalancerBackoffMaxInterval.GetAsDurationByParse())
	}
	// A deadline can pass during catalog writes between Plan and Request.
	// Wake immediately in that case, but do not rearm an expired deadline
	// repeatedly if a policy error prevents the next planning round.
	since := c.plannedAt
	if since.IsZero() {
		since = now
	}
	c.plannedAt = time.Time{}
	wake := c.retryAt
	earlier := func(t time.Time) {
		if t.After(since) && (wake.IsZero() || t.Before(wake)) {
			wake = t
		}
	}
	for _, t := range c.gracefulNextStart {
		earlier(t)
	}
	for _, t := range c.gracefulBackoff {
		earlier(t)
	}
	if timeout := cfg.WALBalancerGracefulHandoffWarmupTimeout.GetAsDurationByParse(); timeout > 0 {
		for _, mig := range c.gracefulInFlight {
			if mig.warmingTarget {
				earlier(mig.startedAt.Add(timeout))
			}
		}
	}
	if wake.IsZero() {
		c.retryTimer = nil
	} else if !c.wakeAt.Equal(wake) || !now.Before(wake) {
		c.retryTimer = time.After(wake.Sub(now))
	}
	c.wakeAt = wake
}
