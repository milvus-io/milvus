package queryclient

import (
	"context"
	"hash/maphash"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type HedgingConfig struct {
	Enabled  bool
	MinDelay time.Duration
}

type hedgeKey struct {
	channel, op string
	consistency commonpb.ConsistencyLevel
}

type hedgeStats struct {
	samples  latencySamples
	outcomes *hedgeOutcomes
}

type hedgeBucket struct {
	sync.Mutex
	keys    map[hedgeKey]*hedgeStats
	scratch []time.Duration
}

// hedgeController tracks time to first result, never a replica list or score.
type hedgeController struct {
	config      func() HedgingConfig
	buckets     [32]hedgeBucket
	nextCleanup atomic.Int64
}

var hedgeSeed = maphash.MakeSeed()

func (c *hedgeController) bucket(key hedgeKey) *hedgeBucket {
	return &c.buckets[maphash.String(hedgeSeed, key.channel)%uint64(len(c.buckets))]
}

func (c *hedgeController) delay(key hedgeKey, minimum time.Duration) time.Duration {
	b := c.bucket(key)
	b.Lock()
	defer b.Unlock()
	if stats := b.keys[key]; stats != nil {
		p99, _ := stats.samples.p99(time.Now(), &b.scratch)
		return max(minimum, p99)
	}
	return minimum
}

func (c *hedgeController) allowHedge(key hedgeKey) bool {
	b := c.bucket(key)
	b.Lock()
	defer b.Unlock()
	stats := b.keys[key]
	if stats == nil || stats.outcomes == nil {
		return true
	}
	rate, enough := stats.outcomes.winRate(time.Now())
	return !enough || rate >= defaultHedgeMinWinRate || rand.Float64() < hedgeProbeRate
}

func (c *hedgeController) completed(key hedgeKey, latency time.Duration, success, sent, won bool) {
	c.cleanup(time.Now())
	if !success && !sent {
		return
	}
	b := c.bucket(key)
	b.Lock()
	defer b.Unlock()
	now := time.Now()
	if b.keys == nil {
		b.keys = make(map[hedgeKey]*hedgeStats)
	}
	stats := b.keys[key]
	if stats == nil {
		stats = &hedgeStats{}
		b.keys[key] = stats
	}
	if success {
		stats.samples.add(now, latency)
	}
	if sent {
		if stats.outcomes == nil {
			stats.outcomes = &hedgeOutcomes{}
		}
		stats.outcomes.add(now, won)
	}
}

// Visit even completely idle buckets, holding only one lock at a time.
func (c *hedgeController) cleanup(now time.Time) {
	const idle = 5 * time.Minute
	next := c.nextCleanup.Load()
	elapsed := now.Sub(sampleEpoch)
	if elapsed.Nanoseconds() < next || !c.nextCleanup.CompareAndSwap(next, (elapsed+time.Minute).Nanoseconds()) {
		return
	}
	for i := range c.buckets {
		b := &c.buckets[i]
		b.Lock()
		for key, stats := range b.keys {
			if now.Sub(stats.samples.lastUsed()) > idle && (stats.outcomes == nil || now.Sub(stats.outcomes.lastUsed()) > idle) {
				delete(b.keys, key)
			}
		}
		b.Unlock()
	}
}

type hedgeRound struct {
	controller *hedgeController
	key        hedgeKey
	delay      time.Duration
	extraUsed  *bool                            // Only the coordinator spends this phase's extra attempt.
	replan     func(context.Context) planResult // Phase 2 only.

	// The primary stream can pause the one-shot timer until first demand.
	timer    *time.Timer
	deadline time.Time
}

func (c *hedgeController) round(key hedgeKey, extraUsed *bool) *hedgeRound {
	if key.op == "" || *extraUsed || c.config == nil {
		return nil
	}
	cfg := c.config()
	if !cfg.Enabled {
		return nil
	}
	return &hedgeRound{controller: c, key: key, delay: c.delay(key, cfg.MinDelay), extraUsed: extraUsed}
}

type attemptResult[T any] struct {
	value         T
	plan          *ShardPlan
	err           error
	hedge         bool
	discard       func()
	notDispatched bool
	idle, latency time.Duration
}

func countHedge(decision string) {
	metrics.ProxyReplicaHedgeCount.WithLabelValues(paramtable.GetStringNodeID(), decision).Inc()
}

// A terminal error forbids a new round but cannot veto an in-flight success.
// Prefer business input errors, then other terminal errors, then overload.
// A planning miss on the speculative path never replaces the primary failure.
func failurePriority(err error) int {
	switch {
	case isQueryInputError(err):
		return 3
	case isOverloadErr(err):
		return 1
	case !retryableQueryError(err):
		return 2
	default:
		return 0
	}
}

// A Phase 2 hedge needs its own plan before it can dispatch workers.
func raceAttempts[T any](ctx context.Context, primary *plannedShard, h *hedgeRound,
	run func(context.Context, *plannedShard) attemptResult[T],
) attemptResult[T] {
	return raceHedge(ctx, h, func(ctx context.Context, hedge bool) attemptResult[T] {
		if !hedge {
			return run(ctx, primary)
		}
		secondary := h.replan(ctx)
		if secondary.err != nil {
			// A WAL can reject admission remotely without a worker candidate.
			// Keep other dispatched failures (including overload) in this round.
			missed := secondary.notDispatched || viewerror.AsViewError(secondary.err).IsAllCandidatesExcluded()
			return attemptResult[T]{plan: primary.plan, err: secondary.err, notDispatched: missed}
		}
		return run(ctx, secondary.plan)
	})
}

// raceHedge joins both attempts before exposing the winning result. The
// winning stream inherits its context until Close. Only a dispatched hedge
// consumes the extra slot for this phase.
func raceHedge[T any](ctx context.Context, h *hedgeRound, run func(context.Context, bool) attemptResult[T]) attemptResult[T] {
	if h == nil {
		return run(ctx, false)
	}
	h.deadline = time.Now().Add(h.delay)
	h.timer = time.NewTimer(h.delay)
	defer h.timer.Stop()
	tick := h.timer.C
	results := make(chan attemptResult[T], 2)

	launch := func(hedge bool) context.CancelFunc {
		attemptCtx, cancel := context.WithCancel(ctx)
		attemptStarted := time.Now()
		go func() {
			r := run(attemptCtx, hedge)
			r.latency = time.Since(attemptStarted) - r.idle
			if hedge && r.err != nil && viewerror.AsViewError(r.err).IsAllCandidatesExcluded() {
				countHedge("skipped_no_replica")
			}
			r.hedge = hedge
			results <- r
		}()
		return cancel
	}
	// A timer firing only starts candidate selection. Join the speculative
	// attempt before charging it, including when it loses to the primary.
	account := func(r attemptResult[T]) {
		if r.hedge && !r.notDispatched {
			*h.extraUsed = true
			countHedge("sent")
		}
	}
	cancelPrimary := launch(false)
	var cancelHedge context.CancelFunc
	pending := 1
	var failed attemptResult[T]
	priority := -1
	for pending > 0 {
		select {
		case <-tick:
			tick = nil
			if ctx.Err() != nil || len(results) != 0 {
				continue
			}
			if !h.controller.allowHedge(h.key) {
				countHedge("skipped_low_win_rate")
				continue
			}
			pending++
			cancelHedge = launch(true)
		case r := <-results:
			pending--
			account(r)
			if ctx.Err() != nil {
				if r.discard != nil {
					r.discard()
				}
				failed.err = ctx.Err()
				continue
			}
			if r.err == nil {
				if r.hedge {
					cancelPrimary()
					countHedge("won")
				} else if cancelHedge != nil {
					cancelHedge()
				}
				if pending != 0 {
					loser := <-results
					account(loser)
					if loser.discard != nil {
						loser.discard()
					}
				}
				h.controller.completed(h.key, r.latency, true, *h.extraUsed, r.hedge)
				return r
			}
			// Keep the primary on a tie so a speculative planning miss
			// cannot turn a worker failure into an admission or load wait.
			if rank := failurePriority(r.err); rank > priority || (rank == priority && !r.hedge) {
				priority, failed = rank, r
			}
		}
	}
	cancelPrimary()
	if cancelHedge != nil {
		cancelHedge()
	}
	sent := *h.extraUsed && ctx.Err() == nil && !isQueryInputError(failed.err)
	h.controller.completed(h.key, 0, false, sent, false)
	return failed
}
