package handler

import (
	"context"
	"hash/maphash"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/views/lbstats"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	snShardCount     = 64
	lagPerShard      = 4096 / snShardCount
	channelsPerShard = 512 / snShardCount
)

var snShardSeed = maphash.MakeSeed()

type snNodeStats struct {
	latency  lbstats.DecayedLatency
	inflight int
}

type lagKey struct {
	channel string
	nodeID  int64
}

type snChannelStats struct {
	samples  lbstats.LatencySamples
	outcomes *lbstats.HedgeOutcomes
}

type snEntry[V any] struct {
	value      V
	lastUsedNs int64
}

type snShard[K comparable, V any] struct {
	mu      sync.Mutex
	entries map[K]*snEntry[V]
}

// touch requires the shard lock. Only physical nodes (limit zero) may
// retain an entry across unlock, while protected by inflight.
func (s *snShard[K, V]) touch(key K, ns int64, limit int, ttl time.Duration) *V {
	if e := s.entries[key]; e != nil {
		e.lastUsedNs = max(ns, e.lastUsedNs)
		return &e.value
	}
	if s.entries == nil {
		s.entries = make(map[K]*snEntry[V])
	}
	if limit > 0 {
		lbstats.EvictSampled(s.entries, limit, ns, ttl, func(e *snEntry[V]) int64 { return e.lastUsedNs })
	}
	e := &snEntry[V]{lastUsedNs: ns}
	s.entries[key] = e
	return &e.value
}

func (s *snShard[K, V]) cleanup(before int64, idle func(*V) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, e := range s.entries {
		if e.lastUsedNs < before && (idle == nil || idle(&e.value)) {
			delete(s.entries, k)
		}
	}
}

type snChannelShard struct {
	snShard[string, snChannelStats]
	scratch []time.Duration
}

type snStatsStore struct {
	nodes       [snShardCount]snShard[int64, snNodeStats]
	lag         [snShardCount]snShard[lagKey, lbstats.DecayedLatency]
	channels    [snShardCount]snChannelShard
	nextCleanup atomic.Int64
	cleanupMu   sync.Mutex
}

func idleTTL(decay time.Duration) time.Duration { return max(3*time.Minute, 6*decay) }

func (s *snStatsStore) maybeCleanup(now time.Time, decay time.Duration) {
	ns := lbstats.Offset(now)
	if ns < s.nextCleanup.Load() || !s.cleanupMu.TryLock() {
		return
	}
	defer s.cleanupMu.Unlock()
	if ns < s.nextCleanup.Load() {
		return
	}
	s.nextCleanup.Store(ns + int64(time.Minute))
	before := ns - int64(idleTTL(decay))
	for i := range snShardCount {
		s.nodes[i].cleanup(before, func(n *snNodeStats) bool { return n.inflight == 0 })
		s.lag[i].cleanup(before, nil)
		s.channels[i].cleanup(before, nil)
	}
}

func (s *snStatsStore) BeginNode(id int64, now time.Time, decay time.Duration) func() {
	s.maybeCleanup(now, decay)
	shard := &s.nodes[id&(snShardCount-1)]
	shard.mu.Lock()
	n := shard.touch(id, lbstats.Offset(now), 0, 0)
	n.inflight++
	shard.mu.Unlock()
	return func() {
		shard.mu.Lock()
		n.inflight--
		shard.mu.Unlock()
	}
}

func (s *snStatsStore) lagShard(k lagKey) *snShard[lagKey, lbstats.DecayedLatency] {
	return &s.lag[maphash.Comparable(snShardSeed, k)%snShardCount]
}

func attemptPenalty(ctx context.Context, start, now time.Time) time.Duration {
	penalty := time.Minute
	if deadline, ok := ctx.Deadline(); ok {
		penalty = deadline.Sub(start)
	}
	return min(max(penalty, now.Sub(start)), time.Hour)
}

func (s *snStatsStore) RecordRPC(ctx context.Context, channel string, route types.PChannelInfoAssigned, start, now time.Time, err error, decay time.Duration) {
	k := lagKey{channel, route.Node.ServerID}
	ns := lbstats.Offset(now)
	if err != nil {
		ve := viewerror.AsViewError(err)
		switch {
		case ctx.Err() != nil || merr.GetErrorType(err) == merr.InputError || ve.IsSchemaMismatch():
			return
		case merr.Code(err) == merr.Code(merr.ErrServiceTooManyRequests):
			// Admission refusals can trigger failover without changing node health.
			return
		case route.Channel.AccessMode == types.AccessModeRO && (isWALReplicaLagError(ve) || ve.IsAllCandidatesExcluded()):
			lag := s.lagShard(k)
			lag.mu.Lock()
			lag.touch(k, ns, lagPerShard, idleTTL(decay)).RecordOverload(now, 2*time.Second, decay)
			lag.mu.Unlock()
			return
		case !queryViewRPCNeedsWaitForReady(err) && !isPermanentFailureUntilNewAssignment(err) && !errors.Is(err, io.EOF):
			return
		}
	} else {
		// A delayed completion must not erase a newer lag observation.
		lag := s.lagShard(k)
		lag.mu.Lock()
		if e := lag.entries[k]; e != nil && e.lastUsedNs <= ns {
			delete(lag.entries, k)
		}
		lag.mu.Unlock()
	}

	nodes := &s.nodes[k.nodeID&(snShardCount-1)]
	nodes.mu.Lock()
	defer nodes.mu.Unlock()
	lat := &nodes.touch(k.nodeID, ns, 0, 0).latency
	if err == nil {
		lat.RecordSuccess(now, now.Sub(start), decay)
	} else {
		lat.RecordFailure(now, attemptPenalty(ctx, start, now), decay)
	}
}

type snEstimate struct {
	mean, penalty time.Duration
	known         bool
	inflight      int
}

func (s *snStatsStore) estimate(channel string, id int64, now time.Time, decay time.Duration) snEstimate {
	var est snEstimate
	if s == nil {
		return est
	}
	nodes := &s.nodes[id&(snShardCount-1)]
	nodes.mu.Lock()
	if e := nodes.entries[id]; e != nil {
		est.mean, est.known = e.value.latency.Mean(now, decay)
		est.penalty = e.value.latency.CurrentPenalty(now, decay)
		est.inflight = e.value.inflight
	}
	nodes.mu.Unlock()
	k := lagKey{channel, id}
	lag := s.lagShard(k)
	lag.mu.Lock()
	if e := lag.entries[k]; e != nil {
		est.penalty = max(est.penalty, e.value.CurrentPenalty(now, decay))
	}
	lag.mu.Unlock()
	return est
}

func (s *snStatsStore) channelShard(channel string) *snChannelShard {
	return &s.channels[maphash.String(snShardSeed, channel)%snShardCount]
}

func (s *snStatsStore) recordPlan(channel string, now time.Time, elapsed, decay time.Duration) {
	shard := s.channelShard(channel)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	shard.touch(channel, lbstats.Offset(now), channelsPerShard, idleTTL(decay)).samples.Add(now, elapsed)
}

func (s *snStatsStore) P99(channel string, now time.Time) (time.Duration, bool) {
	if s == nil {
		return 0, false
	}
	shard := s.channelShard(channel)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if e := shard.entries[channel]; e != nil {
		return e.value.samples.P99(now, &shard.scratch)
	}
	return 0, false
}

func (s *snStatsStore) RecordHedge(channel string, now time.Time, won bool, decay time.Duration) {
	if s == nil {
		return
	}
	shard := s.channelShard(channel)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	entry := shard.touch(channel, lbstats.Offset(now), channelsPerShard, idleTTL(decay))
	if entry.outcomes == nil {
		entry.outcomes = &lbstats.HedgeOutcomes{}
	}
	entry.outcomes.Add(now, won)
}

func (s *snStatsStore) AllowHedge(channel string, now time.Time, draw float64) bool {
	if s == nil {
		return true
	}
	shard := s.channelShard(channel)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	e := shard.entries[channel]
	return e == nil || e.value.outcomes == nil || e.value.outcomes.Allow(now, draw)
}

// The streaming call includes firstWALChunk, so the sample ends at first response.
func observeSNRPC[T any](ctx context.Context, stats *snStatsStore, channel string, route types.PChannelInfoAssigned, decay time.Duration, call func() (T, error)) (T, error) {
	if stats == nil {
		return call()
	}
	end := stats.BeginNode(route.Node.ServerID, time.Now(), decay)
	defer end()
	start := time.Now()
	resp, err := call()
	stats.RecordRPC(ctx, channel, route, start, time.Now(), err, decay)
	return resp, err
}

// RecordOvertaken accounts for a pending primary before the coordinator cancels it.
func (s *snStatsStore) RecordOvertaken(ctx context.Context, id int64, start, now time.Time, decay time.Duration) {
	if s == nil {
		return
	}
	nodes := &s.nodes[id&(snShardCount-1)]
	nodes.mu.Lock()
	defer nodes.mu.Unlock()
	nodes.touch(id, lbstats.Offset(now), 0, 0).latency.RecordFailure(now, attemptPenalty(ctx, start, now), decay)
}
