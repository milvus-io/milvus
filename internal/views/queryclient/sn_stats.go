package queryclient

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

type snStatsStore struct {
	nodes       [snShardCount]lbstats.StatsShard[int64, snNodeStats]
	lag         [snShardCount]lbstats.StatsShard[lagKey, lbstats.DecayedLatency]
	channels    [snShardCount]lbstats.SampleShard[string]
	nextCleanup atomic.Int64
	cleanupMu   sync.Mutex
}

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
	before := ns - int64(lbstats.IdleTTL(decay))
	for i := range snShardCount {
		s.nodes[i].Cleanup(before, func(n *snNodeStats) bool { return n.inflight == 0 })
		s.lag[i].Cleanup(before, nil)
		s.channels[i].Cleanup(before, nil)
	}
}

func (s *snStatsStore) BeginNode(id int64, now time.Time, decay time.Duration) func() {
	s.maybeCleanup(now, decay)
	shard := &s.nodes[id&(snShardCount-1)]
	shard.Mu.Lock()
	n := shard.Touch(id, lbstats.Offset(now), 0, 0)
	n.inflight++
	shard.Mu.Unlock()
	return func() {
		shard.Mu.Lock()
		n.inflight--
		shard.Mu.Unlock()
	}
}

func (s *snStatsStore) lagShard(k lagKey) *lbstats.StatsShard[lagKey, lbstats.DecayedLatency] {
	return &s.lag[maphash.Comparable(snShardSeed, k)%snShardCount]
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
			lag.Mu.Lock()
			lag.Touch(k, ns, lagPerShard, lbstats.IdleTTL(decay)).RecordOverload(now, 2*time.Second, decay)
			lag.Mu.Unlock()
			return
		case !queryViewRPCNeedsWaitForReady(err) && !assignmentFailure(err) && !errors.Is(err, io.EOF):
			return
		}
	} else {
		// A delayed completion must not erase a newer lag observation.
		lag := s.lagShard(k)
		lag.Mu.Lock()
		if e := lag.Entries[k]; e != nil && e.LastUsedNs <= ns {
			delete(lag.Entries, k)
		}
		lag.Mu.Unlock()
	}

	nodes := &s.nodes[k.nodeID&(snShardCount-1)]
	nodes.Mu.Lock()
	defer nodes.Mu.Unlock()
	lat := &nodes.Touch(k.nodeID, ns, 0, 0).latency
	if err == nil {
		lat.RecordSuccess(now, now.Sub(start), decay)
	} else {
		lat.RecordFailure(now, lbstats.AttemptPenalty(ctx, start, now), decay)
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
	nodes.Mu.Lock()
	if e := nodes.Entries[id]; e != nil {
		est.mean, est.known = e.Value.latency.Mean(now, decay)
		est.penalty = e.Value.latency.CurrentPenalty(now, decay)
		est.inflight = e.Value.inflight
	}
	nodes.Mu.Unlock()
	k := lagKey{channel, id}
	lag := s.lagShard(k)
	lag.Mu.Lock()
	if e := lag.Entries[k]; e != nil {
		est.penalty = max(est.penalty, e.Value.CurrentPenalty(now, decay))
	}
	lag.Mu.Unlock()
	return est
}

func (s *snStatsStore) channelShard(channel string) *lbstats.SampleShard[string] {
	return &s.channels[maphash.String(snShardSeed, channel)%snShardCount]
}

func (s *snStatsStore) recordPlan(channel string, now time.Time, elapsed, decay time.Duration) {
	s.channelShard(channel).AddSample(channel, now, elapsed, decay, channelsPerShard)
}

func (s *snStatsStore) P99(channel string, now time.Time) (time.Duration, bool) {
	if s == nil {
		return 0, false
	}
	return s.channelShard(channel).P99(channel, now)
}

func (s *snStatsStore) RecordHedge(channel string, now time.Time, won bool, decay time.Duration) {
	if s == nil {
		return
	}
	s.channelShard(channel).RecordHedge(channel, now, won, decay, channelsPerShard)
}

func (s *snStatsStore) AllowHedge(channel string, now time.Time, draw float64) bool {
	if s == nil {
		return true
	}
	return s.channelShard(channel).AllowHedge(channel, now, draw)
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
	nodes.Mu.Lock()
	defer nodes.Mu.Unlock()
	nodes.Touch(id, lbstats.Offset(now), 0, 0).latency.RecordFailure(now, lbstats.AttemptPenalty(ctx, start, now), decay)
}
