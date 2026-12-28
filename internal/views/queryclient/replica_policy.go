// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package queryclient

import (
	"context"
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	replicaMinLatency       = 100 * time.Microsecond
	replicaPolicyShards     = 64
	replicaStatsIdleTimeout = 3 * time.Minute
)

// ReplicaSelectionConfig is sampled once per request. Legacy Query shares its
// entry snapshot across shards; direct shard calls capture their own snapshot.
// Live changes never change which policy owns an outstanding selection.
type ReplicaSelectionConfig struct {
	LatencyWeighted bool
	Decay           time.Duration
	MinShare        float64
	HedgeEnabled    bool
	HedgeMinDelay   time.Duration
}

func (c ReplicaSelectionConfig) normalized() ReplicaSelectionConfig {
	if c.Decay <= 0 {
		c.Decay = 10 * time.Second
	}
	if math.IsNaN(c.MinShare) || c.MinShare < 0 || c.MinShare >= 1 {
		c.MinShare = 0.001
	}
	if c.HedgeMinDelay < 0 {
		c.HedgeMinDelay = 200 * time.Millisecond
	}
	return c
}

type replicaPolicyKey struct {
	channel string
	class   string
}

type replicaPolicyStats struct {
	replicas map[int64]*replicaStats
	requests latencySamples
	hedges   *hedgeOutcomes
	lastUsed time.Time
}

type replicaPolicyShard struct {
	mu      sync.Mutex
	keys    map[replicaPolicyKey]*replicaPolicyStats
	rng     *rand.Rand
	scratch []time.Duration
}

type replicaPolicy struct {
	cleanupMu   sync.Mutex
	cleanupNext atomic.Int64
	epoch       time.Time
	shards      [replicaPolicyShards]replicaPolicyShard
}

func newReplicaPolicy() *replicaPolicy {
	p := &replicaPolicy{epoch: time.Now()}
	baseSeed := time.Now().UnixNano()
	for i := range p.shards {
		p.shards[i].keys = make(map[replicaPolicyKey]*replicaPolicyStats)
		p.shards[i].rng = rand.New(rand.NewSource(baseSeed + int64(i)))
	}
	return p
}

func hashPolicyKey(key replicaPolicyKey) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(key.channel); i++ {
		h ^= uint64(key.channel[i])
		h *= prime64
	}
	h ^= 0xff
	h *= prime64
	for i := 0; i < len(key.class); i++ {
		h ^= uint64(key.class[i])
		h *= prime64
	}
	return h
}

func (p *replicaPolicy) shardFor(key replicaPolicyKey) *replicaPolicyShard {
	return &p.shards[hashPolicyKey(key)%replicaPolicyShards]
}

func (s *replicaPolicyShard) statsLocked(key replicaPolicyKey, now time.Time) *replicaPolicyStats {
	stats := s.keys[key]
	if stats == nil {
		stats = &replicaPolicyStats{replicas: make(map[int64]*replicaStats)}
		s.keys[key] = stats
	}
	stats.lastUsed = now
	return stats
}

// selectReplica is called only with eligible candidates from the live directory.
// It reserves no work: begin pairs the selected replica with exactly one attempt.
func (p *replicaPolicy) selectReplica(key replicaPolicyKey, candidates []qviews.Replica, cfg ReplicaSelectionConfig) qviews.Replica {
	p.maybeCleanup(time.Now())
	if len(candidates) <= 1 {
		return candidates[0]
	}
	shard := p.shardFor(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	now := time.Now()
	stats := shard.statsLocked(key, now)
	latencies := make([]time.Duration, len(candidates))
	var sum time.Duration
	known := 0
	for i, candidate := range candidates {
		if replica := stats.replicas[candidate.ReplicaID]; replica != nil {
			if latency, ok := replica.mean(now, cfg.Decay); ok {
				latencies[i] = max(latency, replicaMinLatency)
				sum += latencies[i]
				known++
			}
		}
	}
	fallback := replicaMinLatency
	if known > 0 {
		fallback = sum / time.Duration(known)
	}
	weights := make([]float64, len(candidates))
	var total float64
	for i, candidate := range candidates {
		latency := latencies[i]
		if latency == 0 {
			latency = fallback
		}
		inflight := 0
		if replica := stats.replicas[candidate.ReplicaID]; replica != nil {
			inflight = replica.inflight
			latency = max(latency, replica.currentPenalty(now, cfg.Decay))
		}
		weights[i] = 1 / (latency.Seconds() * float64(inflight+1))
		total += weights[i]
	}
	floor := min(cfg.MinShare, 1/float64(len(candidates)))
	draw := shard.rng.Float64()
	for i, weight := range weights {
		draw -= floor + (1-floor*float64(len(candidates)))*weight/total
		if draw < 0 {
			return candidates[i]
		}
	}
	return candidates[len(candidates)-1]
}

// replicaObservation serializes completion and overtaking. One attempt can
// contribute at most one negative observation, regardless of their ordering.
type replicaObservation struct {
	mu       sync.Mutex
	shard    *replicaPolicyShard
	key      replicaPolicyKey
	replica  int64
	config   ReplicaSelectionConfig
	start    time.Time
	finished bool
	failed   bool
	workers  int
}

func (p *replicaPolicy) begin(key replicaPolicyKey, replicaID int64, cfg ReplicaSelectionConfig) *replicaObservation {
	p.maybeCleanup(time.Now())
	now := time.Now()
	shard := p.shardFor(key)
	shard.mu.Lock()
	stats := shard.statsLocked(key, now)
	if stats.replicas[replicaID] == nil {
		stats.replicas[replicaID] = &replicaStats{}
	}
	stats.replicas[replicaID].begin()
	stats.replicas[replicaID].lastUsed = now
	shard.mu.Unlock()
	return &replicaObservation{shard: shard, key: key, replica: replicaID, config: cfg, start: now}
}

func (o *replicaObservation) workerStarted(node qviews.WorkNode) func() {
	if o == nil || node.NodeType() != qviews.NodeTypeQueryNode {
		return func() {}
	}
	o.mu.Lock()
	o.workers++
	o.mu.Unlock()
	return func() {
		o.mu.Lock()
		o.workers--
		o.mu.Unlock()
	}
}

func (o *replicaObservation) overtaken(ctx context.Context) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	// Planning shares the primary WAL owner. Its stalls are not evidence
	// against a particular replica's workers.
	if o.finished || o.failed || o.workers == 0 || ctx.Err() != nil {
		return
	}
	o.failed = true
	o.shard.mu.Lock()
	defer o.shard.mu.Unlock()
	now := time.Now()
	stats := o.shard.statsLocked(o.key, now).replicas[o.replica]
	stats.lastUsed = now
	stats.fail(now, replicaAttemptPenalty(ctx, o.start, now), o.config.Decay)
}

func (o *replicaObservation) finish(ctx context.Context, err error, workerFailure, success bool) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.finished = true
	now := time.Now()
	o.shard.mu.Lock()
	defer o.shard.mu.Unlock()
	stats := o.shard.statsLocked(o.key, now).replicas[o.replica]
	stats.lastUsed = now
	stats.end()
	if success {
		stats.succeed(now, now.Sub(o.start), o.config.Decay)
	} else if !o.failed && workerFailure && !errors.Is(ctx.Err(), context.Canceled) &&
		merr.GetErrorType(ToMilvusError(err)) != merr.InputError && !isOverloadErr(err) {
		o.failed = true
		stats.fail(now, replicaAttemptPenalty(ctx, o.start, now), o.config.Decay)
	}
}

// isOverloadErr tells whether err is a replica refusing a request because its
// read queue is too long. It says the replica has more work than it gets
// done, not that it is failing: the request may try another replica once, and
// the refusal does not count against this one.
func isOverloadErr(err error) bool {
	return errors.Is(ToMilvusError(err), merr.ErrServiceTooManyRequests)
}

func replicaAttemptPenalty(ctx context.Context, start, now time.Time) time.Duration {
	penalty := time.Minute
	if deadline, ok := ctx.Deadline(); ok {
		penalty = deadline.Sub(start)
	}
	return min(max(penalty, now.Sub(start)), time.Hour)
}

func (p *replicaPolicy) hedgeDelay(key replicaPolicyKey, cfg ReplicaSelectionConfig) time.Duration {
	delay := cfg.HedgeMinDelay
	shard := p.shardFor(key)
	shard.mu.Lock()
	now := time.Now()
	if stats := shard.keys[key]; stats != nil {
		if quantile, ok := stats.requests.p99(now, &shard.scratch); ok {
			delay = max(delay, quantile)
		}
	}
	shard.mu.Unlock()
	return delay
}

func (p *replicaPolicy) allowHedge(key replicaPolicyKey) bool {
	shard := p.shardFor(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	stats := shard.keys[key]
	if stats == nil || stats.hedges == nil {
		return true
	}
	rate, enough := stats.hedges.winRate(time.Now())
	return !enough || rate >= defaultHedgeMinWinRate || shard.rng.Float64() < hedgeProbeRate
}

func (p *replicaPolicy) completed(key replicaPolicyKey, latency time.Duration, success, hedgeSent, hedgeWon bool) {
	p.maybeCleanup(time.Now())
	if !success && !hedgeSent {
		return
	}
	shard := p.shardFor(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	now := time.Now()
	stats := shard.statsLocked(key, now)
	if success {
		stats.requests.add(now, latency)
	}
	if hedgeSent {
		if stats.hedges == nil {
			stats.hedges = &hedgeOutcomes{}
		}
		stats.hedges.add(now, hedgeWon)
	}
}

// maybeCleanup visits idle buckets as well as the one selected by this request.
// It is called before acquiring a bucket lock and never holds two bucket locks.
func (p *replicaPolicy) maybeCleanup(now time.Time) {
	elapsed := now.Sub(p.epoch).Nanoseconds()
	if elapsed < p.cleanupNext.Load() || !p.cleanupMu.TryLock() {
		return
	}
	defer p.cleanupMu.Unlock()
	if elapsed < p.cleanupNext.Load() {
		return
	}
	for i := range p.shards {
		s := &p.shards[i]
		s.mu.Lock()

		for k, stats := range s.keys {
			for id, replica := range stats.replicas {
				if replica.inflight == 0 && now.Sub(replica.lastUsed) > replicaStatsIdleTimeout {
					delete(stats.replicas, id)
				}
			}
			if now.Sub(stats.lastUsed) <= replicaStatsIdleTimeout {
				continue
			}
			idle := true
			for _, replica := range stats.replicas {
				idle = idle && replica.inflight == 0
			}
			if idle {
				delete(s.keys, k)
			}
		}
		s.mu.Unlock()
	}
	p.cleanupNext.Store(elapsed + int64(time.Minute))
}
