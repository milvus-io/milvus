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

package shardclient

import (
	"context"
	"math/rand"
	"sync"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	// defaultHedgeMinWinRate suppresses speculative hedges when recent win rate
	// drops below this threshold, keeping hedgeProbeRate probes active.
	defaultHedgeMinWinRate = 0.3
	hedgeTrackerShards     = 64
)

type hedgeConfig struct {
	enabled  bool
	minDelay time.Duration
}

func loadHedgeConfig() hedgeConfig {
	p := &paramtable.Get().ProxyCfg
	c := hedgeConfig{
		enabled:  p.HedgingEnabled.GetAsBool(),
		minDelay: p.HedgingMinDelay.GetAsDurationByParse(),
	}
	if c.minDelay < 0 {
		c.minDelay = 200 * time.Millisecond
	}
	return c
}

// keyStats is what is known about a statistics key over all its replicas.
type keyStats struct {
	// latency of its requests, for the hedge delay
	requests latencySamples
	// outcomes of its hedges, for the hedge win rate (allocated lazily)
	hedges *hedgeOutcomes
}

type hedgeTrackerShard struct {
	mu      sync.Mutex
	keys    map[string]*keyStats
	rng     *rand.Rand
	scratch []time.Duration
}

// hedgeTracker manages per-Proxy hedged read timing, win-rate suppression, and
// concurrent in-flight hedge budget independently of the replica selection policy.
type hedgeTracker struct {
	shards [hedgeTrackerShards]hedgeTrackerShard

	now             func() time.Time
	cleanupInterval time.Duration

	closeCh   chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

func hashKeyString(key string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= prime64
	}
	return h
}

func newHedgeTracker() *hedgeTracker {
	t := &hedgeTracker{
		now:             time.Now,
		cleanupInterval: statsCleanupInterval,
		closeCh:         make(chan struct{}),
	}
	baseSeed := time.Now().UnixNano()
	for i := range t.shards {
		t.shards[i].keys = make(map[string]*keyStats)
		t.shards[i].rng = rand.New(rand.NewSource(baseSeed + int64(i)))
	}
	return t
}

func (t *hedgeTracker) shardFor(key string) *hedgeTrackerShard {
	return &t.shards[hashKeyString(key)%hedgeTrackerShards]
}

func (t *hedgeTracker) Start(ctx context.Context) {
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		ticker := time.NewTicker(t.cleanupInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.closeCh:
				return
			case <-ticker.C:
				t.cleanup()
			}
		}
	}()
}

func (t *hedgeTracker) Close() {
	t.closeOnce.Do(func() {
		close(t.closeCh)
	})
	t.wg.Wait()
}

func (s *hedgeTrackerShard) keyLocked(key string) *keyStats {
	st, ok := s.keys[key]
	if !ok {
		st = &keyStats{}
		s.keys[key] = st
	}
	return st
}

func (t *hedgeTracker) cleanup() {
	idleNs := statsIdleTimeout.Nanoseconds()
	for i := range t.shards {
		shard := &t.shards[i]
		shard.mu.Lock()
		nowNs := t.now().Sub(sampleEpoch).Nanoseconds()
		for k, s := range shard.keys {
			reqIdle := len(s.requests.ring) == 0 || nowNs-s.requests.lastUsedNs() > idleNs
			hedgeIdle := s.hedges == nil || s.hedges.count == 0 || nowNs-s.hedges.lastUsedNs() > idleNs
			if reqIdle && hedgeIdle {
				delete(shard.keys, k)
			}
		}
		shard.mu.Unlock()
	}
}

// ObserveRequest reports how long a successful channel request of key took
// until its first result.
func (t *hedgeTracker) ObserveRequest(key string, latency time.Duration) {
	shard := t.shardFor(key)
	shard.mu.Lock()
	now := t.now()
	shard.keyLocked(key).requests.add(now, latency)
	shard.mu.Unlock()
}

// HedgeDelay returns how long to wait for an attempt of key before hedging:
// the p99 of the requests of key (see latencySamples.p99), at least
// hedging.minDelay. It returns false when hedging is off.
func (t *hedgeTracker) HedgeDelay(key string) (time.Duration, bool) {
	cfg := loadHedgeConfig()
	if !cfg.enabled {
		return 0, false
	}
	delay := cfg.minDelay
	shard := t.shardFor(key)
	shard.mu.Lock()
	now := t.now()
	if s, ok := shard.keys[key]; ok {
		if q, ok := s.requests.p99(now, &shard.scratch); ok && q > delay {
			delay = q
		}
	}
	shard.mu.Unlock()
	return delay, true
}

// AllowHedge holds back the hedges of key when they do not pay off: when
// fewer than defaultHedgeMinWinRate of its recent hedges won, only
// hedgeProbeRate of eligible hedges are sent.
func (t *hedgeTracker) AllowHedge(key string) bool {
	shard := t.shardFor(key)
	shard.mu.Lock()
	now := t.now()
	defer shard.mu.Unlock()
	s, ok := shard.keys[key]
	if !ok || s.hedges == nil {
		return true
	}
	rate, ok := s.hedges.winRate(now)
	if !ok || rate >= defaultHedgeMinWinRate {
		return true
	}
	return shard.rng.Float64() < hedgeProbeRate
}

// ObserveHedge reports whether a sent hedge of key won.
func (t *hedgeTracker) ObserveHedge(key string, won bool) {
	shard := t.shardFor(key)
	shard.mu.Lock()
	now := t.now()
	s := shard.keyLocked(key)
	if s.hedges == nil {
		s.hedges = &hedgeOutcomes{}
	}
	s.hedges.add(now, won)
	shard.mu.Unlock()
}
