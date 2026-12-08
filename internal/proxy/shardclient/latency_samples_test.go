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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLatencySamplesQuantile(t *testing.T) {
	l := &latencySamples{}
	_, ok := l.quantile(testEpoch, 0.99)
	assert.False(t, ok, "no sample")
	assert.True(t, l.lastUsed().IsZero())

	// a few samples are enough: all of them are used, however old
	l.add(testEpoch, 7*time.Millisecond)
	q, ok := l.quantile(testEpoch.Add(time.Hour), 0.99)
	require.True(t, ok)
	assert.Equal(t, 7*time.Millisecond, q)
	assert.True(t, testEpoch.Equal(l.lastUsed()))

	// within the window every sample counts: 990 of 10ms and 10 of 200ms
	l = &latencySamples{}
	for i := 0; i < 990; i++ {
		l.add(testEpoch, 10*time.Millisecond)
	}
	for i := 0; i < 10; i++ {
		l.add(testEpoch, 200*time.Millisecond)
	}
	q, _ = l.quantile(testEpoch, 0.99)
	assert.Equal(t, 10*time.Millisecond, q)
	q, _ = l.quantile(testEpoch, 0.995)
	assert.Equal(t, 200*time.Millisecond, q)
	q, _ = l.quantile(testEpoch.Add(hedgeWindow), 0.99)
	assert.Equal(t, 10*time.Millisecond, q, "still in the window")
	// out of the window: the latest hedgeRecentSamples, of which the last ten are 200ms
	q, _ = l.quantile(testEpoch.Add(hedgeWindow+time.Second), 0.99)
	assert.Equal(t, 200*time.Millisecond, q)
	q, _ = l.quantile(testEpoch.Add(hedgeWindow+time.Second), 0.5)
	assert.Equal(t, 10*time.Millisecond, q)

	// new samples push the old ones out of the window
	later := testEpoch.Add(time.Minute)
	for i := 0; i < 200; i++ {
		l.add(later, time.Millisecond)
	}
	q, _ = l.quantile(later, 1)
	assert.Equal(t, time.Millisecond, q)

	// the ring keeps the latest samples once full
	for i := 0; i < latencySamplesCap+5; i++ {
		l.add(later, 2*time.Millisecond)
	}
	l.add(later.Add(time.Second), time.Second)
	assert.Len(t, l.ring, latencySamplesCap)
	q, _ = l.quantile(later.Add(time.Second), 1)
	assert.Equal(t, time.Second, q)
	q, _ = l.quantile(later.Add(time.Second), 0.5)
	assert.Equal(t, 2*time.Millisecond, q)
	assert.True(t, later.Add(time.Second).Equal(l.lastUsed()))
}

func TestLatencySamplesP99Cache(t *testing.T) {
	var samples latencySamples
	var scratch []time.Duration
	_, ok := samples.p99(testEpoch, &scratch)
	require.False(t, ok)
	for i := 0; i < 128; i++ {
		samples.add(testEpoch, 10*time.Millisecond)
	}
	q, ok := samples.p99(testEpoch, &scratch)
	require.True(t, ok)
	require.Equal(t, 10*time.Millisecond, q)
	for i := 0; i < 8; i++ {
		samples.add(testEpoch.Add(time.Millisecond), time.Second)
	}
	q, _ = samples.p99(testEpoch.Add(hedgeQuantileRefreshInterval-time.Nanosecond), &scratch)
	require.Equal(t, 10*time.Millisecond, q)
	q, _ = samples.p99(testEpoch.Add(hedgeQuantileRefreshInterval), &scratch)
	require.Equal(t, time.Second, q)

	// The shard scratch is shared between keys, but cached values are not.
	var other latencySamples
	other.add(testEpoch, 2*time.Second)
	q, _ = other.p99(testEpoch, &scratch)
	require.Equal(t, 2*time.Second, q)
	q, _ = samples.p99(testEpoch.Add(hedgeQuantileRefreshInterval+time.Nanosecond), &scratch)
	require.Equal(t, time.Second, q)

	// Expired samples fall back to the latest 100; then wrap the entire ring.
	later := testEpoch.Add(hedgeWindow + time.Second)
	for i := 0; i < 100; i++ {
		samples.add(later, 20*time.Millisecond)
	}
	q, _ = samples.p99(later, &scratch)
	require.Equal(t, 20*time.Millisecond, q)
	for i := 0; i < latencySamplesCap+1; i++ {
		samples.add(later, 30*time.Millisecond)
	}
	q, _ = samples.p99(later.Add(hedgeQuantileRefreshInterval), &scratch)
	require.Equal(t, 30*time.Millisecond, q)

	// Warmup still invalidates the cache immediately.
	other.add(testEpoch.Add(time.Millisecond), 3*time.Second)
	q, _ = other.p99(testEpoch.Add(time.Millisecond), &scratch)
	require.Equal(t, 3*time.Second, q)
}

func TestSampleMonotonicOffsets(t *testing.T) {
	now := time.Now()
	var samples latencySamples
	samples.add(now, time.Millisecond)
	require.Equal(t, now.Sub(sampleEpoch).Nanoseconds(), samples.newest(0).atNs)
	require.True(t, now.Equal(samples.lastUsed()))
	require.Equal(t, time.Second, now.Add(time.Second).Sub(samples.lastUsed()))
	var outcomes hedgeOutcomes
	for i := 0; i < hedgeWinRateMinSamples; i++ {
		outcomes.add(now, true)
	}
	require.True(t, now.Equal(outcomes.lastUsed()))
	_, enough := outcomes.winRate(now.Add(hedgeWindow))
	require.True(t, enough)
	_, enough = outcomes.winRate(now.Add(hedgeWindow + time.Nanosecond))
	require.False(t, enough)
}

func TestHedgeTrackerKeepsZeroOffsetSamples(t *testing.T) {
	tracker := newHedgeTracker()
	defer tracker.Close()
	now := sampleEpoch
	tracker.now = func() time.Time { return now }
	tracker.ObserveRequest("request", time.Millisecond)
	tracker.ObserveHedge("hedge", true)
	count := func() int {
		total := 0
		for i := range tracker.shards {
			shard := &tracker.shards[i]
			shard.mu.Lock()
			total += len(shard.keys)
			shard.mu.Unlock()
		}
		return total
	}
	tracker.cleanup()
	require.Equal(t, 2, count(), "offset zero is a valid timestamp, not an empty ring")
	now = now.Add(statsIdleTimeout + time.Nanosecond)
	tracker.cleanup()
	require.Zero(t, count())
}
