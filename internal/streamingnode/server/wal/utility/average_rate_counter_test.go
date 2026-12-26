// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package utility

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestNewAverageRateCounter(t *testing.T) {
	window := 10 * time.Second
	rc := NewAverageRateCounter(window)

	assert.NotNil(t, rc)
	assert.Equal(t, window, rc.window)
	assert.Len(t, rc.buckets, numBuckets)
	assert.Equal(t, 0, rc.current)
	assert.Equal(t, int64(0), rc.total)
}

func TestAverageRateCounter_InitiallyZero(t *testing.T) {
	rc := NewAverageRateCounter(200 * time.Millisecond)
	assert.Equal(t, float64(0), rc.Rate())
}

func newTestRateCounter(window time.Duration) (*AverageRateCounter, func(time.Duration)) {
	now := time.Unix(0, 0)
	rc := newAverageRateCounterWithNow(window, func() time.Time { return now })
	return rc, func(d time.Duration) { now = now.Add(d) }
}

func TestAverageRateCounter_AddAndRate(t *testing.T) {
	rc, _ := newTestRateCounter(200 * time.Millisecond)
	rc.Add(1000)
	assert.Equal(t, 5000.0, rc.Rate())
}

func TestAverageRateCounter_ZeroAdd(t *testing.T) {
	rc := NewAverageRateCounter(200 * time.Millisecond)

	rc.Add(0)
	rc.Add(0)
	assert.Equal(t, float64(0), rc.Rate())
}

func TestAverageRateCounter_ExpiresAfterWindow(t *testing.T) {
	window := 200 * time.Millisecond
	rc, advance := newTestRateCounter(window)

	rc.Add(5000)
	advance(window - time.Nanosecond)
	assert.Equal(t, 25000.0, rc.Rate())
	advance(time.Nanosecond)
	assert.Zero(t, rc.Rate())
	assert.Zero(t, rc.total)
}

func TestAverageRateCounter_TotalConsistency(t *testing.T) {
	window := 200 * time.Millisecond
	bucketDuration := window / numBuckets
	rc, advance := newTestRateCounter(window)

	rc.Add(100)
	assert.Equal(t, int64(100), rc.total)
	advance(bucketDuration)
	rc.Add(200)
	assert.Equal(t, int64(300), rc.total)

	advance(window - bucketDuration)
	assert.Equal(t, 1000.0, rc.Rate())
	assert.Equal(t, int64(200), rc.total)
	advance(bucketDuration)
	assert.Zero(t, rc.Rate())
	assert.Zero(t, rc.total)
}

func TestAverageRateCounter_BucketAdvance(t *testing.T) {
	window := 200 * time.Millisecond
	rc, advance := newTestRateCounter(window)

	rc.Add(100)
	advance(window / numBuckets)
	rc.Add(200)
	assert.Equal(t, 1, rc.current)
	assert.Equal(t, []int64{100, 200}, rc.buckets[:2])
	assert.Equal(t, 1500.0, rc.Rate())
}

func TestAverageRateCounter_RateStableWithinWindow(t *testing.T) {
	window := 200 * time.Millisecond
	rc, advance := newTestRateCounter(window)

	rc.Add(1000)
	assert.Equal(t, 5000.0, rc.Rate())
	advance(window / 2)
	assert.Equal(t, 5000.0, rc.Rate())
	advance(window / 2)
	assert.Zero(t, rc.Rate())
}

func TestAverageRateCounter_SteadyRate(t *testing.T) {
	window := 400 * time.Millisecond
	bucketDuration := window / numBuckets
	rc, advance := newTestRateCounter(window)

	const bytesPerTick = 100
	fullRate := float64(numBuckets*bytesPerTick) / window.Seconds()
	for i := 0; i < numBuckets; i++ {
		if i > 0 {
			advance(bucketDuration)
		}
		rc.Add(bytesPerTick)
	}
	assert.Equal(t, fullRate, rc.Rate())

	// At each rollover one bucket expires before the next add replaces it.
	for i := 0; i < 2*numBuckets; i++ {
		advance(bucketDuration)
		assert.Equal(t, fullRate-bytesPerTick/window.Seconds(), rc.Rate())
		rc.Add(bytesPerTick)
		assert.Equal(t, fullRate, rc.Rate())
	}
}

func TestAverageRateCounter_ConcurrentAccess(t *testing.T) {
	rc := NewAverageRateCounter(200 * time.Millisecond)

	var wg sync.WaitGroup
	numGoroutines := 10
	addsPerGoroutine := 100

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < addsPerGoroutine; j++ {
				rc.Add(10)
			}
		}()
	}

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < addsPerGoroutine; j++ {
				_ = rc.Rate()
			}
		}()
	}

	wg.Wait()

	rate := rc.Rate()
	assert.True(t, rate >= 0)
}

func TestAverageRateCounter_LargeValues(t *testing.T) {
	rc, _ := newTestRateCounter(200 * time.Millisecond)

	rc.Add(1 << 30) // 1 GB
	rc.Add(1 << 30) // 1 GB

	assert.Equal(t, float64(2<<30)/rc.window.Seconds(), rc.Rate())
}

func TestAverageRateCounter_LongPauseResetsCleanly(t *testing.T) {
	window := 200 * time.Millisecond
	rc, advance := newTestRateCounter(window)

	rc.Add(5000)
	assert.Equal(t, 25000.0, rc.Rate())
	advance(5 * window)
	assert.Zero(t, rc.Rate())
	assert.Zero(t, rc.total)

	rc.Add(1000)
	assert.Equal(t, 5000.0, rc.Rate())
	assert.Equal(t, int64(1000), rc.total)
}
