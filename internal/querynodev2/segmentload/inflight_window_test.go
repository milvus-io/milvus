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

package segmentload

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestInflightWindowReplay(t *testing.T) {
	paramtable.Init()
	policy := loadInflightPolicy()
	const mib = 1 << 20
	ceiling := inflightLimit(8<<30, 0.2)
	for _, tc := range []struct {
		name   string
		peak   uint64
		demand bool
		ticks  int
		grow   bool
	}{
		{"busy enough for regular growth", 40 * mib, true, 20, true},
		{"next job does not fit", 32 * mib, true, 120, true},
		{"idle", 0, false, 200, false},
		{"no refused bytes", 48 * mib, false, 200, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			w := inflightWindow{mode: "enforce", target: ceiling, ceiling: ceiling}
			for _, peak := range []uint64{64, 48, 50} {
				now = now.Add(inflightSamplePeriod)
				w.sample(now, 0.85, 150*time.Millisecond, inflightInterval{peak: peak * mib, overlapped: true}, policy)
			}
			require.Equal(t, uint64(48*mib), w.target)
			for i := 0; i < tc.ticks; i++ {
				require.Equal(t, uint64(48*mib), w.target)
				now = now.Add(inflightSamplePeriod)
				w.sample(now, 0.3, 0, inflightInterval{peak: tc.peak, refused: tc.demand}, policy)
			}
			want := uint64(48 * mib)
			if tc.grow {
				want += uint64(float64(ceiling) * 0.02)
			}
			require.Equal(t, want, w.target)
		})
	}
}

func TestInflightWindowPressureRequiresConsecutiveSamples(t *testing.T) {
	paramtable.Init()
	policy := loadInflightPolicy()
	const ceiling = uint64(128 << 20)
	now := time.Now()
	w := inflightWindow{mode: "observe", target: ceiling, ceiling: ceiling}
	tick := func(used float64, wait time.Duration, overlap bool) {
		now = now.Add(inflightSamplePeriod)
		w.sample(now, used, wait, inflightInterval{peak: 48 << 20, overlapped: overlap}, policy)
	}
	busy := func() { tick(1, time.Second, true) }
	for _, interrupt := range []func(){
		func() { tick(1, 0, true) },
		func() { tick(1, time.Second, false) },
		func() { tick(0.84, time.Second, true) },
		func() { tick(1, 149*time.Millisecond, true) },
		func() { now = now.Add(inflightSamplePeriod); busy() },
	} {
		busy()
		busy()
		interrupt()
		require.Equal(t, ceiling, w.target)
	}
	busy()
	busy()
	require.Equal(t, ceiling, w.target)
	busy()
	require.Equal(t, uint64(36<<20), w.target)
	require.Equal(t, ceiling, w.ceiling)
	for range recoverySamples - 1 {
		busy()
	}
	require.Equal(t, uint64(36<<20), w.target)
	busy()
	require.Equal(t, uint64(32<<20), w.target)
}

func TestInflightWindowDiscardsDemandAcrossSampleGap(t *testing.T) {
	paramtable.Init()
	policy := loadInflightPolicy()
	now := time.Now()
	w := inflightWindow{ceiling: 128 << 20, target: 64 << 20, sampledAt: now}
	now = now.Add(time.Second)
	w.sample(now, 0, 0, inflightInterval{peak: w.target, refused: true}, policy)
	for range recoverySamples {
		now = now.Add(inflightSamplePeriod)
		w.sample(now, 0, 0, inflightInterval{}, policy)
	}
	require.Equal(t, uint64(64<<20), w.target)
}

func TestInflightProbeRejectsPressureAndLongGaps(t *testing.T) {
	paramtable.Init()
	policy := loadInflightPolicy()
	now := time.Now()
	for _, tc := range []struct {
		gap         time.Duration
		utilization float64
	}{
		{2 * inflightSamplePeriod, 1},
		{3 * inflightSamplePeriod, 0},
	} {
		w := inflightWindow{ceiling: 128 << 20, target: 48 << 20, sampledAt: now}
		w.history = inflightHistory{probes: probeWindows - 1, healthy: recoverySamples - 1, refused: true}
		w.sample(now.Add(tc.gap), tc.utilization, 0, inflightInterval{refused: true}, policy)
		require.Zero(t, w.history)
	}
}

func TestInflightWindowResetAndBounds(t *testing.T) {
	paramtable.Init()
	policy := loadInflightPolicy()
	now := time.Now()
	const ceiling = uint64(256 << 20)
	const target = uint64(64 << 20)
	window := inflightWindow{mode: "enforce", ceiling: ceiling, target: target, sampledAt: now}
	cfg := paramtable.Get()
	initial := cfg.QueryNodeCfg.LoadInitialInflightRatio.Key
	require.NoError(t, cfg.Save(initial, "1"))
	t.Cleanup(func() { require.NoError(t, cfg.Reset(initial)) })
	p := segmentLoadPacer{window: window}
	refresh := func(now time.Time, mode string, cap uint64) uint64 {
		return p.refreshWindow(now, mode, cap, cap)
	}
	require.Equal(t, target, refresh(now, "enforce", ceiling/2))
	require.Equal(t, target/2, refresh(now, "enforce", target/2))
	require.Equal(t, ceiling, refresh(now, "enforce", ceiling))
	p.window = window
	require.Equal(t, ceiling, refresh(now.Add(inflightStaleAfter+1), "enforce", ceiling))
	require.Equal(t, ceiling, p.window.target)
	for _, mode := range []string{"observe", "disabled", "unknown"} {
		p.window = window
		require.Equal(t, ceiling, refresh(now, mode, ceiling))
		require.Equal(t, ceiling, refresh(now, "enforce", ceiling))
	}
	p.window = window
	require.Zero(t, refresh(now, "enforce", 0))
	require.Zero(t, p.window)
	for _, limit := range []uint64{16 << 20, math.MaxUint64} {
		refresh(now, "enforce", limit)
		for range 3 {
			now = now.Add(inflightSamplePeriod)
			p.window.sample(now, 1, time.Second, inflightInterval{peak: limit, overlapped: true}, policy)
		}
		if limit == math.MaxUint64 {
			require.Equal(t, uint64(math.MaxUint64*3/4), p.window.target)
		} else {
			require.Equal(t, limit, p.window.target)
		}
		for range 20 * recoverySamples {
			now = now.Add(inflightSamplePeriod)
			p.window.sample(now, 0, 0, inflightInterval{peak: limit, refused: true}, policy)
		}
		require.Equal(t, limit, p.window.target)
	}
}

func TestInflightPolicyRefresh(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	cfg := &params.QueryNodeCfg
	set := func(item *paramtable.ParamItem, value string) {
		t.Helper()
		require.NoError(t, params.Save(item.Key, value))
		t.Cleanup(func() { require.NoError(t, params.Reset(item.Key)) })
	}
	const capacity = 2 << 30
	const ceiling = 1 << 30
	now := time.Now()
	var p segmentLoadPacer
	set(&cfg.LoadMinInflightRatio, "0.45")
	require.Equal(t, inflightLimit(capacity, 0.45), p.refreshWindow(now, "enforce", capacity, ceiling))
	w := &p.window
	tick := func(used float64, wait time.Duration, interval inflightInterval) {
		now = now.Add(inflightSamplePeriod)
		w.sample(now, used, wait, interval, loadInflightPolicy())
	}
	set(&cfg.LoadMinInflightRatio, "0.125")
	set(&cfg.LoadPressureWaitMs, "300")
	set(&cfg.LoadDecreaseRatio, "0.5")
	busy := inflightInterval{peak: 768 << 20, overlapped: true}
	for range 3 {
		tick(1, 299*time.Millisecond, busy)
	}
	require.Equal(t, inflightLimit(capacity, 0.45), w.target)
	for range 3 {
		tick(1, 300*time.Millisecond, busy)
	}
	require.EqualValues(t, 384<<20, w.target)
	set(&cfg.LoadIncreaseRatio, "0.125")
	for range recoverySamples {
		tick(0, 0, inflightInterval{peak: w.target, refused: true})
	}
	require.EqualValues(t, 512<<20, w.target)
	for range recoverySamples {
		tick(1, time.Second, inflightInterval{peak: 400 << 20, overlapped: true})
	}
	require.EqualValues(t, 256<<20, w.target, "floor uses memory capacity")
	set(&cfg.LoadMinInflightRatio, "2")
	tick(0, 0, inflightInterval{})
	require.EqualValues(t, ceiling, w.target, "raising the floor cannot exceed the ceiling")
}
