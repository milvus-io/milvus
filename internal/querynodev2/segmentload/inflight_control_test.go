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
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func newControlledLoader(t *testing.T, tiered bool, mode string) *Loader {
	t.Helper()
	l := newResourceTestLoader(t, tiered)
	setInflightRatio(t, "131072") // The test loader reports 1,000 bytes of physical memory, giving a 125 MiB ceiling.
	cfg := paramtable.Get()
	initial := cfg.QueryNodeCfg.LoadInitialInflightRatio.Key
	require.NoError(t, cfg.Save(initial, "131072"))
	t.Cleanup(func() { require.NoError(t, cfg.Reset(initial)) })
	key := cfg.QueryNodeCfg.LoadDynamicInflightMode.Key
	require.NoError(t, cfg.Save(key, mode))
	t.Cleanup(func() { require.NoError(t, cfg.Reset(key)) })
	return l
}

func TestInitialInflightLimit(t *testing.T) {
	paramtable.Init()
	cfg := paramtable.Get()
	mode := cfg.QueryNodeCfg.LoadDynamicInflightMode.Key
	initial := cfg.QueryNodeCfg.LoadInitialInflightRatio.Key
	t.Cleanup(func() {
		require.NoError(t, cfg.Reset(mode))
		require.NoError(t, cfg.Reset(initial))
	})
	capacity := capacitySample{bytes: 40 << 30, confirmed: true}
	var p segmentLoadPacer
	require.NoError(t, cfg.Save(mode, "observe"))
	require.EqualValues(t, 200<<30, p.currentLimit(capacity, 5))
	require.EqualValues(t, 16<<30, p.window.target)
	require.NoError(t, cfg.Save(mode, "enforce"))
	require.EqualValues(t, 16<<30, p.currentLimit(capacity, 5))
	require.NoError(t, cfg.Save(initial, "0.25"))
	require.EqualValues(t, 16<<30, p.currentLimit(capacity, 5), "a live window keeps its target")
	p.window.startedAt = time.Now().Add(-inflightStaleAfter - time.Second)
	require.EqualValues(t, 10<<30, p.currentLimit(capacity, 5), "restart after idle")
	p.inflight.count = 1
	p.window.startedAt = time.Now().Add(-inflightStaleAfter - time.Second)
	require.EqualValues(t, 200<<30, p.currentLimit(capacity, 5), "no pressure sample during an active load")
	p.inflight.count = 0
	require.NoError(t, cfg.Save(mode, "disabled"))
	require.EqualValues(t, 200<<30, p.currentLimit(capacity, 5))
	require.NoError(t, cfg.Save(mode, "enforce"))
	require.EqualValues(t, 10<<30, p.currentLimit(capacity, 5))
	require.Zero(t, p.currentLimit(capacity, 0))
	require.EqualValues(t, 8<<30, p.currentLimit(capacity, 0.2))
}

func TestInitialInflightAdmission(t *testing.T) {
	for _, mode := range []string{"observe", "enforce"} {
		t.Run(mode, func(t *testing.T) {
			l := newControlledLoader(t, false, mode)
			cfg := paramtable.Get()
			require.NoError(t, cfg.Save(cfg.QueryNodeCfg.LoadInitialInflightRatio.Key, "65536"))
			defer mockey.Mock(loadresource.LoadAdmissionPressure).Return(0.0, time.Duration(0), true).Build().UnPatch()
			p := &l.pacer
			p.sampleInflight(mode, inflightRatio(), 0)
			require.EqualValues(t, 65536000, p.window.target)
			first, err := admitInflight(t.Context(), l, 32<<20)
			require.NoError(t, err)
			defer first.admission.Release()
			second, err := admitInflight(t.Context(), l, 32<<20)
			if mode == "observe" {
				require.NoError(t, err)
				second.admission.Release()
			} else {
				require.ErrorIs(t, err, errInflightLimit)
				require.True(t, second.RetryAdmission)
			}
			require.True(t, p.window.interval.refused)
		})
	}
}

func TestDynamicInflightAdmission(t *testing.T) {
	for _, tiered := range []bool{false, true} {
		for _, mode := range []string{"observe", "enforce"} {
			t.Run(mode, func(t *testing.T) {
				l := newControlledLoader(t, tiered, mode)
				defer mockey.Mock(loadresource.TryReserve).Return(true, nil).Build().UnPatch()
				defer mockey.Mock(loadresource.Release).To(func(LoadResource) {}).Build().UnPatch()
				p := &l.pacer
				defer mockey.Mock(loadresource.LoadAdmissionPressure).To(func() (float64, time.Duration, bool) {
					require.True(t, p.mu.TryLock(), "native sampling held the admission lock")
					p.mu.Unlock()
					return 1, time.Second, true
				}).Build().UnPatch()
				first, err := admitInflight(t.Context(), l, 32<<20)
				require.NoError(t, err)
				defer first.admission.Release()
				second, err := admitInflight(t.Context(), l, 32<<20)
				require.NoError(t, err)
				for range 3 {
					require.Zero(t, p.sampleInflight(mode, inflightRatio(), p.window.ceiling))
				}
				require.EqualValues(t, 48<<20, p.window.target)
				require.EqualValues(t, 64<<20, p.inflight.bytes, "shrink never revokes active charges")
				hint := second.admission.Release()
				counter := metrics.QueryNodeLoadInflightEvents.WithLabelValues(paramtable.GetStringNodeID(), "would_block")
				before := testutil.ToFloat64(counter)
				next, err := admitInflight(t.Context(), l, 32<<20)
				if mode == "observe" {
					require.NoError(t, err)
					next.admission.Release()
					// A mode change before the next sample must not lose this attempt.
					require.NoError(t, paramtable.Get().Save(paramtable.Get().QueryNodeCfg.LoadDynamicInflightMode.Key, "disabled"))
					p.currentLimit(capacitySample{bytes: 1000, confirmed: true}, inflightRatio())
					require.Equal(t, before+1, testutil.ToFloat64(counter))
					require.Zero(t, hint.LimitBytes)
				} else {
					require.ErrorIs(t, err, errInflightLimit)
					require.True(t, next.RetryAdmission)
					require.EqualValues(t, 48<<20, hint.LimitBytes)
					require.Equal(t, before, testutil.ToFloat64(counter))
				}
				require.EqualValues(t, 32<<20, p.inflight.bytes)
			})
		}
	}
}

func TestInflightSamplerFollowsLiveConfiguration(t *testing.T) {
	l := newControlledLoader(t, false, "disabled")
	first, err := admitInflight(t.Context(), l, 32<<20)
	require.NoError(t, err)
	defer first.admission.Release()
	second, err := admitInflight(t.Context(), l, 32<<20)
	require.NoError(t, err)
	defer second.admission.Release()
	var samples atomic.Int32
	defer mockey.Mock(loadresource.LoadAdmissionPressure).To(func() (float64, time.Duration, bool) {
		samples.Add(1)
		return 1, time.Second, true
	}).Build().UnPatch()
	pool := scheduler.NewPool(1)
	defer pool.Release()
	s := scheduler.New(pool, func() int { return 1 })
	defer s.Close()
	id := paramtable.GetStringNodeID()
	expectBytes := func(used, target, limit float64) {
		t.Helper()
		gauge := func(kind string) float64 {
			return testutil.ToFloat64(metrics.QueryNodeLoadInflightBytes.WithLabelValues(id, kind))
		}
		require.Eventually(t, func() bool {
			return gauge("used") == used && gauge("target") == target && gauge("limit") == limit
		}, 5*time.Second, 10*time.Millisecond)
	}
	reportInflight(0, 0, 0)
	l.StartInflightControl(s)
	expectBytes(64<<20, 0, 125<<20)
	require.Zero(t, samples.Load())
	cfg := paramtable.Get()
	setInflightRatio(t, "0")
	require.NoError(t, cfg.Save(cfg.QueryNodeCfg.LoadDynamicInflightMode.Key, "enforce"))
	expectBytes(64<<20, 0, 0)
	require.Zero(t, samples.Load())
	setInflightRatio(t, "131072")
	expectBytes(64<<20, 48<<20, 48<<20)
	setInflightRatio(t, "0")
	third, err := admitInflight(t.Context(), l, 32<<20)
	require.NoError(t, err)
	third.admission.Release()
	require.NoError(t, cfg.Save(cfg.QueryNodeCfg.LoadDynamicInflightMode.Key, "disabled"))
	setInflightRatio(t, "131072")
	expectBytes(64<<20, 0, 125<<20)
	second.admission.Release()
	expectBytes(32<<20, 0, 125<<20)
	first.admission.Release()
	expectBytes(0, 0, 0)
}

func TestDynamicWindowRechecksGPUWaiter(t *testing.T) {
	l := newControlledLoader(t, false, "enforce")
	active, err := testAdmit(t.Context(), l, &loadEstimate{FieldGpuMemorySize: []uint64{1}})
	require.NoError(t, err)
	defer active.admission.Release()
	samples := mockey.Mock(loadresource.GetSharedLoadOverheadLimit).Return(LoadResource{}, nil).Build()
	defer samples.UnPatch()
	plan := &Plan{native: newTestNativeLoad(t), loader: l, usage: profileUsage(1, 1)}
	plan.usage.InflightBytes = 64 << 20
	plan.usage.FieldGpuMemorySize = []uint64{1}
	l.pacer.window.target = 80 << 20
	l.pacer.window.sampledAt = time.Now()
	for range 3 {
		_, retry, err := plan.Admit(t.Context())
		require.ErrorIs(t, err, errGPULoadBusy)
		require.True(t, retry)
	}
	require.Equal(t, 1, samples.Times(), "unchanged GPU retries reuse the refusal")
	l.pacer.window.sampledAt = time.Now().Add(-3 * time.Second)
	_, _, err = plan.Admit(t.Context())
	require.ErrorIs(t, err, errGPULoadBusy)
	require.Equal(t, 2, samples.Times(), "stale samples force a fresh check")
	require.Equal(t, l.pacer.window.ceiling, l.pacer.window.target)
	l.pacer.window.target = 48 << 20
	l.pacer.window.sampledAt = time.Now()
	_, _, err = plan.Admit(t.Context())
	var oversized *oversizedLoadError
	require.ErrorAs(t, err, &oversized)
	require.Equal(t, 3, samples.Times(), "the smaller target requires placement checks")
	cfg := paramtable.Get()
	require.NoError(t, cfg.Save(cfg.QueryNodeCfg.LoadDynamicInflightMode.Key, "observe"))
	_, _, err = plan.Admit(t.Context())
	require.ErrorIs(t, err, errGPULoadBusy)
	l.pacer.window.ceiling = 48 << 20
	l.pacer.window.target = 48 << 20
	l.pacer.window.sampledAt = time.Now().Add(-3 * time.Second)
	_, _, err = plan.Admit(t.Context())
	require.ErrorIs(t, err, errGPULoadBusy)
	require.Equal(t, 4, samples.Times(), "observation must use the same GPU retry rules as disabled")
	require.NoError(t, cfg.Save(cfg.QueryNodeCfg.LoadDynamicInflightMode.Key, "enforce"))
	_, _, err = plan.Admit(t.Context())
	require.ErrorIs(t, err, errGPULoadBusy)
	require.Equal(t, 5, samples.Times(), "a mode change invalidates a cached refusal")
	_, _, err = plan.Admit(t.Context())
	require.ErrorIs(t, err, errGPULoadBusy)
	require.Equal(t, 6, samples.Times(), "enforcement needs a valid sample to reuse a refusal")
	active.admission.Release()
	grant, _, err := plan.Admit(t.Context())
	require.NoError(t, err)
	grant.Release()
}

func TestInflightObservationExcludesCacheRefusals(t *testing.T) {
	l := newControlledLoader(t, true, "observe")
	available := true
	defer mockey.Mock(loadresource.TryReserve).To(func(context.Context, LoadResource) (bool, error) {
		return available, nil
	}).Build().UnPatch()
	defer mockey.Mock(loadresource.Release).To(func(LoadResource) {}).Build().UnPatch()
	first, err := admitInflight(t.Context(), l, 32<<20)
	require.NoError(t, err)
	defer first.admission.Release()
	l.pacer.window.target = 48 << 20
	counter := metrics.QueryNodeLoadInflightEvents.WithLabelValues(paramtable.GetStringNodeID(), "would_block")
	before := testutil.ToFloat64(counter)

	available = false
	blocked, err := admitInflight(t.Context(), l, 32<<20)
	require.Error(t, err)
	require.True(t, blocked.RetryAdmission)
	require.True(t, l.pacer.window.interval.refused, "the dynamic byte check saw demand")
	require.Equal(t, before, testutil.ToFloat64(counter))

	available = true
	second, err := admitInflight(t.Context(), l, 32<<20)
	require.NoError(t, err)
	defer second.admission.Release()
	require.Equal(t, before+1, testutil.ToFloat64(counter), "two byte checks count once")
}

func TestInflightShrinkDuringCacheReservation(t *testing.T) {
	for _, mode := range []string{"observe", "enforce"} {
		t.Run(mode, func(t *testing.T) {
			l := newControlledLoader(t, true, mode)
			p := &l.pacer
			defer mockey.Mock(loadresource.LoadAdmissionPressure).Return(1.0, time.Second, true).Build().UnPatch()
			released := 0
			defer mockey.Mock(loadresource.Release).To(func(LoadResource) { released++ }).Build().UnPatch()
			defer mockey.Mock(loadresource.TryReserve).To(func(context.Context, LoadResource) (bool, error) {
				if p.inflight.count == 2 {
					for range 3 {
						p.sampleInflight(mode, inflightRatio(), p.window.ceiling)
					}
				}
				return true, nil
			}).Build().UnPatch()
			first, err := admitInflight(t.Context(), l, 32<<20)
			require.NoError(t, err)
			counter := metrics.QueryNodeLoadInflightEvents.WithLabelValues(paramtable.GetStringNodeID(), "would_block")
			before := testutil.ToFloat64(counter)
			second, err := admitInflight(t.Context(), l, 32<<20)
			if mode == "observe" {
				require.NoError(t, err)
				require.Equal(t, before+1, testutil.ToFloat64(counter))
				second.admission.Release()
			} else {
				require.ErrorIs(t, err, errInflightLimit)
				require.True(t, second.RetryAdmission)
			}
			require.Equal(t, 1, released)
			require.Equal(t, 1, p.inflight.weighted)
			first.admission.Release()
			require.Equal(t, 2, released)
			require.Zero(t, p.inflight)
			require.Zero(t, p.ledger)
		})
	}
}

func TestInflightRecoveryRechecksOversizedAndByteWaiters(t *testing.T) {
	l := newControlledLoader(t, false, "enforce")
	p := &l.pacer
	defer mockey.Mock(loadresource.LoadAdmissionPressure).Return(0.0, time.Duration(0), true).Build().UnPatch()
	first, err := admitInflight(t.Context(), l, 32<<20)
	require.NoError(t, err)
	defer first.admission.Release()
	p.window.target = 48 << 20
	_, err = admitInflight(t.Context(), l, 64<<20)
	var oversized *oversizedLoadError
	require.ErrorAs(t, err, &oversized)
	require.True(t, oversized.StillOversized())
	var hint scheduler.InflightHint
	var refused *inflightLoadError
	for range probeWindows {
		_, err = admitInflight(t.Context(), l, 32<<20)
		require.ErrorAs(t, err, &refused)
		for range recoverySamples {
			hint = p.sampleInflight("enforce", inflightRatio(), p.window.ceiling)
		}
	}
	require.EqualValues(t, 64<<20, hint.LimitBytes)
	require.True(t, refused.CanRetryAfter(hint))
	refused.waitForGPU = true
	require.True(t, refused.CanRetryAfter(hint), "a free GPU waiter can also become eligible")
	require.False(t, oversized.StillOversized())
	second, err := admitInflight(t.Context(), l, 32<<20)
	require.NoError(t, err)
	require.EqualValues(t, 64<<20, second.admission.InflightAtAdmission().LimitBytes)
	second.admission.Release()
	p.window.target = 48 << 20
	p.window.sampledAt = time.Now().Add(-3 * time.Second)
	require.False(t, oversized.StillOversized())
	require.EqualValues(t, 125<<20, p.window.target)
}

func TestInflightRecoveryWhileDraining(t *testing.T) {
	for name, size := range map[string]uint64{"fits static limit": 64 << 20, "exceeds static limit": 128 << 20} {
		t.Run(name, func(t *testing.T) {
			l := newControlledLoader(t, false, "enforce")
			p := &l.pacer
			defer mockey.Mock(loadresource.LoadAdmissionPressure).Return(0.0, time.Duration(0), true).Build().UnPatch()
			active, err := admitInflight(t.Context(), l, 16<<20)
			require.NoError(t, err)
			defer active.admission.Release()
			p.window.target = 48 << 20
			var drain *oversizedLoadError
			for range 2 {
				_, err = admitInflight(t.Context(), l, size)
				require.ErrorAs(t, err, &drain)
			}
			// Only the scheduler's size check runs while the first load drains.
			for range probeWindows {
				require.True(t, drain.StillOversized())
				for range recoverySamples {
					p.sampleInflight("enforce", inflightRatio(), p.window.ceiling)
				}
			}
			if size <= p.window.ceiling {
				require.False(t, drain.StillOversized())
				require.EqualValues(t, 64<<20, p.window.target)
			} else {
				require.True(t, drain.StillOversized())
				require.EqualValues(t, 48<<20, p.window.target)
			}
		})
	}
}

func TestInflightProbeSurvivesPeriodicMisses(t *testing.T) {
	l := newControlledLoader(t, false, "enforce")
	p := &l.pacer
	valid := true
	defer mockey.Mock(loadresource.LoadAdmissionPressure).To(func() (float64, time.Duration, bool) {
		return 0, 0, valid
	}).Build().UnPatch()
	active, err := admitInflight(t.Context(), l, 32<<20)
	require.NoError(t, err)
	defer active.admission.Release()
	p.window.target = 48 << 20
	// Simulate a scrape colliding with every 60th tick (15 seconds).
	for tick := 1; tick <= 170; tick++ {
		valid = tick%60 != 0
		if tick%60 == 1 && tick > 1 {
			p.window.sampledAt = time.Now().Add(-2 * inflightSamplePeriod)
		}
		p.window.interval.refused = true
		hint := p.sampleInflight("enforce", inflightRatio(), p.window.ceiling)
		if !valid {
			require.Equal(t, inflightHistory{probes: tick / 60 * 2}, p.window.history)
		}
		if hint.CheckBytes {
			require.Equal(t, 161, tick) // Two full windows per 15s, then two after the last gap.
			require.EqualValues(t, 64<<20, hint.LimitBytes)
			return
		}
	}
	t.Fatal("periodic misses prevented recovery")
}

func TestInflightSampleRejectsOldAndMissingCapacity(t *testing.T) {
	paramtable.Init()
	setInflightRatio(t, "1")
	cfg := paramtable.Get()
	key := cfg.QueryNodeCfg.LoadDynamicInflightMode.Key
	require.NoError(t, cfg.Save(key, "enforce"))
	t.Cleanup(func() { require.NoError(t, cfg.Reset(key)) })
	var p segmentLoadPacer
	p.currentLimit(capacitySample{bytes: 100, confirmed: true}, 1)
	p.window.target = 20
	defer mockey.Mock(loadresource.LoadAdmissionPressure).Return(1.0, time.Second, true).Build().UnPatch()
	capacity := uint64(100)
	defer mockey.Mock(hardware.GetMemoryCountWithStatus).To(func() (uint64, bool) { return capacity, capacity != 0 }).Build().UnPatch()
	require.EqualValues(t, 20, p.currentLimit(capacitySample{bytes: 80, confirmed: true}, 1))
	require.Zero(t, p.sampleInflight("enforce", 1, 100))
	require.EqualValues(t, 20, p.window.target)
	capacity = 80
	require.EqualValues(t, 20, p.currentLimit(capacitySample{bytes: 100, confirmed: true}, 1), "precheck read the old capacity before the shrink")
	capacity = 100
	require.EqualValues(t, 100, p.currentLimit(capacitySample{bytes: 100, confirmed: true}, 1), "a confirmed increase resets the target")
	p.currentLimit(capacitySample{bytes: 80, confirmed: true}, 1)
	p.window.target = 20
	capacity = 0
	missed := metrics.QueryNodeLoadInflightEvents.WithLabelValues(paramtable.GetStringNodeID(), "missed")
	before := testutil.ToFloat64(missed)
	require.Zero(t, p.sampleInflight("enforce", 1, 80))
	require.Equal(t, before+1, testutil.ToFloat64(missed))
	require.EqualValues(t, 20, p.window.target)
	require.NoError(t, cfg.Save(key, "observe"))
	p.currentLimit(capacitySample{bytes: 80, confirmed: true}, 1)
	p.window.target = 20
	require.EqualValues(t, 100, p.currentLimit(capacitySample{bytes: 100, confirmed: true}, 1), "a failed resample cannot alter static admission")
}

func TestInflightFallbackHonorsLowerRatio(t *testing.T) {
	paramtable.Init()
	cfg := paramtable.Get()
	key := cfg.QueryNodeCfg.LoadDynamicInflightMode.Key
	require.NoError(t, cfg.Save(key, "enforce"))
	t.Cleanup(func() { require.NoError(t, cfg.Reset(key)) })
	defer mockey.Mock(hardware.GetMemoryCountWithStatus).Return(uint64(128<<30), false).Build().UnPatch()
	defer mockey.Mock(loadresource.LoadAdmissionPressure).Return(0.0, time.Duration(0), true).Build().UnPatch()

	for _, path := range []string{"admission", "sampler"} {
		t.Run(path, func(t *testing.T) {
			var p segmentLoadPacer
			p.currentLimit(capacitySample{bytes: 32 << 30, confirmed: true}, 0.5)
			apply := func(ratio string) {
				setInflightRatio(t, ratio)
				if path == "sampler" {
					p.sampleInflight("enforce", inflightRatio(), p.window.ceiling)
				} else {
					p.currentLimit(sampleCapacity(), inflightRatio())
				}
			}
			apply("0.25")
			require.EqualValues(t, 8<<30, p.window.target)
			apply("0.5")
			require.EqualValues(t, 8<<30, p.window.ceiling, "unconfirmed growth")
			apply("0.0625") // Host-based limit now equals the previous ceiling.
			require.EqualValues(t, 2<<30, p.window.ceiling)
			require.EqualValues(t, 32<<30, p.window.capacity)
		})
	}
}

func TestInflightFallbackMemoryCannotConfirmGrowth(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("MEM_LIMIT is read on Linux")
	}
	paramtable.Init()
	setInflightRatio(t, "1")
	cfg := paramtable.Get()
	key := cfg.QueryNodeCfg.LoadDynamicInflightMode.Key
	require.NoError(t, cfg.Save(key, "enforce"))
	t.Cleanup(func() { require.NoError(t, cfg.Reset(key)) })
	defer mockey.Mock(loadresource.LoadAdmissionPressure).Return(0.0, time.Duration(0), true).Build().UnPatch()

	t.Setenv("MEM_LIMIT", "128Mi")
	var p segmentLoadPacer
	p.currentLimit(sampleCapacity(), 1)
	p.window.target = 48 << 20
	p.window.sampledAt = time.Now()
	t.Setenv("MEM_LIMIT", "invalid")
	host := sampleCapacity()
	require.False(t, host.confirmed)
	require.Greater(t, host.bytes, p.window.ceiling)
	require.Zero(t, p.sampleInflight("enforce", 1, p.window.ceiling))
	require.EqualValues(t, 48<<20, p.currentLimit(host, 1))
	p.window.sampledAt = time.Now().Add(-inflightStaleAfter - time.Second)
	initial := inflightLimit(128<<20, 0.4)
	require.EqualValues(t, initial, p.currentLimit(host, 1), "restart at the last confirmed capacity")
	require.EqualValues(t, initial, p.currentLimit(host, 1), "a second failed lookup still cannot raise the target")

	require.NoError(t, cfg.Save(key, "observe"))
	require.Equal(t, host.bytes, p.currentLimit(host, 1), "observation preserves static admission")
	p.sampleInflight("observe", 1, p.window.ceiling)
	gauge := metrics.QueryNodeLoadInflightBytes.WithLabelValues(paramtable.GetStringNodeID(), "limit")
	require.Equal(t, float64(host.bytes), testutil.ToFloat64(gauge))
	require.EqualValues(t, 128<<20, p.window.ceiling)
	require.NoError(t, cfg.Save(key, "enforce"))
	require.EqualValues(t, initial, p.currentLimit(host, 1), "switching modes cannot confirm an expansion")
	t.Setenv("MEM_LIMIT", "256Mi")
	require.EqualValues(t, 256<<20, p.currentLimit(sampleCapacity(), 1))
}

func TestInflightWindowIgnoresZeroWeightAndMissedSamples(t *testing.T) {
	l := newControlledLoader(t, false, "enforce")
	p := &l.pacer
	valid := true
	defer mockey.Mock(loadresource.LoadAdmissionPressure).To(func() (float64, time.Duration, bool) {
		return 1, time.Second, valid
	}).Build().UnPatch()
	first, err := admitInflight(t.Context(), l, 32<<20)
	require.NoError(t, err)
	defer first.admission.Release()
	zero, err := admitInflight(t.Context(), l, 0)
	require.NoError(t, err)
	defer zero.admission.Release()
	for range 3 {
		p.sampleInflight("enforce", inflightRatio(), p.window.ceiling)
	}
	for _, ok := range []bool{true, true, false, true, true} {
		short, err := admitInflight(t.Context(), l, 32<<20)
		require.NoError(t, err)
		short.admission.Release()
		valid = ok
		p.sampleInflight("enforce", inflightRatio(), p.window.ceiling)
		require.EqualValues(t, 125<<20, p.window.target)
	}
	short, err := admitInflight(t.Context(), l, 32<<20)
	require.NoError(t, err)
	short.admission.Release()
	p.sampleInflight("enforce", inflightRatio(), p.window.ceiling)
	require.EqualValues(t, 48<<20, p.window.target)
}
