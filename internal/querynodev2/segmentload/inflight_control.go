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
	"time"

	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func dynamicInflightMode() string {
	return paramtable.Get().QueryNodeCfg.LoadDynamicInflightMode.GetValue()
}

func loadInflightPolicy() inflightPolicy {
	cfg := &paramtable.Get().QueryNodeCfg
	return inflightPolicy{
		minRatio:      cfg.LoadMinInflightRatio.GetAsFloat(),
		decreaseRatio: cfg.LoadDecreaseRatio.GetAsFloat(),
		increaseRatio: cfg.LoadIncreaseRatio.GetAsFloat(),
		pressureWait:  time.Duration(cfg.LoadPressureWaitMs.GetAsInt64()) * time.Millisecond,
	}
}

// A failed container lookup can return host memory. Keep the status with
// the value so a fallback cannot trigger a second lookup under the pacer lock.
type capacitySample struct {
	bytes     uint64
	confirmed bool
}

func sampleCapacity() capacitySample {
	n, ok := hardware.GetMemoryCountWithStatus()
	return capacitySample{bytes: n, confirmed: ok}
}

// A lower ratio can take effect during a lookup failure. An increase must
// wait for a confirmed capacity, even when the host has more memory.
func (w *inflightWindow) fallbackCeiling(ratio float64) uint64 {
	return min(w.ceiling, inflightLimit(w.capacity, ratio))
}

// currentLimit runs under the pacer lock for provisional, final and drain checks.
func (p *segmentLoadPacer) currentLimit(capacity capacitySample, ratio float64) uint64 {
	if ratio == 0 && p.window.mode == "" {
		return 0
	}
	w := &p.window
	mode := dynamicInflightMode()
	static := inflightLimit(capacity.bytes, ratio)
	ceiling := static
	// Prechecks and drains read capacity before locking. Confirm an expansion
	// before letting an older reading erase a more recent reduction.
	if mode != "disabled" && w.ceiling != 0 {
		if capacity.confirmed && ceiling > w.ceiling {
			capacity = sampleCapacity()
			if ratio != inflightRatio() {
				capacity.bytes, ceiling = w.capacity, w.ceiling
			} else {
				ceiling = inflightLimit(capacity.bytes, ratio)
			}
		}
		if !capacity.confirmed {
			capacity.bytes, ceiling = w.capacity, w.fallbackCeiling(ratio)
		}
	}
	limit := p.refreshWindow(time.Now(), mode, capacity.bytes, ceiling)
	if mode == "observe" {
		return static
	}
	return limit
}

// Refresh on admission as well as on ticks. A stalled sampler must not leave
// a reduced limit in effect, even while a single oversized load is draining.
func (p *segmentLoadPacer) refreshWindow(now time.Time, mode string, capacity, ceiling uint64) uint64 {
	w := &p.window
	stale := w.stale(now)
	switch {
	case ceiling == 0 || (mode != "observe" && mode != "enforce"):
		*w = inflightWindow{}
		return ceiling
	case w.mode != mode || (stale && p.inflight.count == 0):
		initial := inflightLimit(capacity, paramtable.Get().QueryNodeCfg.LoadInitialInflightRatio.GetAsFloat())
		target := min(ceiling, max(loadInflightPolicy().floor(capacity, ceiling), initial))
		*w = inflightWindow{mode: mode, ceiling: ceiling, target: target, startedAt: now}
	case stale || ceiling > w.ceiling:
		// Losing pressure samples during a load must not pin a reduced target.
		*w = inflightWindow{mode: mode, ceiling: ceiling, target: ceiling, startedAt: now}
	case ceiling < w.ceiling:
		w.ceiling, w.target = ceiling, min(ceiling, w.target)
		w.history = inflightHistory{}
		w.interval = inflightInterval{}
	}
	w.capacity = capacity
	if mode == "enforce" {
		return w.target
	}
	return ceiling
}

func (w *inflightWindow) retryLimit() uint64 {
	if w.mode == "enforce" {
		return w.target
	}
	return 0
}

func (p *segmentLoadPacer) chargeInflight(next inflightLoads) {
	p.inflight = next
	if p.window.mode != "" {
		p.window.interval.track(next)
	}
}

func (i *inflightInterval) track(loads inflightLoads) {
	i.peak = max(i.peak, loads.usedBytes())
	i.overlapped = i.overlapped || loads.weighted >= 2
}

// StartInflightControl binds the sampler's lifetime to the physical scheduler.
func (l *Loader) StartInflightControl(s *scheduler.Scheduler) {
	p := &l.pacer
	var reporting bool
	s.StartInflightSampler(inflightSamplePeriod, func(queued bool) scheduler.InflightHint {
		mode, ratio := dynamicInflightMode(), inflightRatio()
		dynamic := mode != "disabled" && ratio > 0
		p.mu.Lock()
		if !dynamic {
			p.window = inflightWindow{}
		}
		ceiling := p.window.ceiling
		active := queued || p.inflight.count > 0 || p.window.interval.peak != 0 || p.window.interval.refused
		used := p.inflight.usedBytes()
		p.mu.Unlock()
		if !active {
			if reporting {
				reportInflight(0, 0, 0)
				reporting = false
			}
			return scheduler.InflightHint{}
		}
		reporting = true
		if dynamic {
			return p.sampleInflight(mode, ratio, ceiling)
		}
		var limit uint64
		if ratio > 0 {
			limit = inflightLimit(sampleCapacity().bytes, ratio)
		}
		reportInflight(used, 0, limit)
		return scheduler.InflightHint{}
	})
}

func (p *segmentLoadPacer) sampleInflight(mode string, ratio float64, previousCeiling uint64) scheduler.InflightHint {
	// Neither native queue inspection nor capacity sampling holds either Go lock.
	started := time.Now()
	capacity := sampleCapacity()
	utilization, wait, ok := loadresource.LoadAdmissionPressure()
	policy := loadInflightPolicy()

	p.mu.Lock()
	now := time.Now()
	w := &p.window
	// A concurrent admission may already have seen a newer container limit.
	if mode != dynamicInflightMode() || ratio != inflightRatio() || previousCeiling != w.ceiling {
		p.mu.Unlock()
		return scheduler.InflightHint{}
	}
	previous := w.retryLimit()
	limit := inflightLimit(capacity.bytes, ratio)
	if capacity.confirmed {
		p.refreshWindow(now, mode, capacity.bytes, limit)
	} else {
		p.refreshWindow(now, mode, w.capacity, w.fallbackCeiling(ratio))
	}
	before := w.target
	activity := w.interval
	w.interval = inflightInterval{}
	w.interval.track(p.inflight)
	valid := ok && capacity.confirmed && now.Sub(started) <= inflightSamplePeriod
	if valid {
		w.sample(now, utilization, wait, activity, policy)
	} else {
		w.history = inflightHistory{}
	}
	used, target := p.inflight.usedBytes(), w.target
	gpuFree := p.inflight.gpuLoads == 0
	if capacity.bytes == 0 {
		target, limit = 0, 0
	} else if mode == "enforce" {
		limit = target
	}
	p.mu.Unlock()

	reportInflight(used, target, limit)
	id := paramtable.GetStringNodeID()
	switch {
	case !valid:
		metrics.QueryNodeLoadInflightEvents.WithLabelValues(id, "missed").Inc()
	case target < before:
		metrics.QueryNodeLoadInflightEvents.WithLabelValues(id, "decrease").Inc()
	case target > before:
		metrics.QueryNodeLoadInflightEvents.WithLabelValues(id, "increase").Inc()
	}
	if mode == "enforce" && previous != 0 && limit > previous {
		return scheduler.InflightHint{CheckBytes: true, CheckGPU: gpuFree, LimitBytes: limit, UsedBytes: used}
	}
	return scheduler.InflightHint{}
}

func reportInflight(used, target, limit uint64) {
	id := paramtable.GetStringNodeID()
	metrics.QueryNodeLoadInflightBytes.WithLabelValues(id, "used").Set(float64(used))
	metrics.QueryNodeLoadInflightBytes.WithLabelValues(id, "target").Set(float64(target))
	metrics.QueryNodeLoadInflightBytes.WithLabelValues(id, "limit").Set(float64(limit))
}
