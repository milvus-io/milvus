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

import "time"

const (
	inflightSamplePeriod = 250 * time.Millisecond
	inflightStaleAfter   = 2 * time.Second
	inflightCooldown     = 5 * time.Second
	recoverySamples      = int(inflightCooldown / inflightSamplePeriod)
	probeWindows         = int(30 * time.Second / inflightCooldown)
)

// Keep sub-sample peaks, including provisional cache reservations.
type inflightInterval struct {
	peak       uint64
	overlapped bool // At least two positive charges at the same time.
	refused    bool // Byte pressure only.
}

type inflightWindow struct {
	mode            string
	ceiling, target uint64
	sampledAt       time.Time
	nextChange      time.Time
	interval        inflightInterval
	history         inflightHistory
}

type inflightHistory struct {
	busyPeaks [2]uint64
	healthy   int
	peak      uint64
	refused   bool
	probes    int
}

func (w *inflightWindow) stale(now time.Time) bool {
	return !w.sampledAt.IsZero() && now.Sub(w.sampledAt) > inflightStaleAfter
}

func (w *inflightWindow) limit() uint64 {
	if w.mode == "enforce" {
		return w.target
	}
	return w.ceiling
}

// Refresh on admission as well as on ticks. A stalled sampler must not leave
// a reduced limit in effect, even while a single oversized load is draining.
func (w *inflightWindow) refresh(now time.Time, mode string, ceiling uint64) uint64 {
	switch {
	case ceiling == 0 || (mode != "observe" && mode != "enforce"):
		*w = inflightWindow{}
		return ceiling
	case w.mode != mode || ceiling > w.ceiling || w.stale(now):
		*w = inflightWindow{mode: mode, ceiling: ceiling, target: ceiling}
	case ceiling < w.ceiling:
		w.ceiling, w.target = ceiling, min(ceiling, w.target)
		w.history = inflightHistory{}
		w.interval = inflightInterval{}
	}
	return w.limit()
}

// A positive oldest wait implies a pending native request. Saturation alone
// is normal during a load and must not reduce the window.
func (w *inflightWindow) sample(now time.Time, utilization float64, oldestWait time.Duration, activity inflightInterval) {
	gap := !w.sampledAt.IsZero() && now.Sub(w.sampledAt) > inflightSamplePeriod*3/2
	w.sampledAt = now
	if gap {
		// A refusal or peak from before the gap cannot start a new streak.
		w.history = inflightHistory{}
		return
	}
	h := &w.history
	next := w.target
	switch {
	case utilization >= 0.85 && oldestWait >= 150*time.Millisecond && activity.overlapped:
		peaks := h.busyPeaks
		*h = inflightHistory{busyPeaks: [2]uint64{peaks[1], activity.peak}}
		if peaks[0] != 0 && !now.Before(w.nextChange) {
			peak := min(w.target, max(peaks[0], peaks[1], activity.peak))
			// floor(3*peak/4) without overflowing the byte counter.
			next = max(min(w.ceiling, 32<<20), peak/4*3+peak%4*3/4)
		}
	case utilization < 0.70 && oldestWait < 5*time.Millisecond:
		h.busyPeaks = [2]uint64{}
		h.healthy++
		h.peak = max(h.peak, activity.peak)
		h.refused = h.refused || activity.refused
		if h.healthy >= recoverySamples && !now.Before(w.nextChange) {
			if h.refused {
				h.probes++
				// A pair that does not fit may never reach 80% of the target.
				if h.peak >= w.target-w.target/5 || h.probes >= probeWindows {
					next += min(w.ceiling-w.target, max(uint64(16<<20), w.ceiling/64))
				}
			} else {
				h.probes = 0
			}
			*h = inflightHistory{probes: h.probes}
		}
	default:
		*h = inflightHistory{}
	}
	if next != w.target {
		w.target = next
		w.nextChange = now.Add(inflightCooldown)
		*h = inflightHistory{}
	}
}
