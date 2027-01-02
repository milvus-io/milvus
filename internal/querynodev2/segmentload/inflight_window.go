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
	minInflightBytes     = 32 << 20
	inflightSamplePeriod = 250 * time.Millisecond
	inflightStaleAfter   = 2 * time.Second
	inflightCooldown     = 5 * time.Second
	recoverySamples      = int(inflightCooldown / inflightSamplePeriod)
	probeWindows         = int(30 * time.Second / inflightCooldown)
)

type inflightPolicy struct {
	minRatio, decreaseRatio, increaseRatio float64
	pressureWait                           time.Duration
}

func (p inflightPolicy) floor(capacity, ceiling uint64) uint64 {
	return min(ceiling, max(minInflightBytes, inflightLimit(capacity, p.minRatio)))
}

// Keep sub-sample peaks, including provisional cache reservations.
type inflightInterval struct {
	peak       uint64
	overlapped bool // At least two positive charges at the same time.
	refused    bool // Byte pressure only.
}

type inflightWindow struct {
	mode                 string
	capacity             uint64
	ceiling, target      uint64
	startedAt, sampledAt time.Time
	nextChange           time.Time
	interval             inflightInterval
	history              inflightHistory
}

type inflightHistory struct {
	busyPeaks [2]uint64
	healthy   int
	peak      uint64
	refused   bool
	probes    int
}

// A missed tick breaks the current streak, but completed probe windows
// still count if the next sample confirms that the queue is healthy.
func (h *inflightHistory) resetStreak() {
	*h = inflightHistory{probes: h.probes}
}

func (w *inflightWindow) stale(now time.Time) bool {
	last := w.sampledAt
	if last.IsZero() {
		last = w.startedAt
	}
	return !last.IsZero() && now.Sub(last) > inflightStaleAfter
}

// A positive oldest wait implies a pending native request. Saturation alone
// is normal during a load and must not reduce the window.
func (w *inflightWindow) sample(now time.Time, utilization float64, oldestWait time.Duration, activity inflightInterval, policy inflightPolicy) {
	elapsed := now.Sub(w.sampledAt)
	gap := !w.sampledAt.IsZero() && elapsed > inflightSamplePeriod*3/2
	w.sampledAt = now
	floor := policy.floor(w.capacity, w.ceiling)
	if w.target < floor {
		// A raised floor applies on the next valid sample, even during cooldown.
		w.target = floor
		w.history = inflightHistory{}
		return
	}
	h := &w.history
	healthy := utilization < 0.70 && oldestWait < 5*time.Millisecond
	if gap {
		// Discard the interval across the gap. Only tolerate one missed tick.
		if !healthy || elapsed > inflightSamplePeriod*5/2 {
			h.probes = 0
		}
		h.resetStreak()
		return
	}
	next := w.target
	switch {
	case utilization >= 0.85 && oldestWait >= policy.pressureWait && activity.overlapped:
		peaks := h.busyPeaks
		*h = inflightHistory{busyPeaks: [2]uint64{peaks[1], activity.peak}}
		if peaks[0] != 0 && !now.Before(w.nextChange) {
			peak := min(w.target, max(peaks[0], peaks[1], activity.peak))
			next = max(floor, peak-min(peak, inflightLimit(peak, policy.decreaseRatio)))
		}
	case healthy:
		h.busyPeaks = [2]uint64{}
		h.healthy++
		h.peak = max(h.peak, activity.peak)
		h.refused = h.refused || activity.refused
		if h.healthy >= recoverySamples && !now.Before(w.nextChange) {
			if h.refused {
				h.probes++
				// A pair that does not fit may never reach 80% of the target.
				if h.peak >= w.target-w.target/5 || h.probes >= probeWindows {
					step := max(uint64(16<<20), inflightLimit(w.ceiling, policy.increaseRatio))
					next += min(w.ceiling-w.target, step)
				}
			} else {
				h.probes = 0
			}
			h.resetStreak()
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
