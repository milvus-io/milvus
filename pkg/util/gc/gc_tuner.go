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

package gc

import (
	"context"
	"math"
	"os"
	"runtime"
	"strconv"
	"sync"
	"time"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/logutil"
)

var (
	f    *finalizer
	once sync.Once

	defaultGOGC              int
	previousGOGC             uint32
	minGOGC                  uint32
	maxGOGC                  uint32
	memoryThreshold          uint64
	initialStrictMemoryLimit int64 = math.MaxInt64
	memoryLimitBytes         int64 = math.MaxInt64
	memoryLimitActive        bool
	setMemoryLimitFn         func(int64) int64

	action func(uint32)
)

const (
	// Relaxed GOGC tuning thresholds when Go's native GOMEMLIMIT is active as
	// the OOM safety net and non-Go memory does not dominate the container:
	// - usageRatio <= 0.65: floor at 100 (allow rawGoGC up to maxGOGC)
	// - usageRatio in (0.65, 0.80]: smoothly taper floor from 100 down to 80
	// - usageRatio in (0.80, 1.00): smoothly taper floor from 80 down to minGOGC
	// - usageRatio >= 1.00: clamp to minGOGC
	gcRelaxedHighFloorRatio = 0.65
	gcRelaxedLowFloorRatio  = 0.80
	gcRelaxedHighFloor      = 100.0
	gcRelaxedLowFloor       = 80.0

	// Dynamic Go-only GOMEMLIMIT safeguards for mixed Go + C++ (SegCore/jemalloc) roles:
	// - gcMinGoMemoryLimitBytes prevents setting <= 0 or thrashing when non-Go memory spikes.
	// - Hysteresis (> 64 MiB or > 5%) avoids redundant debug.SetMemoryLimit updates on small RSS jitter.
	// - When non-Go memory exceeds 30% of memoryThreshold, disable relaxed floorGoGC and fall back to rawGoGC.
	gcMinGoMemoryLimitBytes      int64   = 64 << 20
	gcMemoryLimitHysteresisBytes int64   = 64 << 20
	gcMemoryLimitHysteresisRatio float64 = 0.05
	gcHighNonGoRatio             float64 = 0.30
)

type finalizer struct {
	ref *finalizerRef
}

type finalizerRef struct {
	parent *finalizer
}

// just a finializer to handle go gc
func finalizerHandler(f *finalizerRef) {
	optimizeGOGC()
	runtime.SetFinalizer(f, finalizerHandler)
}

func clampGOGC(val, minVal, maxVal uint32) uint32 {
	if maxVal < minVal {
		return minVal
	}
	if val < minVal {
		return minVal
	}
	if val > maxVal {
		return maxVal
	}
	return val
}

// computeTargetGOGC calculates the next GOGC percent from heap usage, total
// process/container memory usage, and the configured memory threshold.
// When memLimitActive is true (Go's native GOMEMLIMIT is set to threshold),
// GOGC stays relaxed in [80, 100] (or higher when utilization is low) across
// safe memory watermarks and tapers smoothly toward minGC as totaluse
// approaches threshold, avoiding unnecessary frequent GC cycles on large live heaps.
func computeTargetGOGC(heapuse, totaluse, threshold uint64, minGC, maxGC uint32, memLimitActive bool) uint32 {
	if threshold == 0 {
		return clampGOGC(uint32(defaultGOGC), minGC, maxGC)
	}
	if totaluse >= threshold {
		return minGC
	}
	if heapuse == 0 {
		return clampGOGC(maxGC, minGC, maxGC)
	}

	headroom := threshold - totaluse
	rawGoGC := math.Floor(float64(headroom) / float64(heapuse) * 100.0)
	if !memLimitActive {
		if rawGoGC < 0 {
			return minGC
		}
		if rawGoGC > float64(maxGC) {
			return clampGOGC(maxGC, minGC, maxGC)
		}
		return clampGOGC(uint32(rawGoGC), minGC, maxGC)
	}

	usageRatio := float64(totaluse) / float64(threshold)
	var floorGoGC float64
	switch {
	case usageRatio <= gcRelaxedHighFloorRatio:
		floorGoGC = gcRelaxedHighFloor
	case usageRatio <= gcRelaxedLowFloorRatio:
		t := (usageRatio - gcRelaxedHighFloorRatio) / (gcRelaxedLowFloorRatio - gcRelaxedHighFloorRatio)
		floorGoGC = gcRelaxedHighFloor - t*(gcRelaxedHighFloor-gcRelaxedLowFloor)
	default:
		t := (usageRatio - gcRelaxedLowFloorRatio) / (1.0 - gcRelaxedLowFloorRatio)
		minFloor := float64(minGC)
		if minFloor > gcRelaxedLowFloor {
			minFloor = gcRelaxedLowFloor
		}
		floorGoGC = gcRelaxedLowFloor - t*(gcRelaxedLowFloor-minFloor)
	}

	target := math.Floor(math.Max(rawGoGC, floorGoGC))
	if target < 0 {
		return minGC
	}
	if target > float64(maxGC) {
		return clampGOGC(maxGC, minGC, maxGC)
	}
	return clampGOGC(uint32(target), minGC, maxGC)
}

// computeGoFootprint returns the Go runtime memory footprint counted by Go's
// native GOMEMLIMIT (m.Sys - m.HeapReleased).
func computeGoFootprint(m *runtime.MemStats) uint64 {
	if m == nil || m.Sys <= m.HeapReleased {
		return 0
	}
	return m.Sys - m.HeapReleased
}

// computeNonGoMemory estimates process memory outside the Go runtime (such as
// C++ SegCore / jemalloc / mmap allocations).
func computeNonGoMemory(totaluse, goFootprint uint64) uint64 {
	if totaluse <= goFootprint {
		return 0
	}
	return totaluse - goFootprint
}

// computeEffectiveGoLimit computes the Go-only soft memory limit as
// min(initialStrictLimit, max(minFloor, threshold - nonGo)) so Go's GOMEMLIMIT
// accounts for non-Go C++ memory and never loosens an operator-set stricter limit.
func computeEffectiveGoLimit(threshold, nonGo uint64, initialStrictLimit int64) int64 {
	if threshold == 0 {
		if initialStrictLimit > 0 && initialStrictLimit < math.MaxInt64 {
			return initialStrictLimit
		}
		return math.MaxInt64
	}

	minLimit := gcMinGoMemoryLimitBytes
	if threshold < uint64(minLimit) {
		minLimit = int64(threshold)
	}
	if minLimit < 1 {
		minLimit = 1
	}

	var desired int64
	if nonGo >= threshold {
		desired = minLimit
	} else {
		diff := threshold - nonGo
		if diff > math.MaxInt64 {
			desired = math.MaxInt64
		} else {
			desired = int64(diff)
		}
		if desired < minLimit {
			desired = minLimit
		}
	}

	if initialStrictLimit > 0 && initialStrictLimit < desired {
		desired = initialStrictLimit
	}
	return desired
}

func shouldUpdateMemoryLimit(current, desired int64) bool {
	if desired <= 0 || desired == math.MaxInt64 {
		return false
	}
	if current <= 0 || current == math.MaxInt64 {
		return true
	}
	if current == desired {
		return false
	}
	delta := current - desired
	if delta < 0 {
		delta = -delta
	}
	if delta > gcMemoryLimitHysteresisBytes {
		return true
	}
	return float64(delta) > float64(current)*gcMemoryLimitHysteresisRatio
}

// computeEffectiveThreshold aligns the GOGC watermark threshold with the active
// Go memory limit so a stricter operator-set GOMEMLIMIT also tightens GOGC.
func computeEffectiveThreshold(threshold, nonGo uint64, effectiveGoLimit int64, memLimitActive bool) uint64 {
	if !memLimitActive || effectiveGoLimit <= 0 || effectiveGoLimit == math.MaxInt64 {
		return threshold
	}
	limitU64 := uint64(effectiveGoLimit)
	if nonGo > math.MaxUint64-limitU64 {
		return threshold
	}
	sum := nonGo + limitU64
	if threshold == 0 || sum < threshold {
		return sum
	}
	return threshold
}

// shouldRelaxGOGC enables relaxed floorGoGC only when GOMEMLIMIT is active and
// non-Go memory does not exceed gcHighNonGoRatio (30%) of memoryThreshold.
func shouldRelaxGOGC(threshold, nonGo uint64, memLimitActive bool) bool {
	if !memLimitActive || threshold == 0 {
		return false
	}
	return float64(nonGo) <= float64(threshold)*gcHighNonGoRatio
}

func initMemoryLimit(threshold, nonGo uint64, setMemoryLimit func(int64) int64) (initialStrict int64, activeLimit int64, active bool) {
	if setMemoryLimit == nil || threshold == 0 || threshold > math.MaxInt64 {
		return math.MaxInt64, math.MaxInt64, false
	}
	current := setMemoryLimit(-1)
	initialStrict = math.MaxInt64
	if current > 0 && current < math.MaxInt64 {
		initialStrict = current
	}
	desired := computeEffectiveGoLimit(threshold, nonGo, initialStrict)
	if current > 0 && current <= desired {
		// Preserve an explicitly stricter (or equal) operator-configured GOMEMLIMIT.
		return initialStrict, current, true
	}
	setMemoryLimit(desired)
	return initialStrict, desired, true
}

func applyMemoryLimit(threshold uint64, setMemoryLimit func(int64) int64) (int64, bool) {
	_, activeLimit, active := initMemoryLimit(threshold, 0, setMemoryLimit)
	return activeLimit, active
}

type tuneStepResult struct {
	nonGo              uint64
	effectiveGoLimit   int64
	memoryLimitUpdated bool
	effectiveThreshold uint64
	relaxedGOGC        bool
	newGoGC            uint32
}

func evaluateTuneStep(
	heapuse, goFootprint, totaluse, threshold uint64,
	minGC, maxGC uint32,
	initialStrict, currentLimit int64,
	memLimitActive bool,
	setMemoryLimit func(int64) int64,
) tuneStepResult {
	nonGo := computeNonGoMemory(totaluse, goFootprint)
	effectiveGoLimit := currentLimit
	updated := false
	if memLimitActive && setMemoryLimit != nil && threshold > 0 {
		desired := computeEffectiveGoLimit(threshold, nonGo, initialStrict)
		if shouldUpdateMemoryLimit(currentLimit, desired) {
			setMemoryLimit(desired)
			effectiveGoLimit = desired
			updated = true
		}
	}
	effectiveThreshold := computeEffectiveThreshold(threshold, nonGo, effectiveGoLimit, memLimitActive)
	relaxed := shouldRelaxGOGC(threshold, nonGo, memLimitActive)
	newGoGC := computeTargetGOGC(heapuse, totaluse, effectiveThreshold, minGC, maxGC, relaxed)
	return tuneStepResult{
		nonGo:              nonGo,
		effectiveGoLimit:   effectiveGoLimit,
		memoryLimitUpdated: updated,
		effectiveThreshold: effectiveThreshold,
		relaxedGOGC:        relaxed,
		newGoGC:            newGoGC,
	}
}

func optimizeGOGC() {
	var m runtime.MemStats
	// This will trigger a STW so be careful
	runtime.ReadMemStats(&m)

	heapuse := m.HeapInuse
	goFootprint := computeGoFootprint(&m)
	totaluse := hardware.GetUsedMemoryCount()
	step := evaluateTuneStep(
		heapuse, goFootprint, totaluse, memoryThreshold,
		minGOGC, maxGOGC,
		initialStrictMemoryLimit, memoryLimitBytes,
		memoryLimitActive, setMemoryLimitFn,
	)
	if step.memoryLimitUpdated {
		memoryLimitBytes = step.effectiveGoLimit
	}
	newGoGC := step.newGoGC

	action(newGoGC)

	// currently we assume 20 ms as long gc pause
	if (m.PauseNs[(m.NumGC+255)%256] / uint64(time.Millisecond)) < 20 {
		mlog.Debug(context.TODO(), "GC Tune done", mlog.Uint32("previous GOGC", previousGOGC),
			mlog.Uint64("heapuse ", logutil.ToMB(heapuse)),
			mlog.Uint64("goFootprint", logutil.ToMB(goFootprint)),
			mlog.Uint64("nonGoMemory", logutil.ToMB(step.nonGo)),
			mlog.Uint64("total memory", logutil.ToMB(totaluse)),
			mlog.Uint64("memoryThreshold", logutil.ToMB(memoryThreshold)),
			mlog.Uint64("effectiveThreshold", logutil.ToMB(step.effectiveThreshold)),
			mlog.Int64("memoryLimit", memoryLimitBytes),
			mlog.Bool("memoryLimitActive", memoryLimitActive),
			mlog.Bool("relaxedGOGC", step.relaxedGOGC),
			mlog.Uint64("next GC", logutil.ToMB(m.NextGC)),
			mlog.Uint32("new GOGC", newGoGC),
			mlog.Duration("gc-pause", time.Duration(m.PauseNs[(m.NumGC+255)%256])),
			mlog.Uint64("gc-pause-end", m.PauseEnd[(m.NumGC+255)%256]),
		)
	} else {
		mlog.Warn(context.TODO(), "GC Tune done, and the gc is slow", mlog.Uint32("previous GOGC", previousGOGC),
			mlog.Uint64("heapuse ", logutil.ToMB(heapuse)),
			mlog.Uint64("goFootprint", logutil.ToMB(goFootprint)),
			mlog.Uint64("nonGoMemory", logutil.ToMB(step.nonGo)),
			mlog.Uint64("total memory", logutil.ToMB(totaluse)),
			mlog.Uint64("memoryThreshold", logutil.ToMB(memoryThreshold)),
			mlog.Uint64("effectiveThreshold", logutil.ToMB(step.effectiveThreshold)),
			mlog.Int64("memoryLimit", memoryLimitBytes),
			mlog.Bool("memoryLimitActive", memoryLimitActive),
			mlog.Bool("relaxedGOGC", step.relaxedGOGC),
			mlog.Uint64("next GC", logutil.ToMB(m.NextGC)),
			mlog.Uint32("new GOGC", newGoGC),
			mlog.Duration("gc-pause", time.Duration(m.PauseNs[(m.NumGC+255)%256])),
			mlog.Uint64("gc-pause-end", m.PauseEnd[(m.NumGC+255)%256]),
		)
	}
	previousGOGC = newGoGC
}

func NewTuner(targetPercent float64, minimumGOGCConfig uint32, maximumGOGCConfig uint32, fn func(uint322 uint32)) *finalizer {
	return NewTunerWithMemoryLimit(targetPercent, minimumGOGCConfig, maximumGOGCConfig, fn, nil)
}

func NewTunerWithMemoryLimit(targetPercent float64, minimumGOGCConfig uint32, maximumGOGCConfig uint32, fn func(uint32), setMemoryLimit func(int64) int64) *finalizer {
	once.Do(func() {
		// initiate GOGC parameter
		if envGOGC := os.Getenv("GOGC"); envGOGC != "" {
			n, err := strconv.Atoi(envGOGC)
			if err == nil {
				defaultGOGC = n
			}
		} else {
			// the default value of GOGC is 100 for now
			defaultGOGC = 100
		}
		action = fn
		minGOGC = minimumGOGCConfig
		maxGOGC = maximumGOGCConfig

		previousGOGC = uint32(defaultGOGC)

		totalMemory := hardware.GetMemoryCount()
		if totalMemory == 0 || targetPercent <= 0 || targetPercent > 1.0 || math.IsNaN(targetPercent) || math.IsInf(targetPercent, 0) {
			mlog.Warn(context.TODO(), "Failed to get valid memory count or targetPercent, disable gc auto tune",
				mlog.Int("Initial GoGC", defaultGOGC),
				mlog.Uint64("totalMemory", totalMemory),
				mlog.Float64("targetPercent", targetPercent))
			// noop
			action = func(uint32) {}
			initialStrictMemoryLimit = math.MaxInt64
			memoryLimitBytes = math.MaxInt64
			memoryLimitActive = false
			setMemoryLimitFn = nil
			return
		}
		memoryThreshold = uint64(float64(totalMemory) * targetPercent)
		var initMemStats runtime.MemStats
		runtime.ReadMemStats(&initMemStats)
		initNonGo := computeNonGoMemory(hardware.GetUsedMemoryCount(), computeGoFootprint(&initMemStats))
		setMemoryLimitFn = setMemoryLimit
		initialStrictMemoryLimit, memoryLimitBytes, memoryLimitActive = initMemoryLimit(memoryThreshold, initNonGo, setMemoryLimit)
		mlog.Info(context.TODO(), "GC Helper initialized.", mlog.Uint32("Initial GoGC", previousGOGC),
			mlog.Uint32("minimumGOGC", minGOGC),
			mlog.Uint32("maximumGOGC", maxGOGC),
			mlog.Uint64("memoryThreshold", memoryThreshold),
			mlog.Uint64("initialNonGoMemory", initNonGo),
			mlog.Int64("initialStrictMemoryLimit", initialStrictMemoryLimit),
			mlog.Int64("memoryLimit", memoryLimitBytes),
			mlog.Bool("memoryLimitActive", memoryLimitActive))
		f := &finalizer{}

		f.ref = &finalizerRef{parent: f}
		runtime.SetFinalizer(f.ref, finalizerHandler)
		f.ref = nil
	})
	return f
}
