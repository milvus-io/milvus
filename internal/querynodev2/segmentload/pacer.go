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
	"fmt"
	"math"
	"math/bits"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/logutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

var (
	segmentReserve   = stage.New("queryNode", "segment_load", "reserve")
	segmentUnreserve = stage.New("queryNode", "segment_load", "release_reservation")

	errInflightLimit = merr.WrapErrSegmentRequestResourceFailed("inflight", "in-flight load limit exceeded")
	errGPULoadBusy   = merr.WrapErrSegmentRequestResourceFailed("GPU", "another GPU load is in flight")
)

// segmentLoadPacer owns admission and immutable in-flight resource snapshots.
// It neither owns executable plans nor schedules or retries loads.
type segmentLoadPacer struct {
	mu       sync.Mutex
	ledger   loadLedger
	inflight inflightLoads
	window   inflightWindow
}

// Include pending cache reservations in the scheduling limit. Keep the
// carry so disabling the limit never makes out-of-order release lossy.
type inflightLoads struct {
	count        int
	weighted     int
	gpuLoads     int
	bytes, carry uint64
	idle         chan struct{}
}

func (l *inflightLoads) add(record *loadResourceRecord) {
	l.count++
	if record.weight > 0 {
		l.weighted++
	}
	if record.gpu {
		l.gpuLoads++
	}
	var carry uint64
	l.bytes, carry = bits.Add64(l.bytes, record.weight, 0)
	l.carry += carry
}

func (p *segmentLoadPacer) removeInflight(record *loadResourceRecord) scheduler.InflightHint {
	l := &p.inflight
	l.count--
	if record.weight > 0 {
		l.weighted--
	}
	if record.gpu {
		l.gpuLoads--
	}
	var borrow uint64
	l.bytes, borrow = bits.Sub64(l.bytes, record.weight, 0)
	l.carry -= borrow
	if l.count == 0 && l.idle != nil {
		close(l.idle)
		l.idle = nil
	}
	return scheduler.InflightHint{
		UsedBytes:  l.usedBytes(),
		LimitBytes: p.window.retryLimit(),
		CheckBytes: record.weight != 0,
		CheckGPU:   l.gpuLoads == 0 && (record.gpu || record.weight != 0),
	}
}

func (l *inflightLoads) usedBytes() uint64 {
	if l.carry != 0 {
		return math.MaxUint64
	}
	return l.bytes
}

// In-flight contention can ease on release without exhausting physical retries.
type inflightLoadError struct {
	error
	maxOtherBytes uint64
	weight        uint64 // Recheck against a resized window.
	waitForGPU    bool
	ratio         float64 // A new ratio can make a cached GPU waiter oversized.
	enforced      bool
}

func (e *inflightLoadError) Unwrap() error { return e.error }

func (e *inflightLoadError) ByteLimited() bool { return !e.waitForGPU }

func (e *inflightLoadError) CanRetryAfter(r scheduler.InflightHint) bool {
	if (e.waitForGPU && !r.CheckGPU) || (!e.waitForGPU && !r.CheckBytes) {
		return false
	}
	// A smaller window may have made this an idle-only load.
	if r.UsedBytes == 0 {
		return true
	}
	if r.LimitBytes != 0 {
		return e.weight <= r.LimitBytes && r.UsedBytes <= r.LimitBytes-e.weight
	}
	return r.UsedBytes <= e.maxOtherBytes
}

// A concurrent release may have counted a charge that just rolled back.
type admissionRollback struct {
	error
	released scheduler.InflightHint
}

func withRollback(err error, released scheduler.InflightHint) error {
	if err != nil && (released.CheckBytes || released.CheckGPU) {
		return &admissionRollback{error: err, released: released}
	}
	return err
}

func (e *admissionRollback) Unwrap() error                                 { return e.error }
func (e *admissionRollback) InflightAfterRollback() scheduler.InflightHint { return e.released }

// oversizedLoadError identifies a request that can only pass the byte
// throttle alone. The idle notification covers pending cache reservations too.
type oversizedLoadError struct {
	error
	pacer  *segmentLoadPacer
	idle   <-chan struct{}
	weight uint64
}

func (e *oversizedLoadError) Unwrap() error                  { return e.error }
func (*oversizedLoadError) ByteLimited() bool                { return true }
func (e *oversizedLoadError) AdmissionIdle() <-chan struct{} { return e.idle }

func (e *oversizedLoadError) StillOversized() bool {
	ratio := inflightRatio()
	if ratio == 0 {
		return false
	}
	capacity := sampleCapacity()
	if capacity.bytes == 0 {
		return true
	}
	e.pacer.mu.Lock()
	defer e.pacer.mu.Unlock()
	if e.weight <= e.pacer.currentLimit(capacity, ratio) {
		return false
	}
	// No new admissions run during a drain. Keep recovery demand visible
	// only when a larger window could let this plan stop draining.
	w := &e.pacer.window
	if w.mode == "enforce" && e.weight <= w.ceiling && e.pacer.inflight.count != 0 {
		w.interval.refused = true
	}
	return true
}

func inflightRatio() float64 {
	return paramtable.Get().QueryNodeCfg.LoadMaxInflightRatio.GetAsFloat()
}

func inflightLimit(totalMemory uint64, ratio float64) uint64 {
	limit := float64(totalMemory) * ratio
	if limit >= float64(math.MaxUint64) {
		return math.MaxUint64
	}
	return uint64(limit)
}

func (p *segmentLoadPacer) gpuBusy() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.inflight.gpuLoads != 0
}

// A smaller limit can turn a GPU waiter into an oversized load. Reuse only
// a slot refusal that still describes the current window.
func (p *segmentLoadPacer) canReuseGPUWait(wait *inflightLoadError) bool {
	if wait.ratio != inflightRatio() {
		return false
	}
	enforce := wait.ratio != 0 && dynamicInflightMode() == "enforce"
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.inflight.gpuLoads == 0 || enforce != wait.enforced {
		return false
	}
	// Observation must leave the static GPU retry policy unchanged.
	if !enforce {
		return true
	}
	w := &p.window
	return !w.sampledAt.IsZero() && !w.stale(time.Now()) &&
		w.retryLimit() == wait.weight+wait.maxOtherBytes
}

// checkInflight runs under the pacer mutex. The candidate includes the new request,
// but the notification belongs to the live counter, even on rollback.
func (p *segmentLoadPacer) checkInflight(candidate inflightLoads, weight uint64, capacity capacitySample, ratio float64, shadowRefused *bool) error {
	limit := p.currentLimit(capacity, ratio)
	if candidate.count <= 1 {
		return nil
	}
	// The target can change during cache eviction. Count at most one
	// extra refusal across the two checks of a tiered attempt.
	w := &p.window
	if w.mode == "observe" && !*shadowRefused && candidate.gpuLoads <= 1 && candidate.carry == 0 &&
		candidate.bytes > w.target && candidate.bytes <= limit {
		*shadowRefused = true
		w.interval.refused = true
	}
	// A busy GPU must not reset an oversized plan's consecutive drain requests.
	if ratio != 0 && weight > limit {
		if p.inflight.idle == nil {
			p.inflight.idle = make(chan struct{})
		}
		w.interval.refused = true
		return &oversizedLoadError{error: errInflightLimit, pacer: p, idle: p.inflight.idle, weight: weight}
	}
	// Knowhere chooses the device at execution. Two pending GPU loads could
	// otherwise both pass against the same free-memory sample.
	if candidate.gpuLoads > 1 {
		room := uint64(math.MaxUint64)
		if ratio != 0 {
			room = limit - weight
		}
		return &inflightLoadError{
			error: errGPULoadBusy, waitForGPU: true, maxOtherBytes: room,
			weight: weight, ratio: ratio, enforced: w.mode == "enforce",
		}
	}
	if ratio == 0 || (candidate.carry == 0 && candidate.bytes <= limit) {
		return nil
	}
	w.interval.refused = true
	return &inflightLoadError{error: errInflightLimit, maxOtherBytes: limit - weight, weight: weight}
}

type loadLedger struct {
	total  loadDemand
	limits LoadResource
}

func (l *loadLedger) reserved() LoadResource {
	return l.total.peak(l.limits)
}

// Keep demand uncapped so a release can undo the addition in any order.
type loadDemand struct {
	fixed, shared LoadResource
}

type loadResourceRecord struct {
	resource      LoadResource // Independent peak for caching-layer release.
	demand        loadDemand
	cacheReserved bool
	gpu           bool
	weight        uint64
}

// loadAdmission identifies one successful admission, independent of
// the native plan's lifetime. Cache reservations use the acquisition-time policy.
type loadAdmission struct {
	pacer               *segmentLoadPacer
	record              loadResourceRecord
	inflightAtAdmission scheduler.InflightHint
	once                sync.Once
}

func (r *loadAdmission) InflightAtAdmission() scheduler.InflightHint { return r.inflightAtAdmission }

func (r *loadAdmission) Release() scheduler.InflightHint {
	var released scheduler.InflightHint
	r.once.Do(func() {
		start := time.Now()
		released = r.pacer.release(&r.record)
		segmentUnreserve.Observe(time.Since(start), stage.Success)
	})
	return released
}

// Saturation must reject an overflowing estimate rather than wrap below a limit.
func addLoadBytes(x, y uint64) uint64 {
	if math.MaxUint64-x < y {
		return math.MaxUint64
	}
	return x + y
}

func addLoadResources(a, b LoadResource) LoadResource {
	return LoadResource{MemorySize: addLoadBytes(a.MemorySize, b.MemorySize), DiskSize: addLoadBytes(a.DiskSize, b.DiskSize)}
}

// Only update disposable candidates. A saturated counter cannot be undone.
func (d *loadDemand) add(other loadDemand) bool {
	add := func(dst *uint64, n uint64) bool {
		if n > math.MaxUint64-*dst {
			return false
		}
		*dst += n
		return true
	}
	return add(&d.fixed.MemorySize, other.fixed.MemorySize) &&
		add(&d.fixed.DiskSize, other.fixed.DiskSize) &&
		add(&d.shared.MemorySize, other.shared.MemorySize) &&
		add(&d.shared.DiskSize, other.shared.DiskSize)
}

func (d *loadDemand) sub(other loadDemand) {
	d.fixed.Sub(other.fixed)
	d.shared.Sub(other.shared)
}

func (d loadDemand) peak(limit LoadResource) LoadResource {
	return addLoadResources(d.fixed, LoadResource{
		MemorySize: min(d.shared.MemorySize, limit.MemorySize),
		DiskSize:   min(d.shared.DiskSize, limit.DiskSize),
	})
}

func (p *segmentLoadPacer) release(record *loadResourceRecord) (released scheduler.InflightHint) {
	// TODO: Account for completed mmap writes until a later disk scan includes them.
	p.mu.Lock()
	p.ledger.total.sub(record.demand)
	if p.ledger.total.shared.MemorySize == 0 {
		p.ledger.limits.MemorySize = 0
	}
	if p.ledger.total.shared.DiskSize == 0 {
		p.ledger.limits.DiskSize = 0
	}
	if !record.cacheReserved {
		released = p.removeInflight(record)
		p.mu.Unlock()
		return released
	}
	p.mu.Unlock()

	// Keep the inflight charge until the cache returns so an exclusive
	// admission cannot wake while the previous load still holds its quota.
	defer func() {
		p.mu.Lock()
		released = p.removeInflight(record)
		p.mu.Unlock()
	}()
	loadresource.Release(record.resource)
	return released
}

// admit checks capacity and registers one admission without a Go wait queue.
// Estimation and metadata I/O complete before acquiring p.mu.
// Tiered cache admission may evict entries, so it runs outside p.mu.
func (p *segmentLoadPacer) admit(ctx context.Context, duf *diskUsageFetcher, segmentID int64, loadingUsage *loadEstimate) (*loadAdmission, bool, error) {
	var released scheduler.InflightHint
	admission, retry, err := p.reserve(ctx, duf, segmentID, loadingUsage, &released)
	// Both byte checks can request a drain. Check live GPU placement after
	// unlocking and rolling back, before pausing unrelated loads.
	var limited interface{ ByteLimited() bool }
	if retry && len(loadingUsage.FieldGpuMemorySize) != 0 && errors.As(err, &limited) && limited.ByteLimited() {
		if retryGPU, gpuErr := loadingUsage.checkGPU(); gpuErr != nil {
			if retryGPU && p.gpuBusy() {
				// Wait for the active GPU load without spending a physical retry.
				gpuErr = &inflightLoadError{error: gpuErr, waitForGPU: true, maxOtherBytes: math.MaxUint64, weight: loadingUsage.InflightBytes}
			} else if !retryGPU {
				gpuErr = withCompetingReservation(gpuErr, LoadResource{})
			}
			retry, err = retryGPU, gpuErr
		}
	}
	return admission, retry, withRollback(err, released)
}

func (p *segmentLoadPacer) reserve(ctx context.Context, duf *diskUsageFetcher, segmentID int64, loadingUsage *loadEstimate, released *scheduler.InflightHint) (*loadAdmission, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	demand := loadDemand{
		fixed:  LoadResource{MemorySize: loadingUsage.MemorySize, DiskSize: loadingUsage.DiskSize},
		shared: loadingUsage.SharedOverhead,
	}
	var limit LoadResource
	if !demand.shared.IsZero() {
		var err error
		limit, err = loadresource.GetSharedLoadOverheadLimit()
		if err != nil {
			return nil, false, err
		}
	}
	resource := demand.peak(limit)
	if resource.MemorySize > math.MaxInt64 || resource.DiskSize > math.MaxInt64 {
		return nil, false, withCompetingReservation(
			merr.WrapErrSegmentRequestResourceFailed("memory/disk", "load estimate exceeds signed cache resource range"),
			LoadResource{},
		)
	}
	tieredEvictionEnabled := paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool()
	record := loadResourceRecord{
		resource: resource, demand: demand, weight: loadingUsage.InflightBytes,
		gpu: len(loadingUsage.FieldGpuMemorySize) != 0,
	}
	committed := false
	shadowRefused := false
	// Only an admitted load would become an additional refusal in enforce mode.
	defer func() {
		if committed && shadowRefused {
			metrics.QueryNodeLoadInflightEvents.WithLabelValues(paramtable.GetStringNodeID(), "would_block").Inc()
		}
	}()
	if tieredEvictionEnabled {
		// Only the cache request needs a provisional charge. Non-tiered loads
		// sample capacity and commit both counters in one critical section.
		var capacity capacitySample
		ratio := inflightRatio()
		if ratio != 0 {
			capacity = sampleCapacity()
			if capacity.bytes == 0 {
				return nil, false, merr.WrapErrServiceInternalMsg("invalid node memory capacity")
			}
			if err := checkTieredPeak(resource, capacity.bytes, paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsUint64()); err != nil {
				return nil, false, err
			}
		}
		p.mu.Lock()
		pending := p.inflight
		pending.add(&record)
		if err := p.checkInflight(pending, record.weight, capacity, ratio, &shadowRefused); err != nil {
			p.mu.Unlock()
			return nil, true, err
		}
		p.chargeInflight(pending)
		p.mu.Unlock()
		defer func() {
			if !committed {
				p.mu.Lock()
				// Unwinding our own charge alone creates no new capacity.
				overlap := p.inflight.count < pending.count
				hint := p.removeInflight(&record)
				p.mu.Unlock()
				if overlap {
					*released = hint
				}
			}
		}()
		var err error
		// Try eviction now, then let the scheduler retry instead of blocking its only dispatcher.
		record.cacheReserved, err = loadresource.TryReserve(ctx, resource)
		if err != nil {
			return nil, false, err
		}
		// TODO: Skip sampling on cache refusal after moving the standalone size
		// checks ahead of TryReserve for loads with byte throttling disabled.
		if record.cacheReserved {
			// Until the admission takes ownership, unwind even on panic.
			defer func() {
				if !committed {
					loadresource.Release(resource)
				}
			}()
		}
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	capacity := sampleCapacity()
	totalMemory := capacity.bytes
	if totalMemory == 0 {
		return nil, false, merr.WrapErrServiceInternalMsg("invalid node memory capacity")
	}
	physicalDiskUsage, err := duf.GetDiskUsage()
	if err != nil {
		return nil, false, merr.Wrap(err, "get local used size failed")
	}
	if physicalDiskUsage < 0 {
		return nil, false, merr.WrapErrServiceInternalMsg("invalid node disk usage")
	}
	diskCap := paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsUint64()
	limits := loadThresholds(totalMemory, diskCap, tieredEvictionEnabled)
	if limits == nil {
		if err := checkTieredPeak(resource, totalMemory, diskCap); err != nil {
			return nil, false, err
		}
	} else {
		// Final admission adds a positive process RSS to the standalone peak.
		if resource.MemorySize >= limits.MemorySize {
			return nil, false, &resourceAdmissionError{
				error:  merr.WrapErrSegmentRequestResourceFailed("Memory"),
				reason: viewpb.SegmentPerparingFailure_MemoryLimitExceeded,
			}
		}
		if resource.DiskSize > limits.DiskSize {
			return nil, false, &resourceAdmissionError{
				error:  merr.WrapErrSegmentRequestResourceFailed("Disk"),
				reason: viewpb.SegmentPerparingFailure_DiskLimitExceeded,
			}
		}
	}
	pending := p.inflight
	if !tieredEvictionEnabled {
		pending.add(&record)
	}
	if err := p.checkInflight(pending, record.weight, capacity, inflightRatio(), &shadowRefused); err != nil {
		return nil, true, err
	}

	physicalMemoryUsage := hardware.GetUsedMemoryCount()
	if physicalMemoryUsage == 0 {
		return nil, false, merr.WrapErrServiceInternalMsg("invalid node resource sample")
	}
	physical := LoadResource{MemorySize: physicalMemoryUsage, DiskSize: uint64(physicalDiskUsage)}
	reserved := p.ledger.reserved()
	current := addLoadResources(reserved, physical)
	if current.MemorySize >= totalMemory {
		return nil, true, withCompetingReservation(merr.WrapErrServiceMemoryLimitExceeded(float32(current.MemorySize), float32(totalMemory)), reserved)
	} else if current.DiskSize >= diskCap {
		return nil, true, withCompetingReservation(merr.WrapErrServiceDiskLimitExceeded(float32(current.DiskSize), float32(diskCap)), reserved)
	}

	if tieredEvictionEnabled && !record.cacheReserved {
		memUsage, diskUsage := current.MemorySize, current.DiskSize
		return nil, true, withCompetingReservation(merr.WrapErrSegmentRequestResourceFailed("memory/disk",
			fmt.Sprintf("failed to reserve loading resource from caching layer, predictMemUsage = %v MB, predictDiskUsage = %v MB, memUsage = %v MB, diskUsage = %v MB, memoryThresholdFactor = %f, diskThresholdFactor = %f",
				logutil.ToMB(float64(memUsage+resource.MemorySize)),
				logutil.ToMB(float64(diskUsage+resource.DiskSize)),
				logutil.ToMB(float64(memUsage)),
				logutil.ToMB(float64(diskUsage)),
				paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.GetAsFloat(),
				paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.GetAsFloat(),
			)), reserved)
	}

	next := p.ledger
	if !next.total.add(record.demand) {
		return nil, false, withCompetingReservation(merr.WrapErrSegmentRequestResourceFailed("memory/disk", "in-flight load demand overflow"), reserved)
	}
	// Keep each high-water mark only while that resource has shared demand.
	if demand.shared.MemorySize != 0 {
		next.limits.MemorySize = max(next.limits.MemorySize, limit.MemorySize)
	}
	if demand.shared.DiskSize != 0 {
		next.limits.DiskSize = max(next.limits.DiskSize, limit.DiskSize)
	}
	total := next.reserved()
	logger := mlog.With(mlog.FieldSegmentID(segmentID),
		mlog.Float64("committedMemSize(MB)", logutil.ToMB(float64(reserved.MemorySize))),
		mlog.Float64("committedDiskSize(MB)", logutil.ToMB(float64(reserved.DiskSize))),
	)
	if retry, err := checkLoadingResource(ctx, logger, loadingUsage, totalMemory, physical, current, limits, total); err != nil {
		return nil, retry, withCompetingReservation(err, reserved)
	}

	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	mlog.Debug(ctx, "request resource for loading segments (unit in MiB)",
		mlog.Float64("memory", logutil.ToMB(float64(resource.MemorySize))),
		mlog.Float64("committedMemory", logutil.ToMB(float64(total.MemorySize))),
		mlog.Float64("disk", logutil.ToMB(float64(resource.DiskSize))),
		mlog.Float64("committedDisk", logutil.ToMB(float64(total.DiskSize))),
	)

	reservation := &loadAdmission{pacer: p, record: record, inflightAtAdmission: scheduler.InflightHint{
		CheckBytes: true, UsedBytes: pending.usedBytes(), CheckGPU: pending.gpuLoads == 0,
		LimitBytes: p.window.retryLimit(),
	}}
	p.ledger = next
	p.chargeInflight(pending)
	committed = true
	return reservation, false, nil
}

func (u *loadEstimate) checkGPU() (bool, error) {
	if len(u.FieldGpuMemorySize) == 0 {
		return false, nil
	}
	return checkSegmentGpuMemSize(u.FieldGpuMemorySize, float32(paramtable.Get().GpuConfig.OverloadedMemoryThresholdPercentage.GetAsFloat()))
}

// Eviction cannot make an oversized non-evictable peak fit on this node.
func checkTieredPeak(peak LoadResource, totalMemory, diskCap uint64) error {
	if peak.MemorySize > totalMemory {
		return &resourceAdmissionError{
			error:  merr.WrapErrSegmentRequestResourceFailed("Memory"),
			reason: viewpb.SegmentPerparingFailure_MemoryLimitExceeded,
		}
	}
	if peak.DiskSize > diskCap {
		return &resourceAdmissionError{
			error:  merr.WrapErrSegmentRequestResourceFailed("Disk"),
			reason: viewpb.SegmentPerparingFailure_DiskLimitExceeded,
		}
	}
	return nil
}

// The cache manages the soft thresholds when tiered eviction is enabled.
func loadThresholds(totalMem, diskCap uint64, tiered bool) *LoadResource {
	if tiered {
		return nil
	}
	cfg := &paramtable.Get().QueryNodeCfg
	return &LoadResource{
		MemorySize: uint64(float64(totalMem) * cfg.OverloadedMemoryThresholdPercentage.GetAsFloat()),
		DiskSize:   uint64(float64(diskCap) * cfg.MaxDiskUsagePercentage.GetAsFloat()),
	}
}

// checkLoadingResource checks physical resource limits for an already-estimated loading usage.
func checkLoadingResource(
	ctx context.Context,
	logger *mlog.Logger,
	loadingUsage *loadEstimate,
	totalMem uint64,
	physical, current LoadResource,
	limits *LoadResource,
	total LoadResource,
) (bool, error) {
	if physical.MemorySize == 0 || totalMem == 0 {
		return false, merr.WrapErrServiceInternalMsg("get memory failed when checkLoadingResource")
	}

	memUsage, diskUsage := current.MemorySize, current.DiskSize
	predicted := addLoadResources(physical, total)
	predictMemUsage, predictDiskUsage := predicted.MemorySize, predicted.DiskSize

	logger.Debug(ctx, "predict memory and disk usage while loading (in MiB)",
		mlog.Float64("maxSegmentSize(MB)", logutil.ToMB(float64(loadingUsage.MemorySize))),
		mlog.Float64("memLimit(MB)", logutil.ToMB(float64(totalMem))),
		mlog.Float64("memUsage(MB)", logutil.ToMB(float64(memUsage))),
		mlog.Float64("diskUsage(MB)", logutil.ToMB(float64(diskUsage))),
		mlog.Float64("predictMemUsage(MB)", logutil.ToMB(float64(predictMemUsage))),
		mlog.Float64("predictDiskUsage(MB)", logutil.ToMB(float64(predictDiskUsage))),
		mlog.Int("mmapFieldCount", loadingUsage.MmapFieldCount),
	)

	if limits != nil {
		if predictMemUsage > limits.MemorySize {
			mlog.Warn(ctx, "load segment failed, OOM if load",
				mlog.String("resourceType", "Memory"),
				mlog.Float64("maxSegmentSizeMB", logutil.ToMB(float64(loadingUsage.MemorySize))),
				mlog.Float64("memUsageMB", logutil.ToMB(float64(memUsage))),
				mlog.Float64("predictMemUsageMB", logutil.ToMB(float64(predictMemUsage))),
				mlog.Float64("totalMemMB", logutil.ToMB(float64(totalMem))),
				mlog.Float64("thresholdFactor", paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.GetAsFloat()),
			)
			return true, &resourceAdmissionError{
				error:  merr.WrapErrSegmentRequestResourceFailed("Memory"),
				reason: viewpb.SegmentPerparingFailure_MemoryLimitExceeded,
			}
		}

		if predictDiskUsage > limits.DiskSize {
			mlog.Warn(ctx, "load segment failed, disk space is not enough",
				mlog.String("resourceType", "Disk"),
				mlog.Float64("diskUsageMB", logutil.ToMB(float64(diskUsage))),
				mlog.Float64("predictDiskUsageMB", logutil.ToMB(float64(predictDiskUsage))),
				mlog.Float64("totalDiskMB", logutil.ToMB(float64(uint64(paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsInt64())))),
				mlog.Float64("thresholdFactor", paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.GetAsFloat()),
			)
			return true, &resourceAdmissionError{
				error:  merr.WrapErrSegmentRequestResourceFailed("Disk"),
				reason: viewpb.SegmentPerparingFailure_DiskLimitExceeded,
			}
		}
	}

	return loadingUsage.checkGPU()
}

func (loader *Loader) admitUsage(ctx context.Context, info *querypb.SegmentLoadInfo, usage *loadEstimate) (scheduler.Admission, bool, error) {
	start := time.Now()
	admission, retry, err := loader.pacer.admit(ctx, loader.duf, info.GetSegmentID(), usage)
	segmentReserve.Observe(time.Since(start), scheduler.AdmissionOutcome(ctx, retry, err))
	if err != nil {
		return nil, retry, err
	}
	return admission, false, nil
}

// resourceAdmissionError preserves the existing merr code while carrying
// in-process admission metadata (dimension and competing reservations) to
// QueryView preparation.
type resourceAdmissionError struct {
	error
	reason    viewpb.SegmentPerparingFailure_Reason
	competing bool
}

func (e *resourceAdmissionError) Unwrap() error { return e.error }
func (e *resourceAdmissionError) ResourceFailureReason() viewpb.SegmentPerparingFailure_Reason {
	return e.reason
}
func (e *resourceAdmissionError) CompetingReservation() bool { return e.competing }

func withCompetingReservation(err error, reserved LoadResource) error {
	if err == nil {
		return nil
	}
	var admission *resourceAdmissionError
	if errors.As(err, &admission) {
		switch admission.reason {
		case viewpb.SegmentPerparingFailure_MemoryLimitExceeded:
			admission.competing = reserved.MemorySize > 0
		case viewpb.SegmentPerparingFailure_DiskLimitExceeded:
			admission.competing = reserved.DiskSize > 0
		default:
			admission.competing = reserved.MemorySize > 0 || reserved.DiskSize > 0
		}
		return err
	}
	switch {
	case errors.Is(err, merr.ErrServiceMemoryLimitExceeded):
		return &resourceAdmissionError{
			error:     err,
			reason:    viewpb.SegmentPerparingFailure_MemoryLimitExceeded,
			competing: reserved.MemorySize > 0,
		}
	case errors.Is(err, merr.ErrServiceDiskLimitExceeded):
		return &resourceAdmissionError{
			error:     err,
			reason:    viewpb.SegmentPerparingFailure_DiskLimitExceeded,
			competing: reserved.DiskSize > 0,
		}
	case errors.Is(err, merr.ErrSegmentRequestResourceFailed):
		return &resourceAdmissionError{
			error:     err,
			reason:    viewpb.SegmentPerparingFailure_ResourceReservationFailed,
			competing: reserved.MemorySize > 0 || reserved.DiskSize > 0,
		}
	default:
		return err
	}
}
