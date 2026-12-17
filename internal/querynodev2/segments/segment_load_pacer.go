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

package segments

/*
#cgo pkg-config: milvus_core
#include "segcore/load_index_c.h"
*/
import "C"

import (
	"context"
	"fmt"
	"math"
	"math/bits"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/logutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
)

var (
	segmentReserve   = stage.New("queryNode", "segment_load", "reserve")
	segmentUnreserve = stage.New("queryNode", "segment_load", "release_reservation")
)

// segmentLoadPacer owns admission and immutable in-flight resource snapshots.
// It neither owns executable plans nor schedules or retries loads.
type segmentLoadPacer struct {
	mu       sync.Mutex
	ledger   loadLedger
	inflight inflightLoads
}

// Include pending cache reservations in the scheduling limit. Keep the
// carry so disabling the limit never makes out-of-order release lossy.
type inflightLoads struct {
	count        int
	bytes, carry uint64
	idle         chan struct{}
}

func (l *inflightLoads) add(weight uint64) {
	l.count++
	var carry uint64
	l.bytes, carry = bits.Add64(l.bytes, weight, 0)
	l.carry += carry
}

func (l *inflightLoads) remove(weight uint64) {
	l.count--
	var borrow uint64
	l.bytes, borrow = bits.Sub64(l.bytes, weight, 0)
	l.carry -= borrow
	if l.count == 0 && l.idle != nil {
		close(l.idle)
		l.idle = nil
	}
}

// Ordinary byte pressure may ease as soon as another physical load completes.
type inflightLoadError struct {
	error
	maxOtherBytes uint64
}

func (e *inflightLoadError) Unwrap() error                 { return e.error }
func (e *inflightLoadError) MaxOtherInflightBytes() uint64 { return e.maxOtherBytes }

// oversizedLoadError identifies a request that can only pass the byte
// throttle alone. The idle notification covers pending cache waits as well.
type oversizedLoadError struct {
	error
	idle   <-chan struct{}
	weight uint64
}

func (e *oversizedLoadError) Unwrap() error                  { return e.error }
func (e *oversizedLoadError) AdmissionIdle() <-chan struct{} { return e.idle }

func (e *oversizedLoadError) StillOversized() bool {
	percentage := inflightPercentage()
	return percentage != 0 && e.weight > inflightLimit(hardware.GetMemoryCount(), percentage)
}

func inflightPercentage() uint64 {
	return paramtable.Get().QueryNodeCfg.LoadMaxInflightMemoryPercentage.GetAsUint64()
}

func inflightLimit(totalMemory, percentage uint64) uint64 {
	// Round down to whole bytes without overflowing totalMemory * percentage.
	return totalMemory/100*percentage + totalMemory%100*percentage/100
}

// check runs under the pacer mutex. The candidate includes the new request,
// but the notification belongs to the live counter, even on rollback.
func (l *inflightLoads) check(candidate inflightLoads, weight, totalMemory, percentage uint64) error {
	if percentage == 0 || candidate.count <= 1 {
		return nil
	}
	limit := inflightLimit(totalMemory, percentage)
	if candidate.carry == 0 && candidate.bytes <= limit {
		return nil
	}
	err := merr.WrapErrSegmentRequestResourceFailed("inflight", "in-flight load limit exceeded")
	if weight <= limit {
		return &inflightLoadError{err, limit - weight}
	}
	if l.idle == nil {
		l.idle = make(chan struct{})
	}
	return &oversizedLoadError{error: err, idle: l.idle, weight: weight}
}

type loadLedger struct {
	active int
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
	weight        uint64
}

// loadAdmission identifies one successful admission, independent of
// the native plan's lifetime. Cache reservations use the acquisition-time policy.
type loadAdmission struct {
	timing    *PhysicalLoadTiming
	pacer     *segmentLoadPacer
	record    loadResourceRecord
	remaining uint64
	once      sync.Once
}

// InflightAfterRelease is a scheduling hint valid only after Release returns.
func (r *loadAdmission) InflightAfterRelease() (uint64, bool) {
	return r.remaining, r.record.weight != 0
}

func (r *loadAdmission) Release() {
	r.once.Do(func() {
		start := time.Now()
		r.pacer.release(r)
		elapsed := time.Since(start)
		segmentUnreserve.Observe(elapsed, stage.Success)
		if r.timing != nil {
			r.timing.ReleaseResource = elapsed
		}
	})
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

func (p *segmentLoadPacer) release(r *loadAdmission) {
	p.mu.Lock()
	record := r.record
	p.inflight.remove(record.weight)
	r.remaining = p.inflight.bytes
	if p.inflight.carry != 0 {
		r.remaining = math.MaxUint64
	}
	p.ledger.active--
	if p.ledger.active == 0 {
		p.ledger = loadLedger{}
	} else {
		p.ledger.total.sub(record.demand)
	}
	p.mu.Unlock()
	if record.cacheReserved {
		releaseLoadingResource(record.resource)
	}
}

// admit checks capacity and registers one admission without a Go wait queue.
// Estimation and metadata I/O complete before acquiring p.mu.
// Tiered cache admission retains its existing bounded wait outside p.mu.
func (p *segmentLoadPacer) admit(ctx context.Context, duf *diskUsageFetcher, segmentID int64, loadingUsage *ResourceUsage) (*loadAdmission, bool, error) {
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
		return nil, false, merr.WrapErrSegmentRequestResourceFailed("memory/disk", "load estimate exceeds signed cache resource range")
	}
	tieredEvictionEnabled := paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool()
	record := loadResourceRecord{resource: resource, demand: demand, weight: loadingUsage.InflightBytes}
	committed := false
	if tieredEvictionEnabled {
		// Only the cache wait needs a provisional charge. Non-tiered loads
		// sample capacity and commit both counters in one critical section.
		var capacity uint64
		percentage := inflightPercentage()
		if percentage != 0 {
			capacity = hardware.GetMemoryCount()
			if capacity == 0 {
				return nil, false, merr.WrapErrServiceInternalMsg("invalid node memory capacity")
			}
			// Eviction cannot make an oversized non-evictable peak fit on this node.
			if resource.MemorySize > capacity {
				return nil, false, merr.WrapErrSegmentRequestResourceFailed("Memory")
			}
		}
		p.mu.Lock()
		pending := p.inflight
		pending.add(record.weight)
		if err := p.inflight.check(pending, record.weight, capacity, percentage); err != nil {
			p.mu.Unlock()
			return nil, true, err
		}
		p.inflight = pending
		p.mu.Unlock()
		defer func() {
			if !committed {
				p.mu.Lock()
				p.inflight.remove(record.weight)
				p.mu.Unlock()
			}
		}()
		var err error
		record.cacheReserved, err = tryReserveLoadingResource(ctx, resource, tieredCacheReservationTimeout)
		if err != nil {
			return nil, false, err
		}
		if record.cacheReserved {
			// Until the admission takes ownership, unwind even on panic.
			defer func() {
				if !committed {
					releaseLoadingResource(resource)
				}
			}()
		}
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	totalMemory := hardware.GetMemoryCount()
	if totalMemory == 0 {
		return nil, false, merr.WrapErrServiceInternalMsg("invalid node memory capacity")
	}
	if tieredEvictionEnabled && resource.MemorySize > totalMemory {
		return nil, false, merr.WrapErrSegmentRequestResourceFailed("Memory")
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
	if err := checkStandalonePeak(resource, limits); err != nil {
		return nil, false, err
	}
	pending := p.inflight
	if !tieredEvictionEnabled {
		pending.add(record.weight)
	}
	if err := p.inflight.check(pending, record.weight, totalMemory, inflightPercentage()); err != nil {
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
		return nil, true, merr.WrapErrServiceMemoryLimitExceeded(float32(current.MemorySize), float32(totalMemory))
	} else if current.DiskSize >= diskCap {
		return nil, true, merr.WrapErrServiceDiskLimitExceeded(float32(current.DiskSize), float32(diskCap))
	}

	if tieredEvictionEnabled && !record.cacheReserved {
		memUsage, diskUsage := current.MemorySize, current.DiskSize
		return nil, true, merr.WrapErrSegmentRequestResourceFailed("memory/disk",
			fmt.Sprintf("failed to reserve loading resource from caching layer, predictMemUsage = %v MB, predictDiskUsage = %v MB, memUsage = %v MB, diskUsage = %v MB, memoryThresholdFactor = %f, diskThresholdFactor = %f",
				logutil.ToMB(float64(memUsage+resource.MemorySize)),
				logutil.ToMB(float64(diskUsage+resource.DiskSize)),
				logutil.ToMB(float64(memUsage)),
				logutil.ToMB(float64(diskUsage)),
				paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.GetAsFloat(),
				paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.GetAsFloat(),
			))
	}

	next := p.ledger
	if !next.total.add(record.demand) {
		return nil, false, merr.WrapErrSegmentRequestResourceFailed("memory/disk", "in-flight load demand overflow")
	}
	// Keep the largest observed allowance until idle, even if the task
	// that observed it finishes before other users of the same pools.
	next.limits.MemorySize = max(next.limits.MemorySize, limit.MemorySize)
	next.limits.DiskSize = max(next.limits.DiskSize, limit.DiskSize)
	next.active++
	total := next.reserved()
	logger := mlog.With(mlog.FieldSegmentID(segmentID),
		mlog.Float64("committedMemSize(MB)", logutil.ToMB(float64(reserved.MemorySize))),
		mlog.Float64("committedDiskSize(MB)", logutil.ToMB(float64(reserved.DiskSize))),
	)
	if retry, err := checkLoadingResource(ctx, logger, loadingUsage, totalMemory, physical, current, limits, total); err != nil {
		return nil, retry, err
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

	reservation := &loadAdmission{pacer: p, record: record}
	p.ledger = next
	p.inflight = pending
	committed = true
	return reservation, false, nil
}

func checkStandalonePeak(peak LoadResource, limits *LoadResource) error {
	if limits != nil {
		if peak.MemorySize > limits.MemorySize {
			return merr.WrapErrSegmentRequestResourceFailed("Memory")
		}
		if peak.DiskSize > limits.DiskSize {
			return merr.WrapErrSegmentRequestResourceFailed("Disk")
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
	loadingUsage *ResourceUsage,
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
			return true, merr.WrapErrSegmentRequestResourceFailed("Memory")
		}

		if predictDiskUsage > limits.DiskSize {
			mlog.Warn(ctx, "load segment failed, disk space is not enough",
				mlog.String("resourceType", "Disk"),
				mlog.Float64("diskUsageMB", logutil.ToMB(float64(diskUsage))),
				mlog.Float64("predictDiskUsageMB", logutil.ToMB(float64(predictDiskUsage))),
				mlog.Float64("totalDiskMB", logutil.ToMB(float64(uint64(paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsInt64())))),
				mlog.Float64("thresholdFactor", paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.GetAsFloat()),
			)
			return true, merr.WrapErrSegmentRequestResourceFailed("Disk")
		}
	}

	return checkSegmentGpuMemSize(loadingUsage.FieldGpuMemorySize, float32(paramtable.Get().GpuConfig.OverloadedMemoryThresholdPercentage.GetAsFloat()))
}

// Keep the loader's one-second wait for tiered cache reservations. If the
// initial attempt fails, allow time for resources to be released without
// blocking admission indefinitely under sustained pressure.
const tieredCacheReservationTimeout = time.Second

func tryReserveLoadingResource(ctx context.Context, resource LoadResource, timeout time.Duration) (bool, error) {
	var reserved C.bool
	status := C.TryReserveLoadingResourceWithStatus(C.CResourceUsage{
		memory_bytes: C.int64_t(resource.MemorySize),
		disk_bytes:   C.int64_t(resource.DiskSize),
	}, C.int64_t(timeout.Milliseconds()), &reserved)
	if err := HandleCStatus(ctx, &status, "reserve loading resource"); err != nil {
		return false, err
	}
	return bool(reserved), nil
}

func releaseLoadingResource(resource LoadResource) {
	C.ReleaseLoadingResource(C.CResourceUsage{
		memory_bytes: C.int64_t(resource.MemorySize),
		disk_bytes:   C.int64_t(resource.DiskSize),
	})
}
