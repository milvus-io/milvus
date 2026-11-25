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
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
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
)

// segmentLoadPacer owns admission and immutable in-flight resource snapshots.
// It neither owns executable plans nor schedules or retries loads.
type segmentLoadPacer struct {
	mu     sync.Mutex
	ledger loadLedger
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
}

// loadAdmission identifies one successful admission, independent of
// the native plan's lifetime. Cache reservations use the acquisition-time policy.
type loadAdmission struct {
	timing *PhysicalLoadTiming
	pacer  *segmentLoadPacer
	record loadResourceRecord
	once   sync.Once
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
func addLoadResources(a, b LoadResource) LoadResource {
	add := func(x, y uint64) uint64 {
		if math.MaxUint64-x < y {
			return math.MaxUint64
		}
		return x + y
	}
	return LoadResource{MemorySize: add(a.MemorySize, b.MemorySize), DiskSize: add(a.DiskSize, b.DiskSize)}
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

// Admit checks capacity and registers one admission without a Go wait queue.
// Estimation and metadata I/O complete before acquiring p.mu.
// Tiered cache admission retains its existing bounded wait outside p.mu.
func (p *segmentLoadPacer) Admit(ctx context.Context, duf *diskUsageFetcher, segmentID int64, loadingUsage *ResourceUsage) (*loadAdmission, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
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
			return nil, err
		}
	}
	resource := demand.peak(limit)
	if resource.MemorySize > math.MaxInt64 || resource.DiskSize > math.MaxInt64 {
		return nil, withCompetingReservation(
			merr.WrapErrSegmentRequestResourceFailed("memory/disk", "load estimate exceeds signed cache resource range"),
			LoadResource{},
		)
	}
	tieredEvictionEnabled := paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool()
	record := loadResourceRecord{resource: resource, demand: demand}
	committed := false
	if tieredEvictionEnabled {
		record.cacheReserved = tryReserveLoadingResource(resource)
		if record.cacheReserved {
			// Until the admission takes ownership, unwind even on panic.
			defer func() {
				if !committed {
					releaseLoadingResource(resource)
				}
			}()
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	physicalMemoryUsage := hardware.GetUsedMemoryCount()
	totalMemory := hardware.GetMemoryCount()

	physicalDiskUsage, err := duf.GetDiskUsage()
	if err != nil {
		return nil, merr.Wrap(err, "get local used size failed")
	}
	diskCap := paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsUint64()

	physical := LoadResource{MemorySize: physicalMemoryUsage, DiskSize: uint64(physicalDiskUsage)}
	reserved := p.ledger.reserved()
	current := addLoadResources(reserved, physical)
	if current.MemorySize >= totalMemory {
		return nil, withCompetingReservation(merr.WrapErrServiceMemoryLimitExceeded(float32(current.MemorySize), float32(totalMemory)), reserved)
	} else if current.DiskSize >= diskCap {
		return nil, withCompetingReservation(merr.WrapErrServiceDiskLimitExceeded(float32(current.DiskSize), float32(diskCap)), reserved)
	}

	if tieredEvictionEnabled && !record.cacheReserved {
		memUsage, diskUsage := current.MemorySize, current.DiskSize
		return nil, withCompetingReservation(merr.WrapErrSegmentRequestResourceFailed("memory/disk",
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
		return nil, withCompetingReservation(merr.WrapErrSegmentRequestResourceFailed("memory/disk", "in-flight load demand overflow"), reserved)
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
	if err := checkLoadingResource(ctx, logger, loadingUsage, totalMemory, physical, current, tieredEvictionEnabled, total); err != nil {
		return nil, withCompetingReservation(err, reserved)
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	mlog.Debug(ctx, "request resource for loading segments (unit in MiB)",
		mlog.Float64("memory", logutil.ToMB(float64(resource.MemorySize))),
		mlog.Float64("committedMemory", logutil.ToMB(float64(total.MemorySize))),
		mlog.Float64("disk", logutil.ToMB(float64(resource.DiskSize))),
		mlog.Float64("committedDisk", logutil.ToMB(float64(total.DiskSize))),
	)

	reservation := &loadAdmission{pacer: p, record: record}
	p.ledger = next
	committed = true
	return reservation, nil
}

// checkLoadingResource checks physical resource limits for an already-estimated loading usage.
func checkLoadingResource(
	ctx context.Context,
	logger *mlog.Logger,
	loadingUsage *ResourceUsage,
	totalMem uint64,
	physical, current LoadResource,
	tieredEvictionEnabled bool,
	total LoadResource,
) error {
	if physical.MemorySize == 0 || totalMem == 0 {
		return merr.WrapErrServiceInternalMsg("get memory failed when checkLoadingResource")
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

	if !tieredEvictionEnabled {
		// fallback to original segment loading logic
		if predictMemUsage > uint64(float64(totalMem)*paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.GetAsFloat()) {
			mlog.Warn(ctx, "load segment failed, OOM if load",
				mlog.String("resourceType", "Memory"),
				mlog.Float64("maxSegmentSizeMB", logutil.ToMB(float64(loadingUsage.MemorySize))),
				mlog.Float64("memUsageMB", logutil.ToMB(float64(memUsage))),
				mlog.Float64("predictMemUsageMB", logutil.ToMB(float64(predictMemUsage))),
				mlog.Float64("totalMemMB", logutil.ToMB(float64(totalMem))),
				mlog.Float64("thresholdFactor", paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.GetAsFloat()),
			)
			return &resourceAdmissionError{error: merr.WrapErrSegmentRequestResourceFailed("Memory"), reason: viewpb.SegmentPerparingFailure_MemoryLimitExceeded}
		}

		if predictDiskUsage > uint64(float64(paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsInt64())*paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.GetAsFloat()) {
			mlog.Warn(ctx, "load segment failed, disk space is not enough",
				mlog.String("resourceType", "Disk"),
				mlog.Float64("diskUsageMB", logutil.ToMB(float64(diskUsage))),
				mlog.Float64("predictDiskUsageMB", logutil.ToMB(float64(predictDiskUsage))),
				mlog.Float64("totalDiskMB", logutil.ToMB(float64(uint64(paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsInt64())))),
				mlog.Float64("thresholdFactor", paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.GetAsFloat()),
			)
			return &resourceAdmissionError{error: merr.WrapErrSegmentRequestResourceFailed("Disk"), reason: viewpb.SegmentPerparingFailure_DiskLimitExceeded}
		}
	}

	return checkSegmentGpuMemSize(loadingUsage.FieldGpuMemorySize, float32(paramtable.Get().GpuConfig.OverloadedMemoryThresholdPercentage.GetAsFloat()))
}

// Keep the loader's one-second wait for tiered cache reservations. If the
// initial attempt fails, allow time for resources to be released without
// blocking admission indefinitely under sustained pressure.
const tieredCacheReservationTimeout = time.Second

func tryReserveLoadingResource(resource LoadResource) bool {
	return bool(C.TryReserveLoadingResourceWithTimeout(C.CResourceUsage{
		memory_bytes: C.int64_t(resource.MemorySize),
		disk_bytes:   C.int64_t(resource.DiskSize),
	}, C.int64_t(tieredCacheReservationTimeout.Milliseconds())))
}

func releaseLoadingResource(resource LoadResource) {
	C.ReleaseLoadingResource(C.CResourceUsage{
		memory_bytes: C.int64_t(resource.MemorySize),
		disk_bytes:   C.int64_t(resource.DiskSize),
	})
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
