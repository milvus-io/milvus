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

	"github.com/samber/lo"

	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/logutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// segmentLoadPacer owns admission and immutable in-flight resource snapshots.
// It neither owns executable plans nor schedules or retries loads.
type segmentLoadPacer struct {
	mu       sync.Mutex
	reserved LoadResource
	ledger   loadLedger
}

type loadLedger struct {
	active int
	total  loadDemand
	limits LoadResource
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
	pacer  *segmentLoadPacer
	record loadResourceRecord
	once   sync.Once
}

func (r *loadAdmission) Release() {
	r.once.Do(func() {
		if r.pacer != nil {
			r.pacer.release(r)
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
	p.reserved = p.ledger.total.peak(p.ledger.limits)
	p.mu.Unlock()
	if record.cacheReserved {
		releaseLoadingResource(record.resource)
	}
}

// Admit checks capacity and registers one admission without a Go wait queue.
// Estimation and metadata I/O complete before acquiring p.mu.
// Tiered cache admission retains its existing bounded wait outside p.mu.
func (p *segmentLoadPacer) Admit(ctx context.Context, duf *diskUsageFetcher, loadingUsage *ResourceUsage, maxSegmentSize uint64, infos ...*querypb.SegmentLoadInfo) (_ requestResourceResult, err error) {
	if len(infos) == 0 {
		return requestResourceResult{}, nil
	}
	segmentIDs := lo.Map(infos, func(info *querypb.SegmentLoadInfo, _ int) int64 { return info.GetSegmentID() })
	logger := mlog.With(mlog.Int64s("segmentIDs", segmentIDs))
	demand := loadDemand{
		fixed:  LoadResource{MemorySize: loadingUsage.MemorySize, DiskSize: loadingUsage.DiskSize},
		shared: loadingUsage.SharedOverhead,
	}
	var limit LoadResource
	if !demand.shared.IsZero() {
		limit, err = loadresource.GetSharedLoadOverheadLimit()
		if err != nil {
			return requestResourceResult{}, err
		}
	}
	resource := demand.peak(limit)
	if resource.MemorySize > math.MaxInt64 || resource.DiskSize > math.MaxInt64 {
		return requestResourceResult{}, merr.WrapErrSegmentRequestResourceFailed("memory/disk", "load estimate exceeds signed cache resource range")
	}
	tieredEvictionEnabled := paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool()
	record := loadResourceRecord{resource: resource, demand: demand}
	reservedLoadingResource := false
	if tieredEvictionEnabled {
		reservedLoadingResource = tryReserveLoadingResource(resource)
	}
	record.cacheReserved = reservedLoadingResource
	defer func() {
		if reservedLoadingResource && err != nil {
			releaseLoadingResource(resource)
		}
	}()

	p.mu.Lock()
	defer p.mu.Unlock()

	physicalMemoryUsage := hardware.GetUsedMemoryCount()
	totalMemory := hardware.GetMemoryCount()

	physicalDiskUsage, err := duf.GetDiskUsage()
	if err != nil {
		return requestResourceResult{}, merr.Wrap(err, "get local used size failed")
	}
	diskCap := paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsUint64()

	result := requestResourceResult{
		CommittedResource: p.reserved,
	}

	current := addLoadResources(p.reserved, LoadResource{MemorySize: physicalMemoryUsage, DiskSize: uint64(physicalDiskUsage)})
	if current.MemorySize >= totalMemory {
		return result, merr.WrapErrServiceMemoryLimitExceeded(float32(current.MemorySize), float32(totalMemory))
	} else if current.DiskSize >= diskCap {
		return result, merr.WrapErrServiceDiskLimitExceeded(float32(current.DiskSize), float32(diskCap))
	}

	if tieredEvictionEnabled && !reservedLoadingResource {
		memUsage := physicalMemoryUsage + p.reserved.MemorySize
		diskUsage := uint64(physicalDiskUsage) + p.reserved.DiskSize
		return result, merr.WrapErrSegmentRequestResourceFailed("memory/disk",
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
		return result, merr.WrapErrSegmentRequestResourceFailed("memory/disk", "in-flight load demand overflow")
	}
	// Keep the largest observed allowance until idle, even if the task
	// that observed it finishes before other users of the same pools.
	next.limits.MemorySize = max(next.limits.MemorySize, limit.MemorySize)
	next.limits.DiskSize = max(next.limits.DiskSize, limit.DiskSize)
	next.active++
	total := next.total.peak(next.limits)
	if err := p.checkLoadingResource(ctx, logger, loadingUsage, maxSegmentSize, totalMemory, physicalMemoryUsage, physicalDiskUsage, tieredEvictionEnabled, total); err != nil {
		return result, err
	}

	result.Resource = resource
	reservation := &loadAdmission{pacer: p, record: record}
	p.ledger = next
	p.reserved = total
	result.admission = reservation
	mlog.Debug(ctx, "request resource for loading segments (unit in MiB)",
		mlog.Float64("memory", logutil.ToMB(float64(result.Resource.MemorySize))),
		mlog.Float64("committedMemory", logutil.ToMB(float64(p.reserved.MemorySize))),
		mlog.Float64("disk", logutil.ToMB(float64(result.Resource.DiskSize))),
		mlog.Float64("committedDisk", logutil.ToMB(float64(p.reserved.DiskSize))),
	)

	return result, nil
}

// checkLoadingResource checks physical resource limits for an already-estimated loading usage.
// Callers that race with load resource commits must hold p.mu.
func (p *segmentLoadPacer) checkLoadingResource(
	ctx context.Context,
	logger *mlog.Logger,
	loadingUsage *ResourceUsage,
	maxSegmentSize uint64,
	totalMem uint64,
	memUsage uint64,
	localDiskUsage int64,
	tieredEvictionEnabled bool,
	total LoadResource,
) error {
	physicalMemoryUsage := memUsage
	current := addLoadResources(p.reserved, LoadResource{MemorySize: memUsage, DiskSize: uint64(localDiskUsage)})
	memUsage = current.MemorySize
	if memUsage == 0 || totalMem == 0 {
		return merr.WrapErrServiceInternalMsg("get memory failed when checkLoadingResource")
	}

	diskUsage := current.DiskSize
	predicted := addLoadResources(LoadResource{MemorySize: physicalMemoryUsage, DiskSize: uint64(localDiskUsage)}, total)
	predictMemUsage, predictDiskUsage := predicted.MemorySize, predicted.DiskSize

	logger.Debug(ctx, "predict memory and disk usage while loading (in MiB)",
		mlog.Float64("maxSegmentSize(MB)", logutil.ToMB(float64(maxSegmentSize))),
		mlog.Float64("committedMemSize(MB)", logutil.ToMB(float64(p.reserved.MemorySize))),
		mlog.Float64("memLimit(MB)", logutil.ToMB(float64(totalMem))),
		mlog.Float64("memUsage(MB)", logutil.ToMB(float64(memUsage))),
		mlog.Float64("committedDiskSize(MB)", logutil.ToMB(float64(p.reserved.DiskSize))),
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
				mlog.Float64("maxSegmentSizeMB", logutil.ToMB(float64(maxSegmentSize))),
				mlog.Float64("memUsageMB", logutil.ToMB(float64(memUsage))),
				mlog.Float64("predictMemUsageMB", logutil.ToMB(float64(predictMemUsage))),
				mlog.Float64("totalMemMB", logutil.ToMB(float64(totalMem))),
				mlog.Float64("thresholdFactor", paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.GetAsFloat()),
			)
			return merr.WrapErrSegmentRequestResourceFailed("Memory")
		}

		if predictDiskUsage > uint64(float64(paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsInt64())*paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.GetAsFloat()) {
			mlog.Warn(ctx, "load segment failed, disk space is not enough",
				mlog.String("resourceType", "Disk"),
				mlog.Float64("diskUsageMB", logutil.ToMB(float64(diskUsage))),
				mlog.Float64("predictDiskUsageMB", logutil.ToMB(float64(predictDiskUsage))),
				mlog.Float64("totalDiskMB", logutil.ToMB(float64(uint64(paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsInt64())))),
				mlog.Float64("thresholdFactor", paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.GetAsFloat()),
			)
			return merr.WrapErrSegmentRequestResourceFailed("Disk")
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
