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
	"math"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// loadEstimate includes the temporary costs used only for admission.
type loadEstimate struct {
	// InflightBytes is an added-resource scheduling weight, independent of RSS peak.
	InflightBytes      uint64
	MemorySize         uint64
	DiskSize           uint64
	MmapFieldCount     int
	FieldGpuMemorySize []uint64
	// SharedOverhead is uncapped and excluded from MemorySize and DiskSize.
	SharedOverhead LoadResource
}

// checkSegmentGpuMemSize distinguishes capacity refusal from GPU sampling errors.
func checkSegmentGpuMemSize(fieldGpuMemSizeList []uint64, OverloadedMemoryThresholdPercentage float32) (bool, error) {
	if len(fieldGpuMemSizeList) == 0 {
		return false, nil
	}
	gpuInfos, err := hardware.GetAllGPUMemoryInfo()
	if err != nil {
		// CUDA discovery failures are local to the node, even when reported as invalid parameters.
		return false, merr.WrapErrAsSysError(err)
	}
	currentGpuMem := make([]uint64, 0, len(gpuInfos))
	maxGpuMemSize := make([]uint64, 0, len(gpuInfos))
	for _, gpuInfo := range gpuInfos {
		if gpuInfo.TotalMemory == 0 || gpuInfo.FreeMemory > gpuInfo.TotalMemory {
			continue
		}
		currentGpuMem = append(currentGpuMem, gpuInfo.TotalMemory-gpuInfo.FreeMemory)
		limit := uint64(float32(gpuInfo.TotalMemory) * OverloadedMemoryThresholdPercentage)
		maxGpuMemSize = append(maxGpuMemSize, limit)
	}
	if len(currentGpuMem) == 0 {
		return false, merr.WrapErrServiceInternalMsg("GPU memory sampling returned no usable devices")
	}
	// TODO: Match native placement. Repeating this greedy order can reject a feasible load even on idle GPUs.
	for _, fieldGpuMem := range fieldGpuMemSizeList {
		minId := -1
		var minGpuMem uint64 = math.MaxUint64
		for i := range currentGpuMem {
			if fieldGpuMem > math.MaxUint64-currentGpuMem[i] {
				continue
			}
			GpuiMem := currentGpuMem[i] + fieldGpuMem
			if GpuiMem < maxGpuMemSize[i] && GpuiMem < minGpuMem {
				minId = i
				minGpuMem = GpuiMem
			}
		}
		if minId == -1 {
			mlog.Warn(context.TODO(), "load segment failed, GPU OOM if loaded",
				mlog.String("resourceType", "GPU"),
				mlog.Uint64("gpuMemUsageBytes", fieldGpuMem),
				mlog.Any("usedGpuMemBytes", currentGpuMem),
				mlog.Any("maxGpuMemBytes", maxGpuMemSize),
			)
			// A missed device sample cannot prove the plan impossible.
			retry := len(currentGpuMem) < len(gpuInfos) || gpuFieldsMayFit(fieldGpuMemSizeList, maxGpuMemSize)
			return retry, merr.WrapErrSegmentRequestResourceFailed("GPU")
		}
		currentGpuMem[minId] = minGpuMem
	}
	return false, nil
}

// A failed greedy placement alone cannot prove the plan impossible on idle GPUs.
func gpuFieldsMayFit(fields, limits []uint64) bool {
	largest := slices.Max(limits)
	if largest == 0 {
		return false
	}
	if len(fields) == 1 {
		return fields[0] < largest
	}
	var capacity uint64
	for _, limit := range limits {
		if limit > 0 {
			capacity = addLoadBytes(capacity, limit-1) // Placement is strictly below the threshold.
		}
	}
	sizes := slices.Clone(fields)
	slices.Sort(sizes)
	for i, size := range sizes {
		if size > capacity {
			return false
		}
		if capacity != math.MaxUint64 {
			capacity -= size
		}
		if size == 0 || (i > 0 && size == sizes[i-1]) {
			continue
		}
		// Each remaining field needs at least size bytes on a single device.
		var slots uint64
		for _, limit := range limits {
			if limit > 0 {
				slots = addLoadBytes(slots, (limit-1)/size)
			}
		}
		if slots < uint64(len(sizes)-i) {
			return false
		}
	}
	return true
}

// TODO: Use the native plan's captured schema and changed index IDs. A retained
// GPU index can still consume the GPU slot when only a CPU index changes.
// estimatePlanGPUResources preserves the existing Go GPU feasibility check.
// It does not reserve devices or infer a placement for native execution.
func estimatePlanGPUResources(schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo, hasIndexLoads bool) ([]uint64, error) {
	if !hasIndexLoads {
		return nil, nil
	}
	var helper *typeutil.SchemaHelper
	var sizes []uint64
	for _, index := range info.GetIndexInfos() {
		if len(index.GetIndexFilePaths()) == 0 || !loadresource.PreparedIndexRequiresGPU(index.GetIndexParams()) {
			continue
		}
		if helper == nil {
			var err error
			helper, err = typeutil.CreateSchemaHelper(schema)
			if err != nil {
				return nil, err
			}
		}
		field, err := helper.GetFieldFromID(index.GetFieldID())
		if err != nil {
			continue
		} // Dropped fields are not loaded.
		usage, err := loadresource.EstimatePreparedIndexLoadResource(field, index)
		if err != nil {
			return nil, err
		}
		sizes = append(sizes, usage.MaxMemoryBytes)
	}
	return sizes, nil
}

// eagerBloomPeak includes both the downloaded and decoded PK stats.
func eagerBloomPeak(ctx context.Context, info *querypb.SegmentLoadInfo, pkID int64) (uint64, error) {
	resolver := packed.NewStatsResolverFromLoadInfo(info).WithLoadManifest(ctx)
	size, err := resolver.BloomFilterMemorySize(ctx, pkID)
	if err != nil {
		return 0, err
	}
	if size > 0 || info.GetManifestPath() == "" {
		return uint64(max(size, 0)) * 2, nil
	}
	// The same resolver reuses the pinned or already decoded manifest.
	paths, err := resolver.BloomFilterPaths(ctx, pkID)
	if err != nil || len(paths) == 0 {
		return 0, err
	}
	if aggregate := info.GetStats().GetStatsBinlogSize(); aggregate > 0 {
		return uint64(aggregate) * 2, nil
	}
	// At the default 0.1% false-positive rate a Bloom filter needs about
	// 14.4 bits/key. Allow 4 bytes/key per copy for blocking and encoding.
	const peakBytesPerRow = 2 * 4
	rows := uint64(max(info.GetNumOfRows(), 1))
	if rows > math.MaxUint64/peakBytesPerRow {
		return math.MaxUint64, nil
	}
	return rows * peakBytesPerRow, nil
}

func estimatePhysicalLoad(ctx context.Context, schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo, estimate segcore.SegmentLoadEstimate, pk pkLoadMode) (*loadEstimate, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	gpu, err := estimatePlanGPUResources(schema, info, estimate.HasIndexLoads)
	if err != nil {
		return nil, err
	}
	var ancillary loadresource.SegmentResourceUsage
	if pk != reusePK {
		var pkPeak *uint64
		if pk.readsStats() {
			peak, err := eagerBloomPeak(ctx, info, segments.GetPkField(schema).GetFieldID())
			if err != nil {
				return nil, err
			}
			pkPeak = &peak
		}
		ancillary = loadresource.EstimateAncillaryLoadingResource(schema, info, pkPeak, estimate.DeltaDataExpansionFactor)
	}
	fixed := addLoadResources(
		LoadResource{MemorySize: estimate.NativeLoading.MemoryBytes, DiskSize: estimate.NativeLoading.DiskBytes},
		LoadResource{MemorySize: ancillary.MemoryBytes},
	)
	inflight := addLoadBytes(ancillary.InflightBytes, estimate.NativeLoading.InflightBytes)
	if inflight == 0 && fixed.IsZero() && estimate.SharedOverhead.IsZero() && len(gpu) == 0 {
		return nil, ctx.Err()
	}
	return &loadEstimate{
		InflightBytes:      inflight,
		MemorySize:         fixed.MemorySize,
		DiskSize:           fixed.DiskSize,
		MmapFieldCount:     estimate.NativeLoading.MmapFieldCount,
		FieldGpuMemorySize: gpu,
		SharedOverhead:     estimate.SharedOverhead,
	}, nil
}
