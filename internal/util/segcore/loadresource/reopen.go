package loadresource

import (
	"context"
	"math"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ReopenActions describes new allocations only. The old read can outlive the
// entire operation, so removing resources never earns an admission credit.
type ReopenActions struct {
	Indexes  []ReopenIndex
	Binlogs  []int64
	Groups   [][]int64
	Fallback string
}

type ReopenIndex struct {
	Field, Index, Build, Version int64
}

func indexIdentity(index *querypb.FieldIndexInfo) ReopenIndex {
	return ReopenIndex{index.GetFieldID(), index.GetIndexID(), index.GetBuildID(), index.GetIndexVersion()}
}

// EstimateReopenResource returns a nonempty reason if the caller must use its
// full estimate. Keep the original target intact for index parameters and
// manifest statistics. Segcore alone decides which raw columns can be reused.
func EstimateReopenResource(ctx context.Context, schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo, actions ReopenActions, options SegmentLoadingEstimateOptions, runner Runner) (SegmentResourceUsage, string, error) {
	var usage SegmentResourceUsage
	if actions.Fallback != "" {
		return usage, actions.Fallback, nil
	}
	if options.TieredEvictionEnabled || typeutil.IsExternalCollection(schema) || len(schema.GetStructArrayFields()) != 0 || len(info.GetChildManifestPaths()) != 0 {
		return usage, "unsupported load scope", nil
	}
	logs, deltas := ResolveSegmentEstimateLogs(schema, info)
	for _, action := range actions.Indexes {
		var match *querypb.FieldIndexInfo
		for _, idx := range info.GetIndexInfos() {
			if indexIdentity(idx) == action {
				if match != nil {
					return SegmentResourceUsage{}, "ambiguous index", nil
				}
				match = idx
			}
		}
		field := typeutil.GetFieldByID(schema, action.Field)
		if field == nil || !hasIndexArtifact(match) {
			return SegmentResourceUsage{}, "unknown index", nil
		}
		if match.GetIndexSize() <= 0 {
			return SegmentResourceUsage{}, "missing index size", nil
		}
		peak, err := EstimateIndexLoadResourceWithRunner(ctx, field, info, match, runner)
		if err != nil {
			return SegmentResourceUsage{}, "", err
		}
		if peak.MaxMemoryBytes == 0 && peak.MaxDiskBytes == 0 {
			return SegmentResourceUsage{}, "missing index peak", nil
		}
		if !addPeak(&usage, peak.MaxMemoryBytes, peak.MaxDiskBytes) {
			return SegmentResourceUsage{}, "", merr.WrapErrServiceInternalMsg("reopen index peak overflow")
		}
		if gpuIndexRequiresGpu(match.IndexParams) {
			usage.FieldGPUMemoryBytes = append(usage.FieldGPUMemoryBytes, peak.MaxMemoryBytes)
		}
	}

	// Resolve each action independently. Only a unique full field set proves
	// the V3 size, even if the manifest was reordered or only one field changed.
	for _, id := range actions.Binlogs {
		var match *datapb.FieldBinlog
		for _, log := range logs {
			if log.GetFieldID() == id {
				if match != nil {
					return SegmentResourceUsage{}, "ambiguous binlog", nil
				}
				match = log
			}
		}
		if match != nil && !hasReopenSizes(match) {
			return SegmentResourceUsage{}, "missing binlog size", nil
		}
		// Legacy packed groups use a system-range ID even when the file
		// contains user fields. Only Segcore has resolved the child layout.
		if info.GetStorageVersion() == storage.StorageV2 && id < common.StartOfUserFieldID && len(match.GetChildFields()) == 0 {
			return SegmentResourceUsage{}, "legacy packed group", nil
		}
		if info.GetManifestPath() != "" || !chargeReopenColumn(&usage, schema, match, options) {
			return SegmentResourceUsage{}, "unknown binlog", nil
		}
	}
	if len(actions.Groups) != 0 {
		// ResolveSegmentEstimateLogs owns these copies for V3 manifests.
		if info.GetManifestPath() == "" || len(info.GetBinlogPaths()) != 0 {
			return SegmentResourceUsage{}, "unknown column group", nil
		}
		for _, log := range logs {
			slices.Sort(log.GetChildFields())
		}
	}
	// Eager and per-field lazy actions can describe the same physical group.
	// Only deduplicate after resolving an unambiguous target statistics entry.
	chargedGroups := make(map[*datapb.FieldBinlog]struct{})
	for _, fields := range actions.Groups {
		var match *datapb.FieldBinlog
		if len(fields) == 0 {
			return SegmentResourceUsage{}, "unknown column group", nil
		}
		want := slices.Sorted(slices.Values(fields))
		for _, log := range logs {
			if slices.Equal(want, log.GetChildFields()) {
				if match != nil {
					return SegmentResourceUsage{}, "ambiguous column group", nil
				}
				match = log
			}
		}
		if len(logs) == 0 || (match != nil && !hasReopenSizes(match)) {
			return SegmentResourceUsage{}, "missing column group size", nil
		}
		if _, charged := chargedGroups[match]; charged {
			continue
		}
		if !chargeReopenColumn(&usage, schema, match, options) {
			return SegmentResourceUsage{}, "unknown column group size", nil
		}
		chargedGroups[match] = struct{}{}
	}
	// QueryView replays historical deltas even on metadata-only transitions.
	for _, delta := range deltas {
		if !hasReopenSizes(delta) {
			return SegmentResourceUsage{}, "missing delta size", nil
		}
		size := loadingFieldBinlogMemorySize(delta)
		factor := float64(2)
		if size == loadingFieldBinlogDiskSize(delta) {
			factor = max(factor, options.DeltaDataExpansionFactor)
		}
		peak := math.Ceil(float64(size) * factor)
		if size <= 0 || peak >= math.MaxUint64 || !addPeak(&usage, uint64(peak), 0) {
			return SegmentResourceUsage{}, "", merr.WrapErrServiceInternalMsg("reopen delta peak overflow")
		}
	}
	return usage, "", nil
}

// A full estimate also uses these sizes. Other resources must not hide
// missing bytes for a known physical read.
func hasReopenSizes(log *datapb.FieldBinlog) bool {
	return len(log.GetBinlogs()) != 0 && !slices.ContainsFunc(log.GetBinlogs(), func(b *datapb.Binlog) bool {
		return b.GetMemorySize() <= 0
	})
}

func addPeak(usage *SegmentResourceUsage, memory, disk uint64) bool {
	if math.MaxUint64-usage.MemoryBytes < memory || math.MaxUint64-usage.DiskBytes < disk {
		return false
	}
	usage.MemoryBytes += memory
	usage.DiskBytes += disk
	return true
}

func chargeReopenColumn(usage *SegmentResourceUsage, schema *schemapb.CollectionSchema, log *datapb.FieldBinlog, options SegmentLoadingEstimateOptions) bool {
	if len(log.GetBinlogs()) == 0 {
		return false
	}
	fields := log.GetChildFields()
	if len(fields) == 0 {
		fields = []int64{log.GetFieldID()}
	}
	var mmap, heap, timestamp, variable bool
	var systemFields, userFields bool
	var heapArrays, mappedArrays reopenArrayLayout
	for _, id := range fields {
		if id == common.TimeStampField || id == common.RowIDField {
			timestamp = timestamp || id == common.TimeStampField
			systemFields = true
			continue
		}
		userFields = true
		field := typeutil.GetFieldByID(schema, id)
		if field == nil || field.GetDataType() == schemapb.DataType_Geometry {
			return false
		}
		mapped := isLoadingDataMmapEnabled(field, options)
		if field.GetDataType() == schemapb.DataType_Array {
			layout := &heapArrays
			if mapped {
				layout = &mappedArrays
			}
			if !layout.add(field) {
				return false
			}
			continue
		}
		mmap = mmap || mapped
		heap = heap || !mapped
		variable = variable || doubleMemoryDataType(field.GetDataType())
	}
	if systemFields {
		// System columns follow scalar mmap. In a mixed group the native
		// projections can have different policies, so retain the heap margin.
		mmap = mmap || options.MmapScalarField
		heap = heap || userFields || !options.MmapScalarField
	}
	for _, binlog := range log.GetBinlogs() {
		if binlog.GetMemorySize() <= 0 || (timestamp && binlog.GetEntriesNum() <= 0) {
			return false
		}
		size := uint64(binlog.GetMemorySize())
		// Allow one full decode buffer in addition to the resident column.
		// Mixed groups can allocate both mmap files and heap storage.
		if !addPeak(usage, size, 0) || (heap && !addPeak(usage, size, 0)) ||
			(mmap && !addPeak(usage, 0, size)) || (variable && !addPeak(usage, size, 0)) {
			return false
		}
		if !heapArrays.charge(usage, binlog, false) || !mappedArrays.charge(usage, binlog, true) {
			return false
		}
		if timestamp && (binlog.GetEntriesNum() > math.MaxUint64/8 || !addPeak(usage, uint64(binlog.GetEntriesNum())*8, 0)) {
			return false
		}
	}
	return true
}
