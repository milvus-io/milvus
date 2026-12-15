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
	Indexes       []ReopenIndex
	Binlogs       []int64
	Groups        [][]int64
	Fallback      string
	ManifestBytes uint64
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
	logs, _ := ResolveSegmentEstimateLogs(schema, info)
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
		if field == nil || len(match.GetIndexFilePaths()) == 0 {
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
		columnOptions := options
		if info.GetStorageVersion() < storage.StorageV2 && (id == common.TimeStampField || id == common.RowIDField) {
			// The V1 reader owns the timestamp vector and drains row IDs.
			// Neither system field creates an mmap file.
			columnOptions.MmapScalarField = false
		}
		if info.GetManifestPath() != "" || !chargeReopenColumn(&usage, schema, match, columnOptions) {
			return SegmentResourceUsage{}, "unknown binlog", nil
		}
		// V1 (including its persisted alias) loads one field per binlog.
		if info.GetStorageVersion() >= storage.StorageV2 {
			continue
		}
		field := typeutil.GetFieldByID(schema, id)
		if field.GetDataType() != schemapb.DataType_Bool && !field.GetIsPrimaryKey() {
			continue
		}
		for _, b := range match.GetBinlogs() {
			if b.GetEntriesNum() <= 0 {
				return SegmentResourceUsage{}, "missing V1 row count", nil
			}
			if !chargeV1Extra(&usage, field, b, info.GetIsSorted(), options) {
				return SegmentResourceUsage{}, "", merr.WrapErrServiceInternalMsg("reopen V1 peak overflow")
			}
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
	// Ordinary in-place reopen retains its delete state. External refreshes
	// that can replay deltas go through the original full path.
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
		// 3.0 may implicitly build a temporary vector index during a raw load.
		if options.EnableInterimSegmentIndex && !options.GrowingMmapEnabled && supportInterimIndexDataTypeForLoading(field.GetDataType()) {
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

// chargeV1Extra adds allocations beyond the decode and resident bytes already
// charged for a V1 Boolean or primary-key column.
func chargeV1Extra(usage *SegmentResourceUsage, field *schemapb.FieldSchema, b *datapb.Binlog, sorted bool, options SegmentLoadingEstimateOptions) bool {
	rows := uint64(b.GetEntriesNum())
	size := uint64(b.GetMemorySize())
	if field.GetDataType() == schemapb.DataType_Bool {
		// Arrow bit-packs values, whereas ChunkWriter stores a bool per row.
		resident := rows
		if field.GetNullable() {
			resident += (rows + 7) / 8
		}
		extra := max(resident, size) - size
		if isLoadingDataMmapEnabled(field, options) {
			return addPeak(usage, 0, extra)
		}
		return addPeak(usage, extra, 0)
	}

	// BuildPkIndexSlot eagerly pins the V1 index. PkIndexTranslator holds
	// all_pks alongside offset2pk and an unsorted key/offset array.
	var perRow uint64
	if field.GetDataType() == schemapb.DataType_Int64 {
		perRow = 8 + 8
		if !sorted {
			perRow += 16 // aligned pair<int64_t, int32_t>
		}
	} else if !sorted {
		// Unsorted VARCHAR owns the string payload in addition to the
		// std::string and offset budget used by estimate_pk_index_bytes.
		perRow = 32 + 16
		if !addPeak(usage, size, 0) {
			return false
		}
	}
	return perRow == 0 || (rows <= math.MaxUint64/perRow && addPeak(usage, rows*perRow, 0))
}
