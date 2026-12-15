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

	// Delete replay runs on the physical segment before publishing the fork.
	// This metadata is supplied locally, never by the native plan.
	ReplayBase         *querypb.SegmentLoadInfo `json:"-"`
	LastDeltaTimestamp uint64                   `json:"-"`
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
	logs, deltas := info.GetBinlogPaths(), info.GetDeltalogs()
	if info.GetManifestPath() != "" {
		// Segcore plans manifest groups even when sort compaction retained
		// explicit binlogs. Use the same statistics before and after recovery.
		if info.GetStorageVersion() != storage.StorageV3 || info.GetStats().GetLoadResource() == nil {
			return usage, "unsupported manifest statistics", nil
		}
		logs, deltas = manifestEstimateLogs(info.GetStats(), info.GetNumOfRows())
	}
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

	var helper *typeutil.SchemaHelper
	indexedFields := make(map[int64]struct{})
	if len(actions.Binlogs) != 0 || len(actions.Groups) != 0 {
		var err error
		helper, err = typeutil.CreateSchemaHelper(schema)
		if err != nil {
			return SegmentResourceUsage{}, "unknown column schema", nil
		}
		// Reused indexes suppress interim builds too, but only new builds
		// have an index peak. Never skip an explicit raw read from the plan.
		for _, index := range info.GetIndexInfos() {
			if hasIndexArtifact(index) {
				indexedFields[index.GetFieldID()] = struct{}{}
			}
		}
	}
	chargeColumn := func(log *datapb.FieldBinlog) bool {
		if log == nil {
			return false
		}
		fields := loadingColumnFields(log)
		for _, id := range fields {
			if id == common.TimeStampField || id == common.RowIDField {
				continue
			}
			field, err := helper.GetFieldFromID(id)
			if err != nil || field.GetDataType() == schemapb.DataType_None || field.GetDataType() == schemapb.DataType_Geometry || typeutil.IsNativeListArrayField(field) {
				return false
			}
		}
		if slices.Contains(fields, common.TimeStampField) && slices.ContainsFunc(log.GetBinlogs(), func(b *datapb.Binlog) bool {
			return b.GetEntriesNum() <= 0
		}) {
			return false
		}
		memory, disk := estimateLoadingColumn(ctx, helper, log, fields, indexedFields, options)
		return addPeak(&usage, memory, disk)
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
		if info.GetManifestPath() != "" || !chargeColumn(match) {
			return SegmentResourceUsage{}, "unknown binlog", nil
		}
	}
	if len(actions.Groups) != 0 {
		if info.GetManifestPath() == "" {
			return SegmentResourceUsage{}, "unknown column group", nil
		}
		// Only sort the private field lists from manifestEstimateLogs.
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
		if !chargeColumn(match) {
			return SegmentResourceUsage{}, "unknown column group size", nil
		}
		chargedGroups[match] = struct{}{}
	}
	if reason, err := chargeReopenDeletes(&usage, schema, info, actions, logs, deltas, options); reason != "" || err != nil {
		return SegmentResourceUsage{}, reason, err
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
