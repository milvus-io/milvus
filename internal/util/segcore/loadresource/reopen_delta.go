package loadresource

import (
	"math"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/parameterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// QueryView replays historical deletes even on metadata-only transitions.
// ResolveSegmentEstimateLogs collapses the entire V3 manifest into one size
// record. Its row count is an independent statistic, not the segment row count.
func chargeReopenDeletes(usage *SegmentResourceUsage, schema *schemapb.CollectionSchema, info *querypb.SegmentLoadInfo, actions ReopenActions, logs, deltas []*datapb.FieldBinlog, options SegmentLoadingEstimateOptions) (string, error) {
	stats := info.GetStats()
	manifest := info.GetManifestPath() != ""
	if manifest && (stats.GetLoadResource() == nil ||
		(len(deltas) == 0 && (stats.GetDeleteNumRows() != 0 || stats.GetDeltaBinlogCount() != 0 || stats.GetDeltaBinlogSize() != 0))) {
		return "missing manifest delete statistics", nil
	}
	if len(deltas) == 0 {
		return "", nil
	}
	pk, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil || (pk.GetDataType() != schemapb.DataType_Int64 && pk.GetDataType() != schemapb.DataType_VarChar) {
		return "unknown delete primary key", nil
	}
	replay := false
	for _, delta := range deltas {
		if len(delta.GetBinlogs()) == 0 {
			return "missing delta size", nil
		}
		for _, log := range delta.GetBinlogs() {
			// Match segmentLoader.loadDeltalogs. This watermark only advances,
			// and manifest reads do not filter individual paths by timestamp.
			if !manifest && log.GetTimestampTo() > 0 && log.GetTimestampTo() < actions.LastDeltaTimestamp {
				continue
			}
			if log.GetMemorySize() <= 0 {
				return "missing delta size", nil
			}
			replay = true
			rows := log.GetEntriesNum()
			if manifest {
				rows = stats.GetDeleteNumRows()
			}
			if rows <= 0 {
				return "missing delete row count", nil
			}
			if reason, err := chargeDeleteBatch(usage, pk, log, uint64(rows), options.DeltaDataExpansionFactor); reason != "" || err != nil {
				return reason, err
			}
		}
	}

	// Replay can synchronously pin a cold PK cell. Cache residency is not
	// guaranteed across admission, so budget one build for the whole replay.
	if !replay {
		return "", nil
	}
	base := actions.ReplayBase
	if base == nil {
		base = info
	}
	if base.GetIsSorted() {
		return "", nil
	}
	if base.GetNumOfRows() <= 0 {
		return "missing PK index row count", nil
	}
	rows := uint64(base.GetNumOfRows())
	// SystemIndexTranslator: estimate_pk_index_bytes plus all_pks (INT64)
	// or StringViews (VARCHAR) and owned string contents.
	resident, scratch := uint64(16), uint64(8)
	if pk.GetDataType() == schemapb.DataType_VarChar {
		resident, scratch = 48, 16
		bytes, ok := reopenPKStringBytes(pk, rows, logs)
		if !ok {
			return "missing PK string size", nil
		}
		if !addPeak(usage, bytes, 0) {
			return "", merr.WrapErrServiceInternalMsg("reopen PK string size overflow")
		}
	}
	if !addPeak(usage, max(1024, reopenProduct(rows, resident)), 0) || !addPeak(usage, reopenProduct(rows, scratch), 0) {
		return "", merr.WrapErrServiceInternalMsg("reopen PK build peak overflow")
	}
	return "", nil
}

func chargeDeleteBatch(usage *SegmentResourceUsage, pk *schemapb.FieldSchema, log *datapb.Binlog, rows uint64, expansion float64) (string, error) {
	// Go DeltaData (16), wire IDs (up to 10), parsed IDs (8), PkType (40),
	// and SortByTimestamp's permutation and timestamp buffers (16), rounded
	// up for INT64. VARCHAR uses string headers and repeated string pointers.
	const intRow, stringRow = 96, 128
	size := uint64(log.GetMemorySize())
	backfilled := log.GetMemorySize() == log.GetLogSize()
	peak := reopenProduct(rows, intRow)
	if pk.GetDataType() == schemapb.DataType_VarChar {
		peak = reopenProduct(rows, stringRow)
		// The key bytes can coexist in Go, the serialized IDs, the native
		// protobuf and PkType. Compressed log bytes cannot bound key length.
		keyBytes := size
		if backfilled {
			length, err := parameterutil.GetMaxLength(pk)
			if err != nil || length <= 0 {
				return "missing delete key length", nil
			}
			keyBytes = reopenProduct(rows, uint64(length))
		}
		if keyBytes > (math.MaxUint64-peak)/4 {
			return "", merr.WrapErrServiceInternalMsg("reopen delete key peak overflow")
		}
		peak += 4 * keyBytes
	}
	// Preserve the previous read/decode allowance for large legacy files.
	peak = max(peak, 2*size)
	if backfilled && expansion > 2 {
		expanded := math.Ceil(float64(size) * expansion)
		if expanded >= math.MaxUint64 {
			return "", merr.WrapErrServiceInternalMsg("reopen delta expansion overflow")
		}
		peak = max(peak, uint64(expanded))
	}
	if peak == math.MaxUint64 || !addPeak(usage, peak, 0) {
		return "", merr.WrapErrServiceInternalMsg("reopen delta peak overflow")
	}
	return "", nil
}

func reopenPKStringBytes(pk *schemapb.FieldSchema, rows uint64, logs []*datapb.FieldBinlog) (uint64, bool) {
	// A complete packed group bounds its PK bytes even for shared groups.
	for _, group := range logs {
		if !slices.Contains(loadingColumnFields(group), pk.GetFieldID()) {
			continue
		}
		var size uint64
		for _, log := range group.GetBinlogs() {
			if log.GetMemorySize() <= 0 || log.GetMemorySize() == log.GetLogSize() || uint64(log.GetMemorySize()) > math.MaxUint64-size {
				size = 0
				break
			}
			size += uint64(log.GetMemorySize())
		}
		if size > 0 {
			return size, true
		}
	}
	length, err := parameterutil.GetMaxLength(pk)
	if err != nil || length <= 0 {
		return 0, false
	}
	return reopenProduct(rows, uint64(length)), true
}

// Saturate intermediate upper bounds. The final peak must fit in the budget.
func reopenProduct(x, y uint64) uint64 {
	if y != 0 && x > math.MaxUint64/y {
		return math.MaxUint64
	}
	return x * y
}
