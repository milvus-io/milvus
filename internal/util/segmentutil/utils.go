package segmentutil

import (
	"context"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// NativeManifestPath returns the pointer used to read manifest-backed data.
// As in snapshot import, a V2 path can be a plain object key alongside
// explicit binlogs. Keep packed JSON descriptors and the path-based fallback
// for records without an explicit storage version.
func NativeManifestPath(seg *datapb.SegmentInfo) string {
	path := seg.GetManifestPath()
	if seg.GetStorageVersion() == storage.StorageV2 && !strings.HasPrefix(strings.TrimSpace(path), "{") {
		return ""
	}
	return path
}

// ToPersistentSegmentInfo returns the public metadata for a selected segment.
func ToPersistentSegmentInfo(info *datapb.SegmentInfo) *milvuspb.PersistentSegmentInfo {
	return &milvuspb.PersistentSegmentInfo{
		SegmentID:      info.GetID(),
		CollectionID:   info.GetCollectionID(),
		PartitionID:    info.GetPartitionID(),
		NumRows:        info.GetNumOfRows(),
		State:          info.GetState(),
		Level:          commonpb.SegmentLevel(info.GetLevel()),
		IsSorted:       info.GetIsSorted(),
		StorageVersion: info.GetStorageVersion(),
		InsertChannel:  info.GetInsertChannel(),
		CompactionFrom: info.GetCompactionFrom(),
	}
}

// ReCalcRowCount re-calculates number of rows of `oldSeg` based on its bin log count, and correct its value in its
// cloned copy, which is `newSeg`.
// Note that `segCloned` should be a copied version of `seg`.
func ReCalcRowCount(seg, segCloned *datapb.SegmentInfo) {
	// V3 segments resolve row counts via SegmentInfo.NumOfRows (advanced from
	// the writer checkpoint) and Statistics; their binlog arrays are a
	// pass-through cache that may be empty (recovery) or delta-only (growing
	// source flush), so array-derived counts are never authoritative for them.
	if seg.GetStorageVersion() == storage.StorageV3 {
		return
	}
	// `segment` is not mutated but only cloned above and is safe to be referred here.
	if newCount := CalcRowCountFromBinLog(seg); newCount != seg.GetNumOfRows() && newCount > 0 {
		mlog.Warn(context.TODO(), "segment row number meta inconsistent with bin log row count and will be corrected",
			mlog.FieldSegmentID(seg.GetID()),
			mlog.Int64("segment meta row count (wrong)", seg.GetNumOfRows()),
			mlog.Int64("segment bin log row count (correct)", newCount))
		// Update the corrected row count.
		segCloned.NumOfRows = newCount
	}
}

// CalcRowCountFromBinLog calculates # of rows of a segment from bin logs
func CalcRowCountFromBinLog(seg *datapb.SegmentInfo) int64 {
	var rowCt int64
	if len(seg.GetBinlogs()) > 0 {
		for _, ct := range seg.GetBinlogs()[0].GetBinlogs() {
			rowCt += ct.GetEntriesNum()
			// This segment contains stale log with incorrect entries num,
			if ct.GetEntriesNum() <= 0 {
				return -1
			}
		}
	}
	return rowCt
}

// CalcDelRowCountFromDeltaLog calculates deleted rows of a L0 segment from delta logs
func CalcDelRowCountFromDeltaLog(seg *datapb.SegmentInfo) int64 {
	var rowCt int64
	if len(seg.GetDeltalogs()) > 0 {
		for _, dls := range seg.GetDeltalogs() {
			for _, dl := range dls.GetBinlogs() {
				rowCt += dl.GetEntriesNum()
			}
		}
	}
	return rowCt
}
