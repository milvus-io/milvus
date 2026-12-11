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

package copysegment

import (
	"math"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func cloneStats(stats *datapb.Statistics) *datapb.Statistics {
	if stats == nil {
		return nil
	}
	return proto.Clone(stats).(*datapb.Statistics)
}

// requiresRestoreInsertStats reports whether a restored segment needs
// insert-byte statistics preserved or reconstructed beyond FieldBinlog arrays.
func requiresRestoreInsertStats(storageVersion int64, level datapb.SegmentLevel, numOfRows int64) bool {
	return storageVersion >= storage.StorageV3 && level != datapb.SegmentLevel_L0 && numOfRows > 0
}

// isIncompleteInsertStats reports whether stats lacks full insert statistics
// for a non-empty non-L0 V3 segment — either because InsertBinlogSize <= 0 or
// because an in-place schema materialization applied an additive delta onto an
// empty legacy baseline (leaving NullCounts populated only for the new column
// without the primary key, and with empty timestamps and LoadResource).
func isIncompleteInsertStats(stats *datapb.Statistics, schema *schemapb.CollectionSchema) bool {
	if stats.GetInsertBinlogSize() <= 0 {
		return true
	}
	if schema != nil && len(stats.GetNullCounts()) > 0 &&
		len(stats.GetLoadResource().GetColumnGroups()) == 0 &&
		stats.GetTimestampFrom() == 0 && stats.GetTimestampTo() == 0 {
		if pkField, err := typeutil.GetPrimaryFieldSchema(schema); err == nil && pkField != nil {
			if _, hasPK := stats.GetNullCounts()[pkField.GetFieldID()]; !hasPK {
				return true
			}
		}
	}
	return false
}

// ResolveRestoreSegmentStats returns portable authoritative Statistics from
// SegmentDescription.Stats when present. Legacy snapshots without Stats stay
// nil at registration so SyncCopySegmentTask can populate exact physical stats
// from the worker's manifest copy (falling back to binlogs or a schema estimate
// only when unavailable).
func ResolveRestoreSegmentStats(source *datapb.SegmentDescription) *datapb.Statistics {
	srcStats := cloneStats(source.GetStats())
	if !snapshotstorage.HasNonEmptySegmentStats(srcStats) {
		return nil
	}
	return srcStats
}

func sumFieldBinlogMemorySize(binlogs []*datapb.FieldBinlog) int64 {
	var total int64
	for _, fb := range binlogs {
		for _, b := range fb.GetBinlogs() {
			if size := b.GetMemorySize(); size > 0 {
				if total > math.MaxInt64-size {
					return math.MaxInt64
				}
				total += size
			}
		}
	}
	return total
}

func estimateRestoreInsertSize(schema *schemapb.CollectionSchema, numOfRows int64) int64 {
	if schema == nil || numOfRows <= 0 {
		return 0
	}
	bytesPerRow, err := typeutil.EstimateSizePerRecord(schema)
	if err != nil || bytesPerRow <= 0 {
		return 0
	}
	perRow := int64(bytesPerRow)
	if numOfRows > math.MaxInt64/perRow {
		return math.MaxInt64
	}
	return perRow * numOfRows
}
