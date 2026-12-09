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

func clonePortableStats(stats *datapb.Statistics) *datapb.Statistics {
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

// ResolveRestoreSegmentStats returns portable authoritative Statistics from
// SegmentDescription.Stats when present. Legacy snapshots without Stats stay
// nil at registration so SyncCopySegmentTask can populate exact physical stats
// from the worker's manifest copy (falling back to binlogs or a schema estimate
// only when unavailable).
func ResolveRestoreSegmentStats(source *datapb.SegmentDescription) *datapb.Statistics {
	srcStats := clonePortableStats(source.GetStats())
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
