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

package taskcost

import (
	"math"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// SegmentBasis uses the worker's configured size only for requests without
// a usable task basis.
func SegmentBasis(basis int64) int64 {
	if basis > 0 {
		return basis
	}
	return paramtable.Get().DataCoordCfg.SegmentMaxSize.GetAsInt64() << 20
}

// ImportReadBasis keeps the admission floor out of read and write buffers.
// Older requests may carry only the memory budget, or neither value.
func ImportReadBasis(basis, memoryBudget int64) int64 {
	if basis <= 0 {
		basis = memoryBudget / 2
	}
	return SegmentBasis(basis)
}

// PreImportReadBatchBytes shares the scan budget across all input files.
func PreImportReadBatchBytes(req *datapb.PreImportRequest, memoryBudget int64) int64 {
	basis := ImportReadBasis(req.GetReadBasisBytes(), memoryBudget)
	return NewBudget(basis).ReadBatchBytes(len(req.GetImportFiles()))
}

// Budget holds the task basis t, before any admission floor. Only the number
// of live streams or destinations varies between stages. The unused part of
// 2t covers decoding, encoding and in-flight records. Never allocate it again.
//
// Every output stage (builder, bucket and writer) uses WriteBufferBytes(k)
// unchanged. Segment and file boundaries decide layout, not buffer capacity.
type Budget struct {
	basis int64
}

func NewBudget(basis int64) Budget {
	return Budget{basis: SegmentBasis(basis)}
}

// ReadBatchCount is also used by native Analyze, which resolves its training
// input size after sampling has been planned.
func ReadBatchCount() int64 {
	return paramtable.Get().CommonCfg.ReadBatchCount.GetAsInt64()
}

// ReadBatchBytes divides one task's read basis across rounds and simultaneous
// readers. Count live input streams, even when they share a thread pool.
// A stream may prepare N+1 while processing N. Hand it off before starting
// N+2. Storage may split a round into parallel requests, but must not add
// another queue of rounds behind the caller's prefetch.
// Pass t for a 2*t task and keep the result positive since zero can mean unlimited.
func (b Budget) ReadBatchBytes(readers int) int64 {
	return max(int64(1), b.basis/ReadBatchCount()/int64(max(1, readers)))
}

// ImportReplayBatchBytes bounds how many spilled records can be combined
// into one output. A destination that already holds a fragment can stream
// directly. The fragment target never changes its write buffer.
func (b Budget) ImportReplayBatchBytes(fragmentSize int64) int64 {
	return min(b.ReadBatchBytes(1), fragmentSize)
}

// WriteBufferBytes divides the base task budget (2t) once across all
// destinations. Neither the scheduler floor nor reader settings enter here.
func (b Budget) WriteBufferBytes(outputs int) int64 {
	coefficient := paramtable.Get().CommonCfg.WriteBufferCoefficient.GetAsInt64()
	// A positive int64 basis can be doubled safely in uint64.
	share := 2 * uint64(b.basis) / uint64(coefficient) / uint64(max(1, outputs))
	return max(1, int64(min(share, math.MaxInt64)))
}

// BinlogBytes sums decoded bytes, counting each physical column group once.
func BinlogBytes(logs []*datapb.FieldBinlog) int64 {
	var total int64
	for _, group := range logs {
		for _, log := range group.GetBinlogs() {
			if log.GetMemorySize() <= 0 {
				return 0
			}
			if log.GetMemorySize() > math.MaxInt64-total {
				return math.MaxInt64
			}
			total += log.GetMemorySize()
		}
	}
	return total
}

// InputBytes falls back to a row estimate for manifests without binlog sizes.
// Sort materializes the entire input, which may exceed one output segment.
func InputBytes(measured, rows int64, schema *schemapb.CollectionSchema) int64 {
	if measured > 0 {
		return measured
	}
	if rows > 0 && schema != nil {
		if width, err := typeutil.EstimateSizePerRecord(schema); err == nil && width > 0 {
			if rows > math.MaxInt64/int64(width) {
				return math.MaxInt64
			}
			return rows * int64(width)
		}
	}
	return 0
}

// DictionaryConcurrency admits one Text or JSON field per full GiB assigned
// to the task. Small tasks and legacy requests still process one field at a time.
func DictionaryConcurrency(memoryBytes int64, fields int) int {
	return max(1, min(fields, int(memoryBytes/(1<<30))))
}

// FieldReadBatchBytes shares a task's selected column groups among the fields
// built concurrently. A shared scalar group must only contribute once.
// The task basis limits the selected groups and covers manifest-only input.
func FieldReadBatchBytes(logs []*datapb.FieldBinlog, fields []*schemapb.FieldSchema, target int64, concurrency int) int64 {
	if len(fields) == 0 {
		return 0
	}
	var selected []*datapb.FieldBinlog
	for _, group := range logs {
		for _, field := range fields {
			id := field.GetFieldID()
			if group.GetFieldID() == id || slices.Contains(group.GetChildFields(), id) {
				selected = append(selected, group)
				break
			}
		}
	}
	basis := BinlogBytes(selected)
	if target > 0 && (basis <= 0 || basis > target) {
		basis = target
	}
	return NewBudget(basis).ReadBatchBytes(min(concurrency, len(fields)))
}
