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

package storage

import (
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const FieldLogicalSizeVersion = 1

// FieldLogicalSizesCover checks the accounting version and authoritative insert row count.
// Each field still needs its own entry in the snapshot.
func FieldLogicalSizesCover(sizes *datapb.FieldLogicalSizes, rows int64) bool {
	return sizes.GetVersion() == FieldLogicalSizeVersion && rows >= 0 && sizes.GetRowCount() == rows
}

func cloneFieldLogicalSizes(sizes *datapb.FieldLogicalSizes) *datapb.FieldLogicalSizes {
	if sizes == nil {
		return nil
	}
	out := &datapb.FieldLogicalSizes{Version: sizes.Version, RowCount: sizes.RowCount}
	if len(sizes.Fields) > 0 {
		out.Fields = make(map[int64]*datapb.FieldLogicalSize, len(sizes.Fields))
		for id, size := range sizes.Fields {
			if size != nil {
				out.Fields[id] = &datapb.FieldLogicalSize{PayloadBytes: size.PayloadBytes, ValidityBits: size.ValidityBits}
			}
		}
	}
	return out
}

// AppendFieldLogicalSizes joins disjoint batches. A field is known only if its
// entry covers both nonempty batches. Each returned entry is owned by the caller.
func AppendFieldLogicalSizes(previous *datapb.FieldLogicalSizes, previousRows int64, batch *datapb.FieldLogicalSizes, batchRows int64) *datapb.FieldLogicalSizes {
	if previousRows < 0 || batchRows < 0 || previousRows > math.MaxInt64-batchRows {
		return nil
	}
	if batchRows == 0 && FieldLogicalSizesCover(previous, previousRows) {
		return cloneFieldLogicalSizes(previous)
	}
	if !FieldLogicalSizesCover(batch, batchRows) {
		return nil
	}
	if previousRows == 0 {
		return cloneFieldLogicalSizes(batch)
	}
	if !FieldLogicalSizesCover(previous, previousRows) {
		return nil
	}
	out := &datapb.FieldLogicalSizes{
		Version:  FieldLogicalSizeVersion,
		RowCount: previousRows + batchRows,
		Fields:   make(map[int64]*datapb.FieldLogicalSize, min(len(previous.Fields), len(batch.Fields))),
	}
	for id, next := range batch.Fields {
		prior := previous.Fields[id]
		if prior == nil || next == nil || prior.PayloadBytes > math.MaxUint64-next.PayloadBytes || prior.ValidityBits > math.MaxUint64-next.ValidityBits {
			continue
		}
		out.Fields[id] = &datapb.FieldLogicalSize{
			PayloadBytes: prior.PayloadBytes + next.PayloadBytes,
			ValidityBits: prior.ValidityBits + next.ValidityBits,
		}
	}
	return out
}

// LogicalWriteAllowedFieldIDs returns the user-input field IDs counted by
// bulk-import logical write metering (#56992). System fields, generated AutoID
// primary keys (unless allow_insert_auto_id=true), and function outputs (unless
// allowInsertNonBM25FunctionOutputs=true for non-BM25/non-MinHash functions)
// are excluded.
func LogicalWriteAllowedFieldIDs(schema *schemapb.CollectionSchema) []int64 {
	allowInsertAutoID, _ := common.IsAllowInsertAutoID(schema.GetProperties()...)
	precomputed := typeutil.NewUniqueSet()
	if common.GetCollectionAllowInsertNonBM25FunctionOutputs(schema.GetProperties()) {
		for _, fn := range schema.GetFunctions() {
			// Both import pipelines always recompute BM25 and MinHash.
			if fn.GetType() == schemapb.FunctionType_BM25 || fn.GetType() == schemapb.FunctionType_MinHash {
				continue
			}
			precomputed.Insert(fn.GetOutputFieldIds()...)
		}
	}
	var ids []int64
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		id := field.GetFieldID()
		if id < common.StartOfUserFieldID || (field.GetIsFunctionOutput() && !precomputed.Contain(id)) {
			continue
		}
		if typeutil.IsAutoPKField(field) && !allowInsertAutoID {
			continue
		}
		ids = append(ids, id)
	}
	return ids
}

const (
	LogicalWriteFallbackMissingStats = "missing_stats"
	LogicalWriteFallbackMissingField = "missing_field"
)

// LogicalWriteBytesFallback builds a structured fallback descriptor for an
// unmeasured segment. When missingFieldID != 0 it classifies the failure as
// missing_field; otherwise missing_stats.
func LogicalWriteBytesFallback(segmentID, missingFieldID int64) *datapb.LogicalWriteFallback {
	if missingFieldID != 0 {
		return &datapb.LogicalWriteFallback{
			Reason:    LogicalWriteFallbackMissingField,
			SegmentId: segmentID,
			FieldId:   missingFieldID,
		}
	}
	return &datapb.LogicalWriteFallback{
		Reason:    LogicalWriteFallbackMissingStats,
		SegmentId: segmentID,
	}
}

// SumLogicalWriteBytes sums PayloadBytes for the user-input fields counted by
// bulk-import logical write metering (#56992). Returns (0, 0, false) if sizes
// do not cover rows, or (0, missingFieldID, false) if any required field is
// missing. Saturates at math.MaxInt64 on overflow.
func SumLogicalWriteBytes(schema *schemapb.CollectionSchema, sizes *datapb.FieldLogicalSizes, rows int64) (int64, int64, bool) {
	if !FieldLogicalSizesCover(sizes, rows) {
		return 0, 0, false
	}
	var total uint64
	for _, id := range LogicalWriteAllowedFieldIDs(schema) {
		size := sizes.GetFields()[id]
		if size == nil {
			return 0, id, false
		}
		if size.GetPayloadBytes() > math.MaxInt64-total {
			total = math.MaxInt64
		} else {
			total += size.GetPayloadBytes()
		}
	}
	return int64(total), 0, true
}
