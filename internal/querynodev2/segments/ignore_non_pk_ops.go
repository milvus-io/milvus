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

package segments

import (
	"context"

	"github.com/apache/arrow/go/v17/arrow"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/arrowconv"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// OffsetSelection tracks a row's origin segment and offset for later retrieval.
type OffsetSelection struct {
	SegmentIndex   int                       // index into validSegments array
	Offset         int64                     // segcore offset for RetrieveByOffsets
	ElementIndices *segcorepb.ElementIndices // element indices for element-level query (nil for doc-level)
}

// MergedResultWithOffsets carries PK merge results + offset mappings
// for the FetchFieldsData operator to retrieve full field data.
type MergedResultWithOffsets struct {
	IDs          *schemapb.IDs
	Selections   []OffsetSelection
	ElementLevel bool // true if results are element-level
}

// NewMergeByPKWithOffsetsOperator creates an operator that performs PK-ordered
// merge with timestamp-based deduplication and topK limit, tracking segment
// offsets for later field data retrieval.
//
// For element-level queries, the operator also tracks ElementIndices per row
// and counts available results by element count (not doc count).
//
// Input[0]: []*segcorepb.RetrieveResults (valid results with offsets and timestamps)
// Output[0]: *MergedResultWithOffsets (PKs + offset selections, PK-sorted)
func NewMergeByPKWithOffsetsOperator(
	topK int64,
	reduceType reduce.IReduceType,
) queryutil.Operator {
	return queryutil.NewLambdaOperator(queryutil.OpMergeByPKOffsets, func(ctx context.Context, span trace.Span, inputs ...any) ([]any, error) {
		results := inputs[0].([]*segcorepb.RetrieveResults)

		// Wrap results with timestamps for SelectMinPKWithTimestamp
		validResults := make([]*TimestampedRetrieveResult[*segcorepb.RetrieveResults], 0, len(results))
		for _, r := range results {
			tr, err := NewTimestampedRetrieveResult(r)
			if err != nil {
				return nil, merr.Wrap(err, "failed to create timestamped result")
			}
			validResults = append(validResults, tr)
		}

		if len(validResults) == 0 {
			return []any{&MergedResultWithOffsets{IDs: &schemapb.IDs{}}}, nil
		}

		// Detect element-level query
		isElementLevel := validResults[0].Result.GetElementLevel()
		if isElementLevel {
			for i, r := range validResults {
				if r.Result.GetElementLevel() != isElementLevel {
					return nil, merr.WrapErrServiceInternalMsg("inconsistent element-level flag: result[0]=%v, result[%d]=%v",
						isElementLevel, i, r.Result.GetElementLevel())
				}
				size := typeutil.GetSizeOfIDs(r.GetIds())
				if len(r.Result.GetElementIndices()) != size {
					return nil, merr.WrapErrServiceInternalMsg("element_indices length (%d) does not match ids length (%d)",
						len(r.Result.GetElementIndices()), size)
				}
			}
		}

		// Calculate loop bound
		loopEnd := 0
		for _, r := range validResults {
			loopEnd += typeutil.GetSizeOfIDs(r.GetIds())
		}

		limit := -1
		if topK != typeutil.Unlimited && reduce.ShouldUseInputLimit(reduceType) {
			limit = int(topK)
		}

		type pkEntry struct {
			selIdx int // index in selections slice
			ts     int64
		}
		cursors := make([]int64, len(validResults))
		pkMap := make(map[any]pkEntry)
		ids := &schemapb.IDs{}
		var selections []OffsetSelection
		var availableCount int
		var skipDupCnt int64

		for j := 0; j < loopEnd && (limit == -1 || availableCount < limit); j++ {
			sel, drainOneResult := typeutil.SelectMinPKWithTimestamp(validResults, cursors)
			if sel == -1 || (reduce.ShouldStopWhenDrained(reduceType) && drainOneResult) {
				break
			}

			pk := typeutil.GetPK(validResults[sel].GetIds(), cursors[sel])
			ts := validResults[sel].Timestamps[cursors[sel]]
			offset := validResults[sel].Result.GetOffset()[cursors[sel]]

			// Get element indices and count for element-level query
			var elemIndices *segcorepb.ElementIndices
			elemCount := 1
			if isElementLevel {
				elemIndicesList := validResults[sel].Result.GetElementIndices()
				if int(cursors[sel]) < len(elemIndicesList) {
					elemIndices = elemIndicesList[cursors[sel]]
					elemCount = len(elemIndices.GetIndices())
				}
			}

			if entry, ok := pkMap[pk]; !ok {
				pkMap[pk] = pkEntry{selIdx: len(selections), ts: ts}
				typeutil.AppendPKs(ids, pk)
				selections = append(selections, OffsetSelection{
					SegmentIndex:   sel,
					Offset:         offset,
					ElementIndices: elemIndices,
				})
				availableCount += elemCount
			} else {
				skipDupCnt++
				// Duplicate PK: keep the one with higher timestamp
				if ts != 0 && ts > entry.ts {
					// Adjust element count for element-level
					if isElementLevel {
						oldElemCount := len(selections[entry.selIdx].ElementIndices.GetIndices())
						availableCount = availableCount - oldElemCount + elemCount
					}
					pkMap[pk] = pkEntry{selIdx: entry.selIdx, ts: ts}
					selections[entry.selIdx] = OffsetSelection{
						SegmentIndex:   sel,
						Offset:         offset,
						ElementIndices: elemIndices,
					}
				}
			}

			cursors[sel]++
		}

		if skipDupCnt > 0 {
			mlog.Debug(ctx, "skip duplicated PKs during IgnoreNonPk merge",
				mlog.Int64("dupCount", skipDupCnt))
		}

		return []any{&MergedResultWithOffsets{
			IDs:          ids,
			Selections:   selections,
			ElementLevel: isElementLevel,
		}}, nil
	})
}

// NewFetchFieldsDataOperator creates an operator that retrieves full field data
// from segments using offset-based retrieval. This is the second stage of the
// IgnoreNonPk pipeline: after PK merge + dedup + topK, fetch actual field data
// only for the selected rows.
//
// When zero-copy is enabled, a single CGO call returns an Arrow RecordBatch.
// Otherwise, this uses the per-segment proto serialization path.
//
// Input[0]: *MergedResultWithOffsets
// Output[0]: *segcorepb.RetrieveResults (with IDs and full FieldsData)
func NewFetchFieldsDataOperator(
	validSegments []Segment,
	manager *Manager,
	retrievePlan *segcore.RetrievePlan,
	fieldSchemaMap map[int64]*schemapb.FieldSchema,
) queryutil.Operator {
	return queryutil.NewLambdaOperator(queryutil.OpFetchFields, func(ctx context.Context, span trace.Span, inputs ...any) ([]any, error) {
		merged := inputs[0].(*MergedResultWithOffsets)

		ret := &segcorepb.RetrieveResults{
			Ids:          merged.IDs,
			ElementLevel: merged.ElementLevel,
		}

		if len(merged.Selections) == 0 {
			return []any{ret}, nil
		}

		if paramtable.Get().CommonCfg.InterfaceZeroCopyEnabled.GetAsBool() {
			return fetchFieldsArrow(ctx, validSegments, retrievePlan, fieldSchemaMap, merged, ret)
		}
		return fetchFieldsProto(ctx, validSegments, manager, retrievePlan, merged, ret)
	})
}

// fetchFieldsArrow retrieves fields via a single CGO call returning an Arrow
// RecordBatch, then converts to proto.
func fetchFieldsArrow(
	ctx context.Context,
	validSegments []Segment,
	retrievePlan *segcore.RetrievePlan,
	fieldSchemaMap map[int64]*schemapb.FieldSchema,
	merged *MergedResultWithOffsets,
	ret *segcorepb.RetrieveResults,
) ([]any, error) {
	rec, err := fetchFieldsAsRecord(ctx, validSegments, retrievePlan, merged, paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64())
	if err != nil {
		return nil, err
	}
	defer rec.Release()

	fields, err := decodeFetchedArrowFields(rec, fieldSchemaMap)
	if err != nil {
		return nil, err
	}
	if err := assembleArrowFields(fields, merged, ret, paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()); err != nil {
		return nil, err
	}
	return []any{ret}, nil
}

func decodeFetchedArrowFields(rec arrow.Record, fieldSchemaMap map[int64]*schemapb.FieldSchema) ([]*schemapb.FieldData, error) {
	fieldsData, err := arrowconv.ArrowFieldsToProto(rec, fieldSchemaMap)
	if err != nil {
		return nil, err
	}

	// ArrowFieldsToProto fills FieldName from the schema; fetchFieldsProto
	// leaves it empty and the proxy fills it in complement_fields. Clearing it
	// keeps the two interchangeable byte-for-byte, which matters because the
	// flag selecting between them is per-node and refreshable, so results from
	// both can meet in one reduce that merges columns positionally.
	for _, fd := range fieldsData {
		fd.FieldName = ""
	}
	return fieldsData, nil
}

func assembleArrowFields(fields []*schemapb.FieldData, merged *MergedResultWithOffsets, ret *segcorepb.RetrieveResults, maxOutputSize int64) error {
	ret.FieldsData = fields
	var retSize int64
	for _, fd := range ret.FieldsData {
		retSize += int64(proto.Size(fd))
	}
	if retSize > maxOutputSize {
		ret.FieldsData = nil
		return merr.WrapErrParameterInvalidMsg("query results exceed the maxOutputSize Limit %d", maxOutputSize)
	}

	if merged.ElementLevel {
		for _, sel := range merged.Selections {
			ret.ElementIndices = append(ret.ElementIndices, sel.ElementIndices)
		}
	}
	return nil
}

// fetchFieldsProto retrieves fields via per-segment RetrieveByOffsets (proto
// serialize/unmarshal), then interleaves rows in PK order.
func fetchFieldsProto(
	ctx context.Context,
	validSegments []Segment,
	manager *Manager,
	retrievePlan *segcore.RetrievePlan,
	merged *MergedResultWithOffsets,
	ret *segcorepb.RetrieveResults,
) ([]any, error) {
	groups := make(map[int][]int64)
	for _, sel := range merged.Selections {
		groups[sel.SegmentIndex] = append(groups[sel.SegmentIndex], sel.Offset)
	}

	segmentResults := make([]*segcorepb.RetrieveResults, len(validSegments))
	fetch := func(ctx context.Context, idx int) error {
		return doOnSegment(ctx, manager, validSegments[idx], func(ctx context.Context, segment Segment) error {
			r, err := segment.RetrieveByOffsets(ctx, &segcore.RetrievePlanWithOffsets{
				RetrievePlan: retrievePlan, Offsets: groups[idx],
			})
			segmentResults[idx] = r
			return err
		})
	}
	futures := make([]*conc.Future[any], 0, len(groups))
	for idx := range groups {
		futures = append(futures, GetSQPool().Submit(func() (any, error) { return nil, fetch(ctx, idx) }))
	}
	if err := conc.BlockOnAll(futures...); err != nil {
		return nil, err
	}

	if err := assembleFetchedFields(segmentResults, merged, ret, paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()); err != nil {
		return nil, err
	}
	return []any{ret}, nil
}

func assembleFetchedFields(segmentResults []*segcorepb.RetrieveResults, merged *MergedResultWithOffsets, ret *segcorepb.RetrieveResults, maxOutputSize int64) error {
	// Each segment reports the cost of its entire offset batch, even
	// when multiple selected rows refer to the same segment.
	for _, r := range segmentResults {
		ret.ScannedRemoteBytes += r.GetScannedRemoteBytes()
		ret.ScannedTotalBytes += r.GetScannedTotalBytes()
		if ret.FieldsData == nil && len(r.GetFieldsData()) != 0 {
			ret.FieldsData = typeutil.PrepareResultFieldData(r.GetFieldsData(), int64(len(merged.Selections)))
		}
	}

	if ret.FieldsData == nil {
		return nil
	}

	idxComputers := make([]*typeutil.FieldDataIdxComputer, len(segmentResults))
	for i, r := range segmentResults {
		if r != nil {
			idxComputers[i] = typeutil.NewFieldDataIdxComputer(r.GetFieldsData())
		}
	}

	segmentResOffset := make([]int64, len(segmentResults))
	var retSize int64

	for _, sel := range merged.Selections {
		r := segmentResults[sel.SegmentIndex]
		if r == nil {
			continue
		}
		fieldsData := r.GetFieldsData()
		fieldIdxs := idxComputers[sel.SegmentIndex].Compute(segmentResOffset[sel.SegmentIndex])
		retSize += typeutil.AppendFieldData(ret.FieldsData, fieldsData, segmentResOffset[sel.SegmentIndex], fieldIdxs...)
		segmentResOffset[sel.SegmentIndex]++

		if retSize > maxOutputSize {
			return merr.WrapErrParameterInvalidMsg("query results exceed the maxOutputSize Limit %d", maxOutputSize)
		}
	}

	if merged.ElementLevel {
		for _, sel := range merged.Selections {
			ret.ElementIndices = append(ret.ElementIndices, sel.ElementIndices)
		}
	}

	return nil
}

// fetchFieldsAsRecord retrieves field data for the selected rows as a
// single Arrow RecordBatch across all segments, ordered by
// merged.Selections.
func fetchFieldsAsRecord(
	ctx context.Context,
	validSegments []Segment,
	retrievePlan *segcore.RetrievePlan,
	merged *MergedResultWithOffsets,
	maxOutputSize int64,
) (arrow.Record, error) {
	var pins fieldReadPins
	defer pins.release()
	native := make([]segcore.CSegment, len(validSegments))
	for i, segment := range validSegments {
		handle, err := pins.borrow(segment)
		if err != nil {
			return nil, err
		}
		native[i] = handle
	}

	segIndices := make([]int32, len(merged.Selections))
	segOffsets := make([]int64, len(merged.Selections))
	for i, sel := range merged.Selections {
		segIndices[i] = int32(sel.SegmentIndex)
		segOffsets[i] = sel.Offset
	}

	return retrySegmentReadGate(ctx, SegmentTypeSealed,
		func() (arrow.Record, error) {
			return segcore.FillRetrieveFieldsOrdered(ctx, native, retrievePlan, segIndices, segOffsets, maxOutputSize)
		}, waitSegmentReadGateRetry)
}

// QueryView handles already retain their exact native read state. Direct
// LocalSegment callers need a pin for the duration of the native call.
type fieldReadPins struct{ locals []*LocalSegment }

func (p *fieldReadPins) borrow(segment Segment) (segcore.CSegment, error) {
	if local, ok := segment.(*LocalSegment); ok && local != nil {
		if err := local.PinIfNotReleased(); err != nil {
			return nil, err
		}
		p.locals = append(p.locals, local)
	}
	handle, _, err := queryScanNativeSegment(segment)
	return handle, err
}

func (p *fieldReadPins) release() {
	for _, local := range p.locals {
		local.Unpin()
	}
}
