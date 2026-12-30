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

package segcore

/*
#cgo pkg-config: milvus_core

#include <stdlib.h>
#include <string.h>
#include "common/arrow_c_data_c.h"
#include "futures/future_c.h"
#include "segcore/boost_score_c.h"

static inline void**
MilvusGoBoostScoreAllocPointerArray(int64_t count) {
    return (void**)calloc((size_t)count, sizeof(void*));
}

static inline void
MilvusGoBoostScoreSetPointerArray(void** array, int64_t index, void* value) {
    array[index] = value;
}
*/
import "C"

import (
	"context"
	"runtime"
	"sync"
	"unsafe"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/cdata"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/util/cgo"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// parsedScorers holds the parsed score functions of a search request. The segments
// of the search share them, because the filter of a score function can hold sets of
// many megabytes, and parsing it decodes them.
type parsedScorers struct {
	mu      sync.Mutex
	scorers map[*planpb.ScoreFunction]parsedScorer
}

type parsedScorer struct {
	scorer C.CScorer
	err    error
}

// get parses the score function when the first segment asks for it. Segments that
// ask in the meantime wait for the result, which can be an error. A scorer is valid
// until release.
func (p *parsedScorers) get(plan *SearchPlan, scoreFunction *planpb.ScoreFunction) (C.CScorer, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	parsed, ok := p.scorers[scoreFunction]
	if !ok {
		parsed.scorer, parsed.err = parseScorer(plan, scoreFunction)
		if p.scorers == nil {
			p.scorers = make(map[*planpb.ScoreFunction]parsedScorer)
		}
		p.scorers[scoreFunction] = parsed
	}
	return parsed.scorer, parsed.err
}

func (p *parsedScorers) release() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, parsed := range p.scorers {
		if parsed.scorer != nil {
			deleteScorer(unsafe.Pointer(parsed.scorer))
		}
	}
	p.scorers = nil
}

// deleteScorer takes an unsafe.Pointer because tests replace it and cannot name C types.
func deleteScorer(scorer unsafe.Pointer) {
	C.DeleteScorer(C.CScorer(scorer))
}

func parseScorer(plan *SearchPlan, scoreFunction *planpb.ScoreFunction) (C.CScorer, error) {
	blob, err := proto.Marshal(scoreFunction)
	if err != nil {
		return nil, merr.Wrap(err, "failed to marshal score function")
	}
	if len(blob) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("empty score function")
	}
	var scorer C.CScorer
	status := C.CreateScorer(plan.cSearchPlan, unsafe.Pointer(&blob[0]), C.int64_t(len(blob)), &scorer)
	if err := ConsumeCStatusIntoError(&status); err != nil {
		return nil, merr.Wrap(err, "failed to create scorer")
	}
	return scorer, nil
}

func ComputeScorerScoresOnChunkedOffsets(segment CSegment, searchReq *SearchRequest, scoreFunction *planpb.ScoreFunction, offsets *arrow.Chunked) (*arrow.Chunked, error) {
	return computeScorerScoresOnChunkedOffsets(context.Background(), segment, searchReq, scoreFunction, offsets, false)
}

func AsyncComputeScorerScoresOnChunkedOffsets(ctx context.Context, segment CSegment, searchReq *SearchRequest, scoreFunction *planpb.ScoreFunction, offsets *arrow.Chunked) (*arrow.Chunked, error) {
	return computeScorerScoresOnChunkedOffsets(ctx, segment, searchReq, scoreFunction, offsets, true)
}

func computeScorerScoresOnChunkedOffsets(ctx context.Context, segment CSegment, searchReq *SearchRequest, scoreFunction *planpb.ScoreFunction, offsets *arrow.Chunked, async bool) (*arrow.Chunked, error) {
	if segment == nil {
		return nil, merr.WrapErrParameterInvalidMsg("segment is nil")
	}
	if searchReq == nil || searchReq.plan == nil {
		return nil, merr.WrapErrParameterInvalidMsg("search request or plan is nil")
	}
	if scoreFunction == nil {
		return nil, merr.WrapErrParameterInvalidMsg("score function is nil")
	}
	if offsets == nil {
		return nil, merr.WrapErrParameterInvalidMsg("offsets is nil")
	}
	if offsets.DataType().ID() != arrow.INT64 {
		return nil, merr.WrapErrParameterInvalidMsg("offset column must be Int64, got %s", offsets.DataType())
	}

	numChunks := len(offsets.Chunks())
	scoreArrays := make([]arrow.Array, numChunks)
	if numChunks == 0 {
		return arrow.NewChunked(arrow.PrimitiveTypes.Float32, scoreArrays), nil
	}

	scorer, err := searchReq.scorers.get(searchReq.plan, scoreFunction)
	if err != nil {
		return nil, err
	}

	offsetArrays := make([]C.struct_ArrowArray, numChunks)
	offsetSchemas := make([]C.struct_ArrowSchema, numChunks)
	scoreChunks := make([][]float32, numChunks)
	hasScoreChunks := make([][]C.bool, numChunks)
	pins := make([]runtime.Pinner, 0, numChunks*2)
	defer func() {
		for i := range pins {
			pins[i].Unpin()
		}
	}()
	defer func() {
		for i := range offsetArrays {
			C.MilvusGoArrowArrayRelease(&offsetArrays[i])
			C.MilvusGoArrowSchemaRelease(&offsetSchemas[i])
		}
	}()

	scorePtrArray := C.MilvusGoBoostScoreAllocPointerArray(C.int64_t(numChunks))
	hasScorePtrArray := C.MilvusGoBoostScoreAllocPointerArray(C.int64_t(numChunks))
	if scorePtrArray == nil || hasScorePtrArray == nil {
		if scorePtrArray != nil {
			C.free(unsafe.Pointer(scorePtrArray))
		}
		if hasScorePtrArray != nil {
			C.free(unsafe.Pointer(hasScorePtrArray))
		}
		return nil, merr.WrapErrServiceInternalMsg("failed to allocate boost score pointer arrays")
	}
	defer C.free(unsafe.Pointer(scorePtrArray))
	defer C.free(unsafe.Pointer(hasScorePtrArray))

	for chunkIdx, chunk := range offsets.Chunks() {
		offsetChunk, ok := chunk.(*array.Int64)
		if !ok {
			return nil, merr.WrapErrParameterInvalidMsg("offset chunk %d must be Int64, got %T", chunkIdx, chunk)
		}
		if offsetChunk.NullN() > 0 {
			return nil, merr.WrapErrParameterInvalidMsg("offset chunk %d contains null", chunkIdx)
		}

		cdata.ExportArrowArray(
			offsetChunk,
			(*cdata.CArrowArray)(unsafe.Pointer(&offsetArrays[chunkIdx])),
			(*cdata.CArrowSchema)(unsafe.Pointer(&offsetSchemas[chunkIdx])),
		)

		length := offsetChunk.Len()
		if length == 0 {
			continue
		}

		scoreChunks[chunkIdx] = make([]float32, length)
		hasScoreChunks[chunkIdx] = make([]C.bool, length)
		var scorePin runtime.Pinner
		scorePin.Pin(&scoreChunks[chunkIdx][0])
		pins = append(pins, scorePin)
		var hasScorePin runtime.Pinner
		hasScorePin.Pin(&hasScoreChunks[chunkIdx][0])
		pins = append(pins, hasScorePin)
		C.MilvusGoBoostScoreSetPointerArray(scorePtrArray, C.int64_t(chunkIdx), unsafe.Pointer(&scoreChunks[chunkIdx][0]))
		C.MilvusGoBoostScoreSetPointerArray(hasScorePtrArray, C.int64_t(chunkIdx), unsafe.Pointer(&hasScoreChunks[chunkIdx][0]))
	}

	cSegment := C.CSegmentInterface(segment.RawPointer())
	cPlan := searchReq.plan.cSearchPlan
	offsetArrayPtr := &offsetArrays[0]
	offsetSchemaPtr := &offsetSchemas[0]
	numChunk := C.int64_t(numChunks)
	mvccTimestamp := C.uint64_t(searchReq.mvccTimestamp)
	collectionTTL := C.uint64_t(searchReq.collectionTTL)
	consistencyLevel := C.int32_t(searchReq.consistencyLevel)
	entityTTLPhysicalTime := C.uint64_t(searchReq.entityTTLPhysicalTime)
	scorePtr := (**C.float)(unsafe.Pointer(scorePtrArray))
	hasScorePtr := (**C.bool)(unsafe.Pointer(hasScorePtrArray))

	if async {
		future := cgo.Async(ctx,
			func() cgo.CFuturePtr {
				return (cgo.CFuturePtr)(C.AsyncComputeScorerScoresOnOffsetChunks(
					cSegment,
					cPlan,
					scorer,
					offsetArrayPtr,
					offsetSchemaPtr,
					numChunk,
					mvccTimestamp,
					collectionTTL,
					consistencyLevel,
					entityTTLPhysicalTime,
					scorePtr,
					hasScorePtr,
				))
			},
			cgo.WithName("boost_score"),
		)
		defer future.Release()
		if _, err := future.BlockAndLeakyGet(); err != nil {
			return nil, err
		}
	} else {
		status := C.ComputeScorerScoresOnOffsetChunks(
			cSegment,
			cPlan,
			scorer,
			offsetArrayPtr,
			offsetSchemaPtr,
			numChunk,
			mvccTimestamp,
			collectionTTL,
			consistencyLevel,
			entityTTLPhysicalTime,
			scorePtr,
			hasScorePtr,
		)
		if err := ConsumeCStatusIntoError(&status); err != nil {
			return nil, err
		}
	}

	for chunkIdx := range scoreChunks {
		builder := array.NewFloat32Builder(memory.DefaultAllocator)
		for rowIdx, score := range scoreChunks[chunkIdx] {
			if bool(hasScoreChunks[chunkIdx][rowIdx]) {
				builder.Append(score)
			} else {
				builder.AppendNull()
			}
		}
		scoreArrays[chunkIdx] = builder.NewArray()
		builder.Release()
	}
	result := arrow.NewChunked(arrow.PrimitiveTypes.Float32, scoreArrays)
	for _, scoreArray := range scoreArrays {
		if scoreArray != nil {
			scoreArray.Release()
		}
	}

	runtime.KeepAlive(segment)
	runtime.KeepAlive(searchReq)
	runtime.KeepAlive(scoreFunction)
	runtime.KeepAlive(offsets)
	runtime.KeepAlive(scoreChunks)
	runtime.KeepAlive(hasScoreChunks)

	return result, nil
}
