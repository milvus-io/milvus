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

#include "common/type_c.h"
#include "futures/future_c.h"
#include "segcore/plan_c.h"
#include "segcore/search_segment_iterator_c.h"
#include "segcore/segment_c.h"
*/
import "C"

import (
	"context"
	"io"
	"math"
	"runtime"
	"sync"
	"unsafe"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/cgo"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// SearchSegmentIterator owns an opaque C++ SearchSegmentIterator handle.
// Callers must retain the underlying CSegment handle until Close returns, and
// must serialize Next calls and join any in-flight Next before calling Close.
type SearchSegmentIterator struct {
	ptr       C.CSearchSegmentIterator
	closeOnce sync.Once
}

// SearchSegmentIteratorChunk is one decoded pull from a SearchSegmentIterator.
type SearchSegmentIteratorChunk struct {
	ResultData         *schemapb.SearchResultData
	ScannedRemoteBytes int64
	ScannedTotalBytes  int64
	PulledCount        int64
	TotalDataCnt       int64
	UsedInterimIndex   bool
	IsFirstChunk       bool
}

// OpenSearchSegmentIterator opens a sealed plain ANN search iterator backed by
// progressive vector_search pulls starting at batchSize and scaling by
// scaleFactor up to fullTopK. searchReq may be deleted once this call returns.
// Returns an error matching merr.ErrSegcoreUnsupported when the segment or plan
// is ineligible.
func OpenSearchSegmentIterator(
	ctx context.Context,
	segment CSegment,
	searchReq *SearchRequest,
	fullTopK int64,
	batchSize int64,
	scaleFactor float64,
) (*SearchSegmentIterator, error) {
	if segment == nil || segment.RawPointer() == nil {
		return nil, merr.WrapErrParameterInvalidMsg("nil segment")
	}
	if searchReq == nil || searchReq.plan == nil || searchReq.plan.cSearchPlan == nil || searchReq.cPlaceholderGroup == nil {
		return nil, merr.WrapErrParameterInvalidMsg("nil search request")
	}
	if fullTopK <= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("segment iterator full topK must be positive, got %d", fullTopK)
	}
	if batchSize <= 0 {
		return nil, merr.WrapErrParameterInvalidMsg("segment iterator batch size must be positive, got %d", batchSize)
	}
	if math.IsNaN(scaleFactor) {
		return nil, merr.WrapErrParameterInvalidMsg("segment iterator scale factor must not be NaN")
	}

	traceCtx := ParseCTraceContext(ctx)
	defer runtime.KeepAlive(traceCtx)
	defer runtime.KeepAlive(searchReq)

	physicalTimeUs := int64(searchReq.entityTTLPhysicalTime)
	if physicalTimeUs == 0 {
		physicalTimeMs, _ := tsoutil.ParseHybridTs(searchReq.mvccTimestamp)
		physicalTimeUs = physicalTimeMs * 1000
	}

	future := cgo.Async(ctx,
		func() cgo.CFuturePtr {
			return (cgo.CFuturePtr)(C.AsyncOpenSearchSegmentIterator(
				traceCtx.ctx,
				(C.CSegmentInterface)(segment.RawPointer()),
				searchReq.plan.cSearchPlan,
				searchReq.cPlaceholderGroup,
				C.uint64_t(searchReq.mvccTimestamp),
				C.int32_t(searchReq.consistencyLevel),
				C.uint64_t(searchReq.collectionTTL),
				C.uint64_t(physicalTimeUs),
				C.bool(searchReq.enableExprCache),
				C.int64_t(fullTopK),
				C.int64_t(batchSize),
				C.double(scaleFactor),
			))
		},
		cgo.WithName("open_search_segment_iterator"),
	)
	defer future.Release()

	ptr, err := future.BlockAndLeakyGet()
	if err != nil {
		return nil, err
	}
	return &SearchSegmentIterator{ptr: (C.CSearchSegmentIterator)(ptr)}, nil
}

// Next pulls the next ordered batch of hits for the current query from the
// native iterator, returning io.EOF once all queries are drained. Queries with
// index < minQueryIndex are skipped without triggering follow-up vector_search
// pulls. future.Release waits for the C++ worker even when ctx is canceled, so
// no native code accesses ptr after Next returns.
func (it *SearchSegmentIterator) Next(ctx context.Context, minQueryIndex int64) (*SearchSegmentIteratorChunk, error) {
	if it == nil || it.ptr == nil {
		return nil, context.Canceled
	}
	traceCtx := ParseCTraceContext(ctx)
	defer runtime.KeepAlive(traceCtx)

	future := cgo.Async(ctx,
		func() cgo.CFuturePtr {
			return (cgo.CFuturePtr)(C.AsyncNextSearchSegmentIterator(
				traceCtx.ctx,
				it.ptr,
				C.int64_t(minQueryIndex),
			))
		},
		cgo.WithName("next_search_segment_iterator"),
	)
	defer future.Release()

	ptr, err := future.BlockAndLeakyGet()
	if err != nil {
		return nil, err
	}
	cChunk := (*C.CSearchSegmentIteratorChunk)(ptr)
	if cChunk == nil {
		return nil, io.EOF
	}
	defer C.DeleteSearchSegmentIteratorChunk(cChunk)

	if bool(cChunk.eof) {
		return nil, io.EOF
	}

	data := &schemapb.SearchResultData{}
	if cChunk.proto.proto_size > 0 && cChunk.proto.proto_blob != nil {
		blob := unsafe.Slice((*byte)(cChunk.proto.proto_blob), int(cChunk.proto.proto_size))
		if err := proto.Unmarshal(blob, data); err != nil {
			return nil, merr.WrapErrServiceInternalMsg("unmarshal segment iterator chunk: %v", err)
		}
	}
	return &SearchSegmentIteratorChunk{
		ResultData:         data,
		ScannedRemoteBytes: int64(cChunk.scanned_remote_bytes),
		ScannedTotalBytes:  int64(cChunk.scanned_total_bytes),
		PulledCount:        int64(cChunk.pulled_count),
		TotalDataCnt:       int64(cChunk.total_data_cnt),
		UsedInterimIndex:   bool(cChunk.used_interim_index),
		IsFirstChunk:       bool(cChunk.is_first_chunk),
	}, nil
}

// Close releases the native C++ SearchSegmentIterator. Caller must ensure no
// Next call is still running before invoking Close.
func (it *SearchSegmentIterator) Close() error {
	if it == nil {
		return nil
	}
	it.closeOnce.Do(func() {
		if it.ptr != nil {
			C.DeleteSearchSegmentIterator(it.ptr)
			it.ptr = nil
		}
	})
	return nil
}
