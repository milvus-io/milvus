// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package native defines the segment-native Grep execution contract without
// depending on chain or the Go segcore adapter.
package native

import (
	"context"

	"github.com/apache/arrow/go/v17/arrow"

	"github.com/milvus-io/milvus/internal/util/function/grep"
)

type CompileLimits struct {
	MaxRegexBytes, MaxDFACacheBytes uint64
}

type ExecutionLimits struct {
	BatchSize      int64 // Candidate rows per read batch; independent of the matching limit.
	MaxScanRows    int64 // Soft text-row threshold per segment, checked between batches; zero disables it.
	MaxResultBytes uint64
}

// ScanRequest is call-local data. The caller snapshots all service limits and
// shares an immutable parsed Spec; the operator retains no native handles.
type ScanRequest struct {
	UseInvertedIndex bool
	FieldID          int64
	JSONPointer      string // RFC 6901 pointer for JSON paths, empty for text or whole JSON documents.
	Spec             grep.Spec
	Limit            int64
	CompileLimits    CompileLimits
	ExecutionLimits  ExecutionLimits
}

// Segment is borrowed and kept pinned by the query task through ScanGrep.
// Input is a borrowed RecordBatch with one non-null $seg_offset:Int64 column.
// Columns are resolved by name; additional companion columns remain available
// for native consumers. No input buffers are retained after the call returns.
// The native adapter compiles one plan per call, creates a local session, reads
// bounded text batches and skips NULL. Limit counts matching documents, or
// selected elements when $query_element_indices is present; boundary documents
// remain complete. This is a segment-local cap, before cross-segment deduplication.
// Plan/session/cancel state and counters belong to that native call and are
// released on success, error or cancellation before it returns. They are never
// shared between segments or retained by the Go operator. Returned details own
// their buffers independently of native temporary results. Errors never return
// partial success; the soft scan threshold may stop before input exhaustion.
// Successful results are non-nil, contain at most Limit rows, and have strictly
// increasing in-range Positions aligned with non-null, non-empty Details rows
// of GrepDetailsType. The segcore adapter checks Arrow types, row alignment,
// nullability and selection positions. JSON contents, including non-empty
// payloads, are the producer's contract; the adapter retains them as opaque bytes.
// The segcore adapter delegates to the independent C++ Grep runner; Segment
// itself has no Grep-specific method.
type Segment interface {
	ScanGrep(context.Context, arrow.Record, ScanRequest) (*ScanResult, error)
}

// ScanResult owns Details even on failure. Positions are increasing immediate-
// input positions, not physical offsets. Existing Arrow ownership handles the
// exported buffers; there is no operator/chain Close interface.
type ScanResult struct {
	Positions []int // Go input-row indices; adapters range-check before conversion.
	Details   arrow.Array
}

func (r *ScanResult) Release() {
	if r != nil && r.Details != nil {
		r.Details.Release()
		r.Details = nil
	}
}

// GrepDetailsType stores one UTF-8 JSON result object per matching document
// (details, line or occurrence count, or an empty existence object). The operator declares its Milvus logical type separately as JSON.
func GrepDetailsType() arrow.DataType {
	return arrow.BinaryTypes.Binary
}
