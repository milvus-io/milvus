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

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type RetrieveSegmentResult struct {
	Result  *segcorepb.RetrieveResults
	Segment Segment

	// Record carries candidate offsets in QueryScan mode, or user output
	// columns when the ordinary Arrow transport was used;
	// nil otherwise. Result holds scalar statistics in candidate mode, or
	// system columns and metadata in ordinary mode. The RECEIVER owns it: whoever consumes a
	// []RetrieveSegmentResult must Release every non-nil Record once it has
	// materialized the selection, including on error paths.
	Record arrow.Record
}

// ReleaseRecords releases every Arrow record held by results. Safe to call
// more than once and on results that carry none, so callers can defer it
// immediately after the retrieve without tracking which path ran.
func ReleaseRecords(results []RetrieveSegmentResult) {
	for i := range results {
		if results[i].Record != nil {
			results[i].Record.Release()
			results[i].Record = nil
		}
	}
}

// RetrieveOption adjusts one Retrieve.
type RetrieveOption func(*retrieveOptions)

type retrieveOptions struct {
	forceArrow bool
}

// WithArrowTransport makes the retrieve take the Arrow path whatever
// common.interface.zeroCopy says: a Materialize retrieve, whose reply is
// Arrow (shouldUseArrowTransport).
func WithArrowTransport() RetrieveOption {
	return func(o *retrieveOptions) { o.forceArrow = true }
}

// retrieveOnSegments performs retrieve on listed segments
// all segment ids are validated before calling this function
func retrieveOnSegments(ctx context.Context, mgr *Manager, segments []Segment, segType SegmentType, plan *RetrievePlan, req *querypb.QueryRequest, opts ...RetrieveOption) ([]RetrieveSegmentResult, error) {
	resultCh := make(chan RetrieveSegmentResult, len(segments))
	var o retrieveOptions
	for _, opt := range opts {
		opt(&o)
	}

	read := NewSegmentRetriever(req, plan, len(segments), segType, o.forceArrow)
	retriever := func(ctx context.Context, seg Segment) error {
		result, err := read(ctx, seg)
		if err == nil {
			resultCh <- result
		}
		return err
	}

	err := doOnSegments(ctx, mgr, segments, retriever)
	close(resultCh)

	results := make([]RetrieveSegmentResult, 0, len(segments))
	for r := range resultCh {
		results = append(results, r)
	}
	if err != nil {
		// Drain first, then release. The segments that DID succeed have
		// already pushed their results, and on the Arrow path each one holds a
		// cdata-imported record whose C memory is freed by a release callback,
		// not by the GC -- so returning without draining leaks the entire
		// payload of every surviving segment. A canceled context or a segment
		// released mid-query is routine, so this accumulates.
		ReleaseRecords(results)
		return nil, err
	}
	return results, nil
}

// NewSegmentRetriever prepares the shared plan against the entire selection.
func NewSegmentRetriever(req *querypb.QueryRequest, plan *RetrievePlan, count int, segType SegmentType, forceArrow bool) func(context.Context, Segment) (RetrieveSegmentResult, error) {
	plan.SetIgnoreNonPk(shouldEnableIgnoreNonPk(req, count, plan.ShouldIgnoreNonPk()))
	// A local, not a field on the shared plan type: nothing outside this
	// function reads it, and it is never passed to C.
	useArrow := shouldUseArrowTransport(req, plan, forceArrow)

	label := metrics.SealedSegmentLabel
	if segType == commonpb.SegmentState_Growing {
		label = metrics.GrowingSegmentLabel
	}

	return func(ctx context.Context, s Segment) (RetrieveSegmentResult, error) {
		tr := timerecord.NewTimeRecorder("retrieveOnSegments")
		var (
			result *segcorepb.RetrieveResults
			record arrow.Record
			err    error
		)
		if useArrow {
			result, record, err = s.RetrieveArrow(ctx, plan)
		} else {
			result, err = s.Retrieve(ctx, plan)
		}
		if err != nil {
			return RetrieveSegmentResult{}, err
		}

		if mlog.LevelEnabled(mlog.DebugLevel) && req.GetReq().GetIsCount() {
			// A segment may legitimately return an empty count result (no
			// field data or a 0-row scalar array), e.g. a segment with no
			// rows matching the filter during rollout. Skip the comparison
			// log in that case.
			if countRet, ok := getCountRet(result); ok {
				allRetrieveCount := result.AllRetrieveCount
				if allRetrieveCount != countRet {
					mlog.Debug(ctx, "count segment done with delete",
						mlog.Uint64("mvcc", req.GetReq().GetMvccTimestamp()),
						mlog.String("channel", s.LoadInfo().GetInsertChannel()),
						mlog.FieldSegmentID(s.ID()),
						mlog.Int64("allRetrieveCount", allRetrieveCount),
						mlog.Int64("countRet", countRet))
				} else {
					mlog.Debug(ctx, "count segment done",
						mlog.Uint64("mvcc", req.GetReq().GetMvccTimestamp()),
						mlog.String("channel", s.LoadInfo().GetInsertChannel()),
						mlog.FieldSegmentID(s.ID()),
						mlog.Int64("allRetrieveCount", allRetrieveCount),
						mlog.Int64("countRet", countRet))
				}
			}
		}
		res := RetrieveSegmentResult{
			Result:  result,
			Segment: s,
			Record:  record,
		}
		metrics.QueryNodeSQSegmentLatency.WithLabelValues(paramtable.GetStringNodeID(),
			contextutil.GetQueryLabel(ctx), label).Observe(float64(tr.ElapseSpan().Microseconds()) / 1000.0)
		return res, nil
	}
}

// RetrievePinned visits one exact read, preserving lazy load and retry semantics.
func RetrievePinned(ctx context.Context, seg Segment, read func(context.Context, Segment) (RetrieveSegmentResult, error)) (res RetrieveSegmentResult, err error) {
	err = doOnSegment(ctx, nil, seg, func(ctx context.Context, s Segment) error {
		var readErr error
		res, readErr = read(ctx, s)
		return readErr
	})
	return
}

// getCountRet extracts the count(*) value from a per-segment retrieve result.
// A segment may return an empty result (no field data, or a 0-row scalar
// array) for a count(*) request, in which case ok is false and the caller must
// not index into the raw data slices.
func getCountRet(result *segcorepb.RetrieveResults) (int64, bool) {
	if len(result.GetFieldsData()) == 0 {
		return 0, false
	}
	longData := result.GetFieldsData()[0].GetScalars().GetLongData()
	if longData == nil || len(longData.GetData()) == 0 {
		return 0, false
	}
	return longData.GetData()[0], true
}

// shouldEnableIgnoreNonPk determines whether to use two-phase retrieval
// (first fetch PKs only, then fetch full field data for selected rows).
//
// Note: ORDER BY queries are excluded at the C++ layer — ShouldIgnoreNonPk()
// in plan_c.cpp returns false when has_order_by_=true, so planShouldIgnoreNonPk
// is already false for ORDER BY. No explicit !hasOrderBy check is needed here.
func shouldEnableIgnoreNonPk(req *querypb.QueryRequest, segmentNum int, planShouldIgnoreNonPk bool) bool {
	hasGroupBy := len(req.GetReq().GetGroupByFieldIds()) > 0 || len(req.GetReq().GetAggregates()) > 0
	return !hasGroupBy && segmentNum > 1 && req.GetReq().GetLimit() != typeutil.Unlimited && planShouldIgnoreNonPk
}

// shouldUseArrowTransport decides, per request, whether the retrieve CGO
// boundary returns user output columns as Arrow instead of a protobuf blob.
//
// Two shapes are excluded:
//
//   - aggregation: its columns all carry field_id 0 and are identified by
//     position, so the Go side cannot match them by id. THIS is the guard;
//     MaterializeArrowSelection's duplicate-id check is only a backstop, and a
//     late one -- it fires after the retrieve and the reduce, and its only
//     outcome is failing the user's query, since there is no fallback by then.
//   - ignore_non_pk: every user column is withheld, so there is nothing to
//     carry and the Arrow batch would be pure overhead.
//
// count(*) needs no exclusion of its own: the proxy compiles it to an
// aggregate (dql/task_query.go:658 sets Query.Aggregates from
// translateOutputFields), so hasAggregation below already excludes it. An
// earlier explicit exclusion keyed off internalpb.RetrieveRequest.IsCount,
// which no writer ever sets -- createCntPlan sets planpb.QueryPlanNode.IsCount
// instead, and is itself referenced only by its own unit test -- so it was dead
// code twice over.
func shouldUseArrowTransport(req *querypb.QueryRequest, plan *RetrievePlan, forceArrow bool) bool {
	// QueryScan's internal row state is always Arrow; the ordinary output
	// transport switch does not govern candidate offsets.
	if plan.IsCandidateMode() {
		return true
	}
	// Same switch as the IgnoreNonPk Arrow path (ignore_non_pk_ops.go): both are
	// the "hand Arrow across the CGO boundary instead of protobuf" interface, so
	// they share one operator-facing knob rather than accumulating one per call
	// site.
	//
	// forceArrow (Materialize) always takes the Arrow path: its reply is
	// Arrow, and the proxy only sends it requests the Arrow export carries
	// (design doc 20261019 section 4). zeroCopy keeps gating only the Query
	// path.
	if !forceArrow && !paramtable.Get().CommonCfg.InterfaceZeroCopyEnabled.GetAsBool() {
		return false
	}
	hasAggregation := len(req.GetReq().GetGroupByFieldIds()) > 0 ||
		len(req.GetReq().GetAggregates()) > 0
	// ORDER BY is excluded because OrderByLimitOperator sorts by field VALUES
	// (compareFieldValuesAt reads them out of FieldsData) and reorderResult
	// re-slices every column, so unlike the plain reduce it genuinely needs the
	// payload materialized. Carrying a selection there needs an Arrow-valued
	// comparator, which is real work rather than plumbing.
	//
	// Structurally it has MORE to gain than the plain reduce, not less: that
	// pipeline copies the payload twice today (buildMergedRetrieveResults then
	// sliceFieldData), where reorderResult under a selection would permute the
	// selection's row refs and copy nothing. Unmeasured -- the claim is from
	// reading the two pipelines, not from a benchmark.
	hasOrderBy := len(req.GetReq().GetOrderByFields()) > 0
	// calc_distance is excluded because the internally-injected target vector
	// field is not a user output column, so it is not present in the Arrow
	// record and cannot be materialized for the distance computation. The
	// protobuf path carries it in segcorepb.RetrieveResults.FieldsData. The
	// flag is recorded on the RetrievePlan by the QueryNode (from its already
	// parsed plan), so this stays a field read rather than a re-unmarshal of
	// the serialized expr plan.
	hasCalcDistance := plan.GetReturnDistance()
	return !hasAggregation && !hasOrderBy && !hasCalcDistance && !plan.IsIgnoreNonPk()
}
