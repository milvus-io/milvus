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

package delegator

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus/internal/util/explain"
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// executeFilterStage executes the filter-only stage of two-stage search.
// It sets FilterOnly=true on the request, executes search subtasks, and returns
// filter statistics, per-worker Stage 1 execution explains, and the execution
// feature bits the stage recorded (OR over the workers), which the caller
// carries into the final results.
func (sd *shardDelegator) executeFilterStage(
	ctx context.Context,
	req *querypb.SearchRequest,
	sealed []SnapshotItem,
	sealedRowCount map[int64]int64,
) ([]int64, map[int64]*explainpb.ExecutionExplain, uint64, error) {
	originalFilterOnly := req.FilterOnly
	originalEnableExprCache := req.EnableExprCache
	req.FilterOnly = true
	req.EnableExprCache = true
	defer func() {
		req.FilterOnly = originalFilterOnly
		req.EnableExprCache = originalEnableExprCache
	}()
	// filteronly stage only need to search sealed segments.
	// filterResults are proto messages whose slices (e.g. FilterValidCounts,
	// SegmentIDs) are owned by the proto and may share backing arrays across
	// merged worker responses. Treat all slices on these results as read-only;
	// copy before any mutation (append/sort/dedup).
	var stage1Mu sync.Mutex
	var stage1Explains map[int64]*explainpb.ExecutionExplain
	filterResults, err := sd.executeSearchSubTasks(ctx, req, sealed, []SegmentEntry{}, sealedRowCount,
		func(subReq *querypb.SearchRequest, resp *internalpb.SearchResults) {
			exp := resp.GetExplain()
			if exp == nil {
				return
			}
			targetID := subReq.GetReq().GetBase().GetTargetID()
			stage1Mu.Lock()
			if stage1Explains == nil {
				stage1Explains = make(map[int64]*explainpb.ExecutionExplain, len(sealed))
			}
			if prev := stage1Explains[targetID]; prev != nil {
				stage1Explains[targetID] = explain.Merge(prev, exp)
			} else {
				stage1Explains[targetID] = exp
			}
			stage1Mu.Unlock()
		})
	if err != nil {
		log := sd.getLogger(ctx)
		log.Warn(ctx, "Two-stage search: filter stage failed", mlog.Err(err))
		return nil, nil, 0, err
	}

	// NOTE: validCounts ordering is non-deterministic because filterResults
	// come from concurrent worker goroutines. This is safe for the current
	// consumer (CalculateEffectiveSegmentNum) which only cares about the
	// aggregate distribution, not per-segment identity.
	validCounts := make([]int64, 0, len(sealedRowCount))
	var featureBits uint64
	for _, result := range filterResults {
		featureBits |= result.GetFeatureBits()
		for _, vc := range result.GetFilterValidCounts() {
			if vc < 0 {
				return nil, nil, 0, merr.WrapErrServiceInternalMsg("filter stage returned negative valid_count %d, segment may not support filter-only search", vc)
			}
			validCounts = append(validCounts, vc)
		}
	}
	return validCounts, stage1Explains, featureBits, nil
}

// twoStageSearch implements the two-stage search flow:
// Stage 1: Execute filter-only on all segments to get actual filter statistics
// Stage 2: Optimize search params using actual filter stats, execute normal search (filter re-executed)
// Note: Filter bitsets are cached via the process-level ExprResCacheManager
// (Stage 1 writes, Stage 2 reads). Cross-query reuse comes for free when the
// same predicate runs on the same sealed segment.
// twoStageSearch returns (results, fallback, stage1Bits, error). When fallback
// is true, the caller should continue with the normal single-stage search
// path; results will be nil in that case. stage1Bits are the execution
// feature bits the filter stage recorded; they are already OR-ed into results,
// and on fallback the caller ORs them into the results it produces instead, so
// a feature used only by the filter stage still reaches the Proxy.
func (sd *shardDelegator) twoStageSearch(
	ctx context.Context,
	req *querypb.SearchRequest,
	sealed []SnapshotItem,
	growing []SegmentEntry,
	sealedRowCount map[int64]int64,
) ([]*internalpb.SearchResults, bool, uint64, error) {
	log := sd.getLogger(ctx)

	// ==================== STAGE 1: Filter Only (get statistics) ====================
	nodeID := paramtable.GetStringNodeID()
	collectionID := fmt.Sprint(sd.collectionID)

	stage1Start := time.Now()
	validCounts, stage1ByNode, stage1Bits, err := sd.executeFilterStage(ctx, req, sealed, sealedRowCount)
	stage1Dur := float64(time.Since(stage1Start).Milliseconds())
	metrics.QueryNodeTwoStageFilterLatency.WithLabelValues(nodeID, collectionID).Observe(stage1Dur)
	if err != nil {
		return nil, false, 0, err
	}

	// In a mixed-version cluster, old workers may not populate
	// FilterValidCounts for some or all segments. When the count is
	// incomplete, the optimizer would work with wrong data, so signal the
	// caller to fall back to normal single-stage search. executeFilterStage
	// restores request flags before returning so fallback sees the original mode.
	expectedSegments := lo.SumBy(sealed, func(item SnapshotItem) int { return len(item.Segments) })
	if len(validCounts) != expectedSegments {
		log.Debug(ctx, "Two-stage search: FilterValidCounts incomplete, falling back to normal search",
			mlog.Int("expected", expectedSegments),
			mlog.Int("got", len(validCounts)),
		)
		metrics.QueryNodeTwoStageSearchFallbackCount.WithLabelValues(nodeID, collectionID, "incomplete_filter_counts").Inc()
		return nil, true, stage1Bits, nil
	}

	effectiveSegmentNum := optimizers.CalculateEffectiveSegmentNum(sd.queryHook, validCounts, req.GetReq().GetTopk())

	log.Debug(ctx, "Two-stage search: filter stage completed",
		mlog.Int64s("validCounts", validCounts),
		mlog.Int("effectiveSegmentNum", effectiveSegmentNum),
	)

	// ==================== Optimize with actual stats ====================
	log.Debug(ctx, "Optimizing search params with actual stats")
	const isSecondStageSearch = true
	indexType := sd.collection.GetIndexType(req.GetReq().GetFieldId())
	optimizedReq, err := optimizers.OptimizeSearchParams(ctx, req, sd.queryHook, effectiveSegmentNum, isSecondStageSearch, sd.getVectorFieldDim, indexType)
	if err != nil {
		log.Warn(ctx, "Two-stage search: failed to optimize search params", mlog.Err(err))
		return nil, false, 0, err
	}

	// ==================== STAGE 2: Normal Search with optimized params ====================
	// Filter bitset is read from ExprResCacheManager (cached in Stage 1), skipping re-execution
	log.Debug(ctx, "Starting vector search stage with optimized params")
	optimizedReq.EnableExprCache = true
	// vector search stage need to search both sealed and growing segments.
	// Pair each worker's Stage 1 explain only onto its surviving Historical
	// subtask so partial search never attaches failed sealed Stage 1 ops onto
	// a co-located Streaming result with the same node ID.
	var stage1Mu sync.Mutex
	var onStage2Result func(*querypb.SearchRequest, *internalpb.SearchResults)
	if len(stage1ByNode) > 0 {
		onStage2Result = func(subReq *querypb.SearchRequest, resp *internalpb.SearchResults) {
			if subReq.GetScope() != querypb.DataScope_Historical {
				return
			}
			targetID := subReq.GetReq().GetBase().GetTargetID()
			stage1Mu.Lock()
			s1 := stage1ByNode[targetID]
			delete(stage1ByNode, targetID)
			stage1Mu.Unlock()
			if s1 != nil {
				resp.Explain = explain.MergeTwoStage(s1, resp.GetExplain())
			}
		}
	}
	stage2Start := time.Now()
	results, err := sd.executeSearchSubTasks(ctx, optimizedReq, sealed, growing, sealedRowCount, onStage2Result)
	stage2Dur := float64(time.Since(stage2Start).Milliseconds())
	metrics.QueryNodeTwoStageSearchLatency.WithLabelValues(nodeID, collectionID).Observe(stage2Dur)
	if err != nil {
		log.Warn(ctx, "Two-stage search: vector search stage failed", mlog.Err(err))
		return nil, false, 0, err
	}
	orFeatureBits(results, stage1Bits)

	log.Debug(ctx, "Two-stage search completed", mlog.Int("results", len(results)))
	return results, false, stage1Bits, nil
}

// orFeatureBits adds bits to the execution feature bits of every result.
func orFeatureBits[T *internalpb.SearchResults | *internalpb.RetrieveResults](results []T, bits uint64) {
	if bits == 0 {
		return
	}
	for _, r := range results {
		switch r := any(r).(type) {
		case *internalpb.SearchResults:
			if r != nil {
				r.FeatureBits |= bits
			}
		case *internalpb.RetrieveResults:
			if r != nil {
				r.FeatureBits |= bits
			}
		}
	}
}
