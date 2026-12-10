// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package explain

import (
	"encoding/json"
	"sort"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	LevelSummary = "summary"
	LevelDetail  = "detail"

	FormatText = "text"
	FormatJSON = "json"

	SegmentStateSealed  = "sealed"
	SegmentStateGrowing = "growing"

	kindQuery            = "query"
	kindSubSearch        = "sub_search"
	scalarIndexKind      = "scalar_index"
	primaryKeyName       = "primary_key"
	unknownReason        = "unknown"
	cachedReason         = "cached"
	notNullableReason    = "not_nullable"
	constantFoldedReason = "constant_folded"
	unknownType          = "unknown"
	indentSpaces         = "                                "
)

// LeafInfo is the plan side of one user predicate leaf tagged with expr_id.
type LeafInfo struct {
	Condition     string
	Type          string
	FieldID       int64
	Field         string
	ElementFilter bool
	HasSubReq     bool
	SubReqIndex   int
}

// ExprAST mirrors the Proxy-side planpb.Expr logical structure so rendering
// preserves AND/OR/NOT/MATCH nesting while ordering commutative AND/OR children
// by rows_in descending.
type ExprAST struct {
	// Logic is "" for a leaf (identified by ExprID), or "and" | "or" | "not" |
	// "match_any" | "match_all" | "match_least" | "match_most" | "match_exact".
	Logic    string
	Field    string
	Count    int64
	HasCount bool
	ExprID   int64
	Children []*ExprAST
}

// PlanAST holds the document-domain and element-domain predicate ASTs of one
// plan or hybrid sub-plan.
type PlanAST struct {
	DocAST     *ExprAST
	ElementAST *ExprAST
}

// HintSpec is the Proxy-side specification of one caller-supplied index_hints
// entry in caller priority order. When IgnoredReason is non-empty, Proxy
// statically ignored the hint before sending the plan to Segcore.
type HintSpec struct {
	IndexName     string
	IndexID       int64
	IgnoredReason string
}

// HintReasonCount counts how many segments left a dispatched hint unused for
// a given reason.
type HintReasonCount struct {
	Reason   string `json:"reason"`
	Segments int    `json:"segments"`
}

// HintSummary reports the outcome of one caller-supplied index_hints entry.
type HintSummary struct {
	IndexName     string            `json:"index_name"`
	IgnoredReason string            `json:"ignored_reason,omitempty"`
	UsedSegments  *int              `json:"used_segments,omitempty"`
	Unused        []HintReasonCount `json:"unused,omitempty"`
}

// SubSearchMeta describes one sub-request of a hybrid search on the Proxy side.
type SubSearchMeta struct {
	SubReqIndex int
	AnnsField   string
	Hints       []HintSpec
}

// TimeStats is the per-segment latency distribution in nanoseconds across
// participating segments.
type TimeStats struct {
	SumNs int64 `json:"sum_ns"`
	MinNs int64 `json:"min_ns"`
	AvgNs int64 `json:"avg_ns"`
	MaxNs int64 `json:"max_ns"`
}

// ConditionNode is implemented by *LogicCondition and *LeafCondition.
type ConditionNode interface {
	isConditionNode()
}

// LogicCondition represents a logical combinator (and, or, not, match_*) in an
// operator's condition tree.
type LogicCondition struct {
	Logic    string          `json:"logic"`
	Field    string          `json:"field,omitempty"`
	Count    *int64          `json:"count,omitempty"`
	Children []ConditionNode `json:"children"`
}

func (*LogicCondition) isConditionNode() {}

// LeafCondition represents an evaluated or short-circuited predicate leaf in
// an operator's condition tree.
type LeafCondition struct {
	ExprID          int64         `json:"-"`
	FieldID         int64         `json:"-"`
	Condition       string        `json:"condition"`
	Type            string        `json:"type"`
	Field           string        `json:"field,omitempty"`
	Segments        int           `json:"segments"`
	SkippedSegments int           `json:"skipped_segments,omitempty"`
	Skipped         bool          `json:"skipped,omitempty"`
	IdxScan         int64         `json:"idx_scan"`
	RawScan         int64         `json:"raw_scan"`
	RowsIn          int64         `json:"rows_in"`
	RowsOut         int64         `json:"rows_out"`
	ElementHits     int64         `json:"element_hits,omitempty"`
	EvalTimeNs      *TimeStats    `json:"eval_time_ns,omitempty"`
	PrefetchTimeNs  *TimeStats    `json:"prefetch_time_ns,omitempty"`
	Used            []IndexUse    `json:"used"`
	RawScanSegments int           `json:"raw_scan_segments"`
	Reasons         []ReasonCount `json:"reasons"`
}

func (*LeafCondition) isConditionNode() {}

// OpSummary is the cross-segment summary of one physical pipeline operator.
type OpSummary struct {
	Operator           string          `json:"operator"`
	Step               int             `json:"step"`
	Domain             string          `json:"domain,omitempty"`
	Segments           int             `json:"segments"`
	RowsIn             int64           `json:"rows_in"`
	RowsOut            int64           `json:"rows_out"`
	TimeNs             *TimeStats      `json:"time_ns,omitempty"`
	PrefetchWaitTimeNs *TimeStats      `json:"prefetch_wait_time_ns,omitempty"`
	CachedSegments     int             `json:"cached_segments,omitempty"`
	Conditions         []ConditionNode `json:"conditions,omitempty"`

	kind    explainpb.ExplainOp
	ordinal int32
}

// SegmentDetail is the per-segment operator pipeline breakdown emitted when
// explain level is "detail".
type SegmentDetail struct {
	SegmentID int64         `json:"segment_id"`
	State     string        `json:"state"`
	RowsTotal int64         `json:"rows_total"`
	Hints     []HintSummary `json:"hints,omitempty"`
	Operators []OpSummary   `json:"operators,omitempty"`
}

// SubSearchSummary is the per-sub-request operator pipeline summary for HybridSearch.
type SubSearchSummary struct {
	SubReqIndex     int             `json:"sub_req_index"`
	AnnsField       string          `json:"anns_field"`
	Segments        int             `json:"segments"`
	SealedSegments  int             `json:"sealed_segments"`
	GrowingSegments int             `json:"growing_segments"`
	RowsTotal       int64           `json:"rows_total"`
	Hints           []HintSummary   `json:"hints,omitempty"`
	Operators       []OpSummary     `json:"operators"`
	SegmentDetails  []SegmentDetail `json:"segments_detail,omitempty"`
}

// Summary is the client-visible execution summary of one Search, HybridSearch,
// or Query request.
type Summary struct {
	Level           string             `json:"level"`
	Segments        int                `json:"segments"`
	SealedSegments  int                `json:"sealed_segments"`
	GrowingSegments int                `json:"growing_segments"`
	RowsTotal       int64              `json:"rows_total"`
	Hints           []HintSummary      `json:"hints,omitempty"`
	Operators       []OpSummary        `json:"operators,omitempty"`
	SegmentDetails  []SegmentDetail    `json:"segments_detail,omitempty"`
	SubSearches     []SubSearchSummary `json:"sub_searches,omitempty"`
}

// IndexUse is how many segments answered one condition with one index family.
type IndexUse struct {
	Kind           string     `json:"kind"`
	IndexID        int64      `json:"-"`
	IndexName      string     `json:"index_name"`
	Family         string     `json:"family"`
	Path           string     `json:"path,omitempty"`
	Segments       int        `json:"segments"`
	RowsIn         *int64     `json:"rows_in,omitempty"`
	RowsOut        *int64     `json:"rows_out,omitempty"`
	IdxScan        int64      `json:"idx_scan"`
	RawScan        int64      `json:"raw_scan"`
	ElementHits    int64      `json:"element_hits,omitempty"`
	EvalTimeNs     *TimeStats `json:"eval_time_ns,omitempty"`
	PrefetchTimeNs *TimeStats `json:"prefetch_time_ns,omitempty"`
}

// ReasonCount is what the non-index segments of a condition did for one
// fallback or short-circuit reason.
type ReasonCount struct {
	Reason         string     `json:"reason"`
	Segments       int        `json:"segments"`
	RowsIn         *int64     `json:"rows_in,omitempty"`
	RowsOut        *int64     `json:"rows_out,omitempty"`
	IdxScan        int64      `json:"idx_scan"`
	RawScan        int64      `json:"raw_scan"`
	EvalTimeNs     *TimeStats `json:"eval_time_ns,omitempty"`
	PrefetchTimeNs *TimeStats `json:"prefetch_time_ns,omitempty"`
}

func resolveIndexName(indexID int64, family string, indexNames map[int64]string) string {
	if indexID != 0 && len(indexNames) > 0 {
		if name := indexNames[indexID]; name != "" {
			return name
		}
	}
	if indexID == 0 && family == "pk" {
		return primaryKeyName
	}
	if family != "" {
		return family
	}
	return scalarIndexKind
}

func leavesForSubReq(leaves map[int64]LeafInfo, subReqIndex int) map[int64]LeafInfo {
	if len(leaves) == 0 {
		return nil
	}
	out := make(map[int64]LeafInfo, len(leaves))
	for exprID, info := range leaves {
		if !info.HasSubReq || info.SubReqIndex == subReqIndex {
			out[exprID] = info
		}
	}
	return out
}

func resolveHintIndexName(indexID int64, indexNames map[int64]string) string {
	if indexID != 0 && len(indexNames) > 0 {
		if name := indexNames[indexID]; name != "" {
			return name
		}
	}
	if indexID != 0 {
		return "index_" + strconv.FormatInt(indexID, 10)
	}
	return scalarIndexKind
}

func buildHintUnused(raw []*explainpb.ExplainHintReasonStats) []HintReasonCount {
	if len(raw) == 0 {
		return nil
	}
	out := make([]HintReasonCount, 0, len(raw))
	for _, r := range raw {
		if r == nil || r.GetSegments() <= 0 {
			continue
		}
		out = append(out, HintReasonCount{
			Reason:   r.GetReason(),
			Segments: int(r.GetSegments()),
		})
	}
	if len(out) == 0 {
		return nil
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Segments != out[j].Segments {
			return out[i].Segments > out[j].Segments
		}
		return out[i].Reason < out[j].Reason
	})
	return out
}

func runtimeHintSpecs(specs []HintSpec) []HintSpec {
	if len(specs) == 0 {
		return nil
	}
	out := make([]HintSpec, 0, len(specs))
	for _, spec := range specs {
		if spec.IgnoredReason == "" {
			out = append(out, spec)
		}
	}
	return out
}

func buildHints(
	protoHints []*explainpb.ExplainHintStats,
	specs []HintSpec,
	indexNames map[int64]string,
) []HintSummary {
	if len(specs) > 0 {
		var byID map[int64]*explainpb.ExplainHintStats
		if len(protoHints) > 0 {
			byID = make(map[int64]*explainpb.ExplainHintStats, len(protoHints))
			for _, h := range protoHints {
				if h != nil && h.GetIndexId() != 0 {
					byID[h.GetIndexId()] = h
				}
			}
		}
		out := make([]HintSummary, 0, len(specs))
		for _, spec := range specs {
			if spec.IgnoredReason != "" {
				out = append(out, HintSummary{
					IndexName:     spec.IndexName,
					IgnoredReason: spec.IgnoredReason,
				})
				continue
			}
			var h *explainpb.ExplainHintStats
			if byID != nil {
				h = byID[spec.IndexID]
			}
			name := spec.IndexName
			if name == "" {
				name = resolveHintIndexName(spec.IndexID, indexNames)
			}
			used := int(h.GetUsedSegments())
			out = append(out, HintSummary{
				IndexName:    name,
				UsedSegments: &used,
				Unused:       buildHintUnused(h.GetUnused()),
			})
		}
		return out
	}

	if len(protoHints) == 0 {
		return nil
	}
	out := make([]HintSummary, 0, len(protoHints))
	for _, h := range protoHints {
		if h == nil || h.GetIndexId() == 0 {
			continue
		}
		used := int(h.GetUsedSegments())
		out = append(out, HintSummary{
			IndexName:    resolveHintIndexName(h.GetIndexId(), indexNames),
			UsedSegments: &used,
			Unused:       buildHintUnused(h.GetUnused()),
		})
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func segmentTotalTimeNs(seg SegmentDetail) int64 {
	var total int64
	for _, op := range seg.Operators {
		if op.TimeNs != nil && op.TimeNs.SumNs > 0 {
			total += op.TimeNs.SumNs
		}
	}
	return total
}

// SummarizeOptions configures how Proxy builds a client-facing Summary.
type SummarizeOptions struct {
	Detail      bool
	Leaves      map[int64]LeafInfo
	SubSearches []SubSearchMeta
	ASTs        map[int]PlanAST
	Hints       []HintSpec
	IndexNames  map[int64]string
	FieldNames  map[int64]string
}

func buildSegmentDetails(
	g *explainpb.ExplainSegmentGroup,
	scopedLeaves map[int64]LeafInfo,
	planAST PlanAST,
	specs []HintSpec,
	indexNames map[int64]string,
	fieldNames map[int64]string,
) []SegmentDetail {
	raw := g.GetSegmentStats()
	if len(raw) == 0 {
		return nil
	}
	runtimeSpecs := runtimeHintSpecs(specs)
	type timedDetail struct {
		detail  SegmentDetail
		totalNs int64
	}
	timed := make([]timedDetail, 0, len(raw))
	for _, d := range raw {
		if d == nil {
			continue
		}
		state := SegmentStateSealed
		if d.GetIsGrowing() {
			state = SegmentStateGrowing
		}
		var segHints []HintSummary
		if len(d.GetHints()) > 0 {
			segHints = buildHints(d.GetHints(), runtimeSpecs, indexNames)
		}
		seg := SegmentDetail{
			SegmentID: d.GetSegmentId(),
			State:     state,
			RowsTotal: d.GetRowsTotal(),
			Hints:     segHints,
			Operators: buildOps(d.GetOperators(), scopedLeaves, planAST, indexNames, fieldNames),
		}
		timed = append(timed, timedDetail{
			detail:  seg,
			totalNs: segmentTotalTimeNs(seg),
		})
	}
	sort.Slice(timed, func(i, j int) bool {
		if timed[i].totalNs != timed[j].totalNs {
			return timed[i].totalNs > timed[j].totalNs
		}
		if timed[i].detail.RowsTotal != timed[j].detail.RowsTotal {
			return timed[i].detail.RowsTotal > timed[j].detail.RowsTotal
		}
		return timed[i].detail.SegmentID < timed[j].detail.SegmentID
	})
	if len(timed) == 0 {
		return nil
	}
	details := make([]SegmentDetail, len(timed))
	for i := range timed {
		details[i] = timed[i].detail
	}
	return details
}

// SummarizeWithOptions is an alias for Summarize retained for caller convenience.
func SummarizeWithOptions(explains []*explainpb.ExecutionExplain, opts SummarizeOptions) *Summary {
	return Summarize(explains, opts)
}

// Summarize builds the final Summary for Search, Query, or HybridSearch in a
// single pass with resolved index and field names.
func Summarize(explains []*explainpb.ExecutionExplain, opts SummarizeOptions) *Summary {
	level := LevelSummary
	if opts.Detail {
		level = LevelDetail
	}
	summary := &Summary{
		Level: level,
	}

	merged := Merge(explains...)
	if len(opts.SubSearches) > 0 || (merged != nil && len(merged.GetSubSearches()) > 0) {
		if merged != nil && merged.Group == nil && len(merged.GetSubSearches()) > 0 {
			merged.Group = unionSubSearchGroups(merged.GetSubSearches())
		}
		if merged != nil && merged.GetGroup() != nil {
			g := merged.GetGroup()
			summary.Segments = int(g.GetSegments())
			summary.SealedSegments = int(g.GetSealedSegments())
			summary.GrowingSegments = int(g.GetGrowingSegments())
			summary.RowsTotal = g.GetRowsTotal()
		}

		byIdx := make(map[int]*explainpb.ExplainSegmentGroup)
		var orderedIdxs []int
		seenIdx := make(map[int]struct{})
		for _, meta := range opts.SubSearches {
			if _, ok := seenIdx[meta.SubReqIndex]; !ok {
				seenIdx[meta.SubReqIndex] = struct{}{}
				orderedIdxs = append(orderedIdxs, meta.SubReqIndex)
			}
		}
		if merged != nil {
			for _, sub := range merged.GetSubSearches() {
				idx := int(sub.GetSubReqIndex())
				byIdx[idx] = sub.GetGroup()
				if _, ok := seenIdx[idx]; !ok {
					seenIdx[idx] = struct{}{}
					orderedIdxs = append(orderedIdxs, idx)
				}
			}
		}
		metaByIdx := make(map[int]SubSearchMeta, len(opts.SubSearches))
		for _, meta := range opts.SubSearches {
			metaByIdx[meta.SubReqIndex] = meta
		}

		summary.SubSearches = make([]SubSearchSummary, 0, len(orderedIdxs))
		for _, idx := range orderedIdxs {
			g := byIdx[idx]
			var segs, sealed, growing int
			var rowsTotal int64
			if g != nil {
				segs = int(g.GetSegments())
				sealed = int(g.GetSealedSegments())
				growing = int(g.GetGrowingSegments())
				rowsTotal = g.GetRowsTotal()
			}
			scopedLeaves := leavesForSubReq(opts.Leaves, idx)
			var planAST PlanAST
			if len(opts.ASTs) > 0 {
				planAST = opts.ASTs[idx]
			}
			meta := metaByIdx[idx]
			ops := buildOps(g.GetOperators(), scopedLeaves, planAST, opts.IndexNames, opts.FieldNames)
			if ops == nil {
				ops = []OpSummary{}
			}
			var segDetails []SegmentDetail
			if opts.Detail {
				segDetails = buildSegmentDetails(g, scopedLeaves, planAST, meta.Hints, opts.IndexNames, opts.FieldNames)
			}
			summary.SubSearches = append(summary.SubSearches, SubSearchSummary{
				SubReqIndex:     idx,
				AnnsField:       meta.AnnsField,
				Segments:        segs,
				SealedSegments:  sealed,
				GrowingSegments: growing,
				RowsTotal:       rowsTotal,
				Hints:           buildHints(g.GetHints(), meta.Hints, opts.IndexNames),
				Operators:       ops,
				SegmentDetails:  segDetails,
			})
		}
		return summary
	}

	var g *explainpb.ExplainSegmentGroup
	if merged != nil {
		g = merged.GetGroup()
	}
	if g != nil {
		summary.Segments = int(g.GetSegments())
		summary.SealedSegments = int(g.GetSealedSegments())
		summary.GrowingSegments = int(g.GetGrowingSegments())
		summary.RowsTotal = g.GetRowsTotal()
	}
	var planAST PlanAST
	if len(opts.ASTs) > 0 {
		planAST = opts.ASTs[-1]
	}
	summary.Hints = buildHints(g.GetHints(), opts.Hints, opts.IndexNames)
	summary.Operators = buildOps(g.GetOperators(), opts.Leaves, planAST, opts.IndexNames, opts.FieldNames)
	if opts.Detail {
		summary.SegmentDetails = buildSegmentDetails(g, opts.Leaves, planAST, opts.Hints, opts.IndexNames, opts.FieldNames)
	}
	return summary
}

func subPathRows(rowsSegs, rowsIn, rowsOut int64, expectedSegs int) (*int64, *int64) {
	if expectedSegs <= 0 || rowsSegs != int64(expectedSegs) {
		return nil, nil
	}
	inVal := max(int64(0), rowsIn)
	outVal := max(int64(0), rowsOut)
	return &inVal, &outVal
}

func subPathTimeStats(acc *explainpb.ExplainTimeAccum, expectedSegs int) *TimeStats {
	if acc == nil || expectedSegs <= 0 || acc.GetCount() != int64(expectedSegs) {
		return nil
	}
	cnt := acc.GetCount()
	sumNs := max(int64(0), acc.GetSumNs())
	return &TimeStats{
		SumNs: sumNs,
		MinNs: max(int64(0), acc.GetMinNs()),
		AvgNs: sumNs / cnt,
		MaxNs: max(int64(0), acc.GetMaxNs()),
	}
}

func optionalTimeStats(acc *explainpb.ExplainTimeAccum, expectedSegs int) *TimeStats {
	ts := subPathTimeStats(acc, expectedSegs)
	if ts == nil || ts.SumNs <= 0 {
		return nil
	}
	return ts
}

func buildLeafCondition(
	c *explainpb.ExplainConditionStats,
	leaves map[int64]LeafInfo,
	indexNames map[int64]string,
	fieldNames map[int64]string,
) *LeafCondition {
	condText, typ, fieldID, fieldName := leafOf(leaves, c.GetExprId(), c.GetFieldId(), fieldNames)
	segs := int(c.GetSegments())
	skippedSegs := int(c.GetSkippedSegments())
	skipped := segs > 0 && skippedSegs == segs
	var condEvalTime *TimeStats
	if !skipped {
		condEvalTime = subPathTimeStats(c.GetEvalTime(), segs-skippedSegs)
	}
	condPrefetchTime := optionalTimeStats(c.GetPrefetchTime(), segs)

	used := make([]IndexUse, 0, len(c.GetUsed()))
	for _, u := range c.GetUsed() {
		uSegs := int(u.GetSegments())
		rowsIn, rowsOut := subPathRows(u.GetRowsSegments(), u.GetRowsIn(), u.GetRowsOut(), uSegs)
		used = append(used, IndexUse{
			Kind:           scalarIndexKind,
			IndexID:        u.GetIndexId(),
			IndexName:      resolveIndexName(u.GetIndexId(), u.GetFamily(), indexNames),
			Family:         u.GetFamily(),
			Path:           u.GetPath(),
			Segments:       uSegs,
			RowsIn:         rowsIn,
			RowsOut:        rowsOut,
			IdxScan:        u.GetIdxScan(),
			RawScan:        u.GetRawScan(),
			ElementHits:    u.GetElementHits(),
			EvalTimeNs:     subPathTimeStats(u.GetEvalTime(), uSegs),
			PrefetchTimeNs: optionalTimeStats(u.GetPrefetchTime(), uSegs),
		})
	}
	sort.SliceStable(used, func(a, b int) bool {
		if used[a].IndexID != used[b].IndexID {
			return used[a].IndexID < used[b].IndexID
		}
		if used[a].IndexName != used[b].IndexName {
			return used[a].IndexName < used[b].IndexName
		}
		if used[a].Family != used[b].Family {
			return used[a].Family < used[b].Family
		}
		return used[a].Path < used[b].Path
	})

	reasons := make([]ReasonCount, 0, len(c.GetReasons()))
	for _, r := range c.GetReasons() {
		rSegs := int(r.GetSegments())
		rowsIn, rowsOut := subPathRows(r.GetRowsSegments(), r.GetRowsIn(), r.GetRowsOut(), rSegs)
		reasons = append(reasons, ReasonCount{
			Reason:         r.GetReason(),
			Segments:       rSegs,
			RowsIn:         rowsIn,
			RowsOut:        rowsOut,
			IdxScan:        0,
			RawScan:        r.GetRawScan(),
			EvalTimeNs:     subPathTimeStats(r.GetEvalTime(), rSegs),
			PrefetchTimeNs: optionalTimeStats(r.GetPrefetchTime(), rSegs),
		})
	}
	sort.Slice(reasons, func(i, j int) bool {
		return reasons[i].Reason < reasons[j].Reason
	})

	return &LeafCondition{
		ExprID:          c.GetExprId(),
		FieldID:         fieldID,
		Condition:       condText,
		Type:            typ,
		Field:           fieldName,
		Segments:        segs,
		SkippedSegments: skippedSegs,
		Skipped:         skipped,
		IdxScan:         c.GetIdxScan(),
		RawScan:         c.GetRawScan(),
		RowsIn:          c.GetRowsIn(),
		RowsOut:         c.GetRowsOut(),
		ElementHits:     c.GetElementHits(),
		EvalTimeNs:      condEvalTime,
		PrefetchTimeNs:  condPrefetchTime,
		Used:            used,
		RawScanSegments: int(c.GetRawScanSegments()),
		Reasons:         reasons,
	}
}

func zeroLeafCondition(exprID int64, leaves map[int64]LeafInfo, fieldNames map[int64]string) *LeafCondition {
	condText, typ, fieldID, fieldName := leafOf(leaves, exprID, 0, fieldNames)
	return &LeafCondition{
		ExprID:    exprID,
		FieldID:   fieldID,
		Condition: condText,
		Type:      typ,
		Field:     fieldName,
		Used:      []IndexUse{},
		Reasons:   []ReasonCount{},
	}
}

func isElementFilterOp(kind explainpb.ExplainOp) bool {
	return kind == explainpb.ExplainOp_EXPLAIN_OP_STAGE1_ELEMENT_FILTER ||
		kind == explainpb.ExplainOp_EXPLAIN_OP_ELEMENT_FILTER ||
		kind == explainpb.ExplainOp_EXPLAIN_OP_ITERATIVE_ELEMENT_FILTER
}

func isDocFilterOp(kind explainpb.ExplainOp) bool {
	return kind == explainpb.ExplainOp_EXPLAIN_OP_STAGE1_FILTER ||
		kind == explainpb.ExplainOp_EXPLAIN_OP_FILTER ||
		kind == explainpb.ExplainOp_EXPLAIN_OP_ITERATIVE_FILTER
}

func subtreeFunnelKey(n ConditionNode) (allSkipped bool, maxRowsIn int64) {
	switch c := n.(type) {
	case *LeafCondition:
		if c == nil || c.Skipped {
			return true, 0
		}
		return false, c.RowsIn
	case *LogicCondition:
		if c == nil || len(c.Children) == 0 {
			return true, 0
		}
		allSkipped = true
		for _, ch := range c.Children {
			chSkip, chRows := subtreeFunnelKey(ch)
			if !chSkip {
				if allSkipped || chRows > maxRowsIn {
					maxRowsIn = chRows
				}
				allSkipped = false
			}
		}
		return allSkipped, maxRowsIn
	default:
		return true, 0
	}
}

func sortFunnelChildren(children []ConditionNode) {
	if len(children) <= 1 {
		return
	}
	sort.SliceStable(children, func(i, j int) bool {
		skipI, rowsI := subtreeFunnelKey(children[i])
		skipJ, rowsJ := subtreeFunnelKey(children[j])
		if skipI != skipJ {
			return !skipI
		}
		return rowsI > rowsJ
	})
}

func buildConditionNode(
	node *ExprAST,
	byExprID map[int64]*LeafCondition,
	leaves map[int64]LeafInfo,
	fieldNames map[int64]string,
	visited map[int64]struct{},
) (ConditionNode, bool) {
	if node == nil {
		return nil, false
	}
	if node.Logic == "" {
		if node.ExprID == 0 {
			return nil, false
		}
		visited[node.ExprID] = struct{}{}
		if cond, ok := byExprID[node.ExprID]; ok {
			return cond, true
		}
		return zeroLeafCondition(node.ExprID, leaves, fieldNames), true
	}

	children := make([]ConditionNode, 0, len(node.Children))
	unwrappedMatchAnd := false
	for _, ch := range node.Children {
		if ch == nil {
			continue
		}
		// Flatten associative AND/OR chains and unwrap redundant immediate AND
		// inside MATCH_* so each logical level reflects user intent cleanly.
		if (node.Logic == "and" && ch.Logic == "and") ||
			(node.Logic == "or" && ch.Logic == "or") ||
			(strings.HasPrefix(node.Logic, "match_") && ch.Logic == "and") {
			if strings.HasPrefix(node.Logic, "match_") {
				unwrappedMatchAnd = true
			}
			for _, grand := range ch.Children {
				if built, ok := buildConditionNode(grand, byExprID, leaves, fieldNames, visited); ok {
					children = append(children, built)
				}
			}
			continue
		}
		if built, ok := buildConditionNode(ch, byExprID, leaves, fieldNames, visited); ok {
			children = append(children, built)
		}
	}
	if len(children) == 0 {
		return nil, false
	}
	if node.Logic == "and" || node.Logic == "or" || unwrappedMatchAnd {
		sortFunnelChildren(children)
	}
	var countPtr *int64
	if node.HasCount || node.Count > 0 {
		cnt := node.Count
		countPtr = &cnt
	}
	return &LogicCondition{
		Logic:    node.Logic,
		Field:    node.Field,
		Count:    countPtr,
		Children: children,
	}, true
}

func buildConditionTree(
	rawConds []*LeafCondition,
	ast *ExprAST,
	scopedLeaves map[int64]LeafInfo,
	fieldNames map[int64]string,
	elementDomain bool,
	backfillMissing bool,
) []ConditionNode {
	if len(rawConds) == 0 && !backfillMissing {
		return nil
	}
	byExprID := make(map[int64]*LeafCondition, len(rawConds)+len(scopedLeaves))
	var untagged []*LeafCondition
	for _, c := range rawConds {
		if c.ExprID != 0 {
			byExprID[c.ExprID] = c
		} else {
			untagged = append(untagged, c)
		}
	}
	if backfillMissing && ast == nil {
		for exprID, info := range scopedLeaves {
			if exprID == 0 || info.ElementFilter != elementDomain {
				continue
			}
			if _, ok := byExprID[exprID]; !ok {
				byExprID[exprID] = zeroLeafCondition(exprID, scopedLeaves, fieldNames)
			}
		}
	}

	var out []ConditionNode
	visited := make(map[int64]struct{}, len(byExprID))
	if ast != nil {
		if ast.Logic == "and" {
			for _, ch := range ast.Children {
				if built, ok := buildConditionNode(ch, byExprID, scopedLeaves, fieldNames, visited); ok {
					out = append(out, built)
				}
			}
			sortFunnelChildren(out)
		} else if built, ok := buildConditionNode(ast, byExprID, scopedLeaves, fieldNames, visited); ok {
			out = append(out, built)
		}
	}

	var remaining []*LeafCondition
	for exprID, cond := range byExprID {
		if _, ok := visited[exprID]; !ok {
			remaining = append(remaining, cond)
		}
	}
	remaining = append(remaining, untagged...)
	if len(remaining) > 1 {
		sort.SliceStable(remaining, func(i, j int) bool {
			return lessLeafCondition(remaining[i], remaining[j])
		})
	}
	for _, rem := range remaining {
		out = append(out, rem)
	}
	if ast == nil && len(out) > 1 {
		sortFunnelChildren(out)
	}
	return out
}

func buildOps(
	rawOps []*explainpb.ExplainOpStats,
	scopedLeaves map[int64]LeafInfo,
	planAST PlanAST,
	indexNames map[int64]string,
	fieldNames map[int64]string,
) []OpSummary {
	type opRaw struct {
		summary OpSummary
		conds   []*LeafCondition
	}
	built := make([]opRaw, 0, len(rawOps))
	for _, opPb := range rawOps {
		if opPb == nil || opPb.GetKind() == explainpb.ExplainOp_EXPLAIN_OP_UNKNOWN {
			continue
		}
		kind := opPb.GetKind()
		conds := make([]*LeafCondition, 0, len(opPb.GetConditions()))
		for _, cPb := range opPb.GetConditions() {
			if cPb == nil {
				continue
			}
			conds = append(conds, buildLeafCondition(cPb, scopedLeaves, indexNames, fieldNames))
		}
		opSegs := int(opPb.GetSegments())
		built = append(built, opRaw{
			summary: OpSummary{
				Operator:           OpName(kind),
				Domain:             opPb.GetDomain(),
				Segments:           opSegs,
				RowsIn:             opPb.GetRowsIn(),
				RowsOut:            opPb.GetRowsOut(),
				TimeNs:             subPathTimeStats(opPb.GetTime(), opSegs),
				PrefetchWaitTimeNs: optionalTimeStats(opPb.GetPrefetchWaitTime(), opSegs),
				CachedSegments:     int(opPb.GetCachedSegments()),
				kind:               kind,
				ordinal:            opPb.GetOrdinal(),
			},
			conds: conds,
		})
	}

	if len(built) == 0 {
		return nil
	}

	sort.Slice(built, func(i, j int) bool {
		return lessOpOrder(
			built[i].summary.kind, built[i].summary.ordinal,
			built[j].summary.kind, built[j].summary.ordinal,
		)
	})

	docFilterCount := 0
	elemFilterCount := 0
	for _, b := range built {
		if isDocFilterOp(b.summary.kind) {
			docFilterCount++
		}
		if isElementFilterOp(b.summary.kind) {
			elemFilterCount++
		}
	}

	ops := make([]OpSummary, len(built))
	for i := range built {
		kind := built[i].summary.kind
		var conds []ConditionNode
		switch {
		case isDocFilterOp(kind):
			// When multiple doc filter operators co-exist (e.g., stage1_filter +
			// cached filter, or filter + iterative_filter), do not backfill empty
			// 0-condition operators with duplicate zero-count AST trees.
			backfill := (planAST.DocAST != nil || docFilterCount == 1) &&
				(docFilterCount <= 1 || len(built[i].conds) > 0)
			conds = buildConditionTree(built[i].conds, planAST.DocAST, scopedLeaves, fieldNames, false, backfill)
		case isElementFilterOp(kind):
			backfill := (planAST.ElementAST != nil || elemFilterCount == 1) &&
				(elemFilterCount <= 1 || len(built[i].conds) > 0)
			conds = buildConditionTree(built[i].conds, planAST.ElementAST, scopedLeaves, fieldNames, true, backfill)
		default:
			if len(built[i].conds) > 1 {
				sort.SliceStable(built[i].conds, func(a, b int) bool {
					return lessLeafCondition(built[i].conds[a], built[i].conds[b])
				})
			}
			for _, c := range built[i].conds {
				conds = append(conds, c)
			}
		}
		built[i].summary.Step = i
		built[i].summary.Conditions = conds
		ops[i] = built[i].summary
	}

	return ops
}

type explainWriter struct {
	buf   []byte
	first bool
}

func (w *explainWriter) indent(depth int) {
	n := depth * 2
	for n > len(indentSpaces) {
		w.buf = append(w.buf, indentSpaces...)
		n -= len(indentSpaces)
	}
	w.buf = append(w.buf, indentSpaces[:n]...)
}

func (w *explainWriter) str(s string) *explainWriter {
	w.buf = append(w.buf, s...)
	return w
}

func (w *explainWriter) int(v int) *explainWriter {
	w.buf = strconv.AppendInt(w.buf, int64(v), 10)
	return w
}

func (w *explainWriter) int64(v int64) *explainWriter {
	w.buf = strconv.AppendInt(w.buf, v, 10)
	return w
}

func (w *explainWriter) beginList() {
	w.first = true
}

func (w *explainWriter) comma() {
	if !w.first {
		w.buf = append(w.buf, ", "...)
	}
	w.first = false
}

func (w *explainWriter) kvInt(k string, v int64) {
	w.comma()
	w.buf = append(w.buf, k...)
	w.buf = append(w.buf, '=')
	w.buf = strconv.AppendInt(w.buf, v, 10)
}

func (w *explainWriter) kvStr(k, v string) {
	w.comma()
	w.buf = append(w.buf, k...)
	w.buf = append(w.buf, '=')
	w.buf = append(w.buf, v...)
}

func (w *explainWriter) kvRange(k string, in, out int64) {
	w.comma()
	w.buf = append(w.buf, k...)
	w.buf = append(w.buf, ": "...)
	w.buf = strconv.AppendInt(w.buf, in, 10)
	w.buf = append(w.buf, " -> "...)
	w.buf = strconv.AppendInt(w.buf, out, 10)
}

func appendScaledCenti(buf []byte, centi int64, unit string) []byte {
	whole := centi / 100
	frac := centi % 100
	buf = strconv.AppendInt(buf, whole, 10)
	if frac > 0 {
		buf = append(buf, '.')
		buf = append(buf, byte('0'+frac/10))
		if d2 := frac % 10; d2 > 0 {
			buf = append(buf, byte('0'+d2))
		}
	}
	return append(buf, unit...)
}

func appendDurationNs(buf []byte, ns int64) []byte {
	if ns <= 0 {
		return append(buf, "0ns"...)
	}
	if ns < 1_000 {
		buf = strconv.AppendInt(buf, ns, 10)
		return append(buf, "ns"...)
	}
	if ns < 999_995 {
		return appendScaledCenti(buf, (ns+5)/10, "us")
	}
	if ns < 999_995_000 {
		return appendScaledCenti(buf, (ns+5_000)/10_000, "ms")
	}
	centiS := ns/10_000_000 + (ns%10_000_000+5_000_000)/10_000_000
	return appendScaledCenti(buf, centiS, "s")
}

func (w *explainWriter) durationNs(ns int64) *explainWriter {
	w.buf = appendDurationNs(w.buf, ns)
	return w
}

// Template (1 sample):  `, <label>=<sum>`
// Template (>1 sample): `, <label>: avg=<avg>, max=<max>, min=<min>, sum=<sum>`
func (w *explainWriter) kvTime(label string, ts *TimeStats, samples int) {
	if ts == nil {
		return
	}
	w.comma()
	if samples <= 1 {
		w.str(label).str("=").durationNs(ts.SumNs)
		return
	}
	w.str(label).str(": avg=").durationNs(ts.AvgNs)
	w.str(", max=").durationNs(ts.MaxNs)
	w.str(", min=").durationNs(ts.MinNs)
	w.str(", sum=").durationNs(ts.SumNs)
}

// Template: ` (segments=<segs> [sealed=<sealed>, growing=<growing>], rows_total=<rowsTotal>)\n`
func (w *explainWriter) writeGroupStats(segs, sealed, growing int, rowsTotal int64) {
	w.str(" (segments=").int(segs)
	w.str(" [sealed=").int(sealed).str(", growing=").int(growing)
	w.str("], rows_total=").int64(rowsTotal).str(")\n")
}

// Template:
//
//	`<indent>[op <step>] <operator> (segments=<n>[, cached_segments=<n>][, domain=<d>], rows: <in> -> <out>[, time...][, prefetch_wait...])\n`
func (w *explainWriter) writeOp(depth int, op OpSummary) {
	w.indent(depth)
	w.str("[op ").int(op.Step).str("] ").str(op.Operator).str(" (")
	w.beginList()
	w.kvInt("segments", int64(op.Segments))
	if op.CachedSegments > 0 {
		w.kvInt("cached_segments", int64(op.CachedSegments))
	}
	if op.Domain != "" {
		w.kvStr("domain", op.Domain)
	}
	w.kvRange("rows", op.RowsIn, op.RowsOut)
	w.kvTime("time", op.TimeNs, op.Segments)
	w.kvTime("prefetch_wait", op.PrefetchWaitTimeNs, op.Segments)
	w.str(")\n")

	for _, condition := range op.Conditions {
		w.writeCondition(depth+1, condition)
	}
}

func (w *explainWriter) writeCondition(depth int, node ConditionNode) {
	switch condition := node.(type) {
	case *LogicCondition:
		// Template: `<indent><logic>[ (field=<field>[, count=<count>])]:\n`
		w.indent(depth)
		w.str(condition.Logic)
		if condition.Field != "" {
			w.str(" (field=").str(condition.Field)
			if condition.Count != nil {
				w.str(", count=").int64(*condition.Count)
			}
			w.str(")")
		}
		w.str(":\n")
		for _, child := range condition.Children {
			w.writeCondition(depth+1, child)
		}
	case *LeafCondition:
		// Template (evaluated): `<indent>expr: <cond> (segments=<n>[, skipped_segments=<n>], rows: <in> -> <out>, idx_scan=<n>, raw_scan=<n>[, element_hits=<n>][, eval...][, prefetch...])\n`
		// Template (skipped):   `<indent>expr: <cond> (segments=<n>[, skipped_segments=<n>], skipped=true[, prefetch...])\n`
		w.indent(depth)
		w.str("expr: ").str(condition.Condition).str(" (")
		w.beginList()
		w.kvInt("segments", int64(condition.Segments))
		if condition.SkippedSegments > 0 {
			w.kvInt("skipped_segments", int64(condition.SkippedSegments))
		}
		if condition.Skipped {
			w.kvStr("skipped", "true")
		} else {
			w.kvRange("rows", condition.RowsIn, condition.RowsOut)
			w.kvInt("idx_scan", condition.IdxScan)
			w.kvInt("raw_scan", condition.RawScan)
			if condition.ElementHits > 0 {
				w.kvInt("element_hits", condition.ElementHits)
			}
		}
		w.kvTime("eval", condition.EvalTimeNs, condition.Segments-condition.SkippedSegments)
		w.kvTime("prefetch", condition.PrefetchTimeNs, condition.Segments)
		w.str(")\n")

		// Template: `<indent+1>index <name>[ (<family>)]: segments=<n>[, rows: <in> -> <out>], idx_scan=<n>, raw_scan=<n>[, element_hits=<n>][, eval...][, prefetch...]\n`
		for _, used := range condition.Used {
			name := used.IndexName
			if name == "" {
				name = resolveIndexName(used.IndexID, used.Family, nil)
			}
			w.indent(depth + 1)
			w.str("index ").str(name)
			if used.Family != "" {
				w.str(" (").str(used.Family).str(")")
			}
			w.str(": ")
			w.beginList()
			w.kvInt("segments", int64(used.Segments))
			if used.RowsIn != nil && used.RowsOut != nil {
				w.kvRange("rows", *used.RowsIn, *used.RowsOut)
			}
			w.kvInt("idx_scan", used.IdxScan)
			w.kvInt("raw_scan", used.RawScan)
			if used.ElementHits > 0 {
				w.kvInt("element_hits", used.ElementHits)
			}
			w.kvTime("eval", used.EvalTimeNs, used.Segments)
			w.kvTime("prefetch", used.PrefetchTimeNs, used.Segments)
			w.str("\n")
		}

		// Template: `<indent+1>(cached|not_nullable|constant_folded|raw (<reason>)): segments=<n>[, rows: <in> -> <out>], idx_scan=0, raw_scan=<n>[, eval...][, prefetch...]\n`
		for _, reason := range condition.Reasons {
			w.indent(depth + 1)
			if reason.Reason == cachedReason || reason.Reason == notNullableReason || reason.Reason == constantFoldedReason {
				w.str(reason.Reason).str(": ")
			} else {
				w.str("raw (").str(reason.Reason).str("): ")
			}
			w.beginList()
			w.kvInt("segments", int64(reason.Segments))
			if reason.RowsIn != nil && reason.RowsOut != nil {
				w.kvRange("rows", *reason.RowsIn, *reason.RowsOut)
			}
			w.kvInt("idx_scan", reason.IdxScan)
			w.kvInt("raw_scan", reason.RawScan)
			w.kvTime("eval", reason.EvalTimeNs, reason.Segments)
			w.kvTime("prefetch", reason.PrefetchTimeNs, reason.Segments)
			w.str("\n")
		}
	}
}

// Template:
//
//	`<indent>hints:\n`
//	`<indent+1><index_name>: ignored (<ignored_reason>)\n`
//	`<indent+1><index_name>: used_segments=<n>[, unused=[<reason>=<n>, ...]]\n`
func (w *explainWriter) writeHints(depth int, hints []HintSummary) {
	if len(hints) == 0 {
		return
	}
	w.indent(depth)
	w.str("hints:\n")
	for _, h := range hints {
		w.indent(depth + 1)
		w.str(h.IndexName).str(": ")
		if h.IgnoredReason != "" {
			w.str("ignored (").str(h.IgnoredReason).str(")\n")
			continue
		}
		used := 0
		if h.UsedSegments != nil {
			used = *h.UsedSegments
		}
		w.str("used_segments=").int(used)
		if len(h.Unused) > 0 {
			w.str(", unused=[")
			w.beginList()
			for _, u := range h.Unused {
				w.kvInt(u.Reason, int64(u.Segments))
			}
			w.str("]")
		}
		w.str("\n")
	}
}

// Template:
//
//	`<indent>segments_detail (count=<n>):\n`
//	`<indent+1>[segment <id>] <state> (rows_total=<n>)\n`
//	`<indent+2>[hints:]`
//	`<indent+2>[op <step>] ...`
func (w *explainWriter) writeSegmentDetails(depth int, details []SegmentDetail) {
	if len(details) == 0 {
		return
	}
	w.indent(depth)
	w.str("segments_detail (count=").int(len(details)).str("):\n")
	for _, seg := range details {
		w.indent(depth + 1)
		w.str("[segment ").int64(seg.SegmentID).str("] ").str(seg.State)
		w.str(" (rows_total=").int64(seg.RowsTotal).str(")\n")
		w.writeHints(depth+2, seg.Hints)
		for _, op := range seg.Operators {
			w.writeOp(depth+2, op)
		}
	}
}

// RenderText formats a summary as indented text, two spaces per level.
//
// Template:
//
//	query (segments=<n> [sealed=<n>, growing=<n>], rows_total=<n>)
//	  [hints:]
//	  [sub <i>] sub_search[ <anns_field>] (segments=<n> [sealed=<n>, growing=<n>], rows_total=<n>)
//	    [hints:]
//	    [op <step>] ...
func RenderText(s *Summary) string {
	if s == nil {
		return ""
	}
	w := explainWriter{buf: make([]byte, 0, 512)}
	w.str(kindQuery)
	w.writeGroupStats(s.Segments, s.SealedSegments, s.GrowingSegments, s.RowsTotal)

	if len(s.SubSearches) > 0 {
		for _, sub := range s.SubSearches {
			w.indent(1)
			w.str("[sub ").int(sub.SubReqIndex).str("] ").str(kindSubSearch)
			if sub.AnnsField != "" {
				w.str(" ").str(sub.AnnsField)
			}
			w.writeGroupStats(sub.Segments, sub.SealedSegments, sub.GrowingSegments, sub.RowsTotal)
			w.writeHints(2, sub.Hints)
			for _, op := range sub.Operators {
				w.writeOp(2, op)
			}
			w.writeSegmentDetails(2, sub.SegmentDetails)
		}
		return string(w.buf)
	}

	w.writeHints(1, s.Hints)
	for _, op := range s.Operators {
		w.writeOp(1, op)
	}
	w.writeSegmentDetails(1, s.SegmentDetails)
	return string(w.buf)
}

// RenderJSON formats a summary as JSON.
func RenderJSON(s *Summary) (string, error) {
	encoded, err := json.Marshal(s)
	if err != nil {
		return "", merr.WrapErrServiceInternalErr(err, "failed to marshal execution explain as JSON")
	}
	return string(encoded), nil
}

func leafOf(
	leaves map[int64]LeafInfo,
	exprID, protoFieldID int64,
	fieldNames map[int64]string,
) (condition, typ string, fieldID int64, fieldName string) {
	leaf, ok := leaves[exprID]
	if !ok {
		fieldID = protoFieldID
		if fieldID != 0 && len(fieldNames) > 0 {
			fieldName = fieldNames[fieldID]
		}
		condition = fieldName
		if condition == "" {
			condition = unknownReason
		}
		return condition, unknownType, fieldID, fieldName
	}
	condition, typ, fieldID, fieldName = leaf.Condition, leaf.Type, leaf.FieldID, leaf.Field
	if fieldName == "" && fieldID != 0 && len(fieldNames) > 0 {
		fieldName = fieldNames[fieldID]
	}
	if condition == "" {
		if fieldName != "" {
			condition = fieldName
		} else {
			condition = unknownReason
		}
	}
	if typ == "" {
		typ = unknownType
	}
	return condition, typ, fieldID, fieldName
}

func lessLeafCondition(a, b *LeafCondition) bool {
	aHasID, bHasID := a.ExprID != 0, b.ExprID != 0
	if aHasID != bHasID {
		return aHasID
	}
	if a.ExprID != b.ExprID {
		return a.ExprID < b.ExprID
	}
	return a.FieldID < b.FieldID
}
