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

// Package explain merges strongly-typed execution explain payloads across
// segments, workers, shards, and hybrid sub-searches, and renders the
// client-facing text and JSON views on the Proxy.
package explain

import (
	"sort"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
)

// OpName returns the canonical snake_case operator label for kind.
func OpName(kind explainpb.ExplainOp) string {
	switch kind {
	case explainpb.ExplainOp_EXPLAIN_OP_STAGE1_FILTER:
		return "stage1_filter"
	case explainpb.ExplainOp_EXPLAIN_OP_FILTER:
		return "filter"
	case explainpb.ExplainOp_EXPLAIN_OP_RANDOM_SAMPLE:
		return "random_sample"
	case explainpb.ExplainOp_EXPLAIN_OP_MVCC:
		return "mvcc"
	case explainpb.ExplainOp_EXPLAIN_OP_STAGE1_ELEMENT_FILTER:
		return "stage1_element_filter"
	case explainpb.ExplainOp_EXPLAIN_OP_ELEMENT_FILTER:
		return "element_filter"
	case explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH:
		return "vector_search"
	case explainpb.ExplainOp_EXPLAIN_OP_ITERATIVE_ELEMENT_FILTER:
		return "iterative_element_filter"
	case explainpb.ExplainOp_EXPLAIN_OP_ITERATIVE_FILTER:
		return "iterative_filter"
	case explainpb.ExplainOp_EXPLAIN_OP_GROUP_BY:
		return "group_by"
	case explainpb.ExplainOp_EXPLAIN_OP_RESCORE:
		return "rescore"
	case explainpb.ExplainOp_EXPLAIN_OP_PROJECT:
		return "project"
	case explainpb.ExplainOp_EXPLAIN_OP_AGGREGATION:
		return "aggregation"
	case explainpb.ExplainOp_EXPLAIN_OP_ORDER_BY:
		return "order_by"
	default:
		return "unknown"
	}
}

// OpRank returns the explicit topological display order of kind so Stage 1
// pre-filter operators appear immediately ahead of their Stage 2 counterparts.
func OpRank(kind explainpb.ExplainOp) int {
	switch kind {
	case explainpb.ExplainOp_EXPLAIN_OP_UNKNOWN:
		return 0
	case explainpb.ExplainOp_EXPLAIN_OP_STAGE1_FILTER:
		return 1
	case explainpb.ExplainOp_EXPLAIN_OP_FILTER:
		return 2
	case explainpb.ExplainOp_EXPLAIN_OP_RANDOM_SAMPLE:
		return 3
	case explainpb.ExplainOp_EXPLAIN_OP_MVCC:
		return 4
	case explainpb.ExplainOp_EXPLAIN_OP_STAGE1_ELEMENT_FILTER:
		return 5
	case explainpb.ExplainOp_EXPLAIN_OP_ELEMENT_FILTER:
		return 6
	case explainpb.ExplainOp_EXPLAIN_OP_VECTOR_SEARCH:
		return 7
	case explainpb.ExplainOp_EXPLAIN_OP_ITERATIVE_ELEMENT_FILTER:
		return 8
	case explainpb.ExplainOp_EXPLAIN_OP_ITERATIVE_FILTER:
		return 9
	case explainpb.ExplainOp_EXPLAIN_OP_GROUP_BY:
		return 10
	case explainpb.ExplainOp_EXPLAIN_OP_RESCORE:
		return 11
	case explainpb.ExplainOp_EXPLAIN_OP_PROJECT:
		return 12
	case explainpb.ExplainOp_EXPLAIN_OP_AGGREGATION:
		return 13
	case explainpb.ExplainOp_EXPLAIN_OP_ORDER_BY:
		return 14
	default:
		return 100 + int(kind)
	}
}

func lessOpOrder(aKind explainpb.ExplainOp, aOrd int32, bKind explainpb.ExplainOp, bOrd int32) bool {
	ra, rb := OpRank(aKind), OpRank(bKind)
	if ra != rb {
		return ra < rb
	}
	return aOrd < bOrd
}

type opMergeKey struct {
	kind    explainpb.ExplainOp
	ordinal int32
}

type condMergeKey struct {
	exprID  int64
	fieldID int64
}

func condKeyFor(c *explainpb.ExplainConditionStats) condMergeKey {
	if c.GetExprId() != 0 {
		return condMergeKey{exprID: c.GetExprId()}
	}
	return condMergeKey{fieldID: c.GetFieldId()}
}

func lessCondProto(a, b *explainpb.ExplainConditionStats) bool {
	aHas, bHas := a.GetExprId() != 0, b.GetExprId() != 0
	if aHas != bHas {
		return aHas
	}
	if a.GetExprId() != b.GetExprId() {
		return a.GetExprId() < b.GetExprId()
	}
	return a.GetFieldId() < b.GetFieldId()
}

type usedMergeKey struct {
	indexID int64
	family  string
	path    string
}

func stripUnknownFields(m protoreflect.Message) {
	if !m.IsValid() {
		return
	}
	if len(m.GetUnknown()) > 0 {
		m.SetUnknown(nil)
	}
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList():
			if fd.Message() != nil {
				list := v.List()
				for i := 0; i < list.Len(); i++ {
					stripUnknownFields(list.Get(i).Message())
				}
			}
		case fd.IsMap():
			if fd.MapValue().Message() != nil {
				v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
					stripUnknownFields(mv.Message())
					return true
				})
			}
		case fd.Message() != nil:
			stripUnknownFields(v.Message())
		}
		return true
	})
}

func cloneClean[T proto.Message](src T) T {
	cloned := proto.Clone(src).(T)
	stripUnknownFields(cloned.ProtoReflect())
	return cloned
}

func mergeTimeAccum(dst **explainpb.ExplainTimeAccum, src *explainpb.ExplainTimeAccum) {
	if src == nil || src.GetCount() <= 0 {
		return
	}
	if *dst == nil || (*dst).GetCount() <= 0 {
		*dst = &explainpb.ExplainTimeAccum{
			Count: src.GetCount(),
			SumNs: src.GetSumNs(),
			MinNs: src.GetMinNs(),
			MaxNs: src.GetMaxNs(),
		}
		return
	}
	(*dst).Count += src.GetCount()
	(*dst).SumNs += src.GetSumNs()
	if src.GetMinNs() < (*dst).MinNs {
		(*dst).MinNs = src.GetMinNs()
	}
	if src.GetMaxNs() > (*dst).MaxNs {
		(*dst).MaxNs = src.GetMaxNs()
	}
}

type condAcc struct {
	dst      *explainpb.ExplainConditionStats
	byUsed   map[usedMergeKey]*explainpb.ExplainIndexUseStats
	byReason map[string]*explainpb.ExplainDeclineStats
}

func (ca *condAcc) add(src *explainpb.ExplainConditionStats) {
	dst := ca.dst
	if dst.GetFieldId() == 0 && src.GetFieldId() != 0 {
		dst.FieldId = src.GetFieldId()
	}
	dst.Segments += src.GetSegments()
	dst.SkippedSegments += src.GetSkippedSegments()
	dst.RawScanSegments += src.GetRawScanSegments()
	dst.RowsIn += src.GetRowsIn()
	dst.RowsOut += src.GetRowsOut()
	dst.IdxScan += src.GetIdxScan()
	dst.RawScan += src.GetRawScan()
	dst.ElementHits += src.GetElementHits()
	mergeTimeAccum(&dst.EvalTime, src.GetEvalTime())
	mergeTimeAccum(&dst.PrefetchTime, src.GetPrefetchTime())

	if len(src.GetUsed()) > 0 {
		if ca.byUsed == nil {
			ca.byUsed = make(map[usedMergeKey]*explainpb.ExplainIndexUseStats, len(dst.Used)+len(src.Used))
			for _, u := range dst.Used {
				ca.byUsed[usedMergeKey{indexID: u.GetIndexId(), family: u.GetFamily(), path: u.GetPath()}] = u
			}
		}
		for _, u := range src.GetUsed() {
			k := usedMergeKey{indexID: u.GetIndexId(), family: u.GetFamily(), path: u.GetPath()}
			if existing := ca.byUsed[k]; existing != nil {
				existing.Segments += u.GetSegments()
				existing.IdxScan += u.GetIdxScan()
				existing.RawScan += u.GetRawScan()
				existing.ElementHits += u.GetElementHits()
				existing.RowsSegments += u.GetRowsSegments()
				existing.RowsIn += u.GetRowsIn()
				existing.RowsOut += u.GetRowsOut()
				mergeTimeAccum(&existing.EvalTime, u.GetEvalTime())
				mergeTimeAccum(&existing.PrefetchTime, u.GetPrefetchTime())
			} else {
				cloned := cloneClean(u)
				dst.Used = append(dst.Used, cloned)
				ca.byUsed[k] = cloned
			}
		}
	}

	if len(src.GetReasons()) > 0 {
		if ca.byReason == nil {
			ca.byReason = make(map[string]*explainpb.ExplainDeclineStats, len(dst.Reasons)+len(src.Reasons))
			for _, r := range dst.Reasons {
				ca.byReason[r.GetReason()] = r
			}
		}
		for _, r := range src.GetReasons() {
			if existing := ca.byReason[r.GetReason()]; existing != nil {
				existing.Segments += r.GetSegments()
				existing.RawScan += r.GetRawScan()
				existing.RowsSegments += r.GetRowsSegments()
				existing.RowsIn += r.GetRowsIn()
				existing.RowsOut += r.GetRowsOut()
				mergeTimeAccum(&existing.EvalTime, r.GetEvalTime())
				mergeTimeAccum(&existing.PrefetchTime, r.GetPrefetchTime())
			} else {
				cloned := cloneClean(r)
				dst.Reasons = append(dst.Reasons, cloned)
				ca.byReason[r.GetReason()] = cloned
			}
		}
	}
}

func (ca *condAcc) finish() {
	dst := ca.dst
	if ca.byUsed != nil && len(dst.Used) > 1 {
		sort.Slice(dst.Used, func(i, j int) bool {
			a, b := dst.Used[i], dst.Used[j]
			if a.GetIndexId() != b.GetIndexId() {
				return a.GetIndexId() < b.GetIndexId()
			}
			if a.GetFamily() != b.GetFamily() {
				return a.GetFamily() < b.GetFamily()
			}
			return a.GetPath() < b.GetPath()
		})
	}
	if ca.byReason != nil && len(dst.Reasons) > 1 {
		sort.Slice(dst.Reasons, func(i, j int) bool {
			return dst.Reasons[i].GetReason() < dst.Reasons[j].GetReason()
		})
	}
}

type opAcc struct {
	dst    *explainpb.ExplainOpStats
	byCond map[condMergeKey]*condAcc
}

func (oa *opAcc) add(src *explainpb.ExplainOpStats) {
	dst := oa.dst
	if dst.GetDomain() == "" && src.GetDomain() != "" {
		dst.Domain = src.GetDomain()
	}
	dst.Segments += src.GetSegments()
	dst.CachedSegments += src.GetCachedSegments()
	dst.RowsIn += src.GetRowsIn()
	dst.RowsOut += src.GetRowsOut()
	mergeTimeAccum(&dst.Time, src.GetTime())
	mergeTimeAccum(&dst.PrefetchWaitTime, src.GetPrefetchWaitTime())

	if len(src.GetConditions()) == 0 {
		return
	}
	if oa.byCond == nil {
		oa.byCond = make(map[condMergeKey]*condAcc, len(dst.Conditions)+len(src.Conditions))
		for _, c := range dst.Conditions {
			if c != nil {
				oa.byCond[condKeyFor(c)] = &condAcc{dst: c}
			}
		}
	}
	for _, c := range src.GetConditions() {
		if c == nil {
			continue
		}
		k := condKeyFor(c)
		if existing := oa.byCond[k]; existing != nil {
			existing.add(c)
		} else {
			cloned := cloneClean(c)
			dst.Conditions = append(dst.Conditions, cloned)
			oa.byCond[k] = &condAcc{dst: cloned}
		}
	}
}

func (oa *opAcc) finish() {
	for _, ca := range oa.byCond {
		ca.finish()
	}
	if len(oa.dst.Conditions) > 1 {
		sort.Slice(oa.dst.Conditions, func(i, j int) bool {
			return lessCondProto(oa.dst.Conditions[i], oa.dst.Conditions[j])
		})
	}
}

func mergeSegmentStats(dst, src *explainpb.ExplainSegmentStats) {
	if src.GetIsGrowing() {
		dst.IsGrowing = true
	}
	if src.GetRowsTotal() > dst.GetRowsTotal() {
		dst.RowsTotal = src.GetRowsTotal()
	}
}

type opListAcc struct {
	dst  *[]*explainpb.ExplainOpStats
	byOp map[opMergeKey]*opAcc
}

func (la *opListAcc) add(ops []*explainpb.ExplainOpStats) {
	if len(ops) == 0 {
		return
	}
	if la.byOp == nil {
		la.byOp = make(map[opMergeKey]*opAcc, len(*la.dst)+len(ops))
		for _, op := range *la.dst {
			if op != nil {
				la.byOp[opMergeKey{kind: op.GetKind(), ordinal: op.GetOrdinal()}] = &opAcc{dst: op}
			}
		}
	}
	for _, op := range ops {
		if op == nil || op.GetKind() == explainpb.ExplainOp_EXPLAIN_OP_UNKNOWN {
			continue
		}
		k := opMergeKey{kind: op.GetKind(), ordinal: op.GetOrdinal()}
		if existing := la.byOp[k]; existing != nil {
			existing.add(op)
		} else {
			cloned := cloneClean(op)
			*la.dst = append(*la.dst, cloned)
			la.byOp[k] = &opAcc{dst: cloned}
		}
	}
}

func (la *opListAcc) finish() {
	if la.byOp == nil {
		return
	}
	for _, oa := range la.byOp {
		oa.finish()
	}
	if len(*la.dst) > 1 {
		sort.Slice(*la.dst, func(i, j int) bool {
			return lessOpOrder(
				(*la.dst)[i].GetKind(), (*la.dst)[i].GetOrdinal(),
				(*la.dst)[j].GetKind(), (*la.dst)[j].GetOrdinal(),
			)
		})
	}
}

type hintAcc struct {
	dst      *explainpb.ExplainHintStats
	byReason map[string]*explainpb.ExplainHintReasonStats
}

func (ha *hintAcc) add(src *explainpb.ExplainHintStats) {
	dst := ha.dst
	dst.UsedSegments += src.GetUsedSegments()
	if len(src.GetUnused()) == 0 {
		return
	}
	if ha.byReason == nil {
		ha.byReason = make(map[string]*explainpb.ExplainHintReasonStats, len(dst.Unused)+len(src.Unused))
		for _, r := range dst.Unused {
			if r != nil {
				ha.byReason[r.GetReason()] = r
			}
		}
	}
	for _, r := range src.GetUnused() {
		if r == nil {
			continue
		}
		if existing := ha.byReason[r.GetReason()]; existing != nil {
			existing.Segments += r.GetSegments()
		} else {
			cloned := proto.Clone(r).(*explainpb.ExplainHintReasonStats)
			dst.Unused = append(dst.Unused, cloned)
			ha.byReason[r.GetReason()] = cloned
		}
	}
}

func (ha *hintAcc) finish() {
	if len(ha.dst.Unused) > 1 {
		sort.Slice(ha.dst.Unused, func(i, j int) bool {
			return ha.dst.Unused[i].GetReason() < ha.dst.Unused[j].GetReason()
		})
	}
}

type hintListAcc struct {
	dst    *[]*explainpb.ExplainHintStats
	byHint map[int64]*hintAcc
}

func (la *hintListAcc) add(hints []*explainpb.ExplainHintStats) {
	if len(hints) == 0 {
		return
	}
	if la.byHint == nil {
		la.byHint = make(map[int64]*hintAcc, len(*la.dst)+len(hints))
		for _, h := range *la.dst {
			if h != nil && h.GetIndexId() != 0 {
				la.byHint[h.GetIndexId()] = &hintAcc{dst: h}
			}
		}
	}
	for _, h := range hints {
		if h == nil || h.GetIndexId() == 0 {
			continue
		}
		if existing := la.byHint[h.GetIndexId()]; existing != nil {
			existing.add(h)
		} else {
			cloned := proto.Clone(h).(*explainpb.ExplainHintStats)
			*la.dst = append(*la.dst, cloned)
			la.byHint[h.GetIndexId()] = &hintAcc{dst: cloned}
		}
	}
}

func (la *hintListAcc) finish() {
	if la.byHint == nil {
		return
	}
	for _, ha := range la.byHint {
		ha.finish()
	}
	if len(*la.dst) > 1 {
		sort.Slice(*la.dst, func(i, j int) bool {
			return (*la.dst)[i].GetIndexId() < (*la.dst)[j].GetIndexId()
		})
	}
}

type segAcc struct {
	dst   *explainpb.ExplainSegmentStats
	ops   opListAcc
	hints hintListAcc
}

func newSegAcc(dst *explainpb.ExplainSegmentStats) *segAcc {
	return &segAcc{
		dst:   dst,
		ops:   opListAcc{dst: &dst.Operators},
		hints: hintListAcc{dst: &dst.Hints},
	}
}

func (sa *segAcc) add(src *explainpb.ExplainSegmentStats) {
	mergeSegmentStats(sa.dst, src)
	sa.ops.add(src.GetOperators())
	sa.hints.add(src.GetHints())
}

func (sa *segAcc) finish() {
	sa.ops.finish()
	sa.hints.finish()
}

type groupAcc struct {
	dst   *explainpb.ExplainSegmentGroup
	bySeg map[int64]*segAcc
	ops   opListAcc
	hints hintListAcc
}

func newGroupAcc(dst *explainpb.ExplainSegmentGroup) groupAcc {
	return groupAcc{
		dst:   dst,
		ops:   opListAcc{dst: &dst.Operators},
		hints: hintListAcc{dst: &dst.Hints},
	}
}

func (ga *groupAcc) add(src *explainpb.ExplainSegmentGroup) {
	if src == nil {
		return
	}
	dst := ga.dst
	dst.Segments += src.GetSegments()
	dst.SealedSegments += src.GetSealedSegments()
	dst.GrowingSegments += src.GetGrowingSegments()
	dst.RowsTotal += src.GetRowsTotal()

	if len(src.GetSegmentStats()) > 0 {
		if ga.bySeg == nil {
			ga.bySeg = make(map[int64]*segAcc, len(dst.SegmentStats)+len(src.SegmentStats))
			for _, seg := range dst.SegmentStats {
				if seg != nil {
					ga.bySeg[seg.GetSegmentId()] = newSegAcc(seg)
				}
			}
		}
		for _, seg := range src.GetSegmentStats() {
			if seg == nil {
				continue
			}
			if existing := ga.bySeg[seg.GetSegmentId()]; existing != nil {
				existing.add(seg)
				continue
			}
			cloned := &explainpb.ExplainSegmentStats{
				SegmentId: seg.GetSegmentId(),
				RowsTotal: seg.GetRowsTotal(),
				IsGrowing: seg.GetIsGrowing(),
			}
			sa := newSegAcc(cloned)
			sa.ops.add(seg.GetOperators())
			sa.hints.add(seg.GetHints())
			dst.SegmentStats = append(dst.SegmentStats, cloned)
			ga.bySeg[seg.GetSegmentId()] = sa
		}
	}

	ga.ops.add(src.GetOperators())
	ga.hints.add(src.GetHints())
}

func (ga *groupAcc) finish() {
	dst := ga.dst
	if ga.bySeg != nil {
		for _, sa := range ga.bySeg {
			sa.finish()
		}
		if len(dst.SegmentStats) > 1 {
			sort.Slice(dst.SegmentStats, func(i, j int) bool {
				return dst.SegmentStats[i].GetSegmentId() < dst.SegmentStats[j].GetSegmentId()
			})
		}
	}
	ga.ops.finish()
	ga.hints.finish()
}

type subGroupAcc struct {
	sub *explainpb.ExplainSubSearchGroup
	acc groupAcc
}

// Merge combines multiple ExecutionExplain payloads into one ExecutionExplain.
// Index maps are kept across all inputs and sorted once at the end so worker
// merges over thousands of segments run in O(segments) time.
func Merge(nodes ...*explainpb.ExecutionExplain) *explainpb.ExecutionExplain {
	if len(nodes) == 0 {
		return nil
	}
	var out *explainpb.ExecutionExplain
	var topAcc *groupAcc
	var bySub map[int32]*subGroupAcc

	for _, node := range nodes {
		if node == nil {
			continue
		}
		if out == nil {
			out = &explainpb.ExecutionExplain{}
		}
		if g := node.GetGroup(); g != nil {
			if topAcc == nil {
				out.Group = &explainpb.ExplainSegmentGroup{}
				acc := newGroupAcc(out.Group)
				topAcc = &acc
			}
			topAcc.add(g)
		}
		for _, sub := range node.GetSubSearches() {
			if sub == nil || sub.GetGroup() == nil {
				continue
			}
			if bySub == nil {
				bySub = make(map[int32]*subGroupAcc, len(node.GetSubSearches()))
			}
			if existing := bySub[sub.GetSubReqIndex()]; existing != nil {
				existing.acc.add(sub.GetGroup())
			} else {
				cloned := &explainpb.ExplainSubSearchGroup{
					SubReqIndex: sub.GetSubReqIndex(),
					Group:       &explainpb.ExplainSegmentGroup{},
				}
				sa := &subGroupAcc{sub: cloned, acc: newGroupAcc(cloned.Group)}
				sa.acc.add(sub.GetGroup())
				out.SubSearches = append(out.SubSearches, cloned)
				bySub[sub.GetSubReqIndex()] = sa
			}
		}
	}
	if topAcc != nil {
		topAcc.finish()
	}
	for _, sa := range bySub {
		sa.acc.finish()
	}
	if out != nil && len(out.SubSearches) > 1 {
		sort.Slice(out.SubSearches, func(i, j int) bool {
			return out.SubSearches[i].GetSubReqIndex() < out.SubSearches[j].GetSubReqIndex()
		})
	}
	return out
}

// MergeTwoStage combines a Stage 1 filter-only explain with its paired Stage 2
// search explain from the same sealed worker. When Stage 1 recorded per-hint
// filter outcomes, those replace Stage 2's duplicate whole-filter-cached hint
// counts on the same sealed segments so used_segments + sum(unused) equals the
// worker's segment count.
func MergeTwoStage(stage1, stage2 *explainpb.ExecutionExplain) *explainpb.ExecutionExplain {
	merged := Merge(stage1, stage2)
	if merged == nil || merged.GetGroup() == nil || stage1.GetGroup() == nil {
		return merged
	}
	if len(stage1.GetGroup().GetHints()) > 0 {
		merged.Group.Hints = nil
		ha := hintListAcc{dst: &merged.Group.Hints}
		ha.add(stage1.GetGroup().GetHints())
		ha.finish()
	}
	if len(stage1.GetGroup().GetSegmentStats()) > 0 && len(merged.Group.GetSegmentStats()) > 0 {
		var s1HintsBySeg map[int64][]*explainpb.ExplainHintStats
		for _, seg := range stage1.GetGroup().GetSegmentStats() {
			if seg != nil && len(seg.GetHints()) > 0 {
				if s1HintsBySeg == nil {
					s1HintsBySeg = make(map[int64][]*explainpb.ExplainHintStats, len(stage1.GetGroup().GetSegmentStats()))
				}
				s1HintsBySeg[seg.GetSegmentId()] = seg.GetHints()
			}
		}
		for _, seg := range merged.Group.GetSegmentStats() {
			if seg == nil {
				continue
			}
			if s1Hints := s1HintsBySeg[seg.GetSegmentId()]; len(s1Hints) > 0 {
				seg.Hints = nil
				ha := hintListAcc{dst: &seg.Hints}
				ha.add(s1Hints)
				ha.finish()
			}
		}
	}
	return merged
}

// WrapSubSearch aggregates nodes into a single ExplainSubSearchGroup tagged with
// its 0-based hybrid sub-request index.
func WrapSubSearch(subReqIndex int, nodes []*explainpb.ExecutionExplain) *explainpb.ExecutionExplain {
	var acc *groupAcc
	for _, node := range nodes {
		if node == nil || node.GetGroup() == nil {
			continue
		}
		if acc == nil {
			a := newGroupAcc(&explainpb.ExplainSegmentGroup{})
			acc = &a
		}
		acc.add(node.GetGroup())
	}
	if acc == nil {
		return nil
	}
	acc.finish()
	return &explainpb.ExecutionExplain{
		SubSearches: []*explainpb.ExplainSubSearchGroup{{
			SubReqIndex: int32(subReqIndex),
			Group:       acc.dst,
		}},
	}
}

func unionSubSearchGroups(subs []*explainpb.ExplainSubSearchGroup) *explainpb.ExplainSegmentGroup {
	byID := make(map[int64]*explainpb.ExplainSegmentStats)
	for _, sub := range subs {
		g := sub.GetGroup()
		if g == nil {
			continue
		}
		for _, seg := range g.GetSegmentStats() {
			if seg == nil {
				continue
			}
			if existing := byID[seg.GetSegmentId()]; existing != nil {
				mergeSegmentStats(existing, seg)
				continue
			}
			byID[seg.GetSegmentId()] = &explainpb.ExplainSegmentStats{
				SegmentId: seg.GetSegmentId(),
				RowsTotal: seg.GetRowsTotal(),
				IsGrowing: seg.GetIsGrowing(),
			}
		}
	}

	var segs, sealed, growing, rowsTotal int64
	for _, seg := range byID {
		segs++
		if seg.GetIsGrowing() {
			growing++
		} else {
			sealed++
		}
		rowsTotal += seg.GetRowsTotal()
	}
	return &explainpb.ExplainSegmentGroup{
		Segments:        segs,
		SealedSegments:  sealed,
		GrowingSegments: growing,
		RowsTotal:       rowsTotal,
	}
}

func hasSegmentOperators(g *explainpb.ExplainSegmentGroup) bool {
	for _, seg := range g.GetSegmentStats() {
		if len(seg.GetOperators()) > 0 || len(seg.GetHints()) > 0 {
			return true
		}
	}
	return false
}

// AssembleHybrid merges sub-search explains, computes the deduplicated
// top-level segment union when not yet populated, and strips summary-only
// segment stats while retaining per-segment detail operators.
func AssembleHybrid(nodes ...*explainpb.ExecutionExplain) *explainpb.ExecutionExplain {
	merged := Merge(nodes...)
	if merged == nil {
		return nil
	}
	if merged.Group == nil && len(merged.GetSubSearches()) > 0 {
		merged.Group = unionSubSearchGroups(merged.GetSubSearches())
	}
	if merged.Group != nil && (len(merged.GetSubSearches()) > 0 || !hasSegmentOperators(merged.Group)) {
		merged.Group.SegmentStats = nil
	}
	for _, sub := range merged.GetSubSearches() {
		if sub.GetGroup() != nil && !hasSegmentOperators(sub.GetGroup()) {
			sub.Group.SegmentStats = nil
		}
	}
	return merged
}

// CollectIndexIDs extracts all distinct non-zero scalar index IDs referenced
// across explains so the Proxy can resolve index names before building Summary.
func CollectIndexIDs(explains ...*explainpb.ExecutionExplain) []int64 {
	var seen map[int64]struct{}
	collectOps := func(ops []*explainpb.ExplainOpStats) {
		for _, op := range ops {
			for _, cond := range op.GetConditions() {
				for _, u := range cond.GetUsed() {
					if id := u.GetIndexId(); id != 0 {
						if seen == nil {
							seen = make(map[int64]struct{}, 4)
						}
						seen[id] = struct{}{}
					}
				}
			}
		}
	}
	collectHints := func(hints []*explainpb.ExplainHintStats) {
		for _, h := range hints {
			if id := h.GetIndexId(); id != 0 {
				if seen == nil {
					seen = make(map[int64]struct{}, 4)
				}
				seen[id] = struct{}{}
			}
		}
	}
	collectGroup := func(g *explainpb.ExplainSegmentGroup) {
		if g == nil {
			return
		}
		collectOps(g.GetOperators())
		collectHints(g.GetHints())
		for _, seg := range g.GetSegmentStats() {
			if seg != nil {
				collectOps(seg.GetOperators())
				collectHints(seg.GetHints())
			}
		}
	}
	for _, ex := range explains {
		if ex == nil {
			continue
		}
		collectGroup(ex.GetGroup())
		for _, sub := range ex.GetSubSearches() {
			collectGroup(sub.GetGroup())
		}
	}
	if len(seen) == 0 {
		return nil
	}
	ids := make([]int64, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}
