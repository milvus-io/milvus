package sqscheduler

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/views/execution"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type scheduledSearch struct {
	nqMembership
	reads        *PinnedSegments
	state        *searchState
	deferRefine  bool
	req          *querypb.SearchRequest
	compat       *nqSignature
	clusterHints *execution.SearchClusterHintMeta

	// Incremental per-segment batch state used only while holding SQScheduler.mu.
	batchTask    *stageTask
	batchApplied int
	batchState   execution.SegmentClusterBatchState
}

func newStageRequest(ctx context.Context, op string, count int) *stageRequest {
	r := &stageRequest{ctx: ctx, op: op, entries: make([]*stageTask, count)}
	for i := range r.entries {
		r.entries[i] = &stageTask{request: r, index: i, queued: true}
	}
	return r
}

// The input has already passed native plan preparation. FilterOnly skips refine
// and reranking, so it needs no Go plan decode here.
func (s *scheduledSearch) prepare() {
	req := s.req
	if !req.GetFilterOnly() {
		var plan planpb.PlanNode
		if err := proto.Unmarshal(req.Req.SerializedExprPlan, &plan); err != nil {
			return
		}
		info := plan.GetVectorAnns().GetQueryInfo()
		s.deferRefine = len(s.reads.Segments) > 1 && info.GetSearchTopkRatio() > 0 && info.GetRefineTopkRatio() > 0
		// Iterator V2 requires NQ=1. Strict grouping uses different controls at NQ=1.
		if info.GetSearchIteratorV2Info() != nil || (req.Req.Nq == 1 && info.GetStrictGroupSize() && info.GetGroupSize() > 1) {
			return
		}
		if len(plan.GetQuerynodeFunctionChains()) > 0 {
			return
		}
	}
	if req.Req.Nq >= paramtable.Get().QueryNodeCfg.MaxGroupNQ.GetAsInt64() {
		return
	}
	for _, seg := range s.reads.Segments {
		if seg.ReadIdentity != nil {
			s.pendingReads++
		}
	}
	if s.pendingReads > 0 {
		s.compat = makeNQSignature(req, s.reads.Collection.Schema())
		s.clusterHints = execution.ParseSearchClusterHintMeta(req)
	}
}

func (s *scheduledSearch) ensureClusterHints() *execution.SearchClusterHintMeta {
	if s.clusterHints == nil {
		s.clusterHints = execution.ParseSearchClusterHintMeta(s.req)
	}
	return s.clusterHints
}

func canBatch(members []*stageTask, next *stageRequest, totalNQ, minNQ, topK int64) bool {
	cfg := &paramtable.Get().QueryNodeCfg
	nq := next.search.req.GetReq().GetNq()
	if nq > cfg.MaxGroupNQ.GetAsInt64()-totalNQ {
		return false
	}
	if nextTopK := next.search.req.GetReq().GetTopk(); nextTopK != topK {
		before := min(totalNQ*topK, nq*nextTopK)
		after := (totalNQ + nq) * max(topK, nextTopK)
		if float64(after)/float64(before) > cfg.TopKMergeRatio.GetAsFloat() {
			return false
		}
	}
	if ratio := cfg.NQMergeRatio.GetAsFloat(); ratio > 0 && float64(totalNQ+nq)/float64(min(minNQ, nq)) > ratio {
		return false
	}
	maxGap := cfg.MaxDeadlineMergeGap.GetAsDurationByParse()
	if maxGap >= 0 {
		deadline, ok := next.ctx.Deadline()
		owner, has := members[0].request.ctx.Deadline()
		if has != ok || owner.Sub(deadline).Abs() > maxGap {
			return false
		}
	}
	head := members[0]
	hs := head.request.search
	segID := hs.reads.Segments[head.index].Segment.ID()
	if hs.batchTask != head || len(members) == 1 || hs.batchApplied > len(members) {
		hs.batchTask = head
		hs.batchState = execution.NewSegmentClusterBatchState(segID, hs.req, hs.ensureClusterHints())
		hs.batchApplied = 1
	}
	for i := hs.batchApplied; i < len(members); i++ {
		ms := members[i].request.search
		if !hs.batchState.Add(segID, ms.req, ms.ensureClusterHints()) {
			return false
		}
	}
	hs.batchApplied = len(members)
	return hs.batchState.CanAdd(segID, next.search.req, next.search.ensureClusterHints())
}
