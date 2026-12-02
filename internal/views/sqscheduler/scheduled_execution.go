package sqscheduler

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/shallowcopy"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type scheduledSearch struct {
	nqMembership
	reads       *PinnedSegments
	candidate   SearchCandidates
	localRefine bool
	req         *querypb.SearchRequest
	mvcc        *viewpb.QueryPlanMVCC
	compat      *nqSignature
}

func newStageRequest(ctx context.Context, op string, count int) *stageRequest {
	r := &stageRequest{ctx: ctx, op: op, entries: make([]*stageTask, count)}
	for i := range r.entries {
		r.entries[i] = &stageTask{request: r, index: i}
	}
	return r
}

// Inspect the plan once for both execution and optional NQ batching. Invalid
// plans still reach the normal search path so it reports their original error.
func (s *scheduledSearch) prepare(schema *schemapb.CollectionSchema) {
	req := s.req
	var plan planpb.PlanNode
	err := proto.Unmarshal(req.Req.SerializedExprPlan, &plan)
	info := plan.GetVectorAnns().GetQueryInfo()
	s.localRefine = !req.GetFilterOnly() && info.GetSearchTopkRatio() > 0 && info.GetRefineTopkRatio() > 0
	if err == nil && req.Req.Nq < paramtable.Get().QueryNodeCfg.MaxGroupNQ.GetAsInt64() {
		s.compat = makeNQSignature(batchSignature(req, schema, &plan), s.mvcc)
	}
}

// batchSignature accepts the ordinary single-placeholder float ANN layout.
// Validate each member separately so malformed vectors fail their own request.
// All other fields, including newly added protobuf fields, compare exactly.
func batchSignature(req *querypb.SearchRequest, schema *schemapb.CollectionSchema, plan *planpb.PlanNode) *querypb.SearchRequest {
	in := req.GetReq()
	if len(req.GetDmlChannels()) == 0 || req.GetFilterOnly() || in.GetIsAdvanced() || in.GetIsIterator() || len(in.GetSubReqs()) != 0 ||
		in.GetGroupByFieldId() > 0 || len(in.GetGroupByFieldIds()) != 0 || in.GetNq() <= 0 || in.GetTopk() <= 0 {
		return nil
	}
	if len(plan.GetQuerynodeFunctionChains()) > 0 || len(plan.GetScorers()) > 0 {
		return nil
	}
	ann := plan.GetVectorAnns()
	info := ann.GetQueryInfo()
	if ann == nil || ann.GetVectorType() != planpb.VectorType_FloatVector || info.GetTopk() != in.Topk ||
		info.GetSearchIteratorV2Info() != nil || info.GetGroupByFieldId() > 0 || len(info.GetGroupByFieldIds()) > 0 {
		return nil
	}
	var group commonpb.PlaceholderGroup
	if proto.Unmarshal(in.PlaceholderGroup, &group) != nil || len(group.Placeholders) != 1 || len(group.ProtoReflect().GetUnknown()) != 0 {
		return nil
	}
	p := group.Placeholders[0]
	if p.GetTag() != ann.GetPlaceholderTag() || p.GetElementLevel() || p.GetType() != commonpb.PlaceholderType_FloatVector ||
		int64(len(p.GetValues())) != in.Nq || len(p.ProtoReflect().GetUnknown()) != 0 {
		return nil
	}
	for _, field := range schema.GetFields() {
		if field.GetFieldID() != ann.GetFieldId() || field.GetDataType() != schemapb.DataType_FloatVector {
			continue
		}
		dim, err := typeutil.GetDim(field)
		if err != nil || dim <= 0 {
			return nil
		}
		for _, value := range p.Values {
			if int64(len(value)) != dim*4 {
				return nil
			}
		}
		// Normalize only private message headers. Plan and segment data stay read-only.
		sig := shallowcopy.Message(req)
		sig.SegmentIDs = nil
		sig.Req = shallowcopy.Message(in)
		sig.Req.PlaceholderGroup = nil
		if base := in.GetBase(); base != nil {
			sig.Req.Base = shallowcopy.Message(base)
			sig.Req.Base.MsgID, sig.Req.Base.Timestamp = 0, 0
		}
		sig.Req.ReqID, sig.Req.TimeoutTimestamp, sig.Req.Nq = 0, 0, 0
		return sig
	}
	return nil
}

func canBatch(members []*stageTask, next *stageRequest, totalNQ, minNQ int64) bool {
	cfg := &paramtable.Get().QueryNodeCfg
	nq := next.search.req.GetReq().GetNq()
	if nq > cfg.MaxGroupNQ.GetAsInt64()-totalNQ {
		return false
	}
	if ratio := cfg.NQMergeRatio.GetAsFloat(); ratio > 0 && float64(totalNQ+nq)/float64(min(minNQ, nq)) > ratio {
		return false
	}
	maxGap := cfg.MaxDeadlineMergeGap.GetAsDurationByParse()
	if maxGap >= 0 {
		deadline, ok := next.ctx.Deadline()
		for _, m := range members {
			d, has := m.request.ctx.Deadline()
			if has != ok || d.Sub(deadline).Abs() > maxGap {
				return false
			}
		}
	}
	return true
}
