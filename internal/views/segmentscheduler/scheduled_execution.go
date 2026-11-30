package segmentscheduler

import (
	"context"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/querynodev2/tasks"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// SearchPin identifies an exact read state and retains it if this request represents a batch.
// Its zero value schedules the segment individually.
type SearchPin struct {
	identity any
	borrow   func() func()
}

func NewSearchPin[K comparable](identity K, borrow func() func()) SearchPin {
	return SearchPin{identity: identity, borrow: borrow}
}

type scheduledSearch struct {
	collection *segments.Collection
	selected   []segments.Segment
	req        *querypb.SearchRequest
	mvcc       *viewpb.QueryPlanMVCC
	compat     *querypb.SearchRequest
}

func newSQRequest(ctx context.Context, op string, count int) *sqRequest {
	r := &sqRequest{ctx: ctx, op: op, enqueued: time.Now(), entries: make([]*SegmentSQTask, count)}
	for i := range r.entries {
		r.entries[i] = &SegmentSQTask{request: r, index: i}
	}
	return r
}

// Search expects selected and the request's segment IDs in the same canonical order.
func (s *SegmentSQScheduler) Search(ctx context.Context, collection *segments.Collection, selected []segments.Segment, req *querypb.SearchRequest, mvcc *viewpb.QueryPlanMVCC, pin func(int) SearchPin) (*internalpb.SearchResults, error) {
	r := newSQRequest(ctx, "search", len(selected))
	r.gpu = collection.IsGpuIndex()
	r.search = &scheduledSearch{collection: collection, selected: selected, req: req, mvcc: mvcc}
	if req.GetReq().GetNq() < paramtable.Get().QueryNodeCfg.MaxGroupNQ.GetAsInt64() {
		r.search.compat = batchSignature(req, collection.Schema())
		if r.search.compat != nil {
			for i := range selected {
				r.entries[i].SearchPin = pin(i)
			}
		}
	}
	if err := s.enqueue(r); err != nil {
		return nil, err
	}
	return r.result, nil
}

func (s *SegmentSQScheduler) Query(ctx context.Context, collection *segments.Collection, selected []segments.Segment, req *querypb.QueryRequest) (*internalpb.RetrieveResults, error) {
	r := newSQRequest(ctx, "query", len(selected))
	var result *internalpb.RetrieveResults
	r.run = func(ctx context.Context, dispatch segments.SegmentDispatch) error {
		task := tasks.NewQueryTask(ctx, collection, nil, req)
		if err := task.PreExecute(); err != nil {
			return err
		}
		if err := task.ExecuteScheduledSegments(selected, dispatch); err != nil {
			return err
		}
		result = task.Result()
		return nil
	}
	if err := s.enqueue(r); err != nil {
		return nil, err
	}
	return result, nil
}

// batchSignature accepts the ordinary single-placeholder float ANN layout.
// Validate each member separately so malformed vectors fail their own request.
// All other fields, including newly added protobuf fields, compare exactly.
func batchSignature(req *querypb.SearchRequest, schema *schemapb.CollectionSchema) *querypb.SearchRequest {
	in := req.GetReq()
	if len(req.GetDmlChannels()) == 0 || req.GetFilterOnly() || in.GetIsAdvanced() || in.GetIsIterator() || len(in.GetSubReqs()) != 0 ||
		in.GetGroupByFieldId() > 0 || len(in.GetGroupByFieldIds()) != 0 || in.GetNq() <= 0 || in.GetTopk() <= 0 {
		return nil
	}
	var plan planpb.PlanNode
	if proto.Unmarshal(in.GetSerializedExprPlan(), &plan) != nil || len(plan.GetQuerynodeFunctionChains()) > 0 || len(plan.GetScorers()) > 0 {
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
		// req is a private clone. Omit vectors before cloning the signature.
		blob := in.PlaceholderGroup
		in.PlaceholderGroup = nil
		sig := proto.CloneOf(req)
		in.PlaceholderGroup = blob
		if base := sig.Req.GetBase(); base != nil {
			base.MsgID, base.Timestamp = 0, 0
		}
		sig.Req.ReqID, sig.Req.TimeoutTimestamp, sig.Req.Nq = 0, 0, 0
		return sig
	}
	return nil
}

func canBatch(members []*sqRequest, next *sqRequest, totalNQ, minNQ int64) bool {
	owner := members[0]
	if next.search == nil || next.search.compat == nil || len(owner.entries) != len(next.entries) {
		return false
	}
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
			d, has := m.ctx.Deadline()
			if has != ok || d.Sub(deadline).Abs() > maxGap {
				return false
			}
		}
	}
	for i, task := range owner.entries {
		if task.identity == nil || task.identity != next.entries[i].identity {
			return false
		}
	}
	return proto.Equal(owner.search.mvcc, next.search.mvcc) && proto.Equal(owner.search.compat, next.search.compat)
}

func (s *SegmentSQScheduler) runSearch(g *executionGroup) error {
	owner := g.members[0].search
	groupTasks := make([]*tasks.SearchTask, len(g.members))
	var nq int64
	for i, member := range g.members {
		req := member.search.req
		groupTasks[i] = tasks.NewSearchTask(g.ctx, owner.collection, nil, req, s.nodeID())
		nq += req.GetReq().GetNq()
		if i > 0 && !groupTasks[0].Merge(groupTasks[i]) {
			if err := context.Cause(g.ctx); err != nil {
				return err
			}
			return merr.WrapErrServiceInternalMsg("incompatible QueryView search batch")
		}
	}
	s.metrics.SearchGroupSize.WithLabelValues(s.nodeLabel()).Observe(float64(len(groupTasks)))
	s.metrics.SearchGroupNQ.WithLabelValues(s.nodeLabel()).Observe(float64(nq))
	if err := groupTasks[0].ExecuteScheduledSegments(owner.selected, g.scan); err != nil {
		return err
	}
	for i, task := range groupTasks {
		g.members[i].result = task.SearchResult()
	}
	return nil
}
