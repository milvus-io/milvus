package viewquery

import (
	"context"
	"sort"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/querynodev2/tasks"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ SegmentTaskExecutor = (*SegmentSQScheduler)(nil)

type scheduledSearch struct {
	collection *segments.Collection
	selected   []segments.Segment
	handles    []qnview.SealedSegmentHandle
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

func (s *SegmentSQScheduler) Search(ctx context.Context, selection []qnview.QNSearchSegmentTask) (*internalpb.SearchResults, error) {
	// Provider bindings come from a map. Canonicalize the private adapter copy
	// so every physical segment has the same position in compatible requests.
	r := newSQRequest(ctx, "search", len(selection))
	sort.Slice(selection, func(i, j int) bool { return selection[i].Handle.ID() < selection[j].Handle.ID() })
	collection, selected, handles, err := searchExecutionScope(selection)
	if err != nil {
		return nil, err
	}
	first := selection[0]
	req := buildQNSearchRequest(first.Request, first.MVCC, handles)
	req.FilterOnly = first.Options.GetFilterOnly()
	req.EnableExprCache = first.Options.GetEnableExprCache()

	r.gpu = collection.IsGpuIndex()
	r.search = &scheduledSearch{collection: collection, selected: selected, handles: handles, req: req, mvcc: first.MVCC}
	if req.GetReq().GetNq() < paramtable.Get().QueryNodeCfg.MaxGroupNQ.GetAsInt64() {
		r.search.compat = batchSignature(req, collection.Schema())
		if r.search.compat != nil {
			for i, h := range handles {
				r.entries[i].readID = qnview.SearchReadIdentity(h)
			}
		}
	}
	if err := s.enqueue(r); err != nil {
		return nil, err
	}
	return r.result, nil
}

func (s *SegmentSQScheduler) Query(ctx context.Context, selection []qnview.QNQuerySegmentTask) (*internalpb.RetrieveResults, error) {
	r := newSQRequest(ctx, "query", len(selection))
	collection, selected, handles, err := queryExecutionScope(selection)
	if err != nil {
		return nil, err
	}
	req := buildQNQueryRequest(selection[0].Request, selection[0].MVCC, handles)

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
	if req.GetFilterOnly() || in.GetIsAdvanced() || in.GetIsIterator() || len(in.GetSubReqs()) != 0 ||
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
		if task.readID == (qnview.SegmentReadIdentity{}) || task.readID != next.entries[i].readID {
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
	metrics.QueryNodeSearchGroupSize.WithLabelValues(s.nodeLabel()).Observe(float64(len(groupTasks)))
	metrics.QueryNodeSearchGroupNQ.WithLabelValues(s.nodeLabel()).Observe(float64(nq))
	if err := groupTasks[0].ExecuteScheduledSegments(owner.selected, g.scan); err != nil {
		return err
	}
	for i, task := range groupTasks {
		g.members[i].result = task.SearchResult()
	}
	return nil
}
