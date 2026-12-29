package execution

import (
	"context"
	"strings"

	"github.com/apache/arrow/go/v17/arrow"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// SearchSchedule describes the scan constraints of a prepared logical request.
type SearchSchedule struct {
	Refine   bool
	Separate bool
}

func searchSchedule(nq int64, plan *planpb.PlanNode, info *planpb.QueryInfo) SearchSchedule {
	// Iterator V2 requires NQ=1. Strict grouping changes strategy at NQ=1.
	return SearchSchedule{
		Refine: info.GetSearchTopkRatio() > 0 && info.GetRefineTopkRatio() > 0,
		Separate: info.GetSearchIteratorV2Info() != nil ||
			(nq == 1 && info.GetStrictGroupSize() && info.GetGroupSize() > 1) ||
			len(plan.GetQuerynodeFunctionChains()) > 0,
	}
}

// PreparedViewSearch owns the native plan and placeholders for one logical search.
// Physical NQ batches borrow these inputs without mutating their plans or vectors.
type PreparedViewSearch struct {
	Schedule            SearchSchedule
	fastReduce          bool
	search              *Search
	request             *segcore.SearchRequest
	chains              *preparedQueryNodeFunctionChains
	memberReadUsage     []*internalpb.QueryReadUsage
	collectHitLocations bool
}

func PrepareViewSearch(ctx context.Context, collection *segments.Collection, req *querypb.SearchRequest, selected []segments.Segment, nodeID int64) (*PreparedViewSearch, error) {
	return NewSearch(ctx, collection, req, nodeID).prepareSegmentSearch(selected)
}

// CollectHitLocations preserves the final winning coordinates of this logical search.
func (p *PreparedViewSearch) CollectHitLocations() {
	p.collectHitLocations = true
	p.fastReduce = false
}

func (p *PreparedViewSearch) Release() { p.request.Delete() }

func (p *PreparedViewSearch) attachReadUsage() {
	for i, usage := range p.memberReadUsage {
		p.search.subTaskAt(i).result.SearchReadUsage = usage
	}
}

// SegmentSearchMember identifies the logical input and destination for one
// member of a physical segment scan, in vector concatenation order.
type SegmentSearchMember struct {
	Context context.Context
	Input   *PreparedViewSearch
	Part    *ViewSearchPart
	// This member needs candidate selection across its pinned segments before export.
	DeferExport bool
}

// ScanMergedViewSegment uses a private native request. Other segments of any
// member may be scanning with a different set of vectors at the same time.
// A shared scan/split failure affects every member. After a successful split,
// errors are indexed by member and allocated only if an export fails.
func ScanMergedViewSegment(ctx context.Context, segment segments.Segment, members []SegmentSearchMember) ([]error, error) {
	first := members[0].Input.search
	merged := NewSearch(ctx, first.collection, first.req, first.serverID)
	for _, m := range members[1:] {
		merged.AddMember(m.Input.search)
	}
	if err := merged.combinePlaceHolderGroups(); err != nil {
		return nil, err
	}
	var raw *segments.SearchResult
	var sharedColdRead uint64
	err := members[0].Input.request.WithPlaceholderGroup(merged.placeholderGroup, func(req *segcore.SearchRequest) error {
		results, err := segments.SearchSelectedSegments(ctx, req, []segments.Segment{segment})
		if err != nil {
			return err
		}
		raw = results[0]
		sharedColdRead = segments.ColdReadFeatureBit(raw.GetMetadata().StorageCost.ScannedRemoteBytes)
		return nil
	})
	if err != nil {
		return nil, err
	}
	defer raw.Release()
	slices, err := raw.SplitByNQ(merged.originNqs)
	if err != nil {
		return nil, err
	}
	// Transfer every native result before the first fallible export. Stage
	// ownership protects even a canceled member until this worker finishes.
	for i, m := range members {
		*m.Part = ViewSearchPart{PreparedViewSearch: m.Input, result: slices[i], segment: segment, sharedColdRead: sharedColdRead}
	}
	var memberErrors []error
	for i, m := range members {
		if err := m.Part.finishScan(m.Context, m.DeferExport); err != nil {
			if memberErrors == nil {
				memberErrors = make([]error, len(members))
			}
			memberErrors[i] = err
		}
	}
	return memberErrors, nil
}

// ViewSearchPart owns just the result and frame for one segment.
type ViewSearchPart struct {
	*PreparedViewSearch
	result         *segments.SearchResult
	frame          *chain.DataFrame
	sharedColdRead uint64 // Preserve a physical cold read even if byte apportionment rounded this slice to zero.
	count          int64
	segment        segments.Segment
}

func (p *ViewSearchPart) releaseFrame() {
	if p.frame != nil {
		p.frame.Release()
		p.frame = nil
	}
}

func (p *ViewSearchPart) Release() {
	p.releaseFrame()
	if p.result != nil {
		p.result.Release()
	}
}

func (l0 *preparedL0Rerank) readFieldIDs() []int64 {
	fields := l0.inputPlan.PhysicalFieldIDs()
	// Legacy scorer predicates are already counted by SearchFieldIDs(plan).
	// Public chain filters are compiled here, outside the DataFrame projection.
	if l0.inputPlan != nil {
		for _, op := range l0.chain.Operators {
			if op.Function != nil {
				if scorer, ok := op.Function.Prepared.(*planpb.ScoreFunction); ok {
					fields = append(fields, querymeter.PredicateFieldIDs(scorer.GetFilter())...)
				}
			}
		}
	}
	return fields
}

func (t *Search) prepareSegmentSearch(selected []segments.Segment) (_ *PreparedViewSearch, err error) {
	if err := t.combinePlaceHolderGroups(); err != nil {
		return nil, err
	}
	req, err := t.collection.NewSearchRequest(t.req, t.placeholderGroup)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			req.Delete()
		}
	}()
	t.setTakeForOutputAllowed(req)
	prepared := &PreparedViewSearch{search: t, request: req}
	filterOnly := req.FilterOnly()
	collect := selected != nil && t.req.GetReq().GetCollectSearchReadUsage()
	var plan *planpb.PlanNode
	var info *planpb.QueryInfo
	if !filterOnly || collect {
		blob := t.req.GetReq().GetSerializedExprPlan()
		if collect {
			// Metering needs all predicate references, including repeated fields.
			plan = &planpb.PlanNode{}
			err = proto.Unmarshal(blob, plan)
			info = plan.GetVectorAnns().GetQueryInfo()
		} else {
			plan, info, err = scanSearchPlan(blob, true)
		}
		if err != nil {
			if filterOnly {
				return nil, merr.Wrap(err, "parse search plan for read metering")
			}
			return nil, merr.WrapErrServiceInternalErr(err, "querynode function chain: failed to parse search plan")
		}
	}
	if !filterOnly {
		prepared.chains, err = prepareQueryNodeFunctionChainsFromPlan(plan, t.collection.Schema())
		if err != nil {
			return nil, err
		}
		prepared.Schedule = searchSchedule(t.nq, plan, info)
		// Refinement must stay in a scan/refine slot (possibly a GPU slot).
		// Its prepared candidates cannot go through native PreReduce a second time.
		prepared.fastReduce = !prepared.Schedule.Refine && prepared.chains.l0 == nil && prepared.chains.l1 == nil && !req.Plan().HasGroupBy()
	}
	if collect {
		fields := querymeter.SearchFieldIDs(plan, filterOnly)
		if !filterOnly {
			fields = append(fields, t.req.GetReq().GetSearchReadFieldIds()...)
			if prepared.chains.l0 != nil {
				fields = append(fields, prepared.chains.l0.readFieldIDs()...)
			}
			if prepared.chains.l1 != nil {
				fields = append(fields, prepared.chains.l1.inputPlan.PhysicalFieldIDs()...)
			}
		}
		usage, err := segments.CollectPlannedReadUsage(t.ctx, selected, fields)
		if err != nil {
			return nil, err
		}
		prepared.memberReadUsage = make([]*internalpb.QueryReadUsage, len(t.originNqs))
		for i, nq := range t.originNqs {
			prepared.memberReadUsage[i], err = querymeter.ScaleSearchUsage(usage, nq)
			if err != nil {
				return nil, err
			}
		}
	}
	return prepared, nil
}

func (t *Search) setTakeForOutputAllowed(req *segcore.SearchRequest) {
	req.Plan().SetTakeForOutputAllowed(requestAllowsTakeForOutput(searchTakeForOutputResultCount(t.nq, t.topk, req.Plan().GetGroupSize())))
}

func (p *ViewSearchPart) Scan(ctx context.Context, prepared *PreparedViewSearch, selected []segments.Segment, deferExport bool) error {
	p.segment = selected[0]
	p.PreparedViewSearch = prepared
	results, err := segments.SearchSelectedSegments(ctx, p.request, selected)
	if err != nil {
		return err
	}
	p.result = results[0]
	return p.finishScan(ctx, deferExport)
}

func (p *ViewSearchPart) finishScan(ctx context.Context, deferExport bool) error {
	if deferExport || p.request.FilterOnly() {
		return nil
	}
	if p.fastReduce {
		// Keep the raw native result and its read lease for the reduce worker.
		return ctx.Err()
	}
	var err error
	p.count, err = prepareViewCandidates(ctx, []*ViewSearchPart{p}, segcore.PrepareAll)
	if err != nil {
		return err
	}
	return p.export(ctx)
}

func prepareViewCandidates(ctx context.Context, parts []*ViewSearchPart, phase segcore.SearchPreparePhase) (int64, error) {
	p := parts[0]
	results := make([]*segments.SearchResult, len(parts))
	for i, part := range parts {
		results[i] = part.result
	}
	return segcore.PrepareSearchResultsPhase(ctx, p.request.Plan(), p.request.PlaceholderGroup(), results, p.search.originNqs, p.search.originTopks, phase)
}

func SelectViewRefineCandidates(ctx context.Context, parts []*ViewSearchPart) error {
	count, err := prepareViewCandidates(ctx, parts, segcore.SelectRefineCandidates)
	if err == nil {
		parts[0].count = count
	}
	return err
}

func (p *ViewSearchPart) Refine(ctx context.Context) error {
	if _, err := prepareViewCandidates(ctx, []*ViewSearchPart{p}, segcore.FinishRefineSegment); err != nil {
		return err
	}
	return p.export(ctx)
}

func (p *ViewSearchPart) export(ctx context.Context) error {
	// Segment export and L0 execution use this stage context concurrently.
	local := Search{ctx: ctx, serverID: p.search.serverID}
	var inputs *chain.DataFrameInputPlan
	if p.chains.l0 != nil {
		inputs = p.chains.l0.inputPlan
	}
	results := []*segments.SearchResult{p.result}
	frames, err := local.exportSearchResultsAsArrow(results, p.request.Plan(), inputs)
	if err != nil {
		return err
	}
	err = local.applyL0Rerank(frames, p.chains.l0, []segments.Segment{p.segment}, p.request)
	p.frame = frames[0]
	return err
}

// ViewSearchHits keeps the global output position of each selected offset.
// Each physical segment is read by at most one worker in the fetch phase.
type ViewSearchHits struct {
	parts              []*ViewSearchPart
	outputs            []*schemapb.SearchResultData
	rows               [][]viewHit
	fields             [][]*schemapb.FieldData
	segments           []int
	locations          []*internalpb.SearchHitLocations
	relatedDataSize    int64
	fastStorageCost    *segcore.StorageCost
	hasFastFeatureBits bool
	fastFeatureBits    uint64
	count              int64
	l1                 *viewL1Inputs
}
type viewHit struct {
	member, row int
	offset      int64
}

// ViewFilterResult assembles the segment counts while the scan stage still owns its reads.
func ViewFilterResult(parts []*ViewSearchPart) *internalpb.SearchResults {
	out := &internalpb.SearchResults{
		Status: merr.Success(), CostAggregation: &internalpb.CostAggregation{},
		SealedSegmentIDsSearched: make([]int64, len(parts)), FilterValidCounts: make([]int64, len(parts)),
	}
	var remote int64
	for i, p := range parts {
		out.SealedSegmentIDsSearched[i] = p.segment.ID()
		out.FilterValidCounts[i] = p.result.ValidCount()
		out.FeatureBits |= p.result.ScanFeatureBits() | p.sharedColdRead
		remote += p.result.GetMetadata().StorageCost.ScannedRemoteBytes
		out.CostAggregation.TotalRelatedDataSize += segments.GetSegmentRelatedDataSize(p.segment)
	}
	out.FeatureBits |= segments.ColdReadFeatureBit(remote)
	out.CostAggregation.ServiceTime = parts[0].search.tr.ElapseSpan().Milliseconds()
	if usage := parts[0].memberReadUsage; len(usage) != 0 {
		out.SearchReadUsage = usage[0]
	}
	return out
}

func ReduceViewSearch(ctx context.Context, parts []*ViewSearchPart) (*ViewSearchHits, error) {
	p := parts[0]
	t := p.search
	t.ctx = ctx
	hits := &ViewSearchHits{parts: parts, outputs: make([]*schemapb.SearchResultData, len(t.originNqs)), rows: make([][]viewHit, len(parts)), fields: make([][]*schemapb.FieldData, len(parts))}
	results := make([]*segments.SearchResult, len(parts))
	for i, part := range parts {
		results[i] = part.result
		hits.relatedDataSize += segments.GetSegmentRelatedDataSize(part.segment)
	}
	if p.fastReduce && p.frame == nil {
		if err := hits.reduceFast(results); err != nil {
			return nil, err
		}
		return hits, nil
	}
	frames := make([]*chain.DataFrame, len(parts))
	for i, part := range parts {
		frames[i] = part.frame
		hits.count += part.count
	}
	groupBy := resolveGroupByOptions(frames, results)
	nqOffset := 0
	for i, nq := range t.originNqs {
		// Each logical request reduces its own slice with its requested TopK.
		reduced, err := t.executeGoReduce(frames, t.originTopks[i], groupBy, nqOffset, int(nq))
		if err != nil {
			return nil, err
		}
		if i == len(t.originNqs)-1 {
			// Field fetch and reranking use native results and the reduced frame.
			for _, part := range parts {
				part.releaseFrame()
			}
		}
		nqOffset += int(nq)
		if p.chains.l1 != nil {
			// Search plans with function chains execute independently of NQ batching.
			l1, err := newViewL1Inputs(reduced, p.chains.l1.inputPlan, len(parts))
			if err != nil {
				reduced.DF.Release()
				return nil, err
			}
			hits.l1 = l1
		} else if err := hits.storeOutput(i, reduced); err != nil {
			return nil, err
		}
	}
	return hits, nil
}

func (hits *ViewSearchHits) reduceFast(results []*segments.SearchResult) error {
	p := hits.parts[0]
	t, req := p.search, p.request
	fastReduceTimer := taskFastReduce.Begin()
	reduced, err := segcore.ReduceSearchResultsFast(t.ctx, req.Plan(), req.PlaceholderGroup(), results, t.originNqs, t.originTopks)
	fastReduceTimer.End(err)
	if err != nil {
		return err
	}
	hits.count = reduced.AllSearchCount
	hits.hasFastFeatureBits = true
	hits.fastFeatureBits = reduced.ScanFeatureBits
	// Fetch can still charge storage reads, but cannot change scan features.
	if !reduced.HasTargetEntries {
		cost := reduced.StorageCost
		hits.fastStorageCost = &cost
	}
	var q, row int64
	for i, nq := range t.originNqs {
		if err := t.ctx.Err(); err != nil {
			return err
		}
		topks := reduced.Topks[q : q+nq : q+nq]
		end := row
		for _, k := range topks {
			end += k
		}
		data := &schemapb.SearchResultData{
			NumQueries:     nq,
			TopK:           t.originTopks[i],
			Topks:          topks,
			Scores:         reduced.Scores[row:end:end],
			Ids:            &schemapb.IDs{},
			FieldsData:     []*schemapb.FieldData{},
			AllSearchCount: reduced.AllSearchCount,
		}
		if reduced.IsStringPK {
			data.Ids.IdField = &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: reduced.StrIDs[row:end:end]}}
		} else {
			data.Ids.IdField = &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: reduced.Int64IDs[row:end:end]}}
		}
		if reduced.ElementLevel && row < end {
			data.ElementIndices = &schemapb.LongArray{Data: reduced.ElementIndices[row:end:end]}
		}
		hits.outputs[i] = data
		if reduced.HasTargetEntries {
			for j := row; j < end; j++ {
				hits.addRow(int(reduced.SegIndices[j]), viewHit{member: i, row: int(j - row), offset: reduced.SegOffsets[j]})
			}
			if row == end {
				if err := lateMaterializeOutputFieldsOrdered(t.ctx, results[:1], req.Plan(), nil, nil, data); err != nil {
					return err
				}
			}
		}
		row = end
		q += nq
	}
	return nil
}

func (hits *ViewSearchHits) addRow(segment int, hit viewHit) {
	if len(hits.rows[segment]) == 0 {
		hits.segments = append(hits.segments, segment)
	}
	hits.rows[segment] = append(hits.rows[segment], hit)
}

func (hits *ViewSearchHits) storeOutput(i int, reduced *mergeResult) error {
	p := hits.parts[0]
	t := p.search
	if reduced.DF != nil {
		defer reduced.DF.Release()
	}
	out, err := t.marshalReducedResult(i, reduced, hits.count)
	if err != nil {
		return err
	}
	// Exported string IDs borrow Arrow buffers, but the response outlives this frame.
	ids := out.GetIds().GetStrId().GetData()
	for j, id := range ids {
		ids[j] = strings.Clone(id)
	}
	hits.outputs[i] = out
	if p.collectHitLocations {
		segmentIDs := make([]int64, len(hits.parts))
		for j, part := range hits.parts {
			segmentIDs[j] = part.segment.ID()
		}
		columns, err := searchPlacementColumns(reduced.Sources, segmentIDs, len(out.Scores))
		if err != nil {
			return err
		}
		if hits.locations == nil {
			hits.locations = make([]*internalpb.SearchHitLocations, len(hits.outputs))
		}
		if len(columns.segmentIDs) > 0 {
			hits.locations[i] = &internalpb.SearchHitLocations{SegmentIds: columns.segmentIDs, SegmentOffsets: columns.segmentOffsets}
		}
	}
	if p.request.Plan().HasTargetEntries() {
		row := 0
		for _, perNQ := range reduced.Sources {
			for _, src := range perNQ {
				hits.addRow(src.InputIdx, viewHit{member: i, row: row, offset: src.SegOffset})
				row++
			}
		}
		if row == 0 {
			// No fetch task will visit this member. Use the plan to emit its typed empty columns.
			return lateMaterializeOutputFields(t.ctx, []*segments.SearchResult{p.result}, p.request.Plan(), nil, out)
		}
	}
	return nil
}

type viewL1Inputs struct {
	reduced *mergeResult
	plan    []byte
	offsets [][]int64
	active  []int
	order   queryutil.ArrowSelection
}

func newViewL1Inputs(reduced *mergeResult, plan *chain.DataFrameInputPlan, n int) (*viewL1Inputs, error) {
	l := &viewL1Inputs{reduced: reduced, offsets: make([][]int64, n)}
	if plan == nil || len(plan.Inputs) == 0 {
		return l, nil
	}
	var err error
	l.plan, err = segcore.MarshalFunctionChainInputPlan(plan)
	if err != nil {
		return nil, err
	}
	l.order.Records = make([]arrow.Record, n)
	for _, chunk := range reduced.Sources {
		for _, src := range chunk {
			i := src.InputIdx
			if len(l.offsets[i]) == 0 {
				l.active = append(l.active, i)
			}
			l.order.AppendRow(i, int64(len(l.offsets[i])))
			l.offsets[i] = append(l.offsets[i], src.SegOffset)
		}
	}
	// Native export supplies a typed empty record to a chain on an empty result.
	if len(l.active) == 0 {
		l.active = append(l.active, 0)
	}
	return l, nil
}
func (h *ViewSearchHits) NeedsRerank() bool { return h.l1 != nil }
func (h *ViewSearchHits) L1InputCount() int { return len(h.l1.active) }
func (h *ViewSearchHits) FetchL1Input(ctx context.Context, index int) error {
	l := h.l1
	i := l.active[index]
	p := h.parts[i]
	offsets := l.offsets[i]
	rec, err := fillL1FieldsOrdered(ctx, []*segments.SearchResult{p.result}, p.request.Plan(), l.plan, make([]int32, len(offsets)), offsets)
	l.order.Records[i] = rec
	return err
}

func (h *ViewSearchHits) Release() {
	l := h.l1
	if l == nil {
		return
	}
	h.l1 = nil
	if l.reduced != nil {
		l.reduced.DF.Release()
	}
	for _, rec := range l.order.Records {
		if rec != nil {
			rec.Release()
		}
	}
}

func (h *ViewSearchHits) Rerank(ctx context.Context) error {
	defer h.Release()
	p := h.parts[0]
	l := h.l1
	p.search.ctx = ctx
	out, err := p.search.runL1Rerank(l.reduced, p.chains.l1, func() (*chain.DataFrame, error) {
		return assembleL1Input(defaultAllocator, l.reduced, p.chains.l1.inputPlan, l.order.GatherFetchedRecords)
	})
	if err != nil {
		return err
	}
	if out == l.reduced {
		l.reduced = nil
	}
	return h.storeOutput(0, out)
}

func (h *ViewSearchHits) FetchCount() int { return len(h.segments) }
func (h *ViewSearchHits) Fetch(ctx context.Context, idx int) error {
	i := h.segments[idx]
	p := h.parts[i]
	rows := h.rows[i]
	sources := make([]segmentSource, len(rows))
	for j, r := range rows {
		sources[j].SegOffset = r.offset
	}
	out := &schemapb.SearchResultData{}
	err := lateMaterializeOutputFields(ctx, []*segments.SearchResult{p.result}, p.request.Plan(), [][]segmentSource{sources}, out)
	h.fields[i] = out.FieldsData
	return err
}

// AssembleFields restores the RPC and row order after independent offset reads.
func (h *ViewSearchHits) AssembleFields(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	type source struct {
		seg int
		idx int64
	}
	indices := make([]*typeutil.FieldDataIdxComputer, len(h.fields))
	locations := make([][]source, len(h.outputs))
	for i, out := range h.outputs {
		locations[i] = make([]source, typeutil.GetSizeOfIDs(out.Ids))
	}
	for _, i := range h.segments {
		indices[i] = typeutil.NewFieldDataIdxComputer(h.fields[i])
		for j, r := range h.rows[i] {
			locations[r.member][r.row] = source{seg: i, idx: int64(j)}
		}
	}
	for member, out := range h.outputs {
		for _, src := range locations[member] {
			fields := h.fields[src.seg]
			if len(out.FieldsData) == 0 {
				out.FieldsData = typeutil.PrepareResultFieldData(fields, int64(len(locations[member])))
			}
			// Compute reuses its buffer. Consume this row before advancing the segment.
			typeutil.AppendFieldData(out.FieldsData, fields, src.idx, indices[src.seg].Compute(src.idx)...)
		}
		// Sparse hits can come from segments with different dimensions.
		// The assembled column already tracks the widest selected row.
		for _, field := range out.FieldsData {
			vectors := field.GetVectors()
			if sparse := vectors.GetSparseFloatVector(); sparse != nil {
				vectors.Dim = sparse.Dim
			}
		}
	}
	return nil
}

func (h *ViewSearchHits) Fields(member int) []*schemapb.FieldData {
	return h.outputs[member].GetFieldsData()
}

func (h *ViewSearchHits) Results(ctx context.Context) ([]*internalpb.SearchResults, error) {
	p := h.parts[0]
	t := p.search
	t.ctx = ctx
	for member, out := range h.outputs {
		if err := t.encodeAndAssignReducedResult(member, out, p.request.Plan().GetMetricType(), t.tr, h.relatedDataSize); err != nil {
			return nil, err
		}
	}
	bits := h.fastFeatureBits
	for _, part := range h.parts {
		bits |= part.sharedColdRead
		if !h.hasFastFeatureBits {
			bits |= part.result.ScanFeatureBits()
		}
	}
	if h.fastStorageCost != nil {
		t.attributeStorageCostTotal(*h.fastStorageCost, bits)
	} else {
		results := make([]*segments.SearchResult, len(h.parts))
		for i, part := range h.parts {
			results[i] = part.result
		}
		t.attributeStorageCost(results, bits)
	}
	p.attachReadUsage()
	outputs := make([]*internalpb.SearchResults, len(t.originNqs))
	for i := range outputs {
		outputs[i] = t.subTaskAt(i).SearchResult()
		if h.locations != nil {
			outputs[i].HitLocations = h.locations[i]
		}
	}
	return outputs, nil
}

// placementColumns contains the worker values of $seg_id and $seg_offset in
// flattened winner order.
type placementColumns struct {
	segmentIDs     []int64
	segmentOffsets []int64
}

func searchPlacementColumns(sources [][]segmentSource, segmentIDs []int64, rows int) (placementColumns, error) {
	columns := placementColumns{make([]int64, 0, rows), make([]int64, 0, rows)}
	for _, chunk := range sources {
		for _, src := range chunk {
			if src.InputIdx < 0 || src.InputIdx >= len(segmentIDs) || src.SegOffset < 0 {
				return placementColumns{}, merr.WrapErrServiceInternalMsg("invalid Search hit source")
			}
			columns.segmentIDs = append(columns.segmentIDs, segmentIDs[src.InputIdx])
			columns.segmentOffsets = append(columns.segmentOffsets, src.SegOffset)
		}
	}
	if len(columns.segmentIDs) != rows {
		return placementColumns{}, merr.WrapErrServiceInternalMsg("Search hit source count differs from reduced rows")
	}
	return columns, nil
}
