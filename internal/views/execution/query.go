package execution

import (
	"context"
	"strconv"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/explain"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/materialize"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

// Query owns the retrieve plan inputs and the assembled worker result.
type Query struct {
	ctx               context.Context
	req               *querypb.QueryRequest
	collection        *segments.Collection
	plan              *planpb.PlanNode
	queryChain        *chain.QueryChainPlan
	readUsage         *internalpb.QueryReadUsage
	tr                *timerecord.TimeRecorder
	result            *internalpb.RetrieveResults
	materialize       bool
	materializeResult *internalpb.MaterializeResults
}

func NewQuery(ctx context.Context, collection *segments.Collection, req *querypb.QueryRequest, materialize bool) *Query {
	return &Query{
		ctx:         ctx,
		collection:  collection,
		req:         req,
		plan:        &planpb.PlanNode{},
		materialize: materialize,
		tr:          timerecord.NewTimeRecorderWithTrace(ctx, "queryTask"),
	}
}

func (t *Query) Username() string {
	return t.req.Req.GetUsername()
}

func (t *Query) Context() context.Context {
	return t.ctx
}

// Prepare records the queue interval and prepares the request plan once.
func (t *Query) Prepare() error {
	// Update task wait time metric before execute
	nodeID := strconv.FormatInt(paramtable.GetNodeID(), 10)
	inQueueDuration := t.tr.ElapseSpan()
	inQueueDurationMS := inQueueDuration.Seconds() * 1000

	// Update in queue metric for prometheus.
	queryLabel := contextutil.GetQueryLabel(t.ctx)
	metrics.QueryNodeSQLatencyInQueue.WithLabelValues(
		nodeID,
		queryLabel,
		t.collection.GetDBName(),
		t.collection.GetResourceGroup(), // TODO: resource group and db name may be removed at runtime.
		// should be refactor into metricsutil.observer in the future.
	).Observe(inQueueDurationMS)

	username := t.Username()
	metrics.QueryNodeSQPerUserLatencyInQueue.WithLabelValues(
		nodeID,
		queryLabel,
		username,
	).
		Observe(inQueueDurationMS)

	// Unmarshal the origin plan
	if err := proto.Unmarshal(t.req.Req.GetSerializedExprPlan(), t.plan); err != nil {
		return err
	}

	var err error
	t.queryChain, err = chain.PrepareQueryPlanChainExecution(t.plan, t.collection.Schema(), t.req.GetReq().GetIsIterator())
	if err != nil {
		return err
	}
	// A query chain replies with candidate rows and computed columns, which
	// a Materialize batch does not carry; the proxy falls back to Query.
	if t.materialize && t.queryChain != nil {
		return merr.Wrap(merr.ErrServiceUnimplemented, "materialize: query function chains are not supported")
	}
	return nil
}

func (t *Query) Execute(manager *segments.Manager, selected []segments.Segment) error {
	tr := timerecord.NewTimeRecorderWithTrace(t.ctx, "QueryTask")

	retrievePlan, err := t.prepareRetrieve()
	if err != nil {
		return err
	}
	defer retrievePlan.Delete()
	t.readUsage, err = t.collectReadUsage(selected)
	if err != nil {
		return err
	}
	var results []segments.RetrieveSegmentResult
	var pinnedSegments []segments.Segment
	// A materialize task's segments take the Arrow path, its reply's format.
	var opts []segments.RetrieveOption
	if t.materialize {
		opts = append(opts, segments.WithArrowTransport())
	}
	if selected != nil {
		results, err = segments.RetrieveSelectedSegments(t.ctx, retrievePlan, t.req, selected, opts...)
	} else {
		results, pinnedSegments, err = segments.Retrieve(t.ctx, manager, retrievePlan, t.req, opts...)
		defer manager.Segment.Unpin(pinnedSegments)
	}
	// The Arrow transport hands back records that MaterializeArrowSelection
	// reads below -- the reduce only records which rows won. They are
	// owned here, not by the pipeline, and must be released on every path --
	// including the error returns below, hence a defer rather than an explicit
	// release after the reduce.
	defer segments.ReleaseRecords(results)

	if err != nil {
		return err
	}

	return t.reduceRetrieved(manager, results, retrievePlan, tr)
}

func (t *Query) collectReadUsage(selected []segments.Segment) (*internalpb.QueryReadUsage, error) {
	if selected == nil || !t.req.GetReq().GetCollectQueryReadUsage() {
		return nil, nil
	}
	fields := append(querymeter.QueryFieldIDs(t.plan), t.req.GetReq().GetQueryReadFieldIds()...)
	if t.queryChain != nil {
		fields = append(fields, t.queryChain.InputPlan.Inputs[0].SourceFieldID)
	}
	return segments.CollectPlannedReadUsage(t.ctx, selected, fields)
}

func (t *Query) prepareRetrieve() (*segcore.RetrievePlan, error) {
	retrievePlan, err := t.collection.NewRetrievePlan(t.req)
	if err != nil {
		return nil, err
	}

	if t.queryChain != nil {
		if err = retrievePlan.EnableCandidateMode(); err != nil {
			retrievePlan.Delete()
			return nil, err
		}
	}
	takeAllowed := RetrieveTakeForOutputAllowed(t.req.GetReq(), t.plan)
	retrievePlan.SetTakeForOutputAllowed(takeAllowed)

	return retrievePlan, nil
}

func (t *Query) reduceRetrieved(manager *segments.Manager, results []segments.RetrieveSegmentResult, retrievePlan *segcore.RetrievePlan, tr *timerecord.TimeRecorder) error {
	var err error
	beforeReduce := time.Now()

	reduceResults := make([]*segcorepb.RetrieveResults, 0, len(results))
	querySegments := make([]segments.Segment, 0, len(results))
	// arrowRecords stays positionally aligned with reduceResults; the reduce
	// addresses rows by index into it.
	arrowRecords := make([]arrow.Record, 0, len(results))
	hasArrow := false
	for _, result := range results {
		reduceResults = append(reduceResults, result.Result)
		querySegments = append(querySegments, result.Segment)
		arrowRecords = append(arrowRecords, result.Record)
		if result.Record != nil {
			hasArrow = true
		}
	}
	if !hasArrow {
		// All-nil would make the reduce think Arrow is in play and produce an
		// empty gather; nil means "protobuf path" unambiguously.
		arrowRecords = nil
	}
	var reducedResult *segcorepb.RetrieveResults
	var arrowSelection *queryutil.ArrowSelection
	if t.queryChain != nil {
		reducedResult, err = segments.RunQueryScanPipeline(t.ctx, t.req, t.collection.Schema(), t.queryChain, results, retrievePlan)
	} else {
		reducedResult, arrowSelection, err = segments.RunQNQueryPipeline(
			t.ctx, t.req, t.collection.Schema(), t.plan,
			reduceResults, arrowRecords, querySegments, manager, retrievePlan,
		)
	}

	metrics.QueryNodeReduceLatency.WithLabelValues(
		paramtable.GetStringNodeID(),
		contextutil.GetQueryLabel(t.ctx),
		metrics.ReduceSegments,
		metrics.BatchReduce,
	).Observe(float64(time.Since(beforeReduce).Microseconds()) / 1000.0)
	if err != nil {
		return err
	}

	return t.finishRetrieve(reducedResult, arrowSelection, results, querySegments, retrievePlan, tr)
}

func (t *Query) finishRetrieve(reducedResult *segcorepb.RetrieveResults, arrowSelection *queryutil.ArrowSelection, results []segments.RetrieveSegmentResult, querySegments []segments.Segment, retrievePlan *segcore.RetrievePlan, tr *timerecord.TimeRecorder) error {
	relatedDataSize := lo.Reduce(querySegments, func(acc int64, seg segments.Segment, _ int) int64 {
		return acc + segments.GetSegmentRelatedDataSize(seg)
	}, 0)
	cost := &internalpb.CostAggregation{TotalRelatedDataSize: relatedDataSize, QueryReadUsage: t.readUsage}

	if t.materialize {
		// ServiceTime covers building the batch, mirroring the Query path
		// which covers MaterializeArrowSelection.
		if err := t.buildMaterializeResult(reducedResult, arrowSelection, cost); err != nil {
			return err
		}
		t.materializeResult.Header.FeatureBits = retrievePlan.FeatureBits() | segments.ColdReadFeatureBit(reducedResult.GetScannedRemoteBytes())
		cost.ServiceTime = tr.ElapseSpan().Milliseconds()
		return nil
	}

	// Materialize the Arrow path's chosen rows into FieldsData. This is the
	// response's own format, so it ends the Arrow representation here, at the
	// RPC boundary, exactly where the records are still alive -- the deferred
	// ReleaseRecords above has not run yet. No-op on the protobuf path.
	if err := queryutil.MaterializeArrowSelection(reducedResult, arrowSelection, t.collection.Schema()); err != nil {
		return err
	}
	cost.ServiceTime = tr.ElapseSpan().Milliseconds()

	var explainNode *explainpb.ExecutionExplain
	if level := retrievePlan.ExplainLevel(); level != planpb.ExplainLevel_ExplainLevelNone {
		explainNode = queryNodeExplain(t.ctx, results, level)
	}

	t.result = &internalpb.RetrieveResults{
		Base: &commonpb.MsgBase{
			SourceID: paramtable.GetNodeID(),
		},
		Status:             merr.Success(),
		Explain:            explainNode,
		ComputedResults:    reducedResult.GetComputedResults(),
		Ids:                reducedResult.Ids,
		FieldsData:         reducedResult.FieldsData,
		CostAggregation:    cost,
		AllRetrieveCount:   reducedResult.GetAllRetrieveCount(),
		HasMoreResult:      reducedResult.HasMoreResult,
		ScannedRemoteBytes: reducedResult.GetScannedRemoteBytes(),
		ScannedTotalBytes:  reducedResult.GetScannedTotalBytes(),
		ElementLevel:       reducedResult.GetElementLevel(),
		ElementIndices:     convertSegcoreElementIndicesToInternal(reducedResult.GetElementIndices()),
		FeatureBits:        retrievePlan.FeatureBits() | segments.ColdReadFeatureBit(reducedResult.GetScannedRemoteBytes()),
	}
	return nil
}

// buildMaterializeResult writes the reduce output as one Arrow IPC batch. It
// runs while the selection's records are alive (before the deferred
// ReleaseRecords in execute).
func (t *Query) buildMaterializeResult(reduced *segcorepb.RetrieveResults, sel *queryutil.ArrowSelection, cost *internalpb.CostAggregation) error {
	header := &internalpb.MaterializeHeader{
		Status:             merr.Success(),
		SourceId:           paramtable.GetNodeID(),
		AllRetrieveCount:   reduced.GetAllRetrieveCount(),
		ScannedRemoteBytes: reduced.GetScannedRemoteBytes(),
		ScannedTotalBytes:  reduced.GetScannedTotalBytes(),
		CostAggregation:    cost,
	}
	t.materializeResult = &internalpb.MaterializeResults{Header: header}
	enc, err := materialize.Encode(reduced, sel)
	if err != nil || enc.Entry == nil {
		return err
	}
	// The caller names a schema it already holds; send the bytes only when
	// this batch's schema is a different one. Zero means "none named".
	header.SchemaFingerprint = materialize.SchemaFingerprint(enc.SchemaMsg)
	if want := t.req.GetMaterializeSchemaFingerprint(); want == 0 || want != header.SchemaFingerprint {
		header.BodySchema = enc.SchemaMsg
	}
	header.BodyRawSize = enc.RawSize
	header.ResultSize = enc.ResultSize
	t.materializeResult.Body = [][]byte{enc.Entry}
	return nil
}

func (t *Query) Result() *internalpb.RetrieveResults {
	return t.result
}

func (t *Query) MaterializeResult() *internalpb.MaterializeResults {
	return t.materializeResult
}

// queryNodeExplain merges per-segment execution explain payloads into a single
// worker-level ExplainSegmentGroup. It is nil when no segment recorded anything.
func queryNodeExplain(
	ctx context.Context,
	results []segments.RetrieveSegmentResult,
	level planpb.ExplainLevel,
) *explainpb.ExecutionExplain {
	var rawSegments []*explainpb.ExecutionExplain
	for _, result := range results {
		blob := result.Result.GetExplain()
		if len(blob) == 0 {
			continue
		}
		node := &explainpb.ExecutionExplain{}
		if err := proto.Unmarshal(blob, node); err != nil {
			var segID int64
			if result.Segment != nil {
				segID = result.Segment.ID()
			}
			mlog.Warn(ctx, "failed to decode segment execution explain", mlog.Int64("segmentID", segID), mlog.Err(err))
			continue
		}
		if level == planpb.ExplainLevel_ExplainLevelDetail {
			if g := node.GetGroup(); g != nil {
				var segID int64
				if result.Segment != nil {
					segID = result.Segment.ID()
				}
				g.SegmentStats = []*explainpb.ExplainSegmentStats{{
					SegmentId: segID,
					RowsTotal: g.GetRowsTotal(),
					IsGrowing: g.GetGrowingSegments() > 0,
					Operators: append([]*explainpb.ExplainOpStats(nil), g.GetOperators()...),
					Hints:     append([]*explainpb.ExplainHintStats(nil), g.GetHints()...),
				}}
			}
		}
		rawSegments = append(rawSegments, node)
	}
	return explain.Merge(rawSegments...)
}

// convertSegcoreElementIndicesToInternal converts segcorepb.ElementIndices to internalpb.ElementIndices
func convertSegcoreElementIndicesToInternal(src []*segcorepb.ElementIndices) []*internalpb.ElementIndices {
	if src == nil {
		return nil
	}
	dst := make([]*internalpb.ElementIndices, len(src))
	for i, s := range src {
		if s != nil {
			dst[i] = &internalpb.ElementIndices{Indices: s.GetIndices()}
		}
	}
	return dst
}
