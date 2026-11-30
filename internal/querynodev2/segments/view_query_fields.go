package segments

import (
	"context"

	"github.com/apache/arrow/go/v17/arrow"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/arrowconv"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// QueryFieldReads partitions the winning offsets by segment, preserving an
// independent mapping from final row position to each segment's result.
type QueryFieldReads struct {
	plan     *segcore.RetrievePlan
	segments []Segment
	groups   [][]OffsetSelection
	active   []int
	results  []*segcorepb.RetrieveResults
	order    queryutil.ArrowSelection

	limit    int64
	useArrow bool
}

func newQueryFieldReads(plan *segcore.RetrievePlan, segs []Segment, merged *MergedResultWithOffsets, arrowMode bool, limit int64) (*QueryFieldReads, error) {
	n := len(segs)
	f := &QueryFieldReads{plan: plan, segments: segs, groups: make([][]OffsetSelection, n), results: make([]*segcorepb.RetrieveResults, n), limit: limit, useArrow: arrowMode}
	f.order.Records = make([]arrow.Record, n)
	for _, row := range merged.Selections {
		i := row.SegmentIndex
		if len(f.groups[i]) == 0 {
			f.active = append(f.active, i)
		}
		f.order.AppendRow(i, int64(len(f.groups[i])))
		row.SegmentIndex = 0
		f.groups[i] = append(f.groups[i], row)
	}
	// A single winner is checked by its native read. For multiple winners
	// retain the aggregate preflight of the original Arrow operator.
	if arrowMode && len(f.active) > 1 {
		native := make([]segcore.CSegment, len(f.active))
		counts := make([]int64, len(f.active))
		for j, i := range f.active {
			seg, _, err := queryScanNativeSegment(segs[i])
			if err != nil {
				return nil, err
			}
			native[j], counts[j] = seg, int64(len(f.groups[i]))
		}
		if err := segcore.CheckRetrieveFieldBudget(plan, native, counts, limit); err != nil {
			return nil, err
		}
	}
	return f, nil
}
func (f *QueryFieldReads) Count() int { return len(f.active) }
func (f *QueryFieldReads) Fetch(ctx context.Context, index int) error {
	i := f.active[index]
	if f.useArrow {
		rec, err := fetchFieldsAsRecord(ctx, f.segments[i:i+1], f.plan, &MergedResultWithOffsets{Selections: f.groups[i]}, f.limit)
		f.order.Records[i] = rec
		return err
	}
	offsets := make([]int64, len(f.groups[i]))
	for j, r := range f.groups[i] {
		offsets[j] = r.Offset
	}
	return doOnSegment(ctx, nil, f.segments[i], func(ctx context.Context, seg Segment) error {
		result, err := seg.RetrieveByOffsets(ctx, &segcore.RetrievePlanWithOffsets{RetrievePlan: f.plan, Offsets: offsets})
		f.results[i] = result
		return err
	})
}

func (f *QueryFieldReads) Release() {
	for _, record := range f.order.Records {
		if record != nil {
			record.Release()
		}
	}
}

func (f *QueryFieldReads) record() (arrow.Record, error) {
	return f.order.GatherFetchedRecords()
}

type QueryOutputPlan struct {
	Fields  *QueryFieldReads
	Finish  func(context.Context) (*segcorepb.RetrieveResults, error)
	release func()
}

func (p *QueryOutputPlan) Release() {
	if p.Fields != nil {
		p.Fields.Release()
	}
	if p.release != nil {
		p.release()
	}
}

// PrepareQueryFields mirrors the two operators of the IgnoreNonPk pipeline.
func PrepareQueryFields(ctx context.Context, req *querypb.QueryRequest, schema *schemapb.CollectionSchema, results []RetrieveSegmentResult, plan *segcore.RetrievePlan) (*QueryOutputPlan, error) {
	raw := make([]*segcorepb.RetrieveResults, len(results))
	var valid []*segcorepb.RetrieveResults
	var segs []Segment
	for i, r := range results {
		raw[i] = r.Result
		if len(r.Result.GetOffset()) != 0 && typeutil.GetSizeOfIDs(r.Result.GetIds()) > 0 {
			valid = append(valid, r.Result)
			segs = append(segs, r.Segment)
		}
	}
	if allSegcoreResultsEmpty(raw) {
		return &QueryOutputPlan{Finish: func(context.Context) (*segcorepb.RetrieveResults, error) { return emptySegcoreResult(req, schema) }}, nil
	}
	merge := NewMergeByPKWithOffsetsOperator(req.GetReq().GetLimit(), reduce.ToReduceType(req.GetReq().GetReduceType()))
	outputs, err := merge.Run(ctx, trace.SpanFromContext(ctx), valid)
	if err != nil {
		return nil, err
	}
	merged := outputs[0].(*MergedResultWithOffsets)
	fields, err := newQueryFieldReads(plan, segs, merged, paramtable.Get().CommonCfg.InterfaceZeroCopyEnabled.GetAsBool(), paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64())
	if err != nil {
		return nil, err
	}
	return &QueryOutputPlan{Fields: fields, Finish: func(ctx context.Context) (*segcorepb.RetrieveResults, error) {
		ret := &segcorepb.RetrieveResults{Ids: merged.IDs, ElementLevel: merged.ElementLevel}
		if fields.Count() > 0 {
			if fields.useArrow {
				rec, err := fields.record()
				if err != nil {
					return nil, err
				}
				defer rec.Release()
				definitions := make(map[int64]*schemapb.FieldSchema)
				for _, f := range typeutil.GetAllFieldSchemas(schema) {
					definitions[f.FieldID] = f
				}
				ret.FieldsData, err = arrowconv.ArrowFieldsToProto(rec, definitions)
				if err != nil {
					return nil, err
				}
				var size int64
				for _, fd := range ret.FieldsData {
					fd.FieldName = ""
					size += int64(proto.Size(fd))
				}
				if size > fields.limit {
					return nil, merr.WrapErrParameterInvalidMsg("query results exceed the maxOutputSize Limit %d", fields.limit)
				}
				if merged.ElementLevel {
					for _, row := range merged.Selections {
						ret.ElementIndices = append(ret.ElementIndices, row.ElementIndices)
					}
				}
			} else if _, err := assembleFetchedFields(fields.results, merged, ret); err != nil {
				return nil, err
			}
		}
		return extractSegcoreResult(queryutil.OpMsg{queryutil.PipelineOutput: ret}, raw, req, schema)
	}}, nil
}
