package segments

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/arrowconv"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ReadSearchHitFields gathers already-selected rows. The caller retains the
// collection and the exact Search read states through Arrow conversion.
func ReadSearchHitFields(ctx context.Context, req *viewpb.ReadHitsOnViewRequest, collection *Collection, selected []Segment) (*internalpb.RetrieveResults, error) {
	if collection == nil || collection.ID() != req.CollectionId || len(selected) != len(req.Segments) || len(selected) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("inconsistent pinned Search hit scope")
	}
	fields := make(map[int64]*schemapb.FieldSchema)
	for _, id := range req.OutputFieldIds {
		field := typeutil.GetField(collection.Schema(), id)
		if field == nil || !collection.loadFields.Contain(id) || fields[id] != nil {
			return nil, merr.WrapErrServiceInternalMsg("invalid Search hit projection field %d", id)
		}
		fields[id] = field
	}
	selections := &MergedResultWithOffsets{}
	for i, group := range req.Segments {
		if selected[i].ID() != group.GetSegmentId() {
			return nil, merr.WrapErrServiceInternalMsg("pinned Search hit segments out of order")
		}
		native, _, err := queryScanNativeSegment(selected[i])
		if err != nil {
			return nil, err
		}
		rows := segcore.PhysicalRowCount(native)
		for _, offset := range group.Offsets {
			if offset < 0 || offset >= rows {
				return nil, merr.WrapErrServiceInternalMsg("Search hit offset %d outside segment %d with %d physical rows", offset, group.SegmentId, rows)
			}
			selections.Selections = append(selections.Selections, OffsetSelection{SegmentIndex: i, Offset: offset})
		}
	}
	projection, err := proto.Marshal(&planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{}}, OutputFieldIds: req.OutputFieldIds, DynamicFields: req.DynamicFields})
	if err != nil {
		return nil, err
	}
	plan, err := segcore.NewRetrievePlan(collection.GetCCollection(), projection, req.Mvcc.GetGrowingTimetick(), 0, 0, 0, 0)
	if err != nil {
		return nil, err
	}
	defer plan.Delete()
	limit := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	rec, err := fetchFieldsAsRecord(ctx, selected, plan, selections, limit)
	if err != nil {
		return nil, err
	}
	defer rec.Release()
	data, err := arrowconv.ArrowFieldsToProto(rec, fields)
	if err != nil {
		return nil, err
	}
	if len(data) != len(fields) || rec.NumRows() != int64(len(selections.Selections)) {
		return nil, merr.WrapErrServiceInternalMsg("incomplete Search hit projection")
	}
	result := &internalpb.RetrieveResults{Status: merr.Success(), FieldsData: data, AllRetrieveCount: rec.NumRows()}
	if int64(proto.Size(result)) > limit {
		return nil, merr.WrapErrParameterInvalidMsg("Search hit materialization exceeds the maxOutputSize limit %d", limit)
	}
	return result, nil
}
