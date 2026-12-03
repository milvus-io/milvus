package materializedview

import (
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/materializedviewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func Bind(info *etcdpb.MaterializedViewInfo, source *schemapb.CollectionSchema) (*materializedviewpb.ShardState, error) {
	meta := info.GetMeta()
	binding := meta.GetSourceBinding()
	q := info.GetQueryDefinition()
	if binding.GetSourceCollectionId() == 0 || source == nil || q == nil || meta.GetPartitioning().GetInheritSource() == nil {
		return nil, merr.WrapErrParameterInvalidMsg("incomplete materialized view definition")
	}
	helper, err := typeutil.CreateSchemaHelper(source)
	if err != nil {
		return nil, err
	}
	for _, field := range source.GetFields() {
		if field.GetIsPartitionKey() {
			return nil, merr.WrapErrParameterInvalidMsg("partition key collections cannot source a materialized view")
		}
	}
	boundSchema := &schemapb.CollectionSchema{Name: source.Name}
	for name, id := range binding.GetSourceFieldIds() {
		f, err := helper.GetFieldFromID(id)
		if err != nil {
			return nil, merr.WrapErrParameterInvalidMsg("source field %s no longer binds to %d", name, id)
		}
		if common.IsSystemField(id) || f.IsDynamic {
			return nil, merr.WrapErrParameterInvalidMsg("cannot bind internal source field %s", name)
		}
		// The persisted DSL uses the names in effect at creation. A source rename
		// preserves the binding even if another field later reuses that name.
		if f.Name != name {
			f = proto.CloneOf(f)
			f.Name = name
		}
		boundSchema.Fields = append(boundSchema.Fields, f)
	}
	targetSchema := info.GetSchema()
	if (typeutil.GetField(targetSchema, common.RowIDField) == nil) != (typeutil.GetField(targetSchema, common.TimeStampField) == nil) {
		return nil, merr.WrapErrParameterInvalidMsg("materialized view schema must include both system columns or neither")
	}
	state := &materializedviewpb.ShardState{SourceCollectionId: binding.SourceCollectionId, Partitioning: meta.Partitioning}
	if q.Filter != "" {
		bound, err := typeutil.CreateSchemaHelper(boundSchema)
		if err != nil {
			return nil, err
		}
		state.Predicate, err = planparserv2.ParseExpr(bound, q.Filter, nil)
		if err != nil {
			return nil, err
		}
	}
	for _, name := range q.OutputFields {
		id, ok := binding.SourceFieldIds[name]
		if !ok {
			return nil, merr.WrapErrParameterInvalidMsg("missing source field binding for %s", name)
		}
		state.ProjectedSourceFieldIds = append(state.ProjectedSourceFieldIds, id)
	}
	projection, err := NewProjection(state, info.GetSchema())
	if err != nil {
		return nil, err
	}
	pk, err := helper.GetPrimaryKeyField()
	if err != nil {
		return nil, err
	}
	seen := make(map[int64]bool, len(projection.fields))
	targetIDs := make(map[int64]bool, len(projection.fields))
	for i, target := range projection.fields {
		id := state.ProjectedSourceFieldIds[i]
		field, err := helper.GetFieldFromID(id)
		if err != nil {
			return nil, err
		}
		if seen[id] || targetIDs[target.FieldID] || target.Name != q.OutputFields[i] || !AcceptsSourceField(target, field) {
			return nil, merr.WrapErrParameterInvalidMsg("incompatible materialized view projection for source field %s", field.Name)
		}
		seen[id] = true
		targetIDs[target.FieldID] = true
	}
	if !seen[pk.FieldID] {
		return nil, merr.WrapErrParameterInvalidMsg("materialized view must retain the primary key %s", pk.Name)
	}
	return state, nil
}

// AcceptsSourceField checks that a source column can still supply the persisted target column.
func AcceptsSourceField(target, source *schemapb.FieldSchema) bool {
	return target.DataType == source.DataType && target.ElementType == source.ElementType &&
		target.IsPrimaryKey == source.IsPrimaryKey && (target.Nullable || !source.Nullable) &&
		common.KeyValuePairs(target.TypeParams).Equal(source.TypeParams)
}

type Projection struct {
	fields       []*schemapb.FieldSchema
	sourceIDs    []int64
	sourceSchema schemapb.CollectionSchema
	match        evaluator
	pkIndex      int
}

func NewProjection(state *materializedviewpb.ShardState, target *schemapb.CollectionSchema) (*Projection, error) {
	match, err := compilePredicate(state.GetPredicate())
	if err != nil {
		return nil, err
	}
	p := &Projection{match: match, sourceIDs: state.GetProjectedSourceFieldIds()}
	for _, f := range target.GetFields() {
		if !common.IsSystemField(f.FieldID) {
			p.fields = append(p.fields, f)
		}
	}
	if len(p.fields) == 0 || len(p.fields) != len(p.sourceIDs) {
		return nil, merr.WrapErrParameterInvalidMsg("materialized view projection does not match target schema")
	}
	for i, f := range p.fields {
		if f.IsPrimaryKey {
			p.pkIndex = i
		}
		source := proto.CloneOf(f)
		source.FieldID = p.sourceIDs[i]
		p.sourceSchema.Fields = append(p.sourceSchema.Fields, source)
	}
	return p, nil
}

// Rows computes row membership on the complete input, including filter-only columns.
func inputColumns(in *msgpb.InsertRequest) columns {
	byID := make(columns, len(in.FieldsData))
	for _, f := range in.FieldsData {
		byID[f.FieldId] = f
	}
	return byID
}

func (p *Projection) matchingRows(byID columns, count uint64) []int {
	var rows []int
	for i := 0; i < int(count); i++ {
		if p.match(byID, i) == yes {
			rows = append(rows, i)
		}
	}
	return rows
}

// projectedFields borrows columns from the shared, immutable source body.
func (p *Projection) projectedFields(byID columns) ([]*schemapb.FieldData, error) {
	fields := make([]*schemapb.FieldData, len(p.fields))
	for i, id := range p.sourceIDs {
		fields[i] = byID[id]
		if fields[i] == nil {
			return nil, merr.WrapErrServiceInternalMsg("source insert is missing materialized view input %d", id)
		}
	}
	return fields, nil
}

func (p *Projection) insert(in *msgpb.InsertRequest, fields []*schemapb.FieldData, rows []int, channel string, collection, partition, segment int64, tt uint64) *msgpb.InsertRequest {
	indices := typeutil.NewFieldDataIdxComputerWithSchema(fields, &p.sourceSchema)
	out := &msgpb.InsertRequest{DbID: in.DbID, CollectionID: collection, PartitionID: partition, SegmentID: segment, ShardName: channel, Version: in.Version, Namespace: in.Namespace, NumRows: uint64(len(rows)), RowIDs: make([]int64, len(rows)), Timestamps: make([]uint64, len(rows))}
	if len(rows) == 0 {
		return out
	}
	out.FieldsData = typeutil.PresizeAppendFieldData(int64(len(rows)), fields)
	for j, i := range rows {
		out.RowIDs[j] = in.RowIDs[i]
		out.Timestamps[j] = tt
		typeutil.AppendFieldData(out.FieldsData, fields, int64(i), indices.Compute(int64(i))...)
	}
	for i, f := range out.FieldsData {
		f.FieldId = p.fields[i].FieldID
		f.FieldName = p.fields[i].Name
	}
	return out
}
