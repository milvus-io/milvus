package materializedview

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// HistoryProjector reads a fixed source shard and partition. The caller holds
// the source DataView and supplies all applicable L0 and segment delete logs.
type HistoryProjector struct {
	input           *Input
	targetPartition int64
	boundary        uint64
	schema          *schemapb.CollectionSchema
	required        typeutil.Set[int64]
	deleted         map[any]uint64
}

// NewHistoryProjector binds by field and partition identity. The boundary comes
// from this business channel's original Create ACK, never the catalog clock.
func NewHistoryProjector(info *etcdpb.MaterializedViewInfo, source *schemapb.CollectionSchema, sourceChannel string, sourcePartition int64, deletes ...*storage.DeleteData) (*HistoryProjector, error) {
	state, err := Bind(info, source)
	if err != nil {
		return nil, err
	}
	meta := info.Meta
	p := &HistoryProjector{deleted: make(map[any]uint64), required: typeutil.NewSet[int64](common.RowIDField, common.TimeStampField)}
	var target string
	for _, shard := range meta.Shards {
		if shard.GetPhysicalChannel() == "" {
			return nil, merr.WrapErrServiceInternalMsg("missing materialized view physical channel")
		}
		if funcutil.GetVirtualChannel(shard.PhysicalChannel, state.SourceCollectionId, int(shard.Offset)) == sourceChannel {
			if target != "" {
				return nil, merr.WrapErrServiceInternalMsg("duplicate materialized view shard %s", sourceChannel)
			}
			target = funcutil.GetVirtualChannel(shard.PhysicalChannel, meta.MaterializedViewId, int(shard.Offset))
			p.boundary = shard.CreateTimetick
		}
	}
	if p.boundary == 0 || meta.MaterializedViewId <= 0 {
		return nil, merr.WrapErrServiceInternalMsg("missing materialized view creation boundary on %s", sourceChannel)
	}
	p.input, err = NewInput(target, meta.MaterializedViewId, state, info.Schema)
	if err != nil {
		return nil, err
	}
	targets := typeutil.NewSet[int64]()
	for _, pair := range state.Partitioning.GetInheritSource().Pairs {
		id := pair.GetTargetPartitionId()
		if pair.GetSourcePartitionId() <= 0 || id <= 0 || targets.Contain(id) || p.input.Partitions[pair.SourcePartitionId] != id {
			return nil, merr.WrapErrServiceInternalMsg("invalid inherited materialized view partition mapping")
		}
		targets.Insert(id)
	}
	p.targetPartition = p.input.Partitions[sourcePartition]
	if p.targetPartition == 0 {
		return nil, merr.WrapErrServiceInternalMsg("missing inherited partition for %d", sourcePartition)
	}
	// Decode filter-only fields too, even if their names changed after binding.
	required := &schemapb.CollectionSchema{Name: source.Name, Properties: source.Properties}
	for _, id := range meta.SourceBinding.SourceFieldIds {
		p.required.Insert(id)
	}
	for _, field := range typeutil.GetAllFieldSchemas(source) {
		if !common.IsSystemField(field.FieldID) && p.required.Contain(field.FieldID) {
			required.Fields = append(required.Fields, field)
		}
	}
	p.schema = typeutil.AppendSystemFields(required)
	for _, d := range deletes {
		if d == nil || len(d.Pks) != len(d.Tss) || d.RowCount != int64(len(d.Pks)) {
			return nil, merr.WrapErrServiceInternalMsg("invalid materialized view delete batch")
		}
		for i, pk := range d.Pks {
			if err := p.AddDelete(pk, d.Tss[i]); err != nil {
				return nil, merr.Wrapf(err, "delete at row %d", i)
			}
		}
	}
	return p, nil
}

// SourceSchema includes the filter inputs and the source encryption properties.
func (p *HistoryProjector) SourceSchema() *schemapb.CollectionSchema {
	return p.schema
}

func (p *HistoryProjector) Target() (channel string, partitionID int64) {
	return p.input.Channel, p.targetPartition
}

// AddDelete consumes one owned key before projection. Keep only the last
// pre-cut delete per key even when a log also contains newer deletes.
func (p *HistoryProjector) AddDelete(pk storage.PrimaryKey, ts uint64) error {
	if pk == nil || pk == (*storage.Int64PrimaryKey)(nil) || pk == (*storage.VarCharPrimaryKey)(nil) || pk.Type() != p.input.PK.DataType || ts == 0 {
		return merr.WrapErrServiceInternalMsg("invalid materialized view delete")
	}
	if ts < p.boundary {
		key := pk.GetValue()
		p.deleted[key] = max(p.deleted[key], ts)
	}
	return nil
}

// ProjectRecord consumes a borrowed storage batch and returns owned target
// columns. A nonzero segment commit timestamp overrides imported row times.
func (p *HistoryProjector) ProjectRecord(rec storage.Record, commitTs uint64, targetSegment int64) (*msgpb.InsertRequest, error) {
	if rec == nil || targetSegment <= 0 {
		return nil, merr.WrapErrServiceInternalMsg("missing historical input or target segment")
	}
	data, err := storage.RecordToInsertData(rec, p.schema, p.required)
	if err != nil {
		return nil, err
	}
	record, err := storage.TransferInsertDataToInsertRecord(data)
	if err != nil {
		return nil, err
	}
	batch := &msgpb.InsertRequest{Version: msgpb.InsertDataVersion_ColumnBased, NumRows: uint64(rec.Len()), FieldsData: record.FieldsData, RowIDs: data.Data[common.RowIDField].(*storage.Int64FieldData).Data}
	cols := inputColumns(batch)
	projection := p.input.Projection
	fields, err := projection.projectedFields(cols)
	if err != nil {
		return nil, err
	}
	pk := data.Data[projection.sourceIDs[projection.pkIndex]]
	timestamps := data.Data[common.TimeStampField].(*storage.Int64FieldData).Data
	var rows []int
	for i, stored := range timestamps {
		ts := commitTs
		if ts == 0 {
			if stored <= 0 {
				return nil, merr.WrapErrServiceInternalMsg("invalid historical timestamp at row %d", i)
			}
			ts = uint64(stored)
		}
		// Upserts delete strictly older versions. An equal-tick replacement survives.
		if ts < p.boundary && ts >= p.deleted[pk.GetRow(i)] && projection.match(cols, i) == yes {
			rows = append(rows, i)
		}
	}
	out := projection.insert(batch, fields, rows, p.input.Channel, p.input.CollectionID, p.targetPartition, targetSegment, commitTs)
	if commitTs == 0 {
		for j, i := range rows {
			out.Timestamps[j] = uint64(timestamps[i])
		}
	}
	return out, nil
}
