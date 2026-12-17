package metastore

import (
	"reflect"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// Jobs are keyed by the target generation. File lists and per-base progress
// live under separate roots so one large source cannot inflate the job record.
var (
	MaterializedViewBackfillJobType = RegisterModelType(ModelType{
		Root:  "datacoord-meta/materialized-view-backfill",
		Depth: 1, GoType: reflect.TypeOf((*datapb.MaterializedViewBackfillJob)(nil)),
		Coordinate: func(v any) []string {
			return []string{strconv.FormatInt(v.(*datapb.MaterializedViewBackfillJob).TargetId, 10)}
		},
		Marshal: func(v any) ([]byte, error) { return proto.Marshal(v.(*datapb.MaterializedViewBackfillJob)) },
		Unmarshal: func(_ []string, b []byte) (any, error) {
			job := &datapb.MaterializedViewBackfillJob{}
			return job, proto.Unmarshal(b, job)
		},
		CheckCoordinate: true,
	})
	MaterializedViewBackfillUnitType = RegisterModelType(ModelType{
		Root:  "datacoord-meta/materialized-view-backfill-unit",
		Depth: 2, GoType: reflect.TypeOf((*datapb.MaterializedViewBackfillUnit)(nil)),
		Coordinate: func(v any) []string {
			unit := v.(*datapb.MaterializedViewBackfillUnit)
			return []string{strconv.FormatInt(unit.TargetId, 10), strconv.FormatInt(unit.BaseId, 10)}
		},
		Marshal: func(v any) ([]byte, error) { return proto.Marshal(v.(*datapb.MaterializedViewBackfillUnit)) },
		Unmarshal: func(_ []string, b []byte) (any, error) {
			unit := &datapb.MaterializedViewBackfillUnit{}
			return unit, proto.Unmarshal(b, unit)
		},
		CheckCoordinate: true,
	})
	MaterializedViewBackfillInputType = RegisterModelType(ModelType{
		Root:  "datacoord-meta/materialized-view-backfill-input",
		Depth: 2, GoType: reflect.TypeOf((*datapb.MaterializedViewBackfillInput)(nil)),
		Coordinate: func(v any) []string {
			input := v.(*datapb.MaterializedViewBackfillInput)
			return []string{strconv.FormatInt(input.TargetId, 10), strconv.FormatInt(input.Base.GetSegmentID(), 10)}
		},
		Marshal: func(v any) ([]byte, error) { return proto.Marshal(v.(*datapb.MaterializedViewBackfillInput)) },
		Unmarshal: func(_ []string, b []byte) (any, error) {
			input := &datapb.MaterializedViewBackfillInput{}
			return input, proto.Unmarshal(b, input)
		},
		CheckCoordinate: true,
	})
)

func DropMaterializedViewBackfillRecords(id int64) []UpdateAction {
	prefix := []string{strconv.FormatInt(id, 10)}
	return []UpdateAction{
		{Type: ActionDelete, Entry: Subtree{Type: MaterializedViewBackfillInputType, Coordinate: prefix}},
		{Type: ActionDelete, Entry: Subtree{Type: MaterializedViewBackfillUnitType, Coordinate: prefix}},
	}
}
