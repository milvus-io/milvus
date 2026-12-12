package materializedview

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/materializedviewpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Input retains the source commit position while exposing only the target's logical mutations.
type Input struct {
	Channel      string
	CollectionID int64
	Partitions   map[int64]int64
	// DurableDeleteThrough is the restored target L0 frontier. Earlier deletes may reference retired partitions.
	DurableDeleteThrough uint64
	Projection           *Projection
	PK                   *schemapb.FieldSchema
}

func NewInput(channel string, id int64, s *materializedviewpb.ShardState, schema *schemapb.CollectionSchema) (*Input, error) {
	p, err := NewProjection(s, schema)
	if err != nil {
		return nil, err
	}
	pk, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return nil, err
	}
	in := &Input{Channel: channel, CollectionID: id, Projection: p, PK: pk, Partitions: make(map[int64]int64)}
	for _, part := range s.GetPartitioning().GetInheritSource().GetPairs() {
		in.Partitions[part.GetSourcePartitionId()] = part.GetTargetPartitionId()
	}
	return in, nil
}

type targetTxn struct {
	message.ImmutableTxnMessage
	body []message.ImmutableMessage
}

func (t *targetTxn) EstimateSize() int {
	size := 0
	for _, child := range t.body {
		size += child.EstimateSize()
	}
	return size
}

func (t *targetTxn) Size() int { return len(t.body) }
func (t *targetTxn) RangeOver(f func(message.ImmutableMessage) error) error {
	for _, m := range t.body {
		if err := f(m); err != nil {
			return err
		}
	}
	return nil
}

// Derive keeps all effects of one committed write under one retained handle.
// Explicit transactions are flattened so consumers see only Insert and Delete children.
func (in *Input) Derive(ctx context.Context, src message.ImmutableMessage) (message.ImmutableMessage, *schemapb.IDs, error) {
	var ids *schemapb.IDs
	var body []message.ImmutableMessage
	visit := func(child message.ImmutableMessage) error {
		if reader, parts, ok := messageutil.AsInsertRowsReader(child); ok {
			if len(parts) == 0 {
				return merr.WrapErrServiceInternalMsg("materialized view input requires at least one source partition")
			}
			rows, err := reader.ReadRows(ctx, &in.Projection.sourceSchema, nil)
			if err != nil {
				return err
			}
			columns := inputColumns(rows)
			fields, err := in.Projection.projectedFields(columns)
			if err != nil {
				return err
			}
			selections, err := messageutil.InsertSelections(ctx, child)
			if err != nil {
				return err
			}
			for i, part := range parts {
				var selected []int64
				if selections != nil {
					selected = selections[i]
				}
				insert, err := in.deriveInsert(child, part, rows, columns, fields, selected, &ids)
				if err != nil {
					return err
				}
				body = append(body, insert)
			}
		}
		if child.TimeTick() <= in.DurableDeleteThrough {
			return nil
		}
		deletes, err := messageutil.DeleteRequests(ctx, child)
		if err != nil {
			return err
		}
		for _, request := range deletes {
			del, err := in.deriveDelete(child, request)
			if err != nil {
				return err
			}
			body = append(body, del)
		}
		return nil
	}
	txn := message.AsImmutableTxnMessage(src)
	if txn != nil {
		if err := txn.RangeOver(visit); err != nil {
			return nil, nil, err
		}
	} else if err := visit(src); err != nil {
		return nil, nil, err
	}
	if len(body) == 0 {
		return nil, nil, nil
	}
	if txn == nil && len(body) == 1 {
		return body[0], ids, nil
	}
	result, err := in.wrapTxn(src, body)
	return result, ids, err
}

// Build a target-local envelope at the original commit position. The WAL builder
// clones raw WAL bodies, so keep lazy projected inserts in the wrapper instead.
func (in *Input) wrapTxn(src message.ImmutableMessage, body []message.ImmutableMessage) (message.ImmutableMessage, error) {
	session := message.TxnContext{TxnID: message.NonTxnID}
	if original := src.TxnContext(); original != nil {
		session = *original
	}
	envelope := func(m message.MutableMessage) message.ImmutableMessage {
		return m.WithTxnContext(session).WithTimeTick(src.TimeTick()).WithLastConfirmed(src.LastConfirmedMessageID()).IntoImmutableMessage(src.MessageID())
	}
	begin := envelope(message.NewBeginTxnMessageBuilderV2().WithVChannel(in.Channel).
		WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable())
	commit := envelope(message.NewCommitTxnMessageBuilderV2().WithVChannel(in.Channel).
		WithHeader(&message.CommitTxnMessageHeader{BodyCnt: uint64(len(body))}).WithBody(&message.CommitTxnMessageBody{}).MustBuildMutable())
	txn, err := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin)).Build(message.MustAsImmutableCommitTxnMessageV2(commit))
	if err != nil {
		return nil, err
	}
	return &targetTxn{ImmutableTxnMessage: txn, body: body}, nil
}

func (in *Input) deriveInsert(
	src message.ImmutableMessage,
	sourcePart *message.PartitionSegmentAssignment,
	body *message.InsertRequest,
	columns columns,
	fields []*schemapb.FieldData,
	selected []int64,
	ids **schemapb.IDs,
) (message.ImmutableMessage, error) {
	var a *messagespb.MaterializedViewInsertAssignment
	for _, target := range sourcePart.MaterializedViewAssignments {
		if target.MaterializedViewId == in.CollectionID {
			a = target
			break
		}
	}
	if a == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing insert assignment for materialized view %d", in.CollectionID)
	}
	var rows []int
	if selected == nil {
		rows = in.Projection.matchingRows(columns, body.NumRows)
	} else {
		for _, row := range selected {
			if in.Projection.match(columns, int(row)) == yes {
				rows = append(rows, int(row))
			}
		}
	}
	if *ids == nil {
		if in.PK.DataType == schemapb.DataType_Int64 {
			*ids = &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{}}}
		} else {
			*ids = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{}}}
		}
	}
	pk := fields[in.Projection.pkIndex].GetScalars()
	for _, row := range rows {
		if in.PK.DataType == schemapb.DataType_Int64 {
			(*ids).GetIntId().Data = append((*ids).GetIntId().Data, pk.GetLongData().GetData()[row])
		} else {
			(*ids).GetStrId().Data = append((*ids).GetStrId().Data, pk.GetStringData().GetData()[row])
		}
	}
	target := message.NewInsertMessageBuilderV1().WithVChannel(in.Channel).
		WithHeader(&message.InsertMessageHeader{CollectionId: in.CollectionID, Partitions: []*message.PartitionSegmentAssignment{{
			PartitionId: a.PartitionId, Rows: uint64(len(rows)), BinarySize: sourcePart.BinarySize, SegmentAssignment: a.SegmentAssignment,
		}}}).WithBody(&message.InsertRequest{}).MustBuildMutable().
		WithTimeTick(src.TimeTick()).WithLastConfirmed(src.LastConfirmedMessageID()).IntoImmutableMessage(src.MessageID())
	// Segment and growing consumers request their own logical body. Keep
	// only the row selection and borrowed source columns until that happens.
	return &projectedInsert{
		ImmutableInsertMessageV1: message.MustAsImmutableInsertMessageV1(target),
		inputBytes:               int(sourcePart.BinarySize),
		project: sync.OnceValue(func() *message.InsertRequest {
			return in.Projection.insert(body, fields, rows, in.Channel, in.CollectionID, a.PartitionId, a.GetSegmentAssignment().GetSegmentId(), src.TimeTick())
		}),
	}, nil
}

func (in *Input) deriveDelete(src message.ImmutableMessage, body *message.DeleteRequest) (message.ImmutableMessage, error) {
	if body.PartitionID != common.AllPartitionsID {
		partition, ok := in.Partitions[body.PartitionID]
		if !ok {
			return nil, merr.WrapErrServiceInternalMsg("unbound source delete partition %d", body.PartitionID)
		}
		body.PartitionID = partition
	}
	if len(body.SerializedExprPlan) > 0 && body.PrimaryKeys == nil {
		return nil, merr.WrapErrServiceInternalMsg("source delete keys have not been resolved")
	}
	body.CollectionID = in.CollectionID
	body.ShardName = in.Channel
	m := message.NewDeleteMessageBuilderV1().WithVChannel(in.Channel).
		WithHeader(&message.DeleteMessageHeader{CollectionId: in.CollectionID, Rows: uint64(body.GetNumRows())}).
		WithBody(body).MustBuildMutable()
	return m.WithTimeTick(src.TimeTick()).WithLastConfirmed(src.LastConfirmedMessageID()).IntoImmutableMessage(src.MessageID()), nil
}
