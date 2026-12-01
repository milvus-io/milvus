package materializedview

import (
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/materializedviewpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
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
	channel string
	body    []message.ImmutableMessage
}

func (t *targetTxn) VChannel() string { return t.channel }
func (t *targetTxn) Size() int        { return len(t.body) }
func (t *targetTxn) RangeOver(f func(message.ImmutableMessage) error) error {
	for _, m := range t.body {
		if err := f(m); err != nil {
			return err
		}
	}
	return nil
}

func (in *Input) Derive(src message.ImmutableMessage) (message.ImmutableMessage, *schemapb.IDs, error) {
	var ids *schemapb.IDs
	if txn := message.AsImmutableTxnMessage(src); txn != nil {
		result := &targetTxn{ImmutableTxnMessage: txn, channel: in.Channel}
		err := txn.RangeOver(func(child message.ImmutableMessage) error {
			derived, err := in.deriveChild(child, &ids)
			if derived != nil {
				result.body = append(result.body, derived)
			}
			return err
		})
		return result, ids, err
	}
	m, err := in.deriveChild(src, &ids)
	return m, ids, err
}

func (in *Input) deriveChild(src message.ImmutableMessage, ids **schemapb.IDs) (message.ImmutableMessage, error) {
	var m message.MutableMessage
	switch src.MessageType() {
	case message.MessageTypeInsert:
		insert := message.MustAsImmutableInsertMessageV1(src)
		if len(insert.Header().GetPartitions()) != 1 {
			return nil, merr.WrapErrServiceInternalMsg("materialized view input requires one source partition")
		}
		sourcePart := insert.Header().Partitions[0]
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
		body := insert.MustBody()
		columns := inputColumns(body)
		fields, err := in.Projection.projectedFields(columns)
		if err != nil {
			return nil, err
		}
		rows := in.Projection.matchingRows(columns, body.NumRows)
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
	case message.MessageTypeDelete:
		if src.TimeTick() <= in.DurableDeleteThrough {
			return nil, nil
		}
		del := message.MustAsImmutableDeleteMessageV1(src)
		body := proto.CloneOf(del.MustBody())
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
		m = message.NewDeleteMessageBuilderV1().WithVChannel(in.Channel).WithHeader(&message.DeleteMessageHeader{CollectionId: in.CollectionID, Rows: del.Header().Rows}).WithBody(body).MustBuildMutable()
	default:
		return nil, nil
	}
	return m.WithTimeTick(src.TimeTick()).WithLastConfirmed(src.LastConfirmedMessageID()).IntoImmutableMessage(src.MessageID()), nil
}
