package segment

import (
	"context"

	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// segmentInsertMessage is row content from Insert, Upsert, or Txn selected for one
// segment. It is persistence-owned and intentionally does not depend on the
// persistence module.
type segmentInsertMessage struct {
	RowsReader     messageutil.InsertRowsReader
	Assignment     *messagespb.PartitionSegmentAssignment
	TimeTick       uint64
	Rows           []int64
	PartitionCount int
}

// InsertBatch is the part of one Insert, Upsert, or Txn WAL message assigned to a
// single segment. The vchannel layer builds batches once and each SegmentView
// consumes exactly one batch.
type InsertBatch struct {
	inputRows   uint64
	timeTick    uint64
	assignments []*messagespb.PartitionSegmentAssignment
	rows        uint64
	binarySize  uint64
}

func BuildInsertBatches(raw message.ImmutableMessage) (map[int64]InsertBatch, error) {
	batches := make(map[int64]InsertBatch)
	// Assignment metadata is sufficient here. Row decoding belongs to the
	// persistence consumer, after the target segment has been selected.
	err := visitInsertAssignments(raw, func(assignment *messagespb.PartitionSegmentAssignment) {
		segmentID := assignment.GetSegmentAssignment().GetSegmentId()
		batch := batches[segmentID]
		batch.timeTick = raw.TimeTick()
		batch.assignments = append(batch.assignments, assignment)
		batch.rows += assignment.GetRows()
		batch.binarySize += assignment.GetBinarySize()
		batches[segmentID] = batch
	})
	return batches, err
}

// Visit only the header. Neither segment routing nor budget recovery requires decoding rows.
func visitInsertAssignments(raw message.ImmutableMessage, visit func(*messagespb.PartitionSegmentAssignment)) error {
	if raw == nil {
		return merr.WrapErrServiceInternalMsg("nil insert WAL message")
	}
	each := func(inner message.ImmutableMessage) error {
		_, assignments, _ := messageutil.AsInsertRowsReader(inner)
		for _, assignment := range assignments {
			visit(assignment)
		}
		return nil
	}
	if raw.MessageType() == message.MessageTypeTxn {
		txn := message.AsImmutableTxnMessage(raw)
		if txn == nil {
			return merr.WrapErrServiceInternalMsg("invalid txn WAL message")
		}
		return txn.RangeOver(each)
	}
	return each(raw)
}

func forEachSegmentInsertMessage(
	ctx context.Context,
	raw message.ImmutableMessage,
	segmentID int64,
	visit func(segmentInsertMessage) error,
) error {
	if raw == nil {
		return merr.WrapErrServiceInternalMsg("nil insert WAL message")
	}
	switch raw.MessageType() {
	case message.MessageTypeInsert, message.MessageTypeUpsert:
		return forEachSegmentInsertMessageFromInsert(
			ctx,
			raw,
			segmentID,
			raw.TimeTick(),
			visit,
		)
	case message.MessageTypeTxn:
		txn := message.AsImmutableTxnMessage(raw)
		if txn == nil {
			return merr.WrapErrServiceInternalMsg("invalid txn WAL message")
		}
		return txn.RangeOver(func(inner message.ImmutableMessage) error {
			return forEachSegmentInsertMessageFromInsert(
				ctx,
				inner,
				segmentID,
				raw.TimeTick(),
				visit,
			)
		})
	default:
		return nil
	}
}

func forEachSegmentInsertMessageFromInsert(
	ctx context.Context,
	raw message.ImmutableMessage,
	segmentID int64,
	timeTick uint64,
	visit func(segmentInsertMessage) error,
) error {
	reader, assignments, ok := messageutil.AsInsertRowsReader(raw)
	if !ok {
		return nil
	}
	if segmentID != 0 {
		found := false
		for _, assignment := range assignments {
			if assignment.GetSegmentAssignment().GetSegmentId() == segmentID {
				found = true
				break
			}
		}
		if !found {
			return nil
		}
	}
	selections, err := messageutil.InsertSelections(ctx, raw)
	if err != nil {
		return err
	}
	for index, assignment := range assignments {
		var rows []int64
		if selections != nil {
			rows = selections[index]
		}
		if segmentID != 0 && assignment.GetSegmentAssignment().GetSegmentId() != segmentID {
			continue
		}
		if err := visit(segmentInsertMessage{
			RowsReader:     reader,
			Assignment:     assignment,
			TimeTick:       timeTick,
			Rows:           rows,
			PartitionCount: len(assignments),
		}); err != nil {
			return err
		}
	}
	return nil
}

// ApplyMaterializedInputBudget restores the source allocation metrics after row projection.
func ApplyMaterializedInputBudget(batches map[int64]InsertBatch, src message.ImmutableMessage, collectionID int64) error {
	return visitInsertAssignments(src, func(assignment *messagespb.PartitionSegmentAssignment) {
		for _, a := range assignment.GetMaterializedViewAssignments() {
			if a.GetMaterializedViewId() != collectionID {
				continue
			}
			id := a.GetSegmentAssignment().GetSegmentId()
			batch := batches[id]
			batch.inputRows += assignment.GetRows()
			batches[id] = batch
		}
	})
}
