package walview

import (
	"context"

	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// SegmentInsertMessage is row content selected for one segment from an outer WAL message.
type SegmentInsertMessage struct {
	RowsReader messageutil.InsertRowsReader
	Assignment *messagespb.PartitionSegmentAssignment
	TimeTick   uint64
	Rows       []int64
}

// ForEachInsertAssignment expands Insert, Upsert, or Txn WAL messages and
// visits each segment assignment using message headers only, without decoding
// or decrypting message bodies.
func ForEachInsertAssignment(
	raw message.ImmutableMessage,
	visit func(assignment *messagespb.PartitionSegmentAssignment, timeTick uint64) error,
) error {
	if raw == nil {
		return merr.WrapErrServiceInternalMsg("nil insert WAL message")
	}
	switch raw.MessageType() {
	case message.MessageTypeInsert, message.MessageTypeUpsert:
		return forEachInsertAssignmentFromInsert(raw, raw.TimeTick(), visit)
	case message.MessageTypeTxn:
		txn := message.AsImmutableTxnMessage(raw)
		if txn == nil {
			return merr.WrapErrServiceInternalMsg("invalid txn WAL message")
		}
		return txn.RangeOver(func(inner message.ImmutableMessage) error {
			return forEachInsertAssignmentFromInsert(inner, raw.TimeTick(), visit)
		})
	default:
		return nil
	}
}

func forEachInsertAssignmentFromInsert(
	raw message.ImmutableMessage,
	timeTick uint64,
	visit func(assignment *messagespb.PartitionSegmentAssignment, timeTick uint64) error,
) error {
	_, assignments, ok := messageutil.AsInsertRowsReader(raw)
	if !ok {
		return nil
	}
	for _, assignment := range assignments {
		if err := visit(assignment, timeTick); err != nil {
			return err
		}
	}
	return nil
}

// ForEachSegmentInsertMessage expands Insert, Upsert, or Txn WAL messages and visits
// only the insert assignments that belong to segmentID.
func ForEachSegmentInsertMessage(
	ctx context.Context,
	raw message.ImmutableMessage,
	segmentID int64,
	visit func(SegmentInsertMessage) error,
) error {
	var match func(*messagespb.PartitionSegmentAssignment) bool
	if segmentID != 0 {
		match = func(assignment *messagespb.PartitionSegmentAssignment) bool {
			return assignment.GetSegmentAssignment().GetSegmentId() == segmentID
		}
	}
	return ForEachInsertMessageMatching(ctx, raw, match, visit)
}

// ForEachInsertMessageMatching expands Insert, Upsert, or Txn WAL messages and
// visits only header assignments satisfying match (or all assignments when match
// is nil). When match is non-nil and no header assignment matches, body decode
// and decryption are skipped completely.
func ForEachInsertMessageMatching(
	ctx context.Context,
	raw message.ImmutableMessage,
	match func(*messagespb.PartitionSegmentAssignment) bool,
	visit func(SegmentInsertMessage) error,
) error {
	if raw == nil {
		return merr.WrapErrServiceInternalMsg("nil insert WAL message")
	}
	switch raw.MessageType() {
	case message.MessageTypeInsert, message.MessageTypeUpsert:
		return forEachSegmentInsertMessageFromInsert(
			ctx,
			raw,
			match,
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
				match,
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
	match func(*messagespb.PartitionSegmentAssignment) bool,
	timeTick uint64,
	visit func(SegmentInsertMessage) error,
) error {
	reader, assignments, ok := messageutil.AsInsertRowsReader(raw)
	if !ok {
		return nil
	}
	if match != nil {
		found := false
		for _, assignment := range assignments {
			if match(assignment) {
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
		if match != nil && !match(assignment) {
			continue
		}
		if err := visit(SegmentInsertMessage{
			RowsReader: reader,
			Assignment: assignment,
			TimeTick:   timeTick,
			Rows:       rows,
		}); err != nil {
			return err
		}
	}
	return nil
}
