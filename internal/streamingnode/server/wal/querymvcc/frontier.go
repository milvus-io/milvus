// Package querymvcc projects individual VChannel messages onto query frontiers.
package querymvcc

import (
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
)

type Frontier struct {
	GrowingTimetick      uint64
	TransformingTimetick uint64
}

// Advance applies an ordered message after the caller resolves membership and scope.
func Advance(current Frontier, msg message.ImmutableMessage, insertOnly bool) (Frontier, bool) {
	kind, tick := msg.MessageType(), msg.TimeTick()
	before := current
	if (kind == message.MessageTypeCommitTxn && insertOnly) || (kind == message.MessageTypeUpsert && !messageutil.AdvancesQueryTransformMVCC(msg)) {
		kind = message.MessageTypeInsert
	}
	switch kind {
	case message.MessageTypeCreateCollection, message.MessageTypeRestoreSnapshot:
		current.GrowingTimetick = tick
		current.TransformingTimetick = tick
	case message.MessageTypeInsert:
		current.GrowingTimetick = max(current.GrowingTimetick, tick)
	case message.MessageTypeDelete, message.MessageTypeUpsert, message.MessageTypeUpdate, message.MessageTypeCommitTxn:
		current.TransformingTimetick = max(current.TransformingTimetick, tick)
		current.GrowingTimetick = max(current.GrowingTimetick, tick)
	default:
		if !messageutil.AdvancesQueryTransformMVCC(msg) {
			return current, false
		}
		current.TransformingTimetick = max(current.TransformingTimetick, tick)
	}
	return current, current != before
}
