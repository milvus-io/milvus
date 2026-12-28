package utility

import (
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var ErrTimeTickVoilation = errors.New("time tick violation")

// ReOrderByTimeTickBufferDropReason identifies an intentional drop.
type ReOrderByTimeTickBufferDropReason string

const ReOrderByTimeTickBufferDropReasonDuplicateTimeTick ReOrderByTimeTickBufferDropReason = "duplicate_time_tick"

// ReOrderByTimeTickBufferPushResult distinguishes physical retries from push errors.
type ReOrderByTimeTickBufferPushResult struct {
	Dropped    bool
	DropReason ReOrderByTimeTickBufferDropReason
}

// ReOrderByTimeTickBuffer is a buffer that stores messages and pops them in order of time tick.
type ReOrderByTimeTickBuffer struct {
	// WAL and WAB may overlap when switching readers.
	messageIDs typeutil.Set[string]
	// Backend retries can persist the same logical append under different IDs.
	seenTimeTicks   typeutil.Set[uint64]
	messageHeap     typeutil.Heap[message.ImmutableMessage]
	lastPopTimeTick uint64
	bytes           int
}

// NewReOrderBuffer creates a new ReOrderBuffer.
func NewReOrderBuffer() *ReOrderByTimeTickBuffer {
	return &ReOrderByTimeTickBuffer{
		messageIDs:    typeutil.NewSet[string](),
		seenTimeTicks: typeutil.NewSet[uint64](),
		messageHeap:   typeutil.NewHeap[message.ImmutableMessage](&immutableMessageHeap{}),
	}
}

// Only post-upgrade data and control records have unique append timestamps.
// Split 2.x inserts can share a timestamp, as can a confirmation and its last record.
func shouldDedupByTimeTick(msg message.ImmutableMessage) bool {
	return msg.MessageType() != message.MessageTypeTimeTick && msg.Version() != message.VersionOld
}

// Push pushes a message into the buffer.
func (r *ReOrderByTimeTickBuffer) Push(msg message.ImmutableMessage) (ReOrderByTimeTickBufferPushResult, error) {
	timetick := msg.TimeTick()
	if timetick < r.lastPopTimeTick {
		return ReOrderByTimeTickBufferPushResult{}, merr.Wrapf(ErrTimeTickVoilation, "message time tick is less than last pop time tick: %d", r.lastPopTimeTick)
	}
	msgID := msg.MessageID().Marshal()
	if r.messageIDs.Contain(msgID) {
		return ReOrderByTimeTickBufferPushResult{}, status.NewInner("message is duplicated: %s", msgID)
	}
	if shouldDedupByTimeTick(msg) {
		// A confirmed record has already left the set. Zero is the initial watermark.
		if (r.lastPopTimeTick > 0 && timetick == r.lastPopTimeTick) || r.seenTimeTicks.Contain(timetick) {
			return ReOrderByTimeTickBufferPushResult{
				Dropped:    true,
				DropReason: ReOrderByTimeTickBufferDropReasonDuplicateTimeTick,
			}, nil
		}
		r.seenTimeTicks.Insert(timetick)
	}
	r.messageHeap.Push(msg)
	r.messageIDs.Insert(msgID)
	r.bytes += msg.EstimateSize()
	return ReOrderByTimeTickBufferPushResult{}, nil
}

// PopUtilTimeTick pops all messages whose time tick is less than or equal to the given time tick.
// The result is sorted by time tick in ascending order.
func (r *ReOrderByTimeTickBuffer) PopUtilTimeTick(timetick uint64) []message.ImmutableMessage {
	var res []message.ImmutableMessage
	for r.messageHeap.Len() > 0 && r.messageHeap.Peek().TimeTick() <= timetick {
		msg := r.messageHeap.Pop()
		r.bytes -= msg.EstimateSize()
		r.messageIDs.Remove(msg.MessageID().Marshal())
		if shouldDedupByTimeTick(msg) {
			r.seenTimeTicks.Remove(msg.TimeTick())
		}
		res = append(res, msg)
	}
	if timetick > r.lastPopTimeTick {
		r.lastPopTimeTick = timetick
	}
	return res
}

// Len returns the number of messages in the buffer.
func (r *ReOrderByTimeTickBuffer) Len() int {
	return r.messageHeap.Len()
}

func (r *ReOrderByTimeTickBuffer) Bytes() int {
	return r.bytes
}
