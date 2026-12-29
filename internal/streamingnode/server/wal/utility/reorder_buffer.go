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

// ReOrderByTimeTickBufferPushResult identifies the discarded copy, which may
// be the previously buffered message or the incoming one.
type ReOrderByTimeTickBufferPushResult struct {
	Dropped          bool
	DropReason       ReOrderByTimeTickBufferDropReason
	DroppedMessageID message.MessageID
}

func duplicateTimeTickDrop(id message.MessageID) ReOrderByTimeTickBufferPushResult {
	return ReOrderByTimeTickBufferPushResult{
		Dropped:          true,
		DropReason:       ReOrderByTimeTickBufferDropReasonDuplicateTimeTick,
		DroppedMessageID: id,
	}
}

// The heap and the TimeTick index share an entry so a retry can replace its
// message without changing the heap key.
type reorderEntry struct {
	msg message.ImmutableMessage
}

type reorderEntryHeap []*reorderEntry

func (h reorderEntryHeap) Len() int           { return len(h) }
func (h reorderEntryHeap) Less(i, j int) bool { return h[i].msg.TimeTick() < h[j].msg.TimeTick() }
func (h reorderEntryHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h reorderEntryHeap) Peek() any          { return h[0] }
func (h *reorderEntryHeap) Push(x any)        { *h = append(*h, x.(*reorderEntry)) }
func (h *reorderEntryHeap) Pop() any {
	last := len(*h) - 1
	entry := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return entry
}

// ReOrderByTimeTickBuffer is a buffer that stores messages and pops them in order of time tick.
type ReOrderByTimeTickBuffer struct {
	// WAL and WAB may overlap when switching readers.
	messageIDs typeutil.Set[string]
	// Backend retries can persist the same logical append under different IDs.
	seenTimeTicks   map[uint64]*reorderEntry
	messageHeap     typeutil.Heap[*reorderEntry]
	lastPopTimeTick uint64
	bytes           int
}

// NewReOrderBuffer creates a new ReOrderBuffer.
func NewReOrderBuffer() *ReOrderByTimeTickBuffer {
	return &ReOrderByTimeTickBuffer{
		messageIDs:    typeutil.NewSet[string](),
		seenTimeTicks: make(map[uint64]*reorderEntry),
		messageHeap:   typeutil.NewHeap[*reorderEntry](&reorderEntryHeap{}),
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
	id := msg.MessageID()
	msgID := id.Marshal()
	if r.messageIDs.Contain(msgID) {
		return ReOrderByTimeTickBufferPushResult{}, status.NewInner("message is duplicated: %s", msgID)
	}
	dedup := shouldDedupByTimeTick(msg)
	if dedup {
		// A confirmed record cannot be replaced. Zero is the initial watermark.
		if r.lastPopTimeTick > 0 && timetick == r.lastPopTimeTick {
			return duplicateTimeTickDrop(id), nil
		}
		if entry, ok := r.seenTimeTicks[timetick]; ok {
			// Keep the latest physical copy as in WAB, even if reconnect
			// replays an older ID before confirmation.
			existing := entry.msg
			existingID := existing.MessageID()
			if existingID.WALName() != id.WALName() || !existingID.LT(id) {
				return duplicateTimeTickDrop(id), nil
			}
			r.messageIDs.Remove(existingID.Marshal())
			r.messageIDs.Insert(msgID)
			r.bytes += msg.EstimateSize() - existing.EstimateSize()
			entry.msg = msg
			return duplicateTimeTickDrop(existingID), nil
		}
	}
	entry := &reorderEntry{msg: msg}
	if dedup {
		r.seenTimeTicks[timetick] = entry
	}
	r.messageHeap.Push(entry)
	r.messageIDs.Insert(msgID)
	r.bytes += msg.EstimateSize()
	return ReOrderByTimeTickBufferPushResult{}, nil
}

// PopUtilTimeTick pops all messages whose time tick is less than or equal to the given time tick.
// The result is sorted by time tick in ascending order.
func (r *ReOrderByTimeTickBuffer) PopUtilTimeTick(timetick uint64) []message.ImmutableMessage {
	var res []message.ImmutableMessage
	for r.messageHeap.Len() > 0 && r.messageHeap.Peek().msg.TimeTick() <= timetick {
		msg := r.messageHeap.Pop().msg
		r.bytes -= msg.EstimateSize()
		r.messageIDs.Remove(msg.MessageID().Marshal())
		if shouldDedupByTimeTick(msg) {
			delete(r.seenTimeTicks, msg.TimeTick())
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
