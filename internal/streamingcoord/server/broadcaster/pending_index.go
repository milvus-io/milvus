package broadcaster

import (
	"slices"
	"sync"
	"sync/atomic"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

type pendingBroadcast struct {
	msgType        message.MessageType
	jobID          int64
	ackedTimeTicks map[string]uint64
}

// Readers never need the manager/task locks or wait for catalog I/O. Replicated
// tasks can overlap on the same collection, so each owns its own entry.
type pendingBroadcastIndex struct {
	mu          sync.RWMutex
	collections map[int64]map[uint64]*pendingBroadcast
	// The cluster barrier is queried for every segment and build in GC.
	// Keep the idle path independent of per-collection ACK traffic.
	clusterPending atomic.Bool
}

// track runs before a new or recovered task is published.
func (i *pendingBroadcastIndex) track(task *broadcastTask) {
	id := message.BroadcastCollectionID(task.msg)
	// Reserve collection zero for the cluster barrier. This entry is
	// installed before the first shard ACK can release post-cut flushes
	// and survives recovery until AckAll has installed the durable job.
	clusterSnapshot := task.msg.MessageType() == message.MessageTypeCreateAllSnapshots &&
		task.msg.IsPChannelLevel() && message.IsAckBarrier(task.msg)
	if id == 0 && !clusterSnapshot {
		return
	}
	task.collectionID = id
	task.pending = i
	entry := &pendingBroadcast{
		msgType:        task.messageTypeWithVersion.MessageType,
		ackedTimeTicks: businessAckTimeTicks(task),
	}
	if entry.msgType == message.MessageTypeCommitImport {
		entry.jobID = message.MustAsBroadcastCommitImportMessageV2(task.msg).Header().GetJobId()
	}
	broadcastID := task.header().BroadcastID
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.collections == nil {
		i.collections = make(map[int64]map[uint64]*pendingBroadcast)
	}
	if i.collections[id] == nil {
		i.collections[id] = make(map[uint64]*pendingBroadcast)
	}
	i.collections[id][broadcastID] = entry
	if id == 0 {
		i.clusterPending.Store(true)
	}
}

// Copy values only at recovery or after a successful save. The task may already
// contain the next ACK while its catalog write is in flight or being retried.
func businessAckTimeTicks(task *broadcastTask) map[string]uint64 {
	if task.collectionID == 0 {
		// Cluster barriers only need their presence tracked.
		return nil
	}
	var ticks map[string]uint64
	for idx, channel := range task.header().VChannels {
		tick := task.task.AckedCheckpoints[idx].GetTimeTick()
		if tick == 0 || funcutil.IsControlChannel(channel) {
			continue
		}
		if ticks == nil {
			ticks = make(map[string]uint64)
		}
		ticks[channel] = tick
	}
	return ticks
}

func (i *pendingBroadcastIndex) updateAcks(task *broadcastTask) {
	broadcastID := task.header().BroadcastID
	ticks := businessAckTimeTicks(task)
	i.mu.Lock()
	defer i.mu.Unlock()
	if entry := i.collections[task.collectionID][broadcastID]; entry != nil {
		entry.ackedTimeTicks = ticks
	}
}

func (i *pendingBroadcastIndex) remove(collectionID int64, broadcastID uint64) {
	i.mu.Lock()
	defer i.mu.Unlock()
	tasks := i.collections[collectionID]
	delete(tasks, broadcastID)
	if len(tasks) == 0 {
		delete(i.collections, collectionID)
		if collectionID == 0 {
			i.clusterPending.Store(false)
		}
	}
}

func (bm *broadcastTaskManager) HasPendingBroadcast(collectionID int64, msgTypes ...message.MessageType) bool {
	i := &bm.pending
	if collectionID == 0 && !i.clusterPending.Load() {
		return false
	}
	i.mu.RLock()
	defer i.mu.RUnlock()
	for _, entry := range i.collections[collectionID] {
		if len(msgTypes) == 0 || slices.Contains(msgTypes, entry.msgType) {
			return true
		}
	}
	return false
}

func (bm *broadcastTaskManager) PendingCommitImportAckTimeTick(collectionID, jobID int64, vchannel string) uint64 {
	i := &bm.pending
	i.mu.RLock()
	defer i.mu.RUnlock()
	var earliest uint64
	for _, entry := range i.collections[collectionID] {
		if entry.msgType != message.MessageTypeCommitImport || entry.jobID != jobID {
			continue
		}
		if tick := entry.ackedTimeTicks[vchannel]; tick != 0 && (earliest == 0 || tick < earliest) {
			earliest = tick
		}
	}
	return earliest
}
