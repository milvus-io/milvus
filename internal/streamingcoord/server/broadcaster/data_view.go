package broadcaster

import (
	"context"
	"maps"
	"slices"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// AttachDataViews runs after DataCoord recovery and before GC or RPC admission.
func (bm *broadcastTaskManager) AttachDataViews(ctx context.Context, source DataViewSource) error {
	if !bm.lifetime.Add(typeutil.LifetimeStateWorking) {
		return status.NewOnShutdownError("broadcaster is closing")
	}
	defer bm.lifetime.Done()
	ctx, cancel := contextutil.MergeContext(ctx, bm.ctx)
	defer cancel()

	bm.mu.Lock()
	bm.dataViews = &source
	tasks := slices.Collect(maps.Values(bm.tasks))
	bm.mu.Unlock()
	for _, task := range tasks {
		if err := task.attachDataViews(ctx, &source); err != nil {
			return err
		}
	}
	return nil
}

// Use the broadcast scope, since even a malformed business VChannel can
// look like a physical channel. Called under b.mu or before publication.
func (b *broadcastTask) hasDataViewBarrier() bool {
	h := b.header()
	return !b.msg.IsPChannelLevel() && h.AckMode == message.BroadcastAckModeBarrier &&
		slices.ContainsFunc(h.VChannels, func(ch string) bool { return !funcutil.IsControlChannel(ch) })
}

// A replica uses its local VChannel for both preparation and exact recovery.
func barrierCollectionID(ch string) (int64, error) {
	_, id, _, err := funcutil.ParseVChannel(ch)
	if err != nil {
		return 0, err
	}
	if id == 0 {
		return 0, merr.WrapErrServiceInternalMsg("invalid collection ID in BARRIER channel %q", ch)
	}
	return id, nil
}

func (source *DataViewSource) pin(ctx context.Context, kind message.MessageTypeWithVersion, ch string) (qviews.DataViewRef, error) {
	id, err := barrierCollectionID(ch)
	if err != nil {
		return nil, err
	}
	if source == nil {
		return nil, merr.WrapErrServiceNotReadyMsg("DataView source is not attached")
	}
	return source.Pin(ctx, kind, id, nil)
}

// Called under b.mu or before publishing the task.
func (b *broadcastTask) needsDataViews() bool {
	return b.dataViews == nil && b.hasDataViewBarrier() &&
		b.task.State != streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE &&
		b.task.State != streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE
}

func (b *broadcastTask) attachDataViews(ctx context.Context, source *DataViewSource) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.needsDataViews() {
		return nil
	}
	msg, h := b.msg, b.header()
	for i, cp := range b.task.AckedCheckpoints {
		ch := h.VChannels[i]
		// Legacy Truncate checkpoints carry only the cut. Never sample a new
		// version for a durable ACK. Snapshot validates its versions in AckAll.
		if cp.GetAckDataVersion() == nil || b.dataViewRefs[ch] != nil || funcutil.IsControlChannel(ch) {
			continue
		}
		id, err := barrierCollectionID(ch)
		if err != nil {
			return err
		}
		b.mu.Unlock()
		ref, err := source.Pin(ctx, b.messageTypeWithVersion, id, cp.AckDataVersion)
		if err == nil && ref == nil && source.CheckMissing != nil {
			err = source.CheckMissing(ctx, msg, id, cp.AckDataVersion)
		}
		b.mu.Lock()
		if err != nil {
			return err
		}
		if ref != nil {
			b.holdDataViewRef(ch, ref)
		} else if source.CheckMissing == nil {
			return merr.WrapErrDataIntegrityMsg("collection %d missing ACK DataView %v", id, cp.AckDataVersion)
		}
	}
	b.dataViews = source
	if isAllDone(b.task) && !b.dirty {
		b.closeAllAcked()
	}
	return nil
}

func (b *broadcastTask) holdDataViewRef(channel string, ref qviews.DataViewRef) {
	if b.dataViewRefs == nil {
		b.dataViewRefs = make(map[string]qviews.DataViewRef)
	}
	b.dataViewRefs[channel] = ref
}

// Detach under the task lock. Deref may wait on the collection mutation lock.
func (b *broadcastTask) releaseDataViewRefs() {
	b.mu.Lock()
	refs := b.dataViewRefs
	b.dataViewRefs = nil
	b.mu.Unlock()
	for _, ref := range refs {
		if ref != nil {
			ref.Deref()
		}
	}
}
