package broadcaster

import (
	"context"
	"maps"
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

type dataViewPin struct {
	version *viewpb.DataVersion
	release func()
}

// AttachDataViewAnchor runs after DataCoord recovery and before GC or RPC admission.
func (bm *broadcastTaskManager) AttachDataViewAnchor(ctx context.Context, anchor DataViewAnchor) error {
	bm.mu.Lock()
	bm.anchor = anchor
	tasks := slices.Collect(maps.Values(bm.tasks))
	bm.mu.Unlock()
	for _, task := range tasks {
		if err := task.attachDataViewAnchor(ctx, anchor); err != nil {
			return err
		}
	}
	return nil
}

func (b *broadcastTask) attachDataViewAnchor(ctx context.Context, anchor DataViewAnchor) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.anchor = anchor
	h := b.header()
	if h.DataViewCollectionID == 0 || b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE || b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE {
		return nil
	}
	for i, cp := range b.task.AckedCheckpoints {
		ch := h.VChannels[i]
		if cp.GetAckDataVersion() == nil || b.dataViewPins[ch] != nil || funcutil.IsControlChannel(ch) {
			continue
		}
		release, err := anchor.PinExact(ctx, h.DataViewCollectionID, cp.AckDataVersion)
		if err != nil {
			return err
		}
		if release != nil {
			b.holdPin(ch, release)
		}
	}
	return nil
}

func (b *broadcastTask) holdPin(channel string, release func()) {
	if b.dataViewPins == nil {
		b.dataViewPins = make(map[string]func())
	}
	b.dataViewPins[channel] = release
}

func (b *broadcastTask) releaseDataViewPinsLocked() {
	for _, release := range b.dataViewPins {
		release()
	}
	clear(b.dataViewPins)
	for _, pin := range b.pendingAckDataVersion {
		pin.release()
	}
	clear(b.pendingAckDataVersion)
}
