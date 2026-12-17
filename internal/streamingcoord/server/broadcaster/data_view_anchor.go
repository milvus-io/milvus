package broadcaster

import (
	"context"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// AttachDataViewAnchor restores outstanding references after DataCoord recovery
// and before GC or RPC admission. A failed attachment can be retried.
func (bm *broadcastTaskManager) AttachDataViewAnchor(ctx context.Context, anchor DataViewAnchor) error {
	bm.mu.Lock()
	bm.anchor = anchor
	bm.mu.Unlock()
	for _, task := range bm.snapshotBroadcastTasks() {
		if err := task.attachDataViewAnchor(ctx, anchor); err != nil {
			return err
		}
	}
	return nil
}

func (b *broadcastTask) attachDataViewAnchor(ctx context.Context, anchor DataViewAnchor) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	h := b.header()
	if h.DataViewCollectionID == 0 || b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE ||
		b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE {
		return nil
	}
	for i, ch := range h.VChannels {
		cp := b.task.AckedCheckpoints[i]
		if b.task.AckedVchannelBitmap[i] == 0 && cp.GetTimeTick() == 0 {
			continue
		}
		if cp.GetTimeTick() == 0 || b.task.AckedVchannelBitmap[i] == 0 || (!funcutil.IsControlChannel(ch) && cp.AckDataVersion == nil) {
			return merr.WrapErrDataIntegrityMsg("broadcast %d missing DataView checkpoint for %s", h.BroadcastID, ch)
		}
		if funcutil.IsControlChannel(ch) || b.dataViewPins[ch] != nil {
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
	b.anchor = anchor
	if !b.dirty && isAllDone(b.task) {
		b.closeAllAcked()
	}
	return nil
}

// ackAnchored runs one capture per VChannel. Other shards can publish their ACKs
// while this one waits for the local DataView or validates its files.
func (b *broadcastTask) ackAnchored(ctx context.Context, id int64, msg message.ImmutableMessage) error {
	callback, err := registry.ResolveMessageAckOnceMetaCallback(ctx, b.messageTypeWithVersion)
	if err != nil {
		return err
	}

	ch := msg.VChannel()
	b.mu.Lock()
	for b.ackInFlight[ch] != nil {
		done := b.ackInFlight[ch]
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
			b.mu.Lock()
		}
	}
	anchor := b.anchor
	if anchor == nil {
		b.mu.Unlock()
		return merr.WrapErrServiceNotReadyMsg("DataView anchor is not recovered")
	}
	idx := findIdxOfVChannel(ch, b.header().VChannels)
	if b.task.AckedCheckpoints[idx].GetTimeTick() != 0 {
		// Retry an uncertain catalog write with the original pin and metadata.
		defer b.mu.Unlock()
		return b.persistAckLocked(ctx)
	}
	if b.ackInFlight == nil {
		b.ackInFlight = make(map[string]chan struct{})
	}
	b.ackInFlight[ch] = make(chan struct{})
	b.mu.Unlock()

	var version *viewpb.DataVersion
	var release func()
	var metadata *anypb.Any
	if !funcutil.IsControlChannel(ch) {
		version, release, err = anchor.PinLatest(ctx, id)
	}
	if err == nil && callback != nil {
		metadata, err = callback(ctx, msg, proto.CloneOf(version))
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	close(b.ackInFlight[ch])
	delete(b.ackInFlight, ch)
	if err != nil {
		if release != nil {
			release()
		}
		return err
	}
	if release != nil {
		b.holdPin(ch, release)
	}
	b.copyAndSetAckedCheckpoints(msg)
	cp := b.task.AckedCheckpoints[idx]
	cp.AckDataVersion, cp.AckOnceMeta = version, metadata
	return b.persistAckLocked(ctx)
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
}

// A consuming ACK runs in WAL order. On a replica an earlier shard ACK can
// still be waiting for AckAll to publish its segment changes. Let the consumer
// retry under its local fence, without holding up control or other VChannels.
func (bm *broadcastTaskManager) checkPriorShardPublication(msg message.ImmutableMessage) error {
	for _, task := range bm.snapshotBroadcastTasks() {
		switch task.MessageTypeWithVersion() {
		case message.MessageTypeCommitImportV2, message.MessageTypeDropPartitionV1, message.MessageTypeTruncateCollectionV2:
			select {
			case <-task.done:
				continue
			default:
			}
			tick := task.shardAckTimeTick(msg.VChannel())
			if tick != 0 && tick < msg.TimeTick() {
				return merr.WrapErrServiceNotReadyMsg("waiting for %s publication at %d on %s", task.MessageTypeWithVersion(), tick, msg.VChannel())
			}
		}
	}
	return nil
}

func (b *broadcastTask) shardAckTimeTick(channel string) uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if i := findIdxOfVChannel(channel, b.header().VChannels); i >= 0 {
		return b.task.AckedCheckpoints[i].GetTimeTick()
	}
	return 0
}
