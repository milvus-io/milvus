package broadcaster

import (
	"context"
	"fmt"
	"sync"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// newBroadcastTaskFromProto creates a new broadcast task from the proto.
func newBroadcastTaskFromProto(proto *streamingpb.BroadcastTask, metrics *broadcasterMetrics, ackCallbackScheduler *ackCallbackScheduler) *broadcastTask {
	msg := message.NewBroadcastMutableMessageBeforeAppend(proto.Message.Payload, proto.Message.Properties)
	m := metrics.NewBroadcastTask(msg.MessageType(), proto.GetState(), msg.BroadcastHeader().ResourceKeys.Collect())

	fixAckInfoFromProto(proto, len(msg.BroadcastHeader().VChannels))

	bt := &broadcastTask{
		mu:                     sync.Mutex{},
		taskMetricsGuard:       m,
		msg:                    msg,
		schemaCollectionID:     schemaTargetCollectionID(msg),
		messageTypeWithVersion: msg.MessageTypeWithVersion(),
		idempotencyScope:       idempotencyScopeOfMessage(msg),
		task:                   proto,
		dirty:                  false, // the task is recovered from the recovery info, so it's persisted.
		ackCallbackScheduler:   ackCallbackScheduler,
		done:                   make(chan struct{}),
		allAcked:               make(chan struct{}),
		allAckedClosed:         false,
	}
	if isAllDone(bt.task) {
		bt.closeAllAcked()
	}
	if proto.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE {
		close(bt.done)
	}
	return bt
}

// fixAckInfoFromProto fixes the recovery info of the broadcast task.
// because the zero value of the repeated field and bytes field in proto is ignored or treated as empty value but not nil pointer,
// so we need to fix the recovery info of the broadcast task from proto to keep the consistency of memory state.
func fixAckInfoFromProto(proto *streamingpb.BroadcastTask, vchannelCount int) {
	bitmap := make([]byte, vchannelCount)
	copy(bitmap, proto.AckedVchannelBitmap)

	checkpoints := make([]*streamingpb.AckedCheckpoint, vchannelCount)
	for i, cp := range proto.AckedCheckpoints {
		if cp != nil && cp.TimeTick == 0 {
			cp = nil
		}
		checkpoints[i] = cp
	}
	proto.AckedVchannelBitmap = bitmap
	proto.AckedCheckpoints = checkpoints
}

// newBroadcastTaskFromBroadcastMessage creates a new broadcast task from the broadcast message.
func newBroadcastTaskFromBroadcastMessage(msg message.BroadcastMutableMessage, metrics *broadcasterMetrics, ackCallbackScheduler *ackCallbackScheduler) *broadcastTask {
	m := metrics.NewBroadcastTask(msg.MessageType(), streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING, msg.BroadcastHeader().ResourceKeys.Collect())
	header := msg.BroadcastHeader()
	bt := &broadcastTask{
		Binder:                 mlog.Binder{},
		taskMetricsGuard:       m,
		mu:                     sync.Mutex{},
		msg:                    msg,
		schemaCollectionID:     schemaTargetCollectionID(msg),
		messageTypeWithVersion: msg.MessageTypeWithVersion(),
		idempotencyScope:       idempotencyScopeOfMessage(msg),
		task: &streamingpb.BroadcastTask{
			Message:             msg.IntoMessageProto(),
			State:               streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING,
			AckedVchannelBitmap: make([]byte, len(header.VChannels)),
			AckedCheckpoints:    make([]*streamingpb.AckedCheckpoint, len(header.VChannels)),
		},
		dirty:                true,
		ackCallbackScheduler: ackCallbackScheduler,
		done:                 make(chan struct{}),
		allAcked:             make(chan struct{}),
		allAckedClosed:       false,
	}
	return bt
}

// newBroadcastTaskFromImmutableMessage creates a new broadcast task from the immutable message.
func newBroadcastTaskFromImmutableMessage(msg message.ImmutableMessage, metrics *broadcasterMetrics, ackCallbackScheduler *ackCallbackScheduler) *broadcastTask {
	broadcastMsg := msg.IntoBroadcastMutableMessage()
	task := newBroadcastTaskFromBroadcastMessage(broadcastMsg, metrics, ackCallbackScheduler)
	// if the task is created from the immutable message, it already has been broadcasted, so transfer its state into recovered.
	task.task.State = streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED
	task.ObserveStateChanged(streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED)
	return task
}

// broadcastTask is the state of the broadcast task.
type broadcastTask struct {
	mlog.Binder
	*taskMetricsGuard

	// Immutable collection index key; zero for tasks without schema intent.
	schemaCollectionID     int64
	schemaTasks            *schemaTaskIndex           // set by the manager before publication; contains durable snapshots only.
	schemaForTarget        *schemapb.CollectionSchema // lazily decoded and immutable; protected by mu.
	mu                     sync.Mutex
	msg                    message.BroadcastMutableMessage // protected by mu since MarkIgnore may mutate it.
	messageTypeWithVersion message.MessageTypeWithVersion  // immutable after construction; safe to read without mu.
	idempotencyScope       string                          // immutable; MarkIgnore only changes the replication header.
	task                   *streamingpb.BroadcastTask
	anchor                 DataViewAnchor
	pendingAckDataVersion  map[string]dataViewPin
	dataViewPins           map[string]func()
	pendingAckMeta         map[string]*anypb.Any    // successful callbacks retained across uncertain saves.
	ackOnceInFlight        map[string]chan struct{} // protected by mu; business work runs outside mu.
	dirty                  bool                     // a flag to indicate that the task has been modified and needs to be saved into the recovery info.
	done                   chan struct{}
	allAcked               chan struct{}
	allAckedClosed         bool
	guards                 *lockGuards // set before publication, retained through durable completion.
	ackCallbackScheduler   *ackCallbackScheduler
	// a flag to indicate that the join ack callback is scheduled.
	joinAckCallbackScheduled bool
}

// SetLogger sets the logger of the broadcast task.
func (b *broadcastTask) SetLogger(logger *mlog.Logger) {
	b.Binder.SetLogger(logger)
}

// WithResourceKeyLockGuards sets the lock guards for the broadcast task.
func (b *broadcastTask) WithResourceKeyLockGuards(guards *lockGuards) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.guards != nil {
		panic("broadcast task already has lock guards")
	}
	b.guards = guards
}

// BroadcastResult returns the broadcast result of the broadcast task.
func (b *broadcastTask) BroadcastResult() (message.BroadcastMutableMessage, map[string]*types.AppendResult) {
	b.mu.Lock()
	defer b.mu.Unlock()

	msg, result, acked := b.broadcastResult()
	if !acked {
		panic("unreachable: BroadcastResult is called before the broadcast task is acked")
	}
	return msg, result
}

// broadcastResult zips the vchannels of the task with their acked checkpoints.
// Returns acked=false and a nil result when any vchannel has no checkpoint yet.
// Caller must hold b.mu.
func (b *broadcastTask) broadcastResult() (message.BroadcastMutableMessage, map[string]*types.AppendResult, bool) {
	vchannels := b.header().VChannels
	result := make(map[string]*types.AppendResult, len(vchannels))
	for idx, vchannel := range vchannels {
		if b.task.AckedCheckpoints == nil {
			// forward compatible with the old version.
			result[vchannel] = &types.AppendResult{
				MessageID:              nil,
				LastConfirmedMessageID: nil,
				TimeTick:               0,
			}
			continue
		}
		cp := b.task.AckedCheckpoints[idx]
		if cp == nil || cp.TimeTick == 0 {
			return b.msg, nil, false
		}
		result[vchannel] = &types.AppendResult{
			MessageID:              message.MustUnmarshalMessageID(cp.MessageId),
			LastConfirmedMessageID: message.MustUnmarshalMessageID(cp.LastConfirmedMessageId),
			TimeTick:               cp.TimeTick,
			AckDataVersion:         proto.CloneOf(cp.AckDataVersion),
		}
	}
	return b.msg, result, true
}

// Header returns the header of the broadcast task.
// Must acquire b.mu because MarkIgnore may replace b.msg concurrently.
func (b *broadcastTask) Header() *message.BroadcastHeader {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.header()
}

// header returns the header without acquiring the lock.
// Caller must hold b.mu.
func (b *broadcastTask) header() *message.BroadcastHeader {
	return b.msg.BroadcastHeader()
}

// IdempotencyScope returns the idempotency scope of the message of the broadcast task.
// The identity never changes, even when MarkIgnore replaces the message.
func (b *broadcastTask) IdempotencyScope() string {
	return b.idempotencyScope
}

// BroadcastMessage returns the message of the broadcast task.
// Must acquire b.mu because MarkIgnore may replace b.msg concurrently.
func (b *broadcastTask) BroadcastMessage() message.BroadcastMutableMessage {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.msg
}

// ControlChannelTimeTick returns the time tick of the control channel.
func (b *broadcastTask) ControlChannelTimeTick() uint64 {
	for idx, vc := range b.Header().VChannels {
		if funcutil.IsControlChannel(vc) {
			return b.task.AckedCheckpoints[idx].TimeTick
		}
	}
	return 0
}

// State returns the State of the broadcast task.
func (b *broadcastTask) State() streamingpb.BroadcastTaskState {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.task.State
}

// PendingBroadcastMessages returns the pending broadcast message of current broadcast.
// If the vchannel is already acked, it will be filtered out.
func (b *broadcastTask) PendingBroadcastMessages() []message.MutableMessage {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.pendingBroadcastMessages()
}

// pendingBroadcastMessages returns pending messages without acquiring b.mu.
// Caller must hold b.mu.
func (b *broadcastTask) pendingBroadcastMessages() []message.MutableMessage {
	msg := message.NewBroadcastMutableMessageBeforeAppend(b.task.Message.Payload, b.task.Message.Properties)
	msgs := msg.SplitIntoMutableMessage()
	// filter out the vchannel that has been acked.
	pendingMessages := make([]message.MutableMessage, 0, len(msgs))
	for i, msg := range msgs {
		if b.task.AckedVchannelBitmap[i] != 0 || (b.task.AckedCheckpoints != nil && b.task.AckedCheckpoints[i] != nil) {
			continue
		}
		pendingMessages = append(pendingMessages, msg)
	}
	return pendingMessages
}

// HasPendingMessagesInIncompleteState atomically checks whether this task is
// eligible for force-promote recovery and still has messages to broadcast.
func (b *broadcastTask) HasPendingMessagesInIncompleteState() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.task.State != streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING &&
		b.task.State != streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED {
		return false
	}
	return len(b.pendingBroadcastMessages()) > 0
}

// MessageTypeWithVersion returns the immutable message type cached when the
// task is constructed. MarkIgnore may replace b.msg but never changes its type.
func (b *broadcastTask) MessageTypeWithVersion() message.MessageTypeWithVersion {
	return b.messageTypeWithVersion
}

// PendingSchemaFileResourceSnapshot returns the collection and file resource
// IDs referenced by a collection schema creation/update task that is neither
// a tombstone nor a tombstone being dropped (DONE).
func (b *broadcastTask) PendingSchemaFileResourceSnapshot() (int64, []int64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE ||
		b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE {
		return 0, nil, false
	}
	switch b.messageTypeWithVersion {
	case message.MessageTypeCreateCollectionV1:
		createMsg, err := message.AsMutableCreateCollectionMessageV1(b.msg)
		if err != nil {
			return 0, nil, false
		}
		ids := createMsg.MustBody().CollectionSchema.GetFileResourceIds()
		return createMsg.Header().CollectionId, append([]int64(nil), ids...), true
	case message.MessageTypeAlterCollectionV2:
		alterMsg, err := message.AsMutableAlterCollectionMessageV2(b.msg)
		if err != nil {
			return 0, nil, false
		}
		ids := alterMsg.MustBody().GetUpdates().GetSchema().GetFileResourceIds()
		return alterMsg.Header().CollectionId, append([]int64(nil), ids...), true
	case message.MessageTypeRestoreSnapshotV2:
		restoreMsg := message.MustAsMutableRestoreSnapshotMessageV2(b.msg)
		collection := restoreMsg.MustBody().GetCollection()
		if collection == nil {
			return 0, nil, false // Legacy Restore does not own a creation recipe.
		}
		ids := collection.GetCollectionSchema().GetFileResourceIds()
		return restoreMsg.Header().GetCollectionId(), append([]int64(nil), ids...), true
	default:
		return 0, nil, false
	}
}

// IsAlterReplicateConfigMessage returns true if this task is an AlterReplicateConfig message.
func (b *broadcastTask) IsAlterReplicateConfigMessage() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.msg.MessageType() == message.MessageTypeAlterReplicateConfig
}

// IsForcePromoteMessage returns true if this task is a force promote AlterReplicateConfig message.
func (b *broadcastTask) IsForcePromoteMessage() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.msg.MessageType() != message.MessageTypeAlterReplicateConfig {
		return false
	}
	alterMsg, err := message.AsMutableAlterReplicateConfigMessageV2(b.msg)
	if err != nil {
		return false
	}
	return alterMsg.Header().ForcePromote
}

// MarkIgnore marks the task's message header with ignore=true in memory.
// This is used for force promote to mark incomplete AlterReplicateConfig messages as ignored.
// This is a memory-only operation — no etcd persistence needed because:
// 1. The ignore flag only needs to take effect during the subsequent ack callback in the same process.
// 2. If the coordinator crashes, force promote must be re-executed anyway.
func (b *broadcastTask) MarkIgnore() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	// Deep copy properties to avoid mutating the map shared by the old b.msg.
	// Without this copy, concurrent readers of the old b.msg (e.g., doAckCallback
	// reading BroadcastHeader via properties.Get) would race with the Set below.
	origProps := b.task.Message.Properties
	copiedProps := make(map[string]string, len(origProps))
	for k, v := range origProps {
		copiedProps[k] = v
	}

	// Parse the message as AlterReplicateConfig using the copied properties
	msg := message.NewBroadcastMutableMessageBeforeAppend(b.task.Message.Payload, copiedProps)
	alterMsg, err := message.AsBroadcastAlterReplicateConfigMessageV2(msg)
	if err != nil {
		return merr.Wrap(err, "failed to parse message as AlterReplicateConfigMessage")
	}

	// Get current header and set ignore to true
	header := alterMsg.Header()
	header.Ignore = true
	alterMsg.OverwriteHeader(header)

	updatedMsg := alterMsg.BroadcastMessage()

	// Update the task's in-memory message
	b.task.Message = updatedMsg.IntoMessageProto()
	b.msg = updatedMsg
	return nil
}

// InitializeRecovery initializes the recovery of the broadcast task.
func (b *broadcastTask) InitializeRecovery(ctx context.Context) error {
	if err := b.waitResourceAcquisition(ctx); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	if err := b.saveTaskIfDirty(ctx, b.Logger()); err != nil {
		return err
	}
	return nil
}

// GetImmutableMessageFromVChannel gets the immutable message from the vchannel.
func (b *broadcastTask) GetImmutableMessageFromVChannel(vchannel string) message.ImmutableMessage {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.getImmutableMessageFromVChannel(vchannel, nil)
}

func (b *broadcastTask) getImmutableMessageFromVChannel(vchannel string, result *types.AppendResult) message.ImmutableMessage {
	msg := message.NewBroadcastMutableMessageBeforeAppend(b.task.Message.Payload, b.task.Message.Properties)
	msgs := msg.SplitIntoMutableMessage()
	for _, msg := range msgs {
		if msg.VChannel() == vchannel {
			timetick := uint64(0)
			var messageID message.MessageID
			var lastConfirmedMessageID message.MessageID
			if result != nil {
				messageID = result.MessageID
				timetick = result.TimeTick
				lastConfirmedMessageID = result.LastConfirmedMessageID
			}
			// The legacy message don't have last confirmed message id/timetick/message id,
			// so we just mock a unsafely message here.
			if lastConfirmedMessageID == nil {
				return msg.WithTimeTick(timetick).WithLastConfirmedUseMessageID().IntoImmutableMessage(messageID)
			}
			return msg.WithTimeTick(timetick).WithLastConfirmed(lastConfirmedMessageID).IntoImmutableMessage(messageID)
		}
	}
	return nil
}

// Ack acknowledges the message at the specified vchannel.
// return true if all the vchannels are acked at first time, false if not.
func (b *broadcastTask) Ack(ctx context.Context, msgs message.ImmutableMessage) (err error) {
	if err := b.waitResourceAcquisition(ctx); err != nil {
		return err
	}
	callback, err := registry.ResolveMessageAckOnceMetaCallback(ctx, b.messageTypeWithVersion)
	if err != nil {
		return err
	}

	return b.ack(ctx, callback, msgs)
}

// prepareAckOnce serializes duplicate attempts per shard, without holding the
// Task mutex during business IO. CChannel can establish order while a shard is
// waiting for earlier Import/Restore preparation on the coordinator.
func (b *broadcastTask) prepareAckOnce(ctx context.Context, callback registry.ResolvedMessageAckOnceMetaCallback, msg message.ImmutableMessage) error {
	channel := msg.VChannel()
	for {
		b.mu.Lock()
		idx := findIdxOfVChannel(channel, b.header().VChannels)
		if idx < 0 {
			b.mu.Unlock()
			panic("ACK channel is not in broadcast")
		}
		_, prepared := b.pendingAckMeta[channel]
		if b.task.AckedCheckpoints[idx].GetTimeTick() != 0 || prepared {
			b.mu.Unlock()
			return nil
		}
		if done := b.ackOnceInFlight[channel]; done != nil {
			b.mu.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if b.ackOnceInFlight == nil {
			b.ackOnceInFlight = make(map[string]chan struct{})
		}
		done := make(chan struct{})
		b.ackOnceInFlight[channel] = done
		collectionID, anchor := b.header().DataViewCollectionID, b.anchor
		replicated := b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED
		b.mu.Unlock()
		var metadata *anypb.Any
		var err error
		var pin dataViewPin
		if replicated {
			err = b.schemaTasks.checkShardCreation(msg)
		}
		if err == nil && collectionID > 0 && !funcutil.IsControlChannel(channel) {
			if anchor == nil {
				err = merr.WrapErrServiceNotReadyMsg("DataView anchor is not attached")
			} else {
				pin.version, pin.release, err = anchor.PinLatest(ctx, collectionID)
			}
		}
		if err == nil && callback != nil {
			metadata, err = callback(ctx, msg, proto.CloneOf(pin.version))
		}
		if err != nil && pin.release != nil {
			pin.release()
		}
		b.mu.Lock()
		if err == nil {
			if b.pendingAckMeta == nil {
				b.pendingAckMeta = make(map[string]*anypb.Any)
			}
			b.pendingAckMeta[channel] = metadata
			if pin.release != nil {
				if b.pendingAckDataVersion == nil {
					b.pendingAckDataVersion = make(map[string]dataViewPin)
				}
				b.pendingAckDataVersion[channel] = pin
			}
		}
		delete(b.ackOnceInFlight, channel)
		close(done)
		b.mu.Unlock()
		return err
	}
}

func (b *broadcastTask) ack(ctx context.Context, callback registry.ResolvedMessageAckOnceMetaCallback, msgs ...message.ImmutableMessage) (err error) {
	for _, msg := range msgs {
		if err := b.prepareAckOnce(ctx, callback, msg); err != nil {
			return err
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	isControlChannelAcked := b.copyAndSetAckedCheckpoints(msgs...)
	for channel, metadata := range b.pendingAckMeta {
		idx := findIdxOfVChannel(channel, b.header().VChannels)
		if cp := b.task.AckedCheckpoints[idx]; cp.GetTimeTick() != 0 {
			cp.AckOnceMeta = metadata
			cp.AckDataVersion = b.pendingAckDataVersion[channel].version
		}
	}
	if err := b.saveTaskIfDirty(ctx, b.Logger()); err != nil {
		return err
	}
	for channel := range b.pendingAckMeta {
		if b.task.AckedCheckpoints[findIdxOfVChannel(channel, b.header().VChannels)].GetTimeTick() != 0 {
			if pin, ok := b.pendingAckDataVersion[channel]; ok {
				b.holdPin(channel, pin.release)
				delete(b.pendingAckDataVersion, channel)
			}
			delete(b.pendingAckMeta, channel)
		}
	}
	allDone := isAllDone(b.task)
	if (isControlChannelAcked || allDone) && !b.joinAckCallbackScheduled {
		// after 2.6.5, the control channel is always broadcasted, it's used to determine the order of the ack callback operations.
		// so if the control channel is acked, it should be added to the ack callback scheduler.
		//
		// allDone is for the compatibility only for the operation before 2.6.5, the control channel is not broadcasted,
		b.ackCallbackScheduler.AddTask(b)
		b.joinAckCallbackScheduled = true
	}
	if allDone {
		b.closeAllAcked()
	}
	return nil
}

// closeAllAcked closes the allAcked channel.
func (b *broadcastTask) closeAllAcked() {
	if b.allAckedClosed {
		return
	}
	close(b.allAcked)
	b.allAckedClosed = true
}

// hasControlChannel checks if the control channel is broadcasted.
// for the operation since 2.6.5, the control channel is always broadcasted.
// so it's just a dummy function for compatibility.
func (b *broadcastTask) isControlChannelAcked() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for idx, vc := range b.header().VChannels {
		if funcutil.IsControlChannel(vc) && b.task.AckedCheckpoints[idx] != nil {
			return true
		}
	}
	return false
}

// BlockUntilDone blocks until the broadcast task is done.
func (b *broadcastTask) BlockUntilDone(ctx context.Context) (*types.BroadcastAppendResult, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-b.done:
		_, result := b.BroadcastResult()
		return &types.BroadcastAppendResult{
			BroadcastID:   b.Header().BroadcastID,
			AppendResults: result,
		}, nil
	}
}

// BlockUntilAllAck blocks until all the vchannels are acked.
func (b *broadcastTask) BlockUntilAllAck(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.allAcked:
		return nil
	}
}

// copyAndSetAckedCheckpoints copies the task and set the acked checkpoints.
func (b *broadcastTask) copyAndSetAckedCheckpoints(msgs ...message.ImmutableMessage) (isControlChannelAcked bool) {
	task := proto.Clone(b.task).(*streamingpb.BroadcastTask)
	for _, msg := range msgs {
		vchannel := msg.VChannel()
		idx := findIdxOfVChannel(vchannel, b.header().VChannels)
		if idx < 0 {
			panic(fmt.Sprintf("broadcast task invariant violated: vchannel %s not in task's own VChannels list", vchannel))
		}
		if len(task.AckedVchannelBitmap) == 0 {
			task.AckedVchannelBitmap = make([]byte, len(b.header().VChannels))
		}
		if len(task.AckedCheckpoints) == 0 {
			task.AckedCheckpoints = make([]*streamingpb.AckedCheckpoint, len(b.header().VChannels))
		}
		if funcutil.IsControlChannel(vchannel) {
			isControlChannelAcked = true
		}
		if cp := task.AckedCheckpoints[idx]; cp != nil && cp.TimeTick != 0 {
			// after proto.Clone, the cp is always not nil, so we also need to check the time tick.
			continue
		}
		// the ack result is dirty, so we need to set the dirty flag to true.
		b.dirty = true
		task.AckedVchannelBitmap[idx] = 1
		task.AckedCheckpoints[idx] = &streamingpb.AckedCheckpoint{
			MessageId:              msg.MessageID().IntoProto(),
			LastConfirmedMessageId: msg.LastConfirmedMessageID().IntoProto(),
			TimeTick:               msg.TimeTick(),
		}
		if funcutil.IsControlChannel(vchannel) {
			isControlChannelAcked = true
		}
	}
	// update current task state.
	b.task = task
	return isControlChannelAcked
}

// findIdxOfVChannel finds the index of the vchannel in the broadcast task's
// VChannels list, returning -1 if not present. By construction the vchannel
// must be present (it came from the task's own messages); callers panic on
// -1 because that signals a task-invariant violation.
func findIdxOfVChannel(vchannel string, vchannels []string) int {
	for i, channelName := range vchannels {
		if channelName == vchannel {
			return i
		}
	}
	return -1
}

// FastAck trigger a fast ack operation when the broadcast operation is done.
func (b *broadcastTask) FastAck(ctx context.Context, broadcastResult map[string]*types.AppendResult) error {
	// Broadcast operation is done.
	b.mu.Lock()
	b.ObserveBroadcastDone()

	if b.header().AckMode != message.BroadcastAckModeNone {
		// SYNC_UP and BARRIER require a consuming-side ACK.
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()

	// Callback registration may depend on coordinator startup. Never wait for
	// that future while holding the task lock.
	callback, err := registry.ResolveMessageAckOnceMetaCallback(ctx, b.messageTypeWithVersion)
	if err != nil {
		return err
	}

	b.mu.Lock()

	// because we need to wait for the streamingnode to ack the message,
	// however, if the message is already write into wal, the message is determined,
	// so we can make a fast ack operation here to speed up the ack operation.
	msgs := make([]message.ImmutableMessage, 0, len(broadcastResult))
	for vchannel := range broadcastResult {
		msgs = append(msgs, b.getImmutableMessageFromVChannel(vchannel, broadcastResult[vchannel]))
	}
	b.mu.Unlock()
	return b.ack(ctx, callback, msgs...)
}

// canDropTombstone requires every local broadcast copy to be strictly behind
// its PChannel's durable replay checkpoint. ACK/callback completion alone does
// not establish this boundary, for either primary or replicated tasks.
func (b *broadcastTask) canDropTombstone(checkpoints map[string]*streamingpb.WALCheckpoint) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for idx, vchannel := range b.header().VChannels {
		acked := b.task.AckedCheckpoints[idx]
		if acked.GetTimeTick() == 0 {
			// Legacy tasks without positions cannot prove they are safe to remove.
			return false
		}
		if checkpoints[funcutil.ToPhysicalChannel(vchannel)].GetTimeTick() <= acked.GetTimeTick() {
			return false
		}
	}
	return true
}

// markTombstoneDropped marks the task DONE before its tombstone is deleted from
// recovery storage.
func (b *broadcastTask) markTombstoneDropped() {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE {
		return // A retry after a failed deletion.
	}
	b.task.State = streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE
	b.ObserveStateChanged(b.task.State)
}

// isAllDone check if all the vchannels are acked.
func isAllDone(task *streamingpb.BroadcastTask) bool {
	for _, acked := range task.AckedVchannelBitmap {
		if acked == 0 {
			return false
		}
	}
	return true
}

// ackedCount returns the count of the acked vchannels.
func ackedCount(task *streamingpb.BroadcastTask) int {
	count := 0
	for _, acked := range task.AckedVchannelBitmap {
		count += int(acked)
	}
	return count
}

// MarkAckCallbackDone marks the ack callback is done.
func (b *broadcastTask) MarkAckCallbackDone(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.task.State != streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE {
		b.task.State = streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE
		b.dirty = true
	}
	return b.saveTaskIfDirty(ctx, b.Logger())
}

// saveTaskIfDirty saves the broadcast task recovery info if the task is dirty.
func (b *broadcastTask) saveTaskIfDirty(ctx context.Context, logger *mlog.Logger) error {
	if !b.dirty {
		return nil
	}
	logger = logger.With(mlog.String("state", b.task.State.String()), mlog.Int("ackedVChannelCount", ackedCount(b.task)))
	if err := resource.Resource().StreamingCatalog().SaveBroadcastTask(ctx, b.header().BroadcastID, b.task); err != nil {
		logger.Warn(ctx, "save broadcast task failed", mlog.FieldMessage(b.msg), mlog.Err(err))
		if ctx.Err() == nil && b.header().DataViewCollectionID == 0 {
			panic("critical error: the save broadcast task is failed before the context is done")
		}
		return err
	}
	b.dirty = false
	if b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE {
		b.releaseDataViewPinsLocked()
		select {
		case <-b.done:
		default:
			close(b.done)
		}
	}
	if b.guards != nil && b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE {
		b.guards.Release()
	}
	if b.schemaTasks != nil {
		b.schemaTasks.update(b)
	}
	b.ObserveStateChanged(b.task.State)
	logger.Info(ctx, "save broadcast task done", mlog.FieldMessage(b.msg))
	return nil
}

// waitResourceAcquisition drains prior local critical sections outside the task
// lock. Pending DDL reservations prevent later local work from overtaking it.
func (b *broadcastTask) waitResourceAcquisition(ctx context.Context) error {
	if b.guards == nil {
		return nil
	}
	return b.guards.Wait(ctx)
}

// AckOnceMetadata returns the committed per-shard results for AckAll. The task's
// all-ACK signal is published only after the same KV save as these values.
func (b *broadcastTask) AckOnceMetadata() map[string]*anypb.Any {
	b.mu.Lock()
	defer b.mu.Unlock()
	result := make(map[string]*anypb.Any)
	for i, channel := range b.header().VChannels {
		if metadata := b.task.AckedCheckpoints[i].GetAckOnceMeta(); metadata != nil {
			result[channel] = proto.Clone(metadata).(*anypb.Any)
		}
	}
	return result
}
