package broadcaster

import (
	"context"
	"fmt"
	"maps"
	"sync"

	"github.com/cenkalti/backoff/v4"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/internal/views/qviews"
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
	proto.AckedVchannelBitmap = bitmap
	proto.AckedCheckpoints = normalizeCheckpoints(proto.AckedCheckpoints, vchannelCount)
	proto.ObservedCheckpoints = normalizeCheckpoints(proto.ObservedCheckpoints, vchannelCount)
}

func normalizeCheckpoints(cps []*streamingpb.AckedCheckpoint, count int) []*streamingpb.AckedCheckpoint {
	if len(cps) != count {
		resized := make([]*streamingpb.AckedCheckpoint, count)
		copy(resized, cps)
		cps = resized
	}
	for i, cp := range cps {
		if cp.GetTimeTick() == 0 {
			cps[i] = nil
		}
	}
	return cps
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
			ObservedCheckpoints: make([]*streamingpb.AckedCheckpoint, len(header.VChannels)),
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

	// Set before publication for collection-scoped broadcasts.
	collectionID int64
	pending      *pendingBroadcastIndex

	// Immutable collection index key; zero for tasks without schema intent.
	schemaCollectionID     int64
	schemaTasks            *schemaTaskIndex           // set by the manager before publication; contains durable snapshots only.
	schemaForTarget        *schemapb.CollectionSchema // lazily decoded and immutable; protected by mu.
	mu                     sync.Mutex
	msg                    message.BroadcastMutableMessage // protected by mu since MarkIgnore may mutate it.
	messageTypeWithVersion message.MessageTypeWithVersion  // immutable after construction; safe to read without mu.
	idempotencyScope       string                          // immutable; MarkIgnore only changes the replication header.
	task                   *streamingpb.BroadcastTask
	dataViews              *DataViewSource
	dataViewRefs           map[string]qviews.DataViewRef // Retained until AckAll succeeds.
	ackOnceInFlight        map[string]chan struct{}      // protected by mu; business work runs outside mu.
	dirty                  bool                          // a flag to indicate that the task has been modified and needs to be saved into the recovery info.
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
			Extra:                  cp.GetExtra(),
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
	b.mu.Lock()
	defer b.mu.Unlock()
	for idx, vc := range b.header().VChannels {
		if funcutil.IsControlChannel(vc) && idx < len(b.task.AckedCheckpoints) {
			return b.task.AckedCheckpoints[idx].GetTimeTick()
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
// Only missing copies need to be appended.
func (b *broadcastTask) PendingBroadcastMessages() []message.MutableMessage {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE ||
		b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE {
		return nil
	}
	return b.pendingBroadcastMessages()
}

// FilterPendingMessages drops messages whose VChannel has already been observed
// or acknowledged, and reports done=true when the task has reached TOMBSTONE or DONE.
func (b *broadcastTask) FilterPendingMessages(candidates []message.MutableMessage) ([]message.MutableMessage, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE ||
		b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE {
		return nil, true
	}
	if len(candidates) == 0 {
		return nil, false
	}
	channels := b.header().VChannels
	filtered := make([]message.MutableMessage, 0, len(candidates))
	for _, msg := range candidates {
		idx := findIdxOfVChannel(msg.VChannel(), channels)
		if idx >= 0 && (b.task.AckedVchannelBitmap[idx] != 0 ||
			(idx < len(b.task.AckedCheckpoints) && b.task.AckedCheckpoints[idx].GetTimeTick() != 0) ||
			(idx < len(b.task.ObservedCheckpoints) && b.task.ObservedCheckpoints[idx].GetTimeTick() != 0)) {
			continue
		}
		filtered = append(filtered, msg)
	}
	return filtered, false
}

// pendingBroadcastMessages returns pending messages without acquiring b.mu.
// Caller must hold b.mu.
func (b *broadcastTask) pendingBroadcastMessages() []message.MutableMessage {
	msg := message.NewBroadcastMutableMessageBeforeAppend(b.task.Message.Payload, b.task.Message.Properties)
	msgs := msg.SplitIntoMutableMessage()
	// Observed copies are awaiting consumption in their original WAL.
	pendingMessages := make([]message.MutableMessage, 0, len(msgs))
	for i, msg := range msgs {
		if b.task.AckedVchannelBitmap[i] != 0 || (i < len(b.task.AckedCheckpoints) && b.task.AckedCheckpoints[i].GetTimeTick() != 0) ||
			(i < len(b.task.ObservedCheckpoints) && b.task.ObservedCheckpoints[i].GetTimeTick() != 0) {
			continue
		}
		pendingMessages = append(pendingMessages, msg)
	}
	return pendingMessages
}

// MessageTypeWithVersion returns the immutable message type cached when the
// task is constructed. MarkIgnore may replace b.msg but never changes its type.
func (b *broadcastTask) MessageTypeWithVersion() message.MessageTypeWithVersion {
	return b.messageTypeWithVersion
}

// PendingSchemaFileResourceSnapshot returns the collection and file resource
// IDs referenced by a CreateCollection or AlterCollection task that is neither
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
	return alterMsg.Header().ForcePromote && !alterMsg.Header().Ignore
}

// MarkIgnore persists the superseded configuration before repair can append it.
func (b *broadcastTask) MarkIgnore(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	// The callback may have completed since the repair snapshot.
	if b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE ||
		b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE {
		return nil
	}

	current, err := message.AsBroadcastAlterReplicateConfigMessageV2(b.msg)
	if err != nil {
		return backoff.Permanent(merr.Wrap(err, "failed to parse message as AlterReplicateConfigMessage"))
	}
	if current.Header().Ignore {
		// A previous attempt may still need to persist the updated header.
		return b.saveTaskIfDirty(ctx, b.Logger())
	}

	// Overwrite only a private copy of the validated message. A running AckAll
	// may still read the previous properties and header.
	msg := message.NewBroadcastMutableMessageBeforeAppend(b.task.Message.Payload, maps.Clone(b.task.Message.Properties))
	alterMsg := message.MustAsBroadcastAlterReplicateConfigMessageV2(msg)
	header := alterMsg.Header()
	header.Ignore = true
	alterMsg.OverwriteHeader(header)

	updatedMsg := alterMsg.BroadcastMessage()

	// Update the task's in-memory message
	b.task.Message = updatedMsg.IntoMessageProto()
	b.msg = updatedMsg
	b.dirty = true
	return b.saveTaskIfDirty(ctx, b.Logger())
}

// InitializeRecovery initializes the recovery of the broadcast task.
func (b *broadcastTask) InitializeRecovery(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE ||
		b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE {
		return nil
	}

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

// observe records WAL presence without starting AckOnce or scheduling AckAll.
func (b *broadcastTask) observe(ctx context.Context, msgs ...message.ImmutableMessage) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE ||
		b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE {
		return nil
	}
	channels := b.header().VChannels
	task := b.task
	for _, msg := range msgs {
		idx := findIdxOfVChannel(msg.VChannel(), channels)
		if idx < 0 {
			panic("observed channel is not in broadcast")
		}
		if task.AckedVchannelBitmap[idx] != 0 || task.AckedCheckpoints[idx].GetTimeTick() != 0 ||
			(idx < len(task.ObservedCheckpoints) && task.ObservedCheckpoints[idx].GetTimeTick() != 0) {
			continue
		}
		if task == b.task {
			task = b.cloneTask()
		}
		task.ObservedCheckpoints[idx] = &streamingpb.AckedCheckpoint{
			TimeTick:               msg.TimeTick(),
			MessageId:              message.MustMarshalMessageID(msg.MessageID()),
			LastConfirmedMessageId: message.MustMarshalMessageID(msg.LastConfirmedMessageID()),
		}
	}
	if task != b.task {
		b.task = task
		b.dirty = true
	}
	// A prior observation or ACK can have updated memory but failed its catalog write.
	return b.saveTaskIfDirty(ctx, b.Logger())
}

// Ack acknowledges the message at the specified vchannel.
func (b *broadcastTask) Ack(ctx context.Context, msg message.ImmutableMessage, extra *anypb.Any) (err error) {
	callback, err := registry.ResolveMessageAckOnceCallback(ctx, b.messageTypeWithVersion)
	if err != nil {
		return err
	}

	return b.ack(ctx, callback, ackedMessage{msg: msg, extra: extra})
}

// prepareAckOnce serializes duplicate attempts per shard, without holding the
// Task mutex during business IO. CChannel can establish order while a shard is
// waiting for other work on the coordinator.
func (b *broadcastTask) prepareAckOnce(ctx context.Context, callback registry.ResolvedMessageAckOnceCallback, ack ackedMessage) error {
	msg := ack.msg
	channel := msg.VChannel()
	for {
		b.mu.Lock()
		idx := findIdxOfVChannel(channel, b.header().VChannels)
		if idx < 0 {
			b.mu.Unlock()
			panic("ACK channel is not in broadcast")
		}
		if b.task.AckedCheckpoints[idx].GetTimeTick() != 0 {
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
		barrier, source := b.hasDataViewBarrier(), b.dataViews
		b.mu.Unlock()

		var err error
		var ref qviews.DataViewRef
		// Advance only this VChannel. A previous task may still be waiting
		// for another shard or running its globally ordered AckAll.
		if barrier && !funcutil.IsControlChannel(channel) {
			ref, err = source.pin(ctx, channel)
		}
		if err == nil && callback != nil {
			err = callback(ctx, msg)
		}
		if err != nil && ref != nil {
			ref.Deref()
		}
		b.mu.Lock()
		if err == nil {
			if ref != nil {
				b.holdDataViewRef(channel, ref)
			}
			// Install this attempt's own position before waking duplicates.
			b.copyAndSetAckedCheckpoints(ack)
		}
		delete(b.ackOnceInFlight, channel)
		close(done)
		b.mu.Unlock()
		return err
	}
}

func (b *broadcastTask) ack(ctx context.Context, callback registry.ResolvedMessageAckOnceCallback, acks ...ackedMessage) (err error) {
	b.mu.Lock()
	if callback == nil && !b.hasDataViewBarrier() {
		b.copyAndSetAckedCheckpoints(acks...)
	} else {
		b.mu.Unlock()
		msgs := make([]message.ImmutableMessage, 0, len(acks))
		ackByVChannel := make(map[string]ackedMessage, len(acks))
		for _, a := range acks {
			msgs = append(msgs, a.msg)
			ackByVChannel[a.msg.VChannel()] = a
		}
		if err := registry.CallResolvedMessageAckOnceCallbacks(ctx, func(ctx context.Context, msg message.ImmutableMessage) error {
			return b.prepareAckOnce(ctx, callback, ackByVChannel[msg.VChannel()])
		}, msgs...); err != nil {
			return err
		}
		b.mu.Lock()
	}
	defer b.mu.Unlock()
	if err := b.saveTaskIfDirty(ctx, b.Logger()); err != nil {
		return err
	}
	allDone := isAllDone(b.task)
	if !b.joinAckCallbackScheduled && (allDone || b.controlChannelAckedLocked()) {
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
	// A recovered task can already have every checkpoint before DataCoord
	// attaches. Publish callback readiness only after its refs are restored.
	if b.allAckedClosed || b.needsDataViews() {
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
	return b.controlChannelAckedLocked()
}

func (b *broadcastTask) controlChannelAckedLocked() bool {
	for idx, vc := range b.header().VChannels {
		if funcutil.IsControlChannel(vc) && b.task.AckedCheckpoints[idx].GetTimeTick() != 0 {
			return true
		}
	}
	return false
}

// BlockUntilDone keeps the caller's cancellation distinct from broadcaster shutdown.
func (b *broadcastTask) BlockUntilDone(ctx context.Context, shutdown <-chan struct{}) (*types.BroadcastAppendResult, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-shutdown:
		return nil, broadcastShutdownError(ctx)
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

// cloneTask keeps missing checkpoints nil. Protobuf cloning materializes
// nil entries of repeated messages as empty checkpoints, hiding missing copies.
func (b *broadcastTask) cloneTask() *streamingpb.BroadcastTask {
	task := proto.CloneOf(b.task)
	count := len(b.header().VChannels)
	task.AckedCheckpoints = normalizeCheckpoints(task.AckedCheckpoints, count)
	task.ObservedCheckpoints = normalizeCheckpoints(task.ObservedCheckpoints, count)
	return task
}

// ackedMessage is one ack: the message on its vchannel and the result that
// the consumer attached, nil when it attached none.
type ackedMessage struct {
	msg   message.ImmutableMessage
	extra *anypb.Any
}

// copyAndSetAckedCheckpoints copies the task and set the acked checkpoints.
func (b *broadcastTask) copyAndSetAckedCheckpoints(acks ...ackedMessage) {
	task := b.cloneTask()
	for _, ack := range acks {
		msg := ack.msg
		vchannel := msg.VChannel()
		idx := findIdxOfVChannel(vchannel, b.header().VChannels)
		if idx < 0 {
			panic(fmt.Sprintf("broadcast task invariant violated: vchannel %s not in task's own VChannels list", vchannel))
		}
		if len(task.AckedVchannelBitmap) == 0 {
			task.AckedVchannelBitmap = make([]byte, len(b.header().VChannels))
		}
		if cp := task.AckedCheckpoints[idx]; cp != nil && cp.TimeTick != 0 {
			continue
		}
		// the ack result is dirty, so we need to set the dirty flag to true.
		b.dirty = true
		task.AckedVchannelBitmap[idx] = 1
		if idx < len(task.ObservedCheckpoints) {
			task.ObservedCheckpoints[idx] = nil
		}
		task.AckedCheckpoints[idx] = &streamingpb.AckedCheckpoint{
			MessageId:              msg.MessageID().IntoProto(),
			LastConfirmedMessageId: msg.LastConfirmedMessageID().IntoProto(),
			TimeTick:               msg.TimeTick(),
			Extra:                  ack.extra,
		}
		if ref := b.dataViewRefs[vchannel]; ref != nil {
			task.AckedCheckpoints[idx].AckDataVersion = ref.Version()
		}
	}
	// update current task state.
	b.task = task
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
	if b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE ||
		b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE {
		b.mu.Unlock()
		return nil
	}
	b.ObserveBroadcastDone()

	if b.header().AckMode != message.BroadcastAckModeNone {
		// SYNC_UP and BARRIER require a consuming-side ACK.
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()

	// Callback registration may depend on coordinator startup. Never wait for
	// that future while holding the task lock.
	callback, err := registry.ResolveMessageAckOnceCallback(ctx, b.messageTypeWithVersion)
	if err != nil {
		return err
	}

	b.mu.Lock()
	if b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE ||
		b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE {
		b.mu.Unlock()
		return nil
	}

	// because we need to wait for the streamingnode to ack the message,
	// however, if the message is already write into wal, the message is determined,
	// so we can make a fast ack operation here to speed up the ack operation.
	acks := make([]ackedMessage, 0, len(broadcastResult))
	for vchannel := range broadcastResult {
		acks = append(acks, ackedMessage{msg: b.getImmutableMessageFromVChannel(vchannel, broadcastResult[vchannel])})
	}
	b.mu.Unlock()
	return b.ack(ctx, callback, acks...)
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
	if b.task.State != streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE {
		b.task.State = streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE
		b.dirty = true
	}
	err := b.saveTaskIfDirty(ctx, b.Logger())
	b.mu.Unlock()
	if err != nil {
		// Recovery can still replay AckAll with the checkpointed versions.
		return err
	}
	b.releaseDataViewRefs()
	return nil
}

// saveTaskIfDirty saves the broadcast task recovery info if the task is dirty.
func (b *broadcastTask) saveTaskIfDirty(ctx context.Context, logger *mlog.Logger) error {
	if !b.dirty {
		return nil
	}
	logger = logger.With(mlog.String("state", b.task.State.String()), mlog.Int("ackedVChannelCount", ackedCount(b.task)))
	if err := resource.Resource().StreamingCatalog().SaveBroadcastTask(ctx, b.header().BroadcastID, b.task); err != nil {
		logger.Warn(ctx, "save broadcast task failed", mlog.FieldMessage(b.msg), mlog.Err(err))
		return err
	}
	b.dirty = false
	if b.schemaTasks != nil {
		b.schemaTasks.update(b)
	}
	if b.task.State == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE {
		if b.pending != nil {
			b.pending.remove(b.collectionID, b.header().BroadcastID)
		}
		if b.guards != nil {
			b.guards.Unlock()
		}
		close(b.done)
	} else if b.pending != nil {
		b.pending.updateAcks(b)
	}
	b.ObserveStateChanged(b.task.State)
	logger.Info(ctx, "save broadcast task done", mlog.FieldMessage(b.msg))
	return nil
}
