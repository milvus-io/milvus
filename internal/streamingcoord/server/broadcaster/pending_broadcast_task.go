package broadcaster

import (
	"context"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var errBroadcastTaskIsNotDone = errors.New("broadcast task is not done")

// newPendingBroadcastTask creates a new pendingBroadcastTask.
func newPendingBroadcastTask(task *broadcastTask) *pendingBroadcastTask {
	msgs := task.PendingBroadcastMessages()
	if len(msgs) == 0 {
		return nil
	}
	return &pendingBroadcastTask{
		broadcastTask:   task,
		pendingMessages: msgs,
		appendResult:    make(map[string]*types.AppendResult, len(msgs)),
		BackoffWithInstant: typeutil.NewBackoffWithInstant(typeutil.BackoffTimerConfig{
			Default: 10 * time.Second,
			Backoff: typeutil.BackoffConfig{
				InitialInterval: 10 * time.Millisecond,
				Multiplier:      2.0,
				MaxInterval:     10 * time.Second,
			},
		}),
	}
}

// pendingBroadcastTask is a task that is pending to be broadcasted.
type pendingBroadcastTask struct {
	*broadcastTask
	pendingMessages []message.MutableMessage
	appendResult    map[string]*types.AppendResult
	*typeutil.BackoffWithInstant
}

// Execute reexecute the task, return nil if the task is done, otherwise not done.
// Execute can be repeated called until the task is done.
// Same semantics as the `Poll` operation in eventloop.
func (b *pendingBroadcastTask) Execute(ctx context.Context) error {
	ctx = message.ExtractTraceContext(ctx, b.msg)

	if err := b.InitializeRecovery(ctx); err != nil {
		b.Logger().Warn(ctx, "broadcast task initialize recovery failed", mlog.FieldMessage(b.BroadcastMessage()), mlog.Err(err))
		b.UpdateInstantWithNextBackOff()
		return err
	}

	if len(b.pendingMessages) > 0 {
		b.Logger().Debug(ctx, "broadcast task is polling to make sent...", mlog.FieldMessage(b.BroadcastMessage()), mlog.Int("pendingMessages", len(b.pendingMessages)))
		if b.MessageTypeWithVersion().MessageType == message.MessageTypeSwitchShardSplit {
			if err := b.executeOrderedSwitchShardSplit(ctx); err != nil {
				b.UpdateInstantWithNextBackOff()
				return err
			}
		} else {
			resps := streaming.WAL().AppendMessages(ctx, b.pendingMessages...)
			newPendings := make([]message.MutableMessage, 0)
			for idx, resp := range resps.Responses {
				if resp.Error != nil {
					b.Logger().Warn(ctx, "broadcast task append message failed", mlog.FieldMessage(b.BroadcastMessage()), mlog.Int("idx", idx), mlog.Err(resp.Error))
					newPendings = append(newPendings, b.pendingMessages[idx])
					continue
				}
				b.appendResult[b.pendingMessages[idx].VChannel()] = resp.AppendResult
			}
			b.pendingMessages = newPendings
			b.Logger().Info(ctx, "broadcast task make a new broadcast done", mlog.FieldMessage(b.BroadcastMessage()), mlog.Int("backoffRetryMessages", len(b.pendingMessages)))
		}
	}
	if len(b.pendingMessages) == 0 {
		// trigger a fast ack operation when the broadcast operation is done.
		if err := b.FastAck(ctx, b.appendResult); err != nil {
			b.Logger().Warn(ctx, "broadcast task save task failed", mlog.FieldMessage(b.BroadcastMessage()), mlog.Err(err))
			b.UpdateInstantWithNextBackOff()
			return err
		}
		return nil
	}
	b.UpdateInstantWithNextBackOff()
	return errBroadcastTaskIsNotDone
}

func authoritativeSwitchTimeTick(res *types.AppendResult) uint64 {
	if res == nil {
		return 0
	}
	var extra wrapperspb.UInt64Value
	if res.Extra != nil && res.Extra.MessageIs(&extra) && res.GetExtra(&extra) == nil && extra.GetValue() != 0 {
		return extra.GetValue()
	}
	return res.TimeTick
}

// executeOrderedSwitchShardSplit delivers Stage 1 to the source shard first so the
// source WAL produces T_switch, then propagates T_switch (header.SwitchTimeTick
// and _btt barrier) to Stage 2 targets and the control channel.
func (b *pendingBroadcastTask) executeOrderedSwitchShardSplit(ctx context.Context) error {
	broadcastHeader := message.MustAsMutableSwitchShardSplitMessageV2(b.BroadcastMessage()).Header()
	src := broadcastHeader.GetSourceVchannel()
	splitTaskID := broadcastHeader.GetSplitTaskId()
	var srcMsg message.MutableMessage
	var stage2 []message.MutableMessage
	for _, msg := range b.pendingMessages {
		if msg.VChannel() == src {
			srcMsg = msg
		} else {
			stage2 = append(stage2, msg)
		}
	}

	var switchTimeTick uint64
	if srcMsg != nil {
		resps := streaming.WAL().AppendMessages(ctx, srcMsg)
		if resps.Responses[0].Error != nil {
			b.Logger().Warn(ctx, "ordered SwitchShardSplit Stage 1 (source) append failed", mlog.FieldMessage(b.BroadcastMessage()), mlog.Err(resps.Responses[0].Error))
			return errBroadcastTaskIsNotDone
		}
		b.appendResult[src] = resps.Responses[0].AppendResult
		switchTimeTick = authoritativeSwitchTimeTick(resps.Responses[0].AppendResult)
		b.pendingMessages = stage2
	} else if res, ok := b.appendResult[src]; ok && res != nil {
		switchTimeTick = authoritativeSwitchTimeTick(res)
	} else {
		if r := resource.Resource(); r != nil && r.StreamingNodeCatalog() != nil {
			base, err := r.StreamingNodeCatalog().GetVChannelBase(ctx, funcutil.ToPhysicalChannel(src), src)
			if err != nil {
				b.Logger().Warn(ctx, "ordered SwitchShardSplit failed to load persisted source switch timetick", mlog.FieldMessage(b.BroadcastMessage()), mlog.String("source", src), mlog.Err(err))
				return errBroadcastTaskIsNotDone
			}
			if base != nil && base.GetSplit().GetSplitTaskId() == splitTaskID && base.GetSplit().GetSwitchTimeTick() != 0 {
				switchTimeTick = base.GetSplit().GetSwitchTimeTick()
			}
		}
		if switchTimeTick == 0 {
			switchTimeTick = b.AckedTimeTick(src)
		}
	}
	if len(stage2) == 0 {
		return nil
	}
	if switchTimeTick == 0 {
		b.Logger().Warn(ctx, "ordered SwitchShardSplit missing source switch timetick", mlog.FieldMessage(b.BroadcastMessage()), mlog.String("source", src))
		return errBroadcastTaskIsNotDone
	}

	for _, msg := range stage2 {
		m := message.MustAsMutableSwitchShardSplitMessageV2(msg)
		h := m.Header()
		h.SwitchTimeTick = switchTimeTick
		m.OverwriteHeader(h)
		if msg.BarrierTimeTick() == 0 {
			msg.WithBarrierTimeTick(switchTimeTick)
		}
	}
	resps := streaming.WAL().AppendMessages(ctx, stage2...)
	newPendings := make([]message.MutableMessage, 0)
	for idx, resp := range resps.Responses {
		if resp.Error != nil {
			b.Logger().Warn(ctx, "ordered SwitchShardSplit Stage 2 append failed", mlog.FieldMessage(b.BroadcastMessage()), mlog.String("vchannel", stage2[idx].VChannel()), mlog.Err(resp.Error))
			newPendings = append(newPendings, stage2[idx])
			continue
		}
		b.appendResult[stage2[idx].VChannel()] = resp.AppendResult
	}
	b.pendingMessages = newPendings
	if len(newPendings) > 0 {
		return errBroadcastTaskIsNotDone
	}
	return nil
}

// pendingBroadcastTaskArray is a heap of pendingBroadcastTask.
type pendingBroadcastTaskArray []*pendingBroadcastTask

// Len returns the length of the heap.
func (h pendingBroadcastTaskArray) Len() int {
	return len(h)
}

// Less returns true if the element at index i is less than the element at index j.
func (h pendingBroadcastTaskArray) Less(i, j int) bool {
	return h[i].NextInstant().Before(h[j].NextInstant())
}

// Swap swaps the elements at indexes i and j.
func (h pendingBroadcastTaskArray) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

// Push pushes the last one at len.
func (h *pendingBroadcastTaskArray) Push(x interface{}) {
	// Push and Pop use pointer receivers because they modify the slice's length,
	// not just its contents.
	*h = append(*h, x.(*pendingBroadcastTask))
}

// Pop pop the last one at len.
func (h *pendingBroadcastTaskArray) Pop() interface{} {
	old := *h
	n := len(old)
	x := old[n-1]
	old[n-1] = nil // release the memory of underlying array.
	*h = old[0 : n-1]
	return x
}

// Peek returns the element at the top of the heap.
// Panics if the heap is empty.
func (h *pendingBroadcastTaskArray) Peek() interface{} {
	return (*h)[0]
}
