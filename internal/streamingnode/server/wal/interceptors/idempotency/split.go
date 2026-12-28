package idempotency

import (
	"context"
	"slices"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

var (
	splitSwitchWaitInitial = 25 * time.Millisecond
	splitSwitchWaitMax     = 200 * time.Millisecond
	splitSwitchWaitBudget  = 2 * time.Second
)

type splitSourceBaseCatalog interface {
	GetVChannelBase(context.Context, string, string) (*streamingpb.VChannelMeta, error)
}

func waitLocalSourceSwitchTick(
	ctx context.Context,
	catalog splitSourceBaseCatalog,
	h *message.SwitchShardSplitMessageHeader,
	vc string,
) (uint64, error) {
	deadline := time.Now().Add(splitSwitchWaitBudget)
	delay := splitSwitchWaitInitial
	for {
		base, err := catalog.GetVChannelBase(ctx, funcutil.ToPhysicalChannel(h.SourceVchannel), h.SourceVchannel)
		if err != nil {
			return 0, err
		}
		if base != nil && base.GetSplit().GetSplitTaskId() == h.SplitTaskId && base.GetSplit().GetSwitchTimeTick() != 0 {
			if base.GetVchannel() != "" && base.GetVchannel() != h.SourceVchannel {
				return 0, status.NewUnrecoverableError("local source vchannel mismatch for split %d: got %s, want %s", h.SplitTaskId, base.GetVchannel(), h.SourceVchannel)
			}
			return base.GetSplit().GetSwitchTimeTick(), nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return 0, status.NewInner("waiting for local source switch timetick for split %d on %s", h.SplitTaskId, vc)
		}
		sleep := min(delay, remaining)
		timer := time.NewTimer(sleep)
		select {
		case <-ctx.Done():
			timer.Stop()
			return 0, ctx.Err()
		case <-timer.C:
		}
		delay = min(delay*2, splitSwitchWaitMax)
	}
}

// activateSplit handles the single ordered SwitchShardSplit switch message.
// On Stage 1 (source), the message appends to produce T_switch and returns the
// authoritative durable T_switch via ExtraAppendResult so lost-response retries
// never advance T_switch to a redelivery timetick.
// On Stage 2 (targets), it resolves the cluster-local T_switch (from the
// target's already-switched state on redelivery, or from local etcd
// VChannelBase on CDC secondaries), enforces barrier >= switch_time_tick so
// G_i > T_switch, and appends.
func (impl *idempotencyInterceptor) activateSplit(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	m := message.MustAsMutableSwitchShardSplitMessageV2(msg)
	h := m.Header()
	vc := msg.VChannel()
	if vc == h.SourceVchannel {
		id, err := appendOp(ctx, msg)
		if err == nil && impl.param != nil && impl.param.ShardManager != nil {
			if sw := impl.param.ShardManager.SplitState(vc).Split.GetSwitchTimeTick(); sw != 0 && utility.GetExtraAppendResult(ctx) != nil {
				utility.ModifyAppendResultExtra(ctx, func(_ *wrapperspb.UInt64Value) *wrapperspb.UInt64Value {
					return wrapperspb.UInt64(sw)
				})
			}
		}
		return id, err
	}
	if !slices.Contains(h.TargetVchannels, vc) {
		return nil, status.NewUnrecoverableError("split %d does not target %s", h.SplitTaskId, vc)
	}
	var state splitstate.State
	if impl.param != nil && impl.param.ShardManager != nil {
		state = impl.param.ShardManager.SplitState(vc)
	}
	replicated := msg.ReplicateHeader() != nil
	switchTick := h.SwitchTimeTick
	if state.Split.GetSplitTaskId() == h.SplitTaskId && state.Split.GetSwitchTimeTick() != 0 {
		switchTick = state.Split.GetSwitchTimeTick()
	} else if replicated || switchTick == 0 {
		var catalog splitSourceBaseCatalog
		if r := resource.Resource(); r != nil {
			catalog = r.StreamingNodeCatalog()
		}
		if catalog == nil {
			return nil, status.NewInner("streaming node catalog unavailable while resolving split %d switch tick on %s", h.SplitTaskId, vc)
		}
		var err error
		switchTick, err = waitLocalSourceSwitchTick(ctx, catalog, h, vc)
		if err != nil {
			return nil, err
		}
	} else if r := resource.Resource(); r != nil && r.StreamingNodeCatalog() != nil {
		base, err := r.StreamingNodeCatalog().GetVChannelBase(ctx, funcutil.ToPhysicalChannel(h.SourceVchannel), h.SourceVchannel)
		if err != nil {
			return nil, err
		}
		if base != nil && base.GetSplit().GetSplitTaskId() == h.SplitTaskId && base.GetSplit().GetSwitchTimeTick() > switchTick {
			return nil, status.NewInner("header switch tick %d precedes local source switch tick %d for split %d", switchTick, base.GetSplit().GetSwitchTimeTick(), h.SplitTaskId)
		}
	}
	if switchTick == 0 {
		return nil, status.NewInner("split %d switch timetick is unavailable for activation on %s", h.SplitTaskId, vc)
	}
	h.SwitchTimeTick = switchTick
	m.OverwriteHeader(h)
	if msg.BarrierTimeTick() < switchTick {
		msg.OverwriteBarrierTimeTick(switchTick)
	}
	return appendOp(ctx, msg)
}

// Duplicate decisions and BeginTxn must respect the same physical shard gate
// as data-bearing appends. Ordinary collection ManualFlush remains admissible
// across split states so broadcast flushes never block on preparing targets
// or fenced/retired sources.
func validateSplitAdmission(msg message.MutableMessage, state splitstate.State) error {
	switch msg.MessageType() {
	case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeDelete:
		_, err := splitstate.Target(state, msg.VChannel(), message.SplitTargetOf(msg), msg.ReplicateHeader() != nil)
		return err
	case message.MessageTypeUpdate:
		effective := state.EffectiveState()
		switch effective {
		case streamingpb.VChannelState_VCHANNEL_STATE_NORMAL:
			if message.SplitTargetOf(msg) != nil {
				return status.NewRoutingStale("unexpected split target for shard %s", msg.VChannel())
			}
			return nil
		case streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING:
			return status.NewRoutingStale("update is not supported while shard %s is %s", msg.VChannel(), effective)
		default:
			return status.NewShardFenced("shard %s is %s", msg.VChannel(), effective)
		}
	case message.MessageTypeManualFlush:
		return nil
	case message.MessageTypeCreateSegment, message.MessageTypeBeginTxn, message.MessageTypeCommitTxn:
		effective := state.EffectiveState()
		switch effective {
		case streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING:
			return nil
		default:
			return status.NewShardFenced("shard %s is %s", msg.VChannel(), effective)
		}
	default:
		return nil
	}
}
