package idempotency

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func TestActivateSplitSourceRedeliveryPreservesAuthoritativeSwitchTick(t *testing.T) {
	const (
		src = "p0_10v0"
		t1  = "p1_10v1"
		t2  = "p2_10v2"
	)
	shardMgr := mock_shards.NewMockShardManager(t)
	shardMgr.EXPECT().SplitState(src).Return(splitstate.State{
		VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED,
		Split: &streamingpb.VChannelSplitState{
			SplitTaskId:     42,
			SourceVchannel:  src,
			TargetVchannels: []string{t1, t2},
			SwitchTimeTick:  500,
		},
	})
	impl := newIdempotencyInterceptorWithParam(WindowConfig{}, &interceptors.InterceptorBuildParam{
		ShardManager: shardMgr,
	})
	defer impl.Close()

	msg := message.NewSwitchShardSplitMessageBuilderV2().
		WithVChannel(src).
		WithHeader(&message.SwitchShardSplitMessageHeader{
			CollectionId:    10,
			SplitTaskId:     42,
			SourceVchannel:  src,
			TargetVchannels: []string{t1, t2},
		}).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		MustBuildMutable()

	extra := &utility.ExtraAppendResult{TimeTick: 520}
	ctx := utility.WithExtraAppendResult(t.Context(), extra)
	id, err := impl.DoAppend(ctx, msg, func(_ context.Context, _ message.MutableMessage) (message.MessageID, error) {
		return newTestMessageID(2), nil
	})
	require.NoError(t, err)
	require.Equal(t, newTestMessageID(2), id)
	got, ok := extra.Extra.(*wrapperspb.UInt64Value)
	require.True(t, ok)
	require.EqualValues(t, 500, got.GetValue())
}

func TestActivateSplitTargetCDCDeliveryAndRedelivery(t *testing.T) {
	const (
		src = "sec_p0_10v0"
		t1  = "sec_p1_10v1"
		t2  = "sec_p2_10v2"
	)
	catalog := mock_metastore.NewMockStreamingNodeCataLog(t)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))

	var sourceMeta *streamingpb.VChannelMeta
	catalog.EXPECT().GetVChannelBase(mock.Anything, "sec_p0", src).RunAndReturn(func(context.Context, string, string) (*streamingpb.VChannelMeta, error) {
		return sourceMeta, nil
	})

	targetState := splitstate.State{
		VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING,
		Split: &streamingpb.VChannelSplitState{
			SplitTaskId:     42,
			SourceVchannel:  src,
			TargetVchannels: []string{t1, t2},
		},
	}
	shardMgr := mock_shards.NewMockShardManager(t)
	shardMgr.EXPECT().SplitState(t1).RunAndReturn(func(string) splitstate.State {
		return targetState
	})

	impl := newIdempotencyInterceptorWithParam(WindowConfig{}, &interceptors.InterceptorBuildParam{
		ShardManager: shardMgr,
	})
	defer impl.Close()

	buildReplicatedTargetSwitch := func(primaryBarrier uint64) message.MutableMessage {
		raw := message.NewSwitchShardSplitMessageBuilderV2().
			WithVChannel(t1).
			WithHeader(&message.SwitchShardSplitMessageHeader{
				CollectionId:    10,
				SplitTaskId:     42,
				SourceVchannel:  src,
				TargetVchannels: []string{t1, t2},
				SwitchTimeTick:  0,
			}).
			WithBody(&message.SwitchShardSplitMessageBody{}).
			MustBuildMutable()
		if primaryBarrier != 0 {
			raw.WithBarrierTimeTick(primaryBarrier)
		}
		imm := raw.WithTimeTick(505).WithLastConfirmed(newTestMessageID(10)).IntoImmutableMessage(newTestMessageID(11))
		return message.MustNewReplicateMessage("primary-cluster", imm.IntoImmutableMessageProto())
	}

	// 1. Secondary target overtakes source replay -> retriable backoff error.
	_, err := impl.DoAppend(t.Context(), buildReplicatedTargetSwitch(500), func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("must not append before local source switch tick is persisted")
		return nil, nil
	})
	require.Error(t, err)
	require.False(t, status.AsStreamingError(err).IsUnrecoverable())

	// 2. Local source persists T_switch_secondary = 900 (> primary _btt 500) -> raises _btt to 900 and appends.
	sourceMeta = &streamingpb.VChannelMeta{
		Vchannel: src,
		State:    streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED,
		Split: &streamingpb.VChannelSplitState{
			SplitTaskId:     42,
			SourceVchannel:  src,
			TargetVchannels: []string{t1, t2},
			SwitchTimeTick:  900,
		},
	}
	msg1 := buildReplicatedTargetSwitch(500)
	_, err = impl.DoAppend(t.Context(), msg1, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		require.EqualValues(t, 900, message.MustAsMutableSwitchShardSplitMessageV2(m).Header().GetSwitchTimeTick())
		require.EqualValues(t, 900, m.BarrierTimeTick())
		targetState = splitstate.State{
			VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
			Split: &streamingpb.VChannelSplitState{
				SplitTaskId:     42,
				SourceVchannel:  src,
				TargetVchannels: []string{t1, t2},
				SwitchTimeTick:  900,
			},
		}
		return newTestMessageID(12), nil
	})
	require.NoError(t, err)

	// 3. Redelivery on already-switched secondary target (with SwitchTimeTick=0 and _btt=500) reuses durable 900 and succeeds.
	sourceMeta = nil // Must not even need catalog once target state already records 900.
	msg2 := buildReplicatedTargetSwitch(500)
	_, err = impl.DoAppend(t.Context(), msg2, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		require.EqualValues(t, 900, message.MustAsMutableSwitchShardSplitMessageV2(m).Header().GetSwitchTimeTick())
		require.EqualValues(t, 900, m.BarrierTimeTick())
		return newTestMessageID(13), nil
	})
	require.NoError(t, err)
}
