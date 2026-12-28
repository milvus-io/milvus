package idempotency

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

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

	// 1. Secondary target overtakes source replay -> polls within bounded budget then returns retriable error.
	origInitial, origMax, origBudget := splitSwitchWaitInitial, splitSwitchWaitMax, splitSwitchWaitBudget
	splitSwitchWaitInitial, splitSwitchWaitMax, splitSwitchWaitBudget = time.Millisecond, 2*time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() {
		splitSwitchWaitInitial, splitSwitchWaitMax, splitSwitchWaitBudget = origInitial, origMax, origBudget
	})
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

func TestActivateSplitWaitsWithoutBlockingUnrelatedVChannelsAndDropCleansSplitAdmission(t *testing.T) {
	const (
		src   = "sec_p0_10v0"
		t1    = "sec_p1_10v1"
		t2    = "sec_p2_10v2"
		other = "sec_p1_99v0"
	)
	origInitial, origMax, origBudget := splitSwitchWaitInitial, splitSwitchWaitMax, splitSwitchWaitBudget
	splitSwitchWaitInitial, splitSwitchWaitMax, splitSwitchWaitBudget = time.Millisecond, 2*time.Millisecond, 200*time.Millisecond
	t.Cleanup(func() {
		splitSwitchWaitInitial, splitSwitchWaitMax, splitSwitchWaitBudget = origInitial, origMax, origBudget
	})

	catalog := mock_metastore.NewMockStreamingNodeCataLog(t)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	var calls atomic.Int32
	inCatalog := make(chan struct{})
	releaseCatalog := make(chan struct{})
	catalog.EXPECT().GetVChannelBase(mock.Anything, "sec_p0", src).RunAndReturn(func(ctx context.Context, _, _ string) (*streamingpb.VChannelMeta, error) {
		n := calls.Add(1)
		if n == 1 {
			close(inCatalog)
			select {
			case <-releaseCatalog:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return nil, nil
		}
		return &streamingpb.VChannelMeta{
			Vchannel: src,
			State:    streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED,
			Split: &streamingpb.VChannelSplitState{
				SplitTaskId:     77,
				SourceVchannel:  src,
				TargetVchannels: []string{t1, t2},
				SwitchTimeTick:  1200,
			},
		}, nil
	})

	shardMgr := mock_shards.NewMockShardManager(t)
	shardMgr.EXPECT().SplitState(mock.Anything).RunAndReturn(func(vc string) splitstate.State {
		if vc == t1 {
			return splitstate.State{
				VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING,
				Split:         &streamingpb.VChannelSplitState{SplitTaskId: 77, SourceVchannel: src, TargetVchannels: []string{t1, t2}},
			}
		}
		return splitstate.State{}
	})

	impl := newIdempotencyInterceptorWithParam(WindowConfig{}, &interceptors.InterceptorBuildParam{
		ShardManager: shardMgr,
	})
	defer impl.Close()

	raw := message.NewSwitchShardSplitMessageBuilderV2().
		WithVChannel(t1).
		WithHeader(&message.SwitchShardSplitMessageHeader{
			CollectionId: 10, SplitTaskId: 77, SourceVchannel: src, TargetVchannels: []string{t1, t2},
		}).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		MustBuildMutable()
	imm := raw.WithTimeTick(500).WithLastConfirmed(newTestMessageID(1)).IntoImmutableMessage(newTestMessageID(2))
	replSwitch := message.MustNewReplicateMessage("primary", imm.IntoImmutableMessageProto())

	switchDone := make(chan error, 1)
	go func() {
		_, err := impl.DoAppend(t.Context(), replSwitch, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
			require.EqualValues(t, 1200, message.MustAsMutableSwitchShardSplitMessageV2(m).Header().GetSwitchTimeTick())
			return newTestMessageID(3), nil
		})
		switchDone <- err
	}()

	<-inCatalog
	// Unrelated ManualFlush and replicated append on another VChannel must NOT block while activateSplit awaits etcd.
	flushMsg := message.NewManualFlushMessageBuilderV2().
		WithVChannel(other).
		WithHeader(&message.ManualFlushMessageHeader{CollectionId: 99}).
		WithBody(&message.ManualFlushMessageBody{}).
		MustBuildMutable()
	_, err := impl.DoAppend(t.Context(), flushMsg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return newTestMessageID(4), nil
	})
	require.NoError(t, err)

	otherRaw := message.NewManualFlushMessageBuilderV2().
		WithVChannel(other).
		WithHeader(&message.ManualFlushMessageHeader{CollectionId: 99}).
		WithBody(&message.ManualFlushMessageBody{}).
		MustBuildMutable()
	otherRepl := message.MustNewReplicateMessage("primary", otherRaw.WithTimeTick(600).WithLastConfirmed(newTestMessageID(4)).IntoImmutableMessage(newTestMessageID(5)).IntoImmutableMessageProto())
	_, err = impl.DoAppend(t.Context(), otherRepl, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return newTestMessageID(6), nil
	})
	require.NoError(t, err)

	close(releaseCatalog)
	require.NoError(t, <-switchDone)

	// Record a window entry on t1, then verify DropCollection evicts t1's window
	// and idempotency reads live split state directly from ShardManager.
	win := impl.cache.acquireWindow(t1)
	win.Record("k-drop", CommitResult{MessageID: message.MustMarshalMessageID(newTestMessageID(6))}, flushMsg)
	win.release()
	require.Equal(t, 1, testWindow(t, impl, t1).Len())

	t1Dropped := false
	shardMgr.EXPECT().SplitState(mock.Anything).Unset()
	shardMgr.EXPECT().SplitState(mock.Anything).RunAndReturn(func(vc string) splitstate.State {
		if vc == t1 && !t1Dropped {
			return splitstate.State{
				VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING,
				Split:         &streamingpb.VChannelSplitState{SplitTaskId: 77, SourceVchannel: src, TargetVchannels: []string{t1, t2}},
			}
		}
		return splitstate.State{}
	})
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING, impl.splitState(t1).EffectiveState())

	dropMsg := message.NewDropCollectionMessageBuilderV1().
		WithVChannel(t1).
		WithHeader(&message.DropCollectionMessageHeader{CollectionId: 10}).
		WithBody(&message.DropCollectionRequest{}).
		MustBuildMutable()
	_, err = impl.DoAppend(t.Context(), dropMsg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t1Dropped = true
		return newTestMessageID(7), nil
	})
	require.NoError(t, err)
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, impl.splitState(t1).EffectiveState())
	require.True(t, testWindow(t, impl, t1).dropped)

	// Context cancellation during waitLocalSourceSwitchTick exits promptly.
	cancelCtx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = waitLocalSourceSwitchTick(cancelCtx, catalog, &message.SwitchShardSplitMessageHeader{
		CollectionId: 10, SplitTaskId: 999, SourceVchannel: src,
	}, t1)
	require.ErrorIs(t, err, context.Canceled)
}

func TestActivateSplitOverwritesPrePopulatedBarrierTimeTick(t *testing.T) {
	const (
		src = "p0_10v0"
		t1  = "p1_10v1"
		t2  = "p2_10v2"
	)
	catalog := mock_metastore.NewMockStreamingNodeCataLog(t)
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	catalog.EXPECT().GetVChannelBase(mock.Anything, "p0", src).Return(&streamingpb.VChannelMeta{
		Vchannel: src,
		State:    streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED,
		Split: &streamingpb.VChannelSplitState{
			SplitTaskId:     42,
			SourceVchannel:  src,
			TargetVchannels: []string{t1, t2},
			SwitchTimeTick:  900,
		},
	}, nil).Maybe()

	shardMgr := mock_shards.NewMockShardManager(t)
	shardMgr.EXPECT().SplitState(t1).Return(splitstate.State{
		VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING,
		Split: &streamingpb.VChannelSplitState{
			SplitTaskId:     42,
			SourceVchannel:  src,
			TargetVchannels: []string{t1, t2},
		},
	})
	impl := newIdempotencyInterceptorWithParam(WindowConfig{}, &interceptors.InterceptorBuildParam{
		ShardManager: shardMgr,
	})
	defer impl.Close()

	// 1. Replicated message carrying pre-populated 0 < _btt (500) < switchTick (900) must overwrite to 900 without panicking.
	raw := message.NewSwitchShardSplitMessageBuilderV2().
		WithVChannel(t1).
		WithHeader(&message.SwitchShardSplitMessageHeader{
			CollectionId:    10,
			SplitTaskId:     42,
			SourceVchannel:  src,
			TargetVchannels: []string{t1, t2},
		}).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		MustBuildMutable()
	imm := raw.WithTimeTick(505).WithLastConfirmed(newTestMessageID(1)).IntoImmutableMessage(newTestMessageID(2))
	repl := message.MustNewReplicateMessage("primary", imm.IntoImmutableMessageProto())
	repl.WithBarrierTimeTick(500)
	require.EqualValues(t, 500, repl.BarrierTimeTick())

	_, err := impl.DoAppend(t.Context(), repl, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		require.EqualValues(t, 900, m.BarrierTimeTick())
		return newTestMessageID(3), nil
	})
	require.NoError(t, err)

	// 2. Native message carrying pre-populated 0 < _btt (600) < switchTick (900) must overwrite to 900 without panicking.
	nativeLow := message.NewSwitchShardSplitMessageBuilderV2().
		WithVChannel(t1).
		WithHeader(&message.SwitchShardSplitMessageHeader{
			CollectionId:    10,
			SplitTaskId:     42,
			SourceVchannel:  src,
			TargetVchannels: []string{t1, t2},
			SwitchTimeTick:  900,
		}).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		MustBuildMutable().
		WithBarrierTimeTick(600)
	_, err = impl.DoAppend(t.Context(), nativeLow, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		require.EqualValues(t, 900, m.BarrierTimeTick())
		return newTestMessageID(4), nil
	})
	require.NoError(t, err)

	// 3. Native message carrying _btt (1200) >= switchTick (900) preserves the higher barrier.
	nativeHigh := message.NewSwitchShardSplitMessageBuilderV2().
		WithVChannel(t1).
		WithHeader(&message.SwitchShardSplitMessageHeader{
			CollectionId:    10,
			SplitTaskId:     42,
			SourceVchannel:  src,
			TargetVchannels: []string{t1, t2},
			SwitchTimeTick:  900,
		}).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		MustBuildMutable().
		WithBarrierTimeTick(1200)
	_, err = impl.DoAppend(t.Context(), nativeHigh, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
		require.EqualValues(t, 1200, m.BarrierTimeTick())
		return newTestMessageID(5), nil
	})
	require.NoError(t, err)
}

func TestSplitAdmissionUpdateAndFlushMessages(t *testing.T) {
	const (
		src = "p0_10v0"
		t1  = "p1_10v1"
		t2  = "p2_10v2"
	)
	splitMeta := &streamingpb.VChannelSplitState{
		SplitTaskId:     42,
		SourceVchannel:  src,
		TargetVchannels: []string{t1, t2},
	}
	normalState := splitstate.State{}
	preparingSource := splitstate.State{
		VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING,
		Split:         splitMeta,
	}
	preparingTarget := splitstate.State{
		VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING,
		Split:         splitMeta,
	}
	fencedSource := splitstate.State{
		VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED,
		Split:         splitMeta,
	}
	retiredSource := splitstate.State{
		VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED,
		Split:         splitMeta,
	}

	buildUpdate := func(st *message.SplitTarget) message.MutableMessage {
		b := message.NewUpdateMessageBuilderV2().
			WithVChannel(src).
			WithHeader(&message.UpdateMessageHeader{CollectionId: 10}).
			WithBody(&message.UpdateMessageBody{})
		if st != nil {
			b = b.WithSplitTarget(st)
		}
		return b.MustBuildMutable()
	}
	tag := &message.SplitTarget{Ordinal: 0, Vchannel: t1}

	require.NoError(t, validateSplitAdmission(buildUpdate(nil), normalState))
	require.True(t, status.AsStreamingError(validateSplitAdmission(buildUpdate(tag), normalState)).IsRoutingStale())
	require.True(t, status.AsStreamingError(validateSplitAdmission(buildUpdate(nil), preparingSource)).IsRoutingStale())
	require.True(t, status.AsStreamingError(validateSplitAdmission(buildUpdate(tag), preparingSource)).IsRoutingStale())
	for _, fenced := range []splitstate.State{preparingTarget, fencedSource, retiredSource} {
		require.True(t, status.AsStreamingError(validateSplitAdmission(buildUpdate(nil), fenced)).IsShardFenced(), fenced.VChannelState.String())
		require.True(t, status.AsStreamingError(validateSplitAdmission(buildUpdate(tag), fenced)).IsShardFenced(), fenced.VChannelState.String())
	}

	// Verify DoAppend enforces Update split admission even on an unsplit NORMAL shard when _st != nil,
	// and admits WAL-internal Flush with _st in SPLIT_SOURCE_PREPARING and SPLIT_FENCED.
	currentState := normalState
	shardMgr := mock_shards.NewMockShardManager(t)
	shardMgr.EXPECT().SplitState(src).RunAndReturn(func(string) splitstate.State {
		return currentState
	})
	impl := newIdempotencyInterceptorWithParam(WindowConfig{}, &interceptors.InterceptorBuildParam{
		ShardManager: shardMgr,
	})
	defer impl.Close()

	_, err := impl.DoAppend(t.Context(), buildUpdate(tag), func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("tagged Update on NORMAL shard must be rejected")
		return nil, nil
	})
	require.True(t, status.AsStreamingError(err).IsRoutingStale())

	for _, st := range []splitstate.State{preparingSource, fencedSource} {
		currentState = st
		flushWithTarget := message.NewFlushMessageBuilderV2().
			WithVChannel(src).
			WithSplitTarget(&message.SplitTarget{Vchannel: t1}).
			WithHeader(&message.FlushMessageHeader{CollectionId: 10, PartitionId: 20, SegmentId: 300}).
			WithBody(&message.FlushMessageBody{}).
			MustBuildMutable()
		appended := false
		_, err := impl.DoAppend(t.Context(), flushWithTarget, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			appended = true
			return newTestMessageID(30), nil
		})
		require.NoError(t, err)
		require.True(t, appended)
	}
}
