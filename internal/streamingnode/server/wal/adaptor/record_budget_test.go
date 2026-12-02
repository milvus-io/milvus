package adaptor

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestChunkBudgetAccountsForLargeProperties(t *testing.T) {
	resource.InitForTest(t)
	params := paramtable.Get()
	require.NoError(t, params.Save(params.PulsarCfg.MaxMessageSize.Key, "262144"))
	require.NoError(t, params.Save(params.PulsarCfg.MessageReserveSize.Key, "1024"))
	defer params.Reset(params.PulsarCfg.MaxMessageSize.Key)
	defer params.Reset(params.PulsarCfg.MessageReserveSize.Key)
	var chunks []message.ImmutableMessage
	backend := &chunkRetryTestWALImpls{newFirstTimeTickWALImpls(func(_ context.Context, msg message.MutableMessage) (message.MessageID, error) {
		id := walimplstest.NewTestMessageID(int64(len(chunks) + 1))
		chunks = append(chunks, msg.IntoImmutableMessage(id))
		return id, nil
	})}
	w := newFenceTestWAL(t, backend)
	raw := newOversizedTestInsertMessage(t, 130000).WithTimeTick(100).WithLastConfirmedUseMessageID()
	raw.Properties().ToRawMap()["large-property"] = strings.Repeat("p", 80000)
	id, err := w.appendWithOptionalChunking(t.Context(), raw, w.chunkPayloadSize())
	require.NoError(t, err)
	require.Greater(t, len(chunks), 2)
	var assembler message.ChunkAssembler
	var assembled message.ImmutableMessage
	for _, chunk := range chunks {
		require.Less(t, len(chunk.Payload())+2*len(chunk.Properties().ToRawMap()["large-property"]), 262144-1024)
		candidate, handled, err := assembler.Push(chunk)
		require.NoError(t, err)
		require.True(t, handled)
		if candidate != nil {
			assembled = candidate
		}
	}
	require.NotNil(t, assembled)
	require.True(t, id.EQ(assembled.MessageID()))
	require.Equal(t, raw.Payload(), assembled.Payload())
	require.Equal(t, raw.TimeTick(), assembled.TimeTick())
	for _, key := range []string{"_h", "_v", "_vc", "large-property"} {
		require.Equal(t, raw.Properties().ToRawMap()[key], assembled.Properties().ToRawMap()[key], key)
	}
}

func TestPropertiesTooLargeRejectedUnderWALLock(t *testing.T) {
	resource.InitForTest(t)
	params := paramtable.Get()
	require.NoError(t, params.Save(params.PulsarCfg.MaxMessageSize.Key, "262144"))
	defer params.Reset(params.PulsarCfg.MaxMessageSize.Key)
	gate := &fenceTestGateInterceptor{insertEntered: make(chan struct{}), releaseInsert: make(chan struct{})}
	close(gate.releaseInsert)
	backend := &chunkRetryTestWALImpls{newFirstTimeTickWALImpls(func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("must not reach backend")
		return nil, nil
	})}
	w := newFenceTestWAL(t, backend, gate)
	raw := newOversizedTestInsertMessage(t, 1)
	raw.Properties().ToRawMap()["oversized"] = strings.Repeat("p", 262144)
	_, err := w.Append(t.Context(), raw)
	require.True(t, status.AsStreamingError(err).IsUnrecoverable())
	select {
	case <-gate.insertEntered:
	default:
		t.Fatal("expected admission after acquiring the interceptor lock")
	}
}

func TestAdmissionBudgetsFinalPartitionAssignments(t *testing.T) {
	resource.InitForTest(t)
	params := paramtable.Get()
	require.NoError(t, params.Save(params.PulsarCfg.MaxMessageSize.Key, "262144"))
	defer params.Reset(params.PulsarCfg.MaxMessageSize.Key)
	backend := &chunkRetryTestWALImpls{newFirstTimeTickWALImpls(func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("must not append")
		return nil, nil
	})}
	w := newFenceTestWAL(t, backend)
	partitions := make([]*message.PartitionSegmentAssignment, 3000)
	for i := range partitions {
		partitions[i] = &message.PartitionSegmentAssignment{PartitionId: int64(i + 1), Rows: 1}
	}
	for _, upsert := range []bool{false, true} {
		var raw message.MutableMessage
		if upsert {
			raw = message.NewUpsertMessageBuilderV2().WithVChannel("v1").WithHeader(&message.UpsertMessageHeader{CollectionId: 1, Partitions: partitions}).WithBody(&message.UpsertMessageBody{}).MustBuildMutable()
		} else {
			raw = message.NewInsertMessageBuilderV2().WithVChannel("v1").WithHeader(&message.InsertMessageHeaderV2{CollectionId: 1, Partitions: partitions}).WithBody(&message.InsertMessageBody{}).MustBuildMutable()
		}
		_, err := interceptors.RecordPayloadBudget(raw, w.chunkPayloadSize())
		require.NoError(t, err, "unassigned header itself fits")
		before := raw.Properties().ToRawMap()["_h"]
		err = validateRecordProperties(raw, w.chunkPayloadSize())
		require.Error(t, err, "reserve assignment growth before changing shard state")
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.Equal(t, before, raw.Properties().ToRawMap()["_h"])
	}
}

func TestAdmissionLeavesRoomForInterceptorProperties(t *testing.T) {
	resource.InitForTest(t)
	params := paramtable.Get()
	require.NoError(t, params.Save(params.PulsarCfg.MaxMessageSize.Key, "262144"))
	defer params.Reset(params.PulsarCfg.MaxMessageSize.Key)
	backend := &chunkRetryTestWALImpls{newFirstTimeTickWALImpls(func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("must not append")
		return nil, nil
	})}
	w := newFenceTestWAL(t, backend)
	raw := newOversizedTestInsertMessage(t, 1)
	// Leave a positive final payload budget, but not enough room for the
	// properties that TimeTick adds after admission.
	raw.Properties().ToRawMap()["large-property"] = strings.Repeat("p", (w.chunkPayloadSize()-512)/2)
	budget, err := interceptors.RecordPayloadBudget(raw, w.chunkPayloadSize())
	require.NoError(t, err)
	require.Positive(t, budget)
	require.Less(t, budget, 1024)
	_, err = w.Append(t.Context(), raw)
	require.ErrorContains(t, err, "interceptor metadata")
	require.True(t, status.AsStreamingError(err).IsUnrecoverable())
}

func TestVolatileBarrierBypassesPhysicalAdmission(t *testing.T) {
	backend := &chunkRetryTestWALImpls{newFirstTimeTickWALImpls(func(context.Context, message.MutableMessage) (message.MessageID, error) {
		t.Fatal("volatile barrier reached backend")
		return nil, nil
	})}
	w := newFenceTestWAL(t, backend)
	id := walimplstest.NewTestMessageID(1)
	msg := message.NewMVCCBarrierMessageBuilderV2().WithHeader(&message.MVCCBarrierMessageHeader{Vchannels: []string{strings.Repeat("v", 3*1024*1024)}}).WithBody(&message.MVCCBarrierMessageBody{}).WithAllVChannel().WithNotPersisted().MustBuildMutable().WithTimeTick(2).WithLastConfirmed(id)
	ctx := utility.WithNotPersisted(t.Context(), &utility.NotPersistedHint{MessageID: id})
	_, err := w.Append(ctx, msg)
	require.NoError(t, err)
	require.Zero(t, w.chunkPayloadSizeAt.Load(), "a volatile append must not touch the physical budget cache")
}

func TestRecordAdmissionWaitsForWALLock(t *testing.T) {
	gate := &fenceTestGateInterceptor{insertEntered: make(chan struct{}), releaseInsert: make(chan struct{})}
	w := newFenceTestWAL(t, &chunkRetryTestWALImpls{newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
		return finishFenceTestAppend(ctx, 1), nil
	})}, gate)
	done := make(chan error, 1)
	go func() {
		_, err := w.Append(t.Context(), newOversizedTestInsertMessage(t, 1).WithTimeTick(2).WithLastConfirmedUseMessageID())
		done <- err
	}()
	waitFenceTestSignal(t, gate.insertEntered)
	cacheAt := w.chunkPayloadSizeAt.Load()
	close(gate.releaseInsert)
	require.NoError(t, waitFenceTestError(t, done))
	require.Zero(t, cacheAt, "waiting appends cannot publish a budget outside the AlterWAL lock")
}

func TestMinimumNormalizedBudgetAdmitsControlMessages(t *testing.T) {
	w := newFenceTestWAL(t, &chunkRetryTestWALImpls{newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
		return finishFenceTestAppend(ctx, 1), nil
	})})
	params := paramtable.Get()
	require.NoError(t, params.Save(params.PulsarCfg.MaxMessageSize.Key, "262144"))
	defer params.Reset(params.PulsarCfg.MaxMessageSize.Key)
	defer params.Reset(params.PulsarCfg.MessageReserveSize.Key)
	for _, reserve := range []string{"261120", "258048"} {
		require.NoError(t, params.Save(params.PulsarCfg.MessageReserveSize.Key, reserve))
		w.chunkPayloadSizeAt.Store(0)
		id := walimplstest.NewTestMessageID(1)
		tick := message.NewTimeTickMessageBuilderV1().WithHeader(&message.TimeTickMessageHeader{}).WithBody(&message.TimeTickMsg{}).WithAllVChannel().MustBuildMutable().WithTimeTick(2).WithLastConfirmed(id)
		for _, msg := range []message.MutableMessage{tick, newFenceTestAlterWALMessage()} {
			_, err := w.Append(t.Context(), msg)
			require.NoError(t, err)
		}
	}
}
