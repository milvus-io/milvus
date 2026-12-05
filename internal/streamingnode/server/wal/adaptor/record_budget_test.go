package adaptor

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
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
	raw := newOversizedTestInsertMessage(t, 220000).WithTimeTick(100).WithLastConfirmedUseMessageID()
	raw.Properties().ToRawMap()["large-property"] = strings.Repeat("p", 15000)
	recordBudget := w.chunkPayloadSize()
	id, err := w.appendWithOptionalChunking(t.Context(), raw, recordBudget)
	require.NoError(t, err)
	require.Greater(t, len(chunks), 1)
	var assembler message.ChunkAssembler
	var assembled message.ImmutableMessage
	for _, chunk := range chunks {
		require.LessOrEqual(t, len(chunk.Payload()), interceptors.ChunkPayloadSize(recordBudget))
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

func TestPersistedBarrierPropertyBudgetInvariant(t *testing.T) {
	for _, oversized := range []bool{false, true} {
		t.Run(strconv.FormatBool(oversized), func(t *testing.T) {
			persisted := false
			w := newFenceTestWAL(t, &chunkRetryTestWALImpls{newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
				persisted = true
				return finishFenceTestAppend(ctx, 2), nil
			})})
			params := paramtable.Get()
			require.NoError(t, params.Save(params.PulsarCfg.MaxMessageSize.Key, "262144"))
			require.NoError(t, params.Save(params.PulsarCfg.MessageReserveSize.Key, strconv.Itoa(262144-paramtable.MinWALRecordBudget)))
			t.Cleanup(func() {
				require.NoError(t, params.Reset(params.PulsarCfg.MaxMessageSize.Key))
				require.NoError(t, params.Reset(params.PulsarCfg.MessageReserveSize.Key))
			})
			msg := message.NewMVCCBarrierMessageBuilderV2().WithHeader(&message.MVCCBarrierMessageHeader{Vchannels: []string{"v"}}).
				WithBody(&message.MVCCBarrierMessageBody{}).WithAllVChannel().MustBuildMutable().WithTimeTick(2).WithLastConfirmed(walimplstest.NewTestMessageID(1))
			if oversized {
				message.MustAsMutableMVCCBarrierMessageV2(msg).OverwriteHeader(&message.MVCCBarrierMessageHeader{Vchannels: []string{strings.Repeat("v", 10000)}})
				require.PanicsWithError(t, status.NewUnrecoverableError("WAL message properties exceed the configured physical record budget").Error(), func() {
					_, _ = w.Append(t.Context(), msg)
				})
				require.False(t, persisted)
			} else {
				// Control messages with bounded padding still fit under MinWALRecordBudget.
				msg.Properties().ToRawMap()["padding"] = strings.Repeat("p", 5000)
				require.NoError(t, interceptors.CheckProperties(msg, paramtable.MinWALRecordBudget))
				_, err := w.Append(t.Context(), msg)
				require.NoError(t, err)
				require.True(t, persisted)
			}
		})
	}
}

func TestRecordBudgetCaptureWaitsForWALLock(t *testing.T) {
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
	for _, reserve := range []string{"261120", strconv.Itoa(262144 - paramtable.MinWALRecordBudget)} {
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

func TestNonDMLBroadcastMessagesNotRejectedByCheckProperties(t *testing.T) {
	// Non-DML broadcast messages (CreateCollection, CreateSnapshot) must not be
	// rejected by CheckProperties so persisted broadcaster tasks cannot enter
	// infinite retry loops while holding resource-key locks.
	makeCreateCollection := func(partitions int) message.MutableMessage {
		ids := make([]int64, partitions)
		for i := range ids {
			ids[i] = 470897097226212323 + int64(i)
		}
		return message.NewCreateCollectionMessageBuilderV1().
			WithVChannel("v").
			WithHeader(&message.CreateCollectionMessageHeader{
				CollectionId: 470897097226212322,
				PartitionIds: ids,
				DbId:         1,
			}).
			WithBody(&msgpb.CreateCollectionRequest{CollectionName: "c", Schema: []byte(strings.Repeat("s", 2048))}).
			MustBuildMutable().
			WithTimeTick(2).
			WithLastConfirmed(walimplstest.NewTestMessageID(1))
	}
	require.NoError(t, interceptors.CheckProperties(makeCreateCollection(1024), 32*1024))
	require.NoError(t, interceptors.CheckProperties(makeCreateCollection(4096), 192*1024))

	snap := message.NewCreateSnapshotMessageBuilderV2().
		WithVChannel("v").
		WithHeader(&message.CreateSnapshotMessageHeader{
			CollectionId: 10,
			Name:         "snap",
			Description:  strings.Repeat("d", 30*1024),
		}).
		WithBody(&message.CreateSnapshotMessageBody{}).
		MustBuildMutable().
		WithTimeTick(2).
		WithLastConfirmed(walimplstest.NewTestMessageID(1))
	require.NoError(t, interceptors.CheckProperties(snap, paramtable.MinWALRecordBudget))
}
