package adaptor

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

type budgetTestInterceptor func(context.Context, message.MutableMessage, interceptors.Append) (message.MessageID, error)

func (f budgetTestInterceptor) DoAppend(ctx context.Context, msg message.MutableMessage, append interceptors.Append) (message.MessageID, error) {
	return f(ctx, msg, append)
}

func (f budgetTestInterceptor) Close() {}

func newBudgetDDL(kind message.MessageType, ids []int64) message.MutableMessage {
	var msg message.MutableMessage
	switch kind {
	case message.MessageTypeAlterCollection:
		msg = message.NewAlterCollectionMessageBuilderV2().WithVChannel("v").WithHeader(&message.AlterCollectionMessageHeader{CollectionId: 10, FlushedSegmentIds: ids, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionSchema}}}).WithBody(&message.AlterCollectionMessageBody{Updates: &message.AlterCollectionMessageUpdates{Schema: &schemapb.CollectionSchema{Name: "new", Version: 2}}}).MustBuildMutable()
	case message.MessageTypeSchemaChange:
		msg = message.NewSchemaChangeMessageBuilderV2().WithVChannel("v").WithHeader(&message.SchemaChangeMessageHeader{CollectionId: 10, FlushedSegmentIds: ids}).WithBody(&message.SchemaChangeMessageBody{}).MustBuildMutable()
	case message.MessageTypeManualFlush:
		msg = message.NewManualFlushMessageBuilderV2().WithVChannel("v").WithHeader(&message.ManualFlushMessageHeader{CollectionId: 10, SegmentIds: ids}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable()
	case message.MessageTypeTruncateCollection:
		msg = message.NewTruncateCollectionMessageBuilderV2().WithVChannel("v").WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 10, SegmentIds: ids}).WithBody(&message.TruncateCollectionMessageBody{}).MustBuildMutable()
	}
	return msg.WithTimeTick(500).WithLastConfirmed(walimplstest.NewTestMessageID(1))
}

func budgetDDLIDs(msg message.MutableMessage) []int64 {
	switch msg.MessageType() {
	case message.MessageTypeAlterCollection:
		return message.MustAsMutableAlterCollectionMessageV2(msg).Header().FlushedSegmentIds
	case message.MessageTypeSchemaChange:
		return message.MustAsMutableSchemaChangeMessageV2(msg).Header().FlushedSegmentIds
	case message.MessageTypeManualFlush:
		return message.MustAsMutableManualFlushMessageV2(msg).Header().SegmentIds
	default:
		return message.MustAsMutableTruncateCollectionMessageV2(msg).Header().SegmentIds
	}
}

func budgetSegmentIDs(count int) []int64 {
	ids := make([]int64, count)
	for i := range ids {
		ids[i] = 1<<60 + int64(i)
	}
	return ids
}

func newBudgetDDLWAL(t *testing.T, localCount, budget int, persist func(context.Context, message.MutableMessage) (message.MessageID, error)) (*walAdaptorImpl, shards.ShardManager) {
	t.Helper()
	w := newFenceTestWAL(t, &chunkRetryTestWALImpls{newFirstTimeTickWALImpls(persist)})
	params := paramtable.Get()
	require.NoError(t, params.Save(params.PulsarCfg.MaxMessageSize.Key, "262144"))
	require.NoError(t, params.Save(params.PulsarCfg.MessageReserveSize.Key, strconv.Itoa(262144-budget)))
	t.Cleanup(func() {
		require.NoError(t, params.Reset(params.PulsarCfg.MaxMessageSize.Key))
		require.NoError(t, params.Reset(params.PulsarCfg.MessageReserveSize.Key))
	})
	segments := make(map[int64]moduleapi.SegmentWritePathRecoveryState)
	for _, id := range budgetSegmentIDs(localCount) {
		segments[id] = moduleapi.SegmentWritePathRecoveryState{CollectionID: 10, PartitionID: 20, VChannel: "v", SegmentID: id, Stat: &streamingpb.SegmentAssignmentStat{MaxBinarySize: 200, ModifiedBinarySize: 100, CreateSegmentTimeTick: 50}}
	}
	manager := shards.RecoverShardManager(&shards.ShardManagerRecoverParam{ChannelInfo: w.Channel(), WAL: syncutil.NewFuture[wal.WAL](), InitialRecoverSnapshot: &recovery.RecoverySnapshot{Checkpoint: &recovery.WALCheckpoint{TimeTick: 100}, WritePathRecovery: &moduleapi.WritePathRecoveryModuleSnapshot{VChannels: map[string]moduleapi.VChannelWritePathRecoveryState{"v": {VChannel: "v", CollectionID: 10, PartitionIDs: []int64{20}, Schema: &schemapb.CollectionSchema{Name: "old", Version: 1}}}, GrowingSegments: segments}}})
	t.Cleanup(manager.Close)
	shardInterceptor := shard.NewInterceptorBuilder().Build(&interceptors.InterceptorBuildParam{ShardManager: manager})
	w.interceptorBuildResult.Interceptor = interceptors.NewChainedInterceptor(w.interceptorBuildResult.Interceptor, shardInterceptor)
	t.Cleanup(shardInterceptor.Close)
	return w, manager
}

func TestReplicatedDDLUsesLocalHeaderBudget(t *testing.T) {
	for _, kind := range []message.MessageType{message.MessageTypeAlterCollection, message.MessageTypeSchemaChange, message.MessageTypeManualFlush, message.MessageTypeTruncateCollection} {
		for _, localCount := range []int{0, 1, 300} {
			t.Run(kind.String()+"/local="+strconv.Itoa(localCount), func(t *testing.T) {
				persisted := false
				w, manager := newBudgetDDLWAL(t, localCount, 4096, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
					persisted = true
					require.ElementsMatch(t, budgetSegmentIDs(localCount), budgetDDLIDs(msg))
					return finishFenceTestAppend(ctx, 2), nil
				})
				primary := newBudgetDDL(kind, budgetSegmentIDs(300))
				require.NoError(t, validateRecordProperties(primary, 16384))
				incoming := message.MustNewReplicateMessage("primary", message.ImmutableMessageToMilvusMessage("test", primary.IntoImmutableMessage(walimplstest.NewTestMessageID(2))))
				incoming.WithTimeTick(500).WithLastConfirmed(walimplstest.NewTestMessageID(1))
				_, err := w.Append(t.Context(), incoming)
				if localCount == 300 {
					require.Error(t, err)
					require.False(t, persisted)
					require.EqualValues(t, 1, manager.GetCollectionSchemaSnapshot(10).GetVersion())
					ids, err := manager.FlushAndFenceSegmentAllocUntil(10, 501)
					require.NoError(t, err)
					require.Len(t, ids, localCount, "rejection must leave the segments unfenced")
				} else {
					require.NoError(t, err)
					require.True(t, persisted)
				}
			})
		}
	}
}

func TestReplicatedDDLWithEqualBudgets(t *testing.T) {
	persisted := false
	w, _ := newBudgetDDLWAL(t, 1, 4096, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		persisted = true
		require.Equal(t, budgetSegmentIDs(1), budgetDDLIDs(msg))
		return finishFenceTestAppend(ctx, 2), nil
	})
	for count := 1; count < 300; count++ {
		primary := newBudgetDDL(message.MessageTypeAlterCollection, budgetSegmentIDs(count)).WithWALTerm(1)
		if validateRecordProperties(primary, 4096) != nil {
			continue
		}
		incoming := message.MustNewReplicateMessage("primary-cluster", message.ImmutableMessageToMilvusMessage("test", primary.IntoImmutableMessage(walimplstest.NewTestMessageID(2))))
		incoming.WithWALTerm(1)
		if validateRecordProperties(incoming, 4096) == nil {
			continue
		}
		// The real TimeTick interceptor supplies these after the entry check.
		incoming.WithTimeTick(500).WithLastConfirmed(walimplstest.NewTestMessageID(1))
		_, err := w.Append(t.Context(), incoming)
		require.NoError(t, err)
		require.True(t, persisted)
		return
	}
	t.Fatal("no equal-budget boundary exercised")
}

func TestReplicatedDDLRetainsOtherAdmissionChecks(t *testing.T) {
	for _, controlChannel := range []bool{false, true} {
		t.Run("control="+strconv.FormatBool(controlChannel), func(t *testing.T) {
			w, manager := newBudgetDDLWAL(t, 1, 4096, func(context.Context, message.MutableMessage) (message.MessageID, error) {
				t.Fatal("oversized properties must not reach physical append")
				return nil, nil
			})
			primary := newBudgetDDL(message.MessageTypeAlterCollection, budgetSegmentIDs(300))
			incoming := message.MustNewReplicateMessage("primary", message.ImmutableMessageToMilvusMessage("test", primary.IntoImmutableMessage(walimplstest.NewTestMessageID(2))))
			if controlChannel {
				incoming.OverwriteReplicateVChannel(funcutil.GetControlChannel(w.Channel().Name))
			} else {
				incoming.Properties().ToRawMap()["large-property"] = strings.Repeat("p", 2200)
			}
			incoming.WithTimeTick(500).WithLastConfirmed(walimplstest.NewTestMessageID(1))
			before := incoming.Properties().ToRawMap()["_h"]
			_, err := w.Append(t.Context(), incoming)
			require.Error(t, err)
			require.Equal(t, before, incoming.Properties().ToRawMap()["_h"], "the entry check must not rewrite the actual source message")
			require.EqualValues(t, 1, manager.GetCollectionSchemaSnapshot(10).GetVersion())
			ids, err := manager.FlushAndFenceSegmentAllocUntil(10, 501)
			require.NoError(t, err)
			require.Len(t, ids, 1)
		})
	}
}

func TestDDLRecordBudgetStableAcrossConfigRefresh(t *testing.T) {
	for _, kind := range []message.MessageType{message.MessageTypeAlterCollection, message.MessageTypeSchemaChange, message.MessageTypeManualFlush, message.MessageTypeTruncateCollection} {
		t.Run(kind.String(), func(t *testing.T) {
			persisted := 0
			w, manager := newBudgetDDLWAL(t, 200, 8192, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
				persisted++
				require.ElementsMatch(t, budgetSegmentIDs(200), budgetDDLIDs(msg))
				return finishFenceTestAppend(ctx, 2), nil
			})
			refresh := budgetTestInterceptor(func(ctx context.Context, msg message.MutableMessage, append interceptors.Append) (message.MessageID, error) {
				require.NoError(t, interceptors.CheckRecordProperties(ctx, msg))
				if kind == message.MessageTypeAlterCollection {
					require.EqualValues(t, 2, manager.GetCollectionSchemaSnapshot(10).GetVersion())
				}
				require.NoError(t, paramtable.Get().Save(paramtable.Get().PulsarCfg.MessageReserveSize.Key, "258048"))
				w.chunkPayloadSizeAt.Store(0) // Deterministically expire the 1s cache after mutation.
				require.Error(t, validateRecordProperties(msg, w.chunkPayloadSize()))
				return append(ctx, msg)
			})
			w.interceptorBuildResult.Interceptor = interceptors.NewChainedInterceptor(w.interceptorBuildResult.Interceptor, refresh)
			_, err := w.Append(t.Context(), newBudgetDDL(kind, nil))
			require.NoError(t, err)
			require.Equal(t, 1, persisted)
			next := newOversizedTestInsertMessage(t, 1)
			next.Properties().ToRawMap()["large-property"] = strings.Repeat("p", 2200)
			_, err = w.Append(t.Context(), next)
			require.Error(t, err, "the next append must observe the refreshed budget")
			require.Equal(t, 1, persisted)
		})
	}
}
