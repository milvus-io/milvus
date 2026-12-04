package adaptor

import (
	"context"
	"strconv"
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
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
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
	manager := shards.RecoverShardManager(&shards.ShardManagerRecoverParam{ChannelInfo: w.Channel(), WAL: syncutil.NewFuture[wal.WAL](), InitialRecoverSnapshot: &recovery.RecoverySnapshot{Checkpoint: &recovery.WALCheckpoint{TimeTick: 100}, WritePathRecovery: &moduleapi.WritePathRecoveryModuleSnapshot{VChannels: map[string]moduleapi.VChannelWritePathRecoveryState{"v": {VChannel: "v", CollectionID: 10, PartitionIDs: []int64{20}, Schema: &schemapb.CollectionSchema{Name: "old", Version: 1, Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}}}, GrowingSegments: segments}}})
	t.Cleanup(manager.Close)
	shardInterceptor := shard.NewInterceptorBuilder().Build(&interceptors.InterceptorBuildParam{ShardManager: manager})
	w.interceptorBuildResult.Interceptor = interceptors.NewChainedInterceptor(w.interceptorBuildResult.Interceptor, shardInterceptor)
	t.Cleanup(shardInterceptor.Close)
	return w, manager
}

func TestDDLReplacesSegmentIDsBeforePhysicalCheck(t *testing.T) {
	for _, kind := range []message.MessageType{message.MessageTypeAlterCollection, message.MessageTypeSchemaChange, message.MessageTypeManualFlush, message.MessageTypeTruncateCollection} {
		for _, replicated := range []bool{false, true} {
			for _, localCount := range []int{0, 1, 700} {
				t.Run(kind.String()+"/replicated="+strconv.FormatBool(replicated)+"/local="+strconv.Itoa(localCount), func(t *testing.T) {
					persisted := false
					w, _ := newBudgetDDLWAL(t, localCount, paramtable.MinWALRecordBudget, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
						persisted = true
						require.ElementsMatch(t, budgetSegmentIDs(localCount), budgetDDLIDs(msg))
						return finishFenceTestAppend(ctx, 2), nil
					})
					msg := newBudgetDDL(kind, nil)
					if replicated {
						// The source list itself exceeds the receiver's budget. Only the
						// rebuilt local list is relevant, including an empty local list.
						source := newBudgetDDL(kind, budgetSegmentIDs(700))
						msg = message.MustNewReplicateMessage("primary", message.ImmutableMessageToMilvusMessage("test", source.IntoImmutableMessage(walimplstest.NewTestMessageID(2))))
						msg.WithTimeTick(500).WithLastConfirmed(walimplstest.NewTestMessageID(1))
					}
					if localCount == 700 {
						require.PanicsWithError(t, status.NewUnrecoverableError("WAL message properties exceed the configured physical record budget").Error(), func() { _, _ = w.Append(t.Context(), msg) })
						require.False(t, persisted)
					} else {
						_, err := w.Append(t.Context(), msg)
						require.NoError(t, err)
						require.True(t, persisted)
					}
				})
			}
		}
	}
}
