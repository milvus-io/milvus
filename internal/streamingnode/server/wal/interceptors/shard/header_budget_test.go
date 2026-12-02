package shard

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func TestDDLCompleteHeaderAdmissionBeforeMutation(t *testing.T) {
	resource.InitForTest(t)
	old := &schemapb.CollectionSchema{Name: "old", Version: 1}
	segments := make(map[int64]moduleapi.SegmentWritePathRecoveryState)
	for i := range 300 {
		id := int64(1<<60) + int64(i)
		segments[id] = moduleapi.SegmentWritePathRecoveryState{CollectionID: 10, PartitionID: 20, VChannel: "v", SegmentID: id, Stat: &streamingpb.SegmentAssignmentStat{MaxBinarySize: 200, ModifiedBinarySize: 100, CreateSegmentTimeTick: 50}}
	}
	manager := shards.RecoverShardManager(&shards.ShardManagerRecoverParam{ChannelInfo: types.PChannelInfo{Name: "budget", Term: 1}, WAL: syncutil.NewFuture[wal.WAL](), InitialRecoverSnapshot: &recovery.RecoverySnapshot{Checkpoint: &recovery.WALCheckpoint{TimeTick: 100}, WritePathRecovery: &moduleapi.WritePathRecoveryModuleSnapshot{VChannels: map[string]moduleapi.VChannelWritePathRecoveryState{"v": {VChannel: "v", CollectionID: 10, PartitionIDs: []int64{20}, Schema: old}}, GrowingSegments: segments}}})
	defer manager.Close()
	interceptor := &shardInterceptor{shardManager: manager}
	interceptor.initOpTable()
	alter := message.NewAlterCollectionMessageBuilderV2().WithVChannel("v").WithHeader(&message.AlterCollectionMessageHeader{CollectionId: 10, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{message.FieldMaskCollectionSchema}}}).WithBody(&message.AlterCollectionMessageBody{Updates: &message.AlterCollectionMessageUpdates{Schema: &schemapb.CollectionSchema{Name: "new", Version: 2}}}).MustBuildMutable().WithTimeTick(500)
	manual := message.NewManualFlushMessageBuilderV2().WithVChannel("v").WithHeader(&message.ManualFlushMessageHeader{CollectionId: 10}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable().WithTimeTick(500)
	schema := message.NewSchemaChangeMessageBuilderV2().WithVChannel("v").WithHeader(&message.SchemaChangeMessageHeader{CollectionId: 10}).WithBody(&message.SchemaChangeMessageBody{}).MustBuildMutable().WithTimeTick(500)
	truncate := message.NewTruncateCollectionMessageBuilderV2().WithVChannel("v").WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 10}).WithBody(&message.TruncateCollectionMessageBody{}).MustBuildMutable().WithTimeTick(500)
	for _, msg := range []message.MutableMessage{alter, manual, schema, truncate} {
		t.Run(msg.MessageType().String(), func(t *testing.T) {
			budget, err := interceptors.RecordPayloadBudget(msg, paramtable.MinWALRecordBudget)
			require.NoError(t, err)
			require.Greater(t, budget, paramtable.WALRecordPropertyGrowthReserve)
			ctx := interceptors.WithRecordPropertiesCheck(t.Context(), func() interceptors.RecordPropertiesCheck {
				return interceptors.RecordPropertiesCheck{Budget: paramtable.MinWALRecordBudget, Check: func(msg message.MutableMessage) error {
					_, err := interceptors.RecordPayloadBudget(msg, paramtable.MinWALRecordBudget)
					return err
				}}
			})
			ctx = interceptors.PrepareRecordPropertiesCheck(ctx)
			_, err = interceptor.DoAppend(ctx, msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
				t.Fatal("rejected DDL reached append")
				return nil, nil
			})
			require.ErrorContains(t, err, "physical record budget")
			require.EqualValues(t, 1, manager.GetCollectionSchemaSnapshot(10).GetVersion())
			// If a previous rejected operation had flushed/fenced, this next header
			// would be empty and incorrectly pass admission.
		})
	}
}
