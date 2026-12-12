package shard

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/redo"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/materializedview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func TestMaterializedTargetAllocation(t *testing.T) {
	paramtable.Init()
	gate := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	previous := gate.SwapTempValue("false")
	t.Cleanup(func() { gate.SwapTempValue(previous) })
	const src = "p_1v0"
	manager := &upsertSchemaManager{MockShardManager: &mock_shards.MockShardManager{}, schema: &schemapb.CollectionSchema{Version: 1, Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}}
	impl := &shardInterceptor{shardManager: manager}
	impl.initOpTable()
	schema := mockey.Mock((*mock_shards.MockShardManager).CheckIfCollectionSchemaVersionMatch).Return(int32(1), nil).Build()
	defer schema.UnPatch()
	calls := 0
	var allocationErr error
	allocate := mockey.Mock((*upsertSchemaManager).AssignSegments).To(func(requests []*shards.AssignSegmentRequest) ([]*shards.AssignSegmentResult, error) {
		calls++
		require.Len(t, requests, 3)
		require.EqualValues(t, 1, requests[0].CollectionID)
		require.EqualValues(t, 2, requests[0].PartitionID)
		require.EqualValues(t, 1, requests[0].ModifiedMetrics.Rows)
		require.Positive(t, requests[0].ModifiedMetrics.BinarySize)
		var results []*shards.AssignSegmentResult
		for i, req := range requests {
			require.EqualValues(t, i+1, req.CollectionID)
			require.EqualValues(t, (i+1)*2, req.PartitionID)
			require.Equal(t, requests[0].ModifiedMetrics, req.ModifiedMetrics)
			require.Equal(t, requests[0].TimeTick, req.TimeTick)
			results = append(results, &shards.AssignSegmentResult{SegmentID: int64(30 + i), Acknowledge: atomic.NewInt32(1)})
		}
		return results, allocationErr
	}).Build()
	defer allocate.UnPatch()
	ready := make(chan struct{})
	wait := mockey.Mock((*mock_shards.MockShardManager).WaitUntilGrowingSegmentReady).Return((<-chan struct{})(ready), nil).Build()
	defer wait.UnPatch()
	impl.sourceChannels.Store("p_2v0", src)
	_, err := impl.DoAppend(t.Context(), upsertForTest("p_2v0"), nil)
	require.ErrorContains(t, err, "direct writes")
	impl.materializedViews.Store(src, []materializedViewTarget{{id: 2}})
	_, err = impl.DoAppend(t.Context(), upsertForTest(src), nil)
	require.ErrorContains(t, err, "source partition 2")
	require.Zero(t, calls)
	impl.materializedViews.Store(src, []materializedViewTarget{{id: 2, partitions: map[int64]int64{2: 4}}, {id: 3, partitions: map[int64]int64{2: 6}}})
	rawUpsert := upsertForTest(src)
	upsert := message.MustAsMutableUpsertMessageV2(rawUpsert)
	header := upsert.Header()
	insert := message.NewInsertMessageBuilderV2().WithVChannel(src).
		WithHeader(&message.InsertMessageHeaderV2{CollectionId: 1, SchemaVersion: header.SchemaVersion, Partitions: header.Partitions}).
		WithBody(&message.InsertMessageBody{Rows: upsert.MustBody().Rows}).MustBuildMutable().WithTimeTick(10)
	legacy := message.NewInsertMessageBuilderV1().WithVChannel(src).
		WithHeader(&message.InsertMessageHeader{CollectionId: 1, SchemaVersion: header.SchemaVersion, Partitions: header.Partitions}).
		WithBody(&message.InsertRequest{NumRows: 1}).MustBuildMutable().WithTimeTick(10)
	for _, msg := range []message.MutableMessage{legacy, insert, rawUpsert} {
		allocationErr = shards.ErrWaitForNewSegment
		_, err = impl.DoAppend(t.Context(), msg, nil)
		var pending *interceptors.WaitForWALResource
		require.ErrorAs(t, err, &pending)
		require.Equal(t, (<-chan struct{})(ready), pending.Ready)
		allocationErr = shards.ErrFencedAssign
		_, err = impl.DoAppend(t.Context(), msg, nil)
		require.ErrorIs(t, err, redo.ErrRedo)
		allocationErr = nil
		for range 2 {
			_, err = impl.DoAppend(t.Context(), msg, func(_ context.Context, written message.MutableMessage) (message.MessageID, error) {
				id := walimplstest.NewTestMessageID(10)
				_, parts, ok := messageutil.AsInsertRowsReader(written.IntoImmutableMessage(id))
				require.True(t, ok)
				require.EqualValues(t, 30, parts[0].SegmentAssignment.SegmentId)
				require.Len(t, parts[0].MaterializedViewAssignments, 2)
				for i, target := range parts[0].MaterializedViewAssignments {
					require.EqualValues(t, i+2, target.MaterializedViewId)
					require.EqualValues(t, (i+2)*2, target.PartitionId)
					require.EqualValues(t, 31+i, target.SegmentAssignment.SegmentId)
				}
				return id, nil
			})
			require.NoError(t, err)
		}
	}
	require.Equal(t, 12, calls)
}

func TestMaterializedShardLifecycle(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(t)
	const src = "p_1v0"
	info := materializedview.NewTestDefinition(1, 2, 10, 20)
	snapshot := &recovery.RecoverySnapshot{
		Checkpoint: &recovery.WALCheckpoint{TimeTick: 1},
		WritePathRecovery: &moduleapi.WritePathRecoveryModuleSnapshot{
			VChannels: map[string]moduleapi.VChannelWritePathRecoveryState{src: {VChannel: src, CollectionID: 1, PartitionIDs: []int64{10}, Schema: info.Schema}},
		},
	}
	manager := shards.RecoverShardManager(&shards.ShardManagerRecoverParam{ChannelInfo: types.PChannelInfo{Name: "p", Term: 1}, WAL: syncutil.NewFuture[wal.WAL](), InitialRecoverSnapshot: snapshot})
	defer manager.Close()
	param := &interceptors.InterceptorBuildParam{ShardManager: manager, InitialRecoverSnapshot: snapshot}
	impl := NewInterceptorBuilder().Build(param)
	defer impl.Close()
	var tick int64
	appendMessage := func(msg message.MutableMessage, walErr error) error {
		tick++
		id := walimplstest.NewTestMessageID(tick)
		_, err := impl.DoAppend(t.Context(), msg.WithTimeTick(uint64(tick)).WithLastConfirmed(id), func(context.Context, message.MutableMessage) (message.MessageID, error) { return id, walErr })
		return err
	}
	create := func(channel string, source, id int64, filter string) message.MutableMessage {
		definition := proto.CloneOf(info)
		definition.Meta.SourceBinding.SourceCollectionId = source
		definition.Meta.MaterializedViewId = id
		definition.QueryDefinition.Filter = filter
		return message.NewCreateMaterializedViewMessageBuilderV1().WithVChannel(channel).WithHeader(&message.CreateMaterializedViewMessageHeader{MaterializedViewId: id}).WithBody(&message.CreateMaterializedViewMessageBody{MaterializedViewInfo: definition}).MustBuildMutable()
	}
	require.Error(t, appendMessage(create("invalid", 1, 2, ""), nil))
	require.Error(t, appendMessage(create(src, 9, 2, ""), nil))
	require.Error(t, appendMessage(create("p_9v0", 9, 2, ""), nil))
	require.Error(t, appendMessage(create(src, 1, 2, "absent > 0"), nil))
	require.ErrorIs(t, appendMessage(create(src, 1, 2, ""), context.Canceled), context.Canceled)
	require.Empty(t, param.MaterializedViewSource("p_2v0"))
	require.NoError(t, appendMessage(create(src, 1, 2, "id > 0"), nil))
	require.Equal(t, src, param.MaterializedViewSource("p_2v0"))
	require.Error(t, appendMessage(create(src, 1, 2, "id > 0"), nil))
	require.Error(t, appendMessage(create("p_2v0", 2, 3, ""), nil))
	require.NoError(t, appendMessage(create(src, 1, 3, ""), nil))
	part := func(ids ...int64) message.MutableMessage {
		h := &message.CreatePartitionMessageHeader{CollectionId: 1, PartitionId: 11}
		for _, id := range ids {
			h.MaterializedViewPartitions = append(h.MaterializedViewPartitions, &messagespb.MaterializedViewPartitionCreation{MaterializedViewId: id, TargetPartitionId: id*10 + 1})
		}
		return message.NewCreatePartitionMessageBuilderV1().WithVChannel(src).WithHeader(h).WithBody(&message.CreatePartitionRequest{}).MustBuildMutable()
	}
	require.Error(t, appendMessage(part(2), nil))
	require.Error(t, appendMessage(part(2, 2), nil))
	require.NoError(t, appendMessage(part(3, 2), nil))
	for _, id := range []int64{2, 3} {
		require.NoError(t, manager.CheckIfPartitionExists(shards.PartitionUniqueKey{CollectionID: id, PartitionID: id*10 + 1}))
	}
	require.NoError(t, appendMessage(message.NewDropPartitionMessageBuilderV1().WithVChannel(src).WithHeader(&message.DropPartitionMessageHeader{CollectionId: 1, PartitionId: 11}).WithBody(&message.DropPartitionRequest{}).MustBuildMutable(), nil))
	require.Error(t, manager.CheckIfPartitionExists(shards.PartitionUniqueKey{CollectionID: 2, PartitionID: 21}))
	drop := func(id int64) message.MutableMessage {
		return message.NewDropMaterializedViewMessageBuilderV1().WithVChannel(src).WithHeader(&message.DropMaterializedViewMessageHeader{MaterializedViewId: id}).WithBody(&message.DropMaterializedViewMessageBody{}).MustBuildMutable()
	}
	require.ErrorIs(t, appendMessage(drop(3), context.Canceled), context.Canceled)
	require.Equal(t, src, param.MaterializedViewSource("p_3v0"))
	require.NoError(t, appendMessage(drop(3), nil))
	require.NoError(t, appendMessage(drop(2), nil))
	require.Empty(t, param.MaterializedViewSource("p_2v0"))
	require.NoError(t, appendMessage(create(src, 1, 4, ""), nil))
	require.NoError(t, appendMessage(message.NewDropCollectionMessageBuilderV1().WithVChannel(src).WithHeader(&message.DropCollectionMessageHeader{CollectionId: 1}).WithBody(&message.DropCollectionRequest{}).MustBuildMutable(), nil))
	require.Error(t, manager.CheckIfCollectionExists(4))
	require.Empty(t, param.MaterializedViewSource("p_4v0"))
}
