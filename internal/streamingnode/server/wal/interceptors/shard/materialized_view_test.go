package shard

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/redo"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/stats"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/materializedview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func TestMaterializedTargetAllocation(t *testing.T) {
	manager := &mock_shards.MockShardManager{}
	impl := &shardInterceptor{shardManager: manager}
	source := shards.AssignSegmentRequest{CollectionID: 1, PartitionID: 10, TimeTick: 50, ModifiedMetrics: stats.ModifiedMetrics{Rows: 13, BinarySize: 100}}
	target := materializedViewTarget{id: 2, partitions: map[int64]int64{10: 20}}
	_, _, err := impl.assignTarget(materializedViewTarget{id: 3}, &source)
	require.ErrorContains(t, err, "source partition 10")
	var allocationErr, readyErr error
	ready := make(chan struct{})
	allocate := mockey.Mock((*mock_shards.MockShardManager).AssignSegment).To(func(req *shards.AssignSegmentRequest) (*shards.AssignSegmentResult, error) {
		require.EqualValues(t, 2, req.CollectionID)
		require.EqualValues(t, 20, req.PartitionID)
		require.Equal(t, source.ModifiedMetrics, req.ModifiedMetrics)
		require.Equal(t, source.TimeTick, req.TimeTick)
		return &shards.AssignSegmentResult{SegmentID: 30}, allocationErr
	}).Build()
	defer allocate.UnPatch()
	wait := mockey.Mock((*mock_shards.MockShardManager).WaitUntilGrowingSegmentReady).To(func(key shards.PartitionUniqueKey) (<-chan struct{}, error) {
		require.Equal(t, shards.PartitionUniqueKey{CollectionID: 2, PartitionID: 20}, key)
		return ready, readyErr
	}).Build()
	defer wait.UnPatch()
	result, assignment, err := impl.assignTarget(target, &source)
	require.NoError(t, err)
	require.Equal(t, result.SegmentID, assignment.SegmentAssignment.SegmentId)
	require.EqualValues(t, 1, source.CollectionID)
	require.EqualValues(t, 10, source.PartitionID)
	for _, cause := range []error{shards.ErrFencedAssign, shards.ErrTimeTickTooOld, context.Canceled} {
		allocationErr = cause
		_, _, err = impl.assignTarget(target, &source)
		if cause == context.Canceled {
			require.ErrorIs(t, err, cause)
		} else {
			require.ErrorIs(t, err, redo.ErrRedo)
		}
	}
	allocationErr = shards.ErrWaitForNewSegment
	_, _, err = impl.assignTarget(target, &source)
	var pending *interceptors.WaitForWALResource
	require.ErrorAs(t, err, &pending)
	require.Equal(t, (<-chan struct{})(ready), pending.Ready)
	readyErr = shards.ErrPartitionNotFound
	_, _, err = impl.assignTarget(target, &source)
	require.ErrorIs(t, err, readyErr)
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
