// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package recovery

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/l0materializer"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

func checkpointUpdate(tt uint64, version int32) message.ImmutableMessage {
	return message.NewUpdateMessageBuilderV2().WithVChannel("p_1v0").
		WithHeader(&messagespb.UpdateMessageHeader{CollectionId: 1, PartitionId: 10, SchemaVersion: proto.Int32(version)}).
		WithBody(&messagespb.UpdateMessageBody{
			PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
			Assignments: []*messagespb.UpdateAssignment{{FieldId: 105, Literal: &schemapb.UpdateLiteral{
				Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 18}}},
			}}},
		}).MustBuildMutable().WithTimeTick(tt).WithLastConfirmed(rmq.NewRmqID(int64(tt - 1))).IntoImmutableMessage(rmq.NewRmqID(int64(tt)))
}

func TestDurabilityGlobalCheckpoint(t *testing.T) {
	ctx := context.Background()
	initial := &utility.WALCheckpoint{MessageID: rmq.NewRmqID(1), TimeTick: 10}
	storage := newTestRecoveryStorage(t, initial)
	t.Cleanup(storage.metrics.Close)
	var tasks []nodescheduler.Task
	submit := mockey.Mock(mockey.GetMethod(storage.taskScheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
		tasks = append(tasks, task)
		return nil
	}).Build()
	defer submit.UnPatch()
	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	ack := mockey.Mock((*walsummary.Manager).LastAcked).Return(uint64(30)).Build()
	defer ack.UnPatch()
	outputErr := context.DeadlineExceeded
	write := mockey.Mock((*l0materializer.SyncMaterializer).Materialize).To(func(_ *l0materializer.SyncMaterializer, _ context.Context, req l0materializer.MaterializeRequest) error {
		require.Len(t, req.Entries, 1)
		require.Len(t, req.Entries[0].GetUpdate().GetBlocks(), 1)
		require.EqualValues(t, 20, req.TargetTimeTick)
		require.NotNil(t, req.SchemaAt)
		require.EqualValues(t, 7, req.SchemaAt(20).GetVersion())
		return outputErr
	}).Build()
	defer write.UnPatch()
	manager, err := vchannel.NewPChannelRecoveryManager(vchannel.PChannelManagerConfig{
		PChannel: storage.channel.Name,
		VChannelMetas: map[string]*streamingpb.VChannelMeta{"p_1v0": {
			Vchannel: "p_1v0", State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, TransformMaterializedTimeTick: 10,
			CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
				CollectionId: 1,
				Schemas: []*streamingpb.CollectionSchemaOfVChannel{
					{Schema: &schemapb.CollectionSchema{Version: 7}, CheckpointTimeTick: 10, State: streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL},
					{Schema: &schemapb.CollectionSchema{Version: 8}, CheckpointTimeTick: 25, State: streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL},
				},
			},
		}},
		Runtime: moduleapi.Runtime{Scheduler: storage.taskScheduler, Notifier: storage}, SummaryManager: summary, L0Materializer: &l0materializer.SyncMaterializer{}, L0MaterializeBytes: 1,
	})
	require.NoError(t, err)
	defer manager.Close()
	storage.vchannelManager = manager
	storage.summaryManager = summary
	require.NoError(t, storage.observeMessage(ctx, checkpointUpdate(20, 7)))
	tick := message.NewTimeTickMessageBuilderV1().WithAllVChannel().WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).MustBuildMutable().WithTimeTick(30).WithLastConfirmed(rmq.NewRmqID(31)).IntoImmutableMessage(rmq.NewRmqID(32))
	require.NoError(t, storage.observeMessage(ctx, tick))
	require.Len(t, tasks, 1)
	require.True(t, errors.Is(tasks[0].Execute(ctx), nodescheduler.ErrDelay))
	// Durable Summary retains the update for replay even if the WAL checkpoint
	// advances before the failed L0 batch can be retried.
	require.EqualValues(t, 30, storage.ackTracker.CompletedPoint().TimeTick)
	before := storage.consumeDirtySnapshot()
	require.NotNil(t, before)
	require.EqualValues(t, 30, before.Checkpoint.TimeTick)
	failed, err := storage.buildRecoverySnapshot(before)
	require.NoError(t, err)
	require.Empty(t, failed.VChannelBaseMetas)
	// Schema GC at the published WAL checkpoint must preserve the schema
	// needed by the failed batch until its materialized frontier is durable.
	cleanup := moduleapi.CleanupContext{PhysicalTimeTick: 30}
	require.Empty(t, manager.ConsumeCleanupSnapshots(cleanup))
	outputErr = nil
	require.NoError(t, tasks[0].Execute(ctx))
	require.Empty(t, manager.ConsumeCleanupSnapshots(cleanup))
	batch := storage.consumeDirtySnapshot()
	require.NotNil(t, batch)
	require.Equal(t, uint64(30), batch.Checkpoint.TimeTick, "payload-free progress can exceed M")
	snapshot, err := storage.buildRecoverySnapshot(batch)
	require.NoError(t, err)
	require.Equal(t, uint64(20), snapshot.VChannelBaseMetas["p_1v0"].GetTransformMaterializedTimeTick(), "snapshot frontier skipped UPDATE")
	require.Equal(t, uint64(10), storage.GetCheckpoint(ctx).TimeTick, "candidate is not yet published")
	for _, dirty := range batch.ModuleDirtySnaps {
		dirty.MarkPersisted()
	}
	require.Empty(t, manager.ConsumeCleanupSnapshots(cleanup))
	gc := manager.ConsumeDirtySnapshots()
	require.Len(t, gc, 1)
	require.Equal(t, streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_DROPPED,
		gc[0].Payload().(*streamingpb.VChannelMeta).GetCollectionInfo().GetSchemas()[0].GetState())
}
