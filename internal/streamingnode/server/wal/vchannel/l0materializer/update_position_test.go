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

package l0materializer

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

func TestUpdateBoundaryPositions(t *testing.T) {
	scheduler := nodescheduler.New(1)
	defer scheduler.Close()
	tasks := new([]nodescheduler.Task)
	submit := mockey.Mock(mockey.GetMethod(scheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
		*tasks = append(*tasks, task)
		return nil
	}).Build()
	defer submit.UnPatch()
	m := NewWALMaterializer(WALConfig{VChannel: "p_1v0", MaterializeMaxBytes: 1 << 30, Runtime: moduleapi.Runtime{Scheduler: scheduler}})
	m.vchannel = "p_1v0"
	m.maxRows = 1 << 30
	schema := materializeSchema(schemapb.DataType_Int64)
	schema.Version = 7
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 105, DataType: schemapb.DataType_Int64})
	m.schemaAt = func(uint64) *schemapb.CollectionSchema { return schema }
	tr := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	var orig func(message.ImmutableMessage, string) *msgpb.MsgPosition
	var positions []uint64
	p := mockey.Mock(utility.NewMessagePosition).Origin(&orig).To(func(msg message.ImmutableMessage, vc string) *msgpb.MsgPosition {
		positions = append(positions, msg.TimeTick())
		return orig(msg, vc)
	}).Build()
	defer p.UnPatch()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	m.writer = NewSyncMaterializer(cm, allocator.NewLocalAllocator(1, 100), syncmgr.BrokerMetaWriter(nil, 1))
	called := 0
	pr := mockey.Mock((*syncmgr.SyncTask).Run).To(func(task *syncmgr.SyncTask, _ context.Context) error {
		called++
		require.EqualValues(t, 10, task.StartPosition().GetTimestamp())
		require.EqualValues(t, 6000, task.Checkpoint().GetTimestamp())
		require.NotEmpty(t, task.StartPosition().GetMsgID())
		return nil
	}).Build()
	defer pr.UnPatch()
	for i := uint64(1); i <= 600; i++ {
		walObserve(m, tr, schemaLookupUpdate(i*10, 7))
	}
	m.RequestPersistThrough(6000)
	require.Len(t, *tasks, 1)
	require.Nil(t, m.task.positionAt(15))
	require.Nil(t, m.task.positionAt(6001))
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.Equal(t, 1, called)
	require.Equal(t, []uint64{10, 6000}, positions)
	require.EqualValues(t, 6000, m.MaterializedTimeTick())
	t.Logf("600 entries, positions %v", positions)
	err := m.writer.Materialize(t.Context(), MaterializeRequest{VChannel: "p_1v0", Entries: []*streamingpb.TransformLogEntry{deleteEntry(100, 10, &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}})}, PositionAt: func(tt uint64) *msgpb.MsgPosition { return nil }})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.Equal(t, 1, called)
}
