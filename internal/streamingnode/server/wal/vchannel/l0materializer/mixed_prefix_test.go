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

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/broker"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

// Check both output formats, the file metadata and the cut at the same time.
// DELETE uses local object storage and the pre-existing reader. UPDATE stops
// at the record handed to the packed writer. The coordinator RPC is intercepted.
func TestDurabilityMixedPrefix(t *testing.T) {
	const ch = "p_1v0"
	scheduler := nodescheduler.New(1)
	defer scheduler.Close()
	var tasks []nodescheduler.Task
	submit := mockey.Mock(mockey.GetMethod(scheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
		tasks = append(tasks, task)
		return nil
	}).Build()
	defer submit.UnPatch()
	m := NewWALMaterializer(WALConfig{VChannel: ch, MaterializedTimeTick: 90, MaterializeMaxBytes: 1 << 25, Runtime: moduleapi.Runtime{Scheduler: scheduler}})
	v7 := testUpdateSchema()
	v8 := proto.Clone(v7).(*schemapb.CollectionSchema)
	v8.Version = 8
	v8.Fields = append(v8.Fields, &schemapb.FieldSchema{FieldID: 106, DataType: schemapb.DataType_Int64, Nullable: true})
	m.schemaAt = func(tt uint64) *schemapb.CollectionSchema {
		if tt < 125 {
			return v7
		}
		return v8
	}
	tr := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	b := broker.NewMockBroker(t)
	type output struct {
		partition                 int64
		start, end                uint64
		entries, updates, deletes int64
	}
	var got []output
	b.EXPECT().SaveBinlogPaths(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *datapb.SaveBinlogPathsRequest) error {
		require.Len(t, req.Deltalogs, 1)
		require.Len(t, req.Deltalogs[0].Binlogs, 1)
		f := req.Deltalogs[0].Binlogs[0]
		require.Equal(t, req.GetStats().GetUpdateNumRows(), f.GetUpdateKeys())
		require.Equal(t, f.GetTimestampTo(), req.CheckPoints[0].Position.GetTimestamp())
		got = append(got, output{req.GetPartitionID(), f.GetTimestampFrom(), f.GetTimestampTo(), f.GetEntriesNum(), f.GetUpdateKeys(), req.GetStats().GetDeleteNumRows()})
		if f.GetUpdateKeys() == 0 {
			raw, err := cm.Read(ctx, f.GetLogPath())
			require.NoError(t, err)
			pid, sid, data, err := storage.NewDeleteCodec().Deserialize([]*storage.Blob{{Value: raw, RowNum: f.GetEntriesNum()}})
			require.NoError(t, err)
			require.Equal(t, req.GetPartitionID(), pid)
			require.Equal(t, req.GetSegmentID(), sid)
			var keys []int64
			for i := 0; i < data.DeletePks().Len(); i++ {
				keys = append(keys, data.DeletePks().Get(i).GetValue().(int64))
			}
			if pid == 10 {
				require.Equal(t, []int64{7, 8, 10}, keys, "legacy DELETE keys changed")
				require.Equal(t, []uint64{100, 100, 140}, data.DeleteTimestamps(), "legacy DELETE timestamps changed")
			} else {
				require.Equal(t, []int64{9}, keys)
				require.Equal(t, []uint64{120}, data.DeleteTimestamps())
			}
		}
		return nil
	})
	open := mockey.Mock(packed.NewPackedWriter).Return(&packed.PackedWriter{}, nil).Build()
	defer open.UnPatch()
	n := 0
	write := mockey.Mock((*packed.PackedWriter).WriteRecordBatch).To(func(_ *packed.PackedWriter, rec arrow.Record) error {
		n++
		require.EqualValues(t, 2, rec.NumRows())
		pks := rec.Column(0).(*array.List)
		require.Equal(t, []int64{1, 2, 3, 4}, pks.ListValues().(*array.Int64).Int64Values())
		require.Equal(t, []int32{0, 3, 4}, pks.Offsets())
		require.Equal(t, []int64{110, 130}, rec.Column(1).(*array.Int64).Int64Values())
		a, c := rec.Column(2).(*array.Struct), rec.Column(3).(*array.Struct)
		require.True(t, a.IsValid(0))
		require.EqualValues(t, 18, a.Field(0).(*array.Int64).Value(0))
		require.True(t, a.IsNull(1))
		require.True(t, c.IsNull(0))
		require.True(t, c.IsValid(1) && c.Field(0).IsNull(1), "explicit null turned into missing field")
		return nil
	}).Build()
	defer write.UnPatch()
	closeWriter := mockey.Mock((*packed.PackedWriter).CloseAndTell).Return([]int64{128}, nil).Build()
	defer closeWriter.UnPatch()
	m.writer = NewSyncMaterializer(cm, allocator.NewLocalAllocator(1000, 2000), syncmgr.BrokerMetaWriter(b, 1))
	ids := func(keys []int64) *schemapb.IDs {
		return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: keys}}}
	}
	send := func(msg message.MutableMessage, tt uint64) {
		o := tr.Track(msg.WithTimeTick(tt).WithLastConfirmed(rmq.NewRmqID(int64(tt - 1))).IntoImmutableMessage(rmq.NewRmqID(int64(tt))))
		defer o.Release()
		h := o.Clone()
		defer h.Release()
		require.NoError(t, m.ObserveMessage(t.Context(), h))
	}
	del := func(tt uint64, partition int64, keys ...int64) {
		ts := make([]uint64, len(keys))
		for i := range ts {
			ts[i] = tt
		}
		send(message.NewDeleteMessageBuilderV1().WithVChannel(ch).WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: uint64(len(keys))}).WithBody(&msgpb.DeleteRequest{CollectionID: 1, PartitionID: partition, PrimaryKeys: ids(keys), Timestamps: ts}).MustBuildMutable(), tt)
	}
	upd := func(tt uint64, version int32, field int64, value *schemapb.UpdateLiteral, keys ...int64) {
		send(message.NewUpdateMessageBuilderV2().WithVChannel(ch).WithHeader(&messagespb.UpdateMessageHeader{CollectionId: 1, PartitionId: 10, SchemaVersion: proto.Int32(version)}).WithBody(&messagespb.UpdateMessageBody{PrimaryKeys: ids(keys), Assignments: []*messagespb.UpdateAssignment{{FieldId: field, Literal: value}}}).MustBuildMutable(), tt)
	}
	del(100, 10, 7, 8)
	upd(110, 7, 105, &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 18}}}}, 1, 2, 3)
	del(120, -1, 9)
	upd(130, 8, 106, &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}, 4)
	del(140, 10, 10)
	require.Empty(t, tasks)
	send(message.NewManualFlushMessageBuilderV2().WithVChannel(ch).WithHeader(&message.ManualFlushMessageHeader{}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable(), 160)
	require.Len(t, tasks, 1)
	require.EqualValues(t, 90, m.MaterializedTimeTick())
	require.NoError(t, tasks[0].Execute(t.Context()))
	require.Equal(t, 1, n)
	require.ElementsMatch(t, []output{{10, 100, 140, 3, 0, 3}, {-1, 120, 120, 1, 0, 1}, {10, 110, 130, 2, 4, 0}}, got, "file scope or count mismatch")
	require.EqualValues(t, 160, m.MaterializedTimeTick(), "flush barrier lost")
	require.EqualValues(t, 160, tr.CompletedPoint().TimeTick)
}
