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
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/broker"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

func testUpdateSchema() *schemapb.CollectionSchema {
	s := materializeSchema(schemapb.DataType_Int64)
	s.Version = 7
	s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 105, DataType: schemapb.DataType_Int64})
	return s
}

// Keep the real WAL task, grouping, SyncTask, V2 router, encoder, statistics and
// broker request builder. Replace only native file IO and the remote RPC.
func TestDurabilityPartialRegistration(t *testing.T) {
	scheduler := nodescheduler.New(1)
	defer scheduler.Close()
	tasks := new([]nodescheduler.Task)
	submit := mockey.Mock(mockey.GetMethod(scheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
		*tasks = append(*tasks, task)
		return nil
	}).Build()
	defer submit.UnPatch()
	m := NewWALMaterializer(WALConfig{MaterializedTimeTick: 90, MaterializeMaxBytes: 1 << 25, Runtime: moduleapi.Runtime{Scheduler: scheduler}})
	m.vchannel = "p_1v0"
	m.maxRows = 1
	m.schemaAt = func(uint64) *schemapb.CollectionSchema { return testUpdateSchema() }
	tr := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	var registered, encoded, dirty []uint64
	var attempts int
	b := broker.NewMockBroker(t)
	b.EXPECT().SaveBinlogPaths(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, req *datapb.SaveBinlogPathsRequest) error {
		attempts++
		require.Equal(t, datapb.SegmentLevel_L0, req.GetSegLevel())
		require.EqualValues(t, 10, req.GetPartitionID())
		require.True(t, req.GetFlushed())
		require.Len(t, req.GetDeltalogs(), 1, "UPDATE missing from SaveBinlogPaths")
		require.Len(t, req.Deltalogs[0].Binlogs, 1)
		file := req.Deltalogs[0].Binlogs[0]
		require.NotEmpty(t, file.GetLogPath())
		require.EqualValues(t, 1, file.GetUpdateKeys())
		require.EqualValues(t, 1, req.GetStats().GetUpdateNumRows())
		require.Zero(t, req.GetStats().GetDeleteNumRows())
		require.Equal(t, encoded[len(encoded)-1], file.GetTimestampFrom(), "wrong file lower bound")
		require.Equal(t, file.GetTimestampFrom(), file.GetTimestampTo(), "wrong file upper bound")
		require.Equal(t, file.GetTimestampTo(), req.CheckPoints[0].Position.GetTimestamp())
		if attempts == 2 {
			return context.DeadlineExceeded
		}
		registered = append(registered, file.GetTimestampTo())
		return nil
	})
	open := mockey.Mock(packed.NewPackedWriter).Return(&packed.PackedWriter{}, nil).Build()
	defer open.UnPatch()
	write := mockey.Mock((*packed.PackedWriter).WriteRecordBatch).To(func(_ *packed.PackedWriter, rec arrow.Record) error {
		require.EqualValues(t, 1, rec.NumRows())
		require.EqualValues(t, 1, rec.Column(0).(*array.List).ListValues().(*array.Int64).Value(0))
		require.EqualValues(t, 18, rec.Column(2).(*array.Struct).Field(0).(*array.Int64).Value(0))
		encoded = append(encoded, uint64(rec.Column(1).(*array.Int64).Value(0)))
		return nil
	}).Build()
	defer write.UnPatch()
	closeMock := mockey.Mock((*packed.PackedWriter).CloseAndTell).Return([]int64{128}, nil).Build()
	defer closeMock.UnPatch()
	m.writer = NewSyncMaterializer(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir())), allocator.NewLocalAllocator(1000, 2000), syncmgr.BrokerMetaWriter(b, 1))
	m.onMaterialized = func(tt uint64) {
		require.Zero(t, tr.CompletedPoint().TimeTick, "ack preceded dirty metadata")
		require.Contains(t, registered, uint64(110), "publish preceded registration")
		dirty = append(dirty, tt)
	}
	walObserve(m, tr, schemaLookupUpdate(100, 7))
	walObserve(m, tr, schemaLookupUpdate(110, 7))
	m.RequestPersistThrough(110)
	require.Len(t, *tasks, 1)
	task := (*tasks)[0]
	walObserve(m, tr, schemaLookupUpdate(120, 7))
	err := task.Execute(t.Context())
	require.True(t, errors.Is(err, nodescheduler.ErrDelay), "scheduler lost retry signal: %v", err)
	require.Equal(t, []uint64{100}, registered)
	require.EqualValues(t, 90, m.MaterializedTimeTick(), "failed second group advanced M")
	require.Empty(t, dirty)
	require.Zero(t, tr.CompletedPoint().TimeTick, "failed second group released WAL")
	require.Same(t, task, m.task)
	require.NoError(t, task.Execute(t.Context()))
	require.Equal(t, []uint64{100, 110, 100, 110}, encoded, "retry changed prefix")
	require.Equal(t, []uint64{110}, dirty)
	require.EqualValues(t, 110, tr.CompletedPoint().TimeTick)
	require.EqualValues(t, 110, m.MaterializedTimeTick())
	require.Len(t, m.pending, 1)
	require.NoError(t, task.Execute(t.Context()))
	require.Equal(t, 4, attempts)
	m.onMaterialized = nil
	m.RequestPersistThrough(120)
	require.Len(t, *tasks, 2)
	require.NoError(t, (*tasks)[1].Execute(t.Context()))
	require.EqualValues(t, 120, tr.CompletedPoint().TimeTick)
}

// An invalid historical schema must not create an acknowledged gap, including
// after a new materializer is constructed at the prior durable frontier.
func TestDurabilityReplayAfterPoison(t *testing.T) {
	for _, version := range []int32{8, 8, 7} {
		t.Run(map[int32]string{8: "wrong", 7: "restored"}[version], func(t *testing.T) {
			m, tasks, _ := testWALMaterializer(t, 90, 1<<25)
			m.vchannel = "p_1v0"
			m.schemaAt = func(uint64) *schemapb.CollectionSchema { s := testUpdateSchema(); s.Version = version; return s }
			m.writer = materializeFunc(func(req MaterializeRequest) error { _, err := splitMaterializeGroups(req, 1); return err })
			tr := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
			walObserve(m, tr, schemaLookupUpdate(90, 7))
			walObserve(m, tr, schemaLookupUpdate(100, 7))
			m.RequestPersistThrough(100)
			require.Len(t, *tasks, 1)
			require.Len(t, m.task.handles, 1, "durable prefix replayed twice")
			err := (*tasks)[0].Execute(t.Context())
			if version == 8 {
				require.ErrorIs(t, err, merr.ErrDataIntegrity, "stale schema accepted")
				require.ErrorIs(t, m.terminalErr, merr.ErrDataIntegrity, "poison missing")
				require.Nil(t, m.task)
				require.EqualValues(t, 90, m.MaterializedTimeTick())
				require.Less(t, tr.CompletedPoint().TimeTick, uint64(100))
			} else {
				require.NoError(t, err)
				require.EqualValues(t, 100, tr.CompletedPoint().TimeTick)
				require.EqualValues(t, 100, m.MaterializedTimeTick())
			}
		})
	}
}

func TestDurabilityScopeAndCommit(t *testing.T) {
	u := func(tt uint64, scope, pk int64) *streamingpb.TransformLogEntry {
		e := messageutil.BuildTransformLogEntry(schemaLookupUpdate(tt, 7), messageutil.TransformEntryOption{})
		b := e.GetUpdate().Blocks[0]
		b.PartitionId = scope
		b.PrimaryKeys.GetIntId().Data[0] = pk
		return e
	}
	del := messageutil.BuildTransformLogEntry(walDelete(105), messageutil.TransformEntryOption{})
	req := MaterializeRequest{
		VChannel: "p_1v0", MaxRows: 2, SchemaAt: func(uint64) *schemapb.CollectionSchema { return testUpdateSchema() },
		Entries: []*streamingpb.TransformLogEntry{u(100, 10, 1), del, u(110, -1, 2), u(120, 10, 3), u(120, 10, 4), u(120, 10, 5), u(130, -1, 6)},
	}
	groups, err := splitMaterializeGroups(req, 1)
	require.NoError(t, err)
	type result struct {
		scope    int64
		op       deltacodec.Operation
		from, to uint64
		keys     []int64
	}
	var got []result
	for _, g := range groups {
		x := result{g.delta.Layout.PartitionID, g.operation, g.fromTimeTick, g.toTimeTick, nil}
		for _, row := range g.delta.Rows {
			x.keys = append(x.keys, row.PrimaryKeys.GetIntId().GetData()...)
		}
		got = append(got, x)
	}
	require.ElementsMatch(t, []result{{10, deltacodec.Update, 100, 100, []int64{1}}, {10, deltacodec.Delete, 105, 105, []int64{1}}, {-1, deltacodec.Update, 110, 130, []int64{2, 6}}, {10, deltacodec.Update, 120, 120, []int64{3, 4, 5}}}, got, "scope, operation or commit split lost data")
	for _, bad := range []func(*streamingpb.TransformUpdateBlock){
		func(b *streamingpb.TransformUpdateBlock) { b.PartitionId = 0 },
		func(b *streamingpb.TransformUpdateBlock) { b.SchemaVersion = nil },
		func(b *streamingpb.TransformUpdateBlock) { b.Assignments[0].FieldId = 999 },
		func(b *streamingpb.TransformUpdateBlock) {
			b.Assignments[0].Literal = &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}
		},
		func(b *streamingpb.TransformUpdateBlock) { b.PrimaryKeys = nil },
	} {
		entry := proto.CloneOf(u(130, 10, 1))
		bad(entry.GetUpdate().Blocks[0])
		req.Entries = []*streamingpb.TransformLogEntry{del, entry}
		_, err := splitMaterializeGroups(req, 1)
		require.ErrorIs(t, err, merr.ErrDataIntegrity, "invalid block accepted")
	}
}
