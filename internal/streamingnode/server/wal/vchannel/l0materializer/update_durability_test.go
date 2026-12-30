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
	"encoding/base64"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/broker"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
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

func observeTransform(t *testing.T, m *L0Materializer, msg message.ImmutableMessage) {
	t.Helper()
	require.NoError(t, m.reader.(*walsummary.Manager).ObserveForRecovery(t.Context(), msg))
	m.ObserveMessage(msg)
}

func observeFlush(t *testing.T, m *L0Materializer, tracker *messageack.Tracker, tt uint64) {
	t.Helper()
	msg := walFlush(m.vchannel, tt)
	root := tracker.Track(msg)
	defer root.Release()
	handle := root.Clone()
	defer handle.Release()
	require.NoError(t, m.reader.(*walsummary.Manager).ObserveForRecovery(t.Context(), msg))
	m.RequestFlush(handle)
	m.ObserveMessage(msg)
}

func newUpdateMaterializer(t *testing.T, initial uint64) (*L0Materializer, *[]nodescheduler.Task) {
	t.Helper()
	scheduler := nodescheduler.New(1)
	t.Cleanup(scheduler.Close)
	var tasks []nodescheduler.Task
	submit := mockey.Mock(mockey.GetMethod(scheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
		tasks = append(tasks, task)
		return nil
	}).Build()
	t.Cleanup(func() { submit.UnPatch() })
	schema := testUpdateSchema()
	m := New(Config{
		VChannel: "p_1v0", MaterializedTimeTick: initial, Runtime: moduleapi.Runtime{Scheduler: scheduler},
		Reader:   walsummary.NewManager(walsummary.ManagerConfig{}),
		SchemaAt: func(uint64) *schemapb.CollectionSchema { return schema },
	})
	return m, &tasks
}

// Exercise the Summary reader, grouping, SyncTask, V2 router, encoder and
// broker request builder. Replace only native file IO and the remote RPC.
func TestDurabilityPartialRegistration(t *testing.T) {
	m, tasks := newUpdateMaterializer(t, 90)
	tr := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	var registered, encoded, dirty []uint64
	var attempts int
	b := broker.NewCoordBroker(nil, 1)
	save := mockey.Mock(mockey.GetMethod(b, "SaveBinlogPaths")).To(func(_ context.Context, req *datapb.SaveBinlogPathsRequest) error {
		attempts++
		require.Equal(t, datapb.SegmentLevel_L0, req.GetSegLevel())
		require.True(t, req.GetFlushed())
		require.Len(t, req.GetDeltalogs(), 1, "UPDATE missing from SaveBinlogPaths")
		require.Len(t, req.Deltalogs[0].Binlogs, 1)
		file := req.Deltalogs[0].Binlogs[0]
		require.Equal(t, map[uint64]int64{100: 10, 110: 11, 120: 10}[file.GetTimestampFrom()], req.GetPartitionID())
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
	}).Build()
	defer save.UnPatch()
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
	m.materializer = NewSyncMaterializer(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir())), allocator.NewLocalAllocator(1000, 2000), syncmgr.BrokerMetaWriter(b, 1))
	m.onMaterialized = func(tt uint64) {
		require.Zero(t, tr.CompletedPoint().TimeTick, "ack preceded dirty metadata")
		require.Contains(t, registered, uint64(110), "publish preceded registration")
		dirty = append(dirty, tt)
	}
	// Two partitions produce two groups in the same Summary batch.
	observeTransform(t, m, schemaLookupUpdate(100, 7))
	observeTransform(t, m, updateForPartition(m.vchannel, 110, 7, 11, 1))
	observeFlush(t, m, tr, 115)
	require.Len(t, *tasks, 1)
	task := (*tasks)[0]
	observeTransform(t, m, schemaLookupUpdate(120, 7))
	err := task.Execute(t.Context())
	require.True(t, errors.Is(err, nodescheduler.ErrDelay), "scheduler lost retry signal: %v", err)
	require.Equal(t, []uint64{100}, registered)
	require.EqualValues(t, 90, m.MaterializedTimeTick(), "failed second group advanced M")
	require.Empty(t, dirty)
	require.Zero(t, tr.CompletedPoint().TimeTick, "failed second group released flush")
	require.Same(t, task, m.task)
	require.NoError(t, task.Execute(t.Context()))
	require.Equal(t, []uint64{100, 110, 100, 110}, encoded, "retry changed prefix")
	require.Equal(t, []uint64{115}, dirty)
	require.EqualValues(t, 115, tr.CompletedPoint().TimeTick)
	require.EqualValues(t, 115, m.MaterializedTimeTick())
	require.Len(t, *tasks, 1)
	require.NoError(t, task.Execute(t.Context()))
	require.Equal(t, 4, attempts)
	m.onMaterialized = nil
	m.RequestBacklogThrough(120)
	require.Len(t, *tasks, 2)
	require.NoError(t, (*tasks)[1].Execute(t.Context()))
	require.EqualValues(t, 120, m.MaterializedTimeTick())
	require.Equal(t, []uint64{100, 110, 100, 110, 120}, encoded)
}

// Restore the persisted Summary, with no replay of the original UPDATE WAL.
func TestDurabilityReplayAfterPoison(t *testing.T) {
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	t.Run("persist", func(t *testing.T) {
		m, tasks := newUpdateMaterializer(t, 90)
		summary := walsummary.NewManager(walsummary.ManagerConfig{
			PChannel: "p1", Term: 1, Store: walsummary.NewStore(cm, "p1", 1), Runtime: m.runtime,
		})
		for _, tt := range []uint64{90, 100} {
			require.NoError(t, summary.ObserveForRecovery(t.Context(), schemaLookupUpdate(tt, 7)))
		}
		summary.RequestFlushThrough(100)
		for i := 0; i < len(*tasks); i++ {
			require.NoError(t, (*tasks)[i].Execute(t.Context()))
		}
		require.Len(t, summary.Manifest().GetChunks(), 1)
	})
	for _, version := range []int32{8, 7} {
		t.Run(map[int32]string{8: "wrong", 7: "restored"}[version], func(t *testing.T) {
			m, tasks := newUpdateMaterializer(t, 90)
			reader := walsummary.NewManager(walsummary.ManagerConfig{PChannel: "p1", Term: 2, Store: walsummary.NewStore(cm, "p1", 2)})
			require.NoError(t, reader.Restore(t.Context()))
			m.reader = reader
			schema := testUpdateSchema()
			schema.Version = version
			m.schemaAt = func(uint64) *schemapb.CollectionSchema { return schema }
			var calls int
			m.materializer = materializeFunc(func(req MaterializeRequest) error {
				calls++
				require.Len(t, req.Entries, 1, "durable prefix replayed twice")
				require.EqualValues(t, 100, req.Entries[0].GetTimeTick())
				require.Len(t, req.Entries[0].GetUpdate().GetBlocks(), 1)
				_, err := splitMaterializeGroups(req, 1)
				return err
			})
			tr := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
			observeFlush(t, m, tr, 110)
			require.Len(t, *tasks, 1)
			err := (*tasks)[0].Execute(t.Context())
			require.Equal(t, 1, calls)
			if version == 8 {
				require.ErrorIs(t, err, merr.ErrDataIntegrity, "stale schema accepted")
				require.ErrorIs(t, m.terminalErr, merr.ErrDataIntegrity)
				require.Nil(t, m.task)
				require.EqualValues(t, 90, m.MaterializedTimeTick())
				require.Zero(t, tr.CompletedPoint().TimeTick)
			} else {
				require.NoError(t, err)
				require.EqualValues(t, 110, tr.CompletedPoint().TimeTick)
				require.EqualValues(t, 110, m.MaterializedTimeTick())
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

type updateTestCipher struct{ hook.Cipher }

func (updateTestCipher) GetUnsafeKey(ezID, collectionID int64) []byte {
	if ezID == 17 && collectionID == 1 {
		return []byte("test-key")
	}
	return nil
}

func TestUpdateHistoricalEncryption(t *testing.T) {
	schema := testUpdateSchema()
	schema.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "17"}}
	defer mockey.Mock(hookutil.GetCipher).Return(updateTestCipher{}).Build().UnPatch()
	var plugin *indexcgopb.StoragePluginContext
	defer mockey.Mock(packed.NewPackedWriter).To(func(_ []string, _ *arrow.Schema, _ int64, _ int64, _ []storagecommon.ColumnGroup, _ *indexpb.StorageConfig, got *indexcgopb.StoragePluginContext) (*packed.PackedWriter, error) {
		plugin = got
		return &packed.PackedWriter{}, nil
	}).Build().UnPatch()
	defer mockey.Mock((*packed.PackedWriter).WriteRecordBatch).Return(nil).Build().UnPatch()
	defer mockey.Mock((*packed.PackedWriter).CloseAndTell).Return([]int64{128}, nil).Build().UnPatch()
	b := broker.NewCoordBroker(nil, 1)
	save := mockey.Mock(mockey.GetMethod(b, "SaveBinlogPaths")).Return(nil).Build()
	defer save.UnPatch()
	writer := NewSyncMaterializer(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir())), allocator.NewLocalAllocator(1, 100), syncmgr.BrokerMetaWriter(b, 1))
	err := writer.Materialize(t.Context(), MaterializeRequest{
		VChannel: "p_1v0", TargetTimeTick: 120,
		SchemaAt: func(tt uint64) *schemapb.CollectionSchema {
			require.EqualValues(t, 100, tt)
			return schema
		},
		Entries: []*streamingpb.TransformLogEntry{messageutil.BuildTransformLogEntry(schemaLookupUpdate(100, 7), messageutil.TransformEntryOption{})},
	})
	require.NoError(t, err)
	require.EqualValues(t, 17, plugin.GetEncryptionZoneId())
	require.EqualValues(t, 1, plugin.GetCollectionId())
	require.Equal(t, base64.StdEncoding.EncodeToString([]byte("test-key")), plugin.GetEncryptionKey())
	require.Equal(t, 1, save.Times())
}
