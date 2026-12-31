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

package importv2

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/mocks"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/function/embedding"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/internal/util/importutilv2/binlog"
	"github.com/milvus-io/milvus/internal/util/testutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestSnapshotPartitionMappingTaskMismatch(t *testing.T) {
	paramtable.Init()
	file := &internalpb.ImportFile{SnapshotSource: &internalpb.SnapshotImportSource{Version: 3, TargetPartitionId: 20}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
	for _, partitions := range [][]int64{{10}, {10, 20}} {
		manager := NewTaskManager()
		pre := NewPreImportTask(&datapb.PreImportRequest{TaskID: 1, Schema: schema, PartitionIDs: partitions, ImportFiles: []*internalpb.ImportFile{file}}, manager, nil, taskcommon.Resource{})
		imp := NewImportTask(&datapb.ImportRequest{TaskID: 2, Schema: schema, PartitionIDs: partitions, Files: []*internalpb.ImportFile{file}}, manager, nil, nil, taskcommon.Resource{})
		for _, task := range []Task{pre, imp} {
			manager.Add(task)
			require.ErrorIs(t, conc.AwaitAll(task.Execute()...), merr.ErrServiceInternal)
			require.Equal(t, datapb.ImportTaskStateV2_Failed, manager.Get(task.GetTaskID()).GetState())
			task.Cancel()
		}
	}
}

func TestSnapshotInlineL0RejectedBothPhases(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
	options := importutilv2.Options{{Key: importutilv2.BackupFlag, Value: "true"}, {Key: importutilv2.SourceType, Value: importutilv2.SourceTypeSnapshot}}
	for _, packedDelta := range []bool{false, true} {
		file := &internalpb.ImportFile{SnapshotSource: &internalpb.SnapshotImportSource{
			Version: 1, ManifestPath: packed.MarshalManifestPath("snapshot/data", 7),
		}}
		if packedDelta {
			file.SnapshotSource.ManifestL0Deltalogs = []string{"delta"}
		} else {
			file.SnapshotSource.LegacyL0Deltalogs = []string{"delta"}
		}
		// Exercise actual task execution after a wire/catalog round trip. Nil
		// storage clients ensure an old task cannot start reading its inputs.
		encoded, err := proto.Marshal(file)
		require.NoError(t, err)
		recovered := &internalpb.ImportFile{}
		require.NoError(t, proto.Unmarshal(encoded, recovered))
		manager := NewTaskManager()
		pre := NewPreImportTask(&datapb.PreImportRequest{TaskID: 1, Schema: schema, Options: options, ImportFiles: []*internalpb.ImportFile{recovered}}, manager, nil, taskcommon.Resource{})
		imp := NewImportTask(&datapb.ImportRequest{TaskID: 2, Schema: schema, Options: options, Files: []*internalpb.ImportFile{recovered}}, manager, nil, nil, taskcommon.Resource{})
		for _, task := range []Task{pre, imp} {
			manager.Add(task)
			require.ErrorIs(t, conc.AwaitAll(task.Execute()...), merr.ErrServiceUnimplemented)
			require.Equal(t, datapb.ImportTaskStateV2_Failed, manager.Get(task.GetTaskID()).GetState())
			require.Contains(t, manager.Get(task.GetTaskID()).GetReason(), "inline L0 are no longer supported")
			task.Cancel()
		}
	}
}

func TestSnapshotSharedL0MissingInventoryBothPhases(t *testing.T) {
	paramtable.Init()
	file := &internalpb.ImportFile{SnapshotSource: &internalpb.SnapshotImportSource{
		Version: 5, SourceChannel: "source", SourcePartitionId: 10, ManifestPath: packed.MarshalManifestPath("snapshot/data", 7),
	}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
	options := importutilv2.Options{{Key: importutilv2.BackupFlag, Value: "true"}, {Key: importutilv2.SourceType, Value: importutilv2.SourceTypeSnapshot}}
	manager := NewTaskManager()
	pre := NewPreImportTask(&datapb.PreImportRequest{TaskID: 1, Schema: schema, Options: options, ImportFiles: []*internalpb.ImportFile{file}}, manager, nil, taskcommon.Resource{})
	imp := NewImportTask(&datapb.ImportRequest{TaskID: 2, Schema: schema, Options: options, Files: []*internalpb.ImportFile{file}}, manager, nil, nil, taskcommon.Resource{})
	for _, task := range []Task{pre, imp} {
		manager.Add(task)
		require.ErrorContains(t, conc.AwaitAll(task.Execute()...), "lost its shared L0 inventory")
		require.Equal(t, datapb.ImportTaskStateV2_Failed, manager.Get(task.GetTaskID()).GetState())
		task.Cancel()
	}
}

func TestSnapshotCMEKTargetOnlyNullableTextBothPhases(t *testing.T) {
	type projectedRecordReader struct {
		storage.RecordReader
		record storage.Record
		read   bool
	}
	paramtable.Init()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "target_only_text", DataType: schemapb.DataType_Text, Nullable: true},
	}}
	schema.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "10"}}
	cipher := hookutil.ImportCipherContext{
		Source: &indexcgopb.StoragePluginContext{EncryptionZoneId: 10, EncryptionKey: "c291cmNl"},
		Target: &indexcgopb.StoragePluginContext{EncryptionZoneId: 10, EncryptionKey: "dGFyZ2V0"},
	}
	memoryPatch := mockey.Mock(GetMemoryAllocator).Return(NewMemoryAllocator(4 << 30)).Build()
	defer memoryPatch.UnPatch()
	fieldIDsPatch := mockey.Mock(packed.GetManifestFieldIDs).
		Return(map[int64]struct{}{common.RowIDField: {}, common.TimeStampField: {}, 100: {}}, nil).Build()
	defer fieldIDsPatch.UnPatch()
	fragmentsPatch := mockey.Mock(packed.ReadFragmentsFromManifest).Return([]packed.Fragment(nil), nil).Build()
	defer fragmentsPatch.UnPatch()
	lobPatch := mockey.Mock(packed.GetManifestLobFiles).Return([]packed.LobFileInfo(nil), nil).Build()
	defer lobPatch.UnPatch()
	deltaPatch := mockey.Mock(packed.GetDeltaLogPathsFromManifest).Return([]string(nil), nil).Build()
	defer deltaPatch.UnPatch()
	nextPatch := mockey.Mock((*projectedRecordReader).Next).To(func(r *projectedRecordReader) (storage.Record, error) {
		if r.read {
			return nil, io.EOF
		}
		r.read = true
		return r.record, nil
	}).Build()
	defer nextPatch.UnPatch()
	closePatch := mockey.Mock((*projectedRecordReader).Close).To(func(r *projectedRecordReader) error {
		if r.record != nil {
			r.record.Release()
			r.record = nil
		}
		return nil
	}).Build()
	defer closePatch.UnPatch()
	openCount := 0
	openPatch := mockey.Mock(storage.NewRecordReaderFromManifest).To(func(_ string, readSchema *schemapb.CollectionSchema,
		_ int64, _ *indexpb.StorageConfig, sourceContext *indexcgopb.StoragePluginContext, _ ...storage.RwOption,
	) (storage.RecordReader, error) {
		openCount++
		assert.Same(t, cipher.Source, sourceContext)
		assert.False(t, typeutil.HasTextField(readSchema))
		record, err := storage.ValueSerializer([]*storage.Value{{Value: map[int64]any{
			common.RowIDField: int64(1), common.TimeStampField: int64(100), 100: int64(42),
		}}}, readSchema)
		return &projectedRecordReader{record: record}, err
	}).Build()
	defer openPatch.UnPatch()
	imported := 0
	syncPatch := mockey.Mock((*ImportTask).submitRows).To(func(_ *ImportTask, rows *storage.InsertData, _ *importOutputs) error {
		imported += rows.GetRowNum()
		assert.Equal(t, int64(42), rows.Data[100].GetRow(0))
		assert.Equal(t, []bool{false}, rows.Data[101].GetValidData())
		assert.Nil(t, rows.Data[101].GetRow(0), "the target-only TEXT must be NULL at the write boundary")
		return nil
	}).Build()
	defer syncPatch.UnPatch()
	file := &internalpb.ImportFile{Id: 1, SnapshotSource: &internalpb.SnapshotImportSource{
		Version: 1, ManifestPath: packed.MarshalManifestPath("snapshot/data/20", 7), SourceCommitTimestamp: 100,
	}}
	options := importutilv2.Options{
		{Key: importutilv2.BackupFlag, Value: "true"},
		{Key: importutilv2.SourceType, Value: importutilv2.SourceTypeSnapshot},
		{Key: importutilv2.EZK, Value: "source-ezk"},
	}
	manager := NewTaskManager()
	pre := NewPreImportTask(&datapb.PreImportRequest{
		TaskID: 1, Schema: schema, Options: options, StorageConfig: &indexpb.StorageConfig{},
		ImportFiles: []*internalpb.ImportFile{file}, PartitionIDs: []int64{10}, Vchannels: []string{"target"},
	}, manager, nil, taskcommon.Resource{}, cipher).(*PreImportTask)
	defer pre.Cancel()
	imp := NewImportTask(&datapb.ImportRequest{
		TaskID: 2, Schema: schema, Options: options, StorageConfig: &indexpb.StorageConfig{}, Files: []*internalpb.ImportFile{file},
		Ts: 999, IDRange: &datapb.IDRange{Begin: 100, End: 110}, PartitionIDs: []int64{10}, Vchannels: []string{"target"},
	}, manager, nil, nil, taskcommon.Resource{}, cipher).(*ImportTask)
	defer imp.Cancel()
	for _, task := range []Task{pre, imp} {
		manager.Add(task)
		require.NoError(t, conc.AwaitAll(task.Execute()...))
	}
	require.EqualValues(t, 1, manager.Get(1).(*PreImportTask).GetFileStats()[0].GetTotalRows())
	require.Equal(t, 1, imported)
	require.Equal(t, 2, openCount)
	require.True(t, typeutil.HasTextField(schema), "projection must not remove the target field")
}

func TestSnapshotSharedTaskLifecycle(t *testing.T) {
	paramtable.Init()
	for _, mode := range []string{"parallel", "single_worker", "read_error", "load_error", "admission_error", "cancel", "cancel_wait_slot", "cancel_after_read", "late_worker"} {
		t.Run(mode, func(t *testing.T) {
			poolSize := 2
			if mode == "single_worker" {
				poolSize = 1
			}
			pool := conc.NewPool[any](poolSize)
			defer pool.Release()
			poolPatch := mockey.Mock(GetExecPool).Return(pool).Build()
			defer poolPatch.UnPatch()
			ma := NewMemoryAllocator(8 << 30).(*memoryAllocator)
			if mode == "cancel_wait_slot" {
				old := paramtable.Get().DataNodeCfg.ImportMemoryLimitPercentage.SwapTempValue("100")
				defer paramtable.Get().DataNodeCfg.ImportMemoryLimitPercentage.SwapTempValue(old)
				ma.systemTotalMemory = (16 << 20) + 2*paramtable.Get().DataNodeCfg.ImportDeleteBufferSize.GetAsInt64()
			}
			if mode == "admission_error" {
				ma.systemTotalMemory = 0
			}
			memoryPatch := mockey.Mock(GetMemoryAllocator).Return(ma).Build()
			defer memoryPatch.UnPatch()
			manager := NewTaskManager()
			task := NewPreImportTask(&datapb.PreImportRequest{
				ReadBasisBytes: 64 << 20,
				TaskID:         1, SnapshotL0Source: &internalpb.SnapshotImportL0Source{},
			}, manager, nil, taskcommon.Resource{})
			defer task.Cancel()
			manager.Add(task)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			shared := &binlog.SnapshotL0Deletes{}
			var loads, reads atomic.Int64
			started := make(chan struct{}, 4)
			proceed := make(chan struct{})
			peerCanceled := make(chan struct{}, 2)
			closePeer := make(chan struct{})
			cause := merr.ErrIoKeyNotFound
			// Hold one pool slot until the first worker drains the task. Its
			// later sibling must not reload L0 or hold up memory release.
			var occupied *conc.Future[any]
			unblockPool := make(chan struct{})
			if mode == "late_worker" {
				occupied = pool.Submit(func() (any, error) { <-unblockPool; return nil, nil })
			}
			done := make(chan error, 1)
			go func() {
				futures := task.(*PreImportTask).executeSnapshotSharedRead(ctx, 4,
					func(context.Context, int64, int64) (*binlog.SnapshotL0Deletes, error) {
						loads.Add(1)
						if mode == "load_error" {
							return nil, cause
						}
						return shared, nil
					},
					func(ctx context.Context, i int, row, budget int64, got *binlog.SnapshotL0Deletes) error {
						if got != shared || row <= 0 || budget <= 0 {
							return merr.ErrServiceInternal
						}
						reads.Add(1)
						started <- struct{}{}
						if mode == "read_error" && i == 0 {
							<-proceed
							return cause
						}
						if mode == "read_error" || mode == "cancel" || mode == "cancel_wait_slot" {
							<-ctx.Done()
							peerCanceled <- struct{}{}
							<-closePeer
							return ctx.Err()
						}
						if mode == "cancel_after_read" {
							cancel()
						}
						if mode == "parallel" {
							<-proceed
						}
						return nil
					})
				done <- conc.AwaitAll(futures...)
			}()
			if mode == "parallel" || mode == "read_error" || mode == "cancel" || mode == "cancel_wait_slot" {
				waitReaders := 2
				if mode == "cancel_wait_slot" {
					waitReaders = 1
				}
				for i := 0; i < waitReaders; i++ {
					select {
					case <-started:
					case <-time.After(5 * time.Second):
						t.Fatal("workers did not start concurrently")
					}
				}
				if mode == "cancel_wait_slot" {
					require.Eventually(t, func() bool { return pool.Running() == 2 }, time.Second, time.Millisecond)
					// Give the second admitted pool worker a chance to wait on
					// the sole memory slot held by the blocked first reader.
					time.Sleep(20 * time.Millisecond)
				}
				if mode == "cancel" || mode == "cancel_wait_slot" {
					cancel()
				}
				close(proceed)
				if mode != "parallel" {
					select {
					case <-peerCanceled:
					case <-time.After(time.Second):
						t.Fatal("failure/cancellation did not reach sibling")
					}
				}
				ma.mutex.RLock()
				used := ma.usedMemory
				ma.mutex.RUnlock()
				if mode != "parallel" {
					require.Positive(t, used, "failed/canceled readers must close before releasing the reservation")
					select {
					case <-done:
						t.Fatal("task completed before the sibling closed")
					default:
					}
					close(closePeer)
				}
			}
			select {
			case err := <-done:
				switch mode {
				case "load_error", "read_error":
					require.ErrorIs(t, err, cause)
				case "admission_error":
					require.ErrorIs(t, err, merr.ErrServiceResourceInsufficient)
				case "cancel", "cancel_wait_slot", "cancel_after_read":
					require.ErrorIs(t, err, context.Canceled)
				default:
					require.NoError(t, err)
					require.EqualValues(t, 4, reads.Load())
				}
				if err != nil {
					require.Equal(t, datapb.ImportTaskStateV2_Failed, manager.Get(1).GetState())
				}
			case <-time.After(5 * time.Second):
				t.Fatal("task did not finish/release with limited execution slots")
			}
			require.Zero(t, ma.usedMemory)
			if mode == "admission_error" {
				require.Zero(t, loads.Load())
			} else {
				require.EqualValues(t, 1, loads.Load())
			}
			if occupied != nil {
				close(unblockPool)
				require.NoError(t, conc.AwaitAll(occupied))
			}
		})
	}
}

func TestSnapshotL0BothImportPhases(t *testing.T) {
	type phaseRecordReader struct {
		storage.RecordReader
		record storage.Record
		read   bool
	}
	paramtable.Init()
	pool := conc.NewPool[any](1)
	defer pool.Release()
	poolPatch := mockey.Mock(GetExecPool).Return(pool).Build()
	defer poolPatch.UnPatch()
	const taskMemory = 4 << 30
	ma := NewMemoryAllocator(taskMemory).(*memoryAllocator)
	memoryPatch := mockey.Mock(GetMemoryAllocator).Return(ma).Build()
	defer memoryPatch.UnPatch()
	for _, mode := range []string{"manifest_source_commit", "zero_rows", "clamped_buffer", "preimport_admission", "import_admission", "cancel_import", "shared", "shared_mapped", "shared_packed", "shared_mixed_multi", "shared_mixed_corrupt", "shared_source_commit", "shared_multi", "shared_missing", "shared_external_multi", "external_no_l0_multi", "shared_large", "shared_large_preimport_budget", "shared_large_import_budget"} {
		t.Run(mode, func(t *testing.T) {
			external := strings.Contains(mode, "external")
			multi := strings.HasSuffix(mode, "multi")
			if mode == "clamped_buffer" {
				// Both phases must fit a row batch beside delete/bitmap budgets, even
				// when their preferred row buffer would exhaust the allowance.
				ma.systemTotalMemory = 2600 * 1024 * 1024
				defer func() { ma.systemTotalMemory = taskMemory }()
			}
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
			cm := storage.NewLocalChunkManager()
			deltaPath := filepath.Join(t.TempDir(), "l0.delta")
			storageCfg := &indexpb.StorageConfig{StorageType: "local", RootPath: filepath.Dir(deltaPath)}
			var targetCM storage.ChunkManager = cm
			targetCfg := storageCfg
			var resolutions atomic.Int64
			if external {
				targetCM = storage.NewLocalChunkManager()
				targetCfg = &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir(), BucketName: "target"}
				resolve := mockey.Mock(snapshotstorage.ResolveSnapshotReadStorage).To(func(context.Context, *objectstorage.Config, string, string) (*snapshotstorage.ResolvedForeignStorage, error) {
					resolutions.Add(1)
					return &snapshotstorage.ResolvedForeignStorage{ForeignCM: cm, ForeignStorageConfig: storageCfg}, nil
				}).Build()
				defer resolve.UnPatch()
			}
			ts := uint64(200)
			if mode == "zero_rows" {
				ts = 400
			}
			pks := []storage.PrimaryKey{storage.NewInt64PrimaryKey(1), storage.NewInt64PrimaryKey(2)}
			timestamps := []uint64{ts, ts}
			if strings.HasPrefix(mode, "shared_large") {
				// The real decoder must retain more distinct keys than the old
				// 16 MiB budget allowed, even though few match this data segment.
				for pk := int64(3); pk <= 16*1024*1024/128+1; pk++ {
					pks = append(pks, storage.NewInt64PrimaryKey(pk))
					timestamps = append(timestamps, ts)
				}
			}
			mixed := strings.HasPrefix(mode, "shared_mixed")
			if mixed {
				// Each object must remove a different row. Opening just one or
				// skipping the second file leaves an extra row in both phases.
				pks, timestamps = pks[:1], timestamps[:1]
			}
			deltaRecord, _, _, err := storage.BuildDeleteRecord(pks, timestamps)
			require.NoError(t, err)
			deltaVersion := storage.StorageV1
			if mode == "manifest_source_commit" || mode == "shared_packed" {
				deltaVersion = storage.StorageV2
			}
			writer, err := storage.NewDeltalogWriter(context.Background(), 1, 10, 30, 1, schemapb.DataType_Int64, deltaPath,
				storage.WithVersion(deltaVersion), storage.WithStorageConfig(storageCfg), storage.WithUploader(cm.MultiWrite))
			require.NoError(t, err)
			require.NoError(t, writer.Write(deltaRecord))
			deltaRecord.Release()
			require.NoError(t, writer.Close())
			packedPath := filepath.Join(storageCfg.RootPath, "second.delta")
			if mixed {
				rec, _, _, err := storage.BuildDeleteRecord([]storage.PrimaryKey{storage.NewInt64PrimaryKey(2)}, []uint64{ts})
				require.NoError(t, err)
				w, err := storage.NewDeltalogWriter(t.Context(), 1, 10, 31, 2, schemapb.DataType_Int64, packedPath,
					storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(storageCfg))
				require.NoError(t, err)
				require.NoError(t, w.Write(rec))
				rec.Release()
				require.NoError(t, w.Close())
			}
			var deltaOpens atomic.Int64
			openPatch := mockey.Mock((*storage.LocalChunkManager).MultiRead).When(func(*storage.LocalChunkManager, context.Context, []string) bool {
				deltaOpens.Add(1)
				return false // Count legacy downloads but run the real storage decoder.
			}).Return(nil, nil).Build()
			defer openPatch.UnPatch()
			nextPatch := mockey.Mock((*phaseRecordReader).Next).To(func(r *phaseRecordReader) (storage.Record, error) {
				if r.read {
					return nil, io.EOF
				}
				r.read = true
				return r.record, nil
			}).Build()
			defer nextPatch.UnPatch()
			closePatch := mockey.Mock((*phaseRecordReader).Close).To(func(r *phaseRecordReader) error {
				if r.record != nil {
					r.record.Release()
					r.record = nil
				}
				return nil
			}).Build()
			defer closePatch.UnPatch()
			manifestPatch := mockey.Mock(storage.NewManifestRecordReader).To(func(_ context.Context, _ string, _ *schemapb.CollectionSchema, _ ...storage.RwOption) (storage.RecordReader, error) {
				var values []*storage.Value
				for i, row := range [][2]int64{{1, 100}, {1, 300}, {2, 100}} {
					values = append(values, &storage.Value{Value: map[int64]any{0: int64(i + 1), 1: row[1], 100: row[0]}})
				}
				record, err := storage.ValueSerializer(values, typeutil.AppendSystemFields(schema))
				return &phaseRecordReader{record: record}, err
			}).Build()
			defer manifestPatch.UnPatch()
			fieldIDsPatch := mockey.Mock(packed.GetManifestFieldIDs).
				When(func(_ string, cfg *indexpb.StorageConfig) bool {
					assert.Same(t, storageCfg, cfg, "manifest reads must use the resolved source configuration")
					return true
				}).
				Return(map[int64]struct{}{0: {}, 1: {}, 100: {}}, nil).Build()
			defer fieldIDsPatch.UnPatch()
			fragmentsPatch := mockey.Mock(packed.ReadFragmentsFromManifest).Return([]packed.Fragment(nil), nil).Build()
			defer fragmentsPatch.UnPatch()
			lobPatch := mockey.Mock(packed.GetManifestLobFiles).Return([]packed.LobFileInfo(nil), nil).Build()
			defer lobPatch.UnPatch()
			var manifestDeletes []string
			if mode == "manifest_source_commit" || mode == "shared_packed" {
				manifestDeletes = []string{deltaPath}
			}
			deltaPatch := mockey.Mock(packed.GetDeltaLogPathsFromManifest).Return(manifestDeletes, nil).Build()
			defer deltaPatch.UnPatch()
			var imported []int64
			syncPatch := mockey.Mock((*ImportTask).submitRows).To(func(task *ImportTask, rows *storage.InsertData, _ *importOutputs) error {
				assert.Same(t, targetCM, task.cm, "source resolution must not replace the target writer client")
				assert.Same(t, targetCfg, task.req.StorageConfig)
				for i := 0; i < rows.GetRowNum(); i++ {
					imported = append(imported, rows.Data[100].GetRow(i).(int64))
				}
				return nil
			}).Build()
			defer syncPatch.UnPatch()
			file := &internalpb.ImportFile{Id: 1, SnapshotSource: &internalpb.SnapshotImportSource{
				Version: 1, ManifestPath: packed.MarshalManifestPath("snapshot/data/20", 7),
			}}
			want := []int64{1}
			if mode == "manifest_source_commit" || mode == "shared_source_commit" {
				file.SnapshotSource.SourceCommitTimestamp = 300
				want = []int64{1, 1, 2}
			}
			if mode == "external_no_l0_multi" {
				want = []int64{1, 1, 2}
			}
			if mode == "zero_rows" {
				want = nil
			}
			options := importutilv2.Options{{Key: importutilv2.BackupFlag, Value: "true"}, {Key: importutilv2.SourceType, Value: importutilv2.SourceTypeSnapshot}}
			if mode == "shared_mapped" {
				file.SnapshotSource.Version = 3
				file.SnapshotSource.TargetPartitionId = 10
				options = append(options, &commonpb.KeyValuePair{Key: importutilv2.PartitionMapping, Value: `{"source":"target"}`})
			}
			var l0Source *internalpb.SnapshotImportL0Source
			if mode != "manifest_source_commit" && mode != "external_no_l0_multi" {
				file.SnapshotSource.Version += 4
				file.SnapshotSource.SourceChannel = "source"
				file.SnapshotSource.SourcePartitionId = 42
				l0Source = &internalpb.SnapshotImportL0Source{SourceChannel: "source", SourcePartitionId: 42, LegacyL0Deltalogs: []string{deltaPath}}
				if mixed {
					l0Source.LegacyL0Deltalogs = []string{deltaPath, packedPath}
				}
				if mode == "shared_packed" {
					l0Source.LegacyL0Deltalogs = nil
					l0Source.ManifestL0Paths = []string{packed.MarshalManifestPath("root/l0", 1)}
				}
			}
			if external {
				file.SnapshotSource.Version++
				options = append(options,
					&commonpb.KeyValuePair{Key: importutilv2.ExternalSpec, Value: `{"extfs":{"region":"us-east-1"}}`},
					&commonpb.KeyValuePair{Key: importutilv2.SnapshotSourceURI, Value: "s3://source/root/snapshots/1/metadata/2.json"})
			}
			manager := NewTaskManager()
			taskFiles := []*internalpb.ImportFile{file}
			if multi {
				second := proto.Clone(file).(*internalpb.ImportFile)
				second.Id = 2
				second.SnapshotSource.SourceCommitTimestamp = 300
				taskFiles = append(taskFiles, second)
			}
			pre := NewPreImportTask(&datapb.PreImportRequest{
				TaskID: 1, Schema: schema, Options: options, ImportFiles: taskFiles,
				PartitionIDs: []int64{10}, Vchannels: []string{"target"}, StorageConfig: targetCfg,
				SnapshotL0Source: l0Source,
			}, manager, targetCM, taskcommon.Resource{})
			defer pre.Cancel()
			manager.Add(pre)
			if mode == "shared_large_preimport_budget" {
				old := paramtable.Get().DataNodeCfg.ImportDeleteBufferSize.SwapTempValue("16777216")
				defer paramtable.Get().DataNodeCfg.ImportDeleteBufferSize.SwapTempValue(old)
			}
			if mode == "preimport_admission" {
				ma.systemTotalMemory = 0
				defer func() { ma.systemTotalMemory = taskMemory }()
				require.ErrorIs(t, conc.AwaitAll(pre.Execute()...), merr.ErrServiceResourceInsufficient)
				require.Equal(t, datapb.ImportTaskStateV2_Failed, manager.Get(1).GetState())
				require.Zero(t, ma.usedMemory)
				return
			}
			require.NoError(t, conc.AwaitAll(pre.Execute()...))
			require.EqualValues(t, len(want), manager.Get(1).(*PreImportTask).GetFileStats()[0].GetTotalRows())
			if multi {
				require.EqualValues(t, 3, manager.Get(1).(*PreImportTask).GetFileStats()[1].GetTotalRows())
				if l0Source != nil {
					require.EqualValues(t, 1, deltaOpens.Load(), "PreImport must open shared L0 once, not once per segment")
				}
				want = append(want, 1, 1, 2)
			}
			if external {
				require.EqualValues(t, 1, resolutions.Load(), "PreImport shares one source client across L0 and segment readers")
			}
			require.Zero(t, ma.usedMemory)
			if mode == "shared_missing" {
				require.NoError(t, cm.Remove(context.Background(), deltaPath))
			}
			if mode == "shared_mixed_corrupt" {
				require.NoError(t, cm.Write(t.Context(), packedPath, []byte("PAR1")))
			}
			imp := NewImportTask(&datapb.ImportRequest{
				TaskID: 2, Schema: schema, Options: options, Files: taskFiles,
				Ts: 9999, IDRange: &datapb.IDRange{Begin: 100, End: 1000}, PartitionIDs: []int64{10}, Vchannels: []string{"target"},
				StorageConfig:    targetCfg,
				SnapshotL0Source: l0Source,
			}, manager, nil, targetCM, taskcommon.Resource{})
			defer imp.Cancel()
			manager.Add(imp)
			if mode == "import_admission" {
				ma.systemTotalMemory = 0
				defer func() { ma.systemTotalMemory = taskMemory }()
			}
			if mode == "shared_large_import_budget" {
				old := paramtable.Get().DataNodeCfg.ImportDeleteBufferSize.SwapTempValue("16777216")
				defer paramtable.Get().DataNodeCfg.ImportDeleteBufferSize.SwapTempValue(old)
			}
			if mode == "cancel_import" {
				imp.Cancel()
			}
			err = conc.AwaitAll(imp.Execute()...)
			if mode == "shared_missing" || mode == "shared_mixed_corrupt" || mode == "import_admission" || mode == "cancel_import" {
				require.Error(t, err)
				require.Equal(t, datapb.ImportTaskStateV2_Failed, manager.Get(2).GetState())
				if mode == "shared_mixed_corrupt" {
					require.Empty(t, imported)
				}
			} else {
				require.NoError(t, err)
				require.Equal(t, want, imported, "target commit timestamp must not participate in source delete ordering")
			}
			if l0Source != nil {
				require.Empty(t, file.SnapshotSource.LegacyL0Deltalogs)
				require.Empty(t, file.SnapshotSource.ManifestL0Deltalogs)
				require.GreaterOrEqual(t, file.SnapshotSource.Version, uint32(5))
			}
			if multi && l0Source != nil {
				require.EqualValues(t, 2, deltaOpens.Load(), "Import reloads once in its own task, never shares across phases")
			}
			if external {
				require.EqualValues(t, 2, resolutions.Load(), "Import must resolve again rather than retain the PreImport client")
			}
			require.Zero(t, ma.usedMemory)
		})
	}
}

func TestSnapshotReaderBudgetsAndCleanup(t *testing.T) {
	type snapshotErrorReader struct{ importutilv2.Reader }
	paramtable.Init()
	const mib = int64(1024 * 1024)
	oldDelete := paramtable.Get().DataNodeCfg.ImportDeleteBufferSize.SwapTempValue(strconv.FormatInt(16*mib, 10))
	defer paramtable.Get().DataNodeCfg.ImportDeleteBufferSize.SwapTempValue(oldDelete)
	oldPercentage := paramtable.Get().DataNodeCfg.ImportMemoryLimitPercentage.SwapTempValue("10")
	defer paramtable.Get().DataNodeCfg.ImportMemoryLimitPercentage.SwapTempValue(oldPercentage)
	ma := NewMemoryAllocator(240 * mib).(*memoryAllocator)
	memoryPatch := mockey.Mock(GetMemoryAllocator).Return(ma).Build()
	defer memoryPatch.UnPatch()
	pool := conc.NewPool[any](1)
	defer pool.Release()
	poolPatch := mockey.Mock(GetExecPool).Return(pool).Build()
	defer poolPatch.UnPatch()
	for _, tc := range []struct {
		name                                                    string
		preimport, snapshot, openError, pkRange, admissionError bool
	}{
		{"snapshot_preimport_read_error", true, true, false, false, false},
		{"snapshot_import_read_error", false, true, false, false, false},
		{"snapshot_preimport_open_error", true, true, true, false, false},
		{"snapshot_import_open_error", false, true, true, false, false},
		{"snapshot_preimport_admission_error", true, true, false, false, true},
		{"snapshot_import_admission_error", false, true, false, false, true},
		{"ordinary_preimport", true, false, false, false, false},
		{"ordinary_import_auto_id", false, false, false, false, false},
		{"ordinary_import_reserved_ids", false, false, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.admissionError {
				ma.systemTotalMemory = 0
				defer func() { ma.systemTotalMemory = 240 * mib }()
			}
			// Reader tests exercise the real timestamp check. Here inject its
			// typed read error to verify the real task does not publish success
			// or turn a corrupt source into an empty successful import.
			readErr := merr.WrapErrDataIntegrityMsg("raw row timestamp 400 above segment commit timestamp 300")
			file := &internalpb.ImportFile{Id: 1, SnapshotSource: &internalpb.SnapshotImportSource{
				Version: 1, ManifestPath: packed.MarshalManifestPath("snapshot/segment/10", 7), SourceCommitTimestamp: 300,
			}}
			var basis int64
			wantRow, wantDelete, wantReserved := 8*mib, 16*mib, 24*mib
			if !tc.snapshot {
				file.SnapshotSource = nil
				file.Paths = []string{"rows.json"}
				// Ordinary readers share the 64 MiB minimum across four rounds.
				// Only the snapshot reader reserves space for deletes.
				basis = 48 * mib
				wantRow = 16 * mib
				wantDelete, wantReserved = 0, 0
			}
			if tc.pkRange {
				file.IdRange = &commonpb.IDRange{Begin: 10, End: 20}
			}
			fakeReader := &snapshotErrorReader{}
			readPatch := mockey.Mock((*snapshotErrorReader).Read).Return(nil, readErr).Build()
			defer readPatch.UnPatch()
			sizePatch := mockey.Mock((*snapshotErrorReader).Size).Return(int64(1), nil).Build()
			defer sizePatch.UnPatch()
			closed := false
			closePatch := mockey.Mock((*snapshotErrorReader).Close).To(func(_ *snapshotErrorReader) {
				closed = true
			}).Build()
			defer closePatch.UnPatch()
			factoryPatch := mockey.Mock((*importutilv2.ReaderFactory).NewReader).To(func(_ *importutilv2.ReaderFactory, _ context.Context,
				_ *schemapb.CollectionSchema, gotFile *internalpb.ImportFile, rowBuffer int,
				deleteBudget int64, _ *binlog.SnapshotL0Deletes,
			) (importutilv2.Reader, error) {
				if gotFile != file {
					return nil, merr.WrapErrServiceInternalMsg("task did not retain its import file")
				}
				if int64(rowBuffer) != wantRow || deleteBudget != wantDelete || ma.usedMemory != wantReserved {
					return nil, merr.WrapErrServiceInternalMsg("reader budgets do not match the clamped reservation")
				}
				if tc.openError {
					return nil, readErr
				}
				return fakeReader, nil
			}).Build()
			defer factoryPatch.UnPatch()

			manager := NewTaskManager()
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: !tc.snapshot},
			}}
			options := importutilv2.Options{
				{Key: importutilv2.BackupFlag, Value: "true"},
				{Key: importutilv2.SourceType, Value: importutilv2.SourceTypeSnapshot},
			}
			if !tc.snapshot {
				options = nil
			}
			var task Task
			if tc.preimport {
				task = NewPreImportTask(&datapb.PreImportRequest{
					TaskID: 1, Schema: schema, Options: options, ReadBasisBytes: basis,
					ImportFiles: []*internalpb.ImportFile{file}, PartitionIDs: []int64{1}, Vchannels: []string{"v1"},
				}, manager, nil, taskcommon.Resource{})
			} else {
				task = NewImportTask(&datapb.ImportRequest{
					TaskID: 1, Schema: schema, Options: options, ReadBasisBytes: basis,
					Files: []*internalpb.ImportFile{file}, PartitionIDs: []int64{1}, Vchannels: []string{"v1"},
				}, manager, nil, nil, taskcommon.Resource{})
			}
			defer task.Cancel()
			manager.Add(task)
			futures := task.Execute()
			require.Len(t, futures, 1)
			select {
			case <-futures[0].Inner():
			case <-time.After(10 * time.Second):
				t.Fatal("import phase did not finish after a terminal reader error")
			}
			_, err := futures[0].Await()
			if tc.admissionError {
				require.ErrorIs(t, err, merr.ErrServiceResourceInsufficient)
				require.Zero(t, factoryPatch.Times(), "admission failure must not open a reader")
			} else {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.Contains(t, manager.Get(1).GetReason(), "raw row timestamp")
			}
			require.Equal(t, datapb.ImportTaskStateV2_Failed, manager.Get(1).GetState())
			require.Equal(t, !tc.openError && !tc.admissionError, closed, "task must close every successfully opened reader")
			require.Zero(t, ma.usedMemory, "task must release the clamped reservation on failure")
		})
	}
}

type sampleRow struct {
	FieldString      string    `json:"pk,omitempty"`
	FieldInt64       int64     `json:"int64,omitempty"`
	FieldFloatVector []float32 `json:"vec,omitempty"`
}

type sampleContent struct {
	Rows []sampleRow `json:"rows,omitempty"`
}

type mockReader struct {
	io.Reader
	io.Closer
	io.ReaderAt
	io.Seeker
	size int64
}

func (mr *mockReader) Size() (int64, error) {
	return mr.size, nil
}

type SchedulerSuite struct {
	suite.Suite

	numRows int
	schema  *schemapb.CollectionSchema

	cm        storage.ChunkManager
	reader    *importutilv2.MockReader
	syncMgr   *syncmgr.MockSyncManager
	manager   TaskManager
	scheduler *scheduler
}

func (s *SchedulerSuite) SetupSuite() {
	paramtable.Init()
}

func (s *SchedulerSuite) SetupTest() {
	s.numRows = 100
	s.schema = &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "pk",
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "128"},
				},
			},
			{
				FieldID:  101,
				Name:     "vec",
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "4",
					},
				},
			},
			{
				FieldID:  102,
				Name:     "int64",
				DataType: schemapb.DataType_Int64,
			},
		},
	}

	s.manager = NewTaskManager()
	s.syncMgr = syncmgr.NewMockSyncManager(s.T())
	s.scheduler = NewScheduler(s.manager).(*scheduler)
}

func (s *SchedulerSuite) TearDownTest() {
	s.scheduler.Close()
}

func (s *SchedulerSuite) TestScheduler_Slots() {
	preimportReq := &datapb.PreImportRequest{
		JobID:        1,
		TaskID:       2,
		CollectionID: 3,
		PartitionIDs: []int64{4},
		Vchannels:    []string{"ch-0"},
		Schema:       s.schema,
		ImportFiles:  []*internalpb.ImportFile{{Paths: []string{"dummy.json"}}},
		TaskSlot:     10,
	}
	preimportTask := NewPreImportTask(preimportReq, s.manager, s.cm, taskcommon.Resource{})
	s.manager.Add(preimportTask)

	slots := s.scheduler.Slots()
	s.Equal(int64(10), slots)
}

func (s *SchedulerSuite) TestScheduler_Resource() {
	// A pending task books what DataCoord priced it at.
	preimportReq := &datapb.PreImportRequest{
		JobID:        1,
		TaskID:       2,
		CollectionID: 3,
		PartitionIDs: []int64{4},
		Vchannels:    []string{"ch-0"},
		Schema:       s.schema,
		ImportFiles:  []*internalpb.ImportFile{{Paths: []string{"dummy.json"}}},
		TaskSlot:     10,
	}
	s.manager.Add(NewPreImportTask(preimportReq, s.manager, s.cm, taskcommon.Resource{CPU: 1, Memory: 256 << 20}))
	s.Equal(taskcommon.Resource{CPU: 1, Memory: 256 << 20}, s.scheduler.Resource())

	// A second task adds to the ledger.
	importReq := &datapb.ImportRequest{
		JobID:        1,
		TaskID:       3,
		CollectionID: 3,
		PartitionIDs: []int64{4},
		Vchannels:    []string{"ch-0"},
		Schema:       s.schema,
		Files:        []*internalpb.ImportFile{{Paths: []string{"dummy.json"}}},
		TaskSlot:     10,
	}
	s.manager.Add(NewImportTask(importReq, s.manager, s.syncMgr, s.cm, taskcommon.Resource{CPU: 2, Memory: 512 << 20}))
	s.Equal(taskcommon.Resource{CPU: 3, Memory: 768 << 20}, s.scheduler.Resource())

	// A completed task no longer books anything.
	s.manager.Update(2, UpdateState(datapb.ImportTaskStateV2_Completed))
	s.manager.Update(3, UpdateState(datapb.ImportTaskStateV2_Completed))
	s.Equal(taskcommon.Resource{}, s.scheduler.Resource())
}

func (s *SchedulerSuite) TestScheduler_Start_Preimport() {
	content := &sampleContent{
		Rows: make([]sampleRow, 0),
	}
	for i := 0; i < 10; i++ {
		row := sampleRow{
			FieldString:      "No." + strconv.FormatInt(int64(i), 10),
			FieldInt64:       int64(99999999999999999 + i),
			FieldFloatVector: []float32{float32(i) + 0.1, float32(i) + 0.2, float32(i) + 0.3, float32(i) + 0.4},
		}
		content.Rows = append(content.Rows, row)
	}
	bytes, err := json.Marshal(content)
	s.NoError(err)

	cm := mocks.NewChunkManager(s.T())
	ioReader := strings.NewReader(string(bytes))
	cm.EXPECT().Size(mock.Anything, mock.Anything).Return(1024, nil)
	cm.EXPECT().Reader(mock.Anything, mock.Anything).Return(&mockReader{Reader: ioReader, Closer: io.NopCloser(ioReader)}, nil)
	s.cm = cm

	preimportReq := &datapb.PreImportRequest{
		JobID:        1,
		TaskID:       2,
		CollectionID: 3,
		PartitionIDs: []int64{4},
		Vchannels:    []string{"ch-0"},
		Schema:       s.schema,
		ImportFiles:  []*internalpb.ImportFile{{Paths: []string{"dummy.json"}}},
	}
	preimportTask := NewPreImportTask(preimportReq, s.manager, s.cm, taskcommon.Resource{})
	s.manager.Add(preimportTask)

	go s.scheduler.Start()
	defer s.scheduler.Close()
	s.Eventually(func() bool {
		return s.manager.Get(preimportTask.GetTaskID()).GetState() == datapb.ImportTaskStateV2_Completed
	}, 10*time.Second, 100*time.Millisecond)
}

func (s *SchedulerSuite) TestScheduler_Start_Preimport_Failed() {
	content := &sampleContent{
		Rows: make([]sampleRow, 0),
	}
	for i := 0; i < 10; i++ {
		var row sampleRow
		if i == 0 { // make rows not consistent
			row = sampleRow{
				FieldString:      "No." + strconv.FormatInt(int64(i), 10),
				FieldFloatVector: []float32{float32(i) + 0.1, float32(i) + 0.2, float32(i) + 0.3, float32(i) + 0.4},
			}
		} else {
			row = sampleRow{
				FieldString:      "No." + strconv.FormatInt(int64(i), 10),
				FieldInt64:       int64(99999999999999999 + i),
				FieldFloatVector: []float32{float32(i) + 0.1, float32(i) + 0.2, float32(i) + 0.3, float32(i) + 0.4},
			}
		}
		content.Rows = append(content.Rows, row)
	}
	bytes, err := json.Marshal(content)
	s.NoError(err)

	cm := mocks.NewChunkManager(s.T())
	ioReader := strings.NewReader(string(bytes))
	cm.EXPECT().Size(mock.Anything, mock.Anything).Return(1024, nil)
	cm.EXPECT().Reader(mock.Anything, mock.Anything).Return(&mockReader{Reader: ioReader, Closer: io.NopCloser(ioReader)}, nil)
	s.cm = cm

	preimportReq := &datapb.PreImportRequest{
		JobID:        1,
		TaskID:       2,
		CollectionID: 3,
		PartitionIDs: []int64{4},
		Vchannels:    []string{"ch-0"},
		Schema:       s.schema,
		ImportFiles:  []*internalpb.ImportFile{{Paths: []string{"dummy.json"}}},
	}
	preimportTask := NewPreImportTask(preimportReq, s.manager, s.cm, taskcommon.Resource{})
	s.manager.Add(preimportTask)

	go s.scheduler.Start()
	defer s.scheduler.Close()
	s.Eventually(func() bool {
		return s.manager.Get(preimportTask.GetTaskID()).GetState() == datapb.ImportTaskStateV2_Failed
	}, 10*time.Second, 100*time.Millisecond)
}

func (s *SchedulerSuite) TestScheduler_Start_Import() {
	content := &sampleContent{
		Rows: make([]sampleRow, 0),
	}
	for i := 0; i < 10; i++ {
		row := sampleRow{
			FieldString:      "No." + strconv.FormatInt(int64(i), 10),
			FieldInt64:       int64(99999999999999999 + i),
			FieldFloatVector: []float32{float32(i) + 0.1, float32(i) + 0.2, float32(i) + 0.3, float32(i) + 0.4},
		}
		content.Rows = append(content.Rows, row)
	}
	bytes, err := json.Marshal(content)
	s.NoError(err)

	cm := mocks.NewChunkManager(s.T())
	ioReader := strings.NewReader(string(bytes))
	cm.EXPECT().Reader(mock.Anything, mock.Anything).Return(&mockReader{Reader: ioReader, Closer: io.NopCloser(ioReader)}, nil)
	s.cm = cm

	s.syncMgr.EXPECT().SyncDataWithChunkManager(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, task syncmgr.Task, cm storage.ChunkManager, callbacks ...func(error) error) (*conc.Future[struct{}], error) {
		future := conc.Go(func() (struct{}, error) {
			return struct{}{}, nil
		})
		return future, nil
	})
	importReq := &datapb.ImportRequest{
		JobID:        10,
		TaskID:       11,
		CollectionID: 12,
		PartitionIDs: []int64{13},
		Vchannels:    []string{"v0"},
		Schema:       s.schema,
		Files: []*internalpb.ImportFile{
			{
				Paths: []string{"dummy.json"},
			},
		},
		Ts: 1000,
		IDRange: &datapb.IDRange{
			Begin: 0,
			End:   int64(s.numRows),
		},
		RequestSegments: []*datapb.ImportRequestSegment{
			{
				SegmentID:   14,
				PartitionID: 13,
				Vchannel:    "v0",
			},
		},
	}
	importTask := NewImportTask(importReq, s.manager, s.syncMgr, s.cm, taskcommon.Resource{})
	s.manager.Add(importTask)

	go s.scheduler.Start()
	defer s.scheduler.Close()
	s.Eventually(func() bool {
		return s.manager.Get(importTask.GetTaskID()).GetState() == datapb.ImportTaskStateV2_Completed
	}, 10*time.Second, 100*time.Millisecond)
}

func (s *SchedulerSuite) TestScheduler_Start_Import_Failed() {
	content := &sampleContent{
		Rows: make([]sampleRow, 0),
	}
	for i := 0; i < 10; i++ {
		row := sampleRow{
			FieldString:      "No." + strconv.FormatInt(int64(i), 10),
			FieldInt64:       int64(99999999999999999 + i),
			FieldFloatVector: []float32{float32(i) + 0.1, float32(i) + 0.2, float32(i) + 0.3, float32(i) + 0.4},
		}
		content.Rows = append(content.Rows, row)
	}
	bytes, err := json.Marshal(content)
	s.NoError(err)

	cm := mocks.NewChunkManager(s.T())
	ioReader := strings.NewReader(string(bytes))
	cm.EXPECT().Reader(mock.Anything, mock.Anything).Return(&mockReader{Reader: ioReader, Closer: io.NopCloser(ioReader)}, nil)
	s.cm = cm

	s.syncMgr.EXPECT().SyncDataWithChunkManager(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, task syncmgr.Task, cm storage.ChunkManager, callbacks ...func(error) error) (*conc.Future[struct{}], error) {
		future := conc.Go(func() (struct{}, error) {
			return struct{}{}, errors.New("mock err")
		})
		return future, nil
	})
	importReq := &datapb.ImportRequest{
		JobID:        10,
		TaskID:       11,
		CollectionID: 12,
		PartitionIDs: []int64{13},
		Vchannels:    []string{"v0"},
		Schema:       s.schema,
		Files: []*internalpb.ImportFile{
			{
				Paths: []string{"dummy.json"},
			},
		},
		Ts: 1000,
		IDRange: &datapb.IDRange{
			Begin: 0,
			End:   int64(s.numRows),
		},
		RequestSegments: []*datapb.ImportRequestSegment{
			{
				SegmentID:   14,
				PartitionID: 13,
				Vchannel:    "v0",
			},
		},
	}
	importTask := NewImportTask(importReq, s.manager, s.syncMgr, s.cm, taskcommon.Resource{})
	s.manager.Add(importTask)

	go s.scheduler.Start()
	defer s.scheduler.Close()
	s.Eventually(func() bool {
		return s.manager.Get(importTask.GetTaskID()).GetState() == datapb.ImportTaskStateV2_Failed
	}, 10*time.Second, 100*time.Millisecond)
}

func (s *SchedulerSuite) TestScheduler_ReadFileStat() {
	importFile := &internalpb.ImportFile{
		Paths: []string{"dummy.json"},
	}

	var once sync.Once
	data, err := testutil.CreateInsertData(s.schema, s.numRows)
	s.NoError(err)
	s.reader = importutilv2.NewMockReader(s.T())
	s.reader.EXPECT().Size().Return(1024, nil)
	s.reader.EXPECT().Read().RunAndReturn(func() (*storage.InsertData, error) {
		var res *storage.InsertData
		once.Do(func() {
			res = data
		})
		if res != nil {
			return res, nil
		}
		return nil, io.EOF
	})
	preimportReq := &datapb.PreImportRequest{
		JobID:        1,
		TaskID:       2,
		CollectionID: 3,
		PartitionIDs: []int64{4},
		Vchannels:    []string{"ch-0"},
		Schema:       s.schema,
		ImportFiles:  []*internalpb.ImportFile{importFile},
	}
	preimportTask := NewPreImportTask(preimportReq, s.manager, s.cm, taskcommon.Resource{})
	s.manager.Add(preimportTask)
	err = preimportTask.(*PreImportTask).readFileStat(s.reader, 0)
	s.NoError(err)
}

func TestImportOutputsReplayAcrossFiles(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name    string
		syncErr error
	}{
		{"success", nil},
		{"sync failure", errors.New("sync failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := paramtable.Get().LocalStorageCfg.Path.Key
			paramtable.Get().Save(key, t.TempDir())
			t.Cleanup(func() { paramtable.Get().Reset(key) })
			req := &datapb.ImportRequest{
				TaskID: 1, CollectionID: 2, PartitionIDs: []int64{3}, Vchannels: []string{"ch"},
				ReadBasisBytes: 384, StorageVersion: storage.StorageV2,
				Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				}},
			}
			for id := range int64(4) {
				req.RequestSegments = append(req.RequestSegments, &datapb.ImportRequestSegment{
					SegmentID: id + 10, PartitionID: 3, Vchannel: "ch",
				})
			}
			manager := NewTaskManager()
			mgr := syncmgr.NewMockSyncManager(t)
			task := NewImportTask(req, manager, mgr, nil, taskcommon.Resource{}).(*ImportTask)
			defer task.Cancel()
			manager.Add(task)
			outputs := task.newOutputs()
			require.EqualValues(t, 48, outputs.spill.Share)
			require.True(t, outputs.plan.Stage)
			// Both files fill one share per segment. Replay preserves those boundaries.
			for range 2 {
				data := &storage.InsertData{Data: map[int64]storage.FieldData{
					common.RowIDField:     &storage.Int64FieldData{Data: make([]int64, 8)},
					common.TimeStampField: &storage.Int64FieldData{Data: make([]int64, 8)},
					100:                   &storage.Int64FieldData{Data: make([]int64, 8)},
				}}
				require.NoError(t, task.submitRows(data, outputs))
				require.DirExists(t, storage.OutputSpillRoot())
			}
			var rows []int64
			build := outputs.build
			outputs.build = func(segment *datapb.ImportRequestSegment, batch storage.OutputBatch) (*syncmgr.SyncTask, error) {
				rows = append(rows, batch.Rows)
				return build(segment, batch)
			}
			want := []int64{2, 2, 2, 2, 2, 2, 2, 2}
			if tc.syncErr != nil {
				want = want[:1]
			}
			mgr.EXPECT().SyncDataWithChunkManager(mock.Anything, mock.Anything, mock.Anything).
				Return(conc.Go(func() (struct{}, error) { return struct{}{}, tc.syncErr }), nil).Times(len(want))
			err := conc.BlockOnAll(outputs.finish(nil, manager, task.GetTaskID(), task.metaCaches)...)
			require.ErrorIs(t, err, tc.syncErr)
			require.Equal(t, want, rows)
			entries, err := os.ReadDir(storage.OutputSpillRoot())
			require.NoError(t, err)
			require.Empty(t, entries)
			if tc.syncErr != nil {
				failed := manager.Get(task.GetTaskID()).(*ImportTask)
				require.Equal(t, datapb.ImportTaskStateV2_Failed, failed.GetState())
				require.Empty(t, failed.GetSegmentsInfo())
			}
		})
	}
}

func TestEncryptedImportStagesSealedRecords(t *testing.T) {
	paramtable.Init()
	key := paramtable.Get().LocalStorageCfg.Path.Key
	paramtable.Get().Save(key, t.TempDir())
	t.Cleanup(func() { paramtable.Get().Reset(key) })
	plugin := &indexcgopb.StoragePluginContext{EncryptionZoneId: 7}
	for _, cipher := range []hookutil.ImportCipherContext{{Source: plugin}, {Target: plugin}} {
		req := &datapb.ImportRequest{RequestSegments: []*datapb.ImportRequestSegment{
			{SegmentID: 1}, {SegmentID: 2}, {SegmentID: 3}, {SegmentID: 4},
		}}
		outputs := newImportOutputs(t.Context(), req, taskcost.NewBudget(128), nil, nil, cipher, nil)
		require.True(t, outputs.plan.Stage)
		require.True(t, outputs.spill.Encrypted)
		batch := storage.DeleteBatch{Pks: []storage.PrimaryKey{storage.NewInt64PrimaryKey(1)}, Tss: []uint64{1}}
		require.NoError(t, outputs.append(1, 16, func() (storage.Record, error) {
			return batch.SelectRecord([]int{0}, false)
		}))
		entries, err := os.ReadDir(storage.OutputSpillRoot())
		require.NoError(t, err)
		require.Len(t, entries, 1)
		outputs.spill.Close()
		outputs.cancel(nil)
	}
}

func TestImportDrainCancelsSiblingsOnFailedHandoff(t *testing.T) {
	paramtable.Init()
	synctest.Test(t, func(t *testing.T) {
		req := &datapb.ImportRequest{RequestSegments: []*datapb.ImportRequestSegment{{SegmentID: 1}, {SegmentID: 2}}}
		outputs := newImportOutputs(t.Context(), req, taskcost.NewBudget(128<<20), nil, nil, hookutil.ImportCipherContext{}, nil)
		defer outputs.cancel(nil)
		cause := errors.New("previous handoff failed")
		first := outputs.writers[1]
		first.buffer.Rows = 1
		require.NoError(t, first.commits.Seal(func() (*syncmgr.SyncTask, error) {
			return nil, cause
		}))
		require.NoError(t, outputs.writers[2].commits.Seal(func() (*syncmgr.SyncTask, error) {
			<-outputs.ctx.Done()
			return nil, outputs.ctx.Err()
		}))
		writes, err := outputs.drain(nil)
		require.ErrorIs(t, err, cause)
		require.ErrorIs(t, context.Cause(outputs.ctx), cause)
		require.Empty(t, writes)
	})
}

func TestImportFailureWaitsForSubmittedWrites(t *testing.T) {
	paramtable.Init()
	for _, first := range []string{"reader", "writer"} {
		t.Run(first, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				manager := NewTaskManager()
				mgr := syncmgr.NewMockSyncManager(t)
				task := newFakeImportTask(1, manager, nil)
				task.syncMgr = mgr
				task.req.RequestSegments = []*datapb.ImportRequestSegment{{SegmentID: 10}}
				manager.Add(task)
				manager.Update(1, UpdateState(datapb.ImportTaskStateV2_InProgress))
				outputs := task.newOutputs()
				outputs.build = func(*datapb.ImportRequestSegment, storage.OutputBatch) (*syncmgr.SyncTask, error) {
					return syncmgr.NewSyncTask(), nil
				}
				writeErr := errors.New("write failed")
				release := make(chan struct{})
				write := conc.Go(func() (struct{}, error) {
					<-release
					return struct{}{}, writeErr
				})
				mgr.EXPECT().SyncDataWithChunkManager(mock.Anything, mock.Anything, mock.Anything).Return(write, nil).Once()
				require.NoError(t, outputs.sender(outputs.writers[10])(storage.OutputBatch{}))
				synctest.Wait()

				cause := writeErr
				if first == "reader" {
					cause = errors.New("read failed")
					outputs.failFile(&internalpb.ImportFile{Paths: []string{"broken.json"}}, cause)
				} else {
					close(release)
				}
				synctest.Wait()
				require.ErrorIs(t, context.Cause(outputs.ctx), cause)
				peer := conc.Go(func() (any, error) { return nil, outputs.ctx.Err() })
				done := outputs.finish([]*conc.Future[any]{peer}, manager, 1, nil)
				if first == "reader" {
					synctest.Wait()
					require.False(t, done[0].Done())
					require.Equal(t, datapb.ImportTaskStateV2_InProgress, manager.Get(1).GetState())
					close(release)
				}
				require.ErrorIs(t, conc.BlockOnAll(done...), cause)
				failed := manager.Get(1).(*ImportTask)
				require.Equal(t, datapb.ImportTaskStateV2_Failed, failed.GetState())
				require.Contains(t, failed.GetReason(), cause.Error())
				require.Empty(t, failed.GetSegmentsInfo())
			})
		})
	}
}

func TestImportWritesShareOnePendingSyncPerSegment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mgr := syncmgr.NewMockSyncManager(t)
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		outputs := &importOutputs{
			ctx: ctx, cancel: cancel, syncMgr: mgr,
			build: func(*datapb.ImportRequestSegment, storage.OutputBatch) (*syncmgr.SyncTask, error) {
				return syncmgr.NewSyncTask(), nil
			},
		}
		var writers [2]segmentWriter
		release := make(chan struct{})
		first := conc.Go(func() (struct{}, error) {
			<-release
			return struct{}{}, nil
		})
		mgr.EXPECT().SyncDataWithChunkManager(mock.Anything, mock.Anything, mock.Anything).
			Return(first, nil).Once()
		completed := conc.Go(func() (struct{}, error) { return struct{}{}, nil })
		mgr.EXPECT().SyncDataWithChunkManager(mock.Anything, mock.Anything, mock.Anything).
			Return(completed, nil).Twice()
		submit := func(i int) error {
			return outputs.sender(&writers[i])(storage.OutputBatch{})
		}
		require.NoError(t, submit(0))
		synctest.Wait()
		second := make(chan error, 1)
		go func() { second <- submit(0) }()
		synctest.Wait()
		require.Empty(t, second)
		require.NoError(t, submit(1))
		close(release)
		require.NoError(t, <-second)
		for i := range writers {
			_, err := writers[i].commits.Wait()
			require.NoError(t, err)
		}
	})
}

func runImportFile(task *ImportTask, reader importutilv2.Reader) error {
	outputs := task.newOutputs()
	err := task.importFile(reader, nil, outputs)
	return conc.BlockOnAll(outputs.finish([]*conc.Future[any]{conc.Go(func() (any, error) {
		return nil, err
	})}, task.manager, task.GetTaskID(), task.metaCaches)...)
}

func (s *SchedulerSuite) TestScheduler_ImportFile() {
	s.syncMgr.EXPECT().SyncDataWithChunkManager(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, task syncmgr.Task, cm storage.ChunkManager, callbacks ...func(error) error) (*conc.Future[struct{}], error) {
		future := conc.Go(func() (struct{}, error) {
			return struct{}{}, nil
		})
		return future, nil
	})
	var once sync.Once
	data, err := testutil.CreateInsertData(s.schema, s.numRows)
	s.NoError(err)
	s.reader = importutilv2.NewMockReader(s.T())
	s.reader.EXPECT().Read().RunAndReturn(func() (*storage.InsertData, error) {
		var res *storage.InsertData
		once.Do(func() {
			res = data
		})
		if res != nil {
			return res, nil
		}
		return nil, io.EOF
	})
	importReq := &datapb.ImportRequest{
		JobID:        10,
		TaskID:       11,
		CollectionID: 12,
		PartitionIDs: []int64{13},
		Vchannels:    []string{"v0"},
		Schema:       s.schema,
		Files: []*internalpb.ImportFile{
			{
				Paths: []string{"dummy.json"},
			},
		},
		Ts: 1000,
		IDRange: &datapb.IDRange{
			Begin: 0,
			End:   int64(s.numRows),
		},
		RequestSegments: []*datapb.ImportRequestSegment{
			{
				SegmentID:   14,
				PartitionID: 13,
				Vchannel:    "v0",
			},
		},
	}
	importTask := NewImportTask(importReq, s.manager, s.syncMgr, s.cm, taskcommon.Resource{})
	s.manager.Add(importTask)
	err = runImportFile(importTask.(*ImportTask), s.reader)
	s.NoError(err)
}

func (s *SchedulerSuite) TestImportSingleRowWithGeneratedIDs() {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", IsPrimaryKey: true, AutoID: true, DataType: schemapb.DataType_Int64},
		{
			FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
		},
	}}
	data := &storage.InsertData{Data: map[int64]storage.FieldData{
		101: &storage.FloatVectorFieldData{Dim: 128, Data: make([]float32, 128)},
	}}
	req := &datapb.ImportRequest{
		JobID: 10, TaskID: 11, CollectionID: 12, PartitionIDs: []int64{13}, Vchannels: []string{"v0"},
		Schema: schema, Files: []*internalpb.ImportFile{{Paths: []string{"row.json"}}},
		Ts: 1000, IDRange: &datapb.IDRange{Begin: 1, End: 100},
		RequestSegments: []*datapb.ImportRequestSegment{{SegmentID: 14, PartitionID: 13, Vchannel: "v0"}},
		ReadBasisBytes:  int64(data.GetMemorySize()),
	}
	task := NewImportTask(req, s.manager, s.syncMgr, s.cm, taskcommon.Resource{Memory: 64 << 20}).(*ImportTask)
	defer task.Cancel()
	s.manager.Add(task)
	reader := importutilv2.NewMockReader(s.T())
	reader.EXPECT().Read().Return(data, nil).Once()
	reader.EXPECT().Read().Return(nil, io.EOF).Once()
	s.syncMgr.EXPECT().SyncDataWithChunkManager(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
		func(context.Context, syncmgr.Task, storage.ChunkManager, ...func(error) error) (*conc.Future[struct{}], error) {
			return conc.Go(func() (struct{}, error) { return struct{}{}, nil }), nil
		}).Once()
	s.Require().NoError(runImportFile(task, reader))
	s.Greater(int64(data.GetRowSize(0)), req.GetReadBasisBytes())
	s.Equal(req.GetReadBasisBytes(), task.bufferBasis())
}

func (s *SchedulerSuite) TestScheduler_ImportFileWithFunction() {
	paramtable.Init()
	paramtable.Get().CredentialCfg.Credential.GetFunc = func() map[string]string {
		return map[string]string{
			"mock.apikey": "mock",
		}
	}

	s.syncMgr.EXPECT().SyncDataWithChunkManager(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, task syncmgr.Task, cm storage.ChunkManager, callbacks ...func(error) error) (*conc.Future[struct{}], error) {
		future := conc.Go(func() (struct{}, error) {
			return struct{}{}, nil
		})
		return future, nil
	})
	ts := embedding.CreateOpenAIEmbeddingServer()
	defer ts.Close()
	paramtable.Get().FunctionCfg.TextEmbeddingProviders.GetFunc = func() map[string]string {
		return map[string]string{
			"openai.url": ts.URL,
		}
	}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "pk",
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "128"},
				},
			},
			{
				FieldID:  101,
				Name:     "vec",
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "4",
					},
				},
			},
			{
				FieldID:  102,
				Name:     "int64",
				DataType: schemapb.DataType_Int64,
			},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Name:             "test",
				Type:             schemapb.FunctionType_TextEmbedding,
				InputFieldIds:    []int64{100},
				InputFieldNames:  []string{"text"},
				OutputFieldIds:   []int64{101},
				OutputFieldNames: []string{"vec"},
				Params: []*commonpb.KeyValuePair{
					{Key: "provider", Value: "openai"},
					{Key: "model_name", Value: "text-embedding-ada-002"},
					{Key: "credential", Value: "mock"},
					{Key: "dim", Value: "4"},
				},
			},
		},
		Properties: []*commonpb.KeyValuePair{{Key: common.CollectionAllowInsertNonBM25FunctionOutputs, Value: "true"}},
	}

	var once sync.Once
	data, err := testutil.CreateInsertData(schema, s.numRows)
	s.NoError(err)
	s.reader = importutilv2.NewMockReader(s.T())
	s.reader.EXPECT().Read().RunAndReturn(func() (*storage.InsertData, error) {
		var res *storage.InsertData
		once.Do(func() {
			res = data
		})
		if res != nil {
			return res, nil
		}
		return nil, io.EOF
	})
	importReq := &datapb.ImportRequest{
		JobID:        10,
		TaskID:       11,
		CollectionID: 12,
		PartitionIDs: []int64{13},
		Vchannels:    []string{"v0"},
		Schema:       schema,
		Files: []*internalpb.ImportFile{
			{
				Paths: []string{"dummy.json"},
			},
		},
		Ts: 1000,
		IDRange: &datapb.IDRange{
			Begin: 0,
			End:   int64(s.numRows),
		},
		RequestSegments: []*datapb.ImportRequestSegment{
			{
				SegmentID:   14,
				PartitionID: 13,
				Vchannel:    "v0",
			},
		},
	}
	importTask := NewImportTask(importReq, s.manager, s.syncMgr, s.cm, taskcommon.Resource{})
	s.manager.Add(importTask)
	err = runImportFile(importTask.(*ImportTask), s.reader)
	s.NoError(err)
}

// fakeTask embeds ImportTask with a custom Execute function for scheduler tests.
type fakeTask struct {
	*ImportTask
	manager   TaskManager
	executeFn func() []*conc.Future[any]
}

func newFakeImportTask(taskID int64, manager TaskManager, executeFn func() []*conc.Future[any]) *fakeTask {
	ctx, cancel := context.WithCancel(context.Background())
	return &fakeTask{
		ImportTask: &ImportTask{
			ImportTaskV2: &datapb.ImportTaskV2{
				JobID:  taskID,
				TaskID: taskID,
				State:  datapb.ImportTaskStateV2_Pending,
			},
			ctx:     ctx,
			cancel:  cancel,
			req:     &datapb.ImportRequest{},
			manager: manager,
		},
		manager:   manager,
		executeFn: executeFn,
	}
}

func (t *fakeTask) Execute() []*conc.Future[any] {
	t.manager.Update(t.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_InProgress))
	return t.executeFn()
}

// Clone returns an ImportTask for the manager's state updates.
func (t *fakeTask) Clone() Task {
	return t.ImportTask.Clone()
}

func (s *SchedulerSuite) TestScheduler_ScheduleWithoutBatchBlocking() {
	release1 := make(chan struct{})
	started1 := make(chan struct{})
	var once1 sync.Once
	task1 := newFakeImportTask(1001, s.manager, func() []*conc.Future[any] {
		once1.Do(func() { close(started1) })
		return []*conc.Future[any]{conc.Go(func() (any, error) {
			<-release1
			return nil, nil
		})}
	})
	s.manager.Add(task1)

	go s.scheduler.Start()
	defer s.scheduler.Close()

	// Wait for task1 to start.
	select {
	case <-started1:
	case <-time.After(10 * time.Second):
		s.FailNow("task1 was not scheduled")
	}

	// Schedule task2 while task1 is still running.
	task2 := newFakeImportTask(1002, s.manager, func() []*conc.Future[any] {
		return []*conc.Future[any]{conc.Go(func() (any, error) {
			return nil, nil
		})}
	})
	s.manager.Add(task2)

	s.Eventually(func() bool {
		return s.manager.Get(1002).GetState() == datapb.ImportTaskStateV2_Completed
	}, 10*time.Second, 100*time.Millisecond)
	s.Equal(datapb.ImportTaskStateV2_InProgress, s.manager.Get(1001).GetState())

	close(release1)
	s.Eventually(func() bool {
		return s.manager.Get(1001).GetState() == datapb.ImportTaskStateV2_Completed
	}, 10*time.Second, 100*time.Millisecond)
}

func (s *SchedulerSuite) TestScheduler_ScheduleReturnsWhileExecuteBlocked() {
	entered := make(chan struct{})
	release := make(chan struct{})
	executeExited := make(chan struct{})
	returned := make(chan struct{})

	task := newFakeImportTask(5001, s.manager, func() []*conc.Future[any] {
		defer close(executeExited)
		close(entered)
		<-release
		return nil
	})
	task.resource = taskcommon.Resource{CPU: 1, Memory: 256 << 20}
	task.req.TaskSlot = 2
	s.manager.Add(task)

	// Release Execute even when an assertion fails, and let both calls exit.
	defer func() {
		close(release)
		select {
		case <-executeExited:
		case <-time.After(5 * time.Second):
			s.Fail("Execute did not exit after being released")
		}
		select {
		case <-returned:
		case <-time.After(5 * time.Second):
			s.Fail("scheduleTasks did not exit after Execute was released")
		}
	}()

	go func() {
		s.scheduler.scheduleTasks()
		close(returned)
	}()

	// Confirm Execute is blocked before checking whether scheduling can return.
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		s.FailNow("Execute was not called")
	}

	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		s.Fail("scheduleTasks must return while Execute is still blocked")
	}
	s.manager.Remove(5001)
	s.scheduler.collectCompletedTasks()
	s.Equal(task.resource, s.scheduler.Resource())
	s.EqualValues(2, s.scheduler.Slots())
}

func (s *SchedulerSuite) TestScheduler_CollectCompletedTasksWhileExecuteBlocked() {
	scheduler := s.scheduler
	manager := s.manager
	releaseA := make(chan struct{})
	releaseB := make(chan struct{})
	enteredB := make(chan struct{})
	stopped := make(chan struct{})
	var releaseAOnce sync.Once

	futureA := conc.Go(func() (any, error) {
		<-releaseA
		return nil, nil
	})
	taskA := newFakeImportTask(6001, manager, func() []*conc.Future[any] {
		return []*conc.Future[any]{futureA}
	})
	taskB := newFakeImportTask(6002, manager, func() []*conc.Future[any] {
		close(enteredB)
		<-releaseB
		return nil
	})
	manager.Add(taskA)
	manager.Add(taskB)

	defer func() {
		releaseAOnce.Do(func() { close(releaseA) })
		close(releaseB)
		scheduler.Close()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			s.Fail("scheduler did not stop after Execute was released")
		}
		// Close stops the ticker loop; also wait for asynchronous submission.
		scheduler.submitMu.Lock()
		defer scheduler.submitMu.Unlock()
		_, _ = futureA.Await()
	}()

	go func() {
		scheduler.Start()
		close(stopped)
	}()

	select {
	case <-enteredB:
	case <-time.After(5 * time.Second):
		s.FailNow("task B did not enter Execute")
	}
	s.Equal(datapb.ImportTaskStateV2_InProgress, manager.Get(6001).GetState())

	// A finishes only after B is blocked, so collection must happen independently
	// of the submission goroutine, which cannot proceed until cleanup releases B.
	releaseAOnce.Do(func() { close(releaseA) })
	s.Require().Eventually(func() bool {
		return manager.Get(6001).GetState() == datapb.ImportTaskStateV2_Completed
	}, 5*time.Second, 10*time.Millisecond, "task A was not collected while task B was blocked")
	s.Equal(datapb.ImportTaskStateV2_InProgress, manager.Get(6002).GetState())
}

func (s *SchedulerSuite) TestScheduler_CollectCompletedTasks() {
	doneTask := newFakeImportTask(2001, s.manager, nil)
	blockedTask := newFakeImportTask(2002, s.manager, nil)
	s.manager.Add(doneTask)
	s.manager.Add(blockedTask)

	release := make(chan struct{})
	defer close(release)
	doneFuture := conc.Go(func() (any, error) { return nil, nil })
	blockedFuture := conc.Go(func() (any, error) {
		<-release
		return nil, nil
	})
	s.scheduler.executions[2001] = &taskExecution{futures: []*conc.Future[any]{doneFuture}}
	s.scheduler.executions[2002] = &taskExecution{futures: []*conc.Future[any]{blockedFuture}}

	s.Eventually(func() bool { return doneFuture.Done() }, 5*time.Second, 10*time.Millisecond)

	s.scheduler.collectCompletedTasks()

	_, ok := s.scheduler.executions[2001]
	s.False(ok)
	_, ok = s.scheduler.executions[2002]
	s.True(ok)
	s.Equal(datapb.ImportTaskStateV2_Completed, s.manager.Get(2001).GetState())
	s.Equal(datapb.ImportTaskStateV2_Pending, s.manager.Get(2002).GetState())
}

func (s *SchedulerSuite) TestScheduler_KeepFailedAndRemovedTasksUntilCleanup() {
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	booked := taskcommon.Resource{CPU: 1, Memory: 256 << 20}
	for _, id := range []int64{3001, 3002} {
		task := newFakeImportTask(id, s.manager, func() []*conc.Future[any] {
			return []*conc.Future[any]{conc.Go(func() (any, error) {
				<-release
				return nil, context.Canceled
			})}
		})
		task.resource = booked
		task.req.TaskSlot = 2
		s.manager.Add(task)
	}
	s.scheduler.scheduleTasks()
	s.scheduler.submitMu.Lock()
	defer s.scheduler.submitMu.Unlock()
	s.manager.Update(3001, UpdateState(datapb.ImportTaskStateV2_Failed), UpdateReason("mock failure"))
	s.manager.Remove(3002)
	s.scheduler.collectCompletedTasks()
	s.Equal(booked.Add(booked), s.scheduler.Resource())
	s.EqualValues(4, s.scheduler.Slots())

	unblock()
	s.Eventually(func() bool {
		s.scheduler.collectCompletedTasks()
		return len(s.scheduler.executions) == 0
	}, time.Second, time.Millisecond)
	s.Equal(taskcommon.Resource{}, s.scheduler.Resource())
	s.Zero(s.scheduler.Slots())
	s.Equal("mock failure", s.manager.Get(3001).GetReason())
	s.Nil(s.manager.Get(3002))
}

func (s *SchedulerSuite) TestScheduler_CanceledReadersRemainAccountedByAllocator() {
	for _, removed := range []bool{false, true} {
		s.Run(strconv.FormatBool(removed), func() {
			ma := NewMemoryAllocator(1 << 30)
			patch := mockey.Mock(GetMemoryAllocator).Return(ma).Build()
			defer patch.UnPatch()
			task := newFakeImportTask(3101, s.manager, nil)
			task.resource = taskcommon.Resource{CPU: 1, Memory: 256 << 20}
			s.manager.Add(task)
			s.Require().NoError(reserveTestMemory(task.ctx, ma, 3101, 512<<20))
			if removed {
				s.manager.Remove(3101)
			} else {
				s.manager.Update(3101, UpdateState(datapb.ImportTaskStateV2_Failed))
			}
			s.ErrorIs(task.ctx.Err(), context.Canceled)
			s.Equal(taskcommon.Resource{Memory: 512 << 20}, s.scheduler.Resource())
			ma.Release(3101, 512<<20)
			s.Equal(taskcommon.Resource{}, s.scheduler.Resource())
			s.manager.Remove(3101)
		})
	}
}

// TestScheduler_SubmitRegistersBooking: scheduleTasks stores the task's
// booking with its futures, so it is counted from the entry and only once.
func (s *SchedulerSuite) TestScheduler_SubmitRegistersBooking() {
	booked := taskcommon.Resource{CPU: 1, Memory: 256 << 20}
	release := make(chan struct{})
	task := newFakeImportTask(3401, s.manager, func() []*conc.Future[any] {
		return []*conc.Future[any]{conc.Go(func() (any, error) {
			<-release
			return nil, nil
		})}
	})
	task.resource = booked
	s.manager.Add(task)
	s.Equal(booked, s.scheduler.Resource(), "pending, not submitted yet")

	s.scheduler.scheduleTasks()
	s.scheduler.submitMu.Lock()
	s.Require().Contains(s.scheduler.executions, int64(3401))
	s.scheduler.submitMu.Unlock()
	s.Equal(booked, s.scheduler.Resource(), "in progress and submitted: counted once")

	close(release)
	s.Eventually(func() bool { return allDone(s.scheduler.executions[3401].futures) }, 5*time.Second, 10*time.Millisecond)
	s.scheduler.collectCompletedTasks()
	s.Equal(datapb.ImportTaskStateV2_Completed, s.manager.Get(3401).GetState())
	s.Equal(taskcommon.Resource{}, s.scheduler.Resource())
}

// TestScheduler_FailedTaskWithDoneFuturesBooksNothing: when every future of a
// failed task has already returned, nothing is left holding memory.
func (s *SchedulerSuite) TestScheduler_FailedTaskWithDoneFuturesBooksNothing() {
	task := newFakeImportTask(3102, s.manager, nil)
	task.resource = taskcommon.Resource{CPU: 1, Memory: 512 << 20}
	s.manager.Add(task)
	done := conc.Go(func() (any, error) { return nil, errors.New("mock file failure") })
	s.Eventually(done.Done, 5*time.Second, 10*time.Millisecond)
	s.scheduler.executions[3102] = &taskExecution{futures: []*conc.Future[any]{done}}
	s.manager.Update(3102, UpdateState(datapb.ImportTaskStateV2_Failed), UpdateReason("mock file failure"))

	s.scheduler.collectCompletedTasks()
	s.Empty(s.scheduler.executions)
	s.Equal(taskcommon.Resource{}, s.scheduler.Resource())
}

// TestScheduler_ResourceCoversAllocatorReservations: DataCoord prices a small
// file by its own size, but its reader reserves a whole buffer from the import
// memory allocator. Resource() must not report less memory than that.
func (s *SchedulerSuite) TestScheduler_ResourceCoversAllocatorReservations() {
	ma := NewMemoryAllocator(64 << 30)
	patch := mockey.Mock(GetMemoryAllocator).Return(ma).Build()
	defer patch.UnPatch()

	priced := taskcommon.Resource{CPU: 1, Memory: 16 << 20}
	task := newFakeImportTask(3201, s.manager, nil)
	task.resource = priced
	s.manager.Add(task)
	s.Equal(priced, s.scheduler.Resource(), "nothing reserved yet: the priced booking")

	// Two readers each reserve a 512MiB buffer for files priced far below it.
	s.Require().NoError(reserveTestMemory(context.Background(), ma, 3201, 512<<20))
	s.Require().NoError(reserveTestMemory(context.Background(), ma, 3201, 512<<20))
	s.Equal(int64(1<<30), ma.Used())
	s.Equal(taskcommon.Resource{CPU: 1, Memory: 1 << 30}, s.scheduler.Resource())

	// Once the readers release, the priced booking is what is left.
	ma.Release(3201, 512<<20)
	ma.Release(3201, 512<<20)
	s.Equal(priced, s.scheduler.Resource())

	// A reservation with no booked task still counts: a node is never reported
	// idle while import buffers are held.
	s.manager.Update(3201, UpdateState(datapb.ImportTaskStateV2_Completed))
	s.Require().NoError(reserveTestMemory(context.Background(), ma, 3202, 256<<20))
	s.Equal(taskcommon.Resource{Memory: 256 << 20}, s.scheduler.Resource())
	ma.Release(3202, 256<<20)
}

func (s *SchedulerSuite) TestScheduler_FailedTaskWithNoFuturesStaysFailed() {
	// Simulate validation failure with no returned futures.
	task := newFakeImportTask(3003, s.manager, nil)
	task.executeFn = func() []*conc.Future[any] {
		s.manager.Update(3003, UpdateState(datapb.ImportTaskStateV2_Failed), UpdateReason("validation failed"))
		return nil
	}
	s.manager.Add(task)

	s.scheduler.scheduleTasks()

	// Wait for submission before collecting the result, as the ticker does.
	s.scheduler.submitMu.Lock()
	defer s.scheduler.submitMu.Unlock()
	s.scheduler.collectCompletedTasks()

	s.Empty(s.scheduler.executions)
	s.Equal(datapb.ImportTaskStateV2_Failed, s.manager.Get(3003).GetState())
	s.Equal("validation failed", s.manager.Get(3003).GetReason())
}

func TestScheduler(t *testing.T) {
	suite.Run(t, new(SchedulerSuite))
}

func (s *SchedulerSuite) TestScheduler_FailureCancelsSiblingsDuringSubmission() {
	pool := conc.NewPool[any](2)
	defer pool.Release()
	poolPatch := mockey.Mock(GetExecPool).Return(pool).Build()
	defer poolPatch.UnPatch()

	opened := make(chan struct{})
	canceled := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	cause := errors.New("reader failed")
	reader := importutilv2.NewMockReader(s.T())
	reader.EXPECT().Close().Run(func() {
		close(canceled)
		<-release
	}).Once()
	factory := mockey.Mock((*importutilv2.ReaderFactory).NewReader).To(func(_ *importutilv2.ReaderFactory, ctx context.Context,
		_ *schemapb.CollectionSchema, file *internalpb.ImportFile, _ int, _ int64, _ *binlog.SnapshotL0Deletes,
	) (importutilv2.Reader, error) {
		if file.GetId() == 1 {
			reader.EXPECT().Read().RunAndReturn(func() (*storage.InsertData, error) {
				close(opened)
				<-ctx.Done()
				return nil, ctx.Err()
			}).Once()
			return reader, nil
		}
		<-opened
		return nil, cause
	}).Build()
	defer factory.UnPatch()

	booked := taskcommon.Resource{CPU: 1, Memory: 256 << 20}
	task := NewImportTask(&datapb.ImportRequest{
		TaskID: 3501, Schema: s.schema, TaskSlot: 2,
		Files: []*internalpb.ImportFile{
			{Id: 1, Paths: []string{"slow.json"}},
			{Id: 2, Paths: []string{"broken.json"}},
			{Id: 3, Paths: []string{"queued.json"}},
		},
	}, s.manager, nil, nil, booked)
	defer task.Cancel()
	s.manager.Add(task)
	s.scheduler.scheduleTasks()
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		s.FailNow("the first reader did not observe cancellation")
	}
	s.scheduler.submitMu.Lock()
	defer s.scheduler.submitMu.Unlock()
	s.scheduler.collectCompletedTasks()
	s.Equal(datapb.ImportTaskStateV2_InProgress, s.manager.Get(3501).GetState())
	s.Equal(booked, s.scheduler.Resource())
	s.EqualValues(2, s.scheduler.Slots())

	unblock()
	s.ErrorIs(conc.BlockOnAll(s.scheduler.executions[3501].futures...), cause)
	s.scheduler.collectCompletedTasks()
	failed := s.manager.Get(3501)
	s.Equal(datapb.ImportTaskStateV2_Failed, failed.GetState())
	s.Contains(failed.GetReason(), "broken.json")
	s.Contains(failed.GetReason(), cause.Error())
	s.Equal(2, factory.Times(), "do not open queued files after cancellation")
	s.Equal(taskcommon.Resource{}, s.scheduler.Resource())
	s.Zero(s.scheduler.Slots())
}

func (s *SchedulerSuite) TestScheduler_L0ImportCancelsPrefixListing() {
	pool := conc.NewPool[any](2)
	defer pool.Release()
	patch := mockey.Mock(GetExecPool).Return(pool).Build()
	defer patch.UnPatch()

	cm := mocks.NewChunkManager(s.T())
	started := make(chan struct{})
	cause := errors.New("listing failed")
	cm.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, true, mock.Anything).RunAndReturn(
		func(ctx context.Context, prefix string, _ bool, _ storage.ChunkObjectWalkFunc) error {
			if prefix == "broken" {
				<-started
				return cause
			}
			close(started)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Second):
				s.Fail("L0 listing did not observe cancellation")
				return context.DeadlineExceeded
			}
		}).Twice()
	task := NewL0ImportTask(&datapb.ImportRequest{
		TaskID: 1, Schema: s.schema,
		Files: []*internalpb.ImportFile{{Paths: []string{"slow"}}, {Paths: []string{"broken"}}},
	}, s.manager, s.syncMgr, cm, taskcommon.Resource{})
	defer task.Cancel()
	s.manager.Add(task)
	s.ErrorIs(conc.BlockOnAll(task.Execute()...), cause)
	failed := s.manager.Get(1)
	s.Equal(datapb.ImportTaskStateV2_Failed, failed.GetState())
	s.Contains(failed.GetReason(), "broken")
}

func TestImportWriteBufferUsesOutputSegments(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct{ files, segments, outputs int }{
		{1, 4, 4}, // one partition can span multiple segments
		{4, 1, 1}, // files can share a segment
		{2, 0, 6}, // legacy request without assignments
	} {
		req := &datapb.ImportRequest{
			ReadBasisBytes: 1024,
			Files:          make([]*internalpb.ImportFile, tc.files),
			Vchannels:      []string{"a", "b"}, PartitionIDs: []int64{1, 2, 3},
		}
		for i := range tc.segments {
			req.RequestSegments = append(req.RequestSegments, &datapb.ImportRequestSegment{SegmentID: int64(i + 1), Vchannel: "a", PartitionID: 1})
		}
		task := &ImportTask{ctx: t.Context(), req: req}
		require.Equal(t, taskcost.NewBudget(req.ReadBasisBytes).WriteBufferBytes(tc.outputs), task.newOutputs().spill.Share)
	}
}

func TestSnapshotWriteBufferIndependentOfReaderReservation(t *testing.T) {
	paramtable.Init()
	percentage := &paramtable.Get().DataNodeCfg.ImportMemoryLimitPercentage
	defer percentage.SwapTempValue(percentage.SwapTempValue("100"))
	req := &datapb.ImportRequest{
		Files:           []*internalpb.ImportFile{{SnapshotSource: &internalpb.SnapshotImportSource{}}},
		RequestSegments: []*datapb.ImportRequestSegment{{SegmentID: 1}, {SegmentID: 2}},
	}
	task := &ImportTask{ctx: t.Context(), req: req}
	const preferred = int64(128) << 20
	private, err := NewMemoryAllocator(preferred).Allocate(t.Context(), 1, preferred, 64<<20)
	require.NoError(t, err)
	shared, _, err := NewMemoryAllocator(preferred).AllocateSnapshotTask(t.Context(), 1, preferred, 32<<20, 2)
	require.NoError(t, err)
	for _, admitted := range []int64{private, shared} {
		require.EqualValues(t, 64<<20, admitted)
		require.Equal(t, taskcost.NewBudget(req.ReadBasisBytes).WriteBufferBytes(2), task.newOutputs().spill.Share)
	}
}

func TestImportInitializesSharedSegmentBeforeSync(t *testing.T) {
	paramtable.Init()
	req := &datapb.ImportRequest{
		Schema:       &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}},
		CollectionID: 1, PartitionIDs: []int64{2}, Vchannels: []string{"ch"},
		Files:           []*internalpb.ImportFile{{Id: 1}, {Id: 2}},
		RequestSegments: []*datapb.ImportRequestSegment{{SegmentID: 3, Vchannel: "ch", PartitionID: 2}},
		StorageVersion:  storage.StorageV3, UseLoonFfi: true, StorageConfig: &indexpb.StorageConfig{RootPath: "root"},
	}
	task := NewImportTask(req, nil, nil, nil, taskcommon.Resource{}).(*ImportTask)
	defer task.Cancel()
	cache := task.metaCaches["ch"]
	initial, ok := cache.GetSegmentByID(3)
	require.True(t, ok)
	base := storage.SegmentManifestBasePath("root", 1, 2, 3)
	require.Equal(t, packed.MarshalManifestPath(base, packed.ManifestEarliest), initial.ManifestPath())
	next := packed.MarshalManifestPath(base, 7)
	for i := range req.Files {
		_, err := NewSyncTask(task.allocator, task.metaCaches, req.RequestSegments[0], 1, &syncmgr.SyncPack{}, req.StorageConfig, nil)
		require.NoError(t, err)
		if i == 0 {
			cache.UpdateSegments(metacache.MergeSegmentAction(metacache.UpdateNumOfRows(10), metacache.UpdateManifestPath(next)), metacache.WithSegmentIDs(3))
		}
	}
	current, ok := cache.GetSegmentByID(3)
	require.True(t, ok)
	require.EqualValues(t, 10, current.FlushedRows())
	require.Same(t, initial.GetBloomFilterSet(), current.GetBloomFilterSet())
	require.Same(t, initial.Statistics(), current.Statistics())
	require.Equal(t, next, current.ManifestPath())
	l0 := NewL0ImportTask(req, nil, nil, nil, taskcommon.Resource{}).(*L0ImportTask)
	defer l0.Cancel()
	segment, ok := l0.metaCaches["ch"].GetSegmentByID(3)
	require.True(t, ok)
	require.EqualValues(t, storage.StorageV2, segment.GetStorageVersion())
	require.Empty(t, segment.ManifestPath())
}
