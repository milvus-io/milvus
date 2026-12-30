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

package syncmgr

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

type l0AttemptWriter struct {
	writeErr, closeErr error
	rows, closes       int
}

func (w *l0AttemptWriter) Write(record storage.Record) error {
	w.rows += record.Len()
	return w.writeErr
}

func (w *l0AttemptWriter) Close() error {
	w.closes++
	return w.closeErr
}

func (w *l0AttemptWriter) GetWrittenUncompressed() uint64 { return 16 }

func (w *l0AttemptWriter) GetColumnGroupWrittenCompressed(id int64) uint64 {
	if w.closes == 1 && id == 0 {
		return 47
	}
	return 0
}

func l0WriterSamples(t *testing.T, stage, status string) uint64 {
	t.Helper()
	metric := metrics.L0DeltalogWriteDuration.WithLabelValues("packed", stage, status).(prometheus.Metric)
	var sample dto.Metric
	require.NoError(t, metric.Write(&sample))
	return sample.GetHistogram().GetSampleCount()
}

func TestPackedL0WriterFailures(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().CommonCfg
	defer cfg.UseLoonFFI.SwapTempValue(cfg.UseLoonFFI.SwapTempValue("true"))
	defer cfg.EnablePackedL0Deltalog.SwapTempValue(cfg.EnablePackedL0Deltalog.SwapTempValue("true"))
	for _, mode := range []string{"open", "write", "close", "permanent", "exhausted"} {
		t.Run(mode, func(t *testing.T) {
			cfg.EnablePackedL0Deltalog.SwapTempValue("true")
			data := storage.NewDeleteData([]storage.PrimaryKey{storage.NewInt64PrimaryKey(42)}, []uint64{100})
			pack := new(SyncPack).WithStreamingL0().WithCollectionID(1).WithPartitionID(2).WithSegmentID(3).WithDeleteData(data)
			cfg.EnablePackedL0Deltalog.SwapTempValue("false")
			root := t.TempDir()
			bw := &BulkPackWriter{
				schema:         &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64}}},
				chunkManager:   storage.NewLocalChunkManager(objectstorage.RootPath(root)),
				storageConfig:  &indexpb.StorageConfig{StorageType: "local", RootPath: root},
				allocator:      allocator.NewLocalAllocator(101, 200),
				writeRetryOpts: []retry.Option{retry.Attempts(2), retry.Sleep(time.Millisecond)},
			}
			transient := merr.WrapErrServiceUnavailableMsg("injected transient storage error")
			var writers []*l0AttemptWriter
			var paths []string
			defer mockey.Mock(storage.NewDeltalogWriter).To(
				func(_ context.Context, _, _, _, _ int64, _ schemapb.DataType, path string, opts ...storage.RwOption) (storage.RecordWriter, error) {
					require.Same(t, bw.storageConfig, storage.GetStorageConfig(opts...))
					paths = append(paths, path)
					w := &l0AttemptWriter{}
					if len(paths) == 1 || mode == "exhausted" {
						switch mode {
						case "open":
							return nil, transient
						case "write", "exhausted":
							w.writeErr = transient
						case "close":
							w.closeErr = transient
						case "permanent":
							w.writeErr = merr.ErrIoPermissionDenied
						}
					}
					writers = append(writers, w)
					return w, nil
				}).Build().UnPatch()
			writes := l0WriterSamples(t, "write", metrics.FailLabel)
			closes := l0WriterSamples(t, "close", metrics.FailLabel)
			commits := l0WriterSamples(t, "close", metrics.SuccessLabel)
			field, err := bw.writeDelta(t.Context(), pack)
			var failedWrites, failedCloses, successfulCloses uint64
			for _, w := range writers {
				switch {
				case w.writeErr != nil:
					failedWrites++
				case w.closeErr != nil:
					failedCloses++
				default:
					successfulCloses++
				}
				require.Equal(t, 1, w.rows)
				require.Equal(t, 1, w.closes)
			}
			require.Equal(t, failedWrites, l0WriterSamples(t, "write", metrics.FailLabel)-writes)
			require.Equal(t, failedCloses, l0WriterSamples(t, "close", metrics.FailLabel)-closes)
			require.Equal(t, successfulCloses, l0WriterSamples(t, "close", metrics.SuccessLabel)-commits)
			if mode == "permanent" || mode == "exhausted" {
				require.Error(t, err)
				require.Nil(t, field)
				require.Nil(t, pack.streamingL0.written)
				require.Zero(t, bw.sizeWritten)
				if mode == "permanent" {
					require.ErrorIs(t, err, merr.ErrIoPermissionDenied)
					require.Len(t, paths, 1)
				} else {
					require.Len(t, paths, 2)
				}
				return
			}
			require.NoError(t, err)
			require.Len(t, paths, 2)
			require.NotEqual(t, paths[0], paths[1])
			require.Len(t, field.Binlogs, 1)
			file := field.Binlogs[0]
			require.Equal(t, paths[1], file.LogPath)
			require.EqualValues(t, 1, file.EntriesNum)
			require.EqualValues(t, 47, file.LogSize)
			require.Equal(t, data.Size(), file.MemorySize)
			require.Equal(t, file.LogSize, bw.sizeWritten)
		})
	}
}

func TestPackedL0NativeOpenError(t *testing.T) {
	paramtable.Init()
	cause := merr.WrapErrServiceUnavailableMsg("transient backend")
	defer mockey.Mock(packed.NewPackedWriter).Return(nil, cause).Build().UnPatch()
	_, err := storage.NewDeltalogWriter(t.Context(), 1, 2, 3, 4, schemapb.DataType_Int64, "files/delta_log/1/2/3/4",
		storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(&indexpb.StorageConfig{StorageType: "local"}))
	require.ErrorIs(t, err, cause)
	require.True(t, merr.IsRetryableErr(err))
}

func TestStreamingL0ExpiredRegistration(t *testing.T) {
	paramtable.Init()
	gc := &paramtable.Get().DataCoordCfg
	for _, tc := range []struct{ name, missing, dropped string }{
		{"unregistered", "60", "3600"},
		{"registered-and-retired", "3600", "60"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer gc.GCMissingTolerance.SwapTempValue(gc.GCMissingTolerance.SwapTempValue(tc.missing))
			defer gc.GCDropTolerance.SwapTempValue(gc.GCDropTolerance.SwapTempValue(tc.dropped))
			output := &streamingL0Output{openedAt: time.Now().Add(-time.Minute), written: &datapb.FieldBinlog{Binlogs: []*datapb.Binlog{{LogPath: "expired"}}}}
			bw := &BulkPackWriter{}
			logs, err := bw.writeStreamingL0(t.Context(), &SyncPack{streamingL0: output}, nil)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.Nil(t, logs)
			require.False(t, output.registered)
		})
	}
}

func TestStreamingL0RejectsInconsistentCounts(t *testing.T) {
	key := storage.NewInt64PrimaryKey(42)
	for _, tc := range []struct {
		name  string
		count int64
		tss   []uint64
	}{
		{"empty count with records", 0, []uint64{100, 120}},
		{"deduplicated count", 1, []uint64{100, 120}},
		{"missing timestamp", 2, []uint64{100}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := &storage.DeleteData{RowCount: tc.count, Pks: []storage.PrimaryKey{key, key}, Tss: tc.tss}
			pack := &SyncPack{deltaData: data, streamingL0: &streamingL0Output{packed: true}}
			bw := &BulkPackWriter{schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			}}}
			log, err := bw.writeDelta(t.Context(), pack)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.Nil(t, log)
			require.Nil(t, pack.streamingL0.written)
		})
	}
}
