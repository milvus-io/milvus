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
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

func testMutationDelta(rows int) *storage.MutationDelta {
	d := &storage.MutationDelta{Layout: deltacodec.Layout{PKType: schemapb.DataType_VarChar, PartitionID: 10, VChannel: "p_1v0", CollectionID: 1, Fields: []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64}}}}
	for i := 1; i <= rows; i++ {
		d.Rows = append(d.Rows, deltacodec.Row{Operation: deltacodec.Update, TimeTick: uint64(i), PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"one", "two"}}}}, Assignments: []*messagespb.UpdateAssignment{{FieldId: 101, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: int64(i)}}}}}}})
	}
	return d
}

func TestMutationDeltaWriterStats(t *testing.T) {
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	bw := &BulkPackWriterV2{BulkPackWriter: &BulkPackWriter{
		allocator:     allocator.NewLocalAllocator(42, 50),
		chunkManager:  storage.NewLocalChunkManager(objectstorage.RootPath(cfg.RootPath)),
		storageConfig: cfg,
	}}
	d := testMutationDelta(257)
	pack := (&SyncPack{}).WithCollectionID(1).WithPartitionID(10).WithSegmentID(99).WithTimeRange(1, 257).WithMutationDelta(d).WithPluginContext(&indexcgopb.StoragePluginContext{})
	writer := &packed.PackedWriter{}
	patch := mockey.Mock(packed.NewPackedWriter).To(func(_ []string, _ *arrow.Schema, _ int64, _ int64, _ []storagecommon.ColumnGroup, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext) (*packed.PackedWriter, error) {
		return writer, nil
	}).Build()
	defer patch.UnPatch()
	var batches []int64
	write := mockey.Mock((*packed.PackedWriter).WriteRecordBatch).To(func(_ *packed.PackedWriter, r arrow.Record) error { batches = append(batches, r.NumRows()); return nil }).Build()
	defer write.UnPatch()
	var closeErr error
	closeMock := mockey.Mock((*packed.PackedWriter).CloseAndTell).To(func(_ *packed.PackedWriter, _ int) ([]int64, error) { return []int64{300}, closeErr }).Build()
	defer closeMock.UnPatch()
	log, err := bw.writeMutationDelta(t.Context(), pack)
	require.NoError(t, err)
	require.Equal(t, []int64{257}, batches)
	b := log.GetBinlogs()[0]
	require.EqualValues(t, 514, b.UpdateKeys)
	require.EqualValues(t, 257, b.EntriesNum)
	require.EqualValues(t, 1, b.TimestampFrom)
	require.EqualValues(t, 257, b.TimestampTo)
	require.EqualValues(t, 300, b.LogSize)
	var expected int64
	for _, row := range d.Rows {
		expected += row.MemorySize()
	}
	require.EqualValues(t, expected, b.MemorySize)
	require.EqualValues(t, 300, bw.sizeWritten)
	bw.writeRetryOpts = []retry.Option{retry.Attempts(1)}
	closeErr = context.DeadlineExceeded
	log, err = bw.writeMutationDelta(t.Context(), pack)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, log)
	require.EqualValues(t, 300, bw.sizeWritten)
}

func TestDurabilitySecondBatchFailure(t *testing.T) {
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	d := storage.MutationDelta{Layout: deltacodec.Layout{PKType: schemapb.DataType_Int64, PartitionID: 10, VChannel: "p_1v0", CollectionID: 1, Fields: []deltacodec.Field{{ID: 105, Type: schemapb.DataType_VarChar}}}}
	// The payload alone exceeds the 8 MiB batch budget.
	value := &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: strings.Repeat("x", 32<<10)}}
	assignment := &messagespb.UpdateAssignment{FieldId: 105, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: value}}}
	for i := 1; i <= 257; i++ {
		d.Rows = append(d.Rows, deltacodec.Row{
			Operation: deltacodec.Update, TimeTick: uint64(i),
			PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{int64(i)}}}},
			Assignments: []*messagespb.UpdateAssignment{assignment},
		})
	}
	open := mockey.Mock(packed.NewPackedWriter).Return(&packed.PackedWriter{}, nil).Build()
	defer open.UnPatch()
	batches, commits := 0, 0
	write := mockey.Mock((*packed.PackedWriter).WriteRecordBatch).To(func(_ *packed.PackedWriter, rec arrow.Record) error {
		batches++
		if batches == 2 {
			return context.DeadlineExceeded
		}
		return nil
	}).Build()
	defer write.UnPatch()
	closeMock := mockey.Mock((*packed.PackedWriter).CloseAndTell).To(func(_ *packed.PackedWriter, _ int) ([]int64, error) { commits++; return []int64{123}, nil }).Build()
	defer closeMock.UnPatch()
	log, err := storage.WriteMutationDeltaBinlog(t.Context(), cfg.RootPath+"/typed", d, cfg, nil)
	require.Equal(t, 2, batches, "last batch missing")
	require.ErrorIs(t, err, context.DeadlineExceeded, "write failure hidden")
	require.Nil(t, log)
	require.Zero(t, commits)
}

func TestRejectUnsupportedMutationPacks(t *testing.T) {
	base := func() *SyncPack {
		return (&SyncPack{}).WithLevel(datapb.SegmentLevel_L0).WithMutationDelta(&storage.MutationDelta{})
	}
	_, _, _, _, _, err := (&BulkPackWriter{}).Write(t.Context(), base())
	require.ErrorIs(t, err, merr.ErrServiceInternal, "V1 accepted UPDATE")
	_, _, _, _, _, _, _, err = (&BulkPackWriterV3{}).Write(t.Context(), base())
	require.ErrorIs(t, err, merr.ErrServiceInternal, "V3 accepted UPDATE")
	for _, pack := range []*SyncPack{
		base().WithDeleteData(&storage.DeleteData{RowCount: 1}),
		base().WithDeleteBatch(storage.OutputBatch{Rows: 1}),
		base().WithLevel(datapb.SegmentLevel_L1),
		base().WithInsertData([]*storage.InsertData{{}}),
	} {
		_, _, _, _, _, _, _, err = (&BulkPackWriterV2{}).Write(t.Context(), pack)
		require.ErrorIs(t, err, merr.ErrServiceInternal, "invalid V2 mutation pack")
	}
}

func TestMutationDeltaRetry(t *testing.T) {
	cfg := &indexpb.StorageConfig{RootPath: "configured"}
	bw := &BulkPackWriterV2{BulkPackWriter: &BulkPackWriter{
		allocator:      allocator.NewLocalAllocator(42, 50),
		chunkManager:   storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir())),
		writeRetryOpts: []retry.Option{retry.Attempts(3), retry.Sleep(0)},
		storageConfig:  cfg,
	}}
	pack := (&SyncPack{}).WithCollectionID(1).WithPartitionID(10).WithSegmentID(99).
		WithMutationDelta(testMutationDelta(1)).WithTimeRange(1, 1)
	plugin := &indexcgopb.StoragePluginContext{EncryptionZoneId: 17}
	lookups := 0
	defer mockey.Mock((*BulkPackWriterV2).getPluginContext).To(func(*BulkPackWriterV2, *SyncPack) (*indexcgopb.StoragePluginContext, error) {
		lookups++
		if lookups == 1 {
			return nil, merr.ErrServiceUnavailable
		}
		return plugin, nil
	}).Build().UnPatch()

	var paths []string
	var failure error
	defer mockey.Mock(storage.WriteMutationDeltaBinlog).To(func(_ context.Context, path string, _ storage.MutationDelta, config *indexpb.StorageConfig, got *indexcgopb.StoragePluginContext) (*datapb.Binlog, error) {
		require.Same(t, cfg, config)
		require.Same(t, plugin, got)
		paths = append(paths, path)
		if len(paths) == 1 {
			return nil, merr.ErrServiceUnavailable
		}
		if failure != nil {
			return nil, failure
		}
		return &datapb.Binlog{LogPath: path, LogSize: 128}, nil
	}).Build().UnPatch()

	log, err := bw.writeMutationDelta(t.Context(), pack)
	require.NoError(t, err)
	require.Equal(t, 2, lookups)
	const want = "configured/delta_log/1/10/99/42"
	require.Equal(t, []string{want, want}, paths)
	require.Equal(t, want, log.GetBinlogs()[0].GetLogPath())
	require.EqualValues(t, 128, bw.sizeWritten)
	next, err := bw.allocator.AllocOne()
	require.NoError(t, err)
	require.EqualValues(t, 43, next)

	for _, tc := range []struct {
		err      error
		attempts int
	}{
		{merr.ErrDataIntegrity, 1},
		{merr.ErrIoPermissionDenied, 1},
		{merr.ErrServiceUnavailable, 3},
	} {
		failure = tc.err
		before := len(paths)
		log, err = bw.writeMutationDelta(t.Context(), pack)
		require.ErrorIs(t, err, failure)
		require.Nil(t, log)
		require.Equal(t, tc.attempts, len(paths)-before)
		require.EqualValues(t, 128, bw.sizeWritten)
	}
}

func TestMutationDeltaMissingCipher(t *testing.T) {
	defer mockey.Mock(hookutil.GetCipher).Return(nil).Build().UnPatch()
	open := mockey.Mock(packed.NewPackedWriter).Return(nil, merr.ErrIoPermissionDenied).Build()
	defer open.UnPatch()
	bw := &BulkPackWriterV2{BulkPackWriter: &BulkPackWriter{
		schema:         &schemapb.CollectionSchema{Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "17"}}},
		allocator:      allocator.NewLocalAllocator(42, 50),
		writeRetryOpts: []retry.Option{retry.Attempts(1)},
		storageConfig:  &indexpb.StorageConfig{RootPath: "configured"},
	}}
	pack := (&SyncPack{}).WithCollectionID(1).WithPartitionID(10).WithSegmentID(99).WithMutationDelta(testMutationDelta(1))
	log, err := bw.writeMutationDelta(t.Context(), pack)
	require.Zero(t, open.Times(), "opened writer without a cipher")
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Nil(t, log)
	next, err := bw.allocator.AllocOne()
	require.NoError(t, err)
	require.EqualValues(t, 42, next)
}
