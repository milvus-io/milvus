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

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestMutationDeltaWriterStats(t *testing.T) {
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	bw := &BulkPackWriterV2{BulkPackWriter: &BulkPackWriter{allocator: allocator.NewLocalAllocator(42, 50), chunkManager: storage.NewLocalChunkManager(objectstorage.RootPath(cfg.RootPath))}, storageConfig: cfg}
	d := &storage.MutationDelta{Layout: deltacodec.Layout{PKType: schemapb.DataType_VarChar, PartitionID: 10, VChannel: "p_1v0", CollectionID: 1, Fields: []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64}}}}
	for i := 1; i <= 257; i++ {
		d.Rows = append(d.Rows, deltacodec.Row{Operation: deltacodec.Update, TimeTick: uint64(i), PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"one", "two"}}}}, Assignments: []*messagespb.UpdateAssignment{{FieldId: 101, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: int64(i)}}}}}}})
	}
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
