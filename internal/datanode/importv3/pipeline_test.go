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

package importv3

import (
	"context"
	"fmt"
	"io"
	"os"
	"path"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	importv3pb "github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// TestNormalizeReshardBatchKeepsFunctionOutput pins that normalization leaves
// function output columns untouched: the reshard reader (full schema) reads a
// user-supplied column and runReshardFunctions fills or overwrites the rest,
// so fragments stay uniform without normalize knowing about functions.
func TestNormalizeReshardBatchKeepsFunctionOutput(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "embedding_out", DataType: schemapb.DataType_Int64, IsFunctionOutput: true},
		},
	}
	data, err := storage.NewInsertDataBuilder(schema).WithFunctionOutputFields().Build()
	require.NoError(t, err)
	data.Data[100] = &storage.Int64FieldData{Data: []int64{1, 2}}
	data.Data[101] = &storage.Int64FieldData{Data: []int64{10, 20}}

	var offset int64
	source := &internalpb.ImportFile{Id: 1, IdRange: &commonpb.IDRange{Begin: 100, End: 102}}
	require.NoError(t, normalizeReshardBatch(source, false, schema, data, 2, &offset))

	_, has := data.Data[101]
	require.True(t, has)
	require.Equal(t, []int64{10, 20}, data.Data[101].(*storage.Int64FieldData).Data)
	require.Equal(t, []int64{1, 2}, data.Data[100].(*storage.Int64FieldData).Data)
	require.Equal(t, []int64{100, 101}, data.Data[common.RowIDField].(*storage.Int64FieldData).Data)
}

// TestNormalizeReshardBatchKeepsBackupFunctionOutput pins the backup branch:
// backup fragments carry function outputs per the source binlog reader, so they
// must survive normalization untouched.
func TestNormalizeReshardBatchKeepsBackupFunctionOutput(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "embedding_out", DataType: schemapb.DataType_Int64, IsFunctionOutput: true},
		},
	}
	data, err := storage.NewInsertDataBuilder(schema).WithFunctionOutputFields().Build()
	require.NoError(t, err)
	data.Data[100] = &storage.Int64FieldData{Data: []int64{1, 2}}
	data.Data[101] = &storage.Int64FieldData{Data: []int64{10, 20}}

	source := &internalpb.ImportFile{Id: 1}
	require.NoError(t, normalizeReshardBatch(source, true, schema, data, 2, nil))

	_, has := data.Data[101]
	require.True(t, has)
	require.Equal(t, []int64{10, 20}, data.Data[101].(*storage.Int64FieldData).Data)
}

// TestNormalizeReshardBatchFillsMissingStructSubFields pins that the reshard
// normalization fills element-nullable struct sub-fields a file does not carry
// (N null elements per row, N from the present sibling) and that the fragment
// reader exposes the filled columns as native lists of null elements.
func TestNormalizeReshardBatchFillsMissingStructSubFields(t *testing.T) {
	const structName = "clips"
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 110,
			Name:    structName,
			Fields: []*schemapb.FieldSchema{
				{
					FieldID: 111, Name: typeutil.ConcatStructFieldName(structName, "ids"),
					DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
				},
				{
					FieldID: 112, Name: typeutil.ConcatStructFieldName(structName, "text"),
					DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar, ElementNullable: true,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "64"}},
				},
				{
					FieldID: 113, Name: typeutil.ConcatStructFieldName(structName, "emb"),
					DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, ElementNullable: true,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
				},
			},
		}},
	}
	counts := []int{2, 0, 3}
	ids := &storage.ArrayFieldData{ElementType: schemapb.DataType_Int64}
	for _, n := range counts {
		require.NoError(t, ids.AppendRow(&schemapb.ScalarField{
			Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: make([]int64, n)}},
		}))
	}
	data := &storage.InsertData{Data: map[int64]storage.FieldData{
		100: &storage.Int64FieldData{Data: []int64{1, 2, 3}},
		111: ids,
	}}

	var offset int64
	source := &internalpb.ImportFile{Id: 1, IdRange: &commonpb.IDRange{Begin: 100, End: 103}}
	require.NoError(t, normalizeReshardBatch(source, false, schema, data, 3, &offset))
	require.Equal(t, 3, data.Data[112].RowNum())
	require.Equal(t, 3, data.Data[113].RowNum())
	for i, n := range counts {
		require.Equal(t, make([]bool, n), typeutil.GetArrayElementValidData(data.Data[112].(*storage.ArrayFieldData).Data[i]))
		require.Equal(t, make([]bool, n), typeutil.GetVectorArrayElementValidData(data.Data[113].(*storage.VectorArrayFieldData).Data[i]))
	}

	reader, err := storage.NewInsertDataRecordReader(data, importutilv2.FragmentSchema(schema, false))
	require.NoError(t, err)
	defer func() { _ = reader.Close() }()
	record, err := reader.Next()
	require.NoError(t, err)
	for _, fieldID := range []int64{112, 113} {
		list, ok := record.Column(fieldID).(*array.List)
		require.True(t, ok, "field %d", fieldID)
		require.Equal(t, len(counts), list.Len())
		for i, n := range counts {
			require.True(t, list.IsValid(i))
			start, end := list.ValueOffsets(i)
			require.Equal(t, int64(n), end-start, "field %d row %d", fieldID, i)
			for j := start; j < end; j++ {
				require.True(t, list.ListValues().IsNull(int(j)), "field %d row %d element %d", fieldID, i, j)
			}
		}
	}

	// A missing sub-field that is not element-nullable (ids) is rejected.
	text := data.Data[112].(*storage.ArrayFieldData)
	data = &storage.InsertData{Data: map[int64]storage.FieldData{
		100: &storage.Int64FieldData{Data: []int64{1}},
		112: &storage.ArrayFieldData{
			ElementType: schemapb.DataType_VarChar, ElementNullable: true,
			Data: []*schemapb.ScalarField{text.Data[0]},
		},
	}}
	offset = 0
	err = normalizeReshardBatch(source, false, schema, data, 1, &offset)
	require.ErrorIs(t, err, merr.ErrImportFailed)
}

// TestRunReshardFunctionsGeneratesBM25AndMinHash pins the V2-equivalent
// placement: reshard runs every function over the batch, so missing BM25 and
// MinHash output columns are generated before hash routing and fragment write.
func TestRunReshardFunctionsGeneratesBM25AndMinHash(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
			{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			{
				FieldID: 103, Name: "mh", DataType: schemapb.DataType_BinaryVector, IsFunctionOutput: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "64"}},
			},
		},
		Functions: []*schemapb.FunctionSchema{
			{Name: "bm", Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{101}, OutputFieldIds: []int64{102}},
			{Name: "mh", Type: schemapb.FunctionType_MinHash, InputFieldIds: []int64{101}, OutputFieldIds: []int64{103}},
		},
	}
	data, err := storage.NewInsertDataBuilder(schema).WithFunctionOutputFields().Build()
	require.NoError(t, err)
	data.Data[100] = &storage.Int64FieldData{Data: []int64{1, 2}}
	data.Data[101] = &storage.StringFieldData{Data: []string{"milvus vector database", "milvus again"}}

	require.NoError(t, runFieldFunctions(context.Background(), schema, data))

	sparse, ok := data.Data[102].(*storage.SparseFloatVectorFieldData)
	require.True(t, ok)
	require.Equal(t, 2, sparse.RowNum())
	mh, ok := data.Data[103].(*storage.BinaryVectorFieldData)
	require.True(t, ok)
	require.Equal(t, 2, mh.RowNum())
	require.Equal(t, 64, mh.Dim)
}

// TestRunReshardFunctionsOverwritesUserMinHash pins the V2 alignment for a
// user-supplied MinHash column: V2's RunAll unconditionally recomputes MinHash,
// so reshard must overwrite the user column with the deterministic recomputation
// instead of preserving or dropping it.
func TestRunReshardFunctionsOverwritesUserMinHash(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionAllowInsertNonBM25FunctionOutputs, Value: "true"},
		},
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
			{
				FieldID: 103, Name: "mh", DataType: schemapb.DataType_BinaryVector, IsFunctionOutput: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "32"}},
			},
		},
		Functions: []*schemapb.FunctionSchema{
			{Name: "mh", Type: schemapb.FunctionType_MinHash, InputFieldIds: []int64{101}, OutputFieldIds: []int64{103}},
		},
	}
	data, err := storage.NewInsertDataBuilder(schema).WithFunctionOutputFields().Build()
	require.NoError(t, err)
	data.Data[100] = &storage.Int64FieldData{Data: []int64{1, 2}}
	data.Data[101] = &storage.StringFieldData{Data: []string{"milvus vector database", "milvus again"}}
	// user-supplied junk signatures: all-zero bytes
	data.Data[103] = &storage.BinaryVectorFieldData{Data: make([]byte, 8), Dim: 32}

	require.NoError(t, runFieldFunctions(context.Background(), schema, data))

	mh, ok := data.Data[103].(*storage.BinaryVectorFieldData)
	require.True(t, ok)
	require.Equal(t, 2, mh.RowNum())
	require.Equal(t, 32, mh.Dim)
	require.NotEqual(t, make([]byte, 8), mh.Data[:8])
}

type captureRecordWriter struct {
	records []storage.Record
}

func (w *captureRecordWriter) Write(r storage.Record) error {
	r.Retain()
	w.records = append(w.records, r)
	return nil
}

func (w *captureRecordWriter) GetWrittenUncompressed() uint64 { return 0 }

func (w *captureRecordWriter) Close() error { return nil }

// TestImportV3FinalWriterPassesFunctionOutputs pins that the final transform
// runs no functions: every function output column is already in the fragments,
// so the writer only materializes timestamps and forwards the record.
func TestImportV3FinalWriterPassesFunctionOutputs(t *testing.T) {
	targetSchema := typeutil.AppendSystemFields(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
			{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
		Functions: []*schemapb.FunctionSchema{
			{Name: "bm", Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{101}, OutputFieldIds: []int64{102}},
		},
	})
	// ordinary-import temp schema: target user fields + RowID (what
	// importutilv2.ImportV3TempSchema produces for a non-backup job)
	tempSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
			{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		},
		Functions: []*schemapb.FunctionSchema{
			{Name: "bm", Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{101}, OutputFieldIds: []int64{102}},
		},
	}

	// fragment batch: pk/text/sparse/RowID, no timestamp
	fragmentData := map[int64]storage.FieldData{
		100:               &storage.Int64FieldData{Data: []int64{1, 2}},
		101:               &storage.StringFieldData{Data: []string{"milvus vector database", "milvus again"}},
		102:               &storage.SparseFloatVectorFieldData{SparseFloatArray: schemapb.SparseFloatArray{Dim: 8, Contents: [][]byte{{1, 0, 0, 0, 2, 0, 0, 0}, {1, 0, 0, 0, 3, 0, 0, 0}}}},
		common.RowIDField: &storage.Int64FieldData{Data: []int64{7, 8}},
	}
	recordData := &storage.InsertData{Data: fragmentData}
	reader, err := storage.NewInsertDataRecordReader(recordData, tempSchema)
	require.NoError(t, err)
	record, err := reader.Next()
	require.NoError(t, err)

	output := &captureRecordWriter{}
	writer := newImportV3FinalWriter(context.Background(), output, tempSchema, targetSchema, 12345, false)
	require.NoError(t, writer.Write(record))
	require.NoError(t, reader.Close())
	require.Len(t, output.records, 1)

	final := output.records[0]
	require.Equal(t, 2, final.Len())
	tsCol := final.Column(common.TimeStampField)
	require.Equal(t, 2, tsCol.Len())
	require.Equal(t, int64(12345), tsCol.(*array.Int64).Value(0))
	sparseCol := final.Column(102)
	require.Equal(t, 2, sparseCol.Len())
}

// TestImportV3FinalWriterBackupKeepsSourceTimestamps pins the backup branch:
// fragments carry the source binlog timestamps, so the final merge must pass
// them through untouched instead of overwriting them with the import data ts.
func TestImportV3FinalWriterBackupKeepsSourceTimestamps(t *testing.T) {
	targetSchema := typeutil.AppendSystemFields(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	})
	tempSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
		},
	}

	fragmentData := map[int64]storage.FieldData{
		100:                   &storage.Int64FieldData{Data: []int64{1, 2}},
		common.RowIDField:     &storage.Int64FieldData{Data: []int64{7, 8}},
		common.TimeStampField: &storage.Int64FieldData{Data: []int64{111, 222}},
	}
	recordData := &storage.InsertData{Data: fragmentData}
	reader, err := storage.NewInsertDataRecordReader(recordData, tempSchema)
	require.NoError(t, err)
	record, err := reader.Next()
	require.NoError(t, err)

	output := &captureRecordWriter{}
	writer := newImportV3FinalWriter(context.Background(), output, tempSchema, targetSchema, 12345, true)
	require.NoError(t, writer.Write(record))
	require.NoError(t, reader.Close())
	require.Len(t, output.records, 1)

	tsCol := output.records[0].Column(common.TimeStampField)
	require.Equal(t, 2, tsCol.Len())
	require.Equal(t, int64(111), tsCol.(*array.Int64).Value(0))
	require.Equal(t, int64(222), tsCol.(*array.Int64).Value(1))
}

// TestImportV3FinalWriterBackupRejectsBadTimestampColumn covers the two backup
// validation branches. Both are defensive: a well-formed backup plan carries
// timestamps in its fragments, so the triggers are constructed by violating
// the schema/fragment contract the way a corrupt plan would.
func TestImportV3FinalWriterBackupRejectsBadTimestampColumn(t *testing.T) {
	t.Run("timestamp field absent from target schema", func(t *testing.T) {
		// RecordToInsertData only initializes fields listed in the target
		// schema, so a target schema without the timestamp system field is the
		// one shape that leaves data.Data[TimeStampField] nil.
		targetSchema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
		}
		tempSchema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
		}
		recordData := &storage.InsertData{Data: map[int64]storage.FieldData{
			100: &storage.Int64FieldData{Data: []int64{1}},
		}}
		reader, err := storage.NewInsertDataRecordReader(recordData, tempSchema)
		require.NoError(t, err)
		record, err := reader.Next()
		require.NoError(t, err)

		writer := newImportV3FinalWriter(context.Background(), &captureRecordWriter{}, tempSchema, targetSchema, 12345, true)
		err = writer.Write(record)
		require.NoError(t, reader.Close())
		require.ErrorContains(t, err, "backup timestamp is missing")
	})

	t.Run("fragment without timestamp column", func(t *testing.T) {
		// The target schema carries the timestamp field but the fragment does
		// not, so RecordToInsertData leaves it empty: RowNum 0 against N data
		// rows trips the mismatch check.
		targetSchema := typeutil.AppendSystemFields(&schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
		})
		tempSchema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			},
		}
		recordData := &storage.InsertData{Data: map[int64]storage.FieldData{
			100:               &storage.Int64FieldData{Data: []int64{1, 2}},
			common.RowIDField: &storage.Int64FieldData{Data: []int64{7, 8}},
		}}
		reader, err := storage.NewInsertDataRecordReader(recordData, tempSchema)
		require.NoError(t, err)
		record, err := reader.Next()
		require.NoError(t, err)

		writer := newImportV3FinalWriter(context.Background(), &captureRecordWriter{}, tempSchema, targetSchema, 12345, true)
		err = writer.Write(record)
		require.NoError(t, reader.Close())
		require.ErrorContains(t, err, "backup timestamp rows mismatch")
	})
}

// sentinelPackedWriter is a fake importV3PackedRecordWriter whose
// GetWrittenUncompressed returns a caller-chosen sentinel, so a test can tell
// whether the descriptor carried the writer metric or the decoded metric.
type sentinelPackedWriter struct {
	rowNum       int64
	path         string
	uncompressed uint64
}

func (w *sentinelPackedWriter) Write(storage.Record) error     { return nil }
func (w *sentinelPackedWriter) GetWrittenUncompressed() uint64 { return w.uncompressed }
func (w *sentinelPackedWriter) Close() error                   { return nil }
func (w *sentinelPackedWriter) GetWrittenRowNum() int64        { return w.rowNum }
func (w *sentinelPackedWriter) GetWrittenPaths(typeutil.UniqueID) string {
	return w.path
}

// TestWriteReshardFragmentReportsDecodedLogicalBytes pins the packing metric:
func newTestFragmentInput(t *testing.T, schema *schemapb.CollectionSchema, batches ...*storage.InsertData) fragmentInput {
	t.Helper()
	var input fragmentInput
	t.Cleanup(input.close)
	for _, batch := range batches {
		reader, err := storage.NewInsertDataRecordReader(batch, schema)
		require.NoError(t, err)
		input.readers = append(input.readers, reader)
		input.rows += int64(batch.GetRowNum())
		input.logicalBytes += int64(batch.GetMemorySize())
	}
	return input
}

// FragmentDescriptor.logical_bytes carries the fragment input's normalized
// decoded bytes (group.logicalBytes, the same value the fragment target and
// the sort split accumulate), not the packed writer's arrow-columnar
// uncompressed count. The fake writer reports a sentinel 999 so any
// regression to the writer metric fails the assertion.
func TestWriteReshardFragmentReportsDecodedLogicalBytes(t *testing.T) {
	tempSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "name", DataType: schemapb.DataType_VarChar},
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		},
	}
	batch1 := &storage.InsertData{Data: map[int64]storage.FieldData{
		100:               &storage.Int64FieldData{Data: []int64{1, 2}},
		101:               &storage.StringFieldData{Data: []string{"aaa", "bb"}},
		common.RowIDField: &storage.Int64FieldData{Data: []int64{7, 8}},
	}}
	batch2 := &storage.InsertData{Data: map[int64]storage.FieldData{
		100:               &storage.Int64FieldData{Data: []int64{3}},
		101:               &storage.StringFieldData{Data: []string{"c"}},
		common.RowIDField: &storage.Int64FieldData{Data: []int64{9}},
	}}
	const rows = int64(3)
	logicalBytes := int64(batch1.GetMemorySize()) + int64(batch2.GetMemorySize())
	group := newTestFragmentInput(t, tempSchema, batch1, batch2)

	fake := &sentinelPackedWriter{rowNum: rows, path: "fragments/0/10/3_7.parquet", uncompressed: 999}
	writerMock := mockey.Mock(newImportV3PackedRecordWriter).To(
		func(string, []string, *schemapb.CollectionSchema, int64, *indexpb.StorageConfig, *indexcgopb.StoragePluginContext) (importV3PackedRecordWriter, error) {
			return fake, nil
		}).Build()
	defer writerMock.UnPatch()

	req := &datapb.ReshardTaskRequest{
		JobId: 1, TaskId: 2, RunId: 3,
		StorageConfig: &indexpb.StorageConfig{RootPath: "root", BucketName: "bucket"},
	}
	plan := &importv3pb.ReshardTaskPlan{PartitionIds: []int64{10}}
	// The sentinel must stay distinct from the decoded byte count, otherwise
	// the two assertions below cannot tell the metrics apart.
	require.NotEqual(t, int64(999), logicalBytes)
	spec := &writeSpec{req: req, plan: plan, fragmentSchema: tempSchema, bufferSize: 16 * 1024 * 1024}
	outcome, err := writeFragment(spec, 0, 0, group, 7)
	require.NoError(t, err)
	require.Equal(t, logicalBytes, outcome.descriptor.GetLogicalBytes())
	require.NotEqual(t, int64(999), outcome.descriptor.GetLogicalBytes())
	require.Equal(t, rows, outcome.descriptor.GetRows())
	require.Equal(t, int32(0), outcome.descriptor.GetVchannelIndex())
	require.Equal(t, int64(10), outcome.descriptor.GetPartitionId())
	require.Equal(t, int64(7), outcome.descriptor.GetSeq())
	// The writer metric travels alongside the descriptor for the run summary
	// log.
	require.Equal(t, uint64(999), outcome.writtenUncompressed)
}

func TestWriteSortedFragmentPreservesOrderAcrossBatches(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "namespace", DataType: schemapb.DataType_VarChar},
		{FieldID: 102, Name: "offset", DataType: schemapb.DataType_Int64},
	}}
	rows := func(keys []int64, names []string, offsets []int64) *storage.InsertData {
		return &storage.InsertData{Data: map[int64]storage.FieldData{
			100: &storage.Int64FieldData{Data: keys}, 101: &storage.StringFieldData{Data: names}, 102: &storage.Int64FieldData{Data: offsets},
		}}
	}
	first := rows([]int64{5, 2, 1}, []string{"b", "a", "b"}, []int64{0, 1, 2})
	second := rows([]int64{2, 1, 2}, []string{"b", "a", "a"}, []int64{3, 4, 5})
	w := &captureRecordWriter{}
	input := newTestFragmentInput(t, schema, first, second)
	count, _, err := storage.Sort(uint64(input.logicalBytes), schema, input.readers, w, nil, []int64{101, 100}, nil)
	require.NoError(t, err)
	require.Equal(t, 6, count)
	require.Len(t, w.records, 1)
	record := w.records[0]
	require.Equal(t, []int64{4, 1, 5, 2, 3, 0}, record.Column(102).(*array.Int64).Int64Values())
	record.Release()
}

// scriptReader is a fake importutilv2.Reader that replays canned batches. It
// counts every Read call so overlap tests can observe whether the reader kept
// advancing while a flush was in flight.
type scriptReader struct {
	batches []*storage.InsertData
	pos     int
	reads   atomic.Int64
	size    int64
}

func (r *scriptReader) Size() (int64, error) { return r.size, nil }

func (r *scriptReader) Read() (*storage.InsertData, error) {
	r.reads.Add(1)
	if r.pos >= len(r.batches) {
		return nil, io.EOF
	}
	batch := r.batches[r.pos]
	r.pos++
	return batch, nil
}

func (r *scriptReader) Close() {}

// reshardPipelineFixture builds the minimum valid reshard input: one PK field
// plus the RowID the temporary schema carries, one vchannel, one partition.
// Every source gets a generous preallocated ID range so normalization can
// materialize RowIDs without touching any storage.
type reshardPipelineFixture struct {
	schema *schemapb.CollectionSchema
}

func newReshardPipelineFixture() *reshardPipelineFixture {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "note", DataType: schemapb.DataType_VarChar, Nullable: true},
		},
	}
	return &reshardPipelineFixture{schema: schema}
}

func (f *reshardPipelineFixture) batch(ids ...int64) *storage.InsertData {
	return &storage.InsertData{Data: map[int64]storage.FieldData{
		100: &storage.Int64FieldData{Data: append([]int64(nil), ids...)},
	}}
}

// wideBatch builds a ~6MiB batch (2000 rows with ~3KiB strings) for budget
// tests. The varchar field is part of the fixture schema, so hash routing
// accepts the extra column.
func (f *reshardPipelineFixture) wideBatch(start int64) *storage.InsertData {
	const rows = 2000
	ids := make([]int64, rows)
	payload := make([]string, rows)
	valid := make([]bool, rows)
	blob := string(make([]byte, 3000))
	for i := range ids {
		ids[i] = start + int64(i)
		payload[i] = blob
		valid[i] = true
	}
	return &storage.InsertData{Data: map[int64]storage.FieldData{
		100: &storage.Int64FieldData{Data: ids},
		101: &storage.StringFieldData{Data: payload, DataType: schemapb.DataType_VarChar, Nullable: true, ValidData: valid},
	}}
}

func (f *reshardPipelineFixture) plan(files []*internalpb.ImportFile, fragmentSize int64) *importv3pb.ReshardTaskPlan {
	return &importv3pb.ReshardTaskPlan{
		CollectionSchema: f.schema,
		Vchannels:        []string{"ch0"}, PartitionIds: []int64{10},
		Files: files, FragmentSize: fragmentSize,
	}
}

func (f *reshardPipelineFixture) source(id int64) *internalpb.ImportFile {
	return &internalpb.ImportFile{
		Id: id, IdRange: &commonpb.IDRange{Begin: 1000, End: 1000000},
	}
}

func (f *reshardPipelineFixture) request(plan *importv3pb.ReshardTaskPlan, slot int64) *datapb.ReshardTaskRequest {
	return &datapb.ReshardTaskRequest{
		JobId: 1, TaskId: 2, RunId: 3, Slot: slot,
		StorageConfig: &indexpb.StorageConfig{RootPath: "root", BucketName: "bucket"},
		Plan:          plan,
	}
}

// mockReshardBoundaries replaces the three storage-touching boundaries of
// executeReshardPlan: source opening, fragment writing, and manifest publish.
// The fake writer builds descriptors straight from the group it receives and
// records every call, so tests observe exactly what the pipeline enqueued.
type reshardCallRecorder struct {
	mu            sync.Mutex
	seqs          []int64
	rows          []int64
	logicalBytes  []int64
	paths         []string
	readContexts  []*indexcgopb.StoragePluginContext
	writeContexts []*indexcgopb.StoragePluginContext
	onWrite       func(call int, group fragmentInput) error
	published     []*importv3pb.ReshardManifest
	publishCalled atomic.Int64
}

// reshardReaderBuilder lets tests build readers that observe the context the
// pipeline constructed them with — real readers bind their IO to that ctx
// (see readReshardSource), and the prepare-interruption test relies on it.
type reshardReaderBuilder func(context.Context) importutilv2.Reader

func staticReshardReader(reader importutilv2.Reader) reshardReaderBuilder {
	return func(context.Context) importutilv2.Reader { return reader }
}

func mockReshardBoundaries(t *testing.T, readers map[int64]reshardReaderBuilder, recorder *reshardCallRecorder) {
	t.Helper()
	readerMock := mockey.Mock(newReshardSourceReader).To(
		func(ctx context.Context, _ storage.ChunkManager, _ *schemapb.CollectionSchema, file *internalpb.ImportFile, _ importutilv2.Options, _ int64, _ *indexpb.StorageConfig, pluginContext *indexcgopb.StoragePluginContext) (importutilv2.Reader, error) {
			recorder.mu.Lock()
			recorder.readContexts = append(recorder.readContexts, pluginContext)
			recorder.mu.Unlock()
			build, ok := readers[file.GetId()]
			require.True(t, ok, "unexpected reshard source %d", file.GetId())
			return build(ctx), nil
		}).Build()
	t.Cleanup(func() { readerMock.UnPatch() })
	writerMock := mockey.Mock(writeFragment).To(
		func(spec *writeSpec, vchannelOrdinal, partitionOrdinal int, input fragmentInput, seq int64) (*fragmentOutcome, error) {
			recorder.mu.Lock()
			call := len(recorder.seqs)
			recorder.seqs = append(recorder.seqs, seq)
			recorder.rows = append(recorder.rows, input.rows)
			recorder.logicalBytes = append(recorder.logicalBytes, input.logicalBytes)
			recorder.writeContexts = append(recorder.writeContexts, spec.pluginContext)
			recorder.mu.Unlock()
			if recorder.onWrite != nil {
				if err := recorder.onWrite(call, input); err != nil {
					return nil, err
				}
			}
			descriptor := &importv3pb.FragmentDescriptor{
				VchannelIndex: int32(vchannelOrdinal), PartitionId: spec.plan.GetPartitionIds()[partitionOrdinal], Seq: seq,
				Path: fmt.Sprintf("frag-%d-%d-%d.parquet", vchannelOrdinal, partitionOrdinal, seq),
				Rows: input.rows, LogicalBytes: input.logicalBytes,
			}
			recorder.mu.Lock()
			recorder.paths = append(recorder.paths, descriptor.GetPath())
			recorder.mu.Unlock()
			return &fragmentOutcome{
				descriptor:          descriptor,
				timings:             &storage.SortTimings{},
				writtenUncompressed: uint64(input.logicalBytes),
			}, nil
		}).Build()
	t.Cleanup(func() { writerMock.UnPatch() })
	publishMock := mockey.Mock(publishReshardManifest).To(
		func(_ context.Context, _ storage.ChunkManager, _ *datapb.ReshardTaskRequest, manifest *importv3pb.ReshardManifest) error {
			recorder.publishCalled.Add(1)
			recorder.mu.Lock()
			recorder.published = append(recorder.published, manifest)
			recorder.mu.Unlock()
			return nil
		}).Build()
	t.Cleanup(func() { publishMock.UnPatch() })
}

func initReshardPipelineParams(t *testing.T) {
	t.Helper()
	paramtable.Init()
	t.Cleanup(func() { paramtable.Get().Reset(paramtable.Get().LocalStorageCfg.Path.Key) })
	paramtable.Get().Save(paramtable.Get().LocalStorageCfg.Path.Key, t.TempDir())
}

func TestReshardRetriesRowAfterFlushingPartialBucket(t *testing.T) {
	initReshardPipelineParams(t)
	fix := newReshardPipelineFixture()
	file := fix.source(1)
	plan := fix.plan([]*internalpb.ImportFile{file}, 1<<20)
	req := fix.request(plan, 1)
	req.ReadBasisBytes = 100
	batch := func(id int64, note string) *storage.InsertData {
		data := fix.batch(id)
		data.Data[101] = &storage.StringFieldData{Data: []string{note}, DataType: schemapb.DataType_VarChar, Nullable: true, ValidData: []bool{true}}
		return data
	}
	// Either row fits by itself, but the second cannot share the first fragment.
	reader := &scriptReader{batches: []*storage.InsertData{
		batch(1, "short"), batch(2, "a variable length value that needs a new fragment"),
	}, size: 128}
	recorder := &reshardCallRecorder{}
	var mu sync.Mutex
	var got []int64
	recorder.onWrite = func(_ int, input fragmentInput) error {
		mu.Lock()
		defer mu.Unlock()
		for _, reader := range input.readers {
			rec, err := reader.Next()
			if err != nil {
				return err
			}
			got = append(got, rec.Column(100).(*array.Int64).Int64Values()...)
		}
		return nil
	}
	mockReshardBoundaries(t, map[int64]reshardReaderBuilder{1: staticReshardReader(reader)}, recorder)
	require.NoError(t, executeReshardPlan(t.Context(), nil, req, plan, nil, nil, NewMetrics(1), nil, 0))
	require.ElementsMatch(t, []int64{1, 2}, got)
	require.Equal(t, []int64{1, 1}, recorder.rows)
	for _, size := range recorder.logicalBytes {
		require.LessOrEqual(t, size, req.ReadBasisBytes)
	}
}

func TestExecuteReshardPlanSplitsOversizedSourceBatch(t *testing.T) {
	for _, tc := range []struct {
		name          string
		target, basis int64
		split         bool
	}{
		{"write share", 128 << 20, 4 << 20, true},
		{"smaller plan target", 4 << 20, 128 << 20, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			initReshardPipelineParams(t)
			fix := newReshardPipelineFixture()
			plan := fix.plan([]*internalpb.ImportFile{fix.source(1)}, tc.target)
			req := fix.request(plan, 1)
			req.ReadBasisBytes = tc.basis
			recorder := &reshardCallRecorder{}
			mockReshardBoundaries(t, map[int64]reshardReaderBuilder{
				1: staticReshardReader(&scriptReader{batches: []*storage.InsertData{fix.wideBatch(0)}, size: 6 << 20}),
			}, recorder)
			require.NoError(t, executeReshardPlan(context.Background(), nil, req, plan, nil, nil, NewMetrics(1), nil, 2<<30))
			// Neither case can combine more data in a replay pass.
			require.NoDirExists(t, storage.OutputSpillRoot())
			require.Equal(t, tc.split, len(recorder.rows) > 1)
			var rows int64
			for i, n := range recorder.rows {
				rows += n
				require.LessOrEqual(t, recorder.logicalBytes[i], tc.basis)
			}
			require.EqualValues(t, 2000, rows)
		})
	}
}

// TestExecuteReshardPlanKeepsManifestDeterministic pins the run's ordering
// contract: sequence numbers are assigned in flush order, so the published
// manifest carries contiguous seqs whose rows and bytes match the input
// batches in read order, including a zero-row batch that must be skipped
// without disturbing the sequence.
func TestExecuteReshardPlanKeepsManifestDeterministic(t *testing.T) {
	initReshardPipelineParams(t)
	fix := newReshardPipelineFixture()
	b11 := fix.batch(1, 2, 3)
	b12 := fix.batch(4, 5)
	b13 := &storage.InsertData{Data: map[int64]storage.FieldData{}}
	b21 := fix.batch(6, 7, 8, 9)
	b22 := fix.batch(10)
	readers := map[int64]reshardReaderBuilder{
		1: staticReshardReader(&scriptReader{batches: []*storage.InsertData{b11, b12, b13}, size: 100}),
		2: staticReshardReader(&scriptReader{batches: []*storage.InsertData{b21, b22}, size: 100}),
	}
	plan := fix.plan([]*internalpb.ImportFile{fix.source(1), fix.source(2)}, 1)
	req := fix.request(plan, 3)
	req.ReadBasisBytes = 1
	recorder := &reshardCallRecorder{}
	mockReshardBoundaries(t, readers, recorder)

	logical := metrics.DataNodeImportV3ReshardBytes.WithLabelValues("1", reshardBytesLogical)
	route := metrics.DataNodeImportV3ReshardStageLatency.WithLabelValues("1", reshardStageRoute)
	logicalBefore := testutil.ToFloat64(logical)
	routeBefore := histogramSampleCount(t, route)

	require.NoError(t, executeReshardPlan(context.Background(), nil, req, plan, nil, nil, NewMetrics(1), nil, 0))
	require.Equal(t, int64(1), recorder.publishCalled.Load())
	require.Len(t, recorder.published, 1)
	manifest := recorder.published[0]

	// A one-byte target forces one indivisible row per fragment.
	require.Len(t, manifest.GetFragments(), 10)
	require.Len(t, recorder.seqs, 10)
	for i, fragment := range manifest.GetFragments() {
		require.Equal(t, int64(i), fragment.GetSeq(), "manifest must be contiguous from 0 in flush order")
		require.Equal(t, int32(0), fragment.GetVchannelIndex())
		require.Equal(t, int64(10), fragment.GetPartitionId())
	}
	for i, seq := range recorder.seqs {
		require.EqualValues(t, 1, recorder.rows[i])
		require.EqualValues(t, 1, manifest.GetFragments()[seq].GetRows())
	}
	var totalRows int64
	seen := make(map[string]struct{})
	for _, fragment := range manifest.GetFragments() {
		totalRows += fragment.GetRows()
		_, dup := seen[fragment.GetPath()]
		require.False(t, dup, "fragment paths must be unique")
		seen[fragment.GetPath()] = struct{}{}
	}
	require.Equal(t, int64(10), totalRows)
	require.Len(t, recorder.logicalBytes, 10)
	var logicalBytesTotal int64
	for i, logicalBytes := range recorder.logicalBytes {
		require.Equal(t, logicalBytes, manifest.GetFragments()[recorder.seqs[i]].GetLogicalBytes())
		require.Greater(t, logicalBytes, int64(0), "every non-empty group carries RowID bytes at minimum")
		logicalBytesTotal += logicalBytes
	}
	require.Equal(t, logicalBefore+float64(logicalBytesTotal), testutil.ToFloat64(logical))
	require.Equal(t, routeBefore+1, histogramSampleCount(t, route))
}

// ctxBlockingReader blocks every Read after the first two batches until the ctx
// it was constructed with is canceled, then fails with the ctx error — the same
// contract a real reader has, since its IO is bound to its construction ctx. Two
// batches clear the routing side so it can start its first flush (the crossing
// batch flushes the accumulated one) before the next read is stuck.
type ctxBlockingReader struct {
	inner *scriptReader
	ctx   context.Context
}

func (r *ctxBlockingReader) Size() (int64, error) { return r.inner.Size() }

func (r *ctxBlockingReader) Read() (*storage.InsertData, error) {
	if r.inner.pos > 1 {
		<-r.ctx.Done()
		return nil, r.ctx.Err()
	}
	return r.inner.Read()
}

func (r *ctxBlockingReader) Close() {}

// TestExecuteReshardPlanFlushErrorFailsRun pins the failure contract: a
// failing flush aborts the run with the flush error before any manifest is
// published, and — because the deferred source-context cancel interrupts the
// prepare stage's in-flight read — the run returns promptly even while that
// read is blocked, instead of holding its slot until the read times out or
// DataCoord drops the task.
func TestExecuteReshardPlanFlushErrorFailsRun(t *testing.T) {
	initReshardPipelineParams(t)
	fix := newReshardPipelineFixture()
	script := &scriptReader{batches: []*storage.InsertData{fix.batch(1, 2), fix.batch(3, 4)}, size: 100}
	readers := map[int64]reshardReaderBuilder{
		1: func(ctx context.Context) importutilv2.Reader {
			return &ctxBlockingReader{inner: script, ctx: ctx}
		},
	}
	plan := fix.plan([]*internalpb.ImportFile{fix.source(1)}, 1)
	req := fix.request(plan, 3)
	req.ReadBasisBytes = 1
	recorder := &reshardCallRecorder{}
	recorder.onWrite = func(_ int, _ fragmentInput) error {
		return merr.WrapErrImportSysFailedMsg("injected flush failure")
	}
	mockReshardBoundaries(t, readers, recorder)

	done := make(chan error, 1)
	go func() {
		done <- executeReshardPlan(context.Background(), nil, req, plan, nil, nil, NewMetrics(1), nil, 0)
	}()
	select {
	case err := <-done:
		require.Error(t, err)
		require.ErrorContains(t, err, "injected flush failure")
	case <-time.After(10 * time.Second):
		t.Fatal("run did not return while a source read was blocked: a failing flush must cancel the source context")
	}
	require.Equal(t, int64(0), recorder.publishCalled.Load(), "a failed run must not publish a manifest")
	// No goroutine-count assertion here on purpose: executeReshardPlan only
	// returns after the deferred stopPrepare has joined the source prepare
	// stage, so a leaked stage would hang the call above and fail the test by
	// timeout. A global NumGoroutine check would instead catch unrelated
	// background drift (for example paramtable's config refresher starting
	// lazily).
}

func TestReshardWriteFailureCancelsFieldFunctions(t *testing.T) {
	initReshardPipelineParams(t)
	fix := newReshardPipelineFixture()
	second := fix.batch(2)
	reader := &scriptReader{batches: []*storage.InsertData{fix.batch(1), second}, size: 100}
	plan := fix.plan([]*internalpb.ImportFile{fix.source(1)}, 1)
	req := fix.request(plan, 3)
	req.ReadBasisBytes = 1

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	started := make(chan struct{})
	functions := mockey.Mock(runFieldFunctions).To(func(ctx context.Context, _ *schemapb.CollectionSchema, data *storage.InsertData) error {
		if data != second {
			return nil
		}
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}).Build()
	defer functions.UnPatch()
	recorder := &reshardCallRecorder{
		onWrite: func(_ int, _ fragmentInput) error {
			select {
			case <-started:
				return merr.WrapErrImportSysFailedMsg("injected flush failure")
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
	mockReshardBoundaries(t, map[int64]reshardReaderBuilder{1: staticReshardReader(reader)}, recorder)
	err := executeReshardPlan(ctx, nil, req, plan, nil, nil, NewMetrics(1), nil, 0)
	require.ErrorContains(t, err, "injected flush failure")
	require.NoError(t, ctx.Err())
	require.Zero(t, recorder.publishCalled.Load())
}

// TestStartReshardPrepareKeepsOrderAndSkipsEmpty pins the stage contract:
// batches flow to the routing side in read order, and a nil prepare result
// (an empty batch after normalization) is skipped without sending.
func TestStartReshardPrepareKeepsOrderAndSkipsEmpty(t *testing.T) {
	mkBatch := func(id int64) *storage.InsertData {
		return &storage.InsertData{Data: map[int64]storage.FieldData{
			100: &storage.Int64FieldData{Data: []int64{id}},
		}}
	}
	reader := &scriptReader{batches: []*storage.InsertData{mkBatch(1), mkBatch(2), mkBatch(3)}, size: 10}
	var mu sync.Mutex
	var preparedOrder []int64
	prepare := func(batch *storage.InsertData) (*storage.InsertData, error) {
		id := batch.Data[100].(*storage.Int64FieldData).Data[0]
		mu.Lock()
		preparedOrder = append(preparedOrder, id)
		mu.Unlock()
		if id == 2 {
			return nil, nil
		}
		return batch, nil
	}
	results, stop := startReshardPrepare(context.Background(), reader, prepare, &reshardStageTimings{})
	defer stop()

	var got []int64
	for r := range results {
		require.NoError(t, r.err)
		got = append(got, r.batch.Data[100].(*storage.Int64FieldData).Data[0])
	}
	require.Equal(t, []int64{1, 3}, got)
	require.Equal(t, []int64{1, 2, 3}, preparedOrder)
}

// TestStartReshardPrepareForwardsError pins that a prepare failure is
// delivered exactly once and then closes the channel.
func TestStartReshardPrepareForwardsError(t *testing.T) {
	mkBatch := func(id int64) *storage.InsertData {
		return &storage.InsertData{Data: map[int64]storage.FieldData{
			100: &storage.Int64FieldData{Data: []int64{id}},
		}}
	}
	reader := &scriptReader{batches: []*storage.InsertData{mkBatch(1), mkBatch(2)}, size: 10}
	injected := merr.WrapErrImportSysFailedMsg("injected prepare failure")
	prepare := func(batch *storage.InsertData) (*storage.InsertData, error) {
		if batch.Data[100].(*storage.Int64FieldData).Data[0] == 2 {
			return nil, injected
		}
		return batch, nil
	}
	results, stop := startReshardPrepare(context.Background(), reader, prepare, &reshardStageTimings{})
	defer stop()

	first, ok := <-results
	require.True(t, ok)
	require.NoError(t, first.err)
	require.Equal(t, int64(1), first.batch.Data[100].(*storage.Int64FieldData).Data[0])
	second, ok := <-results
	require.True(t, ok)
	require.ErrorContains(t, second.err, "injected prepare failure")
	_, ok = <-results
	require.False(t, ok, "channel must close after the error result")
}

// TestStartReshardPrepareCancelInterruptsBlockedSend pins the join contract:
// with nobody draining, the stage parks on a blocked send; canceling the
// parent ctx must unblock the join promptly instead of hanging on the reader.
func TestStartReshardPrepareCancelInterruptsBlockedSend(t *testing.T) {
	mkBatch := func(id int64) *storage.InsertData {
		return &storage.InsertData{Data: map[int64]storage.FieldData{
			100: &storage.Int64FieldData{Data: []int64{id}},
		}}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reader := &scriptReader{batches: []*storage.InsertData{mkBatch(1), mkBatch(2), mkBatch(3)}, size: 10}
	identity := func(batch *storage.InsertData) (*storage.InsertData, error) { return batch, nil }
	results, stop := startReshardPrepare(ctx, reader, identity, &reshardStageTimings{})

	first, ok := <-results
	require.True(t, ok)
	require.NoError(t, first.err)
	// Keep routing the first batch. The second can be prepared, but the
	// producer cannot start the third until we accept the second.
	require.Zero(t, cap(results))
	require.Eventually(t, func() bool { return reader.reads.Load() == 2 }, time.Second, time.Millisecond)
	cancel()
	done := make(chan struct{})
	go func() { stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("stop did not return after cancel: the stage must not wait out a blocked send")
	}
	require.EqualValues(t, 2, reader.reads.Load())
}

// TestExecuteReshardPlanRunsFunctionsInPrepareStage pins the pipeline
// placement: function execution (here BM25, which needs no external model)
// happens inside the prepare stage, so every batch the fragment writer
// receives already carries the generated output column.
func TestExecuteReshardPlanRunsFunctionsInPrepareStage(t *testing.T) {
	initReshardPipelineParams(t)
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
			{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
		Functions: []*schemapb.FunctionSchema{
			{Name: "bm", Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{101}, OutputFieldIds: []int64{102}},
		},
	}
	mkBatch := func(ids []int64, texts []string) *storage.InsertData {
		// Same shape real readers produce: the function output column starts
		// as an empty placeholder the pipeline fills in.
		data, err := storage.NewInsertDataBuilder(schema).WithFunctionOutputFields().Build()
		require.NoError(t, err)
		data.Data[100] = &storage.Int64FieldData{Data: ids}
		data.Data[101] = &storage.StringFieldData{Data: texts}
		return data
	}
	fix := newReshardPipelineFixture()
	readers := map[int64]reshardReaderBuilder{
		1: staticReshardReader(&scriptReader{batches: []*storage.InsertData{
			mkBatch([]int64{1, 2}, []string{"milvus vector database", "milvus again"}),
			mkBatch([]int64{3}, []string{"hello world"}),
		}, size: 100}),
	}
	plan := &importv3pb.ReshardTaskPlan{
		CollectionSchema: schema,
		Vchannels:        []string{"ch0"}, PartitionIds: []int64{10},
		Files: []*internalpb.ImportFile{fix.source(1)}, FragmentSize: 128 * 1024 * 1024,
	}
	recorder := &reshardCallRecorder{}
	type sparseSeen struct {
		ok   bool
		rows int
	}
	var mu sync.Mutex
	var seen []sparseSeen
	recorder.onWrite = func(_ int, group fragmentInput) error {
		mu.Lock()
		defer mu.Unlock()
		for _, reader := range group.readers {
			rec, err := reader.Next()
			if err != nil {
				return err
			}
			s, ok := rec.Column(102).(*array.Binary)
			rows := 0
			if ok {
				rows = s.Len()
			}
			seen = append(seen, sparseSeen{ok: ok, rows: rows})
		}
		return nil
	}
	mockReshardBoundaries(t, readers, recorder)

	require.NoError(t, executeReshardPlan(context.Background(), nil, fix.request(plan, 3), plan, nil, nil, NewMetrics(1), nil, 0))
	require.Equal(t, int64(1), recorder.publishCalled.Load())
	require.Len(t, recorder.published, 1)
	// The write share is large enough to keep both batches resident, so the
	// run publishes a single fragment whose batches must already carry the BM25
	// output column produced by the prepare stage.
	require.Len(t, recorder.published[0].GetFragments(), 1)
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, seen, 2)
	totalRows := 0
	for _, s := range seen {
		require.True(t, s.ok, "every routed batch must carry the BM25 output column")
		require.Greater(t, s.rows, 0)
		totalRows += s.rows
	}
	require.Equal(t, 3, totalRows)
}

// TestCleanOutputSpillPreservesDurableFragments pins the startup contract: the
// local scratch directory is garbage after a restart and must be removed, while the
// import_v3 prefix holds durable reshard output under local storage and must
// survive the cleanup.
func TestCleanOutputSpillPreservesDurableFragments(t *testing.T) {
	paramtable.Init()
	t.Cleanup(func() { paramtable.Get().Reset(paramtable.Get().LocalStorageCfg.Path.Key) })
	root := t.TempDir()
	paramtable.Get().Save(paramtable.Get().LocalStorageCfg.Path.Key, root)

	spill := path.Join(storage.OutputSpillRoot(), "1", "2", "3", "chunk.bin")
	require.NoError(t, os.MkdirAll(path.Dir(spill), 0o755))
	require.NoError(t, os.WriteFile(spill, []byte("leftover"), 0o600))

	fragment := path.Join(root, metautil.BuildImportReshardOutputPath(100, 200), "fragments", "0", "4", "1_0.parquet")
	require.NoError(t, os.MkdirAll(path.Dir(fragment), 0o755))
	require.NoError(t, os.WriteFile(fragment, []byte("durable"), 0o600))

	storage.CleanOutputSpill()

	_, err := os.Stat(storage.OutputSpillRoot())
	require.True(t, os.IsNotExist(err), "local merge root must be removed, got: %v", err)
	got, err := os.ReadFile(fragment)
	require.NoError(t, err, "durable reshard output must survive the startup cleanup")
	require.Equal(t, "durable", string(got))
}

func TestExecuteReshardPlanIgnoresRetiredRLSPredicate(t *testing.T) {
	initReshardPipelineParams(t)
	fix := newReshardPipelineFixture()
	plan := fix.plan([]*internalpb.ImportFile{fix.source(1)}, 256)
	plan.RlsCheckPredicate = &planpb.Expr{}
	readers := map[int64]reshardReaderBuilder{
		1: staticReshardReader(&scriptReader{batches: []*storage.InsertData{fix.batch(1, 2)}, size: 100}),
	}
	recorder := &reshardCallRecorder{}
	mockReshardBoundaries(t, readers, recorder)
	err := executeReshardPlan(context.Background(), nil, fix.request(plan, 3), plan, nil, nil, NewMetrics(1), nil, 0)
	require.NoError(t, err)
	require.Equal(t, int64(1), recorder.publishCalled.Load())
}
