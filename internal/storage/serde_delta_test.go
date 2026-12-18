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

package storage

import (
	"context"
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestDeltalogReaderWriter(t *testing.T) {
	const (
		testCollectionID = int64(1)
		testPartitionID  = int64(2)
		testSegmentID    = int64(3)
		testBatchSize    = 1024
		testNumLogs      = 100
	)

	type deleteLogGenerator func(i int) *DeleteLog

	tests := []struct {
		name         string
		format       string
		pkType       schemapb.DataType
		logGenerator deleteLogGenerator
		wantErr      bool
	}{
		{
			name:   "Int64 PK - JSON format",
			format: "json",
			pkType: schemapb.DataType_Int64,
			logGenerator: func(i int) *DeleteLog {
				return NewDeleteLog(NewInt64PrimaryKey(int64(i)), uint64(100+i))
			},
			wantErr: false,
		},
		{
			name:   "VarChar PK - JSON format",
			format: "json",
			pkType: schemapb.DataType_VarChar,
			logGenerator: func(i int) *DeleteLog {
				return NewDeleteLog(NewVarCharPrimaryKey("key_"+string(rune(i))), uint64(100+i))
			},
			wantErr: false,
		},
		{
			name:   "Int64 PK - Parquet format",
			format: "parquet",
			pkType: schemapb.DataType_Int64,
			logGenerator: func(i int) *DeleteLog {
				return NewDeleteLog(NewInt64PrimaryKey(int64(i)), uint64(100+i))
			},
			wantErr: false,
		},
		{
			name:   "VarChar PK - Parquet format",
			format: "parquet",
			pkType: schemapb.DataType_VarChar,
			logGenerator: func(i int) *DeleteLog {
				return NewDeleteLog(NewVarCharPrimaryKey("key_"+string(rune(i))), uint64(100+i))
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			writer, finalizer, err := createDeltalogWriter(testCollectionID, testPartitionID, testSegmentID, tt.pkType, testBatchSize, tt.format)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.NotNil(t, writer)
			assert.NotNil(t, finalizer)

			// Write delete logs
			expectedLogs := make([]*DeleteLog, 0, testNumLogs)
			for i := 0; i < testNumLogs; i++ {
				deleteLog := tt.logGenerator(i)
				expectedLogs = append(expectedLogs, deleteLog)
				err = writer.WriteValue(deleteLog)
				require.NoError(t, err)
			}

			err = writer.Close()
			require.NoError(t, err)

			blob, err := finalizer()
			require.NoError(t, err)
			assert.NotNil(t, blob)
			assert.Greater(t, len(blob.Value), 0)

			// Test round trip
			reader, err := CreateDeltalogReader([]*Blob{blob})
			require.NoError(t, err)
			require.NotNil(t, reader)

			// Read and verify contents
			readLogs := make([]*DeleteLog, 0)
			for {
				log, err := reader.NextValue()
				if err != nil {
					break
				}
				if log != nil {
					readLogs = append(readLogs, *log)
				}
			}

			assert.Equal(t, len(expectedLogs), len(readLogs))
			for i := 0; i < len(expectedLogs); i++ {
				assert.Equal(t, expectedLogs[i].Ts, readLogs[i].Ts)
				assert.Equal(t, expectedLogs[i].Pk.GetValue(), readLogs[i].Pk.GetValue())
			}

			err = reader.Close()
			assert.NoError(t, err)
		})
	}
}

func TestJSONDeltalogSelectedRows(t *testing.T) {
	// Span multiple Parquet pages and retain the decoded keys past Close.
	key := func(i int) string {
		return strconv.Itoa(i) + strings.Repeat("x", 1024)
	}
	src, finish, err := createDeltalogWriter(1, 2, 3, schemapb.DataType_VarChar, 256, "json")
	require.NoError(t, err)
	for i := range 2500 {
		require.NoError(t, src.WriteValue(NewDeleteLog(NewVarCharPrimaryKey(key(i)), uint64(i+1))))
	}
	require.NoError(t, src.Close())
	blob, err := finish()
	require.NoError(t, err)
	reader, err := newDeltalogOneFieldReader([]*Blob{blob})
	require.NoError(t, err)

	dst := newDeltalogStreamWriter(1, 2, 4)
	writer, err := newDeltalogSerializeWriter(dst, 256)
	require.NoError(t, err)
	legacy := &LegacyDeltalogWriter{writer: writer, jsonWriter: dst, pkType: schemapb.DataType_VarChar}
	require.NoError(t, writer.WriteValue(NewDeleteLog(NewVarCharPrimaryKey("first"), 1)))

	input := &deleteLogToRecordReader{reader: reader, pkType: schemapb.DataType_VarChar}
	err = VisitDeltalog(context.Background(), input, schemapb.DataType_VarChar, func(b *DeleteBatch) error {
		var rows []int
		for i, ts := range b.Tss {
			if ts%2 == 1 {
				rows = append(rows, i)
			}
		}
		return b.WriteSelected(legacy, rows)
	})
	require.NoError(t, err)
	require.NoError(t, input.Close())
	require.NoError(t, writer.Close())
	out, err := dst.Finalize()
	require.NoError(t, err)
	require.Equal(t, int64(1251), out.RowNum)
	// Closing must publish the encoded payload in place.
	require.Same(t, &dst.buf.Bytes()[dst.buf.Len()-1], &out.Value[len(out.Value)-1])
	result, err := CreateDeltalogReader([]*Blob{out})
	require.NoError(t, err)
	var logs []*DeleteLog
	for range out.RowNum {
		entry, err := result.NextValue()
		require.NoError(t, err)
		logs = append(logs, *entry)
	}
	require.NoError(t, result.Close())
	require.Equal(t, "first", logs[0].Pk.GetValue())
	for i, entry := range logs[1:] {
		require.Equal(t, key(2*i), entry.Pk.GetValue())
		require.Equal(t, uint64(2*i+1), entry.Ts)
	}
}

func makeParquetDeltalogBlob(t *testing.T, startPk int64, numRows int) *Blob {
	writer, finalizer, err := createDeltalogWriter(1, 2, 3, schemapb.DataType_Int64, 1024, "parquet")
	require.NoError(t, err)
	for i := int64(0); i < int64(numRows); i++ {
		require.NoError(t, writer.WriteValue(NewDeleteLog(NewInt64PrimaryKey(startPk+i), uint64(100+i))))
	}
	require.NoError(t, writer.Close())
	blob, err := finalizer()
	require.NoError(t, err)
	return blob
}

func TestSimpleArrowRecordReaderRetainAcrossNext(t *testing.T) {
	originalFormat := paramtable.Get().DataNodeCfg.DeltalogFormat.GetValue()
	paramtable.Get().Save(paramtable.Get().DataNodeCfg.DeltalogFormat.Key, "parquet")
	defer paramtable.Get().Save(paramtable.Get().DataNodeCfg.DeltalogFormat.Key, originalFormat)

	blobs := []*Blob{makeParquetDeltalogBlob(t, 0, 10), makeParquetDeltalogBlob(t, 1000, 10)}

	reader, err := newSimpleArrowRecordReader(blobs)
	require.NoError(t, err)

	rec1, err := reader.Next()
	require.NoError(t, err)
	rec1.Retain()
	require.Equal(t, 10, rec1.Len())
	require.Equal(t, int64(0), rec1.Column(0).(*array.Int64).Value(0))

	// cross-blob advance must not invalidate or mutate the retained record
	rec2, err := reader.Next()
	require.NoError(t, err)
	require.NotSame(t, rec1, rec2)
	require.Equal(t, int64(1000), rec2.Column(0).(*array.Int64).Value(0))
	require.Equal(t, 10, rec1.Len())
	require.Equal(t, int64(0), rec1.Column(0).(*array.Int64).Value(0))
	require.Equal(t, int64(9), rec1.Column(0).(*array.Int64).Value(9))
	rec1.Release()

	_, err = reader.Next()
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, reader.Close())
	// Close after EOF must not double-release
	require.NoError(t, reader.Close())
}

func TestSimpleArrowRecordReaderEmptyMiddleBlob(t *testing.T) {
	originalFormat := paramtable.Get().DataNodeCfg.DeltalogFormat.GetValue()
	paramtable.Get().Save(paramtable.Get().DataNodeCfg.DeltalogFormat.Key, "parquet")
	defer paramtable.Get().Save(paramtable.Get().DataNodeCfg.DeltalogFormat.Key, originalFormat)

	blobs := []*Blob{
		makeParquetDeltalogBlob(t, 0, 10),
		makeParquetDeltalogBlob(t, 0, 0),
		makeParquetDeltalogBlob(t, 1000, 10),
	}

	reader, err := newSimpleArrowRecordReader(blobs)
	require.NoError(t, err)

	pks := make([]int64, 0, 20)
	for {
		rec, err := reader.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		col := rec.Column(0).(*array.Int64)
		for i := 0; i < rec.Len(); i++ {
			pks = append(pks, col.Value(i))
		}
	}
	require.Len(t, pks, 20)
	require.Equal(t, int64(0), pks[0])
	require.Equal(t, int64(9), pks[9])
	require.Equal(t, int64(1000), pks[10])
	require.Equal(t, int64(1009), pks[19])
	require.NoError(t, reader.Close())
}

type erroringRecordReader struct {
	err error
}

func (e *erroringRecordReader) Retain()               {}
func (e *erroringRecordReader) Release()              {}
func (e *erroringRecordReader) Schema() *arrow.Schema { return nil }
func (e *erroringRecordReader) Next() bool            { return false }
func (e *erroringRecordReader) Record() arrow.Record  { return nil }
func (e *erroringRecordReader) Err() error            { return e.err }

func TestSimpleArrowRecordReaderSurfacesReadError(t *testing.T) {
	// a mid-stream read error must surface as a data-integrity failure,
	// not be swallowed as batch exhaustion
	reader := &simpleArrowRecordReader{rr: &erroringRecordReader{err: io.ErrUnexpectedEOF}}
	_, err := reader.Next()
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.NoError(t, reader.Close())
}

func TestDeltalogStreamWriter_NoRecordWriter(t *testing.T) {
	writer := newDeltalogStreamWriter(1, 2, 3)
	assert.NotNil(t, writer)

	// Finalize without getting record writer should return error
	blob, err := writer.Finalize()
	assert.Error(t, err)
	assert.Nil(t, blob)
}

func TestLegacyDeltalogWriter_PathUsedInUploader(t *testing.T) {
	paramtable.Init()

	const (
		testCollectionID = int64(1)
		testPartitionID  = int64(2)
		testSegmentID    = int64(3)
		testLogID        = int64(4)
		testPath         = "/test/path/to/deltalog"
	)

	// Test that the uploader receives the correct path
	var uploadedPath string
	var uploadedData []byte

	uploader := func(ctx context.Context, kvs map[string][]byte) error {
		for k, v := range kvs {
			uploadedPath = k
			uploadedData = v
		}
		return nil
	}

	writer, err := NewLegacyDeltalogWriter(
		testCollectionID, testPartitionID, testSegmentID, testLogID,
		schemapb.DataType_Int64, uploader, testPath,
	)
	require.NoError(t, err)
	require.NotNil(t, writer)

	// Write a test record
	record, _, _, err := BuildDeleteRecord(
		[]PrimaryKey{NewInt64PrimaryKey(1), NewInt64PrimaryKey(2)},
		[]uint64{100, 101},
	)
	require.NoError(t, err)
	defer record.Release()

	err = writer.Write(record)
	require.NoError(t, err)

	err = writer.Close()
	require.NoError(t, err)

	// Verify the uploader received the correct path (not empty)
	assert.Equal(t, testPath, uploadedPath, "uploader should receive the configured path")
	assert.NotEmpty(t, uploadedData, "uploader should receive non-empty data")
}

func TestJSONDeltalogReplay(t *testing.T) {
	paramtable.Init()
	path := &paramtable.Get().LocalStorageCfg.Path
	old := path.SwapTempValue(t.TempDir())
	defer path.SwapTempValue(old)

	// The spaces distinguish the original bytes from re-encoded JSON.
	const value = "{ \"pk\": 2, \"ts\": 42, \"pkType\": 5 }"
	builder := array.NewStringBuilder(memory.DefaultAllocator)
	defer builder.Release()
	builder.Append(value)
	raw := builder.NewStringArray()
	spill := &OutputSpill{Share: 64}
	defer spill.Close()
	var buffer OutputBuffer
	for i, values := range []*array.String{nil, raw} {
		batch := DeleteBatch{Pks: []PrimaryKey{NewInt64PrimaryKey(int64(i + 1))}, Tss: []Timestamp{uint64(i + 41)}, raw: values}
		require.NoError(t, buffer.Append(spill, 24, func() (Record, error) {
			return batch.SelectRecord([]int{0}, true)
		}, nil))
	}
	raw.Release()
	require.NoError(t, buffer.Flush(spill, nil))
	dst := newDeltalogStreamWriter(1, 2, 4)
	writer, err := newDeltalogSerializeWriter(dst, 256)
	require.NoError(t, err)
	legacy := &LegacyDeltalogWriter{writer: writer, jsonWriter: dst, pkType: schemapb.DataType_Int64}
	err = spill.ReplayWriters(t.Context(), 1, func(r *OutputReplay) error {
		return r.ForEach(&buffer, func(input OutputBatch) error {
			from, to, err := input.WriteDeletes(legacy)
			require.EqualValues(t, 41, from)
			require.EqualValues(t, 42, to)
			return err
		})
	})
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	blob, err := dst.Finalize()
	require.NoError(t, err)
	reader, err := newDeltalogOneFieldReader([]*Blob{blob})
	require.NoError(t, err)
	defer reader.Close()
	var got []string
	for {
		rec, err := reader.rr.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		values := rec.(*compositeRecord).recs[0].(*array.String)
		for i := range values.Len() {
			got = append(got, strings.Clone(values.Value(i)))
		}
	}
	require.Len(t, got, 2)
	require.Contains(t, got[0], "\"pk\":1")
	require.Equal(t, value, got[1])
}
