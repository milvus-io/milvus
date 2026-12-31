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

package parquet

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	arrowparquet "github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/compress"
	parquetfile "github.com/apache/arrow/go/v17/parquet/file"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type readerAtFunc func(p []byte, off int64) (int, error)

func (f readerAtFunc) ReadAt(p []byte, off int64) (int, error) { return f(p, off) }

// A hostile parquet declares a footer as large as the object itself. Arrow's only
// check is that the declared length fits inside the file, after which it allocates
// it, and SizingReaderAt buffers the ranged GET on top -- so sizing must reject the
// length rather than pay for it. Measured by allocation, since the defect is memory
// and not the (already failing) parse.
func Test_NumRows_hostileFooterLength(t *testing.T) {
	const objSize = int64(200 << 20)
	declared := uint32(objSize - 8)

	cm := mocks.NewChunkManager(t)
	cm.EXPECT().Size(mock.Anything, "bad.parquet").Return(objSize, nil).Maybe()
	cm.EXPECT().ReadAt(mock.Anything, "bad.parquet", mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _ string, off int64, length int64) ([]byte, error) {
			b := make([]byte, length)
			if off+length == objSize && length >= 8 {
				binary.LittleEndian.PutUint32(b[length-8:], declared)
				copy(b[length-4:], magic)
			}
			return b, nil
		}).Maybe()

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, err := NumRows(context.Background(), cm, &schemapb.CollectionSchema{}, "bad.parquet")
	runtime.ReadMemStats(&after)

	require.Error(t, err)
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(FooterMaxSize()),
		"sizing must reject the declared footer length instead of allocating it")
}

func Test_validateFooter(t *testing.T) {
	tail := func(footerLen uint32, m []byte) []byte {
		b := make([]byte, 8)
		binary.LittleEndian.PutUint32(b[:4], footerLen)
		copy(b[4:], m)
		return b
	}
	readerAt := func(tail []byte, size int64) io.ReaderAt {
		return readerAtFunc(func(p []byte, off int64) (int, error) {
			if off != size-8 {
				return 0, io.EOF
			}
			return copy(p, tail), nil
		})
	}

	t.Run("accepts a plausible footer", func(t *testing.T) {
		assert.NoError(t, validateFooter(readerAt(tail(4096, magic), 1<<20), 1<<20, "a.parquet"))
	})
	t.Run("accepts an encrypted footer", func(t *testing.T) {
		assert.NoError(t, validateFooter(readerAt(tail(4096, magicEncrypted), 1<<20), 1<<20, "a.parquet"))
	})
	t.Run("rejects a footer over the cap", func(t *testing.T) {
		err := validateFooter(readerAt(tail(uint32(FooterMaxSize())+1, magic), 1<<30), 1<<30, "a.parquet")
		assert.ErrorIs(t, err, merr.ErrImportFailed)
	})
	t.Run("rejects a zero-length footer", func(t *testing.T) {
		assert.Error(t, validateFooter(readerAt(tail(0, magic), 1<<20), 1<<20, "a.parquet"))
	})
	t.Run("rejects a foreign magic", func(t *testing.T) {
		assert.Error(t, validateFooter(readerAt(tail(4096, []byte("XXXX")), 1<<20), 1<<20, "a.parquet"))
	})
	t.Run("rejects a file too small to hold a footer", func(t *testing.T) {
		assert.Error(t, validateFooter(readerAt(nil, 4), 4, "a.parquet"))
	})
}

func Test_NumRows_boundsConcurrentFooterParses(t *testing.T) {
	// FooterMaxSize bounds the bytes read, not what Arrow's thrift decoder
	// allocates from them, so the number of decodes in flight is what caps the
	// coordinator's exposure. The gate wraps only the decode -- the ranged reads
	// before it are ordinary storage traffic -- so concurrency is measured on the
	// footer read the decoder issues, not on the 8-byte tail read that
	// validateFooter does ahead of the gate.
	const objSize = int64(1 << 20)
	const declaredFooterLen = uint32(4096)
	var inFlight, peak, tailReads atomic.Int32

	cm := mocks.NewChunkManager(t)
	cm.EXPECT().Size(mock.Anything, mock.Anything).Return(objSize, nil).Maybe()
	cm.EXPECT().ReadAt(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _ string, off int64, length int64) ([]byte, error) {
			b := make([]byte, length)
			if off+length == objSize && length == 8 {
				// The tail probe: hand back a well-formed footer descriptor so the
				// call proceeds past validateFooter and into the decode.
				tailReads.Add(1)
				binary.LittleEndian.PutUint32(b[:4], declaredFooterLen)
				copy(b[4:], magic)
				return b, nil
			}
			cur := inFlight.Add(1)
			for {
				old := peak.Load()
				if cur <= old || peak.CompareAndSwap(old, cur) {
					break
				}
			}
			time.Sleep(20 * time.Millisecond)
			inFlight.Add(-1)
			// Garbage where a footer should be: the decode fails, inside the gate.
			return b, nil
		}).Maybe()

	var wg sync.WaitGroup
	for i := 0; i < 4*maxConcurrentFooterParses; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := NumRows(context.Background(), cm, &schemapb.CollectionSchema{}, "f.parquet")
			assert.Error(t, err)
		}()
	}
	wg.Wait()

	assert.EqualValues(t, 4*maxConcurrentFooterParses, tailReads.Load(), "each parse reads its validated trailer once")
	assert.LessOrEqual(t, peak.Load(), int32(maxConcurrentFooterParses),
		"concurrent footer decodes must stay within the process-wide cap")
	assert.Greater(t, peak.Load(), int32(1), "the probe must actually have overlapped")
}

func Test_validateFooter_capIsConfigurable(t *testing.T) {
	// The cap is stricter than the DataNode reader, which bounds the footer only
	// by file size, so a legitimate file with a large footer would be refused at
	// submit with no way out. It is configurable for exactly that reason.
	paramtable.Init()
	key := paramtable.Get().DataCoordCfg.ImportParquetFooterMaxSize.Key

	const declared = uint32(32 << 20) // above the old fixed 16 MiB cap
	probe := func() error {
		b := make([]byte, 8)
		binary.LittleEndian.PutUint32(b[:4], declared)
		copy(b[4:], magic)
		const size = int64(1) << 30
		ra := readerAtFunc(func(p []byte, off int64) (int, error) {
			if off == size-8 {
				return copy(p, b), nil
			}
			return 0, io.EOF
		})
		return validateFooter(ra, size, "a.parquet")
	}

	paramtable.Get().Save(key, "16777216")
	t.Cleanup(func() { paramtable.Get().Reset(key) })
	require.Error(t, probe(), "a 32 MiB footer must be refused under a 16 MiB cap")

	paramtable.Get().Save(key, "67108864")
	assert.NoError(t, probe(), "the same footer must pass under the 64 MiB default")

	paramtable.Get().Save(key, "0")
	assert.NoError(t, probe(), "a nonsensical value falls back to the default rather than refusing everything")
}

// Test_NumRowsAndBytesReportsDecodedLogicalSize pins the success-path byte math
// that feeds the reshard BFD: logicalBytes is the sum of every column chunk's
// uncompressed (decoded) size, never the smaller on-disk compressed size, and
// the physical size is the object size the sizing reader observed. The fixture
// compresses so the two metrics are provably distinct.
func Test_NumRowsAndBytesReportsDecodedLogicalSize(t *testing.T) {
	const rows = 512
	const path = "data.parquet"
	data := writePlainParquetInt64(t, rows)
	cm := cmServingBytes(t, path, data)

	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "v", DataType: schemapb.DataType_Int64},
	}}
	gotRows, logical, fileSize, err := NumRowsAndBytes(context.Background(), cm, schema, path)
	require.NoError(t, err)
	require.Equal(t, int64(rows), gotRows)
	require.Equal(t, int64(len(data)), fileSize)

	uncompressed, compressed := parquetFooterSizes(t, data)
	require.Equal(t, uncompressed, logical)
	require.NotEqual(t, compressed, uncompressed,
		"the fixture must report distinct compressed and uncompressed sizes so a regression to the compressed metric fails")
}

// writePlainParquetInt64 writes a single-row-group Int64 parquet file of
// all-zero values, which compresses far below its decoded size.
func writePlainParquetInt64(t *testing.T, rows int) []byte {
	t.Helper()
	buf := new(bytes.Buffer)
	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int64}}, nil)
	fw, err := pqarrow.NewFileWriter(schema, buf,
		arrowparquet.NewWriterProperties(arrowparquet.WithMaxRowGroupLength(int64(rows)), arrowparquet.WithCompression(compress.Codecs.Snappy)),
		pqarrow.DefaultWriterProps())
	require.NoError(t, err)

	builder := array.NewInt64Builder(memory.DefaultAllocator)
	builder.AppendValues(make([]int64, rows), nil)
	column := builder.NewArray()
	builder.Release()
	record := array.NewRecord(schema, []arrow.Array{column}, int64(rows))
	column.Release()
	require.NoError(t, fw.Write(record))
	record.Release()
	require.NoError(t, fw.Close())
	return append([]byte(nil), buf.Bytes()...)
}

// parquetFooterSizes re-reads a parquet footer and sums the columns'
// uncompressed and compressed sizes independently of NumRowsAndBytes.
func parquetFooterSizes(t *testing.T, data []byte) (uncompressed, compressed int64) {
	t.Helper()
	pr, err := parquetfile.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer pr.Close()
	for _, rg := range pr.MetaData().GetRowGroups() {
		for _, cc := range rg.GetColumns() {
			if md := cc.GetMetaData(); md != nil {
				uncompressed += md.GetTotalUncompressedSize()
				compressed += md.GetTotalCompressedSize()
			}
		}
	}
	return uncompressed, compressed
}

// cmServingBytes serves an in-memory object through the same Size/ReadAt pair
// the sizing reader uses.
func cmServingBytes(t *testing.T, path string, data []byte) *mocks.ChunkManager {
	t.Helper()
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().Size(mock.Anything, path).Return(int64(len(data)), nil).Maybe()
	cm.EXPECT().ReadAt(mock.Anything, path, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _ string, off int64, length int64) ([]byte, error) {
			if off >= int64(len(data)) {
				return nil, io.EOF
			}
			end := off + length
			if end > int64(len(data)) {
				end = int64(len(data))
			}
			return data[off:end], nil
		}).Maybe()
	return cm
}

// idAndVectorSchema is a required Int64 primary key and a required 8-dim vector.
func idAndVectorSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{
			FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
		},
	}}
}

// emptyParquet writes a zero-row parquet file with the given arrow schema.
func emptyParquet(t *testing.T, arrSchema *arrow.Schema) []byte {
	t.Helper()
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrSchema)
	defer builder.Release()
	record := builder.NewRecord()
	defer record.Release()
	table := array.NewTableFromRecords(arrSchema, []arrow.Record{record})
	defer table.Release()

	buf := new(bytes.Buffer)
	require.NoError(t, pqarrow.WriteTable(table, buf, 1<<20,
		arrowparquet.NewWriterProperties(), pqarrow.DefaultWriterProps()))
	return buf.Bytes()
}

// Test_NumRowsValidatesSchemaBeforeZeroRowCompletion covers zero-row parquet
// inputs: invalid schemas fail, the valid empty file imports zero rows.
func Test_NumRowsValidatesSchemaBeforeZeroRowCompletion(t *testing.T) {
	t.Run("missing required columns", func(t *testing.T) {
		data := emptyParquet(t, arrow.NewSchema([]arrow.Field{
			{Name: "wrong_id", Type: arrow.PrimitiveTypes.Int64},
			{Name: "wrong_vector", Type: arrow.ListOf(arrow.PrimitiveTypes.Float32)},
		}, nil))
		cm := cmServingBytes(t, "f.parquet", data)

		_, _, _, err := NumRowsAndBytes(context.Background(), cm, idAndVectorSchema(), "f.parquet")
		require.Error(t, err)
		require.Contains(t, err.Error(), "not in arrow schema")
	})

	t.Run("wrong element type", func(t *testing.T) {
		data := emptyParquet(t, arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.BinaryTypes.String},
			{Name: "vector", Type: arrow.ListOf(arrow.PrimitiveTypes.Float32)},
		}, nil))
		cm := cmServingBytes(t, "f.parquet", data)

		_, _, _, err := NumRowsAndBytes(context.Background(), cm, idAndVectorSchema(), "f.parquet")
		require.Error(t, err)
		require.Contains(t, err.Error(), "type mis-match")
	})

	t.Run("wrong fixed vector width", func(t *testing.T) {
		schema := arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64},
			{Name: "vector", Type: arrow.FixedSizeListOf(7, arrow.PrimitiveTypes.Float32)},
		}, nil)
		// Store the Arrow schema so the fixed width survives the Parquet round trip.
		buf := new(bytes.Buffer)
		writer, err := pqarrow.NewFileWriter(schema, buf, arrowparquet.NewWriterProperties(),
			pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema()))
		require.NoError(t, err)
		require.NoError(t, writer.Close())
		cm := cmServingBytes(t, "f.parquet", buf.Bytes())

		_, _, _, err = NumRowsAndBytes(context.Background(), cm, idAndVectorSchema(), "f.parquet")
		require.ErrorIs(t, err, merr.ErrImportFailed)
		require.ErrorContains(t, err, "expected 8 but got 7")
	})

	t.Run("valid empty columns still import zero rows", func(t *testing.T) {
		data := emptyParquet(t, arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64},
			{Name: "vector", Type: arrow.ListOf(arrow.PrimitiveTypes.Float32)},
		}, nil))
		cm := cmServingBytes(t, "f.parquet", data)

		rows, _, _, err := NumRowsAndBytes(context.Background(), cm, idAndVectorSchema(), "f.parquet")
		require.NoError(t, err)
		require.Equal(t, int64(0), rows)
	})
}
