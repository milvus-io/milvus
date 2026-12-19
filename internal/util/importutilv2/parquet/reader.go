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
	"context"
	"io"
	"runtime"
	"sync/atomic"

	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/file"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type reader struct {
	ctx    context.Context
	schema *schemapb.CollectionSchema
	r      *file.Reader

	fileSize      int64
	bufferSize    int
	count         int64
	roundRows     []int64
	rowsPerBuffer int
	rowsRead      int64

	frs          map[int64]*FieldReader // fieldID -> FieldReader
	decodeGroups [][]int64

	structFills []structFill
}

// structFill names the element-nullable sub-fields of one struct column that
// the file does not carry, and the present sibling they take their element
// counts from.
type structFill struct {
	structName string
	refField   *schemapb.FieldSchema
	missing    []*schemapb.FieldSchema
}

// newStructFills plans the null-element fill of the struct sub-fields that
// have no reader. A struct with no reader at all (a nullable struct the file
// does not carry) is left to the DataNode, which imports its rows as null.
func newStructFills(schema *schemapb.CollectionSchema, frs map[int64]*FieldReader) []structFill {
	fills := make([]structFill, 0)
	for _, structField := range schema.GetStructArrayFields() {
		fill := structFill{structName: structField.GetName()}
		for _, subField := range structField.GetFields() {
			if _, ok := frs[subField.GetFieldID()]; ok {
				if fill.refField == nil {
					fill.refField = subField
				}
				continue
			}
			fill.missing = append(fill.missing, subField)
		}
		if fill.refField != nil && len(fill.missing) > 0 {
			fills = append(fills, fill)
		}
	}
	return fills
}

// fillMissingStructSubFields extends the columns of the missing sub-fields to
// the rows read so far, so the batch memory check sees them. CreateFieldReaders
// only leaves an element-nullable sub-field without a reader.
func (r *reader) fillMissingStructSubFields(insertData *storage.InsertData) error {
	for _, fill := range r.structFills {
		refData := insertData.Data[fill.refField.GetFieldID()]
		for _, subField := range fill.missing {
			if err := common.AppendNullElementRows(fill.structName, subField, fill.refField, refData,
				insertData.Data[subField.GetFieldID()]); err != nil {
				return err
			}
		}
	}
	return nil
}

func NewReader(ctx context.Context, cm storage.ChunkManager, schema *schemapb.CollectionSchema, path string, bufferSize int) (*reader, error) {
	base, err := common.NewSizingReaderAt(ctx, cm, path)
	if err != nil {
		return nil, err
	}
	ranges := &roundRangeReaderAt{SizingReaderAt: base, ctx: ctx}

	// The range reader owns remote prefetch. Parquet only needs its decoder scratch.
	props := &parquet.ReaderProperties{
		BufferSize:            parquet.DefaultBufSize,
		BufferedStreamEnabled: true,
	}
	r, err := file.NewParquetReader(ranges, file.WithReadProps(props))
	if err != nil {
		ranges.Close()
		return nil, common.WrapDecodeErr(err, "new parquet reader failed")
	}
	mlog.Info(ctx, "parquet file info", mlog.Int("row group num", r.NumRowGroups()),
		mlog.Int64("num rows", r.NumRows()))

	sizePerRecord, err := typeutil.EstimateMaxSizePerRecord(schema)
	if err != nil {
		r.Close()
		return nil, err
	}
	count, err := common.EstimateReadCountPerBatch(bufferSize, schema)
	if err != nil {
		r.Close()
		return nil, err
	}

	readProps := pqarrow.ArrowReadProperties{
		BatchSize: count,
	}
	fileReader, err := pqarrow.NewFileReader(r, readProps, memory.DefaultAllocator)
	if err != nil {
		r.Close()
		return nil, common.WrapDecodeErr(err, "new parquet file reader failed")
	}

	crs, err := CreateFieldReaders(ctx, fileReader, schema)
	if err != nil {
		r.Close()
		return nil, err
	}
	// Sub-fields of one Parquet column can share a shape reader. Keep
	// them on the same worker and decode independent columns in parallel.
	groups := make([][]int64, min(len(crs), runtime.GOMAXPROCS(0)))
	leaves := make(map[int]bool)
	for id, cr := range crs {
		i := cr.columnIndex % len(groups)
		groups[i] = append(groups[i], id)
		if cr.structReader != nil {
			for leaf := range cr.structReader.includedLeaves {
				leaves[leaf] = true
			}
		} else {
			collectLeafColumnIndices(&fileReader.Manifest.Fields[cr.columnIndex], leaves)
		}
	}
	roundRows := ranges.setParquetReader(r, int64(bufferSize), leaves)
	return &reader{
		ctx:           ctx,
		schema:        schema,
		fileSize:      base.FileSize(),
		r:             r,
		bufferSize:    bufferSize,
		count:         count,
		roundRows:     roundRows,
		rowsPerBuffer: bufferSize / sizePerRecord,
		frs:           crs,
		decodeGroups:  groups,
		structFills:   newStructFills(schema, crs),
	}, nil
}

// Keep all columns in the same prefetch round. Otherwise the first column
// crossing a boundary evicts the round that the other columns still need.
func (r *reader) nextReadCount() int64 {
	for len(r.roundRows) > 0 && r.roundRows[0] == 0 {
		r.roundRows = r.roundRows[1:]
	}
	if len(r.roundRows) == 0 {
		return r.count
	}
	count := min(r.count, r.roundRows[0])
	r.roundRows[0] -= count
	return count
}

func (r *reader) Read() (*storage.InsertData, error) {
	remaining := r.r.NumRows() - r.rowsRead
	if remaining <= 0 {
		return nil, io.EOF
	}
	capacity := int(min(int64(r.rowsPerBuffer), remaining))
	insertData, err := storage.NewInsertDataBuilder(r.schema).WithCapacity(capacity).WithFunctionOutputFields().WithMemoryTracking().Build()
	if err != nil {
		return nil, err
	}
	for {
		count := r.nextReadCount()
		var exhausted atomic.Bool
		var decode errgroup.Group
		for _, fields := range r.decodeGroups {
			decode.Go(func() error {
				for _, id := range fields {
					ok, err := r.frs[id].appendNext(insertData.Data[id], count)
					if err != nil {
						return err
					}
					if !ok {
						exhausted.Store(true)
						return nil
					}
				}
				return nil
			})
		}
		if err := decode.Wait(); err != nil {
			return nil, err
		}
		if exhausted.Load() {
			break
		}
		// Fill the sub-fields the file omits chunk by chunk, before the
		// memory check, so a batch stays within bufferSize plus one chunk
		// with the filled columns counted.
		if err := r.fillMissingStructSubFields(insertData); err != nil {
			return nil, err
		}
		if common.ReadBatchFull(r.schema, insertData, r.bufferSize) {
			break
		}
	}
	for fieldID := range r.frs {
		if insertData.Data[fieldID].RowNum() == 0 {
			return nil, io.EOF
		}
	}
	common.RemoveUnpopulatedFunctionOutputFields(r.schema, insertData)
	// Use the observed batch occupancy for the next allocation hint. Wide
	// max_length bounds can otherwise lead to repeatedly growing every field.
	// ReadBatchFull still controls the actual decoded byte budget.
	r.rowsPerBuffer = insertData.GetRowNum()
	r.rowsRead += int64(r.rowsPerBuffer)
	return insertData, nil
}

func (r *reader) Size() (int64, error) {
	return r.fileSize, nil
}

func (r *reader) Close() {
	releaseFieldReaders(r.frs)
	r.frs = nil
	r.decodeGroups = nil
	err := r.r.Close()
	if err != nil {
		mlog.Warn(r.ctx, "close parquet reader failed", mlog.Err(err))
	}
}
