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
	"math"
	"runtime"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/bitutil"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// writeSortedColumns shares one row permutation across columns. The table
// owns the complete result before any record is handed to the writer.
func writeSortedColumns(schema *schemapb.CollectionSchema, records []Record, indices []rowIndex, batchSize uint64, rw RecordWriter, releaseInput func(), onReady func(arrow.Table, map[FieldID]int)) error {
	sortedClusterData, err := gatherSortedClusterData(records, indices)
	if err != nil {
		return err
	}
	rb := NewRecordBuilder(schema)
	defer rb.Release()
	if err := rb.prepareAppendDefaults(); err != nil {
		return err
	}
	// Borrow all columns before moving ownership out of the records. A slow
	// column must not keep every other source column alive during the gather.
	input := make([][]arrow.Array, len(rb.fields))
	for i, field := range rb.fields {
		input[i] = make([]arrow.Array, len(records))
		for j, record := range records {
			col := record.Column(field.GetFieldID())
			if col == nil || col.Len() != record.Len() {
				return merr.WrapErrDataIntegrityMsg("missing or short source column")
			}
			input[i][j] = col
		}
	}
	for _, chunks := range input {
		for _, chunk := range chunks {
			chunk.Retain()
		}
	}
	releaseInput()

	columns := make([]arrow.Column, len(rb.fields))
	defer func() {
		for i := range columns {
			if columns[i].Data() != nil {
				columns[i].Release()
			}
		}
	}()
	var workers errgroup.Group
	workers.SetLimit(runtime.GOMAXPROCS(0))
	for i, field := range rb.fields {
		workers.Go(func() error {
			gathered, err := gatherSortColumn(input[i], indices, rb, i, batchSize)
			for _, chunk := range input[i] {
				chunk.Release()
			}
			input[i] = nil
			if err != nil {
				return merr.Wrapf(err, "reorder field %s", field.GetName())
			}
			defer gathered.Release()
			column := arrow.NewColumn(rb.arrowFields[i], gathered)
			columns[i] = *column
			return nil
		})
	}
	if err := workers.Wait(); err != nil {
		return err
	}
	table := array.NewTable(arrow.NewSchema(rb.arrowFields, nil), columns, int64(len(indices)))
	defer table.Release()
	field2Col := make(map[FieldID]int, len(columns))
	var totalBytes uint64
	for i, field := range rb.fields {
		field2Col[field.GetFieldID()] = i
		for _, chunk := range columns[i].Data().Chunks() {
			totalBytes += calculateActualDataSize(chunk)
		}
	}
	if sortedClusterData != nil {
		totalBytes += uint64(len(sortedClusterData.Stats.ClusterIDs)) * 4
	}
	if onReady != nil {
		onReady(table, field2Col)
	}

	// Split the table into batches near the writer's byte target.
	rowsPerBatch := max(1, min(uint64(len(indices)), batchSize/max(1, totalBytes/uint64(len(indices)))))
	reader := array.NewTableReader(table, int64(rowsPerBatch))
	defer reader.Release()
	var emitted int
	for reader.Next() {
		var record Record = NewSimpleArrowRecord(reader.Record(), field2Col)
		n := record.Len()
		if sortedClusterData != nil {
			var err error
			record, err = WithRecordVectorClusterData(record, &VectorClusterRecordData{
				FieldID: sortedClusterData.FieldID,
				GroupID: sortedClusterData.GroupID,
				Stats:   VectorClusterStats{ClusterIDs: sortedClusterData.Stats.ClusterIDs[emitted : emitted+n]},
			})
			if err != nil {
				return err
			}
		}
		emitted += n
		if err := rw.Write(record); err != nil {
			return err
		}
	}
	return reader.Err()
}

func gatherSortColumn(chunks []arrow.Array, indices []rowIndex, rb *RecordBuilder, colIdx int, batchSize uint64) (*arrow.Chunked, error) {
	field := rb.fields[colIdx]
	builder := rb.builders[colIdx]
	defaults := rb.defaults[colIdx]
	var size uint64
	var targetCol arrow.Array
	mixedNonNull := false
	hasNulls := false
	for _, col := range chunks {
		size += calculateActualDataSize(col)
		if col.NullN() != 0 {
			hasNulls = true
		}
		if col.Len() > 0 && col.NullN() < col.Len() {
			if !mixedNonNull {
				if targetCol == nil {
					targetCol = col
				} else if !arrow.TypeEqual(col.DataType(), targetCol.DataType()) {
					targetCol = nil
					mixedNonNull = true
				}
			}
		}
	}
	if targetCol == nil && len(chunks) > 0 {
		targetCol = chunks[0]
	}
	if targetCol != nil {
		builder, _ = rb.syncTextBuilder(colIdx, targetCol)
	}
	// The existing value appender resolves schema defaults and validates list
	// children. Preserve those semantics for columns that require them.
	canTake := builder.Type().ID() != arrow.LIST && (defaults.value == nil || !hasNulls)
	if canTake {
		for _, col := range chunks {
			if !arrow.TypeEqual(col.DataType(), builder.Type()) {
				canTake = false
				break
			}
		}
	}
	if canTake && size < math.MaxInt32 {
		// The generic Arrow Go v17 variable-binary take kernel repeatedly grows
		// its byte buffer. Reserve once and gather directly from the source chunks.
		switch b := builder.(type) {
		case *array.StringBuilder:
			b.Reserve(len(indices))
			b.ReserveData(selectedVariableBytes(chunks, indices))
			gatherVariableValues[string, *array.String](chunks, indices, b.AppendValues)
		case *array.BinaryBuilder:
			b.Reserve(len(indices))
			b.ReserveData(selectedVariableBytes(chunks, indices))
			gatherVariableValues[[]byte, *array.Binary](chunks, indices, b.AppendValues)
		default:
			if dt, ok := builder.Type().(arrow.FixedWidthDataType); ok && dt.BitWidth() >= 8 {
				out := gatherFixedWidth(rb.allocator, chunks, indices, dt)
				defer out.Release()
				return arrow.NewChunked(out.DataType(), []arrow.Array{out}), nil
			}
			// Booleans are bit-packed. Use the ordinary appender below.
			goto appendRows
		}
		out := finishColumn(builder)
		defer out.Release()
		return arrow.NewChunked(out.DataType(), []arrow.Array{out}), nil
	}

	// Keep oversized and special columns in Arrow chunks. The table reader
	// aligns their row boundaries after all columns are ready.
appendRows:
	var output []arrow.Array
	defer func() {
		for _, chunk := range output {
			chunk.Release()
		}
	}()
	var written uint64
	for _, idx := range indices {
		chunk := chunks[idx.ri]
		if field.GetDataType() == schemapb.DataType_Text && !arrow.TypeEqual(chunk.DataType(), builder.Type()) && chunk.IsNull(int(idx.i)) && defaults.value == nil {
			builder.AppendNull()
			continue
		}
		n, err := appendValueAt(builder, chunk, int(idx.i), field, defaults)
		if err != nil {
			return nil, err
		}
		written += n
		if written >= batchSize {
			output = append(output, finishColumn(builder))
			written = 0
		}
	}
	if builder.Len() > 0 {
		output = append(output, finishColumn(builder))
	}
	return arrow.NewChunked(builder.Type(), output), nil
}

// gatherFixedWidth copies selected elements directly from their source chunks.
func gatherFixedWidth(allocator memory.Allocator, chunks []arrow.Array, indices []rowIndex, dt arrow.FixedWidthDataType) arrow.Array {
	width := dt.BitWidth() / 8
	sources := make([][]byte, len(chunks))
	nullable := false
	for i, c := range chunks {
		if c.Len() != 0 {
			sources[i] = c.Data().Buffers()[1].Bytes()[c.Data().Offset()*width:]
		}
		nullable = nullable || c.NullN() != 0
	}
	values := memory.NewResizableBuffer(allocator)
	defer values.Release()
	values.Resize(len(indices) * width)
	dest := values.Bytes()
	var valid *memory.Buffer
	nulls := 0
	if nullable {
		valid = memory.NewResizableBuffer(allocator)
		defer valid.Release()
		valid.Resize((len(indices) + 7) / 8)
		clear(valid.Bytes())
	}
	for i, idx := range indices {
		offset := int(idx.i) * width
		copy(dest[i*width:(i+1)*width], sources[idx.ri][offset:offset+width])
		if valid != nil {
			if chunks[idx.ri].IsValid(int(idx.i)) {
				bitutil.SetBit(valid.Bytes(), i)
			} else {
				nulls++
			}
		}
	}
	data := array.NewData(dt, len(indices), []*memory.Buffer{valid, values}, nil, nulls, 0)
	defer data.Release()
	return array.MakeFromData(data)
}

func selectedVariableBytes(chunks []arrow.Array, indices []rowIndex) int {
	offsets := make([][]int32, len(chunks))
	for i, chunk := range chunks {
		if chunk.Len() == 0 {
			continue
		}
		offsets[i] = chunk.(interface{ ValueOffsets() []int32 }).ValueOffsets()
	}
	total := 0
	for _, row := range indices {
		v := offsets[row.ri]
		total += int(v[row.i+1] - v[row.i])
	}
	return total
}

func gatherVariableValues[T any, A interface {
	arrow.Array
	Value(int) T
}](chunks []arrow.Array, indices []rowIndex, appendValues func([]T, []bool)) {
	sources := make([]A, len(chunks))
	for i, chunk := range chunks {
		sources[i] = chunk.(A)
	}
	// Only references and validity bits are staged here. The builder copies
	// bytes directly to their final positions in the reserved output buffer.
	const blockRows = 4096
	values := make([]T, min(blockRows, len(indices)))
	valid := make([]bool, len(values))
	for len(indices) > 0 {
		n := min(len(values), len(indices))
		for i, index := range indices[:n] {
			source := sources[index.ri]
			valid[i] = source.IsValid(int(index.i))
			if valid[i] {
				values[i] = source.Value(int(index.i))
			} else {
				var zero T
				values[i] = zero
			}
		}
		appendValues(values[:n], valid[:n])
		indices = indices[n:]
	}
}
