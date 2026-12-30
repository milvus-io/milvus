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
	ends := sortedBatchEnds(input, rb.defaults, indices, batchSize)
	var workers errgroup.Group
	workers.SetLimit(runtime.GOMAXPROCS(0))
	for i, field := range rb.fields {
		workers.Go(func() error {
			gathered, err := gatherSortColumn(input[i], indices, rb, i, ends)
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
	for i, field := range rb.fields {
		field2Col[field.GetFieldID()] = i
	}
	if onReady != nil {
		onReady(table, field2Col)
	}

	// TableReader stops at the aligned chunk boundaries chosen before gathering.
	reader := array.NewTableReader(table, int64(len(indices)))
	defer reader.Release()
	var output RecordOutput
	defer output.Wait()
	for reader.Next() {
		record := NewSimpleArrowRecord(reader.Record(), field2Col)
		if err := output.Write(record, rw.Write); err != nil {
			return err
		}
	}
	if err := reader.Err(); err != nil {
		return err
	}
	return output.Wait()
}

// Plan the same row boundaries for every column, in sorted order. Averages
// underestimate runs of large values. A single row is indivisible.
func sortedBatchEnds(input [][]arrow.Array, defaults []appendValueDefault, indices []rowIndex, limit uint64) []int {
	var fixed uint64
	var variable []int
	for field, chunks := range input {
		if dt, ok := chunks[0].DataType().(arrow.FixedWidthDataType); ok {
			fixed += uint64(max(dt.Bytes(), 1))
		} else {
			variable = append(variable, field)
		}
	}
	var ends []int
	var counts listElements
	var used uint64
	start := 0
	for i := 0; i < len(indices); {
		idx := indices[i]
		size := fixed
		fits := true
		for _, field := range variable {
			width, ok := counts.measure(field, input[field][idx.ri], int(idx.i), defaults[field])
			if !ok {
				fits = false
				break
			}
			size += width
		}
		if i > start && (!fits || used >= limit || size > limit-used) {
			ends = append(ends, i)
			start, used = i, 0
			clear(counts)
			continue
		}
		used += size
		i++
	}
	return append(ends, len(indices))
}

func gatherSortColumn(chunks []arrow.Array, indices []rowIndex, rb *RecordBuilder, colIdx int, ends []int) (*arrow.Chunked, error) {
	field := rb.fields[colIdx]
	builder := rb.builders[colIdx]
	defaults := rb.defaults[colIdx]
	var targetCol arrow.Array
	mixedNonNull := false
	hasNulls := false
	for _, col := range chunks {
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
	output := make([]arrow.Array, 0, len(ends))
	defer func() {
		for _, chunk := range output {
			chunk.Release()
		}
	}()
	// Prepare source views once per column, independent of output batch count.
	var gather func([]rowIndex) (arrow.Array, error)
	if canTake {
		switch b := builder.(type) {
		case *array.StringBuilder:
			gather = variableGatherer[string, *array.String](chunks, b)
		case *array.BinaryBuilder:
			gather = variableGatherer[[]byte, *array.Binary](chunks, b)
		default:
			if dt, ok := builder.Type().(arrow.FixedWidthDataType); ok && dt.BitWidth() >= 8 {
				gather = fixedWidthGatherer(rb.allocator, chunks, dt, hasNulls)
			}
		}
	}
	start := 0
	for _, end := range ends {
		rows := indices[start:end]
		start = end
		if gather != nil {
			col, err := gather(rows)
			if err != nil {
				return nil, err
			}
			output = append(output, col)
			continue
		}
		for _, idx := range rows {
			chunk := chunks[idx.ri]
			if field.GetDataType() == schemapb.DataType_Text && !arrow.TypeEqual(chunk.DataType(), builder.Type()) && chunk.IsNull(int(idx.i)) && defaults.value == nil {
				builder.AppendNull()
				continue
			}
			if _, err := appendValueAt(builder, chunk, int(idx.i), field, defaults); err != nil {
				return nil, err
			}
		}
		output = append(output, finishColumn(builder))
	}
	return arrow.NewChunked(builder.Type(), output), nil
}

func fixedWidthGatherer(allocator memory.Allocator, chunks []arrow.Array, dt arrow.FixedWidthDataType, nullable bool) func([]rowIndex) (arrow.Array, error) {
	width := dt.BitWidth() / 8
	sources := make([][]byte, len(chunks))
	for i, c := range chunks {
		if c.Len() != 0 {
			sources[i] = c.Data().Buffers()[1].Bytes()[c.Data().Offset()*width:]
		}
	}
	return func(indices []rowIndex) (arrow.Array, error) {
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
		return array.MakeFromData(data), nil
	}
}

func variableGatherer[T any, A interface {
	arrow.Array
	Value(int) T
	ValueOffsets() []int32
}](chunks []arrow.Array, builder interface {
	array.Builder
	ReserveData(int)
	AppendValues([]T, []bool)
},
) func([]rowIndex) (arrow.Array, error) {
	sources := make([]A, len(chunks))
	offsets := make([][]int32, len(chunks))
	for i, chunk := range chunks {
		sources[i] = chunk.(A)
		if chunk.Len() > 0 {
			offsets[i] = sources[i].ValueOffsets()
		}
	}
	const blockRows = 4096
	var values []T
	var valid []bool
	return func(indices []rowIndex) (arrow.Array, error) {
		size := 0
		for _, row := range indices {
			v := offsets[row.ri]
			size += int(v[row.i+1] - v[row.i])
		}
		if err := checkArrowOffset(0, size); err != nil {
			return nil, err
		}
		builder.Reserve(len(indices))
		builder.ReserveData(size)
		// Only references and validity bits are staged here. The builder copies
		// bytes directly to their final positions in the reserved output buffer.
		if n := min(blockRows, len(indices)); n > len(values) {
			values = make([]T, n)
			valid = make([]bool, n)
		}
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
			builder.AppendValues(values[:n], valid[:n])
			indices = indices[n:]
		}
		return finishColumn(builder), nil
	}
}
