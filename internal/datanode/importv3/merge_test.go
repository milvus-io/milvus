// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package importv3

import (
	"context"
	"fmt"
	"io"
	"slices"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type testReader struct {
	records []storage.Record
	index   int
	closed  bool
}

func (r *testReader) Next() (storage.Record, error) {
	if r.index == len(r.records) {
		return nil, io.EOF
	}
	record := r.records[r.index]
	r.index++
	return record, nil
}

func (r *testReader) Close() error {
	if !r.closed {
		for _, record := range r.records {
			record.Release()
		}
		r.closed = true
	}
	return nil
}

type testWriter struct {
	values  []int64
	batches int
	onClose func()
}

func (w *testWriter) Write(record storage.Record) error {
	w.batches++
	column := record.Column(100).(*array.Int64)
	for i := 0; i < column.Len(); i++ {
		w.values = append(w.values, column.Value(i))
	}
	return nil
}

func (w *testWriter) GetWrittenUncompressed() uint64 { return uint64(len(w.values) * 8) }

func (w *testWriter) Close() error {
	if w.onClose != nil {
		w.onClose()
	}
	return nil
}

func testSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
		FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true,
	}}}
}

func testRecord(values ...int64) storage.Record {
	builder := array.NewInt64Builder(memory.DefaultAllocator)
	builder.AppendValues(values, nil)
	column := builder.NewArray()
	builder.Release()
	record := array.NewRecord(arrow.NewSchema([]arrow.Field{{Name: "100", Type: arrow.PrimitiveTypes.Int64}}, nil),
		[]arrow.Array{column}, int64(len(values)))
	column.Release()
	return storage.NewSimpleArrowRecord(record, map[int64]int{100: 0})
}

func sourceFromValues(id string, values ...int64) Source {
	return Source{ID: id, Rows: int64(len(values)), Open: func(context.Context) (storage.RecordReader, error) {
		return &testReader{records: []storage.Record{testRecord(values...)}}, nil
	}}
}

func TestMergeExecutorRejectsInvalidFanIn(t *testing.T) {
	executor := &MergeExecutor{FanIn: 1, BatchSize: 1, Schema: testSchema(), Intermediate: func(context.Context, int, int, int) (storage.RecordWriter, func(int64) (Source, error), error) {
		return &testWriter{}, func(int64) (Source, error) { return Source{}, nil }, nil
	}}
	_, err := executor.Execute(context.Background(), nil, func(context.Context) (storage.RecordWriter, error) {
		return &testWriter{}, nil
	})
	require.Error(t, err)
	require.True(t, errors.Is(err, merr.ErrImportSysFailed))
}

func TestMergeExecutorDoesNotCreateWriterForZeroRows(t *testing.T) {
	executor := &MergeExecutor{
		FanIn:      2,
		BatchSize:  1024,
		Schema:     testSchema(),
		SortFields: []int64{100},
		Predicate:  func(storage.Record, int, int) bool { return false },
	}
	created := false
	rows, err := executor.Execute(context.Background(), []Source{sourceFromValues("a", 1, 2)}, func(context.Context) (storage.RecordWriter, error) {
		created = true
		return &testWriter{}, nil
	})
	require.NoError(t, err)
	require.Zero(t, rows)
	require.False(t, created)
}

func TestMergeExecutorClosesInputsBeforeWriter(t *testing.T) {
	reader := &testReader{records: []storage.Record{testRecord(1, 2)}}
	input := Source{ID: "a", Rows: 2, Open: func(context.Context) (storage.RecordReader, error) {
		return reader, nil
	}}
	executor := &MergeExecutor{FanIn: 2, BatchSize: 1024, Schema: testSchema(), SortFields: []int64{100}}
	closed := false
	_, err := executor.Execute(t.Context(), []Source{input}, func(context.Context) (storage.RecordWriter, error) {
		return &testWriter{onClose: func() {
			require.True(t, reader.closed)
			closed = true
		}}, nil
	})
	require.NoError(t, err)
	require.True(t, closed)
}

// TestMergeExecutorHierarchicalFanInBoundaries exercises the hierarchical
// merge round counts from the design doc (§24.4): inputs 16/17/255/256/257
// with fan-in 16. Each round must preserve the total row count and keep the
// per-group fan-in within the configured limit.
func TestMergeExecutorHierarchicalFanInBoundaries(t *testing.T) {
	for _, numInputs := range []int{16, 17, 255, 256, 257} {
		t.Run(fmt.Sprintf("inputs_%d", numInputs), func(t *testing.T) {
			inputs := make([]Source, 0, numInputs)
			expected := make([]int64, 0, numInputs)
			for i := 0; i < numInputs; i++ {
				values := []int64{int64(i) * 100, int64(i)*100 + 1}
				inputs = append(inputs, sourceFromValues(fmt.Sprintf("s%d", i), values...))
				expected = append(expected, values...)
			}
			slices.Sort(expected)

			intermediateWriters := make(map[string][]int64)
			executor := &MergeExecutor{
				FanIn:      16,
				BatchSize:  1024,
				Schema:     testSchema(),
				SortFields: []int64{100},
				Intermediate: func(_ context.Context, round, group, nextReaders int) (storage.RecordWriter, func(int64) (Source, error), error) {
					if round == 0 {
						require.Equal(t, min(16, (numInputs+15)/16), nextReaders)
					} else {
						require.Equal(t, 2, nextReaders)
					}
					writer := &testWriter{}
					return writer, func(rows int64) (Source, error) {
						key := fmt.Sprintf("r%d-g%d", round, group)
						intermediateWriters[key] = append([]int64(nil), writer.values...)
						require.Equal(t, rows, int64(len(writer.values)))
						return sourceFromValues(key, writer.values...), nil
					}, nil
				},
			}
			finalWriter := &testWriter{}
			rows, err := executor.Execute(context.Background(), inputs, func(context.Context) (storage.RecordWriter, error) {
				return finalWriter, nil
			})
			require.NoError(t, err)
			require.Equal(t, int64(2*numInputs), rows)
			require.Equal(t, expected, finalWriter.values)
		})
	}
}

func TestMergeIntermediateUsesWriteBudget(t *testing.T) {
	intermediate := &testWriter{}
	executor := &MergeExecutor{
		FanIn: 2, BatchSize: 1024,
		Schema: testSchema(), SortFields: []int64{100},
		Intermediate: func(context.Context, int, int, int) (storage.RecordWriter, func(int64) (Source, error), error) {
			return intermediate, func(int64) (Source, error) {
				return sourceFromValues("merged", intermediate.values...), nil
			}, nil
		},
	}
	_, err := executor.mergeIntermediate(t.Context(), 0, 0, 2, []Source{sourceFromValues("a", 1, 3), sourceFromValues("b", 2, 4)})
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2, 3, 4}, intermediate.values)
	require.Equal(t, 1, intermediate.batches)
}
