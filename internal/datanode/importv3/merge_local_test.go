// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership. The ASF licenses this
// file to you under the Apache License, Version 2.0.

package importv3

import (
	"context"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestLocalFragmentWriterReaderRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "0_0.arrow")
	writer, err := newLocalFragmentWriter(path, testSchema(), 17)
	require.NoError(t, err)
	rec := testRecord(3, 1, 2)
	require.NoError(t, writer.Write(rec))
	rec.Release()
	require.Equal(t, int64(3), writer.GetWrittenRowNum())
	require.NoError(t, writer.Close())

	reader, err := newLocalFragmentReader(path, testSchema())
	require.NoError(t, err)
	defer reader.Close()
	got, err := reader.Next()
	require.NoError(t, err)
	column := got.Column(100).(*array.Int64)
	require.Equal(t, []int64{3, 1}, column.Int64Values())
	got, err = reader.Next()
	require.NoError(t, err)
	require.Equal(t, []int64{2}, got.Column(100).(*array.Int64).Int64Values())
	_, err = reader.Next()
	require.ErrorIs(t, err, io.EOF)
}

func TestLocalFragmentWriterVariableWidth(t *testing.T) {
	schema := importPlanTestSchema()
	path := filepath.Join(t.TempDir(), "variable.arrow")
	writer, err := newLocalFragmentWriter(path, schema, 64)
	require.NoError(t, err)
	notes := []string{"a", "b", strings.Repeat("x", 128), "c"}
	open := planFragmentSource(t, []int64{1, 2, 3, 4}, notes, schema)
	source, err := open()
	require.NoError(t, err)
	defer source.Close()
	record, err := source.Next()
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())
	reader, err := newLocalFragmentReader(path, schema)
	require.NoError(t, err)
	defer reader.Close()
	for _, want := range [][]string{notes[:2], notes[2:3], notes[3:]} {
		rec, err := reader.Next()
		require.NoError(t, err)
		col := rec.Column(101).(*array.String)
		require.Equal(t, len(want), col.Len())
		for i, value := range want {
			require.Equal(t, value, col.Value(i))
		}
	}
	_, err = reader.Next()
	require.ErrorIs(t, err, io.EOF)
}

// TestMergeExecutorLocalIntermediates runs the real intermediate factory so the
// hierarchical merge writes its intermediate products to local disk and reads
// them back, covering the D2 path end to end.
func TestMergeExecutorLocalIntermediates(t *testing.T) {
	paramtable.Init()
	pathKey := paramtable.Get().LocalStorageCfg.Path.Key
	paramtable.Get().Save(pathKey, t.TempDir())
	t.Cleanup(func() { paramtable.Get().Reset(pathKey) })

	inputs := []Source{
		sourceFromValues("a", 1, 4),
		sourceFromValues("b", 2, 5),
		sourceFromValues("c", 3, 6),
		sourceFromValues("d", 7, 8),
		sourceFromValues("e", 9, 10),
	}
	executor := &MergeExecutor{
		FanIn:        2,
		BatchSize:    1024,
		Schema:       testSchema(),
		SortFields:   []int64{100},
		Intermediate: newImportV3IntermediateFactory(&datapb.ImportTaskV3Request{JobId: 1, TaskId: 2, RunId: 3}, 0, testSchema(), taskcost.NewBudget(1024)),
	}
	finalWriter := &testWriter{}
	rows, err := executor.Execute(context.Background(), inputs, func(context.Context) (storage.RecordWriter, error) {
		return finalWriter, nil
	})
	require.NoError(t, err)
	require.Equal(t, int64(10), rows)
	require.Equal(t, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, finalWriter.values)
}
