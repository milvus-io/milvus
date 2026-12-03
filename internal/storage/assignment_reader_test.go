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
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet/file"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func assignmentTestFile(t *testing.T, schema *arrow.Schema, batches ...arrow.Record) (string, *indexpb.StorageConfig) {
	t.Helper()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	path := filepath.Join(config.RootPath, "assignments.parquet")
	columns := make([]int, schema.NumFields())
	for i := range columns {
		columns[i] = i
	}
	writer, err := packed.NewPackedWriter([]string{path}, schema, 1, 0, []storagecommon.ColumnGroup{{Columns: columns}}, config, nil)
	require.NoError(t, err)
	defer writer.Close()
	for _, batch := range batches {
		require.NoError(t, writer.WriteRecordBatch(batch))
	}
	require.NoError(t, writer.Close())
	return path, config
}

func assignmentTestBatch(t *testing.T, start, rows int) arrow.Record {
	t.Helper()
	builder := array.NewRecordBuilder(memory.DefaultAllocator, AssignmentSchema())
	defer builder.Release()
	for i := start; i < start+rows; i++ {
		builder.Field(0).(*array.Uint32Builder).Append(uint32(i))
		builder.Field(1).(*array.Float32Builder).Append(float32(i) + 0.5)
	}
	record := builder.NewRecord()
	t.Cleanup(record.Release)
	return record
}

func TestAssignmentReaderContinuousRows(t *testing.T) {
	// Storage coalesces small writes into 1 MiB row groups, regardless of
	// the outer writer buffer. Verify the physical footer rather than assume
	// that separate writes create separate groups.
	const rowsPerGroup = 1 << 17
	path, config := assignmentTestFile(t, AssignmentSchema(), assignmentTestBatch(t, 0, rowsPerGroup), assignmentTestBatch(t, rowsPerGroup, rowsPerGroup), assignmentTestBatch(t, 2*rowsPerGroup, 7))
	parquetFile, err := file.OpenParquetFile(path, false)
	require.NoError(t, err)
	require.Equal(t, 3, parquetFile.NumRowGroups())
	require.NoError(t, parquetFile.Close())

	reader, err := NewAssignmentReader(path, 8, config)
	require.NoError(t, err)
	defer reader.Close()
	var consumed uint32
	var first []uint32
	// Neither these ranges nor the tiny read buffer align with stored groups.
	for _, count := range []int{0, rowsPerGroup - 1, 3, rowsPerGroup + 5} {
		offsets, distances, err := reader.Read(context.Background(), count)
		require.NoError(t, err)
		require.Len(t, offsets, count)
		require.Len(t, distances, count)
		expectedOffsets := make([]uint32, count)
		expectedDistances := make([]float32, count)
		for i := range expectedOffsets {
			expectedOffsets[i] = consumed
			expectedDistances[i] = float32(consumed) + 0.5
			consumed++
		}
		require.Equal(t, expectedOffsets, offsets)
		require.Equal(t, expectedDistances, distances)
		if count > 0 && first == nil {
			first = offsets
		}
	}
	require.Equal(t, uint32(2*rowsPerGroup+7), consumed)
	require.NoError(t, reader.Finish(context.Background()))
	require.NoError(t, reader.Close())
	require.NoError(t, reader.Close())
	require.Equal(t, []uint32{0, 1, 2}, first[:3])
	_, _, err = reader.Read(context.Background(), 1)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestAssignmentReaderCoverage(t *testing.T) {
	const rowsPerGroup = 1 << 17
	path, config := assignmentTestFile(t, AssignmentSchema(), assignmentTestBatch(t, 0, rowsPerGroup), assignmentTestBatch(t, rowsPerGroup, 2))
	for _, tc := range []struct {
		name  string
		rows  int
		short bool
	}{
		{"short file", rowsPerGroup + 3, true}, {"trailing row group", rowsPerGroup, false}, {"trailing row", rowsPerGroup + 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader, err := NewAssignmentReader(path, 8, config)
			require.NoError(t, err)
			defer reader.Close()
			_, _, err = reader.Read(context.Background(), tc.rows)
			if tc.short {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				return
			}
			require.NoError(t, err)
			require.ErrorIs(t, reader.Finish(context.Background()), merr.ErrDataIntegrity)
		})
	}
	t.Run("empty segment", func(t *testing.T) {
		reader, err := NewAssignmentReader("", 8, config)
		require.NoError(t, err)
		defer reader.Close()
		require.NoError(t, reader.Finish(context.Background()))
		_, _, err = reader.Read(context.Background(), 1)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	})
	t.Run("canceled", func(t *testing.T) {
		reader, err := NewAssignmentReader(path, 8, config)
		require.NoError(t, err)
		defer reader.Close()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _, err = reader.Read(ctx, 1)
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, reader.Finish(ctx), context.Canceled)
	})
}

func TestAssignmentReaderRejectsMalformedFiles(t *testing.T) {
	for _, kind := range []string{"truncated", "not parquet", "missing", "wrong type", "null value"} {
		t.Run(kind, func(t *testing.T) {
			schema := AssignmentSchema()
			var rec arrow.Record
			switch kind {
			case "wrong type":
				fields := schema.Fields()
				fields[0].Type = arrow.PrimitiveTypes.Int64
				schema = arrow.NewSchema(fields, nil)
				builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
				builder.Field(0).(*array.Int64Builder).Append(0)
				builder.Field(1).(*array.Float32Builder).Append(1)
				rec = builder.NewRecord()
				builder.Release()
				defer rec.Release()
			case "null value":
				fields := schema.Fields()
				fields[1].Nullable = true
				schema = arrow.NewSchema(fields, nil)
				builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
				builder.Field(0).(*array.Uint32Builder).Append(0)
				builder.Field(1).AppendNull()
				rec = builder.NewRecord()
				builder.Release()
				defer rec.Release()
			default:
				rec = assignmentTestBatch(t, 0, 2)
			}
			path, config := assignmentTestFile(t, schema, rec)
			switch kind {
			case "truncated":
				info, err := os.Stat(path)
				require.NoError(t, err)
				require.NoError(t, os.Truncate(path, info.Size()-8))
			case "not parquet":
				require.NoError(t, os.WriteFile(path, []byte("broken assignment"), 0o600))
			case "missing":
				require.NoError(t, os.Remove(path))
			}
			reader, err := NewAssignmentReader(path, 8, config)
			if err == nil {
				defer reader.Close()
				_, _, err = reader.Read(context.Background(), 1)
			}
			require.Error(t, err)
			require.NotEqual(t, merr.InputError, merr.GetErrorType(err))
		})
	}
}
