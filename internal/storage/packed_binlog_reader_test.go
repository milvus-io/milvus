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
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// packedGroups writes column groups with real packed writers and reads them back.
// Field f holds 100*f+row, so a value from a wrong row or column stands out.
type packedGroups struct {
	dir    string
	config *indexpb.StorageConfig
	nextID int64
	step   int64
}

func newPackedGroups(t *testing.T) *packedGroups {
	dir := t.TempDir()
	params := paramtable.Get()
	oldType := params.CommonCfg.StorageType.SwapTempValue("local")
	oldPath := params.LocalStorageCfg.Path.SwapTempValue(dir)
	t.Cleanup(func() {
		params.CommonCfg.StorageType.SwapTempValue(oldType)
		params.LocalStorageCfg.Path.SwapTempValue(oldPath)
	})
	require.NoError(t, initcore.InitLocalArrowFileSystem(dir))
	return &packedGroups{dir: dir, config: &indexpb.StorageConfig{StorageType: "local", RootPath: dir}, step: 1}
}

// write makes one packed write per entry of sizes, starting at the given row, and
// returns one group per entry of columns. Fields named "old" hold negative values.
func (p *packedGroups) write(t *testing.T, row int64, sizes []int, columns ...[]*schemapb.FieldSchema) []*datapb.FieldBinlog {
	t.Helper()
	var groups []storagecommon.ColumnGroup
	var logs []*datapb.FieldBinlog
	var fields []*schemapb.FieldSchema
	for _, cols := range columns {
		group := storagecommon.ColumnGroup{GroupID: cols[0].FieldID}
		for _, field := range cols {
			group.Columns = append(group.Columns, len(fields))
			group.Fields = append(group.Fields, field.FieldID)
			fields = append(fields, field)
		}
		groups = append(groups, group)
		logs = append(logs, &datapb.FieldBinlog{FieldID: group.GroupID, ChildFields: group.Fields})
	}
	arrowSchema, err := ConvertToArrowSchema(&schemapb.CollectionSchema{Fields: fields}, true)
	require.NoError(t, err)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer builder.Release()
	for _, size := range sizes {
		paths := make([]string, len(groups))
		for i, group := range groups {
			p.nextID += p.step
			paths[i] = metautil.BuildInsertLogPath(p.dir, 1, 2, 3, group.GroupID, p.nextID)
			require.NoError(t, os.MkdirAll(filepath.Dir(paths[i]), 0o755))
			logs[i].Binlogs = append(logs[i].Binlogs, &datapb.Binlog{LogID: p.nextID, LogPath: paths[i], EntriesNum: int64(size)})
		}
		for range size {
			for i, field := range fields {
				value := field.FieldID*100 + row
				if field.Name == "old" {
					value = -row
				}
				builder.Field(i).(*array.Int64Builder).Append(value)
			}
			row++
		}
		writer, err := packed.NewPackedWriter(paths, arrowSchema, packed.DefaultWriteBufferSize,
			packed.DefaultMultiPartUploadSize, groups, p.config, nil)
		require.NoError(t, err)
		record := builder.NewRecord()
		err = writer.WriteRecordBatch(record)
		record.Release()
		require.NoError(t, writer.Close())
		require.NoError(t, err)
	}
	return logs
}

// read returns the values of every field, with nil for NULL.
func (p *packedGroups) read(t *testing.T, fields []*schemapb.FieldSchema, groups []*datapb.FieldBinlog, options ...RwOption) (map[int64][]any, error) {
	t.Helper()
	reader, err := NewBinlogRecordReader(t.Context(), groups, &schemapb.CollectionSchema{Fields: fields},
		append(options, WithVersion(StorageV2), WithStorageConfig(p.config))...)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	values := make(map[int64][]any)
	for {
		rec, err := reader.Next()
		if err == io.EOF {
			return values, nil
		}
		if err != nil {
			return nil, err
		}
		for _, field := range fields {
			col := rec.Column(field.FieldID).(*array.Int64)
			require.Equal(t, rec.Len(), col.Len())
			for i := range rec.Len() {
				var value any
				if col.IsValid(i) {
					value = col.Value(i)
				}
				values[field.FieldID] = append(values[field.FieldID], value)
			}
		}
	}
}

// check expects rows 1 to 6 in every field. It reads with fewer and with more
// workers than groups, and the metadata must not change.
func (p *packedGroups) check(t *testing.T, fields []*schemapb.FieldSchema, groups ...*datapb.FieldBinlog) {
	t.Helper()
	info := &datapb.SegmentInfo{Binlogs: groups}
	original := proto.Clone(info)
	want := make(map[int64][]any)
	for _, field := range fields {
		want[field.FieldID] = packedValues(field.FieldID, 1, 6)
	}
	for _, workers := range []int{0, 2, 8} {
		got, err := p.read(t, fields, info.Binlogs, WithParallelChunkRead(workers))
		require.NoError(t, err)
		require.Equal(t, want, got, "%d workers", workers)
		require.True(t, proto.Equal(original, info))
	}
}

func packedValues(fieldID, first, last int64) []any {
	var values []any
	for row := first; row <= last; row++ {
		values = append(values, fieldID*100+row)
	}
	return values
}

// pathsOnly drops ChildFields and all other metadata, as in a restored backup.
func pathsOnly(groups ...*datapb.FieldBinlog) []*datapb.FieldBinlog {
	var out []*datapb.FieldBinlog
	for _, group := range groups {
		paths := &datapb.FieldBinlog{FieldID: group.FieldID}
		for _, log := range group.Binlogs {
			paths.Binlogs = append(paths.Binlogs, &datapb.Binlog{LogPath: log.LogPath})
		}
		out = append(out, paths)
	}
	return out
}

func TestPackedBinlogReader(t *testing.T) {
	p := newPackedGroups(t)
	fields := []*schemapb.FieldSchema{
		{FieldID: 0, Name: "RowID", DataType: schemapb.DataType_Int64},
		{FieldID: 1, Name: "Timestamp", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
		{FieldID: 102, Name: "backfilled", DataType: schemapb.DataType_Int64},
	}
	keys, value, added := fields[:3:3], fields[3:4], fields[4:]

	pk := p.write(t, 1, []int{3, 3}, keys)[0]
	values := p.write(t, 1, []int{2, 2, 2}, value)[0]
	backfill := p.write(t, 1, []int{6}, added)[0]

	t.Run("one packed write", func(t *testing.T) {
		p.check(t, fields, p.write(t, 1, []int{3, 3}, keys, value, added)...)
	})

	t.Run("different file counts", func(t *testing.T) {
		// The groups are not in field order.
		p.check(t, fields, backfill, pk, values)
		p.check(t, fields, pathsOnly(pk, values, backfill)...)
	})

	t.Run("same file count with different rows", func(t *testing.T) {
		left := p.write(t, 1, []int{2, 4}, value)[0]
		right := p.write(t, 1, []int{4, 2}, added)[0]
		// DataCoord only estimates the rows of each backfilled file.
		for _, log := range slices.Concat(left.Binlogs, right.Binlogs) {
			log.EntriesNum = 3
		}
		p.check(t, fields, pk, left, right)
	})

	t.Run("files in recorded order", func(t *testing.T) {
		p.nextID, p.step = p.nextID+1000, -1
		reversed := p.write(t, 1, []int{3, 3}, keys, value, added)
		p.nextID, p.step = p.nextID+1000, 1
		p.check(t, fields, reversed...)
		p.check(t, fields, pk, reversed[1], backfill)
	})

	// The footer of each file describes both groups of its own write.
	pair := p.write(t, 1, []int{3, 3}, keys, value)
	t.Run("second group of a write replaced", func(t *testing.T) {
		p.check(t, fields, pair[0], values, backfill)
	})
	t.Run("first group of a write replaced", func(t *testing.T) {
		p.check(t, fields, pk, pair[1], backfill)
		p.check(t, value, pair[1])
	})
	t.Run("groups of two writes with the same layout", func(t *testing.T) {
		other := p.write(t, 1, []int{2, 2, 2}, keys, value)
		p.check(t, fields[:4], pair[0], other[1])
		p.check(t, fields[:4], other[0], pair[1])
	})

	t.Run("groups end at different rows", func(t *testing.T) {
		for i := range 2 {
			groups := []*datapb.FieldBinlog{proto.CloneOf(pk), proto.CloneOf(values), backfill}
			groups[i].Binlogs = groups[i].Binlogs[:1]
			for _, workers := range []int{0, 8} {
				_, err := p.read(t, fields, groups, WithParallelChunkRead(workers))
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
			}
		}
	})

	t.Run("field stored in two groups", func(t *testing.T) {
		old := &schemapb.FieldSchema{FieldID: 102, Name: "old", DataType: schemapb.DataType_Int64}
		base := p.write(t, 1, []int{3, 3}, append(keys, old))[0]
		p.check(t, fields, base, values, backfill)
		p.check(t, fields, pathsOnly(base, values, backfill)...)
		// DataCoord leaves the field in one group only, so the order does not matter.
		p.check(t, fields, backfill, pathsOnly(base)[0], values)
		stripped := proto.CloneOf(base)
		stripped.ChildFields = []int64{0, 1, 100}
		p.check(t, fields, backfill, stripped, values)
		p.check(t, fields, pathsOnly(backfill)[0], stripped, values)
	})

	t.Run("older file lacks a new field", func(t *testing.T) {
		first := p.write(t, 1, []int{3}, keys)[0]
		second := p.write(t, 4, []int{3}, fields[:4])[0]
		second.Binlogs = append(first.Binlogs, second.Binlogs...)
		want := map[int64][]any{
			0: packedValues(0, 1, 6), 1: packedValues(1, 1, 6), 100: packedValues(100, 1, 6), 102: packedValues(102, 1, 6),
			101: append([]any{nil, nil, nil}, packedValues(101, 4, 6)...),
		}
		for _, groups := range [][]*datapb.FieldBinlog{{second, backfill}, pathsOnly(second, backfill)} {
			for _, workers := range []int{0, 8} {
				got, err := p.read(t, fields, groups, WithParallelChunkRead(workers))
				require.NoError(t, err)
				require.Equal(t, want, got)
			}
		}
	})

	t.Run("narrow projection", func(t *testing.T) {
		missing := &datapb.FieldBinlog{
			FieldID: 101, ChildFields: []int64{101, 102},
			Binlogs: []*datapb.Binlog{{LogPath: filepath.Join(p.dir, "missing")}},
		}
		_, err := p.read(t, fields[:4], []*datapb.FieldBinlog{pk, missing})
		require.ErrorContains(t, err, "missing")
		// The missing group owns none of the fields that these reads request.
		p.check(t, keys, pk, missing)
		p.check(t, append(keys, added...), pk, missing, backfill)
	})

	t.Run("broken file is named", func(t *testing.T) {
		path := filepath.Join(p.dir, "broken")
		require.NoError(t, os.WriteFile(path, []byte("not a parquet file"), 0o600))
		broken := &datapb.FieldBinlog{
			FieldID: 101, ChildFields: []int64{101}, Binlogs: []*datapb.Binlog{{LogPath: path}, {LogPath: path}},
		}
		for _, workers := range []int{0, 2} {
			_, err := p.read(t, fields[:4], []*datapb.FieldBinlog{pk, broken}, WithParallelChunkRead(workers))
			require.ErrorContains(t, err, path)
		}
	})

	t.Run("no requested field is stored", func(t *testing.T) {
		absent := []*schemapb.FieldSchema{{FieldID: 200, Name: "absent", DataType: schemapb.DataType_Int64, Nullable: true}}
		for _, groups := range [][]*datapb.FieldBinlog{{pk, values}, pathsOnly(pk, values)} {
			_, err := p.read(t, absent, groups)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		}
	})
}

// The groups share the read buffer and the limit on open files. A group with most
// of the files can use the whole limit, and one with most of the data gets most of
// the buffer.
func TestPackedBinlogReaderSharesLimits(t *testing.T) {
	source := &indexcgopb.StoragePluginContext{EncryptionZoneId: 7}
	group := func(id int64, files int, size int64) *datapb.FieldBinlog {
		out := &datapb.FieldBinlog{FieldID: id, ChildFields: []int64{id}}
		for i := range files {
			out.Binlogs = append(out.Binlogs, &datapb.Binlog{LogPath: fmt.Sprintf("%d/%d", id, i), MemorySize: size})
		}
		return out
	}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64}, {FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
	}}
	for _, tc := range []struct {
		workers, open int
		bufferSize    int64
		backfilled    bool // the second group has no recorded size
		first, second int64
	}{
		{workers: 0, open: 1, bufferSize: 100, first: 10, second: 90},
		{workers: 3, open: 3, bufferSize: 100, first: 10, second: 30},
		{workers: 0, open: 1, bufferSize: 100, backfilled: true, first: 50, second: 50},
		{workers: 4, open: 4, bufferSize: 100, backfilled: true, first: 50, second: 12},
		{workers: 64, open: 10, bufferSize: 100, backfilled: true, first: 50, second: 5},
		{workers: 0, open: 1, bufferSize: 0, backfilled: true, first: packed.DefaultReadBufferSize / 2, second: packed.DefaultReadBufferSize / 2},
	} {
		groups := []*datapb.FieldBinlog{group(100, 1, 7), group(101, 9, 7), group(102, 1, 7)}
		if tc.backfilled {
			groups[1] = group(101, 9, 0)
		}
		var mu sync.Mutex
		var active, most int
		paths := make(map[string]int)
		openFile := mockey.Mock(packed.NewPackedColumnReader).To(
			func(path string, buffer int64, _ *indexpb.StorageConfig, plugin *indexcgopb.StoragePluginContext,
				options ...packed.ReaderOption,
			) (*packed.PackedReader, error) {
				assert.Same(t, source, plugin)
				assert.Equal(t, map[bool]int64{true: tc.first, false: tc.second}[path == "100/0"], buffer, path)
				assert.Equal(t, tc.workers > 1, len(options) > 0)
				mu.Lock()
				paths[path]++
				active++
				most = max(most, active)
				mu.Unlock()
				// Stay open until the limit is reached once.
				assert.Eventually(t, func() bool {
					mu.Lock()
					defer mu.Unlock()
					return most >= tc.open
				}, 10*time.Second, time.Millisecond)
				return &packed.PackedReader{}, nil // at EOF
			}).Build()
		closeFile := mockey.Mock((*packed.PackedReader).Close).To(func(*packed.PackedReader) error {
			mu.Lock()
			defer mu.Unlock()
			active--
			return nil
		}).Build()
		reader, err := NewBinlogRecordReader(t.Context(), groups, schema, WithVersion(StorageV2), WithPluginContext(source),
			WithStorageConfig(&indexpb.StorageConfig{}), WithBufferSize(tc.bufferSize), WithParallelChunkRead(tc.workers))
		if err == nil {
			_, err = reader.Next()
			assert.ErrorIs(t, err, io.EOF)
			err = reader.Close()
		}
		openFile.UnPatch()
		closeFile.UnPatch()
		require.NoError(t, err)
		require.Equal(t, tc.open, most, "%d workers", tc.workers)
		require.Zero(t, active)
		require.Len(t, paths, 10, "group 102 is not requested")
		for path, times := range paths {
			require.Equal(t, 1, times, path)
		}
	}
}

// The records come from a Go allocator here, which counts what is not released.
func TestPackedBinlogReaderReleasesRecords(t *testing.T) {
	original := memory.DefaultAllocator
	mem := memory.NewCheckedAllocator(original)
	memory.DefaultAllocator = mem
	defer func() { memory.DefaultAllocator = original }()

	// Field 102 is stored as text and requested as binary.
	files := func(rows int, files ...[]int64) RecordReader {
		return &IterativeRecordReader{iterate: func() (RecordReader, error) {
			if len(files) == 0 {
				return nil, io.EOF
			}
			var columns []arrow.Field
			index := make(map[FieldID]int)
			for i, id := range files[0] {
				columns = append(columns, arrow.Field{Name: strconv.FormatInt(id, 10), Type: arrow.BinaryTypes.String})
				index[id] = i
			}
			files = files[1:]
			builder := array.NewRecordBuilder(mem, arrow.NewSchema(columns, nil))
			defer builder.Release()
			for i := range columns {
				for range rows {
					builder.Field(i).(*array.StringBuilder).Append("x")
				}
			}
			return NewSingleRecordReader(NewSimpleArrowRecord(builder.NewRecord(), index)), nil
		}}
	}
	schema, err := ConvertToArrowSchema(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_VarChar}, {FieldID: 101, DataType: schemapb.DataType_VarChar}, {FieldID: 102, DataType: schemapb.DataType_JSON},
	}}, true)
	require.NoError(t, err)
	for _, records := range []int{1, 4} {
		// Field 101 is missing from the first file.
		reader := &packedBinlogReader{
			ctx: context.Background(), schema: schema, index: map[FieldID]int16{100: 0, 101: 1, 102: 2},
			streams: []*packedColumnStream{
				{columns: map[FieldID]int16{100: 0, 101: 1}, reader: files(3, []int64{100}, []int64{100, 101})},
				{columns: map[FieldID]int16{102: 2}, reader: files(2, []int64{102}, []int64{102}, []int64{102})},
			},
		}
		for range records {
			rec, err := reader.Next()
			require.NoError(t, err)
			require.Equal(t, []byte("x"), rec.Column(102).(*array.Binary).Value(0))
		}
		require.NoError(t, reader.Close())
		mem.AssertSize(t, 0)
	}
}

// The writer splits column groups by average value size. A batch that is a slice
// of a larger one must not count the bytes of the whole.
func TestColumnStatsOfSlicedColumn(t *testing.T) {
	builder := array.NewInt64Builder(memory.DefaultAllocator)
	defer builder.Release()
	builder.AppendValues(make([]int64, 1000), nil)
	column := builder.NewArray()
	defer column.Release()
	slice := array.NewSlice(column, 10, 20)
	defer slice.Release()
	record := &compositeRecord{index: map[FieldID]int16{100: 0}, recs: []arrow.Array{slice}}
	stats := (&packedBinlogRecordWriterBase{}).getColumnStatsFromRecord(record, []*schemapb.FieldSchema{{FieldID: 100}})
	require.EqualValues(t, 8, stats[100].AvgSize)
}
