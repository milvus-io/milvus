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

package lance

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"syscall"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	importcommon "github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const testDim = 4

func testSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "flag", DataType: schemapb.DataType_Bool},
			{FieldID: 102, Name: "score", DataType: schemapb.DataType_Float, Nullable: true},
			{
				FieldID: 103, Name: "title", DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "8"}},
			},
			{
				FieldID: 104, Name: "vec", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
			},
		},
	}
}

// allColumns is a dataset with a column for every field of schema.
func allColumns(schema *schemapb.CollectionSchema) typeutil.Set[string] {
	return typeutil.NewSet(columnNames(schema.GetFields())...)
}

func TestCheckSchema(t *testing.T) {
	assert.NoError(t, checkSchema(testSchema()))
	assert.Error(t, checkSchema(nil))

	withStruct := testSchema()
	withStruct.StructArrayFields = []*schemapb.StructArrayFieldSchema{{FieldID: 200, Name: "s"}}
	assert.ErrorIs(t, checkSchema(withStruct), merr.ErrImportFailed)
}

func TestReaderWithoutFragments(t *testing.T) {
	r := &reader{ctx: context.Background()}
	data, err := r.Read()
	assert.Nil(t, data)
	assert.ErrorIs(t, err, io.EOF)
	r.Close() // no inner reader: must not panic
}

// TestReadErr checks which errors of the stream let import V3 run the task again.
func TestReadErr(t *testing.T) {
	stream := func(errno syscall.Errno, text string) error {
		return merr.WrapErrStorage(fmt.Errorf("%w: %s", errno, text), "failed to read next record")
	}
	throttled := stream(syscall.EIO, "IOError: Failed to read Lance row range: read. Detail: StorageTransientThrottling: read")
	readNext := mockey.Mock((*packed.FFIPackedReader).ReadNext).Return(nil, throttled).Build()
	defer readNext.UnPatch()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
	}}
	_, err := (&reader{ctx: context.Background(), schema: schema, inner: &packed.FFIPackedReader{}}).Read()
	assert.ErrorContains(t, err, "failed to read next record")
	assert.False(t, importcommon.IsTerminalImportV3Err(err), "the storage is busy")

	refused := stream(syscall.EIO, "IOError: Failed to read Lance row range: read. Detail: AwsErrorNonRetryable: "+
		"AWS Error INTERNAL_FAILURE during GetObject operation: socket connection refused.")
	assert.False(t, importcommon.IsTerminalImportV3Err(readErr(refused)), "the storage is away")
	for _, err := range []error{
		stream(syscall.EIO, "IOError: Failed to read Lance row range: Not supported: compression 9"),
		stream(syscall.EIO, "IOError: Failed to read Lance row range: read. Detail: AwsErrorNotFound: read"),
		stream(syscall.EINVAL, "Invalid: Failed to read Lance row range: Lance panicked: index out of bounds"),
	} {
		assert.True(t, importcommon.IsTerminalImportV3Err(readErr(err)), "it would fail again: %v", err)
	}
}

func TestNewReaderRejectsUnsupportedSchema(t *testing.T) {
	schema := testSchema()
	schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{FieldID: 200, Name: "s"}}
	r, err := NewReader(context.Background(), nil, schema, 1, &internalpb.LanceImportSource{}, 1024, nil, nil)
	assert.ErrorIs(t, err, merr.ErrImportFailed)
	assert.Nil(t, r)
}

// mockColumns makes a dataset have the columns of testSchema.
func mockColumns(t *testing.T) {
	m := mockey.Mock((*packed.FFIPackedReader).Schema).Return(arrow.NewSchema(lanceColumns(), nil)).Build()
	t.Cleanup(func() { m.UnPatch() })
}

// TestNewReaderColumns checks which columns of a dataset are read, and that they are
// checked by the rules of a Parquet file.
func TestNewReaderColumns(t *testing.T) {
	newSchema := func(properties ...string) *schemapb.CollectionSchema {
		schema := testSchema()
		schema.Fields[0].AutoID = true
		schema.Fields = append(schema.Fields,
			&schemapb.FieldSchema{
				FieldID: 107, Name: "embedding", DataType: schemapb.DataType_FloatVector, IsFunctionOutput: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
			},
			&schemapb.FieldSchema{
				FieldID: 108, Name: "level", DataType: schemapb.DataType_Int32,
				DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 3}},
			},
			&schemapb.FieldSchema{FieldID: 110, Name: common.MetaFieldName, DataType: schemapb.DataType_JSON, IsDynamic: true},
		)
		schema.EnableDynamicField = true
		schema.Functions = []*schemapb.FunctionSchema{{
			Name: "embed", Type: schemapb.FunctionType_TextEmbedding,
			InputFieldNames: []string{"title"}, OutputFieldNames: []string{"embedding"}, OutputFieldIds: []int64{107},
		}}
		for _, key := range properties {
			schema.Properties = append(schema.Properties, &commonpb.KeyValuePair{Key: key, Value: "true"})
		}
		return schema
	}
	dataset := append(lanceColumns(),
		arrow.Field{Name: "embedding", Type: arrow.FixedSizeListOf(testDim, arrow.PrimitiveTypes.Float32)},
		arrow.Field{Name: "level", Type: arrow.PrimitiveTypes.Int16},
		arrow.Field{Name: common.MetaFieldName, Type: arrow.BinaryTypes.LargeString},
		arrow.Field{Name: "unused", Type: arrow.PrimitiveTypes.Date32})
	defer mockey.Mock(packed.ReadLanceFragments).Return([]packed.Fragment{{RowCount: 1}}, nil).Build().UnPatch()
	var columns []arrow.Field // the dataset has these columns
	defer mockey.Mock(packed.FindFragmentColumns).To(func(_ context.Context, names []string, _ string, _ packed.Fragment,
		_ *indexpb.StorageConfig, _ packed.ExternalSpecContext,
	) (typeutil.Set[string], error) {
		assert.NotContains(t, names, "unused", "only the columns of the collection matter")
		return typeutil.NewSet(lo.Map(columns, func(column arrow.Field, _ int) string { return column.Name })...), nil
	}).Build().UnPatch()
	var read []string
	defer mockey.Mock(packed.NewFFIPackedReaderWithFragments).To(func(names []string, _ string, _ []packed.Fragment,
		_ *arrow.Schema, _ []string, _ int64, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext,
		_ packed.ExternalSpecContext,
	) (*packed.FFIPackedReader, error) {
		read = names
		return &packed.FFIPackedReader{}, nil
	}).Build().UnPatch()
	defer mockey.Mock((*packed.FFIPackedReader).Schema).To(func(*packed.FFIPackedReader) *arrow.Schema {
		return arrow.NewSchema(lo.Filter(columns, func(column arrow.Field, _ int) bool { return lo.Contains(read, column.Name) }), nil)
	}).Build().UnPatch()
	closed := mockey.Mock((*packed.FFIPackedReader).Close).Return(nil).Build()
	defer closed.UnPatch()

	for _, tt := range []struct {
		name       string
		properties []string
		absent     []string // columns the dataset lacks
		want       []string // empty when the dataset is refused
		wantErr    string
	}{
		{
			name: "all", properties: []string{common.AllowInsertAutoIDKey, common.CollectionAllowInsertNonBM25FunctionOutputs},
			want: []string{"id", "flag", "score", "title", "vec", "embedding", "level", common.MetaFieldName},
		},
		{
			name: "only the required", absent: []string{"id", "score", "embedding", "level", common.MetaFieldName},
			want: []string{"flag", "title", "vec"},
		},
		{name: "a required one is absent", absent: []string{"id", "embedding", "title"}, wantErr: "field 'title' not in arrow schema"},
		{name: "generated key", absent: []string{"embedding"}, wantErr: "is auto-generated, no need to provide"},
		{name: "function output", absent: []string{"id"}, wantErr: "not allowed to provide data for function output"},
		{
			name: "none", absent: lo.Map(dataset, func(column arrow.Field, _ int) string { return column.Name }),
			wantErr: "no column of the collection",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			read = nil
			columns = lo.Filter(dataset, func(column arrow.Field, _ int) bool { return !lo.Contains(tt.absent, column.Name) })
			before := closed.Times()
			r, err := NewReader(context.Background(), nil, newSchema(tt.properties...), 1, &internalpb.LanceImportSource{RowEnd: 1}, 1024, nil, nil)
			if tt.wantErr != "" {
				assert.ErrorIs(t, err, merr.ErrImportFailed)
				assert.ErrorContains(t, err, tt.wantErr)
				assert.Equal(t, read != nil, closed.Times() > before, "a refused dataset is closed")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, read)
			assert.Equal(t, tt.want, columnNames(r.fields))
		})
	}
}

// TestNewReaderReadsItsRange checks that a reader reads the rows of its import file
// only, and refuses a dataset that was never split.
func TestNewReaderReadsItsRange(t *testing.T) {
	ctx := context.Background()
	mockColumns(t)
	_, err := NewReader(ctx, nil, testSchema(), 3, nil, 1024, nil, nil)
	assert.ErrorIs(t, err, merr.ErrServiceInternal)

	var want packed.RowRange
	read := mockey.Mock(packed.ReadLanceFragments).To(func(manifestPath string, r packed.RowRange, version uint64,
		_ *indexpb.StorageConfig,
	) ([]packed.Fragment, error) {
		assert.Equal(t, "manifest", manifestPath)
		assert.Equal(t, want, r)
		assert.EqualValues(t, 3, version)
		if r == (packed.RowRange{}) {
			return nil, nil
		}
		return []packed.Fragment{{StartRow: 1, EndRow: 3, RowCount: 2}}, nil
	}).Build()
	defer read.UnPatch()
	columns := mockey.Mock(packed.FindFragmentColumns).Return(allColumns(testSchema()), nil).Build()
	defer columns.UnPatch()
	open := mockey.Mock(packed.NewFFIPackedReaderWithFragments).To(func(_ []string, _ string, fragments []packed.Fragment,
		_ *arrow.Schema, _ []string, _ int64, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext,
		_ packed.ExternalSpecContext,
	) (*packed.FFIPackedReader, error) {
		assert.Equal(t, []packed.Fragment{{StartRow: 1, EndRow: 3, RowCount: 2}}, fragments)
		return &packed.FFIPackedReader{}, nil
	}).Build()
	defer open.UnPatch()

	want = packed.RowRange{Begin: 4, End: 6}
	r, err := NewReader(ctx, nil, testSchema(), 3,
		&internalpb.LanceImportSource{ExploreManifestPath: "manifest", RowBegin: 4, RowEnd: 6}, 1024, nil, nil)
	require.NoError(t, err)
	assert.EqualValues(t, 2, r.totalRows)
	assert.EqualValues(t, 2, r.openedRows)
	assert.NotNil(t, r.inner)

	// A version without rows.
	want = packed.RowRange{}
	r, err = NewReader(ctx, nil, testSchema(), 3, &internalpb.LanceImportSource{ExploreManifestPath: "manifest"}, 1024, nil, nil)
	require.NoError(t, err)
	defer r.Close()
	size, err := r.Size()
	require.NoError(t, err)
	assert.Zero(t, size)
	_, err = r.Read()
	assert.ErrorIs(t, err, io.EOF)
	assert.Equal(t, 1, open.Times())
}

// TestNewReaderOpen checks what happens before the native reader is opened: an
// external source has to answer, a sample needs only the first fragments, and which
// failures are final for import V3.
func TestNewReaderOpen(t *testing.T) {
	ctx := context.Background()
	mockColumns(t)
	defer mockey.Mock(packed.ReadLanceFragments).Return([]packed.Fragment{{RowCount: 1000}, {RowCount: 100}, {RowCount: 5000}}, nil).
		Build().UnPatch()
	var columnsErr error
	columns := mockey.Mock(packed.FindFragmentColumns).To(func(context.Context, []string, string, packed.Fragment,
		*indexpb.StorageConfig, packed.ExternalSpecContext,
	) (typeutil.Set[string], error) {
		return allColumns(testSchema()), columnsErr
	}).Build()
	defer columns.UnPatch()
	opened := 0
	defer mockey.Mock(packed.NewFFIPackedReaderWithFragments).To(func(_ []string, _ string, fragments []packed.Fragment,
		_ *arrow.Schema, _ []string, _ int64, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext,
		_ packed.ExternalSpecContext,
	) (*packed.FFIPackedReader, error) {
		opened = len(fragments)
		return &packed.FFIPackedReader{}, nil
	}).Build().UnPatch()
	source := &internalpb.LanceImportSource{DatasetPath: "data/ds.lance", ExploreManifestPath: "manifest", RowEnd: 6100}

	r, err := NewReader(ctx, nil, testSchema(), 3, source, 1024, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, 3, opened)
	assert.EqualValues(t, 6100, r.openedRows)
	r, err = newReader(ctx, nil, testSchema(), 3, source, sampleBytes, nil, nil, true)
	require.NoError(t, err)
	assert.Equal(t, 2, opened)
	assert.EqualValues(t, 1100, r.openedRows)
	assert.EqualValues(t, 6100, r.totalRows)

	external := &ExternalSource{Endpoint: "minio:9000", Bucket: "b", AccessKeyID: "ak", SecretAccessKey: "sk"}
	silent := mocks.NewChunkManager(t)
	silent.EXPECT().WalkWithPrefix(mock.Anything, "data/ds.lance/_versions/", false, mock.Anything).
		Return(merr.WrapErrServiceUnavailable("no answer"))
	calls := columns.Times()
	_, err = NewReader(ctx, silent, testSchema(), 3, source, 1024, nil, external)
	assert.ErrorIs(t, err, merr.ErrServiceUnavailable)
	assert.Equal(t, calls, columns.Times(), "milvus-storage must not wait for the source")

	for code, final := range map[int32]bool{2001: true, 2017: true, 2044: true, 2045: false} {
		columnsErr = merr.Wrap(merr.SegcoreError(code, "cannot open"), "find the columns")
		_, err = NewReader(ctx, nil, testSchema(), 3, source, 1024, nil, nil)
		assert.ErrorContains(t, err, "cannot open")
		assert.Equal(t, final, importcommon.IsTerminalImportV3Err(err), code)
	}
}

// TestReadCountsGeneratedFunctionOutputs checks that a batch also counts the
// function outputs Milvus generates after the read, as the other readers do,
// so an embedding function cannot make a batch far larger than bufferSize.
func TestReadCountsGeneratedFunctionOutputs(t *testing.T) {
	const rowsPerRecord = 10
	readNext := mockey.Mock((*packed.FFIPackedReader).ReadNext).To(
		func(*packed.FFIPackedReader) (arrow.Record, error) {
			b := array.NewRecordBuilder(memory.NewGoAllocator(), arrow.NewSchema([]arrow.Field{
				{Name: "id", Type: arrow.PrimitiveTypes.Int64},
				{Name: "text", Type: arrow.BinaryTypes.String},
			}, nil))
			defer b.Release()
			for i := range rowsPerRecord {
				b.Field(0).(*array.Int64Builder).Append(int64(i))
				b.Field(1).(*array.StringBuilder).Append("a")
			}
			return b.NewRecord(), nil
		}).Build()
	defer readNext.UnPatch()

	fields := []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
		{
			FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "8"}},
		},
	}
	withOutput := &schemapb.CollectionSchema{
		Fields: append(append([]*schemapb.FieldSchema{}, fields...), &schemapb.FieldSchema{
			FieldID: 102, Name: "embedding", DataType: schemapb.DataType_FloatVector, IsFunctionOutput: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "64"}},
		}),
		Functions: []*schemapb.FunctionSchema{{
			Name: "embed", Type: schemapb.FunctionType_TextEmbedding,
			InputFieldNames: []string{"text"}, InputFieldIds: []int64{101},
			OutputFieldNames: []string{"embedding"}, OutputFieldIds: []int64{102},
		}},
	}
	firstBatchRows := func(schema *schemapb.CollectionSchema) int {
		r := &reader{
			ctx: context.Background(), schema: schema, bufferSize: 1000, fields: fields,
			inner: &packed.FFIPackedReader{}, fileSize: atomic.NewInt64(0),
		}
		data, err := r.Read()
		require.NoError(t, err)
		assert.NotContains(t, data.Data, int64(102), "the output is generated after the read")
		return data.GetRowNum()
	}
	// About 25 bytes are read per row, so 1000 bytes take four records.
	assert.Equal(t, 4*rowsPerRecord, firstBatchRows(&schemapb.CollectionSchema{Fields: fields}))
	// The 64-dim embedding adds 256 bytes per row, so one record fills the batch.
	assert.Equal(t, rowsPerRecord, firstBatchRows(withOutput))
}

// TestReaderSizeSamplesFirstBatch checks that Size estimates the range from its
// row count and the first batch, and that Read then returns that batch instead of
// losing it.
func TestReaderSizeSamplesFirstBatch(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
	}}
	records := [][]int64{{1, 2}, {3, 4, 5}}
	readNext := mockey.Mock((*packed.FFIPackedReader).ReadNext).To(func(*packed.FFIPackedReader) (arrow.Record, error) {
		if len(records) == 0 {
			return nil, io.EOF
		}
		b := array.NewRecordBuilder(memory.NewGoAllocator(), arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		}, nil))
		defer b.Release()
		b.Field(0).(*array.Int64Builder).AppendValues(records[0], nil)
		records = records[1:]
		return b.NewRecord(), nil
	}).Build()
	defer readNext.UnPatch()

	// Every record fills the buffer.
	r := &reader{
		ctx: context.Background(), schema: schema, fields: schema.GetFields(), bufferSize: 1,
		inner: &packed.FFIPackedReader{}, totalRows: 5, openedRows: 5, fileSize: atomic.NewInt64(0),
	}
	size, err := r.Size()
	require.NoError(t, err)
	assert.Len(t, records, 1, "one batch is enough")

	for i, want := range [][]int64{{1, 2}, {3, 4, 5}} {
		data, err := r.Read()
		require.NoError(t, err)
		assert.Equal(t, want, data.Data[100].GetDataRows())
		if i == 0 {
			assert.Equal(t, int64(math.Ceil(float64(data.GetMemorySize())/2*5)), size)
		}
	}
	_, err = r.Read()
	assert.Equal(t, io.EOF, err)

	// The dataset had one more row when it was split.
	r.openedRows++
	_, err = r.Read()
	assert.ErrorIs(t, err, merr.ErrImportFailed)
	assert.ErrorContains(t, err, "read 5 rows")

	empty := &reader{ctx: context.Background(), fileSize: atomic.NewInt64(0)}
	size, err = empty.Size()
	require.NoError(t, err)
	assert.Zero(t, size)
}

func TestExternalSpecContext(t *testing.T) {
	extfs, err := externalSpecContext(nil, "ds.lance", 3)
	require.NoError(t, err)
	assert.Empty(t, extfs.Source, "no external source: read through Milvus's storage")

	source := &ExternalSource{
		Endpoint: "minio.example.com:9000", Bucket: "lake", AccessKeyID: "ak", SecretAccessKey: "sk",
		Region: "us-west-2",
	}
	extfs, err = externalSpecContext(source, "/data/ds.lance", 3)
	require.NoError(t, err)
	assert.Equal(t, "minio://minio.example.com:9000/lake/data/ds.lance", extfs.Source, "plain HTTP uses the minio scheme")
	var spec struct {
		Format     string            `json:"format"`
		SnapshotID uint64            `json:"snapshot_id"`
		Extfs      map[string]string `json:"extfs"`
	}
	require.NoError(t, json.Unmarshal([]byte(extfs.Spec), &spec))
	assert.Equal(t, "lance-table", spec.Format)
	assert.Equal(t, uint64(3), spec.SnapshotID)
	assert.Equal(t, map[string]string{
		"cloud_provider": "minio", "access_key_id": "ak", "access_key_value": "sk",
		"use_ssl": "false", "use_virtual_host": "false", "region": "us-west-2",
	}, spec.Extfs)
	_, err = specutil.NormalizeExternalSpec(extfs.Spec)
	require.NoError(t, err, "the spec must pass external spec validation")

	source.UseSSL, source.Region = true, ""
	extfs, err = externalSpecContext(source, "ds.lance", 3)
	require.NoError(t, err)
	assert.Equal(t, "s3://minio.example.com:9000/lake/ds.lance", extfs.Source, "HTTPS uses the s3 scheme")
	require.NoError(t, json.Unmarshal([]byte(extfs.Spec), &spec))
	assert.Equal(t, "us-east-1", spec.Extfs["region"], "never left out")

	_, err = externalSpecContext(&ExternalSource{Bucket: "lake"}, "ds.lance", 3)
	assert.Error(t, err)
}
