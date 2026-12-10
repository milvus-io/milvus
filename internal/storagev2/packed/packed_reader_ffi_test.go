package packed

import (
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"syscall"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/cdata"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/rand"

	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestPackedFFIReader(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	dir := t.TempDir()
	t.Log("Case temp dir: ", dir)
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)

	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.LocalStorageCfg.Path.Key)
	})

	const (
		numRows = 1000
		dim     = 128
	)

	// Create schema: int64 primary key + 128-dim float vector
	schema := arrow.NewSchema([]arrow.Field{
		{
			Name:     "pk",
			Type:     arrow.PrimitiveTypes.Int64,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"100"}),
		},
		{
			Name:     "vector",
			Type:     &arrow.FixedSizeBinaryType{ByteWidth: dim * 4}, // float32 = 4 bytes
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"101"}),
		},
	}, nil)

	basePath := path.Join(dir, "packed_reader_test/1")
	version := int64(0)

	// Build record batch
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()

	pkBuilder := b.Field(0).(*array.Int64Builder)
	vectorBuilder := b.Field(1).(*array.FixedSizeBinaryBuilder)

	// Store expected values for verification
	expectedPks := make([]int64, numRows)
	expectedVectors := make([][]byte, numRows)

	for i := 0; i < numRows; i++ {
		// Append primary key
		expectedPks[i] = int64(i)
		pkBuilder.Append(expectedPks[i])

		// Generate random float vector and convert to bytes
		vectorBytes := make([]byte, dim*4)
		for j := 0; j < dim; j++ {
			floatVal := rand.Float32()
			bits := math.Float32bits(floatVal)
			common.Endian.PutUint32(vectorBytes[j*4:], bits)
		}
		expectedVectors[i] = vectorBytes
		vectorBuilder.Append(vectorBytes)
	}

	rec := b.NewRecord()
	defer rec.Release()

	require.Equal(t, int64(numRows), rec.NumRows())

	// Define column groups
	columnGroups := []storagecommon.ColumnGroup{
		{Columns: []int{0, 1}, GroupID: storagecommon.DefaultShortColumnGroupID},
	}

	storageConfig := &indexpb.StorageConfig{
		RootPath:    dir,
		StorageType: "local",
	}

	// Create FFI packed writer and write data
	pw, err := NewFFIPackedWriter(basePath, schema, columnGroups, storageConfig, nil)
	require.NoError(t, err)

	err = pw.WriteRecordBatch(rec)
	require.NoError(t, err)

	out, err := pw.Close()
	require.NoError(t, err)
	defer out.Destroy()

	manifest, err := CommitManifestUpdates(MarshalManifestPath(basePath, version), storageConfig,
		&ManifestUpdates{NewFiles: out})
	require.NoError(t, err)
	require.NotEmpty(t, manifest)

	t.Logf("Successfully wrote %d rows with %d-dim float vectors, manifest: %s", numRows, dim, manifest)

	// Create FFI packed reader
	neededColumns := []string{"pk", "vector"}
	reader, err := NewFFIPackedReader(manifest, schema, neededColumns, 8192, storageConfig, nil, ExternalReaderContext{})
	require.NoError(t, err)
	require.NotNil(t, reader)

	// Verify schema
	assert.Equal(t, schema, reader.Schema())

	// Read all records and verify data
	totalRowsRead := int64(0)
	for {
		record, err := reader.ReadNext()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		require.NotNil(t, record)

		// Verify column count
		assert.Equal(t, int64(2), record.NumCols())

		// Verify pk column
		pkCol := record.Column(0).(*array.Int64)
		for i := 0; i < pkCol.Len(); i++ {
			expectedIdx := int(totalRowsRead) + i
			assert.Equal(t, expectedPks[expectedIdx], pkCol.Value(i), fmt.Sprintf("pk mismatch at row %d", expectedIdx))
		}

		// Verify vector column
		vectorCol := record.Column(1).(*array.FixedSizeBinary)
		for i := 0; i < vectorCol.Len(); i++ {
			expectedIdx := int(totalRowsRead) + i
			assert.Equal(t, expectedVectors[expectedIdx], vectorCol.Value(i), fmt.Sprintf("vector mismatch at row %d", expectedIdx))
		}

		totalRowsRead += record.NumRows()
	}

	// Verify total rows read
	assert.Equal(t, int64(numRows), totalRowsRead)

	t.Logf("Successfully read %d rows", totalRowsRead)

	// Close reader
	err = reader.Close()
	require.NoError(t, err)
}

func TestPackedFFIReaderPartialColumns(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	dir := t.TempDir()
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)

	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.LocalStorageCfg.Path.Key)
	})

	const (
		numRows = 500
		dim     = 64
	)

	// Create schema with 3 columns
	schema := arrow.NewSchema([]arrow.Field{
		{
			Name:     "pk",
			Type:     arrow.PrimitiveTypes.Int64,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"100"}),
		},
		{
			Name:     "score",
			Type:     arrow.PrimitiveTypes.Float64,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"101"}),
		},
		{
			Name:     "vector",
			Type:     &arrow.FixedSizeBinaryType{ByteWidth: dim * 4},
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"102"}),
		},
	}, nil)

	basePath := path.Join(dir, "packed_reader_partial_test/1")
	version := int64(0)

	// Build record batch
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()

	pkBuilder := b.Field(0).(*array.Int64Builder)
	scoreBuilder := b.Field(1).(*array.Float64Builder)
	vectorBuilder := b.Field(2).(*array.FixedSizeBinaryBuilder)

	expectedPks := make([]int64, numRows)
	expectedScores := make([]float64, numRows)

	for i := 0; i < numRows; i++ {
		expectedPks[i] = int64(i)
		pkBuilder.Append(expectedPks[i])

		expectedScores[i] = rand.Float64() * 100
		scoreBuilder.Append(expectedScores[i])

		vectorBytes := make([]byte, dim*4)
		for j := 0; j < dim; j++ {
			floatVal := rand.Float32()
			bits := math.Float32bits(floatVal)
			common.Endian.PutUint32(vectorBytes[j*4:], bits)
		}
		vectorBuilder.Append(vectorBytes)
	}

	rec := b.NewRecord()
	defer rec.Release()

	// Define column groups
	columnGroups := []storagecommon.ColumnGroup{
		{Columns: []int{0, 1, 2}, GroupID: storagecommon.DefaultShortColumnGroupID},
	}

	// Create storage config
	storageConfig := &indexpb.StorageConfig{
		RootPath:    dir,
		StorageType: "local",
	}

	// Write data
	pw, err := NewFFIPackedWriter(basePath, schema, columnGroups, storageConfig, nil)
	require.NoError(t, err)

	err = pw.WriteRecordBatch(rec)
	require.NoError(t, err)

	out, err := pw.Close()
	require.NoError(t, err)
	defer out.Destroy()

	manifest, err := CommitManifestUpdates(MarshalManifestPath(basePath, version), storageConfig,
		&ManifestUpdates{NewFiles: out})
	require.NoError(t, err)

	// Read only pk and score columns (skip vector)
	neededColumns := []string{"pk", "score"}
	partialSchema := arrow.NewSchema([]arrow.Field{
		schema.Field(0),
		schema.Field(1),
	}, nil)

	reader, err := NewFFIPackedReader(manifest, partialSchema, neededColumns, 8192, storageConfig, nil, ExternalReaderContext{})
	require.NoError(t, err)
	require.NotNil(t, reader)

	totalRowsRead := int64(0)
	for {
		record, err := reader.ReadNext()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)

		// Verify only 2 columns are returned
		assert.Equal(t, int64(2), record.NumCols())

		// Verify pk column
		pkCol := record.Column(0).(*array.Int64)
		for i := 0; i < pkCol.Len(); i++ {
			expectedIdx := int(totalRowsRead) + i
			assert.Equal(t, expectedPks[expectedIdx], pkCol.Value(i))
		}

		// Verify score column
		scoreCol := record.Column(1).(*array.Float64)
		for i := 0; i < scoreCol.Len(); i++ {
			expectedIdx := int(totalRowsRead) + i
			assert.Equal(t, expectedScores[expectedIdx], scoreCol.Value(i))
		}

		totalRowsRead += record.NumRows()
	}

	assert.Equal(t, int64(numRows), totalRowsRead)
	t.Logf("Successfully read %d rows with partial columns", totalRowsRead)

	err = reader.Close()
	require.NoError(t, err)
}

func TestPackedFFIReaderMultipleBatches(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	dir := t.TempDir()
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)

	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.LocalStorageCfg.Path.Key)
	})

	const (
		numRows   = 500
		dim       = 64
		numWrites = 3
	)

	schema := arrow.NewSchema([]arrow.Field{
		{
			Name:     "pk",
			Type:     arrow.PrimitiveTypes.Int64,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"100"}),
		},
		{
			Name:     "vector",
			Type:     &arrow.FixedSizeBinaryType{ByteWidth: dim * 4},
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"101"}),
		},
	}, nil)

	basePath := path.Join(dir, "packed_reader_multi_batch_test/1")

	columnGroups := []storagecommon.ColumnGroup{
		{Columns: []int{0, 1}, GroupID: storagecommon.DefaultShortColumnGroupID},
	}

	manifest := MarshalManifestPath(basePath, ManifestEarliest)
	totalWrittenRows := 0

	storageConfig := &indexpb.StorageConfig{
		RootPath:    dir,
		StorageType: "local",
	}

	// Write multiple batches
	for batch := 0; batch < numWrites; batch++ {
		b := array.NewRecordBuilder(memory.DefaultAllocator, schema)

		pkBuilder := b.Field(0).(*array.Int64Builder)
		vectorBuilder := b.Field(1).(*array.FixedSizeBinaryBuilder)

		for i := 0; i < numRows; i++ {
			pkBuilder.Append(int64(totalWrittenRows + i))

			vectorBytes := make([]byte, dim*4)
			for j := 0; j < dim; j++ {
				floatVal := rand.Float32()
				bits := math.Float32bits(floatVal)
				common.Endian.PutUint32(vectorBytes[j*4:], bits)
			}
			vectorBuilder.Append(vectorBytes)
		}

		rec := b.NewRecord()

		pw, err := NewFFIPackedWriter(basePath, schema, columnGroups, storageConfig, nil)
		require.NoError(t, err)

		err = pw.WriteRecordBatch(rec)
		require.NoError(t, err)

		out, err := pw.Close()
		require.NoError(t, err)

		manifest, err = CommitManifestUpdates(manifest, storageConfig, &ManifestUpdates{NewFiles: out})
		out.Destroy()
		require.NoError(t, err)

		totalWrittenRows += numRows

		b.Release()
		rec.Release()
	}

	// Read all data using the same storageConfig

	neededColumns := []string{"pk", "vector"}
	reader, err := NewFFIPackedReader(manifest, schema, neededColumns, 8192, storageConfig, nil, ExternalReaderContext{})
	require.NoError(t, err)

	totalRowsRead := int64(0)
	for {
		record, err := reader.ReadNext()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		totalRowsRead += record.NumRows()
	}

	assert.Equal(t, int64(totalWrittenRows), totalRowsRead)
	t.Logf("Successfully read %d rows from %d batches", totalRowsRead, numWrites)

	err = reader.Close()
	require.NoError(t, err)
}

func TestPackedFFIReaderMilvusTableFieldMapping(t *testing.T) {
	paramtable.Init()
	dir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "101", Type: arrow.PrimitiveTypes.Int64},
		{Name: "103", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	builder.Field(0).(*array.Int64Builder).AppendValues([]int64{11, 12}, nil)
	builder.Field(1).(*array.Int64Builder).AppendValues([]int64{31, 32}, nil)
	record := builder.NewRecord()
	defer record.Release()
	base := path.Join(dir, "source")
	writer, err := NewFFIPackedWriter(base, schema, []storagecommon.ColumnGroup{{Columns: []int{0, 1}}}, config, nil)
	require.NoError(t, err)
	require.NoError(t, writer.WriteRecordBatch(record))
	files, err := writer.Close()
	require.NoError(t, err)
	defer files.Destroy()
	source, err := CommitManifestUpdates(MarshalManifestPath(base, ManifestEarliest), config, &ManifestUpdates{NewFiles: files})
	require.NoError(t, err)
	groups, err := readManifestColumnGroupEntries(source, config, []string{"101", "103"})
	require.NoError(t, err)
	for i := range groups {
		for j := range groups[i].Files {
			groups[i].Files[j].Properties = map[string]string{
				"milvus_table.field_id_mapping": `{"101":"103","103":"101"}`,
			}
		}
	}
	target, err := CommitManifestUpdates(MarshalManifestPath(path.Join(dir, "target"), ManifestEarliest), config,
		&ManifestUpdates{ColumnGroups: groups})
	require.NoError(t, err)
	reader, err := NewFFIPackedReader(target, schema, []string{"101", "103"}, 8192, config, nil, ExternalReaderContext{})
	require.NoError(t, err)
	defer reader.Close()
	got, err := reader.ReadNext()
	require.NoError(t, err)
	require.Equal(t, []int64{31, 32}, got.Column(0).(*array.Int64).Int64Values())
	require.Equal(t, []int64{11, 12}, got.Column(1).(*array.Int64).Int64Values())

	// Partial read with a full Arrow schema containing an unmapped field whose
	// target name collides with the mapped physical column name ("103").
	partialGroups := make([]ColumnGroupEntry, len(groups))
	for i, group := range groups {
		files := make([]ColumnGroupFileEntry, len(group.Files))
		for j, file := range group.Files {
			file.Properties = map[string]string{
				"milvus_table.field_id_mapping": `{"101":"103"}`,
			}
			files[j] = file
		}
		partialGroups[i] = ColumnGroupEntry{
			Columns: []string{"103"},
			Format:  group.Format,
			Files:   files,
		}
	}
	partialTarget, err := CommitManifestUpdates(MarshalManifestPath(path.Join(dir, "partial_target"), ManifestEarliest), config,
		&ManifestUpdates{ColumnGroups: partialGroups})
	require.NoError(t, err)
	collidingSchema := arrow.NewSchema([]arrow.Field{
		{Name: "101", Type: arrow.PrimitiveTypes.Int64, Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"101"})},
		{Name: "103", Type: arrow.BinaryTypes.String, Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"103"})},
	}, nil)
	partialReader, err := NewFFIPackedReader(partialTarget, collidingSchema, []string{"101"}, 8192, config, nil, ExternalReaderContext{})
	require.NoError(t, err)
	defer partialReader.Close()
	partialBatch, err := partialReader.ReadNext()
	require.NoError(t, err)
	require.Equal(t, []int64{31, 32}, partialBatch.Column(0).(*array.Int64).Int64Values())

	// Close before EOF. The stream drops its own reference while a retained
	// record remains usable by a consumer, and a second close is harmless.
	partialBatch.Retain()
	defer partialBatch.Release()
	stream := partialReader.recordReader
	require.NoError(t, partialReader.Close())
	require.Nil(t, stream.current)
	require.Nil(t, stream.stream)
	require.NoError(t, partialReader.Close())
	require.Equal(t, []int64{31, 32}, partialBatch.Column(0).(*array.Int64).Int64Values())
	_, err = partialReader.ReadNext()
	require.ErrorIs(t, err, io.EOF)

	// Non-canonical and unmapped target column names must be rejected.
	_, err = NewFFIPackedReader(partialTarget, collidingSchema, []string{"0101"}, 8192, config, nil, ExternalReaderContext{})
	require.Error(t, err)
	_, err = NewFFIPackedReader(partialTarget, collidingSchema, []string{"999"}, 8192, config, nil, ExternalReaderContext{})
	require.Error(t, err)

	for i := range groups {
		for j := range groups[i].Files {
			groups[i].Files[j].Properties["milvus_table.field_id_mapping"] = `{"101":"103","101":"101"}`
		}
	}
	corrupt, err := CommitManifestUpdates(MarshalManifestPath(path.Join(dir, "corrupt"), ManifestEarliest), config,
		&ManifestUpdates{ColumnGroups: groups})
	require.NoError(t, err)
	_, err = NewFFIPackedReader(corrupt, schema, []string{"101", "103"}, 8192, config, nil, ExternalReaderContext{})
	require.Error(t, err)
}

// TestFindFragmentColumns checks that a file reports which of the wanted
// columns it has, including one it lacks, which a reader refuses to open.
func TestFindFragmentColumns(t *testing.T) {
	paramtable.Init()
	dir := t.TempDir()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "$meta", Type: arrow.BinaryTypes.String},
		{Name: "unused", Type: arrow.PrimitiveTypes.Int32},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	b.Field(0).(*array.Int64Builder).Append(1)
	b.Field(1).(*array.StringBuilder).Append("{}")
	b.Field(2).(*array.Int32Builder).Append(1)
	rec := b.NewRecord()
	defer rec.Release()
	file, err := os.Create(path.Join(dir, "a.parquet"))
	require.NoError(t, err)
	writer, err := pqarrow.NewFileWriter(schema, file, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(rec))
	require.NoError(t, writer.Close())

	storageConfig := &indexpb.StorageConfig{RootPath: dir, StorageType: "local"}
	fragment := Fragment{FilePath: file.Name(), EndRow: 1, RowCount: 1}
	find := func(fragment Fragment, columns ...string) (typeutil.Set[string], error) {
		return FindFragmentColumns(context.Background(), columns, "parquet", fragment, storageConfig, ExternalSpecContext{})
	}

	found, err := find(fragment, "id", "tag", "$meta")
	require.NoError(t, err)
	assert.Equal(t, typeutil.NewSet("id", "$meta"), found)

	found, err = find(fragment)
	require.NoError(t, err)
	assert.Empty(t, found)

	_, err = find(Fragment{FilePath: path.Join(dir, "missing.parquet"), EndRow: 1, RowCount: 1}, "id")
	assert.ErrorContains(t, err, "missing.parquet")
}

// TestStreamErr checks which errors of a stream mean that the storage failed.
func TestStreamErr(t *testing.T) {
	for text, transient := range map[string]bool{
		"IOError: Failed to read Lance row range: read. Detail: StorageTransientThrottling: read": true,
		"IOError: Failed to read Lance row range: read. Detail: AwsErrorNonRetryable: " +
			"AWS Error INTERNAL_FAILURE during GetObject operation: socket connection refused.": true,
		"IOError: Failed to read Lance row range: read. Detail: AwsErrorNotFound: read": false,
		"IOError: Failed to read Lance row range: Not supported: compression 9":         false,
		"Invalid: Failed to read Lance row range: Lance panicked: index out of bounds":  false,
	} {
		err := streamErr(syscall.EIO, text)
		assert.ErrorContains(t, err, text)
		assert.ErrorIs(t, err, syscall.EIO)
		assert.Equal(t, transient, errors.Is(err, ErrLoonTransient), text)
	}
}

// TestImportArrowSchemaPanics checks that a type that Arrow Go cannot build, such as a
// fixed-size list of size 0, is an error: no test can build one in Go either.
func TestImportArrowSchemaPanics(t *testing.T) {
	defer mockey.Mock(cdata.ImportCArrowSchema).To(func(*cdata.CArrowSchema) (*arrow.Schema, error) {
		return arrow.NewSchema([]arrow.Field{{Name: "a", Type: arrow.FixedSizeListOf(0, arrow.PrimitiveTypes.Int32)}}, nil), nil
	}).Build().UnPatch()
	schema, err := importArrowSchema(nil)
	assert.Nil(t, schema)
	assert.ErrorIs(t, err, merr.ErrStorage)
	assert.ErrorContains(t, err, "invalid size")
}
