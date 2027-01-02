// Copyright 2023 Zilliz
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package packed

import (
	"io"
	"path/filepath"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/suite"
	"golang.org/x/exp/rand"

	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPackedReadAndWrite(t *testing.T) {
	suite.Run(t, new(PackedTestSuite))
}

type PackedTestSuite struct {
	suite.Suite
	schema            *arrow.Schema
	rec               arrow.Record
	localDataRootPath string
}

func (suite *PackedTestSuite) SetupSuite() {
	paramtable.Init()
}

func (suite *PackedTestSuite) SetupTest() {
	initcore.InitLocalArrowFileSystem("/tmp")
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: false, Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"100"})},
		{Name: "b", Type: arrow.PrimitiveTypes.Int64, Nullable: false, Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"101"})},
		{Name: "c", Type: arrow.BinaryTypes.String, Nullable: false, Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"102"})},
	}, nil)
	suite.schema = schema

	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	for idx := range schema.Fields() {
		switch idx {
		case 0:
			b.Field(idx).(*array.Int32Builder).AppendValues(
				[]int32{int32(1), int32(2), int32(3)}, nil,
			)
		case 1:
			b.Field(idx).(*array.Int64Builder).AppendValues(
				[]int64{int64(4), int64(5), int64(6)}, nil,
			)
		case 2:
			b.Field(idx).(*array.StringBuilder).AppendValues(
				[]string{"a", "b", "c"}, nil,
			)
		}
	}
	rec := b.NewRecord()
	suite.rec = rec
}

func (suite *PackedTestSuite) TestPackedOneFile() {
	batches := 100

	paths := []string{"/tmp/100"}
	columnGroups := []storagecommon.ColumnGroup{{Columns: []int{0, 1, 2}, GroupID: storagecommon.DefaultShortColumnGroupID}}
	bufferSize := int64(10 * 1024 * 1024) // 10MB
	multiPartUploadSize := int64(0)
	pw, err := NewPackedWriter(paths, suite.schema, bufferSize, multiPartUploadSize, columnGroups, nil, nil)
	suite.NoError(err)
	for i := 0; i < batches; i++ {
		err = pw.WriteRecordBatch(suite.rec)
		suite.NoError(err)
	}
	err = pw.Close()
	suite.NoError(err)

	reader, err := NewPackedReader(paths, suite.schema, bufferSize, nil, nil)
	suite.NoError(err)
	rr, err := reader.ReadNext()
	suite.NoError(err)
	defer rr.Release()
	suite.Equal(int64(3*batches), rr.NumRows())
}

func (suite *PackedTestSuite) TestPackedMultiFiles() {
	batches := 1000

	b := array.NewRecordBuilder(memory.DefaultAllocator, suite.schema)
	strLen := 1000
	arrLen := 30
	defer b.Release()
	for idx := range suite.schema.Fields() {
		switch idx {
		case 0:
			values := make([]int32, arrLen)
			for i := 0; i < arrLen; i++ {
				values[i] = int32(i + 1)
			}
			b.Field(idx).(*array.Int32Builder).AppendValues(values, nil)
		case 1:
			values := make([]int64, arrLen)
			for i := 0; i < arrLen; i++ {
				values[i] = int64(i + 1)
			}
			b.Field(idx).(*array.Int64Builder).AppendValues(values, nil)
		case 2:
			values := make([]string, arrLen)
			for i := 0; i < arrLen; i++ {
				values[i] = randomString(strLen)
			}
			b.Field(idx).(*array.StringBuilder).AppendValues(values, nil)
		}
	}
	rec := b.NewRecord()
	defer rec.Release()
	paths := []string{"/tmp/100", "/tmp/101"}
	columnGroups := []storagecommon.ColumnGroup{{Columns: []int{2}, GroupID: 2}, {Columns: []int{0, 1}, GroupID: storagecommon.DefaultShortColumnGroupID}}
	bufferSize := int64(10 * 1024 * 1024) // 10MB
	multiPartUploadSize := int64(0)
	pw, err := NewPackedWriter(paths, suite.schema, bufferSize, multiPartUploadSize, columnGroups, nil, nil)
	suite.NoError(err)
	for i := 0; i < batches; i++ {
		err = pw.WriteRecordBatch(rec)
		suite.NoError(err)
	}
	err = pw.Close()
	suite.NoError(err)

	reader, err := NewPackedReader(paths, suite.schema, bufferSize, nil, nil)
	suite.NoError(err)
	var rows int64 = 0
	var rr arrow.Record
	for {
		rr, err = reader.ReadNext()
		if err == nil {
			suite.NotNil(rr)
		}
		if err == io.EOF {
			// end of file
			break
		}

		rows += rr.NumRows()
	}

	suite.Equal(int64(arrLen*batches), rows)
}

// The second file of a write is readable on its own.
func (suite *PackedTestSuite) TestPackedColumnReader() {
	dir := suite.T().TempDir()
	paths := []string{filepath.Join(dir, "0"), filepath.Join(dir, "1")}
	columnGroups := []storagecommon.ColumnGroup{{Columns: []int{0, 1}, GroupID: 0}, {Columns: []int{2}, GroupID: 102}}
	pw, err := NewPackedWriter(paths, suite.schema, 1<<20, 0, columnGroups, nil, nil)
	suite.Require().NoError(err)
	suite.Require().NoError(pw.WriteRecordBatch(suite.rec))
	suite.Require().NoError(pw.Close())

	for _, config := range []*indexpb.StorageConfig{nil, {StorageType: "local", RootPath: dir}} {
		reader, err := NewPackedColumnReader(paths[1], 1<<20, config, nil, WithEagerPrebuffer())
		suite.Require().NoError(err)
		rec, err := reader.ReadNext()
		suite.Require().NoError(err)
		suite.EqualValues(1, rec.NumCols())
		suite.True(array.Equal(suite.rec.Column(2), rec.Column(0)))
		_, err = reader.ReadNext()
		suite.ErrorIs(err, io.EOF)
		suite.NoError(reader.Close())

		_, err = NewPackedColumnReader(filepath.Join(dir, "missing"), 1<<20, config, nil)
		suite.ErrorIs(err, merr.ErrSegcore)
	}
}

func randomString(length int) string {
	const charset = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
	result := make([]byte, length)
	for i := range result {
		result[i] = charset[rand.Intn(len(charset))]
	}
	return string(result)
}

func (suite *PackedTestSuite) TestCloseAndTellOneGroup() {
	batches := 100

	paths := []string{"/tmp/tell_one_group"}
	columnGroups := []storagecommon.ColumnGroup{{Columns: []int{0, 1, 2}, GroupID: storagecommon.DefaultShortColumnGroupID}}
	bufferSize := int64(10 * 1024 * 1024)
	pw, err := NewPackedWriter(paths, suite.schema, bufferSize, 0, columnGroups, nil, nil)
	suite.NoError(err)
	for i := 0; i < batches; i++ {
		err = pw.WriteRecordBatch(suite.rec)
		suite.NoError(err)
	}
	sizes, err := pw.CloseAndTell(len(columnGroups))
	suite.NoError(err)
	suite.Len(sizes, 1)
	suite.Positive(sizes[0], "file size should be positive after writing data")
}

func (suite *PackedTestSuite) TestCloseIsIdempotent() {
	paths := []string{"/tmp/close_idempotent"}
	columnGroups := []storagecommon.ColumnGroup{{Columns: []int{0, 1, 2}, GroupID: storagecommon.DefaultShortColumnGroupID}}
	pw, err := NewPackedWriter(paths, suite.schema, int64(10*1024*1024), 0, columnGroups, nil, nil)
	suite.NoError(err)
	err = pw.WriteRecordBatch(suite.rec)
	suite.NoError(err)
	err = pw.Close()
	suite.NoError(err)
	err = pw.Close()
	suite.NoError(err)
}

func (suite *PackedTestSuite) TestCloseAndTellIsIdempotent() {
	paths := []string{"/tmp/close_and_tell_idempotent"}
	columnGroups := []storagecommon.ColumnGroup{{Columns: []int{0, 1, 2}, GroupID: storagecommon.DefaultShortColumnGroupID}}
	pw, err := NewPackedWriter(paths, suite.schema, int64(10*1024*1024), 0, columnGroups, nil, nil)
	suite.NoError(err)
	err = pw.WriteRecordBatch(suite.rec)
	suite.NoError(err)
	sizes, err := pw.CloseAndTell(len(columnGroups))
	suite.NoError(err)
	suite.Len(sizes, 1)
	suite.Positive(sizes[0])
	again, err := pw.CloseAndTell(len(columnGroups))
	suite.NoError(err)
	suite.Equal(sizes, again)
}

func (suite *PackedTestSuite) TestCloseAndTellMultiGroups() {
	batches := 100

	b := array.NewRecordBuilder(memory.DefaultAllocator, suite.schema)
	arrLen := 30
	defer b.Release()
	for idx := range suite.schema.Fields() {
		switch idx {
		case 0:
			values := make([]int32, arrLen)
			for i := 0; i < arrLen; i++ {
				values[i] = int32(i + 1)
			}
			b.Field(idx).(*array.Int32Builder).AppendValues(values, nil)
		case 1:
			values := make([]int64, arrLen)
			for i := 0; i < arrLen; i++ {
				values[i] = int64(i + 1)
			}
			b.Field(idx).(*array.Int64Builder).AppendValues(values, nil)
		case 2:
			values := make([]string, arrLen)
			for i := 0; i < arrLen; i++ {
				values[i] = randomString(100)
			}
			b.Field(idx).(*array.StringBuilder).AppendValues(values, nil)
		}
	}
	rec := b.NewRecord()
	defer rec.Release()

	paths := []string{"/tmp/tell_multi_0", "/tmp/tell_multi_1"}
	columnGroups := []storagecommon.ColumnGroup{
		{Columns: []int{2}, GroupID: 2},
		{Columns: []int{0, 1}, GroupID: storagecommon.DefaultShortColumnGroupID},
	}
	pw, err := NewPackedWriter(paths, suite.schema, int64(10*1024*1024), 0, columnGroups, nil, nil)
	suite.NoError(err)
	for i := 0; i < batches; i++ {
		err = pw.WriteRecordBatch(rec)
		suite.NoError(err)
	}
	sizes, err := pw.CloseAndTell(len(columnGroups))
	suite.NoError(err)
	suite.Len(sizes, 2)
	for i, size := range sizes {
		suite.Positive(size, "size[%d] should be positive", i)
	}
}

func (suite *PackedTestSuite) TestFilesystemMetrics() {
	localConfig := &indexpb.StorageConfig{
		StorageType: "local",
		RootPath:    "/tmp",
	}

	beforeMetrics, err := storagev2.GetFilesystemMetricsWithConfig(localConfig)
	suite.NoError(err)
	suite.Contains(beforeMetrics, "origin")

	paths := []string{"/tmp/metrics_test"}
	columnGroups := []storagecommon.ColumnGroup{{Columns: []int{0, 1, 2}, GroupID: storagecommon.DefaultShortColumnGroupID}}
	pw, err := NewPackedWriter(paths, suite.schema, 10*1024*1024, 0, columnGroups, nil, nil)
	suite.NoError(err)
	for i := 0; i < 100; i++ {
		err = pw.WriteRecordBatch(suite.rec)
		suite.NoError(err)
	}
	err = pw.Close()
	suite.NoError(err)

	afterWrite, err := storagev2.GetFilesystemMetricsWithConfig(localConfig)
	suite.NoError(err)
	suite.Contains(afterWrite, "origin")
	suite.Greater(afterWrite["origin"].WriteBytes, beforeMetrics["origin"].WriteBytes, "write bytes should increase")

	reader, err := NewPackedReader(paths, suite.schema, 10*1024*1024, nil, nil)
	suite.NoError(err)
	rr, err := reader.ReadNext()
	suite.NoError(err)
	rr.Release()

	afterRead, err := storagev2.GetFilesystemMetricsWithConfig(localConfig)
	suite.NoError(err)
	suite.Contains(afterRead, "origin")
	suite.Greater(afterRead["origin"].ReadBytes, afterWrite["origin"].ReadBytes, "read bytes should increase")
}
