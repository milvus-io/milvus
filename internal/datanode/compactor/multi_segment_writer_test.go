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

package compactor

import (
	"context"
	"io"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/mocks/flushcommon/mock_util"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMultiSegmentWriterSuite(t *testing.T) {
	suite.Run(t, new(MultiSegmentWriterSuite))
}

type MultiSegmentWriterSuite struct {
	suite.Suite

	mockBinlogIO *mock_util.MockBinlogIO
	mockAlloc    *allocator.MockAllocator
	mockID       atomic.Int64

	collectionID int64
	partitionID  int64
	channel      string
	batchSize    int
	params       compaction.Params
}

type testCompactionAllocator struct {
	next            int64
	allocOneCalls   int
	failAllocOneAt  int
	failAllocOneErr error
}

type closeErrSerializeWriter struct {
	err error
}

type closeErrBinlogRecordWriter struct {
	writtenUncompressed uint64
}

func (w closeErrSerializeWriter) WriteValue(*storage.Value) error {
	return nil
}

func (w closeErrSerializeWriter) Flush() error {
	return nil
}

func (w closeErrSerializeWriter) Close() error {
	return w.err
}

func (w closeErrBinlogRecordWriter) Write(storage.Record) error {
	return nil
}

func (w closeErrBinlogRecordWriter) GetWrittenUncompressed() uint64 {
	return w.writtenUncompressed
}

func (w closeErrBinlogRecordWriter) GetStatsBlobSize() int64 {
	return 0
}

func (w closeErrBinlogRecordWriter) Close() error {
	return nil
}

func (w closeErrBinlogRecordWriter) GetLogs() (
	map[storage.FieldID]*datapb.FieldBinlog,
	*datapb.FieldBinlog,
	map[storage.FieldID]*datapb.FieldBinlog,
	string,
	[]int64,
) {
	return nil, nil, nil, "", nil
}

func (w closeErrBinlogRecordWriter) GetRowNum() int64 {
	return 0
}

func (w closeErrBinlogRecordWriter) FlushChunk() error {
	return nil
}

func (w closeErrBinlogRecordWriter) GetBufferUncompressed() uint64 {
	return w.writtenUncompressed
}

func (w closeErrBinlogRecordWriter) Schema() *schemapb.CollectionSchema {
	return nil
}

func (a *testCompactionAllocator) Alloc(count uint32) (int64, int64, error) {
	start := a.next
	a.next += int64(count)
	return start, a.next, nil
}

func (a *testCompactionAllocator) AllocOne() (int64, error) {
	a.allocOneCalls++
	if a.failAllocOneAt > 0 && a.allocOneCalls == a.failAllocOneAt {
		if a.failAllocOneErr != nil {
			return 0, a.failAllocOneErr
		}
		return 0, allocator.NewIDExhaustedError(0, 0, 1)
	}
	a.next++
	return a.next, nil
}

func (s *MultiSegmentWriterSuite) SetupSuite() {
	paramtable.Get().Init(paramtable.NewBaseTable())
}

func (s *MultiSegmentWriterSuite) SetupTest() {
	paramtable.Get().Save(paramtable.Get().CommonCfg.StorageType.Key, "local")
	paramtable.Get().Save(paramtable.Get().LocalStorageCfg.Path.Key, s.T().TempDir())

	s.mockBinlogIO = mock_util.NewMockBinlogIO(s.T())
	s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil).Maybe()

	s.mockAlloc = allocator.NewMockAllocator(s.T())
	s.mockID.Store(time.Now().UnixMilli())
	s.mockAlloc.EXPECT().Alloc(mock.Anything).RunAndReturn(func(x uint32) (int64, int64, error) {
		end := s.mockID.Add(int64(x))
		return end - int64(x), end, nil
	}).Maybe()
	s.mockAlloc.EXPECT().AllocOne().RunAndReturn(func() (int64, error) {
		end := s.mockID.Add(1)
		return end, nil
	}).Maybe()

	s.collectionID = 100
	s.partitionID = 101
	s.channel = "test_channel"
	s.batchSize = 100
	s.params = compaction.GenParams()
}

func (s *MultiSegmentWriterSuite) TearDownTest() {
	paramtable.Get().Reset(paramtable.Get().CommonCfg.StorageType.Key)
	paramtable.Get().Reset(paramtable.Get().LocalStorageCfg.Path.Key)
}

// genSimpleSchema generates a simple collection schema for testing
func (s *MultiSegmentWriterSuite) genSimpleSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name:        "test_schema",
		Description: "test schema for multi segment writer",
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:  common.RowIDField,
				Name:     "row_id",
				DataType: schemapb.DataType_Int64,
			},
			{
				FieldID:  common.TimeStampField,
				Name:     "timestamp",
				DataType: schemapb.DataType_Int64,
			},
			{
				FieldID:      100,
				Name:         "pk",
				DataType:     schemapb.DataType_Int64,
				IsPrimaryKey: true,
			},
			{
				FieldID:  101,
				Name:     "varchar_field",
				DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.MaxLengthKey,
						Value: "128",
					},
				},
			},
			{
				FieldID:     102,
				Name:        "float_vector",
				Description: "float vector field",
				DataType:    schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "4",
					},
				},
			},
		},
	}
}

// genTestValue generates a test storage.Value for the given ID
func (s *MultiSegmentWriterSuite) genTestValue(id int64) *storage.Value {
	ts := tsoutil.ComposeTSByTime(time.Now())
	return &storage.Value{
		PK:        storage.NewInt64PrimaryKey(id),
		Timestamp: int64(ts),
		Value: map[int64]interface{}{
			common.RowIDField:     id,
			common.TimeStampField: int64(ts),
			100:                   id,                            // pk
			101:                   "test_varchar_value",          // varchar
			102:                   []float32{1.0, 2.0, 3.0, 4.0}, // float vector
		},
	}
}

func (s *MultiSegmentWriterSuite) TestNewMultiSegmentWriter() {
	schema := s.genSimpleSchema()
	allocator := NewCompactionAllocator(s.mockAlloc, s.mockAlloc)

	writer, err := NewMultiSegmentWriter(
		context.Background(),
		s.mockBinlogIO,
		allocator,
		1024*1024, // 1MB segment size
		schema,
		s.params,
		1000, // maxRows
		s.partitionID,
		s.collectionID,
		s.channel,
		s.batchSize,
		storage.WithStorageConfig(s.params.StorageConfig),
	)

	s.NoError(err)
	s.NotNil(writer)
	s.Equal(s.collectionID, writer.collectionID)
	s.Equal(s.partitionID, writer.partitionID)
	s.Equal(s.channel, writer.channel)
	s.Equal(int64(1024*1024), writer.segmentSize)
	s.Equal(int64(1000), writer.maxRows)
	s.Equal(s.batchSize, writer.batchSize)
	s.Empty(writer.res) // No segments created yet
}

func (s *MultiSegmentWriterSuite) TestWriteSingleSegment() {
	schema := s.genSimpleSchema()
	allocator := NewCompactionAllocator(s.mockAlloc, s.mockAlloc)

	// Use a large segment size to ensure all data fits in one segment
	writer, err := NewMultiSegmentWriter(
		context.Background(),
		s.mockBinlogIO,
		allocator,
		10*1024*1024, // 10MB segment size
		schema,
		s.params,
		1000,
		s.partitionID,
		s.collectionID,
		s.channel,
		s.batchSize,
		storage.WithStorageConfig(s.params.StorageConfig),
	)
	s.Require().NoError(err)

	// Write some test data
	numRows := 100
	for i := 0; i < numRows; i++ {
		value := s.genTestValue(int64(i))
		err := writer.WriteValue(value)
		s.NoError(err)
	}

	// Close the writer to finalize the segment
	err = writer.Close()
	s.NoError(err)

	// Check that only one segment was created
	segments := writer.GetCompactionSegments()
	s.Equal(1, len(segments))

	segment := segments[0]
	s.Equal(int64(numRows), segment.NumOfRows)
	s.Equal(s.channel, segment.Channel)
	s.NotEmpty(segment.InsertLogs)
	s.NotEmpty(segment.Field2StatslogPaths)
}

func (s *MultiSegmentWriterSuite) TestWriteMultipleSegments() {
	schema := s.genSimpleSchema()
	allocator := NewCompactionAllocator(s.mockAlloc, s.mockAlloc)

	// Use a small segment size to force multiple segments
	writer, err := NewMultiSegmentWriter(
		context.Background(),
		s.mockBinlogIO,
		allocator,
		1024, // 1KB segment size - very small to force rotation
		schema,
		s.params,
		1000,
		s.partitionID,
		s.collectionID,
		s.channel,
		s.batchSize,
		storage.WithStorageConfig(s.params.StorageConfig),
	)
	s.Require().NoError(err)

	baseOptionCount := len(writer.rwOption)

	// Write enough data to exceed segment size multiple times
	numRows := 1000
	expectedSegments := 3 // Expect at least 3 segments given the small size

	for i := 0; i < numRows; i++ {
		value := s.genTestValue(int64(i))
		err := writer.WriteValue(value)
		s.NoError(err)

		// Flush periodically to trigger size checks
		if i%100 == 0 {
			err = writer.Flush()
			s.NoError(err)
		}
	}

	// Close the writer to finalize all segments
	err = writer.Close()
	s.NoError(err)

	// Check that multiple segments were created
	segments := writer.GetCompactionSegments()
	s.GreaterOrEqual(len(segments), expectedSegments)
	s.Len(writer.rwOption, baseOptionCount)

	// Verify all segments are valid
	totalRows := int64(0)
	for i, segment := range segments {
		s.Greater(segment.NumOfRows, int64(0), "Segment %d should have rows", i)
		s.Equal(s.channel, segment.Channel)
		s.NotEmpty(segment.InsertLogs)
		s.NotEmpty(segment.Field2StatslogPaths)
		s.NotEqual(int64(0), segment.SegmentID)
		totalRows += segment.NumOfRows
	}

	// Total rows should match what we wrote
	s.Equal(int64(numRows), totalRows)

	// Verify segment IDs are unique
	segmentIDs := make(map[int64]bool)
	for _, segment := range segments {
		s.False(segmentIDs[segment.SegmentID], "Segment ID %d should be unique", segment.SegmentID)
		segmentIDs[segment.SegmentID] = true
	}
}

// A plan may cap its output segments at a row count in addition to the byte
// size (a collection without a vector field): the writer then starts a new
// segment every segmentMaxRows rows even though the bytes stay far below
// segmentSize.
func (s *MultiSegmentWriterSuite) TestWriteRotatesOnMaxRows() {
	schema := s.genSimpleSchema()
	allocator := NewCompactionAllocator(s.mockAlloc, s.mockAlloc)

	newWriter := func() *MultiSegmentWriter {
		writer, err := NewMultiSegmentWriter(
			context.Background(),
			s.mockBinlogIO,
			allocator,
			1024*1024*1024, // never reached
			schema,
			s.params,
			1000,
			s.partitionID,
			s.collectionID,
			s.channel,
			s.batchSize,
			storage.WithStorageConfig(s.params.StorageConfig),
		)
		s.Require().NoError(err)
		return writer
	}
	write := func(writer *MultiSegmentWriter, numRows int) []int64 {
		for i := 0; i < numRows; i++ {
			s.Require().NoError(writer.WriteValue(s.genTestValue(int64(i))))
		}
		s.Require().NoError(writer.Close())
		return lo.Map(writer.GetCompactionSegments(), func(seg *datapb.CompactionSegment, _ int) int64 {
			return seg.GetNumOfRows()
		})
	}

	s.Run("cut every maxRows rows", func() {
		writer := newWriter()
		writer.SetSegmentMaxRows(300)
		s.Equal([]int64{300, 300, 300, 100}, write(writer, 1000))
	})
	// Compaction hands the writer whole record batches. The batch that
	// crosses the cap is split, so a segment ends at maxRows rows exactly.
	s.Run("a record crossing the cap is split", func() {
		writer := newWriter()
		writer.SetSegmentMaxRows(300)
		for batch := 0; batch < 4; batch++ {
			values := make([]*storage.Value, 0, 250)
			for i := 0; i < 250; i++ {
				values = append(values, s.genTestValue(int64(batch*250+i)))
			}
			record, err := storage.ValueSerializer(values, schema)
			s.Require().NoError(err)
			s.Require().NoError(writer.Write(record))
			record.Release()
		}
		s.Require().NoError(writer.Close())
		rows := lo.Map(writer.GetCompactionSegments(), func(seg *datapb.CompactionSegment, _ int) int64 {
			return seg.GetNumOfRows()
		})
		s.Equal([]int64{300, 300, 300, 100}, rows)
	})
	s.Run("source rows follow the actual output slices", func() {
		writer := newWriter()
		writer.SetSegmentMaxRows(2)
		lineage := &textSizeLineage{sources: make([]textSizeSource, 2), outputs: make(map[int64]map[int]*textSizePortion)}
		tracked := &mergeTextSizeWriter{MultiSegmentWriter: writer, lineage: lineage}
		var values []*storage.Value
		for i, source := range []int{0, 1, 1, 1, 0} {
			values = append(values, s.genTestValue(int64(i)))
			tracked.RecordSourceRow(source)
		}
		record, err := storage.ValueSerializer(values, schema)
		s.Require().NoError(err)
		defer record.Release()
		s.Require().NoError(tracked.Write(record))
		s.Require().NoError(writer.Close())
		segments := writer.GetCompactionSegments()
		s.Require().Len(segments, 3)
		first := lineage.outputs[segments[0].GetSegmentID()]
		s.EqualValues(1, first[0].rows)
		s.EqualValues(1, first[1].rows)
		s.EqualValues(2, lineage.outputs[segments[1].GetSegmentID()][1].rows)
		s.EqualValues(1, lineage.outputs[segments[2].GetSegmentID()][0].rows)
	})
	s.Run("no row cap keeps one segment", func() {
		writer := newWriter()
		writer.SetSegmentMaxRows(0)
		s.Equal([]int64{1000}, write(writer, 1000))
	})
}

func (s *MultiSegmentWriterSuite) TestWriteRecordByteBudget() {
	for _, tc := range []struct {
		name      string
		batches   []int
		wantPKs   [][]int64
		rowLimit  int64
		target    *int64
		oversized bool
		oneID     bool
		buffered  bool
	}{
		{name: "one batch", batches: []int{7}, wantPKs: [][]int64{{1, 2, 3, 4}, {5, 6, 7}}},
		{name: "cumulative", batches: []int{3, 4}, wantPKs: [][]int64{{1, 2, 3, 4}, {5, 6, 7}}},
		{name: "exact fit at EOF", batches: []int{4}, wantPKs: [][]int64{{1, 2, 3, 4}}},
		{name: "buffered value before record", batches: []int{6}, buffered: true, wantPKs: [][]int64{{1, 2, 3, 4}, {5, 6, 7}}},
		{name: "row and byte limits", batches: []int{7}, rowLimit: 3, wantPKs: [][]int64{{1, 2, 3}, {4, 5, 6}, {7}}},
		{name: "zero byte target", batches: []int{7}, target: lo.ToPtr(int64(0)), wantPKs: [][]int64{{1, 2, 3, 4, 5, 6, 7}}},
		{name: "negative byte target with row limit", batches: []int{7}, target: lo.ToPtr(int64(-1)), rowLimit: 5, wantPKs: [][]int64{{1, 2, 3, 4, 5}, {6, 7}}},
		{name: "oversized row on empty segment", batches: []int{2}, oversized: true, wantPKs: [][]int64{{1}, {2}}},
		{name: "out of segment IDs", batches: []int{7}, oneID: true, wantPKs: [][]int64{{1, 2, 3, 4, 5, 6, 7}}},
	} {
		s.Run(tc.name, func() {
			ctx := context.Background()
			schema := s.genSimpleSchema()
			params := s.params
			params.StorageVersion = storage.StorageV1
			makeRecord := func(first int64, count int, oversized bool) storage.Record {
				ts := int64(tsoutil.ComposeTSByTime(getMilvusBirthday()))
				values := make([]*storage.Value, 0, count)
				for i := range count {
					pk := first + int64(i)
					name := "test_varchar_value"
					if oversized && i == 0 {
						name = strings.Repeat("x", 120)
					}
					values = append(values, &storage.Value{
						PK: storage.NewInt64PrimaryKey(pk), Timestamp: ts,
						Value: map[int64]any{common.RowIDField: pk, common.TimeStampField: ts, 100: pk, 101: name, 102: []float32{1, 2, 3, 4}},
					})
				}
				r, err := storage.ValueSerializer(values, schema)
				s.Require().NoError(err)
				return r
			}
			batchBytes := func(rows int) int64 {
				r := makeRecord(1, rows, false)
				defer r.Release()
				var bytes uint64
				for _, field := range schema.GetFields() {
					bytes += storage.ActualSizeInBytes(r.Column(field.GetFieldID()).Data())
				}
				return int64(bytes)
			}
			target := batchBytes(4)
			if len(tc.batches) > 1 || tc.buffered {
				target = batchBytes(3) + batchBytes(1)
			}
			if tc.oversized {
				target = batchBytes(1)
			}
			if tc.target != nil {
				target = *tc.target
			}
			segmentAlloc := &testCompactionAllocator{next: 1000}
			if tc.oneID {
				segmentAlloc.failAllocOneAt = 2
			}
			alloc := NewCompactionAllocator(segmentAlloc, allocator.NewLocalAllocator(2000, 1<<30))
			blobs := make(map[string][]byte)
			var blobsMu sync.Mutex
			binlogIO := mock_util.NewMockBinlogIO(s.T())
			binlogIO.EXPECT().Upload(mock.Anything, mock.Anything).
				Run(func(_ context.Context, kvs map[string][]byte) {
					blobsMu.Lock()
					defer blobsMu.Unlock()
					maps.Copy(blobs, kvs)
				}).Return(nil)
			writer, err := NewMultiSegmentWriter(ctx, binlogIO, alloc, target, schema, params,
				1000, s.partitionID, s.collectionID, s.channel, s.batchSize, storage.WithStorageConfig(params.StorageConfig))
			s.Require().NoError(err)
			defer writer.Abort()
			writer.SetSegmentMaxRows(tc.rowLimit)
			pk := int64(1)
			if tc.buffered {
				s.Require().NoError(writer.WriteValue(s.genTestValue(pk)))
				pk++
			}
			for _, size := range tc.batches {
				r := makeRecord(pk, size, tc.oversized)
				offset := 0
				err = writer.write(r, func(_ int64, part storage.Record, start int) {
					s.Equal(offset, start)
					for i, actual := range part.Column(100).(*array.Int64).Int64Values() {
						s.Equal(int64(start+i)+pk, actual)
					}
					offset += part.Len()
				})
				r.Release()
				s.Require().NoError(err)
				s.Equal(size, offset)
				pk += int64(size)
			}
			s.Require().NoError(writer.Close())
			outputs := writer.GetCompactionSegments()
			s.Require().Len(outputs, len(tc.wantPKs))
			wantAllocCalls := len(tc.wantPKs)
			if tc.oneID {
				wantAllocCalls++
				s.True(alloc.isSegmentIDBudgetExhausted())
			}
			s.Equal(wantAllocCalls, segmentAlloc.allocOneCalls)
			download := storage.WithDownloader(func(_ context.Context, paths []string) ([][]byte, error) {
				blobsMu.Lock()
				defer blobsMu.Unlock()
				data := make([][]byte, len(paths))
				for i, path := range paths {
					s.Require().Contains(blobs, path)
					data[i] = blobs[path]
				}
				return data, nil
			})
			for i, output := range outputs {
				s.EqualValues(len(tc.wantPKs[i]), output.GetNumOfRows())
				reader, err := storage.NewBinlogRecordReader(ctx, output.GetInsertLogs(), schema, storage.WithVersion(storage.StorageV1), download)
				s.Require().NoError(err)
				var pks []int64
				for {
					r, err := reader.Next()
					if err == io.EOF {
						break
					}
					s.Require().NoError(err)
					pks = append(pks, r.Column(100).(*array.Int64).Int64Values()...)
				}
				s.Require().NoError(reader.Close())
				s.Equal(tc.wantPKs[i], pks)
			}
		})
	}
}

func (s *MultiSegmentWriterSuite) TestWriteRecordV1LegacyArrayByteBudget() {
	const arrayID = int64(103)
	schema := s.genSimpleSchema()
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
		FieldID: arrayID, Name: "legacy_array", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
	})
	params := s.params
	params.StorageVersion = storage.StorageV1
	makeRecord := func(count int) storage.Record {
		values := make([]*storage.Value, count)
		for i := range values {
			values[i] = s.genTestValue(int64(i + 1))
			values[i].Value.(map[int64]any)[arrayID] = &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2, 3, 4}}},
			}
		}
		r, err := storage.ValueSerializer(values, schema)
		s.Require().NoError(err)
		return r
	}
	r := makeRecord(2)
	defer r.Release()
	one := makeRecord(1)
	defer one.Release()
	var raw, singleV1 uint64
	for _, field := range schema.GetFields() {
		id := field.GetFieldID()
		raw += storage.ActualSizeInBytes(r.Column(id).Data())
		n := storage.ActualSizeInBytes(one.Column(id).Data())
		if id == arrayID {
			n *= 8
		}
		singleV1 += n
	}
	target := max(raw, singleV1)
	s.Require().Greater(raw+7*storage.ActualSizeInBytes(r.Column(arrayID).Data()), target)
	alloc := NewCompactionAllocator(&testCompactionAllocator{next: 1000}, allocator.NewLocalAllocator(2000, 1<<30))
	writer, err := NewMultiSegmentWriter(context.Background(), s.mockBinlogIO, alloc, int64(target),
		schema, params, 2, s.partitionID, s.collectionID, s.channel, s.batchSize, storage.WithStorageConfig(params.StorageConfig))
	s.Require().NoError(err)
	defer writer.Abort()
	var written []int64
	s.Require().NoError(writer.write(r, func(_ int64, part storage.Record, _ int) {
		s.LessOrEqual(writer.GetWrittenUncompressed(), target)
		written = append(written, int64(part.Len()))
	}))
	s.Require().NoError(writer.Close())
	s.Equal([]int64{1, 1}, written)
	s.Require().Len(writer.GetCompactionSegments(), 2)
}

type recordWithBadColumn struct {
	storage.Record
	bad arrow.Array
}

func (r recordWithBadColumn) TryColumn(id int64) (arrow.Array, bool) {
	if id == 100 {
		return r.bad, r.bad != nil
	}
	return storage.TryRecordColumn(r.Record, id)
}

func (s *MultiSegmentWriterSuite) TestWriteRejectsMalformedRecordBeforeAllocation() {
	schema := s.genSimpleSchema()
	r, err := storage.ValueSerializer([]*storage.Value{s.genTestValue(1), s.genTestValue(2)}, schema)
	s.Require().NoError(err)
	defer r.Release()
	short := array.NewSlice(r.Column(100), 0, 1)
	defer short.Release()
	segmentAlloc := &testCompactionAllocator{next: 1000}
	writer, err := NewMultiSegmentWriter(context.Background(), s.mockBinlogIO, NewCompactionAllocator(segmentAlloc, s.mockAlloc),
		0, schema, s.params, 2, s.partitionID, s.collectionID, s.channel, s.batchSize)
	s.Require().NoError(err)
	for _, col := range []arrow.Array{nil, short} {
		s.ErrorContains(writer.Write(recordWithBadColumn{Record: r, bad: col}), "invalid compaction record column for field 100")
	}
	s.Zero(segmentAlloc.allocOneCalls)
}

func (s *MultiSegmentWriterSuite) TestSegmentRotation() {
	schema := s.genSimpleSchema()
	allocator := NewCompactionAllocator(s.mockAlloc, s.mockAlloc)

	writer, err := NewMultiSegmentWriter(
		context.Background(),
		s.mockBinlogIO,
		allocator,
		2048, // 2KB segment size
		schema,
		s.params,
		1000,
		s.partitionID,
		s.collectionID,
		s.channel,
		s.batchSize,
		storage.WithStorageConfig(s.params.StorageConfig),
	)
	s.Require().NoError(err)

	// Track segment ID changes as rotation triggers
	var firstSegmentID typeutil.UniqueID
	rotated := false

	// Write data until we trigger rotation
	for i := 0; i < 1000; i++ {
		value := s.genTestValue(int64(i))
		err := writer.WriteValue(value)
		s.NoError(err)

		if firstSegmentID == 0 {
			firstSegmentID = writer.currentSegmentID
		} else if writer.currentSegmentID != firstSegmentID {
			rotated = true
			break
		}
	}

	// Verify rotation switched to a new segment
	s.True(rotated)

	// Continue writing to trigger more rotations
	for i := 500; i < 1000; i++ {
		value := s.genTestValue(int64(i))
		err := writer.WriteValue(value)
		s.NoError(err)
	}

	err = writer.Close()
	s.NoError(err)

	// Should have multiple segments
	finalSegments := writer.GetCompactionSegments()
	s.GreaterOrEqual(len(finalSegments), 2)
}

func (s *MultiSegmentWriterSuite) TestSegmentIDExhaustionGrowsCurrentSegment() {
	schema := s.genSimpleSchema()
	segmentAlloc := allocator.NewLocalAllocator(1000, 1001)
	logAlloc := allocator.NewLocalAllocator(2000, 3000)
	allocator := NewCompactionAllocator(segmentAlloc, logAlloc)

	writer, err := NewMultiSegmentWriter(
		context.Background(),
		s.mockBinlogIO,
		allocator,
		1,
		schema,
		s.params,
		1000,
		s.partitionID,
		s.collectionID,
		s.channel,
		1,
		storage.WithStorageConfig(s.params.StorageConfig),
	)
	s.Require().NoError(err)

	s.Require().NoError(writer.WriteValue(s.genTestValue(1)))
	s.Require().NoError(writer.WriteValue(s.genTestValue(2)))
	s.Require().NoError(writer.WriteValue(s.genTestValue(3)))
	s.Require().NoError(writer.Close())

	segments := writer.GetCompactionSegments()
	s.Require().Len(segments, 1)
	s.EqualValues(1000, segments[0].SegmentID)
	s.EqualValues(3, segments[0].NumOfRows)
}

func (s *MultiSegmentWriterSuite) TestRotateAllocFailureKeepsCurrentWriterOpen() {
	schema := s.genSimpleSchema()
	allocErr := errors.New("rootcoord unavailable")
	segmentAlloc := &testCompactionAllocator{next: 1000, failAllocOneAt: 2, failAllocOneErr: allocErr}
	logAlloc := &testCompactionAllocator{next: 2000}
	allocator := NewCompactionAllocator(segmentAlloc, logAlloc)

	writer, err := NewMultiSegmentWriter(
		context.Background(),
		s.mockBinlogIO,
		allocator,
		1,
		schema,
		s.params,
		1000,
		s.partitionID,
		s.collectionID,
		s.channel,
		1,
		storage.WithStorageConfig(s.params.StorageConfig),
	)
	s.Require().NoError(err)

	err = writer.WriteValue(s.genTestValue(1))
	s.Require().NoError(err)
	err = writer.WriteValue(s.genTestValue(2))
	s.ErrorIs(err, allocErr)
	s.NotNil(writer.writer)
	s.Empty(writer.GetCompactionSegments())

	err = writer.Close()
	s.NoError(err)
	s.Len(writer.GetCompactionSegments(), 1)
}

func (s *MultiSegmentWriterSuite) TestSealedWriterLogIDExhaustionReturnsError() {
	writer := &MultiSegmentWriter{
		writer: &storage.BinlogValueWriter{
			BinlogRecordWriter: closeErrBinlogRecordWriter{writtenUncompressed: 2},
			SerializeWriter:    closeErrSerializeWriter{err: allocator.NewIDExhaustedError(0, 0, 1)},
		},
		segmentSize:      1,
		currentSegmentID: 1000,
		collectionID:     s.collectionID,
		partitionID:      s.partitionID,
		channel:          s.channel,
	}

	var err error
	s.NotPanics(func() {
		s.Require().NoError(writer.sealWriter())
		err = writer.Close()
	})
	s.True(allocator.IsIDExhausted(err))
	s.Nil(writer.writer)
	s.Empty(writer.GetCompactionSegments())
}

func (s *MultiSegmentWriterSuite) TestTextIndexRequiresSuccessfulClose() {
	closeErr := errors.New("close failed")
	for _, canceled := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		if canceled {
			cancel()
		}
		writer := &MultiSegmentWriter{
			ctx: ctx,
			writer: &storage.BinlogValueWriter{
				BinlogRecordWriter: closeErrBinlogRecordWriter{},
				SerializeWriter:    closeErrSerializeWriter{err: closeErr},
			},
			textIndexes: &compactionTextIndexes{},
		}
		err := writer.Close()
		cancel()
		if canceled {
			s.ErrorIs(err, context.Canceled)
		} else {
			s.ErrorIs(err, closeErr)
		}
		s.Empty(writer.textIndexes.pending)
		s.Nil(writer.writer)
		s.Empty(writer.GetCompactionSegments())
		s.NoError(writer.Abort())
	}
}

func (s *MultiSegmentWriterSuite) TestCloseFailureClearsWriter() {
	closeErr := errors.New("close failed")
	writer := &MultiSegmentWriter{
		writer: &storage.BinlogValueWriter{
			SerializeWriter: closeErrSerializeWriter{err: closeErr},
		},
	}

	err := writer.Close()
	s.ErrorIs(err, closeErr)
	s.Nil(writer.writer)
	s.Empty(writer.GetCompactionSegments())

	err = writer.Close()
	s.NoError(err)
}

func (s *MultiSegmentWriterSuite) TestWriterMethods() {
	schema := s.genSimpleSchema()
	allocator := NewCompactionAllocator(s.mockAlloc, s.mockAlloc)

	writer, err := NewMultiSegmentWriter(
		context.Background(),
		s.mockBinlogIO,
		allocator,
		1024*1024, // 1MB
		schema,
		s.params,
		1000,
		s.partitionID,
		s.collectionID,
		s.channel,
		s.batchSize,
		storage.WithStorageConfig(s.params.StorageConfig),
	)
	s.Require().NoError(err)

	// Test initial state
	s.Equal(uint64(0), writer.GetWrittenUncompressed())
	s.Equal(uint64(0), writer.GetBufferUncompressed())
	s.Empty(writer.GetCompactionSegments())

	// Write some data
	for i := 0; i < 10; i++ {
		value := s.genTestValue(int64(i))
		err := writer.WriteValue(value)
		s.NoError(err)
	}

	// Test flush operations
	err = writer.Flush()
	s.NoError(err)

	// Test after writing
	s.Greater(writer.GetWrittenUncompressed(), uint64(0))

	err = writer.FlushChunk()
	s.NoError(err)

	// Close and verify
	err = writer.Close()
	s.NoError(err)

	segments := writer.GetCompactionSegments()
	s.Equal(1, len(segments))
	s.Equal(int64(10), segments[0].NumOfRows)
}

func (s *MultiSegmentWriterSuite) TestWriteWithRecord() {
	schema := s.genSimpleSchema()
	allocator := NewCompactionAllocator(s.mockAlloc, s.mockAlloc)

	writer, err := NewMultiSegmentWriter(
		context.Background(),
		s.mockBinlogIO,
		allocator,
		1024, // Small size to trigger rotation
		schema,
		s.params,
		1000,
		s.partitionID,
		s.collectionID,
		s.channel,
		s.batchSize,
		storage.WithStorageConfig(s.params.StorageConfig),
	)
	s.Require().NoError(err)

	// Create a test record (this would normally come from storage layer)
	// For simplicity, we'll use WriteValue in this test since creating
	// proper Arrow records is complex
	numRows := 200
	for i := 0; i < numRows; i++ {
		value := s.genTestValue(int64(i))
		err := writer.WriteValue(value)
		s.NoError(err)
	}

	err = writer.Close()
	s.NoError(err)

	segments := writer.GetCompactionSegments()
	s.GreaterOrEqual(len(segments), 2) // Should have multiple segments

	totalRows := int64(0)
	for _, segment := range segments {
		totalRows += segment.NumOfRows
	}
	s.Equal(int64(numRows), totalRows)
}

func (s *MultiSegmentWriterSuite) TestEmptyWriter() {
	schema := s.genSimpleSchema()
	allocator := NewCompactionAllocator(s.mockAlloc, s.mockAlloc)

	writer, err := NewMultiSegmentWriter(
		context.Background(),
		s.mockBinlogIO,
		allocator,
		1024*1024,
		schema,
		s.params,
		1000,
		s.partitionID,
		s.collectionID,
		s.channel,
		s.batchSize,
		storage.WithStorageConfig(s.params.StorageConfig),
	)
	s.Require().NoError(err)

	// Close without writing any data
	err = writer.Close()
	s.NoError(err)

	// Should have no segments
	segments := writer.GetCompactionSegments()
	s.Empty(segments)
}

func (s *MultiSegmentWriterSuite) TestLargeDataWrite() {
	schema := s.genSimpleSchema()
	allocator := NewCompactionAllocator(s.mockAlloc, s.mockAlloc)

	writer, err := NewMultiSegmentWriter(
		context.Background(),
		s.mockBinlogIO,
		allocator,
		64*1024, // 64KB segments
		schema,
		s.params,
		1000,
		s.partitionID,
		s.collectionID,
		s.channel,
		s.batchSize,
		storage.WithStorageConfig(s.params.StorageConfig),
	)
	s.Require().NoError(err)

	// Write a large amount of data
	numRows := 5000
	for i := 0; i < numRows; i++ {
		value := s.genTestValue(int64(i))
		err := writer.WriteValue(value)
		s.NoError(err)

		// Flush every 1000 rows to trigger size checks
		if i%1000 == 0 {
			err = writer.Flush()
			s.NoError(err)
		}
	}

	err = writer.Close()
	s.NoError(err)

	segments := writer.GetCompactionSegments()
	s.GreaterOrEqual(len(segments), 1) // Should have many segments

	// Verify data integrity
	totalRows := int64(0)
	for _, segment := range segments {
		s.Greater(segment.NumOfRows, int64(0))
		s.NotEmpty(segment.InsertLogs)
		totalRows += segment.NumOfRows
	}
	s.Equal(int64(numRows), totalRows)
}

// The number of outputs estimated before a mix compaction decides the LOB
// strategy (one input splitting into several outputs forces a rewrite). A plan
// with a row cap splits on rows while the bytes stay under the size target, so
// the estimate has to count rows too.
func TestMixPreCompactEstimatesOutputsOnRows(t *testing.T) {
	paramtable.Init()
	newTask := func(maxSegmentRows int64) *mixCompactionTask {
		return &mixCompactionTask{
			ctx: context.Background(),
			plan: &datapb.CompactionPlan{
				PlanID:         1,
				MaxSize:        1024 * 1024 * 1024,
				MaxSegmentRows: maxSegmentRows,
				Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				}},
				SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{{
					SegmentID:    1,
					CollectionID: 1,
					PartitionID:  1,
					FieldBinlogs: []*datapb.FieldBinlog{{
						FieldID: 100,
						Binlogs: []*datapb.Binlog{{EntriesNum: 10_000_000, MemorySize: 120_000_000}},
					}},
				}},
			},
		}
	}

	uncapped := newTask(0)
	if err := uncapped.preCompact(); err != nil {
		t.Fatal(err)
	}
	if uncapped.estimatedOutputSegmentCount != 1 {
		t.Fatalf("uncapped: want 1 output, got %d", uncapped.estimatedOutputSegmentCount)
	}

	capped := newTask(4_000_000)
	if err := capped.preCompact(); err != nil {
		t.Fatal(err)
	}
	if capped.estimatedOutputSegmentCount != 3 {
		t.Fatalf("capped: want 3 outputs, got %d", capped.estimatedOutputSegmentCount)
	}
}
