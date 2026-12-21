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
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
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
	"github.com/milvus-io/milvus/pkg/v3/mlog"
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

func (w closeErrBinlogRecordWriter) GetBM25Stats(int64) *storage.BM25Stats { return nil }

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
	s.Run("missing source rows only skip attribution for the affected batch", func() {
		logs := mlog.CaptureGlobalLogs(s.T(), &mlog.Config{Level: "warn"})
		lineage := &textSizeLineage{sources: make([]textSizeSource, 1), outputs: make(map[int64]map[int]*textSizePortion)}
		tracked := &mergeTextSizeWriter{MultiSegmentWriter: newWriter(), lineage: lineage}
		record, err := storage.ValueSerializer([]*storage.Value{s.genTestValue(0), s.genTestValue(1)}, schema)
		s.Require().NoError(err)
		defer record.Release()
		tracked.RecordSourceRow(0)
		s.Require().NoError(tracked.Write(record))
		s.Empty(lineage.outputs)
		s.Contains(logs.String(), "merge sort TEXT lineage row count mismatch")

		tracked.RecordSourceRow(0)
		tracked.RecordSourceRow(0)
		s.Require().NoError(tracked.Write(record))
		s.Require().NoError(tracked.Close())
		segments := tracked.GetCompactionSegments()
		s.Require().Len(segments, 1)
		s.EqualValues(4, segments[0].GetNumOfRows())
		s.EqualValues(2, lineage.outputs[segments[0].GetSegmentID()][0].rows)
	})
	s.Run("no row cap keeps one segment", func() {
		writer := newWriter()
		writer.SetSegmentMaxRows(0)
		s.Equal([]int64{1000}, write(writer, 1000))
	})
}

// MergeSort hands the writer batches of up to BinLogMaxSize bytes, which can
// be larger than a whole segment. The batch is split on the segment size, so
// one batch does not become one oversized segment.
func (s *MultiSegmentWriterSuite) TestWriteSplitsRecordOnSegmentSize() {
	schema := s.genSimpleSchema()
	const numRows = 1000
	values := make([]*storage.Value, 0, numRows)
	for i := 0; i < numRows; i++ {
		values = append(values, s.genTestValue(int64(i)))
	}
	record, err := storage.ValueSerializer(values, schema)
	s.Require().NoError(err)
	defer record.Release()

	newWriter := func(alloc *compactionAlloactor, segmentSize int64) *MultiSegmentWriter {
		writer, err := NewMultiSegmentWriter(
			context.Background(),
			s.mockBinlogIO,
			alloc,
			segmentSize,
			schema,
			s.params,
			numRows,
			s.partitionID,
			s.collectionID,
			s.channel,
			s.batchSize,
			storage.WithStorageConfig(s.params.StorageConfig),
		)
		s.Require().NoError(err)
		return writer
	}
	segmentRows := func(writer *MultiSegmentWriter) []int64 {
		return lo.Map(writer.GetCompactionSegments(), func(seg *datapb.CompactionSegment, _ int) int64 {
			return seg.GetNumOfRows()
		})
	}

	// The size the writer counts for the whole record.
	probe := newWriter(NewCompactionAllocator(s.mockAlloc, s.mockAlloc), 1024*1024*1024)
	s.Require().NoError(probe.Write(record))
	recordBytes := probe.GetWrittenUncompressed()
	s.Require().NoError(probe.Close())
	s.Require().Equal([]int64{numRows}, segmentRows(probe))
	s.Require().Positive(recordBytes)
	segmentSize := int64(recordBytes) * 300 / numRows

	s.Run("a record larger than the segment size is split", func() {
		writer := newWriter(NewCompactionAllocator(s.mockAlloc, s.mockAlloc), segmentSize)
		ranges := make(map[int64]int64)
		next := 0
		s.Require().NoError(writer.write(record, func(segmentID int64, slice storage.Record, offset int) {
			s.Equal(next, offset)
			s.Positive(slice.Len())
			next = offset + slice.Len()
			ranges[segmentID] += int64(slice.Len())
		}))
		s.Equal(numRows, next)
		s.Require().NoError(writer.Close())

		segments := writer.GetCompactionSegments()
		s.Require().Len(segments, 4)
		var total int64
		for i, seg := range segments {
			total += seg.GetNumOfRows()
			// Every reported range is in the segment that took the rows.
			s.Equal(seg.GetNumOfRows(), ranges[seg.GetSegmentID()])
			if i < len(segments)-1 {
				s.InDelta(300, seg.GetNumOfRows(), 3)
			}
		}
		s.EqualValues(numRows, total)
	})
	s.Run("several records fill a segment to its size", func() {
		writer := newWriter(NewCompactionAllocator(s.mockAlloc, s.mockAlloc), segmentSize)
		for start := 0; start < numRows; start += 250 {
			part, err := storage.ValueSerializer(values[start:start+250], schema)
			s.Require().NoError(err)
			s.Require().NoError(writer.Write(part))
			part.Release()
		}
		s.Require().NoError(writer.Close())
		rows := segmentRows(writer)
		s.Require().Len(rows, 4)
		for _, n := range rows[:3] {
			s.InDelta(300, n, 3)
		}
		s.EqualValues(numRows, lo.Sum(rows))
	})
	s.Run("the row cap and the segment size both cut", func() {
		writer := newWriter(NewCompactionAllocator(s.mockAlloc, s.mockAlloc), segmentSize)
		writer.SetSegmentMaxRows(200)
		s.Require().NoError(writer.Write(record))
		s.Require().NoError(writer.Close())
		s.Equal([]int64{200, 200, 200, 200, 200}, segmentRows(writer))
	})
	s.Run("an exhausted segment ID budget keeps the rest in the last segment", func() {
		segmentAlloc := &testCompactionAllocator{failAllocOneAt: 3}
		writer := newWriter(NewCompactionAllocator(segmentAlloc, s.mockAlloc), segmentSize)
		s.Require().NoError(writer.Write(record))
		s.Require().NoError(writer.Close())
		rows := segmentRows(writer)
		s.Require().Len(rows, 2)
		s.InDelta(300, rows[0], 3)
		s.EqualValues(numRows, lo.Sum(rows))
	})
	s.Run("a record below the segment size is written whole", func() {
		writer := newWriter(NewCompactionAllocator(s.mockAlloc, s.mockAlloc), int64(recordBytes)*2)
		calls := 0
		s.Require().NoError(writer.write(record, func(_ int64, slice storage.Record, offset int) {
			calls++
			s.Equal(0, offset)
			s.Equal(numRows, slice.Len())
		}))
		s.Equal(1, calls)
		s.Require().NoError(writer.Close())
		s.Equal([]int64{numRows}, segmentRows(writer))
	})
}

// oneRecordReader returns one record and then io.EOF.
type oneRecordReader struct {
	record storage.Record
}

func (r *oneRecordReader) Next() (storage.Record, error) {
	if r.record == nil {
		return nil, io.EOF
	}
	record := r.record
	r.record = nil
	return record, nil
}

func (r *oneRecordReader) Close() error { return nil }

// The cut is made on the real size of the rows and not on their average, so
// an output exceeds the segment size by less than its last row however the
// row sizes are distributed within a batch.
func (s *MultiSegmentWriterSuite) TestWriteSplitsSkewedRecordOnSegmentSize() {
	schema := s.genSimpleSchema()
	const (
		numRows  = 1000
		longDoc  = 2000
		shortDoc = 10
	)
	build := func(docLen func(i int) int) storage.Record {
		values := make([]*storage.Value, 0, numRows)
		for i := 0; i < numRows; i++ {
			v := s.genTestValue(int64(i))
			v.Value.(map[int64]interface{})[101] = strings.Repeat("x", docLen(i))
			values = append(values, v)
		}
		record, err := storage.ValueSerializer(values, schema)
		s.Require().NoError(err)
		return record
	}
	newWriter := func(segmentSize int64) *MultiSegmentWriter {
		writer, err := NewMultiSegmentWriter(context.Background(), s.mockBinlogIO,
			NewCompactionAllocator(s.mockAlloc, s.mockAlloc), segmentSize, schema, s.params, numRows,
			s.partitionID, s.collectionID, s.channel, s.batchSize,
			storage.WithStorageConfig(s.params.StorageConfig))
		s.Require().NoError(err)
		return writer
	}
	// write writes the record and checks every output by the writer's own
	// byte counter.
	write := func(record storage.Record, segmentSize int64) []int64 {
		writer := newWriter(segmentSize)
		written, lastRow := map[int64]uint64{}, map[int64]uint64{}
		s.Require().NoError(writer.write(record, func(segmentID int64, slice storage.Record, _ int) {
			written[segmentID] = writer.GetWrittenUncompressed()
			lastRow[segmentID] = storage.RecordRangeSize(schema, slice, slice.Len()-1, slice.Len())
		}))
		s.Require().NoError(writer.Close())
		segments := writer.GetCompactionSegments()
		rows := make([]int64, 0, len(segments))
		for i, seg := range segments {
			id := seg.GetSegmentID()
			rows = append(rows, seg.GetNumOfRows())
			s.Less(written[id], uint64(segmentSize)+lastRow[id], "segment %d of %d", i, len(segments))
			if i < len(segments)-1 {
				s.GreaterOrEqual(written[id], uint64(segmentSize), "segment %d of %d", i, len(segments))
			}
		}
		s.EqualValues(numRows, lo.Sum(rows))
		return rows
	}

	half := func(first, second int) func(int) int {
		return func(i int) int {
			if i < numRows/2 {
				return first
			}
			return second
		}
	}
	for name, docLen := range map[string]func(int) int{
		"short rows first": half(shortDoc, longDoc),
		"long rows first":  half(longDoc, shortDoc),
	} {
		s.Run(name, func() {
			record := build(docLen)
			defer record.Release()
			total := storage.RecordRangeSize(schema, record, 0, numRows)
			s.GreaterOrEqual(len(write(record, int64(total)*28/50)), 2)
			s.GreaterOrEqual(len(write(record, int64(total)/5)), 5)
		})
	}
	s.Run("a single row larger than the segment size", func() {
		record := build(func(i int) int {
			if i == 300 {
				return 1 << 20
			}
			return shortDoc
		})
		defer record.Release()
		// The long row closes the segment it lands in.
		s.Equal([]int64{301, 699}, write(record, 512<<10))
	})
	s.Run("rows left by a delete filter", func() {
		record := build(half(shortDoc, longDoc))
		defer record.Release()
		// Delete every other row and all of the rows 600 to 699.
		keep := func(i int) bool { return i%2 == 0 && (i < 600 || i >= 700) }
		kept := lo.Filter(lo.Range(numRows), func(i, _ int) bool { return keep(i) })
		var keptBytes uint64
		for _, i := range kept {
			keptBytes += storage.RecordRangeSize(schema, record, i, i+1)
		}
		segmentSize := int64(keptBytes) / 3
		writer := newWriter(segmentSize)
		n, err := storage.MergeSort(64<<20, schema, []storage.RecordReader{&oneRecordReader{record: record}}, writer,
			func(_ storage.Record, _, i int) bool { return keep(i) }, []int64{100})
		s.Require().NoError(err)
		s.Equal(len(kept), n)
		s.Require().NoError(writer.Close())
		var offset int64
		segments := writer.GetCompactionSegments()
		s.Require().GreaterOrEqual(len(segments), 3)
		for _, seg := range segments {
			var size uint64
			for _, i := range kept[offset : offset+seg.GetNumOfRows()] {
				size += uint64(len(record.Column(101).(*array.String).Value(i)))
			}
			s.LessOrEqual(size, uint64(segmentSize)+longDoc)
			offset += seg.GetNumOfRows()
		}
		s.EqualValues(len(kept), offset)
	})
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

// Deferred Bloom filter sizing needs to account for row caps even when
// the bytes stay under the size target.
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

// The bloom filter of an output segment is sized for the rows the segment can
// hold, not for the rows of the whole plan.
func TestMultiSegmentWriterBloomFilterRows(t *testing.T) {
	w := &MultiSegmentWriter{maxRows: 89_000_000}
	assert.Equal(t, int64(89_000_000), w.bloomFilterRows(), "no row cut")
	w.SetSegmentMaxRows(4_000_000)
	assert.Equal(t, int64(4_000_000), w.bloomFilterRows())
	w.SetSegmentMaxRows(100_000_000)
	assert.Equal(t, int64(89_000_000), w.bloomFilterRows(), "a plan smaller than the cut")
}
