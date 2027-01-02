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
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory/mallocator"
	"github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/file"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// newDeltalogOneFieldReader creates a reader for the old single-field deltalog format
func newDeltalogOneFieldReader(blobs []*Blob) (*DeserializeReaderImpl[*DeleteLog], error) {
	reader := newIterativeCompositeBinlogRecordReader(
		&schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					DataType: schemapb.DataType_VarChar,
				},
			},
		},
		nil,
		MakeBlobsReader(blobs))
	return NewDeserializeReader(reader, deserializeSingleFieldDeletes), nil
}

func deserializeSingleFieldDeletes(r Record, entries []*DeleteLog) error {
	values, ok := r.Column(0).(*array.String)
	if !ok || values.NullN() != 0 {
		return merr.WrapErrDataIntegrityMsg("invalid single-field deltalog column")
	}
	for i := range entries {
		if entries[i] == nil {
			entries[i] = &DeleteLog{}
		}
		if err := entries[i].Parse(values.Value(i)); err != nil {
			return err
		}
	}
	return nil
}

// Both legacy encodings upload one contiguous blob. Reserve the header
// before writing Parquet so finalizing a multi-piece log only copies its
// header. The decimal original size is the only variable-length field.
type deltalogBuffer struct {
	bytes.Buffer
	descriptor   *descriptorEvent
	payloadStart int
}

func (b *deltalogBuffer) reserve(de *descriptorEvent) error {
	b.descriptor = de
	if err := b.writeHeader(&b.Buffer, math.MaxInt, 0); err != nil {
		return err
	}
	b.payloadStart = b.Len()
	return nil
}

func (b *deltalogBuffer) writeHeader(w io.Writer, originalSize, payloadSize int) error {
	if err := binary.Write(w, common.Endian, MagicNumber); err != nil {
		return err
	}
	b.descriptor.AddExtra(originalSizeKey, strconv.Itoa(originalSize))
	if err := b.descriptor.Write(w); err != nil {
		return err
	}
	eh := newEventHeader(DeleteEventType)
	ev := newDeleteEventData()
	ev.StartTimestamp, ev.EndTimestamp = 1, 1
	length := payloadSize + int(eh.GetMemoryUsageInBytes()) + binary.Size(ev)
	if length > math.MaxInt32 {
		return merr.WrapErrStorageMsg("deltalog event length %d exceeds int32", length)
	}
	eh.EventLength = int32(length)
	if err := eh.Write(w); err != nil {
		return err
	}
	return ev.WriteEventData(w)
}

func (b *deltalogBuffer) finalize(rows int64, size uint64) (*Blob, error) {
	var header bytes.Buffer
	if err := b.writeHeader(&header, int(size), b.Len()-b.payloadStart); err != nil {
		return nil, err
	}
	data := b.Bytes()[b.payloadStart-header.Len():]
	copy(data, header.Bytes())
	return &Blob{Value: data, RowNum: rows, MemorySize: int64(size)}, nil
}

// DeltalogStreamWriter writes deltalog in the old JSON format
type DeltalogStreamWriter struct {
	collectionID UniqueID
	partitionID  UniqueID
	segmentID    UniqueID
	fieldSchema  *schemapb.FieldSchema

	buf                 deltalogBuffer
	fw                  *file.Writer
	column              *file.ByteArrayColumnChunkWriter
	values              []parquet.ByteArray
	levels              []int16
	numRows             int64
	writtenUncompressed uint64
}

func (dsw *DeltalogStreamWriter) GetRecordWriter() (RecordWriter, error) {
	if dsw.fw != nil {
		return dsw, nil
	}
	// JSON deletes are a single high-cardinality column. Neither dictionary
	// encoding nor retaining borrowed strings for min/max helps a delete scan.
	props := getFieldWriterProps(dsw.fieldSchema, parquet.WithAllocator(mallocator.NewMallocator()),
		parquet.WithDictionaryDefault(false), parquet.WithStats(false))
	schema := arrow.NewSchema([]arrow.Field{{
		Name: strconv.FormatInt(dsw.fieldSchema.FieldID, 10), Type: arrow.BinaryTypes.String, Nullable: true,
	}}, nil)
	pqSchema, err := pqarrow.ToParquet(schema, props, pqarrow.DefaultWriterProps())
	if err != nil {
		return nil, err
	}
	de := NewBaseDescriptorEvent(dsw.collectionID, dsw.partitionID, dsw.segmentID)
	de.PayloadDataType = dsw.fieldSchema.DataType
	if err := dsw.buf.reserve(de); err != nil {
		return nil, err
	}
	fw := file.NewParquetWriter(&dsw.buf, pqSchema.Root(), file.WithWriterProps(props))
	column, err := fw.AppendRowGroup().NextColumn()
	if err != nil {
		fw.Close()
		return nil, err
	}
	dsw.fw = fw
	dsw.column = column.(*file.ByteArrayColumnChunkWriter)
	return dsw, nil
}

func (dsw *DeltalogStreamWriter) Write(r Record) error {
	return dsw.writeJSON(r.Column(common.RowIDField).(*array.String), nil)
}

// WriteBatch consumes the strings synchronously. Reuse only the descriptors
// across batches, never the bytes owned by the input record.
func (dsw *DeltalogStreamWriter) writeJSON(values *array.String, rows []int) error {
	n := len(rows)
	if rows == nil {
		n = values.Len()
	}
	dsw.values = slices.Grow(dsw.values[:0], n)[:n]
	defer clear(dsw.values)
	dsw.levels = slices.Grow(dsw.levels[:0], n)[:n]
	data := values.ValueBytes()
	offsets := values.ValueOffsets()
	size := (n+1)*4 + (n+7)/8
	for i := range n {
		row := i
		if rows != nil {
			row = rows[i]
		}
		v := data[offsets[row]-offsets[0] : offsets[row+1]-offsets[0]]
		dsw.values[i] = v
		dsw.levels[i] = 1
		size += len(v)
	}
	if _, err := dsw.column.WriteBatch(dsw.values, dsw.levels, nil); err != nil {
		return err
	}
	dsw.numRows += int64(n)
	dsw.writtenUncompressed += uint64(size)
	return nil
}

func (dsw *DeltalogStreamWriter) GetWrittenUncompressed() uint64 {
	return dsw.writtenUncompressed
}

func (dsw *DeltalogStreamWriter) Close() error {
	return errors.Join(dsw.column.Close(), dsw.fw.Close())
}

func (dsw *DeltalogStreamWriter) Finalize() (*Blob, error) {
	if dsw.fw == nil {
		return nil, io.ErrUnexpectedEOF
	}
	if err := dsw.Close(); err != nil {
		return nil, err
	}

	return dsw.buf.finalize(dsw.numRows, dsw.writtenUncompressed)
}

func newDeltalogStreamWriter(collectionID, partitionID, segmentID UniqueID) *DeltalogStreamWriter {
	return &DeltalogStreamWriter{
		collectionID: collectionID,
		partitionID:  partitionID,
		segmentID:    segmentID,
		fieldSchema: &schemapb.FieldSchema{
			FieldID:  common.RowIDField,
			Name:     "delta",
			DataType: schemapb.DataType_String,
		},
	}
}

func newDeltalogSerializeWriter(eventWriter *DeltalogStreamWriter, batchSize int) (*SerializeWriterImpl[*DeleteLog], error) {
	rw, err := eventWriter.GetRecordWriter()
	if err != nil {
		return nil, err
	}
	return NewSerializeRecordWriter(rw, func(v []*DeleteLog) (Record, error) {
		builder := array.NewStringBuilder(mallocator.NewMallocator())
		defer builder.Release()
		builder.Reserve(len(v))

		// Append copies the JSON into Arrow, so each row can reuse the same
		// encoding scratch. Omit the newline added by Encoder.Encode.
		var row bytes.Buffer
		encoder := json.NewEncoder(&row)
		for _, entry := range v {
			row.Reset()
			if err := encoder.Encode(entry); err != nil {
				return nil, err
			}
			builder.BinaryBuilder.Append(bytes.TrimSuffix(row.Bytes(), []byte("\n")))
		}
		return jsonDeleteRecord(builder), nil
	}, batchSize), nil
}

func jsonDeleteRecord(builder *array.StringBuilder) Record {
	values := builder.NewArray()
	defer values.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "delta", Type: arrow.BinaryTypes.String}}, nil)
	return NewSimpleArrowRecord(array.NewRecord(schema, []arrow.Array{values}, int64(values.Len())), map[FieldID]int{0: 0})
}

var _ RecordReader = (*simpleArrowRecordReader)(nil)

// simpleArrowRecordReader reads simple arrow records from blobs
type simpleArrowRecordReader struct {
	blobs []*Blob

	blobPos int
	rr      array.RecordReader
	closer  func()
}

func (crr *simpleArrowRecordReader) iterateNextBatch() error {
	if crr.closer != nil {
		crr.closer()
		crr.closer = nil
	}

	crr.blobPos++
	if crr.blobPos >= len(crr.blobs) {
		return io.EOF
	}

	reader, err := NewBinlogReader(crr.blobs[crr.blobPos].Value)
	if err != nil {
		return err
	}

	er, err := reader.NextEventReader()
	if err != nil {
		return err
	}
	rr, err := er.GetArrowRecordReader()
	if err != nil {
		return err
	}
	crr.rr = rr
	crr.closer = func() {
		crr.rr.Release()
		er.Close()
		reader.Close()
	}

	return nil
}

func (crr *simpleArrowRecordReader) Next() (Record, error) {
	if crr.rr == nil {
		if len(crr.blobs) == 0 {
			return nil, io.EOF
		}
		crr.blobPos = -1
		if err := crr.iterateNextBatch(); err != nil {
			return nil, err
		}
	}

	// a fresh wrapper per batch: a Retain()ed record must stay valid across Next()
	composeRecord := func() (Record, bool) {
		if ok := crr.rr.Next(); !ok {
			return nil, false
		}
		record := crr.rr.Record()
		field2Col := make(map[FieldID]int, len(record.Schema().Fields()))
		for i := range record.Schema().Fields() {
			field2Col[FieldID(i)] = i
		}
		return NewSimpleArrowRecord(record, field2Col), true
	}

	for {
		if rec, ok := composeRecord(); ok {
			return rec, nil
		}
		// Next()==false means either batch exhaustion or a read error;
		// pqarrow stores io.EOF in Err() on normal exhaustion
		if err := crr.rr.Err(); err != nil && err != io.EOF {
			return nil, merr.WrapErrDataIntegrity(err, "read deltalog record batch")
		}
		if err := crr.iterateNextBatch(); err != nil {
			return nil, err
		}
	}
}

func (crr *simpleArrowRecordReader) SetNeededFields(_ typeutil.Set[int64]) {
	// no-op for simple arrow record reader
}

func (crr *simpleArrowRecordReader) Close() error {
	if crr.closer != nil {
		crr.closer()
		crr.closer = nil
	}
	return nil
}

func newSimpleArrowRecordReader(blobs []*Blob) (*simpleArrowRecordReader, error) {
	return &simpleArrowRecordReader{
		blobs: blobs,
	}, nil
}

// MultiFieldDeltalogStreamWriter writes deltalog in the new multi-field parquet format
type MultiFieldDeltalogStreamWriter struct {
	collectionID UniqueID
	partitionID  UniqueID
	segmentID    UniqueID
	pkType       schemapb.DataType

	buf deltalogBuffer
	rw  *multiFieldRecordWriter
}

func newMultiFieldDeltalogStreamWriter(collectionID, partitionID, segmentID UniqueID, pkType schemapb.DataType) *MultiFieldDeltalogStreamWriter {
	return &MultiFieldDeltalogStreamWriter{
		collectionID: collectionID,
		partitionID:  partitionID,
		segmentID:    segmentID,
		pkType:       pkType,
	}
}

func (dsw *MultiFieldDeltalogStreamWriter) GetRecordWriter() (RecordWriter, error) {
	if dsw.rw != nil {
		return dsw.rw, nil
	}
	pkArrowType, err := ArrowTypeForField(&schemapb.FieldSchema{DataType: dsw.pkType})
	if err != nil {
		return nil, err
	}

	fieldIDs := []FieldID{common.RowIDField, common.TimeStampField} // Not used.
	fields := []arrow.Field{
		{
			Name:     "pk",
			Type:     pkArrowType,
			Nullable: false,
		},
		{
			Name:     "ts",
			Type:     arrow.PrimitiveTypes.Int64,
			Nullable: false,
		},
	}

	de := NewBaseDescriptorEvent(dsw.collectionID, dsw.partitionID, dsw.segmentID)
	de.PayloadDataType = schemapb.DataType_Int64
	de.AddExtra(version, MultiField)
	if err := dsw.buf.reserve(de); err != nil {
		return nil, err
	}
	rw, err := newMultiFieldRecordWriter(fieldIDs, fields, &dsw.buf)
	if err != nil {
		return nil, err
	}
	dsw.rw = rw
	return rw, nil
}

func (dsw *MultiFieldDeltalogStreamWriter) Finalize() (*Blob, error) {
	if dsw.rw == nil {
		return nil, io.ErrUnexpectedEOF
	}
	if err := dsw.rw.Close(); err != nil {
		return nil, err
	}
	return dsw.buf.finalize(int64(dsw.rw.numRows), dsw.rw.writtenUncompressed)
}

func newDeltalogMultiFieldWriter(eventWriter *MultiFieldDeltalogStreamWriter, batchSize int) (*SerializeWriterImpl[*DeleteLog], error) {
	rw, err := eventWriter.GetRecordWriter()
	if err != nil {
		return nil, err
	}
	return NewSerializeRecordWriter[*DeleteLog](rw, func(v []*DeleteLog) (Record, error) {
		pkArrowType, err := ArrowTypeForField(&schemapb.FieldSchema{DataType: schemapb.DataType(v[0].PkType)})
		if err != nil {
			return nil, err
		}
		fields := []arrow.Field{
			{
				Name:     "pk",
				Type:     pkArrowType,
				Nullable: false,
			},
			{
				Name:     "ts",
				Type:     arrow.PrimitiveTypes.Int64,
				Nullable: false,
			},
		}
		arrowSchema := arrow.NewSchema(fields, nil)
		builder := array.NewRecordBuilder(mallocator.NewMallocator(), arrowSchema)
		defer builder.Release()

		pkType := schemapb.DataType(v[0].PkType)
		switch pkType {
		case schemapb.DataType_Int64:
			pb := builder.Field(0).(*array.Int64Builder)
			for _, vv := range v {
				pk := vv.Pk.GetValue().(int64)
				pb.Append(pk)
			}
		case schemapb.DataType_VarChar:
			pb := builder.Field(0).(*array.StringBuilder)
			for _, vv := range v {
				pk := vv.Pk.GetValue().(string)
				pb.Append(pk)
			}
		default:
			return nil, merr.WrapErrServiceInternalMsg("unexpected pk type %v", v[0].PkType)
		}

		for _, vv := range v {
			builder.Field(1).(*array.Int64Builder).Append(int64(vv.Ts))
		}

		field2Col := map[FieldID]int{
			common.RowIDField:     0,
			common.TimeStampField: 1,
		}
		return NewSimpleArrowRecord(builder.NewRecord(), field2Col), nil
	}, batchSize), nil
}

func newDeltalogMultiFieldReader(blobs []*Blob) (*DeserializeReaderImpl[*DeleteLog], error) {
	reader, err := newSimpleArrowRecordReader(blobs)
	if err != nil {
		return nil, err
	}
	return NewDeserializeReader(reader, func(r Record, v []*DeleteLog) error {
		rec, ok := r.(*simpleArrowRecord)
		if !ok {
			return merr.WrapErrServiceInternalMsg("can not cast to simple arrow record")
		}
		fields := rec.r.Schema().Fields()
		switch fields[0].Type.ID() {
		case arrow.INT64:
			arr := r.Column(0).(*array.Int64)
			for j := 0; j < r.Len(); j++ {
				if v[j] == nil {
					v[j] = &DeleteLog{}
				}
				v[j].Pk = NewInt64PrimaryKey(arr.Value(j))
			}
		case arrow.STRING:
			arr := r.Column(0).(*array.String)
			for j := 0; j < r.Len(); j++ {
				if v[j] == nil {
					v[j] = &DeleteLog{}
				}
				v[j].Pk = NewVarCharPrimaryKey(arr.Value(j))
			}
		default:
			return merr.WrapErrServiceInternalMsg("unexpected delta log pkType %v", fields[0].Type.Name())
		}

		arr := r.Column(1).(*array.Int64)
		for j := 0; j < r.Len(); j++ {
			v[j].Ts = uint64(arr.Value(j))
		}
		return nil
	}), nil
}

// newDeltalogDeserializeReader is the entry point for the delta log reader.
// It includes newDeltalogOneFieldReader, which uses the existing log format with only one column in a log file,
// and newDeltalogMultiFieldReader, which uses the new format and supports multiple fields in a log file.
func newDeltalogDeserializeReader(blobs []*Blob) (*DeserializeReaderImpl[*DeleteLog], error) {
	if supportMultiFieldFormat(blobs) {
		return newDeltalogMultiFieldReader(blobs)
	}
	return newDeltalogOneFieldReader(blobs)
}

// supportMultiFieldFormat checks delta log description data to see if it is the format with
// pk and ts column separately
func supportMultiFieldFormat(blobs []*Blob) bool {
	if len(blobs) > 0 {
		reader, err := NewBinlogReader(blobs[0].Value)
		if err != nil {
			return false
		}
		defer reader.Close()
		version := reader.Extras[version]
		return version != nil && version.(string) == MultiField
	}
	return false
}

// CreateDeltalogReader creates a deltalog reader based on the format version
func CreateDeltalogReader(blobs []*Blob) (*DeserializeReaderImpl[*DeleteLog], error) {
	return newDeltalogDeserializeReader(blobs)
}

// createDeltalogWriter creates a deltalog writer based on the configured format
func createDeltalogWriter(collectionID, partitionID, segmentID UniqueID, pkType schemapb.DataType, batchSize int, format string,
) (*SerializeWriterImpl[*DeleteLog], func() (*Blob, error), error) {
	switch format {
	case "json":
		eventWriter := newDeltalogStreamWriter(collectionID, partitionID, segmentID)
		writer, err := newDeltalogSerializeWriter(eventWriter, batchSize)
		return writer, eventWriter.Finalize, err
	case "parquet":
		eventWriter := newMultiFieldDeltalogStreamWriter(collectionID, partitionID, segmentID, pkType)
		writer, err := newDeltalogMultiFieldWriter(eventWriter, batchSize)
		return writer, eventWriter.Finalize, err
	default:
		return nil, nil, merr.WrapErrParameterInvalid("unsupported deltalog format %s", format)
	}
}

type LegacyDeltalogWriter struct {
	jsonWriter          *DeltalogStreamWriter
	path                string
	pkType              schemapb.DataType
	writer              *SerializeWriterImpl[*DeleteLog]
	finalizer           func() (*Blob, error)
	writtenUncompressed uint64

	uploader uploaderFn
}

var _ RecordWriter = (*LegacyDeltalogWriter)(nil)

func NewLegacyDeltalogWriter(
	collectionID, partitionID, segmentID, logID UniqueID, pkType schemapb.DataType, uploader uploaderFn, path string,
) (*LegacyDeltalogWriter, error) {
	format := paramtable.Get().DataNodeCfg.DeltalogFormat.GetValue()
	writer, finalizer, err := createDeltalogWriter(collectionID, partitionID, segmentID, pkType, 4096, format)
	if err != nil {
		return nil, err
	}

	jsonWriter, _ := writer.rw.(*DeltalogStreamWriter)
	return &LegacyDeltalogWriter{
		jsonWriter: jsonWriter,
		path:       path,
		pkType:     pkType,
		writer:     writer,
		finalizer:  finalizer,
		uploader:   uploader,
	}, nil
}

// Flush prior typed deletes before forwarding a JSON batch from the same log.
func (w *LegacyDeltalogWriter) writeJSON(values *array.String, rows []int) error {
	if err := w.writer.Flush(); err != nil {
		return err
	}
	return w.jsonWriter.writeJSON(values, rows)
}

func (w *LegacyDeltalogWriter) Write(rec Record) error {
	if r, ok := rec.(*simpleArrowRecord); ok && w.jsonWriter != nil {
		if col, exists := r.field2Col[deleteJSONField]; exists && r.r.Column(col).NullN() == 0 {
			raw := r.r.Column(col).(*array.String)
			if err := w.writeJSON(raw, nil); err != nil {
				return err
			}
			w.writtenUncompressed += rec.Column(0).Data().SizeInBytes() + rec.Column(1).Data().SizeInBytes()
			return nil
		}
	}
	newDeleteLog := func(i int) (*DeleteLog, error) {
		ts := Timestamp(rec.Column(1).(*array.Int64).Value(i))
		switch w.pkType {
		case schemapb.DataType_Int64:
			pk := NewInt64PrimaryKey(rec.Column(0).(*array.Int64).Value(i))
			return NewDeleteLog(pk, ts), nil
		case schemapb.DataType_VarChar:
			pk := NewVarCharPrimaryKey(rec.Column(0).(*array.String).Value(i))
			return NewDeleteLog(pk, ts), nil
		default:
			return nil, merr.WrapErrServiceInternalMsg("unexpected pk type %v", w.pkType)
		}
	}

	for i := range rec.Len() {
		deleteLog, err := newDeleteLog(i)
		if err != nil {
			return err
		}
		err = w.writer.WriteValue(deleteLog)
		if err != nil {
			return err
		}
	}
	w.writtenUncompressed += (rec.Column(0).Data().SizeInBytes() + rec.Column(1).Data().SizeInBytes())
	return nil
}

func (w *LegacyDeltalogWriter) Close() error {
	err := w.writer.Close()
	if err != nil {
		return err
	}
	blob, err := w.finalizer()
	if err != nil {
		return err
	}

	return w.uploader(context.Background(), map[string][]byte{w.path: blob.Value})
}

func (w *LegacyDeltalogWriter) GetWrittenUncompressed() uint64 {
	return w.writtenUncompressed
}

// DeleteBatch borrows the current record until the visitor returns. Keeping the
// original JSON lets a legacy output copy selected values without re-encoding.
type DeleteBatch struct {
	Pks []PrimaryKey
	Tss []Timestamp
	raw *array.String
}

// VisitDeltalog decodes one batch at a time. The caller owns the reader.
func VisitDeltalog(ctx context.Context, reader RecordReader, pkType schemapb.DataType, visit func(*DeleteBatch) error) error {
	legacy, jsonLog := reader.(*deleteLogToRecordReader)
	if jsonLog {
		reader = legacy.reader.rr
	}
	var batch DeleteBatch
	var keys []Int64PrimaryKey
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec, err := reader.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		n := rec.Len()
		if n == 0 {
			continue
		}
		batch.Pks = slices.Grow(batch.Pks[:0], n)[:n]
		batch.Tss = slices.Grow(batch.Tss[:0], n)[:n]
		if pkType == schemapb.DataType_Int64 {
			keys = slices.Grow(keys[:0], n)[:n]
		}
		if jsonLog {
			values, ok := rec.Column(0).(*array.String)
			if !ok || values.NullN() != 0 {
				return merr.WrapErrDataIntegrityMsg("invalid single-field deltalog column")
			}
			batch.raw = values
			for i := range n {
				var entry DeleteLog
				var key *Int64PrimaryKey
				if keys != nil {
					key = &keys[i]
				}
				value := values.Value(i)
				// Old "pk,ts" rows must be re-encoded as JSON on write.
				if !strings.HasPrefix(value, "{") {
					batch.raw = nil
				}
				if err := entry.parse(value, key); err != nil {
					return err
				}
				if entry.Pk.Type() != pkType {
					return merr.WrapErrDataIntegrityMsg("unexpected delete key type %s", entry.Pk.Type())
				}
				batch.Pks[i], batch.Tss[i] = entry.Pk, entry.Ts
			}
		} else {
			timestamps := rec.Column(1).(*array.Int64)
			switch pkType {
			case schemapb.DataType_Int64:
				values := rec.Column(0).(*array.Int64)
				for i := range n {
					keys[i].Value = values.Value(i)
					batch.Pks[i] = &keys[i]
				}
			case schemapb.DataType_VarChar:
				values := rec.Column(0).(*array.String)
				for i := range n {
					batch.Pks[i] = &VarCharPrimaryKey{Value: values.Value(i)}
				}
			default:
				return merr.WrapErrParameterInvalidMsg("unsupported pk type: %v", pkType)
			}
			for i := range n {
				batch.Tss[i] = Timestamp(timestamps.Value(i))
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(&batch); err != nil {
			return err
		}
	}
}

// AppendBatchTo makes an owned copy for callers that need all deletes.
func (b *DeleteBatch) AppendBatchTo(data *DeleteData) {
	if len(b.Pks) == 0 {
		return
	}
	var keys []Int64PrimaryKey
	if _, ok := b.Pks[0].(*Int64PrimaryKey); ok {
		keys = make([]Int64PrimaryKey, len(b.Pks))
	}
	for i, pk := range b.Pks {
		switch v := pk.(type) {
		case *Int64PrimaryKey:
			keys[i] = *v
			data.Append(&keys[i], b.Tss[i])
		case *VarCharPrimaryKey:
			data.Append(NewVarCharPrimaryKey(v.Value), b.Tss[i])
		}
	}
}

// WriteSelected consumes rows synchronously. Only the writer's own encoded
// data can survive the next read. A mixed input may already have buffered
// typed deletes, which must precede these raw JSON rows.
func (b *DeleteBatch) WriteSelected(writer RecordWriter, rows []int) error {
	if len(rows) == 0 {
		return nil
	}
	if w, ok := writer.(*LegacyDeltalogWriter); ok && w.jsonWriter != nil && b.raw != nil {
		if err := w.writeJSON(b.raw, rows); err != nil {
			return err
		}
		w.writtenUncompressed += uint64(len(rows)) * 8
		if w.pkType == schemapb.DataType_Int64 {
			w.writtenUncompressed += uint64(len(rows)) * 8
		} else {
			w.writtenUncompressed += uint64(len(rows)+1) * 4
			for _, row := range rows {
				w.writtenUncompressed += uint64(len(b.Pks[row].(*VarCharPrimaryKey).Value))
			}
		}
		return nil
	}
	record, _, _, err := buildDeleteRecord(b.Pks, b.Tss, rows, nil)
	if err != nil {
		return err
	}
	defer record.Release()
	return writer.Write(record)
}

// deleteLogToRecordReader wraps a DeserializeReaderImpl[*DeleteLog] and converts
// DeleteLog entries to Records with pk and ts columns for use by common.readFromReader.
type deleteLogToRecordReader struct {
	reader  *DeserializeReaderImpl[*DeleteLog]
	pkType  schemapb.DataType
	current Record
}

func (r *deleteLogToRecordReader) Next() (Record, error) {
	// The decoder already supplies complete batches. Converting one at a time
	// avoids retaining every decoded delete until the entire log reaches EOF.
	if r.current != nil {
		r.current.Release()
		r.current = nil
	}
	deleteLogs, err := r.reader.nextBatch()
	if err != nil {
		return nil, err
	}

	for _, dl := range deleteLogs {
		if dl.Pk.Type() != r.pkType {
			return nil, merr.WrapErrDataIntegrityMsg("unexpected delete key type %s", dl.Pk.Type())
		}
	}

	// Build Arrow arrays from DeleteLog entries
	allocator := mallocator.NewMallocator()
	numRows := len(deleteLogs)

	var pkArray arrow.Array
	switch r.pkType {
	case schemapb.DataType_Int64:
		builder := array.NewInt64Builder(allocator)
		defer builder.Release()
		for _, dl := range deleteLogs {
			builder.Append(dl.Pk.GetValue().(int64))
		}
		pkArray = builder.NewArray()
	case schemapb.DataType_VarChar:
		builder := array.NewStringBuilder(allocator)
		defer builder.Release()
		for _, dl := range deleteLogs {
			builder.Append(dl.Pk.GetValue().(string))
		}
		pkArray = builder.NewArray()
	default:
		return nil, merr.WrapErrParameterInvalidMsg("unsupported pk type: %v", r.pkType)
	}

	tsBuilder := array.NewInt64Builder(allocator)
	defer tsBuilder.Release()
	for _, dl := range deleteLogs {
		tsBuilder.Append(int64(dl.Ts))
	}
	tsArray := tsBuilder.NewArray()

	// Create arrow schema
	var pkFieldType arrow.DataType
	if r.pkType == schemapb.DataType_Int64 {
		pkFieldType = arrow.PrimitiveTypes.Int64
	} else {
		pkFieldType = arrow.BinaryTypes.String
	}

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "pk", Type: pkFieldType, Nullable: false},
		{Name: "ts", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}, nil)

	record := array.NewRecord(schema, []arrow.Array{pkArray, tsArray}, int64(numRows))
	pkArray.Release()
	tsArray.Release()

	field2Col := map[FieldID]int{
		0: 0, // pk column
		1: 1, // ts column
	}

	r.current = NewSimpleArrowRecord(record, field2Col)
	return r.current, nil
}

func (r *deleteLogToRecordReader) SetNeededFields(_ typeutil.Set[int64]) {}

func (r *deleteLogToRecordReader) Close() error {
	if r.current != nil {
		r.current.Release()
		r.current = nil
	}
	return r.reader.Close()
}

func NewLegacyDeltalogReader(ctx context.Context, pkField *schemapb.FieldSchema, downloader downloaderFn, paths []string) (RecordReader, error) {
	if len(paths) == 0 {
		return newSimpleArrowRecordReader(nil)
	}

	// Download all blobs first
	blobData, err := downloader(ctx, paths)
	if err != nil {
		return nil, err
	}

	blobs := make([]*Blob, len(paths))
	for i, path := range paths {
		blobs[i] = &Blob{Key: path, Value: blobData[i]}
	}

	// Check if this is the multi-field format (parquet with pk+ts columns)
	if supportMultiFieldFormat(blobs) {
		return newSimpleArrowRecordReader(blobs)
	}

	// JSON format: use DeserializeReader and wrap it to produce pk/ts records
	deserializeReader, err := newDeltalogOneFieldReader(blobs)
	if err != nil {
		return nil, err
	}

	return &deleteLogToRecordReader{
		reader: deserializeReader,
		pkType: pkField.GetDataType(),
	}, nil
}
