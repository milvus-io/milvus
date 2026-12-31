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
	"cmp"
	"context"
	"io"
	"math"
	"slices"
	"strconv"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// newPackedBinlogReader reads every V2 column group from its own list of files
// and joins the groups by row number.
//
// Column groups can come from different writes. A backfill adds one later, and
// its files need not end at the same rows. The packed reader cannot open such a
// mix: it finds columns through the footer of the first file, which only lists
// the groups of its own write, and returns NULL for all others.
func newPackedBinlogReader(ctx context.Context, binlogs []*datapb.FieldBinlog, schema *schemapb.CollectionSchema,
	opts *rwOptions, plugin *indexcgopb.StoragePluginContext,
) (RecordReader, error) {
	arrowSchema, err := ConvertToArrowSchema(schema, true)
	if err != nil {
		return nil, err
	}
	r := &packedBinlogReader{ctx: ctx, schema: arrowSchema, index: make(map[FieldID]int16)}
	for i, field := range typeutil.GetAllFieldSchemas(schema) {
		r.index[field.GetFieldID()] = int16(i)
	}

	// The metadata decides which group supplies a field. Another file can still
	// hold an old copy of a column that was backfilled again.
	groups := slices.Clone(binlogs)
	slices.SortFunc(groups, func(a, b *datapb.FieldBinlog) int { return cmp.Compare(a.GetFieldID(), b.GetFieldID()) })
	declared := make(map[FieldID]*datapb.FieldBinlog)
	for _, group := range groups {
		for _, id := range group.GetChildFields() {
			declared[id] = group
		}
	}
	files := 0
	for _, group := range groups {
		stream := &packedColumnStream{group: group, columns: make(map[FieldID]int16)}
		for id, pos := range r.index {
			// Groups from 2.6.0, 2.6.1 or a restored backup have no ChildFields.
			// They can hold any field that no other group declares.
			owner, ok := declared[id]
			if owner == group || (!ok && len(group.GetChildFields()) == 0) {
				stream.columns[id] = pos
			}
		}
		if len(stream.columns) > 0 {
			r.streams = append(r.streams, stream)
			files += len(group.GetBinlogs())
		}
	}
	if len(r.streams) == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("no column group stores any of the requested fields")
	}

	// Without parallel reads, every group has one file open. With them, the groups
	// share the limit, so one that holds most of the data can use all the workers.
	parallel := opts.chunkReadConcurrency > 1
	limit := len(r.streams)
	var readerOpts []packed.ReaderOption
	if parallel {
		limit = max(1, min(files, opts.chunkReadConcurrency))
		readerOpts = append(readerOpts, packed.WithEagerPrebuffer())
	}
	slots := make(chan struct{}, limit)
	buffer := opts.bufferSize
	if buffer <= 0 {
		buffer = packed.DefaultReadBufferSize
	}
	// A group gets the share of the buffer that it has of the data, so that small
	// groups do not take it away from the vectors. A backfilled group has no
	// recorded size and gets an equal share.
	equal := float64(buffer) / float64(len(r.streams))
	rest, total := float64(buffer), 0.0
	sizes := make([]float64, len(r.streams))
	for i, stream := range r.streams {
		for _, log := range stream.group.GetBinlogs() {
			sizes[i] += float64(log.GetMemorySize())
		}
		if sizes[i] == 0 {
			rest -= equal
		}
		total += sizes[i]
	}
	for i, stream := range r.streams {
		logs := stream.group.GetBinlogs()
		share := equal
		if sizes[i] > 0 {
			share = rest * sizes[i] / total
		}
		if parallel {
			share /= float64(max(1, min(limit, len(logs))))
		}
		fileBuffer := max(1, int64(share))
		open := func(i int) (RecordReader, error) {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			path := logs[i].GetLogPath()
			reader, err := packed.NewPackedColumnReader(path, fileBuffer, opts.storageConfig, plugin, readerOpts...)
			if err != nil {
				<-slots
				return nil, merr.Wrapf(err, "open packed file %s", path)
			}
			return &packedColumnFile{PackedReader: reader, path: path, slots: slots}, nil
		}
		if parallel {
			reader := newParallelChunkRecordReader(ctx, len(logs), limit, open)
			reader.start() // so that no group waits for the one before it
			stream.reader = reader
			continue
		}
		next := 0
		stream.reader = &IterativeRecordReader{iterate: func() (RecordReader, error) {
			if next == len(logs) {
				return nil, io.EOF
			}
			reader, err := open(next)
			if err == nil {
				next++
			}
			return reader, err
		}}
	}
	return r, nil
}

// packedColumnFile reads one file of a column group with all its stored columns.
type packedColumnFile struct {
	*packed.PackedReader
	path  string
	index map[FieldID]int
	slots chan struct{} // the open file holds one slot
}

func (f *packedColumnFile) Next() (Record, error) {
	rec, err := f.ReadNext()
	if err == io.EOF {
		return nil, err
	}
	if err != nil {
		return nil, merr.Wrapf(err, "read packed file %s", f.path)
	}
	if f.index == nil {
		index := make(map[FieldID]int, rec.NumCols())
		for i, field := range rec.Schema().Fields() {
			raw, _ := field.Metadata.GetValue(packed.ArrowFieldIdMetadataKey)
			id, err := strconv.ParseInt(raw, 10, 64)
			if err != nil {
				return nil, merr.WrapErrDataIntegrityMsg("invalid packed field ID %q", raw)
			}
			index[id] = i
		}
		f.index = index
	}
	return NewSimpleArrowRecord(rec, f.index), nil
}

func (f *packedColumnFile) Close() error {
	if f.slots != nil {
		defer func(slots chan struct{}) { <-slots }(f.slots)
		f.slots = nil
	}
	return f.PackedReader.Close()
}

// packedColumnStream is the read position in one column group.
type packedColumnStream struct {
	group   *datapb.FieldBinlog
	columns map[FieldID]int16 // the requested fields this group can supply
	reader  RecordReader
	record  *simpleArrowRecord
	offset  int
	rows    int // read from the files so far
}

// advance reads the next batch once the current one is used up. It reports false
// at the end of the group.
func (s *packedColumnStream) advance(ctx context.Context) (bool, error) {
	for s.record == nil || s.offset == s.record.Len() {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		record, err := s.reader.Next()
		if err == io.EOF {
			s.record = nil
			return false, nil
		}
		if err != nil {
			return false, err
		}
		s.record, s.offset = record.(*simpleArrowRecord), 0
		s.rows += s.record.Len()
	}
	return true, nil
}

type packedBinlogReader struct {
	ctx     context.Context
	schema  *arrow.Schema
	index   map[FieldID]int16
	streams []*packedColumnStream
	current *compositeRecord
}

func (r *packedBinlogReader) Next() (Record, error) {
	r.releaseCurrent()
	var open, ended *packedColumnStream
	rows := math.MaxInt
	for _, s := range r.streams {
		more, err := s.advance(r.ctx)
		if err != nil {
			return nil, err
		}
		if more {
			open, rows = s, min(rows, s.record.Len()-s.offset)
		} else {
			ended = s
		}
	}
	if open == nil {
		return nil, io.EOF
	}
	if ended != nil {
		return nil, merr.WrapErrDataIntegrityMsg("column group %d has only %d rows, fewer than column group %d",
			ended.group.GetFieldID(), ended.rows, open.group.GetFieldID())
	}

	out := &compositeRecord{index: r.index, recs: make([]arrow.Array, len(r.index))}
	for _, s := range r.streams {
		for id, pos := range s.columns {
			if col, ok := s.record.field2Col[id]; ok {
				if out.recs[pos] != nil {
					out.recs[pos].Release() // an old copy, as no group declares the field
				}
				out.recs[pos] = sliceColumn(s.record.r.Column(col), r.schema.Field(int(pos)).Type, s.offset, rows)
			}
		}
		s.offset += rows
	}
	// An older file can lack a field that was added later. Its rows are NULL, as
	// in the packed reader.
	for pos, col := range out.recs {
		if col == nil {
			out.recs[pos] = array.MakeArrayOfNull(memory.DefaultAllocator, r.schema.Field(pos).Type, rows)
		}
	}
	r.current = out
	return out, nil
}

func (r *packedBinlogReader) releaseCurrent() {
	if r.current != nil {
		r.current.Release()
		r.current = nil
	}
}

func (r *packedBinlogReader) Close() error {
	r.releaseCurrent()
	var err error
	for _, s := range r.streams {
		if closeErr := s.reader.Close(); err == nil {
			err = closeErr
		}
	}
	r.streams = nil
	return err
}

// sliceColumn returns n rows of a stored column. The Spark connector stores JSON
// as text. The layout is the same as for binary, so only the type changes.
func sliceColumn(column arrow.Array, want arrow.DataType, offset, n int) arrow.Array {
	slice := array.NewSlice(column, int64(offset), int64(offset+n))
	if slice.DataType().ID() != arrow.STRING || want.ID() != arrow.BINARY {
		return slice
	}
	defer slice.Release()
	text := slice.Data()
	data := array.NewData(want, n, text.Buffers(), nil, text.NullN(), text.Offset())
	defer data.Release()
	return array.MakeFromData(data)
}
